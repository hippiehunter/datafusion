// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Oracle's PIVOT and UNPIVOT, planned over the relation they rotate.
//!
//! PIVOT groups its input by every column that neither the FOR clause nor an
//! aggregate reads, and computes each aggregate once per IN value over the
//! rows whose FOR columns equal that value:
//! `Project(input, matches, inputs) → Aggregate(FILTER (WHERE match)) →
//! Project(names)`. Whether a row matches an IN value is computed once per
//! input row below the aggregate, and so is every aggregate argument that is
//! more than a column or a constant, so nothing the clause wrote is evaluated
//! more than once per row however many values and aggregates it lists.
//!
//! The comparison is the dialect's `=`, as Oracle's plan for a grouped pivot
//! shows (`CASE WHEN "CAT"=NULL ...`): a NULL IN value matches no row. With no
//! grouping column Oracle aggregates the whole input instead, and there a NULL
//! IN value matches the rows whose FOR column is NULL, so that pivot compares
//! null-safely (`IS NOT DISTINCT FROM`).
//!
//! UNPIVOT gives each input row one output row per IN entry:
//! `Project(input, [0, 1, ...]) → Unnest → Project(columns, label, measures)
//! → Filter`. The input row is computed once and the `Unnest` of the entry
//! ordinals repeats it; each output measure reads the column its entry names
//! (`CASE entry WHEN 0 THEN a WHEN 1 THEN b END`), typed as the dialect types
//! a column of a set operation's inputs (each entry is a UNION ALL branch),
//! and each label as the dialect types a CASE over the labels. EXCLUDE NULLS,
//! the default, then drops the rows whose measures are all NULL.
//!
//! A PIVOT IN value is converted to the type of its FOR column before the
//! two are compared.
//!
//! Neither result is qualified by the relation it reads: only an alias
//! written after the clause names it.

use std::collections::HashSet;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, ScalarValue, UnnestOptions, internal_err,
    not_impl_err, sqlstate_datafusion_err,
};
use datafusion_expr::expr::Case;
use datafusion_expr::utils::find_aggregate_exprs;
use datafusion_expr::{
    BinaryExpr, Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Operator,
};
use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, ExprWithAlias, Ident, NullInclusion,
    PivotValueSource, SetOperator, TableFactor, UnaryOperator, UnpivotInEntry, Value,
    ValueWithSpan,
};

use crate::planner::{
    PlannerContext, PlannerResult, RawBinaryExpr, RawCaseExpr, RawDistinctFromExpr,
    SqlToRel,
};

/// A PIVOT clause as written, over the FROM item it rotates.
pub(super) struct PivotClause {
    pub table: TableFactor,
    pub xml: bool,
    pub aggregates: Vec<ExprWithAlias>,
    pub for_columns: Vec<SQLExpr>,
    pub values: PivotValueSource,
    pub default_on_null: Option<SQLExpr>,
}

/// An UNPIVOT clause as written, over the FROM item it rotates.
pub(super) struct UnpivotClause {
    pub table: TableFactor,
    pub null_inclusion: Option<NullInclusion>,
    pub measures: SQLExpr,
    /// The label columns `FOR k` or `FOR (k1, k2)` names.
    pub labels: Vec<Ident>,
    pub entries: Vec<UnpivotInEntry>,
}

/// One aggregate of a PIVOT clause: the expression planned over the input,
/// each aggregate call in it paired with the call that reads its computed
/// arguments, and the alias that suffixes its output column names.
struct PivotMeasure {
    expr: Expr,
    calls: Vec<(Expr, Expr)>,
    suffix: Option<String>,
}

/// Names for the columns the operators pass between their own nodes, apart
/// from every column of the input so that no reference can mean both.
struct InternalNames {
    taken: HashSet<String>,
    next: usize,
}

impl InternalNames {
    fn new(schema: &DFSchema) -> Self {
        Self {
            taken: schema
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect(),
            next: 0,
        }
    }

    fn fresh(&mut self, kind: &str) -> String {
        loop {
            let name = format!("__{kind}_{}", self.next);
            self.next += 1;
            if self.taken.insert(name.clone()) {
                return name;
            }
        }
    }
}

/// The aggregate arguments computed once per input row below the aggregate,
/// each with the internal column that carries it.
#[derive(Default)]
struct RowInputs {
    computed: Vec<(Expr, String)>,
}

impl RowInputs {
    /// `expr` as the aggregate reads it: a column or a constant as it is,
    /// anything else through the column that computes it once per row.
    fn column_for(&mut self, expr: Expr, names: &mut InternalNames) -> Expr {
        if matches!(expr, Expr::Column(_))
            || (expr.column_refs().is_empty() && !expr.is_volatile())
        {
            return expr;
        }
        let name = match self.computed.iter().find(|(computed, _)| *computed == expr) {
            Some((_, name)) => name.clone(),
            None => {
                let name = names.fresh("pivot_input");
                self.computed.push((expr, name.clone()));
                name
            }
        };
        Expr::Column(Column::from_name(name))
    }

    /// The aggregate call `call` reading its arguments, its own FILTER and
    /// its ordering keys through [`Self::column_for`].
    fn reading_computed(
        &mut self,
        call: Expr,
        names: &mut InternalNames,
    ) -> Result<Expr> {
        let Expr::AggregateFunction(mut function) = call else {
            return internal_err!(
                "PIVOT computes the arguments of an aggregate call only"
            );
        };
        function.params.args = std::mem::take(&mut function.params.args)
            .into_iter()
            .map(|arg| self.column_for(arg, names))
            .collect();
        function.params.filter = function
            .params
            .filter
            .take()
            .map(|filter| Box::new(self.column_for(*filter, names)));
        function.params.order_by = std::mem::take(&mut function.params.order_by)
            .into_iter()
            .map(|mut key| {
                key.expr = self.column_for(key.expr, names);
                key
            })
            .collect();
        Ok(Expr::AggregateFunction(function))
    }
}

/// The aggregate call `call` restricted to the rows the boolean column
/// `matches` holds for, after any FILTER of its own.
fn restricted_to(call: Expr, matches: &str) -> Result<Expr> {
    let Expr::AggregateFunction(mut function) = call else {
        return internal_err!("PIVOT restricts aggregate calls only");
    };
    let matches = Expr::Column(Column::from_name(matches));
    function.params.filter = Some(Box::new(match function.params.filter.take() {
        Some(filter) => Expr::and(*filter, matches),
        None => matches,
    }));
    Ok(Expr::AggregateFunction(function))
}

/// Whether `expr` reads a column of its input outside every aggregate call.
fn reads_outside_aggregates(expr: &Expr) -> Result<bool> {
    let mut reads = false;
    expr.apply(|node| {
        Ok(match node {
            Expr::AggregateFunction(_) => TreeNodeRecursion::Jump,
            Expr::Column(_) => {
                reads = true;
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(reads)
}

/// `expr` named `name`, keeping the field metadata an alias at its root
/// carries.
fn renamed(expr: Expr, name: impl Into<String>) -> Expr {
    match expr {
        Expr::Alias(alias) => (*alias.expr).alias_with_metadata(name, alias.metadata),
        expr => expr.alias(name),
    }
}

/// The elements of a parenthesised list `(a, b)`, or the one expression.
fn tuple_elements(expr: &SQLExpr) -> Vec<&SQLExpr> {
    match expr {
        SQLExpr::Tuple(elements, _) => elements.iter().collect(),
        SQLExpr::Nested(inner, _) => tuple_elements(inner),
        other => vec![other],
    }
}

/// The name an IN value without an alias gives its pivot columns: the value
/// as written, a negative number in parentheses (Oracle names `IN (-1)`
/// `(-1)`).
fn written_value_name(value: &SQLExpr) -> String {
    match value {
        SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
            ..
        } if matches!(
            &**expr,
            SQLExpr::Value(ValueWithSpan {
                value: Value::Number(..),
                ..
            })
        ) =>
        {
            format!("({value})")
        }
        SQLExpr::Nested(inner, _) => written_value_name(inner),
        other => other.to_string(),
    }
}

/// `values`, each read as `field`: a value of another type or declaration is
/// cast to the field.
fn read_as_field(
    values: Vec<Expr>,
    field: &FieldRef,
    schema: &DFSchema,
) -> Result<Vec<Expr>> {
    values
        .into_iter()
        .map(|value| {
            let (_, written) = value.to_field(schema)?;
            Ok(
                if written.data_type() == field.data_type()
                    && written.metadata() == field.metadata()
                {
                    value
                } else {
                    Expr::Cast(Cast::new_from_field(Box::new(value), Arc::clone(field)))
                },
            )
        })
        .collect()
}

fn ambiguous_column(name: &str) -> DataFusionError {
    sqlstate_datafusion_err(
        "42702",
        format!("ORA-00918: {name}: column ambiguously specified"),
    )
}

fn non_constant_value() -> DataFusionError {
    sqlstate_datafusion_err(
        "42601",
        "ORA-56901: non-constant expression in pivot or unpivot values clause",
    )
}

impl SqlToRel<'_> {
    pub(super) fn plan_pivot(
        &self,
        pivot: PivotClause,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let PivotClause {
            table,
            xml,
            aggregates,
            for_columns,
            values,
            default_on_null,
        } = pivot;
        if xml {
            return not_impl_err!("PIVOT XML is not supported");
        }
        let PivotValueSource::List(values) = values else {
            return not_impl_err!(
                "PIVOT over ANY or a subquery IN list is only valid as PIVOT XML, which is not supported"
            );
        };
        if default_on_null.is_some() {
            return not_impl_err!("PIVOT ... DEFAULT ON NULL is not supported");
        }
        let input = self.create_relation(table, planner_context)?;
        let schema = Arc::clone(input.schema());
        let mut names = InternalNames::new(&schema);

        let keys = for_columns
            .iter()
            .map(|key| {
                self.rotated_column(key, &schema, planner_context)
                    .map(Expr::Column)
            })
            .collect::<Result<Vec<_>>>()?;
        // Oracle converts each IN value to the type of its FOR column before
        // comparing them: a CHAR(3) column matches a shorter value
        // blank-padded, and a VARCHAR2 column compares `IN (1)` as text.
        let key_fields = keys
            .iter()
            .map(|key| key.to_field(&schema).map(|(_, field)| field))
            .collect::<Result<Vec<_>>>()?;

        let mut inputs = RowInputs::default();
        let mut measures = Vec::with_capacity(aggregates.len());
        for ExprWithAlias { expr, alias } in aggregates {
            let suffix = alias
                .map(|alias| self.pivot_column_name(alias))
                .transpose()?;
            let expr = self.sql_to_expr(expr, &schema, planner_context)?;
            let written_calls = find_aggregate_exprs(std::iter::once(&expr));
            if written_calls.is_empty() || reads_outside_aggregates(&expr)? {
                return Err(sqlstate_datafusion_err(
                    "42803",
                    "ORA-56902: expect aggregate function inside pivot operation",
                ));
            }
            let calls = written_calls
                .into_iter()
                .map(|call| {
                    let reading = inputs.reading_computed(call.clone(), &mut names)?;
                    Ok((call, reading))
                })
                .collect::<Result<Vec<_>>>()?;
            measures.push(PivotMeasure {
                expr,
                calls,
                suffix,
            });
        }

        // The grouping columns: every input column the FOR clause and the
        // aggregates leave unread, in input order.
        let mut read = HashSet::new();
        for expr in keys
            .iter()
            .chain(measures.iter().map(|measure| &measure.expr))
        {
            for column in expr.column_refs() {
                read.insert(schema.index_of_column(column)?);
            }
        }
        let group: Vec<(Column, String)> = schema
            .iter()
            .enumerate()
            .filter(|(index, _)| !read.contains(index))
            .map(|(_, (qualifier, field))| {
                (Column::from((qualifier, field)), field.name().clone())
            })
            .collect();
        let null_safe = group.is_empty();

        let mut row = schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let mut matches = Vec::with_capacity(values.len());
        for ExprWithAlias { expr, alias } in values {
            let elements = tuple_elements(&expr);
            if elements.len() != keys.len() {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    format!(
                        "PIVOT compares {} FOR columns with an IN value of {} elements",
                        keys.len(),
                        elements.len()
                    ),
                ));
            }
            let value_name = match alias {
                Some(alias) => self.pivot_column_name(alias)?,
                None => elements
                    .iter()
                    .map(|element| written_value_name(element))
                    .collect::<Vec<_>>()
                    .join("_"),
            };
            let mut condition = None;
            for ((key, field), element) in keys.iter().zip(&key_fields).zip(elements) {
                let value = self.pivot_value(element, &schema, planner_context)?;
                let value =
                    Expr::Cast(Cast::new_from_field(Box::new(value), Arc::clone(field)));
                let equal = self.pivot_match(key.clone(), value, null_safe, &schema)?;
                condition = Some(match condition {
                    Some(condition) => Expr::and(condition, equal),
                    None => equal,
                });
            }
            let Some(condition) = condition else {
                return internal_err!("PIVOT has no FOR column");
            };
            let column = names.fresh("pivot_match");
            row.push(condition.alias(&column));
            matches.push((column, value_name));
        }
        row.extend(
            inputs
                .computed
                .into_iter()
                .map(|(expr, name)| expr.alias(name)),
        );

        let mut calls: Vec<(Expr, String)> = Vec::new();
        let mut output: Vec<Expr> = group
            .iter()
            .map(|(column, name)| Expr::Column(column.clone()).alias(name))
            .collect();
        let mut output_names: HashSet<String> = HashSet::new();
        for (_, name) in &group {
            if !output_names.insert(name.clone()) {
                return Err(ambiguous_column(name));
            }
        }
        for (match_column, value_name) in &matches {
            for measure in &measures {
                let mut replaced = Vec::with_capacity(measure.calls.len());
                for (written, reading) in &measure.calls {
                    let restricted = restricted_to(reading.clone(), match_column)?;
                    let name = match calls.iter().find(|(call, _)| *call == restricted) {
                        Some((_, name)) => name.clone(),
                        None => {
                            let name = names.fresh("pivot_aggregate");
                            calls.push((restricted, name.clone()));
                            name
                        }
                    };
                    replaced.push((written, name));
                }
                let value = measure
                    .expr
                    .clone()
                    .transform_down(|expr| {
                        Ok(
                            match replaced.iter().find(|(written, _)| **written == expr) {
                                Some((_, name)) => Transformed::new(
                                    Expr::Column(Column::from_name(name)),
                                    true,
                                    TreeNodeRecursion::Jump,
                                ),
                                None => Transformed::no(expr),
                            },
                        )
                    })
                    .data()?;
                let name = match &measure.suffix {
                    Some(suffix) => format!("{value_name}_{suffix}"),
                    None => value_name.clone(),
                };
                if !output_names.insert(name.clone()) {
                    return Err(sqlstate_datafusion_err(
                        "42701",
                        format!(
                            "ORA-56907: {name}: duplicate column names are generated by the pivot values and aggregates"
                        ),
                    ));
                }
                output.push(renamed(value, name));
            }
        }

        LogicalPlanBuilder::from(input)
            .project(row)?
            .aggregate(
                group.into_iter().map(|(column, _)| Expr::Column(column)),
                calls.into_iter().map(|(call, name)| call.alias(name)),
            )?
            .project(output)?
            .build()
    }

    pub(super) fn plan_unpivot(
        &self,
        unpivot: UnpivotClause,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let UnpivotClause {
            table,
            null_inclusion,
            measures,
            labels: label_columns,
            entries,
        } = unpivot;
        let input = self.create_relation(table, planner_context)?;
        let schema = Arc::clone(input.schema());

        let measure_names = tuple_elements(&measures)
            .into_iter()
            .map(|measure| match measure {
                SQLExpr::Identifier(name) => {
                    Ok(self.ident_normalizer.normalize(name.clone()))
                }
                _ => Err(sqlstate_datafusion_err(
                    "42601",
                    "UNPIVOT names its measure columns with identifiers",
                )),
            })
            .collect::<Result<Vec<_>>>()?;
        let label_names = label_columns
            .into_iter()
            .map(|label| self.ident_normalizer.normalize(label))
            .collect::<Vec<_>>();

        let entry_count = entries.len();
        let mut read = HashSet::new();
        let mut labels: Vec<Vec<Expr>> = label_names
            .iter()
            .map(|_| Vec::with_capacity(entry_count))
            .collect();
        let mut cells: Vec<Vec<Expr>> = measure_names
            .iter()
            .map(|_| Vec::with_capacity(entry_count))
            .collect();
        for UnpivotInEntry { expr, alias } in entries {
            let written = tuple_elements(&expr);
            if written.len() != measure_names.len() {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    format!(
                        "UNPIVOT has {} measure columns and an IN entry of {} columns",
                        measure_names.len(),
                        written.len()
                    ),
                ));
            }
            let mut columns = Vec::with_capacity(written.len());
            for cell in written {
                let column = self.rotated_column(cell, &schema, planner_context)?;
                read.insert(schema.index_of_column(&column)?);
                columns.push(column);
            }
            match alias {
                Some(alias) => {
                    let written = tuple_elements(&alias);
                    if written.len() != label_names.len() {
                        return Err(sqlstate_datafusion_err(
                            "42601",
                            format!(
                                "UNPIVOT has {} label columns and an IN label of {} values",
                                label_names.len(),
                                written.len()
                            ),
                        ));
                    }
                    for (values, label) in labels.iter_mut().zip(written) {
                        values.push(self.unpivot_label(
                            label,
                            &schema,
                            planner_context,
                        )?);
                    }
                }
                None => {
                    let [values] = labels.as_mut_slice() else {
                        return Err(sqlstate_datafusion_err(
                            "42601",
                            "UNPIVOT with several FOR columns labels every IN entry",
                        ));
                    };
                    let text = columns
                        .iter()
                        .map(|column| column.name.as_str())
                        .collect::<Vec<_>>()
                        .join("_");
                    values.push(self.sql_to_expr(
                        SQLExpr::Value(ValueWithSpan::from(Value::SingleQuotedString(
                            text,
                        ))),
                        &DFSchema::empty(),
                        planner_context,
                    )?);
                }
            }
            for (measure, column) in cells.iter_mut().zip(columns) {
                measure.push(Expr::Column(column));
            }
        }

        let kept: Vec<(Column, String)> = schema
            .iter()
            .enumerate()
            .filter(|(index, _)| !read.contains(index))
            .map(|(_, (qualifier, field))| {
                (Column::from((qualifier, field)), field.name().clone())
            })
            .collect();
        let mut output_names = HashSet::new();
        for name in kept
            .iter()
            .map(|(_, name)| name)
            .chain(&label_names)
            .chain(&measure_names)
        {
            if !output_names.insert(name.clone()) {
                return Err(ambiguous_column(name));
            }
        }

        let measure_fields =
            self.unpivot_unified_fields(&input, &measure_names, &cells, entry_count)?;
        let label_fields =
            self.unpivot_unified_fields(&input, &label_names, &labels, entry_count)?;

        let mut names = InternalNames::new(&schema);
        let entry_name = names.fresh("unpivot_entry");
        let ordinals = (0..entry_count)
            .map(|ordinal| ScalarValue::Int64(Some(ordinal as i64)))
            .collect::<Vec<_>>();
        let mut row = schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        row.push(
            Expr::Literal(
                ScalarValue::List(ScalarValue::new_list_nullable(
                    &ordinals,
                    &DataType::Int64,
                )),
                None,
            )
            .alias(&entry_name),
        );
        let expanded = LogicalPlanBuilder::from(input)
            .project(row)?
            .unnest_columns_with_options(
                vec![Column::from_name(&entry_name)],
                UnnestOptions::new().with_preserve_nulls(false),
            )?
            .build()?;
        let expanded_schema = Arc::clone(expanded.schema());
        let entry = Expr::Column(Column::from_name(&entry_name));

        let mut output: Vec<Expr> = kept
            .into_iter()
            .map(|(column, name)| Expr::Column(column).alias(name))
            .collect();
        // Each entry's label, read as the label column's unified field.
        for ((name, values), field) in label_names.iter().zip(labels).zip(&label_fields) {
            let values = read_as_field(values, field, &schema)?;
            output.push(renamed(
                self.plan_entry_case(entry.clone(), values, &expanded_schema)?,
                name.clone(),
            ));
        }
        let measures = measure_names.iter().zip(cells).zip(&measure_fields);
        for ((name, measure), field) in measures {
            // Each entry's column, read as the measure's unified field.
            let results = read_as_field(measure, field, &schema)?;
            output.push(renamed(
                self.plan_entry_case(entry.clone(), results, &expanded_schema)?,
                name.clone(),
            ));
        }
        let plan = LogicalPlanBuilder::from(expanded).project(output)?;
        if matches!(null_inclusion, Some(NullInclusion::IncludeNulls)) {
            return plan.build();
        }
        let present = measure_names
            .iter()
            .map(|name| Expr::Column(Column::from_name(name)).is_not_null())
            .reduce(Expr::or);
        match present {
            Some(present) => plan.filter(present)?.build(),
            None => internal_err!("UNPIVOT has no measure column"),
        }
    }

    /// The field each UNPIVOT output column named in `names` takes, a
    /// measure or a FOR column: its values, one per IN entry
    /// (`values[column][entry]` over `input`: a measure's columns, a FOR
    /// column's labels), unified as the dialect unifies a column of a set
    /// operation's inputs, since each output row reads one entry's values as
    /// a UNION ALL branch would. A column mixing type groups is the set
    /// operation's refusal (Oracle's ORA-01790).
    fn unpivot_unified_fields(
        &self,
        input: &LogicalPlan,
        names: &[String],
        values: &[Vec<Expr>],
        entry_count: usize,
    ) -> Result<Vec<FieldRef>> {
        let mut unified: Option<LogicalPlan> = None;
        for entry in 0..entry_count {
            let branch = LogicalPlanBuilder::from(input.clone())
                .project(
                    names
                        .iter()
                        .zip(values)
                        .map(|(name, column)| column[entry].clone().alias(name)),
                )?
                .build()?;
            unified = Some(match unified {
                None => branch,
                Some(left) => {
                    let (left, right) = self.context_provider.plan_set_operation_inputs(
                        SetOperator::Union,
                        left,
                        branch,
                    )?;
                    LogicalPlanBuilder::from(left).union(right)?.build()?
                }
            });
        }
        let Some(unified) = unified else {
            return internal_err!("UNPIVOT has no IN entry");
        };
        Ok(unified.schema().fields().iter().cloned().collect())
    }

    /// A pivot alias as the output column name it gives. A string literal
    /// names no column (ORA-00931).
    fn pivot_column_name(&self, alias: Ident) -> Result<String> {
        if alias.quote_style == Some('\'') {
            return Err(sqlstate_datafusion_err(
                "42601",
                "ORA-00931: missing identifier",
            ));
        }
        Ok(self.ident_normalizer.normalize(alias))
    }

    /// A FOR column of PIVOT or an IN column of UNPIVOT: the unqualified name
    /// of a column of the rotated relation (a qualified one is ORA-01748).
    fn rotated_column(
        &self,
        written: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Column> {
        match written {
            SQLExpr::Identifier(_) => {
                match self.sql_to_expr_ref(written, schema, planner_context)? {
                    Expr::Column(column) => Ok(column),
                    _ => Err(sqlstate_datafusion_err(
                        "42601",
                        format!(
                            "{written} names no column of the relation PIVOT or UNPIVOT rotates"
                        ),
                    )),
                }
            }
            SQLExpr::CompoundIdentifier(_) => Err(sqlstate_datafusion_err(
                "42601",
                "ORA-01748: only simple column names allowed here",
            )),
            _ => Err(sqlstate_datafusion_err(
                "42601",
                format!("PIVOT and UNPIVOT name columns, not the expression {written}"),
            )),
        }
    }

    /// One value of an UNPIVOT label: a constant or a bind (Oracle takes
    /// `a AS :b`), never a name (`a AS x` is ORA-56901) nor anything that
    /// reads a row.
    fn unpivot_label(
        &self,
        label: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if matches!(
            label,
            SQLExpr::Identifier(_) | SQLExpr::CompoundIdentifier(_)
        ) {
            return Err(non_constant_value());
        }
        let label = self.sql_to_expr_ref(label, schema, planner_context)?;
        if label.is_volatile()
            || label.exists(|expr| {
                Ok(matches!(
                    expr,
                    Expr::Column(_)
                        | Expr::OuterReferenceColumn(..)
                        | Expr::ScalarSubquery(_)
                        | Expr::Exists(_)
                        | Expr::InSubquery(_)
                ))
            })?
        {
            return Err(non_constant_value());
        }
        Ok(label)
    }

    /// One element of a PIVOT IN value: a constant, never a bind (ORA-56900)
    /// nor anything that reads a row (ORA-56901). It is planned over the
    /// rotated relation so that a column it names is refused as a column.
    fn pivot_value(
        &self,
        value: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let value = self.sql_to_expr_ref(value, schema, planner_context)?;
        if value.exists(|expr| {
            Ok(matches!(
                expr,
                Expr::Placeholder(_) | Expr::ScalarVariable(..)
            ))
        })? {
            return Err(sqlstate_datafusion_err(
                "42601",
                "ORA-56900: bind variable is not supported inside pivot or unpivot operation",
            ));
        }
        if value.is_volatile()
            || value.exists(|expr| {
                Ok(matches!(
                    expr,
                    Expr::Column(_)
                        | Expr::OuterReferenceColumn(..)
                        | Expr::ScalarSubquery(_)
                        | Expr::Exists(_)
                        | Expr::InSubquery(_)
                ))
            })?
        {
            return Err(non_constant_value());
        }
        Ok(value)
    }

    /// Whether a row's FOR column `key` holds the IN value `value`, compared
    /// as the dialect compares the two written with `=`, or with
    /// `IS NOT DISTINCT FROM` when `null_safe`.
    fn pivot_match(
        &self,
        key: Expr,
        value: Expr,
        null_safe: bool,
        schema: &DFSchema,
    ) -> Result<Expr> {
        if null_safe {
            let mut comparison = RawDistinctFromExpr {
                left: key,
                right: value,
                negated: true,
            };
            for planner in self.context_provider.get_expr_planners() {
                match planner.plan_distinct_from(comparison, schema)? {
                    PlannerResult::Planned(planned) => return Ok(planned),
                    PlannerResult::Original(original) => comparison = original,
                }
            }
            let RawDistinctFromExpr {
                left,
                right,
                negated,
            } = comparison;
            let op = if negated {
                Operator::IsNotDistinctFrom
            } else {
                Operator::IsDistinctFrom
            };
            return Ok(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left),
                op,
                Box::new(right),
            )));
        }
        let mut comparison = RawBinaryExpr {
            op: BinaryOperator::Eq,
            left: key,
            right: value,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_binary_op(comparison, schema)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => comparison = original,
            }
        }
        let RawBinaryExpr { op, left, right } = comparison;
        Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            self.parse_sql_binary_op(&op)?,
            Box::new(right),
        )))
    }

    /// `CASE entry WHEN 0 THEN results[0] WHEN 1 THEN results[1] ... END`
    /// over `schema`, its results given one type as the dialect types a
    /// written CASE.
    fn plan_entry_case(
        &self,
        entry: Expr,
        results: Vec<Expr>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let when_then_expr = results
            .into_iter()
            .enumerate()
            .map(|(ordinal, result)| {
                (
                    Box::new(Expr::Literal(
                        ScalarValue::Int64(Some(ordinal as i64)),
                        None,
                    )),
                    Box::new(result),
                )
            })
            .collect();
        let mut case = RawCaseExpr {
            expr: Some(Box::new(entry)),
            when_then_expr,
            else_expr: None,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_case(case, schema)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => case = original,
            }
        }
        let RawCaseExpr {
            expr,
            when_then_expr,
            else_expr,
        } = case;
        Ok(Expr::Case(Case::new(expr, when_then_expr, else_expr)))
    }
}
