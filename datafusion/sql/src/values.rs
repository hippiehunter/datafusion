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

use std::ops::ControlFlow;
use std::sync::Arc;

use crate::ast_walk::Walk;
use crate::planner::{PlannerContext, SqlToRel, ValuesAssembly, ValuesDefault};
use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::refusal_err;
use datafusion_common::tree_node::TreeNode;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, DataFusionSqlStateError, Result,
    ScalarValue, SchemaError, UnnestOptions, not_impl_err, plan_err,
};
use datafusion_expr::{
    Cast, EmptyRelation, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder,
};
use sqlparser::ast::{
    Expr as SQLExpr, Function, FunctionArg, FunctionArgExpr, FunctionArguments, Ident,
    Query, Value, Values as SQLValues, Visitor,
};

/// Whether `error` refuses a name that no row source in scope answers to.
fn is_unknown_name(error: &DataFusionError) -> bool {
    match error.find_root() {
        DataFusionError::SchemaError(error, _) => {
            matches!(error.as_ref(), SchemaError::FieldNotFound { .. })
        }
        DataFusionError::External(error) => error
            .downcast_ref::<DataFusionSqlStateError>()
            .is_some_and(|error| error.missing_from_entry.is_some()),
        _ => false,
    }
}

/// Whether a query stands in `value`, whose names are that query's own.
fn holds_query(value: &SQLExpr) -> bool {
    struct Queries;
    impl Visitor for Queries {
        type Break = ();

        fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            ControlFlow::Break(())
        }
    }
    value.walk(&mut Queries).is_break()
}

/// One row of a values list: the relation it is evaluated over when a slot
/// holds a set-returning call, and the expression for each output column.
struct ValuesRow {
    input: Option<LogicalPlan>,
    exprs: Vec<Expr>,
}

impl SqlToRel<'_> {
    pub(super) fn sql_values_to_plan_ref(
        &self,
        values: &SQLValues,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let empty_schema = Arc::new(DFSchema::empty());
        let defaults = planner_context.take_values_defaults();
        let assembly = planner_context.take_values_assembly();
        // The INSERT target schema describes this list and nothing below it: a
        // scalar subquery in a value slot may hold a VALUES of its own, whose
        // width has nothing to do with the target row's.
        let target_schema = planner_context.set_table_schema(None);
        let targets = defaults.as_ref().map(|defaults| defaults.targets.clone());
        // The column a value at `index` is assigned to: the INSERT's own
        // column when it declared them, else the positional field.
        let assignment_target = |schema: &DFSchemaRef, index: usize| {
            targets
                .as_ref()
                .and_then(|targets| targets.get(index))
                .or_else(|| schema.fields().get(index))
                .cloned()
        };

        // A row holding a set-returning call is every row the call produces,
        // and one holding a sub-select is computed rather than constant: such
        // rows are planned as relations of their own and unioned.
        let mut relational = false;
        let is_one_inserted_row = values.rows.len() == 1 && target_schema.is_some();
        let mut rows = Vec::with_capacity(values.rows.len());
        for row in &values.rows {
            let srf = self.values_row_set_returning_call(row, planner_context)?;
            let row_schema = match &srf {
                Some((_, scan)) => Arc::clone(scan.schema()),
                None => Arc::clone(&empty_schema),
            };
            let mut exprs = Vec::with_capacity(row.len());
            for (idx, value) in row.iter().enumerate() {
                if let Some((srf_slot, scan)) = &srf
                    && *srf_slot == idx
                {
                    exprs.push(Expr::Column(Column::from(
                        scan.schema().qualified_field(0),
                    )));
                    continue;
                }
                // A VALUES row is a target list: `relation.*` there is the
                // relation's columns, each a value of the row.
                if let SQLExpr::QualifiedWildcard(object_name, _) = value {
                    let relation =
                        self.object_name_to_table_reference(object_name.clone())?;
                    let columns = self
                        .relation_columns(&relation, &row_schema, planner_context)?
                        .ok_or_else(|| {
                            Self::missing_wildcard_entry_error(
                                &relation,
                                Self::reference_start_span(object_name),
                            )
                        })?;
                    exprs.extend(columns);
                    continue;
                }
                if let (Some(defaults), SQLExpr::Identifier(ident)) =
                    (defaults.as_ref().map(|defaults| &defaults.slots), value)
                    && is_default_identifier(ident)
                {
                    exprs.push(match defaults.get(exprs.len()) {
                        Some(ValuesDefault::Refused(message)) => {
                            return not_impl_err!("{message}");
                        }
                        Some(ValuesDefault::Column(Some(default))) => {
                            self.context_provider.bind_column_default(default.clone())?
                        }
                        _ => Expr::Literal(ScalarValue::Null, None),
                    });
                    continue;
                }
                let planned = self
                    .plan_without_calls_over_rows(
                        "VALUES",
                        &row_schema,
                        planner_context,
                        |planner_context| {
                            self.sql_to_expr_ref(value, &row_schema, planner_context)
                        },
                    )
                    .map_err(|error| {
                        let names_nothing = is_one_inserted_row
                            && is_unknown_name(&error)
                            && !holds_query(value);
                        names_nothing
                            .then(|| self.context_provider.inserted_name_refusal())
                            .flatten()
                            .unwrap_or(error)
                    })?;
                exprs.push(written_type_kept(value, planned));
            }
            let exprs = match &assembly {
                Some(assembly) => self.assemble_values_row(
                    &exprs,
                    assembly,
                    &row_schema,
                    planner_context,
                )?,
                None => exprs,
            };
            // A row that reads the enclosing query — through a sub-select or
            // an outer reference — takes a value per outer row rather than
            // one for the statement.
            let computed = exprs.iter().try_fold(false, |found, expr| {
                Ok::<bool, DataFusionError>(
                    found
                        || expr.exists(|node| {
                            Ok(node.subquery().is_some()
                                || matches!(node, Expr::OuterReferenceColumn(_, _)))
                        })?,
                )
            })?;
            relational |= srf.is_some() || computed;
            rows.push(ValuesRow {
                input: srf.map(|(_, scan)| scan),
                exprs,
            });
        }

        let schema = target_schema.unwrap_or_else(|| Arc::clone(&empty_schema));
        if relational {
            let targets = (0..schema.fields().len())
                .filter_map(|index| assignment_target(&schema, index))
                .collect::<Vec<_>>();
            return self.values_rows_to_union(rows, &schema, &targets);
        }
        let values = rows
            .into_iter()
            .map(|row| {
                row.exprs
                    .into_iter()
                    .enumerate()
                    .map(|(index, expr)| {
                        let Some(target) = assignment_target(&schema, index) else {
                            return Ok(expr);
                        };
                        if target.data_type() == &DataType::Null {
                            return Ok(expr);
                        }
                        self.assign_to_column(expr, &target, &empty_schema)
                    })
                    .collect::<Result<Vec<_>>>()
            })
            .collect::<Result<Vec<_>>>()?;
        let values = self.context_provider.plan_values_coercion(values)?;
        if schema.fields().is_empty() {
            LogicalPlanBuilder::values(values)?.build()
        } else {
            LogicalPlanBuilder::values_with_schema(values, &schema)?.build()
        }
    }

    /// The set-returning call in a values row, as the scan producing its
    /// rows, with the slot it occupies. A name the provider knows as a scalar
    /// function is never a set-returning call, and an expression of the
    /// statement's PL unit (a collection element `v(i)`) is no call at all:
    /// it is the unit's bind, none of whose parts is planned as SQL.
    fn values_row_set_returning_call(
        &self,
        row: &[SQLExpr],
        planner_context: &mut PlannerContext,
    ) -> Result<Option<(usize, LogicalPlan)>> {
        let mut found: Option<(usize, LogicalPlan)> = None;
        for (idx, value) in row.iter().enumerate() {
            let SQLExpr::Function(function) = value else {
                continue;
            };
            if self.context_provider.pl_unit_expression(value)?.is_some() {
                continue;
            }
            let Some(scan) = self.table_function_scan(function, planner_context)? else {
                continue;
            };
            if found.is_some() {
                return not_impl_err!(
                    "VALUES with more than one set-returning function in a row"
                );
            }
            found = Some((idx, scan));
        }
        Ok(found)
    }

    fn table_function_scan(
        &self,
        function: &Function,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<LogicalPlan>> {
        let name = function.name.to_string().to_ascii_lowercase();
        let name_parts = self.normalized_function_name_parts(&function.name)?;
        let is_set_returning =
            self.context_provider.is_set_returning_function(&name_parts);
        // Only a set-returning name is read as the rows of a scan. Any other
        // call in a values row is a value of the row: the provider binds a
        // call of a function, a type's constructor or a coercion as a
        // one-row source too, which is the FROM item such a call is and no
        // value to write into a column.
        if !is_set_returning {
            return Ok(None);
        }
        let schema = DFSchema::empty();
        let mut variadic = false;
        let args = match &function.args {
            FunctionArguments::List(list) => {
                variadic = crate::utils::writes_variadic(&list.args)?;
                let mut args = Vec::with_capacity(list.args.len());
                for arg in &list.args {
                    match arg {
                        FunctionArg::Unnamed(FunctionArgExpr::Expr(expr))
                        | FunctionArg::Variadic(FunctionArgExpr::Expr(expr))
                        | FunctionArg::Named {
                            arg: FunctionArgExpr::Expr(expr),
                            ..
                        } => {
                            args.push(self.sql_to_expr_ref(
                                expr,
                                &schema,
                                planner_context,
                            )?);
                        }
                        _ => return Ok(None),
                    }
                }
                args
            }
            FunctionArguments::None => Vec::new(),
            _ => return Ok(None),
        };
        if let Some(expansion) = self.context_provider.plan_set_returning_function(
            &name_parts,
            &args,
            variadic,
            &schema,
            None,
            None,
        )? {
            let columns = match expansion {
                crate::planner::SetReturningColumns::Lists(columns) => columns,
                crate::planner::SetReturningColumns::Rows(rows) => {
                    let mut plan = LogicalPlanBuilder::empty(true)
                        .project(vec![rows.alias("__values_srf_row")])?
                        .unnest_columns_with_options(
                            vec![Column::from_name("__values_srf_row")],
                            UnnestOptions::new().with_preserve_nulls(false),
                        )?;
                    let DataType::Struct(fields) = plan.schema().field(0).data_type()
                    else {
                        return plan_err!("{name} must return a list of records");
                    };
                    let output = fields
                        .iter()
                        .map(|field| {
                            Expr::Column(Column::from_name(format!(
                                "__values_srf_row.{}",
                                field.name()
                            )))
                            .alias(field.name())
                        })
                        .collect::<Vec<_>>();
                    plan = plan.unnest_column("__values_srf_row")?;
                    return Ok(Some(plan.project(output)?.build()?));
                }
            };
            let internal = (0..columns.len())
                .map(|index| format!("__values_srf_{index}"))
                .collect::<Vec<_>>();
            let lists = columns
                .iter()
                .zip(&internal)
                .map(|((_, expr), internal)| expr.clone().alias(internal))
                .collect::<Vec<_>>();
            let output = columns
                .iter()
                .zip(&internal)
                .map(|((name, _), internal)| {
                    Expr::Column(Column::from_name(internal)).alias(name)
                })
                .collect::<Vec<_>>();
            let plan = LogicalPlanBuilder::empty(true)
                .project(lists)?
                .unnest_columns_with_options(
                    internal.iter().map(Column::from_name).collect(),
                    UnnestOptions::new().with_preserve_nulls(false),
                )?
                .project(output)?
                .build()?;
            return Ok(Some(plan));
        }
        match self
            .context_provider
            .get_table_function_source_with_columns(
                &name_parts,
                args,
                variadic,
                &schema,
                &[],
                None,
            ) {
            Ok(provider) => Ok(Some(
                LogicalPlanBuilder::scan(&name, provider, None)?.build()?,
            )),
            Err(_) => Ok(None),
        }
    }

    /// Turn the planned slots of one values row into the target table's row.
    fn assemble_values_row(
        &self,
        slots: &[Expr],
        assembly: &ValuesAssembly,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        assembly
            .fields
            .iter()
            .zip(&assembly.sources)
            .zip(&assembly.defaults)
            .map(|((field, sources), default)| {
                let slot = |index: usize| -> Result<Expr> {
                    slots.get(index).cloned().ok_or_else(|| {
                        datafusion_common::refusal_datafusion_err!(
                            "42601",
                            "VALUES lists must all be the same length"
                        )
                    })
                };
                match sources.as_slice() {
                    [] => self.context_provider.bind_column_default(
                        default
                            .clone()
                            .unwrap_or_else(|| Expr::Literal(ScalarValue::Null, None)),
                    ),
                    [(index, path)] if path.is_empty() => slot(*index),
                    paths => {
                        // Each path applies to the result of the previous
                        // one, starting from a NULL of the column's type.
                        let mut base = Expr::Literal(ScalarValue::Null, None)
                            .cast_to(field.data_type(), &DFSchema::empty())?;
                        for (index, path) in paths {
                            base = self.plan_assignment_target(
                                base,
                                Arc::clone(field),
                                path,
                                slot(*index)?,
                                schema,
                                planner_context,
                            )?;
                        }
                        Ok(base)
                    }
                }
            })
            .collect()
    }

    /// Rows that are relations of their own — the output of a set-returning
    /// call, or computed through a sub-select — as a union of one projection
    /// per row, typed by the target schema or else by the first row. Each
    /// value is assigned to its column of `targets`, which is empty when the
    /// list has no target.
    fn values_rows_to_union(
        &self,
        rows: Vec<ValuesRow>,
        schema: &DFSchemaRef,
        targets: &[FieldRef],
    ) -> Result<LogicalPlan> {
        // Rows that read no scan are typed against no input, as literal rows
        // are, and their columns take their common types the same way before
        // each row is cast to the first row's carrier.
        let rows = if targets.is_empty() && rows.iter().all(|row| row.input.is_none()) {
            self.context_provider
                .plan_values_coercion(rows.into_iter().map(|row| row.exprs).collect())?
                .into_iter()
                .map(|exprs| ValuesRow { input: None, exprs })
                .collect()
        } else {
            rows
        };
        let mut columns: Vec<(String, DataType)> = schema
            .fields()
            .iter()
            .map(|field| (field.name().clone(), field.data_type().clone()))
            .collect();
        let mut union: Option<LogicalPlan> = None;
        for row in rows {
            let input = match row.input {
                Some(scan) => scan,
                None => LogicalPlan::EmptyRelation(EmptyRelation {
                    produce_one_row: true,
                    schema: Arc::new(DFSchema::empty()),
                }),
            };
            if columns.is_empty() {
                columns =
                    row.exprs
                        .iter()
                        .enumerate()
                        .map(|(idx, expr)| {
                            Ok((
                                format!("column{}", idx + 1),
                                expr.get_type(input.schema())?,
                            ))
                        })
                        .collect::<Result<Vec<_>>>()?;
            }
            if row.exprs.len() != columns.len() {
                return refusal_err!("42601", "VALUES lists must all be the same length");
            }
            let projected = row
                .exprs
                .into_iter()
                .zip(&columns)
                .enumerate()
                .map(|(index, (expr, (name, data_type)))| {
                    let expr = match targets.get(index) {
                        Some(target) => {
                            self.assign_to_column(expr, target, input.schema())?
                        }
                        None => expr,
                    };
                    let expr = if expr.get_type(input.schema())? == *data_type {
                        expr
                    } else {
                        expr.cast_to(data_type, input.schema())?
                    };
                    Ok(expr.alias(name))
                })
                .collect::<Result<Vec<_>>>()?;
            let plan = LogicalPlanBuilder::from(input)
                .project(projected)?
                .build()?;
            union = Some(match union {
                None => plan,
                Some(union) => LogicalPlanBuilder::from(union).union(plan)?.build()?,
            });
        }
        union.ok_or_else(|| {
            datafusion_common::refusal_datafusion_err!(
                "42601",
                "Values list cannot be empty"
            )
        })
    }
}

/// `DEFAULT` in a value slot is the bare keyword, which the grammar carries as
/// an unquoted identifier. Quoting it makes it an ordinary column reference.
pub(crate) fn is_default_identifier(ident: &Ident) -> bool {
    ident.quote_style.is_none() && ident.value.eq_ignore_ascii_case("default")
}

/// Whether `value` is written as a quoted literal, whose type is unknown until
/// the column's other values settle it.
fn is_quoted_literal(value: &SQLExpr) -> bool {
    match value {
        SQLExpr::Nested(inner, _) => is_quoted_literal(inner),
        SQLExpr::Value(value) => matches!(
            value.value,
            Value::SingleQuotedString(_)
                | Value::DoubleQuotedString(_)
                | Value::EscapedStringLiteral(_)
                | Value::UnicodeStringLiteral(_)
                | Value::DollarQuotedString(_)
                | Value::NationalStringLiteral(_)
                | Value::AlternativeQuotedString(_)
                | Value::NationalAlternativeQuotedString(_)
        ),
        _ => false,
    }
}

/// `planned`, the value of the VALUES slot written as `value`. A string
/// constant written with its type (`text '1'`, `'1'::text`) is not of unknown
/// type, though it plans as the same text literal a quoted literal does; a
/// cast to its own type keeps the written type visible to the column's type
/// inference.
fn written_type_kept(value: &SQLExpr, planned: Expr) -> Expr {
    let Expr::Literal(scalar, metadata) = &planned else {
        return planned;
    };
    let untyped_text = matches!(
        scalar,
        ScalarValue::Utf8(Some(_))
            | ScalarValue::LargeUtf8(Some(_))
            | ScalarValue::Utf8View(Some(_))
    ) && metadata.as_ref().is_none_or(|metadata| metadata.is_empty());
    if !untyped_text || is_quoted_literal(value) {
        return planned;
    }
    let data_type = scalar.data_type();
    Expr::Cast(Cast::new(Box::new(planned), data_type))
}
