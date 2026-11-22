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

//! Function calls as FROM items: `f(args)`, `ROWS FROM (f(), g())`, `WITH
//! ORDINALITY`, and the `AS (name type, ...)` column definition list of a
//! record-returning function.
//!
//! A function in FROM reads the FROM items written before it without an
//! explicit `LATERAL`, so its arguments are planned with those items in
//! scope, and a call that read one of them becomes a correlated subquery for
//! the join to resolve.
//!
//! A function the provider expands as lists (`SetReturningColumns`) plans
//! as `Project → Unnest → Project`. The functions of one `ROWS FROM` share
//! that `Unnest`, which walks their lists in lockstep and pads the ones that
//! end early with NULL. A function with no list expansion is a table source
//! the provider plans itself. A multi-argument `unnest` is the `ROWS FROM` of
//! one `unnest` per argument.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::definition_plan::{FunctionRelation, FunctionRelationCall};
use crate::planner::{PlannerContext, SetReturningColumns, SqlToRel};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    Column, DFSchema, Result, Spans, TableReference, UnnestOptions, not_impl_err,
    plan_err,
};
use datafusion_expr::expr::WindowFunction;
use datafusion_expr::{
    Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Subquery,
    WindowFunctionDefinition,
};
use sqlparser::ast::{
    DataType as SQLDataType, Expr as SQLExpr, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, ObjectName, TableAlias, TableFunctionColumnDef,
};

/// One function call of a FROM item, as written.
pub(super) struct SetReturningCall {
    pub name: ObjectName,
    pub args: Vec<FunctionArg>,
    pub column_defs: Vec<TableFunctionColumnDef>,
}

impl SetReturningCall {
    /// The call a `ROWS FROM` item or a `TABLE(...)` operand spells as a
    /// function expression.
    pub fn from_function_expr(
        expr: &SQLExpr,
        column_defs: &[TableFunctionColumnDef],
    ) -> Result<Self> {
        let SQLExpr::Function(function) = expr else {
            return not_impl_err!("TableFunction with non-function expression: {expr:?}");
        };
        let args = match &function.args {
            FunctionArguments::List(list) => list.args.clone(),
            FunctionArguments::None => Vec::new(),
            other => {
                return not_impl_err!("Unsupported table function arguments: {other:?}");
            }
        };
        Ok(Self {
            name: function.name.clone(),
            args,
            column_defs: column_defs.to_vec(),
        })
    }

    /// Whether the call is PostgreSQL's multi-argument `unnest`, which a FROM
    /// item reads as `ROWS FROM` of one-argument `unnest` calls, one per
    /// argument: an unqualified `unnest` of more than one argument with no
    /// column definition list.
    fn expands_as_rows_from(&self, reference: &TableReference) -> bool {
        reference.schema().is_none()
            && reference.table() == "unnest"
            && self.args.len() > 1
            && self.column_defs.is_empty()
    }

    /// `UNNEST(array, ...)` spelled as the `unnest` call it is.
    pub fn unnest(array_exprs: &[SQLExpr]) -> Self {
        Self {
            name: ObjectName::from(vec![Ident::new("unnest")]),
            args: array_exprs
                .iter()
                .map(|expr| FunctionArg::Unnamed(FunctionArgExpr::Expr(expr.clone())))
                .collect(),
            column_defs: Vec::new(),
        }
    }
}

const LIST_COLUMN_PREFIX: &str = "__srf_";
/// Field metadata key a provider sets on a function relation's column whose
/// name the function's declaration gives: an OUT parameter, or a field of a
/// composite result. Such a column keeps its name against a bare table alias,
/// which names only a column that carries no mark. A provider marks a list
/// column by aliasing its expression with this metadata.
const FUNCTION_RESULT_NAME_METADATA_KEY: &str = "pg_function_result_name";
/// The mark's value on a field of a composite result.
const FUNCTION_RESULT_FIELD: &str = "field";
const ORDINALITY_COLUMN: &str = "ordinality";

/// Split a provider's declared-name mark off the list expression it aliases.
fn declared_result_name(list: Expr) -> (Expr, Option<FieldMetadata>) {
    match list {
        Expr::Alias(alias)
            if alias.metadata.as_ref().is_some_and(|metadata| {
                metadata
                    .inner()
                    .contains_key(FUNCTION_RESULT_NAME_METADATA_KEY)
            }) =>
        {
            (*alias.expr, alias.metadata)
        }
        list => (list, None),
    }
}

impl SqlToRel<'_> {
    /// Plan the function calls of one FROM item.
    pub(super) fn plan_function_relations(
        &self,
        calls: Vec<SetReturningCall>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        // The FROM items before this one are in scope for the arguments,
        // nearer than any enclosing query.
        let siblings = planner_context.outer_from_schema();
        let empty_argument_schema = DFSchema::empty();
        let argument_schema = siblings.as_deref().unwrap_or(&empty_argument_schema);
        let pushed = siblings
            .as_ref()
            .map(|schema| planner_context.push_outer_query_schema(Arc::clone(schema)));
        let single_call = calls.len() == 1;
        // A column definition list, on a call or as a typed alias column
        // list, declares the row type of a function returning `record`.
        let defines_columns = calls.iter().any(|call| !call.column_defs.is_empty())
            || alias.as_ref().is_some_and(|alias| {
                alias
                    .columns
                    .iter()
                    .any(|column| column.data_type.is_some())
            });
        let planned = self.plan_function_relations_in_scope(
            calls,
            with_ordinality,
            alias,
            argument_schema,
            planner_context,
        );
        if let Some(depth) = pushed {
            planner_context.pop_outer_query_schema(depth);
        }
        let (plan, alias) = planned?;
        // One function that returns a scalar, without ordinality, is read
        // whole as that scalar: `x` over `f() AS x` or `f() AS x(y)` is the
        // function's value. A composite result, a column definition list,
        // several functions or an ordinality column make a record.
        if single_call
            && !with_ordinality
            && !defines_columns
            && plan.schema().fields().len() == 1
        {
            let (qualifier, field) = plan.schema().qualified_field(0);
            let composite = field
                .metadata()
                .get(FUNCTION_RESULT_NAME_METADATA_KEY)
                .is_some_and(|kind| kind == FUNCTION_RESULT_FIELD);
            let relation = match &alias {
                Some(alias) => Some(TableReference::bare(
                    self.ident_normalizer.normalize(alias.name.clone()),
                )),
                None => qualifier.cloned(),
            };
            let column = match alias.as_ref().and_then(|alias| alias.columns.first()) {
                Some(column) => self.ident_normalizer.normalize(column.name.clone()),
                None => field.name().clone(),
            };
            if !composite && let Some(relation) = relation {
                planner_context.set_scalar_function_relation(relation, column);
            }
        }
        let Some(siblings) = siblings else {
            return Ok((plan, alias));
        };
        // A call that read a sibling item is evaluated once per row of that
        // item: the join it sits in resolves the correlation.
        let outer_ref_columns = plan.all_out_ref_exprs();
        let reads_sibling = outer_ref_columns.iter().any(|expr| {
            matches!(expr, Expr::OuterReferenceColumn(_, column) if siblings.has_column(column))
        });
        if !reads_sibling {
            return Ok((plan, alias));
        }
        Ok((
            LogicalPlan::Subquery(Subquery {
                subquery: Arc::new(plan),
                outer_ref_columns,
                spans: Spans::new(),
            }),
            alias,
        ))
    }

    fn plan_function_relations_in_scope(
        &self,
        calls: Vec<SetReturningCall>,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        argument_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        // A multi-argument `unnest` is several functions, however it is written.
        let single_call = match calls.as_slice() {
            [call] => !call.expands_as_rows_from(
                &self.object_name_to_table_reference(call.name.clone())?,
            ),
            _ => false,
        };
        // `AS t(a int, b text)` types the alias columns: that is the column
        // definition list of the one function the item calls.
        let typed_alias_columns: Vec<(Ident, SQLDataType)> = alias
            .as_ref()
            .filter(|_| single_call)
            .map(|table_alias| {
                table_alias
                    .columns
                    .iter()
                    .filter_map(|column| {
                        column
                            .data_type
                            .clone()
                            .map(|data_type| (column.name.clone(), data_type))
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|typed| {
                !typed.is_empty()
                    && alias.as_ref().is_some_and(|table_alias| {
                        typed.len() == table_alias.columns.len()
                    })
            })
            .unwrap_or_default();
        let mut columns: Vec<(String, Expr)> = Vec::new();
        // The declared-name mark of each list column, by position.
        let mut declared_names: Vec<Option<FieldMetadata>> = Vec::new();
        let mut record_columns = Vec::new();
        let mut relation_name = None;
        let mut definition_calls = Vec::new();
        // Earlier FROM items are correlated inputs, not columns of the
        // function relation's own one-row input. They are on the outer-query
        // stack above, so expression binding must use an empty local schema;
        // `argument_schema` remains available to the provider for declared
        // type checks and output planning.
        let local_argument_schema = DFSchema::empty();
        for call in calls {
            let reference = self.object_name_to_table_reference(call.name.clone())?;
            let expands = call.expands_as_rows_from(&reference);
            let name = reference.table();
            // A schema-qualified call such as `m_fn.series(3)` must resolve
            // against that schema. Resolving the bare name alone only succeeds
            // when the schema happens to sit on the search path. The relation
            // itself is still named for the function's bare name, the way
            // PostgreSQL names it.
            let resolved_name = match reference.schema() {
                Some(schema) => format!("{schema}.{name}"),
                None => name.to_string(),
            };
            relation_name.get_or_insert_with(|| name.to_string());
            let args = self.plan_table_function_args(
                name,
                call.args,
                &local_argument_schema,
                planner_context,
            )?;
            let column_definitions = call
                .column_defs
                .iter()
                .map(|def| (&def.name, &def.data_type))
                .chain(
                    typed_alias_columns
                        .iter()
                        .map(|(name, data_type)| (name, data_type)),
                )
                .map(|(name, data_type)| {
                    let field = self.convert_data_type_to_field(data_type)?;
                    let name = self.ident_normalizer.normalize(name.clone());
                    Ok(Arc::new(field.as_ref().clone().with_name(name)))
                })
                .collect::<Result<Vec<FieldRef>>>()?;
            if self.context_provider.plans_definitions_as_written() {
                definition_calls.push(FunctionRelationCall {
                    name: resolved_name.clone(),
                    args: args.clone(),
                    column_definitions: column_definitions.clone(),
                });
            }
            // A multi-argument `unnest` is one `unnest` of each argument, each
            // argument planned once above: every one-argument overload, a
            // record-returning one included, composes in the shared `Unnest`.
            let functions: Vec<Vec<Expr>> = if expands {
                args.into_iter().map(|arg| vec![arg]).collect()
            } else {
                vec![args]
            };
            for args in functions {
                match self.context_provider.plan_set_returning_function(
                    &resolved_name,
                    &args,
                    argument_schema,
                    Some(&column_definitions),
                )? {
                    Some(SetReturningColumns::Lists(output)) => {
                        for (column, list) in output {
                            let (list, declared) = declared_result_name(list);
                            declared_names.push(declared);
                            columns.push((column, list));
                        }
                    }
                    Some(SetReturningColumns::Rows(rows)) => {
                        record_columns.push(columns.len());
                        declared_names.push(None);
                        columns.push((name.to_owned(), rows));
                    }
                    None if name == "unnest" => {
                        for arg in args {
                            Self::check_unnest_arg(&arg, argument_schema)?;
                            declared_names.push(None);
                            columns.push((name.to_string(), arg));
                        }
                    }
                    None if single_call => {
                        return self.plan_table_source_relation(
                            &resolved_name,
                            name,
                            args,
                            &column_definitions,
                            with_ordinality,
                            alias,
                        );
                    }
                    None => {
                        return not_impl_err!(
                            "ROWS FROM over {name}, which does not expand as lists"
                        );
                    }
                }
            }
        }
        let Some(relation_name) = relation_name else {
            return plan_err!("ROWS FROM needs at least one function");
        };
        if columns.is_empty() {
            return plan_err!("{relation_name} produces no columns");
        }

        let internal: Vec<String> = (0..columns.len())
            .map(|index| format!("{LIST_COLUMN_PREFIX}{index}"))
            .collect();
        let lists = columns
            .iter()
            .zip(&internal)
            .map(|((_, expr), name)| expr.clone().alias(name))
            .collect::<Vec<_>>();
        let mut unnested = LogicalPlanBuilder::empty(true)
            .project(lists)?
            .unnest_columns_with_options(
                internal.iter().map(Column::from_name).collect(),
                UnnestOptions::new()
                    .with_preserve_nulls(false)
                    .with_ordinality(with_ordinality),
            )?;

        let mut names = Vec::new();
        let mut name_marks = Vec::new();
        let mut output_columns = Vec::new();
        for (index, (((name, _), internal), declared)) in columns
            .into_iter()
            .zip(&internal)
            .zip(declared_names)
            .enumerate()
        {
            if record_columns.contains(&index) {
                let field = unnested.schema().field_with_unqualified_name(internal)?;
                let DataType::Struct(fields) = field.data_type() else {
                    return plan_err!("{name} must return a list of records");
                };
                for field in fields {
                    names.push(field.name().clone());
                    name_marks.push(Some(FieldMetadata::from(BTreeMap::from([(
                        FUNCTION_RESULT_NAME_METADATA_KEY.to_string(),
                        FUNCTION_RESULT_FIELD.to_string(),
                    )]))));
                    output_columns
                        .push(Column::from_name(format!("{internal}.{}", field.name())));
                }
            } else {
                names.push(name);
                name_marks.push(declared);
                output_columns.push(Column::from_name(internal));
            }
        }
        if !record_columns.is_empty() {
            unnested = unnested.unnest_columns_with_options(
                record_columns
                    .iter()
                    .map(|index| Column::from_name(&internal[*index]))
                    .collect(),
                UnnestOptions::new(),
            )?;
        }
        let mut alias = alias;
        // A base-type result takes a bare table alias as its column name,
        // unless the function's declaration names it.
        if single_call
            && record_columns.is_empty()
            && names.len() == 1
            && name_marks[0].is_none()
            && let Some(table_alias) = &alias
            && table_alias.columns.is_empty()
        {
            names[0] = self.ident_normalizer.normalize(table_alias.name.clone());
        }
        let mut output: Vec<Expr> = output_columns
            .into_iter()
            .zip(&names)
            .zip(name_marks)
            .map(|((column, name), mark)| match mark {
                Some(mark) => Expr::Column(column).alias_with_metadata(name, Some(mark)),
                None => Expr::Column(column).alias(name),
            })
            .collect();
        if with_ordinality {
            output.push(Expr::Column(Column::from_name(ORDINALITY_COLUMN)));
        }
        // The alias column list names positions, the ordinality column
        // included. Applying it here lets `ROWS FROM` columns that share a
        // default name be told apart before the schema is formed.
        if let Some(table_alias) = alias.as_mut()
            && !table_alias.columns.is_empty()
        {
            if table_alias.columns.len() > output.len() {
                return plan_err!(
                    "Source table contains {} columns but {} names given as column alias",
                    output.len(),
                    table_alias.columns.len()
                );
            }
            for (expr, column) in output.iter_mut().zip(table_alias.columns.drain(..)) {
                let name = self.ident_normalizer.normalize(column.name);
                *expr = expr.clone().unalias().alias(name);
            }
        }
        let mut plan = unnested.project(output)?.build()?;
        if self.context_provider.plans_definitions_as_written() {
            plan = FunctionRelation::new(plan, definition_calls, with_ordinality).into_plan();
        }
        self.qualify_function_relation(plan, alias, &relation_name)
    }

    /// A function the provider plans as a table source of its own.
    fn plan_table_source_relation(
        &self,
        resolved_name: &str,
        name: &str,
        args: Vec<Expr>,
        column_definitions: &[FieldRef],
        with_ordinality: bool,
        alias: Option<TableAlias>,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        let definition_call = self.context_provider.plans_definitions_as_written().then(|| {
            FunctionRelationCall {
                name: resolved_name.to_owned(),
                args: args.clone(),
                column_definitions: column_definitions.to_vec(),
            }
        });
        let provider = self
            .context_provider
            .get_table_function_source_with_columns(
                resolved_name,
                args,
                column_definitions,
            )?;
        let mut plan = if let Some(inline_plan) = provider.get_logical_plan() {
            let inline_plan = inline_plan.into_owned();
            if inline_plan.all_out_ref_exprs().is_empty() {
                LogicalPlanBuilder::scan(name, provider, None)?.build()?
            } else {
                inline_plan
            }
        } else {
            LogicalPlanBuilder::scan(name, provider, None)?.build()?
        };
        if !column_definitions.is_empty() {
            plan = Self::apply_column_definitions(plan, column_definitions, name)?;
        }
        if with_ordinality {
            plan = self.number_rows(plan, name)?;
        }
        // A base-type result with no name of its own takes a bare table alias
        // as its column name, as `FROM f() AS x` names both the relation and
        // its column `x` in PostgreSQL. A column the function's declaration
        // names (an OUT parameter, a composite result's field) keeps that
        // name whatever the alias; the provider marks it.
        let base_columns = plan.schema().fields().len() - usize::from(with_ordinality);
        if base_columns == 1
            && let Some(table_alias) = &alias
            && table_alias.columns.is_empty()
            && !plan
                .schema()
                .field(0)
                .metadata()
                .contains_key(FUNCTION_RESULT_NAME_METADATA_KEY)
        {
            let alias_name = self.ident_normalizer.normalize(table_alias.name.clone());
            let mut output: Vec<Expr> = plan
                .schema()
                .columns()
                .into_iter()
                .map(Expr::Column)
                .collect();
            output[0] = output[0].clone().alias(alias_name);
            plan = LogicalPlanBuilder::from(plan).project(output)?.build()?;
        }
        if let Some(call) = definition_call {
            plan = FunctionRelation::new(plan, vec![call], with_ordinality).into_plan();
        }
        self.qualify_function_relation(plan, alias, name)
    }

    /// A FROM item is addressed by its alias, or by the function's name when
    /// it has none.
    fn qualify_function_relation(
        &self,
        plan: LogicalPlan,
        alias: Option<TableAlias>,
        name: &str,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        if alias.is_some() {
            return Ok((plan, alias));
        }
        Ok((LogicalPlanBuilder::from(plan).alias(name)?.build()?, None))
    }

    /// `AS (name type, ...)` over a table source: the list names and types
    /// the function's columns, so it has to describe exactly those columns.
    fn apply_column_definitions(
        plan: LogicalPlan,
        column_definitions: &[FieldRef],
        name: &str,
    ) -> Result<LogicalPlan> {
        let fields = plan.schema().fields().len();
        if column_definitions.len() != fields {
            return plan_err!(
                "the column definition list names {} columns but {name} returns {fields}",
                column_definitions.len()
            );
        }
        let output = plan
            .schema()
            .columns()
            .into_iter()
            .zip(column_definitions)
            .map(|(column, definition)| {
                let expr = Expr::Column(column);
                let expr = if expr.get_type(plan.schema())? == *definition.data_type() {
                    expr
                } else {
                    Expr::Cast(Cast::new(Box::new(expr), definition.data_type().clone()))
                };
                let mut metadata = definition.metadata().clone();
                metadata
                    .insert("pg_column_definition_list".to_string(), "true".to_string());
                Ok(expr.alias_with_metadata(
                    definition.name(),
                    Some(FieldMetadata::from(metadata)),
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        LogicalPlanBuilder::from(plan).project(output)?.build()
    }

    /// `WITH ORDINALITY` over a table source: number its rows in the order
    /// they come out, as a trailing bigint column.
    fn number_rows(&self, plan: LogicalPlan, name: &str) -> Result<LogicalPlan> {
        let Some(row_number) = self.context_provider.get_window_meta("row_number") else {
            return not_impl_err!(
                "WITH ORDINALITY over {name} needs the row_number window function"
            );
        };
        let ordinal = Expr::from(WindowFunction::new(
            WindowFunctionDefinition::WindowUDF(row_number),
            Vec::new(),
        ))
        .alias(ORDINALITY_COLUMN);
        let numbered = LogicalPlanBuilder::from(plan)
            .window(vec![ordinal])?
            .build()?;
        let mut output: Vec<Expr> = numbered
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let Some(ordinal) = output.pop() else {
            return plan_err!("WITH ORDINALITY over {name} produced no columns");
        };
        output.push(
            Expr::Cast(Cast::new(Box::new(ordinal.unalias()), DataType::Int64))
                .alias(ORDINALITY_COLUMN),
        );
        LogicalPlanBuilder::from(numbered).project(output)?.build()
    }
}
