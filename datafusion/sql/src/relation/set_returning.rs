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
//! the join to resolve. XMLTABLE is such an item too: its row expression,
//! PASSING items, namespace URIs, paths and defaults read the items before
//! it the same way ([`SqlToRel::plan_xml_table`]).
//!
//! A function the provider expands as lists (`SetReturningColumns`) plans
//! as `Project → Unnest → Project`. The functions of one `ROWS FROM` share
//! that `Unnest`, which walks their lists in lockstep and pads the ones that
//! end early with NULL. A function with no list expansion is a table source
//! the provider plans itself; beside other functions its rows are gathered
//! into a list ([`SqlToRel::gathered_rows`]). A multi-argument `unnest` is the
//! `ROWS FROM` of one `unnest` per argument.

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::definition_plan::{FunctionRelation, FunctionRelationCall};
use crate::planner::{
    FUNCTION_ROW_TYPE_METADATA_KEY, PlannerContext, SetReturningColumns, SqlToRel,
};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::refusal_err;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, Spans, TableReference, UnnestOptions,
    not_impl_err, plan_err, sqlstate_datafusion_err,
};
use datafusion_expr::expr::{Alias, Case, WindowFunction};
use datafusion_expr::logical_plan::xml_table::{
    XmlTable, XmlTableColumn, XmlTableColumnKind, XmlTableNamespace, XmlTablePassing,
    XmlTableRelation,
};
use datafusion_expr::{
    Cast, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Subquery,
    WindowFunctionDefinition,
};
use sqlparser::ast::{
    CastKind, DataType as SQLDataType, Expr as SQLExpr, FunctionArg, FunctionArgExpr,
    FunctionArguments, Ident, ObjectName, TableAlias, TableFunctionColumnDef,
    XmlNamespaceDefinition, XmlPassingArgument, XmlPassingMechanism,
    XmlTableColumn as SQLXmlTableColumn, XmlTableColumnOption,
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
    fn expands_as_rows_from(&self, name_parts: &[String]) -> bool {
        matches!(name_parts, [name] if name == "unnest")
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
/// The name an unaliased table collection expression `TABLE(operand)` is
/// addressed by.
const TABLE_COLLECTION_RELATION: &str = "table";

/// The lists a FROM item unnests side by side: each column's name and list
/// expression, the mark of each that states its declared name or, for a list
/// of records, their type, and the positions of the lists of records, which
/// spread into one column per field.
struct UnnestedColumns {
    columns: Vec<(String, Expr)>,
    declared_names: Vec<Option<FieldMetadata>>,
    record_columns: Vec<usize>,
}

/// Split a provider's mark, of a declared name or row type, off the list
/// expression it aliases.
fn declared_result(list: Expr) -> (Expr, Option<FieldMetadata>) {
    match list {
        Expr::Alias(alias)
            if alias.metadata.as_ref().is_some_and(|metadata| {
                let marks = metadata.inner();
                marks.contains_key(FUNCTION_RESULT_NAME_METADATA_KEY)
                    || marks.contains_key(FUNCTION_ROW_TYPE_METADATA_KEY)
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
        let (planned, siblings) =
            with_sibling_scope(planner_context, |argument_schema, planner_context| {
                self.plan_function_relations_in_scope(
                    calls,
                    with_ordinality,
                    alias,
                    argument_schema,
                    planner_context,
                )
            });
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
        Ok((correlated_with_siblings(plan, siblings.as_deref()), alias))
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
            [call] => {
                !call.expands_as_rows_from(&self.normalized_function_name_parts(&call.name)?)
            }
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
        // The mark of each list column, by position.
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
            let name_parts = self.normalized_function_name_parts(&call.name)?;
            let expands = call.expands_as_rows_from(&name_parts);
            let Some(name) = name_parts.last().map(String::as_str) else {
                return plan_err!("a function in FROM needs a name");
            };
            // A qualified call such as `m_fn.series(3)` must resolve against
            // the qualifier. The provider reads the written parts itself: a
            // part may hold a `.`, and a name of several parts may reach a
            // package member. The relation is named for the function's last
            // part, the way PostgreSQL names it.
            relation_name.get_or_insert_with(|| name.to_string());
            let variadic = crate::utils::writes_variadic(&call.args)?;
            let args = self.plan_table_function_args(
                &name_parts,
                call.args,
                variadic,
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
            let mut definition = self.context_provider.plans_definitions_as_written().then(|| {
                FunctionRelationCall {
                    name: name_parts.join("."),
                    function: None,
                    routine: None,
                    args: args.clone(),
                    column_definitions: column_definitions.clone(),
                }
            });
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
                    &name_parts,
                    &args,
                    variadic,
                    argument_schema,
                    Some(&column_definitions),
                    // Multi-argument unnest is retained as written, not as
                    // the last of its one-argument expansions.
                    definition.as_mut().filter(|_| !expands),
                )? {
                    Some(SetReturningColumns::Lists(output)) => {
                        for (column, list) in output {
                            let (list, declared) = declared_result(list);
                            declared_names.push(declared);
                            columns.push((column, list));
                        }
                    }
                    Some(SetReturningColumns::Rows(rows)) => {
                        let (rows, declared) = declared_result(rows);
                        record_columns.push(columns.len());
                        declared_names.push(declared);
                        columns.push((name.to_owned(), rows));
                    }
                    None if name == "unnest" => {
                        for arg in args {
                            Self::check_unnest_arg(&arg, argument_schema)?;
                            // An array of a composite type unnests to the
                            // composite's fields, each a column of the
                            // relation, as PostgreSQL's `unnest` does.
                            if matches!(
                                arg.get_type(argument_schema)?,
                                DataType::List(element)
                                    | DataType::LargeList(element)
                                    | DataType::FixedSizeList(element, _)
                                    if matches!(element.data_type(), DataType::Struct(_))
                            ) {
                                record_columns.push(columns.len());
                            }
                            declared_names.push(None);
                            columns.push((name.to_string(), arg));
                        }
                    }
                    None if single_call => {
                        let source = self.context_provider.get_table_function_source_with_columns(
                            &name_parts,
                            args,
                                variadic,
                            argument_schema,
                            &column_definitions,
                            definition.as_mut(),
                        )?;
                        return self.plan_table_source_relation(
                            source,
                            name,
                            definition,
                            &column_definitions,
                            with_ordinality,
                            alias,
                        );
                    }
                    None => {
                        let source = self
                            .context_provider
                            .get_table_function_source_with_columns(
                                &name_parts,
                                args,
                                variadic,
                                argument_schema,
                                &column_definitions,
                                definition.as_mut(),
                            )?;
                        let plan =
                            Self::table_source_plan(source, name, &column_definitions)?;
                        let field = plan.schema().field(0);
                        let column = field.name().clone();
                        let declared = field
                            .metadata()
                            .get(FUNCTION_RESULT_NAME_METADATA_KEY)
                            .map(|kind| {
                                (FUNCTION_RESULT_NAME_METADATA_KEY.to_string(), kind.clone())
                            });
                        let gathered = self.gathered_rows(name, plan)?;
                        let marks: BTreeMap<_, _> = if gathered.of_records {
                            record_columns.push(columns.len());
                            gathered
                                .row_type
                                .map(|identity| {
                                    (FUNCTION_ROW_TYPE_METADATA_KEY.to_string(), identity)
                                })
                                .into_iter()
                                .collect()
                        } else {
                            declared.into_iter().collect()
                        };
                        declared_names
                            .push((!marks.is_empty()).then(|| FieldMetadata::from(marks)));
                        columns.push((column, gathered.rows));
                    }
                }
            }
            definition_calls.extend(definition);
        }
        let Some(relation_name) = relation_name else {
            return refusal_err!("42601", "ROWS FROM needs at least one function");
        };
        let definition_calls = self
            .context_provider
            .plans_definitions_as_written()
            .then_some(definition_calls);
        self.unnest_function_columns(
            UnnestedColumns {
                columns,
                declared_names,
                record_columns,
            },
            &relation_name,
            single_call,
            with_ordinality,
            alias,
            definition_calls,
        )
    }

    /// The relation of the lists `unnested` names, unnested side by side as
    /// `Project → Unnest → Project`: a list of records spreads into one
    /// column per field, and `with_ordinality` adds the ordinality column.
    /// `definition_calls` are the calls a definition planned to be printed
    /// records the relation by. Unaliased, the relation is named
    /// `relation_name`.
    fn unnest_function_columns(
        &self,
        unnested: UnnestedColumns,
        relation_name: &str,
        single_call: bool,
        with_ordinality: bool,
        alias: Option<TableAlias>,
        definition_calls: Option<Vec<FunctionRelationCall>>,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        let UnnestedColumns {
            columns,
            declared_names,
            record_columns,
        } = unnested;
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
                // The first field states the type of the records.
                let mut row_type = declared;
                for field in fields {
                    names.push(field.name().clone());
                    let mut mark = BTreeMap::from([(
                        FUNCTION_RESULT_NAME_METADATA_KEY.to_string(),
                        FUNCTION_RESULT_FIELD.to_string(),
                    )]);
                    if let Some(row_type) = row_type.take() {
                        mark.extend(row_type.inner().clone());
                    }
                    name_marks.push(Some(FieldMetadata::from(mark)));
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
            self.check_alias_column_count(table_alias, output.len())?;
            for (expr, column) in output.iter_mut().zip(table_alias.columns.drain(..)) {
                let name = self.ident_normalizer.normalize(column.name);
                // The marks of the column say what the function returns,
                // which another name leaves as it is.
                *expr = match expr.clone() {
                    Expr::Alias(output) => Expr::Alias(Alias {
                        relation: None,
                        name,
                        ..output
                    }),
                    other => other.alias(name),
                };
            }
        }
        let mut plan = unnested.project(output)?.build()?;
        if let Some(definition_calls) = definition_calls {
            plan = FunctionRelation::new(plan, definition_calls, with_ordinality).into_plan();
        }
        self.qualify_function_relation(plan, alias, relation_name)
    }

    /// Oracle's table collection expression `TABLE(operand)` over an operand
    /// that is no function call: the rows of the collection the operand
    /// evaluates to, as the provider expands it
    /// (`ContextProvider::plan_table_collection`). The operand reads the FROM
    /// items before it, as a function's arguments do. Unaliased, the item is
    /// named `table`. A definition planned to be printed records its FROM
    /// items as calls, which this item is not, so it is refused there.
    pub(super) fn plan_table_collection(
        &self,
        operand: &SQLExpr,
        alias: Option<TableAlias>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        if self.context_provider.plans_definitions_as_written() {
            return not_impl_err!("a definition reading TABLE({operand}) is not supported");
        }
        let (planned, siblings) =
            with_sibling_scope(planner_context, |argument_schema, planner_context| {
                let collection = self.sql_expr_to_logical_expr(
                    operand,
                    &DFSchema::empty(),
                    planner_context,
                )?;
                let unnested = match self
                    .context_provider
                    .plan_table_collection(collection, argument_schema)?
                {
                    SetReturningColumns::Lists(output) => {
                        let (columns, declared_names) = output
                            .into_iter()
                            .map(|(column, list)| {
                                let (list, declared) = declared_result(list);
                                ((column, list), declared)
                            })
                            .unzip();
                        UnnestedColumns {
                            columns,
                            declared_names,
                            record_columns: Vec::new(),
                        }
                    }
                    SetReturningColumns::Rows(rows) => {
                        let (rows, declared) = declared_result(rows);
                        UnnestedColumns {
                            columns: vec![(TABLE_COLLECTION_RELATION.to_owned(), rows)],
                            declared_names: vec![declared],
                            record_columns: vec![0],
                        }
                    }
                };
                self.unnest_function_columns(
                    unnested,
                    TABLE_COLLECTION_RELATION,
                    true,
                    false,
                    alias,
                    None,
                )
            });
        let (plan, alias) = planned?;
        Ok((correlated_with_siblings(plan, siblings.as_deref()), alias))
    }

    /// The rows of a function the provider plans as a table source, named and
    /// typed by the call's column definition list where it has one.
    fn table_source_plan(
        provider: Arc<dyn datafusion_expr::TableSource>,
        name: &str,
        column_definitions: &[FieldRef],
    ) -> Result<LogicalPlan> {
        let correlated = provider
            .get_logical_plan()
            .map(Cow::into_owned)
            .filter(|plan| !plan.all_out_ref_exprs().is_empty());
        let plan = match correlated {
            Some(plan) => plan,
            None => LogicalPlanBuilder::scan(name, provider, None)?.build()?,
        };
        if column_definitions.is_empty() {
            return Ok(plan);
        }
        Self::apply_column_definitions(plan, column_definitions, name)
    }

    /// A function the provider plans as a table source of its own.
    fn plan_table_source_relation(
        &self,
        provider: Arc<dyn datafusion_expr::TableSource>,
        name: &str,
        definition_call: Option<FunctionRelationCall>,
        column_definitions: &[FieldRef],
        with_ordinality: bool,
        alias: Option<TableAlias>,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        let mut plan = Self::table_source_plan(provider, name, column_definitions)?;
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
        if let Some(table_alias) = &alias {
            self.check_alias_column_count(table_alias, plan.schema().fields().len())?;
        }
        if let Some(call) = definition_call {
            plan = FunctionRelation::new(plan, vec![call], with_ordinality).into_plan();
        }
        self.qualify_function_relation(plan, alias, name)
    }

    /// A column alias list names at most the columns the function relation
    /// has, its ordinality column included: `unnest(a) AS x(y, z)` is 42P10.
    fn check_alias_column_count(&self, alias: &TableAlias, available: usize) -> Result<()> {
        let specified = alias.columns.len();
        if specified <= available {
            return Ok(());
        }
        Err(sqlstate_datafusion_err(
            "42P10",
            format!(
                "table \"{}\" has {available} columns available but {specified} columns specified",
                self.ident_normalizer.normalize(alias.name.clone())
            ),
        ))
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
            return refusal_err!("42804",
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

    /// Plan an XMLTABLE item. Its expressions read the FROM items before it,
    /// as a function's arguments do. Each column read by a path converts the
    /// path's result to its declared type through the cast a CAST to that
    /// type plans, and its DEFAULT the same way; the embedding plans the row
    /// source (`ContextProvider::plan_xml_table`), as it owns the language
    /// the paths are written in. Unaliased, the item is named `xmltable`.
    pub(super) fn plan_xml_table(
        &self,
        clause: XmlTableClause<'_>,
        alias: Option<TableAlias>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Option<TableAlias>)> {
        if let Some(table_alias) = &alias
            && table_alias.columns.len() > clause.columns.len()
        {
            return Err(sqlstate_datafusion_err(
                "42P10",
                format!(
                    "XMLTABLE function has {} columns available but {} columns specified",
                    clause.columns.len(),
                    table_alias.columns.len()
                ),
            ));
        }
        let (planned, siblings) =
            with_sibling_scope(planner_context, |schema, planner_context| {
                let table = self.bind_xml_table(&clause, planner_context)?;
                if self.context_provider.plans_definitions_as_written() {
                    let source = self.context_provider.plan_xml_table(table.clone(), schema)?;
                    return Ok(XmlTableRelation::new(source, table).into_plan());
                }
                self.context_provider.plan_xml_table(table, schema)
            });
        let plan = match correlated_with_siblings(planned?, siblings.as_deref()) {
            // A definition planned to be printed keeps the LATERAL the query
            // wrote over an item that reads nothing before it, as
            // `create_relation_subquery_ref` keeps it over a derived table.
            plan if clause.lateral
                && !matches!(plan, LogicalPlan::Subquery(_))
                && self.context_provider.plans_definitions_as_written() =>
            {
                LogicalPlan::Subquery(Subquery {
                    subquery: Arc::new(plan),
                    outer_ref_columns: Vec::new(),
                    spans: Spans::new(),
                })
            }
            plan => plan,
        };
        self.qualify_function_relation(plan, alias, XML_TABLE_RELATION)
    }

    /// Bind an XMLTABLE clause with the FROM items before it on the
    /// outer-query stack: its expressions read those items as outer
    /// references and no columns of their own.
    fn bind_xml_table(
        &self,
        clause: &XmlTableClause<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<XmlTable> {
        let local = DFSchema::empty();
        // OraDB's RETURNING SEQUENCE BY REF, its XMLTABLE without a COLUMNS
        // clause and a DEFAULT namespace are bound as written; the embedding
        // that plans the row source decides which of them its dialect takes.
        let row_expression =
            self.sql_expr_to_logical_expr(clause.row_expression, &local, planner_context)?;
        let mut namespaces = Vec::with_capacity(clause.namespaces.len());
        for namespace in clause.namespaces {
            namespaces.push(XmlTableNamespace {
                name: namespace
                    .name
                    .clone()
                    .map(|name| self.ident_normalizer.normalize(name)),
                uri: self.sql_expr_to_logical_expr(&namespace.uri, &local, planner_context)?,
            });
        }
        let mut passing = Vec::with_capacity(clause.passing.len());
        for item in clause.passing {
            passing.push(XmlTablePassing {
                name: item
                    .alias
                    .clone()
                    .map(|alias| self.ident_normalizer.normalize(alias)),
                value: self.sql_expr_to_logical_expr(&item.expr, &local, planner_context)?,
                by_value: [&item.mechanism, &item.trailing_mechanism]
                    .into_iter()
                    .any(|mechanism| mechanism == &Some(XmlPassingMechanism::ByValue)),
            });
        }
        let positions = clause
            .columns
            .iter()
            .enumerate()
            .filter(|(_, column)| {
                matches!(column.option, XmlTableColumnOption::NamedInfo { .. })
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let raw_schema = XmlTable::raw_schema(&positions)?;
        let mut columns = Vec::with_capacity(clause.columns.len());
        for (index, column) in clause.columns.iter().enumerate() {
            let name = self.ident_normalizer.normalize(column.name.clone());
            let kind = match &column.option {
                XmlTableColumnOption::ForOrdinality => XmlTableColumnKind::Ordinality,
                XmlTableColumnOption::NamedInfo {
                    r#type,
                    path,
                    default,
                    default_on_empty,
                    on_error,
                    nullable,
                } => {
                    // Neither PostgreSQL nor OraDB writes ON EMPTY or ON
                    // ERROR in an XMLTABLE column.
                    if default_on_empty.is_some() || on_error.is_some() {
                        return Err(sqlstate_datafusion_err(
                            "42601",
                            "syntax error at or near \"ON\"",
                        ));
                    }
                    let declared = self.convert_data_type_to_field(r#type)?;
                    let path = path
                        .as_ref()
                        .map(|path| self.sql_expr_to_logical_expr(path, &local, planner_context))
                        .transpose()?;
                    let default = default
                        .as_ref()
                        .map(|default| {
                            self.sql_expr_to_logical_expr(default, &local, planner_context)
                        })
                        .transpose()?;
                    let raw = Expr::Column(Column::from_name(XmlTable::raw_column(index)));
                    let converted = self.finish_cast_expr(
                        raw.clone(),
                        r#type,
                        CastKind::Cast,
                        None,
                        &raw_schema,
                    )?;
                    // The DEFAULT stands for an empty path result only: an
                    // empty element is a value.
                    let value = match &default {
                        None => converted,
                        Some(default) => Expr::Case(Case::new(
                            None,
                            vec![(
                                Box::new(raw.is_null()),
                                Box::new(self.finish_cast_expr(
                                    default.clone(),
                                    r#type,
                                    CastKind::Cast,
                                    None,
                                    &raw_schema,
                                )?),
                            )],
                            Some(Box::new(converted)),
                        )),
                    };
                    XmlTableColumnKind::Value {
                        declared,
                        path,
                        default,
                        not_null: !*nullable,
                        value,
                    }
                }
            };
            columns.push(XmlTableColumn { name, kind });
        }
        Ok(XmlTable {
            namespaces,
            row_expression,
            passing,
            returning_sequence_by_ref: clause.returning_sequence_by_ref,
            columns,
        })
    }
}

/// The parts of an XMLTABLE FROM item, as written.
pub(super) struct XmlTableClause<'a> {
    /// Written `LATERAL`.
    pub lateral: bool,
    pub namespaces: &'a [XmlNamespaceDefinition],
    pub row_expression: &'a SQLExpr,
    pub passing: &'a [XmlPassingArgument],
    /// Written OraDB `RETURNING SEQUENCE BY REF`.
    pub returning_sequence_by_ref: bool,
    /// Empty when an OraDB XMLTABLE wrote no COLUMNS clause.
    pub columns: &'a [SQLXmlTableColumn],
}

/// The name of an XMLTABLE item that has no alias: PostgreSQL names its
/// range-table entry `xmltable`.
const XML_TABLE_RELATION: &str = "xmltable";

/// Run `plan` with the FROM items written before the one being planned on
/// the outer-query stack, nearer than any enclosing query, as the
/// expressions of a function or XMLTABLE item read them. `plan` gets those
/// items' schema (empty for the first item), and they are returned beside
/// its result.
fn with_sibling_scope<T>(
    planner_context: &mut PlannerContext,
    plan: impl FnOnce(&DFSchema, &mut PlannerContext) -> Result<T>,
) -> (Result<T>, Option<DFSchemaRef>) {
    let siblings = planner_context.outer_from_schema();
    let empty = DFSchema::empty();
    let pushed = siblings
        .as_ref()
        .map(|schema| planner_context.push_outer_query_schema(Arc::clone(schema)));
    let planned = plan(siblings.as_deref().unwrap_or(&empty), planner_context);
    if let Some(depth) = pushed {
        planner_context.pop_outer_query_schema(depth);
    }
    (planned, siblings)
}

/// `plan` as the FROM item it is: an item that read a sibling item is
/// evaluated once per row of that item, a correlated subquery the join it
/// sits in resolves.
fn correlated_with_siblings(plan: LogicalPlan, siblings: Option<&DFSchema>) -> LogicalPlan {
    let Some(siblings) = siblings else {
        return plan;
    };
    let outer_ref_columns = plan.all_out_ref_exprs();
    let reads_sibling = outer_ref_columns.iter().any(|expr| {
        matches!(expr, Expr::OuterReferenceColumn(_, column) if siblings.has_column(column))
    });
    if !reads_sibling {
        return plan;
    }
    LogicalPlan::Subquery(Subquery {
        subquery: Arc::new(plan),
        outer_ref_columns,
        spans: Spans::new(),
    })
}
