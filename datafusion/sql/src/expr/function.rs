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

use crate::definition_plan::{
    FunctionRelationCall, SetReturningCall, WithQuery, as_definition_node,
};
use crate::planner::{
    BoundCall, FUNCTION_ROW_TYPE_METADATA_KEY, PlannerContext, PlannerResult,
    RawAggregateExpr, RawCallForm, RawWindowExpr, RoutineCallKind, SqlToRel,
    WholeRowSource,
};
use super::expanded_calls::{over_calls, take_calls};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{refusal_datafusion_err, refusal_err};
use datafusion_common::tree_node::TreeNode;
use datafusion_expr::graph_functions::GraphFunction;
use datafusion_expr::logical_plan::tree_node::EnteredQueries;
use datafusion_expr::row_pattern::RowPatternFunction;
use datafusion_expr::{Distinct, DistinctOn, LogicalPlan, Projection};

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::{
    Column, DFSchema, DataFusionError, DataFusionSqlStateError, Dependency, Diagnostic,
    MissingFromEntryReference, Result, ScalarValue, Spans, TableReference,
    internal_datafusion_err,
    internal_err, not_impl_err, plan_err, sqlstate_datafusion_err,
};
use datafusion_expr::{
    AggregateUDF, Expr, ExprSchemable, LogicalPlanBuilder, Operator, ScalarUDF, SortExpr,
    Subquery, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition, expr,
    expr::{
        BinaryExpr, Case, NullTreatment, ScalarFunction, Unnest, WildcardOptions,
        WindowFunction,
    },
};
use datafusion_expr::utils::{
    ORACLE_VECTOR_DIMENSION_COUNT, ORACLE_VECTOR_ELEMENT_FORMAT,
    ORACLE_VECTOR_KEYWORD_METADATA_KEY, ORACLE_VECTOR_METRIC, ORACLE_VECTOR_STORAGE,
};
use sqlparser::ast::{
    AstBox as SQLBox, DuplicateTreatment, Expr as SQLExpr,
    Function as SQLFunction, FunctionArg, FunctionArgExpr, FunctionArgOperator, FunctionArgumentClause,
    FunctionArgumentList, FunctionArguments, ListAggOnOverflow, ObjectName,
    OracleDecodeArgumentsError, OracleVectorKeyword, OrderByExpr, Spanned, Value,
    VectorUnconstrainedPosition, WindowSpec, WindowType,
};
use std::collections::BTreeMap;
use std::sync::Arc;

/// The argument an Oracle vector function's keyword is: the keyword as a
/// `Utf8` literal marked with the position it fills
/// ([`ORACLE_VECTOR_KEYWORD_METADATA_KEY`]), which the function binding reads
/// as the metric, element format or storage the SQL named, or as the `*` that
/// leaves the dimension count or element format unconstrained or the storage
/// its default.
pub(crate) fn oracle_vector_keyword_literal(keyword: OracleVectorKeyword) -> Expr {
    let position = match keyword {
        OracleVectorKeyword::ElementFormat(_) => ORACLE_VECTOR_ELEMENT_FORMAT,
        OracleVectorKeyword::Storage(_) => ORACLE_VECTOR_STORAGE,
        OracleVectorKeyword::Metric(_) => ORACLE_VECTOR_METRIC,
        OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::DimensionCount) => {
            ORACLE_VECTOR_DIMENSION_COUNT
        }
        OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::ElementFormat) => {
            ORACLE_VECTOR_ELEMENT_FORMAT
        }
        OracleVectorKeyword::Unconstrained(VectorUnconstrainedPosition::Storage) => {
            ORACLE_VECTOR_STORAGE
        }
    };
    Expr::Literal(
        ScalarValue::Utf8(Some(keyword.to_string())),
        Some(FieldMetadata::new(BTreeMap::from([(
            ORACLE_VECTOR_KEYWORD_METADATA_KEY.to_string(),
            position.to_string(),
        )]))),
    )
}

/// `error`, a refusal of a call, reported at the call's name `span`.
fn at_call_span(error: DataFusionError, span: Option<datafusion_common::Span>) -> DataFusionError {
    let message = error.to_string();
    error.with_diagnostic(Diagnostic::new_error(message, span))
}

fn convert_null_treatment(value: sqlparser::ast::NullTreatment) -> NullTreatment {
    match value {
        sqlparser::ast::NullTreatment::IgnoreNulls => NullTreatment::IgnoreNulls,
        sqlparser::ast::NullTreatment::RespectNulls => NullTreatment::RespectNulls,
    }
}

/// Arguments for a function call extracted from the SQL AST
#[derive(Debug)]
struct FunctionArgs<'a> {
    /// Function name
    name: &'a ObjectName,
    /// Argument expressions
    args: &'a [FunctionArg],
    /// ORDER BY clause, if any
    order_by: &'a [OrderByExpr],
    /// OVER clause, if any
    over: Option<&'a WindowType>,
    /// FILTER clause, if any
    filter: Option<&'a SQLBox<SQLExpr>>,
    /// NULL treatment clause, if any
    null_treatment: Option<NullTreatment>,
    /// DISTINCT
    distinct: bool,
    /// WITHIN GROUP clause, if any
    within_group: &'a [OrderByExpr],
    /// LISTAGG's ON OVERFLOW clause, if any
    on_overflow: Option<&'a ListAggOnOverflow>,
    /// Was the function called without parenthesis, i.e. could this also be a column reference?
    function_without_parentheses: bool,
}

impl<'a> FunctionArgs<'a> {
    fn try_new(function: &'a SQLFunction) -> Result<Self> {
        let name = &function.name;
        let args = &function.args;
        let over = function.over.as_ref();
        let filter = function.filter.as_ref();
        let mut null_treatment = function.null_treatment.as_ref();
        let within_group = function.within_group.as_slice();

        // Handle no argument form (aka `current_time`  as opposed to `current_time()`)
        let FunctionArguments::List(args) = args else {
            return Ok(Self {
                name,
                args: &[],
                order_by: &[],
                over,
                filter,
                null_treatment: null_treatment.cloned().map(convert_null_treatment),
                distinct: false,
                within_group,
                on_overflow: None,
                function_without_parentheses: matches!(args, FunctionArguments::None),
            });
        };

        let FunctionArgumentList {
            duplicate_treatment,
            args,
            clauses,
            ..
        } = args;

        let distinct = match duplicate_treatment {
            Some(DuplicateTreatment::Distinct) => true,
            Some(DuplicateTreatment::All) => false,
            None => false,
        };

        // Pull out argument handling
        let mut order_by = None;
        let mut on_overflow = None;
        for clause in clauses {
            match clause {
                FunctionArgumentClause::IgnoreOrRespectNulls(nt) => {
                    if null_treatment.is_some() {
                        return not_impl_err!(
                            "Calling {name}: Duplicated null treatment clause"
                        );
                    }
                    null_treatment = Some(nt);
                }
                FunctionArgumentClause::OrderBy(oby) => {
                    if order_by.is_some() {
                        if !within_group.is_empty() {
                            return refusal_err!(
                                "42601",
                                "cannot use multiple ORDER BY clauses with WITHIN GROUP"
                            );
                        }
                        return not_impl_err!(
                            "Calling {name}: Duplicated ORDER BY clause in function arguments"
                        );
                    }
                    order_by = Some(oby.as_slice());
                }
                FunctionArgumentClause::Limit(limit) => {
                    return not_impl_err!(
                        "Calling {name}: LIMIT not supported in function arguments: {limit}"
                    );
                }
                FunctionArgumentClause::OnOverflow(overflow) => {
                    if on_overflow.replace(overflow).is_some() {
                        return refusal_err!("42601", "Calling {name}: Duplicated ON OVERFLOW clause");
                    }
                }
                FunctionArgumentClause::Having(having) => {
                    return not_impl_err!(
                        "Calling {name}: HAVING not supported in function arguments: {having}"
                    );
                }
                FunctionArgumentClause::Separator(sep) => {
                    return not_impl_err!(
                        "Calling {name}: SEPARATOR not supported in function arguments: {sep}"
                    );
                }
                // The SQL/JSON forms consume their clauses where they are
                // planned; an ordinary function takes none of them, and a
                // clause nothing consumes would change nothing it says.
                FunctionArgumentClause::JsonNullClause(_)
                | FunctionArgumentClause::JsonReturningClause(_)
                | FunctionArgumentClause::JsonOnEmpty(_)
                | FunctionArgumentClause::JsonOnError(_) => {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!("function {name} does not take the clause {clause}"),
                    ));
                }
                FunctionArgumentClause::JsonPassing(_) => {
                    return not_impl_err!(
                        "Calling {name}: PASSING not supported in function arguments"
                    );
                }
                FunctionArgumentClause::JsonQuotes(quotes) => {
                    return not_impl_err!(
                        "Calling {name}: QUOTES clause not supported in function arguments: {quotes}"
                    );
                }
                FunctionArgumentClause::JsonFormat(format) => {
                    return not_impl_err!(
                        "Calling {name}: FORMAT clause not supported in function arguments: {format}"
                    );
                }
                FunctionArgumentClause::JsonQueryWrapper(jw) => {
                    return not_impl_err!(
                        "Calling {name}: JSON query wrapper not supported in function arguments: {jw}"
                    );
                }
                FunctionArgumentClause::JsonUniqueKeys(uk) => {
                    return not_impl_err!(
                        "Calling {name}: JSON unique keys not supported in function arguments: {uk}"
                    );
                }
                FunctionArgumentClause::OracleJsonPassing(passing) => {
                    return not_impl_err!(
                        "Calling {name}: Oracle JSON PASSING not supported in function arguments: {passing:?}"
                    );
                }
                FunctionArgumentClause::UsingNcharCs
                | FunctionArgumentClause::JsonPretty
                | FunctionArgumentClause::JsonAscii
                | FunctionArgumentClause::JsonTruncate
                | FunctionArgumentClause::VectorReturning { .. }
                | FunctionArgumentClause::JsonScalarNullPolicy(_)
                | FunctionArgumentClause::JsonOrdered
                | FunctionArgumentClause::JsonExtended => {
                    return not_impl_err!(
                        "Calling {name}: Oracle clause requires dialect expression lowering: {clause}"
                    );
                }
            }
        }

        let order_by = order_by.unwrap_or_default();

        Ok(Self {
            name,
            args: args.as_slice(),
            order_by,
            over,
            filter,
            null_treatment: null_treatment.cloned().map(convert_null_treatment),
            distinct,
            within_group,
            on_overflow,
            function_without_parentheses: false,
        })
    }
}

// Helper type for extracting WITHIN GROUP ordering and prepended args
type WithinGroupExtraction = (Vec<SortExpr>, Vec<Expr>, Vec<Option<String>>);

/// Expose the query's already-bound ordering to a scalar aggregate. Generated
/// keys are evaluated once at the original Sort input and stay in scope through
/// the final projection and row limit. Neither row selection nor deduplication
/// moves across the aggregate.
pub fn scalar_subquery_ordering(plan: LogicalPlan) -> Result<(LogicalPlan, Vec<SortExpr>)> {
    let mut used_names = std::collections::HashSet::new();
    let mut entered = EnteredQueries::default();
    plan.apply(|node| {
        used_names.extend(
            node.schema()
                .fields()
                .iter()
                .map(|field| field.name().clone()),
        );
        Ok(entered.below(node))
    })?;
    expose_scalar_subquery_ordering(plan, &mut used_names)
}

fn scalar_subquery_order_key(
    used_names: &mut std::collections::HashSet<String>,
) -> String {
    let mut suffix = used_names.len();
    loop {
        let name = format!("__scalar_subquery_order_{suffix}");
        if used_names.insert(name.clone()) {
            return name;
        }
        suffix += 1;
    }
}

fn materialize_scalar_subquery_ordering(
    input: LogicalPlan,
    ordering: &[SortExpr],
    used_names: &mut std::collections::HashSet<String>,
) -> Result<(LogicalPlan, Vec<SortExpr>)> {
    let mut expressions = input
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    let mut exposed_ordering = Vec::with_capacity(ordering.len());
    for sort in ordering {
        let name = scalar_subquery_order_key(used_names);
        expressions.push(sort.expr.clone().alias(name.clone()));
        exposed_ordering
            .push(sort.with_expr(Expr::Column(Column::new_unqualified(name))));
    }
    let projected = LogicalPlanBuilder::from(input)
        .project(expressions)?
        .build()?;
    Ok((projected, exposed_ordering))
}

fn expose_scalar_subquery_ordering(
    plan: LogicalPlan,
    used_names: &mut std::collections::HashSet<String>,
) -> Result<(LogicalPlan, Vec<SortExpr>)> {
    if let Some(with) = as_definition_node::<WithQuery>(&plan) {
        let (query, ordering) =
            expose_scalar_subquery_ordering(with.query().clone(), used_names)?;
        let items = with
            .items_with_plans()
            .map(|(item, input)| (item.clone(), input.clone()))
            .collect();
        return Ok((
            WithQuery::new(with.recursive, items, query).into_plan(),
            ordering,
        ));
    }

    match plan {
        LogicalPlan::Sort(mut sort) => {
            let (input, ordering) = materialize_scalar_subquery_ordering(
                Arc::unwrap_or_clone(sort.input),
                &sort.expr,
                used_names,
            )?;
            sort.input = Arc::new(input);
            sort.expr = ordering.clone();
            Ok((LogicalPlan::Sort(sort), ordering))
        }
        LogicalPlan::Projection(projection) => {
            let (input, ordering) = expose_scalar_subquery_ordering(
                Arc::unwrap_or_clone(projection.input),
                used_names,
            )?;
            let mut expressions = projection.expr;
            expressions.extend(ordering.iter().map(|sort| sort.expr.clone()));
            // Sort's final trim projection contains column references only.
            // Keep Sort directly below LIMIT so correlated row-limit lowering
            // can use the same keys for its per-domain ranking.
            let columns_only = expressions
                .iter()
                .all(|expr| matches!(expr.clone().unalias(), Expr::Column(_)));
            let projected = match input {
                LogicalPlan::Sort(mut sort) if columns_only => {
                    sort.input = Arc::new(LogicalPlan::Projection(
                        Projection::try_new(expressions, sort.input)?,
                    ));
                    LogicalPlan::Sort(sort)
                }
                input => LogicalPlanBuilder::from(input)
                    .project(expressions)?
                    .build()?,
            };
            Ok((projected, ordering))
        }
        LogicalPlan::Limit(mut limit) => {
            let (input, ordering) = expose_scalar_subquery_ordering(
                Arc::unwrap_or_clone(limit.input),
                used_names,
            )?;
            limit.input = Arc::new(input);
            Ok((LogicalPlan::Limit(limit), ordering))
        }
        LogicalPlan::Distinct(Distinct::On(distinct)) => {
            let Some(ordering) = &distinct.sort_expr else {
                return Ok((LogicalPlan::Distinct(Distinct::On(distinct)), vec![]));
            };
            let (input, exposed_ordering) = materialize_scalar_subquery_ordering(
                distinct.input.as_ref().clone(),
                ordering,
                used_names,
            )?;
            let mut expressions = input.expressions();
            let mut on_expr = Vec::with_capacity(distinct.on_expr.len());
            for expr in &distinct.on_expr {
                if let Some(position) =
                    ordering.iter().position(|sort| sort.expr == *expr)
                {
                    on_expr.push(exposed_ordering[position].expr.clone());
                } else {
                    let name = scalar_subquery_order_key(used_names);
                    expressions.push(expr.clone().alias(name.clone()));
                    on_expr.push(Expr::Column(Column::new_unqualified(name)));
                }
            }
            let input = match input {
                LogicalPlan::Projection(projection) => LogicalPlanBuilder::from(
                    Arc::unwrap_or_clone(projection.input),
                )
                .project(expressions)?
                .build()?,
                _ => return internal_err!("ordering materialization did not project"),
            };
            let mut select_expr = distinct.select_expr;
            select_expr.extend(exposed_ordering.iter().map(|sort| sort.expr.clone()));
            let distinct = DistinctOn::try_new(
                on_expr,
                select_expr,
                Some(exposed_ordering.clone()),
                Arc::new(input),
            )?;
            Ok((
                LogicalPlan::Distinct(Distinct::On(distinct)),
                exposed_ordering,
            ))
        }
        // DISTINCT ALL retains its exact one-column comparison domain. Its
        // query ORDER BY is a Sort above this node; do not reach into nested
        // queries and widen the rows used for duplicate elimination.
        other => Ok((other, vec![])),
    }
}

/// The rows of a function planned as a table source, as one list expression.
pub(crate) struct GatheredRows {
    pub(crate) rows: Expr,
    /// Whether each element is a record of the source's columns.
    pub(crate) of_records: bool,
    /// The identity of the composite type the function returns.
    pub(crate) row_type: Option<String>,
}

impl SqlToRel<'_> {
    /// Catalog keys contain identifier values, not their SQL quoting syntax.
    /// Apply the same configured folding to every component of a qualified name.
    fn normalized_function_name(&self, name: &ObjectName) -> Result<String> {
        self.normalized_function_name_parts(name)
            .map(|parts| self.context_provider.function_key(&parts))
    }

    /// Each part of a function's name as the configured folding reads it: a
    /// quoted part as written, so a part may itself contain a `.`.
    pub(crate) fn normalized_function_name_parts(&self, name: &ObjectName) -> Result<Vec<String>> {
        name.0
            .iter()
            .map(|part| {
                let Some(ident) = part.as_ident() else {
                    return refusal_err!("42601",
                        "Expected an identifier in function name, but found {part:?}"
                    );
                };
                Ok(self.ident_normalizer.normalize(ident.clone()))
            })
            .collect()
    }

    /// The refusal, at `span`, of a call written `name_parts` over `args`
    /// that no function answers to: the provider's report, or, where it
    /// words none, [`crate::planner::undefined_function_error`].
    fn undefined_function(
        &self,
        name_parts: &[String],
        args: &[FunctionArg],
        span: Option<datafusion_common::Span>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<DataFusionError> {
        let mut unresolved_args = || {
            self.function_args_to_expr_with_names(args, schema, planner_context)
                .map(|(arguments, _)| arguments)
        };
        let error = match self.context_provider.undefined_function_error(
            name_parts,
            &mut unresolved_args,
            schema,
        )? {
            Some(error) => error,
            None => crate::planner::undefined_function_error(
                name_parts,
                &unresolved_args()?,
                schema,
            )?,
        };
        Ok(at_call_span(error, span))
    }

    /// Refuse the call `call`, written `name_parts`, when its function does
    /// not take its arguments: the refusal its signature matching or its own
    /// coercion raises, worded by the provider for the written name. An
    /// argument the FROM clause cannot type yet (an ORDER BY key the select
    /// list binds afterwards) leaves the call to the plan's own typing, which
    /// reports the same failure under the function's name.
    fn refuse_mismatched_call(
        &self,
        name_parts: &[String],
        call: &ScalarFunction,
        span: Option<datafusion_common::Span>,
        schema: &DFSchema,
    ) -> Result<()> {
        let Ok(types) = call
            .args
            .iter()
            .map(|argument| argument.get_type(schema))
            .collect::<Result<Vec<_>>>()
        else {
            return Ok(());
        };
        let Err(error) =
            datafusion_expr::type_coercion::functions::data_types_with_scalar_udf(
                &types, &call.func,
            )
        else {
            return Ok(());
        };
        let Some(failure) = error.function_call_failure() else {
            return Ok(());
        };
        let error = self.context_provider.function_call_error(
            name_parts,
            failure,
            &call.func,
            &call.args,
            schema,
        )?;
        Err(at_call_span(error, span))
    }

    pub(super) fn sql_function_to_expr(
        &self,
        function: &SQLFunction,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // Oracle reads a built-in it calls without parentheses (`USER`,
        // `SYSDATE`) as the variable of that name when the PL unit whose
        // statement this is declares one (astrm LANE_C F15 B1, B2).
        // PostgreSQL's SQL value functions are keywords no variable shadows
        // (astrm LANE_B/18 U1, U2).
        if matches!(function.args, FunctionArguments::None)
            && self.context_provider.niladic_functions_yield_to_pl_variables()
            && let [part] = function.name.0.as_slice()
            && let Some(name) = part.as_ident()
            && let Some(variable) =
                self.context_provider.pl_variable(std::slice::from_ref(name))?
        {
            return Ok(variable.value);
        }
        if let Some(rewritten) = self.context_provider.rewrite_function_call(
            function,
            None,
            schema,
            &mut |expression| self.sql_expr_to_logical_expr(expression, schema, planner_context),
        )? {
            return self.sql_function_to_expr(&rewritten, schema, planner_context);
        }

        // A name the dialect says names no function is an undefined
        // function, whatever form or family its spelling would select.
        let name_parts = self.normalized_function_name_parts(&function.name)?;
        if !self.context_provider.function_name_may_resolve(&name_parts) {
            let args = FunctionArgs::try_new(function)?.args;
            return Err(self.undefined_function(
                &name_parts,
                args,
                crate::utils::convert_parser_span(function.name.0[0].span()),
                schema,
                planner_context,
            )?);
        }

        if let Some(arguments) = function
            .oracle_decode_arguments()
            .map_err(|error| match error {
                OracleDecodeArgumentsError::InvalidArity(_) => {
                    refusal_datafusion_err!("42883", "{error}")
                }
                _ => refusal_datafusion_err!("42601", "{error}"),
            })?
        {
            let expression = self.sql_expr_to_logical_expr(
                arguments.expression,
                schema,
                planner_context,
            )?;
            let pairs = arguments.pairs.into_iter().map(|(search, result)| {
                Ok((
                    self.sql_expr_to_logical_expr(search, schema, planner_context)?,
                    self.sql_expr_to_logical_expr(result, schema, planner_context)?,
                ))
            }).collect::<Result<Vec<_>>>()?;
            let else_expr = arguments
                .default
                .map(|default| self.sql_expr_to_logical_expr(default, schema, planner_context))
                .transpose()?;
            if let Some(planned) = self.context_provider.plan_null_matching_case(
                &expression, &pairs, else_expr.as_ref(), schema,
            )? {
                return Ok(planned);
            }
            let when_then_expr = pairs.into_iter().map(|(search, result)| {
                let condition = Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(expression.clone()), Operator::IsNotDistinctFrom, Box::new(search),
                ));
                (Box::new(condition), Box::new(result))
            }).collect();
            return Ok(Expr::Case(Case::new(None, when_then_expr, else_expr.map(Box::new))));
        }

        // Handle ARRAY subquery constructor (SQL:2016 S095)
        // Transform ARRAY(SELECT ...) into (SELECT ARRAY_AGG(...) FROM ...)
        let name = self.normalized_function_name(&function.name)?;

        if name.eq_ignore_ascii_case("array")
            && let FunctionArguments::Subquery(query) = &function.args
        {
            let array = self.plan_array_subquery_constructor(
                query.as_ref(),
                schema,
                planner_context,
            )?;
            return Ok(self.written_sublink(array, expr::ARRAY_SUBLINK));
        }

        if let Some((args, default)) = function.oracle_conversion_default() {
            if function.filter.is_some()
                || function.over.is_some()
                || !function.within_group.is_empty()
                || function.null_treatment.is_some()
                || !matches!(function.parameters, FunctionArguments::None)
            {
                return plan_err!("invalid modifier on Oracle conversion");
            }
            let args = self.function_args_to_expr(args, schema, planner_context)?;
            let default = self.sql_expr_to_logical_expr(default, schema, planner_context)?;
            return self.context_provider.plan_conversion_default(
                &name, None, args, default, schema,
            );
        }

        // The SQL/JSON forms carry their behaviour in clauses rather than in
        // ordinary arguments, so they are resolved before the generic binder
        // sees the call.
        if let Some(planned) =
            self.plan_sql_json_function(&name, function, schema, planner_context)?
        {
            return Ok(planned);
        }

        let function_args = FunctionArgs::try_new(function)?;
        let FunctionArgs {
            name: object_name,
            args,
            order_by,
            over,
            filter,
            null_treatment,
            distinct,
            within_group,
            on_overflow,
            function_without_parentheses,
        } = function_args;

        let window = over
            .map(|over| self.resolve_window(over, planner_context.window_clause()))
            .transpose()?;

        if !order_by.is_empty() && !within_group.is_empty() {
            return refusal_err!(
                "42601",
                "cannot use multiple ORDER BY clauses with WITHIN GROUP"
            );
        }

        // If function is a window function (it has an OVER clause),
        // it shouldn't have ordering requirement as function argument
        // required ordering should be defined in OVER clause.
        let is_function_window = over.is_some();
        let call_span = crate::utils::convert_parser_span(object_name.0[0].span());
        let name_parts = self.normalized_function_name_parts(object_name)?;
        let name = self.context_provider.function_key(&name_parts);
        let normal_form_args = unicode_normal_form_args(&name, args);
        let args = normal_form_args.as_deref().unwrap_or(args);
        let variadic = crate::utils::writes_variadic(args)?;
        let call_form = |resolved| RawCallForm {
            name: name.clone(),
            name_span: call_span,
            args: Vec::new(),
            arg_spans: Vec::new(),
            within_group: 0,
            star: false,
            variadic,
            distinct,
            order_by: !order_by.is_empty(),
            filter: filter.is_some(),
            over: over.is_some(),
            resolved,
        };

        // An aggregate whose WITHIN GROUP orders the values it aggregates
        // (LISTAGG) is also an analytic function over a partition, and the
        // one that takes an ON OVERFLOW clause; an ordered-set aggregate is
        // neither.
        let orders_its_values = (!within_group.is_empty() || on_overflow.is_some())
            && self
                .context_provider
                .get_aggregate_meta(&name)
                .is_some_and(|aggregate| aggregate_orders_its_values(&aggregate));
        if on_overflow.is_some() && !orders_its_values {
            return refusal_err!("42809",
                "ON OVERFLOW is a clause of an aggregate whose WITHIN GROUP orders its values, which {name} is not"
            );
        }

        // A call that writes WITHIN GROUP is looked up by its arguments and
        // its sort keys together.
        let mut bound = None;
        if !within_group.is_empty() {
            let (mut call, names) = self.written_call_form(
                call_form(None),
                args,
                within_group,
                schema,
                planner_context,
            )?;
            bound = self.bind_routine_call(&name_parts, &mut call, &names, schema)?;
            if bound.is_none() {
                self.check_call_form(&call, schema)?;
            }
            if over.is_some() && !orders_its_values {
                return refusal_err!(
                    "0A000",
                    "OVER is not supported for ordered-set aggregate {name}"
                );
            }
            if !matches!(bound, None | Some(BoundCall::Aggregate(_))) {
                return refusal_err!("42809",
                    "WITHIN GROUP is only supported for ordered-set aggregate functions"
                );
            }
        }

        // handle make_map and map functions
        // make_map always uses plan_make_map: make_map(k1, v1, k2, v2, ...)
        // map has 2 syntaxes:
        //     1. map([keys], [values]) - two arrays that get zipped
        //     2. map(k1, v1, k2, v2, ...) - variadic pairs (uses plan_make_map)
        let use_plan_make_map = match name.as_str() {
            "make_map" => true,
            "map" => {
                // for map, check if this is the first syntax variant (two-array)
                let args = self.function_args_to_expr(args, schema, planner_context)?;

                let is_two_array_syntax = args.len() == 2
                    && args.iter().all(|arg| {
                        matches!(
                            arg.get_type(schema),
                            Ok(DataType::List(_))
                                | Ok(DataType::LargeList(_))
                                | Ok(DataType::FixedSizeList(_, _))
                        )
                    });

                // map function with variadic syntax requires non-empty list of arguments
                if !is_two_array_syntax && args.is_empty() {
                    return refusal_err!("42883",
                        "Function 'map' expected at least one argument but received 0"
                    );
                }

                !is_two_array_syntax
            }
            _ => false,
        };

        if use_plan_make_map {
            let mut fn_args =
                self.function_args_to_expr(args, schema, planner_context)?;

            for planner in self.context_provider.get_expr_planners().iter() {
                match planner.plan_make_map(fn_args)? {
                    PlannerResult::Planned(expr) => return Ok(expr),
                    PlannerResult::Original(args) => fn_args = args,
                }
            }
        }

        // MATCHNUM takes no argument, and ELEMENT_NUMBER names an element
        // variable, not a value: the call holds the variable's name, which
        // the graph's compiler resolves among the pattern's variables and no
        // column of the scope can capture.
        if planner_context.in_graph_table()
            && let Some(function) = GraphFunction::from_call(&name, || match args {
                [
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(SQLExpr::Identifier(
                        ident,
                    ))),
                ] => Ok(self.ident_normalizer.normalize(ident.clone())),
                [other] => refusal_err!(
                    "42804",
                    "ELEMENT_NUMBER takes an element variable, not {other}"
                ),
                _ => refusal_err!("42601", "ELEMENT_NUMBER takes one element variable"),
            })?
        {
            if function == GraphFunction::MatchNumber && !args.is_empty() {
                return refusal_err!("42601", "MATCHNUM takes no arguments");
            }
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                function.udf(),
                Vec::new(),
            )));
        }

        // Inside a MATCH_RECOGNIZE clause's DEFINE and MEASURES the row
        // pattern operations name no catalog function; the clause's planner
        // brings each call into the form its node holds.
        if planner_context.in_row_pattern()
            && let Some(function) = RowPatternFunction::from_name(&name)
        {
            let args = self.function_args_to_expr(args, schema, planner_context)?;
            return Ok(function.call(args));
        }

        // The arguments are planned once, for the routine the call binds and
        // for whichever way below plans the call. A name written without an
        // argument list is a variable or a value of the session, and ROW's
        // arguments are the fields of a row, so neither is a routine's call.
        let mut planned_args = None;
        if within_group.is_empty() && !function_without_parentheses && name != "row" {
            let (mut call, names) = self.written_call_form(
                call_form(None),
                args,
                &[],
                schema,
                planner_context,
            )?;
            bound = self.bind_routine_call(&name_parts, &mut call, &names, schema)?;
            planned_args = (!call.star).then_some((call.args, names));
        }
        // Only the routine a call binds says how it takes a VARIADIC array.
        if variadic && bound.is_none() {
            return Err(self.undefined_function(
                &name_parts,
                args,
                call_span,
                schema,
                planner_context,
            )?);
        }
        match bound {
            Some(BoundCall::Function {
                function,
                args,
                written,
                result,
            }) => {
                let call = self.plan_scalar_call(
                    ScalarCall {
                        function,
                        args,
                        written,
                        object_name,
                        name_parts: &name_parts,
                        span: call_span,
                    },
                    schema,
                )?;
                return Ok(converted_result(call, result));
            }
            Some(BoundCall::Cast { value, target }) => {
                return self.plan_written_cast(value, &target, schema);
            }
            Some(BoundCall::Value(value)) => return Ok(value),
            other => bound = other,
        }

        // A set-returning function multiplies the row it is written in: each
        // of its rows becomes a row of the query, so the call plans as the
        // unnest of the lists it expands to. In the SELECT list that unnest
        // happens after grouping, windows and HAVING, where the planner turns
        // `Expr::Unnest` into the plan's `Unnest`. A plan made to be printed
        // keeps the call as written, typed as the row that unnest produces.
        'set_returning: {
            let (returns_set, routine) = match &bound {
                Some(BoundCall::SetReturning(routine)) => (true, Some(*routine)),
                Some(_) => (false, None),
                None => (self.context_provider.is_set_returning_function(&name_parts), None),
            };
            if over.is_some() || !returns_set {
                break 'set_returning;
            }
            let (srf_args, arg_names) =
                self.call_args(planned_args.take(), args, schema, planner_context)?;
            // The arguments can select another function of the name, which
            // the call then plans as below.
            if bound.is_none()
                && !self
                .context_provider
                .set_returning_function_takes(&name_parts, &srf_args, schema)?
            {
                planned_args = Some((srf_args, arg_names));
                break 'set_returning;
            }
            // A call kept as written keeps its arguments in written order
            // and by the names they were written with, as a non-set-returning
            // named call does: the defaults resolution fills in for the
            // parameters it skipped are not part of what it wrote.
            let written_positions =
                if self.context_provider.plans_definitions_as_written()
                    && arg_names.iter().any(Option::is_some)
                {
                    Some(self.written_set_returning_arguments(&name, &arg_names)?)
                } else {
                    None
                };
            let srf_args = self.resolve_named_arguments(&name, srf_args, arg_names)?;
            // The provider records the routine it binds the call to and the
            // arguments as that routine takes them, as it does for a FROM
            // call: an untyped constant is the value its parameter's type
            // reads.
            let mut definition = self
                .context_provider
                .plans_definitions_as_written()
                .then(|| FunctionRelationCall {
                    name: name.clone(),
                    function: None,
                    routine,
                    args: srf_args.clone(),
                    column_definitions: Vec::new(),
                });
            let expanded = match self.context_provider.plan_set_returning_function(
                &name_parts,
                &srf_args,
                variadic,
                schema,
                None,
                definition.as_mut(),
            )? {
                Some(crate::planner::SetReturningColumns::Lists(columns)) => {
                    self.set_returning_expr(&name, columns)?
                }
                Some(crate::planner::SetReturningColumns::Rows(rows)) => {
                    Expr::Unnest(Unnest::new(rows))
                }
                None => self.set_returning_source_expr(
                    &name_parts,
                    srf_args,
                    variadic,
                    schema,
                    definition.as_mut(),
                )?,
            };
            return match definition {
                Some(definition) => {
                    let (_, row) = expanded.to_field(schema)?;
                    // A routine of any other schema than `pg_catalog` is
                    // named with it: the definition is read where no other
                    // schema is searched.
                    let bound = if definition.name.starts_with("pg_catalog.") {
                        name.clone()
                    } else {
                        definition.name
                    };
                    let call =
                        SetReturningCall::new(bound, row).call(routine, definition.args);
                    match written_positions {
                        Some(written) => self.plan_written_named_call(call, &written),
                        None => Ok(call),
                    }
                }
                None => Ok(expanded),
            };
        }

        // User-defined function (UDF) should have precedence. PostgreSQL
        // resolves routines by kind and signature together: when an
        // aggregate family shares this name and the scalar family cannot
        // accept the written argument types, the call belongs to aggregate
        // resolution below rather than failing inside the scalar family's
        // coercion. WITHIN GROUP is an ordered-set aggregate's clause, which
        // no scalar function takes: a call that writes it belongs to the
        // aggregate family of its name whatever its argument types.
        let named = match &bound {
            Some(BoundCall::Aggregate(_) | BoundCall::Window(_)) => None,
            _ => self.context_provider.get_function_meta(&name),
        };
        let scalar_udf = match named {
            Some(_)
                if !within_group.is_empty()
                    && self.context_provider.get_aggregate_meta(&name).is_some() =>
            {
                None
            }
            Some(fm) if self.context_provider.get_aggregate_meta(&name).is_some() => {
                let (probe_args, names) =
                    self.call_args(planned_args.take(), args, schema, planner_context)?;
                let accepts = match probe_args
                    .iter()
                    .map(|arg| arg.get_type(schema))
                    .collect::<Result<Vec<_>>>()
                {
                    Ok(types) => {
                        datafusion_expr::type_coercion::functions::data_types_with_scalar_udf(
                            &types, &fm,
                        )
                        .is_ok()
                    }
                    Err(_) => true,
                };
                planned_args = Some((probe_args, names));
                accepts.then_some(fm)
            }
            other => other,
        };
        if let Some(fm) = scalar_udf {
            if !within_group.is_empty() {
                return refusal_err!("42809",
                    "WITHIN GROUP is only supported for ordered-set aggregate functions"
                );
            }
            // The clauses of an aggregate or window call, and the `*` of
            // `count(*)`, are none a scalar function takes.
            if over.is_some()
                || filter.is_some()
                || distinct
                || !order_by.is_empty()
                || args.iter().any(is_star_argument)
            {
                let (call, _) = self.written_call_form(
                    call_form(Some(RoutineCallKind::Scalar)),
                    args,
                    &[],
                    schema,
                    planner_context,
                )?;
                self.check_call_form(&call, schema)?;
            }
            let (args, arg_names) = if name == "row" {
                self.row_constructor_args_to_expr(args, schema, planner_context)?
            } else {
                self.call_args(planned_args.take(), args, schema, planner_context)?
            };

            // Special handling for JSON_OBJECT: convert named args (key: value) to positional args
            let (args, arg_names) = if fm.name().eq_ignore_ascii_case("json_object")
                && arg_names.iter().any(|name| name.is_some())
            {
                // For JSON_OBJECT, named arguments represent key-value pairs
                // Convert "key: value" to positional args [key, value]
                let mut positional_args = Vec::new();
                for (arg, name) in args.into_iter().zip(arg_names.iter()) {
                    if let Some(key_name) = name {
                        // Add the key as a string literal
                        positional_args.push(Expr::Literal(
                            ScalarValue::Utf8(Some(key_name.clone())),
                            None,
                        ));
                        // Add the value
                        positional_args.push(arg);
                    } else {
                        // If no name, just add the arg
                        positional_args.push(arg);
                    }
                }
                let len = positional_args.len();
                (positional_args, vec![None; len])
            } else {
                (args, arg_names)
            };

            let mut written_arguments = None;
            let (fm, resolved_args) = if arg_names.iter().any(|name| name.is_some()) {
                if let Some((chosen, resolved)) = self
                    .context_provider
                    .plan_named_scalar_function(&fm, &args, &arg_names, schema)?
                {
                    written_arguments =
                        chosen.signature().parameter_names.as_deref().and_then(
                            |param_names| {
                                written_argument_positions(param_names, &arg_names)
                            },
                        );
                    (chosen, resolved)
                } else if let Some(param_names) = &fm.signature().parameter_names {
                    let written = written_argument_positions(param_names, &arg_names);
                    let resolved =
                        datafusion_expr::arguments::resolve_function_arguments(
                            param_names,
                            fm.signature().parameter_defaults.as_deref(),
                            args,
                            arg_names,
                        )?;
                    written_arguments = written;
                    (fm, resolved)
                } else {
                    if let Some(error) =
                        self.context_provider.undeclared_argument_names_error(
                            &name, &args, &arg_names, schema,
                        )?
                    {
                        return Err(at_call_span(error, call_span)
                        );
                    }
                    return refusal_err!("42883",
                        "Function '{}' does not support named arguments",
                        fm.name()
                    );
                }
            } else {
                (fm, args)
            };

            return self.plan_scalar_call(
                ScalarCall {
                    function: fm,
                    args: resolved_args,
                    written: written_arguments,
                    object_name,
                    name_parts: &name_parts,
                    span: call_span,
                },
                schema,
            );
            }

        // Build Unnest expression
        if name.eq("unnest") {
            let (mut exprs, _) = self.call_args(planned_args.take(), args, schema, planner_context)?;
            if exprs.len() != 1 {
                return refusal_err!("42883", "unnest() requires exactly one argument");
            }
            let expr = exprs.swap_remove(0);
            Self::check_unnest_arg(&expr, schema)?;
            return Ok(Expr::Unnest(Unnest::new(expr)));
        }

        if !order_by.is_empty() && is_function_window {
            let message = "aggregate ORDER BY is not implemented for window functions";
            return Err(sqlstate_datafusion_err("0A000", message).with_diagnostic(
                Diagnostic::new_error(
                    message, call_span)));
        }
        // Then, window function
        if let Some((window, window_reference)) = window {
            let (partition_by, order_by, window_frame) =
                self.plan_window_spec(&window, schema, planner_context)?;
            // An analytic call with WITHIN GROUP aggregates its whole
            // partition in the WITHIN GROUP order, so its OVER clause only
            // partitions.
            let (order_by, window_frame) = if within_group.is_empty() {
                (order_by, window_frame)
            } else {
                if !window.order_by.is_empty() || window.window_frame.is_some() {
                    return Err(sqlstate_datafusion_err(
                        "42P20",
                        "ORA-30487: ORDER BY not allowed here",
                    ));
                }
                (
                    self.order_by_to_sort_expr(
                        within_group,
                        schema,
                        planner_context,
                        false,
                        None,
                    )?,
                    WindowFrame::new_bounds(
                        WindowFrameUnits::Rows,
                        WindowFrameBound::Preceding(ScalarValue::Null),
                        WindowFrameBound::Following(ScalarValue::Null),
                    ),
                )
            };

            let window_function = match &bound {
                Some(BoundCall::Aggregate(aggregate)) => {
                    Ok(WindowFunctionDefinition::AggregateUDF(
                        Arc::clone(aggregate),
                    ))
                }
                Some(BoundCall::Window(window)) => Ok(
                    WindowFunctionDefinition::WindowUDF(Arc::clone(window)),
                ),
                _ => self.find_window_func(&name),
            };
            if let Ok(fun) = window_function {
                let (mut args, arg_names) =
                    self.call_args(planned_args.take(), args, schema, planner_context)?;
                self.append_overflow_arguments(on_overflow, &mut args, schema, planner_context)?;

                let resolved_args = if arg_names.iter().any(|name| name.is_some()) {
                    let signature = match &fun {
                        WindowFunctionDefinition::AggregateUDF(udaf) => udaf.signature(),
                        WindowFunctionDefinition::WindowUDF(udwf) => udwf.signature(),
                    };

                    if let Some(param_names) = &signature.parameter_names {
                        datafusion_expr::arguments::resolve_function_arguments(
                            param_names,
                            signature.parameter_defaults.as_deref(),
                            args,
                            arg_names,
                        )?
                    } else {
                        return refusal_err!("42883",
                            "Window function '{}' does not support named arguments",
                            name
                        );
                    }
                } else {
                    args
                };

                let filter = self.plan_filter_clause(filter, schema, planner_context)?;

                let planned = self.plan_window_call(
                    RawWindowExpr {
                        name: name.clone(),
                        name_span: call_span,
                        func_def: fun,
                        args: resolved_args,
                        partition_by,
                        order_by,
                        window_frame,
                        filter,
                        null_treatment,
                        distinct: function_args.distinct,
                        window_reference,
                    },
                    schema,
                )?;
                if self.context_provider.plans_definitions_as_written()
                    && let Some(frame) = &window.window_frame
                {
                    let name = planned.schema_name().to_string();
                    let metadata =
                        FieldMetadata::from(std::collections::HashMap::from([(
                            crate::definition_plan::WINDOW_FRAME_SYNTAX_METADATA_KEY
                                .to_string(),
                            if frame.end_bound.is_some() {
                                "between"
                            } else {
                                "short"
                            }
                            .to_string(),
                        )]));
                    return Ok(planned.alias_with_metadata(name, Some(metadata)));
                }
                return Ok(planned);
            }
        } else {
            // User defined aggregate functions (UDAF) have precedence in case it has the same name as a scalar built-in function
            let aggregate = match &bound {
                Some(BoundCall::Aggregate(aggregate)) => {
                    Some(Arc::clone(aggregate))
                }
                Some(_) => None,
                None => self.context_provider.get_aggregate_meta(&name),
            };
            if let Some(fm) = aggregate {
                if null_treatment.is_some() && !fm.supports_null_handling_clause() {
                    return refusal_err!("42601",
                        "[IGNORE | RESPECT] NULLS are not permitted for {}",
                        fm.name()
                    );
                }

                // UDAFs must opt-in via `supports_within_group_clause()` to
                // accept a WITHIN GROUP clause.
                let supports_within_group = fm.supports_within_group_clause();
                let uses_within_group = !within_group.is_empty();

                // `f(*)` passes an ordered-set aggregate no argument. The
                // direct arguments of an ordered-set aggregate keep every
                // argument the call wrote.
                let (mut args, mut arg_names) = if uses_within_group {
                    args
                    .iter()
                    .filter(|arg| !is_star_argument(arg))
                        .map(|arg| {
                            self.sql_fn_arg_to_logical_expr_with_name(
                        arg,
                        schema,
                        planner_context,
                    )
                        })
                        .collect::<Result<Vec<_>>>()?
                        .into_iter().unzip()
                } else {
                    self.call_args(planned_args.take(), args, schema, planner_context)?
                };

                if !within_group.is_empty() && !supports_within_group {
                    return refusal_err!("42809",
                        "WITHIN GROUP is only supported for ordered-set aggregate functions"
                    );
                }

                // The written sort items, one per entry of `order_by` below.
                // ORDER BY and WITHIN GROUP are exclusive, so at most one of
                // the two lists is non-empty.
                let written_order = if uses_within_group {
                    within_group
                } else {
                    order_by
                };
                // WITHIN GROUP prepends its sort keys to the direct arguments
                // of an ordered-set aggregate. A family can also contain
                // ordinary aggregate overloads. An aggregate whose WITHIN
                // GROUP orders the values it aggregates takes the sort keys
                // as its ordering only.
                let order_by = if uses_within_group && fm.within_group_arguments_are_direct() {
                    let (within_group_sorts, new_args, new_arg_names) = self
                        .extract_and_prepend_within_group_args(
                            written_order,
                            args,
                            arg_names,
                            schema,
                            planner_context,
                        )?;
                    args = new_args;
                    arg_names = new_arg_names;
                    within_group_sorts
                } else {
                    // An aggregate's ORDER BY sorts its input rows by
                    // expressions; an integer there is a constant, not an
                    // output column position.
                    self.order_by_to_sort_expr(
                        written_order,
                        schema,
                        planner_context,
                        false,
                        None,
                    )?
                };

                let filter = self.plan_filter_clause(filter, schema, planner_context)?;

                // Special handling for JSON_OBJECTAGG: convert named args (key: value) to positional args
                let (args, arg_names) =
                    if fm.name().eq_ignore_ascii_case("json_objectagg")
                        && arg_names.iter().any(|name| name.is_some())
                    {
                        // For JSON_OBJECTAGG, named arguments represent key-value pairs
                        // Convert "key: value" to positional args [key, value]
                        let mut positional_args = Vec::new();
                        for (arg, name) in args.into_iter().zip(arg_names.iter()) {
                            if let Some(key_name) = name {
                                // Add the key as a string literal
                                positional_args.push(Expr::Literal(
                                    ScalarValue::Utf8(Some(key_name.clone())),
                                    None,
                                ));
                                // Add the value
                                positional_args.push(arg);
                            } else {
                                // If no name, just add the arg (shouldn't happen for JSON_OBJECTAGG)
                                positional_args.push(arg);
                            }
                        }
                        let len = positional_args.len();
                        (positional_args, vec![None; len])
                    } else {
                        (args, arg_names)
                    };

                let resolved_args = if arg_names.iter().any(|name| name.is_some()) {
                    if let Some(param_names) = &fm.signature().parameter_names {
                        datafusion_expr::arguments::resolve_function_arguments(
                            param_names,
                            fm.signature().parameter_defaults.as_deref(),
                            args,
                            arg_names,
                        )?
                    } else {
                        return refusal_err!("42883",
                            "Aggregate function '{}' does not support named arguments",
                            fm.name()
                        );
                    }
                } else {
                    args
                };
                let mut resolved_args = resolved_args;
                self.append_overflow_arguments(
                    on_overflow,
                    &mut resolved_args,
                    schema,
                    planner_context,
                )?;

                if distinct {
                    // DISTINCT reduces the input to its distinct argument
                    // values before the aggregate sees them, so a sort key
                    // outside the argument list no longer names anything.
                    if let Some(foreign) = order_by
                        .iter()
                        .position(|sort| !resolved_args.contains(&sort.expr))
                    {
                        let message = "in an aggregate with DISTINCT, ORDER BY \
                                       expressions must appear in argument list";
                        let written = &written_order[foreign].expr;
                        let span = crate::utils::convert_parser_location(
                            written.location(),
                            written.span(),
                        );
                        return Err(sqlstate_datafusion_err("42P10", message)
                            .with_diagnostic(Diagnostic::new_error(message, span)));
                    }
                }
                // A DISTINCT aggregate with an ORDER BY sorts its rows by
                // those keys and then by the arguments they leave out, and
                // tells duplicates by that whole list. A constant argument,
                // cast or not (`'|'::text`), distinguishes no rows.
                let order_by = if distinct && !uses_within_group && !order_by.is_empty() {
                    let mut order_by = order_by;
                    for argument in &resolved_args {
                        if !names_a_constant(argument)
                            && !order_by.iter().any(|sort| sort.expr == *argument)
                        {
                            order_by.push(SortExpr::new(argument.clone(), true, false));
                        }
                    }
                    order_by
                } else {
                    order_by
                };

                let mut aggregate_expr = RawAggregateExpr {
                    name: name.clone(),
                    name_span: call_span,
                    func: fm,
                    args: resolved_args,
                    distinct,
                    filter,
                    order_by,
                    within_group: uses_within_group,
                    null_treatment,
                };
                for planner in self.context_provider.get_expr_planners().iter() {
                    match planner.plan_aggregate(aggregate_expr, schema)? {
                        PlannerResult::Planned(expr) => return Ok(expr),
                        PlannerResult::Original(expr) => aggregate_expr = expr,
                    }
                }

                let RawAggregateExpr {
                    name: _,
                    name_span: _,
                    func,
                    args,
                    distinct,
                    filter,
                    order_by,
                    within_group: _,
                    null_treatment,
                } = aggregate_expr;

                let inner = expr::AggregateFunction::new_udf(
                    func,
                    args,
                    distinct,
                    filter,
                    order_by,
                    null_treatment,
                );

                if name.eq_ignore_ascii_case(inner.func.name()) {
                    return Ok(Expr::AggregateFunction(inner));
                } else {
                    // If the function is called by an alias, a verbose string representation is created
                    // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
                    // to ensure the output column name matches the user's query.
                    let arg_names = inner
                        .params
                        .args
                        .iter()
                        .map(|arg| arg.to_string())
                        .collect::<Vec<_>>()
                        .join(",");
                    let verbose_alias = format!("{name}({arg_names})");

                    return Ok(Expr::AggregateFunction(inner).alias(verbose_alias));
                }
            }
        }

        // workaround for https://github.com/apache/datafusion-sqlparser-rs/issues/1909
        if function_without_parentheses {
            let maybe_ids = object_name
                .0
                .iter()
                .map(|part| part.as_ident().cloned().ok_or(()))
                .collect::<Result<Vec<_>, ()>>();
            if let Ok(ids) = maybe_ids {
                if ids.len() == 1 {
                    return self.sql_identifier_to_expr(&ids[0], schema, planner_context);
                } else {
                    return self.sql_compound_identifier_to_expr(
                        &ids,
                        schema,
                        planner_context,
                    );
                }
            }
        }

        // A window function called without OVER plans as nothing. A call
        // with WITHIN GROUP has had its check.
        if over.is_none()
            && within_group.is_empty()
            && self.context_provider.get_window_meta(&name).is_some()
        {
            let (call, _) = self.written_call_form(
                call_form(Some(RoutineCallKind::Window)),
                args,
                &[],
                schema,
                planner_context,
            )?;
            self
                .check_call_form(&call, schema)?;
                }

        // All function families have declined the call. Let its owner report
        // a dialect-specific error with the original argument identities.
        Err(self.undefined_function(
            &name_parts,
            args,
            call_span,
            schema,
            planner_context,
        )?)
    }

    pub(super) fn sql_fn_name_to_expr(
        &self,
        expr: &SQLExpr,
        fn_name: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let fun = self
            .context_provider
            .get_function_meta(fn_name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{fn_name}' function")
            })?;
        let args = vec![self.sql_expr_to_logical_expr(expr, schema, planner_context)?];
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(fun, args)))
    }

    pub(super) fn find_window_func(
        &self,
        name: &str,
    ) -> Result<WindowFunctionDefinition> {
        let window_udf = self.context_provider.get_window_meta(name);
        // An aggregate of the same name wins over the window function, except
        // for the positional functions and for an ordered-set aggregate: a
        // hypothetical-set aggregate such as `rank` shares its name with a
        // window function, and `rank(...) OVER (...)` is the window function.
        let udaf = self
            .context_provider
            .get_aggregate_meta(name)
            .filter(|udaf| {
                udaf.name() != "first_value"
                    && udaf.name() != "last_value"
                    && udaf.name() != "nth_value"
                    && !(udaf.supports_within_group_clause() && window_udf.is_some())
            });
        if let Some(udaf) = udaf {
            Ok(WindowFunctionDefinition::AggregateUDF(udaf))
        } else {
            window_udf
                .map(WindowFunctionDefinition::WindowUDF)
                .ok_or_else(|| {
                    refusal_datafusion_err!("42883", "There is no window function named {name}")
                })
        }
    }

    fn sql_fn_arg_to_logical_expr(
        &self,
        sql: &FunctionArg,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let (expr, _) =
            self.sql_fn_arg_to_logical_expr_with_name(sql, schema, planner_context)?;
        Ok(expr)
    }

    fn sql_fn_arg_to_logical_expr_with_name(
        &self,
        sql: &FunctionArg,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, Option<String>)> {
        match sql {
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Expr(arg),
                operator: _,
            }
            | FunctionArg::NamedVariadic { name, arg, .. } => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                let arg_name = self.ident_normalizer.normalize(name.clone());
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::Wildcard,
                operator: _,
            } => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                let arg_name = self.ident_normalizer.normalize(name.clone());
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::Unnamed(FunctionArgExpr::Expr(arg)) => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                Ok((expr, None))
            }
            FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                Ok((expr, None))
            }
            FunctionArg::Unnamed(FunctionArgExpr::OracleVectorKeyword(keyword)) => {
                Ok((oracle_vector_keyword_literal(*keyword), None))
            }
            FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(relation))
            | FunctionArg::Variadic(FunctionArgExpr::QualifiedWildcard(relation)) => {
                let expr = self.whole_row_argument(relation, schema, planner_context)?;
                Ok((expr, None))
            }
            FunctionArg::Named {
                name,
                arg: FunctionArgExpr::QualifiedWildcard(relation),
                operator: _,
            }
            | FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::QualifiedWildcard(relation),
                operator: _,
            } => {
                let expr = self.whole_row_argument(relation, schema, planner_context)?;
                Ok((expr, Some(self.ident_normalizer.normalize(name.clone()))))
            }
            // PostgreSQL dialect uses ExprNamed variant with expression for name
            FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::Expr(arg),
                operator: _,
            } => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                let arg_name = self.ident_normalizer.normalize(name.clone());
                Ok((expr, Some(arg_name)))
            }
            FunctionArg::ExprNamed {
                name: SQLExpr::Identifier(name),
                arg: FunctionArgExpr::Wildcard,
                operator: _,
            } => {
                #[expect(deprecated)]
                let expr = Expr::Wildcard {
                    qualifier: None,
                    options: Box::new(WildcardOptions::default()),
                };
                let arg_name = self.ident_normalizer.normalize(name.clone());
                Ok((expr, Some(arg_name)))
            }
            // JSON_OBJECT uses string literal as key name: JSON_OBJECT('key': value)
            // Extract the key from the string literal and return it as the argument name
            FunctionArg::ExprNamed {
                name: SQLExpr::Value(sqlparser::ast::ValueWithSpan { value, .. }),
                arg: FunctionArgExpr::Expr(arg),
                operator: _,
            } => {
                let value_expr =
                    self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                // Extract the string value from the literal to use as the key name
                let key_name = match value {
                    Value::DoubleQuotedString(s) => Some(s.clone()),
                    value => value.string_constant().map(String::from),
                };
                Ok((value_expr, key_name))
            }
            // The label of `VARIADIC expr` belongs to the call
            // ([`RawCallForm::variadic`]).
            FunctionArg::Variadic(FunctionArgExpr::Expr(arg)) => {
                let expr = self.sql_expr_to_logical_expr(arg, schema, planner_context)?;
                Ok((expr,
                    None))
            }
            _ => not_impl_err!("Unsupported qualified wildcard argument: {sql:?}"),
        }
    }

    /// The argument `relation.*` of a call, in an expression or in FROM.
    /// PostgreSQL's `relation.*` is one composite whole-row value there, not
    /// a projection wildcard, of a relation of this query or of an enclosing
    /// one. This is what lets calls such as `row_to_json(t.*)` preserve the
    /// relation's field names. A bare `*` remains the special aggregate
    /// wildcard used by count(*). Inside MATCH_RECOGNIZE `v.*` names the rows
    /// of a pattern variable, as `COUNT(v.*)` counts them, and stays a
    /// qualified wildcard.
    pub(crate) fn whole_row_argument(
        &self,
        relation: &ObjectName,
        schema: &DFSchema,
        planner_context: &PlannerContext,
    ) -> Result<Expr> {
        let qualifier = self.object_name_to_table_reference(relation.clone())?;
        if !planner_context.in_row_pattern()
            && let Some(record) =
                self.try_plan_whole_row_reference(&qualifier, schema, planner_context)?
        {
            return Ok(record);
        }
        if schema.fields_indices_with_qualified(&qualifier).is_empty() {
            return Err(DataFusionSqlStateError {
                missing_from_entry: Some(Box::new(MissingFromEntryReference {
                    qualifier: qualifier.clone(),
                    column: None,
                })),
                ..DataFusionSqlStateError::new(
                    "42P01",
                    format!(
                        "missing FROM-clause entry for table \"{}\"",
                        qualifier.table()
                    ),
                )
            }
            .into_datafusion());
        }

        #[expect(deprecated)]
        let rows = Expr::Wildcard {
            qualifier: qualifier.into(),
            options: Box::new(WildcardOptions::default()),
        };
        Ok(rows)
    }

    /// `call` with the written arguments `args` and `WITHIN GROUP` sort keys
    /// `within_group` lowered against `schema`, and the name each is written
    /// with. Arguments written in no notation of a call are refused here,
    /// before any routine is looked up.
    fn written_call_form(
        &self,
        mut call: RawCallForm,
        args: &[FunctionArg],
        within_group: &[OrderByExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(RawCallForm, Vec<Option<String>>)> {
        let mut names = Vec::with_capacity(args.len() + within_group.len());
        for arg in args {
            if is_star_argument(arg) {
                call.star = true;
                continue;
            }
            let (expr, name) =
                self.sql_fn_arg_to_logical_expr_with_name(arg, schema, planner_context)?;
            // An ordered-set aggregate's direct arguments are all its own.
            if within_group.is_empty() && self.call_discards(arg, &expr) {
                continue;
            }
            call.args.push(expr);
            names.push(name);
            call.arg_spans.push(crate::utils::convert_parser_location(
                arg.location(),
                arg.span(),
            ));
        }
        for sort in within_group {
            call.args.push(self.sql_expr_to_logical_expr(
                &sort.expr,
                schema,
                planner_context,
            )?);
            names.push(None);
            call.arg_spans.push(crate::utils::convert_parser_location(
                sort.expr.location(),
                sort.expr.span(),
            ));
        }
        call.within_group = within_group.len();
        if !args.iter().any(is_json_member) {
            crate::utils::check_call_notation(
                &call.args,
                &names,
                &call.arg_spans,
                schema,
            )?;
        }
        Ok((call, names))
    }

    /// Run [`crate::planner::ExprPlanner::check_call_form`] over `call`.
    fn check_call_form(&self, call: &RawCallForm, schema: &DFSchema) -> Result<()> {
        for planner in self.context_provider.get_expr_planners() {
            planner.check_call_form(call, schema)?;
        }
        Ok(())
    }

    /// [`crate::planner::ContextProvider::bind_routine_call`], a refusal that
    /// names no position of its own reported at the call's name.
    pub(crate) fn bind_routine_call(
        &self,
        name_parts: &[String],
        call: &mut RawCallForm,
        argument_names: &[Option<String>],
        schema: &DFSchema,
    ) -> Result<Option<BoundCall>> {
        let span = call.name_span;
        self.context_provider
            .bind_routine_call(name_parts, call, argument_names, schema)
            .map_err(|error| match error.diagnostic() {
                Some(_) => error,
                None => at_call_span(error, span),
            })
    }

    /// The arguments of a call: `planned` where its binding planned them,
    /// otherwise `args` planned now.
    fn call_args(
        &self,
        planned: Option<PlannedArgs>,
        args: &[FunctionArg],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedArgs> {
        match planned {
            Some(planned) => Ok(planned),
            None => self.function_args_to_expr_with_names(args, schema, planner_context),
        }
    }

    /// The expression of a scalar function call: what the first expression
    /// planner to plan it whole makes of it, otherwise the call itself over
    /// the arguments the planners leave.
    fn plan_scalar_call(&self, call: ScalarCall<'_>, schema: &DFSchema) -> Result<Expr> {
        let ScalarCall {
            function,
            args,
            written,
            object_name,
            name_parts,
            span,
        } = call;
        let args = match self.plan_bound_arguments(
            &function,
            object_name,
            span,
            args,
            schema,
        )? {
            PlannerResult::Planned(expr) => return Ok(expr),
            PlannerResult::Original(args) => args,
        };
        let args = match self
            .context_provider
            .plan_comparing_call(&function, args, schema)?
        {
            PlannerResult::Planned(expr) => return Ok(expr),
            PlannerResult::Original(args) => args,
        };
        let inner = ScalarFunction::new_udf(function, args);
        self.refuse_mismatched_call(name_parts, &inner, span, schema)?;

        if let Some(written) = written {
            return self.plan_written_named_call(Expr::ScalarFunction(inner), &written);
        }
        let name = self.context_provider.function_key(name_parts);
        if name.eq_ignore_ascii_case(inner.name()) {
            return Ok(Expr::ScalarFunction(inner));
        }
        // If the function is called by an alias, a verbose string representation is created
        // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
        // to ensure the output column name matches the user's query.
        let arg_names = inner
            .args
            .iter()
            .map(|arg| arg.to_string())
            .collect::<Vec<_>>()
            .join(",");
        let verbose_alias = format!("{name}({arg_names})");
        Ok(Expr::ScalarFunction(inner).alias(verbose_alias))
    }

    /// The arguments of a call of `function`, written `object_name`, as the
    /// expression planners leave them, or the expression the first of them to
    /// plan the call whole makes of it.
    pub(super) fn plan_bound_arguments(
        &self,
        function: &Arc<ScalarUDF>,
        object_name: &ObjectName,
        span: Option<datafusion_common::Span>,
        mut args: Vec<Expr>, schema: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let arity = args.len();
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_function_arguments(
                function,
                object_name,
                span,
                args,
                schema,
            )? {
                PlannerResult::Planned(expr) => {
                    return Ok(PlannerResult::Planned(carry_routine(
                        expr, function, arity,
                    )));
        }
                PlannerResult::Original(planned) => args = planned,
            }
        }
        Ok(PlannerResult::Original(args))
    }

    pub(super) fn function_args_to_expr(
        &self,
        args: &[FunctionArg],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let mut exprs = Vec::with_capacity(args.len());
        for arg in args {
            let expr = self.sql_fn_arg_to_logical_expr(arg, schema, planner_context)?;
            if !self.call_discards(arg, &expr) {
                exprs.push(expr);
            }
        }
        Ok(exprs)
    }

    /// Whether a call drops its argument `written`, planned as `planned`, from
    /// its argument list ([`ContextProvider::call_discards_argument`]). Only a
    /// positional argument is ever dropped.
    ///
    /// [`ContextProvider::call_discards_argument`]: crate::planner::ContextProvider::call_discards_argument
    pub(crate) fn call_discards(&self, written: &FunctionArg, planned: &Expr) -> bool {
        matches!(written, FunctionArg::Unnamed(FunctionArgExpr::Expr(_)))
            && self.context_provider.call_discards_argument(planned)
    }

    pub(super) fn function_args_to_expr_with_names(
        &self,
        args: &[FunctionArg],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<Expr>, Vec<Option<String>>)> {
        let mut exprs = Vec::with_capacity(args.len());
        let mut names = Vec::with_capacity(args.len());
        for arg in args {
            let (expr, name) =
                self.sql_fn_arg_to_logical_expr_with_name(arg, schema, planner_context)?;
            if !self.call_discards(arg, &expr) {
                exprs.push(expr);
                names.push(name);
            }
        }
        Ok((exprs, names))
    }

    /// The fields of a ROW constructor. `relation.*` contributes each of
    /// the relation's columns as a field of its own, as PostgreSQL expands
    /// `ROW(t.*, 42)`; in any other call it is the relation's whole-row
    /// value.
    fn row_constructor_args_to_expr(
        &self,
        args: &[FunctionArg],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<Expr>, Vec<Option<String>>)> {
        let mut exprs = Vec::with_capacity(args.len());
        let mut names = Vec::with_capacity(args.len());
        for arg in args {
            let relation = match arg {
                FunctionArg::Unnamed(
                    FunctionArgExpr::QualifiedWildcard(relation)
                    | FunctionArgExpr::Expr(SQLExpr::QualifiedWildcard(relation, _)),
                ) => Some(relation),
                _ => None,
            };
            let columns = match relation {
                Some(relation) => {
                    self.columns_of_relation(relation, schema, planner_context)?
                }
                None => None,
            };
            match columns {
                Some(columns) => {
                    names.extend(columns.iter().map(|_| None));
                    exprs.extend(columns);
                }
                None => {
                    let (expr, name) = self.sql_fn_arg_to_logical_expr_with_name(
                        arg,
                        schema,
                        planner_context,
                    )?;
                    exprs.push(expr);
                    names.push(name);
                }
            }
        }
        Ok((exprs, names))
    }

    /// The arguments an `ON OVERFLOW TRUNCATE [filler] WITH | WITHOUT COUNT`
    /// clause appends to a LISTAGG call's measure and delimiter: the filler
    /// (`'...'` when the clause writes none) and whether the count is
    /// written, after a NULL delimiter when the call wrote none. `ON
    /// OVERFLOW ERROR` is the aggregate's own behaviour and appends nothing.
    fn append_overflow_arguments(
        &self,
        overflow: Option<&ListAggOnOverflow>,
        args: &mut Vec<Expr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<()> {
        let Some(ListAggOnOverflow::Truncate { filler, with_count }) = overflow else {
            return Ok(());
        };
        if args.len() == 1 {
            args.push(Expr::Literal(ScalarValue::Utf8(None), None));
        }
        args.push(match filler {
            Some(filler) => self.sql_expr_to_logical_expr(&**filler, schema, planner_context)?,
            None => Expr::Literal(ScalarValue::Utf8(Some("...".to_owned())), None),
        });
        args.push(Expr::Literal(ScalarValue::Boolean(Some(*with_count)), None));
        Ok(())
    }

    fn extract_and_prepend_within_group_args(
        &self,
        within_group: &[OrderByExpr],
        mut args: Vec<Expr>,
        mut arg_names: Vec<Option<String>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<WithinGroupExtraction> {
        let within_group = self.order_by_to_sort_expr(
            within_group,
            schema,
            planner_context,
            false,
            None,
        )?;

        if !within_group.is_empty() {
            let within_group_count = within_group.len();
            arg_names = std::iter::repeat_n(None, within_group_count)
                .chain(arg_names)
                .collect();

            args = within_group
                .iter()
                .map(|sort| sort.expr.clone())
                .chain(args)
                .collect::<Vec<_>>();
        }

        Ok((within_group, args, arg_names))
    }

    /// The PARTITION BY keys, ORDER BY keys and frame of the window a call
    /// is planned over.
    pub(crate) fn plan_window_spec(
        &self,
        window: &WindowSpec,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<Expr>, Vec<SortExpr>, WindowFrame)> {
        let partition_by = window
            .partition_by
            .iter()
            // Ignore window spec PARTITION BY for scalar values
            // as they do not change and thus do not generate new partitions
            .filter(|e| !matches!(e, sqlparser::ast::Expr::Value { .. },))
            .map(|e| self.sql_expr_to_logical_expr(e, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;
        let mut order_by = self.order_by_to_sort_expr(
            &window.order_by,
            schema,
            planner_context,
            // Numeric literals in window function ORDER BY are treated as constants
            false,
            None,
        )?;

        let func_deps = schema.functional_dependencies();
        // Find whether ties are possible in the given ordering
        let is_ordering_strict = order_by.iter().find_map(|orderby_expr| {
            if let Expr::Column(col) = &orderby_expr.expr {
                let idx = schema.index_of_column(col).ok()?;
                return if func_deps.iter().any(|dep| {
                    dep.source_indices == vec![idx] && dep.mode == Dependency::Single
                }) {
                    Some(true)
                } else {
                    Some(false)
                };
            }
            Some(false)
        });

        let window_frame = window
            .window_frame
            .as_ref()
            .map(|window_frame| {
                let window_frame = super::window_frame::convert_window_frame(
                    window_frame.clone(),
                    &mut super::window_frame::WindowFrameOffsets {
                        sql: self,
                        schema,
                        planner_context: &mut *planner_context,
                        order_by: &order_by,
                    },
                )?;
                window_frame
                    .regularize_order_bys(&mut order_by)
                    .map(|_| window_frame)
            })
            .transpose()?;

        let window_frame = if let Some(window_frame) = window_frame {
            window_frame
        } else if let Some(is_ordering_strict) = is_ordering_strict {
            WindowFrame::new(Some(is_ordering_strict))
        } else {
            WindowFrame::new((!order_by.is_empty()).then_some(false))
        };
        Ok((partition_by, order_by, window_frame))
    }

    /// An aggregate's or a window call's `FILTER (WHERE ...)` clause, a
    /// position that requires a boolean.
    pub(super) fn plan_filter_clause(
        &self,
        filter: Option<&SQLBox<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Box<Expr>>> {
        let Some(filter) = filter else {
            return Ok(None);
        };
        let filter =
            self.sql_expr_to_logical_expr(filter.as_ref(), schema, planner_context)?;
        let filter = self.plan_condition_expr(filter, "FILTER", schema)?;
        Ok(Some(Box::new(filter)))
    }

    /// A window call, as the first expression planner that plans it does, or
    /// as a [`WindowFunction`] of its parts.
    pub(super) fn plan_window_call(
        &self,
        mut window_expr: RawWindowExpr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        for planner in self.context_provider.get_expr_planners().iter() {
            match planner.plan_window(window_expr, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(expr) => window_expr = expr,
            }
        }

        let RawWindowExpr {
            name,
            name_span: _,
            func_def,
            args,
            partition_by,
            order_by,
            window_frame,
            filter,
            null_treatment,
            distinct,
            window_reference,
        } = window_expr;

        let inner = WindowFunction {
            fun: func_def,
            params: expr::WindowFunctionParams {
                args,
                partition_by,
                order_by,
                window_frame,
                filter,
                null_treatment,
                distinct,
                window_reference,
            },
        };

        if name.eq_ignore_ascii_case(inner.fun.name()) {
            Ok(Expr::WindowFunction(Box::new(inner)))
        } else {
            // If the function is called by an alias, a verbose string representation is created
            // (e.g., "my_alias(arg1, arg2)") and the expression is wrapped in an `Alias`
            // to ensure the output column name matches the user's query.
            let arg_names = inner
                .params
                .args
                .iter()
                .map(|arg| arg.to_string())
                .collect::<Vec<_>>()
                .join(",");
            let verbose_alias = format!("{name}({arg_names})");

            Ok(Expr::WindowFunction(Box::new(inner)).alias(verbose_alias))
        }
    }

    /// Plan an ARRAY subquery constructor (SQL:2016 S095)
    ///
    /// Transforms `ARRAY(SELECT col FROM t ORDER BY x)` into:
    /// `(SELECT CASE WHEN a IS NOT NULL THEN a ELSE '{}' END FROM (SELECT
    /// ARRAY_AGG(col ORDER BY x) AS a FROM t))` as a ScalarSubquery: a
    /// subquery that returns no row constructs the empty array, where the
    /// aggregate alone would be NULL. The empty array is marked
    /// [`expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY`], so it follows the
    /// type analysis settles the aggregate on.
    pub(super) fn plan_array_subquery_constructor(
        &self,
        query: &sqlparser::ast::Query,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let array_agg_fn = self
            .context_provider
            .get_aggregate_meta("array_agg")
            .ok_or_else(|| internal_datafusion_err!("ARRAY_AGG function not found"))?;
        let (Expr::ScalarSubquery(subquery), _) = self.plan_scalar_subquery_aggregate(
            query,
            array_agg_fn,
            Vec::new(),
            |element, schema| self.plan_array_element(element, schema),
            schema,
            planner_context,
        )?
        else {
            return internal_err!("an aggregated subquery plans as a scalar subquery");
        };
        let aggregated = subquery.subquery.schema();
        let (qualifier, field) = aggregated.qualified_field(0);
        let DataType::List(item) = field.data_type() else {
            return internal_err!(
                "ARRAY_AGG returned {} rather than a list",
                field.data_type()
            );
        };
        // One empty list, its item typed exactly as the aggregate's.
        let empty = ScalarValue::List(Arc::new(arrow::array::ListArray::new(
            Arc::clone(item),
            arrow::buffer::OffsetBuffer::from_lengths([0]),
            arrow::array::new_empty_array(item.data_type()),
            None,
        )));
        let aggregate = Expr::Column(Column::new(qualifier.cloned(), field.name()));
        // The empty array carries the aggregate's type identity, which CASE
        // keeps only where its branches agree.
        let mut identity = field.metadata().clone();
        identity.insert(
            expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY.to_string(),
            "true".to_string(),
        );
        let constructed = Expr::Case(Case::new(
            None,
            vec![(
                Box::new(aggregate.clone().is_not_null()),
                Box::new(aggregate),
            )],
            Some(Box::new(Expr::Literal(
                empty,
                Some(FieldMetadata::from(identity)),
            ))),
        ))
        .alias(field.name());
        let plan = LogicalPlanBuilder::from(subquery.subquery.as_ref().clone())
            .project(vec![constructed])?
            .build()?;
        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: subquery.outer_ref_columns,
            spans: subquery.spans,
        }))
    }

    /// Aggregate a one-column subquery into a single scalar value, which is
    /// how `ARRAY(SELECT ...)` and `JSON_ARRAY(SELECT ...)` are defined.
    ///
    /// `extra_args` follow the aggregated column in the aggregate's argument
    /// list, for aggregates that take options after their value.
    ///
    /// `member` makes the aggregated value of the projected column, over the
    /// subquery's schema: an aggregate whose members are type-dependent text
    /// gets them rendered before they reach the accumulator, and an array its
    /// elements as it holds them.
    /// Returns the scalar expression and its original input field, before
    /// any member renderer erases the input's semantic type.
    pub(super) fn plan_scalar_subquery_aggregate(
        &self,
        query: &sqlparser::ast::Query,
        aggregate: Arc<AggregateUDF>,
        extra_args: Vec<Expr>,
        member: impl FnOnce(Expr, &DFSchema) -> Result<Expr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, FieldRef)> {
        planner_context.check_subquery_allowed()?;
        // A trivial scalar wrapper has an empty schema and must retain the
        // outer scopes it inherited. A nonempty query adds a scope rather
        // than replacing the previous one, so nested correlation still sees
        // every enclosing query. Restore the stack even when planning fails.
        let previous_scope = (!schema.fields().is_empty())
            .then(|| planner_context.push_outer_query_schema(schema.clone().into()));
        let sub_plan = self.query_to_plan_ref(query, planner_context);
        if let Some(previous_scope) = previous_scope {
            planner_context.pop_outer_query_schema(previous_scope);
        }
        let sub_plan = sub_plan?;

        if sub_plan.schema().fields().len() != 1 {
            return refusal_err!("42601", "subquery must return only one column");
        }

        // SELECT has already resolved ORDER BY against its input, output
        // aliases, and ordinals. Rebinding its SQL against the final single
        // projected field loses unselected input columns. Keep that typed
        // ordering and carry its keys through the query's final projection
        // and row limit instead. The complete query remains below the
        // aggregate, preserving DISTINCT and LIMIT/OFFSET semantics. A
        // definition bound to be printed, never evaluated, keeps the query
        // beneath the aggregate as written, its ORDER BY included.
        let (sub_plan, order_by_sort_exprs) = if query.order_by.is_some()
            && !self.context_provider.plans_definitions_as_written()
        {
            scalar_subquery_ordering(sub_plan)?
        } else {
            (sub_plan, vec![])
        };
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        let (qualifier, field) = sub_plan.schema().qualified_field(0);
        let column = Expr::Column(Column::new(qualifier.cloned(), field.name()));
        let input_field = Arc::clone(&sub_plan.schema().fields()[0]);

        let agg_arg = member(column, sub_plan.schema().as_ref())?;
        let mut aggregate_args = vec![agg_arg];
        aggregate_args.extend(extra_args);
        let aggregate_expr = expr::AggregateFunction::new_udf(
            aggregate,
            aggregate_args,
            false, // not distinct
            None,  // no filter
            order_by_sort_exprs,
            None, // no null treatment
        );

        // Build the new subquery: SELECT <agg>(col) FROM (original_query)
        let group_expr: Vec<Expr> = vec![];
        let aggregate_plan = LogicalPlanBuilder::from(sub_plan)
            .aggregate(group_expr, vec![Expr::AggregateFunction(aggregate_expr)])?
            .build()?;

        // Return as a scalar subquery
        Ok((
            Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(aggregate_plan),
                outer_ref_columns,
                spans: Spans::new(),
            }),
            input_field,
        ))
    }

    /// Positional arguments for a call that named some of them, resolved
    /// against the function's declared parameter names.
    /// `call`, a call written with named arguments, as the first expression
    /// planner that records how it was written plans it. `written` holds the
    /// parameter position and written name of each argument in written order.
    fn plan_written_named_call(
        &self,
        mut call: Expr,
        written: &[(usize, Option<String>)],
    ) -> Result<Expr> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_named_call(call, written)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => call = original,
            }
        }
        Ok(call)
    }

    /// The parameter position and written name of each argument of a call
    /// of the set-returning function `name` written with `arg_names`, in
    /// written order.
    fn written_set_returning_arguments(
        &self,
        name: &str,
        arg_names: &[Option<String>],
    ) -> Result<Vec<(usize, Option<String>)>> {
        let function =
            self.context_provider
                .get_function_meta(name)
                .ok_or_else(|| {
                    refusal_datafusion_err!("42883",
                        "Function '{name}' does not support named arguments"
                    )
                })?;
        let Some(parameter_names) = function.signature().parameter_names.as_deref()
        else {
            return refusal_err!("42883", "Function '{name}' does not support named arguments");
        };
        written_argument_positions(parameter_names, arg_names).ok_or_else(|| {
            refusal_datafusion_err!("42883",
                "a named argument of {name} names no parameter of the function"
            )
        })
    }

    fn resolve_named_arguments(
        &self,
        name: &str,
        args: Vec<Expr>,
        arg_names: Vec<Option<String>>,
    ) -> Result<Vec<Expr>> {
        if !arg_names.iter().any(Option::is_some) {
            return Ok(args);
        }
        let signature = self
            .context_provider
            .get_function_meta(name)
            .map(|function| function.signature().clone());
        match signature.as_ref().and_then(|s| s.parameter_names.as_ref()) {
            Some(parameter_names) => {
                datafusion_expr::arguments::resolve_function_arguments(
                    parameter_names,
                    signature
                        .as_ref()
                        .and_then(|s| s.parameter_defaults.as_deref()),
                    args,
                    arg_names,
                )
            }
            None => refusal_err!("42883", "Function '{name}' does not support named arguments"),
        }
    }

    /// The expression a set-returning call stands for in a SELECT list: the
    /// unnest of its one column, or of each column gathered into a record
    /// when it returns several. The columns unnest together, so the record's
    /// fields come from the same row of the call.
    fn set_returning_expr(
        &self,
        name: &str,
        mut columns: Vec<(String, Expr)>,
    ) -> Result<Expr> {
        if columns.is_empty() {
            return plan_err!("{name} produces no columns");
        }
        if columns.len() == 1 {
            let (_, expr) = columns.swap_remove(0);
            return Ok(Expr::Unnest(Unnest::new(expr)));
        }
        let unnested = columns
            .into_iter()
            .map(|(column, expr)| (column, Expr::Unnest(Unnest::new(expr))))
            .collect();
        self.record_of_columns(name, unnested)
    }

    /// The rows of `plan`, a function the provider plans as a table source,
    /// gathered into one array: of the values of its one column, or of records
    /// where it has several or returns a composite type.
    pub(crate) fn gathered_rows(
        &self,
        name: &str,
        plan: LogicalPlan,
    ) -> Result<GatheredRows> {
        let outer_ref_columns = plan.all_out_ref_exprs();
        let row_type = plan
            .schema()
            .fields()
            .first()
            .and_then(|field| field.metadata().get(FUNCTION_ROW_TYPE_METADATA_KEY))
            .cloned();
        let mut columns: Vec<(String, Expr)> = plan
            .schema()
            .columns()
            .into_iter()
            .map(|column| (column.name.clone(), Expr::Column(column)))
            .collect();
        let of_records = columns.len() != 1 || row_type.is_some();
        let element = if of_records {
            self.record_of_columns(name, columns)?
        } else {
            columns.swap_remove(0).1
        };
        let Some(array_agg) = self.context_provider.get_aggregate_meta("array_agg")
        else {
            return plan_err!("the rows of {name} need the array_agg aggregate");
        };
        let gathered = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            array_agg,
            vec![element],
            false,
            None,
            vec![],
            None,
        ));
        let rows = LogicalPlanBuilder::from(plan)
            .aggregate(Vec::<Expr>::new(), vec![gathered])?
            .build()?;
        Ok(GatheredRows {
            rows: Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(rows),
                outer_ref_columns,
                spans: Spans::new(),
            }),
            of_records,
            row_type,
        })
    }

    /// A set-returning function the provider plans as a table source, in
    /// expression position: its rows gathered into one array per evaluation
    /// and unnested back, so it multiplies the row the way a list expansion
    /// does. A multi-column source is gathered as records, of the composite
    /// type the function returns where it returns one. The arguments read
    /// the row of `schema` the call multiplies, which to the source's own
    /// one-row input is the enclosing query, and the rows of the set-returning
    /// calls among them ([`super::expanded_calls`]).
    fn set_returning_source_expr(
        &self,
        name_parts: &[String],
        args: Vec<Expr>,
        variadic: bool,
        schema: &DFSchema,
        mut definition: Option<&mut FunctionRelationCall>,
    ) -> Result<Expr> {
        let name = self.context_provider.function_key(name_parts);
        let name = name.as_str();
        let mut calls = Vec::new();
        let args = args
            .into_iter()
            .map(|arg| {
                let arg = take_calls(arg, schema, &mut calls)?;
                crate::relation::outer_references_of(arg, schema)
            })
            .collect::<Result<Vec<_>>>()?;
        let source = self
            .context_provider
            .get_table_function_source_with_columns(name_parts, args,
                variadic,
                &DFSchema::empty(),
                &[],
                definition.as_deref_mut(),
            )?;
        // The provider records the arguments as it was given them. The call
        // as written stands in the query whose row it multiplies, and reads
        // that row's columns as its own.
        if let Some(definition) = definition {
            definition.args = std::mem::take(&mut definition.args)
                .into_iter()
                .map(|arg| crate::relation::own_columns_of(arg, schema))
                .collect::<Result<Vec<_>>>()?;
        }
        let plan = match source.get_logical_plan() {
            Some(plan) => plan.into_owned(),
            None => LogicalPlanBuilder::scan(name, source, None)?.build()?,
        };
        let GatheredRows { rows, row_type, .. } = self.gathered_rows(name, plan)?;
        let row = Expr::Unnest(Unnest::new(over_calls(rows, calls)));
        match row_type {
            Some(identity) => self.context_provider.plan_whole_row_reference(
                &TableReference::bare(name),
                Some(&WholeRowSource::FunctionResult(identity)),
                row,
                schema,
            ),
            None => Ok(row),
        }
    }

    /// A record whose fields are the named columns, built the way the dialect
    /// builds `named_struct`.
    fn record_of_columns(
        &self,
        name: &str,
        columns: Vec<(String, Expr)>,
    ) -> Result<Expr> {
        let mut args = Vec::with_capacity(columns.len() * 2);
        for (column, expr) in columns {
            args.push(Expr::Literal(ScalarValue::Utf8(Some(column)), None));
            args.push(expr);
        }
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_struct_literal(args, true)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => args = original,
            }
        }
        if let Some(named_struct) =
            self.context_provider.get_function_meta("named_struct")
        {
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                named_struct,
                args,
            )));
        }
        plan_err!(
            "{name} returns several columns and no record constructor is registered"
        )
    }

    pub(crate) fn check_unnest_arg(arg: &Expr, schema: &DFSchema) -> Result<()> {
        // Check argument type, array types are supported
        match arg.get_type(schema)? {
            DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::Struct(_)
            | DataType::Null => Ok(()),
            _ => {
                refusal_err!("42883", "unnest() can only be applied to array, struct and null")
            }
        }
    }
}

/// The arguments of a call as planned, each with the name it is written with.
type PlannedArgs = (Vec<Expr>, Vec<Option<String>>);

/// A scalar function call whose function is chosen and whose arguments are in
/// its parameters' order.
struct ScalarCall<'a> {
    function: Arc<ScalarUDF>,
    args: Vec<Expr>,
    /// For a call that names arguments, the parameter position and written
    /// name of each, in written order.
    written: Option<Vec<(usize, Option<String>)>>,
    object_name: &'a ObjectName,
    name_parts: &'a [String],
    span: Option<datafusion_common::Span>,
}

/// `planned`, which an expression planner made of a call of `function` over
/// `arity` arguments, as a call of the same catalog routine: a planner may
/// choose another implementation of the routine the call was bound to.
fn carry_routine(planned: Expr, function: &ScalarUDF, arity: usize) -> Expr {
    let Some(routine) = function.routine() else {
        return planned;
    };
    match planned {
        Expr::Alias(mut alias) => {
            alias.expr = Box::new(carry_routine(*alias.expr, function, arity));
            Expr::Alias(alias)
        }
        Expr::ScalarFunction(mut call)
            if call.args.len() == arity && call.func.routine().is_none() =>
        {
            call.func = Arc::new(call.func.as_routine(routine));
            Expr::ScalarFunction(call)
        }
        planned => planned,
    }
}

/// `call`, the planned call of a bound function, through the conversion
/// `result` of its value, beneath the name the call was given.
pub(super) fn converted_result(call: Expr, result: Option<Arc<ScalarUDF>>) -> Expr {
    let Some(result) = result else {
        return call;
    };
    match call {
        Expr::Alias(mut alias) => {
            alias.expr = Box::new(converted_result(*alias.expr, Some(result)));
            Expr::Alias(alias)
        }
        call => Expr::ScalarFunction(ScalarFunction::new_udf(result, vec![call])),
    }
}

/// Whether `arg` is a `key: value` or `key VALUE value` member of a JSON
/// constructor, whose key names no parameter.
fn is_json_member(arg: &FunctionArg) -> bool {
    let (FunctionArg::Named { operator, .. } | FunctionArg::ExprNamed { operator, .. }) =
        arg
    else {
        return false;
    };
    matches!(
        operator,
        FunctionArgOperator::Colon | FunctionArgOperator::Value
    )
}

/// Whether `arg` is the bare `*` of `count(*)`.
fn is_star_argument(arg: &FunctionArg) -> bool {
    matches!(arg, FunctionArg::Unnamed(FunctionArgExpr::Wildcard))
}

/// Whether `expr` is a constant: a literal or a parameter, or a cast, try-cast
/// or alias of one (`'|'::text`).
fn names_a_constant(expr: &Expr) -> bool {
    match expr {
        Expr::Literal(..) | Expr::Placeholder(_) => true,
        Expr::Cast(cast) => names_a_constant(&cast.expr),
        Expr::TryCast(cast) => names_a_constant(&cast.expr),
        Expr::Alias(alias) => names_a_constant(&alias.expr),
        _ => false,
    }
}

/// Whether `aggregate`'s WITHIN GROUP orders the values it aggregates
/// (LISTAGG) rather than supplying an ordered-set aggregate's input.
fn aggregate_orders_its_values(aggregate: &AggregateUDF) -> bool {
    aggregate.supports_within_group_clause() && !aggregate.within_group_arguments_are_direct()
}

/// PostgreSQL spells the Unicode normal form of `normalize(text, NFC)` as a
/// bare keyword. The parser hands it over as an identifier; lower it to the
/// string literal the function takes.
fn unicode_normal_form_args(
    name: &str,
    args: &[FunctionArg],
) -> Option<Vec<FunctionArg>> {
    if !name.eq_ignore_ascii_case("normalize") || args.len() != 2 {
        return None;
    }
    let FunctionArg::Unnamed(FunctionArgExpr::Expr(SQLExpr::Identifier(ident))) =
        &args[1]
    else {
        return None;
    };
    let form = ident.value.to_ascii_uppercase();
    if ident.quote_style.is_some()
        || !matches!(form.as_str(), "NFC" | "NFD" | "NFKC" | "NFKD")
    {
        return None;
    }
    let mut lowered = args.to_vec();
    lowered[1] = FunctionArg::Unnamed(FunctionArgExpr::Expr(SQLExpr::Value(
        Value::SingleQuotedString(form).with_empty_span(),
    )));
    Some(lowered)
}

/// The arguments of a call in the order the SQL wrote them: the parameter
/// position each binds to in `param_names` and the name it was written with
/// (`None` for a positional argument). `None` when a written name names no
/// parameter.
fn written_argument_positions(
    param_names: &[String],
    arg_names: &[Option<String>],
) -> Option<Vec<(usize, Option<String>)>> {
    arg_names
        .iter()
        .enumerate()
        .map(|(position, name)| match name {
            Some(name) => param_names
                .iter()
                .position(|param| param == name)
                .map(|position| (position, Some(name.clone()))),
            None => Some((position, None)),
        })
        .collect()
}

#[cfg(test)]
mod scalar_subquery_aggregate_tests {
    use super::*;
    use crate::parser::{DFParser, Statement};
    use crate::planner::{ContextProvider, ExprPlanner, TypePlanner};
    use arrow::array::Array;
    use arrow::datatypes::{Field, Schema};
    use datafusion_common::TableReference;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::error::{DataFusionSqlStateError, sqlstate_datafusion_err};
    use datafusion_common::metadata::FieldMetadata;
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{AggregateUDF, LogicalPlan, ScalarUDF, TableSource, WindowUDF};
    use datafusion_expr::{cast, col, lit, placeholder, try_cast};
    use datafusion_functions_aggregate::array_agg::array_agg_udaf;
    use sqlparser::ast::{DataType as SQLDataType, TypedString};
    use sqlparser::dialect::{OracleDialect, PostgreSqlDialect};
    use std::collections::HashMap;
    use std::sync::Arc;

    #[derive(Default)]
    struct ArrayContext {
        options: ConfigOptions,
        owns_missing_functions: bool,
        owns_national_literals: bool,
        owns_typed_literals: bool,
        prints_definitions: bool,
        planners: Vec<Arc<dyn ExprPlanner>>,
        type_planner: Option<Arc<dyn TypePlanner>>,
    }

    /// Records every call form it is asked to check, refusing each with
    /// `refusal` when one is set.
    #[derive(Debug, Default)]
    struct CallFormRecorder {
        calls: std::sync::Mutex<Vec<RawCallForm>>,
        refusal: Option<&'static str>,
    }

    impl ExprPlanner for CallFormRecorder {
        fn check_call_form(&self, call: &RawCallForm, _: &DFSchema) -> Result<()> {
            self.calls.lock().unwrap().push(call.clone());
            match self.refusal {
                Some(message) => Err(sqlstate_datafusion_err("42809", message)),
                None => Ok(()),
            }
        }
    }

    impl ContextProvider for ArrayContext {
        fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
            &self.planners
        }
        fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
            self.type_planner.clone()
        }
        fn plans_definitions_as_written(&self) -> bool {
            self.prints_definitions
        }
        fn get_table_source(&self, _: TableReference) -> Result<Arc<dyn TableSource>> {
            Ok(Arc::new(LogicalTableSource::new(Arc::new(Schema::new(
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Int32, true),
                ],
            )))))
        }
        fn plan_literal_value(&self, value: &Value) -> Result<Option<Expr>> {
            if self.owns_national_literals
                && let Value::NationalStringLiteral(value) = value
            {
                return Ok(Some(Expr::Literal(
                    ScalarValue::Binary(Some(value.as_bytes().to_vec())),
                    Some(FieldMetadata::from(HashMap::from([(
                        "owner_type".to_owned(),
                        "owned_text".to_owned(),
                    )]))),
                )));
            }
            Ok(None)
        }
        fn plan_typed_literal(&self, literal: &TypedString) -> Result<Option<Expr>> {
            if self.owns_typed_literals
                && let Value::SingleQuotedString(text) = &literal.value.value
            {
                return Ok(Some(Expr::Literal(
                    ScalarValue::Binary(Some(text.as_bytes().to_vec())),
                    Some(FieldMetadata::from(HashMap::from([(
                        "literal_origin".to_owned(),
                        "typed".to_owned(),
                    )]))),
                )));
            }
            Ok(None)
        }
        fn undefined_function_error(
            &self,
            name_parts: &[String],
            args: &mut dyn FnMut() -> Result<Vec<Expr>>,
            schema: &DFSchema,
        ) -> Result<Option<DataFusionError>> {
            if !self.owns_missing_functions {
                return Ok(None);
            }
            let name = self.function_key(name_parts);
            let types = args()?
                .iter()
                .map(|argument| {
                    let (_, field) = argument.to_field(schema)?;
                    Ok(field
                        .metadata()
                        .get("owner_type")
                        .cloned()
                        .unwrap_or_else(|| field.data_type().to_string()))
                })
                .collect::<Result<Vec<_>>>()?
                .join(", ");
            Ok(Some(sqlstate_datafusion_err(
                "42883",
                format!("function {name}({types}) does not exist"),
            )))
        }
        fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
            (name == "pair").then(|| {
                Arc::new(datafusion_expr::create_udf(
                    "pair",
                    vec![DataType::Int64, DataType::Int64],
                    DataType::Int64,
                    datafusion_expr::Volatility::Immutable,
                    Arc::new(
                        |args: &[datafusion_expr::ColumnarValue]| -> Result<
                            datafusion_expr::ColumnarValue,
                        > { Ok(args[0].clone()) },
                    ),
                ))
            })
        }
        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            (name == "array_agg").then(array_agg_udaf)
        }
        fn get_window_meta(&self, _: &str) -> Option<Arc<WindowUDF>> {
            None
        }
        fn get_variable_type(&self, _: &[String]) -> Option<DataType> {
            None
        }
        fn options(&self) -> &ConfigOptions {
            &self.options
        }
        fn udf_names(&self) -> Vec<String> {
            vec![]
        }
        fn udaf_names(&self) -> Vec<String> {
            vec!["array_agg".into()]
        }
        fn udwf_names(&self) -> Vec<String> {
            vec![]
        }
    }

    fn plan_with_context(sql: &str, context: &ArrayContext) -> Result<LogicalPlan> {
        let statement = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?
            .pop_front()
            .expect("one statement");
        SqlToRel::new(context).statement_to_plan(statement)
    }

    #[test]
    fn literal_owner_can_preserve_its_type_and_binary_carrier() -> Result<()> {
        let context = ArrayContext {
            owns_national_literals: true,
            ..Default::default()
        };
        let plan = plan_with_context("SELECT N'é'", &context)?;
        let LogicalPlan::Projection(projection) = plan else {
            panic!("literal query projects its result")
        };
        let expression = projection.expr[0].clone().unalias();
        assert!(
            matches!(&expression, Expr::Literal(ScalarValue::Binary(Some(value)), _) if value == &[0xc3, 0xa9])
        );
        let (_, field) = expression.to_field(projection.input.schema())?;
        assert_eq!(field.data_type(), &DataType::Binary);
        assert_eq!(
            field.metadata().get("owner_type").map(String::as_str),
            Some("owned_text")
        );
        Ok(())
    }

    #[test]
    fn declined_literal_preserves_default_types_and_unsupported_values() -> Result<()> {
        let context = ArrayContext::default();
        let plan = plan_with_context("SELECT 'ordinary', 3", &context)?;
        assert_eq!(plan.schema().field(0).data_type(), &DataType::Utf8);
        assert_eq!(plan.schema().field(1).data_type(), &DataType::Int32);
        let error = plan_with_context("SELECT N'ordinary'", &context).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("Unsupported Value 'NationalStringLiteral")
        );
        Ok(())
    }

    #[test]
    fn typed_literal_owner_preserves_bytes_and_metadata_through_subqueries() -> Result<()> {
        let context = ArrayContext {
            owns_typed_literals: true,
            ..Default::default()
        };
        let plan = plan_with_context(
            "SELECT x AS result FROM (SELECT TIMESTAMP '9999-12-31 23:59:59.123456789' AS x) q",
            &context,
        )?;
        let field = plan.schema().field(0);
        assert_eq!(field.name(), "result");
        assert_eq!(field.data_type(), &DataType::Binary);
        assert_eq!(field.metadata().get("literal_origin").map(String::as_str), Some("typed"));
        let LogicalPlan::Projection(outer) = plan else {
            panic!("outer projection")
        };
        let LogicalPlan::SubqueryAlias(alias) = outer.input.as_ref() else {
            panic!("derived table alias")
        };
        let LogicalPlan::Projection(inner) = alias.input.as_ref() else {
            panic!("inner projection")
        };
        assert!(matches!(
            inner.expr[0].clone().unalias(),
            Expr::Literal(ScalarValue::Binary(Some(bytes)), _)
                if bytes == b"9999-12-31 23:59:59.123456789"
        ));
        let cast = plan_with_context("SELECT CAST('2026-01-02' AS DATE)", &context)?;
        assert_eq!(cast.schema().field(0).data_type(), &DataType::Date32);
        assert!(!cast.schema().field(0).metadata().contains_key("literal_origin"));
        Ok(())
    }

    #[test]
    fn declined_typed_literal_preserves_postgres_date_and_parameter_planning() -> Result<()> {
        let context = ArrayContext::default();
        let Some(Statement::Statement(statement)) = DFParser::parse_sql_with_dialect(
            "SELECT DATE '2026-01-02', DATE $1",
            &PostgreSqlDialect {},
        )?
        .pop_front() else {
            panic!("one SQL statement")
        };
        // The types a host prepares the statement with.
        let mut planner_context = PlannerContext::new().with_prepare_param_data_types(vec![
            Arc::new(Field::new("$1", DataType::Date32, true)),
        ]);
        let plan = SqlToRel::new(&context)
            .sql_statement_to_plan_with_context_ref(&statement, &mut planner_context)?;
        assert_eq!(plan.schema().field(0).data_type(), &DataType::Date32);
        assert_eq!(plan.get_parameter_types()?.get("$1"), Some(&Some(DataType::Date32)));
        Ok(())
    }

    #[test]
    fn oracle_only_clauses_require_native_dialect_lowering() -> Result<()> {
        let context = ArrayContext::default();
        for sql in [
            "SELECT CHR(65 USING NCHAR_CS)",
            "SELECT JSON_SERIALIZE('{}' PRETTY)",
            "SELECT JSON_SERIALIZE('{}' ASCII)",
            "SELECT JSON_SERIALIZE('{}' TRUNCATE)",
            "SELECT JSON_SERIALIZE('{}' ORDERED)",
            "SELECT JSON('{}' EXTENDED)",
            "SELECT JSON_SCALAR(NULL SQL NULL ON NULL)",
            "SELECT FROM_VECTOR('[1]' RETURNING CLOB FORMAT DENSE)",
            "SELECT '{}' IS JSON FORMAT JSON",
            "SELECT '{}' IS JSON STRICT",
            "SELECT '{}' IS JSON DISALLOW SCALARS",
        ] {
            let statement = DFParser::parse_sql_with_dialect(sql, &OracleDialect {})?
                .pop_front()
                .expect("one statement");
            let error = SqlToRel::new(&context).statement_to_plan(statement).unwrap_err();
            assert!(
                error.to_string().contains("dialect expression lowering"),
                "{sql}: {error}"
            );
        }
        Ok(())
    }

    #[derive(Debug)]
    struct OracleTypeFields;

    impl TypePlanner for OracleTypeFields {
        fn plan_type(&self, sql_type: &SQLDataType) -> Result<Option<DataType>> {
            Ok(match sql_type {
                SQLDataType::OracleInterval { .. } => Some(DataType::FixedSizeBinary(16)),
                SQLDataType::Ref(_) => Some(DataType::FixedSizeBinary(24)),
                _ => None,
            })
        }

        fn plan_field_metadata(
            &self,
            sql_type: &SQLDataType,
        ) -> Result<Option<HashMap<String, String>>> {
            Ok(match sql_type {
                SQLDataType::OracleInterval {
                    leading_precision: Some(leading),
                    fractional_seconds_precision: Some(fractional),
                    ..
                } => Some(HashMap::from([
                    ("leading".into(), leading.to_string()),
                    ("fractional".into(), fractional.to_string()),
                ])),
                SQLDataType::Ref(name) => Some(HashMap::from([
                    ("schema".into(), name.0[0].as_ident().unwrap().value.clone()),
                    ("type".into(), name.0[1].as_ident().unwrap().value.clone()),
                ])),
                _ => None,
            })
        }
    }

    #[test]
    fn oracle_interval_facets_and_ref_identity_reach_the_type_owner() -> Result<()> {
        let context = ArrayContext {
            type_planner: Some(Arc::new(OracleTypeFields)),
            ..Default::default()
        };
        let statement = DFParser::parse_sql_with_dialect(
            "SELECT CAST(NULL AS INTERVAL DAY(9) TO SECOND(7)) AS duration, \
             CAST(NULL AS REF hr.\"Person\") AS person",
            &OracleDialect {},
        )?.pop_front().expect("one statement");
        let plan = SqlToRel::new(&context).statement_to_plan(statement)?;
        assert_eq!(plan.schema().field(0).data_type(), &DataType::FixedSizeBinary(16));
        assert_eq!(plan.schema().field(0).metadata().get("leading").map(String::as_str), Some("9"));
        assert_eq!(plan.schema().field(0).metadata().get("fractional").map(String::as_str), Some("7"));
        assert_eq!(plan.schema().field(1).data_type(), &DataType::FixedSizeBinary(24));
        assert_eq!(plan.schema().field(1).metadata().get("schema").map(String::as_str), Some("HR"));
        assert_eq!(plan.schema().field(1).metadata().get("type").map(String::as_str), Some("Person"));
        Ok(())
    }

    #[test]
    fn missing_function_owner_gets_original_fields_and_source_location() {
        let context = ArrayContext {
            owns_missing_functions: true,
            owns_national_literals: true,
            ..Default::default()
        };
        let error =
            plan_with_context("SELECT absent(N'word', a) FROM t", &context).unwrap_err();
        let DataFusionError::External(source) = error.find_root() else {
            panic!("owner SQLSTATE must survive diagnostic attachment")
        };
        let state = source.downcast_ref::<DataFusionSqlStateError>().unwrap();
        assert_eq!(state.sqlstate, "42883");
        assert_eq!(
            state.message,
            "function absent(owned_text, Int32) does not exist"
        );
        assert_eq!(error.diagnostic().unwrap().span.unwrap().start.column, 8);
    }

    fn recording_context(
        refusal: Option<&'static str>,
    ) -> (ArrayContext, Arc<CallFormRecorder>) {
        let recorder = Arc::new(CallFormRecorder {
            refusal,
            ..Default::default()
        });
        let context = ArrayContext {
            planners: vec![Arc::clone(&recorder) as Arc<dyn ExprPlanner>],
            ..Default::default()
        };
        (context, recorder)
    }

    /// A DISTINCT aggregate adds no constant argument to its sort keys: a
    /// literal or parameter, cast or aliased (`string_agg(DISTINCT txt,
    /// '|'::text ORDER BY txt)`), names a constant; a column, or a cast of
    /// one, does not.
    #[test]
    fn a_cast_or_aliased_literal_names_a_constant() {
        for constant in [
            lit("|"),
            placeholder("$1"),
            cast(lit("|"), DataType::Utf8),
            try_cast(placeholder("$1"), DataType::Utf8),
            cast(lit(1), DataType::Int64).alias("sep"),
        ] {
            assert!(names_a_constant(&constant), "{constant}");
        }
        for computed in [
            col("a"),
            cast(col("a"), DataType::Utf8),
            col("a").alias("sep"),
        ] {
            assert!(!names_a_constant(&computed), "{computed}");
        }
    }

    #[test]
    fn within_group_calls_are_checked_with_their_sort_keys_as_trailing_arguments() {
        let (context, recorder) = recording_context(None);
        let error = plan_with_context(
            "SELECT array_agg(a) WITHIN GROUP (ORDER BY b DESC) FROM t",
            &context,
        )
        .unwrap_err();
        assert!(
            error.to_string().contains(
                "WITHIN GROUP is only supported for ordered-set aggregate functions"
            ),
            "{error}"
        );
        let calls = recorder.calls.lock().unwrap();
        let [call] = calls.as_slice() else {
            panic!("one call form is checked: {calls:?}")
        };
        assert_eq!(call.name, "array_agg");
        assert_eq!(call.args.len(), 2);
        assert_eq!(call.within_group, 1);
        assert!(matches!(&call.args[1], Expr::Column(column) if column.name == "b"));
        assert_eq!(
            call.arg_spans
                .iter()
                .map(|span| span.map(|span| span.start.column))
                .collect::<Vec<_>>(),
            vec![Some(18), Some(44)]
        );
        assert_eq!(call.name_span.unwrap().start.column, 8);
        assert!(!call.over && !call.star && call.resolved.is_none());
    }

    #[test]
    fn a_star_argument_is_no_argument_of_the_checked_call() {
        let (context, recorder) = recording_context(None);
        let error = plan_with_context(
            "SELECT array_agg(*) WITHIN GROUP (ORDER BY a) OVER () FROM t",
            &context,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("OVER is not supported for ordered-set aggregate array_agg"),
            "{error}"
        );
        let calls = recorder.calls.lock().unwrap();
        let [call] = calls.as_slice() else {
            panic!("one call form is checked: {calls:?}")
        };
        assert!(call.star && call.over);
        assert_eq!((call.args.len(), call.within_group), (1, 1));
    }

    #[test]
    fn a_refused_call_form_reports_the_planner_error() {
        let (context, _) = recording_context(Some("refused"));
        let error = plan_with_context(
            "SELECT array_agg(a) WITHIN GROUP (ORDER BY b) FROM t",
            &context,
        )
        .unwrap_err();
        let DataFusionError::External(source) = error.find_root() else {
            panic!("the refusal keeps its SQLSTATE: {error}")
        };
        let state = source.downcast_ref::<DataFusionSqlStateError>().unwrap();
        assert_eq!(
            (state.sqlstate.as_str(), state.message.as_str()),
            ("42809", "refused")
        );
    }

    /// A provider that words no report of its own leaves PostgreSQL's: the
    /// arguments are planned first, as PostgreSQL analyzes them before it
    /// looks the function up, and a call of no function is the typed
    /// undefined function, named as written, never a suggestion.
    #[test]
    fn a_declined_missing_function_is_the_typed_undefined_function() {
        let context = ArrayContext::default();
        let error = plan_with_context("SELECT absent(no_such_column) FROM t", &context)
            .unwrap_err();
        assert!(error.to_string().contains("no_such_column"), "{error}");
        let error = plan_with_context("SELECT \"Absent\".absent(a) FROM t", &context)
            .unwrap_err();
        let failure = error
            .function_call_failure()
            .expect("an undefined function is a typed call failure");
        assert_eq!(failure.name_parts, ["Absent", "absent"]);
        assert_eq!(
            failure.kind,
            datafusion_common::error::FunctionCallFailureKind::Undefined
        );
        assert_eq!(failure.argument_types.len(), 1);
        assert!(!error.to_string().contains("Did you mean"), "{error}");
    }

    /// A call its function's signature does not take is refused where it is
    /// planned, as the typed call failure named by the written name, by
    /// count and by type alike.
    #[test]
    fn a_call_its_signature_does_not_take_is_refused_by_its_written_name() {
        let context = ArrayContext::default();
        let error = plan_with_context("SELECT PAIR(a) FROM t", &context).unwrap_err();
        let failure = error.function_call_failure().expect("a typed call failure");
        assert_eq!(failure.name_parts, ["pair"]);
        assert_eq!(
            failure.kind,
            datafusion_common::error::FunctionCallFailureKind::ArgumentCount(
                datafusion_common::error::AcceptedArgumentCount::exactly(2)
            )
        );
        assert!(error.diagnostic().is_some(), "the refusal names the call");
        let error =
            plan_with_context("SELECT pair(a, a, a) FROM t", &context).unwrap_err();
        let failure = error.function_call_failure().expect("a typed call failure");
        assert_eq!(failure.argument_types.len(), 3);
    }

    #[test]
    fn missing_function_owner_preserves_argument_errors_and_registered_calls()
    -> Result<()> {
        let context = ArrayContext {
            owns_missing_functions: true,
            ..Default::default()
        };
        let error = plan_with_context("SELECT absent(no_such_column) FROM t", &context)
            .unwrap_err();
        assert!(error.to_string().contains("no_such_column"));
        assert!(!error.to_string().contains("function absent("));
        assert!(plan_with_context("SELECT array_agg(a) FROM t", &context).is_ok());
        Ok(())
    }

    fn planned_array(sql: &str) -> Result<datafusion_expr::Aggregate> {
        planned_array_in(sql, &ArrayContext::default())
    }

    fn planned_array_in(
        sql: &str,
        context: &ArrayContext,
    ) -> Result<datafusion_expr::Aggregate> {
        let LogicalPlan::Projection(projection) = plan_with_context(sql, context)? else {
            panic!("ARRAY query must project its result")
        };
        // A definition bound to be printed also marks the sublink written.
        let mut planned = &projection.expr[0];
        while let Expr::Alias(alias) = planned {
            planned = alias.expr.as_ref();
        }
        let Expr::ScalarSubquery(subquery) = planned else {
            panic!("ARRAY result must be a scalar subquery: {planned}")
        };
        let LogicalPlan::Projection(constructed) = subquery.subquery.as_ref() else {
            panic!("ARRAY body must construct its array over the aggregate")
        };
        let LogicalPlan::Aggregate(aggregate) = constructed.input.as_ref() else {
            panic!("ARRAY body must aggregate the complete query")
        };
        Ok(aggregate.clone())
    }

    #[test]
    fn printed_array_subquery_keeps_its_query_as_written() -> Result<()> {
        let context = ArrayContext {
            prints_definitions: true,
            ..ArrayContext::default()
        };
        for query in [
            "SELECT a FROM t ORDER BY b DESC, 1",
            "SELECT a + 1 AS c FROM t ORDER BY c LIMIT 2",
            "SELECT DISTINCT a FROM t ORDER BY a",
        ] {
            let aggregate =
                planned_array_in(&format!("SELECT ARRAY({query})"), &context)?;
            assert!(aggregate_ordering(&aggregate).is_empty(), "{query}");
            assert_eq!(
                aggregate.input.as_ref(),
                &plan_with_context(query, &context)?,
                "{query}"
            );
        }
        Ok(())
    }

    #[test]
    fn array_subquery_constructs_the_empty_array_when_no_row_aggregates() -> Result<()> {
        let context = ArrayContext::default();
        let statement = DFParser::parse_sql_with_dialect(
            "SELECT ARRAY(SELECT a FROM t WHERE false)",
            &PostgreSqlDialect {},
        )?
        .pop_front()
        .expect("one statement");
        let plan = SqlToRel::new(&context).statement_to_plan(statement)?;
        let LogicalPlan::Projection(projection) = plan else {
            panic!("ARRAY query must project its result")
        };
        let Expr::ScalarSubquery(subquery) = projection.expr[0].clone().unalias() else {
            panic!("ARRAY result must be a scalar subquery")
        };
        let LogicalPlan::Projection(constructed) = subquery.subquery.as_ref() else {
            panic!("ARRAY body must construct its array over the aggregate")
        };
        let Expr::Case(case) = constructed.expr[0].clone().unalias() else {
            panic!("ARRAY must construct the empty array for a NULL aggregate")
        };
        let Some(Expr::Literal(ScalarValue::List(empty), Some(metadata))) =
            case.else_expr.as_deref()
        else {
            panic!("the empty array is a list literal")
        };
        assert!(
            metadata
                .inner()
                .contains_key(expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY)
        );
        assert_eq!((empty.as_ref().len(), empty.value_length(0)), (1, 0));
        assert_eq!(
            constructed.schema.field(0).data_type(),
            constructed.input.schema().field(0).data_type()
        );
        Ok(())
    }

    fn aggregate_ordering(aggregate: &datafusion_expr::Aggregate) -> &[SortExpr] {
        let Expr::AggregateFunction(function) = &aggregate.aggr_expr[0] else {
            panic!("expected ARRAY_AGG")
        };
        for argument in &function.params.args {
            for column in argument.column_refs() {
                assert!(aggregate.input.schema().has_column(column), "{column}");
            }
        }
        for sort in &function.params.order_by {
            for column in sort.expr.column_refs() {
                assert!(aggregate.input.schema().has_column(column), "{column}");
            }
        }
        &function.params.order_by
    }

    #[test]
    fn scalar_subquery_aggregate_orders_computed_projection_by_unselected_input()
    -> Result<()> {
        let aggregate = planned_array(
            "SELECT ARRAY(SELECT a + 1 FROM t ORDER BY b DESC NULLS LAST)",
        )?;
        let ordering = aggregate_ordering(&aggregate);
        assert_eq!(ordering.len(), 1);
        assert!(!ordering[0].asc);
        assert!(!ordering[0].nulls_first);
        let mut materialized = 0;
        aggregate.input.apply(|plan| {
            if let LogicalPlan::Projection(projection) = plan {
                materialized += projection.expr.iter().filter(|expr| {
                    matches!(expr, Expr::Alias(alias) if alias.name.starts_with("__scalar_subquery_order_")
                        && matches!(alias.expr.as_ref(), Expr::Column(column) if column.name == "b"))
                }).count();
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        assert_eq!(
            materialized, 1,
            "ordering is evaluated once, before row selection"
        );
        Ok(())
    }

    #[test]
    fn scalar_subquery_aggregate_resolves_output_aliases_and_ordinals() -> Result<()> {
        for sql in [
            "SELECT ARRAY(SELECT a + 1 AS value FROM t ORDER BY value DESC)",
            "SELECT ARRAY(SELECT a + 1 FROM t ORDER BY 1 DESC)",
            "SELECT ARRAY(SELECT a + 1 AS b FROM t ORDER BY b DESC)",
        ] {
            let aggregate = planned_array(sql)?;
            let ordering = aggregate_ordering(&aggregate);
            assert_eq!(ordering.len(), 1, "{sql}");
            assert!(!ordering[0].asc, "{sql}");
        }
        Ok(())
    }

    #[test]
    fn scalar_subquery_aggregate_preserves_limit_and_distinct() -> Result<()> {
        for (sql, limits, distincts) in [
            (
                "SELECT ARRAY(SELECT a + 1 FROM t ORDER BY b LIMIT 2 OFFSET 1)",
                1,
                0,
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT a FROM t ORDER BY a DESC)",
                0,
                1,
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT a FROM t ORDER BY a DESC LIMIT 2)",
                1,
                1,
            ),
            (
                "SELECT ARRAY(SELECT DISTINCT ON (a) a + 1 FROM t ORDER BY a, b DESC LIMIT 2)",
                1,
                1,
            ),
        ] {
            let aggregate = planned_array(sql)?;
            assert!(!aggregate_ordering(&aggregate).is_empty(), "{sql}");
            let (mut found_limits, mut found_distincts) = (0, 0);
            aggregate.input.apply(|plan| {
                match plan {
                    LogicalPlan::Limit(_) => found_limits += 1,
                    LogicalPlan::Distinct(_) => found_distincts += 1,
                    _ => {}
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            assert_eq!(
                (found_limits, found_distincts),
                (limits, distincts),
                "{sql}"
            );
        }
        Ok(())
    }

    fn query(sql: &str) -> sqlparser::ast::AstBox<sqlparser::ast::Query> {
        let Statement::Statement(statement) =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})
                .expect("valid SQL")
                .pop_front()
                .expect("one statement")
        else {
            panic!("ordinary SQL statement")
        };
        let sqlparser::ast::Statement::Query(query) = *statement else {
            panic!("query statement")
        };
        query
    }

    fn outer_schema(qualifier: &str) -> DFSchema {
        DFSchema::try_from_qualified_schema(
            qualifier,
            &Schema::new(vec![Field::new("a", DataType::Int32, false)]),
        )
        .expect("qualified schema")
    }

    #[test]
    fn scalar_subquery_aggregate_keeps_all_outer_correlation_scopes() -> Result<()> {
        let context = ArrayContext::default();
        let planner = SqlToRel::new(&context);
        let mut scopes = PlannerContext::new();
        let outer: Arc<DFSchema> = Arc::new(outer_schema("outer_row"));
        scopes.push_outer_query_schema(Arc::clone(&outer));
        let expr = planner.plan_array_subquery_constructor(
            &query("SELECT i.a + middle_row.a FROM t i WHERE i.b = outer_row.a ORDER BY i.b LIMIT 1"),
            &outer_schema("middle_row"), &mut scopes,
        )?;
        let Expr::ScalarSubquery(subquery) = expr else {
            panic!("ARRAY subquery")
        };
        assert_eq!(subquery.outer_ref_columns.len(), 2);
        assert_eq!(scopes.outer_query_schema_stack().len(), 1);
        assert!(Arc::ptr_eq(&scopes.outer_query_schema_stack()[0], &outer));
        Ok(())
    }

    #[test]
    fn scalar_subquery_aggregate_restores_scopes_after_planning_error() {
        let context = ArrayContext::default();
        let planner = SqlToRel::new(&context);
        let mut scopes = PlannerContext::new();
        let outer: Arc<DFSchema> = Arc::new(outer_schema("outer_row"));
        scopes.push_outer_query_schema(Arc::clone(&outer));
        assert!(
            planner
                .plan_array_subquery_constructor(
                    &query("SELECT missing_column FROM t ORDER BY b"),
                    &outer_schema("middle_row"),
                    &mut scopes,
                )
                .is_err()
        );
        assert_eq!(scopes.outer_query_schema_stack().len(), 1);
        assert!(Arc::ptr_eq(&scopes.outer_query_schema_stack()[0], &outer));
    }
}
