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

//! Optimizer rule for type validation and coercion

use std::sync::Arc;

use datafusion_expr::binary::BinaryTypeCoercer;
use itertools::{Itertools as _, izip};

use arrow::array::{ListArray, new_empty_array};
use arrow::buffer::OffsetBuffer;
use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{refusal_datafusion_err, refusal_err};

use crate::analyzer::AnalyzerRule;
use crate::utils::NamePreserver;
use datafusion_common::config::ConfigOptions;
use datafusion_common::descent::check_descent;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, ScalarValue, TableReference,
    internal_datafusion_err, internal_err, not_impl_err, 
    plan_err,
};
use datafusion_expr::expr::{
    self, AggregateFunctionParams, Alias, AllExpr, AnyExpr, Between, BinaryExpr, Case,
    Exists, InList, InSubquery, Like, QuantifiedSource, ScalarFunction, Sort,
    WindowFunction,
};
use datafusion_expr::expr_rewriter::{coerce_plan_expr_for_schema, transform_up_by_type};
use datafusion_expr::expr_schema::cast_subquery;
use datafusion_expr::logical_plan::Subquery;
use datafusion_expr::type_coercion::binary::{comparison_coercion, like_coercion};
use datafusion_expr::type_coercion::functions::{
    data_types_with_scalar_udf, fields_with_aggregate_udf, fields_with_window_udf,
};
use datafusion_expr::type_coercion::other::{
    get_coerce_type_for_case_expression, get_coerce_type_for_list,
};
use datafusion_expr::type_coercion::{is_datetime, is_utf8_or_utf8view_or_large_utf8};
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    AggregateUDF, DmlStatement, Expr, ExprSchemable, Join, Limit, LogicalPlan, Operator,
    Projection, ScalarUDF, Union, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowUDF, is_false, is_not_false, is_not_true, is_not_unknown, is_true, is_unknown,
    not,
};

/// What a coerced plan keeps as its query wrote it.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
struct AsWritten {
    /// See [`TypeCoercion::keeping_queries_as_written`].
    queries: bool,
    /// See [`TypeCoercion::keeping_case_operands_as_written`].
    case_operands: bool,
}

/// Performs type coercion by determining the schema
/// and performing the expression rewrites.
#[derive(Default, Debug)]
pub struct TypeCoercion {
    as_written: AsWritten,
}

impl TypeCoercion {
    pub fn new() -> Self {
        Self::default()
    }

    /// Coercion of a plan to be printed back as SQL rather than executed. As
    /// in PostgreSQL's parse tree, the inputs of a set operation keep the
    /// expressions and the column names their queries wrote; only the
    /// operation's output takes their common types. A sub-select compared by
    /// `IN`, `ANY` or `ALL` keeps its column too, and the operand beside it
    /// its type: the operator of the comparison says what it reads them as.
    pub fn keeping_queries_as_written() -> Self {
        Self {
            as_written: AsWritten {
                queries: true,
                case_operands: false,
            },
        }
    }

    /// This coercion, which also leaves the operand of a `CASE` and the values
    /// it is compared with as they are where `keep` is set. Each comparison
    /// has an operator of its own, which says what it reads them as; only a
    /// `CASE` that is evaluated needs them in one type.
    pub fn keeping_case_operands_as_written(mut self, keep: bool) -> Self {
        self.as_written.case_operands = keep;
        self
    }
}

/// Coerce output schema based upon optimizer config.
fn coerce_output(plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
    if !config.optimizer.expand_views_at_output {
        return Ok(plan);
    }

    let outer_refs = plan.expressions();
    if outer_refs.is_empty() {
        return Ok(plan);
    }

    if let Some(dfschema) = transform_schema_to_nonview(plan.schema()) {
        coerce_plan_expr_for_schema(plan, &dfschema?)
    } else {
        Ok(plan)
    }
}

impl AnalyzerRule for TypeCoercion {
    fn name(&self) -> &str {
        "type_coercion"
    }

    fn analyze(&self, plan: LogicalPlan, config: &ConfigOptions) -> Result<LogicalPlan> {
        let empty_schema = DFSchema::empty();

        // recurse
        let transformed_plan = plan
            .transform_up_with_subqueries(|plan| {
                analyze_internal(&empty_schema, plan, self.as_written)
            })?
            .data;

        // finish
        coerce_output(transformed_plan, config)
    }
}

/// use the external schema to handle the correlated subqueries case
///
/// Assumes that children have already been optimized
fn analyze_internal(
    external_schema: &DFSchema,
    plan: LogicalPlan,
    as_written: AsWritten,
) -> Result<Transformed<LogicalPlan>> {
    // get schema representing all available input fields. This is used for data type
    // resolution only, so order does not matter here
    let mut schema = merge_schema(&plan.inputs());

    if let LogicalPlan::TableScan(ts) = &plan {
        let source_schema = DFSchema::try_from_qualified_schema(
            ts.table_name.clone(),
            &ts.source.schema(),
        )?;
        schema.merge(&source_schema);
    }

    // merge the outer schema for correlated subqueries
    // like case:
    // select t2.c2 from t1 where t1.c1 in (select t2.c1 from t2 where t2.c2=t1.c3)
    schema.merge(external_schema);

    // A join's right input that reads its left input, a LATERAL item, reads
    // the left input's columns as they are typed now.
    let plan = match plan {
        LogicalPlan::Join(mut join) => {
            let right = coerced_over_current_outer_types(
                Arc::unwrap_or_clone(join.right),
                join.left.schema(),
                as_written,
            )?;
            join.right = Arc::new(right);
            LogicalPlan::Join(join)
        }
        other => other,
    };

    // Coerce filter predicates to boolean (handles `WHERE NULL`)
    let plan = if let LogicalPlan::Filter(mut filter) = plan {
        filter.predicate = filter.predicate.cast_to(&DataType::Boolean, &schema)?;
        LogicalPlan::Filter(filter)
    } else {
        plan
    };

    let plan = match plan {
        LogicalPlan::Dml(dml) => {
            coerce_conflict_update(dml, as_written)?
                .update_data(LogicalPlan::Dml)
        }
        other => Transformed::no(other),
    };

    let mut expr_rewrite = TypeCoercionRewriter {
        schema: &schema,
        as_written,
    };

    let name_preserver = NamePreserver::new(&plan.data);
    // apply coercion rewrite all expressions in the plan individually
    plan.transform_data(|plan| {
        plan.map_expressions(|expr| {
            let original_name = name_preserver.save(&expr);
            expr_rewrite
                .coerce_expr(expr)
                .map(|transformed| transformed.update_data(|e| original_name.restore(e)))
        })
    })?
    // some plans need extra coercion after their expressions are coerced
    .map_data(|plan| expr_rewrite.coerce_plan(plan))?
    // recompute the schema after the expressions have been rewritten as the types may have changed
    .map_data(|plan| plan.recompute_schema())
}

/// `dml` with the values and the condition of its ON CONFLICT DO UPDATE action
/// coerced. They are over the conflicting row and the proposed one, which are
/// no input of the statement, and so are what their subqueries read and what
/// is compared with the rows of one.
fn coerce_conflict_update(
    dml: DmlStatement,
    as_written: AsWritten,
) -> Result<Transformed<DmlStatement>> {
    let Some(rows) = dml.conflict_update_scope()? else {
        return Ok(Transformed::no(dml));
    };
    let mut rewriter = TypeCoercionRewriter {
        schema: &rows,
        as_written,
    };
    dml.map_conflict_update(|expr| rewriter.coerce_expr(expr))
}

/// `subquery`, whose operators are coerced already, with each outer reference
/// to a column of `outer` typed as that column is now, and coerced again from
/// its leaves if a reference's type changed.
///
/// The binder records a column's type in each outer reference to it. The
/// coercion of the block that computes the column can change that type
/// afterwards: a `CASE` or a `UNION` of two integer widths takes the wider.
fn coerced_over_current_outer_types(
    subquery: LogicalPlan,
    outer: &DFSchema,
    as_written: AsWritten,
) -> Result<LogicalPlan> {
    let typed = with_current_outer_types(subquery, outer, &mut Vec::new())?;
    if !typed.transformed {
        return Ok(typed.data);
    }
    let empty_schema = DFSchema::empty();
    typed
        .data
        .transform_up_with_subqueries(|plan| {
            analyze_internal(&empty_schema, plan, as_written)
        })
        .map(|coerced| coerced.data)
}

/// `plan` with each outer reference to a column of `outer` carrying the
/// column's current field, where its type differs from the one the reference
/// carries.
///
/// `nearer` holds the columns of the blocks between `plan` and `outer`,
/// outermost first: the inputs of an operator of `plan` for the subqueries
/// its expressions hold, and a join's left input for its right. A reference
/// to a column one of them has belongs to that block and is left as it is.
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn with_current_outer_types(
    plan: LogicalPlan,
    outer: &DFSchema,
    nearer: &mut Vec<DFSchema>,
) -> Result<Transformed<LogicalPlan>> {
    check_descent()?;
    let inputs_typed = match plan {
        LogicalPlan::Join(mut join) => {
            let left =
                with_current_outer_types(Arc::unwrap_or_clone(join.left), outer, nearer)?;
            nearer.push(left.data.schema().as_ref().clone());
            let right =
                with_current_outer_types(Arc::unwrap_or_clone(join.right), outer, nearer);
            nearer.pop();
            let right = right?;
            let transformed = left.transformed || right.transformed;
            join.left = Arc::new(left.data);
            join.right = Arc::new(right.data);
            Transformed::new_transformed(LogicalPlan::Join(join), transformed)
        }
        other => {
            other.map_children(|input| with_current_outer_types(input, outer, nearer))?
        }
    };
    let typed = |expr: Expr, nearer: &[DFSchema]| {
        expr.transform_up(|node| match node {
            Expr::OuterReferenceColumn(field, column) => {
                if nearer.iter().any(|block| block.has_column(&column)) {
                    return Ok(Transformed::no(Expr::OuterReferenceColumn(
                        field, column,
                    )));
                }
                match outer.qualified_field_from_column(&column) {
                    Ok((_, current)) if current.data_type() != field.data_type() => {
                        Ok(Transformed::yes(Expr::OuterReferenceColumn(
                            Arc::clone(current),
                            column,
                        )))
                    }
                    _ => Ok(Transformed::no(Expr::OuterReferenceColumn(field, column))),
                }
            }
            other => Ok(Transformed::no(other)),
        })
    };
    let inputs_were_typed = inputs_typed.transformed;
    let own_typed = match inputs_typed.data {
        // The references a subquery lists are those its operators hold.
        LogicalPlan::Subquery(mut subquery) => {
            let mut transformed = false;
            let mut listed = Vec::with_capacity(subquery.outer_ref_columns.len());
            for reference in subquery.outer_ref_columns {
                let reference = typed(reference, nearer)?;
                transformed |= reference.transformed;
                listed.push(reference.data);
            }
            subquery.outer_ref_columns = listed;
            Transformed::new_transformed(LogicalPlan::Subquery(subquery), transformed)
        }
        other => other.map_expressions(|expr| typed(expr, nearer))?,
    };
    let own_were_typed = own_typed.transformed;
    let block = merge_schema(&own_typed.data.inputs());
    nearer.push(block);
    let subqueries_typed = own_typed
        .data
        .map_subqueries(|subquery| with_current_outer_types(subquery, outer, nearer));
    nearer.pop();
    let subqueries_typed = subqueries_typed?;
    let transformed = inputs_were_typed || own_were_typed || subqueries_typed.transformed;
    Ok(Transformed::new_transformed(
        subqueries_typed.data,
        transformed,
    ))
}

/// Rewrite expressions to apply type coercion.
pub struct TypeCoercionRewriter<'a> {
    pub(crate) schema: &'a DFSchema,
    as_written: AsWritten,
}

impl<'a> TypeCoercionRewriter<'a> {
    /// Create a new [`TypeCoercionRewriter`] with a provided schema
    /// representing both the inputs and output of the [`LogicalPlan`] node.
    pub fn new(schema: &'a DFSchema) -> Self {
        Self {
            schema,
            as_written: AsWritten::default(),
        }
    }

    /// The plan of a subquery written in an expression over this rewriter's
    /// schema, coerced.
    ///
    /// The subquery's operators were coerced before the block that encloses
    /// it. Where that block's coercion has since changed the type of a column
    /// the subquery reads, its outer references are typed again and its
    /// operators coerced again over them.
    fn analyze_subquery(&self, subquery: Arc<LogicalPlan>) -> Result<LogicalPlan> {
        let as_written = self.as_written;
        let subquery = coerced_over_current_outer_types(
            Arc::unwrap_or_clone(subquery),
            self.schema,
            as_written,
        )?;
        analyze_internal(self.schema, subquery, as_written).map(|analyzed| analyzed.data)
    }

    /// Coerce the [`LogicalPlan`].
    ///
    /// Refer to [`TypeCoercionRewriter::coerce_join`] and [`TypeCoercionRewriter::coerce_union`]
    /// for type-coercion approach.
    pub fn coerce_plan(&mut self, plan: LogicalPlan) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Join(join) => self.coerce_join(join),
            LogicalPlan::Union(union) if self.as_written.queries => {
                Self::coerce_union_output(union)
            }
            LogicalPlan::Union(union) => Self::coerce_union(union),
            LogicalPlan::Limit(limit) => Self::coerce_limit(limit),
            _ => Ok(plan),
        }
    }

    /// Coerce join equality expressions and join filter
    ///
    /// Joins must be treated specially as their equality expressions are stored
    /// as a parallel list of left and right expressions, rather than a single
    /// equality expression
    ///
    /// For example, on_exprs like `t1.a = t2.b AND t1.x = t2.y` will be stored
    /// as a list of `(t1.a, t2.b), (t1.x, t2.y)`
    pub fn coerce_join(&mut self, mut join: Join) -> Result<LogicalPlan> {
        join.on = join
            .on
            .into_iter()
            .map(|(lhs, rhs)| {
                // coerce the arguments as though they were a single binary equality
                // expression
                let left_schema = join.left.schema();
                let right_schema = join.right.schema();
                let (lhs, rhs) = self.coerce_binary_op(
                    lhs,
                    left_schema,
                    Operator::Eq,
                    rhs,
                    right_schema,
                )?;
                Ok((lhs, rhs))
            })
            .collect::<Result<Vec<_>>>()?;

        // Join filter must be boolean
        join.filter = join
            .filter
            .map(|expr| self.coerce_join_filter(expr))
            .transpose()?;

        Ok(LogicalPlan::Join(join))
    }

    /// Coerce the union’s inputs to a common schema compatible with all inputs.
    /// This occurs after wildcard expansion and the coercion of the input expressions.
    pub fn coerce_union(union_plan: Union) -> Result<LogicalPlan> {
        let union_schema = Arc::new(coerce_union_schema_with_schema(
            &union_plan.inputs,
            &union_plan.schema,
        )?);
        let new_inputs = union_plan
            .inputs
            .into_iter()
            .map(|p| {
                let plan =
                    coerce_plan_expr_for_schema(Arc::unwrap_or_clone(p), &union_schema)?;
                match plan {
                    LogicalPlan::Projection(Projection { expr, input, .. }) => {
                        Ok(Arc::new(project_with_column_index(
                            expr,
                            input,
                            Arc::clone(&union_schema),
                        )?))
                    }
                    other_plan => Ok(Arc::new(other_plan)),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(LogicalPlan::Union(Union {
            inputs: new_inputs,
            schema: union_schema,
        }))
    }

    /// The union's output coerced to a schema compatible with all inputs, the
    /// inputs left as their queries wrote them.
    fn coerce_union_output(union_plan: Union) -> Result<LogicalPlan> {
        let union_schema = Arc::new(coerce_union_schema_with_schema(
            &union_plan.inputs,
            &union_plan.schema,
        )?);
        Ok(LogicalPlan::Union(Union {
            inputs: union_plan.inputs,
            schema: union_schema,
        }))
    }

    /// Coerce the fetch and skip expression to Int64 type.
    fn coerce_limit(limit: Limit) -> Result<LogicalPlan> {
        fn coerce_limit_expr(
            expr: Expr,
            schema: &DFSchema,
            expr_name: &str,
        ) -> Result<Expr> {
            let dt = expr.get_type(schema)?;
            if dt.is_integer() || dt.is_null() {
                expr.cast_to(&DataType::Int64, schema)
            } else {
                refusal_err!("42804", "Expected {expr_name} to be an integer or null, but got {dt}")
            }
        }

        let empty_schema = DFSchema::empty();
        let new_fetch = limit
            .fetch
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "LIMIT"))
            .transpose()?;
        let new_skip = limit
            .skip
            .map(|expr| coerce_limit_expr(*expr, &empty_schema, "OFFSET"))
            .transpose()?;
        Ok(LogicalPlan::Limit(Limit {
            input: limit.input,
            fetch: new_fetch.map(Box::new),
            skip: new_skip.map(Box::new),
            with_ties: limit.with_ties,
            approximate: limit.approximate,
        }))
    }

    fn coerce_join_filter(&self, expr: Expr) -> Result<Expr> {
        let expr_type = expr.get_type(self.schema)?;
        match expr_type {
            DataType::Boolean => Ok(expr),
            DataType::Null => expr.cast_to(&DataType::Boolean, self.schema),
            other => refusal_err!("42804", "Join condition must be boolean type, but got {other:?}"),
        }
    }

    fn coerce_binary_op(
        &self,
        left: Expr,
        left_schema: &DFSchema,
        op: Operator,
        right: Expr,
        right_schema: &DFSchema,
    ) -> Result<(Expr, Expr)> {
        let (left_type, right_type) = BinaryTypeCoercer::new(
            &left.get_type(left_schema)?,
            &op,
            &right.get_type(right_schema)?,
        )
        .get_input_types()?;

        Ok((
            left.cast_to(&left_type, left_schema)?,
            right.cast_to(&right_type, right_schema)?,
        ))
    }
}

impl TypeCoercionRewriter<'_> {
    /// Coerce `expr` and every expression it holds.
    pub fn coerce_expr(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        let schema = self.schema;
        transform_up_by_type(expr, schema, &mut |node| self.coerce_node(node))
    }

    /// `operand` and the sub-select whose one column `construct` compares it
    /// with, both of their common type, the sub-select coerced itself. A plan
    /// that keeps its queries as written keeps the types of both.
    fn coerce_subquery_comparison(
        &self,
        operand: Box<Expr>,
        subquery: Subquery,
        construct: &str,
    ) -> Result<(Box<Expr>, Subquery)> {
        let subquery = Subquery {
            subquery: Arc::new(self.analyze_subquery(subquery.subquery)?),
            outer_ref_columns: subquery.outer_ref_columns,
            spans: subquery.spans,
        };
        if self.as_written.queries {
            return Ok((operand, subquery));
        }
        let operand_type = operand.get_type(self.schema)?;
        let column_type = subquery.subquery.schema().field(0).data_type();
        let common_type =
            comparison_coercion(&operand_type, column_type).ok_or_else(|| {
                refusal_datafusion_err!(
                    "42883",
                    "expr type {operand_type} can't cast to {column_type} in {construct}"
                )
            })?;
        Ok((
            Box::new(operand.cast_to(&common_type, self.schema)?),
            cast_subquery(subquery, &common_type)?,
        ))
    }

    /// Coerce the operands of `expr`, which are coerced themselves.
    fn coerce_node(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        match expr {
            Expr::Unnest(_) => not_impl_err!(
                "Unnest should be rewritten to LogicalPlan::Unnest before type coercion"
            ),
            Expr::ScalarSubquery(Subquery {
                subquery,
                outer_ref_columns,
                spans,
            }) => {
                let new_plan = self.analyze_subquery(subquery)?;
                Ok(Transformed::yes(Expr::ScalarSubquery(Subquery {
                    subquery: Arc::new(new_plan),
                    outer_ref_columns,
                    spans,
                })))
            }
            Expr::Exists(Exists { subquery, negated }) => {
                let new_plan = self.analyze_subquery(subquery.subquery)?;
                Ok(Transformed::yes(Expr::Exists(Exists {
                    subquery: Subquery {
                        subquery: Arc::new(new_plan),
                        outer_ref_columns: subquery.outer_ref_columns,
                        spans: subquery.spans,
                    },
                    negated,
                })))
            }
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) => {
                let (expr, subquery) =
                    self.coerce_subquery_comparison(expr, subquery, "InSubquery")?;
                Ok(Transformed::yes(Expr::InSubquery(InSubquery::new(
                    expr, subquery, negated,
                ))))
            }
            Expr::Not(expr) => Ok(Transformed::yes(not(get_casted_expr_for_bool_op(
                *expr,
                self.schema,
            )?))),
            Expr::IsTrue(expr) => Ok(Transformed::yes(is_true(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::IsNotTrue(expr) => Ok(Transformed::yes(is_not_true(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::IsFalse(expr) => Ok(Transformed::yes(is_false(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::IsNotFalse(expr) => Ok(Transformed::yes(is_not_false(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::IsUnknown(expr) => Ok(Transformed::yes(is_unknown(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::IsNotUnknown(expr) => Ok(Transformed::yes(is_not_unknown(
                get_casted_expr_for_bool_op(*expr, self.schema)?,
            ))),
            Expr::Like(Like {
                negated,
                expr,
                pattern,
                escape_char,
                case_insensitive,
            }) => {
                let left_type = expr.get_type(self.schema)?;
                let right_type = pattern.get_type(self.schema)?;
                let coerced_type = like_coercion(&left_type,  &right_type).ok_or_else(|| {
                    let op_name = if case_insensitive {
                        "ILIKE"
                    } else {
                        "LIKE"
                    };
                    refusal_datafusion_err!("42883",
                        "There isn't a common type to coerce {left_type} and {right_type} in {op_name} expression"
                    )
                })?;
                let expr = match left_type {
                    DataType::Dictionary(_, inner) if *inner == DataType::Utf8 => expr,
                    _ => Box::new(expr.cast_to(&coerced_type, self.schema)?),
                };
                let pattern = Box::new(pattern.cast_to(&coerced_type, self.schema)?);
                Ok(Transformed::yes(Expr::Like(Like::new(
                    negated,
                    expr,
                    pattern,
                    escape_char,
                    case_insensitive,
                ))))
            }
            Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                let (left, right) =
                    self.coerce_binary_op(*left, self.schema, op, *right, self.schema)?;
                Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(left),
                    op,
                    Box::new(right),
                ))))
            }
            Expr::Between(Between {
                expr,
                negated,
                low,
                high,
            }) => {
                let expr_type = expr.get_type(self.schema)?;
                let low_type = low.get_type(self.schema)?;
                let low_coerced_type = comparison_coercion(&expr_type, &low_type)
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Failed to coerce types {expr_type} and {low_type} in BETWEEN expression"
                        )
                    })?;
                let high_type = high.get_type(self.schema)?;
                let high_coerced_type = comparison_coercion(&expr_type, &high_type)
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Failed to coerce types {expr_type} and {high_type} in BETWEEN expression"
                        )
                    })?;
                let coercion_type =
                    comparison_coercion(&low_coerced_type, &high_coerced_type)
                        .ok_or_else(|| {
                            internal_datafusion_err!(
                                "Failed to coerce types {expr_type} and {high_type} in BETWEEN expression"
                            )
                        })?;
                Ok(Transformed::yes(Expr::Between(Between::new(
                    Box::new(expr.cast_to(&coercion_type, self.schema)?),
                    negated,
                    Box::new(low.cast_to(&coercion_type, self.schema)?),
                    Box::new(high.cast_to(&coercion_type, self.schema)?),
                ))))
            }
            Expr::InList(InList {
                expr,
                list,
                negated,
            }) => {
                let expr_data_type = expr.get_type(self.schema)?;
                let list_data_types = list
                    .iter()
                    .map(|list_expr| list_expr.get_type(self.schema))
                    .collect::<Result<Vec<_>>>()?;
                let result_type =
                    get_coerce_type_for_list(&expr_data_type, &list_data_types);
                match result_type {
                    None => refusal_err!("42804",
                        "Can not find compatible types to compare {expr_data_type} with [{}]",
                        list_data_types.iter().join(", ")
                    ),
                    Some(coerced_type) => {
                        // find the coerced type
                        let cast_expr = expr.cast_to(&coerced_type, self.schema)?;
                        let cast_list_expr = list
                            .into_iter()
                            .map(|list_expr| {
                                list_expr.cast_to(&coerced_type, self.schema)
                            })
                            .collect::<Result<Vec<_>>>()?;
                        Ok(Transformed::yes(Expr::InList(InList::new(
                            Box::new(cast_expr),
                            cast_list_expr,
                            negated,
                        ))))
                    }
                }
            }
            Expr::Case(case) => {
                let case = if self.as_written.case_operands && case.expr.is_some() {
                    coerce_case_results(case, self.schema)?
                } else {
                    coerce_case_expression(case, self.schema)?
                };
                Ok(Transformed::yes(Expr::Case(case)))
            }
            Expr::ScalarFunction(ScalarFunction { func, args }) => {
                let new_expr = coerce_arguments_for_signature_with_scalar_udf(
                    args,
                    self.schema,
                    &func,
                )?;
                Ok(Transformed::yes(Expr::ScalarFunction(
                    ScalarFunction::new_udf(func, new_expr),
                )))
            }
            Expr::AggregateFunction(expr::AggregateFunction {
                func,
                params:
                    AggregateFunctionParams {
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    },
            }) => {
                let new_expr = coerce_arguments_for_signature_with_aggregate_udf(
                    args,
                    self.schema,
                    &func,
                )?;
                Ok(Transformed::yes(Expr::AggregateFunction(
                    expr::AggregateFunction::new_udf(
                        func,
                        new_expr,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    ),
                )))
            }
            Expr::WindowFunction(window_fun) => {
                let WindowFunction {
                    fun,
                    params:
                        expr::WindowFunctionParams {
                            args,
                            partition_by,
                            order_by,
                            window_frame,
                            filter,
                            null_treatment,
                            distinct,
                            window_reference,
                        },
                } = *window_fun;
                let window_frame =
                    coerce_window_frame(window_frame, self.schema, &order_by)?;

                let args = match &fun {
                    expr::WindowFunctionDefinition::AggregateUDF(udf) => {
                        coerce_arguments_for_signature_with_aggregate_udf(
                            args,
                            self.schema,
                            udf,
                        )?
                    }
                    expr::WindowFunctionDefinition::WindowUDF(udf) => {
                        coerce_arguments_for_signature_with_window_udf(
                            args,
                            self.schema,
                            udf,
                        )?
                    }
                };

                let new_expr = Expr::from(WindowFunction {
                    fun,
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
                });
                Ok(Transformed::yes(new_expr))
            }
            Expr::AnyExpr(AnyExpr { expr, op, source }) => match source {
                QuantifiedSource::Subquery(subquery) => {
                    let (expr, subquery) =
                        self.coerce_subquery_comparison(expr, subquery, "AnyExpr")?;
                    Ok(Transformed::yes(Expr::AnyExpr(AnyExpr::new(
                        expr,
                        op,
                        QuantifiedSource::Subquery(subquery),
                    ))))
                }
                // An array source, and each comparison of a list (already
                // typed over the operand's slot), is coerced where the
                // traversal reaches it.
                QuantifiedSource::Array(_) | QuantifiedSource::Comparisons(_) => {
                    Ok(Transformed::no(Expr::AnyExpr(AnyExpr { expr, op, source })))
                }
            },
            Expr::AllExpr(AllExpr { expr, op, source }) => match source {
                QuantifiedSource::Subquery(subquery) => {
                    let (expr, subquery) =
                        self.coerce_subquery_comparison(expr, subquery, "AllExpr")?;
                    Ok(Transformed::yes(Expr::AllExpr(AllExpr::new(
                        expr,
                        op,
                        QuantifiedSource::Subquery(subquery),
                    ))))
                }
                // An array source, and each comparison of a list (already
                // typed over the operand's slot), is coerced where the
                // traversal reaches it.
                QuantifiedSource::Array(_) | QuantifiedSource::Comparisons(_) => {
                    Ok(Transformed::no(Expr::AllExpr(AllExpr { expr, op, source })))
                }
            },
            // TODO: remove the next line after `Expr::Wildcard` is removed
            #[expect(deprecated)]
            Expr::Alias(_)
            | Expr::Column(_)
            | Expr::ScalarVariable(_, _)
            | Expr::Literal(_, _)
            | Expr::SimilarTo(_)
            | Expr::IsNotNull(_)
            | Expr::IsNull(_)
            | Expr::Negative(_)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::Wildcard { .. }
            | Expr::GroupingSet(_)
            | Expr::Placeholder(_)
            | Expr::QuantifiedOperand(_)
            | Expr::OuterReferenceColumn(_, _) => Ok(Transformed::no(expr)),
        }
    }
}

/// Transform a schema to use non-view types for Utf8View and BinaryView
fn transform_schema_to_nonview(dfschema: &DFSchemaRef) -> Option<Result<DFSchema>> {
    let metadata = dfschema.as_arrow().metadata.clone();
    let mut transformed = false;

    let (qualifiers, transformed_fields): (Vec<Option<TableReference>>, Vec<Arc<Field>>) =
        dfschema
            .iter()
            .map(|(qualifier, field)| match field.data_type() {
                DataType::Utf8View => {
                    transformed = true;
                    (
                        qualifier.cloned() as Option<TableReference>,
                        Arc::new(Field::new(
                            field.name(),
                            DataType::LargeUtf8,
                            field.is_nullable(),
                        )),
                    )
                }
                DataType::BinaryView => {
                    transformed = true;
                    (
                        qualifier.cloned() as Option<TableReference>,
                        Arc::new(Field::new(
                            field.name(),
                            DataType::LargeBinary,
                            field.is_nullable(),
                        )),
                    )
                }
                _ => (
                    qualifier.cloned() as Option<TableReference>,
                    Arc::clone(field),
                ),
            })
            .unzip();

    if !transformed {
        return None;
    }

    let schema = Schema::new_with_metadata(transformed_fields, metadata);
    Some(DFSchema::from_field_specific_qualified_schema(
        qualifiers,
        &Arc::new(schema),
    ))
}

/// Casts the given frame offset `value` to `target_type`: text through the
/// target type's input, a typed number by a cast.
fn coerce_scalar(target_type: &DataType, value: &ScalarValue) -> Result<ScalarValue> {
    match value {
        ScalarValue::Utf8(Some(val)) => {
            ScalarValue::try_from_string(val.clone(), target_type)
        }
        s if s.is_null() => ScalarValue::try_from(target_type),
        s if s.data_type() == *target_type => Ok(s.clone()),
        s => s.cast_to(target_type),
    }
}

/// This function coerces `value` to `target_type` in a range-aware fashion.
/// If the coercion is successful, we return an `Ok` value with the result.
/// If the coercion fails because `target_type` is not wide enough (i.e. we
/// can not coerce to `target_type`, but we can to a wider type in the same
/// family), we return a `Null` value of this type to signal this situation.
/// Downstream code uses this signal to treat these values as *unbounded*.
fn coerce_scalar_range_aware(
    target_type: &DataType,
    value: &ScalarValue,
) -> Result<ScalarValue> {
    coerce_scalar(target_type, value).or_else(|err| {
        // If type coercion fails, check if the largest type in family works:
        if let Some(largest_type) = get_widest_type_in_family(target_type) {
            coerce_scalar(largest_type, value).map_or_else(
                |_| refusal_err!("42804", "Cannot cast {value:?} to {target_type}"),
                |_| ScalarValue::try_from(target_type),
            )
        } else {
            Err(err)
        }
    })
}

/// This function returns the widest type in the family of `given_type`.
/// If the given type is already the widest type, it returns `None`.
/// For example, if `given_type` is `Int8`, it returns `Int64`.
fn get_widest_type_in_family(given_type: &DataType) -> Option<&DataType> {
    match given_type {
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 => Some(&DataType::UInt64),
        DataType::Int8 | DataType::Int16 | DataType::Int32 => Some(&DataType::Int64),
        DataType::Float16 | DataType::Float32 => Some(&DataType::Float64),
        _ => None,
    }
}

/// Coerces the given (window frame) `bound` to `target_type`.
fn coerce_frame_bound(
    target_type: &DataType,
    bound: WindowFrameBound,
) -> Result<WindowFrameBound> {
    match bound {
        WindowFrameBound::Preceding(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Preceding)
        }
        WindowFrameBound::Following(v) => {
            coerce_scalar_range_aware(target_type, &v).map(WindowFrameBound::Following)
        }
        // Coerced by `coerce_computed_offset`.
        bound @ (WindowFrameBound::CurrentRow
        | WindowFrameBound::PrecedingExpr(_)
        | WindowFrameBound::FollowingExpr(_)) => Ok(bound),
    }
}

/// The type a RANGE frame's value offsets coerce to over an ORDER BY key of
/// `col_type`, or `None` for a key whose offsets stay as the query wrote
/// them. An exact-numeric, date, time, timestamp or interval key measures
/// its frame by an offset of another type (an unconstrained numeric, an
/// interval) whose value the written literal defines under the input rules
/// of the engine evaluating the frame. No Arrow type here holds that offset
/// exactly: a declared-scale decimal key would round a finer offset to its
/// own scale, and Arrow's interval parser reads only some of the interval
/// spellings the literal may use. A struct carrier (an engine's nominal
/// type, such as an OraDB DATE) leaves its offsets to the engine evaluating
/// the frame.
fn extract_window_frame_target_type(col_type: &DataType) -> Result<Option<DataType>> {
    if col_type.is_integer()
        || col_type.is_floating()
        || is_utf8_or_utf8view_or_large_utf8(col_type)
        || matches!(col_type, DataType::List(_))
        || matches!(col_type, DataType::LargeList(_))
        || matches!(col_type, DataType::FixedSizeList(_, _))
        || matches!(col_type, DataType::Null)
        || matches!(col_type, DataType::Boolean)
    {
        Ok(Some(col_type.clone()))
    } else if is_datetime(col_type)
        || matches!(
            col_type,
            DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::LargeBinary
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Interval(_)
                | DataType::Struct(_)
        )
    {
        Ok(None)
    } else if let DataType::Dictionary(_, value_type) = col_type {
        extract_window_frame_target_type(value_type)
    } else {
        internal_err!("Cannot run range queries on datatype: {col_type}")
    }
}

/// Whether an ORDER BY key of `key_type` measures a RANGE frame by an offset
/// of `offset_type`: an integer key by an integer, a floating-point key by
/// any number, and either by a string, which reads as the key's own type.
/// An integer key cannot take a fractional offset, which a cast to the key
/// would truncate. Offsets over other keys are the evaluating engine's to
/// judge.
fn range_offset_type_is_supported(key_type: &DataType, offset_type: &DataType) -> bool {
    let string = is_utf8_or_utf8view_or_large_utf8(offset_type);
    if key_type.is_integer() {
        offset_type.is_integer() || string
    } else if key_type.is_floating() {
        offset_type.is_numeric() || string
    } else {
        true
    }
}

/// The type name PostgreSQL's coercion error gives a frame offset of type
/// `data_type`.
fn frame_offset_type_name(data_type: &DataType) -> String {
    match data_type {
        t if is_utf8_or_utf8view_or_large_utf8(t) => "text".to_string(),
        DataType::Boolean => "boolean".to_string(),
        DataType::Binary | DataType::BinaryView => "bytea".to_string(),
        DataType::Date32 | DataType::Date64 => "date".to_string(),
        DataType::Interval(_) => "interval".to_string(),
        DataType::Timestamp(_, None) => "timestamp without time zone".to_string(),
        DataType::Timestamp(_, Some(_)) => "timestamp with time zone".to_string(),
        other => other.to_string(),
    }
}

/// Casts a frame offset computed when the query runs to the type its frame
/// measures by ([`WindowFrameUnits::computed_offset_type`]), where the cast
/// loses nothing. A ROWS or GROUPS offset that is an integer is cast to
/// `bigint`; a fractional number keeps its type and so does text, for the
/// engine evaluating the frame to read the count in its dialect's terms
/// (PostgreSQL rounds a fraction as its cast to `bigint` does; Oracle
/// truncates it and reads text as a number; the SQL planner refuses a text
/// offset under PostgreSQL's rules). Any other type is SQLSTATE 42804. A
/// RANGE offset over an integer or exact-numeric key keeps any exact number,
/// which the engine reads in the key's arithmetic; over a floating-point key
/// any number is cast to `float8`; over a datetime or interval key an
/// interval is cast to the canonical interval type and a number is kept
/// (Oracle measures a date by a number of days; PostgreSQL's engine refuses
/// it). An offset of unknown type is cast to the offset type. Over a struct
/// carrier key (an engine's nominal type, such as an OraDB DATE) the offset
/// stays as written, for the engine evaluating the frame to measure.
fn coerce_computed_offset(
    units: WindowFrameUnits,
    key_type: Option<&DataType>,
    bound: WindowFrameBound,
    schema: &DFSchema,
) -> Result<WindowFrameBound> {
    let (offset, preceding) = match bound {
        WindowFrameBound::PrecedingExpr(offset) => (*offset, true),
        WindowFrameBound::FollowingExpr(offset) => (*offset, false),
        bound => return Ok(bound),
    };
    let Some(target) = units.computed_offset_type(key_type) else {
        if let Some(DataType::Struct(_)) = key_type {
            return Ok(if preceding {
                WindowFrameBound::PrecedingExpr(Box::new(offset))
            } else {
                WindowFrameBound::FollowingExpr(Box::new(offset))
            });
        }
        return not_impl_err!(
            "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {}",
            key_type.map_or_else(|| "<unknown>".to_string(), ToString::to_string)
        );
    };
    let offset_type = offset.get_type(schema)?;
    let exact = |t: &DataType| {
        t.is_integer()
            || matches!(
                t,
                DataType::Decimal32(_, _)
                    | DataType::Decimal64(_, _)
                    | DataType::Decimal128(_, _)
                    | DataType::Decimal256(_, _)
                    | DataType::LargeBinary
            )
    };
    let coerced = if offset_type == target {
        offset
    } else if offset_type == DataType::Null {
        offset.cast_to(&target, schema)?
    } else {
        match units {
            WindowFrameUnits::Rows | WindowFrameUnits::Groups => {
                if offset_type.is_integer() {
                    offset.cast_to(&target, schema)?
                } else if exact(&offset_type)
                    || offset_type.is_floating()
                    || is_utf8_or_utf8view_or_large_utf8(&offset_type)
                {
                    offset
                } else {
                    return Err(sqlstate_datafusion_err(
                        "42804",
                        format!(
                            "argument of {units} must be type bigint, not type {}",
                            frame_offset_type_name(&offset_type)
                        ),
                    ));
                }
            }
            WindowFrameUnits::Range => match &target {
                t if t.is_integer() && offset_type.is_integer() => offset,
                t if exact(t) && !t.is_integer() && exact(&offset_type) => offset,
                DataType::Float64
                    if exact(&offset_type) || offset_type.is_floating() =>
                {
                    offset.cast_to(&target, schema)?
                }
                DataType::Interval(_) if matches!(offset_type, DataType::Interval(_)) => {
                    offset.cast_to(&target, schema)?
                }
                DataType::Interval(_)
                    if exact(&offset_type) || offset_type.is_floating() =>
                {
                    offset
                }
                _ => {
                    return not_impl_err!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {} and offset type {offset_type}",
                        key_type.map_or_else(|| "<unknown>".to_string(), ToString::to_string)
                    );
                }
            },
        }
    };
    Ok(if preceding {
        WindowFrameBound::PrecedingExpr(Box::new(coerced))
    } else {
        WindowFrameBound::FollowingExpr(Box::new(coerced))
    })
}

// Coerces the given `window_frame` to use appropriate natural types.
// For example, ROWS and GROUPS frames use `UInt64` during calculations.
fn coerce_window_frame(
    window_frame: WindowFrame,
    schema: &DFSchema,
    expressions: &[Sort],
) -> Result<WindowFrame> {
    let mut window_frame = window_frame;
    if window_frame.start_bound.computed_offset().is_some()
        || window_frame.end_bound.computed_offset().is_some()
    {
        let key_type = match window_frame.units {
            WindowFrameUnits::Range => match expressions {
                [key] => Some(key.expr.get_type(schema)?),
                _ => {
                    return refusal_err!("42P20",
                        "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
                    );
                }
            },
            WindowFrameUnits::Rows | WindowFrameUnits::Groups => None,
        };
        window_frame.start_bound = coerce_computed_offset(
            window_frame.units,
            key_type.as_ref(),
            window_frame.start_bound,
            schema,
        )?;
        window_frame.end_bound = coerce_computed_offset(
            window_frame.units,
            key_type.as_ref(),
            window_frame.end_bound,
            schema,
        )?;
    }
    let target_type = match window_frame.units {
        WindowFrameUnits::Range => {
            let is_offset = |bound: &WindowFrameBound| {
                matches!(
                    bound,
                    WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v)
                        if !v.is_null()
                )
            };
            if (is_offset(&window_frame.start_bound)
                || is_offset(&window_frame.end_bound))
                && expressions.len() != 1
            {
                return refusal_err!("42P20",
                    "RANGE with offset PRECEDING/FOLLOWING requires exactly one ORDER BY column"
                );
            }
            let current_types = expressions
                .first()
                .map(|s| s.expr.get_type(schema))
                .transpose()?;
            let Some(col_type) = current_types else {
                return internal_err!("ORDER BY column cannot be empty");
            };
            for bound in [&window_frame.start_bound, &window_frame.end_bound] {
                if let WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v) =
                    bound
                    && !v.is_null()
                    && !range_offset_type_is_supported(&col_type, &v.data_type())
                {
                    return not_impl_err!(
                        "RANGE with offset PRECEDING/FOLLOWING is not supported for column type {col_type} and offset type {}",
                        v.data_type()
                    );
                }
            }
            // Only a value offset of another type needs a target type: an
            // unbounded or CURRENT ROW bound is valid over any orderable key,
            // and an offset already of the key's type is coerced.
            let needs_coercion = |bound: &WindowFrameBound| {
                matches!(
                    bound,
                    WindowFrameBound::Preceding(v) | WindowFrameBound::Following(v)
                        if !v.is_null() && v.data_type() != col_type
                )
            };
            if !needs_coercion(&window_frame.start_bound)
                && !needs_coercion(&window_frame.end_bound)
            {
                return Ok(window_frame);
            }
            match extract_window_frame_target_type(&col_type)? {
                Some(target_type) => target_type,
                None => return Ok(window_frame),
            }
        }
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => DataType::UInt64,
    };
    window_frame.start_bound =
        coerce_frame_bound(&target_type, window_frame.start_bound)?;
    window_frame.end_bound = coerce_frame_bound(&target_type, window_frame.end_bound)?;
    Ok(window_frame)
}

// Support the `IsTrue` `IsNotTrue` `IsFalse` `IsNotFalse` type coercion.
// The above op will be rewrite to the binary op when creating the physical op.
fn get_casted_expr_for_bool_op(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    let left_type = expr.get_type(schema)?;
    BinaryTypeCoercer::new(&left_type, &Operator::IsDistinctFrom, &DataType::Boolean)
        .get_input_types()?;
    expr.cast_to(&DataType::Boolean, schema)
}

/// Returns `expressions` coerced to types compatible with
/// `signature`, if possible.
///
/// See the module level documentation for more detail on coercion.
fn coerce_arguments_for_signature_with_scalar_udf(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &ScalarUDF,
) -> Result<Vec<Expr>> {
    if expressions.is_empty() {
        return Ok(expressions);
    }

    let current_types = expressions
        .iter()
        .map(|e| e.get_type(schema))
        .collect::<Result<Vec<_>>>()?;

    let new_types = data_types_with_scalar_udf(&current_types, func)?;

    expressions
        .into_iter()
        .enumerate()
        .map(|(i, expr)| expr.cast_to(&new_types[i], schema))
        .collect()
}

/// Returns `expressions` coerced to types compatible with
/// `signature`, if possible.
///
/// See the module level documentation for more detail on coercion.
fn coerce_arguments_for_signature_with_aggregate_udf(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &AggregateUDF,
) -> Result<Vec<Expr>> {
    if expressions.is_empty() {
        return Ok(expressions);
    }

    let current_fields = expressions
        .iter()
        .map(|e| e.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;

    let new_types = fields_with_aggregate_udf(&current_fields, func)?
        .into_iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();

    expressions
        .into_iter()
        .enumerate()
        .map(|(i, expr)| expr.cast_to(&new_types[i], schema))
        .collect()
}

/// Returns window-UDF arguments coerced to the fields selected by the UDF's
/// signature. Window UDFs participate in the same analyzer pass as aggregate
/// window functions; otherwise a user-defined signature affects only schema
/// inference while the executable expression retains its original types.
fn coerce_arguments_for_signature_with_window_udf(
    expressions: Vec<Expr>,
    schema: &DFSchema,
    func: &WindowUDF,
) -> Result<Vec<Expr>> {
    if expressions.is_empty() {
        return Ok(expressions);
    }

    let current_fields = expressions
        .iter()
        .map(|e| e.to_field(schema).map(|(_, f)| f))
        .collect::<Result<Vec<_>>>()?;

    let new_types = fields_with_window_udf(&current_fields, func)?
        .into_iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();

    expressions
        .into_iter()
        .zip(new_types)
        .map(|(expr, data_type)| expr.cast_to(&data_type, schema))
        .collect()
}

/// `case` with each result that is the empty array an `ARRAY(subquery)`
/// constructor projects ([`expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY`])
/// re-made as an empty array of the first other result's list type and
/// identity, which analysis may have changed since the constructor typed it.
fn retype_constructed_empty_arrays(mut case: Case, schema: &DFSchema) -> Result<Case> {
    fn constructed_empty(result: &Expr) -> bool {
        matches!(
            result,
            Expr::Literal(ScalarValue::List(_), Some(metadata))
                if metadata
                    .inner()
                    .contains_key(expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY)
        )
    }
    let Some(peer) = case
        .when_then_expr
        .iter()
        .map(|(_, then)| then.as_ref())
        .chain(case.else_expr.as_deref())
        .find(|result| !constructed_empty(result))
    else {
        return Ok(case);
    };
    let (_, peer) = peer.to_field(schema)?;
    let DataType::List(item) = peer.data_type() else {
        return Ok(case);
    };
    let mut identity = peer.metadata().clone();
    identity.insert(
        expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY.to_string(),
        "true".to_string(),
    );
    let remade = |result: Box<Expr>| {
        if !constructed_empty(&result) {
            return result;
        }
        Box::new(Expr::Literal(
            ScalarValue::List(Arc::new(ListArray::new(
                Arc::clone(item),
                OffsetBuffer::from_lengths([0]),
                new_empty_array(item.data_type()),
                None,
            ))),
            Some(FieldMetadata::from(identity.clone())),
        ))
    };
    case.when_then_expr = case
        .when_then_expr
        .into_iter()
        .map(|(when, then)| (when, remade(then)))
        .collect();
    case.else_expr = case.else_expr.map(remade);
    Ok(case)
}

/// The operands and the results of `case` in the types it evaluates them in.
/// Given expressions like:
///
/// ```text
/// CASE a1
///   WHEN a2 THEN b1
///   WHEN a3 THEN b2
///   ELSE b3
/// END
///
/// CASE
///   WHEN x1 THEN b1
///   WHEN x2 THEN b2
///   ELSE b3
/// END
/// ```
///
/// all aN (a1, a2, a3) convert to a common type in the first and all xN (x1,
/// x2) to boolean in the second ([`coerce_case_conditions`]), and all bN (b1,
/// b2, b3) to a common type in both ([`coerce_case_results`]).
fn coerce_case_expression(case: Case, schema: &DFSchema) -> Result<Case> {
    coerce_case_results(coerce_case_conditions(case, schema)?, schema)
}

/// `case` with its operand and the values it is compared with in their common
/// type, or, without an operand, with its conditions as booleans.
///
/// # Errors
///
/// When the operand and the values have no common type.
fn coerce_case_conditions(case: Case, schema: &DFSchema) -> Result<Case> {
    let Case {
        expr,
        when_then_expr,
        else_expr,
    } = case;
    let common = expr
        .as_ref()
        .map(|operand| {
            let operand_type = operand.get_type(schema)?;
            let when_types = when_then_expr
                .iter()
                .map(|(when, _then)| when.get_type(schema))
                .collect::<Result<Vec<_>>>()?;
            get_coerce_type_for_case_expression(&when_types, Some(&operand_type))
                .ok_or_else(|| {
                    refusal_datafusion_err!("42804",
                        "Failed to coerce case ({operand_type}) and when ({}) \
                         to common types in CASE WHEN expression",
                        when_types.iter().join(", ")
                    )
                })
        })
        .transpose()?;
    let expr = expr
        .zip(common.as_ref())
        .map(|(operand, common)| operand.cast_to(common, schema))
        .transpose()?
        .map(Box::new);
    let condition_type = common.as_ref().unwrap_or(&DataType::Boolean);
    let when_then_expr = when_then_expr
        .into_iter()
        .map(|(when, then)| {
            let when = when.cast_to(condition_type, schema).map_err(|e| {
                DataFusionError::Context(
                    format!(
                        "WHEN expressions in CASE couldn't be \
                         converted to common type ({condition_type})"
                    ),
                    Box::new(e),
                )
            })?;
            Ok((Box::new(when), then))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(Case::new(expr, when_then_expr, else_expr))
}

/// `case` with its results in their common type.
///
/// # Errors
///
/// When the results have no common type.
fn coerce_case_results(case: Case, schema: &DFSchema) -> Result<Case> {
    let case = retype_constructed_empty_arrays(case, schema)?;
    let then_types = case
        .when_then_expr
        .iter()
        .map(|(_when, then)| then.get_type(schema))
        .collect::<Result<Vec<_>>>()?;
    let else_type = case
        .else_expr
        .as_ref()
        .map(|expr| expr.get_type(schema))
        .transpose()?;
    let common = get_coerce_type_for_case_expression(&then_types, else_type.as_ref())
        .ok_or_else(|| {
            if let Some(else_type) = else_type {
                refusal_datafusion_err!("42804",
                    "Failed to coerce then ({}) and else ({else_type}) \
                     to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            } else {
                refusal_datafusion_err!("42804",
                    "Failed to coerce then ({}) and else (None) \
                     to common types in CASE WHEN expression",
                    then_types.iter().join(", ")
                )
            }
        })?;
    let Case {
        expr,
        when_then_expr,
        else_expr,
    } = case;
    let when_then_expr = when_then_expr
        .into_iter()
        .map(|(when, then)| Ok((when, Box::new(then.cast_to(&common, schema)?))))
        .collect::<Result<Vec<_>>>()?;
    let else_expr = else_expr
        .map(|expr| expr.cast_to(&common, schema))
        .transpose()?
        .map(Box::new);
    Ok(Case::new(expr, when_then_expr, else_expr))
}

/// Get a common schema that is compatible with all inputs of UNION.
///
/// This method presumes that the wildcard expansion is unneeded, or has already
/// been applied.
///
/// ## Schema and Field Handling in Union Coercion
///
/// **Processing order**: The function starts with the base schema (first input) and then
/// processes remaining inputs sequentially, with later inputs taking precedence in merging.
///
/// **Schema-level metadata**: only what every input's schema agrees on is kept.
///
/// **Field-level metadata**: only what every input's field agrees on is kept, as
/// `Union::try_new` keeps it (`intersect_metadata_for_union`), so a type
/// identity one branch states and another does not is no identity of the
/// result: PostgreSQL's `select_common_typmod` keeps a typmod only where every
/// input has it.
///
/// **Type coercion precedence**: The coerced type is determined by iteratively applying
/// `comparison_coercion()` between the accumulated type and each new input's type. The
/// result depends on type coercion rules, not input order.
///
/// **Nullability merging**: Nullability is accumulated using logical OR (`||`).
/// Once any input field is nullable, the result field becomes nullable permanently.
/// Later inputs can make a field nullable but cannot make it non-nullable.
///
/// **Field precedence**: Field names come from the first (base) schema.
///
/// **Example**:
/// ```sql
/// SELECT a, b FROM table1  -- a: Int32, metadata {"source": "t1"}, nullable=false
/// UNION
/// SELECT a, b FROM table2  -- a: Int64, metadata {"source": "t2"}, nullable=true
/// UNION
/// SELECT a, b FROM table3  -- a: Int32, metadata {"encoding": "utf8"}, nullable=false
/// -- Result:
/// -- a: Int64 (from type coercion), nullable=true (from table2),
/// -- metadata: {} (no key every input agrees on)
/// ```
///
/// **Precedence Summary**:
/// - **Datatypes**: Determined by `comparison_coercion()` rules, not input order
/// - **Nullability**: Later inputs can add nullability but cannot remove it (logical OR)
/// - **Metadata**: Only entries every input agrees on are kept
pub fn coerce_union_schema(inputs: &[Arc<LogicalPlan>]) -> Result<DFSchema> {
    coerce_union_schema_with_schema(&inputs[1..], inputs[0].schema())
}
fn coerce_union_schema_with_schema(
    inputs: &[Arc<LogicalPlan>],
    base_schema: &DFSchemaRef,
) -> Result<DFSchema> {
    let mut union_datatypes = base_schema
        .fields()
        .iter()
        .map(|f| f.data_type().clone())
        .collect::<Vec<_>>();
    let mut union_nullabilities = base_schema
        .fields()
        .iter()
        .map(|f| f.is_nullable())
        .collect::<Vec<_>>();
    let mut union_field_meta = base_schema
        .fields()
        .iter()
        .map(|f| f.metadata().clone())
        .collect::<Vec<_>>();

    let mut metadata = base_schema.metadata().clone();

    for (i, plan) in inputs.iter().enumerate() {
        let plan_schema = plan.schema();
        metadata.retain(|key, value| plan_schema.metadata().get(key) == Some(value));

        if plan_schema.fields().len() != base_schema.fields().len() {
            return refusal_err!("42601",
                "Union schemas have different number of fields: \
                query 1 has {} fields whereas query {} has {} fields",
                base_schema.fields().len(),
                i + 1,
                plan_schema.fields().len()
            );
        }

        // coerce data type and nullability for each field
        for (union_datatype, union_nullable, union_field_map, plan_field) in izip!(
            union_datatypes.iter_mut(),
            union_nullabilities.iter_mut(),
            union_field_meta.iter_mut(),
            plan_schema.fields().iter()
        ) {
            let coerced_type =
                comparison_coercion(union_datatype, plan_field.data_type()).ok_or_else(
                    || {
                        refusal_datafusion_err!("42804",
                            "Incompatible inputs for Union: Previous inputs were \
                            of type {}, but got incompatible type {} on column '{}'",
                            union_datatype,
                            plan_field.data_type(),
                            plan_field.name()
                        )
                    },
                )?;

            *union_datatype = coerced_type;
            *union_nullable = *union_nullable || plan_field.is_nullable();
            union_field_map.retain(|key, value| plan_field.metadata().get(key) == Some(value));
        }
    }
    let union_qualified_fields = izip!(
        base_schema.fields(),
        union_datatypes.into_iter(),
        union_nullabilities,
        union_field_meta.into_iter()
    )
    .map(|(field, datatype, nullable, metadata)| {
        let mut field = Field::new(field.name().clone(), datatype, nullable);
        field.set_metadata(metadata);
        (None, field.into())
    })
    .collect::<Vec<_>>();

    DFSchema::new_with_metadata(union_qualified_fields, metadata)
}

/// See `<https://github.com/apache/datafusion/pull/2108>`
fn project_with_column_index(
    expr: Vec<Expr>,
    input: Arc<LogicalPlan>,
    schema: DFSchemaRef,
) -> Result<LogicalPlan> {
    let alias_expr = expr
        .into_iter()
        .enumerate()
        .map(|(i, e)| match e {
            Expr::Alias(Alias { ref name, .. }) if name != schema.field(i).name() => {
                Ok(e.unalias().alias(schema.field(i).name()))
            }
            Expr::Column(Column {
                relation: _,
                ref name,
                spans: _,
            }) if name != schema.field(i).name() => Ok(e.alias(schema.field(i).name())),
            Expr::Alias { .. } | Expr::Column { .. } => Ok(e),
            #[expect(deprecated)]
            Expr::Wildcard { .. } => {
                plan_err!("Wildcard should be expanded before type coercion")
            }
            _ => Ok(e.alias(schema.field(i).name())),
        })
        .collect::<Result<Vec<_>>>()?;

    Projection::try_new_with_schema(alias_expr, input, schema)
        .map(LogicalPlan::Projection)
}

#[cfg(test)]
mod test {
    use std::any::Any;
    use std::sync::Arc;

    use arrow::array::{Array, ListArray, new_empty_array};
    use arrow::buffer::OffsetBuffer;
    use arrow::datatypes::DataType::Utf8;
    use arrow::datatypes::{DataType, Field, Schema, SchemaBuilder, TimeUnit};
    use datafusion_common::metadata::FieldMetadata;
    use insta::assert_snapshot;

    use crate::analyzer::type_coercion::{
        TypeCoercion, TypeCoercionRewriter, coerce_case_expression, coerce_window_frame,
    };
    use crate::analyzer::{Analyzer, AnalyzerRule};
    use crate::assert_analyzed_plan_with_config_eq_snapshot;
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::tree_node::{TransformedResult, TreeNode, TreeNodeRecursion};
    use datafusion_common::error::{ExpectedArgument, FunctionCallFailureKind};
    use datafusion_common::{
        Column, DFSchema, DFSchemaRef, DataFusionError, DataFusionSqlStateError, Result,
        ScalarValue, Spans,
    };
    use datafusion_expr::expr::{self, InSubquery, Like, ScalarFunction};
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::logical_plan::{
        ConflictAssignment, ConflictTarget, DmlStatement, DoUpdateAction, EmptyRelation,
        InsertOp, OnConflict, Projection, Sort, TargetSelectRights, WriteOp,
    };
    use datafusion_expr::test::function_stub::avg_udaf;
    use datafusion_expr::{
        AccumulatorFactoryFunction, AggregateUDF, BinaryExpr, Case, ColumnarValue, Expr,
        ExprSchemable, Filter, LogicalPlan, Operator, ScalarFunctionArgs, ScalarUDF,
        ScalarUDFImpl, Signature, SimpleAggregateUDF, Subquery, Union, Volatility,
        WindowFrame, WindowFrameBound, WindowFrameUnits, cast, col, create_udaf, is_true,
        lit,
    };
    use datafusion_functions_aggregate::average::AvgAccumulator;
    use datafusion_sql::TableReference;

    fn empty() -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::empty()),
        }))
    }

    fn empty_with_type(data_type: DataType) -> Arc<LogicalPlan> {
        Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::from_unqualified_fields(
                    vec![Field::new("a", data_type, true)].into(),
                    std::collections::HashMap::new(),
                )
                .unwrap(),
            ),
        }))
    }

    macro_rules! assert_analyzed_plan_eq {
        (
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let options = ConfigOptions::default();
            let rule = Arc::new(TypeCoercion::new());
            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
            }};
    }

    macro_rules! coerce_on_output_if_viewtype {
        (
            $is_viewtype: expr,
            $plan: expr,
            @ $expected: literal $(,)?
        ) => {{
            let mut options = ConfigOptions::default();
            // coerce on output
            if $is_viewtype {options.optimizer.expand_views_at_output = true;}
            let rule = Arc::new(TypeCoercion::new());

            assert_analyzed_plan_with_config_eq_snapshot!(
                options,
                rule,
                $plan,
                @ $expected,
            )
        }};
    }

    fn assert_type_coercion_error(
        plan: LogicalPlan,
        expected_substr: &str,
    ) -> Result<()> {
        let options = ConfigOptions::default();
        let analyzer = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())]);

        match analyzer.execute_and_check(plan, &options, |_, _| {}) {
            Ok(succeeded_plan) => {
                panic!(
                    "Expected a type coercion error, but analysis succeeded: \n{succeeded_plan:#?}"
                );
            }
            Err(e) => {
                let msg = e.to_string();
                assert!(
                    msg.contains(expected_substr),
                    "Error did not contain expected substring.\n  expected to find: `{expected_substr}`\n  actual error: `{msg}`"
                );
            }
        }

        Ok(())
    }

    #[test]
    fn simple_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn test_coerce_union() -> Result<()> {
        let left_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int32, false)]),
                )
                .unwrap(),
            ),
        }));
        let right_plan = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    TableReference::full("datafusion", "test", "foo"),
                    &Schema::new(vec![Field::new("a", DataType::Int64, false)]),
                )
                .unwrap(),
            ),
        }));
        let union = LogicalPlan::Union(Union::try_new_with_loose_types(vec![
            left_plan, right_plan,
        ])?);
        let analyzed_union = Analyzer::with_rules(vec![Arc::new(TypeCoercion::new())])
            .execute_and_check(union, &ConfigOptions::default(), |_, _| {})?;
        let top_level_plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(analyzed_union),
        )?);

        assert_analyzed_plan_eq!(
            top_level_plan,
            @r"
        Projection: a
          Union
            Projection: CAST(datafusion.test.foo.a AS Int64) AS a
              EmptyRelation: rows=0
            EmptyRelation: rows=0
        "
        )
    }

    /// Coerced for printing, a union's inputs keep the expressions and names
    /// their queries wrote while the union's output takes the common type.
    #[test]
    fn a_union_coerced_for_printing_keeps_its_inputs_as_written() -> Result<()> {
        let one_row = || {
            Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: true,
                schema: Arc::new(DFSchema::empty()),
            }))
        };
        let left = LogicalPlan::Projection(Projection::try_new(
            vec![lit(1_i32).alias("a")],
            one_row(),
        )?);
        let right =
            LogicalPlan::Projection(Projection::try_new(vec![lit(2_i64)], one_row())?);
        let union = LogicalPlan::Union(Union::try_new_with_loose_types(vec![
            Arc::new(left),
            Arc::new(right),
        ])?);
        let options = ConfigOptions::default();
        let executed = TypeCoercion::new().analyze(union.clone(), &options)?;
        assert_snapshot!(executed, @r"
        Union
          Projection: CAST(Int32(1) AS Int64) AS a
            EmptyRelation: rows=1
          Projection: Int64(2) AS a
            EmptyRelation: rows=1
        ");
        let printed =
            TypeCoercion::keeping_queries_as_written().analyze(union, &options)?;
        assert_snapshot!(printed, @r"
        Union
          Projection: Int32(1) AS a
            EmptyRelation: rows=1
          Projection: Int64(2)
            EmptyRelation: rows=1
        ");
        assert_eq!(printed.schema(), executed.schema());
        Ok(())
    }

    /// A RANGE offset over an integer or floating-point key coerces to the
    /// key's type. Over an exact-numeric, date, time, timestamp or interval
    /// key it stays as the query wrote it, for the engine to read at the
    /// precision the key's in-range arithmetic needs.
    #[test]
    fn range_offsets_coerce_to_the_key_or_stay_as_written() -> Result<()> {
        let key_types = [
            (DataType::Int32, ScalarValue::Int32(Some(2))),
            (DataType::Float64, ScalarValue::Float64(Some(2.0))),
            (DataType::Decimal128(10, 1), ScalarValue::from("2")),
            (DataType::LargeBinary, ScalarValue::from("2")),
            (DataType::Date32, ScalarValue::from("2")),
            (
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
                ScalarValue::from("2"),
            ),
            (
                DataType::Time64(TimeUnit::Microsecond),
                ScalarValue::from("2"),
            ),
            (
                DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
                ScalarValue::from("2"),
            ),
        ];
        for (key_type, coerced) in key_types {
            let schema = DFSchema::from_unqualified_fields(
                vec![Field::new("k", key_type.clone(), true)].into(),
                Default::default(),
            )?;
            let frame = WindowFrame::new_bounds(
                WindowFrameUnits::Range,
                WindowFrameBound::Preceding(ScalarValue::from("2")),
                WindowFrameBound::Following(ScalarValue::from("2")),
            );
            let order_by = [expr::Sort::new(col("k"), true, false)];
            let frame = coerce_window_frame(frame, &schema, &order_by)?;
            assert_eq!(
                frame.start_bound,
                WindowFrameBound::Preceding(coerced.clone()),
                "{key_type}"
            );
            assert_eq!(
                frame.end_bound,
                WindowFrameBound::Following(coerced),
                "{key_type}"
            );
        }
        let fractional = ScalarValue::Decimal128(Some(15), 2, 1);
        for (key_type, offset, supported) in [
            (DataType::Int32, fractional.clone(), false),
            (DataType::Int64, ScalarValue::Float64(Some(1.5)), false),
            (DataType::Float64, fractional.clone(), true),
            (DataType::Float64, ScalarValue::Int32(Some(1)), true),
        ] {
            let schema = DFSchema::from_unqualified_fields(
                vec![Field::new("k", key_type.clone(), true)].into(),
                Default::default(),
            )?;
            let frame = WindowFrame::new_bounds(
                WindowFrameUnits::Range,
                WindowFrameBound::Preceding(offset),
                WindowFrameBound::CurrentRow,
            );
            let order_by = [expr::Sort::new(col("k"), true, false)];
            assert_eq!(
                coerce_window_frame(frame, &schema, &order_by).is_ok(),
                supported,
                "{key_type}"
            );
        }
        Ok(())
    }

    /// An offset computed when the query runs is cast to the type its frame
    /// measures by, or refused: a ROWS offset of any number becomes a
    /// `bigint` and one of text is SQLSTATE 42804, as PostgreSQL's
    /// coercion of `ROWS $1 PRECEDING` with a text parameter reports.
    #[test]
    fn computed_offsets_coerce_to_the_frame_offset_type() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("k", DataType::Int32, true),
                Field::new("d", DataType::Date32, true),
            ]
            .into(),
            Default::default(),
        )?;
        let typed = |id: &str, data_type: DataType| {
            Expr::Placeholder(expr::Placeholder::new_with_field(
                id.to_string(),
                Some(Arc::new(Field::new("", data_type, true))),
            ))
        };
        let order_k = [expr::Sort::new(col("k"), true, false)];
        let rows = |offset: Expr| {
            WindowFrame::new_bounds(
                WindowFrameUnits::Rows,
                WindowFrameBound::PrecedingExpr(Box::new(offset)),
                WindowFrameBound::CurrentRow,
            )
        };

        let int = coerce_window_frame(
            rows(typed("$1", DataType::Int32)),
            &schema,
            &order_k,
        )?;
        assert_eq!(
            int.start_bound,
            WindowFrameBound::PrecedingExpr(Box::new(cast(
                typed("$1", DataType::Int32),
                DataType::Int64
            )))
        );
        let bigint = coerce_window_frame(
            rows(typed("$1", DataType::Int64)),
            &schema,
            &order_k,
        )?;
        assert_eq!(
            bigint.start_bound,
            WindowFrameBound::PrecedingExpr(Box::new(typed("$1", DataType::Int64)))
        );
        // A fraction and text are read by the engine in its dialect's terms.
        for kept in [DataType::Float64, DataType::Decimal128(5, 2), Utf8] {
            let frame =
                coerce_window_frame(rows(typed("$1", kept.clone())), &schema, &order_k)?;
            assert_eq!(
                frame.start_bound,
                WindowFrameBound::PrecedingExpr(Box::new(typed("$1", kept)))
            );
        }
        let sqlstate = match coerce_window_frame(
            rows(typed("$1", DataType::Boolean)),
            &schema,
            &order_k,
        ) {
            Err(DataFusionError::External(error)) => error
                .downcast_ref::<DataFusionSqlStateError>()
                .map(|error| (error.sqlstate.clone(), error.message.clone())),
            _ => None,
        };
        assert_eq!(
            sqlstate,
            Some((
                "42804".to_string(),
                "argument of ROWS must be type bigint, not type boolean".to_string()
            ))
        );

        // RANGE: an integer offset over an integer key stays as written; an
        // interval over a date key keeps the canonical interval type, and so
        // does a number (Oracle's days); text over a date key is refused.
        let range = |offset: Expr| {
            WindowFrame::new_bounds(
                WindowFrameUnits::Range,
                WindowFrameBound::CurrentRow,
                WindowFrameBound::FollowingExpr(Box::new(offset)),
            )
        };
        let frame = coerce_window_frame(
            range(typed("$1", DataType::Int64)),
            &schema,
            &order_k,
        )?;
        assert_eq!(
            frame.end_bound,
            WindowFrameBound::FollowingExpr(Box::new(typed("$1", DataType::Int64)))
        );
        let order_d = [expr::Sort::new(col("d"), true, false)];
        let interval =
            DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano);
        let frame = coerce_window_frame(
            range(typed("$1", interval.clone())),
            &schema,
            &order_d,
        )?;
        assert_eq!(
            frame.end_bound,
            WindowFrameBound::FollowingExpr(Box::new(typed("$1", interval)))
        );
        let days = coerce_window_frame(
            range(typed("$1", DataType::Int64)),
            &schema,
            &order_d,
        )?;
        assert_eq!(
            days.end_bound,
            WindowFrameBound::FollowingExpr(Box::new(typed("$1", DataType::Int64)))
        );
        assert!(
            coerce_window_frame(range(typed("$1", Utf8)), &schema, &order_d)
                .is_err()
        );
        Ok(())
    }

    /// A RANGE frame over a struct carrier key (an engine's nominal type,
    /// such as an OraDB DATE) keeps its offsets as written, a literal and a
    /// column alike, for the engine evaluating the frame to measure.
    #[test]
    fn range_offsets_over_a_struct_key_stay_as_written() -> Result<()> {
        let carrier =
            DataType::Struct(vec![Field::new("days", DataType::Int64, true)].into());
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("k", carrier, true),
                Field::new("n", DataType::Decimal128(10, 1), true),
            ]
            .into(),
            Default::default(),
        )?;
        let order_by = [expr::Sort::new(col("k"), true, false)];
        let literal = WindowFrame::new_bounds(
            WindowFrameUnits::Range,
            WindowFrameBound::Preceding(ScalarValue::from("1.5")),
            WindowFrameBound::Following(ScalarValue::Int64(Some(2))),
        );
        assert_eq!(
            coerce_window_frame(literal.clone(), &schema, &order_by)?,
            literal
        );
        let column = WindowFrame::new_bounds(
            WindowFrameUnits::Range,
            WindowFrameBound::PrecedingExpr(Box::new(col("n"))),
            WindowFrameBound::FollowingExpr(Box::new(col("n"))),
        );
        assert_eq!(
            coerce_window_frame(column.clone(), &schema, &order_by)?,
            column
        );
        Ok(())
    }

    #[test]
    fn coerce_utf8view_output() -> Result<()> {
        // Plan A
        // scenario: outermost utf8view projection
        let expr = col("a");
        let empty = empty_with_type(DataType::Utf8View);
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone()],
            Arc::clone(&empty),
        )?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit("foo"));
        let bool_plan = LogicalPlan::Projection(Projection::try_new(
            vec![bool_expr],
            Arc::clone(&empty),
        )?);
        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Utf8("foo") AS Utf8View)
          EmptyRelation: rows=0
        "#
        )?;

        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;

        // Plan C: coerce requested: Utf8View => LargeUtf8
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(sort_plan),
        )?);
        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;
        // Plan B: coerce requested: Utf8View => LargeUtf8 only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeUtf8) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn coerce_binaryview_output() -> Result<()> {
        // Plan A
        // scenario: outermost binaryview projection
        let expr = col("a");
        let empty = empty_with_type(DataType::BinaryView);
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone()],
            Arc::clone(&empty),
        )?);

        // Plan A: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          EmptyRelation: rows=0
        "
        )?;

        // Plan A: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          EmptyRelation: rows=0
        "
        )?;

        // Plan B
        // scenario: outermost bool projection
        let bool_expr = col("a").lt(lit(vec![8, 1, 8, 1]));
        let bool_plan = LogicalPlan::Projection(Projection::try_new(
            vec![bool_expr],
            Arc::clone(&empty),
        )?);

        // Plan B: no coerce
        coerce_on_output_if_viewtype!(
            false,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan B: coerce requested: no coercion applied
        coerce_on_output_if_viewtype!(
            true,
            bool_plan.clone(),
            @r#"
        Projection: a < CAST(Binary("8,1,8,1") AS BinaryView)
          EmptyRelation: rows=0
        "#
        )?;

        // Plan C
        // scenario: with a non-projection root logical plan node
        let sort_expr = expr.sort(true, true);
        let sort_plan = LogicalPlan::Sort(Sort {
            expr: vec![sort_expr],
            input: Arc::new(plan),
            fetch: None,
        });

        // Plan C: no coerce
        coerce_on_output_if_viewtype!(
            false,
            sort_plan.clone(),
            @r"
        Sort: a ASC NULLS FIRST
          Projection: a
            EmptyRelation: rows=0
        "
        )?;
        // Plan C: coerce requested: BinaryView => LargeBinary
        coerce_on_output_if_viewtype!(
            true,
            sort_plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan D
        // scenario: two layers of projections with view types
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![col("a")],
            Arc::new(sort_plan),
        )?);

        // Plan D: no coerce
        coerce_on_output_if_viewtype!(
            false,
            plan.clone(),
            @r"
        Projection: a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        // Plan B: coerce requested: BinaryView => LargeBinary only on outermost
        coerce_on_output_if_viewtype!(
            true,
            plan.clone(),
            @r"
        Projection: CAST(a AS LargeBinary) AS a
          Sort: a ASC NULLS FIRST
            Projection: a
              EmptyRelation: rows=0
        "
        )?;

        Ok(())
    }

    #[test]
    fn nested_case() -> Result<()> {
        let expr = col("a").lt(lit(2_u32));
        let empty = empty_with_type(DataType::Float64);

        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![expr.clone().or(expr)],
            empty,
        )?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a < CAST(UInt32(2) AS Float64) OR a < CAST(UInt32(2) AS Float64)
          EmptyRelation: rows=0
        "
        )
    }

    #[derive(Debug, PartialEq, Eq, Hash)]
    struct TestScalarUDF {
        signature: Signature,
    }

    impl ScalarUDFImpl for TestScalarUDF {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "TestScalarUDF"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _args: &[DataType]) -> Result<DataType> {
            Ok(Utf8)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::from("a")))
        }
    }

    #[test]
    fn scalar_udf() -> Result<()> {
        let empty = empty();

        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit(123_i32)]);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(CAST(Int32(123) AS Float32))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn scalar_udf_invalid_input() -> Result<()> {
        let empty = empty();
        let udf = ScalarUDF::from(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        })
        .call(vec![lit("Apple")]);
        Projection::try_new(vec![udf], empty)
            .expect_err("Expected an error due to incorrect function input");

        Ok(())
    }

    #[test]
    fn scalar_function() -> Result<()> {
        // test that automatic argument type coercion for scalar functions work
        let empty = empty();
        let lit_expr = lit(10i64);
        let fun = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::uniform(1, vec![DataType::Float32], Volatility::Stable),
        });
        let scalar_function_expr =
            Expr::ScalarFunction(ScalarFunction::new_udf(Arc::new(fun), vec![lit_expr]));
        let plan = LogicalPlan::Projection(Projection::try_new(
            vec![scalar_function_expr],
            empty,
        )?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: TestScalarUDF(CAST(Int64(10) AS Float32))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf() -> Result<()> {
        let empty = empty();
        let my_avg = create_udaf(
            "MY_AVG",
            vec![DataType::Float64],
            Arc::new(DataType::Float64),
            Volatility::Immutable,
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default())),
            Arc::new(vec![DataType::UInt64, DataType::Float64]),
        );
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit(10i64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![udaf], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: MY_AVG(CAST(Int64(10) AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_udaf_invalid_input() -> Result<()> {
        let empty = empty();
        let return_type = DataType::Float64;
        let accumulator: AccumulatorFactoryFunction =
            Arc::new(|_| Ok(Box::<AvgAccumulator>::default()));
        let my_avg = AggregateUDF::from(SimpleAggregateUDF::new_with_signature(
            "MY_AVG",
            Signature::uniform(1, vec![DataType::Float64], Volatility::Immutable),
            return_type,
            accumulator,
            vec![
                Field::new("count", DataType::UInt64, true).into(),
                Field::new("avg", DataType::Float64, true).into(),
            ],
        ));
        let udaf = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            Arc::new(my_avg),
            vec![lit("10")],
            false,
            None,
            vec![],
            None,
        ));

        let err = Projection::try_new(vec![udaf], empty).err().unwrap();
        assert_refused_argument_type(&err, "MY_AVG", &[Utf8]);
        Ok(())
    }

    /// `error` is the typed refusal of a call of `name` over arguments of
    /// `argument_types`, of the count the function takes but of types none
    /// of its declarations takes.
    fn assert_refused_argument_type(
        error: &DataFusionError,
        name: &str,
        argument_types: &[DataType],
    ) {
        let failure = error
            .function_call_failure()
            .unwrap_or_else(|| panic!("an untyped refusal: {error}"));
        assert_eq!(failure.name_parts, vec![name.to_string()]);
        assert_eq!(failure.argument_types, argument_types);
        assert_eq!(
            failure.kind,
            FunctionCallFailureKind::ArgumentType {
                position: None,
                expected: ExpectedArgument::Declared,
            }
        );
    }

    #[test]
    fn agg_function_case() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit(12f64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(Float64(12))
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int32);
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![cast(col("a"), DataType::Float64)],
            false,
            None,
            vec![],
            None,
        ));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![agg_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: avg(CAST(a AS Float64))
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn agg_function_invalid_input_avg() -> Result<()> {
        let empty = empty();
        let agg_expr = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
            avg_udaf(),
            vec![lit("1")],
            false,
            None,
            vec![],
            None,
        ));
        let err = Projection::try_new(vec![agg_expr], empty).err().unwrap();
        assert_refused_argument_type(&err, "avg", &[Utf8]);
        Ok(())
    }

    #[test]
    fn binary_op_date32_op_interval() -> Result<()> {
        // CAST(Utf8("1998-03-18") AS Date32) + IntervalDayTime("...")
        let expr = cast(lit("1998-03-18"), DataType::Date32)
            + lit(ScalarValue::new_interval_dt(123, 456));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Date32) + IntervalDayTime("IntervalDayTime { days: 123, milliseconds: 456 }")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn inlist_case() -> Result<()> {
        // a in (1,4,8), a is int64
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IN ([CAST(Int32(1) AS Int64), CAST(Int8(4) AS Int64), Int64(8)])
          EmptyRelation: rows=0
        ")?;

        // a in (1,4,8), a is decimal
        let expr = col("a").in_list(vec![lit(1_i32), lit(4_i8), lit(8_i64)], false);
        let empty = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::from_unqualified_fields(
                vec![Field::new("a", DataType::Decimal128(12, 4), true)].into(),
                std::collections::HashMap::new(),
            )?),
        }));
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: CAST(a AS Decimal128(24, 4)) IN ([CAST(Int32(1) AS Decimal128(24, 4)), CAST(Int8(4) AS Decimal128(24, 4)), CAST(Int64(8) AS Decimal128(24, 4))])
          EmptyRelation: rows=0
        ")
    }

    #[test]
    fn between_case() -> Result<()> {
        let expr = col("a").between(
            lit("2002-05-08"),
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32)
                + lit(ScalarValue::new_interval_ym(0, 1)),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: CAST(a AS Date32) BETWEEN CAST(Utf8("2002-05-08") AS Date32) AND CAST(Utf8("2002-05-08") AS Date32) + IntervalYearMonth("1")
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_infer_cheap_type() -> Result<()> {
        let expr = col("a").between(
            // (cast('2002-05-08' as date) + interval '1 months')
            cast(lit("2002-05-08"), DataType::Date32)
                + lit(ScalarValue::new_interval_ym(0, 1)),
            lit("2002-12-08"),
        );
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        // TODO: we should cast col(a).
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Filter: CAST(a AS Date32) BETWEEN CAST(Utf8("2002-05-08") AS Date32) + IntervalYearMonth("1") AND CAST(Utf8("2002-12-08") AS Date32)
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn between_null() -> Result<()> {
        let expr = lit(ScalarValue::Null).between(lit(ScalarValue::Null), lit(2i64));
        let empty = empty();
        let plan = LogicalPlan::Filter(Filter::try_new(expr, empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(NULL AS Int64) BETWEEN CAST(NULL AS Int64) AND Int64(2)
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn is_bool_for_type_coercion() -> Result<()> {
        // is true
        let expr = col("a").is_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS TRUE
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Int64 IS DISTINCT FROM Boolean",
        )?;

        // is not true
        let expr = col("a").is_not_true();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT TRUE
          EmptyRelation: rows=0
        "
        )?;

        // is false
        let expr = col("a").is_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS FALSE
          EmptyRelation: rows=0
        "
        )?;

        // is not false
        let expr = col("a").is_not_false();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT FALSE
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn like_for_type_coercion() -> Result<()> {
        // like : utf8 like "abc"
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a LIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a LIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let like_expr = Expr::Like(Like::new(false, expr, pattern, None, false));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![like_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in LIKE expression",
        )?;

        // ilike
        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a ILIKE Utf8("abc")
          EmptyRelation: rows=0
        "#
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::Null));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a ILIKE CAST(NULL AS Utf8)
          EmptyRelation: rows=0
        "
        )?;

        let expr = Box::new(col("a"));
        let pattern = Box::new(lit(ScalarValue::new_utf8("abc")));
        let ilike_expr = Expr::Like(Like::new(false, expr, pattern, None, true));
        let empty = empty_with_type(DataType::Int64);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![ilike_expr], empty)?);
        assert_type_coercion_error(
            plan,
            "There isn't a common type to coerce Int64 and Utf8 in ILIKE expression",
        )?;

        Ok(())
    }

    #[test]
    fn unknown_for_type_coercion() -> Result<()> {
        // unknown
        let expr = col("a").is_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr.clone()], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS UNKNOWN
          EmptyRelation: rows=0
        "
        )?;

        let empty = empty_with_type(Utf8);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);
        assert_type_coercion_error(
            plan,
            "Cannot infer common argument type for comparison operation Utf8 IS DISTINCT FROM Boolean",
        )?;

        // is not unknown
        let expr = col("a").is_not_unknown();
        let empty = empty_with_type(DataType::Boolean);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Projection: a IS NOT UNKNOWN
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn concat_for_type_coercion() -> Result<()> {
        let empty = empty_with_type(Utf8);
        let args = [col("a"), lit("b"), lit(true), lit(false), lit(13)];

        // concat-type signature
        let expr = ScalarUDF::new_from_impl(TestScalarUDF {
            signature: Signature::variadic(vec![Utf8], Volatility::Immutable),
        })
        .call(args.to_vec());
        let plan =
            LogicalPlan::Projection(Projection::try_new(vec![expr], Arc::clone(&empty))?);
        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: TestScalarUDF(a, Utf8("b"), CAST(Boolean(true) AS Utf8), CAST(Boolean(false) AS Utf8), CAST(Int32(13) AS Utf8))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn test_type_coercion_rewrite() -> Result<()> {
        // gt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).gt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).gt(lit(13i64)));
        let result = rewriter.coerce_expr(expr).data()?;
        assert_eq!(expected, result);

        // eq
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).eq(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).eq(lit(13i64)));
        let result = rewriter.coerce_expr(expr).data()?;
        assert_eq!(expected, result);

        // lt
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![Field::new("a", DataType::Int64, true)].into(),
            std::collections::HashMap::new(),
        )?);
        let mut rewriter = TypeCoercionRewriter::new(&schema);
        let expr = is_true(lit(12i32).lt(lit(13i64)));
        let expected = is_true(cast(lit(12i32), DataType::Int64).lt(lit(13i64)));
        let result = rewriter.coerce_expr(expr).data()?;
        assert_eq!(expected, result);

        Ok(())
    }

    #[test]
    fn binary_op_date32_eq_ts() -> Result<()> {
        let expr = cast(
            lit("1998-03-18"),
            DataType::Timestamp(TimeUnit::Nanosecond, None),
        )
        .eq(cast(lit("1998-03-18"), DataType::Date32));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Timestamp(ns)) = CAST(CAST(Utf8("1998-03-18") AS Date32) AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    fn cast_if_not_same_type(
        expr: Box<Expr>,
        data_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Box<Expr> {
        if &expr.get_type(schema).unwrap() != data_type {
            Box::new(cast(*expr, data_type.clone()))
        } else {
            expr
        }
    }

    fn cast_helper(
        case: Case,
        case_when_type: &DataType,
        then_else_type: &DataType,
        schema: &DFSchemaRef,
    ) -> Case {
        let expr = case
            .expr
            .map(|e| cast_if_not_same_type(e, case_when_type, schema));
        let when_then_expr = case
            .when_then_expr
            .into_iter()
            .map(|(when, then)| {
                (
                    cast_if_not_same_type(when, case_when_type, schema),
                    cast_if_not_same_type(then, then_else_type, schema),
                )
            })
            .collect::<Vec<_>>();
        let else_expr = case
            .else_expr
            .map(|e| cast_if_not_same_type(e, then_else_type, schema));

        Case {
            expr,
            when_then_expr,
            else_expr,
        }
    }

    /// The empty array of an `ARRAY(subquery)` constructor follows the
    /// aggregate it stands beside, though analysis gave the aggregate an
    /// element type no cast reaches from the one the constructor typed it
    /// with.
    #[test]
    fn constructed_empty_array_follows_its_aggregate() -> Result<()> {
        let item = Arc::new(
            Field::new("item", DataType::Binary, true)
                .with_metadata([("pg_type".to_string(), "numeric".to_string())].into()),
        );
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("aggregate", DataType::List(Arc::clone(&item)), true)
                    .with_metadata(
                        [("pg_type".to_string(), "numeric[]".to_string())].into(),
                    ),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let frozen = Arc::new(Field::new("item", DataType::Decimal128(6, 2), true));
        let marked = Expr::Literal(
            ScalarValue::List(Arc::new(ListArray::new(
                Arc::clone(&frozen),
                OffsetBuffer::from_lengths([0]),
                new_empty_array(frozen.data_type()),
                None,
            ))),
            Some(FieldMetadata::from(std::collections::HashMap::from([(
                expr::CONSTRUCTED_EMPTY_ARRAY_METADATA_KEY.to_string(),
                "true".to_string(),
            )]))),
        );
        let case = Case {
            expr: None,
            when_then_expr: vec![(
                Box::new(col("aggregate").is_not_null()),
                Box::new(col("aggregate")),
            )],
            else_expr: Some(Box::new(marked)),
        };
        let coerced = coerce_case_expression(case, &schema)?;
        let Some(Expr::Literal(ScalarValue::List(empty), Some(metadata))) =
            coerced.else_expr.as_deref()
        else {
            panic!("the constructed empty array stays a list literal")
        };
        assert_eq!(empty.data_type(), &DataType::List(item));
        assert_eq!((empty.len(), empty.value_length(0)), (1, 0));
        assert_eq!(
            metadata.inner().get("pg_type").map(String::as_str),
            Some("numeric[]")
        );
        Ok(())
    }

    #[test]
    fn test_case_expression_coercion() -> Result<()> {
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new("integer", DataType::Int32, true),
                Field::new("float", DataType::Float32, true),
                Field::new(
                    "timestamp",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    true,
                ),
                Field::new("date", DataType::Date32, true),
                Field::new(
                    "interval",
                    DataType::Interval(arrow::datatypes::IntervalUnit::MonthDayNano),
                    true,
                ),
                Field::new("binary", DataType::Binary, true),
                Field::new("string", Utf8, true),
                Field::new("decimal", DataType::Decimal128(10, 10), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        let case = Case {
            expr: None,
            when_then_expr: vec![
                (Box::new(col("boolean")), Box::new(col("integer"))),
                (Box::new(col("boolean")), Box::new(col("float"))),
                (Box::new(col("boolean")), Box::new(col("integer"))),
            ],
            else_expr: None,
        };
        let case_when_common_type = DataType::Boolean;
        let then_else_common_type = DataType::Float32;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema)?;
        assert_eq!(expected, actual);

        let case = Case {
            expr: Some(Box::new(col("integer"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("integer")), Box::new(col("float"))),
                (Box::new(col("float")), Box::new(col("integer"))),
            ],
            else_expr: Some(Box::new(col("float"))),
        };
        let case_when_common_type = DataType::Float32;
        let then_else_common_type = DataType::Float32;
        let expected = cast_helper(
            case.clone(),
            &case_when_common_type,
            &then_else_common_type,
            &schema,
        );
        let actual = coerce_case_expression(case, &schema)?;
        assert_eq!(expected, actual);

        let case = Case {
            expr: Some(Box::new(col("interval"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("integer"))),
                (Box::new(col("binary")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("string"))),
            ],
            else_expr: Some(Box::new(col("string"))),
        };
        let err = coerce_case_expression(case, &schema).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"External error: Failed to coerce case (Interval(MonthDayNano)) and when (Float32, Binary, Utf8) to common types in CASE WHEN expression"
        );

        let case = Case {
            expr: Some(Box::new(col("string"))),
            when_then_expr: vec![
                (Box::new(col("float")), Box::new(col("date"))),
                (Box::new(col("string")), Box::new(col("float"))),
                (Box::new(col("string")), Box::new(col("binary"))),
            ],
            else_expr: Some(Box::new(col("timestamp"))),
        };
        let err = coerce_case_expression(case, &schema).unwrap_err();
        assert_snapshot!(
            err.strip_backtrace(),
            @"External error: Failed to coerce case (Utf8) and when (Float32, Utf8, Utf8) to common types in CASE WHEN expression"
        );

        Ok(())
    }

    /// A CASE to be printed keeps its operand and the values it compares it
    /// with, which have an operator of their own each, and only its results
    /// take their common type.
    #[test]
    fn a_case_kept_as_written_converts_its_results_alone() -> Result<()> {
        let schema = DFSchema::from_unqualified_fields(
            vec![
                Field::new("day", DataType::Date32, true),
                Field::new(
                    "instant",
                    DataType::Timestamp(TimeUnit::Microsecond, None),
                    true,
                ),
                Field::new("number", DataType::Int32, true),
                Field::new("wide", DataType::Int64, true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?;
        let case = |operand: Expr| {
            Expr::Case(Case::new(
                Some(Box::new(operand)),
                vec![(Box::new(col("instant")), Box::new(col("number")))],
                Some(Box::new(col("wide"))),
            ))
        };
        let mut as_written = TypeCoercionRewriter {
            schema: &schema,
            as_written: TypeCoercion::keeping_queries_as_written()
                .keeping_case_operands_as_written(true)
                .as_written,
        };
        let written = as_written.coerce_expr(case(col("day")))?.data;
        assert_eq!(
            written,
            Expr::Case(Case::new(
                Some(Box::new(col("day"))),
                vec![(
                    Box::new(col("instant")),
                    Box::new(cast(col("number"), DataType::Int64)),
                )],
                Some(Box::new(col("wide"))),
            ))
        );
        let evaluated = TypeCoercionRewriter::new(&schema)
            .coerce_expr(case(col("day")))?
            .data;
        let Expr::Case(evaluated) = evaluated else {
            panic!("a CASE stays one")
        };
        assert_ne!(evaluated.expr.as_deref(), Some(&col("day")));
        Ok(())
    }

    macro_rules! test_case_expression {
        ($expr:expr, $when_then:expr, $case_when_type:expr, $then_else_type:expr, $schema:expr) => {
            let case = Case {
                expr: $expr.map(|e| Box::new(col(e))),
                when_then_expr: $when_then,
                else_expr: None,
            };

            let expected =
                cast_helper(case.clone(), &$case_when_type, &$then_else_type, &$schema);

            let actual = coerce_case_expression(case, &$schema)?;
            assert_eq!(expected, actual);
        };
    }

    #[test]
    fn tes_case_when_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("list")), Box::new(lit("1")))],
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("fixed_list"),
            vec![(Box::new(col("large_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );

        test_case_expression!(
            Some("large_list"),
            vec![(Box::new(col("fixed_list")), Box::new(lit("1")))],
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            Utf8,
            schema
        );
        Ok(())
    }

    #[test]
    fn test_then_else_list() -> Result<()> {
        let inner_field = Arc::new(Field::new_list_field(DataType::Int64, true));
        let schema = Arc::new(DFSchema::from_unqualified_fields(
            vec![
                Field::new("boolean", DataType::Boolean, true),
                Field::new(
                    "large_list",
                    DataType::LargeList(Arc::clone(&inner_field)),
                    true,
                ),
                Field::new(
                    "fixed_list",
                    DataType::FixedSizeList(Arc::clone(&inner_field), 3),
                    true,
                ),
                Field::new("list", DataType::List(inner_field), true),
            ]
            .into(),
            std::collections::HashMap::new(),
        )?);

        // large list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        // fixed list and large list
        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("fixed_list"))),
                (Box::new(col("boolean")), Box::new(col("large_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );

        test_case_expression!(
            None::<String>,
            vec![
                (Box::new(col("boolean")), Box::new(col("large_list"))),
                (Box::new(col("boolean")), Box::new(col("fixed_list")))
            ],
            DataType::Boolean,
            DataType::LargeList(Arc::new(Field::new_list_field(DataType::Int64, true))),
            schema
        );
        Ok(())
    }

    #[test]
    fn test_map_with_diff_name() -> Result<()> {
        let mut builder = SchemaBuilder::new();
        builder.push(Field::new("key", Utf8, false));
        builder.push(Field::new("value", DataType::Float64, true));
        let struct_fields = builder.finish().fields;

        let fields =
            Field::new("entries", DataType::Struct(struct_fields.clone()), false);
        let map_type_entries = DataType::Map(Arc::new(fields), false);

        let fields = Field::new("key_value", DataType::Struct(struct_fields), false);
        let may_type_custom = DataType::Map(Arc::new(fields), false);

        let expr = col("a").eq(cast(col("a"), may_type_custom));
        let empty = empty_with_type(map_type_entries);
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: a = CAST(CAST(a AS Map("key_value": non-null Struct("key": non-null Utf8, "value": Float64), unsorted)) AS Map("entries": non-null Struct("key": non-null Utf8, "value": Float64), unsorted))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn interval_plus_timestamp() -> Result<()> {
        // SELECT INTERVAL '1' YEAR + '2000-01-01T00:00:00'::timestamp;
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(lit(ScalarValue::IntervalYearMonth(Some(12)))),
            Operator::Plus,
            Box::new(cast(
                lit("2000-01-01T00:00:00"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: IntervalYearMonth("12") + CAST(Utf8("2000-01-01T00:00:00") AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn timestamp_subtract_timestamp() -> Result<()> {
        let expr = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
            Operator::Minus,
            Box::new(cast(
                lit("1998-03-18"),
                DataType::Timestamp(TimeUnit::Nanosecond, None),
            )),
        ));
        let empty = empty();
        let plan = LogicalPlan::Projection(Projection::try_new(vec![expr], empty)?);

        assert_analyzed_plan_eq!(
            plan,
            @r#"
        Projection: CAST(Utf8("1998-03-18") AS Timestamp(ns)) - CAST(Utf8("1998-03-18") AS Timestamp(ns))
          EmptyRelation: rows=0
        "#
        )
    }

    #[test]
    fn in_subquery_cast_subquery() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int32,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int64)?);
        // add cast for subquery

        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: a IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Int64)
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_expr() -> Result<()> {
        let empty_int32 = empty_with_type(DataType::Int32);
        let empty_int64 = empty_with_type(DataType::Int64);

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_int64,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_int32)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Int64) IN (<subquery>)
          Subquery:
            EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    #[test]
    fn in_subquery_cast_all() -> Result<()> {
        let empty_inside = empty_with_type(DataType::Decimal128(10, 5));
        let empty_outside = empty_with_type(DataType::Decimal128(8, 8));

        let in_subquery_expr = Expr::InSubquery(InSubquery::new(
            Box::new(col("a")),
            Subquery {
                subquery: empty_inside,
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let plan = LogicalPlan::Filter(Filter::try_new(in_subquery_expr, empty_outside)?);

        // add cast for subquery
        assert_analyzed_plan_eq!(
            plan,
            @r"
        Filter: CAST(a AS Decimal128(13, 8)) IN (<subquery>)
          Subquery:
            Projection: CAST(a AS Decimal128(13, 8))
              EmptyRelation: rows=0
          EmptyRelation: rows=0
        "
        )
    }

    /// A plan to be printed holds the sub-select of `IN`, `ANY` and `ALL` and
    /// the operand beside it as the query wrote them.
    #[test]
    fn a_plan_kept_as_written_casts_neither_side_of_a_subquery_comparison() -> Result<()>
    {
        let members = || Subquery {
            subquery: empty_with_type(DataType::Int32),
            outer_ref_columns: vec![],
            spans: Spans::new(),
        };
        let operand = || Box::new(col("a"));
        for comparison in [
            Expr::InSubquery(InSubquery::new(operand(), members(), false)),
            Expr::AnyExpr(expr::AnyExpr::new(
                operand(),
                Operator::Eq,
                expr::QuantifiedSource::Subquery(members()),
            )),
            Expr::AllExpr(expr::AllExpr::new(
                operand(),
                Operator::Lt,
                expr::QuantifiedSource::Subquery(members()),
            )),
        ] {
            let plan = LogicalPlan::Filter(Filter::try_new(
                comparison.clone(),
                empty_with_type(DataType::Int64),
            )?);
            let options = ConfigOptions::default();
            let written = TypeCoercion::keeping_queries_as_written()
                .analyze(plan.clone(), &options)?;
            let LogicalPlan::Filter(written) = written else {
                panic!("expected the filter");
            };
            assert_eq!(written.predicate, comparison);
            let LogicalPlan::Filter(executed) =
                TypeCoercion::new().analyze(plan, &options)?
            else {
                panic!("expected the filter");
            };
            assert_ne!(executed.predicate, comparison);
        }
        Ok(())
    }

    /// A column computed from two integer widths takes the wider when its
    /// block is coerced, after the binder recorded the narrower in each outer
    /// reference to it.
    #[test]
    fn an_outer_reference_takes_the_type_coercion_gave_its_column() -> Result<()> {
        let rows = Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: true,
            schema: Arc::new(DFSchema::from_unqualified_fields(
                vec![
                    Field::new("narrow", DataType::Int32, true),
                    Field::new("wide", DataType::Int64, true),
                ]
                .into(),
                std::collections::HashMap::new(),
            )?),
        }));
        let either = Expr::Case(Case::new(
            None,
            vec![(Box::new(lit(true)), Box::new(col("narrow")))],
            Some(Box::new(col("wide"))),
        ))
        .alias("either");
        let block = Arc::new(LogicalPlan::Projection(Projection::try_new(
            vec![either],
            rows,
        )?));
        let as_bound = block.schema().field(0).data_type().clone();
        assert_eq!(as_bound, DataType::Int32);
        let read = Expr::OuterReferenceColumn(
            Arc::new(Field::new("either", as_bound, true)),
            Column::from_name("either"),
        );
        let subquery = Arc::new(LogicalPlan::Projection(Projection::try_new(
            vec![read.clone().alias("read")],
            Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: true,
                schema: Arc::new(DFSchema::empty()),
            })),
        )?));
        let statement = LogicalPlan::Projection(Projection::try_new(
            vec![
                Expr::ScalarSubquery(Subquery {
                    subquery,
                    outer_ref_columns: vec![read],
                    spans: Spans::new(),
                })
                .alias("value"),
            ],
            block,
        )?);

        let analyzed = TypeCoercion::new().analyze(statement, &ConfigOptions::default())?;

        assert_eq!(analyzed.schema().field(0).data_type(), &DataType::Int64);
        let mut read_as = Vec::new();
        analyzed.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                expr.apply(|inner| {
                    if let Expr::OuterReferenceColumn(field, _) = inner {
                        read_as.push(field.data_type().clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })?;
        assert_eq!(read_as, vec![DataType::Int64]);
        Ok(())
    }

    /// An ON CONFLICT DO UPDATE action is over the conflicting row and the
    /// proposed one, which are no input of the statement. What it compares
    /// with the rows of a subquery takes their common type as it does in any
    /// other expression.
    #[test]
    fn a_conflict_action_is_coerced_over_the_rows_it_reads() -> Result<()> {
        let rows = Schema::new(vec![Field::new("v", DataType::Int32, true)]);
        let members = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from_qualified_schema(
                "u",
                &Schema::new(vec![Field::new("x", DataType::Int64, true)]),
            )?),
        });
        let condition = Expr::InSubquery(InSubquery::new(
            Box::new(col("excluded.v")),
            Subquery {
                subquery: Arc::new(members),
                outer_ref_columns: vec![],
                spans: Spans::new(),
            },
            false,
        ));
        let action = DoUpdateAction::new(
            vec![ConflictAssignment {
                target: "v".to_string(),
                value: col("t.v"),
            }],
            Some(condition),
        );
        let conflict = OnConflict::do_update(
            Some(ConflictTarget::OnConstraint("t_key".to_string())),
            action,
        );
        let statement = LogicalPlan::Dml(DmlStatement::new(
            TableReference::bare("t"),
            Arc::new(LogicalTableSource::new(Arc::new(rows.clone()))),
            WriteOp::Insert(InsertOp::WithConflictClause(conflict)),
            Arc::new(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row: true,
                schema: Arc::new(DFSchema::try_from(rows)?),
            })),
            TargetSelectRights::Required,
        ));

        let analyzed = TypeCoercion::new().analyze(statement, &ConfigOptions::default())?;

        let LogicalPlan::Dml(analyzed) = analyzed else {
            panic!("expected the INSERT");
        };
        let compared = match analyzed.conflict_update() {
            Some(DoUpdateAction {
                selection: Some(Expr::InSubquery(condition)),
                ..
            }) => condition.expr.as_ref().clone(),
            other => panic!("expected the condition: {other:?}"),
        };
        assert_eq!(compared, cast(col("excluded.v"), DataType::Int64));
        Ok(())
    }
}
