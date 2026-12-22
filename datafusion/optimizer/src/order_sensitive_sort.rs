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

//! [`OrderSensitiveSort`]: a query's `ORDER BY` without a row limit is kept
//! exactly where something above it observes the order of its rows.
//!
//! The SQL planner keeps every `ORDER BY` a query writes, a subquery's
//! included. Whether the order of a subquery's rows means anything is a
//! property of what consumes them, which the planner of the subquery cannot
//! see. This rule decides it on the bound plan, top down, carrying whether
//! the rows a node produces are observed in order:
//!
//! - the statement's result is observed: a client reads its rows in order,
//!   and a top-level `ORDER BY` is never removed;
//! - an aggregate observes its input's order when one of its aggregates is
//!   order-sensitive (`array_agg`, `string_agg`, `json_agg`, a user aggregate
//!   not declared order-insensitive) and has no `ORDER BY` of its own, or
//!   when an aggregate or grouping expression is volatile;
//! - a window, a row limit (`LIMIT`, `OFFSET`, `FETCH`), `DISTINCT ON`, a
//!   row counter, a data-modifying statement (identity, sequence and
//!   volatile defaults are assigned in input order) and every node this rule
//!   does not know observe their input's order;
//! - a projection or filter evaluating a volatile expression observes it (a
//!   sequence draw in the select list numbers the rows in input order);
//!   otherwise a projection, filter, alias, union arm or unnest passes its
//!   consumer's need through;
//! - a join, plain `DISTINCT`, an order-insensitive aggregate (`count`,
//!   `sum`), a sort and the query of an `IN`, `EXISTS`, quantified or scalar
//!   subquery do not observe their input's order.
//!
//! A sort without a fetch whose rows nothing observes in order is removed,
//! as PostgreSQL may ignore a subquery's ordering there. `OFFSET 0` without a
//! count passes every row through, so it neither keeps nor drops an order:
//! the rule gives the same answer before and after `OFFSET 0` is removed.

use std::sync::Arc;

use datafusion_common::descent::check_descent;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue, internal_err};
use datafusion_expr::logical_plan::{
    Aggregate, Distinct, Limit, LogicalPlan, Sort, Subquery,
};
use datafusion_expr::Expr;

use crate::optimizer::ApplyOrder;
use crate::{OptimizerConfig, OptimizerRule};

/// Removes the sorts whose order nothing observes. See the module
/// documentation.
#[derive(Default, Debug)]
pub struct OrderSensitiveSort;

impl OrderSensitiveSort {
    /// The rule; it holds no state.
    pub fn new() -> Self {
        Self
    }
}

impl OptimizerRule for OrderSensitiveSort {
    fn name(&self) -> &str {
        "order_sensitive_sort"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        None
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        // The statement's result is read in order. Most plans have no sort
        // to remove, so they are walked without being rebuilt.
        if !removes_a_sort(&plan, true)? {
            return Ok(Transformed::no(plan));
        }
        keep_observed_sorts(plan, true)
    }
}

/// Whether the rows `plan` reads from its inputs are observed in order,
/// given whether the rows `plan` produces are.
fn input_order_observed(plan: &LogicalPlan, observed: bool) -> Result<bool> {
    Ok(match plan {
        LogicalPlan::Sort(_) => false,
        LogicalPlan::Projection(projection) => {
            observed || projection.expr.iter().any(Expr::is_volatile)
        }
        LogicalPlan::Filter(filter) => observed || filter.predicate.is_volatile(),
        LogicalPlan::SubqueryAlias(_)
        | LogicalPlan::Subquery(_)
        | LogicalPlan::Union(_)
        | LogicalPlan::Unnest(_) => observed,
        LogicalPlan::Limit(limit) => observed || !passes_every_row(limit),
        LogicalPlan::Aggregate(aggregate) => aggregate_reads_input_order(aggregate)?,
        LogicalPlan::Join(join) => join.filter.as_ref().is_some_and(Expr::is_volatile),
        LogicalPlan::Distinct(Distinct::All(_)) => false,
        _ => true,
    })
}

/// `OFFSET 0` (or an offset of NULL) with no count and no ties.
fn passes_every_row(limit: &Limit) -> bool {
    limit.fetch.is_none()
        && !limit.with_ties
        && match limit.skip.as_deref() {
            None => true,
            Some(Expr::Literal(ScalarValue::Int64(skip), _)) => {
                matches!(skip, None | Some(0))
            }
            Some(_) => false,
        }
}

/// Whether an aggregate's result depends on the order it reads its rows in.
fn aggregate_reads_input_order(aggregate: &Aggregate) -> Result<bool> {
    if aggregate.group_expr.iter().any(Expr::is_volatile)
        || aggregate.aggr_expr.iter().any(Expr::is_volatile)
    {
        return Ok(true);
    }
    for expr in &aggregate.aggr_expr {
        let order_sensitive = expr.exists(|expr| {
            Ok(matches!(
                expr,
                Expr::AggregateFunction(function)
                    if function.params.order_by.is_empty()
                        && !function.func.order_sensitivity().is_insensitive()
            ))
        })?;
        if order_sensitive {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_unbounded_sort(plan: &LogicalPlan) -> bool {
    matches!(plan, LogicalPlan::Sort(Sort { fetch: None, .. }))
}

/// Whether [`keep_observed_sorts`] would remove a sort of `plan`.
fn removes_a_sort(plan: &LogicalPlan, observed: bool) -> Result<bool> {
    if !observed && is_unbounded_sort(plan) {
        return Ok(true);
    }
    let inputs_observed = input_order_observed(plan, observed)?;
    for input in plan.inputs() {
        if removes_a_sort(input, inputs_observed)? {
            return Ok(true);
        }
    }
    let mut removes = false;
    plan.apply_subqueries(|subquery| {
        let LogicalPlan::Subquery(subquery) = subquery else {
            return internal_err!("an expression's subquery is not a Subquery");
        };
        removes = removes_a_sort(&subquery.subquery, false)?;
        Ok(if removes {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(removes)
}

/// `plan` without the unbounded sorts whose order nothing observes.
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn keep_observed_sorts(
    plan: LogicalPlan,
    observed: bool,
) -> Result<Transformed<LogicalPlan>> {
    check_descent()?;
    let plan = match plan {
        LogicalPlan::Sort(sort) if !observed && sort.fetch.is_none() => {
            let input = Arc::unwrap_or_clone(sort.input);
            return Ok(Transformed::yes(keep_observed_sorts(input, false)?.data));
        }
        plan => plan,
    };
    let inputs_observed = input_order_observed(&plan, observed)?;
    plan.map_children(|input| keep_observed_sorts(input, inputs_observed))?
        .transform_data(|plan| plan.map_subqueries(unobserved_subquery))
}

/// The query of an expression's subquery: an `IN`, `EXISTS`, quantified or
/// scalar subquery answers whether or which rows exist, never their order.
fn unobserved_subquery(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
    let LogicalPlan::Subquery(Subquery {
        subquery,
        outer_ref_columns,
        spans,
    }) = plan
    else {
        return internal_err!("an expression's subquery is not a Subquery");
    };
    keep_observed_sorts(Arc::unwrap_or_clone(subquery), false)?.map_data(|query| {
        Ok(LogicalPlan::Subquery(Subquery {
            subquery: Arc::new(query),
            outer_ref_columns,
            spans,
        }))
    })
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_common::{Result, ScalarValue, Spans};
    use datafusion_expr::expr::{AggregateFunction, WindowFunction};
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::logical_plan::{
        DmlStatement, InsertOp, LogicalPlan, LogicalPlanBuilder, Subquery,
        TargetSelectRights, WriteOp,
    };
    use datafusion_expr::{
        AggregateUDF, ColumnarValue, Expr, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, SortExpr, Volatility, col, exists, in_subquery, lit, table_scan,
    };
    use datafusion_functions_aggregate::array_agg::array_agg_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::sum::sum_udaf;

    use super::OrderSensitiveSort;
    use crate::test::test_table_scan;
    use crate::{OptimizerContext, OptimizerRule};

    fn sorts(plan: &LogicalPlan) -> usize {
        let mut count = 0;
        plan.apply_with_subqueries(|node| {
            count += usize::from(matches!(node, LogicalPlan::Sort(_)));
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        count
    }

    /// `(SELECT a, b, c FROM test ORDER BY b DESC) AS s`.
    fn ordered_input() -> Result<LogicalPlanBuilder> {
        LogicalPlanBuilder::from(test_table_scan()?)
            .sort(vec![col("test.b").sort(false, true)])?
            .alias("s")
    }

    fn optimized(plan: LogicalPlan) -> Result<LogicalPlan> {
        Ok(OrderSensitiveSort::new()
            .rewrite(plan, &OptimizerContext::new())?
            .data)
    }

    /// The number of sorts left in `plan` once optimized, and the rule
    /// leaves that plan as it is.
    fn sorts_kept(plan: LogicalPlan) -> Result<usize> {
        let once = optimized(plan)?;
        let twice = OrderSensitiveSort::new().rewrite(once.clone(), &OptimizerContext::new())?;
        assert!(!twice.transformed, "the rule settles: {once}");
        Ok(sorts(&once))
    }

    fn aggregate_call(func: Arc<AggregateUDF>, order_by: Vec<SortExpr>) -> Expr {
        Expr::AggregateFunction(AggregateFunction::new_udf(
            func,
            vec![col("s.a")],
            false,
            None,
            order_by,
            None,
        ))
    }

    /// A volatile function of no argument, standing for `nextval('s')`.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Draw {
        signature: Signature,
    }

    impl ScalarUDFImpl for Draw {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "draw"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(4))))
        }
    }

    fn draw() -> Expr {
        ScalarUDF::new_from_impl(Draw {
            signature: Signature::exact(vec![], Volatility::Volatile),
        })
        .call(vec![])
    }

    #[test]
    fn the_result_order_is_kept_through_aliases_projections_and_filters() -> Result<()> {
        let plan = ordered_input()?
            .filter(col("s.a").gt(lit(1_u32)))?
            .project(vec![col("s.a")])?
            .alias("outer_alias")?
            .build()?;
        assert_eq!(sorts_kept(plan)?, 1);
        Ok(())
    }

    #[test]
    fn an_order_sensitive_aggregate_keeps_its_input_order() -> Result<()> {
        let plan = ordered_input()?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(array_agg_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(plan)?, 1);
        // Grouped, the input order still reaches each group.
        let grouped = ordered_input()?
            .aggregate(vec![col("s.c")], vec![aggregate_call(array_agg_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(grouped)?, 1);
        Ok(())
    }

    #[test]
    fn an_aggregate_with_its_own_order_or_insensitive_to_order_drops_it() -> Result<()> {
        for aggregate in [
            aggregate_call(array_agg_udaf(), vec![col("s.a").sort(true, false)]),
            aggregate_call(count_udaf(), vec![]),
            aggregate_call(sum_udaf(), vec![]),
        ] {
            let plan = ordered_input()?
                .aggregate(Vec::<Expr>::new(), vec![aggregate.clone()])?
                .build()?;
            assert_eq!(sorts_kept(plan)?, 0, "{aggregate}");
        }
        Ok(())
    }

    #[test]
    fn a_volatile_select_list_numbers_rows_in_input_order() -> Result<()> {
        let plan = ordered_input()?
            .project(vec![col("s.a"), draw().alias("n")])?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(plan)?, 1);
        let quiet = ordered_input()?
            .project(vec![col("s.a"), (col("s.a") + lit(1_u32)).alias("n")])?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(quiet)?, 0);
        Ok(())
    }

    #[test]
    fn a_window_a_limit_and_distinct_on_observe_their_input_order() -> Result<()> {
        let window = Expr::from(WindowFunction::new(count_udaf(), vec![col("s.a")]))
            .alias("w");
        let windowed = ordered_input()?
            .window(vec![window])?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(windowed)?, 1);
        let limited = ordered_input()?
            .limit(0, Some(2))?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(limited)?, 1);
        let skipped = ordered_input()?
            .limit(1, None)?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(skipped)?, 1);
        let distinct_on = ordered_input()?
            .distinct_on(vec![col("s.c")], vec![col("s.c"), col("s.a")], None)?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(distinct_on)?, 1);
        Ok(())
    }

    #[test]
    fn offset_zero_neither_keeps_nor_drops_an_order() -> Result<()> {
        let counted = ordered_input()?
            .limit(0, None)?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(count_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(counted)?, 0);
        let aggregated = ordered_input()?
            .limit(0, None)?
            .aggregate(Vec::<Expr>::new(), vec![aggregate_call(array_agg_udaf(), vec![])])?
            .build()?;
        assert_eq!(sorts_kept(aggregated)?, 1);
        let returned = ordered_input()?.limit(0, None)?.build()?;
        assert_eq!(sorts_kept(returned)?, 1);
        Ok(())
    }

    #[test]
    fn join_inputs_plain_distinct_and_an_outer_sort_drop_it() -> Result<()> {
        let other = table_scan(
            Some("u"),
            &Schema::new(vec![Field::new("x", DataType::UInt32, true)]),
            None,
        )?
        .sort(vec![col("u.x").sort(true, false)])?
        .build()?;
        let joined = ordered_input()?.cross_join(other)?.build()?;
        assert_eq!(sorts_kept(joined)?, 0);
        let distinct = ordered_input()?.project(vec![col("s.a")])?.distinct()?.build()?;
        assert_eq!(sorts_kept(distinct)?, 0);
        let resorted = ordered_input()?
            .sort(vec![col("s.a").sort(true, false)])?
            .build()?;
        assert_eq!(sorts_kept(resorted)?, 1);
        Ok(())
    }

    #[test]
    fn an_insert_assigns_in_input_order() -> Result<()> {
        let input = ordered_input()?.project(vec![col("s.a")])?.build()?;
        let target = Arc::new(LogicalTableSource::new(Arc::new(
            input.schema().as_arrow().clone(),
        )));
        let insert = LogicalPlan::Dml(DmlStatement::new(
            "target".into(),
            target,
            WriteOp::Insert(InsertOp::Append),
            Arc::new(input),
            TargetSelectRights::NotRequired,
        ));
        assert_eq!(sorts_kept(insert)?, 1);
        Ok(())
    }

    #[test]
    fn the_query_of_a_subquery_expression_is_unordered() -> Result<()> {
        let ordered_query = || -> Result<Arc<LogicalPlan>> {
            Ok(Arc::new(
                LogicalPlanBuilder::from(test_table_scan()?)
                    .sort(vec![col("test.b").sort(false, true)])?
                    .project(vec![col("test.a")])?
                    .build()?,
            ))
        };
        let outer = || test_table_scan().map(LogicalPlanBuilder::from);
        let in_list = outer()?
            .filter(in_subquery(col("test.a"), ordered_query()?))?
            .build()?;
        assert_eq!(sorts_kept(in_list)?, 0);
        let exists_plan = outer()?.filter(exists(ordered_query()?))?.build()?;
        assert_eq!(sorts_kept(exists_plan)?, 0);
        // The aggregate inside the subquery still reads its input in order.
        let aggregated = Arc::new(
            ordered_input()?
                .aggregate(
                    Vec::<Expr>::new(),
                    vec![aggregate_call(array_agg_udaf(), vec![])],
                )?
                .build()?,
        );
        let scalar = outer()?
            .project(vec![
                Expr::ScalarSubquery(Subquery {
                    subquery: aggregated,
                    outer_ref_columns: vec![],
                    spans: Spans::new(),
                })
                .alias("agg"),
            ])?
            .build()?;
        assert_eq!(sorts_kept(scalar)?, 1);
        Ok(())
    }
}
