// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements. See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership. The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License. You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied. See the License for the
// specific language governing permissions and limitations
// under the License.

//! Oracle KEEP selects the rows of an aggregate, not a row of its result.
//! Bind the aggregate normally, including any result conversion, then lift
//! its rank into a window below aggregation once the grouping keys are known.

use crate::planner::{PlannerContext, SqlToRel};
use crate::utils::{distinctly_named_calls, key_as_written};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, internal_err, not_impl_err, refusal_err};
use datafusion_expr::expr::WindowFunction;
use datafusion_expr::utils::{expr_as_column_expr, find_aggregate_exprs, find_window_exprs};
use datafusion_expr::{Expr, LogicalPlan, LogicalPlanBuilder, WindowFrame, lit};
use sqlparser::ast::{Expr as SQLExpr, OracleKeepRank};

// A name no SQL identifier can have. Only this filter's window reads the
// rows before aggregation; a user-written analytic call cannot do so.
const KEEP_RANK: &str = "\0keep_rank";

impl SqlToRel<'_> {
    pub(super) fn oracle_keep(
        &self,
        sql: &SQLExpr,
        schema: &DFSchema,
        context: &mut PlannerContext,
    ) -> Result<Expr> {
        let SQLExpr::OracleKeep {
            aggregate,
            rank,
            order_by,
            ..
        } = sql
        else {
            return internal_err!("expected a KEEP expression");
        };
        let SQLExpr::Function(function) = aggregate.as_ref() else {
            return internal_err!("expected a function before KEEP");
        };
        let name = self.normalized_function_name_parts(&function.name)?;
        if !name.last().is_some_and(|name| {
            matches!(
                name.to_ascii_lowercase().as_str(),
                "min" | "max" | "sum" | "avg" | "count" | "variance" | "stddev"
            )
        }) {
            return refusal_err!("42803", "invalid aggregate function before KEEP");
        }
        let call = self.sql_function_to_expr(function, schema, context)?;
        let mut order = self.order_by_to_sort_expr(order_by, schema, context, false, None)?;
        for (sort, written) in order.iter_mut().zip(order_by) {
            // Oracle orders nulls high. LAST reverses the complete ordering,
            // including explicit NULLS clauses on each individual key.
            sort.nulls_first = written.options.nulls_first.unwrap_or(!sort.asc);
            if matches!(rank, OracleKeepRank::Last) {
                sort.asc = !sort.asc;
                sort.nulls_first = !sort.nulls_first;
            }
        }
        let keys = order.iter().map(|sort| &sort.expr);
        if !find_aggregate_exprs(keys.clone()).is_empty()
            || !find_window_exprs(keys).is_empty()
            || !find_window_exprs([&call]).is_empty()
        {
            return refusal_err!("42803", "KEEP must read individual input rows");
        }
        let mut window = WindowFunction::new(self.find_window_func("dense_rank")?, vec![]);
        window.params.order_by = order;
        window.params.window_frame = WindowFrame::new(Some(false));
        let mut rank = Some(Expr::WindowFunction(Box::new(window)).alias(KEEP_RANK));
        let mut planned = call
            .transform_up(|expr| {
                let Expr::AggregateFunction(mut aggregate) = expr else {
                    return Ok(Transformed::no(expr));
                };
                let Some(rank) = rank.take() else {
                    return refusal_err!("42803", "KEEP requires a single aggregate");
                };
                if aggregate.params.filter.is_some() || !aggregate.params.order_by.is_empty() {
                    return refusal_err!(
                        "42601",
                        "KEEP cannot combine with FILTER or aggregate ORDER BY"
                    );
                }
                aggregate.params.filter = Some(Box::new(rank.eq(lit(1_i64))));
                Ok(Transformed::yes(Expr::AggregateFunction(aggregate)))
            })?
            .data;
        if rank.is_some() {
            return refusal_err!("42803", "KEEP requires an aggregate");
        }
        // Preserve the binder's result metadata, but name the whole expression.
        if let Expr::Alias(alias) = &mut planned {
            alias.name = sql.to_string();
            Ok(planned)
        } else {
            Ok(planned.alias(sql.to_string()))
        }
    }
}

pub(crate) fn has_output_window(expr: &Expr) -> Result<bool> {
    let mut found = false;
    expr.apply(|node| match node {
        Expr::Alias(alias) if alias.name == KEEP_RANK => Ok(TreeNodeRecursion::Jump),
        Expr::WindowFunction(_) => {
            found = true;
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(found)
}

/// One partition per SQL group, one window per distinct ordering. Filters
/// remain local to each call so ordinary aggregates still see every row.
pub(crate) fn rank_keep_inputs(
    input: LogicalPlan,
    keys: &[Expr],
    calls: &mut [Expr],
) -> Result<LogicalPlan> {
    let mut windows = Vec::new();
    let mut uses = Vec::new();
    for call in calls {
        let Expr::AggregateFunction(aggregate) = call else {
            continue;
        };
        let Some(Expr::BinaryExpr(filter)) = aggregate.params.filter.as_deref_mut() else {
            continue;
        };
        let Expr::Alias(alias) = filter.left.as_mut() else {
            continue;
        };
        if alias.name != KEEP_RANK {
            continue;
        }
        if keys.iter().any(|key| matches!(key, Expr::GroupingSet(_))) {
            return not_impl_err!("KEEP with multiple grouping sets");
        }
        let Expr::WindowFunction(window) = alias.expr.as_mut() else {
            return internal_err!("KEEP rank is not a window");
        };
        window.params.partition_by = keys.iter().map(key_as_written).cloned().collect();
        let index = windows
            .iter()
            .position(|w| w == alias.expr.as_ref())
            .unwrap_or_else(|| {
                windows.push(std::mem::take(alias.expr.as_mut()));
                windows.len() - 1
            });
        uses.push((&mut filter.left, index));
    }
    if windows.is_empty() {
        return Ok(input);
    }
    let outputs = distinctly_named_calls(&windows);
    for (rank, index) in uses {
        **rank = expr_as_column_expr(&outputs[index], &input)?;
    }
    LogicalPlanBuilder::window_plan(input, outputs)
}
