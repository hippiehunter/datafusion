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

use std::borrow::Cow;
use std::sync::Arc;

use crate::cte::under_with_list;
use crate::locking::plan_locking_level;
use crate::outer_aggregates::columns_read_by_subqueries;
use crate::planner::{PlannerContext, RowLimitingBound, RowLimitingTies, SqlToRel};

use crate::expr::PositionClause;
use crate::stack::StackGuard;
use crate::utils::convert_parser_span;
use arrow::datatypes::DataType;
use datafusion_common::descent::check_descent;
use datafusion_common::error::sqlstate_datafusion_err_with_detail;
use datafusion_common::{
    DFSchema, DataFusionError, Diagnostic, Result, ScalarValue, not_impl_err, plan_err,
    sqlstate_datafusion_err,
};
use datafusion_common::{refusal_datafusion_err, refusal_err};
use datafusion_expr::expr::{Sort, WindowFunction, WindowFunctionParams};

use datafusion_expr::{
    Distinct, Expr, LogicalPlan, LogicalPlanBuilder, Projection, WindowFrame,
    WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition, cast, lit,
};
use sqlparser::ast::{
    Expr as SQLExpr, Fetch, Ident, LimitClause, LimitValue, ObjectName, OrderBy,
    OrderByExpr, OrderByKind, Query, SetExpr, Spanned,
};
use sqlparser::tokenizer::Span;

/// The row count a LIMIT or FETCH clause names.
#[derive(Debug, Clone, Copy)]
enum RowCount<'a> {
    /// `LIMIT ALL`
    All,
    Expr(&'a SQLExpr),
}

impl<'a> From<&'a LimitValue> for RowCount<'a> {
    fn from(value: &'a LimitValue) -> Self {
        match value {
            LimitValue::All(_) => RowCount::All,
            LimitValue::Expr(expr) => RowCount::Expr(expr),
        }
    }
}

/// Internal representation of limit/offset with WITH TIES support
#[derive(Debug, Clone, Copy)]
struct LimitInfo<'a> {
    limit: Option<RowCount<'a>>,
    offset: Option<&'a SQLExpr>,
    limit_by: &'a [SQLExpr],
    with_ties: bool,
    /// If true, the limit value represents a percentage of total rows
    is_percent: bool,
    /// `FETCH APPROX[IMATE]` ([`datafusion_expr::Limit::approximate`]).
    approximate: bool,
    /// `FETCH FIRST ROW ONLY` names no row count, which the standard defines
    /// as one row.
    implicit_single_row: bool,
}

/// What an analytic row limit keeps after its offset, as a value computed
/// once per execution.
enum AnalyticBound {
    /// `FETCH FIRST p PERCENT`: the percentage `p` of every row.
    Percent(Expr),
    /// `FETCH FIRST c ROWS WITH TIES` read as Oracle reads it: the count `c`.
    Rows(Expr),
}

/// The sort expressions of the Sort that orders `plan`'s rows, with how many
/// projections lie above it (a sort key the select list does not output is
/// projected away above the sort). `None` when no Sort orders them.
fn sorted_beneath_projections(plan: &LogicalPlan) -> Option<(usize, Vec<Sort>)> {
    match plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => Some((0, sort.expr.clone())),
        LogicalPlan::Projection(projection) => {
            sorted_beneath_projections(&projection.input)
                .map(|(depth, order_by)| (depth + 1, order_by))
        }
        _ => None,
    }
}

impl SqlToRel<'_> {
    /// Generate a logical plan while borrowing a parsed query document.
    pub(crate) fn query_to_plan_ref(
        &self,
        query: &Query,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        check_descent()?;
        self.refuse_select_into(&query.body, true)?;
        // Whether this query's body resolves its select list's untyped
        // values; the queries of its WITH clause each resolve their own.
        let resolve_unknowns = outer_planner_context.take_resolve_unknowns();
        // Each query has its own planner context, including CTEs that are visible within that query.
        // It also inherits the CTEs from the outer query by cloning the outer planner context.
        let mut query_plan_context = outer_planner_context.clone();
        let planner_context = &mut query_plan_context;
        // A `(+)` of an enclosing WHERE conjunct marks nothing in a query
        // nested in it.
        planner_context.replace_outer_join_marks(None);
        // Nor do the FROM items an enclosing MODEL query block hides from
        // its select list and ORDER BY hide anything from a nested query,
        // whose own FROM items its names reach first.
        planner_context.set_model_block_relations(Arc::from([]));
        // Each query level completes the row sublinks it keeps itself.
        planner_context.set_keeps_row_sublinks(false);

        // Combine FETCH clause with LIMIT/OFFSET handling
        let limit_info = self.combine_limit_and_fetch(
            query.limit_clause.as_deref(),
            query.fetch.as_deref(),
        )?;

        let with_items = match query.with.as_deref() {
            Some(with) => self.plan_with_clause_ref(with, planner_context)?,
            None => Vec::new(),
        };
        planner_context.set_resolve_unknowns(resolve_unknowns);

        let plan = match query.body.as_ref() {
            SetExpr::Select(select) => {
                let plan = self.select_to_plan_ref(
                    select.as_ref(),
                    query.order_by.as_ref(),
                    planner_context,
                )?;
                let plan = self.limit(
                    plan,
                    limit_info,
                    query.order_by.is_some(),
                    planner_context,
                )?;
                let plan = self.apply_query_locks(plan, query, planner_context)?;
                self.plan_locking_level(plan, query)
            }
            other => {
                // The functions called from `set_expr_to_plan_ref()` need more than 128KB
                // stack in debug builds as investigated in:
                // https://github.com/apache/datafusion/pull/13310#discussion_r1836813902
                let plan = {
                    // scope for dropping _guard
                    let _guard = StackGuard::new(256 * 1024);
                    self.set_expr_to_plan_ref(other, planner_context)
                }?;
                let oby_exprs = to_order_by_exprs(query.order_by.as_ref())?;
                self.check_set_operation_order_by(
                    &oby_exprs,
                    plan.schema().fields().len(),
                )?;
                self.check_set_operation_names(&oby_exprs, other, &plan)?;
                let order_by_rex = self.order_by_to_sort_expr(
                    oby_exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                let plan = self.order_by(plan, order_by_rex, None)?;
                let plan = self.limit(
                    plan,
                    limit_info,
                    query.order_by.is_some(),
                    planner_context,
                )?;
                let plan = self.apply_query_locks(plan, query, planner_context)?;
                self.plan_locking_level(plan, query)
            }
        };
        // An aggregate this query handed to a query around it reaches that
        // query through the context this query was planned from.
        outer_planner_context.adopt_outer_level_aggregates(&mut query_plan_context);
        let plan = under_with_list(query.with.as_deref(), with_items, plan?);
        outer_planner_context.read_hidden_columns(plan)
    }

    /// Refuse an ORDER BY item of a set operation that is neither a
    /// select-list position nor a name: the operation's rows have only its
    /// output columns, so an expression over them is Oracle's ORA-01785
    /// and PostgreSQL's 0A000.
    fn check_set_operation_order_by(
        &self,
        items: &[OrderByExpr],
        width: usize,
    ) -> Result<()> {
        let positions =
            self.select_list_positions(items, PositionClause::OrderBy, width)?;
        for (item, position) in items.iter().zip(positions) {
            let mut expr = &item.expr;
            while let SQLExpr::Nested(inner, _) = expr {
                expr = inner;
            }
            if position.is_some()
                || matches!(
                    expr,
                    SQLExpr::Identifier(_) | SQLExpr::CompoundIdentifier(_)
                )
            {
                continue;
            }
            return Err(if self.context_provider.oracle_select_list_positions() {
                sqlstate_datafusion_err(
                    "42P10",
                    "ORA-01785: ORDER BY item must be the number of a SELECT-list expression",
                )
            } else {
                sqlstate_datafusion_err_with_detail(
                    "0A000",
                    "invalid UNION/INTERSECT/EXCEPT ORDER BY clause",
                    "Only result column names can be used, not expressions or functions.",
                )
            });
        }
        Ok(())
    }

    /// Check a query level that carries a locking clause, as PostgreSQL's
    /// `CheckSelectLocking` does, and plan the junk columns its row-lock
    /// operator rechecks a refreshed row with.
    fn plan_locking_level(
        &self,
        plan: LogicalPlan,
        query: &Query,
    ) -> Result<LogicalPlan> {
        let Some(lock) = query.locks.first() else {
            return Ok(plan);
        };
        plan_locking_level(
            plan,
            query,
            lock.lock_type,
            self.context_provider.plans_definitions_as_written(),
        )
    }

    /// Combines FETCH clause with LIMIT/OFFSET into a single LimitInfo.
    ///
    /// SQL allows two syntaxes for limiting results:
    /// - `LIMIT n [OFFSET m]` (MySQL/PostgreSQL style)
    /// - `[OFFSET m ROWS] FETCH FIRST n ROWS ONLY` (SQL standard)
    ///
    /// This method converts FETCH to the internal LimitInfo representation.
    fn combine_limit_and_fetch<'a>(
        &self,
        limit_clause: Option<&'a LimitClause>,
        fetch: Option<&'a Fetch>,
    ) -> Result<LimitInfo<'a>> {
        let Some(fetch) = fetch else {
            return self.limit_info_from_clause(limit_clause, false, false, false);
        };

        // Extract the fetch quantity (number of rows to return) and with_ties flag
        // Note: For FETCH PERCENT, the quantity represents a percentage value
        let fetch_quantity = fetch.quantity.as_ref();
        let with_ties = fetch.with_ties;
        let is_percent = fetch.percent;
        let approximate = fetch.approximate;

        // Handle combination with existing LIMIT clause
        let limit_clause = match limit_clause {
            None => {
                // Only FETCH, no LIMIT/OFFSET
                // Convert FETCH to LimitClause
                fetch_quantity
                    .map(|quantity| (Some(RowCount::Expr(quantity)), None, &[][..]))
            }
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => {
                // OFFSET ... FETCH ... combination
                if limit.is_some() {
                    return not_impl_err!(
                        "Cannot use both LIMIT and FETCH clauses in the same query"
                    );
                }
                // OFFSET with FETCH - combine them
                match fetch_quantity {
                    Some(quantity) => Some((
                        Some(RowCount::Expr(quantity)),
                        offset.as_ref().map(|offset| &offset.value),
                        limit_by.as_slice(),
                    )),
                    None => {
                        // OFFSET with FETCH FIRST ROWS ONLY (no quantity)
                        // Keep offset but no limit
                        if offset.is_some() || !limit_by.is_empty() {
                            Some((
                                None,
                                offset.as_ref().map(|offset| &offset.value),
                                limit_by.as_slice(),
                            ))
                        } else {
                            None
                        }
                    }
                }
            }
            Some(LimitClause::OffsetCommaLimit { .. }) => {
                // This is the "OFFSET n, LIMIT m" syntax which conflicts with FETCH
                return not_impl_err!(
                    "Cannot use both LIMIT and FETCH clauses in the same query"
                );
            }
        };

        let (limit, offset, limit_by) = limit_clause.unwrap_or((None, None, &[]));
        Ok(LimitInfo {
            limit,
            offset,
            limit_by,
            with_ties,
            is_percent,
            approximate,
            implicit_single_row: fetch_quantity.is_none(),
        })
    }

    fn limit_info_from_clause<'a>(
        &self,
        limit_clause: Option<&'a LimitClause>,
        with_ties: bool,
        is_percent: bool,
        approximate: bool,
    ) -> Result<LimitInfo<'a>> {
        let (limit, offset, limit_by) = match limit_clause {
            None => (None, None, &[][..]),
            Some(LimitClause::LimitOffset {
                limit,
                offset,
                limit_by,
            }) => (
                limit.as_ref().map(RowCount::from),
                offset.as_ref().map(|offset| &offset.value),
                limit_by.as_slice(),
            ),
            Some(LimitClause::OffsetCommaLimit { offset, limit }) => {
                (Some(RowCount::Expr(limit)), Some(offset), &[][..])
            }
        };
        Ok(LimitInfo {
            limit,
            offset,
            limit_by,
            with_ties,
            is_percent,
            approximate,
            implicit_single_row: false,
        })
    }

    /// Wrap a plan in a limit. `ordered` tells whether the query has an
    /// ORDER BY, which a `WITH TIES` limit compares rows by. The ordered plan
    /// is not always a `Sort`: a sort key the select list does not output is
    /// projected away above the sort.
    fn limit(
        &self,
        input: LogicalPlan,
        limit_info: LimitInfo<'_>,
        ordered: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let LimitInfo {
            limit,
            offset,
            limit_by,
            with_ties,
            is_percent,
            approximate,
            implicit_single_row,
        } = limit_info;

        // Without an ORDER BY no rows tie: Oracle keeps the count of rows
        // the clause names, PostgreSQL refuses the clause.
        let ties = self.context_provider.row_limiting_ties();
        if with_ties && !ordered && ties == RowLimitingTies::LastKeptRow {
            return Err(sqlstate_datafusion_err(
                "42601",
                "WITH TIES cannot be specified without ORDER BY clause",
            ));
        }
        let with_ties = with_ties && ordered;
        let ranked_ties = with_ties && ties == RowLimitingTies::RankWithinBound;

        if limit.is_none()
            && !implicit_single_row
            && offset.is_none()
            && limit_by.is_empty()
        {
            return Ok(input);
        }

        let empty_schema = DFSchema::empty();

        // Each count as the dialect reads it; a percentage is not a count.
        let skip = offset
            .map(|o| {
                let count = self.sql_to_expr_ref(o, &empty_schema, planner_context)?;
                self.context_provider
                    .plan_row_limiting_count(count, RowLimitingBound::Offset)
            })
            .transpose()?;

        let fetch = match limit {
            Some(RowCount::Expr(expr)) => {
                let count = self.sql_to_expr_ref(expr, &empty_schema, planner_context)?;
                Some(if is_percent {
                    count
                } else {
                    self.context_provider.plan_row_limiting_count(
                        count,
                        if ranked_ties {
                            RowLimitingBound::TiedRows
                        } else {
                            RowLimitingBound::Rows
                        },
                    )?
                })
            }
            // `LIMIT ALL` is a LIMIT clause that bounds nothing; PostgreSQL
            // plans it as `LIMIT NULL`.
            Some(RowCount::All) => Some(Expr::Literal(ScalarValue::Null, None)),
            // `FETCH FIRST ROW ONLY` spells a row count of one.
            None if implicit_single_row => {
                Some(Expr::Literal(ScalarValue::Int64(Some(1)), None))
            }
            None => None,
        };
        // PostgreSQL's transformLimitClause: a WITH TIES count written as
        // NULL cannot say how many rows tie.
        if with_ties && matches!(&fetch, Some(Expr::Literal(value, _)) if value.is_null())
        {
            return Err(sqlstate_datafusion_err(
                "2201W",
                "row count cannot be null in FETCH FIRST ... WITH TIES clause",
            ));
        }

        if is_percent {
            let Some(percent) = fetch else {
                return refusal_err!(
                    "42601",
                    "FETCH FIRST ... PERCENT names no percentage"
                );
            };
            return self.analytic_row_limit(
                input,
                skip,
                AnalyticBound::Percent(percent),
                with_ties,
            );
        }
        if ranked_ties {
            let Some(count) = fetch else {
                return refusal_err!(
                    "42601",
                    "FETCH FIRST ... WITH TIES names no row count"
                );
            };
            return self.analytic_row_limit(
                input,
                skip,
                AnalyticBound::Rows(count),
                true,
            );
        }

        let limit_by_exprs = limit_by
            .iter()
            .map(|e| self.sql_to_expr_ref(e, &empty_schema, planner_context))
            .collect::<Result<Vec<_>>>()?;

        if !limit_by_exprs.is_empty() {
            return not_impl_err!("LIMIT BY clause is not supported yet");
        }

        if skip.is_none() && fetch.is_none() {
            return Ok(input);
        }

        LogicalPlanBuilder::from(input)
            .row_limit(skip, fetch, with_ties, approximate)?
            .build()
    }

    /// Oracle's row-limiting clause as Oracle defines it, over analytic
    /// functions of the ordered result: a row is kept when its `ROW_NUMBER()`
    /// exceeds the offset `o` and its `ROW_NUMBER()` (its `RANK()` with ties)
    /// is at most `o` plus what the clause keeps. For
    /// `FETCH FIRST p PERCENT` that is `CEIL(p * COUNT(*) / 100)`, a share of
    /// every row before the offset, so a negative or NULL percentage keeps no
    /// row; written without `CEIL`, `n <= o + CEIL(x)` holds for a whole `n`
    /// exactly when `(n - o - 1) * 100 < p * COUNT(*)`. For
    /// `FETCH FIRST c ROWS WITH TIES` it is the count `c` as the dialect reads
    /// it ([`RowLimitingBound::TiedRows`]): the rest of a tie group the offset
    /// splits is kept for a count of zero.
    ///
    /// One pass over `input`, as Oracle plans it: a Window over the sorted
    /// rows computes the analytic values, a Filter keeps the rows, and a Sort on
    /// the row number restores the order before the projections above the
    /// sort, which drop the analytic columns.
    fn analytic_row_limit(
        &self,
        input: LogicalPlan,
        skip: Option<Expr>,
        kept: AnalyticBound,
        with_ties: bool,
    ) -> Result<LogicalPlan> {
        const COUNT: &str = "__row_limit_count";
        const ROW_NUMBER: &str = "__row_limit_row_number";
        const RANK: &str = "__row_limit_rank";

        let (depth, order_by) =
            sorted_beneath_projections(&input).unwrap_or((0, Vec::new()));
        let mut projections = Vec::with_capacity(depth);
        let mut sorted = input;
        for _ in 0..depth {
            let LogicalPlan::Projection(projection) = sorted else {
                return plan_err!("a row limit lost the projection above its sort");
            };
            sorted = Arc::unwrap_or_clone(Arc::clone(&projection.input));
            projections.push(projection);
        }
        let columns = sorted
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();

        let window_function = |name: &str| {
            self.context_provider
                .get_window_meta(name)
                .map(WindowFunctionDefinition::WindowUDF)
                .ok_or_else(|| {
                    datafusion_common::plan_datafusion_err!(
                        "a row limit needs the window function {name}"
                    )
                })
        };
        let analytic =
            |fun: WindowFunctionDefinition, args: Vec<Expr>, window_frame, name: &str| {
                Expr::WindowFunction(Box::new(WindowFunction {
                    fun,
                    params: WindowFunctionParams {
                        args,
                        partition_by: Vec::new(),
                        order_by: order_by.clone(),
                        window_frame,
                        filter: None,
                        null_treatment: None,
                        distinct: false,
                        window_reference: None,
                    },
                }))
                .alias(name)
            };
        let (percent, kept) = match kept {
            AnalyticBound::Percent(value) => (true, value),
            AnalyticBound::Rows(value) => (false, value),
        };
        let ranking_frame = || WindowFrame::new((!order_by.is_empty()).then_some(false));
        let mut analytics = vec![analytic(
            window_function("row_number")?,
            Vec::new(),
            ranking_frame(),
            ROW_NUMBER,
        )];
        if with_ties {
            analytics.push(analytic(
                window_function("rank")?,
                Vec::new(),
                ranking_frame(),
                RANK,
            ));
        }
        if percent {
            let count = self
                .context_provider
                .get_aggregate_meta("count")
                .map(WindowFunctionDefinition::AggregateUDF)
                .ok_or_else(|| {
                    datafusion_common::plan_datafusion_err!("FETCH PERCENT needs COUNT")
                })?;
            analytics.push(analytic(
                count,
                vec![lit(1_i64)],
                WindowFrame::new_bounds(
                    WindowFrameUnits::Rows,
                    WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                    WindowFrameBound::Following(ScalarValue::UInt64(None)),
                ),
                COUNT,
            ));
        }

        // Oracle refuses an offset or a share whose value can change from
        // one evaluation to the next (ORA-62550); every other one has one
        // value per execution, which the filter reads in place.
        if skip.as_ref().is_some_and(Expr::is_volatile) || kept.is_volatile() {
            return Err(sqlstate_datafusion_err(
                "GL550",
                "Invalid SQL ROW LIMITING expression was specified.",
            ));
        }
        let float = |expr: Expr| cast(expr, DataType::Float64);
        let column =
            |name: &str| Expr::Column(datafusion_common::Column::from_name(name));
        let offset = skip.map_or_else(|| lit(0_f64), float);
        let kept = float(kept);
        let bound = float(column(if with_ties { RANK } else { ROW_NUMBER }));
        let after_offset = float(column(ROW_NUMBER)).gt(offset.clone());
        let within = if percent {
            ((bound - offset - lit(1_f64)) * lit(100_f64)).lt(float(column(COUNT)) * kept)
        } else {
            bound.lt_eq(offset + kept)
        };

        let mut plan = LogicalPlanBuilder::from(sorted)
            .window(analytics)?
            .filter(after_offset.and(within))?
            .sort(vec![column(ROW_NUMBER).sort(true, false)])?
            .build()?;
        if projections.is_empty() {
            plan = LogicalPlanBuilder::from(plan).project(columns)?.build()?;
        }
        for projection in projections.into_iter().rev() {
            plan = LogicalPlan::Projection(Projection::try_new_with_schema(
                projection.expr,
                Arc::new(plan),
                projection.schema,
            )?);
        }
        Ok(plan)
    }

    /// Wrap the logical in a sort. `rows` has the columns the select list of
    /// `plan` is computed from, which a subquery of a key reads as those of
    /// the query around it; the ones `plan` does not output are carried to
    /// the sort beside them.
    pub(super) fn order_by(
        &self,
        plan: LogicalPlan,
        order_by: Vec<Sort>,
        rows: Option<&DFSchema>,
    ) -> Result<LogicalPlan> {
        if order_by.is_empty() {
            return Ok(plan);
        }
        let order_by = without_repeated_sort_keys(order_by);

        if let LogicalPlan::Distinct(Distinct::On(ref distinct_on)) = plan {
            // In case of `DISTINCT ON` we must capture the sort expressions since during the plan
            // optimization we're effectively doing a `first_value` aggregation according to them.
            let distinct_on = distinct_on.clone().with_sort_expr(order_by)?;
            Ok(LogicalPlan::Distinct(Distinct::On(distinct_on)))
        } else {
            let mut read = Vec::new();
            if let Some(rows) = rows {
                for key in &order_by {
                    read.extend(columns_read_by_subqueries(&key.expr, rows)?);
                }
            }
            LogicalPlanBuilder::from(plan)
                .sort_with_subquery_reads(order_by, read)?
                .build()
        }
    }

    /// Refuse an `INTO` that names a table in a SELECT block of `body`. The
    /// one that creates a table belongs to a whole statement, whose first
    /// block it is written in, and the parser reads it as part of the
    /// statement ([`sqlparser::ast::CreateTable::select_into`]); one that is
    /// still in a block is in a query inside a statement, or in a block of a
    /// set operation after the `first`.
    fn refuse_select_into(&self, mut body: &SetExpr, first: bool) -> Result<()> {
        // A chain of set operations nests to the left, as deep as it is long.
        let mut later_blocks = Vec::new();
        let into = loop {
            match body {
                SetExpr::Select(select) | SetExpr::OracleModel { select, .. } => {
                    break select.into.as_ref();
                }
                SetExpr::Query(query) => body = &query.body,
                SetExpr::SetOperation { left, right, .. } => {
                    later_blocks.push(right);
                    body = left;
                }
                _ => break None,
            }
        };
        let Some(into) = into else {
            return later_blocks
                .into_iter()
                .rev()
                .try_for_each(|block| self.refuse_select_into(block, false));
        };
        Err(if self.context_provider.oracle_select_list_positions() {
            refusal_at(&into.name, "ORA-01744: inappropriate INTO")
        } else if first {
            select_into_refusal(&into.name)
        } else {
            refusal_at(
                &into.name,
                "INTO is only allowed on first SELECT of UNION/INTERSECT/EXCEPT",
            )
        })
    }
}

/// PostgreSQL's refusal of a `SELECT ... INTO` the table `name` written where
/// no table may be created: in a query inside a statement, or as a statement
/// of a rule or of a `BEGIN ATOMIC` body.
pub fn select_into_refusal(name: &ObjectName) -> DataFusionError {
    refusal_at(name, "SELECT ... INTO is not allowed here")
}

/// The syntax error `refusal`, at `name`.
fn refusal_at(name: &ObjectName, refusal: &str) -> DataFusionError {
    let diagnostic = Diagnostic::new_error(refusal, convert_parser_span(name.span()));
    refusal_datafusion_err!("42601", "{refusal}"; diagnostic = diagnostic)
}

/// The sort keys of an ORDER BY with each key whose expression an earlier key
/// already sorts by dropped, whatever its direction or NULLS placement. Rows
/// that tie on the earlier key tie on the repeat too, so it never orders
/// anything; PostgreSQL's analysis drops it (`addTargetToSortList`).
pub(crate) fn without_repeated_sort_keys(order_by: Vec<Sort>) -> Vec<Sort> {
    let mut kept: Vec<Sort> = Vec::with_capacity(order_by.len());
    for sort in order_by {
        if !kept.iter().any(|earlier| earlier.expr == sort.expr) {
            kept.push(sort);
        }
    }
    kept
}

/// Returns the order by expressions from the query.
fn to_order_by_exprs(order_by: Option<&OrderBy>) -> Result<Cow<'_, [OrderByExpr]>> {
    to_order_by_exprs_with_select(order_by, None)
}

/// Returns the order by expressions from the query with the select expressions.
pub(crate) fn to_order_by_exprs_with_select<'a>(
    order_by: Option<&'a OrderBy>,
    select_exprs: Option<&Vec<Expr>>,
) -> Result<Cow<'a, [OrderByExpr]>> {
    let Some(OrderBy { kind, interpolate }) = order_by else {
        // If no order by, return an empty array.
        return Ok(Cow::Borrowed(&[]));
    };
    if let Some(_interpolate) = interpolate {
        return not_impl_err!("ORDER BY INTERPOLATE is not supported");
    }
    match kind {
        OrderByKind::All(order_by_options) => {
            let Some(exprs) = select_exprs else {
                return Ok(Cow::Borrowed(&[]));
            };
            let order_by_exprs = exprs
                .iter()
                .map(|select_expr| match select_expr {
                    Expr::Column(column) => Ok(OrderByExpr {
                        expr: SQLExpr::Identifier(Ident {
                            value: column.name.clone(),
                            quote_style: None,
                            span: Span::empty(),
                        }),
                        options: *order_by_options,
                        with_fill: None,
                        using: None,
                    }),
                    // The current ORDER BY ALL expansion accepts column expressions only.
                    _ => not_impl_err!(
                        "ORDER BY ALL is not supported for non-column expressions"
                    ),
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Cow::Owned(order_by_exprs))
        }
        OrderByKind::Expressions(order_by_exprs) => Ok(Cow::Borrowed(order_by_exprs)),
        // A hierarchical query block orders its siblings itself; every
        // other ORDER SIBLINGS BY is Oracle's error.
        OrderByKind::Siblings(_) => Err(sqlstate_datafusion_err(
            "42601",
            "ORA-30929: ORDER SIBLINGS BY clause not allowed here",
        )),
    }
}
