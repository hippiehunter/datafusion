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
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::cte::under_with_list;
use crate::locking::plan_locking_level;
use crate::planner::{PlannerContext, SqlToRel};

use crate::stack::StackGuard;
use datafusion_common::{
    Constraints, DFSchema, Result, ScalarValue, not_impl_err, plan_err,
    sqlstate_datafusion_err,
};
use arrow::datatypes::DataType;
use datafusion_expr::expr::{Sort, WindowFunction, WindowFunctionParams};

use datafusion_expr::{
    CreateMemoryTable, CreateMemoryTableSpec, DdlStatement, Distinct, Expr, LogicalPlan,
    LogicalPlanBuilder, Projection, WindowFrame, WindowFrameBound, WindowFrameUnits,
    WindowFunctionDefinition, cast, lit,
};
use sqlparser::ast::{
    Expr as SQLExpr, Fetch, Ident, LimitClause, LimitValue, OrderBy, OrderByExpr,
    OrderByKind, Query, SelectInto, SelectItem, SetExpr,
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

/// The sort expressions of the Sort that orders `plan`'s rows, with how many
/// projections lie above it (a sort key the select list does not output is
/// projected away above the sort). `None` when no Sort orders them.
fn sorted_beneath_projections(plan: &LogicalPlan) -> Option<(usize, Vec<Sort>)> {
    match plan {
        LogicalPlan::Sort(sort) if sort.fetch.is_none() => Some((0, sort.expr.clone())),
        LogicalPlan::Projection(projection) => sorted_beneath_projections(&projection.input)
            .map(|(depth, order_by)| (depth + 1, order_by)),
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
        // Whether this query's body resolves its select list's untyped
        // values; the queries of its WITH clause each resolve their own.
        let resolve_unknowns = outer_planner_context.take_resolve_unknowns();
        // Each query has its own planner context, including CTEs that are visible within that query.
        // It also inherits the CTEs from the outer query by cloning the outer planner context.
        let mut query_plan_context = outer_planner_context.clone();
        let planner_context = &mut query_plan_context;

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
                let plan = self.plan_locking_level(plan, query)?;
                // Process the `SELECT INTO` after `LIMIT`.
                self.select_into_ref(plan, &select.projection, select.into.as_ref())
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
                let order_by_rex = self.order_by_to_sort_expr(
                    oby_exprs,
                    plan.schema(),
                    planner_context,
                    true,
                    None,
                )?;
                let plan = self.order_by(plan, order_by_rex)?;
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
        Ok(under_with_list(query.with.as_deref(), with_items, plan?))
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

        if with_ties && !ordered {
            return plan_err!("FETCH WITH TIES requires an ORDER BY clause");
        }

        if limit.is_none()
            && !implicit_single_row
            && offset.is_none()
            && limit_by.is_empty()
        {
            return Ok(input);
        }

        let empty_schema = DFSchema::empty();

        let skip = offset
            .map(|o| self.sql_to_expr_ref(o, &empty_schema, planner_context))
            .transpose()?;

        let fetch = match limit {
            Some(RowCount::Expr(expr)) => {
                Some(self.sql_to_expr_ref(expr, &empty_schema, planner_context)?)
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
                return plan_err!("FETCH FIRST ... PERCENT names no percentage");
            };
            return self.percent_limit(input, skip, percent, with_ties);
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

    /// `[OFFSET o ROWS] FETCH FIRST p PERCENT ROWS { ONLY | WITH TIES }`, as
    /// Oracle defines its row-limiting clause, over analytic functions of the
    /// ordered result: a row is kept when its `ROW_NUMBER()` exceeds `o` and
    /// its `ROW_NUMBER()` (its `RANK()` with ties) is at most
    /// `o + CEIL(p * COUNT(*) / 100)`. The percentage is of every row, before
    /// the offset; a negative or NULL percentage keeps no row. Written without
    /// `CEIL`: `n <= o + CEIL(x)` holds for a whole `n` exactly when
    /// `(n - o - 1) * 100 < p * COUNT(*)`.
    ///
    /// One pass over `input`: a Window over the sorted rows computes the three
    /// analytic values, a Filter keeps the rows, and a Sort on the row number
    /// restores the order before the projections above the sort, which drop
    /// the analytic columns.
    fn percent_limit(
        &self,
        input: LogicalPlan,
        skip: Option<Expr>,
        percent: Expr,
        with_ties: bool,
    ) -> Result<LogicalPlan> {
        const COUNT: &str = "__fetch_percent_count";
        const ROW_NUMBER: &str = "__fetch_percent_row_number";
        const RANK: &str = "__fetch_percent_rank";

        let (depth, order_by) = sorted_beneath_projections(&input).unwrap_or((0, Vec::new()));
        let mut projections = Vec::with_capacity(depth);
        let mut sorted = input;
        for _ in 0..depth {
            let LogicalPlan::Projection(projection) = sorted else {
                return plan_err!("FETCH PERCENT lost the projection above its sort");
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
                        "FETCH PERCENT needs the window function {name}"
                    )
                })
        };
        let analytic = |fun: WindowFunctionDefinition, args: Vec<Expr>, window_frame, name: &str| {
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
        let ranking_frame = || WindowFrame::new((!order_by.is_empty()).then_some(false));
        let count = self
            .context_provider
            .get_aggregate_meta("count")
            .map(WindowFunctionDefinition::AggregateUDF)
            .ok_or_else(|| {
                datafusion_common::plan_datafusion_err!("FETCH PERCENT needs COUNT")
            })?;
        let mut analytics = vec![
            analytic(
                count,
                vec![lit(1_i64)],
                WindowFrame::new_bounds(
                    WindowFrameUnits::Rows,
                    WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                    WindowFrameBound::Following(ScalarValue::UInt64(None)),
                ),
                COUNT,
            ),
            analytic(window_function("row_number")?, Vec::new(), ranking_frame(), ROW_NUMBER),
        ];
        if with_ties {
            analytics.push(analytic(window_function("rank")?, Vec::new(), ranking_frame(), RANK));
        }

        let float = |expr: Expr| cast(expr, DataType::Float64);
        let column = |name: &str| Expr::Column(datafusion_common::Column::from_name(name));
        let offset = skip.map_or_else(|| lit(0_f64), float);
        let bound = if with_ties { RANK } else { ROW_NUMBER };
        let after_offset = float(column(ROW_NUMBER)).gt(offset.clone());
        let within_percent = ((float(column(bound)) - offset - lit(1_f64)) * lit(100_f64))
            .lt(float(column(COUNT)) * float(percent));

        let mut plan = LogicalPlanBuilder::from(sorted)
            .window(analytics)?
            .filter(after_offset.and(within_percent))?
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

    /// Wrap the logical in a sort
    pub(super) fn order_by(
        &self,
        plan: LogicalPlan,
        order_by: Vec<Sort>,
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
            LogicalPlanBuilder::from(plan).sort(order_by)?.build()
        }
    }

    /// A `SELECT INTO` creates a table from the query `projection` names.
    fn select_into_ref(
        &self,
        plan: LogicalPlan,
        projection: &[SelectItem],
        select_into: Option<&SelectInto>,
    ) -> Result<LogicalPlan> {
        match select_into {
            Some(into) => Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                CreateMemoryTable::new(
                    CreateMemoryTableSpec {
                        name: self.object_name_to_table_reference(into.name.clone())?,
                        constraints: Constraints::default(),
                        if_not_exists: false,
                        or_replace: false,
                        temporary: false,
                        column_defaults: vec![],
                        generated_expressions: vec![],
                        storage_parameters: BTreeMap::new(),
                        partitioning: None,
                        partition_of: None,
                        inherits: Vec::new(),
                    },
                    Arc::new(self.name_created_relation_columns(
                        plan,
                        Some(projection),
                        &[],
                    )?),
                ),
            ))),
            _ => Ok(plan),
        }
    }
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
        OrderByKind::Siblings(order_by_exprs) => {
            not_impl_err!("Oracle ORDER SIBLINGS BY is not supported: {order_by_exprs:?}")
        }
    }
}
