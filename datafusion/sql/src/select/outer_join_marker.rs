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

//! Oracle's outer-join operator `(+)` in the WHERE clause of a query block.
//!
//! Each conjunct of the WHERE clause is planned over the rows of every FROM
//! item, and the planner records the columns it marks with `(+)` as it
//! resolves them. A conjunct that marks nothing filters the joined rows, as
//! any WHERE condition does. The conjuncts that mark columns of one FROM item
//! `r` are, together, the ON condition of a left outer join that
//! null-extends `r`; its preserved side holds every other FROM item those
//! conjuncts read. A conjunct may name constants and binds only
//! (`r.c(+) = 20`): it then restricts the rows of `r` the join can match.
//! When none of the conjuncts that mark `r` reads another FROM item, the
//! marks join nothing and the conjuncts filter as written: Oracle plans
//! `FROM a, b WHERE b.w(+) = 20` as a cross join keeping `b.w = 20`.
//!
//! The FROM items are joined in FROM order, each as soon as every item its
//! marked conjuncts read is joined: a chain `a.id = b.id(+) AND b.id =
//! c.id(+)` null-extends `b` from `a` and then `c` from both, and one item
//! may be outer-joined to several (`c` preserved by `a` and `b`). The joined
//! rows keep the columns in FROM order whatever order the joins take.
//!
//! Oracle's restrictions, as Oracle Database 23ai raises them:
//! - a conjunct marking columns of two FROM items: ORA-01468, or ORA-01719
//!   when the marks are in operands of an OR;
//! - an OR operand without a mark in a conjunct that has one: ORA-25556; an
//!   OR whose every operand marks the same item is one condition;
//! - a marked conjunct that reads an unmarked column of the item it marks,
//!   or items outer-joined to each other in a cycle: ORA-01416;
//! - a marked conjunct with a subquery: ORA-01799;
//! - a mark on a column of an enclosing query: ORA-01705;
//! - `(+)` in a query block that joins with ANSI syntax, in its WHERE
//!   clause or in an ON condition: ORA-25156;
//! - `(+)` anywhere else but HAVING, where it marks nothing: ORA-30563.
//!
//! An IN list, `= ANY (...)`, a function or a CASE over a marked column is a
//! condition like any other.

use std::collections::BTreeSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::FieldRef;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, DataFusionError, Result, internal_datafusion_err};
use datafusion_expr::expr::{AllExpr, AnyExpr, QuantifiedSource};
use datafusion_expr::utils::conjunction;
use datafusion_expr::{Expr, Filter, JoinType, LogicalPlan, LogicalPlanBuilder};
use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, Query, TableFactor, TableWithJoins, Visitor,
};

use crate::ast_walk::Walk;
use crate::planner::{PlannerContext, SqlToRel};

const NOT_ALLOWED_HERE: &str = "ORA-30563: outer join operator (+) is not allowed here";
const ONE_OUTER_JOINED_TABLE: &str =
    "ORA-01468: a predicate may reference only one outer-joined table";
const OR_ACROSS_TABLES: &str =
    "ORA-01719: outer join operator (+) not allowed in operand of OR or IN";
const OR_OPERAND_WITHOUT_MARK: &str = "ORA-25556: A predicate without outer join operator (+) \
     not allowed in operand of OR or IN when outer join operator (+) is present";
const OUTER_JOINED_TO_EACH_OTHER: &str =
    "ORA-01416: two tables cannot be outer-joined to each other";
const OUTER_JOINED_TO_SUBQUERY: &str =
    "ORA-01799: a column may not be outer-joined to a subquery";
const CORRELATION_COLUMN: &str =
    "ORA-01705: an outer join cannot be specified on a correlation column";
const WITH_ANSI_JOINS: &str =
    "ORA-25156: old style outer join (+) cannot be used with ANSI joins";

fn refusal(message: &str) -> DataFusionError {
    sqlstate_datafusion_err("42000", message)
}

/// The joins that null-extend one FROM item: the conditions that mark it,
/// and the other FROM items they read, which it is outer-joined to.
#[derive(Default)]
struct MarkedConditions {
    conditions: Vec<Expr>,
    preserved: BTreeSet<usize>,
}

impl SqlToRel<'_> {
    /// `column(+)`: the column, recorded as one the WHERE conjunct being
    /// planned marks.
    pub(crate) fn plan_outer_join_marked_column(
        &self,
        column: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let planned = self.sql_expr_to_logical_expr(column, schema, planner_context)?;
        let Some(marks) = planner_context.outer_join_marks_mut() else {
            return Err(refusal(NOT_ALLOWED_HERE));
        };
        marks.push(planned.clone());
        Ok(planned)
    }

    /// The ON condition of an ANSI join over `schema`.
    pub(crate) fn plan_ansi_join_condition(
        &self,
        condition: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let enclosing = planner_context.replace_outer_join_marks(Some(Vec::new()));
        let planned = self.sql_to_expr_ref(condition, schema, planner_context);
        let marks = planner_context.replace_outer_join_marks(enclosing);
        let planned = planned?;
        if marks.is_some_and(|marks| !marks.is_empty()) {
            return Err(refusal(WITH_ANSI_JOINS));
        }
        Ok(planned)
    }

    /// The FROM clause `from` and the WHERE clause `selection` of a query
    /// block whose WHERE clause writes `(+)`: the joins the marked
    /// conjuncts state, filtered by the conjuncts that mark nothing. When
    /// the block numbers its rows with `counter`, the joined and filtered
    /// rows are numbered as they pass the conjuncts that read the counter
    /// (`row_counter`).
    pub(super) fn plan_marked_outer_joins(
        &self,
        from: &[TableWithJoins],
        selection: &SQLExpr,
        counter: Option<&FieldRef>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        Self::refuse_ansi_joins(from)?;
        let (items, rows) = self.plan_from_items(from, planner_context)?;
        let counter = counter.filter(|counter| Self::numbers_rows_of(counter, &rows));
        let mut written = Vec::new();
        conjuncts(selection, &mut written);
        let (counted, written): (Vec<&SQLExpr>, Vec<&SQLExpr>) =
            written.into_iter().partition(|conjunct| {
                counter.is_some_and(|counter| self.writes_counter(counter, conjunct))
            });
        let (joined, filters) =
            self.join_marked_items(items, &rows, written, planner_context)?;
        let filtered = match conjunction(filters) {
            Some(filter) => LogicalPlan::Filter(Filter::try_new(filter, Arc::new(joined))?),
            None => joined,
        };
        match counter {
            Some(counter) => {
                self.plan_counted_rows(filtered, &counted, counter, planner_context)
            }
            None => Ok(filtered),
        }
    }

    /// The FROM items of `from` joined as the conjuncts of `written` that
    /// write `(+)` state, and the other conjuncts of `written` planned over
    /// the joined rows: a hierarchical query block decides where each of
    /// them applies (`connect_by`).
    pub(super) fn plan_marked_joins(
        &self,
        from: &[TableWithJoins],
        written: Vec<&SQLExpr>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        Self::refuse_ansi_joins(from)?;
        let (items, rows) = self.plan_from_items(from, planner_context)?;
        self.join_marked_items(items, &rows, written, planner_context)
    }

    fn refuse_ansi_joins(from: &[TableWithJoins]) -> Result<()> {
        if from.iter().any(|item| {
            !item.joins.is_empty() || matches!(item.relation, TableFactor::NestedJoin { .. })
        }) {
            return Err(refusal(WITH_ANSI_JOINS));
        }
        Ok(())
    }

    /// The FROM items `items`, whose rows are `rows`, joined as the
    /// conjuncts of `written` that write `(+)` state, and the other
    /// conjuncts planned over `rows`.
    fn join_marked_items(
        &self,
        items: Vec<LogicalPlan>,
        rows: &LogicalPlan,
        written: Vec<&SQLExpr>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        let mut filters = Vec::new();
        let mut marked: Vec<MarkedConditions> =
            items.iter().map(|_| MarkedConditions::default()).collect();
        for conjunct in written {
            let enclosing = planner_context.replace_outer_join_marks(Some(Vec::new()));
            let planned = self.plan_where_condition(conjunct, rows, planner_context);
            let marks = planner_context
                .replace_outer_join_marks(enclosing)
                .unwrap_or_default();
            let planned = planned?;
            if marks.is_empty() {
                filters.push(planned);
                continue;
            }
            if or_operand_without_mark(conjunct) {
                return Err(refusal(OR_OPERAND_WITHOUT_MARK));
            }
            let joined = marked_item(&items, &marks, writes_or(conjunct))?;
            if reads_subquery(&planned)? {
                return Err(refusal(OUTER_JOINED_TO_SUBQUERY));
            }
            // The items the conjunct reads through columns it does not mark:
            // the column references it writes, each counted once, beyond
            // its marks.
            let mut reads = vec![0_usize; items.len()];
            self.count_written_item_reads(
                &items,
                conjunct,
                rows,
                planner_context,
                &mut reads,
            )?;
            let mut marked_reads = vec![0_usize; items.len()];
            for mark in &marks {
                count_item_reads(&items, mark, &mut marked_reads)?;
            }
            let unmarked = reads
                .iter()
                .zip(&marked_reads)
                .enumerate()
                .filter(|(_, (reads, marked_reads))| reads > marked_reads)
                .map(|(item, _)| item);
            for item in unmarked {
                if item == joined {
                    return Err(refusal(OUTER_JOINED_TO_EACH_OTHER));
                }
                marked[joined].preserved.insert(item);
            }
            marked[joined].conditions.push(planned);
        }
        // An item whose marked conjuncts read no other item joins nothing.
        for conditions in &mut marked {
            if conditions.preserved.is_empty() {
                filters.append(&mut conditions.conditions);
            }
        }

        Ok((join_in_from_order(items, marked)?, filters))
    }

    /// Add to `reads` how many column references the WHERE conjunct
    /// `conjunct` writes, in its own query level, to each FROM item of
    /// `items`, whose rows are `rows`. A written reference counts once
    /// however often the planned conjunct repeats it: `b.w(+) BETWEEN 5 AND
    /// 15` is planned as `b.w >= 5 AND b.w <= 15` but reads `b` once.
    fn count_written_item_reads(
        &self,
        items: &[LogicalPlan],
        conjunct: &SQLExpr,
        rows: &LogicalPlan,
        planner_context: &mut PlannerContext,
        reads: &mut [usize],
    ) -> Result<()> {
        let mut written = WrittenReferences::default();
        let _ = conjunct.walk(&mut written);
        for reference in &written.references {
            let planned =
                self.sql_to_expr_ref(reference, rows.schema(), planner_context)?;
            count_item_reads(items, &planned, reads)?;
        }
        Ok(())
    }

    /// Each FROM item planned in order, in the scope of the items before it
    /// (a LATERAL item reads them), and the rows of all of them.
    fn plan_from_items(
        &self,
        from: &[TableWithJoins],
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<LogicalPlan>, LogicalPlan)> {
        let enclosing = planner_context.outer_from_schema();
        let mut items = Vec::with_capacity(from.len());
        let mut rows: Option<LogicalPlanBuilder> = None;
        for item in from {
            let plan = self.plan_table_with_joins_ref(item, planner_context)?;
            let joined = match rows {
                None => LogicalPlanBuilder::from(plan.clone()),
                Some(rows) => rows.cross_join(plan.clone())?,
            };
            planner_context.set_outer_from_schema(Some(Arc::clone(joined.schema())));
            rows = Some(joined);
            items.push(plan);
        }
        planner_context.set_outer_from_schema(enclosing);
        let rows = rows
            .ok_or_else(|| internal_datafusion_err!("outer joins planned without a FROM item"))?
            .build()?;
        Ok((items, rows))
    }
}

/// The FROM items joined in FROM order, each null-extended item as soon as
/// every item it is outer-joined to is joined, with the columns in FROM
/// order.
fn join_in_from_order(
    items: Vec<LogicalPlan>,
    mut marked: Vec<MarkedConditions>,
) -> Result<LogicalPlan> {
    let columns: Vec<Expr> = items
        .iter()
        .flat_map(|item| item.schema().columns())
        .map(Expr::Column)
        .collect();
    let mut pending: Vec<Option<LogicalPlan>> = items.into_iter().map(Some).collect();
    let mut placed: Vec<usize> = Vec::with_capacity(pending.len());
    let mut joined: Option<LogicalPlanBuilder> = None;
    while placed.len() < pending.len() {
        let next = (0..pending.len())
            .find(|index| {
                pending[*index].is_some()
                    && marked[*index]
                        .preserved
                        .iter()
                        .all(|preserved| placed.contains(preserved))
            })
            .ok_or_else(|| refusal(OUTER_JOINED_TO_EACH_OTHER))?;
        let item = pending[next]
            .take()
            .ok_or_else(|| internal_datafusion_err!("FROM item {next} joined twice"))?;
        joined = Some(match joined {
            None => LogicalPlanBuilder::from(item),
            Some(joined) if marked[next].preserved.is_empty() => joined.cross_join(item)?,
            Some(joined) => joined.join_on(
                item,
                JoinType::Left,
                std::mem::take(&mut marked[next].conditions),
            )?,
        });
        placed.push(next);
    }
    let joined =
        joined.ok_or_else(|| internal_datafusion_err!("outer joins planned without a FROM item"))?;
    if placed.windows(2).all(|pair| pair[0] < pair[1]) {
        joined.build()
    } else {
        joined.project(columns)?.build()
    }
}

/// The one FROM item the columns `marks` belong to.
fn marked_item(items: &[LogicalPlan], marks: &[Expr], in_or: bool) -> Result<usize> {
    let mut marked = BTreeSet::new();
    for mark in marks {
        if mark.contains_outer() {
            return Err(refusal(CORRELATION_COLUMN));
        }
        let columns = mark.column_refs();
        if columns.is_empty() {
            return Err(refusal(NOT_ALLOWED_HERE));
        }
        for column in columns {
            marked.insert(item_of(items, column)?);
        }
    }
    let mut marked = marked.into_iter();
    match (marked.next(), marked.next()) {
        (Some(item), None) => Ok(item),
        (Some(_), Some(_)) if in_or => Err(refusal(OR_ACROSS_TABLES)),
        (Some(_), Some(_)) => Err(refusal(ONE_OUTER_JOINED_TABLE)),
        (None, _) => Err(internal_datafusion_err!("a marked condition marks no column")),
    }
}

/// The FROM item that provides `column`.
fn item_of(items: &[LogicalPlan], column: &Column) -> Result<usize> {
    items
        .iter()
        .position(|item| item.schema().has_column(column))
        .ok_or_else(|| {
            internal_datafusion_err!("the WHERE column {column} belongs to no FROM item")
        })
}

/// Add to `reads` how many times `expr` reads a column of each FROM item.
fn count_item_reads(items: &[LogicalPlan], expr: &Expr, reads: &mut [usize]) -> Result<()> {
    expr.apply(|node| {
        if let Expr::Column(column) = node {
            reads[item_of(items, column)?] += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

fn reads_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|node| {
        Ok(matches!(
            node,
            Expr::ScalarSubquery(_)
                | Expr::Exists(_)
                | Expr::InSubquery(_)
                | Expr::AnyExpr(AnyExpr {
                    source: QuantifiedSource::Subquery(_),
                    ..
                })
                | Expr::AllExpr(AllExpr {
                    source: QuantifiedSource::Subquery(_),
                    ..
                })
        ))
    })
}

/// The conjuncts of a WHERE clause, through parentheses.
pub(super) fn conjuncts<'a>(expr: &'a SQLExpr, conjuncts_of: &mut Vec<&'a SQLExpr>) {
    match expr {
        SQLExpr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
            ..
        } => {
            conjuncts(left.as_ref(), conjuncts_of);
            conjuncts(right.as_ref(), conjuncts_of);
        }
        SQLExpr::Nested(inner, _) => conjuncts(inner.as_ref(), conjuncts_of),
        _ => conjuncts_of.push(expr),
    }
}

/// Whether `expr` writes `(+)` in its own query level, outside the
/// subqueries it contains.
pub(super) fn writes_outer_join_marker(expr: &SQLExpr) -> bool {
    level_has(expr, |node| matches!(node, SQLExpr::OuterJoin(..)))
}

/// Whether `expr` has, in its own query level, an OR with an operand that
/// writes no `(+)`.
fn or_operand_without_mark(expr: &SQLExpr) -> bool {
    level_has(expr, |node| {
        matches!(
            node,
            SQLExpr::BinaryOp { left, op: BinaryOperator::Or, right, .. }
                if !writes_outer_join_marker(left) || !writes_outer_join_marker(right)
        )
    })
}

/// Whether `expr` has an OR in its own query level.
fn writes_or(expr: &SQLExpr) -> bool {
    level_has(expr, |node| {
        matches!(
            node,
            SQLExpr::BinaryOp {
                op: BinaryOperator::Or,
                ..
            }
        )
    })
}

/// Whether an expression of `expr`'s own query level, outside the
/// subqueries it contains, is `found`.
fn level_has(expr: &SQLExpr, found: impl FnMut(&SQLExpr) -> bool) -> bool {
    expr.walk(&mut QueryLevel { depth: 0, found }).is_break()
}

/// The column references an expression writes in its own query level: each
/// name, and each field or element access as one reference (the names in
/// its access chain are fields, not columns). `depth` counts the subqueries
/// the walk is inside and `accesses` the accesses.
#[derive(Default)]
struct WrittenReferences {
    depth: usize,
    accesses: usize,
    references: Vec<SQLExpr>,
}

impl Visitor for WrittenReferences {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
        if self.depth == 0
            && self.accesses == 0
            && matches!(
                expr,
                SQLExpr::Identifier(_)
                    | SQLExpr::CompoundIdentifier(_)
                    | SQLExpr::CompoundFieldAccess { .. }
            )
        {
            self.references.push(expr.clone());
        }
        if matches!(expr, SQLExpr::CompoundFieldAccess { .. }) {
            self.accesses += 1;
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
        if matches!(expr, SQLExpr::CompoundFieldAccess { .. }) {
            self.accesses -= 1;
        }
        ControlFlow::Continue(())
    }
}

/// Visits the expressions of one query level: `depth` counts the
/// subqueries the walk is inside.
struct QueryLevel<F> {
    depth: usize,
    found: F,
}

impl<F: FnMut(&SQLExpr) -> bool> Visitor for QueryLevel<F> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
        if self.depth == 0 && (self.found)(expr) {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}
