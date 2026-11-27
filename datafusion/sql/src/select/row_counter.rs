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

//! Oracle's ROWNUM pseudocolumn in a query block.
//!
//! A query block that writes ROWNUM in its own clauses (not in a subquery,
//! which numbers its own rows) numbers the rows of its FROM clause as they
//! pass its WHERE clause ([`RowCounter`]). The counter column is a column of
//! the rows every later clause of the block reads, so the select list,
//! GROUP BY, HAVING, the aggregates, the analytic functions and ORDER BY
//! read the number each row took, before they group, sort or remove
//! duplicates. A `*` of the block does not return it.
//!
//! The WHERE clause is planned over the numbered rows. Its conjuncts that do
//! not read the counter filter the rows before they are numbered: a row they
//! reject is rejected whatever its number, so it takes none. The conjuncts
//! that read the counter are the counter's condition, decided row by row
//! with the number the row would take. A subquery such a conjunct reads is
//! computed for each row before
//! the row is numbered: a subquery numbers its own rows, so its value does
//! not depend on the counter. A correlated block's correlation conjuncts
//! filter the rows first like any other conjunct that does not read the
//! counter: decorrelation numbers each enclosing row's rows apart (see
//! [`RowCounter::partition_by`]).
//!
//! ROWNUM is a pseudocolumn only where it is written unquoted and
//! unqualified (`"ROWNUM"` and `t.ROWNUM` name columns), and only
//! in a block whose FROM clause provides no column of that name.

use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::FieldRef;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, Result};
use datafusion_expr::expr::{AllExpr, AnyExpr, QuantifiedSource};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::utils::{SYSTEM_COLUMN_METADATA_KEY, conjunction, split_conjunction_owned};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{Expr, Filter, LogicalPlan, LogicalPlanBuilder};
use sqlparser::ast::{
    Distinct, Expr as SQLExpr, GroupByExpr, Ident, NamedWindowDefinition, NamedWindowExpr,
    OrderBy, OrderByKind, Query, Select, SelectItem, SelectItemQualifiedWildcardKind,
    SetExpr, Visitor,
};

use crate::ast_walk::Walk;
use crate::planner::{PlannerContext, SqlToRel};
use crate::view_analysis::QueryClauses;

/// The name a counter condition's subquery operand takes as a column of the
/// rows beneath the counter, followed by its position.
const CONDITION_OPERAND: &str = "__row_counter_operand";

impl SqlToRel<'_> {
    /// The clauses `query` wrote ([`QueryClauses::of`]), and whether its
    /// select numbers its own rows ([`QueryClauses::row_number`]): it writes
    /// the dialect's row-number pseudocolumn in its own clauses.
    pub fn query_clauses(&self, query: &Query) -> QueryClauses {
        QueryClauses {
            row_number: self.query_numbers_rows(query),
            ..QueryClauses::of(query)
        }
    }

    /// Whether the select of `query`, or of the query it encloses in
    /// parentheses, writes the row-number pseudocolumn in its own clauses.
    fn query_numbers_rows(&self, query: &Query) -> bool {
        match query.body.as_ref() {
            SetExpr::Select(select) => self
                .query_block_counter(select, query.order_by.as_ref())
                .is_some(),
            SetExpr::Query(enclosed) => self.query_numbers_rows(enclosed),
            _ => false,
        }
    }

    /// The counter column of the query block `select`, whose query's ORDER BY
    /// is `order_by`, when the block writes the dialect's row-number
    /// pseudocolumn in its own clauses
    /// ([`ContextProvider::query_block_row_number_field`]). Whether it
    /// numbers its rows also depends on its FROM clause
    /// ([`Self::numbers_rows_of`]).
    ///
    /// [`ContextProvider::query_block_row_number_field`]: crate::planner::ContextProvider::query_block_row_number_field
    pub(super) fn query_block_counter(
        &self,
        select: &Select,
        order_by: Option<&OrderBy>,
    ) -> Option<FieldRef> {
        let counter = self.context_provider.query_block_row_number_field()?;
        block_expressions(select, order_by)
            .any(|expr| self.writes_counter(&counter, expr))
            .then_some(counter)
    }

    /// Whether `counter` numbers `rows`: their columns include none of its
    /// name, which the pseudocolumn's spelling would otherwise name.
    pub(super) fn numbers_rows_of(counter: &FieldRef, rows: &LogicalPlan) -> bool {
        !rows.schema().has_column_with_unqualified_name(counter.name())
    }

    /// Whether `expr` reads `counter` in its own query level: an unquoted,
    /// unqualified identifier normalizing to the counter's name, outside the
    /// subqueries it contains.
    pub(super) fn writes_counter(&self, counter: &FieldRef, expr: &SQLExpr) -> bool {
        let names_counter = |ident: &Ident| {
            ident.quote_style.is_none()
                && self.ident_normalizer.normalize(ident.clone()) == *counter.name()
        };
        expr.walk(&mut OwnLevel {
            depth: 0,
            found: |expr: &SQLExpr| matches!(expr, SQLExpr::Identifier(ident) if names_counter(ident)),
        })
        .is_break()
    }

    /// The rows of a query block whose FROM clause is `rows`, numbered by
    /// `counter` as they pass the WHERE conjuncts `conjuncts`, which are
    /// planned over the numbered rows. See the module documentation.
    pub(super) fn plan_counted_rows(
        &self,
        rows: LogicalPlan,
        conjuncts: &[&SQLExpr],
        counter: &FieldRef,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let numbered = RowCounter::try_new(rows.clone(), Arc::clone(counter), None)?.into_plan();
        let mut conditions = Vec::with_capacity(conjuncts.len());
        for conjunct in conjuncts {
            conditions.push(self.plan_where_condition(conjunct, &numbered, planner_context)?);
        }
        count_rows(rows, conditions, counter)
    }

    /// The target rows of an UPDATE or DELETE, `rows`, numbered when its
    /// WHERE clause or its SET list (`written`) reads the row-number
    /// pseudocolumn: a counter with no condition yet, whose counter column
    /// the statement's expressions are planned over. Its condition is
    /// [`Self::qualify_dml_rows`]'s. Otherwise `rows` as they are.
    pub(crate) fn number_dml_rows(
        &self,
        rows: LogicalPlan,
        written: &[&SQLExpr],
    ) -> Result<LogicalPlan> {
        let Some(counter) = self.context_provider.query_block_row_number_field() else {
            return Ok(rows);
        };
        if !Self::numbers_rows_of(&counter, &rows)
            || !written.iter().any(|expr| self.writes_counter(&counter, expr))
        {
            return Ok(rows);
        }
        Ok(RowCounter::try_new(rows, counter, None)?.into_plan())
    }

    /// The rows of `rows` the WHERE condition `condition` (planned over
    /// `rows`) keeps: a filter, or, over rows [`Self::number_dml_rows`]
    /// numbered, the counter whose condition it is, as a query block's WHERE
    /// clause numbers its rows. The numbered rows keep the counter column, so
    /// a SET list reads the number each row took.
    pub(crate) fn qualify_dml_rows(
        &self,
        rows: LogicalPlan,
        condition: Expr,
    ) -> Result<LogicalPlan> {
        match RowCounter::of(&rows) {
            Some(numbered) if numbered.predicate().is_none() && numbered.stop().is_none() => {
                let counter = Arc::clone(numbered.counter_field());
                count_rows(numbered.input().clone(), vec![condition], &counter)
            }
            _ => Ok(LogicalPlan::Filter(Filter::try_new(condition, Arc::new(rows))?)),
        }
    }
}

/// The select list `select_exprs` of a block whose rows are `rows`, each `*`
/// leaving out the counter column when `rows` are numbered: ROWNUM is a
/// pseudocolumn, which a select list returns only where it names it. A
/// relation's `t.*` never returns it, as the counter column belongs to no
/// relation.
pub(super) fn counter_out_of_wildcards(
    rows: &LogicalPlan,
    select_exprs: Vec<SelectExpr>,
) -> Vec<SelectExpr> {
    let Some(numbered) = RowCounter::of(rows) else {
        return select_exprs;
    };
    let name = numbered.counter_field().name();
    select_exprs
        .into_iter()
        .map(|select_expr| match select_expr {
            SelectExpr::Wildcard(mut options) => {
                options.except.push(name.clone());
                SelectExpr::Wildcard(options)
            }
            other => other,
        })
        .collect()
}

/// `rows` numbered by `counter`, whose condition is the conjunction of
/// `conditions`, planned over the numbered rows. The conjuncts that read no
/// counter filter `rows` first; the subqueries the others read become
/// columns of the rows they are computed for; the others read the number a
/// row would take as the counter variable.
///
/// A conjunct that reads a column of an enclosing query and not the counter
/// filters the rows first too: the block is then a correlated subquery,
/// which numbers its rows afresh for each row of the enclosing query, and a
/// row it rejects takes no number in that
/// evaluation. Decorrelation numbers the rows of each correlation value
/// apart (the counter's partition keys), so the filter stays beneath the
/// counter and becomes the join of the rows with the correlation values.
fn count_rows(
    rows: LogicalPlan,
    conditions: Vec<Expr>,
    counter: &FieldRef,
) -> Result<LogicalPlan> {
    let counter_column = Column::new_unqualified(counter.name());
    let (counted, plain): (Vec<Expr>, Vec<Expr>) = conditions
        .into_iter()
        .flat_map(split_conjunction_owned)
        .partition(|conjunct| conjunct.column_refs().contains(&counter_column));
    let rows = match conjunction(plain) {
        Some(plain) => LogicalPlan::Filter(Filter::try_new(plain, Arc::new(rows))?),
        None => rows,
    };
    let mut operands = Vec::new();
    let counted = counted
        .into_iter()
        .map(|conjunct| take_subquery_operands(conjunct, &counter_column, &rows, &mut operands))
        .collect::<Result<Vec<_>>>()?;
    let rows = if operands.is_empty() {
        rows
    } else {
        let mut columns = rows
            .schema()
            .iter()
            .map(|qualified| Expr::Column(Column::from(qualified)))
            .collect::<Vec<_>>();
        columns.extend(operands);
        LogicalPlanBuilder::from(rows).project(columns)?.build()?
    };
    let predicate = conjunction(counted)
        .map(|condition| reading_counter_variable(condition, &counter_column, counter))
        .transpose()?;
    Ok(RowCounter::try_new(rows, Arc::clone(counter), predicate)?.into_plan())
}

/// `condition` with each subquery it reads replaced by a column of the rows
/// beneath the counter, pushed onto `operands` as the expression computing
/// it. A subquery whose comparison operand reads the counter is refused: its
/// value would depend on the number the row takes.
fn take_subquery_operands(
    condition: Expr,
    counter_column: &Column,
    rows: &LogicalPlan,
    operands: &mut Vec<Expr>,
) -> Result<Expr> {
    condition
        .transform_down(|expr| {
            if !reads_subquery(&expr) {
                return Ok(Transformed::no(expr));
            }
            if expr.column_refs().contains(counter_column) {
                return Err(sqlstate_datafusion_err(
                    "0A000",
                    format!(
                        "{} compared with the rows of a subquery is not supported",
                        counter_column.name
                    ),
                ));
            }
            let mut position = operands.len();
            let mut name = format!("{CONDITION_OPERAND}{position}");
            while rows.schema().has_column_with_unqualified_name(&name) {
                position += 1;
                name = format!("{CONDITION_OPERAND}{position}");
            }
            operands.push(expr.alias_with_metadata(name.clone(), Some(system_column())));
            Ok(Transformed::new(
                Expr::Column(Column::new_unqualified(name)),
                true,
                TreeNodeRecursion::Jump,
            ))
        })
        .map(|transformed| transformed.data)
}

/// Whether `expr` itself is an expression over a subquery's rows.
fn reads_subquery(expr: &Expr) -> bool {
    matches!(
        expr,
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
    )
}

/// The metadata of a column no `*` returns.
fn system_column() -> FieldMetadata {
    FieldMetadata::from(HashMap::from([(
        SYSTEM_COLUMN_METADATA_KEY.to_string(),
        "true".to_string(),
    )]))
}

/// `condition`, planned over the numbered rows, reading the number a row
/// would take where it reads the counter column.
fn reading_counter_variable(
    condition: Expr,
    counter_column: &Column,
    counter: &FieldRef,
) -> Result<Expr> {
    condition
        .transform(|expr| match &expr {
            Expr::Column(column) if column == counter_column => Ok(Transformed::yes(
                RowCounter::counter_variable(counter),
            )),
            _ => Ok(Transformed::no(expr)),
        })
        .map(|transformed| transformed.data)
}

/// The expressions of a query block's own clauses: its select list, WHERE,
/// GROUP BY, HAVING, QUALIFY, DISTINCT ON and WINDOW clauses and the ORDER BY
/// of its query.
fn block_expressions<'a>(
    select: &'a Select,
    order_by: Option<&'a OrderBy>,
) -> impl Iterator<Item = &'a SQLExpr> {
    let projection = select.projection.iter().filter_map(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(expr), _) => {
            Some(expr)
        }
        SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(_), _)
        | SelectItem::Wildcard(_) => None,
    });
    let group_by: &[SQLExpr] = match &select.group_by {
        GroupByExpr::Expressions(exprs, _) => exprs,
        GroupByExpr::Quantified { expressions, .. } => expressions,
        GroupByExpr::All(_) | GroupByExpr::OracleVector(_) => &[],
    };
    let vectors = match &select.group_by {
        GroupByExpr::OracleVector(vectors) => vectors.as_slice(),
        _ => &[],
    };
    let distinct_on: &[SQLExpr] = match &select.distinct {
        Some(Distinct::On(exprs)) => exprs,
        _ => &[],
    };
    let windows = select
        .named_window
        .iter()
        .filter_map(|NamedWindowDefinition(_, window)| match window {
            NamedWindowExpr::WindowSpec(spec) => Some(spec),
            NamedWindowExpr::NamedWindow(_) => None,
        })
        .flat_map(|spec| {
            spec.partition_by
                .iter()
                .chain(spec.order_by.iter().map(|order| &order.expr))
        });
    let ordering = order_by
        .map(|order_by| match &order_by.kind {
            OrderByKind::Expressions(exprs) | OrderByKind::Siblings(exprs) => exprs.as_slice(),
            OrderByKind::All(_) => &[],
        })
        .unwrap_or_default()
        .iter()
        .map(|order| &order.expr);
    projection
        .chain(select.selection.as_deref())
        .chain(group_by)
        .chain(vectors.iter().flatten())
        .chain(select.having.as_deref())
        .chain(select.qualify.as_deref())
        .chain(distinct_on)
        .chain(windows)
        .chain(ordering)
}

/// Visits the expressions of one query level: `depth` counts the subqueries
/// the walk is inside.
struct OwnLevel<F> {
    depth: usize,
    found: F,
}

impl<F: FnMut(&SQLExpr) -> bool> Visitor for OwnLevel<F> {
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
