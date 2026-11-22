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

//! Whether a write through a view reaches one base relation, decided on the
//! view's planned body.

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result};
use datafusion_expr::logical_plan::{Limit, Projection, SkipType, SubqueryAlias, TableScan};
use datafusion_expr::utils::conjunction;
use datafusion_expr::{
    BoundSqlExpression, CreateViewColumn, CreateViewNotUpdatable, CreateViewUpdatability,
    Expr, LogicalPlan,
};
use sqlparser::ast::{GroupByExpr, LimitClause, LimitValue, Query, SetExpr, TableFactor};

/// Whose rules decide whether a write through a view reaches its base
/// relation. A database follows the rules of the system it is compatible
/// with, for every view it holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViewUpdateRules {
    /// PostgreSQL's automatic-update rules.
    PostgreSql,
    /// Oracle's rules for a view over one table.
    Oracle,
}

/// What the top-level query of a view wrote that its planned body does not
/// show as a node of its own, or shows as a node other clauses also plan as.
/// The planned body inlines the queries of a WITH clause where they are read
/// and keeps none of the unread ones; plans a LIMIT, OFFSET or FETCH clause as
/// the Limit the engine also plans to keep a sorted query's order through SQL
/// lowering; plans DISTINCT, a `UNION` and an `INTERSECT` alike as a Distinct;
/// plans GROUP BY and an aggregate over every row alike as an Aggregate, and
/// HAVING as a Filter over it; and plans the column names an alias gives one
/// relation as the projection a derived table's select list also plans as. A
/// parenthesized query is the query it encloses, with the clauses written
/// outside its parentheses as well.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QueryClauses {
    /// The query has a WITH clause, whether or not it reads its queries.
    pub with_clause: bool,
    /// The query has a LIMIT, OFFSET or FETCH clause, whatever its values.
    pub limit_or_offset: bool,
    /// Of those clauses, the query has one that bounds how many rows it
    /// returns: a FETCH clause, or a LIMIT with a count (not `LIMIT ALL`).
    /// An OFFSET alone bounds nothing.
    pub row_count: bool,
    /// The query reads one relation named by its name under an alias that
    /// names the relation's columns: `FROM t AS x(a, b)`.
    pub renamed_relation: bool,
    /// The query's select has a DISTINCT or DISTINCT ON clause.
    pub distinct: bool,
    /// The query's select has a GROUP BY clause.
    pub group_by: bool,
    /// The query's select has a HAVING clause.
    pub having: bool,
    /// The query is a UNION, INTERSECT or EXCEPT.
    pub set_operation: bool,
}

impl QueryClauses {
    /// The clauses of `query`, as the SQL planner is given it: taken before
    /// the engine adds a clause of its own to the query it plans.
    pub fn of(query: &Query) -> Self {
        let own = Self {
            with_clause: query.with.is_some(),
            limit_or_offset: query.limit_clause.is_some() || query.fetch.is_some(),
            row_count: query.fetch.is_some()
                || matches!(
                    query.limit_clause.as_deref(),
                    Some(
                        LimitClause::LimitOffset {
                            limit: Some(LimitValue::Expr(_)),
                            ..
                        } | LimitClause::OffsetCommaLimit { .. }
                    )
                ),
            ..Self::default()
        };
        match query.body.as_ref() {
            SetExpr::Select(select) => Self {
                renamed_relation: match select.from.as_slice() {
                    [from] => {
                        from.joins.is_empty()
                            && matches!(
                                &from.relation,
                                TableFactor::Table {
                                    alias: Some(alias),
                                    args: None,
                                    ..
                                } if !alias.columns.is_empty()
                            )
                    }
                    _ => false,
                },
                distinct: select.distinct.is_some(),
                group_by: writes_group_by(&select.group_by),
                having: select.having.is_some(),
                ..own
            },
            SetExpr::SetOperation { .. } => Self {
                set_operation: true,
                ..own
            },
            SetExpr::Query(enclosed) => {
                let enclosed = Self::of(enclosed);
                Self {
                    with_clause: own.with_clause || enclosed.with_clause,
                    limit_or_offset: own.limit_or_offset || enclosed.limit_or_offset,
                    row_count: own.row_count || enclosed.row_count,
                    ..enclosed
                }
            }
            _ => own,
        }
    }

    /// Why these clauses make a view not automatically updatable, as
    /// PostgreSQL reports it: DISTINCT, then GROUP BY, HAVING, a set
    /// operation, a WITH clause, and a LIMIT or OFFSET. Each of them is
    /// reported before anything the planned body shows.
    fn postgresql_reason(self) -> Option<CreateViewNotUpdatable> {
        [
            (self.distinct, CreateViewNotUpdatable::Distinct),
            (self.group_by, CreateViewNotUpdatable::GroupBy),
            (self.having, CreateViewNotUpdatable::Having),
            (self.set_operation, CreateViewNotUpdatable::SetOperation),
            (self.with_clause, CreateViewNotUpdatable::WithClause),
            (self.limit_or_offset, CreateViewNotUpdatable::LimitOffset),
        ]
        .into_iter()
        .find_map(|(written, reason)| written.then_some(reason))
    }

    /// Why these clauses make a view not writable under Oracle's rules: a set
    /// operation, DISTINCT, GROUP BY or HAVING; then a clause that bounds how
    /// many rows the query returns; then an OFFSET that bounds none, whose
    /// rows come from a query block Oracle cannot merge into the view's. A
    /// WITH clause is no reason: the queries it names are read as derived
    /// tables are. Each of them is reported before anything the planned body
    /// shows.
    fn oracle_reason(self) -> Option<CreateViewNotUpdatable> {
        [
            (self.set_operation, CreateViewNotUpdatable::SetOperation),
            (self.distinct, CreateViewNotUpdatable::Distinct),
            (self.group_by, CreateViewNotUpdatable::GroupBy),
            (self.having, CreateViewNotUpdatable::Having),
            (self.row_count, CreateViewNotUpdatable::RowLimit),
            (
                self.limit_or_offset,
                CreateViewNotUpdatable::UnmergeableRowSource,
            ),
        ]
        .into_iter()
        .find_map(|(written, reason)| written.then_some(reason))
    }
}

/// Whether a select's `group_by` is a written GROUP BY clause: an empty list
/// of expressions is the select that wrote none.
fn writes_group_by(group_by: &GroupByExpr) -> bool {
    match group_by {
        GroupByExpr::All(_) | GroupByExpr::Quantified { .. } => true,
        GroupByExpr::Expressions(expressions, modifiers) => {
            !expressions.is_empty() || !modifiers.is_empty()
        }
        GroupByExpr::OracleVector(vectors) => !vectors.is_empty(),
    }
}

/// Whether a write through a view reaches one base relation, and how,
/// decided under `rules` on `body`, the view's bound body (views it names
/// left relations of their names), and `clauses`, what its top-level query
/// wrote that the body does not show; never on its text.
pub fn view_updatability(
    body: &LogicalPlan,
    clauses: QueryClauses,
    rules: ViewUpdateRules,
) -> Result<CreateViewUpdatability> {
    match rules {
        ViewUpdateRules::PostgreSql => postgresql_view_updatability(body, clauses),
        ViewUpdateRules::Oracle => oracle_view_updatability(body, clauses),
    }
}

/// [`view_updatability`] under PostgreSQL's automatic-update rules: one
/// relation (a table or an updatable view) read
/// directly, under its own name or an alias that renames its columns; no
/// DISTINCT, grouping, aggregate, window function, LIMIT/OFFSET (an `OFFSET
/// 0` and a `LIMIT ALL` included), set operation, join, derived table or
/// WITH clause (read or not); a `WHERE` restricts the rows written. A reason
/// is reported in PostgreSQL's order: the written clauses DISTINCT, GROUP BY,
/// HAVING, a set operation, WITH, and LIMIT or OFFSET, in that order, before
/// what the body shows: an aggregate, then a window function, then a FROM
/// clause that is not one relation. Each output column is its expression
/// over the relation's columns, writable when it is one of them, named by the
/// base column's name.
fn postgresql_view_updatability(
    body: &LogicalPlan,
    clauses: QueryClauses,
) -> Result<CreateViewUpdatability> {
    if let Some(reason) = clauses.postgresql_reason() {
        return Ok(CreateViewUpdatability::NotUpdatable(reason));
    }
    let output = body.schema();
    let mut columns = (0..output.fields().len())
        .map(|index| Expr::Column(Column::from(output.qualified_field(index))))
        .collect::<Vec<_>>();
    let mut node = body;
    loop {
        match node {
            LogicalPlan::Projection(projection) => {
                columns = columns
                    .into_iter()
                    .map(|column| through_projection(column, projection))
                    .collect::<Result<_>>()?;
                node = projection.input.as_ref();
            }
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => node = sort.input.as_ref(),
            // The query's LIMIT, OFFSET or FETCH clause, which `clauses`
            // reports; or, when the query wrote none, the zero offset the
            // engine plans a sorted query with to keep its order through SQL
            // lowering, which is no clause of the view's.
            LogicalPlan::Limit(limit) => node = limit.input.as_ref(),
            _ => break,
        }
    }
    let (restriction, relation) = match node {
        LogicalPlan::Filter(filter) => (Some(filter.predicate.clone()), filter.input.as_ref()),
        other => (None, other),
    };
    let (scan, base_names) = match source(relation, clauses.renamed_relation)? {
        Source::Relation { scan, base_names } => (scan, base_names),
        Source::NotARelation(reason) => {
            return Ok(CreateViewUpdatability::NotUpdatable(reason));
        }
    };
    let relation_schema = relation.schema();
    let base_name = |column: &Column| -> Result<String> {
        let index = relation_schema.index_of_column(column)?;
        Ok(base_names[index].clone())
    };
    let over_base = |expression: Expr| -> Result<Expr> {
        expression
            .transform(|expression| match expression {
                Expr::Column(column) => Ok(Transformed::yes(Expr::Column(
                    Column::new_unqualified(base_name(&column)?),
                ))),
                other => Ok(Transformed::no(other)),
            })
            .map(|transformed| transformed.data)
    };
    let columns = output
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, expression)| {
            let expression = expression.unalias_nested().data;
            let write_source = match &expression {
                Expr::Column(column) => Some(base_name(column)?),
                _ => None,
            };
            Ok(CreateViewColumn {
                name: field.name().clone(),
                write_source,
                read_expression: BoundSqlExpression::new(over_base(expression)?),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CreateViewUpdatability::Updatable {
        source: scan.table_name.clone(),
        columns,
        restriction: restriction
            .map(|predicate| over_base(predicate).map(BoundSqlExpression::new))
            .transpose()?,
    })
}

/// `expression`, over the output of `projection`, as an expression over the
/// projection's input.
fn through_projection(expression: Expr, projection: &Projection) -> Result<Expr> {
    expression
        .transform(|expression| match expression {
            Expr::Column(column) => {
                let index = projection.schema.index_of_column(&column)?;
                Ok(Transformed::yes(
                    projection.expr[index].clone().unalias_nested().data,
                ))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
}

/// Where a view's rows come from.
enum Source<'a> {
    /// One relation read directly, and the name of the base column each
    /// column of the relation, as the view's query reads it, stands for.
    Relation {
        scan: &'a TableScan,
        base_names: Vec<String>,
    },
    /// Anything else, and why it is not automatically updatable.
    NotARelation(CreateViewNotUpdatable),
}

/// Where the rows of `relation`, the input of the view's `WHERE` if it has
/// one, come from. `renamed_relation` says that the query names the
/// relation's columns in its alias, which plans as a projection beneath the
/// alias that renames them; a derived table plans as a projection beneath its
/// alias too, and is no relation read directly.
fn source<'a>(relation: &'a LogicalPlan, renamed_relation: bool) -> Result<Source<'a>> {
    let read = |scan: &'a TableScan| Source::Relation {
        scan,
        base_names: scan
            .projected_schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect(),
    };
    let not_a_relation = Source::NotARelation(CreateViewNotUpdatable::NotARelation);
    Ok(match relation {
        LogicalPlan::TableScan(scan) => read(scan),
        LogicalPlan::SubqueryAlias(alias) => match alias.input.as_ref() {
            LogicalPlan::TableScan(scan) => read(scan),
            LogicalPlan::Projection(projection) if renamed_relation => {
                match projection.input.as_ref() {
                    LogicalPlan::TableScan(scan) => match renamed_columns(projection, scan)? {
                        Some(base_names) => Source::Relation { scan, base_names },
                        None => not_a_relation,
                    },
                    _ => not_a_relation,
                }
            }
            _ => not_a_relation,
        },
        other => Source::NotARelation(not_updatable_because(other)),
    })
}

/// The base column name each output of `projection`, the projection that
/// renames the columns of `scan`, stands for; `None` when an output is no
/// column of the scan or two outputs are one column.
fn renamed_columns(projection: &Projection, scan: &TableScan) -> Result<Option<Vec<String>>> {
    let mut names = Vec::with_capacity(projection.expr.len());
    for expression in &projection.expr {
        let Expr::Column(column) = expression.clone().unalias_nested().data else {
            return Ok(None);
        };
        let index = scan.projected_schema.index_of_column(&column)?;
        let name = scan.projected_schema.field(index).name();
        if names.contains(name) {
            return Ok(None);
        }
        names.push(name.clone());
    }
    Ok(Some(names))
}

/// Why a view whose rows come from `plan`, which is not one relation read
/// directly, is not automatically updatable, for a query that wrote none of
/// the clauses [`QueryClauses`] reports. PostgreSQL reports an aggregate
/// before a window function and both before a FROM clause that is not one
/// relation; the window functions of a query that aggregates are computed
/// over its aggregate.
fn not_updatable_because(plan: &LogicalPlan) -> CreateViewNotUpdatable {
    match plan {
        LogicalPlan::Aggregate(_) => CreateViewNotUpdatable::Aggregate,
        LogicalPlan::Window(window) => match not_updatable_because(window.input.as_ref()) {
            CreateViewNotUpdatable::Aggregate => CreateViewNotUpdatable::Aggregate,
            _ => CreateViewNotUpdatable::WindowFunction,
        },
        LogicalPlan::Join(_) => CreateViewNotUpdatable::Join,
        LogicalPlan::Filter(filter) => not_updatable_because(filter.input.as_ref()),
        _ => CreateViewNotUpdatable::NotARelation,
    }
}

/// [`view_updatability`] under Oracle's rules for a view over one table, as
/// Oracle 23ai decides them (astrm/ora/VW4, FACTS heading 2). The view reads
/// one table directly, under an alias, or through derived tables and the
/// queries of a WITH clause, which Oracle merges into the view's query: each
/// level's projection maps the view's columns onto the table's, and each
/// level's WHERE restricts the rows a write reaches. An ORDER BY is no
/// reason. A set operation, DISTINCT, GROUP BY, HAVING, an aggregate, an
/// analytic function (ROWNUM in the select list binds as one), a FETCH clause
/// and a ROWNUM bound in the WHERE (which binds as the query's row limit)
/// make the view carry no write. An OFFSET clause, or a derived table that
/// skips or bounds rows, leaves the view's columns no columns of the table. A
/// column computed from the table's columns is read but not written, and the
/// view carries writes through its other columns.
///
/// Not decided here: a view over a join, which Oracle writes through its
/// key-preserved table. The published profile does not claim it, and such a
/// view carries no write. Two behaviours of the measured release are not
/// imitated: an INSERT through a GROUP BY view reaching the base table, and a
/// DISTINCT view whose select list includes the table's key carrying writes.
/// A GROUP BY or DISTINCT view, at the top or in a derived table, carries no
/// write.
fn oracle_view_updatability(
    body: &LogicalPlan,
    clauses: QueryClauses,
) -> Result<CreateViewUpdatability> {
    if let Some(reason) = clauses.oracle_reason() {
        return Ok(CreateViewUpdatability::NotUpdatable(reason));
    }
    let output = body.schema();
    let mut columns = (0..output.fields().len())
        .map(|index| Expr::Column(Column::from(output.qualified_field(index))))
        .collect::<Vec<_>>();
    // Each level's WHERE, outermost first, over the node the walk is at.
    let mut restrictions = Vec::new();
    let mut node = body;
    let scan = loop {
        match node {
            LogicalPlan::Projection(projection) => {
                columns = columns
                    .into_iter()
                    .map(|expression| through_projection(expression, projection))
                    .collect::<Result<_>>()?;
                restrictions = restrictions
                    .into_iter()
                    .map(|expression| through_projection(expression, projection))
                    .collect::<Result<_>>()?;
                node = projection.input.as_ref();
            }
            LogicalPlan::SubqueryAlias(alias) => {
                columns = columns
                    .into_iter()
                    .map(|expression| through_alias(expression, alias))
                    .collect::<Result<_>>()?;
                restrictions = restrictions
                    .into_iter()
                    .map(|expression| through_alias(expression, alias))
                    .collect::<Result<_>>()?;
                node = alias.input.as_ref();
            }
            LogicalPlan::Filter(filter) => {
                restrictions.push(filter.predicate.clone());
                node = filter.input.as_ref();
            }
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => node = sort.input.as_ref(),
            // The view's own LIMIT, OFFSET and FETCH clauses were refused
            // above, so a Limit is the barrier the engine plans beneath a
            // sorted query, or a clause of a derived table or a WITH query
            // (with or without an alias) the view reads.
            LogicalPlan::Limit(limit) => {
                if !is_order_barrier(limit)? {
                    return Ok(CreateViewUpdatability::NotUpdatable(
                        CreateViewNotUpdatable::UnmergeableRowSource,
                    ));
                }
                node = limit.input.as_ref();
            }
            LogicalPlan::TableScan(scan) => break scan,
            other => {
                return Ok(CreateViewUpdatability::NotUpdatable(
                    oracle_not_updatable_because(other),
                ));
            }
        }
    };
    let base_name = |column: &Column| -> Result<String> {
        let index = scan.projected_schema.index_of_column(column)?;
        Ok(scan.projected_schema.field(index).name().clone())
    };
    let over_base = |expression: Expr| -> Result<Expr> {
        expression
            .transform(|expression| match expression {
                Expr::Column(column) => Ok(Transformed::yes(Expr::Column(
                    Column::new_unqualified(base_name(&column)?),
                ))),
                other => Ok(Transformed::no(other)),
            })
            .map(|transformed| transformed.data)
    };
    let columns = output
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, expression)| {
            let expression = expression.unalias_nested().data;
            let write_source = match &expression {
                Expr::Column(column) => Some(base_name(column)?),
                _ => None,
            };
            Ok(CreateViewColumn {
                name: field.name().clone(),
                write_source,
                read_expression: BoundSqlExpression::new(over_base(expression)?),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CreateViewUpdatability::Updatable {
        source: scan.table_name.clone(),
        columns,
        restriction: conjunction(restrictions)
            .map(over_base)
            .transpose()?
            .map(BoundSqlExpression::new),
    })
}

/// `expression`, over the output of `alias`, as an expression over the
/// alias's input: the alias names the same columns, position by position,
/// under its own qualifier.
fn through_alias(expression: Expr, alias: &SubqueryAlias) -> Result<Expr> {
    expression
        .transform(|expression| match expression {
            Expr::Column(column) => {
                let index = alias.schema.index_of_column(&column)?;
                Ok(Transformed::yes(Expr::Column(Column::from(
                    alias.input.schema().qualified_field(index),
                ))))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
}

/// Whether `limit` is the zero offset the engine plans beneath a sorted query
/// to keep its order through SQL lowering, rather than a clause a derived
/// table or a WITH query wrote: no row count and a zero offset over the
/// sorted rows, the projections above the sort included. A written `OFFSET
/// 0` over a sorted derived table plans the same and is read as that barrier.
fn is_order_barrier(limit: &Limit) -> Result<bool> {
    Ok(limit.fetch.is_none()
        && matches!(limit.get_skip_type()?, SkipType::Literal(0))
        && is_sorted_beneath_projections(limit.input.as_ref()))
}

fn is_sorted_beneath_projections(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::Sort(sort) => sort.fetch.is_none(),
        LogicalPlan::Projection(projection) => {
            is_sorted_beneath_projections(projection.input.as_ref())
        }
        _ => false,
    }
}

/// Why a view whose rows come from `plan` carries no write under Oracle's
/// rules, `plan` being no table, alias, derived table or WITH query read
/// through its projections, restrictions and sort.
fn oracle_not_updatable_because(plan: &LogicalPlan) -> CreateViewNotUpdatable {
    match plan {
        LogicalPlan::Aggregate(_) => CreateViewNotUpdatable::Aggregate,
        LogicalPlan::Window(_) => CreateViewNotUpdatable::WindowFunction,
        LogicalPlan::Distinct(_) => CreateViewNotUpdatable::Distinct,
        LogicalPlan::Union(_) => CreateViewNotUpdatable::SetOperation,
        LogicalPlan::Join(_) => CreateViewNotUpdatable::Join,
        _ => CreateViewNotUpdatable::NotARelation,
    }
}
