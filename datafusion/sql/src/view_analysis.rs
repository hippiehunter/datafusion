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
use datafusion_expr::logical_plan::{Projection, TableScan};
use datafusion_expr::{
    BoundSqlExpression, CreateViewColumn, CreateViewNotUpdatable, CreateViewUpdatability,
    Expr, LogicalPlan,
};
use sqlparser::ast::{GroupByExpr, Query, SetExpr, TableFactor};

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
    fn reason(self) -> Option<CreateViewNotUpdatable> {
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
/// decided on `body`, the view's bound body (views it names left relations
/// of their names), and `clauses`, what its top-level query wrote that the
/// body does not show; never on its text. The rules are PostgreSQL's
/// automatic-update rules: one relation (a table or an updatable view) read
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
pub fn view_updatability(
    body: &LogicalPlan,
    clauses: QueryClauses,
) -> Result<CreateViewUpdatability> {
    if let Some(reason) = clauses.reason() {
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
