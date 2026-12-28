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

use arrow::datatypes::FieldRef;
use datafusion_common::{Column, DFSchema, Result, internal_datafusion_err};
use datafusion_expr::bound_row::{RowReads, bound_row_column, rewrite_row_reads};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::logical_plan::{Projection, SubqueryAlias, TableScan};
use datafusion_expr::utils::{conjunction, is_system_column};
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
/// and keeps none of the unread ones; plans the query's ORDER BY as a Sort a
/// derived table's ORDER BY also plans as; plans DISTINCT, a `UNION` and an
/// `INTERSECT` alike as a Distinct;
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
    /// The query has an ORDER BY clause.
    pub order_by: bool,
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
    /// The query's select numbers its own rows: it writes the dialect's
    /// row-number pseudocolumn in its own clauses. `QueryClauses::of` reads
    /// syntax alone and leaves it false; `SqlToRel::query_clauses` decides
    /// it.
    pub row_number: bool,
}

impl QueryClauses {
    /// The clauses `query` wrote.
    pub fn of(query: &Query) -> Self {
        let own = Self {
            with_clause: query.with.is_some(),
            order_by: query.order_by.is_some(),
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
                    order_by: own.order_by || enclosed.order_by,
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
            // The query's own ORDER BY; any ordering below it is a derived
            // table's, which is no relation read directly.
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => node = sort.input.as_ref(),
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
    let base_row = BaseRow {
        read_as: relation.schema(),
        base_names: &base_names,
    };
    let columns = output
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, expression)| {
            let expression = expression.unalias_nested().data;
            let write_source = match &expression {
                Expr::Column(column) => {
                    let index = base_row.read_as.index_of_column(column)?;
                    (!is_system_column(base_row.read_as.field(index)))
                        .then(|| base_names[index].clone())
                }
                _ => None,
            };
            Ok(CreateViewColumn {
                name: field.name().clone(),
                write_source,
                read_expression: base_row.bound(expression)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CreateViewUpdatability::Updatable {
        source: scan.table_name.clone(),
        columns,
        restriction: restriction
            .map(|predicate| base_row.bound(predicate))
            .transpose()?,
    })
}

/// The row of a view's relation, as the view's query reads it. An expression
/// moves from it to the relation's own row: a column it reads itself is the
/// base column's name, and one a subquery of it reads is that name under
/// [`BOUND_ROW`](datafusion_expr::bound_row::BOUND_ROW).
struct BaseRow<'a> {
    /// The columns the view's query names, position by position with
    /// `base_names`.
    read_as: &'a DFSchema,
    base_names: &'a [String],
}

impl BaseRow<'_> {
    fn name(&self, column: &Column) -> Result<String> {
        Ok(self.base_names[self.read_as.index_of_column(column)?].clone())
    }

    fn bound(&self, expression: Expr) -> Result<BoundSqlExpression> {
        rewrite_row_reads(expression, self).map(BoundSqlExpression::new)
    }
}

impl RowReads for BaseRow<'_> {
    fn is_row(&self, column: &Column) -> bool {
        self.read_as.has_column(column)
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        Ok(Expr::Column(Column::new_unqualified(self.name(column)?)))
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        let index = self
            .base_names
            .iter()
            .position(|name| name == &column.name)
            .ok_or_else(|| {
                internal_datafusion_err!("the view's relation has no column {column}")
            })?;
        let field = self.read_as.field(index).as_ref().clone();
        Ok((
            FieldRef::new(field.with_name(&column.name)),
            bound_row_column(&column.name),
        ))
    }
}

/// `expression`, over the output of `projection`, as an expression over the
/// projection's input.
fn through_projection(expression: Expr, projection: &Projection) -> Result<Expr> {
    rewrite_row_reads(
        expression,
        &InputRow {
            output: &projection.schema,
            input: projection.input.schema(),
            computed: &|index| projection.expr[index].clone().unalias_nested().data,
        },
    )
}

/// The row an operator reads, for an expression over the row it returns.
struct InputRow<'a> {
    output: &'a DFSchema,
    input: &'a DFSchema,
    /// What each column of the output is over the input.
    computed: &'a dyn Fn(usize) -> Expr,
}

impl RowReads for InputRow<'_> {
    fn is_row(&self, column: &Column) -> bool {
        self.output.has_column(column)
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        Ok((self.computed)(self.output.index_of_column(column)?))
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        let (_, field) = self.input.qualified_field_from_column(column)?;
        Ok((FieldRef::clone(field), column.clone()))
    }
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
    // The rows of a past state are not those a write would change.
    if reads_a_past_state(relation) {
        return Ok(not_a_relation);
    }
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

/// Whether the relation `plan` reads directly is read `AS OF SYSTEM TIME`.
fn reads_a_past_state(plan: &LogicalPlan) -> bool {
    match plan {
        LogicalPlan::TableScan(scan) => scan.version.is_some(),
        LogicalPlan::SubqueryAlias(alias) => reads_a_past_state(&alias.input),
        LogicalPlan::Projection(projection) => reads_a_past_state(&projection.input),
        _ => false,
    }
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
/// Oracle 23ai decides them. The view reads
/// one table directly, under an alias, or through derived tables and the
/// queries of a WITH clause, which Oracle merges into the view's query: each
/// level's projection maps the view's columns onto the table's, and each
/// level's WHERE restricts the rows a write reaches. The view's own ORDER BY
/// is no reason. A set operation, DISTINCT, GROUP BY, HAVING, an aggregate, an
/// analytic function, a FETCH clause and ROWNUM in the view's own block
/// make the view carry no write. An OFFSET clause, or a derived table that
/// orders, skips, bounds or numbers (ROWNUM) its rows, leaves the view's
/// columns no columns of the table. A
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
    let mut view_order = clauses.order_by;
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
            // The view's own ORDER BY, the first sort above every query block
            // it reads.
            LogicalPlan::Sort(sort) if view_order && sort.fetch.is_none() => {
                view_order = false;
                node = sort.input.as_ref();
            }
            // The view's own LIMIT, OFFSET and FETCH clauses were refused
            // above, so a sort or a Limit here is a derived table's or a WITH
            // query's: Oracle merges no ordered, skipping or bounded query
            // block into the view's (ORA-01733 with or without
            // `OFFSET 0 ROWS`).
            LogicalPlan::Sort(_) | LogicalPlan::Limit(_) => {
                return Ok(CreateViewUpdatability::NotUpdatable(
                    CreateViewNotUpdatable::UnmergeableRowSource,
                ));
            }
            // The first counter reached numbers the view's own block when its
            // select writes ROWNUM (ORA-01732); otherwise it numbers a derived
            // table's or WITH query's rows, which Oracle does not merge
            // (ORA-01733/01752).
            other if RowCounter::of(other).is_some() => {
                return Ok(CreateViewUpdatability::NotUpdatable(if clauses.row_number {
                    CreateViewNotUpdatable::RowLimit
                } else {
                    CreateViewNotUpdatable::UnmergeableRowSource
                }));
            }
            LogicalPlan::TableScan(scan) => break scan,
            other => {
                return Ok(CreateViewUpdatability::NotUpdatable(
                    oracle_not_updatable_because(other),
                ));
            }
        }
    };
    let base_names = scan
        .projected_schema
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    let base_row = BaseRow {
        read_as: &scan.projected_schema,
        base_names: &base_names,
    };
    let columns = output
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, expression)| {
            let expression = expression.unalias_nested().data;
            let write_source = match &expression {
                Expr::Column(column) => Some(base_row.name(column)?),
                _ => None,
            };
            Ok(CreateViewColumn {
                name: field.name().clone(),
                write_source,
                read_expression: base_row.bound(expression)?,
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CreateViewUpdatability::Updatable {
        source: scan.table_name.clone(),
        columns,
        restriction: conjunction(restrictions)
            .map(|restriction| base_row.bound(restriction))
            .transpose()?,
    })
}

/// `expression`, over the output of `alias`, as an expression over the
/// alias's input: the alias names the same columns, position by position,
/// under its own qualifier.
fn through_alias(expression: Expr, alias: &SubqueryAlias) -> Result<Expr> {
    let input = alias.input.schema();
    rewrite_row_reads(
        expression,
        &InputRow {
            output: &alias.schema,
            input,
            computed: &|index| Expr::Column(Column::from(input.qualified_field(index))),
        },
    )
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
