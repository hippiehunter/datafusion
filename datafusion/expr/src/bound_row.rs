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

//! Expressions over one row whose subqueries read that row too.
//!
//! An expression an updatable view has over its base relation (its
//! restriction, or what an output column is computed from) reads the
//! relation's row in two ways: its own columns, which are unqualified, and
//! outer references inside its subqueries. A subquery can read a relation of
//! any name, the base relation's included, so an outer reference under the
//! base relation's name could be taken for a relation of the subquery. Such
//! an expression names its row [`BOUND_ROW`] there, which no SQL text can
//! name a relation.
//!
//! [`rewrite_row_reads`] moves an expression from one row to another, at
//! every depth.
//!
//! The binder can meet the same clash. `schema.relation.column` passes by a
//! relation that has the name as an alias alone and reads the row of a query
//! further out, whose columns may be named by that same bare name. It names
//! such a column by [`hidden_column`] until the nearer relations are renamed
//! ([`read_hidden_columns`]).

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::FieldRef;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchemaRef, Result, Spans, TableReference, internal_err,
};

use crate::expr::Alias;
use crate::expr_rewriter::NamePreserver;
use crate::logical_plan::{LogicalPlan, Subquery, SubqueryAlias};
use crate::{Expr, LogicalPlanBuilder};

/// The relation the subqueries of an expression over one row name that row
/// by. An SQL identifier holds no NUL.
pub const BOUND_ROW: &str = "row\0";

/// What begins the name [`renamed_apart`] gives a subquery's relation. An SQL
/// identifier holds no NUL.
const RENAMED_APART: &str = "inner\0";

/// What begins the schema a [`hidden_column`] names its relation in. An SQL
/// identifier holds no NUL.
const HIDDEN: &str = "outer\0";

/// The name the query gave the relation named `name`: `name` itself, unless the
/// relation was renamed because its name hid a row read past it.
pub fn written_relation_name(name: &str) -> &str {
    name.strip_prefix(RENAMED_APART).unwrap_or(name)
}

/// `column`, a column of the enclosing query at `level` (the outermost is 0),
/// as a query inside a nearer one reads it that has a relation of the same
/// name. The name stands until the query read at `level` is complete, whose
/// nearer relations [`read_hidden_columns`] then renames.
pub fn hidden_column(level: usize, column: &Column) -> Column {
    let relation = column.relation.as_ref().map(|relation| {
        TableReference::partial(format!("{HIDDEN}{level}"), relation.table())
    });
    Column::new(relation, column.name.as_str())
}

/// The level of the enclosing query a [`hidden_column`] is of, `None` for any
/// other column.
pub fn hidden_level(column: &Column) -> Option<usize> {
    let schema = column.relation.as_ref()?.schema()?;
    schema.strip_prefix(HIDDEN)?.parse().ok()
}

/// `column` as the query it is of names it: a [`hidden_column`] under its
/// relation's own name, and any other column as it is.
pub fn column_of_its_query(column: &Column) -> Column {
    match &column.relation {
        Some(relation) if hidden_level(column).is_some() => Column::new(
            Some(TableReference::bare(relation.table())),
            column.name.as_str(),
        ),
        _ => column.clone(),
    }
}

/// `plan`, a query that the one at `level` reads, with every
/// [`hidden_column`] of that level under its own name, and the relations of
/// `plan` that have the name renamed as [`renamed_apart`] renames them.
pub fn read_hidden_columns(plan: LogicalPlan, level: usize) -> Result<LogicalPlan> {
    let mut hidden: HashSet<TableReference> = HashSet::new();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expression| {
            expression.apply(|node| {
                if let Expr::OuterReferenceColumn(_, column) = node
                    && hidden_level(column) == Some(level)
                {
                    hidden.extend(column_of_its_query(column).relation);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })?;
    if hidden.is_empty() {
        return Ok(plan);
    }
    // A reference with no relation of the name between it and the row of
    // `level` reads that row by the name as it is. It is marked too, so that
    // the renaming leaves it alone.
    let captured = Cell::new(false);
    let is_row = |column: &Column| {
        column
            .relation
            .as_ref()
            .is_some_and(|relation| hidden.contains(relation))
    };
    let outer = |field: &FieldRef, column: &Column| {
        Ok(Expr::OuterReferenceColumn(
            Arc::clone(field),
            hidden_column(level, column),
        ))
    };
    let mut query = Subquery {
        subquery: Arc::new(plan),
        outer_ref_columns: Vec::new(),
        spans: Spans::new(),
    };
    RowWalk {
        is_row: &is_row,
        outer: &outer,
        captured: &captured,
    }
    .subquery(&mut query, &mut Vec::new())?;
    let marker = format!("{HIDDEN}{level}");
    rename_relations(Arc::unwrap_or_clone(query.subquery), &|relation| {
        if hidden.contains(relation) {
            apart(relation)
        } else if relation.schema() == Some(marker.as_str()) {
            Some(TableReference::bare(relation.table()))
        } else {
            None
        }
    })
}

/// Whether `column`, an outer reference of a subquery, reads the row the
/// expression holding the subquery is over by the name [`BOUND_ROW`].
pub fn reads_bound_row(column: &Column) -> bool {
    matches!(&column.relation, Some(TableReference::Bare { table }) if table.as_ref() == BOUND_ROW)
}

/// The column `name` of the row an expression is over, as the expression's
/// subqueries read it.
pub fn bound_row_column(name: impl Into<String>) -> Column {
    Column::new(Some(TableReference::bare(BOUND_ROW)), name)
}

/// How an expression over one row is moved to another.
pub trait RowReads {
    /// Whether `column`, an outer reference that no relation between it and
    /// the expression has, reads the row the expression is over.
    fn is_row(&self, column: &Column) -> bool;

    /// What `column`, a column the expression reads itself or a reference
    /// [`Self::is_row`] accepts, is over the row the expression moves to.
    fn read(&self, column: &Column) -> Result<Expr>;

    /// How a subquery reads `column`, a column of an expression
    /// [`Self::read`] returned.
    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)>;
}

/// `expression`, which is over one row, over the row `reads` moves it to,
/// inside its subqueries as well as in itself.
pub fn rewrite_row_reads(expression: Expr, reads: &dyn RowReads) -> Result<Expr> {
    let captured = Cell::new(false);
    let is_row = |column: &Column| reads.is_row(column);
    let outer = |_: &FieldRef, column: &Column| read_by_subquery(reads, column);
    let walk = RowWalk {
        is_row: &is_row,
        outer: &outer,
        captured: &captured,
    };
    let moved = moved(expression.clone(), reads, &walk)?;
    if !captured.get() {
        return Ok(moved);
    }
    apart_and_moved(expression, reads)
}

/// [`rewrite_row_reads`] for an expression one of whose subqueries reads a
/// relation by the name the row it moves to has: the subqueries' relations
/// are renamed first.
fn apart_and_moved(expression: Expr, reads: &dyn RowReads) -> Result<Expr> {
    let captured = Cell::new(false);
    let named: RefCell<HashMap<String, Column>> = RefCell::default();
    let is_row = |column: &Column| reads.is_row(column);
    let outer = |field: &FieldRef, column: &Column| {
        named
            .borrow_mut()
            .insert(column.name.clone(), column.clone());
        Ok(Expr::OuterReferenceColumn(
            Arc::clone(field),
            bound_row_column(column.name.clone()),
        ))
    };
    let expression = RowWalk {
        is_row: &is_row,
        outer: &outer,
        captured: &captured,
    }
    .subqueries_of(expression)?;
    let expression = renamed_apart(expression)?;
    let outer = |_: &FieldRef, column: &Column| match named.borrow().get(&column.name) {
        Some(column) => read_by_subquery(reads, column),
        None => internal_err!("no reference to the row was named {column}"),
    };
    let moved = moved(
        expression,
        reads,
        &RowWalk {
            is_row: &reads_bound_row,
            outer: &outer,
            captured: &captured,
        },
    )?;
    if captured.get() {
        return internal_err!(
            "a relation of a subquery hides the row its expression is over"
        );
    }
    Ok(moved)
}

/// `expression` with the columns it reads itself as `reads` moves them, and
/// its subqueries as `walk` rewrites them.
fn moved(expression: Expr, reads: &dyn RowReads, walk: &RowWalk<'_>) -> Result<Expr> {
    walk.subqueries_of(expression)?
        .transform_down(|node| match node {
            Expr::Column(column) => Ok(Transformed::new(
                reads.read(&column)?,
                true,
                TreeNodeRecursion::Jump,
            )),
            node => Ok(Transformed::no(node)),
        })
        .map(|transformed| transformed.data)
}

/// What a subquery reads for the row's `column`.
fn read_by_subquery(reads: &dyn RowReads, column: &Column) -> Result<Expr> {
    reads
        .read(column)?
        .transform(|node| {
            let Expr::Column(column) = &node else {
                return Ok(Transformed::no(node));
            };
            let (field, column) = reads.outer(column)?;
            Ok(Transformed::yes(Expr::OuterReferenceColumn(field, column)))
        })
        .map(|read| read.data)
}

/// The relations of each query between an expression and a subquery inside
/// it, outermost first.
type Enclosing = Vec<Vec<DFSchemaRef>>;

/// Whether a query of `enclosing` has the column an outer reference to
/// `column` names. The binder names an outer column as its query has it, so a
/// reference without a relation is to a column without one, and to no
/// relation's column of the same name.
fn found_in(enclosing: &Enclosing, column: &Column) -> bool {
    enclosing
        .iter()
        .flatten()
        .any(|schema| match &column.relation {
            Some(_) => schema.has_column(column),
            None => schema.iter().any(|(relation, field)| {
                relation.is_none() && field.name() == &column.name
            }),
        })
}

/// The relations of the query `plan`, under the names its expressions read
/// them by: a table read under an alias has the alias alone.
fn schemas_of(plan: &LogicalPlan) -> Result<Vec<DFSchemaRef>> {
    let mut schemas = Vec::new();
    plan.apply(|node| {
        schemas.push(Arc::clone(node.schema()));
        Ok(match node {
            LogicalPlan::SubqueryAlias(alias)
                if matches!(alias.input.as_ref(), LogicalPlan::TableScan(_)) =>
            {
                TreeNodeRecursion::Jump
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(schemas)
}

/// A rewrite of the references an expression's subqueries make to the row
/// the expression is over.
struct RowWalk<'a> {
    /// Whether an outer reference that no relation between it and the
    /// expression has reads the row.
    is_row: &'a dyn Fn(&Column) -> bool,
    /// What such a reference becomes.
    outer: &'a dyn Fn(&FieldRef, &Column) -> Result<Expr>,
    /// Set when a rewritten reference names a relation of a query between it
    /// and the expression.
    captured: &'a Cell<bool>,
}

impl RowWalk<'_> {
    fn subqueries_of(&self, expression: Expr) -> Result<Expr> {
        expression
            .transform_down(|mut node| {
                let changed = match node.subquery_mut() {
                    Some(subquery) => self.subquery(subquery, &mut Vec::new())?,
                    None => false,
                };
                Ok(Transformed::new(node, changed, TreeNodeRecursion::Continue))
            })
            .map(|transformed| transformed.data)
    }

    /// Rewrite `subquery`, inside the queries `enclosing`, and tell whether
    /// it reads the row.
    fn subquery(
        &self,
        subquery: &mut Subquery,
        enclosing: &mut Enclosing,
    ) -> Result<bool> {
        let own = schemas_of(&subquery.subquery)?;
        let plan = self.plan(subquery.subquery.as_ref().clone(), &own, enclosing)?;
        if !plan.transformed {
            return Ok(false);
        }
        subquery.subquery = Arc::new(plan.data);
        let mut references = Vec::new();
        for reference in std::mem::take(&mut subquery.outer_ref_columns) {
            let read = match &reference {
                Expr::OuterReferenceColumn(field, column) => {
                    self.row_read(field, column, enclosing)?
                }
                _ => None,
            };
            for reference in outer_references(&read.unwrap_or(reference))? {
                if !references.contains(&reference) {
                    references.push(reference);
                }
            }
        }
        subquery.outer_ref_columns = references;
        Ok(true)
    }

    /// `node`, an operator of the query whose relations are `own`.
    fn plan(
        &self,
        node: LogicalPlan,
        own: &[DFSchemaRef],
        enclosing: &mut Enclosing,
    ) -> Result<Transformed<LogicalPlan>> {
        // A LATERAL item reads the items to its left before the queries
        // around its own.
        if let LogicalPlan::Subquery(mut lateral) = node {
            enclosing.push(own.to_vec());
            let changed = self.subquery(&mut lateral, enclosing);
            enclosing.pop();
            return Ok(Transformed::new(
                LogicalPlan::Subquery(lateral),
                changed?,
                TreeNodeRecursion::Continue,
            ));
        }
        let node = node.map_children(|child| self.plan(child, own, enclosing))?;
        let names = NamePreserver::new(&node.data);
        let node = node.transform_data(|node| {
            node.map_expressions(|expression| {
                let name = names.save(&expression);
                self.expression(expression, own, enclosing)?
                    .map_data(|expression| Ok(name.restore(expression)))
            })
        })?;
        if node.transformed {
            node.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(node)
        }
    }

    fn expression(
        &self,
        expression: Expr,
        own: &[DFSchemaRef],
        enclosing: &mut Enclosing,
    ) -> Result<Transformed<Expr>> {
        expression.transform_down(|mut node| {
            if let Expr::OuterReferenceColumn(field, column) = &node {
                return Ok(match self.row_read(field, column, enclosing)? {
                    Some(read) => Transformed::new(read, true, TreeNodeRecursion::Jump),
                    None => Transformed::no(node),
                });
            }
            let changed = match node.subquery_mut() {
                Some(subquery) => {
                    enclosing.push(own.to_vec());
                    let changed = self.subquery(subquery, enclosing);
                    enclosing.pop();
                    changed?
                }
                None => false,
            };
            Ok(Transformed::new(node, changed, TreeNodeRecursion::Continue))
        })
    }

    /// What a subquery inside the queries `enclosing` reads for its outer
    /// reference `column`, `None` when that is no column of the row.
    fn row_read(
        &self,
        field: &FieldRef,
        column: &Column,
        enclosing: &Enclosing,
    ) -> Result<Option<Expr>> {
        if found_in(enclosing, column) || !(self.is_row)(column) {
            return Ok(None);
        }
        let read = (self.outer)(field, column)?;
        for reference in outer_references(&read)? {
            if let Expr::OuterReferenceColumn(_, column) = &reference
                && found_in(enclosing, column)
            {
                self.captured.set(true);
            }
        }
        Ok(Some(read))
    }
}

/// The references `expression`, read by a subquery, makes to the queries
/// around that subquery.
fn outer_references(expression: &Expr) -> Result<Vec<Expr>> {
    let mut references = Vec::new();
    expression.apply(|node| {
        if matches!(node, Expr::OuterReferenceColumn(..)) {
            references.push(node.clone());
        }
        if let Some(subquery) = node.subquery() {
            references.extend(subquery.outer_ref_columns.iter().cloned());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(references)
}

/// The name of the relation `relation` of a subquery in
/// [`renamed_apart`]'s result, `None` for the row itself and for a name that
/// is one already.
fn apart(relation: &TableReference) -> Option<TableReference> {
    let table = relation.table();
    (table != BOUND_ROW && !table.starts_with(RENAMED_APART))
        .then(|| TableReference::bare(format!("{RENAMED_APART}{relation}")))
}

/// The new name of a relation, `None` for one that keeps its name.
type NewName<'a> = &'a dyn Fn(&TableReference) -> Option<TableReference>;

fn rename_column(column: &mut Column, names: NewName<'_>) -> bool {
    let Some(name) = column.relation.as_ref().and_then(names) else {
        return false;
    };
    column.relation = Some(name);
    true
}

/// The outer references `subquery` declares, under their relations' new
/// names.
fn rename_declared(subquery: &mut Subquery, names: NewName<'_>) {
    for reference in &mut subquery.outer_ref_columns {
        if let Expr::OuterReferenceColumn(_, column) = reference {
            rename_column(column, names);
        }
    }
}

fn rename_references(
    expression: Expr,
    names: NewName<'_>,
) -> Result<Transformed<Expr>> {
    expression.transform_down(|mut node| {
        let changed = match &mut node {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                rename_column(column, names)
            }
            Expr::Alias(Alias {
                relation: Some(relation),
                ..
            }) => match names(relation) {
                Some(name) => {
                    *relation = name;
                    true
                }
                None => false,
            },
            node => match node.subquery_mut() {
                Some(subquery) => {
                    rename_declared(subquery, names);
                    true
                }
                None => false,
            },
        };
        Ok(Transformed::new(node, changed, TreeNodeRecursion::Continue))
    })
}

/// `plan`, a subquery, and the subqueries inside it, with each relation they
/// read that `names` gives a new name renamed.
fn rename_relations(plan: LogicalPlan, names: NewName<'_>) -> Result<LogicalPlan> {
    plan.transform_up_with_subqueries(|node| match node {
        LogicalPlan::TableScan(scan) => {
            let name = names(&scan.table_name);
            let scan = LogicalPlan::TableScan(scan);
            match name {
                Some(name) => LogicalPlanBuilder::from(scan)
                    .alias(name)?
                    .build()
                    .map(Transformed::yes),
                None => Ok(Transformed::no(scan)),
            }
        }
        LogicalPlan::SubqueryAlias(alias) => match names(&alias.alias) {
            Some(name) => SubqueryAlias::try_new(alias.input, name)
                .map(|alias| Transformed::yes(LogicalPlan::SubqueryAlias(alias))),
            None => Ok(Transformed::no(LogicalPlan::SubqueryAlias(alias))),
        },
        LogicalPlan::Subquery(mut lateral) => {
            rename_declared(&mut lateral, names);
            Ok(Transformed::yes(LogicalPlan::Subquery(lateral)))
        }
        node => {
            let outputs = NamePreserver::new(&node);
            node.map_expressions(|expression| {
                // A column is output under its relation's new name; any
                // other expression keeps the name it had.
                let follows_relation = matches!(
                    &expression,
                    Expr::Column(_)
                        | Expr::Alias(Alias {
                            relation: Some(_),
                            ..
                        })
                );
                let name = outputs.save(&expression);
                rename_references(expression, names)?.map_data(|expression| {
                    Ok(if follows_relation {
                        expression
                    } else {
                        name.restore(expression)
                    })
                })
            })?
            .map_data(LogicalPlan::recompute_schema)
        }
    })
    .map(|renamed| renamed.data)
}

/// `expression`, over a row its subqueries name [`BOUND_ROW`], with the
/// relations its subqueries read renamed to names no statement gives one.
/// Each keeps its columns, and every reference to it follows the new name.
fn renamed_apart(expression: Expr) -> Result<Expr> {
    expression
        .transform_down(|mut node| {
            let changed = match node.subquery_mut() {
                Some(subquery) => {
                    let plan = subquery.subquery.as_ref().clone();
                    subquery.subquery = Arc::new(rename_relations(plan, &apart)?);
                    true
                }
                None => false,
            };
            Ok(Transformed::new(node, changed, TreeNodeRecursion::Continue))
        })
        .map(|renamed| renamed.data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr_fn::{exists, out_ref_col};
    use crate::logical_plan::table_scan;
    use crate::{col, lit};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::{DFSchema, ExprSchema};

    fn table(name: &str) -> LogicalPlanBuilder {
        let schema = Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("city", DataType::Utf8, true),
        ]);
        table_scan(Some(name), &schema, None).unwrap()
    }

    fn row(name: &str) -> DFSchema {
        table(name).build().unwrap().schema().as_ref().clone()
    }

    /// The row of a relation, moved to the row a view keeps its expressions
    /// over.
    struct ToBoundRow(DFSchema);

    impl RowReads for ToBoundRow {
        fn is_row(&self, column: &Column) -> bool {
            self.0.has_column(column)
        }

        fn read(&self, column: &Column) -> Result<Expr> {
            Ok(Expr::Column(Column::new_unqualified(column.name.clone())))
        }

        fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
            let field = self.0.field_with_unqualified_name(&column.name)?;
            Ok((Arc::clone(field), bound_row_column(column.name.clone())))
        }
    }

    /// The row a view keeps its expressions over, moved to the row of a scan
    /// `offset` from it.
    struct ToScan {
        scan: DFSchema,
        offset: Option<i32>,
    }

    impl RowReads for ToScan {
        fn is_row(&self, column: &Column) -> bool {
            reads_bound_row(column)
        }

        fn read(&self, column: &Column) -> Result<Expr> {
            let read = Expr::Column(Column::from(
                self.scan
                    .qualified_field_with_unqualified_name(&column.name)?,
            ));
            Ok(match self.offset {
                Some(offset) => read + lit(offset),
                None => read,
            })
        }

        fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
            let field = self.scan.field_from_column(column)?;
            Ok((Arc::clone(field), column.clone()))
        }
    }

    fn to_scan(name: &str) -> ToScan {
        ToScan {
            scan: row(name),
            offset: None,
        }
    }

    /// The names of the outer references inside the subqueries of
    /// `expression`.
    fn references(expression: &Expr) -> Vec<String> {
        let mut found = Vec::new();
        let subquery = expression.subquery().expect("a subquery");
        subquery
            .subquery
            .apply_with_subqueries(|plan| {
                plan.apply_expressions(|expression| {
                    expression.apply(|node| {
                        if let Expr::OuterReferenceColumn(_, column) = node {
                            found.push(column.flat_name());
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })
            .unwrap();
        found
    }

    /// The names of the outer references the subquery of `expression`
    /// declares.
    fn declared(expression: &Expr) -> Vec<String> {
        expression
            .subquery()
            .expect("a subquery")
            .outer_ref_columns
            .iter()
            .map(|reference| match reference {
                Expr::OuterReferenceColumn(_, column) => column.flat_name(),
                other => panic!("{other} is no outer reference"),
            })
            .collect()
    }

    /// `EXISTS (SELECT * FROM relation WHERE relation.id = reference)`.
    fn reading(relation: &str, reference: &str) -> Expr {
        let plan = table(relation)
            .filter(
                col(format!("{relation}.id")).eq(out_ref_col(DataType::Int32, reference)),
            )
            .unwrap()
            .build()
            .unwrap();
        exists(Arc::new(plan))
    }

    /// `EXISTS (SELECT * FROM relation WHERE condition)`.
    fn around(relation: &str, condition: Expr) -> Expr {
        exists(Arc::new(
            table(relation).filter(condition).unwrap().build().unwrap(),
        ))
    }

    /// The row a statement leaves, whose columns have no relation, moved to
    /// the row of `n`.
    struct WrittenToScan;

    impl RowReads for WrittenToScan {
        fn is_row(&self, column: &Column) -> bool {
            column.relation.is_none()
        }

        fn read(&self, column: &Column) -> Result<Expr> {
            Ok(Expr::Column(Column::new(Some("n"), column.name.as_str())))
        }

        fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
            Ok((
                Arc::new(Field::new(column.name.as_str(), DataType::Int32, false)),
                Column::new(Some("n"), column.name.as_str()),
            ))
        }
    }

    /// `h` and `ok` have a column `id`, and the reference is to neither: it
    /// names none of them.
    #[test]
    fn a_reference_without_a_relation_is_to_no_column_of_one() {
        let kept = around("h", reading("ok", "id"));
        let moved = rewrite_row_reads(kept, &WrittenToScan).unwrap();
        assert_eq!(references(&moved), ["n.id"]);
    }

    #[test]
    fn a_subquery_reads_the_row_its_expression_moved_to() {
        let kept =
            rewrite_row_reads(reading("ok", "h.id"), &ToBoundRow(row("h"))).unwrap();
        assert_eq!(references(&kept), [format!("{BOUND_ROW}.id")]);
        assert_eq!(declared(&kept), [format!("{BOUND_ROW}.id")]);
        let moved = rewrite_row_reads(kept, &to_scan("n")).unwrap();
        assert_eq!(references(&moved), ["n.id"]);
        assert_eq!(declared(&moved), ["n.id"]);
    }

    /// `EXISTS (SELECT * FROM h WHERE EXISTS (SELECT * FROM ok WHERE ok.id =
    /// h.id))`: the inner subquery reads the `h` of the query around it.
    #[test]
    fn a_relation_of_a_subquery_hides_a_row_of_its_name() {
        let expression = around("h", reading("ok", "h.id"));
        let kept = rewrite_row_reads(expression.clone(), &ToBoundRow(row("h"))).unwrap();
        assert_eq!(kept, expression);
    }

    /// The same query around a subquery that reads the row `v`, moved to a
    /// scan under the name `h` of the relation between them.
    #[test]
    fn a_relation_between_the_row_and_its_reader_does_not_take_the_reference() {
        let expression = around("h", reading("ok", "v.id").and(reading("ok", "h.id")));
        let kept = rewrite_row_reads(expression, &ToBoundRow(row("v"))).unwrap();
        let moved = rewrite_row_reads(kept, &to_scan("h")).unwrap();
        assert_eq!(references(&moved), ["h.id", "inner\0h.id"]);
        let mut relations = Vec::new();
        moved
            .subquery()
            .unwrap()
            .subquery
            .apply(|node| {
                if let LogicalPlan::Filter(filter) = node {
                    relations.extend(
                        filter.input.schema().iter().filter_map(|(relation, _)| {
                            relation.map(ToString::to_string)
                        }),
                    );
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
        assert_eq!(relations, ["inner\0h", "inner\0h"]);
    }

    /// `EXISTS (SELECT * FROM h AS n WHERE EXISTS (SELECT * FROM ok WHERE
    /// ok.id = v.id))`: the query between the row and its reader names its
    /// relation `n` alone, so moving the row to `h` renames nothing and
    /// moving it to `n` renames the relation.
    #[test]
    fn a_table_under_an_alias_is_known_by_the_alias_alone() {
        let aliased = table("h")
            .alias("n")
            .unwrap()
            .filter(reading("ok", "v.id"))
            .unwrap()
            .build()
            .unwrap();
        let kept =
            rewrite_row_reads(exists(Arc::new(aliased)), &ToBoundRow(row("v"))).unwrap();
        let relation = |expression: &Expr| {
            let (relation, _) = expression
                .subquery()
                .unwrap()
                .subquery
                .schema()
                .qualified_field(0);
            relation.unwrap().to_string()
        };
        let to_h = rewrite_row_reads(kept.clone(), &to_scan("h")).unwrap();
        assert_eq!(references(&to_h), ["h.id"]);
        assert_eq!(relation(&to_h), "n");
        let to_n = rewrite_row_reads(kept, &to_scan("n")).unwrap();
        assert_eq!(references(&to_n), ["n.id"]);
        assert_eq!(relation(&to_n), "inner\0n");
    }

    /// `SELECT * FROM h AS t WHERE EXISTS (SELECT * FROM ok WHERE ok.id =
    /// s.t.id AND ok.id = t.id) AND EXISTS (SELECT * FROM ok WHERE ok.id =
    /// u.id)`, read by a query over the `t` of `s`: the relation nearer the
    /// reader gives up the name, and the one further out keeps it.
    #[test]
    fn a_column_read_past_a_relation_of_its_name_is_told_apart() {
        let column = Column::new(Some("t"), "id");
        let hidden = hidden_column(0, &column);
        assert_eq!(hidden_level(&hidden), Some(0));
        assert_eq!(hidden_level(&column), None);
        assert_eq!(column_of_its_query(&hidden), column);
        let field = Arc::new(Field::new("id", DataType::Int32, false));
        let nested = table("ok")
            .filter(
                col("ok.id")
                    .eq(Expr::OuterReferenceColumn(field, hidden))
                    .and(col("ok.id").eq(out_ref_col(DataType::Int32, "t.id"))),
            )
            .unwrap()
            .build()
            .unwrap();
        let plan = table("h")
            .alias("t")
            .unwrap()
            .filter(exists(Arc::new(nested)).and(reading("ok", "u.id")))
            .unwrap()
            .build()
            .unwrap();
        let read = read_hidden_columns(plan.clone(), 0).unwrap();
        assert_eq!(
            references(&exists(Arc::new(read))),
            ["t.id", "inner\0t.id", "u.id"]
        );
        assert_eq!(read_hidden_columns(plan.clone(), 1).unwrap(), plan);
        assert_eq!(written_relation_name("inner\0t"), "t");
        assert_eq!(written_relation_name("t"), "t");
    }

    #[test]
    fn a_column_the_new_row_computes_is_computed_inside_the_subquery() {
        let kept =
            rewrite_row_reads(reading("ok", "h.id"), &ToBoundRow(row("h"))).unwrap();
        let moved = rewrite_row_reads(
            kept,
            &ToScan {
                scan: row("n"),
                offset: Some(100),
            },
        )
        .unwrap();
        assert_eq!(references(&moved), ["n.id"]);
        let plan = &moved.subquery().unwrap().subquery;
        assert!(
            plan.display_indent().to_string().contains("+ Int32(100)"),
            "{}",
            plan.display_indent()
        );
    }
}
