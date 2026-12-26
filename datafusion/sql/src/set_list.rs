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

//! The columns a `SET` list writes and what it stores in each: one reading
//! for an UPDATE, an UPDATE arm of a MERGE and an `ON CONFLICT DO UPDATE`.
//!
//! A target is resolved here and nowhere else, because a name read
//! differently writes another column: `SET c.f = 1` writes field `f` of
//! column `c` also where the relation has a column `f`, and a write through a
//! view names the view's columns, not those of the relation that stores them.

use std::borrow::Cow;
use std::sync::Arc;

use crate::dml_front::is_default_identifier_expr;
use crate::expr::RowWidthRefusal;
use crate::planner::{PlannerContext, SqlToRel, ViewDmlError, ViewDmlTarget};
use crate::statement::{
    multiple_assignments_err, set_row_outside_plsql, unknown_target_column,
};
use arrow::datatypes::FieldRef;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::{
    DFSchema, Result, TableReference, internal_err, plan_datafusion_err,
    refusal_datafusion_err, refusal_err,
};
use datafusion_expr::Expr;
use datafusion_expr::utils::is_system_column;
use sqlparser::ast::{
    AccessExpr, Assignment, AssignmentTarget, Expr as SQLExpr, Ident, ObjectName, Query,
    SelectItem, SetExpr,
};

/// What a `SET` list stores in a column or in a part of one.
pub(crate) enum SetItem<'a> {
    /// An expression written for it.
    Written(Cow<'a, SQLExpr>),
    /// The column at `column` of the row of the list's sub-select at `row`
    /// ([`SetList::rows`]).
    OfRow { row: usize, column: usize },
}

impl SetItem<'_> {
    fn is_default(&self) -> bool {
        match self {
            Self::Written(value) => is_default_identifier_expr(value),
            Self::OfRow { .. } => false,
        }
    }
}

/// A sub-select that gives a `SET` list's `(a, b, ...) = (SELECT ...)` its
/// values: the `width` columns of its one row.
#[derive(Clone, Copy)]
pub(crate) struct SetRow<'a> {
    query: &'a Query,
    width: usize,
}

/// What a statement with a `SET` list wrote, to plan over the rows it reads.
#[derive(Clone, Copy)]
pub(crate) enum Written<'a> {
    Expr(&'a SQLExpr),
    /// The row of one of the list's sub-selects.
    Row(SetRow<'a>),
}

/// The columns a `SET` list writes, in the order it first names them, and the
/// sub-selects their values come from. A sub-select is planned once for all the
/// columns it gives values to: PostgreSQL runs it once for a row.
pub(crate) struct SetList<'a> {
    pub(crate) columns: Vec<SetColumn<'a>>,
    pub(crate) rows: Vec<SetRow<'a>>,
}

/// What a `SET` list stores in one column.
pub(crate) enum SetValue<'a> {
    /// The column's whole value.
    Whole(SetItem<'a>),
    /// The default of the view's column the list says `DEFAULT` for, or NULL
    /// where that has none: a value the statement gives the column that stores
    /// it, whose own default it does not take.
    OfView(Expr),
    /// Values of parts of it. They apply in this order, as written.
    Parts(Vec<SetPart<'a>>),
}

/// What a `SET` list stores in a part of a column.
pub(crate) struct SetPart<'a> {
    /// The name the list writes the part by.
    pub(crate) name: &'a ObjectName,
    /// The fields and subscripts below the column that lead to the part.
    pub(crate) path: Vec<AccessExpr>,
    pub(crate) value: SetItem<'a>,
}

impl SetValue<'_> {
    /// Whether the list leaves the column to its own default.
    pub(crate) fn is_default(&self) -> bool {
        match self {
            Self::Whole(value) => value.is_default(),
            Self::OfView(_) | Self::Parts(_) => false,
        }
    }
}

/// A column a `SET` list writes.
pub(crate) struct SetColumn<'a> {
    /// The column of the relation that stores it.
    pub(crate) field: FieldRef,
    pub(crate) value: SetValue<'a>,
}

/// The relation whose columns a `SET` list names.
pub(crate) struct SetTarget<'a> {
    /// The name the statement reads its target row under, which may qualify a
    /// column the list names.
    pub(crate) relation: &'a TableReference,
    /// Whether the statement gives its target an alias, which `relation` is
    /// then.
    pub(crate) aliased: bool,
    /// The relation the statement stores its rows in.
    pub(crate) table: &'a TableReference,
    /// That relation's columns.
    pub(crate) schema: &'a DFSchema,
    /// The view the statement writes through, whose columns the list names.
    pub(crate) view: Option<&'a ViewDmlTarget>,
    /// The verb of the statement in the refusal of a view column that cannot
    /// be written.
    pub(crate) verb: &'static str,
}

impl SqlToRel<'_> {
    /// `written`, planned over the rows of `schema`.
    pub(crate) fn written_to_expr(
        &self,
        written: Written<'_>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        match written {
            Written::Expr(expr) => self.sql_to_expr_ref(expr, schema, planner_context),
            Written::Row(SetRow { query, width }) => self.row_subquery(
                query,
                width,
                RowWidthRefusal::Assigned,
                schema,
                planner_context,
            ),
        }
    }

    /// What `item` stores, over the rows of `schema`: the expression written
    /// for it as `bind` plans it, or its column of one of `rows`, the list's
    /// sub-selects planned ([`Written::Row`]).
    pub(crate) fn set_item_value(
        &self,
        item: &SetItem<'_>,
        rows: &[Expr],
        schema: &DFSchema,
        bind: &mut dyn FnMut(Written<'_>) -> Result<Expr>,
    ) -> Result<Expr> {
        match item {
            SetItem::Written(value) => bind(Written::Expr(value)),
            SetItem::OfRow { row, column } => match rows.get(*row) {
                Some(row) => self.row_column(row.clone(), *column, schema),
                None => internal_err!("a SET list has no sub-select {row}"),
            },
        }
    }

    /// The columns the `SET` list `assignments` writes. `row` has the columns
    /// `ROW(relation.*)` stands for.
    ///
    /// A column takes one whole value or any number of values of its parts.
    pub(crate) fn set_list_columns<'a>(
        &self,
        assignments: &'a [Assignment],
        target: &SetTarget<'_>,
        row: &DFSchema,
    ) -> Result<SetList<'a>> {
        let mut columns = Vec::with_capacity(assignments.len());
        let mut names = Vec::with_capacity(assignments.len());
        let mut rows = Vec::new();
        for assignment in assignments {
            match &assignment.target {
                AssignmentTarget::Row(_) => return set_row_outside_plsql(),
                AssignmentTarget::ColumnName(name) => self.set_column(
                    &mut columns,
                    &mut names,
                    target,
                    name,
                    &[],
                    SetItem::Written(Cow::Borrowed(&assignment.value)),
                )?,
                AssignmentTarget::Indirection(part) => self.set_column(
                    &mut columns,
                    &mut names,
                    target,
                    &part.column,
                    &part.indirection,
                    SetItem::Written(Cow::Borrowed(&assignment.value)),
                )?,
                AssignmentTarget::Tuple(tuple) => {
                    let values = self.set_tuple_values(
                        &assignment.value,
                        tuple.len(),
                        row,
                        &mut rows,
                    )?;
                    for (name, value) in tuple.iter().zip(values) {
                        self.set_column(
                            &mut columns,
                            &mut names,
                            target,
                            name,
                            &[],
                            value,
                        )?;
                    }
                }
            }
        }
        Ok(SetList { columns, rows })
    }

    /// Add to `columns` what one item of a `SET` list stores: `value`, in the
    /// column `name` names or in the part of it `indirection` leads to.
    /// `names` has the name each of `columns` was first written by.
    fn set_column<'a>(
        &self,
        columns: &mut Vec<SetColumn<'a>>,
        names: &mut Vec<String>,
        target: &SetTarget<'_>,
        name: &'a ObjectName,
        indirection: &[AccessExpr],
        value: SetItem<'a>,
    ) -> Result<()> {
        let (written, mut path) = self.set_target_column(target, name)?;
        path.extend(indirection.iter().cloned());
        let field = self.stored_column(target, name, &written)?;
        if !path.is_empty() && value.is_default() {
            return part_default_refusal(&path);
        }
        let known = columns
            .iter_mut()
            .zip(names.iter())
            .find(|(known, _)| known.field.name() == field.name());
        match known.map(|(known, name)| (&mut known.value, name)) {
            None => {
                let of_view = target
                    .view
                    .filter(|_| value.is_default())
                    .and_then(|view| view.updated_default(&written));
                let value = match of_view {
                    Some(default) => SetValue::OfView(default),
                    None if path.is_empty() => SetValue::Whole(value),
                    None => SetValue::Parts(vec![SetPart { name, path, value }]),
                };
                columns.push(SetColumn { field, value });
                names.push(written);
            }
            Some((SetValue::Parts(parts), _)) if !path.is_empty() => {
                if parts.iter().any(|part| self.parts_overlap(&part.path, &path))
                    && let Some(refusal) =
                        self.context_provider.repeated_assignment_refusal()
                {
                    return Err(refusal);
                }
                parts.push(SetPart { name, path, value });
            }
            // Two columns of a view can show one of the relation beneath it,
            // which is then the one assigned twice.
            Some((_, first)) if *first != written => {
                return self.repeated_column(field.name());
            }
            Some(_) => return self.repeated_column(&written),
        }
        Ok(())
    }

    /// The refusal of a `SET` list that writes `column` twice.
    fn repeated_column(&self, column: &str) -> Result<()> {
        match self.context_provider.repeated_assignment_refusal() {
            Some(refusal) => Err(refusal),
            None => multiple_assignments_err(column),
        }
    }

    /// Whether one of two paths of fields below a column leads to what the
    /// other writes, or to a field of it.
    fn parts_overlap(&self, left: &[AccessExpr], right: &[AccessExpr]) -> bool {
        left.iter().zip(right).all(|steps| match steps {
            (
                AccessExpr::Dot(SQLExpr::Identifier(left)),
                AccessExpr::Dot(SQLExpr::Identifier(right)),
            ) => {
                self.ident_normalizer.normalize(left.clone())
                    == self.ident_normalizer.normalize(right.clone())
            }
            _ => false,
        })
    }

    /// The column `name` names, and the fields below it that the rest of the
    /// name selects.
    ///
    /// The first name is the column's where the relation has a column of that
    /// name, as PostgreSQL reads it. Else it may be the name of the target,
    /// with its schema or without, as Oracle allows; the host tells whether
    /// that comes first
    /// ([`set_target_name_before_column`](crate::planner::ContextProvider::set_target_name_before_column)).
    fn set_target_column(
        &self,
        target: &SetTarget<'_>,
        name: &ObjectName,
    ) -> Result<(String, Vec<AccessExpr>)> {
        let parts = name
            .0
            .iter()
            .map(|part| {
                part.as_ident().ok_or_else(|| {
                    refusal_datafusion_err!(
                        "42601",
                        "assignment target is not a column: {name}"
                    )
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let spelled = |ident: &Ident| self.ident_normalizer.normalize(ident.clone());
        let is_column = |ident: &Ident| match target.view {
            Some(view) => view.base_column(&spelled(ident)).is_some(),
            None => target
                .schema
                .has_column_with_unqualified_name(&spelled(ident)),
        };
        let is_relation = |ident: &Ident| target.relation.table() == spelled(ident);
        let is_schema = |ident: &Ident| {
            target
                .relation
                .schema()
                .is_none_or(|schema| schema == spelled(ident))
        };
        let column_first = !self.context_provider.set_target_name_before_column();
        let column = match parts.as_slice() {
            [first, _, ..] if column_first && is_column(first) => 0,
            [relation, _, ..] if is_relation(relation) => 1,
            [schema, relation, _, ..] if is_schema(schema) && is_relation(relation) => 2,
            _ => 0,
        };
        // Oracle reaches a field of a column only through an alias of the
        // target.
        if parts.len() > column + 1
            && !(target.aliased && column == 1)
            && let Some(refusal) = self
                .context_provider
                .unresolved_set_target_refusal(&self.spelled_name(name))
        {
            return Err(refusal);
        }
        let written = parts
            .get(column)
            .map(|ident| spelled(ident))
            .ok_or_else(|| plan_datafusion_err!("a SET target without a name"))?;
        let fields = parts
            .iter()
            .skip(column + 1)
            .map(|ident| AccessExpr::Dot(SQLExpr::Identifier((*ident).clone())))
            .collect();
        Ok((written, fields))
    }

    /// The names `name` consists of, as the dialect reads them.
    pub(crate) fn spelled_name(&self, name: &ObjectName) -> Vec<String> {
        name.0
            .iter()
            .filter_map(|part| part.as_ident())
            .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            .collect()
    }

    /// The column that stores `written`, the column `name` names: itself, or
    /// through a view the column of the base relation behind it.
    fn stored_column(
        &self,
        target: &SetTarget<'_>,
        name: &ObjectName,
        written: &str,
    ) -> Result<FieldRef> {
        let stored = match target.view {
            None => written,
            Some(view) => match view.base_column(written) {
                Some(Some(stored)) => stored,
                Some(None) => {
                    return Err(self.context_provider.dml_view_error(
                        ViewDmlError::ColumnNotUpdatable {
                            verb: target.verb,
                            view_name: &view.view_name,
                            column: written,
                        },
                    ));
                }
                None => {
                    return Err(unknown_target_column(
                        written,
                        &TableReference::bare(view.view_name.as_str()),
                        Self::reference_start_span(name),
                    ));
                }
            },
        };
        let field = target
            .schema
            .field_with_unqualified_name(stored)
            .map_err(|_| {
                unknown_target_column(
                    written,
                    target.table,
                    Self::reference_start_span(name),
                )
            })?;
        if is_system_column(field) {
            return Err(sqlstate_datafusion_err(
                "0A000",
                format!("cannot assign to system column \"{written}\""),
            ));
        }
        Ok(Arc::clone(field))
    }

    /// The `width` values of `(a, b, ..) = value`. A sub-select that gives
    /// several of them is added to `rows`.
    fn set_tuple_values<'a>(
        &self,
        value: &'a SQLExpr,
        width: usize,
        row: &DFSchema,
        rows: &mut Vec<SetRow<'a>>,
    ) -> Result<Vec<SetItem<'a>>> {
        let mut item = value;
        while let SQLExpr::Nested(inner, _) = item {
            item = inner;
        }
        let values: Vec<Cow<'a, SQLExpr>> = match item {
            SQLExpr::Tuple(values, _) => values.iter().map(Cow::Borrowed).collect(),
            SQLExpr::Function(function)
                if function.name.to_string().eq_ignore_ascii_case("row") =>
            {
                self.row_constructor_values(function, row)?
            }
            SQLExpr::Subquery(query, _) if width > 1 => {
                let row = rows.len();
                rows.push(SetRow { query, width });
                return Ok((0..width)
                    .map(|column| SetItem::OfRow { row, column })
                    .collect());
            }
            // The one column of `(a) = (SELECT ..)` takes the sub-select's
            // value.
            SQLExpr::Subquery(query, _) => {
                vec![Cow::Borrowed(item); written_width(query).unwrap_or(width)]
            }
            single if matches!(value, SQLExpr::Nested(..)) => vec![Cow::Borrowed(single)],
            _ => return multiple_column_source_err(),
        };
        if values.len() != width {
            return refusal_err!(
                "42601",
                "number of columns does not match number of values"
            );
        }
        Ok(values.into_iter().map(SetItem::Written).collect())
    }
}

/// How many columns the select list of `query` writes, `None` where that shows
/// only once it is planned.
fn written_width(query: &Query) -> Option<usize> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return None;
    };
    let one_each = select.projection.iter().all(|item| {
        matches!(
            item,
            SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
        )
    });
    one_each.then_some(select.projection.len())
}

/// The refusal of `DEFAULT` for the part of a column `path` leads to: only a
/// whole column has a default.
pub(crate) fn part_default_refusal<T>(path: &[AccessExpr]) -> Result<T> {
    match path.first() {
        Some(AccessExpr::Subscript(_)) => {
            refusal_err!("0A000", "cannot set an array element to DEFAULT")
        }
        _ => refusal_err!("0A000", "cannot set a subfield to DEFAULT"),
    }
}

fn multiple_column_source_err<T>() -> Result<T> {
    refusal_err!(
        "0A000",
        "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
    )
}
