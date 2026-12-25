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
use crate::planner::{SqlToRel, ViewDmlError, ViewDmlTarget};
use crate::statement::{
    multiple_assignments_err, set_row_outside_plsql, unknown_target_column,
};
use arrow::datatypes::FieldRef;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::{
    DFSchema, Result, TableReference, plan_datafusion_err, refusal_datafusion_err,
    refusal_err,
};
use datafusion_expr::utils::is_system_column;
use sqlparser::ast::{
    self, AccessExpr, Assignment, AssignmentTarget, AstBox as SQLBox, Expr as SQLExpr,
    Ident, ObjectName, Query, SetExpr,
};

/// What a `SET` list stores in one column.
pub(crate) enum SetValue<'a> {
    /// The column's whole value.
    Whole(Cow<'a, SQLExpr>),
    /// Values of parts of it, each at the fields and subscripts below the
    /// column that lead to it. They apply in this order, as written.
    Parts(Vec<(Vec<AccessExpr>, Cow<'a, SQLExpr>)>),
}

impl SetValue<'_> {
    /// Whether the list says `DEFAULT` for the column.
    pub(crate) fn is_default(&self) -> bool {
        match self {
            Self::Whole(value) => is_default_identifier_expr(value),
            Self::Parts(_) => false,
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
    /// The columns the `SET` list `assignments` writes, in the order it first
    /// names them. `row` has the columns `ROW(relation.*)` stands for.
    ///
    /// A column takes one whole value or any number of values of its parts.
    pub(crate) fn set_list_columns<'a>(
        &self,
        assignments: &'a [Assignment],
        target: &SetTarget<'_>,
        row: &DFSchema,
    ) -> Result<Vec<SetColumn<'a>>> {
        let mut columns = Vec::with_capacity(assignments.len());
        for assignment in assignments {
            match &assignment.target {
                AssignmentTarget::Row(_) => return set_row_outside_plsql(),
                AssignmentTarget::ColumnName(name) => self.set_column(
                    &mut columns,
                    target,
                    name,
                    &[],
                    Cow::Borrowed(&assignment.value),
                )?,
                AssignmentTarget::Indirection(part) => self.set_column(
                    &mut columns,
                    target,
                    &part.column,
                    &part.indirection,
                    Cow::Borrowed(&assignment.value),
                )?,
                AssignmentTarget::Tuple(names) => {
                    let values =
                        self.set_tuple_values(&assignment.value, names.len(), row)?;
                    for (name, value) in names.iter().zip(values) {
                        self.set_column(&mut columns, target, name, &[], value)?;
                    }
                }
            }
        }
        Ok(columns)
    }

    /// Add to `columns` what one item of a `SET` list stores: `value`, in the
    /// column `name` names or in the part of it `indirection` leads to.
    fn set_column<'a>(
        &self,
        columns: &mut Vec<SetColumn<'a>>,
        target: &SetTarget<'_>,
        name: &ObjectName,
        indirection: &[AccessExpr],
        value: Cow<'a, SQLExpr>,
    ) -> Result<()> {
        let (written, mut path) = self.set_target_column(target, name)?;
        path.extend(indirection.iter().cloned());
        let field = self.stored_column(target, name, &written)?;
        if !path.is_empty() && is_default_identifier_expr(&value) {
            return match path.first() {
                Some(AccessExpr::Subscript(_)) => {
                    refusal_err!("0A000", "cannot set an array element to DEFAULT")
                }
                _ => refusal_err!("0A000", "cannot set a subfield to DEFAULT"),
            };
        }
        let known = columns
            .iter_mut()
            .find(|known| known.field.name() == field.name())
            .map(|known| &mut known.value);
        match known {
            None => {
                let value = if path.is_empty() {
                    SetValue::Whole(value)
                } else {
                    SetValue::Parts(vec![(path, value)])
                };
                columns.push(SetColumn { field, value });
            }
            Some(SetValue::Parts(parts)) if !path.is_empty() => parts.push((path, value)),
            Some(_) => return multiple_assignments_err(&written),
        }
        Ok(())
    }

    /// The column `name` names, and the fields below it that the rest of the
    /// name selects.
    ///
    /// The first name is the column's where the relation has a column of that
    /// name, as PostgreSQL reads it. Else it may be the name of the target,
    /// with its schema or without, as Oracle allows.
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
        let column = match parts.as_slice() {
            [first, _, ..] if is_column(first) => 0,
            [relation, _, ..] if is_relation(relation) => 1,
            [schema, relation, _, ..] if is_schema(schema) && is_relation(relation) => 2,
            _ => 0,
        };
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

    /// The `width` values of `(a, b, ..) = value`.
    fn set_tuple_values<'a>(
        &self,
        value: &'a SQLExpr,
        width: usize,
        row: &DFSchema,
    ) -> Result<Vec<Cow<'a, SQLExpr>>> {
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
            SQLExpr::Subquery(query, _) => subquery_values(query, width)?,
            single if matches!(value, SQLExpr::Nested(..)) => vec![Cow::Borrowed(single)],
            _ => return multiple_column_source_err(),
        };
        if values.len() != width {
            return refusal_err!(
                "42601",
                "number of columns does not match number of values"
            );
        }
        Ok(values)
    }
}

fn multiple_column_source_err<T>() -> Result<T> {
    refusal_err!(
        "0A000",
        "source for a multiple-column UPDATE item must be a sub-SELECT or ROW() expression"
    )
}

/// `(a, b) = (SELECT x, y ..)` as one scalar sub-select per column, each the
/// original query narrowed to one item of its projection.
fn subquery_values<'a>(query: &Query, width: usize) -> Result<Vec<Cow<'a, SQLExpr>>> {
    let SetExpr::Select(select) = query.body.as_ref() else {
        return multiple_column_source_err();
    };
    if select.projection.len() != width {
        return refusal_err!(
            "42601",
            "number of columns does not match number of values"
        );
    }
    Ok(select
        .projection
        .iter()
        .map(|item| {
            let mut narrowed = query.clone();
            if let SetExpr::Select(select) = narrowed.body.as_mut() {
                select.projection = vec![item.clone()];
            }
            Cow::Owned(SQLExpr::Subquery(
                SQLBox::new(narrowed),
                ast::AttachedToken::empty(),
            ))
        })
        .collect())
}
