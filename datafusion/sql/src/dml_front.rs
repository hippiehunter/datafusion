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

//! DML front-end semantics resolved during planning, driven by the host
//! through [`ContextProvider`]: generated-column write rejection and
//! UPDATE-time recomputation, narrowing an INSERT to the columns its VALUES
//! actually write, per-value adaptation of INSERT source literals, and
//! Oracle's `IGNORE_ROW_ON_DUPKEY_INDEX` hint.
//!
//! [`ContextProvider`]: crate::planner::ContextProvider

use crate::planner::{ContextProvider, DmlGeneratedColumns};
use arrow::datatypes::Fields;
use datafusion_common::Result;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_expr::{Expr, LogicalPlan, UniqueIndexArbiter};
use sqlparser::ast::{
    Assignment, AssignmentTarget, AstBox, Expr as SQLExpr, Ident, MergeAction,
    MergeClause, MergeInsertKind, ObjectName, OnConflict as SqlOnConflict,
    OverridingKind, Query, SelectItem, SetExpr, Value,
};
use sqlparser::optimizer_hints::{HintArgument, OptimizerHint, OptimizerHintDirective};

use crate::values::is_default_identifier;

/// `DEFAULT` or a bound placeholder in a value slot, the two spellings a
/// generated column accepts.
fn is_default_value(expr: &SQLExpr) -> bool {
    matches!(expr, SQLExpr::Value(value) if matches!(value.value, Value::Placeholder(_)))
        || matches!(expr, SQLExpr::Identifier(identifier)
            if identifier.value.eq_ignore_ascii_case("default"))
}

/// Reject an INSERT that supplies a non-DEFAULT value for a generated column
/// — the column's value is its generation expression's — or, without an
/// OVERRIDING clause, for a `GENERATED ALWAYS AS IDENTITY` column. PostgreSQL
/// refuses these writes rather than silently discarding what was written.
pub(crate) fn reject_insert_generated_writes(
    provider: &dyn ContextProvider,
    table: &ObjectName,
    columns: &[Ident],
    source: Option<&Query>,
    overriding: Option<&OverridingKind>,
) -> Result<()> {
    let Some(generated) = provider.dml_generated_columns(table)? else {
        return Ok(());
    };
    let rows = source.and_then(|source| match source.body.as_ref() {
        SetExpr::Values(values) => Some(values.rows.as_slice()),
        _ => None,
    });
    check_insert_rows(provider, &generated, columns, rows, overriding)
}

/// Check one INSERT column list and VALUES rows against the generated and
/// identity columns of the target. `OVERRIDING SYSTEM VALUE` admits the
/// written value for an identity; `OVERRIDING USER VALUE` discards it for the
/// sequence's. Neither is a write the identity refuses.
pub(crate) fn check_insert_rows(
    provider: &dyn ContextProvider,
    generated: &DmlGeneratedColumns,
    columns: &[Ident],
    rows: Option<&[Vec<SQLExpr>]>,
    overriding: Option<&OverridingKind>,
) -> Result<()> {
    let identity_always: &[String] = if overriding.is_some() {
        &[]
    } else {
        &generated.identity_always
    };
    if generated.columns.is_empty() && identity_always.is_empty() {
        return Ok(());
    }
    let targets: Vec<&str> = if columns.is_empty() {
        generated
            .positional_columns
            .iter()
            .map(String::as_str)
            .collect()
    } else {
        columns.iter().map(|column| column.value.as_str()).collect()
    };
    for (position, column) in targets.iter().enumerate() {
        let is_generated = generated.columns.iter().any(|name| name == column);
        let is_identity = identity_always.iter().any(|name| name == column);
        if !is_generated && !is_identity {
            continue;
        }
        // A named generated column is a write whatever the value; a
        // positional row reaches it only when it is long enough, and must
        // spell DEFAULT there.
        let written = match rows {
            Some(rows) => rows.iter().any(|row| {
                row.get(position)
                    .is_some_and(|value| !is_default_value(value))
            }),
            None => !columns.is_empty(),
        };
        if is_generated && (!columns.is_empty() || written) {
            return Err(
                provider.generated_column_write_error(&generated.table_name, column)
            );
        }
        if is_identity && written {
            return Err(provider.identity_column_write_error(
                &generated.table_name,
                column,
                true,
            ));
        }
    }
    Ok(())
}

/// Check MERGE insert clauses against the target's generated and identity
/// columns and return their typed storage contract, from which the planner
/// fills each arm's defaults and applies `OVERRIDING USER VALUE`. This
/// validation never edits the parsed statement.
pub(crate) fn prepare_merge_insert_clauses(
    provider: &dyn ContextProvider,
    table: &ObjectName,
    clauses: &[MergeClause],
) -> Result<Option<DmlGeneratedColumns>> {
    let Some(generated) = provider.dml_generated_columns(table)? else {
        return Ok(None);
    };
    for clause in clauses {
        let MergeAction::Insert(insert) = &clause.action else {
            continue;
        };
        let rows = match &insert.kind {
            MergeInsertKind::Values(values) => Some(values.rows.as_slice()),
            _ => None,
        };
        check_insert_rows(
            provider,
            &generated,
            &insert.columns,
            rows,
            insert.overriding.as_ref(),
        )?;
    }
    Ok(Some(generated))
}

/// Reject writes to generated columns in an UPDATE's assignment list. Default
/// substitution happens after expression binding in the UPDATE projection,
/// where the host's parser-free semantics can be used directly.
pub(crate) fn validate_update_assignments(
    provider: &dyn ContextProvider,
    generated: Option<&DmlGeneratedColumns>,
    assignments: &[Assignment],
) -> Result<()> {
    let Some(generated) = generated else {
        return Ok(());
    };
    reject_generated_assignments(provider, generated, assignments)
}

fn reject_generated_assignments(
    provider: &dyn ContextProvider,
    generated: &DmlGeneratedColumns,
    assignments: &[Assignment],
) -> Result<()> {
    for assignment in assignments {
        let AssignmentTarget::ColumnName(column) = &assignment.target else {
            continue;
        };
        let Some(leaf) = column.0.last() else {
            continue;
        };
        let leaf = leaf.to_string();
        if is_default_value(&assignment.value) {
            continue;
        }
        if generated.columns.contains(&leaf) {
            return Err(
                provider.generated_column_write_error(&generated.table_name, &leaf)
            );
        }
        if generated.identity_always.contains(&leaf) {
            return Err(provider.identity_column_write_error(
                &generated.table_name,
                &leaf,
                false,
            ));
        }
    }
    Ok(())
}

/// How many relations' columns a `relation.*` item of a VALUES row stands
/// for: `Some(width)` for a relation of the scope the row is planned in, as
/// a rule action's `NEW.*` and `OLD.*` are.
pub(crate) type WildcardWidth<'a> = &'a dyn Fn(&ObjectName) -> Option<usize>;

/// How many target positions `item` of a VALUES row fills: a `relation.*`
/// naming a relation of the scope fills one per column of it, any other item
/// one.
fn values_item_width(item: &SQLExpr, wildcard_width: WildcardWidth<'_>) -> usize {
    match item {
        SQLExpr::QualifiedWildcard(name, _) => wildcard_width(name).unwrap_or(1),
        _ => 1,
    }
}

/// How many target positions a VALUES row fills.
pub(crate) fn values_row_width(row: &[SQLExpr], wildcard_width: WildcardWidth<'_>) -> usize {
    row.iter()
        .map(|item| values_item_width(item, wildcard_width))
        .sum()
}

/// The first target position each item of a VALUES row fills.
pub(crate) fn values_item_positions(
    row: &[SQLExpr],
    wildcard_width: WildcardWidth<'_>,
) -> Vec<usize> {
    let mut next = 0;
    row.iter()
        .map(|item| {
            let position = next;
            next += values_item_width(item, wildcard_width);
            position
        })
        .collect()
}

/// The item of a VALUES row that fills target position `position`.
fn values_item_at<'a>(
    row: &'a [SQLExpr],
    position: usize,
    wildcard_width: WildcardWidth<'_>,
) -> Option<&'a SQLExpr> {
    row.iter()
        .zip(values_item_positions(row, wildcard_width))
        .find(|(item, start)| {
            (*start..*start + values_item_width(item, wildcard_width)).contains(&position)
        })
        .map(|(item, _)| item)
}

/// Return the typed set of columns an INSERT over a VALUES source actually
/// provides. A position every row explicitly leaves to the column's default
/// is omitted from the storage write contract. The parsed VALUES rows remain
/// untouched and are still planned in their declared target shape. `None`
/// means every target position is provided.
///
/// The returned identifiers are normalized by the caller exactly as the
/// statement's own column list is: a column the statement named keeps the
/// identifier it was written with, and a positional column, whose name is
/// already the relation's resolved spelling, is quoted so normalization
/// leaves it as it is.
pub(crate) fn insert_written_columns(
    columns: &[Ident],
    source: &Query,
    positional_columns: &[String],
    wildcard_width: WildcardWidth<'_>,
) -> Option<Vec<Ident>> {
    let SetExpr::Values(values) = source.body.as_ref() else {
        return None;
    };
    // The columns the values are positional against: the statement's own
    // list, or the relation's columns when it wrote none.
    let width = if columns.is_empty() {
        positional_columns.len()
    } else {
        columns.len()
    };
    if width == 0 {
        return None;
    }
    let written: Vec<usize> = (0..width)
        .filter(|&position| {
            values.rows.iter().any(|row| {
                values_item_at(row, position, wildcard_width)
                    .is_some_and(|value| !is_default_identifier_expr(value))
            })
        })
        .collect();
    if written.len() == width {
        return None;
    }
    Some(
        written
            .into_iter()
            .map(|position| {
                if columns.is_empty() {
                    Ident::with_quote('"', positional_columns[position].as_str())
                } else {
                    columns[position].clone()
                }
            })
            .collect(),
    )
}

fn is_default_identifier_expr(expr: &SQLExpr) -> bool {
    matches!(expr, SQLExpr::Identifier(ident) if is_default_identifier(ident))
}

/// The name of Oracle's hint that has an INSERT skip, rather than refuse,
/// each row whose key one named unique index of the target already holds
/// (astrm FACTS_BATCH2_ORA_CKPSI F-27 109-114, astrm/ora/LANE_K/09 and 11).
/// The parser keeps every hint's name in upper case.
const IGNORE_ROW_ON_DUPKEY_INDEX: &str = "IGNORE_ROW_ON_DUPKEY_INDEX";

/// One unique index an `IGNORE_ROW_ON_DUPKEY_INDEX` hint names, as the
/// dialect folds the hint's identifiers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DupkeyIndex {
    /// `IGNORE_ROW_ON_DUPKEY_INDEX(t, i)`: the index named `i`.
    Named(String),
    /// `IGNORE_ROW_ON_DUPKEY_INDEX(t (a, b))`: the unique index whose key is
    /// exactly these columns, in this order.
    Keyed(Vec<String>),
}

/// The rows an INSERT writes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum InsertSource<'a> {
    /// The statement's query or VALUES list, planned with the target's
    /// columns in view.
    Query(&'a Query),
    /// Rows already planned, each one row of the target positionally, as an
    /// INTO clause of a multitable INSERT writes its source's rows. Their
    /// values were checked against the target's generated columns where they
    /// were written.
    Rows(&'a LogicalPlan),
}

/// What an INSERT does with a row whose key a unique index of its target
/// already holds, when it says.
#[derive(Debug, Clone, Copy)]
pub(crate) enum InsertConflict<'a> {
    /// The statement's `ON CONFLICT` clause.
    Clause(&'a SqlOnConflict),
    /// Oracle's `IGNORE_ROW_ON_DUPKEY_INDEX` hint: the row is skipped when
    /// the one unique index the hint names holds its key; a duplicate on any
    /// other unique index is refused as without the hint.
    IgnoreOnIndex(&'a [DupkeyIndex]),
}

/// The identifier one hint argument spells, as the text and whether it is
/// written in double quotes. An argument that is no single identifier (a
/// qualified name) names nothing, as Oracle reads a hint naming
/// `schema.table` or `schema.index` as no hint at all.
fn hint_identifier(raw: &str) -> Option<(&str, bool)> {
    if let Some(quoted) = raw
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    {
        return (!quoted.is_empty() && !quoted.contains('"')).then_some((quoted, true));
    }
    (!raw.is_empty()
        && raw
            .chars()
            .all(|character| character.is_alphanumeric() || "_$#".contains(character)))
    .then_some((raw, false))
}

/// The unique indexes the `IGNORE_ROW_ON_DUPKEY_INDEX` hints among `hints`
/// name for the statement's target, which `names_target` recognises by the
/// folded name a hint's first argument gives it: the target's alias when it
/// has one, else its table's name. `None` when no hint names the target, a
/// hint naming any other relation being ignored as Oracle ignores it, and
/// always in a dialect in which the hint is a comment
/// ([`ContextProvider::dupkey_hint_identifier`]).
pub(crate) fn dupkey_hint_indexes(
    provider: &dyn ContextProvider,
    hints: &[OptimizerHint],
    names_target: &dyn Fn(&str) -> bool,
) -> Option<Vec<DupkeyIndex>> {
    let fold = |raw: &str| {
        hint_identifier(raw)
            .and_then(|(text, quoted)| provider.dupkey_hint_identifier(text, quoted))
    };
    let mut named: Option<Vec<DupkeyIndex>> = None;
    for hint in hints {
        let OptimizerHintDirective::Unknown { name, args } = &hint.directive else {
            continue;
        };
        if name != IGNORE_ROW_ON_DUPKEY_INDEX {
            continue;
        }
        let Some((HintArgument::Name(table), indexes)) = args.split_first() else {
            continue;
        };
        if !fold(table).is_some_and(|table| names_target(&table)) {
            continue;
        }
        let Some(indexes) = indexes
            .iter()
            .map(|argument| match argument {
                HintArgument::Name(index) => fold(index).map(DupkeyIndex::Named),
                HintArgument::Group(columns) => columns
                    .iter()
                    .map(|column| fold(column))
                    .collect::<Option<Vec<_>>>()
                    .map(DupkeyIndex::Keyed),
            })
            .collect::<Option<Vec<_>>>()
        else {
            continue;
        };
        named.get_or_insert_with(Vec::new).extend(indexes);
    }
    named
}

/// Oracle's refusal of `IGNORE_ROW_ON_DUPKEY_INDEX` naming the target of a
/// statement other than a single-table INSERT (an UPDATE, a MERGE, a
/// multitable INSERT); a hint naming another relation is ignored there too.
pub(crate) fn refuse_dupkey_hint(
    provider: &dyn ContextProvider,
    hints: &[OptimizerHint],
    names_target: &dyn Fn(&str) -> bool,
) -> Result<()> {
    match dupkey_hint_indexes(provider, hints, names_target) {
        Some(_) => Err(sqlstate_datafusion_err(
            "0A000",
            "ORA-38917: IGNORE_ROW_ON_DUPKEY_INDEX hint disallowed for this operation",
        )),
        None => Ok(()),
    }
}

/// The unique index of the target, among its `arbiters`, that every index
/// `indexes` names is: ORA-38912 when they name none, ORA-38913 when one
/// names no unique index of the target (no such index, a non-unique one, or
/// columns that are no unique index's key in that order), ORA-38915 when
/// they name more than one.
pub(crate) fn dupkey_hint_arbiter(
    indexes: &[DupkeyIndex],
    arbiters: &[UniqueIndexArbiter],
) -> Result<String> {
    let mut named = Vec::with_capacity(indexes.len());
    for index in indexes {
        let arbiter = arbiters
            .iter()
            .find(|arbiter| match index {
                DupkeyIndex::Named(name) => &arbiter.name == name,
                DupkeyIndex::Keyed(columns) => {
                    arbiter.predicate.is_none()
                        && arbiter.key_exprs.len() == columns.len()
                        && arbiter.key_exprs.iter().zip(columns).all(|(key, column)| {
                            matches!(key, Expr::Column(key)
                                if key.relation.is_none() && &key.name == column)
                        })
                }
            })
            .ok_or_else(|| {
                sqlstate_datafusion_err(
                    "42704",
                    "ORA-38913: Index specified in the index hint is invalid",
                )
            })?;
        if !named.contains(&arbiter.name) {
            named.push(arbiter.name.clone());
        }
    }
    match named.as_slice() {
        [] => Err(sqlstate_datafusion_err(
            "42601",
            "ORA-38912: An index must be specified in the index hint",
        )),
        [index] => Ok(index.clone()),
        _ => Err(sqlstate_datafusion_err(
            "42601",
            "ORA-38915: Multiple indexes in change or ignore duplicate key hint",
        )),
    }
}

/// Adapt INSERT source values to their target columns through the host's
/// [`ContextProvider::adapt_insert_value`] — VALUES rows and SELECT
/// projections positionally, set-operation arms recursively. `None` when
/// nothing changes.
///
/// [`ContextProvider::adapt_insert_value`]: crate::planner::ContextProvider::adapt_insert_value
pub(crate) fn adapt_insert_source_values(
    provider: &dyn ContextProvider,
    source: &Query,
    fields: &Fields,
    wildcard_width: WildcardWidth<'_>,
) -> Option<Query> {
    let adapted = adapt_set_expr(provider, source.body.as_ref(), fields, wildcard_width)?;
    let mut source = source.clone();
    *source.body = adapted;
    Some(source)
}

fn adapt_set_expr(
    provider: &dyn ContextProvider,
    body: &SetExpr,
    fields: &Fields,
    wildcard_width: WildcardWidth<'_>,
) -> Option<SetExpr> {
    match body {
        SetExpr::Values(values) => {
            let mut changed = false;
            let mut values = values.clone();
            for row in &mut values.rows {
                let positions = values_item_positions(row, wildcard_width);
                for (position, value) in positions.into_iter().zip(row.iter_mut()) {
                    if matches!(value, SQLExpr::QualifiedWildcard(..)) {
                        continue;
                    }
                    let Some(field) = fields.get(position) else {
                        continue;
                    };
                    if let Some(adapted) = provider.adapt_insert_value(value, field) {
                        *value = adapted;
                        changed = true;
                    }
                }
            }
            changed.then(|| SetExpr::Values(values))
        }
        SetExpr::Select(select) => {
            let mut changed = false;
            let mut select = select.clone();
            for (position, item) in select.projection.iter_mut().enumerate() {
                let Some(field) = fields.get(position) else {
                    continue;
                };
                // A wildcard fills as many positions as its relation has
                // columns, which only planning knows: the items after it
                // write positions this list cannot tell.
                let expr = match item {
                    SelectItem::UnnamedExpr(expr) => expr,
                    SelectItem::ExprWithAlias { expr, .. } => expr,
                    SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => break,
                };
                if let Some(adapted) = provider.adapt_insert_value(expr, field) {
                    *expr = adapted;
                    changed = true;
                }
            }
            changed.then(|| SetExpr::Select(select))
        }
        SetExpr::SetOperation {
            op,
            set_quantifier,
            left,
            right,
        } => {
            let adapted_left = adapt_set_expr(provider, left, fields, wildcard_width);
            let adapted_right = adapt_set_expr(provider, right, fields, wildcard_width);
            if adapted_left.is_none() && adapted_right.is_none() {
                return None;
            }
            Some(SetExpr::SetOperation {
                op: *op,
                set_quantifier: *set_quantifier,
                left: AstBox::new(adapted_left.unwrap_or_else(|| (**left).clone())),
                right: AstBox::new(adapted_right.unwrap_or_else(|| (**right).clone())),
            })
        }
        _ => None,
    }
}
