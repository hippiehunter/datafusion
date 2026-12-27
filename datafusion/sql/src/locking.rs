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

//! Row locking clauses (`FOR UPDATE`, `FOR NO KEY UPDATE`, `FOR SHARE`,
//! `FOR KEY SHARE`). Each `OF` target resolves among the FROM items of the
//! clause's own query level by reference name, as PostgreSQL's parse analysis
//! resolves it; a clause may not lock a relation an outer join can
//! null-extend, since no row of that relation stands behind a null-extended
//! result row; and the lock is recorded on every table scan it reaches. A
//! clause locks no row of a common table expression: one without `OF` passes
//! over CTE references, at its own level and in the derived tables it locks,
//! and one whose `OF` names a CTE is refused, as PostgreSQL's
//! `transformLockingClause` treats `RTE_CTE`. How an `OF` name resolves is
//! the host's ([`LockOfNames`]): a FROM item's reference name, as in
//! PostgreSQL; Trifox's xfODBC column form, which locks every relation of
//! the level for a name that names no FROM item of it; or Oracle's column,
//! which locks the FROM item that owns it.

use std::sync::Arc;

use datafusion_common::error::column_not_found;
use datafusion_common::refusal_err;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, SchemaError, TableReference, schema_datafusion_err,
};
use datafusion_common::{Result, sqlstate_datafusion_err};
use datafusion_expr::{
    LogicalPlan, SubqueryAlias, TableScanRowLock, TableScanRowLockMode,
    TableScanRowLockWaitPolicy,
};
use sqlparser::ast::{
    JoinOperator, LockClause, LockType, NonBlock, ObjectNamePart,
    OraclePartitionedJoinKind, Query, Select, SetExpr, TableAlias, TableFactor,
    TableWithJoins,
};

use crate::dml_carry::add_locking_junk_columns;
use crate::planner::{IdentNormalizer, LockOfNames, PlannerContext, SqlToRel};

const SYNTAX_ERROR: &str = "42601";
const UNDEFINED_TABLE: &str = "42P01";
const FEATURE_NOT_SUPPORTED: &str = "0A000";

/// A locking clause planned against its query: the lock it records on a
/// table scan, its strength as the statement spelled it, and the reference
/// name of its `OF` target.
struct PlannedLock {
    row_lock: TableScanRowLock,
    strength: LockType,
    target: Option<String>,
}

/// What kind of FROM item a range entry is, which decides whether a locking
/// clause may name it.
enum EntryKind<'q> {
    /// A stored relation (a table or a view).
    Relation,
    /// A derived table; locking it locks every relation it reads.
    Subquery(&'q Query),
    /// A common table expression reference.
    Cte,
    /// A set-returning function call.
    Function,
    /// A table-producing construct other than a function call (`JSON_TABLE`,
    /// `XMLTABLE`, a graph or pattern-matching table, an external table).
    TableFunction,
    /// An aliased parenthesized join.
    Join,
}

/// A FROM item as a locking clause addresses it: PostgreSQL's range-table
/// entry.
struct RangeEntry<'q> {
    /// The item's reference name: its alias, or the unqualified name of a
    /// relation or function. An unaliased derived table has none.
    name: Option<String>,
    kind: EntryKind<'q>,
    /// An outer join of this query level can null-extend the item's rows.
    nullable: bool,
}

impl RangeEntry<'_> {
    /// A stored relation or a derived table: the items a locking clause
    /// without `OF` locks. The other kinds are named in the FROM clause but
    /// hold no rows a lock could mark.
    fn lockable(&self) -> bool {
        matches!(self.kind, EntryKind::Relation | EntryKind::Subquery(_))
    }
}

/// The defining query's row-lock namespace, without its syntax or provider.
/// Built only when a caller locks a view whose body is expanded separately.
#[derive(Debug)]
pub struct ViewLockScope {
    ctes: CteReferences,
    join_aliases: Vec<String>,
    null_extended: bool,
    level: LockingLevel,
}

impl ViewLockScope {
    /// Capture a view query's CTE boundaries and nullable FROM items.
    pub fn new(query: &Query, normalize_identifiers: bool) -> Self {
        let normalizer = IdentNormalizer::new(normalize_identifiers);
        let planner = LockPlanner {
            ident_normalizer: &normalizer,
        };
        let context = PlannerContext::new();
        let ctes = query
            .with
            .as_ref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| planner.alias_name(&cte.alias))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let join_aliases = match query.body.as_ref() {
            SetExpr::Select(select) => planner
                .lock_range(select, &context, &ctes)
                .into_iter()
                .filter(|entry| matches!(entry.kind, EntryKind::Join))
                .filter_map(|entry| entry.name)
                .collect(),
            _ => Vec::new(),
        };
        Self {
            ctes: planner.query_cte_references(query, &context, &[]),
            join_aliases,
            null_extended: planner.locks_null_extended_rows(query, &context, &[]),
            level: LockingLevel::new(query),
        }
    }

    /// Apply a caller's lock with the same scope and lock combination rules
    /// as a locking clause written in the defining query.
    pub fn apply(
        &self,
        plan: LogicalPlan,
        row_lock: TableScanRowLock,
    ) -> Result<LogicalPlan> {
        let strength = match row_lock.mode {
            TableScanRowLockMode::ForUpdate => LockType::Update,
            TableScanRowLockMode::ForNoKeyUpdate => LockType::NoKeyUpdate,
            TableScanRowLockMode::ForShare => LockType::Share,
            TableScanRowLockMode::ForKeyShare => LockType::KeyShare,
        };
        if self.null_extended {
            return Err(sqlstate_datafusion_err(
                FEATURE_NOT_SUPPORTED,
                format!(
                    "FOR {strength} cannot be applied to the nullable side of an outer join"
                ),
            ));
        }
        let plan = apply_locks_to_plan(
            plan,
            &LockScope::Level,
            false,
            &self.join_aliases,
            Some(&self.ctes),
            &[PlannedLock {
                row_lock,
                strength,
                target: None,
            }],
            &mut [false],
        )?;
        self.level.apply(plan, strength, false)
    }
}

#[derive(Debug)]
enum LockingLevel {
    Select { having: bool },
    SetOperation,
    Other,
}

impl LockingLevel {
    fn new(query: &Query) -> Self {
        match query.body.as_ref() {
            SetExpr::Select(select) => Self::Select {
                having: select.having.is_some(),
            },
            SetExpr::SetOperation { .. } => Self::SetOperation,
            _ => Self::Other,
        }
    }

    fn apply(
        &self,
        plan: LogicalPlan,
        strength: LockType,
        as_written: bool,
    ) -> Result<LogicalPlan> {
        let refused = match self {
            Self::SetOperation => Some("UNION/INTERSECT/EXCEPT"),
            Self::Select { having } => {
                let (mut distinct, mut grouped, mut aggregated, mut windowed) =
                    (false, false, false, false);
                plan.apply(|node| {
                    match node {
                        // A FROM item's own query is a level of its own.
                        LogicalPlan::SubqueryAlias(_) => {
                            return Ok(TreeNodeRecursion::Jump);
                        }
                        LogicalPlan::Distinct(_) => distinct = true,
                        LogicalPlan::Aggregate(aggregate) => {
                            grouped |= !aggregate.group_expr.is_empty();
                            aggregated = true;
                        }
                        LogicalPlan::Window(_) => windowed = true,
                        _ => {}
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
                if distinct {
                    Some("DISTINCT clause")
                } else if grouped {
                    Some("GROUP BY clause")
                } else if *having {
                    Some("HAVING clause")
                } else if aggregated {
                    Some("aggregate functions")
                } else if windowed {
                    Some("window functions")
                } else {
                    None
                }
            }
            Self::Other => None,
        };
        if let Some(what) = refused {
            return Err(sqlstate_datafusion_err(
                FEATURE_NOT_SUPPORTED,
                format!("FOR {strength} is not allowed with {what}"),
            ));
        }
        if as_written {
            return Ok(plan);
        }
        add_locking_junk_columns(plan)
    }
}

/// Validate and decorate the query level whose clause is being applied.
pub(crate) fn plan_locking_level(
    plan: LogicalPlan,
    query: &Query,
    strength: LockType,
    as_written: bool,
) -> Result<LogicalPlan> {
    LockingLevel::new(query).apply(plan, strength, as_written)
}

struct LockPlanner<'a> {
    ident_normalizer: &'a IdentNormalizer,
}

impl SqlToRel<'_> {
    /// Apply `query`'s locking clauses to `plan`, the plan of its body.
    /// Every `OF` target resolves before any lock is checked against the
    /// join tree, PostgreSQL's order: an unresolvable target is reported even
    /// when another clause locks a null-extended relation.
    pub(crate) fn apply_query_locks(
        &self,
        plan: LogicalPlan,
        query: &Query,
        planner_context: &PlannerContext,
    ) -> Result<LogicalPlan> {
        if query.locks.is_empty() {
            return Ok(plan);
        }
        let planner = LockPlanner {
            ident_normalizer: &self.ident_normalizer,
        };
        let range = match query.body.as_ref() {
            SetExpr::Select(select) => {
                Some(planner.lock_range(select, planner_context, &[]))
            }
            _ => None,
        };
        let join_aliases: Vec<String> = range
            .iter()
            .flatten()
            .filter(|entry| matches!(entry.kind, EntryKind::Join))
            .filter_map(|entry| entry.name.clone())
            .collect();
        let of_names = self.context_provider.lock_of_names();
        let mut items = Vec::new();
        if of_names == LockOfNames::Columns {
            level_item_schemas(&plan, &join_aliases, &mut items);
        }
        let locks = query
            .locks
            .iter()
            .map(|lock| match of_names {
                LockOfNames::ColumnsLockLevel
                    if planner
                        .of_names_no_entry(lock, range.as_deref().unwrap_or_default()) =>
                {
                    Ok(level_lock(lock))
                }
                LockOfNames::Columns => planner.plan_column_lock(lock, &items),
                LockOfNames::Relations | LockOfNames::ColumnsLockLevel => {
                    planner.plan_lock(lock)
                }
            })
            .collect::<Result<Vec<_>>>()?;

        let ctes = match query.body.as_ref() {
            SetExpr::Select(select) => {
                Some(planner.cte_references(select, planner_context, &[]))
            }
            _ => None,
        };
        if let Some(range) = &range {
            let targets = locks
                .iter()
                .map(|lock| resolve_target(range, lock))
                .collect::<Result<Vec<_>>>()?;
            planner.reject_null_extended_locks(range, &locks, &targets, planner_context)?;
        }

        let mut matched = vec![false; locks.len()];
        let plan = apply_locks_to_plan(
            plan,
            &LockScope::Level,
            false,
            &join_aliases,
            ctes.as_ref(),
            &locks,
            &mut matched,
        )?;
        for (lock, matched) in locks.iter().zip(matched) {
            if let Some(target) = &lock.target
                && !matched
            {
                return Err(target_not_found(target, lock.strength));
            }
        }
        Ok(plan)
    }
}

impl LockPlanner<'_> {
    fn plan_lock(&self, lock: &LockClause) -> Result<PlannedLock> {
        let target = match &lock.of {
            None => None,
            Some(name) => {
                let [ObjectNamePart::Identifier(ident)] = name.0.as_slice() else {
                    return Err(sqlstate_datafusion_err(
                        SYNTAX_ERROR,
                        format!(
                            "FOR {} must specify unqualified relation names",
                            lock.lock_type
                        ),
                    ));
                };
                Some(self.ident_normalizer.normalize(ident.clone()))
            }
        };
        Ok(PlannedLock {
            row_lock: table_scan_row_lock(lock),
            strength: lock.lock_type,
            target,
        })
    }

    /// Oracle's `FOR UPDATE OF [[schema.]item.]column`
    /// ([`LockOfNames::Columns`]): the clause locks the FROM item among
    /// `items`, its level's, whose column the name is. A qualified name's
    /// qualifier names the item as a qualified column reference does; an
    /// unqualified one is a column of exactly one item.
    fn plan_column_lock(
        &self,
        lock: &LockClause,
        items: &[(&str, &DFSchemaRef)],
    ) -> Result<PlannedLock> {
        let Some(name) = &lock.of else {
            return self.plan_lock(lock);
        };
        let parts: Vec<String> = name
            .0
            .iter()
            .filter_map(ObjectNamePart::as_ident)
            .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            .collect();
        let (relation, column_name) = match parts.as_slice() {
            [column] => (None, column),
            [table, column] => (Some(TableReference::bare(table.as_str())), column),
            [schema, table, column] => (
                Some(TableReference::partial(schema.as_str(), table.as_str())),
                column,
            ),
            _ => {
                return Err(sqlstate_datafusion_err(
                    SYNTAX_ERROR,
                    format!(
                        "FOR {} OF names a column, qualified at most by its \
                         table and schema",
                        lock.lock_type
                    ),
                ));
            }
        };
        let column = Column::new(relation, column_name.as_str());
        let owns = |schema: &DFSchemaRef| match &column.relation {
            None => schema.has_column_with_unqualified_name(&column.name),
            Some(relation) => schema
                .index_of_column_by_name(Some(relation), &column.name)
                .is_some(),
        };
        let owners: Vec<&str> = items
            .iter()
            .filter(|(_, schema)| owns(schema))
            .map(|(item, _)| *item)
            .collect();
        let target = match owners.as_slice() {
            [owner] => (*owner).to_string(),
            [] => return Err(column_not_found(&column, &DFSchema::empty())),
            _ => {
                return Err(schema_datafusion_err!(SchemaError::AmbiguousReference {
                    field: Box::new(column),
                }));
            }
        };
        Ok(PlannedLock {
            row_lock: table_scan_row_lock(lock),
            strength: lock.lock_type,
            target: Some(target),
        })
    }

    /// Whether `lock` writes an `OF` name whose last part names no FROM item
    /// of `range`, its query level: the column form of a client whose `OF`
    /// list names columns, qualified (`OF t.c`) or not.
    fn of_names_no_entry(&self, lock: &LockClause, range: &[RangeEntry<'_>]) -> bool {
        let Some(last) = lock
            .of
            .as_ref()
            .and_then(|name| name.0.last())
            .and_then(ObjectNamePart::as_ident)
        else {
            return false;
        };
        let name = self.ident_normalizer.normalize(last.clone());
        !range
            .iter()
            .any(|entry| entry.name.as_deref() == Some(name.as_str()))
    }

    /// The FROM items of one query level, in PostgreSQL's range-table order:
    /// a parenthesized join's own entry follows its members'. `nested_ctes`
    /// names the common table expressions a nested query declares, beside
    /// the ones the planner context already holds.
    fn lock_range<'q>(
        &self,
        select: &'q Select,
        planner_context: &PlannerContext,
        nested_ctes: &[String],
    ) -> Vec<RangeEntry<'q>> {
        let mut range = Vec::new();
        for item in &select.from {
            self.collect_table_with_joins(
                item,
                false,
                planner_context,
                nested_ctes,
                &mut range,
            );
        }
        range
    }

    fn collect_table_with_joins<'q>(
        &self,
        item: &'q TableWithJoins,
        nullable: bool,
        planner_context: &PlannerContext,
        nested_ctes: &[String],
        range: &mut Vec<RangeEntry<'q>>,
    ) {
        let start = range.len();
        self.collect_factor(
            &item.relation,
            nullable,
            planner_context,
            nested_ctes,
            range,
        );
        for join in &item.joins {
            let right_start = range.len();
            let (left_nullable, right_nullable) =
                outer_join_nullable_sides(&join.join_operator);
            self.collect_factor(
                &join.relation,
                nullable || right_nullable,
                planner_context,
                nested_ctes,
                range,
            );
            if left_nullable {
                for entry in &mut range[start..right_start] {
                    entry.nullable = true;
                }
            }
        }
    }

    fn collect_factor<'q>(
        &self,
        factor: &'q TableFactor,
        nullable: bool,
        planner_context: &PlannerContext,
        nested_ctes: &[String],
        range: &mut Vec<RangeEntry<'q>>,
    ) {
        let alias_name = |alias: &Option<TableAlias>| {
            alias.as_ref().map(|alias| self.alias_name(alias))
        };
        let (name, kind) = match factor {
            TableFactor::Table {
                name,
                alias,
                args: None,
                ..
            } => {
                let relation = name
                    .0
                    .last()
                    .and_then(ObjectNamePart::as_ident)
                    .map(|ident| self.ident_normalizer.normalize(ident.clone()));
                let cte_reference = name.0.len() == 1
                    && relation.as_ref().is_some_and(|relation| {
                        nested_ctes.contains(relation)
                            || planner_context.get_cte(relation).is_some()
                    });
                let kind = if cte_reference {
                    EntryKind::Cte
                } else {
                    EntryKind::Relation
                };
                (alias_name(alias).or(relation), kind)
            }
            TableFactor::Table {
                name,
                alias,
                args: Some(_),
                ..
            }
            | TableFactor::Function { name, alias, .. } => {
                let function = name
                    .0
                    .last()
                    .and_then(ObjectNamePart::as_ident)
                    .map(|ident| self.ident_normalizer.normalize(ident.clone()));
                (alias_name(alias).or(function), EntryKind::Function)
            }
            TableFactor::UNNEST { alias, .. } => (
                alias_name(alias).or_else(|| Some("unnest".to_string())),
                EntryKind::Function,
            ),
            TableFactor::TableFunction { alias, .. }
            | TableFactor::RowsFrom { alias, .. } => {
                (alias_name(alias), EntryKind::Function)
            }
            TableFactor::Derived {
                subquery, alias, ..
            } => (alias_name(alias), EntryKind::Subquery(subquery)),
            TableFactor::JsonTable { alias, .. }
            | TableFactor::OpenJsonTable { alias, .. }
            | TableFactor::OracleExternal { alias, .. }
            | TableFactor::Pivot { alias, .. }
            | TableFactor::Unpivot { alias, .. }
            | TableFactor::MatchRecognize { alias, .. }
            | TableFactor::XmlTable { alias, .. }
            | TableFactor::GraphTable { alias, .. } => {
                (alias_name(alias), EntryKind::TableFunction)
            }
            TableFactor::SqlJsonTable(table) => {
                (alias_name(&table.alias), EntryKind::TableFunction)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                self.collect_table_with_joins(
                    table_with_joins,
                    nullable,
                    planner_context,
                    nested_ctes,
                    range,
                );
                let Some(alias) = alias else {
                    return;
                };
                (Some(self.alias_name(alias)), EntryKind::Join)
            }
        };
        range.push(RangeEntry {
            name,
            kind,
            nullable,
        });
    }

    /// The CTE references among `select`'s FROM items and those of the
    /// derived tables it reads. `ctes` names the common table expressions an
    /// enclosing nested query declares, beside the planner context's.
    fn cte_references(
        &self,
        select: &Select,
        planner_context: &PlannerContext,
        ctes: &[String],
    ) -> CteReferences {
        let mut references = CteReferences::default();
        for entry in self.lock_range(select, planner_context, ctes) {
            match entry.kind {
                EntryKind::Cte => references.names.extend(entry.name),
                EntryKind::Subquery(query) => {
                    let inner = self.query_cte_references(query, planner_context, ctes);
                    match entry.name {
                        Some(name) => references.derived.push((name, inner)),
                        None => {
                            references.names.extend(inner.names);
                            references.derived.extend(inner.derived);
                        }
                    }
                }
                EntryKind::Relation
                | EntryKind::Function
                | EntryKind::TableFunction
                | EntryKind::Join => {}
            }
        }
        references
    }

    /// [`Self::cte_references`] of the body of `query`, a derived table,
    /// with the common table expressions it declares in scope.
    fn query_cte_references(
        &self,
        query: &Query,
        planner_context: &PlannerContext,
        enclosing_ctes: &[String],
    ) -> CteReferences {
        let mut ctes = enclosing_ctes.to_vec();
        if let Some(with) = &query.with {
            ctes.extend(
                with.cte_tables
                    .iter()
                    .map(|cte| self.alias_name(&cte.alias)),
            );
        }
        match query.body.as_ref() {
            SetExpr::Select(select) => {
                self.cte_references(select, planner_context, &ctes)
            }
            _ => CteReferences::default(),
        }
    }

    fn alias_name(&self, alias: &TableAlias) -> String {
        self.ident_normalizer.normalize(alias.name.clone())
    }

    /// Refuse a lock on a relation an outer join can null-extend. A locked
    /// derived table locks every relation it reads, so an outer join inside
    /// it counts as well.
    fn reject_null_extended_locks(
        &self,
        range: &[RangeEntry<'_>],
        locks: &[PlannedLock],
        targets: &[Option<usize>],
        planner_context: &PlannerContext,
    ) -> Result<()> {
        let mut strengths: Vec<Option<LockType>> = vec![None; range.len()];
        for (lock, target) in locks.iter().zip(targets) {
            let locked: Vec<usize> = match target {
                Some(index) => vec![*index],
                None => (0..range.len())
                    .filter(|&index| range[index].lockable())
                    .collect(),
            };
            for index in locked {
                strengths[index] = Some(match strengths[index] {
                    Some(existing) => stronger(existing, lock.strength),
                    None => lock.strength,
                });
            }
        }
        for (entry, strength) in range.iter().zip(strengths) {
            let Some(strength) = strength else {
                continue;
            };
            let null_extended = entry.nullable
                || match entry.kind {
                    EntryKind::Subquery(subquery) => {
                        self.locks_null_extended_rows(subquery, planner_context, &[])
                    }
                    _ => false,
                };
            if null_extended {
                return Err(sqlstate_datafusion_err(
                    FEATURE_NOT_SUPPORTED,
                    format!(
                        "FOR {strength} cannot be applied to the nullable side of an outer join"
                    ),
                ));
            }
        }
        Ok(())
    }

    /// Whether locking every relation `query` reads locks one an outer join
    /// of its own can null-extend.
    fn locks_null_extended_rows(
        &self,
        query: &Query,
        planner_context: &PlannerContext,
        enclosing_ctes: &[String],
    ) -> bool {
        let mut ctes = enclosing_ctes.to_vec();
        if let Some(with) = &query.with {
            ctes.extend(
                with.cte_tables
                    .iter()
                    .map(|cte| self.alias_name(&cte.alias)),
            );
        }
        let SetExpr::Select(select) = query.body.as_ref() else {
            return false;
        };
        self.lock_range(select, planner_context, &ctes)
            .iter()
            .filter(|entry| entry.lockable())
            .any(|entry| {
                entry.nullable
                    || match entry.kind {
                        EntryKind::Subquery(subquery) => self.locks_null_extended_rows(
                            subquery,
                            planner_context,
                            &ctes,
                        ),
                        _ => false,
                    }
            })
    }
}

/// The range entry a locking clause's `OF` target names: the first FROM item
/// with that reference name, which must be one a lock can mark.
fn resolve_target(range: &[RangeEntry<'_>], lock: &PlannedLock) -> Result<Option<usize>> {
    let Some(target) = &lock.target else {
        return Ok(None);
    };
    let Some(index) = range
        .iter()
        .position(|entry| entry.name.as_deref() == Some(target.as_str()))
    else {
        return Err(target_not_found(target, lock.strength));
    };
    let refused = match range[index].kind {
        EntryKind::Relation | EntryKind::Subquery(_) => return Ok(Some(index)),
        EntryKind::Cte => "a WITH query",
        EntryKind::Function => "a function",
        EntryKind::TableFunction => "a table function",
        EntryKind::Join => "a join",
    };
    Err(sqlstate_datafusion_err(
        FEATURE_NOT_SUPPORTED,
        format!("FOR {} cannot be applied to {refused}", lock.strength),
    ))
}

/// `lock` without its `OF` list: it locks every relation of its level, as
/// the clause a client writes `OF` columns in does.
fn level_lock(lock: &LockClause) -> PlannedLock {
    PlannedLock {
        row_lock: table_scan_row_lock(lock),
        strength: lock.lock_type,
        target: None,
    }
}

fn target_not_found(
    target: &str,
    strength: LockType,
) -> datafusion_common::DataFusionError {
    sqlstate_datafusion_err(
        UNDEFINED_TABLE,
        format!(
            "relation \"{target}\" in FOR {strength} clause not found in FROM clause"
        ),
    )
}

/// The stronger of two lock strengths, as a relation locked by several
/// clauses holds the strongest of them.
fn stronger(left: LockType, right: LockType) -> LockType {
    let rank = |strength: LockType| match strength {
        LockType::KeyShare => 0,
        LockType::Share => 1,
        LockType::NoKeyUpdate => 2,
        LockType::Update => 3,
    };
    if rank(right) > rank(left) {
        right
    } else {
        left
    }
}

/// Which inputs of a join, `(left, right)`, the join can null-extend.
fn outer_join_nullable_sides(operator: &JoinOperator) -> (bool, bool) {
    match operator {
        JoinOperator::Left(_) | JoinOperator::LeftOuter(_) | JoinOperator::OuterApply => {
            (false, true)
        }
        JoinOperator::Right(_) | JoinOperator::RightOuter(_) => (true, false),
        JoinOperator::FullOuter(_) => (true, true),
        JoinOperator::OraclePartitioned { kind, .. } => {
            match kind {
                OraclePartitionedJoinKind::Left
                | OraclePartitionedJoinKind::LeftOuter => (false, true),
                OraclePartitionedJoinKind::Right
                | OraclePartitionedJoinKind::RightOuter => (true, false),
                OraclePartitionedJoinKind::FullOuter => (true, true),
            }
        }
        JoinOperator::Join(_)
        | JoinOperator::Inner(_)
        | JoinOperator::CrossJoin(_)
        | JoinOperator::Semi(_)
        | JoinOperator::LeftSemi(_)
        | JoinOperator::RightSemi(_)
        | JoinOperator::Anti(_)
        | JoinOperator::LeftAnti(_)
        | JoinOperator::RightAnti(_)
        | JoinOperator::CrossApply
        | JoinOperator::AsOf { .. }
        | JoinOperator::StraightJoin(_) => (false, false),
    }
}

fn table_scan_row_lock(lock: &LockClause) -> TableScanRowLock {
    let mode = match lock.lock_type {
        LockType::KeyShare => TableScanRowLockMode::ForKeyShare,
        LockType::Share => TableScanRowLockMode::ForShare,
        LockType::NoKeyUpdate => TableScanRowLockMode::ForNoKeyUpdate,
        LockType::Update => TableScanRowLockMode::ForUpdate,
    };
    let wait_policy = match lock.nonblock {
        None => TableScanRowLockWaitPolicy::Block,
        Some(NonBlock::Nowait) => TableScanRowLockWaitPolicy::Nowait,
        Some(NonBlock::SkipLocked) => TableScanRowLockWaitPolicy::SkipLocked,
        Some(NonBlock::Wait(seconds)) => TableScanRowLockWaitPolicy::Wait(seconds),
    };
    // Whether the scan is read through a table alias is recorded where the
    // lock reaches it (`apply_locks_to_plan`).
    TableScanRowLock {
        mode,
        wait_policy,
        unaliased: false,
    }
}

/// The FROM items of one query level that are common table expression
/// references, by reference name, and those of each aliased derived table
/// it reads. An unaliased derived table's are the level's own, since its
/// FROM items reach the plan without an alias of their own.
#[derive(Debug, Default)]
struct CteReferences {
    names: Vec<String>,
    derived: Vec<(String, CteReferences)>,
}

impl CteReferences {
    /// The CTE references of the derived table `name` reads.
    fn of_derived(&self, name: &str) -> Option<&CteReferences> {
        self.derived
            .iter()
            .find(|(derived, _)| derived == name)
            .map(|(_, references)| references)
    }
}

/// Where in a query level's plan a table scan sits, for the locks it takes.
#[derive(Clone)]
enum LockScope {
    /// Among the FROM items of the query level itself: an aliased item or a
    /// bare table scan is addressed by its reference name.
    Level,
    /// Inside a FROM item; the locks naming that item reach every scan in it.
    Within(Vec<usize>),
}

/// Record the locks on the table scans they reach: a clause without `OF` on
/// every scan, and one with `OF` on every scan of the FROM item it names.
/// The plan nodes of an aliased parenthesized join (`join_aliases`) stay at
/// the level, since its members are FROM items of the level themselves. No
/// lock reaches into a CTE reference `ctes` names. `table_alias` tells
/// whether `plan` is the input of a table alias (`FROM t AS x`, a
/// `SubqueryAlias` directly over a table scan); each lock records whether its
/// scan is read without one ([`TableScanRowLock::unaliased`]). A view or
/// derived table is a `SubqueryAlias` over a query, and a column alias list
/// renames the scan's columns through a projection, so neither is a table
/// alias.
fn apply_locks_to_plan(
    plan: LogicalPlan,
    scope: &LockScope,
    table_alias: bool,
    join_aliases: &[String],
    ctes: Option<&CteReferences>,
    locks: &[PlannedLock],
    matched: &mut [bool],
) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            let name = alias.alias.table();
            if ctes.is_some_and(|ctes| ctes.names.iter().any(|cte| cte == name)) {
                return Ok(LogicalPlan::SubqueryAlias(alias));
            }
            let (inner_scope, inner_ctes) = match scope {
                LockScope::Level if join_aliases.iter().any(|join| join == name) => {
                    (LockScope::Level, ctes)
                }
                LockScope::Level => (
                    LockScope::Within(targeting(locks, name, matched)),
                    ctes.and_then(|ctes| ctes.of_derived(name)),
                ),
                LockScope::Within(_) => {
                    (scope.clone(), ctes.and_then(|ctes| ctes.of_derived(name)))
                }
            };
            let inner_table_alias =
                matches!(alias.input.as_ref(), LogicalPlan::TableScan(_));
            let input = apply_locks_to_plan(
                Arc::unwrap_or_clone(alias.input),
                &inner_scope,
                inner_table_alias,
                join_aliases,
                inner_ctes,
                locks,
                matched,
            )?;
            SubqueryAlias::try_new(Arc::new(input), alias.alias)
                .map(LogicalPlan::SubqueryAlias)
        }
        LogicalPlan::TableScan(mut scan) => {
            let mut applied: Vec<usize> = locks
                .iter()
                .enumerate()
                .filter(|(_, lock)| lock.target.is_none())
                .map(|(index, _)| index)
                .collect();
            match scope {
                LockScope::Level => {
                    applied.extend(targeting(locks, scan.table_name.table(), matched))
                }
                LockScope::Within(inherited) => applied.extend(inherited),
            }
            if scan.version.is_some() && !applied.is_empty() {
                return refusal_err!(
                    "25006",
                    "row locks cannot be acquired against AS OF SYSTEM TIME snapshots: \"{}\"",
                    scan.table_name.table()
                );
            }
            for index in applied {
                let lock = TableScanRowLock {
                    unaliased: !table_alias,
                    ..locks[index].row_lock
                };
                scan.row_lock = Some(match scan.row_lock {
                    None => lock,
                    Some(existing) => combine_row_locks(existing, lock)?,
                });
            }
            Ok(LogicalPlan::TableScan(scan))
        }
        other => other
            .map_children(|child| {
                apply_locks_to_plan(
                    child,
                    scope,
                    false,
                    join_aliases,
                    ctes,
                    locks,
                    matched,
                )
                .map(Transformed::yes)
            })
            .map(|transformed| transformed.data),
    }
}

/// The FROM items of the level `plan` plans, by reference name, with the
/// schema each presents: a table alias, a view, a derived table or a CTE
/// reference is its `SubqueryAlias`, an unaliased table its scan; an
/// aliased parenthesized join (`join_aliases`) is passed through to its
/// members, as [`apply_locks_to_plan`] passes through it at
/// [`LockScope::Level`].
fn level_item_schemas<'p>(
    plan: &'p LogicalPlan,
    join_aliases: &[String],
    items: &mut Vec<(&'p str, &'p DFSchemaRef)>,
) {
    match plan {
        LogicalPlan::SubqueryAlias(alias)
            if !join_aliases.iter().any(|join| join == alias.alias.table()) =>
        {
            items.push((alias.alias.table(), &alias.schema));
        }
        LogicalPlan::TableScan(scan) => {
            items.push((scan.table_name.table(), &scan.projected_schema));
        }
        other => {
            for input in other.inputs() {
                level_item_schemas(input, join_aliases, items);
            }
        }
    }
}

/// The locks whose `OF` target is `name`, marked as having reached a scan.
fn targeting(locks: &[PlannedLock], name: &str, matched: &mut [bool]) -> Vec<usize> {
    let mut found = Vec::new();
    for (index, lock) in locks.iter().enumerate() {
        if lock.target.as_deref() == Some(name) {
            matched[index] = true;
            found.push(index);
        }
    }
    found
}

fn combine_row_locks(
    left: TableScanRowLock,
    right: TableScanRowLock,
) -> Result<TableScanRowLock> {
    if left.wait_policy != TableScanRowLockWaitPolicy::Block
        && right.wait_policy != TableScanRowLockWaitPolicy::Block
        && left.wait_policy != right.wait_policy
    {
        return refusal_err!("0A000",
            "conflicting row lock wait policies for the same table scan: {} and {}",
            left.wait_policy,
            right.wait_policy
        );
    }

    let wait_policy = if left.wait_policy != TableScanRowLockWaitPolicy::Block {
        left.wait_policy
    } else {
        right.wait_policy
    };

    Ok(TableScanRowLock {
        mode: left.mode.max(right.mode),
        wait_policy,
        // A lock that reached the scan through its table alias tells that
        // the alias is the scan's own.
        unaliased: left.unaliased && right.unaliased,
    })
}
