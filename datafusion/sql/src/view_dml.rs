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

//! Retargeting a write on an automatically updatable view onto its base
//! relation, the analogue of PostgreSQL's `rewriteTargetView` performed by
//! the SQL planner itself.
//!
//! The host resolves whether a DML target is an automatically updatable view
//! through [`ContextProvider::resolve_dml_view_target`]; these helpers apply
//! only the structural write retarget: relation names and INSERT column
//! lists. The targets of a `SET` list, predicates, assignment values, and RETURNING
//! remain user syntax until the statement planner binds them against the
//! view's semantic read scope and substitutes those bound expressions onto the
//! base row. Column defaults and hidden row identity then resolve through the
//! ordinary base-relation write path. The base relation is a view where one
//! beneath the written view takes the write by triggers or rules of its own.
//!
//! [`ContextProvider::resolve_dml_view_target`]: crate::planner::ContextProvider::resolve_dml_view_target

use crate::ast_walk::Walk as AstWalk;
use crate::planner::{ViewColumnDefault, ViewDmlTarget};
use datafusion_common::Result;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::{BoundSqlExpression, LogicalPlan};
use sqlparser::ast::{
    Assignment, AssignmentTarget, ColumnTarget, Expr as SQLExpr, Ident, MergeAction,
    MergeClause, MergeInsertKind, ObjectName, ObjectNamePart, SelectItem, SetExpr,
    TableAlias, TableFactor, TableWithJoins, Visitor,
};
use std::ops::ControlFlow;
use std::sync::Arc;

/// Record the already-bound conditions the check options of `target`'s views
/// hold the retargeted write's rows to on its DML plan node. A RETURNING
/// clause can leave the write under a projection, so the DML node is found
/// rather than assumed to be the root.
pub(crate) fn stamp_check_options(
    plan: LogicalPlan,
    target: &ViewDmlTarget,
) -> Result<LogicalPlan> {
    if target.check_options.is_empty() {
        return Ok(plan);
    }
    plan.transform_down(|node| match node {
        LogicalPlan::Dml(mut dml) => {
            dml.check_options = target.check_options.clone();
            // A write nested in the input has a target of its own.
            Ok(Transformed::new(
                LogicalPlan::Dml(dml),
                true,
                TreeNodeRecursion::Jump,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

/// Plan the retargeted write over the source the host stamps for the view's
/// base relation: the DML node's target, and the scan of the rows an UPDATE
/// or DELETE acts on. Any other scan of the base relation is a read the
/// statement wrote itself, and a data-modifying statement nested in the
/// input has a target of its own.
pub(crate) fn stamp_base_source(
    plan: LogicalPlan,
    target: &ViewDmlTarget,
) -> Result<LogicalPlan> {
    let Some(base_source) = &target.base_source else {
        return Ok(plan);
    };
    plan.transform_down(|node| match node {
        LogicalPlan::Dml(mut dml) => {
            dml.target = base_source.stamp(dml.target)?;
            let input = Arc::unwrap_or_clone(dml.input)
                .transform_down(|node| match node {
                    LogicalPlan::TableScan(mut scan) if scan.result_relation => {
                        scan.source = base_source.stamp(scan.source)?;
                        Ok(Transformed::new(
                            LogicalPlan::TableScan(scan),
                            true,
                            TreeNodeRecursion::Jump,
                        ))
                    }
                    nested @ (LogicalPlan::Dml(_) | LogicalPlan::Merge(_)) => {
                        Ok(Transformed::new(nested, false, TreeNodeRecursion::Jump))
                    }
                    other => Ok(Transformed::no(other)),
                })?
                .data;
            dml.input = Arc::new(input);
            Ok(Transformed::new(
                LogicalPlan::Dml(dml),
                true,
                TreeNodeRecursion::Jump,
            ))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

/// `scan`, the scan of the base relation whose rows a statement written
/// against the view finds, with the source the host stamps for that relation,
/// where the statement is planned as those rows and not as their write.
pub(crate) fn read_base_source(
    scan: LogicalPlan,
    target: &ViewDmlTarget,
) -> Result<LogicalPlan> {
    let Some(base_source) = &target.base_source else {
        return Ok(scan);
    };
    scan.transform_down(|node| match node {
        LogicalPlan::TableScan(mut scan) => {
            scan.source = base_source.stamp(scan.source)?;
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|transformed| transformed.data)
}

/// Why the columns a statement writes of a view do not retarget.
pub(crate) enum RewriteFailure {
    /// No base column backs the column of `view_name`, the view the statement
    /// names or one beneath it; the host words the refusal through
    /// [`ViewDmlError`](crate::planner::ViewDmlError).
    NotUpdatable {
        verb: &'static str,
        view_name: String,
        column: String,
    },
    /// The view has no column of this name.
    UnknownColumn(Ident),
    /// Two of the view's columns the statement writes show this one column of
    /// the relation it writes them to.
    WrittenTwice(String),
    /// The statement's column list names this column of the view twice.
    NamedTwice(Ident),
}

/// The relation spellings a qualified column reference in the statement may
/// carry: the view's bare name and the statement's own spelling of it.
pub(crate) fn view_reference_qualifiers(
    target: &ViewDmlTarget,
    written: &ObjectName,
) -> Vec<String> {
    let mut qualifiers = vec![target.view_name.clone()];
    if let Some(last) = written.0.last().and_then(ObjectNamePart::as_ident)
        && !qualifiers
            .iter()
            .any(|qualifier| qualifier.eq_ignore_ascii_case(&last.value))
    {
        qualifiers.push(last.value.clone());
    }
    qualifiers
}

pub(crate) struct RewrittenInsert {
    pub table: ObjectName,
    pub columns: Vec<Ident>,
    /// The views' own defaults, already mapped onto the final base relation.
    /// The INSERT planner applies these semantic expressions wherever a
    /// column takes a default: the statement leaves it out, or writes
    /// `DEFAULT` for it.
    pub column_defaults: Vec<(String, BoundSqlExpression)>,
    pub returning: Option<Vec<SelectItem>>,
}

/// Retarget an INSERT's pieces onto the base relation. Without a column list
/// the write covers the view's columns in order, as many as `source_width`
/// says the source has, none for `DEFAULT VALUES`, or all of them without
/// one; naming them explicitly is what lets the base relation's own defaults
/// fill the rest. Base column names are the catalog's resolved spellings, so
/// the rewritten list quotes them and identifier normalization leaves them as
/// they are.
pub(crate) fn rewrite_insert(
    target: &ViewDmlTarget,
    _written_table: &ObjectName,
    columns: &[Ident],
    column_targets: Option<&[ColumnTarget]>,
    source_width: Option<usize>,
    returning: Option<&[SelectItem]>,
) -> Result<RewrittenInsert, RewriteFailure> {
    let width = source_width.unwrap_or(target.columns.len());
    let rewritten_columns =
        base_insert_columns(target, columns, column_targets, width, "insert into")?;

    let column_defaults = base_column_defaults(target, "insert into")?;

    // RETURNING remains in the view namespace. After binding, the DML planner
    // substitutes the view's semantic read expressions over the base row.
    let returning = returning.map(<[SelectItem]>::to_vec);
    Ok(RewrittenInsert {
        table: target.base_relation.clone(),
        columns: rewritten_columns,
        column_defaults,
        returning,
    })
}

/// The views' own defaults, keyed by the base column each one fills. They
/// override the base relation's for a column an INSERT leaves out or writes
/// as `DEFAULT`, and an outer view's overrides that of a view beneath it,
/// which is given the outer one's value. They stay semantic: no expression is
/// appended to the statement's syntax. A default on a computed column of one
/// of the views has no base column to fill, so an INSERT that would take it is
/// refused.
fn base_column_defaults(
    target: &ViewDmlTarget,
    verb: &'static str,
) -> Result<Vec<(String, BoundSqlExpression)>, RewriteFailure> {
    let mut defaults: Vec<(String, BoundSqlExpression)> = Vec::new();
    for view in target.defaults.iter().flatten() {
        for ViewColumnDefault {
            column,
            base_column,
            default,
        } in &view.columns
        {
            let Some(base_column) = base_column else {
                return Err(RewriteFailure::NotUpdatable {
                    verb,
                    view_name: view.view_name.clone(),
                    column: column.clone(),
                });
            };
            if !defaults.iter().any(|(filled, _)| filled == base_column) {
                defaults.push((base_column.clone(), default.clone()));
            }
        }
    }
    Ok(defaults)
}

/// How many columns the rows of `body` have, where its syntax tells: a
/// wildcard and a `TABLE` have as many as what they read.
pub(crate) fn written_width(body: &SetExpr) -> Option<usize> {
    match body {
        SetExpr::Values(values) => values.rows.first().map(Vec::len),
        SetExpr::Select(select) => select
            .projection
            .iter()
            .all(|item| {
                matches!(
                    item,
                    SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                )
            })
            .then_some(select.projection.len()),
        SetExpr::Query(query) => written_width(&query.body),
        SetExpr::SetOperation { left, .. } => written_width(left),
        _ => None,
    }
}

/// The base columns an INSERT through the view writes, quoted so identifier
/// normalization keeps the catalog's spelling. A written list maps column by
/// column; without one the row covers the view's first `width` columns in
/// order. A computed view column cannot be written, and two view columns
/// cannot write one base column as a whole; `column_targets` says which of
/// `columns` are written in part.
fn base_insert_columns(
    target: &ViewDmlTarget,
    columns: &[Ident],
    column_targets: Option<&[ColumnTarget]>,
    width: usize,
    verb: &'static str,
) -> Result<Vec<Ident>, RewriteFailure> {
    if columns.is_empty() {
        let mut rewritten = Vec::with_capacity(width);
        for (view_column, base_column) in target.columns.iter().take(width) {
            let Some(base_column) = base_column else {
                return Err(RewriteFailure::NotUpdatable {
                    verb,
                    view_name: target.view_name.clone(),
                    column: view_column.clone(),
                });
            };
            let base_column = Ident::with_quote('"', base_column.as_str());
            if rewritten.contains(&base_column) {
                return Err(RewriteFailure::WrittenTwice(base_column.value));
            }
            rewritten.push(base_column);
        }
        return Ok(rewritten);
    }
    let in_part = |index: usize| {
        column_targets
            .and_then(|targets| targets.get(index))
            .is_some_and(|target| !target.indirection.is_empty())
    };
    let mut rewritten: Vec<Ident> = Vec::with_capacity(columns.len());
    for (index, column) in columns.iter().enumerate() {
        let base_column = match target.base_column(&column.value) {
            Some(Some(base_column)) => base_column,
            Some(None) => {
                return Err(RewriteFailure::NotUpdatable {
                    verb,
                    view_name: target.view_name.clone(),
                    column: column.value.clone(),
                });
            }
            None => return Err(RewriteFailure::UnknownColumn(column.clone())),
        };
        let written_before = columns[..index].iter().zip(&rewritten).enumerate().find(
            |(earlier, (_, written))| {
                written.value == base_column && !(in_part(*earlier) && in_part(index))
            },
        );
        if let Some((_, (named, _))) = written_before {
            return Err(if named.value == column.value {
                RewriteFailure::NamedTwice(column.clone())
            } else {
                RewriteFailure::WrittenTwice(base_column.to_string())
            });
        }
        let mut renamed = column.clone();
        renamed.value = base_column.to_string();
        renamed.quote_style = Some('"');
        rewritten.push(renamed);
    }
    Ok(rewritten)
}

/// Retarget a MERGE's INSERT arms onto the base relation: an arm's column
/// list names base columns, and an arm without one names the view columns
/// its row covers. An UPDATE arm keeps naming the view's columns. Returns,
/// per arm, the views' own defaults for an INSERT arm, keyed by the base
/// column; they take the place of the base relation's defaults. As in
/// PostgreSQL, every failure names the verb `merge into`.
pub(crate) fn rewrite_merge_clauses(
    target: &ViewDmlTarget,
    clauses: &mut [MergeClause],
) -> Result<Vec<Vec<(String, BoundSqlExpression)>>, RewriteFailure> {
    const VERB: &str = "merge into";
    let mut view_defaults = Vec::with_capacity(clauses.len());
    for clause in clauses {
        let mut arm_defaults = Vec::new();
        match &mut clause.action {
            MergeAction::Insert(insert) => {
                let width = match &insert.kind {
                    MergeInsertKind::Values(values) => {
                        values.rows.first().map_or(0, Vec::len)
                    }
                    MergeInsertKind::DefaultValues => 0,
                    MergeInsertKind::Row => target.columns.len(),
                };
                arm_defaults = base_column_defaults(target, VERB)?;
                insert.columns = base_insert_columns(
                    target,
                    &insert.columns,
                    insert.column_targets.as_deref(),
                    width,
                    VERB,
                )?;
            }
            MergeAction::Update { .. } | MergeAction::Delete | MergeAction::DoNothing => {
            }
        }
        view_defaults.push(arm_defaults);
    }
    Ok(view_defaults)
}

pub(crate) struct RewrittenUpdate {
    pub table: TableWithJoins,
    pub predicate: Option<SQLExpr>,
    pub returning: Option<Vec<SelectItem>>,
}

pub(crate) fn rewrite_update(
    target: &ViewDmlTarget,
    table: &TableWithJoins,
    assignments: &[Assignment],
    predicate: Option<&SQLExpr>,
    returning: Option<&[SelectItem]>,
) -> RewrittenUpdate {
    let TableFactor::Table { name: written, .. } = &table.relation else {
        return RewrittenUpdate {
            table: table.clone(),
            predicate: predicate.cloned(),
            returning: returning.map(<[SelectItem]>::to_vec),
        };
    };
    let qualifiers = view_reference_qualifiers(target, written);
    // Keep the view's name reachable as a qualifier, but only when the
    // statement actually uses it: `UPDATE v SET .. WHERE v.c = 1` stays valid
    // after the target becomes the base relation, while the far more common
    // unqualified statement keeps its unaliased shape.
    let needs_alias = assignments.iter().any(|assignment| {
        references_qualifier(&assignment.value, &qualifiers)
            || target_names_qualifier(&assignment.target, &qualifiers)
    }) || predicate
        .is_some_and(|predicate| references_qualifier(predicate, &qualifiers))
        || returning
            .is_some_and(|items| returning_references_qualifier(items, &qualifiers));

    let mut rewritten_table = table.clone();
    if let TableFactor::Table { name, alias, .. } = &mut rewritten_table.relation {
        *name = target.base_relation.clone();
        if alias.is_none() && needs_alias {
            *alias = Some(TableAlias {
                name: Ident::with_quote('"', target.view_name.as_str()),
                columns: Vec::new(),
                implicit: false,
            });
        }
    }

    let rewritten_predicate = predicate.cloned();
    let returning = returning.map(<[SelectItem]>::to_vec);
    RewrittenUpdate {
        table: rewritten_table,
        predicate: rewritten_predicate,
        returning,
    }
}

pub(crate) struct RewrittenDelete {
    pub table: TableWithJoins,
    pub predicate: Option<SQLExpr>,
    pub returning: Option<Vec<SelectItem>>,
}

pub(crate) fn rewrite_delete(
    target: &ViewDmlTarget,
    table: &TableWithJoins,
    predicate: Option<&SQLExpr>,
    returning: Option<&[SelectItem]>,
) -> RewrittenDelete {
    let TableFactor::Table { name: written, .. } = &table.relation else {
        return RewrittenDelete {
            table: table.clone(),
            predicate: predicate.cloned(),
            returning: returning.map(<[SelectItem]>::to_vec),
        };
    };
    let qualifiers = view_reference_qualifiers(target, written);
    let needs_alias =
        predicate.is_some_and(|predicate| references_qualifier(predicate, &qualifiers));

    let mut rewritten_table = table.clone();
    if let TableFactor::Table { name, alias, .. } = &mut rewritten_table.relation {
        *name = target.base_relation.clone();
        if alias.is_none() && needs_alias {
            *alias = Some(TableAlias {
                name: Ident::with_quote('"', target.view_name.as_str()),
                columns: Vec::new(),
                implicit: false,
            });
        }
    }

    let rewritten_predicate = predicate.cloned();
    let returning = returning.map(<[SelectItem]>::to_vec);
    RewrittenDelete {
        table: rewritten_table,
        predicate: rewritten_predicate,
        returning,
    }
}

/// Whether a name of the `SET` target begins with one of `qualifiers`.
fn target_names_qualifier(target: &AssignmentTarget, qualifiers: &[String]) -> bool {
    let names = match target {
        AssignmentTarget::ColumnName(name) => std::slice::from_ref(name),
        AssignmentTarget::Indirection(part) => std::slice::from_ref(&part.column),
        AssignmentTarget::Tuple(names) => names.as_slice(),
        AssignmentTarget::Row(_) => &[],
    };
    names.iter().any(|name| match name.0.as_slice() {
        [first, _, ..] => first.as_ident().is_some_and(|first| {
            qualifiers.iter().any(|qualifier| *qualifier == first.value)
        }),
        _ => false,
    })
}

fn returning_references_qualifier(items: &[SelectItem], qualifiers: &[String]) -> bool {
    items.iter().any(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
            references_qualifier(expr, qualifiers)
        }
        SelectItem::Wildcard(_) => false,
        SelectItem::QualifiedWildcard(_, _) => true,
    })
}

fn references_qualifier(expr: &SQLExpr, qualifiers: &[String]) -> bool {
    struct Search<'a> {
        qualifiers: &'a [String],
        found: bool,
    }
    impl Visitor for Search<'_> {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<Self::Break> {
            if let SQLExpr::CompoundIdentifier(parts) = expr
                && parts.len() == 2
                && self
                    .qualifiers
                    .iter()
                    .any(|qualifier| parts[0].value.eq_ignore_ascii_case(qualifier))
            {
                self.found = true;
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        }
    }
    let mut search = Search {
        qualifiers,
        found: false,
    };
    let _ = expr.walk(&mut search);
    search.found
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::planner::ViewBaseSource;
    use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
    use datafusion_common::TableReference;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        DmlStatement, LogicalPlanBuilder, TableScan, TableSource, TargetSelectRights,
        WriteOp,
    };
    use std::any::Any;

    struct ReachedThroughView(SchemaRef);

    impl TableSource for ReachedThroughView {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn schema(&self) -> SchemaRef {
            Arc::clone(&self.0)
        }
    }

    #[derive(Debug)]
    struct MarkReached;

    impl ViewBaseSource for MarkReached {
        fn stamp(&self, source: Arc<dyn TableSource>) -> Result<Arc<dyn TableSource>> {
            Ok(Arc::new(ReachedThroughView(source.schema())))
        }
    }

    fn view_target(base_source: Option<Arc<dyn ViewBaseSource>>) -> ViewDmlTarget {
        ViewDmlTarget {
            base_relation: ObjectName(vec![ObjectNamePart::Identifier(Ident::new("t"))]),
            columns: vec![("id".to_string(), Some("id".to_string()))],
            read_expressions: Vec::new(),
            join_rows: None,
            row_restrictions: Vec::new(),
            check_options: Vec::new(),
            view_schema: None,
            view_name: "v".to_string(),
            defaults: Some(Vec::new()),
            base_source,
        }
    }

    /// An UPDATE of `t` that also reads `t` under another name.
    fn update_joining_its_own_table() -> Result<LogicalPlan> {
        let source: Arc<dyn TableSource> =
            Arc::new(LogicalTableSource::new(Arc::new(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
            ]))));
        let LogicalPlan::TableScan(target) =
            LogicalPlanBuilder::scan("t", Arc::clone(&source), None)?.build()?
        else {
            unreachable!("a scan builds a TableScan")
        };
        let target = LogicalPlan::TableScan(TableScan::into_update_delete_target(target));
        let read = LogicalPlanBuilder::scan("t", Arc::clone(&source), None)?
            .alias("other")?
            .build()?;
        let input = LogicalPlanBuilder::from(target).cross_join(read)?.build()?;
        Ok(LogicalPlan::Dml(DmlStatement::new(
            TableReference::bare("t"),
            source,
            WriteOp::Update,
            Arc::new(input),
            TargetSelectRights::Required,
        )))
    }

    /// Whether each scan of `plan` reads the result relation, and whether
    /// its source was stamped.
    fn scans(plan: &LogicalPlan) -> Result<Vec<(bool, bool)>> {
        let mut scans = Vec::new();
        plan.apply(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                scans.push((
                    scan.result_relation,
                    scan.source.as_any().is::<ReachedThroughView>(),
                ));
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(scans)
    }

    #[test]
    fn the_base_source_stamps_the_target_and_its_result_relation_scan() -> Result<()> {
        let plan = stamp_base_source(
            update_joining_its_own_table()?,
            &view_target(Some(Arc::new(MarkReached))),
        )?;
        let LogicalPlan::Dml(dml) = &plan else {
            unreachable!("stamping keeps the DML node")
        };
        assert!(dml.target.as_any().is::<ReachedThroughView>());
        assert_eq!(scans(&plan)?, [(true, true), (false, false)]);
        Ok(())
    }

    #[test]
    fn a_target_without_a_base_source_keeps_the_base_relations_own() -> Result<()> {
        let plan =
            stamp_base_source(update_joining_its_own_table()?, &view_target(None))?;
        let LogicalPlan::Dml(dml) = &plan else {
            unreachable!("stamping keeps the DML node")
        };
        assert!(!dml.target.as_any().is::<ReachedThroughView>());
        assert_eq!(scans(&plan)?, [(true, false), (false, false)]);
        Ok(())
    }
}
