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

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;

use crate::definition_plan::{EmptyGrouping, WindowClause, WindowDefinition};
use crate::dml_carry::expose_projected_row;
use crate::expr::PositionClause;
use crate::expr::grouping_set::is_empty_grouping_element;
use crate::expr::oracle_keep::{has_output_window, rank_keep_inputs};
use crate::outer_aggregates::{
    columns_read_by_subqueries, has_column_as_named, hoist_outer_level_aggregates,
    outer_reads,
};
use crate::planner::{ContextProvider, PlannerContext, SqlToRel, WindowClauseEntry};
use crate::query::{to_order_by_exprs_with_select, without_repeated_sort_keys};
use crate::utils::{
    check_columns_satisfy_exprs, distinctly_named_calls, distinctly_named_keys,
    extract_aliases, grouping_calls_over_keys, key_as_written, rebase_expr_onto,
    resolve_aliases_to_exprs, resolve_columns, rewrite_recursive_unnests_bottom_up,
    under_written_name,
};

use arrow::datatypes::DataType;
use datafusion_common::error::{
    DataFusionErrorBuilder, sqlstate_datafusion_err, sqlstate_datafusion_err_with_hint,
};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::refusal_err;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{Column, RecursionUnnestOption, UnnestOptions, TableReference};
use datafusion_common::{
    DFSchema, DataFusionError, DataFusionSqlStateError, Result, ScalarValue, Span,
    internal_datafusion_err, internal_err, not_impl_err, plan_datafusion_err,
};
use datafusion_expr::expr::{
    self, Alias, WildcardOptions, WildcardRename, WildcardReplace, WindowReference,
};
use datafusion_expr::expr_rewriter::{
    normalize_col, normalize_col_with_schemas_and_ambiguity_check, normalize_sorts,
};
use datafusion_expr::logical_plan::builder::{
    DEDUPLICATED_OUTPUT_NAME_METADATA_KEY, projection_output_name,
};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::utils::{
    DistinctExprs, enumerate_grouping_sets, expr_as_column_expr, find_aggregate_exprs,
    find_window_exprs,
};
use datafusion_expr::{
    Aggregate, Expr, ExprSchemable, Filter, GroupingSet, LogicalPlan, LogicalPlanBuilder,
    LogicalPlanBuilderOptions, SortExpr, UserDefinedLogicalNodeCore,
};

use indexmap::IndexMap;
use sqlparser::ast::{
    AstBox as SQLBox, AttachedToken, Distinct, Expr as SQLExpr, FunctionArg,
    FunctionArgExpr, FunctionArguments, GroupByExpr, GroupBySetQuantifier, Ident, Join,
    JoinConstraint, JoinOperator, NamedWindowExpr, ObjectName, OrderBy, OrderByExpr,
    OrderByKind, OrderByOptions, Query as SQLQuery, SelectFlavor,
    SelectItemQualifiedWildcardKind, SetExpr, TableAlias, TableFactor, Value,
    ValueWithSpan, WildcardAdditionalOptions, WindowSpec, WindowType,
};
use sqlparser::ast::{NamedWindowDefinition, Select, SelectItem, TableWithJoins};

pub(crate) mod connect_by;
mod outer_join_marker;
mod row_counter;

/// A select list prepared for planning: the entries it plans and, for each,
/// the select item it is written as. A row wildcard `(expr).*` plans one
/// entry per field of its value, each written as that item.
pub(crate) struct PreparedSelectList<'items> {
    pub(crate) exprs: Vec<SelectExpr>,
    pub(crate) items: Vec<&'items SelectItem>,
}

/// Result of the `aggregate` function, containing the aggregate plan and
/// rewritten expressions that reference the aggregate output columns.
struct AggregatePlanResult {
    /// The aggregate logical plan
    plan: LogicalPlan,
    /// SELECT expressions rewritten to reference aggregate output columns
    select_exprs: Vec<Expr>,
    /// HAVING expression rewritten to reference aggregate output columns
    having_expr: Option<Expr>,
    /// QUALIFY expression rewritten to reference aggregate output columns
    qualify_expr: Option<Expr>,
    /// ORDER BY expressions rewritten to reference aggregate output columns
    order_by_exprs: Vec<SortExpr>,
    /// DISTINCT ON expressions rewritten to reference aggregate output columns
    distinct_on_exprs: Vec<Expr>,
    /// The WINDOW clause's keys rewritten to reference aggregate output
    /// columns
    window_clause_exprs: Vec<Expr>,
}

/// `GROUP BY DISTINCT ...`: the same grouping set reached through more than one
/// grouping element is grouped once, not once per way of naming it.
fn deduplicate_grouping_sets(group_expr: Vec<Expr>) -> Result<Vec<Expr>> {
    let enumerated = enumerate_grouping_sets(group_expr)?;
    let [Expr::GroupingSet(GroupingSet::GroupingSets(sets))] = enumerated.as_slice()
    else {
        return Ok(enumerated);
    };
    let mut seen = HashSet::new();
    let mut distinct = Vec::with_capacity(sets.len());
    for set in sets {
        // A grouping set that names one expression twice groups exactly as it
        // would naming it once, so the repeat is dropped before the sets
        // themselves are compared.
        let mut set_seen = HashSet::new();
        let collapsed = set
            .iter()
            .filter(|expr| set_seen.insert(expr.to_string()))
            .cloned()
            .collect::<Vec<_>>();
        let key = collapsed
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>();
        if seen.insert(key) {
            distinct.push(collapsed);
        }
    }
    Ok(vec![Expr::GroupingSet(GroupingSet::GroupingSets(distinct))])
}

/// The direct arguments of `aggregate` if it is an ordered-set aggregate
/// called with WITHIN GROUP. Planning puts the WITHIN GROUP sort keys first in
/// its arguments and the direct arguments after them.
fn ordered_set_direct_arguments(aggregate: &Expr) -> &[Expr] {
    match aggregate {
        Expr::AggregateFunction(function)
            if function.func.supports_within_group_clause()
                && function.func.within_group_arguments_are_direct()
                && !function.params.order_by.is_empty() =>
        {
            function
                .params
                .args
                .get(function.params.order_by.len()..)
                .unwrap_or_default()
        }
        _ => &[],
    }
}

/// Collect the columns of the aggregation's input that `expr`, evaluated once
/// per group, reads of the group itself: all but the ones an aggregate reads
/// of the group's rows, the ones a subquery in it correlates on included.
fn columns_read_of_a_group(expr: &Expr, columns: &mut HashSet<Column>) -> Result<()> {
    expr.apply(|expr| {
        match expr {
            Expr::AggregateFunction(_) => {
                for direct in ordered_set_direct_arguments(expr) {
                    columns_read_of_a_group(direct, columns)?;
                }
                return Ok(TreeNodeRecursion::Jump);
            }
            Expr::Column(column) => {
                columns.insert(column.clone());
            }
            expr => {
                if let Some(subquery) = expr.subquery() {
                    columns.extend(outer_reads(subquery)?);
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map(|_| ())
}

/// Refuse a subquery in `exprs`, which are evaluated once for each of the
/// `groups` made of `rows`, that reads a column of the rows the groups do not
/// have.
fn check_subqueries_read_groups<'e>(
    exprs: impl IntoIterator<Item = &'e Expr>,
    rows: &DFSchema,
    groups: &DFSchema,
) -> Result<()> {
    for expr in exprs {
        let read = columns_read_by_subqueries(expr, rows)?;
        if let Some(column) = read
            .iter()
            .find(|column| !has_column_as_named(groups, column))
        {
            let column = match column.written_relation() {
                Some(relation) => format!("{}.{}", relation.table(), column.name),
                None => column.name.clone(),
            };
            return Err(sqlstate_datafusion_err(
                "42803",
                format!("subquery uses ungrouped column \"{column}\" from outer query"),
            ));
        }
    }
    Ok(())
}

/// Refuse in `value`, which the clause `clause` (as PostgreSQL names it)
/// evaluates for each row by itself, a call that reads many rows. An aggregate
/// that a subquery of the expression handed up, its arguments being columns of
/// this query level, is one of the expression's.
pub(crate) fn refuse_calls_over_rows(
    value: &Expr,
    clause: &str,
    planner_context: &mut PlannerContext,
) -> Result<()> {
    let level = planner_context.outer_query_schema_stack().len();
    let value = std::slice::from_ref(value);
    if !planner_context
        .take_outer_level_aggregates(level)
        .is_empty()
        || !find_aggregate_exprs(value).is_empty()
    {
        return Err(sqlstate_datafusion_err(
            "42803",
            format!("aggregate functions are not allowed in {clause}"),
        ));
    }
    if !find_window_exprs(value).is_empty() {
        return Err(sqlstate_datafusion_err(
            "42P20",
            format!("window functions are not allowed in {clause}"),
        ));
    }
    Ok(())
}

/// A grouping error raised for an ordered-set aggregate's direct argument
/// carries PostgreSQL's DETAIL naming the rule it broke.
fn with_direct_argument_detail(error: DataFusionError) -> DataFusionError {
    match error {
        DataFusionError::Diagnostic(diagnostic, inner) => DataFusionError::Diagnostic(
            diagnostic,
            Box::new(with_direct_argument_detail(*inner)),
        ),
        DataFusionError::External(external) => {
            match external.downcast::<DataFusionSqlStateError>() {
                Ok(mut state) => {
                    state.detail = Some(
                        "Direct arguments of an ordered-set aggregate must use only grouped columns."
                            .to_owned(),
                    );
                    DataFusionError::External(state)
                }
                Err(other) => DataFusionError::External(other),
            }
        }
        other => other,
    }
}

/// The GROUP BY items with each plain item equal to an earlier plain item
/// dropped. Grouping by an expression twice groups exactly as grouping by it
/// once, also inside every grouping set the items cross with; PostgreSQL's
/// analysis keeps one group clause for it (`addTargetToGroupList`). Grouping
/// set items are kept, since repeating one repeats its grouping sets.
fn without_repeated_group_items(group_expr: Vec<Expr>) -> Vec<Expr> {
    let mut plain = DistinctExprs::default();
    let mut kept: Vec<Expr> = Vec::with_capacity(group_expr.len());
    for expr in group_expr {
        if matches!(expr, Expr::GroupingSet(_)) || plain.insert(Cow::Borrowed(&expr)) {
            kept.push(expr);
        }
    }
    kept
}

/// The prefix of the name a grouping element carries while it stands for the
/// output column at a select-list position, and of the grouping column that
/// element becomes when the output column groups on its own.
const GROUP_OUTPUT_PREFIX: &str = "__group_output_";

/// `expr`, a grouping element, standing for the output column at `position`.
fn group_output(expr: Expr, position: usize) -> Expr {
    expr.alias(format!("{GROUP_OUTPUT_PREFIX}{position}"))
}

/// The select-list position `expr` stands for, when it is a grouping element
/// made by [`group_output`].
fn group_output_position(expr: &Expr) -> Option<usize> {
    let Expr::Alias(alias) = expr else {
        return None;
    };
    alias.name.strip_prefix(GROUP_OUTPUT_PREFIX)?.parse().ok()
}

/// A grouping element that names an output column by a name in
/// `named_outputs` (the aliases no input column hides, each with its
/// select-list position), as that column's expression standing for it. An
/// element naming one by position already stands for it
/// ([`SqlToRel::plan_group_by_item`]).
fn output_column_element(
    element: Expr,
    named_outputs: &[(String, usize)],
    select_exprs: &[Expr],
    naming: &OutputNaming<'_>,
) -> Result<Expr> {
    if let Expr::Column(Column {
        relation: None,
        name,
        ..
    }) = &element
        && let Some(position) = one_output_column(
            "GROUP BY",
            name,
            named_outputs
                .iter()
                .filter(|(output, _)| output == name)
                .map(|(_, position)| *position),
            select_exprs,
            naming,
        )?
    {
        return Ok(group_output(
            select_exprs[position].clone().unalias(),
            position,
        ));
    }
    Ok(element)
}

/// How a clause finds the output column a bare name names.
struct OutputNaming<'a> {
    provider: &'a dyn ContextProvider,
    /// The columns the select list reads.
    input: &'a DFSchema,
}

impl<'a> OutputNaming<'a> {
    fn new(provider: &'a dyn ContextProvider, input: &'a DFSchema) -> Self {
        Self { provider, input }
    }

    /// Whether two output columns of one name always leave it ambiguous, as
    /// in Oracle, whatever they compute.
    fn names_are_unique(&self) -> bool {
        self.provider.oracle_select_list_positions()
    }

    /// What `expr`, of the select list, computes: without the names it is
    /// planned under and the casts to the type its value has.
    fn computed<'e>(&self, mut expr: &'e Expr) -> &'e Expr {
        loop {
            expr = match expr {
                Expr::Alias(alias) => alias.expr.as_ref(),
                Expr::Cast(cast)
                    if cast.expr.to_field(self.input).is_ok_and(|(_, from)| {
                        self.provider.cast_keeps_type(&from, &cast.field)
                    }) =>
                {
                    cast.expr.as_ref()
                }
                _ => return expr,
            };
        }
    }
}

/// The first of `positions`, those of the output columns `name` names in
/// `clause`. More than one leave the name ambiguous unless they are of one
/// expression, whatever names they are planned under.
fn one_output_column(
    clause: &str,
    name: &str,
    mut positions: impl Iterator<Item = usize>,
    select_exprs: &[Expr],
    naming: &OutputNaming<'_>,
) -> Result<Option<usize>> {
    let Some(first) = positions.next() else {
        return Ok(None);
    };
    let names_are_unique = naming.names_are_unique();
    let computed = |position: usize| naming.computed(&select_exprs[position]);
    if positions.any(|other| names_are_unique || computed(other) != computed(first)) {
        return Err(ambiguous_output_column(clause, name, names_are_unique));
    }
    Ok(Some(first))
}

/// The refusal of `name` in `clause`, where it names several output columns.
pub(crate) fn ambiguous_output_column(
    clause: &str,
    name: &str,
    names_are_unique: bool,
) -> DataFusionError {
    sqlstate_datafusion_err(
        "42702",
        if names_are_unique {
            "ORA-00960: ambiguous column naming in select list".to_owned()
        } else {
            format!("{clause} \"{name}\" is ambiguous")
        },
    )
}

/// `expr`, one GROUP BY item, with every element that names an output
/// column, written alone or inside a grouping set, standing for that column.
fn group_elements_as_output_columns(
    expr: Expr,
    named_outputs: &[(String, usize)],
    select_exprs: &[Expr],
    naming: &OutputNaming<'_>,
) -> Result<Expr> {
    let output_column = |element: Expr| {
        output_column_element(element, named_outputs, select_exprs, naming)
    };
    let elements = |exprs: Vec<Expr>| -> Result<Vec<Expr>> {
        exprs.into_iter().map(&output_column).collect()
    };
    Ok(match expr {
        Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
            Expr::GroupingSet(GroupingSet::Rollup(elements(exprs)?))
        }
        Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
            Expr::GroupingSet(GroupingSet::Cube(elements(exprs)?))
        }
        Expr::GroupingSet(GroupingSet::GroupingSets(sets)) => {
            Expr::GroupingSet(GroupingSet::GroupingSets(
                sets.into_iter()
                    .map(&elements)
                    .collect::<Result<Vec<_>>>()?,
            ))
        }
        other => output_column(other)?,
    })
}

/// One element of the GROUP BY as [`distinct_output_group_columns`] has
/// decided it.
struct GroupElement {
    /// The grouped expression.
    expr: Expr,
    /// The select-list position the element stands for.
    position: Option<usize>,
    /// Whether the element is written inside a grouping set.
    in_grouping_set: bool,
    /// The expression the element groups by.
    kept: Expr,
}

/// PostgreSQL groups by select-list entries, not by expressions: an element
/// stands for the output column it names, by position or by name, or,
/// written as an expression, for the first output column computing it. Two
/// output columns computing one expression are therefore separate grouping
/// columns, and a grouping set that leaves one of them out reads it as NULL
/// while the other keeps its value. Outside grouping sets the two always
/// agree and group as one.
///
/// The first element grouping an expression groups by the expression itself.
/// A later element standing for another output column becomes a grouping
/// column of its own, named by [`group_output`], when either of the two is
/// written inside a grouping set. Returns the grouping expressions and the
/// select-list positions that read such a column of their own.
fn distinct_output_group_columns(
    group_expr: Vec<Expr>,
    select_exprs: &[Expr],
) -> (Vec<Expr>, Vec<usize>) {
    fn element(
        written: Expr,
        in_grouping_set: bool,
        select_exprs: &[Expr],
        seen: &mut Vec<GroupElement>,
    ) -> Expr {
        let (expr, position) = match group_output_position(&written) {
            Some(position) => (written.unalias(), Some(position)),
            None => {
                let position = select_exprs.iter().position(|item| match item {
                    Expr::Alias(alias) => alias.expr.as_ref() == &written,
                    item => item == &written,
                });
                (written, position)
            }
        };
        let kept = if let Some(same) = seen
            .iter()
            .find(|other| other.expr == expr && other.position == position)
        {
            same.kept.clone()
        } else if let Some(position) = position
            && seen.iter().any(|other| {
                other.expr == expr && (in_grouping_set || other.in_grouping_set)
            })
        {
            group_output(expr.clone(), position)
        } else {
            expr.clone()
        };
        seen.push(GroupElement {
            expr,
            position,
            in_grouping_set,
            kept: kept.clone(),
        });
        kept
    }

    let mut seen = Vec::new();
    let elements = |exprs: Vec<Expr>, seen: &mut Vec<GroupElement>| -> Vec<Expr> {
        exprs
            .into_iter()
            .map(|expr| element(expr, true, select_exprs, seen))
            .collect()
    };
    let grouped: Vec<Expr> = group_expr
        .into_iter()
        .map(|expr| match expr {
            Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                Expr::GroupingSet(GroupingSet::Rollup(elements(exprs, &mut seen)))
            }
            Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
                Expr::GroupingSet(GroupingSet::Cube(elements(exprs, &mut seen)))
            }
            Expr::GroupingSet(GroupingSet::GroupingSets(sets)) => {
                Expr::GroupingSet(GroupingSet::GroupingSets(
                    sets.into_iter()
                        .map(|set| elements(set, &mut seen))
                        .collect(),
                ))
            }
            expr => element(expr, false, select_exprs, &mut seen),
        })
        .collect();
    let mut own_columns: Vec<usize> = Vec::new();
    for position in seen
        .iter()
        .filter_map(|element| group_output_position(&element.kept))
    {
        if !own_columns.contains(&position) {
            own_columns.push(position);
        }
    }
    (grouped, own_columns)
}

impl SqlToRel<'_> {
    fn relation_name_from_wildcard_expr(expr: &SQLExpr) -> Option<ObjectName> {
        match expr {
            SQLExpr::Nested(inner, _) => Self::relation_name_from_wildcard_expr(inner),
            SQLExpr::Identifier(ident) => Some(ObjectName::from(vec![ident.clone()])),
            SQLExpr::CompoundIdentifier(idents) => Some(ObjectName::from(idents.clone())),
            _ => None,
        }
    }

    fn wildcard_expr_names_relation(&self, expr: &SQLExpr, plan: &LogicalPlan) -> bool {
        Self::relation_name_from_wildcard_expr(expr)
            .and_then(|name| self.object_name_to_table_reference(name).ok())
            .is_some_and(|qualifier| {
                !plan
                    .schema()
                    .fields_indices_with_qualified(&qualifier)
                    .is_empty()
            })
    }

    /// Generate a logic plan from an SQL select
    pub(super) fn select_to_plan(
        &self,
        mut select: Select,
        query_order_by: Option<&OrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        Self::rewrite_projection_tvf_star(&mut select);
        self.select_to_plan_ref_prepared(&select, query_order_by, planner_context)
    }

    pub(super) fn select_to_plan_ref(
        &self,
        select: &Select,
        query_order_by: Option<&OrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if Self::is_projection_tvf_star(select) {
            return self.select_to_plan(select.clone(), query_order_by, planner_context);
        }
        self.select_to_plan_ref_prepared(select, query_order_by, planner_context)
    }

    /// Plan one query level with its WINDOW clause in scope: a window call
    /// of the level names the windows it defines, and a query nested in the
    /// level names only its own.
    fn select_to_plan_ref_prepared(
        &self,
        select: &Select,
        query_order_by: Option<&OrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let windows = self.window_clause(&select.named_window)?;
        let enclosing = planner_context.set_window_clause(windows.into());
        let enclosing_relations = planner_context.enter_select_scope();
        // A `(+)` of an enclosing WHERE conjunct marks nothing at this level:
        // this level's own WHERE clause collects its marks.
        let enclosing_marks = planner_context.replace_outer_join_marks(None);
        // The hierarchical operators of a query level bind to its own
        // CONNECT BY, never to an enclosing level's.
        let enclosing_hierarchy = planner_context.hierarchy.take();
        // The FROM and WHERE clauses read rows that are settled.
        let keeps_row_sublinks = planner_context.set_keeps_row_sublinks(false);
        let plan = self.select_level_to_plan(select, query_order_by, planner_context);
        planner_context.set_keeps_row_sublinks(keeps_row_sublinks);
        planner_context.hierarchy = enclosing_hierarchy;
        planner_context.replace_outer_join_marks(enclosing_marks);
        planner_context.leave_select_scope(enclosing_relations);
        planner_context.set_window_clause(enclosing);
        plan
    }

    /// Whether a variable of the PL unit being planned answers the bare name
    /// `name`.
    fn names_pl_variable(&self, name: &str) -> Result<bool> {
        Ok(self
            .context_provider
            .pl_variable(std::slice::from_ref(&Ident::new(name)))?
            .is_some())
    }

    fn select_level_to_plan(
        &self,
        select: &Select,
        query_order_by: Option<&OrderBy>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let resolve_unknowns = planner_context.take_resolve_unknowns();
        // Check for unsupported syntax first
        if select.top.is_some() {
            return not_impl_err!("TOP");
        }
        // A relation read as a whole row under an outer join that can
        // null-extend it is planned with its row-presence column.
        planner_context.read_null_extended_whole_rows(
            self.null_extended_whole_row_relations(select, query_order_by),
        );

        // Process the `from` and `where` clauses. Oracle's `(+)` in the
        // WHERE clause states outer joins among the FROM items. Oracle's
        // ROWNUM numbers the rows as they pass the WHERE clause, and every
        // later clause reads the number. A hierarchical block connects its
        // rows before the WHERE clause filters them, ordering siblings by its
        // ORDER SIBLINGS BY, which orders nothing else. A PL variable named
        // ROWNUM hides the pseudocolumn.
        let counter = match self.query_block_counter(select, query_order_by) {
            Some(counter) if self.names_pl_variable(counter.name())? => None,
            counter => counter,
        };
        let siblings = match query_order_by.map(|order_by| &order_by.kind) {
            Some(OrderByKind::Siblings(keys)) => Some(keys.as_slice()),
            _ => None,
        };
        let query_order_by = query_order_by.filter(|_| siblings.is_none());
        let (base_plan, empty_from) =
            match (&select.connect_by, select.selection.as_deref()) {
                (Some(connect_by), _) => {
                    let plan = self.plan_hierarchy(
                        select,
                        connect_by,
                        siblings,
                        query_order_by,
                        counter.as_ref(),
                        planner_context,
                    )?;
                    (plan, false)
                }
                (None, _) if siblings.is_some() => {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "ORA-30929: ORDER SIBLINGS BY clause not allowed here",
                    ));
                }
                (None, Some(selection))
                    if !select.from.is_empty()
                        && outer_join_marker::writes_outer_join_marker(selection) =>
                {
                    let plan = self.plan_marked_outer_joins(
                        &select.from,
                        selection,
                        counter.as_ref(),
                        planner_context,
                    )?;
                    (plan, false)
                }
                (None, selection) => {
                    let plan =
                        self.plan_from_tables_ref(&select.from, planner_context)?;
                    let empty_from = matches!(plan, LogicalPlan::EmptyRelation(_));
                    let plan = match &counter {
                        Some(counter) if Self::numbers_rows_of(counter, &plan) => {
                            let mut written = Vec::new();
                            if let Some(selection) = selection {
                                outer_join_marker::conjuncts(selection, &mut written);
                            }
                            self.plan_counted_rows(
                                plan,
                                &written,
                                counter,
                                planner_context,
                            )?
                        }
                        _ => self.plan_selection_ref(selection, plan, planner_context)?,
                    };
                    (plan, empty_from)
                }
            };

        let projection = select.projection.as_slice();
        // The rows every later clause reads are settled when the level's
        // aggregation and windows are planned.
        planner_context.set_keeps_row_sublinks(true);

        // Process the SELECT expressions
        let prepared = self.prepare_select_exprs_ref(
            &base_plan,
            projection,
            empty_from,
            planner_context,
        )?;
        let select_exprs =
            self.hierarchy_select_list(planner_context, &prepared.items, prepared.exprs);
        let select_exprs =
            row_counter::counter_out_of_wildcards(&base_plan, select_exprs);
        let select_exprs = select_exprs
            .into_iter()
            .map(|select_expr| match select_expr {
                SelectExpr::Expression(expr) => hoist_outer_level_aggregates(
                    expr,
                    base_plan.schema().as_ref(),
                    planner_context,
                )
                .map(SelectExpr::Expression),
                other => Ok(other),
            })
            .collect::<Result<Vec<_>>>()?;

        // Having and group by clause may reference aliases defined in select projection
        let projected_plan = self.project(base_plan.clone(), select_exprs)?;
        let select_exprs = projected_plan.expressions();
        let output_names =
            self.select_output_names(projection, &select_exprs, projected_plan.schema());

        let order_by = self.output_column_positions(
            to_order_by_exprs_with_select(query_order_by, Some(&select_exprs))?,
            "ORDER BY",
            base_plan.schema(),
            &output_names,
            &select_exprs,
        )?;
        let order_by_positions = self.select_list_positions(
            &order_by,
            PositionClause::OrderBy,
            select_exprs.len(),
        )?;

        // Place the fields of the base plan at the front so that when there are references
        // with the same name, the fields of the base plan will be searched first.
        // See https://github.com/apache/datafusion/issues/9162
        let mut combined_schema = base_plan.schema().as_ref().clone();
        combined_schema.merge(projected_plan.schema());

        // A bare output name is already a position; every other item is an
        // expression over the FROM clause.
        let order_by_rex = self.order_by_to_sort_expr(
            order_by,
            projected_plan.schema().as_ref(),
            planner_context,
            true,
            Some(base_plan.schema().as_ref()),
        )?;
        let order_by_rex = normalize_sorts(order_by_rex, &projected_plan)?;

        // DISTINCT ON expressions resolve the way ORDER BY items do: an output
        // column name, then an output position, then an input expression.
        let (distinct_on_rex, distinct_on_positions): (Vec<Expr>, Vec<Option<usize>>) =
            match &select.distinct {
                Some(Distinct::On(on)) => {
                    let as_order_by = on
                        .iter()
                        .map(|expr| OrderByExpr {
                            expr: expr.clone(),
                            options: OrderByOptions {
                                asc: None,
                                nulls_first: None,
                            },
                            with_fill: None,
                            using: None,
                        })
                        .collect::<Vec<_>>();
                    let as_order_by = self.output_column_positions(
                        Cow::Owned(as_order_by),
                        "DISTINCT ON",
                        base_plan.schema(),
                        &output_names,
                        &select_exprs,
                    )?;
                    let positions = self.select_list_positions(
                        &as_order_by,
                        PositionClause::DistinctOn,
                        select_exprs.len(),
                    )?;
                    let sorts = self.order_by_to_sort_expr(
                        as_order_by,
                        projected_plan.schema().as_ref(),
                        planner_context,
                        true,
                        Some(base_plan.schema().as_ref()),
                    )?;
                    let exprs = normalize_sorts(sorts, &projected_plan)?
                        .into_iter()
                        .map(|sort| sort.expr)
                        .collect();
                    (exprs, positions)
                }
                _ => (vec![], vec![]),
            };

        // This alias map is resolved and looked up in both having exprs and group by exprs
        let alias_map = extract_aliases(&select_exprs);

        // Optionally the HAVING expression. A dialect whose HAVING reads the
        // select list's output names (Oracle, where a name an output column
        // and a PL variable share is the column)
        // plans it over the FROM clause's and the output's columns;
        // PostgreSQL reads the FROM clause's columns only, so such a name is
        // the variable.
        let having_reads_output = self.context_provider.having_reads_output_names();
        let having_schema = if having_reads_output {
            &combined_schema
        } else {
            base_plan.schema().as_ref()
        };
        let having_expr_opt = select
            .having
            .as_deref()
            .map::<Result<Expr>, _>(|having_expr| {
                // Oracle reads a `(+)` in HAVING as the column it marks: the
                // joins are stated by the WHERE clause alone.
                let enclosing_marks =
                    planner_context.replace_outer_join_marks(Some(Vec::new()));
                let having_expr = self.sql_expr_to_logical_expr(
                    having_expr,
                    having_schema,
                    planner_context,
                );
                planner_context.replace_outer_join_marks(enclosing_marks);
                let having_expr = having_expr?;
                let having_expr =
                    self.plan_condition_expr(having_expr, "HAVING", having_schema)?;
                let having_expr = hoist_outer_level_aggregates(
                    having_expr,
                    base_plan.schema().as_ref(),
                    planner_context,
                )?;
                if has_output_window(&having_expr)? {
                    return Err(sqlstate_datafusion_err(
                        "42P20",
                        "window functions are not allowed in HAVING",
                    ));
                }
                // This step "dereferences" any aliases in the HAVING clause.
                //
                // This is how we support queries with HAVING expressions that
                // refer to aliased columns.
                //
                // For example:
                //
                //   SELECT c1, MAX(c2) AS m FROM t GROUP BY c1 HAVING m > 10;
                //
                // are rewritten as, respectively:
                //
                //   SELECT c1, MAX(c2) AS m FROM t GROUP BY c1 HAVING MAX(c2) > 10;
                //
                let having_expr = if having_reads_output {
                    resolve_aliases_to_exprs(having_expr, &alias_map)?
                } else {
                    having_expr
                };
                normalize_col(having_expr, &projected_plan)
            })
            .transpose()?;

        // All of the group by expressions, and the set quantifier that decides
        // whether repeated grouping sets survive.
        let (group_by_sql_exprs, set_quantifier) = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => (Some(exprs.as_slice()), None),
            GroupByExpr::Quantified {
                quantifier,
                expressions,
                ..
            } => (Some(expressions.as_slice()), Some(*quantifier)),
            _ => (None, None),
        };
        // `GROUP BY ()` alone makes the whole input one group, which exists
        // even when the input is empty.
        let groups_whole_input = group_by_sql_exprs.is_some_and(|exprs| {
            !exprs.is_empty() && exprs.iter().all(is_empty_grouping_element)
        });
        // The select-list positions that read a grouping column of their own.
        let mut group_output_positions: Vec<usize> = Vec::new();
        let group_by_exprs = if let Some(exprs) = group_by_sql_exprs {
            // Each select item standing for its own output column, for the
            // GROUP BY elements that name one by position.
            let grouping_outputs: Arc<[Expr]> = select_exprs
                .iter()
                .enumerate()
                .map(|(position, expr)| group_output(expr.clone().unalias(), position))
                .collect();
            let planned = exprs
                .iter()
                // `()` names no column, so it adds nothing to the fixed part of
                // every grouping set.
                .filter(|expr| !is_empty_grouping_element(expr))
                .map(|e| {
                    let group_by_expr = match self.group_by_output_column(
                        e,
                        base_plan.schema(),
                        &output_names,
                        &select_exprs,
                    )? {
                        // The item stands for the output column it names
                        // until the whole GROUP BY is known.
                        Some(position) => group_output(
                            select_exprs[position].clone().unalias(),
                            position,
                        ),
                        None => self.plan_group_by_item(
                            e,
                            &combined_schema,
                            planner_context,
                            &grouping_outputs,
                        )?,
                    };

                    // Aliases from the projection can conflict with same-named expressions in the input
                    let mut alias_map = alias_map.clone();
                    for f in base_plan.schema().fields() {
                        alias_map.remove(f.name());
                    }
                    let named_outputs: Vec<(String, usize)> = select_exprs
                        .iter()
                        .zip(&output_names)
                        .enumerate()
                        .filter_map(|(position, (item, name))| match (item, name) {
                            (Expr::Alias(_), Some(name))
                                if alias_map.contains_key(name) =>
                            {
                                Some((name.clone(), position))
                            }
                            _ => None,
                        })
                        .collect();
                    let group_by_expr = group_elements_as_output_columns(
                        group_by_expr,
                        &named_outputs,
                        &select_exprs,
                        &OutputNaming::new(self.context_provider, base_plan.schema()),
                    )?;
                    let group_by_expr =
                        resolve_aliases_to_exprs(group_by_expr, &alias_map)?;
                    let group_by_expr = normalize_col(group_by_expr, &projected_plan)?;
                    if !find_aggregate_exprs([&group_by_expr]).is_empty() {
                        return Err(sqlstate_datafusion_err(
                            "42803",
                            "aggregate functions are not allowed in GROUP BY",
                        ));
                    }
                    if group_by_expr
                        .exists(|expr| Ok(matches!(expr, Expr::WindowFunction(_))))?
                    {
                        return Err(sqlstate_datafusion_err(
                            "42P20",
                            "window functions are not allowed in GROUP BY",
                        ));
                    }
                    self.validate_schema_satisfies_exprs(
                        base_plan.schema(),
                        std::slice::from_ref(&group_by_expr),
                    )?;
                    Ok(group_by_expr)
                })
                .collect::<Result<Vec<Expr>>>()?;
            let (planned, own_columns) =
                distinct_output_group_columns(planned, &select_exprs);
            group_output_positions = own_columns;
            let planned = without_repeated_group_items(planned);
            if matches!(set_quantifier, Some(GroupBySetQuantifier::Distinct)) {
                deduplicate_grouping_sets(planned)?
            } else {
                planned
            }
        } else {
            // 'group by all' groups wrt. all select expressions except 'AggregateFunction's.
            // Filter and collect non-aggregate select expressions
            select_exprs
                .iter()
                .filter(|select_expr| match select_expr {
                    Expr::AggregateFunction(_) => false,
                    Expr::Alias(Alias { expr, .. }) => {
                        !matches!(**expr, Expr::AggregateFunction(_))
                    }
                    _ => true,
                })
                .cloned()
                .collect()
        };

        // Optionally the QUALIFY expression.
        let qualify_expr_opt = select
            .qualify
            .as_deref()
            .map::<Result<Expr>, _>(|qualify_expr| {
                let qualify_expr = self.sql_expr_to_logical_expr(
                    qualify_expr,
                    &combined_schema,
                    planner_context,
                )?;
                // This step "dereferences" any aliases in the QUALIFY clause.
                //
                // This is how we support queries with QUALIFY expressions that
                // refer to aliased columns.
                //
                // For example:
                //
                //   select row_number() over (PARTITION BY id) as rk from users qualify rk > 1;
                //
                // are rewritten as, respectively:
                //
                //   select row_number() over (PARTITION BY id) as rk from users qualify row_number() over (PARTITION BY id) > 1;
                //
                let qualify_expr = resolve_aliases_to_exprs(qualify_expr, &alias_map)?;
                normalize_col(qualify_expr, &projected_plan)
            })
            .transpose()?;

        // The WINDOW clause's windows read the rows the level's window calls
        // read, so their keys are bound, grouped and checked as the calls'
        // are, whether or not a call runs over them.
        let window_clause = if planner_context.window_clause().is_empty() {
            None
        } else {
            let entries = planner_context.window_clause().to_vec();
            let windows =
                self.window_definitions(&entries, &base_plan, planner_context)?;
            Some(WindowClause::new(base_plan.clone(), windows))
        };
        let window_clause_exprs = window_clause
            .as_ref()
            .map(UserDefinedLogicalNodeCore::expressions)
            .unwrap_or_default();

        // The outer expressions we will search through for aggregates.
        // First, find aggregates in SELECT, HAVING, and QUALIFY
        let select_having_qualify_aggrs = find_aggregate_exprs(
            select_exprs
                .iter()
                .chain(having_expr_opt.iter())
                .chain(qualify_expr_opt.iter()),
        );

        // Find aggregates in ORDER BY
        let order_by_aggrs = find_aggregate_exprs(order_by_rex.iter().map(|s| &s.expr));
        // An aggregate written only in DISTINCT ON still makes the query grouped
        let distinct_on_aggrs = find_aggregate_exprs(distinct_on_rex.iter());
        // So does one written only in the WINDOW clause.
        let window_clause_aggrs = find_aggregate_exprs(window_clause_exprs.iter());

        // Combine: all aggregates from SELECT/HAVING/QUALIFY, plus ORDER BY,
        // DISTINCT ON and WINDOW clause aggregates that aren't already in
        // SELECT/HAVING/QUALIFY
        let mut aggr_exprs = select_having_qualify_aggrs;
        for order_by_aggr in order_by_aggrs
            .into_iter()
            .chain(distinct_on_aggrs)
            .chain(window_clause_aggrs)
        {
            if !aggr_exprs.iter().any(|e| e == &order_by_aggr) {
                aggr_exprs.push(order_by_aggr);
            }
        }
        // Aggregates a subquery of this query handed up: their arguments are
        // this query's columns, so this query's aggregation evaluates them
        // and the subquery reads the result as an outer reference.
        let level = planner_context.outer_query_schema_stack().len();
        for hoisted in planner_context.take_outer_level_aggregates(level) {
            let hoisted = normalize_col(hoisted, &projected_plan)?;
            if !aggr_exprs.contains(&hoisted) {
                aggr_exprs.push(hoisted);
            }
        }

        // Process group by, aggregation or having
        let AggregatePlanResult {
            plan,
            select_exprs: mut select_exprs_post_aggr,
            having_expr: having_expr_post_aggr,
            qualify_expr: qualify_expr_post_aggr,
            order_by_exprs: mut order_by_rex,
            distinct_on_exprs: mut distinct_on_rex,
            window_clause_exprs: window_clause_post_aggr,
        } = if !group_by_exprs.is_empty() || !aggr_exprs.is_empty() {
            self.aggregate(
                &base_plan,
                &select_exprs,
                having_expr_opt.as_ref(),
                qualify_expr_opt.as_ref(),
                &order_by_rex,
                &distinct_on_rex,
                &window_clause_exprs,
                &group_by_exprs,
                &aggr_exprs,
            )?
        } else if having_expr_opt.is_some() || groups_whole_input {
            // A HAVING clause or `GROUP BY ()` with no grouping column and no
            // aggregate still makes the whole input one group, which HAVING
            // keeps or drops. That group exists even over an empty input, so
            // the aggregate carries one call to anchor it; the projection over
            // the aggregate does not select it.
            let count_udf = self
                .context_provider
                .get_aggregate_meta("count")
                .ok_or_else(|| {
                    plan_datafusion_err!(
                        "HAVING without GROUP BY needs the count aggregate to form its group"
                    )
                })?;
            let group_anchor = Expr::AggregateFunction(expr::AggregateFunction::new_udf(
                count_udf,
                vec![Expr::Literal(ScalarValue::Int64(Some(1)), None)],
                false,
                None,
                vec![],
                None,
            ));
            self.aggregate(
                &base_plan,
                &select_exprs,
                having_expr_opt.as_ref(),
                qualify_expr_opt.as_ref(),
                &order_by_rex,
                &distinct_on_rex,
                &window_clause_exprs,
                &group_by_exprs,
                &[group_anchor],
            )?
        } else {
            AggregatePlanResult {
                plan: base_plan.clone(),
                select_exprs: select_exprs.clone(),
                having_expr: having_expr_opt,
                qualify_expr: qualify_expr_opt,
                order_by_exprs: order_by_rex,
                distinct_on_exprs: distinct_on_rex,
                window_clause_exprs,
            }
        };

        // A select item whose output column groups on its own reads that
        // grouping column, under the name the item already has.
        for position in group_output_positions {
            let column = Expr::Column(Column::from_name(format!(
                "{GROUP_OUTPUT_PREFIX}{position}"
            )));
            select_exprs_post_aggr[position] = match &select_exprs[position] {
                Expr::Alias(alias) => Expr::Alias(Alias {
                    expr: Box::new(column),
                    ..alias.clone()
                }),
                item => {
                    let (relation, name) = item.qualified_name();
                    column.alias_qualified(relation, name)
                }
            };
        }
        // A sort key that names an output column reads the column at its
        // position. Its name can be that of a grouping column too, one that
        // another item of the same name is, and output columns computing one
        // expression are told apart only by position.
        for (sort, position) in order_by_rex.iter_mut().zip(&order_by_positions) {
            if let Some(position) = position {
                sort.expr = output_or_computed(&select_exprs_post_aggr, *position);
            }
        }

        let plan = if let Some(having_expr_post_aggr) = having_expr_post_aggr {
            LogicalPlanBuilder::from(plan)
                .having(having_expr_post_aggr)?
                .build()?
        } else {
            plan
        };

        // A plan made to be printed keeps the WINDOW clause over the rows its
        // windows read.
        let plan = if groups_whole_input
            && self.context_provider.plans_definitions_as_written()
        {
            EmptyGrouping::new(plan).into_plan()
        } else {
            plan
        };
        let plan = match window_clause {
            Some(window_clause)
                if self.context_provider.plans_definitions_as_written() =>
            {
                window_clause
                    .with_exprs_and_inputs(window_clause_post_aggr, vec![plan])?
                    .into_plan()
            }
            _ => plan,
        };

        // The outer expressions we will search through for window functions.
        // Window functions may be sourced from the SELECT list or from the QUALIFY expression,
        // and under DISTINCT ON from its expressions and from the ORDER BY that
        // picks the kept row, both of which read the windowed rows.
        let distinct_on_windows_haystack: Vec<&Expr> = if distinct_on_rex.is_empty() {
            vec![]
        } else {
            distinct_on_rex
                .iter()
                .chain(order_by_rex.iter().map(|sort| &sort.expr))
                .collect()
        };
        let windows_expr_haystack = select_exprs_post_aggr
            .iter()
            .chain(qualify_expr_post_aggr.iter())
            .chain(distinct_on_windows_haystack);
        // All of the window expressions (deduplicated and rewritten to reference aggregates as
        // columns from input).
        let window_func_exprs = find_window_exprs(windows_expr_haystack);
        let window_outputs = distinctly_named_calls(&window_func_exprs);

        // Process window functions after aggregation as they can reference
        // aggregate functions in their body
        let plan = if window_func_exprs.is_empty() {
            plan
        } else {
            let plan = LogicalPlanBuilder::window_plan(plan, window_outputs.clone())?;

            // Re-write the projection
            select_exprs_post_aggr = select_exprs_post_aggr
                .iter()
                .map(|expr| {
                    rebase_expr_onto(expr, &window_func_exprs, &window_outputs, &plan)
                })
                .collect::<Result<Vec<Expr>>>()?;

            // DISTINCT ON and its ORDER BY read the window columns too
            if !distinct_on_rex.is_empty() {
                distinct_on_rex = distinct_on_rex
                    .iter()
                    .map(|expr| {
                        rebase_expr_onto(expr, &window_func_exprs, &window_outputs, &plan)
                    })
                    .collect::<Result<Vec<Expr>>>()?;
                order_by_rex = order_by_rex
                    .iter()
                    .map(|sort| {
                        rebase_expr_onto(
                            &sort.expr,
                            &window_func_exprs,
                            &window_outputs,
                            &plan,
                        )
                        .map(|expr| sort.with_expr(expr))
                    })
                    .collect::<Result<Vec<SortExpr>>>()?;
            }

            plan
        };

        // Process QUALIFY clause after window functions
        // QUALIFY filters the results of window functions, similar to how HAVING filters aggregates
        let plan = if let Some(qualify_expr) = qualify_expr_post_aggr {
            // Validate that QUALIFY is used with window functions
            if window_func_exprs.is_empty() {
                return refusal_err!(
                    "42601",
                    "QUALIFY clause requires window functions in the SELECT list or QUALIFY clause"
                );
            }

            // now attempt to resolve columns and replace with fully-qualified columns
            let resolved = |exprs: &[Expr]| {
                exprs
                    .iter()
                    .map(|expr| resolve_columns(expr, &plan))
                    .collect::<Result<Vec<Expr>>>()
            };
            let windows_projection_exprs = resolved(&window_func_exprs)?;

            // Rewrite the qualify expression to reference columns from the window plan
            let qualify_expr_post_window = rebase_expr_onto(
                &qualify_expr,
                &windows_projection_exprs,
                &resolved(&window_outputs)?,
                &plan,
            )?;

            // Validate that the qualify expression can be resolved from the window plan schema
            self.validate_schema_satisfies_exprs(
                plan.schema(),
                std::slice::from_ref(&qualify_expr_post_window),
            )?;

            LogicalPlanBuilder::from(plan)
                .filter(qualify_expr_post_window)?
                .build()?
        } else {
            plan
        };

        let mut select_exprs_post_aggr =
            self.target_list(select_exprs_post_aggr, plan.schema(), resolve_unknowns)?;
        let rows = Arc::clone(plan.schema());
        let visible_width = select_exprs_post_aggr.len();
        // An ORDER BY expression containing an SRF is a target-list item,
        // even when not requested as output. Expand all such items together
        // so their rows zip with the visible SRFs, then sort before hiding them.
        // DISTINCT ON carries its keys through its own expansion below.
        if !matches!(select.distinct, Some(Distinct::On(_))) {
            for sort in &order_by_rex {
                if !has_unnest_expr_recursively(&sort.expr) {
                    continue;
                }
                let key = sort.expr.clone().unalias();
                if select_exprs_post_aggr.iter().any(|item| match item {
                    Expr::Alias(alias) => *alias.expr == key,
                    item => *item == key,
                }) {
                    continue;
                }
                if select.distinct.is_some() {
                    return refusal_err!(
                        "42P10",
                        "for SELECT DISTINCT, ORDER BY expressions must appear in select list"
                    );
                }
                let mut name = format!("__order_by_srf_{}", select_exprs_post_aggr.len());
                while rows.has_column_with_unqualified_name(&name)
                    || select_exprs_post_aggr
                        .iter()
                        .any(|item| item.qualified_name().1 == name)
                {
                    name.push('_');
                }
                select_exprs_post_aggr.push(key.alias(name));
            }
        }
        let hidden_sort_items = select_exprs_post_aggr.len() > visible_width;

        let (plan, order_by_rex) = match &select.distinct {
            Some(Distinct::On(_)) => {
                // DISTINCT ON keeps one row per group of its expressions after
                // grouping, HAVING and windows, and projects the select list
                // itself. Its expressions and the ORDER BY that picks the kept
                // row read the rows it filters, so an item naming an output
                // column, by position or by name, reads that column's
                // expression; every other item is already over those rows.
                // An item written as a select expression was bound to that
                // output column by its name; below the projection it reads
                // the select expression the name stands for.
                let output_reference = |expr: Expr| -> Result<Expr> {
                    expr.transform(|expr| match &expr {
                        Expr::Column(column) if column.relation.is_none() => {
                            match select_exprs_post_aggr.iter().find(|item| {
                                item.name_for_alias()
                                    .is_ok_and(|name| name == column.name)
                            }) {
                                Some(item) => Ok(Transformed::yes(
                                    without_naming_aliases(item.clone()),
                                )),
                                None => Ok(Transformed::no(expr)),
                            }
                        }
                        _ => Ok(Transformed::no(expr)),
                    })
                    .data()
                };
                let output_expr = |position: Option<usize>, expr: Expr| match position {
                    None => output_reference(expr),
                    Some(index) => select_exprs_post_aggr
                        .get(index)
                        .map(|select_expr| without_naming_aliases(select_expr.clone()))
                        .ok_or_else(|| {
                            internal_datafusion_err!(
                                "output position {index} has no select expression"
                            )
                        }),
                };
                let on_expr = distinct_on_positions
                    .into_iter()
                    .zip(distinct_on_rex)
                    .map(|(position, expr)| output_expr(position, expr))
                    .collect::<Result<Vec<_>>>()?;
                let order_by_rex = order_by_positions
                    .into_iter()
                    .zip(&order_by_rex)
                    .map(|(position, sort)| {
                        output_expr(position, sort.expr.clone())
                            .map(|expr| sort.with_expr(expr))
                    })
                    .collect::<Result<Vec<SortExpr>>>()?;
                // Two keys written differently can read the same expression
                // once output references are resolved.
                let order_by_rex = without_repeated_sort_keys(order_by_rex);
                if select_exprs_post_aggr
                    .iter()
                    .chain(&on_expr)
                    .chain(order_by_rex.iter().map(|sort| &sort.expr))
                    .any(has_unnest_expr_recursively)
                {
                    self.distinct_on_with_set_returning_functions(
                        plan,
                        &select_exprs_post_aggr,
                        on_expr,
                        &order_by_rex,
                    )?
                } else {
                    let mut plan = LogicalPlanBuilder::from(plan)
                        .distinct_on(on_expr, select_exprs_post_aggr, None)?
                        .build()?;
                    if let LogicalPlan::Distinct(datafusion_expr::Distinct::On(on)) =
                        &mut plan
                    {
                        expose_projected_row(&mut on.schema, visible_width)?;
                    }
                    (plan, order_by_rex)
                }
            }
            distinct => {
                // Keep the typed select-list expressions until ORDER BY is bound to
                // the post-UNNEST output. `try_process_unnest` replaces an Expr::Unnest
                // with a relational Unnest plus output columns; a sort planned before
                // that expansion must read the resulting column, not attempt to run
                // the set-returning expression again inside a scalar sort key.
                let unnest_output_exprs = select_exprs_post_aggr.clone();

                // Try processing unnest expression or do the final projection
                let plan = self.try_process_unnest(plan, select_exprs_post_aggr)?;

                let plan = match distinct {
                    Some(Distinct::Distinct) => {
                        LogicalPlanBuilder::from(plan).distinct()?.build()?
                    }
                    _ => plan,
                };

                let order_by_rex = bind_unnest_order_by_to_output(
                    &plan,
                    &unnest_output_exprs,
                    order_by_rex,
                )?;
                let order_by_rex = keys_as_output_columns(
                    &plan,
                    &unnest_output_exprs,
                    order_by_rex,
                    distinct.is_some(),
                )?;
                (plan, order_by_rex)
            }
        };

        let plan = self.order_by(plan, order_by_rex, Some(&rows))?;
        let plan = if hidden_sort_items {
            let output = (0..visible_width)
                .map(|index| unnest_output_column(&plan, index))
                .collect::<Vec<_>>();
            LogicalPlanBuilder::from(plan).project(output)?.build()?
        } else {
            plan
        };
        if planner_context.kept_row_sublink() {
            self.plan_row_sublinks(plan)
        } else {
            Ok(plan)
        }
    }

    /// Plan DISTINCT ON when the select list, a DISTINCT ON expression or an
    /// ORDER BY item holds a set-returning function, in PostgreSQL's order of
    /// evaluation. `on_expr` and `order_by` are expressions over `plan`, the
    /// rows DISTINCT ON reads.
    ///
    /// Set-returning functions expand below DISTINCT ON when no ORDER BY is
    /// written or when a DISTINCT ON or ORDER BY key reads one. Otherwise every
    /// set-returning select item is postponed above the sort and DISTINCT ON,
    /// so a kept row expands after it is chosen:
    /// `SELECT DISTINCT ON (a) a, generate_series(1, a) FROM t ORDER BY a`
    /// keeps one row per `a` and returns its whole series.
    fn distinct_on_with_set_returning_functions(
        &self,
        plan: LogicalPlan,
        select_exprs: &[Expr],
        on_expr: Vec<Expr>,
        order_by: &[SortExpr],
    ) -> Result<(LogicalPlan, Vec<SortExpr>)> {
        let keys: Vec<&Expr> = on_expr
            .iter()
            .chain(order_by.iter().map(|sort| &sort.expr))
            .collect();
        let postpone_srfs = !order_by.is_empty()
            && !keys.iter().any(|key| has_unnest_expr_recursively(key));
        let postponed: Vec<bool> = select_exprs
            .iter()
            .map(|expr| postpone_srfs && has_unnest_expr_recursively(expr))
            .collect();

        // The rows DISTINCT ON filters: the select items computed below it,
        // then what its keys and the postponed items read besides them.
        let below: Vec<Expr> = select_exprs
            .iter()
            .zip(&postponed)
            .filter(|(_, postponed)| !**postponed)
            .map(|(expr, _)| expr.clone())
            .collect();
        let mut carried = vec![];
        for key in &keys {
            carry_unnest_inputs(key, &below, true, &mut carried);
        }
        for (expr, _) in select_exprs
            .iter()
            .zip(&postponed)
            .filter(|(_, postponed)| **postponed)
        {
            carry_unnest_inputs(expr, &below, false, &mut carried);
        }
        let expanded = self.try_process_unnest(
            plan,
            below
                .iter()
                .cloned()
                .chain(carried.iter().enumerate().map(|(index, expr)| {
                    expr.clone().alias(format!("__distinct_on_input_{index}"))
                }))
                .collect(),
        )?;
        let on_expr = on_expr
            .into_iter()
            .map(|expr| rebind_to_unnest_output(expr, &below, &carried, &expanded))
            .collect::<Result<Vec<_>>>()?;
        let order_by = order_by
            .iter()
            .map(|sort| {
                rebind_to_unnest_output(sort.expr.clone(), &below, &carried, &expanded)
                    .map(|expr| sort.with_expr(expr))
            })
            .collect::<Result<Vec<SortExpr>>>()?;

        if !postpone_srfs {
            // Every select item is computed below; the caller's ORDER BY
            // becomes the DISTINCT ON's sort.
            let select = (0..below.len())
                .map(|index| unnest_output_column(&expanded, index))
                .collect();
            let plan = LogicalPlanBuilder::from(expanded)
                .distinct_on(on_expr, select, None)?
                .build()?;
            return Ok((plan, order_by));
        }

        // DISTINCT ON keeps one row per key in ORDER BY order and passes
        // through everything the postponed items read.
        let pass_through = (0..expanded.schema().fields().len())
            .map(|index| unnest_output_column(&expanded, index))
            .collect();
        let distinct = LogicalPlanBuilder::from(expanded)
            .distinct_on(on_expr, pass_through, Some(order_by.clone()))?
            .build()?;

        // The select list over the kept rows, the postponed set-returning
        // items expanding each one, with the sort keys carried to order the
        // expanded rows.
        let mut final_exprs = Vec::with_capacity(select_exprs.len() + order_by.len());
        let mut below_index = 0;
        for (expr, postponed) in select_exprs.iter().zip(&postponed) {
            if *postponed {
                let rebound =
                    rebind_to_unnest_output(expr.clone(), &below, &carried, &distinct)?;
                // Rebinding may respell what the item reads; it keeps its name.
                let name = expr.qualified_name();
                final_exprs.push(if rebound.qualified_name() == name {
                    rebound
                } else {
                    rebound.alias_qualified(name.0, name.1)
                });
            } else {
                final_exprs.push(unnest_output_column(&distinct, below_index));
                below_index += 1;
            }
        }
        let width = select_exprs.len();
        final_exprs.extend(order_by.iter().enumerate().map(|(index, sort)| {
            sort.expr
                .clone()
                .alias(format!("__distinct_on_order_{index}"))
        }));
        let projected = self.try_process_unnest(distinct, final_exprs)?;
        let sort = order_by
            .iter()
            .enumerate()
            .map(|(index, sort)| {
                sort.with_expr(unnest_output_column(&projected, width + index))
            })
            .collect::<Vec<_>>();
        let output = (0..width)
            .map(|index| unnest_output_column(&projected, index))
            .collect::<Vec<_>>();
        let plan = LogicalPlanBuilder::from(projected)
            .sort(sort)?
            .project(output)?
            .build()?;
        Ok((plan, vec![]))
    }

    /// The select list `items` and the WHERE condition `selection` of a query
    /// level whose FROM clause is the planned relation `input`, planned as a
    /// query level plans its own over the plan of its FROM clause: the
    /// condition over `input`'s rows, each item over the rows the condition
    /// keeps, and a set-returning function of the list as an unnest of its
    /// members, so an input row yields none to many output rows. `carried`,
    /// expressions the engine planned over `input` (an input row's identity),
    /// lead the output, beside each output row the input row it came from.
    /// This is how an engine plans expressions written as SQL over rows it
    /// supplies itself, with no SQL text of its own around them. The list
    /// resolves its untyped values as a query level's does, unless
    /// `planner_context` leaves them to their consumer
    /// ([`PlannerContext::leaving_unknowns_to_consumer`]).
    ///
    /// A select list over its input's rows produces its rows from each input
    /// row alone: an aggregate or a window function, which reads many rows
    /// to produce one, is refused.
    pub fn plan_select_items_over(
        &self,
        input: LogicalPlan,
        carried: Vec<Expr>,
        items: &[SelectItem],
        selection: Option<&SQLExpr>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        self.plan_supplied_rows(input, carried, items, selection, false, planner_context)
    }

    /// Plan a procedural `SELECT expression` independently for each frame.
    /// The caller supplies one unique ordinal per frame. An aggregate sees
    /// the single implicit row of its own SELECT, never another invocation.
    pub fn plan_frame_expression(
        &self,
        input: LogicalPlan,
        ordinal: Expr,
        item: &SelectItem,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        self.plan_supplied_rows(
            input,
            vec![ordinal],
            std::slice::from_ref(item),
            None,
            true,
            planner_context,
        )
    }

    fn plan_supplied_rows(
        &self,
        input: LogicalPlan,
        carried: Vec<Expr>,
        items: &[SelectItem],
        selection: Option<&SQLExpr>,
        per_frame: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let enclosing_relations = planner_context.enter_select_scope();
        let enclosing_marks = planner_context.replace_outer_join_marks(None);
        let enclosing_hierarchy = planner_context.hierarchy.take();
        let keeps_row_sublinks = planner_context.set_keeps_row_sublinks(false);
        let plan = self.select_items_over(
            input,
            carried,
            items,
            selection,
            per_frame,
            planner_context,
        );
        planner_context.set_keeps_row_sublinks(keeps_row_sublinks);
        planner_context.hierarchy = enclosing_hierarchy;
        planner_context.replace_outer_join_marks(enclosing_marks);
        planner_context.leave_select_scope(enclosing_relations);
        plan
    }

    /// [`Self::plan_select_items_over`] inside the select scope it opens.
    fn select_items_over(
        &self,
        input: LogicalPlan,
        carried: Vec<Expr>,
        items: &[SelectItem],
        selection: Option<&SQLExpr>,
        per_frame: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let resolve_unknowns = planner_context.take_resolve_unknowns();
        let plan = self.plan_selection_ref(selection, input, planner_context)?;
        planner_context.set_keeps_row_sublinks(true);
        let prepared =
            self.prepare_select_exprs_ref(&plan, items, false, planner_context)?;
        let select_exprs = carried
            .into_iter()
            .map(SelectExpr::Expression)
            .map(Ok)
            .chain(prepared.exprs.into_iter().map(|select_expr| {
                match select_expr {
                    SelectExpr::Expression(expr) => hoist_outer_level_aggregates(
                        expr,
                        plan.schema().as_ref(),
                        planner_context,
                    )
                    .map(SelectExpr::Expression),
                    other => Ok(other),
                }
            }))
            .collect::<Result<Vec<_>>>()?;
        let select_exprs = self.project(plan.clone(), select_exprs)?.expressions();
        let aggregates = find_aggregate_exprs(select_exprs.iter());
        let (plan, select_exprs) = if aggregates.is_empty() {
            (plan, select_exprs)
        } else if per_frame {
            let grouped = self.aggregate(
                &plan,
                &select_exprs,
                None,
                None,
                &[],
                &[],
                &[],
                &select_exprs[..1],
                &aggregates,
            )?;
            (grouped.plan, grouped.select_exprs)
        } else {
            return Err(sqlstate_datafusion_err(
                "42803",
                "aggregate functions are not allowed in a select list over supplied rows",
            ));
        };
        if !find_window_exprs(select_exprs.iter()).is_empty() {
            return Err(sqlstate_datafusion_err(
                "42P20",
                "window functions are not allowed in a select list over supplied rows",
            ));
        }
        let select_exprs =
            self.target_list(select_exprs, plan.schema(), resolve_unknowns)?;
        let plan = self.try_process_unnest(plan, select_exprs)?;
        if planner_context.kept_row_sublink() {
            self.plan_row_sublinks(plan)
        } else {
            Ok(plan)
        }
    }

    /// Try converting Expr(Unnest(Expr)) to Projection/Unnest/Projection
    pub(super) fn try_process_unnest(
        &self,
        input: LogicalPlan,
        select_exprs: Vec<Expr>,
    ) -> Result<LogicalPlan> {
        let mut plan = self.try_process_unnest_with_options(input, select_exprs, None)?;
        if let LogicalPlan::Projection(projection) = &mut plan {
            let width = projection.schema.fields().len();
            expose_projected_row(&mut projection.schema, width)?;
        }
        Ok(plan)
    }

    /// Try converting Expr(Unnest(Expr)) to Projection/Unnest/Projection with custom options
    pub(super) fn try_process_unnest_with_options(
        &self,
        input: LogicalPlan,
        select_exprs: Vec<Expr>,
        custom_options: Option<&UnnestOptions>,
    ) -> Result<LogicalPlan> {
        // Try process group by unnest
        let input = self.try_process_aggregate_unnest(input)?;

        let mut intermediate_plan = input;
        let mut intermediate_select_exprs = select_exprs;
        // Fast path: If there is are no unnests in the select_exprs, wrap the plan in a projection
        if !intermediate_select_exprs
            .iter()
            .any(has_unnest_expr_recursively)
        {
            return LogicalPlanBuilder::from(intermediate_plan)
                .project(intermediate_select_exprs)?
                .build();
        }

        // Each expr in select_exprs can contains multiple unnest stage
        // The transformation happen bottom up, one at a time for each iteration
        // Only exhaust the loop if no more unnest transformation is found
        for i in 0.. {
            let mut unnest_columns = IndexMap::new();
            // from which column used for projection, before the unnest happen
            // including non unnest column and unnest column
            let mut inner_projection_exprs = vec![];

            // expr returned here maybe different from the originals in inner_projection_exprs
            // for example:
            // - unnest(struct_col) will be transformed into unnest(struct_col).field1, unnest(struct_col).field2
            // - unnest(array_col) will be transformed into unnest(array_col).element
            // - unnest(array_col) + 1 will be transformed into unnest(array_col).element +1
            let outer_projection_exprs = rewrite_recursive_unnests_bottom_up(
                &intermediate_plan,
                &mut unnest_columns,
                &mut inner_projection_exprs,
                &intermediate_select_exprs,
            )?;

            // No more unnest is possible
            if unnest_columns.is_empty() {
                // The original expr does not contain any unnest
                if i == 0 {
                    return LogicalPlanBuilder::from(intermediate_plan)
                        .project(intermediate_select_exprs)?
                        .build();
                }
                break;
            } else {
                // Set preserve_nulls to false to ensure compatibility with DuckDB and PostgreSQL
                // Use custom_options if provided, otherwise use defaults
                let mut unnest_options = if let Some(custom) = custom_options.cloned() {
                    custom
                } else {
                    UnnestOptions::new().with_preserve_nulls(false)
                };
                let mut unnest_col_vec = vec![];

                for (col, maybe_list_unnest) in unnest_columns.into_iter() {
                    if let Some(list_unnest) = maybe_list_unnest {
                        unnest_options = list_unnest.into_iter().fold(
                            unnest_options,
                            |options, unnest_list| {
                                options.with_recursions(RecursionUnnestOption {
                                    input_column: col.clone(),
                                    output_column: unnest_list.output_column,
                                    depth: unnest_list.depth,
                                })
                            },
                        );
                    }
                    unnest_col_vec.push(col);
                }
                let plan = LogicalPlanBuilder::from(intermediate_plan)
                    .project(inner_projection_exprs)?
                    .unnest_columns_with_options(unnest_col_vec, unnest_options)?
                    .build()?;
                intermediate_plan = plan;
                intermediate_select_exprs = outer_projection_exprs;
            }
        }

        // If we used custom options with ordinality, we need to include the ordinality column
        // in the final projection
        let mut final_projection = intermediate_select_exprs;
        if let Some(opts) = custom_options
            && opts.with_ordinality
        {
            // Add the ordinality column to the projection
            final_projection.push(Expr::Column(Column::from_name("ordinality")));
        }

        LogicalPlanBuilder::from(intermediate_plan)
            .project(final_projection)?
            .build()
    }

    fn try_process_aggregate_unnest(&self, input: LogicalPlan) -> Result<LogicalPlan> {
        match input {
            // Fast path if there are no unnest in group by
            LogicalPlan::Aggregate(ref agg)
                if !&agg.group_expr.iter().any(has_unnest_expr_recursively) =>
            {
                Ok(input)
            }
            LogicalPlan::Aggregate(agg) => {
                let agg_expr = agg.aggr_expr.clone();
                let key_count = agg.group_expr.len();
                let (new_input, mut new_group_by_exprs) =
                    self.try_process_group_by_unnest(agg)?;
                let dependents = new_group_by_exprs.split_off(key_count);
                LogicalPlanBuilder::from(new_input)
                    .aggregate_with_dependents(new_group_by_exprs, agg_expr, dependents)?
                    .build()
            }
            LogicalPlan::Filter(mut filter) => {
                filter.input =
                    Arc::new(self.try_process_aggregate_unnest(Arc::unwrap_or_clone(
                        filter.input,
                    ))?);
                Ok(LogicalPlan::Filter(filter))
            }
            _ => Ok(input),
        }
    }

    /// Try converting Unnest(Expr) of group by to Unnest/Projection.
    /// Return the new input of Aggregate, and its group_by_exprs followed by
    /// its dependents.
    /// Select exprs can be different from agg exprs, for example:
    fn try_process_group_by_unnest(
        &self,
        agg: Aggregate,
    ) -> Result<(LogicalPlan, Vec<Expr>)> {
        let mut aggr_expr_using_columns: Option<HashSet<Expr>> = None;

        let Aggregate {
            input,
            mut group_expr,
            aggr_expr,
            dependents,
            ..
        } = agg;
        group_expr.extend(dependents);

        // Process unnest of group_by_exprs, and input of agg will be rewritten
        // for example:
        //
        // ```
        // Aggregate: groupBy=[[UNNEST(Column(Column { relation: Some(Bare { table: "tab" }), name: "array_col" }))]], aggr=[[]]
        //   TableScan: tab
        // ```
        //
        // will be transformed into
        //
        // ```
        // Aggregate: groupBy=[[unnest(tab.array_col)]], aggr=[[]]
        //   Unnest: lists[unnest(tab.array_col)] structs[]
        //     Projection: tab.array_col AS unnest(tab.array_col)
        //       TableScan: tab
        // ```
        let mut intermediate_plan = Arc::unwrap_or_clone(input);
        let mut intermediate_select_exprs = group_expr;

        loop {
            let mut unnest_columns = IndexMap::new();
            let mut inner_projection_exprs = vec![];

            let outer_projection_exprs = rewrite_recursive_unnests_bottom_up(
                &intermediate_plan,
                &mut unnest_columns,
                &mut inner_projection_exprs,
                &intermediate_select_exprs,
            )?;

            if unnest_columns.is_empty() {
                break;
            } else {
                let mut unnest_options = UnnestOptions::new().with_preserve_nulls(false);

                let mut projection_exprs = match &aggr_expr_using_columns {
                    Some(exprs) => (*exprs).clone(),
                    None => {
                        let mut columns = HashSet::new();
                        for expr in &aggr_expr {
                            expr.apply(|expr| {
                                if let Expr::Column(c) = expr {
                                    columns.insert(Expr::Column(c.clone()));
                                }
                                Ok(TreeNodeRecursion::Continue)
                            })
                            // As the closure always returns Ok, this "can't" error
                            .expect("Unexpected error");
                        }
                        aggr_expr_using_columns = Some(columns.clone());
                        columns
                    }
                };
                projection_exprs.extend(inner_projection_exprs);

                let mut unnest_col_vec = vec![];

                for (col, maybe_list_unnest) in unnest_columns.into_iter() {
                    if let Some(list_unnest) = maybe_list_unnest {
                        unnest_options = list_unnest.into_iter().fold(
                            unnest_options,
                            |options, unnest_list| {
                                options.with_recursions(RecursionUnnestOption {
                                    input_column: col.clone(),
                                    output_column: unnest_list.output_column,
                                    depth: unnest_list.depth,
                                })
                            },
                        );
                    }
                    unnest_col_vec.push(col);
                }

                intermediate_plan = LogicalPlanBuilder::from(intermediate_plan)
                    .project(projection_exprs)?
                    .unnest_columns_with_options(unnest_col_vec, unnest_options)?
                    .build()?;

                intermediate_select_exprs = outer_projection_exprs;
            }
        }

        Ok((intermediate_plan, intermediate_select_exprs))
    }

    fn is_projection_tvf_star(select: &Select) -> bool {
        if select.projection.len() != 1
            || select.from.is_empty()
            || select.having.is_some()
            || !select.named_window.is_empty()
            || !matches!(&select.group_by, GroupByExpr::Expressions(exprs, modifiers)
                if exprs.is_empty() && modifiers.is_empty())
        {
            return false;
        }
        let SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::Expr(expr), _) =
            &select.projection[0]
        else {
            return false;
        };
        let function = match expr {
            SQLExpr::Nested(inner, _) => match inner.as_ref() {
                SQLExpr::Function(function) => function,
                _ => return false,
            },
            SQLExpr::Function(function) => function,
            _ => return false,
        };
        let name = function.name.to_string().to_ascii_lowercase();
        let base = name.rsplit('.').next().unwrap_or(name.as_str());
        Self::TVF_STAR_FUNCTIONS.contains(&base)
    }

    /// PostgreSQL expands `(table_function(args)).*` in the select list into
    /// the function's output columns, applying the function to each row the
    /// rest of the query produces — a single row when the arguments contain
    /// ungrouped aggregates, as in the logical-replication subscriber's
    /// `SELECT (pg_get_publication_tables(VARIADIC array_agg(pubname::text))).*`
    /// discovery query. Rewrite the select into the equivalent LATERAL join:
    /// the original FROM/WHERE with the function arguments as its projection
    /// becomes a derived table, and the function — its arguments redirected to
    /// that derived table's columns — is cross-joined laterally so the normal
    /// correlated table-function machinery plans it.
    fn rewrite_projection_tvf_star(select: &mut Select) {
        if select.projection.len() != 1
            || select.from.is_empty()
            || select.having.is_some()
            || !select.named_window.is_empty()
            || !matches!(&select.group_by, GroupByExpr::Expressions(exprs, modifiers)
                if exprs.is_empty() && modifiers.is_empty())
        {
            return;
        }
        let SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::Expr(expr),
            opts,
        ) = &select.projection[0]
        else {
            return;
        };
        let func = match expr {
            SQLExpr::Nested(inner, _) => match inner.as_ref() {
                SQLExpr::Function(f) => f,
                _ => return,
            },
            SQLExpr::Function(f) => f,
            _ => return,
        };
        let name = func.name.to_string().to_ascii_lowercase();
        let base = name.rsplit('.').next().unwrap_or(name.as_str());
        if !Self::TVF_STAR_FUNCTIONS.contains(&base) {
            return;
        }
        let FunctionArguments::List(arg_list) = &func.args else {
            return;
        };

        // The function's arguments become the derived table's projection;
        // each call-site argument becomes a (lateral) reference to the
        // corresponding derived column, keeping any VARIADIC wrapper.
        let args_alias = Ident::new("__tvf_args");
        let mut derived_projection = Vec::with_capacity(arg_list.args.len());
        let mut new_args = Vec::with_capacity(arg_list.args.len());
        for (i, arg) in arg_list.args.iter().enumerate() {
            let col_alias = Ident::new(format!("__tvf_arg{i}"));
            let col_ref = FunctionArgExpr::Expr(SQLExpr::CompoundIdentifier(vec![
                args_alias.clone(),
                col_alias.clone(),
            ]));
            let (arg_expr, new_arg) = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => {
                    (e.clone(), FunctionArg::Unnamed(col_ref))
                }
                FunctionArg::Variadic(FunctionArgExpr::Expr(e)) => {
                    (e.clone(), FunctionArg::Variadic(col_ref))
                }
                _ => return,
            };
            derived_projection.push(SelectItem::ExprWithAlias {
                expr: arg_expr,
                alias: col_alias,
            });
            new_args.push(new_arg);
        }

        let mut rewritten_func = func.clone();
        let FunctionArguments::List(rewritten_args) = &mut rewritten_func.args else {
            return;
        };
        rewritten_args.args = new_args;
        let opts = opts.clone();

        let inner_select = Select {
            hints: vec![],
            select_token: AttachedToken::empty(),
            distinct: None,
            top: None,
            top_before_distinct: false,
            projection: derived_projection,
            into: None,
            from: std::mem::take(&mut select.from),
            selection: select.selection.take(),
            group_by: GroupByExpr::Expressions(Vec::new(), Vec::new()),
            having: None,
            qualify: None,
            named_window: Vec::new(),
            connect_by: None,
            flavor: SelectFlavor::Standard,
        };
        let derived = TableFactor::Derived {
            lateral: false,
            subquery: SQLBox::new(SQLQuery {
                with: None,
                body: SQLBox::new(SetExpr::Select(SQLBox::new(inner_select))),
                order_by: None,
                limit_clause: None,
                fetch: None,
                locks: Vec::new(),
                for_clause: None,
            }),
            alias: Some(TableAlias::new(args_alias, Vec::new())),
        };

        let tvf_alias = Ident::new("__tvf");
        select.from = vec![TableWithJoins {
            relation: derived,
            joins: vec![Join {
                relation: TableFactor::Function {
                    lateral: true,
                    name: rewritten_func.name.clone(),
                    args: rewritten_args.args.clone(),
                    alias: Some(TableAlias::new(tvf_alias.clone(), Vec::new())),
                },
                global: false,
                join_operator: JoinOperator::CrossJoin(JoinConstraint::None),
            }],
        }];
        select.projection = vec![SelectItem::QualifiedWildcard(
            SelectItemQualifiedWildcardKind::ObjectName(ObjectName::from(vec![
                tvf_alias,
            ])),
            opts,
        )];
    }

    /// Table functions whose composite output `(<tvf>(args)).*` expands in the
    /// select list: the PostgreSQL set-returning functions plus the
    /// logical-replication catalog functions subscribers call in that form.
    const TVF_STAR_FUNCTIONS: &'static [&'static str] = &[
        "generate_series",
        "jsonb_each",
        "jsonb_each_text",
        "json_object_keys",
        "jsonb_object_keys",
        "jsonb_array_elements",
        "jsonb_array_elements_text",
        "jsonb_path_query",
        "regexp_matches",
        "regexp_split_to_table",
        "pg_get_sequence_data",
        "pg_options_to_table",
        "pg_partition_tree",
        "pg_get_publication_tables",
    ];

    pub(crate) fn plan_selection_ref(
        &self,
        selection: Option<&SQLExpr>,
        plan: LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match selection {
            Some(predicate_expr) => {
                let filter_expr =
                    self.plan_where_condition(predicate_expr, &plan, planner_context)?;
                Ok(LogicalPlan::Filter(Filter::try_new(
                    filter_expr,
                    Arc::new(plan),
                )?))
            }
            None => Ok(plan),
        }
    }

    /// The expression `plan` plans for `clause`, as PostgreSQL names it, a
    /// clause that evaluates it for each row of `schema` by itself: a
    /// condition, or a value the statement stores or returns. An aggregate of
    /// the query level or a window function has no rows to run over there and
    /// is refused, and so is a set-returning function, whose rows would
    /// multiply the one it is evaluated for.
    pub(crate) fn plan_for_each_row(
        &self,
        clause: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        plan: impl FnOnce(&mut PlannerContext) -> Result<Expr>,
    ) -> Result<Expr> {
        let value = self.plan_without_calls_over_rows(
            clause,
            schema,
            planner_context,
            plan,
        )?;
        if has_unnest_expr_recursively(&value) {
            return Err(sqlstate_datafusion_err(
                "0A000",
                format!("set-returning functions are not allowed in {clause}"),
            ));
        }
        Ok(value)
    }

    /// [`Self::plan_for_each_row`] for a clause a set-returning function may
    /// stand in, as the one row of VALUES.
    pub(crate) fn plan_without_calls_over_rows(
        &self,
        clause: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        plan: impl FnOnce(&mut PlannerContext) -> Result<Expr>,
    ) -> Result<Expr> {
        // A row compared with a sub-select shows its members until the calls
        // among them are judged.
        let keeps_row_sublinks = planner_context.set_keeps_row_sublinks(true);
        let value = plan(planner_context);
        planner_context.set_keeps_row_sublinks(keeps_row_sublinks);
        let value = hoist_outer_level_aggregates(value?, schema, planner_context)?;
        refuse_calls_over_rows(&value, clause, planner_context)?;
        if planner_context.kept_row_sublink() {
            self.plan_row_sublinks_of_condition(value, schema)
        } else {
            Ok(value)
        }
    }

    /// A condition of the WHERE clause of a query level whose FROM clause
    /// is `plan`, planned over `plan`'s rows.
    fn plan_where_condition(
        &self,
        predicate_expr: &SQLExpr,
        plan: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let fallback_schemas = plan.fallback_normalize_schemas();
        let outer_query_schema = planner_context.outer_query_schema().cloned();
        let outer_query_schema_vec = outer_query_schema
            .as_ref()
            .map(|schema| vec![schema])
            .unwrap_or_else(Vec::new);

        let filter_expr = self.plan_for_each_row(
            "WHERE",
            plan.schema(),
            planner_context,
            |planner_context| {
                self.sql_to_expr_ref(predicate_expr, plan.schema(), planner_context)
            },
        )?;

        let filter_expr = normalize_col_with_schemas_and_ambiguity_check(
            filter_expr,
            &[&[plan.schema()], &fallback_schemas, &outer_query_schema_vec],
            &plan.using_columns()?,
        )?;

        self.plan_condition_expr(filter_expr, "WHERE", plan.schema())
    }

    pub(crate) fn plan_from_tables_ref(
        &self,
        from: &[TableWithJoins],
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match from.len() {
            0 => LogicalPlanBuilder::empty(true).build(),
            1 => self.plan_table_with_joins_ref(&from[0], planner_context),
            _ => {
                let mut from = from.iter();

                let mut left = LogicalPlanBuilder::from({
                    let input = from.next().unwrap();
                    self.plan_table_with_joins_ref(input, planner_context)?
                });
                let old_outer_from_schema = {
                    let left_schema = Some(Arc::clone(left.schema()));
                    planner_context.set_outer_from_schema(left_schema)
                };
                for input in from {
                    // Join `input` with the current result (`left`).
                    let right = self.plan_table_with_joins_ref(input, planner_context)?;
                    left = left.cross_join(right)?;
                    // Update the outer FROM schema.
                    let left_schema = Some(Arc::clone(left.schema()));
                    planner_context.set_outer_from_schema(left_schema);
                }
                planner_context.set_outer_from_schema(old_outer_from_schema);
                left.build()
            }
        }
    }

    pub(crate) fn prepare_select_exprs_ref<'items>(
        &self,
        plan: &LogicalPlan,
        projection: &'items [SelectItem],
        empty_from: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<PreparedSelectList<'items>> {
        let mut prepared_select_exprs = vec![];
        // The select item each prepared expression plans.
        let mut items = vec![];
        let mut error_builder = DataFusionErrorBuilder::new();

        for expr in projection {
            if let SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::Expr(row_expr),
                options,
            ) = expr
                && !self.wildcard_expr_names_relation(row_expr, plan)
            {
                match self.row_wildcard_to_exprs(row_expr, options, plan, planner_context)
                {
                    Ok(exprs) => {
                        items.extend(exprs.iter().map(|_| expr));
                        let width = exprs.len();
                        prepared_select_exprs.extend(exprs.into_iter().map(|member| {
                            SelectExpr::Expression(row_wildcard_member(member, width))
                        }));
                    }
                    Err(err) => error_builder.add_error(err),
                }
                continue;
            }
            // `rec.*` and `(rec.*)` of a record variable of the statement's
            // PL unit expand in place to the record's fields, as `(rec).*`
            // does, where the FROM item the wildcard's qualifier check reads
            // does not outrank the record. That of a FROM item of a query
            // around this one expands to outer references.
            let named_wildcard = match expr {
                SelectItem::QualifiedWildcard(
                    SelectItemQualifiedWildcardKind::ObjectName(name),
                    options,
                ) => Some((name, Some(options))),
                SelectItem::UnnamedExpr(item)
                | SelectItem::ExprWithAlias { expr: item, .. } => {
                    parenthesized_relation_wildcard(item).map(|name| (name, None))
                }
                SelectItem::QualifiedWildcard(..) | SelectItem::Wildcard(_) => None,
            };
            if let Some((name, options)) = named_wildcard {
                let columns = match self.pl_record_wildcard_columns(
                    name,
                    options,
                    plan.schema(),
                ) {
                    Ok(None) => self.outer_wildcard_columns(
                        name,
                        options,
                        plan.schema(),
                        planner_context,
                    ),
                    columns => columns,
                };
                match columns {
                    Ok(Some(columns)) => {
                        items.extend(columns.iter().map(|_| expr));
                        let width = columns.len();
                        prepared_select_exprs.extend(columns.into_iter().map(|member| {
                            SelectExpr::Expression(row_wildcard_member(member, width))
                        }));
                        continue;
                    }
                    Ok(None) => {}
                    Err(err) => {
                        error_builder.add_error(err);
                        continue;
                    }
                }
            }
            match self.sql_select_to_rex_ref(expr, plan, empty_from, planner_context) {
                Ok(prepared) => {
                    if !matches!(&prepared, SelectExpr::Expression(_))
                        && self.context_provider.oracle_select_list_positions()
                    {
                        // A wildcard reads each name of the item it expands.
                        // A repeated label may have a unique internal field
                        // name already, even without a subquery alias.
                        let ambiguous = plan.schema().iter().any(|(relation, field)| {
                            if let SelectExpr::QualifiedWildcard(written, _) = &prepared
                                && !relation.is_some_and(|r| r.resolved_eq(written))
                            {
                                return false;
                            }
                            projection_output_name(field) != field.name()
                                || relation.is_some_and(|r| {
                                    planner_context
                                        .range_variables()
                                        .names_ambiguous_column(r, field.name())
                                })
                        });
                        if ambiguous {
                            return refusal_err!(
                                "42702",
                                "ORA-00918: column ambiguously defined"
                            );
                        }
                    }
                    items.push(expr);
                    prepared_select_exprs.push(prepared);
                }
                Err(err) => error_builder.add_error(err),
            }
        }
        let mut prepared_select_exprs = error_builder.error_or(prepared_select_exprs)?;
        self.label_unaliased_expressions(
            &items,
            &mut prepared_select_exprs,
            plan.schema(),
        );
        Ok(PreparedSelectList {
            exprs: prepared_select_exprs,
            items,
        })
    }

    /// Where the relation the qualified-wildcard select item `item` names
    /// is written (`r.*`, `(r.*)`, `(r).*`): its first identifier, at which
    /// PostgreSQL reports a refusal of the wildcard. `None` for any other
    /// item.
    pub(crate) fn wildcard_item_reference_span(item: &SelectItem) -> Option<Span> {
        match item {
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                _,
            ) => Self::reference_start_span(name),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::Expr(expr),
                _,
            ) => Self::relation_name_from_wildcard_expr(expr)
                .and_then(|name| Self::reference_start_span(&name)),
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                parenthesized_relation_wildcard(expr).and_then(Self::reference_start_span)
            }
            SelectItem::Wildcard(_) => None,
        }
    }

    /// An unaliased select item names its column as the provider's dialect
    /// names a result column (PostgreSQL's `FigureColname`), or where the
    /// dialect gives no name, after the function it calls or the column it
    /// casts. These are semantic output names: bare ORDER BY identifiers
    /// prefer them to input columns, and an enclosing query refers to the
    /// column by them, as `SELECT nextval('s')` is a column `nextval` and
    /// `SELECT 1` one named `?column?`. A column reference keeps its column's
    /// name and qualifier, except a system column carrying a pseudocolumn,
    /// which takes the pseudocolumn's name (Oracle's ROWID). Items that share
    /// a label all take it, as two
    /// `count(...)` calls are both a column `count`: the projection gives each
    /// repeated name after the first the `name:N` field name every repeated
    /// output takes, which keeps the schema unambiguous and which a result
    /// label reads back as `name`.
    fn label_unaliased_expressions(
        &self,
        items: &[&SelectItem],
        prepared: &mut [SelectExpr],
        input_schema: &DFSchema,
    ) {
        let labels: Vec<Option<String>> = items
            .iter()
            .zip(prepared.iter())
            .map(|(item, prepared)| match (item, prepared) {
                // A pseudocolumn the dialect carries in a system column is
                // a result column of its own name.
                (
                    SelectItem::UnnamedExpr(_),
                    SelectExpr::Expression(Expr::Column(column)),
                ) => self
                    .context_provider
                    .system_column_output_name(&column.name),
                (SelectItem::UnnamedExpr(expression), SelectExpr::Expression(expr))
                    if !unnests_struct(expr, input_schema) =>
                {
                    self.context_provider
                        .implicit_output_column_name(expression)
                        .or_else(|| self.written_call_or_cast_label(expression))
                }
                _ => None,
            })
            .collect();
        for (label, item) in labels.into_iter().zip(prepared.iter_mut()) {
            let Some(label) = label else {
                continue;
            };
            if let SelectExpr::Expression(expr) = item
                && expr.schema_name().to_string() != label
            {
                *expr = expr.clone().alias(label);
            }
        }
    }

    /// The name of the function an unaliased item calls, or of the column it
    /// casts.
    fn written_call_or_cast_label(&self, expression: &SQLExpr) -> Option<String> {
        let mut expression = expression;
        let mut through_cast = false;
        loop {
            match expression {
                SQLExpr::Cast { expr, .. } => {
                    through_cast = true;
                    expression = expr.as_ref();
                }
                SQLExpr::Nested(expr, _) => expression = expr.as_ref(),
                _ => break,
            }
        }
        match expression {
            SQLExpr::Function(function) if function.over.is_none() => function
                .name
                .0
                .last()
                .and_then(|part| part.as_ident())
                .map(|ident| self.ident_normalizer.normalize(ident.clone())),
            SQLExpr::Identifier(ident) if through_cast => {
                Some(self.ident_normalizer.normalize(ident.clone()))
            }
            SQLExpr::CompoundIdentifier(parts) if through_cast => parts
                .last()
                .map(|ident| self.ident_normalizer.normalize(ident.clone())),
            _ => None,
        }
    }

    /// `(expr).*` selects every field of a row-valued expression as its own
    /// projection entry, named after the field.
    fn row_wildcard_to_exprs(
        &self,
        row_expr: &SQLExpr,
        options: &WildcardAdditionalOptions,
        plan: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        Self::check_wildcard_options(options)?;
        let expr = self.sql_to_expr_ref(row_expr, plan.schema(), planner_context)?;
        let expr = normalize_col_with_schemas_and_ambiguity_check(
            expr,
            &[&[plan.schema()]],
            &plan.using_columns()?,
        )?;
        self.expand_row_wildcard(&expr, row_expr, plan.schema())
    }

    /// The fields `(row_expr).*` expands to over `schema`: the fields of the
    /// composite value `row_expr`, as an expression planner expands them.
    pub fn row_wildcard_exprs(
        &self,
        row_expr: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let expr = self.sql_to_expr_ref(row_expr, schema, planner_context)?;
        self.expand_row_wildcard(&expr, row_expr, schema)
    }

    fn expand_row_wildcard(
        &self,
        expr: &Expr,
        row_expr: &SQLExpr,
        schema: &DFSchema,
    ) -> Result<Vec<Expr>> {
        for planner in self.context_provider.get_expr_planners() {
            if let Some(fields) = planner.plan_row_wildcard(expr, schema)? {
                return Ok(fields);
            }
        }
        refusal_err!(
            "0A000",
            "Qualified wildcard with expression not supported: {row_expr}"
        )
    }

    fn sql_select_to_rex_ref(
        &self,
        sql: &SelectItem,
        plan: &LogicalPlan,
        empty_from: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<SelectExpr> {
        // PostgreSQL's parentheses make no node, so a select item `(t.*)` is
        // the select item `t.*`, expanded into the relation's columns; an
        // alias on it names nothing.
        if let SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } =
            sql
            && let Some(object_name) = parenthesized_relation_wildcard(expr)
        {
            let qualifier = self.object_name_to_table_reference(object_name.clone())?;
            self.check_wildcard_qualifier(
                &qualifier,
                Self::reference_start_span(object_name),
                plan.schema(),
                planner_context,
            )?;
            return Ok(SelectExpr::QualifiedWildcard(
                qualifier,
                WildcardOptions::default(),
            ));
        }
        match sql {
            SelectItem::UnnamedExpr(expr) => {
                let expr = self.sql_to_expr_ref(expr, plan.schema(), planner_context)?;
                let col = normalize_col_with_schemas_and_ambiguity_check(
                    expr,
                    &[&[plan.schema()]],
                    &plan.using_columns()?,
                )?;

                Ok(SelectExpr::Expression(col))
            }
            SelectItem::ExprWithAlias { expr, alias } => {
                let select_expr =
                    self.sql_to_expr_ref(expr, plan.schema(), planner_context)?;
                let col = normalize_col_with_schemas_and_ambiguity_check(
                    select_expr,
                    &[&[plan.schema()]],
                    &plan.using_columns()?,
                )?;
                let name = self.ident_normalizer.normalize(alias.clone());
                // avoiding adding an alias if the column name is the same.
                let expr = match &col {
                    Expr::Column(column) if column.name.eq(&name) => col,
                    _ => col.alias(name),
                };

                Ok(SelectExpr::Expression(expr))
            }
            SelectItem::Wildcard(options) => {
                Self::check_wildcard_options(options)?;
                if empty_from {
                    return refusal_err!(
                        "42601",
                        "SELECT * with no tables specified is not valid"
                    );
                }
                let planned_options =
                    self.plan_wildcard_options(plan, planner_context, options)?;

                Ok(SelectExpr::Wildcard(planned_options))
            }
            SelectItem::QualifiedWildcard(object_name, options) => {
                Self::check_wildcard_options(options)?;
                let object_name = match object_name {
                    SelectItemQualifiedWildcardKind::ObjectName(object_name) => {
                        object_name.clone()
                    }
                    SelectItemQualifiedWildcardKind::Expr(expr) => {
                        let Some(object_name) =
                            Self::relation_name_from_wildcard_expr(expr)
                        else {
                            return not_impl_err!(
                                "Qualified wildcard over expression {expr} is not supported"
                            );
                        };
                        object_name
                    }
                };
                let reference_span = Self::reference_start_span(&object_name);
                let qualifier = self.object_name_to_table_reference(object_name)?;
                self.check_wildcard_qualifier(
                    &qualifier,
                    reference_span,
                    plan.schema(),
                    planner_context,
                )?;
                let planned_options =
                    self.plan_wildcard_options(plan, planner_context, options)?;

                Ok(SelectExpr::QualifiedWildcard(qualifier, planned_options))
            }
        }
    }

    fn check_wildcard_options(options: &WildcardAdditionalOptions) -> Result<()> {
        let WildcardAdditionalOptions {
            opt_except: _opt_except,
            opt_rename,
            opt_replace: _opt_replace,
            opt_ilike: _opt_ilike,
            wildcard_token: _wildcard_token,
        } = options;

        if opt_rename.is_some() {
            not_impl_err!("wildcard * with RENAME not supported ")
        } else {
            Ok(())
        }
    }

    /// If there is a REPLACE statement in the projected expression in the form of
    /// "REPLACE (some_column_within_an_expr AS some_column)", we should plan the
    /// replace expressions first.
    fn plan_wildcard_options(
        &self,
        plan: &LogicalPlan,
        planner_context: &mut PlannerContext,
        options: &WildcardAdditionalOptions,
    ) -> Result<WildcardOptions> {
        let except = options
            .opt_except
            .iter()
            .flat_map(|except| {
                std::iter::once(&except.first_element).chain(&except.additional_elements)
            })
            .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            .collect();

        let rename_items = |items: &[sqlparser::ast::IdentWithAlias]| {
            items
                .iter()
                .map(|item| WildcardRename {
                    column_name: self.ident_normalizer.normalize(item.ident.clone()),
                    alias: self.ident_normalizer.normalize(item.alias.clone()),
                })
                .collect::<Vec<_>>()
        };
        let rename = match &options.opt_rename {
            Some(sqlparser::ast::RenameSelectItem::Single(item)) => {
                rename_items(std::slice::from_ref(item))
            }
            Some(sqlparser::ast::RenameSelectItem::Multiple(items)) => {
                rename_items(items)
            }
            None => Vec::new(),
        };

        let mut replacements = Vec::new();
        if let Some(replace) = &options.opt_replace {
            replacements.reserve(replace.items.len());
            for item in &replace.items {
                let expression =
                    self.sql_to_expr_ref(&item.expr, plan.schema(), planner_context)?;
                let expression = normalize_col_with_schemas_and_ambiguity_check(
                    expression,
                    &[&[plan.schema()]],
                    &plan.using_columns()?,
                )?;
                replacements.push(WildcardReplace {
                    column_name: self
                        .ident_normalizer
                        .normalize(item.column_name.clone()),
                    expression,
                });
            }
        }

        Ok(WildcardOptions {
            ilike: options
                .opt_ilike
                .as_ref()
                .map(|ilike| ilike.pattern.clone()),
            except,
            replace: replacements,
            rename,
        })
    }

    /// Wrap a plan in a projection, the select list of a query. A column a
    /// join of its FROM clause merged is of that join inside the query alone;
    /// the query's own column has its name.
    pub(crate) fn project(
        &self,
        input: LogicalPlan,
        expr: Vec<SelectExpr>,
    ) -> Result<LogicalPlan> {
        // convert to Expr for validate_schema_satisfies_exprs
        let exprs = expr
            .iter()
            .filter_map(|e| match e {
                SelectExpr::Expression(expr) => Some(expr.to_owned()),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.validate_schema_satisfies_exprs(input.schema(), &exprs)?;

        // A scalar subquery is named after the column its body projects, the
        // same as PostgreSQL names it, but that name alone collides with an
        // equally named column of the enclosing query — `SELECT d.name,
        // (SELECT e.name FROM e WHERE ...) FROM d` puts an unqualified `name`
        // beside `d.name`, which DFSchema rejects as ambiguous. Pin the
        // qualifier of the column it is named after onto the projection here,
        // where the body is final: derived on demand instead, it would move
        // under any rule that rewrites the body, and an optimizer rule may not
        // change the schema of the plan it rewrites.
        let expr = expr
            .into_iter()
            .map(|item| match item {
                SelectExpr::Expression(Expr::ScalarSubquery(subquery)) => {
                    let (relation, field) = subquery.subquery.schema().qualified_field(0);
                    match relation.cloned() {
                        Some(relation) => {
                            let name = field.name().clone();
                            SelectExpr::Expression(
                                Expr::ScalarSubquery(subquery)
                                    .alias_qualified(Some(relation), name),
                            )
                        }
                        // Nothing to pin: the body's column has no qualifier of
                        // its own to lend.
                        None => SelectExpr::Expression(Expr::ScalarSubquery(subquery)),
                    }
                }
                other => other,
            })
            .collect::<Vec<_>>();

        let plan = LogicalPlanBuilder::from(input).project(expr)?.build()?;
        let LogicalPlan::Projection(projection) = &plan else {
            return internal_err!("a select list plans as a projection, not {plan}");
        };
        let lists_merged_column = projection
            .schema
            .iter()
            .any(|(relation, _)| relation.is_some_and(TableReference::is_join));
        if !lists_merged_column {
            return Ok(plan);
        }
        // The names are told apart anew, now that the merged columns have none
        // but their own.
        let exprs = projection
            .expr
            .iter()
            .map(|expr| {
                let item = as_listed(expr).clone();
                match item.qualified_name() {
                    (Some(relation), name) if relation.is_join() => item.alias(name),
                    _ => item,
                }
            })
            .collect::<Vec<_>>();
        LogicalPlanBuilder::from(Arc::clone(&projection.input))
            .project(exprs)?
            .build()
    }

    /// Create an aggregate plan.
    ///
    /// An aggregate plan consists of grouping expressions, aggregate expressions, an
    /// optional HAVING expression (which is a filter on the output of the aggregate),
    /// and an optional QUALIFY clause which may reference aggregates.
    ///
    /// # Arguments
    ///
    /// * `input`           - The input plan that will be aggregated. The grouping, aggregate, and
    ///   "having" expressions must all be resolvable from this plan.
    /// * `select_exprs`    - The projection expressions from the SELECT clause.
    /// * `having_expr_opt` - Optional HAVING clause.
    /// * `qualify_expr_opt` - Optional QUALIFY clause.
    /// * `group_by_exprs`  - Grouping expressions from the GROUP BY clause. These can be column
    ///   references or more complex expressions.
    /// * `aggr_exprs`      - Aggregate expressions, such as `SUM(a)` or `COUNT(1)`.
    ///
    /// # Return
    ///
    /// The return value is a quadruplet of the following items:
    ///
    /// * `plan`                   - A [LogicalPlan::Aggregate] plan for the newly created aggregate.
    /// * `select_exprs_post_aggr` - The projection expressions rewritten to reference columns from
    ///   the aggregate
    /// * `having_expr_post_aggr`  - The "having" expression rewritten to reference a column from
    ///   the aggregate
    /// * `qualify_expr_post_aggr`  - The "qualify" expression rewritten to reference a column from
    ///   the aggregate
    /// * `order_by_post_aggr`     - The ORDER BY expressions rewritten to reference columns from
    ///   the aggregate
    /// * `window_clause_exprs`    - The WINDOW clause's keys rewritten to reference columns from
    ///   the aggregate
    #[expect(clippy::too_many_arguments)]
    fn aggregate(
        &self,
        input: &LogicalPlan,
        select_exprs: &[Expr],
        having_expr_opt: Option<&Expr>,
        qualify_expr_opt: Option<&Expr>,
        order_by_exprs: &[SortExpr],
        distinct_on_exprs: &[Expr],
        window_clause_exprs: &[Expr],
        group_by_exprs: &[Expr],
        aggr_exprs: &[Expr],
    ) -> Result<AggregatePlanResult> {
        // create the aggregate plan
        //
        // Beside its keys, it returns the columns the keys determine that the
        // query reads of a group.
        let mut referenced = HashSet::new();
        for expr in select_exprs
            .iter()
            .chain(having_expr_opt)
            .chain(qualify_expr_opt)
            .chain(order_by_exprs.iter().map(|sort| &sort.expr))
            .chain(distinct_on_exprs.iter())
            .chain(window_clause_exprs.iter())
        {
            columns_read_of_a_group(expr, &mut referenced)?;
        }
        let options = LogicalPlanBuilderOptions::new()
            .with_grouping_dependents(true)
            .with_grouping_dependent_candidates(
                referenced
                    .iter()
                    .map(|column| column.flat_name())
                    .collect::<Vec<_>>(),
            );
        let keys = distinctly_named_keys(group_by_exprs);
        let (ranked, computed_aggr_exprs) = {
            let mut calls = grouping_calls_over_keys(aggr_exprs, &keys);
            let ranked = rank_keep_inputs(input.clone(), &keys, &mut calls)?;
            (ranked, distinctly_named_calls(&calls))
        };
        let plan = LogicalPlanBuilder::from(ranked)
            .with_options(options)
            .aggregate(keys, computed_aggr_exprs.clone())?
            .build()?;
        let LogicalPlan::Aggregate(aggregate) = &plan else {
            return internal_err!("an aggregation plans as an aggregate, not {plan}");
        };
        let group_by_exprs = &aggregate.group_expr;

        // in this next section of code we are re-writing the projection to refer to columns
        // output by the aggregate plan. For example, if the projection contains the expression
        // `SUM(a)` then we replace that with a reference to a column `SUM(a)` produced by
        // the aggregate plan.

        // combine the original grouping and aggregate expressions into one list (note that
        // we do not add the "having" expression since that is not part of the projection)
        let mut computed_exprs = vec![];
        for expr in group_by_exprs {
            match expr {
                Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                    computed_exprs.extend_from_slice(exprs)
                }
                Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
                    computed_exprs.extend_from_slice(exprs)
                }
                Expr::GroupingSet(GroupingSet::GroupingSets(lists_of_exprs)) => {
                    for exprs in lists_of_exprs {
                        computed_exprs.extend_from_slice(exprs)
                    }
                }
                _ => computed_exprs.push(expr.clone()),
            }
        }
        computed_exprs.extend_from_slice(&aggregate.dependents);
        let grouped_count = computed_exprs.len();

        // now attempt to resolve columns and replace with fully-qualified columns
        let aggr_projection_exprs = computed_exprs
            .iter()
            .map(key_as_written)
            .chain(aggr_exprs)
            .map(|expr| resolve_columns(expr, input))
            .collect::<Result<Vec<Expr>>>()?;
        // The same expressions as the aggregation computes them, under output
        // names that tell them apart.
        computed_exprs.extend(computed_aggr_exprs);
        let computed_exprs = computed_exprs
            .iter()
            .map(|expr| resolve_columns(expr, &aggregate.input))
            .collect::<Result<Vec<Expr>>>()?;

        // next we replace any expressions that are not a column with a column referencing
        // an output column from the aggregate schema
        let column_exprs_post_aggr = computed_exprs
            .iter()
            .map(|expr| expr_as_column_expr(expr, input))
            .collect::<Result<Vec<Expr>>>()?;
        let over_groups = |expr: &Expr| {
            rebase_expr_onto(expr, &aggr_projection_exprs, &computed_exprs, input)
        };

        // The direct arguments of an ordered-set aggregate are evaluated once
        // per group rather than per row, so they read grouped columns only.
        for aggregate in aggr_exprs {
            for direct in ordered_set_direct_arguments(aggregate) {
                let direct = rebase_expr_onto(
                    &resolve_columns(direct, input)?,
                    &aggr_projection_exprs[..grouped_count],
                    &computed_exprs[..grouped_count],
                    input,
                )?;
                check_columns_satisfy_exprs(
                    &column_exprs_post_aggr[..grouped_count],
                    std::slice::from_ref(&direct),
                )
                .map_err(with_direct_argument_detail)?;
            }
        }

        // next we re-write the projection
        let select_exprs_post_aggr = select_exprs
            .iter()
            .map(|expr| Ok(under_written_name(over_groups(expr)?, expr)))
            .collect::<Result<Vec<Expr>>>()?;

        // A client may read a select item of a grouped query that is neither
        // grouped nor aggregated through an aggregate an expression planner
        // supplies (`ExprPlanner::plan_ungrouped_select_item`), decided on the
        // item as bound; the aggregation is then planned again with each such
        // item read through its aggregate.
        if !group_by_exprs.is_empty() {
            let mut items = select_exprs.to_vec();
            let mut aggregates = aggr_exprs.to_vec();
            let mut read_through = false;
            for (item, rebased) in items.iter_mut().zip(&select_exprs_post_aggr) {
                let written = std::slice::from_ref(&*item);
                if check_columns_satisfy_exprs(
                    &column_exprs_post_aggr,
                    std::slice::from_ref(rebased),
                )
                .is_ok()
                    || !find_aggregate_exprs(written).is_empty()
                    || !find_window_exprs(written).is_empty()
                {
                    continue;
                }
                let mut bound = item.clone().unalias();
                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_ungrouped_select_item(bound, input.schema())? {
                        crate::planner::PlannerResult::Planned(aggregate) => {
                            let (qualifier, name) = item.qualified_name();
                            if !aggregates.contains(&aggregate) {
                                aggregates.push(aggregate.clone());
                            }
                            *item = aggregate.alias_qualified(qualifier, name);
                            read_through = true;
                            break;
                        }
                        crate::planner::PlannerResult::Original(original) => {
                            bound = original;
                        }
                    }
                }
            }
            if read_through {
                return self.aggregate(
                    input,
                    &items,
                    having_expr_opt,
                    qualify_expr_opt,
                    order_by_exprs,
                    distinct_on_exprs,
                    window_clause_exprs,
                    group_by_exprs,
                    &aggregates,
                );
            }
        }

        // finally, we have some validation that the re-written projection can be resolved
        // from the aggregate output columns
        check_columns_satisfy_exprs(&column_exprs_post_aggr, &select_exprs_post_aggr)?;

        // Rewrite the HAVING expression to use the columns produced by the
        // aggregation.
        let having_expr_post_aggr = if let Some(having_expr) = having_expr_opt {
            let having_expr_post_aggr = over_groups(having_expr)?;

            check_columns_satisfy_exprs(
                &column_exprs_post_aggr,
                std::slice::from_ref(&having_expr_post_aggr),
            )?;

            Some(having_expr_post_aggr)
        } else {
            None
        };

        // Rewrite the QUALIFY expression to use the columns produced by the
        // aggregation.
        let qualify_expr_post_aggr = if let Some(qualify_expr) = qualify_expr_opt {
            let qualify_expr_post_aggr = over_groups(qualify_expr)?;

            check_columns_satisfy_exprs(
                &column_exprs_post_aggr,
                std::slice::from_ref(&qualify_expr_post_aggr),
            )?;

            Some(qualify_expr_post_aggr)
        } else {
            None
        };

        // The WINDOW clause's keys read the grouped rows, as the window calls
        // that run over them do, whether or not any call does.
        let window_clause_post_aggr = window_clause_exprs
            .iter()
            .map(over_groups)
            .collect::<Result<Vec<Expr>>>()?;
        check_columns_satisfy_exprs(&column_exprs_post_aggr, &window_clause_post_aggr)?;

        // An ORDER BY or DISTINCT ON expression that matches an aliased SELECT
        // expression (ignoring the alias) reads the SELECT's output column, so
        // the expression is not computed twice.
        let output_alias_or = |rewritten_expr: Expr| {
            select_exprs_post_aggr
                .iter()
                .position(|select_expr| {
                    matches!(
                        select_expr,
                        Expr::Alias(alias) if alias.expr.as_ref() == &rewritten_expr
                    )
                })
                .map(|position| output_or_computed(&select_exprs_post_aggr, position))
                .unwrap_or(rewritten_expr)
        };

        // Rewrite the ORDER BY expressions to use the columns produced by the
        // aggregation.
        let order_by_post_aggr = order_by_exprs
            .iter()
            .map(|sort_expr| {
                let rewritten_expr = over_groups(&sort_expr.expr)?;
                Ok(sort_expr.with_expr(output_alias_or(rewritten_expr)))
            })
            .collect::<Result<Vec<SortExpr>>>()?;

        // Rewrite the DISTINCT ON expressions the same way.
        let distinct_on_post_aggr = distinct_on_exprs
            .iter()
            .map(|expr| over_groups(expr).map(&output_alias_or))
            .collect::<Result<Vec<Expr>>>()?;

        // ORDER BY and DISTINCT ON items may name a grouping column, an
        // aggregate, or an output column of the select list, which is what an
        // output name or position resolves to. An output column is named
        // exactly as the projection names it: an alias such as "Token" is
        // not an identifier to fold.
        let all_valid_exprs: Vec<Expr> = column_exprs_post_aggr
            .iter()
            .cloned()
            .chain(select_exprs_post_aggr.iter().map(|e| {
                let (relation, name) = e.qualified_name();
                Expr::Column(Column::new(relation, name))
            }))
            .collect();

        // ORDER BY reads the aggregated rows, so every column it names is
        // grouped or aggregated, with or without GROUP BY.
        let order_by_exprs_only: Vec<Expr> =
            order_by_post_aggr.iter().map(|s| s.expr.clone()).collect();
        check_columns_satisfy_exprs(&all_valid_exprs, &order_by_exprs_only)?;

        // DISTINCT ON groups the aggregated rows, so every column it names is
        // grouped or aggregated, with or without GROUP BY.
        check_columns_satisfy_exprs(&all_valid_exprs, &distinct_on_post_aggr)?;

        check_subqueries_read_groups(
            select_exprs_post_aggr
                .iter()
                .chain(&having_expr_post_aggr)
                .chain(&qualify_expr_post_aggr)
                .chain(&window_clause_post_aggr)
                .chain(&distinct_on_post_aggr)
                .chain(order_by_post_aggr.iter().map(|sort| &sort.expr)),
            input.schema(),
            plan.schema(),
        )?;

        Ok(AggregatePlanResult {
            plan,
            select_exprs: select_exprs_post_aggr,
            having_expr: having_expr_post_aggr,
            qualify_expr: qualify_expr_post_aggr,
            order_by_exprs: order_by_post_aggr,
            distinct_on_exprs: distinct_on_post_aggr,
            window_clause_exprs: window_clause_post_aggr,
        })
    }

    /// The name each output column of the select list goes by when ORDER BY,
    /// DISTINCT ON and GROUP BY resolve a bare name, aligned with the planned
    /// `select_exprs`; `None` for a column no name reaches. An alias or a
    /// column reference names its column, and an unaliased expression takes
    /// the name the provider's dialect gives it. A wildcard expands to a
    /// number of columns the written list does not show, so a list with one
    /// is named from its planned expressions alone, whose output is `schema`.
    ///
    /// The written alias is the name, not the planned expression's: a schema
    /// cannot hold two fields of one name, so planning renames the second of
    /// two columns aliased alike. Reading the planned name back would hide
    /// exactly the collision that makes a bare name ambiguous; the schema
    /// labels such a column with the name it was given.
    fn select_output_names(
        &self,
        projection: &[SelectItem],
        select_exprs: &[Expr],
        schema: &DFSchema,
    ) -> Vec<Option<String>> {
        let planned_name = |(position, planned): (usize, &Expr)| match planned {
            Expr::Alias(_) | Expr::Column(_) => schema
                .fields()
                .get(position)
                .map(|field| projection_output_name(field).to_owned()),
            _ => None,
        };
        let aligned = projection.len() == select_exprs.len()
            && projection.iter().all(|item| {
                matches!(
                    item,
                    SelectItem::UnnamedExpr(_) | SelectItem::ExprWithAlias { .. }
                )
            });
        if !aligned {
            return select_exprs.iter().enumerate().map(planned_name).collect();
        }
        projection
            .iter()
            .zip(select_exprs.iter().enumerate())
            .map(|(item, planned)| match item {
                SelectItem::UnnamedExpr(expr) => self
                    .context_provider
                    .implicit_output_column_name(expr)
                    .or_else(|| planned_name(planned)),
                SelectItem::ExprWithAlias { alias, .. } => {
                    Some(self.ident_normalizer.normalize(alias.clone()))
                }
                _ => planned_name(planned),
            })
            .collect()
    }

    /// PostgreSQL's reading of a bare name as an ORDER BY or DISTINCT ON item:
    /// the output column of that name, ahead of any input column. Each such
    /// item is rewritten to its output column's position.
    fn output_column_positions<'a>(
        &self,
        mut items: Cow<'a, [OrderByExpr]>,
        clause: &str,
        input_schema: &DFSchema,
        output_names: &[Option<String>],
        select_exprs: &[Expr],
    ) -> Result<Cow<'a, [OrderByExpr]>> {
        for index in 0..items.len() {
            let SQLExpr::Identifier(ident) = &items[index].expr else {
                continue;
            };
            let Some(position) = self.output_column_named(
                ident,
                clause,
                input_schema,
                output_names,
                select_exprs,
            )?
            else {
                continue;
            };
            let span = ident.span;
            items.to_mut()[index].expr = SQLExpr::Value(ValueWithSpan {
                value: Value::Number((position + 1).to_string(), false),
                span,
            });
        }
        Ok(items)
    }

    /// PostgreSQL's reading of a bare name as a GROUP BY item: an input column
    /// of that name first, and otherwise the position of the output column it
    /// names. `None` leaves the item to ordinary expression planning.
    fn group_by_output_column(
        &self,
        item: &SQLExpr,
        input_schema: &DFSchema,
        output_names: &[Option<String>],
        select_exprs: &[Expr],
    ) -> Result<Option<usize>> {
        let SQLExpr::Identifier(ident) = item else {
            return Ok(None);
        };
        let name = self.ident_normalizer.normalize(ident.clone());
        if input_schema.has_column_with_unqualified_name(&name) {
            return Ok(None);
        }
        self.output_column_named(
            ident,
            "GROUP BY",
            input_schema,
            output_names,
            select_exprs,
        )
    }

    /// The position of the output column a bare name names, or `None` when no
    /// output column has the name ([`one_output_column`]).
    fn output_column_named(
        &self,
        ident: &Ident,
        clause: &str,
        input_schema: &DFSchema,
        output_names: &[Option<String>],
        select_exprs: &[Expr],
    ) -> Result<Option<usize>> {
        let name = self.ident_normalizer.normalize(ident.clone());
        let positions = output_names
            .iter()
            .enumerate()
            .filter(|(_, output)| output.as_deref() == Some(name.as_str()))
            .map(|(position, _)| position);
        one_output_column(
            clause,
            &name,
            positions,
            select_exprs,
            &OutputNaming::new(self.context_provider, input_schema),
        )
    }

    /// Refuse an ORDER BY item of the set operation `body` that names several
    /// of its columns, `plan`'s: each is a column of its own, whatever
    /// expressions its inputs compute it from. The leftmost input names them,
    /// as it writes them where it lists its columns one by one, else as they
    /// are labelled in the plan.
    pub(crate) fn check_set_operation_names(
        &self,
        items: &[OrderByExpr],
        body: &SetExpr,
        plan: &LogicalPlan,
    ) -> Result<()> {
        let mut naming = body;
        let mut combines = false;
        let projection: &[SelectItem] = loop {
            match naming {
                SetExpr::Query(query) => naming = query.body.as_ref(),
                SetExpr::SetOperation { left, .. } => {
                    combines = true;
                    naming = left.as_ref();
                }
                SetExpr::Select(select) => break select.projection.as_slice(),
                _ => break &[],
            }
        };
        if !combines {
            return Ok(());
        }
        let columns = plan
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        let names = self.select_output_names(projection, &columns, plan.schema());
        for item in items {
            let mut written = &item.expr;
            while let SQLExpr::Nested(inner, _) = written {
                written = inner;
            }
            let SQLExpr::Identifier(ident) = written else {
                continue;
            };
            let name = self.ident_normalizer.normalize(ident.clone());
            if names
                .iter()
                .filter(|output| output.as_deref() == Some(name.as_str()))
                .count()
                > 1
            {
                return Err(ambiguous_output_column(
                    "ORDER BY",
                    &name,
                    self.context_provider.oracle_select_list_positions(),
                ));
            }
        }
        Ok(())
    }

    /// The select list of one query level as the host plans it, each item
    /// under the output name it was planned with: ORDER BY and DISTINCT ON
    /// already read the output columns by those names.
    fn target_list(
        &self,
        select_exprs: Vec<Expr>,
        schema: &DFSchema,
        resolve_unknowns: bool,
    ) -> Result<Vec<Expr>> {
        let names = select_exprs
            .iter()
            .map(Expr::qualified_name)
            .collect::<Vec<_>>();
        let planned = self.context_provider.plan_target_list(
            select_exprs,
            schema,
            resolve_unknowns,
        )?;
        if planned.len() != names.len() {
            return internal_err!(
                "the host planned {} select items for {}",
                planned.len(),
                names.len()
            );
        }
        Ok(planned
            .into_iter()
            .zip(names)
            .map(|(expr, (qualifier, name))| {
                if expr.qualified_name() == (qualifier.clone(), name.clone()) {
                    expr
                } else {
                    expr.alias_qualified(qualifier, name)
                }
            })
            .collect())
    }

    /// The windows a WINDOW clause defines, in order, each as written and
    /// with what it copies from an earlier window it names filled in.
    fn window_clause(
        &self,
        definitions: &[NamedWindowDefinition],
    ) -> Result<Vec<WindowClauseEntry>> {
        let mut windows: Vec<WindowClauseEntry> = Vec::with_capacity(definitions.len());
        for NamedWindowDefinition(name, window) in definitions {
            let name = self.ident_normalizer.normalize(name.clone());
            if windows.iter().any(|defined| defined.name == name) {
                return Err(sqlstate_datafusion_err(
                    "42P20",
                    format!("window \"{name}\" is already defined"),
                ));
            }
            let (written, window) = match window {
                NamedWindowExpr::NamedWindow(reference) => {
                    (None, self.named_window(reference, &windows)?.window.clone())
                }
                NamedWindowExpr::WindowSpec(spec) => {
                    (Some(spec.clone()), self.refine_window(spec, &windows)?)
                }
            };
            windows.push(WindowClauseEntry {
                name,
                written,
                window,
            });
        }
        Ok(windows)
    }

    /// The window `over` denotes among `windows`, and the entry of the
    /// WINDOW clause it names, as PostgreSQL's `transformWindowFuncCall`
    /// resolves it. `OVER w` names the window `w`. An OVER clause that
    /// writes exactly what an entry writes, its window name included, names
    /// that entry. Any other `OVER (w ...)` refines `w`, and an unnamed
    /// specification that matches no entry names none.
    pub(crate) fn resolve_window<'w>(
        &self,
        over: &'w WindowType,
        windows: &[WindowClauseEntry],
    ) -> Result<(Cow<'w, WindowSpec>, Option<WindowReference>)> {
        let spec = match over {
            WindowType::NamedWindow(reference) => {
                let entry = self.named_window(reference, windows)?;
                return Ok((
                    Cow::Owned(entry.window.clone()),
                    Some(WindowReference::Named(entry.name.clone())),
                ));
            }
            WindowType::WindowSpec(spec) => spec,
        };
        if let Some(entry) = windows
            .iter()
            .find(|entry| entry.written.as_ref() == Some(spec))
        {
            return Ok((
                Cow::Owned(entry.window.clone()),
                Some(WindowReference::Named(entry.name.clone())),
            ));
        }
        match &spec.window_name {
            None => Ok((Cow::Borrowed(spec), None)),
            Some(name) => Ok((
                Cow::Owned(self.refine_window(spec, windows)?),
                Some(WindowReference::Refines(
                    self.ident_normalizer.normalize(name.clone()),
                )),
            )),
        }
    }

    /// The entry of `windows` that `reference` names.
    fn named_window<'w>(
        &self,
        reference: &Ident,
        windows: &'w [WindowClauseEntry],
    ) -> Result<&'w WindowClauseEntry> {
        let name = self.ident_normalizer.normalize(reference.clone());
        windows
            .iter()
            .find(|entry| entry.name == name)
            .ok_or_else(|| {
                sqlstate_datafusion_err(
                    "42704",
                    format!("window \"{name}\" does not exist"),
                )
            })
    }

    /// The WINDOW clause entries `windows` as the plan keeps them: each
    /// window's keys bound over the rows of `plan`, which the query level's
    /// window calls read before grouping, with what the entry wrote told
    /// from what it copied.
    fn window_definitions(
        &self,
        windows: &[WindowClauseEntry],
        plan: &LogicalPlan,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<WindowDefinition>> {
        windows
            .iter()
            .map(|entry| {
                let (partition_by, mut order_by, frame) =
                    self.plan_window_spec(&entry.window, plan.schema(), planner_context)?;
                // A RANGE frame over no ORDER BY sorts by a key the planner
                // adds, which the window does not write.
                order_by.truncate(entry.window.order_by.len());
                let (base, order_copied) = match &entry.written {
                    Some(written) => (
                        written
                            .window_name
                            .as_ref()
                            .map(|base| self.ident_normalizer.normalize(base.clone())),
                        written.window_name.is_some()
                            && written.order_by.is_empty()
                            && !entry.window.order_by.is_empty(),
                    ),
                    None => (None, false),
                };
                Ok(WindowDefinition {
                    name: entry.name.clone(),
                    base,
                    partition_by: partition_by
                        .into_iter()
                        .map(|expr| normalize_col(expr, plan))
                        .collect::<Result<_>>()?,
                    order_by: order_by
                        .into_iter()
                        .map(|sort| {
                            let expr = normalize_col(sort.expr.clone(), plan)?;
                            Ok(sort.with_expr(expr))
                        })
                        .collect::<Result<_>>()?,
                    order_copied,
                    frame: entry.window.window_frame.is_some().then_some(frame),
                    frame_between: entry
                        .window
                        .window_frame
                        .as_ref()
                        .is_some_and(|frame| frame.end_bound.is_some()),
                })
            })
            .collect()
    }

    /// `spec` with the window it names, if it names one, copied in. The
    /// named window's PARTITION BY is inherited and may not be overridden;
    /// its ORDER BY is inherited when `spec` writes none, and may not be
    /// overridden either when it has one. A window with a frame clause
    /// cannot be copied, since the frame is the last part a window adds.
    fn refine_window(
        &self,
        spec: &WindowSpec,
        windows: &[WindowClauseEntry],
    ) -> Result<WindowSpec> {
        let Some(reference) = &spec.window_name else {
            return Ok(spec.clone());
        };
        let base = &self.named_window(reference, windows)?.window;
        let name = self.ident_normalizer.normalize(reference.clone());
        if !spec.partition_by.is_empty() {
            return Err(sqlstate_datafusion_err(
                "42P20",
                format!("cannot override PARTITION BY clause of window \"{name}\""),
            ));
        }
        if !spec.order_by.is_empty() && !base.order_by.is_empty() {
            return Err(sqlstate_datafusion_err(
                "42P20",
                format!("cannot override ORDER BY clause of window \"{name}\""),
            ));
        }
        if base.window_frame.is_some() {
            let message =
                format!("cannot copy window \"{name}\" because it has a frame clause");
            // `OVER (w)` that adds nothing to `w` means `OVER w`.
            let adds_nothing = spec.order_by.is_empty() && spec.window_frame.is_none();
            return Err(if adds_nothing {
                sqlstate_datafusion_err_with_hint(
                    "42P20",
                    message,
                    "Omit the parentheses in this OVER clause.",
                )
            } else {
                sqlstate_datafusion_err("42P20", message)
            });
        }
        Ok(WindowSpec {
            window_name: None,
            partition_by: base.partition_by.clone(),
            order_by: if spec.order_by.is_empty() {
                base.order_by.clone()
            } else {
                spec.order_by.clone()
            },
            window_frame: spec.window_frame.clone(),
        })
    }
}

/// Field metadata key that records, on every column a `(composite).*` select
/// item expands to, how many columns the item expands to. The select list no
/// longer shows where such an expansion ends once its member reads are
/// rewritten, and the names of result columns are assigned item by item.
const ROW_WILDCARD_WIDTH_METADATA_KEY: &str = "pg_row_wildcard_width";

/// `member`, one of the `width` columns a `(composite).*` item expands to,
/// carrying that width on its output field.
fn row_wildcard_member(member: Expr, width: usize) -> Expr {
    let mark = FieldMetadata::from(BTreeMap::from([(
        ROW_WILDCARD_WIDTH_METADATA_KEY.to_string(),
        width.to_string(),
    )]));
    match member {
        Expr::Alias(mut alias) => {
            let mut metadata = alias.metadata.take().unwrap_or_default();
            metadata.extend(mark);
            alias.metadata = Some(metadata);
            Expr::Alias(alias)
        }
        member => {
            let name = member.schema_name().to_string();
            member.alias_with_metadata(name, Some(mark))
        }
    }
}

/// Whether `expr` is an `unnest` of a struct, which expands to one output
/// column per field, each named after its field, and so takes no label of its
/// own.
fn unnests_struct(expr: &Expr, input_schema: &DFSchema) -> bool {
    let Expr::Unnest(unnest) = expr else {
        return false;
    };
    matches!(unnest.expr.get_type(input_schema), Ok(DataType::Struct(_)))
}

/// The relation of a select item that is `relation.*` inside parentheses.
fn parenthesized_relation_wildcard(expr: &SQLExpr) -> Option<&ObjectName> {
    match expr {
        SQLExpr::Nested(inner, _) => parenthesized_relation_wildcard(inner),
        SQLExpr::QualifiedWildcard(object_name, _) => Some(object_name),
        _ => None,
    }
}

/// Returns true if the expression recursively contains an `Expr::Unnest` expression
pub(crate) fn has_unnest_expr_recursively(expr: &Expr) -> bool {
    let mut has_unnest = false;
    let _ = expr.apply(|e| {
        if let Expr::Unnest(_) = e {
            has_unnest = true;
            Ok(TreeNodeRecursion::Stop)
        } else {
            Ok(TreeNodeRecursion::Continue)
        }
    });
    has_unnest
}

/// `expr` without the aliases that only name it. An alias that carries field
/// metadata is part of the expression it wraps: a host records on it how the
/// expression was written, which a reference to the select item keeps.
fn without_naming_aliases(expr: Expr) -> Expr {
    match expr {
        Expr::Alias(alias) if alias.metadata.is_none() => {
            without_naming_aliases(*alias.expr)
        }
        other => other,
    }
}

/// Bind an ORDER BY expression copied from a select-list SRF to the ordinary
/// output column produced after relational UNNEST expansion.
fn bind_unnest_order_by_to_output(
    plan: &LogicalPlan,
    select_exprs: &[Expr],
    order_by: Vec<SortExpr>,
) -> Result<Vec<SortExpr>> {
    if !select_exprs.iter().any(has_unnest_expr_recursively) {
        return Ok(order_by);
    }
    order_by
        .into_iter()
        .map(|sort| {
            let order_expr = sort.expr.clone().unalias();
            // ORDER BY aliases and ordinals are resolved against the
            // provisional select projection before relational UNNEST
            // expansion. Every provisional output column can acquire a
            // different qualifier when that expansion rebuilds the projection,
            // not only the SRF's own slot. Bind the typed output identity to
            // the same final slot. The identity is the qualifier and the name
            // together: `a.id` and `b.id`, or `t.id` and an SRF aliased `id`,
            // are different output columns.
            if let Expr::Column(order_column) = &order_expr
                && let Some(output_index) = select_exprs.iter().position(|select_expr| {
                    let (qualifier, name) = select_expr.qualified_name();
                    qualifier == order_column.relation && name == order_column.name
                })
            {
                return Ok(sort.with_expr(unnest_output_column(plan, output_index)));
            }
            // Any other item reads the output column of each select
            // expression it repeats.
            let rebound =
                rebind_to_unnest_output(order_expr.clone(), select_exprs, &[], plan)?;
            Ok(if rebound == order_expr {
                sort
            } else {
                sort.with_expr(rebound)
            })
        })
        .collect()
}

/// The item of a select list that `expr` of its projection stands for: without
/// the name the projection tells it from an earlier item of its own name by.
fn as_listed(expr: &Expr) -> &Expr {
    match expr {
        Expr::Alias(Alias {
            expr,
            metadata: Some(metadata),
            ..
        }) if metadata
            .inner()
            .contains_key(DEDUPLICATED_OUTPUT_NAME_METADATA_KEY) =>
        {
            expr.as_ref()
        }
        expr => expr,
    }
}

/// The `index`-th output column of `plan`, as a column reference.
fn unnest_output_column(plan: &LogicalPlan, index: usize) -> Expr {
    Expr::Column(Column::from(plan.schema().qualified_field(index)))
}

/// How a sort key reads the item at `position` of the select list `items`: as
/// the output column of its name, or, where another item has the name too, as
/// what the item computes.
fn output_or_computed(items: &[Expr], position: usize) -> Expr {
    let name = items[position].qualified_name();
    let repeated = items
        .iter()
        .enumerate()
        .any(|(other, item)| other != position && item.qualified_name() == name);
    if repeated {
        items[position].clone().unalias()
    } else {
        Expr::Column(Column::new(name.0, name.1))
    }
}

/// [`without_naming_aliases`] of a borrowed expression.
fn beneath_naming_aliases(mut expr: &Expr) -> &Expr {
    while let Expr::Alias(Alias {
        expr: named,
        metadata: None,
        ..
    }) = expr
    {
        expr = named.as_ref();
    }
    expr
}

/// The sort keys `order_by` over the output of `plan`, whose select list is
/// `select_exprs`: a key that writes a select item again is that item's output
/// column, as PostgreSQL reads it. Under DISTINCT the rows the key would be
/// computed from are gone, a column of theirs included, and a subquery is
/// evaluated once for the item and its key. Every other key stays an
/// expression, which an order the rows already have can answer.
fn keys_as_output_columns(
    plan: &LogicalPlan,
    select_exprs: &[Expr],
    order_by: Vec<SortExpr>,
    distinct: bool,
) -> Result<Vec<SortExpr>> {
    if select_exprs.iter().any(has_unnest_expr_recursively) {
        return Ok(order_by);
    }
    order_by
        .into_iter()
        .map(|sort| {
            let key = beneath_naming_aliases(&sort.expr);
            let reads_output = match key {
                Expr::Column(column) => !distinct || plan.schema().has_column(column),
                key => !(distinct || key.exists(|node| Ok(node.subquery().is_some()))?),
            };
            if reads_output {
                return Ok(sort);
            }
            let item = select_exprs
                .iter()
                .position(|item| beneath_naming_aliases(item) == key);
            Ok(match item {
                Some(index) => sort.with_expr(unnest_output_column(plan, index)),
                None => sort,
            })
        })
        .collect()
}

/// Rebind an expression over the rows an UNNEST expansion reads onto the
/// expansion's output: a subexpression equal to the `i`-th of `select_exprs`
/// reads output column `i`, one equal to the `k`-th of `carried` reads output
/// column `select_exprs.len() + k`. The outermost match wins, so
/// `(a + 1) * 2` reads the output of a select item `a + 1`.
fn rebind_to_unnest_output(
    expr: Expr,
    select_exprs: &[Expr],
    carried: &[Expr],
    plan: &LogicalPlan,
) -> Result<Expr> {
    let slots = select_exprs
        .iter()
        .chain(carried)
        .map(|slot| slot.clone().unalias())
        .collect::<Vec<_>>();
    expr.transform_down(|node| match slots.iter().position(|slot| *slot == node) {
        Some(index) => Ok(Transformed::new(
            unnest_output_column(plan, index),
            true,
            TreeNodeRecursion::Jump,
        )),
        None => Ok(Transformed::no(node)),
    })
    .data()
}

/// Record in `carried` what `expr` reads below an UNNEST expansion beyond the
/// select items `select_exprs` it computes, each once, in first-seen order. A
/// subexpression equal to a select item reads that item. A DISTINCT ON or
/// ORDER BY key (`is_key`) holding a set-returning function of its own is
/// computed whole, as PostgreSQL computes it as a hidden select item; any
/// other expression passes the columns it reads through.
fn carry_unnest_inputs(
    expr: &Expr,
    select_exprs: &[Expr],
    is_key: bool,
    carried: &mut Vec<Expr>,
) {
    let slots = select_exprs
        .iter()
        .map(|slot| slot.clone().unalias())
        .collect::<Vec<_>>();
    let expr = expr.clone().unalias();
    if is_key && has_unnest_expr_recursively(&expr) {
        if !slots.contains(&expr) && !carried.contains(&expr) {
            carried.push(expr);
        }
        return;
    }
    let _ = expr.apply(|node| {
        if slots.contains(node) {
            return Ok(TreeNodeRecursion::Jump);
        }
        if matches!(node, Expr::Column(_)) && !carried.contains(node) {
            carried.push(node.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    });
}
