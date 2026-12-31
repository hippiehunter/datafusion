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

//!  [`TreeNode`] based visiting and rewriting for [`LogicalPlan`]s
//!
//! Visiting (read only) APIs
//! * [`LogicalPlan::visit`]: recursively visit the node and all of its inputs
//! * [`LogicalPlan::visit_with_subqueries`]: recursively visit the node and all of its inputs, including subqueries
//! * [`LogicalPlan::apply_children`]: recursively visit all inputs of this node
//! * [`LogicalPlan::apply_expressions`]: (non recursively) visit all expressions of this node
//! * [`LogicalPlan::apply_subqueries`]: (non recursively) visit all subqueries of this node
//! * [`LogicalPlan::apply_with_subqueries`]: recursively visit all inputs and embedded subqueries.
//!
//! Rewriting (update) APIs:
//! * [`LogicalPlan::exists`]: search for an expression in a plan
//! * [`LogicalPlan::rewrite`]: recursively rewrite the node and all of its inputs
//! * [`LogicalPlan::map_children`]: recursively rewrite all inputs of this node
//! * [`LogicalPlan::map_expressions`]: (non recursively) visit all expressions of this node
//! * [`LogicalPlan::map_subqueries`]: (non recursively) rewrite all subqueries of this node
//! * [`LogicalPlan::rewrite_with_subqueries`]: recursively rewrite the node and all of its inputs, including subqueries
//!
//! (Re)creation APIs (these require substantial cloning and thus are slow):
//! * [`LogicalPlan::with_new_exprs`]: Create a new plan with different expressions
//! * [`LogicalPlan::expressions`]: Return a copy of the plan's expressions

use crate::{
    Aggregate, Analyze, CreateMemoryTable, CreateView, DdlStatement, Distinct,
    DistinctOn, DmlStatement, Explain, Expr, Extension, Filter, Join, Limit, LogicalPlan,
    Merge, MergeAction, MergeInsertKind, Partitioning, Projection, RecursiveQuery,
    Repartition, Sort, Subquery, SubqueryAlias, TableScan, Union, Unnest,
    UserDefinedLogicalNode, Values, Window,
    dml::{CopyFrom, CopyTo},
    logical_plan::plan::{GraphTable, JsonTable},
};
use datafusion_common::tree_node::TreeNodeRefContainer;

use std::collections::HashSet;
use std::sync::Arc;

use crate::ExprSchemable;
use crate::expr::{AllExpr, AnyExpr, Exists, InSubquery, QuantifiedSource};
use crate::expr_rewriter::NamePreserver;
use datafusion_common::descent::check_descent;
use datafusion_common::tree_node::{
    Transformed, TreeNode, TreeNodeContainer, TreeNodeIterator, TreeNodeRecursion,
    TreeNodeRewriter, TreeNodeVisitor,
};
use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err};

type LogicalPlanApply<'a> =
    dyn for<'plan> FnMut(&'plan LogicalPlan) -> Result<TreeNodeRecursion> + 'a;
type LogicalPlanTransform<'a> =
    dyn FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>> + 'a;

impl TreeNode for LogicalPlan {
    fn apply_children<'n, F: FnMut(&'n Self) -> Result<TreeNodeRecursion>>(
        &'n self,
        f: F,
    ) -> Result<TreeNodeRecursion> {
        self.inputs().apply_ref_elements(f)
    }

    /// Applies `f` to each child (input) of this plan node, rewriting them *in place.*
    ///
    /// # Notes
    ///
    /// Inputs include ONLY direct children, not embedded `LogicalPlan`s for
    /// subqueries, for example such as are in [`Expr::Exists`].
    ///
    /// [`Expr::Exists`]: crate::Expr::Exists
    fn map_children<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        Ok(match self {
            LogicalPlan::Projection(Projection {
                expr,
                input,
                schema,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Projection(Projection {
                    expr,
                    input,
                    schema,
                })
            }),
            LogicalPlan::Filter(Filter { predicate, input }) => input
                .map_elements(f)?
                .update_data(|input| LogicalPlan::Filter(Filter { predicate, input })),
            LogicalPlan::Repartition(Repartition {
                input,
                partitioning_scheme,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Repartition(Repartition {
                    input,
                    partitioning_scheme,
                })
            }),
            LogicalPlan::Window(Window {
                input,
                window_expr,
                schema,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Window(Window {
                    input,
                    window_expr,
                    schema,
                })
            }),
            LogicalPlan::Aggregate(Aggregate {
                input,
                group_expr,
                aggr_expr,
                dependents,
                schema,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Aggregate(Aggregate {
                    input,
                    group_expr,
                    aggr_expr,
                    dependents,
                    schema,
                })
            }),
            LogicalPlan::Sort(Sort { expr, input, fetch }) => input
                .map_elements(f)?
                .update_data(|input| LogicalPlan::Sort(Sort { expr, input, fetch })),
            LogicalPlan::Join(Join {
                left,
                right,
                on,
                filter,
                join_type,
                join_constraint,
                schema,
                null_equality,
            }) => (left, right).map_elements(f)?.update_data(|(left, right)| {
                LogicalPlan::Join(Join {
                    left,
                    right,
                    on,
                    filter,
                    join_type,
                    join_constraint,
                    schema,
                    null_equality,
                })
            }),
            LogicalPlan::Limit(Limit {
                skip,
                fetch,
                with_ties,
                approximate,
                input,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Limit(Limit {
                    skip,
                    fetch,
                    with_ties,
                    approximate,
                    input,
                })
            }),
            LogicalPlan::Subquery(Subquery {
                subquery,
                outer_ref_columns,
                spans,
            }) => subquery.map_elements(f)?.update_data(|subquery| {
                LogicalPlan::Subquery(Subquery {
                    subquery,
                    outer_ref_columns,
                    spans,
                })
            }),
            LogicalPlan::SubqueryAlias(SubqueryAlias {
                input,
                alias,
                schema,
                ambiguous_columns,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::SubqueryAlias(SubqueryAlias {
                    input,
                    alias,
                    schema,
                    ambiguous_columns,
                })
            }),
            LogicalPlan::Extension(extension) => rewrite_extension_inputs(extension, f)?
                .update_data(LogicalPlan::Extension),
            LogicalPlan::Union(Union { inputs, schema }) => inputs
                .map_elements(f)?
                .update_data(|inputs| LogicalPlan::Union(Union { inputs, schema })),
            LogicalPlan::Distinct(distinct) => match distinct {
                Distinct::All(input) => input.map_elements(f)?.update_data(Distinct::All),
                Distinct::On(DistinctOn {
                    on_expr,
                    select_expr,
                    sort_expr,
                    input,
                    schema,
                }) => input.map_elements(f)?.update_data(|input| {
                    Distinct::On(DistinctOn {
                        on_expr,
                        select_expr,
                        sort_expr,
                        input,
                        schema,
                    })
                }),
            }
            .update_data(LogicalPlan::Distinct),
            LogicalPlan::Explain(Explain {
                verbose,
                explain_format: format,
                plan,
                stringified_plans,
                schema,
                logical_optimization_succeeded,
            }) => plan.map_elements(f)?.update_data(|plan| {
                LogicalPlan::Explain(Explain {
                    verbose,
                    explain_format: format,
                    plan,
                    stringified_plans,
                    schema,
                    logical_optimization_succeeded,
                })
            }),
            LogicalPlan::Analyze(Analyze {
                verbose,
                input,
                schema,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Analyze(Analyze {
                    verbose,
                    input,
                    schema,
                })
            }),
            LogicalPlan::Dml(DmlStatement {
                table_name,
                target,
                op,
                input,
                output_schema,
                target_columns,
                named_columns,
                returning_columns,
                returning_exprs,
                returning_context,
                overriding_system_value,
                check_options,
                target_select_rights,
                target_read_columns,
                carried,
                storage_maintenance,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Dml(DmlStatement {
                    table_name,
                    target,
                    op,
                    input,
                    output_schema,
                    target_columns,
                    named_columns,
                    returning_columns,
                    returning_exprs,
                    returning_context,
                    overriding_system_value,
                    check_options,
                    target_select_rights,
                    target_read_columns,
                    carried,
                    storage_maintenance,
                })
            }),
            LogicalPlan::Merge(Merge {
                target_table,
                input,
                target_width,
                on,
                clauses,
                returning_columns,
                returning_exprs,
                returning_context,
                output_schema,
                target_select_rights,
                target_read_columns,
                check_options,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Merge(Merge {
                    target_table,
                    input,
                    target_width,
                    on,
                    clauses,
                    returning_columns,
                    returning_exprs,
                    returning_context,
                    output_schema,
                    target_select_rights,
                    target_read_columns,
                    check_options,
                })
            }),
            LogicalPlan::CopyFrom(CopyFrom {
                table_name,
                source_url,
                columns,
                file_type,
                options,
                output_schema,
            }) => Transformed::no(LogicalPlan::CopyFrom(CopyFrom {
                table_name,
                source_url,
                columns,
                file_type,
                options,
                output_schema,
            })),
            LogicalPlan::Copy(CopyTo {
                input,
                output_url,
                partition_by,
                file_type,
                options,
                output_schema,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Copy(CopyTo {
                    input,
                    output_url,
                    partition_by,
                    file_type,
                    options,
                    output_schema,
                })
            }),
            LogicalPlan::Ddl(ddl) => {
                match ddl {
                    DdlStatement::CreateMemoryTable(CreateMemoryTable {
                        spec,
                        input,
                    }) => input.map_elements(f)?.update_data(|input| {
                        DdlStatement::CreateMemoryTable(CreateMemoryTable { spec, input })
                    }),
                    DdlStatement::CreateView(CreateView { spec, input }) => {
                        input.map_elements(f)?.update_data(|input| {
                            DdlStatement::CreateView(CreateView { spec, input })
                        })
                    }
                    // no inputs in these statements
                    DdlStatement::CreateExternalTable(_)
                    | DdlStatement::CreateIndex(_) => Transformed::no(ddl),
                }
                .update_data(LogicalPlan::Ddl)
            }
            LogicalPlan::Unnest(Unnest {
                input,
                exec_columns: input_columns,
                list_type_columns,
                struct_type_columns,
                dependency_indices,
                schema,
                options,
            }) => input.map_elements(f)?.update_data(|input| {
                LogicalPlan::Unnest(Unnest {
                    input,
                    exec_columns: input_columns,
                    list_type_columns,
                    struct_type_columns,
                    dependency_indices,
                    schema,
                    options,
                })
            }),
            LogicalPlan::RecursiveQuery(RecursiveQuery {
                name,
                static_term,
                recursive_term,
                is_distinct,
                schema,
            }) => (static_term, recursive_term).map_elements(f)?.update_data(
                |(static_term, recursive_term)| {
                    LogicalPlan::RecursiveQuery(RecursiveQuery {
                        name,
                        static_term,
                        recursive_term,
                        is_distinct,
                        schema,
                    })
                },
            ),
            // plans without inputs
            LogicalPlan::TableScan { .. }
            | LogicalPlan::EmptyRelation { .. }
            | LogicalPlan::Values { .. }
            | LogicalPlan::DescribeTable(_)
            | LogicalPlan::JsonTable(_)
            | LogicalPlan::GraphTable(_) => Transformed::no(self),
        })
    }
}

/// Rewrites all inputs for an Extension node "in place"
/// (it currently has to copy values because there are no APIs for in place modification)
///
/// Should be removed when we have an API for in place modifications of the
/// extension to avoid these copies
fn rewrite_extension_inputs<F: FnMut(LogicalPlan) -> Result<Transformed<LogicalPlan>>>(
    extension: Extension,
    f: F,
) -> Result<Transformed<Extension>> {
    let Extension { node } = extension;

    node.inputs()
        .into_iter()
        .cloned()
        .map_until_stop_and_collect(f)?
        .map_data(|new_inputs| {
            let exprs = node.expressions();
            Ok(Extension {
                node: node.with_exprs_and_inputs(exprs, new_inputs)?,
            })
        })
}

/// The queries that a walk looking for something in a plan has entered.
///
/// Each read of a WITH query holds the whole query, as one node that the reads
/// share. A chain of queries that each read the one before twice has a path to
/// the first for every choice of reads, so a walk along all paths does not
/// end; and a walk that borrows the plan does not ask
/// [`check_descent`] and cannot be stopped. One path to each query finds what
/// there is.
#[derive(Debug, Default)]
pub struct EnteredQueries(HashSet<*const LogicalPlan>);

impl EnteredQueries {
    /// How a walk that has looked at `node` goes on: below an alias only where
    /// it has not been below another alias of the same query.
    pub fn below(&mut self, node: &LogicalPlan) -> TreeNodeRecursion {
        match node {
            LogicalPlan::SubqueryAlias(alias)
                if !self.0.insert(Arc::as_ptr(&alias.input)) =>
            {
                TreeNodeRecursion::Jump
            }
            _ => TreeNodeRecursion::Continue,
        }
    }
}

/// This macro is used to determine continuation during combined transforming
/// traversals.
macro_rules! handle_transform_recursion {
    ($F_DOWN:expr, $F_CHILD:expr, $F_UP:expr) => {{
        $F_DOWN?
            .transform_children(|n| {
                n.map_subqueries($F_CHILD)?
                    .transform_sibling(|n| n.map_children($F_CHILD))
            })?
            .transform_parent($F_UP)
    }};
}

// Keep recursive plan traversal out of the generic public entry points below.
// `LogicalPlan::map_children` is a large match and subquery traversal also walks
// the expressions attached to every node. Making these functions generic over
// the caller's closure emits that complete recursion once per analyzer rule.
// Erasing only the callback keeps the traversal monomorphic while preserving
// the allocation-free API and the closure's captured state.
#[inline(never)]
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn apply_with_subqueries_impl(
    node: &LogicalPlan,
    f: &mut LogicalPlanApply<'_>,
) -> Result<TreeNodeRecursion> {
    f(node)?.visit_children(|| {
        node.apply_subqueries(|child| apply_with_subqueries_impl(child, f))?
            .visit_sibling(|| {
                node.apply_children(|child| apply_with_subqueries_impl(child, f))
            })
    })
}

#[inline(never)]
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn transform_down_with_subqueries_impl(
    node: LogicalPlan,
    f: &mut LogicalPlanTransform<'_>,
) -> Result<Transformed<LogicalPlan>> {
    check_descent()?;
    f(node)?.transform_children(|node| {
        node.map_subqueries(|child| transform_down_with_subqueries_impl(child, f))?
            .transform_sibling(|node| {
                node.map_children(|child| transform_down_with_subqueries_impl(child, f))
            })
    })
}

#[inline(never)]
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn transform_up_with_subqueries_impl(
    node: LogicalPlan,
    f: &mut LogicalPlanTransform<'_>,
) -> Result<Transformed<LogicalPlan>> {
    check_descent()?;
    node.map_subqueries(|child| transform_up_with_subqueries_impl(child, f))?
        .transform_sibling(|node| {
            node.map_children(|child| transform_up_with_subqueries_impl(child, f))
        })?
        .transform_parent(f)
}

#[inline(never)]
#[cfg_attr(feature = "recursive_protection", recursive::recursive)]
fn transform_down_up_with_subqueries_impl(
    node: LogicalPlan,
    f_down: &mut LogicalPlanTransform<'_>,
    f_up: &mut LogicalPlanTransform<'_>,
) -> Result<Transformed<LogicalPlan>> {
    check_descent()?;
    handle_transform_recursion!(
        f_down(node),
        |child| transform_down_up_with_subqueries_impl(child, f_down, f_up),
        f_up
    )
}

impl LogicalPlan {
    /// Calls `f` on all expressions in the current `LogicalPlan` node.
    ///
    /// # Notes
    /// * Similar to [`TreeNode::apply`] but for this node's expressions.
    /// * Does not include expressions in input `LogicalPlan` nodes
    /// * Visits only the top level expressions (Does not recurse into each expression)
    pub fn apply_expressions<F: FnMut(&Expr) -> Result<TreeNodeRecursion>>(
        &self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        match self {
            LogicalPlan::Projection(Projection { expr, .. }) => expr.apply_elements(f),
            LogicalPlan::Values(Values { values, .. }) => values.apply_elements(f),
            LogicalPlan::Filter(Filter { predicate, .. }) => f(predicate),
            LogicalPlan::Repartition(Repartition {
                partitioning_scheme,
                ..
            }) => match partitioning_scheme {
                Partitioning::Hash(expr, _) | Partitioning::DistributeBy(expr) => {
                    expr.apply_elements(f)
                }
                Partitioning::RoundRobinBatch(_) => Ok(TreeNodeRecursion::Continue),
            },
            LogicalPlan::Window(Window { window_expr, .. }) => {
                window_expr.apply_elements(f)
            }
            LogicalPlan::Aggregate(Aggregate {
                group_expr,
                aggr_expr,
                dependents,
                ..
            }) => (group_expr, aggr_expr, dependents).apply_ref_elements(f),
            // There are two part of expression for join, equijoin(on) and non-equijoin(filter).
            // 1. the first part is `on.len()` equijoin expressions, and the struct of each expr is `left-on = right-on`.
            // 2. the second part is non-equijoin(filter).
            LogicalPlan::Join(Join { on, filter, .. }) => {
                (on, filter).apply_ref_elements(f)
            }
            LogicalPlan::Sort(Sort { expr, .. }) => expr.apply_elements(f),
            LogicalPlan::Extension(extension) => {
                // would be nice to avoid this copy -- maybe can
                // update extension to just observer Exprs
                extension.node.expressions().apply_elements(f)
            }
            LogicalPlan::TableScan(TableScan {
                filters, version, ..
            }) => (filters, version).apply_ref_elements(f),
            LogicalPlan::Unnest(unnest) => {
                let exprs = unnest
                    .exec_columns
                    .iter()
                    .cloned()
                    .map(Expr::Column)
                    .collect::<Vec<_>>();
                exprs.apply_elements(f)
            }
            LogicalPlan::Distinct(Distinct::On(DistinctOn {
                on_expr,
                select_expr,
                sort_expr,
                ..
            })) => (on_expr, select_expr, sort_expr).apply_ref_elements(f),
            LogicalPlan::Limit(Limit { skip, fetch, .. }) => {
                (skip, fetch).apply_ref_elements(f)
            }
            LogicalPlan::Merge(merge) => {
                f(&merge.on)?;
                for clause in &merge.clauses {
                    if let Some(predicate) = &clause.predicate {
                        f(predicate)?;
                    }
                    match &clause.action {
                        MergeAction::Insert(insert) => {
                            if let MergeInsertKind::Values(rows) = &insert.kind {
                                for row in rows {
                                    for value in row {
                                        f(value)?;
                                    }
                                }
                            }
                            if let Some(predicate) = &insert.insert_predicate {
                                f(predicate)?;
                            }
                        }
                        MergeAction::Update(update) => {
                            for assignment in &update.assignments {
                                f(&assignment.value)?;
                            }
                            if let Some(predicate) = &update.update_predicate {
                                f(predicate)?;
                            }
                            if let Some(predicate) = &update.delete_predicate {
                                f(predicate)?;
                            }
                        }
                        MergeAction::Delete => {}
                        MergeAction::DoNothing => {}
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            }
            LogicalPlan::Dml(dml) => dml
                .check_options
                .iter()
                .apply_until_stop(|check| f(check.predicate.expression())),
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
                spec,
                ..
            })) => spec.expressions().apply_ref_elements(f),
            LogicalPlan::JsonTable(JsonTable {
                json_expr, passing, ..
            }) => {
                f(json_expr)?;
                f(passing)?;
                Ok(TreeNodeRecursion::Continue)
            }
            LogicalPlan::GraphTable(GraphTable {
                where_clause,
                columns,
                ..
            }) => {
                // Apply to the where clause if present
                if let Some(where_expr) = where_clause {
                    f(where_expr)?;
                }
                // Apply to column expressions
                for col in columns {
                    f(&col.expr)?;
                }
                Ok(TreeNodeRecursion::Continue)
            }
            // plans without expressions
            LogicalPlan::EmptyRelation(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Distinct(Distinct::All(_))
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::CopyFrom(_)
            | LogicalPlan::DescribeTable(_) => Ok(TreeNodeRecursion::Continue),
        }
    }

    /// Rewrites all expressions in the current `LogicalPlan` node using `f`.
    ///
    /// Returns the current node.
    ///
    /// # Notes
    /// * Similar to [`TreeNode::map_children`] but for this node's expressions.
    /// * Visits only the top level expressions (Does not recurse into each expression)
    pub fn map_expressions<F: FnMut(Expr) -> Result<Transformed<Expr>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        Ok(match self {
            LogicalPlan::Projection(Projection {
                expr,
                input,
                schema,
            }) => expr.map_elements(f)?.update_data(|expr| {
                LogicalPlan::Projection(Projection {
                    expr,
                    input,
                    schema,
                })
            }),
            LogicalPlan::Values(Values { schema, values }) => values
                .map_elements(f)?
                .update_data(|values| LogicalPlan::Values(Values { schema, values })),
            LogicalPlan::Filter(Filter { predicate, input }) => f(predicate)?
                .update_data(|predicate| {
                    LogicalPlan::Filter(Filter { predicate, input })
                }),
            LogicalPlan::Repartition(Repartition {
                input,
                partitioning_scheme,
            }) => match partitioning_scheme {
                Partitioning::Hash(expr, usize) => expr
                    .map_elements(f)?
                    .update_data(|expr| Partitioning::Hash(expr, usize)),
                Partitioning::DistributeBy(expr) => expr
                    .map_elements(f)?
                    .update_data(Partitioning::DistributeBy),
                Partitioning::RoundRobinBatch(_) => Transformed::no(partitioning_scheme),
            }
            .update_data(|partitioning_scheme| {
                LogicalPlan::Repartition(Repartition {
                    input,
                    partitioning_scheme,
                })
            }),
            LogicalPlan::Window(Window {
                input,
                window_expr,
                schema,
            }) => window_expr.map_elements(f)?.update_data(|window_expr| {
                LogicalPlan::Window(Window {
                    input,
                    window_expr,
                    schema,
                })
            }),
            LogicalPlan::Aggregate(Aggregate {
                input,
                group_expr,
                aggr_expr,
                dependents,
                schema,
            }) => (group_expr, aggr_expr, dependents)
                .map_elements(f)?
                .update_data(|(group_expr, aggr_expr, dependents)| {
                    LogicalPlan::Aggregate(Aggregate {
                        input,
                        group_expr,
                        aggr_expr,
                        dependents,
                        schema,
                    })
                }),

            // There are two part of expression for join, equijoin(on) and non-equijoin(filter).
            // 1. the first part is `on.len()` equijoin expressions, and the struct of each expr is `left-on = right-on`.
            // 2. the second part is non-equijoin(filter).
            LogicalPlan::Join(Join {
                left,
                right,
                on,
                filter,
                join_type,
                join_constraint,
                schema,
                null_equality,
            }) => (on, filter).map_elements(f)?.update_data(|(on, filter)| {
                LogicalPlan::Join(Join {
                    left,
                    right,
                    on,
                    filter,
                    join_type,
                    join_constraint,
                    schema,
                    null_equality,
                })
            }),
            LogicalPlan::Sort(Sort { expr, input, fetch }) => expr
                .map_elements(f)?
                .update_data(|expr| LogicalPlan::Sort(Sort { expr, input, fetch })),
            LogicalPlan::Extension(Extension { node }) => {
                // would be nice to avoid this copy -- maybe can
                // update extension to just observer Exprs
                let exprs = node.expressions().map_elements(f)?;
                let plan = LogicalPlan::Extension(Extension {
                    node: UserDefinedLogicalNode::with_exprs_and_inputs(
                        node.as_ref(),
                        exprs.data,
                        node.inputs().into_iter().cloned().collect::<Vec<_>>(),
                    )?,
                });
                Transformed::new(plan, exprs.transformed, exprs.tnr)
            }
            LogicalPlan::TableScan(TableScan {
                table_name,
                source,
                projection,
                projected_schema,
                filters,
                fetch,
                row_lock,
                only,
                result_relation,
                version,
                staleness,
            }) => (filters, version).map_elements(f)?.update_data(|(filters, version)| {
                LogicalPlan::TableScan(TableScan {
                    table_name,
                    source,
                    projection,
                    projected_schema,
                    filters,
                    fetch,
                    row_lock,
                    only,
                    result_relation,
                    version,
                    staleness,
                })
            }),
            LogicalPlan::Distinct(Distinct::On(DistinctOn {
                on_expr,
                select_expr,
                sort_expr,
                input,
                schema,
            })) => (on_expr, select_expr, sort_expr)
                .map_elements(f)?
                .update_data(|(on_expr, select_expr, sort_expr)| {
                    LogicalPlan::Distinct(Distinct::On(DistinctOn {
                        on_expr,
                        select_expr,
                        sort_expr,
                        input,
                        schema,
                    }))
                }),
            LogicalPlan::Limit(Limit {
                skip,
                fetch,
                with_ties,
                approximate,
                input,
            }) => (skip, fetch).map_elements(f)?.update_data(|(skip, fetch)| {
                LogicalPlan::Limit(Limit {
                    skip,
                    fetch,
                    with_ties,
                    approximate,
                    input,
                })
            }),
            LogicalPlan::Merge(merge) => {
                let exprs = LogicalPlan::Merge(merge.clone()).expressions();
                let exprs = exprs.map_elements(f)?;
                let inputs = vec![merge.input.as_ref().clone()];
                let plan =
                    LogicalPlan::Merge(merge).with_new_exprs(exprs.data, inputs)?;
                Transformed::new(plan, exprs.transformed, exprs.tnr)
            }
            LogicalPlan::Dml(mut dml) => std::mem::take(&mut dml.check_options)
                .into_iter()
                .map_until_stop_and_collect(|check| check.map_predicate(&mut f))?
                .update_data(|check_options| {
                    dml.check_options = check_options;
                    LogicalPlan::Dml(dml)
                }),
            LogicalPlan::JsonTable(jt) => {
                let exprs = LogicalPlan::JsonTable(jt.clone()).expressions();
                let exprs = exprs.map_elements(f)?;
                let plan =
                    LogicalPlan::JsonTable(jt).with_new_exprs(exprs.data, vec![])?;
                Transformed::new(plan, exprs.transformed, exprs.tnr)
            }
            LogicalPlan::GraphTable(gt) => {
                let exprs = LogicalPlan::GraphTable(gt.clone()).expressions();
                let exprs = exprs.map_elements(f)?;
                let plan =
                    LogicalPlan::GraphTable(gt).with_new_exprs(exprs.data, vec![])?;
                Transformed::new(plan, exprs.transformed, exprs.tnr)
            }
            LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
                spec,
                input,
            })) => spec
                .expressions()
                .into_iter()
                .cloned()
                .collect::<Vec<_>>()
                .map_elements(f)?
                .map_data(|expressions| {
                    Ok(LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(
                        CreateMemoryTable {
                            spec: spec.with_new_expressions(expressions)?,
                            input,
                        },
                    )))
                })?,
            // plans without expressions
            LogicalPlan::EmptyRelation(_)
            | LogicalPlan::Unnest(_)
            | LogicalPlan::RecursiveQuery(_)
            | LogicalPlan::Subquery(_)
            | LogicalPlan::SubqueryAlias(_)
            | LogicalPlan::Analyze(_)
            | LogicalPlan::Explain(_)
            | LogicalPlan::Union(_)
            | LogicalPlan::Distinct(Distinct::All(_))
            | LogicalPlan::Ddl(_)
            | LogicalPlan::Copy(_)
            | LogicalPlan::CopyFrom(_)
            | LogicalPlan::DescribeTable(_) => Transformed::no(self),
        })
    }

    /// Calls `f` on each expression of this node that is evaluated over a row
    /// of its own rather than over the node's inputs, with that row's schema:
    /// a DML or MERGE `RETURNING` list (the row RETURNING reads, see
    /// [`DmlStatement::returning_eval_schema`]), and an ON CONFLICT DO UPDATE
    /// action's assignments and condition (the conflicting target row and
    /// `excluded`, see [`DmlStatement::conflict_update_scope`]).
    ///
    /// [`Self::apply_expressions`] and [`Self::map_expressions`] do not visit
    /// these: their callers read each expression against the node's input
    /// schema, which does not hold the columns these read.
    pub fn apply_scoped_expressions<
        F: FnMut(&Expr, &DFSchema) -> Result<TreeNodeRecursion>,
    >(
        &self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        let mut visit = |exprs: &mut dyn Iterator<Item = &Expr>, scope: &DFSchema| {
            for expr in exprs {
                if f(expr, scope)? == TreeNodeRecursion::Stop {
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        };
        match self {
            LogicalPlan::Dml(dml) => {
                if let Some(scope) = dml.conflict_update_scope()?
                    && let Some(update) = dml.conflict_update()
                    && visit(&mut update.expressions(), &scope)?
                        == TreeNodeRecursion::Stop
                {
                    return Ok(TreeNodeRecursion::Stop);
                }
                match &dml.returning_exprs {
                    Some(exprs) => {
                        let scope = dml.returning_eval_schema()?;
                        visit(&mut exprs.iter(), &scope)
                    }
                    None => Ok(TreeNodeRecursion::Continue),
                }
            }
            LogicalPlan::Merge(merge) => match &merge.returning_exprs {
                Some(exprs) => {
                    let scope = merge_returning_scope(merge)?;
                    visit(&mut exprs.iter(), &scope)
                }
                None => Ok(TreeNodeRecursion::Continue),
            },
            _ => Ok(TreeNodeRecursion::Continue),
        }
    }

    /// The expressions [`Self::apply_scoped_expressions`] visits, without the
    /// rows they are over.
    fn scoped_expressions(&self) -> Vec<&Expr> {
        let (update, returning) = match self {
            LogicalPlan::Dml(dml) => (dml.conflict_update(), &dml.returning_exprs),
            LogicalPlan::Merge(merge) => (None, &merge.returning_exprs),
            _ => return Vec::new(),
        };
        update
            .into_iter()
            .flat_map(|update| update.expressions())
            .chain(returning.iter().flatten())
            .collect()
    }

    /// Rewrites each expression [`Self::apply_scoped_expressions`] visits
    /// with `f`, against the same schema, until `f` stops. A rewritten
    /// `RETURNING` expression keeps its output name, and the node's output
    /// schema takes the type a rewrite gives one.
    pub fn map_scoped_expressions<
        F: FnMut(Expr, &DFSchema) -> Result<Transformed<Expr>>,
    >(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        match self {
            LogicalPlan::Dml(mut dml) => {
                let mut transformed = false;
                let mut tnr = TreeNodeRecursion::Continue;
                if let Some(scope) = dml.conflict_update_scope()? {
                    let mapped = dml.map_conflict_update(|expr| f(expr, &scope))?;
                    transformed = mapped.transformed;
                    tnr = mapped.tnr;
                    dml = mapped.data;
                }
                if tnr != TreeNodeRecursion::Stop && dml.returning_exprs.is_some() {
                    let scope = dml.returning_eval_schema()?;
                    let (changed, returning_tnr) = map_returning(
                        &mut dml.returning_exprs,
                        &mut dml.output_schema,
                        &scope,
                        &mut f,
                    )?;
                    transformed |= changed;
                    tnr = returning_tnr;
                }
                Ok(Transformed::new(LogicalPlan::Dml(dml), transformed, tnr))
            }
            LogicalPlan::Merge(mut merge) => {
                let scope = merge_returning_scope(&merge)?;
                let (transformed, tnr) = map_returning(
                    &mut merge.returning_exprs,
                    &mut merge.output_schema,
                    &scope,
                    &mut f,
                )?;
                Ok(Transformed::new(
                    LogicalPlan::Merge(merge),
                    transformed,
                    tnr,
                ))
            }
            other => Ok(Transformed::no(other)),
        }
    }

    /// Visits a plan similarly to [`Self::visit`], including subqueries that
    /// may appear in expressions such as `IN (SELECT ...)`.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    pub fn visit_with_subqueries<V: for<'n> TreeNodeVisitor<'n, Node = Self>>(
        &self,
        visitor: &mut V,
    ) -> Result<TreeNodeRecursion> {
        check_descent()?;
        visitor
            .f_down(self)?
            .visit_children(|| {
                self.apply_subqueries(|c| c.visit_with_subqueries(visitor))?
                    .visit_sibling(|| {
                        self.apply_children(|c| c.visit_with_subqueries(visitor))
                    })
            })?
            .visit_parent(|| visitor.f_up(self))
    }

    /// [`Self::visit_with_subqueries`] for `Display`, which cannot say why a
    /// statement ends: `to_string` panics on any error. The walk does not ask
    /// [`check_descent`]. It borrows the plan and takes less stack per level
    /// than the rewrites that made the plan and did ask.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    pub(crate) fn visit_to_display<V: for<'n> TreeNodeVisitor<'n, Node = Self>>(
        &self,
        visitor: &mut V,
    ) -> Result<TreeNodeRecursion> {
        visitor
            .f_down(self)?
            .visit_children(|| {
                self.apply_subqueries(|c| c.visit_to_display(visitor))?
                    .visit_sibling(|| {
                        self.apply_children(|c| c.visit_to_display(visitor))
                    })
            })?
            .visit_parent(|| visitor.f_up(self))
    }

    /// Similarly to [`Self::rewrite`], rewrites this node and its inputs using `f`,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    pub fn rewrite_with_subqueries<R: TreeNodeRewriter<Node = Self>>(
        self,
        rewriter: &mut R,
    ) -> Result<Transformed<Self>> {
        check_descent()?;
        handle_transform_recursion!(
            rewriter.f_down(self),
            |c| c.rewrite_with_subqueries(rewriter),
            |n| rewriter.f_up(n)
        )
    }

    /// Similarly to [`Self::apply`], calls `f` on this node and all its inputs,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    pub fn apply_with_subqueries<F: FnMut(&Self) -> Result<TreeNodeRecursion>>(
        &self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        apply_with_subqueries_impl(self, &mut f)
    }

    /// Similarly to [`Self::transform`], rewrites this node and its inputs using `f`,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    pub fn transform_with_subqueries<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        self.transform_up_with_subqueries(f)
    }

    /// Similarly to [`Self::transform_down`], rewrites this node and its inputs using `f`,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    pub fn transform_down_with_subqueries<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        transform_down_with_subqueries_impl(self, &mut f)
    }

    /// Similarly to [`Self::transform_up`], rewrites this node and its inputs using `f`,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    pub fn transform_up_with_subqueries<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        transform_up_with_subqueries_impl(self, &mut f)
    }

    /// Similarly to [`Self::transform_down`], rewrites this node and its inputs using `f`,
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    pub fn transform_down_up_with_subqueries<
        FD: FnMut(Self) -> Result<Transformed<Self>>,
        FU: FnMut(Self) -> Result<Transformed<Self>>,
    >(
        self,
        mut f_down: FD,
        mut f_up: FU,
    ) -> Result<Transformed<Self>> {
        transform_down_up_with_subqueries_impl(self, &mut f_down, &mut f_up)
    }

    /// Similarly to [`Self::apply`], calls `f` on  this node and its inputs
    /// including subqueries that may appear in expressions such as `IN (SELECT
    /// ...)`.
    ///
    /// The check options of a MERGE are over the row an action writes, and a
    /// `RETURNING` list and an ON CONFLICT DO UPDATE action are over a row of
    /// their own ([`Self::apply_scoped_expressions`]), while every expression
    /// [`Self::apply_expressions`] visits is over the rows of the node's
    /// inputs. They are no expressions of the node there, but the relations
    /// their subqueries read are read by the statement, so their subqueries
    /// are visited here: whatever has to know all of a statement's subqueries
    /// asks this.
    pub fn apply_subqueries<F: FnMut(&Self) -> Result<TreeNodeRecursion>>(
        &self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        let mut subqueries_of = |expr: &Expr| {
            expr.apply(|expr| match expr.subquery() {
                // use a synthetic plan so the collector sees a
                // LogicalPlan::Subquery (even though it is
                // actually a Subquery alias)
                Some(subquery) => f(&LogicalPlan::Subquery(subquery.clone())),
                None => Ok(TreeNodeRecursion::Continue),
            })
        };
        self.apply_expressions(&mut subqueries_of)?
            .visit_sibling(|| match self {
                LogicalPlan::Merge(merge) => merge
                    .check_options
                    .iter()
                    .apply_until_stop(|check| subqueries_of(check.predicate.expression())),
                _ => Ok(TreeNodeRecursion::Continue),
            })?
            .visit_sibling(|| {
                self.scoped_expressions()
                    .into_iter()
                    .apply_until_stop(&mut subqueries_of)
            })
    }

    /// Similarly to [`Self::map_children`], rewrites all subqueries that may
    /// appear in expressions such as `IN (SELECT ...)` using `f`: those
    /// [`Self::apply_subqueries`] visits.
    ///
    /// Returns the current node.
    pub fn map_subqueries<F: FnMut(Self) -> Result<Transformed<Self>>>(
        self,
        mut f: F,
    ) -> Result<Transformed<Self>> {
        let mut subqueries_of = |expr: Expr| {
            expr.transform_down(|expr| match expr {
                Expr::Exists(Exists { subquery, negated }) => {
                    f(LogicalPlan::Subquery(subquery))?.map_data(|s| match s {
                        LogicalPlan::Subquery(subquery) => {
                            Ok(Expr::Exists(Exists { subquery, negated }))
                        }
                        _ => internal_err!("Transformation should return Subquery"),
                    })
                }
                Expr::InSubquery(InSubquery {
                    expr,
                    subquery,
                    negated,
                }) => f(LogicalPlan::Subquery(subquery))?.map_data(|s| match s {
                    LogicalPlan::Subquery(subquery) => Ok(Expr::InSubquery(InSubquery {
                        expr,
                        subquery,
                        negated,
                    })),
                    _ => internal_err!("Transformation should return Subquery"),
                }),
                Expr::ScalarSubquery(subquery) => f(LogicalPlan::Subquery(subquery))?
                    .map_data(|s| match s {
                        LogicalPlan::Subquery(subquery) => {
                            Ok(Expr::ScalarSubquery(subquery))
                        }
                        _ => internal_err!("Transformation should return Subquery"),
                    }),
                Expr::AnyExpr(AnyExpr {
                    expr,
                    op,
                    source: QuantifiedSource::Subquery(subquery),
                }) => f(LogicalPlan::Subquery(subquery))?.map_data(|s| match s {
                    LogicalPlan::Subquery(subquery) => Ok(Expr::AnyExpr(AnyExpr {
                        expr,
                        op,
                        source: QuantifiedSource::Subquery(subquery),
                    })),
                    _ => internal_err!("Transformation should return Subquery"),
                }),
                Expr::AllExpr(AllExpr {
                    expr,
                    op,
                    source: QuantifiedSource::Subquery(subquery),
                }) => f(LogicalPlan::Subquery(subquery))?.map_data(|s| match s {
                    LogicalPlan::Subquery(subquery) => Ok(Expr::AllExpr(AllExpr {
                        expr,
                        op,
                        source: QuantifiedSource::Subquery(subquery),
                    })),
                    _ => internal_err!("Transformation should return Subquery"),
                }),
                _ => Ok(Transformed::no(expr)),
            })
        };
        self.map_expressions(&mut subqueries_of)?
            .transform_sibling(|plan| match plan {
                LogicalPlan::Merge(mut merge) => std::mem::take(&mut merge.check_options)
                    .into_iter()
                    .map_until_stop_and_collect(|check| {
                        check.map_predicate(&mut subqueries_of)
                    })?
                    .map_data(|check_options| {
                        merge.check_options = check_options;
                        Ok(LogicalPlan::Merge(merge))
                    }),
                plan => Ok(Transformed::no(plan)),
            })?
            .transform_sibling(|plan| {
                let mut holds_subquery = false;
                for expr in plan.scoped_expressions() {
                    holds_subquery = holds_subquery
                        || expr.exists(|inner| Ok(inner.subquery().is_some()))?;
                }
                if !holds_subquery {
                    return Ok(Transformed::no(plan));
                }
                plan.map_scoped_expressions(|expr, _| subqueries_of(expr))
            })
    }
}

/// The row a MERGE's `RETURNING` reads: its context's images, else the
/// target row.
fn merge_returning_scope(merge: &Merge) -> Result<DFSchemaRef> {
    match &merge.returning_context {
        Some(context) => Ok(Arc::clone(context.eval_schema())),
        None => merge.target_schema().map(Arc::new),
    }
}

/// Rewrite a `RETURNING` list in place over `scope`, keeping each
/// expression's output name and updating `output_schema` for a type a
/// rewrite changes, until `f` stops. Whether anything changed, and whether
/// `f` stopped.
fn map_returning<F: FnMut(Expr, &DFSchema) -> Result<Transformed<Expr>>>(
    returning_exprs: &mut Option<Vec<Expr>>,
    output_schema: &mut DFSchemaRef,
    scope: &DFSchema,
    f: &mut F,
) -> Result<(bool, TreeNodeRecursion)> {
    let Some(exprs) = returning_exprs else {
        return Ok((false, TreeNodeRecursion::Continue));
    };
    let preserver = NamePreserver::new_for_projection();
    let mut columns = output_schema
        .iter()
        .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
        .collect::<Vec<_>>();
    let mut changed = false;
    let mut tnr = TreeNodeRecursion::Continue;
    for (index, expr) in exprs.iter_mut().enumerate() {
        let name = preserver.save(expr);
        let rewritten = f(expr.clone(), scope)?;
        tnr = rewritten.tnr;
        if rewritten.transformed {
            changed = true;
            *expr = name.restore(rewritten.data);
            if let Some((_, column)) = columns.get_mut(index) {
                let (_, field) = expr.to_field(scope)?;
                if field.data_type() != column.data_type() {
                    *column = Arc::new(field.as_ref().clone().with_name(column.name()));
                }
            }
        }
        if tnr == TreeNodeRecursion::Stop {
            break;
        }
    }
    if changed {
        *output_schema = Arc::new(DFSchema::new_with_metadata(
            columns,
            output_schema.metadata().clone(),
        )?);
    }
    Ok((changed, tnr))
}
