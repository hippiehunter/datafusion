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

use std::collections::HashSet;
use std::ops::ControlFlow;
use std::sync::Arc;

use crate::ast_walk::Walk;
use crate::definition_plan::{CteCycle, CteItem, CteReference, CteSearch, WithQuery};
use crate::planner::{IdentNormalizer, PlannerContext, RecursiveUnion, SqlToRel};
use crate::rule_action::WriteUnderWith;

use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, TableReference, internal_err,
    not_impl_err, sqlstate_datafusion_err,
    tree_node::{TreeNode, TreeNodeRecursion},
};
use datafusion_common::refusal_err;
use datafusion_expr::expr::{Alias, Case, Cast};
use datafusion_expr::logical_plan::data_modifying_with::{
    DmlCteProducerNode, StatementCompletionNode,
};
use datafusion_expr::logical_plan::tree_node::EnteredQueries;
use datafusion_expr::logical_plan::written_dml::WrittenDml;
use datafusion_expr::type_coercion::other::get_coerce_type_for_case_expression;
use datafusion_expr::utils::SYSTEM_COLUMN_METADATA_KEY;
use datafusion_expr::{
    Distinct, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Projection,
    UserDefinedLogicalNodeCore,
};
use sqlparser::ast::{
    AccessExpr, Array, AstBox as SQLBox, AttachedToken, BinaryOperator, CastKind, Cte,
    CteAsMaterialized, CycleClause, DataType as SQLDataType, Expr as SQLExpr, Function,
    FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName, Query, SearchClause, SearchOrder, Select, SelectItem, SetExpr,
    SetOperator, SetQuantifier, Statement, TableFactor, TableWithJoins, Value, Visitor,
    With,
};

/// A WITH item's plan. Planned as written, an item with a SEARCH or CYCLE
/// clause also has the plan whose columns its references read, since its
/// terms as written lack the columns those clauses add.
struct PlannedCte {
    plan: LogicalPlan,
    read_as: Option<LogicalPlan>,
}

impl PlannedCte {
    fn of(plan: LogicalPlan) -> Self {
        Self {
            plan,
            read_as: None,
        }
    }
}

/// What planning a WITH list leaves for the query that carries it.
pub(crate) enum WithEntry {
    /// An item as PostgreSQL keeps it with a query planned as written.
    Written(CteItem, LogicalPlan),
    /// A data-modifying item ([`DmlCteProducerNode`]) under its name, which
    /// the statement completes whether or not anything reads its rows.
    Write(LogicalPlan),
}

/// `plan` under the WITH list its query wrote: the statement holding the
/// list's data-modifying items, or the list kept as written.
pub(crate) fn under_with_list(
    with: Option<&With>,
    entries: Vec<WithEntry>,
    plan: LogicalPlan,
) -> LogicalPlan {
    let mut items = Vec::new();
    let mut writes = Vec::new();
    for entry in entries {
        match entry {
            WithEntry::Written(item, item_plan) => items.push((item, item_plan)),
            WithEntry::Write(write) => writes.push(write),
        }
    }
    let mut writes = writes.into_iter();
    if let Some(first) = writes.next() {
        return StatementCompletionNode::new(plan, first, writes.collect()).into_plan();
    }
    match with {
        Some(with) if !items.is_empty() => {
            WithQuery::new(with.recursive, items, plan).into_plan()
        }
        _ => plan,
    }
}

/// The WITH list a statement carries itself. As PostgreSQL's parser allows
/// them only at a statement's top level, it alone may hold data-modifying
/// statements.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct StatementWith {
    /// The list's address: a list is the statement's own exactly when it is
    /// the one at this address.
    address: usize,
    /// Whether the list holds a data-modifying statement.
    holds_writes: bool,
    /// Whether the statement's own body is a write not planned yet: the
    /// next write planned as a statement under the list is that body.
    body: bool,
}

impl StatementWith {
    /// The WITH list `query`, a statement of its own, carries.
    pub(crate) fn of(query: &Query) -> Option<Self> {
        let with = query.with.as_deref()?;
        Some(Self {
            address: with_address(with),
            holds_writes: with
                .cte_tables
                .iter()
                .any(|cte| written_statement(&cte.query).is_some()),
            body: written_statement(query).is_some(),
        })
    }
}

fn with_address(with: &With) -> usize {
    std::ptr::from_ref(with) as usize
}

/// The statement a query consisting of an `INSERT`, `UPDATE`, `DELETE` or
/// `MERGE` writes.
pub(crate) fn written_statement(query: &Query) -> Option<&Statement> {
    match query.body.as_ref() {
        SetExpr::Insert(statement)
        | SetExpr::Update(statement)
        | SetExpr::Delete(statement)
        | SetExpr::Merge(statement) => Some(statement.as_ref()),
        _ => None,
    }
}

impl PlannerContext {
    /// The plan a reference to the WITH item `cte_name` reads, or `None`
    /// when no item of that name is in scope. A data-modifying item without
    /// a `RETURNING` list returns no rows a reference could read.
    pub fn cte_reference(&self, cte_name: &str) -> Result<Option<&LogicalPlan>> {
        let Some(plan) = self.get_cte(cte_name) else {
            return Ok(None);
        };
        if data_modifying_item(plan).is_some_and(|item| !item.has_returning()) {
            return Err(sqlstate_datafusion_err(
                "0A000",
                format!("WITH query \"{cte_name}\" does not have a RETURNING clause"),
            ));
        }
        Ok(Some(plan))
    }

    /// The statement's own write under its WITH list, when the write about
    /// to be planned as a statement is that body: whether the list holds a
    /// data-modifying statement. Every write planned inside it is another.
    pub(crate) fn take_statement_body(&mut self) -> Option<bool> {
        let with = self.statement_with().filter(|with| with.body)?;
        self.replace_statement_with(Some(StatementWith {
            body: false,
            ..with
        }));
        Some(with.holds_writes)
    }
}

/// The data-modifying item a WITH item's plan is, under the name and column
/// names its declaration gives it.
fn data_modifying_item(plan: &LogicalPlan) -> Option<&DmlCteProducerNode> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => data_modifying_item(&alias.input),
        LogicalPlan::Projection(projection) => data_modifying_item(&projection.input),
        LogicalPlan::Extension(extension) => {
            extension.node.as_any().downcast_ref::<DmlCteProducerNode>()
        }
        _ => None,
    }
}

impl SqlToRel<'_> {
    /// Plan a WITH list's items into `planner_context`. Planning a query as
    /// written ([`ContextProvider::plans_definitions_as_written`]) makes each
    /// reference to an item a [`CteReference`] and returns the items with
    /// their queries, in the order PostgreSQL keeps them; otherwise a
    /// reference is the item's plan. A data-modifying item is planned once,
    /// as its write ([`Self::plan_data_modifying_item`]), and returned for
    /// the statement to complete.
    ///
    /// [`ContextProvider::plans_definitions_as_written`]: crate::planner::ContextProvider::plans_definitions_as_written
    pub(super) fn plan_with_clause_ref(
        &self,
        with: &With,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<WithEntry>> {
        // No write planned while the list is planned is the statement's own
        // body.
        let statement_with = planner_context.statement_with();
        planner_context.replace_statement_with(
            statement_with.map(|carried| StatementWith {
                body: false,
                ..carried
            }),
        );
        let entries = self.plan_with_items(with, statement_with, planner_context);
        planner_context.replace_statement_with(statement_with);
        entries
    }

    fn plan_with_items(
        &self,
        with: &With,
        statement_with: Option<StatementWith>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<WithEntry>> {
        if !with.oracle_declarations.is_empty() {
            return not_impl_err!("Oracle PL/SQL declarations in WITH are not supported");
        }
        let is_recursive = with.recursive;
        // Without the keyword, a dialect whose items recurse by reading
        // themselves keeps the plain list's top-to-bottom scope and makes
        // each item that reads its own name recursive on its own.
        let recursion_by_reference =
            !is_recursive && self.context_provider.with_items_recurse_by_self_reference();
        let cte_names: Vec<String> = with
            .cte_tables
            .iter()
            .map(|cte| self.ident_normalizer.normalize(cte.alias.name.clone()))
            .collect();
        // A `WITH` block can't use the same name more than once; a nested
        // WITH may shadow a name of an enclosing one.
        let mut named = HashSet::with_capacity(cte_names.len());
        for cte_name in &cte_names {
            if !named.insert(cte_name) {
                return refusal_err!("42712",
                    "WITH query name {cte_name:?} specified more than once"
                );
            }
        }
        // Every name of a recursive WITH list is in scope for every item, so
        // an item may reference one declared after it; items are planned in
        // dependency order. A plain WITH resolves names top to bottom, and a
        // forward reference there is a missing relation.
        let order = if is_recursive {
            with_list_dependency_order(
                &with.cte_tables,
                &cte_names,
                &self.ident_normalizer,
            )?
        } else {
            (0..with.cte_tables.len()).map(|idx| (idx, false)).collect()
        };
        let as_written = self.context_provider.plans_definitions_as_written();
        let statement_list =
            statement_with.is_some_and(|carried| carried.address == with_address(with));
        let mut items = Vec::new();
        for (idx, recursive) in order {
            let cte = &with.cte_tables[idx];
            let cte_name = cte_names[idx].clone();
            let reads_itself = recursive
                || (recursion_by_reference
                    && self_referencing_item(
                        cte,
                        idx,
                        &cte_name,
                        &cte_names,
                        &self.ident_normalizer,
                    )?);

            if let Some(statement) = written_statement(&cte.query) {
                if recursive {
                    return Err(sqlstate_datafusion_err(
                        "42P19",
                        format!(
                            "recursive query \"{cte_name}\" must not contain data-modifying statements"
                        ),
                    ));
                }
                if !statement_list {
                    return Err(sqlstate_datafusion_err(
                        "0A000",
                        "WITH clause containing a data-modifying statement must be at the top level",
                    ));
                }
                if as_written {
                    let (item, write, reference) = self.written_data_modifying_item(
                        cte,
                        &cte_name,
                        statement,
                        planner_context,
                    )?;
                    items.push(WithEntry::Written(item, write));
                    planner_context.insert_cte(cte_name, reference)?;
                    continue;
                }
                let write = self.plan_data_modifying_item(
                    cte,
                    &cte_name,
                    idx,
                    statement,
                    planner_context,
                )?;
                items.push(WithEntry::Write(write.clone()));
                planner_context.insert_cte(cte_name, write)?;
                continue;
            }

            let planned = if reads_itself {
                self.recursive_cte_ref(&cte_name, cte, planner_context)?
            } else {
                let plan =
                    self.non_recursive_cte_ref(cte.query.as_ref(), planner_context)?;
                if cte.search.is_some() || cte.cycle.is_some() {
                    return Err(with_query_not_recursive());
                }
                PlannedCte::of(plan)
            };

            if !as_written {
                // Each `WITH` block can change the column names in the last
                // projection (e.g. "WITH table(t1, t2) AS SELECT 1, 2").
                // For recursive CTEs, column aliases have already been applied within recursive_cte(),
                // but apply_table_alias will still apply the table name alias.
                let final_plan =
                    self.apply_table_alias(planned.plan, cte.alias.clone())?;
                // Export the CTE to the outer query
                planner_context.insert_cte(cte_name, final_plan)?;
                continue;
            }
            let read = planned.read_as.unwrap_or_else(|| planned.plan.clone());
            let read = self.apply_table_alias(read, cte.alias.clone())?;
            let reference =
                CteReference::new(cte_name.clone(), Arc::clone(read.schema()));
            let item = self.written_cte_item(cte, cte_name.clone(), planner_context)?;
            items.push(WithEntry::Written(item, planned.plan));
            planner_context.insert_cte(cte_name, reference.into_plan())?;
        }
        Ok(items)
    }

    /// A data-modifying WITH item, planned once: its statement's write, with
    /// the rewrite rules on the relation it writes applied, as the producer
    /// of the item's `RETURNING` rows under the item's name and column names.
    /// Every reference to the item reads a copy of this plan, all one write
    /// by the producer's identity, its position `identity` in the list; the
    /// statement holding the list completes it whether or not anything reads
    /// it. The item reads the statement's snapshot, as every other part of
    /// the statement does, and the items before it in the list.
    fn plan_data_modifying_item(
        &self,
        cte: &Cte,
        cte_name: &str,
        identity: usize,
        statement: &Statement,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // The item's own WITH list is its scope alone; it can hold no write.
        let mut item_context = planner_context.clone();
        let nested = match cte.query.with.as_deref() {
            Some(with) => self.plan_with_clause_ref(with, &mut item_context)?,
            None => Vec::new(),
        };
        let write = match statement {
            Statement::Merge { .. } => {
                self.sql_statement_to_plan_with_context_ref(statement, &mut item_context)?
            }
            _ => self.plan_write_under_with(
                statement,
                WriteUnderWith::Item,
                &mut item_context,
            )?,
        };
        let write = under_with_list(cte.query.with.as_deref(), nested, write);
        let producer = DmlCteProducerNode::try_new(identity, write)?;
        // A write without a `RETURNING` list returns no columns.
        let available = if producer.has_returning() {
            producer.schema().fields().len()
        } else {
            0
        };
        let producer = producer.into_plan();
        if cte.alias.columns.len() > available {
            return Err(sqlstate_datafusion_err(
                "42P10",
                format!(
                    "WITH query \"{cte_name}\" has {available} columns available but {} columns specified",
                    cte.alias.columns.len()
                ),
            ));
        }
        self.apply_table_alias(producer, cte.alias.clone())
    }

    /// A data-modifying WITH item of a query planned as written
    /// ([`ContextProvider::plans_definitions_as_written`]), as PostgreSQL
    /// keeps it in the query's tree: the item's clauses, its write as the
    /// statement wrote it (`WrittenDml`, under the item's own WITH list), and
    /// the reference its name reads, whose columns are the write's
    /// `RETURNING` list under the item's column names. The rewrite rules on
    /// the written relation apply when the query runs, not here.
    ///
    /// [`ContextProvider::plans_definitions_as_written`]: crate::planner::ContextProvider::plans_definitions_as_written
    fn written_data_modifying_item(
        &self,
        cte: &Cte,
        cte_name: &str,
        statement: &Statement,
        planner_context: &mut PlannerContext,
    ) -> Result<(CteItem, LogicalPlan, LogicalPlan)> {
        // The item's own WITH list is its scope alone; it can hold no write.
        let mut item_context = planner_context.clone();
        let nested = match cte.query.with.as_deref() {
            Some(with) => self.plan_with_clause_ref(with, &mut item_context)?,
            None => Vec::new(),
        };
        let write = self.sql_statement_to_plan_with_context_ref(statement, &mut item_context)?;
        if WrittenDml::of(&write).is_none() {
            return internal_err!(
                "the data-modifying WITH item \"{cte_name}\" of a definition did not plan as written"
            );
        }
        let write = under_with_list(cte.query.with.as_deref(), nested, write);
        let available = write.schema().fields().len();
        if cte.alias.columns.len() > available {
            return Err(sqlstate_datafusion_err(
                "42P10",
                format!(
                    "WITH query \"{cte_name}\" has {available} columns available but {} columns specified",
                    cte.alias.columns.len()
                ),
            ));
        }
        let read = self.apply_table_alias(write.clone(), cte.alias.clone())?;
        let reference = CteReference::new(cte_name.to_owned(), Arc::clone(read.schema()));
        let item = self.written_cte_item(cte, cte_name.to_owned(), planner_context)?;
        Ok((item, write, reference.into_plan()))
    }

    /// The clauses around a WITH item's query, as PostgreSQL keeps them.
    fn written_cte_item(
        &self,
        cte: &Cte,
        name: String,
        planner_context: &mut PlannerContext,
    ) -> Result<CteItem> {
        let normalize = |ident: &Ident| self.ident_normalizer.normalize(ident.clone());
        let search = cte.search.as_ref().map(|search| CteSearch {
            breadth_first: matches!(search.order, SearchOrder::BreadthFirst),
            columns: search.by_columns.iter().map(normalize).collect(),
            sequence_column: normalize(&search.set_column),
        });
        let cycle = cte
            .cycle
            .as_ref()
            .map(|cycle| -> Result<CteCycle> {
                let Some(path) = cycle.using_column.as_ref() else {
                    return not_impl_err!("CYCLE clause without a USING path column");
                };
                let marks = self.cycle_mark(cycle, planner_context)?;
                Ok(CteCycle {
                    columns: cycle.columns.iter().map(normalize).collect(),
                    mark_column: normalize(&cycle.set_column),
                    mark_value: marks.cycle,
                    mark_default: marks.non_cycle,
                    path_column: normalize(path),
                })
            })
            .transpose()?;
        Ok(CteItem {
            name,
            column_names: cte
                .alias
                .columns
                .iter()
                .map(|column| normalize(&column.name))
                .collect(),
            materialized: cte.materialized.as_ref().map(|materialized| {
                matches!(materialized, CteAsMaterialized::Materialized)
            }),
            search,
            cycle,
        })
    }

    fn non_recursive_cte_ref(
        &self,
        cte_query: &Query,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        self.query_to_plan_ref(cte_query, planner_context)
    }

    fn recursive_cte_ref(
        &self,
        cte_name: &str,
        cte: &Cte,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedCte> {
        if !self
            .context_provider
            .options()
            .execution
            .enable_recursive_ctes
        {
            return not_impl_err!("Recursive CTEs are not enabled");
        }
        let as_written = self.context_provider.plans_definitions_as_written();
        let cte_query = cte.query.as_ref();
        let column_aliases = cte
            .alias
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();

        // The CTE's own WITH list is its scope: visible to both of its terms
        // and to nothing outside the CTE.
        let mut cte_planner_context = planner_context.clone();
        let planner_context = &mut cte_planner_context;
        let nested_items = match cte_query.with.as_deref() {
            Some(with) => self.plan_with_clause_ref(with, planner_context)?,
            None => Vec::new(),
        };
        let nested_with = cte_query.with.as_deref();

        // PostgreSQL types the cycle mark before it analyzes the item's query.
        let cycle_mark = cte
            .cycle
            .as_ref()
            .map(|cycle| self.cycle_mark(cycle, planner_context))
            .transpose()?;
        let search_or_cycle = cte.search.is_some() || cte.cycle.is_some();

        let (left_expr, right_expr, set_quantifier) = match cte_query.body.as_ref() {
            SetExpr::SetOperation {
                op: SetOperator::Union,
                left,
                right,
                set_quantifier,
            } => (left.as_ref(), right.as_ref(), set_quantifier),
            _ => {
                // If the query is not a UNION, then it is not a recursive CTE
                let plan = self.non_recursive_cte_ref(cte_query, planner_context)?;
                return if search_or_cycle {
                    Err(with_query_not_recursive())
                } else {
                    Ok(PlannedCte::of(plan))
                };
            }
        };
        if search_or_cycle && is_set_operation(left_expr) {
            return Err(sqlstate_datafusion_err(
                "0A000",
                "with a SEARCH or CYCLE clause, the left side of the UNION must be a SELECT",
            ));
        }
        if search_or_cycle && is_set_operation(right_expr) {
            return Err(sqlstate_datafusion_err(
                "42601",
                "with a SEARCH or CYCLE clause, the right side of the UNION must be a SELECT",
            ));
        }

        // Each recursive CTE consists of two parts in the logical plan:
        //   1. A static term   (the left-hand side on the SQL, where the
        //                       referencing to the same CTE is not allowed)
        //
        //   2. A recursive term (the right hand side, and the recursive
        //                       part)

        // Since static term does not have any specific properties, it can
        // be compiled as if it was a regular expression. This will
        // allow us to infer the schema to be used in the recursive term.

        // ---------- Step 1: Compile the static term ------------------
        // If column aliases are provided, inject them into the AST before compiling.
        // This ensures columns get unique names even if the SELECT has duplicate literals
        // (e.g., SELECT 1, 0, 1 with aliases (n, a, b) becomes SELECT 1 AS n, 0 AS a, 1 AS b).
        // Planned as written, the term keeps the names it wrote.
        let aliased;
        let static_term = if column_aliases.is_empty() || as_written {
            left_expr
        } else {
            aliased = self
                .inject_column_aliases_into_set_expr(left_expr.clone(), &column_aliases)?;
            &aliased
        };
        // The work table has an untyped constant of the static term as the
        // text it is alone. The UNION of the two terms resolves it by the type
        // of the other term's column, so that operand keeps it untyped.
        let mut untyped_operand = None;
        if selects_untyped_constant(static_term) {
            let before_static_term = planner_context.clone();
            let operand = self.set_operation_input(static_term, planner_context)?;
            untyped_operand = Some(self.context_provider.plan_recursive_seed(operand)?);
            *planner_context = before_static_term;
        }
        let static_plan = self.set_expr_to_plan_ref(static_term, planner_context)?;
        // A decimal carrier sized for the seed expression need not hold a
        // column of the expression's SQL type. Settle the latter before
        // planning any reference to the work table, including SEARCH/CYCLE.
        let mut seed = self.context_provider.plan_recursive_seed(static_plan)?;

        // Since the recursive CTEs include a component that references a
        // table with its name, like the example below:
        //
        // WITH RECURSIVE values(n) AS (
        //      SELECT 1 as n -- static term
        //    UNION ALL
        //      SELECT n + 1
        //      FROM values -- self reference
        //      WHERE n < 100
        // )
        //
        // We need a temporary 'relation' to be referenced and used. PostgreSQL
        // calls this a 'working table', but it is entirely an implementation
        // detail and a 'real' table with that name might not even exist (as
        // in the case of DataFusion).
        //
        // Since we can't simply register a table during planning stage (it is
        // an execution problem), we'll use a relation object that preserves the
        // schema of the input perfectly and also knows which recursive CTE it is
        // bound to.

        // ---------- Step 2: Create a temporary relation ------------------
        // Step 2.1: Create the schema for the work table
        // If column aliases are provided, we need to apply them to the schema
        // so that the recursive term can reference columns by their alias names.
        let columns_of = |seed: &LogicalPlan| -> Result<SchemaRef> {
            if column_aliases.is_empty() {
                return Ok(Arc::clone(seed.schema().inner()));
            }
            // Create a new schema with aliased column names
            self.apply_column_aliases_to_schema(seed.schema().inner(), &column_aliases)
        };
        let static_columns = columns_of(&seed)?;
        // A SEARCH or CYCLE clause adds its columns to the static term, and so
        // to the work table the recursive term reads.
        let search_cycle = if search_or_cycle {
            let column_names = static_columns
                .fields()
                .iter()
                .map(|field| field.name().clone())
                .collect();
            Some(SearchCycle::new(
                column_names,
                cte.search.as_ref(),
                cte.cycle.as_ref().zip(cycle_mark),
                &self.ident_normalizer,
            )?)
        } else {
            None
        };
        // Planned as written, the terms keep the columns they wrote and the
        // item's references read the extended non-recursive term's columns.
        let extended = |seed: &LogicalPlan,
                        columns: SchemaRef,
                        planner_context: &mut PlannerContext|
         -> Result<(LogicalPlan, SchemaRef, Option<LogicalPlan>)> {
            let Some(search_cycle) = &search_cycle else {
                return Ok((seed.clone(), columns, None));
            };
            let extended =
                self.extend_static_term(seed.clone(), search_cycle, planner_context)?;
            let work_table_schema = search_cycle.work_table_schema(extended.schema());
            Ok(if as_written {
                (seed.clone(), work_table_schema, Some(extended))
            } else {
                (extended, work_table_schema, None)
            })
        };
        let before_extension = planner_context.clone();
        let (mut static_plan, mut work_table_schema, mut read_as) =
            extended(&seed, static_columns, planner_context)?;

        let name = cte_name.to_string();
        // The recursive term may be planned more than once (below), each
        // time from the planning state the first time began with: planning
        // it numbers the placeholders it holds.
        let mut before_recursive_term = planner_context.clone();
        let mut widenings = 0;
        let recursive_plan = loop {
            // Step 2.2 and 2.3: Create a temporary relation logical plan that will
            // be used as the input to the recursive term: a scan of a table source
            // standing for the work table, or planned as written, a reference to
            // the item itself.
            let work_table_plan = if as_written {
                let schema = DFSchema::try_from_qualified_schema(
                    TableReference::bare(cte_name),
                    &work_table_schema,
                )?;
                CteReference::new(cte_name.to_string(), Arc::new(schema)).into_plan()
            } else {
                let work_table_source = self
                    .context_provider
                    .create_cte_work_table(cte_name, Arc::clone(&work_table_schema))?;
                // The work table is scanned under the item's name as it was
                // normalized, the name its RecursiveQuery carries: a name parsed
                // again would fold an upper-case one.
                LogicalPlanBuilder::scan(
                    TableReference::bare(cte_name),
                    work_table_source,
                    None,
                )?
                .build()?
            };

            // Step 2.4: Register the temporary relation in the planning context
            // For all the self references in the variadic term, we'll replace it
            // with the temporary relation we created above by temporarily registering
            // it as a CTE. This temporary relation in the planning context will be
            // replaced by the actual CTE plan once we're done with the planning.
            planner_context.insert_cte(cte_name.to_string(), work_table_plan.clone())?;

            // ---------- Step 3: Compile the recursive term ------------------
            // this uses the named_relation we inserted above to resolve the
            // relation. This ensures that the recursive term uses the named relation logical plan
            // and thus the 'continuance' physical plan as its input and source
            let recursive_plan = self.set_operation_input(right_expr, planner_context)?;

            // Check if the recursive term references the CTE itself,
            // if not, it is a non-recursive CTE
            if !has_work_table_reference(&recursive_plan, &work_table_plan) {
                if search_or_cycle {
                    return Err(with_query_not_recursive());
                }
                // Remove the work table plan from the context
                planner_context.remove_cte(cte_name);
                // Compile it as a non-recursive CTE
                let plan = self.set_operation_to_plan(
                    SetOperator::Union,
                    static_plan,
                    recursive_plan,
                    *set_quantifier,
                )?;
                return Ok(PlannedCte::of(under_with_list(
                    nested_with,
                    nested_items,
                    plan,
                )));
            }
            // The columns a SEARCH or CYCLE clause adds come from the work
            // table row the recursive SELECT reads, so they join its select
            // list before that is converted.
            let selected = (search_or_cycle && !as_written).then(|| recursive_plan.clone());
            let settled = match self.context_provider.plan_recursive_union(
                cte_name,
                untyped_operand.as_ref().unwrap_or(&seed),
                recursive_plan,
            )? {
                RecursiveUnion::Settled(term) => term,
                RecursiveUnion::Widened(columns) => {
                    // Each pass settles a column at least.
                    widenings += 1;
                    if widenings > 2 * columns.schema().fields().len() {
                        return internal_err!(
                            "the columns of recursive query \"{cte_name}\" do not settle"
                        );
                    }
                    seed = columns;
                    untyped_operand = None;
                    *planner_context = before_extension.clone();
                    (static_plan, work_table_schema, read_as) =
                        extended(&seed, columns_of(&seed)?, planner_context)?;
                    before_recursive_term = planner_context.clone();
                    continue;
                }
            };
            let recursive_plan = match &search_cycle {
                Some(search_cycle) => {
                    let reference = union_operand_select(right_expr)
                        .and_then(|select| self.work_table_reference(select, cte_name))
                        .ok_or_else(|| {
                            sqlstate_datafusion_err(
                                "0A000",
                                format!(
                                    "with a SEARCH or CYCLE clause, the recursive reference to \
                                     WITH query \"{cte_name}\" must be at the top level of its \
                                     right-hand SELECT"
                                ),
                            )
                        })?;
                    match selected {
                        None => settled,
                        Some(selected) => {
                            let carried = self.carry_work_table_columns(
                                selected,
                                &reference,
                                search_cycle,
                                planner_context,
                            )?;
                            let RecursiveUnion::Settled(carried) = self
                                .context_provider
                                .plan_recursive_union(cte_name, &static_plan, carried)?
                            else {
                                return internal_err!(
                                    "the SEARCH or CYCLE columns of recursive query \
                                     \"{cte_name}\" do not settle"
                                );
                            };
                            self.extend_recursive_term(
                                carried,
                                static_plan.schema(),
                                search_cycle,
                                planner_context,
                            )?
                        }
                    }
                }
                None => settled,
            };

            // A later step reads the rows the recursive term returned: a column
            // the term may return NULL in is one the work table may hold NULL in,
            // whatever the non-recursive term says of it. What the term returns
            // is planned from what it reads, so it is planned again over the
            // work table its own rows make.
            match nullable_as_returned(&work_table_schema, recursive_plan.schema()) {
                Some(returned) => {
                    work_table_schema = returned;
                    *planner_context = before_recursive_term.clone();
                }
                None => break recursive_plan,
            }
        };

        // ---------- Step 4: Create the final plan ------------------
        // Planned as written, the item's query is the UNION of its terms.
        if as_written {
            let plan = self.set_operation_to_plan(
                SetOperator::Union,
                static_plan,
                recursive_plan,
                *set_quantifier,
            )?;
            return Ok(PlannedCte {
                plan: under_with_list(nested_with, nested_items, plan),
                read_as,
            });
        }
        let distinct = !Self::is_union_all(*set_quantifier)?;
        LogicalPlanBuilder::from(static_plan)
            .to_recursive_query(name, recursive_plan, distinct)?
            .build()
            .map(PlannedCte::of)
    }

    /// The values a CYCLE clause marks rows with (`TRUE` and `FALSE` when it
    /// names none), converted to their common type, which is the mark
    /// column's type. As PostgreSQL's `select_common_type` resolves it, an
    /// untyped constant takes the other value's type and a pair of them is
    /// text.
    fn cycle_mark(
        &self,
        cycle: &CycleClause,
        planner_context: &mut PlannerContext,
    ) -> Result<CycleMark> {
        let (cycle_sql, non_cycle_sql) = match &cycle.mark_values {
            Some(mark_values) => (
                mark_values.cycle_value.clone(),
                mark_values.non_cycle_value.clone(),
            ),
            None => (
                SQLExpr::Value(Value::Boolean(true).with_empty_span()),
                SQLExpr::Value(Value::Boolean(false).with_empty_span()),
            ),
        };
        let constants = DFSchema::empty();
        let cycle_value = self.sql_to_expr_ref(&cycle_sql, &constants, planner_context)?;
        let non_cycle_value =
            self.sql_to_expr_ref(&non_cycle_sql, &constants, planner_context)?;
        let cycle_type = cycle_value.get_type(&constants)?;
        let non_cycle_type = non_cycle_value.get_type(&constants)?;
        let untyped = (
            is_untyped_constant(&cycle_sql),
            is_untyped_constant(&non_cycle_sql),
        );
        let mark_type = match untyped {
            (true, true) => DataType::Utf8,
            (true, false) => non_cycle_type,
            (false, true) => cycle_type,
            (false, false) => get_coerce_type_for_case_expression(
                std::slice::from_ref(&cycle_type),
                Some(&non_cycle_type),
            )
            .ok_or_else(|| {
                sqlstate_datafusion_err(
                    "42804",
                    format!(
                        "CYCLE types {cycle_type} and {non_cycle_type} cannot be matched"
                    ),
                )
            })?,
        };
        Ok(CycleMark {
            cycle: cycle_value.cast_to(&mark_type, &constants)?,
            non_cycle: non_cycle_value.cast_to(&mark_type, &constants)?,
        })
    }

    /// The non-recursive term with the columns a SEARCH and CYCLE clause add,
    /// as PostgreSQL's `rewriteSearchAndCycle` builds them: the search
    /// sequence (the record `ROW(0, search columns)` breadth first, the
    /// one-record path `ARRAY[ROW(search columns)]` depth first), the cycle
    /// mark's default and the one-record path of the cycle columns. Every
    /// column is named by the WITH item's column list.
    fn extend_static_term(
        &self,
        static_plan: LogicalPlan,
        search_cycle: &SearchCycle<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let static_schema = Arc::clone(static_plan.schema());
        let mut named = search_cycle
            .column_names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                Expr::Column(Column::from(static_schema.qualified_field(index)))
                    .alias(name)
            })
            .collect::<Vec<_>>();
        if let Some(search) = &search_cycle.search
            && matches!(search.clause.order, SearchOrder::BreadthFirst)
        {
            // The depth sits under the sequence column's name until the
            // sequence record is built from it.
            named.push(
                self.sql_to_expr_ref(&initial_depth(), &static_schema, planner_context)?
                    .alias(&search.sequence),
            );
        }
        let named = LogicalPlanBuilder::from(static_plan).project(named)?.build()?;
        let named_schema = Arc::clone(named.schema());

        let mut columns = (0..search_cycle.column_names.len())
            .map(|index| {
                Expr::Column(Column::from(named_schema.qualified_field(index)))
            })
            .collect::<Vec<_>>();
        if let Some(search) = &search_cycle.search {
            let search_columns = search.clause.by_columns.iter().map(identifier);
            let sequence = match search.clause.order {
                SearchOrder::BreadthFirst => row_constructor(
                    std::iter::once(identifier(&search.clause.set_column))
                        .chain(search_columns),
                ),
                SearchOrder::DepthFirst => {
                    one_element_array(row_constructor(search_columns))
                }
            };
            columns.push(
                self.sql_to_expr_ref(&sequence, &named_schema, planner_context)?
                    .alias(&search.sequence),
            );
        }
        if let Some(cycle) = &search_cycle.cycle {
            columns.push(cycle.values.non_cycle.clone().alias(&cycle.mark));
            let path = one_element_array(row_constructor(
                cycle.clause.columns.iter().map(identifier),
            ));
            columns.push(
                self.sql_to_expr_ref(&path, &named_schema, planner_context)?
                    .alias(&cycle.path),
            );
        }
        LogicalPlanBuilder::from(named).project(columns)?.build()
    }

    /// The recursive term as PostgreSQL's `rewriteSearchAndCycle` rewrites it:
    /// the SELECT also returns the added columns of the work table row each
    /// result row derives from (`carried`,
    /// [`Self::carry_work_table_columns`]); rows derived from a row that closed a cycle are
    /// dropped; the sequence and path grow by the row's search and cycle
    /// columns, and the mark records whether the row's cycle columns were
    /// already on the path.
    fn extend_recursive_term(
        &self,
        carried: LogicalPlan,
        static_schema: &DFSchema,
        search_cycle: &SearchCycle<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let carried = match &search_cycle.cycle {
            Some(cycle) => {
                let not_cycle = Expr::Column(Column::from_name(&cycle.mark))
                    .not_eq(cycle.values.cycle.clone());
                LogicalPlanBuilder::from(carried).filter(not_cycle)?.build()?
            }
            None => carried,
        };

        // The values the records and paths below are built from take the
        // types the non-recursive term built them from, so both terms build
        // records and paths of one type.
        let carried_schema = Arc::clone(carried.schema());
        let column_count = search_cycle.column_names.len();
        let mut aligned = Vec::with_capacity(carried_schema.fields().len());
        for (index, name) in search_cycle.column_names.iter().enumerate() {
            let column =
                Expr::Column(Column::from(carried_schema.qualified_field(index)));
            aligned.push(
                aligned_to(column, &carried_schema, static_schema.field(index))?
                    .alias(name),
            );
        }
        if let Some(search) = &search_cycle.search {
            aligned.push(match search.clause.order {
                SearchOrder::BreadthFirst => {
                    // The next depth sits under the sequence column's name
                    // until the sequence record is built from it.
                    let depth = self.sql_to_expr_ref(
                        &next_depth(&search.clause.set_column),
                        &carried_schema,
                        planner_context,
                    )?;
                    let depth_field =
                        breadth_first_depth_field(static_schema.field(column_count))?;
                    aligned_to(depth, &carried_schema, &depth_field)?
                        .alias(&search.sequence)
                }
                SearchOrder::DepthFirst => {
                    Expr::Column(Column::from_name(&search.sequence))
                }
            });
        }
        if let Some(cycle) = &search_cycle.cycle {
            aligned.push(Expr::Column(Column::from_name(&cycle.mark)));
            aligned.push(Expr::Column(Column::from_name(&cycle.path)));
        }
        let aligned = LogicalPlanBuilder::from(carried).project(aligned)?.build()?;
        let aligned_schema = Arc::clone(aligned.schema());

        let mut columns = (0..column_count)
            .map(|index| {
                Expr::Column(Column::from(aligned_schema.qualified_field(index)))
            })
            .collect::<Vec<_>>();
        if let Some(search) = &search_cycle.search {
            let search_columns = search.clause.by_columns.iter().map(identifier);
            let sequence = match search.clause.order {
                SearchOrder::BreadthFirst => row_constructor(
                    std::iter::once(identifier(&search.clause.set_column))
                        .chain(search_columns),
                ),
                SearchOrder::DepthFirst => concatenation(
                    identifier(&search.clause.set_column),
                    one_element_array(row_constructor(search_columns)),
                ),
            };
            columns.push(
                self.sql_to_expr_ref(&sequence, &aligned_schema, planner_context)?
                    .alias(&search.sequence),
            );
        }
        if let Some(cycle) = &search_cycle.cycle {
            let cycle_columns = || cycle.clause.columns.iter().map(identifier);
            let closes_cycle = SQLExpr::AnyOp {
                left: SQLBox::new(row_constructor(cycle_columns())),
                compare_op: BinaryOperator::Eq,
                right: SQLBox::new(identifier(cycle.path_ident)),
                is_some: false,
                close_paren_token: AttachedToken::empty(),
            };
            let closes_cycle =
                self.sql_to_expr_ref(&closes_cycle, &aligned_schema, planner_context)?;
            columns.push(
                Expr::Case(Case::new(
                    None,
                    vec![(Box::new(closes_cycle), Box::new(cycle.values.cycle.clone()))],
                    Some(Box::new(cycle.values.non_cycle.clone())),
                ))
                .alias(&cycle.mark),
            );
            let path = concatenation(
                identifier(cycle.path_ident),
                one_element_array(row_constructor(cycle_columns())),
            );
            columns.push(
                self.sql_to_expr_ref(&path, &aligned_schema, planner_context)?
                    .alias(&cycle.path),
            );
        }
        LogicalPlanBuilder::from(aligned).project(columns)?.build()
    }

    /// The recursive SELECT's plan returning its columns under the WITH
    /// item's column names followed by the SEARCH and CYCLE columns of the
    /// work table row it reads, as PostgreSQL's rewrite appends
    /// `ctename.sqc, ctename.cmc, ctename.cpa` to that SELECT's target list.
    fn carry_work_table_columns(
        &self,
        plan: LogicalPlan,
        reference: &Ident,
        search_cycle: &SearchCycle<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match plan {
            LogicalPlan::Projection(projection) => {
                let column_count = search_cycle.column_names.len();
                if projection.expr.len() != column_count {
                    return refusal_err!("42601",
                        "Non-recursive term and recursive term must have the same number of columns ({} != {})",
                        column_count,
                        projection.expr.len()
                    );
                }
                let input_schema = Arc::clone(projection.input.schema());
                let mut exprs = projection
                    .expr
                    .into_iter()
                    .zip(&search_cycle.column_names)
                    .map(|(expr, name)| renamed(expr, name))
                    .collect::<Vec<_>>();
                for (column, name) in search_cycle.added_columns() {
                    let reference_column = SQLExpr::CompoundIdentifier(vec![
                        reference.clone(),
                        column.clone(),
                    ]);
                    exprs.push(
                        self.sql_to_expr_ref(
                            &reference_column,
                            &input_schema,
                            planner_context,
                        )?
                        .alias(name),
                    );
                }
                Ok(LogicalPlan::Projection(Projection::try_new(
                    exprs,
                    projection.input,
                )?))
            }
            LogicalPlan::Distinct(Distinct::All(input)) => {
                let input = self.carry_work_table_columns(
                    Arc::unwrap_or_clone(input),
                    reference,
                    search_cycle,
                    planner_context,
                )?;
                Ok(LogicalPlan::Distinct(Distinct::All(Arc::new(input))))
            }
            other => not_impl_err!(
                "SEARCH or CYCLE clause over a recursive term planned as {}",
                other.display()
            ),
        }
    }

    /// The name the recursive SELECT reads the work table under: the alias of
    /// its reference to the WITH item, or the item's own name. `None` when no
    /// reference sits at the top level of the SELECT's FROM list.
    fn work_table_reference(&self, select: &Select, cte_name: &str) -> Option<Ident> {
        select
            .from
            .iter()
            .find_map(|table| self.joined_work_table_reference(table, cte_name))
    }

    fn joined_work_table_reference(
        &self,
        table: &TableWithJoins,
        cte_name: &str,
    ) -> Option<Ident> {
        std::iter::once(&table.relation)
            .chain(table.joins.iter().map(|join| &join.relation))
            .find_map(|relation| match relation {
                TableFactor::Table {
                    name,
                    alias,
                    args: None,
                    ..
                } => {
                    let [part] = name.0.as_slice() else {
                        return None;
                    };
                    let ident = part.as_ident()?;
                    (self.ident_normalizer.normalize(ident.clone()) == cte_name).then(|| {
                        alias
                            .as_ref()
                            .map_or_else(|| ident.clone(), |alias| alias.name.clone())
                    })
                }
                TableFactor::NestedJoin {
                    table_with_joins,
                    alias,
                } => self
                    .joined_work_table_reference(table_with_joins, cte_name)
                    .map(|inner| {
                        alias.as_ref().map_or(inner, |alias| alias.name.clone())
                    }),
                _ => None,
            })
    }

    /// Apply column aliases to a schema, returning a new schema with the aliased names
    fn apply_column_aliases_to_schema(
        &self,
        schema: &Schema,
        column_aliases: &[Ident],
    ) -> Result<SchemaRef> {
        let fields = schema.fields();
        if column_aliases.len() > fields.len() {
            return refusal_err!("42P10",
                "Source table contains {} columns but {} names given as column alias",
                fields.len(),
                column_aliases.len()
            );
        }

        let new_fields: Vec<Field> = fields
            .iter()
            .enumerate()
            .map(|(i, field)| {
                if i < column_aliases.len() {
                    let new_name =
                        self.ident_normalizer.normalize(column_aliases[i].clone());
                    Field::new(new_name, field.data_type().clone(), field.is_nullable())
                        .with_metadata(field.metadata().clone())
                } else {
                    field.as_ref().clone()
                }
            })
            .collect();

        Ok(Arc::new(Schema::new_with_metadata(
            new_fields,
            schema.metadata().clone(),
        )))
    }

    /// Inject column aliases into a SetExpr's projection items.
    /// This modifies the AST so that SELECT items get unique names based on the provided aliases.
    /// For example, `SELECT 1, 0, 1` with aliases `(n, a, b)` becomes `SELECT 1 AS n, 0 AS a, 1 AS b`.
    fn inject_column_aliases_into_set_expr(
        &self,
        mut set_expr: SetExpr,
        column_aliases: &[Ident],
    ) -> Result<SetExpr> {
        match &mut set_expr {
            SetExpr::Select(select) => {
                let projection = &mut select.projection;
                // Apply aliases to projection items by position
                for (i, alias) in column_aliases.iter().enumerate() {
                    if i < projection.len() {
                        let item = &mut projection[i];
                        // Convert the item to have an alias
                        *item = match std::mem::replace(
                            item,
                            SelectItem::Wildcard(Default::default()),
                        ) {
                            SelectItem::UnnamedExpr(expr) => SelectItem::ExprWithAlias {
                                expr,
                                alias: alias.clone(),
                            },
                            SelectItem::ExprWithAlias { expr, alias: _ } => {
                                // Replace existing alias with the CTE column alias
                                SelectItem::ExprWithAlias {
                                    expr,
                                    alias: alias.clone(),
                                }
                            }
                            other => other, // Keep wildcards and qualified wildcards as-is
                        };
                    }
                }
                Ok(set_expr)
            }
            SetExpr::Values(_) => {
                // For VALUES, we can't easily inject aliases at the AST level.
                // The caller will need to handle aliasing after compilation.
                Ok(set_expr)
            }
            _ => {
                // For other SetExpr types (nested set operations), return as-is
                Ok(set_expr)
            }
        }
    }
}

/// A recursive WITH item's SEARCH and CYCLE clauses, checked against the
/// item's column list as PostgreSQL's `analyzeCTE` checks them.
struct SearchCycle<'a> {
    /// The item's column names, in order
    column_names: Vec<String>,
    search: Option<Search<'a>>,
    cycle: Option<Cycle<'a>>,
}

struct Search<'a> {
    clause: &'a SearchClause,
    /// The sequence column's name
    sequence: String,
}

struct Cycle<'a> {
    clause: &'a CycleClause,
    /// `USING`: the path column as written
    path_ident: &'a Ident,
    /// The mark column's name
    mark: String,
    /// The path column's name
    path: String,
    values: CycleMark,
}

/// The values a CYCLE clause stores in its mark column, of the mark type.
struct CycleMark {
    /// `TO`: the mark of a row whose cycle columns were already on its path
    cycle: Expr,
    /// `DEFAULT`: the mark of every other row
    non_cycle: Expr,
}

impl<'a> SearchCycle<'a> {
    fn new(
        column_names: Vec<String>,
        search: Option<&'a SearchClause>,
        cycle: Option<(&'a CycleClause, CycleMark)>,
        normalizer: &IdentNormalizer,
    ) -> Result<Self> {
        let search = search
            .map(|clause| -> Result<Search<'a>> {
                check_clause_columns(
                    "search",
                    &clause.by_columns,
                    &column_names,
                    normalizer,
                )?;
                let sequence = normalizer.normalize(clause.set_column.clone());
                if column_names.contains(&sequence) {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!(
                            "search sequence column name \"{sequence}\" already used in WITH query column list"
                        ),
                    ));
                }
                Ok(Search { clause, sequence })
            })
            .transpose()?;
        let cycle = cycle
            .map(|(clause, values)| -> Result<Cycle<'a>> {
                check_clause_columns(
                    "cycle",
                    &clause.columns,
                    &column_names,
                    normalizer,
                )?;
                let Some(path_ident) = clause.using_column.as_ref() else {
                    return not_impl_err!("CYCLE clause without a USING path column");
                };
                let mark = normalizer.normalize(clause.set_column.clone());
                let path = normalizer.normalize(path_ident.clone());
                if column_names.contains(&mark) {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!(
                            "cycle mark column name \"{mark}\" already used in WITH query column list"
                        ),
                    ));
                }
                if column_names.contains(&path) {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!(
                            "cycle path column name \"{path}\" already used in WITH query column list"
                        ),
                    ));
                }
                if mark == path {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "cycle mark column name and cycle path column name are the same",
                    ));
                }
                Ok(Cycle {
                    clause,
                    path_ident,
                    mark,
                    path,
                    values,
                })
            })
            .transpose()?;
        if let (Some(search), Some(cycle)) = (&search, &cycle) {
            if search.sequence == cycle.mark {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    "search sequence column name and cycle mark column name are the same",
                ));
            }
            if search.sequence == cycle.path {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    "search sequence column name and cycle path column name are the same",
                ));
            }
        }
        Ok(Self {
            column_names,
            search,
            cycle,
        })
    }

    /// The columns the clauses add after the item's own, in PostgreSQL's
    /// order (sequence, mark, path): each as written and by its name.
    fn added_columns(&self) -> Vec<(&Ident, &String)> {
        let mut added = Vec::with_capacity(3);
        if let Some(search) = &self.search {
            added.push((&search.clause.set_column, &search.sequence));
        }
        if let Some(cycle) = &self.cycle {
            added.push((&cycle.clause.set_column, &cycle.mark));
            added.push((cycle.path_ident, &cycle.path));
        }
        added
    }

    /// The work table's schema: the extended non-recursive term's columns,
    /// the added ones readable by name from the recursive term but, as in
    /// PostgreSQL, left out of its `*`.
    fn work_table_schema(&self, static_schema: &DFSchema) -> SchemaRef {
        let fields = static_schema
            .fields()
            .iter()
            .enumerate()
            .map(|(index, field)| {
                if index < self.column_names.len() {
                    return Arc::clone(field);
                }
                let mut metadata = field.metadata().clone();
                metadata.insert(
                    SYSTEM_COLUMN_METADATA_KEY.to_string(),
                    "true".to_string(),
                );
                Arc::new(field.as_ref().clone().with_metadata(metadata))
            })
            .collect::<Vec<FieldRef>>();
        Arc::new(Schema::new_with_metadata(
            fields,
            static_schema.metadata().clone(),
        ))
    }
}

/// A SEARCH or CYCLE clause's column list names columns of the WITH item,
/// each once.
fn check_clause_columns(
    clause: &str,
    columns: &[Ident],
    column_names: &[String],
    normalizer: &IdentNormalizer,
) -> Result<()> {
    let mut seen = HashSet::with_capacity(columns.len());
    for column in columns {
        let name = normalizer.normalize(column.clone());
        if !column_names.contains(&name) {
            return Err(sqlstate_datafusion_err(
                "42601",
                format!("{clause} column \"{name}\" not in WITH query column list"),
            ));
        }
        if !seen.insert(name.clone()) {
            return Err(sqlstate_datafusion_err(
                "42701",
                format!("{clause} column \"{name}\" specified more than once"),
            ));
        }
    }
    Ok(())
}

/// Whether a constant has PostgreSQL's `unknown` type: a string literal no
/// type names, or NULL.
fn is_untyped_constant(constant: &SQLExpr) -> bool {
    match constant {
        SQLExpr::Value(value) => matches!(
            value.value,
            Value::SingleQuotedString(_)
                | Value::DollarQuotedString(_)
                | Value::EscapedStringLiteral(_)
                | Value::UnicodeStringLiteral(_)
                | Value::NationalStringLiteral(_)
                | Value::Null
        ),
        _ => false,
    }
}

/// Whether the select list of `operand`, a term of a recursive query, has an
/// untyped constant that the UNION of the two terms gives its type. Within a
/// set operation or VALUES the constant has got one already.
fn selects_untyped_constant(operand: &SetExpr) -> bool {
    match operand {
        SetExpr::Select(select) => select.projection.iter().any(|item| {
            matches!(
                item,
                SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. }
                    if is_untyped_constant(expr)
            )
        }),
        SetExpr::Query(query) => selects_untyped_constant(query.body.as_ref()),
        _ => false,
    }
}

fn with_query_not_recursive() -> DataFusionError {
    sqlstate_datafusion_err("42601", "WITH query is not recursive")
}

/// Whether an operand of the UNION is a set operation rather than a single
/// query. A parenthesized set operation with its own ORDER BY, LIMIT, locking
/// or WITH is a subquery, as in PostgreSQL's set-operation tree.
fn is_set_operation(operand: &SetExpr) -> bool {
    match operand {
        SetExpr::SetOperation { .. } => true,
        SetExpr::Query(query) => {
            query_is_bare(query) && is_set_operation(query.body.as_ref())
        }
        _ => false,
    }
}

/// The SELECT a UNION operand is, through parentheses without clauses of
/// their own.
fn union_operand_select(operand: &SetExpr) -> Option<&Select> {
    match operand {
        SetExpr::Select(select) => Some(select.as_ref()),
        SetExpr::Query(query) if query_is_bare(query) => {
            union_operand_select(query.body.as_ref())
        }
        _ => None,
    }
}

fn query_is_bare(query: &Query) -> bool {
    query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty()
        && query.for_clause.is_none()
}

/// `expr` renamed `name`, keeping any metadata its alias carries.
fn renamed(expr: Expr, name: &str) -> Expr {
    match expr {
        Expr::Alias(alias) => Expr::Alias(
            Alias::new(*alias.expr, None::<&str>, name).with_metadata(alias.metadata),
        ),
        other => other.alias(name),
    }
}

/// `expr` yielding a value of `target`'s type and type metadata. A record or
/// path built over it then has the type the non-recursive term built.
fn aligned_to(expr: Expr, schema: &DFSchema, target: &FieldRef) -> Result<Expr> {
    let (_, field) = expr.to_field(schema)?;
    let same =
        field.data_type() == target.data_type() && field.metadata() == target.metadata();
    if same {
        return Ok(expr);
    }
    Ok(Expr::Cast(Cast::new_from_field(
        Box::new(expr),
        Arc::clone(target),
    )))
}

/// The depth element of a breadth-first search sequence record.
fn breadth_first_depth_field(sequence: &FieldRef) -> Result<FieldRef> {
    match sequence.data_type() {
        DataType::Struct(fields) if !fields.is_empty() => Ok(Arc::clone(&fields[0])),
        other => internal_err!("breadth-first search sequence planned as {other}"),
    }
}

fn identifier(ident: &Ident) -> SQLExpr {
    SQLExpr::Identifier(ident.clone())
}

/// `ROW(elements)`
fn row_constructor(elements: impl IntoIterator<Item = SQLExpr>) -> SQLExpr {
    SQLExpr::Function(Function {
        name: ObjectName::from(vec![Ident::new("row")]),
        uses_odbc_syntax: false,
        parameters: FunctionArguments::None,
        args: FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args: elements
                .into_iter()
                .map(|element| FunctionArg::Unnamed(FunctionArgExpr::Expr(element)))
                .collect(),
            clauses: vec![],
            close_paren_token: AttachedToken::empty(),
        }),
        filter: None,
        null_treatment: None,
        nth_value_order: None,
        over: None,
        within_group: vec![],
        extent: AttachedToken::empty(),
    })
}

/// `ARRAY[element]`
fn one_element_array(element: SQLExpr) -> SQLExpr {
    SQLExpr::Array(Array {
        elem: vec![element],
        named: true,
        extent: AttachedToken::empty(),
    })
}

/// `left || right`
fn concatenation(left: SQLExpr, right: SQLExpr) -> SQLExpr {
    SQLExpr::BinaryOp {
        left: SQLBox::new(left),
        op: BinaryOperator::StringConcat,
        right: SQLBox::new(right),
        op_token: AttachedToken::empty(),
    }
}

/// `CAST(0 AS BIGINT)`: the depth of the non-recursive term's rows.
fn initial_depth() -> SQLExpr {
    SQLExpr::Cast {
        kind: CastKind::Cast,
        expr: SQLBox::new(SQLExpr::Value(
            Value::Number("0".to_string(), false).with_empty_span(),
        )),
        data_type: SQLDataType::BigInt(None),
        format: None,
        extent: AttachedToken::empty(),
    }
}

/// `(sequence).f1 + 1`: one more than the depth a breadth-first sequence
/// record carries in its first field.
fn next_depth(sequence: &Ident) -> SQLExpr {
    SQLExpr::BinaryOp {
        // Parenthesized, the sequence is the value whose field is read;
        // `sequence.f1` would name a relation `sequence`.
        left: SQLBox::new(SQLExpr::CompoundFieldAccess {
            root: SQLBox::new(SQLExpr::Nested(
                SQLBox::new(identifier(sequence)),
                AttachedToken::empty(),
            )),
            access_chain: vec![AccessExpr::Dot(SQLExpr::Identifier(Ident::new("f1")))],
            suffix_token: AttachedToken::empty(),
        }),
        op: BinaryOperator::Plus,
        right: SQLBox::new(SQLExpr::Value(
            Value::Number("1".to_string(), false).with_empty_span(),
        )),
        op_token: AttachedToken::empty(),
    }
}

/// The order in which to plan the items of a recursive WITH list: each item
/// after every other item it references, as PostgreSQL's `TopologicalSort`
/// orders the list it keeps and prints. An item's reference to itself is its
/// recursion and imposes no order. Keep that fact with its index: an ordinary
/// UNION in the same list has no work table and resolves both inputs together.
/// A cycle between distinct items is unsupported mutual recursion.
fn with_list_dependency_order(
    ctes: &[Cte],
    cte_names: &[String],
    normalizer: &IdentNormalizer,
) -> Result<Vec<(usize, bool)>> {
    let mut dependencies = Vec::with_capacity(ctes.len());
    let mut order = Vec::with_capacity(ctes.len());
    for (idx, cte) in ctes.iter().enumerate() {
        let mut referenced = referenced_items(cte, cte_names, normalizer);
        order.push((idx, referenced.remove(&idx)));
        dependencies.push(referenced);
    }
    // Each position takes the first item from there on whose dependencies are
    // all placed, swapping it with the item that held the position.
    for position in 0..order.len() {
        let Some(found) = (position..order.len())
            .find(|&candidate| dependencies[order[candidate].0].is_empty())
        else {
            return not_impl_err!(
                "mutual recursion between WITH items is not implemented"
            );
        };
        order.swap(position, found);
        let placed = order[position].0;
        for &(later, _) in &order[position + 1..] {
            dependencies[later].remove(&placed);
        }
    }
    Ok(order)
}

/// The positions in its WITH list of the items `cte`'s query names by bare
/// name, outside the scope of a WITH nested in it that declares the name.
fn referenced_items(
    cte: &Cte,
    cte_names: &[String],
    normalizer: &IdentNormalizer,
) -> HashSet<usize> {
    let mut referenced = WithListReferences {
        names: cte_names,
        normalizer,
        shadowed: Vec::new(),
        referenced: HashSet::new(),
    };
    let _ = cte.query.walk(&mut referenced);
    referenced.referenced
}

/// Whether the item `cte`, at `idx` of a WITH list written without
/// `RECURSIVE` and named `cte_name`, is recursive in a dialect whose items
/// recurse by reading themselves, as Oracle's recursive subquery factoring
/// does. Oracle 23ai resolves the list's names top to bottom: an item that
/// names an item declared after it is ORA-32031, even when a table of that
/// name exists. An item that names itself is recursive, a table of its name
/// notwithstanding; it declares its column names (ORA-32039) and is the
/// UNION ALL (ORA-32040) of exactly two branches (ORA-32041).
fn self_referencing_item(
    cte: &Cte,
    idx: usize,
    cte_name: &str,
    cte_names: &[String],
    normalizer: &IdentNormalizer,
) -> Result<bool> {
    let referenced = referenced_items(cte, cte_names, normalizer);
    if referenced.iter().any(|&other| other > idx) {
        return Err(sqlstate_datafusion_err(
            "42000",
            "ORA-32031: illegal reference of a query name in WITH clause",
        ));
    }
    if !referenced.contains(&idx) {
        return Ok(false);
    }
    if cte.alias.columns.is_empty() {
        return Err(sqlstate_datafusion_err(
            "42000",
            format!(
                "ORA-32039: missing column alias list in recursive WITH clause element {cte_name}"
            ),
        ));
    }
    match cte.query.body.as_ref() {
        SetExpr::SetOperation {
            op: SetOperator::Union,
            set_quantifier: SetQuantifier::All,
            left,
            ..
        } => {
            if is_set_operation(left.as_ref()) {
                return Err(sqlstate_datafusion_err(
                    "42000",
                    format!(
                        "ORA-32041: UNION ALL operation in recursive WITH clause element {cte_name} must have only two branches."
                    ),
                ));
            }
            Ok(true)
        }
        _ => Err(sqlstate_datafusion_err(
            "42000",
            format!(
                "ORA-32040: missing UNION ALL in recursive WITH clause element {cte_name}"
            ),
        )),
    }
}

/// Collects which items of a WITH list a query references by their bare
/// name, ignoring names a WITH nested inside the query shadows.
struct WithListReferences<'a> {
    names: &'a [String],
    normalizer: &'a IdentNormalizer,
    shadowed: Vec<Vec<String>>,
    referenced: HashSet<usize>,
}

impl Visitor for WithListReferences<'_> {
    type Break = ();

    fn pre_visit_query(&mut self, query: &Query) -> ControlFlow<()> {
        let inner_names = query
            .with
            .as_deref()
            .map(|with| {
                with.cte_tables
                    .iter()
                    .map(|cte| self.normalizer.normalize(cte.alias.name.clone()))
                    .collect()
            })
            .unwrap_or_default();
        self.shadowed.push(inner_names);
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.shadowed.pop();
        ControlFlow::Continue(())
    }

    fn pre_visit_relation(&mut self, relation: &ObjectName) -> ControlFlow<()> {
        let [part] = relation.0.as_slice() else {
            return ControlFlow::Continue(());
        };
        let Some(ident) = part.as_ident() else {
            return ControlFlow::Continue(());
        };
        let name = self.normalizer.normalize(ident.clone());
        if self.shadowed.iter().any(|scope| scope.contains(&name)) {
            return ControlFlow::Continue(());
        }
        if let Some(idx) = self.names.iter().position(|cte_name| *cte_name == name) {
            self.referenced.insert(idx);
        }
        ControlFlow::Continue(())
    }
}

/// Whether `plan` reads `work_table`, the relation a recursive term's
/// references to its item are planned as: a scan of the work table's source,
/// or planned as written, a reference to the item. Relation planning rebuilds
/// an extension node it passes through, so a reference is recognized by what
/// it reads rather than by the node it was cloned from.
/// `work_table`'s columns with each one nullable that `returned`, the
/// columns the recursive term returns, has nullable. `None` where no column
/// changes.
fn nullable_as_returned(
    work_table: &SchemaRef,
    returned: &DFSchema,
) -> Option<SchemaRef> {
    let gains_null = |held: &FieldRef, returned: &FieldRef| {
        returned.is_nullable() && !held.is_nullable()
    };
    let columns = || work_table.fields().iter().zip(returned.fields());
    if !columns().any(|(held, returned)| gains_null(held, returned)) {
        return None;
    }
    let mut fields: Vec<FieldRef> = work_table.fields().iter().cloned().collect();
    for (field, (held, returned)) in fields.iter_mut().zip(columns()) {
        if gains_null(held, returned) {
            *field = Arc::new(held.as_ref().clone().with_nullable(true));
        }
    }
    Some(Arc::new(Schema::new_with_metadata(
        fields,
        work_table.metadata().clone(),
    )))
}

fn has_work_table_reference(plan: &LogicalPlan, work_table: &LogicalPlan) -> bool {
    let mut has_reference = false;
    let mut entered = EnteredQueries::default();
    plan.apply(|node| {
        let reads_work_table = match (node, work_table) {
            (LogicalPlan::TableScan(scan), LogicalPlan::TableScan(work_table)) => {
                Arc::ptr_eq(&scan.source, &work_table.source)
            }
            (LogicalPlan::Extension(extension), LogicalPlan::Extension(work_table)) => {
                extension.node.as_ref() == work_table.node.as_ref()
            }
            _ => false,
        };
        if reads_work_table {
            has_reference = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(entered.below(node))
    })
    // Closure always return Ok
    .unwrap();
    has_reference
}
