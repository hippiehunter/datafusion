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

//! PostgreSQL's rewrite rules over bound plans.
//!
//! A rule's `NEW` and `OLD` are relations of the statement that fired it:
//! one row per row the statement inserts, updates or deletes, the row it
//! writes under `new` and the row it replaces under `old`. They are planned
//! from that statement's own binding, so `NEW.c` reads the column the
//! statement's target list fills (a column it omits reads the column's
//! default) and `OLD.c` the stored column, whatever the action's text spells
//! around them: scoping decides what a name means, never its spelling.
//!
//! A rule action is planned with those rows in its scope, restricted to the
//! rows the rule's qualification holds for. An `UPDATE` or `DELETE` action
//! joins them beside its own `FROM`/`USING` relations; an `INSERT` action's
//! source is planned once per row of them, as a lateral relation. Each action
//! plans the firing statement's rows anew, so whatever that statement
//! computes is computed again for every action, as PostgreSQL computes it.
//!
//! The statement a conditional `INSTEAD` rule claims rows from is planned to
//! write only the rows none of those rules' qualifications is true for, and
//! an action that answers the firing statement's `RETURNING` list reads each
//! of the rule relation's columns from the action's own `RETURNING` entry at
//! that column's position.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::dml_carry::{
    ReturningList, ReturningReads, ReturningScope, ReturningStatement, returning_output,
};
use crate::planner::{
    ContextProvider, DmlViewEvent, PlannerContext, SqlToRel, WholeRowSource,
};
use crate::statement::{substitute_bound_view_reads, view_expression_scope_under};

use arrow::datatypes::{FieldRef, Schema};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, Spans, TableReference, internal_err,
    not_impl_err, sqlstate_datafusion_err,
};
use datafusion_expr::builder::subquery_alias;
use datafusion_expr::logical_plan::builder::project;
use datafusion_expr::utils::is_system_column;
use datafusion_expr::{
    EmptyRelation, Expr, ExprSchemable, Extension, Filter, LogicalPlan,
    LogicalPlanBuilder, Subquery, UserDefinedLogicalNodeCore, lit,
};
use sqlparser::ast::{
    Expr as SQLExpr, FromTable, Ident, ObjectName, Query, SetExpr, Statement,
    TableFactor, TableObject,
};

/// The relation a rule reads the row a statement writes under.
pub const RULE_NEW_RELATION: &str = "new";
/// The relation a rule reads the row a statement replaces under.
pub const RULE_OLD_RELATION: &str = "old";
/// The name an `INSERT` action's own source rows are read under beside its
/// rule's rows: PostgreSQL's name for the sub-select of an `INSERT`.
const ACTION_SOURCE_RELATION: &str = "*SELECT*";

/// The rows a statement firing a rewrite rule writes, as the rule's `NEW`
/// and `OLD` relations: the `new.<column>` fields of a row hold the row the
/// statement writes (an `INSERT`'s or an `UPDATE`'s), the `old.<column>`
/// fields the row it replaces (an `UPDATE`'s or a `DELETE`'s).
#[derive(Debug, Clone)]
pub struct RuleRows {
    plan: LogicalPlan,
    /// The rule's relation, whose row type `new` and `old` are rows of, as
    /// PostgreSQL's rule range table holds them as entries of that relation:
    /// their whole-row values are of that type. `None` where the rows are
    /// the computed rows of a statement firing the rule.
    relation: Option<TableReference>,
    /// The columns of the relation it names that the statement firing the
    /// rule reads, for its own conditions and values.
    target_reads: Vec<String>,
}

impl RuleRows {
    /// The plan producing the rows.
    pub fn plan(&self) -> &LogicalPlan {
        &self.plan
    }

    /// The columns of the relation it names that the statement firing the
    /// rule reads.
    pub fn target_reads(&self) -> &[String] {
        &self.target_reads
    }

    /// Record in `planner_context` that `new` and `old` are rows of the
    /// rule's relation, so their whole-row values carry its row type.
    pub(crate) fn declare_row_sources(&self, planner_context: &mut PlannerContext) {
        let Some(relation) = &self.relation else {
            return;
        };
        for (qualifier, _) in self.plan.schema().iter() {
            if let Some(qualifier) = qualifier {
                planner_context.set_whole_row_source(
                    qualifier.clone(),
                    Some(WholeRowSource::Relation(relation.clone())),
                );
            }
        }
    }

    /// The rows as the action of a rule reads them while it is planned: a
    /// leaf of their columns standing where they are read, so the rule
    /// owner's privileges can be given to the action's own relations alone
    /// ([`Self::read_in`]). The statement that fired the rule reads its rows
    /// with its own user's privileges, as PostgreSQL checks them.
    pub fn stand_in(&self) -> RuleRows {
        RuleRows {
            plan: LogicalPlan::Extension(Extension {
                node: Arc::new(RuleRowsStandIn {
                    schema: Arc::clone(self.plan.schema()),
                }),
            }),
            relation: self.relation.clone(),
            target_reads: self.target_reads.clone(),
        }
    }

    /// A rule's rows as its stored definition reads them: a leaf of `schema`,
    /// the columns of the rule's relation `relation` under `new` and `old`,
    /// standing for the rows of whichever statement fires the rule. The
    /// definition is planned over it to be printed
    /// ([`SqlToRel::plan_rule_as_written`]), never to run.
    pub fn stand_in_of(schema: DFSchemaRef, relation: TableReference) -> RuleRows {
        RuleRows {
            plan: LogicalPlan::Extension(Extension {
                node: Arc::new(RuleRowsStandIn { schema }),
            }),
            relation: Some(relation),
            target_reads: Vec::new(),
        }
    }

    /// These rows with `read` applied to their plan: how a host that runs a
    /// rule's actions as statements of the rule's owner gives the relations
    /// of the statement that fired the rule the identity of that statement's
    /// user, before the actions are planned over them.
    pub fn read_with(
        self,
        read: impl FnOnce(LogicalPlan) -> Result<LogicalPlan>,
    ) -> Result<RuleRows> {
        Ok(RuleRows {
            plan: read(self.plan)?,
            ..self
        })
    }

    /// `action`, planned over [`Self::stand_in`], reading these rows where
    /// it reads the stand-in.
    pub fn read_in(&self, action: LogicalPlan) -> Result<LogicalPlan> {
        action
            .transform_up_with_subqueries(|node| match &node {
                LogicalPlan::Extension(extension)
                    if extension
                        .node
                        .as_any()
                        .downcast_ref::<RuleRowsStandIn>()
                        .is_some() =>
                {
                    Ok(Transformed::yes(self.plan.clone()))
                }
                _ => Ok(Transformed::no(node)),
            })
            .map(|transformed| transformed.data)
    }
}

/// Where a rule action reads its rule's rows while its own relations are
/// planned ([`RuleRows::stand_in`]). It never outlives that planning.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct RuleRowsStandIn {
    schema: DFSchemaRef,
}

impl PartialOrd for RuleRowsStandIn {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self == other).then_some(Ordering::Equal)
    }
}

impl UserDefinedLogicalNodeCore for RuleRowsStandIn {
    fn name(&self) -> &str {
        "RuleRows"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RuleRows")
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return internal_err!("RuleRows is a leaf without expressions");
        }
        Ok(self.clone())
    }
}

/// A rule's `NEW` and `OLD` in the scope of a statement planned for it: the
/// rows of the statement that fired the rule, restricted to those the rule's
/// qualification holds for.
#[derive(Debug, Clone, Copy)]
pub struct RuleScope<'a> {
    pub rows: &'a RuleRows,
    /// The rule's `WHERE` condition, written over `NEW` and `OLD`.
    pub qualification: Option<&'a SQLExpr>,
}

/// What becomes of the `RETURNING` list of a statement planned for a rule.
#[derive(Debug, Clone, Copy)]
pub enum RuleReturning<'a> {
    /// The statement returns its own list: what is left of a firing statement.
    Own,
    /// The statement returns nothing: an action whose list no statement asks
    /// for.
    Dropped,
    /// The action's list answers the `RETURNING` list of `firing`, the
    /// statement that fired the action's rule, which is on `relation`, by its
    /// catalog key: the relation the statement names, or one the write is
    /// passed on to through that view.
    Answers {
        firing: &'a Statement,
        relation: &'a str,
    },
}

/// What the rewrite rules on the relation a statement writes make of that one
/// statement, as the host's rule catalog decides it (PostgreSQL's `fireRules`
/// over the relation's rules for the statement's event, in name order). The
/// planner applies it to a write a WITH query holds
/// ([`ContextProvider::dml_rules`]); the host applies it to a statement of
/// its own.
///
/// [`ContextProvider::dml_rules`]: crate::planner::ContextProvider::dml_rules
#[derive(Debug, Clone)]
pub struct DmlRules {
    /// The catalog key of the relation the rules are on, or the last such
    /// relation where the statement passes several on its way through views.
    pub relation: String,
    /// The relation's own name, as a message names it.
    pub relation_name: String,
    /// The command the statement is: `INSERT`, `UPDATE` or `DELETE`.
    pub command: &'static str,
    /// The actions of the rules that fire, in rule name order.
    pub actions: Vec<DmlRuleAction>,
    /// What becomes of the statement itself.
    pub statement: DmlRuleOutcome,
}

/// One action of a rule that fires.
#[derive(Debug, Clone)]
pub struct DmlRuleAction {
    /// The rule's qualification, written over `NEW` and `OLD`.
    pub qualification: Option<SQLExpr>,
    /// The action: an `INSERT`, `UPDATE` or `DELETE` reading `NEW` and `OLD`.
    pub command: Statement,
    /// Whether an `INSTEAD` rule owns it.
    pub instead: bool,
}

/// What the rules leave of the statement that fired them.
#[derive(Debug, Clone)]
pub enum DmlRuleOutcome {
    /// It runs as written.
    Unchanged,
    /// It writes only the rows none of these qualifications of its
    /// conditional `INSTEAD` rules is true for.
    Unclaimed(Vec<SQLExpr>),
    /// An unconditional `INSTEAD` rule replaced it.
    Replaced,
}

impl DmlRules {
    /// How many statements the rules make of the statement: its actions,
    /// and the statement itself unless a rule replaced it.
    fn products(&self) -> usize {
        self.actions.len()
            + usize::from(!matches!(self.statement, DmlRuleOutcome::Replaced))
    }
}

/// Where a write a WITH query holds stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WriteUnderWith {
    /// A data-modifying item of the statement's WITH list.
    Item,
    /// The statement's own write, under its WITH list; `holds_writes` when
    /// the list holds data-modifying items.
    Body { holds_writes: bool },
}

/// How a rewrite rule shapes the planning of an `INSERT`, `UPDATE` or
/// `DELETE`.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct DmlRulePlanning<'a> {
    /// The `NEW` and `OLD` the statement reads, when it is a rule's action
    /// (or a statement such an action fires a rule with).
    pub(crate) scope: Option<RuleScope<'a>>,
    pub(crate) mode: DmlRuleMode<'a>,
}

impl DmlRulePlanning<'_> {
    /// Whether the statement is planned as the rows it writes rather than
    /// as the write.
    pub(crate) fn plans_rows(&self) -> bool {
        matches!(self.mode, DmlRuleMode::Rows { .. })
    }

    /// Whether those rows are of the relation the statement names, whatever
    /// that is.
    pub(crate) fn plans_named_rows(&self) -> bool {
        matches!(self.mode, DmlRuleMode::Rows { of: None })
    }

    /// The catalog key of the relation the statement is planned as the rows
    /// of, if it is and that is told.
    pub(crate) fn rows_of(&self) -> Option<&str> {
        match self.mode {
            DmlRuleMode::Rows { of } => of,
            DmlRuleMode::Write | DmlRuleMode::Unclaimed(_) => None,
        }
    }
}

/// What a statement firing a rule is planned as.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) enum DmlRuleMode<'a> {
    /// The write itself.
    #[default]
    Write,
    /// The rows the statement writes, as its rule's `NEW` and `OLD`
    /// ([`RuleRows`]), and no write: rows of the relation of the catalog key
    /// `of`, the one the statement names or one the write is passed on to
    /// through that view; `None` for the one it names.
    Rows { of: Option<&'a str> },
    /// The write of only the rows none of these qualifications of
    /// conditional `INSTEAD` rules is true for, each written over the
    /// statement's `NEW` and `OLD`.
    Unclaimed(&'a [SQLExpr]),
}

/// The binding of a stored rule's text, which the provider reads as it reads
/// its other stored definitions for as long as this lives.
struct RuleText<'p>(&'p dyn ContextProvider);

impl<'p> RuleText<'p> {
    fn entered(provider: &'p dyn ContextProvider) -> Self {
        provider.enter_rule_text();
        Self(provider)
    }
}

impl Drop for RuleText<'_> {
    fn drop(&mut self) {
        self.0.leave_rule_text();
    }
}

/// What a rule's `NEW.<column>` and `OLD.<column>` stand for in the plan of
/// the statement that fired it: an expression over that plan's input.
#[derive(Debug, Default)]
pub(crate) struct RuleRowValues {
    old: Vec<(String, Expr)>,
    new: Vec<(String, Expr)>,
}

impl RuleRowValues {
    pub(crate) fn new(old: Vec<(String, Expr)>, new: Vec<(String, Expr)>) -> Self {
        Self { old, new }
    }

    fn value(&self, column: &Column) -> Option<&Expr> {
        let relation = column.relation.as_ref()?;
        let TableReference::Bare { table } = relation else {
            return None;
        };
        let side = match table.as_ref() {
            RULE_NEW_RELATION => &self.new,
            RULE_OLD_RELATION => &self.old,
            _ => return None,
        };
        side.iter()
            .find(|(name, _)| name == &column.name)
            .map(|(_, value)| value)
    }

    /// The rows themselves, one row per row of `input`.
    pub(crate) fn rows_over(&self, input: LogicalPlan) -> Result<LogicalPlan> {
        let side = |relation: &str, values: &[(String, Expr)]| {
            values
                .iter()
                .map(|(name, value)| {
                    value
                        .clone()
                        .unalias()
                        .alias_qualified(Some(TableReference::bare(relation)), name)
                })
                .collect::<Vec<_>>()
        };
        let mut exprs = side(RULE_OLD_RELATION, &self.old);
        exprs.extend(side(RULE_NEW_RELATION, &self.new));
        project(input, exprs)
    }

    /// `expr`, written over the rows, with each of the rows' columns
    /// replaced by what it stands for over the statement's input. A
    /// subquery reads such a column as a reference to that input's row, so
    /// a column standing for a computed value is no reference it can make.
    fn substitute(&self, expr: Expr) -> Result<Expr> {
        expr.transform_up(|mut expr| {
            if let Expr::Column(column) = &expr
                && let Some(value) = self.value(column)
            {
                return Ok(Transformed::yes(value.clone().unalias()));
            }
            if let Some(subquery) = expr.subquery_mut() {
                self.substitute_outer_references(subquery)?;
                return Ok(Transformed::yes(expr));
            }
            Ok(Transformed::no(expr))
        })
        .map(|transformed| transformed.data)
    }

    fn substitute_outer_references(&self, subquery: &mut Subquery) -> Result<()> {
        let plan = subquery.subquery.as_ref().clone();
        let plan = plan
            .transform_up_with_subqueries(|plan| {
                plan.map_expressions(|expr| {
                    expr.transform_up(|expr| self.outer_reference(expr))
                })
            })?
            .data;
        subquery.subquery = Arc::new(plan);
        subquery.outer_ref_columns = std::mem::take(&mut subquery.outer_ref_columns)
            .into_iter()
            .map(|expr| {
                self.outer_reference(expr)
                    .map(|transformed| transformed.data)
            })
            .collect::<Result<_>>()?;
        Ok(())
    }

    fn outer_reference(&self, mut expr: Expr) -> Result<Transformed<Expr>> {
        if let Some(subquery) = expr.subquery_mut() {
            subquery.outer_ref_columns = std::mem::take(&mut subquery.outer_ref_columns)
                .into_iter()
                .map(|expr| {
                    self.outer_reference(expr)
                        .map(|transformed| transformed.data)
                })
                .collect::<Result<_>>()?;
            return Ok(Transformed::yes(expr));
        }
        let Expr::OuterReferenceColumn(field, column) = expr else {
            return Ok(Transformed::no(expr));
        };
        match self.value(&column).map(|value| value.clone().unalias()) {
            None => Ok(Transformed::no(Expr::OuterReferenceColumn(field, column))),
            Some(Expr::Column(value)) => {
                Ok(Transformed::yes(Expr::OuterReferenceColumn(field, value)))
            }
            Some(_) => not_impl_err!(
                "a subquery of a rule qualification reading {}.{}, which the statement \
                 computes",
                column
                    .relation
                    .as_ref()
                    .map_or("", |relation| relation.table()),
                column.name
            ),
        }
    }
}

/// A rule's rows joined beside an `UPDATE` or `DELETE` action's own
/// relations.
#[derive(Debug)]
pub(crate) struct RuleRowsBeside {
    rows_schema: DFSchemaRef,
    /// The action's own relations, which its names are bound over.
    statement_scan: LogicalPlan,
}

impl RuleRowsBeside {
    /// The action's own relations, which its names are bound over.
    pub(crate) fn binding_scan(&self) -> &LogicalPlan {
        &self.statement_scan
    }

    /// `source`, which carries the rows beside the action's relations, with
    /// only the action's relations' columns: the scope a `RETURNING` list
    /// binds in.
    pub(crate) fn binding_plan(&self, source: &LogicalPlan) -> Result<LogicalPlan> {
        let columns = source
            .schema()
            .iter()
            .filter(|(qualifier, _)| {
                qualifier.is_none_or(|qualifier| {
                    !self.rows_schema.iter().any(|(rows, _)| {
                        rows.is_some_and(|rows| rows.resolved_eq(qualifier))
                    })
                })
            })
            .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
            .collect::<Vec<_>>();
        project(source.clone(), columns)
    }

    /// `expr`, bound over the action's relations with the rows as its
    /// enclosing scope, reading the rows' columns from the input that joins
    /// them. A subquery of `expr` keeps reading them as the row of its
    /// enclosing query, which that input is.
    pub(crate) fn read_in_place(&self, expr: Expr) -> Result<Expr> {
        expr.transform(|expr| match expr {
            Expr::OuterReferenceColumn(field, column) => {
                if self.rows_schema.has_column(&column) {
                    Ok(Transformed::yes(Expr::Column(column)))
                } else {
                    Ok(Transformed::no(Expr::OuterReferenceColumn(field, column)))
                }
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
    }
}

impl SqlToRel<'_> {
    /// The rows `statement`, an `INSERT`, `UPDATE` or `DELETE` that fires a
    /// rule, writes: the rule's `NEW` and `OLD`. `of` is the catalog key of
    /// the relation the rule is on, which the statement names or passes its
    /// write on to through views, `None` for the relation it names. `scope`
    /// is the `NEW` and `OLD` the statement itself reads when it is another
    /// rule's action.
    pub fn plan_rule_rows(
        &self,
        statement: &Statement,
        of: Option<&str>,
        scope: Option<RuleScope<'_>>,
        planner_context: &mut PlannerContext,
    ) -> Result<RuleRows> {
        let plan = self.plan_dml_for_rule(
            statement,
            DmlRulePlanning {
                scope,
                mode: DmlRuleMode::Rows { of },
            },
            false,
            planner_context,
        )?;
        Ok(RuleRows {
            plan,
            relation: None,
            target_reads: planner_context.take_fired_target_reads(),
        })
    }

    /// `statement`, an `INSERT`, `UPDATE` or `DELETE`, planned for the rule
    /// system: an action with its rule's `NEW` and `OLD` in `scope`, or what
    /// is left of a firing statement, writing only the rows none of the
    /// `unclaimed` qualifications of its conditional `INSTEAD` rules is true
    /// for.
    pub fn plan_rule_statement(
        &self,
        statement: &Statement,
        scope: Option<RuleScope<'_>>,
        unclaimed: &[SQLExpr],
        returning: RuleReturning<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let mode = if unclaimed.is_empty() {
            DmlRuleMode::Write
        } else {
            DmlRuleMode::Unclaimed(unclaimed)
        };
        let plans_returning = !matches!(returning, RuleReturning::Dropped);
        let plan = self.plan_dml_for_rule(
            statement,
            DmlRulePlanning { scope, mode },
            plans_returning,
            planner_context,
        )?;
        match returning {
            RuleReturning::Answers { firing, relation } => {
                self.answer_rule_returning(plan, firing, relation, planner_context)
            }
            RuleReturning::Own | RuleReturning::Dropped => Ok(plan),
        }
    }

    /// `statement`, a write a WITH query holds, planned with the rewrite rules
    /// on the relation it writes applied as PostgreSQL's rewriter applies
    /// them there: the write must stay one statement, since the statement
    /// holding the WITH list runs each of the list's writes once. Rules that
    /// leave the write as it is, or leave only the rows no conditional
    /// `INSTEAD` rule claims, keep it; an unconditional `INSTEAD` rule with
    /// one action replaces it with that action, planned over the write's
    /// rows as its `NEW` and `OLD`, whose `RETURNING` list answers the
    /// write's; the action's own rules apply to it in turn. Rules that make
    /// more statements, or none, of an item of the list are refused, as are
    /// rules that make several of the statement's own write.
    pub(crate) fn plan_write_under_with(
        &self,
        statement: &Statement,
        place: WriteUnderWith,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let returns_rows = FiringReturning::of(statement).is_some();
        self.plan_rules_under_with(
            statement,
            None,
            returns_rows,
            place,
            &mut Vec::new(),
            planner_context,
        )
    }

    /// One statement of a write under a WITH query and the rules it fires.
    /// `scope` is the `NEW` and `OLD` it reads when it is a rule's action,
    /// and `fired` the relations and commands whose rules replaced the
    /// statements it replaces.
    fn plan_rules_under_with(
        &self,
        statement: &Statement,
        scope: Option<RuleScope<'_>>,
        returns_rows: bool,
        place: WriteUnderWith,
        fired: &mut Vec<(String, &'static str)>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let returning = if returns_rows {
            RuleReturning::Own
        } else {
            RuleReturning::Dropped
        };
        let Some(rules) = self.context_provider.dml_rules(statement)? else {
            return self.plan_rule_statement(
                statement,
                scope,
                &[],
                returning,
                planner_context,
            );
        };
        let key = (rules.relation.clone(), rules.command);
        if fired.contains(&key) {
            return Err(sqlstate_datafusion_err(
                "42P17",
                format!(
                    "infinite recursion detected in rules for relation \"{}\"",
                    rules.relation_name
                ),
            ));
        }
        refuse_rules_under_with(&rules, place)?;
        match (&rules.statement, rules.actions.first()) {
            (DmlRuleOutcome::Unchanged, _) => self.plan_rule_statement(
                statement,
                scope,
                &[],
                returning,
                planner_context,
            ),
            (DmlRuleOutcome::Unclaimed(conditions), _) => self.plan_rule_statement(
                statement,
                scope,
                conditions,
                returning,
                planner_context,
            ),
            // The statement's own write a rule replaced with nothing writes
            // nothing (refused above when the WITH list holds writes, which
            // the statement would otherwise still run).
            (DmlRuleOutcome::Replaced, None) => {
                let plan = self.plan_rule_statement(
                    statement,
                    scope,
                    &[],
                    RuleReturning::Dropped,
                    planner_context,
                )?;
                writes_no_rows(plan)
            }
            (DmlRuleOutcome::Replaced, Some(action)) => {
                let rows = self.plan_rule_rows(
                    statement,
                    Some(&rules.relation),
                    scope,
                    planner_context,
                )?;
                let stand_in = rows.stand_in();
                fired.push(key);
                let plan = self.plan_rules_under_with(
                    &action.command,
                    Some(RuleScope {
                        rows: &stand_in,
                        qualification: action.qualification.as_ref(),
                    }),
                    returns_rows,
                    place,
                    fired,
                    planner_context,
                )?;
                fired.pop();
                // The action's own relations are read and written with the
                // privileges of the rule's owner; the rows of the statement
                // that fired it, with that statement's user's.
                let plan = self.context_provider.plan_rule_action_reads(
                    &rules.relation,
                    rows.target_reads(),
                    plan,
                )?;
                let plan = rows.read_in(plan)?;
                if returns_rows {
                    self.answer_rule_returning(
                        plan,
                        statement,
                        &rules.relation,
                        planner_context,
                    )
                } else {
                    Ok(plan)
                }
            }
        }
    }

    fn plan_dml_for_rule(
        &self,
        statement: &Statement,
        rule: DmlRulePlanning<'_>,
        plans_returning: bool,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // A statement that reads a rule's `NEW` and `OLD` is the rule's
        // action, as the catalog holds it.
        let _rule_text = rule.scope.map(|_| RuleText::entered(self.context_provider));
        match statement {
            Statement::Insert(insert) => self.insert_statement_to_plan_ref(
                insert,
                rule,
                plans_returning,
                planner_context,
            ),
            Statement::Update(update) => self.update_statement_to_plan_ref(
                update,
                rule,
                plans_returning,
                planner_context,
            ),
            Statement::Delete(delete) => self.delete_statement_to_plan_ref(
                delete,
                rule,
                plans_returning,
                planner_context,
            ),
            other => not_impl_err!(
                "a rule action must be INSERT, UPDATE, DELETE or NOTHING, not {other}"
            ),
        }
    }

    /// The rows of `scope` its rule's qualification holds for.
    fn scoped_rule_rows(
        &self,
        scope: RuleScope<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        scope.rows.declare_row_sources(planner_context);
        let rows = scope.rows.plan.clone();
        let Some(qualification) = scope.qualification else {
            return Ok(rows);
        };
        let predicate =
            self.sql_to_expr_ref(qualification, rows.schema(), planner_context)?;
        Filter::try_new(predicate, Arc::new(rows)).map(LogicalPlan::Filter)
    }

    /// `scan`, an `UPDATE` or `DELETE` action's target joined with its own
    /// `FROM` or `USING` relations, joined with its rule's rows, so the
    /// action's conditions and values read `NEW` and `OLD` beside its own
    /// relations. As in PostgreSQL, `NEW` and `OLD` are reached only by
    /// their names: a column name alone never reads them, and a `*` never
    /// lists them. The action's expressions are therefore bound over its own
    /// relations with the rows as the enclosing scope (`planner_context`
    /// takes them as its outermost query), and read them in place once bound
    /// ([`RuleRowsBeside::read_in_place`]). A relation of the action named
    /// like one of the rule's is the name given twice.
    pub(crate) fn join_rule_rows(
        &self,
        scan: LogicalPlan,
        scope: Option<RuleScope<'_>>,
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Option<RuleRowsBeside>)> {
        let Some(scope) = scope else {
            return Ok((scan, None));
        };
        let rows = self.scoped_rule_rows(scope, planner_context)?;
        refuse_rule_relation_names(scan.schema(), rows.schema())?;
        let rows_schema = Arc::clone(rows.schema());
        planner_context.push_outer_query_schema(Arc::clone(&rows_schema));
        let statement_scan = scan.clone();
        let joined = LogicalPlanBuilder::from(scan).cross_join(rows)?.build()?;
        Ok((
            joined,
            Some(RuleRowsBeside {
                rows_schema,
                statement_scan,
            }),
        ))
    }

    /// An `INSERT` action's source query, planned once per row of its rule's
    /// rows: the query reads `NEW` and `OLD` as the row it is planned for,
    /// and the result is its rows for every such row.
    pub(crate) fn plan_rule_action_source(
        &self,
        source: &Query,
        scope: RuleScope<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let rows = self.scoped_rule_rows(scope, planner_context)?;
        let depth = planner_context.push_outer_query_schema(Arc::clone(rows.schema()));
        let planned = self.query_to_plan_ref(source, planner_context);
        planner_context.pop_outer_query_schema(depth);
        let planned = planned?;
        let outer_ref_columns = planned.all_out_ref_exprs();
        let per_row = if outer_ref_columns.is_empty() {
            planned
        } else {
            LogicalPlan::Subquery(Subquery {
                subquery: Arc::new(planned),
                outer_ref_columns,
                spans: Spans::new(),
            })
        };
        let per_row = subquery_alias(per_row, ACTION_SOURCE_RELATION)?;
        let columns = per_row.schema().columns();
        let joined = LogicalPlanBuilder::from(rows)
            .cross_join(per_row)?
            .build()?;
        project(joined, columns.into_iter().map(Expr::Column))
    }

    /// A filter over `input` keeping the rows none of `conditions`, each
    /// written over the rule rows `values` describes, is true for.
    pub(crate) fn keep_unclaimed_rows(
        &self,
        input: LogicalPlan,
        conditions: &[SQLExpr],
        values: &RuleRowValues,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let rows = values.rows_over(input.clone())?;
        let _rule_text = RuleText::entered(self.context_provider);
        let mut predicate: Option<Expr> = None;
        for condition in conditions {
            let bound =
                self.sql_to_expr_ref(condition, rows.schema(), planner_context)?;
            let unclaimed = Expr::IsNotTrue(Box::new(values.substitute(bound)?));
            predicate = Some(match predicate {
                Some(predicate) => predicate.and(unclaimed),
                None => unclaimed,
            });
        }
        // The statement's own WHERE filter, when it has one, takes the
        // condition as another conjunct: a write reads its filter as the one
        // condition over the rows it scans.
        match (predicate, input) {
            (Some(predicate), LogicalPlan::Filter(filter)) => {
                Filter::try_new(filter.predicate.and(predicate), filter.input)
                    .map(LogicalPlan::Filter)
            }
            (Some(predicate), input) => {
                Filter::try_new(predicate, Arc::new(input)).map(LogicalPlan::Filter)
            }
            (None, input) => Ok(input),
        }
    }

    /// `plan`, a rule action, with its `RETURNING` list answering the one of
    /// `firing`, the statement that fired its rule. The action's list has an
    /// entry per column of `rule_relation`, the rule's relation, each of that
    /// column's type; the firing statement's list reads the relation's
    /// columns, or those of the view it passes its write on to that relation
    /// through, which are computed from them, and each column it reads is the
    /// action's entry at that column's position. Where `firing` is itself an
    /// action that answers another statement's list, what this returns
    /// answers that one in turn, as an action's own list does.
    pub fn answer_rule_returning(
        &self,
        plan: LogicalPlan,
        firing: &Statement,
        rule_relation: &str,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let LogicalPlan::Dml(mut dml) = plan else {
            return internal_err!("a rule action did not plan as a write");
        };
        let Some(entries) = dml.returning_exprs.take() else {
            return internal_err!("the rule action answering RETURNING returns nothing");
        };
        let Some(answered) = FiringReturning::of(firing) else {
            return internal_err!(
                "the statement a rule action answers has no RETURNING list"
            );
        };
        let through = self.context_provider.resolve_dml_view_target(
            answered.relation,
            answered.event,
            &[],
            Some(rule_relation),
        )?;
        let written = match &through {
            Some(target) => &target.base_relation,
            None => answered.relation,
        };
        let table = self.object_name_to_table_reference(written.clone())?;
        let source = self.context_provider.get_table_source(table.clone())?;
        let columns: Vec<FieldRef> = source
            .schema()
            .fields()
            .iter()
            .filter(|field| !is_system_column(field))
            .cloned()
            .collect();
        if entries.len() > columns.len() {
            return Err(sqlstate_datafusion_err(
                "42P17",
                "RETURNING list has too many entries",
            ));
        }
        if entries.len() < columns.len() {
            return Err(sqlstate_datafusion_err(
                "42P17",
                "RETURNING list has too few entries",
            ));
        }
        let mut eval_schema = dml.returning_eval_schema()?;
        let mut values = Vec::with_capacity(columns.len());
        for (position, (entry, column)) in entries.iter().zip(&columns).enumerate() {
            let entry = entry.clone().unalias();
            let entry_type = entry.get_type(eval_schema.as_ref())?;
            if &entry_type != column.data_type() {
                return Err(sqlstate_datafusion_err(
                    "42P17",
                    format!(
                        "RETURNING list's entry {} has different type from column \"{}\"",
                        position + 1,
                        column.name()
                    ),
                ));
            }
            values.push((column.name().clone(), entry));
        }
        let relation = match (answered.alias, &through) {
            (Some(alias), _) => {
                TableReference::bare(self.ident_normalizer.normalize(alias.clone()))
            }
            (None, Some(target)) => TableReference::bare(target.view_name.clone()),
            (None, None) => table,
        };
        let rule_row = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from_qualified_schema(
                relation.clone(),
                &Schema::new(columns),
            )?),
        });
        let binding = match &through {
            Some(target) => {
                view_expression_scope_under(&rule_row, values.len(), target, &relation)?
            }
            None => rule_row.clone(),
        };
        let scope = ReturningScope {
            binding: &binding,
            target: relation.clone(),
            target_width: through
                .as_ref()
                .map_or(values.len(), |target| target.read_expressions.len()),
            statement: answered.statement,
        };
        let bound = self.bind_returning(&scope, answered.list, planner_context)?;
        let entries = values.into_iter().collect::<HashMap<_, _>>();
        let answer = |expr| {
            let expr = match &through {
                Some(target) => substitute_bound_view_reads(
                    expr,
                    target,
                    &relation,
                    rule_row.schema(),
                    entries.len(),
                )?,
                None => expr,
            };
            expr.transform_up(|expr| match expr {
                Expr::Column(column)
                    if column
                        .relation
                        .as_ref()
                        .is_none_or(|qualifier| qualifier.resolved_eq(&relation)) =>
                {
                    match entries.get(&column.name) {
                        Some(entry) => Ok(Transformed::yes(entry.clone())),
                        None => Ok(Transformed::no(Expr::Column(column))),
                    }
                }
                other => Ok(Transformed::no(other)),
            })
            .map(|transformed| transformed.data)
        };
        let exprs = if bound.dual_image {
            // Each column the firing relation shows is a read of the
            // action's row. Move those reads onto the two images exactly
            // as for an automatically updatable view.
            let shown = match &through {
                Some(target) => target
                    .read_expressions
                    .iter()
                    .map(|(name, _)| {
                        let column = Column::new(Some(relation.clone()), name);
                        Ok((name.clone(), answer(Expr::Column(column))?))
                    })
                    .collect::<Result<_>>()?,
                None => entries,
            };
            let target = dml.target.schema();
            let mut reads = ReturningReads::new(
                &scope,
                &bound.rows,
                true,
                &DFSchema::try_from(Arc::clone(&target))?,
                Some(shown),
                None,
            )?;
            reads.inherit_action_sources(dml.input.schema(), target.fields().len());
            let exprs = bound
                .exprs
                .into_iter()
                .map(|expr| reads.read_item(expr))
                .collect::<Result<Vec<_>>>()?;
            (eval_schema, dml.returning_context) =
                reads.dml_row(dml.input.schema(), &target)?;
            exprs
        } else {
            bound
                .exprs
                .into_iter()
                .map(answer)
                .collect::<Result<Vec<_>>>()?
        };
        let (exprs, output_schema) = returning_output(
            exprs,
            &bound.labels,
            &eval_schema,
            dml.input.schema().metadata().clone(),
        )?;
        dml.returning_exprs = Some(exprs);
        dml.returning_columns = Some(bound.labels);
        dml.output_schema = output_schema;
        Ok(LogicalPlan::Dml(dml))
    }
}

/// A firing statement's `RETURNING` list and the relation it reads.
struct FiringReturning<'a> {
    relation: &'a ObjectName,
    event: DmlViewEvent,
    alias: Option<&'a Ident>,
    list: ReturningList<'a>,
    statement: ReturningStatement,
}

impl<'a> FiringReturning<'a> {
    fn of(statement: &'a Statement) -> Option<Self> {
        let (relation, event, alias, returning, kind) = match statement {
            Statement::Insert(insert) => {
                let TableObject::TableName(name) = &insert.table else {
                    return None;
                };
                (
                    name,
                    DmlViewEvent::Insert,
                    insert.table_alias.as_ref(),
                    insert.returning.as_ref(),
                    ReturningStatement::Insert,
                )
            }
            Statement::Update(update) => {
                let TableFactor::Table { name, alias, .. } = &update.table.relation
                else {
                    return None;
                };
                (
                    name,
                    DmlViewEvent::Update,
                    alias.as_ref().map(|alias| &alias.name),
                    update.returning.as_ref(),
                    ReturningStatement::Update,
                )
            }
            Statement::Delete(delete) => {
                let (FromTable::WithFromKeyword(tables)
                | FromTable::WithoutKeyword(tables)) = &delete.from;
                let TableFactor::Table { name, alias, .. } = &tables.first()?.relation
                else {
                    return None;
                };
                (
                    name,
                    DmlViewEvent::Delete,
                    alias.as_ref().map(|alias| &alias.name),
                    delete.returning.as_ref(),
                    ReturningStatement::Delete,
                )
            }
            _ => return None,
        };
        let returning = returning?;
        Some(Self {
            relation,
            event,
            alias,
            list: ReturningList {
                items: &returning.expressions,
                row_aliases: returning.row_aliases.as_deref().unwrap_or_default(),
            },
            statement: kind,
        })
    }
}

/// Refuse the rules of a write under a WITH query that would make other
/// than one statement of it, with PostgreSQL's `RewriteQuery` messages: an
/// item of the list must stay one statement; the statement's own write may
/// become none, but not several, and an action of it inserting the rows of a
/// query cannot take a WITH list holding writes.
fn refuse_rules_under_with(rules: &DmlRules, place: WriteUnderWith) -> Result<()> {
    let products = rules.products();
    match place {
        WriteUnderWith::Item if products == 0 => Err(sqlstate_datafusion_err(
            "0A000",
            "DO INSTEAD NOTHING rules are not supported for data-modifying statements in WITH",
        )),
        WriteUnderWith::Item if products > 1 => {
            let refused = rules.actions.iter().find_map(|action| {
                if !action.instead {
                    Some("DO ALSO rules are not supported for data-modifying statements in WITH")
                } else if action.qualification.is_some() {
                    Some(
                        "conditional DO INSTEAD rules are not supported for data-modifying \
                         statements in WITH",
                    )
                } else {
                    None
                }
            });
            Err(sqlstate_datafusion_err(
                "0A000",
                refused.unwrap_or(
                    "multi-statement DO INSTEAD rules are not supported for data-modifying \
                     statements in WITH",
                ),
            ))
        }
        WriteUnderWith::Item => Ok(()),
        WriteUnderWith::Body { holds_writes } => {
            if holds_writes
                && rules
                    .actions
                    .iter()
                    .any(|action| inserts_query_rows(&action.command))
            {
                return Err(sqlstate_datafusion_err(
                    "0A000",
                    "INSERT ... SELECT rule actions are not supported for queries having \
                     data-modifying statements in WITH",
                ));
            }
            if products > 1 {
                return Err(sqlstate_datafusion_err(
                    "0A000",
                    "WITH cannot be used in a query that is rewritten by rules into multiple \
                     queries",
                ));
            }
            if products == 0 && holds_writes {
                return not_impl_err!(
                    "a DO INSTEAD NOTHING rule on the statement of a query whose WITH list \
                     holds data-modifying statements"
                );
            }
            Ok(())
        }
    }
}

/// Whether `statement` is an `INSERT` whose rows a query computes, rather
/// than a `VALUES` list or the defaults: PostgreSQL's rule action with a
/// sub-select.
fn inserts_query_rows(statement: &Statement) -> bool {
    matches!(statement, Statement::Insert(insert)
    if insert.source.as_ref().is_some_and(|source| {
        !matches!(source.body.as_ref(), SetExpr::Values(_))
    }))
}

/// `plan`, a write, writing none of the rows it would write.
fn writes_no_rows(plan: LogicalPlan) -> Result<LogicalPlan> {
    let LogicalPlan::Dml(mut dml) = plan else {
        return internal_err!(
            "a statement a rule replaced with nothing did not plan as a write"
        );
    };
    let input = Arc::unwrap_or_clone(dml.input);
    dml.input = Arc::new(
        LogicalPlanBuilder::from(input)
            .filter(lit(false))?
            .build()?,
    );
    Ok(LogicalPlan::Dml(dml))
}

/// Refuse an action relation named like one of its rule's: PostgreSQL's
/// rule action has `new` and `old` among its relations already.
fn refuse_rule_relation_names(action: &DFSchema, rows: &DFSchema) -> Result<()> {
    for (qualifier, _) in rows.iter() {
        let Some(qualifier) = qualifier else {
            continue;
        };
        if action
            .iter()
            .any(|(other, _)| other.is_some_and(|other| other.resolved_eq(qualifier)))
        {
            return Err(sqlstate_datafusion_err(
                "42712",
                format!(
                    "table name \"{}\" specified more than once",
                    qualifier.table()
                ),
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{DataType, Field};
    use datafusion_common::tree_node::TreeNodeRecursion;
    use datafusion_expr::LogicalTableSource;
    use datafusion_expr::expr_fn::exists;

    fn scan(name: &str) -> LogicalPlan {
        let columns =
            Schema::new(vec![Field::new(format!("{name}_x"), DataType::Int32, true)]);
        LogicalPlanBuilder::scan(
            name,
            Arc::new(LogicalTableSource::new(Arc::new(columns))),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    /// The relations `plan` scans, its subqueries included, in name order.
    fn scanned(plan: &LogicalPlan) -> Vec<String> {
        let mut names = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                names.push(scan.table_name.to_string());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        names.sort();
        names
    }

    #[test]
    fn the_rule_owner_is_given_only_the_actions_own_relations() {
        // The rows of `INSERT INTO v SELECT ... FROM secret`, read by an
        // action that writes `audit` from `lookup` beside them.
        let rows = RuleRows {
            plan: scan("secret"),
            relation: None,
            target_reads: Vec::new(),
        };
        let stand_in = rows.stand_in();
        let action = LogicalPlanBuilder::from(scan("lookup"))
            .cross_join(stand_in.plan().clone())
            .unwrap()
            .filter(exists(Arc::new(stand_in.plan().clone())))
            .unwrap()
            .build()
            .unwrap();
        // What `plan_rule_action_reads` gives the rule owner's privileges to.
        assert_eq!(scanned(&action), ["lookup"]);
        let read = rows.read_in(action).unwrap();
        assert_eq!(scanned(&read), ["lookup", "secret", "secret"]);
    }

    #[test]
    fn a_stand_in_is_a_leaf_of_the_rows_columns() {
        let rows = RuleRows {
            plan: scan("secret"),
            relation: None,
            target_reads: Vec::new(),
        };
        let stand_in = rows.stand_in();
        assert_eq!(stand_in.plan().schema(), rows.plan().schema());
        assert!(scanned(stand_in.plan()).is_empty());
        assert_eq!(
            scanned(&rows.read_in(stand_in.plan().clone()).unwrap()),
            ["secret"]
        );
    }
}
