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

//! Oracle's hierarchical query block: START WITH / CONNECT BY planned as a
//! [`ConnectBy`] over the block's rows.
//!
//! The block's FROM clause is planned as for any block, then the WHERE
//! conjuncts that read two of its relations (joins written in WHERE, `(+)`
//! included) filter its rows; the hierarchy connects those rows; every other
//! WHERE conjunct filters the hierarchy's rows, and the rest of the block
//! (ROWNUM, grouping, analytic functions, ORDER BY, FETCH) reads them.
//!
//! The hierarchical operators are scoped like columns: each binds to the
//! query level it is written in ([`HierarchyScope`]). In START WITH and
//! CONNECT BY, LEVEL and `PRIOR expr` plan as the hierarchy's variables
//! ([`HierarchyValue`]); `expr` itself is planned over the input row, so a
//! PRIOR operand is an ordinary expression the operator evaluates on the
//! parent row. In the clauses above the hierarchy, LEVEL,
//! CONNECT_BY_ISLEAF, CONNECT_BY_ISCYCLE, `PRIOR expr`, `CONNECT_BY_ROOT
//! expr` and `SYS_CONNECT_BY_PATH(expr, sep)` read columns of the
//! hierarchy. Each operation those clauses write is found before the
//! hierarchy is planned, so the hierarchy computes it, and is then planned
//! as the column holding it.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchemaRef, DataFusionError, Result, internal_datafusion_err, not_impl_err,
};
use datafusion_expr::expr::{AllExpr, AnyExpr, Cast, QuantifiedSource};
use datafusion_expr::logical_plan::connect_by::{
    ConnectBy, HierarchyNumbering, HierarchyPath, HierarchySpec, HierarchyValue,
};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::utils::{SYSTEM_COLUMN_METADATA_KEY, conjunction, find_aggregate_exprs};
use datafusion_expr::{Expr, ExprSchemable, Filter, LogicalPlan, LogicalPlanBuilder, SortExpr};
use sqlparser::ast::{
    ConnectBy as SQLConnectBy, Distinct, Expr as SQLExpr, Function as SQLFunction,
    FunctionArg, FunctionArgExpr, FunctionArguments, GroupByExpr, HierarchicalPseudoColumn,
    Ident, NamedWindowDefinition, NamedWindowExpr, OrderBy, OrderByExpr, OrderByKind, Query,
    Select, SelectItem, Value, ValueWithSpan, Visitor,
};

use super::outer_join_marker;
use crate::ast_walk::Walk;
use crate::planner::{PlannerContext, SqlToRel};

/// The name a lifted subquery operand of the hierarchy takes as a column of
/// its input rows, followed by its position.
const SUBQUERY_OPERAND: &str = "__connect_by_operand_";

const ORA_00904_ROOT: &str = "ORA-00904: \"CONNECT_BY_ROOT\": invalid identifier";
const ORA_00923: &str = "ORA-00923: FROM keyword not found where expected";
const ORA_00934: &str = "ORA-00934: group function is not allowed here";
const ORA_00936: &str = "ORA-00936: missing expression";
const ORA_00976: &str = "ORA-00976: Specified pseudocolumn or operator not allowed here.";
const ORA_01788: &str = "ORA-01788: CONNECT BY clause required in this query block";
const ORA_30002: &str = "ORA-30002: SYS_CONNECT_BY_PATH function is not allowed here";
const ORA_30003: &str = "ORA-30003: illegal parameter in SYS_CONNECT_BY_PATH function";
const ORA_30007: &str = "ORA-30007: CONNECT BY ROOT operator is not supported in the START WITH or in the CONNECT BY condition";
const ORA_30929: &str = "ORA-30929: ORDER SIBLINGS BY clause not allowed here";
const ORA_30930: &str = "ORA-30930: NOCYCLE keyword is required with CONNECT_BY_ISCYCLE pseudocolumn";

fn oradb(message: &str) -> DataFusionError {
    sqlstate_datafusion_err("42601", message)
}

fn refusal(message: impl Into<String>) -> DataFusionError {
    sqlstate_datafusion_err("0A000", message)
}

/// The clause of a hierarchical query block whose expression is being
/// planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HierarchyClause {
    StartWith,
    ConnectBy,
    /// A PRIOR operand: an expression of one row.
    PriorOperand,
    /// A CONNECT_BY_ROOT operand: an expression of one row.
    RootOperand,
    /// An ORDER SIBLINGS BY key: an expression of one row.
    SiblingKey,
    /// A SYS_CONNECT_BY_PATH element: an expression of one node.
    PathElement,
    /// The clauses above the hierarchy: the select list, WHERE, GROUP BY,
    /// HAVING, ORDER BY.
    Output,
}

/// The hierarchy of the query level being planned
/// ([`PlannerContext::hierarchy`]).
#[derive(Debug, Clone)]
pub(crate) struct HierarchyScope {
    clause: HierarchyClause,
    /// The rows the hierarchy connects.
    input: DFSchemaRef,
    /// The type of LEVEL, CONNECT_BY_ISLEAF and CONNECT_BY_ISCYCLE.
    number: FieldRef,
    nocycle: bool,
    prior: Vec<Expr>,
    roots: Vec<Expr>,
    paths: Vec<HierarchyPath>,
    /// Each PRIOR, CONNECT_BY_ROOT and SYS_CONNECT_BY_PATH the clauses above
    /// the hierarchy write, and the column of the hierarchy holding it.
    outputs: Vec<(SQLExpr, Expr)>,
    /// The hierarchy's own columns, which a `*` of the block does not return.
    hidden: Vec<String>,
}

impl HierarchyScope {
    fn variable(&self, value: HierarchyValue) -> Result<Expr> {
        let field = match value {
            HierarchyValue::Level | HierarchyValue::IsLeaf | HierarchyValue::IsCycle => {
                Arc::clone(&self.number)
            }
            HierarchyValue::Prior(index) => self.operand_field(&self.prior, index, "PRIOR")?,
            HierarchyValue::Root(index) => {
                self.operand_field(&self.roots, index, "CONNECT_BY_ROOT")?
            }
        };
        Ok(value.variable(field))
    }

    fn operand_field(&self, operands: &[Expr], index: usize, name: &str) -> Result<FieldRef> {
        let operand = operands
            .get(index)
            .ok_or_else(|| internal_datafusion_err!("no {name} operand {index}"))?;
        let (_, field) = operand.to_field(&self.input)?;
        Ok(Arc::new(
            field
                .as_ref()
                .clone()
                .with_name(format!("{name} {index}"))
                .with_nullable(true),
        ))
    }

    fn output(&self, written: &SQLExpr) -> Result<Expr> {
        self.outputs
            .iter()
            .find(|(operation, _)| operation == written)
            .map(|(_, column)| column.clone())
            .ok_or_else(|| {
                internal_datafusion_err!(
                    "the hierarchical operation {written} was not planned with its hierarchy"
                )
            })
    }
}

/// `index` of the operand equal to `operand` in `operands`, which gains it
/// when it holds none.
fn operand_index(operands: &mut Vec<Expr>, operand: Expr) -> usize {
    match operands.iter().position(|known| *known == operand) {
        Some(index) => index,
        None => {
            operands.push(operand);
            operands.len() - 1
        }
    }
}

impl SqlToRel<'_> {
    /// What the hierarchical operator or pseudocolumn `sql` plans as in the
    /// clause being planned: a [`HierarchyValue`] variable in the clauses the
    /// hierarchy evaluates, a column of the hierarchy above it. ORA-01788
    /// in a query level without CONNECT BY,
    /// and Oracle's error where a clause does not allow it.
    pub(crate) fn plan_hierarchical_operation(
        &self,
        sql: &SQLExpr,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let Some(scope) = planner_context.hierarchy.as_deref() else {
            return Err(oradb(ORA_01788));
        };
        let clause = scope.clause;
        match sql {
            SQLExpr::HierarchicalPseudoColumn { pseudocolumn, .. } => {
                let value = match pseudocolumn {
                    HierarchicalPseudoColumn::Level => HierarchyValue::Level,
                    HierarchicalPseudoColumn::ConnectByIsLeaf => HierarchyValue::IsLeaf,
                    HierarchicalPseudoColumn::ConnectByIsCycle => {
                        if !scope.nocycle {
                            return Err(oradb(ORA_30930));
                        }
                        HierarchyValue::IsCycle
                    }
                };
                match (clause, value) {
                    (HierarchyClause::StartWith | HierarchyClause::ConnectBy, HierarchyValue::Level)
                    | (HierarchyClause::PathElement, _) => scope.variable(value),
                    (HierarchyClause::Output, HierarchyValue::Level) => {
                        Ok(Expr::Column(ConnectBy::level_column()))
                    }
                    (HierarchyClause::Output, HierarchyValue::IsLeaf) => {
                        Ok(Expr::Column(ConnectBy::is_leaf_column()))
                    }
                    (HierarchyClause::Output, _) => Ok(Expr::Column(ConnectBy::is_cycle_column())),
                    _ => Err(oradb(ORA_00976)),
                }
            }
            SQLExpr::Prior(operand, _) => match clause {
                HierarchyClause::ConnectBy | HierarchyClause::PathElement => {
                    let operand = self.plan_hierarchy_operand(
                        operand,
                        HierarchyClause::PriorOperand,
                        planner_context,
                    )?;
                    let scope = hierarchy_mut(planner_context)?;
                    let index = operand_index(&mut scope.prior, operand);
                    scope.variable(HierarchyValue::Prior(index))
                }
                HierarchyClause::Output => scope.output(sql),
                HierarchyClause::PriorOperand | HierarchyClause::RootOperand => {
                    Err(oradb(ORA_00936))
                }
                HierarchyClause::StartWith | HierarchyClause::SiblingKey => {
                    Err(oradb(ORA_00976))
                }
            },
            SQLExpr::ConnectByRoot { expr, .. } => match clause {
                HierarchyClause::PathElement => {
                    let operand = self.plan_hierarchy_operand(
                        expr,
                        HierarchyClause::RootOperand,
                        planner_context,
                    )?;
                    let scope = hierarchy_mut(planner_context)?;
                    let index = operand_index(&mut scope.roots, operand);
                    scope.variable(HierarchyValue::Root(index))
                }
                HierarchyClause::Output => scope.output(sql),
                HierarchyClause::StartWith | HierarchyClause::ConnectBy => Err(oradb(ORA_30007)),
                // Oracle reads a CONNECT_BY_ROOT written as another's operand
                // as a column of that name.
                HierarchyClause::RootOperand => {
                    Err(sqlstate_datafusion_err("42703", ORA_00904_ROOT))
                }
                HierarchyClause::PriorOperand => Err(oradb(ORA_00923)),
                HierarchyClause::SiblingKey => Err(oradb(ORA_00976)),
            },
            SQLExpr::Function(_) => match clause {
                HierarchyClause::Output => scope.output(sql),
                HierarchyClause::PriorOperand
                | HierarchyClause::RootOperand
                | HierarchyClause::PathElement => Err(refusal(
                    "SYS_CONNECT_BY_PATH inside PRIOR, CONNECT_BY_ROOT or another SYS_CONNECT_BY_PATH is not supported",
                )),
                HierarchyClause::StartWith
                | HierarchyClause::ConnectBy
                | HierarchyClause::SiblingKey => Err(oradb(ORA_30002)),
            },
            other => Err(internal_datafusion_err!(
                "{other} is not a hierarchical operation"
            )),
        }
    }

    /// Whether `function` calls Oracle's SYS_CONNECT_BY_PATH, as the
    /// dialect's catalog resolves its name.
    pub(crate) fn names_hierarchical_path(&self, function: &SQLFunction) -> bool {
        let parts: Option<Vec<String>> = function
            .name
            .0
            .iter()
            .map(|part| {
                part.as_ident()
                    .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            })
            .collect();
        parts.is_some_and(|parts| self.context_provider.names_hierarchical_path_function(&parts))
    }

    /// A PRIOR or CONNECT_BY_ROOT operand, planned over the hierarchy's
    /// input row in `clause`. No aggregate is allowed there (ORA-00934).
    fn plan_hierarchy_operand(
        &self,
        operand: &SQLExpr,
        clause: HierarchyClause,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let planned = self.plan_over_hierarchy_input(operand, clause, planner_context)?;
        if !find_aggregate_exprs(std::slice::from_ref(&planned)).is_empty() {
            return Err(oradb(ORA_00934));
        }
        Ok(planned)
    }

    /// `operand` (a hierarchical operator's operand, an ORDER SIBLINGS BY
    /// key) planned over the hierarchy's input row in `clause`, where ROWNUM
    /// is not allowed (ORA-00976).
    fn plan_over_hierarchy_input(
        &self,
        operand: &SQLExpr,
        clause: HierarchyClause,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let scope = hierarchy_mut(planner_context)?;
        let input = Arc::clone(&scope.input);
        let enclosing = std::mem::replace(&mut scope.clause, clause);
        // ROWNUM is a pseudocolumn these operands do not allow.
        let counter = self.context_provider.query_block_row_number_field();
        let planned = match counter {
            Some(counter) if self.writes_counter(&counter, operand) => Err(oradb(ORA_00976)),
            _ => self.sql_to_expr_ref(operand, &input, planner_context),
        };
        hierarchy_mut(planner_context)?.clause = enclosing;
        planned
    }

    /// The rows of the hierarchical query block `select`, connected by
    /// `connect_by` and filtered by the block's WHERE clause, and, when the
    /// block numbers its rows with `counter`, numbered. `siblings` is the
    /// block's ORDER SIBLINGS BY. On return the hierarchy's scope is the
    /// planner's, for the block's other clauses.
    pub(super) fn plan_hierarchy(
        &self,
        select: &Select,
        connect_by: &SQLConnectBy,
        siblings: Option<&[OrderByExpr]>,
        query_order_by: Option<&OrderBy>,
        counter: Option<&FieldRef>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let Some(number) = self.context_provider.hierarchical_number_field() else {
            return not_impl_err!("Oracle hierarchical query (CONNECT BY)");
        };
        let [relationship] = connect_by.relationships.as_slice() else {
            return Err(oradb("ORA-00933: SQL command not properly ended"));
        };
        let row_number = match self.context_provider.query_block_row_number_field() {
            Some(field) if self.names_pl_variable(field.name())? => None,
            field => field,
        };

        // The WHERE conjuncts: those reading a hierarchical operation or
        // ROWNUM read the hierarchy's rows; the others are planned over the
        // block's rows and, when they join two of its relations, filter
        // them before the hierarchy.
        let mut written = Vec::new();
        if let Some(selection) = select.selection.as_deref() {
            outer_join_marker::conjuncts(selection, &mut written);
        }
        let (deferred, plain): (Vec<&SQLExpr>, Vec<&SQLExpr>) =
            written.into_iter().partition(|conjunct| {
                self.writes_hierarchical_operation(conjunct, true)
                    || row_number
                        .as_ref()
                        .is_some_and(|counter| self.writes_counter(counter, conjunct))
            });
        let (rows, planned) = if plain
            .iter()
            .any(|conjunct| outer_join_marker::writes_outer_join_marker(conjunct))
        {
            self.plan_marked_joins(&select.from, plain, planner_context)?
        } else {
            let rows = self.plan_from_tables_ref(&select.from, planner_context)?;
            let mut planned = Vec::with_capacity(plain.len());
            for conjunct in plain {
                planned.push(self.plan_where_condition(conjunct, &rows, planner_context)?);
            }
            (rows, planned)
        };
        let (joins, after): (Vec<Expr>, Vec<Expr>) =
            planned.into_iter().partition(reads_two_relations);
        let rows = match conjunction(joins) {
            Some(joins) => LogicalPlan::Filter(Filter::try_new(joins, Arc::new(rows))?),
            None => rows,
        };

        planner_context.hierarchy = Some(Box::new(HierarchyScope {
            clause: HierarchyClause::StartWith,
            input: Arc::clone(rows.schema()),
            number: Arc::clone(&number),
            nocycle: connect_by.nocycle,
            prior: Vec::new(),
            roots: Vec::new(),
            paths: Vec::new(),
            outputs: Vec::new(),
            hidden: Vec::new(),
        }));

        // START WITH reads ROWNUM as the number among the roots; the CONNECT
        // BY condition as the number among the hierarchy's counted rows.
        let numbered_by = |condition: &SQLExpr| {
            row_number.as_ref().filter(|counter| {
                self.writes_counter(counter, condition) && Self::numbers_rows_of(counter, &rows)
            })
        };
        let start_counter = connect_by.condition.as_ref().and_then(numbered_by);
        let condition_counter = numbered_by(relationship);
        let start_with = connect_by
            .condition
            .as_ref()
            .map(|condition| {
                self.plan_hierarchy_condition(
                    condition,
                    &rows,
                    start_counter,
                    HierarchyClause::StartWith,
                    planner_context,
                )
            })
            .transpose()?;
        let condition = self.plan_hierarchy_condition(
            relationship,
            &rows,
            condition_counter,
            HierarchyClause::ConnectBy,
            planner_context,
        )?;
        let siblings = match siblings {
            Some(keys) => self.plan_sibling_keys(select, keys, planner_context)?,
            None => Vec::new(),
        };
        self.plan_written_operations(select, query_order_by, &deferred, planner_context)?;

        let scope = hierarchy_mut(planner_context)?;
        let counter_field = start_counter
            .or(condition_counter)
            .cloned()
            .or_else(|| counter.cloned());
        let mut spec = HierarchySpec {
            start_with,
            condition,
            nocycle: connect_by.nocycle,
            prior: scope.prior.clone(),
            roots: scope.roots.clone(),
            paths: scope.paths.clone(),
            siblings,
            number,
            counter: counter_field.clone(),
            numbering: condition_counter.map(|_| HierarchyNumbering { admit: None }),
            partition_by: Vec::new(),
        };
        let rows = lift_subquery_operands(rows, &mut spec)?;
        let mut hidden = ConnectBy::added_column_names(&spec);

        let plan = match (condition_counter, &counter_field) {
            // The walk decides each child with the number the block's WHERE
            // clause gives the rows it counts, so the hierarchy counts them.
            (Some(_), Some(counter)) => {
                hidden.push(counter.name().clone());
                self.plan_numbered_hierarchy(rows, spec, after, &deferred, counter, planner_context)?
            }
            _ => {
                let plan = ConnectBy::try_new(rows, spec)?.into_plan();
                let plan = match conjunction(after) {
                    Some(after) => LogicalPlan::Filter(Filter::try_new(after, Arc::new(plan))?),
                    None => plan,
                };
                set_clause(planner_context, HierarchyClause::Output)?;
                match counter {
                    Some(counter) if Self::numbers_rows_of(counter, &plan) => {
                        self.plan_counted_rows(plan, &deferred, counter, planner_context)?
                    }
                    _ => {
                        let mut plan = plan;
                        for conjunct in &deferred {
                            let condition =
                                self.plan_where_condition(conjunct, &plan, planner_context)?;
                            plan = LogicalPlan::Filter(Filter::try_new(condition, Arc::new(plan))?);
                        }
                        plan
                    }
                }
            }
        };
        let scope = hierarchy_mut(planner_context)?;
        scope.clause = HierarchyClause::Output;
        scope.hidden = hidden;
        Ok(plan)
    }

    /// A hierarchy whose CONNECT BY condition reads ROWNUM: it numbers its
    /// own rows, admitting those the block's WHERE clause (`after`, planned,
    /// and `deferred`, written) holds for.
    fn plan_numbered_hierarchy(
        &self,
        rows: LogicalPlan,
        spec: HierarchySpec,
        after: Vec<Expr>,
        deferred: &[&SQLExpr],
        counter: &FieldRef,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // The conjuncts are planned over the hierarchy's numbered rows.
        let numbered = ConnectBy::try_new(rows.clone(), spec.clone())?.into_plan();
        set_clause(planner_context, HierarchyClause::Output)?;
        let mut conditions = after;
        for conjunct in deferred {
            conditions.push(self.plan_where_condition(conjunct, &numbered, planner_context)?);
        }
        let admit = conjunction(conditions)
            .map(|admit| reading_hierarchy_values(admit, &spec, rows.schema(), counter))
            .transpose()?;
        if let Some(admit) = &admit
            && admit.exists(|expr| Ok(reads_subquery(expr)))?
        {
            return Err(refusal(
                "a subquery in the WHERE clause of a hierarchical query whose CONNECT BY condition reads ROWNUM is not supported",
            ));
        }
        let spec = HierarchySpec {
            numbering: Some(HierarchyNumbering { admit }),
            ..spec
        };
        Ok(ConnectBy::try_new(rows, spec)?.into_plan())
    }

    /// START WITH or the CONNECT BY condition, planned over `rows` in
    /// `clause`; with `counter`, ROWNUM reads the counter's variable.
    fn plan_hierarchy_condition(
        &self,
        condition: &SQLExpr,
        rows: &LogicalPlan,
        counter: Option<&FieldRef>,
        clause: HierarchyClause,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        set_clause(planner_context, clause)?;
        let Some(counter) = counter else {
            return self.plan_where_condition(condition, rows, planner_context);
        };
        let numbered = RowCounter::try_new(rows.clone(), Arc::clone(counter), None)?.into_plan();
        let planned = self.plan_where_condition(condition, &numbered, planner_context)?;
        let counter_column = Column::new_unqualified(counter.name());
        planned
            .transform(|expr| match &expr {
                Expr::Column(column) if *column == counter_column => {
                    Ok(Transformed::yes(RowCounter::counter_variable(counter)))
                }
                _ => Ok(Transformed::no(expr)),
            })
            .map(|transformed| transformed.data)
    }

    /// ORDER SIBLINGS BY: each key an expression of the input row, or the
    /// select-list item a position or an alias names. A key naming an item
    /// that aggregates orders nothing: the aggregate makes the block one
    /// row, which has no siblings to order. An aggregate written as the key
    /// itself is not allowed there (ORA-00934).
    fn plan_sibling_keys(
        &self,
        select: &Select,
        keys: &[OrderByExpr],
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<SortExpr>> {
        let grouped = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
            GroupByExpr::Quantified { .. } | GroupByExpr::All(_) | GroupByExpr::OracleVector(_) => {
                true
            }
        };
        let analytic = select_list_expressions(select)
            .chain(select.having.as_deref())
            .chain(select.qualify.as_deref())
            .any(|expr| {
                level_has(expr, &mut |expr: &SQLExpr| {
                    matches!(expr, SQLExpr::Function(function) if function.over.is_some())
                })
            });
        if grouped || analytic {
            return Err(oradb(ORA_30929));
        }
        let mut sorts = Vec::with_capacity(keys.len());
        for key in keys {
            if key.with_fill.is_some() || key.using.is_some() {
                return not_impl_err!("ORDER SIBLINGS BY {key}");
            }
            let (written, named) = match self.sibling_item(select, &key.expr)? {
                Some(item) => (item, true),
                None => (&key.expr, false),
            };
            let expr = self.plan_over_hierarchy_input(
                written,
                HierarchyClause::SiblingKey,
                planner_context,
            )?;
            if !find_aggregate_exprs(std::slice::from_ref(&expr)).is_empty() {
                if named {
                    continue;
                }
                return Err(oradb(ORA_00934));
            }
            // A key naming a select-list item evaluates the item's
            // expression again for the key; an item that is not the same
            // each time it is evaluated cannot be read that way.
            if named && expr.is_volatile() {
                return Err(refusal(format!(
                    "ORDER SIBLINGS BY {} names a volatile select-list expression",
                    key.expr
                )));
            }
            let asc = key.options.asc.unwrap_or(true);
            sorts.push(SortExpr {
                expr,
                asc,
                nulls_first: key.options.nulls_first.unwrap_or(!asc),
                using: None,
            });
        }
        Ok(sorts)
    }

    /// The select-list expression an ORDER SIBLINGS BY key names: by its
    /// position, a numeric literal truncated, or by its alias.
    fn sibling_item<'a>(&self, select: &'a Select, key: &SQLExpr) -> Result<Option<&'a SQLExpr>> {
        let item = match key {
            SQLExpr::Value(ValueWithSpan {
                value: Value::Number(number, _),
                ..
            }) => {
                let position = number
                    .to_string()
                    .parse::<f64>()
                    .map_err(|error| internal_datafusion_err!("ORDER SIBLINGS BY {number}: {error}"))?
                    .trunc();
                if position < 1.0 || position > select.projection.len() as f64 {
                    return Err(oradb(
                        "ORA-01785: ORDER BY item must be the number of a SELECT-list expression",
                    ));
                }
                &select.projection[position as usize - 1]
            }
            SQLExpr::Identifier(ident) => {
                let name = self.ident_normalizer.normalize(ident.clone());
                match select.projection.iter().find(|item| {
                    matches!(item, SelectItem::ExprWithAlias { alias, .. }
                        if self.ident_normalizer.normalize(alias.clone()) == name)
                }) {
                    Some(item) => item,
                    None => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        match item {
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Ok(Some(expr)),
            SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..) => Err(refusal(
                "ORDER SIBLINGS BY a position of a select-list wildcard is not supported",
            )),
        }
    }

    /// Plans every PRIOR, CONNECT_BY_ROOT and SYS_CONNECT_BY_PATH the
    /// clauses above the hierarchy write, so the hierarchy computes them.
    /// SYS_CONNECT_BY_PATH is allowed in the select list only: one in GROUP
    /// BY is ORA-30002 even where the select list writes it too.
    fn plan_written_operations(
        &self,
        select: &Select,
        query_order_by: Option<&OrderBy>,
        deferred: &[&SQLExpr],
        planner_context: &mut PlannerContext,
    ) -> Result<()> {
        let mut written = Vec::new();
        for expr in select_list_expressions(select) {
            written.extend(self.own_level_operations(expr, false).into_iter().map(|op| (op, true)));
        }
        let group_by: &[SQLExpr] = match &select.group_by {
            GroupByExpr::Expressions(exprs, _) => exprs,
            GroupByExpr::Quantified { expressions, .. } => expressions,
            GroupByExpr::All(_) | GroupByExpr::OracleVector(_) => &[],
        };
        if group_by.iter().any(|expr| {
            self.own_level_operations(expr, false)
                .iter()
                .any(|operation| matches!(operation, SQLExpr::Function(_)))
        }) {
            return Err(oradb(ORA_30002));
        }
        let distinct_on: &[SQLExpr] = match &select.distinct {
            Some(Distinct::On(exprs)) => exprs,
            _ => &[],
        };
        let windows = select
            .named_window
            .iter()
            .filter_map(|NamedWindowDefinition(_, window)| match window {
                NamedWindowExpr::WindowSpec(spec) => Some(spec),
                NamedWindowExpr::NamedWindow(_) => None,
            })
            .flat_map(|spec| {
                spec.partition_by
                    .iter()
                    .chain(spec.order_by.iter().map(|order| &order.expr))
            });
        let ordering = query_order_by
            .map(|order_by| match &order_by.kind {
                OrderByKind::Expressions(exprs) => exprs.as_slice(),
                OrderByKind::All(_) | OrderByKind::Siblings(_) => &[],
            })
            .unwrap_or_default()
            .iter()
            .map(|order| &order.expr);
        let others = deferred
            .iter()
            .copied()
            .chain(group_by)
            .chain(select.having.as_deref())
            .chain(select.qualify.as_deref())
            .chain(distinct_on)
            .chain(windows)
            .chain(ordering);
        for expr in others {
            written.extend(self.own_level_operations(expr, false).into_iter().map(|op| (op, false)));
        }
        for (operation, in_select_list) in written {
            if hierarchy_mut(planner_context)?
                .outputs
                .iter()
                .any(|(known, _)| *known == operation)
            {
                continue;
            }
            let column = match &operation {
                SQLExpr::Prior(operand, _) => {
                    let operand = self.plan_hierarchy_operand(
                        operand,
                        HierarchyClause::PriorOperand,
                        planner_context,
                    )?;
                    let scope = hierarchy_mut(planner_context)?;
                    ConnectBy::prior_column(operand_index(&mut scope.prior, operand))
                }
                SQLExpr::ConnectByRoot { expr, .. } => {
                    let operand = self.plan_hierarchy_operand(
                        expr,
                        HierarchyClause::RootOperand,
                        planner_context,
                    )?;
                    let scope = hierarchy_mut(planner_context)?;
                    ConnectBy::root_column(operand_index(&mut scope.roots, operand))
                }
                SQLExpr::Function(function) if in_select_list => {
                    let path = self.plan_path(function, planner_context)?;
                    let scope = hierarchy_mut(planner_context)?;
                    scope.paths.push(path);
                    ConnectBy::path_column(scope.paths.len() - 1)
                }
                SQLExpr::Function(_) => return Err(oradb(ORA_30002)),
                other => {
                    return Err(internal_datafusion_err!(
                        "{other} is not a hierarchical operation"
                    ));
                }
            };
            hierarchy_mut(planner_context)?
                .outputs
                .push((operation, Expr::Column(column)));
        }
        Ok(())
    }

    /// `SYS_CONNECT_BY_PATH(element, separator)`: the separator must be a
    /// non-empty character literal; the element is planned at a node and read as
    /// text.
    fn plan_path(
        &self,
        function: &SQLFunction,
        planner_context: &mut PlannerContext,
    ) -> Result<HierarchyPath> {
        let FunctionArguments::List(list) = &function.args else {
            return Err(oradb("ORA-00909: invalid number of arguments"));
        };
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(element)),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(separator)),
        ] = list.args.as_slice()
        else {
            return Err(oradb("ORA-00909: invalid number of arguments"));
        };
        if list.duplicate_treatment.is_some()
            || !list.clauses.is_empty()
            || function.filter.is_some()
            || function.over.is_some()
            || !function.within_group.is_empty()
        {
            return Err(oradb(ORA_30003));
        }
        let separator = match separator {
            SQLExpr::Value(ValueWithSpan {
                value: Value::SingleQuotedString(text) | Value::NationalStringLiteral(text),
                ..
            }) if !text.is_empty() => text.clone(),
            _ => return Err(oradb(ORA_30003)),
        };
        let scope = hierarchy_mut(planner_context)?;
        let input = Arc::clone(&scope.input);
        let enclosing = std::mem::replace(&mut scope.clause, HierarchyClause::PathElement);
        let counter = self.context_provider.query_block_row_number_field();
        let planned = match counter {
            Some(counter) if self.writes_counter(&counter, element) => Err(refusal(
                "ROWNUM in a SYS_CONNECT_BY_PATH element is not supported",
            )),
            _ => self.sql_to_expr_ref(element, &input, planner_context),
        };
        hierarchy_mut(planner_context)?.clause = enclosing;
        let element = planned?;
        if !find_aggregate_exprs(std::slice::from_ref(&element)).is_empty() {
            return Err(oradb(ORA_00934));
        }
        let element = match element.get_type(&input)? {
            DataType::Utf8 => element,
            _ => Expr::Cast(Cast::new(Box::new(element), DataType::Utf8)),
        };
        Ok(HierarchyPath { element, separator })
    }

    /// The hierarchical operations `expr` writes in its own query level,
    /// outermost first, each once: PRIOR, CONNECT_BY_ROOT and
    /// SYS_CONNECT_BY_PATH, and with `pseudocolumns` LEVEL,
    /// CONNECT_BY_ISLEAF and CONNECT_BY_ISCYCLE too. An operation inside
    /// another is planned with it.
    fn own_level_operations(&self, expr: &SQLExpr, pseudocolumns: bool) -> Vec<SQLExpr> {
        let mut finder = OperationFinder {
            depth: 0,
            inside: None,
            found: Vec::new(),
            is_operation: |expr: &SQLExpr| match expr {
                SQLExpr::Prior(..) | SQLExpr::ConnectByRoot { .. } => true,
                SQLExpr::HierarchicalPseudoColumn { .. } => pseudocolumns,
                SQLExpr::Function(function) => self.names_hierarchical_path(function),
                _ => false,
            },
        };
        let _ = expr.walk(&mut finder);
        finder.found
    }

    /// Whether `expr` writes a hierarchical operation in its own query level.
    fn writes_hierarchical_operation(&self, expr: &SQLExpr, pseudocolumns: bool) -> bool {
        !self.own_level_operations(expr, pseudocolumns).is_empty()
    }

    /// The select list of a hierarchical query block planned over `plan`'s
    /// rows: a `*` returns none of the hierarchy's own columns, and an
    /// unaliased item that reads one of them names its output column as it
    /// is written (`LEVEL`).
    pub(super) fn hierarchy_select_list(
        &self,
        planner_context: &PlannerContext,
        items: &[&SelectItem],
        exprs: Vec<SelectExpr>,
    ) -> Vec<SelectExpr> {
        let Some(scope) = planner_context.hierarchy.as_deref() else {
            return exprs;
        };
        exprs
            .into_iter()
            .zip(items)
            .map(|(select_expr, item)| match (select_expr, item) {
                (SelectExpr::Wildcard(mut options), _) => {
                    options.except.extend(scope.hidden.iter().cloned());
                    SelectExpr::Wildcard(options)
                }
                (SelectExpr::Expression(Expr::Column(column)), SelectItem::UnnamedExpr(written))
                    if column.relation.is_none() && scope.hidden.contains(&column.name) =>
                {
                    let label = self.ident_normalizer.normalize(Ident::new(written.to_string()));
                    SelectExpr::Expression(Expr::Column(column).alias(label))
                }
                (other, _) => other,
            })
            .collect()
    }
}

/// The scope of the hierarchy being planned.
fn hierarchy_mut(planner_context: &mut PlannerContext) -> Result<&mut HierarchyScope> {
    planner_context
        .hierarchy
        .as_deref_mut()
        .ok_or_else(|| internal_datafusion_err!("no hierarchy is being planned"))
}

fn set_clause(planner_context: &mut PlannerContext, clause: HierarchyClause) -> Result<()> {
    hierarchy_mut(planner_context)?.clause = clause;
    Ok(())
}

/// The select-list items' expressions.
fn select_list_expressions(select: &Select) -> impl Iterator<Item = &SQLExpr> {
    select.projection.iter().filter_map(|item| match item {
        SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => Some(expr),
        SelectItem::QualifiedWildcard(..) | SelectItem::Wildcard(_) => None,
    })
}

/// Whether `found` holds for a node of `expr` in its own query level.
fn level_has(expr: &SQLExpr, found: &mut dyn FnMut(&SQLExpr) -> bool) -> bool {
    struct Level<'a> {
        depth: usize,
        found: &'a mut dyn FnMut(&SQLExpr) -> bool,
    }
    impl Visitor for Level<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.depth += 1;
            ControlFlow::Continue(())
        }
        fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
            self.depth -= 1;
            ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
            if self.depth == 0 && (self.found)(expr) {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
    }
    expr.walk(&mut Level { depth: 0, found }).is_break()
}

/// Collects the hierarchical operations of one query level, outermost first,
/// without entering one it found.
struct OperationFinder<F> {
    depth: usize,
    inside: Option<*const SQLExpr>,
    found: Vec<SQLExpr>,
    is_operation: F,
}

impl<F: FnMut(&SQLExpr) -> bool> Visitor for OperationFinder<F> {
    type Break = ();

    fn pre_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth += 1;
        ControlFlow::Continue(())
    }

    fn post_visit_query(&mut self, _query: &Query) -> ControlFlow<()> {
        self.depth -= 1;
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
        if self.depth == 0 && self.inside.is_none() && (self.is_operation)(expr) {
            self.inside = Some(expr as *const SQLExpr);
            if !self.found.contains(expr) {
                self.found.push(expr.clone());
            }
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, expr: &SQLExpr) -> ControlFlow<()> {
        if self.inside == Some(expr as *const SQLExpr) {
            self.inside = None;
        }
        ControlFlow::Continue(())
    }
}

/// Whether the WHERE conjunct `expr` joins two relations of the block: it
/// reads columns of two range variables.
fn reads_two_relations(expr: &Expr) -> bool {
    let relations: HashSet<_> = expr
        .column_refs()
        .into_iter()
        .map(|column| column.relation.clone())
        .collect();
    relations.len() >= 2
}

/// Whether `expr` itself is an expression over a subquery's rows.
fn reads_subquery(expr: &Expr) -> bool {
    matches!(
        expr,
        Expr::ScalarSubquery(_)
            | Expr::Exists(_)
            | Expr::InSubquery(_)
            | Expr::AnyExpr(AnyExpr {
                source: QuantifiedSource::Subquery(_),
                ..
            })
            | Expr::AllExpr(AllExpr {
                source: QuantifiedSource::Subquery(_),
                ..
            })
    )
}

/// `rows` with each subquery an expression of `spec` reads computed as a
/// column of the row it is evaluated for, and `spec` reading that column.
/// A subquery compared with a hierarchy value (a PRIOR value, LEVEL) is
/// refused: its value would depend on the row's place in the hierarchy.
fn lift_subquery_operands(rows: LogicalPlan, spec: &mut HierarchySpec) -> Result<LogicalPlan> {
    let mut operands = Vec::new();
    let counter = spec.counter.clone();
    let mut lift = |expr: Expr| -> Result<Expr> {
        expr.transform_down(|expr| {
            if !reads_subquery(&expr) {
                return Ok(Transformed::no(expr));
            }
            let reads_value = HierarchyValue::read_by(&expr)
                || counter.as_ref().is_some_and(|counter| {
                    expr.exists(|node| Ok(RowCounter::is_counter_variable(node, counter)))
                        .unwrap_or(true)
                });
            if reads_value {
                return Err(refusal(format!(
                    "a subquery compared with a value of the hierarchy is not supported: {expr}"
                )));
            }
            let mut position = operands.len();
            let mut name = format!("{SUBQUERY_OPERAND}{position}");
            while rows.schema().has_column_with_unqualified_name(&name) {
                position += 1;
                name = format!("{SUBQUERY_OPERAND}{position}");
            }
            operands.push(expr.alias_with_metadata(name.clone(), Some(system_column())));
            Ok(Transformed::new(
                Expr::Column(Column::new_unqualified(name)),
                true,
                TreeNodeRecursion::Jump,
            ))
        })
        .map(|transformed| transformed.data)
    };
    spec.start_with = spec.start_with.take().map(&mut lift).transpose()?;
    spec.condition = lift(spec.condition.clone())?;
    for expr in spec
        .prior
        .iter_mut()
        .chain(spec.roots.iter_mut())
        .chain(spec.paths.iter_mut().map(|path| &mut path.element))
        .chain(spec.siblings.iter_mut().map(|sort| &mut sort.expr))
    {
        *expr = lift(expr.clone())?;
    }
    if operands.is_empty() {
        return Ok(rows);
    }
    let mut columns = rows
        .schema()
        .iter()
        .map(|qualified| Expr::Column(Column::from(qualified)))
        .collect::<Vec<_>>();
    columns.extend(operands);
    LogicalPlanBuilder::from(rows).project(columns)?.build()
}

/// The metadata of a column no `*` returns.
fn system_column() -> FieldMetadata {
    FieldMetadata::from(HashMap::from([(
        SYSTEM_COLUMN_METADATA_KEY.to_string(),
        "true".to_string(),
    )]))
}

/// `condition`, planned over a hierarchy's numbered rows, reading the
/// hierarchy's values and the counter's variable where it reads the
/// hierarchy's columns, for a hierarchy over `input` rows.
fn reading_hierarchy_values(
    condition: Expr,
    spec: &HierarchySpec,
    input: &DFSchemaRef,
    counter: &FieldRef,
) -> Result<Expr> {
    let counter_column = Column::new_unqualified(counter.name());
    let value_of = |column: &Column| -> Option<HierarchyValue> {
        if column.relation.is_some() {
            return None;
        }
        if *column == ConnectBy::level_column() {
            return Some(HierarchyValue::Level);
        }
        if *column == ConnectBy::is_leaf_column() {
            return Some(HierarchyValue::IsLeaf);
        }
        if *column == ConnectBy::is_cycle_column() {
            return Some(HierarchyValue::IsCycle);
        }
        (0..spec.prior.len())
            .find(|index| *column == ConnectBy::prior_column(*index))
            .map(HierarchyValue::Prior)
            .or_else(|| {
                (0..spec.roots.len())
                    .find(|index| *column == ConnectBy::root_column(*index))
                    .map(HierarchyValue::Root)
            })
    };
    condition
        .transform(|expr| {
            let Expr::Column(column) = &expr else {
                return Ok(Transformed::no(expr));
            };
            if *column == counter_column {
                return Ok(Transformed::yes(RowCounter::counter_variable(counter)));
            }
            match value_of(column) {
                Some(value) => Ok(Transformed::yes(
                    value.variable(ConnectBy::value_field(spec, input, value)?),
                )),
                None => Ok(Transformed::no(expr)),
            }
        })
        .map(|transformed| transformed.data)
}
