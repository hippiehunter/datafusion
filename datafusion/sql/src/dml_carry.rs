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

//! Carried junk columns.
//!
//! A refreshed target row of an UPDATE or DELETE is requalified with every
//! other relation of the statement's input fixed at the row it joined, as
//! PostgreSQL's EvalPlanQual re-runs the plan. The statement's input therefore
//! carries, for each relation other than the target, the columns of its joined
//! row that the statement's WHERE clause and SET list read, plus a presence
//! column, as PostgreSQL's `preprocess_targetlist` adds its rowmark junk
//! columns. They are planned here, before logical optimization, so projection
//! pruning keeps them: the DML node reads every column of its input.
//!
//! The WHERE clause's positive `IN` over an uncorrelated subquery and
//! correlated `EXISTS` without a locking clause are pulled up into
//! [`JoinType::LeftSemiCarry`] joins, as PostgreSQL's `pull_up_sublinks`
//! turns them into semi joins, so the partner row a target row matched first
//! is carried with it.
//!
//! An uncorrelated scalar or `EXISTS` sublink of the WHERE clause or the SET
//! list is computed once per statement, PostgreSQL's initplan, and
//! EvalPlanQual reads the value the statement computed. Each one is computed
//! in a projection below the clause that reads it, read there as a column,
//! and carried as a column of one more carried relation, so the recheck reads
//! the main plan's value. Every other sublink stays a sub-plan the recheck
//! evaluates again.
//!
//! A sub-select that several values of the SET list read, as every column of
//! `(a, b, ...) = (SELECT ...)` reads the one row of its sub-select, is
//! computed once for a row, in a projection below the SET list, and the values
//! read it there. An uncorrelated one is an initplan like any other.
//!
//! Oracle's ROWNUM over an UPDATE's or DELETE's target rows numbers the rows
//! of the whole statement, which a recheck of one row cannot count again.
//! The number a row took, when the SET list or the WHERE clause reads it, is
//! carried as a column of one more carried relation, as an initplan value is.
//!
//! Each locking query level (`SELECT ... FOR UPDATE OF t`, at the statement's
//! top or inside it) pulls up the same sublinks and carries the columns of
//! each relation it does not lock that a predicate linking it to a locked
//! relation reads, as junk columns its row-lock operator consumes and strips;
//! the level's own output does not show them.
//!
//! A DML statement's `RETURNING` list is planned here too, as part of the
//! statement: it binds in a scope holding the target's row under the
//! target's name, the relations an UPDATE's FROM, a DELETE's USING or a
//! MERGE's source join beside it, and the before and after rows under
//! `old` and `new` (or the names `RETURNING WITH (OLD AS o, NEW AS n)`
//! gives), which only a qualified reference reaches, as PostgreSQL 18's
//! `transformReturningClause` adds them. The bound list is then read over
//! the row the executor evaluates it on: the row the statement leaves (the
//! written row of [`datafusion_expr::dml::written_row_schema`]), both row
//! images ([`ReturningContext::DualImage`]), or a MERGE's applied images
//! ([`ReturningContext::MergeApplied`]).

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, JUNK_COLUMN_METADATA_KEY, JUNK_RELATION_METADATA_KEY,
    JUNK_SOURCE_COLUMN_METADATA_KEY, JoinType, Result, ScalarValue, TableReference,
    internal_err, not_impl_err,
};
use datafusion_expr::bound_row::{RowReads, reads_bound_row, rewrite_row_reads};
use datafusion_expr::dml::{ReturningContext, TargetSelectRights, written_row_schema};
use datafusion_expr::expr::{
    AllExpr, AnyExpr, Case, Exists, InSubquery, QuantifiedSource, ScalarFunction,
};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::logical_plan::tree_node::EnteredQueries;
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::utils::{
    SYSTEM_COLUMN_METADATA_KEY, conjunction, is_system_column, split_conjunction,
    split_conjunction_owned,
};
use datafusion_expr::{
    BinaryExpr, CarriedJunkColumns, Expr, ExprSchemable, Filter, Join, LogicalPlan,
    LogicalPlanBuilder, Operator, Projection, ScalarUDF, Subquery, SubqueryAlias,
    carried_junk_column_name, carried_presence_column_name, lit,
};
use sqlparser::ast::{
    Expr as SQLExpr, ObjectName, ReturningRowAlias, ReturningRowVersion, SelectItem,
    SelectItemQualifiedWildcardKind, WildcardAdditionalOptions,
};

use crate::planner::{PlannerContext, SqlToRel};
use crate::select::{has_unnest_expr_recursively, refuse_calls_over_rows};

/// The column a pulled-up `IN` subquery's output is carried under.
const SEMI_IN_COLUMN: &str = "__c_in";

/// The carried relation whose columns are the values of a DML statement's
/// uncorrelated sublinks.
const INIT_PLAN_RELATION: &str = "__carried_initplan";

/// The carried relation whose columns are the numbers a DML statement's row
/// counter (Oracle's ROWNUM) gave its target rows.
const ROW_NUMBER_RELATION: &str = "__carried_row_number";

/// The column the value of the uncorrelated sublink numbered `ordinal` is
/// computed and carried under.
fn init_plan_column_name(ordinal: usize) -> String {
    format!("__initplan_{ordinal}")
}

/// The metadata of a junk column carrying column `source_column` of
/// `relation`, or of `relation`'s presence column when `source_column` is
/// `None`.
pub(crate) fn junk_metadata(
    relation: &TableReference,
    source_column: Option<&str>,
) -> FieldMetadata {
    let mut metadata = HashMap::from([
        (JUNK_COLUMN_METADATA_KEY.to_string(), "true".to_string()),
        (JUNK_RELATION_METADATA_KEY.to_string(), relation.to_string()),
    ]);
    if let Some(column) = source_column {
        metadata.insert(
            JUNK_SOURCE_COLUMN_METADATA_KEY.to_string(),
            column.to_string(),
        );
    }
    FieldMetadata::from(metadata)
}

/// The carried part of a DML input: the input with its pulled-up semi joins,
/// the junk expressions its projection appends after the target's columns,
/// and the record of each carried relation.
pub(crate) struct CarriedDmlInput {
    pub(crate) source: LogicalPlan,
    pub(crate) junk: Vec<Expr>,
    pub(crate) carried: Vec<CarriedJunkColumns>,
}

/// Plan the carried junk columns of an UPDATE's or DELETE's input.
///
/// `source` is the statement's join tree, under its WHERE filter when it has
/// one; `target` is the relation the target's columns are named through;
/// `set_exprs` are the values the SET list assigns (empty for a DELETE). The
/// WHERE clause's pullable sublinks become [`JoinType::LeftSemiCarry`] joins,
/// and each relation of the result other than the target is carried with
/// the columns of it the WHERE clause and the SET list read. Each
/// uncorrelated scalar or `EXISTS` sublink of the WHERE clause and of
/// `set_exprs` is computed below the clause, read as a column there (in
/// `set_exprs` too), and carried. A sublink several of `set_exprs` read is
/// computed there too ([`compute_shared_sublinks`]). The number a row counter
/// of `source` (Oracle's ROWNUM) gave a row is carried when the WHERE clause
/// or `set_exprs` read it.
pub(crate) fn carry_dml_input(
    source: LogicalPlan,
    target: &TableReference,
    set_exprs: &mut [Expr],
) -> Result<CarriedDmlInput> {
    let mut init_plans = InitPlans::default();
    let (source, filter, semi_conditions) = match source {
        LogicalPlan::Filter(filter) => {
            let pulled =
                pull_up_semi_joins(Arc::unwrap_or_clone(filter.input), filter.predicate)?;
            let (source, filter) = match pulled.filter {
                Some(predicate) => {
                    let first = init_plans.values.len();
                    let predicate = init_plans.hoist_from_where(predicate, true)?;
                    let input = init_plans.compute_from(first, pulled.plan)?;
                    (
                        LogicalPlan::Filter(Filter::try_new(
                            predicate.clone(),
                            Arc::new(input),
                        )?),
                        Some(predicate),
                    )
                }
                None => (pulled.plan, None),
            };
            (source, filter, pulled.conditions)
        }
        other => (other, None, Vec::new()),
    };
    // The values read what a sublink computed below them reads too.
    let mut reads: Vec<Column> = Vec::new();
    for expr in set_exprs.iter() {
        collect_read_columns(expr, &mut reads)?;
    }
    let (source, shared_init_plans) = compute_shared_sublinks(source, set_exprs)?;
    let first = init_plans.values.len();
    for expr in set_exprs.iter_mut() {
        *expr = init_plans.hoist(std::mem::replace(expr, lit(true)), true)?;
    }
    let source = init_plans.compute_from(first, source)?;

    for expr in filter.iter().chain(semi_conditions.iter()) {
        collect_read_columns(expr, &mut reads)?;
    }

    let schema = Arc::clone(source.schema());
    let nullable = nullable_relations(&source)?;
    let mut junk = Vec::new();
    let mut carried = Vec::new();
    for relation in schema_relations(&schema) {
        if relation.resolved_eq(target) {
            continue;
        }
        let ordinal = carried.len();
        let columns = relation_columns_read(&schema, &relation, &reads);
        let mut junk_names = Vec::with_capacity(columns.len());
        for column in &columns {
            let name = carried_junk_column_name(ordinal, column);
            junk.push(
                Expr::Column(Column::new(Some(relation.clone()), column))
                    .alias_with_metadata(
                        name.clone(),
                        Some(junk_metadata(&relation, Some(column.as_str()))),
                    ),
            );
            junk_names.push(name);
        }
        let presence_name = carried_presence_column_name(ordinal);
        let presence = if nullable.iter().any(|candidate| candidate == &relation) {
            presence_of_nullable(&source, &schema, &relation)?
        } else {
            lit(true)
        };
        junk.push(presence.alias_with_metadata(
            presence_name.clone(),
            Some(junk_metadata(&relation, None)),
        ));
        carried.push(CarriedJunkColumns {
            relation,
            columns: junk_names,
            presence: presence_name,
        });
    }
    let init_plan_columns = init_plans
        .values
        .iter()
        .map(|(column, _)| column.clone())
        .chain(shared_init_plans)
        .collect::<Vec<_>>();
    carry_unqualified_columns(
        INIT_PLAN_RELATION,
        &init_plan_columns,
        &mut junk,
        &mut carried,
    );
    let row_numbers = row_number_columns_read(&source, &reads)?;
    carry_unqualified_columns(ROW_NUMBER_RELATION, &row_numbers, &mut junk, &mut carried);
    Ok(CarriedDmlInput {
        source,
        junk,
        carried,
    })
}

/// A sublink several expressions of a SET list read.
struct SharedSublink {
    subquery: Subquery,
    /// The column of the input its value is computed under.
    column: String,
    /// Whether an expression reads the value itself, not a field of it.
    read_whole: bool,
}

/// How the expressions of a SET list read one scalar sublink.
struct SublinkReads {
    subquery: Subquery,
    count: usize,
    /// Whether a value of the list needs it for every row, whatever a
    /// condition around another read of it decides.
    reached: bool,
}

/// Add to `reads` the scalar sublinks `expr` reads. Copies of one sublink hold
/// one plan.
fn collect_sublink_reads(
    expr: &Expr,
    reached: bool,
    reads: &mut Vec<SublinkReads>,
) -> Result<()> {
    if let Expr::ScalarSubquery(subquery) = expr {
        let known = reads
            .iter_mut()
            .find(|known| Arc::ptr_eq(&known.subquery.subquery, &subquery.subquery));
        match known {
            Some(known) => {
                known.count += 1;
                known.reached |= reached;
            }
            None => reads.push(SublinkReads {
                subquery: subquery.clone(),
                count: 1,
                reached,
            }),
        }
        return Ok(());
    }
    let reached = reached && !expr.short_circuits();
    expr.apply_children(|child| {
        collect_sublink_reads(child, reached, reads)?;
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// The scalar sublinks several of `set_exprs`, the values of an UPDATE's SET
/// list over the rows of `source`, read: each computed once for a row in a
/// projection over `source`, and read as a column in `set_exprs`. Two the
/// statement wrote alike are two, each with a value of its own, and one that
/// only conditions decide to read stays where it is read. A field of a row a
/// sublink gives is a column too, so what is carried of it is a value of its
/// own type.
///
/// Also the columns of the result that hold values of uncorrelated sublinks,
/// PostgreSQL's initplans.
pub(crate) fn compute_shared_sublinks(
    source: LogicalPlan,
    set_exprs: &mut [Expr],
) -> Result<(LogicalPlan, Vec<String>)> {
    let mut reads = Vec::new();
    for expr in set_exprs.iter() {
        collect_sublink_reads(expr, true, &mut reads)?;
    }
    let mut shared = reads
        .into_iter()
        .filter(|sublink| sublink.count > 1 && sublink.reached)
        .enumerate()
        .map(|(ordinal, sublink)| SharedSublink {
            subquery: sublink.subquery,
            column: format!("__shared_sublink_{ordinal}"),
            read_whole: false,
        })
        .collect::<Vec<_>>();
    if shared.is_empty() {
        return Ok((source, Vec::new()));
    }
    // Each field read, with the sublink it is of and the column it is
    // computed under.
    let mut fields: Vec<(Expr, usize, String)> = Vec::new();
    for expr in set_exprs.iter_mut() {
        let read = std::mem::replace(expr, lit(true)).transform_down(|node| {
            if let Some(place) = shared_sublink(&shared, &node) {
                let sublink = &mut shared[place];
                sublink.read_whole = true;
                let column = Column::new_unqualified(sublink.column.as_str());
                return Ok(Transformed::new(
                    Expr::Column(column),
                    true,
                    TreeNodeRecursion::Jump,
                ));
            }
            let Expr::ScalarFunction(mut call) = node else {
                return Ok(Transformed::no(node));
            };
            let place = match call.args.as_slice() {
                [row, Expr::Literal(..)] => shared_sublink(&shared, row)
                    .filter(|place| gives_a_row(&shared[*place].subquery)),
                _ => None,
            };
            let Some(place) = place else {
                return Ok(Transformed::no(Expr::ScalarFunction(call)));
            };
            call.args[0] =
                Expr::Column(Column::new_unqualified(shared[place].column.as_str()));
            let field = Expr::ScalarFunction(call);
            let known = fields.iter().position(|(read, _, _)| *read == field);
            let position = match known {
                Some(position) => position,
                None => {
                    let column = format!("__shared_sublink_field_{}", fields.len());
                    fields.push((field, place, column));
                    fields.len() - 1
                }
            };
            Ok(Transformed::new(
                Expr::Column(Column::new_unqualified(fields[position].2.as_str())),
                true,
                TreeNodeRecursion::Jump,
            ))
        })?;
        *expr = read.data;
    }

    let own = source.schema().columns();
    let values = shared.iter().map(|sublink| {
        Expr::ScalarSubquery(sublink.subquery.clone()).alias(sublink.column.as_str())
    });
    let computed = own
        .iter()
        .cloned()
        .map(Expr::Column)
        .chain(values)
        .collect::<Vec<_>>();
    let mut plan =
        Projection::try_new(computed, Arc::new(source)).map(LogicalPlan::Projection)?;
    if !fields.is_empty() {
        let whole = shared
            .iter()
            .filter(|sublink| sublink.read_whole)
            .map(|sublink| Column::new_unqualified(sublink.column.as_str()));
        let read = own
            .into_iter()
            .chain(whole)
            .map(Expr::Column)
            .chain(
                fields
                    .iter()
                    .map(|(field, _, column)| field.clone().alias(column.as_str())),
            )
            .collect::<Vec<_>>();
        plan = Projection::try_new(read, Arc::new(plan)).map(LogicalPlan::Projection)?;
    }

    let mut init_plans = Vec::new();
    for (place, sublink) in shared.iter().enumerate() {
        if plan_has_outer_reference(&sublink.subquery.subquery)? {
            continue;
        }
        if sublink.read_whole {
            init_plans.push(sublink.column.clone());
        }
        init_plans.extend(
            fields
                .iter()
                .filter(|(_, of, _)| *of == place)
                .map(|(_, _, column)| column.clone()),
        );
    }
    Ok((plan, init_plans))
}

/// Whether the value of `subquery` is a row, whose fields are read.
fn gives_a_row(subquery: &Subquery) -> bool {
    subquery
        .subquery
        .schema()
        .fields()
        .last()
        .is_some_and(|value| matches!(value.data_type(), DataType::Struct(_)))
}

/// Where among `shared` the sublink `expr` is.
fn shared_sublink(shared: &[SharedSublink], expr: &Expr) -> Option<usize> {
    let Expr::ScalarSubquery(subquery) = expr else {
        return None;
    };
    shared
        .iter()
        .position(|known| Arc::ptr_eq(&known.subquery.subquery, &subquery.subquery))
}

/// Carry `columns`, unqualified columns of a DML input, as the columns of one
/// more carried relation named `relation`, present for every row. Nothing is
/// carried when `columns` is empty.
fn carry_unqualified_columns(
    relation: &str,
    columns: &[String],
    junk: &mut Vec<Expr>,
    carried: &mut Vec<CarriedJunkColumns>,
) {
    if columns.is_empty() {
        return;
    }
    let relation = TableReference::bare(relation);
    let ordinal = carried.len();
    let mut junk_names = Vec::with_capacity(columns.len());
    for column in columns {
        let name = carried_junk_column_name(ordinal, column);
        junk.push(
            Expr::Column(Column::new_unqualified(column)).alias_with_metadata(
                name.clone(),
                Some(junk_metadata(&relation, Some(column.as_str()))),
            ),
        );
        junk_names.push(name);
    }
    let presence_name = carried_presence_column_name(ordinal);
    junk.push(lit(true).alias_with_metadata(
        presence_name.clone(),
        Some(junk_metadata(&relation, None)),
    ));
    carried.push(CarriedJunkColumns {
        relation,
        columns: junk_names,
        presence: presence_name,
    });
}

/// The counter columns of the row counters of `source` (Oracle's ROWNUM over
/// an UPDATE's or DELETE's target rows) that `reads` reads, as unqualified
/// columns of `source`'s output. The number a row took is the main plan's:
/// a recheck of one row cannot count the rows again, so it reads the number
/// the row carries.
fn row_number_columns_read(
    source: &LogicalPlan,
    reads: &[Column],
) -> Result<Vec<String>> {
    let mut counters: Vec<String> = Vec::new();
    source.apply(|node| {
        if let Some(counter) = RowCounter::of(node) {
            let name = counter.counter_field().name();
            let column = Column::new_unqualified(name);
            if reads.contains(&column)
                && source.schema().has_column(&column)
                && !counters.contains(name)
            {
                counters.push(name.clone());
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(counters)
}

/// The uncorrelated sublinks of a DML statement's WHERE clause and SET list,
/// each with the column its value is computed under.
#[derive(Default)]
struct InitPlans {
    values: Vec<(String, Expr)>,
}

impl InitPlans {
    /// `predicate`, a WHERE clause, with its uncorrelated sublinks read as
    /// columns. A conjunct that is itself an `EXISTS` keeps its sublink: it
    /// holds on every row the statement writes, so the recheck has no value
    /// to read for it.
    fn hoist_from_where(&mut self, predicate: Expr, reached: bool) -> Result<Expr> {
        match predicate {
            Expr::BinaryExpr(BinaryExpr {
                left,
                op: Operator::And,
                right,
            }) => Ok(self
                .hoist_from_where(*left, false)?
                .and(self.hoist_from_where(*right, false)?)),
            exists @ Expr::Exists(_) => Ok(exists),
            Expr::Not(inner) if matches!(inner.as_ref(), Expr::Exists(_)) => {
                Ok(Expr::Not(inner))
            }
            other => self.hoist(other, reached),
        }
    }

    /// `expr` with each uncorrelated scalar or `EXISTS` sublink in it read as
    /// the column its value is computed under. `reached` means that reaching
    /// the containing clause requires this expression, subject to the CASE
    /// choices already surrounding its initplans.
    fn hoist(&mut self, expr: Expr, reached: bool) -> Result<Expr> {
        if !expr_has_subquery(&expr)? {
            return Ok(expr);
        }
        self.hoist_node(expr, reached).data()
    }

    fn hoist_node(&mut self, expr: Expr, reached: bool) -> Result<Transformed<Expr>> {
        if is_init_plan(&expr)? {
            let column = init_plan_column_name(self.values.len());
            self.values.push((column.clone(), expr));
            return Ok(Transformed::yes(Expr::Column(Column::new_unqualified(
                column,
            ))));
        }
        if let Expr::Case(case) = expr {
            return self.hoist_case(case, reached).map(Transformed::yes);
        }
        let reached = reached && !expr.short_circuits();
        expr.map_children(|child| self.hoist_node(child, reached))
    }

    /// Keep the CASE choices that are the same for every candidate and its
    /// refreshed version on each extracted value, not just on the expression
    /// that reads it. A row-dependent or volatile choice must not mask a
    /// carried value: EvalPlanQual may choose differently. Later choices
    /// still inherit whatever invariant prefix led to that choice.
    fn hoist_case(&mut self, case: Case, reached: bool) -> Result<Expr> {
        let mut fixed = match &case.expr {
            Some(base) => repeatable_case_test(base, reached)?,
            None => true,
        };
        let base = case
            .expr
            .map(|expr| self.hoist_node(*expr, reached).map(|e| Box::new(e.data)))
            .transpose()?;
        let mut arms = Vec::with_capacity(case.when_then_expr.len());
        let mut prefix = 0;
        for (when, then) in case.when_then_expr {
            let test_reached = reached && fixed;
            let test_fixed = fixed && repeatable_case_test(&when, test_reached)?;
            let when =
                self.hoist_in_arm(*when, test_reached, &base, &arms[..prefix], None)?;
            let then = self.hoist_in_arm(
                *then,
                reached && test_fixed,
                &base,
                &arms[..prefix],
                test_fixed.then_some(&when),
            )?;
            arms.push((Box::new(when), Box::new(then)));
            if test_fixed {
                prefix += 1;
            }
            fixed = test_fixed;
        }
        let otherwise = case
            .else_expr
            .map(|expr| {
                self.hoist_in_arm(*expr, reached && fixed, &base, &arms[..prefix], None)
                    .map(Box::new)
            })
            .transpose()?;
        Ok(Expr::Case(Case::new(base, arms, otherwise)))
    }

    /// The initplans in `expr` are needed only after every `prior` test
    /// missed, and, for a THEN arm, after `selected` matched. Use the same
    /// CASE operand and tests so a simple CASE and SQL UNKNOWN keep their
    /// comparison and first-match semantics. A masked sublink occurs only
    /// once: its bound value, not the sublink, is read in the recheck.
    fn hoist_in_arm(
        &mut self,
        expr: Expr,
        reached: bool,
        base: &Option<Box<Expr>>,
        prior: &[(Box<Expr>, Box<Expr>)],
        selected: Option<&Expr>,
    ) -> Result<Expr> {
        let first = self.values.len();
        let result = self.hoist_node(expr, reached)?.data;
        if !prior.is_empty() || selected.is_some() {
            for (_, value) in &mut self.values[first..] {
                let mut tests =
                    Vec::with_capacity(prior.len() + usize::from(selected.is_some()));
                tests.extend(
                    prior.iter().map(|(test, _)| {
                        (test.clone(), Box::new(lit(ScalarValue::Null)))
                    }),
                );
                let body = Box::new(std::mem::replace(value, lit(ScalarValue::Null)));
                let otherwise = match selected {
                    Some(test) => {
                        tests.push((Box::new(test.clone()), body));
                        None
                    }
                    None => Some(body),
                };
                *value = Expr::Case(Case::new(base.clone(), tests, otherwise));
            }
        }
        Ok(result)
    }

    /// `input` with the values hoisted since the `first`-th computed in a
    /// projection over it, beside every column of it.
    fn compute_from(&self, first: usize, input: LogicalPlan) -> Result<LogicalPlan> {
        let Some(values) = self.values.get(first..).filter(|values| !values.is_empty())
        else {
            return Ok(input);
        };
        let exprs = input
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .chain(
                values
                    .iter()
                    .map(|(column, value)| value.clone().alias(column.as_str())),
            )
            .collect::<Vec<_>>();
        Projection::try_new(exprs, Arc::new(input)).map(LogicalPlan::Projection)
    }
}

/// A selector that can be read again when producing an initplan. A row or
/// volatile call may change at the write site. Under a short-circuit choice
/// we cannot reproduce, do not speculate a computation that could itself
/// raise: literals and already-bound inputs need no computation.
fn repeatable_case_test(test: &Expr, reached: bool) -> Result<bool> {
    if !reached {
        return Ok(matches!(test, Expr::Literal(..) | Expr::Placeholder(_)));
    }
    Ok(!test.exists(|node| {
        Ok(node.is_volatile_node()
            || node.subquery().is_some()
            || matches!(
                node,
                Expr::Column(_)
                    | Expr::OuterReferenceColumn(..)
                    | Expr::ScalarVariable(..)
                    | Expr::QuantifiedOperand(_)
                    | Expr::AggregateFunction(_)
                    | Expr::WindowFunction(_)
            ))
    })?)
}

/// Whether `expr` is a sublink PostgreSQL computes once per statement as an
/// initplan: a scalar or `EXISTS` subquery that reads no column of the query
/// around it.
fn is_init_plan(expr: &Expr) -> Result<bool> {
    match expr {
        Expr::ScalarSubquery(subquery) | Expr::Exists(Exists { subquery, .. }) => {
            Ok(!plan_has_outer_reference(&subquery.subquery)?)
        }
        _ => Ok(false),
    }
}

/// What pulling the WHERE clause's sublinks up produced.
struct PulledSemiJoins {
    plan: LogicalPlan,
    /// The conjuncts that stayed in the WHERE filter.
    filter: Option<Expr>,
    /// The condition of every semi join pulled up.
    conditions: Vec<Expr>,
}

fn pull_up_semi_joins(input: LogicalPlan, predicate: Expr) -> Result<PulledSemiJoins> {
    let mut plan = input;
    let mut remaining = Vec::new();
    let mut conditions = Vec::new();
    let mut ordinal = 0usize;
    for conjunct in split_conjunction_owned(predicate) {
        let alias = TableReference::bare(format!("__carried_semi_{ordinal}"));
        match semi_join_of(&conjunct, &alias)? {
            Some((inner, condition)) => {
                plan = LogicalPlanBuilder::from(plan)
                    .join_on(inner, JoinType::LeftSemiCarry, condition.iter().cloned())?
                    .build()?;
                conditions.extend(condition);
                ordinal += 1;
            }
            None => remaining.push(conjunct),
        }
    }
    Ok(PulledSemiJoins {
        plan,
        filter: conjunction(remaining),
        conditions,
    })
}

/// The carried semi join a WHERE conjunct is, aliased `alias`: its inner side
/// and its condition. `None` when the conjunct is not a sublink PostgreSQL
/// pulls up: a positive `IN` over an uncorrelated subquery, or a positive
/// `EXISTS` whose subquery's WHERE clause holds its only correlation.
fn semi_join_of(
    conjunct: &Expr,
    alias: &TableReference,
) -> Result<Option<(LogicalPlan, Vec<Expr>)>> {
    match conjunct {
        Expr::InSubquery(InSubquery {
            expr,
            subquery,
            negated: false,
        }) => {
            if plan_has_outer_reference(&subquery.subquery)? {
                return Ok(None);
            }
            let LogicalPlan::Projection(projection) = subquery.subquery.as_ref() else {
                return Ok(None);
            };
            let [output] = projection.expr.as_slice() else {
                return Ok(None);
            };
            let carried_output = output.clone().unalias().alias_with_metadata(
                SEMI_IN_COLUMN,
                Some(junk_metadata(alias, Some(SEMI_IN_COLUMN))),
            );
            let inner =
                carried_side(alias, vec![carried_output], Arc::clone(&projection.input))?;
            let condition = expr.as_ref().clone().eq(Expr::Column(Column::new(
                Some(alias.clone()),
                SEMI_IN_COLUMN,
            )));
            Ok(Some((inner, vec![condition])))
        }
        Expr::Exists(Exists {
            subquery,
            negated: false,
        }) => {
            let LogicalPlan::Projection(projection) = subquery.subquery.as_ref() else {
                return Ok(None);
            };
            for expr in &projection.expr {
                if expr_has_outer_reference(expr)? {
                    return Ok(None);
                }
            }
            let LogicalPlan::Filter(filter) = projection.input.as_ref() else {
                return Ok(None);
            };
            let mut correlated = Vec::new();
            let mut local = Vec::new();
            for conjunct in split_conjunction(&filter.predicate) {
                if expr_has_outer_reference(conjunct)? {
                    correlated.push(conjunct.clone());
                } else {
                    local.push(conjunct.clone());
                }
            }
            // Pulling up EXISTS moves the correlation out of the inner
            // query. A locking EXISTS must instead lock only the first row
            // that satisfies it for this outer row.
            if correlated.is_empty() || level_locks_rows(&filter.input)? {
                return Ok(None);
            }
            for conjunct in &correlated {
                if expr_has_subquery(conjunct)? {
                    return Ok(None);
                }
            }
            let rest = match conjunction(local) {
                Some(predicate) => Arc::new(LogicalPlan::Filter(Filter::try_new(
                    predicate,
                    Arc::clone(&filter.input),
                )?)),
                None => Arc::clone(&filter.input),
            };
            if plan_has_outer_reference(&rest)? {
                return Ok(None);
            }
            let mut inner_columns: Vec<Column> = Vec::new();
            for conjunct in &correlated {
                conjunct.apply(|expr| {
                    if let Expr::Column(column) = expr
                        && !inner_columns.contains(column)
                    {
                        inner_columns.push(column.clone());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            if inner_columns.is_empty() {
                return Ok(None);
            }
            let carried_name = |position: usize| format!("__c{position}");
            let exprs = inner_columns
                .iter()
                .enumerate()
                .map(|(position, column)| {
                    let name = carried_name(position);
                    let metadata = junk_metadata(alias, Some(name.as_str()));
                    Expr::Column(column.clone()).alias_with_metadata(name, Some(metadata))
                })
                .collect();
            let inner = carried_side(alias, exprs, rest)?;
            let condition = correlated
                .into_iter()
                .map(|conjunct| {
                    conjunct
                        .transform(|expr| {
                            Ok(match expr {
                                Expr::Column(column) => {
                                    match inner_columns
                                        .iter()
                                        .position(|inner| inner == &column)
                                    {
                                        Some(position) => {
                                            Transformed::yes(Expr::Column(Column::new(
                                                Some(alias.clone()),
                                                carried_name(position),
                                            )))
                                        }
                                        None => Transformed::no(Expr::Column(column)),
                                    }
                                }
                                Expr::OuterReferenceColumn(_, column) => {
                                    Transformed::yes(Expr::Column(column))
                                }
                                other => Transformed::no(other),
                            })
                        })
                        .data()
                })
                .collect::<Result<Vec<_>>>()?;
            Ok(Some((inner, condition)))
        }
        _ => Ok(None),
    }
}

/// The inner side of a carried semi join: `exprs` over `input`, under `alias`.
fn carried_side(
    alias: &TableReference,
    exprs: Vec<Expr>,
    input: Arc<LogicalPlan>,
) -> Result<LogicalPlan> {
    let projection = LogicalPlan::Projection(Projection::try_new(exprs, input)?);
    SubqueryAlias::try_new(Arc::new(projection), alias.clone())
        .map(LogicalPlan::SubqueryAlias)
}

fn expr_has_outer_reference(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| Ok(matches!(expr, Expr::OuterReferenceColumn(_, _))))
}

fn expr_has_subquery(expr: &Expr) -> Result<bool> {
    expr.exists(|expr| Ok(expr.subquery().is_some()))
}

/// Whether any expression of `plan` or of a subquery inside it holds an
/// outer reference.
fn plan_has_outer_reference(plan: &LogicalPlan) -> Result<bool> {
    let mut found = false;
    let mut entered = EnteredQueries::default();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            found = expr_has_outer_reference(expr)?;
            Ok(if found {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        Ok(if found {
            TreeNodeRecursion::Stop
        } else {
            entered.below(node)
        })
    })?;
    Ok(found)
}

/// Every column `expr` reads: its own columns and the outer references of
/// the subqueries inside it.
fn collect_read_columns(expr: &Expr, reads: &mut Vec<Column>) -> Result<()> {
    expr.apply(|expr| {
        match expr {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => {
                if !reads.contains(column) {
                    reads.push(column.clone());
                }
            }
            other => {
                if let Some(subquery) = other.subquery() {
                    let mut entered = EnteredQueries::default();
                    subquery.subquery.apply_with_subqueries(|node| {
                        node.apply_expressions(|expr| {
                            expr.apply(|expr| {
                                if let Expr::OuterReferenceColumn(_, column) = expr
                                    && !reads.contains(column)
                                {
                                    reads.push(column.clone());
                                }
                                Ok(TreeNodeRecursion::Continue)
                            })
                        })?;
                        Ok(entered.below(node))
                    })?;
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// The qualifiers of `schema`'s fields, in order of first appearance.
fn schema_relations(schema: &DFSchemaRef) -> Vec<TableReference> {
    let mut relations: Vec<TableReference> = Vec::new();
    for (qualifier, _) in schema.iter() {
        if let Some(qualifier) = qualifier
            && !relations.contains(qualifier)
        {
            relations.push(qualifier.clone());
        }
    }
    relations
}

/// The columns of `relation` among `reads`, in `schema`'s order.
fn relation_columns_read(
    schema: &DFSchemaRef,
    relation: &TableReference,
    reads: &[Column],
) -> Vec<String> {
    schema
        .iter()
        .filter(|(qualifier, _)| *qualifier == Some(relation))
        .map(|(_, field)| field.name().clone())
        .filter(|name| {
            reads.iter().any(|read| {
                read.name == *name
                    && read
                        .relation
                        .as_ref()
                        .is_some_and(|read_relation| read_relation.resolved_eq(relation))
            })
        })
        .collect()
}

/// The relations an outer join of `plan` can null-extend.
fn nullable_relations(plan: &LogicalPlan) -> Result<Vec<TableReference>> {
    let mut nullable: Vec<TableReference> = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Join(Join {
            left,
            right,
            join_type,
            ..
        }) = node
        {
            let extended: Vec<&DFSchemaRef> = match join_type {
                JoinType::Left => vec![right.schema()],
                JoinType::Right => vec![left.schema()],
                JoinType::Full => vec![left.schema(), right.schema()],
                JoinType::Inner
                | JoinType::LeftSemi
                | JoinType::RightSemi
                | JoinType::LeftAnti
                | JoinType::RightAnti
                | JoinType::LeftMark
                | JoinType::RightMark
                | JoinType::LeftSemiCarry => Vec::new(),
            };
            for schema in extended {
                for relation in schema_relations(schema) {
                    if !nullable.contains(&relation) {
                        nullable.push(relation);
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(nullable)
}

/// The presence of a relation an outer join can null-extend: one of its
/// columns that its own rows never hold NULL in is non-NULL, or, when it has
/// none, not all of its columns are NULL. A null-extended row reads NULL in
/// every carried column either way.
fn presence_of_nullable(
    plan: &LogicalPlan,
    schema: &DFSchemaRef,
    relation: &TableReference,
) -> Result<Expr> {
    let own_schema = relation_own_schema(plan, relation)?;
    let required = own_schema.as_ref().and_then(|own| {
        own.iter()
            .find(|(qualifier, field)| {
                *qualifier == Some(relation) && !field.is_nullable()
            })
            .map(|(_, field)| field.name().clone())
    });
    if let Some(name) = required {
        return Ok(Expr::Column(Column::new(Some(relation.clone()), name)).is_not_null());
    }
    let all_null = schema
        .iter()
        .filter(|(qualifier, _)| *qualifier == Some(relation))
        .map(|(_, field)| {
            Expr::Column(Column::new(Some(relation.clone()), field.name())).is_null()
        })
        .reduce(Expr::and);
    Ok(match all_null {
        Some(all_null) => Expr::Not(Box::new(all_null)),
        None => lit(true),
    })
}

/// The schema of the FROM item `relation` names, before any join null-extends
/// it.
fn relation_own_schema(
    plan: &LogicalPlan,
    relation: &TableReference,
) -> Result<Option<DFSchemaRef>> {
    let mut found = None;
    plan.apply(|node| {
        let own = match node {
            LogicalPlan::SubqueryAlias(alias) if &alias.alias == relation => true,
            LogicalPlan::TableScan(scan) if scan.table_name.resolved_eq(relation) => true,
            _ => false,
        };
        if own {
            found = Some(Arc::clone(node.schema()));
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(found)
}

/// Plan the carried junk columns of a locking query level (`SELECT ... FOR
/// UPDATE OF t`), as PostgreSQL's `preprocess_targetlist` adds its rowmark
/// junk columns, so the level's row-lock operator rechecks a refreshed row
/// with every relation it does not lock fixed at the row it joined.
///
/// The positive `IN` and `EXISTS` sublinks of the level's WHERE clause that
/// [`carry_dml_input`] pulls up are pulled up the same way, into
/// [`JoinType::LeftSemiCarry`] joins. Then the level's select list carries,
/// through its ORDER BY and LIMIT, the columns of each relation it does not
/// lock that a predicate linking it to a locked relation reads, with each
/// such relation's presence column, and a projection on top restores the
/// level's own output, so the query around the level never sees them. A
/// level whose relations are all locked, or that locks none, is returned
/// unchanged.
pub(crate) fn add_locking_junk_columns(plan: LogicalPlan) -> Result<LogicalPlan> {
    let Some(level) = locking_level_input(&plan) else {
        return Ok(plan);
    };
    let mut items: Vec<(TableReference, bool)> = Vec::new();
    let mut predicates: Vec<Expr> = Vec::new();
    collect_level(level, &mut items, &mut predicates)?;
    if !items.iter().any(|(_, locked)| *locked) {
        return Ok(plan);
    }
    let plan = match level {
        LogicalPlan::Filter(filter) => {
            let pulled = pull_up_semi_joins(
                filter.input.as_ref().clone(),
                filter.predicate.clone(),
            )?;
            if pulled.conditions.is_empty() {
                plan
            } else {
                let input = match pulled.filter {
                    Some(predicate) => LogicalPlan::Filter(Filter::try_new(
                        predicate,
                        Arc::new(pulled.plan),
                    )?),
                    None => pulled.plan,
                };
                replace_level_input(&plan, input)?
            }
        }
        _ => plan,
    };
    let Some(level) = locking_level_input(&plan) else {
        return Ok(plan);
    };
    let mut items: Vec<(TableReference, bool)> = Vec::new();
    let mut predicates: Vec<Expr> = Vec::new();
    collect_level(level, &mut items, &mut predicates)?;
    let locked: Vec<&TableReference> = items
        .iter()
        .filter(|(_, locked)| *locked)
        .map(|(relation, _)| relation)
        .collect();
    let mut reads: Vec<Column> = Vec::new();
    for predicate in &predicates {
        let mut columns = Vec::new();
        collect_read_columns(predicate, &mut columns)?;
        let reads_locked = columns.iter().any(|column| {
            column.relation.as_ref().is_some_and(|relation| {
                locked.iter().any(|locked| relation.resolved_eq(locked))
            })
        });
        if reads_locked {
            for column in columns {
                if !reads.contains(&column) {
                    reads.push(column);
                }
            }
        }
    }
    let schema = Arc::clone(level.schema());
    let nullable = nullable_relations(level)?;
    let mut junk = Vec::new();
    let mut ordinal = 0usize;
    for (relation, is_locked) in &items {
        if *is_locked {
            continue;
        }
        let columns = relation_columns_read(&schema, relation, &reads);
        if columns.is_empty() {
            continue;
        }
        for column in &columns {
            junk.push(
                Expr::Column(Column::new(Some(relation.clone()), column))
                    .alias_with_metadata(
                        carried_junk_column_name(ordinal, column),
                        Some(junk_metadata(relation, Some(column.as_str()))),
                    ),
            );
        }
        let presence = if nullable.iter().any(|candidate| candidate == relation) {
            presence_of_nullable(level, &schema, relation)?
        } else {
            lit(true)
        };
        junk.push(presence.alias_with_metadata(
            carried_presence_column_name(ordinal),
            Some(junk_metadata(relation, None)),
        ));
        ordinal += 1;
    }
    if junk.is_empty() {
        return Ok(plan);
    }
    let Some(extended) = extend_level_output(&plan, &junk)? else {
        return Ok(plan);
    };
    // The level's own output, without the junk columns behind it.
    let output = plan
        .schema()
        .iter()
        .map(|(qualifier, field)| {
            Expr::Column(Column::new(qualifier.cloned(), field.name()))
        })
        .collect::<Vec<_>>();
    Projection::try_new(output, Arc::new(extended)).map(LogicalPlan::Projection)
}

/// `plan` with the input of its select-list projection replaced by `input`,
/// and the ORDER BY, LIMIT and projections above it rebuilt over it.
fn replace_level_input(plan: &LogicalPlan, input: LogicalPlan) -> Result<LogicalPlan> {
    match plan {
        LogicalPlan::Limit(_) | LogicalPlan::Sort(_) => {
            let inputs = plan.inputs();
            let [below] = inputs.as_slice() else {
                return internal_err!("a LIMIT or ORDER BY has one input");
            };
            let below = replace_level_input(below, input)?;
            plan.with_new_exprs(plan.expressions(), vec![below])
        }
        LogicalPlan::Projection(projection) => {
            let below = match projection.input.as_ref() {
                LogicalPlan::Limit(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Projection(_) => {
                    replace_level_input(&projection.input, input)?
                }
                _ => input,
            };
            Projection::try_new(projection.expr.clone(), Arc::new(below))
                .map(LogicalPlan::Projection)
        }
        _ => internal_err!(
            "a locking query level has no select list to carry its junk columns"
        ),
    }
}

/// The input of a query level's select-list projection: below its LIMIT,
/// ORDER BY and select-list projections.
fn locking_level_input(plan: &LogicalPlan) -> Option<&LogicalPlan> {
    match plan {
        LogicalPlan::Limit(limit) => locking_level_input(&limit.input),
        LogicalPlan::Sort(sort) => locking_level_input(&sort.input),
        LogicalPlan::Projection(projection) => match projection.input.as_ref() {
            LogicalPlan::Limit(_) | LogicalPlan::Sort(_) | LogicalPlan::Projection(_) => {
                locking_level_input(&projection.input)
            }
            other => Some(other),
        },
        _ => None,
    }
}

/// A table alias belongs to this query level. A derived table, view or
/// common table expression locks its own rows at its own level.
fn level_locks_rows(plan: &LogicalPlan) -> Result<bool> {
    let visited = plan.apply(|node| {
        Ok(match node {
            LogicalPlan::SubqueryAlias(alias) if !alias.is_table_alias() => {
                TreeNodeRecursion::Jump
            }
            LogicalPlan::TableScan(scan) if scan.row_lock.is_some() => {
                TreeNodeRecursion::Stop
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(visited == TreeNodeRecursion::Stop)
}

/// The FROM items of a query level, each with whether a lock reaches one of
/// its table scans, and the level's own predicates: its filters and join
/// conditions, not those inside a FROM item.
fn collect_level(
    plan: &LogicalPlan,
    items: &mut Vec<(TableReference, bool)>,
    predicates: &mut Vec<Expr>,
) -> Result<()> {
    match plan {
        LogicalPlan::SubqueryAlias(alias) => {
            items.push((alias.alias.clone(), level_locks_rows(plan)?));
        }
        LogicalPlan::TableScan(scan) => {
            items.push((scan.table_name.clone(), scan.row_lock.is_some()));
            predicates.extend(scan.filters.iter().cloned());
        }
        LogicalPlan::Filter(filter) => {
            predicates.extend(split_conjunction(&filter.predicate).into_iter().cloned());
            collect_level(&filter.input, items, predicates)?;
        }
        LogicalPlan::Join(join) => {
            for (left, right) in &join.on {
                predicates.push(left.clone().eq(right.clone()));
            }
            if let Some(filter) = &join.filter {
                predicates.extend(split_conjunction(filter).into_iter().cloned());
            }
            collect_level(&join.left, items, predicates)?;
            collect_level(&join.right, items, predicates)?;
        }
        other => {
            for input in other.inputs() {
                collect_level(input, items, predicates)?;
            }
        }
    }
    Ok(())
}

/// `plan` with `junk` appended to its select-list projection and carried
/// through the ORDER BY, LIMIT and projections above it; `None` when the
/// level's output is not a projection the junk columns can join.
fn extend_level_output(plan: &LogicalPlan, junk: &[Expr]) -> Result<Option<LogicalPlan>> {
    match plan {
        LogicalPlan::Limit(_) | LogicalPlan::Sort(_) => {
            let inputs = plan.inputs();
            let [input] = inputs.as_slice() else {
                return Ok(None);
            };
            let Some(input) = extend_level_output(input, junk)? else {
                return Ok(None);
            };
            plan.with_new_exprs(plan.expressions(), vec![input])
                .map(Some)
        }
        LogicalPlan::Projection(projection) => {
            let mut exprs = projection.expr.clone();
            let input = match projection.input.as_ref() {
                LogicalPlan::Limit(_)
                | LogicalPlan::Sort(_)
                | LogicalPlan::Projection(_) => {
                    let Some(input) = extend_level_output(&projection.input, junk)?
                    else {
                        return Ok(None);
                    };
                    exprs.extend(junk.iter().map(|expr| {
                        let name = match expr {
                            Expr::Alias(alias) => alias.name.clone(),
                            other => other.schema_name().to_string(),
                        };
                        Expr::Column(Column::new_unqualified(name))
                    }));
                    Arc::new(input)
                }
                _ => {
                    exprs.extend(junk.iter().cloned());
                    Arc::clone(&projection.input)
                }
            };
            Projection::try_new(exprs, input)
                .map(LogicalPlan::Projection)
                .map(Some)
        }
        _ => Ok(None),
    }
}

/// The name PostgreSQL gives a RETURNING list's before row.
const OLD_ROW: &str = "old";

/// The name PostgreSQL gives a RETURNING list's after row.
const NEW_ROW: &str = "new";

/// The prefix of the columns an UPDATE's or DELETE's input carries for
/// RETURNING beside the target's row: the joined relations' columns it
/// reads, each once.
const RETURNING_PASSTHROUGH_PREFIX: &str = "__returning_src_";

/// The name of the input column carrying RETURNING's passthrough column
/// numbered `ordinal`.
fn returning_passthrough_name(ordinal: usize) -> String {
    format!("{RETURNING_PASSTHROUGH_PREFIX}{ordinal}")
}

/// Each image exposes the row's stored columns and its own system columns.
/// The internal storage key is not a SQL column, even under OLD or NEW.
fn is_image_field(field: &Field) -> bool {
    field.name() != "_rowid" || !is_system_column(field)
}

/// A RETURNING clause as the statement writes it: its list, and the names
/// `RETURNING WITH (OLD AS o, NEW AS n)` gives the before and after rows.
/// An OraDB `RETURNING ... INTO` stores the row the list computes in the
/// procedural unit's variables, which the unit does: the statement plans
/// the list alone.
#[derive(Clone, Copy)]
pub(crate) struct ReturningList<'a> {
    pub(crate) items: &'a [SelectItem],
    pub(crate) row_aliases: &'a [ReturningRowAlias],
}

/// The statement a RETURNING list belongs to. It decides the row a target
/// column read bare or under the target's own name gives: the new row for
/// INSERT and UPDATE, the old row for DELETE, and for MERGE the row the
/// action applied to it left, the old row of a DELETE action.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReturningStatement {
    Insert,
    Update,
    Delete,
    Merge,
}

/// The names a RETURNING list reads the before and after rows under. A
/// default name (`old`, `new`) one of the statement's relations already has
/// names no row, as PostgreSQL adds a row only under a free name; a name
/// the WITH clause gives that is taken is an error.
pub(crate) struct ReturningRows {
    old: Option<String>,
    new: Option<String>,
    /// Whether a WITH clause names a row: the list is then evaluated over
    /// both rows, whether or not it reads them.
    renamed: bool,
}

impl ReturningRows {
    fn names(&self) -> impl Iterator<Item = &str> {
        self.old.iter().chain(&self.new).map(String::as_str)
    }

    /// Whether `relation` names one of the rows.
    fn names_row(&self, relation: &TableReference) -> bool {
        relation.schema().is_none() && self.names().any(|name| name == relation.table())
    }
}

/// Where a RETURNING list binds.
pub(crate) struct ReturningScope<'a> {
    /// The relations the list reads: the target's row first, its
    /// `target_width` columns named under `target`, then each relation the
    /// statement joins beside it. Through an automatically updatable view the
    /// target's row is the view's.
    pub(crate) binding: &'a LogicalPlan,
    pub(crate) target: TableReference,
    pub(crate) target_width: usize,
    pub(crate) statement: ReturningStatement,
}

/// A RETURNING list bound in its scope.
pub(crate) struct BoundReturning {
    /// One expression per result column. The target's row and the joined
    /// relations' columns are named as the binding scope names them, the
    /// before and after rows' under the names `rows` gives them.
    pub(crate) exprs: Vec<Expr>,
    /// The label of each result column, as PostgreSQL labels it.
    pub(crate) labels: Vec<String>,
    pub(crate) rows: ReturningRows,
    /// Whether the list reads the before or the after row, or a WITH clause
    /// names one: the list is then evaluated over both row images.
    pub(crate) dual_image: bool,
}

impl BoundReturning {
    /// Record the target columns the list reads, under `relation`, the name
    /// the statement's reads of its target are checked under, or as one of
    /// the rows, and return the rights reading them needs.
    pub(crate) fn record_target_reads(
        &self,
        relation: &TableReference,
        columns: &mut Vec<String>,
    ) -> Result<TargetSelectRights> {
        TargetSelectRights::reading_columns_and_recording(
            &self.exprs,
            |column| {
                column.relation.as_ref().is_none_or(|qualifier| {
                    qualifier.resolved_eq(relation) || self.rows.names_row(qualifier)
                })
            },
            columns,
        )
    }
}

/// A wildcard item of a RETURNING list.
enum ReturningWildcard<'a> {
    /// `*`.
    All(&'a WildcardAdditionalOptions),
    /// `name.*`, `(name.*)` or `(name).*`. `(name).*` reads the fields of a
    /// composite column `name` when no relation in scope has that name, so
    /// it names a relation only `written_as_relation` false.
    Relation {
        name: ObjectName,
        options: Option<&'a WildcardAdditionalOptions>,
        written_as_relation: bool,
    },
}

impl<'a> ReturningWildcard<'a> {
    fn of(item: &'a SelectItem) -> Option<Self> {
        fn named(expr: &SQLExpr) -> Option<ObjectName> {
            match expr {
                SQLExpr::Nested(inner, _) => named(inner),
                SQLExpr::Identifier(ident) => Some(ObjectName::from(vec![ident.clone()])),
                SQLExpr::CompoundIdentifier(parts) => {
                    Some(ObjectName::from(parts.clone()))
                }
                _ => None,
            }
        }
        fn parenthesized(expr: &SQLExpr) -> Option<&ObjectName> {
            match expr {
                SQLExpr::Nested(inner, _) => parenthesized(inner),
                SQLExpr::QualifiedWildcard(name, _) => Some(name),
                _ => None,
            }
        }
        match item {
            SelectItem::Wildcard(options) => Some(Self::All(options)),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::ObjectName(name),
                options,
            ) => Some(Self::Relation {
                name: name.clone(),
                options: Some(options),
                written_as_relation: true,
            }),
            SelectItem::QualifiedWildcard(
                SelectItemQualifiedWildcardKind::Expr(expr),
                options,
            ) => named(expr).map(|name| Self::Relation {
                name,
                options: Some(options),
                written_as_relation: false,
            }),
            SelectItem::UnnamedExpr(expr) | SelectItem::ExprWithAlias { expr, .. } => {
                parenthesized(expr).map(|name| Self::Relation {
                    name: name.clone(),
                    options: None,
                    written_as_relation: true,
                })
            }
        }
    }
}

/// PostgreSQL's RETURNING wildcard is the bare `*` or `relation.*`.
fn reject_wildcard_options(options: Option<&WildcardAdditionalOptions>) -> Result<()> {
    if let Some(options) = options
        && (options.opt_ilike.is_some()
            || options.opt_except.is_some()
            || options.opt_replace.is_some()
            || options.opt_rename.is_some())
    {
        return not_impl_err!("RETURNING wildcard options are not supported");
    }
    Ok(())
}

/// The label PostgreSQL gives a bound RETURNING item: its alias (the select
/// list labelled every unaliased expression), or a column's name.
fn returning_label(expr: &Expr) -> String {
    match expr {
        Expr::Alias(alias) => alias.name.clone(),
        Expr::Column(column) => column.name.clone(),
        other => other.schema_name().to_string(),
    }
}

/// `expr` with each outer reference to one of `rows` at its top level, not
/// inside a subquery, read as a column of the row it names.
fn rows_at_top_level(expr: Expr, rows: &ReturningRows) -> Result<Expr> {
    expr.transform(|node| match node {
        Expr::OuterReferenceColumn(_, column)
            if column
                .relation
                .as_ref()
                .is_some_and(|relation| rows.names_row(relation)) =>
        {
            Ok(Transformed::yes(Expr::Column(column)))
        }
        other => Ok(Transformed::no(other)),
    })
    .data()
}

/// Whether `expr` reads a column of a relation `names` accepts, itself or
/// through an outer reference of a subquery at any depth.
fn reads_relation(expr: &Expr, names: &dyn Fn(&TableReference) -> bool) -> Result<bool> {
    let column_of = |column: &Column| column.relation.as_ref().is_some_and(names);
    expr.exists(|node| {
        Ok(match node {
            Expr::Column(column) | Expr::OuterReferenceColumn(_, column) => column_of(column),
            other => match other.subquery() {
                Some(subquery) => {
                    let mut reads = false;
                    let mut entered = EnteredQueries::default();
                    subquery.subquery.apply_with_subqueries(|plan| {
                        for expression in plan.expressions() {
                            if expression.exists(|node| {
                                Ok(matches!(
                                    node,
                                    Expr::OuterReferenceColumn(_, column) if column_of(column)
                                ))
                            })? {
                                reads = true;
                                return Ok(TreeNodeRecursion::Stop);
                            }
                        }
                        Ok(entered.below(plan))
                    })?;
                    reads
                }
                None => false,
            },
        })
    })
}

/// Whether `expr` calls `function`, itself or in a subquery at any depth.
fn calls_function(expr: &Expr, function: &Arc<ScalarUDF>) -> Result<bool> {
    let is_call = |node: &Expr| {
        matches!(
            node,
            Expr::ScalarFunction(call)
                if Arc::ptr_eq(&call.func, function) || call.func.as_ref() == function.as_ref()
        )
    };
    expr.exists(|node| {
        if is_call(node) {
            return Ok(true);
        }
        let Some(subquery) = node.subquery() else {
            return Ok(false);
        };
        let mut calls = false;
        let mut entered = EnteredQueries::default();
        subquery.subquery.apply_with_subqueries(|plan| {
            for expression in plan.expressions() {
                if expression.exists(|node| Ok(is_call(node)))? {
                    calls = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
            }
            Ok(entered.below(plan))
        })?;
        Ok(calls)
    })
}

/// The base row of an automatically updatable view as an evaluation row holds
/// it: a view column's read over the base row, moved to it, reads the row
/// there, inside its subqueries too.
struct BaseRowImage<'a> {
    /// The qualifier the evaluation row names the base row's columns under;
    /// the written row names them bare.
    qualifier: Option<&'a TableReference>,
    /// The evaluation row's columns.
    fields: &'a HashMap<Column, FieldRef>,
}

impl RowReads for BaseRowImage<'_> {
    fn is_row(&self, column: &Column) -> bool {
        reads_bound_row(column)
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        // A rule action can carry a joined value beside its two images.
        // That column retains its own name, independent of the image.
        if self.qualifier.is_some()
            && column.relation.is_none()
            && self.fields.contains_key(column)
        {
            return Ok(Expr::Column(column.clone()));
        }
        Ok(Expr::Column(Column::new(
            self.qualifier.cloned(),
            column.name.as_str(),
        )))
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        match self.fields.get(column) {
            Some(field) => Ok((Arc::clone(field), column.clone())),
            None => internal_err!("RETURNING evaluation row has no column {column}"),
        }
    }
}

impl SqlToRel<'_> {
    /// The names the before and after rows of a RETURNING list take in a
    /// statement whose relations are named in `scope`, under the WITH
    /// clause's `aliases`, as PostgreSQL's `transformReturningClause` adds
    /// them.
    fn returning_rows(
        &self,
        aliases: &[ReturningRowAlias],
        scope: &DFSchema,
    ) -> Result<ReturningRows> {
        let in_scope = |name: &str| {
            scope
                .iter()
                .any(|(qualifier, _)| qualifier.is_some_and(|q| q.table() == name))
        };
        let mut old: Option<String> = None;
        let mut new: Option<String> = None;
        for alias in aliases {
            let name = self.ident_normalizer.normalize(alias.alias.clone());
            let (slot, other) = match alias.version {
                ReturningRowVersion::Old => (&mut old, &new),
                ReturningRowVersion::New => (&mut new, &old),
            };
            if slot.is_some() {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    format!("{} cannot be specified multiple times", alias.version),
                ));
            }
            if in_scope(&name) || other.as_deref() == Some(name.as_str()) {
                return Err(sqlstate_datafusion_err(
                    "42712",
                    format!("table name \"{name}\" specified more than once"),
                ));
            }
            *slot = Some(name);
        }
        if old.is_none() && !in_scope(OLD_ROW) && new.as_deref() != Some(OLD_ROW) {
            old = Some(OLD_ROW.to_string());
        }
        if new.is_none() && !in_scope(NEW_ROW) && old.as_deref() != Some(NEW_ROW) {
            new = Some(NEW_ROW.to_string());
        }
        Ok(ReturningRows {
            old,
            new,
            renamed: !aliases.is_empty(),
        })
    }

    /// Bind a RETURNING list in its scope. The before and after rows are in
    /// scope as the relations of an enclosing query are: only a reference
    /// qualified by a row's name reaches one, and a bare name is the target's
    /// or a joined relation's column, as PostgreSQL leaves the rows' columns
    /// invisible to unqualified names.
    pub(crate) fn bind_returning(
        &self,
        scope: &ReturningScope<'_>,
        returning: ReturningList<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<BoundReturning> {
        let schema = scope.binding.schema();
        let rows = self.returning_rows(returning.row_aliases, schema)?;
        let row_columns = schema
            .fields()
            .iter()
            .take(scope.target_width)
            .filter(|field| is_image_field(field))
            .cloned()
            .collect::<Vec<_>>();
        let row_fields = rows
            .names()
            .flat_map(|name| {
                row_columns.iter().map(move |field| {
                    (
                        Some(TableReference::bare(name)),
                        Arc::new(field.as_ref().clone().with_nullable(true)),
                    )
                })
            })
            .collect::<Vec<_>>();
        let row_schema =
            Arc::new(DFSchema::new_with_metadata(row_fields, HashMap::new())?);
        let depth = planner_context.push_outer_query_schema(row_schema);
        let bound = self.bind_returning_items(
            scope,
            &rows,
            &row_columns,
            returning.items,
            planner_context,
        );
        planner_context.pop_outer_query_schema(depth);
        let (exprs, labels) = bound?;
        // The before and after rows are one row each, as the target's own is.
        if !planner_context.take_outer_level_aggregates(depth).is_empty() {
            return Err(sqlstate_datafusion_err(
                "42803",
                "aggregate functions are not allowed in RETURNING",
            ));
        }
        if scope.statement != ReturningStatement::Merge
            && let Some(function) = self.merge_action_function()
        {
            for expr in &exprs {
                if calls_function(expr, &function)? {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command",
                    ));
                }
            }
        }
        let mut dual_image = rows.renamed;
        for expr in &exprs {
            if dual_image {
                break;
            }
            dual_image = reads_relation(expr, &|relation| rows.names_row(relation))?;
        }
        Ok(BoundReturning {
            exprs,
            labels,
            rows,
            dual_image,
        })
    }

    fn bind_returning_items(
        &self,
        scope: &ReturningScope<'_>,
        rows: &ReturningRows,
        row_columns: &[FieldRef],
        items: &[SelectItem],
        planner_context: &mut PlannerContext,
    ) -> Result<(Vec<Expr>, Vec<String>)> {
        // A wildcard lists a row's user columns, never its system columns.
        let target_columns = |relation: &TableReference| {
            row_columns
                .iter()
                .filter(|field| !is_system_column(field))
                .map(|field| {
                    Expr::Column(Column::new(Some(relation.clone()), field.name()))
                })
                .collect::<Vec<_>>()
        };
        let joined =
            crate::statement::joined_relation_columns(scope.binding, scope.target_width)?;
        let mut exprs = Vec::with_capacity(items.len());
        let mut labels = Vec::with_capacity(items.len());
        for item in items {
            let expansion = match ReturningWildcard::of(item) {
                Some(ReturningWildcard::All(options)) => {
                    reject_wildcard_options(Some(options))?;
                    let target = target_columns(&scope.target);
                    let joined = joined.iter().cloned().map(Expr::Column);
                    // MERGE lists its source's columns before its target's.
                    Some(if scope.statement == ReturningStatement::Merge {
                        joined.chain(target).collect::<Vec<_>>()
                    } else {
                        target.into_iter().chain(joined).collect()
                    })
                }
                Some(ReturningWildcard::Relation {
                    name,
                    options,
                    written_as_relation,
                }) => {
                    reject_wildcard_options(options)?;
                    let relation = self.object_name_to_table_reference(name)?;
                    if rows.names_row(&relation) {
                        Some(target_columns(&relation))
                    } else if self.names_range_variable(
                        &relation,
                        &scope.target,
                        planner_context.range_variables(),
                    )? {
                        Some(target_columns(&scope.target))
                    } else {
                        let mut columns = Vec::new();
                        for column in &joined {
                            if let Some(qualifier) = &column.relation
                                && self.names_range_variable(
                                    &relation,
                                    qualifier,
                                    planner_context.range_variables(),
                                )?
                            {
                                columns.push(Expr::Column(column.clone()));
                            }
                        }
                        if !columns.is_empty() {
                            Some(columns)
                        } else if written_as_relation {
                            let span = Self::wildcard_item_reference_span(item);
                            self.check_from_entry_reference(
                                &relation,
                                None,
                                span,
                                scope.binding.schema(),
                                planner_context,
                            )?;
                            return Err(Self::missing_wildcard_entry_error(
                                &relation, span,
                            ));
                        } else {
                            None
                        }
                    }
                }
                None => None,
            };
            if let Some(columns) = expansion {
                labels.extend(columns.iter().map(returning_label));
                exprs.extend(columns);
                continue;
            }
            let prepared = self.prepare_select_exprs_ref(
                scope.binding,
                std::slice::from_ref(item),
                false,
                planner_context,
            )?;
            for prepared in prepared.exprs {
                let SelectExpr::Expression(expr) = prepared else {
                    return internal_err!("RETURNING item {item} planned as a wildcard");
                };
                // Oracle's `RETURNING sum(c) INTO v` aggregates the rows the
                // statement wrote, which PostgreSQL has no form of.
                if !self.context_provider.oracle_select_list_positions() {
                    refuse_calls_over_rows(&expr, "RETURNING", planner_context)?;
                }
                if has_unnest_expr_recursively(&expr) {
                    return Err(sqlstate_datafusion_err(
                        "0A000",
                        "set-returning functions are not allowed in RETURNING",
                    ));
                }
                let expr = rows_at_top_level(expr, rows)?;
                labels.push(returning_label(&expr));
                exprs.push(expr);
            }
        }
        Ok((exprs, labels))
    }

    /// The function `merge_action()` resolves to, which a MERGE RETURNING
    /// list reads as the action applied to the row.
    pub(crate) fn merge_action_function(&self) -> Option<Arc<ScalarUDF>> {
        self.context_provider.get_function_meta("merge_action")
    }
}

/// Where a RETURNING list's evaluation row holds the target's row.
enum ReturningLayout {
    /// The row the statement leaves, or for a DELETE the row it removes, its
    /// target columns unqualified and the columns an UPDATE's or DELETE's
    /// input carries beside them after them ([`written_row_schema`]).
    Written,
    /// One image under the target's qualifier: the image a MERGE action
    /// applied.
    Applied(TableReference),
    /// The before image then the after image, under these qualifiers.
    /// `default` is the image a target column reads; `None` for MERGE,
    /// whose target column reads the image the row's action applied.
    Images {
        old: TableReference,
        new: TableReference,
        default: Option<TableReference>,
    },
}

/// How a bound RETURNING list reads its scope in the row the executor
/// evaluates it over.
pub(crate) struct ReturningReads<'a> {
    scope: &'a ReturningScope<'a>,
    rows: &'a ReturningRows,
    layout: ReturningLayout,
    /// The names of the target's (or the view's) columns in the binding
    /// scope.
    target_columns: HashSet<String>,
    /// Through an automatically updatable view, each view column's read over
    /// the base row, as the view keeps it
    /// ([`datafusion_expr::BoundSqlExpression`]).
    view_reads: Option<HashMap<String, Expr>>,
    /// The evaluation row's columns known so far, by column.
    fields: HashMap<Column, FieldRef>,
    /// The base row's image columns.
    image_fields: Vec<FieldRef>,
    /// MERGE: the column holding the action applied to the row.
    action: Option<Column>,
    /// MERGE: the function `merge_action()` resolves to.
    merge_action: Option<Arc<ScalarUDF>>,
    reads_source: bool,
    /// UPDATE and DELETE: the joined columns read, each with the projection
    /// that carries it in the input.
    passthrough_sources: Vec<Column>,
    passthrough: Vec<Expr>,
}

impl<'a> ReturningReads<'a> {
    /// The reads of a list bound in `scope` over the evaluation row of a
    /// target whose base row is `base_row`, its columns unqualified.
    /// `view_reads` gives each view column's read over the base row.
    /// `merge_action` is the function `merge_action()` resolves to, for
    /// MERGE.
    pub(crate) fn new(
        scope: &'a ReturningScope<'a>,
        rows: &'a ReturningRows,
        dual_image: bool,
        base_row: &DFSchema,
        view_reads: Option<HashMap<String, Expr>>,
        merge_action: Option<Arc<ScalarUDF>>,
    ) -> Result<Self> {
        let binding = scope.binding.schema();
        let target_fields = binding.fields().iter().take(scope.target_width);
        let target_columns = target_fields
            .map(|field| field.name().clone())
            .collect::<HashSet<_>>();
        let image_fields = base_row
            .fields()
            .iter()
            .filter(|field| is_image_field(field))
            .map(|field| Arc::new(field.as_ref().clone().with_nullable(true)))
            .collect::<Vec<_>>();
        // A row the list cannot name still has its image; it takes a
        // qualifier no relation of the statement and neither row has.
        let image_qualifier = |name: &Option<String>, fallback: &str| {
            if let Some(name) = name {
                return TableReference::bare(name.as_str());
            }
            let mut qualifier = format!("__returning_{fallback}");
            while binding
                .iter()
                .any(|(relation, _)| relation.is_some_and(|r| r.table() == qualifier))
                || rows.names().any(|row| row == qualifier)
            {
                qualifier.insert(0, '_');
            }
            TableReference::bare(qualifier)
        };
        let layout = if dual_image {
            let old = image_qualifier(&rows.old, OLD_ROW);
            let new = image_qualifier(&rows.new, NEW_ROW);
            let default = match scope.statement {
                ReturningStatement::Insert | ReturningStatement::Update => {
                    Some(new.clone())
                }
                ReturningStatement::Delete => Some(old.clone()),
                ReturningStatement::Merge => None,
            };
            ReturningLayout::Images { old, new, default }
        } else {
            match scope.statement {
                ReturningStatement::Insert
                | ReturningStatement::Update
                | ReturningStatement::Delete => ReturningLayout::Written,
                ReturningStatement::Merge => {
                    ReturningLayout::Applied(scope.target.clone())
                }
            }
        };
        let mut fields = HashMap::new();
        match &layout {
            ReturningLayout::Written => {
                for field in base_row.fields() {
                    fields
                        .insert(Column::new_unqualified(field.name()), Arc::clone(field));
                }
            }
            ReturningLayout::Applied(qualifier) => {
                for field in &image_fields {
                    fields.insert(
                        Column::new(Some(qualifier.clone()), field.name()),
                        Arc::clone(field),
                    );
                }
            }
            ReturningLayout::Images { old, new, .. } => {
                for qualifier in [old, new] {
                    for field in &image_fields {
                        fields.insert(
                            Column::new(Some(qualifier.clone()), field.name()),
                            Arc::clone(field),
                        );
                    }
                }
            }
        }
        let action = if scope.statement == ReturningStatement::Merge {
            // The action column is unqualified beside the source's columns,
            // so its name avoids theirs.
            let mut name = "__merge_action".to_string();
            while binding.fields().iter().any(|field| field.name() == &name) {
                name.insert(0, '_');
            }
            let column = Column::new_unqualified(name.clone());
            fields.insert(
                column.clone(),
                Arc::new(Field::new(name, DataType::Utf8, false)),
            );
            Some(column)
        } else {
            None
        };
        if scope.statement == ReturningStatement::Merge {
            for (qualifier, field) in binding.iter().skip(scope.target_width) {
                fields.insert(
                    Column::from((qualifier, field)),
                    Arc::new(field.as_ref().clone().with_nullable(true)),
                );
            }
        }
        Ok(Self {
            scope,
            rows,
            layout,
            target_columns,
            view_reads,
            fields,
            image_fields,
            action,
            merge_action: merge_action
                .filter(|_| scope.statement == ReturningStatement::Merge),
            reads_source: false,
            passthrough_sources: Vec::new(),
            passthrough: Vec::new(),
        })
    }

    /// `expr`, a bound RETURNING item, read over the evaluation row.
    pub(crate) fn read_item(&mut self, expr: Expr) -> Result<Expr> {
        expr.transform_down(|node| match node {
            Expr::Column(column) => match self.read(&column)? {
                Some(read) => Ok(Transformed::new(read, true, TreeNodeRecursion::Jump)),
                None => Ok(Transformed::no(Expr::Column(column))),
            },
            Expr::ScalarFunction(function) if self.is_merge_action(&function) => Ok(
                Transformed::new(self.action_column()?, true, TreeNodeRecursion::Jump),
            ),
            other if other.subquery().is_some() => {
                self.read_subquery_of(other).map(Transformed::yes)
            }
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    /// An INSTEAD rule's action already projects the joined values its
    /// list reads. Keep those projections when the firing list requires
    /// both row images instead of the written row alone.
    pub(crate) fn inherit_action_sources(&mut self, input: &DFSchema, width: usize) {
        for (qualifier, field) in input.iter().skip(width) {
            if field.name().starts_with(RETURNING_PASSTHROUGH_PREFIX) {
                let column = Column::from((qualifier, field));
                self.fields.insert(column.clone(), Arc::clone(field));
                self.passthrough_sources.push(column);
            }
        }
    }

    /// The projections that carry the joined columns an UPDATE's or
    /// DELETE's list reads in its input, after the target's row and junk.
    pub(crate) fn take_passthrough(&mut self) -> Vec<Expr> {
        std::mem::take(&mut self.passthrough)
    }

    /// The row an INSERT's, UPDATE's or DELETE's list evaluates over, for a
    /// statement whose planned input is `input` and whose target is
    /// `target`, with the context that makes it one of both images where it
    /// is.
    pub(crate) fn dml_row(
        &self,
        input: &DFSchema,
        target: &Schema,
    ) -> Result<(DFSchemaRef, Option<ReturningContext>)> {
        let ReturningLayout::Images { old, new, .. } = &self.layout else {
            return Ok((Arc::new(written_row_schema(input, target)?), None));
        };
        let context = self.dual_image_context(old, new, input, target.fields().len())?;
        Ok((Arc::clone(context.eval_schema()), Some(context)))
    }

    /// The row an INSERT's, UPDATE's or DELETE's dual-image list evaluates
    /// over: the before image, the after image, then, when the list reads a
    /// joined column, every input column after the target's `target_width`
    /// columns, which the executor brings in each applied row's aux segment.
    fn dual_image_context(
        &self,
        old: &TableReference,
        new: &TableReference,
        input: &DFSchema,
        target_width: usize,
    ) -> Result<ReturningContext> {
        let mut fields = self.image_columns(old);
        fields.extend(self.image_columns(new));
        if !self.passthrough_sources.is_empty() {
            fields.extend(input.iter().skip(target_width).map(|(qualifier, field)| {
                (
                    qualifier.cloned(),
                    Arc::new(field.as_ref().clone().with_nullable(true)),
                )
            }));
        }
        Ok(ReturningContext::DualImage {
            eval_schema: Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?),
        })
    }

    /// The row a MERGE list evaluates over: the applied image (or the
    /// before and after images), the action, then, when the list reads the
    /// source, a presence flag and the source row.
    pub(crate) fn merge_context(&self) -> Result<ReturningContext> {
        let Some(action) = &self.action else {
            return internal_err!("a MERGE RETURNING list has no action column");
        };
        let (mut fields, dual_image) = match &self.layout {
            ReturningLayout::Applied(qualifier) => (self.image_columns(qualifier), false),
            ReturningLayout::Images { old, new, .. } => {
                let mut fields = self.image_columns(old);
                fields.extend(self.image_columns(new));
                (fields, true)
            }
            ReturningLayout::Written => {
                return internal_err!("a MERGE RETURNING list reads applied images");
            }
        };
        let action_column = fields.len();
        fields.push((None, Arc::clone(&self.fields[action])));
        if self.reads_source {
            let binding = self.scope.binding.schema();
            let mut present = format!("{}_source_present", action.name);
            while binding
                .fields()
                .iter()
                .any(|field| field.name() == &present)
            {
                present.insert(0, '_');
            }
            fields.push((None, Arc::new(Field::new(present, DataType::Int64, true))));
            fields.extend(binding.iter().skip(self.scope.target_width).map(
                |(qualifier, field)| {
                    (
                        qualifier.cloned(),
                        Arc::new(field.as_ref().clone().with_nullable(true)),
                    )
                },
            ));
        }
        Ok(ReturningContext::MergeApplied {
            eval_schema: Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?),
            action_column,
            dual_image,
        })
    }

    fn image_columns(
        &self,
        qualifier: &TableReference,
    ) -> Vec<(Option<TableReference>, FieldRef)> {
        self.image_fields
            .iter()
            .map(|field| (Some(qualifier.clone()), Arc::clone(field)))
            .collect()
    }

    /// What `column`, a column of the list's scope, reads in the evaluation
    /// row; `None` for a column the scope does not have.
    fn read(&mut self, column: &Column) -> Result<Option<Expr>> {
        if let Some(relation) = &column.relation
            && self.rows.names_row(relation)
        {
            let image = self.row_image(relation.table())?;
            return self.image_column(Some(&image), &column.name).map(Some);
        }
        let scope = self.scope;
        let binding = scope.binding.schema();
        // An unqualified column is the target's when no joined relation has
        // a column of that name.
        let reads_target = match &column.relation {
            Some(relation) => relation.resolved_eq(&scope.target),
            None => {
                self.target_columns.contains(&column.name)
                    && !binding
                        .fields()
                        .iter()
                        .skip(scope.target_width)
                        .any(|field| field.name() == &column.name)
            }
        };
        if reads_target {
            return self.target_column(&column.name).map(Some);
        }
        let Ok((qualifier, field)) = binding.qualified_field_from_column(column) else {
            return Ok(None);
        };
        let resolved = Column::from((qualifier, field));
        if binding.index_of_column(&resolved)? < scope.target_width {
            return Ok(None);
        }
        match scope.statement {
            ReturningStatement::Update | ReturningStatement::Delete => {
                let field = Arc::clone(field);
                Ok(Some(self.passthrough_column(resolved, &field)))
            }
            ReturningStatement::Merge => {
                self.reads_source = true;
                Ok(Some(Expr::Column(resolved)))
            }
            ReturningStatement::Insert => Ok(None),
        }
    }

    /// The image the row named `row` is read from.
    fn row_image(&self, row: &str) -> Result<TableReference> {
        let ReturningLayout::Images { old, new, .. } = &self.layout else {
            return internal_err!("RETURNING reads the {row} row over one image");
        };
        Ok(if self.rows.old.as_deref() == Some(row) {
            old.clone()
        } else {
            new.clone()
        })
    }

    /// The target's (or view's) column `name` read in `image`, or in the
    /// written row where that is `None`.
    fn image_column(&self, image: Option<&TableReference>, name: &str) -> Result<Expr> {
        match &self.view_reads {
            Some(reads) => match reads.get(name) {
                Some(read) => rewrite_row_reads(
                    read.clone(),
                    &BaseRowImage {
                        qualifier: image,
                        fields: &self.fields,
                    },
                ),
                None => internal_err!("view column {name} has no read over its base row"),
            },
            None => Ok(Expr::Column(Column::new(image.cloned(), name))),
        }
    }

    /// The target's column `name`, read bare or under the target's name.
    fn target_column(&self, name: &str) -> Result<Expr> {
        match &self.layout {
            ReturningLayout::Written => self.image_column(None, name),
            ReturningLayout::Applied(qualifier) => {
                self.image_column(Some(qualifier), name)
            }
            ReturningLayout::Images {
                default: Some(image),
                ..
            } => self.image_column(Some(image), name),
            ReturningLayout::Images {
                old,
                new,
                default: None,
            } => Ok(Expr::Case(Case::new(
                None,
                vec![(
                    Box::new(self.action_column()?.eq(lit("DELETE"))),
                    Box::new(self.image_column(Some(old), name)?),
                )],
                Some(Box::new(self.image_column(Some(new), name)?)),
            ))),
        }
    }

    /// The passthrough column carrying the joined column `column` in the
    /// input, added the first time the list reads it.
    fn passthrough_column(&mut self, column: Column, field: &FieldRef) -> Expr {
        let ordinal = match self
            .passthrough_sources
            .iter()
            .position(|source| source == &column)
        {
            Some(position) => position,
            None => {
                let ordinal = self.passthrough_sources.len();
                let name = returning_passthrough_name(ordinal);
                self.passthrough
                    .push(Expr::Column(column.clone()).alias(name.clone()));
                self.fields.insert(
                    Column::new_unqualified(name.clone()),
                    Arc::new(field.as_ref().clone().with_name(name).with_nullable(true)),
                );
                self.passthrough_sources.push(column);
                ordinal
            }
        };
        Expr::Column(Column::new_unqualified(returning_passthrough_name(ordinal)))
    }

    fn is_merge_action(&self, function: &ScalarFunction) -> bool {
        self.merge_action.as_ref().is_some_and(|udf| {
            function.args.is_empty()
                && (Arc::ptr_eq(&function.func, udf)
                    || function.func.as_ref() == udf.as_ref())
        })
    }

    fn action_column(&self) -> Result<Expr> {
        match &self.action {
            Some(column) => Ok(Expr::Column(column.clone())),
            None => internal_err!("RETURNING reads the MERGE action outside MERGE"),
        }
    }

    /// `read`, an expression over the evaluation row, as a subquery of the
    /// list reads it: through outer references.
    fn as_outer(&self, read: Expr) -> Result<Expr> {
        read.transform(|node| match node {
            Expr::Column(column) => match self.fields.get(&column) {
                Some(field) => Ok(Transformed::yes(Expr::OuterReferenceColumn(
                    Arc::clone(field),
                    column,
                ))),
                None => internal_err!("RETURNING evaluation row has no column {column}"),
            },
            other => Ok(Transformed::no(other)),
        })
        .data()
    }

    /// `expr`, an expression inside one of the list's subqueries, with each
    /// outer reference to the list's scope read over the evaluation row.
    fn read_outer(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        expr.transform_up(|node| match node {
            Expr::OuterReferenceColumn(field, column) => match self.read(&column)? {
                Some(read) => Ok(Transformed::yes(self.as_outer(read)?)),
                None => Ok(Transformed::no(Expr::OuterReferenceColumn(field, column))),
            },
            Expr::ScalarFunction(function) if self.is_merge_action(&function) => {
                Ok(Transformed::yes(self.as_outer(self.action_column()?)?))
            }
            other => Ok(Transformed::no(other)),
        })
    }

    /// The outer references `exprs` read, themselves or in a subquery a view
    /// column's read holds, once each.
    fn outer_references(&mut self, exprs: Vec<Expr>) -> Result<Vec<Expr>> {
        let mut references = Vec::new();
        for expr in exprs {
            self.read_outer(expr)?.data.apply(|node| {
                let read = match node {
                    Expr::OuterReferenceColumn(..) => std::slice::from_ref(node),
                    node => node.subquery().map_or(&[][..], |subquery| {
                        subquery.outer_ref_columns.as_slice()
                    }),
                };
                for reference in read {
                    if !references.contains(reference) {
                        references.push(reference.clone());
                    }
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(references)
    }

    fn read_subquery(&mut self, subquery: Subquery) -> Result<Subquery> {
        let Subquery {
            subquery: plan,
            outer_ref_columns,
            spans,
        } = subquery;
        let plan = Arc::unwrap_or_clone(plan)
            .transform_up_with_subqueries(|node| {
                // A nested subquery's outer references name what it reads
                // from the levels above it.
                let node = match node {
                    LogicalPlan::Subquery(Subquery {
                        subquery,
                        outer_ref_columns,
                        spans,
                    }) => {
                        return Ok(Transformed::yes(LogicalPlan::Subquery(Subquery {
                            subquery,
                            outer_ref_columns: self
                                .outer_references(outer_ref_columns)?,
                            spans,
                        })));
                    }
                    other => other,
                };
                let projection = matches!(node, LogicalPlan::Projection(_));
                let node = node.map_expressions(|expr| {
                    let name = expr.schema_name().to_string();
                    let read = self.read_outer(expr)?;
                    if read.transformed && projection {
                        read.map_data(|expr| expr.alias_if_changed(name))
                    } else {
                        Ok(read)
                    }
                })?;
                if node.transformed {
                    node.map_data(LogicalPlan::recompute_schema)
                } else {
                    Ok(node)
                }
            })?
            .data;
        Ok(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns: self.outer_references(outer_ref_columns)?,
            spans,
        })
    }

    /// `expr`, a node holding a subquery, with the subquery's outer
    /// references to the list's scope read over the evaluation row.
    fn read_subquery_of(&mut self, expr: Expr) -> Result<Expr> {
        Ok(match expr {
            Expr::ScalarSubquery(subquery) => {
                Expr::ScalarSubquery(self.read_subquery(subquery)?)
            }
            Expr::Exists(Exists { subquery, negated }) => Expr::Exists(Exists {
                subquery: self.read_subquery(subquery)?,
                negated,
            }),
            Expr::InSubquery(InSubquery {
                expr,
                subquery,
                negated,
            }) => Expr::InSubquery(InSubquery {
                expr,
                subquery: self.read_subquery(subquery)?,
                negated,
            }),
            Expr::AnyExpr(AnyExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery),
            }) => Expr::AnyExpr(AnyExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(self.read_subquery(subquery)?),
            }),
            Expr::AllExpr(AllExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(subquery),
            }) => Expr::AllExpr(AllExpr {
                expr,
                op,
                source: QuantifiedSource::Subquery(self.read_subquery(subquery)?),
            }),
            other => other,
        })
    }
}

/// An explicitly projected system attribute is a user column of the
/// resulting row (including SELECT * FROM a writable CTE or view).
fn projected_row_field(mut field: FieldRef) -> FieldRef {
    if is_system_column(&field) {
        Arc::make_mut(&mut field)
            .metadata_mut()
            .remove(SYSTEM_COLUMN_METADATA_KEY);
    }
    field
}

/// An explicit SELECT item, like an explicit RETURNING item, is a public
/// attribute of its result row. A binding-only projection may carry extra
/// relations after that row; their system columns stay hidden.
pub(crate) fn expose_projected_row(
    schema: &mut DFSchemaRef,
    width: usize,
) -> Result<()> {
    if !schema.fields()[..width]
        .iter()
        .any(|field| is_system_column(field))
    {
        return Ok(());
    }
    let fields = schema
        .iter()
        .enumerate()
        .map(|(index, (qualifier, field))| {
            let field = if index < width {
                projected_row_field(Arc::clone(field))
            } else {
                Arc::clone(field)
            };
            (qualifier.cloned(), field)
        })
        .collect();
    *schema = Arc::new(
        DFSchema::new_with_metadata(fields, schema.metadata().clone())?
            .with_functional_dependencies(schema.functional_dependencies().clone())?,
    );
    Ok(())
}

/// A RETURNING list's result: each expression named for its result column,
/// a label an earlier column already has given the field name `label:N`
/// (which a result label reads back as `label`), since PostgreSQL labels
/// RETURNING columns as written, repeats included, while a plan schema names
/// each column once. Returns the expressions and the output schema over
/// `eval_schema`, the row the list is evaluated over, carrying `metadata`.
pub(crate) fn returning_output(
    exprs: Vec<Expr>,
    labels: &[String],
    eval_schema: &DFSchema,
    metadata: HashMap<String, String>,
) -> Result<(Vec<Expr>, DFSchemaRef)> {
    if exprs.len() != labels.len() {
        return internal_err!(
            "RETURNING has {} expressions for {} labels",
            exprs.len(),
            labels.len()
        );
    }
    let mut seen: HashMap<&str, usize> = HashMap::new();
    let mut named = Vec::with_capacity(exprs.len());
    let mut fields = Vec::with_capacity(exprs.len());
    for (expr, label) in exprs.into_iter().zip(labels) {
        let repeats = seen.entry(label.as_str()).or_insert(0);
        let name = match *repeats {
            0 => label.clone(),
            repeat => format!("{label}:{repeat}"),
        };
        *repeats += 1;
        let expr = match expr.unalias() {
            Expr::Column(column) if column.relation.is_none() && column.name == name => {
                Expr::Column(column)
            }
            other => other.alias(name),
        };
        let (_, field) = expr.to_field(eval_schema)?;
        fields.push((None, projected_row_field(field)));
        named.push(expr);
    }
    Ok((
        named,
        Arc::new(DFSchema::new_with_metadata(fields, metadata)?),
    ))
}
