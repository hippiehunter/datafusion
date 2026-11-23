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

//! Planning Oracle's multitable INSERT (`INSERT ALL` / `INSERT FIRST`).
//!
//! The statement's query is planned once, as the
//! [`MultiTableInsertSource`] every INTO clause reads. Its rows carry, beside
//! the query's columns, one column per WHEN condition and one per sequence
//! the INTO clauses draw, so each condition and each draw is computed once
//! per source row: a row reaches exactly the clauses its routing picks
//! (astrm FACTS F-27 MT-c, astrm/ora/LANE_K/09 M11), and every clause taking
//! a row reads the one value each sequence drew for it, a sequence drawing
//! for every source row whatever clause takes it (FACTS F-27 MT-b,
//! astrm/ora/LANE_K/09 M1-M3, 10 I1 and I3).
//!
//! Each INTO clause is then an ordinary INSERT of its VALUES, bound over the
//! source's columns by their names (the query's own relation names are out
//! of scope there: 09 M12), into its own target, which keeps the target's
//! column mapping, defaults, coercion, triggers and constraints. Two equal
//! clauses are two writes (FACTS F-27 MT-a).

use std::sync::Arc;

use arrow::datatypes::Field;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{Column, DFSchema, DataFusionError, Result};
use datafusion_expr::logical_plan::multitable_insert::{
    MultiTableInsertMode, MultiTableInsertNode, MultiTableInsertSource,
};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::utils::{disjunction, is_system_column};
use datafusion_expr::{EmptyRelation, Expr, Filter, LogicalPlan, Projection};
use sqlparser::ast::{
    Expr as SQLExpr, Ident, OracleMultiTableInsert, OracleMultiTableInsertMode,
    OracleMultiTableInsertTarget,
};

use crate::dml_front::InsertSource;
use crate::planner::{PlannerContext, SqlToRel};
use crate::rule_action::DmlRulePlanning;
use crate::values::is_default_identifier;

/// The name the value a sequence draws for a source row takes as a column of
/// the source, followed by its position among the statement's draws.
const SEQUENCE_DRAW_PREFIX: &str = "__multitable_sequence_draw_";

/// The name a WHEN condition's value for a source row takes as a column of
/// the source, followed by the condition's position.
const CONDITION_PREFIX: &str = "__multitable_when_";

fn refused(message: &str) -> DataFusionError {
    sqlstate_datafusion_err("42601", message.to_string())
}

fn sequence_not_allowed() -> DataFusionError {
    sqlstate_datafusion_err("42000", "ORA-02287: sequence number not allowed here")
}

/// The statement shape Oracle requires before anything is planned.
fn validate(insert: &OracleMultiTableInsert) -> Result<()> {
    if insert.branches.is_empty() {
        return Err(refused(
            "ORA-00905: a multitable INSERT requires at least one INTO clause",
        ));
    }
    let conditional = insert.branches.iter().any(|branch| branch.condition.is_some());
    let unconditional = insert.branches.iter().any(|branch| branch.condition.is_none());
    if conditional && unconditional {
        return Err(refused(
            "ORA-00905: a multitable INSERT is either fully conditional or fully unconditional",
        ));
    }
    if !insert.else_targets.is_empty() && !conditional {
        return Err(refused(
            "ORA-00905: ELSE requires a conditional multitable INSERT",
        ));
    }
    if matches!(insert.mode, OracleMultiTableInsertMode::First) && !conditional {
        return Err(refused(
            "ORA-00905: INSERT FIRST requires at least one WHEN clause",
        ));
    }
    Ok(())
}

fn source_column(prefix: &str, position: usize) -> Expr {
    Expr::Column(Column::new_unqualified(format!("{prefix}{position}")))
}

/// One INTO clause, its values bound over the source rows.
struct PlannedTarget<'a> {
    target: &'a OracleMultiTableInsertTarget,
    /// The target columns the clause writes, in order.
    columns: Vec<Ident>,
    /// The value of each of `columns`, over the source's columns.
    values: Vec<Expr>,
    /// Whether the clause writes a `GENERATED ALWAYS` identity its sequence
    /// drew for the source row.
    draws_identity_always: bool,
    /// The routing condition over the source's condition columns; `None`
    /// takes every source row.
    route: Option<Expr>,
}

impl SqlToRel<'_> {
    /// The plan of the multitable INSERT `insert`. See the module
    /// documentation.
    pub(crate) fn multitable_insert_to_plan(
        &self,
        insert: &OracleMultiTableInsert,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        validate(insert)?;
        let query = self.query_to_plan_ref(insert.source.as_ref(), planner_context)?;
        if self.plan_draws_a_sequence(&query)? {
            return Err(sequence_not_allowed());
        }
        // The clauses name the query's columns by their names alone.
        let rows = LogicalPlan::Projection(Projection::try_new(
            query
                .schema()
                .columns()
                .into_iter()
                .map(|column| {
                    let name = column.name.clone();
                    Expr::Column(column).alias(name)
                })
                .collect(),
            Arc::new(query),
        )?);
        let row_schema = Arc::clone(rows.schema());

        let mut draws: Vec<(String, Expr)> = Vec::new();
        let mut conditions = Vec::new();
        let mut targets = Vec::new();
        // The condition columns of the branches before the current one.
        let mut earlier: Vec<Expr> = Vec::new();
        let first_wins = matches!(insert.mode, OracleMultiTableInsertMode::First);
        for branch in &insert.branches {
            let condition = match &branch.condition {
                Some(condition) => {
                    let bound = self.plan_condition_expr(
                        self.bind_over_source_rows(condition, &row_schema, planner_context)?,
                        "WHEN",
                        &row_schema,
                    )?;
                    if self.expr_draws_a_sequence(&bound)? {
                        return Err(sequence_not_allowed());
                    }
                    conditions.push(bound);
                    Some(source_column(CONDITION_PREFIX, conditions.len() - 1))
                }
                None => None,
            };
            let route = match (&condition, disjunction(earlier.iter().cloned())) {
                (Some(condition), Some(earlier)) if first_wins => Some(
                    condition
                        .clone()
                        .and(Expr::IsNotTrue(Box::new(earlier))),
                ),
                (condition, _) => condition.clone(),
            };
            for target in &branch.targets {
                targets.push(self.plan_multitable_target(
                    target,
                    route.clone(),
                    &row_schema,
                    &mut draws,
                    planner_context,
                )?);
            }
            if let Some(condition) = condition {
                earlier.push(condition);
            }
        }
        let otherwise = disjunction(earlier).map(|any| Expr::IsNotTrue(Box::new(any)));
        for target in &insert.else_targets {
            targets.push(self.plan_multitable_target(
                target,
                otherwise.clone(),
                &row_schema,
                &mut draws,
                planner_context,
            )?);
        }

        // The source rows, with each condition and each draw computed once
        // per row.
        let mut source_columns = row_schema
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect::<Vec<_>>();
        source_columns.extend(draws.into_iter().enumerate().map(|(position, (_, draw))| {
            draw.alias(format!("{SEQUENCE_DRAW_PREFIX}{position}"))
        }));
        source_columns.extend(
            conditions
                .into_iter()
                .enumerate()
                .map(|(position, condition)| {
                    condition.alias(format!("{CONDITION_PREFIX}{position}"))
                }),
        );
        let source = MultiTableInsertSource::new(LogicalPlan::Projection(
            Projection::try_new(source_columns, Arc::new(rows))?,
        ))
        .into_plan();

        let mut writes = Vec::with_capacity(targets.len());
        for planned in targets {
            let routed = match planned.route {
                Some(route) => {
                    LogicalPlan::Filter(Filter::try_new(route, Arc::new(source.clone()))?)
                }
                None => source.clone(),
            };
            let target_rows = LogicalPlan::Projection(Projection::try_new(
                planned
                    .values
                    .into_iter()
                    .enumerate()
                    .map(|(position, value)| value.alias(format!("column{}", position + 1)))
                    .collect(),
                Arc::new(routed),
            )?);
            let mut write = self.insert_to_plan_ref(
                &planned.target.table,
                &planned.columns,
                None,
                InsertSource::Rows(&target_rows),
                false,
                false,
                None,
                None,
                None,
                None,
                &[],
                None,
                DmlRulePlanning::default(),
                planner_context,
            )?;
            // The identity value is the one its sequence drew for the
            // source row, which the clause writes as the system's own.
            if planned.draws_identity_always
                && let LogicalPlan::Dml(dml) = &mut write
            {
                dml.overriding_system_value = true;
            }
            writes.push(write);
        }
        let mode = match insert.mode {
            OracleMultiTableInsertMode::All => MultiTableInsertMode::All,
            OracleMultiTableInsertMode::First => MultiTableInsertMode::First,
        };
        Ok(MultiTableInsertNode::try_new(mode, writes)?.into_plan())
    }

    /// One INTO clause: the target columns it writes and their values over
    /// the source rows `row_schema` describes, every sequence draw among them
    /// read from `draws`, the statement's draws by sequence.
    fn plan_multitable_target<'a>(
        &self,
        target: &'a OracleMultiTableInsertTarget,
        route: Option<Expr>,
        row_schema: &DFSchema,
        draws: &mut Vec<(String, Expr)>,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedTarget<'a>> {
        let table = self.object_name_to_table_reference(target.table.clone())?;
        let table_schema = self.context_provider.get_table_source(table)?.schema();
        let generated = self.context_provider.dml_generated_columns(&target.table)?;
        let positional = table_schema
            .fields()
            .iter()
            .filter(|field| !is_system_column(field))
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        // Without a column list the clause writes every column in order, and
        // without VALUES it writes the source row's columns in order.
        let written = if target.columns.is_empty() {
            positional
                .iter()
                .map(|name| Ident::with_quote('"', name.as_str()))
                .collect::<Vec<_>>()
        } else {
            target.columns.clone()
        };
        let slots = if target.values.is_empty() {
            row_schema.fields().len()
        } else {
            target.values.len()
        };
        if slots != written.len() {
            return Err(self.context_provider.insert_width_error(slots, written.len()));
        }
        if let Some(generated) = &generated {
            crate::dml_front::check_insert_rows(
                self.context_provider,
                generated,
                &target.columns,
                (!target.values.is_empty()).then(|| std::slice::from_ref(&target.values)),
                None,
            )?;
        }

        let mut columns = Vec::with_capacity(written.len());
        let mut values = Vec::with_capacity(written.len());
        for (position, column) in written.iter().enumerate() {
            let name = self.ident_normalizer.normalize(column.clone());
            let value = match target.values.get(position) {
                None => Some(Expr::Column(Column::from(row_schema.qualified_field(position)))),
                // DEFAULT draws a sequence-backed column's sequence for the
                // source row; any other column takes its default from the
                // write, as a column the clause leaves out does.
                Some(SQLExpr::Identifier(ident)) if is_default_identifier(ident) => generated
                    .as_ref()
                    .and_then(|generated| generated.explicit_default(&name)),
                Some(value) => {
                    let field = table_schema.field_with_name(&name).ok();
                    Some(self.bind_multitable_value(value, field, row_schema, planner_context)?)
                }
            };
            if let Some(value) = value {
                columns.push(column.clone());
                values.push(value);
            }
        }
        // A sequence-backed column the clause leaves out draws its sequence
        // once per source row, the value every clause writing it reads.
        let mut draws_identity_always = false;
        if let Some(generated) = &generated {
            for (name, draw) in &generated.explicit_default_overrides {
                let written = columns
                    .iter()
                    .any(|column| self.ident_normalizer.normalize(column.clone()) == *name);
                if written || !positional.contains(name) {
                    continue;
                }
                draws_identity_always |= generated.identity_always.contains(name);
                columns.push(Ident::with_quote('"', name.as_str()));
                values.push(draw.expression().clone());
            }
        }
        let values = values
            .into_iter()
            .map(|value| self.read_row_draws(value, draws))
            .collect::<Result<Vec<_>>>()?;
        Ok(PlannedTarget {
            target,
            columns,
            values,
            draws_identity_always,
            route,
        })
    }

    /// `value`, written in an INTO clause's VALUES for the column `field`,
    /// bound over the source rows.
    fn bind_multitable_value(
        &self,
        value: &SQLExpr,
        field: Option<&Field>,
        row_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let adapted =
            field.and_then(|field| self.context_provider.adapt_insert_value(value, field));
        self.bind_over_source_rows(adapted.as_ref().unwrap_or(value), row_schema, planner_context)
    }

    /// `expr`, written in a WHEN condition or a VALUES list, bound over the
    /// source rows. Neither is a query block: ROWNUM numbers no rows there
    /// (astrm/ora/LANE_K/09 M13).
    fn bind_over_source_rows(
        &self,
        expr: &SQLExpr,
        row_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let rows = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(row_schema.clone()),
        });
        if RowCounter::of(&self.number_dml_rows(rows, &[expr])?).is_some() {
            return Err(sqlstate_datafusion_err(
                "42000",
                "ORA-00976: Specified pseudocolumn or operator not allowed here.",
            ));
        }
        self.sql_to_expr(expr.clone(), row_schema, planner_context)
    }

    /// `value` reading, for each sequence it draws, the source's column that
    /// sequence's draw takes, added to `draws` when the statement draws it
    /// first here.
    fn read_row_draws(&self, value: Expr, draws: &mut Vec<(String, Expr)>) -> Result<Expr> {
        value
            .transform_up(|expr| {
                let Some(sequence) = self.context_provider.row_sequence_draw(&expr) else {
                    return Ok(Transformed::no(expr));
                };
                let position = match draws.iter().position(|(drawn, _)| *drawn == sequence) {
                    Some(position) => position,
                    None => {
                        draws.push((sequence, expr));
                        draws.len() - 1
                    }
                };
                Ok(Transformed::yes(source_column(SEQUENCE_DRAW_PREFIX, position)))
            })
            .map(|transformed| transformed.data)
    }

    fn expr_draws_a_sequence(&self, expr: &Expr) -> Result<bool> {
        expr.exists(|expr| Ok(self.context_provider.row_sequence_draw(expr).is_some()))
    }

    /// Whether `plan`, its subqueries included, draws a sequence.
    fn plan_draws_a_sequence(&self, plan: &LogicalPlan) -> Result<bool> {
        let mut found = false;
        plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                if self.expr_draws_a_sequence(expr)? {
                    found = true;
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })?;
        Ok(found)
    }
}
