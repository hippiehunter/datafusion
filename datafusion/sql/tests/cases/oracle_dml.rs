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

//! Oracle DML planning: a multitable INSERT reads its source once, every
//! condition and sequence draw computed once per source row; a MERGE draws
//! its sequences once per source row and reads ROWNUM as 0 in its WHEN
//! clauses; an UPDATE carries the ROWNUM each target row took for its
//! recheck; IGNORE_ROW_ON_DUPKEY_INDEX names one unique index of an INSERT's
//! target and is refused on other writes.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Result, ScalarValue, TableReference,
    internal_err,
};
use datafusion_expr::dml::InsertOp;
use datafusion_expr::logical_plan::multitable_insert::{
    MultiTableInsertNode, MultiTableInsertSource,
};
use datafusion_expr::{
    AggregateUDF, CarriedJunkColumns, Expr, LogicalPlan, ScalarUDF, TableSource,
    Volatility, WindowUDF, WriteOp, create_udf,
};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ContextProvider, ParserOptions, SqlToRel};
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};

use crate::{MockContextProvider, MockSessionState};

/// A provider whose dialect is Oracle's: the hint has its meaning, a
/// sequence draws once per row, and ROWNUM is a pseudocolumn.
struct OracleDml(MockContextProvider);

impl ContextProvider for OracleDml {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        self.0.get_table_source(name)
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.0.get_function_meta(name)
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.0.get_aggregate_meta(name)
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.0.get_window_meta(name)
    }

    fn get_variable_type(&self, variable_names: &[String]) -> Option<DataType> {
        self.0.get_variable_type(variable_names)
    }

    fn options(&self) -> &ConfigOptions {
        self.0.options()
    }

    fn udf_names(&self) -> Vec<String> {
        self.0.udf_names()
    }

    fn udaf_names(&self) -> Vec<String> {
        self.0.udaf_names()
    }

    fn udwf_names(&self) -> Vec<String> {
        self.0.udwf_names()
    }

    fn dupkey_hint_identifier(&self, text: &str, quoted: bool) -> Option<String> {
        Some(if quoted {
            text.to_string()
        } else {
            text.to_ascii_lowercase()
        })
    }

    fn row_sequence_draw(&self, expr: &Expr) -> Option<String> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        if call.func.name() != "nextval" {
            return None;
        }
        match call.args.first() {
            Some(Expr::Literal(ScalarValue::Utf8(Some(sequence)), _)) => {
                Some(sequence.clone())
            }
            _ => None,
        }
    }

    fn query_block_row_number_field(&self) -> Option<FieldRef> {
        Some(Arc::new(Field::new("rownum", DataType::Int64, false)))
    }
}

fn mock() -> MockContextProvider {
    let nextval = create_udf(
        "nextval",
        vec![DataType::Utf8],
        DataType::Int64,
        Volatility::Volatile,
        Arc::new(|_| internal_err!("a planning test draws no sequence")),
    );
    MockContextProvider {
        state: MockSessionState::default().with_scalar_function(Arc::new(nextval)),
    }
}

fn plan_with<S: ContextProvider>(sql: &str, dialect: &dyn Dialect, context: &S) -> Result<LogicalPlan> {
    let planner = SqlToRel::new_with_options(context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

fn oracle(sql: &str) -> Result<LogicalPlan> {
    plan_with(sql, &OracleDialect {}, &OracleDml(mock()))
}

fn planned(sql: &str) -> LogicalPlan {
    oracle(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(sql: &str) -> String {
    oracle(sql).expect_err(sql).to_string()
}

/// How many expressions anywhere in `plan` satisfy `holds`.
fn count_exprs(plan: &LogicalPlan, holds: impl Fn(&Expr) -> bool) -> usize {
    let mut found = 0;
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if holds(expr) {
                    found += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })
    .expect("walk the plan");
    found
}

fn is_draw(expr: &Expr) -> bool {
    matches!(expr, Expr::ScalarFunction(call) if call.func.name() == "nextval")
}

fn multitable(plan: &LogicalPlan) -> &MultiTableInsertNode {
    let LogicalPlan::Extension(extension) = plan else {
        panic!("not a multitable INSERT: {plan}");
    };
    extension
        .node
        .as_any()
        .downcast_ref::<MultiTableInsertNode>()
        .expect("a multitable INSERT")
}

/// The sources the writes of `node` read, one per write.
fn sources(node: &MultiTableInsertNode) -> Vec<LogicalPlan> {
    let mut found = Vec::new();
    for target in node.targets() {
        target
            .apply(|plan| {
                if let Some(source) = MultiTableInsertSource::of(plan) {
                    found.push(source.input().clone());
                    return Ok(TreeNodeRecursion::Jump);
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walk a write");
    }
    found
}

#[test]
fn equal_into_clauses_are_two_writes_of_one_source() {
    let plan = planned(
        "INSERT ALL INTO j1 (j1_id) VALUES (id) INTO j1 (j1_id) VALUES (id) \
         SELECT id FROM person",
    );
    let node = multitable(&plan);
    assert_eq!(node.targets().len(), 2);
    let sources = sources(node);
    assert_eq!(sources.len(), 2);
    assert_eq!(sources[0], sources[1]);
}

#[test]
fn a_sequence_draws_once_per_source_row_for_every_into() {
    let plan = planned(
        "INSERT ALL INTO j1 (j1_id) VALUES (nextval('s')) \
         INTO j2 (j2_id) VALUES (nextval('s') + 1) SELECT id FROM person",
    );
    let node = multitable(&plan);
    // One draw, in the source; the writes read its column.
    for source in sources(node) {
        assert_eq!(count_exprs(&source, is_draw), 1, "{source}");
    }
    for target in node.targets() {
        let LogicalPlan::Dml(dml) = target else {
            panic!("a write");
        };
        let LogicalPlan::Projection(values) = dml.input.as_ref() else {
            panic!("the write's values: {}", dml.input);
        };
        assert_eq!(values.expr.iter().filter(|expr| is_draw(expr)).count(), 0);
    }
}

#[test]
fn a_when_condition_is_computed_once_per_source_row() {
    let plan = planned(
        "INSERT FIRST WHEN id > 1 THEN INTO j1 (j1_id) VALUES (id) \
         WHEN id > 0 THEN INTO j2 (j2_id) VALUES (id) \
         ELSE INTO j2 (j2_id) VALUES (0) SELECT id FROM person",
    );
    let node = multitable(&plan);
    let sources = sources(node);
    assert_eq!(sources.len(), 3);
    let greater = |expr: &Expr| matches!(expr, Expr::BinaryExpr(binary)
        if binary.op == datafusion_expr::Operator::Gt);
    // Each WHEN is one column of the source, never a filter of its own.
    assert_eq!(count_exprs(&sources[0], greater), 2);
    let all = count_exprs(&plan, greater);
    assert_eq!(all, 2 * 3, "each of the three writes holds the one source");
}

#[test]
fn sequences_outside_values_and_rownum_are_refused() {
    assert!(
        refused(
            "INSERT ALL WHEN nextval('s') > 0 THEN INTO j1 (j1_id) VALUES (id) \
             SELECT id FROM person"
        )
        .contains("ORA-02287")
    );
    assert!(
        refused("INSERT ALL INTO j1 (j1_id) VALUES (id) SELECT nextval('s') AS id FROM person")
            .contains("ORA-02287")
    );
    assert!(
        refused("INSERT ALL INTO j1 (j1_id) VALUES (ROWNUM) SELECT id FROM person")
            .contains("ORA-00976")
    );
}

#[test]
fn into_without_values_writes_the_source_columns() {
    let plan = planned("INSERT ALL INTO j1 SELECT id, first_name FROM person");
    assert_eq!(multitable(&plan).targets().len(), 1);
}

#[test]
fn a_merge_draws_each_sequence_once_per_source_row() {
    let plan = planned(
        "MERGE INTO j1 t USING j2 s ON (t.j1_id = s.j2_id) \
         WHEN MATCHED THEN UPDATE SET j1_string = CAST(nextval('s') AS VARCHAR) \
         WHEN NOT MATCHED THEN INSERT (j1_id, j1_string) VALUES (nextval('s'), s.j2_string)",
    );
    let LogicalPlan::Merge(merge) = &plan else {
        panic!("a MERGE: {plan}");
    };
    let (_, source) = merge.sides().expect("the target joined with the source");
    assert_eq!(count_exprs(source, is_draw), 1, "{source}");
    for clause in &merge.clauses {
        let mut draws = 0;
        for expr in clause_exprs(clause) {
            draws += usize::from(expr.exists(|expr| Ok(is_draw(expr))).expect("walk"));
        }
        assert_eq!(draws, 0);
    }
}

fn clause_exprs(clause: &datafusion_expr::MergeClause) -> Vec<Expr> {
    let mut exprs: Vec<Expr> = clause.predicate.iter().cloned().collect();
    match &clause.action {
        datafusion_expr::MergeAction::Insert(insert) => {
            if let datafusion_expr::MergeInsertKind::Values(rows) = &insert.kind {
                exprs.extend(rows.iter().flatten().cloned());
            }
        }
        datafusion_expr::MergeAction::Update(update) => {
            exprs.extend(update.assignments.iter().map(|assignment| assignment.value.clone()));
        }
        datafusion_expr::MergeAction::Delete | datafusion_expr::MergeAction::DoNothing => {}
    }
    exprs
}

#[test]
fn rownum_in_a_merge_when_clause_is_zero() {
    let plan = planned(
        "MERGE INTO j1 t USING j2 s ON (t.j1_id = s.j2_id) \
         WHEN MATCHED THEN UPDATE SET j1_id = ROWNUM + 100",
    );
    let LogicalPlan::Merge(merge) = &plan else {
        panic!("a MERGE: {plan}");
    };
    let reads_counter = merge.clauses.iter().flat_map(clause_exprs).any(|expr| {
        expr.exists(|expr| Ok(matches!(expr, Expr::Column(column) if column.name == "rownum")))
            .expect("walk")
    });
    assert!(!reads_counter);
}

/// An UPDATE whose SET list reads ROWNUM carries the number each target row
/// took, as the column of one more carried relation: a recheck of one row
/// reads the number the statement gave it.
#[test]
fn an_update_reading_rownum_carries_the_number_each_row_took() {
    let plan = planned("UPDATE j1 SET j1_id = ROWNUM + 100 WHERE j1_string = 'a'");
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("an UPDATE: {plan}");
    };
    assert_eq!(
        dml.carried,
        vec![CarriedJunkColumns {
            relation: TableReference::bare("__carried_row_number"),
            columns: vec!["__carried_0_rownum".to_string()],
            presence: "__carried_0_present".to_string(),
        }]
    );
}

#[test]
fn the_dupkey_hint_names_a_unique_index_of_the_insert_target() {
    // The mock relation has no unique index: the hint names none.
    assert!(
        refused("INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(j1, j1_pk) */ INTO j1 (j1_id) VALUES (1)")
            .contains("ORA-38913")
    );
    assert!(
        refused("INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(j1) */ INTO j1 (j1_id) VALUES (1)")
            .contains("ORA-38912")
    );
    // A hint naming another relation is no hint.
    let plan = planned(
        "INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(j2, j1_pk) */ INTO j1 (j1_id) VALUES (1)",
    );
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("an INSERT: {plan}");
    };
    assert!(matches!(dml.op, WriteOp::Insert(InsertOp::Append)));
    // Naming the target of another statement is a usage error, as the hint's
    // other refusals are.
    let sql = "UPDATE /*+ IGNORE_ROW_ON_DUPKEY_INDEX(j1, j1_pk) */ j1 SET j1_id = 1";
    let error = oracle(sql).expect_err(sql);
    let DataFusionError::External(external) = error.find_root() else {
        panic!("{sql}: not a SQLSTATE refusal: {error}");
    };
    let refusal = external
        .downcast_ref::<DataFusionSqlStateError>()
        .expect("a SQLSTATE refusal");
    assert_eq!(refusal.sqlstate, "42601", "{sql}");
    assert!(refusal.message.contains("ORA-38917"), "{sql}: {}", refusal.message);
}

#[test]
fn the_dupkey_hint_is_a_comment_in_postgresql() {
    let plan = plan_with(
        "INSERT /*+ IGNORE_ROW_ON_DUPKEY_INDEX(j1, j1_pk) */ INTO j1 (j1_id) VALUES (1)",
        &PostgreSqlDialect {},
        &mock(),
    )
    .expect("plans");
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("an INSERT: {plan}");
    };
    assert!(matches!(dml.op, WriteOp::Insert(InsertOp::Append)));
}
