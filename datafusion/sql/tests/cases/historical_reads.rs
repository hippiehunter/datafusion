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

//! `AS OF SYSTEM TIME` and `WITH (hint)` belong to the FROM item that wrote
//! them, wherever that item stands: each scan carries its own.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Result, TableReference,
};
use datafusion_expr::logical_plan::{TableScanStaleness, TableScanVersion};
use datafusion_expr::{AggregateUDF, LogicalPlan, ScalarUDF, TableSource, WindowUDF};
use datafusion_sql::parser::{DFParser, Statement as DFStatement};
use datafusion_sql::planner::{ContextProvider, ParserOptions, PlannerContext, SqlToRel};
use sqlparser::ast::Expr as SQLExpr;
use sqlparser::dialect::PostgreSqlDialect;

use crate::{MockContextProvider, MockSessionState};

/// A provider whose tables keep the rows they had, `person` excepted, and
/// that reads every table hint as a lag of a second.
struct KeepingProvider(MockContextProvider);

impl ContextProvider for KeepingProvider {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        self.0.get_table_source(name)
    }

    fn check_historical_read(
        &self,
        name: &TableReference,
        source: &dyn TableSource,
    ) -> Result<()> {
        if name.table() == "person" {
            return self.0.check_historical_read(name, source);
        }
        Ok(())
    }

    fn plan_table_staleness(
        &self,
        _name: &TableReference,
        _source: &dyn TableSource,
        _hints: &[SQLExpr],
    ) -> Result<Option<TableScanStaleness>> {
        Ok(Some(TableScanStaleness::AllowStale {
            max_staleness: Duration::from_secs(1),
        }))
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

    fn create_cte_work_table(
        &self,
        name: &str,
        schema: SchemaRef,
    ) -> Result<Arc<dyn TableSource>> {
        self.0.create_cte_work_table(name, schema)
    }
}

fn plan(sql: &str) -> Result<LogicalPlan> {
    let provider = KeepingProvider(MockContextProvider {
        state: MockSessionState::default(),
    });
    let planner = SqlToRel::new_with_options(&provider, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    let DFStatement::Statement(statement) =
        statements.pop_front().expect("one statement")
    else {
        panic!("{sql} is no SQL statement");
    };
    planner.sql_statement_to_plan_with_context_ref(&statement, &mut PlannerContext::new())
}

/// The position each scan of `sql` names, in plan order.
fn positions(sql: &str) -> Vec<Option<String>> {
    let plan = plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            found.push(scan.version.as_ref().map(ToString::to_string));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn refusal(sql: &str) -> DataFusionSqlStateError {
    let error = plan(sql).expect_err(sql);
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .cloned()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}")),
        _ => panic!("{sql}: no SQLSTATE in {error}"),
    }
}

#[test]
fn a_position_stays_with_the_item_that_names_it() {
    let at = |position: i32| Some(format!("Int32({position})"));
    for (sql, expected) in [
        ("SELECT * FROM j1 AS OF SYSTEM TIME 7", vec![at(7)]),
        ("SELECT * FROM j1 FOR SYSTEM_TIME AS OF 7", vec![at(7)]),
        ("TABLE j1 AS OF SYSTEM TIME 7", vec![at(7)]),
        (
            "SELECT * FROM (SELECT * FROM j1 AS OF SYSTEM TIME 7) x",
            vec![at(7)],
        ),
        (
            "WITH x AS (SELECT * FROM j1 AS OF SYSTEM TIME 7) SELECT * FROM x",
            vec![at(7)],
        ),
        (
            "SELECT * FROM j1 WHERE j1_id IN (SELECT j1_id FROM j1 AS OF SYSTEM TIME 7)",
            vec![at(7), None],
        ),
        (
            "SELECT 1 FROM j2 WHERE EXISTS (SELECT 1 FROM j1 AS OF SYSTEM TIME 7)",
            vec![at(7), None],
        ),
        (
            "SELECT 1 FROM j1 AS OF SYSTEM TIME 7 AS a \
             JOIN j1 AS OF SYSTEM TIME 8 AS b ON a.j1_id = b.j1_id",
            vec![at(7), at(8)],
        ),
        (
            "SELECT 1 FROM j1 AS OF SYSTEM TIME 7 AS a JOIN j1 AS b ON a.j1_id = b.j1_id",
            vec![at(7), None],
        ),
        (
            "SELECT j1_id FROM j1 AS OF SYSTEM TIME 7 UNION ALL SELECT j1_id FROM j1",
            vec![at(7), None],
        ),
        (
            "INSERT INTO j2 SELECT * FROM j1 AS OF SYSTEM TIME 7",
            vec![at(7)],
        ),
    ] {
        assert_eq!(positions(sql), expected, "{sql}");
    }
}

/// The rows a statement writes are the current ones, whatever state of the
/// same relation it reads beside them.
#[test]
fn the_rows_a_statement_writes_are_the_current_ones() {
    let at = |position: i32| Some(format!("Int32({position})"));
    for sql in [
        "DELETE FROM j1 WHERE j1_id IN (SELECT j1_id FROM j1 AS OF SYSTEM TIME 7)",
        "UPDATE j1 SET j1_string = 'x' \
         WHERE j1_id IN (SELECT j1_id FROM j1 AS OF SYSTEM TIME 7)",
    ] {
        let plan = plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let mut scans = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                let position = scan.version.as_ref().map(ToString::to_string);
                scans.push((scan.result_relation, position));
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        scans.sort();
        assert_eq!(scans, [(false, at(7)), (true, None)], "{sql}");
    }
}

#[test]
fn a_position_reads_a_parameter_and_no_row() {
    let plan = plan("SELECT * FROM j1 AS OF SYSTEM TIME $1").expect("a parameter");
    let LogicalPlan::Projection(projection) = &plan else {
        panic!("{plan}");
    };
    let LogicalPlan::TableScan(scan) = projection.input.as_ref() else {
        panic!("{plan}");
    };
    assert!(matches!(&scan.version, Some(TableScanVersion::AsOf(_))));
    assert_eq!(
        plan.get_parameter_names().expect("names"),
        HashSet::from(["$1".to_string()])
    );
    for position in ["(SELECT 1)", "count(*)"] {
        let sql = format!("SELECT * FROM j1 AS OF SYSTEM TIME {position}");
        assert_eq!(refusal(&sql).sqlstate, "42P10", "{sql}");
    }
    assert_eq!(
        refusal(
            "SELECT * FROM j2 WHERE EXISTS \
             (SELECT 1 FROM j1 AS OF SYSTEM TIME j2_id WHERE j1_id = 1)"
        )
        .sqlstate,
        "42P10"
    );
}

#[test]
fn what_has_no_past_state_is_refused_by_name() {
    for (sql, message) in [
        (
            "SELECT * FROM person AS OF SYSTEM TIME 7",
            "AS OF SYSTEM TIME is not supported for \"person\"",
        ),
        (
            "WITH x AS (SELECT 1) SELECT * FROM x AS OF SYSTEM TIME 7",
            "AS OF SYSTEM TIME is not supported for \"x\"",
        ),
        (
            "SELECT * FROM j1 FOR SYSTEM_TIME ALL",
            "FOR SYSTEM_TIME ALL is not supported for \"j1\"",
        ),
        (
            "SELECT * FROM j1 FOR SYSTEM_TIME FROM 1 TO 2",
            "FOR SYSTEM_TIME FROM ... TO is not supported for \"j1\"",
        ),
        (
            "SELECT * FROM j1 FOR SYSTEM_TIME BETWEEN 1 AND 2",
            "FOR SYSTEM_TIME BETWEEN ... AND is not supported for \"j1\"",
        ),
        (
            "SELECT * FROM j1 FOR SYSTEM_TIME CONTAINED IN (1, 2)",
            "FOR SYSTEM_TIME CONTAINED IN is not supported for \"j1\"",
        ),
    ] {
        let error = refusal(sql);
        assert_eq!(
            (error.sqlstate.as_str(), error.message.as_str()),
            ("0A000", message),
            "{sql}"
        );
    }
}

#[test]
fn a_past_state_is_neither_written_nor_locked() {
    for sql in [
        "UPDATE j1 AS OF SYSTEM TIME 7 SET j1_id = 1",
        "DELETE FROM j1 AS OF SYSTEM TIME 7",
        "SELECT * FROM j1 AS OF SYSTEM TIME 7 FOR UPDATE",
        "SELECT * FROM (SELECT * FROM j1 AS OF SYSTEM TIME 7) x FOR SHARE",
    ] {
        assert_eq!(refusal(sql).sqlstate, "25006", "{sql}");
    }
    let plan = plan(
        "SELECT * FROM j1 AS OF SYSTEM TIME 7 AS a JOIN j2 ON a.j1_id = j2_id \
         FOR UPDATE OF j2",
    );
    assert!(plan.is_ok(), "{plan:?}");
}

#[test]
fn a_hint_stays_with_the_item_that_writes_it() {
    let plan =
        plan("SELECT 1 FROM j1 AS a WITH (stale) JOIN j1 AS b ON a.j1_id = b.j1_id")
            .expect("a hinted join");
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            found.push(scan.staleness);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    assert_eq!(
        found,
        [
            Some(TableScanStaleness::AllowStale {
                max_staleness: Duration::from_secs(1)
            }),
            None
        ]
    );
}
