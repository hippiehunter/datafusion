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

//! Oracle's ROWNUM planned as the row counter of its query block
//! (`RowCounter`): which block numbers its rows, which WHERE conjuncts
//! decide the numbering and which filter the rows before it, and which
//! clauses read the number.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::TreeNodeRecursion;
use datafusion_common::{Result, TableReference};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::{
    AggregateUDF, CreateViewNotUpdatable, CreateViewUpdatability, LogicalPlan, ScalarUDF,
    TableSource, WindowUDF,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::max_udaf;
use datafusion_sql::parser::{DFParser, Statement as DFStatement};
use datafusion_sql::planner::{ContextProvider, ParserOptions, SqlToRel};
use datafusion_sql::view_analysis::{ViewUpdateRules, view_updatability};
use sqlparser::ast::Statement;
use sqlparser::dialect::{Dialect, OracleDialect};

use crate::{MockContextProvider, MockSessionState};

/// A provider whose dialect has the ROWNUM pseudocolumn, counted in a
/// bigint for these plans.
struct OracleRownum(MockContextProvider);

impl ContextProvider for OracleRownum {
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

    fn query_block_row_number_field(&self) -> Option<FieldRef> {
        Some(counter_field())
    }
}

fn counter_field() -> FieldRef {
    Arc::new(Field::new("rownum", DataType::Int64, false))
}

fn mock() -> MockContextProvider {
    MockContextProvider {
        state: MockSessionState::default()
            .with_aggregate_function(count_udaf())
            .with_aggregate_function(max_udaf()),
    }
}

fn plan_with<S: ContextProvider>(sql: &str, dialect: &dyn Dialect, context: &S) -> Result<LogicalPlan> {
    let planner = SqlToRel::new_with_options(context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

fn oracle(sql: &str) -> Result<LogicalPlan> {
    plan_with(sql, &OracleDialect {}, &OracleRownum(mock()))
}

fn planned(sql: &str) -> LogicalPlan {
    oracle(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// The counters of the plan and of the subqueries it holds, outermost
/// first: (predicate, stop) as text.
fn counters(plan: &LogicalPlan) -> Vec<(Option<String>, Option<String>)> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let Some(counter) = RowCounter::of(node) {
            found.push((
                counter.predicate().map(ToString::to_string),
                counter.stop().map(ToString::to_string),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

/// The predicates of the filters directly beneath a counter.
fn filters_below_counters(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let Some(counter) = RowCounter::of(node)
            && let LogicalPlan::Filter(filter) = counter.input()
        {
            found.push(filter.predicate.to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn output_names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn a_block_that_reads_rownum_numbers_its_rows_once() {
    // The select list reads the number, the ORDER BY sorts the
    // numbered rows.
    let plan = planned("SELECT ROWNUM, j1_id FROM j1 WHERE j1_id <= 4 ORDER BY j1_id DESC");
    assert_eq!(counters(&plan), vec![(None, None)]);
    assert_eq!(filters_below_counters(&plan), vec!["j1.j1_id <= Int64(4)"]);
    assert_eq!(output_names(&plan), vec!["rownum", "j1_id"]);
    // ORDER BY ROWNUM, HAVING over it, GROUP BY of it, an analytic
    // function over it.
    for sql in [
        "SELECT j1_id FROM j1 WHERE j1_id <= 3 ORDER BY ROWNUM DESC",
        "SELECT j1_string FROM j1 GROUP BY j1_string HAVING MAX(ROWNUM) > 0",
        "SELECT COUNT(*) FROM j1 GROUP BY ROWNUM",
        "SELECT j1_id, MAX(ROWNUM) OVER () FROM j1",
    ] {
        assert_eq!(counters(&planned(sql)), vec![(None, None)], "{sql}");
    }
}

#[test]
fn the_conjuncts_reading_rownum_decide_the_numbering_and_the_others_filter_first() {
    let plan = planned("SELECT j1_id FROM j1 WHERE j1_id > 1 AND ROWNUM <= 2 AND j1_string = 'x'");
    assert_eq!(
        filters_below_counters(&plan),
        vec!["j1.j1_id > Int64(1) AND j1.j1_string = Utf8(\"x\")"]
    );
    let counter: [(Option<String>, Option<String>); 1] =
        counters(&plan).try_into().expect("one counter");
    let [(Some(predicate), None)] = counter else {
        panic!("the bound is the counter's condition");
    };
    assert_eq!(predicate, "rownum <= Int64(2)");
    // A disjunction with a column is one condition of the counter,
    // however it is nested.
    for (sql, condition) in [
        (
            "SELECT j1_id FROM j1 WHERE ROWNUM <= 2 OR j1_id = 3",
            "rownum <= Int64(2) OR j1.j1_id = Int64(3)",
        ),
        (
            "SELECT j1_id FROM j1 WHERE ((ROWNUM > 1) OR j1_id = 3)",
            "rownum > Int64(1) OR j1.j1_id = Int64(3)",
        ),
        ("SELECT j1_id FROM j1 WHERE NOT ROWNUM > 1", "NOT rownum > Int64(1)"),
        ("SELECT j1_id FROM j1 WHERE ROWNUM IN (1, 3)", "rownum IN ([Int64(1), Int64(3)])"),
        (
            "SELECT j1_id FROM j1 WHERE ROWNUM BETWEEN 2 AND 4",
            "rownum BETWEEN Int64(2) AND Int64(4)",
        ),
    ] {
        let found = counters(&planned(sql));
        assert_eq!(found.len(), 1, "{sql}");
        assert_eq!(found[0].0.as_deref(), Some(condition), "{sql}");
    }
}

#[test]
fn a_bind_bound_stays_an_expression_of_the_plan() {
    // Nothing is read when the plan is built; one plan serves every
    // value.
    let plan = planned("SELECT j1_id FROM j1 WHERE ROWNUM <= $1 + 1");
    let counter: [(Option<String>, Option<String>); 1] =
        counters(&plan).try_into().expect("one counter");
    let [(Some(predicate), None)] = counter else {
        panic!("the bound is the counter's condition");
    };
    assert!(predicate.contains("$1"), "{predicate}");
}

#[test]
fn every_block_numbers_its_own_rows() {
    // Each branch of a set operation; a derived table and the block reading
    // it; a CTE body and its reader.
    for (sql, count) in [
        (
            "SELECT j1_id FROM j1 WHERE ROWNUM <= 2 UNION ALL SELECT j2_id FROM j2 WHERE ROWNUM <= 3",
            2,
        ),
        (
            "SELECT id, rn FROM (SELECT j1_id id, ROWNUM rn FROM j1) WHERE rn BETWEEN 2 AND 3",
            1,
        ),
        (
            "SELECT d.j1_id FROM (SELECT j1_id FROM j1 WHERE ROWNUM <= 5) d WHERE ROWNUM <= 2",
            2,
        ),
        (
            "WITH c AS (SELECT j1_id, ROWNUM rn FROM j1 WHERE ROWNUM <= 3) SELECT j1_id, rn, ROWNUM FROM c",
            2,
        ),
        (
            "SELECT j1_id FROM j1 WHERE j1_id IN (SELECT j2_id FROM j2 WHERE ROWNUM <= 2)",
            1,
        ),
    ] {
        assert_eq!(counters(&planned(sql)).len(), count, "{sql}");
    }
}

#[test]
fn a_rownum_over_a_join_numbers_the_joined_rows() {
    let plan = planned("SELECT COUNT(*) FROM j1 a, j2 b WHERE a.j1_id = b.j2_id AND ROWNUM <= 5");
    assert_eq!(filters_below_counters(&plan), vec!["a.j1_id = b.j2_id"]);
    assert_eq!(counters(&plan).len(), 1);
}

#[test]
fn a_correlated_conjunct_filters_beneath_the_counter() {
    // A correlated block numbers the rows each outer row
    // keeps; a row its correlation rejects takes no number, as a row any
    // other conjunct rejects. Decorrelation partitions the counter by the
    // correlation, so the filter stays beneath it.
    let plan = planned(
        "SELECT j1_id FROM j1 o WHERE EXISTS (SELECT 1 FROM j2 i WHERE i.j2_id = o.j1_id AND i.j2_string = 'x' AND ROWNUM = 1)",
    );
    assert_eq!(
        filters_below_counters(&plan),
        vec!["i.j2_id = outer_ref(o.j1_id) AND i.j2_string = Utf8(\"x\")"]
    );
    assert_eq!(counters(&plan), vec![(Some("rownum = Int64(1)".to_string()), None)]);
    // A conjunct reading the number and the outer row is the counter's.
    let plan = planned(
        "SELECT j1_id FROM j1 o WHERE EXISTS (SELECT 1 FROM j2 i WHERE i.j2_id = o.j1_id AND ROWNUM <= o.j1_id)",
    );
    assert_eq!(filters_below_counters(&plan), vec!["i.j2_id = outer_ref(o.j1_id)"]);
    let counter: [(Option<String>, Option<String>); 1] =
        counters(&plan).try_into().expect("one counter");
    let [(Some(predicate), None)] = counter else {
        panic!("the bound is the counter's condition");
    };
    assert_eq!(predicate, "rownum <= outer_ref(o.j1_id)");
    let block = |plan: &LogicalPlan| {
        let mut partitioned = Vec::new();
        plan.apply_with_subqueries(|node| {
            if let Some(counter) = RowCounter::of(node) {
                partitioned.push(counter.partition_by().len());
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walk the plan");
        partitioned
    };
    // The planner numbers one evaluation: partition keys are decorrelation's.
    assert_eq!(block(&plan), vec![0]);
}

#[test]
fn a_subquery_in_a_rownum_condition_is_computed_beneath_the_counter() {
    let plan = planned(
        "SELECT j1_id FROM j1 WHERE ROWNUM <= 2 OR EXISTS (SELECT 1 FROM j2 WHERE j2_id = j1.j1_id)",
    );
    let counter: [(Option<String>, Option<String>); 1] =
        counters(&plan).try_into().expect("one counter");
    let [(Some(predicate), None)] = counter else {
        panic!("the disjunction is the counter's condition");
    };
    assert!(predicate.starts_with("rownum <= Int64(2) OR __row_counter_operand0"), "{predicate}");
    assert!(!predicate.contains("EXISTS"), "{predicate}");
    assert_eq!(output_names(&plan), vec!["j1_id"]);
    let refused = oracle("SELECT j1_id FROM j1 WHERE ROWNUM IN (SELECT j2_id FROM j2)")
        .expect_err("the number compared with a subquery's rows");
    assert!(refused.to_string().contains("not supported"), "{refused}");
}

#[test]
fn a_wildcard_returns_the_rows_columns_and_not_the_number() {
    for sql in [
        "SELECT * FROM j1 WHERE ROWNUM <= 2",
        "SELECT j1.* FROM j1 WHERE ROWNUM <= 2",
        "SELECT * FROM j1 WHERE ROWNUM <= 2 OR j1_id = 3",
    ] {
        assert_eq!(output_names(&planned(sql)), vec!["j1_id", "j1_string"], "{sql}");
    }
    assert_eq!(
        output_names(&planned("SELECT j1.*, ROWNUM FROM j1")),
        vec!["j1_id", "j1_string", "rownum"]
    );
}

#[test]
fn only_an_unquoted_unqualified_rownum_is_the_pseudocolumn() {
    // Quoted or qualified, both name columns.
    for sql in ["SELECT \"rownum\" FROM j1", "SELECT t.rownum FROM j1 t"] {
        assert!(oracle(sql).is_err(), "{sql}");
    }
    // A FROM clause that provides a column of that name keeps it.
    let plan = planned("SELECT rownum FROM (SELECT j1_id AS rownum FROM j1) d WHERE rownum > 1");
    assert!(counters(&plan).is_empty());
    // A dialect without the pseudocolumn reads an ordinary name.
    let context = mock();
    assert!(plan_with("SELECT rownum FROM j1", &OracleDialect {}, &context).is_err());
}

#[test]
fn a_rownum_that_is_not_grouped_is_refused() {
    for sql in [
        "SELECT j1_string, ROWNUM FROM j1 GROUP BY j1_string",
        "SELECT j1_string FROM j1 GROUP BY j1_string HAVING ROWNUM > 0",
    ] {
        assert!(oracle(sql).is_err(), "{sql}");
    }
}

/// A view is reported by the block its ROWNUM numbers: the view's own block
/// numbering its rows carries no write (ORA-01732), whatever its FROM
/// clause reads; a derived table or a WITH query numbering its rows is a
/// row source Oracle does not merge into the view's (ORA-01733/01752).
#[test]
fn a_view_reports_rownum_by_the_block_it_numbers() {
    let provider = OracleRownum(mock());
    let planner = SqlToRel::new_with_options(&provider, ParserOptions::default());
    for (sql, reason) in [
        (
            "SELECT j1_id FROM j1 WHERE ROWNUM <= 10",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id, ROWNUM AS rn FROM j1",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM j1 WHERE ROWNUM <= 10 ORDER BY j1_string",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1) d WHERE ROWNUM <= 10",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 WHERE ROWNUM <= 10)",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 WHERE ROWNUM <= 10) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id, ROWNUM AS rn FROM j1) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "WITH w AS (SELECT j1_id FROM j1 WHERE ROWNUM <= 10) SELECT j1_id FROM w",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
    ] {
        let body = planned(sql);
        let mut statements = DFParser::parse_sql_with_dialect(sql, &OracleDialect {})
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let Some(DFStatement::Statement(statement)) = statements.pop_front() else {
            panic!("{sql} is no SQL statement");
        };
        let Statement::Query(query) = &*statement else {
            panic!("{sql} is no query");
        };
        let clauses = planner.query_clauses(query);
        assert_eq!(
            view_updatability(&body, clauses, ViewUpdateRules::Oracle)
                .unwrap_or_else(|error| panic!("{sql}: {error}")),
            CreateViewUpdatability::NotUpdatable(reason),
            "{sql}"
        );
    }
}
