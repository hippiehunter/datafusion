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

//! Oracle's query-block operators planned as typed plans: the `(+)`
//! outer-join operator of a WHERE clause becomes the joins it states over
//! the planned FROM items, the counts of a row-limiting clause reach the
//! Limit as the dialect reads them, and the select list and ORDER BY of a
//! MODEL query block name the model's columns, never a FROM item's.

use std::any::Any;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Result, TableReference, internal_err,
};
use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion_expr::model::ModelNode;
use datafusion_expr::{
    AggregateUDF, ColumnarValue, Expr, JoinType, Limit, LogicalPlan, PartitionEvaluator,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableSource, Volatility,
    WindowUDF, WindowUDFImpl,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{
    ContextProvider, ParserOptions, RowLimitingBound, RowLimitingTies, SqlToRel,
};
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};

use crate::{MockContextProvider, MockSessionState};

fn plan_with<S: ContextProvider>(sql: &str, dialect: &dyn Dialect, context: &S) -> Result<LogicalPlan> {
    let planner = SqlToRel::new_with_options(context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

fn oracle(sql: &str) -> Result<LogicalPlan> {
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    plan_with(sql, &OracleDialect {}, &context)
}

fn planned(sql: &str) -> LogicalPlan {
    oracle(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(sql: &str) -> DataFusionSqlStateError {
    let error = oracle(sql).expect_err(sql);
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .cloned()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}")),
        _ => panic!("{sql}: no SQLSTATE in {error}"),
    }
}

/// Every join of the plan and of the subqueries it holds, outermost first:
/// its type and its ON condition as text.
fn joins(plan: &LogicalPlan) -> Vec<(JoinType, String)> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::Join(join) = node {
            found.push((
                join.join_type,
                join.filter.as_ref().map(ToString::to_string).unwrap_or_default(),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

/// Every filter predicate of the plan, as text, outermost first.
fn filters(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Filter(filter) = node {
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

// ----------------------------------------------------------------------------
// (+): the joins the marks state
// ----------------------------------------------------------------------------

#[test]
fn a_marked_join_condition_null_extends_the_marked_item() {
    for (sql, condition) in [
        (
            "SELECT a.j1_id, b.j2_string FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+)",
            "a.j1_id = b.j2_id",
        ),
        (
            "SELECT a.j1_id, b.j2_string FROM j1 a, j2 b WHERE b.j2_id(+) = a.j1_id",
            "b.j2_id = a.j1_id",
        ),
        (
            "SELECT a.j1_id, b.j2_string FROM j1 a, j2 b WHERE (a.j1_id = b.j2_id(+))",
            "a.j1_id = b.j2_id",
        ),
    ] {
        let plan = planned(sql);
        assert_eq!(joins(&plan), vec![(JoinType::Left, condition.to_string())], "{sql}");
        assert!(filters(&plan).is_empty(), "{sql}");
    }
}

#[test]
fn marked_constants_join_and_unmarked_conditions_filter() {
    // A marked constant restricts the rows the join
    // matches; an unmarked one filters the joined rows.
    let sql = "SELECT a.j1_id FROM j1 a, j2 b \
               WHERE a.j1_id = b.j2_id(+) AND b.j2_string(+) = 'x' AND a.j1_string = 'y'";
    let plan = planned(sql);
    let joins = joins(&plan);
    assert_eq!(joins.len(), 1, "{sql}");
    assert_eq!(joins[0].0, JoinType::Left, "{sql}");
    assert!(joins[0].1.contains("a.j1_id = b.j2_id"), "{sql}: {}", joins[0].1);
    assert!(joins[0].1.contains("b.j2_string"), "{sql}: {}", joins[0].1);
    let filters = filters(&plan);
    assert_eq!(filters.len(), 1, "{sql}");
    assert!(filters[0].contains("a.j1_string"), "{sql}: {}", filters[0]);
    assert!(!filters[0].contains("b.j2_string"), "{sql}: {}", filters[0]);
}

#[test]
fn marks_that_read_no_other_item_filter_the_cross_join() {
    // `(+)` joins nothing.
    for sql in [
        "SELECT a.j1_id FROM j1 a, j2 b WHERE b.j2_string(+) = 'x'",
        "SELECT b.j2_id FROM j2 b WHERE b.j2_string(+) = 'x'",
    ] {
        let plan = planned(sql);
        assert!(
            joins(&plan).iter().all(|(join_type, condition)| *join_type == JoinType::Inner
                && condition.is_empty()),
            "{sql}"
        );
        let filters = filters(&plan);
        assert_eq!(filters.len(), 1, "{sql}");
        assert!(filters[0].contains("b.j2_string"), "{sql}: {}", filters[0]);
    }
}

#[test]
fn chains_and_items_outer_joined_to_several() {
    // A chain.
    let sql = "SELECT * FROM j1 a, j2 b, j3 c WHERE a.j1_id = b.j2_id(+) AND b.j2_id = c.j3_id(+)";
    assert_eq!(
        joins(&planned(sql)),
        vec![
            (JoinType::Left, "b.j2_id = c.j3_id".to_string()),
            (JoinType::Left, "a.j1_id = b.j2_id".to_string()),
        ],
        "{sql}"
    );
    // One item outer-joined to two, which an unmarked condition
    // joins to each other.
    let sql = "SELECT * FROM j1 a, j2 b, j3 c \
               WHERE a.j1_id = b.j2_id AND a.j1_id = c.j3_id(+) AND b.j2_id = c.j3_id(+)";
    let plan = planned(sql);
    let found = joins(&plan);
    assert_eq!(found.len(), 2, "{sql}");
    assert_eq!(found[0].0, JoinType::Left, "{sql}");
    assert!(found[0].1.contains("a.j1_id = c.j3_id"), "{sql}");
    assert!(found[0].1.contains("b.j2_id = c.j3_id"), "{sql}");
    assert_eq!(found[1], (JoinType::Inner, String::new()), "{sql}");
    assert_eq!(filters(&plan), vec!["a.j1_id = b.j2_id".to_string()], "{sql}");
    // One condition reading two preserved items.
    let sql = "SELECT * FROM j1 a, j3 c, j2 b WHERE a.j1_id + c.j3_id = b.j2_id(+)";
    let found = joins(&planned(sql));
    assert_eq!(found[0], (JoinType::Left, "a.j1_id + c.j3_id = b.j2_id".to_string()), "{sql}");
}

#[test]
fn the_columns_keep_the_from_order() {
    let sql = "SELECT * FROM j2 b, j1 a WHERE a.j1_id = b.j2_id(+)";
    assert_eq!(output_names(&planned(sql)), ["j2_id", "j2_string", "j1_id", "j1_string"], "{sql}");
    let sql = "SELECT * FROM j1 a, j2 b, j3 c WHERE a.j1_id = b.j2_id(+) AND a.j1_id = c.j3_id";
    assert_eq!(
        output_names(&planned(sql)),
        ["j1_id", "j1_string", "j2_id", "j2_string", "j3_id", "j3_string"],
        "{sql}"
    );
}

#[test]
fn every_form_of_a_marked_condition_is_a_join_condition() {
    for sql in [
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) IN (1, 2)",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) IN (1, a.j1_id * 10)",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) NOT IN (1)",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) + 1 = 21",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) BETWEEN 5 AND 15",
        // BETWEEN reads its marked operand once, as written.
        "SELECT a.j1_id FROM j1 a, j2 b WHERE b.j2_id(+) NOT BETWEEN a.j1_id AND 15",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) IS NULL",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) \
         AND CASE WHEN b.j2_id(+) > 15 THEN 1 ELSE 0 END = 1",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND j2_string(+) = 'x'",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE (a.j1_id = b.j2_id(+) OR a.j1_id + 1 = b.j2_id(+))",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) \
         AND (b.j2_id(+) = 10 OR (b.j2_id(+) = 20 AND b.j2_string(+) = 'x'))",
        "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) = b.j2_id(+) * 10",
        "SELECT \"x\".j1_id FROM j1 \"x\", j2 \"y y\" WHERE \"x\".j1_id = \"y y\".j2_id(+)",
    ] {
        let plan = planned(sql);
        let found = joins(&plan);
        assert_eq!(found.len(), 1, "{sql}");
        assert_eq!(found[0].0, JoinType::Left, "{sql}");
        assert!(filters(&plan).is_empty(), "{sql}");
    }
}

#[test]
fn every_query_block_plans_its_own_marks() {
    // Set-operation branches, derived tables and subqueries.
    let sql = "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) \
               UNION ALL SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id(+) = b.j2_id";
    let found = joins(&planned(sql));
    assert_eq!(found.len(), 2, "{sql}");
    assert!(found.iter().all(|(join_type, _)| *join_type == JoinType::Left), "{sql}");
    for sql in [
        "SELECT COUNT(*) FROM (SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+)) d",
        "SELECT a.j1_id FROM j1 a, (SELECT j2_id FROM j2) d WHERE a.j1_id = d.j2_id(+)",
        "WITH q AS (SELECT j2_id FROM j2) SELECT a.j1_id FROM j1 a, q WHERE a.j1_id = q.j2_id(+)",
        "SELECT a.j1_id FROM j1 a WHERE EXISTS \
         (SELECT 1 FROM j2 b, j3 c WHERE b.j2_id = a.j1_id AND b.j2_id = c.j3_id(+))",
    ] {
        let found = joins(&planned(sql));
        assert!(found.iter().any(|(join_type, _)| *join_type == JoinType::Left), "{sql}");
    }
}

#[test]
fn a_mark_in_having_marks_nothing() {
    let sql = "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) \
               GROUP BY a.j1_id HAVING MAX(b.j2_id(+)) > 0";
    assert_eq!(joins(&planned(sql)).len(), 1, "{sql}");
}

#[test]
fn oracle_refuses_the_marks_it_refuses() {
    for (sql, code) in [
        ("SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id(+) = b.j2_id(+)", "ORA-01468"),
        (
            "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND a.j1_id(+) = b.j2_id",
            "ORA-01416",
        ),
        (
            "SELECT a.j1_id FROM j1 a, j2 b, j3 c \
             WHERE a.j1_id = b.j2_id(+) AND b.j2_id = c.j3_id(+) AND c.j3_id = a.j1_id(+)",
            "ORA-01416",
        ),
        ("SELECT a.j1_id FROM j1 a, j2 b WHERE b.j2_id(+) > b.j2_id", "ORA-01416"),
        (
            "SELECT a.j1_id FROM j1 a, j2 b WHERE b.j2_id(+) BETWEEN b.j2_id AND 15",
            "ORA-01416",
        ),
        (
            "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) IN (SELECT j3_id FROM j3)",
            "ORA-01799",
        ),
        (
            "SELECT a.j1_id FROM j1 a, j2 b \
             WHERE a.j1_id = b.j2_id(+) AND b.j2_id(+) = (SELECT MAX(j3_id) FROM j3)",
            "ORA-01799",
        ),
        ("SELECT a.j1_id FROM j1 a, j2 b WHERE (a.j1_id = b.j2_id(+) OR a.j1_id = 1)", "ORA-25556"),
        (
            "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) AND (b.j2_id(+) = 10 OR b.j2_id = 20)",
            "ORA-25556",
        ),
        (
            "SELECT a.j1_id FROM j1 a, j2 b, j3 c WHERE (a.j1_id = b.j2_id(+) OR a.j1_id = c.j3_id(+))",
            "ORA-01719",
        ),
        (
            "SELECT a.j1_id FROM j1 a JOIN j3 c ON a.j1_id = c.j3_id, j2 b WHERE a.j1_id = b.j2_id(+)",
            "ORA-25156",
        ),
        ("SELECT a.j1_id FROM j1 a LEFT JOIN j2 b ON a.j1_id = b.j2_id(+)", "ORA-25156"),
        (
            "SELECT a.j1_id FROM j1 a CROSS JOIN j3 c, j2 b WHERE a.j1_id = b.j2_id(+)",
            "ORA-25156",
        ),
        (
            "SELECT a.j1_id FROM j1 a WHERE EXISTS (SELECT 1 FROM j2 b WHERE b.j2_id = a.j1_id(+))",
            "ORA-01705",
        ),
        ("SELECT b.j2_id(+) FROM j2 b", "ORA-30563"),
        (
            "SELECT a.j1_id FROM j1 a, j2 b WHERE a.j1_id = b.j2_id(+) ORDER BY b.j2_id(+)",
            "ORA-30563",
        ),
    ] {
        let refusal = refused(sql);
        assert_eq!(refusal.sqlstate, "42000", "{sql}: {}", refusal.message);
        assert!(refusal.message.starts_with(code), "{sql}: {}", refusal.message);
    }
}

// ----------------------------------------------------------------------------
// Row-limiting counts as the dialect reads them
// ----------------------------------------------------------------------------

/// The count reading a dialect plans, here a call the planner binds.
#[derive(Debug, PartialEq, Eq, Hash)]
struct ReadCount {
    name: &'static str,
    signature: Signature,
}

impl ScalarUDFImpl for ReadCount {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int64)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("{} is only planned in these tests", self.name)
    }
}

fn read_count(bound: RowLimitingBound) -> Arc<ScalarUDF> {
    Arc::new(ScalarUDF::new_from_impl(ReadCount {
        name: match bound {
            RowLimitingBound::Offset => "read_offset",
            RowLimitingBound::Rows => "read_rows",
            RowLimitingBound::TiedRows => "read_tied_rows",
        },
        signature: Signature::variadic_any(Volatility::Immutable),
    }))
}

/// A ranking window function the planner binds and never runs.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Ranking {
    name: &'static str,
    signature: Signature,
}

impl WindowUDFImpl for Ranking {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        internal_err!("{} is only planned in these tests", self.name)
    }

    fn field(&self, _: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name, DataType::UInt64, false)))
    }
}

fn ranking(name: &'static str) -> Arc<WindowUDF> {
    Arc::new(WindowUDF::new_from_impl(Ranking {
        name,
        signature: Signature::nullary(Volatility::Immutable),
    }))
}

/// A provider that reads row-limiting clauses as Oracle does: each written
/// count through its reading, `WITH TIES` by rank within the bound.
struct OracleCounts(MockContextProvider);

impl ContextProvider for OracleCounts {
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

    fn plan_row_limiting_count(&self, count: Expr, bound: RowLimitingBound) -> Result<Expr> {
        Ok(read_count(bound).call(vec![count]))
    }

    fn row_limiting_ties(&self) -> RowLimitingTies {
        RowLimitingTies::RankWithinBound
    }
}

fn limits_of(plan: &LogicalPlan) -> Vec<Limit> {
    let mut found = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Limit(limit) = node {
            found.push(limit.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn read_by(bound: Option<&Expr>) -> Option<String> {
    match bound? {
        Expr::ScalarFunction(call) => Some(call.func.name().to_string()),
        _ => None,
    }
}

fn oracle_counts() -> OracleCounts {
    OracleCounts(MockContextProvider {
        state: MockSessionState::default()
            .with_aggregate_function(count_udaf())
            .with_window_function(ranking("row_number"))
            .with_window_function(ranking("rank")),
    })
}

#[test]
fn each_written_count_is_read_as_the_dialect_reads_it() {
    let context = oracle_counts();
    for (sql, skip, fetch) in [
        (
            "SELECT id FROM person ORDER BY id OFFSET 1.7 ROWS FETCH FIRST 2.7 ROWS ONLY",
            Some("read_offset"),
            Some("read_rows"),
        ),
        ("SELECT id FROM person OFFSET NULL ROWS", Some("read_offset"), None),
        ("SELECT id FROM person FETCH FIRST (SELECT 2.9 FROM person) ROWS ONLY", None, Some("read_rows")),
        ("SELECT id FROM person ORDER BY id FETCH FIRST 2 + 1 ROWS ONLY", None, Some("read_rows")),
    ] {
        let plan = plan_with(sql, &OracleDialect {}, &context)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let limits = limits_of(&plan);
        assert_eq!(limits.len(), 1, "{sql}");
        assert_eq!(read_by(limits[0].skip.as_deref()).as_deref(), skip, "{sql}");
        assert_eq!(read_by(limits[0].fetch.as_deref()).as_deref(), fetch, "{sql}");
    }
    // WITH TIES without ORDER BY is ROWS ONLY.
    let sql = "SELECT id FROM person FETCH FIRST 2 ROWS WITH TIES";
    let plan = plan_with(sql, &OracleDialect {}, &context)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let limits = limits_of(&plan);
    assert_eq!(limits.len(), 1, "{sql}");
    assert!(!limits[0].with_ties, "{sql}");
    assert_eq!(read_by(limits[0].fetch.as_deref()).as_deref(), Some("read_rows"), "{sql}");
    // `FETCH FIRST ROWS ONLY` writes no count: one row.
    let sql = "SELECT id FROM person ORDER BY id FETCH FIRST ROWS ONLY";
    let plan = plan_with(sql, &OracleDialect {}, &context)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(read_by(limits_of(&plan)[0].fetch.as_deref()), None, "{sql}");
}

#[test]
fn oracle_ties_keep_the_rows_ranked_within_the_bound() {
    // The rest of a tie group the offset splits
    // is kept for a count of zero, and a NULL count keeps nothing; both are
    // a RANK bound, not a Limit.
    let context = oracle_counts();
    for sql in [
        "SELECT id FROM person ORDER BY age OFFSET 2 ROWS FETCH FIRST 0 ROWS WITH TIES",
        "SELECT id FROM person ORDER BY age OFFSET 2 ROWS FETCH FIRST NULL ROWS WITH TIES",
        "SELECT id FROM person ORDER BY age FETCH FIRST (SELECT 2.9 FROM person) ROWS WITH TIES",
    ] {
        let plan = plan_with(sql, &OracleDialect {}, &context)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert!(limits_of(&plan).is_empty(), "{sql}");
        let text = plan.display_indent().to_string();
        assert!(text.contains("read_tied_rows"), "{sql}: {text}");
        assert!(text.contains("__row_limit_rank"), "{sql}: {text}");
        assert!(!text.contains("read_rows("), "{sql}: {text}");
    }
    // A percentage is not a count; its offset is.
    let sql = "SELECT id FROM person ORDER BY id OFFSET 1 ROWS FETCH FIRST 10 PERCENT ROWS ONLY";
    let plan = plan_with(sql, &OracleDialect {}, &context)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let text = plan.display_indent().to_string();
    assert!(limits_of(&plan).is_empty(), "{sql}");
    assert!(text.contains("read_offset"), "{sql}: {text}");
    assert!(!text.contains("read_rows") && !text.contains("read_tied_rows"), "{sql}: {text}");
}

#[test]
fn postgresql_keeps_the_written_count_and_refuses_ties_without_order() {
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    let sql = "SELECT id FROM person ORDER BY id LIMIT 2 OFFSET 1";
    let plan = plan_with(sql, &PostgreSqlDialect {}, &context)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let limits = limits_of(&plan);
    assert_eq!(read_by(limits[0].fetch.as_deref()), None, "{sql}");
    assert_eq!(read_by(limits[0].skip.as_deref()), None, "{sql}");
    let sql = "SELECT id FROM person FETCH FIRST 2 ROWS WITH TIES";
    let error = plan_with(sql, &PostgreSqlDialect {}, &context).expect_err(sql);
    let DataFusionError::External(external) = error.find_root() else {
        panic!("{sql}: no SQLSTATE in {error}");
    };
    let refusal = external
        .downcast_ref::<DataFusionSqlStateError>()
        .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}"));
    assert_eq!(refusal.sqlstate, "42601", "{sql}");
}

// ----------------------------------------------------------------------------
// MODEL: the select list and ORDER BY read the model's columns
// ----------------------------------------------------------------------------

/// The select list and ORDER BY of a MODEL query block read the model's
/// columns only: a column qualified by a FROM item of the block is not
/// allowed there (ORA-00984).
#[test]
fn a_model_block_select_list_and_order_by_name_no_from_item() {
    for sql in [
        "SELECT t.id FROM person t MODEL DIMENSION BY (id) MEASURES (age) \
         RULES (age[1] = 2)",
        "SELECT id FROM person t MODEL DIMENSION BY (id) MEASURES (age) \
         RULES (age[1] = 2) ORDER BY t.id",
    ] {
        let refusal = refused(sql);
        assert_eq!(refusal.sqlstate, "42000", "{sql}: {}", refusal.message);
        assert!(refusal.message.starts_with("ORA-00984"), "{sql}: {}", refusal.message);
    }
    planned(
        "SELECT id, age FROM person t MODEL DIMENSION BY (id) MEASURES (age) \
         RULES (age[1] = 2) ORDER BY id",
    );
}

/// A column of a MODEL query block's FROM item that the model does not
/// carry is no column of the select list (ORA-32614).
#[test]
fn a_model_block_select_list_reads_no_column_outside_the_model() {
    let sql = "SELECT first_name FROM person t MODEL DIMENSION BY (id) MEASURES (age) \
               RULES (age[1] = 2)";
    let refusal = refused(sql);
    assert_eq!(refusal.sqlstate, "42000", "{sql}: {}", refusal.message);
    assert!(refusal.message.starts_with("ORA-32614"), "{sql}: {}", refusal.message);
}

/// A provider whose assignment of a value to a column is a call of
/// `assigned`, which shows where a value reaches its column by assignment.
struct AssignmentProbe(MockContextProvider);

impl ContextProvider for AssignmentProbe {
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

    fn plan_assignment_coercion(
        &self,
        expr: &Expr,
        _target: &FieldRef,
        _schema: &datafusion_common::DFSchema,
    ) -> Result<Option<Expr>> {
        let assigned = ScalarUDF::new_from_impl(ReadCount {
            name: "assigned",
            signature: Signature::variadic_any(Volatility::Immutable),
        });
        Ok(Some(assigned.call(vec![expr.clone()])))
    }
}

/// A MODEL rule assigns its value to the measure's cell as an INSERT
/// assigns a value to a column, through the provider's assignment, not by a
/// CAST to the measure's type.
#[test]
fn a_model_rule_assigns_its_value_to_the_measure() {
    let context = AssignmentProbe(MockContextProvider {
        state: MockSessionState::default(),
    });
    let sql = "SELECT id, age FROM person t MODEL DIMENSION BY (id) MEASURES (age) \
               RULES (age[1] = 2)";
    let plan = plan_with(sql, &OracleDialect {}, &context)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let mut values = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Extension(extension) = node
            && let Some(model) = extension.node.as_any().downcast_ref::<ModelNode>()
        {
            values.extend(model.rules.iter().map(|rule| rule.value.clone()));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    let [Expr::ScalarFunction(call)] = values.as_slice() else {
        panic!("{sql}: expected one rule assigned by a call, got {values:?}");
    };
    assert_eq!(call.func.name(), "assigned", "{sql}");
}
