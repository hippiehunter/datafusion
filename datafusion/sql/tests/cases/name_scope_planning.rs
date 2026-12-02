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

//! Names and arguments the catalog's scope decides while a statement is
//! planned: a schema alias in a relation's qualifier, a WITH item recursive
//! by reading itself, a call's argument the provider's parameter types
//! drop, and a qualified name that calls a function written without
//! parentheses.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use arrow::datatypes::{DataType, Field, FieldRef, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, ScalarValue, TableReference};
use datafusion_expr::{
    AggregateUDF, ColumnarValue, Expr, LogicalPlan, ScalarUDF, TableSource, Volatility,
    WindowUDF, create_udf,
};
use datafusion_sql::parser::{DFParser, Statement as DFStatement};
use datafusion_sql::planner::{ContextProvider, ParserOptions, PlannerContext, SqlToRel};
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};

use crate::{MockContextProvider, MockSessionState};

/// A provider whose catalog has a session temporary schema `pg_temp_7`,
/// whose WITH items recurse by reading themselves, whose `void` parameters
/// calls drop, and whose package function `pkg.f0`, which takes no
/// argument, a qualified name calls.
struct ScopedProvider(MockContextProvider);

impl ContextProvider for ScopedProvider {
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

    fn create_cte_work_table(
        &self,
        name: &str,
        schema: SchemaRef,
    ) -> Result<Arc<dyn TableSource>> {
        self.0.create_cte_work_table(name, schema)
    }

    fn resolve_schema_alias(&self, schema: &str) -> Option<String> {
        (schema == "pg_temp").then(|| "pg_temp_7".to_string())
    }

    fn with_items_recurse_by_self_reference(&self) -> bool {
        true
    }

    fn qualified_name_value_function(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        if name == "pkg.f0" {
            self.0.get_function_meta(name)
        } else {
            None
        }
    }

    fn call_discards_argument(&self, argument: &Expr) -> bool {
        matches!(
            argument,
            Expr::Placeholder(placeholder)
                if placeholder.field.as_ref().is_some_and(|field| {
                    field.metadata().get("pg_type").is_some_and(|name| name == "void")
                })
        )
    }
}

fn scoped() -> ScopedProvider {
    let f1 = create_udf(
        "f1",
        vec![DataType::Int32],
        DataType::Int32,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| Ok(args[0].clone())),
    );
    let f0 = create_udf(
        "pkg.f0",
        vec![],
        DataType::Int32,
        Volatility::Volatile,
        Arc::new(|_: &[ColumnarValue]| {
            Ok(ColumnarValue::Scalar(ScalarValue::Int32(Some(0))))
        }),
    );
    ScopedProvider(MockContextProvider {
        state: MockSessionState::default()
            .with_scalar_function(Arc::new(f1))
            .with_scalar_function(Arc::new(f0)),
    })
}

fn plan_with(
    sql: &str,
    dialect: &dyn Dialect,
    context: &dyn ContextProvider,
    parameters: Vec<FieldRef>,
) -> Result<LogicalPlan> {
    let planner = SqlToRel::new_with_options(context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    let DFStatement::Statement(statement) =
        statements.pop_front().expect("one statement")
    else {
        panic!("{sql} is no SQL statement");
    };
    let mut planner_context =
        PlannerContext::new().with_prepare_param_data_types(parameters);
    planner.sql_statement_to_plan_with_context_ref(&statement, &mut planner_context)
}

fn oracle(sql: &str) -> Result<LogicalPlan> {
    plan_with(sql, &OracleDialect {}, &scoped(), Vec::new())
}

fn postgres(sql: &str) -> Result<LogicalPlan> {
    plan_with(sql, &PostgreSqlDialect {}, &scoped(), Vec::new())
}

fn refusal(result: Result<LogicalPlan>) -> String {
    match result {
        Ok(plan) => panic!("planned instead of refused:\n{plan}"),
        Err(error) => error.to_string(),
    }
}

fn recursive_queries(plan: &LogicalPlan) -> usize {
    let mut found = 0;
    plan.apply_with_subqueries(|node| {
        if matches!(node, LogicalPlan::RecursiveQuery(_)) {
            found += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn scanned_tables(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        match node {
            LogicalPlan::TableScan(scan) => found.push(scan.table_name.to_string()),
            LogicalPlan::Dml(dml) => found.push(dml.table_name.to_string()),
            _ => {}
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

#[test]
fn a_pg_temp_qualifier_names_the_session_temporary_schema_in_every_statement_kind() {
    for sql in [
        "SELECT j1_id FROM pg_temp.j1",
        "SELECT pg_temp.j1.j1_id FROM pg_temp.j1 WHERE pg_temp.j1.j1_id > 0",
        "SELECT j2_id FROM j2 WHERE EXISTS \
         (SELECT 1 FROM pg_temp.j1 WHERE pg_temp.j1.j1_id = j2.j2_id)",
        "SELECT j2_id FROM pg_temp.j1, j2 WHERE j2_id IN \
         (SELECT 1 FROM j3 WHERE j3_id = pg_temp.j1.j1_id)",
        "SELECT x.j1_id FROM pg_temp.j1 AS x JOIN j2 ON x.j1_id = j2.j2_id",
        "SELECT j1_id FROM (SELECT j1_id FROM pg_temp.j1) AS s",
        "WITH w AS (SELECT j1_id FROM pg_temp.j1) SELECT j1_id FROM w",
        "INSERT INTO pg_temp.j1 (j1_id, j1_string) VALUES (1, 'a')",
        "UPDATE pg_temp.j1 SET j1_string = 'b' WHERE j1_id = 1",
        "DELETE FROM pg_temp.j1 WHERE j1_id = 1",
    ] {
        let plan = postgres(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let tables = scanned_tables(&plan);
        assert!(
            tables.iter().any(|table| table == "pg_temp_7.j1"),
            "{sql}: {tables:?}"
        );
        assert!(
            !tables.iter().any(|table| table.starts_with("pg_temp.")),
            "{sql}: {tables:?}"
        );
    }
}

#[test]
fn a_schema_the_catalog_reads_as_no_alias_is_the_schema_written() {
    let plan = postgres("SELECT j1_id FROM public.j1").expect("planned");
    assert_eq!(scanned_tables(&plan), ["public.j1"]);
    let bare = postgres("SELECT j1_id FROM j1").expect("planned");
    assert_eq!(scanned_tables(&bare), ["j1"]);
}

/// A qualified name no column, variable or sequence answers to calls the
/// function that takes no argument the provider gives the name, as Oracle
/// calls `dbms_random.value`; a name the provider gives none stays a column
/// reference, refused as one.
#[test]
fn a_qualified_name_calls_a_function_written_without_parentheses() {
    let plan = postgres("SELECT pkg.f0 FROM j1").expect("planned");
    assert!(plan.to_string().contains("pkg.f0()"), "{plan}");
    assert!(postgres("SELECT pkg.f9 FROM j1").is_err());
}

#[test]
fn an_item_that_reads_itself_is_recursive() {
    let plan = oracle(
        "WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
    )
    .expect("planned");
    assert_eq!(recursive_queries(&plan), 1);
    // Read under an alias, from a subquery, and by a later plain item.
    for sql in [
        "WITH r(n) AS (SELECT 1 UNION ALL SELECT q.n + 1 FROM r AS q WHERE q.n < 3) SELECT n FROM r",
        "SELECT n FROM (WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 2) SELECT n FROM r) AS s",
        "WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3), s AS (SELECT n * 10 AS m FROM r) SELECT m FROM s",
        "WITH b AS (SELECT 1 AS x), r(n) AS (SELECT x FROM b UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
    ] {
        let plan = oracle(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(recursive_queries(&plan), 1, "{sql}");
    }
    let two = oracle(
        "WITH a(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM a WHERE n < 2), \
         b(m) AS (SELECT 10 UNION ALL SELECT m + 1 FROM b WHERE m < 11) \
         SELECT n, m FROM a, b",
    )
    .expect("planned");
    assert_eq!(recursive_queries(&two), 2);
}

#[test]
fn an_item_reading_a_name_an_inner_with_declares_is_not_recursive() {
    let plan = oracle(
        "WITH t2 AS (WITH t2 AS (SELECT 1 AS n) SELECT n FROM t2) SELECT n FROM t2",
    )
    .expect("planned");
    assert_eq!(recursive_queries(&plan), 0);
    // A schema-qualified name is the table, never the item.
    let table = oracle(
        "WITH j1(n) AS (SELECT 1 UNION ALL SELECT j1_id FROM public.j1) SELECT n FROM j1",
    )
    .expect("planned");
    assert_eq!(recursive_queries(&table), 0);
    assert_eq!(scanned_tables(&table), ["public.j1"]);
}

#[test]
fn oracle_refuses_a_recursive_item_out_of_its_shape() {
    for (sql, code) in [
        (
            "WITH j1 AS (SELECT j1_id + 1 AS j1_id FROM j1) SELECT j1_id FROM j1",
            "ORA-32039",
        ),
        (
            "WITH r AS (SELECT 1 AS n UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            "ORA-32039",
        ),
        (
            "WITH r(n) AS (SELECT 1 UNION SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r",
            "ORA-32040",
        ),
        ("WITH r(n) AS (SELECT n FROM r) SELECT n FROM r", "ORA-32040"),
        (
            "WITH r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3 \
             UNION ALL SELECT n + 10 FROM r WHERE n = 1) SELECT n FROM r",
            "ORA-32041",
        ),
        (
            "WITH a AS (SELECT x FROM b), b AS (SELECT 1 AS x) SELECT x FROM a",
            "ORA-32031",
        ),
        (
            "WITH a AS (SELECT j1_id FROM j1), j1 AS (SELECT 1 AS j1_id) SELECT j1_id FROM a",
            "ORA-32031",
        ),
        (
            "WITH s AS (SELECT n FROM r), r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
             SELECT n FROM s",
            "ORA-32031",
        ),
    ] {
        let message = refusal(oracle(sql));
        assert!(message.contains(code), "{sql}: {message}");
    }
}

/// A recursive item's work table is scanned under the item's name as it was
/// normalized, the name its recursive query carries: a quoted upper-case
/// name keeps its case.
#[test]
fn a_recursive_item_scans_its_work_table_under_its_own_name() {
    let plan = postgres(
        "WITH RECURSIVE \"R\"(n) AS (SELECT 1 UNION ALL \
         SELECT n + 1 FROM \"R\" WHERE n < 3) SELECT n FROM \"R\"",
    )
    .expect("planned");
    assert_eq!(scanned_tables(&plan), ["R"]);
    let mut names = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::RecursiveQuery(query) = node {
            names.push(query.name.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    assert_eq!(names, ["R"]);
}

/// Whether each column of the recursive query in `plan`, and of the work
/// table its recursive term scans, is nullable.
fn recursive_item_nullability(plan: &LogicalPlan) -> (Vec<bool>, Vec<bool>) {
    let nullable = |fields: &arrow::datatypes::Fields| -> Vec<bool> {
        fields.iter().map(|field| field.is_nullable()).collect()
    };
    let mut item = Vec::new();
    let mut work_table = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let LogicalPlan::RecursiveQuery(query) = node {
            item = nullable(query.schema.fields());
            query
                .recursive_term
                .apply_with_subqueries(|inner| {
                    if let LogicalPlan::TableScan(scan) = inner
                        && scan.table_name.table() == query.name
                    {
                        work_table = nullable(scan.projected_schema.fields());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
                .expect("walk the recursive term");
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    (item, work_table)
}

/// A recursive item's rows are rows of either term, and a later step reads
/// the rows the recursive term returned: a column that term may return NULL
/// in is nullable in the item and in the work table, whatever the
/// non-recursive term says of it. A column neither term returns NULL in
/// stays as the non-recursive term has it.
#[test]
fn a_recursive_item_is_nullable_where_either_term_is() {
    let plan = postgres(
        "WITH RECURSIVE r(n, d) AS (SELECT 0, j1_id FROM j1 UNION ALL \
         SELECT n + 1, CASE WHEN d = 1 THEN NULL ELSE d END FROM r WHERE n < 3) \
         SELECT n, d FROM r",
    )
    .expect("planned");
    assert_eq!(
        recursive_item_nullability(&plan),
        (vec![false, true], vec![false, true])
    );
}

/// A column the recursive term copies from one it may return NULL in is
/// nullable as well, though the term returns no NULL in it from the
/// non-recursive term's rows.
#[test]
fn a_recursive_item_is_nullable_where_a_later_step_makes_it_so() {
    let plan = postgres(
        "WITH RECURSIVE r(n, a, b) AS (SELECT 0, j1_id, j1_id FROM j1 UNION ALL \
         SELECT n + 1, CASE WHEN a = 1 THEN NULL ELSE a END, a FROM r WHERE n < 3) \
         SELECT n, a, b FROM r",
    )
    .expect("planned");
    assert_eq!(
        recursive_item_nullability(&plan),
        (vec![false, true, true], vec![false, true, true])
    );
}

#[test]
fn without_the_dialect_rule_an_item_reads_the_table_of_its_name() {
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    let plan = plan_with(
        "WITH j1 AS (SELECT j1_id + 1 AS j1_id FROM j1) SELECT j1_id FROM j1",
        &PostgreSqlDialect {},
        &context,
        Vec::new(),
    )
    .expect("planned");
    assert_eq!(recursive_queries(&plan), 0);
    assert_eq!(scanned_tables(&plan), ["j1"]);
}

/// A provider that records every relation the planner resolves in its
/// catalog.
struct RecordingProvider {
    inner: MockContextProvider,
    resolved: Mutex<Vec<String>>,
}

impl ContextProvider for RecordingProvider {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        self.resolved
            .lock()
            .expect("the record is not poisoned")
            .push(name.to_string());
        self.inner.get_table_source(name)
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.inner.get_function_meta(name)
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.inner.get_aggregate_meta(name)
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.inner.get_window_meta(name)
    }

    fn get_variable_type(&self, variable_names: &[String]) -> Option<DataType> {
        self.inner.get_variable_type(variable_names)
    }

    fn options(&self) -> &ConfigOptions {
        self.inner.options()
    }

    fn udf_names(&self) -> Vec<String> {
        self.inner.udf_names()
    }

    fn udaf_names(&self) -> Vec<String> {
        self.inner.udaf_names()
    }

    fn udwf_names(&self) -> Vec<String> {
        self.inner.udwf_names()
    }
}

/// The relations planning `sql` resolved in the catalog, and the tables its
/// plan scans.
fn catalog_reads(sql: &str) -> (Vec<String>, Vec<String>) {
    let context = RecordingProvider {
        inner: MockContextProvider {
            state: MockSessionState::default(),
        },
        resolved: Mutex::new(Vec::new()),
    };
    let plan = plan_with(sql, &PostgreSqlDialect {}, &context, Vec::new())
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    let resolved = context
        .resolved
        .into_inner()
        .expect("the record is not poisoned");
    (resolved, scanned_tables(&plan))
}

/// An unqualified name a WITH query answers to reads that query: the table
/// it shadows is never resolved, so it is no relation of the statement. A
/// qualified name never names a WITH query, as PostgreSQL matches one only
/// when the relation has no schema (`scanNameSpaceForCTE`), even a query
/// whose quoted name spells the qualified one.
#[test]
fn a_with_query_shadows_the_table_of_its_unqualified_name_only() {
    for sql in [
        "WITH j1 AS (SELECT 1 AS n) SELECT n FROM j1",
        "WITH j1 AS (SELECT 1 AS n) SELECT n FROM j1 AS a JOIN j1 AS b USING (n)",
        "WITH j1 AS (SELECT 1 AS n) SELECT (SELECT n FROM j1)",
        "WITH j1 AS (SELECT 1 AS n) SELECT 1 WHERE EXISTS (SELECT 1 FROM j1)",
    ] {
        let (resolved, scanned) = catalog_reads(sql);
        assert!(resolved.is_empty(), "{sql}: {resolved:?}");
        assert!(scanned.is_empty(), "{sql}: {scanned:?}");
    }
    for sql in [
        "WITH j1 AS (SELECT 1 AS n) SELECT j1_id FROM public.j1",
        "WITH \"public.j1\" AS (SELECT 1 AS n) SELECT j1_id FROM public.j1",
    ] {
        let (resolved, scanned) = catalog_reads(sql);
        assert_eq!(resolved, ["public.j1"], "{sql}");
        assert_eq!(scanned, ["public.j1"], "{sql}");
    }
}

fn parameter(ordinal: usize, data_type: DataType, pg_type: Option<&str>) -> FieldRef {
    let metadata = pg_type
        .map(|name| HashMap::from([("pg_type".to_string(), name.to_string())]))
        .unwrap_or_default();
    Arc::new(Field::new(format!("${ordinal}"), data_type, true).with_metadata(metadata))
}

fn with_void_second(sql: &str) -> Result<LogicalPlan> {
    plan_with(
        sql,
        &PostgreSqlDialect {},
        &scoped(),
        vec![
            parameter(1, DataType::Int32, None),
            parameter(2, DataType::Utf8, Some("void")),
        ],
    )
}

fn calls(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        for expr in node.expressions() {
            expr.apply(|expr| {
                if let Expr::ScalarFunction(call) = expr {
                    found.push(format!(
                        "{}({})",
                        call.name(),
                        call.args
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(", ")
                    ));
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

#[test]
fn a_call_drops_a_bare_void_parameter_wherever_it_is_written() {
    for sql in [
        "SELECT f1($1, $2)",
        "SELECT f1($2, $1)",
        "SELECT f1($1, ($2))",
        "SELECT r FROM (SELECT f1($1, $2) AS r) AS s",
        "WITH w AS (SELECT f1($1, $2) AS r) SELECT r FROM w",
        "SELECT f1($1, $2) FROM j1 WHERE f1($2, j1_id) > 0",
    ] {
        let plan = with_void_second(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let calls = calls(&plan);
        assert!(!calls.is_empty(), "{sql}");
        assert!(calls.iter().all(|call| !call.contains("$2")), "{sql}: {calls:?}");
    }
}

#[test]
fn a_void_parameter_outside_an_argument_list_or_named_stays() {
    let plan = with_void_second("SELECT $2, f1($1)").expect("planned");
    assert!(plan.to_string().contains("$2"), "{plan}");
    // Without a void type the argument is the function's to refuse.
    let refused = plan_with(
        "SELECT f1($1, $2)",
        &PostgreSqlDialect {},
        &scoped(),
        vec![
            parameter(1, DataType::Int32, None),
            parameter(2, DataType::Int32, Some("int4")),
        ],
    );
    assert!(refused.is_err());
}
