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

//! A function in FROM is implicitly LATERAL, as in PostgreSQL: `unnest` over
//! a column of an earlier FROM item, whichever way the item is joined, plans
//! as a correlated function relation the join resolves, and its columns are
//! named by PostgreSQL's rule (the function's name, a bare table alias for a
//! one-column result, the alias column list, `ordinality`). Oracle's table
//! collection expression `TABLE(operand)` reads earlier FROM items the same
//! way.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields, Schema, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DataFusionError, DataFusionSqlStateError, Result, TableReference,
};
use datafusion_expr::logical_plan::builder::{LogicalTableSource, projection_output_name};
use datafusion_expr::{
    AggregateUDF, Expr, JoinType, LogicalPlan, ScalarUDF, TableSource, WindowUDF,
};
use datafusion_sql::planner::{
    ContextProvider, ExprPlanner, SetReturningColumns, SqlToRel, TypePlanner,
};
use sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

use crate::{MockContextProvider, MockSessionState};

/// The mock provider, with `unnest` the set-returning function over arrays
/// the planner expands as lists itself, and `composite_rows`, whose `points`
/// is an array of a composite type with the fields `x` and `y`.
struct UnnestProvider {
    inner: MockContextProvider,
}

impl ContextProvider for UnnestProvider {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        if name.table() == "composite_rows" {
            let point = DataType::Struct(Fields::from(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Utf8, true),
            ]));
            let points =
                DataType::List(Arc::new(Field::new_list_field(point, true)));
            let schema = Schema::new(vec![Field::new("points", points, false)]);
            return Ok(Arc::new(LogicalTableSource::new(Arc::new(schema))));
        }
        self.inner.get_table_source(name)
    }

    fn is_set_returning_function(&self, name_parts: &[String]) -> bool {
        matches!(name_parts, [name] if name == "unnest")
    }

    /// `TABLE(collection)` over an array: its elements, as the column
    /// `column_value`.
    fn plan_table_collection(
        &self,
        collection: Expr,
        _schema: &DFSchema,
    ) -> Result<SetReturningColumns> {
        Ok(SetReturningColumns::Lists(vec![(
            "column_value".to_string(),
            collection,
        )]))
    }

    fn create_cte_work_table(
        &self,
        name: &str,
        schema: SchemaRef,
    ) -> Result<Arc<dyn TableSource>> {
        self.inner.create_cte_work_table(name, schema)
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

    fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
        None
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

    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        self.inner.get_expr_planners()
    }

    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        self.inner.get_type_planner()
    }
}

fn provider() -> UnnestProvider {
    UnnestProvider {
        inner: MockContextProvider {
            state: MockSessionState::default(),
        },
    }
}

fn try_plan(sql: &str) -> Result<LogicalPlan> {
    let dialect = PostgreSqlDialect {};
    let statement = Parser::new(&dialect)
        .try_with_sql(sql)
        .expect("unable to create parser")
        .parse_statement()
        .expect("unable to parse query");
    SqlToRel::new(&provider()).sql_statement_to_plan(statement)
}

fn plan(sql: &str) -> LogicalPlan {
    try_plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn column_names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields()
        .iter()
        .map(|field| projection_output_name(field).to_owned())
        .collect()
}

/// Whether some function relation in `plan` reads a column of an earlier
/// FROM item: a correlated subquery the join it sits in resolves.
fn reads_earlier_item(plan: &LogicalPlan) -> bool {
    let mut correlated = false;
    plan.apply(|node| {
        if let LogicalPlan::Subquery(subquery) = node
            && !subquery.outer_ref_columns.is_empty()
        {
            correlated = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("plan walk");
    correlated
}

/// The join types of every join in `plan`, top down.
fn join_types(plan: &LogicalPlan) -> Vec<JoinType> {
    let mut types = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Join(join) = node {
            types.push(join.join_type);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("plan walk");
    types
}

const ARRAY: &str = "unnest_table.array_col";

#[test]
fn unnest_reads_an_earlier_from_item_in_every_join_position() {
    for (sql, join) in [
        (format!("SELECT x FROM unnest_table, unnest({ARRAY}) AS x"), JoinType::Inner),
        (
            format!("SELECT x FROM unnest_table CROSS JOIN LATERAL unnest({ARRAY}) AS x"),
            JoinType::Inner,
        ),
        (
            format!("SELECT x FROM unnest_table CROSS JOIN unnest({ARRAY}) AS x"),
            JoinType::Inner,
        ),
        (
            format!(
                "SELECT x FROM unnest_table LEFT JOIN LATERAL unnest({ARRAY}) AS x ON true"
            ),
            JoinType::Left,
        ),
        (
            format!("SELECT x FROM unnest_table LEFT JOIN unnest({ARRAY}) AS x ON true"),
            JoinType::Left,
        ),
        (
            format!(
                "SELECT x.v FROM unnest_table JOIN unnest({ARRAY}) WITH ORDINALITY \
                 AS x(v, n) ON true"
            ),
            JoinType::Inner,
        ),
        (
            format!(
                "SELECT x FROM (unnest_table AS t LEFT JOIN unnest(t.array_col) AS x ON true)"
            ),
            JoinType::Left,
        ),
    ] {
        let plan = plan(&sql);
        assert!(reads_earlier_item(&plan), "{sql}:\n{}", plan.display_indent());
        assert_eq!(join_types(&plan).first(), Some(&join), "{sql}");
    }
}

/// `JSON_TABLE` reads the FROM items before it as any function in FROM does.
#[test]
fn json_table_reads_an_earlier_from_item_in_every_join_position() {
    let columns = "'$[*]' COLUMNS (v INT PATH '$')";
    for (from, join) in [
        (format!("j1, JSON_TABLE(j1.j1_string, {columns}) AS x"), JoinType::Inner),
        (format!("j1, LATERAL JSON_TABLE(j1_string, {columns}) AS x"), JoinType::Inner),
        (format!("j1 CROSS JOIN JSON_TABLE(j1.j1_string, {columns}) AS x"), JoinType::Inner),
        (
            format!("j1 AS t JOIN JSON_TABLE(t.j1_string, {columns}) AS x ON x.v > t.j1_id"),
            JoinType::Inner,
        ),
        (
            format!("j1 LEFT JOIN JSON_TABLE(j1.j1_string, {columns}) AS x ON true"),
            JoinType::Left,
        ),
    ] {
        let sql = format!("SELECT x.v FROM {from}");
        let planned = plan(&sql);
        assert!(reads_earlier_item(&planned), "{sql}:\n{}", planned.display_indent());
        assert_eq!(join_types(&planned), vec![join], "{sql}");
        assert_eq!(column_names(&planned), vec!["v"], "{sql}");
    }
    // Without a reference it is a relation of its own.
    let sql = format!("SELECT x.v FROM j1, JSON_TABLE('[1]', {columns}) AS x");
    assert!(!reads_earlier_item(&plan(&sql)), "{sql}");
    // The right item of a RIGHT or FULL join may not read the left one.
    for join in ["RIGHT", "FULL"] {
        let sql = format!(
            "SELECT x.v FROM j1 {join} JOIN JSON_TABLE(j1.j1_string, {columns}) AS x ON true"
        );
        let error = try_plan(&sql).expect_err(&sql);
        assert_eq!(sqlstate(&error).as_deref(), Some("42P10"), "{sql}: {error}");
    }
}

fn sqlstate(error: &DataFusionError) -> Option<String> {
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .map(|error| error.sqlstate.clone()),
        _ => None,
    }
}

#[test]
fn an_earlier_item_is_read_through_its_alias() {
    for sql in [
        "SELECT x FROM unnest_table AS t, unnest(t.array_col) AS x",
        "SELECT x FROM (SELECT array_col AS a FROM unnest_table) AS s, \
         unnest(s.a) AS x WHERE x > 1",
        "SELECT x FROM unnest_table AS \"T\", unnest(\"T\".array_col) AS x",
    ] {
        let planned = plan(sql);
        assert!(reads_earlier_item(&planned), "{sql}");
        assert_eq!(column_names(&planned), vec!["x"], "{sql}");
    }
}

#[test]
fn output_columns_follow_postgresql_naming() {
    for (sql, names) in [
        (format!("SELECT x.* FROM unnest_table, unnest({ARRAY}) AS x"), vec!["x"]),
        (format!("SELECT x.* FROM unnest_table, unnest({ARRAY}) AS x(y)"), vec!["y"]),
        (
            format!("SELECT x, x.x FROM unnest_table, unnest({ARRAY}) AS x"),
            vec!["x", "x"],
        ),
        (
            format!(
                "SELECT s.* FROM (SELECT x.x AS x, x.x AS \"x:1\" \
                 FROM unnest_table, unnest({ARRAY}) AS x) s"
            ),
            vec!["x", "x:1"],
        ),
        (
            format!("SELECT u.* FROM unnest_table, unnest({ARRAY}) WITH ORDINALITY AS u"),
            vec!["u", "ordinality"],
        ),
        (
            format!(
                "SELECT u.* FROM unnest_table, unnest({ARRAY}) WITH ORDINALITY AS u(v, n)"
            ),
            vec!["v", "n"],
        ),
        (
            format!(
                "SELECT u.* FROM unnest_table, unnest({ARRAY}) WITH ORDINALITY AS u(v)"
            ),
            vec!["v", "ordinality"],
        ),
        (
            format!("SELECT u.* FROM unnest_table, unnest({ARRAY}, {ARRAY}) AS u"),
            vec!["unnest", "unnest"],
        ),
        (
            format!("SELECT u.* FROM unnest_table, unnest({ARRAY}, {ARRAY}) AS u(p, q)"),
            vec!["p", "q"],
        ),
        (
            format!(
                "SELECT u.* FROM unnest_table, \
                 unnest({ARRAY}, {ARRAY}) WITH ORDINALITY AS u"
            ),
            vec!["unnest", "unnest", "ordinality"],
        ),
        (
            format!(
                "SELECT r.* FROM unnest_table, \
                 ROWS FROM (unnest({ARRAY}), unnest({ARRAY})) WITH ORDINALITY AS r"
            ),
            vec!["unnest", "unnest", "ordinality"],
        ),
        (
            format!("SELECT unnest.* FROM unnest_table, unnest({ARRAY})"),
            vec!["unnest"],
        ),
    ] {
        let plan = plan(&sql);
        assert_eq!(column_names(&plan), names, "{sql}");
    }
}

/// `unnest` of an array of a composite type returns the composite's fields
/// as its columns, as PostgreSQL's does.
#[test]
fn unnest_of_a_composite_array_returns_its_fields() {
    for (sql, names) in [
        (
            "SELECT u.* FROM composite_rows, unnest(composite_rows.points) AS u",
            vec!["x", "y"],
        ),
        (
            "SELECT u.* FROM composite_rows, unnest(composite_rows.points) AS u(a, b)",
            vec!["a", "b"],
        ),
    ] {
        let plan = plan(sql);
        assert_eq!(column_names(&plan), names, "{sql}");
        assert_eq!(plan.schema().field(0).data_type(), &DataType::Int64, "{sql}");
    }
}

/// `TABLE(operand)` over an operand that is no call is a table collection
/// expression: the rows the provider expands the collection into, reading
/// the earlier FROM items as a function's arguments do. Unaliased, the item
/// is named `table`.
#[test]
fn a_table_collection_expression_reads_an_earlier_from_item() {
    for sql in [
        format!("SELECT column_value FROM unnest_table, TABLE({ARRAY})"),
        format!("SELECT \"table\".column_value FROM unnest_table, TABLE({ARRAY})"),
        "SELECT column_value FROM unnest_table AS t, TABLE(t.array_col)".to_string(),
    ] {
        let planned = plan(&sql);
        assert!(reads_earlier_item(&planned), "{sql}:\n{}", planned.display_indent());
        assert_eq!(column_names(&planned), vec!["column_value"], "{sql}");
    }
}

#[test]
fn ordinality_is_a_bigint_column() {
    let plan = plan(&format!(
        "SELECT u.n FROM unnest_table, unnest({ARRAY}) WITH ORDINALITY AS u(v, n)"
    ));
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Int64);
}

#[test]
fn an_alias_column_list_longer_than_the_relation_is_42p10() {
    for (sql, message) in [
        (
            format!("SELECT * FROM unnest_table, unnest({ARRAY}) AS x(y, z)"),
            "table \"x\" has 1 columns available but 2 columns specified",
        ),
        (
            format!(
                "SELECT * FROM unnest_table, unnest({ARRAY}) WITH ORDINALITY AS x(a, b, c)"
            ),
            "table \"x\" has 2 columns available but 3 columns specified",
        ),
        (
            format!("SELECT * FROM unnest_table, unnest({ARRAY}, {ARRAY}) AS u(a, b, c)"),
            "table \"u\" has 2 columns available but 3 columns specified",
        ),
    ] {
        let error = try_plan(&sql).expect_err(&sql);
        let DataFusionError::External(external) = error.find_root() else {
            panic!("{sql}: no SQLSTATE in {error}");
        };
        let refusal = external
            .downcast_ref::<DataFusionSqlStateError>()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}"));
        assert_eq!(refusal.sqlstate, "42P10", "{sql}");
        assert_eq!(refusal.message, message, "{sql}");
    }
}

/// The same function relation planned inside a derived table, a CTE and a
/// set operation keeps its correlation and its column names.
#[test]
fn wrapping_does_not_change_the_function_relation() {
    let base = format!("SELECT x FROM unnest_table, unnest({ARRAY}) AS x");
    for sql in [
        base.clone(),
        format!("SELECT x FROM ({base}) AS s"),
        format!("WITH c AS ({base}) SELECT x FROM c"),
        format!("{base} UNION ALL {base}"),
    ] {
        let plan = plan(&sql);
        assert!(reads_earlier_item(&plan), "{sql}");
        assert_eq!(column_names(&plan), vec!["x"], "{sql}");
    }
}
