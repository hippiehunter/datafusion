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

//! PIVOT and UNPIVOT plan over the relation they rotate. A PIVOT groups by
//! the input columns nothing in the clause reads and filters one aggregate
//! call per (IN value, aggregate); whether a row matches a value, and every
//! computed aggregate argument, is evaluated once per row below the
//! aggregate. An UNPIVOT repeats each input row once per IN entry through an
//! `Unnest`, never through a second read of its input. Output columns are
//! named as Oracle names them, and the clause's own refusals carry Oracle's
//! error numbers.

use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Result, ScalarValue, TableReference,
    sqlstate_datafusion_err,
};
use datafusion_expr::{
    Aggregate, AggregateUDF, BinaryExpr, Expr, LogicalPlan, Operator, ScalarUDF,
    TableSource, WindowUDF,
};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::max_udaf;
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ContextProvider, ExprPlanner, SqlToRel, TypePlanner};
use sqlparser::ast::SetOperator;
use sqlparser::dialect::PostgreSqlDialect;

use crate::{MockContextProvider, MockSessionState, make_udf};

fn mock() -> MockContextProvider {
    let state = MockSessionState::default()
        .with_scalar_function(Arc::new(make_udf(
            "upper",
            vec![DataType::Utf8],
            DataType::Utf8,
        )))
        .with_aggregate_function(sum_udaf())
        .with_aggregate_function(count_udaf())
        .with_aggregate_function(max_udaf());
    MockContextProvider { state }
}

fn plan_in<S: ContextProvider>(sql: &str, context: &S) -> Result<LogicalPlan> {
    let mut statements = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    let statement = statements.pop_front().expect("one statement");
    SqlToRel::new(context).statement_to_plan(statement)
}

fn plan(sql: &str) -> Result<LogicalPlan> {
    plan_in(sql, &mock())
}

/// The mock provider, typing the columns of a set operation's inputs by the
/// one rule the tests read: inputs whose column types differ are refused
/// with Oracle's ORA-01790.
struct SetOperationTyping(MockContextProvider);

impl ContextProvider for SetOperationTyping {
    fn plan_set_operation_inputs(
        &self,
        _op: SetOperator,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> Result<(LogicalPlan, LogicalPlan)> {
        let types = |plan: &LogicalPlan| {
            plan.schema()
                .fields()
                .iter()
                .map(|field| field.data_type().clone())
                .collect::<Vec<_>>()
        };
        if types(&left) != types(&right) {
            return Err(sqlstate_datafusion_err(
                "42804",
                "ORA-01790: expression must have same datatype as corresponding \
                 expression",
            ));
        }
        Ok((left, right))
    }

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

    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        self.0.get_expr_planners()
    }

    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        self.0.get_type_planner()
    }
}

fn planned(sql: &str) -> LogicalPlan {
    plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(sql: &str) -> DataFusionSqlStateError {
    let error = plan(sql).expect_err(sql);
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .cloned()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}")),
        _ => panic!("{sql}: no SQLSTATE in {error}"),
    }
}

fn output_names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

/// Every node of the plan `pick` selects, outermost first.
fn nodes(plan: &LogicalPlan, pick: fn(&LogicalPlan) -> bool) -> Vec<LogicalPlan> {
    let mut found = Vec::new();
    plan.apply(|node| {
        if pick(node) {
            found.push(node.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    found
}

fn table_scans(plan: &LogicalPlan) -> usize {
    nodes(plan, |node| matches!(node, LogicalPlan::TableScan(_))).len()
}

/// How many times an expression `pick` selects occurs in the plan.
fn expression_count(plan: &LogicalPlan, pick: fn(&Expr) -> bool) -> usize {
    let mut count = 0;
    plan.apply(|node| {
        for expr in node.expressions() {
            expr.apply(|expr| {
                if pick(expr) {
                    count += 1;
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    count
}

/// The aggregate under the pivot's naming projection.
fn pivot_aggregate(plan: &LogicalPlan) -> Aggregate {
    match nodes(plan, |node| matches!(node, LogicalPlan::Aggregate(_))).as_slice() {
        [LogicalPlan::Aggregate(aggregate)] => aggregate.clone(),
        other => panic!("expected one aggregate, found {}", other.len()),
    }
}

/// The comparisons the pivot evaluates per row below its aggregate.
fn match_operators(plan: &LogicalPlan) -> Vec<Operator> {
    let aggregate = pivot_aggregate(plan);
    let LogicalPlan::Projection(row) = aggregate.input.as_ref() else {
        panic!("expected the per-row projection under the aggregate");
    };
    row.expr
        .iter()
        .filter_map(|expr| match expr {
            Expr::Alias(alias) => match alias.expr.as_ref() {
                Expr::BinaryExpr(BinaryExpr { op, .. }) => Some(*op),
                _ => None,
            },
            _ => None,
        })
        .collect()
}

#[test]
fn pivot_groups_by_unread_columns_and_names_value_major() {
    let plan = planned(
        "SELECT * FROM (SELECT state, age, salary FROM person) \
         PIVOT (SUM(salary) AS s, COUNT(*) AS n FOR state IN ('CA' AS ca, 'NY')) AS p",
    );
    assert_eq!(
        output_names(&plan),
        ["age", "ca_s", "ca_n", "'NY'_s", "'NY'_n"]
    );
    let aggregate = pivot_aggregate(&plan);
    assert_eq!(aggregate.group_expr.len(), 1);
    assert_eq!(aggregate.aggr_expr.len(), 4);
    for call in &aggregate.aggr_expr {
        let Expr::Alias(alias) = call else {
            panic!("expected a named aggregate call, got {call}");
        };
        let Expr::AggregateFunction(function) = alias.expr.as_ref() else {
            panic!("expected an aggregate call, got {call}");
        };
        assert!(
            matches!(function.params.filter.as_deref(), Some(Expr::Column(_))),
            "{call}"
        );
    }
    // One comparison per IN value, not per (value, aggregate).
    assert_eq!(match_operators(&plan), [Operator::Eq, Operator::Eq]);
    assert_eq!(table_scans(&plan), 1);
}

#[test]
fn pivot_computes_each_aggregate_argument_once_per_row() {
    let plan = planned(
        "SELECT * FROM (SELECT id, state, age, salary FROM person) \
         PIVOT (SUM(salary * age) AS s, MAX(salary * age) AS m \
         FOR state IN ('CA' AS ca, 'NY' AS ny))",
    );
    assert_eq!(output_names(&plan), ["id", "ca_s", "ca_m", "ny_s", "ny_m"]);
    let multiplications = expression_count(&plan, |expr| {
        matches!(
            expr,
            Expr::BinaryExpr(BinaryExpr {
                op: Operator::Multiply,
                ..
            })
        )
    });
    assert_eq!(multiplications, 1, "{}", plan.display_indent());
    for call in &pivot_aggregate(&plan).aggr_expr {
        let Expr::Alias(alias) = call else {
            panic!("expected a named aggregate call, got {call}");
        };
        let Expr::AggregateFunction(function) = alias.expr.as_ref() else {
            panic!("expected an aggregate call, got {call}");
        };
        assert!(
            matches!(function.params.args.as_slice(), [Expr::Column(_)]),
            "{call}"
        );
    }
}

#[test]
fn pivot_matches_null_values_only_without_grouping_columns() {
    let ungrouped = planned(
        "SELECT * FROM (SELECT state, salary FROM person) \
         PIVOT (SUM(salary) FOR state IN (NULL AS n, 'CA' AS ca))",
    );
    assert_eq!(
        match_operators(&ungrouped),
        [Operator::IsNotDistinctFrom, Operator::IsNotDistinctFrom]
    );
    let grouped = planned(
        "SELECT * FROM (SELECT age, state, salary FROM person) \
         PIVOT (SUM(salary) FOR state IN (NULL AS n, 'CA' AS ca))",
    );
    assert_eq!(match_operators(&grouped), [Operator::Eq, Operator::Eq]);
}

/// Each IN value is converted to the type of its FOR column before the two
/// are compared, as Oracle converts it.
#[test]
fn pivot_values_take_the_type_of_their_for_column() {
    for (sql, for_type) in [
        (
            "SELECT * FROM (SELECT id, age, salary FROM person) \
             PIVOT (SUM(salary) FOR age IN ('1' AS a, 2 AS b))",
            DataType::Int32,
        ),
        (
            "SELECT * FROM (SELECT id, state, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN (1 AS a, 'CA' AS b))",
            DataType::Utf8,
        ),
    ] {
        let plan = planned(sql);
        let aggregate = pivot_aggregate(&plan);
        let LogicalPlan::Projection(row) = aggregate.input.as_ref() else {
            panic!("{sql}: expected the per-row projection under the aggregate");
        };
        let values = row
            .expr
            .iter()
            .filter_map(|expr| match expr {
                Expr::Alias(alias) => match alias.expr.as_ref() {
                    Expr::BinaryExpr(BinaryExpr { right, .. }) => Some(right.as_ref()),
                    _ => None,
                },
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(values.len(), 2, "{sql}");
        for value in values {
            assert!(
                matches!(value, Expr::Cast(cast) if cast.field.data_type() == &for_type),
                "{sql}: {value}"
            );
        }
    }
}

#[test]
fn pivot_names_unaliased_values_as_written() {
    let plan = planned(
        "SELECT * FROM (SELECT state, first_name, salary FROM person) \
         PIVOT (SUM(salary) AS t FOR (state, first_name) IN (('CA', 'x'), ('NY', 'y') AS b))",
    );
    assert_eq!(output_names(&plan), ["'CA'_'x'_t", "b_t"]);
    let plan = planned(
        "SELECT * FROM (SELECT age, salary FROM person) \
         PIVOT (SUM(salary) FOR age IN (-1, 2.50, 'O''x'))",
    );
    assert_eq!(output_names(&plan), ["(-1)", "2.50", "'O''x'"]);
}

#[test]
fn pivot_result_is_named_only_by_its_own_alias() {
    let aliased = planned(
        "SELECT p.ca FROM person PIVOT (SUM(salary) FOR state IN ('CA' AS ca)) p",
    );
    assert_eq!(output_names(&aliased), ["ca"]);
    assert!(
        plan(
            "SELECT person.age FROM person PIVOT (SUM(salary) FOR state IN ('CA' AS ca))"
        )
        .is_err()
    );
}

#[test]
fn pivot_refusals_carry_oracle_numbers() {
    for (sql, sqlstate, number) in [
        (
            "SELECT * FROM (SELECT state, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN ('CA', 'CA'))",
            "42701",
            "ORA-56907",
        ),
        (
            "SELECT * FROM (SELECT age, state, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN ('CA' AS age))",
            "42701",
            "ORA-56907",
        ),
        (
            "SELECT * FROM (SELECT state, salary FROM person) \
             PIVOT (SUM(salary), MAX(salary) FOR state IN ('CA' AS ca))",
            "42701",
            "ORA-56907",
        ),
        (
            "SELECT * FROM (SELECT state, age FROM person) \
             PIVOT (UPPER(state) FOR age IN (1))",
            "42803",
            "ORA-56902",
        ),
        (
            "SELECT * FROM (SELECT state, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN ($1 AS a))",
            "42601",
            "ORA-56900",
        ),
        (
            "SELECT * FROM (SELECT state, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN ('CA' AS 'x'))",
            "42601",
            "ORA-00931",
        ),
        (
            "SELECT * FROM (SELECT state, first_name, salary FROM person) \
             PIVOT (SUM(salary) FOR state IN (first_name AS a))",
            "42601",
            "ORA-56901",
        ),
    ] {
        let refusal = refused(sql);
        assert_eq!(refusal.sqlstate, sqlstate, "{sql}: {}", refusal.message);
        assert!(
            refusal.message.contains(number),
            "{sql}: {}",
            refusal.message
        );
    }
    let arity = refused(
        "SELECT * FROM (SELECT state, age, salary FROM person) \
         PIVOT (SUM(salary) FOR (state, age) IN ('CA'))",
    );
    assert_eq!(arity.sqlstate, "42601");
}

#[test]
fn unpivot_repeats_each_input_row_through_one_unnest() {
    let sql = "SELECT * FROM (SELECT id, age, age AS age2, state FROM person) \
               UNPIVOT (v FOR k IN (age AS 'a', age2 AS 'b'))";
    let plan = planned(sql);
    assert_eq!(output_names(&plan), ["id", "state", "k", "v"]);
    assert_eq!(table_scans(&plan), 1);
    assert_eq!(
        nodes(&plan, |node| matches!(node, LogicalPlan::Unnest(_))).len(),
        1
    );
    let filters = nodes(&plan, |node| matches!(node, LogicalPlan::Filter(_)));
    let [LogicalPlan::Filter(filter)] = filters.as_slice() else {
        panic!("EXCLUDE NULLS filters once: {}", plan.display_indent());
    };
    assert!(
        matches!(&filter.predicate, Expr::IsNotNull(column) if matches!(column.as_ref(), Expr::Column(_))),
        "{}",
        filter.predicate
    );

    let included = planned(
        "SELECT * FROM (SELECT id, age, age AS age2, state FROM person) \
         UNPIVOT INCLUDE NULLS (v FOR k IN (age AS 'a', age2 AS 'b'))",
    );
    assert!(nodes(&included, |node| matches!(node, LogicalPlan::Filter(_))).is_empty());
}

/// Each UNPIVOT measure is typed as the dialect types a column of a set
/// operation's inputs, one input per IN entry: a measure whose columns the
/// set operation refuses (Oracle's ORA-01790) is refused.
#[test]
fn unpivot_measures_are_typed_as_set_operation_columns() {
    let context = SetOperationTyping(mock());
    let sql = "SELECT * FROM (SELECT id, age, salary FROM person) \
               UNPIVOT (v FOR k IN (age, salary))";
    let error = plan_in(sql, &context).expect_err(sql);
    assert!(error.to_string().contains("ORA-01790"), "{sql}: {error}");
    let sql = "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
               UNPIVOT (v FOR k IN (age AS 'a', age2 AS 'b'))";
    let plan = plan_in(sql, &context).unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(output_names(&plan), ["id", "k", "v"]);
}

/// Each UNPIVOT FOR column's labels are typed as the measures are, as a
/// column of a set operation's inputs, one input per IN entry: labels the
/// set operation refuses together (Oracle's ORA-01790, not ORA-00932) are
/// refused.
#[test]
fn unpivot_labels_are_typed_as_set_operation_columns() {
    let context = SetOperationTyping(mock());
    let sql = "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
               UNPIVOT (v FOR k IN (age AS 1, age2 AS 'b'))";
    let error = plan_in(sql, &context).expect_err(sql);
    assert!(error.to_string().contains("ORA-01790"), "{sql}: {error}");
    let sql = "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
               UNPIVOT (v FOR (k1, k2) IN (age AS ('x', 1), age2 AS ('y', 2)))";
    let plan = plan_in(sql, &context).unwrap_or_else(|error| panic!("{sql}: {error}"));
    assert_eq!(output_names(&plan), ["id", "k1", "k2", "v"]);
}

#[test]
fn unpivot_labels_unaliased_entries_with_their_column_names() {
    let plan = planned(
        "SELECT * FROM (SELECT id, age, salary, age AS a2, salary AS s2 FROM person) \
         UNPIVOT ((x, y) FOR k IN ((age, salary), (a2, s2)))",
    );
    assert_eq!(output_names(&plan), ["id", "k", "x", "y"]);
    let projections = nodes(&plan, |node| matches!(node, LogicalPlan::Projection(_)));
    let labels = projections
        .iter()
        .find_map(|node| {
            let LogicalPlan::Projection(projection) = node else {
                return None;
            };
            projection.expr.iter().find_map(|expr| match expr {
                Expr::Alias(alias) if alias.name == "k" => match alias.expr.as_ref() {
                    Expr::Case(case) => Some(
                        case.when_then_expr
                            .iter()
                            .map(|(_, then)| match then.as_ref() {
                                Expr::Literal(ScalarValue::Utf8(Some(label)), _) => {
                                    label.clone()
                                }
                                other => panic!("expected a label literal, got {other}"),
                            })
                            .collect::<Vec<_>>(),
                    ),
                    _ => None,
                },
                _ => None,
            })
        })
        .expect("the label column");
    assert_eq!(labels, ["age_salary", "a2_s2"]);
}

/// A label is any constant, a bind included (Oracle takes `a AS :b`), typed
/// as the entries' labels
/// together; `FOR (k1, k2)` names one label column per tuple element.
#[test]
fn unpivot_labels_are_constant_expressions_over_one_or_several_columns() {
    let numbers = planned(
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR k IN (age AS 1, age2 AS 2))",
    );
    assert_eq!(output_names(&numbers), ["id", "k", "v"]);
    assert_eq!(
        numbers.schema().field_with_unqualified_name("k").unwrap().data_type(),
        &DataType::Int64
    );

    let tuples = planned(
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR (k1, k2) IN (age AS ('x', 1), age2 AS ('y', 2)))",
    );
    assert_eq!(output_names(&tuples), ["id", "k1", "k2", "v"]);
    assert_eq!(table_scans(&tuples), 1);

    let bound = planned(
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR k IN (age AS CAST($1 AS VARCHAR), age2 AS 'b'))",
    );
    assert_eq!(output_names(&bound), ["id", "k", "v"]);
    assert_eq!(
        expression_count(&bound, |expr| matches!(expr, Expr::Placeholder(_))),
        1
    );

    for sql in [
        // A label tuple of another arity than the label columns.
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR (k1, k2) IN (age AS ('x', 1), age2 AS 'y'))",
        // Several label columns leave no entry its column-name label.
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR (k1, k2) IN (age AS ('x', 1), age2))",
    ] {
        assert_eq!(refused(sql).sqlstate, "42601", "{sql}");
    }
    let reads_a_row = refused(
        "SELECT * FROM (SELECT id, age, age AS age2 FROM person) \
         UNPIVOT (v FOR k IN (age AS (age2 + 1), age2 AS 2))",
    );
    assert!(
        reads_a_row.message.contains("ORA-56901"),
        "{}",
        reads_a_row.message
    );
}

#[test]
fn unpivot_refusals_carry_oracle_numbers() {
    for (sql, sqlstate, number) in [
        (
            "SELECT * FROM (SELECT id, age, salary FROM person) \
             UNPIVOT (id FOR k IN (age, salary))",
            "42702",
            "ORA-00918",
        ),
        (
            "SELECT * FROM (SELECT id, age, salary FROM person) \
             UNPIVOT (v FOR id IN (age, salary))",
            "42702",
            "ORA-00918",
        ),
        (
            "SELECT * FROM (SELECT id, age, salary FROM person) \
             UNPIVOT (v FOR k IN (age AS x, salary AS y))",
            "42601",
            "ORA-56901",
        ),
        (
            "SELECT * FROM (SELECT id, age, salary FROM person) s \
             UNPIVOT (v FOR k IN (s.age, salary))",
            "42601",
            "ORA-01748",
        ),
        (
            "SELECT * FROM (SELECT state, salary FROM person) s \
             PIVOT (SUM(salary) FOR s.state IN ('CA' AS ca))",
            "42601",
            "ORA-01748",
        ),
    ] {
        let refusal = refused(sql);
        assert_eq!(refusal.sqlstate, sqlstate, "{sql}: {}", refusal.message);
        assert!(
            refusal.message.contains(number),
            "{sql}: {}",
            refusal.message
        );
    }
    for sql in [
        "SELECT * FROM (SELECT id, age, salary FROM person) \
         UNPIVOT (v FOR k IN (age + 1, salary))",
        "SELECT * FROM (SELECT state, salary FROM person) \
         PIVOT (SUM(salary) FOR upper(state) IN ('CA' AS ca))",
    ] {
        assert_eq!(refused(sql).sqlstate, "42601", "{sql}");
    }
}

#[test]
fn pivot_output_feeds_unpivot() {
    let plan = planned(
        "SELECT * FROM (SELECT state, salary FROM person) \
         PIVOT (SUM(salary) AS s FOR state IN ('CA' AS ca, 'NY' AS ny)) \
         UNPIVOT INCLUDE NULLS (v FOR k IN (ca_s, ny_s))",
    );
    assert_eq!(output_names(&plan), ["k", "v"]);
    assert_eq!(table_scans(&plan), 1);
}
