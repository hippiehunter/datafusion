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

//! Oracle's hierarchical query block planned as a `ConnectBy`: which WHERE
//! conjuncts filter its rows and which its output, where each hierarchical
//! operator binds and plans as, and Oracle's errors where a clause does not
//! allow one.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{Result, TableReference};
use datafusion_expr::logical_plan::connect_by::{ConnectBy, HierarchyValue};
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::{AggregateUDF, Expr, LogicalPlan, ScalarUDF, TableSource, WindowUDF};
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::max_udaf;
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ContextProvider, ParserOptions, SqlToRel};
use sqlparser::dialect::OracleDialect;

use crate::{MockContextProvider, MockSessionState};

/// A provider whose dialect has hierarchical queries and ROWNUM, both
/// numbered in a bigint for these plans.
struct OracleHierarchy(MockContextProvider);

impl ContextProvider for OracleHierarchy {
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
        Some(Arc::new(Field::new("rownum", DataType::Int64, false)))
    }

    fn hierarchical_number_field(&self) -> Option<FieldRef> {
        Some(Arc::new(Field::new("number", DataType::Int64, false)))
    }

    fn names_hierarchical_path_function(&self, name: &[String]) -> bool {
        matches!(name, [name] if name == "sys_connect_by_path")
    }
}

fn plan(sql: &str) -> Result<LogicalPlan> {
    let context = OracleHierarchy(MockContextProvider {
        state: MockSessionState::default()
            .with_aggregate_function(count_udaf())
            .with_aggregate_function(max_udaf()),
    });
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, &OracleDialect {})?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

fn planned(sql: &str) -> LogicalPlan {
    plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

fn refused(sql: &str) -> String {
    match plan(sql) {
        Ok(plan) => panic!("{sql} planned:\n{}", plan.display_indent()),
        Err(error) => error.to_string(),
    }
}

/// The hierarchies of the plan and of the subqueries it holds, outermost
/// first.
fn hierarchies(plan: &LogicalPlan) -> Vec<ConnectBy> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        if let Some(hierarchy) = ConnectBy::of(node) {
            found.push(hierarchy.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    found
}

fn hierarchy(sql: &str) -> ConnectBy {
    let found = hierarchies(&planned(sql));
    let [hierarchy] = found.as_slice() else {
        panic!("{sql}: {} hierarchies", found.len());
    };
    hierarchy.clone()
}

/// The filter conditions directly above (`true`) or below (`false`) the
/// plan's hierarchy.
fn filters(plan: &LogicalPlan, above: bool) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply(|node| {
        match node {
            LogicalPlan::Filter(filter)
                if above && ConnectBy::of(filter.input.as_ref()).is_some() =>
            {
                found.push(filter.predicate.to_string());
            }
            _ if !above => {
                if let Some(hierarchy) = ConnectBy::of(node)
                    && let LogicalPlan::Filter(filter) = hierarchy.input()
                {
                    found.push(filter.predicate.to_string());
                }
            }
            _ => {}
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

fn reads_prior(expr: &Expr) -> bool {
    expr.exists(|node| Ok(matches!(HierarchyValue::of(node), Some(HierarchyValue::Prior(_)))))
        .expect("walk the expression")
}

#[test]
fn prior_binds_to_the_parent_row_by_scope_on_either_side() {
    let parent_left = hierarchy(
        "SELECT j1_id FROM j1 START WITH j1_id = 1 CONNECT BY PRIOR j1_id = j1_id - 1",
    );
    assert_eq!(
        parent_left
            .spec()
            .prior
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        vec!["j1.j1_id"]
    );
    assert!(reads_prior(&parent_left.spec().condition));
    assert_eq!(
        parent_left.spec().start_with.as_ref().map(ToString::to_string),
        Some("j1.j1_id = Int64(1)".to_string())
    );
    // PRIOR on the right side, through an alias, in a non-equality, and
    // over an expression: the same scope rule.
    for sql in [
        "SELECT j1_id FROM j1 CONNECT BY j1_id - 1 = PRIOR j1_id",
        "SELECT t.j1_id FROM j1 t START WITH t.j1_id = 1 CONNECT BY PRIOR t.j1_id < t.j1_id",
        "SELECT \"J\".j1_id FROM j1 \"J\" CONNECT BY PRIOR (\"J\".j1_id + 1) = \"J\".j1_id",
    ] {
        let found = hierarchy(sql);
        assert_eq!(found.spec().prior.len(), 1, "{sql}");
        assert!(reads_prior(&found.spec().condition), "{sql}");
    }
}

#[test]
fn a_condition_without_prior_generates_rows() {
    let generator = hierarchy("SELECT LEVEL FROM j1 CONNECT BY LEVEL <= 3");
    assert!(generator.spec().prior.is_empty());
    assert!(generator.spec().start_with.is_none());
    assert!(!reads_prior(&generator.spec().condition));
    // LEVEL is one value wherever it is written: the hierarchy's
    // column in WHERE, ORDER BY and the select list.
    let plan = planned("SELECT LEVEL * 2 FROM j1 WHERE LEVEL > 1 CONNECT BY LEVEL <= 4 ORDER BY LEVEL DESC");
    assert_eq!(filters(&plan, true), vec!["__connect_by_level > Int64(1)"]);
}

#[test]
fn where_conjuncts_joining_two_relations_filter_the_rows_before_the_hierarchy() {
    let plan = planned(
        "SELECT j1_id FROM j1, j2 WHERE j1_id = j2_id AND j2_string = 'x' AND j1_id <= j2_id + 5 \
         START WITH j1_id = 1 CONNECT BY PRIOR j1_id = j1_id - 1",
    );
    assert_eq!(
        filters(&plan, false),
        vec!["j1.j1_id = j2.j2_id AND j1.j1_id <= j2.j2_id + Int64(5)"]
    );
    assert_eq!(filters(&plan, true), vec!["j2.j2_string = Utf8(\"x\")"]);
}

#[test]
fn the_select_list_reads_the_hierarchy_values_and_a_wildcard_does_not() {
    let plan = planned(
        "SELECT j1_id, LEVEL, PRIOR j1_string p, CONNECT_BY_ROOT j1_string r, \
         SYS_CONNECT_BY_PATH(j1_string, '/') path, CONNECT_BY_ISLEAF \
         FROM j1 START WITH j1_id = 1 CONNECT BY PRIOR j1_id = j1_id - 1",
    );
    // An unaliased pseudocolumn names its output column as written, folded
    // as the dialect folds identifiers.
    assert_eq!(
        output_names(&plan),
        vec!["j1_id", "level", "p", "r", "path", "connect_by_isleaf"]
    );
    let [found] = hierarchies(&plan).try_into().expect("one hierarchy");
    // The select list's PRIOR operand is the condition's.
    assert_eq!(found.spec().prior.len(), 2);
    assert_eq!(found.spec().roots.len(), 1);
    assert_eq!(found.spec().paths.len(), 1);
    assert_eq!(found.spec().paths[0].separator, "/");
    let star = planned("SELECT * FROM j1 START WITH j1_id = 1 CONNECT BY PRIOR j1_id = j1_id - 1");
    assert_eq!(output_names(&star), vec!["j1_id", "j1_string"]);
}

#[test]
fn rownum_in_connect_by_makes_the_hierarchy_number_its_rows() {
    // The WHERE clause decides the counted rows.
    let plan = planned("SELECT ROWNUM, LEVEL FROM j1 WHERE j1_id > 1 CONNECT BY ROWNUM <= 4");
    let [found] = hierarchies(&plan).try_into().expect("one hierarchy");
    let numbering = found.spec().numbering.clone().expect("numbered");
    assert_eq!(
        numbering.admit.map(|admit| admit.to_string()),
        Some("j1.j1_id > Int64(1)".to_string())
    );
    let mut counters = 0;
    plan.apply_with_subqueries(|node| {
        counters += usize::from(RowCounter::of(node).is_some());
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walk the plan");
    assert_eq!(counters, 0);
    // ROWNUM only in WHERE: the block's counter numbers the hierarchy's rows.
    let plan = planned("SELECT j1_id FROM j1 WHERE ROWNUM <= 2 START WITH j1_id = 1 CONNECT BY PRIOR j1_id = j1_id - 1");
    let [found] = hierarchies(&plan).try_into().expect("one hierarchy");
    assert!(found.spec().numbering.is_none());
    assert!(matches!(&plan, LogicalPlan::Projection(projection)
        if RowCounter::of(projection.input.as_ref()).is_some()));
}

#[test]
fn a_subquery_of_start_with_is_computed_beneath_the_hierarchy() {
    let found = hierarchy(
        "SELECT j1_id FROM j1 START WITH j1_id = (SELECT MAX(j2_id) FROM j2) CONNECT BY PRIOR j1_id = j1_id - 1",
    );
    assert_eq!(
        found.spec().start_with.as_ref().map(ToString::to_string),
        Some("j1.j1_id = __connect_by_operand_0".to_string())
    );
    assert!(matches!(found.input(), LogicalPlan::Projection(_)));
}

#[test]
fn oracle_refuses_an_operator_where_its_clause_does_not_allow_it() {
    for (sql, error) in [
        ("SELECT LEVEL FROM j1", "ORA-01788"),
        ("SELECT j1_id FROM j1 START WITH PRIOR j1_id IS NULL CONNECT BY PRIOR j1_id = j1_id", "ORA-00976"),
        ("SELECT PRIOR LEVEL FROM j1 CONNECT BY PRIOR j1_id = j1_id", "ORA-00976"),
        ("SELECT j1_id FROM j1 CONNECT BY PRIOR j1_id = j1_id AND CONNECT_BY_ISLEAF = 0", "ORA-00976"),
        ("SELECT j1_id FROM j1 START WITH CONNECT_BY_ROOT j1_id = 1 CONNECT BY PRIOR j1_id = j1_id", "ORA-30007"),
        ("SELECT CONNECT_BY_ISCYCLE FROM j1 CONNECT BY PRIOR j1_id = j1_id", "ORA-30930"),
        ("SELECT j1_id FROM j1 WHERE SYS_CONNECT_BY_PATH(j1_string, '/') IS NULL CONNECT BY PRIOR j1_id = j1_id", "ORA-30002"),
        // SYS_CONNECT_BY_PATH is no grouping key, whether or not the select
        // list writes it too.
        (
            "SELECT COUNT(*) FROM j1 CONNECT BY PRIOR j1_id = j1_id \
             GROUP BY SYS_CONNECT_BY_PATH(j1_string, '/')",
            "ORA-30002",
        ),
        (
            "SELECT SYS_CONNECT_BY_PATH(j1_string, '/') p FROM j1 \
             CONNECT BY PRIOR j1_id = j1_id GROUP BY SYS_CONNECT_BY_PATH(j1_string, '/')",
            "ORA-30002",
        ),
        ("SELECT SYS_CONNECT_BY_PATH(j1_string, NULL) FROM j1 CONNECT BY PRIOR j1_id = j1_id", "ORA-30003"),
        ("SELECT SYS_CONNECT_BY_PATH(j1_string, '') FROM j1 CONNECT BY PRIOR j1_id = j1_id", "ORA-30003"),
        ("SELECT j1_id FROM j1 ORDER SIBLINGS BY j1_id", "ORA-30929"),
        ("SELECT COUNT(*) FROM j1 CONNECT BY PRIOR j1_id = j1_id GROUP BY j1_id ORDER SIBLINGS BY 1", "ORA-30929"),
        ("SELECT j1_id, LEVEL lv FROM j1 CONNECT BY PRIOR j1_id = j1_id ORDER SIBLINGS BY lv", "ORA-00976"),
        // LEVEL binds to its own query level.
        ("SELECT j1_id, (SELECT LEVEL FROM j2) FROM j1 CONNECT BY PRIOR j1_id = j1_id", "ORA-01788"),
    ] {
        let message = refused(sql);
        assert!(message.contains(error), "{sql}: {message}");
    }
}

#[test]
fn a_hierarchy_reading_an_enclosing_row_reads_it_as_an_outer_reference() {
    // START WITH and the CONNECT BY condition
    // read the enclosing row; decorrelation partitions the hierarchy by it.
    let plan = planned(
        "SELECT j1_id, (SELECT COUNT(*) FROM j2 START WITH j2_id = j1.j1_id \
         CONNECT BY PRIOR j2_id = j2_id - 1 AND LEVEL <= j1.j1_id) FROM j1",
    );
    let [found] = hierarchies(&plan).try_into().expect("one hierarchy");
    assert!(found.spec().start_with.as_ref().is_some_and(Expr::contains_outer));
    assert!(found.spec().condition.contains_outer());
    assert!(found.spec().partition_by.is_empty());
}

#[test]
fn order_siblings_by_names_select_list_items_by_position_and_alias() {
    let by_position = hierarchy(
        "SELECT j1_string s, j1_id FROM j1 CONNECT BY PRIOR j1_id = j1_id - 1 ORDER SIBLINGS BY 2 DESC, s",
    );
    let keys: Vec<String> = by_position
        .spec()
        .siblings
        .iter()
        .map(ToString::to_string)
        .collect();
    assert_eq!(keys, vec!["j1.j1_id DESC NULLS FIRST", "j1.j1_string ASC NULLS LAST"]);
}

/// An aggregate in the select list makes the block one row, which has no
/// siblings to order: a key naming that item orders nothing, while an
/// aggregate written as the key itself is not allowed there.
#[test]
fn order_siblings_by_an_aggregate_item_orders_nothing() {
    let counted = hierarchy(
        "SELECT COUNT(*) c FROM j1 CONNECT BY PRIOR j1_id = j1_id - 1 ORDER SIBLINGS BY 1, c",
    );
    assert!(counted.spec().siblings.is_empty());
    let message = refused(
        "SELECT COUNT(*) FROM j1 CONNECT BY PRIOR j1_id = j1_id - 1 ORDER SIBLINGS BY COUNT(*)",
    );
    assert!(message.contains("ORA-00934"), "{message}");
}
