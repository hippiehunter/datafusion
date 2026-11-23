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

//! A data-modifying statement in WITH is planned once, as a write the
//! statement holding the list completes: every reference to the item reads
//! that one write's `RETURNING` rows, an item nothing reads is still a write
//! of the statement, and the statement's result is its own. Such an item is
//! allowed only in the WITH list the statement carries itself.

use std::collections::BTreeMap;

use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{DataFusionError, DataFusionSqlStateError, Result};
use datafusion_expr::LogicalPlan;
use datafusion_expr::logical_plan::data_modifying_with::{
    DmlCteProducerNode, StatementCompletionNode, dml_cte_identity,
};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ParserOptions, SqlToRel};
use sqlparser::dialect::PostgreSqlDialect;

use crate::{MockContextProvider, MockSessionState};

fn plan(sql: &str) -> Result<LogicalPlan> {
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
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

/// The statement completion at the root of `plan`.
fn completion(sql: &str, plan: &LogicalPlan) -> StatementCompletionNode {
    let LogicalPlan::Extension(extension) = plan else {
        panic!("{sql}: the statement holding writes planned as {plan}");
    };
    extension
        .node
        .as_any()
        .downcast_ref::<StatementCompletionNode>()
        .unwrap_or_else(|| panic!("{sql}: no statement completion at the root"))
        .clone()
}

/// How many copies of each write the plan holds, by identity, subqueries
/// included.
fn producer_copies(plan: &LogicalPlan) -> BTreeMap<usize, usize> {
    let mut copies = BTreeMap::new();
    plan.apply_with_subqueries(|node| {
        if let Some(identity) = dml_cte_identity(node) {
            *copies.entry(identity).or_insert(0) += 1;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking a plan does not fail");
    copies
}

/// The writes a statement completion holds, each the one declaration of its
/// identity.
fn completed_writes(sql: &str, completion: &StatementCompletionNode) -> Vec<usize> {
    completion
        .effects()
        .iter()
        .map(|effect| {
            let mut identity = None;
            effect
                .apply(|node| {
                    identity = dml_cte_identity(node);
                    Ok(if identity.is_some() {
                        TreeNodeRecursion::Stop
                    } else {
                        TreeNodeRecursion::Continue
                    })
                })
                .expect("walking a plan does not fail");
            identity.unwrap_or_else(|| panic!("{sql}: an effect that is no write"))
        })
        .collect()
}

#[test]
fn one_write_however_many_references() {
    for (references, consumer) in [
        (0, "SELECT 42"),
        (1, "SELECT j1_id FROM changed"),
        (2, "SELECT a.j1_id FROM changed a, changed b"),
        (3, "SELECT (SELECT count(*) FROM changed), a.j1_id FROM changed a, changed b"),
    ] {
        for write in [
            "INSERT INTO j1 VALUES (5, 'e') RETURNING j1_id",
            "UPDATE j1 SET j1_string = 'x' RETURNING j1_id",
            "DELETE FROM j1 WHERE j1_id = 2 RETURNING j1_id",
        ] {
            let sql = format!("WITH changed AS ({write}) {consumer}");
            let plan = planned(&sql);
            let completion = completion(&sql, &plan);
            assert_eq!(completed_writes(&sql, &completion), vec![0], "{sql}");
            // The completion's own copy, and one per reference.
            assert_eq!(
                producer_copies(&plan),
                BTreeMap::from([(0, references + 1)]),
                "{sql}"
            );
            assert_eq!(
                completion.result().schema(),
                plan.schema(),
                "{sql}: the statement's rows are its result's"
            );
        }
    }
}

#[test]
fn an_unread_write_without_returning_is_still_the_statements() {
    for sql in [
        "WITH changed AS (INSERT INTO j1 VALUES (5, 'e')) SELECT 42",
        "WITH changed AS (DELETE FROM j1) SELECT 1 LIMIT 0",
        "WITH changed AS (UPDATE j1 SET j1_id = 1) SELECT 1 WHERE false",
    ] {
        let plan = planned(sql);
        let completion = completion(sql, &plan);
        assert_eq!(completed_writes(sql, &completion), vec![0], "{sql}");
    }
}

#[test]
fn several_writes_keep_their_declarations_and_read_each_other() {
    let sql = "WITH a AS (DELETE FROM j1 WHERE j1_id = 1 RETURNING j1_id, j1_string), \
               s AS (SELECT j1_id FROM a), \
               b AS (INSERT INTO j2 SELECT j1_id, j1_string FROM a RETURNING *) \
               SELECT b.* FROM b, s";
    let plan = planned(sql);
    let completion = completion(sql, &plan);
    // Identities are the items' positions in the list.
    assert_eq!(completed_writes(sql, &completion), vec![0, 2], "{sql}");
    let copies = producer_copies(&plan);
    assert_eq!(copies.len(), 2, "{sql}: {copies:?}");
    assert!(copies[&0] >= 3, "{sql}: a is read by s, by b, and completed");
}

#[test]
fn a_write_feeds_the_statements_own_insert() {
    let sql = "WITH moved AS (DELETE FROM j1 WHERE j1_id = 1 RETURNING j1_id, j1_string) \
               INSERT INTO j2 SELECT j1_id, j1_string FROM moved";
    let plan = planned(sql);
    let completion = completion(sql, &plan);
    assert!(
        matches!(completion.result(), LogicalPlan::Dml(_)),
        "{sql}: the statement's result is its own write"
    );
    assert_eq!(completed_writes(sql, &completion), vec![0], "{sql}");
}

#[test]
fn a_merge_item_is_a_write_of_the_statement() {
    let sql = "WITH m AS (MERGE INTO j1 USING j2 ON j1.j1_id = j2.j2_id \
               WHEN MATCHED THEN DELETE RETURNING j1.j1_id) SELECT * FROM m";
    let plan = planned(sql);
    let completion = completion(sql, &plan);
    assert_eq!(completed_writes(sql, &completion), vec![0], "{sql}");
    // The effect is the write under the item's name.
    let mut producer = None;
    completion.effects()[0]
        .apply(|node| {
            if let LogicalPlan::Extension(extension) = node
                && let Some(found) = extension.node.as_any().downcast_ref::<DmlCteProducerNode>()
            {
                producer = Some(found.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking a plan does not fail");
    let producer = producer.expect("the MERGE write");
    assert!(matches!(producer.input(), LogicalPlan::Merge(_)), "{sql}");
    assert!(producer.has_returning(), "{sql}");
}

/// FACTS: astrm/ora/LANE_K/07_dml_cte.out D1-D4, D7, D9, D10, D12.
#[test]
fn a_write_only_in_the_statements_own_list() {
    let top_level = "WITH clause containing a data-modifying statement must be at the top level";
    for sql in [
        "SELECT * FROM (WITH x AS (INSERT INTO j1 VALUES (1, 'a') RETURNING j1_id) SELECT j1_id FROM x) s",
        "SELECT (WITH x AS (INSERT INTO j1 VALUES (1, 'a') RETURNING j1_id) SELECT j1_id FROM x)",
        "WITH outer_q AS (WITH x AS (INSERT INTO j1 VALUES (1, 'a') RETURNING j1_id) SELECT j1_id FROM x) SELECT * FROM outer_q",
        "INSERT INTO j2 WITH x AS (DELETE FROM j1 WHERE j1_id = 1 RETURNING j1_id, j1_string) SELECT j1_id, j1_string FROM x",
        "SELECT 1 UNION ALL (WITH x AS (INSERT INTO j1 VALUES (9, 'i') RETURNING j1_id) SELECT j1_id FROM x)",
        "WITH a AS (INSERT INTO j2 WITH x AS (DELETE FROM j1 RETURNING *) SELECT * FROM x RETURNING *) SELECT 1",
        "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL (WITH d AS (DELETE FROM j1 RETURNING j1_id) SELECT n + 1 FROM r, d)) SELECT * FROM r",
    ] {
        let error = refused(sql);
        assert_eq!((error.sqlstate.as_str(), error.message.as_str()), ("0A000", top_level), "{sql}");
    }
    let error = refused(
        "WITH RECURSIVE x AS (INSERT INTO j1 SELECT j1_id + 1, j1_string FROM x RETURNING *) SELECT * FROM x",
    );
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("42P19", "recursive query \"x\" must not contain data-modifying statements")
    );
    // RECURSIVE without a self-reference is a write as any other.
    let sql = "WITH RECURSIVE x AS (INSERT INTO j1 VALUES (50, 'x') RETURNING j1_id), \
               r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) \
               SELECT (SELECT count(*) FROM x), (SELECT count(*) FROM r)";
    let plan = planned(sql);
    assert_eq!(completed_writes(sql, &completion(sql, &plan)), vec![0]);
    let error = refused("CREATE VIEW vv AS WITH x AS (INSERT INTO j1 VALUES (9, 'i') RETURNING j1_id) SELECT j1_id FROM x");
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("0A000", "views must not contain data-modifying statements in WITH")
    );
    let error = refused("WITH x(a, b, c) AS (INSERT INTO j1 VALUES (64, 'f') RETURNING j1_id, j1_string) SELECT * FROM x");
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("42P10", "WITH query \"x\" has 2 columns available but 3 columns specified")
    );
    let error = refused("WITH x(a) AS (INSERT INTO j1 VALUES (64, 'f')) SELECT 1");
    assert_eq!(
        (error.sqlstate.as_str(), error.message.as_str()),
        ("42P10", "WITH query \"x\" has 0 columns available but 1 columns specified")
    );
}

/// A reference to a write without a `RETURNING` list reads no rows,
/// whatever the reference asks of it; a nested list may shadow the name.
/// FACTS: astrm/ora/LANE_K/07_dml_cte.out D8, E (MERGE).
#[test]
fn a_write_without_returning_cannot_be_read() {
    for write in [
        "INSERT INTO j1 VALUES (1, 'a')",
        "UPDATE j1 SET j1_id = j1_id + 1",
        "DELETE FROM j1",
        "MERGE INTO j1 USING j2 ON j1.j1_id = j2.j2_id WHEN MATCHED THEN DELETE",
    ] {
        for consumer in [
            "SELECT * FROM changed",
            "SELECT j1_id FROM changed LIMIT 0",
            "SELECT j1_id FROM changed WHERE false",
            "SELECT 1 WHERE EXISTS (SELECT 1 FROM changed)",
        ] {
            let sql = format!("WITH changed AS ({write}) {consumer}");
            let error = refused(&sql);
            assert_eq!(
                (error.sqlstate.as_str(), error.message.as_str()),
                ("0A000", "WITH query \"changed\" does not have a RETURNING clause"),
                "{sql}"
            );
        }
        let sql = format!("WITH changed AS ({write}), sibling AS (SELECT j1_id FROM changed) SELECT 42");
        assert_eq!(refused(&sql).sqlstate, "0A000", "{sql}");
        let sql = format!(
            "WITH changed AS ({write}), wrapper AS (WITH changed AS (SELECT 1 AS j1_id) \
             SELECT j1_id FROM changed) SELECT j1_id FROM wrapper"
        );
        planned(&sql);
        let sql = format!(
            "WITH \"ChangeD\" AS ({write}) SELECT * FROM \"ChangeD\""
        );
        assert_eq!(refused(&sql).sqlstate, "0A000", "{sql}");
    }
}

/// The same statement, spelled with quoted names, aliases and a nested
/// query around the consumer, plans the same writes.
#[test]
fn spelling_does_not_change_the_writes() {
    for sql in [
        "WITH \"Moved\" AS (DELETE FROM j1 AS t WHERE t.j1_id = 1 RETURNING t.j1_id) SELECT m.j1_id FROM \"Moved\" AS m",
        "WITH moved(k) AS (DELETE FROM j1 WHERE j1_id = 1 RETURNING j1_id) SELECT * FROM (SELECT k FROM moved) s",
    ] {
        let plan = planned(sql);
        assert_eq!(completed_writes(sql, &completion(sql, &plan)), vec![0], "{sql}");
        assert_eq!(producer_copies(&plan), BTreeMap::from([(0, 2)]), "{sql}");
    }
}
