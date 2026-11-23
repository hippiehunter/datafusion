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

//! The variables of a PL unit, read by the SQL binder's own scope
//! resolution ([`ContextProvider::pl_variable`]): a name is resolved against
//! the query levels in scope first, from the innermost outward, and a
//! variable answers by the unit's precedence (astrm FACTS F-15 T1, T13, T14,
//! P1; FACTS_BATCH2_PG F-15 1, 2, 5; ora/LANE_C/F15_scalar_binds). A record
//! variable and its fields answer the same way (ora/LANE_C/F15_records*, the
//! "records" cases).

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Fields};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DataFusionError, DataFusionSqlStateError, Result, TableReference,
};
use datafusion_expr::expr::Placeholder;
use datafusion_expr::{AggregateUDF, Expr, LogicalPlan, ScalarUDF, TableSource, WindowUDF};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{
    ContextProvider, ParserOptions, PlVariable, PlVariablePrecedence, SqlToRel,
};
use sqlparser::ast::Ident;
use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};

use crate::{MockContextProvider, MockSessionState};

/// One variable of the unit: its label or routine qualifier, its name as
/// declared, and its declared type.
struct Declared {
    qualifier: Option<&'static str>,
    name: &'static str,
    data_type: DataType,
}

fn variable(name: &'static str) -> Declared {
    Declared {
        qualifier: None,
        name,
        data_type: DataType::Int64,
    }
}

fn labeled(qualifier: &'static str, name: &'static str) -> Declared {
    Declared {
        qualifier: Some(qualifier),
        name,
        data_type: DataType::Int64,
    }
}

/// A PL unit's statement: the catalog of the mock provider and the unit's
/// variables, bound `$1..$n` in declaration order.
struct PlUnit {
    catalog: MockContextProvider,
    variables: Vec<Declared>,
    precedence: PlVariablePrecedence,
}

/// The name an identifier spells, folded as PostgreSQL folds it.
fn folded(ident: &Ident) -> String {
    match ident.quote_style {
        Some(_) => ident.value.clone(),
        None => ident.value.to_ascii_lowercase(),
    }
}

impl ContextProvider for PlUnit {
    fn pl_variable(&self, parts: &[Ident]) -> Result<Option<PlVariable>> {
        let (qualifier, name) = match parts {
            [name] => (None, folded(name)),
            [qualifier, name] => (Some(folded(qualifier)), folded(name)),
            _ => return Ok(None),
        };
        // The innermost of several variables of one name is the last
        // declared.
        let found = self.variables.iter().enumerate().rev().find(|(_, declared)| {
            declared.name == name && declared.qualifier.map(str::to_string) == qualifier
        });
        Ok(found.map(|(position, declared)| PlVariable {
            value: Expr::Placeholder(Placeholder::new_with_field(
                format!("${}", position + 1),
                Some(Arc::new(Field::new(
                    declared.name,
                    declared.data_type.clone(),
                    true,
                ))),
            )),
            precedence: self.precedence,
        }))
    }

    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        self.catalog.get_table_source(name)
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.catalog.get_function_meta(name)
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.catalog.get_aggregate_meta(name)
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.catalog.get_window_meta(name)
    }

    fn get_variable_type(&self, variable_names: &[String]) -> Option<DataType> {
        self.catalog.get_variable_type(variable_names)
    }

    fn options(&self) -> &ConfigOptions {
        self.catalog.options()
    }

    fn udf_names(&self) -> Vec<String> {
        self.catalog.udf_names()
    }

    fn udaf_names(&self) -> Vec<String> {
        self.catalog.udaf_names()
    }

    fn udwf_names(&self) -> Vec<String> {
        self.catalog.udwf_names()
    }
}

fn plan(
    sql: &str,
    dialect: &dyn Dialect,
    variables: Vec<Declared>,
    precedence: PlVariablePrecedence,
) -> Result<LogicalPlan> {
    let unit = PlUnit {
        catalog: MockContextProvider {
            state: MockSessionState::default(),
        },
        variables,
        precedence,
    };
    let planner = SqlToRel::new_with_options(&unit, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, dialect)?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

/// The binds of a plan and of every subquery it holds, by id.
fn binds(plan: &LogicalPlan) -> Vec<String> {
    let mut found = Vec::new();
    plan.apply_with_subqueries(|node| {
        node.apply_expressions(|expr| {
            expr.apply(|expr| {
                if let Expr::Placeholder(placeholder) = expr {
                    found.push(placeholder.id.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
        })
    })
    .expect("walk the plan");
    found.sort();
    found
}

fn planned(
    sql: &str,
    dialect: &dyn Dialect,
    variables: Vec<Declared>,
    precedence: PlVariablePrecedence,
) -> Vec<String> {
    let plan = plan(sql, dialect, variables, precedence)
        .unwrap_or_else(|error| panic!("{sql}: {error}"));
    binds(&plan)
}

fn oracle(sql: &str, variables: Vec<Declared>) -> Vec<String> {
    planned(sql, &OracleDialect {}, variables, PlVariablePrecedence::Column)
}

fn refused(
    sql: &str,
    variables: Vec<Declared>,
    precedence: PlVariablePrecedence,
) -> DataFusionSqlStateError {
    let error = plan(sql, &PostgreSqlDialect {}, variables, precedence).expect_err(sql);
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .cloned()
            .unwrap_or_else(|| panic!("{sql}: no SQLSTATE in {error}")),
        _ => panic!("{sql}: no SQLSTATE in {error}"),
    }
}

#[test]
fn a_column_of_the_query_beats_a_variable_of_its_name() {
    // T1: `WHERE x = x` compares the column with itself.
    assert!(oracle("SELECT j1_id FROM j1 WHERE j1_id = j1_id", vec![variable("j1_id")]).is_empty());
    assert!(oracle("SELECT j1_string FROM j1", vec![variable("j1_string")]).is_empty());
}

#[test]
fn a_variable_answers_a_name_no_query_level_has() {
    assert_eq!(
        oracle("SELECT j1_id FROM j1 WHERE j1_id = v", vec![variable("v")]),
        ["$1"]
    );
    assert_eq!(oracle("SELECT v FROM j1", vec![variable("v")]), ["$1"]);
    assert_eq!(oracle("SELECT v + 1 FROM j1", vec![variable("v")]), ["$1"]);
}

#[test]
fn a_column_of_an_enclosing_query_beats_a_variable_at_every_depth() {
    // T13: a column of the inner query; S1: a column two levels up.
    let unit = || vec![variable("j1_id"), variable("j2_id")];
    assert!(
        oracle(
            "SELECT j1_id FROM j1 WHERE EXISTS (SELECT 1 FROM j2 WHERE j2_id = j1_id)",
            unit()
        )
        .is_empty()
    );
    assert!(
        oracle(
            "SELECT j1_id FROM j1 WHERE EXISTS (SELECT 1 FROM j2 WHERE EXISTS \
             (SELECT 1 FROM j3 WHERE j3_id = j1_id AND j2_id = j3_id))",
            unit()
        )
        .is_empty()
    );
    // A name no level has is the variable, however deep it is written.
    assert_eq!(
        oracle(
            "SELECT j1_id FROM j1 WHERE EXISTS (SELECT 1 FROM j2 WHERE EXISTS \
             (SELECT 1 FROM j3 WHERE j3_id = v))",
            vec![variable("v")]
        ),
        ["$1"]
    );
}

#[test]
fn a_derived_table_and_a_cte_name_their_columns_before_a_variable() {
    // T14: the CTE's column wins.
    assert!(
        oracle(
            "WITH c AS (SELECT j1_id AS x FROM j1) SELECT x FROM c WHERE x = 2",
            vec![variable("x")]
        )
        .is_empty()
    );
    assert!(
        oracle(
            "SELECT x FROM (SELECT j1_id AS x FROM j1) d WHERE x = 2",
            vec![variable("x")]
        )
        .is_empty()
    );
}

#[test]
fn an_output_alias_in_order_by_beats_a_variable() {
    // T2, P12: ORDER BY reads the select list's alias.
    for precedence in [PlVariablePrecedence::Column, PlVariablePrecedence::Ambiguous] {
        assert!(
            planned(
                "SELECT j1_id AS v FROM j1 ORDER BY v",
                &PostgreSqlDialect {},
                vec![variable("v")],
                precedence,
            )
            .is_empty()
        );
    }
}

#[test]
fn a_name_several_columns_have_is_no_variable() {
    let error = plan(
        "SELECT 1 FROM j1, j1 AS k WHERE j1_id = 1",
        &OracleDialect {},
        vec![variable("j1_id")],
        PlVariablePrecedence::Column,
    );
    assert!(error.is_err());
}

#[test]
fn a_block_label_or_routine_name_qualifies_a_variable() {
    // FACTS_BATCH2_PG F-15 5: `t.x = blk.x`; ora/LANE_C L1, L2.
    assert_eq!(
        oracle(
            "SELECT j1_id FROM j1 WHERE j1_id = blk.j1_id",
            vec![labeled("blk", "j1_id")]
        ),
        ["$1"]
    );
    assert_eq!(
        planned(
            "SELECT j1_id FROM j1 WHERE j1.j1_id > proc.j1_id",
            &PostgreSqlDialect {},
            vec![variable("j1_id"), labeled("proc", "j1_id")],
            PlVariablePrecedence::Ambiguous,
        ),
        ["$2"]
    );
    // A FROM item of the label's name answers first.
    assert!(
        oracle(
            "SELECT 1 FROM j1 blk WHERE blk.j1_id = 1",
            vec![labeled("blk", "j1_id")]
        )
        .is_empty()
    );
}

#[test]
fn postgresql_refuses_a_name_a_column_and_a_variable_both_answer() {
    // P1, FACTS_BATCH2_PG F-15 1 and 5: 42702 with PL/pgSQL's DETAIL,
    // through an alias, in a correlated subquery, and in ORDER BY.
    for sql in [
        "SELECT j1_id FROM j1 WHERE j1_id = 2",
        "SELECT q.j1_id FROM j1 AS q WHERE j1_id = 2",
        "SELECT j1_id FROM j1 o WHERE EXISTS (SELECT 1 FROM j2 WHERE j2_id = o.j1_id AND j1_id > 1)",
        "SELECT j1_string FROM j1 ORDER BY j1_id",
    ] {
        let error = refused(sql, vec![variable("j1_id")], PlVariablePrecedence::Ambiguous);
        assert_eq!(error.sqlstate, "42702", "{sql}");
        assert_eq!(error.message, "column reference \"j1_id\" is ambiguous", "{sql}");
        assert_eq!(
            error.detail.as_deref(),
            Some("It could refer to either a PL/pgSQL variable or a table column."),
            "{sql}"
        );
    }
    let error = refused(
        "SELECT 1 FROM j1 blk WHERE blk.j1_id = 1",
        vec![labeled("blk", "j1_id")],
        PlVariablePrecedence::Ambiguous,
    );
    assert_eq!(error.message, "column reference \"blk.j1_id\" is ambiguous");
}

#[test]
fn postgresql_reads_a_name_only_a_variable_answers_as_the_variable() {
    assert_eq!(
        planned(
            "SELECT j1_id FROM j1 WHERE j1_id > v",
            &PostgreSqlDialect {},
            vec![variable("v")],
            PlVariablePrecedence::Ambiguous,
        ),
        ["$1"]
    );
}

#[test]
fn variable_conflict_settings_choose_the_column_or_the_variable() {
    // FACTS_BATCH2_PG F-15 2: use_column and use_variable.
    assert!(
        planned(
            "SELECT j1_id FROM j1 WHERE j1_id = 2",
            &PostgreSqlDialect {},
            vec![variable("j1_id")],
            PlVariablePrecedence::Column,
        )
        .is_empty()
    );
    assert_eq!(
        planned(
            "SELECT j1_string FROM j1 WHERE j1_id = 2",
            &PostgreSqlDialect {},
            vec![variable("j1_id")],
            PlVariablePrecedence::Variable,
        ),
        ["$1"]
    );
}

#[test]
fn a_quoted_name_is_its_own_spelling() {
    // ora/LANE_C Q1, PG q1: `"X"` and `x` are different names.
    let unit = || {
        vec![
            Declared {
                qualifier: None,
                name: "X",
                data_type: DataType::Utf8,
            },
            variable("x"),
        ]
    };
    assert_eq!(
        planned(
            "SELECT \"X\" FROM j1",
            &PostgreSqlDialect {},
            unit(),
            PlVariablePrecedence::Ambiguous
        ),
        ["$1"]
    );
    assert_eq!(
        planned(
            "SELECT x FROM j1",
            &PostgreSqlDialect {},
            unit(),
            PlVariablePrecedence::Ambiguous
        ),
        ["$2"]
    );
}

#[test]
fn the_innermost_of_two_variables_of_one_name_answers() {
    assert_eq!(
        oracle("SELECT v FROM j1", vec![variable("v"), variable("v")]),
        ["$2"]
    );
}

#[test]
fn a_bind_carries_the_declared_type() {
    let plan = plan(
        "SELECT v FROM j1",
        &OracleDialect {},
        vec![Declared {
            qualifier: None,
            name: "v",
            data_type: DataType::Utf8,
        }],
        PlVariablePrecedence::Column,
    )
    .expect("plan");
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Utf8);
}

/// A record variable `r` of fields `x` and `y`, declared as a PL unit
/// declares one: the whole record (`$1`, of its composite type) and each
/// field qualified by the record's name (`$2`, `$3`).
fn record() -> Vec<Declared> {
    vec![
        Declared {
            qualifier: None,
            name: "r",
            data_type: DataType::Struct(Fields::from(vec![
                Field::new("x", DataType::Int64, true),
                Field::new("y", DataType::Utf8, true),
            ])),
        },
        labeled("r", "x"),
        Declared {
            qualifier: Some("r"),
            name: "y",
            data_type: DataType::Utf8,
        },
    ]
}

#[test]
fn a_record_field_is_the_bind_of_the_field() {
    // astrm FACTS F-15 records R1, R3, P1: `r.x` beside a column `x`.
    for precedence in [PlVariablePrecedence::Column, PlVariablePrecedence::Ambiguous] {
        assert_eq!(
            planned(
                "SELECT j1_id FROM j1 WHERE j1_id >= r.x",
                &PostgreSqlDialect {},
                record(),
                precedence,
            ),
            ["$2"]
        );
    }
    assert_eq!(
        oracle("SELECT r.y FROM j1 WHERE r.x > j1_id", record()),
        ["$2", "$3"]
    );
    // Inside a correlated subquery.
    assert_eq!(
        oracle(
            "SELECT j1_id FROM j1 WHERE EXISTS (SELECT 1 FROM j2 WHERE j2_id = r.x)",
            record()
        ),
        ["$2"]
    );
}

#[test]
fn a_from_item_named_like_a_record_ranks_by_the_units_precedence() {
    // Oracle R2, R2c, R11b: the FROM item's column wins.
    assert!(oracle("SELECT 1 FROM j1 r WHERE r.j1_id = 2", record()).is_empty());
    // A FROM item without the column leaves the name to the record (R2b).
    assert_eq!(
        oracle("SELECT 1 FROM j1 r WHERE r.j1_id = r.x", record()),
        ["$2"]
    );
    let unit = || {
        let mut unit = record();
        unit.push(labeled("r", "j1_id"));
        unit
    };
    // use_column (P2c) reads the column, use_variable (P2v) the field.
    assert!(
        planned(
            "SELECT 1 FROM j1 r WHERE r.j1_id = 2",
            &PostgreSqlDialect {},
            unit(),
            PlVariablePrecedence::Column,
        )
        .is_empty()
    );
    assert_eq!(
        planned(
            "SELECT 1 FROM j1 r WHERE r.j1_id = 99",
            &PostgreSqlDialect {},
            unit(),
            PlVariablePrecedence::Variable,
        ),
        ["$4"]
    );
    // PostgreSQL's default (P2, P2d, P12b, P15b): both answer, 42702.
    let error = refused(
        "SELECT 1 FROM j1 r WHERE r.j1_id = 2",
        unit(),
        PlVariablePrecedence::Ambiguous,
    );
    assert_eq!(error.sqlstate, "42702");
    assert_eq!(error.message, "column reference \"r.j1_id\" is ambiguous");
}

#[test]
fn postgresql_refuses_a_field_the_record_does_not_have() {
    // P6: no column answers; P6b and P2b: a FROM item named like the
    // record has the column, and the record's field is still looked for.
    for sql in [
        "SELECT j1_id FROM j1 WHERE j1_id = r.zz",
        "SELECT 1 FROM j1 r WHERE r.j1_id = 1",
    ] {
        for precedence in [PlVariablePrecedence::Ambiguous, PlVariablePrecedence::Variable] {
            let error = refused(sql, record(), precedence);
            assert_eq!(error.sqlstate, "42703", "{sql}");
            assert!(
                error.message.starts_with("record \"r\" has no field \""),
                "{sql}: {}",
                error.message
            );
        }
    }
    // Reading columns first, the FROM item's column answers (R13b), and a
    // name nothing answers is refused as no column (R13).
    assert!(oracle("SELECT 1 FROM j1 r WHERE r.j1_id = 1", record()).is_empty());
    assert!(
        plan(
            "SELECT j1_id FROM j1 WHERE j1_id = r.zz",
            &OracleDialect {},
            record(),
            PlVariablePrecedence::Column,
        )
        .is_err()
    );
}

#[test]
fn a_whole_record_is_one_bind_of_its_composite_type() {
    // P4, P5: the bare record name.
    let plan = plan(
        "SELECT r FROM j1",
        &PostgreSqlDialect {},
        record(),
        PlVariablePrecedence::Ambiguous,
    )
    .expect("plan");
    assert_eq!(binds(&plan), ["$1"]);
    assert!(matches!(
        plan.schema().field(0).data_type(),
        DataType::Struct(_)
    ));
    // A record named like a column: Oracle R18 reads the column, P11 42702.
    let named_like_a_column = || {
        let mut unit = record();
        unit[0].name = "j1_id";
        unit
    };
    assert!(oracle("SELECT 1 FROM j1 WHERE j1_id = 2", named_like_a_column()).is_empty());
    let error = refused(
        "SELECT 1 FROM j1 WHERE j1_id = 2",
        named_like_a_column(),
        PlVariablePrecedence::Ambiguous,
    );
    assert_eq!(error.sqlstate, "42702");
}

#[test]
fn a_select_list_record_wildcard_expands_into_the_binds_of_its_fields() {
    // P3: `SELECT r.* INTO s` and `INSERT INTO t SELECT r.*`, where no FROM
    // item answers to `r`, and `(r.*)`, which is the same item.
    for sql in ["SELECT r.*", "SELECT (r.*)", "SELECT r.*, 1 FROM j1"] {
        for precedence in [PlVariablePrecedence::Column, PlVariablePrecedence::Ambiguous] {
            assert_eq!(
                planned(sql, &PostgreSqlDialect {}, record(), precedence),
                ["$2", "$3"],
                "{sql}"
            );
        }
    }
    let expanded = plan(
        "SELECT r.*",
        &PostgreSqlDialect {},
        record(),
        PlVariablePrecedence::Ambiguous,
    )
    .expect("plan");
    assert_eq!(
        expanded
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["x", "y"]
    );
    // A FROM item of the record's name ranks against it by the unit's
    // precedence: its columns, the record's fields, or 42702.
    assert!(
        planned(
            "SELECT r.* FROM j1 r",
            &PostgreSqlDialect {},
            record(),
            PlVariablePrecedence::Column,
        )
        .is_empty()
    );
    assert_eq!(
        planned(
            "SELECT r.* FROM j1 r",
            &PostgreSqlDialect {},
            record(),
            PlVariablePrecedence::Variable,
        ),
        ["$2", "$3"]
    );
    let error = refused(
        "SELECT r.* FROM j1 r",
        record(),
        PlVariablePrecedence::Ambiguous,
    );
    assert_eq!(error.sqlstate, "42702");
    assert_eq!(error.message, "column reference \"r.*\" is ambiguous");
    // A qualifier nothing answers to is still no FROM entry.
    assert!(
        plan(
            "SELECT q.*",
            &PostgreSqlDialect {},
            record(),
            PlVariablePrecedence::Ambiguous
        )
        .is_err()
    );
}

#[test]
fn a_named_placeholder_is_a_bind_variable_the_unit_declares() {
    // An OraDB trigger's `:NEW`, declared under its whole spelling, in any
    // letter case (ora/LANE_C F15_records_trg R17).
    let unit = || {
        let mut unit = record();
        unit[0].name = ":new";
        unit
    };
    for sql in [
        "SELECT :NEW FROM j1",
        "SELECT j1_id FROM j1 WHERE :new IS NOT NULL",
    ] {
        assert_eq!(oracle(sql, unit()), ["$1"], "{sql}");
    }
    // A placeholder no variable answers to stays a placeholder of its own.
    assert_eq!(oracle("SELECT :other FROM j1", unit()), [":other"]);
}

/// An array or collection variable `a` and an OBJECT-like row `o`: each is
/// one bind of its type, resolved by name exactly as a scalar is, whatever
/// its type (astrm ora/LANE_C F15_collections CL5-CL8, CL13c; F15_arrays_pg
/// A3, A4).
fn values() -> Vec<Declared> {
    vec![
        Declared {
            qualifier: None,
            name: "a",
            data_type: DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
        },
        Declared {
            qualifier: None,
            name: "o",
            data_type: DataType::Struct(Fields::from(vec![Field::new(
                "n",
                DataType::Int64,
                true,
            )])),
        },
    ]
}

#[test]
fn a_collection_or_object_variable_is_one_bind_of_its_type() {
    let plan = plan(
        "SELECT a, o FROM j1",
        &PostgreSqlDialect {},
        values(),
        PlVariablePrecedence::Ambiguous,
    )
    .expect("plan");
    assert_eq!(binds(&plan), ["$1", "$2"]);
    assert!(matches!(
        plan.schema().field(0).data_type(),
        DataType::List(_)
    ));
    assert!(matches!(
        plan.schema().field(1).data_type(),
        DataType::Struct(_)
    ));
    // In a correlated subquery.
    assert_eq!(
        oracle(
            "SELECT j1_id FROM j1 WHERE EXISTS (SELECT a FROM j2 WHERE j2_id = j1_id)",
            values()
        ),
        ["$1"]
    );
    // CL13c: a column of the variable's name is the column; PostgreSQL
    // refuses the name both answer to (A4d).
    let named_like_a_column = || {
        let mut unit = values();
        unit[0].name = "j1_id";
        unit
    };
    assert!(oracle("SELECT j1_id FROM j1", named_like_a_column()).is_empty());
    let error = refused(
        "SELECT j1_id FROM j1",
        named_like_a_column(),
        PlVariablePrecedence::Ambiguous,
    );
    assert_eq!(error.sqlstate, "42702");
}

#[test]
fn a_record_expands_in_place_into_the_binds_of_its_fields() {
    // P3: `VALUES (r.*)` reads each field once, as its own bind.
    for precedence in [PlVariablePrecedence::Column, PlVariablePrecedence::Ambiguous] {
        assert_eq!(
            planned(
                "SELECT * FROM (VALUES (r.*)) AS v(a, b)",
                &PostgreSqlDialect {},
                record(),
                precedence,
            ),
            ["$2", "$3"]
        );
    }
}
