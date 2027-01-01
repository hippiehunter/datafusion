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

// This lint violation is acceptable for tests, so suppress for now
// Issue: <https://github.com/apache/datafusion/issues/18503>
#![expect(clippy::needless_pass_by_value)]

use std::any::Any;
use std::hash::Hash;
#[cfg(test)]
use std::sync::Arc;
use std::sync::mpsc;
use std::thread;
use std::time::Duration;
use std::vec;

use arrow::datatypes::{TimeUnit::Nanosecond, *};
use common::{MockContextProvider, SEQUENCE_ROWS_DRAW};
use datafusion_common::error::FunctionCallFailureKind;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DataFusionError, DataFusionSqlStateError, Result, TableReference,
    assert_contains,
};
use datafusion_expr::{
    ColumnarValue, CreateIndex, CreateMemoryTable, CreateTableInlinePartition,
    CreateTablePartitionBound, CreateTablePartitionBoundValue, CreateViewNotUpdatable,
    CreateViewUpdatability, DdlStatement, Expr, ExprSchemable, JoinType,
    MERGE_SOURCE_PRESENT_COLUMN, MergeAction as LogicalMergeAction, ScalarFunctionArgs,
    ScalarUDF,
    ScalarUDFImpl, Signature, TableScanRowLockMode, TableScanRowLockWaitPolicy,
    Volatility, col, lit, logical_plan::LogicalPlan, test::function_stub::sum_udaf,
};
use datafusion_expr::UserDefinedLogicalNodeCore;
use datafusion_expr::logical_plan::builder::projection_output_name;
use datafusion_expr::logical_plan::written_dml::{
    WrittenDml, WrittenDmlOp, WrittenMergeAction, WrittenMergeKind,
};
use datafusion_sql::{
    definition_plan::{WithQuery, as_definition_node},
    parser::DFParser,
    planner::{
        DmlViewEvent, ExprPlanner, LockOfNames, NullOrdering, ParserOptions,
        PlannerResult, SqlToRel,
    },
    unparser::plan_to_sql,
    view_analysis::{QueryClauses, ViewUpdateRules, view_updatability},
};

use crate::common::MockSessionState;
use datafusion_functions_aggregate::{
    approx_median::approx_median_udaf,
    average::avg_udaf,
    count::count_udaf,
    grouping::grouping_udaf,
    min_max::{max_udaf, min_udaf},
    percentile_cont::percentile_cont_udaf,
};

// Note: Tests that require datafusion_functions, datafusion_functions_nested,
// or datafusion_functions_window are disabled as those crates were removed.
use insta::{allow_duplicates, assert_snapshot};
use rstest::rstest;
use sqlparser::dialect::{Dialect, MySqlDialect, OracleDialect, PostgreSqlDialect};

mod cases;
mod common;

#[test]
fn values_semantic_coercion_precedes_carrier_schema_inference() {
    use datafusion_common::ScalarValue;
    use datafusion_expr::Expr;

    let sql = "VALUES (X'61'), ('b')";
    // Without the hook the quoted literal is of unknown type, read as the
    // column's other value's type through a cast.
    let LogicalPlan::Values(inferred) = logical_plan(sql).unwrap() else {
        panic!("expected VALUES")
    };
    assert_eq!(inferred.schema.field(0).data_type(), &DataType::Binary);
    assert!(matches!(&inferred.values[1][0], Expr::Cast(_)));
    let mut context = MockContextProvider {
        state: MockSessionState::default(),
    };
    context.state.values_coercion = Some(|mut rows| {
        for row in &mut rows {
            for expr in row {
                if let Expr::Literal(ScalarValue::Utf8(Some(value)), metadata) = expr {
                    *expr = Expr::Literal(
                        ScalarValue::Binary(Some(value.as_bytes().to_vec())),
                        metadata.clone(),
                    );
                }
            }
        }
        Ok(rows)
    });
    let statement = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
    let plan = SqlToRel::new(&context)
        .statement_to_plan(statement)
        .unwrap();
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Binary);
    let LogicalPlan::Values(values) = plan else {
        panic!("expected VALUES")
    };
    assert_eq!(values.values.len(), 2);
    assert!(
        matches!(&values.values[1][0], Expr::Literal(ScalarValue::Binary(Some(bytes)), _) if bytes == b"b")
    );
}

/// A quoted literal takes the type of the column's other values; a string
/// written with its type keeps it, and two types VALUES cannot match are an
/// error, as in PostgreSQL 18.
#[test]
fn values_only_a_quoted_literal_takes_another_values_type() {
    let plan = logical_plan("VALUES ('1'), (2)").unwrap();
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Int32);
    assert!(logical_plan("VALUES ('1'::text), (2)").is_err());
}

#[test]
fn postgres_bit_string_literal_plans_as_text() {
    let plan = logical_plan("SELECT B'1010'").unwrap();
    assert_contains!(format!("{plan:?}"), "Utf8(\"1010\")");
}

#[test]
fn literal_provider_receives_original_unicode_and_multiline_spans() {
    use datafusion_common::metadata::FieldMetadata;
    use datafusion_expr::Expr;
    let mut context = MockContextProvider {
        state: MockSessionState::default(),
    };
    context.state.literal_planner = Some(|expr, span| {
        let Expr::Literal(value, _) = expr else {
            return Ok(expr);
        };
        Ok(Expr::Literal(
            value,
            Some(FieldMetadata::from(std::collections::HashMap::from([(
                "test.origin".to_owned(),
                format!("{}:{}", span.start.line, span.start.column),
            )]))),
        ))
    });
    let statement = DFParser::parse_sql("SELECT 'é',\n  'second'")
        .unwrap()
        .pop_front()
        .unwrap();
    let plan = SqlToRel::new(&context)
        .statement_to_plan(statement)
        .unwrap();
    assert_eq!(
        plan.schema()
            .field(0)
            .metadata()
            .get("test.origin")
            .map(String::as_str),
        Some("1:8")
    );
    assert_eq!(
        plan.schema()
            .field(1)
            .metadata()
            .get("test.origin")
            .map(String::as_str),
        Some("2:3")
    );
}

/// A host's `::` hook plans the `::` casts it answers, and CAST is planned
/// as a cast: a PostgreSQL client's `'2024-01-02T00:00:00'::timestamp` reads
/// through the host's input of the type, given the cast's target field.
#[test]
fn double_colon_cast_hook_plans_only_double_colon_casts() {
    use datafusion_common::ScalarValue;
    use datafusion_expr::Expr;

    const JANUARY_2: i64 = 1_704_153_600_000_000_000;
    fn type_input(
        expr: Expr,
        data_type: &DataType,
        field: Option<FieldRef>,
    ) -> Result<Option<Expr>> {
        let read = matches!(expr, Expr::Literal(ScalarValue::Utf8(Some(_)), _))
            && matches!(data_type, DataType::Timestamp(_, None))
            && field.is_some_and(|field| field.data_type() == data_type);
        Ok(read.then(|| {
            Expr::Literal(ScalarValue::TimestampNanosecond(Some(JANUARY_2), None), None)
        }))
    }
    let mut context = MockContextProvider {
        state: MockSessionState::default(),
    };
    context.state.double_colon_cast = Some(type_input);
    let statement = DFParser::parse_sql(
        "SELECT '2024-01-02T00:00:00'::timestamp, \
         CAST('2024-01-02T00:00:00' AS timestamp)",
    )
    .unwrap()
    .pop_front()
    .unwrap();
    let plan = SqlToRel::new(&context)
        .statement_to_plan(statement)
        .unwrap();
    let LogicalPlan::Projection(projection) = plan else {
        panic!("expected a projection")
    };
    assert!(matches!(
        projection.expr[0].clone().unalias(),
        Expr::Literal(ScalarValue::TimestampNanosecond(Some(JANUARY_2), None), _)
    ));
    assert!(matches!(projection.expr[1].clone().unalias(), Expr::Cast(_)));
}

#[test]
fn record_stream_expands_fields_without_duplicating_its_call() {
    let fields = Fields::from(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true).with_metadata(
            std::collections::HashMap::from([(
                "test.identity".to_owned(),
                "label_type".to_owned(),
            )]),
        ),
    ]);
    let rows_type = DataType::new_list(DataType::Struct(fields.clone()), false);
    let mut context = MockContextProvider {
        state: MockSessionState::default(),
    };
    context.state.row_stream_function = Some(Arc::new(make_udf(
        "row_stream",
        vec![DataType::Int64],
        rows_type,
    )));
    for (sql, names, calls) in [
        (
            "SELECT * FROM row_stream(1) WITH ORDINALITY",
            vec!["id", "label", "ordinality"],
            1,
        ),
        (
            "SELECT * FROM ROWS FROM (row_stream(1),row_stream(2)) AS t(a,b,c,d)",
            vec!["a", "b", "c", "d"],
            2,
        ),
        (
            "SELECT r.id,r.label FROM person,LATERAL row_stream(person.age) AS r",
            vec!["id", "label"],
            1,
        ),
    ] {
        let stmt = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
        let plan = SqlToRel::new(&context).statement_to_plan(stmt).unwrap();
        assert_eq!(
            plan.schema()
                .fields()
                .iter()
                .map(|f| f.name().as_str())
                .collect::<Vec<_>>(),
            names
        );
        assert_eq!(row_stream_calls(&plan), calls, "{sql}");
        assert_eq!(
            plan.schema()
                .field(1)
                .metadata()
                .get("test.identity")
                .map(String::as_str),
            Some("label_type")
        );
    }
    let stmt = DFParser::parse_sql("SELECT row_stream(1)")
        .unwrap()
        .pop_front()
        .unwrap();
    let plan = SqlToRel::new(&context).statement_to_plan(stmt).unwrap();
    assert_eq!(
        plan.schema().field(0).data_type(),
        &DataType::Struct(fields)
    );
    assert_eq!(row_stream_calls(&plan), 1);

    fn row_stream_calls(plan: &LogicalPlan) -> usize {
        let mut count = 0;
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|expr| {
                    if matches!(expr, Expr::ScalarFunction(f) if f.func.name() == "row_stream") { count += 1; }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        }).unwrap();
        count
    }
}

/// PostgreSQL reads a multi-argument `unnest` in FROM as `ROWS FROM` of
/// one-argument `unnest` calls, so a one-argument overload returning records
/// composes with the others: each argument is one call, planned once.
#[test]
fn multi_argument_unnest_in_from_is_rows_from_of_one_argument_calls() {
    let fields = Fields::from(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("label", DataType::Utf8, true),
    ]);
    let rows_type = DataType::new_list(DataType::Struct(fields), false);
    let mut context = MockContextProvider {
        state: MockSessionState::default(),
    };
    context.state.row_stream_function = Some(Arc::new(make_udf(
        "unnest",
        vec![DataType::Int64],
        rows_type,
    )));
    for (sql, names) in [
        (
            "SELECT * FROM unnest(1, 2)",
            vec!["id", "label", "id", "label"],
        ),
        (
            "SELECT * FROM unnest(1, 2) WITH ORDINALITY AS t(a, b, c, d, n)",
            vec!["a", "b", "c", "d", "n"],
        ),
        (
            "SELECT * FROM ROWS FROM (unnest(1, 2), unnest(3))",
            vec!["id", "label", "id", "label", "id", "label"],
        ),
    ] {
        let stmt = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
        let plan = SqlToRel::new(&context).statement_to_plan(stmt).unwrap();
        assert_eq!(
            plan.schema()
                .fields()
                .iter()
                .map(|f| projection_output_name(f))
                .collect::<Vec<_>>(),
            names,
            "{sql}"
        );
        let mut argument_counts = Vec::new();
        plan.apply(|node| {
            for expr in node.expressions() {
                expr.apply(|expr| {
                    if let Expr::ScalarFunction(f) = expr
                        && f.func.name() == "unnest"
                    {
                        argument_counts.push(f.args.len());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })?;
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .unwrap();
        assert!(
            argument_counts.len() == names.len() / 2 && argument_counts.iter().all(|n| *n == 1),
            "{sql}: {argument_counts:?}"
        );
    }
}

#[test]
fn on_conflict_tuple_assignment_is_planned_as_scalar_assignments() {
    let plan = logical_plan(
        "INSERT INTO person (id, first_name, last_name) VALUES (1, 'A', 'B') \
         ON CONFLICT (id) DO UPDATE SET \
         (first_name, last_name) = (EXCLUDED.first_name, EXCLUDED.last_name)",
    )
    .unwrap();
    let LogicalPlan::Dml(dml) = plan else {
        panic!("expected DML plan");
    };
    let datafusion_expr::WriteOp::Insert(datafusion_expr::InsertOp::WithConflictClause(
        conflict,
    )) = &dml.op
    else {
        panic!("expected INSERT with ON CONFLICT");
    };
    let datafusion_expr::OnConflictAction::DoUpdate(update) = &conflict.action else {
        panic!("expected DO UPDATE");
    };

    assert_eq!(update.assignments.len(), 2);
    assert_eq!(
        update
            .assignments
            .iter()
            .map(|assignment| assignment.target.as_str())
            .collect::<Vec<_>>(),
        vec!["first_name", "last_name"]
    );
}

#[test]
fn insert_target_alias_names_the_target_row_in_the_conflict_update() {
    let plan = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name) VALUES (1, 'A', 'B') \
         ON CONFLICT (id) DO UPDATE SET first_name = p.first_name",
    )
    .unwrap();
    let LogicalPlan::Dml(dml) = plan else {
        panic!("expected DML plan");
    };
    let datafusion_expr::WriteOp::Insert(datafusion_expr::InsertOp::WithConflictClause(
        conflict,
    )) = &dml.op
    else {
        panic!("expected INSERT with ON CONFLICT");
    };
    let datafusion_expr::OnConflictAction::DoUpdate(update) = &conflict.action else {
        panic!("expected DO UPDATE");
    };
    let [assignment] = update.assignments.as_slice() else {
        panic!("expected exactly one assignment");
    };
    let Expr::Column(column) = &assignment.value else {
        panic!("expected the assignment to read a column");
    };
    // The alias named the row while the clause was read; the planned reference
    // belongs to the relation.
    assert_eq!(
        column.relation.as_ref().map(|relation| relation.table()),
        Some("person")
    );
    assert_eq!(column.name, "first_name");
}

/// An ON CONFLICT DO UPDATE value reaches its column by assignment, as an
/// UPDATE's does, and the action's expressions are visited over the row
/// they read: the conflicting target row and `excluded`, not the
/// statement's input.
#[test]
fn conflict_update_values_are_assigned_and_visited_over_their_scope() {
    let plan = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name, age) \
         VALUES (1, 'A', 'B', 3) \
         ON CONFLICT (id) DO UPDATE SET age = 2.5, last_name = excluded.first_name \
         WHERE p.age < excluded.age",
    )
    .unwrap();
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("expected DML plan");
    };
    let scope = dml
        .conflict_update_scope()
        .unwrap()
        .expect("a DO UPDATE scope");
    let qualifiers = scope
        .iter()
        .map(|(qualifier, _)| qualifier.map(|q| q.table().to_string()))
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        qualifiers,
        [Some("excluded".to_string()), Some("person".to_string())]
            .into_iter()
            .collect()
    );

    let mut visited = vec![];
    plan.apply_scoped_expressions(|expr, scope| {
        visited.push((expr.to_string(), expr.get_type(scope).unwrap()));
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert_eq!(
        visited,
        vec![
            ("CAST(Float64(2.5) AS Int32)".to_string(), DataType::Int32),
            ("excluded.first_name".to_string(), DataType::Utf8),
            ("person.age < excluded.age".to_string(), DataType::Boolean),
        ]
    );
    // The input's own expression visitors leave them alone.
    assert!(plan.expressions().is_empty());
}

/// The outer references of the sub-selects of `plan`'s ON CONFLICT action, in
/// the order the plan is visited, and the relations those sub-selects scan.
fn read_by_conflict_sub_selects(plan: &LogicalPlan) -> (Vec<String>, Vec<String>) {
    let mut references = vec![];
    let mut scanned = vec![];
    plan.apply_subqueries(|subquery| {
        subquery.apply_with_subqueries(|node| {
            if let LogicalPlan::TableScan(scan) = node {
                scanned.push(scan.table_name.to_string());
            }
            node.apply_expressions(|expr| {
                expr.apply(|inner| {
                    if let Expr::OuterReferenceColumn(_, column) = inner {
                        references.push(column.flat_name());
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })
    })
    .unwrap();
    (references, scanned)
}

/// A DO UPDATE sub-select stays in the value or the condition it is written
/// in and reads the conflicting row and `excluded` there. The rows the
/// statement inserts carry nothing for it, and whatever visits the statement
/// with its sub-selects visits it.
#[test]
fn a_conflict_action_holds_its_sub_selects() {
    let plan = logical_plan(
        "INSERT INTO person (id, first_name, last_name) VALUES (1, 'A', 'B') \
         ON CONFLICT (id) DO UPDATE SET \
         last_name = (SELECT o.o_item_id FROM orders o WHERE o.customer_id = excluded.id \
         AND o.qty < person.age) \
         WHERE EXISTS (SELECT 1 FROM lineitem l WHERE l.l_item_id = person.id)",
    )
    .unwrap();
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("expected DML plan");
    };
    let update = dml.conflict_update().expect("a DO UPDATE action");
    let holds_sub_select = |expr: &Expr| expr.exists(|inner| Ok(inner.subquery().is_some()));
    assert!(update.expressions().all(|expr| holds_sub_select(expr).unwrap()));
    assert_eq!(
        dml.input.schema().fields().len(),
        dml.target.schema().fields().len()
    );
    let (references, scanned) = read_by_conflict_sub_selects(&plan);
    assert_eq!(references, ["excluded.id", "person.age", "person.id"]);
    assert_eq!(scanned, ["orders", "lineitem"]);
}

/// The alias of the target names the conflicting row in a sub-select too, at
/// every depth and beneath a scan of the relation itself, and the planned
/// references belong to the relation.
#[test]
fn a_conflict_sub_select_reads_the_target_row_by_its_alias() {
    let plan = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name) VALUES (1, 'A', 'B') \
         ON CONFLICT (id) DO UPDATE SET \
         last_name = (SELECT person.first_name FROM person WHERE person.id IN \
         (SELECT o.customer_id FROM orders o WHERE o.qty = p.age))",
    )
    .unwrap();
    let (references, scanned) = read_by_conflict_sub_selects(&plan);
    assert_eq!(references, ["person.age"]);
    assert_eq!(scanned, ["orders", "person"]);
}

#[test]
fn insert_target_alias_hides_the_relation_name() {
    let error = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name) VALUES (1, 'A', 'B') \
         ON CONFLICT (id) DO UPDATE SET first_name = person.first_name",
    )
    .unwrap_err();
    assert_contains!(error.to_string(), "person.first_name");
}

#[test]
fn insert_target_alias_names_the_target_row_in_returning() {
    let plan = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name) VALUES (1, 'A', 'B') \
         RETURNING p.first_name",
    )
    .unwrap();
    let LogicalPlan::Dml(dml) = plan else {
        panic!("expected DML plan");
    };
    assert_eq!(
        dml.returning_columns.as_deref(),
        Some(["first_name".to_string()].as_slice())
    );
}

#[test]
fn insert_returning_preserves_parser_folded_and_quoted_column_identity() {
    for sql in [
        r#"INSERT INTO folded_rows VALUES (7, NULL) RETURNING n, "n""#,
        r#"INSERT INTO folded_rows(n, "n") VALUES (7, 'quoted') RETURNING n, "n""#,
        r#"INSERT INTO folded_rows("n") VALUES ('quoted') RETURNING n, "n""#,
        r#"INSERT INTO folded_rows SELECT 7, CAST('typed' AS VARCHAR) RETURNING n, "n""#,
        r#"INSERT INTO folded_rows VALUES (7, NULL) RETURNING folded_rows.n, folded_rows."n""#,
    ] {
        let plan = logical_plan_with_dialect_and_options(
            sql,
            &OracleDialect {},
            ident_normalization_parser_options_no_ident_normalization(),
        )
        .unwrap();
        let LogicalPlan::Dml(dml) = &plan else {
            panic!("expected DML plan");
        };
        assert_eq!(
            dml.returning_columns.as_deref(),
            Some(["N".to_string(), "n".to_string()].as_slice()),
            "{sql}"
        );
        let evaluation_schema = dml.returning_eval_schema().unwrap();
        for schema in [plan.schema().as_ref(), evaluation_schema.as_ref()] {
            assert_eq!(schema.field(0).name(), "N", "{sql}");
            assert_eq!(schema.field(0).data_type(), &DataType::Int32, "{sql}");
            assert_eq!(schema.field(1).name(), "n", "{sql}");
            assert_eq!(schema.field(1).data_type(), &DataType::Utf8, "{sql}");
        }
    }
}

#[test]
fn delete_returning_preserves_parser_folded_and_quoted_column_identity() {
    let plan = logical_plan_with_dialect_and_options(
        r#"DELETE FROM folded_rows RETURNING n, "n""#,
        &OracleDialect {},
        ident_normalization_parser_options_no_ident_normalization(),
    )
    .unwrap();
    assert_eq!(plan.schema().field(0).name(), "N");
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Int32);
    assert_eq!(plan.schema().field(1).name(), "n");
    assert_eq!(plan.schema().field(1).data_type(), &DataType::Utf8);
}

#[test]
fn insert_target_alias_hides_the_relation_name_in_returning() {
    let error = logical_plan(
        "INSERT INTO person AS p (id, first_name, last_name) VALUES (1, 'A', 'B') \
         RETURNING person.first_name",
    )
    .unwrap_err();
    assert_contains!(error.to_string(), "person.first_name");
}

#[test]
fn update_set_default_resolves_the_declared_column_default() {
    let plan = logical_plan("UPDATE column_defaults SET age = DEFAULT").unwrap();
    assert_contains!(format!("{plan}"), "Int32(42) AS age");
}

#[test]
fn update_set_default_without_a_declared_default_writes_null() {
    let plan = logical_plan("UPDATE column_defaults SET tag = DEFAULT").unwrap();
    assert_contains!(format!("{plan}"), "AS tag");
    assert_contains!(format!("{plan}"), "NULL");
}

#[test]
fn merge_insert_partial_column_list_fills_the_target_row() {
    let plan = logical_plan(
        "MERGE INTO column_defaults c USING orders o ON c.id = o.customer_id \
         WHEN NOT MATCHED THEN INSERT (id) VALUES (o.customer_id)",
    )
    .unwrap();
    let row = merge_insert_row(&plan);
    assert_eq!(row.len(), 3);
    assert_contains!(format!("{}", row[2]), "Int32(42)");
}

#[test]
fn merge_insert_default_values_takes_every_column_from_its_default() {
    let plan = logical_plan(
        "MERGE INTO column_defaults c USING orders o ON c.id = o.customer_id \
         WHEN NOT MATCHED THEN INSERT DEFAULT VALUES",
    )
    .unwrap();
    let row = merge_insert_row(&plan);
    assert_eq!(row.len(), 3);
    assert_contains!(format!("{}", row[2]), "Int32(42)");
}

#[test]
fn merge_not_matched_clause_resolves_names_against_the_source() {
    let plan = logical_plan(
        "MERGE INTO column_defaults c USING orders o ON c.id = o.order_id \
         WHEN NOT MATCHED THEN INSERT (id, age) VALUES (order_id, qty)",
    )
    .unwrap();
    let row = merge_insert_row(&plan);
    assert_contains!(format!("{}", row[0]), "o.order_id");
    assert_contains!(format!("{}", row[2]), "o.qty");
}

#[test]
fn merge_insert_casts_values_to_the_target_column_type() {
    let plan = logical_plan(
        "MERGE INTO column_defaults c USING orders o ON c.id = o.order_id \
         WHEN NOT MATCHED THEN INSERT (id, tag) VALUES (order_id, NULL)",
    )
    .unwrap();
    let row = merge_insert_row(&plan);
    assert_contains!(format!("{}", row[1]), "Utf8");
}

/// A MERGE UPDATE value reaches its column by assignment, as an UPDATE's
/// does.
#[test]
fn merge_update_values_are_assigned_to_their_columns() {
    let plan = logical_plan(
        "MERGE INTO person p USING orders o ON p.id = o.order_id \
         WHEN MATCHED THEN UPDATE SET age = 2.5",
    )
    .unwrap();
    let LogicalPlan::Merge(merge) = &plan else {
        panic!("expected MERGE plan");
    };
    let [clause] = merge.clauses.as_slice() else {
        panic!("expected one clause");
    };
    let datafusion_expr::MergeAction::Update(update) = &clause.action else {
        panic!("expected an UPDATE arm");
    };
    let [assignment] = update.assignments.as_slice() else {
        panic!("expected one assignment");
    };
    assert_eq!(assignment.value.to_string(), "CAST(Float64(2.5) AS Int32)");
}

/// Every arm of a MERGE names the target's columns as UPDATE and INSERT do,
/// and is refused where it writes another name, or one name twice.
#[test]
fn merge_refuses_a_column_the_target_lacks_or_names_twice() {
    let missing = "column \"doesnotexist\" of relation \"person\" does not exist";
    let repeated = "column \"id\" specified more than once";
    for (arm, sqlstate, message, written) in [
        ("MATCHED THEN UPDATE SET doesnotexist = 1", "42703", missing, "doesnotexist"),
        (
            "NOT MATCHED THEN INSERT (id, doesnotexist) VALUES (1, 2)",
            "42703",
            missing,
            "doesnotexist",
        ),
        // The names are read before the values are counted.
        (
            "NOT MATCHED THEN INSERT (doesnotexist) VALUES (1, 2)",
            "42703",
            missing,
            "doesnotexist",
        ),
        ("NOT MATCHED THEN INSERT (id, id) VALUES (1, 2)", "42701", repeated, "id) VALUES"),
    ] {
        let sql = format!(
            "MERGE INTO person p USING orders o ON p.id = o.order_id WHEN {arm}"
        );
        assert_eq!(
            planning_sqlstate(&sql),
            (sqlstate.to_string(), message.to_string()),
            "{sql}"
        );
        let error = logical_plan(&sql).unwrap_err();
        let position = error
            .diagnostic()
            .and_then(|diagnostic| diagnostic.span)
            .map(|span| span.start.column);
        let column = sql.find(written).map(|offset| offset as u64 + 1);
        assert_eq!(position, column, "{sql}");
    }
}

#[test]
fn insert_values_does_not_impose_the_target_width_on_a_nested_values() {
    let plan = logical_plan(
        "INSERT INTO person (id, first_name, last_name) \
         VALUES ((SELECT i FROM (VALUES (1)) AS f(i)), 'A', 'B')",
    )
    .unwrap();
    assert_contains!(format!("{plan}"), "Dml: op=[Insert Into] table=[person]");
}

#[test]
fn merge_source_join_reaches_the_plan() {
    let plan = logical_plan(
        "MERGE INTO column_defaults c USING orders o INNER JOIN person p ON o.customer_id = p.id \
         ON c.id = o.order_id WHEN MATCHED THEN UPDATE SET tag = p.first_name",
    )
    .unwrap();
    let LogicalPlan::Merge(merge) = &plan else {
        panic!("expected MERGE plan");
    };
    let (_, source) = merge.sides().expect("the target joined with the source");
    assert_contains!(format!("{}", source.display_indent()), "Inner Join");
}

/// The arms act on the rows of one join, which keeps the rows of a side
/// without a match where an arm is for them.
#[test]
fn a_merge_joins_its_target_with_its_source() {
    let insert = "WHEN NOT MATCHED THEN INSERT (id) VALUES (o.order_id)";
    let update = "WHEN MATCHED THEN UPDATE SET tag = 'a'";
    let delete = "WHEN NOT MATCHED BY SOURCE THEN DELETE";
    for (arms, join_type, marked) in [
        (vec![update], JoinType::Inner, false),
        (vec![insert], JoinType::Right, false),
        (vec![update, insert], JoinType::Right, false),
        (vec![update, delete], JoinType::Left, true),
        (vec![update, insert, delete], JoinType::Full, true),
    ] {
        let sql = format!(
            "MERGE INTO column_defaults c USING orders o ON c.id = o.order_id {}",
            arms.join(" ")
        );
        let LogicalPlan::Merge(merge) = logical_plan(&sql).expect(&sql) else {
            panic!("expected MERGE plan");
        };
        let LogicalPlan::Join(join) = merge.input.as_ref() else {
            panic!("expected a join: {}", merge.input);
        };
        assert_eq!(join.join_type, join_type, "{sql}");
        assert_eq!(join.filter.as_ref(), Some(&merge.on), "{sql}");
        assert_eq!(join.left.schema().fields().len(), merge.target_width, "{sql}");
        assert_eq!(
            merge.presence_column(MERGE_SOURCE_PRESENT_COLUMN).is_some(),
            marked,
            "{sql}"
        );
        let (_, source) = merge.sides().expect("the target joined with the source");
        assert_eq!(
            merge.source_schema().expect(&sql).fields().len(),
            source.schema().fields().len(),
            "{sql}"
        );
    }
}

#[test]
fn merge_insert_rejects_a_column_named_twice() {
    let error = logical_plan(
        "MERGE INTO column_defaults c USING orders o ON c.id = o.customer_id \
         WHEN NOT MATCHED THEN INSERT (id, id) VALUES (o.customer_id, o.customer_id)",
    )
    .unwrap_err();
    assert_contains!(error.to_string(), "specified more than once");
}

/// A MERGE INSERT row is complete as PostgreSQL's rewriter completes it: an
/// omitted or `DEFAULT` sequence-backed column holds its sequence's draw.
#[test]
fn merge_insert_fills_a_sequence_column_with_its_draw() {
    let draw = format!("Int64({SEQUENCE_ROWS_DRAW})");
    for sql in [
        "MERGE INTO sequence_rows s USING orders o ON s.id = o.order_id \
         WHEN NOT MATCHED THEN INSERT (v) VALUES (o.o_item_id)",
        "MERGE INTO sequence_rows s USING orders o ON s.id = o.order_id \
         WHEN NOT MATCHED THEN INSERT (id, v) VALUES (DEFAULT, o.o_item_id)",
        "MERGE INTO sequence_rows s USING orders o ON s.id = o.order_id \
         WHEN NOT MATCHED THEN INSERT DEFAULT VALUES",
    ] {
        let row = merge_insert_row(&logical_plan(sql).unwrap());
        assert_contains!(format!("{}", row[0]), &draw);
    }
}

/// `OVERRIDING USER VALUE` replaces the value written for an identity column
/// with the column's draw, `OVERRIDING SYSTEM VALUE` keeps it, and neither
/// clause means a written `GENERATED ALWAYS` identity is refused. A
/// sequence-backed column that is no identity keeps its written value.
#[test]
fn merge_insert_applies_the_overriding_clause_to_identity_columns() {
    let draw = format!("Int64({SEQUENCE_ROWS_DRAW})");
    let insert = |table: &str, overriding: &str| {
        format!(
            "MERGE INTO {table} t USING orders o ON t.id = o.order_id \
             WHEN NOT MATCHED THEN INSERT (id, v) {overriding} \
             VALUES (o.order_id, o.o_item_id)"
        )
    };

    let user = merge_insert_row(
        &logical_plan(&insert("identity_rows", "OVERRIDING USER VALUE")).unwrap(),
    );
    assert_contains!(format!("{}", user[0]), &draw);
    assert!(!format!("{}", user[0]).contains("order_id"));

    let system = merge_insert_row(
        &logical_plan(&insert("identity_rows", "OVERRIDING SYSTEM VALUE")).unwrap(),
    );
    assert_contains!(format!("{}", system[0]), "order_id");

    let refused = logical_plan(&insert("identity_rows", "")).unwrap_err();
    assert_contains!(refused.to_string(), "cannot insert a non-DEFAULT value");

    let serial = merge_insert_row(
        &logical_plan(&insert("sequence_rows", "OVERRIDING USER VALUE")).unwrap(),
    );
    assert_contains!(format!("{}", serial[0]), "order_id");
}

/// A MERGE INSERT row holds each generated column's value, stored or
/// virtual: its generation expression over the row's other values, as an
/// UPDATE computes it.
#[test]
fn merge_insert_computes_the_generated_columns() {
    for table in ["generated_rows", "virtual_rows"] {
        let sql = format!(
            "MERGE INTO {table} t USING orders o ON t.a = o.qty \
             WHEN NOT MATCHED THEN INSERT (a, b) VALUES (o.qty, 7)"
        );
        let row = merge_insert_row(&logical_plan(&sql).unwrap());
        assert_eq!(row.len(), 3, "{sql}");
        assert_contains!(format!("{}", row[2]), "o.qty + Int32(1)");
    }
}

fn merge_insert_row(plan: &LogicalPlan) -> Vec<Expr> {
    let LogicalPlan::Merge(merge) = plan else {
        panic!("expected MERGE plan");
    };
    let [clause] = merge.clauses.as_slice() else {
        panic!("expected exactly one WHEN clause");
    };
    let datafusion_expr::MergeAction::Insert(insert) = &clause.action else {
        panic!("expected an INSERT action");
    };
    let datafusion_expr::MergeInsertKind::Values(rows) = &insert.kind else {
        panic!("expected a VALUES insert");
    };
    let [row] = rows.as_slice() else {
        panic!("expected exactly one value row");
    };
    row.clone()
}

/// An Oracle `DEFAULT ON NULL` column stores its default where a write
/// stores NULL: the value it is given is `coalesce(value, default)`. An
/// INSERT and a MERGE INSERT give it every column so declared; an UPDATE and
/// a MERGE UPDATE only the columns declared `FOR INSERT AND UPDATE`.
#[test]
fn writes_replace_null_with_the_default_on_null_default() {
    let state = MockSessionState::default().with_scalar_function(Arc::new(make_udf(
        "coalesce",
        vec![DataType::Int32, DataType::Int32],
        DataType::Int32,
    )));
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let plan = |sql: &str| {
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).expect(sql);
        planner
            .statement_to_plan(statements.pop_front().expect(sql))
            .expect(sql)
    };
    // The defaults of the coalesce calls in `text`, in order.
    let defaults = |text: &str| {
        text.match_indices("coalesce(")
            .map(|(start, _)| {
                let call = &text[start..];
                call[..call.find("))").expect(call) + 1]
                    .rsplit(", ")
                    .next()
                    .expect(call)
                    .to_string()
            })
            .collect::<Vec<_>>()
    };

    let LogicalPlan::Dml(insert) =
        plan("insert into on_null_rows (a, i, u) values (1, NULL, NULL)")
    else {
        panic!("expected an INSERT plan");
    };
    assert_eq!(
        defaults(&insert.input.display_indent().to_string()),
        ["Int32(7)", "Int32(8)"]
    );
    let LogicalPlan::Dml(update) = plan("update on_null_rows set i = NULL, u = NULL")
    else {
        panic!("expected an UPDATE plan");
    };
    assert_eq!(
        defaults(&update.input.display_indent().to_string()),
        ["Int32(8)"]
    );

    let row = merge_insert_row(&plan(
        "MERGE INTO on_null_rows t USING orders o ON t.a = o.qty \
         WHEN NOT MATCHED THEN INSERT (a, i, u) VALUES (o.qty, NULL, NULL)",
    ));
    let row = row.iter().map(ToString::to_string).collect::<Vec<_>>();
    assert_eq!(defaults(&row.join(" ")), ["Int32(7)", "Int32(8)"]);
    let LogicalPlan::Merge(merge) = plan(
        "MERGE INTO on_null_rows t USING orders o ON t.a = o.qty \
         WHEN MATCHED THEN UPDATE SET i = NULL, u = NULL",
    ) else {
        panic!("expected MERGE plan");
    };
    let LogicalMergeAction::Update(set) = &merge.clauses[0].action else {
        panic!("expected an UPDATE arm");
    };
    let values = set
        .assignments
        .iter()
        .map(|assignment| assignment.value.to_string())
        .collect::<Vec<_>>();
    assert_eq!(defaults(&values.join(" ")), ["Int32(8)"]);
}

#[test]
fn parse_decimals_1() {
    let sql = "SELECT 1";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Int32(1)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_2() {
    let sql = "SELECT 001";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Int32(1)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_3() {
    let sql = "SELECT 0.1";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(1),1,1)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_4() {
    let sql = "SELECT 0.01";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(1),2,2)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_5() {
    let sql = "SELECT 1.0";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(10),2,1)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_6() {
    let sql = "SELECT 10.01";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(1001),4,2)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_7() {
    let sql = "SELECT 10000000000000000000.00";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(1000000000000000000000),22,2)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_8() {
    let sql = "SELECT 18446744073709551615";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: UInt64(18446744073709551615)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn parse_decimals_9() {
    let sql = "SELECT 18446744073709551616";
    let options = parse_decimals_parser_options();
    let plan = logical_plan_with_options(sql, options).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Decimal128(Some(18446744073709551616),20,0)
      EmptyRelation: rows=1
    "
    );
}

// Removed: parse_ident_normalization_1 and parse_ident_normalization_2
// (required character_length and concat from pruned datafusion_functions)

#[test]
fn parse_ident_normalization_3() {
    let sql = "SELECT age FROM person";
    let parser_option = ident_normalization_parser_options_ident_normalization();
    let plan = logical_plan_with_options(sql, parser_option).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age
          TableScan: person
        "#
    );
}

#[test]
fn parse_ident_normalization_4() {
    let sql = "SELECT AGE FROM PERSON";
    let parser_option = ident_normalization_parser_options_ident_normalization();
    let plan = logical_plan_with_options(sql, parser_option).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age
          TableScan: person
        "#
    );
}

#[test]
fn within_group_rejected_for_non_ordered_set_udaf() {
    // MIN is order-sensitive by nature but does not implement the
    // ordered-set `WITHIN GROUP` opt-in. The planner must reject
    // explicit `WITHIN GROUP` syntax for functions that do not
    // advertise `supports_within_group_clause()`.
    let sql = "SELECT min(c1) WITHIN GROUP (ORDER BY c1) FROM person";
    let err = logical_plan(sql)
        .expect_err("expected planning to fail for MIN WITHIN GROUP")
        .to_string();
    assert_contains!(
        err,
        "WITHIN GROUP is only supported for ordered-set aggregate functions"
    );
}

/// WITHIN GROUP is an ordered-set aggregate's clause: a call that writes it
/// is the aggregate of its name even where a scalar function of that name
/// takes the arguments.
#[test]
fn within_group_resolves_to_the_aggregate_beside_a_scalar_of_its_name() {
    let state = MockSessionState::default()
        .with_scalar_function(Arc::new(make_udf(
            "percentile_cont",
            vec![DataType::Float64],
            DataType::Float64,
        )))
        .with_aggregate_function(percentile_cont_udaf());
    let context = MockContextProvider { state };
    let mut statements = DFParser::parse_sql_with_dialect(
        "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY age) FROM person",
        &PostgreSqlDialect {},
    )
    .unwrap();
    let plan = SqlToRel::new(&context)
        .statement_to_plan(statements.pop_front().unwrap())
        .unwrap();
    assert_contains!(plan.to_string(), "Aggregate:");
}

#[test]
fn parse_ident_normalization_5() {
    // With PG dialect, unquoted identifiers are always lowercased by the parser,
    // so PERSON becomes person regardless of enable_ident_normalization setting.
    let sql = "SELECT AGE FROM PERSON";
    let parser_option = ident_normalization_parser_options_no_ident_normalization();
    let plan = logical_plan_with_options(sql, parser_option).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age
          TableScan: person
        "#
    );
}

/// The name of a call of a function by its alias grows by one call a level,
/// however deep the calls nest.
#[test]
fn nested_calls_by_an_alias_are_named_once() {
    let step = make_udf("s.step", vec![DataType::Int32], DataType::Int32);
    let state = MockSessionState::default()
        .with_scalar_function(Arc::new(step.with_aliases(["step"])));
    let context = MockContextProvider { state };
    let name_of = |sql: &str| {
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).expect(sql);
        let plan = SqlToRel::new(&context)
            .statement_to_plan(statements.pop_front().expect(sql))
            .expect(sql);
        // The column itself is named after the function.
        assert_eq!(plan.schema().field(0).name(), "step");
        let Expr::Alias(column) = plan.expressions().remove(0) else {
            panic!("`{sql}` names no column");
        };
        column.expr.qualified_name().1
    };
    assert_eq!(
        name_of("SELECT step(step(step(age)) + 1) FROM person"),
        "step(step(step(person.age)) + Int32(1))"
    );
    let deep = 12;
    let nested = format!("{}age{}", "step(".repeat(deep), ")".repeat(deep));
    assert_eq!(
        name_of(&format!("SELECT {nested} FROM person")),
        nested.replace("age", "person.age")
    );
}

#[test]
fn qualified_function_names_use_identifier_values() {
    for (registered, query) in [
        ("public.f", "SELECT PUBLIC.F()"),
        ("public.f", "SELECT \"public\".\"f\"()"),
        ("Mixed Schema.F\"n", "SELECT \"Mixed Schema\".\"F\"\"n\"()"),
    ] {
        let state = MockSessionState::default().with_scalar_function(Arc::new(make_udf(
            registered,
            vec![],
            DataType::Utf8,
        )));
        let context = MockContextProvider { state };
        let planner = SqlToRel::new(&context);
        let mut ast =
            DFParser::parse_sql_with_dialect(query, &PostgreSqlDialect {}).unwrap();
        let plan = planner.statement_to_plan(ast.pop_front().unwrap()).unwrap();
        assert_contains!(plan.to_string(), registered);
    }
}

#[test]
fn oracle_qualified_names_and_named_arguments_keep_parser_owned_fold() {
    let udf = ScalarUDF::new_from_impl(DummyUDF {
        name: "APP.STORED_ROUTINE",
        signature: Signature::exact(vec![DataType::Int64], Volatility::Immutable)
            .with_parameter_names(vec!["ARG"])
            .unwrap(),
        return_type: DataType::Utf8,
    });
    let state = MockSessionState::default().with_scalar_function(Arc::new(udf));
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(
        &context,
        ident_normalization_parser_options_no_ident_normalization(),
    );
    let mut ast = DFParser::parse_sql_with_dialect(
        "SELECT app.stored_routine(arg => 42)",
        &OracleDialect {},
    )
    .unwrap();
    let plan = planner.statement_to_plan(ast.pop_front().unwrap()).unwrap();
    assert_contains!(plan.to_string(), "APP.STORED_ROUTINE");
}

#[test]
fn oracle_function_name_keeps_the_parser_owned_fold() {
    let state = MockSessionState::default().with_scalar_function(Arc::new(make_udf(
        "STORED_ROUTINE",
        vec![],
        DataType::Utf8,
    )));
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(
        &context,
        ident_normalization_parser_options_no_ident_normalization(),
    );
    let mut ast =
        DFParser::parse_sql_with_dialect("SELECT stored_routine()", &OracleDialect {})
            .expect("Oracle SQL should parse");
    let plan = planner
        .statement_to_plan(ast.pop_front().expect("one statement"))
        .expect("the Oracle-folded UDF name should resolve");

    assert_contains!(plan.to_string(), "STORED_ROUTINE()");
}

#[test]
fn parse_ident_normalization_6() {
    // With PG dialect, unquoted identifiers are always lowercased by the parser,
    // so UPPERCASE_test becomes uppercase_test and Id becomes id.
    // The registered table is "UPPERCASE_test" (mixed case), so it won't be found.
    let sql = "SELECT Id FROM UPPERCASE_test";
    let parser_option = ident_normalization_parser_options_no_ident_normalization();
    let err = logical_plan_with_options(sql, parser_option)
        .unwrap_err()
        .strip_backtrace();
    assert_snapshot!(
        err,
        @r#"
        Error during planning: No table named: uppercase_test found
        "#
    );
}

#[test]
fn parse_ident_normalization_7() {
    let sql = r#"SELECT "Id", lower FROM "UPPERCASE_test""#;
    let parser_option = ident_normalization_parser_options_ident_normalization();
    let plan = logical_plan_with_options(sql, parser_option).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: UPPERCASE_test.Id, UPPERCASE_test.lower
          TableScan: UPPERCASE_test
        "#
    );
}

#[test]
fn select_no_relation() {
    let plan = logical_plan("SELECT 1").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: Int32(1)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn test_real_f32() {
    let plan = logical_plan("SELECT CAST(1.1 AS REAL)").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(Float64(1.1) AS Float32)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn test_int_decimal_default() {
    let plan = logical_plan("SELECT CAST(10 AS DECIMAL)").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(Int32(10) AS Decimal128(38, 10))
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn test_int_decimal_no_scale() {
    let plan = logical_plan("SELECT CAST(10 AS DECIMAL(5))").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(Int32(10) AS Decimal128(5, 0))
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn test_tinyint() {
    let plan = logical_plan("SELECT CAST(6 AS TINYINT)").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(Int32(6) AS Int8)
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn cast_from_subquery() {
    let plan = logical_plan("SELECT CAST (a AS FLOAT) FROM (SELECT 1 AS a)").unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(a AS Float32)
      Projection: Int32(1) AS a
        EmptyRelation: rows=1
    "
    );
}

#[test]
fn try_cast_from_aggregation() {
    let plan = logical_plan("SELECT TRY_CAST(sum(age) AS FLOAT) FROM person").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: TRY_CAST(sum(person.age) AS Float32) AS sum
      Aggregate: groupBy=[[]], aggr=[[sum(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn cast_to_invalid_decimal_type_precision_0() {
    // precision == 0
    let sql = "SELECT CAST(10 AS DECIMAL(0))";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r"External error: Decimal(precision = 0, scale = 0) should satisfy `0 < precision <= 76`, and `scale <= precision`."
    );
}

#[test]
fn cast_to_invalid_decimal_type_precision_gt_38() {
    // precision > 38
    let sql = "SELECT CAST(10 AS DECIMAL(39))";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: CAST(Int32(10) AS Decimal256(39, 0))
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn cast_to_invalid_decimal_type_precision_gt_76() {
    // precision > 76
    let sql = "SELECT CAST(10 AS DECIMAL(79))";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r"External error: Decimal(precision = 79, scale = 0) should satisfy `0 < precision <= 76`, and `scale <= precision`."
    );
}

#[test]
fn cast_to_invalid_decimal_type_precision_lt_scale() {
    // precision < scale
    let sql = "SELECT CAST(10 AS DECIMAL(5, 10))";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r"External error: Decimal(precision = 5, scale = 10) should satisfy `0 < precision <= 76`, and `scale <= precision`."
    );
}

// Removed: plan_create_table_with_pk, plan_create_table_with_multi_pk,
// plan_create_table_with_unique, plan_create_table_no_pk, plan_create_table_check_constraint
// (Hive formats not supported after pruning)

#[test]
fn plan_copy_to() {
    let sql = "COPY test_decimal to 'output.csv' STORED AS CSV";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        CopyTo: format=csv output_url=output.csv options: ()
          TableScan: test_decimal
        "#
    );
}

#[test]
fn plan_explain_copy_to() {
    let sql = "EXPLAIN COPY test_decimal to 'output.csv'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Explain
          CopyTo: format=csv output_url=output.csv options: ()
            TableScan: test_decimal
        "#
    );
}

#[test]
fn plan_explain_copy_to_format() {
    let sql = "EXPLAIN COPY test_decimal to 'output.tbl' STORED AS CSV";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Explain
          CopyTo: format=csv output_url=output.tbl options: ()
            TableScan: test_decimal
        "#
    );
}

#[test]
fn plan_insert() {
    let sql =
        "insert into person (id, first_name, last_name) values (1, 'Alan', 'Turing')";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Dml: op=[Insert Into] table=[person]
      Projection: column1 AS id, column2 AS first_name, column3 AS last_name, CAST(NULL AS Int32) AS age, CAST(NULL AS Utf8) AS state, CAST(NULL AS Float64) AS salary, CAST(NULL AS Timestamp(ns)) AS birth_date, CAST(NULL AS Int32) AS 😀
        Values: (CAST(Int32(1) AS UInt32), Utf8("Alan"), Utf8("Turing"))
    "#
    );
}

/// The provided-column contract a planned INSERT records on its DML node.
fn insert_target_columns(sql: &str) -> Option<Vec<String>> {
    match logical_plan(sql).unwrap() {
        LogicalPlan::Dml(dml) => dml.target_columns,
        other => panic!("Expected a DML plan, got {other:?}"),
    }
}

/// A VALUES position every row leaves to DEFAULT is dropped from the
/// provided-column contract; the columns that remain keep the spelling the
/// statement or the relation gave them rather than being renormalized.
#[test]
fn plan_insert_default_keeps_quoted_target_columns() {
    let named = "insert into person_quoted_cols (id, \"First Name\", \"Last Name\") \
         values (DEFAULT, 'Alan', DEFAULT), (DEFAULT, 'Ada', DEFAULT)";
    assert_eq!(
        insert_target_columns(named),
        Some(vec!["First Name".to_string()])
    );

    let positional = "insert into person_quoted_cols \
         values (DEFAULT, 'Alan', 'Turing', 41, DEFAULT, 1.0, DEFAULT, DEFAULT)";
    assert_eq!(
        insert_target_columns(positional),
        Some(vec![
            "First Name".to_string(),
            "Last Name".to_string(),
            "Age".to_string(),
            "Salary".to_string(),
        ])
    );

    let short_positional =
        "insert into person_quoted_cols values (DEFAULT, 'Alan', DEFAULT)";
    assert_eq!(
        insert_target_columns(short_positional),
        Some(vec!["First Name".to_string()])
    );

    let unquoted_named =
        "insert into \"UPPERCASE_test\" (\"Id\", lower) values (DEFAULT, 1)";
    assert_eq!(
        insert_target_columns(unquoted_named),
        Some(vec!["lower".to_string()])
    );
}

/// An explicit DEFAULT for a sequence-backed column evaluates the column's
/// sequence draw wherever the write still provides the column: a VALUES
/// slot of a column another row writes, and `SET col = DEFAULT`. A column
/// every row leaves to DEFAULT drops out of the write, the host fills it,
/// and its slots draw nothing.
#[test]
fn plan_explicit_default_draws_sequence_where_the_write_provides_the_column() {
    let draw = format!("Int64({SEQUENCE_ROWS_DRAW})");
    let plan_text = |sql: &str| logical_plan(sql).unwrap().display_indent().to_string();

    let named_mixed =
        "insert into sequence_rows (id, v) values (24, 'a'), (DEFAULT, 'b')";
    assert_eq!(
        insert_target_columns(named_mixed),
        Some(vec!["id".to_string(), "v".to_string()])
    );
    assert_contains!(plan_text(named_mixed), &draw);

    let positional_mixed = "insert into sequence_rows values (24, 'a'), (DEFAULT, 'b')";
    assert_eq!(insert_target_columns(positional_mixed), None);
    assert_contains!(plan_text(positional_mixed), &draw);

    let every_row_default =
        "insert into sequence_rows (id, v) values (DEFAULT, 'a'), (DEFAULT, 'b')";
    assert_eq!(
        insert_target_columns(every_row_default),
        Some(vec!["v".to_string()])
    );
    assert!(!plan_text(every_row_default).contains(&draw));

    assert_contains!(plan_text("update sequence_rows set id = DEFAULT"), &draw);
}

/// An UPDATE records the columns its SET list assigns, in table order, and
/// computes a stored generated column again only when it assigns a column
/// the column's expression reads; otherwise the stored value stands, as
/// PostgreSQL prepares the statement. A self-assignment is an assignment.
#[test]
fn plan_update_computes_only_the_generated_columns_its_assignments_reach() {
    let update = |sql: &str| match logical_plan(sql).unwrap() {
        LogicalPlan::Dml(dml) => (dml.target_columns, dml.input.display().to_string()),
        other => panic!("Expected a DML plan, got {other:?}"),
    };

    let (assigned, projection) = update("update generated_rows set b = 7");
    assert_eq!(assigned, Some(vec!["b".to_string()]));
    assert_contains!(&projection, "generated_rows.s AS s");

    let (assigned, projection) = update("update generated_rows set b = b, a = 2");
    assert_eq!(assigned, Some(vec!["a".to_string(), "b".to_string()]));
    assert_contains!(&projection, "+ Int32(1) AS s");

    let (assigned, projection) = update("update generated_rows set a = a");
    assert_eq!(assigned, Some(vec!["a".to_string()]));
    assert_contains!(&projection, "generated_rows.a + Int32(1) AS s");

    let (assigned, projection) = update("update generated_rows set s = DEFAULT");
    assert_eq!(assigned, Some(vec!["s".to_string()]));
    assert_contains!(&projection, "generated_rows.s AS s");
}

/// An `ON CONFLICT DO UPDATE` action computes a stored generated column only
/// when it assigns a column the column's expression reads.
#[test]
fn plan_upsert_computes_only_the_generated_columns_its_assignments_reach() {
    let assigned_targets = |sql: &str| match logical_plan(sql).unwrap() {
        LogicalPlan::Dml(dml) => {
            let Some(update) = dml.conflict_update() else {
                panic!("Expected an ON CONFLICT DO UPDATE action");
            };
            update
                .assignments
                .iter()
                .map(|assignment| assignment.target.clone())
                .collect::<Vec<_>>()
        }
        other => panic!("Expected a DML plan, got {other:?}"),
    };

    assert_eq!(
        assigned_targets(
            "insert into generated_rows (a, b) values (1, 2) \
             on conflict (a) do update set b = excluded.b"
        ),
        vec!["b".to_string()]
    );
    assert_eq!(
        assigned_targets(
            "insert into generated_rows (a, b) values (1, 2) \
             on conflict (a) do update set a = excluded.a"
        ),
        vec!["a".to_string(), "s".to_string()]
    );
}

/// A virtual column the host computes on write holds no value in the row a
/// later write may keep, so an UPDATE and an `ON CONFLICT DO UPDATE` action
/// compute it whatever they assign.
#[test]
fn plan_update_computes_every_virtual_column() {
    let projection = match logical_plan("update virtual_rows set b = 7").unwrap() {
        LogicalPlan::Dml(dml) => dml.input.display().to_string(),
        other => panic!("Expected a DML plan, got {other:?}"),
    };
    assert_contains!(&projection, "virtual_rows.a + Int32(1) AS v");
    let LogicalPlan::Dml(dml) = logical_plan("update unused_virtual_rows set a = 7").unwrap() else {
        panic!("Expected a DML plan");
    };
    let LogicalPlan::Projection(slots) = dml.input.as_ref() else {
        panic!("Expected the updated row projection");
    };
    assert_eq!(slots.expr[2], lit(datafusion_common::ScalarValue::Int32(None)).alias("v"));

    let LogicalPlan::Dml(dml) = logical_plan(
        "insert into virtual_rows (a, b) values (1, 2) \
         on conflict (a) do update set b = excluded.b",
    )
    .unwrap() else {
        panic!("Expected a DML plan");
    };
    let Some(update) = dml.conflict_update() else {
        panic!("Expected an ON CONFLICT DO UPDATE action");
    };
    assert_eq!(
        update
            .assignments
            .iter()
            .map(|assignment| assignment.target.clone())
            .collect::<Vec<_>>(),
        vec!["b".to_string(), "v".to_string()]
    );
}

/// UPDATE's RETURNING reads the row as stored: a target column it names has
/// the column's own field, not the field of the value assigned to it.
#[test]
fn plan_update_returning_describes_the_column_not_the_assigned_value() {
    let plan =
        logical_plan("update typed_columns set j = 'x' returning j, id + 1 as next")
            .unwrap();
    let schema = plan.schema();
    let j = schema.field(0);
    assert_eq!(j.name(), "j");
    assert_eq!(
        j.metadata().get("pg_type").map(String::as_str),
        Some("json"),
        "{j:?}"
    );
    assert_eq!(schema.field(1).name(), "next");

    // The expressions evaluate over the same written row.
    let LogicalPlan::Dml(dml) = &plan else {
        panic!("Expected a DML plan, got {plan:?}");
    };
    let written = dml.returning_eval_schema().unwrap();
    let (_, j) = written.qualified_field_with_unqualified_name("j").unwrap();
    assert_eq!(
        j.metadata().get("pg_type").map(String::as_str),
        Some("json")
    );
}

/// `DEFAULT VALUES` re-enters INSERT planning with the already-resolved
/// target relation, which must resolve to the same relation again.
#[test]
fn plan_insert_default_values_into_quoted_table() {
    assert_eq!(
        insert_target_columns("insert into \"UPPERCASE_test\" default values"),
        Some(Vec::new())
    );
}

#[test]
fn plan_insert_no_target_columns() {
    let sql = "INSERT INTO test_decimal VALUES (1, 2), (3, 4)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Dml: op=[Insert Into] table=[test_decimal]
          Projection: column1 AS id, column2 AS price
            Values: (Int32(1), CAST(Int32(2) AS Decimal128(10, 2))), (Int32(3), CAST(Int32(4) AS Decimal128(10, 2)))
        "#
    );
}

#[test]
fn plan_create_table_interval_day_to_second() {
    let sql = "CREATE TABLE intervals (span INTERVAL DAY TO SECOND)";
    let plan = logical_plan(sql).unwrap();
    match plan {
        LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
            input,
            ..
        })) => {
            let schema = input.schema();
            assert_eq!(
                schema.field(0).data_type(),
                &DataType::Interval(IntervalUnit::MonthDayNano)
            );
        }
        other => panic!("Expected CreateMemoryTable plan, got {other:?}"),
    }
}

/// An Oracle `DEFAULT ON NULL` column is NOT NULL, as its default takes the
/// place of every NULL a write stores, and its default is the column's
/// default as a plain `DEFAULT`'s is.
#[test]
fn plan_create_table_default_on_null_column_is_not_null_with_its_default() {
    let plan = logical_plan_with_dialect(
        "CREATE TABLE t (a NUMBER(5), \
         b NUMBER(5) DEFAULT ON NULL FOR INSERT AND UPDATE 7, c NUMBER(5) DEFAULT 8)",
        &OracleDialect {},
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) = plan else {
        panic!("expected CreateMemoryTable plan");
    };
    let nullable = table
        .input
        .schema()
        .fields()
        .iter()
        .map(|field| field.is_nullable())
        .collect::<Vec<_>>();
    assert_eq!(nullable, [true, false, true]);
    let defaults = table
        .spec
        .column_defaults
        .iter()
        .map(|(_, default)| default.to_string())
        .collect::<Vec<_>>();
    assert_eq!(defaults.len(), 2);
    assert_contains!(&defaults[0], "7");
    assert_contains!(&defaults[1], "8");
}

#[test]
fn plan_create_table_as_with_no_data_keeps_schema_and_limits_input_to_zero() {
    let plan =
        logical_plan("CREATE TABLE empty_people AS SELECT id FROM person WITH NO DATA")
            .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
        input,
        ..
    })) = plan
    else {
        panic!("expected CreateMemoryTable plan");
    };
    assert_eq!(input.schema().fields().len(), 1);
    let LogicalPlan::Limit(limit) = input.as_ref() else {
        panic!("WITH NO DATA input must be limited to zero rows");
    };
    assert!(matches!(
        limit.fetch.as_deref(),
        Some(Expr::Literal(
            datafusion_common::ScalarValue::Int64(Some(0)),
            _
        ))
    ));
}

/// A column name list names a created table's leading columns; the rest keep
/// the names the query gives them.
#[test]
fn plan_create_table_as_names_its_leading_columns_from_the_column_list() {
    let plan =
        logical_plan("CREATE TABLE renamed (ident) AS SELECT id, first_name FROM person")
            .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
        input,
        ..
    })) = plan
    else {
        panic!("expected CreateMemoryTable plan");
    };
    let names = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().as_str())
        .collect::<Vec<_>>();
    assert_eq!(names, ["ident", "first_name"]);
}

/// A view or a table created from a query cannot have two columns of one
/// name, however the second came by it.
#[test]
fn created_relations_reject_a_column_named_twice() {
    for sql in [
        "CREATE VIEW twice (age) AS SELECT id, age FROM person",
        "CREATE TABLE twice (age) AS SELECT id, age FROM person",
    ] {
        let error = logical_plan(sql).unwrap_err();
        assert_contains!(
            error.strip_backtrace(),
            "column \"age\" specified more than once"
        );
    }
}

/// Where a statement's target and a column of it have one name, a dotted
/// name of the SET list names a column of the target for a host that reads it
/// as Oracle does, and a field of the column as PostgreSQL reads it.
#[test]
fn a_set_target_names_the_relation_or_a_column_first_as_the_host_does() {
    let planned = |set_target_name_before_column: bool, sql: &str| {
        let mut state = MockSessionState::default();
        state.set_target_name_before_column = set_target_name_before_column;
        let context = MockContextProvider { state };
        let planner = SqlToRel::new(&context);
        let mut ast = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        planner.statement_to_plan(ast.pop_front().unwrap())
    };
    for sql in [
        "UPDATE person AS age SET age.state = 'x'",
        "MERGE INTO person AS age USING (SELECT 1 AS k) s ON age.id = s.k \
         WHEN MATCHED THEN UPDATE SET age.state = 'x'",
    ] {
        planned(true, sql).unwrap();
        let error = planned(false, sql).unwrap_err();
        assert_contains!(error.strip_backtrace(), "field target");
    }
    for sql in [
        "UPDATE person SET person.state = 'x'",
        "UPDATE person AS age SET age = 5",
    ] {
        planned(true, sql).unwrap();
        planned(false, sql).unwrap();
    }
}

/// `sql` planned for a host whose INSERT targets every column of its
/// relation when it writes no column list.
fn every_column_insert_plan(sql: &str) -> Result<LogicalPlan> {
    let mut state = MockSessionState::default();
    state.insert_targets_every_column = true;
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let mut ast = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    planner.statement_to_plan(ast.pop_front().unwrap())
}

/// A host whose INSERT targets every column refuses a positional source
/// narrower than the relation, VALUES or a query, which PostgreSQL's INSERT
/// pads with the remaining columns' defaults; an exact source plans, and a
/// wider one or a mismatched column list is refused as before.
#[test]
fn an_insert_targeting_every_column_refuses_a_narrower_source() {
    for sql in [
        "INSERT INTO column_defaults VALUES (1)",
        "INSERT INTO column_defaults VALUES (1, 'a')",
        "INSERT INTO column_defaults SELECT 1",
        "INSERT INTO column_defaults SELECT 1, 'a'",
    ] {
        logical_plan(sql).unwrap();
        let error = every_column_insert_plan(sql).unwrap_err();
        assert_contains!(
            error.strip_backtrace(),
            "INSERT has more target columns than expressions"
        );
    }
    for sql in [
        "INSERT INTO column_defaults VALUES (1, 'a', 2)",
        "INSERT INTO column_defaults SELECT 1, 'a', 2",
        "INSERT INTO column_defaults (id) VALUES (1)",
    ] {
        every_column_insert_plan(sql).unwrap();
    }
    for (sql, message) in [
        (
            "INSERT INTO column_defaults VALUES (1, 'a', 2, 3)",
            "INSERT has more expressions than target columns",
        ),
        (
            "INSERT INTO column_defaults (id, tag) VALUES (1)",
            "INSERT has more target columns than expressions",
        ),
    ] {
        let error = every_column_insert_plan(sql).unwrap_err();
        assert_contains!(error.strip_backtrace(), message);
    }
}

fn definition_plan(sql: &str) -> LogicalPlan {
    let mut state = MockSessionState::default();
    state.plans_definitions_as_written = true;
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let mut ast = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).unwrap();
    planner.statement_to_plan(ast.pop_front().unwrap()).unwrap()
}

/// Planned to be printed back, a query keeps its WITH list: every item with
/// the query it wrote, a recursive one as the UNION of its terms, each
/// reference to an item a reference by name. A WITH RECURSIVE list puts each
/// item after the items it reads, moving the first item whose dependencies
/// are placed into the next position as PostgreSQL's topological sort does.
#[test]
fn a_definition_keeps_its_with_list_as_written() {
    let plan = definition_plan(
        "WITH RECURSIVE a AS (SELECT n FROM nums), b AS (SELECT n FROM nums), \
         nums(n) AS (VALUES (1) UNION ALL SELECT n + 1 FROM nums WHERE n < 5), \
         unread AS MATERIALIZED (SELECT 1 AS one) \
         SELECT x.n FROM a x",
    );
    assert_snapshot!(plan, @r"
    WithQuery: RECURSIVE nums, b, a, unread
      Projection: x.n
        SubqueryAlias: x
          CteReference: a
      Union
        Values: (Int32(1))
        Projection: nums.n + Int32(1)
          Filter: nums.n < Int32(5)
            CteReference: nums
      Projection: nums.n
        CteReference: nums
      Projection: nums.n
        CteReference: nums
      Projection: Int32(1) AS one
        EmptyRelation: rows=1
    ");
    let with = as_definition_node::<WithQuery>(&plan).unwrap();
    let items = with
        .items
        .iter()
        .map(|item| {
            (
                item.name.as_str(),
                item.column_names.clone(),
                item.materialized,
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(
        items,
        [
            ("nums", vec!["n".to_string()], None),
            ("b", vec![], None),
            ("a", vec![], None),
            ("unread", vec![], Some(true)),
        ]
    );
}

/// Planned to be printed back, a data-modifying WITH item is the write it
/// wrote, kept in the list; a reference to it reads the write's RETURNING
/// columns under the item's column names, and the statement's own write is
/// written too, as PostgreSQL keeps both in a SQL-standard routine body.
#[test]
fn a_definition_keeps_a_data_modifying_with_item_as_written() {
    let plan = definition_plan(
        "WITH d(gone) AS (DELETE FROM j1 WHERE j1_id > 2 RETURNING j1_id) \
         UPDATE j2 SET j2_string = 'x' WHERE j2_id IN (SELECT gone FROM d)",
    );
    let with = as_definition_node::<WithQuery>(&plan).unwrap();
    let items = with.items_with_plans().collect::<Vec<_>>();
    assert_eq!(items.len(), 1);
    let (item, write) = items[0];
    assert_eq!(item.name, "d");
    assert_eq!(item.column_names, vec!["gone".to_string()]);
    let write = WrittenDml::of(write).unwrap();
    assert_eq!(write.op, WrittenDmlOp::Delete);
    assert_eq!(write.returning.len(), 1);
    let body = WrittenDml::of(with.query()).unwrap();
    assert_eq!(body.op, WrittenDmlOp::Update);
}

/// A data-modifying WITH item planned as written names no more columns
/// than its RETURNING list gives it.
#[test]
fn a_written_data_modifying_with_item_has_its_returning_columns() {
    let mut state = MockSessionState::default();
    state.plans_definitions_as_written = true;
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let mut ast = DFParser::parse_sql_with_dialect(
        "WITH d(a, b) AS (DELETE FROM j1 RETURNING j1_id) SELECT a FROM d",
        &PostgreSqlDialect {},
    )
    .unwrap();
    let error = planner
        .statement_to_plan(ast.pop_front().unwrap())
        .unwrap_err();
    assert_contains!(
        error.strip_backtrace(),
        "WITH query \"d\" has 1 columns available but 2 columns specified"
    );
}

/// Planned to be printed back, a MERGE keeps its target, its source as a
/// FROM item, its join condition and each clause as written: the kind of
/// rows it acts on (`WHEN NOT MATCHED` is `BY TARGET`), its condition, and
/// its action, an INSERT naming the target's leading columns when it names
/// none. The node rebuilds from its own parts unchanged; a MERGE under a
/// WITH list is kept the same way.
#[test]
fn a_definition_keeps_a_merge_as_written() {
    let plan = definition_plan(
        "MERGE INTO j1 t USING j2 s ON t.j1_id = s.j2_id \
         WHEN MATCHED AND s.j2_string IS NULL THEN DELETE \
         WHEN MATCHED THEN UPDATE SET j1_string = s.j2_string \
         WHEN NOT MATCHED THEN INSERT VALUES (s.j2_id, s.j2_string) \
         WHEN NOT MATCHED BY SOURCE THEN DO NOTHING",
    );
    let merge = WrittenDml::of(&plan).unwrap();
    assert_eq!(merge.op, WrittenDmlOp::Merge);
    assert_eq!(merge.relations.len(), 1);
    assert!(merge.filter.is_some());
    let clauses = &merge.merge.as_ref().unwrap().clauses;
    assert_eq!(
        clauses.iter().map(|clause| clause.kind).collect::<Vec<_>>(),
        [
            WrittenMergeKind::Matched,
            WrittenMergeKind::Matched,
            WrittenMergeKind::NotMatchedByTarget,
            WrittenMergeKind::NotMatchedBySource,
        ]
    );
    assert!(clauses[0].predicate.is_some());
    assert!(matches!(clauses[0].action, WrittenMergeAction::Delete));
    assert!(matches!(&clauses[1].action, WrittenMergeAction::Update(set) if set.len() == 1));
    assert!(matches!(
        &clauses[2].action,
        WrittenMergeAction::Insert { columns, values: Some(values), .. }
            if columns == &["j1_id".to_string(), "j1_string".to_string()] && values.len() == 2
    ));
    assert!(matches!(clauses[3].action, WrittenMergeAction::Nothing));
    let rebuilt = merge
        .with_exprs_and_inputs(
            merge.expressions(),
            merge.inputs().into_iter().cloned().collect(),
        )
        .unwrap();
    assert_eq!(&rebuilt, merge);

    let with = definition_plan(
        "WITH m AS (MERGE INTO j1 USING j2 ON j1.j1_id = j2.j2_id \
         WHEN NOT MATCHED THEN INSERT VALUES (j2.j2_id, 'w') RETURNING j1.j1_id) \
         SELECT j1_id FROM m",
    );
    let with = as_definition_node::<WithQuery>(&with).unwrap();
    let (_, item) = with.items_with_plans().next().unwrap();
    assert_eq!(WrittenDml::of(item).unwrap().op, WrittenDmlOp::Merge);
    assert_eq!(item.schema().fields().len(), 1);
}

/// A view over one relation writes and reads the base column each output
/// name stands for, decided on the planned body; a derived table is no
/// relation read directly.
#[test]
fn an_updatable_view_maps_its_outputs_to_base_columns() {
    let derived = logical_plan(
        "CREATE VIEW derived AS SELECT d.a FROM (SELECT j1_id AS a FROM j1) AS d",
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateView(derived)) = derived else {
        panic!("expected CreateView plan");
    };
    assert!(matches!(
        derived.spec.updatability,
        CreateViewUpdatability::NotUpdatable(_)
    ));
    let plan =
        logical_plan("CREATE VIEW renamed AS SELECT x.j1_id AS a FROM j1 AS x WHERE x.j1_id > 1")
            .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateView(create)) = plan else {
        panic!("expected CreateView plan");
    };
    let CreateViewUpdatability::Updatable {
        columns,
        restriction,
        ..
    } = create.spec.updatability
    else {
        panic!("expected an updatable view");
    };
    let columns = columns
        .iter()
        .map(|column| {
            (
                column.name.as_str(),
                column.write_source.as_deref(),
                column.read_expression.to_string(),
            )
        })
        .collect::<Vec<_>>();
    assert_eq!(columns, [("a", Some("j1_id"), "j1_id".to_string())]);
    assert_eq!(
        restriction.map(|restriction| restriction.to_string()),
        Some("j1_id > Int32(1)".to_string())
    );
}

fn created_view_updatability(sql: &str) -> CreateViewUpdatability {
    match logical_plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}")) {
        LogicalPlan::Ddl(DdlStatement::CreateView(create)) => create.spec.updatability,
        other => panic!("{sql} planned {other}"),
    }
}

/// PostgreSQL 18.6: a WITH clause, read or not, makes a view not automatically updatable, as
/// any LIMIT, OFFSET or FETCH clause does, `OFFSET 0` and `LIMIT ALL`
/// included. The reason reported is the first of DISTINCT, GROUP BY, HAVING,
/// a set operation (UNION, INTERSECT or EXCEPT, with or without ALL), WITH,
/// LIMIT or OFFSET, an aggregate, a window function, and a FROM clause that
/// is not one relation. A derived table and VALUES are no relation read
/// directly; a parenthesized query has the clauses it encloses.
#[test]
fn views_are_not_updatable_for_the_reason_postgresql_reports() {
    for (sql, reason) in [
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT j1_id FROM j1",
            CreateViewNotUpdatable::WithClause,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT j1_id FROM j1) SELECT j1_id FROM q",
            CreateViewNotUpdatable::WithClause,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT DISTINCT j1_id FROM j1",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT j1_id FROM j1 LIMIT 1",
            CreateViewNotUpdatable::WithClause,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT count(*) AS n FROM j1",
            CreateViewNotUpdatable::WithClause,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT j1_id FROM j1 GROUP BY j1_id",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) \
             SELECT count(*) AS n FROM j1 HAVING count(*) > 0",
            CreateViewNotUpdatable::Having,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) SELECT a.j1_id FROM j1 a, j1 b",
            CreateViewNotUpdatable::WithClause,
        ),
        (
            "CREATE VIEW v AS SELECT DISTINCT j1_id FROM j1 LIMIT 1",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n FROM j1 LIMIT 1",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT a.j1_id FROM j1 a, j1 b OFFSET 0",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 ORDER BY j1_id OFFSET 0",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 OFFSET 0",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 LIMIT ALL",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 LIMIT NULL",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 FETCH FIRST 1 ROWS ONLY",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS SELECT * FROM (SELECT * FROM j1) s",
            CreateViewNotUpdatable::NotARelation,
        ),
        (
            "CREATE VIEW v AS SELECT * FROM (SELECT * FROM j1 ORDER BY j1_id) s",
            CreateViewNotUpdatable::NotARelation,
        ),
        // A derived table's `OFFSET 0` is no clause of
        // the view's, and the view still reads no relation directly.
        (
            "CREATE VIEW v AS SELECT * FROM (SELECT * FROM j1 ORDER BY j1_id OFFSET 0) s",
            CreateViewNotUpdatable::NotARelation,
        ),
        (
            "CREATE VIEW v AS SELECT s.a, s.b FROM (SELECT j1_id, j1_string FROM j1) AS s(a, b)",
            CreateViewNotUpdatable::NotARelation,
        ),
        (
            "CREATE VIEW v AS SELECT DISTINCT j1_id, j1_string FROM j1",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "CREATE VIEW v AS VALUES (1, 2)",
            CreateViewNotUpdatable::NotARelation,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 GROUP BY j1_id",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 GROUP BY j1_id HAVING count(*) > 1",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS SELECT 1 AS one FROM j1 HAVING count(*) > 0",
            CreateViewNotUpdatable::Having,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n FROM j1 HAVING count(*) > 0",
            CreateViewNotUpdatable::Having,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n FROM j1",
            CreateViewNotUpdatable::Aggregate,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n, row_number() OVER () AS r FROM j1",
            CreateViewNotUpdatable::Aggregate,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id, row_number() OVER () AS r FROM j1",
            CreateViewNotUpdatable::WindowFunction,
        ),
        (
            "CREATE VIEW v AS SELECT DISTINCT j1_id FROM j1 GROUP BY j1_id",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) \
             SELECT j1_id FROM j1 GROUP BY j1_id HAVING count(*) > 1",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 GROUP BY j1_id LIMIT 1",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n FROM j1 HAVING count(*) > 0 LIMIT 1",
            CreateViewNotUpdatable::Having,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 UNION SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 UNION ALL SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 INTERSECT SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 EXCEPT SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS WITH q AS (SELECT 1 AS z) \
             SELECT j1_id FROM j1 UNION SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS SELECT j1_id FROM j1 UNION SELECT j1_id FROM j1 LIMIT 1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "CREATE VIEW v AS SELECT a.j1_id FROM j1 a, j1 b GROUP BY a.j1_id",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "CREATE VIEW v AS SELECT count(*) AS n FROM j1 a, j1 b",
            CreateViewNotUpdatable::Aggregate,
        ),
        (
            "CREATE VIEW v AS (SELECT j1_id FROM j1 LIMIT 1)",
            CreateViewNotUpdatable::LimitOffset,
        ),
        (
            "CREATE VIEW v AS (SELECT j1_id FROM j1 GROUP BY j1_id)",
            CreateViewNotUpdatable::GroupBy,
        ),
    ] {
        assert_eq!(
            created_view_updatability(sql),
            CreateViewUpdatability::NotUpdatable(reason),
            "{sql}"
        );
    }
}

/// PostgreSQL 18.6: one relation read under its name, an
/// alias, or an alias that renames its columns (`t AS x(p, q)`, every column
/// or the first ones) is automatically updatable, as `TABLE t` and a sorted
/// query are; each view column writes the base column it renames, by the
/// base column's name.
#[test]
fn a_view_over_one_relation_writes_its_base_columns_by_their_names() {
    for (sql, expected) in [
        (
            "CREATE VIEW v AS SELECT a, b FROM j1 AS x(a, b)",
            &[("a", "j1_id"), ("b", "j1_string")][..],
        ),
        (
            "CREATE VIEW v AS SELECT q, p FROM j1 AS x(p, q)",
            &[("q", "j1_string"), ("p", "j1_id")][..],
        ),
        (
            "CREATE VIEW v AS SELECT p, j1_string FROM j1 AS x(p)",
            &[("p", "j1_id"), ("j1_string", "j1_string")][..],
        ),
        (
            "CREATE VIEW v AS SELECT x.j1_id, x.j1_string FROM j1 AS x",
            &[("j1_id", "j1_id"), ("j1_string", "j1_string")][..],
        ),
        (
            "CREATE VIEW v AS SELECT j1_id, j1_string FROM j1 ORDER BY j1_id",
            &[("j1_id", "j1_id"), ("j1_string", "j1_string")][..],
        ),
        (
            "CREATE VIEW v AS TABLE j1",
            &[("j1_id", "j1_id"), ("j1_string", "j1_string")][..],
        ),
    ] {
        let CreateViewUpdatability::Updatable {
            source, columns, ..
        } = created_view_updatability(sql)
        else {
            panic!("{sql}: one relation read directly is updatable");
        };
        assert_eq!(source.table(), "j1", "{sql}");
        assert_eq!(
            columns
                .iter()
                .map(|column| (column.name.as_str(), column.write_source.as_deref()))
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(|(name, base)| (*name, Some(*base)))
                .collect::<Vec<_>>(),
            "{sql}"
        );
    }
    let CreateViewUpdatability::Updatable { restriction, .. } =
        created_view_updatability("CREATE VIEW v AS SELECT p FROM j1 AS x(p) WHERE p > 1")
    else {
        panic!("a restricted renamed relation is updatable");
    };
    assert_eq!(
        restriction.map(|restriction| restriction.to_string()),
        Some("j1_id > Int32(1)".to_string())
    );
}

/// `query` decided under Oracle's rules, on its planned body and the clauses
/// it wrote.
fn oracle_view_updatability(query: &str) -> CreateViewUpdatability {
    let body = logical_plan(query).unwrap_or_else(|error| panic!("{query}: {error}"));
    let mut statements =
        DFParser::parse_sql_with_dialect(query, &PostgreSqlDialect {}).unwrap();
    let clauses = match statements.pop_front() {
        Some(datafusion_sql::parser::Statement::Statement(statement)) => {
            match &*statement {
                sqlparser::ast::Statement::Query(written) => QueryClauses::of(written),
                other => panic!("{query} is not a query: {other}"),
            }
        }
        other => panic!("{query} is not a query: {other:?}"),
    };
    view_updatability(&body, clauses, ViewUpdateRules::Oracle)
        .unwrap_or_else(|error| panic!("{query}: {error}"))
}

/// Oracle 23ai: a view over one
/// table carries writes whether it reads the table directly, under an alias,
/// through a derived table or a WITH query, or sorted; each view column
/// writes the base column it is, and a computed column writes none while
/// the view stays writable through the others. Each level's WHERE restricts
/// the rows written, the outermost first.
#[test]
fn oracle_views_over_one_table_write_its_columns() {
    for (query, expected) in [
        (
            "SELECT j1_id, j1_string FROM j1",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
        (
            "SELECT j1_id, j1_id + 1 AS nxt FROM j1",
            &[("j1_id", Some("j1_id")), ("nxt", None)][..],
        ),
        (
            "SELECT j1_id, j1_string FROM j1 WHERE j1_id > 0",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
        (
            "WITH w AS (SELECT j1_id, j1_string FROM j1) SELECT j1_id, j1_string FROM w",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
        (
            "WITH w AS (SELECT j1_id FROM j1 WHERE j1_id > 0) \
             SELECT t.j1_id, t.j1_string FROM j1 t WHERE t.j1_id IN (SELECT j1_id FROM w)",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
        (
            "SELECT j1_id, j1_string FROM j1 ORDER BY j1_string",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1) d",
            &[("j1_id", Some("j1_id"))][..],
        ),
        (
            "SELECT k, s FROM (SELECT j1_id AS k, j1_string AS s FROM j1) d",
            &[("k", Some("j1_id")), ("s", Some("j1_string"))][..],
        ),
        (
            "SELECT k, nxt FROM (SELECT j1_id AS k, j1_id + 1 AS nxt FROM j1 WHERE j1_id > 0) d",
            &[("k", Some("j1_id")), ("nxt", None)][..],
        ),
        (
            "SELECT * FROM j1 x",
            &[("j1_id", Some("j1_id")), ("j1_string", Some("j1_string"))][..],
        ),
    ] {
        let CreateViewUpdatability::Updatable {
            source, columns, ..
        } = oracle_view_updatability(query)
        else {
            panic!("{query}: a view over one table carries writes");
        };
        assert_eq!(source.table(), "j1", "{query}");
        assert_eq!(
            columns
                .iter()
                .map(|column| (column.name.as_str(), column.write_source.as_deref()))
                .collect::<Vec<_>>(),
            expected,
            "{query}"
        );
    }
    let CreateViewUpdatability::Updatable {
        columns,
        restriction,
        ..
    } = oracle_view_updatability(
        "SELECT k FROM (SELECT j1_id AS k FROM j1 WHERE j1_id > 1) d WHERE k < 5",
    )
    else {
        panic!("restricted derived tables over one table carry writes");
    };
    assert_eq!(columns[0].read_expression.to_string(), "j1_id");
    assert_eq!(
        restriction.map(|restriction| restriction.to_string()),
        Some("j1_id < Int32(5) AND j1_id > Int32(1)".to_string())
    );
}

/// Oracle 23ai: why a view over
/// one table carries no write, in the reasons that choose Oracle's error.
/// GROUP BY, an aggregate, an analytic function (the bound form of ROWNUM in
/// the select list), a FETCH clause or the row limit a ROWNUM bound in WHERE
/// binds as, UNION ALL and DISTINCT (a key in the select list or not, at
/// the top or in a derived table) carry none (ORA-01732). An OFFSET, and a
/// derived table with a row limit (the bound form of ROWNUM inside a derived
/// table), an offset or an ORDER BY of its own, leave no column of the table
/// (ORA-01733, ORA-01752). A join is outside the single-table rules.
#[test]
fn oracle_views_carry_no_write_for_the_reason_oracle_reports() {
    for (query, reason) in [
        (
            "SELECT j1_id, count(*) AS n FROM j1 GROUP BY j1_id",
            CreateViewNotUpdatable::GroupBy,
        ),
        (
            "SELECT count(*) AS n, max(j1_id) AS mx FROM j1",
            CreateViewNotUpdatable::Aggregate,
        ),
        (
            "SELECT j1_id, row_number() OVER (ORDER BY j1_id) AS rn FROM j1",
            CreateViewNotUpdatable::WindowFunction,
        ),
        (
            "SELECT j1_id, row_number() OVER () AS rn FROM j1",
            CreateViewNotUpdatable::WindowFunction,
        ),
        (
            "SELECT j1_id FROM j1 LIMIT 10",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM j1 ORDER BY j1_id FETCH FIRST 10 ROWS ONLY",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM j1 FETCH FIRST 10 ROWS ONLY",
            CreateViewNotUpdatable::RowLimit,
        ),
        (
            "SELECT j1_id FROM j1 ORDER BY j1_id OFFSET 0 ROWS",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM j1 OFFSET 1 ROWS",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 LIMIT 10) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 OFFSET 1 ROWS) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        // An ordered derived table, with or without `OFFSET 0 ROWS`
        // (ORA-01733).
        (
            "SELECT k, nxt FROM (SELECT j1_id AS k, j1_id + 1 AS nxt FROM j1 ORDER BY j1_id) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 ORDER BY j1_id OFFSET 0 ROWS) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM (SELECT j1_id FROM j1 OFFSET 0 ROWS) d",
            CreateViewNotUpdatable::UnmergeableRowSource,
        ),
        (
            "SELECT j1_id FROM j1 UNION ALL SELECT j1_id FROM j1",
            CreateViewNotUpdatable::SetOperation,
        ),
        (
            "SELECT DISTINCT j1_id, j1_string FROM j1",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "SELECT DISTINCT j1_string FROM j1",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "SELECT j1_id FROM (SELECT DISTINCT j1_id FROM j1) d",
            CreateViewNotUpdatable::Distinct,
        ),
        (
            "WITH w AS (SELECT j1_id, count(*) AS n FROM j1 GROUP BY j1_id) SELECT j1_id FROM w",
            CreateViewNotUpdatable::Aggregate,
        ),
        (
            "SELECT a.j1_id FROM j1 a JOIN j1 b ON a.j1_id = b.j1_id",
            CreateViewNotUpdatable::Join,
        ),
    ] {
        assert_eq!(
            oracle_view_updatability(query),
            CreateViewUpdatability::NotUpdatable(reason),
            "{query}"
        );
    }
}

/// A dialect's names for unaliased select items, as PostgreSQL names them in
/// the cases the tests plan: a function call after the function, anything
/// else `?column?`.
fn postgres_output_name(expr: &sqlparser::ast::Expr) -> Option<String> {
    match expr {
        sqlparser::ast::Expr::Function(function) => Some(function.name.to_string()),
        _ => Some("?column?".to_string()),
    }
}

fn output_names(sql: &str) -> Vec<String> {
    let mut state = MockSessionState::default().with_aggregate_function(count_udaf());
    state.implicit_output_names = Some(postgres_output_name);
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let mut ast = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {}).unwrap();
    let plan = planner.statement_to_plan(ast.pop_front().unwrap()).unwrap();
    plan.schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

/// An unaliased item names its column as the dialect names a result column,
/// beside a wildcard and inside a derived table alike, and a column reference
/// keeps its column's name. Two items the dialect gives one name both take it,
/// the second under the `name:N` field name a repeated output takes.
#[test]
fn unaliased_items_take_the_names_the_dialect_gives_them() {
    assert_eq!(
        output_names("SELECT *, j1_id + 1 FROM j1"),
        ["j1_id", "j1_string", "?column?"]
    );
    assert_eq!(
        output_names(
            "SELECT * FROM (SELECT j1_id, j1_id + 1, count(*) FROM j1 GROUP BY j1_id) AS s"
        ),
        ["j1_id", "?column?", "count"]
    );
    assert_eq!(
        output_names("SELECT j1_id + 1, j1_id + 2 FROM j1"),
        ["?column?", "?column?:1"]
    );
}

/// Planned to be printed back, a FROM item's column alias list stays over the
/// relation it renames, its columns past the list keeping their own names.
#[test]
fn a_definition_keeps_a_column_alias_list_over_its_relation() {
    let plan = definition_plan("SELECT x.a, x.j1_string FROM j1 AS x(a)");
    assert_snapshot!(plan, @r"
    Projection: x.a, x.j1_string
      AliasedRelation: x(a, j1_string)
        TableScan: j1
    ");
}

#[test]
fn plan_inline_primary_key_preserves_quoted_column_identity() {
    let plan =
        logical_plan(r#"CREATE TABLE "Person" ("Id" INT PRIMARY KEY, "Name" TEXT)"#)
            .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) = plan else {
        panic!("expected CreateMemoryTable plan");
    };
    assert_eq!(table.input.schema().field(0).name(), "Id");
    assert!(matches!(
        table.constraints.clone().into_iter().next(),
        Some(datafusion_common::Constraint::PrimaryKey(columns)) if columns == vec![0]
    ));
}

#[test]
fn create_table_like_splices_fields_and_rebases_each_source_constraint() {
    let plan = logical_plan(
        "CREATE TABLE copied (\
         head TEXT, \
         LIKE like_left INCLUDING INDEXES, \
         middle TEXT, \
         LIKE like_right INCLUDING INDEXES, \
         tail TEXT, \
         UNIQUE (left_value, right_key))",
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) = plan else {
        panic!("expected CreateMemoryTable plan");
    };

    assert_eq!(
        table.input.schema().field_names(),
        vec![
            "head",
            "left_key",
            "left_value",
            "middle",
            "right_value",
            "right_key",
            "tail",
        ]
    );
    assert_eq!(
        table.constraints.clone().into_iter().collect::<Vec<_>>(),
        vec![
            datafusion_common::Constraint::Unique {
                columns: vec![2, 5],
                nulls_distinct: datafusion_common::NullsDistinct::Distinct,
            },
            datafusion_common::Constraint::PrimaryKey(vec![1]),
            datafusion_common::Constraint::Unique {
                columns: vec![2],
                nulls_distinct: datafusion_common::NullsDistinct::Distinct,
            },
            datafusion_common::Constraint::PrimaryKey(vec![4]),
            datafusion_common::Constraint::Unique {
                columns: vec![5],
                nulls_distinct: datafusion_common::NullsDistinct::Distinct,
            },
        ]
    );
}

#[test]
fn create_table_like_options_collapse_in_sql_order_before_provider_resolution() {
    let plan = logical_plan(
        "CREATE TABLE copied (LIKE like_left \
         INCLUDING ALL \
         EXCLUDING DEFAULTS \
         EXCLUDING INDEXES \
         INCLUDING DEFAULTS \
         EXCLUDING COMMENTS)",
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) = plan else {
        panic!("expected CreateMemoryTable plan");
    };

    let field = table.input.schema().field(0);
    let metadata = field.metadata();
    assert_eq!(
        metadata.get("like.defaults").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        metadata.get("like.constraints").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        metadata.get("like.indexes").map(String::as_str),
        Some("false")
    );
    assert_eq!(
        metadata.get("like.identity").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        metadata.get("like.generated").map(String::as_str),
        Some("true")
    );
    assert_eq!(
        metadata.get("like.comments").map(String::as_str),
        Some("false")
    );
    assert_eq!(
        metadata.get("like.storage").map(String::as_str),
        Some("true")
    );
    assert_eq!(table.column_defaults.len(), 1);
    assert!(table.constraints.iter().any(|constraint| {
        matches!(constraint, datafusion_common::Constraint::Check { .. })
    }));
    assert!(!table.constraints.iter().any(|constraint| {
        matches!(
            constraint,
            datafusion_common::Constraint::PrimaryKey(_)
                | datafusion_common::Constraint::Unique { .. }
        )
    }));
}

#[test]
fn create_table_like_ctas_keeps_the_declared_schema_and_provider_metadata() {
    let plan = logical_plan(
        "CREATE TABLE copied (LIKE like_left INCLUDING ALL) \
         AS SELECT CAST(NULL AS INT), CAST(NULL AS TEXT)",
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) = plan else {
        panic!("expected CreateMemoryTable plan");
    };

    let schema = table.input.schema();
    assert_eq!(schema.field_names(), vec!["left_key", "left_value"]);
    assert!(!schema.field(0).is_nullable());
    assert!(!schema.field(1).is_nullable());
    assert_eq!(
        schema
            .field(0)
            .metadata()
            .get("like.generated")
            .map(String::as_str),
        Some("true")
    );
}

#[test]
fn plan_oracle_data_types() {
    let sql = "CREATE TABLE oracle_types (
        n NCHAR(10),
        v VARCHAR2(20),
        nv NVARCHAR2(20),
        c NCLOB,
        r RAW(16),
        lr LONG RAW,
        f BFILE,
        i INTERVAL YEAR(4) TO MONTH
    )";
    let plan = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
        input,
        ..
    })) = plan
    else {
        panic!("Expected CreateMemoryTable plan");
    };

    let actual = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        actual,
        vec![
            DataType::Utf8View,
            DataType::Utf8View,
            DataType::Utf8View,
            DataType::Utf8View,
            DataType::Binary,
            DataType::Binary,
            DataType::Binary,
            DataType::Interval(IntervalUnit::MonthDayNano),
        ]
    );
}

/// A virtual column whose generation expression determines its type may
/// qualify a column with the table being created, as it may once the table
/// exists: `v GENERATED ALWAYS AS (t.n) VIRTUAL` is of `n`'s type.
#[test]
fn plan_oracle_virtual_column_reading_a_column_qualified_by_its_table() {
    let plan = logical_plan_with_dialect(
        "CREATE TABLE t (n INT, v GENERATED ALWAYS AS (t.n) VIRTUAL)",
        &OracleDialect {},
    )
    .unwrap();
    let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
        input,
        ..
    })) = plan
    else {
        panic!("Expected CreateMemoryTable plan");
    };
    let fields = input.schema().fields();
    assert!(fields[1].name().eq_ignore_ascii_case("v"), "{fields:?}");
    assert_eq!(fields[1].data_type(), fields[0].data_type());
}

#[test]
fn plan_oracle_alternative_quoted_string() {
    let plan =
        logical_plan_with_dialect("SELECT q'[oracle text]'", &OracleDialect {}).unwrap();
    assert_contains!(plan.to_string(), "Utf8(\"oracle text\")");
}

#[test]
fn plan_oracle_qualify_and_unparse() {
    let sql = "SELECT id, SUM(age) OVER (ORDER BY id) AS running_age
        FROM person
        QUALIFY running_age > 0";
    let plan = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap();
    assert_contains!(plan.to_string(), "Filter:");

    let statement = plan_to_sql(&plan).unwrap();
    let sqlparser::ast::Statement::Query(query) = statement else {
        panic!("Expected query statement");
    };
    let sqlparser::ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("Expected SELECT query");
    };
    assert!(select.qualify.is_some());
}

/// The variables or binds `RETURNING ... INTO` stores the returned row in are
/// the procedural unit's; the statement plans the list alone.
#[test]
fn oracle_returning_into_plans_the_returning_list() {
    let sql = "UPDATE person SET age = age + 1 RETURNING age INTO :new_age";
    let LogicalPlan::Dml(dml) = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap()
    else {
        panic!("expected DML plan");
    };
    assert_eq!(dml.returning_columns.as_deref().map(<[String]>::len), Some(1));
    assert_eq!(dml.output_schema.field(0).data_type(), &DataType::Int32);
}

#[test]
fn reject_oracle_with_plsql_declarations_during_planning() {
    let sql = "WITH FUNCTION twice(n NUMBER) RETURN NUMBER IS
        BEGIN RETURN n * 2; END;
        SELECT twice(21) FROM dual";
    let error = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap_err();
    assert_contains!(
        error.strip_backtrace(),
        "Oracle PL/SQL declarations in WITH are not supported"
    );
}

#[test]
fn reject_unsupported_oracle_statement_options_during_planning() {
    let cases = [
        (
            "INSERT INTO person SELECT * FROM person \
             LOG ERRORS REJECT LIMIT 5",
            "Oracle DML error logging is not supported",
        ),
        (
            "UPDATE person SET age = age + 1 \
             LOG ERRORS ('raise') REJECT LIMIT UNLIMITED",
            "Oracle DML error logging is not supported",
        ),
        (
            "MERGE INTO person p
             USING person s
             ON (p.id = s.id)
             WHEN MATCHED THEN UPDATE SET p.age = s.age
             LOG ERRORS REJECT LIMIT UNLIMITED",
            "Oracle DML error logging is not supported",
        ),
        (
            "CREATE OR REPLACE FORCE VIEW active_people AS SELECT id FROM person",
            "Oracle CREATE VIEW options are not supported",
        ),
    ];

    for (sql, expected) in cases {
        let error = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap_err();
        assert_contains!(error.strip_backtrace(), expected);
    }
}

#[test]
fn common_create_view_shape_plans_under_oracle_dialect() {
    logical_plan_with_dialect(
        "CREATE VIEW active_people AS SELECT id FROM person",
        &OracleDialect {},
    )
    .expect("common CREATE VIEW should not be rejected as an Oracle option");
}

#[test]
fn oracle_decode_lowers_from_typed_arguments_without_changing_postgres_decode() {
    let oracle = logical_plan_with_dialect(
        "SELECT DECODE(id, 1, 'one', NULL, 'null-id', 'other') FROM person",
        &OracleDialect {},
    )
    .expect("Oracle DECODE should lower before scalar-function lookup");
    let plan = format!("{oracle:?}");
    assert_contains!(plan, "IsNotDistinctFrom");

    let postgres = logical_plan_with_dialect(
        "SELECT DECODE(id, 1, 'one', 'other') FROM person",
        &PostgreSqlDialect {},
    )
    .expect_err("PostgreSQL must not acquire Oracle DECODE semantics");
    assert!(!postgres.to_string().contains("IsNotDistinctFrom"));
}

#[test]
fn preserve_oracle_merge_action_predicates() {
    let sql = "MERGE INTO person p
        USING person s
        ON (p.id = s.id)
        WHEN MATCHED THEN UPDATE SET p.age = s.age
            WHERE s.age > 10
            DELETE WHERE s.age < 0
        WHEN NOT MATCHED THEN INSERT (id, age) VALUES (s.id, s.age)
            WHERE s.age > 0";
    let plan = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap();
    let LogicalPlan::Merge(merge) = &plan else {
        panic!("Expected MERGE plan");
    };
    let LogicalMergeAction::Update(update) = &merge.clauses[0].action else {
        panic!("Expected UPDATE action");
    };
    assert!(update.update_predicate.is_some());
    assert!(update.delete_predicate.is_some());
    let LogicalMergeAction::Insert(insert) = &merge.clauses[1].action else {
        panic!("Expected INSERT action");
    };
    assert!(insert.insert_predicate.is_some());

    let statement = plan_to_sql(&plan).unwrap();
    let sqlparser::ast::Statement::Merge { clauses, .. } = statement else {
        panic!("Expected MERGE statement");
    };
    let sqlparser::ast::MergeAction::Update {
        where_clause,
        delete_where,
        ..
    } = &clauses[0].action
    else {
        panic!("Expected UPDATE action");
    };
    assert!(where_clause.is_some());
    assert!(delete_where.is_some());
    let sqlparser::ast::MergeAction::Insert(insert) = &clauses[1].action else {
        panic!("Expected INSERT action");
    };
    assert!(insert.where_clause.is_some());
}

#[test]
fn plan_create_table_with_storage_parameters() {
    let sql = "CREATE TABLE t (id INT) WITH (fillfactor = 70, autovacuum_enabled = true)";
    let plan = logical_plan(sql).unwrap();
    match plan {
        LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
            spec,
            ..
        })) => {
            let storage_parameters = spec.storage_parameters;
            assert_eq!(
                storage_parameters.get("fillfactor").map(String::as_str),
                Some("70")
            );
            assert_eq!(
                storage_parameters
                    .get("autovacuum_enabled")
                    .map(|value| value.to_ascii_lowercase()),
                Some("true".to_string())
            );
            assert_eq!(storage_parameters.len(), 2);
        }
        other => panic!("Expected CreateMemoryTable plan, got {other:?}"),
    }
}

#[test]
fn plan_create_table_with_storage_parameter_expression_error() {
    let sql = "CREATE TABLE t (id INT) WITH (fillfactor = 10 * 2)";
    let err = logical_plan(sql).unwrap_err();
    assert_contains!(err.strip_backtrace(), "Unsupported storage parameter value");
}

#[rstest]
#[case::duplicate_columns(
    "INSERT INTO test_decimal (id, price, price) VALUES (1, 2, 3), (4, 5, 6)",
    "External error: column \"price\" specified more than once"
)]
#[case::non_existing_column(
    "INSERT INTO test_decimal (nonexistent, price) VALUES (1, 2), (4, 5)",
    "External error: column \"nonexistent\" of relation \"test_decimal\" does not exist"
)]
#[case::target_column_count_mismatch(
    "INSERT INTO person (id, first_name, last_name) VALUES ($1, $2)",
    "External error: INSERT has more target columns than expressions"
)]
#[case::source_column_count_mismatch(
    "INSERT INTO test_decimal VALUES (1, 2, 3)",
    "External error: INSERT has more expressions than target columns"
)]
#[case::extra_placeholder(
    "INSERT INTO person (id, first_name, last_name) VALUES ($1, $2, $3, $4)",
    "External error: INSERT has more expressions than target columns"
)]
// PostgreSQL spells a placeholder `$` plus decimal digits; a `$` followed by
// a name is a syntax error at the `$` itself.
#[case::named_placeholder(
    "INSERT INTO person (id, first_name, last_name) VALUES ($id, $first_name, $last_name)",
    "SQL error: ParserError(\"Expected: a value, found: $ at Line: 1, Column: 56\")"
)]
#[test]
fn test_insert_schema_errors(#[case] sql: &str, #[case] error: &str) {
    let err = logical_plan(sql).unwrap_err();
    assert_eq!(err.strip_backtrace(), error)
}

#[test]
fn plan_update() {
    let sql = "update person set last_name='Kay' where id=1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Dml: op=[Update] table=[person]
      Projection: person.id AS id, person.first_name AS first_name, Utf8("Kay") AS last_name, person.age AS age, person.state AS state, person.salary AS salary, person.birth_date AS birth_date, person.😀 AS 😀
        Filter: person.id = Int32(1)
          TableScan: person, row_lock=[FOR UPDATE]
    "#
    );
}

#[test]
fn mutation_target_reads_preserve_authored_columns_and_subquery_scope() {
    for (sql, expected) in [
        ("UPDATE person SET last_name = 'Kay'", vec![]),
        (
            "UPDATE person AS p SET last_name = 'Kay' WHERE p.id = 1 RETURNING p.first_name",
            vec!["first_name", "id"],
        ),
        (
            "UPDATE person AS p SET last_name = (SELECT s.first_name FROM person AS s WHERE s.id = p.id) \
             WHERE p.age > 20 RETURNING p.last_name",
            vec!["age", "id", "last_name"],
        ),
        (
            "UPDATE person AS p SET last_name = s.last_name FROM person AS s, orders AS o \
             WHERE p.id = o.customer_id AND s.id = p.id",
            vec!["id"],
        ),
        (
            "DELETE FROM person AS p USING orders AS o WHERE p.id = o.customer_id RETURNING p.last_name",
            vec!["id", "last_name"],
        ),
        (
            "INSERT INTO person(id, first_name) VALUES (1, 'A') ON CONFLICT(id) \
             DO UPDATE SET first_name = excluded.first_name WHERE person.age > 20 RETURNING last_name",
            vec!["age", "first_name", "id", "last_name"],
        ),
    ] {
        let LogicalPlan::Dml(statement) = logical_plan(sql).expect(sql) else {
            panic!("expected a mutation: {sql}");
        };
        let mut columns = statement.target_read_columns.expect("bound target reads");
        columns.sort();
        columns.dedup();
        assert_eq!(columns, expected, "{sql}");
    }
    let sql = "MERGE INTO person AS t USING person AS s ON t.id = s.id \
               WHEN MATCHED THEN UPDATE SET last_name = s.last_name";
    let LogicalPlan::Merge(merge) = logical_plan(sql).expect(sql) else {
        panic!("expected MERGE");
    };
    assert_eq!(merge.target_read_columns, Some(vec!["id".to_owned()]));
}

/// A quoted target alias keeps its case: the columns the statement leaves
/// alone are read under the alias as written, which is the relation the
/// WHERE clause names.
#[test]
fn update_reads_unassigned_columns_under_a_quoted_mixed_case_alias() {
    let plan =
        logical_plan(r#"UPDATE person AS "P" SET last_name = 'Kay' WHERE "P".id = 1"#)
            .unwrap();
    let text = format!("{plan}");
    assert_contains!(&text, "P.first_name AS first_name");
    assert_contains!(&text, "Filter: P.id = Int32(1)");
}

/// A target column the table lacks is PostgreSQL's `transformUpdateTargetList`
/// refusal, which names the relation (tests/cases/diagnostic.rs,
/// `an_unknown_target_column_names_its_relation`); a column an expression
/// reads is the binder's.
#[rstest]
#[case::missing_assignment_expression("UPDATE person SET age = doesnotexist + 42")]
#[case::missing_selection_expression(
    "UPDATE person SET age = 42 WHERE doesnotexist = true"
)]
#[test]
fn update_column_does_not_exist(#[case] sql: &str) {
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "doesnotexist");
}

#[test]
fn plan_delete() {
    let sql = "delete from person where id=1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Dml: op=[Delete] table=[person]
      Filter: person.id = Int32(1)
        TableScan: person, row_lock=[FOR UPDATE]
    "
    );
}

#[test]
fn plan_delete_quoted_identifier_case_sensitive() {
    let sql =
        "DELETE FROM \"SomeCatalog\".\"SomeSchema\".\"UPPERCASE_test\" WHERE \"Id\" = 1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Dml: op=[Delete] table=[SomeCatalog.SomeSchema.UPPERCASE_test]
      Filter: SomeCatalog.SomeSchema.UPPERCASE_test.Id = Int32(1)
        TableScan: SomeCatalog.SomeSchema.UPPERCASE_test, row_lock=[FOR UPDATE]
    "
    );
}

#[test]
fn select_column_does_not_exist() {
    let sql = "SELECT doesnotexist FROM person";
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "doesnotexist");
}

#[test]
fn select_repeated_column() {
    let sql = "SELECT age, age FROM person";
    let plan = logical_plan(sql).expect("duplicate output columns are disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["age", "person.age:1"]
    );
    let derived = logical_plan(
        r#"SELECT * FROM (SELECT p.id, q.id, q.age AS "age:1" FROM person p CROSS JOIN person q) s"#,
    )
    .unwrap();
    assert_eq!(
        derived
            .schema()
            .fields()
            .iter()
            .map(|field| projection_output_name(field))
            .collect::<Vec<_>>(),
        ["id", "id", "age:1"]
    );
}

#[test]
fn select_scalar_func_with_literal_no_relation() {
    let plan = logical_plan("SELECT sqrt(9)").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: sqrt(Int32(9)) AS sqrt
      EmptyRelation: rows=1
    "
    );
}

#[test]
fn select_simple_filter() {
    let sql = "SELECT id, first_name, last_name \
                   FROM person WHERE state = 'CO'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.id, person.first_name, person.last_name
          Filter: person.state = Utf8("CO")
            TableScan: person
        "#
    );
}

#[test]
fn select_filter_column_does_not_exist() {
    let sql = "SELECT first_name FROM person WHERE doesnotexist = 'A'";
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "doesnotexist");
}

#[test]
fn select_filter_cannot_use_alias() {
    let sql = "SELECT first_name AS x FROM person WHERE x = 'A'";
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "x");
}

#[test]
fn select_neg_filter() {
    let sql = "SELECT id, first_name, last_name \
                   FROM person WHERE NOT state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.id, person.first_name, person.last_name
          Filter: NOT person.state
            TableScan: person
        "#
    );
}

#[test]
fn select_compound_filter() {
    let sql = "SELECT id, first_name, last_name \
                   FROM person WHERE state = 'CO' AND age >= 21 AND age <= 65";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.id, person.first_name, person.last_name
          Filter: person.state = Utf8("CO") AND person.age >= Int32(21) AND person.age <= Int32(65)
            TableScan: person
        "#
    );
}

#[test]
fn test_timestamp_filter() {
    let sql = "SELECT state FROM person WHERE birth_date < CAST (158412331400600000 as timestamp)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r"
    Projection: person.state
      Filter: person.birth_date < CAST(CAST(Int64(158412331400600000) AS Timestamp(s)) AS Timestamp(ns))
        TableScan: person
    "
    );
}

#[test]
fn test_date_filter() {
    let sql = "SELECT state FROM person WHERE birth_date < CAST ('2020-01-01' as date)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state
          Filter: person.birth_date < CAST(Utf8("2020-01-01") AS Date32)
            TableScan: person
        "#
    );
}

#[test]
fn select_all_boolean_operators() {
    let sql = "SELECT age, first_name, last_name \
                   FROM person \
                   WHERE age = 21 \
                   AND age != 21 \
                   AND age > 21 \
                   AND age >= 21 \
                   AND age < 65 \
                   AND age <= 65";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age, person.first_name, person.last_name
          Filter: person.age = Int32(21) AND person.age != Int32(21) AND person.age > Int32(21) AND person.age >= Int32(21) AND person.age < Int32(65) AND person.age <= Int32(65)
            TableScan: person
        "#
    );
}

#[test]
fn select_between() {
    let sql = "SELECT state FROM person WHERE age BETWEEN 21 AND 65";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state
          Filter: person.age >= Int32(21) AND person.age <= Int32(65)
            TableScan: person
        "#
    );
}

#[test]
fn select_between_negated() {
    let sql = "SELECT state FROM person WHERE age NOT BETWEEN 21 AND 65";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state
          Filter: person.age < Int32(21) OR person.age > Int32(65)
            TableScan: person
        "#
    );
}

#[test]
fn select_nested() {
    let sql = "SELECT fn2, last_name
                   FROM (
                     SELECT fn1 as fn2, last_name, birth_date
                     FROM (
                       SELECT first_name AS fn1, last_name, birth_date, age
                       FROM person
                     ) AS a
                   ) AS b";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: b.fn2, b.last_name
          SubqueryAlias: b
            Projection: a.fn1 AS fn2, a.last_name, a.birth_date
              SubqueryAlias: a
                Projection: person.first_name AS fn1, person.last_name, person.birth_date, person.age
                  TableScan: person
        "#
    );
}

#[test]
fn select_nested_with_filters() {
    let sql = "SELECT fn1, age
                   FROM (
                     SELECT first_name AS fn1, age
                     FROM person
                     WHERE age > 20
                   ) AS a
                   WHERE fn1 = 'X' AND age < 30";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: a.fn1, a.age
          Filter: a.fn1 = Utf8("X") AND a.age < Int32(30)
            SubqueryAlias: a
              Projection: person.first_name AS fn1, person.age
                Filter: person.age > Int32(20)
                  TableScan: person
        "#
    );
}

#[test]
fn table_with_column_alias() {
    let sql = "SELECT a, b, c
                   FROM lineitem l (a, b, c)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: l.a, l.b, l.c
          SubqueryAlias: l
            Projection: lineitem.l_item_id AS a, lineitem.l_description AS b, lineitem.price AS c
              TableScan: lineitem
        "#
    );
}

#[test]
fn table_with_column_alias_too_many() {
    // More aliases than columns - should error
    let sql = "SELECT a, b, c
                   FROM lineitem l (a, b, c, d, e)";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @"External error: Source table contains 3 columns but 5 names given as column alias"
    );
}

#[test]
fn table_with_column_alias_partial() {
    // Fewer aliases than columns - should work (SQL:2016 E051-09 partial aliasing)
    let sql = "SELECT a, b, price
                   FROM lineitem l (a, b)";
    let plan = logical_plan(sql).expect("Partial aliasing should work");
    assert_snapshot!(
        plan,
        @r#"
        Projection: l.a, l.b, l.price
          SubqueryAlias: l
            Projection: lineitem.l_item_id AS a, lineitem.l_description AS b, lineitem.price
              TableScan: lineitem
        "#
    );
}

#[test]
fn table_with_column_alias_duplicate_names() {
    // Duplicate aliases are made unique while preserving column order.
    let sql = "SELECT * FROM lineitem l (dup, dup, c)";
    let plan = logical_plan(sql).expect("duplicate aliases should be disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["dup", "dup:1", "c"]
    );
}

#[test]
fn table_with_column_alias_collision_with_original() {
    // Partial aliasing where new alias conflicts with original column name
    // lineitem has columns: l_item_id, l_description, price
    // We rename first column to "price" (which is the 3rd column)
    let sql = "SELECT * FROM lineitem l (price, renamed)";
    let plan = logical_plan(sql).expect("Collision should be handled");
    let plan_str = format!("{plan:?}");

    // The original "price" column should be renamed to avoid ambiguity
    // Look for price_1 or similar conflict resolution
    assert!(
        plan_str.contains("price"),
        "Should contain the new 'price' alias"
    );
}

#[test]
fn table_with_column_alias_special_chars() {
    // Special characters in aliases (quoted identifiers)
    let sql =
        r#"SELECT "col-1", "col 2", "col@3" FROM lineitem l ("col-1", "col 2", "col@3")"#;
    let plan = logical_plan(sql).expect("Special characters should work when quoted");
    let plan_str = format!("{plan:?}");
    assert!(
        plan_str.contains("col-1")
            || plan_str.contains("col 2")
            || plan_str.contains("col@3"),
        "Special character aliases should be preserved"
    );
}

#[test]
fn table_with_column_alias_reserved_keywords() {
    // Reserved keywords as aliases (must be quoted)
    let sql =
        r#"SELECT "select", "from", "where" FROM lineitem l ("select", "from", "where")"#;
    let plan = logical_plan(sql).expect("Reserved keywords should work when quoted");
    let plan_str = format!("{plan:?}");
    assert!(
        plan_str.contains("select")
            && plan_str.contains("from")
            && plan_str.contains("where"),
        "Reserved keyword aliases should work when quoted"
    );
}

#[test]
fn table_with_column_alias_case_sensitivity() {
    // Unquoted aliases should be normalized (lowercased)
    let sql = "SELECT ABC, DEF FROM lineitem l (ABC, DEF)";
    let plan = logical_plan(sql).expect("Case sensitivity should be handled");
    let plan_str = format!("{plan:?}");
    // Unquoted identifiers are normalized to lowercase
    assert!(
        plan_str.contains("abc") && plan_str.contains("def"),
        "Unquoted aliases should be normalized to lowercase"
    );
}

#[test]
fn table_with_column_alias_single_column() {
    // Single column alias
    let sql = "SELECT renamed FROM lineitem l (renamed)";
    let plan = logical_plan(sql).expect("Single column alias should work");
    assert_snapshot!(
        plan,
        @r#"
        Projection: l.renamed
          SubqueryAlias: l
            Projection: lineitem.l_item_id AS renamed, lineitem.l_description, lineitem.price
              TableScan: lineitem
        "#
    );
}

#[test]
fn table_with_column_alias_empty_vs_no_alias() {
    // This tests behavior when using table alias without column aliases
    let sql = "SELECT * FROM lineitem l";
    let plan = logical_plan(sql).expect("Table alias should work");
    let plan_str = format!("{plan:?}");
    // Should have either SubqueryAlias or just table reference
    assert!(
        plan_str.contains("lineitem") || plan_str.contains("SubqueryAlias"),
        "Should reference table"
    );
}

#[test]
fn table_with_column_alias_collision_renamed() {
    // Test that collision resolution works correctly
    // lineitem has: l_item_id, l_description, price
    // Rename first to "price" - the original "price" should become "price_1"
    let sql = "SELECT price, price_1 FROM lineitem l (price, renamed)";
    let plan = logical_plan(sql).expect("Collision should be resolved");
    let plan_str = format!("{plan:?}");

    // Verify that both "price" (new alias) and "price_1" (renamed original) exist
    assert!(
        plan_str.contains("price"),
        "Should contain new 'price' alias"
    );
    assert!(
        plan_str.contains("price_1"),
        "Original 'price' should be renamed to 'price_1'"
    );
}

#[test]
fn table_with_column_alias_collision_detection() {
    // Test that collision detection works - just verify it doesn't crash
    // lineitem has columns [l_item_id, l_description, price]
    // Rename first two to names of last two (creating conflicts)
    let sql = "SELECT * FROM lineitem l (l_description, price)";
    let plan = logical_plan(sql).expect("Collision should be handled");
    let plan_str = format!("{plan:?}");

    // The plan should be created successfully with collision resolution
    assert!(
        plan_str.contains("l_description") && plan_str.contains("price"),
        "Should contain renamed columns"
    );
}

#[test]
fn select_with_ambiguous_column() {
    let sql = "SELECT id FROM person a, person b";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r"Schema error: Ambiguous reference to unqualified field id"
    );
}

#[test]
fn join_with_ambiguous_column() {
    // This is legal.
    let sql = "SELECT id FROM person a join person b using(id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: id AS id
          Projection: a.id AS id, a.id, a.first_name, a.last_name, a.age, a.state, a.salary, a.birth_date, a.😀, b.id, b.first_name, b.last_name, b.age, b.state, b.salary, b.birth_date, b.😀
            Inner Join: Using a.id = b.id
              SubqueryAlias: a
                TableScan: person
              SubqueryAlias: b
                TableScan: person
        "#
    );
}

#[test]
fn natural_left_join() {
    let sql = "SELECT l_item_id FROM lineitem a NATURAL LEFT JOIN lineitem b";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: l_item_id AS l_item_id
          Projection: a.l_item_id AS l_item_id, a.l_description AS l_description, a.price AS price, a.l_item_id, a.l_description, a.price, b.l_item_id, b.l_description, b.price
            Left Join: Using a.l_item_id = b.l_item_id, a.l_description = b.l_description, a.price = b.price
              SubqueryAlias: a
                TableScan: lineitem
              SubqueryAlias: b
                TableScan: lineitem
        "#
    );
}

#[test]
fn natural_right_join() {
    let sql = "SELECT l_item_id FROM lineitem a NATURAL RIGHT JOIN lineitem b";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: l_item_id AS l_item_id
          Projection: b.l_item_id AS l_item_id, b.l_description AS l_description, b.price AS price, a.l_item_id, a.l_description, a.price, b.l_item_id, b.l_description, b.price
            Right Join: Using a.l_item_id = b.l_item_id, a.l_description = b.l_description, a.price = b.price
              SubqueryAlias: a
                TableScan: lineitem
              SubqueryAlias: b
                TableScan: lineitem
        "#
    );
}

#[test]
fn select_with_having() {
    let sql = "SELECT id, age
                   FROM person
                   HAVING age > 100 AND age < 200";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.id" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_with_having_referencing_column_not_in_select() {
    let sql = "SELECT id, age
                   FROM person
                   HAVING first_name = 'M'";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.id" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_with_having_refers_to_invalid_column() {
    let sql = "SELECT id, MAX(age)
                   FROM person
                   GROUP BY id
                   HAVING first_name = 'M'";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.first_name" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_with_having_referencing_column_nested_in_select_expression() {
    let sql = "SELECT id, age + 1
                   FROM person
                   HAVING age > 100";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.id" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_with_having_with_aggregate_not_in_select() {
    let sql = "SELECT first_name
                   FROM person
                   HAVING MAX(age) > 100";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.first_name" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_aggregate_with_having_that_reuses_aggregate() {
    let sql = "SELECT MAX(age)
                   FROM person
                   HAVING MAX(age) < 30";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: max(person.age) AS max
      Filter: max(person.age) < Int32(30)
        Aggregate: groupBy=[[]], aggr=[[max(person.age)]]
          TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_having_with_aggregate_not_in_select() {
    let sql = "SELECT max(age)
                   FROM person
                   HAVING max(first_name) > 'M'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: max(person.age) AS max
      Filter: max(person.first_name) > Utf8("M")
        Aggregate: groupBy=[[]], aggr=[[max(person.age), max(person.first_name)]]
          TableScan: person
    "#
    );
}

#[test]
fn select_aggregate_with_having_referencing_column_not_in_select() {
    let sql = "SELECT count(*)
                   FROM person
                   HAVING first_name = 'M'";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.first_name" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_aggregate_aliased_with_having_referencing_aggregate_by_its_alias() {
    let sql = "SELECT MAX(age) as max_age
                   FROM person
                   HAVING max_age < 30";
    // FIXME: add test for having in execution
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: max(person.age) AS max_age
          Filter: max(person.age) < Int32(30)
            Aggregate: groupBy=[[]], aggr=[[max(person.age)]]
              TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_aliased_with_having_that_reuses_aggregate_but_not_by_its_alias() {
    let sql = "SELECT max(age) as max_age
                   FROM person
                   HAVING max(age) < 30";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: max(person.age) AS max_age
          Filter: max(person.age) < Int32(30)
            Aggregate: groupBy=[[]], aggr=[[max(person.age)]]
              TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING first_name = 'M'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: person.first_name, max(person.age) AS max
      Filter: person.first_name = Utf8("M")
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          TableScan: person
    "#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_and_where() {
    let sql = "SELECT first_name, max(age)
                   FROM person
                   WHERE id > 5
                   GROUP BY first_name
                   HAVING MAX(age) < 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) < Int32(100)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          Filter: person.id > Int32(5)
            TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_and_where_filtering_on_aggregate_column() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   WHERE id > 5 AND age > 18
                   GROUP BY first_name
                   HAVING MAX(age) < 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) < Int32(100)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          Filter: person.id > Int32(5) AND person.age > Int32(18)
            TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_using_column_by_alias() {
    let sql = "SELECT first_name AS fn, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 2 AND fn = 'M'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: person.first_name AS fn, max(person.age) AS max
      Filter: max(person.age) > Int32(2) AND person.first_name = Utf8("M")
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          TableScan: person
    "#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_using_columns_with_and_without_their_aliases()
 {
    let sql = "SELECT first_name AS fn, MAX(age) AS max_age
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 2 AND max_age < 5 AND first_name = 'M' AND fn = 'N'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.first_name AS fn, max(person.age) AS max_age
          Filter: max(person.age) > Int32(2) AND max(person.age) < Int32(5) AND person.first_name = Utf8("M") AND person.first_name = Utf8("N")
            Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
              TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_that_reuses_aggregate() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) > Int32(100)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_referencing_column_not_in_group_by() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 10 AND last_name = 'M'";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.last_name" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_that_reuses_aggregate_multiple_times() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 100 AND MAX(age) < 200";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) > Int32(100) AND max(person.age) < Int32(200)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
          TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_using_aggregate_not_in_select() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 100 AND MIN(id) < 50";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) > Int32(100) AND min(person.id) < Int32(50)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age), min(person.id)]]
          TableScan: person
    "
    );
}

#[test]
fn select_aggregate_aliased_with_group_by_with_having_referencing_aggregate_by_its_alias()
{
    let sql = "SELECT first_name, MAX(age) AS max_age
                   FROM person
                   GROUP BY first_name
                   HAVING max_age > 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.first_name, max(person.age) AS max_age
          Filter: max(person.age) > Int32(100)
            Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
              TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_compound_aliased_with_group_by_with_having_referencing_compound_aggregate_by_its_alias()
 {
    let sql = "SELECT first_name, MAX(age) + 1 AS max_age_plus_one
                   FROM person
                   GROUP BY first_name
                   HAVING max_age_plus_one > 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.first_name, max(person.age) + Int32(1) AS max_age_plus_one
          Filter: max(person.age) + Int32(1) > Int32(100)
            Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age)]]
              TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_using_derived_column_aggregate_not_in_select()
 {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 100 AND MIN(id - 2) < 50";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) > Int32(100) AND min(person.id - Int32(2)) < Int32(50)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age), min(person.id - Int32(2))]]
          TableScan: person
    "
    );
}

#[test]
fn select_aggregate_with_group_by_with_having_using_count_star_not_in_select() {
    let sql = "SELECT first_name, MAX(age)
                   FROM person
                   GROUP BY first_name
                   HAVING MAX(age) > 100 AND count(*) < 50";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.first_name, max(person.age) AS max
      Filter: max(person.age) > Int32(100) AND count(*) < Int32(50)
        Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.age), count(*)]]
          TableScan: person
    "
    );
}

#[test]
fn select_binary_expr() {
    let sql = "SELECT age + salary from person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age + person.salary
          TableScan: person
        "#
    );
}

#[test]
fn select_binary_expr_nested() {
    let sql = "SELECT (age + salary)/2 from person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: (person.age + person.salary) / Int32(2)
          TableScan: person
        "#
    );
}

#[test]
fn select_simple_aggregate() {
    let plan = logical_plan("SELECT MIN(age) FROM person").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.age) AS min
      Aggregate: groupBy=[[]], aggr=[[min(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn test_sum_aggregate() {
    let plan = logical_plan("SELECT sum(age) from person").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: sum(person.age) AS sum
      Aggregate: groupBy=[[]], aggr=[[sum(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_column_does_not_exist() {
    let sql = "SELECT MIN(doesnotexist) FROM person";
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "doesnotexist");
}

#[test]
fn select_simple_aggregate_repeated_aggregate() {
    let sql = "SELECT MIN(age), MIN(age) FROM person";
    let plan = logical_plan(sql).expect("duplicate aggregates are disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["min", "min:1"]
    );
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.age) AS min, min(person.age) AS min AS min:1
      Aggregate: groupBy=[[]], aggr=[[min(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_repeated_aggregate_with_single_alias() {
    let plan = logical_plan("SELECT MIN(age), MIN(age) AS a FROM person").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.age) AS min, min(person.age) AS a
      Aggregate: groupBy=[[]], aggr=[[min(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_repeated_aggregate_with_unique_aliases() {
    let plan = logical_plan("SELECT MIN(age) AS a, MIN(age) AS b FROM person").unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: min(person.age) AS a, min(person.age) AS b
          Aggregate: groupBy=[[]], aggr=[[min(person.age)]]
            TableScan: person
        "#
    );
}

#[test]
fn select_from_typed_string_values() {
    let plan = logical_plan(
        "SELECT col1, col2 FROM (VALUES (TIMESTAMP '2021-06-10 17:01:00Z', DATE '2004-04-09')) as t (col1, col2)",
    ).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: t.col1, t.col2
      SubqueryAlias: t
        Projection: column1 AS col1, column2 AS col2
          Values: (CAST(Utf8("2021-06-10 17:01:00Z") AS Timestamp(ns)), CAST(Utf8("2004-04-09") AS Date32))
    "#
    );
}

#[test]
fn select_simple_aggregate_repeated_aggregate_with_repeated_aliases() {
    let sql = "SELECT MIN(age) AS a, MIN(age) AS a FROM person";
    let plan = logical_plan(sql).expect("duplicate aliases are disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["a", "a:1"]
    );
}

#[test]
fn select_simple_aggregate_with_groupby() {
    let plan =
        logical_plan("SELECT state, MIN(age), MAX(age) FROM person GROUP BY state")
            .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, min(person.age) AS min, max(person.age) AS max
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age), max(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_with_aliases() {
    let plan =
        logical_plan("SELECT state AS a, MIN(age) AS b FROM person GROUP BY state")
            .unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state AS a, min(person.age) AS b
          Aggregate: groupBy=[[person.state]], aggr=[[min(person.age)]]
            TableScan: person
        "#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_with_aliases_repeated() {
    let sql = "SELECT state AS a, MIN(age) AS a FROM person GROUP BY state";
    let plan = logical_plan(sql).expect("duplicate aliases are disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["a", "a:1"]
    );
}

#[test]
fn select_simple_aggregate_with_groupby_column_unselected() {
    let plan =
        logical_plan("SELECT MIN(age), MAX(age) FROM person GROUP BY state").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.age) AS min, max(person.age) AS max
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age), max(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_and_column_in_group_by_does_not_exist() {
    let sql = "SELECT sum(age) FROM person GROUP BY doesnotexist";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"Schema error: No field named doesnotexist. Valid fields are sum, person.id, person.first_name, person.last_name, person.age, person.state, person.salary, person.birth_date, person."😀"."#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_and_column_in_aggregate_does_not_exist() {
    let sql = "SELECT sum(doesnotexist) FROM person GROUP BY first_name";
    let err = logical_plan(sql).expect_err("query should have failed");
    assert_field_not_found(err, "doesnotexist");
}

#[test]
fn select_interval_out_of_range() {
    let sql = "SELECT INTERVAL '100000000000000000 day'";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"
        Arrow error: Invalid argument error: Unable to represent 100000000000000000 days in a signed 32-bit integer
        "#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_and_column_is_in_aggregate_and_groupby() {
    let plan =
        logical_plan("SELECT MAX(first_name) FROM person GROUP BY first_name").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: max(person.first_name) AS max
      Aggregate: groupBy=[[person.first_name]], aggr=[[max(person.first_name)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_can_use_positions() {
    let plan = logical_plan("SELECT state, age AS b, count(1) FROM person GROUP BY 1, 2")
        .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, person.age AS b, count(Int32(1)) AS count
      Aggregate: groupBy=[[person.state, person.age]], aggr=[[count(Int32(1))]]
        TableScan: person
    "
    );
    let plan = logical_plan("SELECT state, age AS b, count(1) FROM person GROUP BY 2, 1")
        .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, person.age AS b, count(Int32(1)) AS count
      Aggregate: groupBy=[[person.age, person.state]], aggr=[[count(Int32(1))]]
        TableScan: person
    "
    );
}

#[test]
fn select_grouped_by_a_cast_of_a_column_references_the_grouped_value() {
    for sql in [
        "SELECT CAST(age AS VARCHAR) AS a FROM person GROUP BY 1",
        "SELECT CAST(age AS VARCHAR) AS a FROM person GROUP BY a",
        "SELECT CAST(p.age AS VARCHAR) FROM person p GROUP BY CAST(p.age AS VARCHAR)",
        "SELECT CAST(age AS DOUBLE) AS a, count(*) FROM person GROUP BY 1",
    ] {
        if let Err(error) = logical_plan(sql) {
            panic!("{sql}: {error}");
        }
    }
    let plan =
        logical_plan("SELECT CAST(age AS VARCHAR) AS a, count(*) FROM person GROUP BY 1")
            .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.age AS a, count(*) AS count
      Aggregate: groupBy=[[CAST(person.age AS Utf8View)]], aggr=[[count(*)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_position_out_of_range() {
    let sql = "SELECT state, MIN(age) FROM person GROUP BY 0";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"
        External error: GROUP BY position 0 is not in select list
        "#
    );

    let sql2 = "SELECT state, MIN(age) FROM person GROUP BY 5";
    let err2 = logical_plan(sql2).expect_err("query should have failed");

    assert_snapshot!(
        err2.strip_backtrace(),
        @r#"
        External error: GROUP BY position 5 is not in select list
        "#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_can_use_alias() {
    let plan =
        logical_plan("SELECT state AS a, MIN(age) AS b FROM person GROUP BY a").unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state AS a, min(person.age) AS b
          Aggregate: groupBy=[[person.state]], aggr=[[min(person.age)]]
            TableScan: person
        "#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_aggregate_repeated() {
    let sql = "SELECT state, MIN(age), MIN(age) FROM person GROUP BY state";
    let plan = logical_plan(sql).expect("duplicate aggregates are disambiguated");
    assert_eq!(
        plan.schema()
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>(),
        ["state", "min", "min:1"]
    );
}

#[test]
fn select_simple_aggregate_with_groupby_aggregate_repeated_and_one_has_alias() {
    let plan =
        logical_plan("SELECT state, MIN(age), MIN(age) AS ma FROM person GROUP BY state")
            .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, min(person.age) AS min, min(person.age) AS ma
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_non_column_expression_unselected() {
    let plan =
        logical_plan("SELECT MIN(first_name) FROM person GROUP BY age + 1").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.first_name) AS min
      Aggregate: groupBy=[[person.age + Int32(1)]], aggr=[[min(person.first_name)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_non_column_expression_selected_and_resolvable() {
    let plan =
        logical_plan("SELECT age + 1, MIN(first_name) FROM person GROUP BY age + 1")
            .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.age + Int32(1), min(person.first_name) AS min
      Aggregate: groupBy=[[person.age + Int32(1)]], aggr=[[min(person.first_name)]]
        TableScan: person
    "
    );
    let plan =
        logical_plan("SELECT MIN(first_name), age + 1 FROM person GROUP BY age + 1")
            .unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: min(person.first_name) AS min, person.age + Int32(1)
      Aggregate: groupBy=[[person.age + Int32(1)]], aggr=[[min(person.first_name)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_non_column_expression_nested_and_resolvable() {
    let plan = logical_plan(
        "SELECT ((age + 1) / 2) * (age + 1), MIN(first_name) FROM person GROUP BY age + 1"
    ).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.age + Int32(1) / Int32(2) * person.age + Int32(1), min(person.first_name) AS min
      Aggregate: groupBy=[[person.age + Int32(1)]], aggr=[[min(person.first_name)]]
        TableScan: person
    "
    );
}

#[test]
fn select_simple_aggregate_with_groupby_non_column_expression_nested_and_not_resolvable()
{
    // The query should fail, because age + 9 is not in the group by.
    let sql = "SELECT ((age + 1) / 2) * (age + 9), MIN(first_name) FROM person GROUP BY age + 1";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.age" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_simple_aggregate_with_groupby_non_column_expression_and_its_column_selected() {
    let sql = "SELECT age, MIN(first_name) FROM person GROUP BY age + 1";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "person.age" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn select_simple_aggregate_nested_in_binary_expr_with_groupby() {
    let plan =
        logical_plan("SELECT state, MIN(age) < 10 FROM person GROUP BY state").unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.state, min(person.age) < Int32(10)
          Aggregate: groupBy=[[person.state]], aggr=[[min(person.age)]]
            TableScan: person
        "#
    );
}

#[test]
fn select_simple_aggregate_and_nested_groupby_column() {
    let plan =
        logical_plan("SELECT MAX(first_name), age + 1 FROM person GROUP BY age").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: max(person.first_name) AS max, person.age + Int32(1)
      Aggregate: groupBy=[[person.age]], aggr=[[max(person.first_name)]]
        TableScan: person
    "
    );
}

#[test]
fn select_aggregate_compounded_with_groupby_column() {
    let plan = logical_plan("SELECT age + MIN(salary) FROM person GROUP BY age").unwrap();
    assert_snapshot!(
        plan,
        @r#"
        Projection: person.age + min(person.salary)
          Aggregate: groupBy=[[person.age]], aggr=[[min(person.salary)]]
            TableScan: person
        "#
    );
}

#[test]
fn select_aggregate_with_non_column_inner_expression_with_groupby() {
    let plan =
        logical_plan("SELECT state, MIN(age + 1) FROM person GROUP BY state").unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, min(person.age + Int32(1)) AS min
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age + Int32(1))]]
        TableScan: person
    "
    );
}

#[test]
fn select_count_one() {
    let sql = "SELECT count(1) FROM person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: count(Int32(1)) AS count
      Aggregate: groupBy=[[]], aggr=[[count(Int32(1))]]
        TableScan: person
    "
    );
}

#[test]
fn select_count_column() {
    let sql = "SELECT count(id) FROM person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: count(person.id) AS count
      Aggregate: groupBy=[[]], aggr=[[count(person.id)]]
        TableScan: person
    "
    );
}

#[test]
fn select_approx_median() {
    let sql = "SELECT approx_median(age) FROM person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: approx_median(person.age) AS approx_median
      Aggregate: groupBy=[[]], aggr=[[approx_median(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_scalar_func() {
    let sql = "SELECT sqrt(age) FROM person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: sqrt(person.age) AS sqrt
      TableScan: person
    "
    );
}

#[test]
fn select_aliased_scalar_func() {
    let sql = "SELECT sqrt(person.age) AS square_people FROM person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: sqrt(person.age) AS square_people
  TableScan: person
"#
    );
}

#[test]
fn select_where_nullif_division() {
    let sql = "SELECT c3/(c4+c5) \
                   FROM aggregate_test_100 WHERE c3/nullif(c4+c5, 0) > 0.1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: aggregate_test_100.c3 / (aggregate_test_100.c4 + aggregate_test_100.c5)
  Filter: aggregate_test_100.c3 / nullif(aggregate_test_100.c4 + aggregate_test_100.c5, Int32(0)) > Float64(0.1)
    TableScan: aggregate_test_100
"#
    );
}

#[test]
fn select_where_with_negative_operator() {
    let sql = "SELECT c3 FROM aggregate_test_100 WHERE c3 > -0.1 AND -c4 > 0";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: aggregate_test_100.c3
  Filter: aggregate_test_100.c3 > Float64(-0.1) AND (- aggregate_test_100.c4) > Int32(0)
    TableScan: aggregate_test_100
"#
    );
}

#[test]
fn select_where_with_positive_operator() {
    let sql = "SELECT c3 FROM aggregate_test_100 WHERE c3 > +0.1 AND +c4 > 0";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: aggregate_test_100.c3
  Filter: aggregate_test_100.c3 > Float64(0.1) AND aggregate_test_100.c4 > Int32(0)
    TableScan: aggregate_test_100
"#
    );
}

#[test]
fn select_where_compound_identifiers() {
    let sql = "SELECT aggregate_test_100.c3 \
    FROM public.aggregate_test_100 \
    WHERE aggregate_test_100.c3 > 0.1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: public.aggregate_test_100.c3
  Filter: public.aggregate_test_100.c3 > Float64(0.1)
    TableScan: public.aggregate_test_100
"#
    );
}

#[test]
fn select_order_by_index() {
    let sql = "SELECT id FROM person ORDER BY 1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id ASC NULLS LAST
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn select_order_by_multiple_index() {
    let sql = "SELECT id, state, age FROM person ORDER BY 1, 3";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id ASC NULLS LAST, person.age ASC NULLS LAST
  Projection: person.id, person.state, person.age
    TableScan: person
"#
    );
}

#[test]
fn select_order_by_index_of_0() {
    let sql = "SELECT id FROM person ORDER BY 0";
    let err = logical_plan(sql)
        .expect_err("query should have failed")
        .strip_backtrace();

    assert_snapshot!(
        err,
        @r#"
        External error: ORDER BY position 0 is not in select list
        "#
    );
}

#[test]
fn select_order_by_index_oob() {
    let sql = "SELECT id FROM person ORDER BY 2";
    let err = logical_plan(sql)
        .expect_err("query should have failed")
        .strip_backtrace();

    assert_snapshot!(
        err,
        @r#"
        External error: ORDER BY position 2 is not in select list
        "#
    );
}

#[test]
fn select_with_order_by() {
    let sql = "SELECT id FROM person ORDER BY id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id ASC NULLS LAST
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn select_order_by_desc() {
    let sql = "SELECT id FROM person ORDER BY id DESC";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id DESC NULLS FIRST
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn select_order_by_nulls_last() {
    let plan = logical_plan("SELECT id FROM person ORDER BY id DESC NULLS LAST").unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id DESC NULLS LAST
  Projection: person.id
    TableScan: person
"#
    );

    let plan = logical_plan("SELECT id FROM person ORDER BY id NULLS LAST").unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: person.id ASC NULLS LAST
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn select_group_by() {
    let sql = "SELECT state FROM person GROUP BY state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.state
  Aggregate: groupBy=[[person.state]], aggr=[[]]
    TableScan: person
"#
    );
}

#[test]
fn select_group_by_columns_not_in_select() {
    let sql = "SELECT MAX(age) FROM person GROUP BY state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: max(person.age) AS max
      Aggregate: groupBy=[[person.state]], aggr=[[max(person.age)]]
        TableScan: person
    "
    );
}

#[test]
fn select_group_by_count_star() {
    let sql = "SELECT state, count(*) FROM person GROUP BY state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.state, count(*) AS count
      Aggregate: groupBy=[[person.state]], aggr=[[count(*)]]
        TableScan: person
    "
    );
}

#[test]
fn select_group_by_needs_projection() {
    let sql = "SELECT count(state), state FROM person GROUP BY state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: count(person.state) AS count, person.state
      Aggregate: groupBy=[[person.state]], aggr=[[count(person.state)]]
        TableScan: person
    "
    );
}

#[test]
fn select_7480_1() {
    let sql = "SELECT c1, MIN(c12) FROM aggregate_test_100 GROUP BY c1, c13";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: aggregate_test_100.c1, min(aggregate_test_100.c12) AS min
      Aggregate: groupBy=[[aggregate_test_100.c1, aggregate_test_100.c13]], aggr=[[min(aggregate_test_100.c12)]]
        TableScan: aggregate_test_100
    "
    );
}

#[test]
fn select_7480_2() {
    let sql = "SELECT c1, c13, MIN(c12) FROM aggregate_test_100 GROUP BY c1";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @r#"External error: column "aggregate_test_100.c13" must appear in the GROUP BY clause or be used in an aggregate function"#
    );
}

#[test]
fn create_external_table_csv() {
    let sql = "CREATE EXTERNAL TABLE t(c1 int) STORED AS CSV LOCATION 'foo.csv'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "t" }
"#
    );
}

#[test]
fn create_external_table_with_pk() {
    let sql = "CREATE EXTERNAL TABLE t(c1 int, primary key(c1)) STORED AS CSV LOCATION 'foo.csv'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "t" } constraints=[PrimaryKey([0])]
    "#
    );
}

#[test]
fn create_external_table_wih_schema() {
    let sql = "CREATE EXTERNAL TABLE staging.foo STORED AS CSV LOCATION 'foo.csv'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Partial { schema: "staging", table: "foo" }
"#
    );
}

#[test]
fn create_external_table_custom() {
    let sql = "CREATE EXTERNAL TABLE dt STORED AS DELTATABLE LOCATION 's3://bucket/schema/table';";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "dt" }
"#
    );
}

#[test]
fn create_external_table_csv_no_schema() {
    let sql = "CREATE EXTERNAL TABLE t STORED AS CSV LOCATION 'foo.csv'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "t" }
"#
    );
}

#[test]
fn create_external_table_with_compression_type() {
    // positive case
    let sqls = vec![
        "CREATE EXTERNAL TABLE t(c1 int) STORED AS CSV LOCATION 'foo.csv.gz' OPTIONS ('format.compression' 'gzip')",
        "CREATE EXTERNAL TABLE t(c1 int) STORED AS CSV LOCATION 'foo.csv.bz2' OPTIONS ('format.compression' 'bzip2')",
        "CREATE EXTERNAL TABLE t(c1 int) STORED AS JSON LOCATION 'foo.json.gz' OPTIONS ('format.compression' 'gzip')",
        "CREATE EXTERNAL TABLE t(c1 int) STORED AS JSON LOCATION 'foo.json.bz2' OPTIONS ('format.compression' 'bzip2')",
        "CREATE EXTERNAL TABLE t(c1 int) STORED AS NONSTANDARD LOCATION 'foo.unk' OPTIONS ('format.compression' 'gzip')",
    ];

    allow_duplicates! {
        for sql in sqls {
            let plan = logical_plan(sql).unwrap();
            assert_snapshot!(
                plan,
                @r#"
                CreateExternalTable: Bare { table: "t" }
                "#
            );
        }

    }

    // negative case
    let sqls = vec![
        "CREATE EXTERNAL TABLE t STORED AS AVRO LOCATION 'foo.avro' OPTIONS ('format.compression' 'gzip')",
        "CREATE EXTERNAL TABLE t STORED AS AVRO LOCATION 'foo.avro' OPTIONS ('format.compression' 'bzip2')",
        "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'foo.parquet' OPTIONS ('format.compression' 'gzip')",
        "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'foo.parquet' OPTIONS ('format.compression' 'bzip2')",
        "CREATE EXTERNAL TABLE t STORED AS ARROW LOCATION 'foo.arrow' OPTIONS ('format.compression' 'gzip')",
        "CREATE EXTERNAL TABLE t STORED AS ARROW LOCATION 'foo.arrow' OPTIONS ('format.compression' 'bzip2')",
    ];

    allow_duplicates! {
        for sql in sqls {
            let err = logical_plan(sql).expect_err("query should have failed");

            assert_snapshot!(
                err.strip_backtrace(),
                @r#"
                External error: File compression type cannot be set for PARQUET, AVRO, or ARROW files.
                "#
            );

        }
    }
}

#[test]
fn create_external_table_parquet() {
    let sql = "CREATE EXTERNAL TABLE t(c1 int) STORED AS PARQUET LOCATION 'foo.parquet'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "t" }
"#
    );
}

#[test]
fn create_external_table_parquet_sort_order() {
    let sql = "create external table foo(a varchar, b varchar, c timestamp) stored as parquet location '/tmp/foo' with order (c)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "foo" }
"#
    );
}

#[test]
fn create_external_table_parquet_no_schema() {
    let sql = "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'foo.parquet'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"CreateExternalTable: Bare { table: "t" }"#
    );
}

#[test]
fn create_external_table_parquet_no_schema_sort_order() {
    let sql = "CREATE EXTERNAL TABLE t STORED AS PARQUET LOCATION 'foo.parquet' WITH ORDER (id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
CreateExternalTable: Bare { table: "t" }
"#
    );
}

#[test]
fn equijoin_explicit_syntax() {
    let sql = "SELECT id, order_id \
            FROM person \
            JOIN orders \
            ON id = customer_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn equijoin_with_condition() {
    let sql = "SELECT id, order_id \
            FROM person \
            JOIN orders \
            ON id = customer_id AND order_id > 1 ";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id AND orders.order_id > Int32(1)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn left_equijoin_with_conditions() {
    let sql = "SELECT id, order_id \
            FROM person \
            LEFT JOIN orders \
            ON id = customer_id AND order_id > 1 AND age < 30";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Left Join:  Filter: person.id = orders.customer_id AND orders.order_id > Int32(1) AND person.age < Int32(30)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn right_equijoin_with_conditions() {
    let sql = "SELECT id, order_id \
            FROM person \
            RIGHT JOIN orders \
            ON id = customer_id AND id > 1 AND order_id < 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Right Join:  Filter: person.id = orders.customer_id AND person.id > Int32(1) AND orders.order_id < Int32(100)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn full_equijoin_with_conditions() {
    let sql = "SELECT id, order_id \
            FROM person \
            FULL JOIN orders \
            ON id = customer_id AND id > 1 AND order_id < 100";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Full Join:  Filter: person.id = orders.customer_id AND person.id > Int32(1) AND orders.order_id < Int32(100)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn join_with_table_name() {
    let sql = "SELECT id, order_id \
            FROM person \
            JOIN orders \
            ON person.id = orders.customer_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn join_with_using() {
    let sql = "SELECT person.first_name, id \
            FROM person \
            JOIN person as person2 \
            USING (id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.first_name, id AS id
  Projection: person.id AS id, person.id, person.first_name, person.last_name, person.age, person.state, person.salary, person.birth_date, person.😀, person2.id, person2.first_name, person2.last_name, person2.age, person2.state, person2.salary, person2.birth_date, person2.😀
    Inner Join: Using person.id = person2.id
      TableScan: person
      SubqueryAlias: person2
        TableScan: person
"#
    );
}

#[test]
fn equijoin_explicit_syntax_3_tables() {
    let sql = "SELECT id, order_id, l_description \
            FROM person \
            JOIN orders ON id = customer_id \
            JOIN lineitem ON o_item_id = l_item_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id, lineitem.l_description
  Inner Join:  Filter: orders.o_item_id = lineitem.l_item_id
    Inner Join:  Filter: person.id = orders.customer_id
      TableScan: person
      TableScan: orders
    TableScan: lineitem
"#
    );
}

#[test]
fn boolean_literal_in_condition_expression() {
    let sql = "SELECT order_id \
        FROM orders \
        WHERE delivered = false OR delivered = true";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id
  Filter: orders.delivered = Boolean(false) OR orders.delivered = Boolean(true)
    TableScan: orders
"#
    );
}

#[test]
fn union() {
    let sql = "SELECT order_id from orders UNION SELECT order_id FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Distinct:
  Union
    Projection: orders.order_id
      TableScan: orders
    Projection: orders.order_id
      TableScan: orders
"#
    );
}

#[test]
fn union_by_name_different_columns() {
    let sql = "SELECT order_id from orders UNION BY NAME SELECT order_id, 1 FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Distinct:
  Union
    Projection: order_id, NULL AS Int32(1)
      Projection: orders.order_id
        TableScan: orders
    Projection: order_id, Int32(1)
      Projection: orders.order_id, Int32(1)
        TableScan: orders
"#
    );
}

#[test]
fn union_by_name_same_column_names() {
    let sql = "SELECT order_id from orders UNION SELECT order_id FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Distinct:
  Union
    Projection: orders.order_id
      TableScan: orders
    Projection: orders.order_id
      TableScan: orders
"#
    );
}

#[test]
fn union_all() {
    let sql = "SELECT order_id from orders UNION ALL SELECT order_id FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Union
  Projection: orders.order_id
    TableScan: orders
  Projection: orders.order_id
    TableScan: orders
"#
    );
}

#[test]
fn union_all_by_name_different_columns() {
    let sql =
        "SELECT order_id from orders UNION ALL BY NAME SELECT order_id, 1 FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Union
  Projection: order_id, NULL AS Int32(1)
    Projection: orders.order_id
      TableScan: orders
  Projection: order_id, Int32(1)
    Projection: orders.order_id, Int32(1)
      TableScan: orders
"#
    );
}

#[test]
fn union_all_by_name_same_column_names() {
    let sql = "SELECT order_id from orders UNION ALL BY NAME SELECT order_id FROM orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Union
  Projection: order_id
    Projection: orders.order_id
      TableScan: orders
  Projection: order_id
    Projection: orders.order_id
      TableScan: orders
"#
    );
}

/// The `(left, right)` column names of every key the joins of `plan` equate.
/// INTERSECT and EXCEPT are planned as joins that equate their inputs'
/// columns by position.
fn set_operation_key_names(plan: &LogicalPlan) -> Vec<(String, String)> {
    use datafusion_expr::Expr;

    let mut keys = vec![];
    plan.apply(|node| {
        if let LogicalPlan::Join(join) = node {
            for (left, right) in &join.on {
                let (Expr::Column(left), Expr::Column(right)) = (left, right) else {
                    panic!("a set operation equates columns, not {left} and {right}");
                };
                keys.push((left.name.clone(), right.name.clone()));
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("walking the plan cannot fail");
    keys
}

fn plan_field_names(plan: &LogicalPlan) -> Vec<String> {
    plan.schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect()
}

#[test]
fn intersect_and_except_by_name_match_the_right_side_to_the_lefts_names() {
    for op in ["INTERSECT", "EXCEPT"] {
        for quantifier in ["BY NAME", "DISTINCT BY NAME"] {
            let sql = format!(
                "SELECT order_id, price, qty FROM orders {op} {quantifier} \
                 SELECT qty, order_id, price FROM orders"
            );
            let plan = logical_plan(&sql).unwrap();
            assert_eq!(
                plan_field_names(&plan),
                ["order_id", "price", "qty"],
                "{sql}"
            );
            assert_eq!(
                set_operation_key_names(&plan),
                [
                    ("order_id".to_string(), "order_id".to_string()),
                    ("price".to_string(), "price".to_string()),
                    ("qty".to_string(), "qty".to_string()),
                ],
                "{sql}"
            );
        }
    }
}

#[test]
fn intersect_and_except_by_name_refuse_a_column_one_side_lacks() {
    for op in ["INTERSECT", "EXCEPT"] {
        for (sql, message) in [
            (
                format!(
                    "SELECT order_id FROM orders {op} BY NAME SELECT price, order_id FROM orders"
                ),
                format!(
                    "{op} BY NAME: column \"price\" of the right input has no column of \
                     that name on the left"
                ),
            ),
            (
                format!(
                    "SELECT price, order_id FROM orders {op} BY NAME SELECT order_id FROM orders"
                ),
                format!(
                    "{op} BY NAME: column \"price\" of the left input must name exactly \
                     one column of the right"
                ),
            ),
        ] {
            assert_eq!(
                planning_sqlstate(&sql),
                ("42601".to_string(), message),
                "{sql}"
            );
        }
    }
}

#[test]
fn empty_over() {
    let sql = "SELECT order_id, MAX(order_id) OVER () from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

#[test]
fn empty_over_with_alias() {
    let sql = "SELECT order_id oid, MAX(order_id) OVER () max_oid from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id AS oid, max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS max_oid
  WindowAggr: windowExpr=[[max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

#[test]
fn window_calls_that_differ_in_a_cast_are_computed_apart() {
    let plan = logical_plan(
        "SELECT MAX(CAST(order_id AS text)) OVER (), MAX(order_id) OVER (), \
         MAX(order_id) OVER () FROM orders",
    )
    .unwrap();
    let LogicalPlan::Projection(projection) = &plan else {
        panic!("the select list is a projection: {plan}");
    };
    let LogicalPlan::Window(window) = projection.input.as_ref() else {
        panic!("one window node computes the calls: {plan}");
    };
    assert_eq!(window.window_expr.len(), 2);
    let computed = window.schema.fields();
    let types = computed[computed.len() - 2..]
        .iter()
        .map(|field| field.data_type().clone())
        .collect::<Vec<_>>();
    assert_ne!(types[0], types[1]);
    let read = plan.schema().fields().iter().map(|field| field.data_type());
    assert!(read.eq([&types[0], &types[1], &types[1]]), "{plan}");
}

#[test]
fn empty_over_dup_with_alias() {
    let sql = "SELECT order_id oid, MAX(order_id) OVER () max_oid, MAX(order_id) OVER () max_oid_dup from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id AS oid, max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS max_oid, max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING AS max_oid_dup
  WindowAggr: windowExpr=[[max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

#[test]
fn empty_over_dup_with_different_sort() {
    let sql = "SELECT order_id oid, MAX(order_id) OVER (), MAX(order_id) OVER (ORDER BY order_id) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id AS oid, max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, max(orders.order_id) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.order_id) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    WindowAggr: windowExpr=[[max(orders.order_id) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

#[test]
fn empty_over_plus() {
    let sql = "SELECT order_id, MAX(qty * 1.1) OVER () from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty * Float64(1.1)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[max(orders.qty * Float64(1.1)) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

#[test]
fn empty_over_multiple() {
    let sql = "SELECT order_id, MAX(qty) OVER (), min(qty) over (), avg(qty) OVER () from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, min(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, avg(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[max(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, min(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, avg(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                               QUERY PLAN
/// ----------------------------------------------------------------------
/// WindowAgg  (cost=69.83..87.33 rows=1000 width=8)
///   ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///         Sort Key: order_id
///         ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_partition_by() {
    let sql = "SELECT order_id, MAX(qty) OVER (PARTITION BY order_id) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                     QUERY PLAN
/// ----------------------------------------------------------------------------------
/// WindowAgg  (cost=137.16..154.66 rows=1000 width=12)
/// ->  Sort  (cost=137.16..139.66 rows=1000 width=12)
///         Sort Key: order_id
///         ->  WindowAgg  (cost=69.83..87.33 rows=1000 width=12)
///             ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///                     Sort Key: order_id DESC
///                     ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_order_by() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id), MIN(qty) OVER (ORDER BY order_id DESC) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

#[test]
fn over_order_by_with_window_frame_double_end() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id ROWS BETWEEN 3 PRECEDING and 3 FOLLOWING), MIN(qty) OVER (ORDER BY order_id DESC) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING, min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING]]
    WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

#[test]
fn over_order_by_with_window_frame_single_end() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id ROWS 3 PRECEDING), MIN(qty) OVER (ORDER BY order_id DESC) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND CURRENT ROW, min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] ROWS BETWEEN 3 PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

#[test]
fn over_order_by_with_window_frame_single_end_groups() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id GROUPS 3 PRECEDING), MIN(qty) OVER (ORDER BY order_id DESC) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] GROUPS BETWEEN 3 PRECEDING AND CURRENT ROW, min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] GROUPS BETWEEN 3 PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id DESC NULLS FIRST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                     QUERY PLAN
/// -----------------------------------------------------------------------------------
/// WindowAgg  (cost=142.16..162.16 rows=1000 width=16)
///   ->  Sort  (cost=142.16..144.66 rows=1000 width=16)
///         Sort Key: order_id
///         ->  WindowAgg  (cost=72.33..92.33 rows=1000 width=16)
///               ->  Sort  (cost=72.33..74.83 rows=1000 width=12)
///                     Sort Key: ((order_id + 1))
///                     ->  Seq Scan on orders  (cost=0.00..22.50 rows=1000 width=12)
/// ```
#[test]
fn over_order_by_two_sort_keys() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id), MIN(qty) OVER (ORDER BY (order_id + 1)) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, min(orders.qty) ORDER BY [orders.order_id + Int32(1) ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id + Int32(1) ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                        QUERY PLAN
/// ----------------------------------------------------------------------------------------
/// WindowAgg  (cost=139.66..172.16 rows=1000 width=24)
///   ->  WindowAgg  (cost=139.66..159.66 rows=1000 width=16)
///         ->  Sort  (cost=139.66..142.16 rows=1000 width=12)
///               Sort Key: qty, order_id
///               ->  WindowAgg  (cost=69.83..89.83 rows=1000 width=12)
///                     ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///                           Sort Key: order_id, qty
///                           ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_order_by_sort_keys_sorting() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY qty, order_id), sum(qty) OVER (), MIN(qty) OVER (ORDER BY order_id, qty) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.qty ASC NULLS LAST, orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.qty ASC NULLS LAST, orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                     QUERY PLAN
/// ----------------------------------------------------------------------------------
/// WindowAgg  (cost=69.83..117.33 rows=1000 width=24)
///   ->  WindowAgg  (cost=69.83..104.83 rows=1000 width=16)
///         ->  WindowAgg  (cost=69.83..89.83 rows=1000 width=12)
///               ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///                     Sort Key: order_id, qty
///                     ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_order_by_sort_keys_sorting_prefix_compacting() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY order_id), sum(qty) OVER (), MIN(qty) OVER (ORDER BY order_id, qty) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                        QUERY PLAN
/// ----------------------------------------------------------------------------------------
/// WindowAgg  (cost=139.66..172.16 rows=1000 width=24)
///   ->  WindowAgg  (cost=139.66..159.66 rows=1000 width=16)
///         ->  Sort  (cost=139.66..142.16 rows=1000 width=12)
///               Sort Key: order_id, qty
///               ->  WindowAgg  (cost=69.83..89.83 rows=1000 width=12)
///                     ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///                           Sort Key: qty, order_id
///                           ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
///
/// FIXME: for now we are not detecting prefix of sorting keys in order to re-arrange with global
/// sort
#[test]
fn over_order_by_sort_keys_sorting_global_order_compacting() {
    let sql = "SELECT order_id, MAX(qty) OVER (ORDER BY qty, order_id), sum(qty) OVER (), MIN(qty) OVER (ORDER BY order_id, qty) from orders ORDER BY order_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: orders.order_id ASC NULLS LAST
  Projection: orders.order_id, max(orders.qty) ORDER BY [orders.qty ASC NULLS LAST, orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING, min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    WindowAggr: windowExpr=[[sum(orders.qty) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
      WindowAggr: windowExpr=[[max(orders.qty) ORDER BY [orders.qty ASC NULLS LAST, orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
        WindowAggr: windowExpr=[[min(orders.qty) ORDER BY [orders.order_id ASC NULLS LAST, orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
          TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                               QUERY PLAN
/// ----------------------------------------------------------------------
/// WindowAgg  (cost=69.83..89.83 rows=1000 width=12)
///   ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///         Sort Key: order_id, qty
///         ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_partition_by_order_by() {
    let sql =
        "SELECT order_id, MAX(qty) OVER (PARTITION BY order_id ORDER BY qty) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                               QUERY PLAN
/// ----------------------------------------------------------------------
/// WindowAgg  (cost=69.83..89.83 rows=1000 width=12)
///   ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///         Sort Key: order_id, qty
///         ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_partition_by_order_by_no_dup() {
    let sql = "SELECT order_id, MAX(qty) OVER (PARTITION BY order_id, qty ORDER BY qty) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                     QUERY PLAN
/// ----------------------------------------------------------------------------------
/// WindowAgg  (cost=142.16..162.16 rows=1000 width=16)
///   ->  Sort  (cost=142.16..144.66 rows=1000 width=12)
///         Sort Key: qty, order_id
///         ->  WindowAgg  (cost=69.83..92.33 rows=1000 width=12)
///               ->  Sort  (cost=69.83..72.33 rows=1000 width=8)
///                     Sort Key: order_id, qty
///                     ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=8)
/// ```
#[test]
fn over_partition_by_order_by_mix_up() {
    let sql = "SELECT order_id, MAX(qty) OVER (PARTITION BY order_id, qty ORDER BY qty), MIN(qty) OVER (PARTITION BY qty ORDER BY order_id) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, min(orders.qty) PARTITION BY [orders.qty] ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[min(orders.qty) PARTITION BY [orders.qty] ORDER BY [orders.order_id ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

/// psql result
/// ```text
///                                  QUERY PLAN
/// -----------------------------------------------------------------------------
/// WindowAgg  (cost=69.83..109.83 rows=1000 width=24)
///   ->  WindowAgg  (cost=69.83..92.33 rows=1000 width=20)
///         ->  Sort  (cost=69.83..72.33 rows=1000 width=16)
///               Sort Key: order_id, qty, price
///               ->  Seq Scan on orders  (cost=0.00..20.00 rows=1000 width=16)
/// ```
/// FIXME: for now we are not detecting prefix of sorting keys in order to save one sort exec phase
#[test]
fn over_partition_by_order_by_mix_up_prefix() {
    let sql = "SELECT order_id, MAX(qty) OVER (PARTITION BY order_id ORDER BY qty), MIN(qty) OVER (PARTITION BY order_id, qty ORDER BY price) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW, min(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.price ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
  WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id] ORDER BY [orders.qty ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
    WindowAggr: windowExpr=[[min(orders.qty) PARTITION BY [orders.order_id, orders.qty] ORDER BY [orders.price ASC NULLS LAST] RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW]]
      TableScan: orders
"#
    );
}

#[test]
fn approx_median_window() {
    let sql =
        "SELECT order_id, APPROX_MEDIAN(qty) OVER(PARTITION BY order_id) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, approx_median(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[approx_median(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

#[test]
fn select_typed_date_string() {
    let sql = "SELECT date '2020-12-10' AS date";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: CAST(Utf8("2020-12-10") AS Date32) AS date
      EmptyRelation: rows=1
    "#
    );
}

#[test]
fn select_typed_time_string() {
    let sql = "SELECT TIME '08:09:10.123' AS time";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: CAST(Utf8("08:09:10.123") AS Time64(µs)) AS time
  EmptyRelation: rows=1
"#
    );
}

#[test]
fn select_multibyte_column() {
    let sql = r#"SELECT "😀" FROM person"#;
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.😀
  TableScan: person
"#
    );
}

#[test]
fn select_groupby_orderby() {
    // ensure that references are correctly resolved in the order by clause
    // see https://github.com/apache/datafusion/issues/4854

    let sqls = vec![
        r#"
        SELECT
            avg(age) AS "value",
            date_trunc('month', birth_date) AS "birth_date"
            FROM person GROUP BY birth_date ORDER BY birth_date;
        "#,
        // Use fully qualified `person.birth_date` as argument to date_trunc, plan should be the same
        r#"
        SELECT
            avg(age) AS "value",
            date_trunc('month', person.birth_date) AS "birth_date"
            FROM person GROUP BY birth_date ORDER BY birth_date;
        "#,
        // Use fully qualified `person.birth_date` as group by, plan should be the same
        r#"
        SELECT
            avg(age) AS "value",
            date_trunc('month', birth_date) AS "birth_date"
            FROM person GROUP BY person.birth_date ORDER BY birth_date;
        "#,
        // Use fully qualified `person.birth_date` in both group and date_trunc, plan should be the same
        r#"
        SELECT
            avg(age) AS "value",
            date_trunc('month', person.birth_date) AS "birth_date"
            FROM person GROUP BY person.birth_date ORDER BY birth_date;
        "#,
    ];
    for sql in sqls {
        let plan = logical_plan(sql).unwrap();
        allow_duplicates! {
            assert_snapshot!(
                plan,
                // expect that this is not an ambiguous reference
                @r#"
        Sort: birth_date ASC NULLS LAST
          Projection: avg(person.age) AS value, date_trunc(Utf8("month"), person.birth_date) AS birth_date
            Aggregate: groupBy=[[person.birth_date]], aggr=[[avg(person.age)]]
              TableScan: person
        "#
            );
        }
    }

    // Use columnized `avg(age)` in the order by
    let sql = r#"SELECT
  avg(age) + avg(age),
  date_trunc('month', person.birth_date) AS "birth_date"
  FROM person GROUP BY person.birth_date ORDER BY avg(age) + avg(age);
"#;

    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: avg(person.age) + avg(person.age) ASC NULLS LAST
  Projection: avg(person.age) + avg(person.age), date_trunc(Utf8("month"), person.birth_date) AS birth_date
    Aggregate: groupBy=[[person.birth_date]], aggr=[[avg(person.age)]]
      TableScan: person
"#
    );
}

#[test]
fn select_groupby_orderby_aggregate_on_non_selected_column() {
    let sql = "SELECT state FROM person GROUP BY state ORDER BY MIN(age)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.state
  Sort: min(person.age) ASC NULLS LAST
    Projection: person.state, min(person.age)
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age)]]
        TableScan: person
"#
    );
}

#[test]
fn select_groupby_orderby_multiple_aggregates_on_non_selected_columns() {
    let sql =
        "SELECT state FROM person GROUP BY state ORDER BY MIN(age), MAX(salary) DESC";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.state
  Sort: min(person.age) ASC NULLS LAST, max(person.salary) DESC NULLS FIRST
    Projection: person.state, min(person.age), max(person.salary)
      Aggregate: groupBy=[[person.state]], aggr=[[min(person.age), max(person.salary)]]
        TableScan: person
"#
    );
}

#[test]
fn select_groupby_orderby_aggregate_on_non_selected_column_original_issue() {
    let sql = "SELECT id FROM person GROUP BY id ORDER BY min(age)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id
  Sort: min(person.age) ASC NULLS LAST
    Projection: person.id, min(person.age)
      Aggregate: groupBy=[[person.id]], aggr=[[min(person.age)]]
        TableScan: person
"#
    );
}

#[test]
fn for_update_of_alias_annotates_only_target_table_scan() -> Result<()> {
    let plan = logical_plan(
        "SELECT o.order_id, l.l_item_id \
         FROM orders o JOIN lineitem l ON o.o_item_id = l.l_item_id \
         FOR UPDATE OF o NOWAIT",
    )?;

    let mut scan_locks = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scan_locks.push((
                scan.table_name.to_string(),
                scan.row_lock.map(|lock| (lock.mode, lock.wait_policy)),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    scan_locks.sort_by(|left, right| left.0.cmp(&right.0));

    assert_eq!(
        scan_locks,
        vec![
            ("lineitem".to_string(), None),
            (
                "orders".to_string(),
                Some((
                    TableScanRowLockMode::ForUpdate,
                    TableScanRowLockWaitPolicy::Nowait
                ))
            ),
        ]
    );
    Ok(())
}

/// `sql` planned for a host whose locking clause's `OF` names a column of
/// the FROM item it locks, as Oracle's does.
fn column_lock_plan(sql: &str) -> Result<LogicalPlan> {
    let mut state = MockSessionState::default();
    state.lock_of_names = LockOfNames::Columns;
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let mut ast = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    planner.statement_to_plan(ast.pop_front().unwrap())
}

/// The table scans of `plan` a row lock reaches, by table name.
fn locked_scans(plan: &LogicalPlan) -> Vec<String> {
    let mut scans = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && scan.row_lock.is_some()
        {
            scans.push(scan.table_name.to_string());
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    scans.sort();
    scans
}

/// A host whose `OF` names columns locks the FROM item owning the column,
/// named bare or through its alias; a column of no item or of two is
/// refused, and the alias hides the table's own name.
#[test]
fn for_update_of_a_column_locks_the_from_item_that_owns_it() {
    let joined = |of: &str| {
        format!(
            "SELECT o.order_id FROM orders o JOIN lineitem l \
             ON o.o_item_id = l.l_item_id FOR UPDATE OF {of}"
        )
    };
    for (of, locked) in [
        ("qty", "orders"),
        ("o.qty", "orders"),
        ("l_description", "lineitem"),
        ("l.price", "lineitem"),
    ] {
        assert_eq!(
            locked_scans(&column_lock_plan(&joined(of)).unwrap()),
            vec![locked.to_string()],
            "{of}"
        );
    }
    assert_eq!(
        locked_scans(
            &column_lock_plan("SELECT order_id FROM orders FOR UPDATE OF qty").unwrap()
        ),
        vec!["orders".to_string()]
    );
    for (of, message) in [
        ("price", "Ambiguous reference"),
        ("missing", "missing"),
        ("orders.qty", "qty"),
    ] {
        let error = column_lock_plan(&joined(of)).unwrap_err();
        assert_contains!(error.strip_backtrace(), message);
    }
    // The PostgreSQL host still reads relation names.
    assert!(logical_plan(&joined("o")).is_ok());
    assert!(column_lock_plan(&joined("o")).is_err());
}

#[test]
fn for_share_without_of_annotates_all_table_scans() -> Result<()> {
    let plan = logical_plan(
        "SELECT o.order_id, l.l_item_id \
         FROM orders o JOIN lineitem l ON o.o_item_id = l.l_item_id \
         FOR SHARE SKIP LOCKED",
    )?;

    let mut scan_locks = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scan_locks.push((
                scan.table_name.to_string(),
                scan.row_lock.map(|lock| (lock.mode, lock.wait_policy)),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    scan_locks.sort_by(|left, right| left.0.cmp(&right.0));

    assert_eq!(
        scan_locks,
        vec![
            (
                "lineitem".to_string(),
                Some((
                    TableScanRowLockMode::ForShare,
                    TableScanRowLockWaitPolicy::SkipLocked
                ))
            ),
            (
                "orders".to_string(),
                Some((
                    TableScanRowLockMode::ForShare,
                    TableScanRowLockWaitPolicy::SkipLocked
                ))
            ),
        ]
    );
    Ok(())
}

/// Each locked scan of a plan, by table name, with whether its lock reached
/// it without a table alias ([`TableScanRowLock::unaliased`]): a
/// `SubqueryAlias` over an unaliased locked scan is a query level of its
/// own, which locks its rows itself.
///
/// [`TableScanRowLock::unaliased`]: datafusion_expr::TableScanRowLock::unaliased
fn scan_lock_unaliased(sql: &str) -> Vec<(String, bool)> {
    let plan = logical_plan(sql).unwrap();
    let mut scans = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node
            && let Some(lock) = scan.row_lock
        {
            scans.push((scan.table_name.to_string(), lock.unaliased));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    scans.sort();
    scans
}

#[test]
fn a_lock_records_whether_its_scan_is_read_through_a_table_alias() {
    assert_eq!(
        scan_lock_unaliased("SELECT o.order_id FROM orders o FOR UPDATE"),
        vec![("orders".to_string(), false)]
    );
    assert_eq!(
        scan_lock_unaliased("SELECT order_id FROM orders FOR UPDATE"),
        vec![("orders".to_string(), true)]
    );
    // An inner clause keeps the derived table's own locking level.
    assert_eq!(
        scan_lock_unaliased(
            "SELECT s.order_id FROM \
             (SELECT order_id FROM orders WHERE order_id > 1 FOR UPDATE) s"
        ),
        vec![("orders".to_string(), true)]
    );
    // A caller can lock through a name-preserving projection and filter,
    // but must not move its lock across a limit or a column rename.
    for (body, separate_level) in [
        ("SELECT order_id FROM orders", false),
        ("SELECT order_id FROM orders WHERE order_id > 1", false),
        ("SELECT order_id FROM orders LIMIT 1", true),
        ("SELECT order_id AS id FROM orders", true),
    ] {
        assert_eq!(
            scan_lock_unaliased(&format!("SELECT * FROM ({body}) s FOR UPDATE OF s")),
            vec![("orders".to_string(), separate_level)],
            "{body}"
        );
    }
    // A table alias inside a derived table the clause reaches into stays
    // that table's alias.
    assert_eq!(
        scan_lock_unaliased(
            "SELECT s.order_id FROM (SELECT o.order_id FROM orders o) s FOR UPDATE"
        ),
        vec![("orders".to_string(), false)]
    );
}

/// The SQLSTATE and message a statement's planning fails with.
fn planning_sqlstate(sql: &str) -> (String, String) {
    let error = logical_plan(sql).expect_err(sql);
    let DataFusionError::External(external) = error.find_root() else {
        panic!("{sql}: expected a SQLSTATE error, got {error}");
    };
    let Some(error) = external.downcast_ref::<DataFusionSqlStateError>() else {
        panic!("{sql}: expected a SQLSTATE error, got {external}");
    };
    (error.sqlstate.clone(), error.message.clone())
}

/// The innermost query with a column of a bare name settles what it names,
/// where several of its columns have it too: a subquery reads none of them,
/// and no column of a query farther out.
#[test]
fn a_subquery_names_no_column_its_enclosing_query_has_twice() {
    for sql in [
        "UPDATE person SET last_name = (SELECT o_item_id FROM orders WHERE customer_id = id) \
         FROM person AS other WHERE other.id = person.id",
        "DELETE FROM person USING person AS other \
         WHERE EXISTS (SELECT 1 FROM orders WHERE customer_id = id)",
        "SELECT (SELECT o_item_id FROM orders WHERE customer_id = id) \
         FROM person a, person b",
        "SELECT 1 FROM person WHERE EXISTS (SELECT 1 FROM j1, person a, person b \
         WHERE j1_id = (SELECT max(order_id) FROM orders WHERE customer_id = id))",
    ] {
        assert_eq!(
            planning_sqlstate(sql),
            (
                "42702".to_string(),
                "column reference \"id\" is ambiguous".to_string()
            ),
            "{sql}"
        );
    }
    let error = logical_plan("SELECT (SELECT id FROM person a, person b) FROM person")
        .unwrap_err();
    assert_contains!(error.strip_backtrace(), "Ambiguous reference to unqualified field id");
}

/// A derived table, common table expression or aliased join that gives
/// several columns one name makes a reference to that name ambiguous
/// (42702), written qualified or not and through another alias of the
/// relation, as PostgreSQL refuses it. Its other columns, a `*` over it and
/// the one column a USING join merges its copies into stay readable.
#[test]
fn a_name_several_columns_of_a_derived_relation_share_is_ambiguous() {
    for (sql, name) in [
        ("SELECT j1_id FROM (SELECT a.j1_id, b.j1_id FROM j1 a, j1 b) q", "j1_id"),
        ("SELECT q.j1_id FROM (SELECT a.j1_id, b.j1_id FROM j1 a, j1 b) q", "j1_id"),
        (
            "WITH c AS (SELECT a.j1_id, b.j1_id FROM j1 a, j1 b) SELECT j1_id FROM c",
            "j1_id",
        ),
        (
            "WITH c AS (SELECT a.j1_id, b.j1_id FROM j1 a, j1 b) SELECT x.j1_id FROM c x",
            "j1_id",
        ),
        (
            "SELECT j.j1_string FROM (j1 JOIN j1 AS b USING (j1_id)) AS j",
            "j1_string",
        ),
    ] {
        assert_eq!(
            planning_sqlstate(sql),
            (
                "42702".to_string(),
                format!("column reference \"{name}\" is ambiguous")
            ),
            "{sql}"
        );
    }
    for sql in [
        "SELECT j1_string FROM (SELECT a.j1_id, b.j1_id, a.j1_string FROM j1 a, j1 b) q",
        "SELECT * FROM (SELECT a.j1_id, b.j1_id FROM j1 a, j1 b) q",
        "SELECT j.j1_id FROM (j1 JOIN j1 AS b USING (j1_id)) AS j",
    ] {
        logical_plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// A join that takes a condition, written without ON, USING or NATURAL, is
/// a syntax error (42601), as PostgreSQL's grammar refuses it; CROSS JOIN, a
/// comma join and NATURAL JOIN take none.
#[test]
fn a_join_written_without_its_condition_is_a_syntax_error() {
    for sql in [
        "SELECT * FROM j1 JOIN j2",
        "SELECT * FROM j1 INNER JOIN j2",
        "SELECT * FROM j1 LEFT JOIN j2",
        "SELECT * FROM j1 RIGHT JOIN j2",
        "SELECT * FROM j1 FULL JOIN j2",
    ] {
        assert_eq!(planning_sqlstate(sql).0, "42601", "{sql}");
    }
    for sql in [
        "SELECT * FROM j1 CROSS JOIN j2",
        "SELECT * FROM j1, j2",
        "SELECT * FROM j1 NATURAL JOIN j2",
    ] {
        logical_plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

/// Each table scan of a plan with the lock mode it carries, by table name.
fn scan_lock_modes(sql: &str) -> Vec<(String, Option<TableScanRowLockMode>)> {
    let plan = logical_plan(sql).unwrap();
    let mut scans = vec![];
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            scans.push((
                scan.table_name.to_string(),
                scan.row_lock.map(|lock| lock.mode),
            ));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    scans.sort_by(|left, right| left.0.cmp(&right.0));
    scans
}

/// A locking clause resolves each `OF` target among the FROM items of its
/// own query level by reference name, and refuses a target that is not a
/// relation or derived table, as PostgreSQL's parse analysis does. Every
/// target resolves before any lock is checked against the join tree.
#[rstest]
#[case::unknown(
    "SELECT o.order_id FROM orders o FOR UPDATE OF missing",
    "42P01",
    "relation \"missing\" in FOR UPDATE clause not found in FROM clause"
)]
#[case::alias_hides_relation_name(
    "SELECT o.order_id FROM orders o FOR KEY SHARE OF orders",
    "42P01",
    "relation \"orders\" in FOR KEY SHARE clause not found in FROM clause"
)]
#[case::relation_inside_derived_table(
    "SELECT s.order_id FROM (SELECT order_id FROM orders) s FOR UPDATE OF orders",
    "42P01",
    "relation \"orders\" in FOR UPDATE clause not found in FROM clause"
)]
#[case::qualified(
    "SELECT o.order_id FROM orders o FOR UPDATE OF public.o",
    "42601",
    "FOR UPDATE must specify unqualified relation names"
)]
#[case::common_table_expression(
    "WITH k AS (SELECT order_id FROM orders) SELECT order_id FROM k FOR SHARE OF k",
    "0A000",
    "FOR SHARE cannot be applied to a WITH query"
)]
#[case::aliased_join(
    "SELECT j.order_id FROM (orders o JOIN lineitem l ON o.o_item_id = l.l_item_id) AS j \
     FOR UPDATE OF j",
    "0A000",
    "FOR UPDATE cannot be applied to a join"
)]
#[case::unresolved_target_before_null_extended_lock(
    "SELECT o.order_id FROM orders o LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id \
     FOR UPDATE OF l FOR UPDATE OF missing",
    "42P01",
    "relation \"missing\" in FOR UPDATE clause not found in FROM clause"
)]
fn locking_clause_target_resolution(
    #[case] sql: &str,
    #[case] sqlstate: &str,
    #[case] message: &str,
) {
    assert_eq!(
        planning_sqlstate(sql),
        (sqlstate.to_string(), message.to_string())
    );
}

/// No locking clause locks a relation an outer join can null-extend: no row
/// of it stands behind a null-extended result row. A locked derived table
/// locks every relation it reads, so its own outer joins count too.
#[rstest]
#[case::left_join_target(
    "SELECT o.order_id FROM orders o LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id \
     FOR UPDATE OF l",
    "FOR UPDATE"
)]
#[case::left_join_every_relation(
    "SELECT o.order_id FROM orders o LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id \
     FOR UPDATE",
    "FOR UPDATE"
)]
#[case::right_join_left_side(
    "SELECT o.order_id FROM lineitem l RIGHT JOIN orders o ON o.o_item_id = l.l_item_id \
     FOR SHARE OF l",
    "FOR SHARE"
)]
#[case::full_join(
    "SELECT o.order_id FROM orders o FULL JOIN lineitem l ON o.o_item_id = l.l_item_id \
     FOR NO KEY UPDATE OF o",
    "FOR NO KEY UPDATE"
)]
#[case::nested_inner_join_on_nullable_side(
    "SELECT o.order_id FROM orders o LEFT JOIN \
     (lineitem l JOIN person p ON l.l_item_id = p.id) ON o.o_item_id = l.l_item_id \
     FOR KEY SHARE OF p",
    "FOR KEY SHARE"
)]
#[case::derived_table_on_nullable_side(
    "SELECT o.order_id FROM orders o \
     LEFT JOIN (SELECT l_item_id FROM lineitem) s ON o.o_item_id = s.l_item_id \
     FOR UPDATE OF s",
    "FOR UPDATE"
)]
#[case::outer_join_inside_derived_table(
    "SELECT q.order_id FROM (SELECT o.order_id FROM orders o \
     LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id) q FOR UPDATE OF q",
    "FOR UPDATE"
)]
#[case::strongest_lock_on_the_relation(
    "SELECT o.order_id FROM orders o LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id \
     FOR SHARE OF l FOR UPDATE OF l",
    "FOR UPDATE"
)]
fn locking_clause_refuses_null_extended_relations(
    #[case] sql: &str,
    #[case] strength: &str,
) {
    assert_eq!(
        planning_sqlstate(sql),
        (
            "0A000".to_string(),
            format!("{strength} cannot be applied to the nullable side of an outer join")
        )
    );
}

#[test]
fn locking_clause_locks_the_relations_its_target_reads() {
    // The preserved side of an outer join may be locked.
    assert_eq!(
        scan_lock_modes(
            "SELECT o.order_id FROM orders o LEFT JOIN lineitem l ON o.o_item_id = l.l_item_id \
             FOR UPDATE OF o"
        ),
        vec![
            ("lineitem".to_string(), None),
            ("orders".to_string(), Some(TableScanRowLockMode::ForUpdate)),
        ]
    );
    // A derived table locks every relation it reads, aliased or not.
    assert_eq!(
        scan_lock_modes(
            "SELECT q.order_id FROM (SELECT o.order_id FROM orders o \
             JOIN lineitem l ON o.o_item_id = l.l_item_id) q, person \
             FOR SHARE OF q"
        ),
        vec![
            ("lineitem".to_string(), Some(TableScanRowLockMode::ForShare)),
            ("orders".to_string(), Some(TableScanRowLockMode::ForShare)),
            ("person".to_string(), None),
        ]
    );
    // A member of an aliased join is a FROM item of the query level itself.
    assert_eq!(
        scan_lock_modes(
            "SELECT j.order_id FROM (orders o JOIN lineitem l ON o.o_item_id = l.l_item_id) \
             AS j FOR NO KEY UPDATE OF l"
        ),
        vec![
            (
                "lineitem".to_string(),
                Some(TableScanRowLockMode::ForNoKeyUpdate)
            ),
            ("orders".to_string(), None),
        ]
    );
    // An unaliased relation is addressed by its own name.
    assert_eq!(
        scan_lock_modes("SELECT order_id FROM orders, person FOR KEY SHARE OF orders"),
        vec![
            (
                "orders".to_string(),
                Some(TableScanRowLockMode::ForKeyShare)
            ),
            ("person".to_string(), None),
        ]
    );
}

/// A locking clause locks no row of a common table expression: one without
/// `OF` passes over CTE references at its own level and inside the derived
/// tables it locks, as PostgreSQL's `transformLockingClause` skips `RTE_CTE`.
#[test]
fn locking_clause_without_of_skips_common_table_expressions() {
    assert_eq!(
        scan_lock_modes(
            "WITH k AS (SELECT order_id FROM orders) \
             SELECT p.id FROM k JOIN person p ON k.order_id = p.id FOR UPDATE"
        ),
        vec![
            ("orders".to_string(), None),
            ("person".to_string(), Some(TableScanRowLockMode::ForUpdate)),
        ]
    );
    assert_eq!(
        scan_lock_modes(
            "WITH k AS (SELECT order_id FROM orders) \
             SELECT q.id FROM (SELECT p.id FROM k AS r JOIN person p ON r.order_id = p.id) q \
             FOR SHARE"
        ),
        vec![
            ("orders".to_string(), None),
            ("person".to_string(), Some(TableScanRowLockMode::ForShare)),
        ]
    );
}

/// A host that resolves the prefix arithmetic operators itself: an untyped
/// string operand takes the floating-point type, and a text operand has no
/// such operator.
#[derive(Debug)]
struct PrefixOperandPlanner;

impl ExprPlanner for PrefixOperandPlanner {
    fn plan_prefix_operand(
        &self,
        op: &sqlparser::ast::UnaryOperator,
        operand: Expr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        match &operand {
            Expr::Literal(
                datafusion_common::ScalarValue::Utf8(_),
                _,
            ) => {
                let typed = operand.cast_to(&DataType::Float64, schema)?;
                Ok(match op {
                    sqlparser::ast::UnaryOperator::Minus => PlannerResult::Original(typed),
                    _ => PlannerResult::Planned(typed),
                })
            }
            _ if operand.get_type(schema)? == DataType::Utf8 => {
                datafusion_common::plan_err!("operator does not exist: {op} text")
            }
            _ => Ok(PlannerResult::Original(operand)),
        }
    }
}

fn plan_with_prefix_operand_planner(sql: &str) -> Result<LogicalPlan> {
    let state =
        MockSessionState::default().with_expr_planner(Arc::new(PrefixOperandPlanner));
    let context = MockContextProvider { state };
    let mut statements = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    let statement = statements.pop_front().expect("one statement");
    SqlToRel::new(&context).statement_to_plan(statement)
}

#[test]
fn prefix_operators_resolve_their_operand_through_the_host() {
    assert_snapshot!(
        plan_with_prefix_operand_planner("SELECT +'1', -'1'").unwrap(),
        @r#"
    Projection: CAST(Utf8("1") AS Float64), (- CAST(Utf8("1") AS Float64))
      EmptyRelation: rows=1
    "#
    );
    for sql in [
        "SELECT +first_name FROM person",
        "SELECT -first_name FROM person",
    ] {
        let error = plan_with_prefix_operand_planner(sql)
            .expect_err("text has no prefix operator");
        assert_contains!(error.to_string(), "operator does not exist");
        assert_contains!(error.to_string(), " text");
    }
    // An operand the host leaves alone takes the default planning.
    assert_snapshot!(
        plan_with_prefix_operand_planner("SELECT +age, -age FROM person").unwrap(),
        @r#"
    Projection: person.age, (- person.age)
      TableScan: person
    "#
    );
    let error = logical_plan("SELECT +'1'").expect_err("the default check refuses text");
    assert_contains!(
        error.to_string(),
        "Unary operator '+' only supports numeric, interval and timestamp types"
    );
}

#[test]
fn prefix_operators_without_a_spelling_are_the_hosts_or_do_not_exist() {
    allow_duplicates! {
        for sql in ["SELECT %% '1'", "SELECT OPERATOR(public.%%) '1'"] {
            assert_snapshot!(
                plan_with_prefix_operand_planner(sql).unwrap(),
                @r#"
            Projection: CAST(Utf8("1") AS Float64)
              EmptyRelation: rows=1
            "#
            );
        }
    }
    for (sql, name) in [
        ("SELECT %% age FROM person", "operator %% does not exist"),
        (
            "SELECT OPERATOR(public.%%) age FROM person",
            "operator public.%% does not exist",
        ),
    ] {
        let error = plan_with_prefix_operand_planner(sql)
            .expect_err("no planner declares the operator");
        assert_contains!(error.to_string(), name);
    }
    // A qualified name of a prefix operator with its own spelling is that
    // operator.
    allow_duplicates! {
        for sql in [
            "SELECT OPERATOR(pg_catalog.-) age FROM person",
            "SELECT OPERATOR(-) age FROM person",
        ] {
            assert_snapshot!(
                plan_with_prefix_operand_planner(sql).unwrap(),
                @r#"
            Projection: (- person.age)
              TableScan: person
            "#
            );
        }
    }
}

fn logical_plan(sql: &str) -> Result<LogicalPlan> {
    logical_plan_with_options(sql, ParserOptions::default())
}

mod postgres_planning_semantics {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field};
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{
        Constraint, DFSchema, DataFusionError, DataFusionSqlStateError, Result,
        ScalarValue, SchemaError,
    };
    use datafusion_expr::dml::ConflictTarget;
    use datafusion_expr::expr::ScalarFunction;
    use datafusion_expr::{
        BinaryExpr, CreateMemoryTable, DdlStatement, Distinct, DistinctOn, Expr,
        GetFieldAccess, InsertOp, LogicalPlan, Operator, ScalarUDF, WriteOp, col, lit,
    };
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_sql::parser::DFParser;
    use datafusion_sql::planner::{
        ExprPlanner, PlannerContext, PlannerResult, RawFieldAccessExpr, RawSubscriptExpr,
        SqlToRel, SubscriptStep,
    };
    use sqlparser::dialect::PostgreSqlDialect;

    use super::{logical_plan, make_udf};
    use crate::common::{MockContextProvider, MockSessionState};

    /// Shows that each planner hook ran: a condition written as the text
    /// `'true'` becomes the boolean `true`, one written as `'construct'` is
    /// refused naming the position it stands in, the arguments of `sqrt`
    /// become the constant 4, and an array slice plans as its lower bound.
    #[derive(Debug)]
    struct HookProbePlanner;

    impl ExprPlanner for HookProbePlanner {
        fn plan_condition(
            &self,
            expr: Expr,
            construct: &str,
            _schema: &DFSchema,
        ) -> Result<PlannerResult<Expr>> {
            match expr {
                Expr::Literal(ScalarValue::Utf8(Some(text)), _) if text == "true" => {
                    Ok(PlannerResult::Original(lit(true)))
                }
                Expr::Literal(ScalarValue::Utf8(Some(text)), _) if text == "construct" => {
                    Err(DataFusionError::Plan(format!("condition of {construct}")))
                }
                other => Ok(PlannerResult::Original(other)),
            }
        }

        fn plan_function_arguments(
            &self,
            function: &Arc<ScalarUDF>,
            call_name: &sqlparser::ast::ObjectName,
            call_span: Option<datafusion_common::Span>,
            args: Vec<Expr>,
            _schema: &DFSchema,
        ) -> Result<PlannerResult<Vec<Expr>>> {
            if call_name.to_string() == "\"sqrt\"" {
                let column = call_span.map(|span| span.start.column);
                return datafusion_common::plan_err!("{call_name} at {column:?}");
            }
            Ok(PlannerResult::Original(if function.name() == "sqrt" {
                vec![lit(4i64)]
            } else {
                args
            }))
        }

        fn plan_field_access(
            &self,
            expr: RawFieldAccessExpr,
            _schema: &DFSchema,
        ) -> Result<PlannerResult<RawFieldAccessExpr>> {
            match expr.field_access {
                GetFieldAccess::ListRange { start, .. } => {
                    Ok(PlannerResult::Planned(*start))
                }
                field_access => Ok(PlannerResult::Original(RawFieldAccessExpr {
                    field_access,
                    expr: expr.expr,
                    span: expr.span,
                })),
            }
        }
    }

    fn plan_with_hook_probe(sql: &str) -> Result<LogicalPlan> {
        let state = MockSessionState::default()
            .with_scalar_function(Arc::new(make_udf(
                "sqrt",
                vec![DataType::Int64],
                DataType::Int64,
            )))
            .with_scalar_function(Arc::new(make_udf(
                "substr",
                vec![DataType::Utf8, DataType::Int32, DataType::Int32],
                DataType::Utf8,
            )))
            .with_scalar_function(Arc::new(make_udf(
                "pg_collate",
                vec![DataType::Utf8, DataType::Utf8],
                DataType::Utf8,
            )))
            .with_aggregate_function(count_udaf())
            .with_expr_planner(Arc::new(HookProbePlanner));
        let context = MockContextProvider { state };
        let planner = SqlToRel::new(&context);
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let statement = statements.pop_front().expect("one statement");
        planner.statement_to_plan(statement)
    }

    fn sqlstate(err: &DataFusionError) -> Option<&str> {
        match err.find_root() {
            DataFusionError::External(external) => external
                .downcast_ref::<DataFusionSqlStateError>()
                .map(|error| error.sqlstate.as_str()),
            _ => None,
        }
    }

    fn plan_has(plan: &LogicalPlan, predicate: impl Fn(&LogicalPlan) -> bool) -> bool {
        let mut found = false;
        plan.apply(|node| {
            if predicate(node) {
                found = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        found
    }

    /// The arguments of the first call to the scalar function `name` in `plan`.
    fn scalar_call_args(plan: &LogicalPlan, name: &str) -> Option<Vec<Expr>> {
        let mut args = None;
        plan.apply(|node| {
            node.apply_expressions(|expr| {
                expr.apply(|nested| {
                    if let Expr::ScalarFunction(function) = nested
                        && function.name() == name
                    {
                        args = Some(function.args.clone());
                        return Ok(TreeNodeRecursion::Stop);
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })
        })
        .expect("walking the plan cannot fail");
        args
    }

    fn distinct_on(plan: &LogicalPlan) -> Option<DistinctOn> {
        let mut found = None;
        plan.apply(|node| {
            if let LogicalPlan::Distinct(Distinct::On(distinct_on)) = node {
                found = Some(distinct_on.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        found
    }

    #[test]
    fn where_having_and_join_on_conditions_run_through_plan_condition() {
        let is_true_filter = |node: &LogicalPlan| matches!(node, LogicalPlan::Filter(filter) if filter.predicate == lit(true));

        let plan = plan_with_hook_probe("SELECT id FROM person WHERE 'true'").unwrap();
        assert!(plan_has(&plan, is_true_filter));

        let plan =
            plan_with_hook_probe("SELECT state FROM person GROUP BY state HAVING 'true'")
                .unwrap();
        assert!(plan_has(&plan, is_true_filter));

        let plan =
            plan_with_hook_probe("SELECT id FROM person JOIN orders ON 'true'").unwrap();
        assert!(plan_has(&plan, |node| {
            matches!(node, LogicalPlan::Join(join) if join.filter == Some(lit(true)))
        }));
    }

    /// Every position that requires a boolean runs its expression through
    /// `plan_condition`, named as PostgreSQL names it in its diagnostics.
    #[test]
    fn boolean_positions_name_their_construct_to_plan_condition() {
        for (sql, construct) in [
            ("SELECT id FROM person WHERE 'construct'", "WHERE"),
            (
                "SELECT state FROM person GROUP BY state HAVING 'construct'",
                "HAVING",
            ),
            ("SELECT id FROM person JOIN orders ON 'construct'", "JOIN/ON"),
            (
                "SELECT count(*) FILTER (WHERE 'construct') FROM person",
                "FILTER",
            ),
            (
                "SELECT count(*) FILTER (WHERE 'construct') OVER () FROM person",
                "FILTER",
            ),
            ("SELECT 'construct' IS TRUE FROM person", "IS TRUE"),
            ("SELECT 'construct' IS NOT TRUE FROM person", "IS NOT TRUE"),
            ("SELECT 'construct' IS FALSE FROM person", "IS FALSE"),
            ("SELECT 'construct' IS NOT FALSE FROM person", "IS NOT FALSE"),
            ("SELECT 'construct' IS UNKNOWN FROM person", "IS UNKNOWN"),
            ("SELECT 'construct' IS NOT UNKNOWN FROM person", "IS NOT UNKNOWN"),
            (
                "SELECT id FROM (SELECT id FROM person WHERE ('construct')) AS s",
                "WHERE",
            ),
        ] {
            let err = plan_with_hook_probe(sql).unwrap_err();
            datafusion_common::assert_contains!(
                err.to_string(),
                format!("condition of {construct}")
            );
        }
        // The planned condition is what the boolean test reads.
        let plan = plan_with_hook_probe("SELECT 'true' IS NOT TRUE FROM person").unwrap();
        assert!(plan_has(&plan, |node| {
            matches!(node, LogicalPlan::Projection(projection)
                if projection.expr.iter().any(|expr| matches!(
                    expr.clone().unalias(),
                    Expr::IsNotTrue(argument) if *argument == lit(true)
                )))
        }));
    }

    #[test]
    fn scalar_call_arguments_run_through_plan_function_arguments() {
        let plan = plan_with_hook_probe("SELECT sqrt(age) FROM person").unwrap();
        assert_eq!(scalar_call_args(&plan, "sqrt"), Some(vec![lit(4i64)]));
        // The hook sees the name as the call wrote it, and where.
        let err = plan_with_hook_probe("SELECT \"sqrt\"(age) FROM person").unwrap_err();
        datafusion_common::assert_contains!(err.to_string(), "\"sqrt\" at Some(8)");
    }

    #[test]
    fn substr_is_an_ordinary_function_call() {
        let plan =
            plan_with_hook_probe("SELECT SUBSTR(first_name, age, age) FROM person")
                .unwrap();
        assert_eq!(
            scalar_call_args(&plan, "substr"),
            Some(vec![
                col("person.first_name"),
                col("person.age"),
                col("person.age"),
            ])
        );
    }

    #[test]
    fn substr_with_from_or_for_is_a_syntax_error() {
        for sql in [
            "SELECT SUBSTR(first_name FROM age) FROM person",
            "SELECT SUBSTR(first_name FOR age) FROM person",
        ] {
            let err = plan_with_hook_probe(sql).unwrap_err();
            assert_eq!(sqlstate(&err), Some("42601"), "{sql}: {err}");
        }
    }

    #[test]
    fn slice_without_lower_bound_starts_at_the_array_lower_bound() {
        let plan = plan_with_hook_probe("SELECT \"left\"[:2] FROM \"array\"").unwrap();
        assert!(plan_has(&plan, |node| {
            matches!(node, LogicalPlan::Projection(projection)
                if projection.expr.iter().any(|expr| expr.clone().unalias() == lit(i64::MIN)))
        }));
    }

    /// Plans a run of subscripts as `subscripts(value, run length, slices in
    /// the run)`.
    #[derive(Debug)]
    struct SubscriptRunPlanner;

    impl ExprPlanner for SubscriptRunPlanner {
        fn plan_subscripts(
            &self,
            run: RawSubscriptExpr,
            _schema: &DFSchema,
        ) -> Result<PlannerResult<RawSubscriptExpr>> {
            let slices = run
                .subscripts
                .iter()
                .filter(|subscript| matches!(subscript, SubscriptStep::Slice { .. }))
                .count();
            let list =
                DataType::List(Arc::new(Field::new_list_field(DataType::Int64, true)));
            let udf = Arc::new(make_udf(
                "subscripts",
                vec![list.clone(), DataType::Int64, DataType::Int64],
                list,
            ));
            Ok(PlannerResult::Planned(Expr::ScalarFunction(
                ScalarFunction::new_udf(
                    udf,
                    vec![
                        run.expr,
                        lit(run.subscripts.len() as i64),
                        lit(slices as i64),
                    ],
                ),
            )))
        }
    }

    fn plan_with_subscript_runs(sql: &str) -> Result<LogicalPlan> {
        let state =
            MockSessionState::default().with_expr_planner(Arc::new(SubscriptRunPlanner));
        let context = MockContextProvider { state };
        let planner = SqlToRel::new(&context);
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let statement = statements.pop_front().expect("one statement");
        planner.statement_to_plan(statement)
    }

    /// Subscripts written together reach the planner as one run, whatever
    /// mix of indexes and slices; parentheses end a run.
    #[test]
    fn subscripts_written_together_are_planned_as_one_run() {
        let is_left =
            |expr: &Expr| matches!(expr, Expr::Column(column) if column.name == "left");
        let plan = plan_with_subscript_runs("SELECT \"left\"[1][2:3][:4] FROM \"array\"")
            .unwrap();
        let args = scalar_call_args(&plan, "subscripts").expect("the run is planned");
        let [value, length, slices] =
            <[Expr; 3]>::try_from(args).expect("three arguments");
        assert!(is_left(&value), "{value}");
        assert_eq!((length, slices), (lit(3i64), lit(2i64)));

        let plan =
            plan_with_subscript_runs("SELECT (\"left\"[1:2])[1] FROM \"array\"").unwrap();
        let args =
            scalar_call_args(&plan, "subscripts").expect("the outer run is planned");
        let [inner, length, slices] =
            <[Expr; 3]>::try_from(args).expect("three arguments");
        assert_eq!((length, slices), (lit(1i64), lit(0i64)));
        let Expr::ScalarFunction(inner) = inner else {
            panic!("the parenthesized run is planned on its own: {inner}");
        };
        let [value, length, slices] =
            <[Expr; 3]>::try_from(inner.args).expect("three arguments");
        assert!(is_left(&value), "{value}");
        assert_eq!((length, slices), (lit(1i64), lit(1i64)));
    }

    #[test]
    fn collate_passes_the_collation_name_without_recasing() {
        let plan =
            plan_with_hook_probe("SELECT first_name COLLATE \"C\" FROM person").unwrap();
        assert_eq!(
            scalar_call_args(&plan, "pg_collate").and_then(|args| args.get(1).cloned()),
            Some(lit("C"))
        );

        let plan = plan_with_hook_probe(
            "SELECT first_name COLLATE pg_catalog.\"POSIX\" FROM person",
        )
        .unwrap();
        assert_eq!(
            scalar_call_args(&plan, "pg_collate").and_then(|args| args.get(1).cloned()),
            Some(lit("pg_catalog.\"POSIX\""))
        );
    }

    #[test]
    fn on_conflict_on_constraint_names_the_constraint_as_catalogued() {
        let plan = logical_plan(
            "INSERT INTO person (id, first_name, last_name) VALUES (1, 'A', 'B') \
             ON CONFLICT ON CONSTRAINT \"PersonKey\" DO NOTHING",
        )
        .unwrap();
        let LogicalPlan::Dml(dml) = plan else {
            panic!("expected DML plan");
        };
        let WriteOp::Insert(InsertOp::WithConflictClause(conflict)) = &dml.op else {
            panic!("expected INSERT with ON CONFLICT");
        };
        assert_eq!(
            conflict.conflict_target,
            Some(ConflictTarget::OnConstraint("PersonKey".to_string()))
        );
    }

    /// An inference clause resolves to every unique index whose keys are its
    /// elements, in whatever order and however often each is written, and a
    /// partial index only where the clause names its predicate.
    #[test]
    fn on_conflict_inference_resolves_to_every_matching_index() {
        type Resolved = (Option<ConflictTarget>, Option<Vec<String>>);
        let target = |clause: &str| -> Result<Resolved> {
            let sql = format!(
                "INSERT INTO person (id, first_name, last_name) VALUES (1, 'A', 'B') \
                 ON CONFLICT {clause} DO NOTHING"
            );
            match logical_plan(&sql)? {
                LogicalPlan::Dml(dml) => match dml.op {
                    WriteOp::Insert(InsertOp::WithConflictClause(conflict)) => {
                        Ok((conflict.conflict_target, dml.target_read_columns))
                    }
                    other => panic!("expected INSERT with ON CONFLICT: {other:?}"),
                },
                other => panic!("expected DML plan: {other:?}"),
            }
        };
        for (clause, ids) in [
            ("(id)", vec![1, 2]),
            ("(id, (id))", vec![1, 2]),
            ("(last_name, first_name)", vec![3]),
            ("(age) WHERE age > 20", vec![4]),
        ] {
            let (resolved, _) = target(clause).expect(clause);
            assert_eq!(resolved, Some(ConflictTarget::Indexes(ids)), "{clause}");
        }
        let (_, read) = target("(age) WHERE age > 20").unwrap();
        assert!(
            read.expect("bound target reads")
                .iter()
                .any(|name| name == "age")
        );
        for clause in ["(first_name)", "(age)", "(age) WHERE age > 21"] {
            let err = target(clause).expect_err(clause);
            assert_eq!(sqlstate(&err), Some("42P10"), "{clause}: {err}");
        }
        // A name that is no column of the table is that, not a key no index has.
        for clause in ["(nosuch)", "(id, nosuch)", "(age) WHERE nosuch > 20"] {
            let err = target(clause).expect_err(clause);
            assert!(
                matches!(
                    err.find_root(),
                    DataFusionError::SchemaError(inner, _) if matches!(
                        inner.as_ref(),
                        SchemaError::FieldNotFound { field, .. } if field.name() == "nosuch"
                    )
                ),
                "{clause}: {err}"
            );
        }
    }

    #[test]
    fn on_conflict_on_qualified_constraint_is_a_syntax_error() {
        let err = logical_plan(
            "INSERT INTO person (id, first_name, last_name) VALUES (1, 'A', 'B') \
             ON CONFLICT ON CONSTRAINT public.person_pkey DO NOTHING",
        )
        .unwrap_err();
        assert_eq!(sqlstate(&err), Some("42601"), "{err}");
    }

    #[test]
    fn foreign_key_target_is_the_identifier_values_of_its_name() {
        let plan = logical_plan(
            "CREATE TABLE child (id INT, parent_id INT REFERENCES app.\"Parent\" (id))",
        )
        .unwrap();
        let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
            spec,
            ..
        })) = plan
        else {
            panic!("expected CreateMemoryTable plan");
        };
        let referenced =
            spec.constraints
                .iter()
                .find_map(|constraint| match constraint {
                    Constraint::ForeignKey {
                        referenced_table, ..
                    } => Some(referenced_table.clone()),
                    _ => None,
                });
        assert_eq!(referenced.as_deref(), Some("app.Parent"));
    }

    #[test]
    fn partition_key_opclass_and_collation_are_identifier_values() {
        let plan = logical_plan(
            "CREATE TABLE measurements (city TEXT) \
             PARTITION BY RANGE (city COLLATE \"C\" pg_catalog.\"text_pattern_ops\")",
        )
        .unwrap();
        let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
            spec,
            ..
        })) = plan
        else {
            panic!("expected CreateMemoryTable plan");
        };
        let partitioning = spec.partitioning.expect("partitioned table");
        assert_eq!(partitioning.keys[0].collation.as_deref(), Some("C"));
        assert_eq!(
            partitioning.keys[0].opclass.as_deref(),
            Some("pg_catalog.text_pattern_ops")
        );
    }

    #[test]
    fn partition_key_column_must_exist() {
        for (sql, message) in [
            (
                "CREATE TABLE measurements (city TEXT) PARTITION BY RANGE (town)",
                "column \"town\" named in partition key does not exist",
            ),
            (
                "CREATE TABLE measurements (city TEXT) PARTITION BY LIST (\"City\")",
                "column \"City\" named in partition key does not exist",
            ),
        ] {
            let err = logical_plan(sql).expect_err("missing key column");
            assert_eq!(sqlstate(&err), Some("42703"), "{sql}: {err}");
            datafusion_common::assert_contains!(err.to_string(), message);
        }
    }

    fn plan_with_state(sql: &str, state: MockSessionState) -> Result<LogicalPlan> {
        let context = MockContextProvider { state };
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let statement = statements.pop_front().expect("one statement");
        SqlToRel::new(&context).statement_to_plan(statement)
    }

    fn projected_exprs(plan: &LogicalPlan) -> Vec<Expr> {
        match plan {
            LogicalPlan::Projection(projection) => projection.expr.clone(),
            other => panic!("expected a projection, got {other}"),
        }
    }

    #[test]
    fn hex_string_is_a_bit_string_under_postgresql() {
        let mut state = MockSessionState::default();
        state.config_options.sql_parser.dialect =
            datafusion_common::config::Dialect::PostgreSQL;
        let plan = plan_with_state("SELECT X'1F', x'', X'a'", state).unwrap();
        let bit = |digits: &str| {
            Expr::Literal(
                ScalarValue::Utf8(Some(digits.to_string())),
                Some(datafusion_common::metadata::FieldMetadata::from(
                    std::collections::HashMap::from([(
                        "pg_type".to_string(),
                        "bit".to_string(),
                    )]),
                )),
            )
        };
        let literals = projected_exprs(&plan)
            .into_iter()
            .map(|expr| match expr {
                Expr::Alias(alias) => *alias.expr,
                other => other,
            })
            .collect::<Vec<_>>();
        assert_eq!(literals, vec![bit("00011111"), bit(""), bit("1010")]);

        let mut state = MockSessionState::default();
        state.config_options.sql_parser.dialect =
            datafusion_common::config::Dialect::PostgreSQL;
        let err = plan_with_state("SELECT X'fg'", state).unwrap_err();
        assert_eq!(sqlstate(&err), Some("22P02"), "{err}");
        datafusion_common::assert_contains!(
            err.to_string(),
            "\"g\" is not a valid hexadecimal digit"
        );

        // Other dialects keep the binary string.
        let plan = plan_with_state("SELECT X'1F'", MockSessionState::default()).unwrap();
        assert!(matches!(
            projected_exprs(&plan).first(),
            Some(Expr::Literal(ScalarValue::Binary(Some(bytes)), _)) if bytes == &[0x1f]
        ));
    }

    #[test]
    fn similar_to_matches_the_escaped_pattern_as_a_regex() {
        // Each query plans against a `similar_to_escape` of the arity it calls.
        let similar_to_shapes = |sql: &str, arity: usize| {
            let state =
                MockSessionState::default().with_scalar_function(Arc::new(make_udf(
                    "similar_to_escape",
                    vec![DataType::Utf8; arity],
                    DataType::Utf8,
                )));
            projected_exprs(&plan_with_state(sql, state).unwrap())
                .into_iter()
                .map(|expr| match expr {
                    Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
                        let Expr::ScalarFunction(call) = *right else {
                            panic!("expected similar_to_escape, got {right}");
                        };
                        assert_eq!(*left, col("person.first_name"));
                        assert_eq!(call.name(), "similar_to_escape");
                        (op, call.args)
                    }
                    other => panic!("expected a regex match, got {other}"),
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(
            similar_to_shapes("SELECT first_name SIMILAR TO 'J%' FROM person", 1),
            vec![(Operator::RegexMatch, vec![lit("J%")])]
        );
        assert_eq!(
            similar_to_shapes(
                "SELECT first_name NOT SIMILAR TO 'J%' ESCAPE '!', \
                 first_name SIMILAR TO 'J%' ESCAPE NULL FROM person",
                2,
            ),
            vec![
                (Operator::RegexNotMatch, vec![lit("J%"), lit("!")]),
                (
                    Operator::RegexMatch,
                    // An untyped NULL, whose type the call settles.
                    vec![lit("J%"), Expr::Literal(ScalarValue::Null, None)]
                ),
            ]
        );
        // The escape is any expression, here a column of the row.
        assert_eq!(
            similar_to_shapes(
                "SELECT first_name SIMILAR TO 'J%' ESCAPE last_name FROM person",
                2,
            ),
            vec![(
                Operator::RegexMatch,
                vec![lit("J%"), col("person.last_name")]
            )]
        );
    }

    #[test]
    fn ungrouped_column_is_named_by_its_range_variable() {
        for (sql, column) in [
            ("SELECT age FROM person GROUP BY state", "person.age"),
            ("SELECT p.age FROM person p GROUP BY p.state", "p.age"),
            (
                "SELECT state FROM person GROUP BY state HAVING max(age) > 1 ORDER BY id",
                "person.id",
            ),
        ] {
            let err = logical_plan(sql).expect_err("ungrouped column");
            assert_eq!(sqlstate(&err), Some("42803"), "{sql}: {err}");
            datafusion_common::assert_contains!(
                err.to_string(),
                format!(
                    "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
                )
            );
        }
    }

    #[test]
    fn distinct_on_over_grouped_rows_is_planned_after_aggregation() {
        let plan = logical_plan(
            "SELECT DISTINCT ON (state) state, count(*) FROM person \
             GROUP BY state ORDER BY state, count(*) DESC",
        )
        .unwrap();
        let distinct_on = distinct_on(&plan).expect("DISTINCT ON node");
        assert!(matches!(
            distinct_on.input.as_ref(),
            LogicalPlan::Aggregate(_)
        ));
        assert_eq!(distinct_on.sort_expr.as_ref().map(Vec::len), Some(2));
    }

    #[test]
    fn aggregate_written_only_in_distinct_on_is_aggregated() {
        let plan = logical_plan(
            "SELECT DISTINCT ON (count(*)) state FROM person GROUP BY state",
        )
        .unwrap();
        let distinct_on = distinct_on(&plan).expect("DISTINCT ON node");
        let LogicalPlan::Aggregate(aggregate) = distinct_on.input.as_ref() else {
            panic!("DISTINCT ON must read the aggregated rows");
        };
        assert_eq!(aggregate.aggr_expr.len(), 1);
    }

    #[test]
    fn distinct_on_over_windowed_rows_is_planned_after_the_window() {
        let plan = logical_plan(
            "SELECT DISTINCT ON (sum(age) OVER (PARTITION BY state)) id FROM person",
        )
        .unwrap();
        let distinct_on = distinct_on(&plan).expect("DISTINCT ON node");
        assert!(matches!(distinct_on.input.as_ref(), LogicalPlan::Window(_)));
    }

    #[test]
    fn distinct_on_reads_an_output_alias_as_its_expression() {
        let plan = logical_plan(
            "SELECT DISTINCT ON (s) state AS s, id FROM person ORDER BY s, id",
        )
        .unwrap();
        let distinct_on = distinct_on(&plan).expect("DISTINCT ON node");
        assert_eq!(distinct_on.on_expr, vec![col("person.state")]);
    }

    #[test]
    fn distinct_on_accepts_its_expressions_leading_order_by_in_any_order() {
        logical_plan(
            "SELECT DISTINCT ON (id, state) id, state FROM person ORDER BY state, id, age",
        )
        .unwrap();
        logical_plan("SELECT DISTINCT ON (id, state) id, state FROM person ORDER BY id")
            .unwrap();
    }

    #[test]
    fn distinct_on_not_leading_order_by_is_42p10() {
        for sql in [
            "SELECT DISTINCT ON (state) id, state FROM person ORDER BY id",
            "SELECT DISTINCT ON (state) id, state FROM person ORDER BY id, state",
        ] {
            let err = logical_plan(sql).unwrap_err();
            assert_eq!(sqlstate(&err), Some("42P10"), "{sql}: {err}");
        }
    }

    #[test]
    fn ungrouped_columns_are_grouping_errors() {
        for sql in [
            "SELECT first_name, count(*) FROM person GROUP BY state",
            "SELECT DISTINCT ON (count(*)) state FROM person",
            "SELECT DISTINCT ON (state) count(*) FROM person",
        ] {
            let err = logical_plan(sql).unwrap_err();
            assert_eq!(sqlstate(&err), Some("42803"), "{sql}: {err}");
        }
    }

    fn plan_with_planner_context(
        sql: &str,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let context = MockContextProvider {
            state: MockSessionState::default(),
        };
        let planner = SqlToRel::new(&context);
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let Some(datafusion_sql::parser::Statement::Statement(statement)) =
            statements.pop_front()
        else {
            panic!("expected one SQL statement");
        };
        planner.sql_statement_to_plan_with_context_ref(&statement, planner_context)
    }

    fn parameter_type(plan: &LogicalPlan, id: &str) -> Option<DataType> {
        plan.get_parameter_fields()
            .expect("parameter fields agree")
            .get(id)
            .cloned()
            .flatten()
            .map(|field| field.data_type().clone())
    }

    /// A caller's complete parameter list is the statement's: a VALUES row
    /// does not retype a declared parameter to the column it writes, and an
    /// undeclared one stays for the caller's resolution to settle.
    #[test]
    fn a_fixed_parameter_list_is_not_retyped_by_the_insert_target() -> Result<()> {
        let mut planner_context = PlannerContext::new().with_fixed_parameter_list(vec![
            Arc::new(Field::new("$1", DataType::Utf8, true)),
            Arc::new(Field::new("$2", DataType::Null, true)),
        ]);
        let plan = plan_with_planner_context(
            "INSERT INTO person (id, first_name, last_name) VALUES ($1, $2, 'x')",
            &mut planner_context,
        )?;
        assert_eq!(parameter_type(&plan, "$1"), Some(DataType::Utf8));
        assert_eq!(parameter_type(&plan, "$2"), Some(DataType::Null));
        Ok(())
    }

    /// Against a fixed list, a placeholder numbered past its end names no
    /// parameter, and neither does `$0`.
    #[test]
    fn a_placeholder_past_a_fixed_parameter_list_is_no_parameter() {
        for sql in ["SELECT $2", "SELECT $0", "SELECT $2147483647"] {
            let mut planner_context = PlannerContext::new().with_fixed_parameter_list(
                vec![Arc::new(Field::new("$1", DataType::Int32, true))],
            );
            let err = plan_with_planner_context(sql, &mut planner_context).unwrap_err();
            assert_eq!(sqlstate(&err), Some("42P02"), "{sql}: {err}");
        }
    }

    /// The statement an EXPLAIN explains plans against the caller's parameter
    /// list: a declared parameter keeps its type rather than taking the type of
    /// the column it is compared with.
    #[test]
    fn a_fixed_parameter_list_reaches_the_explained_statement() -> Result<()> {
        let mut planner_context =
            PlannerContext::new().with_fixed_parameter_list(vec![Arc::new(Field::new(
                "$1",
                DataType::Int16,
                true,
            ))]);
        let context = MockContextProvider {
            state: MockSessionState::default(),
        };
        let statement = sqlparser::parser::Parser::new(&PostgreSqlDialect {})
            .try_with_sql("EXPLAIN SELECT first_name FROM person WHERE id = $1")
            .expect("the SQL tokenizes")
            .parse_statement()
            .expect("the SQL parses");
        let plan = SqlToRel::new(&context)
            .sql_statement_to_plan_with_context_ref(&statement, &mut planner_context)?;
        assert!(matches!(plan, LogicalPlan::Explain(_)));
        assert_eq!(parameter_type(&plan, "$1"), Some(DataType::Int16));
        Ok(())
    }

    /// Without a declared list, a VALUES placeholder takes its column's type
    /// at its own ordinal, however the ordinals are spread over the row.
    #[test]
    fn an_inferred_values_placeholder_keeps_its_ordinal() -> Result<()> {
        let plan = plan_with_planner_context(
            "INSERT INTO person (id, first_name, last_name) VALUES (1, $2, 'x')",
            &mut PlannerContext::new(),
        )?;
        assert_eq!(parameter_type(&plan, "$2"), Some(DataType::Utf8));
        Ok(())
    }
}

#[test]
fn regclass_cast_accepts_qualified_type_name() {
    let state = MockSessionState::default().with_scalar_function(Arc::new(make_udf(
        "__dbl_regclass_cast",
        vec![DataType::Utf8],
        DataType::UInt32,
    )));
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let dialect = &PostgreSqlDialect {};
    let mut ast =
        DFParser::parse_sql_with_dialect("SELECT 'person'::pg_catalog.regclass", dialect)
            .unwrap();

    let plan = planner.statement_to_plan(ast.pop_front().unwrap()).unwrap();
    let plan = format!("{plan:?}");
    assert!(plan.contains("__dbl_regclass_cast"), "{plan}");
}

fn logical_plan_with_options(sql: &str, options: ParserOptions) -> Result<LogicalPlan> {
    let dialect = &PostgreSqlDialect {};
    logical_plan_with_dialect_and_options(sql, dialect, options)
}

/// A write a view could carry to its base relation names the view columns
/// it writes: an UPDATE its SET columns, an INSERT its column list or,
/// without one, every column of its target; a DELETE and a MERGE none.
#[test]
fn a_view_write_resolution_is_told_the_columns_the_statement_writes() {
    let context = MockContextProvider {
        state: MockSessionState::default(),
    };
    let planner = SqlToRel::new(&context);
    for (sql, event, written) in [
        (
            "UPDATE j1 SET j1_string = 'x' WHERE j1_id = 1",
            DmlViewEvent::Update,
            &["j1_string"][..],
        ),
        (
            "INSERT INTO j1 (j1_string, j1_id) VALUES ('a', 1)",
            DmlViewEvent::Insert,
            &["j1_string", "j1_id"][..],
        ),
        (
            "INSERT INTO j1 VALUES (1, 'a')",
            DmlViewEvent::Insert,
            &["j1_id", "j1_string"][..],
        ),
        ("DELETE FROM j1 WHERE j1_id = 1", DmlViewEvent::Delete, &[][..]),
    ] {
        let statement = DFParser::parse_sql(sql).unwrap().pop_front().unwrap();
        planner
            .statement_to_plan(statement)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let writes = std::mem::take(&mut *context.state.dml_view_writes.lock().unwrap());
        let expected: (DmlViewEvent, Vec<String>) =
            (event, written.iter().map(ToString::to_string).collect());
        assert!(
            !writes.is_empty() && writes.iter().all(|write| *write == expected),
            "{sql}: {writes:?}"
        );
    }
    let statement = DFParser::parse_sql(
        "MERGE INTO j1 USING j2 ON j1.j1_id = j2.j2_id \
         WHEN MATCHED THEN UPDATE SET j1_string = j2.j2_string",
    )
    .unwrap()
    .pop_front()
    .unwrap();
    planner.statement_to_plan(statement).unwrap();
    let writes = std::mem::take(&mut *context.state.dml_view_writes.lock().unwrap());
    assert!(
        !writes.is_empty()
            && writes.iter().all(|(event, written)| {
                matches!(event, DmlViewEvent::Merge(_)) && written.is_empty()
            }),
        "{writes:?}"
    );
}

/// Oracle's inline partition definitions plan as the partitions of the table,
/// each with the bound a `PARTITION OF` declares for the same rows: a range
/// partition from the previous `VALUES LESS THAN` bound (the first from
/// MINVALUE) to its own, MAXVALUE unbounded; a list partition its values or
/// DEFAULT; a hash partition its position among the partitions. The bounds
/// are expressions of the plan.
#[test]
fn oracle_inline_partitions_plan_as_partition_of_bounds() {
    const RANGED: &str = "CREATE TABLE ranged (id INT) PARTITION BY RANGE (id) \
        (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (20), \
        PARTITION p3 VALUES LESS THAN (MAXVALUE))";
    let partitions = |sql: &str| {
        let plan = logical_plan_with_dialect(sql, &OracleDialect {}).unwrap();
        assert_eq!(
            plan.with_new_exprs(
                plan.expressions(),
                plan.inputs().into_iter().cloned().collect()
            )
            .unwrap(),
            plan,
            "{sql}"
        );
        let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(CreateMemoryTable {
            spec,
            ..
        })) = plan
        else {
            panic!("expected CreateMemoryTable plan");
        };
        spec.partitioning.expect("partitioned table").partitions
    };
    let partition = |name: &str, bound| CreateTableInlinePartition {
        name: name.to_string(),
        bound,
        tablespace: None,
        compress: None,
        subpartitioning: None,
    };
    let range = |lower, upper| CreateTablePartitionBound::Range {
        lower: vec![lower],
        upper: vec![upper],
    };
    let value = |n: i32| CreateTablePartitionBoundValue::Expr(lit(n));
    assert_eq!(
        partitions(RANGED),
        vec![
            partition(
                "p1",
                range(CreateTablePartitionBoundValue::MinValue, value(10))
            ),
            partition("p2", range(value(10), value(20))),
            partition(
                "p3",
                range(value(20), CreateTablePartitionBoundValue::MaxValue)
            ),
        ]
    );
    let ranged = logical_plan_with_dialect(RANGED, &OracleDialect {}).unwrap();
    assert!(ranged.expressions().contains(&lit(20)));
    assert_eq!(
        partitions(
            "CREATE TABLE listed (region VARCHAR(10)) PARTITION BY LIST (region) \
             (PARTITION east VALUES ('NY', 'NJ'), PARTITION rest VALUES (DEFAULT))"
        ),
        vec![
            partition(
                "east",
                CreateTablePartitionBound::List {
                    values: vec![vec![lit("NY")], vec![lit("NJ")]],
                }
            ),
            partition("rest", CreateTablePartitionBound::Default),
        ]
    );
    let hash = |remainder| CreateTablePartitionBound::Hash {
        modulus: 3,
        remainder,
    };
    assert_eq!(
        partitions(
            "CREATE TABLE hashed (id INT) PARTITION BY HASH (id) \
             (PARTITION h1, PARTITION h2, PARTITION h3)"
        ),
        vec![
            partition("h1", hash(0)),
            partition("h2", hash(1)),
            partition("h3", hash(2)),
        ]
    );
    let counted =
        partitions("CREATE TABLE hashed (id INT) PARTITION BY HASH (id) PARTITIONS 3");
    assert_eq!(
        counted.into_iter().map(|p| p.bound).collect::<Vec<_>>(),
        vec![hash(0), hash(1), hash(2)]
    );
    let composite = partitions(
        "CREATE TABLE composite_t (id INT, region INT) PARTITION BY RANGE (id) \
         SUBPARTITION BY LIST (region) SUBPARTITION TEMPLATE \
         (SUBPARTITION east VALUES (1, 2), SUBPARTITION rest VALUES (DEFAULT)) \
         (PARTITION p1 VALUES LESS THAN (10), PARTITION p2 VALUES LESS THAN (MAXVALUE))",
    );
    let children = &composite[1].subpartitioning.as_ref().unwrap().partitions;
    assert_eq!(
        children.as_slice(),
        &[
            partition(
                "p2_east",
                CreateTablePartitionBound::List {
                    values: vec![vec![lit(1_i32)], vec![lit(2_i32)]],
                },
            ),
            partition("p2_rest", CreateTablePartitionBound::Default),
        ]
    );
}

fn logical_plan_with_dialect(sql: &str, dialect: &dyn Dialect) -> Result<LogicalPlan> {
    let state = MockSessionState::default().with_aggregate_function(sum_udaf());
    let context = MockContextProvider { state };
    let planner = SqlToRel::new(&context);
    let result = DFParser::parse_sql_with_dialect(sql, dialect);
    let mut ast = result?;
    planner.statement_to_plan(ast.pop_front().unwrap())
}

fn logical_plan_with_dialect_and_options(
    sql: &str,
    dialect: &dyn Dialect,
    options: ParserOptions,
) -> Result<LogicalPlan> {
    let state = MockSessionState::default()
        // Removed: unicode::character_length() and string::concat() from datafusion_functions
        .with_scalar_function(Arc::new(make_udf(
            "nullif",
            vec![DataType::Int32, DataType::Int32],
            DataType::Int32,
        )))
        .with_scalar_function(Arc::new(make_udf(
            "round",
            vec![DataType::Float64, DataType::Int64],
            DataType::Float32,
        )))
        .with_scalar_function(Arc::new(make_udf(
            "arrow_cast",
            vec![DataType::Int64, DataType::Utf8],
            DataType::Float64,
        )))
        .with_scalar_function(Arc::new(make_udf(
            "date_trunc",
            vec![DataType::Utf8, DataType::Timestamp(Nanosecond, None)],
            DataType::Int32,
        )))
        .with_scalar_function(Arc::new(make_udf(
            "sqrt",
            vec![DataType::Int64],
            DataType::Int64,
        )))
        .with_aggregate_function(sum_udaf())
        .with_aggregate_function(approx_median_udaf())
        .with_aggregate_function(count_udaf())
        .with_aggregate_function(avg_udaf())
        .with_aggregate_function(min_udaf())
        .with_aggregate_function(max_udaf())
        .with_aggregate_function(grouping_udaf());
    // Removed: rank_udwf() and row_number_udwf() from datafusion_functions_window
    // Removed: CoreFunctionPlanner from datafusion_functions

    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, options);
    let result = DFParser::parse_sql_with_dialect(sql, dialect);
    let mut ast = result?;
    planner.statement_to_plan(ast.pop_front().unwrap())
}

fn make_udf(name: &'static str, args: Vec<DataType>, return_type: DataType) -> ScalarUDF {
    ScalarUDF::new_from_impl(DummyUDF::new(name, args, return_type))
}

/// Mocked UDF
#[derive(Debug, PartialEq, Eq, Hash)]
struct DummyUDF {
    name: &'static str,
    signature: Signature,
    return_type: DataType,
}

impl DummyUDF {
    fn new(name: &'static str, args: Vec<DataType>, return_type: DataType) -> Self {
        Self {
            name,
            signature: Signature::exact(args, Volatility::Immutable),
            return_type,
        }
    }
}

impl ScalarUDFImpl for DummyUDF {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.return_type.clone())
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        panic!("dummy - not implemented")
    }
}

fn parse_decimals_parser_options() -> ParserOptions {
    ParserOptions {
        parse_float_as_decimal: true,
        enable_ident_normalization: false,
        support_varchar_with_length: false,
        map_string_types_to_utf8view: true,
        enable_options_value_normalization: false,
        collect_spans: false,
        default_null_ordering: NullOrdering::NullsMax,
    }
}

fn ident_normalization_parser_options_no_ident_normalization() -> ParserOptions {
    ParserOptions {
        parse_float_as_decimal: true,
        enable_ident_normalization: false,
        support_varchar_with_length: false,
        map_string_types_to_utf8view: true,
        enable_options_value_normalization: false,
        collect_spans: false,
        default_null_ordering: NullOrdering::NullsMax,
    }
}

fn ident_normalization_parser_options_ident_normalization() -> ParserOptions {
    ParserOptions {
        parse_float_as_decimal: true,
        enable_ident_normalization: true,
        support_varchar_with_length: false,
        map_string_types_to_utf8view: true,
        enable_options_value_normalization: false,
        collect_spans: false,
        default_null_ordering: NullOrdering::NullsMax,
    }
}

#[test]
fn select_partially_qualified_column() {
    let sql = "SELECT person.first_name FROM public.person";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: public.person.first_name
  TableScan: public.person
"#
    );
}

#[test]
fn cross_join_not_to_inner_join() {
    let sql =
        "select person.id from person, orders, lineitem where person.id = person.age;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id
  Filter: person.id = person.age
    Cross Join: 
      Cross Join: 
        TableScan: person
        TableScan: orders
      TableScan: lineitem
"#
    );
}

#[test]
fn join_with_aliases() {
    let sql = "select peeps.id, folks.first_name from person as peeps join person as folks on peeps.id = folks.id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: peeps.id, folks.first_name
  Inner Join:  Filter: peeps.id = folks.id
    SubqueryAlias: peeps
      TableScan: person
    SubqueryAlias: folks
      TableScan: person
"#
    );
}

#[test]
fn negative_interval_plus_interval_in_projection() {
    let sql = "select -interval '2 days' + interval '5 days';";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: -2, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 5, nanoseconds: 0 }")
      EmptyRelation: rows=1
    "#
    );
}

#[test]
fn complex_interval_expression_in_projection() {
    let sql = "select -interval '2 days' + interval '5 days'+ (-interval '3 days' + interval '5 days');";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: -2, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 5, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: -3, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 5, nanoseconds: 0 }")
      EmptyRelation: rows=1
    "#
    );
}

#[test]
fn negative_sum_intervals_in_projection() {
    let sql = "select -((interval '2 days' + interval '5 days') + -(interval '4 days' + interval '7 days'));";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Projection: (- IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 2, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 5, nanoseconds: 0 }") + (- IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 4, nanoseconds: 0 }") + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 7, nanoseconds: 0 }")))
      EmptyRelation: rows=1
    "#
    );
}

#[test]
fn date_plus_interval_in_projection() {
    let sql = "select t_date32 + interval '5 days' FROM test";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: test.t_date32 + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 5, nanoseconds: 0 }")
  TableScan: test
"#
    );
}

#[test]
fn date_plus_interval_in_filter() {
    let sql = "select t_date64 FROM test \
                    WHERE t_date64 \
                    BETWEEN cast('1999-12-31' as date) \
                        AND cast('1999-12-31' as date) + interval '30 days'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: test.t_date64
  Filter: test.t_date64 >= CAST(Utf8("1999-12-31") AS Date32) AND test.t_date64 <= CAST(Utf8("1999-12-31") AS Date32) + IntervalMonthDayNano("IntervalMonthDayNano { months: 0, days: 30, nanoseconds: 0 }")
    TableScan: test
"#
    );
}

#[test]
fn exists_subquery() {
    let sql = "SELECT id FROM person p WHERE EXISTS \
            (SELECT first_name FROM person \
            WHERE last_name = p.last_name \
            AND state = p.state)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: p.id
  Filter: EXISTS (<subquery>)
    Subquery:
      Projection: person.first_name
        Filter: person.last_name = outer_ref(p.last_name) AND person.state = outer_ref(p.state)
          TableScan: person
    SubqueryAlias: p
      TableScan: person
"#
    );
}

#[test]
fn outer_relation_alias_ranks_above_a_column_of_the_same_name() {
    // `person` has a `first_name` column, and the outer query ranges over
    // `person` as `first_name`: `first_name.id` is the outer relation's column,
    // not a field `id` of the subquery's own `first_name` column.
    let sql = "SELECT id FROM person first_name WHERE EXISTS \
            (SELECT 1 FROM person WHERE person.id = first_name.id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: first_name.id
  Filter: EXISTS (<subquery>)
    Subquery:
      Projection: Int32(1)
        Filter: person.id = outer_ref(first_name.id)
          TableScan: person
    SubqueryAlias: first_name
      TableScan: person
"#
    );
}

#[test]
fn exists_subquery_schema_outer_schema_overlap() {
    // both the outer query and the schema select from unaliased "person"
    let sql = "SELECT person.id FROM person, person p \
            WHERE person.id = p.id AND EXISTS \
            (SELECT person.first_name FROM person, person p2 \
            WHERE person.id = p2.id \
            AND person.last_name = p.last_name \
            AND person.state = p.state)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id
  Filter: person.id = p.id AND EXISTS (<subquery>)
    Subquery:
      Projection: person.first_name
        Filter: person.id = p2.id AND person.last_name = outer_ref(p.last_name) AND person.state = outer_ref(p.state)
          Cross Join: 
            TableScan: person
            SubqueryAlias: p2
              TableScan: person
    Cross Join: 
      TableScan: person
      SubqueryAlias: p
        TableScan: person
"#
    );
}

#[test]
fn in_subquery_uncorrelated() {
    let sql = "SELECT id FROM person p WHERE id IN \
            (SELECT id FROM person)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: p.id
  Filter: p.id IN (<subquery>)
    Subquery:
      Projection: person.id
        TableScan: person
    SubqueryAlias: p
      TableScan: person
"#
    );
}

#[test]
fn not_in_subquery_correlated() {
    let sql = "SELECT id FROM person p WHERE id NOT IN \
            (SELECT id FROM person WHERE last_name = p.last_name AND state = 'CO')";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: p.id
  Filter: p.id NOT IN (<subquery>)
    Subquery:
      Projection: person.id
        Filter: person.last_name = outer_ref(p.last_name) AND person.state = Utf8("CO")
          TableScan: person
    SubqueryAlias: p
      TableScan: person
"#
    );
}

#[test]
fn scalar_subquery() {
    let sql = "SELECT p.id, (SELECT MAX(id) FROM person WHERE last_name = p.last_name) FROM person p";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: p.id, (<subquery>)
      Subquery:
        Projection: max(person.id) AS max
          Aggregate: groupBy=[[]], aggr=[[max(person.id)]]
            Filter: person.last_name = outer_ref(p.last_name)
              TableScan: person
      SubqueryAlias: p
        TableScan: person
    "
    );
}

#[test]
fn scalar_subquery_reference_outer_field() {
    let sql = "SELECT j1_string, j2_string \
        FROM j1, j2 \
        WHERE j1_id = j2_id - 1 \
        AND j2_id < (SELECT count(*) \
            FROM j1, j3 \
            WHERE j2_id = j1_id \
            AND j1_id = j3_id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: j1.j1_string, j2.j2_string
      Filter: j1.j1_id = j2.j2_id - Int32(1) AND j2.j2_id < (<subquery>)
        Subquery:
          Projection: count(*) AS count
            Aggregate: groupBy=[[]], aggr=[[count(*)]]
              Filter: outer_ref(j2.j2_id) = j1.j1_id AND j1.j1_id = j3.j3_id
                Cross Join: 
                  TableScan: j1
                  TableScan: j3
        Cross Join: 
          TableScan: j1
          TableScan: j2
    "
    );
}

#[test]
fn aggregate_with_rollup() {
    let sql =
        "SELECT id, state, age, count(*) FROM person GROUP BY id, ROLLUP (state, age)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.id, person.state, person.age, count(*) AS count
      Aggregate: groupBy=[[GROUPING SETS ((person.id), (person.id, person.state), (person.id, person.state, person.age))]], aggr=[[count(*)]]
        TableScan: person
    "
    );
}

#[test]
fn aggregate_with_rollup_with_grouping() {
    let sql = "SELECT id, state, age, grouping(state), grouping(age), grouping(state) + grouping(age), count(*) \
        FROM person GROUP BY id, ROLLUP (state, age)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.id, person.state, person.age, grouping(person.state) AS grouping, grouping(person.age) AS grouping AS grouping:1, grouping(person.state) + grouping(person.age), count(*) AS count
      Aggregate: groupBy=[[GROUPING SETS ((person.id), (person.id, person.state), (person.id, person.state, person.age))]], aggr=[[grouping(person.state), grouping(person.age), count(*)]]
        TableScan: person
    "
    );
}

// Removed: rank_partition_grouping (requires rank() from pruned datafusion_functions_window)

#[test]
fn aggregate_with_cube() {
    let sql =
        "SELECT id, state, age, count(*) FROM person GROUP BY id, CUBE (state, age)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.id, person.state, person.age, count(*) AS count
      Aggregate: groupBy=[[GROUPING SETS ((person.id), (person.id, person.state), (person.id, person.age), (person.id, person.state, person.age))]], aggr=[[count(*)]]
        TableScan: person
    "
    );
}

#[test]
fn round_decimal() {
    let sql = "SELECT round(price/3, 2) FROM test_decimal";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: round(test_decimal.price / Int32(3), Int32(2)) AS round
      TableScan: test_decimal
    "
    );
}

#[test]
fn aggregate_with_grouping_sets() {
    let sql = "SELECT id, state, age, count(*) FROM person GROUP BY id, GROUPING SETS ((state), (state, age), (id, state))";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: person.id, person.state, person.age, count(*) AS count
      Aggregate: groupBy=[[GROUPING SETS ((person.id, person.state), (person.id, person.state, person.age), (person.id, person.id, person.state))]], aggr=[[count(*)]]
        TableScan: person
    "
    );
}

#[test]
fn join_on_disjunction_condition() {
    let sql = "SELECT id, order_id \
            FROM person \
            JOIN orders ON id = customer_id OR person.age > 30";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id OR person.age > Int32(30)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn join_on_complex_condition() {
    let sql = "SELECT id, order_id \
            FROM person \
            JOIN orders ON id = customer_id AND (person.age > 30 OR person.last_name = 'X')";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id AND (person.age > Int32(30) OR person.last_name = Utf8("X"))
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
#[ignore = "HiveDialect not available in sqlparser fork"]
fn hive_aggregate_with_filter() -> Result<()> {
    let dialect = &PostgreSqlDialect {};
    let sql = "SELECT sum(age) FILTER (WHERE age > 4) FROM person";
    let plan = logical_plan_with_dialect(sql, dialect)?;

    assert_snapshot!(
        plan,
        @r##"
        Projection: sum(person.age) FILTER (WHERE person.age > Int32(4))
          Aggregate: groupBy=[[]], aggr=[[sum(person.age) FILTER (WHERE person.age > Int32(4))]]
            TableScan: person
        "##
    );

    Ok(())
}

#[test]
fn order_by_unaliased_name() {
    // https://github.com/apache/datafusion/issues/3160
    // This query was failing with:
    // SchemaError(FieldNotFound { qualifier: Some("p"), name: "state", valid_fields: ["z", "q"] })
    let sql =
        "select p.state z, sum(age) q from person p group by p.state order by p.state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: z ASC NULLS LAST
  Projection: p.state AS z, sum(p.age) AS q
    Aggregate: groupBy=[[p.state]], aggr=[[sum(p.age)]]
      SubqueryAlias: p
        TableScan: person
"#
    );
}

#[test]
fn cast_column_labels_bind_order_by_to_the_projected_value() {
    for sql in [
        "SELECT age::text FROM person ORDER BY age",
        "SELECT CAST((age) AS text) FROM person ORDER BY age",
        "SELECT CAST(CAST(age AS bigint) AS text) FROM person ORDER BY age",
        "SELECT person.age::text FROM person GROUP BY age ORDER BY age",
    ] {
        let plan = logical_plan(sql).unwrap();
        let display = plan.display_indent().to_string();
        assert!(display.starts_with("Sort: age ASC"), "{sql}\n{display}");
        assert!(display.contains(" AS age"), "{sql}\n{display}");
        assert_eq!(plan.schema().field(0).name(), "age");
        assert_eq!(plan.schema().field(0).data_type(), &DataType::Utf8View);
        if sql.contains("GROUP BY") {
            assert!(display.contains("groupBy=[[person.age]]"), "{display}");
        }
    }
    let plan = logical_plan("SELECT age::text FROM person ORDER BY person.age").unwrap();
    assert!(plan.display_indent().to_string().contains("person.age ASC"));
    let plan =
        logical_plan("SELECT age::text AS label FROM person ORDER BY age").unwrap();
    assert!(plan.display_indent().to_string().contains("person.age ASC"));
}

#[test]
fn order_by_ambiguous_name() {
    let sql = "select * from person a join person b using (id) order by age";
    let err = logical_plan(sql).unwrap_err().strip_backtrace();

    assert_snapshot!(
        err,
        @r#"External error: ORDER BY "age" is ambiguous"#
    );
}

#[test]
fn group_by_ambiguous_name() {
    let sql = "select max(id) from person a join person b using (id) group by age";
    let err = logical_plan(sql).unwrap_err().strip_backtrace();

    assert_snapshot!(
        err,
        @r###"
        Schema error: Ambiguous reference to unqualified field age
        "###
    );
}

#[test]
fn test_zero_offset_with_limit() {
    let sql = "select id from person where person.id > 100 LIMIT 5 OFFSET 0;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(0), fetch=Int32(5)
  Projection: person.id
    Filter: person.id > Int32(100)
      TableScan: person
"#
    );
    // Flip the order of LIMIT and OFFSET in the query. Plan should remain the same.
    let sql = "SELECT id FROM person WHERE person.id > 100 OFFSET 0 LIMIT 5;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(0), fetch=Int32(5)
  Projection: person.id
    Filter: person.id > Int32(100)
      TableScan: person
"#
    );
}

#[test]
fn test_offset_no_limit() {
    let sql = "SELECT id FROM person WHERE person.id > 100 OFFSET 5;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(5), fetch=None
  Projection: person.id
    Filter: person.id > Int32(100)
      TableScan: person
"#
    );
}

#[test]
fn test_offset_after_limit() {
    let sql = "select id from person where person.id > 100 LIMIT 5 OFFSET 3;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(3), fetch=Int32(5)
  Projection: person.id
    Filter: person.id > Int32(100)
      TableScan: person
"#
    );
}

#[test]
fn test_fetch_clause() {
    // FETCH FIRST/NEXT is SQL standard syntax equivalent to LIMIT
    let sql = "SELECT 1 FETCH NEXT 1 ROW ONLY";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=0, fetch=Int32(1)
  Projection: Int32(1)
    EmptyRelation: rows=1
"#
    );
}

#[test]
fn test_fetch_first_rows() {
    // Test FETCH FIRST n ROWS ONLY syntax
    let sql = "SELECT id FROM person FETCH FIRST 5 ROWS ONLY";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=0, fetch=Int32(5)
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn test_offset_with_fetch() {
    // Test OFFSET combined with FETCH (SQL standard syntax)
    let sql = "SELECT id FROM person OFFSET 10 ROWS FETCH NEXT 5 ROWS ONLY";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(10), fetch=Int32(5)
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
fn test_fetch_percent_is_not_postgresql() {
    // A percentage row limit is Oracle's; PostgreSQL refuses it at parse.
    let sql = "SELECT id FROM person FETCH FIRST 10 PERCENT ROWS ONLY";
    assert!(logical_plan(sql).is_err());
}

#[test]
fn test_fetch_with_ties_requires_order_by() {
    // PostgreSQL: WITH TIES without ORDER BY is 42601.
    let sql = "SELECT id FROM person FETCH FIRST 5 ROWS WITH TIES";
    let err = logical_plan(sql).unwrap_err();
    assert_contains!(
        err.to_string(),
        "WITH TIES cannot be specified without ORDER BY clause"
    );
}

#[test]
fn test_fetch_with_ties_orders_by_a_column_the_select_list_omits() {
    // The sort key is projected away above the sort; the limit still compares
    // the rows it returns by it.
    let sql = "SELECT id FROM person ORDER BY age FETCH FIRST 5 ROWS WITH TIES";
    let plan = logical_plan(sql).unwrap();
    let LogicalPlan::Limit(limit) = &plan else {
        panic!("expected a limit, got {plan}");
    };
    assert!(limit.with_ties);
    assert!(matches!(limit.input.as_ref(), LogicalPlan::Projection(_)));
}

#[test]
fn test_limit_and_fetch_conflict() {
    // Cannot use both LIMIT and FETCH
    let sql = "SELECT id FROM person LIMIT 5 FETCH FIRST 3 ROWS ONLY";
    let err = logical_plan(sql).unwrap_err();
    assert_contains!(err.to_string(), "Cannot use both LIMIT and FETCH");
}

#[test]
fn test_offset_before_limit() {
    let sql = "select id from person where person.id > 100 OFFSET 3 LIMIT 5;";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Limit: skip=Int32(3), fetch=Int32(5)
  Projection: person.id
    Filter: person.id > Int32(100)
      TableScan: person
"#
    );
}

#[test]
fn test_limit_all_plans_as_limit_null() {
    let limit_all = logical_plan("SELECT id FROM person LIMIT ALL").unwrap();
    let limit_null = logical_plan("SELECT id FROM person LIMIT NULL").unwrap();
    assert_eq!(limit_all, limit_null);
    assert_snapshot!(
        limit_all,
        @r#"
Limit: skip=0, fetch=NULL
  Projection: person.id
    TableScan: person
"#
    );

    let limit_all = logical_plan("SELECT id FROM person LIMIT ALL OFFSET 3").unwrap();
    let limit_null = logical_plan("SELECT id FROM person LIMIT NULL OFFSET 3").unwrap();
    assert_eq!(limit_all, limit_null);
    assert_snapshot!(
        limit_all,
        @r#"
Limit: skip=Int32(3), fetch=NULL
  Projection: person.id
    TableScan: person
"#
    );
}

#[test]
#[ignore = "DISTRIBUTE BY is Hive syntax, removed from sqlparser fork"]
fn test_distribute_by() {
    let sql = "select id from person distribute by state";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Repartition: DistributeBy(person.state)
  Projection: person.id
    TableScan: person
"#
    );
}

// =========================================================================
// ANY/ALL/SOME SQL Parsing Tests
// =========================================================================

#[test]
fn test_any_subquery() {
    // Test ANY with subquery
    let sql = "SELECT id FROM person WHERE id > ANY(SELECT id FROM person WHERE id < 5)";
    let plan = logical_plan(sql).unwrap();
    let plan_str = format!("{plan}");
    assert!(plan_str.contains("ANY"), "Expected ANY in plan: {plan_str}");
}

#[test]
fn test_all_subquery() {
    // Test ALL with subquery
    let sql = "SELECT id FROM person WHERE id > ALL(SELECT id FROM person WHERE id < 5)";
    let plan = logical_plan(sql).unwrap();
    let plan_str = format!("{plan}");
    assert!(plan_str.contains("ALL"), "Expected ALL in plan: {plan_str}");
}

#[test]
fn test_some_subquery() {
    // SOME is a synonym for ANY
    let sql = "SELECT id FROM person WHERE id = SOME(SELECT id FROM person WHERE id < 5)";
    let plan = logical_plan(sql).unwrap();
    let plan_str = format!("{plan}");
    // SOME gets converted to ANY internally
    assert!(
        plan_str.contains("ANY"),
        "Expected ANY (from SOME) in plan: {plan_str}"
    );
}

#[test]
fn test_any_with_different_operators() {
    // Test with different comparison operators
    let operators = ["=", "<>", "<", "<=", ">", ">="];
    for op in operators {
        let sql = format!(
            "SELECT id FROM person WHERE id {op} ANY(SELECT id FROM person WHERE id < 5)"
        );
        let result = logical_plan(&sql);
        assert!(
            result.is_ok(),
            "Failed to parse ANY with operator {}: {:?}",
            op,
            result.err()
        );
    }
}

#[test]
fn test_all_with_different_operators() {
    // Test ALL with different comparison operators
    let operators = ["=", "<>", "<", "<=", ">", ">="];
    for op in operators {
        let sql = format!(
            "SELECT id FROM person WHERE id {op} ALL(SELECT id FROM person WHERE id < 5)"
        );
        let result = logical_plan(&sql);
        assert!(
            result.is_ok(),
            "Failed to parse ALL with operator {}: {:?}",
            op,
            result.err()
        );
    }
}

#[test]
fn test_double_quoted_literal_string() {
    // Assert double quoted literal string is parsed correctly like single quoted one in specific
    // dialect.
    let dialect = &MySqlDialect {};
    let single_quoted_res = format!(
        "{:?}",
        logical_plan_with_dialect("SELECT '1'", dialect).unwrap()
    );
    let double_quoted_res = format!(
        "{:?}",
        logical_plan_with_dialect("SELECT \"1\"", dialect).unwrap()
    );
    assert_eq!(single_quoted_res, double_quoted_res);

    // It should return error in other dialect.
    assert!(logical_plan("SELECT \"1\"").is_err());
}

#[test]
fn test_constant_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON person.id = 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_right_left_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON orders.customer_id * 2 = person.id + 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: orders.customer_id * Int32(2) = person.id + Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_single_column_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON person.id + 10 = orders.customer_id * 2";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id + Int32(10) = orders.customer_id * Int32(2)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_multiple_column_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON person.id + person.age + 10 = orders.customer_id * 2 - orders.price";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id + person.age + Int32(10) = orders.customer_id * Int32(2) - orders.price
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_left_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON person.id + person.age + 10 = orders.customer_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id + person.age + Int32(10) = orders.customer_id
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_right_expr_eq_join() {
    let sql = "SELECT id, order_id \
            FROM person \
            INNER JOIN orders \
            ON person.id = orders.customer_id * 2 - orders.price";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Inner Join:  Filter: person.id = orders.customer_id * Int32(2) - orders.price
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_noneq_with_filter_join() {
    // inner join
    let sql = "SELECT person.id, person.first_name \
        FROM person INNER JOIN orders \
        ON person.age > 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.first_name
  Inner Join:  Filter: person.age > Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
    // left join
    let sql = "SELECT person.id, person.first_name \
        FROM person LEFT JOIN orders \
        ON person.age > 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.first_name
  Left Join:  Filter: person.age > Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
    // right join
    let sql = "SELECT person.id, person.first_name \
        FROM person RIGHT JOIN orders \
        ON person.age > 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.first_name
  Right Join:  Filter: person.age > Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
    // full join
    let sql = "SELECT person.id, person.first_name \
        FROM person FULL JOIN orders \
        ON person.age > 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.first_name
  Full Join:  Filter: person.age > Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_one_side_constant_full_join() {
    // TODO: this sql should be parsed as join after
    // https://github.com/apache/datafusion/issues/2877 is resolved.
    let sql = "SELECT id, order_id \
            FROM person \
            FULL OUTER JOIN orders \
            ON person.id = 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, orders.order_id
  Full Join:  Filter: person.id = Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_select_join_key_inner_join() {
    let sql = "SELECT  orders.customer_id * 2,  person.id + 10
            FROM person
            INNER JOIN orders
            ON orders.customer_id * 2 = person.id + 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.customer_id * Int32(2), person.id + Int32(10)
  Inner Join:  Filter: orders.customer_id * Int32(2) = person.id + Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_select_order_by() {
    let sql = "SELECT '1' from person order by id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: Utf8("1")
  Sort: person.id ASC NULLS LAST
    Projection: Utf8("1"), person.id
      TableScan: person
"#
    );
}

#[test]
fn test_select_distinct_order_by() {
    let sql = "SELECT distinct '1' from person order by id";

    // It should return error.
    let result = logical_plan(sql);
    assert!(result.is_err());
    let err = result.err().unwrap().strip_backtrace();

    assert_snapshot!(
        err,
        @r###"
        External error: for SELECT DISTINCT, ORDER BY expressions must appear in select list
        "###
    );
}

// Removed: test_select_qualify_basic, test_select_qualify_aggregate_reference,
// test_select_qualify_aggregate_reference_within_window_function,
// test_select_qualify_aggregate_invalid_column_reference,
// test_select_qualify_complex_condition
// (require row_number()/rank() from pruned datafusion_functions_window)

#[test]
#[ignore = "QUALIFY is Snowflake syntax, removed from sqlparser fork"]
fn test_select_qualify_without_window_function() {
    let sql = "SELECT person.id FROM person QUALIFY person.id > 1";
    let err = logical_plan(sql).unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        "External error: QUALIFY clause requires window functions in the SELECT list or QUALIFY clause"
    );
}

/// `TOP` is no row limit in PostgreSQL but a name, here of a function whose
/// result is multiplied.
#[test]
fn top_is_a_name() {
    let err = logical_plan("SELECT TOP (5) * FROM person").unwrap_err();
    assert_eq!(
        err.strip_backtrace(),
        "SQL error: ParserError(\"Expected: an expression, found: FROM at Line: 1, Column: 18\")"
    );
    assert_eq!(
        planning_sqlstate("SELECT TOP (5) * id FROM person").0,
        "42883"
    );
}

#[test]
fn select_order_by_with_cast() {
    let sql = "SELECT first_name AS first_name FROM (SELECT first_name AS first_name FROM person) ORDER BY CAST(first_name as INT)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Sort: CAST(person.first_name AS Int32) ASC NULLS LAST
  Projection: person.first_name
    Projection: person.first_name
      TableScan: person
"#
    );
}

#[test]
fn test_avoid_add_alias() {
    // avoiding adding an alias if the column name is the same.
    // plan1 = plan2
    let sql = "select person.id as id from person order by person.id";
    let plan1 = logical_plan(sql).unwrap();
    let sql = "select id from person order by id";
    let plan2 = logical_plan(sql).unwrap();
    assert_eq!(format!("{plan1:?}"), format!("{plan2:?}"));
}

#[test]
fn test_duplicated_left_join_key_inner_join() {
    //  person.id * 2 happen twice in left side.
    let sql = "SELECT person.id, person.age
            FROM person
            INNER JOIN orders
            ON person.id * 2 = orders.customer_id + 10 and person.id * 2 = orders.order_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.age
  Inner Join:  Filter: person.id * Int32(2) = orders.customer_id + Int32(10) AND person.id * Int32(2) = orders.order_id
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_duplicated_right_join_key_inner_join() {
    //  orders.customer_id + 10 happen twice in right side.
    let sql = "SELECT person.id, person.age
            FROM person
            INNER JOIN orders
            ON person.id * 2 = orders.customer_id + 10 and person.id =  orders.customer_id + 10";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.age
  Inner Join:  Filter: person.id * Int32(2) = orders.customer_id + Int32(10) AND person.id = orders.customer_id + Int32(10)
    TableScan: person
    TableScan: orders
"#
    );
}

#[test]
fn test_ambiguous_column_references_in_on_join() {
    let sql = "select p1.id, p1.age, p2.id
            from person as p1
            INNER JOIN person as p2
            ON id = 1";

    // It should return error.
    let result = logical_plan(sql);
    assert!(result.is_err());
    let err = result.err().unwrap().strip_backtrace();

    assert_snapshot!(
        err,
        @r###"
        Schema error: Ambiguous reference to unqualified field id
        "###
    );
}

#[test]
fn test_ambiguous_column_references_with_in_using_join() {
    let sql = "select p1.id, p1.age, p2.id
            from person as p1
            INNER JOIN person as p2
            using(id)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: p1.id, p1.age, p2.id
  Projection: p1.id AS id, p1.id, p1.first_name, p1.last_name, p1.age, p1.state, p1.salary, p1.birth_date, p1.😀, p2.id, p2.first_name, p2.last_name, p2.age, p2.state, p2.salary, p2.birth_date, p2.😀
    Inner Join: Using p1.id = p2.id
      SubqueryAlias: p1
        TableScan: person
      SubqueryAlias: p2
        TableScan: person
"#
    );
}

#[test]
fn test_inner_join_with_cast_key() {
    let sql = "SELECT person.id, person.age
            FROM person
            INNER JOIN orders
            ON cast(person.id as Int) = cast(orders.customer_id as Int)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.age
  Inner Join:  Filter: CAST(person.id AS Int32) = CAST(orders.customer_id AS Int32)
    TableScan: person
    TableScan: orders
"#
    );
}

/// The last query of the chain has two to the power of 40 paths to the first.
/// Planning takes one to each query, wherever the chain is read.
#[test]
fn a_chain_of_with_queries_is_planned_wherever_it_is_read() {
    let chain: Vec<String> = (1..=40)
        .map(|n| format!("d{n} AS (SELECT x.id FROM d{0} x, d{0} y)", n - 1))
        .collect();
    let chain = format!("WITH d0 AS (SELECT id FROM person), {}", chain.join(", "));
    for query in [
        "SELECT id FROM d40",
        "SELECT id FROM person WHERE id IN (SELECT id FROM d40)",
        "SELECT id FROM person WHERE EXISTS (SELECT 1 FROM d40 WHERE d40.id = person.id)",
        "SELECT (SELECT count(*) FROM d40)",
        "SELECT p.id FROM person p, LATERAL (SELECT d40.id FROM d40) l",
    ] {
        let sql = format!("{chain} {query}");
        let (done, planned) = mpsc::channel();
        thread::spawn(move || done.send(logical_plan(&sql).map(drop)));
        planned
            .recv_timeout(Duration::from_secs(60))
            .unwrap_or_else(|_| panic!("{query}: planning does not end"))
            .unwrap_or_else(|error| panic!("{query}: {error}"));
    }
}

/// Two to the power of 63 sets are more than memory holds.
#[test]
fn a_cube_among_grouping_sets_is_counted_before_it_is_written_out() {
    let elements = vec!["id"; 63].join(", ");
    let sql = format!(
        "SELECT count(*) FROM person GROUP BY GROUPING SETS ((state), CUBE ({elements}))"
    );
    let error = logical_plan(&sql).unwrap_err().to_string();
    assert!(error.contains("exceeds the maximum limit"), "{error}");
}

#[test]
fn test_multi_grouping_sets() {
    let sql = "SELECT person.id, person.age
            FROM person
            GROUP BY
                person.id,
                GROUPING SETS ((person.age,person.salary),(person.age))";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.age
  Aggregate: groupBy=[[GROUPING SETS ((person.id, person.age, person.salary), (person.id, person.age))]], aggr=[[]]
    TableScan: person
"#
    );
    let sql = "SELECT person.id, person.age
            FROM person
            GROUP BY
                person.id,
                GROUPING SETS ((person.age, person.salary),(person.age)),
                ROLLUP(person.state, person.birth_date)";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: person.id, person.age
  Aggregate: groupBy=[[GROUPING SETS ((person.id, person.age, person.salary), (person.id, person.age, person.salary, person.state), (person.id, person.age, person.salary, person.state, person.birth_date), (person.id, person.age), (person.id, person.age, person.state), (person.id, person.age, person.state, person.birth_date))]], aggr=[[]]
    TableScan: person
"#
    );
}

#[test]
fn test_field_not_found_window_function() {
    let order_by_sql = "SELECT count() OVER (order by a);";
    let order_by_err = logical_plan(order_by_sql)
        .expect_err("query should have failed")
        .strip_backtrace();

    assert_snapshot!(
        order_by_err,
        @r###"
        Schema error: No field named a.
        "###
    );

    let partition_by_sql = "SELECT count() OVER (PARTITION BY a);";
    let partition_by_err = logical_plan(partition_by_sql)
        .expect_err("query should have failed")
        .strip_backtrace();

    assert_snapshot!(
        partition_by_err,
        @r###"
        Schema error: No field named a.
        "###
    );

    let sql = "SELECT order_id, MAX(qty) OVER (PARTITION BY orders.order_id) from orders";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
Projection: orders.order_id, max(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
  WindowAggr: windowExpr=[[max(orders.qty) PARTITION BY [orders.order_id] ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING]]
    TableScan: orders
"#
    );
}

// Removed: test_parse_escaped_string_literal_value
// (requires character_length from pruned datafusion_functions)

#[test]
fn plan_create_index() {
    let sql =
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_name ON test USING btree (name, age DESC)";
    let plan = logical_plan_with_options(sql, ParserOptions::default()).unwrap();
    match plan {
        LogicalPlan::Ddl(DdlStatement::CreateIndex(CreateIndex {
            name,
            table,
            using,
            columns,
            unique,
            if_not_exists,
            ..
        })) => {
            assert_eq!(name, Some("idx_name".to_string()));
            assert_eq!(format!("{table}"), "test");
            assert_eq!(using, Some("btree".to_string()));
            assert_eq!(
                columns,
                vec![col("name").sort(true, false), col("age").sort(false, true),]
            );
            assert!(unique);
            assert!(if_not_exists);
        }
        _ => panic!("wrong plan type"),
    }
}

fn assert_field_not_found(mut err: DataFusionError, name: &str) {
    let err = loop {
        match err {
            DataFusionError::Diagnostic(_, wrapped_err) => {
                err = *wrapped_err;
            }
            DataFusionError::Collection(errs) => {
                err = errs.into_iter().next().unwrap();
            }
            err => break err,
        }
    };
    match err {
        DataFusionError::SchemaError(_, _) => {
            let msg = format!("{err}");
            let expected = format!("Schema error: No field named {name}.");
            if !msg.starts_with(&expected) {
                panic!("error [{msg}] did not start with [{expected}]");
            }
        }
        _ => panic!("assert_field_not_found wrong error type"),
    }
}

#[cfg(test)]
#[ctor::ctor]
fn init() {
    // Enable RUST_LOG logging configuration for tests
    let _ = env_logger::try_init();
}

#[test]
fn test_no_functions_registered() {
    let sql = "SELECT foo()";

    let options = ParserOptions::default();
    let dialect = &PostgreSqlDialect {};
    let state = MockSessionState::default();
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, options);
    let result = DFParser::parse_sql_with_dialect(sql, dialect);
    let mut ast = result.unwrap();

    let err = planner.statement_to_plan(ast.pop_front().unwrap());

    assert_contains!(
        err.unwrap_err().to_string(),
        "function foo() does not exist"
    );
}

#[test]
fn test_no_substring_registered() {
    // Written with commas, substring is an ordinary function call.
    let (sqlstate, message) =
        planning_sqlstate("SELECT SUBSTRING(first_name, 1, 2) FROM person");
    assert_eq!(sqlstate, "42883", "{message}");
    assert!(message.starts_with("function substring("), "{message}");
}

#[test]
fn test_no_substring_registered_alt_syntax() {
    // Alternate syntax for substring
    let sql = "SELECT SUBSTRING(foo FROM bar) FROM person";
    let err = logical_plan(sql).expect_err("query should have failed");

    assert_snapshot!(
        err.strip_backtrace(),
        @"This feature is not implemented: Substring could not be planned by registered expr planner. Hint: Please try with `unicode_expressions` DataFusion feature enabled"
    );
}

// Removed: test_custom_type_plan
// (requires array literals from pruned datafusion_functions_nested)

fn error_message_test(sql: &str, err_msg_starts_with: &str) {
    let err = logical_plan(sql).expect_err("query should have failed");
    assert!(
        err.strip_backtrace().starts_with(err_msg_starts_with),
        "Expected error to start with '{}', but got: '{}'",
        err_msg_starts_with,
        err.strip_backtrace(),
    );
}

#[test]
fn test_error_message_invalid_scalar_function_signature() {
    // A call its function takes no such count of is refused as that call,
    // typed, for whoever words it to name: the written name, the argument
    // types, and the counts the function takes.
    for (sql, count) in [("select sqrt()", 0), ("select sqrt(1, 2)", 2)] {
        let error = logical_plan(sql).expect_err("query should have failed");
        let failure = error
            .function_call_failure()
            .unwrap_or_else(|| panic!("{sql}: an untyped refusal {error}"));
        assert_eq!(failure.name_parts, vec!["sqrt".to_string()], "{sql}");
        assert_eq!(failure.argument_types.len(), count, "{sql}");
        assert!(
            matches!(
                failure.kind,
                FunctionCallFailureKind::ArgumentCount(accepted) if !accepted.accepts(count)
            ),
            "{sql}: {:?}",
            failure.kind
        );
    }
}

#[test]
fn test_error_message_invalid_aggregate_function_signature() {
    error_message_test(
        "select sum()",
        "External error: sum function requires 1 argument, got 0",
    );
    error_message_test(
        "select max(9, 3)",
        "External error: min/max was called with 2 arguments. It requires only 1.",
    );
}

// Removed: test_error_message_invalid_window_function_signature
// (requires rank() from pruned datafusion_functions_window)

#[test]
fn test_error_message_invalid_window_aggregate_function_signature() {
    error_message_test(
        "select sum() over()",
        "External error: sum function requires 1 argument, got 0",
    );
}

// Test issue: https://github.com/apache/datafusion/issues/14058
// Select with wildcard over a USING/NATURAL JOIN should deduplicate condition columns.
#[test]
fn test_using_join_wildcard_schema() {
    let sql = "SELECT * FROM orders o1 JOIN orders o2 USING (order_id)";
    let plan = logical_plan(sql).unwrap();
    let count = plan
        .schema()
        .iter()
        .filter(|(_, f)| f.name() == "order_id")
        .count();
    // Only one order_id column
    assert_eq!(count, 1);

    let sql = "SELECT * FROM orders o1 NATURAL JOIN orders o2";
    let plan = logical_plan(sql).unwrap();
    // Every column is a join column, so each appears once, merged.
    let expected_fields = vec![
        "order_id".to_string(),
        "customer_id".to_string(),
        "o_item_id".to_string(),
        "qty".to_string(),
        "price".to_string(),
        "delivered".to_string(),
    ];
    assert_eq!(plan.schema().field_names(), expected_fields);

    // Reproducible example of issue #14058
    let sql = "WITH t1 AS (SELECT 1 AS id, 'a' AS value1),
        t2 AS (SELECT 1 AS id, 'x' AS value2)
        SELECT * FROM t1 NATURAL JOIN t2";
    let plan = logical_plan(sql).unwrap();
    assert_eq!(
        plan.schema().field_names(),
        [
            "id".to_string(),
            "t1.value1".to_string(),
            "t2.value2".to_string()
        ]
    );

    // Multiple joins
    let sql = "WITH t1 AS (SELECT 1 AS a, 1 AS b),
        t2 AS (SELECT 1 AS a, 2 AS c),
        t3 AS (SELECT 1 AS c, 2 AS d)
        SELECT * FROM t1 NATURAL JOIN t2 RIGHT JOIN t3 USING (c)";
    let plan = logical_plan(sql).unwrap();
    // The merged column of each join comes first: `c` of the RIGHT join,
    // then the left input's `a` (itself merged) and `b`, then `d`.
    assert_eq!(
        plan.schema().field_names(),
        [
            "c".to_string(),
            "a".to_string(),
            "t1.b".to_string(),
            "t3.d".to_string()
        ]
    );

    // Subquery
    let sql = "WITH t1 AS (SELECT 1 AS a, 1 AS b),
        t2 AS (SELECT 1 AS a, 2 AS c),
        t3 AS (SELECT 1 AS c, 2 AS d)
        SELECT * FROM (SELECT * FROM t1 LEFT JOIN t2 USING(a)) NATURAL JOIN t3";
    let plan = logical_plan(sql).unwrap();
    assert_eq!(
        plan.schema().field_names(),
        [
            "c".to_string(),
            "a".to_string(),
            "t1.b".to_string(),
            "t3.d".to_string()
        ]
    );
}

/// A column a USING join merges is of its join: the rows of a FROM clause hold
/// one of each join under one name, and nothing shows which join it is of.
#[test]
fn a_from_clause_holds_the_merged_columns_of_several_joins() {
    const AMBIGUOUS: &str =
        "Schema error: Ambiguous reference to unqualified field order_id";
    let left = "(orders o1 JOIN orders o2 USING (order_id))";
    let right = "(orders o3 JOIN orders o4 USING (order_id))";
    for from in [
        format!("{left}, {right}"),
        format!("{left} CROSS JOIN {right}"),
        format!("{left} JOIN {right} ON o1.order_id = o3.order_id"),
        format!("{left} LEFT JOIN {right} ON o1.order_id = o3.order_id"),
        "orders o1 FULL JOIN orders o2 USING (order_id), \
         orders o3 FULL JOIN orders o4 USING (order_id)"
            .to_string(),
    ] {
        logical_plan(&format!("SELECT o1.order_id, o4.qty FROM {from}")).unwrap();
        let plan = logical_plan(&format!("SELECT * FROM {from}")).unwrap();
        let names = plan
            .schema()
            .fields()
            .iter()
            .map(|field| projection_output_name(field))
            .collect::<Vec<_>>();
        // `order_id` once and the five other columns of each of the two
        // orders, for each join.
        assert_eq!(names.len(), 22, "{from}");
        assert_eq!(
            names
                .iter()
                .enumerate()
                .filter(|(_, name)| **name == "order_id")
                .map(|(position, _)| position)
                .collect::<Vec<_>>(),
            [0, 11],
            "{from}"
        );
        assert!(!plan.to_string().contains('\0'), "{plan}");
        let error = logical_plan(&format!("SELECT order_id FROM {from}")).unwrap_err();
        assert_eq!(error.strip_backtrace(), AMBIGUOUS, "{from}");
        assert!(!error.to_string().contains('\0'), "{error}");
    }
    // The three joins merge one column.
    let from = format!("{left} JOIN {right} USING (order_id)");
    let plan = logical_plan(&format!("SELECT order_id FROM {from}")).unwrap();
    assert_eq!(plan.schema().field_names(), ["order_id"]);
}

/// A name written without a relation means the one column that has it, and is
/// ambiguous where several do, whether a relation, a join or an item without a
/// name gives them.
#[test]
fn a_name_counts_the_column_of_every_from_item() {
    for sql in [
        "SELECT order_id FROM orders o1 JOIN orders o2 USING (order_id), orders o3",
        "SELECT 1 FROM (orders o1 JOIN orders o2 USING (order_id)) JOIN orders o3 \
         ON order_id = 1",
        "SELECT 1 FROM orders o1 JOIN orders o2 USING (order_id) CROSS JOIN orders o3 \
         JOIN orders o4 USING (order_id)",
        "SELECT order_id FROM (SELECT 1 AS order_id), orders",
        "SELECT 1 FROM orders o1, orders o2 \
         WHERE o1.order_id = o2.order_id AND order_id = 1",
        "SELECT 1 FROM person WHERE EXISTS (SELECT 1 FROM orders o1, orders o2 \
         WHERE o1.order_id = o2.order_id AND order_id = id)",
    ] {
        let error = logical_plan(sql).expect_err(sql);
        assert!(
            error.strip_backtrace().contains("mbiguous"),
            "{sql}: {error}"
        );
    }
    // A select list that names a copy hides nothing from the query around it.
    let plan = logical_plan(
        "SELECT * FROM (SELECT o1.order_id, o2.qty \
         FROM orders o1 JOIN orders o2 USING (order_id))",
    )
    .unwrap();
    assert_eq!(plan.schema().field_names(), ["o1.order_id", "o2.qty"]);
    // A query reads the merged column of the one around it past its own join.
    let plan = logical_plan(
        "SELECT (SELECT max(o3.qty) FROM orders o3 JOIN orders o4 USING (qty) \
         WHERE o3.order_id = merged) \
         FROM (SELECT order_id AS merged FROM orders o1 JOIN orders o2 USING (order_id)) q",
    )
    .unwrap();
    assert!(!plan.to_string().contains('\0'), "{plan}");
}

// SQL/MED statements are parser-owned utility commands. Hosts execute them
// directly; admitting them here would put the recursive parser AST inside
// LogicalPlan and every derived plan operation.
#[test]
fn sqlmed_statements_stop_at_the_relational_planner_boundary() {
    for sql in [
        "CREATE SERVER myserver FOREIGN DATA WRAPPER postgres_fdw OPTIONS (host 'localhost')",
        "CREATE FOREIGN DATA WRAPPER postgres_fdw HANDLER postgres_fdw_handler",
        "CREATE FOREIGN TABLE remote_users (id INT) SERVER myserver",
        "CREATE USER MAPPING FOR current_user SERVER myserver",
        "IMPORT FOREIGN SCHEMA public FROM SERVER myserver INTO local_schema",
        "DROP SERVER IF EXISTS myserver CASCADE",
        "DROP FOREIGN DATA WRAPPER IF EXISTS postgres_fdw CASCADE",
        "DROP FOREIGN TABLE IF EXISTS remote_users",
        "DROP USER MAPPING IF EXISTS FOR current_user SERVER myserver",
        "ALTER SERVER myserver OPTIONS (SET host 'newhost')",
        "ALTER FOREIGN DATA WRAPPER postgres_fdw OPTIONS (SET debug 'true')",
        "ALTER FOREIGN TABLE remote_users OPTIONS (SET table_name 'new_users')",
        "ALTER USER MAPPING FOR current_user SERVER myserver OPTIONS (SET password 'newsecret')",
    ] {
        let error =
            logical_plan(sql).expect_err("utility statement must not become a plan");
        assert!(
            error
                .to_string()
                .contains("utility statements must bypass relational SQL planning"),
            "unexpected error for {sql}: {error}"
        );
    }
}

#[test]
fn catalog_utility_statements_stop_at_the_relational_planner_boundary() {
    for sql in [
        "CREATE MATERIALIZED VIEW mv_boundary AS SELECT 1 AS value",
        "REFRESH MATERIALIZED VIEW mv_boundary",
        "ALTER MATERIALIZED VIEW mv_boundary DISABLE REWRITE",
        "DROP MATERIALIZED VIEW mv_boundary",
        "ALTER TABLE utility_table ADD COLUMN value INT",
        "CREATE DOMAIN utility_domain AS INT",
        "DROP DOMAIN utility_domain",
        "CREATE SEQUENCE utility_sequence",
        "ALTER SEQUENCE utility_sequence RESTART WITH 10",
        "DROP SEQUENCE utility_sequence",
        "CREATE ASSERTION utility_assertion CHECK (1 = 1)",
        "DROP ASSERTION utility_assertion",
    ] {
        let error =
            logical_plan(sql).expect_err("utility statement must not become a plan");
        assert!(
            error.to_string().contains("bypass relational SQL planning"),
            "unexpected error for {sql}: {error}"
        );
    }
}

#[test]
fn host_utility_statements_stop_before_relational_planning() {
    for sql in [
        "CREATE SCHEMA utility_schema",
        "CREATE DATABASE utility_database",
        "DROP TABLE utility_table",
        "PREPARE utility_plan AS SELECT 1",
        "EXECUTE utility_plan",
        "DEALLOCATE utility_plan",
        "GRANT SELECT ON utility_table TO utility_role",
        "REVOKE SELECT ON utility_table FROM utility_role",
        "GRANT utility_role TO utility_user",
        "REVOKE utility_role FROM utility_user",
        "BEGIN",
        "START TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY",
        "COMMIT",
        "COMMIT AND CHAIN",
        "SAVEPOINT utility_savepoint",
        "RELEASE SAVEPOINT utility_savepoint",
        "ROLLBACK",
        "ROLLBACK AND CHAIN",
        "SET application_name = 'utility'",
        "RESET application_name",
        "CREATE FUNCTION utility_function() RETURNS INT LANGUAGE SQL RETURN 1",
        "CREATE ROLE utility_role",
        "ANALYZE utility_table",
        "TRUNCATE utility_table",
        "VACUUM utility_table",
        "USE utility_database",
        "CREATE PROCEDURE utility_procedure() BEGIN END",
        "CALL utility_procedure()",
    ] {
        let error =
            logical_plan(sql).expect_err("host utility statement must not become a plan");
        assert!(
            error
                .to_string()
                .contains("utility statements must bypass relational SQL planning"),
            "unexpected error for {sql}: {error}"
        );
    }
}

// =============================================================================
// Multi-level correlation tests
// =============================================================================

#[test]
fn multi_level_correlated_scalar_subquery_inside_exists() {
    // Test case where a scalar subquery inside an EXISTS subquery
    // references a column from the outermost query (2 levels up)
    let sql = "SELECT p.first_name FROM person p \
               WHERE EXISTS ( \
                   SELECT 1 FROM orders o \
                   WHERE o.customer_id = p.id \
                   AND o.price > ( \
                       SELECT AVG(price) FROM orders o2 \
                       WHERE o2.customer_id = p.id \
                   ) \
               )";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: p.first_name
      Filter: EXISTS (<subquery>)
        Subquery:
          Projection: Int32(1)
            Filter: o.customer_id = outer_ref(p.id) AND o.price > (<subquery>)
              Subquery:
                Projection: avg(o2.price) AS avg
                  Aggregate: groupBy=[[]], aggr=[[avg(o2.price)]]
                    Filter: o2.customer_id = outer_ref(p.id)
                      SubqueryAlias: o2
                        TableScan: orders
              SubqueryAlias: o
                TableScan: orders
        SubqueryAlias: p
          TableScan: person
    "
    );
}

#[test]
fn multi_level_correlated_scalar_in_scalar() {
    // Test nested scalar subqueries where inner references outer's outer
    let sql = "SELECT p1.first_name, \
               (SELECT AVG(salary) FROM person p2 \
                WHERE p2.state = p1.state \
                AND p2.age > (SELECT AVG(age) FROM person p3 WHERE p3.state = p1.state)) \
               FROM person p1";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: p1.first_name, (<subquery>)
      Subquery:
        Projection: avg(p2.salary) AS avg
          Aggregate: groupBy=[[]], aggr=[[avg(p2.salary)]]
            Filter: p2.state = outer_ref(p1.state) AND p2.age > (<subquery>)
              Subquery:
                Projection: avg(p3.age) AS avg
                  Aggregate: groupBy=[[]], aggr=[[avg(p3.age)]]
                    Filter: p3.state = outer_ref(p1.state)
                      SubqueryAlias: p3
                        TableScan: person
              SubqueryAlias: p2
                TableScan: person
      SubqueryAlias: p1
        TableScan: person
    "
    );
}

#[test]
fn multi_level_correlated_in_subquery_with_scalar() {
    // Test IN subquery containing a scalar subquery that references outermost query
    let sql = "SELECT p.first_name FROM person p \
               WHERE p.id IN ( \
                   SELECT o.customer_id FROM orders o \
                   WHERE o.price > ( \
                       SELECT AVG(salary) FROM person WHERE state = p.state \
                   ) \
               )";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Projection: p.first_name
      Filter: p.id IN (<subquery>)
        Subquery:
          Projection: o.customer_id
            Filter: o.price > (<subquery>)
              Subquery:
                Projection: avg(person.salary) AS avg
                  Aggregate: groupBy=[[]], aggr=[[avg(person.salary)]]
                    Filter: person.state = outer_ref(p.state)
                      TableScan: person
              SubqueryAlias: o
                TableScan: orders
        SubqueryAlias: p
          TableScan: person
    "
    );
}

// =============================================================================
// DELETE USING clause tests
// =============================================================================

#[test]
fn plan_delete_using() {
    // Test DELETE with USING clause (PostgreSQL syntax)
    let sql = "DELETE FROM orders o USING person p WHERE o.customer_id = p.id AND p.state = 'CA'";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @r#"
    Dml: op=[Delete] table=[orders] carried=[p(__carried_0_id, __carried_0_state; __carried_0_present)]
      Projection: o.order_id AS order_id, o.customer_id AS customer_id, o.o_item_id AS o_item_id, o.qty AS qty, o.price AS price, o.delivered AS delivered, p.id AS __carried_0_id, p.state AS __carried_0_state, Boolean(true) AS __carried_0_present
        Filter: o.customer_id = p.id AND p.state = Utf8("CA")
          Cross Join: 
            SubqueryAlias: o
              TableScan: orders, row_lock=[FOR UPDATE]
            SubqueryAlias: p
              TableScan: person
    "#
    );
}

#[test]
fn plan_delete_using_multiple_tables() {
    // Test DELETE with multiple tables in USING clause
    let sql = "DELETE FROM orders o USING person p, j1 WHERE o.customer_id = p.id AND p.id = j1.j1_id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Dml: op=[Delete] table=[orders] carried=[p(__carried_0_id; __carried_0_present), j1(__carried_1_j1_id; __carried_1_present)]
      Projection: o.order_id AS order_id, o.customer_id AS customer_id, o.o_item_id AS o_item_id, o.qty AS qty, o.price AS price, o.delivered AS delivered, p.id AS __carried_0_id, Boolean(true) AS __carried_0_present, j1.j1_id AS __carried_1_j1_id, Boolean(true) AS __carried_1_present
        Filter: o.customer_id = p.id AND p.id = j1.j1_id
          Cross Join: 
            Cross Join: 
              SubqueryAlias: o
                TableScan: orders, row_lock=[FOR UPDATE]
              SubqueryAlias: p
                TableScan: person
            TableScan: j1
    "
    );
}

#[test]
fn plan_delete_using_no_alias() {
    // Test DELETE USING without table aliases
    let sql = "DELETE FROM orders USING person WHERE orders.customer_id = person.id";
    let plan = logical_plan(sql).unwrap();
    assert_snapshot!(
        plan,
        @"
    Dml: op=[Delete] table=[orders] carried=[person(__carried_0_id; __carried_0_present)]
      Projection: orders.order_id AS order_id, orders.customer_id AS customer_id, orders.o_item_id AS o_item_id, orders.qty AS qty, orders.price AS price, orders.delivered AS delivered, person.id AS __carried_0_id, Boolean(true) AS __carried_0_present
        Filter: orders.customer_id = person.id
          Cross Join: 
            TableScan: orders, row_lock=[FOR UPDATE]
            TableScan: person
    "
    );
}

/// The DML input whose `Dml` node `plan` is, and its carried relations.
fn dml_input_and_carried(
    plan: &LogicalPlan,
) -> (&LogicalPlan, &[datafusion_expr::CarriedJunkColumns]) {
    let LogicalPlan::Dml(dml) = plan else {
        panic!("expected a DML plan, got {plan}");
    };
    (dml.input.as_ref(), dml.carried.as_slice())
}

/// The fields of `schema` a junk column holds, as (name, relation, source
/// column) triples.
fn junk_fields(schema: &DFSchema) -> Vec<(String, String, Option<String>)> {
    schema
        .fields()
        .iter()
        .filter(|field| datafusion_common::is_junk_column_metadata(field.metadata()))
        .map(|field| {
            (
                field.name().clone(),
                field.metadata()[datafusion_common::JUNK_RELATION_METADATA_KEY].clone(),
                field
                    .metadata()
                    .get(datafusion_common::JUNK_SOURCE_COLUMN_METADATA_KEY)
                    .cloned(),
            )
        })
        .collect()
}

#[test]
fn update_from_carries_the_joined_columns_its_where_and_set_read() {
    let plan = logical_plan(
        "UPDATE orders SET qty = orders.qty + p.age FROM person p \
         WHERE orders.customer_id = p.id AND p.state = 'CA'",
    )
    .unwrap();
    let (input, carried) = dml_input_and_carried(&plan);
    assert_eq!(
        carried,
        &[datafusion_expr::CarriedJunkColumns {
            relation: TableReference::bare("p"),
            columns: vec![
                "__carried_0_id".to_string(),
                "__carried_0_age".to_string(),
                "__carried_0_state".to_string(),
            ],
            presence: "__carried_0_present".to_string(),
        }]
    );
    let names = input
        .schema()
        .fields()
        .iter()
        .map(|field| field.name().clone())
        .collect::<Vec<_>>();
    assert_eq!(
        names,
        vec![
            "order_id",
            "customer_id",
            "o_item_id",
            "qty",
            "price",
            "delivered",
            "__carried_0_id",
            "__carried_0_age",
            "__carried_0_state",
            "__carried_0_present",
        ]
    );
    assert_eq!(
        junk_fields(input.schema()),
        vec![
            ("__carried_0_id".into(), "p".into(), Some("id".into())),
            ("__carried_0_age".into(), "p".into(), Some("age".into())),
            ("__carried_0_state".into(), "p".into(), Some("state".into())),
            ("__carried_0_present".into(), "p".into(), None),
        ]
    );
}

#[test]
fn update_without_another_relation_carries_nothing() {
    let plan = logical_plan("UPDATE person SET age = age + 1 WHERE id = 1").unwrap();
    let (input, carried) = dml_input_and_carried(&plan);
    assert!(carried.is_empty());
    assert!(junk_fields(input.schema()).is_empty());
}

#[test]
fn delete_in_an_uncorrelated_subquery_is_a_carrying_semi_join() {
    let plan = logical_plan(
        "DELETE FROM person WHERE id IN (SELECT customer_id FROM orders WHERE qty > 100)",
    )
    .unwrap();
    let (input, carried) = dml_input_and_carried(&plan);
    assert_eq!(
        carried,
        &[datafusion_expr::CarriedJunkColumns {
            relation: TableReference::bare("__carried_semi_0"),
            columns: vec!["__carried_0___c_in".to_string()],
            presence: "__carried_0_present".to_string(),
        }]
    );
    let text = format!("{}", plan.display_indent());
    assert_contains!(
        &text,
        "LeftSemiCarry Join:  Filter: person.id = __carried_semi_0.__c_in"
    );
    assert_contains!(&text, "SubqueryAlias: __carried_semi_0");
    assert_contains!(&text, "orders.customer_id AS __c_in");
    assert!(!text.contains(" IN ("));
    assert_eq!(
        junk_fields(input.schema()),
        vec![
            (
                "__carried_0___c_in".into(),
                "__carried_semi_0".into(),
                Some("__c_in".into())
            ),
            (
                "__carried_0_present".into(),
                "__carried_semi_0".into(),
                None
            ),
        ]
    );
}

#[test]
fn update_correlated_exists_is_a_carrying_semi_join_on_its_correlation() {
    let plan = logical_plan(
        "UPDATE person SET salary = salary * 1.2 \
         WHERE EXISTS (SELECT 1 FROM orders WHERE orders.customer_id = person.id AND qty > 100)",
    )
    .unwrap();
    let (_, carried) = dml_input_and_carried(&plan);
    assert_eq!(carried.len(), 1);
    assert_eq!(
        carried[0].relation,
        TableReference::bare("__carried_semi_0")
    );
    assert_eq!(carried[0].columns, vec!["__carried_0___c0".to_string()]);
    let text = format!("{}", plan.display_indent());
    assert_contains!(
        &text,
        "LeftSemiCarry Join:  Filter: __carried_semi_0.__c0 = person.id"
    );
    assert_contains!(&text, "orders.customer_id AS __c0");
    assert_contains!(&text, "Filter: orders.qty > ");
    assert!(!text.contains("EXISTS"));
}

#[test]
fn not_exists_stays_a_sub_plan_and_carries_nothing() {
    let plan = logical_plan(
        "DELETE FROM person WHERE NOT EXISTS \
         (SELECT 1 FROM orders WHERE orders.customer_id = person.id)",
    )
    .unwrap();
    let (_, carried) = dml_input_and_carried(&plan);
    assert!(carried.is_empty());
    let text = format!("{}", plan.display_indent());
    assert_contains!(&text, "NOT EXISTS");
    assert!(!text.contains("LeftSemiCarry"));
}

#[test]
fn uncorrelated_sublinks_are_computed_below_their_clause_and_carried() {
    let plan = logical_plan(
        "UPDATE person SET salary = (SELECT max(p2.salary) FROM person p2) \
         WHERE age < (SELECT min(p3.age) FROM person p3) AND EXISTS (SELECT 1 FROM orders)",
    )
    .unwrap();
    let (input, carried) = dml_input_and_carried(&plan);
    assert_eq!(
        carried,
        &[datafusion_expr::CarriedJunkColumns {
            relation: TableReference::bare("__carried_initplan"),
            columns: vec![
                "__carried_0___initplan_0".to_string(),
                "__carried_0___initplan_1".to_string(),
            ],
            presence: "__carried_0_present".to_string(),
        }]
    );
    assert_eq!(
        junk_fields(input.schema()),
        vec![
            (
                "__carried_0___initplan_0".into(),
                "__carried_initplan".into(),
                Some("__initplan_0".into())
            ),
            (
                "__carried_0___initplan_1".into(),
                "__carried_initplan".into(),
                Some("__initplan_1".into())
            ),
            (
                "__carried_0_present".into(),
                "__carried_initplan".into(),
                None
            ),
        ]
    );
    let text = format!("{}", plan.display_indent());
    // The WHERE clause reads its sublink's value as a column computed below
    // it, the EXISTS conjunct holds on every row written and keeps its
    // sublink, and the SET list reads its own sublink's value computed above
    // the WHERE clause.
    assert_contains!(&text, "< __initplan_0 AND EXISTS (<subquery>)");
    assert_contains!(&text, "__initplan_1 AS salary");
    assert_contains!(&text, "(<subquery>) AS __initplan_0");
    assert_contains!(&text, "(<subquery>) AS __initplan_1");
}

#[test]
fn a_carried_case_value_keeps_only_choices_fixed_across_recheck() -> Result<()> {
    let plan = logical_plan(
        "UPDATE person SET salary = CASE WHEN CAST($1 AS BOOLEAN) THEN salary \
         WHEN age > 50 THEN (SELECT max(p.salary) FROM person p) ELSE salary END",
    )?;
    let (input, carried) = dml_input_and_carried(&plan);
    assert_eq!(carried.len(), 1);
    assert_eq!(carried[0].columns.len(), 1);
    let mut producers = 0;
    input.apply(|node| {
        if let LogicalPlan::Projection(projection) = node {
            for expr in &projection.expr {
                if let Expr::Alias(alias) = expr
                    && alias.name == "__initplan_0"
                {
                    producers += 1;
                    let Expr::Case(case) = alias.expr.as_ref() else {
                        panic!("the initplan lost its CASE: {expr}");
                    };
                    let [(when, _)] = case.when_then_expr.as_slice() else {
                        panic!("only the parameter's choice survives a refreshed row: {expr}");
                    };
                    assert!(when.exists(|e| Ok(matches!(e, Expr::Placeholder(_))))?);
                    assert!(matches!(case.else_expr.as_deref(), Some(Expr::ScalarSubquery(_))));
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert_eq!(producers, 1);
    Ok(())
}

#[test]
fn correlated_sublinks_stay_sub_plans_and_carry_nothing() {
    let plan = logical_plan(
        "UPDATE person SET salary = \
         (SELECT max(o.price) FROM orders o WHERE o.customer_id = person.id)",
    )
    .unwrap();
    let (input, carried) = dml_input_and_carried(&plan);
    assert!(carried.is_empty());
    assert!(junk_fields(input.schema()).is_empty());
    assert!(!format!("{}", plan.display_indent()).contains("__initplan"));
}

#[test]
fn locking_query_carries_the_joined_columns_linking_an_unlocked_relation() {
    let plan = logical_plan(
        "SELECT o.order_id FROM orders o JOIN person p ON o.customer_id = p.id \
         WHERE p.state = 'CA' FOR UPDATE OF o",
    )
    .unwrap();
    // The level's output keeps its own columns; the select list below the
    // projection that restores them carries the junk columns.
    assert!(junk_fields(plan.schema()).is_empty());
    assert_eq!(plan.schema().fields().len(), 1);
    assert_eq!(plan.schema().field(0).name(), "order_id");
    let LogicalPlan::Projection(output) = &plan else {
        panic!("a projection restores the level's output");
    };
    assert_eq!(
        junk_fields(output.input.schema()),
        vec![
            ("__carried_0_id".into(), "p".into(), Some("id".into())),
            ("__carried_0_present".into(), "p".into(), None),
        ]
    );
}

#[test]
fn locking_derived_table_carries_its_junk_columns_inside_itself() {
    let plan = logical_plan(
        "SELECT q.order_id FROM (SELECT o.order_id FROM orders o \
         JOIN person p ON o.customer_id = p.id ORDER BY o.order_id LIMIT 5 FOR UPDATE OF o) q",
    )
    .unwrap();
    assert!(junk_fields(plan.schema()).is_empty());
    let mut inner_junk = Vec::new();
    plan.apply(|node| {
        if let LogicalPlan::Sort(sort) = node {
            inner_junk.extend(junk_fields(sort.input.schema()));
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert_eq!(
        inner_junk,
        vec![
            ("__carried_0_id".into(), "p".into(), Some("id".into())),
            ("__carried_0_present".into(), "p".into(), None),
        ]
    );
}

#[test]
fn locking_query_pulls_its_in_sublink_up_into_a_carried_semi_join() {
    let plan = logical_plan(
        "SELECT o.order_id FROM orders o \
         WHERE o.customer_id IN (SELECT p.id FROM person p WHERE p.state = 'CA') FOR UPDATE OF o",
    )
    .unwrap();
    let text = format!("{}", plan.display_indent());
    assert_contains!(
        &text,
        "LeftSemiCarry Join:  Filter: o.customer_id = __carried_semi_0.__c_in"
    );
    assert!(junk_fields(plan.schema()).is_empty());
}

#[test]
fn locking_clause_on_a_grouping_level_is_refused() {
    let error = logical_plan(
        "SELECT o.customer_id FROM orders o GROUP BY o.customer_id FOR UPDATE",
    )
    .unwrap_err();
    assert_contains!(
        error.to_string(),
        "FOR UPDATE is not allowed with GROUP BY clause"
    );
    let error = logical_plan("SELECT count(*) FROM orders FOR SHARE").unwrap_err();
    assert_contains!(
        error.to_string(),
        "FOR SHARE is not allowed with aggregate functions"
    );
}

#[test]
fn aggregate_over_a_locking_derived_table_is_planned() {
    let plan = logical_plan(
        "SELECT count(*) FROM (SELECT o.order_id FROM orders o FOR UPDATE) q",
    )
    .unwrap();
    let mut locked = false;
    plan.apply(|node| {
        if let LogicalPlan::TableScan(scan) = node {
            locked |= scan.row_lock.is_some();
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    assert!(locked);
}

#[test]
fn locking_query_that_locks_every_relation_carries_nothing() {
    let plan = logical_plan(
        "SELECT o.order_id FROM orders o JOIN person p ON o.customer_id = p.id FOR UPDATE",
    )
    .unwrap();
    assert!(junk_fields(plan.schema()).is_empty());
    assert_eq!(plan.schema().fields().len(), 1);
}

#[test]
fn plan_delete_using_unnest_alias_in_correlated_subquery() {
    // PostgreSQL-compatible behavior: `UNNEST(..) AS d_ids` exposes output column `d_ids`
    // when no explicit column list is provided. Correlated subqueries should resolve it.
    let sql = "DELETE FROM orders AS del_orders \
               USING UNNEST(ARRAY[1, 2, 3]) AS d_ids \
               WHERE del_orders.customer_id = d_ids \
                 AND del_orders.order_id = ( \
                     SELECT min(inner_orders.order_id) \
                     FROM orders AS inner_orders \
                     WHERE inner_orders.customer_id = d_ids \
                 )";
    match logical_plan(sql) {
        Ok(plan) => {
            let formatted = plan.display_indent().to_string();
            assert_contains!(formatted, "outer_ref(d_ids)");
        }
        Err(err) => {
            // This workspace currently builds SQL without nested expressions enabled.
            assert_contains!(err.to_string(), "nested_expressions");
        }
    }
}

/// PostgreSQL's parse analysis of a query's clauses: what each clause list
/// holds once analysed, which is also what a definition reads back as.
mod postgres_clause_analysis {
    use std::any::Any;
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::DataType;
    use datafusion_common::metadata::FieldMetadata;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{
        Column, DFSchema, DataFusionError, DataFusionSqlStateError, Result,
        TableReference, not_impl_err,
    };
    use datafusion_expr::expr::{AggregateFunction, WindowFunction};
    use datafusion_expr::function::AccumulatorArgs;
    use datafusion_expr::test::function_stub::sum_udaf;
    use datafusion_expr::{
        Accumulator, AggregateUDF, AggregateUDFImpl, Cast, Distinct, DistinctOn, Expr,
        LogicalPlan, Signature, SortExpr, Volatility, WindowFunctionDefinition, lit,
    };
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::percentile_cont::percentile_cont_udaf;
    use datafusion_sql::parser::DFParser;
    use datafusion_sql::planner::{
        ExprPlanner, PlannerResult, RawCastExpr, SqlJsonAggregate, SqlJsonFunction,
        SqlJsonItemType, SqlJsonKeyword, SqlJsonKeywordCall, SqlToRel,
    };
    use sqlparser::dialect::{OracleDialect, PostgreSqlDialect};

    use super::{logical_plan, make_udf};
    use crate::common::{MockContextProvider, MockSessionState};

    const WRITTEN_CAST_KEY: &str = "test.written_cast";

    /// The aggregate a SQL/JSON aggregate form is implemented by, which
    /// planning reaches and never runs.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct JsonAggregateStub {
        name: &'static str,
        signature: Signature,
    }

    impl AggregateUDFImpl for JsonAggregateStub {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            self.name
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Utf8)
        }

        fn accumulator(&self, _args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
            not_impl_err!("{} is planned, never run", self.name)
        }
    }

    fn sql_json_state() -> MockSessionState {
        let aggregate = |name| {
            Arc::new(AggregateUDF::new_from_impl(JsonAggregateStub {
                name,
                signature: Signature::variadic_any(Volatility::Immutable),
            }))
        };
        // The forms are implemented outside the callable functions: no
        // function or aggregate of these names is registered.
        MockSessionState::default()
            .with_sql_json_function(
                SqlJsonFunction::MemberKey,
                Arc::new(make_udf("json_member_key", vec![DataType::Utf8], DataType::Utf8)),
            )
            .with_sql_json_function(
                SqlJsonFunction::MemberValue,
                Arc::new(make_udf(
                    "json_member_value",
                    vec![DataType::Int32],
                    DataType::Utf8,
                )),
            )
            .with_sql_json_aggregate(SqlJsonAggregate::ObjectAgg, aggregate("json_objectagg"))
            .with_sql_json_aggregate(SqlJsonAggregate::ArrayAgg, aggregate("json_arrayagg"))
    }

    /// The SQL/JSON aggregates are grammar: only the unquoted, unqualified
    /// keyword plans the form, and a quoted or schema-qualified call of the
    /// name is an ordinary call no function answers to, as PostgreSQL
    /// refuses it with 42883.
    #[test]
    fn sql_json_aggregates_are_reached_by_their_grammar_only() -> Result<()> {
        for sql in [
            "SELECT JSON_ARRAYAGG(age) FROM person",
            "SELECT json_arrayagg(age) FROM person",
            "SELECT JSON_OBJECTAGG(first_name : age) FROM person",
            "SELECT JSON_ARRAYAGG(age) OVER (PARTITION BY state) FROM person",
        ] {
            plan_with_state(sql, sql_json_state())?;
        }
        for sql in [
            "SELECT \"json_arrayagg\"(age) FROM person",
            "SELECT pg_catalog.json_arrayagg(age) FROM person",
            "SELECT \"json_objectagg\"(first_name, age) FROM person",
            "SELECT pg_catalog.json_objectagg(first_name, age) FROM person",
            "SELECT \"json_member_value\"(age) FROM person",
        ] {
            assert!(plan_with_state(sql, sql_json_state()).is_err(), "{sql}");
        }
        Ok(())
    }

    /// `IS JSON` is grammar: its implementation is the one the provider hands
    /// the planner for the item type and the uniqueness constraint, and no
    /// function of a predicate's name is reached by the predicate or by a
    /// call (PostgreSQL 18).
    #[test]
    fn is_json_is_reached_through_its_typed_hook() -> Result<()> {
        let predicate = Arc::new(make_udf(
            "object_with_unique_keys_predicate",
            vec![DataType::Utf8],
            DataType::Boolean,
        ));
        let state = || {
            sql_json_state().with_sql_json_predicate(
                SqlJsonItemType::Object,
                true,
                Arc::clone(&predicate),
            )
        };
        let plan = plan_with_state(
            "SELECT first_name IS JSON OBJECT WITH UNIQUE KEYS FROM person",
            state(),
        )?;
        assert!(
            format!("{plan}").contains("object_with_unique_keys_predicate"),
            "{plan}"
        );
        for sql in [
            "SELECT first_name IS JSON OBJECT FROM person",
            "SELECT first_name IS JSON FROM person",
            "SELECT object_with_unique_keys_predicate(first_name) FROM person",
            "SELECT is_json_object_with_unique_keys(first_name) FROM person",
        ] {
            assert!(plan_with_state(sql, state()).is_err(), "{sql}");
        }
        Ok(())
    }

    /// How a call naming a SQL/JSON keyword reads where it is no form is the
    /// provider's dialect data: by default an ordinary call; the form itself
    /// for a keyword Oracle reads quoted as its built-in; and for
    /// PostgreSQL's unquoted
    /// `json_object(...)` the function of that name in `pg_catalog`,
    /// whatever else the search path holds.
    #[test]
    fn a_sql_json_keyword_call_reads_as_the_provider_says() -> Result<()> {
        let quoted = "SELECT \"json_arrayagg\"(age) FROM person";
        assert!(plan_with_state(quoted, sql_json_state()).is_err());
        let form = || {
            sql_json_state().with_sql_json_keyword_call(
                SqlJsonKeyword::JsonArrayAgg,
                true,
                SqlJsonKeywordCall::Form,
            )
        };
        let plan = plan_with_state(quoted, form())?;
        assert!(format!("{plan}").contains("json_arrayagg"), "{plan}");
        // A qualified name is never the form, whatever a quoted one reads as.
        assert!(
            plan_with_state("SELECT pg_catalog.json_arrayagg(age) FROM person", form())
                .is_err()
        );
        let system = Arc::new(make_udf(
            "pg_catalog.json_object",
            vec![DataType::Utf8],
            DataType::Utf8,
        ));
        let user = Arc::new(make_udf("json_object", vec![DataType::Utf8], DataType::Utf8));
        let state = || {
            sql_json_state()
                .with_scalar_function(Arc::clone(&system))
                .with_scalar_function(Arc::clone(&user))
        };
        let plan = plan_with_state("SELECT json_object(first_name) FROM person", state())?;
        assert!(!format!("{plan}").contains("pg_catalog.json_object"), "{plan}");
        let plan = plan_with_state(
            "SELECT json_object(first_name) FROM person",
            state().with_sql_json_keyword_call(
                SqlJsonKeyword::JsonObject,
                false,
                SqlJsonKeywordCall::SchemaCall("pg_catalog"),
            ),
        )?;
        assert!(format!("{plan}").contains("pg_catalog.json_object"), "{plan}");
        Ok(())
    }

    /// Marks a written cast the way a host records how an expression was
    /// written: an alias carrying field metadata, named as the cast column.
    #[derive(Debug)]
    struct WrittenCastPlanner;

    impl ExprPlanner for WrittenCastPlanner {
        fn plan_cast(
            &self,
            expr: RawCastExpr,
            _schema: &DFSchema,
        ) -> Result<PlannerResult<RawCastExpr>> {
            let name = match &expr.expr {
                Expr::Column(column) => column.name.clone(),
                other => other.schema_name().to_string(),
            };
            let cast = Expr::Cast(Cast::new_from_field(
                Box::new(expr.expr),
                Arc::clone(&expr.field),
            ));
            Ok(PlannerResult::Planned(cast.alias_with_metadata(
                name,
                Some(FieldMetadata::from(HashMap::from([(
                    WRITTEN_CAST_KEY.to_string(),
                    "true".to_string(),
                )]))),
            )))
        }
    }

    fn plan_with_state(sql: &str, state: MockSessionState) -> Result<LogicalPlan> {
        let context = MockContextProvider { state };
        let planner = SqlToRel::new(&context);
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let statement = statements.pop_front().expect("one statement");
        planner.statement_to_plan(statement)
    }

    fn sqlstate(err: &DataFusionError) -> Option<&str> {
        match err.find_root() {
            DataFusionError::External(external) => external
                .downcast_ref::<DataFusionSqlStateError>()
                .map(|error| error.sqlstate.as_str()),
            _ => None,
        }
    }

    fn distinct_on(plan: &LogicalPlan) -> DistinctOn {
        let mut found = None;
        plan.apply(|node| {
            if let LogicalPlan::Distinct(Distinct::On(distinct_on)) = node {
                found = Some(distinct_on.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        found.expect("a DISTINCT ON node")
    }

    /// The keys of the topmost sort of `plan`, as (expression, ascending,
    /// nulls first).
    fn sort_keys(plan: &LogicalPlan) -> Vec<(Expr, bool, bool)> {
        let mut found = None;
        plan.apply(|node| {
            if let LogicalPlan::Sort(sort) = node {
                found = Some(sort.expr.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        keys_of(&found.expect("a sort node"))
    }

    fn keys_of(sorts: &[SortExpr]) -> Vec<(Expr, bool, bool)> {
        sorts
            .iter()
            .map(|sort| (sort.expr.clone(), sort.asc, sort.nulls_first))
            .collect()
    }

    /// The window calls of `plan`'s window nodes, in plan order.
    fn window_calls(plan: &LogicalPlan) -> Vec<WindowFunction> {
        let mut calls = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Window(window) = node {
                for expr in &window.window_expr {
                    if let Expr::WindowFunction(call) = expr.clone().unalias() {
                        calls.push(*call);
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        calls
    }

    fn person(column: &str) -> Expr {
        Expr::Column(Column::new(Some(TableReference::bare("person")), column))
    }

    #[test]
    fn distinct_on_clause_follows_the_order_by_keys() -> Result<()> {
        let plan = logical_plan(
            "SELECT DISTINCT ON (state, id) id, state, age FROM person \
             ORDER BY id, state, age",
        )?;
        assert_eq!(
            distinct_on(&plan).on_expr,
            vec![person("id"), person("state")]
        );

        let plan = logical_plan(
            "SELECT DISTINCT ON (state, id) id, state FROM person ORDER BY id",
        )?;
        assert_eq!(
            distinct_on(&plan).on_expr,
            vec![person("id"), person("state")]
        );

        let plan = logical_plan("SELECT DISTINCT ON (id, id) id FROM person")?;
        assert_eq!(distinct_on(&plan).on_expr, vec![person("id")]);
        Ok(())
    }

    #[test]
    fn a_repeated_order_by_key_is_planned_once() -> Result<()> {
        let plan =
            logical_plan("SELECT id, state FROM person ORDER BY id, id DESC, state")?;
        let keys = sort_keys(&plan);
        assert_eq!(keys.len(), 2);
        assert!(keys[0].1 && keys[1].1);
        assert_ne!(keys[0].0, keys[1].0);

        let plan = logical_plan(
            "SELECT id FROM person UNION SELECT id FROM person ORDER BY id, id DESC",
        )?;
        let keys = sort_keys(&plan);
        assert_eq!(keys.len(), 1);
        assert!(keys[0].1);

        let plan = logical_plan(
            "SELECT DISTINCT ON (id) id, state FROM person \
             ORDER BY id, id DESC NULLS FIRST, state",
        )?;
        let sort_expr = distinct_on(&plan).sort_expr.expect("DISTINCT ON sorts");
        assert_eq!(
            keys_of(&sort_expr),
            vec![(person("id"), true, false), (person("state"), true, false)]
        );
        Ok(())
    }

    #[test]
    fn a_repeated_group_by_item_is_planned_once() -> Result<()> {
        let plan =
            logical_plan("SELECT state, count(*) FROM person GROUP BY state, state")?;
        let mut grouped = None;
        plan.apply(|node| {
            if let LogicalPlan::Aggregate(aggregate) = node {
                grouped = Some(aggregate.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let aggregate = grouped.expect("an aggregate node");
        assert_eq!(aggregate.group_expr, vec![person("state")]);
        // The aggregate's columns are its grouping columns, then its
        // aggregates.
        assert_eq!(aggregate.schema.fields().len(), 2);
        assert_eq!(aggregate.schema.field(0).name(), "state");
        Ok(())
    }

    #[test]
    fn a_distinct_on_position_keeps_the_select_items_metadata_alias() -> Result<()> {
        let state =
            MockSessionState::default().with_expr_planner(Arc::new(WrittenCastPlanner));
        let plan = plan_with_state(
            "SELECT DISTINCT ON (1) CAST(state AS VARCHAR), id FROM person ORDER BY 1, 2",
            state,
        )?;
        let distinct_on = distinct_on(&plan);
        let written_cast = |expr: &Expr| {
            matches!(
                expr,
                Expr::Alias(alias)
                    if alias.metadata.as_ref().is_some_and(|metadata| {
                        metadata.inner().contains_key(WRITTEN_CAST_KEY)
                    }) && matches!(alias.expr.as_ref(), Expr::Cast(_))
            )
        };
        assert!(written_cast(&distinct_on.on_expr[0]), "{distinct_on:?}");
        let sort_expr = distinct_on.sort_expr.expect("DISTINCT ON sorts");
        assert!(written_cast(&sort_expr[0].expr), "{sort_expr:?}");
        Ok(())
    }

    #[test]
    fn distinct_on_names_bind_function_and_cast_outputs() -> Result<()> {
        // `sqrt(age)` is the output column `sqrt`; `CAST(state AS ...)` the
        // output column `state`, which a bare name reaches ahead of the
        // input column of that name.
        let plan = logical_plan(
            "SELECT DISTINCT ON (sqrt) sqrt(age), id FROM person ORDER BY sqrt, id",
        )?;
        let node = distinct_on(&plan);
        assert!(
            matches!(node.on_expr[0].clone().unalias(), Expr::ScalarFunction(_)),
            "{node:?}"
        );

        let plan = logical_plan(
            "SELECT DISTINCT ON (state) CAST(state AS VARCHAR(1)), first_name \
             FROM person ORDER BY state, first_name",
        )?;
        let node = distinct_on(&plan);
        assert!(
            matches!(node.on_expr[0].clone().unalias(), Expr::Cast(_)),
            "{node:?}"
        );
        Ok(())
    }

    #[test]
    fn an_ambiguous_output_name_is_reported_for_its_clause() {
        let err = logical_plan(
            "SELECT DISTINCT ON (state) state AS x, first_name AS x FROM person \
             ORDER BY state, x",
        )
        .unwrap_err();
        assert_eq!(sqlstate(&err), Some("42702"), "{err}");
        assert!(
            err.to_string().contains("ORDER BY \"x\" is ambiguous"),
            "{err}"
        );

        let err = logical_plan(
            "SELECT DISTINCT ON (x) state AS x, first_name AS x FROM person",
        )
        .unwrap_err();
        assert_eq!(sqlstate(&err), Some("42702"), "{err}");
        assert!(
            err.to_string().contains("DISTINCT ON \"x\" is ambiguous"),
            "{err}"
        );
    }

    #[test]
    fn window_reference_inherits_partition_and_order() -> Result<()> {
        let plan = logical_plan(
            "SELECT sum(age) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) \
             FROM person WINDOW w AS (PARTITION BY state ORDER BY id)",
        )?;
        let calls = window_calls(&plan);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].params.partition_by, vec![person("state")]);
        assert_eq!(
            keys_of(&calls[0].params.order_by),
            vec![(person("id"), true, false)]
        );

        let plan = logical_plan(
            "SELECT sum(age) OVER w2 FROM person \
             WINDOW w AS (PARTITION BY state), w2 AS (w ORDER BY id)",
        )?;
        let calls = window_calls(&plan);
        assert_eq!(calls.len(), 1);
        assert_eq!(calls[0].params.partition_by, vec![person("state")]);
        assert_eq!(
            keys_of(&calls[0].params.order_by),
            vec![(person("id"), true, false)]
        );
        Ok(())
    }

    #[test]
    fn window_references_follow_postgresql_rules() {
        for (sql, code) in [
            (
                "SELECT sum(age) OVER (w PARTITION BY id) FROM person \
                 WINDOW w AS (PARTITION BY state)",
                "42P20",
            ),
            (
                "SELECT sum(age) OVER w2 FROM person \
                 WINDOW w AS (ORDER BY id), w2 AS (w ORDER BY age)",
                "42P20",
            ),
            (
                "SELECT sum(age) OVER (w) FROM person \
                 WINDOW w AS (ORDER BY id ROWS UNBOUNDED PRECEDING)",
                "42P20",
            ),
            (
                "SELECT sum(age) OVER w FROM person \
                 WINDOW w AS (ORDER BY id), w AS (ORDER BY age)",
                "42P20",
            ),
            (
                "SELECT sum(age) OVER x FROM person WINDOW w AS (ORDER BY id)",
                "42704",
            ),
            ("SELECT sum(age) OVER (x ORDER BY id) FROM person", "42704"),
            ("SELECT sum(age) OVER x FROM person", "42704"),
        ] {
            let err = logical_plan(sql).unwrap_err();
            assert_eq!(sqlstate(&err), Some(code), "{sql}: {err}");
        }
        // A window with a frame is still named whole.
        logical_plan(
            "SELECT sum(age) OVER w FROM person \
             WINDOW w AS (ORDER BY id ROWS UNBOUNDED PRECEDING)",
        )
        .unwrap();
    }

    #[test]
    fn qualified_wildcard_keeps_field_qualifiers() -> Result<()> {
        let plan = logical_plan("SELECT j1.* FROM public.j1, j2")?;
        let LogicalPlan::Projection(projection) = &plan else {
            panic!("a projection: {plan}");
        };
        let relation = TableReference::partial("public", "j1");
        assert_eq!(
            projection.expr,
            vec![
                Expr::Column(Column::new(Some(relation.clone()), "j1_id")),
                Expr::Column(Column::new(Some(relation), "j1_string")),
            ]
        );
        Ok(())
    }

    #[test]
    fn order_by_using_greater_than_is_desc_nulls_first() -> Result<()> {
        let plan = logical_plan("SELECT age FROM person ORDER BY age USING >")?;
        assert_eq!(sort_keys(&plan), vec![(person("age"), false, true)]);
        let plan = logical_plan("SELECT age FROM person ORDER BY age USING <")?;
        assert_eq!(sort_keys(&plan), vec![(person("age"), true, false)]);
        Ok(())
    }

    /// A `key VALUE value` member's key is a value expression, as SQL/JSON
    /// defines it. OraDB parses `k VALUE v` as a named argument, and its key
    /// still reads the column `k`, not the text of the name.
    #[test]
    fn a_named_member_key_reads_its_column() -> Result<()> {
        let context = MockContextProvider {
            state: sql_json_state(),
        };
        let mut statements = DFParser::parse_sql_with_dialect(
            "SELECT JSON_OBJECTAGG(\"first_name\" VALUE age) FROM person",
            &OracleDialect {},
        )?;
        let statement = statements.pop_front().expect("one statement");
        let plan = SqlToRel::new(&context).statement_to_plan(statement)?;
        let shown = format!("{plan}");
        assert!(shown.contains("person.first_name"), "{shown}");
        assert!(!shown.contains("Utf8(\"first_name\")"), "{shown}");
        Ok(())
    }

    #[test]
    fn sql_json_aggregates_carry_their_null_policy_and_filter() -> Result<()> {
        let plan = plan_with_state(
            "SELECT JSON_OBJECTAGG(first_name : age), \
             JSON_OBJECTAGG(first_name : age ABSENT ON NULL) FILTER (WHERE age > 1), \
             JSON_ARRAYAGG(age) FROM person",
            sql_json_state(),
        )?;
        let mut calls: Vec<AggregateFunction> = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Aggregate(aggregate) = node {
                for expr in &aggregate.aggr_expr {
                    if let Expr::AggregateFunction(call) = expr.clone().unalias() {
                        calls.push(call);
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let shapes: Vec<(&str, Vec<Expr>, bool)> = calls
            .iter()
            .map(|call| {
                // The clause arguments follow the rendered members.
                let members = if call.func.name() == "json_objectagg" {
                    2
                } else {
                    1
                };
                (
                    call.func.name(),
                    call.params.args[members..].to_vec(),
                    call.params.filter.is_some(),
                )
            })
            .collect();
        assert_eq!(
            shapes,
            vec![
                // NULL ON NULL is JSON_OBJECTAGG's default.
                ("json_objectagg", vec![lit(false), lit(false)], false),
                ("json_objectagg", vec![lit(false), lit(true)], true),
                // ABSENT ON NULL is JSON_ARRAYAGG's default.
                ("json_arrayagg", vec![lit(true)], false),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_sql_json_aggregate_with_over_is_a_window_call() -> Result<()> {
        let plan = plan_with_state(
            "SELECT JSON_ARRAYAGG(age) OVER (PARTITION BY state) FROM person",
            sql_json_state(),
        )?;
        let calls = window_calls(&plan);
        assert_eq!(calls.len(), 1);
        assert!(matches!(
            &calls[0].fun,
            WindowFunctionDefinition::AggregateUDF(aggregate)
                if aggregate.name() == "json_arrayagg"
        ));
        assert_eq!(calls[0].params.partition_by, vec![person("state")]);

        let err = plan_with_state(
            "SELECT JSON_ARRAYAGG(age ORDER BY id) OVER () FROM person",
            sql_json_state(),
        )
        .unwrap_err();
        assert_eq!(sqlstate(&err), Some("0A000"), "{err}");
        Ok(())
    }

    #[test]
    fn ordered_set_direct_arguments_use_only_grouped_columns() {
        let state = || {
            MockSessionState::default()
                .with_aggregate_function(percentile_cont_udaf())
                .with_aggregate_function(count_udaf())
                .with_aggregate_function(sum_udaf())
        };
        for sql in [
            "SELECT percentile_cont(salary) WITHIN GROUP (ORDER BY age) \
             FROM person GROUP BY state",
            "SELECT percentile_cont(salary) WITHIN GROUP (ORDER BY age) FROM person",
        ] {
            let err = plan_with_state(sql, state()).unwrap_err();
            assert_eq!(sqlstate(&err), Some("42803"), "{sql}: {err}");
            assert!(
                err.to_string().contains(
                    "column \"person.salary\" must appear in the GROUP BY clause"
                ),
                "{sql}: {err}"
            );
        }
        for sql in [
            "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY age) \
             FROM person GROUP BY state",
            "SELECT percentile_cont(salary) WITHIN GROUP (ORDER BY age) \
             FROM person GROUP BY salary",
        ] {
            plan_with_state(sql, state()).unwrap();
        }
    }
}

/// What the planner records about how a query was written, and the host
/// hooks it asks while planning: definitions planned to be printed back keep
/// INTERSECT/EXCEPT, sublink kinds and LATERAL; every plan keeps window
/// references, USING operators, the written GROUP BY () and LIKE options.
mod planner_recorded_facts {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::metadata::FieldMetadata;
    use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
    use datafusion_common::{
        Column, DFSchema, DataFusionError, DataFusionSqlStateError, Result, ScalarValue,
        TableReference,
    };
    use datafusion_expr::expr::{
        ARRAY_SUBLINK, SUBLINK_METADATA_KEY, WindowFunction, WindowReference,
    };
    use datafusion_expr::logical_plan::{SetOperation, SetOperationKind};
    use datafusion_expr::expr::SortComparison;
    use datafusion_expr::{
        AggregateUDF, DdlStatement, Distinct, Expr, LogicalPlan, ScalarUDF, SortExpr,
        TableSource, WindowUDF,
    };
    use datafusion_functions_aggregate::array_agg::array_agg_udaf;
    use datafusion_functions_aggregate::count::count_udaf;
    use datafusion_functions_aggregate::min_max::max_udaf;
    use datafusion_functions_aggregate::percentile_cont::percentile_cont_udaf;
    use datafusion_sql::definition_plan::{WindowClause, as_definition_node};
    use datafusion_sql::parser::DFParser;
    use datafusion_sql::planner::{
        ContextProvider, CreateTableLikeOptions, CreateTableLikeSource, ExprPlanner,
        OrderingOperator, SqlToRel, TypePlanner,
    };
    use datafusion_sql::row_sublink::{RowComparison, RowMember, RowSublink};
    use sqlparser::dialect::PostgreSqlDialect;

    use super::{logical_plan, make_udf};
    use crate::common::{MockContextProvider, MockSessionState};

    /// Field metadata the host below puts on an untyped literal it resolves.
    const RESOLVED_KEY: &str = "test.resolved_unknown";

    /// A host over the mock provider that answers the hooks these tests ask
    /// about: `~<~` and `~>~` order text as its pattern operator family's
    /// less-than and greater-than, a select list that resolves its untyped
    /// values marks each untyped string literal, and a LIKE source reports
    /// the compression option it was asked for.
    struct Host {
        inner: MockContextProvider,
    }

    fn resolve_unknown(expr: Expr) -> Expr {
        match expr {
            Expr::Alias(mut alias) => {
                alias.expr = Box::new(resolve_unknown(*alias.expr));
                Expr::Alias(alias)
            }
            Expr::Literal(value @ ScalarValue::Utf8(Some(_)), None) => Expr::Literal(
                value,
                Some(FieldMetadata::from(HashMap::from([(
                    RESOLVED_KEY.to_string(),
                    "text".to_string(),
                )]))),
            ),
            other => other,
        }
    }

    impl ContextProvider for Host {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            self.inner.get_table_source(name)
        }

        fn get_create_table_like_source(
            &self,
            name: TableReference,
            options: CreateTableLikeOptions,
        ) -> Result<CreateTableLikeSource> {
            let mut source = self.inner.get_create_table_like_source(name, options)?;
            let fields = source
                .schema
                .fields()
                .iter()
                .map(|field| {
                    let mut metadata = field.metadata().clone();
                    metadata.insert(
                        "like.compression".to_string(),
                        options.compression.to_string(),
                    );
                    Arc::new(field.as_ref().clone().with_metadata(metadata))
                })
                .collect::<Vec<_>>();
            source.schema = Arc::new(Schema::new(fields));
            Ok(source)
        }

        fn ordering_operator(
            &self,
            operator: &str,
            _operand: &Expr,
            _schema: &DFSchema,
        ) -> Result<Option<OrderingOperator>> {
            Ok(match operator {
                "<" | "~<~" => Some(OrderingOperator {
                    ascending: true,
                    default_for_type: operator == "<",
                    operator_oid: None,
                    comparison: SortComparison::Native,
                }),
                ">" | "~>~" => Some(OrderingOperator {
                    ascending: false,
                    default_for_type: operator == ">",
                    operator_oid: None,
                    comparison: SortComparison::Native,
                }),
                _ => None,
            })
        }

        fn plan_target_list(
            &self,
            select_exprs: Vec<Expr>,
            _schema: &DFSchema,
            resolve_unknowns: bool,
        ) -> Result<Vec<Expr>> {
            if !resolve_unknowns {
                return Ok(select_exprs);
            }
            Ok(select_exprs.into_iter().map(resolve_unknown).collect())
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

    fn parse_and_plan(context: &dyn ContextProvider, sql: &str) -> Result<LogicalPlan> {
        let planner = SqlToRel::new(context);
        let mut statements =
            DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
        let statement = statements.pop_front().expect("one statement");
        planner.statement_to_plan(statement)
    }

    fn plan_in(sql: &str, state: MockSessionState) -> Result<LogicalPlan> {
        parse_and_plan(&MockContextProvider { state }, sql)
    }

    fn plan_with_host(sql: &str) -> Result<LogicalPlan> {
        let host = Host {
            inner: MockContextProvider {
                state: MockSessionState::default(),
            },
        };
        parse_and_plan(&host, sql)
    }

    /// Plans a row constructor as a call of a mock `row` function, the way a
    /// host's struct planner builds one, for the `(id, age)` of `person`.
    #[derive(Debug)]
    struct RowLiteralPlanner;

    impl ExprPlanner for RowLiteralPlanner {
        fn plan_struct_literal(
            &self,
            args: Vec<Expr>,
            _is_named_struct: bool,
        ) -> Result<datafusion_sql::planner::PlannerResult<Vec<Expr>>> {
            let row = make_udf(
                "row",
                vec![DataType::UInt32, DataType::Int32],
                DataType::Struct(
                    vec![
                        Field::new("c0", DataType::UInt32, true),
                        Field::new("c1", DataType::Int32, true),
                    ]
                    .into(),
                ),
            );
            Ok(datafusion_sql::planner::PlannerResult::Planned(
                Expr::ScalarFunction(datafusion_expr::expr::ScalarFunction::new_udf(
                    Arc::new(row),
                    args,
                )),
            ))
        }
    }

    fn definition_state() -> MockSessionState {
        let mut state = MockSessionState::default()
            .with_aggregate_function(array_agg_udaf())
            .with_aggregate_function(count_udaf())
            .with_expr_planner(Arc::new(RowLiteralPlanner));
        state.plans_definitions_as_written = true;
        state
    }

    fn sql_state_error(err: &DataFusionError) -> Option<&DataFusionSqlStateError> {
        match err.find_root() {
            DataFusionError::External(external) => {
                external.downcast_ref::<DataFusionSqlStateError>()
            }
            _ => None,
        }
    }

    /// Every expression of `plan` and of the plans nested in it, in plan
    /// order, each with every expression nested in it.
    fn all_exprs(plan: &LogicalPlan) -> Vec<Expr> {
        let mut found = vec![];
        plan.apply_with_subqueries(|node| {
            node.apply_expressions(|expr| {
                expr.apply(|nested| {
                    found.push(nested.clone());
                    Ok(TreeNodeRecursion::Continue)
                })
            })?;
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        found
    }

    fn sublink_kinds(plan: &LogicalPlan) -> Vec<String> {
        all_exprs(plan)
            .into_iter()
            .filter_map(|expr| match expr {
                Expr::Alias(alias) => alias
                    .metadata
                    .as_ref()
                    .and_then(|metadata| metadata.inner().get(SUBLINK_METADATA_KEY))
                    .cloned(),
                _ => None,
            })
            .collect()
    }

    fn has_subquery_node(plan: &LogicalPlan) -> bool {
        plan.exists(|node| Ok(matches!(node, LogicalPlan::Subquery(_))))
            .expect("walking the plan cannot fail")
    }

    fn top_sort(plan: &LogicalPlan) -> Vec<SortExpr> {
        let mut found = None;
        plan.apply(|node| {
            if let LogicalPlan::Sort(sort) = node {
                found = Some(sort.expr.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        found.expect("a sort node")
    }

    fn window_calls(plan: &LogicalPlan) -> Vec<WindowFunction> {
        let mut calls = vec![];
        plan.apply(|node| {
            if let LogicalPlan::Window(window) = node {
                for expr in &window.window_expr {
                    if let Expr::WindowFunction(call) = expr.clone().unalias() {
                        calls.push(*call);
                    }
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .expect("walking the plan cannot fail");
        calls
    }

    #[test]
    fn intersect_and_except_plan_as_set_operation_nodes() -> Result<()> {
        for (sql, op, all) in [
            (
                "SELECT id FROM person INTERSECT SELECT id FROM person",
                SetOperationKind::Intersect,
                false,
            ),
            (
                "SELECT id FROM person INTERSECT ALL SELECT id FROM person",
                SetOperationKind::Intersect,
                true,
            ),
            (
                "SELECT id FROM person EXCEPT SELECT id FROM person",
                SetOperationKind::Except,
                false,
            ),
            (
                "SELECT id FROM person EXCEPT ALL SELECT id FROM person",
                SetOperationKind::Except,
                true,
            ),
        ] {
            let plan = plan_in(sql, definition_state())?;
            let node = as_definition_node::<SetOperation>(&plan)
                .unwrap_or_else(|| panic!("{sql}: a set operation node, not {plan}"));
            assert_eq!((node.op, node.all), (op, all), "{sql}");
            assert_eq!(node.left().schema().fields().len(), 1, "{sql}");
            assert_eq!(node.right().schema().fields().len(), 1, "{sql}");
        }
        // Planned to run, the operation is the join that computes it.
        let plan = logical_plan("SELECT id FROM person INTERSECT SELECT id FROM person")?;
        assert!(
            as_definition_node::<SetOperation>(&plan).is_none(),
            "{plan}"
        );
        Ok(())
    }

    #[test]
    fn intersect_and_except_all_by_name_keep_their_multiplicity() -> Result<()> {
        for (op, kind) in [
            ("INTERSECT", SetOperationKind::Intersect),
            ("EXCEPT", SetOperationKind::Except),
        ] {
            let sql = format!(
                "SELECT id, age FROM person {op} ALL BY NAME SELECT age, id FROM person"
            );
            let plan = plan_in(&sql, definition_state())?;
            let node = as_definition_node::<SetOperation>(&plan)
                .unwrap_or_else(|| panic!("{sql}: a set operation node, not {plan}"));
            assert_eq!((node.op, node.all), (kind, true), "{sql}");
            for input in [node.left(), node.right()] {
                let names = input
                    .schema()
                    .fields()
                    .iter()
                    .map(|field| field.name().as_str())
                    .collect::<Vec<_>>();
                assert_eq!(names, ["id", "age"], "{sql}");
            }
            let mismatched = format!(
                "SELECT id, age FROM person {op} BY NAME SELECT id, state FROM person"
            );
            let error = plan_in(&mismatched, definition_state()).unwrap_err();
            assert!(error.to_string().contains("BY NAME"), "{error}");
        }
        Ok(())
    }

    #[test]
    fn window_reference_is_recorded_for_named_and_refined_windows() -> Result<()> {
        let plan = logical_plan(
            "SELECT sum(age) OVER w, \
             sum(age) OVER (w ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), \
             sum(age) OVER (PARTITION BY state) \
             FROM person WINDOW w AS (PARTITION BY state ORDER BY id)",
        )?;
        let mut references = window_calls(&plan)
            .into_iter()
            .map(|call| call.params.window_reference)
            .collect::<Vec<_>>();
        references.sort_by(|left, right| {
            left.partial_cmp(right).expect("references are ordered")
        });
        assert_eq!(
            references,
            vec![
                None,
                Some(WindowReference::Named("w".to_string())),
                Some(WindowReference::Refines("w".to_string())),
            ]
        );
        Ok(())
    }

    #[test]
    fn a_plan_made_to_be_printed_keeps_every_window_the_clause_defines() -> Result<()> {
        let sql = "SELECT count(age) OVER (w ORDER BY id) FROM person \
                   WINDOW w AS (PARTITION BY state), \
                   w2 AS (w ORDER BY age ROWS BETWEEN 1 PRECEDING AND CURRENT ROW), \
                   unused AS (ORDER BY age)";
        let window_clauses = |plan: &LogicalPlan| {
            let mut clauses = vec![];
            plan.apply(|node| {
                if let Some(clause) = as_definition_node::<WindowClause>(node) {
                    clauses.push(clause.clone());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .expect("walking the plan cannot fail");
            clauses
        };
        let plan = plan_in(sql, definition_state())?;
        let [clause] =
            window_clauses(&plan)
                .try_into()
                .unwrap_or_else(|clauses: Vec<_>| {
                    panic!("one WINDOW clause, not {}: {plan}", clauses.len())
                });
        let windows = clause
            .windows
            .iter()
            .map(|window| {
                (
                    window.name.as_str(),
                    window.base.as_deref(),
                    window.partition_by.len(),
                    window.order_by.len(),
                    window.order_copied,
                    window.frame.is_some(),
                )
            })
            .collect::<Vec<_>>();
        assert_eq!(
            windows,
            vec![
                ("w", None, 1, 0, false, false),
                ("w2", Some("w"), 1, 1, false, true),
                ("unused", None, 0, 1, false, false),
            ]
        );
        // Planned to run, the calls hold the windows they run over.
        assert!(window_clauses(&logical_plan(sql)?).is_empty());
        Ok(())
    }

    #[test]
    fn an_unused_window_reads_the_grouped_rows() {
        let error = logical_plan(
            "SELECT state FROM person GROUP BY state WINDOW w AS (ORDER BY age)",
        )
        .expect_err("an ungrouped column in an unused window");
        assert!(error.to_string().contains("age"), "{error}");
        logical_plan(
            "SELECT state FROM person GROUP BY state WINDOW w AS (ORDER BY max(age))",
        )
        .expect("an aggregate in an unused window");
    }

    #[test]
    fn order_by_using_takes_the_operator_btree_strategy() -> Result<()> {
        let plan = plan_with_host(
            "SELECT first_name FROM person ORDER BY first_name USING ~>~",
        )?;
        let keys = top_sort(&plan);
        assert_eq!(keys.len(), 1);
        assert_eq!(
            (
                keys[0].asc,
                keys[0].nulls_first,
                keys[0].using.as_ref().map(|op| op.name.as_str()),
            ),
            (false, true, Some("~>~"))
        );

        let plan = plan_with_host(
            "SELECT first_name FROM person ORDER BY first_name USING ~<~",
        )?;
        let keys = top_sort(&plan);
        assert_eq!(
            (
                keys[0].asc,
                keys[0].nulls_first,
                keys[0].using.as_ref().map(|op| op.name.as_str()),
            ),
            (true, false, Some("~<~"))
        );

        // The type's own `<` and `>` are ASC and DESC.
        let plan = plan_with_host("SELECT age FROM person ORDER BY age USING >")?;
        let keys = top_sort(&plan);
        assert_eq!(
            (
                keys[0].asc,
                keys[0].nulls_first,
                keys[0].using.as_ref().map(|op| op.name.as_str()),
            ),
            (false, true, None)
        );

        let err =
            plan_with_host("SELECT first_name FROM person ORDER BY first_name USING ~~")
                .unwrap_err();
        let state = sql_state_error(&err).expect("a SQLSTATE error");
        assert_eq!(state.sqlstate, "42809");
        assert_eq!(
            state.message,
            "operator ~~ is not a valid ordering operator"
        );
        assert_eq!(
            state.hint.as_deref(),
            Some(
                "Ordering operators must be \"<\" or \">\" members of btree operator families."
            )
        );
        Ok(())
    }

    #[test]
    fn array_sublinks_record_their_kind() -> Result<()> {
        let array = "SELECT ARRAY(SELECT age FROM person)";
        assert_eq!(
            sublink_kinds(&plan_in(array, definition_state())?),
            vec![ARRAY_SUBLINK.to_string()]
        );
        // A plan to run carries no mark.
        let state = MockSessionState::default().with_aggregate_function(array_agg_udaf());
        assert!(sublink_kinds(&plan_in(array, state)?).is_empty());
        Ok(())
    }

    fn row_state() -> MockSessionState {
        MockSessionState::default()
            .with_aggregate_function(max_udaf())
            .with_expr_planner(Arc::new(RowLiteralPlanner))
    }

    fn refusal(sql: &str) -> (String, String) {
        let error = plan_in(sql, row_state()).unwrap_err();
        let state = sql_state_error(&error).expect("a SQLSTATE error");
        (state.sqlstate.clone(), state.message.clone())
    }

    /// A definition keeps a row compared with a sub-select, each member as
    /// its operator reads it, and a plan to run has the subquery instead.
    #[test]
    fn a_definition_keeps_a_row_compared_with_a_sub_select() -> Result<()> {
        for (written, comparison, operator) in [
            ("IN", RowComparison::Any, "="),
            ("= ANY", RowComparison::Any, "="),
            ("<> ALL", RowComparison::All, "<>"),
            ("<", RowComparison::One, "<"),
        ] {
            let sql = format!(
                "SELECT id FROM person WHERE (id, age) {written} (SELECT id, age FROM person)"
            );
            let kept = all_exprs(&plan_in(&sql, definition_state())?);
            let calls = kept.iter().filter_map(RowSublink::of).collect::<Vec<_>>();
            let [call] = calls.as_slice() else {
                panic!("{sql}: one comparison, not {calls:?}");
            };
            assert_eq!(call.comparison, comparison, "{sql}");
            assert_eq!(call.operator.to_string(), operator, "{sql}");
            assert_eq!(call.query.subquery.schema().fields().len(), 2, "{sql}");
            let members = call
                .members
                .iter()
                .map(|member| match member {
                    RowMember::Compared(Expr::BinaryExpr(compared)) => {
                        assert!(matches!(*compared.right, Expr::QuantifiedOperand(_)));
                        compared.left.to_string()
                    }
                    other => panic!("{sql}: a member compared by an operator, not {other:?}"),
                })
                .collect::<Vec<_>>();
            assert_eq!(members, ["person.id", "person.age"], "{sql}");
        }
        let executed = plan_in(
            "SELECT (id, age) IN (SELECT id, age FROM person) FROM person",
            row_state(),
        )?;
        let executed = all_exprs(&executed);
        assert!(executed.iter().all(|expr| RowSublink::of(expr).is_none()));
        assert!(executed.iter().any(|expr| matches!(expr, Expr::Exists(_))));
        Ok(())
    }

    /// The members of a row are expressions of the query level that writes
    /// it: the sub-select's subquery reads what the level's aggregation makes
    /// of them.
    #[test]
    fn a_row_compared_with_a_sub_select_reads_the_groups_of_its_level() -> Result<()> {
        let row = "(id, max(age)) IN (SELECT id, age FROM person)";
        for sql in [
            format!("SELECT {row} FROM person GROUP BY id"),
            format!("SELECT id FROM person GROUP BY id HAVING {row}"),
            format!("SELECT id FROM person GROUP BY id ORDER BY {row}"),
        ] {
            let exprs = all_exprs(&plan_in(&sql, row_state())?);
            assert!(exprs.iter().all(|expr| RowSublink::of(expr).is_none()));
            let aggregates = exprs
                .iter()
                .filter(|expr| matches!(expr, Expr::AggregateFunction(_)))
                .count();
            assert_eq!(aggregates, 1, "{sql}");
            assert!(
                exprs.iter().any(|expr| matches!(
                    expr,
                    Expr::OuterReferenceColumn(_, column)
                        if column.name == "max(person.age)"
                )),
                "{sql}"
            );
        }
        assert_eq!(
            refusal(&format!("SELECT id FROM person WHERE {row}")),
            (
                "42803".to_string(),
                "aggregate functions are not allowed in WHERE".to_string()
            )
        );
        assert_eq!(
            refusal(
                "SELECT (id, age) IN (SELECT id, age FROM person) FROM person GROUP BY id"
            )
            .0,
            "42803"
        );
        assert_eq!(
            refusal(
                "SELECT id, (SELECT p.age FROM person AS p WHERE p.id = person.age) FROM \
                 person GROUP BY id"
            ),
            (
                "42803".to_string(),
                "subquery uses ungrouped column \"person.age\" from outer query"
                    .to_string()
            )
        );
        Ok(())
    }

    /// A sort key whose subquery reads a column the select list does not
    /// output finds it beside the output, and one that repeats a select item
    /// is that item's column.
    #[test]
    fn a_sort_key_finds_what_its_subquery_reads() -> Result<()> {
        let sort = |sql: &str| -> Result<(LogicalPlan, LogicalPlan)> {
            let plan = plan_in(sql, row_state())?;
            let mut sort = None;
            plan.apply(|node| {
                if matches!(node, LogicalPlan::Sort(_)) {
                    sort = Some(node.clone());
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            Ok((plan, sort.expect("a sort")))
        };
        let (plan, sorted) = sort(
            "SELECT id FROM person ORDER BY (SELECT p.age FROM person AS p WHERE p.id = \
             person.age)",
        )?;
        let read = Column::new(Some("person"), "age");
        assert!(sorted.schema().has_column(&read));
        assert_eq!(plan.schema().fields().len(), 1);
        for item in ["age + 1", "(id, age) IN (SELECT id, age FROM person)"] {
            let (plan, sorted) =
                sort(&format!("SELECT DISTINCT {item} FROM person ORDER BY {item}"))?;
            let LogicalPlan::Sort(sorted) = sorted else {
                panic!("{item}: a sort");
            };
            assert!(matches!(sorted.expr[0].expr, Expr::Column(_)), "{item}");
            assert_eq!(plan.schema().fields().len(), 1);
        }
        Ok(())
    }

    #[test]
    fn lateral_derived_and_function_items_are_marked() -> Result<()> {
        let derived = "SELECT l.one FROM person p, LATERAL (SELECT 1 AS one) l";
        assert!(has_subquery_node(&plan_in(derived, definition_state())?));
        assert!(!has_subquery_node(&logical_plan(derived)?));

        let row_stream = || {
            Arc::new(make_udf(
                "row_stream",
                vec![DataType::Int64],
                DataType::new_list(
                    DataType::Struct(
                        vec![Field::new("id", DataType::Int32, false)].into(),
                    ),
                    false,
                ),
            ))
        };
        let function = "SELECT r.id FROM person, LATERAL row_stream(1) AS r";
        let mut state = definition_state();
        state.row_stream_function = Some(row_stream());
        assert!(has_subquery_node(&plan_in(function, state)?));
        let mut state = MockSessionState::default();
        state.row_stream_function = Some(row_stream());
        assert!(!has_subquery_node(&plan_in(function, state)?));
        Ok(())
    }

    /// `GROUP BY ()` makes the whole input one group, which exists even when
    /// the input is empty, so the query plans as an aggregate with no
    /// grouping column.
    #[test]
    fn group_by_empty_set_groups_the_whole_input() -> Result<()> {
        let plan = logical_plan("SELECT 1 FROM person GROUP BY ()")?;
        let grouped = plan
            .exists(|node| {
                Ok(matches!(
                    node,
                    LogicalPlan::Aggregate(aggregate) if aggregate.group_expr.is_empty()
                ))
            })
            .expect("walking the plan cannot fail");
        assert!(grouped, "{plan}");
        Ok(())
    }

    #[test]
    fn ordered_set_direct_argument_error_carries_detail() {
        let state = MockSessionState::default()
            .with_aggregate_function(percentile_cont_udaf())
            .with_aggregate_function(count_udaf());
        let err = plan_in(
            "SELECT percentile_cont(salary) WITHIN GROUP (ORDER BY age) \
             FROM person GROUP BY state",
            state,
        )
        .unwrap_err();
        let state = sql_state_error(&err).expect("a SQLSTATE error");
        assert_eq!(state.sqlstate, "42803");
        assert_eq!(
            state.detail.as_deref(),
            Some(
                "Direct arguments of an ordered-set aggregate must use only grouped columns."
            )
        );
    }

    /// PostgreSQL has no `trim` function: TRIM without a side is BOTH.
    #[test]
    fn trim_without_a_side_plans_btrim() -> Result<()> {
        let state = MockSessionState::default().with_scalar_function(Arc::new(make_udf(
            "btrim",
            vec![DataType::Utf8],
            DataType::Utf8,
        )));
        let plan = plan_in("SELECT TRIM(first_name) FROM person", state)?;
        let LogicalPlan::Projection(projection) = &plan else {
            panic!("a projection: {plan}");
        };
        let Expr::ScalarFunction(call) = projection.expr[0].clone().unalias() else {
            panic!("a function call: {}", projection.expr[0]);
        };
        assert_eq!(call.name(), "btrim");
        Ok(())
    }

    #[test]
    fn including_compression_is_its_own_like_option() -> Result<()> {
        for (sql, compression, storage) in [
            (
                "CREATE TABLE copied (LIKE like_left INCLUDING COMPRESSION)",
                "true",
                "false",
            ),
            (
                "CREATE TABLE copied (LIKE like_left INCLUDING STORAGE)",
                "false",
                "true",
            ),
            (
                "CREATE TABLE copied (LIKE like_left INCLUDING ALL EXCLUDING COMPRESSION)",
                "false",
                "true",
            ),
        ] {
            let LogicalPlan::Ddl(DdlStatement::CreateMemoryTable(table)) =
                plan_with_host(sql)?
            else {
                panic!("{sql}: a CreateMemoryTable plan");
            };
            let schema = table.input.schema();
            let metadata = schema.field(0).metadata();
            assert_eq!(
                (
                    metadata.get("like.compression").map(String::as_str),
                    metadata.get("like.storage").map(String::as_str),
                ),
                (Some(compression), Some(storage)),
                "{sql}"
            );
        }
        Ok(())
    }

    /// An output name DISTINCT ON reads is the output column, even when an
    /// input column of the derived table it reads has the same name.
    #[test]
    fn distinct_on_output_alias_over_unaliased_derived_table_binds_the_output()
    -> Result<()> {
        let plan = logical_plan(
            "SELECT DISTINCT ON (a) a + 1 AS a FROM (SELECT 1 AS a) ORDER BY a",
        )?;
        let mut on_expr = None;
        plan.apply(|node| {
            if let LogicalPlan::Distinct(Distinct::On(distinct_on)) = node {
                on_expr = Some(distinct_on.on_expr.clone());
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        let on_expr = on_expr.expect("a DISTINCT ON node");
        assert!(
            matches!(on_expr.as_slice(), [Expr::BinaryExpr(_)]),
            "DISTINCT ON reads {on_expr:?}"
        );
        Ok(())
    }

    /// A select list resolves its untyped values except as an input of a
    /// set operation or the source of INSERT ... SELECT; a derived table and
    /// a WITH item inside either resolve their own.
    #[test]
    fn target_list_unknowns_resolve_only_where_postgresql_resolves_them() -> Result<()> {
        let resolved = |plan: &LogicalPlan| {
            all_exprs(plan)
                .into_iter()
                .filter(|expr| {
                    matches!(
                        expr,
                        Expr::Literal(_, Some(metadata))
                            if metadata.inner().contains_key(RESOLVED_KEY)
                    )
                })
                .count()
        };
        assert_eq!(resolved(&plan_with_host("SELECT 'x' AS c")?), 1);
        assert_eq!(
            resolved(&plan_with_host("SELECT * FROM (SELECT 'x' AS c) s")?),
            1
        );
        assert_eq!(resolved(&plan_with_host("SELECT 'a' UNION SELECT 'b'")?), 0);
        assert_eq!(
            resolved(&plan_with_host(
                "SELECT * FROM (SELECT 'a' AS c UNION SELECT 'b') s"
            )?),
            0
        );
        assert_eq!(
            resolved(&plan_with_host(
                "SELECT c FROM (SELECT 'x' AS c) s UNION SELECT 'b'"
            )?),
            1
        );
        assert_eq!(
            resolved(&plan_with_host(
                "INSERT INTO person (id, first_name, last_name) SELECT 1, 'x', 'y'"
            )?),
            0
        );
        assert_eq!(
            resolved(&plan_with_host(
                "INSERT INTO person (id, first_name, last_name) \
                 WITH w AS (SELECT 'x' AS x) SELECT 1, x, 'y' FROM w"
            )?),
            1
        );
        Ok(())
    }
}

/// A DISTINCT ON sort key written as a select-list expression reads that
/// expression below the select list, whatever name the select list gives
/// it: the aggregate's own name, an alias, or another aggregate's name.
#[test]
fn distinct_on_sort_keys_read_select_expressions_under_any_output_name() {
    for (sql, key) in [
        (
            "SELECT DISTINCT ON (state) state, count(*) AS n FROM person \
             GROUP BY state ORDER BY state, count(*) DESC",
            "count(*) DESC NULLS FIRST",
        ),
        (
            "SELECT DISTINCT ON (state) state, sum(age) FROM person \
             GROUP BY state ORDER BY state, sum(age) DESC",
            "sum(person.age) DESC NULLS FIRST",
        ),
    ] {
        let plan = logical_plan(sql).unwrap().display_indent().to_string();
        assert!(
            plan.contains(&format!("sort_expr=[[person.state ASC NULLS LAST, {key}]]")),
            "{sql}: {plan}"
        );
    }
}
