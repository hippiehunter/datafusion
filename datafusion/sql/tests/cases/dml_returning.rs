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

//! A DML statement's RETURNING list is planned with the statement: the
//! target's row, the joined relations, and PostgreSQL 18's before and after
//! rows (`old`, `new`, or the names `RETURNING WITH (OLD AS o, NEW AS n)`
//! gives) are in its scope, a bare or target-qualified column reads the row
//! the statement leaves (the old row for DELETE, for MERGE the row the
//! action left), the result is labelled as PostgreSQL labels it, repeats
//! included, and every expression reads a column of the row the executor
//! evaluates it over.

use std::any::Any;
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DataFusionError, DataFusionSqlStateError, Result, SchemaError,
    TableReference, internal_err,
};
use datafusion_expr::dml::ReturningContext;
use datafusion_expr::{
    ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Volatility,
};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ParserOptions, SqlToRel};
use sqlparser::dialect::PostgreSqlDialect;

use crate::{MockContextProvider, MockSessionState};

/// `merge_action()`, which the planner binds and never runs.
#[derive(Debug, PartialEq, Eq, Hash)]
struct MergeAction {
    signature: Signature,
}

impl ScalarUDFImpl for MergeAction {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "merge_action"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _: &[DataType]) -> Result<DataType> {
        Ok(DataType::Utf8)
    }

    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("planning tests never evaluate merge_action()")
    }
}

fn plan(sql: &str) -> Result<LogicalPlan> {
    let state = MockSessionState::default().with_scalar_function(Arc::new(
        ScalarUDF::new_from_impl(MergeAction {
            signature: Signature::nullary(Volatility::Volatile),
        }),
    ));
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?;
    planner.statement_to_plan(statements.pop_front().expect("one statement"))
}

/// The RETURNING list of a planned write: its labels, expressions, context
/// and output schema.
struct Returning {
    labels: Vec<String>,
    exprs: Vec<Expr>,
    context: Option<ReturningContext>,
    eval_schema: Arc<DFSchema>,
    output: Arc<DFSchema>,
}

fn returning(sql: &str) -> Returning {
    match plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}")) {
        LogicalPlan::Dml(dml) => Returning {
            labels: dml.returning_columns.clone().expect("RETURNING labels"),
            exprs: dml.returning_exprs.clone().expect("RETURNING expressions"),
            context: dml.returning_context.clone(),
            eval_schema: dml.returning_eval_schema().expect("evaluation row"),
            output: Arc::clone(&dml.output_schema),
        },
        LogicalPlan::Merge(merge) => {
            let context = merge.returning_context.clone().expect("MERGE context");
            Returning {
                labels: merge.returning_columns.clone().expect("RETURNING labels"),
                exprs: merge.returning_exprs.clone().expect("RETURNING expressions"),
                eval_schema: Arc::clone(context.eval_schema()),
                context: Some(context),
                output: Arc::clone(&merge.output_schema),
            }
        }
        other => panic!("{sql} planned as {other}"),
    }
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

/// Every column an expression reads, outer references of its subqueries
/// included.
fn reads(expr: &Expr) -> Vec<Column> {
    let mut columns = Vec::new();
    expr.apply(|node| {
        match node {
            Expr::Column(column) => columns.push(column.clone()),
            other => {
                if let Some(subquery) = other.subquery() {
                    for outer in &subquery.outer_ref_columns {
                        if let Expr::OuterReferenceColumn(_, column) = outer {
                            columns.push(column.clone());
                        }
                    }
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .unwrap();
    columns
}

/// Each expression reads columns of the evaluation row only, and the output
/// names each result column once.
fn assert_evaluable(returning: &Returning, sql: &str) {
    for expr in &returning.exprs {
        for column in reads(expr) {
            assert!(
                returning.eval_schema.index_of_column(&column).is_ok(),
                "{sql}: {expr} reads {column}, which the evaluation row {:?} lacks",
                returning.eval_schema
            );
        }
    }
    returning.output.check_names().unwrap();
    assert_eq!(returning.output.fields().len(), returning.labels.len(), "{sql}");
}

/// The qualifier of the one column `expr` reads.
fn read_qualifier(expr: &Expr) -> Option<String> {
    let columns = reads(expr);
    assert_eq!(columns.len(), 1, "{expr} reads one column");
    columns[0].relation.as_ref().map(|relation| relation.table().to_string())
}

#[test]
fn update_reads_old_new_and_bare_target_columns() {
    let sql = "UPDATE j1 SET j1_string = 'x' WHERE j1_id = 1 \
               RETURNING old.j1_string, new.j1_string, j1_string, j1.j1_string, old.*, new.*";
    let planned = returning(sql);
    assert!(matches!(planned.context, Some(ReturningContext::DualImage { .. })));
    assert_eq!(
        planned.labels,
        [
            "j1_string",
            "j1_string",
            "j1_string",
            "j1_string",
            "j1_id",
            "j1_string",
            "j1_id",
            "j1_string"
        ]
    );
    assert_evaluable(&planned, sql);
    let qualifiers = planned.exprs.iter().map(read_qualifier).collect::<Vec<_>>();
    assert_eq!(
        qualifiers,
        ["old", "new", "new", "new", "old", "old", "new", "new"].map(|q| Some(q.to_string()))
    );
}

#[test]
fn delete_and_insert_read_their_own_default_row() {
    for (sql, default) in [
        (
            "DELETE FROM j1 WHERE j1_id = 2 RETURNING old.j1_id, new.j1_id, j1_id",
            "old",
        ),
        (
            "INSERT INTO j1 VALUES (5, 'e') RETURNING old.j1_id, new.j1_id, j1_id",
            "new",
        ),
    ] {
        let planned = returning(sql);
        assert!(matches!(planned.context, Some(ReturningContext::DualImage { .. })));
        assert_evaluable(&planned, sql);
        assert_eq!(read_qualifier(&planned.exprs[2]).as_deref(), Some(default), "{sql}");
    }
}

#[test]
fn a_list_reading_neither_row_reads_the_written_row() {
    for sql in [
        "UPDATE j1 SET j1_string = 'x' RETURNING j1_id, j1.j1_string",
        "DELETE FROM j1 RETURNING *",
        "INSERT INTO j1 VALUES (5, 'e') RETURNING j1_id + 1 AS next, *",
        "INSERT INTO j1 AS t VALUES (5, 'e') RETURNING t.j1_id",
    ] {
        let planned = returning(sql);
        assert!(planned.context.is_none(), "{sql}");
        assert_evaluable(&planned, sql);
    }
}

#[test]
fn with_clause_renames_the_rows() {
    let sql = "UPDATE j1 SET j1_id = j1_id + 1 RETURNING WITH (OLD AS o, NEW AS n) \
               o.j1_id AS before, n.j1_id AS after";
    let planned = returning(sql);
    assert_eq!(planned.labels, ["before", "after"]);
    assert_evaluable(&planned, sql);

    // Renaming one row keeps the other's keyword and retires its own.
    let sql = "UPDATE j1 SET j1_id = 1 RETURNING WITH (OLD AS o) o.j1_id, new.j1_id";
    assert_evaluable(&returning(sql), sql);
    // No relation answers to the retired keyword: the column stays unbound,
    // which a host reports as a missing FROM entry (42P01).
    let sql = "UPDATE j1 SET j1_id = 1 RETURNING WITH (OLD AS o) old.j1_id";
    let error = plan(sql).expect_err(sql);
    let DataFusionError::SchemaError(unbound, _) = error.find_root() else {
        panic!("{sql}: {error}");
    };
    let SchemaError::FieldNotFound {
        field,
        valid_fields,
    } = unbound.as_ref()
    else {
        panic!("{sql}: {error}");
    };
    assert_eq!(field.flat_name(), "old.j1_id");
    assert!(
        valid_fields
            .iter()
            .all(|column| column.relation.as_ref().is_none_or(|item| item.table() != "old")),
        "{valid_fields:?}"
    );

    // A WITH clause evaluates the list over both rows even when it reads
    // neither.
    let sql = "DELETE FROM j1 RETURNING WITH (NEW AS n) j1_id";
    assert!(matches!(
        returning(sql).context,
        Some(ReturningContext::DualImage { .. })
    ));
}

#[test]
fn with_clause_refusals_follow_postgres() {
    for (sql, sqlstate, message) in [
        (
            "UPDATE j1 SET j1_id = 1 RETURNING WITH (OLD AS o, OLD AS p) o.j1_id",
            "42601",
            "OLD cannot be specified multiple times",
        ),
        (
            "UPDATE j1 SET j1_id = 1 RETURNING WITH (OLD AS x, NEW AS x) x.j1_id",
            "42712",
            "table name \"x\" specified more than once",
        ),
        (
            "UPDATE j1 AS o SET j1_id = 1 RETURNING WITH (OLD AS o) o.j1_id",
            "42712",
            "table name \"o\" specified more than once",
        ),
        (
            "UPDATE j1 SET j1_id = 1 RETURNING WITH (OLD AS j1) j1.j1_id",
            "42712",
            "table name \"j1\" specified more than once",
        ),
        (
            "UPDATE j1 SET j1_id = 1 RETURNING merge_action()",
            "42601",
            "MERGE_ACTION() can only be used in the RETURNING list of a MERGE command",
        ),
    ] {
        let refusal = refused(sql);
        assert_eq!(refusal.sqlstate, sqlstate, "{sql}");
        assert_eq!(refusal.message, message, "{sql}");
    }
}

#[test]
fn a_target_alias_named_old_hides_the_old_row() {
    // `old` is the target here: the new row, read over the written row.
    let sql = "UPDATE j1 AS old SET j1_id = 0 RETURNING old.j1_id";
    let planned = returning(sql);
    assert!(planned.context.is_none(), "{sql}");
    assert_evaluable(&planned, sql);
    // With the old row renamed, `old` still names the target.
    let sql = "UPDATE j1 AS old SET j1_id = 0 RETURNING WITH (OLD AS prev) old.j1_id, prev.j1_id";
    let planned = returning(sql);
    assert_evaluable(&planned, sql);
    assert_ne!(read_qualifier(&planned.exprs[0]), read_qualifier(&planned.exprs[1]));
}

#[test]
fn a_subquery_reads_its_own_relations_and_the_rows_through_outer_references() {
    let sql = "UPDATE j1 SET j1_id = j1_id + 1 \
               RETURNING old.j1_id, (SELECT max(x.j1_id) FROM j1 AS x WHERE x.j1_id > new.j1_id) AS m";
    let planned = returning(sql);
    assert_evaluable(&planned, sql);
    let outer = reads(&planned.exprs[1]);
    assert_eq!(outer.len(), 1, "the subquery reads `new` from outside");
    assert_eq!(outer[0].relation.as_ref().map(|r| r.table()), Some("new"));
}

/// Whoever visits a statement with its subqueries, its row security, its
/// privileges and its views among them, meets the subqueries of RETURNING
/// beside those of its other clauses, and a rewrite of them reaches the list
/// the statement evaluates.
#[test]
fn a_walk_over_a_statements_subqueries_visits_those_of_returning() {
    for sql in [
        "INSERT INTO j1 VALUES (1, 'a') RETURNING (SELECT max(j3_id) FROM j3)",
        "INSERT INTO j1 VALUES (1, 'a') RETURNING old.j1_id, (SELECT max(j3_id) FROM j3)",
        "UPDATE j1 SET j1_id = 2 RETURNING (SELECT max(j3_id) FROM j3 WHERE j3_id < j1_id)",
        "UPDATE j1 SET j1_id = 2 RETURNING old.j1_id, (SELECT max(j3_id) FROM j3)",
        "DELETE FROM j1 RETURNING j1_id, EXISTS (SELECT 1 FROM j3 WHERE j3_id = j1_id)",
        "DELETE FROM j1 RETURNING j1_id IN (SELECT j3_id FROM j3)",
        "MERGE INTO j1 USING j2 ON j1.j1_id = j2.j2_id WHEN MATCHED THEN DELETE \
         RETURNING (SELECT max(j3_id) FROM j3)",
    ] {
        let read = |plan: &LogicalPlan| {
            let mut relations = Vec::new();
            plan.apply_with_subqueries(|node| {
                if let LogicalPlan::TableScan(scan) = node {
                    relations.push(scan.table_name.table().to_string());
                }
                Ok(TreeNodeRecursion::Continue)
            })
            .unwrap();
            relations
        };
        let planned = plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
        let relations = read(&planned);
        assert_eq!(
            relations.iter().filter(|relation| *relation == "j3").count(),
            1,
            "{sql}: {relations:?}"
        );
        let rewritten = planned
            .transform_down_with_subqueries(|node| match node {
                LogicalPlan::TableScan(mut scan) if scan.table_name.table() == "j3" => {
                    scan.table_name = TableReference::bare("seen");
                    Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
                }
                other => Ok(Transformed::no(other)),
            })
            .unwrap();
        assert!(rewritten.transformed, "{sql}");
        let relations = read(&rewritten.data);
        assert!(!relations.iter().any(|relation| relation == "j3"), "{sql}");
        assert!(relations.iter().any(|relation| relation == "seen"), "{sql}");
    }
}

/// A subquery of an UPDATE's or DELETE's list stays in the list, where it
/// reads the row the statement leaves, or removes: nothing of it is computed
/// with the rows the statement reads.
#[test]
fn a_subquery_of_returning_reads_the_row_the_statement_leaves() {
    for sql in [
        "UPDATE j1 SET j1_id = j1_id + 1 \
         RETURNING (SELECT max(j3_id) FROM j3 WHERE j3_id < j1.j1_id)",
        "DELETE FROM j1 RETURNING (SELECT max(j3_id) FROM j3 WHERE j3_id < j1.j1_id)",
    ] {
        let planned = returning(sql);
        assert!(planned.context.is_none(), "{sql}");
        assert_evaluable(&planned, sql);
        assert_eq!(
            reads(&planned.exprs[0]),
            [Column::new_unqualified("j1_id")],
            "{sql}"
        );
    }
}

#[test]
fn repeated_labels_are_kept_and_named_once_in_the_schema() {
    for (sql, labels) in [
        (
            "DELETE FROM j1 RETURNING *, *",
            vec!["j1_id", "j1_string", "j1_id", "j1_string"],
        ),
        (
            "UPDATE j1 SET j1_id = 1 RETURNING j1_id + 1 AS d, j1_id + 2 AS d",
            vec!["d", "d"],
        ),
        (
            "UPDATE j1 SET j1_id = 1 RETURNING old.j1_id, new.j1_id, j1_id",
            vec!["j1_id", "j1_id", "j1_id"],
        ),
    ] {
        let planned = returning(sql);
        assert_eq!(planned.labels, labels, "{sql}");
        assert_evaluable(&planned, sql);
    }
}

#[test]
fn update_from_carries_the_joined_columns_beside_both_rows() {
    let sql = "UPDATE j1 SET j1_string = j2.j2_string FROM j2 WHERE j1.j1_id = j2.j2_id \
               RETURNING old.j1_string, new.j1_string, j2.j2_string, *";
    let planned = returning(sql);
    assert!(matches!(planned.context, Some(ReturningContext::DualImage { .. })));
    assert_evaluable(&planned, sql);
    assert_eq!(
        planned.labels,
        ["j1_string", "j1_string", "j2_string", "j1_id", "j1_string", "j2_id", "j2_string"]
    );
}

#[test]
fn merge_reads_the_applied_row_the_action_and_the_source() {
    let sql = "MERGE INTO j1 AS t USING j2 AS s ON t.j1_id = s.j2_id \
               WHEN MATCHED THEN DELETE \
               WHEN NOT MATCHED THEN INSERT VALUES (s.j2_id, s.j2_string) \
               RETURNING merge_action(), s.j2_id, old.j1_string, new.j1_string, t.j1_string";
    let planned = returning(sql);
    let Some(ReturningContext::MergeApplied {
        action_column,
        dual_image,
        ..
    }) = &planned.context
    else {
        panic!("{sql}: MERGE RETURNING context");
    };
    assert!(*dual_image);
    assert_eq!(*action_column, 4, "two images of j1's two columns, then the action");
    assert_eq!(
        planned.labels,
        ["merge_action", "j2_id", "j1_string", "j1_string", "j1_string"]
    );
    assert_evaluable(&planned, sql);
    // The target column reads the old row for a DELETE action and the new
    // row otherwise.
    assert!(matches!(planned.exprs[4].clone().unalias(), Expr::Case(_)));

    let sql = "MERGE INTO j1 AS t USING j2 AS s ON t.j1_id = s.j2_id \
               WHEN MATCHED THEN UPDATE SET j1_string = s.j2_string \
               RETURNING merge_action(), t.*, *";
    let planned = returning(sql);
    assert!(matches!(
        planned.context,
        Some(ReturningContext::MergeApplied {
            dual_image: false,
            action_column: 2,
            ..
        })
    ));
    assert_eq!(
        planned.labels,
        ["merge_action", "j1_id", "j1_string", "j2_id", "j2_string", "j1_id", "j1_string"]
    );
    assert_evaluable(&planned, sql);
}
