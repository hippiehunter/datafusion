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

//! XMLTABLE is planned from its clause: its expressions read the FROM items
//! before it, as a function's arguments do (a correlated subquery the join
//! resolves), each column converts the path result the embedding's row
//! source supplies to the declared type through the cast path, a DEFAULT
//! stands in where the path selected nothing, and the embedding gets the
//! clause as a typed descriptor. A RIGHT or FULL join whose right item reads
//! the left one is PostgreSQL's 42P10, LATERAL written or not.

use std::cell::RefCell;
use std::sync::Arc;

use arrow::datatypes::{DataType, SchemaRef};
use datafusion_common::config::ConfigOptions;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DataFusionError, DataFusionSqlStateError, Result, ScalarValue,
    TableReference,
};
use datafusion_expr::logical_plan::xml_table::{XmlTable, XmlTableColumnKind};
use datafusion_expr::{
    AggregateUDF, Expr, LogicalPlan, LogicalPlanBuilder, ScalarUDF, TableSource,
    WindowUDF, lit,
};
use datafusion_sql::planner::{ContextProvider, ExprPlanner, SqlToRel, TypePlanner};
use sqlparser::{dialect::PostgreSqlDialect, parser::Parser};

use crate::{MockContextProvider, MockSessionState};

/// The mock provider, whose XMLTABLE row source is one row of NULL path
/// results numbered 1 where every expression of the clause has a value, and
/// which keeps the last descriptor it was given.
struct XmlProvider {
    inner: MockContextProvider,
    planned: RefCell<Option<XmlTable>>,
}

impl ContextProvider for XmlProvider {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        self.inner.get_table_source(name)
    }

    fn is_set_returning_function(&self, name_parts: &[String]) -> bool {
        matches!(name_parts, [name] if name == "unnest")
    }

    fn plan_xml_table(&self, table: XmlTable, _schema: &DFSchema) -> Result<LogicalPlan> {
        let mut raw = Vec::new();
        let mut output = Vec::new();
        for (index, column) in table.columns.iter().enumerate() {
            match &column.kind {
                XmlTableColumnKind::Ordinality => {
                    output.push(lit(1i32).alias(column.name.clone()));
                }
                XmlTableColumnKind::Value { value, .. } => {
                    raw.push(lit(ScalarValue::Utf8(None)).alias(XmlTable::raw_column(index)));
                    output.push(value.clone().alias(column.name.clone()));
                }
            }
        }
        // A row source reads every expression of the clause.
        let read = table
            .written_expressions()
            .into_iter()
            .map(Expr::is_not_null)
            .reduce(Expr::and)
            .expect("a row expression");
        self.planned.replace(Some(table));
        LogicalPlanBuilder::empty(true)
            .filter(read)?
            .project(raw)?
            .project(output)?
            .build()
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

fn provider() -> XmlProvider {
    XmlProvider {
        inner: MockContextProvider {
            state: MockSessionState::default(),
        },
        planned: RefCell::new(None),
    }
}

fn try_plan(provider: &XmlProvider, sql: &str) -> Result<LogicalPlan> {
    let dialect = PostgreSqlDialect {};
    let statement = Parser::new(&dialect)
        .try_with_sql(sql)
        .expect("unable to create parser")
        .parse_statement()
        .expect("unable to parse query");
    SqlToRel::new(provider).sql_statement_to_plan(statement)
}

fn plan(provider: &XmlProvider, sql: &str) -> LogicalPlan {
    try_plan(provider, sql).unwrap_or_else(|error| panic!("{sql}: {error}"))
}

/// Whether `plan` holds a correlated subquery: an item that reads an
/// earlier FROM item.
fn correlated(plan: &LogicalPlan) -> bool {
    let mut found = false;
    plan.apply(|node| {
        if let LogicalPlan::Subquery(subquery) = node
            && !subquery.outer_ref_columns.is_empty()
        {
            found = true;
            return Ok(TreeNodeRecursion::Stop);
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .expect("plan walk");
    found
}

fn sqlstate(error: &DataFusionError) -> Option<String> {
    match error.find_root() {
        DataFusionError::External(external) => external
            .downcast_ref::<DataFusionSqlStateError>()
            .map(|error| error.sqlstate.clone()),
        _ => None,
    }
}

const DOCUMENT_COLUMNS: &str =
    "COLUMNS n FOR ORDINALITY, v int PATH '.', w text, d int PATH 'd' DEFAULT 7";

#[test]
fn xmltable_reads_earlier_items_in_every_join_position() {
    let provider = provider();
    for sql in [
        format!("SELECT x.v FROM j1, XMLTABLE('/r/i' PASSING j1.j1_string {DOCUMENT_COLUMNS}) AS x"),
        format!(
            "SELECT x.v FROM j1, LATERAL XMLTABLE('/r/i' PASSING j1_string {DOCUMENT_COLUMNS}) AS x"
        ),
        format!(
            "SELECT x.v FROM j1 CROSS JOIN XMLTABLE('/r/i' PASSING j1.j1_string {DOCUMENT_COLUMNS}) AS x"
        ),
        format!(
            "SELECT x.v FROM j1 LEFT JOIN XMLTABLE('/r/i' PASSING j1.j1_string {DOCUMENT_COLUMNS}) AS x ON true"
        ),
        format!(
            "SELECT x.v FROM j1 AS t JOIN XMLTABLE(t.j1_string PASSING t.j1_string {DOCUMENT_COLUMNS}) AS x ON true"
        ),
        format!(
            "SELECT x.d FROM j1, XMLTABLE('/r/i' PASSING '<r/>' COLUMNS d int PATH 'd' DEFAULT j1.j1_id) AS x"
        ),
    ] {
        let planned = plan(&provider, &sql);
        assert!(correlated(&planned), "{sql}:\n{}", planned.display_indent());
    }
    let planned = plan(
        &provider,
        &format!("SELECT x.v FROM XMLTABLE('/r/i' PASSING '<r/>' {DOCUMENT_COLUMNS}) AS x"),
    );
    assert!(!correlated(&planned));
}

#[test]
fn columns_are_typed_as_declared_and_named_by_the_identifier_folding() {
    let provider = provider();
    let planned = plan(
        &provider,
        &format!("SELECT * FROM XMLTABLE('/r/i' PASSING '<r/>' {DOCUMENT_COLUMNS}, \"Name\" text)"),
    );
    let fields = planned
        .schema()
        .fields()
        .iter()
        .map(|field| (field.name().clone(), field.data_type().clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        fields,
        [
            ("n".to_string(), DataType::Int32),
            ("v".to_string(), DataType::Int32),
            ("w".to_string(), DataType::Utf8View),
            ("d".to_string(), DataType::Int32),
            ("Name".to_string(), DataType::Utf8View),
        ]
    );
    let table = provider.planned.borrow().clone().expect("a descriptor");
    let paths = table
        .columns
        .iter()
        .map(|column| match &column.kind {
            XmlTableColumnKind::Ordinality => None,
            XmlTableColumnKind::Value { path, .. } => Some(path.is_some()),
        })
        .collect::<Vec<_>>();
    // A column that writes no PATH leaves it to the embedding, which reads
    // the column's name.
    assert_eq!(paths, [None, Some(true), Some(false), Some(true), Some(false)]);
    let XmlTableColumnKind::Value { value, default, .. } = &table.columns[3].kind else {
        panic!("a value column")
    };
    assert!(default.is_some());
    assert!(matches!(value, Expr::Case(_)), "{value}");
    let unaliased = plan(
        &provider,
        "SELECT xmltable.v FROM XMLTABLE('/r' PASSING '<r/>' COLUMNS v text)",
    );
    assert_eq!(unaliased.schema().fields().len(), 1);
}

#[test]
fn the_clause_reaches_the_embedding_typed() {
    let provider = provider();
    plan(
        &provider,
        "SELECT * FROM j1, XMLTABLE(XMLNAMESPACES('u' AS E), '/E:r' PASSING j1_string \
         COLUMNS v text NOT NULL) AS x",
    );
    let table = provider.planned.borrow().clone().expect("a descriptor");
    assert_eq!(table.namespaces.len(), 1);
    assert_eq!(table.namespaces[0].name.as_deref(), Some("e"));
    assert!(matches!(table.passing[0].value, Expr::OuterReferenceColumn(..)));
    assert!(table.passing[0].name.is_none());
    assert!(!table.returning_sequence_by_ref);
    assert!(matches!(
        table.columns[0].kind,
        XmlTableColumnKind::Value { not_null: true, .. }
    ));
    // A DEFAULT namespace reaches the embedding without a prefix, which
    // decides whether its dialect takes one.
    plan(
        &provider,
        "SELECT * FROM XMLTABLE(XMLNAMESPACES(DEFAULT 'u', 'w' AS w), '/r' \
         PASSING '<r/>' COLUMNS v text) AS x",
    );
    let table = provider.planned.borrow().clone().expect("a descriptor");
    let prefixes = table
        .namespaces
        .iter()
        .map(|namespace| namespace.name.as_deref())
        .collect::<Vec<_>>();
    assert_eq!(prefixes, [None, Some("w")]);
}

#[test]
fn xmltable_refusals() {
    let provider = provider();
    for (sql, state) in [
        (
            "SELECT * FROM XMLTABLE('/r' PASSING '<r/>' COLUMNS v text) AS x(a, b)",
            "42P10",
        ),
        (
            "SELECT * FROM XMLTABLE('/r' PASSING '<r/>' COLUMNS v text DEFAULT 'a' ON EMPTY)",
            "42601",
        ),
    ] {
        let error = try_plan(&provider, sql).expect_err(sql);
        assert_eq!(sqlstate(&error).as_deref(), Some(state), "{sql}: {error}");
    }
}

#[test]
fn right_and_full_joins_may_not_read_the_left_item() {
    let provider = provider();
    for sql in [
        "SELECT x FROM unnest_table AS arr RIGHT JOIN LATERAL unnest(arr.array_col) AS x ON true",
        "SELECT x FROM unnest_table AS arr FULL JOIN unnest(arr.array_col) AS x ON true",
        "SELECT x.v FROM j1 RIGHT JOIN XMLTABLE('/r' PASSING j1.j1_string COLUMNS v text) AS x ON true",
        "SELECT x.v FROM j1 FULL JOIN LATERAL XMLTABLE('/r' PASSING j1.j1_string COLUMNS v text) AS x ON true",
    ] {
        let error = try_plan(&provider, sql).expect_err(sql);
        assert_eq!(sqlstate(&error).as_deref(), Some("42P10"), "{sql}: {error}");
        let DataFusionError::External(external) = error.find_root() else {
            panic!("{sql}: {error}")
        };
        let detail = external
            .downcast_ref::<DataFusionSqlStateError>()
            .and_then(|error| error.detail.clone());
        assert_eq!(
            detail.as_deref(),
            Some("The combining JOIN type must be INNER or LEFT for a LATERAL reference."),
            "{sql}"
        );
    }
    // Without a reference to the left item, a LATERAL item may be the right
    // side of a RIGHT join.
    plan(
        &provider,
        "SELECT x.v FROM j1 RIGHT JOIN LATERAL XMLTABLE('/r' PASSING '<r/>' COLUMNS v text) AS x ON true",
    );
}
