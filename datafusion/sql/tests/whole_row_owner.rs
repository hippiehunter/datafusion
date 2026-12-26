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

#[expect(
    dead_code,
    reason = "Shared integration helpers expose registrations unused by this target"
)]
mod common;

use std::any::Any;
use std::cell::RefCell;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use common::{MockContextProvider, MockSessionState};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{DFSchema, Result, ScalarValue, TableReference, plan_err};
use datafusion_expr::{
    AggregateUDF, ColumnarValue, Expr, ExprSchemable, LogicalPlanBuilder,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, TableSource, Volatility,
    WindowUDF,
};
use datafusion_sql::parser::{DFParser, Statement as DfStatement};
use datafusion_sql::planner::{
    ContextProvider, ExprPlanner, FUNCTION_ROW_TYPE_METADATA_KEY, PlannedRelation,
    PlannerContext, PlannerResult, RelationPlanner, RelationPlannerContext, RelationPlanning,
    SetReturningColumns, SqlToRel, WholeRowSource,
};
use datafusion_sql::definition_plan::FunctionRelationCall;
use sqlparser::ast::{SetExpr, Statement as SqlStatement, TableFactor};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

#[derive(Debug, PartialEq, Eq, Hash)]
struct NamedStruct(Signature, bool);

impl ScalarUDFImpl for NamedStruct {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn name(&self) -> &str {
        if self.1 { "named_struct" } else { "row" }
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        Ok(DataType::Struct(
            args.iter()
                .enumerate()
                .filter(|(index, _)| !self.1 || index % 2 == 1)
                .map(|(_, ty)| ty)
                .enumerate()
                .map(|(index, ty)| Field::new(format!("f{index}"), ty.clone(), true))
                .collect::<Vec<_>>()
                .into(),
        ))
    }
    fn invoke_with_args(&self, _: ScalarFunctionArgs) -> Result<ColumnarValue> {
        plan_err!("whole-row owner tests only plan expressions")
    }
}

#[derive(Debug)]
struct RowPlanner(Arc<ScalarUDF>);
impl ExprPlanner for RowPlanner {
    fn plan_struct_literal(
        &self,
        args: Vec<Expr>,
        named: bool,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let args = if named {
            args
        } else {
            args.into_iter()
                .enumerate()
                .flat_map(|(index, expr)| {
                    [
                        Expr::Literal(ScalarValue::Utf8(Some(format!("f{index}"))), None),
                        expr,
                    ]
                })
                .collect()
        };
        Ok(PlannerResult::Planned(self.0.call(args)))
    }
}

struct SystemColumnSource(Arc<Schema>);
impl TableSource for SystemColumnSource {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn schema(&self) -> Arc<Schema> {
        Arc::clone(&self.0)
    }
}

type Observed = Vec<(String, Option<String>)>;
struct OwnerContext {
    inner: MockContextProvider,
    record: Arc<ScalarUDF>,
    planners: Vec<Arc<dyn ExprPlanner>>,
    relation_planners: Vec<Arc<dyn RelationPlanner>>,
    calls: RefCell<Observed>,
    reject: bool,
}
impl OwnerContext {
    fn new() -> Self {
        let record = Arc::new(ScalarUDF::new_from_impl(NamedStruct(
            Signature::variadic_any(Volatility::Immutable),
            true,
        )));
        Self {
            inner: MockContextProvider {
                state: MockSessionState::default().with_scalar_function(Arc::new(
                    ScalarUDF::new_from_impl(NamedStruct(
                        Signature::variadic_any(Volatility::Immutable),
                        false,
                    )),
                )),
            },
            record: Arc::clone(&record),
            planners: vec![Arc::new(RowPlanner(record))],
            relation_planners: Vec::new(),
            calls: RefCell::new(Vec::new()),
            reject: false,
        }
    }
    fn plan(&self, sql: &str) -> Result<datafusion_expr::LogicalPlan> {
        let statement = DFParser::parse_sql_with_dialect(sql, &PostgreSqlDialect {})?
            .pop_front()
            .unwrap();
        SqlToRel::new(self).statement_to_plan(statement)
    }
}
impl ContextProvider for OwnerContext {
    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        if name.table() == "system_columns" {
            let source = self
                .inner
                .get_table_source(TableReference::bare("typed_columns"))?;
            let mut fields = source.schema().fields().to_vec();
            fields.push(Arc::new(
                Field::new("rowid", DataType::Int64, false).with_metadata(HashMap::from(
                    [(
                        datafusion_expr::utils::SYSTEM_COLUMN_METADATA_KEY.to_string(),
                        "true".to_string(),
                    )],
                )),
            ));
            return Ok(Arc::new(SystemColumnSource(Arc::new(
                Schema::new(fields),
            ))));
        }
        self.inner.get_table_source(name)
    }
    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        if name == "named_struct" {
            Some(Arc::clone(&self.record))
        } else {
            self.inner.get_function_meta(name)
        }
    }
    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.inner.get_aggregate_meta(name)
    }
    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        self.inner.get_window_meta(name)
    }
    fn get_variable_type(&self, names: &[String]) -> Option<DataType> {
        self.inner.get_variable_type(names)
    }
    fn options(&self) -> &datafusion_common::config::ConfigOptions {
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
        &self.planners
    }
    fn get_relation_planners(&self) -> &[Arc<dyn RelationPlanner>] {
        &self.relation_planners
    }
    fn is_set_returning_function(&self, name_parts: &[String]) -> bool {
        matches!(name_parts, [name] if name == "unnest")
    }
    /// `pairs()` and `unnest` return a set of the composite type 7, and
    /// `records()` one of no declared type.
    fn plan_set_returning_function(
        &self,
        name_parts: &[String],
        _args: &[Expr],
        _variadic: bool,
        _schema: &DFSchema,
        _column_definitions: Option<&[FieldRef]>,
        _definition: Option<&mut FunctionRelationCall>,
    ) -> Result<Option<SetReturningColumns>> {
        let row_type = match name_parts {
            [name] if name == "pairs" || name == "unnest" => Some("7"),
            [name] if name == "records" => None,
            _ => return Ok(None),
        };
        let pair = DataType::Struct(
            vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Utf8, true),
            ]
            .into(),
        );
        let rows = Expr::Literal(
            ScalarValue::try_from(&DataType::new_list(pair, true))?,
            None,
        );
        Ok(Some(SetReturningColumns::Rows(match row_type {
            Some(identity) => rows.alias_with_metadata(
                "pairs",
                Some(FieldMetadata::from(HashMap::from([(
                    FUNCTION_ROW_TYPE_METADATA_KEY.to_string(),
                    identity.to_string(),
                )]))),
            ),
            None => rows,
        })))
    }
    fn plan_whole_row_reference(
        &self,
        relation: &TableReference,
        source: Option<&WholeRowSource>,
        record: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        if self.reject {
            return plan_err!("owned whole-row rejection");
        }
        let source = source.map(|source| match source {
            WholeRowSource::Relation(relation) => relation.to_string(),
            WholeRowSource::RowOf(relation) => format!("row of {relation}"),
            WholeRowSource::FunctionResult(identity) => format!("type {identity}"),
        });
        self.calls
            .borrow_mut()
            .push((relation.to_string(), source.clone()));
        let (_, field) = record.to_field(schema)?;
        let name = field.name().clone();
        Ok(record.alias_with_metadata(
            name,
            Some(FieldMetadata::from(HashMap::from([(
                "owner".to_string(),
                source.unwrap_or_else(|| "anonymous".to_string()),
            )]))),
        ))
    }
}

#[test]
fn whole_row_owner_survives_table_and_column_aliases() {
    let context = OwnerContext::new();
    let plan = context
        .plan("SELECT r FROM typed_columns AS r(x,y)")
        .unwrap();
    assert_eq!(
        *context.calls.borrow(),
        vec![("r".into(), Some("typed_columns".into()))]
    );
    let field = &plan.schema().fields()[0];
    assert_eq!(
        field.metadata().get("owner").map(String::as_str),
        Some("typed_columns")
    );
    let DataType::Struct(fields) = field.data_type() else {
        panic!("whole row keeps its typed members")
    };
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].data_type(), &DataType::Int32);
    assert_eq!(fields[1].data_type(), &DataType::Utf8);
}

#[test]
fn whole_row_derived_cte_and_join_aliases_have_no_base_owner() {
    for sql in [
        "SELECT r FROM (SELECT * FROM typed_columns) r",
        "WITH r AS (SELECT * FROM typed_columns) SELECT r FROM r",
        "SELECT r FROM (typed_columns a CROSS JOIN typed_columns b) AS r(a,b,c,d)",
    ] {
        let context = OwnerContext::new();
        context
            .plan(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(*context.calls.borrow(), vec![("r".into(), None)], "{sql}");
    }
}

/// The range variable of a function that returns a declared composite type is
/// of that type; a query over the function has rows of its own.
#[test]
fn whole_row_of_a_function_has_the_type_the_function_returns() {
    for (sql, source) in [
        ("SELECT r FROM pairs() r", Some("type 7")),
        ("SELECT r FROM pairs() AS r(x, y)", Some("type 7")),
        ("SELECT pairs FROM pairs()", Some("type 7")),
        ("SELECT r FROM ROWS FROM (pairs()) r", Some("type 7")),
        ("SELECT r FROM unnest(CAST('{1}' AS int[])) r", Some("type 7")),
        ("SELECT r FROM records() r", None),
        ("SELECT r FROM (SELECT * FROM pairs()) r", None),
        ("SELECT r FROM (SELECT * FROM typed_columns) r, pairs() p", None),
    ] {
        let context = OwnerContext::new();
        context
            .plan(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        let sources: Vec<Option<String>> = context
            .calls
            .borrow()
            .iter()
            .map(|(_, source)| source.clone())
            .collect();
        assert_eq!(sources, vec![source.map(str::to_owned)], "{sql}");
    }
}

#[test]
fn whole_row_nested_shadow_does_not_change_the_outer_owner() {
    let context = OwnerContext::new();
    context.plan("SELECT r, (SELECT r FROM (SELECT * FROM typed_columns) r), r FROM typed_columns r").unwrap();
    assert_eq!(
        *context.calls.borrow(),
        vec![
            ("r".into(), Some("typed_columns".into())),
            ("r".into(), None),
            ("r".into(), Some("typed_columns".into())),
        ]
    );
}

#[test]
fn explicit_row_constructor_does_not_call_the_whole_row_owner() {
    let context = OwnerContext::new();
    context
        .plan("SELECT ROW(r.id,r.j) FROM typed_columns r")
        .unwrap();
    assert!(context.calls.borrow().is_empty());
}

#[test]
fn whole_row_owner_error_is_not_a_column_fallback() {
    let mut context = OwnerContext::new();
    context.reject = true;
    let error = context.plan("SELECT r FROM typed_columns r").unwrap_err();
    assert!(error.to_string().contains("owned whole-row rejection"));
}

#[test]
fn whole_row_qualified_source_does_not_merge_equal_bare_names() {
    let context = OwnerContext::new();
    context
        .plan("SELECT named_struct('value',s2.typed_columns.*) FROM s1.typed_columns CROSS JOIN s2.typed_columns")
        .unwrap();
    assert_eq!(
        *context.calls.borrow(),
        vec![("s2.typed_columns".into(), Some("s2.typed_columns".into()))]
    );
    // A ROW constructor expands `relation.*` into that relation's columns as
    // fields of its own, with no whole-row value to own.
    let context = OwnerContext::new();
    let plan = context
        .plan("SELECT ROW(s1.typed_columns.*) FROM s1.typed_columns CROSS JOIN s2.typed_columns")
        .unwrap();
    assert!(context.calls.borrow().is_empty());
    let row = &plan.expressions()[0];
    let columns = row.column_refs();
    assert!(!columns.is_empty());
    assert!(columns.iter().all(|column| {
        column.relation == Some(TableReference::partial("s1", "typed_columns"))
    }));
    let context = OwnerContext::new();
    let error = context
        .plan("SELECT typed_columns FROM s1.typed_columns CROSS JOIN s2.typed_columns")
        .unwrap_err();
    assert!(error.to_string().contains("ambiguous"));
    assert!(context.calls.borrow().is_empty());
}

#[derive(Debug)]
struct AnonymousWholeRowExtension {
    replacement: Option<TableFactor>,
}

impl RelationPlanner for AnonymousWholeRowExtension {
    fn plan_relation(
        &self,
        relation: TableFactor,
        context: &mut dyn RelationPlannerContext,
    ) -> Result<RelationPlanning> {
        let TableFactor::Table {
            name,
            alias,
            args: None,
            ..
        } = &relation
        else {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        };
        if context
            .object_name_to_table_reference(name.clone())?
            .table()
            != "anonymous_source"
        {
            return Ok(RelationPlanning::Original(Box::new(relation)));
        }
        if let Some(replacement) = &self.replacement {
            let mut replacement = replacement.clone();
            let TableFactor::Derived {
                alias: replacement_alias,
                ..
            } = &mut replacement
            else {
                panic!("the replacement is a derived relation")
            };
            *replacement_alias = alias.clone();
            return Ok(RelationPlanning::Original(Box::new(replacement)));
        }
        let source = context
            .context_provider()
            .get_table_source(TableReference::bare("typed_columns"))?;
        let plan = LogicalPlanBuilder::scan(
            TableReference::bare("anonymous_source"),
            source,
            None,
        )?
        .build()?;
        Ok(RelationPlanning::Planned(Box::new(PlannedRelation::new(
            plan,
            alias.clone(),
        ))))
    }
}

#[test]
fn whole_row_extension_shadow_never_inherits_an_outer_base_owner() {
    let DfStatement::Statement(statement) = DFParser::parse_sql_with_dialect(
        "SELECT * FROM (SELECT * FROM typed_columns)",
        &PostgreSqlDialect {},
    )
    .unwrap()
    .pop_front()
    .unwrap() else {
        panic!("the replacement SQL is an ordinary statement")
    };
    let SqlStatement::Query(query) = statement.as_ref() else {
        panic!("the replacement SQL is a query")
    };
    let SetExpr::Select(select) = query.body.as_ref() else {
        panic!("the replacement query is a SELECT")
    };
    let derived = select.from[0].relation.clone();
    for replacement in [None, Some(derived)] {
        for inner in ["anonymous_source r", "anonymous_source r(x,y)"] {
            let mut context = OwnerContext::new();
            context
                .relation_planners
                .push(Arc::new(AnonymousWholeRowExtension {
                    replacement: replacement.clone(),
                }));
            let sql =
                format!("SELECT r, (SELECT r FROM {inner}), r FROM typed_columns r");
            context
                .plan(&sql)
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            assert_eq!(
                *context.calls.borrow(),
                vec![
                    ("r".into(), Some("typed_columns".into())),
                    ("r".into(), None),
                    ("r".into(), Some("typed_columns".into())),
                ],
                "{sql} with replacement {replacement:?}",
            );
        }
    }
}

#[test]
fn whole_row_using_alias_shadows_only_its_query_scope() {
    let context = OwnerContext::new();
    context.plan(
        "SELECT r, (SELECT r FROM typed_columns a JOIN typed_columns b USING(id) AS r), r FROM typed_columns r"
    ).unwrap();
    assert_eq!(
        *context.calls.borrow(),
        vec![
            ("r".into(), Some("typed_columns".into())),
            ("r".into(), None),
            ("r".into(), Some("typed_columns".into())),
        ],
    );
}

#[test]
fn whole_row_excludes_internal_system_columns() {
    let context = OwnerContext::new();
    let plan = context.plan("SELECT r FROM system_columns r").unwrap();
    let DataType::Struct(fields) = plan.schema().field(0).data_type() else {
        panic!("whole row must be a record")
    };
    assert_eq!(fields.len(), 2);
    assert!(fields.iter().all(|field| field.name() != "rowid"));
    assert_eq!(
        *context.calls.borrow(),
        vec![("r".into(), Some("system_columns".into()))]
    );
}

#[test]
fn whole_row_of_an_enclosing_query_is_a_record_of_its_outer_references() {
    for (sql, references) in [
        ("SELECT (SELECT r) FROM typed_columns r", 1),
        (
            "SELECT (SELECT x FROM (VALUES (r)) v(x)) FROM typed_columns r",
            1,
        ),
        (
            "SELECT v.x FROM typed_columns r, LATERAL (VALUES (r), (r)) v(x)",
            2,
        ),
        ("SELECT (SELECT r WHERE r.id > 0) FROM typed_columns r", 1),
    ] {
        let context = OwnerContext::new();
        let plan = context
            .plan(sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            *context.calls.borrow(),
            vec![("r".into(), Some("typed_columns".into())); references],
            "{sql}"
        );
        let DataType::Struct(fields) = plan.schema().field(0).data_type() else {
            panic!("{sql}: an enclosing query's whole row must be a record")
        };
        assert_eq!(fields.len(), 2, "{sql}");
    }
}

/// An expression over one row of a relation reads the row as that relation's,
/// from a subquery of its own too, while a FROM item of the row's name is
/// what it reads.
#[test]
fn whole_row_of_an_expression_over_one_row_is_of_its_relation() {
    let row = Schema::new(vec![
        Field::new("id", DataType::Int32, true),
        Field::new("j", DataType::Utf8, true),
    ]);
    let schema = DFSchema::try_from_qualified_schema("r", &row).unwrap();
    for (sql, source) in [
        ("r IS NOT NULL", Some("row of s.r")),
        ("(SELECT r FROM typed_columns t)", Some("row of s.r")),
        ("(SELECT r FROM (SELECT * FROM typed_columns) r)", None),
        ("(SELECT r FROM typed_columns r)", Some("typed_columns")),
    ] {
        let context = OwnerContext::new();
        let expression = Parser::new(&PostgreSqlDialect {})
            .try_with_sql(sql)
            .unwrap()
            .parse_expr()
            .unwrap();
        let mut planner_context = PlannerContext::new().with_row_of(
            TableReference::bare("r"),
            TableReference::partial("s", "r"),
        );
        SqlToRel::new(&context)
            .sql_to_expr(expression, &schema, &mut planner_context)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
        assert_eq!(
            *context.calls.borrow(),
            vec![("r".into(), source.map(str::to_owned))],
            "{sql}"
        );
    }
}

#[test]
fn whole_row_prefers_its_own_query_and_a_column_of_any_level() {
    // The inner FROM item named `r` shadows the enclosing one.
    let context = OwnerContext::new();
    context
        .plan(
            "SELECT (SELECT r FROM (SELECT * FROM typed_columns) r) FROM typed_columns r",
        )
        .unwrap();
    assert_eq!(*context.calls.borrow(), vec![("r".into(), None)]);
    // A column of an enclosing query is found before a relation of the
    // subquery's own of its name, as PostgreSQL looks a name up as a column
    // at every level before it looks it up as a relation.
    let context = OwnerContext::new();
    let plan = context
        .plan("SELECT (SELECT id FROM (VALUES (1)) id(x)) FROM typed_columns t")
        .unwrap();
    assert!(context.calls.borrow().is_empty());
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Int32);
}

#[test]
fn values_row_expands_an_enclosing_relation_star_into_its_columns() {
    let context = OwnerContext::new();
    let plan = context
        .plan("SELECT v.a, v.b FROM typed_columns r, LATERAL (VALUES (r.*)) v(a, b)")
        .unwrap();
    assert!(context.calls.borrow().is_empty());
    assert_eq!(plan.schema().field(0).data_type(), &DataType::Int32);
    assert_eq!(plan.schema().field(1).data_type(), &DataType::Utf8);
    let error = OwnerContext::new()
        .plan("SELECT v.a FROM typed_columns r, LATERAL (VALUES (missing.*)) v(a)")
        .unwrap_err();
    assert!(
        error
            .to_string()
            .contains("missing FROM-clause entry for table \"missing\""),
        "{error}"
    );
}
