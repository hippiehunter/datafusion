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

use std::any::Any;
#[cfg(test)]
use std::collections::HashMap;
use std::fmt::Display;
use std::sync::Mutex;
use std::{sync::Arc, vec};

use arrow::datatypes::*;
use datafusion_common::config::ConfigOptions;
use datafusion_common::file_options::file_type::FileType;
use datafusion_common::{
    Constraint, Constraints, GetExt, NullsDistinct, Result, ScalarValue, TableReference,
    internal_err, plan_err,
};
use datafusion_expr::function::{PartitionEvaluatorArgs, WindowUDFFieldArgs};
use datafusion_expr::{
    AggregateUDF, BoundSqlExpression, Expr, PartitionEvaluator, ScalarUDF, Signature,
    TableSource, UniqueIndexArbiter, Volatility, WindowUDF, WindowUDFImpl, col, lit,
};
use datafusion_functions_aggregate::average::avg_udaf;
use datafusion_functions_aggregate::count::count_udaf;
use datafusion_functions_aggregate::min_max::{max_udaf, min_udaf};
use datafusion_functions_aggregate::sum::sum_udaf;
use datafusion_sql::planner::{
    ContextProvider, CreateTableLikeOptions, CreateTableLikeSource, DmlGeneratedColumns,
    DmlViewEvent, ExprPlanner, LockOfNames, OnNullDefault, SqlJsonAggregate,
    SqlJsonFunction, SqlJsonItemType, SqlJsonKeyword, SqlJsonKeywordCall, TypePlanner,
    ViewDmlTarget,
};
use sqlparser::ast::{Ident, ObjectName};

// Note: make_array from datafusion_functions_nested was removed

struct MockCsvType {}

impl GetExt for MockCsvType {
    fn get_ext(&self) -> String {
        "csv".to_string()
    }
}

impl FileType for MockCsvType {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

impl Display for MockCsvType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.get_ext())
    }
}

/// Host hook that coerces the rows of a VALUES list to their common types.
pub(crate) type ValuesCoercion = fn(Vec<Vec<Expr>>) -> Result<Vec<Vec<Expr>>>;

/// Host hook that plans a `::` cast of a value to a type and its target field.
pub(crate) type DoubleColonCast =
    fn(Expr, &DataType, Option<FieldRef>) -> Result<Option<Expr>>;

#[derive(Default)]
pub(crate) struct MockSessionState {
    scalar_functions: HashMap<String, Arc<ScalarUDF>>,
    aggregate_functions: HashMap<String, Arc<AggregateUDF>>,
    sql_json_functions: HashMap<SqlJsonFunction, Arc<ScalarUDF>>,
    sql_json_aggregates: HashMap<SqlJsonAggregate, Arc<AggregateUDF>>,
    sql_json_predicates: HashMap<(SqlJsonItemType, bool), Arc<ScalarUDF>>,
    sql_json_keyword_calls: HashMap<(SqlJsonKeyword, bool), SqlJsonKeywordCall>,
    expr_planners: Vec<Arc<dyn ExprPlanner>>,
    type_planner: Option<Arc<dyn TypePlanner>>,
    pub config_options: ConfigOptions,
    pub values_coercion: Option<ValuesCoercion>,
    pub literal_planner: Option<fn(Expr, sqlparser::tokenizer::Span) -> Result<Expr>>,
    pub row_stream_function: Option<Arc<ScalarUDF>>,
    pub plans_definitions_as_written: bool,
    pub insert_targets_every_column: bool,
    /// Whether the name of a statement's target comes before a column's in a
    /// `SET` list.
    pub set_target_name_before_column: bool,
    pub implicit_output_names: Option<fn(&sqlparser::ast::Expr) -> Option<String>>,
    /// The host's plan of a `::` cast ([`ContextProvider::plan_double_colon_cast`]).
    pub double_colon_cast: Option<DoubleColonCast>,
    /// How a locking clause's `OF` names resolve.
    pub lock_of_names: LockOfNames,
    /// Each view-write resolution the planner asked for: the statement's
    /// event and the columns it writes. No target is a view here.
    pub dml_view_writes: Mutex<Vec<(DmlViewEvent, Vec<String>)>>,
}

impl MockSessionState {
    pub fn with_scalar_function(mut self, scalar_function: Arc<ScalarUDF>) -> Self {
        for alias in scalar_function.aliases() {
            self.scalar_functions
                .insert(alias.clone(), Arc::clone(&scalar_function));
        }
        self.scalar_functions
            .insert(scalar_function.name().to_string(), scalar_function);
        self
    }

    pub fn with_aggregate_function(
        mut self,
        aggregate_function: Arc<AggregateUDF>,
    ) -> Self {
        // TODO: change to to_string() if all the function name is converted to lowercase
        self.aggregate_functions.insert(
            aggregate_function.name().to_string().to_lowercase(),
            aggregate_function,
        );
        self
    }

    /// Implement a SQL/JSON grammar form, outside the callable functions.
    pub fn with_sql_json_function(
        mut self,
        form: SqlJsonFunction,
        function: Arc<ScalarUDF>,
    ) -> Self {
        self.sql_json_functions.insert(form, function);
        self
    }

    /// Implement a SQL/JSON aggregate form, outside the callable aggregates.
    pub fn with_sql_json_aggregate(
        mut self,
        form: SqlJsonAggregate,
        aggregate: Arc<AggregateUDF>,
    ) -> Self {
        self.sql_json_aggregates.insert(form, aggregate);
        self
    }

    /// Implement the `IS JSON` predicate for an item type and uniqueness,
    /// outside the callable functions.
    pub fn with_sql_json_predicate(
        mut self,
        item_type: SqlJsonItemType,
        unique_keys: bool,
        predicate: Arc<ScalarUDF>,
    ) -> Self {
        self.sql_json_predicates
            .insert((item_type, unique_keys), predicate);
        self
    }

    /// Read a call naming `keyword`, `quoted` or not, as `reading`.
    pub fn with_sql_json_keyword_call(
        mut self,
        keyword: SqlJsonKeyword,
        quoted: bool,
        reading: SqlJsonKeywordCall,
    ) -> Self {
        self.sql_json_keyword_calls.insert((keyword, quoted), reading);
        self
    }

    pub fn with_expr_planner(mut self, expr_planner: Arc<dyn ExprPlanner>) -> Self {
        self.expr_planners.push(expr_planner);
        self
    }
}

pub(crate) struct MockContextProvider {
    pub(crate) state: MockSessionState,
}

/// What an explicit `DEFAULT` on `sequence_rows.id` draws: a stand-in for
/// the host's `nextval`, recognizable in a plan.
pub const SEQUENCE_ROWS_DRAW: i64 = 9001;

impl ContextProvider for MockContextProvider {
    fn dml_generated_columns(
        &self,
        table: &ObjectName,
    ) -> Result<Option<DmlGeneratedColumns>> {
        let table_name = table
            .0
            .last()
            .and_then(|part| part.as_ident())
            .map(|ident| ident.value.as_str());
        if table_name == Some("generated_rows") {
            // `s` is stored as `a + 1`; it reads `a` and not `b`.
            return Ok(Some(DmlGeneratedColumns {
                columns: vec!["s".to_string()],
                generated_expressions: vec![(
                    "s".to_string(),
                    BoundSqlExpression::new(
                        col("a") + Expr::Literal(ScalarValue::Int32(Some(1)), None),
                    ),
                )],
                virtual_columns: Vec::new(),
                positional_columns: vec![
                    "a".to_string(),
                    "b".to_string(),
                    "s".to_string(),
                ],
                table_name: "generated_rows".to_string(),
                identity_always: Vec::new(),
                identity: Vec::new(),
                explicit_default_overrides: Vec::new(),
                on_null_defaults: Vec::new(),
            }));
        }
        if let Some(table_name @ ("virtual_rows" | "unused_virtual_rows")) = table_name {
            // `v` is virtual as `a + 1`. Only `virtual_rows` has a write
            // constraint requiring that value.
            let value = if table_name == "virtual_rows" {
                col("a") + Expr::Literal(ScalarValue::Int32(Some(1)), None)
            } else {
                Expr::Literal(ScalarValue::Int32(None), None)
            };
            return Ok(Some(DmlGeneratedColumns {
                columns: vec!["v".to_string()],
                generated_expressions: vec![(
                    "v".to_string(),
                    BoundSqlExpression::new(value),
                )],
                virtual_columns: vec!["v".to_string()],
                positional_columns: vec![
                    "a".to_string(),
                    "b".to_string(),
                    "v".to_string(),
                ],
                table_name: table_name.to_string(),
                identity_always: Vec::new(),
                identity: Vec::new(),
                explicit_default_overrides: Vec::new(),
                on_null_defaults: Vec::new(),
            }));
        }
        if table_name == Some("on_null_rows") {
            // `i` is `DEFAULT ON NULL 7`, which replaces an INSERT's NULL;
            // `u` is `DEFAULT ON NULL FOR INSERT AND UPDATE 8`, which replaces
            // an UPDATE's too. `"U"` would be another column.
            let on_null = |column: &str, default: i32, on_update: bool| OnNullDefault {
                column: column.to_string(),
                default: BoundSqlExpression::new(Expr::Literal(
                    ScalarValue::Int32(Some(default)),
                    None,
                )),
                on_update,
            };
            return Ok(Some(DmlGeneratedColumns {
                columns: Vec::new(),
                generated_expressions: Vec::new(),
                virtual_columns: Vec::new(),
                positional_columns: vec![
                    "a".to_string(),
                    "i".to_string(),
                    "u".to_string(),
                ],
                table_name: "on_null_rows".to_string(),
                identity_always: Vec::new(),
                identity: Vec::new(),
                explicit_default_overrides: Vec::new(),
                on_null_defaults: vec![
                    on_null("i", 7, false),
                    on_null("U", 9, true),
                    on_null("u", 8, true),
                ],
            }));
        }
        if table_name == Some("identity_rows") {
            // `id` is `GENERATED ALWAYS AS IDENTITY`: storage-generated as
            // `sequence_rows.id` is, and refusing a written value unless the
            // statement says `OVERRIDING ... VALUE`.
            return Ok(Some(DmlGeneratedColumns {
                columns: Vec::new(),
                generated_expressions: Vec::new(),
                virtual_columns: Vec::new(),
                positional_columns: vec!["id".to_string(), "v".to_string()],
                table_name: "identity_rows".to_string(),
                identity_always: vec!["id".to_string()],
                identity: vec!["id".to_string()],
                explicit_default_overrides: vec![(
                    "id".to_string(),
                    BoundSqlExpression::new(Expr::Literal(
                        ScalarValue::Int64(Some(SEQUENCE_ROWS_DRAW)),
                        None,
                    )),
                )],
                on_null_defaults: Vec::new(),
            }));
        }
        if table_name != Some("sequence_rows") {
            return Ok(None);
        }
        // `id` is sequence-backed: the host fills it when a write omits it,
        // so it has no planner default, and an explicit DEFAULT draws the
        // sequence through the override.
        Ok(Some(DmlGeneratedColumns {
            columns: Vec::new(),
            generated_expressions: Vec::new(),
            virtual_columns: Vec::new(),
            positional_columns: vec!["id".to_string(), "v".to_string()],
            table_name: "sequence_rows".to_string(),
            identity_always: Vec::new(),
            identity: Vec::new(),
            explicit_default_overrides: vec![(
                "id".to_string(),
                BoundSqlExpression::new(Expr::Literal(
                    ScalarValue::Int64(Some(SEQUENCE_ROWS_DRAW)),
                    None,
                )),
            )],
            on_null_defaults: Vec::new(),
        }))
    }

    fn is_set_returning_function(&self, name_parts: &[String]) -> bool {
        self.state
            .row_stream_function
            .as_ref()
            .is_some_and(|udf| name_parts == [udf.name()])
    }

    fn plan_set_returning_function(
        &self,
        name_parts: &[String],
        args: &[Expr],
        _variadic: bool,
        _schema: &datafusion_common::DFSchema,
        _definitions: Option<&[FieldRef]>,
        _definition: Option<&mut datafusion_sql::definition_plan::FunctionRelationCall>,
    ) -> Result<Option<datafusion_sql::planner::SetReturningColumns>> {
        Ok(self
            .state
            .row_stream_function
            .as_ref()
            .filter(|udf| name_parts == [udf.name()])
            .map(|udf| {
                datafusion_sql::planner::SetReturningColumns::Rows(
                    udf.call(args.to_vec()),
                )
            }))
    }

    fn plan_literal(&self, expr: Expr, span: sqlparser::tokenizer::Span) -> Result<Expr> {
        match self.state.literal_planner {
            Some(plan) => plan(expr, span),
            None => Ok(expr),
        }
    }

    fn plan_values_coercion(&self, rows: Vec<Vec<Expr>>) -> Result<Vec<Vec<Expr>>> {
        match self.state.values_coercion {
            Some(coerce) => coerce(rows),
            None => Ok(rows),
        }
    }

    fn plan_double_colon_cast(
        &self,
        expr: Expr,
        data_type: &DataType,
        field: Option<FieldRef>,
    ) -> Result<Option<Expr>> {
        match self.state.double_colon_cast {
            Some(plan) => plan(expr, data_type, field),
            None => Ok(None),
        }
    }

    fn plans_definitions_as_written(&self) -> bool {
        self.state.plans_definitions_as_written
    }

    fn lock_of_names(&self) -> LockOfNames {
        self.state.lock_of_names
    }

    fn resolve_dml_view_target(
        &self,
        _table: &ObjectName,
        event: DmlViewEvent,
        written_columns: &[Ident],
        _rule_relation: Option<&str>,
    ) -> Result<Option<ViewDmlTarget>> {
        let written = written_columns.iter().map(|column| column.value.clone());
        self.state
            .dml_view_writes
            .lock()
            .unwrap()
            .push((event, written.collect()));
        Ok(None)
    }

    fn set_target_name_before_column(&self) -> bool {
        self.state.set_target_name_before_column
    }

    fn insert_targets_every_column(&self) -> bool {
        self.state.insert_targets_every_column
    }

    fn implicit_output_column_name(&self, expr: &sqlparser::ast::Expr) -> Option<String> {
        self.state.implicit_output_names.and_then(|name| name(expr))
    }

    fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
        let schema = match name.table() {
            "test" => Ok(Schema::new(vec![
                Field::new("t_date32", DataType::Date32, false),
                Field::new("t_date64", DataType::Date64, false),
            ])),
            "j1" => Ok(Schema::new(vec![
                Field::new("j1_id", DataType::Int32, false),
                Field::new("j1_string", DataType::Utf8, false),
            ])),
            "j2" => Ok(Schema::new(vec![
                Field::new("j2_id", DataType::Int32, false),
                Field::new("j2_string", DataType::Utf8, false),
            ])),
            "j3" => Ok(Schema::new(vec![
                Field::new("j3_id", DataType::Int32, false),
                Field::new("j3_string", DataType::Utf8, false),
            ])),
            // A table whose columns carry declared defaults, for the planner
            // paths that resolve DEFAULT against the catalog. Kept separate
            // from `person` so those defaults do not rewrite every INSERT
            // snapshot that table appears in.
            "column_defaults" => Ok(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("tag", DataType::Utf8, true),
                Field::new("age", DataType::Int32, true),
            ])),
            "FOLDED_ROWS" => Ok(Schema::new(vec![
                Field::new("N", DataType::Int32, true),
                Field::new("n", DataType::Utf8, true),
            ])),
            // A column whose SQL type rides field metadata over its Arrow
            // carrier, as a host's extension types do.
            "typed_columns" => Ok(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("j", DataType::Utf8, true).with_metadata(HashMap::from([(
                    "pg_type".to_string(),
                    "json".to_string(),
                )])),
            ])),
            "sequence_rows" | "identity_rows" => Ok(Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("v", DataType::Utf8, true),
            ])),
            "generated_rows" => Ok(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("s", DataType::Int32, true),
            ])),
            "virtual_rows" | "unused_virtual_rows" => Ok(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("v", DataType::Int32, true),
            ])),
            "on_null_rows" => Ok(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("i", DataType::Int32, true),
                Field::new("u", DataType::Int32, true),
            ])),
            "test_decimal" => Ok(Schema::new(vec![
                Field::new("id", DataType::Int32, false),
                Field::new("price", DataType::Decimal128(10, 2), false),
            ])),
            "person" => Ok(Schema::new(vec![
                Field::new("id", DataType::UInt32, false),
                Field::new("first_name", DataType::Utf8, false),
                Field::new("last_name", DataType::Utf8, false),
                Field::new("age", DataType::Int32, false),
                Field::new("state", DataType::Utf8, false),
                Field::new("salary", DataType::Float64, false),
                Field::new(
                    "birth_date",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("😀", DataType::Int32, false),
            ])),
            "person_quoted_cols" => Ok(Schema::new(vec![
                Field::new("id", DataType::UInt32, false),
                Field::new("First Name", DataType::Utf8, false),
                Field::new("Last Name", DataType::Utf8, false),
                Field::new("Age", DataType::Int32, false),
                Field::new("State", DataType::Utf8, false),
                Field::new("Salary", DataType::Float64, false),
                Field::new(
                    "Birth Date",
                    DataType::Timestamp(TimeUnit::Nanosecond, None),
                    false,
                ),
                Field::new("😀", DataType::Int32, false),
            ])),
            "person_with_uuid_extension" => Ok(Schema::new(vec![
                Field::new("id", DataType::FixedSizeBinary(16), false).with_metadata(
                    [("ARROW:extension:name".to_string(), "arrow.uuid".to_string())]
                        .into(),
                ),
                Field::new("first_name", DataType::Utf8, false),
                Field::new("last_name", DataType::Utf8, false),
            ])),
            "orders" => Ok(Schema::new(vec![
                Field::new("order_id", DataType::UInt32, false),
                Field::new("customer_id", DataType::UInt32, false),
                Field::new("o_item_id", DataType::Utf8, false),
                Field::new("qty", DataType::Int32, false),
                Field::new("price", DataType::Float64, false),
                Field::new("delivered", DataType::Boolean, false),
            ])),
            "array" => Ok(Schema::new(vec![
                Field::new(
                    "left",
                    DataType::List(Arc::new(Field::new_list_field(
                        DataType::Int64,
                        true,
                    ))),
                    false,
                ),
                Field::new(
                    "right",
                    DataType::List(Arc::new(Field::new_list_field(
                        DataType::Int64,
                        true,
                    ))),
                    false,
                ),
            ])),
            "lineitem" => Ok(Schema::new(vec![
                Field::new("l_item_id", DataType::UInt32, false),
                Field::new("l_description", DataType::Utf8, false),
                Field::new("price", DataType::Float64, false),
            ])),
            "aggregate_test_100" => Ok(Schema::new(vec![
                Field::new("c1", DataType::Utf8, false),
                Field::new("c2", DataType::UInt32, false),
                Field::new("c3", DataType::Int8, false),
                Field::new("c4", DataType::Int16, false),
                Field::new("c5", DataType::Int32, false),
                Field::new("c6", DataType::Int64, false),
                Field::new("c7", DataType::UInt8, false),
                Field::new("c8", DataType::UInt16, false),
                Field::new("c9", DataType::UInt32, false),
                Field::new("c10", DataType::UInt64, false),
                Field::new("c11", DataType::Float32, false),
                Field::new("c12", DataType::Float64, false),
                Field::new("c13", DataType::Utf8, false),
            ])),
            "UPPERCASE_test" => Ok(Schema::new(vec![
                Field::new("Id", DataType::UInt32, false),
                Field::new("lower", DataType::UInt32, false),
            ])),
            "unnest_table" => Ok(Schema::new(vec![
                Field::new(
                    "array_col",
                    DataType::List(Arc::new(Field::new_list_field(
                        DataType::Int64,
                        true,
                    ))),
                    false,
                ),
                Field::new(
                    "struct_col",
                    DataType::Struct(Fields::from(vec![
                        Field::new("field1", DataType::Int64, true),
                        Field::new("field2", DataType::Utf8, true),
                    ])),
                    false,
                ),
            ])),
            _ => plan_err!("No table named: {} found", name.table()),
        };

        match schema {
            Ok(t) => Ok(Arc::new(
                EmptyTable::new(Arc::new(t))
                    .with_column_defaults(column_defaults(name.table()))
                    .with_unique_indexes(unique_indexes(name.table())),
            )),
            Err(e) => Err(e),
        }
    }

    fn get_create_table_like_source(
        &self,
        name: TableReference,
        options: CreateTableLikeOptions,
    ) -> Result<CreateTableLikeSource> {
        let names: &[(&str, DataType)] = match name.table() {
            "like_left" => &[
                ("left_key", DataType::Int32),
                ("left_value", DataType::Utf8),
            ],
            "like_right" => &[
                ("right_value", DataType::Boolean),
                ("right_key", DataType::Int64),
            ],
            _ => return plan_err!("No CREATE TABLE LIKE source named: {}", name.table()),
        };

        // Encode the received option set into otherwise opaque Arrow metadata.
        // The integration tests can then prove that ordered SQL options were
        // collapsed before the provider call without exposing parser types in
        // this interface.
        let option_metadata = [
            ("like.defaults", options.defaults),
            ("like.constraints", options.constraints),
            ("like.indexes", options.indexes),
            ("like.identity", options.identity),
            ("like.generated", options.generated),
            ("like.comments", options.comments),
            ("like.storage", options.storage),
        ]
        .into_iter()
        .map(|(name, enabled)| (name.to_string(), enabled.to_string()))
        .collect::<HashMap<_, _>>();
        let fields = names
            .iter()
            .map(|(name, data_type)| {
                Arc::new(
                    Field::new(*name, data_type.clone(), false)
                        .with_metadata(option_metadata.clone()),
                )
            })
            .collect::<Vec<_>>();

        let mut constraints = Vec::new();
        if options.constraints {
            constraints.push(Constraint::Check {
                name: Some(format!("{}_check", name.table())),
                expr: format!("{} IS NOT NULL", names[0].0),
                referenced_columns: vec![names[0].0.to_string()],
                enforced: Some(true),
            });
        }
        if options.indexes {
            constraints.push(Constraint::PrimaryKey(vec![0]));
            constraints.push(Constraint::Unique {
                columns: vec![1],
                nulls_distinct: NullsDistinct::Distinct,
            });
        }
        let default_value = match names[1].1 {
            DataType::Utf8 => ScalarValue::Utf8(Some("copied".to_string())),
            DataType::Int64 => ScalarValue::Int64(Some(42)),
            ref data_type => {
                unreachable!("test LIKE source has no default for {data_type}")
            }
        };
        let column_defaults = if options.defaults {
            vec![(names[1].0.to_string(), Expr::Literal(default_value, None))]
        } else {
            Vec::new()
        };

        Ok(CreateTableLikeSource {
            schema: Arc::new(Schema::new(fields)),
            constraints: Constraints::new_unverified(constraints),
            column_defaults,
            generated_expressions: Vec::new(),
        })
    }

    fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
        self.state.scalar_functions.get(name).cloned()
    }

    fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
        self.state
            .aggregate_functions
            .get(name)
            .cloned()
            .or_else(|| standard_aggregate(name))
    }

    fn get_sql_json_function(&self, function: SqlJsonFunction) -> Option<Arc<ScalarUDF>> {
        self.state.sql_json_functions.get(&function).cloned()
    }

    fn get_sql_json_aggregate(
        &self,
        aggregate: SqlJsonAggregate,
    ) -> Option<Arc<AggregateUDF>> {
        self.state.sql_json_aggregates.get(&aggregate).cloned()
    }

    fn get_sql_json_predicate(
        &self,
        item_type: SqlJsonItemType,
        unique_keys: bool,
    ) -> Option<Arc<ScalarUDF>> {
        self.state
            .sql_json_predicates
            .get(&(item_type, unique_keys))
            .cloned()
    }

    fn sql_json_keyword_call(
        &self,
        keyword: SqlJsonKeyword,
        quoted: Option<&str>,
    ) -> Result<SqlJsonKeywordCall> {
        Ok(self
            .state
            .sql_json_keyword_calls
            .get(&(keyword, quoted.is_some()))
            .copied()
            .unwrap_or(SqlJsonKeywordCall::Call))
    }

    fn get_variable_type(&self, _: &[String]) -> Option<DataType> {
        unimplemented!()
    }

    fn get_window_meta(&self, name: &str) -> Option<Arc<WindowUDF>> {
        standard_window_function(name)
    }

    fn options(&self) -> &ConfigOptions {
        &self.state.config_options
    }

    fn get_file_type(&self, _ext: &str) -> Result<Arc<dyn FileType>> {
        Ok(Arc::new(MockCsvType {}))
    }

    fn create_cte_work_table(
        &self,
        _name: &str,
        schema: SchemaRef,
    ) -> Result<Arc<dyn TableSource>> {
        Ok(Arc::new(EmptyTable::new(schema)))
    }

    fn udf_names(&self) -> Vec<String> {
        self.state.scalar_functions.keys().cloned().collect()
    }

    fn udaf_names(&self) -> Vec<String> {
        self.state.aggregate_functions.keys().cloned().collect()
    }

    fn udwf_names(&self) -> Vec<String> {
        Vec::new()
    }

    fn get_expr_planners(&self) -> &[Arc<dyn ExprPlanner>] {
        &self.state.expr_planners
    }

    fn get_type_planner(&self) -> Option<Arc<dyn TypePlanner>> {
        if let Some(type_planner) = &self.state.type_planner {
            Some(Arc::clone(type_planner))
        } else {
            None
        }
    }
}

/// The aggregates every host has, which the planner may name itself: a test
/// registers one only to replace it.
fn standard_aggregate(name: &str) -> Option<Arc<AggregateUDF>> {
    match name {
        "avg" => Some(avg_udaf()),
        "count" => Some(count_udaf()),
        "max" => Some(max_udaf()),
        "min" => Some(min_udaf()),
        "sum" => Some(sum_udaf()),
        _ => None,
    }
}

/// The ranking window functions every host has.
fn standard_window_function(name: &str) -> Option<Arc<WindowUDF>> {
    let name = match name {
        "rank" => "rank",
        "row_number" => "row_number",
        _ => return None,
    };
    Some(Arc::new(WindowUDF::new_from_impl(Ranking {
        name,
        signature: Signature::nullary(Volatility::Immutable),
    })))
}

/// A ranking window function the planner binds and never runs.
#[derive(Debug, PartialEq, Eq, Hash)]
struct Ranking {
    name: &'static str,
    signature: Signature,
}

impl WindowUDFImpl for Ranking {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn partition_evaluator(
        &self,
        _: PartitionEvaluatorArgs,
    ) -> Result<Box<dyn PartitionEvaluator>> {
        internal_err!("{} is only planned in these tests", self.name)
    }

    fn field(&self, _: WindowUDFFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(Field::new(self.name, DataType::UInt64, false)))
    }
}

/// Declared column defaults the planner resolves `DEFAULT` against, for the
/// tables whose tests need one.
fn column_defaults(table: &str) -> HashMap<String, Expr> {
    match table {
        "column_defaults" => HashMap::from([(
            "age".to_string(),
            Expr::Literal(ScalarValue::Int32(Some(42)), None),
        )]),
        _ => HashMap::new(),
    }
}

/// The unique indexes an `ON CONFLICT` clause may infer, for the tables
/// whose tests write one. `person` has two over `id` and a partial one.
fn unique_indexes(table: &str) -> Vec<UniqueIndexArbiter> {
    let index = |id, name: &str, key_exprs, predicate| UniqueIndexArbiter {
        id,
        name: name.to_string(),
        key_exprs,
        predicate,
        deferrable: false,
    };
    match table {
        "person" => vec![
            index(1, "person_pkey", vec![col("id")], None),
            index(2, "person_id", vec![col("id")], None),
            index(
                3,
                "person_name",
                vec![col("first_name"), col("last_name")],
                None,
            ),
            index(
                4,
                "person_age",
                vec![col("age")],
                Some(col("age").gt(lit(20_i32))),
            ),
        ],
        "generated_rows" | "virtual_rows" => {
            vec![index(5, "rows_pkey", vec![col("a")], None)]
        }
        _ => Vec::new(),
    }
}

struct EmptyTable {
    table_schema: SchemaRef,
    column_defaults: HashMap<String, Expr>,
    unique_indexes: Vec<UniqueIndexArbiter>,
}

impl EmptyTable {
    fn new(table_schema: SchemaRef) -> Self {
        Self {
            table_schema,
            column_defaults: HashMap::new(),
            unique_indexes: Vec::new(),
        }
    }

    fn with_unique_indexes(mut self, unique_indexes: Vec<UniqueIndexArbiter>) -> Self {
        self.unique_indexes = unique_indexes;
        self
    }

    fn with_column_defaults(mut self, column_defaults: HashMap<String, Expr>) -> Self {
        self.column_defaults = column_defaults;
        self
    }
}

impl TableSource for EmptyTable {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.table_schema)
    }

    fn get_column_default(&self, column: &str) -> Option<&Expr> {
        self.column_defaults.get(column)
    }

    fn unique_index_arbiters(&self) -> &[UniqueIndexArbiter] {
        &self.unique_indexes
    }
}
