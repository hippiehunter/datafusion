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

//! Planning of the SQL/JSON function forms.
//!
//! `JSON_VALUE`, `JSON_QUERY`, `JSON_EXISTS` and the SQL/JSON constructors
//! carry their behaviour in clauses (`PASSING`, `RETURNING`, the array
//! wrapper, the quotes mode, `ON EMPTY` / `ON ERROR`, `ABSENT ON NULL`,
//! `WITH UNIQUE KEYS`) rather than in ordinary arguments. Those clauses are
//! resolved here into the positional arguments of the function the context
//! provider registers for each form, and the declared `RETURNING` type becomes
//! the cast around the call — so the document is built once and typed after.
//!
//! Without `RETURNING`, constructors choose JSONB when a direct input has
//! JSONB type identity, and JSON otherwise. Inspect the input before member
//! rendering erases its identity; the query form of `JSON_ARRAY` likewise
//! uses the subquery's original result field.

use std::collections::BTreeMap;

use arrow::datatypes::{DataType, Field};
use datafusion_common::error::{
    sqlstate_datafusion_err, sqlstate_datafusion_err_with_hint,
};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    DFSchema, Result, ScalarValue, internal_err, not_impl_err, plan_err,
};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::logical_plan::SQL_JSON_RETURNING_METADATA_PREFIX;
use datafusion_expr::{Expr, ExprSchemable, WindowFunctionDefinition, lit};
use sqlparser::ast::{
    CastKind, DataType as SQLDataType, DuplicateTreatment, Expr as SQLExpr,
    ExprWithAlias, Function as SQLFunction, FunctionArg, FunctionArgExpr,
    FunctionArgumentClause, FunctionArgumentList, FunctionArguments, JsonEncoding,
    JsonFormatClause, JsonNullClause, JsonOnBehavior, JsonPredicateUniqueKeyConstraint,
    JsonQueryWrapper, JsonQuotesBehavior, JsonQuotesClause, OrderByExpr, Spanned,
};

use crate::planner::{PlannerContext, RawWindowExpr, SqlToRel};
use crate::utils::convert_parser_span;

/// The clauses a SQL/JSON call carries.
#[derive(Default)]
struct SqlJsonClauses {
    returning: Option<SQLDataType>,
    /// The `FORMAT JSON [ENCODING ...]` qualifying the `RETURNING` type.
    returning_format: Option<JsonFormatClause>,
    wrapper: Option<JsonQueryWrapper>,
    quotes: Option<JsonQuotesClause>,
    on_empty: Option<JsonOnBehavior>,
    on_error: Option<JsonOnBehavior>,
    passing: Vec<ExprWithAlias>,
    absent_on_null: Option<bool>,
    unique_keys: bool,
    order_by: Vec<OrderByExpr>,
}

impl SqlJsonClauses {
    fn collect(clauses: &[FunctionArgumentClause]) -> Result<Self> {
        let mut collected = Self::default();
        for clause in clauses {
            match clause {
                FunctionArgumentClause::JsonReturningClause(returning) => {
                    collected.returning = Some(returning.data_type.clone());
                    collected.returning_format = returning.format.clone();
                }
                FunctionArgumentClause::JsonQueryWrapper(wrapper) => {
                    collected.wrapper = Some(wrapper.clone());
                }
                FunctionArgumentClause::JsonQuotes(quotes) => {
                    collected.quotes = Some(quotes.clone());
                }
                FunctionArgumentClause::JsonOnEmpty(behavior) => {
                    collected.on_empty = Some(behavior.clone());
                }
                FunctionArgumentClause::JsonOnError(behavior) => {
                    collected.on_error = Some(behavior.clone());
                }
                FunctionArgumentClause::JsonPassing(bindings)
                | FunctionArgumentClause::OracleJsonPassing(bindings) => {
                    collected.passing = bindings.clone();
                }
                FunctionArgumentClause::JsonNullClause(JsonNullClause::AbsentOnNull) => {
                    collected.absent_on_null = Some(true);
                }
                FunctionArgumentClause::JsonNullClause(JsonNullClause::NullOnNull) => {
                    collected.absent_on_null = Some(false);
                }
                FunctionArgumentClause::JsonUniqueKeys(constraint) => {
                    collected.unique_keys = matches!(
                        constraint,
                        JsonPredicateUniqueKeyConstraint::WithUniqueKeys
                    );
                }
                FunctionArgumentClause::OrderBy(order_by) => {
                    collected.order_by = order_by.clone();
                }
                FunctionArgumentClause::UsingNcharCs
                | FunctionArgumentClause::JsonPretty
                | FunctionArgumentClause::JsonAscii
                | FunctionArgumentClause::JsonTruncate
                | FunctionArgumentClause::VectorReturning { .. }
                | FunctionArgumentClause::JsonScalarNullPolicy(_)
                | FunctionArgumentClause::JsonOrdered
                | FunctionArgumentClause::JsonExtended => {
                    return not_impl_err!(
                        "Oracle SQL/JSON clause requires dialect expression lowering: {clause}"
                    );
                }
                _ => {}
            }
        }
        Ok(collected)
    }
}

/// The spelling each `ON EMPTY` / `ON ERROR` behaviour reaches the function as.
fn behavior_name(behavior: &JsonOnBehavior) -> &'static str {
    match behavior {
        JsonOnBehavior::Null => "null",
        JsonOnBehavior::Error => "error",
        JsonOnBehavior::Default(_) => "default",
        JsonOnBehavior::EmptyArray => "empty_array",
        JsonOnBehavior::EmptyObject => "empty_object",
        JsonOnBehavior::True => "true",
        JsonOnBehavior::False => "false",
        JsonOnBehavior::Unknown => "unknown",
    }
}

fn wrapper_name(wrapper: &JsonQueryWrapper) -> &'static str {
    match wrapper {
        JsonQueryWrapper::Without | JsonQueryWrapper::WithoutArray => "without",
        JsonQueryWrapper::WithConditional | JsonQueryWrapper::WithConditionalArray => {
            "conditional"
        }
        JsonQueryWrapper::With
        | JsonQueryWrapper::WithArray
        | JsonQueryWrapper::WithUnconditional
        | JsonQueryWrapper::WithUnconditionalArray => "unconditional",
    }
}

fn null_text() -> Expr {
    lit(ScalarValue::Utf8(None))
}

/// A character or bit string type without the length it declares: the type
/// every value of that kind converts to whole. Any other type is returned as
/// it is, a user-named type without its modifiers.
fn without_declared_length(data_type: &SQLDataType) -> SQLDataType {
    match data_type {
        SQLDataType::Character(_)
        | SQLDataType::Char(_)
        | SQLDataType::CharacterVarying(_)
        | SQLDataType::CharVarying(_)
        | SQLDataType::Varchar(_)
        | SQLDataType::Nvarchar(_)
        | SQLDataType::Nchar(_)
        | SQLDataType::Varchar2(_) => SQLDataType::Text,
        SQLDataType::Bit(_) | SQLDataType::BitVarying(_) | SQLDataType::VarBit(_) => {
            SQLDataType::BitVarying(None)
        }
        SQLDataType::Custom(name, modifiers) if !modifiers.is_empty() => {
            SQLDataType::Custom(name.clone(), Vec::new())
        }
        other => other.clone(),
    }
}

/// One SQL/JSON call's arguments, split by the shape the form takes. Each
/// value is as written, with the `FORMAT JSON` clause it carries.
struct SqlJsonArguments {
    values: Vec<SQLExpr>,
    pairs: Vec<(SQLExpr, SQLExpr)>,
    subquery: Option<SQLExpr>,
}

impl SqlJsonArguments {
    fn collect(args: &[FunctionArg]) -> Result<Self> {
        let mut collected = Self {
            values: Vec::new(),
            pairs: Vec::new(),
            subquery: None,
        };
        for arg in args {
            match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(value)) => {
                    collected.values.push(value.clone());
                }
                FunctionArg::ExprNamed {
                    name,
                    arg: FunctionArgExpr::Expr(value),
                    ..
                } => collected.pairs.push((name.clone(), value.clone())),
                FunctionArg::Named {
                    name,
                    arg: FunctionArgExpr::Expr(value),
                    ..
                } => collected.pairs.push((
                    SQLExpr::Value(
                        sqlparser::ast::Value::SingleQuotedString(name.value.clone())
                            .into(),
                    ),
                    value.clone(),
                )),
                FunctionArg::Unnamed(FunctionArgExpr::Query(query)) => {
                    collected.subquery = Some(SQLExpr::Subquery(query.clone()));
                }
                other => {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!("syntax error at or near \"{other}\""),
                    ));
                }
            }
        }
        Ok(collected)
    }

    /// Whether the first value carries `FORMAT JSON ENCODING ...`.
    fn first_value_has_encoding(&self) -> bool {
        matches!(
            self.values.first(),
            Some(SQLExpr::JsonFormatted(formatted)) if formatted.format.encoding.is_some()
        )
    }
}

/// The expression `expr FORMAT JSON [ENCODING ...]` qualifies, or `expr`.
fn without_format(expr: &SQLExpr) -> &SQLExpr {
    match expr {
        SQLExpr::JsonFormatted(formatted) => formatted.expr.as_ref(),
        other => other,
    }
}

/// The PostgreSQL name of a JSON encoding: the standard ones in upper case, a
/// quoted name as written and an unquoted one folded to lower case.
fn json_encoding_name(encoding: &JsonEncoding) -> String {
    match encoding {
        JsonEncoding::Custom(name) if name.quote_style.is_some() => name.value.clone(),
        JsonEncoding::Custom(name) => name.value.to_lowercase(),
        standard => standard.to_string(),
    }
}

impl SqlToRel<'_> {
    /// Plan a SQL/JSON function form, or return `None` when the call is not
    /// one — including the PostgreSQL `json_object(text[])` function, which
    /// only shares the constructor's name.
    pub(super) fn plan_sql_json_function(
        &self,
        name: &str,
        function: &SQLFunction,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        let name = name.to_ascii_lowercase();
        if !matches!(
            name.as_str(),
            "json"
                | "json_scalar"
                | "json_serialize"
                | "json_object"
                | "json_array"
                | "json_arrayagg"
                | "json_objectagg"
                | "json_value"
                | "json_query"
                | "json_exists"
                | "json_equal"
        ) {
            return Ok(None);
        }
        // The SQL/JSON forms are grammar: only the unquoted, unqualified
        // keyword is one. `"json_arrayagg"(x)` and
        // `pg_catalog.json_arrayagg(x)` call whatever function the name
        // resolves to, as PostgreSQL reads them.
        let [part] = function.name.0.as_slice() else {
            return Ok(None);
        };
        if part.as_ident().is_none_or(|ident| ident.quote_style.is_some()) {
            return Ok(None);
        }
        let FunctionArguments::List(list) = &function.args else {
            return Ok(None);
        };
        if name == "json_equal" {
            return self.plan_json_equal(list, schema, planner_context);
        }
        let clauses = SqlJsonClauses::collect(&list.clauses)?;
        // `json_object(text[])` is a distinct PostgreSQL function sharing the
        // constructor's name; only the SQL/JSON spelling is planned here.
        if name == "json_object"
            && !list.args.is_empty()
            && !list.args.iter().any(|arg| {
                matches!(
                    arg,
                    FunctionArg::Named { .. } | FunctionArg::ExprNamed { .. }
                )
            })
            && clauses.returning.is_none()
            && clauses.absent_on_null.is_none()
            && !clauses.unique_keys
        {
            return Ok(None);
        }
        self.check_returning_format(&clauses)?;
        // The SQL/JSON aggregates take no DISTINCT: PostgreSQL's grammar has
        // no place for it.
        if matches!(name.as_str(), "json_arrayagg" | "json_objectagg")
            && matches!(list.duplicate_treatment, Some(DuplicateTreatment::Distinct))
        {
            return Err(sqlstate_datafusion_err(
                "42601",
                "syntax error at or near \"DISTINCT\"",
            ));
        }
        let arguments = SqlJsonArguments::collect(&list.args)?;

        let (planned, constructor_jsonb) = match name.as_str() {
            "json_value" | "json_query" | "json_exists" => (
                self.plan_sql_json_query_function(
                    &name,
                    &arguments,
                    &clauses,
                    schema,
                    planner_context,
                )?,
                false,
            ),
            "json_arrayagg" | "json_objectagg" => self.plan_sql_json_aggregate(
                &name,
                function,
                &arguments,
                &clauses,
                schema,
                planner_context,
            )?,
            _ => self.plan_sql_json_constructor(
                &name,
                &arguments,
                &clauses,
                schema,
                planner_context,
            )?,
        };
        Ok(Some(self.cast_sql_json_result(
            planned,
            &name,
            &clauses,
            schema,
            constructor_jsonb,
        )?))
    }

    /// The declared result type is applied outside the call: the function
    /// renders the document as text and the cast gives it the requested type.
    /// A coercion failure the `ON ERROR` clause must catch is decided inside
    /// the function, which is why it also receives the type name.
    fn cast_sql_json_result(
        &self,
        expr: Expr,
        name: &str,
        clauses: &SqlJsonClauses,
        schema: &DFSchema,
        constructor_jsonb: bool,
    ) -> Result<Expr> {
        let target = match (&clauses.returning, name) {
            (Some(data_type), _) => data_type.clone(),
            (None, "json_value" | "json_exists" | "json_serialize") => return Ok(expr),
            (None, "json_query") => SQLDataType::JSONB,
            (None, _) if constructor_jsonb => SQLDataType::JSONB,
            (None, _) => SQLDataType::JSON,
        };
        // A constructed document reaches bytea as its UTF8 bytes; there is no
        // json-to-bytea cast. JSON_VALUE and JSON_QUERY coerce their result
        // through bytea's input function, which the cast is.
        if !matches!(name, "json_value" | "json_query" | "json_exists")
            && self.is_bytea_type(&target)?
        {
            let text = self.finish_cast_expr(
                expr,
                &SQLDataType::Text,
                CastKind::Cast,
                None,
                schema,
            )?;
            let Some(convert_to) = self.context_provider.get_function_meta("convert_to")
            else {
                return internal_err!(
                    "SQL/JSON RETURNING bytea requires the 'convert_to' function"
                );
            };
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                convert_to,
                vec![text, lit("UTF8")],
            )));
        }
        self.finish_cast_expr(expr, &target, CastKind::Cast, None, schema)
    }

    /// Whether a written type is `bytea`, as the type planner spells it.
    fn is_bytea_type(&self, data_type: &SQLDataType) -> Result<bool> {
        if matches!(data_type, SQLDataType::Bytea) {
            return Ok(true);
        }
        let canonical = match self.context_provider.get_type_planner() {
            Some(type_planner) => type_planner.canonical_type_spelling(data_type)?,
            None => None,
        };
        Ok(matches!(canonical, Some(SQLDataType::Bytea)))
    }

    /// PostgreSQL's rules for `RETURNING type FORMAT JSON ENCODING name`: the
    /// encoding is one it knows, the type is `bytea`, and the encoding UTF8.
    fn check_returning_format(&self, clauses: &SqlJsonClauses) -> Result<()> {
        let (Some(returning), Some(format)) =
            (&clauses.returning, &clauses.returning_format)
        else {
            return Ok(());
        };
        let Some(encoding) = &format.encoding else {
            return Ok(());
        };
        if let JsonEncoding::Custom(_) = encoding {
            return Err(sqlstate_datafusion_err(
                "22023",
                format!("unrecognized JSON encoding: {}", json_encoding_name(encoding)),
            ));
        }
        if !self.is_bytea_type(returning)? {
            return Err(sqlstate_datafusion_err(
                "0A000",
                "cannot set JSON encoding for non-bytea output types",
            ));
        }
        if !matches!(encoding, JsonEncoding::Utf8) {
            return Err(sqlstate_datafusion_err_with_hint(
                "0A000",
                "unsupported JSON encoding",
                "Only UTF8 JSON encoding is supported.",
            ));
        }
        Ok(())
    }

    /// `PASSING v AS n, ...` becomes the `vars` object the jsonpath evaluator
    /// takes, built so each binding keeps the JSON type its SQL type maps to —
    /// a text binding is a JSON string, never a number.
    pub(crate) fn plan_passing_variables(
        &self,
        bindings: &[ExprWithAlias],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if bindings.is_empty() {
            return Ok(null_text());
        }
        let mut args = Vec::with_capacity(bindings.len() * 2);
        for binding in bindings {
            let name = match &binding.alias {
                Some(alias) => alias.value.clone(),
                None => binding.expr.to_string(),
            };
            args.push(lit(name));
            args.push(self.sql_expr_to_logical_expr(
                &binding.expr,
                schema,
                planner_context,
            )?);
        }
        self.sql_json_function_call("jsonb_build_object", args)
    }

    /// The `RETURNING` type as a query function receives it: the written
    /// name, carrying the declared type's field metadata under
    /// [`SQL_JSON_RETURNING_METADATA_PREFIX`]. The function coerces the
    /// selected item by the type's input rules so a failure reaches the
    /// `ON ERROR` clause; the metadata lets the context provider's analysis
    /// bind the rules only its catalog knows, such as a domain's constraints.
    fn returning_type_literal(&self, data_type: &SQLDataType) -> Result<Expr> {
        let spelled = match self.context_provider.get_type_planner() {
            Some(type_planner) => type_planner
                .canonical_type_spelling(data_type)?
                .unwrap_or_else(|| data_type.clone()),
            None => data_type.clone(),
        };
        let target = self.written_cast_target(&spelled)?;
        let metadata: BTreeMap<String, String> = target
            .metadata()
            .iter()
            .map(|(key, value)| {
                (
                    format!("{SQL_JSON_RETURNING_METADATA_PREFIX}{key}"),
                    value.clone(),
                )
            })
            .collect();
        Ok(Expr::Literal(
            ScalarValue::Utf8(Some(data_type.to_string())),
            (!metadata.is_empty()).then(|| FieldMetadata::new(metadata)),
        ))
    }

    fn sql_json_function_call(&self, name: &str, args: Vec<Expr>) -> Result<Expr> {
        let Some(func) = self.context_provider.get_function_meta(name) else {
            return not_impl_err!(
                "SQL/JSON requires the '{name}' function to be registered"
            );
        };
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(func, args)))
    }

    /// The `ON EMPTY` / `ON ERROR` pair each query function receives: the
    /// behaviour's name, then the value a `DEFAULT` behaviour substitutes,
    /// coerced to `returning`, the type the call returns.
    fn plan_behavior(
        &self,
        behavior: &Option<JsonOnBehavior>,
        returning: &SQLDataType,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, Expr)> {
        let name = match behavior {
            Some(behavior) => lit(behavior_name(behavior)),
            None => null_text(),
        };
        let default = match behavior {
            Some(JsonOnBehavior::Default(expr)) => self.plan_behavior_default(
                expr.as_ref(),
                returning,
                schema,
                planner_context,
            )?,
            _ => null_text(),
        };
        Ok((name, default))
    }

    /// A `DEFAULT` behaviour expression as a query function receives it.
    ///
    /// The expression is coerced to the `RETURNING` type by an explicit cast
    /// from its own type when the statement is planned, so a `DEFAULT` no
    /// cast converts is refused there and the value follows the cast's rules,
    /// not its text's. The function's result is text, so the cast value
    /// travels as its text and the cast around the call reads it back.
    ///
    /// A declared length is applied as an assignment applies it: a longer
    /// value is an error, where an explicit cast would cut it short. So the
    /// cast written here reaches the type without its length, and the
    /// function, which is given the type as declared, refuses the text the
    /// length does not admit.
    ///
    /// A NULL has nothing to cast. A `jsonb` expression is handed over as it
    /// is: the function reads its document by the `RETURNING` type's input,
    /// as it reads a selected item.
    pub(crate) fn plan_behavior_default(
        &self,
        expr: &SQLExpr,
        returning: &SQLDataType,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let default = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        if matches!(&default, Expr::Literal(value, _) if value.is_null()) {
            return Ok(null_text());
        }
        if self.is_jsonb_expr(&default, schema)? {
            return Ok(default);
        }
        let spelled = match self.context_provider.get_type_planner() {
            Some(type_planner) => type_planner
                .canonical_type_spelling(returning)?
                .unwrap_or_else(|| returning.clone()),
            None => returning.clone(),
        };
        let coerced = self.finish_cast_expr(
            default,
            &without_declared_length(&spelled),
            CastKind::Cast,
            None,
            schema,
        )?;
        self.finish_cast_expr(coerced, &SQLDataType::Text, CastKind::Cast, None, schema)
    }

    /// Whether `expr` is a `jsonb` value: its field carries the metadata the
    /// type planner declares `jsonb` with, on a binary carrier. A context
    /// provider that declares no `jsonb` type has no such expression.
    fn is_jsonb_expr(&self, expr: &Expr, schema: &DFSchema) -> Result<bool> {
        let (_, field) = expr.to_field(schema)?;
        self.is_jsonb_field(&field)
    }

    fn is_jsonb_field(&self, field: &Field) -> Result<bool> {
        let Ok(jsonb) = self.convert_data_type_to_field(&SQLDataType::JSONB) else {
            return Ok(false);
        };
        if jsonb.metadata().is_empty() {
            return Ok(false);
        }
        let binary = |data_type: &DataType| {
            matches!(
                data_type,
                DataType::Binary | DataType::LargeBinary | DataType::BinaryView
            )
        };
        Ok((field.data_type() == jsonb.data_type()
            || binary(field.data_type()) && binary(jsonb.data_type()))
            && jsonb
                .metadata()
                .iter()
                .all(|(key, value)| field.metadata().get(key) == Some(value)))
    }

    /// A member value of a SQL/JSON constructor or aggregate. Written
    /// `value FORMAT JSON [ENCODING UTF8]` it is the JSON document its
    /// character string spells, or its `bytea`'s UTF8 bytes spell, embedded as
    /// JSON; written without the clause it is the value, rendered as JSON by
    /// its type. As in PostgreSQL, the clause takes only a string type, an
    /// encoding only `bytea`, and the encoding only UTF8.
    fn plan_json_member(
        &self,
        value: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let SQLExpr::JsonFormatted(formatted) = value else {
            return self.sql_expr_to_logical_expr(value, schema, planner_context);
        };
        let value = self.sql_expr_to_logical_expr(
            formatted.expr.as_ref(),
            schema,
            planner_context,
        )?;
        if self.is_jsonb_expr(&value, schema)? {
            return Ok(value);
        }
        let (_, field) = value.to_field(schema)?;
        let text = match field.data_type() {
            DataType::Binary | DataType::LargeBinary | DataType::BinaryView => {
                match &formatted.format.encoding {
                    None | Some(JsonEncoding::Utf8) => {}
                    Some(encoding @ JsonEncoding::Custom(_)) => {
                        return Err(sqlstate_datafusion_err(
                            "22023",
                            format!(
                                "unrecognized JSON encoding: {}",
                                json_encoding_name(encoding)
                            ),
                        ));
                    }
                    Some(_) => {
                        return Err(sqlstate_datafusion_err_with_hint(
                            "0A000",
                            "unsupported JSON encoding",
                            "Only UTF8 JSON encoding is supported.",
                        ));
                    }
                }
                self.sql_json_function_call("convert_from", vec![value, lit("UTF8")])?
            }
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View | DataType::Null => {
                if formatted.format.encoding.is_some() {
                    return Err(sqlstate_datafusion_err(
                        "42804",
                        "JSON ENCODING clause is only allowed for bytea input type",
                    ));
                }
                value
            }
            _ => {
                return Err(sqlstate_datafusion_err(
                    "42804",
                    "cannot use non-string types with explicit FORMAT JSON clause",
                ));
            }
        };
        self.finish_cast_expr(text, &SQLDataType::JSON, CastKind::Cast, None, schema)
    }

    /// Oracle's condition `JSON_EQUAL(a, b [TRUE | FALSE | ERROR ON ERROR])`:
    /// the function the context provider registers as `json_equal`, with the
    /// `ON ERROR` behaviour, when the SQL writes one, as its third argument
    /// (`'true'`, `'false'` or `'error'`). Without one a document that does
    /// not parse makes the condition false. `None` when no such function is
    /// registered: the call is then an ordinary one.
    fn plan_json_equal(
        &self,
        list: &FunctionArgumentList,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        let Some(json_equal) = self.context_provider.get_function_meta("json_equal")
        else {
            return Ok(None);
        };
        let mut on_error = None;
        for clause in &list.clauses {
            match clause {
                FunctionArgumentClause::JsonOnError(
                    behavior @ (JsonOnBehavior::True
                    | JsonOnBehavior::False
                    | JsonOnBehavior::Error),
                ) if on_error.is_none() => on_error = Some(behavior_name(behavior)),
                other => {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        format!("JSON_EQUAL does not take the clause {other}"),
                    ));
                }
            }
        }
        if list.duplicate_treatment.is_some() {
            return Err(sqlstate_datafusion_err(
                "42601",
                "JSON_EQUAL takes no DISTINCT or ALL",
            ));
        }
        let [
            FunctionArg::Unnamed(FunctionArgExpr::Expr(left)),
            FunctionArg::Unnamed(FunctionArgExpr::Expr(right)),
        ] = list.args.as_slice()
        else {
            return plan_err!("JSON_EQUAL takes two expressions");
        };
        let mut args = vec![
            self.sql_expr_to_logical_expr(left, schema, planner_context)?,
            self.sql_expr_to_logical_expr(right, schema, planner_context)?,
        ];
        if let Some(behavior) = on_error {
            args.push(lit(behavior));
        }
        Ok(Some(Expr::ScalarFunction(ScalarFunction::new_udf(
            json_equal, args,
        ))))
    }

    fn plan_sql_json_query_function(
        &self,
        name: &str,
        arguments: &SqlJsonArguments,
        clauses: &SqlJsonClauses,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let [context_item, path] = arguments.values.as_slice() else {
            return plan_err!("{name} takes a context item and a path expression");
        };
        let mut args = vec![
            self.sql_expr_to_logical_expr(
                without_format(context_item),
                schema,
                planner_context,
            )?,
            self.sql_expr_to_logical_expr(path, schema, planner_context)?,
            self.plan_passing_variables(&clauses.passing, schema, planner_context)?,
        ];
        if name == "json_exists" {
            args.push(match &clauses.on_error {
                Some(behavior) => lit(behavior_name(behavior)),
                None => null_text(),
            });
            return self.sql_json_function_call(name, args);
        }
        // Without a clause JSON_VALUE returns text and JSON_QUERY jsonb.
        let result_type = match (&clauses.returning, name) {
            (Some(data_type), _) => data_type.clone(),
            (None, "json_query") => SQLDataType::JSONB,
            (None, _) => SQLDataType::Text,
        };
        let (on_error, on_error_default) =
            self.plan_behavior(&clauses.on_error, &result_type, schema, planner_context)?;
        let returning = match &clauses.returning {
            Some(data_type) => self.returning_type_literal(data_type)?,
            None => null_text(),
        };
        args.push(returning);
        if name == "json_query" {
            args.push(
                clauses
                    .wrapper
                    .as_ref()
                    .map_or_else(null_text, |wrapper| lit(wrapper_name(wrapper))),
            );
            args.push(clauses.quotes.as_ref().map_or_else(null_text, |quotes| {
                lit(match quotes.behavior {
                    JsonQuotesBehavior::Keep => "keep",
                    JsonQuotesBehavior::Omit => "omit",
                })
            }));
        }
        let (on_empty, on_empty_default) =
            self.plan_behavior(&clauses.on_empty, &result_type, schema, planner_context)?;
        args.extend([on_empty, on_empty_default, on_error, on_error_default]);
        self.sql_json_function_call(name, args)
    }

    fn plan_sql_json_constructor(
        &self,
        name: &str,
        arguments: &SqlJsonArguments,
        clauses: &SqlJsonClauses,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, bool)> {
        let first_value =
            |this: &Self, planner_context: &mut PlannerContext| match arguments
                .values
                .first()
            {
                Some(value) => this.sql_expr_to_logical_expr(
                    without_format(value),
                    schema,
                    planner_context,
                ),
                None => Ok(null_text()),
            };
        // `JSON_ARRAY` omits nulls unless told otherwise; `JSON_OBJECT` keeps
        // them unless told otherwise.
        let absent_on_null = clauses.absent_on_null.unwrap_or(name == "json_array");
        match name {
            "json" => {
                let value = first_value(self, planner_context)?;
                let jsonb = self.is_jsonb_expr(&value, schema)?;
                self.sql_json_function_call(
                    "json_constructor",
                    vec![
                        value,
                        lit(clauses.unique_keys),
                        lit(arguments.first_value_has_encoding()),
                    ],
                )
                .map(|expr| (expr, jsonb))
            }
            "json_scalar" => {
                let value = first_value(self, planner_context)?;
                let jsonb = self.is_jsonb_expr(&value, schema)?;
                self.sql_json_function_call("json_scalar_constructor", vec![value])
                    .map(|expr| (expr, jsonb))
            }
            "json_serialize" => {
                let value = first_value(self, planner_context)?;
                let returning = clauses
                    .returning
                    .as_ref()
                    .map_or_else(null_text, |data_type| lit(data_type.to_string()));
                self.sql_json_function_call(
                    "json_serialize_constructor",
                    vec![value, returning],
                )
                .map(|expr| (expr, false))
            }
            "json_object" => {
                let mut args = vec![lit(absent_on_null), lit(clauses.unique_keys)];
                let mut jsonb = false;
                for (key, value) in &arguments.pairs {
                    let key =
                        self.sql_expr_to_logical_expr(key, schema, planner_context)?;
                    let value = self.plan_json_member(value, schema, planner_context)?;
                    jsonb |= self.is_jsonb_expr(&key, schema)?
                        || self.is_jsonb_expr(&value, schema)?;
                    args.extend([key, value]);
                }
                self.sql_json_function_call("json_object_constructor", args)
                    .map(|expr| (expr, jsonb))
            }
            _ => {
                // `JSON_ARRAY(<query>)` aggregates the query's rows.
                if let Some(subquery) = &arguments.subquery {
                    return self.plan_sql_json_array_subquery(
                        subquery,
                        absent_on_null,
                        schema,
                        planner_context,
                    );
                }
                let mut args = vec![lit(absent_on_null)];
                let mut jsonb = false;
                for value in &arguments.values {
                    let value = self.plan_json_member(value, schema, planner_context)?;
                    jsonb |= self.is_jsonb_expr(&value, schema)?;
                    args.push(value);
                }
                self.sql_json_function_call("json_array_constructor", args)
                    .map(|expr| (expr, jsonb))
            }
        }
    }

    /// `JSON_ARRAY(<query>)`: the query's single output column feeds the array
    /// aggregate, so the whole result set builds one document.
    fn plan_sql_json_array_subquery(
        &self,
        subquery: &SQLExpr,
        absent_on_null: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, bool)> {
        let SQLExpr::Subquery(query) = subquery else {
            return plan_err!("JSON_ARRAY expects a query or a value list");
        };
        let Some(aggregate) = self.context_provider.get_aggregate_meta("json_arrayagg")
        else {
            return not_impl_err!(
                "SQL/JSON requires the 'json_arrayagg' aggregate to be registered"
            );
        };
        let (expr, input_field) = self.plan_scalar_subquery_aggregate(
            query.as_ref(),
            aggregate,
            vec![lit(absent_on_null)],
            Some("json_member_value"),
            schema,
            planner_context,
        )?;
        Ok((expr, self.is_jsonb_field(&input_field)?))
    }

    /// `JSON_ARRAYAGG(value ...)` and `JSON_OBJECTAGG(key : value ...)` as a
    /// call of the aggregate the context provider registers under the same
    /// name, its clauses as arguments: `JSON_ARRAYAGG` takes the rendered
    /// value and its null policy, `JSON_OBJECTAGG` the rendered key, the
    /// rendered value, its key uniqueness and its null policy. The ORDER BY
    /// and FILTER clauses are the call's own, and an OVER clause makes it a
    /// window call.
    fn plan_sql_json_aggregate(
        &self,
        name: &str,
        function: &SQLFunction,
        arguments: &SqlJsonArguments,
        clauses: &SqlJsonClauses,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, bool)> {
        let Some(aggregate) = self.context_provider.get_aggregate_meta(name) else {
            return not_impl_err!(
                "SQL/JSON requires the '{name}' aggregate to be registered"
            );
        };
        // `JSON_ARRAYAGG` omits nulls unless told otherwise, the opposite of
        // `json_agg`; `JSON_OBJECTAGG` keeps them, as `json_object_agg` does.
        let absent_on_null = clauses.absent_on_null.unwrap_or(name == "json_arrayagg");
        // The member text an argument contributes depends on its declared
        // type, which only a scalar function sees. Rendering each argument
        // before it reaches the aggregate keeps the accumulator a plain
        // concatenation of `json` fragments.
        let (args, jsonb) = if name == "json_arrayagg" {
            let [value] = arguments.values.as_slice() else {
                return plan_err!("JSON_ARRAYAGG takes one value expression");
            };
            let value = self.plan_json_member(value, schema, planner_context)?;
            let jsonb = self.is_jsonb_expr(&value, schema)?;
            (
                vec![
                    self.sql_json_function_call("json_member_value", vec![value])?,
                    lit(absent_on_null),
                ],
                jsonb,
            )
        } else {
            let [(key, value)] = arguments.pairs.as_slice() else {
                return plan_err!("JSON_OBJECTAGG takes a key and a value expression");
            };
            let key = self.sql_expr_to_logical_expr(key, schema, planner_context)?;
            let value = self.plan_json_member(value, schema, planner_context)?;
            let jsonb = self.is_jsonb_expr(&key, schema)?
                || self.is_jsonb_expr(&value, schema)?;
            (
                vec![
                    self.sql_json_function_call("json_member_key", vec![key])?,
                    self.sql_json_function_call("json_member_value", vec![value])?,
                    lit(clauses.unique_keys),
                    lit(absent_on_null),
                ],
                jsonb,
            )
        };
        let filter = function
            .filter
            .as_ref()
            .map(|filter| {
                self.sql_expr_to_logical_expr(filter.as_ref(), schema, planner_context)
            })
            .transpose()?
            .map(Box::new);
        if let Some(over) = &function.over {
            let (window, window_reference) =
                self.resolve_window(over, planner_context.window_clause())?;
            if !clauses.order_by.is_empty() {
                return Err(sqlstate_datafusion_err(
                    "0A000",
                    "aggregate ORDER BY is not implemented for window functions",
                ));
            }
            let (partition_by, order_by, window_frame) =
                self.plan_window_spec(&window, schema, planner_context)?;
            return self
                .plan_window_call(
                    RawWindowExpr {
                        name: name.to_string(),
                        name_span: convert_parser_span(function.name.span()),
                        func_def: WindowFunctionDefinition::AggregateUDF(aggregate),
                        args,
                        partition_by,
                        order_by,
                        window_frame,
                        filter,
                        null_treatment: None,
                        distinct: false,
                        window_reference,
                    },
                    schema,
                )
                .map(|expr| (expr, jsonb));
        }
        let order_by = if clauses.order_by.is_empty() {
            Vec::new()
        } else {
            self.order_by_to_sort_expr(
                clauses.order_by.clone(),
                schema,
                planner_context,
                false,
                None,
            )?
        };
        Ok((
            Expr::AggregateFunction(datafusion_expr::expr::AggregateFunction::new_udf(
                aggregate, args, false, filter, order_by, None,
            )),
            jsonb,
        ))
    }
}
