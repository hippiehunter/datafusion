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

use crate::planner::{PlannerContext, PlannerResult, RawIntervalExpr, SqlToRel};
use arrow::compute::kernels::cast_utils::{
    IntervalParseConfig, IntervalUnit, parse_interval_month_day_nano_config,
};
use arrow::datatypes::{
    DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, FieldRef, i256,
};
use bigdecimal::num_bigint::BigInt;
use bigdecimal::{BigDecimal, Signed, ToPrimitive};
use datafusion_common::config::Dialect;
use datafusion_common::refusal_err;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    DFSchema, DataFusionError, Diagnostic, Result, ScalarValue, internal_datafusion_err,
    not_impl_err,
};
use datafusion_expr::expr::{BinaryExpr, Placeholder};
use datafusion_expr::{Expr, Operator, lit};
use log::debug;
use sqlparser::ast::{
    BinaryOperator, DateTimeField, Expr as SQLExpr, Interval, UnaryOperator, Value,
    ValueWithSpan,
};
use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::ops::Neg;
use std::str::FromStr;

fn literal_syntax_error(message: &str) -> DataFusionError {
    DataFusionError::SQL(format!("ParserError({message:?})").into_boxed_str(), None)
}

/// The refusal of `param`, a parameter written at `span` that the statement
/// does not have.
fn missing_parameter(
    param: &str,
    span: sqlparser::tokenizer::Span,
) -> DataFusionError {
    let message = format!("there is no parameter {param}");
    sqlstate_datafusion_err("42P02", message.clone()).with_diagnostic(
        Diagnostic::new_error(message, crate::utils::convert_parser_span(span)),
    )
}

impl SqlToRel<'_> {
    pub(crate) fn parse_value(
        &self,
        value: Value,
        param_data_types: &[FieldRef],
        planner_context: &PlannerContext,
    ) -> Result<Expr> {
        self.parse_value_at(
            value,
            sqlparser::tokenizer::Span::empty(),
            param_data_types,
            planner_context,
        )
    }

    /// [`Self::parse_value`] for a value the statement's text writes at
    /// `span`: a placeholder is offered to the PL unit's scope with the span
    /// of its occurrence, so a unit that binds each occurrence of a repeated
    /// placeholder separately can tell them apart.
    pub(crate) fn parse_value_at(
        &self,
        value: Value,
        span: sqlparser::tokenizer::Span,
        param_data_types: &[FieldRef],
        planner_context: &PlannerContext,
    ) -> Result<Expr> {
        if let Some(expression) = self.context_provider.plan_literal_value(&value)? {
            return Ok(expression);
        }
        match value {
            Value::Number(n, _) => self.parse_sql_number(&n, false),
            Value::SingleQuotedString(s) | Value::DoubleQuotedString(s) => Ok(lit(s)),
            // PostgreSQL `B'0101'` is a bit string.
            Value::SingleQuotedByteStringLiteral(s) => {
                if let Some(bad) = s.chars().find(|c| !matches!(c, '0' | '1')) {
                    return refusal_err!("22P02", "\"{bad}\" is not a valid binary digit");
                }
                Ok(bit_string_literal(s))
            }
            Value::Null => Ok(Expr::Literal(ScalarValue::Null, None)),
            Value::Boolean(n) => Ok(lit(n)),
            Value::Placeholder(param) => {
                self.create_placeholder_expr(param, span, param_data_types, planner_context)
            }
            // PostgreSQL `X'1F'` is the same bit string, written four bits per
            // hexadecimal digit.
            Value::HexStringLiteral(s)
                if self.context_provider.options().sql_parser.dialect
                    == Dialect::PostgreSQL =>
            {
                let mut bits = String::with_capacity(s.len() * 4);
                for digit in s.chars() {
                    let Some(value) = digit.to_digit(16) else {
                        return Err(sqlstate_datafusion_err(
                            "22P02",
                            format!("\"{digit}\" is not a valid hexadecimal digit"),
                        ));
                    };
                    for shift in (0..4).rev() {
                        bits.push(if (value >> shift) & 1 == 1 { '1' } else { '0' });
                    }
                }
                Ok(bit_string_literal(bits))
            }
            Value::HexStringLiteral(s) => {
                match s.chars().find(|c| !c.is_ascii_hexdigit()) {
                    Some(bad) => {
                        refusal_err!("22P02", "\"{bad}\" is not a valid hexadecimal digit")
                    }
                    None => try_decode_hex_literal(&s).map(lit).ok_or_else(|| {
                        internal_datafusion_err!("hex digits {s} did not decode")
                    }),
                }
            }
            Value::DollarQuotedString(s) => Ok(lit(s.value)),
            Value::EscapedStringLiteral(s) | Value::UnicodeStringLiteral(s) => Ok(lit(s)),
            Value::AlternativeQuotedString(s) => Ok(lit(s.value)),
            // Oracle's `1.25f` and `6.022d`, and the constants
            // BINARY_FLOAT_NAN, BINARY_DOUBLE_INFINITY and their kin, whose
            // text the parser gives as `NaN` and `Infinity`.
            Value::OracleBinaryFloat(text) => match text.parse::<f32>() {
                Ok(value) => Ok(lit(ScalarValue::Float32(Some(value)))),
                Err(_) => Err(literal_syntax_error(&format!(
                    "invalid BINARY_FLOAT literal {text}"
                ))),
            },
            Value::OracleBinaryDouble(text) => match text.parse::<f64>() {
                Ok(value) => Ok(lit(ScalarValue::Float64(Some(value)))),
                Err(_) => Err(literal_syntax_error(&format!(
                    "invalid BINARY_DOUBLE literal {text}"
                ))),
            },
            _ => refusal_err!("0A000", "Unsupported Value '{value:?}'"),
        }
    }

    /// A numeric literal with its sign, typed first by the context provider's
    /// [`plan_number_literal`](crate::planner::ContextProvider::plan_number_literal),
    /// which types every literal its dialect gives a type of its own (an
    /// OraDB numeral is a NUMBER, a PostgreSQL literal no native carrier
    /// holds is `numeric`), and otherwise by the default lowering.
    pub(super) fn parse_sql_number(
        &self,
        unsigned_number: &str,
        negative: bool,
    ) -> Result<Expr> {
        if let Some(expr) = self
            .context_provider
            .plan_number_literal(unsigned_number, negative)?
        {
            return Ok(expr);
        }
        Ok(Expr::Literal(
            sql_number_literal(
                unsigned_number,
                negative,
                self.options.parse_float_as_decimal,
            )?,
            None,
        ))
    }

    /// Create a placeholder expression
    /// Both named (`$foo`) and positional (`$1`, `$2`, ...) placeholder styles are supported.
    /// Anonymous placeholders (`?`) are converted to unique positional placeholders (`$1`, `$2`, etc.)
    ///
    /// A placeholder is first a bind variable of the statement's PL unit:
    /// the unit's scope is offered the placeholder's whole spelling, sigil
    /// included, as one unquoted name
    /// ([`ContextProvider::pl_variable`](crate::planner::ContextProvider::pl_variable)),
    /// and a variable the unit declares under it (an OraDB trigger's `:NEW`
    /// and `:OLD`, a PL/pgSQL routine's positional parameter `$n`) plans as
    /// its typed bind, whose fields a field access reads. The scope may
    /// refuse a position no parameter of the unit has.
    fn create_placeholder_expr(
        &self,
        param: String,
        span: sqlparser::tokenizer::Span,
        param_data_types: &[FieldRef],
        planner_context: &PlannerContext,
    ) -> Result<Expr> {
        // Convert anonymous placeholder `?` to unique positional placeholder
        let param = if param == "?" {
            let num = planner_context.next_anonymous_placeholder_number();
            format!("${num}")
        } else {
            param
        };

        // A placeholder of a statement of a PL unit is first a variable of
        // the unit, positional ones included: PL/pgSQL resolves `$n` as the
        // routine parameter of that name, which need not be the statement's
        // `n`th parameter.
        if let Some(variable) = self
            .context_provider
            .pl_variable(&[sqlparser::ast::Ident::with_span(span, param.as_str())])?
        {
            return Ok(variable.value);
        }

        // Try to parse the placeholder as a number. If the placeholder does not have a valid
        // positional value, assume we have a named placeholder.
        let index = param[1..].parse::<usize>();
        let idx = match index {
            Ok(0) => {
                return Err(missing_parameter(&param, span));
            }
            Ok(index)
                if planner_context.parameter_list_is_fixed()
                    && index > param_data_types.len() =>
            {
                return Err(missing_parameter(&param, span));
            }
            Ok(index) => index - 1,
            Err(_) => {
                return if param_data_types.is_empty() {
                    Ok(Expr::Placeholder(Placeholder::new_with_field(param, None)))
                } else {
                    // This branch is shared by params from PREPARE and CREATE FUNCTION, but
                    // only CREATE FUNCTION currently supports named params. For now, we rewrite
                    // these to positional params.
                    let named_param_pos = param_data_types
                        .iter()
                        .position(|v| v.name() == &param[1..]);
                    match named_param_pos {
                        Some(pos) => Ok(Expr::Placeholder(Placeholder::new_with_field(
                            format!("${}", pos + 1),
                            param_data_types.get(pos).cloned(),
                        ))),
                        None => Err(missing_parameter(&param, span)),
                    }
                };
            }
        };
        // Check if the placeholder is in the parameter list
        // CREATE FUNCTION currently also carries an unresolved parameter type as a placeholder.
        let param_type = param_data_types.get(idx);
        // Data type of the parameter
        debug!("type of param {param} param_data_types[idx]: {param_type:?}");

        Ok(Expr::Placeholder(Placeholder::new_with_field(
            param,
            param_type.cloned(),
        )))
    }

    pub(super) fn sql_array_literal(
        &self,
        elements: &[SQLExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let values = elements
            .iter()
            .map(|element| {
                self.sql_expr_to_logical_expr(element, schema, planner_context)
            })
            .collect::<Result<Vec<_>>>()?;

        self.try_plan_array_literal(values, schema)
    }

    pub(super) fn try_plan_array_literal(
        &self,
        values: Vec<Expr>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let mut exprs = values
            .into_iter()
            .map(|value| self.plan_array_element(value, schema))
            .collect::<Result<Vec<_>>>()?;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_array_literal(exprs, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(values) => exprs = values,
            }
        }

        not_impl_err!(
            "Could not plan array literal. Hint: Please try with `nested_expressions` DataFusion feature enabled"
        )
    }

    /// `element`, a value over `schema`, as the array constructor over it
    /// holds it ([`ExprPlanner::plan_array_element`]).
    ///
    /// [`ExprPlanner::plan_array_element`]: crate::planner::ExprPlanner::plan_array_element
    pub(super) fn plan_array_element(
        &self,
        mut element: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_array_element(element, schema)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => element = original,
            }
        }
        Ok(element)
    }

    /// Convert a SQL interval expression to a DataFusion logical plan
    /// expression
    pub(super) fn sql_interval_to_expr(
        &self,
        negative: bool,
        interval: &Interval,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if let Some(planned) =
            self.plan_interval_with_planners(negative, interval, schema, planner_context)?
        {
            return Ok(planned);
        }
        self.sql_interval_to_expr_builtin(negative, interval)
    }

    /// Offer the interval to the registered expression planners. The value
    /// is handed over as a text literal when it is one, so a planner can
    /// parse it under its own grammar, and as a planned expression
    /// otherwise.
    fn plan_interval_with_planners(
        &self,
        negative: bool,
        interval: &Interval,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        let planners = self.context_provider.get_expr_planners();
        if planners.is_empty() {
            return Ok(None);
        }
        let (value, negative) = match interval.value.as_ref() {
            SQLExpr::Value(value) => match (interval_value_text(&value.value), &value.value) {
                (Some(text), _) => (lit(text), negative),
                (None, Value::Number(n, _)) => (lit(n.clone()), negative),
                (None, _) => (
                    self.sql_expr_to_logical_expr(
                        interval.value.as_ref().clone(),
                        schema,
                        planner_context,
                    )?,
                    negative,
                ),
            },
            SQLExpr::UnaryOp {
                op: UnaryOperator::Minus,
                expr,
                ..
            } => match expr.as_ref() {
                SQLExpr::Value(value) => {
                    match (interval_value_text(&value.value), &value.value) {
                        (Some(text), _) => (lit(text), !negative),
                        (None, Value::Number(n, _)) => (lit(n.clone()), !negative),
                        (None, _) => return Ok(None),
                    }
                }
                _ => return Ok(None),
            },
            SQLExpr::BinaryOp { .. } => return Ok(None),
            other => (
                self.sql_expr_to_logical_expr(other.clone(), schema, planner_context)?,
                negative,
            ),
        };
        let mut raw = RawIntervalExpr {
            value,
            leading_field: interval.leading_field.clone(),
            last_field: interval.last_field.clone(),
            leading_precision: interval.leading_precision,
            fractional_seconds_precision: interval.fractional_seconds_precision,
            negative,
        };
        for planner in planners {
            match planner.plan_interval(raw, schema)? {
                PlannerResult::Planned(expr) => return Ok(Some(expr)),
                PlannerResult::Original(original) => raw = original,
            }
        }
        Ok(None)
    }

    fn sql_interval_to_expr_builtin(
        &self,
        negative: bool,
        interval: &Interval,
    ) -> Result<Expr> {
        if interval.leading_precision.is_some() {
            return not_impl_err!(
                "Unsupported Interval Expression with leading_precision {:?}",
                interval.leading_precision
            );
        }

        // Handle compound intervals like INTERVAL '1-6' YEAR TO MONTH
        if let (Some(leading), Some(last)) =
            (&interval.leading_field, &interval.last_field)
        {
            let raw_value = interval_literal(interval.value.as_ref(), negative)?;
            let compound_value = parse_compound_interval(&raw_value, leading, last)?;
            let config = IntervalParseConfig::new(IntervalUnit::Second);
            let val = parse_interval_month_day_nano_config(&compound_value, config)?;
            return Ok(lit(ScalarValue::IntervalMonthDayNano(Some(val))));
        }

        if interval.fractional_seconds_precision.is_some() {
            return not_impl_err!(
                "Unsupported Interval Expression with fractional_seconds_precision {:?}",
                interval.fractional_seconds_precision
            );
        }

        let interval_value = interval.value.as_ref();
        if let SQLExpr::BinaryOp {
            left, op, right, ..
        } = interval_value
        {
            let df_op = match op {
                BinaryOperator::Plus => Operator::Plus,
                BinaryOperator::Minus => Operator::Minus,
                _ => {
                    return not_impl_err!("Unsupported interval operator: {op:?}");
                }
            };
            let left_expr = Self::sql_interval_value_to_expr(
                negative,
                left.as_ref(),
                interval.leading_field.as_ref(),
            )?;
            let right_expr = Self::sql_interval_value_to_expr(
                false,
                right.as_ref(),
                interval.leading_field.as_ref(),
            )?;
            return Ok(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left_expr),
                df_op,
                Box::new(right_expr),
            )));
        }

        Self::sql_interval_value_to_expr(
            negative,
            interval_value,
            interval.leading_field.as_ref(),
        )
    }

    fn sql_interval_value_to_expr(
        negative: bool,
        interval_value: &SQLExpr,
        leading_field: Option<&DateTimeField>,
    ) -> Result<Expr> {
        if let SQLExpr::BinaryOp {
            left, op, right, ..
        } = interval_value
        {
            let df_op = match op {
                BinaryOperator::Plus => Operator::Plus,
                BinaryOperator::Minus => Operator::Minus,
                _ => return not_impl_err!("Unsupported interval operator: {op:?}"),
            };
            let left_expr =
                Self::sql_interval_value_to_expr(negative, left.as_ref(), leading_field)?;
            let right_expr =
                Self::sql_interval_value_to_expr(false, right.as_ref(), leading_field)?;
            return Ok(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left_expr),
                df_op,
                Box::new(right_expr),
            )));
        }

        let value = interval_literal(interval_value, negative)?;

        // leading_field really means the unit if specified
        // For example, "month" in  `INTERVAL '5' month`
        let value = match leading_field {
            Some(leading_field) => format!("{value} {leading_field}"),
            None => value,
        };
        let value = normalize_iso8601_interval_literal(&value).unwrap_or(value);

        let config = IntervalParseConfig::new(IntervalUnit::Second);
        let val = parse_interval_month_day_nano_config(&value, config)?;
        Ok(lit(ScalarValue::IntervalMonthDayNano(Some(val))))
    }
}

/// The text of an interval value written as a string constant, or as the
/// double-quoted string DataFusion also reads there.
fn interval_value_text(value: &Value) -> Option<String> {
    match value {
        Value::DoubleQuotedString(text) => Some(text.clone()),
        value => value.string_constant().map(String::from),
    }
}

fn interval_literal(interval_value: &SQLExpr, negative: bool) -> Result<String> {
    if let SQLExpr::Value(value) = interval_value
        && let Some(text) = interval_value_text(&value.value)
    {
        return Ok(if negative { format!("-{text}") } else { text });
    }
    let s = match interval_value {
        SQLExpr::Value(ValueWithSpan {
            value: Value::Number(v, long),
            span: _,
        }) => {
            if *long {
                return not_impl_err!(
                    "Unsupported interval argument. Long number not supported: {interval_value:?}"
                );
            } else {
                v.to_string()
            }
        }
        SQLExpr::UnaryOp { op, expr, .. } => {
            let negative = match op {
                UnaryOperator::Minus => !negative,
                UnaryOperator::Plus => negative,
                _ => {
                    return not_impl_err!(
                        "Unsupported SQL unary operator in interval {op:?}"
                    );
                }
            };
            interval_literal(expr.as_ref(), negative)?
        }
        _ => {
            return not_impl_err!(
                "Unsupported interval argument. Expected string literal or number, got: {interval_value:?}"
            );
        }
    };
    if negative { Ok(format!("-{s}")) } else { Ok(s) }
}

/// Normalize ISO-8601 duration literals (e.g. `P1Y2M3DT4H5M6S`) to
/// DataFusion interval text format.
fn normalize_iso8601_interval_literal(value: &str) -> Option<String> {
    let trimmed = value.trim();
    let (negative, body) = if let Some(rest) = trimmed.strip_prefix('-') {
        (true, rest)
    } else if let Some(rest) = trimmed.strip_prefix('+') {
        (false, rest)
    } else {
        (false, trimmed)
    };

    let mut rest = body.strip_prefix('P').or_else(|| body.strip_prefix('p'))?;

    let mut in_time = false;
    let mut parts = Vec::new();

    while !rest.is_empty() {
        if let Some(next) = rest.strip_prefix('T').or_else(|| rest.strip_prefix('t')) {
            in_time = true;
            rest = next;
            continue;
        }

        let mut end_idx = 0usize;
        for (idx, ch) in rest.char_indices() {
            if ch.is_ascii_digit() || ch == '.' {
                end_idx = idx + ch.len_utf8();
            } else {
                break;
            }
        }

        if end_idx == 0 {
            return None;
        }

        let number = &rest[..end_idx];
        rest = &rest[end_idx..];

        let unit = rest.chars().next()?;
        rest = &rest[unit.len_utf8()..];

        let unit_name = match (unit, in_time) {
            ('Y' | 'y', false) => "years",
            ('M' | 'm', false) => "months",
            ('W' | 'w', false) => "weeks",
            ('D' | 'd', false) => "days",
            ('H' | 'h', true) => "hours",
            ('M' | 'm', true) => "minutes",
            ('S' | 's', true) => "seconds",
            _ => return None,
        };

        parts.push(format!("{number} {unit_name}"));
    }

    if parts.is_empty() {
        return None;
    }

    let mut normalized = parts.join(" ");
    if negative {
        normalized = format!("-{normalized}");
    }
    Some(normalized)
}

/// Parse compound interval literals like "1-6" (YEAR TO MONTH) or "1 12:30:45" (DAY TO SECOND).
///
/// Converts SQL standard compound interval formats to DataFusion's interval string format:
/// - `INTERVAL '1-6' YEAR TO MONTH` -> "1 years 6 months"
/// - `INTERVAL '2:30' HOUR TO MINUTE` -> "2 hours 30 minutes"
/// - `INTERVAL '2:30:45' HOUR TO SECOND` -> "2 hours 30 minutes 45 seconds"
/// - `INTERVAL '30:45' MINUTE TO SECOND` -> "30 minutes 45 seconds"
/// - `INTERVAL '1 12:30:45' DAY TO SECOND` -> "1 days 12 hours 30 minutes 45 seconds"
/// - `INTERVAL '1 12:30' DAY TO MINUTE` -> "1 days 12 hours 30 minutes"
/// - `INTERVAL '1 12' DAY TO HOUR` -> "1 days 12 hours"
fn parse_compound_interval(
    value: &str,
    leading: &DateTimeField,
    last: &DateTimeField,
) -> Result<String> {
    match (leading, last) {
        (DateTimeField::Year, DateTimeField::Month) => {
            // Format: "Y-M" e.g., "1-6" -> "1 years 6 months"
            let parts: Vec<&str> = value.split('-').collect();
            if parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let years = parts[0].trim();
            let months = parts[1].trim();
            Ok(format!("{years} years {months} months"))
        }
        (DateTimeField::Day, DateTimeField::Hour) => {
            // Format: "D H" e.g., "1 12" -> "1 days 12 hours"
            let parts: Vec<&str> = value.split_whitespace().collect();
            if parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let days = parts[0].trim();
            let hours = parts[1].trim();
            Ok(format!("{days} days {hours} hours"))
        }
        (DateTimeField::Day, DateTimeField::Minute) => {
            // Format: "D H:M" e.g., "1 12:30" -> "1 days 12 hours 30 minutes"
            let space_parts: Vec<&str> = value.splitn(2, ' ').collect();
            if space_parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let days = space_parts[0].trim();
            let time_parts: Vec<&str> = space_parts[1].split(':').collect();
            if time_parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let hours = time_parts[0].trim();
            let minutes = time_parts[1].trim();
            Ok(format!("{days} days {hours} hours {minutes} minutes"))
        }
        (DateTimeField::Day, DateTimeField::Second) => {
            // Format: "D H:M:S" or "D H:M:S.f" e.g., "1 12:30:45" -> "1 days 12 hours 30 minutes 45 seconds"
            let space_parts: Vec<&str> = value.splitn(2, ' ').collect();
            if space_parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let days = space_parts[0].trim();
            let time_parts: Vec<&str> = space_parts[1].split(':').collect();
            if time_parts.len() != 3 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let hours = time_parts[0].trim();
            let minutes = time_parts[1].trim();
            let seconds = time_parts[2].trim();
            Ok(format!(
                "{days} days {hours} hours {minutes} minutes {seconds} seconds"
            ))
        }
        (DateTimeField::Hour, DateTimeField::Minute) => {
            // Format: "H:M" e.g., "2:30" -> "2 hours 30 minutes"
            let parts: Vec<&str> = value.split(':').collect();
            if parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let hours = parts[0].trim();
            let minutes = parts[1].trim();
            Ok(format!("{hours} hours {minutes} minutes"))
        }
        (DateTimeField::Hour, DateTimeField::Second) => {
            // Format: "H:M:S" or "H:M:S.f" e.g., "2:30:45" -> "2 hours 30 minutes 45 seconds"
            let parts: Vec<&str> = value.split(':').collect();
            if parts.len() != 3 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let hours = parts[0].trim();
            let minutes = parts[1].trim();
            let seconds = parts[2].trim();
            Ok(format!("{hours} hours {minutes} minutes {seconds} seconds"))
        }
        (DateTimeField::Minute, DateTimeField::Second) => {
            // Format: "M:S" or "M:S.f" e.g., "30:45" -> "30 minutes 45 seconds"
            let parts: Vec<&str> = value.split(':').collect();
            if parts.len() != 2 {
                return refusal_err!("22007",
                    "invalid input syntax for type interval: \"{}\"",
                    value
                );
            }
            let minutes = parts[0].trim();
            let seconds = parts[1].trim();
            Ok(format!("{minutes} minutes {seconds} seconds"))
        }
        _ => {
            not_impl_err!("Unsupported compound interval: {:?} TO {:?}", leading, last)
        }
    }
}

/// A PostgreSQL bit string literal: its execution carrier is the binary digit
/// text, and the `bit` identity rides the literal's field metadata the way
/// declared column types do.
fn bit_string_literal(digits: String) -> Expr {
    Expr::Literal(
        ScalarValue::Utf8(Some(digits)),
        Some(FieldMetadata::from(HashMap::from([(
            "pg_type".to_string(),
            "bit".to_string(),
        )]))),
    )
}

/// Try to decode bytes from hex literal string.
///
/// None will be returned if the input literal is hex-invalid.
fn try_decode_hex_literal(s: &str) -> Option<Vec<u8>> {
    let hex_bytes = s.as_bytes();

    let mut decoded_bytes = Vec::with_capacity(hex_bytes.len().div_ceil(2));

    let start_idx = hex_bytes.len() % 2;
    if start_idx > 0 {
        // The first byte is formed of only one char.
        decoded_bytes.push(try_decode_hex_char(hex_bytes[0])?);
    }

    for i in (start_idx..hex_bytes.len()).step_by(2) {
        let high = try_decode_hex_char(hex_bytes[i])?;
        let low = try_decode_hex_char(hex_bytes[i + 1])?;
        decoded_bytes.push((high << 4) | low);
    }

    Some(decoded_bytes)
}

/// Try to decode a byte from a hex char.
///
/// None will be returned if the input char is hex-invalid.
const fn try_decode_hex_char(c: u8) -> Option<u8> {
    match c {
        b'A'..=b'F' => Some(c - b'A' + 10),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'0'..=b'9' => Some(c - b'0'),
        _ => None,
    }
}

/// Returns None if the value can't be converted to i256.
/// Modified from <https://github.com/apache/arrow-rs/blob/c4dbf0d8af6ca5a19b8b2ea777da3c276807fc5e/arrow-buffer/src/bigint/mod.rs#L303>
fn bigint_to_i256(v: &BigInt) -> Option<i256> {
    let v_bytes = v.to_signed_bytes_le();
    match v_bytes.len().cmp(&32) {
        Ordering::Less => {
            let mut bytes = if v.is_negative() {
                [255_u8; 32]
            } else {
                [0; 32]
            };
            bytes[0..v_bytes.len()].copy_from_slice(&v_bytes[..v_bytes.len()]);
            Some(i256::from_le_bytes(bytes))
        }
        Ordering::Equal => Some(i256::from_le_bytes(v_bytes.try_into().unwrap())),
        Ordering::Greater => None,
    }
}

/// The numeric constant `expr` is once PostgreSQL's grammar has folded every
/// minus sign written over it into it (`doNegate`): the unsigned numeric
/// token and whether the folded signs leave it negative. Parentheses leave no
/// node, so `-(2)`, `- -2` and `-(-2)` are constants; any other operator over
/// the token (`-(+2)`, `-(2 + 0)`), a cast (`-2::int4`) or a non-numeric
/// operand leaves an expression and `None`.
///
/// Every place that reads a written constant reads it through this: the
/// constant's type and value (`-2147483648` is `integer`, `-(-2147483648)`
/// `bigint`) and a select-list position.
pub(crate) fn folded_number_constant(expr: &SQLExpr) -> Option<(&str, bool)> {
    match expr {
        SQLExpr::Nested(inner, _) => folded_number_constant(inner),
        SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
            ..
        } => folded_number_constant(expr).map(|(number, negative)| (number, !negative)),
        SQLExpr::Value(ValueWithSpan {
            value: Value::Number(number, _),
            ..
        }) => Some((number.as_str(), false)),
        _ => None,
    }
}

/// The value PostgreSQL gives a numeric literal's text: `integer` when the
/// digits fit, then `bigint`, then an unsigned 64-bit integer, and otherwise
/// `numeric` (or `double precision` when `parse_float_as_decimal` is off).
/// PostgreSQL's `_` digit separators and `0x`/`0o`/`0b` integer prefixes are
/// accepted. Code that evaluates SQL text without planning it types its
/// literals through this, so the two agree.
pub fn sql_number_literal(
    unsigned_number: &str,
    negative: bool,
    parse_float_as_decimal: bool,
) -> Result<ScalarValue> {
    let unsigned_number: Cow<str> = if unsigned_number.contains('_') {
        Cow::Owned(unsigned_number.replace('_', ""))
    } else {
        Cow::Borrowed(unsigned_number)
    };
    let unsigned_number: &str = &unsigned_number;
    if let Some((radix, digits)) = radix_integer_literal(unsigned_number) {
        let magnitude = i128::from_str_radix(digits, radix).map_err(|_| {
            literal_syntax_error(&format!("Cannot parse {unsigned_number} as an integer"))
        })?;
        let value = if negative { -magnitude } else { magnitude };
        return Ok(if let Ok(n) = i32::try_from(value) {
            ScalarValue::Int32(Some(n))
        } else if let Ok(n) = i64::try_from(value) {
            ScalarValue::Int64(Some(n))
        } else if let Ok(n) = u64::try_from(value) {
            ScalarValue::UInt64(Some(n))
        } else {
            ScalarValue::Decimal128(Some(value), 38, 0)
        });
    }

    let signed_number: Cow<str> = if negative {
        Cow::Owned(format!("-{unsigned_number}"))
    } else {
        Cow::Borrowed(unsigned_number)
    };

    // PostgreSQL treats small integer literals as INT4 by default.
    // Parse i32 first, then widen to i64 when needed.
    if let Ok(n) = signed_number.parse::<i32>() {
        return Ok(ScalarValue::Int32(Some(n)));
    }

    // Try to parse as i64 next, then u64 if negative is false, then decimal or f64
    if let Ok(n) = signed_number.parse::<i64>() {
        return Ok(ScalarValue::Int64(Some(n)));
    }

    if !negative && let Ok(n) = unsigned_number.parse::<u64>() {
        return Ok(ScalarValue::UInt64(Some(n)));
    }

    if parse_float_as_decimal {
        parse_decimal(unsigned_number, negative)
    } else {
        signed_number
            .parse::<f64>()
            .map(|value| ScalarValue::Float64(Some(value)))
            .map_err(|_| {
                literal_syntax_error(&format!("Cannot parse {signed_number} as f64"))
            })
    }
}

fn parse_decimal(unsigned_number: &str, negative: bool) -> Result<ScalarValue> {
    let mut dec = BigDecimal::from_str(unsigned_number).map_err(|e| {
        literal_syntax_error(&format!(
            "Cannot parse {unsigned_number} as BigDecimal: {e}"
        ))
    })?;
    if negative {
        dec = dec.neg();
    }

    let digits = dec.digits();
    let (int_val, scale) = dec.into_bigint_and_exponent();
    if scale < i8::MIN as i64 {
        // Scale too small for a Decimal (huge-magnitude literal, e.g. 1.79e308).
        // Represent as Float64 rather than rejecting, matching PG's handling of
        // such literals once they reach a float column / float arithmetic.
        return match unsigned_number.parse::<f64>() {
            Ok(parsed) if parsed.is_finite() => {
                let float_val = if negative { -parsed } else { parsed };
                Ok(ScalarValue::Float64(Some(float_val)))
            }
            _ => not_impl_err!(
                "Decimal scale {} exceeds the minimum supported scale: {}",
                scale,
                i8::MIN
            ),
        };
    }
    let precision = if scale > 0 {
        // arrow-rs requires the precision to include the positive scale.
        // See <https://github.com/apache/arrow-rs/blob/123045cc766d42d1eb06ee8bb3f09e39ea995ddc/arrow-array/src/types.rs#L1230>
        std::cmp::max(digits, scale.unsigned_abs())
    } else {
        digits
    };
    if precision <= DECIMAL128_MAX_PRECISION as u64 {
        let val = int_val.to_i128().ok_or_else(|| {
            // Failures are unexpected here as we have already checked the precision
            internal_datafusion_err!(
                "Unexpected overflow when converting {} to i128",
                int_val
            )
        })?;
        Ok(ScalarValue::Decimal128(
            Some(val),
            precision as u8,
            scale as i8,
        ))
    } else if precision <= DECIMAL256_MAX_PRECISION as u64 {
        let val = bigint_to_i256(&int_val).ok_or_else(|| {
            // Failures are unexpected here as we have already checked the precision
            internal_datafusion_err!(
                "Unexpected overflow when converting {} to i256",
                int_val
            )
        })?;
        Ok(ScalarValue::Decimal256(
            Some(val),
            precision as u8,
            scale as i8,
        ))
    } else {
        // A numeric literal too large for Decimal256 (e.g. scientific-notation
        // literals like 1.79e308) is represented as Float64 rather than rejected,
        // matching how such literals are used (float columns / float arithmetic).
        match unsigned_number.parse::<f64>() {
            Ok(parsed) if parsed.is_finite() => {
                let float_val = if negative { -parsed } else { parsed };
                Ok(ScalarValue::Float64(Some(float_val)))
            }
            _ => not_impl_err!(
                "Decimal precision {} exceeds the maximum supported precision: {}",
                precision,
                DECIMAL256_MAX_PRECISION
            ),
        }
    }
}

/// Split a PostgreSQL non-decimal integer literal (`0x1F`, `0o17`, `0b101`)
/// into its radix and digit text.
fn radix_integer_literal(text: &str) -> Option<(u32, &str)> {
    let (prefix, digits) = text.split_at_checked(2)?;
    let radix = match prefix {
        "0x" | "0X" => 16,
        "0o" | "0O" => 8,
        "0b" | "0B" => 2,
        _ => return None,
    };
    (!digits.is_empty()).then_some((radix, digits))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_decode_hex_literal() {
        let cases = [
            ("", Some(vec![])),
            ("FF00", Some(vec![255, 0])),
            ("a00a", Some(vec![160, 10])),
            ("FF0", Some(vec![15, 240])),
            ("f", Some(vec![15])),
            ("FF0X", None),
            ("X0", None),
            ("XX", None),
            ("x", None),
        ];

        for (input, expect) in cases {
            let output = try_decode_hex_literal(input);
            assert_eq!(output, expect);
        }
    }

    #[test]
    fn test_bigint_to_i256() {
        let cases = [
            (BigInt::from(0), Some(i256::from(0))),
            (BigInt::from(1), Some(i256::from(1))),
            (BigInt::from(-1), Some(i256::from(-1))),
            (
                BigInt::from_str(i256::MAX.to_string().as_str()).unwrap(),
                Some(i256::MAX),
            ),
            (
                BigInt::from_str(i256::MIN.to_string().as_str()).unwrap(),
                Some(i256::MIN),
            ),
            (
                // Can't fit into i256
                BigInt::from_str((i256::MAX.to_string() + "1").as_str()).unwrap(),
                None,
            ),
        ];

        for (input, expect) in cases {
            let output = bigint_to_i256(&input);
            assert_eq!(output, expect);
        }
    }

    #[test]
    fn test_parse_decimal() {
        // Supported cases
        let cases = [
            ("0", ScalarValue::Decimal128(Some(0), 1, 0)),
            ("1", ScalarValue::Decimal128(Some(1), 1, 0)),
            ("123.45", ScalarValue::Decimal128(Some(12345), 5, 2)),
            // Digit count is less than scale
            ("0.001", ScalarValue::Decimal128(Some(1), 3, 3)),
            // Scientific notation
            ("123.456e-2", ScalarValue::Decimal128(Some(123456), 6, 5)),
            // Negative scale
            ("123456e128", ScalarValue::Decimal128(Some(123456), 6, -128)),
            // Decimal256
            (
                &("9".repeat(39) + "." + "99999"),
                ScalarValue::Decimal256(
                    Some(i256::from_string(&"9".repeat(44)).unwrap()),
                    44,
                    5,
                ),
            ),
        ];
        for (input, expect) in cases {
            let output = parse_decimal(input, true).unwrap();
            assert_eq!(output, expect.arithmetic_negate().unwrap());

            let output = parse_decimal(input, false).unwrap();
            assert_eq!(output, expect);
        }

        // scale < i8::MIN but finite as f64 -> Float64 (not rejected)
        assert_eq!(
            parse_decimal("1e129", false).unwrap(),
            ScalarValue::Float64(Some("1e129".parse::<f64>().unwrap()))
        );

        // precision > DECIMAL256_MAX_PRECISION but finite as f64 -> Float64
        assert_eq!(
            parse_decimal(&"1".repeat(77), false).unwrap(),
            ScalarValue::Float64(Some("1".repeat(77).parse::<f64>().unwrap()))
        );

        // Non-finite as f64 (overflows) -> still rejected
        assert!(parse_decimal("1e400", false).is_err());
    }

    #[test]
    fn sql_number_literal_takes_postgres_default_types() {
        let cases = [
            ("1", ScalarValue::Int32(Some(1))),
            ("2147483647", ScalarValue::Int32(Some(i32::MAX))),
            ("2147483648", ScalarValue::Int64(Some(2_147_483_648))),
            ("18446744073709551615", ScalarValue::UInt64(Some(u64::MAX))),
            ("1_000", ScalarValue::Int32(Some(1000))),
            ("0x1F", ScalarValue::Int32(Some(31))),
            ("0o17", ScalarValue::Int32(Some(15))),
            ("0b101", ScalarValue::Int32(Some(5))),
            ("1.5", ScalarValue::Decimal128(Some(15), 2, 1)),
            ("1e5", ScalarValue::Decimal128(Some(1), 1, -5)),
        ];
        for (text, expected) in cases {
            assert_eq!(
                sql_number_literal(text, false, true).unwrap(),
                expected,
                "{text}"
            );
        }
        assert_eq!(
            sql_number_literal("2147483648", true, true).unwrap(),
            ScalarValue::Int32(Some(i32::MIN))
        );
        assert_eq!(
            sql_number_literal("1.5", false, false).unwrap(),
            ScalarValue::Float64(Some(1.5))
        );
    }

    #[test]
    fn test_normalize_iso8601_interval_literal() {
        assert_eq!(
            normalize_iso8601_interval_literal("P1Y2M3DT4H5M6S"),
            Some("1 years 2 months 3 days 4 hours 5 minutes 6 seconds".to_string())
        );
        assert_eq!(
            normalize_iso8601_interval_literal("-P3DT12H"),
            Some("-3 days 12 hours".to_string())
        );
        assert_eq!(normalize_iso8601_interval_literal("2 days"), None);
    }
}
