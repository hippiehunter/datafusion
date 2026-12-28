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

use crate::planner::{PlannerContext, PlannerResult, SqlToRel};
use datafusion_common::{DFSchema, Diagnostic, Result, not_impl_err};
use datafusion_common::refusal_err;
use datafusion_expr::{
    Expr, ExprSchemable,
    expr::ScalarFunction,
    type_coercion::{is_interval, is_timestamp},
};
use sqlparser::ast::{Expr as SQLExpr, UnaryOperator, Value, ValueWithSpan};

impl SqlToRel<'_> {
    /// The first planner to resolve a prefix operator supplies its whole
    /// expression. Otherwise the default operator takes the typed operand.
    fn plan_prefix_operand(
        &self,
        op: &UnaryOperator,
        mut operand: Expr,
        schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_prefix_operand(op, operand, schema)? {
                PlannerResult::Planned(resolved) => {
                    return Ok(PlannerResult::Planned(resolved));
                }
                PlannerResult::Original(original) => operand = original,
            }
        }
        Ok(PlannerResult::Original(operand))
    }

    /// A prefix operator that is a call of `function` over its operand, the
    /// operand resolved by the expression planners first.
    fn plan_prefix_call(
        &self,
        op: &UnaryOperator,
        expr: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        function: &str,
        description: &str,
    ) -> Result<Expr> {
        let operand = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let operand = match self.plan_prefix_operand(op, operand, schema)? {
            PlannerResult::Planned(planned) => return Ok(planned),
            PlannerResult::Original(operand) => operand,
        };
        match self.context_provider.get_function_meta(function) {
            Some(func) => Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                func,
                vec![operand],
            ))),
            None => not_impl_err!(
                "{description} requires '{function}' function to be registered"
            ),
        }
    }

    pub(crate) fn parse_sql_unary_op(
        &self,
        op: &UnaryOperator,
        expr: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // Keep the written qualification for the host's operator lookup.
        // Only the default implementation is shared with the bare symbol.
        let core = match op {
            UnaryOperator::PGCustomUnaryOperator(names) => {
                qualified_core_prefix_operator(names)
            }
            _ => None,
        };
        match core.as_ref().unwrap_or(op) {
            UnaryOperator::Not => {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                let operand = match self.plan_prefix_operand(op, operand, schema)? {
                    PlannerResult::Planned(resolved) => return Ok(resolved),
                    PlannerResult::Original(resolved) => resolved,
                };
                Ok(Expr::Not(Box::new(operand)))
            }
            UnaryOperator::Plus => {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                let operand = match self.plan_prefix_operand(op, operand, schema)? {
                    PlannerResult::Planned(resolved) => return Ok(resolved),
                    PlannerResult::Original(operand) => operand,
                };
                let field = operand.to_field(schema)?.1;
                let data_type = field.data_type();
                if data_type.is_numeric()
                    || is_interval(data_type)
                    || is_timestamp(data_type)
                {
                    Ok(operand)
                } else {
                    let span = operand.spans().and_then(|s| s.first());
                    let mut diagnostic = Diagnostic::new_error(
                        format!("+ cannot be used with {data_type}"),
                        span,
                    );
                    diagnostic.add_note(
                        "+ can only be used with numbers, intervals, and timestamps",
                        None,
                    );
                    diagnostic
                        .add_help(format!("perhaps you need to cast {operand}"), None);
                    refusal_err!("42883", "Unary operator '+' only supports numeric, interval and timestamp types"; diagnostic=diagnostic)
                }
            }
            UnaryOperator::Minus => {
                match expr {
                    // Optimization: if it's a number literal, we apply the negative operator
                    // here directly to calculate the new literal.
                    SQLExpr::Value(ValueWithSpan {
                        value: Value::Number(n, _),
                        span: _,
                    }) if matches!(op, UnaryOperator::Minus) => self.parse_sql_number(n, true),
                    // Without a host operator lookup an interval literal
                    // can be negated by its parser.
                    SQLExpr::Interval(interval)
                        if self.context_provider.get_expr_planners().is_empty() =>
                    {
                        self.sql_interval_to_expr(true, interval, schema, planner_context)
                    }
                    _ => {
                        let operand =
                            self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                        let operand =
                            match self.plan_prefix_operand(op, operand, schema)? {
                                PlannerResult::Planned(resolved) => return Ok(resolved),
                                PlannerResult::Original(resolved) => resolved,
                            };
                        Ok(Expr::Negative(Box::new(operand)))
                    }
                }
            }
            UnaryOperator::BitwiseNot => self.plan_prefix_call(
                op,
                expr,
                schema,
                planner_context,
                "bit_not",
                "Bitwise NOT operator (~)",
            ),
            UnaryOperator::PGSquareRoot => self.plan_prefix_call(
                op,
                expr,
                schema,
                planner_context,
                "sqrt",
                "Square root operator (|/)",
            ),
            UnaryOperator::PGCubeRoot => self.plan_prefix_call(
                op,
                expr,
                schema,
                planner_context,
                "cbrt",
                "Cube root operator (||/)",
            ),
            UnaryOperator::PGAbs => self.plan_prefix_call(
                op,
                expr,
                schema,
                planner_context,
                "abs",
                "Absolute-value operator (@)",
            ),
            UnaryOperator::DoubleAt => self.plan_prefix_call(
                op,
                expr,
                schema,
                planner_context,
                "center",
                "Centre operator (@@)",
            ),
            // Prefix operators with no default planning: the host plans the
            // whole operator over the operand, or the operator is refused.
            UnaryOperator::Hash
            | UnaryOperator::AtDashAt
            | UnaryOperator::QuestionDash
            | UnaryOperator::QuestionPipe
            | UnaryOperator::PGPrefixFactorial => {
                let operand =
                    self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
                match self.plan_prefix_operand(op, operand, schema)? {
                    PlannerResult::Planned(planned) => Ok(planned),
                    PlannerResult::Original(_) => {
                        not_impl_err!("Unsupported SQL unary operator {op:?}")
                    }
                }
            }
            UnaryOperator::PGCustomUnaryOperator(_) | UnaryOperator::Custom(_) => {
                self.plan_declared_prefix_operator(op, expr, schema, planner_context)
            }
            _ => not_impl_err!("Unsupported SQL unary operator {op:?}"),
        }
    }

    /// A prefix operator with no spelling of its own here: the host plans
    /// the whole operator over the operand, or no such operator exists.
    fn plan_declared_prefix_operator(
        &self,
        op: &UnaryOperator,
        expr: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let operand = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        match self.plan_prefix_operand(op, operand, schema)? {
            PlannerResult::Planned(planned) => Ok(planned),
            PlannerResult::Original(_) => {
                let name = match op {
                    UnaryOperator::PGCustomUnaryOperator(names) => names.join("."),
                    other => other.to_string(),
                };
                refusal_err!("42883", "operator {name} does not exist")
            }
        }
    }
}

/// The prefix operator `OPERATOR(name)` or `OPERATOR(pg_catalog.name)`
/// spells, when it is one this planner plans by its own spelling.
fn qualified_core_prefix_operator(names: &[String]) -> Option<UnaryOperator> {
    let symbol = match names {
        [symbol] => symbol,
        [schema, symbol]
            if schema.eq_ignore_ascii_case("pg_catalog") || schema == "\"pg_catalog\"" =>
        {
            symbol
        }
        _ => return None,
    };
    Some(match symbol.as_str() {
        "+" => UnaryOperator::Plus,
        "-" => UnaryOperator::Minus,
        "~" => UnaryOperator::BitwiseNot,
        "|/" => UnaryOperator::PGSquareRoot,
        "||/" => UnaryOperator::PGCubeRoot,
        "@" => UnaryOperator::PGAbs,
        "@@" => UnaryOperator::DoubleAt,
        "#" => UnaryOperator::Hash,
        "@-@" => UnaryOperator::AtDashAt,
        "?-" => UnaryOperator::QuestionDash,
        "?|" => UnaryOperator::QuestionPipe,
        "!!" => UnaryOperator::PGPrefixFactorial,
        _ => return None,
    })
}
