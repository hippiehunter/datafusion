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

use crate::planner::{PlannerContext, PlannerResult, SqlSyntaxCall, SqlToRel};
use arrow::datatypes::DataType;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_common::{not_impl_err, plan_err};
use datafusion_expr::{Expr, ExprSchemable};

use sqlparser::ast::{
    AstBox as SQLBox, AttachedToken, Expr as SQLExpr, Function as SQLFunction,
    FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName,
};

impl SqlToRel<'_> {
    /// `SUBSTR(string, start [, count])`. PostgreSQL's `substr` is an ordinary
    /// function, so the call plans like any other call to a function named
    /// `substr`. The `FROM`/`FOR` spelling belongs to `SUBSTRING` alone; with
    /// `SUBSTR` it is a syntax error.
    pub(super) fn sql_substr_to_expr(
        &self,
        expr: &SQLBox<SQLExpr>,
        substr_from: Option<&SQLBox<SQLExpr>>,
        substr_for: Option<&SQLBox<SQLExpr>>,
        comma_separated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if !comma_separated && (substr_from.is_some() || substr_for.is_some()) {
            return Err(sqlstate_datafusion_err(
                "42601",
                "syntax error: SUBSTR takes comma-separated arguments; FROM and FOR belong to SUBSTRING",
            ));
        }
        let args = std::iter::once(expr)
            .chain(substr_from)
            .chain(substr_for)
            .map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg.as_ref().clone())))
            .collect();
        let function = SQLFunction {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![Ident::new("substr")]),
            uses_odbc_syntax: false,
            parameters: FunctionArguments::None,
            args: FunctionArguments::List(FunctionArgumentList {
                duplicate_treatment: None,
                args,
                clauses: vec![],
                close_paren_token: AttachedToken::empty(),
            }),
            filter: None,
            null_treatment: None,
            nth_value_order: None,
            over: None,
            within_group: vec![],
        };
        self.sql_function_to_expr(&function, schema, planner_context)
    }

    /// `SUBSTRING(string FROM start [FOR count])`, or with `comma_separated`
    /// the call `substring(string, start [, count])`.
    pub(super) fn sql_substring_to_expr(
        &self,
        expr: &SQLBox<SQLExpr>,
        substring_from: Option<&SQLBox<SQLExpr>>,
        substring_for: Option<&SQLBox<SQLExpr>>,
        comma_separated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut substring_args = match (substring_from, substring_for) {
            (Some(from_expr), Some(for_expr)) => {
                let arg = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let from_logic = self.sql_expr_to_logical_expr(
                    from_expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let for_logic = self.sql_expr_to_logical_expr(
                    for_expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                // `SUBSTRING(text FROM pattern FOR escape)`: when the FROM
                // operand is itself text it is a SIMILAR pattern and FOR is the
                // escape, not a numeric start/length pair.
                if matches!(
                    from_logic.get_type(schema),
                    Ok(DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View)
                ) {
                    let func = self
                        .context_provider
                        .get_function_meta("__dbl_substring_similar")
                        .ok_or_else(|| {
                            datafusion_common::internal_datafusion_err!(
                                "Unable to find expected '__dbl_substring_similar' function"
                            )
                        })?;
                    return Ok(Expr::ScalarFunction(
                        datafusion_expr::expr::ScalarFunction::new_udf(
                            func,
                            vec![arg, from_logic, for_logic],
                        ),
                    ));
                }
                vec![arg, from_logic, for_logic]
            }
            (Some(from_expr), None) => {
                let arg = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let from_logic = self.sql_expr_to_logical_expr(
                    from_expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                vec![arg, from_logic]
            }
            (None, Some(for_expr)) => {
                let arg = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                // `SUBSTRING(text FOR n)` starts at the integer constant 1,
                // the start PostgreSQL's grammar supplies for the form.
                let from_logic = Expr::Literal(ScalarValue::Int32(Some(1)), None);
                let for_logic = self.sql_expr_to_logical_expr(
                    for_expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                vec![arg, from_logic, for_logic]
            }
            (None, None) => {
                return plan_err!("Substring without for/from is not valid {expr:?}");
            }
        };

        // Try to plan the substring expression using one of the registered planners
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_substring(substring_args)? {
                PlannerResult::Planned(expr) if comma_separated => return Ok(expr),
                PlannerResult::Planned(expr) => {
                    return self.sql_syntax_call(SqlSyntaxCall::Substring, expr);
                }
                PlannerResult::Original(args) => {
                    substring_args = args;
                }
            }
        }

        not_impl_err!(
            "Substring could not be planned by registered expr planner. \
                        Hint: Please try with `unicode_expressions` DataFusion feature enabled"
        )
    }
}
