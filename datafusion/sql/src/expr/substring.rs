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
use crate::utils::convert_parser_span;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::refusal_err;
use datafusion_common::{DFSchema, Result, ScalarValue};
use datafusion_common::not_impl_err;
use datafusion_expr::Expr;

use sqlparser::ast::{
    AstBox as SQLBox, AttachedToken, Expr as SQLExpr, Function as SQLFunction,
    FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, Ident,
    ObjectName,
};
use sqlparser::tokenizer::Span;

impl SqlToRel<'_> {
    /// `SUBSTR(string, start [, count])`. PostgreSQL's `substr` is an ordinary
    /// function, so the call plans like any other call to a function named
    /// `substr`. The `FROM`/`FOR` spelling belongs to `SUBSTRING` alone; with
    /// `SUBSTR` it is a syntax error. `extent` is the source of the call.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn sql_substr_to_expr(
        &self,
        expr: &SQLBox<SQLExpr>,
        substr_from: Option<&SQLBox<SQLExpr>>,
        substr_for: Option<&SQLBox<SQLExpr>>,
        comma_separated: bool,
        extent: Span,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if !comma_separated && (substr_from.is_some() || substr_for.is_some()) {
            return Err(sqlstate_datafusion_err(
                "42601",
                "syntax error: SUBSTR takes comma-separated arguments; FROM and FOR belong to SUBSTRING",
            ));
        }
        self.substring_function_to_expr(
            Ident::with_span(extent, "substr"),
            std::iter::once(expr).chain(substr_from).chain(substr_for),
            schema,
            planner_context,
        )
    }

    /// The call `name(arguments...)` of an ordinary function, whose name is one
    /// of the two whose calls the parser reads as the `SUBSTRING` syntax.
    fn substring_function_to_expr<'a>(
        &self,
        name: Ident,
        arguments: impl Iterator<Item = &'a SQLBox<SQLExpr>>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let args = arguments
            .map(|arg| FunctionArg::Unnamed(FunctionArgExpr::Expr(arg.as_ref().clone())))
            .collect();
        let function = SQLFunction {
            extent: AttachedToken::empty(),
            name: ObjectName::from(vec![name]),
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
    /// the call `substring(string, start [, count])`. The syntax names
    /// `pg_catalog.substring`, whose overload the arguments' types select:
    /// the one over three texts matches a SQL regular expression.
    #[expect(clippy::too_many_arguments)]
    pub(super) fn sql_substring_to_expr(
        &self,
        expr: &SQLBox<SQLExpr>,
        substring_from: Option<&SQLBox<SQLExpr>>,
        substring_for: Option<&SQLBox<SQLExpr>>,
        comma_separated: bool,
        extent: Span,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if comma_separated {
            return self.substring_function_to_expr(
                Ident::with_span(extent, "substring"),
                std::iter::once(expr)
                    .chain(substring_from)
                    .chain(substring_for),
                schema,
                planner_context,
            );
        }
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
                return refusal_err!("42601", "Substring without for/from is not valid {expr:?}");
            }
        };

        substring_args = match self.bind_grammar_call(
            "substring",
            substring_args,
            convert_parser_span(extent),
            schema,
        )? {
            PlannerResult::Planned(expr) => {
                return self.sql_syntax_call(SqlSyntaxCall::Substring, expr);
            }
            PlannerResult::Original(args) => args,
        };
        // Try to plan the substring expression using one of the registered planners
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_substring(substring_args)? {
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
