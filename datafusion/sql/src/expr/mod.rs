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

use std::borrow::Borrow;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, TimeUnit};
use sqlparser::ast::Spanned;
use sqlparser::ast::{
    AccessExpr, ArrayElemTypeDef, AstBox as SQLBox, AttachedToken, BinaryOperator,
    CastFormat, CastKind, CeilFloorKind, DataType as SQLDataType, DateTimeField,
    Expr as SQLExpr, ExprWithAlias as SQLExprWithAlias, Ident, JsonPathElem,
    ListQuantifier, ObjectName, OracleIsPredicate, OracleVectorKeyword,
    QuantifiedPredicateKind, RowPatternSemantics, StructField, Subscript, TrimWhereField,
    TypedString, Value, ValueWithSpan, VectorDistanceOperator,
};

use datafusion_common::{
    DFSchema, Result, ScalarValue, Span, internal_datafusion_err, internal_err,
    not_impl_err, plan_datafusion_err, plan_err, sqlstate_datafusion_err,
};
use datafusion_common::descent::check_descent;
use datafusion_common::refusal_err;

use datafusion_common::Diagnostic;

use crate::utils::{convert_parser_location, convert_parser_span};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::expr::{
    AllExpr, AnyExpr, InList, Placeholder, QuantifiedSource, WildcardOptions,
};
use datafusion_expr::expr_rewriter::{HeldOperands, TypedOperand};
use datafusion_expr::row_pattern::RowPatternFunction;
use datafusion_expr::{
    BinaryExpr, Cast, Expr, ExprSchemable, GetFieldAccess, Like, Operator, lit,
};

use crate::planner::{
    BoundCall, PlannerContext, PlannerResult, RawBinaryExpr, RawCallForm, RawCastExpr,
    RawDistinctFromExpr, RawFieldAccessExpr, RawLikeExpr, RawSubscriptExpr,
    SqlJsonItemType, SqlSyntaxCall, SqlToRel, SubscriptStep, TrimSide, claimed_cast,
};

mod binary_op;
pub(crate) mod expanded_calls;
mod function;
pub use function::scalar_subquery_ordering;
pub(crate) mod grouping_set;
mod identifier;
pub use identifier::missing_from_entry_refusal;
pub(crate) mod oracle_keep;
mod order_by;
pub(crate) use order_by::PositionClause;
mod sql_json;
mod subquery;
pub(crate) use subquery::RowWidthRefusal;
use subquery::{RowElement, row_constructor_elements, written_subquery};
mod substring;
mod unary_op;
mod value;
use value::folded_number_constant;
pub use value::sql_number_literal;
mod window_frame;

/// The function Oracle's distance operators `<->`, `<=>` and `<#>` call:
/// `VECTOR_DISTANCE`, resolved through the context provider as an unqualified
/// call of it is.
pub(crate) const VECTOR_DISTANCE_FUNCTION: &str = "vector_distance";

impl SqlToRel<'_> {
    pub(crate) fn sql_expr_to_logical_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr(sql.expr, schema, planner_context)?;
        if let Some(alias) = sql.alias {
            expr = expr.alias(alias.value);
        }
        Ok(expr)
    }
    pub(crate) fn sql_expr_to_logical_expr(
        &self,
        sql: impl Borrow<SQLExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        enum StackEntry<'a> {
            SQLExpr(&'a SQLExpr),
            /// A condition that follows others of its chain, which `op` joins.
            LaterCondition(&'a SQLExpr, BinaryOperator),
            /// The last planned operand is a group of conditions
            /// ([`is_condition_group`]).
            ConditionGroup,
            Operator(BinaryOperator, sqlparser::tokenizer::Span),
        }

        // Virtual stack machine to convert SQLExpr to Expr
        // This allows visiting the expr tree in a depth-first manner which
        // produces expressions in postfix notations, i.e. `a + b` => `a b +`.
        // See https://github.com/apache/datafusion/issues/1444
        let mut stack = vec![StackEntry::SQLExpr(sql.borrow())];
        let mut eval_stack: Vec<TypedOperand> = vec![];

        while let Some(entry) = stack.pop() {
            check_descent()?;
            match entry {
                StackEntry::SQLExpr(sql_expr) => {
                    match sql_expr {
                        // The operands of a parenthesized operator are those
                        // of the operator: a chain is one however it is
                        // parenthesized.
                        SQLExpr::Nested(inner, _)
                            if matches!(
                                inner.as_ref(),
                                SQLExpr::BinaryOp { .. } | SQLExpr::Nested(..)
                            ) =>
                        {
                            stack.push(StackEntry::SQLExpr(inner.as_ref()));
                        }
                        SQLExpr::BinaryOp {
                            left,
                            op,
                            right,
                            op_token,
                        } => {
                            // `SQL%ROWCOUNT` is read as a modulo of two names
                            // and is the bind of the statement's PL unit as a
                            // whole.
                            if let Some(expr) =
                                self.context_provider.pl_unit_expression(sql_expr)?
                            {
                                eval_stack.push(TypedOperand::new(expr));
                            } else if matches!(op, BinaryOperator::Overlaps) {
                                let expr = self.plan_pg_overlaps_expr(
                                    left,
                                    right,
                                    schema,
                                    planner_context,
                                )?;
                                eval_stack.push(TypedOperand::new(expr));
                            } else if !matches!(
                                op,
                                BinaryOperator::And
                                    | BinaryOperator::Or
                                    | BinaryOperator::Assignment
                            ) && let Some(row) = row_constructor_elements(left)
                                && let Some(query) = written_subquery(right)
                            {
                                let expr = self.parse_row_comparison_subquery(
                                    &row,
                                    op,
                                    query,
                                    schema,
                                    planner_context,
                                )?;
                                eval_stack.push(TypedOperand::new(expr));
                            } else {
                                // Note the order that we push the entries to the stack
                                // is important. We want to visit the left node first.
                                stack.push(StackEntry::Operator(op.clone(), op_token.0));
                                let joins_conditions =
                                    matches!(op, BinaryOperator::And | BinaryOperator::Or);
                                stack.push(if joins_conditions {
                                    StackEntry::LaterCondition(right.as_ref(), op.clone())
                                } else {
                                    StackEntry::SQLExpr(right.as_ref())
                                });
                                stack.push(StackEntry::SQLExpr(left.as_ref()));
                            }
                        }
                        other => {
                            let expr = self.sql_expr_to_logical_expr_internal(
                                other,
                                schema,
                                planner_context,
                            )?;
                            eval_stack.push(TypedOperand::new(expr));
                        }
                    }
                }
                StackEntry::LaterCondition(condition, op) => match condition {
                    // The parser joins the later conditions of a long chain
                    // as a tree of their own.
                    SQLExpr::BinaryOp {
                        left,
                        op: joining,
                        right,
                        op_token,
                    } if *joining == op => {
                        stack.push(StackEntry::Operator(op.clone(), op_token.0));
                        stack
                            .push(StackEntry::LaterCondition(right.as_ref(), op.clone()));
                        stack.push(StackEntry::LaterCondition(left.as_ref(), op));
                    }
                    condition => {
                        if is_condition_group(&op, condition) {
                            stack.push(StackEntry::ConditionGroup);
                        }
                        stack.push(StackEntry::SQLExpr(condition));
                    }
                },
                StackEntry::ConditionGroup => {
                    let group = eval_stack.pop().unwrap().into_expr();
                    let group = self.plan_condition_group(group)?;
                    eval_stack.push(TypedOperand::new(group));
                }
                StackEntry::Operator(op, op_span) => {
                    let right = eval_stack.pop().unwrap();
                    let left = eval_stack.pop().unwrap();
                    // The operands are planned; what fails here is applying
                    // the operator to them, which PostgreSQL reports at the
                    // operator.
                    let operand =
                        self.apply_operator(op, left, right, schema).map_err(|error| {
                            if error.diagnostic().is_some() {
                                return error;
                            }
                            let message = error.message().into_owned();
                            error.with_diagnostic(Diagnostic::new_error(
                                message,
                                convert_parser_span(op_span),
                            ))
                        })?;
                    eval_stack.push(operand);
                }
            }
        }

        assert_eq!(1, eval_stack.len());
        Ok(eval_stack.pop().unwrap().into_expr())
    }

    /// `group`, conditions the SQL wrote in parentheses on the right of the
    /// operator that joins them, as the registered planners plan it.
    fn plan_condition_group(&self, mut group: Expr) -> Result<Expr> {
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_condition_group(group)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => group = original,
            }
        }
        Ok(group)
    }

    /// `left op right`, each operand planned. The planners are shown a deep
    /// operand of an arithmetic, bit or concatenation operator by its type:
    /// they ask for it several times, and in a long chain the left operand is
    /// all of the chain before the operator.
    fn apply_operator(
        &self,
        op: BinaryOperator,
        left: TypedOperand,
        right: TypedOperand,
        schema: &DFSchema,
    ) -> Result<TypedOperand> {
        let mut operands = HeldOperands::default();
        if !is_planned_by_type(&op) {
            let expr = self.build_logical_expr(
                op,
                left.into_expr(),
                right.into_expr(),
                schema,
            )?;
            return operands.finish(expr, schema);
        }
        let left = operands.show(left, schema);
        let right = operands.show(right, schema);
        if operands.is_empty() {
            let expr = self.build_logical_expr(op, left, right, schema)?;
            return operands.finish(expr, schema);
        }
        match self.build_logical_expr(op.clone(), left.clone(), right.clone(), schema) {
            Ok(expr) => operands.finish(expr, schema),
            // An error may name an operand, so it is the one that the
            // operands themselves give.
            Err(_) => {
                let left = operands.put_back(left)?;
                let right = operands.put_back(right)?;
                let expr = self.build_logical_expr(op, left, right, schema)?;
                operands.finish(expr, schema)
            }
        }
    }

    fn plan_pg_overlaps_expr(
        &self,
        left: &SQLExpr,
        right: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let (left_start_sql, left_end_sql) =
            Self::extract_pg_overlaps_period(left, "left")?;
        let (right_start_sql, right_end_sql) =
            Self::extract_pg_overlaps_period(right, "right")?;

        let left_end_is_interval = matches!(left_end_sql, SQLExpr::Interval(_));
        let right_end_is_interval = matches!(right_end_sql, SQLExpr::Interval(_));

        let left_start_expr =
            self.sql_expr_to_logical_expr(left_start_sql, schema, planner_context)?;
        let left_end_raw =
            self.sql_expr_to_logical_expr(left_end_sql, schema, planner_context)?;
        let right_start_expr =
            self.sql_expr_to_logical_expr(right_start_sql, schema, planner_context)?;
        let right_end_raw =
            self.sql_expr_to_logical_expr(right_end_sql, schema, planner_context)?;

        let left_end_expr = if left_end_is_interval {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(left_start_expr.clone()),
                Operator::Plus,
                Box::new(left_end_raw),
            ))
        } else {
            left_end_raw
        };
        let right_end_expr = if right_end_is_interval {
            Expr::BinaryExpr(BinaryExpr::new(
                Box::new(right_start_expr.clone()),
                Operator::Plus,
                Box::new(right_end_raw),
            ))
        } else {
            right_end_raw
        };

        let least = |lhs: Expr, rhs: Expr| -> Result<Expr> {
            let udf = self
                .context_provider
                .get_function_meta("least")
                .ok_or_else(|| {
                    plan_datafusion_err!("Function least is required to plan OVERLAPS")
                })?;
            Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![lhs, rhs],
            )))
        };
        let greatest = |lhs: Expr, rhs: Expr| -> Result<Expr> {
            let udf = self
                .context_provider
                .get_function_meta("greatest")
                .ok_or_else(|| {
                    plan_datafusion_err!("Function greatest is required to plan OVERLAPS")
                })?;
            Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                udf,
                vec![lhs, rhs],
            )))
        };

        let start1 = least(left_start_expr.clone(), left_end_expr.clone())?;
        let end1 = greatest(left_start_expr, left_end_expr)?;
        let start2 = least(right_start_expr.clone(), right_end_expr.clone())?;
        let end2 = greatest(right_start_expr, right_end_expr)?;

        // PostgreSQL OVERLAPS uses half-open intervals [start, end), with point-in-time
        // periods treated specially (start == end).
        let half_open_overlap = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(start1.clone()),
                Operator::Lt,
                Box::new(end2.clone()),
            ))),
            Operator::And,
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(start2.clone()),
                Operator::Lt,
                Box::new(end1.clone()),
            ))),
        ));

        let both_points_same = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(start1.clone()),
                    Operator::Eq,
                    Box::new(end1),
                ))),
                Operator::And,
                Box::new(Expr::BinaryExpr(BinaryExpr::new(
                    Box::new(start2.clone()),
                    Operator::Eq,
                    Box::new(end2),
                ))),
            ))),
            Operator::And,
            Box::new(Expr::BinaryExpr(BinaryExpr::new(
                Box::new(start1),
                Operator::Eq,
                Box::new(start2),
            ))),
        ));

        let mut group = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(half_open_overlap),
            Operator::Or,
            Box::new(both_points_same),
        ));
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_overlaps(group)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => group = original,
            }
        }
        Ok(group)
    }

    /// The start and end of the period on the `side` ("left" or "right") of
    /// an OVERLAPS expression.
    fn extract_pg_overlaps_period<'a>(
        expr: &'a SQLExpr,
        side: &str,
    ) -> Result<(&'a SQLExpr, &'a SQLExpr)> {
        match expr {
            SQLExpr::Nested(inner, _) => {
                Self::extract_pg_overlaps_period(inner.as_ref(), side)
            }
            SQLExpr::Tuple(values, _) => {
                if values.len() != 2 {
                    return refusal_err!(
                        "42601",
                        "wrong number of parameters on {side} side of OVERLAPS expression"
                    );
                }
                Ok((&values[0], &values[1]))
            }
            _ => not_impl_err!("OVERLAPS requires tuple arguments"),
        }
    }

    /// The infix operator `op` over two planned operands, typed against
    /// `schema` exactly as a written `left op right` is: the registered
    /// expression planners first, then the built-in operator. A host that
    /// plans an operator it identified by catalog identity, not by text,
    /// plans it here.
    pub fn plan_binary_operator(
        &self,
        op: BinaryOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.build_logical_expr(op, left, right, schema)
    }

    fn build_logical_expr(
        &self,
        op: BinaryOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        // try extension planers
        let mut binary_expr = RawBinaryExpr { op, left, right };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_binary_op(binary_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return Ok(expr);
                }
                PlannerResult::Original(expr) => {
                    binary_expr = expr;
                }
            }
        }

        let RawBinaryExpr { op, left, right } = binary_expr;
        if let BinaryOperator::VectorDistance(operator) = op {
            return self.vector_distance_operator(operator, left, right, schema);
        }
        Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            self.parse_sql_binary_op(&op)?,
            Box::new(right),
        )))
    }

    /// Oracle's `<->`, `<=>` and `<#>`: `VECTOR_DISTANCE(left, right, metric)`
    /// with the operator's metric, the same call `VECTOR_DISTANCE` with that
    /// metric keyword plans as. Its arguments go through the registered
    /// expression planners' `plan_function_arguments` as the call's do,
    /// which convert a text or parameter operand to the vector the function
    /// takes.
    fn vector_distance_operator(
        &self,
        operator: VectorDistanceOperator,
        left: Expr,
        right: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let Some(vector_distance) = self
            .context_provider
            .get_function_meta(VECTOR_DISTANCE_FUNCTION)
        else {
            return plan_err!(
                "the operator {operator} needs the function {VECTOR_DISTANCE_FUNCTION}"
            );
        };
        let mut args = vec![
            left,
            right,
            function::oracle_vector_keyword_literal(OracleVectorKeyword::Metric(
                operator.metric(),
            )),
        ];
        let call_name = ObjectName::from(vec![Ident::new(VECTOR_DISTANCE_FUNCTION)]);
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_function_arguments(
                &vector_distance,
                &call_name,
                None,
                args,
                schema,
            )? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => args = original,
            }
        }
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
            vector_distance,
            args,
        )))
    }

    /// `left op ANY (right)` or `left op ALL (right)`, `right` being a
    /// subquery or an array.
    fn sql_quantified_to_expr(
        &self,
        left: &SQLExpr,
        compare_op: &BinaryOperator,
        right: &SQLExpr,
        quantifier: &QuantifiedPredicateKind,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let all = matches!(quantifier, QuantifiedPredicateKind::All);
        if let SQLExpr::Subquery(subquery, _) = right {
            return if all {
                self.parse_all_subquery(left, compare_op, subquery, schema, planner_context)
            } else {
                self.parse_any_subquery(left, compare_op, subquery, schema, planner_context)
            };
        }
        let left = self.sql_expr_to_logical_expr(left, schema, planner_context)?;
        let array = self.sql_expr_to_logical_expr(right, schema, planner_context)?;
        self.plan_scalar_quantified(
            compare_op,
            left,
            QuantifiedSource::Array(Box::new(array)),
            all,
            schema,
        )
    }

    /// Bind a scalar comparison over a subquery's rows or an array's elements.
    fn plan_scalar_quantified(
        &self,
        compare_op: &BinaryOperator,
        left: Expr,
        source: QuantifiedSource,
        all: bool,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let (left, source) = match self
            .context_provider
            .plan_quantified_operator(compare_op, left, source, all, schema)?
        {
            PlannerResult::Planned(expr) => return Ok(expr),
            PlannerResult::Original(original) => original,
        };
        let op = self.parse_sql_binary_op(compare_op)?;
        Ok(if all {
            Expr::AllExpr(AllExpr::new(Box::new(left), op, source))
        } else {
            let (left, source) = match source {
                QuantifiedSource::Array(array)
                    if !self.context_provider.plans_definitions_as_written() =>
                {
                    let mut comparison = RawBinaryExpr {
                        op: compare_op.clone(),
                        left,
                        right: *array,
                    };
                    for planner in self.context_provider.get_expr_planners() {
                        match planner.plan_any(comparison)? {
                            PlannerResult::Planned(expr) => return Ok(expr),
                            PlannerResult::Original(original) => comparison = original,
                        }
                    }
                    (
                        comparison.left,
                        QuantifiedSource::Array(Box::new(comparison.right)),
                    )
                }
                _ => (left, source),
            };
            Expr::AnyExpr(AnyExpr::new(Box::new(left), op, source))
        })
    }

    /// Oracle's quantified comparison with an expression list,
    /// `left op ANY | SOME | ALL (e1, ..., en)`: an [`AnyExpr`] or [`AllExpr`]
    /// whose operand is `left`, evaluated once, and whose source is
    /// [`QuantifiedSource::Comparisons`]. Each comparison is `left op ei`
    /// planned exactly as that comparison written alone is, through the
    /// registered expression planners, with [`Expr::QuantifiedOperand`] (the
    /// operand's field) in place of `left`: each element is typed against
    /// the operand by the comparison's own rules (`varchar_column > ANY (1, 2)`
    /// compares as `varchar_column > 1` does), whatever the list's other
    /// elements are. The list is a list however many elements it has
    /// (`3 = ANY (1 + 2)`), except that one array element beside an operand
    /// that is not an array is the array the comparison quantifies over
    /// (`v = ANY (ARRAY[1, 0])`); an element is a value, a scalar subquery, a bind
    /// or, for a row operand, a row. A row operand takes only `=` and `<>`
    /// (ORA-01796). An untyped bind as the operand takes the type of the
    /// first typed element.
    fn sql_quantified_list_to_expr(
        &self,
        left: &SQLExpr,
        compare_op: &BinaryOperator,
        quantifier: ListQuantifier,
        list: &[SQLExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let op = match compare_op {
            BinaryOperator::Eq => Operator::Eq,
            BinaryOperator::NotEq => Operator::NotEq,
            BinaryOperator::Lt => Operator::Lt,
            BinaryOperator::LtEq => Operator::LtEq,
            BinaryOperator::Gt => Operator::Gt,
            BinaryOperator::GtEq => Operator::GtEq,
            other => {
                return refusal_err!("42809",
                    "the operator {other} does not compare with ANY, SOME or ALL"
                );
            }
        };
        if matches!(left, SQLExpr::Tuple(..))
            && !matches!(op, Operator::Eq | Operator::NotEq)
        {
            return Err(sqlstate_datafusion_err(
                "42601",
                "ORA-01796: this operator cannot be used with lists",
            ));
        }
        let mut operand = self.sql_expr_to_logical_expr(left, schema, planner_context)?;
        let elements = list
            .iter()
            .map(|element| {
                self.sql_expr_to_logical_expr(element, schema, planner_context)
            })
            .collect::<Result<Vec<_>>>()?;
        if elements.is_empty() {
            return refusal_err!("42601", "a quantified comparison list has no element");
        }
        // An array as the list's one element, beside an operand that is not
        // an array, is quantified over by its elements, as `op ANY (array)`
        // is: Oracle has no array values for a list to compare with whole.
        let quantifies_an_array = match elements.as_slice() {
            [element] => {
                is_list_typed(element, schema)? && !is_list_typed(&operand, schema)?
            }
            _ => false,
        };
        if quantifies_an_array {
            let array = elements.into_iter().next().ok_or_else(|| {
                internal_datafusion_err!("a one-element quantified list lost its element")
            })?;
            return self.plan_scalar_quantified(
                compare_op,
                operand,
                QuantifiedSource::Array(Box::new(array)),
                matches!(quantifier, ListQuantifier::All),
                schema,
            );
        }
        let typed_operand = match &operand {
            Expr::Placeholder(Placeholder {
                id, field: None, ..
            }) => elements.iter().find_map(|element| {
                element
                    .to_field(schema)
                    .ok()
                    .map(|(_, field)| field)
                    .filter(|field| !field.data_type().is_null())
                    .map(|field| {
                        Expr::Placeholder(Placeholder::new_with_field(
                            id.clone(),
                            Some(field),
                        ))
                    })
            }),
            _ => None,
        };
        if let Some(typed) = typed_operand {
            operand = typed;
        }
        let (_, operand_field) = operand.to_field(schema)?;
        let slot = Expr::quantified_operand(&operand_field);
        let comparisons = elements
            .into_iter()
            .map(|element| {
                self.build_logical_expr(compare_op.clone(), slot.clone(), element, schema)
            })
            .collect::<Result<Vec<_>>>()?;
        let source = QuantifiedSource::Comparisons(comparisons);
        Ok(match quantifier {
            ListQuantifier::All => {
                Expr::AllExpr(AllExpr::new(Box::new(operand), op, source))
            }
            ListQuantifier::Any | ListQuantifier::Some => {
                Expr::AnyExpr(AnyExpr::new(Box::new(operand), op, source))
            }
        })
    }

    /// `left IS [NOT] DISTINCT FROM right`, through the context provider's
    /// `plan_distinct_comparison` and the registered expression planners'
    /// `plan_distinct_from` before the null-safe comparison operator.
    fn sql_distinct_from_to_expr(
        &self,
        left: &SQLExpr,
        right: &SQLExpr,
        negated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let distinct_from = RawDistinctFromExpr {
            left: self.sql_expr_to_logical_expr(left, schema, planner_context)?,
            right: self.sql_expr_to_logical_expr(right, schema, planner_context)?,
            negated,
        };
        let mut distinct_from = match self
            .context_provider
            .plan_distinct_comparison(distinct_from, schema)?
        {
            PlannerResult::Planned(expr) => return Ok(expr),
            PlannerResult::Original(original) => original,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_distinct_from(distinct_from, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => distinct_from = original,
            }
        }
        let RawDistinctFromExpr {
            left,
            right,
            negated,
        } = distinct_from;
        let op = if negated {
            Operator::IsNotDistinctFrom
        } else {
            Operator::IsDistinctFrom
        };
        Ok(Expr::BinaryExpr(BinaryExpr::new(
            Box::new(left),
            op,
            Box::new(right),
        )))
    }

    /// `subject BETWEEN low AND high` as PostgreSQL's parser transforms it:
    /// `subject >= low AND subject <= high`, and NOT BETWEEN as
    /// `subject < low OR subject > high`, each comparison planned as its
    /// operator is. SYMMETRIC accepts either order of the bounds. The group
    /// then goes through the registered expression planners' `plan_between`.
    fn sql_between_to_expr(
        &self,
        subject: &Expr,
        low: &Expr,
        high: &Expr,
        negated: bool,
        symmetric: sqlparser::ast::BetweenSymmetric,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let compare = |op: BinaryOperator, bound: &Expr| {
            self.build_logical_expr(op, subject.clone(), bound.clone(), schema)
        };
        let within = |low: &Expr, high: &Expr| {
            self.build_logical_expr(
                BinaryOperator::And,
                compare(BinaryOperator::GtEq, low)?,
                compare(BinaryOperator::LtEq, high)?,
                schema,
            )
        };
        let outside = |low: &Expr, high: &Expr| {
            self.build_logical_expr(
                BinaryOperator::Or,
                compare(BinaryOperator::Lt, low)?,
                compare(BinaryOperator::Gt, high)?,
                schema,
            )
        };
        let mut group = match (symmetric, negated) {
            (sqlparser::ast::BetweenSymmetric::Symmetric, false) => self
                .build_logical_expr(
                    BinaryOperator::Or,
                    within(low, high)?,
                    within(high, low)?,
                    schema,
                )?,
            (sqlparser::ast::BetweenSymmetric::Symmetric, true) => self
                .build_logical_expr(
                    BinaryOperator::And,
                    outside(low, high)?,
                    outside(high, low)?,
                    schema,
                )?,
            (_, false) => within(low, high)?,
            (_, true) => outside(low, high)?,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_between(group)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => group = original,
            }
        }
        Ok(group)
    }

    /// Run an expression standing where the SQL requires a boolean through
    /// the registered expression planners' `plan_condition`. `construct`
    /// names the position as PostgreSQL's `coerce_to_boolean` does in its
    /// diagnostics: `WHERE`, `HAVING`, `JOIN/ON`, `FILTER`, `WHEN`, `CHECK`,
    /// `POLICY`, or the predicate (`IS TRUE`, ...) whose argument it is.
    pub fn plan_condition_expr(
        &self,
        expr: Expr,
        construct: &str,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let mut condition = expr;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_condition(condition, construct, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(expr) => condition = expr,
            }
        }
        Ok(condition)
    }

    /// The argument of the boolean test `construct` (`x IS TRUE`, ...), a
    /// position that requires a boolean.
    fn boolean_test_argument(
        &self,
        argument: &SQLExpr,
        construct: &str,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Box<Expr>> {
        let argument =
            self.sql_expr_to_logical_expr(argument, schema, planner_context)?;
        let argument = self.plan_condition_expr(argument, construct, schema)?;
        Ok(Box::new(argument))
    }

    pub fn sql_to_expr_with_alias(
        &self,
        sql: SQLExprWithAlias,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr =
            self.sql_expr_to_logical_expr_with_alias(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, &[expr.clone()])?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        Ok(expr)
    }

    /// Generate a relational expression from a SQL expression
    pub fn sql_to_expr(
        &self,
        sql: SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // The location of the original SQL expression in the source code
        let mut expr = self.sql_expr_to_logical_expr(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, std::slice::from_ref(&expr))?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        Ok(expr)
    }

    /// Generate an owned relational expression from borrowed SQL syntax.
    pub fn sql_to_expr_ref(
        &self,
        sql: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr = self.sql_expr_to_logical_expr(sql, schema, planner_context)?;
        expr = self.rewrite_partial_qualifier(expr, schema);
        self.validate_schema_satisfies_exprs(schema, std::slice::from_ref(&expr))?;
        let (expr, _) = expr.infer_placeholder_types(schema)?;
        Ok(expr)
    }

    /// Rewrite aliases which are not-complete (e.g. ones that only include only table qualifier in a schema.table qualified relation)
    fn rewrite_partial_qualifier(&self, expr: Expr, schema: &DFSchema) -> Expr {
        match expr {
            Expr::Column(col) => match &col.relation {
                Some(q) => {
                    match schema.iter().find(|(qualifier, field)| match qualifier {
                        Some(field_q) => {
                            field.name() == &col.name
                                && field_q.to_string().ends_with(&format!(".{q}"))
                        }
                        _ => false,
                    }) {
                        Some((qualifier, df_field)) => Expr::from((qualifier, df_field)),
                        None => Expr::Column(col),
                    }
                }
                None => Expr::Column(col),
            },
            _ => expr,
        }
    }

    /// Internal implementation. Use
    /// [`Self::sql_expr_to_logical_expr`] to plan exprs.
    #[cfg_attr(feature = "recursive_protection", recursive::recursive)]
    fn sql_expr_to_logical_expr_internal(
        &self,
        sql: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // NOTE: This function is called recursively, so each match arm body should be as
        //       small as possible to decrease stack requirement.
        //       Follow the common pattern of extracting into a separate function for
        //       non-trivial arms. See https://github.com/apache/datafusion/pull/12384 for
        //       more context.
        check_descent()?;
        if let Some(expr) = self.model_rule_expr(sql, planner_context)? {
            return Ok(expr);
        }
        // An expression the statement's PL unit supplies (a collection
        // element `v(i)` or `v(i).f`, an identifier or an attribute) is the
        // unit's bind, whatever kind of expression it is written as.
        if let Some(expr) = self.context_provider.pl_unit_expression(sql)? {
            return Ok(expr);
        }
        match sql {
            SQLExpr::Value(value) => {
                let expr = self.parse_value_at(
                    value.value.clone(),
                    value.span,
                    planner_context.prepare_param_data_types(),
                    planner_context,
                )?;
                self.context_provider.plan_literal(expr, value.span)
            }
            SQLExpr::Extract { field, expr, .. } => {
                // A field written as a string constant or a quoted identifier
                // names the field by its text, not by its quoted form.
                let field_name = match field {
                    DateTimeField::Custom(name) => name.value.clone(),
                    field => field.to_string(),
                };
                let mut extract_args = vec![
                    Expr::Literal(ScalarValue::from(field_name), None),
                    self.sql_expr_to_logical_expr(
                        expr.as_ref(),
                        schema,
                        planner_context,
                    )?,
                ];

                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_extract(extract_args)? {
                        PlannerResult::Planned(expr) => {
                            return self.sql_syntax_call(SqlSyntaxCall::Extract, expr);
                        }
                        PlannerResult::Original(args) => {
                            extract_args = args;
                        }
                    }
                }

                not_impl_err!("Extract not supported by ExprPlanner: {extract_args:?}")
            }

            SQLExpr::Array(arr) => {
                self.sql_array_literal(&arr.elem, schema, planner_context)
            }
            SQLExpr::Interval(interval) => {
                self.sql_interval_to_expr(false, interval, schema, planner_context)
            }
            SQLExpr::Identifier(id) => {
                self.sql_identifier_to_expr(id, schema, planner_context)
            }

            // <expr>["foo"], <expr>[4] or <expr>[4:5]
            SQLExpr::CompoundFieldAccess {
                root, access_chain, ..
            } => self.sql_compound_field_access_to_expr(
                root.as_ref(),
                access_chain,
                schema,
                planner_context,
            ),

            SQLExpr::CompoundIdentifier(ids) => {
                self.sql_compound_identifier_to_expr(ids, schema, planner_context)
            }

            SQLExpr::Case {
                operand,
                conditions,
                else_result,
                case_token: _,
                end_token: _,
            } => self.sql_case_identifier_to_expr(
                operand.as_ref(),
                conditions,
                else_result.as_ref(),
                schema,
                planner_context,
            ),

            SQLExpr::Cast {
                kind,
                expr,
                data_type,
                format,
                ..
            } => self.sql_cast_to_expr(
                kind,
                expr.as_ref(),
                data_type,
                format.as_ref(),
                schema,
                planner_context,
            ),

            SQLExpr::TypedString(
                literal @ TypedString {
                    data_type,
                    value,
                    uses_odbc_syntax: _,
                    extent: _,
                },
            ) => {
                if let Some(expr) = self.context_provider.plan_typed_literal(literal)? {
                    return Ok(expr);
                }
                // `TypedString::value` is not necessarily a string literal. For
                // example, PostgreSQL clients can produce `DATE $1`, which
                // sqlparser represents as a typed string containing a
                // placeholder. Plan the value through the same path as an
                // ordinary `SQLExpr::Value` so placeholders retain their
                // parameter field and unsupported values return an error rather
                // than panicking in `into_string().unwrap()`.
                let value_expr = self.parse_value(
                    value.clone().into(),
                    planner_context.prepare_param_data_types(),
                    planner_context,
                )?;
                if Self::is_regclass_sql_type(data_type) {
                    return self.sql_regclass_cast_from_arg_expr(value_expr);
                }

                self.finish_cast_expr(value_expr, data_type, CastKind::Cast, None, schema)
            }

            SQLExpr::IsNull { expr, .. } => {
                self.sql_null_test_to_expr(expr.as_ref(), false, schema, planner_context)
            }

            SQLExpr::IsNotNull { expr, .. } => {
                self.sql_null_test_to_expr(expr.as_ref(), true, schema, planner_context)
            }

            SQLExpr::OracleIs {
                expr,
                negated,
                predicate: OracleIsPredicate::Dangling,
                ..
            } => {
                let mut operand = self.sql_expr_to_logical_expr_internal(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_dangling_test(operand, schema)? {
                        PlannerResult::Planned(test) if *negated => {
                            return Ok(Expr::Not(Box::new(test)));
                        }
                        PlannerResult::Planned(test) => return Ok(test),
                        PlannerResult::Original(original) => operand = original,
                    }
                }
                not_impl_err!("IS DANGLING is not supported by this planner")
            }

            // `element MEMBER OF collection` is `element = ANY` over the
            // collection's elements, which an expression planner lists.
            SQLExpr::OracleMemberOf {
                expr,
                collection,
                negated,
            } => {
                let element = self.sql_expr_to_logical_expr_internal(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let mut collection = self.sql_expr_to_logical_expr_internal(
                    collection.as_ref(),
                    schema,
                    planner_context,
                )?;
                let mut elements = None;
                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_collection_elements(collection, schema)? {
                        PlannerResult::Planned(list) => {
                            elements = Some(list);
                            break;
                        }
                        PlannerResult::Original(original) => collection = original,
                    }
                }
                let Some(elements) = elements else {
                    return not_impl_err!("MEMBER OF is not supported by this planner");
                };
                let member = self.plan_scalar_quantified(
                    &BinaryOperator::Eq,
                    element,
                    QuantifiedSource::Array(Box::new(elements)),
                    false,
                    schema,
                )?;
                Ok(if *negated {
                    Expr::Not(Box::new(member))
                } else {
                    member
                })
            }

            SQLExpr::IsDistinctFrom(left, right) => self.sql_distinct_from_to_expr(
                left.as_ref(),
                right.as_ref(),
                false,
                schema,
                planner_context,
            ),

            SQLExpr::IsNotDistinctFrom(left, right) => self.sql_distinct_from_to_expr(
                left.as_ref(),
                right.as_ref(),
                true,
                schema,
                planner_context,
            ),

            SQLExpr::IsTrue { expr, .. } => Ok(Expr::IsTrue(
                self.boolean_test_argument(expr, "IS TRUE", schema, planner_context)?,
            )),

            SQLExpr::IsFalse { expr, .. } => Ok(Expr::IsFalse(
                self.boolean_test_argument(expr, "IS FALSE", schema, planner_context)?,
            )),

            SQLExpr::IsNotTrue { expr, .. } => Ok(Expr::IsNotTrue(
                self.boolean_test_argument(expr, "IS NOT TRUE", schema, planner_context)?,
            )),

            SQLExpr::IsNotFalse { expr, .. } => {
                Ok(Expr::IsNotFalse(self.boolean_test_argument(
                    expr,
                    "IS NOT FALSE",
                    schema,
                    planner_context,
                )?))
            }

            SQLExpr::IsUnknown { expr, .. } => Ok(Expr::IsUnknown(
                self.boolean_test_argument(expr, "IS UNKNOWN", schema, planner_context)?,
            )),

            SQLExpr::IsNotUnknown { expr, .. } => {
                Ok(Expr::IsNotUnknown(self.boolean_test_argument(
                    expr,
                    "IS NOT UNKNOWN",
                    schema,
                    planner_context,
                )?))
            }

            SQLExpr::IsJson {
                expr,
                negated,
                json_predicate_type,
                unique_keys,
                format_json,
                json_mode,
                scalar_policy,
                ..
            } => {
                if *format_json || json_mode.is_some() || scalar_policy.is_some() {
                    return not_impl_err!(
                        "Oracle IS JSON options require dialect expression lowering"
                    );
                }
                let inner_expr = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;

                // The predicate is grammar: the context provider hands the
                // planner its implementation for the item type and the
                // uniqueness constraint, which no ordinary call reaches.
                let item_type = match json_predicate_type {
                    Some(sqlparser::ast::JsonPredicateType::Array) => {
                        SqlJsonItemType::Array
                    }
                    Some(sqlparser::ast::JsonPredicateType::Object) => {
                        SqlJsonItemType::Object
                    }
                    Some(sqlparser::ast::JsonPredicateType::Scalar) => {
                        SqlJsonItemType::Scalar
                    }
                    Some(sqlparser::ast::JsonPredicateType::Value) => {
                        SqlJsonItemType::Value
                    }
                    None => SqlJsonItemType::Any,
                };
                let unique = matches!(
                    unique_keys,
                    Some(
                        sqlparser::ast::JsonPredicateUniqueKeyConstraint::WithUniqueKeys
                    )
                );
                let Some(func) = self
                    .context_provider
                    .get_sql_json_predicate(item_type, unique)
                else {
                    return not_impl_err!(
                        "IS JSON {item_type:?} (unique keys: {unique}) is not implemented"
                    );
                };
                let is_json_expr =
                    Expr::ScalarFunction(ScalarFunction::new_udf(func, vec![inner_expr]));

                // Apply negation if needed
                if *negated {
                    Ok(Expr::Not(Box::new(is_json_expr)))
                } else {
                    Ok(is_json_expr)
                }
            }

            // The SQL/XML expression forms plan as calls to the XML functions
            // the context provider registers, the way the IS JSON predicate
            // above resolves its own.
            SQLExpr::XmlParse {
                document_or_content,
                expr,
                ..
            } => {
                let name = match document_or_content {
                    sqlparser::ast::XmlDocumentOrContent::Document => "xmlparse_document",
                    sqlparser::ast::XmlDocumentOrContent::Content => "xmlparse_content",
                };
                let value = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                self.xml_function_call(name, vec![value])
            }

            // `XMLSERIALIZE({DOCUMENT | CONTENT} x AS type [[NO] INDENT])`
            // plans `xmlserialize(x, is_document, indent)` cast to the written
            // type; the host owns which target types are allowed. ENCODING and
            // VERSION carry nothing, as in PostgreSQL.
            SQLExpr::XmlSerialize {
                document_or_content,
                expr,
                as_type,
                indent,
                ..
            } => {
                let value = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let is_document = matches!(
                    document_or_content,
                    sqlparser::ast::XmlDocumentOrContent::Document
                );
                let serialized = self.xml_function_call(
                    "xmlserialize",
                    vec![value, lit(is_document), lit(*indent == Some(true))],
                )?;
                self.finish_cast_expr(serialized, as_type, CastKind::Cast, None, schema)
            }

            SQLExpr::XmlRoot {
                xml,
                version,
                standalone,
                ..
            } => {
                let document =
                    self.sql_expr_to_logical_expr(xml.as_ref(), schema, planner_context)?;
                let version = match version.as_ref() {
                    sqlparser::ast::XmlRootVersion::Version(value) => {
                        self.sql_expr_to_logical_expr(value, schema, planner_context)?
                    }
                    sqlparser::ast::XmlRootVersion::NoValue => {
                        lit(ScalarValue::Utf8(None))
                    }
                };
                let standalone = match standalone {
                    Some(sqlparser::ast::XmlRootStandalone::Yes) => lit("yes"),
                    Some(sqlparser::ast::XmlRootStandalone::No) => lit("no"),
                    _ => lit(ScalarValue::Utf8(None)),
                };
                self.xml_function_call("xmlroot", vec![document, version, standalone])
            }

            SQLExpr::XmlPi { name, content, .. } => {
                let mut args = vec![lit(name.value.clone())];
                if let Some(content) = content {
                    args.push(self.sql_expr_to_logical_expr(
                        content.as_ref(),
                        schema,
                        planner_context,
                    )?);
                }
                self.xml_function_call("xmlpi", args)
            }

            SQLExpr::XmlElement {
                name,
                attributes,
                content,
                ..
            } => {
                let mut attribute_args = Vec::new();
                for attribute in attributes.iter().flatten() {
                    attribute_args.push(lit(Self::xml_name_of(
                        attribute.alias.as_ref(),
                        &attribute.value,
                    )));
                    attribute_args.push(self.sql_expr_to_logical_expr(
                        &attribute.value,
                        schema,
                        planner_context,
                    )?);
                }
                let mut args = vec![
                    lit(Self::xml_element_name(name)),
                    self.xml_function_call("xmlattributes", attribute_args)?,
                ];
                for item in content {
                    args.push(self.sql_expr_to_logical_expr(
                        item,
                        schema,
                        planner_context,
                    )?);
                }
                self.xml_function_call("xmlelement", args)
            }

            SQLExpr::XmlForest { elements, .. } => {
                let mut args = Vec::with_capacity(elements.len() * 2);
                for element in elements {
                    args.push(lit(Self::xml_name_of(
                        element.alias.as_ref(),
                        &element.expr,
                    )));
                    args.push(self.sql_expr_to_logical_expr(
                        &element.expr,
                        schema,
                        planner_context,
                    )?);
                }
                self.xml_function_call("xmlforest", args)
            }

            SQLExpr::IsDocument { expr, negated, .. } => {
                let value = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let predicate = self.xml_function_call("xml_is_document", vec![value])?;
                if *negated {
                    Ok(Expr::Not(Box::new(predicate)))
                } else {
                    Ok(predicate)
                }
            }

            // A minus over a numeric constant, also through parentheses and
            // further minus signs, is the constant its folded sign spells:
            // `-(2147483648)` is the integer -2147483648, `-(-2147483648)`
            // the bigint 2147483648 (astrm LANE_B/18 N1).
            SQLExpr::UnaryOp { op, expr, .. } => match folded_number_constant(sql) {
                Some((number, negative)) => self.parse_sql_number(number, negative),
                None => {
                    self.parse_sql_unary_op(op, expr.as_ref(), schema, planner_context)
                }
            },

            SQLExpr::Between {
                expr,
                negated,
                low,
                high,
                symmetric,
            } => {
                let subject = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let low =
                    self.sql_expr_to_logical_expr(low.as_ref(), schema, planner_context)?;
                let high = self.sql_expr_to_logical_expr(
                    high.as_ref(),
                    schema,
                    planner_context,
                )?;
                self.sql_between_to_expr(
                    &subject, &low, &high, *negated, *symmetric, schema,
                )
            }

            SQLExpr::InList {
                expr,
                list,
                negated,
                ..
            } => self.sql_in_list_to_expr(
                expr.as_ref(),
                list,
                *negated,
                schema,
                planner_context,
            ),

            SQLExpr::Like {
                negated,
                expr,
                pattern,
                escape_char,
                quantifier,
                ..
            } => self.sql_like_to_expr(
                *negated,
                expr.as_ref(),
                pattern.as_ref(),
                escape_char.as_ref(),
                schema,
                planner_context,
                false,
                quantifier.as_ref(),
            ),

            SQLExpr::ILike {
                negated,
                expr,
                pattern,
                escape_char,
                quantifier,
                ..
            } => self.sql_like_to_expr(
                *negated,
                expr.as_ref(),
                pattern.as_ref(),
                escape_char.as_ref(),
                schema,
                planner_context,
                true,
                quantifier.as_ref(),
            ),

            SQLExpr::SimilarTo {
                negated,
                expr,
                pattern,
                escape_char,
            } => self.sql_similarto_to_expr(
                *negated,
                expr.as_ref(),
                pattern.as_ref(),
                escape_char.as_deref(),
                schema,
                planner_context,
            ),

            SQLExpr::RLike {
                negated,
                expr,
                pattern,
                regexp: _,
            } => {
                // RLIKE and REGEXP are aliases for regular expression matching
                // Convert to REGEXP_LIKE function call
                let args = vec![
                    self.sql_expr_to_logical_expr(
                        expr.as_ref(),
                        schema,
                        planner_context,
                    )?,
                    self.sql_expr_to_logical_expr(
                        pattern.as_ref(),
                        schema,
                        planner_context,
                    )?,
                ];

                let func = self
                    .context_provider
                    .get_function_meta("regexp_like")
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Unable to find expected 'regexp_like' function"
                        )
                    })?;

                let regexp_expr =
                    Expr::ScalarFunction(ScalarFunction::new_udf(func, args));

                if *negated {
                    Ok(Expr::Not(Box::new(regexp_expr)))
                } else {
                    Ok(regexp_expr)
                }
            }

            SQLExpr::BinaryOp { .. } => {
                internal_err!("binary_op should be handled by sql_expr_to_logical_expr.")
            }

            SQLExpr::Substring {
                expr,
                substring_from,
                substring_for,
                special,
                shorthand: true,
                extent,
            } => self.sql_substr_to_expr(
                expr,
                substring_from.as_ref(),
                substring_for.as_ref(),
                *special,
                extent.0,
                schema,
                planner_context,
            ),

            #[cfg(feature = "unicode_expressions")]
            SQLExpr::Substring {
                expr,
                substring_from,
                substring_for,
                special,
                shorthand: false,
                extent,
            } => self.sql_substring_to_expr(
                expr,
                substring_from.as_ref(),
                substring_for.as_ref(),
                *special,
                extent.0,
                schema,
                planner_context,
            ),

            #[cfg(not(feature = "unicode_expressions"))]
            SQLExpr::Substring { .. } => {
                internal_err!(
                    "statement substring requires compilation with feature flag: unicode_expressions."
                )
            }

            SQLExpr::SubstringSimilar {
                expr,
                pattern,
                escape,
                extent,
            } => {
                let value = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let pattern = self.sql_expr_to_logical_expr(
                    pattern.as_ref(),
                    schema,
                    planner_context,
                )?;
                let escape = self.sql_expr_to_logical_expr(
                    escape.as_ref(),
                    schema,
                    planner_context,
                )?;
                let call = match self.bind_grammar_call(
                    "substring",
                    vec![value, pattern, escape],
                    convert_parser_span(extent.0),
                    schema,
                )? {
                    PlannerResult::Planned(call) => call,
                    PlannerResult::Original(args) => {
                        self.named_function_call("__dbl_substring_similar", args)?
                    }
                };
                self.sql_syntax_call(SqlSyntaxCall::Substring, call)
            }

            SQLExpr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
                extent,
            } => self.sql_trim_to_expr(
                expr.as_ref(),
                trim_where.as_ref(),
                trim_what.as_ref(),
                trim_characters.as_ref(),
                convert_parser_span(extent.0),
                schema,
                planner_context,
            ),

            // Oracle's SYS_CONNECT_BY_PATH is an operation of the hierarchy of
            // its query level.
            SQLExpr::Function(function) if self.names_hierarchical_path(function) => {
                self.plan_hierarchical_operation(sql, planner_context)
            }
            SQLExpr::Function(function) => {
                self.sql_function_to_expr(function, schema, planner_context)
            }
            SQLExpr::OracleKeep { .. } => self.oracle_keep(sql, schema, planner_context),

            SQLExpr::Rollup(exprs, _) => {
                self.sql_rollup_to_expr(exprs, schema, planner_context)
            }
            SQLExpr::Cube(exprs, _) => {
                self.sql_cube_to_expr(exprs, schema, planner_context)
            }
            SQLExpr::GroupingSets(exprs, _) => {
                self.sql_grouping_sets_to_expr(exprs, schema, planner_context)
            }
            SQLExpr::GroupingSetsElements(elements, _) => {
                self.sql_grouping_sets_elements_to_expr(elements, schema, planner_context)
            }

            SQLExpr::Floor { expr, field, .. } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => self
                    .sql_fn_name_to_expr(expr.as_ref(), "floor", schema, planner_context),
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("FLOOR with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("FLOOR with scale is not supported")
                }
            },
            SQLExpr::Ceil { expr, field, .. } => match field {
                CeilFloorKind::DateTimeField(DateTimeField::NoDateTime) => self
                    .sql_fn_name_to_expr(expr.as_ref(), "ceil", schema, planner_context),
                CeilFloorKind::DateTimeField(_) => {
                    not_impl_err!("CEIL with datetime is not supported")
                }
                CeilFloorKind::Scale(_) => {
                    not_impl_err!("CEIL with scale is not supported")
                }
            },
            SQLExpr::Overlay {
                expr,
                overlay_what,
                overlay_from,
                overlay_for,
                extent,
            } => self.sql_overlay_to_expr(
                expr.as_ref(),
                overlay_what.as_ref(),
                overlay_from.as_ref(),
                overlay_for.as_ref(),
                convert_parser_span(extent.0),
                schema,
                planner_context,
            ),
            SQLExpr::Nested(e, _) => {
                self.sql_expr_to_logical_expr(e.as_ref(), schema, planner_context)
            }

            SQLExpr::Exists {
                subquery, negated, ..
            } => self.parse_exists_subquery(
                subquery.as_ref(),
                *negated,
                schema,
                planner_context,
            ),
            SQLExpr::InSubquery {
                expr,
                subquery,
                negated,
                ..
            } => self.parse_in_subquery(
                expr.as_ref(),
                subquery.as_ref(),
                *negated,
                schema,
                planner_context,
            ),
            SQLExpr::Subquery(subquery, _) => {
                self.parse_scalar_subquery(subquery.as_ref(), schema, planner_context)
            }

            SQLExpr::Struct { values, fields, .. } => {
                self.parse_struct(schema, planner_context, values, fields)
            }
            SQLExpr::Position { expr, r#in, extent } => self.sql_position_to_expr(
                expr.as_ref(),
                r#in.as_ref(),
                convert_parser_span(extent.0),
                schema,
                planner_context,
            ),
            SQLExpr::AtTimeZone {
                timestamp,
                time_zone,
            } => {
                let mut timestamp = self.sql_expr_to_logical_expr_internal(
                    timestamp.as_ref(),
                    schema,
                    planner_context,
                )?;
                let mut zone = self.sql_expr_to_logical_expr_internal(
                    time_zone.as_ref(),
                    schema,
                    planner_context,
                )?;
                // A dialect whose operator reads the operand's type plans it
                // here.
                for planner in self.context_provider.get_expr_planners() {
                    match planner.plan_at_time_zone(timestamp, zone, schema)? {
                        PlannerResult::Planned(planned) => return Ok(planned),
                        PlannerResult::Original(original) => (timestamp, zone) = original,
                    }
                }
                // `x AT TIME ZONE z` is PostgreSQL's grammar call
                // `pg_catalog.timezone(z, x)` when the catalog provides that
                // function, bound like any call, so an untyped zone takes the
                // type of the declaration it selects; otherwise a cast to a
                // zoned timestamp type.
                if self.context_provider.get_function_meta("timezone").is_some() {
                    let call = self.grammar_call(
                        "timezone",
                        vec![zone, timestamp],
                        None,
                        schema,
                    )?;
                    return self.sql_syntax_call(SqlSyntaxCall::AtTimeZone, call);
                }
                Ok(Expr::Cast(Cast::new(
                    Box::new(timestamp),
                    match time_zone.as_ref() {
                        SQLExpr::Value(value) if value.value.string_constant().is_some() => {
                            DataType::Timestamp(
                                TimeUnit::Nanosecond,
                                value.value.string_constant().map(Into::into),
                            )
                        }
                        other => {
                            return not_impl_err!(
                                "Unsupported ast node in sqltorel: {other:?}"
                            );
                        }
                    },
                )))
            }
            SQLExpr::AtLocal { timestamp, .. } => {
                let timestamp = self.sql_expr_to_logical_expr_internal(
                    timestamp.as_ref(),
                    schema,
                    planner_context,
                )?;
                let Some(timezone) = self.context_provider.get_function_meta("timezone")
                else {
                    return not_impl_err!("AT LOCAL requires a timezone() function");
                };
                self.sql_syntax_call(
                    SqlSyntaxCall::AtLocal,
                    Expr::ScalarFunction(ScalarFunction::new_udf(
                        timezone,
                        vec![timestamp],
                    )),
                )
            }
            SQLExpr::AnyOp {
                left,
                compare_op,
                right,
                ..
            } => self.sql_quantified_to_expr(
                left.as_ref(),
                compare_op,
                right.as_ref(),
                &QuantifiedPredicateKind::Any,
                schema,
                planner_context,
            ),
            SQLExpr::AllOp {
                left,
                compare_op,
                right,
                ..
            } => self.sql_quantified_to_expr(
                left.as_ref(),
                compare_op,
                right.as_ref(),
                &QuantifiedPredicateKind::All,
                schema,
                planner_context,
            ),
            SQLExpr::QuantifiedList {
                left,
                compare_op,
                quantifier,
                list,
                ..
            } => self.sql_quantified_list_to_expr(
                left.as_ref(),
                compare_op,
                *quantifier,
                list,
                schema,
                planner_context,
            ),
            // Oracle's hierarchical operators and pseudocolumns belong to the
            // hierarchy of their query level (ORA-01788 in a level without
            // CONNECT BY).
            SQLExpr::Prior(..)
            | SQLExpr::ConnectByRoot { .. }
            | SQLExpr::HierarchicalPseudoColumn { .. } => {
                self.plan_hierarchical_operation(sql, planner_context)
            }
            // `RUNNING op` / `FINAL op`, which the parser reads only in a
            // MATCH_RECOGNIZE clause's MEASURES and DEFINE: the operation
            // wrapping the call it qualifies, which the clause's planner
            // folds into that call (and refuses around anything else).
            SQLExpr::RowPatternSemantics {
                semantics, expr, ..
            } => {
                let operand = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let function = match semantics {
                    RowPatternSemantics::Running => RowPatternFunction::Running,
                    RowPatternSemantics::Final => RowPatternFunction::Final,
                };
                Ok(function.call(vec![operand]))
            }
            // Oracle's `column(+)`: the column, recorded for the WHERE
            // conjunct that marks it; refused wherever `(+)` is not allowed.
            SQLExpr::OuterJoin(column, _) => {
                self.plan_outer_join_marked_column(column, schema, planner_context)
            }
            #[expect(deprecated)]
            SQLExpr::Wildcard(_token) => Ok(Expr::Wildcard {
                qualifier: None,
                options: Box::new(WildcardOptions::default()),
            }),
            SQLExpr::QualifiedWildcard(object_name, _token) => {
                let qualifier =
                    self.object_name_to_table_reference(object_name.clone())?;
                // In value position PostgreSQL's `relation.*` is the relation's
                // whole-row value, as in `old.* IS DISTINCT FROM new.*` or
                // `(t.*).a`; only a select list expands it into columns.
                if let Some(record) = self.try_plan_whole_row_reference(
                    &qualifier,
                    schema,
                    planner_context,
                )? {
                    return Ok(record);
                }
                #[expect(deprecated)]
                Ok(Expr::Wildcard {
                    qualifier: Some(qualifier),
                    options: Box::new(WildcardOptions::default()),
                })
            }
            SQLExpr::Tuple(values, _) => {
                self.parse_tuple(schema, planner_context, values)
            }
            SQLExpr::JsonAccess { value, path, .. } => {
                self.plan_json_access(value.as_ref(), &path.path, schema, planner_context)
            }
            // A COLLATE clause names the collation an expression derives, which
            // the context provider resolves against its catalog. When it
            // registers the conventional resolver the clause is preserved as a
            // call to it carrying the resolved collation; otherwise the
            // collation carries no meaning here and the operand stands alone.
            SQLExpr::Collate {
                expr,
                collate_token,
                collation,
            } => {
                let operand = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                match self.context_provider.get_function_meta("pg_collate") {
                    Some(func) => {
                        // The catalog resolves the name for an operand of the
                        // type just planned, and a refusal is located at the
                        // COLLATE keyword, where PostgreSQL reports it (an
                        // operand type without collations, an unknown or
                        // misplaced name). A provider that resolves nothing keeps the
                        // name as written: a bare name as its identifier
                        // value, a qualified name as SQL text whose quoted
                        // parts stay exact. No part is re-cased here: the
                        // parser already applied the dialect's fold.
                        let (_, operand_field) = operand.to_field(schema)?;
                        let resolved = self
                            .context_provider
                            .resolve_collation(collation, &operand_field)
                            .map_err(|error| {
                                let message = error.to_string();
                                error.with_diagnostic(Diagnostic::new_error(
                                    message,
                                    convert_parser_span(collate_token.0),
                                ))
                            })?;
                        let name = match (resolved, collation.0.as_slice()) {
                            (Some(identity), _) => identity,
                            (None, [part]) => lit(part
                                .as_ident()
                                .map(|ident| ident.value.clone())
                                .unwrap_or_else(|| collation.to_string())),
                            (None, _) => lit(collation.to_string()),
                        };
                        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                            func,
                            vec![operand, name],
                        )))
                    }
                    None => Ok(operand),
                }
            }
            SQLExpr::CollationFor(expr, _) => {
                let operand = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                match self.context_provider.get_function_meta("pg_collation_for") {
                    Some(func) => self.sql_syntax_call(
                        SqlSyntaxCall::CollationFor,
                        Expr::ScalarFunction(ScalarFunction::new_udf(
                            func,
                            vec![operand],
                        )),
                    ),
                    None => not_impl_err!("COLLATION FOR is not supported"),
                }
            }
            // `x IS [NOT] [form] NORMALIZED` is the predicate form of
            // `is_normalized(x [, form])`; a form the SQL does not name is
            // the function's default, NFC.
            SQLExpr::IsNormalized {
                expr,
                form,
                negated,
                ..
            } => {
                let arg = self.sql_expr_to_logical_expr(
                    expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                let args = match form {
                    Some(form) => vec![arg, lit(form.to_string())],
                    None => vec![arg],
                };
                let fun = self
                    .context_provider
                    .get_function_meta("is_normalized")
                    .ok_or_else(|| {
                        internal_datafusion_err!(
                            "Unable to find expected 'is_normalized' function"
                        )
                    })?;
                let call = self.sql_syntax_call(
                    SqlSyntaxCall::IsNormalized,
                    Expr::ScalarFunction(ScalarFunction::new_udf(fun, args)),
                )?;
                Ok(if *negated {
                    Expr::Not(Box::new(call))
                } else {
                    call
                })
            }
            _ => not_impl_err!("Unsupported ast node in sqltorel: {sql:?}"),
        }
    }

    /// Parses a struct(..) expression and plans it creation
    fn parse_struct(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: &[SQLExpr],
        fields: &[StructField],
    ) -> Result<Expr> {
        if !fields.is_empty() {
            return not_impl_err!("Struct fields are not supported yet");
        }

        // Check if ALL values are assignments or NONE are
        let assignment_count = values
            .iter()
            .filter(|v| {
                matches!(
                    v,
                    SQLExpr::BinaryOp {
                        op: BinaryOperator::Assignment,
                        ..
                    }
                )
            })
            .count();

        // Validate: either all are assignments or none are
        if assignment_count > 0 && assignment_count != values.len() {
            return refusal_err!("42601",
                "Cannot mix named and unnamed fields in STRUCT. Found {} named fields and {} unnamed fields",
                assignment_count,
                values.len() - assignment_count
            );
        }

        let (mut create_struct_args, is_named_struct) =
            if assignment_count == values.len() {
                // Named struct syntax: extract field names and values
                let mut args = Vec::new();
                let mut field_names = std::collections::HashSet::new();

                for value in values {
                    if let SQLExpr::BinaryOp {
                        left,
                        op: BinaryOperator::Assignment,
                        right,
                        ..
                    } = value
                    {
                        // Extract field name from left side
                        let field_name = match left.as_ref() {
                            SQLExpr::Identifier(id) => id.value.clone(),
                            _ => {
                                return refusal_err!("42601",
                                    "Expected identifier on left side of := in STRUCT"
                                );
                            }
                        };

                        // Check for duplicate field names
                        if !field_names.insert(field_name.clone()) {
                            return refusal_err!("42701",
                                "Duplicate field name '{}' in STRUCT",
                                field_name
                            );
                        }

                        // Add field name as string literal
                        args.push(lit(field_name));

                        // Add field value
                        args.push(self.sql_expr_to_logical_expr(
                            right.as_ref(),
                            schema,
                            planner_context,
                        )?);
                    } else {
                        // This should never happen due to our validation above
                        return refusal_err!("42601",
                            "Expected assignment operator := in named STRUCT syntax"
                        );
                    }
                }
                (args, true)
            } else {
                // Unnamed struct syntax
                (
                    self.create_struct_expr(values, schema, planner_context)?,
                    false,
                )
            };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_struct_literal(create_struct_args, is_named_struct)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(args) => create_struct_args = args,
            }
        }
        not_impl_err!("Struct not supported by ExprPlanner: {create_struct_args:?}")
    }

    /// A parenthesized list of expressions, `(a, b + 1, 'c')`, is a row
    /// constructor: it plans exactly as `ROW(a, b + 1, 'c')` does.
    fn parse_tuple(
        &self,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        values: &[SQLExpr],
    ) -> Result<Expr> {
        self.parse_struct(schema, planner_context, values, &[])
    }

    fn sql_position_to_expr(
        &self,
        substr_expr: &SQLExpr,
        str_expr: &SQLExpr,
        span: Option<Span>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let substr =
            self.sql_expr_to_logical_expr(substr_expr, schema, planner_context)?;
        let fullstr = self.sql_expr_to_logical_expr(str_expr, schema, planner_context)?;
        let mut position_args = match self.bind_grammar_call(
            "position",
            vec![fullstr, substr],
            span,
            schema,
        )? {
            PlannerResult::Planned(expr) => {
                return self.sql_syntax_call(SqlSyntaxCall::Position, expr);
            }
            PlannerResult::Original(args) => args,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_position(position_args)? {
                PlannerResult::Planned(expr) => {
                    return self.sql_syntax_call(SqlSyntaxCall::Position, expr);
                }
                PlannerResult::Original(args) => {
                    position_args = args;
                }
            }
        }

        not_impl_err!("Position not supported by ExprPlanner: {position_args:?}")
    }

    /// The call of `pg_catalog`'s `function` over `args` that PostgreSQL's
    /// grammar makes of the syntax at `span`. `Original` gives the arguments
    /// back where the provider does not bind the call.
    pub(super) fn bind_grammar_call(
        &self,
        function: &str,
        args: Vec<Expr>,
        span: Option<Span>,
        schema: &DFSchema,
    ) -> Result<PlannerResult<Vec<Expr>>> {
        let name_parts = ["pg_catalog".to_string(), function.to_string()];
        let argument_names = vec![None; args.len()];
        let mut call = RawCallForm {
            name: name_parts.join("."),
            name_span: span,
            args,
            arg_spans: Vec::new(),
            within_group: 0,
            star: false,
            variadic: false,
            distinct: false,
            order_by: false,
            filter: false,
            over: false,
            resolved: None,
        };
        let (function, args, result) = match self.bind_routine_call(
            &name_parts,
            &mut call,
            &argument_names,
            schema,
        )? {
            None => return Ok(PlannerResult::Original(call.args)),
            Some(BoundCall::Function {
                function,
                args,
                result,
                ..
            }) => (function, args, result),
            Some(_) => {
                return internal_err!("{} is not a scalar function", call.name);
            }
        };
        let object_name = ObjectName::from(name_parts.map(Ident::new).to_vec());
        let call = match self.plan_bound_arguments(
            &function,
            &object_name,
            span,
            args,
            schema,
        )? {
            PlannerResult::Planned(expr) => expr,
            PlannerResult::Original(args) => {
                Expr::ScalarFunction(ScalarFunction::new_udf(function, args))
            }
        };
        Ok(PlannerResult::Planned(function::converted_result(call, result)))
    }

    /// [`Self::bind_grammar_call`], or, where the provider binds no such
    /// call, one of its function named `function`.
    fn grammar_call(
        &self,
        function: &str,
        args: Vec<Expr>,
        span: Option<Span>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        match self.bind_grammar_call(function, args, span, schema)? {
            PlannerResult::Planned(call) => Ok(call),
            PlannerResult::Original(args) => self.named_function_call(function, args),
        }
    }

    /// A call of the provider's function named `name`.
    fn named_function_call(&self, name: &str, args: Vec<Expr>) -> Result<Expr> {
        let func = self
            .context_provider
            .get_function_meta(name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{name}' function")
            })?;
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(func, args)))
    }

    /// `planned`, marked by the first expression planner that marks the SQL
    /// syntax `syntax` it was written in.
    pub(super) fn sql_syntax_call(
        &self,
        syntax: SqlSyntaxCall,
        planned: Expr,
    ) -> Result<Expr> {
        let mut planned = planned;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_sql_syntax_call(syntax, planned)? {
                PlannerResult::Planned(marked) => return Ok(marked),
                PlannerResult::Original(original) => planned = original,
            }
        }
        Ok(planned)
    }

    // Handles a call to struct(...) where the arguments are not named. For example
    // `struct (v, v2)` by creating a call to the `struct` function
    // which will create a struct with fields named `c0`, `c1`, etc.
    fn create_struct_expr(
        &self,
        values: &[SQLExpr],
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let mut fields = Vec::with_capacity(values.len());
        for value in values {
            let columns = match RowElement::of(value) {
                RowElement::Columns(relation) => {
                    self.columns_of_relation(relation, input_schema, planner_context)?
                }
                RowElement::Value(_) => None,
            };
            match columns {
                Some(columns) => fields.extend(columns),
                None => fields.push(self.sql_expr_to_logical_expr(
                    value,
                    input_schema,
                    planner_context,
                )?),
            }
        }
        Ok(fields)
    }

    fn sql_in_list_to_expr(
        &self,
        expr: &SQLExpr,
        list: &[SQLExpr],
        negated: bool,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // The tested value is planned before the list, so an error in it is
        // reported first, as PostgreSQL's transformAExprIn reports it.
        let rows = std::iter::once(expr)
            .chain(list)
            .all(|value| row_constructor_elements(value).is_some());
        let expr = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let list_expr = list
            .iter()
            .map(|e| self.sql_expr_to_logical_expr(e, schema, planner_context))
            .collect::<Result<Vec<_>>>()?;

        // Rows written in the list are compared with the tested row one by
        // one, so the fields of each may have types of their own. As one
        // array of records, which is how a list is printed, they could not.
        if rows && self.context_provider.plans_definitions_as_written() {
            let (op, joined) = if negated {
                (BinaryOperator::NotEq, Operator::And)
            } else {
                (BinaryOperator::Eq, Operator::Or)
            };
            let compared = list_expr
                .into_iter()
                .map(|row| self.build_logical_expr(op.clone(), expr.clone(), row, schema))
                .reduce(|before, next| {
                    Ok(Expr::BinaryExpr(BinaryExpr::new(
                        Box::new(before?),
                        joined,
                        Box::new(next?),
                    )))
                });
            return compared.unwrap_or_else(|| {
                refusal_err!("42601", "an IN list has no element")
            });
        }

        let list = InList::new(Box::new(expr), list_expr, negated);
        Ok(match self.context_provider.plan_in_list(list, schema)? {
            PlannerResult::Planned(compared) => compared,
            PlannerResult::Original(list) => Expr::InList(list),
        })
    }

    #[expect(clippy::too_many_arguments)]
    fn sql_like_to_expr(
        &self,
        negated: bool,
        expr: &SQLExpr,
        pattern: &SQLExpr,
        escape_char: Option<&Value>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        case_insensitive: bool,
        quantifier: Option<&QuantifiedPredicateKind>,
    ) -> Result<Expr> {
        if let Some(quantifier) = quantifier {
            // `x LIKE ANY (patterns)` is `x ~~ ANY (patterns)`, over an array
            // and over a subquery.
            if escape_char.is_some() {
                return not_impl_err!("ESCAPE with a quantified LIKE pattern");
            }
            let op = match (negated, case_insensitive) {
                (false, false) => BinaryOperator::PGLikeMatch,
                (false, true) => BinaryOperator::PGILikeMatch,
                (true, false) => BinaryOperator::PGNotLikeMatch,
                (true, true) => BinaryOperator::PGNotILikeMatch,
            };
            return self.sql_quantified_to_expr(
                expr,
                &op,
                pattern,
                quantifier,
                schema,
                planner_context,
            );
        }
        let pattern = self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        // PostgreSQL's `x LIKE p ESCAPE e` is `x ~~ like_escape(p, e)`:
        // `like_escape` rewrites the pattern to one whose escape character is
        // the backslash. A one-character escape is kept on the expression.
        // Any other escape is planned as PostgreSQL plans it, so the empty
        // string, which means no escape character, doubles each backslash of
        // the pattern row by row, and a longer string is `like_escape`'s
        // error.
        let single_char = |text: &str| {
            let mut chars = text.chars();
            match (chars.next(), chars.next()) {
                (Some(ch), None) => Some(ch),
                _ => None,
            }
        };
        let (pattern, escape_char) = match escape_char {
            None => (pattern, None),
            Some(value) => match value {
                value if value.string_constant().and_then(single_char).is_some() => {
                    (pattern, value.string_constant().and_then(single_char))
                }
                value => {
                    let escape = self.sql_expr_to_logical_expr(
                        &SQLExpr::Value(value.clone().with_empty_span()),
                        schema,
                        planner_context,
                    )?;
                    (
                        self.grammar_call(
                            "like_escape",
                            vec![pattern, escape],
                            None,
                            schema,
                        )?,
                        None,
                    )
                }
            },
        };
        let mut like = RawLikeExpr {
            negated,
            expr: self.sql_expr_to_logical_expr(expr, schema, planner_context)?,
            pattern,
            escape_char,
            case_insensitive,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_like(like, schema)? {
                PlannerResult::Planned(planned) => return Ok(planned),
                PlannerResult::Original(original) => like = original,
            }
        }
        let RawLikeExpr {
            negated,
            expr,
            pattern,
            escape_char,
            case_insensitive,
        } = like;
        Ok(Expr::Like(Like::new(
            negated,
            Box::new(expr),
            Box::new(pattern),
            escape_char,
            case_insensitive,
        )))
    }

    fn sql_similarto_to_expr(
        &self,
        negated: bool,
        expr: &SQLExpr,
        pattern: &SQLExpr,
        escape: Option<&SQLExpr>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // PostgreSQL's `x [NOT] SIMILAR TO p [ESCAPE e]` is
        // `x [!]~ similar_to_escape(p [, e])`: the pattern becomes a POSIX
        // regular expression, matched with the regex operator. The escape is
        // any expression, planned like the pattern.
        let value = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let pattern = self.sql_expr_to_logical_expr(pattern, schema, planner_context)?;
        let mut args = vec![pattern];
        if let Some(escape) = escape {
            args.push(self.sql_expr_to_logical_expr(escape, schema, planner_context)?);
        }
        let regex = self.grammar_call("similar_to_escape", args, None, schema)?;
        // Planned as the written operator is, so the extension planners
        // resolve `~` over the value's type before any coercion.
        let op = if negated {
            BinaryOperator::PGRegexNotMatch
        } else {
            BinaryOperator::PGRegexMatch
        };
        self.build_logical_expr(op, value, regex, schema)
    }

    #[expect(clippy::too_many_arguments)]
    fn sql_trim_to_expr(
        &self,
        expr: &SQLExpr,
        trim_where: Option<&TrimWhereField>,
        trim_what: Option<&SQLBox<SQLExpr>>,
        trim_characters: Option<&Vec<SQLExpr>>,
        span: Option<Span>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let args = match (trim_what, trim_characters) {
            (Some(to_trim), None) => {
                let to_trim = self.sql_expr_to_logical_expr(
                    to_trim.as_ref(),
                    schema,
                    planner_context,
                )?;
                Ok(vec![arg, to_trim])
            }
            (None, Some(trim_characters)) => {
                if let Some(first) = trim_characters.first() {
                    let to_trim =
                        self.sql_expr_to_logical_expr(first, schema, planner_context)?;
                    Ok(vec![arg, to_trim])
                } else {
                    refusal_err!("42601", "TRIM CHARACTERS cannot be empty")
                }
            }
            (Some(_), Some(_)) => {
                refusal_err!("42601", "Both TRIM and TRIM CHARACTERS cannot be specified")
            }
            (None, None) => Ok(vec![arg]),
        }?;

        let (fun_name, side) = match trim_where {
            Some(TrimWhereField::Leading) => ("ltrim", TrimSide::Leading),
            Some(TrimWhereField::Trailing) => ("rtrim", TrimSide::Trailing),
            // PostgreSQL has no `trim` function: TRIM without a side is BOTH.
            Some(TrimWhereField::Both) | None => ("btrim", TrimSide::Both),
        };
        let call = self.grammar_call(fun_name, args, span, schema)?;
        self.sql_syntax_call(SqlSyntaxCall::Trim(side), call)
    }

    #[expect(clippy::too_many_arguments)]
    fn sql_overlay_to_expr(
        &self,
        expr: &SQLExpr,
        overlay_what: &SQLExpr,
        overlay_from: &SQLExpr,
        overlay_for: Option<&SQLBox<SQLExpr>>,
        span: Option<Span>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        let what_arg =
            self.sql_expr_to_logical_expr(overlay_what, schema, planner_context)?;
        let from_arg =
            self.sql_expr_to_logical_expr(overlay_from, schema, planner_context)?;
        let overlay_args = match overlay_for {
            Some(for_expr) => {
                let for_expr = self.sql_expr_to_logical_expr(
                    for_expr.as_ref(),
                    schema,
                    planner_context,
                )?;
                vec![arg, what_arg, from_arg, for_expr]
            }
            None => vec![arg, what_arg, from_arg],
        };
        let mut overlay_args =
            match self.bind_grammar_call("overlay", overlay_args, span, schema)? {
                PlannerResult::Planned(expr) => {
                    return self.sql_syntax_call(SqlSyntaxCall::Overlay, expr);
                }
                PlannerResult::Original(args) => args,
            };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_overlay(overlay_args)? {
                PlannerResult::Planned(expr) => {
                    return self.sql_syntax_call(SqlSyntaxCall::Overlay, expr);
                }
                PlannerResult::Original(args) => overlay_args = args,
            }
        }
        not_impl_err!("Overlay not supported by ExprPlanner: {overlay_args:?}")
    }

    fn sql_cast_to_expr(
        &self,
        cast_kind: &CastKind,
        expr: &SQLExpr,
        data_type: &SQLDataType,
        format: Option<&CastFormat>,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        // A FORMAT reaches the expression planners, which may claim it; an
        // unclaimed one is refused by `RawCastExpr::into_unclaimed_cast`.
        if format.is_none() && Self::is_regclass_sql_type(data_type) {
            return self.sql_regclass_cast_to_expr(expr, schema, planner_context);
        }

        let expr = match (
            Self::array_constructor(expr),
            Self::sql_array_element_type(data_type),
        ) {
            (Some(elements), Some(element_type))
                if matches!(cast_kind, CastKind::Cast | CastKind::DoubleColon) =>
            {
                self.sql_cast_array_constructor(
                    elements,
                    data_type,
                    element_type,
                    cast_kind,
                    schema,
                    planner_context,
                )?
            }
            _ => self.sql_expr_to_logical_expr(expr, schema, planner_context)?,
        };
        if let Some(CastFormat::DefaultOnConversionError(default)) = format {
            let target = self.written_cast_target(data_type)?;
            let default =
                self.sql_expr_to_logical_expr(default.as_ref(), schema, planner_context)?;
            return self.context_provider.plan_conversion_default(
                "cast",
                Some(target),
                vec![expr],
                default,
                schema,
            );
        }
        self.finish_cast_expr(expr, data_type, cast_kind.clone(), format.cloned(), schema)
    }

    /// The members of the ARRAY constructor `expr` is, looking through
    /// parentheses only.
    fn array_constructor(expr: &SQLExpr) -> Option<&[SQLExpr]> {
        match expr {
            SQLExpr::Array(array) => Some(array.elem.as_slice()),
            SQLExpr::Nested(inner, _) => Self::array_constructor(inner.as_ref()),
            _ => None,
        }
    }

    /// The element type an array type spelling declares, through every
    /// dimension it writes.
    fn sql_array_element_type(data_type: &SQLDataType) -> Option<&SQLDataType> {
        let SQLDataType::Array(
            ArrayElemTypeDef::SquareBracket(inner, _)
            | ArrayElemTypeDef::AngleBracket(inner)
            | ArrayElemTypeDef::Parenthesis(inner),
        ) = data_type
        else {
            return None;
        };
        let inner: &SQLDataType = inner.as_ref();
        Some(Self::sql_array_element_type(inner).unwrap_or(inner))
    }

    /// Plan an ARRAY constructor written directly under a cast to an array
    /// type. PostgreSQL types such a constructor in the cast's type instead
    /// of resolving its members among themselves: every member is cast to
    /// the element type, or to the array type once any member is itself an
    /// array. A nested constructor is one more dimension of the same array:
    /// its members are cast the same way and it is then a member of the
    /// array type like any other array-valued member, so every dimension
    /// carries the one type the cast names.
    fn sql_cast_array_constructor(
        &self,
        elements: &[SQLExpr],
        array_type: &SQLDataType,
        element_type: &SQLDataType,
        cast_kind: &CastKind,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut multidimensional = false;
        let mut members = Vec::with_capacity(elements.len());
        for element in elements {
            if let Some(nested) = Self::array_constructor(element) {
                multidimensional = true;
                let dimension = self.sql_cast_array_constructor(
                    nested,
                    array_type,
                    element_type,
                    cast_kind,
                    schema,
                    planner_context,
                )?;
                members.push(dimension);
            } else {
                let member =
                    self.sql_expr_to_logical_expr(element, schema, planner_context)?;
                multidimensional |= matches!(
                    member.get_type(schema)?,
                    DataType::List(_)
                        | DataType::LargeList(_)
                        | DataType::FixedSizeList(_, _)
                );
                members.push(member);
            }
        }
        let member_type = if multidimensional {
            array_type
        } else {
            element_type
        };
        let values = members
            .into_iter()
            .map(|member| {
                if Self::is_regclass_sql_type(member_type) {
                    self.sql_regclass_cast_from_arg_expr(member)
                } else {
                    self.finish_cast_expr(
                        member,
                        member_type,
                        cast_kind.clone(),
                        None,
                        schema,
                    )
                }
            })
            .collect::<Result<Vec<_>>>()?;
        self.try_plan_array_literal(values, schema)
    }

    /// Build a call to one of the SQL/XML functions the context provider
    /// registers. The XML expression forms have no logical-plan node of their
    /// own, so each is planned as the function that implements it.
    fn xml_function_call(&self, name: &str, args: Vec<Expr>) -> Result<Expr> {
        let Some(func) = self.context_provider.get_function_meta(name) else {
            return not_impl_err!(
                "SQL/XML requires the '{name}' function to be registered"
            );
        };
        Ok(Expr::ScalarFunction(ScalarFunction::new_udf(func, args)))
    }

    /// The name an `XMLELEMENT` gives its element, which is written as an
    /// identifier rather than as a string.
    fn xml_element_name(name: &SQLExpr) -> String {
        match name {
            SQLExpr::Identifier(ident) => ident.value.clone(),
            other => other.to_string(),
        }
    }

    /// The name an `XMLATTRIBUTES` entry or an `XMLFOREST` element takes: its
    /// alias when written, else the expression's own spelling.
    fn xml_name_of(alias: Option<&Ident>, value: &SQLExpr) -> String {
        match alias {
            Some(alias) => alias.value.clone(),
            None => value.to_string(),
        }
    }

    pub(crate) fn finish_cast_expr(
        &self,
        expr: Expr,
        sql_data_type: &SQLDataType,
        cast_kind: CastKind,
        format: Option<CastFormat>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let sql_data_type = match self.context_provider.get_type_planner() {
            Some(type_planner) => type_planner
                .canonical_type_spelling(sql_data_type)?
                .unwrap_or_else(|| sql_data_type.clone()),
            None => sql_data_type.clone(),
        };
        let target = self.written_cast_target(&sql_data_type)?;
        let target = match self.context_provider.get_type_planner() {
            Some(type_planner) => {
                type_planner.cast_target_field(&expr, schema, target)?
            }
            None => target,
        };
        // A `::` cast is the provider's to plan first: its dialect may read
        // the value through the type's input where CAST converts otherwise.
        if matches!(cast_kind, CastKind::DoubleColon)
            && let Some(planned) = self.context_provider.plan_double_colon_cast(
                expr.clone(),
                target.data_type(),
                Some(Arc::clone(&target)),
            )?
        {
            return claimed_cast(planned, &target, schema);
        }
        let mut cast_expr = RawCastExpr {
            cast_kind,
            expr,
            field: Arc::clone(&target),
            format,
        };

        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_cast(cast_expr, schema)? {
                PlannerResult::Planned(expr) => {
                    return claimed_cast(expr, &target, schema);
                }
                PlannerResult::Original(expr) => {
                    cast_expr = expr;
                }
            }
        }
        cast_expr.into_unclaimed_cast(schema)
    }

    /// The target of a cast the SQL wrote: the field the type declares, named
    /// by the written type so the cast states its output's metadata (none, for
    /// a type that declares none) instead of keeping the source's.
    pub(crate) fn written_cast_target(
        &self,
        sql_data_type: &SQLDataType,
    ) -> Result<FieldRef> {
        let declared = self.convert_data_type_to_field(sql_data_type)?;
        Ok(Arc::new(
            Field::new(
                sql_data_type.to_string(),
                declared.data_type().clone(),
                true,
            )
            .with_metadata(declared.metadata().clone()),
        ))
    }

    fn sql_regclass_cast_to_expr(
        &self,
        expr: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let arg = self.sql_expr_to_logical_expr(expr, schema, planner_context)?;
        self.regclass_cast_of(arg, schema)
    }

    /// The cast the SQL writes of `operand`, a value already planned, to
    /// `data_type`, planned as `CAST(operand AS data_type)` is: `regclass`
    /// through its input or text function, any other type through the
    /// expression planners' cast. A host that plans a written cast over a
    /// value it bound itself plans it here.
    pub fn plan_written_cast(
        &self,
        operand: Expr,
        data_type: &SQLDataType,
        schema: &DFSchema,
    ) -> Result<Expr> {
        if Self::is_regclass_sql_type(data_type) {
            return self.regclass_cast_of(operand, schema);
        }
        self.finish_cast_expr(operand, data_type, CastKind::Cast, None, schema)
    }

    /// `arg` cast to `regclass`: a `text` or `character varying` value
    /// names a relation (`regclass(text)`); any other value is read by
    /// `regclassin`.
    fn regclass_cast_of(&self, arg: Expr, schema: &DFSchema) -> Result<Expr> {
        if Self::is_text_typed_value(&arg, schema)? {
            return self.regclass_function_call("__dbl_regclass_from_text", arg);
        }
        self.sql_regclass_cast_from_arg_expr(arg)
    }

    fn sql_regclass_cast_from_arg_expr(&self, arg: Expr) -> Result<Expr> {
        self.regclass_function_call("__dbl_regclass_cast", arg)
    }

    fn regclass_function_call(&self, name: &str, arg: Expr) -> Result<Expr> {
        let fun = self
            .context_provider
            .get_function_meta(name)
            .ok_or_else(|| {
                internal_datafusion_err!("Unable to find expected '{name}' function")
            })?;

        let mut cast = Expr::ScalarFunction(ScalarFunction::new_udf(fun, vec![arg]));
        for planner in self.context_provider.get_expr_planners() {
            cast = planner.mark_planned_cast(cast)?;
        }
        Ok(cast)
    }

    /// Whether `value` is a `text` or `character varying` value, which
    /// PostgreSQL casts to `regclass` through `regclass(text)`: the text is
    /// a relation's name. An untyped literal or parameter, and a value of
    /// any other type, is read by `regclassin` instead, which also takes an
    /// OID's digits.
    fn is_text_typed_value(value: &Expr, schema: &DFSchema) -> Result<bool> {
        let names_text = |pg_type: Option<&String>| {
            pg_type.is_some_and(|pg_type| matches!(pg_type.as_str(), "text" | "varchar"))
        };
        match value {
            Expr::Literal(_, metadata) => Ok(names_text(
                metadata
                    .as_ref()
                    .and_then(|metadata| metadata.inner().get("pg_type")),
            )),
            Expr::Placeholder(placeholder) => Ok(names_text(
                placeholder
                    .field
                    .as_ref()
                    .and_then(|field| field.metadata().get("pg_type")),
            )),
            _ => {
                let (_, field) = value.to_field(schema)?;
                Ok(matches!(
                    field.data_type(),
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                ) && field
                    .metadata()
                    .get("pg_type")
                    .is_none_or(|pg_type| matches!(pg_type.as_str(), "text" | "varchar")))
            }
        }
    }

    fn is_regclass_sql_type(data_type: &SQLDataType) -> bool {
        matches!(data_type, SQLDataType::Regclass)
            || matches!(
                data_type,
                SQLDataType::Custom(name, _)
                    if name
                        .0
                        .last()
                        .and_then(|part| part.as_ident())
                        .is_some_and(|ident| ident.value.eq_ignore_ascii_case("regclass"))
            )
    }

    /// Extracts the root expression and access chain from a compound expression.
    ///
    /// This function attempts to identify if a compound expression (like `a.b.c`) should be treated
    /// as a column reference with a qualifier (like `table.column`) or as a field access expression.
    ///
    /// # Arguments
    ///
    /// * `root` - The root SQL expression (e.g., the first part of `a.b.c`)
    /// * `access_chain` - Vector of access expressions (e.g., `.b` and `.c` parts)
    /// * `schema` - The schema to resolve column references against
    /// * `planner_context` - Context for planning expressions
    ///
    /// # Returns
    ///
    /// A tuple containing:
    /// * The resolved root expression
    /// * The remaining access chain that should be processed as field accesses
    fn extract_root_and_access_chain<'a>(
        &self,
        root: &SQLExpr,
        access_chain: &'a [AccessExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<(Expr, &'a [AccessExpr])> {
        let SQLExpr::Identifier(root_ident) = root else {
            let root = self.sql_expr_to_logical_expr(root, schema, planner_context)?;
            return Ok((root, access_chain));
        };

        let mut compound_idents = vec![root_ident.clone()];
        let first_non_ident = access_chain
            .iter()
            .position(|access| !matches!(access, AccessExpr::Dot(SQLExpr::Identifier(_))))
            .unwrap_or(access_chain.len());
        for access in &access_chain[..first_non_ident] {
            if let AccessExpr::Dot(SQLExpr::Identifier(ident)) = access {
                compound_idents.push(ident.clone());
            } else {
                return internal_err!("Expected identifier in access chain");
            }
        }

        let root = if compound_idents.len() == 1 {
            self.sql_identifier_to_expr(
                &compound_idents.pop().unwrap(),
                schema,
                planner_context,
            )?
        } else {
            self.sql_compound_identifier_to_expr(
                &compound_idents,
                schema,
                planner_context,
            )?
        };
        Ok((root, &access_chain[first_non_ident..]))
    }

    fn sql_compound_field_access_to_expr(
        &self,
        root: &SQLExpr,
        access_chain: &[AccessExpr],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if let Some(index) = access_chain
            .iter()
            .position(|access| matches!(access, AccessExpr::Dot(SQLExpr::Function(_))))
        {
            let receiver = if index == 0 {
                root.clone()
            } else {
                SQLExpr::CompoundFieldAccess {
                    root: SQLBox::new(root.clone()),
                    access_chain: access_chain[..index].to_vec(),
                    suffix_token: AttachedToken::empty(),
                }
            };
            if let AccessExpr::Dot(SQLExpr::Function(function)) = &access_chain[index]
                && let Some(rewritten) = self.context_provider.rewrite_function_call(
                    function,
                    Some(&receiver),
                    schema,
                    &mut |expression| {
                        self.sql_expr_to_logical_expr(expression, schema, planner_context)
                    },
                )?
            {
                return self.sql_compound_field_access_to_expr(
                    &SQLExpr::Function(rewritten),
                    &access_chain[index + 1..],
                    schema,
                    planner_context,
                );
            }
        }
        // Every access in the chain reads a value whose location is the
        // root's, as PostgreSQL locates a field access or subscript at its
        // leftmost operand.
        let span = convert_parser_location(root.location(), root.span());
        let (root, access_chain) = self.extract_root_and_access_chain(
            root,
            access_chain,
            schema,
            planner_context,
        )?;
        // Consecutive subscripts form one run, which PostgreSQL applies to
        // the value at once; a parenthesized `(a[1:2])[1]` is two runs. A
        // subscript in brackets is a subscript whatever is written in it, a
        // quoted literal included: a field is written with a dot.
        let mut accesses = Vec::with_capacity(access_chain.len());
        for access in access_chain {
            let subscript = match access {
                AccessExpr::Subscript(Subscript::Index { index, .. }) => {
                    SubscriptStep::Index(self.sql_expr_to_logical_expr(
                        index,
                        schema,
                        planner_context,
                    )?)
                }
                AccessExpr::Subscript(Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: None,
                }) => SubscriptStep::Slice {
                    lower: lower_bound
                        .as_ref()
                        .map(|bound| {
                            self.sql_expr_to_logical_expr(bound, schema, planner_context)
                        })
                        .transpose()?,
                    upper: upper_bound
                        .as_ref()
                        .map(|bound| {
                            self.sql_expr_to_logical_expr(bound, schema, planner_context)
                        })
                        .transpose()?,
                },
                AccessExpr::Subscript(Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride: Some(stride),
                }) => {
                    let mut bound = |bound: &Option<SQLExpr>, omitted: i64| match bound {
                        Some(bound) => {
                            self.sql_expr_to_logical_expr(bound, schema, planner_context)
                        }
                        None => Ok(lit(omitted)),
                    };
                    let start = bound(lower_bound, i64::MIN)?;
                    let stop = bound(upper_bound, i64::MAX)?;
                    let stride =
                        self.sql_expr_to_logical_expr(stride, schema, planner_context)?;
                    // Validate stride is not zero (would cause infinite loop)
                    if matches!(
                        &stride,
                        Expr::Literal(ScalarValue::Int8(Some(0)), _)
                            | Expr::Literal(ScalarValue::Int16(Some(0)), _)
                            | Expr::Literal(ScalarValue::Int32(Some(0)), _)
                            | Expr::Literal(ScalarValue::Int64(Some(0)), _)
                            | Expr::Literal(ScalarValue::UInt8(Some(0)), _)
                            | Expr::Literal(ScalarValue::UInt16(Some(0)), _)
                            | Expr::Literal(ScalarValue::UInt32(Some(0)), _)
                            | Expr::Literal(ScalarValue::UInt64(Some(0)), _)
                    ) {
                        return refusal_err!("2202E", "Array slice stride cannot be zero");
                    }
                    accesses.push(ChainAccess::Field(GetFieldAccess::ListRange {
                        start: Box::new(start),
                        stop: Box::new(stop),
                        stride: Box::new(stride),
                    }));
                    continue;
                }
                AccessExpr::Subscript(Subscript::Wildcard) => {
                    return not_impl_err!("Wildcard subscript [*] not supported");
                }
                AccessExpr::Subscript(Subscript::IndexList { indexes }) => {
                    return not_impl_err!(
                        "Oracle multi-index subscript not supported: {indexes:?}"
                    );
                }
                AccessExpr::Dot(expr) => {
                    let name = match expr {
                        SQLExpr::Value(ValueWithSpan {
                            value:
                                Value::SingleQuotedString(s) | Value::DoubleQuotedString(s),
                            span: _,
                        }) => s.clone(),
                        // Support unquoted identifiers for struct field access
                        SQLExpr::Identifier(ident) => {
                            self.ident_normalizer.normalize(ident.clone())
                        }
                        _ => {
                            return not_impl_err!(
                                "Dot access not supported for non-string expr: {expr:?}"
                            );
                        }
                    };
                    accesses.push(ChainAccess::Field(GetFieldAccess::NamedStructField {
                        name: ScalarValue::from(name.as_str()),
                    }));
                    continue;
                }
            };
            match accesses.last_mut() {
                Some(ChainAccess::Subscripts(run)) => run.push(subscript),
                _ => accesses.push(ChainAccess::Subscripts(vec![subscript])),
            }
        }

        accesses
            .into_iter()
            .try_fold(root, |expr, access| match access {
                ChainAccess::Field(field_access) => {
                    self.plan_one_field_access(expr, field_access, schema, span)
                }
                ChainAccess::Subscripts(subscripts) => {
                    let mut run = RawSubscriptExpr {
                        expr,
                        subscripts,
                        span,
                    };
                    for planner in self.context_provider.get_expr_planners() {
                        match planner.plan_subscripts(run, schema)? {
                            PlannerResult::Planned(expr) => return Ok(expr),
                            PlannerResult::Original(original) => run = original,
                        }
                    }
                    run.subscripts
                        .into_iter()
                        .try_fold(run.expr, |expr, subscript| {
                            self.plan_one_field_access(
                                expr,
                                subscript_field_access(subscript),
                                schema,
                                span,
                            )
                        })
                }
            })
    }

    /// Plan one field access with the first planner that claims it.
    fn plan_one_field_access(
        &self,
        expr: Expr,
        field_access: GetFieldAccess,
        schema: &DFSchema,
        span: Option<Span>,
    ) -> Result<Expr> {
        let mut field_access_expr = RawFieldAccessExpr {
            expr,
            field_access,
            span,
        };
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_field_access(field_access_expr, schema)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(expr) => {
                    field_access_expr = expr;
                }
            }
        }
        not_impl_err!(
            "GetFieldAccess not supported by ExprPlanner: {field_access_expr:?}"
        )
    }

    /// Convert a `JsonAccess` expression (bracket/dot notation on semi-structured data)
    /// into a chain of `BinaryExpr(Arrow, ...)` expressions.
    ///
    /// For example, `col['key1']['key2']` becomes:
    /// `BinaryExpr(BinaryExpr(col, ->, 'key1'), ->, 'key2')`
    fn plan_json_access(
        &self,
        value: &SQLExpr,
        path: &[JsonPathElem],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let mut expr = self.sql_expr_to_logical_expr(value, schema, planner_context)?;
        for element in path {
            let key = match element {
                JsonPathElem::Dot { key, .. } => {
                    Expr::Literal(ScalarValue::Utf8(Some(key.clone())), None)
                }
                JsonPathElem::Bracket { key } => {
                    self.sql_expr_to_logical_expr(key, schema, planner_context)?
                }
            };
            expr = Expr::BinaryExpr(BinaryExpr::new(
                Box::new(expr),
                Operator::Arrow,
                Box::new(key),
            ));
        }
        Ok(expr)
    }
}

/// One access of a compound access chain as it is planned: a field access,
/// or a run of subscripts written together on one value.
enum ChainAccess {
    Field(GetFieldAccess),
    Subscripts(Vec<SubscriptStep>),
}

/// A subscript no planner claimed as part of its run, as a field access of
/// its own. An omitted lower bound is `i64::MIN`, "from the start", and an
/// omitted upper bound `i64::MAX`, "to the end", which `array_slice` clips to
/// the array's own bounds (an array's lower bound is not always 1:
/// `int2vector` starts at 0).
fn subscript_field_access(subscript: SubscriptStep) -> GetFieldAccess {
    match subscript {
        SubscriptStep::Index(key) => GetFieldAccess::ListIndex { key: Box::new(key) },
        SubscriptStep::Slice { lower, upper } => GetFieldAccess::ListRange {
            start: Box::new(lower.unwrap_or_else(|| lit(i64::MIN))),
            stop: Box::new(upper.unwrap_or_else(|| lit(i64::MAX))),
            stride: Box::new(lit(1i64)),
        },
    }
}

/// Whether `condition`, which follows others of a chain of `op`, is conditions
/// in parentheses that `op` joins too: `b AND c` of `a AND (b AND c)`.
fn is_condition_group(op: &BinaryOperator, condition: &SQLExpr) -> bool {
    let mut written = condition;
    while let SQLExpr::Nested(inner, _) = written {
        written = inner.as_ref();
    }
    matches!(condition, SQLExpr::Nested(..))
        && matches!(written, SQLExpr::BinaryOp { op: inner, .. } if inner == op)
}

/// Whether the planners need no more of an operand of `op` than its type: an
/// operator that computes a value from two others. The operands of a
/// comparison are looked into (a row's fields, a character value's
/// collation), and those of AND and OR lie in shallow trees.
fn is_planned_by_type(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Plus
            | BinaryOperator::Minus
            | BinaryOperator::Multiply
            | BinaryOperator::Divide
            | BinaryOperator::Modulo
            | BinaryOperator::StringConcat
            | BinaryOperator::BitwiseOr
            | BinaryOperator::BitwiseAnd
            | BinaryOperator::BitwiseXor
            | BinaryOperator::PGBitwiseXor
            | BinaryOperator::PGBitwiseShiftLeft
            | BinaryOperator::PGBitwiseShiftRight
            | BinaryOperator::PGExp
    )
}

/// Whether `expr` is an array value in `schema`.
fn is_list_typed(expr: &Expr, schema: &DFSchema) -> Result<bool> {
    Ok(matches!(
        expr.get_type(schema)?,
        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _)
    ))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use arrow::datatypes::{Field, Schema};
    use sqlparser::dialect::PostgreSqlDialect;
    use sqlparser::parser::Parser;

    use datafusion_common::TableReference;
    use datafusion_common::config::ConfigOptions;
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        AggregateUDF, ColumnarValue, ScalarUDF, TableSource, Volatility, WindowUDF, col,
        create_udf,
    };

    use crate::planner::ContextProvider;

    use super::*;

    struct TestContextProvider {
        options: ConfigOptions,
        tables: HashMap<String, Arc<dyn TableSource>>,
        functions: HashMap<String, Arc<ScalarUDF>>,
    }

    impl TestContextProvider {
        pub fn new() -> Self {
            let mut tables = HashMap::new();
            tables.insert(
                "table1".to_string(),
                create_table_source(vec![Field::new(
                    "column1".to_string(),
                    DataType::Utf8,
                    false,
                )]),
            );

            Self {
                options: Default::default(),
                tables,
                functions: HashMap::new(),
            }
        }
    }

    impl ContextProvider for TestContextProvider {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            match self.tables.get(name.table()) {
                Some(table) => Ok(Arc::clone(table)),
                _ => plan_err!("Table not found: {}", name.table()),
            }
        }

        fn get_function_meta(&self, name: &str) -> Option<Arc<ScalarUDF>> {
            self.functions.get(name).cloned()
        }

        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            match name {
                "sum" => Some(datafusion_functions_aggregate::sum::sum_udaf()),
                _ => None,
            }
        }

        fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
            None
        }

        fn options(&self) -> &ConfigOptions {
            &self.options
        }

        fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
            None
        }

        fn udf_names(&self) -> Vec<String> {
            Vec::new()
        }

        fn udaf_names(&self) -> Vec<String> {
            vec!["sum".to_string()]
        }

        fn udwf_names(&self) -> Vec<String> {
            Vec::new()
        }
    }

    fn create_table_source(fields: Vec<Field>) -> Arc<dyn TableSource> {
        Arc::new(LogicalTableSource::new(Arc::new(
            Schema::new_with_metadata(fields, HashMap::new()),
        )))
    }

    macro_rules! test_stack_overflow {
        ($num_expr:expr) => {
            paste::item! {
                #[test]
                fn [<test_stack_overflow_ $num_expr>]() {
                    let schema = DFSchema::empty();
                    let mut planner_context = PlannerContext::default();

                    let expr_str = (0..$num_expr)
                        .map(|i| format!("column1 = 'value{:?}'", i))
                        .collect::<Vec<String>>()
                        .join(" OR ");

                    let dialect = PostgreSqlDialect{};
                    let parser = Parser::new(&dialect)
                        .try_with_sql(expr_str.as_str())
                        .unwrap();
                    let sql_expr = parser.parse_expr().unwrap();

                    let context_provider = TestContextProvider::new();
                    let sql_to_rel = SqlToRel::new(&context_provider);

                    // Should not stack overflow
                    sql_to_rel.sql_expr_to_logical_expr(
                        sql_expr,
                        &schema,
                        &mut planner_context,
                    ).unwrap();
                }
            }
        };
    }

    test_stack_overflow!(64);
    test_stack_overflow!(128);
    test_stack_overflow!(256);
    test_stack_overflow!(512);
    test_stack_overflow!(1024);
    test_stack_overflow!(2048);
    test_stack_overflow!(4096);
    test_stack_overflow!(8192);
    #[test]
    fn test_sql_to_expr_with_alias() {
        let schema = DFSchema::empty();
        let mut planner_context = PlannerContext::default();

        let expr_str = "SUM(int_col) as sum_int_col";

        let dialect = PostgreSqlDialect {};
        let parser = Parser::new(&dialect).try_with_sql(expr_str).unwrap();
        // from sqlparser
        let sql_expr = parser.parse_expr_with_alias().unwrap();

        let context_provider = TestContextProvider::new();
        let sql_to_rel = SqlToRel::new(&context_provider);

        let expr = sql_to_rel
            .sql_expr_to_logical_expr_with_alias(sql_expr, &schema, &mut planner_context)
            .unwrap();

        assert!(matches!(expr, Expr::Alias(_)));
    }

    #[test]
    fn test_overlaps_keyword_routes_to_pg_overlaps_planner() {
        let schema = DFSchema::empty();
        let mut planner_context = PlannerContext::default();

        let expr_str = "(DATE '2024-01-01', DATE '2024-06-30') OVERLAPS (DATE '2024-04-01', DATE '2024-12-31')";

        let dialect = PostgreSqlDialect {};
        let parser = Parser::new(&dialect).try_with_sql(expr_str).unwrap();
        let sql_expr = parser.parse_expr().unwrap();

        let context_provider = TestContextProvider::new();
        let sql_to_rel = SqlToRel::new(&context_provider);

        let err = sql_to_rel
            .sql_expr_to_logical_expr(sql_expr, &schema, &mut planner_context)
            .unwrap_err();
        let err_text = err.to_string();

        assert!(
            err_text.contains("Function least is required to plan OVERLAPS"),
            "unexpected planner error: {err_text}"
        );
        assert!(
            !err_text.contains("Only identifiers and literals are supported in tuples"),
            "keyword OVERLAPS fell back to tuple parser: {err_text}"
        );
    }

    #[test]
    fn xmlserialize_passes_document_and_indent() {
        let mut context_provider = TestContextProvider::new();
        context_provider.functions.insert(
            "xmlserialize".to_string(),
            Arc::new(create_udf(
                "xmlserialize",
                vec![DataType::Utf8, DataType::Boolean, DataType::Boolean],
                DataType::Utf8,
                Volatility::Immutable,
                Arc::new(|args: &[ColumnarValue]| -> Result<ColumnarValue> {
                    Ok(args[0].clone())
                }),
            )),
        );
        let schema =
            DFSchema::try_from(Schema::new(vec![Field::new("x", DataType::Utf8, true)]))
                .unwrap();
        let sql_to_rel = SqlToRel::new(&context_provider);
        let serialize_args = |sql: &str| {
            let dialect = PostgreSqlDialect {};
            let sql_expr = Parser::new(&dialect)
                .try_with_sql(sql)
                .unwrap()
                .parse_expr()
                .unwrap();
            let expr = sql_to_rel
                .sql_expr_to_logical_expr(
                    sql_expr,
                    &schema,
                    &mut PlannerContext::default(),
                )
                .unwrap();
            let Expr::Cast(Cast { expr, .. }) = expr else {
                panic!("expected a cast of xmlserialize, got {expr}");
            };
            let Expr::ScalarFunction(call) = *expr else {
                panic!("expected the xmlserialize call, got {expr}");
            };
            assert_eq!(call.name(), "xmlserialize");
            call.args
        };

        assert_eq!(
            serialize_args("XMLSERIALIZE(DOCUMENT '<a/>' AS text INDENT)"),
            vec![lit("<a/>"), lit(true), lit(true)]
        );
        assert_eq!(
            serialize_args("XMLSERIALIZE(CONTENT x AS varchar NO INDENT)"),
            vec![col("x"), lit(false), lit(false)]
        );
        assert_eq!(
            serialize_args("XMLSERIALIZE(CONTENT x AS text)"),
            vec![col("x"), lit(false), lit(false)]
        );
    }
}
