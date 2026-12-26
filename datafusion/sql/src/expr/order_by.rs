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

use std::fmt;
use std::sync::Arc;

use super::value::{folded_number_constant, sql_number_literal};
use crate::planner::{PlannerContext, SqlToRel};
use crate::utils::convert_parser_location;
use datafusion_common::error::{sqlstate_datafusion_err, sqlstate_datafusion_err_with_hint};
use datafusion_common::refusal_err;
use datafusion_common::{
    Column, DFSchema, DataFusionError, Diagnostic, Result, ScalarValue, not_impl_err,
};
use datafusion_expr::expr::{Sort, SortOperator};
use datafusion_expr::{Expr, SortExpr};
use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, OrderByExpr, OrderByOptions, Spanned, UnaryOperator,
    Value,
};

/// The clause a select-list position is written in. PostgreSQL words its
/// refusals of a position after the clause; Oracle reads none in GROUP BY.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PositionClause {
    OrderBy,
    DistinctOn,
    GroupBy,
}

impl fmt::Display for PositionClause {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OrderBy => "ORDER BY",
            Self::DistinctOn => "DISTINCT ON",
            Self::GroupBy => "GROUP BY",
        })
    }
}

/// A constant as PostgreSQL's grammar hands it to `findTargetlistEntrySQL92`:
/// parentheses leave no node, and a minus sign over a numeric constant is
/// folded into the constant (`doNegate`).
enum PostgresConstant {
    /// An integer constant: an integer token whose magnitude fits `int4`,
    /// with any folded signs applied.
    Integer(i64),
    /// Any other numeric constant: a wider integer, a decimal or exponent
    /// number.
    Numeric,
    /// A string, bit string, boolean or NULL constant.
    Other,
}

/// `item` as a PostgreSQL constant, or `None` when the grammar makes it an
/// expression: an operator other than a folded minus (`+2`, `1 + 1`), a
/// minus over a constant that is not a number (`-'2'`), a cast or typed
/// literal (`2::int`, `INTEGER '2'`, `N'2'`), a parameter.
fn postgres_constant(item: &SQLExpr) -> Option<PostgresConstant> {
    if let Some((number, negative)) = folded_number_constant(item) {
        // The scanner makes an integer token that fits int4 an integer
        // constant, which a folded sign negates; a wider one, a decimal and
        // an exponent are numeric constants, whatever their folded sign
        // (`-2147483648` is no position: astrm LANE_B/18 N3).
        return Some(match sql_number_literal(number, false, false) {
            Ok(ScalarValue::Int32(Some(value))) if negative => {
                PostgresConstant::Integer(-i64::from(value))
            }
            Ok(ScalarValue::Int32(Some(value))) => PostgresConstant::Integer(i64::from(value)),
            _ => PostgresConstant::Numeric,
        });
    }
    match strip_parentheses(item) {
        SQLExpr::Value(value) => match &value.value {
            Value::SingleQuotedString(_)
            | Value::EscapedStringLiteral(_)
            | Value::UnicodeStringLiteral(_)
            | Value::DollarQuotedString(_)
            | Value::SingleQuotedByteStringLiteral(_)
            | Value::HexStringLiteral(_)
            | Value::Boolean(_)
            | Value::Null => Some(PostgresConstant::Other),
            _ => None,
        },
        _ => None,
    }
}

fn strip_parentheses(mut item: &SQLExpr) -> &SQLExpr {
    while let SQLExpr::Nested(inner, _) = item {
        item = inner;
    }
    item
}

/// The unsigned numeric literal an Oracle ORDER BY item writes as a position:
/// the literal, also in parentheses or under unary plus. A minus sign makes
/// the item an expression, and so does a BINARY_FLOAT or BINARY_DOUBLE
/// literal (`2f`, `2d`).
fn oracle_position_numeral(item: &SQLExpr) -> Option<&str> {
    match item {
        SQLExpr::Nested(inner, _)
        | SQLExpr::UnaryOp {
            op: UnaryOperator::Plus,
            expr: inner,
            ..
        } => oracle_position_numeral(inner),
        SQLExpr::Value(value) => match &value.value {
            Value::Number(text, _) => Some(text.as_str()),
            _ => None,
        },
        _ => None,
    }
}

/// The integer part of an unsigned decimal numeral (`2`, `2.5`, `.5e1`,
/// `20e-1`), or `None` when it has more digits than any select list has
/// columns.
fn truncated_numeral(text: &str) -> Option<u64> {
    let (mantissa, exponent) = match text.find(['e', 'E']) {
        Some(at) => (&text[..at], text[at + 1..].parse::<i64>().ok()?),
        None => (text, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits = whole.chars().chain(fraction.chars()).collect::<String>();
    // The digits before the point once the exponent has moved it.
    let point = i64::try_from(whole.len()).ok()?.checked_add(exponent)?;
    let integer = if point <= 0 {
        String::new()
    } else {
        let point = usize::try_from(point).ok()?;
        if point <= digits.len() {
            digits[..point].to_string()
        } else {
            let zeros = point - digits.len();
            if zeros > 20 {
                return None;
            }
            format!("{digits}{}", "0".repeat(zeros))
        }
    };
    let integer = integer.trim_start_matches('0');
    if integer.is_empty() {
        return Some(0);
    }
    integer.parse::<u64>().ok()
}

/// The refusal of an item that cannot name the position it writes, located
/// where PostgreSQL locates the item: inside any parentheses, at its
/// outermost sign, or at the constant when it is unsigned.
fn position_refusal(item: &SQLExpr, sqlstate: &str, message: String) -> DataFusionError {
    let span = convert_parser_location(item.location(), item.span());
    sqlstate_datafusion_err(sqlstate, message.clone())
        .with_diagnostic(Diagnostic::new_error(message, span))
}

impl SqlToRel<'_> {
    /// The 0-based select-list position an ORDER BY, DISTINCT ON or GROUP BY
    /// item names among `width` output columns, decided on the item as it
    /// was written, before any of its constants is typed. `None` is an item
    /// that is an expression.
    ///
    /// PostgreSQL (`findTargetlistEntrySQL92`): an integer constant names a
    /// position in every clause, `-1` and `0` included and refused as not in
    /// the select list (42P10); any other constant is refused (42601); `+2`,
    /// `2::int` and a parameter are expressions.
    ///
    /// Oracle: an ORDER BY numeric literal, also in parentheses or under
    /// unary plus, names the position its value truncates to (`2.5` is 2);
    /// a value naming no position is ORA-01785. A GROUP BY item is never a
    /// position (`group_by_position_enabled` is FALSE by default).
    pub(crate) fn select_list_position(
        &self,
        item: &SQLExpr,
        clause: PositionClause,
        width: usize,
    ) -> Result<Option<usize>> {
        let in_list = |position: usize| (1..=width).contains(&position);
        if self.context_provider.oracle_select_list_positions() {
            if clause == PositionClause::GroupBy {
                return Ok(None);
            }
            let Some(numeral) = oracle_position_numeral(item) else {
                return Ok(None);
            };
            return match truncated_numeral(numeral)
                .and_then(|position| usize::try_from(position).ok())
                .filter(|position| in_list(*position))
            {
                Some(position) => Ok(Some(position - 1)),
                None => Err(position_refusal(
                    item,
                    "42P10",
                    "ORA-01785: ORDER BY item must be the number of a SELECT-list expression"
                        .to_string(),
                )),
            };
        }
        match postgres_constant(item) {
            None => Ok(None),
            Some(PostgresConstant::Integer(position)) => {
                match usize::try_from(position).ok().filter(|position| in_list(*position)) {
                    Some(position) => Ok(Some(position - 1)),
                    None => Err(position_refusal(
                        item,
                        "42P10",
                        format!("{clause} position {position} is not in select list"),
                    )),
                }
            }
            Some(PostgresConstant::Numeric | PostgresConstant::Other) => {
                Err(position_refusal(
                    item,
                    "42601",
                    format!("non-integer constant in {clause}"),
                ))
            }
        }
    }

    /// [`Self::select_list_position`] of each item, in order.
    pub(crate) fn select_list_positions(
        &self,
        items: &[OrderByExpr],
        clause: PositionClause,
        width: usize,
    ) -> Result<Vec<Option<usize>>> {
        items
            .iter()
            .map(|item| self.select_list_position(&item.expr, clause, width))
            .collect()
    }

    /// One GROUP BY item, whose elements that name a select-list position
    /// stand for the output columns `outputs` gives, each standing for its
    /// own position. The positions are read from the elements as written, the
    /// item itself and every element of a grouping set alike: a constant the
    /// item computes (`+2`, `1 + 1`) is a value whatever its type.
    pub(crate) fn plan_group_by_item(
        &self,
        item: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
        outputs: &Arc<[Expr]>,
    ) -> Result<Expr> {
        let enclosing = planner_context.set_grouping_outputs(Arc::clone(outputs));
        let planned = self.plan_grouping_element(item, schema, planner_context);
        planner_context.set_grouping_outputs(enclosing);
        planned
    }

    /// One element of the GROUP BY being planned: the output column it names
    /// by position, or the expression it is.
    pub(crate) fn plan_grouping_element(
        &self,
        element: &SQLExpr,
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let outputs = planner_context.grouping_outputs();
        if let Some(position) =
            self.select_list_position(element, PositionClause::GroupBy, outputs.len())?
        {
            return Ok(outputs[position].clone());
        }
        self.sql_expr_to_logical_expr(element, schema, planner_context)
    }

    /// Convert sql [OrderByExpr] to `Vec<Expr>`.
    ///
    /// `input_schema` is the schema of the input logical plan, typically derived from the SELECT list.
    /// With `literal_to_column` set, an item that names a select-list position by
    /// [`Self::select_list_position`] is that column of it.
    ///
    /// `from_schema` is the schema of a SELECT's `FROM` clause. When it is given, an item that is
    /// not a position is an expression over the `FROM` clause's columns, as PostgreSQL reads it:
    /// an output column is reached only by its position or by a bare output name, which the caller
    /// rewrites to that position. `x + 0` over `SELECT x::text AS x` orders by the input `x`.
    ///
    /// Without `literal_to_column` (a window's or an aggregate's ORDER BY) every item is an
    /// expression and a constant is a constant sort key.
    pub(crate) fn order_by_to_sort_expr(
        &self,
        order_by_exprs: impl AsRef<[OrderByExpr]>,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
        literal_to_column: bool,
        from_schema: Option<&DFSchema>,
    ) -> Result<Vec<SortExpr>> {
        let order_by_exprs = order_by_exprs.as_ref();
        if order_by_exprs.is_empty() {
            return Ok(vec![]);
        }

        let order_by_schema = from_schema.unwrap_or(input_schema);

        let mut sort_expr_vec = Vec::with_capacity(order_by_exprs.len());

        for order_by_expr in order_by_exprs {
            let OrderByExpr {
                expr,
                options: OrderByOptions { asc, nulls_first },
                with_fill,
                using,
            } = order_by_expr;

            if let Some(with_fill) = with_fill {
                return not_impl_err!("ORDER BY WITH FILL is not supported: {with_fill}");
            }
            if using.is_some() && asc.is_some() {
                return refusal_err!("42601",
                    "ORDER BY ... USING may not be combined with ASC or DESC"
                );
            }

            let position = if literal_to_column {
                self.select_list_position(
                    expr,
                    PositionClause::OrderBy,
                    input_schema.fields().len(),
                )?
            } else {
                None
            };
            let (expr, key_schema) = match position {
                Some(position) => (
                    Expr::Column(Column::from(input_schema.qualified_field(position))),
                    input_schema,
                ),
                None => (
                    self.sql_expr_to_logical_expr(expr, order_by_schema, planner_context)?,
                    order_by_schema,
                ),
            };
            // `USING <operator>` names the ordering operator instead of
            // spelling ASC/DESC: its btree strategy in a family over the
            // key's type gives the direction, and with it the NULLS default.
            let (asc, using) = match using {
                None => (asc.unwrap_or(true), None),
                Some(operator) => {
                    let name = ordering_operator_name(operator);
                    let Some(ordering) = self
                        .context_provider
                        .ordering_operator(&name, &expr, key_schema)?
                    else {
                        return Err(sqlstate_datafusion_err_with_hint(
                            "42809",
                            format!("operator {name} is not a valid ordering operator"),
                            "Ordering operators must be \"<\" or \">\" members of btree operator families.",
                        ));
                    };
                    (
                        ordering.ascending,
                        (!ordering.default_for_type).then_some(SortOperator {
                            name,
                            oid: ordering.operator_oid,
                            comparison: ordering.comparison,
                        }),
                    )
                }
            };
            let nulls_first = nulls_first
                .unwrap_or_else(|| self.options.default_null_ordering.nulls_first(asc));
            sort_expr_vec.push(Sort {
                expr,
                asc,
                nulls_first,
                using,
            });
        }

        Ok(sort_expr_vec)
    }
}

/// The name of the operator a `USING` clause wrote: `OPERATOR(schema.op)`
/// names it qualified, every other spelling is the operator itself.
fn ordering_operator_name(operator: &BinaryOperator) -> String {
    match operator {
        BinaryOperator::PGCustomBinaryOperator(parts) => parts.join("."),
        BinaryOperator::Custom(name) => name.clone(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::config::ConfigOptions;
    use datafusion_common::{DataFusionSqlStateError, Location, TableReference, plan_err};
    use datafusion_expr::logical_plan::builder::LogicalTableSource;
    use datafusion_expr::{
        AggregateUDF, GroupingSet, LogicalPlan, ScalarUDF, TableSource, WindowUDF,
    };
    use sqlparser::ast::Statement;
    use sqlparser::dialect::{Dialect, OracleDialect, PostgreSqlDialect};
    use sqlparser::parser::Parser;

    use super::*;
    use crate::planner::ContextProvider;

    /// One table `t(a int, b int)`, read under PostgreSQL's or Oracle's
    /// positional rules.
    struct Positions {
        oracle: bool,
        options: ConfigOptions,
        table: Arc<dyn TableSource>,
    }

    impl Positions {
        fn new(oracle: bool) -> Self {
            let schema = Schema::new_with_metadata(
                vec![
                    Field::new("a", DataType::Int32, true),
                    Field::new("b", DataType::Int32, true),
                ],
                HashMap::new(),
            );
            Self {
                oracle,
                options: ConfigOptions::default(),
                table: Arc::new(LogicalTableSource::new(Arc::new(schema))),
            }
        }

        fn dialect(&self) -> Box<dyn Dialect> {
            if self.oracle {
                Box::new(OracleDialect {})
            } else {
                Box::new(PostgreSqlDialect {})
            }
        }

        fn item(&self, text: &str) -> SQLExpr {
            Parser::new(self.dialect().as_ref())
                .try_with_sql(text)
                .and_then(|parser| parser.parse_expr())
                .unwrap_or_else(|error| panic!("{text}: {error}"))
        }

        fn plan(&self, sql: &str) -> Result<LogicalPlan> {
            let statement: Statement = Parser::new(self.dialect().as_ref())
                .try_with_sql(sql)
                .and_then(|parser| parser.parse_statement())
                .unwrap_or_else(|error| panic!("{sql}: {error}"));
            SqlToRel::new(self).sql_statement_to_plan(statement)
        }
    }

    impl ContextProvider for Positions {
        fn get_table_source(&self, name: TableReference) -> Result<Arc<dyn TableSource>> {
            match name.table() {
                "t" => Ok(Arc::clone(&self.table)),
                other => plan_err!("no table {other}"),
            }
        }

        fn get_function_meta(&self, _name: &str) -> Option<Arc<ScalarUDF>> {
            None
        }

        fn get_aggregate_meta(&self, name: &str) -> Option<Arc<AggregateUDF>> {
            (name == "sum").then(datafusion_functions_aggregate::sum::sum_udaf)
        }

        fn get_window_meta(&self, _name: &str) -> Option<Arc<WindowUDF>> {
            None
        }

        fn get_variable_type(&self, _variable_names: &[String]) -> Option<DataType> {
            None
        }

        fn options(&self) -> &ConfigOptions {
            &self.options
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

        fn oracle_select_list_positions(&self) -> bool {
            self.oracle
        }
    }

    fn sqlstate(error: &DataFusionError) -> String {
        let DataFusionError::External(external) = error.find_root() else {
            panic!("not a SQLSTATE refusal: {error}");
        };
        external
            .downcast_ref::<DataFusionSqlStateError>()
            .unwrap_or_else(|| panic!("not a SQLSTATE refusal: {error}"))
            .sqlstate
            .clone()
    }

    fn message(error: &DataFusionError) -> String {
        let DataFusionError::External(external) = error.find_root() else {
            panic!("not a SQLSTATE refusal: {error}");
        };
        external
            .downcast_ref::<DataFusionSqlStateError>()
            .unwrap_or_else(|| panic!("not a SQLSTATE refusal: {error}"))
            .message
            .clone()
    }

    /// What one item reads as among two output columns.
    #[derive(Debug, PartialEq)]
    enum Reading {
        Position(usize),
        Expression,
        Refused(&'static str),
    }

    fn reading(provider: &Positions, text: &str, clause: PositionClause) -> Reading {
        let planner = SqlToRel::new(provider);
        match planner.select_list_position(&provider.item(text), clause, 2) {
            Ok(Some(position)) => Reading::Position(position + 1),
            Ok(None) => Reading::Expression,
            Err(error) => match sqlstate(&error).as_str() {
                "42P10" => Reading::Refused("42P10"),
                "42601" => Reading::Refused("42601"),
                other => panic!("{text}: unexpected SQLSTATE {other}"),
            },
        }
    }

    #[test]
    fn postgres_positions_are_integer_constants_as_the_grammar_leaves_them() {
        let provider = Positions::new(false);
        let cases = [
            ("1", Reading::Position(1)),
            ("2", Reading::Position(2)),
            ("(2)", Reading::Position(2)),
            ("((2))", Reading::Position(2)),
            ("-(-2)", Reading::Position(2)),
            ("- -2", Reading::Position(2)),
            ("-(-(2))", Reading::Position(2)),
            ("0x2", Reading::Position(2)),
            ("0b10", Reading::Position(2)),
            ("0o2", Reading::Position(2)),
            ("0_2", Reading::Position(2)),
            ("3", Reading::Refused("42P10")),
            ("0", Reading::Refused("42P10")),
            ("-0", Reading::Refused("42P10")),
            ("-1", Reading::Refused("42P10")),
            ("- 2", Reading::Refused("42P10")),
            ("-(2)", Reading::Refused("42P10")),
            ("(-2)", Reading::Refused("42P10")),
            ("1_0", Reading::Refused("42P10")),
            ("0x1e", Reading::Refused("42P10")),
            ("2147483647", Reading::Refused("42P10")),
            ("2147483648", Reading::Refused("42601")),
            ("-2147483648", Reading::Refused("42601")),
            ("-(-2147483648)", Reading::Refused("42601")),
            ("0x80000000", Reading::Refused("42601")),
            ("9223372036854775808", Reading::Refused("42601")),
            ("1.0", Reading::Refused("42601")),
            ("-1.0", Reading::Refused("42601")),
            ("2.5", Reading::Refused("42601")),
            (".5", Reading::Refused("42601")),
            ("1e0", Reading::Refused("42601")),
            ("'2'", Reading::Refused("42601")),
            ("E'2'", Reading::Refused("42601")),
            ("U&'2'", Reading::Refused("42601")),
            ("$$2$$", Reading::Refused("42601")),
            ("B'10'", Reading::Refused("42601")),
            ("X'1'", Reading::Refused("42601")),
            ("TRUE", Reading::Refused("42601")),
            ("NULL", Reading::Refused("42601")),
            ("+2", Reading::Expression),
            ("+(2)", Reading::Expression),
            ("(+2)", Reading::Expression),
            ("-(+2)", Reading::Expression),
            ("+(-2)", Reading::Expression),
            ("+1.0", Reading::Expression),
            ("-'2'", Reading::Expression),
            ("-NULL", Reading::Expression),
            ("1 + 1", Reading::Expression),
            ("2::int", Reading::Expression),
            ("CAST(2 AS int)", Reading::Expression),
            ("INTEGER '2'", Reading::Expression),
            ("CAST(1e0 AS numeric)", Reading::Expression),
            ("$1", Reading::Expression),
            ("a", Reading::Expression),
        ];
        for clause in [
            PositionClause::OrderBy,
            PositionClause::DistinctOn,
            PositionClause::GroupBy,
        ] {
            for (text, expected) in &cases {
                assert_eq!(&reading(&provider, text, clause), expected, "{clause} {text}");
            }
        }
    }

    /// PostgreSQL 18 (astrm LANE_B/18 N1): every minus written over a numeric
    /// constant, also through parentheses, folds into the constant, which is
    /// typed as the folded text; any other operand stays an expression.
    #[test]
    fn minus_signs_fold_into_the_constant_they_negate() {
        let provider = Positions::new(false);
        let planner = SqlToRel::new(&provider);
        for (text, expected) in [
            ("-2147483648", ScalarValue::Int32(Some(i32::MIN))),
            ("- 2147483648", ScalarValue::Int32(Some(i32::MIN))),
            ("-(2147483648)", ScalarValue::Int32(Some(i32::MIN))),
            ("(-2)", ScalarValue::Int32(Some(-2))),
            ("- -2", ScalarValue::Int32(Some(2))),
            ("-(-2)", ScalarValue::Int32(Some(2))),
            ("-(-2147483648)", ScalarValue::Int64(Some(2_147_483_648))),
            ("-(-(2147483648))", ScalarValue::Int64(Some(2_147_483_648))),
            ("-2147483649", ScalarValue::Int64(Some(-2_147_483_649))),
            ("2147483648", ScalarValue::Int64(Some(2_147_483_648))),
            ("-0x80000000", ScalarValue::Int32(Some(i32::MIN))),
        ] {
            let planned = planner
                .sql_to_expr(provider.item(text), &DFSchema::empty(), &mut PlannerContext::new())
                .unwrap_or_else(|error| panic!("{text}: {error}"));
            assert_eq!(planned, Expr::Literal(expected, None), "{text}");
        }
        for text in ["-(+2)", "-2::int4", "-'2'"] {
            let planned = planner
                .sql_to_expr(provider.item(text), &DFSchema::empty(), &mut PlannerContext::new())
                .unwrap_or_else(|error| panic!("{text}: {error}"));
            assert!(!matches!(planned, Expr::Literal(..)), "{text}: {planned:?}");
        }
    }

    #[test]
    fn postgres_refusals_name_their_clause_and_value() {
        let provider = Positions::new(false);
        let planner = SqlToRel::new(&provider);
        for (text, clause, wanted) in [
            ("3", PositionClause::OrderBy, "ORDER BY position 3 is not in select list"),
            ("-(1)", PositionClause::GroupBy, "GROUP BY position -1 is not in select list"),
            ("0", PositionClause::DistinctOn, "DISTINCT ON position 0 is not in select list"),
            ("1.0", PositionClause::GroupBy, "non-integer constant in GROUP BY"),
            ("NULL", PositionClause::OrderBy, "non-integer constant in ORDER BY"),
        ] {
            let error = planner
                .select_list_position(&provider.item(text), clause, 2)
                .expect_err(text);
            assert_eq!(message(&error), wanted, "{text}");
        }
    }

    #[test]
    fn oracle_order_by_positions_truncate_and_group_by_has_none() {
        let provider = Positions::new(true);
        let cases = [
            ("2", Reading::Position(2)),
            ("(2)", Reading::Position(2)),
            ("((2))", Reading::Position(2)),
            ("+2", Reading::Position(2)),
            ("+(2)", Reading::Position(2)),
            ("(+2)", Reading::Position(2)),
            ("2.0", Reading::Position(2)),
            ("2.5", Reading::Position(2)),
            ("2.9", Reading::Position(2)),
            ("2e0", Reading::Position(2)),
            ("20e-1", Reading::Position(2)),
            ("2.0000000000000000000000000000000000001", Reading::Position(2)),
            ("1.5", Reading::Position(1)),
            ("1.99999999999", Reading::Position(1)),
            ("0", Reading::Refused("42P10")),
            ("0.5", Reading::Refused("42P10")),
            ("3", Reading::Refused("42P10")),
            ("3.5", Reading::Refused("42P10")),
            (".5e1", Reading::Refused("42P10")),
            ("99999999999999999999", Reading::Refused("42P10")),
            ("1e40", Reading::Refused("42P10")),
            ("-1", Reading::Expression),
            ("-(1)", Reading::Expression),
            ("-0", Reading::Expression),
            ("-0.5", Reading::Expression),
            ("+(-2)", Reading::Expression),
            ("2f", Reading::Expression),
            ("2d", Reading::Expression),
            ("'2'", Reading::Expression),
            ("NULL", Reading::Expression),
            (":b", Reading::Expression),
            ("1+1", Reading::Expression),
            ("2 + 0", Reading::Expression),
            ("(2) + 0", Reading::Expression),
            ("CAST(2 AS NUMBER)", Reading::Expression),
            ("TO_NUMBER('2')", Reading::Expression),
        ];
        for clause in [PositionClause::OrderBy, PositionClause::DistinctOn] {
            for (text, expected) in &cases {
                assert_eq!(&reading(&provider, text, clause), expected, "{clause} {text}");
            }
        }
        for (text, _) in &cases {
            assert_eq!(
                reading(&provider, text, PositionClause::GroupBy),
                Reading::Expression,
                "GROUP BY {text}"
            );
        }
        let error = SqlToRel::new(&provider)
            .select_list_position(&provider.item("3"), PositionClause::OrderBy, 2)
            .expect_err("3");
        assert_eq!(
            message(&error),
            "ORA-01785: ORDER BY item must be the number of a SELECT-list expression"
        );
    }

    #[test]
    fn a_refused_item_is_located_inside_its_parentheses_at_its_sign() {
        let provider = Positions::new(false);
        for (sql, column) in [
            ("SELECT a, b FROM t ORDER BY (-5)", 30),
            ("SELECT a, b FROM t ORDER BY -(5)", 29),
            ("SELECT a, b FROM t ORDER BY b, 3", 32),
            ("SELECT a, b FROM t ORDER BY ((1.5))", 31),
        ] {
            let error = provider.plan(sql).expect_err(sql);
            assert_eq!(
                error.diagnostic().and_then(|diagnostic| diagnostic.span).map(|span| span.start),
                Some(Location::new(1, column)),
                "{sql}"
            );
        }
    }

    /// The sort keys of the plan's topmost sort.
    fn sort_keys(plan: &LogicalPlan) -> Vec<Expr> {
        match plan {
            LogicalPlan::Sort(sort) => sort.expr.iter().map(|sort| sort.expr.clone()).collect(),
            other => {
                let inputs = other.inputs();
                let [input] = inputs.as_slice() else {
                    panic!("no sort in {other}");
                };
                sort_keys(input)
            }
        }
    }

    fn reads_only(expr: &Expr, column: &str) -> bool {
        let columns = expr.column_refs();
        columns.len() == 1 && columns.iter().all(|read| read.name == column)
    }

    #[test]
    fn order_by_positions_sort_by_the_output_column_and_expressions_by_their_value() {
        for (oracle, positional, constant) in [
            (
                false,
                &["2", "(2)", "-(-2)", "0x2", "2 DESC", "b"][..],
                &["+2", "1 + 1", "2::int"][..],
            ),
            (
                true,
                &["2", "(2)", "+2", "2.5", "2e0", "2 DESC", "b"][..],
                &["-1", "1+1", "'2'", "2f"][..],
            ),
        ] {
            let provider = Positions::new(oracle);
            for item in positional {
                for sql in [
                    format!("SELECT a, b FROM t ORDER BY {item}"),
                    format!("SELECT * FROM t ORDER BY {item}"),
                    format!("SELECT * FROM (SELECT a, b FROM t ORDER BY {item}) s"),
                    format!("WITH c AS (SELECT a, b FROM t) SELECT a, b FROM c ORDER BY {item}"),
                ] {
                    let plan = provider.plan(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                    let keys = sort_keys(&plan);
                    assert!(reads_only(&keys[0], "b"), "{sql}: {keys:?}");
                }
            }
            for item in constant {
                let sql = format!("SELECT a, b FROM t ORDER BY {item}");
                let plan = provider.plan(&sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
                let keys = sort_keys(&plan);
                assert!(keys[0].column_refs().is_empty(), "{sql}: {keys:?}");
            }
        }
    }

    /// Output columns of one name are told apart by their positions, over
    /// grouped rows too, where a grouping column can have the name.
    #[test]
    fn a_position_is_its_own_column_among_others_of_the_name() {
        let provider = Positions::new(false);
        for (sql, keys) in [
            ("SELECT a AS x, b AS x FROM t ORDER BY 1, 2", ["x", "x:1"]),
            ("SELECT a AS x, b AS x FROM t ORDER BY 2, 1", ["x:1", "x"]),
            ("SELECT a AS x, b AS x FROM t GROUP BY 1, 2 ORDER BY 1, 2", ["x", "x:1"]),
            ("SELECT a AS x, b AS x FROM t GROUP BY 1, 2 ORDER BY 2, 1", ["x:1", "x"]),
            ("SELECT a AS x, b AS x FROM t GROUP BY a, b ORDER BY 2, 1", ["x:1", "x"]),
            ("SELECT DISTINCT a AS x, b AS x FROM t GROUP BY 1, 2 ORDER BY 2, 1", ["x:1", "x"]),
            ("SELECT a + 1 AS x, b + 1 AS x FROM t GROUP BY 1, 2 ORDER BY 1, 2", ["x", "x:1"]),
            ("SELECT a + 1 AS x, b + 1 AS x FROM t GROUP BY 1, 2 ORDER BY 2, 1", ["x:1", "x"]),
        ] {
            let plan = provider.plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            let sorted = sort_keys(&plan);
            assert_eq!(sorted.len(), 2, "{sql}: {sorted:?}");
            for (key, column) in sorted.iter().zip(keys) {
                assert!(reads_only(key, column), "{sql}: {sorted:?}");
            }
        }
    }

    #[test]
    fn set_operation_and_wildcard_positions_are_checked_against_the_output_width() {
        let provider = Positions::new(false);
        for sql in [
            "SELECT * FROM t ORDER BY 99",
            "SELECT a, b FROM t UNION SELECT b, a FROM t ORDER BY 3",
            "SELECT a FROM t UNION SELECT a FROM t ORDER BY 2",
            "SELECT * FROM t UNION SELECT 9, 9 ORDER BY 3",
            "VALUES (1, 2), (2, 1) ORDER BY 3",
        ] {
            let error = provider.plan(sql).expect_err(sql);
            assert_eq!(sqlstate(&error), "42P10", "{sql}");
        }
        let provider = Positions::new(true);
        for sql in [
            "SELECT * FROM t ORDER BY 3",
            "SELECT a, b FROM t UNION ALL SELECT 9, 0 FROM t ORDER BY 3",
        ] {
            let error = provider.plan(sql).expect_err(sql);
            assert!(message(&error).starts_with("ORA-01785"), "{sql}: {error}");
        }
        let plan = provider
            .plan("SELECT a, b FROM t UNION ALL SELECT 9, 0 FROM t ORDER BY (2)")
            .unwrap();
        assert!(reads_only(&sort_keys(&plan)[0], "b"));
    }

    /// The grouping expressions of the plan's aggregate.
    fn grouping(plan: &LogicalPlan) -> Vec<Expr> {
        match plan {
            LogicalPlan::Aggregate(aggregate) => aggregate.group_expr.clone(),
            other => {
                let inputs = other.inputs();
                let [input] = inputs.as_slice() else {
                    panic!("no aggregate in {other}");
                };
                grouping(input)
            }
        }
    }

    #[test]
    fn group_by_positions_are_read_from_the_written_elements() {
        let provider = Positions::new(false);
        for sql in [
            "SELECT b, sum(a) FROM t GROUP BY 1",
            "SELECT b, sum(a) FROM t GROUP BY (1)",
            "SELECT b, sum(a) FROM t GROUP BY -(-1)",
            "SELECT b, sum(a) FROM t GROUP BY ROLLUP(1)",
            "SELECT b, sum(a) FROM t GROUP BY CUBE(1)",
            "SELECT b, sum(a) FROM t GROUP BY GROUPING SETS ((1), ())",
            "SELECT b, sum(a) FROM t GROUP BY GROUPING SETS (1, ())",
        ] {
            let plan = provider.plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            let groups = grouping(&plan);
            let reads = groups
                .iter()
                .flat_map(|group| match group {
                    Expr::GroupingSet(GroupingSet::Rollup(exprs) | GroupingSet::Cube(exprs)) => {
                        exprs.iter().collect::<Vec<_>>()
                    }
                    Expr::GroupingSet(GroupingSet::GroupingSets(sets)) => {
                        sets.iter().flatten().collect()
                    }
                    other => vec![other],
                })
                .collect::<Vec<_>>();
            assert!(!reads.is_empty(), "{sql}");
            assert!(reads.iter().all(|read| reads_only(read, "b")), "{sql}: {groups:?}");
        }
        // A constant the item computes groups by the constant: one group.
        for sql in [
            "SELECT sum(a) FROM t GROUP BY +1",
            "SELECT sum(a) FROM t GROUP BY +2",
            "SELECT sum(a) FROM t GROUP BY 1 + 0",
            "SELECT sum(a) FROM t GROUP BY ROLLUP(+1)",
        ] {
            let plan = provider.plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            let groups = grouping(&plan);
            assert!(groups.iter().all(|group| group.column_refs().is_empty()), "{sql}: {groups:?}");
        }
        for (sql, wanted) in [
            ("SELECT b, sum(a) FROM t GROUP BY 3", "GROUP BY position 3 is not in select list"),
            ("SELECT b, sum(a) FROM t GROUP BY 0", "GROUP BY position 0 is not in select list"),
            ("SELECT b, sum(a) FROM t GROUP BY -1", "GROUP BY position -1 is not in select list"),
            ("SELECT b, sum(a) FROM t GROUP BY ROLLUP(3)", "GROUP BY position 3 is not in select list"),
            ("SELECT b, sum(a) FROM t GROUP BY 1.0", "non-integer constant in GROUP BY"),
            ("SELECT b, sum(a) FROM t GROUP BY ROLLUP(1.0)", "non-integer constant in GROUP BY"),
            ("SELECT b, sum(a) FROM t GROUP BY '1'", "non-integer constant in GROUP BY"),
        ] {
            let error = provider.plan(sql).expect_err(sql);
            assert_eq!(message(&error), wanted, "{sql}");
        }
    }

    #[test]
    fn oracle_group_by_numerals_are_constants() {
        let provider = Positions::new(true);
        for sql in [
            "SELECT sum(a) FROM t GROUP BY 1",
            "SELECT sum(a) FROM t GROUP BY 2",
            "SELECT sum(a) FROM t GROUP BY (1)",
            "SELECT sum(a) FROM t GROUP BY 1.5",
            "SELECT sum(a) FROM t GROUP BY CUBE(1)",
        ] {
            let plan = provider.plan(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
            let groups = grouping(&plan);
            assert!(
                groups.iter().all(|group| group.column_refs().is_empty()),
                "{sql}: {groups:?}"
            );
        }
    }
}
