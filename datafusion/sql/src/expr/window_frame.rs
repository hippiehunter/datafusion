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

//! SQL window-frame syntax lowering.
//!
//! A frame offset written as a constant (a number, a quoted value, an
//! interval) is read here as the value of its frame's offset type. Any other
//! offset (a bind parameter, an expression over one, a scalar subquery, a
//! function call) is planned as the expression it is, which the query
//! computes when it runs: one plan serves every value of the parameters it
//! reads. As in PostgreSQL, such an offset may not read a column of the row.

use arrow::datatypes::DataType;
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::{DFSchema, Result, ScalarValue, plan_err};
use datafusion_expr::expr::is_untyped_placeholder;
use datafusion_expr::{
    Expr, ExprSchemable, SortExpr, WindowFrame, WindowFrameBound, WindowFrameExclusion,
    WindowFrameUnits,
};
use sqlparser::ast::{self, ValueWithSpan};

use super::value::sql_number_literal;
use crate::planner::{PlannerContext, SqlToRel};

/// How the lowering of a frame plans the offsets it does not read as
/// constants of their own.
pub(super) trait FrameOffsetPlanner {
    /// A RANGE offset written as an interval: its value, or `None` for an
    /// interval the query computes when it runs.
    fn interval(&mut self, interval: &ast::Interval) -> Result<Option<ScalarValue>>;

    /// An offset of a frame in `units` that the query computes when it runs.
    fn expression(&mut self, offset: &ast::Expr, units: WindowFrameUnits)
    -> Result<Expr>;

    /// Whether offsets follow Oracle's rules, under which even a NULL
    /// offset is evaluated when the query runs (and raises ORA-01428 there).
    fn oracle_rules(&self) -> bool;
}

/// The offsets of one window's frame, planned against the schema the
/// window's call reads.
pub(super) struct WindowFrameOffsets<'p, 'a> {
    pub sql: &'p SqlToRel<'a>,
    pub schema: &'p DFSchema,
    pub planner_context: &'p mut PlannerContext,
    /// The window's ORDER BY keys, whose single key a RANGE offset measures.
    pub order_by: &'p [SortExpr],
}

impl FrameOffsetPlanner for WindowFrameOffsets<'_, '_> {
    /// The interval the planner's interval rules read: the registered
    /// expression planners first, then the built-in grammar.
    fn interval(&mut self, interval: &ast::Interval) -> Result<Option<ScalarValue>> {
        Ok(
            match self.sql.sql_interval_to_expr(
                false,
                interval,
                &DFSchema::empty(),
                self.planner_context,
            )? {
                Expr::Literal(value, _) => Some(value),
                _ => None,
            },
        )
    }

    /// The offset planned as an expression against the window's schema.
    /// Under PostgreSQL's rules a column of the row in it is SQLSTATE 42P10,
    /// the refusal of an offset that varies within the frame's partition (a
    /// column of an enclosing query is an outer reference, constant for each
    /// row of it), and a text offset of a ROWS or GROUPS frame is 42804, as
    /// its coercion to `bigint` reports. Under Oracle's (the context
    /// provider's `frame_offsets_read_rows`) an offset may read the row, and
    /// any value that converts to a number is one.
    fn expression(
        &mut self,
        offset: &ast::Expr,
        units: WindowFrameUnits,
    ) -> Result<Expr> {
        let planned =
            self.sql
                .sql_expr_to_logical_expr(offset, self.schema, self.planner_context)?;
        if self.sql.context_provider.frame_offsets_read_rows() {
            return Ok(planned);
        }
        if !planned.column_refs().is_empty() {
            return Err(sqlstate_datafusion_err(
                "42P10",
                format!("argument of {units} must not contain variables"),
            ));
        }
        // An offset is coerced to its frame's offset type
        // (`transformFrameOffset`), so a parameter the statement leaves
        // untyped is a parameter of that type: `bigint` for ROWS and GROUPS,
        // and for RANGE the offset type of the in-range support of the single
        // ORDER BY key (measured on PostgreSQL 18: `smallint`, `integer`,
        // `bigint` and `numeric` keys take their own type, `real` and `double
        // precision` keys `double precision`, date, time, timestamp and
        // interval keys `interval`).
        if is_untyped_placeholder(&planned) {
            let key = match (units, self.order_by) {
                (WindowFrameUnits::Range, [key]) => Some(key.expr.to_field(self.schema)?.1),
                _ => None,
            };
            if let (Expr::Placeholder(placeholder), Some(field)) =
                (&planned, units.computed_offset_field(key.as_deref()))
            {
                return self
                    .sql
                    .context_provider
                    .plan_untyped_frame_offset(placeholder, field);
            }
        }
        if units == WindowFrameUnits::Range {
            return Ok(planned);
        }
        if matches!(
            planned.get_type(self.schema)?,
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ) {
            return Err(sqlstate_datafusion_err(
                "42804",
                format!("argument of {units} must be type bigint, not type text"),
            ));
        }
        Ok(planned)
    }

    fn oracle_rules(&self) -> bool {
        self.sql.context_provider.frame_offsets_read_rows()
    }
}

/// A frame offset as lowered: a constant of the frame's offset type, or an
/// expression the query computes when it runs.
enum FrameOffset {
    Constant(ScalarValue),
    Computed(Expr),
}

/// Lower a window frame clause, planning its offsets with `offsets`.
pub(super) fn convert_window_frame(
    value: ast::WindowFrame,
    offsets: &mut dyn FrameOffsetPlanner,
) -> Result<WindowFrame> {
    let units = convert_window_frame_units(value.units);
    let start_bound =
        convert_window_frame_bound(value.start_bound, units, "starting", offsets)?;
    let end_bound = match value.end_bound {
        Some(bound) => convert_window_frame_bound(bound, units, "ending", offsets)?,
        None => WindowFrameBound::CurrentRow,
    };
    let exclude = value
        .exclude
        .map(convert_window_frame_exclusion)
        .unwrap_or(WindowFrameExclusion::NoOthers);

    if let WindowFrameBound::Following(val) = &start_bound {
        if val.is_null() {
            plan_err!("Invalid window frame: start bound cannot be UNBOUNDED FOLLOWING")?
        }
    } else if let WindowFrameBound::Preceding(val) = &end_bound
        && val.is_null()
    {
        plan_err!("Invalid window frame: end bound cannot be UNBOUNDED PRECEDING")?
    }

    Ok(WindowFrame::new_bounds_with_exclusion(
        units,
        start_bound,
        end_bound,
        exclude,
    ))
}

/// One bound of a frame. `end` names the bound, `starting` or `ending`, for
/// the error a null offset raises: a frame bound of no value would read as
/// unbounded, so a null offset is rejected rather than lowered.
fn convert_window_frame_bound(
    value: ast::WindowFrameBound,
    units: WindowFrameUnits,
    end: &str,
    offsets: &mut dyn FrameOffsetPlanner,
) -> Result<WindowFrameBound> {
    Ok(match value {
        ast::WindowFrameBound::Preceding(Some(value)) => {
            match frame_bound_offset(
                sqlparser::arena::AstBox::into_owned(value),
                units,
                end,
                offsets,
            )? {
                FrameOffset::Constant(value) => WindowFrameBound::Preceding(value),
                FrameOffset::Computed(offset) => {
                    WindowFrameBound::PrecedingExpr(Box::new(offset))
                }
            }
        }
        ast::WindowFrameBound::Preceding(None) => {
            WindowFrameBound::Preceding(ScalarValue::UInt64(None))
        }
        ast::WindowFrameBound::Following(Some(value)) => {
            match frame_bound_offset(
                sqlparser::arena::AstBox::into_owned(value),
                units,
                end,
                offsets,
            )? {
                FrameOffset::Constant(value) => WindowFrameBound::Following(value),
                FrameOffset::Computed(offset) => {
                    WindowFrameBound::FollowingExpr(Box::new(offset))
                }
            }
        }
        ast::WindowFrameBound::Following(None) => {
            WindowFrameBound::Following(ScalarValue::UInt64(None))
        }
        ast::WindowFrameBound::CurrentRow => WindowFrameBound::CurrentRow,
    })
}

/// An offset read as a constant of its frame's offset type when it is
/// written as one, and otherwise planned as the expression the query
/// computes when it runs. A negative ROWS or GROUPS count is planned as an
/// expression too: PostgreSQL raises it when the window starts, so a
/// definition that holds one is still created.
fn frame_bound_offset(
    value: ast::Expr,
    units: WindowFrameUnits,
    end: &str,
    offsets: &mut dyn FrameOffsetPlanner,
) -> Result<FrameOffset> {
    if is_null_offset(&value) && !offsets.oracle_rules() {
        return Err(sqlstate_datafusion_err(
            "22004",
            format!("frame {end} offset must not be null"),
        ));
    }
    let constant = match units {
        WindowFrameUnits::Rows | WindowFrameUnits::Groups => row_offset(&value, end)?,
        WindowFrameUnits::Range => range_offset(value.clone(), offsets)?,
    };
    match constant {
        Some(value) => Ok(FrameOffset::Constant(value)),
        None => offsets.expression(&value, units).map(FrameOffset::Computed),
    }
}

fn is_null_offset(expr: &ast::Expr) -> bool {
    match expr {
        ast::Expr::Value(ValueWithSpan {
            value: ast::Value::Null,
            span: _,
        }) => true,
        ast::Expr::Nested(inner, _) | ast::Expr::Cast { expr: inner, .. } => {
            is_null_offset(inner)
        }
        _ => false,
    }
}

/// A ROWS or GROUPS offset written as a constant count: an integer literal,
/// or a quoted integer (unknown-typed text, which the offset reads as
/// `bigint`). `None` for any other offset (an expression, a fraction, a
/// negative number), which the query computes when it runs, as PostgreSQL
/// does: it evaluates such an offset when the window starts, raises a
/// negative one then, and prints it back as written.
fn row_offset(value: &ast::Expr, end: &str) -> Result<Option<ScalarValue>> {
    match value {
        ast::Expr::Value(ValueWithSpan {
            value: ast::Value::Number(text, false),
            span: _,
        }) => Ok(text.parse::<u64>().ok().map(|count| ScalarValue::UInt64(Some(count)))),
        ast::Expr::Value(ValueWithSpan {
            value: ast::Value::SingleQuotedString(text),
            span: _,
        }) => match text.trim().parse::<i128>() {
            Ok(offset) if offset >= 0 => {
                ScalarValue::try_from_string(offset.to_string(), &DataType::UInt64)
                    .map(Some)
            }
            Ok(_) => Err(sqlstate_datafusion_err(
                "22013",
                format!("frame {end} offset must not be negative"),
            )),
            Err(_) => plan_err!(
                "Invalid window frame: frame offsets for ROWS / GROUPS must be non negative integers"
            ),
        },
        _ => Ok(None),
    }
}

/// A RANGE offset written as a constant, as a value of its literal's own
/// type, which decides the ORDER BY keys it can measure: a number as the
/// exact numeric literal the expression planner makes of it, a quoted string
/// as unknown-typed text the key's offset type reads, and an interval literal
/// or a cast to `interval` as `offsets` reads it. A cast of a number or a
/// string otherwise keeps its operand's type. `None` for an offset the query
/// computes when it runs.
fn range_offset(
    value: ast::Expr,
    offsets: &mut dyn FrameOffsetPlanner,
) -> Result<Option<ScalarValue>> {
    match value {
        ast::Expr::Nested(inner, _) => {
            range_offset(sqlparser::arena::AstBox::into_owned(inner), offsets)
        }
        ast::Expr::Value(ValueWithSpan {
            value: ast::Value::Number(number, _),
            span: _,
        }) => sql_number_literal(&number, false, true).map(Some),
        ast::Expr::UnaryOp {
            op: op @ (ast::UnaryOperator::Minus | ast::UnaryOperator::Plus),
            expr,
            ..
        } => match sqlparser::arena::AstBox::into_owned(expr) {
            ast::Expr::Value(ValueWithSpan {
                value: ast::Value::Number(number, _),
                span: _,
            }) => sql_number_literal(&number, op == ast::UnaryOperator::Minus, true)
                .map(Some),
            _ => Ok(None),
        },
        ast::Expr::Value(ValueWithSpan {
            value: ast::Value::SingleQuotedString(text),
            span: _,
        }) => Ok(Some(ScalarValue::Utf8(Some(text)))),
        ast::Expr::Interval(interval) => offsets.interval(&interval),
        ast::Expr::Cast {
            expr, data_type, ..
        } => match (sqlparser::arena::AstBox::into_owned(expr), data_type) {
            (
                ast::Expr::Value(ValueWithSpan {
                    value: ast::Value::SingleQuotedString(text),
                    span,
                }),
                ast::DataType::Interval { .. },
            ) => offsets.interval(&ast::Interval {
                value: sqlparser::arena::AstBox::new(ast::Expr::Value(ValueWithSpan {
                    value: ast::Value::SingleQuotedString(text),
                    span,
                })),
                leading_field: None,
                leading_precision: None,
                last_field: None,
                fractional_seconds_precision: None,
                extent: ast::AttachedToken::empty(),
            }),
            (
                ast::Expr::Value(ValueWithSpan {
                    value: ast::Value::SingleQuotedString(text),
                    span: _,
                }),
                _,
            ) => Ok(Some(ScalarValue::Utf8(Some(text)))),
            (operand, _) => range_offset(operand, offsets),
        },
        _ => Ok(None),
    }
}

fn convert_window_frame_exclusion(
    value: ast::WindowFrameExclude,
) -> WindowFrameExclusion {
    match value {
        ast::WindowFrameExclude::CurrentRow => WindowFrameExclusion::CurrentRow,
        ast::WindowFrameExclude::Group => WindowFrameExclusion::Group,
        ast::WindowFrameExclude::Ties => WindowFrameExclusion::Ties,
        ast::WindowFrameExclude::NoOthers => WindowFrameExclusion::NoOthers,
    }
}

fn convert_window_frame_units(value: ast::WindowFrameUnits) -> WindowFrameUnits {
    match value {
        ast::WindowFrameUnits::Range => WindowFrameUnits::Range,
        ast::WindowFrameUnits::Groups => WindowFrameUnits::Groups,
        ast::WindowFrameUnits::Rows => WindowFrameUnits::Rows,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_common::{DataFusionError, DataFusionSqlStateError};
    use datafusion_expr::expr::Placeholder;

    /// Reads an interval offset as `interval`, and plans an offset the
    /// query computes as a placeholder named by the offset's SQL.
    struct TestOffsets {
        interval: Option<ScalarValue>,
    }

    impl FrameOffsetPlanner for TestOffsets {
        fn interval(&mut self, interval: &ast::Interval) -> Result<Option<ScalarValue>> {
            match &self.interval {
                Some(value) => Ok(Some(value.clone())),
                None => plan_err!("unexpected interval {interval}"),
            }
        }

        fn expression(
            &mut self,
            offset: &ast::Expr,
            _units: WindowFrameUnits,
        ) -> Result<Expr> {
            Ok(computed(&offset.to_string()))
        }

        fn oracle_rules(&self) -> bool {
            false
        }
    }

    fn computed(sql: &str) -> Expr {
        Expr::Placeholder(Placeholder::new_with_field(sql.to_string(), None))
    }

    fn no_intervals() -> TestOffsets {
        TestOffsets { interval: None }
    }

    fn range_frame(start: ast::Expr) -> ast::WindowFrame {
        ast::WindowFrame {
            units: ast::WindowFrameUnits::Range,
            start_bound: ast::WindowFrameBound::Preceding(Some(ast::AstBox::new(start))),
            end_bound: None,
            exclude: None,
        }
    }

    #[test]
    fn rejects_invalid_unbounded_bounds() {
        let start = ast::WindowFrame {
            units: ast::WindowFrameUnits::Range,
            start_bound: ast::WindowFrameBound::Following(None),
            end_bound: None,
            exclude: None,
        };
        assert_eq!(
            convert_window_frame(start, &mut no_intervals())
                .unwrap_err()
                .strip_backtrace(),
            "Error during planning: Invalid window frame: start bound cannot be UNBOUNDED FOLLOWING"
        );

        let end = ast::WindowFrame {
            units: ast::WindowFrameUnits::Range,
            start_bound: ast::WindowFrameBound::Preceding(None),
            end_bound: Some(ast::WindowFrameBound::Preceding(None)),
            exclude: None,
        };
        assert_eq!(
            convert_window_frame(end, &mut no_intervals())
                .unwrap_err()
                .strip_backtrace(),
            "Error during planning: Invalid window frame: end bound cannot be UNBOUNDED PRECEDING"
        );
    }

    #[test]
    fn lowers_row_offsets() -> Result<()> {
        let input = ast::WindowFrame {
            units: ast::WindowFrameUnits::Rows,
            start_bound: ast::WindowFrameBound::Preceding(Some(ast::AstBox::new(
                ast::Expr::value(ast::Value::Number("2".to_string(), false)),
            ))),
            end_bound: Some(ast::WindowFrameBound::Preceding(Some(ast::AstBox::new(
                ast::Expr::value(ast::Value::Number("1".to_string(), false)),
            )))),
            exclude: None,
        };
        let frame = convert_window_frame(input, &mut no_intervals())?;
        assert_eq!(frame.units, WindowFrameUnits::Rows);
        assert_eq!(
            frame.start_bound,
            WindowFrameBound::Preceding(ScalarValue::UInt64(Some(2)))
        );
        assert_eq!(
            frame.end_bound,
            WindowFrameBound::Preceding(ScalarValue::UInt64(Some(1)))
        );
        Ok(())
    }

    /// A quoted ROWS or GROUPS offset reads as `bigint`: a negative one is
    /// PostgreSQL's 22013, text that is no integer an error. An interval is
    /// no constant row count: it is planned as an expression, whose type the
    /// coercion of the frame then refuses.
    #[test]
    fn quoted_row_offsets_read_as_integers() -> Result<()> {
        let rows = |offset: ast::Expr| ast::WindowFrame {
            units: ast::WindowFrameUnits::Rows,
            start_bound: ast::WindowFrameBound::Preceding(Some(ast::AstBox::new(offset))),
            end_bound: None,
            exclude: None,
        };
        let string = |text: &str| {
            ast::Expr::value(ast::Value::SingleQuotedString(text.to_string()))
        };
        let frame = convert_window_frame(rows(string(" 3")), &mut no_intervals())?;
        assert_eq!(
            frame.start_bound,
            WindowFrameBound::Preceding(ScalarValue::UInt64(Some(3)))
        );
        let negative = match convert_window_frame(rows(string("-1")), &mut no_intervals())
        {
            Err(DataFusionError::External(error)) => error
                .downcast_ref::<DataFusionSqlStateError>()
                .map(|error| (error.sqlstate.clone(), error.message.clone())),
            _ => None,
        };
        assert_eq!(
            negative,
            Some((
                "22013".to_string(),
                "frame starting offset must not be negative".to_string()
            ))
        );
        assert!(convert_window_frame(rows(string("1 day")), &mut no_intervals()).is_err());
        let interval = ast::Expr::Interval(ast::Interval {
            value: ast::AstBox::new(string("3")),
            leading_field: None,
            leading_precision: None,
            last_field: None,
            fractional_seconds_precision: None,
            extent: ast::AttachedToken::empty(),
        });
        let frame = convert_window_frame(rows(interval.clone()), &mut no_intervals())?;
        assert_eq!(
            frame.start_bound,
            WindowFrameBound::PrecedingExpr(Box::new(computed(&interval.to_string())))
        );
        Ok(())
    }

    /// An offset that is no constant of the frame's offset type is planned
    /// as the expression the query computes when it runs: a bind parameter,
    /// an expression over one, a fraction of a row count, and a negative
    /// count, which PostgreSQL raises when the window starts.
    #[test]
    fn non_constant_offsets_are_computed_when_the_query_runs() -> Result<()> {
        let placeholder =
            || ast::Expr::value(ast::Value::Placeholder("$1".to_string()));
        let number =
            |text: &str| ast::Expr::value(ast::Value::Number(text.to_string(), false));
        let negative_one = ast::Expr::UnaryOp {
            op: ast::UnaryOperator::Minus,
            expr: ast::AstBox::new(number("1")),
            op_token: ast::AttachedToken::empty(),
        };
        let bind_plus_one = ast::Expr::BinaryOp {
            left: ast::AstBox::new(placeholder()),
            op: ast::BinaryOperator::Plus,
            right: ast::AstBox::new(number("1")),
            op_token: ast::AttachedToken::empty(),
        };
        for units in [
            ast::WindowFrameUnits::Rows,
            ast::WindowFrameUnits::Groups,
            ast::WindowFrameUnits::Range,
        ] {
            let is_range = units == ast::WindowFrameUnits::Range;
            let mut offsets = vec![placeholder(), bind_plus_one.clone()];
            if !is_range {
                offsets.push(number("1.5"));
                offsets.push(negative_one.clone());
            }
            for offset in offsets {
                let frame = ast::WindowFrame {
                    units: units.clone(),
                    start_bound: ast::WindowFrameBound::Preceding(None),
                    end_bound: Some(ast::WindowFrameBound::Following(Some(
                        ast::AstBox::new(offset.clone()),
                    ))),
                    exclude: None,
                };
                let frame = convert_window_frame(frame, &mut no_intervals())?;
                assert_eq!(
                    frame.end_bound,
                    WindowFrameBound::FollowingExpr(Box::new(computed(
                        &offset.to_string()
                    ))),
                    "{units:?} {offset}"
                );
                assert!(!frame.is_causal());
            }
        }
        Ok(())
    }

    /// A null offset is rejected with PostgreSQL's SQLSTATE, not read as the
    /// unbounded bound a frame bound of no value means.
    #[test]
    fn a_null_offset_is_rejected_rather_than_read_as_unbounded() {
        for units in [ast::WindowFrameUnits::Rows, ast::WindowFrameUnits::Range] {
            let frame = ast::WindowFrame {
                units,
                start_bound: ast::WindowFrameBound::Preceding(Some(ast::AstBox::new(
                    ast::Expr::value(ast::Value::Null),
                ))),
                end_bound: None,
                exclude: None,
            };
            let sqlstate = match convert_window_frame(frame, &mut no_intervals()) {
                Err(DataFusionError::External(error)) => error
                    .downcast_ref::<DataFusionSqlStateError>()
                    .map(|error| error.sqlstate.clone()),
                _ => None,
            };
            assert_eq!(sqlstate.as_deref(), Some("22004"));
        }
    }

    /// A RANGE offset keeps the type of the literal it was written as: an
    /// exact number, unknown-typed text for a quoted offset, or the interval
    /// the interval planner reads of an interval literal or a cast.
    #[test]
    fn range_offsets_keep_their_literal_types() -> Result<()> {
        let number =
            |text: &str| ast::Expr::value(ast::Value::Number(text.to_string(), false));
        let string = |text: &str| {
            ast::Expr::value(ast::Value::SingleQuotedString(text.to_string()))
        };
        let interval = ScalarValue::IntervalMonthDayNano(Some(
            arrow::datatypes::IntervalMonthDayNano::new(0, 1, 0),
        ));
        let cases = [
            (number("2"), ScalarValue::Int32(Some(2))),
            (number("1.50"), ScalarValue::Decimal128(Some(150), 3, 2)),
            (
                ast::Expr::UnaryOp {
                    op: ast::UnaryOperator::Minus,
                    expr: ast::AstBox::new(number("1.5")),
                    op_token: ast::AttachedToken::empty(),
                },
                ScalarValue::Decimal128(Some(-15), 2, 1),
            ),
            (
                string("1 day"),
                ScalarValue::Utf8(Some("1 day".to_string())),
            ),
            (
                ast::Expr::Interval(ast::Interval {
                    value: ast::AstBox::new(string("1 day")),
                    leading_field: None,
                    leading_precision: None,
                    last_field: None,
                    fractional_seconds_precision: None,
                    extent: ast::AttachedToken::empty(),
                }),
                interval.clone(),
            ),
            (
                ast::Expr::Interval(ast::Interval {
                    value: ast::AstBox::new(string("1")),
                    leading_field: Some(ast::DateTimeField::Day),
                    leading_precision: None,
                    last_field: None,
                    fractional_seconds_precision: None,
                    extent: ast::AttachedToken::empty(),
                }),
                interval.clone(),
            ),
            (
                ast::Expr::Cast {
                    kind: ast::CastKind::DoubleColon,
                    expr: ast::AstBox::new(string("1 day")),
                    data_type: ast::DataType::Interval {
                        fields: None,
                        precision: None,
                    },
                    format: None,
                    extent: ast::AttachedToken::empty(),
                },
                interval.clone(),
            ),
        ];
        for (offset, expected) in cases {
            let frame = convert_window_frame(
                range_frame(offset),
                &mut TestOffsets {
                    interval: Some(interval.clone()),
                },
            )?;
            assert_eq!(frame.start_bound, WindowFrameBound::Preceding(expected));
        }
        Ok(())
    }
}
