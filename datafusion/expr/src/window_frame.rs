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

//! Window frame module
//!
//! The frame-spec determines which output rows are read by an aggregate window function. The frame-spec consists of four parts:
//! - A frame type - either ROWS, RANGE or GROUPS,
//! - A starting frame boundary,
//! - An ending frame boundary,
//! - An EXCLUDE clause.

use crate::{Expr, expr::Sort, lit};
use std::fmt::{self, Formatter};
use std::hash::Hash;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, IntervalUnit};
use datafusion_common::tree_node::{Transformed, TreeNodeContainer, TreeNodeRecursion};
use datafusion_common::refusal_err;
use datafusion_common::{Result, ScalarValue};

/// The frame specification determines which output rows are read by an aggregate
/// window function. The ending frame boundary can be omitted if the `BETWEEN`
/// and `AND` keywords that surround the starting frame boundary are also omitted,
/// in which case the ending frame boundary defaults to `CURRENT ROW`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct WindowFrame {
    /// Frame type - either `ROWS`, `RANGE` or `GROUPS`
    pub units: WindowFrameUnits,
    /// Starting frame boundary
    pub start_bound: WindowFrameBound,
    /// Ending frame boundary
    pub end_bound: WindowFrameBound,
    /// Optional EXCLUDE clause. `NoOthers` is equivalent to the default
    /// (no explicit exclusion).
    pub exclude: WindowFrameExclusion,
    /// Flag indicating whether the frame is causal (i.e. computing the result
    /// for the current row doesn't depend on any subsequent rows).
    ///
    /// Example causal window frames:
    /// ```text
    ///                +--------------+
    ///      Future    |              |
    ///         |      |              |
    ///         |      |              |
    ///    Current Row |+------------+|  ---
    ///         |      |              |   |
    ///         |      |              |   |
    ///         |      |              |   |  Window Frame 1
    ///       Past     |              |   |
    ///                |              |   |
    ///                |              |  ---
    ///                +--------------+
    ///
    ///                +--------------+
    ///      Future    |              |
    ///         |      |              |
    ///         |      |              |
    ///    Current Row |+------------+|
    ///         |      |              |
    ///         |      |              | ---
    ///         |      |              |  |
    ///       Past     |              |  |  Window Frame 2
    ///                |              |  |
    ///                |              | ---
    ///                +--------------+
    /// ```
    /// Example non-causal window frame:
    /// ```text
    ///                +--------------+
    ///      Future    |              |
    ///         |      |              |
    ///         |      |              | ---
    ///    Current Row |+------------+|  |
    ///         |      |              |  |  Window Frame 3
    ///         |      |              |  |
    ///         |      |              | ---
    ///       Past     |              |
    ///                |              |
    ///                |              |
    ///                +--------------+
    /// ```
    causal: bool,
}

impl fmt::Display for WindowFrame {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        write!(
            f,
            "{} BETWEEN {} AND {}",
            self.units, self.start_bound, self.end_bound
        )?;
        if self.exclude != WindowFrameExclusion::NoOthers {
            write!(f, " {}", self.exclude)?;
        }
        Ok(())
    }
}

impl fmt::Debug for WindowFrame {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "WindowFrame {{ units: {:?}, start_bound: {:?}, end_bound: {:?}, exclude: {:?}, is_causal: {:?} }}",
            self.units, self.start_bound, self.end_bound, self.exclude, self.causal
        )?;
        Ok(())
    }
}

impl WindowFrame {
    /// Creates a new, default window frame (with the meaning of default
    /// depending on whether the frame contains an `ORDER BY` clause and this
    /// ordering is strict (i.e. no ties).
    pub fn new(order_by: Option<bool>) -> Self {
        if let Some(strict) = order_by {
            // This window frame covers the table (or partition if `PARTITION BY`
            // is used) from beginning to the `CURRENT ROW` (with same rank). It
            // is used when the `OVER` clause contains an `ORDER BY` clause but
            // no frame.
            Self {
                units: if strict {
                    WindowFrameUnits::Rows
                } else {
                    WindowFrameUnits::Range
                },
                start_bound: WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                end_bound: WindowFrameBound::CurrentRow,
                exclude: WindowFrameExclusion::NoOthers,
                causal: strict,
            }
        } else {
            // This window frame covers the whole table (or partition if `PARTITION BY`
            // is used). It is used when the `OVER` clause does not contain an
            // `ORDER BY` clause and there is no frame.
            Self {
                units: WindowFrameUnits::Rows,
                start_bound: WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                end_bound: WindowFrameBound::Following(ScalarValue::UInt64(None)),
                exclude: WindowFrameExclusion::NoOthers,
                causal: false,
            }
        }
    }

    /// Get reversed window frame. For example
    /// `3 ROWS PRECEDING AND 2 ROWS FOLLOWING` -->
    /// `2 ROWS PRECEDING AND 3 ROWS FOLLOWING`
    pub fn reverse(&self) -> Self {
        Self::new_bounds_with_exclusion(
            self.units,
            self.end_bound.reverse(),
            self.start_bound.reverse(),
            self.exclude,
        )
    }

    /// Get whether window frame is causal
    pub fn is_causal(&self) -> bool {
        self.causal
    }

    /// Initializes window frame from units (type), start bound and end bound.
    pub fn new_bounds(
        units: WindowFrameUnits,
        start_bound: WindowFrameBound,
        end_bound: WindowFrameBound,
    ) -> Self {
        Self::new_bounds_with_exclusion(
            units,
            start_bound,
            end_bound,
            WindowFrameExclusion::NoOthers,
        )
    }

    /// Initializes window frame from units (type), start bound, end bound and
    /// EXCLUDE mode.
    pub fn new_bounds_with_exclusion(
        units: WindowFrameUnits,
        start_bound: WindowFrameBound,
        end_bound: WindowFrameBound,
        exclude: WindowFrameExclusion,
    ) -> Self {
        let causal = match units {
            WindowFrameUnits::Rows => match &end_bound {
                WindowFrameBound::Following(value) => {
                    if value.is_null() {
                        // Unbounded following
                        false
                    } else {
                        let zero = ScalarValue::new_zero(&value.data_type());
                        zero.map(|zero| value.eq(&zero)).unwrap_or(false)
                    }
                }
                // An offset computed when the query runs may reach past the
                // current row.
                WindowFrameBound::FollowingExpr(_) => false,
                _ => true,
            },
            WindowFrameUnits::Range | WindowFrameUnits::Groups => match &end_bound {
                WindowFrameBound::Preceding(value) => {
                    if value.is_null() {
                        // Unbounded preceding
                        true
                    } else {
                        let zero = ScalarValue::new_zero(&value.data_type());
                        zero.map(|zero| value.gt(&zero)).unwrap_or(false)
                    }
                }
                _ => false,
            },
        };
        Self {
            units,
            start_bound,
            end_bound,
            exclude,
            causal,
        }
    }

    /// Regularizes the ORDER BY clause of the window frame.
    pub fn regularize_order_bys(&self, order_by: &mut Vec<Sort>) -> Result<()> {
        match self.units {
            // Normally, RANGE frames require an ORDER BY clause with exactly
            // one column. However, an ORDER BY clause may be absent or have
            // more than one column when the start/end bounds are UNBOUNDED or
            // CURRENT ROW.
            WindowFrameUnits::Range if self.free_range() => {
                // If an ORDER BY clause is absent, it is equivalent to an
                // ORDER BY clause with constant value as sort key. If an
                // ORDER BY clause is present but has more than one column,
                // it is unchanged. Note that this follows PostgreSQL behavior.
                if order_by.is_empty() {
                    order_by.push(lit(1u64).sort(true, false));
                }
            }
            WindowFrameUnits::Range if order_by.len() != 1 => {
                return refusal_err!("42P20", "RANGE requires exactly one ORDER BY column");
            }
            WindowFrameUnits::Groups if order_by.is_empty() => {
                return refusal_err!("42P20", "GROUPS mode requires an ORDER BY clause");
            }
            _ => {}
        }
        Ok(())
    }

    /// Returns whether the window frame can accept multiple ORDER BY expressions.
    pub fn can_accept_multi_orderby(&self) -> bool {
        match self.units {
            WindowFrameUnits::Rows => true,
            WindowFrameUnits::Range => self.free_range(),
            WindowFrameUnits::Groups => true,
        }
    }

    /// Returns whether the window frame is "free range"; i.e. its start/end
    /// bounds are UNBOUNDED or CURRENT ROW.
    fn free_range(&self) -> bool {
        (self.start_bound.is_unbounded()
            || self.start_bound == WindowFrameBound::CurrentRow)
            && (self.end_bound.is_unbounded()
                || self.end_bound == WindowFrameBound::CurrentRow)
    }

    /// Is the window frame ever-expanding (it always grows in the superset sense).
    /// Useful when understanding if set-monotonicity properties of functions can
    /// be exploited.
    pub fn is_ever_expanding(&self) -> bool {
        self.start_bound.is_unbounded()
    }
}

/// There are five ways to describe starting and ending frame boundaries:
///
/// 1. UNBOUNDED PRECEDING
/// 2. `<expr>` PRECEDING
/// 3. CURRENT ROW
/// 4. `<expr>` FOLLOWING
/// 5. UNBOUNDED FOLLOWING
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum WindowFrameBound {
    /// 1. UNBOUNDED PRECEDING
    ///    The frame boundary is the first row in the partition.
    ///
    /// 2. `<expr>` PRECEDING
    ///    `<expr>` must be a non-negative constant numeric expression. The boundary is a row that
    ///    is `<expr>` "units" prior to the current row.
    Preceding(ScalarValue),
    /// 3. The current row.
    ///
    /// For RANGE and GROUPS frame types, peers of the current row are also
    /// included in the frame, unless specifically excluded by the EXCLUDE clause.
    /// This is true regardless of whether CURRENT ROW is used as the starting or ending frame
    /// boundary.
    CurrentRow,
    /// 4. This is the same as "`<expr>` PRECEDING" except that the boundary is `<expr>` units after the
    ///    current rather than before the current row.
    ///
    /// 5. UNBOUNDED FOLLOWING
    ///    The frame boundary is the last row in the partition.
    Following(ScalarValue),
    /// 2. `<expr>` PRECEDING whose offset the query computes when it runs: a
    ///    bind parameter, or any other expression that reads no column of the
    ///    row, evaluated once each time the window starts. Its value must be a
    ///    non-null, non-negative value of the frame's offset type
    ///    ([`WindowFrameUnits::computed_offset_type`]); the engine evaluating
    ///    the frame raises the error for one that is not.
    PrecedingExpr(Box<Expr>),
    /// 4. `<expr>` FOLLOWING whose offset the query computes when it runs.
    FollowingExpr(Box<Expr>),
}

impl WindowFrameBound {
    pub fn is_unbounded(&self) -> bool {
        match self {
            WindowFrameBound::Preceding(elem) => elem.is_null(),
            WindowFrameBound::CurrentRow
            | WindowFrameBound::PrecedingExpr(_)
            | WindowFrameBound::FollowingExpr(_) => false,
            WindowFrameBound::Following(elem) => elem.is_null(),
        }
    }

    /// The bound at the same distance on the other side of the current row.
    pub fn reverse(&self) -> Self {
        match self {
            WindowFrameBound::Preceding(value) => {
                WindowFrameBound::Following(value.clone())
            }
            WindowFrameBound::Following(value) => {
                WindowFrameBound::Preceding(value.clone())
            }
            WindowFrameBound::PrecedingExpr(offset) => {
                WindowFrameBound::FollowingExpr(offset.clone())
            }
            WindowFrameBound::FollowingExpr(offset) => {
                WindowFrameBound::PrecedingExpr(offset.clone())
            }
            WindowFrameBound::CurrentRow => WindowFrameBound::CurrentRow,
        }
    }

    /// The offset expression of a bound computed when the query runs.
    pub fn computed_offset(&self) -> Option<&Expr> {
        match self {
            WindowFrameBound::PrecedingExpr(offset)
            | WindowFrameBound::FollowingExpr(offset) => Some(offset),
            WindowFrameBound::Preceding(_)
            | WindowFrameBound::CurrentRow
            | WindowFrameBound::Following(_) => None,
        }
    }
}

impl fmt::Display for WindowFrameBound {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        match self {
            WindowFrameBound::Preceding(n) => {
                if n.is_null() {
                    f.write_str("UNBOUNDED PRECEDING")
                } else {
                    write!(f, "{n} PRECEDING")
                }
            }
            WindowFrameBound::CurrentRow => f.write_str("CURRENT ROW"),
            WindowFrameBound::Following(n) => {
                if n.is_null() {
                    f.write_str("UNBOUNDED FOLLOWING")
                } else {
                    write!(f, "{n} FOLLOWING")
                }
            }
            WindowFrameBound::PrecedingExpr(offset) => write!(f, "{offset} PRECEDING"),
            WindowFrameBound::FollowingExpr(offset) => write!(f, "{offset} FOLLOWING"),
        }
    }
}

/// The offset expressions of a frame's bounds are children of the window
/// call that holds the frame: a rewrite of the call's expressions (binding a
/// parameter, inferring its type, coercing it) reaches them.
impl<'a> TreeNodeContainer<'a, Expr> for WindowFrameBound {
    fn apply_elements<F: FnMut(&'a Expr) -> Result<TreeNodeRecursion>>(
        &'a self,
        f: F,
    ) -> Result<TreeNodeRecursion> {
        match self {
            WindowFrameBound::PrecedingExpr(offset)
            | WindowFrameBound::FollowingExpr(offset) => offset.apply_elements(f),
            WindowFrameBound::Preceding(_)
            | WindowFrameBound::CurrentRow
            | WindowFrameBound::Following(_) => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn map_elements<F: FnMut(Expr) -> Result<Transformed<Expr>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        Ok(match self {
            WindowFrameBound::PrecedingExpr(offset) => offset
                .map_elements(f)?
                .update_data(WindowFrameBound::PrecedingExpr),
            WindowFrameBound::FollowingExpr(offset) => offset
                .map_elements(f)?
                .update_data(WindowFrameBound::FollowingExpr),
            bound => Transformed::no(bound),
        })
    }
}

impl<'a> TreeNodeContainer<'a, Expr> for WindowFrame {
    fn apply_elements<F: FnMut(&'a Expr) -> Result<TreeNodeRecursion>>(
        &'a self,
        mut f: F,
    ) -> Result<TreeNodeRecursion> {
        self.start_bound
            .apply_elements(&mut f)?
            .visit_sibling(|| self.end_bound.apply_elements(f))
    }

    fn map_elements<F: FnMut(Expr) -> Result<Transformed<Expr>>>(
        self,
        f: F,
    ) -> Result<Transformed<Self>> {
        let Self {
            units,
            start_bound,
            end_bound,
            exclude,
            causal,
        } = self;
        (start_bound, end_bound)
            .map_elements(f)?
            .map_data(|(start_bound, end_bound)| {
                Ok(Self {
                    units,
                    start_bound,
                    end_bound,
                    exclude,
                    causal,
                })
            })
    }
}

/// There are three frame types: ROWS, GROUPS, and RANGE. The frame type determines how the
/// starting and ending boundaries of the frame are measured.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum WindowFrameUnits {
    /// The ROWS frame type means that the starting and ending boundaries for the frame are
    /// determined by counting individual rows relative to the current row.
    Rows,
    /// The RANGE frame type requires that the ORDER BY clause of the window have exactly one
    /// term. Call that term "X". With the RANGE frame type, the elements of the frame are
    /// determined by computing the value of expression X for all rows in the partition and framing
    /// those rows for which the value of X is within a certain range of the value of X for the
    /// current row.
    Range,
    /// The GROUPS frame type means that the starting and ending boundaries are determine
    /// by counting "groups" relative to the current group. A "group" is a set of rows that all have
    /// equivalent values for all all terms of the window ORDER BY clause.
    Groups,
}

impl WindowFrameUnits {
    /// The type of an offset a frame of these units computes when the query
    /// runs, as PostgreSQL types it: a ROWS or GROUPS offset counts rows or
    /// groups as a `bigint`; a RANGE offset over the single ORDER BY key of
    /// type `key` is a number of the key's own type for an integer or exact
    /// numeric key, a `float8` for a floating-point key, and an interval for
    /// a date, time, timestamp or interval key. `None` for a RANGE key with
    /// no in-range arithmetic.
    pub fn computed_offset_type(self, key: Option<&DataType>) -> Option<DataType> {
        match self {
            WindowFrameUnits::Rows | WindowFrameUnits::Groups => Some(DataType::Int64),
            WindowFrameUnits::Range => match key? {
                DataType::Dictionary(_, value) => self.computed_offset_type(Some(value)),
                key if key.is_integer() => Some(key.clone()),
                key if key.is_floating() => Some(DataType::Float64),
                key @ (DataType::Decimal32(_, _)
                | DataType::Decimal64(_, _)
                | DataType::Decimal128(_, _)
                | DataType::Decimal256(_, _)
                | DataType::LargeBinary) => Some(key.clone()),
                DataType::Date32
                | DataType::Date64
                | DataType::Timestamp(_, _)
                | DataType::Time32(_)
                | DataType::Time64(_)
                | DataType::Interval(_) => {
                    Some(DataType::Interval(IntervalUnit::MonthDayNano))
                }
                _ => None,
            },
        }
    }

    /// The field of a parameter of unspecified type written alone as an
    /// offset of a frame in these units, with `key` the field of a RANGE
    /// frame's single ORDER BY key: PostgreSQL's `transformFrameOffset` gives
    /// it the frame's offset type ([`Self::computed_offset_type`]), for a
    /// RANGE frame that of the key's in-range support, which is the key's own
    /// field, metadata included, when it is of the key's type. `None` for a
    /// RANGE frame without such a key.
    pub fn computed_offset_field(self, key: Option<&Field>) -> Option<FieldRef> {
        let key = key.filter(|_| self == WindowFrameUnits::Range);
        let offset_type = self.computed_offset_type(key.map(Field::data_type))?;
        Some(match key {
            Some(key) if *key.data_type() == offset_type => {
                Arc::new(key.clone().with_nullable(true))
            }
            _ => Arc::new(Field::new("", offset_type, true)),
        })
    }
}

/// EXCLUDE clause for a window frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum WindowFrameExclusion {
    CurrentRow,
    Group,
    Ties,
    NoOthers,
}

impl fmt::Display for WindowFrameExclusion {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::CurrentRow => "EXCLUDE CURRENT ROW",
            Self::Group => "EXCLUDE GROUP",
            Self::Ties => "EXCLUDE TIES",
            Self::NoOthers => "EXCLUDE NO OTHERS",
        })
    }
}

impl fmt::Display for WindowFrameUnits {
    fn fmt(&self, f: &mut Formatter) -> fmt::Result {
        f.write_str(match self {
            WindowFrameUnits::Rows => "ROWS",
            WindowFrameUnits::Range => "RANGE",
            WindowFrameUnits::Groups => "GROUPS",
        })
    }
}
