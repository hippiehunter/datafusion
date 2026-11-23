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

//! [`RownumStopkey`]: Oracle's COUNT STOPKEY, a row counter that ends its
//! input once no later row can be admitted.
//!
//! A row counter ([`RowCounter`]) admits a row when its condition is true
//! for the row and the number the row would take. A conjunct of that
//! condition that reads no column of the row (`ROWNUM <= :n`, `ROWNUM < 2.5`,
//! `ROWNUM = 1`, `ROWNUM BETWEEN 2 AND 4`, `MOD(ROWNUM, 2) = 1`) has the
//! same value for every row while the number stays the same, and the number
//! only changes when a row is admitted. Once such a conjunct is not true for
//! the next number, no row is admitted again: the counter can stop reading.
//! The rule moves those conjuncts into the counter's stop condition, which
//! the counter evaluates for each row it reads before the row's own
//! condition, and ends its input the first time it fails. The bound stays an
//! expression evaluated when the query runs, so a bind parameter or an
//! expression over binds keeps one plan for every value. A condition no row
//! can pass from the start (`ROWNUM > 1`, `ROWNUM <= 0`) ends the input at
//! its first row.
//!
//! A counter with partition keys numbers each run of its input sharing their
//! values apart, and its stop condition ends the run, not the input: the
//! rows left in the run are read and passed over, and the next run is
//! numbered from 1 again.
//!
//! The rule runs after the expressions have been simplified and coerced, so
//! a conjunct that became row-independent only then (a column compared with
//! itself folded away, a constant subquery) is recognised too.

use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::logical_plan::row_counter::RowCounter;
use datafusion_expr::logical_plan::{Extension, LogicalPlan};

use crate::optimizer::ApplyOrder;
use crate::{OptimizerConfig, OptimizerRule};

/// Gives each row counter the stop condition its condition implies. See the
/// module documentation.
#[derive(Default, Debug)]
pub struct RownumStopkey;

impl RownumStopkey {
    /// The rule; it holds no state.
    pub fn new() -> Self {
        Self
    }
}

impl OptimizerRule for RownumStopkey {
    fn name(&self) -> &str {
        "rownum_stopkey"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::BottomUp)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let Some(counter) = RowCounter::of(&plan) else {
            return Ok(Transformed::no(plan));
        };
        let split = counter.clone().with_stop_split()?;
        if split.predicate() == counter.predicate() && split.stop() == counter.stop() {
            return Ok(Transformed::no(plan));
        }
        Ok(Transformed::yes(LogicalPlan::Extension(Extension {
            node: Arc::new(split),
        })))
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, FieldRef};
    use datafusion_common::tree_node::Transformed;
    use datafusion_common::{Result, ScalarValue};
    use datafusion_expr::logical_plan::row_counter::RowCounter;
    use datafusion_expr::{
        ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
        Signature, Volatility, col, lit, placeholder,
    };

    use super::RownumStopkey;
    use crate::OptimizerContext;
    use crate::OptimizerRule;
    use crate::test::test_table_scan;

    fn counter_field() -> FieldRef {
        Arc::new(Field::new("ROWNUM", DataType::Int64, false))
    }

    fn rownum() -> Expr {
        RowCounter::counter_variable(&counter_field())
    }

    fn counted(condition: Expr) -> Result<LogicalPlan> {
        Ok(RowCounter::try_new(test_table_scan()?, counter_field(), Some(condition))?
            .into_plan())
    }

    fn stopkey(plan: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        RownumStopkey::new().rewrite(plan, &OptimizerContext::new())
    }

    fn parts(plan: &LogicalPlan) -> (Option<String>, Option<String>) {
        let counter = RowCounter::of(plan).expect("a row counter");
        (
            counter.predicate().map(ToString::to_string),
            counter.stop().map(ToString::to_string),
        )
    }

    #[test]
    fn a_bound_on_the_counter_becomes_the_stop_condition() -> Result<()> {
        let bound = rownum().lt_eq(placeholder("$1"));
        let rewritten = stopkey(counted(bound.clone().and(col("a").eq(lit(1_u32))))?)?;
        assert!(rewritten.transformed);
        assert_eq!(
            parts(&rewritten.data),
            (
                Some(col("a").eq(lit(1_u32)).to_string()),
                Some(bound.to_string())
            )
        );
        Ok(())
    }

    #[test]
    fn a_disjunction_with_a_column_stays_a_row_condition() -> Result<()> {
        let condition = rownum().lt_eq(lit(2_i64)).or(col("b").eq(lit(0_u32)));
        let rewritten = stopkey(counted(condition.clone())?)?;
        assert!(!rewritten.transformed);
        assert_eq!(parts(&rewritten.data), (Some(condition.to_string()), None));
        Ok(())
    }

    #[test]
    fn every_row_independent_conjunct_stops_the_counter() -> Result<()> {
        // `ROWNUM > 1` admits nothing, `ROWNUM = 1` one row and
        // `ROWNUM <> 3` two: each is false for every row once false for one
        // number, because the number only moves when a row is admitted.
        for condition in [
            rownum().gt(lit(1_i64)),
            rownum().eq(lit(1_i64)),
            rownum().not_eq(lit(3_i64)),
            rownum().between(lit(2_i64), lit(4_i64)),
        ] {
            let rewritten = stopkey(counted(condition.clone())?)?;
            assert!(rewritten.transformed, "{condition}");
            assert_eq!(parts(&rewritten.data), (None, Some(condition.to_string())));
            assert!(!stopkey(rewritten.data)?.transformed, "{condition} settles");
        }
        Ok(())
    }

    #[test]
    fn a_partitioned_counter_keeps_its_keys_under_the_split() -> Result<()> {
        let bound = rownum().lt_eq(lit(1_i64));
        let plan = RowCounter::try_new_partitioned(
            test_table_scan()?,
            counter_field(),
            vec![col("test.a")],
            Some(bound.clone().and(col("test.b").gt(lit(0_u32)))),
            None,
        )?
        .into_plan();
        let rewritten = stopkey(plan)?;
        assert!(rewritten.transformed);
        let counter = RowCounter::of(&rewritten.data).expect("a row counter");
        assert_eq!(counter.partition_by(), &[col("test.a")]);
        assert_eq!(counter.stop(), Some(&bound));
        Ok(())
    }

    /// A volatile function of no argument, standing for `DBMS_RANDOM.VALUE`.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Draw {
        signature: Signature,
    }

    impl ScalarUDFImpl for Draw {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "draw"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::Int64)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            Ok(ColumnarValue::Scalar(ScalarValue::Int64(Some(4))))
        }
    }

    #[test]
    fn a_volatile_bound_is_evaluated_for_each_row() -> Result<()> {
        let draw = ScalarUDF::new_from_impl(Draw {
            signature: Signature::exact(vec![], Volatility::Volatile),
        });
        let condition = rownum().lt_eq(draw.call(vec![]));
        let rewritten = stopkey(counted(condition.clone())?)?;
        assert!(!rewritten.transformed);
        assert_eq!(parts(&rewritten.data), (Some(condition.to_string()), None));
        Ok(())
    }
}
