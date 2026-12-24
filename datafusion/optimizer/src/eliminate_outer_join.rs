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

//! [`EliminateOuterJoin`] converts `LEFT/RIGHT/FULL` joins to `INNER` joins
use crate::push_down_filter::replace_cols_by_name;
use crate::{OptimizerConfig, OptimizerRule};
use datafusion_common::{Column, DFSchema, Result, qualified_name};
use datafusion_expr::logical_plan::{Join, JoinType, LogicalPlan, Projection};
use datafusion_expr::{Expr, Filter, Operator};
use std::collections::HashMap;

use crate::optimizer::ApplyOrder;
use datafusion_common::tree_node::Transformed;
use datafusion_expr::expr::{BinaryExpr, Cast, TryCast};
use std::sync::Arc;

///
/// Attempt to replace outer joins with inner joins.
///
/// Outer joins are typically more expensive to compute at runtime
/// than inner joins and prevent various forms of predicate pushdown
/// and other optimizations, so removing them if possible is beneficial.
///
/// Inner joins filter out rows that do match. Outer joins pass rows
/// that do not match padded with nulls. If there is a filter in the
/// query that would filter any such null rows after the join the rows
/// introduced by the outer join are filtered.
///
/// For example, in the `select ... from a left join b on ... where b.xx = 100;`
///
/// For rows when `b.xx` is null (as it would be after an outer join),
/// the `b.xx = 100` predicate filters them out and there is no
/// need to produce null rows for output.
///
/// Generally, an outer join can be rewritten to inner join if the
/// filters from the WHERE clause return false while any inputs are
/// null and columns of those quals are come from nullable side of
/// outer join.
#[derive(Default, Debug)]
pub struct EliminateOuterJoin;

impl EliminateOuterJoin {
    #[allow(missing_docs)]
    pub fn new() -> Self {
        Self {}
    }
}

/// Attempt to eliminate outer joins.
impl OptimizerRule for EliminateOuterJoin {
    fn name(&self) -> &str {
        "eliminate_outer_join"
    }

    fn apply_order(&self) -> Option<ApplyOrder> {
        Some(ApplyOrder::TopDown)
    }

    fn supports_rewrite(&self) -> bool {
        true
    }

    fn rewrite(
        &self,
        plan: LogicalPlan,
        _config: &dyn OptimizerConfig,
    ) -> Result<Transformed<LogicalPlan>> {
        let LogicalPlan::Filter(filter) = plan else {
            return Ok(Transformed::no(plan));
        };
        // The join the filter is of, beneath any select lists. A select list
        // keeps every row of its input, so what the predicate says of a
        // column the list passes on or computes, it says of the input's row.
        let mut lists: Vec<&Projection> = Vec::new();
        let mut input = filter.input.as_ref();
        while let LogicalPlan::Projection(projection) = input {
            lists.push(projection);
            input = projection.input.as_ref();
        }
        let LogicalPlan::Join(join) = input else {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        };
        if !join.join_type.is_outer() || reads_one_row_beside_each_row(join) {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        }
        let mut predicate = filter.predicate.clone();
        for projection in &lists {
            let computed: HashMap<String, Expr> = projection
                .schema
                .iter()
                .zip(projection.expr.iter())
                .map(|((qualifier, field), expr)| {
                    (
                        qualified_name(qualifier, field.name()),
                        expr.clone().unalias(),
                    )
                })
                .collect();
            predicate = replace_cols_by_name(predicate, &computed)?;
        }

        let mut non_nullable_cols: Vec<Column> = vec![];
        extract_non_nullable_columns(
            &predicate,
            &mut non_nullable_cols,
            join.left.schema(),
            join.right.schema(),
            true,
        );
        let mut left_non_nullable = false;
        let mut right_non_nullable = false;
        for col in non_nullable_cols.iter() {
            if join.left.schema().has_column(col) {
                left_non_nullable = true;
            }
            if join.right.schema().has_column(col) {
                right_non_nullable = true;
            }
        }
        let new_join_type =
            eliminate_outer(join.join_type, left_non_nullable, right_non_nullable);
        if new_join_type == join.join_type {
            return Ok(Transformed::no(LogicalPlan::Filter(filter)));
        }

        let mut rebuilt = LogicalPlan::Join(Join {
            left: Arc::clone(&join.left),
            right: Arc::clone(&join.right),
            join_type: new_join_type,
            join_constraint: join.join_constraint,
            on: join.on.clone(),
            filter: join.filter.clone(),
            schema: Arc::clone(&join.schema),
            null_equality: join.null_equality,
        });
        for projection in lists.into_iter().rev() {
            rebuilt = LogicalPlan::Projection(Projection::try_new(
                projection.expr.clone(),
                Arc::new(rebuilt),
            )?);
        }
        Filter::try_new(filter.predicate, Arc::new(rebuilt))
            .map(|f| Transformed::yes(LogicalPlan::Filter(f)))
    }
}

/// Whether `join` reads the one row its nullable side holds beside each row
/// of the other side: a left or right join without a condition whose nullable
/// side is at most one row, which is how the value of a scalar subquery is
/// read. The rule leaves it an outer join. As an inner join it would take the
/// predicate above it for its condition, to be evaluated for each pair of
/// rows, where the outer join reads the one row once and the predicate stays
/// a filter of the other side's rows that reads a value.
fn reads_one_row_beside_each_row(join: &Join) -> bool {
    if !join.on.is_empty() || join.filter.is_some() {
        return false;
    }
    match join.join_type {
        JoinType::Left => join.right.max_rows() == Some(1),
        JoinType::Right => join.left.max_rows() == Some(1),
        _ => false,
    }
}

pub fn eliminate_outer(
    join_type: JoinType,
    left_non_nullable: bool,
    right_non_nullable: bool,
) -> JoinType {
    let mut new_join_type = join_type;
    match join_type {
        JoinType::Left => {
            if right_non_nullable {
                new_join_type = JoinType::Inner;
            }
        }
        JoinType::Right => {
            if left_non_nullable {
                new_join_type = JoinType::Inner;
            }
        }
        JoinType::Full => {
            if left_non_nullable && right_non_nullable {
                new_join_type = JoinType::Inner;
            } else if left_non_nullable {
                new_join_type = JoinType::Left;
            } else if right_non_nullable {
                new_join_type = JoinType::Right;
            }
        }
        _ => {}
    }
    new_join_type
}

/// Recursively traverses expr, if expr returns false when
/// any inputs are null, treats columns of both sides as non_nullable columns.
///
/// For and/or expr, extracts from all sub exprs and merges the columns.
/// For or expr, if one of sub exprs returns true, discards all columns from or expr.
/// For IS NOT NULL/NOT expr, always returns false for NULL input.
///     extracts columns from these exprs.
/// For all other exprs, fall through
fn extract_non_nullable_columns(
    expr: &Expr,
    non_nullable_cols: &mut Vec<Column>,
    left_schema: &Arc<DFSchema>,
    right_schema: &Arc<DFSchema>,
    top_level: bool,
) {
    match expr {
        Expr::Column(col) => {
            non_nullable_cols.push(col.clone());
        }
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => match op {
            // If one of the inputs is null for these operators, so is the result.
            op if op.returns_null_on_null() => {
                extract_non_nullable_columns(
                    left,
                    non_nullable_cols,
                    left_schema,
                    right_schema,
                    false,
                );
                extract_non_nullable_columns(
                    right,
                    non_nullable_cols,
                    left_schema,
                    right_schema,
                    false,
                )
            }
            Operator::And | Operator::Or => {
                // treat And as Or if does not from top level, such as
                // not (c1 < 10 and c2 > 100)
                if top_level && *op == Operator::And {
                    extract_non_nullable_columns(
                        left,
                        non_nullable_cols,
                        left_schema,
                        right_schema,
                        top_level,
                    );
                    extract_non_nullable_columns(
                        right,
                        non_nullable_cols,
                        left_schema,
                        right_schema,
                        top_level,
                    );
                    return;
                }

                let mut left_non_nullable_cols: Vec<Column> = vec![];
                let mut right_non_nullable_cols: Vec<Column> = vec![];

                extract_non_nullable_columns(
                    left,
                    &mut left_non_nullable_cols,
                    left_schema,
                    right_schema,
                    top_level,
                );
                extract_non_nullable_columns(
                    right,
                    &mut right_non_nullable_cols,
                    left_schema,
                    right_schema,
                    top_level,
                );

                // for query: select *** from a left join b where b.c1 ... or b.c2 ...
                // this can be eliminated to inner join.
                // for query: select *** from a left join b where a.c1 ... or b.c2 ...
                // this can not be eliminated.
                // If columns of relation exist in both sub exprs, any columns of this relation
                // can be added to non nullable columns.
                if !left_non_nullable_cols.is_empty()
                    && !right_non_nullable_cols.is_empty()
                {
                    for left_col in &left_non_nullable_cols {
                        for right_col in &right_non_nullable_cols {
                            if (left_schema.has_column(left_col)
                                && left_schema.has_column(right_col))
                                || (right_schema.has_column(left_col)
                                    && right_schema.has_column(right_col))
                            {
                                non_nullable_cols.push(left_col.clone());
                                break;
                            }
                        }
                    }
                }
            }
            _ => {}
        },
        Expr::Not(arg) | Expr::Negative(arg) => extract_non_nullable_columns(
            arg,
            non_nullable_cols,
            left_schema,
            right_schema,
            false,
        ),
        // A call that is null where one of its arguments is, as a comparison
        // is where one of its sides is.
        Expr::ScalarFunction(call) if call.func.is_null_on_null() => {
            for arg in &call.args {
                extract_non_nullable_columns(
                    arg,
                    non_nullable_cols,
                    left_schema,
                    right_schema,
                    false,
                )
            }
        }
        Expr::IsNotNull(arg) => {
            if !top_level {
                return;
            }
            extract_non_nullable_columns(
                arg,
                non_nullable_cols,
                left_schema,
                right_schema,
                false,
            )
        }
        Expr::Cast(Cast { expr, .. })
        | Expr::TryCast(TryCast { expr, .. }) => extract_non_nullable_columns(
            expr,
            non_nullable_cols,
            left_schema,
            right_schema,
            false,
        ),
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::OptimizerContext;
    use crate::assert_optimized_plan_eq_snapshot;
    use crate::test::*;
    use arrow::datatypes::DataType;
    use datafusion_common::{NullEquality, internal_err};
    use datafusion_expr::JoinConstraint;
    use datafusion_expr::test::function_stub::max;
    use datafusion_expr::{
        ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
        Volatility,
    };
    use std::any::Any;
    use datafusion_expr::{
        Operator::{And, Or},
        binary_expr, cast, col, lit,
        logical_plan::builder::LogicalPlanBuilder,
        try_cast,
    };

    macro_rules! assert_optimized_plan_equal {
        (
            $plan:expr,
            @ $expected:literal $(,)?
        ) => {{
            let optimizer_ctx = OptimizerContext::new().with_max_passes(1);
            let rules: Vec<Arc<dyn crate::OptimizerRule + Send + Sync>> = vec![Arc::new(EliminateOuterJoin::new())];
            assert_optimized_plan_eq_snapshot!(
                optimizer_ctx,
                rules,
                $plan,
                @ $expected,
            )
        }};
    }

    #[test]
    fn eliminate_left_with_null() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        // could not eliminate to inner join
        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Left,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(col("t2.b").is_null())?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: t2.b IS NULL
          Left Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }

    /// A select list between the filter and the join names the column the
    /// predicate reads.
    #[test]
    fn eliminate_left_beneath_a_projection() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Left,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .project(vec![col("t1.a"), col("t2.b").alias("d")])?
            .filter(col("d").gt(lit(10u32)))?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: d > UInt32(10)
          Projection: t1.a, t2.b AS d
            Inner Join: t1.a = t2.a
              TableScan: t1
              TableScan: t2
        ")
    }

    /// A join without a condition to the one row of an aggregate is a value
    /// read beside each row: the predicate stays a filter of the rows.
    #[test]
    fn keep_left_join_to_the_one_row_of_a_scalar() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let scalar = LogicalPlanBuilder::from(test_table_scan_with_name("t2")?)
            .aggregate(Vec::<Expr>::new(), vec![max(col("t2.b")).alias("most")])?
            .build()?;

        let beside = LogicalPlan::Join(Join::try_new(
            Arc::new(t1),
            Arc::new(scalar),
            vec![],
            None,
            JoinType::Left,
            JoinConstraint::On,
            NullEquality::NullEqualsNothing,
        )?);
        let plan = LogicalPlanBuilder::from(beside)
            .filter(col("t1.b").gt(col("most")))?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: t1.b > most
          Left Join: 
            TableScan: t1
            Aggregate: groupBy=[[]], aggr=[[max(t2.b) AS most]]
              TableScan: t2
        ")
    }

    #[test]
    fn eliminate_left_with_not_null() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        // eliminate to inner join
        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Left,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(col("t2.b").is_not_null())?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: t2.b IS NOT NULL
          Inner Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }

    #[test]
    fn eliminate_right_with_or() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        // eliminate to inner join
        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Right,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(binary_expr(
                col("t1.b").gt(lit(10u32)),
                Or,
                col("t1.c").lt(lit(20u32)),
            ))?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: t1.b > UInt32(10) OR t1.c < UInt32(20)
          Inner Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }

    #[test]
    fn eliminate_full_with_and() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        // eliminate to inner join
        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Full,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(binary_expr(
                col("t1.b").gt(lit(10u32)),
                And,
                col("t2.c").lt(lit(20u32)),
            ))?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: t1.b > UInt32(10) AND t2.c < UInt32(20)
          Inner Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }

    /// A function of one `UInt32` that says whether a NULL argument makes it
    /// NULL.
    #[derive(Debug, PartialEq, Eq, Hash)]
    struct Keyed {
        signature: Signature,
        null_on_null: bool,
    }

    impl ScalarUDFImpl for Keyed {
        fn as_any(&self) -> &dyn Any {
            self
        }

        fn name(&self) -> &str {
            "keyed"
        }

        fn signature(&self) -> &Signature {
            &self.signature
        }

        fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
            Ok(DataType::UInt32)
        }

        fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
            internal_err!("the test plans the call only")
        }

        fn is_null_on_null(&self) -> bool {
            self.null_on_null
        }
    }

    fn filtered_by_a_call(null_on_null: bool) -> Result<LogicalPlan> {
        let keyed = ScalarUDF::new_from_impl(Keyed {
            signature: Signature::any(1, Volatility::Immutable),
            null_on_null,
        });
        LogicalPlanBuilder::from(test_table_scan_with_name("t1")?)
            .join(
                test_table_scan_with_name("t2")?,
                JoinType::Left,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(lit(10u32).lt(keyed.call(vec![col("t2.b")]) + lit(1u32)))?
            .build()
    }

    /// A comparison of a call is null for a padded row only where the call
    /// is null for a null argument.
    #[test]
    fn eliminate_left_beneath_a_call_that_is_null_on_null() -> Result<()> {
        assert_optimized_plan_equal!(filtered_by_a_call(true)?, @r"
        Filter: UInt32(10) < keyed(t2.b) + UInt32(1)
          Inner Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")?;
        assert_optimized_plan_equal!(filtered_by_a_call(false)?, @r"
        Filter: UInt32(10) < keyed(t2.b) + UInt32(1)
          Left Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }

    #[test]
    fn eliminate_full_with_type_cast() -> Result<()> {
        let t1 = test_table_scan_with_name("t1")?;
        let t2 = test_table_scan_with_name("t2")?;

        // eliminate to inner join
        let plan = LogicalPlanBuilder::from(t1)
            .join(
                t2,
                JoinType::Full,
                (vec![Column::from_name("a")], vec![Column::from_name("a")]),
                None,
            )?
            .filter(binary_expr(
                cast(col("t1.b"), DataType::Int64).gt(lit(10u32)),
                And,
                try_cast(col("t2.c"), DataType::Int64).lt(lit(20u32)),
            ))?
            .build()?;

        assert_optimized_plan_equal!(plan, @r"
        Filter: CAST(t1.b AS Int64) > UInt32(10) AND TRY_CAST(t2.c AS Int64) < UInt32(20)
          Inner Join: t1.a = t2.a
            TableScan: t1
            TableScan: t2
        ")
    }
}
