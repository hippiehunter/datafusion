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

//! A walk that asks whether it may go on can be refused at any node. What has
//! no error to report does its work all the same.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema};
use datafusion_common::Result;
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::test_util::refuse_descent_after;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_expr::expr::{Alias, WindowFunction};
use datafusion_expr::test::function_stub::{sum, sum_udaf};
use datafusion_expr::{
    Expr, ExprFunctionExt, Filter, LogicalPlan, LogicalPlanBuilder, col, exists,
    in_subquery, lit, scalar_subquery, table_scan, when,
};

fn scan() -> Result<LogicalPlan> {
    let columns = Schema::new(vec![
        Field::new("a", DataType::Int32, false),
        Field::new("b", DataType::Int32, true),
    ]);
    table_scan(Some("t"), &columns, None)?.build()
}

/// Expressions that hold aliases at each place an expression can.
fn aliased() -> Result<Vec<Expr>> {
    let a = || col("a").alias("x");
    let b = || col("b").alias("y");
    let subquery = Arc::new(
        LogicalPlanBuilder::from(scan()?)
            .project(vec![col("a").alias("kept")])?
            .build()?,
    );
    let kept = Alias::new(a() + lit(1), None::<&str>, "kept").with_metadata(Some(
        FieldMetadata::from(std::collections::HashMap::from([(
            "key".to_string(),
            "value".to_string(),
        )])),
    ));
    Ok(vec![
        col("a"),
        col("a") + col("b"),
        a(),
        a().alias("z").alias("w"),
        (a() + b()).alias("sum").eq(lit(1).alias("one")),
        a().gt(lit(0)).and(b().is_null()).or(a().between(lit(1), b())),
        a().in_list(vec![lit(1).alias("one"), b()], false),
        when(a().gt(lit(0)), b()).otherwise(lit(0).alias("zero"))?,
        sum(a())
            .filter(b().gt(lit(0)))
            .order_by(vec![a().sort(true, false)])
            .build()?
            .alias("total"),
        Expr::from(WindowFunction::new(sum_udaf(), vec![a()]))
            .partition_by(vec![b()])
            .order_by(vec![a().sort(true, false)])
            .build()?,
        Expr::Alias(kept).alias("outer"),
        exists(Arc::clone(&subquery)).alias("some").and(a().eq(b())),
        in_subquery(a(), Arc::clone(&subquery)).alias("in"),
        scalar_subquery(subquery).alias("one") + a(),
    ])
}

/// [`Expr::unalias_nested`] as a rewrite that asks.
fn unaliased_by_a_rewrite(expr: Expr) -> Result<Transformed<Expr>> {
    expr.transform_down_up(
        |expr| {
            let next = if expr.subquery().is_some() {
                TreeNodeRecursion::Jump
            } else {
                TreeNodeRecursion::Continue
            };
            Ok(Transformed::new(expr, false, next))
        },
        |expr| {
            Ok(match expr {
                Expr::Alias(alias)
                    if alias.metadata.as_ref().is_none_or(|held| held.is_empty()) =>
                {
                    Transformed::yes(*alias.expr)
                }
                expr => Transformed::no(expr),
            })
        },
    )
}

#[test]
fn aliases_are_removed_whatever_a_walk_is_told() -> Result<()> {
    for expr in aliased()? {
        let expected = unaliased_by_a_rewrite(expr.clone())?;
        let (refused, asked) =
            refuse_descent_after(0, || unaliased_by_a_rewrite(expr.clone()));
        assert!(refused.is_err() && asked == 1, "{expr}: the rewrite asks");

        let (unaliased, _) = refuse_descent_after(0, || expr.clone().unalias_nested());
        assert_eq!(unaliased.data, expected.data, "{expr}");
        assert_eq!(unaliased.transformed, expected.transformed, "{expr}");
        assert_eq!(unaliased.tnr, expected.tnr, "{expr}");
    }
    Ok(())
}

#[test]
fn a_filter_can_be_refused_at_any_question() -> Result<()> {
    let input = Arc::new(scan()?);
    let predicate = (col("a").alias("x") + lit(1))
        .gt(col("b"))
        .alias("p")
        .and(col("b").is_not_null());
    let filter =
        || Filter::try_new(predicate.clone(), Arc::clone(&input)).map(LogicalPlan::Filter);
    let (made, questions) = refuse_descent_after(usize::MAX, filter);
    made?;
    for granted in 0..questions {
        // Its predicate's type is only looked at where it can be told.
        let (made, _) = refuse_descent_after(granted, filter);
        assert!(made.is_ok(), "refused after {granted}");
    }
    Ok(())
}

#[test]
fn a_plan_is_written_out_whatever_a_walk_is_told() -> Result<()> {
    let below = LogicalPlanBuilder::from(scan()?)
        .filter(col("a").gt(lit(1)))?
        .project(vec![col("a")])?
        .build()?;
    let plan = LogicalPlanBuilder::from(scan()?)
        .filter(in_subquery(col("a"), Arc::new(below)))?
        .aggregate(vec![col("b")], vec![sum(col("a"))])?
        .build()?;
    let written = || {
        [
            plan.to_string(),
            format!("{plan:?}"),
            plan.display_indent().to_string(),
            plan.display_indent_schema().to_string(),
            plan.display_pg_json().to_string(),
            plan.display_graphviz().to_string(),
        ]
    };
    let expected = written();
    assert!(expected[0].contains("Subquery"), "{}", expected[0]);
    assert_eq!(refuse_descent_after(0, written).0, expected);
    Ok(())
}
