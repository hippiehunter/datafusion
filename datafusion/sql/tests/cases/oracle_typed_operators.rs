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

//! Oracle's `IS [NOT] DANGLING`, `[NOT] MEMBER OF` and a dialect's `AT TIME
//! ZONE` reach the expression planners with their operands planned once
//! (`ExprPlanner::plan_dangling_test`, `ExprPlanner::plan_collection_elements`,
//! `ExprPlanner::plan_at_time_zone`): the predicate and the operator are
//! planned from the parsed expression, never by the name of a function
//! standing for them.

use std::sync::Arc;

use datafusion_common::{DFSchema, Result};
use datafusion_expr::expr::{AnyExpr, QuantifiedSource};
use datafusion_expr::{Expr, LogicalPlan, Operator, lit};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ExprPlanner, ParserOptions, PlannerResult, SqlToRel};
use sqlparser::dialect::OracleDialect;

use crate::{MockContextProvider, MockSessionState};

/// Plans the dangling test of `age`, lists the elements of `first_name` as a
/// collection, and moves `birth_date` to the zone `first_name` names, each as
/// a marker naming its operands; declines every other operand.
#[derive(Debug)]
struct TypedOperators;

fn is_column(expr: &Expr, name: &str) -> bool {
    matches!(expr, Expr::Column(column) if column.name == name)
}

impl ExprPlanner for TypedOperators {
    fn plan_dangling_test(
        &self,
        operand: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        if is_column(&operand, "age") {
            Ok(PlannerResult::Planned(lit("age dangles")))
        } else {
            Ok(PlannerResult::Original(operand))
        }
    }

    fn plan_collection_elements(
        &self,
        collection: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        if is_column(&collection, "first_name") {
            Ok(PlannerResult::Planned(lit("first_name elements")))
        } else {
            Ok(PlannerResult::Original(collection))
        }
    }

    fn plan_at_time_zone(
        &self,
        timestamp: Expr,
        zone: Expr,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<(Expr, Expr)>> {
        if is_column(&timestamp, "birth_date") && is_column(&zone, "first_name") {
            Ok(PlannerResult::Planned(lit("birth_date at first_name")))
        } else {
            Ok(PlannerResult::Original((timestamp, zone)))
        }
    }
}

fn projection(sql: &str, planner: Option<Arc<dyn ExprPlanner>>) -> Result<Vec<Expr>> {
    let mut state = MockSessionState::default();
    if let Some(planner) = planner {
        state = state.with_expr_planner(planner);
    }
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(sql, &OracleDialect {})?;
    let plan = planner.statement_to_plan(statements.pop_front().expect("one statement"))?;
    let LogicalPlan::Projection(projection) = plan else {
        panic!("a select list plans as a projection: {plan}");
    };
    Ok(projection
        .expr
        .into_iter()
        .map(|expr| expr.unalias())
        .collect())
}

#[test]
fn a_dangling_test_is_planned_over_its_planned_operand() -> Result<()> {
    let tests = projection(
        "SELECT age IS DANGLING, age IS NOT DANGLING FROM person",
        Some(Arc::new(TypedOperators)),
    )?;
    assert_eq!(tests[0], lit("age dangles"));
    assert_eq!(tests[1], Expr::Not(Box::new(lit("age dangles"))));
    Ok(())
}

#[test]
fn a_dangling_test_no_planner_claims_is_refused() {
    let error = projection(
        "SELECT id IS DANGLING FROM person",
        Some(Arc::new(TypedOperators)),
    )
    .expect_err("no planner plans the test of id");
    assert!(error.to_string().contains("IS DANGLING"), "{error}");
    let error = projection("SELECT age IS DANGLING FROM person", None)
        .expect_err("no planner at all");
    assert!(error.to_string().contains("IS DANGLING"), "{error}");
}

#[test]
fn member_of_compares_with_the_elements_a_planner_lists() -> Result<()> {
    let tests = projection(
        "SELECT age MEMBER OF first_name, age NOT MEMBER OF first_name FROM person",
        Some(Arc::new(TypedOperators)),
    )?;
    let member = |expr: &Expr| {
        matches!(expr, Expr::AnyExpr(AnyExpr { expr, op: Operator::Eq, source })
            if is_column(expr, "age")
                && matches!(source, QuantifiedSource::Array(list)
                    if **list == lit("first_name elements")))
    };
    assert!(member(&tests[0]), "{}", tests[0]);
    assert!(
        matches!(&tests[1], Expr::Not(negated) if member(negated.as_ref())),
        "{}",
        tests[1]
    );
    Ok(())
}

#[test]
fn member_of_no_planner_lists_is_refused() {
    let error = projection(
        "SELECT age MEMBER OF last_name FROM person",
        Some(Arc::new(TypedOperators)),
    )
    .expect_err("no planner lists last_name");
    assert!(error.to_string().contains("MEMBER OF"), "{error}");
    let error = projection("SELECT age MEMBER OF first_name FROM person", None)
        .expect_err("no planner at all");
    assert!(error.to_string().contains("MEMBER OF"), "{error}");
}

#[test]
fn at_time_zone_reaches_the_planners_with_both_operands_planned() -> Result<()> {
    let moved = projection(
        "SELECT birth_date AT TIME ZONE first_name FROM person",
        Some(Arc::new(TypedOperators)),
    )?;
    assert_eq!(moved[0], lit("birth_date at first_name"));
    Ok(())
}
