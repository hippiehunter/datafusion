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

//! `IS [NOT] NULL` reaches the expression planners with its operand planned
//! once (`ExprPlanner::plan_null_test`), which is where an embedding plans
//! the row null test of a row-typed operand; a definition bound to be
//! printed keeps the test as written.

use std::sync::Arc;

use datafusion_common::{DFSchema, Result};
use datafusion_expr::{Expr, LogicalPlan, lit};
use datafusion_sql::parser::DFParser;
use datafusion_sql::planner::{ExprPlanner, ParserOptions, PlannerResult, SqlToRel};
use sqlparser::dialect::PostgreSqlDialect;

use crate::{MockContextProvider, MockSessionState};

/// Plans the test of `age` as a marker naming the test, and leaves every
/// other operand to the default test of the value.
#[derive(Debug)]
struct AgeTests;

impl ExprPlanner for AgeTests {
    fn plan_null_test(
        &self,
        operand: Expr,
        negated: bool,
        _schema: &DFSchema,
    ) -> Result<PlannerResult<Expr>> {
        match &operand {
            Expr::Column(column) if column.name == "age" => Ok(PlannerResult::Planned(
                lit(if negated { "age is not null" } else { "age is null" }),
            )),
            _ => Ok(PlannerResult::Original(operand)),
        }
    }
}

fn projection(plans_definitions_as_written: bool) -> Result<Vec<Expr>> {
    let mut state =
        MockSessionState::default().with_expr_planner(Arc::new(AgeTests));
    state.plans_definitions_as_written = plans_definitions_as_written;
    let context = MockContextProvider { state };
    let planner = SqlToRel::new_with_options(&context, ParserOptions::default());
    let mut statements = DFParser::parse_sql_with_dialect(
        "SELECT age IS NULL, age IS NOT NULL, id IS NULL FROM person",
        &PostgreSqlDialect {},
    )?;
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
fn the_expression_planners_plan_a_null_test_over_its_planned_operand() -> Result<()> {
    let tests = projection(false)?;
    assert_eq!(tests[0], lit("age is null"));
    assert_eq!(tests[1], lit("age is not null"));
    assert!(matches!(&tests[2], Expr::IsNull(operand) if matches!(operand.as_ref(), Expr::Column(column) if column.name == "id")));
    Ok(())
}

#[test]
fn a_definition_bound_to_be_printed_keeps_the_test_as_written() -> Result<()> {
    let tests = projection(true)?;
    assert!(matches!(&tests[0], Expr::IsNull(_)), "{}", tests[0]);
    assert!(matches!(&tests[1], Expr::IsNotNull(_)), "{}", tests[1]);
    Ok(())
}
