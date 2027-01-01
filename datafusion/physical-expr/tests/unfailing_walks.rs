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

//! Walks without an error to report go on once the statement was refused.
//! The rule belongs to the whole process, so these tests have one of their own.

use std::sync::Arc;

use datafusion_common::descent::{DescentRule, install_descent_rule};
use datafusion_common::{Result, plan_err};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::equivalence::EquivalenceGroup;
use datafusion_physical_expr::expressions::{BinaryExpr, Column};

#[test]
fn an_expression_of_a_refused_statement_is_normalized() -> Result<()> {
    install_descent_rule(DescentRule {
        step: || plan_err!("the statement was cancelled"),
        levels: |_| plan_err!("the statement was cancelled"),
    });
    let a: Arc<dyn PhysicalExpr> = Arc::new(Column::new("a", 0));
    let b: Arc<dyn PhysicalExpr> = Arc::new(Column::new("b", 1));
    let mut group = EquivalenceGroup::default();
    group.add_equal_conditions(Arc::clone(&a), Arc::clone(&b));
    let sum = |operand: &Arc<dyn PhysicalExpr>| -> Arc<dyn PhysicalExpr> {
        Arc::new(BinaryExpr::new(
            Arc::clone(operand),
            Operator::Plus,
            Arc::clone(operand),
        ))
    };
    assert_eq!(&group.normalize_expr(sum(&b)), &sum(&a));
    Ok(())
}
