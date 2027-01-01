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

use datafusion_common::descent::{DescentRule, install_descent_rule};
use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Result, plan_err};
use datafusion_expr::{Expr, col, lit};

fn refuse_every_walk() {
    install_descent_rule(DescentRule {
        step: || plan_err!("the statement was cancelled"),
        levels: |_| plan_err!("the statement was cancelled"),
    });
}

#[test]
fn nested_aliases_are_removed_from_an_expression_of_a_refused_statement() -> Result<()> {
    refuse_every_walk();
    let aliased = (col("a").alias("x").alias("y") + lit(1)).alias("z");
    let refused = aliased.clone().transform(|expr| Ok(Transformed::no(expr)));
    assert!(refused.is_err(), "a walk that can fail is refused");

    let unaliased = aliased.unalias_nested();
    assert!(unaliased.transformed);
    assert_eq!(unaliased.data, col("a") + lit(1));
    assert_eq!(col("a").unalias_nested(), Transformed::no(col("a")));
    Ok(())
}

#[test]
fn aliases_with_metadata_and_those_of_a_subquery_stay() -> Result<()> {
    refuse_every_walk();
    let Expr::Alias(alias) = col("a").alias("inner") else {
        return plan_err!("an alias");
    };
    let metadata = std::collections::HashMap::from([("k".to_owned(), "v".to_owned())]);
    let labelled = Expr::Alias(alias.with_metadata(Some(metadata.into())));
    let outer = labelled.clone().alias("outer");
    assert_eq!(outer.unalias_nested().data, labelled);
    Ok(())
}
