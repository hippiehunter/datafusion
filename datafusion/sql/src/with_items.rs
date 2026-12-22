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

//! The WITH items in scope of a query, and how deep their plans are.
//!
//! A reference to an item is the item's plan. A list whose items each read
//! the one before is flat in the text, but the plan of its last item holds
//! the plans of all the others below each other. So the levels of each plan
//! are counted as the item comes into scope, and a plan with too many is
//! refused there, before anything walks it.

use std::collections::HashMap;
use std::sync::Arc;

use datafusion_common::Result;
use datafusion_common::descent::check_levels;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_expr::LogicalPlan;

/// The WITH items in scope, by name. A nested query copies the scope of the
/// query around it, so a copy shares the items until one of the two changes.
#[derive(Debug, Clone, Default)]
pub(crate) struct WithItems {
    plans: Arc<HashMap<String, Arc<LogicalPlan>>>,
    levels: KnownLevels,
}

impl WithItems {
    pub(crate) fn get(&self, name: &str) -> Option<&LogicalPlan> {
        self.plans.get(name).map(Arc::as_ref)
    }

    /// Bring the item `name` into scope, whose references read `plan`.
    ///
    /// # Errors
    ///
    /// When `plan` has more levels than a statement's trees may have.
    pub(crate) fn insert(&mut self, name: String, plan: LogicalPlan) -> Result<()> {
        let plan = Arc::new(plan);
        let levels = self.levels.of(&plan)?;
        check_levels(levels)?;
        self.levels.remember(&plan, levels);
        Arc::make_mut(&mut self.plans).insert(name, plan);
        Ok(())
    }

    pub(crate) fn remove(&mut self, name: &str) {
        Arc::make_mut(&mut self.plans).remove(name);
    }
}

/// The levels of the plans right below the top of each WITH item's plan. A
/// reference copies the top and shares what is below it, so a plan that reads
/// an item holds the same plans at the same addresses.
#[derive(Debug, Clone, Default)]
struct KnownLevels {
    /// By the address of the plan. The item's plan is kept, so that no other
    /// plan can come to lie there.
    below_items: Arc<HashMap<usize, (Arc<LogicalPlan>, usize)>>,
}

impl KnownLevels {
    /// The levels of `plan`, with those of the queries its expressions hold.
    fn of(&self, plan: &LogicalPlan) -> Result<usize> {
        let mut deepest = 0;
        let mut queries = Vec::new();
        self.count(plan, 1, &mut deepest, &mut queries)?;
        while let Some((query, level)) = queries.pop() {
            self.count(&query, level, &mut deepest, &mut queries)?;
        }
        Ok(deepest)
    }

    /// Raise `deepest` to the lowest level of `plan`, whose top is at
    /// `level`, and list the queries its expressions hold.
    fn count(
        &self,
        plan: &LogicalPlan,
        level: usize,
        deepest: &mut usize,
        queries: &mut Vec<(Arc<LogicalPlan>, usize)>,
    ) -> Result<()> {
        let mut open = vec![(plan, level)];
        while let Some((plan, level)) = open.pop() {
            if let Some((_, levels)) = self.below_items.get(&address(plan)) {
                *deepest = (*deepest).max(level + levels - 1);
                continue;
            }
            *deepest = (*deepest).max(level);
            open.extend(plan.inputs().into_iter().map(|input| (input, level + 1)));
            plan.apply_expressions(|expr| {
                expr.apply(|expr| {
                    if let Some(query) = expr.subquery() {
                        queries.push((Arc::clone(&query.subquery), level + 1));
                    }
                    Ok(TreeNodeRecursion::Continue)
                })
            })?;
        }
        Ok(())
    }

    /// Record that `plan`, the plan of an item, has `levels` levels.
    fn remember(&mut self, plan: &Arc<LogicalPlan>, levels: usize) {
        let below_items = Arc::make_mut(&mut self.below_items);
        for input in plan.inputs() {
            below_items.insert(address(input), (Arc::clone(plan), levels - 1));
        }
    }
}

fn address(plan: &LogicalPlan) -> usize {
    std::ptr::from_ref(plan).addr()
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion_expr::{LogicalPlanBuilder, exists, lit};

    /// The plan a query reads the item `name` as, under two operators.
    fn reading(items: &WithItems, name: &str) -> LogicalPlan {
        LogicalPlanBuilder::from(items.get(name).unwrap().clone())
            .filter(lit(true))
            .unwrap()
            .alias("next")
            .unwrap()
            .build()
            .unwrap()
    }

    #[test]
    fn an_item_that_reads_another_is_as_deep_as_both() {
        let mut items = WithItems::default();
        let mut levels = 1;
        let row = LogicalPlanBuilder::empty(true).build().unwrap();
        items.insert("item".to_owned(), row).unwrap();
        for _ in 0..100 {
            let plan = reading(&items, "item");
            levels += 2;
            assert_eq!(items.levels.of(&plan).unwrap(), levels);
            assert_eq!(KnownLevels::default().of(&plan).unwrap(), levels);
            items.insert("item".to_owned(), plan).unwrap();
        }
    }

    #[test]
    fn a_query_in_an_expression_counts() {
        let mut items = WithItems::default();
        let row = LogicalPlanBuilder::empty(true).build().unwrap();
        items.insert("item".to_owned(), row.clone()).unwrap();
        for _ in 0..3 {
            let plan = reading(&items, "item");
            items.insert("item".to_owned(), plan).unwrap();
        }
        let query = Arc::new(items.get("item").unwrap().clone());
        let plan = LogicalPlanBuilder::from(row)
            .filter(exists(query))
            .unwrap()
            .build()
            .unwrap();
        // The filter, and the seven levels of the item.
        assert_eq!(items.levels.of(&plan).unwrap(), 8);
    }

    #[test]
    fn a_copy_of_the_scope_changes_alone() {
        let mut outer = WithItems::default();
        let row = LogicalPlanBuilder::empty(true).build().unwrap();
        outer.insert("a".to_owned(), row.clone()).unwrap();
        let mut inner = outer.clone();
        inner.insert("b".to_owned(), row).unwrap();
        inner.remove("a");
        assert!(outer.get("a").is_some() && outer.get("b").is_none());
        assert!(inner.get("a").is_none() && inner.get("b").is_some());
    }
}
