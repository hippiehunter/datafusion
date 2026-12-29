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

//! One evaluation of a subplan, read at several places of a plan.
//!
//! A rewrite that needs a subplan's rows at a second place of the plan does
//! not copy the subplan there: a copy is a second evaluation, which repeats
//! the subplan's work and, when the subplan calls a volatile function
//! (`nextval`, `random()`), produces other rows than the first. The
//! correlation domain a dependent join is decorrelated through is such a
//! place: the distinct values the join's host takes, read beside the host
//! itself.
//!
//! [`SharedInput`] is the subplan where it is evaluated, under an identity,
//! and each [`SharedInputRead`] of that identity reads the rows that one
//! evaluation produced. Copies of a [`SharedInput`] carrying one identity are
//! that one evaluation too, as the copies of one data-modifying WITH item are
//! one write. A predicate above a [`SharedInput`] stays above it: below it,
//! it would also remove rows from every read.
//!
//! The one evaluation is one for each evaluation of the plan that holds the
//! input. An input of the statement ([`SharedInput::of_statement`]), a WITH
//! item or an uncorrelated sub-select PostgreSQL computes as an initplan, has
//! one for the whole statement, also where a subquery that reads it is
//! evaluated for each row, unless it reads something of that row itself.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchemaRef, Result, internal_err};

use crate::Expr;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

static NEXT_IDENTITY: AtomicUsize = AtomicUsize::new(0);

/// Whether a plan reads its statement's write target, outside a nested write.
pub fn reads_result_relation(plan: &LogicalPlan) -> Result<bool> {
    let mut reads = false;
    plan.apply(|node| match node {
        LogicalPlan::Dml(_) | LogicalPlan::Merge(_) => Ok(TreeNodeRecursion::Jump),
        LogicalPlan::TableScan(scan) if scan.result_relation => {
            reads = true;
            Ok(TreeNodeRecursion::Stop)
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(reads)
}

/// `plan` as a second reading of what it reads, for a condition alone. The rows
/// its statement writes are those that the first reading hands on with their
/// identity, so the scan of the write's target is a scan like any other here.
pub fn read_beside_the_write(plan: LogicalPlan) -> Result<LogicalPlan> {
    plan.transform_down(|node| match node {
        LogicalPlan::TableScan(mut scan) if scan.result_relation => {
            scan.result_relation = false;
            scan.row_lock = None;
            Ok(Transformed::yes(LogicalPlan::TableScan(scan)))
        }
        nested @ (LogicalPlan::Dml(_) | LogicalPlan::Merge(_)) => {
            Ok(Transformed::new(nested, false, TreeNodeRecursion::Jump))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|read| read.data)
}

/// A subplan evaluated once for every [`SharedInputRead`] of its identity.
/// The node's rows are the subplan's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SharedInput {
    identity: usize,
    of_statement: bool,
    input: LogicalPlan,
}

impl PartialOrd for SharedInput {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.identity
            .partial_cmp(&other.identity)
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl SharedInput {
    pub const NAME: &'static str = "SharedInput";

    /// Evaluate `input` under a new identity.
    pub fn new(input: LogicalPlan) -> Self {
        let identity = NEXT_IDENTITY
            .try_update(AtomicOrdering::Relaxed, AtomicOrdering::Relaxed, |next| {
                next.checked_add(1)
            })
            .unwrap_or_else(|_| panic!("shared input identity space exhausted"));
        Self {
            identity,
            of_statement: false,
            input,
        }
    }

    /// This input as one the statement evaluates once.
    pub fn of_statement(self) -> Self {
        Self {
            of_statement: true,
            ..self
        }
    }

    /// Whether the statement evaluates this input once, however often it
    /// evaluates a subquery that reads it.
    pub fn is_of_statement(&self) -> bool {
        self.of_statement
    }

    /// The same subplan under a new identity: an evaluation of its own.
    pub fn evaluated_apart(&self) -> Self {
        Self {
            of_statement: self.of_statement,
            ..Self::new(self.input.clone())
        }
    }

    /// Restore a producer's persisted identity before rewriting its plan.
    /// A later rewrite can introduce fresh inputs into the decoded plan, so
    /// the allocator must not hand out the restored identity.
    pub fn with_identity(identity: usize, input: LogicalPlan) -> Self {
        NEXT_IDENTITY.fetch_max(identity.saturating_add(1), AtomicOrdering::Relaxed);
        Self {
            identity,
            of_statement: false,
            input,
        }
    }

    /// Replace the input during a rewrite without changing its binding.
    pub fn with_input(&self, input: LogicalPlan) -> Self {
        Self {
            identity: self.identity,
            of_statement: self.of_statement,
            input,
        }
    }

    /// Make `plan` available at its original site and a second site. An
    /// existing producer or read already has a binding; reuse it instead of
    /// introducing another boundary.
    pub fn reuse(plan: &LogicalPlan) -> (LogicalPlan, LogicalPlan) {
        if let Some(shared) = Self::of(plan) {
            return (plan.clone(), shared.read());
        }
        if SharedInputRead::of(plan).is_some() {
            return (plan.clone(), plan.clone());
        }
        let shared = Self::new(plan.clone());
        let read = shared.read();
        (shared.into_plan(), read)
    }

    /// The identity every read of this input carries.
    pub fn identity(&self) -> usize {
        self.identity
    }

    /// The subplan.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// A read of this input's rows, under its column names.
    pub fn read(&self) -> LogicalPlan {
        SharedInputRead::new(self.identity, Arc::clone(self.input.schema())).into_plan()
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The shared input `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&SharedInput> {
        let LogicalPlan::Extension(extension) = plan else {
            return None;
        };
        extension.node.as_any().downcast_ref::<SharedInput>()
    }
}

impl UserDefinedLogicalNodeCore for SharedInput {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn blocks_predicate_push_down(&self) -> bool {
        true
    }

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "SharedInput: {}", self.identity)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || inputs.len() != 1 {
            return internal_err!("a shared input keeps its one subplan");
        }
        Ok(self.with_input(inputs.remove(0)))
    }

    /// Every read takes every column, whatever the node's own parent reads.
    fn necessary_children_exprs(
        &self,
        _output_columns: &[usize],
    ) -> Option<Vec<Vec<usize>>> {
        Some(vec![(0..self.input.schema().fields().len()).collect()])
    }
}

/// A read of the rows of the [`SharedInput`] of the same identity.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SharedInputRead {
    identity: usize,
    schema: DFSchemaRef,
}

impl PartialOrd for SharedInputRead {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.identity
            .partial_cmp(&other.identity)
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl SharedInputRead {
    pub const NAME: &'static str = "SharedInputRead";

    /// A read of the shared input `identity`, whose columns `schema` names.
    pub fn new(identity: usize, schema: DFSchemaRef) -> Self {
        Self { identity, schema }
    }

    /// The identity of the shared input read.
    pub fn identity(&self) -> usize {
        self.identity
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The read `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&SharedInputRead> {
        let LogicalPlan::Extension(extension) = plan else {
            return None;
        };
        extension.node.as_any().downcast_ref::<SharedInputRead>()
    }
}

impl UserDefinedLogicalNodeCore for SharedInputRead {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        Vec::new()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "SharedInputRead: {}", self.identity)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || !inputs.is_empty() {
            return internal_err!("a shared input read is a leaf without expressions");
        }
        Ok(self.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::logical_plan::builder::LogicalTableSource;
    use crate::logical_plan::{Merge, TargetSelectRights};
    use crate::{LogicalPlanBuilder, col, lit};
    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::TableReference;

    fn scan() -> LogicalPlan {
        let schema = Schema::new(vec![Field::new("k", DataType::Int32, true)]);
        LogicalPlanBuilder::scan(
            "t",
            Arc::new(LogicalTableSource::new(Arc::new(schema))),
            None,
        )
        .unwrap()
        .build()
        .unwrap()
    }

    #[test]
    fn a_read_names_the_inputs_columns_and_identity() {
        let shared = SharedInput::new(scan());
        let read = shared.read();
        let read_node = SharedInputRead::of(&read).unwrap();
        assert_eq!(read_node.identity(), shared.identity());
        assert_eq!(read.schema(), shared.input().schema());
        assert_ne!(SharedInput::new(scan()).identity(), shared.identity());
    }

    /// The target a nested MERGE writes is that statement's own.
    #[test]
    fn a_nested_merge_hides_the_target_it_reads() {
        let LogicalPlan::TableScan(target) = scan() else {
            unreachable!("a scan builds a table scan")
        };
        let target = LogicalPlan::TableScan(target.into_merge_target());
        assert!(reads_result_relation(&target).unwrap());
        let source = LogicalPlanBuilder::from(scan())
            .alias("s")
            .unwrap()
            .build()
            .unwrap();
        let merge = Merge::try_new(
            TableReference::bare("t"),
            Arc::new(target),
            Arc::new(source),
            lit(true),
            vec![],
            TargetSelectRights::NotRequired,
        )
        .unwrap();
        assert!(reads_result_relation(&merge.input).unwrap());
        let beside = read_beside_the_write(merge.input.as_ref().clone()).unwrap();
        assert!(!reads_result_relation(&beside).unwrap());
        assert_eq!(beside.schema(), merge.input.schema());
        assert!(!reads_result_relation(&LogicalPlan::Merge(merge)).unwrap());
    }

    #[test]
    fn a_rebuilt_shared_input_keeps_its_identity() {
        let shared = SharedInput::new(scan());
        let filtered = LogicalPlanBuilder::from(scan())
            .filter(col("t.k").gt(lit(0)))
            .unwrap()
            .build()
            .unwrap();
        let rebuilt = shared
            .with_exprs_and_inputs(vec![], vec![filtered])
            .unwrap();
        assert_eq!(rebuilt.identity(), shared.identity());
        assert!(!rebuilt.is_of_statement());
    }

    /// An input of the statement stays one through a rewrite and under
    /// another identity.
    #[test]
    fn an_input_of_the_statement_stays_one() {
        let shared = SharedInput::new(scan()).of_statement();
        let rebuilt = shared.with_exprs_and_inputs(vec![], vec![scan()]).unwrap();
        assert_eq!(rebuilt, shared);
        assert!(rebuilt.is_of_statement());
        let apart = shared.evaluated_apart();
        assert!(apart.is_of_statement());
        assert_ne!(apart.identity(), shared.identity());
    }
}
