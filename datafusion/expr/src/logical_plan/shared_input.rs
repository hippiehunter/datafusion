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

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};

use datafusion_common::{DFSchemaRef, Result, internal_err};

use crate::Expr;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// A subplan evaluated once for every [`SharedInputRead`] of its identity.
/// The node's rows are the subplan's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SharedInput {
    identity: usize,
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

    /// `input`, under an identity no other shared input of the process
    /// carries.
    pub fn new(input: LogicalPlan) -> Self {
        static NEXT_IDENTITY: AtomicUsize = AtomicUsize::new(0);
        Self::with_identity(NEXT_IDENTITY.fetch_add(1, AtomicOrdering::Relaxed), input)
    }

    /// `input` under `identity`, as a decoded plan carries it.
    pub fn with_identity(identity: usize, input: LogicalPlan) -> Self {
        Self { identity, input }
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
        Ok(Self::with_identity(self.identity, inputs.remove(0)))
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
    use crate::{LogicalPlanBuilder, col, lit};
    use arrow::datatypes::{DataType, Field, Schema};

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

    #[test]
    fn a_rebuilt_shared_input_keeps_its_identity() {
        let shared = SharedInput::new(scan());
        let filtered = LogicalPlanBuilder::from(scan())
            .filter(col("t.k").gt(lit(0)))
            .unwrap()
            .build()
            .unwrap();
        let rebuilt = shared.with_exprs_and_inputs(vec![], vec![filtered]).unwrap();
        assert_eq!(rebuilt.identity(), shared.identity());
    }
}
