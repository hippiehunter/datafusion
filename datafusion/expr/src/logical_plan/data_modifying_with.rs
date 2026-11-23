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

//! The data-modifying statements of a WITH list, and the statement that
//! holds them.
//!
//! In PostgreSQL an `INSERT`, `UPDATE`, `DELETE` or `MERGE` written as an item
//! of a statement's WITH list runs exactly once, to completion, however many
//! times the statement reads its `RETURNING` rows, including never. Every
//! sub-statement reads the statement's one snapshot, so none sees another's
//! writes to its tables; only the `RETURNING` rows pass between them.
//!
//! [`DmlCteProducerNode`] is one such item: its write, with the identity of
//! its declaration. Each reference to the item is a copy of the node, and the
//! copies are one write because they carry one identity.
//! [`StatementCompletionNode`] is the statement that holds the items: its
//! result is its first input, and every item is another input, so the write
//! is part of the statement whether or not anything still reads its rows
//! once the plan is optimized.

use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use datafusion_common::{DFSchemaRef, Result, internal_err};

use crate::Expr;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// One data-modifying item of a WITH list: its write (a [`LogicalPlan::Dml`]
/// or [`LogicalPlan::Merge`]) and the identity of its declaration. The node's
/// rows are the write's `RETURNING` rows.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DmlCteProducerNode {
    identity: usize,
    input: LogicalPlan,
}

impl PartialOrd for DmlCteProducerNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.identity
            .partial_cmp(&other.identity)
            .filter(|order| *order != Ordering::Equal || self == other)
    }
}

impl DmlCteProducerNode {
    /// The item declared at position `identity` of its statement's WITH
    /// list, writing `input`.
    pub fn try_new(identity: usize, input: LogicalPlan) -> Result<Self> {
        if !matches!(input, LogicalPlan::Dml(_) | LogicalPlan::Merge(_)) {
            return internal_err!("a data-modifying WITH item must be a write");
        }
        Ok(Self { identity, input })
    }

    /// The identity of the item's declaration.
    pub fn identity(&self) -> usize {
        self.identity
    }

    /// The item's write.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// Whether the write returns rows: whether the item can be read.
    pub fn has_returning(&self) -> bool {
        match &self.input {
            LogicalPlan::Dml(dml) => dml.returning_exprs.is_some(),
            LogicalPlan::Merge(merge) => merge.returning_exprs.is_some(),
            _ => false,
        }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl UserDefinedLogicalNodeCore for DmlCteProducerNode {
    fn name(&self) -> &str {
        "DmlCteProducer"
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

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "DmlCteProducer: {}", self.identity)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || inputs.len() != 1 {
            return internal_err!("a data-modifying WITH item keeps its one write");
        }
        Self::try_new(self.identity, inputs.remove(0))
    }
}

/// A statement whose WITH list holds data-modifying items: the statement's
/// result, then each item ([`DmlCteProducerNode`], under the name and
/// column names its declaration gives it) in the order the list declares
/// them. The node's rows are the result's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StatementCompletionNode {
    inputs: Vec<LogicalPlan>,
}

impl PartialOrd for StatementCompletionNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.inputs.partial_cmp(&other.inputs)
    }
}

impl StatementCompletionNode {
    /// The statement with result `result` holding the writes `first`, then
    /// `rest`.
    pub fn new(result: LogicalPlan, first: LogicalPlan, rest: Vec<LogicalPlan>) -> Self {
        let mut inputs = Vec::with_capacity(rest.len() + 2);
        inputs.push(result);
        inputs.push(first);
        inputs.extend(rest);
        Self { inputs }
    }

    pub fn try_new(result: LogicalPlan, effects: Vec<LogicalPlan>) -> Result<Self> {
        let mut effects = effects.into_iter();
        let Some(first) = effects.next() else {
            return internal_err!("a statement completion holds at least one write");
        };
        Ok(Self::new(result, first, effects.collect()))
    }

    /// The statement's own result.
    pub fn result(&self) -> &LogicalPlan {
        &self.inputs[0]
    }

    /// The data-modifying items the statement completes.
    pub fn effects(&self) -> &[LogicalPlan] {
        &self.inputs[1..]
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl UserDefinedLogicalNodeCore for StatementCompletionNode {
    fn name(&self) -> &str {
        "StatementCompletion"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.inputs.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        self.result().schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "StatementCompletion: effects={}",
            self.effects().len()
        )
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || inputs.len() != self.inputs.len() {
            return internal_err!(
                "a statement completion keeps its result and every write it holds"
            );
        }
        Ok(Self { inputs })
    }
}

/// The identity of the data-modifying WITH item `plan` is, when it is one.
pub fn dml_cte_identity(plan: &LogicalPlan) -> Option<usize> {
    let LogicalPlan::Extension(extension) = plan else {
        return None;
    };
    extension
        .node
        .as_any()
        .downcast_ref::<DmlCteProducerNode>()
        .map(DmlCteProducerNode::identity)
}
