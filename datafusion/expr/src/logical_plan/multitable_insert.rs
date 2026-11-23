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

//! Oracle's multitable INSERT (`INSERT ALL` / `INSERT FIRST`).
//!
//! Oracle evaluates the statement's query once and routes each of its rows
//! to the INTO clauses whose WHEN condition holds: every such clause under
//! `ALL`, the clauses of the first such WHEN under `FIRST`, the ELSE clauses
//! when none holds. Each sequence the INTO clauses draw is drawn once per
//! source row, whether or not a clause that draws it takes the row, and
//! every clause taking the row reads that one value.
//!
//! [`MultiTableInsertSource`] is the query's rows, with one column per
//! sequence drawn. Every INTO clause is an ordinary write
//! ([`LogicalPlan::Dml`]) whose rows are its VALUES over the source rows its
//! routing condition keeps, so the clause's target keeps its own column
//! mapping, defaults, triggers and constraints. Each write holds a copy of
//! the source; the copies are one evaluation, as the statement holds one
//! source. [`MultiTableInsertNode`] is the statement: its writes, in the
//! order the statement declares them, whose row counts it sums.

use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err};

use crate::Expr;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};

/// Which INTO clauses a source row reaches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Hash)]
pub enum MultiTableInsertMode {
    /// Every clause whose WHEN holds, or every clause when there is no WHEN.
    All,
    /// The clauses of the first WHEN that holds, else the ELSE clauses.
    First,
}

impl fmt::Display for MultiTableInsertMode {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All => write!(formatter, "ALL"),
            Self::First => write!(formatter, "FIRST"),
        }
    }
}

/// The rows of a multitable INSERT's query, evaluated once for the whole
/// statement however many INTO clauses read them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MultiTableInsertSource {
    input: LogicalPlan,
}

impl PartialOrd for MultiTableInsertSource {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.input.partial_cmp(&other.input)
    }
}

impl MultiTableInsertSource {
    pub fn new(input: LogicalPlan) -> Self {
        Self { input }
    }

    /// The query's rows.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The source `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&MultiTableInsertSource> {
        let LogicalPlan::Extension(extension) = plan else {
            return None;
        };
        extension
            .node
            .as_any()
            .downcast_ref::<MultiTableInsertSource>()
    }
}

impl UserDefinedLogicalNodeCore for MultiTableInsertSource {
    fn name(&self) -> &str {
        "MultiTableInsertSource"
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
        write!(formatter, "MultiTableInsertSource")
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || inputs.len() != 1 {
            return internal_err!("a multitable INSERT source keeps its one query");
        }
        Ok(Self::new(inputs.remove(0)))
    }
}

/// A multitable INSERT: one write per INTO clause, in the order the statement
/// declares them, each reading the statement's one
/// [`MultiTableInsertSource`]. The statement's row count is the sum of its
/// writes'.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MultiTableInsertNode {
    targets: Vec<LogicalPlan>,
    mode: MultiTableInsertMode,
    /// The count-only schema every write shape produces.
    schema: DFSchemaRef,
}

impl Hash for MultiTableInsertNode {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.mode.hash(state);
        self.targets.hash(state);
    }
}

impl PartialOrd for MultiTableInsertNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.mode.partial_cmp(&other.mode) {
            Some(Ordering::Equal) => self.targets.partial_cmp(&other.targets),
            ordering => ordering,
        }
    }
}

impl MultiTableInsertNode {
    /// The statement writing `targets`, one write per INTO clause. A target
    /// that is no write is a planning defect, refused here rather than
    /// surfacing later as a mutation that writes nothing.
    pub fn try_new(mode: MultiTableInsertMode, targets: Vec<LogicalPlan>) -> Result<Self> {
        if targets.is_empty() {
            return internal_err!("a multitable INSERT holds at least one write");
        }
        if let Some(unexpected) = targets
            .iter()
            .find(|target| !matches!(target, LogicalPlan::Dml(_)))
        {
            return internal_err!(
                "a multitable INSERT target is {}, not a write",
                unexpected.display()
            );
        }
        Ok(Self {
            targets,
            mode,
            schema: Arc::new(DFSchema::empty()),
        })
    }

    pub fn mode(&self) -> MultiTableInsertMode {
        self.mode
    }

    /// The writes, one per INTO clause, in declaration order.
    pub fn targets(&self) -> &[LogicalPlan] {
        &self.targets
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl UserDefinedLogicalNodeCore for MultiTableInsertNode {
    fn name(&self) -> &str {
        "MultiTableInsert"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.targets.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    /// The routing conditions and the values live in the writes, where the
    /// optimizer reaches them.
    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(
            formatter,
            "MultiTableInsert: {} targets={}",
            self.mode,
            self.targets.len()
        )
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !expressions.is_empty() || inputs.len() != self.targets.len() {
            return internal_err!("a multitable INSERT keeps every write it holds");
        }
        Ok(Self {
            targets: inputs,
            mode: self.mode,
            schema: Arc::clone(&self.schema),
        })
    }
}
