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

//! An `INSERT`, `UPDATE`, `DELETE` or `MERGE` bound as its statement wrote
//! it, to be printed back as SQL.
//!
//! Execution planning turns a write into the rows it writes: the target's
//! defaults fill the columns an `INSERT` leaves out and replace a `DEFAULT`,
//! a multi-column assignment becomes one value per column, the `FROM` or
//! `USING` relations become joins carrying the target's junk columns, and a
//! write through an automatically updatable view is retargeted onto its base
//! relation. None of that can be printed back as the statement. A provider
//! that plans definitions to print them
//! (`ContextProvider::plans_definitions_as_written`) gets a [`WrittenDml`]
//! instead, PostgreSQL's analyzed `Query` of a write: every relation, column,
//! routine, operator, type and collation it names is bound, and its clauses
//! are kept as the statement wrote them. A rewrite rule's actions and a
//! routine's `BEGIN ATOMIC` body are stored this way.
//!
//! The node is for reading. Nothing executes it: it fails the checks a plan
//! must pass to be optimized or executed.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use datafusion_common::{DFSchema, DFSchemaRef, Result, internal_err};

use crate::logical_plan::{
    Extension, InvariantLevel, LogicalPlan, UserDefinedLogicalNodeCore,
};
use crate::{Expr, ExprSchemable, ScalarUDF};

/// Which write a [`WrittenDml`] is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum WrittenDmlOp {
    Insert,
    Update,
    Delete,
    /// A `MERGE`, whose clauses are [`WrittenDml::merge`].
    Merge,
}

/// A value an `INSERT`'s `VALUES` row or an assignment writes: an
/// expression, or `DEFAULT`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenValue {
    Expr(Expr),
    Default,
}

/// The rows an `INSERT` writes, as it wrote them.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenSource {
    /// `VALUES` rows, each with one value per target column.
    Values(Vec<Vec<WrittenValue>>),
    /// A query, planned as written.
    Query(LogicalPlan),
    /// `DEFAULT VALUES`.
    DefaultValues,
}

/// One assignment of an `UPDATE`'s or an `ON CONFLICT DO UPDATE`'s `SET`
/// list, as it wrote it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenAssignment {
    /// `column = value`.
    Column { column: String, value: WrittenValue },
    /// `(column, ...) = (query)`: one query whose one row gives each column
    /// its value, in order.
    Row { columns: Vec<String>, query: LogicalPlan },
}

/// What an `ON CONFLICT` clause infers its arbiter from.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenConflictTarget {
    /// No conflict target: any unique constraint.
    Any,
    /// `(column, ...)`, and the `WHERE` predicate of a partial index, bound
    /// over the target's row.
    Columns {
        columns: Vec<String>,
        predicate: Option<Expr>,
    },
    /// `ON CONSTRAINT name`.
    Constraint(String),
}

/// What an `ON CONFLICT` clause does with a conflicting row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenConflictAction {
    Nothing,
    /// `DO UPDATE SET ... [WHERE ...]`, bound over the conflict's scope.
    Update {
        assignments: Vec<WrittenAssignment>,
        filter: Option<Expr>,
    },
}

/// An `INSERT`'s `ON CONFLICT` clause.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WrittenConflict {
    pub target: WrittenConflictTarget,
    pub action: WrittenConflictAction,
    /// The row the `INSERT` proposed, read under `excluded`: a scan of the
    /// target under that name.
    pub excluded: LogicalPlan,
    /// What the `DO UPDATE` assignments and filter are bound over: the
    /// target's row, then `excluded`, then the rule rows of a rule action.
    pub scope: DFSchemaRef,
}

/// An `INSERT`'s `OVERRIDING` clause.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WrittenOverriding {
    SystemValue,
    UserValue,
}

/// The rows a `MERGE` clause acts on. `WHEN NOT MATCHED` is
/// `WHEN NOT MATCHED BY TARGET`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum WrittenMergeKind {
    Matched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

/// What a `MERGE` clause does with a row.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum WrittenMergeAction {
    /// `UPDATE SET ...`, bound over the target's row and the source's.
    Update(Vec<WrittenAssignment>),
    Delete,
    /// `INSERT (column, ...) [OVERRIDING ...] VALUES (...)`: the target
    /// columns its values are written to (the target's leading columns when
    /// it names none) and its values, bound over the source's row; `None`
    /// for `DEFAULT VALUES`.
    Insert {
        columns: Vec<String>,
        overriding: Option<WrittenOverriding>,
        values: Option<Vec<WrittenValue>>,
    },
    /// `DO NOTHING`.
    Nothing,
}

/// One `WHEN ... [AND condition] THEN ...` clause of a `MERGE`. A clause
/// acting on rows the source does not match reads the source's row alone.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WrittenMergeClause {
    pub kind: WrittenMergeKind,
    pub predicate: Option<Expr>,
    pub action: WrittenMergeAction,
}

/// What a `MERGE` writes besides the parts every write has: its clauses, in
/// the order it wrote them. Its source is the write's one relation and its
/// join condition the write's filter.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WrittenMerge {
    pub clauses: Vec<WrittenMergeClause>,
    /// The function `merge_action()` resolves to, through which the
    /// `RETURNING` list reads the action a row took; `None` when nothing
    /// resolves that name.
    pub action_function: Option<Arc<ScalarUDF>>,
}

impl WrittenMerge {
    /// The queries of the clauses' `SET` lists, in clause order.
    fn assignment_queries(&self) -> impl Iterator<Item = &LogicalPlan> {
        self.clauses
            .iter()
            .filter_map(|clause| match &clause.action {
                WrittenMergeAction::Update(assignments) => Some(assignments),
                _ => None,
            })
            .flat_map(|assignments| WrittenDml::assignment_queries(assignments))
    }

    /// Each clause's condition, then its `SET` list's or `VALUES` list's
    /// values, clause by clause.
    fn expressions(&self, into: &mut Vec<Expr>) {
        for clause in &self.clauses {
            into.extend(clause.predicate.iter().cloned());
            match &clause.action {
                WrittenMergeAction::Update(assignments) => {
                    assignment_expressions(assignments, into);
                }
                WrittenMergeAction::Insert {
                    values: Some(values),
                    ..
                } => value_expressions(values.iter(), into),
                WrittenMergeAction::Insert { values: None, .. }
                | WrittenMergeAction::Delete
                | WrittenMergeAction::Nothing => {}
            }
        }
    }

    /// The clauses rebuilt from `parts`, each `SET` list's queries from
    /// `queries`, clause by clause.
    fn rebuilt(&self, parts: &mut Parts, queries: Vec<Vec<LogicalPlan>>) -> Result<Self> {
        let mut queries = queries.into_iter();
        let mut clauses = Vec::with_capacity(self.clauses.len());
        for clause in &self.clauses {
            let predicate = parts.optional_expr(clause.predicate.as_ref())?;
            let action = match &clause.action {
                WrittenMergeAction::Update(assignments) => {
                    let values = parts.assignment_values(assignments)?;
                    let Some(clause_queries) = queries.next() else {
                        return internal_err!("a written MERGE clause lost its queries");
                    };
                    WrittenMergeAction::Update(rebuilt_assignments(
                        assignments,
                        values,
                        clause_queries,
                    )?)
                }
                WrittenMergeAction::Insert {
                    columns,
                    overriding,
                    values,
                } => WrittenMergeAction::Insert {
                    columns: columns.clone(),
                    overriding: *overriding,
                    values: values
                        .as_ref()
                        .map(|values| {
                            values
                                .iter()
                                .map(|value| parts.value(value))
                                .collect::<Result<Vec<_>>>()
                        })
                        .transpose()?,
                },
                WrittenMergeAction::Delete => WrittenMergeAction::Delete,
                WrittenMergeAction::Nothing => WrittenMergeAction::Nothing,
            };
            clauses.push(WrittenMergeClause {
                kind: clause.kind,
                predicate,
                action,
            });
        }
        Ok(Self {
            clauses,
            action_function: self.action_function.clone(),
        })
    }

    /// Each `SET` list's queries taken from `parts`, clause by clause.
    fn queries(&self, parts: &mut Parts) -> Result<Vec<Vec<LogicalPlan>>> {
        self.clauses
            .iter()
            .filter_map(|clause| match &clause.action {
                WrittenMergeAction::Update(assignments) => Some(assignments),
                _ => None,
            })
            .map(|assignments| parts.assignment_queries(assignments))
            .collect()
    }
}

/// A write bound as its statement wrote it. See the module documentation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WrittenDml {
    pub op: WrittenDmlOp,
    /// The relation the statement writes: a scan of it by its catalog key,
    /// under the alias the statement gives it.
    pub target: LogicalPlan,
    /// An `UPDATE`'s `FROM` or a `DELETE`'s `USING` items, or a `MERGE`'s
    /// source, each planned as a `FROM` item is planned as written.
    pub relations: Vec<LogicalPlan>,
    /// A rewrite rule's `NEW` and `OLD` when the write is one of its
    /// actions: a leaf whose columns, qualified `new` and `old`, are the
    /// rows of the statement that fires the rule.
    pub rule_rows: Option<LogicalPlan>,
    /// What the assignments, the filter and the `RETURNING` list are bound
    /// over: the target's row, then the rows of `relations`, then the rule
    /// rows.
    pub scope: DFSchemaRef,
    /// An `INSERT`'s target columns, in the order its rows give them values:
    /// its column list, or the target's leading columns when it writes none.
    /// Empty for `DEFAULT VALUES` and for the other writes.
    pub columns: Vec<String>,
    pub overriding: Option<WrittenOverriding>,
    /// An `INSERT`'s rows; `None` for the other writes. `VALUES` rows are
    /// bound over the rule rows, or over no relation.
    pub source: Option<WrittenSource>,
    /// An `UPDATE`'s `SET` list.
    pub assignments: Vec<WrittenAssignment>,
    /// An `UPDATE`'s or `DELETE`'s `WHERE` condition, or a `MERGE`'s join
    /// condition.
    pub filter: Option<Expr>,
    pub on_conflict: Option<WrittenConflict>,
    /// A `MERGE`'s clauses ([`Self::with_merge`]); `None` for the other
    /// writes.
    pub merge: Option<WrittenMerge>,
    /// The `RETURNING` list, each entry under its output name.
    pub returning: Vec<Expr>,
    schema: DFSchemaRef,
}

impl PartialOrd for WrittenDml {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self == other).then_some(Ordering::Equal)
    }
}

impl WrittenDml {
    /// The write with `returning` as its `RETURNING` list, whose entries
    /// give the node its output columns.
    #[expect(
        clippy::too_many_arguments,
        reason = "each clause of a written statement is a field of its own"
    )]
    pub fn try_new(
        op: WrittenDmlOp,
        target: LogicalPlan,
        relations: Vec<LogicalPlan>,
        rule_rows: Option<LogicalPlan>,
        scope: DFSchemaRef,
        columns: Vec<String>,
        overriding: Option<WrittenOverriding>,
        source: Option<WrittenSource>,
        assignments: Vec<WrittenAssignment>,
        filter: Option<Expr>,
        on_conflict: Option<WrittenConflict>,
        returning: Vec<Expr>,
    ) -> Result<Self> {
        if (op == WrittenDmlOp::Insert) != source.is_some() {
            return internal_err!("only an INSERT writes a source of rows");
        }
        if on_conflict.is_some() && op != WrittenDmlOp::Insert {
            return internal_err!("only an INSERT has an ON CONFLICT clause");
        }
        // A list may name several of its columns alike, as every expression
        // without a name of its own is; the node's schema names each once.
        let mut named: HashMap<String, usize> = HashMap::new();
        let fields = returning
            .iter()
            .map(|expr| {
                let (qualifier, field) = expr.to_field(scope.as_ref())?;
                let repeats = named.entry(field.name().clone()).or_default();
                let field = match *repeats {
                    0 => field,
                    repeat => {
                        let name = format!("{}:{repeat}", field.name());
                        Arc::new(field.as_ref().clone().with_name(name))
                    }
                };
                *repeats += 1;
                Ok((qualifier, field))
            })
            .collect::<Result<Vec<_>>>()?;
        let schema = Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?);
        Ok(Self {
            op,
            target,
            relations,
            rule_rows,
            scope,
            columns,
            overriding,
            source,
            assignments,
            filter,
            on_conflict,
            merge: None,
            returning,
            schema,
        })
    }

    /// This `MERGE` with its clauses `merge`.
    pub fn with_merge(mut self, merge: WrittenMerge) -> Result<Self> {
        if self.op != WrittenDmlOp::Merge {
            return internal_err!("only a MERGE has MERGE clauses");
        }
        if self.relations.len() != 1 {
            return internal_err!("a written MERGE reads exactly one source");
        }
        self.merge = Some(merge);
        Ok(self)
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The written write `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&Self> {
        match plan {
            LogicalPlan::Extension(extension) => {
                extension.node.as_any().downcast_ref::<Self>()
            }
            _ => None,
        }
    }

    fn assignment_queries(assignments: &[WrittenAssignment]) -> impl Iterator<Item = &LogicalPlan> {
        assignments.iter().filter_map(|assignment| match assignment {
            WrittenAssignment::Row { query, .. } => Some(query),
            WrittenAssignment::Column { .. } => None,
        })
    }

    fn conflict_assignments(&self) -> &[WrittenAssignment] {
        match &self.on_conflict {
            Some(WrittenConflict {
                action: WrittenConflictAction::Update { assignments, .. },
                ..
            }) => assignments,
            _ => &[],
        }
    }
}

fn value_expressions<'v>(
    values: impl Iterator<Item = &'v WrittenValue>,
    into: &mut Vec<Expr>,
) {
    for value in values {
        if let WrittenValue::Expr(expr) = value {
            into.push(expr.clone());
        }
    }
}

fn assignment_expressions(assignments: &[WrittenAssignment], into: &mut Vec<Expr>) {
    value_expressions(
        assignments.iter().filter_map(|assignment| match assignment {
            WrittenAssignment::Column { value, .. } => Some(value),
            WrittenAssignment::Row { .. } => None,
        }),
        into,
    );
}

/// The parts of a node being rebuilt, handed out in the order
/// [`UserDefinedLogicalNodeCore::inputs`] and
/// [`UserDefinedLogicalNodeCore::expressions`] list them.
struct Parts {
    expressions: std::vec::IntoIter<Expr>,
    inputs: std::vec::IntoIter<LogicalPlan>,
}

impl Parts {
    fn expr(&mut self) -> Result<Expr> {
        match self.expressions.next() {
            Some(expr) => Ok(expr),
            None => internal_err!("a written write was rebuilt with too few expressions"),
        }
    }

    fn input(&mut self) -> Result<LogicalPlan> {
        match self.inputs.next() {
            Some(input) => Ok(input),
            None => internal_err!("a written write was rebuilt with too few inputs"),
        }
    }

    fn value(&mut self, value: &WrittenValue) -> Result<WrittenValue> {
        Ok(match value {
            WrittenValue::Expr(_) => WrittenValue::Expr(self.expr()?),
            WrittenValue::Default => WrittenValue::Default,
        })
    }

    fn optional_expr(&mut self, expr: Option<&Expr>) -> Result<Option<Expr>> {
        expr.map(|_| self.expr()).transpose()
    }

    fn assignment_values(
        &mut self,
        assignments: &[WrittenAssignment],
    ) -> Result<Vec<WrittenValue>> {
        assignments
            .iter()
            .filter_map(|assignment| match assignment {
                WrittenAssignment::Column { value, .. } => Some(value),
                WrittenAssignment::Row { .. } => None,
            })
            .map(|value| self.value(value))
            .collect()
    }

    fn assignment_queries(&mut self, assignments: &[WrittenAssignment]) -> Result<Vec<LogicalPlan>> {
        WrittenDml::assignment_queries(assignments)
            .map(|_| self.input())
            .collect()
    }
}

/// `assignments` with the values `values` and the queries `queries`, each
/// in the order the assignments hold them.
fn rebuilt_assignments(
    assignments: &[WrittenAssignment],
    values: Vec<WrittenValue>,
    queries: Vec<LogicalPlan>,
) -> Result<Vec<WrittenAssignment>> {
    let mut values = values.into_iter();
    let mut queries = queries.into_iter();
    assignments
        .iter()
        .map(|assignment| match assignment {
            WrittenAssignment::Column { column, .. } => match values.next() {
                Some(value) => Ok(WrittenAssignment::Column {
                    column: column.clone(),
                    value,
                }),
                None => internal_err!("a written assignment lost its value"),
            },
            WrittenAssignment::Row { columns, .. } => match queries.next() {
                Some(query) => Ok(WrittenAssignment::Row {
                    columns: columns.clone(),
                    query,
                }),
                None => internal_err!("a written assignment lost its query"),
            },
        })
        .collect()
}

impl UserDefinedLogicalNodeCore for WrittenDml {
    fn name(&self) -> &str {
        "WrittenDml"
    }

    /// The target, the `FROM`/`USING` items, the rule rows, the source
    /// query, the queries of the `SET` list, `excluded` and the queries of
    /// the `DO UPDATE` list, then the queries of the `MERGE` clauses' `SET`
    /// lists.
    fn inputs(&self) -> Vec<&LogicalPlan> {
        let mut inputs = vec![&self.target];
        inputs.extend(&self.relations);
        inputs.extend(&self.rule_rows);
        if let Some(WrittenSource::Query(query)) = &self.source {
            inputs.push(query);
        }
        inputs.extend(Self::assignment_queries(&self.assignments));
        if let Some(conflict) = &self.on_conflict {
            inputs.push(&conflict.excluded);
            inputs.extend(Self::assignment_queries(self.conflict_assignments()));
        }
        if let Some(merge) = &self.merge {
            inputs.extend(merge.assignment_queries());
        }
        inputs
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    /// Nothing executes a written write.
    fn check_invariants(&self, check: InvariantLevel) -> Result<()> {
        match check {
            InvariantLevel::Always => Ok(()),
            InvariantLevel::Executable => internal_err!(
                "a write planned as written is printed as SQL; it is never optimized or executed"
            ),
        }
    }

    /// The `VALUES` rows' values, the `SET` list's values, the filter, the
    /// conflict target's predicate, the `DO UPDATE` list's values and its
    /// filter, the `MERGE` clauses' conditions and values, then the
    /// `RETURNING` list.
    fn expressions(&self) -> Vec<Expr> {
        let mut expressions = Vec::new();
        if let Some(WrittenSource::Values(rows)) = &self.source {
            value_expressions(rows.iter().flatten(), &mut expressions);
        }
        assignment_expressions(&self.assignments, &mut expressions);
        expressions.extend(self.filter.iter().cloned());
        if let Some(conflict) = &self.on_conflict {
            if let WrittenConflictTarget::Columns {
                predicate: Some(predicate),
                ..
            } = &conflict.target
            {
                expressions.push(predicate.clone());
            }
            if let WrittenConflictAction::Update {
                assignments,
                filter,
            } = &conflict.action
            {
                assignment_expressions(assignments, &mut expressions);
                expressions.extend(filter.iter().cloned());
            }
        }
        if let Some(merge) = &self.merge {
            merge.expressions(&mut expressions);
        }
        expressions.extend(self.returning.iter().cloned());
        expressions
    }

    fn fmt_for_explain(&self, formatter: &mut fmt::Formatter) -> fmt::Result {
        write!(formatter, "WrittenDml: {:?}", self.op)
    }

    fn with_exprs_and_inputs(
        &self,
        expressions: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let mut parts = Parts {
            expressions: expressions.into_iter(),
            inputs: inputs.into_iter(),
        };
        let target = parts.input()?;
        let relations = self
            .relations
            .iter()
            .map(|_| parts.input())
            .collect::<Result<Vec<_>>>()?;
        let rule_rows = self.rule_rows.as_ref().map(|_| parts.input()).transpose()?;
        let source_query = match &self.source {
            Some(WrittenSource::Query(_)) => Some(parts.input()?),
            _ => None,
        };
        let assignment_queries = parts.assignment_queries(&self.assignments)?;
        let (excluded, conflict_queries) = match &self.on_conflict {
            Some(_) => (
                Some(parts.input()?),
                parts.assignment_queries(self.conflict_assignments())?,
            ),
            None => (None, Vec::new()),
        };
        let merge_queries = self
            .merge
            .as_ref()
            .map(|merge| merge.queries(&mut parts))
            .transpose()?;
        let source = match &self.source {
            Some(WrittenSource::Values(rows)) => Some(WrittenSource::Values(
                rows.iter()
                    .map(|row| {
                        row.iter()
                            .map(|value| parts.value(value))
                            .collect::<Result<Vec<_>>>()
                    })
                    .collect::<Result<Vec<_>>>()?,
            )),
            Some(WrittenSource::Query(_)) => match source_query {
                Some(query) => Some(WrittenSource::Query(query)),
                None => return internal_err!("a written INSERT lost its source query"),
            },
            Some(WrittenSource::DefaultValues) => Some(WrittenSource::DefaultValues),
            None => None,
        };
        let assignment_values = parts.assignment_values(&self.assignments)?;
        let assignments =
            rebuilt_assignments(&self.assignments, assignment_values, assignment_queries)?;
        let filter = parts.optional_expr(self.filter.as_ref())?;
        let on_conflict = match (&self.on_conflict, excluded) {
            (Some(conflict), Some(excluded)) => {
                let target = match &conflict.target {
                    WrittenConflictTarget::Columns { columns, predicate } => {
                        WrittenConflictTarget::Columns {
                            columns: columns.clone(),
                            predicate: parts.optional_expr(predicate.as_ref())?,
                        }
                    }
                    other => other.clone(),
                };
                let action = match &conflict.action {
                    WrittenConflictAction::Nothing => WrittenConflictAction::Nothing,
                    WrittenConflictAction::Update {
                        assignments,
                        filter,
                    } => {
                        let values = parts.assignment_values(assignments)?;
                        WrittenConflictAction::Update {
                            assignments: rebuilt_assignments(
                                assignments,
                                values,
                                conflict_queries,
                            )?,
                            filter: parts.optional_expr(filter.as_ref())?,
                        }
                    }
                };
                Some(WrittenConflict {
                    target,
                    action,
                    excluded,
                    scope: Arc::clone(&conflict.scope),
                })
            }
            (None, None) => None,
            _ => return internal_err!("a written INSERT lost its ON CONFLICT clause"),
        };
        let merge = match (&self.merge, merge_queries) {
            (Some(merge), Some(queries)) => Some(merge.rebuilt(&mut parts, queries)?),
            (None, None) => None,
            _ => return internal_err!("a written MERGE lost its clauses"),
        };
        let returning = self
            .returning
            .iter()
            .map(|_| parts.expr())
            .collect::<Result<Vec<_>>>()?;
        if parts.expressions.next().is_some() || parts.inputs.next().is_some() {
            return internal_err!("a written write was rebuilt with too many parts");
        }
        let rebuilt = Self::try_new(
            self.op,
            target,
            relations,
            rule_rows,
            Arc::clone(&self.scope),
            self.columns.clone(),
            self.overriding,
            source,
            assignments,
            filter,
            on_conflict,
            returning,
        )?;
        match merge {
            Some(merge) => rebuilt.with_merge(merge),
            None => Ok(rebuilt),
        }
    }
}
