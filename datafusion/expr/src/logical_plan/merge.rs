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

use std::cmp::Ordering;
use std::fmt::{self, Debug, Display, Formatter};
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use crate::logical_plan::dml::{
    DmlCheckOption, ReturningContext, TargetSelectRights, make_count_schema,
};
use crate::logical_plan::{Join, Projection};
use crate::{Expr, LogicalPlan, lit};
use datafusion_common::{
    DFSchema, DFSchemaRef, JoinConstraint, JoinType, NullEquality, Result, ScalarValue,
    TableReference,
};

/// The column that is TRUE in every row of a MERGE's source. The join of the
/// target and the source holds NULL there in a target row that no source row
/// matches: a column of the source itself can be NULL in a row that is there.
pub const MERGE_SOURCE_PRESENT_COLUMN: &str = "__merge_source_present";

/// The column that is TRUE in every row of a MERGE's target, for a target
/// whose rows are not stored: a view that INSTEAD OF triggers write. A stored
/// row is told by its identity.
pub const MERGE_TARGET_PRESENT_COLUMN: &str = "__merge_target_present";

/// MERGE logical plan node.
///
/// A MERGE is planned as PostgreSQL plans it (`transform_MERGE_to_join`): its
/// input is an ordinary join of the target with the source, and the arms act on
/// the rows of the join.
#[derive(Clone)]
pub struct Merge {
    /// Target table (base name, without aliases).
    pub target_table: TableReference,
    /// The target's rows joined with the source's on `on`. The join keeps the
    /// rows of a side without a match where an arm acts on them
    /// ([`Self::join_type`]). Its first `target_width` columns are the
    /// target's, and the others the source's.
    pub input: Arc<LogicalPlan>,
    /// How many columns of `input` are the target's.
    pub target_width: usize,
    /// The condition `input` joins the two sides on. The rows of `input`
    /// satisfy it already; a target row that another transaction changed
    /// after `input` read it is held against it again.
    pub on: Expr,
    /// Merge clauses, in order.
    pub clauses: Vec<MergeClause>,
    /// Columns requested by a RETURNING clause.
    pub returning_columns: Option<Vec<String>>,
    /// Expressions evaluated over the applied MERGE row image.
    pub returning_exprs: Option<Vec<Expr>>,
    /// Explicit evaluation-row semantics for RETURNING.
    pub returning_context: Option<ReturningContext>,
    /// Output schema (a count column without RETURNING).
    pub output_schema: DFSchemaRef,
    /// Whether the statement reads the target's rows: its ON condition, an
    /// arm's condition or assignment, or its RETURNING list names a target
    /// column, or an arm does nothing.
    pub target_select_rights: TargetSelectRights,
    /// Authored caller-visible target reads, consumed by authorization before
    /// executable lowering substitutes or prunes their expressions.
    pub target_read_columns: Option<Vec<String>>,
    /// The conditions the check options of the views the statement writes
    /// through hold every row an INSERT or UPDATE arm writes to, the
    /// innermost view's first.
    pub check_options: Vec<DmlCheckOption>,
}

/// `rows` with one more column, `name`, that is TRUE in each of them.
pub fn marked_present(rows: LogicalPlan, name: &str) -> Result<LogicalPlan> {
    let mut columns = rows
        .schema()
        .columns()
        .into_iter()
        .map(Expr::Column)
        .collect::<Vec<_>>();
    columns.push(lit(true).alias(name));
    Projection::try_new(columns, Arc::new(rows)).map(LogicalPlan::Projection)
}

/// Whether `projection` is one [`marked_present`] made: it passes on the
/// columns of its input and computes nothing the statement wrote.
pub fn marks_presence(projection: &Projection) -> bool {
    let Some((Expr::Alias(mark), columns)) = projection.expr.split_last() else {
        return false;
    };
    mark.relation.is_none()
        && [MERGE_SOURCE_PRESENT_COLUMN, MERGE_TARGET_PRESENT_COLUMN]
            .contains(&mark.name.as_str())
        && matches!(
            mark.expr.as_ref(),
            Expr::Literal(ScalarValue::Boolean(Some(true)), _)
        )
        && columns
            .iter()
            .all(|column| matches!(column, Expr::Column(_)))
}

impl Merge {
    /// The MERGE of the rows of `source` into `target`, joined on `on`.
    pub fn try_new(
        target_table: TableReference,
        target: Arc<LogicalPlan>,
        source: Arc<LogicalPlan>,
        on: Expr,
        clauses: Vec<MergeClause>,
        target_select_rights: TargetSelectRights,
    ) -> Result<Self> {
        let join_type = Self::join_type(&clauses);
        let source = match join_type {
            JoinType::Left | JoinType::Full => Arc::new(marked_present(
                Arc::unwrap_or_clone(source),
                MERGE_SOURCE_PRESENT_COLUMN,
            )?),
            _ => source,
        };
        let target_width = target.schema().fields().len();
        let input = LogicalPlan::Join(Join::try_new(
            target,
            source,
            Vec::new(),
            Some(on.clone()),
            join_type,
            JoinConstraint::On,
            NullEquality::NullEqualsNothing,
        )?);
        Ok(Self {
            target_table,
            input: Arc::new(input),
            target_width,
            on,
            clauses,
            returning_columns: None,
            returning_exprs: None,
            returning_context: None,
            output_schema: make_count_schema(),
            target_select_rights,
            target_read_columns: None,
            check_options: Vec::new(),
        })
    }

    /// The join, of the target on its left with the source on its right, whose
    /// rows are those that `clauses` act on: the pairs, the source rows that
    /// no target row matches for a NOT MATCHED [BY TARGET] arm, and the target
    /// rows that no source row matches for a NOT MATCHED BY SOURCE arm.
    pub fn join_type(clauses: &[MergeClause]) -> JoinType {
        let keeps_target = clauses
            .iter()
            .any(|clause| clause.clause_kind == MergeClauseKind::NotMatchedBySource);
        let keeps_source = clauses.iter().any(|clause| {
            matches!(
                clause.clause_kind,
                MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget
            )
        });
        match (keeps_target, keeps_source) {
            (false, false) => JoinType::Inner,
            (true, false) => JoinType::Left,
            (false, true) => JoinType::Right,
            (true, true) => JoinType::Full,
        }
    }

    /// The target and the source as the statement names them; `None` once a
    /// rewrite has put another plan in the place of their join.
    pub fn sides(&self) -> Option<(&LogicalPlan, &LogicalPlan)> {
        fn unmarked(side: &LogicalPlan) -> &LogicalPlan {
            match side {
                LogicalPlan::Projection(rows) if marks_presence(rows) => &rows.input,
                side => side,
            }
        }
        match self.input.as_ref() {
            LogicalPlan::Join(join)
                if join.left.schema().fields().len() == self.target_width =>
            {
                Some((unmarked(&join.left), unmarked(&join.right)))
            }
            _ => None,
        }
    }

    /// The positions in `input` of the target's columns.
    pub fn target_columns(&self) -> Vec<usize> {
        self.columns_beside(0..self.target_width, MERGE_TARGET_PRESENT_COLUMN)
    }

    /// The positions in `input` of the source's columns, and of what a rewrite
    /// computes beside them for the arms to read.
    pub fn source_columns(&self) -> Vec<usize> {
        self.columns_beside(
            self.target_width..self.input.schema().fields().len(),
            MERGE_SOURCE_PRESENT_COLUMN,
        )
    }

    /// The position in `input` of the column that marks a side's rows, `mark`:
    /// [`MERGE_SOURCE_PRESENT_COLUMN`] or [`MERGE_TARGET_PRESENT_COLUMN`].
    pub fn presence_column(&self, mark: &str) -> Option<usize> {
        self.input
            .schema()
            .iter()
            .position(|(relation, field)| relation.is_none() && field.name() == mark)
    }

    /// The target's columns as the arms read them.
    pub fn target_schema(&self) -> Result<DFSchema> {
        self.schema_of(&self.target_columns())
    }

    /// The columns of [`Self::source_columns`] as the arms read them.
    pub fn source_schema(&self) -> Result<DFSchema> {
        self.schema_of(&self.source_columns())
    }

    fn columns_beside(&self, side: std::ops::Range<usize>, mark: &str) -> Vec<usize> {
        let mark = self.presence_column(mark);
        side.filter(|position| Some(*position) != mark).collect()
    }

    fn schema_of(&self, positions: &[usize]) -> Result<DFSchema> {
        let schema = self.input.schema();
        let fields = positions
            .iter()
            .map(|position| {
                let (relation, field) = schema.qualified_field(*position);
                (relation.cloned(), Arc::clone(field))
            })
            .collect();
        DFSchema::new_with_metadata(fields, schema.metadata().clone())
    }

    /// Attach a fully lowered, parser-independent RETURNING projection.
    pub fn with_returning(
        mut self,
        columns: Vec<String>,
        exprs: Option<Vec<Expr>>,
        context: ReturningContext,
        output_schema: DFSchemaRef,
    ) -> Self {
        self.returning_columns = Some(columns);
        self.returning_exprs = exprs;
        self.returning_context = Some(context);
        self.output_schema = output_schema;
        self
    }
}

impl Debug for Merge {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Merge")
            .field("target_table", &self.target_table)
            .field("input", &self.input)
            .field("target_width", &self.target_width)
            .field("on", &self.on)
            .field("clauses", &self.clauses)
            .field("returning_columns", &self.returning_columns)
            .field("returning_exprs", &self.returning_exprs)
            .field("returning_context", &self.returning_context)
            .field("output_schema", &self.output_schema)
            .field("target_select_rights", &self.target_select_rights)
            .field("target_read_columns", &self.target_read_columns)
            .field("check_options", &self.check_options)
            .finish()
    }
}

impl PartialEq for Merge {
    fn eq(&self, other: &Self) -> bool {
        self.target_table == other.target_table
            && self.input == other.input
            && self.target_width == other.target_width
            && self.on == other.on
            && self.clauses == other.clauses
            && self.returning_columns == other.returning_columns
            && self.returning_exprs == other.returning_exprs
            && self.returning_context == other.returning_context
            && self.output_schema == other.output_schema
            && self.target_select_rights == other.target_select_rights
            && self.target_read_columns == other.target_read_columns
            && self.check_options == other.check_options
    }
}

impl Eq for Merge {}

impl Hash for Merge {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.target_table.hash(state);
        self.input.hash(state);
        self.target_width.hash(state);
        self.on.hash(state);
        self.clauses.hash(state);
        self.returning_columns.hash(state);
        self.returning_exprs.hash(state);
        self.returning_context.hash(state);
        self.output_schema.hash(state);
        self.target_select_rights.hash(state);
        self.target_read_columns.hash(state);
        self.check_options.hash(state);
    }
}

// Manual implementation needed because of `output_schema` field.
// Comparison excludes this field.
impl PartialOrd for Merge {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.target_table.partial_cmp(&other.target_table) {
            Some(Ordering::Equal) => match self.input.partial_cmp(&other.input) {
                Some(Ordering::Equal) => match self.on.partial_cmp(&other.on) {
                    Some(Ordering::Equal) => self.clauses.partial_cmp(&other.clauses),
                    cmp => cmp,
                },
                cmp => cmp,
            },
            cmp => cmp,
        }
        // TODO (https://github.com/apache/datafusion/issues/17477) avoid recomparing all fields
        .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct MergeClause {
    pub clause_kind: MergeClauseKind,
    pub predicate: Option<Expr>,
    pub action: MergeAction,
}

/// The row-presence condition for a MERGE arm.
///
/// This is a logical property of the arm, not parser state. It deliberately
/// lives in `datafusion-expr` so MERGE plans do not retain SQL AST types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MergeClauseKind {
    Matched,
    NotMatched,
    NotMatchedByTarget,
    NotMatchedBySource,
}

impl Display for MergeClauseKind {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Matched => "MATCHED",
            Self::NotMatched => "NOT MATCHED",
            Self::NotMatchedByTarget => "NOT MATCHED BY TARGET",
            Self::NotMatchedBySource => "NOT MATCHED BY SOURCE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum MergeAction {
    Insert(MergeInsertExpr),
    Update(MergeUpdateExpr),
    Delete,
    DoNothing,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub enum MergeInsertKind {
    Values(Vec<Vec<Expr>>),
    Row,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct MergeInsertExpr {
    /// Every target column, in table order. The planner completes the row as
    /// PostgreSQL's rewriter completes an INSERT target list, so each column
    /// is provided, defaults and sequence draws included.
    pub columns: Vec<String>,
    /// The columns the statement's arm writes a value into, by name or, for a
    /// row written without a column list, by position: the columns PostgreSQL
    /// requires the INSERT privilege on. `DEFAULT VALUES` writes none.
    pub written_columns: Vec<String>,
    /// The statement's `OVERRIDING` clause, already applied to the row:
    /// under `OVERRIDING USER VALUE` an identity column's slot holds its
    /// default.
    pub overriding: Option<MergeIdentityOverride>,
    pub kind: MergeInsertKind,
    pub insert_predicate: Option<Expr>,
}

/// Identity-column behavior requested by a MERGE INSERT arm.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum MergeIdentityOverride {
    SystemValue,
    UserValue,
}

impl Display for MergeIdentityOverride {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::SystemValue => "OVERRIDING SYSTEM VALUE",
            Self::UserValue => "OVERRIDING USER VALUE",
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct MergeUpdateExpr {
    pub assignments: Vec<MergeAssignment>,
    pub update_predicate: Option<Expr>,
    pub delete_predicate: Option<Expr>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct MergeAssignment {
    /// The target relation's column.
    pub column: String,
    /// The whole value the arm stores in it.
    pub value: Expr,
}
