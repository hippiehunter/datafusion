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

//! Oracle's hierarchical query: the rows of a query block connected into
//! trees by its START WITH and CONNECT BY clauses ([`ConnectBy`]).
//!
//! The operator reads its input (the block's FROM clause, joined, and the
//! WHERE conjuncts that join two of its relations) and evaluates, in
//! Oracle's order:
//!
//! 1. the roots: the input rows START WITH holds for, in input order (every
//!    row without START WITH). START WITH reads LEVEL as 0, and ROWNUM as
//!    the number the candidate would take among the roots admitted so far;
//! 2. depth first, in pre-order, from each root: a node's children are the
//!    input rows the CONNECT BY condition holds for, the condition reading
//!    the child row's columns, the node's values of the PRIOR operands, and
//!    LEVEL as the child's level. Siblings come in ORDER SIBLINGS BY order,
//!    ties in input order. A child is decided when the walk reaches it, so a
//!    condition that reads ROWNUM reads the number the child would take
//!    after every earlier row was emitted;
//! 3. loops: a child whose values of the CONNECT BY condition's PRIOR
//!    operands equal those of the node or of one of its ancestors (NULL
//!    equal to NULL) closes a loop: ORA-01436, or, under NOCYCLE, the child
//!    is not visited and the node's CONNECT_BY_ISCYCLE is 1. A PRIOR operand
//!    that calls a volatile function is evaluated afresh at every visit, so
//!    no visit repeats an ancestor's values;
//! 4. each node's values: LEVEL, CONNECT_BY_ISLEAF (no child, a loop-closing
//!    one excluded, decided before the node is counted),
//!    CONNECT_BY_ISCYCLE, each PRIOR operand on the node's parent (NULL for
//!    a root), each CONNECT_BY_ROOT operand on the node's root, and each
//!    SYS_CONNECT_BY_PATH: the separator then the element's text at every
//!    node from the root down to this one.
//!
//! The rest of the block (its other WHERE conjuncts, ROWNUM, grouping,
//! analytic functions, ORDER BY) reads the operator's rows. When the CONNECT
//! BY condition reads ROWNUM the operator numbers its own rows
//! ([`HierarchyNumbering`]): ROWNUM counts the rows that passed the block's
//! WHERE clause, which the walk has to know before it decides the next
//! child.
//!
//! Every expression of the node reads the input's columns; the values the
//! hierarchy gives a row are [`HierarchyValue`] variables
//! ([`Expr::ScalarVariable`]), and ROWNUM is the row counter's variable
//! ([`RowCounter::counter_variable`]).
//!
//! A query block correlated with an enclosing query is evaluated once for
//! each enclosing row. Decorrelation evaluates
//! it once for every enclosing row together: the hierarchy's input gains the
//! correlation values each row is read for, and its expressions read those
//! columns where they read the enclosing row. The hierarchy then connects,
//! and numbers, the rows of each correlation value apart
//! ([`HierarchySpec::partition_by`]), as each evaluation would.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::refusal_err;
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, TableReference, internal_err,
};

use crate::logical_plan::row_counter::RowCounter;
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use crate::{Expr, ExprSchemable, SortExpr};

/// The prefix of the names of the columns the hierarchy adds to its input's.
pub const HIERARCHY_COLUMN_PREFIX: &str = "__connect_by_";

/// A value the hierarchy gives the row an expression of a [`ConnectBy`] is
/// evaluated for, read as an [`Expr::ScalarVariable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum HierarchyValue {
    /// LEVEL: the row's depth, 1 for a root. START WITH reads 0; the
    /// CONNECT BY condition reads the level the candidate child would take.
    Level,
    /// CONNECT_BY_ISLEAF: 1 when the node has no child, else 0.
    IsLeaf,
    /// CONNECT_BY_ISCYCLE: 1 when a child of the node closes a loop
    /// (NOCYCLE only), else 0.
    IsCycle,
    /// The value of the node's PRIOR operand of this index on the row's
    /// parent: in the CONNECT BY condition the node whose children are
    /// decided, elsewhere the parent of the node (NULL for a root).
    Prior(usize),
    /// The value of the CONNECT_BY_ROOT operand of this index on the root of
    /// the row's tree.
    Root(usize),
}

impl HierarchyValue {
    const LEVEL: &'static str = "LEVEL";
    const IS_LEAF: &'static str = "CONNECT_BY_ISLEAF";
    const IS_CYCLE: &'static str = "CONNECT_BY_ISCYCLE";
    const PRIOR: &'static str = "PRIOR";
    const ROOT: &'static str = "CONNECT_BY_ROOT";

    /// The variable reading this value, typed as `field`.
    pub fn variable(self, field: FieldRef) -> Expr {
        Expr::ScalarVariable(field, self.names())
    }

    fn names(self) -> Vec<String> {
        match self {
            Self::Level => vec![Self::LEVEL.to_string()],
            Self::IsLeaf => vec![Self::IS_LEAF.to_string()],
            Self::IsCycle => vec![Self::IS_CYCLE.to_string()],
            Self::Prior(index) => vec![Self::PRIOR.to_string(), index.to_string()],
            Self::Root(index) => vec![Self::ROOT.to_string(), index.to_string()],
        }
    }

    /// The value `expr` reads, if it is a hierarchy variable.
    pub fn of(expr: &Expr) -> Option<Self> {
        let Expr::ScalarVariable(_, names) = expr else {
            return None;
        };
        match names.as_slice() {
            [name] if name == Self::LEVEL => Some(Self::Level),
            [name] if name == Self::IS_LEAF => Some(Self::IsLeaf),
            [name] if name == Self::IS_CYCLE => Some(Self::IsCycle),
            [name, index] if name == Self::PRIOR => index.parse().ok().map(Self::Prior),
            [name, index] if name == Self::ROOT => index.parse().ok().map(Self::Root),
            _ => None,
        }
    }

    /// Whether `expr` reads a hierarchy variable.
    pub fn read_by(expr: &Expr) -> bool {
        expr.exists(|node| Ok(Self::of(node).is_some()))
            .unwrap_or(true)
    }
}

/// One SYS_CONNECT_BY_PATH of a hierarchy: the separator, then the
/// element's text, at every node from the root down to the row.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct HierarchyPath {
    /// The element at a node, as text. It reads the node's columns and any
    /// [`HierarchyValue`].
    pub element: Expr,
    /// The separator, a character literal no element may contain.
    pub separator: String,
}

/// The numbering of a hierarchy whose CONNECT BY condition reads ROWNUM:
/// the block's WHERE clause decides which of the hierarchy's rows are
/// counted, and the counter's column is the hierarchy's last.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct HierarchyNumbering {
    /// The block's WHERE conjuncts that do not join two of its relations,
    /// over the node's row and [`HierarchyValue`]s, reading the number the
    /// row would take as the counter variable. `None` counts every row.
    pub admit: Option<Expr>,
}

/// What a [`ConnectBy`] computes over its input. See the module
/// documentation.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct HierarchySpec {
    /// The roots' condition, over the input row, LEVEL and the counter
    /// variable. `None` makes every row a root.
    pub start_with: Option<Expr>,
    /// The condition between a node and a candidate child, over the child's
    /// columns, LEVEL, the node's PRIOR operand values and the counter
    /// variable.
    pub condition: Expr,
    pub nocycle: bool,
    /// The PRIOR operands, over the input row.
    pub prior: Vec<Expr>,
    /// The CONNECT_BY_ROOT operands, over the input row.
    pub roots: Vec<Expr>,
    pub paths: Vec<HierarchyPath>,
    /// ORDER SIBLINGS BY, over the input row.
    pub siblings: Vec<SortExpr>,
    /// The type of LEVEL, CONNECT_BY_ISLEAF and CONNECT_BY_ISCYCLE.
    pub number: FieldRef,
    /// The block's row-number column, when START WITH, the CONNECT BY
    /// condition or [`HierarchyNumbering::admit`] reads its variable.
    pub counter: Option<FieldRef>,
    pub numbering: Option<HierarchyNumbering>,
    /// The values of an enclosing row the hierarchy is evaluated for, over
    /// the input row: the rows of each value are connected, and numbered,
    /// apart. Empty for a hierarchy evaluated once.
    pub partition_by: Vec<Expr>,
}

/// Where an expression of a [`ConnectBy`] stands, which decides the
/// variables it may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExprRole {
    StartWith,
    Condition,
    Operand,
    PathElement,
    Admit,
}

impl ExprRole {
    fn reads(self, value: HierarchyValue) -> bool {
        match self {
            Self::StartWith => value == HierarchyValue::Level,
            Self::Condition => {
                matches!(value, HierarchyValue::Level | HierarchyValue::Prior(_))
            }
            Self::Operand => false,
            Self::PathElement | Self::Admit => true,
        }
    }

    fn reads_counter(self) -> bool {
        matches!(self, Self::StartWith | Self::Condition | Self::Admit)
    }
}

/// Oracle's hierarchical query operator. See the module documentation.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConnectBy {
    input: LogicalPlan,
    spec: HierarchySpec,
    /// The input's columns, then LEVEL, CONNECT_BY_ISLEAF,
    /// CONNECT_BY_ISCYCLE, each PRIOR operand's value on the parent, each
    /// CONNECT_BY_ROOT operand's value on the root, each path, and the
    /// counter column when the node numbers its rows.
    schema: DFSchemaRef,
}

impl PartialOrd for ConnectBy {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.input, &self.spec)
            .partial_cmp(&(&other.input, &other.spec))
            .filter(|ordering| *ordering != Ordering::Equal || self == other)
    }
}

impl ConnectBy {
    /// The extension node's name.
    pub const NAME: &'static str = "ConnectBy";

    pub fn try_new(input: LogicalPlan, spec: HierarchySpec) -> Result<Self> {
        let schema = Self::output_schema(&input, &spec)?;
        let node = Self {
            input,
            spec,
            schema,
        };
        node.check_expressions()?;
        Ok(node)
    }

    /// The hierarchy's rows before they are connected.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    pub fn spec(&self) -> &HierarchySpec {
        &self.spec
    }

    /// The name of a column the hierarchy adds.
    fn column_name(suffix: &str) -> String {
        format!("{HIERARCHY_COLUMN_PREFIX}{suffix}")
    }

    /// The output column holding LEVEL.
    pub fn level_column() -> Column {
        Column::new_unqualified(Self::column_name("level"))
    }

    /// The output column holding CONNECT_BY_ISLEAF.
    pub fn is_leaf_column() -> Column {
        Column::new_unqualified(Self::column_name("is_leaf"))
    }

    /// The output column holding CONNECT_BY_ISCYCLE.
    pub fn is_cycle_column() -> Column {
        Column::new_unqualified(Self::column_name("is_cycle"))
    }

    /// The output column holding PRIOR operand `index` on the parent.
    pub fn prior_column(index: usize) -> Column {
        Column::new_unqualified(Self::column_name(&format!("prior_{index}")))
    }

    /// The output column holding CONNECT_BY_ROOT operand `index`.
    pub fn root_column(index: usize) -> Column {
        Column::new_unqualified(Self::column_name(&format!("root_{index}")))
    }

    /// The output column holding path `index`.
    pub fn path_column(index: usize) -> Column {
        Column::new_unqualified(Self::column_name(&format!("path_{index}")))
    }

    /// The names of the columns the hierarchy adds, in output order, the
    /// counter column excepted.
    pub fn added_column_names(spec: &HierarchySpec) -> Vec<String> {
        [Self::level_column(), Self::is_leaf_column(), Self::is_cycle_column()]
            .into_iter()
            .chain((0..spec.prior.len()).map(Self::prior_column))
            .chain((0..spec.roots.len()).map(Self::root_column))
            .chain((0..spec.paths.len()).map(Self::path_column))
            .map(|column| column.name)
            .collect()
    }

    /// The field of the variable reading `value`, for a hierarchy over rows
    /// of `input_schema`.
    pub fn value_field(
        spec: &HierarchySpec,
        input_schema: &DFSchema,
        value: HierarchyValue,
    ) -> Result<FieldRef> {
        let (operand, name) = match value {
            HierarchyValue::Level | HierarchyValue::IsLeaf | HierarchyValue::IsCycle => {
                return Ok(Arc::clone(&spec.number));
            }
            HierarchyValue::Prior(index) => (spec.prior.get(index), format!("PRIOR {index}")),
            HierarchyValue::Root(index) => {
                (spec.roots.get(index), format!("CONNECT_BY_ROOT {index}"))
            }
        };
        let Some(operand) = operand else {
            return internal_err!("the hierarchy has no {value:?} operand");
        };
        let (_, field) = operand.to_field(input_schema)?;
        Ok(Arc::new(
            field.as_ref().clone().with_name(name).with_nullable(true),
        ))
    }

    fn output_schema(input: &LogicalPlan, spec: &HierarchySpec) -> Result<DFSchemaRef> {
        let input_schema = input.schema();
        let mut fields: Vec<(Option<TableReference>, FieldRef)> = input_schema
            .iter()
            .map(|(qualifier, field)| (qualifier.cloned(), Arc::clone(field)))
            .collect();
        let number = |column: Column, nullable: bool| -> FieldRef {
            Arc::new(
                spec.number
                    .as_ref()
                    .clone()
                    .with_name(column.name)
                    .with_nullable(nullable),
            )
        };
        let mut added = vec![
            number(Self::level_column(), false),
            number(Self::is_leaf_column(), false),
            number(Self::is_cycle_column(), false),
        ];
        for (index, operand) in spec.prior.iter().enumerate() {
            let (_, field) = operand.to_field(input_schema)?;
            added.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_name(Self::prior_column(index).name)
                    .with_nullable(true),
            ));
        }
        for (index, operand) in spec.roots.iter().enumerate() {
            let (_, field) = operand.to_field(input_schema)?;
            added.push(Arc::new(
                field
                    .as_ref()
                    .clone()
                    .with_name(Self::root_column(index).name)
                    .with_nullable(true),
            ));
        }
        for index in 0..spec.paths.len() {
            added.push(Arc::new(Field::new(
                Self::path_column(index).name,
                DataType::Utf8,
                true,
            )));
        }
        if spec.numbering.is_some() {
            let Some(counter) = &spec.counter else {
                return internal_err!("a hierarchy that numbers its rows has no counter column");
            };
            added.push(Arc::clone(counter));
        }
        for field in &added {
            if input_schema.has_column_with_unqualified_name(field.name()) {
                return refusal_err!("42701",
                    "a column named {} of a hierarchical query's rows hides a column of the hierarchy",
                    field.name()
                );
            }
        }
        fields.extend(added.into_iter().map(|field| (None, field)));
        Ok(Arc::new(DFSchema::new_with_metadata(
            fields,
            input_schema.metadata().clone(),
        )?))
    }

    /// Every expression with the variables its role allows.
    fn check_expressions(&self) -> Result<()> {
        let spec = &self.spec;
        let roles = spec
            .start_with
            .iter()
            .map(|expr| (expr, ExprRole::StartWith))
            .chain(std::iter::once((&spec.condition, ExprRole::Condition)))
            .chain(spec.prior.iter().map(|expr| (expr, ExprRole::Operand)))
            .chain(spec.roots.iter().map(|expr| (expr, ExprRole::Operand)))
            .chain(spec.paths.iter().map(|path| (&path.element, ExprRole::PathElement)))
            .chain(spec.siblings.iter().map(|sort| (&sort.expr, ExprRole::Operand)))
            .chain(
                spec.numbering
                    .iter()
                    .filter_map(|numbering| numbering.admit.as_ref())
                    .map(|expr| (expr, ExprRole::Admit)),
            )
            .chain(spec.partition_by.iter().map(|expr| (expr, ExprRole::Operand)));
        for (expr, role) in roles {
            let mut refused = None;
            expr.apply(|node| {
                if let Some(value) = HierarchyValue::of(node) {
                    let in_range = match value {
                        HierarchyValue::Prior(index) => index < spec.prior.len(),
                        HierarchyValue::Root(index) => index < spec.roots.len(),
                        _ => true,
                    };
                    if !in_range || !role.reads(value) {
                        refused = Some(format!("{value:?}"));
                        return Ok(TreeNodeRecursion::Stop);
                    }
                } else if let Some(counter) = &spec.counter
                    && RowCounter::is_counter_variable(node, counter)
                    && !role.reads_counter()
                {
                    refused = Some(counter.name().clone());
                    return Ok(TreeNodeRecursion::Stop);
                }
                Ok(TreeNodeRecursion::Continue)
            })?;
            if let Some(value) = refused {
                return internal_err!("a hierarchy's {role:?} expression {expr} reads {value}");
            }
        }
        if spec.numbering.is_none()
            && let Some(counter) = &spec.counter
            && spec
                .condition
                .exists(|node| Ok(RowCounter::is_counter_variable(node, counter)))?
        {
            return internal_err!(
                "a hierarchy whose CONNECT BY condition reads {} does not number its rows",
                counter.name()
            );
        }
        Ok(())
    }

    /// The indexes of the PRIOR operands the CONNECT BY condition reads,
    /// whose values identify a node for the loop check.
    pub fn condition_prior_operands(&self) -> Vec<usize> {
        let mut read = BTreeSet::new();
        // A walk over a planned expression does not fail.
        let _ = self.spec.condition.apply(|node| {
            if let Some(HierarchyValue::Prior(index)) = HierarchyValue::of(node) {
                read.insert(index);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        read.into_iter().collect()
    }

    /// Whether the CONNECT BY condition reads the counter variable.
    pub fn condition_reads_counter(&self) -> bool {
        self.spec.counter.as_ref().is_some_and(|counter| {
            self.spec
                .condition
                .exists(|node| Ok(RowCounter::is_counter_variable(node, counter)))
                .unwrap_or(true)
        })
    }

    /// This hierarchy as a plan node.
    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The hierarchy `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&ConnectBy> {
        match plan {
            LogicalPlan::Extension(extension) => {
                extension.node.as_any().downcast_ref::<ConnectBy>()
            }
            _ => None,
        }
    }

    fn expression_count(spec: &HierarchySpec) -> usize {
        usize::from(spec.start_with.is_some())
            + 1
            + spec.prior.len()
            + spec.roots.len()
            + spec.paths.len()
            + spec.siblings.len()
            + spec
                .numbering
                .as_ref()
                .map_or(0, |numbering| usize::from(numbering.admit.is_some()))
            + spec.partition_by.len()
    }
}

impl UserDefinedLogicalNodeCore for ConnectBy {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    /// START WITH, the CONNECT BY condition, the PRIOR operands, the
    /// CONNECT_BY_ROOT operands, the path elements, the sibling keys, the
    /// numbering's condition and the partition keys, in that order.
    fn expressions(&self) -> Vec<Expr> {
        let spec = &self.spec;
        spec.start_with
            .iter()
            .cloned()
            .chain(std::iter::once(spec.condition.clone()))
            .chain(spec.prior.iter().cloned())
            .chain(spec.roots.iter().cloned())
            .chain(spec.paths.iter().map(|path| path.element.clone()))
            .chain(spec.siblings.iter().map(|sort| sort.expr.clone()))
            .chain(
                spec.numbering
                    .iter()
                    .filter_map(|numbering| numbering.admit.clone()),
            )
            .chain(spec.partition_by.iter().cloned())
            .collect()
    }

    // A predicate above the hierarchy reads its rows: below it, it would
    // remove rows the walk connects through.
    fn blocks_predicate_push_down(&self) -> bool {
        true
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let spec = &self.spec;
        write!(f, "ConnectBy:")?;
        if let Some(start_with) = &spec.start_with {
            write!(f, " start_with={start_with},")?;
        }
        write!(f, " condition={}", spec.condition)?;
        if spec.nocycle {
            write!(f, ", nocycle")?;
        }
        let list = |exprs: &mut dyn Iterator<Item = String>| exprs.collect::<Vec<_>>().join(", ");
        if !spec.prior.is_empty() {
            write!(f, ", prior=[{}]", list(&mut spec.prior.iter().map(ToString::to_string)))?;
        }
        if !spec.roots.is_empty() {
            write!(f, ", roots=[{}]", list(&mut spec.roots.iter().map(ToString::to_string)))?;
        }
        if !spec.paths.is_empty() {
            write!(
                f,
                ", paths=[{}]",
                list(&mut spec.paths.iter().map(|path| format!(
                    "{} SEPARATED BY {:?}",
                    path.element, path.separator
                )))
            )?;
        }
        if !spec.siblings.is_empty() {
            write!(
                f,
                ", siblings=[{}]",
                list(&mut spec.siblings.iter().map(ToString::to_string))
            )?;
        }
        if let Some(numbering) = &spec.numbering {
            match &numbering.admit {
                Some(admit) => write!(f, ", numbered where {admit}")?,
                None => write!(f, ", numbered")?,
            }
        }
        if !spec.partition_by.is_empty() {
            write!(
                f,
                ", partition_by=[{}]",
                list(&mut spec.partition_by.iter().map(ToString::to_string))
            )?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let [input] = <[LogicalPlan; 1]>::try_from(inputs).map_err(|inputs| {
            DataFusionError::Internal(format!(
                "ConnectBy rebuilt with {} inputs, expected 1",
                inputs.len()
            ))
        })?;
        let expected = Self::expression_count(&self.spec);
        if exprs.len() != expected {
            return internal_err!(
                "ConnectBy rebuilt with {} expressions, expected {expected}",
                exprs.len()
            );
        }
        // The hierarchy connects the rows of one evaluation of its query
        // block. An input that gains columns is its rows joined with the
        // values of the enclosing rows the block is evaluated for (a
        // correlated block decorrelated beneath it): the rows of each value
        // are one evaluation's, connected apart from the others.
        let current = self.input.schema();
        let gained: Vec<Expr> = input
            .schema()
            .iter()
            .filter(|qualified| !current.has_column(&Column::from(*qualified)))
            .map(|qualified| Expr::Column(Column::from(qualified)))
            .collect();
        let spec = &self.spec;
        let mut exprs = exprs.into_iter();
        let mut next = || {
            exprs
                .next()
                .ok_or_else(|| DataFusionError::Internal("ConnectBy expressions ran out".into()))
        };
        let start_with = spec.start_with.as_ref().map(|_| next()).transpose()?;
        let condition = next()?;
        let prior = spec.prior.iter().map(|_| next()).collect::<Result<Vec<_>>>()?;
        let roots = spec.roots.iter().map(|_| next()).collect::<Result<Vec<_>>>()?;
        let paths = spec
            .paths
            .iter()
            .map(|path| {
                Ok(HierarchyPath {
                    element: next()?,
                    separator: path.separator.clone(),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        let siblings = spec
            .siblings
            .iter()
            .map(|sort| Ok(SortExpr { expr: next()?, ..sort.clone() }))
            .collect::<Result<Vec<_>>>()?;
        let numbering = spec
            .numbering
            .as_ref()
            .map(|numbering| {
                Ok::<_, DataFusionError>(HierarchyNumbering {
                    admit: numbering.admit.as_ref().map(|_| next()).transpose()?,
                })
            })
            .transpose()?;
        let mut partition_by = spec
            .partition_by
            .iter()
            .map(|_| next())
            .collect::<Result<Vec<_>>>()?;
        partition_by.extend(gained);
        Self::try_new(
            input,
            HierarchySpec {
                start_with,
                condition,
                nocycle: spec.nocycle,
                prior,
                roots,
                paths,
                siblings,
                number: Arc::clone(&spec.number),
                counter: spec.counter.clone(),
                numbering,
                partition_by,
            },
        )
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        let input_schema = self.input.schema();
        let width = input_schema.fields().len();
        let mut needed: BTreeSet<usize> = output_columns
            .iter()
            .copied()
            .filter(|index| *index < width)
            .collect();
        for expr in self.expressions() {
            for column in expr.column_refs() {
                needed.insert(input_schema.index_of_column(column).ok()?);
            }
        }
        Some(vec![needed.into_iter().collect()])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, Schema};
    use datafusion_common::DFSchema;

    use super::{ConnectBy, HierarchyNumbering, HierarchySpec, HierarchyValue};
    use crate::logical_plan::row_counter::RowCounter;
    use crate::logical_plan::{EmptyRelation, LogicalPlan, UserDefinedLogicalNodeCore};
    use crate::{Expr, col, lit};

    fn rows() -> LogicalPlan {
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    "t",
                    &Schema::new(vec![
                        Field::new("id", DataType::Int64, true),
                        Field::new("pid", DataType::Int64, true),
                    ]),
                )
                .expect("schema"),
            ),
        })
    }

    fn number() -> Arc<Field> {
        Arc::new(Field::new("n", DataType::Int64, false))
    }

    fn prior_id() -> Expr {
        HierarchyValue::Prior(0).variable(Arc::new(Field::new("PRIOR 0", DataType::Int64, true)))
    }

    fn spec() -> HierarchySpec {
        HierarchySpec {
            start_with: Some(col("t.pid").is_null()),
            condition: prior_id().eq(col("t.pid")),
            nocycle: false,
            prior: vec![col("t.id")],
            roots: vec![col("t.id")],
            paths: Vec::new(),
            siblings: Vec::new(),
            number: number(),
            counter: None,
            numbering: None,
            partition_by: Vec::new(),
        }
    }

    #[test]
    fn the_hierarchy_adds_its_values_after_the_input_columns() {
        let node = ConnectBy::try_new(rows(), spec()).expect("a hierarchy");
        let names: Vec<String> = node
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        assert_eq!(
            names,
            [
                "id",
                "pid",
                "__connect_by_level",
                "__connect_by_is_leaf",
                "__connect_by_is_cycle",
                "__connect_by_prior_0",
                "__connect_by_root_0",
            ]
        );
        assert_eq!(node.condition_prior_operands(), vec![0]);
        assert!(!node.condition_reads_counter());
    }

    #[test]
    fn rebuilding_with_its_own_expressions_gives_the_same_node() {
        let node = ConnectBy::try_new(rows(), spec()).expect("a hierarchy");
        let rebuilt = node
            .with_exprs_and_inputs(node.expressions(), vec![rows()])
            .expect("rebuilt");
        assert_eq!(node, rebuilt);
    }

    #[test]
    fn an_expression_reading_a_value_its_clause_cannot_is_refused() {
        // START WITH reads no PRIOR value; a PRIOR index must name an operand.
        let mut start_with_prior = spec();
        start_with_prior.start_with = Some(prior_id().is_null());
        assert!(ConnectBy::try_new(rows(), start_with_prior).is_err());
        let mut out_of_range = spec();
        out_of_range.condition = HierarchyValue::Prior(3)
            .variable(Arc::new(Field::new("PRIOR 3", DataType::Int64, true)))
            .eq(col("t.pid"));
        assert!(ConnectBy::try_new(rows(), out_of_range).is_err());
    }

    #[test]
    fn a_condition_reading_rownum_needs_the_hierarchy_to_number_its_rows() {
        let counter = Arc::new(Field::new("rownum", DataType::Int64, false));
        let mut counted = spec();
        counted.counter = Some(Arc::clone(&counter));
        counted.condition = RowCounter::counter_variable(&counter).lt_eq(lit(4_i64));
        assert!(ConnectBy::try_new(rows(), counted.clone()).is_err());
        counted.numbering = Some(HierarchyNumbering { admit: None });
        let node = ConnectBy::try_new(rows(), counted).expect("a numbered hierarchy");
        assert!(node.condition_reads_counter());
        assert_eq!(
            node.schema().fields().last().map(|field| field.name().as_str()),
            Some("rownum")
        );
    }

    #[test]
    fn columns_the_input_gains_partition_the_hierarchy() {
        let node = ConnectBy::try_new(rows(), spec()).expect("a hierarchy");
        let wider = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(
                DFSchema::try_from_qualified_schema(
                    "t",
                    &Schema::new(vec![
                        Field::new("id", DataType::Int64, true),
                        Field::new("pid", DataType::Int64, true),
                        Field::new("outer_k", DataType::Int64, true),
                    ]),
                )
                .expect("schema"),
            ),
        });
        let partitioned = node
            .with_exprs_and_inputs(node.expressions(), vec![wider])
            .expect("a partitioned hierarchy");
        assert_eq!(partitioned.spec().partition_by, vec![col("t.outer_k")]);
        // Rebuilt again, the partition key is one of its expressions.
        let rebuilt = partitioned
            .with_exprs_and_inputs(partitioned.expressions(), vec![partitioned.input().clone()])
            .expect("rebuilt");
        assert_eq!(rebuilt, partitioned);
    }
}
