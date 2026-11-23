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

//! Oracle's MODEL clause as a logical plan node ([`ModelNode`]).
//!
//! A MODEL query block computes its rows (FROM, WHERE, GROUP BY, HAVING)
//! and the model's columns from them: the PARTITION BY, DIMENSION BY and
//! MEASURES expressions. Each partition is a spreadsheet whose cells are
//! addressed by the dimension values; the rules assign measures of cells,
//! reading cells of the partition and of the reference models. The node's
//! output is the model's columns of every cell (RETURN ALL ROWS) or of the
//! cells a rule assigned (RETURN UPDATED ROWS); the query's select list is
//! planned over it.
//!
//! The node reads one input. Without reference models and FOR loops over a
//! subquery, the input is the main model's rows, its columns the model's
//! partition, dimension and measure columns in that order. Otherwise the
//! input is the union of the main model's rows, every reference model's rows
//! and every FOR loop subquery's rows, each source in columns of its own (the
//! others NULL) and a column numbering the source the row comes from
//! ([`ModelNode::source_column`]): reference models first, then FOR loop
//! subqueries, then the main model.
//!
//! Every expression of the node reads the input's columns. A read of a cell,
//! an aggregate over cells, `PRESENTV`/`PRESENTNNV`, `CV`, `PREVIOUS` and
//! `ITERATION_NUMBER` is an accessor ([`ModelAccessor`]), which an expression
//! reads as the scalar variable [`ModelNode::accessor_variable`] names. A
//! column an expression reads is the column of the cell the expression is
//! evaluated for: the candidate cell of a symbolic dimension predicate, a cell
//! an aggregate ranges over, or the cell a rule's ORDER BY orders.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, ScalarValue, TableReference, internal_err,
    sqlstate_datafusion_err,
};

use crate::{Expr, LogicalPlan, SortExpr, UserDefinedLogicalNodeCore};

/// The first name of an accessor's scalar variable.
const ACCESSOR_VARIABLE: &str = "model accessor";
/// The first name of a FOR loop range's variables.
const LOOP_VARIABLE: &str = "model loop";

/// The value a FOR loop range's step, comparison and advance read.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelLoopVariable {
    /// The loop's current value.
    Value,
    /// The value the loop runs to.
    To,
    /// The loop's step.
    Step,
}

impl ModelLoopVariable {
    fn name(self) -> &'static str {
        match self {
            Self::Value => "value",
            Self::To => "to",
            Self::Step => "step",
        }
    }

    /// The scalar variable an expression of a FOR loop range reads the value
    /// of as, typed by `field`.
    pub fn variable(self, field: FieldRef) -> Expr {
        Expr::ScalarVariable(
            field,
            vec![LOOP_VARIABLE.to_string(), self.name().to_string()],
        )
    }

    /// The loop variable `expr` reads, if it reads one.
    pub fn of_expr(expr: &Expr) -> Option<Self> {
        let Expr::ScalarVariable(_, names) = expr else {
            return None;
        };
        match names.as_slice() {
            [first, name] if first == LOOP_VARIABLE => [Self::Value, Self::To, Self::Step]
                .into_iter()
                .find(|variable| variable.name() == name),
            _ => None,
        }
    }
}

/// `KEEP NAV` or `IGNORE NAV`: what a read of an absent cell or a NULL
/// measure gives.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelNav {
    /// NULL (the default).
    Keep,
    /// The measure type's default: zero for a number or an interval,
    /// 2000-01-01 for a date or a timestamp, NULL for any other type.
    Ignore,
}

/// `UNIQUE DIMENSION` or `UNIQUE SINGLE REFERENCE`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelUnique {
    /// Every cell's dimension values are unique in its partition, which is
    /// checked when the partition is read (ORA-32638; the default).
    Dimension,
    /// Cells may share dimension values; a single-cell read of such a cell
    /// is ORA-32638, and an assignment assigns every one of them.
    SingleReference,
}

/// A rule's `UPDATE`, `UPSERT` or `UPSERT ALL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelRuleMode {
    /// Assigns only cells that exist.
    Update,
    /// Creates the cell a positional left side addresses (the default).
    Upsert,
    /// As UPSERT, and creates the cells a left side with symbolic
    /// dimensions and positional ones addresses: every distinct combination
    /// of the symbolic dimensions' values among the cells their predicates
    /// accept, with the positional values.
    UpsertAll,
}

/// `SEQUENTIAL ORDER` or `AUTOMATIC ORDER`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelRuleOrder {
    Sequential,
    Automatic,
}

/// The cells a cell reference reads: the main model's or a reference
/// model's.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelId {
    Main,
    /// The reference model of this index in [`ModelNode::references`].
    Reference(usize),
}

/// A model's columns, as input column indexes.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelColumns {
    pub partition: Vec<usize>,
    pub dimensions: Vec<usize>,
    pub measures: Vec<usize>,
}

/// `REFERENCE name ON (query) DIMENSION BY (...) MEASURES (...)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelReference {
    pub name: String,
    /// The columns the reference model's rows fill; it has no partitions.
    pub columns: ModelColumns,
    pub nav: ModelNav,
    pub unique: ModelUnique,
}

/// A FOR loop over a subquery's rows: the input columns its values are in.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelForQuery {
    pub columns: Vec<usize>,
}

/// One dimension's value in a single-cell reference.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelCoordinate {
    /// Of the dimension's type.
    pub value: Expr,
    /// Written as the symbolic `dimension = value`, which a NULL value
    /// matches no cell by; a positional value matches the cell whose
    /// dimension is NULL.
    pub equality: bool,
}

/// The cells one dimension of a multi-cell reference selects.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelSelector {
    /// The cells whose dimension is the value.
    Value(ModelCoordinate),
    /// The cells the predicate, which reads the cell's dimension columns,
    /// holds for.
    Predicate(Expr),
    /// `ANY`: every cell.
    Any,
}

/// Which partition column or dimension `CV` reads of the cell a rule
/// assigns.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelPosition {
    Partition(usize),
    Dimension(usize),
}

/// A value a node's expression reads besides the columns of the cell it is
/// evaluated for.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelAccessor {
    /// The measure of index `measure` of the cell of `model` addressed by
    /// `coordinates`, one per dimension. `current` when every coordinate is
    /// the assigned cell's own dimension (`m[CV(), CV()]`).
    Cell {
        model: ModelId,
        measure: usize,
        coordinates: Vec<ModelCoordinate>,
        current: bool,
    },
    /// An aggregate over the main model's cells `selectors` select, one per
    /// dimension; its arguments read the cells' measure columns.
    Aggregate {
        aggregate: Expr,
        selectors: Vec<ModelSelector>,
    },
    /// Whether the cell the [`Self::Cell`] accessor of index `cell` addresses
    /// existed before the rules ran (`PRESENTV`), and its measure was not
    /// NULL then (`PRESENTNNV`, `not_null`).
    Present { cell: usize, not_null: bool },
    /// `CV`: a partition column or a dimension of the cell being assigned.
    CurrentValue(ModelPosition),
    /// `PREVIOUS(value)` in UNTIL: the value as the cells were when the
    /// iteration started.
    Previous(Expr),
    /// `ITERATION_NUMBER`: the iteration running, from 0.
    IterationNumber,
}

/// A FOR loop over a range of numbers, of the dimension's type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelForRange {
    pub from: Expr,
    pub to: Expr,
    pub step: Expr,
    /// The next value: [`ModelLoopVariable::Value`] incremented or
    /// decremented by [`ModelLoopVariable::Step`].
    pub advance: Expr,
    /// Whether [`ModelLoopVariable::Value`] has not passed
    /// [`ModelLoopVariable::To`].
    pub within: Expr,
    /// Whether [`ModelLoopVariable::Step`] is not positive (ORA-32626).
    pub nonpositive: Expr,
}

/// One dimension of a rule's left side.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelTargetSelector {
    /// A positional value, a symbolic predicate or `ANY`.
    Cells(ModelSelector),
    /// `FOR d IN (values)`.
    ForValues(Vec<Expr>),
    /// `FOR d FROM .. TO .. INCREMENT | DECREMENT ..`.
    ForRange(ModelForRange),
    /// `FOR d IN (subquery)`: the [`ModelNode::for_queries`] of this index.
    ForQuery(usize),
}

/// The cells a rule assigns.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum ModelTarget {
    /// One selector per dimension.
    Cells(Vec<ModelTargetSelector>),
    /// `FOR (d1, d2) IN ((v1, v2), ...)`: each row a value per dimension of
    /// `dimensions` (positions in DIMENSION BY), which name every dimension.
    ForRows {
        dimensions: Vec<usize>,
        rows: Vec<Vec<Expr>>,
    },
    /// `FOR (d1, d2) IN (subquery)`.
    ForQueryRows {
        dimensions: Vec<usize>,
        query: usize,
    },
}

impl ModelTarget {
    /// Whether the target addresses existing cells by a symbolic predicate
    /// or `ANY` on some dimension (a symbolic equality is a single cell).
    pub fn is_multi_cell(&self) -> bool {
        match self {
            Self::Cells(selectors) => selectors.iter().any(|selector| {
                matches!(
                    selector,
                    ModelTargetSelector::Cells(ModelSelector::Predicate(_) | ModelSelector::Any)
                )
            }),
            Self::ForRows { .. } | Self::ForQueryRows { .. } => false,
        }
    }
}

/// A rule: `[mode] measure[target] [ORDER BY ...] = value`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelRule {
    /// The index of the measure in the main model's measures.
    pub measure: usize,
    pub mode: ModelRuleMode,
    pub target: ModelTarget,
    /// Orders the cells a multi-cell target assigns; reads the cell's
    /// columns.
    pub order_by: Vec<SortExpr>,
    /// Of the measure's type.
    pub value: Expr,
}

/// `ITERATE (count) [UNTIL (condition)]`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ModelIterate {
    pub count: u64,
    pub until: Option<Expr>,
}

/// One step of the rules' evaluation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ModelStep {
    /// The rule of this index, once.
    Rule(usize),
    /// AUTOMATIC ORDER rules that read each other's cells, in written
    /// order, repeated until no cell they assign changes.
    Cycle(Vec<usize>),
}

/// The MODEL clause over the rows of its query block.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ModelNode {
    pub input: LogicalPlan,
    /// The input column numbering each row's source; `None` when every row
    /// is the main model's.
    pub source_column: Option<usize>,
    pub main: ModelColumns,
    pub nav: ModelNav,
    pub unique: ModelUnique,
    /// Their rows are numbered 0.. by [`Self::source_column`].
    pub references: Vec<ModelReference>,
    /// Their rows are numbered after the reference models'.
    pub for_queries: Vec<ModelForQuery>,
    /// Each accessor with the field of the value it reads.
    pub accessors: Vec<(ModelAccessor, FieldRef)>,
    pub rules: Vec<ModelRule>,
    pub rule_order: ModelRuleOrder,
    pub iterate: Option<ModelIterate>,
    pub return_updated: bool,
    schema: DFSchemaRef,
}

impl ModelNode {
    /// The node's extension name, by which plan codecs recognize it.
    pub const NAME: &'static str = "Model";

    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        input: LogicalPlan,
        source_column: Option<usize>,
        main: ModelColumns,
        nav: ModelNav,
        unique: ModelUnique,
        references: Vec<ModelReference>,
        for_queries: Vec<ModelForQuery>,
        accessors: Vec<(ModelAccessor, FieldRef)>,
        rules: Vec<ModelRule>,
        rule_order: ModelRuleOrder,
        iterate: Option<ModelIterate>,
        return_updated: bool,
    ) -> Result<Self> {
        let mut node = Self {
            input,
            source_column,
            main,
            nav,
            unique,
            references,
            for_queries,
            accessors,
            rules,
            rule_order,
            iterate,
            return_updated,
            schema: Arc::new(DFSchema::empty()),
        };
        node.schema = node.output_schema()?;
        Ok(node)
    }

    /// The source number of the main model's rows.
    pub fn main_source(&self) -> usize {
        self.references.len() + self.for_queries.len()
    }

    /// The input columns the node outputs: the main model's partition,
    /// dimension and measure columns.
    pub fn output_columns(&self) -> Vec<usize> {
        self.main
            .partition
            .iter()
            .chain(&self.main.dimensions)
            .chain(&self.main.measures)
            .copied()
            .collect()
    }

    fn output_schema(&self) -> Result<DFSchemaRef> {
        let input_schema = self.input.schema();
        let width = input_schema.fields().len();
        let mut fields: Vec<(Option<TableReference>, FieldRef)> = Vec::new();
        for index in self.output_columns() {
            if index >= width {
                return internal_err!("MODEL column {index} is not an input column");
            }
            let field = input_schema.field(index);
            fields.push((None, Arc::new(field.as_ref().clone().with_nullable(true))));
        }
        Ok(Arc::new(DFSchema::new_with_metadata(fields, HashMap::new())?))
    }

    /// The input column of index `index`, as an expression reads it.
    pub fn input_column(&self, index: usize) -> Column {
        let (qualifier, field) = self.input.schema().qualified_field(index);
        Column::new(qualifier.cloned(), field.name())
    }

    /// The scalar variable an expression reads the accessor of index
    /// `index` as.
    pub fn accessor_variable(index: usize, field: FieldRef) -> Expr {
        Expr::ScalarVariable(
            field,
            vec![ACCESSOR_VARIABLE.to_string(), index.to_string()],
        )
    }

    /// The index of the accessor `expr` reads, if it reads one.
    pub fn accessor_of(expr: &Expr) -> Option<usize> {
        let Expr::ScalarVariable(_, names) = expr else {
            return None;
        };
        match names.as_slice() {
            [first, index] if first == ACCESSOR_VARIABLE => index.parse().ok(),
            _ => None,
        }
    }

    /// Every expression of the node, in a fixed order: the accessors', then
    /// each rule's (its target's, its ORDER BY's, its value), then UNTIL.
    pub fn exprs_mut(&mut self) -> Vec<&mut Expr> {
        let mut exprs: Vec<&mut Expr> = Vec::new();
        for (accessor, _) in &mut self.accessors {
            match accessor {
                ModelAccessor::Cell { coordinates, .. } => {
                    exprs.extend(coordinates.iter_mut().map(|coordinate| &mut coordinate.value));
                }
                ModelAccessor::Aggregate {
                    aggregate,
                    selectors,
                } => {
                    exprs.push(aggregate);
                    for selector in selectors {
                        selector_exprs_mut(selector, &mut exprs);
                    }
                }
                ModelAccessor::Previous(value) => exprs.push(value),
                ModelAccessor::Present { .. }
                | ModelAccessor::CurrentValue(_)
                | ModelAccessor::IterationNumber => {}
            }
        }
        for rule in &mut self.rules {
            exprs.extend(rule_exprs_mut(rule));
        }
        if let Some(ModelIterate {
            until: Some(until), ..
        }) = &mut self.iterate
        {
            exprs.push(until);
        }
        exprs
    }

    /// The order the rules run in: as written in SEQUENTIAL ORDER; in
    /// AUTOMATIC ORDER, every rule after the rules that assign cells it
    /// reads, rules that read each other's cells as one [`ModelStep::Cycle`],
    /// and otherwise in written order.
    pub fn evaluation_steps(&self) -> Result<Vec<ModelStep>> {
        if self.rule_order == ModelRuleOrder::Sequential {
            return Ok((0..self.rules.len()).map(ModelStep::Rule).collect());
        }
        let writes: Vec<CellSet> = self.rules.iter().map(|rule| self.writes(rule)).collect();
        let reads: Vec<Vec<CellSet>> = self
            .rules
            .iter()
            .map(|rule| self.reads(rule))
            .collect::<Result<_>>()?;
        // depends[i] holds the rules whose assignments rule i reads.
        let depends: Vec<Vec<usize>> = reads
            .iter()
            .map(|read| {
                (0..writes.len())
                    .filter(|writer| read.iter().any(|cells| cells.overlaps(&writes[*writer])))
                    .collect()
            })
            .collect();
        Ok(dependency_steps(&depends))
    }

    /// The cells `rule` assigns.
    fn writes(&self, rule: &ModelRule) -> CellSet {
        let coordinates = match &rule.target {
            ModelTarget::Cells(selectors) => selectors
                .iter()
                .map(|selector| match selector {
                    ModelTargetSelector::Cells(ModelSelector::Value(coordinate)) => {
                        constant_value(&coordinate.value)
                    }
                    _ => None,
                })
                .collect(),
            ModelTarget::ForRows { .. } | ModelTarget::ForQueryRows { .. } => vec![],
        };
        CellSet {
            measure: self.main.measures[rule.measure],
            coordinates,
        }
    }

    /// The main model cells `rule` reads: every cell an accessor its
    /// expressions read reads, for every measure an aggregate reads.
    fn reads(&self, rule: &ModelRule) -> Result<Vec<CellSet>> {
        let mut rule = rule.clone();
        let mut accessors = Vec::new();
        for expr in rule_exprs_mut(&mut rule) {
            collect_accessors(expr, &mut accessors)?;
        }
        let mut sets = Vec::new();
        let mut seen = Vec::new();
        while let Some(index) = accessors.pop() {
            if seen.contains(&index) {
                continue;
            }
            seen.push(index);
            let Some((accessor, _)) = self.accessors.get(index) else {
                return internal_err!("MODEL has no accessor {index}");
            };
            match accessor {
                ModelAccessor::Cell {
                    model,
                    measure,
                    coordinates,
                    ..
                } => {
                    for coordinate in coordinates {
                        collect_accessors(&coordinate.value, &mut accessors)?;
                    }
                    if *model == ModelId::Main {
                        sets.push(CellSet {
                            measure: self.main.measures[*measure],
                            coordinates: coordinates
                                .iter()
                                .map(|coordinate| constant_value(&coordinate.value))
                                .collect(),
                        });
                    }
                }
                ModelAccessor::Aggregate {
                    aggregate,
                    selectors,
                } => {
                    for index in self.aggregate_measures(aggregate)? {
                        sets.push(CellSet {
                            measure: index,
                            coordinates: vec![],
                        });
                    }
                    for selector in selectors {
                        match selector {
                            ModelSelector::Value(coordinate) => {
                                collect_accessors(&coordinate.value, &mut accessors)?
                            }
                            ModelSelector::Predicate(predicate) => {
                                collect_accessors(predicate, &mut accessors)?
                            }
                            ModelSelector::Any => {}
                        }
                    }
                }
                // Presence is the cells' state before the rules ran: only
                // the cell's coordinates are read.
                ModelAccessor::Present { cell, .. } => {
                    if let Some((ModelAccessor::Cell { coordinates, .. }, _)) =
                        self.accessors.get(*cell)
                    {
                        for coordinate in coordinates {
                            collect_accessors(&coordinate.value, &mut accessors)?;
                        }
                    }
                }
                ModelAccessor::Previous(value) => collect_accessors(value, &mut accessors)?,
                ModelAccessor::CurrentValue(_) | ModelAccessor::IterationNumber => {}
            }
        }
        Ok(sets)
    }

    /// The input columns of the main model's measures an aggregate
    /// accessor's arguments read.
    pub fn aggregate_measures(&self, aggregate: &Expr) -> Result<Vec<usize>> {
        let mut measures = Vec::new();
        aggregate.apply(|expr| {
            if let Expr::Column(column) = expr {
                let index = self.input.schema().index_of_column(column)?;
                if self.main.measures.contains(&index) && !measures.contains(&index) {
                    measures.push(index);
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        Ok(measures)
    }
}

impl ModelRule {
    /// The rule's expressions, in [`ModelNode::exprs_mut`] order.
    pub fn exprs_mut(&mut self) -> Vec<&mut Expr> {
        rule_exprs_mut(self)
    }
}

/// The expressions of `rule`, in [`ModelNode::exprs_mut`] order.
fn rule_exprs_mut(rule: &mut ModelRule) -> Vec<&mut Expr> {
    let mut exprs: Vec<&mut Expr> = Vec::new();
    match &mut rule.target {
        ModelTarget::Cells(selectors) => {
            for selector in selectors {
                match selector {
                    ModelTargetSelector::Cells(selector) => selector_exprs_mut(selector, &mut exprs),
                    ModelTargetSelector::ForValues(values) => exprs.extend(values.iter_mut()),
                    ModelTargetSelector::ForRange(range) => exprs.extend([
                        &mut range.from,
                        &mut range.to,
                        &mut range.step,
                        &mut range.advance,
                        &mut range.within,
                        &mut range.nonpositive,
                    ]),
                    ModelTargetSelector::ForQuery(_) => {}
                }
            }
        }
        ModelTarget::ForRows { rows, .. } => {
            exprs.extend(rows.iter_mut().flat_map(|row| row.iter_mut()))
        }
        ModelTarget::ForQueryRows { .. } => {}
    }
    exprs.extend(rule.order_by.iter_mut().map(|sort| &mut sort.expr));
    exprs.push(&mut rule.value);
    exprs
}

fn selector_exprs_mut<'a>(selector: &'a mut ModelSelector, exprs: &mut Vec<&'a mut Expr>) {
    match selector {
        ModelSelector::Value(coordinate) => exprs.push(&mut coordinate.value),
        ModelSelector::Predicate(predicate) => exprs.push(predicate),
        ModelSelector::Any => {}
    }
}

/// The accessors `expr` reads, appended to `accessors`.
pub fn collect_accessors(expr: &Expr, accessors: &mut Vec<usize>) -> Result<()> {
    expr.apply(|expr| {
        if let Some(index) = ModelNode::accessor_of(expr)
            && !accessors.contains(&index)
        {
            accessors.push(index);
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(())
}

/// The constant a coordinate is, through casts: two cells whose constant
/// coordinates differ are different cells.
fn constant_value(expr: &Expr) -> Option<ScalarValue> {
    match expr {
        Expr::Literal(value, _) => Some(value.clone()),
        Expr::Cast(cast) => constant_value(&cast.expr),
        _ => None,
    }
}

/// The cells of one measure a rule reads or assigns: per dimension the
/// constant it is, `None` where it is not one; no dimension at all for every
/// cell.
#[derive(Debug, Clone, PartialEq)]
struct CellSet {
    /// The measure's input column.
    measure: usize,
    coordinates: Vec<Option<ScalarValue>>,
}

impl CellSet {
    /// Whether the two sets may share a cell: two constants of one type that
    /// differ in a dimension tell their cells apart.
    fn overlaps(&self, other: &CellSet) -> bool {
        self.measure == other.measure
            && !self
                .coordinates
                .iter()
                .zip(&other.coordinates)
                .any(|(left, right)| match (left, right) {
                    (Some(left), Some(right)) => {
                        left.data_type() == right.data_type() && left != right
                    }
                    _ => false,
                })
    }
}

/// The steps that run every rule after the rules it depends on
/// (`depends[i]`), rules depending on each other (or a rule on itself) as
/// one cycle; among the steps whose dependencies have run, the one with the
/// lowest rule first.
fn dependency_steps(depends: &[Vec<usize>]) -> Vec<ModelStep> {
    let components = strongly_connected(depends);
    let mut component_of = vec![0; depends.len()];
    for (index, component) in components.iter().enumerate() {
        for rule in component {
            component_of[*rule] = index;
        }
    }
    let mut emitted = vec![false; components.len()];
    let mut steps = Vec::with_capacity(components.len());
    while steps.len() < components.len() {
        let ready = (0..components.len())
            .filter(|component| !emitted[*component])
            .filter(|component| {
                components[*component].iter().all(|rule| {
                    depends[*rule].iter().all(|dependency| {
                        component_of[*dependency] == *component || emitted[component_of[*dependency]]
                    })
                })
            })
            .min_by_key(|component| components[*component].iter().min().copied());
        let Some(component) = ready else {
            // The condensation of a graph has no cycle.
            break;
        };
        emitted[component] = true;
        let mut rules = components[component].clone();
        rules.sort_unstable();
        let cyclic = rules.len() > 1 || depends[rules[0]].contains(&rules[0]);
        steps.push(if cyclic {
            ModelStep::Cycle(rules)
        } else {
            ModelStep::Rule(rules[0])
        });
    }
    steps
}

/// Tarjan's strongly connected components of the graph whose edges go from
/// each node to the nodes it depends on.
fn strongly_connected(depends: &[Vec<usize>]) -> Vec<Vec<usize>> {
    struct Search<'a> {
        depends: &'a [Vec<usize>],
        index: Vec<Option<usize>>,
        low: Vec<usize>,
        on_stack: Vec<bool>,
        stack: Vec<usize>,
        next: usize,
        components: Vec<Vec<usize>>,
    }
    impl Search<'_> {
        fn visit(&mut self, node: usize) {
            self.index[node] = Some(self.next);
            self.low[node] = self.next;
            self.next += 1;
            self.stack.push(node);
            self.on_stack[node] = true;
            for &dependency in &self.depends[node] {
                match self.index[dependency] {
                    None => {
                        self.visit(dependency);
                        self.low[node] = self.low[node].min(self.low[dependency]);
                    }
                    Some(index) if self.on_stack[dependency] => {
                        self.low[node] = self.low[node].min(index);
                    }
                    Some(_) => {}
                }
            }
            if Some(self.low[node]) == self.index[node] {
                let mut component = Vec::new();
                while let Some(member) = self.stack.pop() {
                    self.on_stack[member] = false;
                    component.push(member);
                    if member == node {
                        break;
                    }
                }
                self.components.push(component);
            }
        }
    }
    let mut search = Search {
        depends,
        index: vec![None; depends.len()],
        low: vec![0; depends.len()],
        on_stack: vec![false; depends.len()],
        stack: Vec::new(),
        next: 0,
        components: Vec::new(),
    };
    for node in 0..depends.len() {
        if search.index[node].is_none() {
            search.visit(node);
        }
    }
    search.components
}

impl PartialOrd for ModelNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.input, &self.main, &self.accessors, &self.rules)
            .partial_cmp(&(&other.input, &other.main, &other.accessors, &other.rules))
            .filter(|ordering| *ordering != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for ModelNode {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.clone().exprs_mut().into_iter().map(|expr| expr.clone()).collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let names = |columns: &[usize]| {
            columns
                .iter()
                .map(|index| self.input.schema().field(*index).name().clone())
                .collect::<Vec<_>>()
                .join(", ")
        };
        write!(f, "Model:")?;
        if self.return_updated {
            write!(f, " return updated rows")?;
        }
        for reference in &self.references {
            write!(
                f,
                " reference {} dimension_by=[{}] measures=[{}]",
                reference.name,
                names(&reference.columns.dimensions),
                names(&reference.columns.measures)
            )?;
        }
        if !self.main.partition.is_empty() {
            write!(f, " partition_by=[{}]", names(&self.main.partition))?;
        }
        write!(
            f,
            " dimension_by=[{}] measures=[{}]",
            names(&self.main.dimensions),
            names(&self.main.measures)
        )?;
        if self.nav == ModelNav::Ignore {
            write!(f, " ignore nav")?;
        }
        if self.unique == ModelUnique::SingleReference {
            write!(f, " unique single reference")?;
        }
        if self.rule_order == ModelRuleOrder::Automatic {
            write!(f, " automatic order")?;
        }
        if let Some(iterate) = &self.iterate {
            write!(f, " iterate ({})", iterate.count)?;
            if let Some(until) = &iterate.until {
                write!(f, " until ({until})")?;
            }
        }
        let rules = self
            .rules
            .iter()
            .map(|rule| {
                format!(
                    "{}[..] = {}",
                    self.input
                        .schema()
                        .field(self.main.measures[rule.measure])
                        .name(),
                    rule.value
                )
            })
            .collect::<Vec<_>>();
        write!(f, " rules=[{}]", rules.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let [input] = <[LogicalPlan; 1]>::try_from(inputs).map_err(|inputs| {
            sqlstate_datafusion_err(
                "XX000",
                format!("Model takes one input, not {}", inputs.len()),
            )
        })?;
        let mut node = self.clone();
        let mut slots = node.exprs_mut();
        if slots.len() != exprs.len() {
            return internal_err!(
                "Model has {} expressions, not {}",
                slots.len(),
                exprs.len()
            );
        }
        for (slot, expr) in slots.iter_mut().zip(exprs) {
            **slot = expr;
        }
        Self::try_new(
            input,
            node.source_column,
            node.main,
            node.nav,
            node.unique,
            node.references,
            node.for_queries,
            node.accessors,
            node.rules,
            node.rule_order,
            node.iterate,
            node.return_updated,
        )
    }
}

/// The field a `PRESENTV` or `PRESENTNNV` accessor reads.
pub fn presence_field() -> FieldRef {
    Arc::new(Field::new("present", DataType::Boolean, false))
}

/// The field `ITERATION_NUMBER` reads.
pub fn iteration_number_field() -> FieldRef {
    Arc::new(Field::new("iteration_number", DataType::Int64, false))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{EmptyRelation, col, lit};
    use arrow::datatypes::Schema;

    fn relation() -> LogicalPlan {
        let schema = Schema::new(vec![
            Field::new("p", DataType::Utf8, true),
            Field::new("d", DataType::Int64, true),
            Field::new("m", DataType::Int64, true),
            Field::new("w", DataType::Int64, true),
        ]);
        LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(schema).unwrap()),
        })
    }

    fn cell(measure: usize, coordinate: Expr) -> (ModelAccessor, FieldRef) {
        (
            ModelAccessor::Cell {
                model: ModelId::Main,
                measure,
                coordinates: vec![ModelCoordinate {
                    value: coordinate,
                    equality: false,
                }],
                current: false,
            },
            Arc::new(Field::new("m", DataType::Int64, true)),
        )
    }

    fn positional(measure: usize, coordinate: i64, value: Expr) -> ModelRule {
        ModelRule {
            measure,
            mode: ModelRuleMode::Upsert,
            target: ModelTarget::Cells(vec![ModelTargetSelector::Cells(ModelSelector::Value(
                ModelCoordinate {
                    value: lit(coordinate),
                    equality: false,
                },
            ))]),
            order_by: vec![],
            value,
        }
    }

    fn read(index: usize) -> Expr {
        ModelNode::accessor_variable(index, Arc::new(Field::new("m", DataType::Int64, true)))
    }

    fn node(
        accessors: Vec<(ModelAccessor, FieldRef)>,
        rules: Vec<ModelRule>,
        rule_order: ModelRuleOrder,
    ) -> ModelNode {
        ModelNode::try_new(
            relation(),
            None,
            ModelColumns {
                partition: vec![0],
                dimensions: vec![1],
                measures: vec![2, 3],
            },
            ModelNav::Keep,
            ModelUnique::Dimension,
            vec![],
            vec![],
            accessors,
            rules,
            rule_order,
            None,
            false,
        )
        .unwrap()
    }

    #[test]
    fn the_output_is_partition_dimension_then_measure_columns() {
        let node = node(vec![], vec![], ModelRuleOrder::Sequential);
        let names = node
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["p", "d", "m", "w"]);
        assert!(node.schema().fields().iter().all(|field| field.is_nullable()));
    }

    /// Fact 114 (O2): `m[3] = m[2] + 1, m[2] = m[1] + 1` in AUTOMATIC ORDER
    /// runs the second rule first.
    #[test]
    fn automatic_order_runs_a_rule_after_the_rule_whose_cell_it_reads() {
        let node = node(
            vec![cell(0, lit(2_i64)), cell(0, lit(1_i64))],
            vec![
                positional(0, 3, read(0) + lit(1_i64)),
                positional(0, 2, read(1) + lit(1_i64)),
            ],
            ModelRuleOrder::Automatic,
        );
        assert_eq!(
            node.evaluation_steps().unwrap(),
            vec![ModelStep::Rule(1), ModelStep::Rule(0)]
        );
    }

    /// LANE_R/F24 Q23d: three rules written backwards run as a chain.
    #[test]
    fn automatic_order_runs_a_chain_written_backwards_forwards() {
        let node = node(
            vec![cell(0, lit(3_i64)), cell(0, lit(2_i64)), cell(0, lit(1_i64))],
            vec![
                positional(0, 4, read(0) * lit(10_i64)),
                positional(0, 3, read(1) * lit(10_i64)),
                positional(0, 2, read(2) * lit(10_i64)),
            ],
            ModelRuleOrder::Automatic,
        );
        assert_eq!(
            node.evaluation_steps().unwrap(),
            vec![ModelStep::Rule(2), ModelStep::Rule(1), ModelStep::Rule(0)]
        );
    }

    /// Fact 114 (O3) and LANE_R/F24 Q23e: rules reading each other's cells
    /// are one cycle; an independent rule keeps its written place.
    #[test]
    fn rules_reading_each_others_cells_are_one_cycle() {
        let node = node(
            vec![cell(0, lit(3_i64)), cell(0, lit(2_i64)), cell(0, lit(1_i64))],
            vec![
                positional(0, 2, read(0) + lit(1_i64)),
                positional(0, 3, read(1) + lit(1_i64)),
                positional(0, 4, read(2) + lit(5_i64)),
            ],
            ModelRuleOrder::Automatic,
        );
        assert_eq!(
            node.evaluation_steps().unwrap(),
            vec![ModelStep::Cycle(vec![0, 1]), ModelStep::Rule(2)]
        );
    }

    /// LANE_R/F24 Q23g: a rule reading the cell it assigns is a cycle of its
    /// own, and a rule reading any cell of that measure runs after it.
    #[test]
    fn a_rule_reading_its_own_cell_is_a_cycle_and_its_readers_follow() {
        let automatic = node(
            vec![cell(0, col("d")), cell(0, lit(1_i64))],
            vec![
                positional(1, 1, read(0)),
                positional(0, 1, read(1) + lit(1_i64)),
            ],
            ModelRuleOrder::Automatic,
        );
        assert_eq!(
            automatic.evaluation_steps().unwrap(),
            vec![ModelStep::Cycle(vec![1]), ModelStep::Rule(0)]
        );
        let sequential = node(
            vec![cell(0, lit(1_i64))],
            vec![positional(0, 1, read(0) + lit(1_i64))],
            ModelRuleOrder::Sequential,
        );
        assert_eq!(
            sequential.evaluation_steps().unwrap(),
            vec![ModelStep::Rule(0)]
        );
    }

    /// Two constant cells of one measure are different cells; a constant
    /// cell and a computed one may be the same.
    #[test]
    fn constant_coordinates_tell_cells_apart() {
        let node = node(
            vec![cell(0, lit(5_i64)), cell(0, read(0))],
            vec![
                positional(0, 1, read(0)),
                positional(0, 2, read(1)),
            ],
            ModelRuleOrder::Automatic,
        );
        // Rule 0 reads m[5], which no rule assigns; rule 1 reads m[m[5]],
        // which either rule may assign, rule 1 included.
        assert_eq!(
            node.evaluation_steps().unwrap(),
            vec![ModelStep::Rule(0), ModelStep::Cycle(vec![1])]
        );
    }

    #[test]
    fn rebuilding_from_its_expressions_gives_the_same_node() {
        let node = node(
            vec![cell(0, lit(2_i64))],
            vec![positional(1, 3, read(0) + lit(1_i64))],
            ModelRuleOrder::Sequential,
        );
        let rebuilt = node
            .with_exprs_and_inputs(node.expressions(), vec![node.input.clone()])
            .unwrap();
        assert_eq!(rebuilt, node);
        assert_eq!(node.expressions().len(), 3);
    }

    #[test]
    fn accessor_and_loop_variables_name_their_values() {
        let variable = read(7);
        assert_eq!(ModelNode::accessor_of(&variable), Some(7));
        assert_eq!(ModelNode::accessor_of(&col("m")), None);
        let step = ModelLoopVariable::Step.variable(Arc::new(Field::new(
            "step",
            DataType::Int64,
            true,
        )));
        assert_eq!(ModelLoopVariable::of_expr(&step), Some(ModelLoopVariable::Step));
        assert_eq!(ModelNode::accessor_of(&step), None);
    }
}
