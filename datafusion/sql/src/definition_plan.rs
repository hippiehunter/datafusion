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

//! Plan nodes that keep what a query wrote where execution planning keeps
//! only its effect.
//!
//! Execution planning inlines a common table expression into every
//! reference to it, which leaves nothing to tell a CTE reference from a
//! derived table and drops a CTE nothing references, and it renames the
//! columns of a `FROM` item written with a column alias list by a projection
//! no different from a derived table's own. A provider that plans a stored
//! definition to print it back as SQL
//! ([`ContextProvider::plans_definitions_as_written`]) gets these nodes
//! instead: [`WithQuery`] over the query that owns a `WITH` list, a
//! [`CteReference`] leaf wherever the query reads one of its items, and an
//! [`AliasedRelation`] over a `FROM` item with a column alias list, a
//! [`FunctionRelation`] over table functions before their expansion as lists
//! and unnesting loses their SQL identities, and a [`SampledRelation`] over
//! a table read under `TABLESAMPLE`, where execution planning keeps only the
//! provider's sampling predicate, and a [`WindowClause`] under the windows of
//! a query level that writes a WINDOW clause, where execution planning keeps
//! only the windows its calls run over. A set-returning function called in an
//! expression is a [`SetReturningCall`], where execution planning expands it
//! into the lists an `Unnest` walks, and a row compared with a sub-select is
//! a [`RowSublink`](crate::row_sublink::RowSublink), where execution planning
//! puts the subquery that compares them. The plan is for reading; nothing
//! executes it.
//!
//! [`ContextProvider::plans_definitions_as_written`]: crate::planner::ContextProvider::plans_definitions_as_written

use std::any::Any;
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    DFSchema, DFSchemaRef, Result, TableReference, internal_err, not_impl_err,
    sqlstate_datafusion_err,
};
use datafusion_expr::builder::subquery_alias;
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::logical_plan::written_dml::{
    WrittenAssignment, WrittenConflict, WrittenConflictAction, WrittenConflictTarget,
    WrittenDml, WrittenDmlOp, WrittenMerge, WrittenMergeAction, WrittenMergeClause,
    WrittenMergeKind, WrittenOverriding, WrittenSource, WrittenValue,
};
use datafusion_expr::utils::is_system_column;
use datafusion_expr::{
    ColumnarValue, Expr, Extension, LogicalPlan, LogicalPlanBuilder, ReturnFieldArgs,
    RoutineMark, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SortExpr,
    UserDefinedLogicalNode, UserDefinedLogicalNodeCore, Volatility, WindowFrame,
};
use sqlparser::ast::{
    Assignment, AssignmentTarget, ConflictTarget as SQLConflictTarget, Delete,
    Expr as SQLExpr, FromTable, Ident, Insert, MergeAction, MergeClauseKind, MergeInsertExpr,
    MergeInsertKind, ObjectName, OnConflict, OnConflictAction, OnInsert, OutputClause,
    OverridingKind, Query, ReturningClause, SetExpr, Statement, TableObject,
    TableWithJoins, Update, UpdateTableFromKind,
};

use crate::dml_carry::{ReturningList, ReturningScope, ReturningStatement};
use crate::planner::{PlannerContext, SqlToRel, TableSampleMethod};
use crate::rule_action::{
    DmlRuleMode, DmlRulePlanning, RULE_NEW_RELATION, RULE_OLD_RELATION, RuleRows, RuleScope,
};
use crate::values::is_default_identifier;

/// Metadata on a definition-only window expression: `between` or `short`.
pub const WINDOW_FRAME_SYNTAX_METADATA_KEY: &str = "datafusion.window_frame_syntax";

/// The explicit empty GROUP BY clause, which has the same grouping effect
/// as an ungrouped aggregate but must remain visible in a stored definition.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct EmptyGrouping {
    input: LogicalPlan,
}
impl EmptyGrouping {
    pub fn new(input: LogicalPlan) -> Self {
        Self { input }
    }
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }
    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}
impl UserDefinedLogicalNodeCore for EmptyGrouping {
    fn name(&self) -> &str {
        "EmptyGrouping"
    }
    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }
    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }
    fn expressions(&self) -> Vec<Expr> {
        vec![]
    }
    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "EmptyGrouping")
    }
    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || inputs.len() != 1 {
            return internal_err!("EmptyGrouping requires no expressions and one input");
        }
        Ok(Self::new(inputs.remove(0)))
    }
}

/// A `SEARCH` clause of a recursive `WITH` item.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct CteSearch {
    pub breadth_first: bool,
    pub columns: Vec<String>,
    pub sequence_column: String,
}

/// A `CYCLE` clause of a recursive `WITH` item. The mark values are the
/// constants the query wrote (or `TRUE`/`FALSE` when it wrote none),
/// converted to the mark column's type.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct CteCycle {
    pub columns: Vec<String>,
    pub mark_column: String,
    pub mark_value: Expr,
    pub mark_default: Expr,
    pub path_column: String,
}

/// One item of a `WITH` list: its name and the clauses around its query.
/// An item whose query reads itself has the `UNION` of its non-recursive and
/// recursive terms as its query, each term as written.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct CteItem {
    pub name: String,
    /// The column names written after the item's name; empty when none were.
    pub column_names: Vec<String>,
    /// `Some(true)` for `AS MATERIALIZED`, `Some(false)` for
    /// `AS NOT MATERIALIZED`.
    pub materialized: Option<bool>,
    pub search: Option<CteSearch>,
    pub cycle: Option<CteCycle>,
}

/// A query with its `WITH` list. The items are in the order PostgreSQL keeps
/// them: as written, except that a `WITH RECURSIVE` list puts each item after
/// the items it reads. The inputs are the query, then each item's query.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WithQuery {
    /// Whether the list was written `WITH RECURSIVE`.
    pub recursive: bool,
    pub items: Vec<CteItem>,
    inputs: Vec<LogicalPlan>,
}

impl WithQuery {
    /// `query` under the list `items`, each with its query.
    pub fn new(
        recursive: bool,
        items: Vec<(CteItem, LogicalPlan)>,
        query: LogicalPlan,
    ) -> Self {
        let mut inputs = Vec::with_capacity(items.len() + 1);
        inputs.push(query);
        let items = items
            .into_iter()
            .map(|(item, plan)| {
                inputs.push(plan);
                item
            })
            .collect();
        Self {
            recursive,
            items,
            inputs,
        }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The query that owns the list.
    pub fn query(&self) -> &LogicalPlan {
        &self.inputs[0]
    }

    /// Each item with its query.
    pub fn items_with_plans(&self) -> impl Iterator<Item = (&CteItem, &LogicalPlan)> {
        self.items.iter().zip(&self.inputs[1..])
    }

    fn mark_exprs(&self) -> Vec<Expr> {
        self.items
            .iter()
            .filter_map(|item| item.cycle.as_ref())
            .flat_map(|cycle| [cycle.mark_value.clone(), cycle.mark_default.clone()])
            .collect()
    }
}

impl PartialOrd for WithQuery {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self.recursive, &self.items)
            .partial_cmp(&(other.recursive, &other.items))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for WithQuery {
    fn name(&self) -> &str {
        "WithQuery"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        self.inputs.iter().collect()
    }

    fn schema(&self) -> &DFSchemaRef {
        self.query().schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.mark_exprs()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let names = self
            .items
            .iter()
            .map(|item| item.name.as_str())
            .collect::<Vec<_>>();
        write!(
            f,
            "WithQuery: {}{}",
            if self.recursive { "RECURSIVE " } else { "" },
            names.join(", ")
        )
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if inputs.len() != self.inputs.len() {
            return internal_err!(
                "WithQuery has {} inputs, not {}",
                self.inputs.len(),
                inputs.len()
            );
        }
        let mut marks = exprs.into_iter();
        let mut items = self.items.clone();
        for cycle in items.iter_mut().filter_map(|item| item.cycle.as_mut()) {
            let (Some(mark_value), Some(mark_default)) = (marks.next(), marks.next())
            else {
                return internal_err!("WithQuery lost a CYCLE clause's mark values");
            };
            cycle.mark_value = mark_value;
            cycle.mark_default = mark_default;
        }
        Ok(Self {
            recursive: self.recursive,
            items,
            inputs,
        })
    }
}

/// A read of the `WITH` item `name`, whose columns the schema names as the
/// item's columns qualified by the item's name.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CteReference {
    pub name: String,
    schema: DFSchemaRef,
}

impl CteReference {
    pub fn new(name: String, schema: DFSchemaRef) -> Self {
        Self { name, schema }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }
}

impl PartialOrd for CteReference {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        self.name
            .partial_cmp(&other.name)
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for CteReference {
    fn name(&self) -> &str {
        "CteReference"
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

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "CteReference: {}", self.name)
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        if !exprs.is_empty() || !inputs.is_empty() {
            return internal_err!("CteReference is a leaf without expressions");
        }
        Ok(self.clone())
    }
}

/// A `FROM` item written `input AS alias(column, ...)`. Its schema names the
/// input's columns by the list, the columns past its end by their own names
/// (made distinct from the listed ones), all qualified by the alias.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AliasedRelation {
    pub alias: TableReference,
    input: LogicalPlan,
    schema: DFSchemaRef,
}

impl AliasedRelation {
    /// `input` under `alias`, its columns named `column_names` in order.
    pub fn try_new(
        alias: TableReference,
        input: LogicalPlan,
        column_names: Vec<String>,
    ) -> Result<Self> {
        let schema = renamed_schema(&alias, input.schema(), column_names)?;
        Ok(Self {
            alias,
            input,
            schema,
        })
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The relation the alias names.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }
}

fn renamed_schema(
    alias: &TableReference,
    input: &DFSchema,
    column_names: Vec<String>,
) -> Result<DFSchemaRef> {
    if column_names.len() != input.fields().len() {
        return internal_err!(
            "a relation of {} columns named by {} names",
            input.fields().len(),
            column_names.len()
        );
    }
    let fields = input
        .fields()
        .iter()
        .zip(column_names)
        .map(|(field, name)| Field::clone(field).with_name(name))
        .collect::<Vec<_>>();
    let schema = DFSchema::try_from_qualified_schema(
        alias.clone(),
        &Schema::new_with_metadata(fields, input.metadata().clone()),
    )?
    .with_functional_dependencies(input.functional_dependencies().clone())?;
    Ok(Arc::new(schema))
}

impl PartialOrd for AliasedRelation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.alias, &self.input)
            .partial_cmp(&(&other.alias, &other.input))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for AliasedRelation {
    fn name(&self) -> &str {
        "AliasedRelation"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        Vec::new()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let names = self
            .schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect::<Vec<_>>();
        write!(f, "AliasedRelation: {}({})", self.alias, names.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true, true) =
            (inputs.pop(), inputs.is_empty(), exprs.is_empty())
        else {
            return internal_err!("AliasedRelation has one input and no expressions");
        };
        let column_names = self
            .schema
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        Self::try_new(self.alias.clone(), input, column_names)
    }
}

/// One bound table-function call, before its execution expansion as lists.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FunctionRelationCall {
    pub name: String,
    /// The overload selected by the provider, if the call binds a user routine.
    pub function: Option<Arc<ScalarUDF>>,
    /// The catalog routine the provider bound the call to, for a call it
    /// expands itself rather than call `function`.
    pub routine: Option<RoutineMark>,
    pub args: Vec<Expr>,
    pub column_definitions: Vec<FieldRef>,
}

/// The calls of one function FROM item. The input supplies the analyzed
/// output schema; the calls retain the SQL identities that list expansion
/// and a shared Unnest cannot recover. Calls of ROWS FROM must remain one
/// item so their outputs are zipped and padded, rather than cross joined.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct FunctionRelation {
    pub calls: Vec<FunctionRelationCall>,
    pub with_ordinality: bool,
    input: LogicalPlan,
}

impl FunctionRelation {
    pub fn new(
        input: LogicalPlan,
        calls: Vec<FunctionRelationCall>,
        with_ordinality: bool,
    ) -> Self {
        Self {
            calls,
            with_ordinality,
            input,
        }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    fn call_arguments(&self) -> Vec<Expr> {
        self.calls
            .iter()
            .flat_map(|call| call.args.iter().cloned())
            .collect()
    }
}

impl PartialOrd for FunctionRelation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let names = self.calls.iter().map(|call| &call.name).collect::<Vec<_>>();
        let other_names = other
            .calls
            .iter()
            .map(|call| &call.name)
            .collect::<Vec<_>>();
        (
            self.with_ordinality,
            names,
            self.call_arguments(),
            &self.input,
        )
            .partial_cmp(&(
                other.with_ordinality,
                other_names,
                other.call_arguments(),
                &other.input,
            ))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for FunctionRelation {
    fn name(&self) -> &str {
        "FunctionRelation"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        self.call_arguments()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let names = self
            .calls
            .iter()
            .map(|call| call.name.as_str())
            .collect::<Vec<_>>();
        write!(f, "FunctionRelation: {}", names.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true) = (inputs.pop(), inputs.is_empty()) else {
            return internal_err!("FunctionRelation has one input");
        };
        let argument_count = self.calls.iter().map(|call| call.args.len()).sum::<usize>();
        if exprs.len() != argument_count {
            return internal_err!(
                "FunctionRelation has {} arguments, not {}",
                argument_count,
                exprs.len()
            );
        }
        let mut calls = self.calls.clone();
        for (argument, expr) in
            calls.iter_mut().flat_map(|call| &mut call.args).zip(exprs)
        {
            *argument = expr;
        }
        Ok(Self::new(input, calls, self.with_ordinality))
    }
}

/// A table read under `TABLESAMPLE method (percentage) [REPEATABLE (seed)]`:
/// the scan of the table, the method, and the argument and seed as the query
/// wrote them. Its rows are the scan's, so its schema is the scan's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SampledRelation {
    pub method: TableSampleMethod,
    pub percentage: Expr,
    pub repeatable: Option<Expr>,
    input: LogicalPlan,
}

impl SampledRelation {
    pub fn new(
        input: LogicalPlan,
        method: TableSampleMethod,
        percentage: Expr,
        repeatable: Option<Expr>,
    ) -> Self {
        Self {
            method,
            percentage,
            repeatable,
            input,
        }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The scan of the sampled table.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }
}

impl PartialOrd for SampledRelation {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (self.method, &self.percentage, &self.repeatable, &self.input)
            .partial_cmp(&(
                other.method,
                &other.percentage,
                &other.repeatable,
                &other.input,
            ))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for SampledRelation {
    fn name(&self) -> &str {
        "SampledRelation"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    fn expressions(&self) -> Vec<Expr> {
        let mut exprs = vec![self.percentage.clone()];
        exprs.extend(self.repeatable.clone());
        exprs
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "SampledRelation: {:?}", self.method)
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true) = (inputs.pop(), inputs.is_empty()) else {
            return internal_err!("SampledRelation has one input");
        };
        let expected = 1 + usize::from(self.repeatable.is_some());
        if exprs.len() != expected {
            return internal_err!(
                "SampledRelation has {} expressions, not {}",
                expected,
                exprs.len()
            );
        }
        let mut exprs = exprs.into_iter();
        let (Some(percentage), repeatable) = (exprs.next(), exprs.next()) else {
            return internal_err!("SampledRelation lost its percentage");
        };
        Ok(Self::new(input, self.method, percentage, repeatable))
    }
}

/// One window of a query level's WINDOW clause, as the clause defines it.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Hash)]
pub struct WindowDefinition {
    /// The window's name.
    pub name: String,
    /// The earlier window `name AS (base ...)` copies.
    pub base: Option<String>,
    /// The PARTITION BY keys: the base window's when the definition copies
    /// one, which may not write its own.
    pub partition_by: Vec<Expr>,
    /// The ORDER BY keys, the base window's when `order_copied`.
    pub order_by: Vec<SortExpr>,
    /// Whether the ORDER BY is the one the base window wrote, which a
    /// definition that writes none copies.
    pub order_copied: bool,
    /// The frame clause the definition wrote, `None` where it wrote none.
    pub frame: Option<WindowFrame>,
    /// Whether the written frame used BETWEEN rather than the short form.
    pub frame_between: bool,
}

/// A query level's WINDOW clause over the rows its windows read: the rows
/// after grouping and HAVING. Execution planning keeps only the windows a
/// call runs over, folded into each call; this keeps every window the
/// clause defines, used or not, and what each wrote. Its rows are its
/// input's.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WindowClause {
    pub windows: Vec<WindowDefinition>,
    input: LogicalPlan,
}

impl WindowClause {
    pub fn new(input: LogicalPlan, windows: Vec<WindowDefinition>) -> Self {
        Self { windows, input }
    }

    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The rows the windows read.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// The window the clause names `name`.
    pub fn window(&self, name: &str) -> Option<&WindowDefinition> {
        self.windows.iter().find(|window| window.name == name)
    }
}

impl PartialOrd for WindowClause {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (&self.windows, &self.input)
            .partial_cmp(&(&other.windows, &other.input))
            .filter(|cmp| *cmp != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for WindowClause {
    fn name(&self) -> &str {
        "WindowClause"
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        self.input.schema()
    }

    /// Each window's PARTITION BY keys, then its ORDER BY keys.
    fn expressions(&self) -> Vec<Expr> {
        self.windows
            .iter()
            .flat_map(|window| {
                window
                    .partition_by
                    .iter()
                    .cloned()
                    .chain(window.order_by.iter().map(|sort| sort.expr.clone()))
            })
            .collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let names = self
            .windows
            .iter()
            .map(|window| window.name.as_str())
            .collect::<Vec<_>>();
        write!(f, "WindowClause: {}", names.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        mut inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let (Some(input), true) = (inputs.pop(), inputs.is_empty()) else {
            return internal_err!("WindowClause has one input");
        };
        let expected = self
            .windows
            .iter()
            .map(|window| window.partition_by.len() + window.order_by.len())
            .sum::<usize>();
        if exprs.len() != expected {
            return internal_err!(
                "WindowClause has {} expressions, not {}",
                expected,
                exprs.len()
            );
        }
        let mut exprs = exprs.into_iter();
        let windows = self
            .windows
            .iter()
            .map(|window| WindowDefinition {
                partition_by: exprs.by_ref().take(window.partition_by.len()).collect(),
                order_by: window
                    .order_by
                    .iter()
                    .zip(exprs.by_ref())
                    .map(|(sort, expr)| sort.with_expr(expr))
                    .collect(),
                ..window.clone()
            })
            .collect();
        Ok(Self::new(input, windows))
    }
}

/// A call of the set-returning function `name` in an expression, as the
/// query wrote it: the function's name and its arguments before the
/// provider expands the call into lists, typed as one row of the function's
/// result. Its arguments are those the provider bound to the function's
/// parameters, as a [`FunctionRelationCall`]'s are, and take no coercion
/// here. It is never evaluated.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SetReturningCall {
    name: String,
    row: FieldRef,
    signature: Signature,
}

impl SetReturningCall {
    /// The call of `name` whose rows are each a value of `row`.
    pub fn new(name: String, row: FieldRef) -> Self {
        Self {
            name,
            row,
            signature: Signature::user_defined(Volatility::Volatile),
        }
    }

    /// The call over `args`, bound to the catalog routine `routine`, if the
    /// provider bound it to one.
    pub fn call(self, routine: Option<RoutineMark>, args: Vec<Expr>) -> Expr {
        let function = ScalarUDF::new_from_impl(self);
        let function = match routine {
            Some(routine) => function.as_routine(routine),
            None => function,
        };
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(function),
            args))
    }

    /// The written call `function` is, when it is one.
    pub fn of(function: &ScalarFunction) -> Option<&Self> {
        function.func.inner().as_any().downcast_ref::<Self>()
    }
}

impl ScalarUDFImpl for SetReturningCall {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        &self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(self.row.data_type().clone())
    }

    fn return_field_from_args(&self, _args: ReturnFieldArgs) -> Result<FieldRef> {
        Ok(Arc::new(self.row.as_ref().clone().with_name(&self.name)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!(
            "the set-returning call {} of a plan planned as written is not evaluated",
            self.name
        )
    }
}

/// The node `plan` is, when it is one of this module's.
pub fn as_definition_node<T: 'static>(plan: &LogicalPlan) -> Option<&T> {
    match plan {
        LogicalPlan::Extension(extension) => {
            let node: &dyn UserDefinedLogicalNode = extension.node.as_ref();
            node.as_any().downcast_ref::<T>()
        }
        _ => None,
    }
}

/// A rewrite rule's `NEW` and `OLD` as a written action reads them: the
/// action binds its own relations with them as its enclosing scope, so only
/// a reference that names `new` or `old` reaches them, and reads them in
/// place once bound.
struct WrittenRuleRows {
    plan: LogicalPlan,
    schema: DFSchemaRef,
}

impl WrittenRuleRows {
    fn of(scope: Option<RuleScope<'_>>) -> Result<Option<Self>> {
        let Some(scope) = scope else {
            return Ok(None);
        };
        if scope.qualification.is_some() {
            return internal_err!(
                "a rule action planned as written is printed apart from its rule's qualification"
            );
        }
        let plan = scope.rows.plan().clone();
        let schema = Arc::clone(plan.schema());
        Ok(Some(Self { plan, schema }))
    }

    /// `expr`, bound with the rows as its enclosing scope, reading the rows'
    /// columns it reads itself as columns of the write's scope. A subquery
    /// of `expr` keeps reading them as its enclosing query's.
    fn read_in_place(&self, expr: Expr) -> Result<Expr> {
        expr.transform(|expr| match expr {
            Expr::OuterReferenceColumn(field, column) => {
                if self.schema.has_column(&column) {
                    Ok(Transformed::yes(Expr::Column(column)))
                } else {
                    Ok(Transformed::no(Expr::OuterReferenceColumn(field, column)))
                }
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
    }
}

fn read_rule_rows(rows: Option<&WrittenRuleRows>, expr: Expr) -> Result<Expr> {
    match rows {
        Some(rows) => rows.read_in_place(expr),
        None => Ok(expr),
    }
}

/// `scope` with the rule rows after it, when the write is a rule action.
fn written_scope(scope: &DFSchema, rows: Option<&WrittenRuleRows>) -> Result<DFSchemaRef> {
    Ok(Arc::new(match rows {
        Some(rows) => scope.join(&rows.schema)?,
        None => scope.clone(),
    }))
}

/// The user columns of a scan of a write's target, in the target's order.
fn target_columns(target: &LogicalPlan) -> Vec<String> {
    target
        .schema()
        .fields()
        .iter()
        .filter(|field| !is_system_column(field))
        .map(|field| field.name().clone())
        .collect()
}

/// The qualifier a write's target is read under: its alias, or its catalog
/// key.
fn target_qualifier(target: &LogicalPlan) -> Result<TableReference> {
    match target {
        LogicalPlan::TableScan(scan) => Ok(scan.table_name.clone()),
        LogicalPlan::SubqueryAlias(alias) => Ok(alias.alias.clone()),
        other => internal_err!("a write's target planned as {}", other.display()),
    }
}

/// The scan a write's target reads, under no alias.
fn target_scan(target: &LogicalPlan) -> Result<LogicalPlan> {
    match target {
        LogicalPlan::TableScan(_) => Ok(target.clone()),
        LogicalPlan::SubqueryAlias(alias) => target_scan(&alias.input),
        other => internal_err!("a write's target planned as {}", other.display()),
    }
}

/// The rows `query` writes when it is a bare `VALUES` list: one PostgreSQL
/// plans as the write's own rows rather than as a query.
fn values_rows(query: &Query) -> Option<&[Vec<SQLExpr>]> {
    let SetExpr::Values(values) = query.body.as_ref() else {
        return None;
    };
    (query.with.is_none()
        && query.order_by.is_none()
        && query.limit_clause.is_none()
        && query.fetch.is_none()
        && query.locks.is_empty())
    .then_some(values.rows.as_slice())
}

/// The rule row a query of a WITH list in `plan` reads, if one does:
/// PostgreSQL refuses a rule action whose WITH queries read `NEW` or `OLD`.
fn refuse_rule_rows_in_with(plan: &LogicalPlan) -> Result<()> {
    let mut read: Option<&'static str> = None;
    plan.apply_with_subqueries(|node| {
        let Some(with) = as_definition_node::<WithQuery>(node) else {
            return Ok(TreeNodeRecursion::Continue);
        };
        for (_, item) in with.items_with_plans() {
            item.apply_with_subqueries(|item_node| {
                item_node.apply_expressions(|expr| {
                    expr.apply(|expr| {
                        if let Expr::OuterReferenceColumn(_, column) = expr
                            && let Some(TableReference::Bare { table }) = &column.relation
                        {
                            if table.as_ref() == RULE_OLD_RELATION {
                                read = Some("OLD");
                                return Ok(TreeNodeRecursion::Stop);
                            }
                            if table.as_ref() == RULE_NEW_RELATION {
                                read = Some("NEW");
                                return Ok(TreeNodeRecursion::Stop);
                            }
                        }
                        Ok(TreeNodeRecursion::Continue)
                    })
                })
            })?;
            if read.is_some() {
                return Ok(TreeNodeRecursion::Stop);
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    match read {
        Some(row) => Err(sqlstate_datafusion_err(
            "0A000",
            format!("cannot refer to {row} within WITH query"),
        )),
        None => Ok(()),
    }
}

impl SqlToRel<'_> {
    /// A rewrite rule's qualification and actions planned as written, to be
    /// printed: the qualification bound over `rows` (the rule's `NEW` and
    /// `OLD`, [`RuleRows::stand_in_of`]), each action a [`WrittenDml`] (under
    /// the [`WithQuery`] of its WITH list) reading them by name. An empty
    /// action list is `NOTHING`.
    pub fn plan_rule_as_written(
        &self,
        rows: &RuleRows,
        qualification: Option<&SQLExpr>,
        actions: &[Statement],
        planner_context: &mut PlannerContext,
    ) -> Result<(Option<Expr>, Vec<LogicalPlan>)> {
        if !self.context_provider.plans_definitions_as_written() {
            return internal_err!("a rule is planned as written only to be printed");
        }
        rows.declare_row_sources(planner_context);
        let rows_schema = Arc::clone(rows.plan().schema());
        let qualification = qualification
            .map(|qualification| {
                let expr = self.sql_to_expr_ref(qualification, &rows_schema, planner_context)?;
                self.plan_condition_expr(expr, "WHERE", &rows_schema)
            })
            .transpose()?;
        let rule = DmlRulePlanning {
            scope: Some(RuleScope {
                rows,
                qualification: None,
            }),
            mode: DmlRuleMode::Write,
        };
        let mut planned = Vec::with_capacity(actions.len());
        for action in actions {
            let plan = match action {
                Statement::Insert(insert) => {
                    self.plan_written_insert(insert, rule, planner_context)?
                }
                Statement::Update(update) => {
                    self.plan_written_update(update, rule, planner_context)?
                }
                Statement::Delete(delete) => {
                    self.plan_written_delete(delete, rule, planner_context)?
                }
                // A write under a WITH list: the list's queries read the
                // rule's rows as an enclosing query's, which is refused below.
                Statement::Query(query) => {
                    let depth = planner_context.push_outer_query_schema(Arc::clone(&rows_schema));
                    let plan = self.query_to_plan_ref(query, planner_context);
                    planner_context.pop_outer_query_schema(depth);
                    plan?
                }
                other => {
                    return not_impl_err!(
                        "a rule action must be INSERT, UPDATE, DELETE or NOTHING, not {other}"
                    );
                }
            };
            refuse_rule_rows_in_with(&plan)?;
            planned.push(plan);
        }
        Ok((qualification, planned))
    }

    /// `insert` planned as written ([`WrittenDml`]), as one of a rule's
    /// actions when `rule` gives its rows.
    pub(crate) fn plan_written_insert(
        &self,
        insert: &Insert,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if !matches!(rule.mode, DmlRuleMode::Write) {
            return internal_err!("only a write is planned as written");
        }
        let TableObject::TableName(name) = &insert.table else {
            return not_impl_err!("INSERT INTO a table function planned as written");
        };
        if insert.partitioned.is_some()
            || !insert.after_columns.is_empty()
            || insert.ignore
            || insert.priority.is_some()
            || insert.insert_alias.is_some()
            || !insert.assignments.is_empty()
            || insert.overwrite
            || insert.replace_into
            || insert.error_logging.is_some()
            || !insert.hints.is_empty()
        {
            return not_impl_err!(
                "an INSERT with a clause PostgreSQL has no form of, planned as written"
            );
        }
        if insert.column_targets.is_some() {
            return not_impl_err!(
                "an INSERT writing a subscript or a field of a column, planned as written"
            );
        }
        let rows = WrittenRuleRows::of(rule.scope)?;
        let mut planner_context = outer_planner_context.clone();
        if let Some(rows) = &rows {
            planner_context.push_outer_query_schema(Arc::clone(&rows.schema));
        }
        let target = self.written_insert_target(name, insert.table_alias.as_ref())?;
        let qualifier = target_qualifier(&target)?;
        let table_columns = target_columns(&target);
        let mut written_columns = Vec::with_capacity(insert.columns.len());
        for column in &insert.columns {
            let column = self.written_target_column(&table_columns, &qualifier, column)?;
            if written_columns.contains(&column) {
                return Err(sqlstate_datafusion_err(
                    "42701",
                    format!("column \"{column}\" specified more than once"),
                ));
            }
            written_columns.push(column);
        }
        let (source, width) = match insert.source.as_deref() {
            None => (WrittenSource::DefaultValues, None),
            Some(query) => match values_rows(query) {
                Some(values) => {
                    let empty = DFSchema::empty();
                    // `old.*` and `new.*` are the row's columns, one value
                    // each, as PostgreSQL expands a wildcard in VALUES.
                    let written = values
                        .iter()
                        .map(|row| {
                            let mut written = Vec::with_capacity(row.len());
                            for value in row {
                                let SQLExpr::QualifiedWildcard(name, _) = value else {
                                    written.push(self.written_value(
                                        value,
                                        &empty,
                                        rows.as_ref(),
                                        &mut planner_context,
                                    )?);
                                    continue;
                                };
                                let relation =
                                    self.object_name_to_table_reference(name.clone())?;
                                let Some(columns) = self.relation_columns(
                                    &relation,
                                    &empty,
                                    &planner_context,
                                )?
                                else {
                                    return Err(Self::missing_wildcard_entry_error(
                                        &relation,
                                        Self::reference_start_span(name),
                                    ));
                                };
                                for column in columns {
                                    let column = read_rule_rows(rows.as_ref(), column)?;
                                    written.push(WrittenValue::Expr(column));
                                }
                            }
                            Ok(written)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    let width = written.first().map_or(0, Vec::len);
                    if written.iter().any(|row| row.len() != width) {
                        return Err(sqlstate_datafusion_err(
                            "42601",
                            "VALUES lists must all be the same length",
                        ));
                    }
                    (WrittenSource::Values(written), Some(width))
                }
                None => {
                    // The source's untyped values take the types of the
                    // columns they are assigned to.
                    planner_context.set_resolve_unknowns(false);
                    let planned = self.query_to_plan_ref(query, &mut planner_context)?;
                    let width = planned.schema().fields().len();
                    (WrittenSource::Query(planned), Some(width))
                }
            },
        };
        let columns = match width {
            None => written_columns,
            Some(width) => {
                let named = if written_columns.is_empty() {
                    &table_columns
                } else {
                    &written_columns
                };
                if width > named.len() {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "INSERT has more expressions than target columns",
                    ));
                }
                if !written_columns.is_empty() && width < written_columns.len() {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "INSERT has more target columns than expressions",
                    ));
                }
                named[..width].to_vec()
            }
        };
        let on_conflict = match &insert.on {
            None => None,
            Some(OnInsert::OnConflict(conflict)) => Some(self.written_conflict(
                conflict,
                &target,
                &qualifier,
                &table_columns,
                rows.as_ref(),
                &mut planner_context,
            )?),
            Some(other) => {
                return not_impl_err!("INSERT ... {other} planned as written");
            }
        };
        let returning = self.written_returning(
            insert.returning.as_ref(),
            &target,
            &qualifier,
            target.schema().fields().len(),
            ReturningStatement::Insert,
            rows.as_ref(),
            &mut planner_context,
        )?;
        let overriding = insert.overriding.as_ref().map(|overriding| match overriding {
            OverridingKind::SystemValue => WrittenOverriding::SystemValue,
            OverridingKind::UserValue => WrittenOverriding::UserValue,
        });
        let scope = written_scope(target.schema(), rows.as_ref())?;
        Ok(WrittenDml::try_new(
            WrittenDmlOp::Insert,
            target,
            Vec::new(),
            rows.map(|rows| rows.plan),
            scope,
            columns,
            overriding,
            Some(source),
            Vec::new(),
            None,
            on_conflict,
            returning,
        )?
        .into_plan())
    }

    /// `update` planned as written ([`WrittenDml`]), as one of a rule's
    /// actions when `rule` gives its rows.
    pub(crate) fn plan_written_update(
        &self,
        update: &Update,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if !matches!(rule.mode, DmlRuleMode::Write) {
            return internal_err!("only a write is planned as written");
        }
        if update.for_portion_of.is_some()
            || update.limit.is_some()
            || update.error_logging.is_some()
            || !update.hints.is_empty()
            || !update.table.joins.is_empty()
        {
            return not_impl_err!(
                "an UPDATE with a clause PostgreSQL has no form of, planned as written"
            );
        }
        let rows = WrittenRuleRows::of(rule.scope)?;
        let mut planner_context = outer_planner_context.clone();
        if let Some(rows) = &rows {
            planner_context.push_outer_query_schema(Arc::clone(&rows.schema));
        }
        let target = self.plan_table_with_joins_ref(&update.table, &mut planner_context)?;
        let qualifier = target_qualifier(&target)?;
        let table_columns = target_columns(&target);
        let from: &[TableWithJoins] = match &update.from {
            Some(UpdateTableFromKind::AfterSet(items)) => items,
            None => &[],
        };
        let (binding, relations) =
            self.written_relations(target.clone(), from, &mut planner_context)?;
        let assignments = self.written_assignments(
            &update.assignments,
            &table_columns,
            &qualifier,
            binding.schema(),
            rows.as_ref(),
            &mut planner_context,
        )?;
        let filter = self.written_filter(
            update.selection.as_ref(),
            binding.schema(),
            rows.as_ref(),
            &mut planner_context,
        )?;
        let returning = self.written_returning(
            update.returning.as_ref(),
            &binding,
            &qualifier,
            target.schema().fields().len(),
            ReturningStatement::Update,
            rows.as_ref(),
            &mut planner_context,
        )?;
        let scope = written_scope(binding.schema(), rows.as_ref())?;
        Ok(WrittenDml::try_new(
            WrittenDmlOp::Update,
            target,
            relations,
            rows.map(|rows| rows.plan),
            scope,
            Vec::new(),
            None,
            None,
            assignments,
            filter,
            None,
            returning,
        )?
        .into_plan())
    }

    /// `delete` planned as written ([`WrittenDml`]), as one of a rule's
    /// actions when `rule` gives its rows.
    pub(crate) fn plan_written_delete(
        &self,
        delete: &Delete,
        rule: DmlRulePlanning<'_>,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        if !matches!(rule.mode, DmlRuleMode::Write) {
            return internal_err!("only a write is planned as written");
        }
        if !delete.tables.is_empty()
            || delete.for_portion_of.is_some()
            || !delete.order_by.is_empty()
            || delete.limit.is_some()
            || !delete.hints.is_empty()
        {
            return not_impl_err!(
                "a DELETE with a clause PostgreSQL has no form of, planned as written"
            );
        }
        let table = match &delete.from {
            FromTable::WithFromKeyword(from) | FromTable::WithoutKeyword(from) => match from
                .as_slice()
            {
                [table] if table.joins.is_empty() => table,
                _ => {
                    return not_impl_err!("a DELETE from other than one relation");
                }
            },
        };
        let rows = WrittenRuleRows::of(rule.scope)?;
        let mut planner_context = outer_planner_context.clone();
        if let Some(rows) = &rows {
            planner_context.push_outer_query_schema(Arc::clone(&rows.schema));
        }
        let target = self.plan_table_with_joins_ref(table, &mut planner_context)?;
        let qualifier = target_qualifier(&target)?;
        let using = delete.using.as_deref().unwrap_or_default();
        let (binding, relations) =
            self.written_relations(target.clone(), using, &mut planner_context)?;
        let filter = self.written_filter(
            delete.selection.as_ref(),
            binding.schema(),
            rows.as_ref(),
            &mut planner_context,
        )?;
        let returning = self.written_returning(
            delete.returning.as_ref(),
            &binding,
            &qualifier,
            target.schema().fields().len(),
            ReturningStatement::Delete,
            rows.as_ref(),
            &mut planner_context,
        )?;
        let scope = written_scope(binding.schema(), rows.as_ref())?;
        Ok(WrittenDml::try_new(
            WrittenDmlOp::Delete,
            target,
            relations,
            rows.map(|rows| rows.plan),
            scope,
            Vec::new(),
            None,
            None,
            Vec::new(),
            filter,
            None,
            returning,
        )?
        .into_plan())
    }

    /// The scan of an `INSERT`'s target, by its catalog key, under the alias
    /// the statement gives it.
    fn written_insert_target(&self, name: &ObjectName, alias: Option<&Ident>) -> Result<LogicalPlan> {
        let written = self.object_name_to_table_reference(name.clone())?;
        let resolved = self.context_provider.resolve_table_reference(written)?;
        let source = self.context_provider.get_table_source(resolved.clone())?;
        let scan = LogicalPlanBuilder::scan(resolved, source, None)?.build()?;
        match alias {
            Some(alias) => subquery_alias(
                scan,
                TableReference::bare(self.ident_normalizer.normalize(alias.clone())),
            ),
            None => Ok(scan),
        }
    }

    /// The target column `written` names, by the dialect's folding of it.
    fn written_target_column(
        &self,
        columns: &[String],
        relation: &TableReference,
        written: &Ident,
    ) -> Result<String> {
        let column = self.ident_normalizer.normalize(written.clone());
        if columns.contains(&column) {
            Ok(column)
        } else {
            Err(sqlstate_datafusion_err(
                "42703",
                format!(
                    "column \"{column}\" of relation \"{}\" does not exist",
                    relation.table()
                ),
            ))
        }
    }

    /// The target column an assignment's `name` names: one unqualified
    /// column name.
    fn written_assignment_column(
        &self,
        name: &ObjectName,
        columns: &[String],
        relation: &TableReference,
    ) -> Result<String> {
        match name.0.as_slice() {
            [part] => match part.as_ident() {
                Some(ident) => self.written_target_column(columns, relation, ident),
                None => not_impl_err!("an assignment to {name} planned as written"),
            },
            _ => not_impl_err!(
                "an assignment to a field or a qualified column {name}, planned as written"
            ),
        }
    }

    /// A value `VALUES` row or an assignment writes, bound over `scope`.
    fn written_value(
        &self,
        value: &SQLExpr,
        scope: &DFSchema,
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<WrittenValue> {
        if let SQLExpr::Identifier(ident) = value
            && is_default_identifier(ident)
        {
            return Ok(WrittenValue::Default);
        }
        let expr = self.sql_to_expr_ref(value, scope, planner_context)?;
        Ok(WrittenValue::Expr(read_rule_rows(rows, expr)?))
    }

    /// A `WHERE` condition bound over `scope`.
    fn written_filter(
        &self,
        selection: Option<&SQLExpr>,
        scope: &DFSchema,
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        selection
            .map(|selection| {
                let expr = self.sql_to_expr_ref(selection, scope, planner_context)?;
                let expr = self.plan_condition_expr(expr, "WHERE", scope)?;
                read_rule_rows(rows, expr)
            })
            .transpose()
    }

    /// A `SET` list bound over `scope`, which reads the target's row and the
    /// statement's other relations.
    fn written_assignments(
        &self,
        assignments: &[Assignment],
        columns: &[String],
        relation: &TableReference,
        scope: &DFSchemaRef,
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<WrittenAssignment>> {
        let mut assigned: Vec<String> = Vec::new();
        let mut assign = |column: String| -> Result<String> {
            if assigned.contains(&column) {
                return Err(sqlstate_datafusion_err(
                    "42601",
                    format!("multiple assignments to same column \"{column}\""),
                ));
            }
            assigned.push(column.clone());
            Ok(column)
        };
        let mut written = Vec::with_capacity(assignments.len());
        for assignment in assignments {
            match &assignment.target {
                AssignmentTarget::ColumnName(name) => {
                    let column = assign(self.written_assignment_column(name, columns, relation)?)?;
                    let value = self.written_value(&assignment.value, scope, rows, planner_context)?;
                    written.push(WrittenAssignment::Column { column, value });
                }
                AssignmentTarget::Tuple(names) => {
                    let names = names
                        .iter()
                        .map(|name| self.written_assignment_column(name, columns, relation))
                        .collect::<Result<Vec<_>>>()?;
                    match &assignment.value {
                        SQLExpr::Subquery(query, _) => {
                            let depth = planner_context.push_outer_query_schema(Arc::clone(scope));
                            let planned = self.query_to_plan_ref(query, planner_context);
                            planner_context.pop_outer_query_schema(depth);
                            let planned = planned?;
                            if planned.schema().fields().len() != names.len() {
                                return Err(sqlstate_datafusion_err(
                                    "42601",
                                    "number of columns does not match number of values",
                                ));
                            }
                            let columns = names
                                .into_iter()
                                .map(&mut assign)
                                .collect::<Result<Vec<_>>>()?;
                            written.push(WrittenAssignment::Row {
                                columns,
                                query: planned,
                            });
                        }
                        SQLExpr::Tuple(values, _) => {
                            if values.len() != names.len() {
                                return Err(sqlstate_datafusion_err(
                                    "42601",
                                    "number of columns does not match number of values",
                                ));
                            }
                            for (name, value) in names.into_iter().zip(values) {
                                let column = assign(name)?;
                                let value =
                                    self.written_value(value, scope, rows, planner_context)?;
                                written.push(WrittenAssignment::Column { column, value });
                            }
                        }
                        other => {
                            return not_impl_err!(
                                "a multiple-column assignment from {other}, planned as written"
                            );
                        }
                    }
                }
                other => {
                    return not_impl_err!("an assignment to {other} planned as written");
                }
            }
        }
        Ok(written)
    }

    /// The scan of a write's target joined with its `FROM` or `USING`
    /// `items`, each planned as a `FROM` item: the scope the write's
    /// expressions bind over, and the items as planned.
    fn written_relations(
        &self,
        target: LogicalPlan,
        items: &[TableWithJoins],
        planner_context: &mut PlannerContext,
    ) -> Result<(LogicalPlan, Vec<LogicalPlan>)> {
        let mut binding = target;
        let mut relations = Vec::with_capacity(items.len());
        let enclosing = planner_context.set_outer_from_schema(Some(Arc::clone(binding.schema())));
        for item in items {
            let planned = self.plan_table_with_joins_ref(item, planner_context)?;
            relations.push(planned.clone());
            binding = LogicalPlanBuilder::from(binding).cross_join(planned)?.build()?;
            planner_context.set_outer_from_schema(Some(Arc::clone(binding.schema())));
        }
        planner_context.set_outer_from_schema(enclosing);
        Ok((binding, relations))
    }

    /// An `INSERT`'s `ON CONFLICT` clause planned as written.
    fn written_conflict(
        &self,
        conflict: &OnConflict,
        target: &LogicalPlan,
        qualifier: &TableReference,
        columns: &[String],
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<WrittenConflict> {
        let excluded = subquery_alias(target_scan(target)?, TableReference::bare("excluded"))?;
        let scope = Arc::new(target.schema().join(excluded.schema())?);
        let conflict_target = match &conflict.conflict_target {
            None => WrittenConflictTarget::Any,
            Some(SQLConflictTarget::Columns(written)) => WrittenConflictTarget::Columns {
                columns: written
                    .iter()
                    .map(|column| self.written_target_column(columns, qualifier, column))
                    .collect::<Result<Vec<_>>>()?,
                predicate: None,
            },
            Some(SQLConflictTarget::Inference(inference)) => {
                let mut inferred = Vec::with_capacity(inference.elements.len());
                for element in &inference.elements {
                    match &element.expr {
                        SQLExpr::Identifier(column)
                            if element.collation.is_none()
                                && element.opclass.is_none()
                                && element.options.asc.is_none()
                                && element.options.nulls_first.is_none() =>
                        {
                            inferred.push(self.written_target_column(columns, qualifier, column)?);
                        }
                        _ => {
                            return not_impl_err!(
                                "an ON CONFLICT index element {element}, planned as written"
                            );
                        }
                    }
                }
                WrittenConflictTarget::Columns {
                    columns: inferred,
                    predicate: self.written_filter(
                        inference.predicate.as_ref(),
                        target.schema(),
                        rows,
                        planner_context,
                    )?,
                }
            }
            Some(SQLConflictTarget::OnConstraint(name)) => {
                match name.0.last().and_then(|part| part.as_ident()) {
                    Some(constraint) => WrittenConflictTarget::Constraint(
                        self.ident_normalizer.normalize(constraint.clone()),
                    ),
                    None => return not_impl_err!("ON CONFLICT ON CONSTRAINT {name}"),
                }
            }
        };
        let action = match &conflict.action {
            OnConflictAction::DoNothing => WrittenConflictAction::Nothing,
            OnConflictAction::DoUpdate(update) => WrittenConflictAction::Update {
                assignments: self.written_assignments(
                    &update.assignments,
                    columns,
                    qualifier,
                    &scope,
                    rows,
                    planner_context,
                )?,
                filter: self.written_filter(
                    update.selection.as_ref(),
                    &scope,
                    rows,
                    planner_context,
                )?,
            },
        };
        Ok(WrittenConflict {
            target: conflict_target,
            action,
            excluded,
            scope: written_scope(&scope, rows)?,
        })
    }

    /// A `RETURNING` list bound over `binding`, whose first `target_width`
    /// columns are the target's, read under `target`: each entry under its
    /// output name.
    #[expect(
        clippy::too_many_arguments,
        reason = "the list, the scope it binds in, and the rule rows it reads"
    )]
    fn written_returning(
        &self,
        returning: Option<&ReturningClause>,
        binding: &LogicalPlan,
        target: &TableReference,
        target_width: usize,
        statement: ReturningStatement,
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let Some(returning) = returning else {
            return Ok(Vec::new());
        };
        if returning.bulk_collect || returning.into.is_some() {
            return not_impl_err!("RETURNING ... INTO planned as written");
        }
        let list = ReturningList {
            items: &returning.expressions,
            row_aliases: returning.row_aliases.as_deref().unwrap_or_default(),
        };
        self.written_returning_list(
            list,
            binding,
            target,
            target_width,
            statement,
            rows,
            planner_context,
        )
    }

    /// [`Self::written_returning`] of the list `list`.
    #[expect(
        clippy::too_many_arguments,
        reason = "the list, the scope it binds in, and the rule rows it reads"
    )]
    fn written_returning_list(
        &self,
        list: ReturningList<'_>,
        binding: &LogicalPlan,
        target: &TableReference,
        target_width: usize,
        statement: ReturningStatement,
        rows: Option<&WrittenRuleRows>,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let scope = ReturningScope {
            binding,
            target: target.clone(),
            target_width,
            statement,
        };
        let bound = self.bind_returning(&scope, list, planner_context)?;
        bound
            .exprs
            .into_iter()
            .zip(bound.labels)
            .map(|(expr, label)| Ok(read_rule_rows(rows, expr.unalias())?.alias(label)))
            .collect()
    }

    /// A `MERGE` statement planned as written ([`WrittenDml`] with its
    /// clauses, [`WrittenMerge`]): the target, the source as a `FROM` item,
    /// the join condition over both, each clause's condition and values, and
    /// the `RETURNING` list, which reads the action a row took through
    /// `merge_action()`. A clause acting on rows the source does not match
    /// reads the source's row alone.
    pub(crate) fn plan_written_merge(
        &self,
        statement: &Statement,
        outer_planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let Statement::Merge {
            table,
            source,
            source_joins,
            on,
            clauses,
            output,
            error_logging,
            hints,
            ..
        } = statement
        else {
            return internal_err!("a MERGE planned as written is not a MERGE statement");
        };
        if error_logging.is_some() || !hints.is_empty() {
            return not_impl_err!(
                "a MERGE with a clause PostgreSQL has no form of, planned as written"
            );
        }
        let returning = match output {
            None => None,
            Some(OutputClause::Returning {
                select_items,
                row_aliases,
                into: None,
            }) => Some(ReturningList {
                items: select_items,
                row_aliases: row_aliases.as_deref().unwrap_or_default(),
            }),
            Some(_) => {
                return not_impl_err!(
                    "a MERGE OUTPUT or RETURNING ... INTO clause, planned as written"
                );
            }
        };
        let mut planner_context = outer_planner_context.clone();
        let target = self.plan_table_with_joins_ref(
            &TableWithJoins {
                relation: table.clone(),
                joins: Vec::new(),
            },
            &mut planner_context,
        )?;
        let qualifier = target_qualifier(&target)?;
        let table_columns = target_columns(&target);
        let (binding, relations) = self.written_relations(
            target.clone(),
            &[TableWithJoins {
                relation: source.clone(),
                joins: source_joins.clone(),
            }],
            &mut planner_context,
        )?;
        let source_schema = match relations.as_slice() {
            [source] => Arc::clone(source.schema()),
            _ => return internal_err!("a written MERGE planned other than one source"),
        };
        let condition = self
            .sql_to_expr_ref(on, binding.schema(), &mut planner_context)
            .and_then(|expr| self.plan_condition_expr(expr, "JOIN/ON", binding.schema()))?;
        let mut written = Vec::with_capacity(clauses.len());
        for clause in clauses {
            let kind = match clause.clause_kind {
                MergeClauseKind::Matched => WrittenMergeKind::Matched,
                MergeClauseKind::NotMatched | MergeClauseKind::NotMatchedByTarget => {
                    WrittenMergeKind::NotMatchedByTarget
                }
                MergeClauseKind::NotMatchedBySource => WrittenMergeKind::NotMatchedBySource,
            };
            let scope = match kind {
                WrittenMergeKind::NotMatchedByTarget => &source_schema,
                WrittenMergeKind::Matched | WrittenMergeKind::NotMatchedBySource => {
                    binding.schema()
                }
            };
            let predicate = self.written_filter(
                clause.predicate.as_ref(),
                scope,
                None,
                &mut planner_context,
            )?;
            let action = match &clause.action {
                MergeAction::Delete => WrittenMergeAction::Delete,
                MergeAction::DoNothing => WrittenMergeAction::Nothing,
                MergeAction::Update {
                    assignments,
                    where_clause: None,
                    delete_where: None,
                } => WrittenMergeAction::Update(self.written_assignments(
                    assignments,
                    &table_columns,
                    &qualifier,
                    scope,
                    None,
                    &mut planner_context,
                )?),
                MergeAction::Insert(MergeInsertExpr {
                    column_targets: Some(_),
                    ..
                }) => {
                    return not_impl_err!(
                        "a MERGE action writing a subscript or a field of a column, planned as written"
                    );
                }
                MergeAction::Insert(MergeInsertExpr {
                    columns,
                    column_targets: None,
                    overriding,
                    kind: insert_kind,
                    where_clause: None,
                }) => self.written_merge_insert(
                    columns,
                    overriding.as_ref(),
                    insert_kind,
                    &table_columns,
                    &qualifier,
                    scope,
                    &mut planner_context,
                )?,
                MergeAction::Update { .. } | MergeAction::Insert(_) => {
                    return not_impl_err!(
                        "a MERGE action with an Oracle WHERE or DELETE WHERE clause, planned as written"
                    );
                }
            };
            written.push(WrittenMergeClause {
                kind,
                predicate,
                action,
            });
        }
        let returning = match returning {
            Some(list) => self.written_returning_list(
                list,
                &binding,
                &qualifier,
                target.schema().fields().len(),
                ReturningStatement::Merge,
                None,
                &mut planner_context,
            )?,
            None => Vec::new(),
        };
        let scope = written_scope(binding.schema(), None)?;
        Ok(WrittenDml::try_new(
            WrittenDmlOp::Merge,
            target,
            relations,
            None,
            scope,
            Vec::new(),
            None,
            None,
            Vec::new(),
            Some(condition),
            None,
            returning,
        )?
        .with_merge(WrittenMerge {
            clauses: written,
            action_function: self.merge_action_function(),
        })?
        .into_plan())
    }

    /// A `MERGE` clause's `INSERT` planned as written: the target columns
    /// it names (the target's leading columns when it names none) and its
    /// `VALUES` row, bound over `scope`, the source's row.
    #[expect(
        clippy::too_many_arguments,
        reason = "the INSERT's parts, the target's columns and the scope its values bind in"
    )]
    fn written_merge_insert(
        &self,
        columns: &[Ident],
        overriding: Option<&OverridingKind>,
        kind: &MergeInsertKind,
        table_columns: &[String],
        qualifier: &TableReference,
        scope: &DFSchemaRef,
        planner_context: &mut PlannerContext,
    ) -> Result<WrittenMergeAction> {
        let mut written_columns = Vec::with_capacity(columns.len());
        for column in columns {
            let column = self.written_target_column(table_columns, qualifier, column)?;
            if written_columns.contains(&column) {
                return Err(sqlstate_datafusion_err(
                    "42701",
                    format!("column \"{column}\" specified more than once"),
                ));
            }
            written_columns.push(column);
        }
        let overriding = overriding.map(|overriding| match overriding {
            OverridingKind::SystemValue => WrittenOverriding::SystemValue,
            OverridingKind::UserValue => WrittenOverriding::UserValue,
        });
        let values = match kind {
            MergeInsertKind::DefaultValues => {
                return Ok(WrittenMergeAction::Insert {
                    columns: written_columns,
                    overriding,
                    values: None,
                });
            }
            MergeInsertKind::Values(values) => match values.rows.as_slice() {
                [row] => row
                    .iter()
                    .map(|value| self.written_value(value, scope, None, planner_context))
                    .collect::<Result<Vec<_>>>()?,
                _ => {
                    return Err(sqlstate_datafusion_err(
                        "42601",
                        "a MERGE INSERT writes one VALUES row",
                    ));
                }
            },
            MergeInsertKind::Row => {
                return not_impl_err!("MERGE INSERT ROW planned as written");
            }
        };
        let named = if written_columns.is_empty() {
            table_columns
        } else {
            &written_columns
        };
        if values.len() > named.len() {
            return Err(sqlstate_datafusion_err(
                "42601",
                "INSERT has more expressions than target columns",
            ));
        }
        if !written_columns.is_empty() && values.len() < written_columns.len() {
            return Err(sqlstate_datafusion_err(
                "42601",
                "INSERT has more target columns than expressions",
            ));
        }
        Ok(WrittenMergeAction::Insert {
            columns: named[..values.len()].to_vec(),
            overriding,
            values: Some(values),
        })
    }
}
