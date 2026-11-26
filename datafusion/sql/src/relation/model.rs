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

//! Oracle's MODEL clause, planned into a [`ModelNode`] between its query
//! block's rows and its select list.
//!
//! The block's FROM, WHERE, GROUP BY and HAVING are planned with the model's
//! PARTITION BY, DIMENSION BY and MEASURES expressions as the select list:
//! those are the columns the rows of the model have. The select list and
//! DISTINCT of the block are planned over the node's output, which only the
//! model's columns are in (ORA-32614); the query's ORDER BY reads that
//! output too.
//!
//! A rule's expressions are planned with the clause's scope in
//! [`PlannerContext`] ([`ModelScope`]): there a subscripted measure is a
//! cell, an aggregate call subscripted by dimension selectors ranges over
//! cells, and `CV`, `PRESENTV`, `PRESENTNNV`, `PREVIOUS` and
//! `ITERATION_NUMBER` are the clause's operations, whatever the catalog
//! names. Each plans as a marker call, which [`Canonical`] turns into an
//! accessor of the node, as the node holds its expressions. A column the
//! rule names outside a dimension predicate, an aggregate argument or a
//! rule's ORDER BY is not allowed (ORA-00984).

use std::any::Any;
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, ScalarValue, SchemaError, TableReference,
    internal_err, sqlstate_datafusion_err,
};
use datafusion_expr::expr::{Case, Cast, Placeholder, ScalarFunction};
use datafusion_expr::model::{
    ModelAccessor, ModelColumns, ModelCoordinate, ModelForQuery, ModelForRange, ModelId,
    ModelIterate, ModelLoopVariable, ModelNav, ModelNode, ModelPosition, ModelReference,
    ModelRule, ModelRuleMode, ModelRuleOrder, ModelSelector, ModelTarget,
    ModelTargetSelector, ModelUnique, iteration_number_field, presence_field,
};
use datafusion_expr::select_expr::SelectExpr;
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, Extension, LogicalPlan, LogicalPlanBuilder, Operator,
    ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SortExpr,
    Union, Volatility,
};
use sqlparser::ast::{
    AccessExpr, AstBox, BinaryOperator, Distinct, Expr as SQLExpr, ExprWithAlias, Function,
    FunctionArg, FunctionArgExpr, FunctionArguments, Ident, ObjectNamePart,
    OracleModelCellSelector, OracleModelClause, OracleModelForLoopDirection,
    OracleModelForLoopSelectors, OracleModelMultiColumnForLoopValues, OracleModelNav,
    OracleModelReturnRows, OracleModelRuleMode, OracleModelRuleOrder, OracleModelRuleTarget,
    OracleModelSingleColumnForLoop, OracleModelSingleColumnForLoopValues, OracleModelUnique,
    Query, Select, SelectItem, Subscript, Value,
};

use crate::planner::{PlannerContext, SqlToRel};

fn oradb(sqlstate: &str, code: u32, message: impl AsRef<str>) -> DataFusionError {
    sqlstate_datafusion_err(sqlstate, format!("ORA-{code:05}: {}", message.as_ref()))
}

fn incorrect_cv() -> DataFusionError {
    oradb("42000", 32611, "incorrect use of MODEL CV operator")
}

fn multi_cell_reference() -> DataFusionError {
    oradb("42000", 32622, "illegal multi-cell reference")
}

/// Oracle's ORA-00984: a column where the clause allows none, such as a
/// column of a FROM item of a MODEL query block in the block's select list
/// or ORDER BY.
pub(crate) fn column_not_allowed() -> DataFusionError {
    oradb("42000", 984, "column not allowed here")
}

/// Oracle's ORA-32614: a MODEL query block's select list reads a column
/// the model does not carry.
fn illegal_model_select_expression() -> DataFusionError {
    oradb("42000", 32614, "illegal MODEL SELECT expression")
}

fn invalid_identifier(name: &str) -> DataFusionError {
    oradb("42703", 904, format!("\"{name}\": invalid identifier"))
}

fn not_enough_values() -> DataFusionError {
    oradb("42601", 947, "not enough values")
}

fn invalid_left_side(name: &str) -> DataFusionError {
    oradb(
        "42000",
        32647,
        format!("\"{name}\": invalid measure expression in left hand side of MODEL rule"),
    )
}

fn invalid_iterate() -> DataFusionError {
    oradb("42000", 32607, "invalid ITERATE value in MODEL clause")
}

fn unsupported(feature: &str) -> DataFusionError {
    sqlstate_datafusion_err("0A000", format!("{feature} is not supported in a MODEL clause"))
}

/// The clause of a MODEL query a rule expression is planned in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ModelClause {
    /// A rule's right side, where `CV` reads the assigned cell.
    Right,
    /// A rule's left side and its ORDER BY, where `CV` is not allowed.
    Left,
    /// ITERATE's UNTIL, where `PREVIOUS` is allowed.
    Until,
    /// Inside `PREVIOUS`.
    Previous,
    /// The arguments of an aggregate over cells.
    AggregateArgument,
}

/// What a column of a model is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnRole {
    Partition(usize),
    Dimension(usize),
    Measure(usize),
}

/// A column of a model, as a rule names it.
#[derive(Debug, Clone)]
struct ScopeColumn {
    name: String,
    role: ColumnRole,
    /// The node's input column.
    slot: usize,
}

/// A model's columns by name.
#[derive(Debug, Clone)]
struct ScopeModel {
    name: Option<String>,
    columns: Vec<ScopeColumn>,
}

impl ScopeModel {
    fn column(&self, name: &str) -> Option<&ScopeColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    fn dimension(&self, index: usize) -> Option<&ScopeColumn> {
        self.columns
            .iter()
            .find(|column| column.role == ColumnRole::Dimension(index))
    }

    fn dimension_count(&self) -> usize {
        self.columns
            .iter()
            .filter(|column| matches!(column.role, ColumnRole::Dimension(_)))
            .count()
    }

    fn measure(&self, name: &str) -> Option<usize> {
        match self.column(name)?.role {
            ColumnRole::Measure(index) => Some(index),
            _ => None,
        }
    }
}

/// The models a MODEL clause's rules read.
#[derive(Debug)]
struct ScopeColumns {
    main: ScopeModel,
    references: Vec<ScopeModel>,
    /// The node's input columns the rules read: the main model's, then the
    /// reference models'.
    slots: DFSchema,
    /// The main model's columns unqualified and the reference models'
    /// qualified by their names: what a rule's right side plans against.
    main_schema: DFSchema,
    /// Each reference model's columns unqualified: what a dimension
    /// selector of its cells plans against.
    reference_schemas: Vec<DFSchema>,
}

impl ScopeColumns {
    fn model(&self, model: ModelId) -> Result<&ScopeModel> {
        match model {
            ModelId::Main => Ok(&self.main),
            ModelId::Reference(index) => match self.references.get(index) {
                Some(reference) => Ok(reference),
                None => internal_err!("MODEL has no reference model {index}"),
            },
        }
    }

    fn schema(&self, model: ModelId) -> Result<&DFSchema> {
        match model {
            ModelId::Main => Ok(&self.main_schema),
            ModelId::Reference(index) => match self.reference_schemas.get(index) {
                Some(schema) => Ok(schema),
                None => internal_err!("MODEL has no reference model {index}"),
            },
        }
    }

    fn slot_field(&self, slot: usize) -> FieldRef {
        Arc::clone(self.slots.field(slot))
    }

    fn slot_column(&self, slot: usize) -> Expr {
        Expr::Column(Column::new_unqualified(self.slots.field(slot).name()))
    }

    fn measure_field(&self, model: ModelId, measure: usize) -> Result<FieldRef> {
        let column = self
            .model(model)?
            .columns
            .iter()
            .find(|column| column.role == ColumnRole::Measure(measure));
        match column {
            Some(column) => Ok(self.slot_field(column.slot)),
            None => internal_err!("MODEL has no measure {measure}"),
        }
    }
}

/// The MODEL clause whose rules are being planned.
#[derive(Debug, Clone)]
pub(crate) struct ModelScope {
    columns: Arc<ScopeColumns>,
    clause: ModelClause,
    /// The model and the dimension position of the innermost cell
    /// subscript being planned.
    bracket: Option<(ModelId, usize)>,
}

/// The kind of selector a marker's argument plans.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum SelectorKind {
    Value { equality: bool },
    Predicate,
    Any,
}

/// A MODEL operation as the expression planner returns it, before
/// [`Canonical`] makes it an accessor of the node.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum MarkerKind {
    /// Arguments: the coordinates.
    Cell {
        model: ModelId,
        measure: usize,
        field: FieldRef,
        equality: Vec<bool>,
    },
    /// Arguments: the aggregate call, then one per selector that has an
    /// expression.
    Aggregate { selectors: Vec<SelectorKind> },
    /// Arguments: the cell, the value when present, the value when not.
    Present { not_null: bool },
    CurrentValue {
        position: ModelPosition,
        field: FieldRef,
    },
    /// Arguments: the value.
    Previous,
    IterationNumber,
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct ModelMarker {
    kind: MarkerKind,
    signature: Signature,
}

impl ModelMarker {
    fn call(kind: MarkerKind, args: Vec<Expr>) -> Expr {
        let signature = if args.is_empty() {
            Signature::nullary(Volatility::Volatile)
        } else {
            Signature::variadic_any(Volatility::Volatile)
        };
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_impl(ModelMarker { kind, signature })),
            args,
        ))
    }

    fn of_expr(expr: &Expr) -> Option<(&MarkerKind, &[Expr])> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        call.func
            .inner()
            .as_any()
            .downcast_ref::<ModelMarker>()
            .map(|marker| (&marker.kind, call.args.as_slice()))
    }
}

impl ScalarUDFImpl for ModelMarker {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        match self.kind {
            MarkerKind::Cell { .. } => "model_cell",
            MarkerKind::Aggregate { .. } => "model_cells_aggregate",
            MarkerKind::Present { not_null: false } => "presentv",
            MarkerKind::Present { not_null: true } => "presentnnv",
            MarkerKind::CurrentValue { .. } => "cv",
            MarkerKind::Previous => "previous",
            MarkerKind::IterationNumber => "iteration_number",
        }
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match &self.kind {
            MarkerKind::Cell { field, .. } | MarkerKind::CurrentValue { field, .. } => {
                Ok(field.data_type().clone())
            }
            MarkerKind::IterationNumber => Ok(DataType::Int64),
            MarkerKind::Aggregate { .. } | MarkerKind::Previous => match arg_types.first() {
                Some(data_type) => Ok(data_type.clone()),
                None => internal_err!("{}() has no argument", self.name()),
            },
            MarkerKind::Present { .. } => match arg_types.get(1) {
                Some(data_type) => Ok(data_type.clone()),
                None => internal_err!("{}() has no value argument", self.name()),
            },
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let field = match &self.kind {
            MarkerKind::Cell { field, .. } | MarkerKind::CurrentValue { field, .. } => {
                Arc::clone(field)
            }
            MarkerKind::IterationNumber => iteration_number_field(),
            MarkerKind::Aggregate { .. } | MarkerKind::Previous => {
                match args.arg_fields.first() {
                    Some(field) => Arc::clone(field),
                    None => return internal_err!("{}() has no argument", self.name()),
                }
            }
            MarkerKind::Present { .. } => match args.arg_fields.get(1) {
                Some(field) => Arc::clone(field),
                None => return internal_err!("{}() has no value argument", self.name()),
            },
        };
        Ok(Arc::new(field.as_ref().clone().with_nullable(true)))
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!(
            "{}() was evaluated outside the MODEL clause that names it",
            self.name()
        )
    }
}

/// The columns a canonical expression may read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColumnContext {
    /// None: a rule's value, a coordinate, a FOR loop value, UNTIL.
    Nothing,
    /// The dimensions of the model's candidate cell: a symbolic selector.
    Dimensions(ModelId),
    /// The main model's measures: an aggregate's arguments.
    Measures,
    /// The main model's columns of the assigned cell: a rule's ORDER BY.
    Target,
}

/// Turns planned rule expressions into the node's form: markers become
/// accessors, which the expression reads as their scalar variables, and the
/// columns of the scope become the node's input columns.
struct Canonical<'a> {
    columns: &'a ScopeColumns,
    accessors: Vec<(ModelAccessor, FieldRef)>,
}

impl Canonical<'_> {
    /// The variable that reads `accessor`, which reads NULL where its cell
    /// is absent.
    fn accessor(&mut self, accessor: ModelAccessor, field: FieldRef) -> Expr {
        let field = Arc::new(field.as_ref().clone().with_nullable(true));
        let index = match self
            .accessors
            .iter()
            .position(|(known, _)| *known == accessor)
        {
            Some(index) => index,
            None => {
                self.accessors.push((accessor, Arc::clone(&field)));
                self.accessors.len() - 1
            }
        };
        ModelNode::accessor_variable(index, field)
    }

    fn field_of(&self, expr: &Expr) -> Result<FieldRef> {
        Ok(expr.to_field(&self.columns.slots)?.1)
    }

    /// The field of `model`'s dimension at `position`.
    fn dimension_field(&self, model: ModelId, position: usize) -> Result<FieldRef> {
        match self.columns.model(model)?.dimension(position) {
            Some(dimension) => Ok(self.columns.slot_field(dimension.slot)),
            None => Err(not_enough_values()),
        }
    }

    fn expr(&mut self, expr: Expr, context: ColumnContext) -> Result<Expr> {
        expr.transform_down(|expr| {
            if let Some((kind, args)) = ModelMarker::of_expr(&expr) {
                let kind = kind.clone();
                let args = args.to_vec();
                let accessor = self.marker(kind, args)?;
                return Ok(Transformed::new(accessor, true, TreeNodeRecursion::Jump));
            }
            match expr {
                Expr::Column(column) => Ok(Transformed::yes(self.column(&column, context)?)),
                Expr::AggregateFunction(_) => Err(oradb(
                    "42803",
                    934,
                    "group function is not allowed here",
                )),
                Expr::WindowFunction(_) => Err(oradb(
                    "42000",
                    32643,
                    "invalid use of window function in MODEL rule",
                )),
                Expr::ScalarSubquery(_) | Expr::Exists(_) | Expr::InSubquery(_) => Err(oradb(
                    "42000",
                    32620,
                    "illegal subquery within MODEL rules",
                )),
                Expr::OuterReferenceColumn(..) => {
                    Err(unsupported("a reference to a column of an enclosing query"))
                }
                expr => Ok(Transformed::no(expr)),
            }
        })
        .data()
    }

    /// The input column `column` of the scope names, if `context` allows
    /// it.
    fn column(&self, column: &Column, context: ColumnContext) -> Result<Expr> {
        let model = match (&column.relation, context) {
            (None, ColumnContext::Dimensions(model)) => model,
            (None, _) => ModelId::Main,
            (Some(qualifier), _) => {
                match self
                    .columns
                    .references
                    .iter()
                    .position(|reference| reference.name.as_deref() == Some(qualifier.table()))
                {
                    Some(index) => ModelId::Reference(index),
                    None => return Err(invalid_identifier(&column.flat_name())),
                }
            }
        };
        let Some(found) = self.columns.model(model)?.column(&column.name) else {
            // A rule's ORDER BY names the model's columns only
            // (LANE_R/F24 02_semantics B29).
            return Err(if context == ColumnContext::Target {
                column_not_allowed()
            } else {
                invalid_identifier(&column.name)
            });
        };
        let allowed = match (context, found.role) {
            (ColumnContext::Dimensions(of), ColumnRole::Dimension(_)) => of == model,
            (ColumnContext::Measures, ColumnRole::Measure(_)) => model == ModelId::Main,
            (ColumnContext::Measures, _) => {
                return Err(if model == ModelId::Main {
                    oradb(
                        "42000",
                        32650,
                        format!("\"{}\": invalid measure expression", column.name),
                    )
                } else {
                    oradb(
                        "42000",
                        32639,
                        "Aggregate functions on reference MODELs are not allowed",
                    )
                });
            }
            (ColumnContext::Target, _) => model == ModelId::Main,
            _ => false,
        };
        if !allowed {
            return Err(column_not_allowed());
        }
        Ok(self.columns.slot_column(found.slot))
    }

    fn marker(&mut self, kind: MarkerKind, args: Vec<Expr>) -> Result<Expr> {
        match kind {
            MarkerKind::Cell {
                model,
                measure,
                field,
                equality,
            } => {
                let mut coordinates = Vec::with_capacity(args.len());
                for (position, (value, equality)) in args.into_iter().zip(equality).enumerate()
                {
                    let field = self.dimension_field(model, position)?;
                    let value = self.typed(value, ColumnContext::Nothing, &field)?;
                    coordinates.push((position, value, equality));
                }
                let current = model == ModelId::Main
                    && coordinates.iter().all(|(position, value, equality)| {
                        !equality
                            && ModelNode::accessor_of(value).is_some_and(|index| {
                                self.accessors.get(index).is_some_and(|(accessor, _)| {
                                    *accessor
                                        == ModelAccessor::CurrentValue(
                                            ModelPosition::Dimension(*position),
                                        )
                                })
                            })
                    });
                let coordinates = coordinates
                    .into_iter()
                    .map(|(_, value, equality)| ModelCoordinate { value, equality })
                    .collect();
                Ok(self.accessor(
                    ModelAccessor::Cell {
                        model,
                        measure,
                        coordinates,
                        current,
                    },
                    field,
                ))
            }
            MarkerKind::Aggregate { selectors } => {
                let mut args = args.into_iter();
                let Some(aggregate) = args.next() else {
                    return internal_err!("an aggregate over cells has no call");
                };
                let aggregate = aggregate
                    .map_children(|child| {
                        self.expr(child, ColumnContext::Measures).map(Transformed::yes)
                    })?
                    .data;
                let mut planned = Vec::with_capacity(selectors.len());
                for (position, kind) in selectors.into_iter().enumerate() {
                    planned.push(match kind {
                        SelectorKind::Any => ModelSelector::Any,
                        SelectorKind::Value { equality } => {
                            let Some(value) = args.next() else {
                                return internal_err!("a cell selector has no value");
                            };
                            let field = self.dimension_field(ModelId::Main, position)?;
                            ModelSelector::Value(ModelCoordinate {
                                value: self.typed(value, ColumnContext::Nothing, &field)?,
                                equality,
                            })
                        }
                        SelectorKind::Predicate => {
                            let Some(predicate) = args.next() else {
                                return internal_err!("a cell selector has no predicate");
                            };
                            ModelSelector::Predicate(
                                self.expr(predicate, ColumnContext::Dimensions(ModelId::Main))?,
                            )
                        }
                    });
                }
                let field = self.field_of(&aggregate)?;
                Ok(self.accessor(
                    ModelAccessor::Aggregate {
                        aggregate,
                        selectors: planned,
                    },
                    field,
                ))
            }
            MarkerKind::Present { not_null } => {
                let [cell, present, absent] = <[Expr; 3]>::try_from(args)
                    .map_err(|_| DataFusionError::Internal("PRESENTV takes three arguments".into()))?;
                let cell = self.expr(cell, ColumnContext::Nothing)?;
                let Some(cell) = ModelNode::accessor_of(&cell) else {
                    return internal_err!("PRESENTV's cell is no accessor");
                };
                let present_variable = self.accessor(
                    ModelAccessor::Present { cell, not_null },
                    presence_field(),
                );
                let present = self.expr(present, ColumnContext::Nothing)?;
                let absent = self.expr(absent, ColumnContext::Nothing)?;
                Ok(Expr::Case(Case::new(
                    None,
                    vec![(Box::new(present_variable), Box::new(present))],
                    Some(Box::new(absent)),
                )))
            }
            MarkerKind::CurrentValue { position, field } => {
                Ok(self.accessor(ModelAccessor::CurrentValue(position), field))
            }
            MarkerKind::Previous => {
                let [value] = <[Expr; 1]>::try_from(args)
                    .map_err(|_| DataFusionError::Internal("PREVIOUS takes one argument".into()))?;
                let value = self.expr(value, ColumnContext::Nothing)?;
                let field = self.field_of(&value)?;
                Ok(self.accessor(ModelAccessor::Previous(value), field))
            }
            MarkerKind::IterationNumber => {
                Ok(self.accessor(ModelAccessor::IterationNumber, iteration_number_field()))
            }
        }
    }

    /// `expr` canonical and of `field`'s type.
    fn typed(&mut self, expr: Expr, context: ColumnContext, field: &FieldRef) -> Result<Expr> {
        let expr = self.expr(expr, context)?;
        typed_as(expr, field, &self.columns.slots)
    }
}

/// `expr` of `field`'s type, its declaration (the metadata that carries a
/// declared length or precision) included: an untyped bind takes it, a
/// value of another type or declaration is cast to it. A cell coordinate
/// thereby compares as a value of its dimension.
fn typed_as(expr: Expr, field: &FieldRef, schema: &DFSchema) -> Result<Expr> {
    if let Expr::Placeholder(Placeholder {
        id, field: None, ..
    }) = &expr
    {
        return Ok(Expr::Placeholder(Placeholder::new_with_field(
            id.clone(),
            Some(Arc::clone(field)),
        )));
    }
    let (expr, _) = expr.infer_placeholder_types(schema)?;
    let (_, typed) = expr.to_field(schema)?;
    if typed.data_type() == field.data_type() && typed.metadata() == field.metadata() {
        return Ok(expr);
    }
    Ok(Expr::Cast(Cast::new_from_field(Box::new(expr), Arc::clone(field))))
}

/// The columns `expr` reads outside the MODEL operations in it.
fn columns_outside_markers(expr: &Expr) -> Result<Vec<Column>> {
    let mut columns = Vec::new();
    expr.apply(|expr| {
        if ModelMarker::of_expr(expr).is_some() {
            return Ok(TreeNodeRecursion::Jump);
        }
        if let Expr::Column(column) = expr {
            columns.push(column.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(columns)
}

/// The name a model column takes: its alias, or the column it names.
fn model_column_name(
    planner: &SqlToRel<'_>,
    column: &ExprWithAlias,
) -> Result<String> {
    if let Some(alias) = &column.alias {
        return Ok(planner.ident_normalizer.normalize(alias.clone()));
    }
    match &column.expr {
        SQLExpr::Identifier(ident) => Ok(planner.ident_normalizer.normalize(ident.clone())),
        SQLExpr::CompoundIdentifier(idents) => match idents.last() {
            Some(ident) => Ok(planner.ident_normalizer.normalize(ident.clone())),
            None => internal_err!("an empty compound identifier"),
        },
        _ => Err(oradb("42601", 998, "must name this expression with a column alias")),
    }
}

/// The single name of a call, normalized.
fn call_name(planner: &SqlToRel<'_>, function: &Function) -> Option<String> {
    match function.name.0.as_slice() {
        [ObjectNamePart::Identifier(ident)] => {
            Some(planner.ident_normalizer.normalize(ident.clone()))
        }
        _ => None,
    }
}

/// A call's positional arguments; `None` for any other argument form.
fn call_arguments(function: &Function) -> Option<Vec<&SQLExpr>> {
    match &function.args {
        FunctionArguments::None => Some(vec![]),
        FunctionArguments::List(list) => list
            .args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
                _ => None,
            })
            .collect(),
        FunctionArguments::Subquery(_) => None,
    }
}

/// The coordinates of a cell subscript (`[c1, c2]`).
fn subscript_coordinates(access_chain: &[AccessExpr]) -> Option<Vec<&SQLExpr>> {
    match access_chain {
        [AccessExpr::Subscript(Subscript::Index { index, .. })] => Some(vec![index]),
        [AccessExpr::Subscript(Subscript::IndexList { indexes })] => {
            Some(indexes.iter().collect())
        }
        _ => None,
    }
}

/// The name a cell reference subscripts and the coordinates of its subscript.
/// The parser gives a qualified reference `rt.r[1]` as the root `rt` and the
/// access chain `.r[1]`: it subscripts the name `rt.r`, as written.
fn subscripted_name<'a>(
    root: &'a SQLExpr,
    access_chain: &'a [AccessExpr],
) -> Option<(Cow<'a, SQLExpr>, Vec<&'a SQLExpr>)> {
    match (root, access_chain) {
        (
            SQLExpr::Identifier(qualifier),
            [AccessExpr::Dot(SQLExpr::Identifier(name)), subscript],
        ) => {
            let coordinates = subscript_coordinates(std::slice::from_ref(subscript))?;
            let name =
                SQLExpr::CompoundIdentifier(vec![qualifier.clone(), name.clone()]);
            Some((Cow::Owned(name), coordinates))
        }
        _ => Some((Cow::Borrowed(root), subscript_coordinates(access_chain)?)),
    }
}

/// The Oracle reserved word `ANY` as a dimension selector, which the parser
/// gives as an unquoted identifier: Oracle never reads an unquoted `ANY` as
/// a column.
fn is_any_selector(expr: &SQLExpr) -> bool {
    matches!(expr, SQLExpr::Identifier(Ident { value, quote_style: None, .. })
        if value.eq_ignore_ascii_case("ANY"))
}

/// The iteration count of `ITERATE (n)`: an integer literal. A bind or a
/// negative number is ORA-32607, a fraction ORA-02017, and any other
/// expression is not in Oracle's grammar (ORA-00907; LANE_R/F24 Q26, Q51).
fn iterate_count(expr: &SQLExpr) -> Result<u64> {
    let value = match expr {
        SQLExpr::Value(value) => value,
        SQLExpr::UnaryOp { .. } => return Err(invalid_iterate()),
        _ => return Err(oradb("42601", 907, "missing right parenthesis")),
    };
    let Value::Number(text, _) = &value.value else {
        return Err(invalid_iterate());
    };
    let text = text.to_string();
    if let Ok(count) = text.parse::<u64>() {
        return Ok(count);
    }
    match text.parse::<f64>() {
        Ok(number) if number.fract() != 0.0 => {
            Err(oradb("22023", 2017, "integer value required"))
        }
        _ => Err(invalid_iterate()),
    }
}

/// A MODEL clause's rules as the node holds them, and the FOR loop
/// subqueries they read.
struct PlannedRules {
    accessors: Vec<(ModelAccessor, FieldRef)>,
    rules: Vec<ModelRule>,
    iterate: Option<ModelIterate>,
    for_plans: Vec<LogicalPlan>,
}

/// A selector of one dimension, as planned.
enum PlannedSelector {
    Value { value: Expr, equality: bool },
    Predicate(Expr),
    Any,
}

impl SqlToRel<'_> {
    /// Plans a MODEL query block: its rows, the node, and its select list
    /// and DISTINCT over the node.
    pub(crate) fn oracle_model_to_plan(
        &self,
        select: &Select,
        model: &OracleModelClause,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        // The model's columns, which name the source rows' columns.
        let partition_names = model
            .partition_by
            .iter()
            .map(|column| model_column_name(self, column))
            .collect::<Result<Vec<_>>>()?;
        let dimension_names = model
            .dimension_by
            .iter()
            .map(|column| model_column_name(self, column))
            .collect::<Result<Vec<_>>>()?;
        let measure_names = model
            .measures
            .iter()
            .map(|column| model_column_name(self, column))
            .collect::<Result<Vec<_>>>()?;
        let mut names: Vec<String> = Vec::new();
        for name in partition_names
            .iter()
            .chain(&dimension_names)
            .chain(&measure_names)
        {
            if names.contains(name) {
                return Err(oradb("42701", 957, "duplicate column name"));
            }
            names.push(name.clone());
        }
        let mut source_select = select.clone();
        source_select.projection = model
            .partition_by
            .iter()
            .chain(&model.dimension_by)
            .chain(&model.measures)
            .map(|column| match &column.alias {
                Some(alias) => SelectItem::ExprWithAlias {
                    expr: column.expr.clone(),
                    alias: alias.clone(),
                },
                None => SelectItem::UnnamedExpr(column.expr.clone()),
            })
            .collect();
        source_select.distinct = None;
        source_select.into = None;
        let source = self.select_to_plan_ref(&source_select, None, planner_context)?;
        let block_relations = from_item_range_variables(&source)?;
        let block_columns = from_item_column_names(&source)?;
        // The model's columns are the node's input columns of their names.
        let named = source
            .schema()
            .iter()
            .zip(&names)
            .all(|((qualifier, field), name)| qualifier.is_none() && field.name() == name);
        let source = if named {
            source
        } else {
            let projection = source
                .schema()
                .columns()
                .into_iter()
                .zip(&names)
                .map(|(column, name)| Expr::Column(column).alias(name.as_str()))
                .collect::<Vec<_>>();
            LogicalPlanBuilder::from(source).project(projection)?.build()?
        };

        let main = ScopeModel {
            name: model
                .name
                .as_ref()
                .map(|name| self.ident_normalizer.normalize(name.clone())),
            columns: names
                .iter()
                .enumerate()
                .map(|(slot, name)| ScopeColumn {
                    name: name.clone(),
                    role: if slot < partition_names.len() {
                        ColumnRole::Partition(slot)
                    } else if slot < partition_names.len() + dimension_names.len() {
                        ColumnRole::Dimension(slot - partition_names.len())
                    } else {
                        ColumnRole::Measure(slot - partition_names.len() - dimension_names.len())
                    },
                    slot,
                })
                .collect(),
        };
        let mut slot_fields: Vec<FieldRef> = source
            .schema()
            .fields()
            .iter()
            .zip(&names)
            .map(|(field, name)| Arc::new(field.as_ref().clone().with_name(name)))
            .collect();

        // The reference models: their rows' columns follow the main
        // model's.
        let global_nav = model.global_options.nav;
        let global_unique = model.global_options.unique;
        let mut references = Vec::with_capacity(model.reference_models.len());
        let mut reference_plans = Vec::with_capacity(model.reference_models.len());
        let mut reference_models = Vec::with_capacity(model.reference_models.len());
        for reference in &model.reference_models {
            if !reference.partition_by.is_empty() {
                return Err(oradb(
                    "42601",
                    32616,
                    "missing DIMENSION BY keyword in MODEL clause",
                ));
            }
            let name = self.ident_normalizer.normalize(reference.name.clone());
            if references
                .iter()
                .any(|known: &ScopeModel| known.name.as_deref() == Some(name.as_str()))
            {
                return Err(oradb("42701", 957, "duplicate column name"));
            }
            let query = self.query_to_plan_ref(reference.query.as_ref(), planner_context)?;
            let columns = reference
                .dimension_by
                .iter()
                .chain(&reference.measures)
                .collect::<Vec<_>>();
            let mut reference_columns = Vec::with_capacity(columns.len());
            let mut projection = Vec::with_capacity(columns.len());
            for (position, column) in columns.iter().enumerate() {
                let column_name = model_column_name(self, column)?;
                if reference_columns
                    .iter()
                    .any(|known: &ScopeColumn| known.name == column_name)
                {
                    return Err(oradb("42701", 957, "duplicate column name"));
                }
                let expr = self.sql_to_expr(column.expr.clone(), query.schema(), planner_context)?;
                let slot = slot_fields.len();
                let slot_name = unique_name(&format!("{name}.{column_name}"), &slot_fields);
                let (_, field) = expr.to_field(query.schema())?;
                slot_fields.push(Arc::new(field.as_ref().clone().with_name(&slot_name)));
                projection.push(expr.alias(slot_name));
                reference_columns.push(ScopeColumn {
                    name: column_name,
                    role: if position < reference.dimension_by.len() {
                        ColumnRole::Dimension(position)
                    } else {
                        ColumnRole::Measure(position - reference.dimension_by.len())
                    },
                    slot,
                });
            }
            reference_plans.push(LogicalPlanBuilder::from(query).project(projection)?.build()?);
            let dimensions = reference_columns
                .iter()
                .filter(|column| matches!(column.role, ColumnRole::Dimension(_)))
                .map(|column| column.slot)
                .collect();
            let measures = reference_columns
                .iter()
                .filter(|column| matches!(column.role, ColumnRole::Measure(_)))
                .map(|column| column.slot)
                .collect();
            reference_models.push(ModelReference {
                name: name.clone(),
                columns: ModelColumns {
                    partition: vec![],
                    dimensions,
                    measures,
                },
                nav: nav_of(reference.cell_reference_options.nav.or(global_nav)),
                unique: unique_of(reference.cell_reference_options.unique.or(global_unique)),
            });
            references.push(ScopeModel {
                name: Some(name),
                columns: reference_columns,
            });
        }

        // What the rules plan against.
        let slots = DFSchema::new_with_metadata(
            slot_fields.iter().map(|field| (None, Arc::clone(field))).collect(),
            HashMap::new(),
        )?;
        let mut main_fields: Vec<(Option<TableReference>, FieldRef)> = main
            .columns
            .iter()
            .map(|column| (None, Arc::clone(&slot_fields[column.slot])))
            .collect();
        let mut reference_schemas = Vec::with_capacity(references.len());
        for reference in &references {
            let qualifier = TableReference::bare(reference.name.clone().unwrap_or_default());
            let fields: Vec<FieldRef> = reference
                .columns
                .iter()
                .map(|column| {
                    Arc::new(slot_fields[column.slot].as_ref().clone().with_name(&column.name))
                })
                .collect();
            main_fields.extend(
                fields
                    .iter()
                    .map(|field| (Some(qualifier.clone()), Arc::clone(field))),
            );
            reference_schemas.push(DFSchema::new_with_metadata(
                fields.into_iter().map(|field| (None, field)).collect(),
                HashMap::new(),
            )?);
        }
        let main_schema = DFSchema::new_with_metadata(main_fields, HashMap::new())?;
        let columns = Arc::new(ScopeColumns {
            main,
            references,
            slots,
            main_schema,
            reference_schemas,
        });

        // The rules.
        let enclosing = planner_context.replace_model_scope(None);
        let planned = self.plan_model_rules(model, &columns, planner_context);
        planner_context.replace_model_scope(enclosing);
        let PlannedRules {
            accessors,
            rules,
            iterate,
            for_plans,
        } = planned?;

        // The node's input: the main model's rows alone, or the union of
        // every source's rows, each numbered: the reference models', the
        // FOR loop subqueries', then the main model's.
        let main_columns = ModelColumns {
            partition: (0..partition_names.len()).collect(),
            dimensions: (partition_names.len()..partition_names.len() + dimension_names.len())
                .collect(),
            measures: (partition_names.len() + dimension_names.len()..names.len()).collect(),
        };
        let (input, source_column, for_queries) = if reference_plans.is_empty()
            && for_plans.is_empty()
        {
            (source, None, vec![])
        } else {
            // Each source with the input columns its own columns fill.
            let mut sources: Vec<(LogicalPlan, Vec<(usize, Expr)>)> = Vec::new();
            for (plan, reference) in reference_plans.into_iter().zip(columns.references.iter()) {
                let own = plan
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(&reference.columns)
                    .map(|(column, scope)| (scope.slot, Expr::Column(column)))
                    .collect();
                sources.push((plan, own));
            }
            let mut for_queries = Vec::with_capacity(for_plans.len());
            for (index, plan) in for_plans.into_iter().enumerate() {
                let mut own = Vec::new();
                for (position, (column, field)) in plan
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(plan.schema().fields().iter())
                    .enumerate()
                {
                    let slot_name = unique_name(&format!("for{index}.{position}"), &slot_fields);
                    own.push((slot_fields.len(), Expr::Column(column)));
                    slot_fields.push(Arc::new(field.as_ref().clone().with_name(&slot_name)));
                }
                for_queries.push(ModelForQuery {
                    columns: own.iter().map(|(slot, _)| *slot).collect(),
                });
                sources.push((plan, own));
            }
            let main_own = source
                .schema()
                .columns()
                .into_iter()
                .enumerate()
                .map(|(slot, column)| (slot, Expr::Column(column)))
                .collect();
            sources.push((source, main_own));
            let tag_name = unique_name("model source", &slot_fields);
            let tag_slot = slot_fields.len();
            let mut inputs = Vec::with_capacity(sources.len());
            for (tag, (plan, own)) in sources.into_iter().enumerate() {
                let mut projection = Vec::with_capacity(slot_fields.len() + 1);
                for (slot, field) in slot_fields.iter().enumerate() {
                    let expr = match own.iter().find(|(own_slot, _)| *own_slot == slot) {
                        Some((_, expr)) => expr.clone(),
                        None => Expr::Literal(
                            ScalarValue::try_new_null(field.data_type())?,
                            Some(FieldMetadata::new_from_field(field)),
                        ),
                    };
                    projection.push(expr.alias(field.name().as_str()));
                }
                let tag = i64::try_from(tag).map_err(|_| {
                    DataFusionError::Internal("MODEL has too many sources".to_string())
                })?;
                projection.push(
                    Expr::Literal(ScalarValue::Int64(Some(tag)), None).alias(tag_name.as_str()),
                );
                inputs.push(Arc::new(
                    LogicalPlanBuilder::from(plan).project(projection)?.build()?,
                ));
            }
            (
                LogicalPlan::Union(Union::try_new(inputs)?),
                Some(tag_slot),
                for_queries,
            )
        };

        let nav = nav_of(model.cell_reference_options.nav.or(global_nav));
        let unique = unique_of(model.cell_reference_options.unique.or(global_unique));
        let node = ModelNode::try_new(
            input,
            source_column,
            main_columns,
            nav,
            unique,
            reference_models,
            for_queries,
            accessors,
            rules,
            match model.rule_order {
                Some(OracleModelRuleOrder::Automatic) => ModelRuleOrder::Automatic,
                Some(OracleModelRuleOrder::Sequential) | None => ModelRuleOrder::Sequential,
            },
            iterate,
            model.return_rows == Some(OracleModelReturnRows::Updated),
        )?;
        let plan = LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        });

        // The select list over the model's columns. It and the query's
        // ORDER BY name no FROM item of the block (ORA-00984).
        planner_context.set_model_block_relations(Arc::from(block_relations));
        // A column of the block's rows the model does not carry is no column
        // the select list reads (ORA-32614).
        let prepared = self
            .prepare_select_exprs_ref(&plan, &select.projection, false, planner_context)
            .map_err(|error| {
                if names_missing_column_of(&error, &block_columns) {
                    illegal_model_select_expression()
                } else {
                    error
                }
            })?;
        for item in &prepared.exprs {
            if let SelectExpr::Expression(expr) = item {
                check_model_select_expr(expr, plan.schema())?;
            }
        }
        let plan = self.project(plan, prepared.exprs)?;
        match &select.distinct {
            None => Ok(plan),
            Some(Distinct::Distinct) => LogicalPlanBuilder::from(plan).distinct()?.build(),
            Some(_) => Err(unsupported("DISTINCT ON")),
        }
    }

    /// `value`, which a rule assigns to a cell of the measure of `field`, as
    /// the measure holds it, `value` typed over `schema`: an untyped bind
    /// takes the measure's field, and any other value reaches the measure by
    /// assignment ([`Self::assign_to_column`]), as a value an INSERT writes
    /// into a column of the measure's declaration does, not by a CAST.
    fn assigned_to_measure(
        &self,
        value: Expr,
        field: &FieldRef,
        schema: &DFSchema,
    ) -> Result<Expr> {
        if let Expr::Placeholder(Placeholder {
            id, field: None, ..
        }) = &value
        {
            return Ok(Expr::Placeholder(Placeholder::new_with_field(
                id.clone(),
                Some(Arc::clone(field)),
            )));
        }
        let (value, _) = value.infer_placeholder_types(schema)?;
        self.assign_to_column(value, field, schema)
    }

    /// The rules, ITERATE and the FOR loop subqueries, with the accessors
    /// they read.
    fn plan_model_rules(
        &self,
        model: &OracleModelClause,
        columns: &Arc<ScopeColumns>,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedRules> {
        let mut canonical = Canonical {
            columns: columns.as_ref(),
            accessors: Vec::new(),
        };
        let mut for_plans = Vec::new();
        let mut rules = Vec::with_capacity(model.rules.len());
        for rule in &model.rules {
            let mode = match rule.mode.or(model.rule_mode) {
                Some(OracleModelRuleMode::Update) => ModelRuleMode::Update,
                Some(OracleModelRuleMode::UpsertAll) => ModelRuleMode::UpsertAll,
                Some(OracleModelRuleMode::Upsert) | None => ModelRuleMode::Upsert,
            };
            let (measure, target) = self.model_rule_target(
                &rule.target,
                columns,
                &mut canonical,
                &mut for_plans,
                planner_context,
            )?;
            let left = ModelScope {
                columns: Arc::clone(columns),
                clause: ModelClause::Left,
                bracket: None,
            };
            planner_context.replace_model_scope(Some(left));
            let order_by = self.order_by_to_sort_expr(
                &rule.order_by,
                &columns.main_schema,
                planner_context,
                false,
                None,
            )?;
            let order_by = order_by
                .into_iter()
                .map(|sort| {
                    Ok(SortExpr {
                        expr: canonical.expr(sort.expr, ColumnContext::Target)?,
                        ..sort
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let right = ModelScope {
                columns: Arc::clone(columns),
                clause: ModelClause::Right,
                bracket: None,
            };
            planner_context.replace_model_scope(Some(right));
            let value =
                self.sql_expr_to_logical_expr(&rule.value, &columns.main_schema, planner_context)?;
            let measure_field = columns.measure_field(ModelId::Main, measure)?;
            let value = canonical.expr(value, ColumnContext::Nothing)?;
            let value = self.assigned_to_measure(value, &measure_field, &columns.slots)?;
            rules.push(ModelRule {
                measure,
                mode,
                target,
                order_by,
                value,
            });
        }
        let iterate = match &model.iterate {
            None => None,
            Some(iterate) => {
                let count = iterate_count(&iterate.iterations)?;
                let until = match &iterate.until {
                    None => None,
                    Some(until) => {
                        planner_context.replace_model_scope(Some(ModelScope {
                            columns: Arc::clone(columns),
                            clause: ModelClause::Until,
                            bracket: None,
                        }));
                        let until = self.sql_expr_to_logical_expr(
                            until,
                            &columns.main_schema,
                            planner_context,
                        )?;
                        Some(canonical.expr(until, ColumnContext::Nothing)?)
                    }
                };
                Some(ModelIterate { count, until })
            }
        };
        Ok(PlannedRules {
            accessors: canonical.accessors,
            rules,
            iterate,
            for_plans,
        })
    }

    /// A rule's measure and the cells it assigns.
    fn model_rule_target(
        &self,
        target: &OracleModelRuleTarget,
        columns: &Arc<ScopeColumns>,
        canonical: &mut Canonical<'_>,
        for_plans: &mut Vec<LogicalPlan>,
        planner_context: &mut PlannerContext,
    ) -> Result<(usize, ModelTarget)> {
        let left = ModelScope {
            columns: Arc::clone(columns),
            clause: ModelClause::Left,
            bracket: None,
        };
        let dimension_count = columns.main.dimension_count();
        match target {
            OracleModelRuleTarget::Expr(expr) => {
                let SQLExpr::CompoundFieldAccess {
                    root, access_chain, ..
                } = expr
                else {
                    return Err(invalid_left_side(&expr.to_string()));
                };
                let Some((root, coordinates)) = subscripted_name(root, access_chain)
                else {
                    return Err(invalid_left_side(&expr.to_string()));
                };
                let measure = self.left_measure(&root, columns)?;
                if coordinates.len() != dimension_count {
                    return Err(not_enough_values());
                }
                let mut selectors = Vec::with_capacity(coordinates.len());
                for (position, coordinate) in coordinates.into_iter().enumerate() {
                    let selector = self.model_selector(
                        ModelId::Main,
                        position,
                        coordinate,
                        &left,
                        planner_context,
                    )?;
                    selectors.push(ModelTargetSelector::Cells(canonical_selector(
                        canonical,
                        ModelId::Main,
                        position,
                        selector,
                    )?));
                }
                Ok((measure, ModelTarget::Cells(selectors)))
            }
            OracleModelRuleTarget::ForLoop(assignment) => {
                let measure = self.left_measure(
                    &SQLExpr::Identifier(assignment.measure.clone()),
                    columns,
                )?;
                match &assignment.selectors {
                    OracleModelForLoopSelectors::Items(items) => {
                        if items.len() != dimension_count {
                            return Err(not_enough_values());
                        }
                        let mut selectors = Vec::with_capacity(items.len());
                        for (position, item) in items.iter().enumerate() {
                            selectors.push(match item {
                                OracleModelCellSelector::Expr(coordinate) => {
                                    let selector = self.model_selector(
                                        ModelId::Main,
                                        position,
                                        coordinate,
                                        &left,
                                        planner_context,
                                    )?;
                                    ModelTargetSelector::Cells(canonical_selector(
                                        canonical,
                                        ModelId::Main,
                                        position,
                                        selector,
                                    )?)
                                }
                                OracleModelCellSelector::For(for_loop) => self.model_for_loop(
                                    position,
                                    for_loop,
                                    columns,
                                    canonical,
                                    for_plans,
                                    planner_context,
                                )?,
                            });
                        }
                        Ok((measure, ModelTarget::Cells(selectors)))
                    }
                    OracleModelForLoopSelectors::MultiColumn(for_loop) => {
                        let mut dimensions = Vec::with_capacity(for_loop.dimensions.len());
                        for ident in &for_loop.dimensions {
                            let name = self.ident_normalizer.normalize(ident.clone());
                            match columns.main.column(&name).map(|column| column.role) {
                                Some(ColumnRole::Dimension(index))
                                    if !dimensions.contains(&index) =>
                                {
                                    dimensions.push(index)
                                }
                                _ => return Err(invalid_identifier(&name)),
                            }
                        }
                        if dimensions.len() != dimension_count {
                            return Err(not_enough_values());
                        }
                        match &for_loop.values {
                            OracleModelMultiColumnForLoopValues::Rows(rows) => {
                                planner_context.replace_model_scope(Some(left.clone()));
                                let mut planned = Vec::with_capacity(rows.len());
                                for row in rows {
                                    if row.len() != dimensions.len() {
                                        return Err(not_enough_values());
                                    }
                                    let mut values = Vec::with_capacity(row.len());
                                    for (value, dimension) in row.iter().zip(&dimensions) {
                                        let field = dimension_field(columns, *dimension)?;
                                        let value = self.sql_expr_to_logical_expr(
                                            value,
                                            &columns.main_schema,
                                            planner_context,
                                        )?;
                                        values.push(canonical.typed(
                                            value,
                                            ColumnContext::Nothing,
                                            &field,
                                        )?);
                                    }
                                    planned.push(values);
                                }
                                Ok((
                                    measure,
                                    ModelTarget::ForRows {
                                        dimensions,
                                        rows: planned,
                                    },
                                ))
                            }
                            OracleModelMultiColumnForLoopValues::Query(query) => {
                                let query = self.model_for_query(
                                    query,
                                    &dimensions,
                                    columns,
                                    for_plans,
                                    planner_context,
                                )?;
                                Ok((
                                    measure,
                                    ModelTarget::ForQueryRows { dimensions, query },
                                ))
                            }
                        }
                    }
                }
            }
        }
    }

    /// The main model measure a left side assigns.
    fn left_measure(&self, root: &SQLExpr, columns: &ScopeColumns) -> Result<usize> {
        let name = match root {
            SQLExpr::Identifier(ident) => self.ident_normalizer.normalize(ident.clone()),
            SQLExpr::CompoundIdentifier(idents) => match idents.as_slice() {
                [qualifier, ident] => {
                    let qualifier = self.ident_normalizer.normalize(qualifier.clone());
                    let name = self.ident_normalizer.normalize(ident.clone());
                    if columns.main.name.as_deref() != Some(qualifier.as_str()) {
                        return Err(invalid_left_side(&format!("{qualifier}\".\"{name}")));
                    }
                    name
                }
                _ => return Err(invalid_left_side(&root.to_string())),
            },
            _ => return Err(invalid_left_side(&root.to_string())),
        };
        match columns.main.column(&name).map(|column| column.role) {
            Some(ColumnRole::Measure(index)) => Ok(index),
            Some(_) => Err(invalid_left_side(&name)),
            None => Err(invalid_identifier(&name)),
        }
    }

    /// A `FOR` loop of one dimension.
    fn model_for_loop(
        &self,
        position: usize,
        for_loop: &OracleModelSingleColumnForLoop,
        columns: &Arc<ScopeColumns>,
        canonical: &mut Canonical<'_>,
        for_plans: &mut Vec<LogicalPlan>,
        planner_context: &mut PlannerContext,
    ) -> Result<ModelTargetSelector> {
        let name = self.ident_normalizer.normalize(for_loop.dimension.clone());
        match columns.main.dimension(position) {
            Some(dimension) if dimension.name == name => {}
            _ => {
                return Err(oradb(
                    "42000",
                    32625,
                    "illegal dimension in cell reference predicate",
                ));
            }
        }
        let field = dimension_field(columns, position)?;
        planner_context.replace_model_scope(Some(ModelScope {
            columns: Arc::clone(columns),
            clause: ModelClause::Left,
            bracket: None,
        }));
        match &for_loop.values {
            OracleModelSingleColumnForLoopValues::InList(values) => {
                let mut planned = Vec::with_capacity(values.len());
                for value in values {
                    let value =
                        self.sql_expr_to_logical_expr(value, &columns.main_schema, planner_context)?;
                    planned.push(canonical.typed(value, ColumnContext::Nothing, &field)?);
                }
                Ok(ModelTargetSelector::ForValues(planned))
            }
            OracleModelSingleColumnForLoopValues::InQuery(query) => {
                let query =
                    self.model_for_query(query, &[position], columns, for_plans, planner_context)?;
                Ok(ModelTargetSelector::ForQuery(query))
            }
            OracleModelSingleColumnForLoopValues::Range {
                like,
                from,
                to,
                direction,
                step,
            } => {
                if like.is_some() {
                    return Err(unsupported("a FOR loop with LIKE"));
                }
                let bound = |sql: &SQLExpr,
                                 canonical: &mut Canonical<'_>,
                                 planner_context: &mut PlannerContext|
                 -> Result<(Expr, FieldRef)> {
                    let planned =
                        self.sql_expr_to_logical_expr(sql, &columns.main_schema, planner_context)?;
                    let planned = canonical.expr(planned, ColumnContext::Nothing)?;
                    let (planned, _) = planned.infer_placeholder_types(&columns.slots)?;
                    let planned = match planned {
                        Expr::Placeholder(Placeholder {
                            id, field: None, ..
                        }) => Expr::Placeholder(
                            Placeholder::new_with_field(id, Some(Arc::clone(&field))),
                        ),
                        planned => planned,
                    };
                    let (_, planned_field) = planned.to_field(&columns.slots)?;
                    Ok((planned, planned_field))
                };
                let (from, from_field) = bound(from, canonical, planner_context)?;
                let (to, to_field) = bound(to, canonical, planner_context)?;
                let (step, step_field) = bound(step, canonical, planner_context)?;
                planner_context.replace_model_scope(None);
                let loop_schema = DFSchema::new_with_metadata(
                    vec![
                        (None, Arc::new(from_field.as_ref().clone().with_name(LOOP_VALUE))),
                        (None, Arc::new(to_field.as_ref().clone().with_name(LOOP_TO))),
                        (None, Arc::new(step_field.as_ref().clone().with_name(LOOP_STEP))),
                    ],
                    HashMap::new(),
                )?;
                let loop_ident = |name: &str| SQLExpr::Identifier(Ident::with_quote('"', name));
                let (advance_op, within_op) = match direction {
                    OracleModelForLoopDirection::Increment => {
                        (BinaryOperator::Plus, BinaryOperator::LtEq)
                    }
                    OracleModelForLoopDirection::Decrement => {
                        (BinaryOperator::Minus, BinaryOperator::GtEq)
                    }
                };
                let advance = self.sql_expr_to_logical_expr(
                    &SQLExpr::BinaryOp {
                        op_token: sqlparser::ast::AttachedToken::empty(),
                        left: AstBox::new(loop_ident(LOOP_VALUE)),
                        op: advance_op,
                        right: AstBox::new(loop_ident(LOOP_STEP)),
                    },
                    &loop_schema,
                    planner_context,
                )?;
                let within = self.sql_expr_to_logical_expr(
                    &SQLExpr::BinaryOp {
                        op_token: sqlparser::ast::AttachedToken::empty(),
                        left: AstBox::new(loop_ident(LOOP_VALUE)),
                        op: within_op,
                        right: AstBox::new(loop_ident(LOOP_TO)),
                    },
                    &loop_schema,
                    planner_context,
                )?;
                let nonpositive = self.sql_expr_to_logical_expr(
                    &SQLExpr::BinaryOp {
                        op_token: sqlparser::ast::AttachedToken::empty(),
                        left: AstBox::new(loop_ident(LOOP_STEP)),
                        op: BinaryOperator::LtEq,
                        right: AstBox::new(SQLExpr::Value(
                            Value::Number("0".to_string(), false).with_empty_span(),
                        )),
                    },
                    &loop_schema,
                    planner_context,
                )?;
                let fields = [
                    (LOOP_VALUE, ModelLoopVariable::Value, &from_field),
                    (LOOP_TO, ModelLoopVariable::To, &to_field),
                    (LOOP_STEP, ModelLoopVariable::Step, &step_field),
                ];
                let loop_variables = |expr: Expr| -> Result<Expr> {
                    expr.transform(|expr| match &expr {
                        Expr::Column(column) => match fields
                            .iter()
                            .find(|(name, _, _)| *name == column.name)
                        {
                            Some((_, variable, field)) => Ok(Transformed::yes(
                                variable.variable(Arc::clone(field)),
                            )),
                            None => internal_err!("a FOR loop reads {column}"),
                        },
                        _ => Ok(Transformed::no(expr)),
                    })
                    .data()
                };
                let advance = loop_variables(advance)?;
                let advance = match advance.get_type(&columns.slots)? == *from_field.data_type() {
                    true => advance,
                    false => Expr::Cast(Cast::new_from_field(Box::new(advance), Arc::clone(&from_field))),
                };
                Ok(ModelTargetSelector::ForRange(ModelForRange {
                    from,
                    to,
                    step,
                    advance,
                    within: loop_variables(within)?,
                    nonpositive: loop_variables(nonpositive)?,
                }))
            }
        }
    }

    /// Plans a FOR loop's subquery, whose columns are the values of
    /// `dimensions`, and returns its index among the node's FOR queries.
    fn model_for_query(
        &self,
        query: &Query,
        dimensions: &[usize],
        columns: &Arc<ScopeColumns>,
        for_plans: &mut Vec<LogicalPlan>,
        planner_context: &mut PlannerContext,
    ) -> Result<usize> {
        let enclosing = planner_context.replace_model_scope(None);
        let plan = self.query_to_plan_ref(query, planner_context);
        planner_context.replace_model_scope(enclosing);
        let plan = plan?;
        if plan.schema().fields().len() != dimensions.len() {
            return Err(not_enough_values());
        }
        let mut projection = Vec::with_capacity(dimensions.len());
        for ((column, field), dimension) in plan
            .schema()
            .columns()
            .into_iter()
            .zip(plan.schema().fields().iter())
            .zip(dimensions)
        {
            let target = dimension_field(columns, *dimension)?;
            let value = Expr::Column(column);
            let value = if field.data_type() == target.data_type() {
                value
            } else {
                Expr::Cast(Cast::new_from_field(Box::new(value), Arc::clone(&target)))
            };
            projection.push(value.alias(target.name().as_str()));
        }
        for_plans.push(LogicalPlanBuilder::from(plan).project(projection)?.build()?);
        Ok(for_plans.len() - 1)
    }

    /// The MODEL operation `sql` is, planned as a marker; `None` when it is
    /// none or no MODEL clause's rules are being planned.
    pub(crate) fn model_rule_expr(
        &self,
        sql: &SQLExpr,
        planner_context: &mut PlannerContext,
    ) -> Result<Option<Expr>> {
        let Some(scope) = planner_context.model_scope().cloned() else {
            return Ok(None);
        };
        match sql {
            SQLExpr::Subquery(..) | SQLExpr::Exists { .. } | SQLExpr::InSubquery { .. } => Err(
                oradb("42000", 32620, "illegal subquery within MODEL rules"),
            ),
            SQLExpr::CompoundFieldAccess {
                root, access_chain, ..
            } => {
                let Some((root, coordinates)) = subscripted_name(root, access_chain)
                else {
                    return Ok(None);
                };
                match &*root {
                    aggregate @ SQLExpr::Function(_) => self
                        .model_cells_aggregate(aggregate, &coordinates, &scope, planner_context)
                        .map(Some),
                    root => {
                        let Some((model, measure)) = self.read_measure(root, &scope)? else {
                            return Ok(None);
                        };
                        self.model_cell(model, measure, &coordinates, &scope, planner_context)
                            .map(Some)
                    }
                }
            }
            SQLExpr::Function(function) => {
                let Some(name) = call_name(self, function) else {
                    return Ok(None);
                };
                let operation = ["CV", "PRESENTV", "PRESENTNNV", "PREVIOUS"]
                    .into_iter()
                    .find(|operation| name.eq_ignore_ascii_case(operation));
                let Some(operation) = operation else {
                    return Ok(None);
                };
                let Some(args) = call_arguments(function) else {
                    return Err(sqlstate_datafusion_err(
                        "42883",
                        format!("{operation} takes positional arguments"),
                    ));
                };
                // An aggregate's arguments read the cells it ranges over and
                // nothing else.
                if scope.clause == ModelClause::AggregateArgument && operation != "CV" {
                    return Err(unsupported(&format!("{operation} in an aggregate argument")));
                }
                match operation {
                    "CV" => self.model_current_value(&args, &scope).map(Some),
                    "PREVIOUS" => self
                        .model_previous(&args, &scope, planner_context)
                        .map(Some),
                    _ => self
                        .model_present(operation == "PRESENTNNV", &args, &scope, planner_context)
                        .map(Some),
                }
            }
            SQLExpr::Identifier(ident)
                if self
                    .ident_normalizer
                    .normalize(ident.clone())
                    .eq_ignore_ascii_case("ITERATION_NUMBER") =>
            {
                if scope.clause == ModelClause::AggregateArgument {
                    return Err(unsupported("ITERATION_NUMBER in an aggregate argument"));
                }
                Ok(Some(ModelMarker::call(MarkerKind::IterationNumber, vec![])))
            }
            _ => Ok(None),
        }
    }

    /// The model and measure a subscripted name reads, if it names one.
    fn read_measure(&self, root: &SQLExpr, scope: &ModelScope) -> Result<Option<(ModelId, usize)>> {
        let columns = &scope.columns;
        match root {
            SQLExpr::Identifier(ident) => {
                let name = self.ident_normalizer.normalize(ident.clone());
                match columns.main.measure(&name) {
                    Some(measure) => Ok(Some((ModelId::Main, measure))),
                    None => Err(invalid_identifier(&name)),
                }
            }
            SQLExpr::CompoundIdentifier(idents) => {
                let [qualifier, ident] = idents.as_slice() else {
                    return Ok(None);
                };
                let qualifier = self.ident_normalizer.normalize(qualifier.clone());
                let name = self.ident_normalizer.normalize(ident.clone());
                let model = if columns.main.name.as_deref() == Some(qualifier.as_str()) {
                    ModelId::Main
                } else {
                    match columns
                        .references
                        .iter()
                        .position(|reference| reference.name.as_deref() == Some(qualifier.as_str()))
                    {
                        Some(index) => ModelId::Reference(index),
                        None => return Err(invalid_identifier(&format!("{qualifier}\".\"{name}"))),
                    }
                };
                match columns.model(model)?.measure(&name) {
                    Some(measure) => Ok(Some((model, measure))),
                    None => Err(invalid_identifier(&format!("{qualifier}\".\"{name}"))),
                }
            }
            _ => Ok(None),
        }
    }

    /// A single-cell read `measure[c1, c2]`.
    fn model_cell(
        &self,
        model: ModelId,
        measure: usize,
        coordinates: &[&SQLExpr],
        scope: &ModelScope,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if scope.clause == ModelClause::AggregateArgument {
            return Err(multi_cell_reference());
        }
        let columns = Arc::clone(&scope.columns);
        if coordinates.len() != columns.model(model)?.dimension_count() {
            return Err(not_enough_values());
        }
        let mut equality = Vec::with_capacity(coordinates.len());
        let mut values = Vec::with_capacity(coordinates.len());
        for (position, coordinate) in coordinates.iter().enumerate() {
            match self.model_selector(model, position, coordinate, scope, planner_context)? {
                PlannedSelector::Value {
                    value,
                    equality: is_equality,
                } => {
                    values.push(value);
                    equality.push(is_equality);
                }
                PlannedSelector::Predicate(_) | PlannedSelector::Any => {
                    return Err(multi_cell_reference());
                }
            }
        }
        Ok(ModelMarker::call(
            MarkerKind::Cell {
                model,
                measure,
                field: columns.measure_field(model, measure)?,
                equality,
            },
            values,
        ))
    }

    /// `aggregate(args)[selectors]` over the main model's cells.
    fn model_cells_aggregate(
        &self,
        aggregate: &SQLExpr,
        coordinates: &[&SQLExpr],
        scope: &ModelScope,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        if scope.clause == ModelClause::AggregateArgument {
            return Err(multi_cell_reference());
        }
        let columns = Arc::clone(&scope.columns);
        let enclosing = planner_context.replace_model_scope(Some(ModelScope {
            clause: ModelClause::AggregateArgument,
            bracket: None,
            ..scope.clone()
        }));
        let aggregate =
            self.sql_expr_to_logical_expr(aggregate, &columns.main_schema, planner_context);
        planner_context.replace_model_scope(enclosing);
        let aggregate = aggregate?;
        let Expr::AggregateFunction(call) = &aggregate else {
            return Err(multi_cell_reference());
        };
        if call.params.distinct {
            return Err(unsupported("a DISTINCT aggregate over cells"));
        }
        for column in columns_outside_markers(&aggregate)? {
            if let Some(qualifier) = &column.relation
                && columns
                    .references
                    .iter()
                    .any(|reference| reference.name.as_deref() == Some(qualifier.table()))
            {
                return Err(oradb(
                    "42000",
                    32639,
                    "Aggregate functions on reference MODELs are not allowed",
                ));
            }
        }
        if coordinates.len() != columns.main.dimension_count() {
            return Err(not_enough_values());
        }
        let mut kinds = Vec::with_capacity(coordinates.len());
        let mut args = vec![aggregate];
        for (position, coordinate) in coordinates.iter().enumerate() {
            match self.model_selector(ModelId::Main, position, coordinate, scope, planner_context)? {
                PlannedSelector::Value { value, equality } => {
                    kinds.push(SelectorKind::Value { equality });
                    args.push(value);
                }
                PlannedSelector::Predicate(predicate) => {
                    kinds.push(SelectorKind::Predicate);
                    args.push(predicate);
                }
                PlannedSelector::Any => kinds.push(SelectorKind::Any),
            }
        }
        Ok(ModelMarker::call(
            MarkerKind::Aggregate { selectors: kinds },
            args,
        ))
    }

    /// One dimension's selector of a cell reference: `ANY`, a symbolic
    /// predicate (an expression reading the dimension; `d = v` is a
    /// symbolic value), or a positional value of the dimension's type.
    fn model_selector(
        &self,
        model: ModelId,
        position: usize,
        coordinate: &SQLExpr,
        scope: &ModelScope,
        planner_context: &mut PlannerContext,
    ) -> Result<PlannedSelector> {
        if is_any_selector(coordinate) {
            return Ok(PlannedSelector::Any);
        }
        let columns = Arc::clone(&scope.columns);
        let model_scope = columns.model(model)?;
        let Some(dimension) = model_scope.dimension(position) else {
            return Err(not_enough_values());
        };
        let enclosing = planner_context.replace_model_scope(Some(ModelScope {
            bracket: Some((model, position)),
            ..scope.clone()
        }));
        let planned =
            self.sql_expr_to_logical_expr(coordinate, columns.schema(model)?, planner_context);
        planner_context.replace_model_scope(enclosing);
        let planned = planned?;
        let read = columns_outside_markers(&planned)?;
        if read.is_empty() {
            return Ok(PlannedSelector::Value {
                value: planned,
                equality: false,
            });
        }
        for column in &read {
            let dimension_read = column.relation.is_none()
                && model_scope
                    .column(&column.name)
                    .is_some_and(|column| matches!(column.role, ColumnRole::Dimension(_)));
            if !dimension_read {
                return Err(column_not_allowed());
            }
        }
        // `d = v` (or `v = d`) of this dimension, v reading no dimension, is
        // a symbolic value.
        if let Expr::BinaryExpr(binary) = &planned
            && binary.op == Operator::Eq
        {
            let names_dimension = |expr: &Expr| {
                matches!(expr, Expr::Column(column)
                    if column.relation.is_none() && column.name == dimension.name)
            };
            let value = if names_dimension(&binary.left) {
                Some(binary.right.as_ref())
            } else if names_dimension(&binary.right) {
                Some(binary.left.as_ref())
            } else {
                None
            };
            if let Some(value) = value
                && columns_outside_markers(value)?.is_empty()
            {
                return Ok(PlannedSelector::Value {
                    value: value.clone(),
                    equality: true,
                });
            }
        }
        Ok(PlannedSelector::Predicate(planned))
    }

    /// `CV()` or `CV(dimension)`.
    fn model_current_value(&self, args: &[&SQLExpr], scope: &ModelScope) -> Result<Expr> {
        if matches!(
            scope.clause,
            ModelClause::Left | ModelClause::Until | ModelClause::Previous | ModelClause::AggregateArgument
        ) {
            return Err(incorrect_cv());
        }
        let columns = &scope.columns;
        let position = match args {
            [] => match scope.bracket {
                Some((ModelId::Main, position)) => ModelPosition::Dimension(position),
                _ => return Err(incorrect_cv()),
            },
            [SQLExpr::Identifier(ident)] => {
                let name = self.ident_normalizer.normalize(ident.clone());
                match columns.main.column(&name).map(|column| column.role) {
                    Some(ColumnRole::Dimension(index)) => ModelPosition::Dimension(index),
                    Some(ColumnRole::Partition(index)) => ModelPosition::Partition(index),
                    _ => {
                        return Err(oradb(
                            "42000",
                            32648,
                            "0: invalid argument for MODEL CV operator",
                        ));
                    }
                }
            }
            _ => {
                return Err(oradb(
                    "42000",
                    32648,
                    "0: invalid argument for MODEL CV operator",
                ));
            }
        };
        let slot = columns
            .main
            .columns
            .iter()
            .find(|column| match position {
                ModelPosition::Dimension(index) => column.role == ColumnRole::Dimension(index),
                ModelPosition::Partition(index) => column.role == ColumnRole::Partition(index),
            })
            .map(|column| column.slot);
        let Some(slot) = slot else {
            return internal_err!("CV reads no model column");
        };
        Ok(ModelMarker::call(
            MarkerKind::CurrentValue {
                position,
                field: columns.slot_field(slot),
            },
            vec![],
        ))
    }

    /// `PREVIOUS(value)`, only in UNTIL.
    fn model_previous(
        &self,
        args: &[&SQLExpr],
        scope: &ModelScope,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let ([value], ModelClause::Until) = (args, scope.clause) else {
            return Err(oradb("42000", 32618, "incorrect use of MODEL PREVIOUS function"));
        };
        let enclosing = planner_context.replace_model_scope(Some(ModelScope {
            clause: ModelClause::Previous,
            ..scope.clone()
        }));
        let planned =
            self.sql_expr_to_logical_expr(*value, &scope.columns.main_schema, planner_context);
        planner_context.replace_model_scope(enclosing);
        Ok(ModelMarker::call(MarkerKind::Previous, vec![planned?]))
    }

    /// `PRESENTV(cell, present, absent)` or `PRESENTNNV`.
    fn model_present(
        &self,
        not_null: bool,
        args: &[&SQLExpr],
        scope: &ModelScope,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let [cell, present, absent] = args else {
            return Err(sqlstate_datafusion_err(
                "42883",
                "PRESENTV and PRESENTNNV take three arguments".to_string(),
            ));
        };
        let schema = &scope.columns.main_schema;
        let cell = self.sql_expr_to_logical_expr(*cell, schema, planner_context)?;
        if !matches!(ModelMarker::of_expr(&cell), Some((MarkerKind::Cell { .. }, _))) {
            return Err(oradb("42000", 32613, "not a MODEL cell"));
        }
        let present = self.sql_expr_to_logical_expr(*present, schema, planner_context)?;
        let absent = self.sql_expr_to_logical_expr(*absent, schema, planner_context)?;
        let (_, present_field) = present.to_field(schema)?;
        let absent = typed_as(absent, &present_field, schema)?;
        Ok(ModelMarker::call(
            MarkerKind::Present { not_null },
            vec![cell, present, absent],
        ))
    }
}

/// A planned selector in the node's form, a value of the dimension's type.
fn canonical_selector(
    canonical: &mut Canonical<'_>,
    model: ModelId,
    position: usize,
    selector: PlannedSelector,
) -> Result<ModelSelector> {
    Ok(match selector {
        PlannedSelector::Any => ModelSelector::Any,
        PlannedSelector::Value { value, equality } => {
            let model_scope = canonical.columns.model(model)?;
            let Some(dimension) = model_scope.dimension(position) else {
                return Err(not_enough_values());
            };
            let field = canonical.columns.slot_field(dimension.slot);
            ModelSelector::Value(ModelCoordinate {
                value: canonical.typed(value, ColumnContext::Nothing, &field)?,
                equality,
            })
        }
        PlannedSelector::Predicate(predicate) => {
            ModelSelector::Predicate(canonical.expr(predicate, ColumnContext::Dimensions(model))?)
        }
    })
}

/// The field of the main model's dimension of index `index`.
fn dimension_field(columns: &ScopeColumns, index: usize) -> Result<FieldRef> {
    match columns.main.dimension(index) {
        Some(dimension) => Ok(columns.slot_field(dimension.slot)),
        None => internal_err!("MODEL has no dimension {index}"),
    }
}

/// The range variables of the FROM items `rows`, a query block's rows as
/// planned, reads: the qualifiers of the columns its plan carries, down to
/// each FROM item, named by its alias or a table's own name.
fn from_item_range_variables(rows: &LogicalPlan) -> Result<Vec<TableReference>> {
    let mut found: Vec<TableReference> = Vec::new();
    rows.apply(|node| {
        for (qualifier, _) in node.schema().iter() {
            if let Some(qualifier) = qualifier
                && !found.contains(qualifier)
            {
                found.push(qualifier.clone());
            }
        }
        // What a FROM item reads is no FROM item of the block.
        Ok(match node {
            LogicalPlan::SubqueryAlias(_) | LogicalPlan::TableScan(_) => {
                TreeNodeRecursion::Jump
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(found)
}

/// The names of the columns of the rows a MODEL query block's FROM clause
/// makes: every column of each FROM item, those a join combines included.
fn from_item_column_names(rows: &LogicalPlan) -> Result<Vec<String>> {
    let mut found: Vec<String> = Vec::new();
    rows.apply(|node| {
        for (qualifier, field) in node.schema().iter() {
            if qualifier.is_some() && !found.contains(field.name()) {
                found.push(field.name().clone());
            }
        }
        // What a FROM item reads is no column of the block's rows.
        Ok(match node {
            LogicalPlan::SubqueryAlias(_) | LogicalPlan::TableScan(_) => {
                TreeNodeRecursion::Jump
            }
            _ => TreeNodeRecursion::Continue,
        })
    })?;
    Ok(found)
}

/// Whether `error` is a reference to a column that is missing where it is
/// read and is one of `columns`.
fn names_missing_column_of(error: &DataFusionError, columns: &[String]) -> bool {
    match error.find_root() {
        DataFusionError::SchemaError(error, _) => matches!(
            error.as_ref(),
            SchemaError::FieldNotFound { field, .. } if columns.contains(&field.name)
        ),
        _ => false,
    }
}

/// The select list of a MODEL query block reads only the model's columns,
/// and neither aggregates nor windows them.
fn check_model_select_expr(expr: &Expr, schema: &DFSchema) -> Result<()> {
    expr.apply(|expr| match expr {
        Expr::AggregateFunction(_) => Err(oradb(
            "42803",
            937,
            "not a single-group group function",
        )),
        Expr::WindowFunction(_) => Err(oradb(
            "42P20",
            30483,
            "window  functions are not allowed here",
        )),
        // A model column is named unqualified (LANE_R/F24 Q2a, Q2c).
        Expr::Column(column) if schema.index_of_column(column).is_err() => {
            Err(if column.relation.is_some() && schema.has_column_with_unqualified_name(&column.name) {
                column_not_allowed()
            } else {
                illegal_model_select_expression()
            })
        }
        _ => Ok(TreeNodeRecursion::Continue),
    })?;
    Ok(())
}

fn nav_of(nav: Option<OracleModelNav>) -> ModelNav {
    match nav {
        Some(OracleModelNav::Ignore) => ModelNav::Ignore,
        Some(OracleModelNav::Keep) | None => ModelNav::Keep,
    }
}

fn unique_of(unique: Option<OracleModelUnique>) -> ModelUnique {
    match unique {
        Some(OracleModelUnique::SingleReference) => ModelUnique::SingleReference,
        Some(OracleModelUnique::Dimension) | None => ModelUnique::Dimension,
    }
}

/// `base`, made unique among `fields`' names.
fn unique_name(base: &str, fields: &[FieldRef]) -> String {
    let mut name = base.to_string();
    while fields.iter().any(|field| field.name() == &name) {
        name.push('_');
    }
    name
}

/// The names a FOR loop range's step, comparison and advance are planned
/// with, which no user name reaches: the planned expressions read them as
/// [`ModelLoopVariable`]s.
const LOOP_VALUE: &str = "model loop value";
const LOOP_TO: &str = "model loop to";
const LOOP_STEP: &str = "model loop step";

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::Field;
    use sqlparser::ast::UnaryOperator;

    fn number(text: &str) -> SQLExpr {
        SQLExpr::Value(Value::Number(text.to_string(), false).with_empty_span())
    }

    /// LANE_R/F24 Q51 and fact 113: an integer literal counts iterations; a
    /// fraction is ORA-02017; a negative count, a bind or an expression is
    /// ORA-32607.
    #[test]
    fn iterate_takes_an_integer_literal() {
        assert_eq!(iterate_count(&number("5")).unwrap(), 5);
        assert_eq!(iterate_count(&number("0")).unwrap(), 0);
        let fraction = iterate_count(&number("2.5")).unwrap_err().to_string();
        assert!(fraction.contains("ORA-02017"), "{fraction}");
        let negative = SQLExpr::UnaryOp {
            op: UnaryOperator::Minus,
            op_token: sqlparser::ast::AttachedToken::empty(),
            expr: AstBox::new(number("1")),
        };
        let refused = iterate_count(&negative).unwrap_err().to_string();
        assert!(refused.contains("ORA-32607"), "{refused}");
        let bind = SQLExpr::Value(Value::Placeholder(":n".to_string()).with_empty_span());
        assert!(iterate_count(&bind).unwrap_err().to_string().contains("ORA-32607"));
    }

    /// A qualified cell reference `rt.r[1, 2]`, which the parser gives as the
    /// root `rt` and the access chain `.r[1, 2]`, subscripts the name `rt.r`;
    /// an unqualified one `r[1, 2]` subscripts `r`.
    #[test]
    fn a_qualified_cell_reference_subscripts_its_qualified_name() {
        let subscript = AccessExpr::Subscript(Subscript::IndexList {
            indexes: vec![number("1"), number("2")],
        });
        let root = SQLExpr::Identifier(Ident::new("rt"));
        let chain = [
            AccessExpr::Dot(SQLExpr::Identifier(Ident::new("r"))),
            subscript.clone(),
        ];
        let (name, coordinates) = subscripted_name(&root, &chain).expect("a cell");
        assert_eq!(
            *name,
            SQLExpr::CompoundIdentifier(vec![Ident::new("rt"), Ident::new("r")])
        );
        assert_eq!(coordinates, [&number("1"), &number("2")]);

        let root = SQLExpr::Identifier(Ident::new("r"));
        let chain = [subscript];
        let (name, coordinates) = subscripted_name(&root, &chain).expect("a cell");
        assert_eq!(*name, root);
        assert_eq!(coordinates.len(), 2);
    }

    /// A value takes a model column's whole field: one of the column's Arrow
    /// type but not its declaration (a character value beside a measure of
    /// declared length) is cast to the column's field, which checks its
    /// length; one of the column's declaration is kept as it is.
    #[test]
    fn a_value_takes_its_column_declaration() {
        let declared = Arc::new(Field::new("s", DataType::Utf8, true).with_metadata(
            HashMap::from([("declared_length".to_string(), "1".to_string())]),
        ));
        let schema = DFSchema::empty();
        let longer = Expr::Literal(ScalarValue::Utf8(Some("abcdef".to_string())), None);
        let typed = typed_as(longer, &declared, &schema).unwrap();
        assert!(
            matches!(&typed, Expr::Cast(cast) if cast.field == declared),
            "{typed}"
        );
        let same = Expr::Literal(
            ScalarValue::Utf8(Some("a".to_string())),
            Some(FieldMetadata::new_from_field(&declared)),
        );
        assert_eq!(typed_as(same.clone(), &declared, &schema).unwrap(), same);
    }

    #[test]
    fn any_is_the_unquoted_reserved_word() {
        assert!(is_any_selector(&SQLExpr::Identifier(Ident::new("any"))));
        assert!(!is_any_selector(&SQLExpr::Identifier(Ident::with_quote('"', "ANY"))));
        assert!(!is_any_selector(&number("1")));
    }

    /// The select list of a MODEL query block that reads a column of the
    /// block's rows the model does not carry is ORA-32614: the block's rows
    /// are the FROM item's columns, not what the block makes of them, and a
    /// missing column is recognized through the context around its error.
    #[test]
    fn a_missing_column_of_the_block_rows_is_recognized() {
        let table = arrow::datatypes::Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Int64, true),
        ]);
        let rows = datafusion_expr::logical_plan::builder::table_scan(
            Some("t"),
            &table,
            None,
        )
        .unwrap()
        .project(vec![datafusion_expr::col("t.a").alias("k")])
        .unwrap()
        .build()
        .unwrap();
        let columns = from_item_column_names(&rows).unwrap();
        assert_eq!(columns, ["a", "b"]);

        let missing = |name: &str| {
            datafusion_common::unqualified_field_not_found(name, rows.schema())
                .context("planning the select list")
        };
        assert!(names_missing_column_of(&missing("b"), &columns));
        assert!(!names_missing_column_of(&missing("z"), &columns));
        assert!(!names_missing_column_of(&illegal_model_select_expression(), &columns));
    }

    #[test]
    fn generated_input_names_do_not_collide() {
        let fields = vec![
            Arc::new(Field::new("model source", DataType::Int64, true)),
            Arc::new(Field::new("model source_", DataType::Int64, true)),
        ];
        assert_eq!(unique_name("model source", &fields), "model source__");
        assert_eq!(unique_name("RT.D", &fields), "RT.D");
    }
}
