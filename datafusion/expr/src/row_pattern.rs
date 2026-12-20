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

//! Row pattern recognition: the `MATCH_RECOGNIZE` clause as a logical plan
//! node ([`MatchRecognizeNode`]) and the row pattern operations its DEFINE
//! and MEASURES clauses call ([`RowPatternFunction`]).
//!
//! The SQL planner resolves the operation names (`PREV`, `NEXT`, `FIRST`,
//! `LAST`, `CLASSIFIER`, `MATCH_NUMBER`) only while it plans a DEFINE or
//! MEASURES expression, and then brings each call into the canonical form
//! documented on [`RowPatternFunction`]: every expression of the node reads
//! the columns of its input, and every read of another row than the current
//! one is a call of one of these functions. The operator that executes the
//! node evaluates the calls; a call that reaches ordinary evaluation is a
//! planning bug.

use std::any::Any;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use arrow::datatypes::{DataType, Field, FieldRef};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, Result, TableReference, internal_err, 
    sqlstate_datafusion_err,
};
use datafusion_common::refusal_err;

use crate::expr::ScalarFunction;
use crate::{
    ColumnarValue, Expr, ExprSchemable, LogicalPlan, ReturnFieldArgs,
    ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, SortExpr,
    UserDefinedLogicalNodeCore, Volatility,
};

/// A row pattern operation of a DEFINE or MEASURES expression.
///
/// The canonical arguments, which every call in a [`MatchRecognizeNode`]
/// has:
///
/// * [`Self::Prev`], [`Self::Next`]: `(target, offset)`. The target is either
///   an expression over the input row, read at the current row, or a
///   [`Self::First`] / [`Self::Last`] call, whose row the physical offset
///   moves from. The offset is a number or a placeholder.
/// * [`Self::First`], [`Self::Last`]: `(value, offset)`. `value` is an
///   expression over the input row; `offset` counts the rows mapped to the
///   call's variable from the first or the last one.
/// * [`Self::Aggregate`]: `(aggregate)`: an aggregate call over input
///   columns, computed over the rows mapped to the call's variable.
/// * [`Self::Classifier`], [`Self::MatchNumber`]: no argument.
///
/// A FIRST, LAST or aggregate call names its variable, a pattern variable or
/// a subset (none for the universal variable: every row of the match), and
/// whether it reads with FINAL semantics in the function itself
/// ([`RowPatternCall`]), where no rewrite of its arguments reaches.
/// [`Self::Running`] and [`Self::Final`] wrap a FIRST, LAST or aggregate
/// call as written; planning folds them into the call it wraps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum RowPatternFunction {
    /// `PREV(target [, offset])`
    Prev,
    /// `NEXT(target [, offset])`
    Next,
    /// `FIRST(value [, offset])`
    First,
    /// `LAST(value [, offset])`
    Last,
    /// `CLASSIFIER()`
    Classifier,
    /// `MATCH_NUMBER()`
    MatchNumber,
    /// `RUNNING op`
    Running,
    /// `FINAL op`
    Final,
    /// An aggregate over the rows of a pattern variable.
    Aggregate,
}

impl RowPatternFunction {
    /// The operation a call name denotes inside a DEFINE or MEASURES clause.
    pub fn from_name(name: &str) -> Option<Self> {
        [
            Self::Prev,
            Self::Next,
            Self::First,
            Self::Last,
            Self::Classifier,
            Self::MatchNumber,
        ]
        .into_iter()
        .find(|function| function.name().eq_ignore_ascii_case(name))
    }

    /// The name the operation is written with, or, for the forms no name
    /// reaches, the name its call displays.
    pub fn name(self) -> &'static str {
        match self {
            Self::Prev => "prev",
            Self::Next => "next",
            Self::First => "first",
            Self::Last => "last",
            Self::Classifier => "classifier",
            Self::MatchNumber => "match_number",
            Self::Running => "running",
            Self::Final => "final",
            Self::Aggregate => "row_pattern_aggregate",
        }
    }

    /// Every operation, in a fixed order: the order of [`Self::code`].
    pub const ALL: [Self; 9] = [
        Self::Prev,
        Self::Next,
        Self::First,
        Self::Last,
        Self::Classifier,
        Self::MatchNumber,
        Self::Running,
        Self::Final,
        Self::Aggregate,
    ];

    /// A stable number for the operation, for plan encodings.
    pub fn code(self) -> u8 {
        match self {
            Self::Prev => 0,
            Self::Next => 1,
            Self::First => 2,
            Self::Last => 3,
            Self::Classifier => 4,
            Self::MatchNumber => 5,
            Self::Running => 6,
            Self::Final => 7,
            Self::Aggregate => 8,
        }
    }

    /// The operation [`Self::code`] numbers.
    pub fn from_code(code: u8) -> Option<Self> {
        Self::ALL.into_iter().find(|function| function.code() == code)
    }

    /// The operation an expression calls and the call's arguments, if it
    /// calls one.
    pub fn of_expr(expr: &Expr) -> Option<(Self, &[Expr])> {
        RowPatternCall::of_expr(expr).map(|call| (call.function, call.args))
    }

    /// The operation as a scalar UDF over `variable`'s rows, with FINAL
    /// semantics when `final_semantics`.
    pub fn udf_over(
        self,
        variable: Option<String>,
        final_semantics: bool,
    ) -> Arc<ScalarUDF> {
        let signature = match self {
            Self::Classifier | Self::MatchNumber => {
                Signature::nullary(Volatility::Volatile)
            }
            _ => Signature::variadic_any(Volatility::Volatile),
        };
        Arc::new(ScalarUDF::new_from_impl(RowPatternUdf {
            function: self,
            variable,
            final_semantics,
            signature,
        }))
    }

    /// A call of the operation as written: over the universal variable,
    /// with running semantics.
    pub fn call(self, args: Vec<Expr>) -> Expr {
        self.call_over(None, false, args)
    }

    /// A call of the operation over `variable`'s rows.
    pub fn call_over(
        self,
        variable: Option<String>,
        final_semantics: bool,
        args: Vec<Expr>,
    ) -> Expr {
        Expr::ScalarFunction(ScalarFunction::new_udf(
            self.udf_over(variable, final_semantics),
            args,
        ))
    }
}

/// A call of a row pattern operation.
#[derive(Debug, Clone, Copy)]
pub struct RowPatternCall<'a> {
    pub function: RowPatternFunction,
    /// The pattern variable or subset whose rows a FIRST, LAST or aggregate
    /// reads; `None` for the universal variable.
    pub variable: Option<&'a str>,
    pub final_semantics: bool,
    pub args: &'a [Expr],
}

impl<'a> RowPatternCall<'a> {
    /// The row pattern operation `expr` calls, if it calls one.
    pub fn of_expr(expr: &'a Expr) -> Option<Self> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        call.func
            .inner()
            .as_any()
            .downcast_ref::<RowPatternUdf>()
            .map(|udf| RowPatternCall {
                function: udf.function,
                variable: udf.variable.as_deref(),
                final_semantics: udf.final_semantics,
                args: call.args.as_slice(),
            })
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct RowPatternUdf {
    function: RowPatternFunction,
    variable: Option<String>,
    final_semantics: bool,
    signature: Signature,
}

impl ScalarUDFImpl for RowPatternUdf {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        self.function.name()
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match self.function {
            RowPatternFunction::Classifier => Ok(DataType::Utf8),
            RowPatternFunction::MatchNumber => Ok(DataType::Int64),
            function => match arg_types.first() {
                Some(data_type) => Ok(data_type.clone()),
                None => refusal_err!("42883", "{}() needs an argument", function.name()),
            },
        }
    }

    /// A navigation or an aggregate has the type of the value it reads,
    /// with that value's type identity.
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        let name = self.function.name();
        match self.function {
            RowPatternFunction::Classifier => {
                Ok(Arc::new(Field::new(name, DataType::Utf8, true)))
            }
            RowPatternFunction::MatchNumber => {
                Ok(Arc::new(Field::new(name, DataType::Int64, true)))
            }
            function => match args.arg_fields.first() {
                Some(field) => Ok(Arc::new(
                    Field::new(name, field.data_type().clone(), true)
                        .with_metadata(field.metadata().clone()),
                )),
                None => refusal_err!("42883", "{}() needs an argument", function.name()),
            },
        }
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!(
            "{}() was evaluated outside the MATCH_RECOGNIZE clause that names it",
            self.function.name()
        )
    }
}

/// The row pattern of a PATTERN clause.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum RowPattern {
    /// A primary pattern variable: one row its DEFINE condition holds for.
    Variable(String),
    /// `^`: the start of the partition.
    Start,
    /// `$`: the end of the partition.
    End,
    /// The patterns one after the other.
    Concat(Vec<RowPattern>),
    /// The first alternative that leads to a match, in written order.
    Alternation(Vec<RowPattern>),
    /// Every order of the variables, permutations tried in the
    /// lexicographic order of their written positions.
    Permute(Vec<String>),
    /// `{- pattern -}`: rows matched but not output by ALL ROWS PER MATCH.
    Exclude(Box<RowPattern>),
    /// `pattern{min, max}`; greedy unless reluctant.
    Repeat {
        pattern: Box<RowPattern>,
        min: u32,
        max: Option<u32>,
        reluctant: bool,
    },
}

impl RowPattern {
    /// Whether the pattern can match no row.
    pub fn matches_empty(&self) -> bool {
        match self {
            Self::Variable(_) => false,
            Self::Start | Self::End => true,
            Self::Concat(patterns) => patterns.iter().all(Self::matches_empty),
            Self::Alternation(patterns) => patterns.iter().any(Self::matches_empty),
            Self::Permute(variables) => variables.is_empty(),
            Self::Exclude(pattern) => pattern.matches_empty(),
            Self::Repeat { pattern, min, .. } => *min == 0 || pattern.matches_empty(),
        }
    }

    /// Whether the pattern excludes rows from the output.
    pub fn has_exclusion(&self) -> bool {
        match self {
            Self::Variable(_) | Self::Start | Self::End | Self::Permute(_) => false,
            Self::Concat(patterns) | Self::Alternation(patterns) => {
                patterns.iter().any(Self::has_exclusion)
            }
            Self::Exclude(_) => true,
            Self::Repeat { pattern, .. } => pattern.has_exclusion(),
        }
    }

    /// Call `visit` on every variable the pattern names, in written order.
    pub fn visit_variables(&self, visit: &mut impl FnMut(&str)) {
        match self {
            Self::Variable(name) => visit(name),
            Self::Start | Self::End => {}
            Self::Concat(patterns) | Self::Alternation(patterns) => {
                for pattern in patterns {
                    pattern.visit_variables(visit);
                }
            }
            Self::Permute(variables) => {
                for variable in variables {
                    visit(variable);
                }
            }
            Self::Exclude(pattern) | Self::Repeat { pattern, .. } => {
                pattern.visit_variables(visit)
            }
        }
    }
}

impl fmt::Display for RowPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Variable(name) => write!(f, "{name}"),
            Self::Start => write!(f, "^"),
            Self::End => write!(f, "$"),
            Self::Concat(patterns) => {
                for (index, pattern) in patterns.iter().enumerate() {
                    if index > 0 {
                        write!(f, " ")?;
                    }
                    write!(f, "{pattern}")?;
                }
                Ok(())
            }
            Self::Alternation(patterns) => {
                write!(f, "(")?;
                for (index, pattern) in patterns.iter().enumerate() {
                    if index > 0 {
                        write!(f, " | ")?;
                    }
                    write!(f, "{pattern}")?;
                }
                write!(f, ")")
            }
            Self::Permute(variables) => write!(f, "PERMUTE({})", variables.join(", ")),
            Self::Exclude(pattern) => write!(f, "{{- {pattern} -}}"),
            Self::Repeat {
                pattern,
                min,
                max,
                reluctant,
            } => {
                write!(f, "({pattern})")?;
                match (min, max) {
                    (0, None) => write!(f, "*")?,
                    (1, None) => write!(f, "+")?,
                    (0, Some(1)) => write!(f, "?")?,
                    (min, None) => write!(f, "{{{min},}}")?,
                    (min, Some(max)) if min == max => write!(f, "{{{min}}}")?,
                    (min, Some(max)) => write!(f, "{{{min},{max}}}")?,
                }
                if *reluctant {
                    write!(f, "?")?;
                }
                Ok(())
            }
        }
    }
}

/// What ALL ROWS PER MATCH does with empty matches and unmatched rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum EmptyMatchRows {
    /// `SHOW EMPTY MATCHES` (the default): one row for each empty match.
    Show,
    /// `OMIT EMPTY MATCHES`: no row for an empty match.
    Omit,
    /// `WITH UNMATCHED ROWS`: empty matches shown, and every row no match
    /// covers output with NULL measures.
    WithUnmatched,
}

/// ONE ROW PER MATCH or ALL ROWS PER MATCH.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum RowsPerMatch {
    OneRow,
    AllRows(EmptyMatchRows),
}

/// Where the search for the next match starts.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum AfterMatchSkip {
    /// After the last row of the match (the default).
    PastLastRow,
    /// At the row after the first row of the match.
    ToNextRow,
    /// At the first row mapped to the variable or subset. `SKIP TO v`
    /// measures as this on OraDB 23.26.
    ToFirst(String),
    /// At the last row mapped to the variable or subset.
    ToLast(String),
}

impl fmt::Display for AfterMatchSkip {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PastLastRow => write!(f, "PAST LAST ROW"),
            Self::ToNextRow => write!(f, "TO NEXT ROW"),
            Self::ToFirst(variable) => write!(f, "TO FIRST {variable}"),
            Self::ToLast(variable) => write!(f, "TO LAST {variable}"),
        }
    }
}

/// `SUBSET name = (variables)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct RowPatternSubset {
    pub name: String,
    pub variables: Vec<String>,
}

/// `DEFINE variable AS condition`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct RowPatternDefinition {
    pub variable: String,
    pub condition: Expr,
}

/// `MEASURES expr AS name`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct RowPatternMeasure {
    pub name: String,
    pub expr: Expr,
}

/// One column of a [`MatchRecognizeNode`]'s output.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RowPatternOutput {
    /// The input column of this index, read at the row the output row is
    /// for.
    Input(usize),
    /// The measure of this index.
    Measure(usize),
}

/// The `MATCH_RECOGNIZE` clause over its input relation.
///
/// Its rows are those of the matches of [`Self::pattern`] in each partition
/// of the input by [`Self::partition_by`] in the order of [`Self::order_by`].
/// Every expression reads the input's columns in the canonical form
/// [`RowPatternFunction`] documents. ONE ROW PER MATCH outputs the partition
/// columns, then the measures; ALL ROWS PER MATCH the partition columns, the
/// ORDER BY columns, the measures, then the other input columns.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct MatchRecognizeNode {
    pub input: LogicalPlan,
    /// Input columns.
    pub partition_by: Vec<Expr>,
    /// Over input columns.
    pub order_by: Vec<SortExpr>,
    pub measures: Vec<RowPatternMeasure>,
    pub rows_per_match: RowsPerMatch,
    pub after_match_skip: AfterMatchSkip,
    pub pattern: RowPattern,
    /// The primary pattern variables in the order PATTERN first names them.
    pub variables: Vec<String>,
    pub subsets: Vec<RowPatternSubset>,
    /// The defined variables, in written order; a variable without one is
    /// true for every row.
    pub defines: Vec<RowPatternDefinition>,
    schema: DFSchemaRef,
}

impl MatchRecognizeNode {
    /// The node's extension name, by which plan codecs recognize it.
    pub const NAME: &'static str = "MatchRecognize";

    #[expect(clippy::too_many_arguments)]
    pub fn try_new(
        input: LogicalPlan,
        partition_by: Vec<Expr>,
        order_by: Vec<SortExpr>,
        measures: Vec<RowPatternMeasure>,
        rows_per_match: RowsPerMatch,
        after_match_skip: AfterMatchSkip,
        pattern: RowPattern,
        variables: Vec<String>,
        subsets: Vec<RowPatternSubset>,
        defines: Vec<RowPatternDefinition>,
    ) -> Result<Self> {
        let mut node = Self {
            input,
            partition_by,
            order_by,
            measures,
            rows_per_match,
            after_match_skip,
            pattern,
            variables,
            subsets,
            defines,
            schema: Arc::new(DFSchema::empty()),
        };
        node.schema = node.output_schema()?;
        Ok(node)
    }

    /// The index of the input column `expr` reads; an error for any other
    /// expression.
    pub fn input_column_index(&self, expr: &Expr) -> Result<usize> {
        match expr {
            Expr::Column(column) => self.input.schema().index_of_column(column),
            other => internal_err!(
                "MATCH_RECOGNIZE partitions and orders by input columns, not {other}"
            ),
        }
    }

    /// The node's output columns, in order.
    pub fn output_columns(&self) -> Result<Vec<RowPatternOutput>> {
        let mut inputs = Vec::new();
        for expr in &self.partition_by {
            let index = self.input_column_index(expr)?;
            if !inputs.contains(&index) {
                inputs.push(index);
            }
        }
        let measures = (0..self.measures.len()).map(RowPatternOutput::Measure);
        if self.rows_per_match == RowsPerMatch::OneRow {
            return Ok(inputs
                .into_iter()
                .map(RowPatternOutput::Input)
                .chain(measures)
                .collect());
        }
        for sort in &self.order_by {
            let index = self.input_column_index(&sort.expr)?;
            if !inputs.contains(&index) {
                inputs.push(index);
            }
        }
        let rest = (0..self.input.schema().fields().len())
            .filter(|index| !inputs.contains(index))
            .collect::<Vec<_>>();
        Ok(inputs
            .into_iter()
            .map(RowPatternOutput::Input)
            .chain(measures)
            .chain(rest.into_iter().map(RowPatternOutput::Input))
            .collect())
    }

    fn output_schema(&self) -> Result<DFSchemaRef> {
        let input_schema = self.input.schema();
        let mut fields: Vec<(Option<TableReference>, FieldRef)> = Vec::new();
        for output in self.output_columns()? {
            let field = match output {
                RowPatternOutput::Input(index) => Arc::clone(input_schema.field(index)),
                RowPatternOutput::Measure(index) => {
                    let measure = &self.measures[index];
                    let (_, field) = measure.expr.to_field(input_schema.as_ref())?;
                    Arc::new(
                        field
                            .as_ref()
                            .clone()
                            .with_name(&measure.name)
                            .with_nullable(true),
                    )
                }
            };
            if fields.iter().any(|(_, seen)| seen.name() == field.name()) {
                return Err(sqlstate_datafusion_err(
                    "42702",
                    format!("ORA-00918: {}: column ambiguously specified", field.name()),
                ));
            }
            fields.push((None, field));
        }
        Ok(Arc::new(DFSchema::new_with_metadata(
            fields,
            HashMap::new(),
        )?))
    }

    /// The index of the primary variable `name`.
    pub fn variable_index(&self, name: &str) -> Option<usize> {
        self.variables.iter().position(|variable| variable == name)
    }

    /// The index of the subset `name`.
    pub fn subset_index(&self, name: &str) -> Option<usize> {
        self.subsets.iter().position(|subset| subset.name == name)
    }

    /// The DEFINE condition of the primary variable `name`.
    pub fn definition(&self, name: &str) -> Option<&Expr> {
        self.defines
            .iter()
            .find(|definition| definition.variable == name)
            .map(|definition| &definition.condition)
    }

    /// The input column of index `index`.
    pub fn input_column(&self, index: usize) -> Column {
        let (qualifier, field) = self.input.schema().qualified_field(index);
        Column::new(qualifier.cloned(), field.name())
    }
}

impl PartialOrd for MatchRecognizeNode {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        (
            &self.input,
            &self.partition_by,
            &self.order_by,
            &self.measures,
            &self.pattern,
            &self.defines,
        )
            .partial_cmp(&(
                &other.input,
                &other.partition_by,
                &other.order_by,
                &other.measures,
                &other.pattern,
                &other.defines,
            ))
            .filter(|ordering| *ordering != Ordering::Equal || self == other)
    }
}

impl UserDefinedLogicalNodeCore for MatchRecognizeNode {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    /// The partition keys, the ORDER BY keys, the DEFINE conditions and the
    /// measures, in that order.
    fn expressions(&self) -> Vec<Expr> {
        self.partition_by
            .iter()
            .cloned()
            .chain(self.order_by.iter().map(|sort| sort.expr.clone()))
            .chain(
                self.defines
                    .iter()
                    .map(|definition| definition.condition.clone()),
            )
            .chain(self.measures.iter().map(|measure| measure.expr.clone()))
            .collect()
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "MatchRecognize: pattern=[{}]", self.pattern)?;
        if !self.partition_by.is_empty() {
            let keys = self
                .partition_by
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            write!(f, ", partition_by=[{}]", keys.join(", "))?;
        }
        if !self.order_by.is_empty() {
            let keys = self
                .order_by
                .iter()
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            write!(f, ", order_by=[{}]", keys.join(", "))?;
        }
        let measures = self
            .measures
            .iter()
            .map(|measure| format!("{} AS {}", measure.expr, measure.name))
            .collect::<Vec<_>>();
        write!(f, ", measures=[{}]", measures.join(", "))?;
        match self.rows_per_match {
            RowsPerMatch::OneRow => write!(f, ", one row per match")?,
            RowsPerMatch::AllRows(EmptyMatchRows::Show) => write!(f, ", all rows per match")?,
            RowsPerMatch::AllRows(EmptyMatchRows::Omit) => {
                write!(f, ", all rows per match omit empty matches")?
            }
            RowsPerMatch::AllRows(EmptyMatchRows::WithUnmatched) => {
                write!(f, ", all rows per match with unmatched rows")?
            }
        }
        write!(f, ", after match skip {}", self.after_match_skip)?;
        for subset in &self.subsets {
            write!(f, ", subset {} = ({})", subset.name, subset.variables.join(", "))?;
        }
        let defines = self
            .defines
            .iter()
            .map(|definition| format!("{} AS {}", definition.variable, definition.condition))
            .collect::<Vec<_>>();
        write!(f, ", define=[{}]", defines.join(", "))
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let [input] = <[LogicalPlan; 1]>::try_from(inputs).map_err(|inputs| {
            sqlstate_datafusion_err(
                "XX000",
                format!("MatchRecognize takes one input, not {}", inputs.len()),
            )
        })?;
        let expected = self.partition_by.len()
            + self.order_by.len()
            + self.defines.len()
            + self.measures.len();
        if exprs.len() != expected {
            return internal_err!(
                "MatchRecognize has {expected} expressions, not {}",
                exprs.len()
            );
        }
        let mut exprs = exprs.into_iter();
        let partition_by = exprs.by_ref().take(self.partition_by.len()).collect();
        let order_by = self
            .order_by
            .iter()
            .zip(exprs.by_ref())
            .map(|(sort, expr)| SortExpr { expr, ..sort.clone() })
            .collect();
        let defines = self
            .defines
            .iter()
            .zip(exprs.by_ref())
            .map(|(definition, condition)| RowPatternDefinition {
                variable: definition.variable.clone(),
                condition,
            })
            .collect();
        let measures = self
            .measures
            .iter()
            .zip(exprs)
            .map(|(measure, expr)| RowPatternMeasure {
                name: measure.name.clone(),
                expr,
            })
            .collect();
        Self::try_new(
            input,
            partition_by,
            order_by,
            measures,
            self.rows_per_match,
            self.after_match_skip.clone(),
            self.pattern.clone(),
            self.variables.clone(),
            self.subsets.clone(),
            defines,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{col, lit};
    use arrow::datatypes::Schema;

    fn relation() -> LogicalPlan {
        let schema = Schema::new(vec![
            Field::new("g", DataType::Int64, true),
            Field::new("pos", DataType::Int64, true),
            Field::new("v", DataType::Int64, true),
        ]);
        LogicalPlan::EmptyRelation(crate::EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(DFSchema::try_from(schema).unwrap()),
        })
    }

    fn node(rows_per_match: RowsPerMatch) -> MatchRecognizeNode {
        let last = RowPatternFunction::Last.call(vec![col("v"), lit(0_i64)]);
        MatchRecognizeNode::try_new(
            relation(),
            vec![col("g")],
            vec![col("pos").sort(true, false)],
            vec![
                RowPatternMeasure {
                    name: "lv".to_string(),
                    expr: last,
                },
                RowPatternMeasure {
                    name: "mno".to_string(),
                    expr: RowPatternFunction::MatchNumber.call(vec![]),
                },
            ],
            rows_per_match,
            AfterMatchSkip::PastLastRow,
            RowPattern::Variable("A".to_string()),
            vec!["A".to_string()],
            vec![],
            vec![],
        )
        .unwrap()
    }

    #[test]
    fn one_row_per_match_outputs_partition_columns_then_measures() {
        let node = node(RowsPerMatch::OneRow);
        let names = node
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["g", "lv", "mno"]);
        assert_eq!(node.schema().field(1).data_type(), &DataType::Int64);
    }

    #[test]
    fn all_rows_per_match_orders_partition_order_measures_rest() {
        let node = node(RowsPerMatch::AllRows(EmptyMatchRows::Show));
        let names = node
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect::<Vec<_>>();
        assert_eq!(names, ["g", "pos", "lv", "mno", "v"]);
    }

    #[test]
    fn rebuilding_from_its_expressions_gives_the_same_node() {
        let node = node(RowsPerMatch::OneRow);
        let rebuilt = node
            .with_exprs_and_inputs(node.expressions(), vec![node.input.clone()])
            .unwrap();
        assert_eq!(rebuilt, node);
    }

    #[test]
    fn every_operation_round_trips_through_its_code() {
        for function in RowPatternFunction::ALL {
            assert_eq!(RowPatternFunction::from_code(function.code()), Some(function));
        }
        assert_eq!(
            RowPatternFunction::from_name("MATCH_NUMBER"),
            Some(RowPatternFunction::MatchNumber)
        );
        assert_eq!(RowPatternFunction::from_name("final"), None);
    }

    #[test]
    fn a_call_keeps_its_variable_and_semantics_in_its_function() {
        let call = RowPatternFunction::First.call_over(
            Some("A".to_string()),
            true,
            vec![col("v"), lit(1_i64)],
        );
        let read = RowPatternCall::of_expr(&call).unwrap();
        assert_eq!(read.function, RowPatternFunction::First);
        assert_eq!(read.variable, Some("A"));
        assert!(read.final_semantics);
        assert_eq!(read.args.len(), 2);
        assert_ne!(
            call,
            RowPatternFunction::First.call(vec![col("v"), lit(1_i64)])
        );
    }
}
