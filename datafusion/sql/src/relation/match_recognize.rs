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

//! The MATCH_RECOGNIZE clause, planned into a [`MatchRecognizeNode`] over the
//! relation it reads.
//!
//! A DEFINE or MEASURES expression is planned against the clause's own
//! scope: the input's columns unqualified (the universal row pattern
//! variable, read at the current row) and again under each pattern variable
//! and subset name, with the row pattern operations
//! ([`RowPatternFunction`]) in scope. The planned expression is then brought
//! into the canonical form the node holds: every column is an input column,
//! a column read through a pattern variable is the variable's `LAST` row,
//! and RUNNING / FINAL are folded into the operation they qualify. The rules
//! Oracle checks while it parses the clause are checked here, on the typed
//! expression: what may nest in a navigation or an aggregate (ORA-62506,
//! ORA-62507, ORA-62508), which aggregates the clause computes (ORA-62512),
//! FINAL in DEFINE (ORA-62509) and the form of an offset (ORA-62520).

use std::sync::Arc;

use arrow::datatypes::{DataType, Field};
use datafusion_common::tree_node::{Transformed, TransformedResult, TreeNode};
use datafusion_common::{
    Column, DFSchema, DataFusionError, Result, SchemaError, TableReference,
    internal_err, sqlstate_datafusion_err,
};
use datafusion_expr::expr::{AggregateFunction, Placeholder};
use datafusion_expr::row_pattern::{
    AfterMatchSkip, EmptyMatchRows, MatchRecognizeNode, RowPattern, RowPatternDefinition,
    RowPatternFunction, RowPatternMeasure, RowPatternSubset, RowsPerMatch,
};
use datafusion_expr::{Expr, Extension, LogicalPlan, SortExpr, lit};
use sqlparser::ast::{
    AfterMatchSkip as SqlAfterMatchSkip, AstBox, EmptyMatchesMode, Expr as SQLExpr, Ident,
    MatchRecognizePattern, MatchRecognizeSymbol, Measure, OrderByExpr,
    RepetitionQuantifier, RowsPerMatch as SqlRowsPerMatch, SubsetDefinition,
    SymbolDefinition, TableFactor,
};

use crate::planner::{PlannerContext, SqlToRel};

/// A MATCH_RECOGNIZE clause as written, over the FROM item it reads.
pub(super) struct MatchRecognizeClause {
    pub table: TableFactor,
    pub partition_by: Vec<SQLExpr>,
    pub order_by: Vec<OrderByExpr>,
    pub measures: Vec<Measure>,
    pub rows_per_match: Option<SqlRowsPerMatch>,
    pub after_match_skip: Option<SqlAfterMatchSkip>,
    pub pattern: MatchRecognizePattern,
    pub subsets: Vec<SubsetDefinition>,
    pub symbols: Vec<SymbolDefinition>,
}

/// The clause an expression of the node is written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Clause {
    Define,
    Measures,
}

fn oradb_error(sqlstate: &str, message: &str) -> DataFusionError {
    sqlstate_datafusion_err(sqlstate, message.to_string())
}

fn missing_pattern_keyword() -> DataFusionError {
    oradb_error("42601", "ORA-02000: missing PATTERN keyword")
}

fn illegal_variable_definition() -> DataFusionError {
    oradb_error("42000", "ORA-62503: illegal variable definition")
}

fn illegal_variable_reference() -> DataFusionError {
    oradb_error("42000", "ORA-62504: illegal variable reference")
}

fn illegal_nesting() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62506: illegal nesting of operators in MATCH_RECOGNIZE clause",
    )
}

fn illegal_match_number_or_classifier() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62507: illegal use of MATCH_NUMBER or CLASSIFIER in MATCH_RECOGNIZE clause",
    )
}

fn illegal_navigation_operands() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62508: illegal use of aggregates or navigation operators in MATCH_RECOGNIZE clause",
    )
}

fn illegal_running_or_final() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62509: illegal use of RUNNING or FINAL in MATCH_RECOGNIZE clause",
    )
}

fn unsupported_aggregate() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62512: This aggregate is not yet supported in MATCH_RECOGNIZE clause.",
    )
}

fn empty_quantified_subpattern() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62513: Quantified subpatterns that can have empty matches are not yet supported.",
    )
}

fn exclusion_with_unmatched_rows() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62515: Exclusion syntax cannot be used with WITH UNMATCHED ROWS.",
    )
}

fn illegal_offset() -> DataFusionError {
    oradb_error(
        "42000",
        "ORA-62520: illegal offset for MATCH_RECOGNIZE navigation operators",
    )
}

/// The aggregates a MATCH_RECOGNIZE clause computes over a variable's rows.
const ROW_PATTERN_AGGREGATES: [&str; 5] = ["count", "sum", "avg", "min", "max"];

/// The names a DEFINE or MEASURES expression reads rows through.
struct RowPatternScope<'a> {
    input_schema: &'a DFSchema,
    /// The primary pattern variables and the subsets.
    variables: Vec<String>,
    clause: Clause,
}

impl RowPatternScope<'_> {
    fn names_variable(&self, name: &str) -> bool {
        self.variables.iter().any(|variable| variable == name)
    }

    /// The input column named `name`, as the node's expressions read it.
    fn input_column(&self, name: &str) -> Result<Expr> {
        let (qualifier, field) = self
            .input_schema
            .qualified_field_with_unqualified_name(name)?;
        Ok(Expr::Column(Column::new(qualifier.cloned(), field.name())))
    }

    /// The variable a column reads through: `None` for an unqualified
    /// column, which the universal variable reads.
    fn column_variable(&self, column: &Column) -> Result<Option<String>> {
        match &column.relation {
            None => Ok(None),
            Some(qualifier) if self.names_variable(qualifier.table()) => {
                Ok(Some(qualifier.table().to_string()))
            }
            Some(_) => Err(illegal_variable_reference()),
        }
    }

    /// `expr` in canonical form.
    fn canonical(&self, expr: Expr) -> Result<Expr> {
        if let Some((function, args)) = RowPatternFunction::of_expr(&expr) {
            let args = args.to_vec();
            return self.operation(function, args);
        }
        match expr {
            Expr::Column(column) => match self.column_variable(&column)? {
                None => self.input_column(&column.name),
                // A column read through a variable is that variable's value
                // at the last row mapped to it.
                Some(variable) => Ok(RowPatternFunction::Last.call_over(
                    Some(variable),
                    false,
                    vec![self.input_column(&column.name)?, lit(0_i64)],
                )),
            },
            Expr::AggregateFunction(aggregate) => self.aggregate(aggregate, false),
            expr => expr
                .map_children(|child| self.canonical(child).map(Transformed::yes))
                .data(),
        }
    }

    /// A row pattern operation written with `args`, in canonical form.
    fn operation(&self, function: RowPatternFunction, args: Vec<Expr>) -> Result<Expr> {
        match function {
            RowPatternFunction::Prev | RowPatternFunction::Next => {
                let (target, offset) = self.operands(function, args, 1)?;
                let navigated =
                    RowPatternFunction::of_expr(&target).map(|(navigated, _)| navigated);
                let target = match navigated {
                    Some(
                        RowPatternFunction::First
                        | RowPatternFunction::Last
                        | RowPatternFunction::Running
                        | RowPatternFunction::Final,
                    ) => {
                        let logical = self.logical_operation(target)?;
                        if !matches!(
                            RowPatternFunction::of_expr(&logical),
                            Some((RowPatternFunction::First | RowPatternFunction::Last, _))
                        ) {
                            return Err(illegal_nesting());
                        }
                        logical
                    }
                    _ => {
                        let (value, variable) = self.row_value(target)?;
                        match variable {
                            None => value,
                            Some(variable) => RowPatternFunction::Last.call_over(
                                Some(variable),
                                false,
                                vec![value, lit(0_i64)],
                            ),
                        }
                    }
                };
                Ok(function.call(vec![target, offset]))
            }
            RowPatternFunction::First
            | RowPatternFunction::Last
            | RowPatternFunction::Running
            | RowPatternFunction::Final => self.logical_operation(function.call(args)),
            RowPatternFunction::Classifier | RowPatternFunction::MatchNumber => {
                if !args.is_empty() {
                    return Err(sqlstate_datafusion_err(
                        "42883",
                        format!("{}() takes no argument", function.name()),
                    ));
                }
                Ok(function.call(vec![]))
            }
            RowPatternFunction::Aggregate => {
                internal_err!("a row pattern aggregate reached planning in canonical form")
            }
        }
    }

    /// A FIRST or LAST call, or a RUNNING / FINAL around one or around an
    /// aggregate, in canonical form.
    fn logical_operation(&self, expr: Expr) -> Result<Expr> {
        let Some((function, args)) = RowPatternFunction::of_expr(&expr) else {
            return internal_err!("{expr} is no row pattern operation");
        };
        let args = args.to_vec();
        match function {
            RowPatternFunction::First | RowPatternFunction::Last => {
                self.first_or_last(function, args, false)
            }
            RowPatternFunction::Running | RowPatternFunction::Final => {
                let final_semantics = function == RowPatternFunction::Final;
                if final_semantics && self.clause == Clause::Define {
                    return Err(illegal_running_or_final());
                }
                let [operation] = <[Expr; 1]>::try_from(args)
                    .map_err(|_| illegal_running_or_final())?;
                let inner = RowPatternFunction::of_expr(&operation)
                    .map(|(inner, inner_args)| (inner, inner_args.to_vec()));
                match inner {
                    Some((
                        inner @ (RowPatternFunction::First | RowPatternFunction::Last),
                        inner_args,
                    )) => self.first_or_last(inner, inner_args, final_semantics),
                    Some(_) => Err(illegal_running_or_final()),
                    None => match operation {
                        Expr::AggregateFunction(aggregate) => {
                            self.aggregate(aggregate, final_semantics)
                        }
                        _ => Err(illegal_running_or_final()),
                    },
                }
            }
            _ => internal_err!("{expr} is no logical row pattern navigation"),
        }
    }

    fn first_or_last(
        &self,
        function: RowPatternFunction,
        args: Vec<Expr>,
        final_semantics: bool,
    ) -> Result<Expr> {
        let (value, offset) = self.operands(function, args, 0)?;
        let (value, variable) = self.row_value(value)?;
        Ok(function.call_over(variable, final_semantics, vec![value, offset]))
    }

    /// The value a navigation reads and its offset; `default_offset` when
    /// the call writes none.
    fn operands(
        &self,
        function: RowPatternFunction,
        args: Vec<Expr>,
        default_offset: i64,
    ) -> Result<(Expr, Expr)> {
        let mut args = args.into_iter();
        match (args.next(), args.next(), args.next()) {
            (Some(value), None, None) => Ok((value, lit(default_offset))),
            (Some(value), Some(offset), None) => Ok((value, offset_argument(offset)?)),
            _ => Err(sqlstate_datafusion_err(
                "42883",
                format!("{}() takes one or two arguments", function.name()),
            )),
        }
    }

    /// An expression a navigation or an aggregate reads at one row: it
    /// reads the columns of at most one variable and contains no row pattern
    /// operation. Returns it over input columns, with the variable.
    fn row_value(&self, expr: Expr) -> Result<(Expr, Option<String>)> {
        let mut read: Option<Option<String>> = None;
        let value = expr
            .transform_down(|expr| {
                if let Some((function, _)) = RowPatternFunction::of_expr(&expr) {
                    return Err(match function {
                        RowPatternFunction::Classifier | RowPatternFunction::MatchNumber => {
                            illegal_match_number_or_classifier()
                        }
                        _ => illegal_nesting(),
                    });
                }
                match expr {
                    Expr::AggregateFunction(_) => Err(illegal_nesting()),
                    Expr::Column(column) => {
                        let variable = self.column_variable(&column)?;
                        match &read {
                            None => read = Some(variable),
                            Some(seen) if *seen != variable => {
                                return Err(illegal_navigation_operands());
                            }
                            Some(_) => {}
                        }
                        Ok(Transformed::yes(self.input_column(&column.name)?))
                    }
                    expr => Ok(Transformed::no(expr)),
                }
            })
            .data()?;
        Ok((value, read.flatten()))
    }

    /// An aggregate over the rows mapped to the variable its arguments read,
    /// in canonical form. `COUNT(*)` counts every row of the match and
    /// `COUNT(v.*)` the rows mapped to `v`.
    fn aggregate(&self, aggregate: AggregateFunction, final_semantics: bool) -> Result<Expr> {
        if final_semantics && self.clause == Clause::Define {
            return Err(illegal_running_or_final());
        }
        let name = aggregate.func.name();
        let params = aggregate.params;
        if !ROW_PATTERN_AGGREGATES
            .iter()
            .any(|supported| name.eq_ignore_ascii_case(supported))
            || params.distinct
            || params.filter.is_some()
            || !params.order_by.is_empty()
        {
            return Err(unsupported_aggregate());
        }
        let mut read: Option<Option<String>> = None;
        let mut args = Vec::with_capacity(params.args.len());
        for arg in params.args {
            let (arg, variable) = match arg {
                #[expect(deprecated, reason = "a star argument is unresolved when planned")]
                Expr::Wildcard { qualifier, .. } => {
                    let variable = match qualifier {
                        None => None,
                        Some(qualifier) if self.names_variable(qualifier.table()) => {
                            Some(qualifier.table().to_string())
                        }
                        Some(_) => return Err(illegal_variable_reference()),
                    };
                    (lit(1_i64), variable)
                }
                arg => self.row_value(arg)?,
            };
            match &read {
                None => read = Some(variable),
                Some(seen) if *seen != variable => {
                    return Err(illegal_navigation_operands());
                }
                Some(_) => {}
            }
            args.push(arg);
        }
        let aggregate = Expr::AggregateFunction(AggregateFunction::new_udf(
            aggregate.func,
            args,
            false,
            None,
            vec![],
            None,
        ));
        Ok(RowPatternFunction::Aggregate.call_over(
            read.flatten(),
            final_semantics,
            vec![aggregate],
        ))
    }
}

/// A navigation offset as written: a number or a bind (ORA-62520 for any
/// other expression). Whether it is a non-negative number is checked when
/// the clause runs, where a bind has its value.
fn offset_argument(offset: Expr) -> Result<Expr> {
    match offset {
        Expr::Literal(..) => Ok(offset),
        Expr::Placeholder(Placeholder { id, field, bound }) => {
            let field = field
                .unwrap_or_else(|| Arc::new(Field::new("", DataType::Int64, true)));
            Ok(Expr::Placeholder(Placeholder {
                id,
                field: Some(field),
                bound,
            }))
        }
        _ => Err(illegal_offset()),
    }
}

/// The quantifier's bounds.
fn quantifier_bounds(quantifier: &RepetitionQuantifier) -> Result<(u32, Option<u32>)> {
    Ok(match quantifier {
        RepetitionQuantifier::ZeroOrMore => (0, None),
        RepetitionQuantifier::OneOrMore => (1, None),
        RepetitionQuantifier::AtMostOne => (0, Some(1)),
        RepetitionQuantifier::Exactly(n) => (*n, Some(*n)),
        RepetitionQuantifier::AtLeast(n) => (*n, None),
        RepetitionQuantifier::AtMost(m) => (0, Some(*m)),
        RepetitionQuantifier::Range(n, m) => {
            if n > m {
                return Err(oradb_error(
                    "42601",
                    "ORA-62501: invalid value specified for bounded quantifier in MATCH_RECOGNIZE clause",
                ));
            }
            (*n, Some(*m))
        }
    })
}

impl SqlToRel<'_> {
    pub(super) fn plan_match_recognize(
        &self,
        clause: MatchRecognizeClause,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let input = self.create_relation(clause.table, planner_context)?;
        let input_schema = Arc::clone(input.schema());
        for (index, field) in input_schema.fields().iter().enumerate() {
            if input_schema.fields()[..index]
                .iter()
                .any(|earlier| earlier.name() == field.name())
            {
                return Err(sqlstate_datafusion_err(
                    "42702",
                    format!("ORA-00918: {}: column ambiguously specified", field.name()),
                ));
            }
        }

        let partition_by = clause
            .partition_by
            .into_iter()
            .map(|expr| {
                match self.sql_to_expr(expr, &input_schema, planner_context)? {
                    column @ Expr::Column(_) => Ok(column),
                    _ => Err(missing_pattern_keyword()),
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let order_by = self
            .order_by_to_sort_expr(
                clause.order_by,
                &input_schema,
                planner_context,
                false,
                None,
            )?
            .into_iter()
            .map(|sort| match &sort.expr {
                Expr::Column(_) => Ok(sort),
                _ => Err(missing_pattern_keyword()),
            })
            .collect::<Result<Vec<SortExpr>>>()?;

        let pattern = self.row_pattern(clause.pattern)?;
        let mut variables: Vec<String> = Vec::new();
        pattern.visit_variables(&mut |name| {
            if !variables.iter().any(|variable| variable == name) {
                variables.push(name.to_string());
            }
        });

        let mut subsets: Vec<RowPatternSubset> = Vec::new();
        for SubsetDefinition { name, symbols } in clause.subsets {
            let name = self.ident_normalizer.normalize(name);
            if variables.contains(&name) || subsets.iter().any(|subset| subset.name == name)
            {
                return Err(illegal_variable_definition());
            }
            let members = symbols
                .into_iter()
                .map(|symbol| {
                    let member = self.ident_normalizer.normalize(symbol);
                    if variables.contains(&member) {
                        Ok(member)
                    } else {
                        Err(illegal_variable_reference())
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            subsets.push(RowPatternSubset {
                name,
                variables: members,
            });
        }
        let names: Vec<String> = variables
            .iter()
            .cloned()
            .chain(subsets.iter().map(|subset| subset.name.clone()))
            .collect();

        let rows_per_match = match clause.rows_per_match {
            None | Some(SqlRowsPerMatch::OneRow) => RowsPerMatch::OneRow,
            Some(SqlRowsPerMatch::AllRows(mode)) => RowsPerMatch::AllRows(match mode {
                None | Some(EmptyMatchesMode::Show) => EmptyMatchRows::Show,
                Some(EmptyMatchesMode::Omit) => EmptyMatchRows::Omit,
                Some(EmptyMatchesMode::WithUnmatched) => EmptyMatchRows::WithUnmatched,
            }),
        };
        if rows_per_match == RowsPerMatch::AllRows(EmptyMatchRows::WithUnmatched)
            && pattern.has_exclusion()
        {
            return Err(exclusion_with_unmatched_rows());
        }
        let skip_target = |ident: Ident| -> Result<String> {
            let name = self.ident_normalizer.normalize(ident);
            if names.contains(&name) {
                Ok(name)
            } else {
                Err(illegal_variable_reference())
            }
        };
        let after_match_skip = match clause.after_match_skip {
            None | Some(SqlAfterMatchSkip::PastLastRow) => AfterMatchSkip::PastLastRow,
            Some(SqlAfterMatchSkip::ToNextRow) => AfterMatchSkip::ToNextRow,
            Some(SqlAfterMatchSkip::ToFirst(ident)) => {
                AfterMatchSkip::ToFirst(skip_target(ident)?)
            }
            Some(SqlAfterMatchSkip::ToLast(ident)) => {
                AfterMatchSkip::ToLast(skip_target(ident)?)
            }
            // `SKIP TO v` skips to the first row of `v` on Oracle Database
            // 23.26, against its documentation's "same as LAST" (measured
            // twice).
            Some(SqlAfterMatchSkip::To(ident)) => {
                AfterMatchSkip::ToFirst(skip_target(ident)?)
            }
        };

        let scope_schema = row_pattern_schema(&input_schema, &names)?;
        let define_scope = RowPatternScope {
            input_schema: &input_schema,
            variables: names.clone(),
            clause: Clause::Define,
        };
        let mut defines: Vec<RowPatternDefinition> = Vec::new();
        for SymbolDefinition { symbol, definition } in clause.symbols {
            let variable = self.ident_normalizer.normalize(symbol);
            if !variables.contains(&variable)
                || defines
                    .iter()
                    .any(|defined| defined.variable == variable)
            {
                return Err(illegal_variable_definition());
            }
            let condition = self.row_pattern_expr(
                definition,
                &scope_schema,
                &define_scope,
                planner_context,
            )?;
            defines.push(RowPatternDefinition {
                variable,
                condition,
            });
        }
        let measure_scope = RowPatternScope {
            input_schema: &input_schema,
            variables: names.clone(),
            clause: Clause::Measures,
        };
        let measures = clause
            .measures
            .into_iter()
            .map(|Measure { expr, alias }| {
                Ok(RowPatternMeasure {
                    name: self.ident_normalizer.normalize(alias),
                    expr: self.row_pattern_expr(
                        expr,
                        &scope_schema,
                        &measure_scope,
                        planner_context,
                    )?,
                })
            })
            .collect::<Result<Vec<_>>>()?;

        let node = MatchRecognizeNode::try_new(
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
        )?;
        if node.rows_per_match == RowsPerMatch::OneRow
            && node.partition_by.is_empty()
            && node.measures.is_empty()
        {
            return Err(oradb_error(
                "42000",
                "ORA-30732: table contains no user-visible columns",
            ));
        }
        Ok(LogicalPlan::Extension(Extension {
            node: Arc::new(node),
        }))
    }

    /// A DEFINE or MEASURES expression planned in the clause's scope, in
    /// canonical form.
    fn row_pattern_expr(
        &self,
        sql: SQLExpr,
        scope_schema: &DFSchema,
        scope: &RowPatternScope<'_>,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let outer = planner_context.set_in_row_pattern(true);
        let planned = self.sql_to_expr(sql, scope_schema, planner_context);
        planner_context.set_in_row_pattern(outer);
        let planned = planned.map_err(|error| {
            // A qualifier that names no variable names nothing in the clause:
            // not the relation's own name, not an alias.
            let unknown_qualifier = match error.find_root() {
                DataFusionError::SchemaError(schema_error, _) => matches!(
                    schema_error.as_ref(),
                    SchemaError::FieldNotFound { field, .. }
                        if field.relation.as_ref().is_some_and(
                            |relation| !scope.names_variable(relation.table())
                        )
                ),
                _ => false,
            };
            if unknown_qualifier {
                illegal_variable_reference()
            } else {
                error
            }
        })?;
        scope.canonical(planned)
    }

    /// The PATTERN clause as the node holds it.
    fn row_pattern(&self, pattern: MatchRecognizePattern) -> Result<RowPattern> {
        Ok(match pattern {
            MatchRecognizePattern::Symbol(symbol) => self.pattern_symbol(symbol),
            MatchRecognizePattern::Exclude(pattern) => {
                RowPattern::Exclude(Box::new(self.row_pattern(AstBox::into_owned(pattern))?))
            }
            MatchRecognizePattern::Permute(symbols) => RowPattern::Permute(
                symbols
                    .into_iter()
                    .map(|symbol| match symbol {
                        MatchRecognizeSymbol::Named(ident) => {
                            Ok(self.ident_normalizer.normalize(ident))
                        }
                        _ => Err(missing_pattern_keyword()),
                    })
                    .collect::<Result<Vec<_>>>()?,
            ),
            MatchRecognizePattern::Concat(patterns) => RowPattern::Concat(
                patterns
                    .into_iter()
                    .map(|pattern| self.row_pattern(pattern))
                    .collect::<Result<Vec<_>>>()?,
            ),
            MatchRecognizePattern::Group(pattern) => {
                self.row_pattern(AstBox::into_owned(pattern))?
            }
            MatchRecognizePattern::Alternation(patterns) => RowPattern::Alternation(
                patterns
                    .into_iter()
                    .map(|pattern| self.row_pattern(pattern))
                    .collect::<Result<Vec<_>>>()?,
            ),
            MatchRecognizePattern::Repetition {
                pattern,
                quantifier,
                reluctant,
            } => {
                let pattern = self.row_pattern(AstBox::into_owned(pattern))?;
                if pattern.matches_empty() {
                    return Err(empty_quantified_subpattern());
                }
                let (min, max) = quantifier_bounds(&quantifier)?;
                RowPattern::Repeat {
                    pattern: Box::new(pattern),
                    min,
                    max,
                    reluctant,
                }
            }
        })
    }

    fn pattern_symbol(&self, symbol: MatchRecognizeSymbol) -> RowPattern {
        match symbol {
            MatchRecognizeSymbol::Named(ident) => {
                RowPattern::Variable(self.ident_normalizer.normalize(ident))
            }
            MatchRecognizeSymbol::Start => RowPattern::Start,
            MatchRecognizeSymbol::End => RowPattern::End,
        }
    }
}

/// The scope of a DEFINE or MEASURES expression: the input's columns
/// unqualified, then once more under each of `names`.
fn row_pattern_schema(input_schema: &DFSchema, names: &[String]) -> Result<DFSchema> {
    let mut fields: Vec<(Option<TableReference>, Arc<Field>)> = input_schema
        .fields()
        .iter()
        .map(|field| (None, Arc::clone(field)))
        .collect();
    for name in names {
        let qualifier = TableReference::bare(name.clone());
        fields.extend(
            input_schema
                .fields()
                .iter()
                .map(|field| (Some(qualifier.clone()), Arc::clone(field))),
        );
    }
    DFSchema::new_with_metadata(fields, input_schema.metadata().clone())
}
