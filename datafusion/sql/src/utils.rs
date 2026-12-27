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

//! SQL Utility Functions

use std::vec;

use arrow::datatypes::{
    DataType, DECIMAL128_MAX_PRECISION, DECIMAL256_MAX_PRECISION, DECIMAL_DEFAULT_SCALE,
};
use datafusion_common::error::sqlstate_datafusion_err;
use datafusion_common::hash_map::Entry;
use datafusion_common::refusal_err;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion, TreeNodeRewriter,
};
use datafusion_common::{
    assert_or_internal_err, exec_datafusion_err, exec_err, internal_err, Column, DFSchema, DFSchemaRef, Diagnostic, HashMap, Location, Result, Span,
};
use datafusion_expr::arguments::check_argument_notation;
use datafusion_expr::builder::get_struct_unnested_columns;
use datafusion_expr::expr::{
    Alias, GroupingSet, Unnest, WindowFunction, WindowFunctionParams,
};
use datafusion_expr::utils::{expr_as_column_expr, find_column_exprs};
use datafusion_expr::{col, ColumnUnnestList, Expr, ExprSchemable, LogicalPlan};

use indexmap::IndexMap;
use sqlparser::ast::{FunctionArg, Ident, Value};

use crate::expr::expanded_calls::read_expanded_calls;
use crate::outer_aggregates::columns_read_by_subqueries;

/// Convert a parser source span at the SQL frontend boundary. Empty parser
/// spans represent missing location information and are not propagated. An
/// embedder that refuses a reference it binds itself reports it at the span
/// this gives.
pub fn convert_parser_span(span: sqlparser::tokenizer::Span) -> Option<Span> {
    if span == sqlparser::tokenizer::Span::empty() {
        None
    } else {
        Some(Span::new(
            Location::new(span.start.line, span.start.column),
            Location::new(span.end.line, span.end.column),
        ))
    }
}

/// The diagnostic span of an error about a whole expression or argument: from
/// where PostgreSQL locates it (`location`, e.g. [`sqlparser::ast::Expr::location`])
/// to the end of its source `extent`, so the error position is the location
/// rather than the start of any enclosing parentheses or literal type name.
pub fn convert_parser_location(
    location: sqlparser::tokenizer::Location,
    extent: sqlparser::tokenizer::Span,
) -> Option<Span> {
    convert_parser_span(extent).map(|extent| {
        Span::new(Location::new(location.line, location.column), extent.end)
    })
}

/// Whether the last of a call's arguments is written `VARIADIC`, the one place
/// PostgreSQL's grammar has the label.
pub(crate) fn writes_variadic(args: &[FunctionArg]) -> Result<bool> {
    let labelled = args
        .iter()
        .position(|arg| matches!(arg, FunctionArg::Variadic(_)));
    match labelled {
        Some(position) if position + 1 < args.len() => Err(sqlstate_datafusion_err(
            "42601",
            "syntax error: VARIADIC labels the last argument of a call",
        )),
        labelled => Ok(labelled.is_some()),
    }
}

/// Make a best-effort attempt at resolving all columns in the expression tree
pub(crate) fn resolve_columns(expr: &Expr, plan: &LogicalPlan) -> Result<Expr> {
    expr.clone()
        .transform_up(|nested_expr| {
            match nested_expr {
                Expr::Column(col) => {
                    let (qualifier, field) =
                        plan.schema().qualified_field_from_column(&col)?;
                    Ok(Transformed::yes(Expr::Column(Column::from((
                        qualifier, field,
                    )))))
                }
                _ => {
                    // keep recursing
                    Ok(Transformed::no(nested_expr))
                }
            }
        })
        .data()
}

/// Rebuilds an `Expr` as a projection on top of a collection of `Expr`'s,
/// where `plan` computes each of `base_exprs` as the expression at its position
/// in `computed`.
///
/// For example, the expression `a + b < 1` would require, as input, the 2
/// individual columns, `a` and `b`. But, if the base expressions already
/// contain the `a + b` result, then that may be used in lieu of the `a` and
/// `b` columns.
///
/// This is useful in the context of a query like:
///
/// SELECT a + b < 1 ... GROUP BY a + b
///
/// where post-aggregation, `a + b` need not be a projection against the
/// individual columns `a` and `b`, but rather it is a projection against the
/// `a + b` found in the GROUP BY.
pub(crate) fn rebase_expr_onto(
    expr: &Expr,
    base_exprs: &[Expr],
    computed: &[Expr],
    plan: &LogicalPlan,
) -> Result<Expr> {
    expr.clone()
        .transform_down(|nested_expr| {
            match base_exprs.iter().position(|base| *base == nested_expr) {
                Some(position) => Ok(Transformed::yes(expr_as_column_expr(
                    &computed[position],
                    plan,
                )?)),
                None => Ok(Transformed::no(nested_expr)),
            }
        })
        .data()
}

/// What begins a name [`distinctly_named_calls`] and
/// [`distinctly_named_keys`] give. An SQL identifier holds no NUL.
const OWN_NAME: &str = "\0";

/// The aggregate or window calls `calls` as the node of their query block
/// computes them, each under an output name of its own. A call's schema name
/// leaves out its casts, the schema of its function and what its subqueries
/// read, so `max(a::text)` and `max(a)` share one, and so do two calls over
/// `id IN (SELECT 1)` and `id IN (SELECT 2)`; what the later call has of its
/// own takes a name instead.
pub(crate) fn distinctly_named_calls(calls: &[Expr]) -> Vec<Expr> {
    let mut named: HashMap<String, usize> = HashMap::new();
    calls
        .iter()
        .enumerate()
        .map(|(position, call)| match named.entry(call.schema_name().to_string()) {
            Entry::Vacant(name) => {
                name.insert(position);
                call.clone()
            }
            Entry::Occupied(first) => with_part_named(
                call.clone(),
                &calls[*first.get()],
                format!("{OWN_NAME}part_of_call_{position}"),
            ),
        })
        .collect()
}

/// `call` with the first of its parts that `other`, a call of the same schema
/// name, has not under the name `name`: its first argument when the two
/// differ in their function alone.
fn with_part_named(mut call: Expr, other: &Expr, name: String) -> Expr {
    fn parts(call: &mut Expr) -> Vec<&mut Expr> {
        let (args, partition_by, order_by, filter) = match call {
            Expr::AggregateFunction(aggregate) => {
                let params = &mut aggregate.params;
                (
                    &mut params.args,
                    None,
                    &mut params.order_by,
                    &mut params.filter,
                )
            }
            Expr::WindowFunction(window) => {
                let params = &mut window.params;
                (
                    &mut params.args,
                    Some(&mut params.partition_by),
                    &mut params.order_by,
                    &mut params.filter,
                )
            }
            _ => return Vec::new(),
        };
        args.iter_mut()
            .chain(partition_by.into_iter().flatten())
            .chain(order_by.iter_mut().map(|sort| &mut sort.expr))
            .chain(filter.iter_mut().map(|filter| filter.as_mut()))
            .collect()
    }

    let mut other = other.clone();
    let position = parts(&mut call)
        .iter()
        .zip(parts(&mut other))
        .position(|(part, same)| **part != *same)
        .unwrap_or(0);
    if let Some(part) = parts(&mut call).into_iter().nth(position) {
        *part = std::mem::take(part).alias(name);
    }
    call
}

/// The grouping expressions `keys` as the aggregation computes them, each under
/// an output name of its own: a name of two keys, `id IN (SELECT 1)` and
/// `id IN (SELECT 2)` or `a::text` and `a`, stays that of a column among them,
/// else that of the first. A key written in several grouping sets is one key.
pub(crate) fn distinctly_named_keys(keys: &[Expr]) -> Vec<Expr> {
    let mut distinct: Vec<Expr> = Vec::new();
    for key in keys {
        let elements: Vec<&Expr> = match key {
            Expr::GroupingSet(set) => set.distinct_expr(),
            key => vec![key],
        };
        for element in elements {
            if !distinct.contains(element) {
                distinct.push(element.clone());
            }
        }
    }
    // A column has the name whatever the order it is written in.
    let mut named: HashMap<String, usize> = HashMap::new();
    for columns in [true, false] {
        for (position, key) in distinct.iter().enumerate() {
            if matches!(key, Expr::Column(_)) == columns {
                named
                    .entry(key.schema_name().to_string())
                    .or_insert(position);
            }
        }
    }
    let own_name = |key: Expr| match distinct.iter().position(|known| *known == key) {
        Some(position) if named.get(&key.schema_name().to_string()) != Some(&position) => {
            key.alias(format!("{OWN_NAME}grouping_key_{position}"))
        }
        _ => key,
    };
    let own_names = |keys: &[Expr]| keys.iter().cloned().map(own_name).collect::<Vec<_>>();
    keys.iter()
        .map(|key| match key {
            Expr::GroupingSet(set) => Expr::GroupingSet(match set {
                GroupingSet::Rollup(keys) => GroupingSet::Rollup(own_names(keys)),
                GroupingSet::Cube(keys) => GroupingSet::Cube(own_names(keys)),
                GroupingSet::GroupingSets(sets) => GroupingSet::GroupingSets(
                    sets.iter().map(|keys| own_names(keys)).collect(),
                ),
            }),
            key => own_name(key.clone()),
        })
        .collect()
}

/// `key`, one of [`distinctly_named_keys`], as the query writes it.
pub(crate) fn key_as_written(key: &Expr) -> &Expr {
    match key {
        Expr::Alias(alias)
            if alias.name.starts_with(&format!("{OWN_NAME}grouping_key_")) =>
        {
            alias.expr.as_ref()
        }
        key => key,
    }
}

/// The aggregate calls `calls` of an aggregation by `keys`
/// ([`distinctly_named_keys`]), the arguments of GROUPING, each of which is a
/// key, being those keys.
pub(crate) fn grouping_calls_over_keys(calls: &[Expr], keys: &[Expr]) -> Vec<Expr> {
    let renamed: Vec<&Expr> = keys
        .iter()
        .flat_map(|key| match key {
            Expr::GroupingSet(set) => set.distinct_expr(),
            key => vec![key],
        })
        .filter(|key| key_as_written(key) != *key)
        .collect();
    calls
        .iter()
        .cloned()
        .map(|mut call| {
            if let Expr::AggregateFunction(aggregate) = &mut call
                && aggregate.func.name() == "grouping"
            {
                for argument in &mut aggregate.params.args {
                    if let Some(key) =
                        renamed.iter().find(|key| key_as_written(key) == argument)
                    {
                        *argument = (*key).clone();
                    }
                }
            }
            call
        })
        .collect()
}

/// `rebased`, the select item `written` over the rows of an aggregation, under
/// the name the item has: a column of such rows can have a name of its own
/// ([`distinctly_named_keys`]).
pub(crate) fn under_written_name(rebased: Expr, written: &Expr) -> Expr {
    match &rebased {
        Expr::Column(column) if column.name.starts_with(OWN_NAME) => {
            let (relation, name) = written.qualified_name();
            rebased.alias_qualified(relation, name)
        }
        _ => rebased,
    }
}

/// [`check_argument_notation`] over a call's analyzed `args`. PostgreSQL judges
/// the notation after it has analyzed every argument, so an argument that is
/// wrong in itself, such as a column nothing in scope has, is reported first.
pub(crate) fn check_call_notation(
    args: &[Expr],
    arg_names: &[Option<String>],
    arg_spans: &[Option<Span>],
    schema: &DFSchema,
) -> Result<()> {
    check_argument_notation(arg_names, arg_spans).or_else(|fault| {
        args.iter()
            .try_for_each(|arg| arg.get_type(schema).map(drop))?;
        Err(fault)
    })
}

/// Determines if the set of `Expr`'s are a valid projection on the input
/// `Expr::Column`'s.
pub(crate) fn check_columns_satisfy_exprs(
    columns: &[Expr],
    exprs: &[Expr],
) -> Result<()> {
    columns.iter().try_for_each(|c| match c {
        Expr::Column(_) => Ok(()),
        _ => internal_err!("Expr::Column are required"),
    })?;
    let column_exprs = find_column_exprs(exprs);
    for e in &column_exprs {
        match e {
            Expr::GroupingSet(GroupingSet::Rollup(exprs)) => {
                for e in exprs {
                    check_column_satisfies_expr(columns, e)?;
                }
            }
            Expr::GroupingSet(GroupingSet::Cube(exprs)) => {
                for e in exprs {
                    check_column_satisfies_expr(columns, e)?;
                }
            }
            Expr::GroupingSet(GroupingSet::GroupingSets(lists_of_exprs)) => {
                for exprs in lists_of_exprs {
                    for e in exprs {
                        check_column_satisfies_expr(columns, e)?;
                    }
                }
            }
            _ => check_column_satisfies_expr(columns, e)?,
        }
    }
    Ok(())
}

/// A column that is neither grouped nor aggregated is PostgreSQL's
/// grouping_error, which names the column by its range variable's name and
/// its own: `column "t.c" must appear in the GROUP BY clause or be used in
/// an aggregate function`.
fn check_column_satisfies_expr(columns: &[Expr], expr: &Expr) -> Result<()> {
    if !columns.contains(expr) {
        let diagnostic = Diagnostic::new_error(
            format!(
                "'{expr}' must appear in GROUP BY clause because it's not an aggregate expression"
            ),
            expr.spans().and_then(|spans| spans.first()),
        )
        .with_help(format!("Either add '{expr}' to GROUP BY clause, or use an aggregate function like ANY_VALUE({expr})"), None);
        let column = match expr {
            Expr::Column(column) => match column.written_relation() {
                Some(relation) => format!("{}.{}", relation.table(), column.name),
                None => column.name.clone(),
            },
            other => other.to_string(),
        };
        return Err(sqlstate_datafusion_err(
            "42803",
            format!(
                "column \"{column}\" must appear in the GROUP BY clause or be used in an aggregate function"
            ),
        )
        .with_diagnostic(diagnostic));
    }
    Ok(())
}

/// Returns mapping of each alias (`String`) to the expression (`Expr`) it is
/// aliasing.
pub(crate) fn extract_aliases(exprs: &[Expr]) -> HashMap<String, Expr> {
    exprs
        .iter()
        .filter_map(|expr| match expr {
            Expr::Alias(Alias { expr, name, .. }) => Some((name.clone(), *expr.clone())),
            _ => None,
        })
        .collect::<HashMap<String, Expr>>()
}

/// Rebuilds an `Expr` with columns that refer to aliases replaced by the
/// alias' underlying `Expr`.
pub(crate) fn resolve_aliases_to_exprs(
    expr: Expr,
    aliases: &HashMap<String, Expr>,
) -> Result<Expr> {
    expr.transform_up(|nested_expr| match nested_expr {
        Expr::Column(c) if c.relation.is_none() => {
            if let Some(aliased_expr) = aliases.get(&c.name) {
                Ok(Transformed::yes(aliased_expr.clone()))
            } else {
                Ok(Transformed::no(Expr::Column(c)))
            }
        }
        _ => Ok(Transformed::no(nested_expr)),
    })
    .data()
}

/// Given a slice of window expressions sharing the same sort key, find their common partition
/// keys.
pub fn window_expr_common_partition_keys(window_exprs: &[Expr]) -> Result<&[Expr]> {
    let all_partition_keys = window_exprs
        .iter()
        .map(|expr| match expr {
            Expr::WindowFunction(window_fun) => {
                let WindowFunction {
                    params: WindowFunctionParams { partition_by, .. },
                    ..
                } = window_fun.as_ref();
                Ok(partition_by)
            }
            Expr::Alias(Alias { expr, .. }) => match expr.as_ref() {
                Expr::WindowFunction(window_fun) => {
                    let WindowFunction {
                        params: WindowFunctionParams { partition_by, .. },
                        ..
                    } = window_fun.as_ref();
                    Ok(partition_by)
                }
                expr => exec_err!("Impossibly got non-window expr {expr:?}"),
            },
            expr => exec_err!("Impossibly got non-window expr {expr:?}"),
        })
        .collect::<Result<Vec<_>>>()?;
    let result = all_partition_keys
        .iter()
        .min_by_key(|s| s.len())
        .ok_or_else(|| exec_datafusion_err!("No window expressions found"))?;
    Ok(result)
}

/// Returns a validated `DataType` for the specified precision and
/// scale
pub(crate) fn make_decimal_type(
    precision: Option<u64>,
    scale: Option<i64>,
) -> Result<DataType> {
    // postgres like behavior
    let (written_precision, written_scale) = match (precision, scale) {
        (Some(p), s) => (p, s.unwrap_or(0)),
        (None, Some(_)) => {
            return refusal_err!("42601", "Cannot specify only scale for decimal data type");
        }
        (None, None) => (
            u64::from(DECIMAL128_MAX_PRECISION),
            i64::from(DECIMAL_DEFAULT_SCALE),
        ),
    };

    let declared = u8::try_from(written_precision)
        .ok()
        .zip(i8::try_from(written_scale).ok())
        .filter(|(precision, scale)| {
            (1..=DECIMAL256_MAX_PRECISION).contains(precision)
                && scale.unsigned_abs() <= *precision
        });
    let Some((precision, scale)) = declared else {
        return refusal_err!("22023",
            "Decimal(precision = {written_precision}, scale = {written_scale}) should satisfy `0 < precision <= 76`, and `scale <= precision`."
        );
    };
    if precision > DECIMAL128_MAX_PRECISION {
        Ok(DataType::Decimal256(precision, scale))
    } else {
        Ok(DataType::Decimal128(precision, scale))
    }
}

/// Normalize an owned identifier following PostgreSQL rules: an unquoted
/// identifier is ASCII-folded to lowercase, a quoted identifier is preserved
/// verbatim and compares case-sensitively. This matches
/// `datafusion_common::utils::parse_identifiers_normalized` so the SqlToRel
/// column/alias path and `TableReference::parse_str` agree.
pub(crate) fn normalize_ident(id: Ident) -> String {
    match id.quote_style {
        Some(_) => id.value,
        None => id.value.to_ascii_lowercase(),
    }
}

pub(crate) fn value_to_string(value: &Value) -> Option<String> {
    match value {
        Value::SingleQuotedString(s) => Some(s.to_string()),
        Value::AlternativeQuotedString(s) => Some(s.value.clone()),
        Value::DollarQuotedString(s) => Some(s.to_string()),
        Value::Number(_, _) | Value::Boolean(_) => Some(value.to_string()),
        Value::UnicodeStringLiteral(s) => Some(s.to_string()),
        Value::EscapedStringLiteral(s) => Some(s.to_string()),
        Value::DoubleQuotedString(_)
        | Value::NationalStringLiteral(_)
        | Value::NationalAlternativeQuotedString(_)
        | Value::SingleQuotedByteStringLiteral(_)
        | Value::HexStringLiteral(_)
        | Value::Null
        | Value::Placeholder(_)
        | Value::OracleBinaryFloat(_)
        | Value::OracleBinaryDouble(_)
        | Value::PlSqlInquiryDirective(_) => None,
    }
}

pub(crate) fn rewrite_recursive_unnests_bottom_up(
    input: &LogicalPlan,
    unnest_placeholder_columns: &mut IndexMap<Column, Option<Vec<ColumnUnnestList>>>,
    inner_projection_exprs: &mut Vec<Expr>,
    original_exprs: &[Expr],
) -> Result<Vec<Expr>> {
    Ok(original_exprs
        .iter()
        .map(|expr| {
            rewrite_recursive_unnest_bottom_up(
                input,
                unnest_placeholder_columns,
                inner_projection_exprs,
                expr,
            )
        })
        .collect::<Result<Vec<_>>>()?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>())
}

pub const UNNEST_PLACEHOLDER: &str = "__unnest_placeholder";

/*
This is only usedful when used with transform down up
A full example of how the transformation works:
 */
struct RecursiveUnnestRewriter<'a> {
    input_schema: &'a DFSchemaRef,
    root_expr: &'a Expr,
    // Useful to detect which child expr is a part of/ not a part of unnest operation
    top_most_unnest: Option<Unnest>,
    consecutive_unnest: Vec<Option<Unnest>>,
    inner_projection_exprs: &'a mut Vec<Expr>,
    columns_unnestings: &'a mut IndexMap<Column, Option<Vec<ColumnUnnestList>>>,
    transformed_root_exprs: Option<Vec<Expr>>,
}
impl RecursiveUnnestRewriter<'_> {
    /// This struct stores the history of expr
    /// during its tree-traversal with a notation of
    /// \[None,**Unnest(exprA)**,**Unnest(exprB)**,None,None\]
    /// then this function will returns \[**Unnest(exprA)**,**Unnest(exprB)**\]
    ///
    /// The first item will be the inner most expr
    fn get_latest_consecutive_unnest(&self) -> Vec<Unnest> {
        self.consecutive_unnest
            .iter()
            .rev()
            .skip_while(|item| item.is_none())
            .take_while(|item| item.is_some())
            .to_owned()
            .cloned()
            .map(|item| item.unwrap())
            .collect()
    }

    /// The label by which the placeholders of the list `expr`, expanded
    /// `level` times, are named: a column as a query names it, any other list
    /// by its schema name, with a number where another list of the projection,
    /// or one expanded before, has the name. A schema name leaves out what
    /// tells some lists apart, as the arguments of the call whose rows a
    /// subquery gathers.
    fn placeholder_label(&self, expr: &Expr, level: usize) -> String {
        let name = match expr {
            Expr::Column(column) => column.to_string(),
            expr => expr.schema_name().to_string(),
        };
        let mut label = name.clone();
        let mut repeats = 0;
        while self.names_another_list(&label, expr, level) {
            repeats += 1;
            label = format!("{name}:{repeats}");
        }
        label
    }

    fn names_another_list(&self, label: &str, expr: &Expr, level: usize) -> bool {
        let placeholder = format!("{UNNEST_PLACEHOLDER}({label})");
        self.inner_projection_exprs.iter().any(|projected| {
            matches!(
                projected,
                Expr::Alias(alias) if alias.name == placeholder && *alias.expr != *expr
            )
        }) || self.input_schema.has_column_with_unqualified_name(&format!(
            "{UNNEST_PLACEHOLDER}({label},depth={level})"
        ))
    }

    fn transform(
        &mut self,
        level: usize,
        alias_name: String,
        expr_in_unnest: &Expr,
        struct_allowed: bool,
    ) -> Result<Vec<Expr>> {
        let inner_expr_name = self.placeholder_label(expr_in_unnest, level);

        // Full context, we are trying to plan the execution as InnerProjection->Unnest->OuterProjection
        // inside unnest execution, each column inside the inner projection
        // will be transformed into new columns. Thus we need to keep track of these placeholding column names
        let placeholder_name = format!("{UNNEST_PLACEHOLDER}({inner_expr_name})");
        let post_unnest_name =
            format!("{UNNEST_PLACEHOLDER}({inner_expr_name},depth={level})");
        // This is due to the fact that unnest transformation should keep the original
        // column name as is, to comply with group by and order by
        let placeholder_column = Column::from_name(placeholder_name.clone());
        let field = expr_in_unnest.to_field(self.input_schema)?.1;
        let data_type = field.data_type();

        match data_type {
            DataType::Struct(inner_fields) => {
                assert_or_internal_err!(
                    struct_allowed,
                    "unnest on struct can only be applied at the root level of select expression"
                );
                push_projection_dedupl(
                    self.inner_projection_exprs,
                    expr_in_unnest.clone().alias(placeholder_name.clone()),
                );
                self.columns_unnestings
                    .insert(Column::from_name(placeholder_name.clone()), None);
                Ok(get_struct_unnested_columns(&placeholder_name, inner_fields)
                    .into_iter()
                    .map(Expr::Column)
                    .collect())
            }
            DataType::List(_)
            | DataType::FixedSizeList(_, _)
            | DataType::LargeList(_) => {
                push_projection_dedupl(
                    self.inner_projection_exprs,
                    expr_in_unnest.clone().alias(placeholder_name.clone()),
                );

                let post_unnest_expr = col(post_unnest_name.clone()).alias(alias_name);
                let list_unnesting = self
                    .columns_unnestings
                    .entry(placeholder_column)
                    .or_insert(Some(vec![]));
                let unnesting = ColumnUnnestList {
                    output_column: Column::from_name(post_unnest_name),
                    depth: level,
                };
                let list_unnestings = list_unnesting.as_mut().unwrap();
                if !list_unnestings.contains(&unnesting) {
                    list_unnestings.push(unnesting);
                }
                Ok(vec![post_unnest_expr])
            }
            _ => {
                internal_err!("unnest on non-list or struct type is not supported")
            }
        }
    }
}

impl TreeNodeRewriter for RecursiveUnnestRewriter<'_> {
    type Node = Expr;

    /// This downward traversal needs to keep track of:
    /// - Whether or not some unnest expr has been visited from the top util the current node
    /// - If some unnest expr has been visited, maintain a stack of such information, this
    ///   is used to detect if some recursive unnest expr exists (e.g **unnest(unnest(unnest(3d column))))**
    fn f_down(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        if let Expr::Unnest(ref unnest_expr) = expr {
            let field = unnest_expr.expr.to_field(self.input_schema)?.1;
            let data_type = field.data_type();
            self.consecutive_unnest.push(Some(unnest_expr.clone()));
            // if expr inside unnest is a struct, do not consider
            // the next unnest as consecutive unnest (if any)
            // meaning unnest(unnest(struct_arr_col)) can't
            // be interpreted as unnest(struct_arr_col, depth:=2)
            // but has to be split into multiple unnest logical plan instead
            // a.k.a:
            // - unnest(struct_col)
            //      unnest(struct_arr_col) as struct_col

            if let DataType::Struct(_) = data_type {
                self.consecutive_unnest.push(None);
            }
            if self.top_most_unnest.is_none() {
                self.top_most_unnest = Some(unnest_expr.clone());
            }

            Ok(Transformed::no(expr))
        } else {
            self.consecutive_unnest.push(None);
            Ok(Transformed::no(expr))
        }
    }

    /// The rewriting only happens when the traversal has reached the top-most unnest expr
    /// within a sequence of consecutive unnest exprs node
    ///
    /// For example an expr of **unnest(unnest(column1)) + unnest(unnest(unnest(column2)))**
    /// ```text
    ///                         ┌──────────────────┐
    ///                         │    binaryexpr    │
    ///                         │                  │
    ///                         └──────────────────┘
    ///                f_down  / /            │ │
    ///                       / / f_up        │ │
    ///                      / /        f_down│ │f_up
    ///                  unnest               │ │
    ///                                       │ │
    ///       f_down  / / f_up(rewriting)     │ │
    ///              / /
    ///             / /                      unnest
    ///         unnest
    ///                           f_down  / / f_up(rewriting)
    /// f_down / /f_up                   / /
    ///       / /                       / /
    ///      / /                    unnest
    ///   column1
    ///                     f_down / /f_up
    ///                           / /
    ///                          / /
    ///                       column2
    /// ```
    fn f_up(&mut self, expr: Expr) -> Result<Transformed<Expr>> {
        if let Expr::Unnest(ref traversing_unnest) = expr {
            if traversing_unnest == self.top_most_unnest.as_ref().unwrap() {
                self.top_most_unnest = None;
            }
            // Find inside consecutive_unnest, the sequence of continuous unnest exprs

            // Get the latest consecutive unnest exprs
            // and check if current upward traversal is the returning to the root expr
            // for example given a expr `unnest(unnest(col))` then the traversal happens like:
            // down(unnest) -> down(unnest) -> down(col) -> up(col) -> up(unnest) -> up(unnest)
            // the result of such traversal is unnest(col, depth:=2)
            let unnest_stack = self.get_latest_consecutive_unnest();

            // This traversal has reached the top most unnest again
            // e.g Unnest(top) -> Unnest(2nd) -> Column(bottom)
            // -> Unnest(2nd) -> Unnest(top) a.k.a here
            // Thus
            // Unnest(Unnest(some_col)) is rewritten into Unnest(some_col, depth:=2)
            if traversing_unnest == unnest_stack.last().unwrap() {
                let most_inner = unnest_stack.first().unwrap();
                let inner_expr = most_inner.expr.as_ref();
                // unnest(unnest(struct_arr_col)) is not allow to be done recursively
                // it needs to be split into multiple unnest logical plan
                // unnest(struct_arr)
                //  unnest(struct_arr_col) as struct_arr
                // instead of unnest(struct_arr_col, depth = 2)

                let unnest_recursion = unnest_stack.len();
                let struct_allowed = (&expr == self.root_expr) && unnest_recursion == 1;

                let mut transformed_exprs = self.transform(
                    unnest_recursion,
                    expr.schema_name().to_string(),
                    inner_expr,
                    struct_allowed,
                )?;
                if struct_allowed {
                    self.transformed_root_exprs = Some(transformed_exprs.clone());
                }
                return Ok(Transformed::new(
                    transformed_exprs.swap_remove(0),
                    true,
                    TreeNodeRecursion::Continue,
                ));
            }
        } else {
            self.consecutive_unnest.push(None);
        }

        // For column exprs that are not descendants of any unnest node
        // retain their projection
        // e.g given expr tree unnest(col_a) + col_b, we have to retain projection of col_b
        // this condition can be checked by maintaining an Option<top most unnest>
        if matches!(&expr, Expr::Column(_)) && self.top_most_unnest.is_none() {
            push_projection_dedupl(self.inner_projection_exprs, expr.clone());
        }

        Ok(Transformed::no(expr))
    }
}

/// Add to `projection`, over the rows of `input`, the columns of `input` that
/// `expr` reads, itself or in its subqueries.
fn pass_through_columns(
    expr: &Expr,
    input: &DFSchema,
    projection: &mut Vec<Expr>,
) -> Result<()> {
    expr.apply(|node| {
        if let Expr::Column(column) = node
            && input.has_column(column)
        {
            push_projection_dedupl(projection, node.clone());
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    for column in columns_read_by_subqueries(expr, input)? {
        push_projection_dedupl(projection, Expr::Column(column));
    }
    Ok(())
}

fn push_projection_dedupl(projection: &mut Vec<Expr>, expr: Expr) {
    let schema_name = expr.schema_name().to_string();
    if !projection
        .iter()
        .any(|e| e.schema_name().to_string() == schema_name)
    {
        projection.push(expr);
    }
}
/// The context is we want to rewrite unnest() into InnerProjection->Unnest->OuterProjection
/// Given an expression which contains unnest expr as one of its children,
/// Try transform depends on unnest type
/// - For list column: unnest(col) with type list -> unnest(col) with type list::item
/// - For struct column: unnest(struct(field1, field2)) -> unnest(struct).field1, unnest(struct).field2
///
/// The transformed exprs will be used in the outer projection
/// If along the path from root to bottom, there are multiple unnest expressions, the transformation
/// is done only for the bottom expression. What the others read of the input, their subqueries
/// included, passes through the inner projection to them.
pub(crate) fn rewrite_recursive_unnest_bottom_up(
    input: &LogicalPlan,
    unnest_placeholder_columns: &mut IndexMap<Column, Option<Vec<ColumnUnnestList>>>,
    inner_projection_exprs: &mut Vec<Expr>,
    original_expr: &Expr,
) -> Result<Vec<Expr>> {
    let original_expr = &read_expanded_calls(original_expr.clone(), input.schema())?;
    let mut rewriter = RecursiveUnnestRewriter {
        input_schema: input.schema(),
        root_expr: original_expr,
        top_most_unnest: None,
        consecutive_unnest: vec![],
        inner_projection_exprs,
        columns_unnestings: unnest_placeholder_columns,
        transformed_root_exprs: None,
    };

    // This transformation is only done for list unnest
    // struct unnest is done at the root level, and at the later stage
    // because the syntax of TreeNode only support transform into 1 Expr, while
    // Unnest struct will be transformed into multiple Exprs
    // TreeNode multi-expression rewrites are tracked in https://github.com/apache/datafusion/issues/10102.
    //
    // The transformation looks like:
    // - unnest(array_col) will be transformed into Column("unnest_place_holder(array_col)")
    // - unnest(array_col) + 1 will be transformed into Column("unnest_place_holder(array_col) + 1")
    let Transformed {
        data: transformed_expr,
        transformed,
        tnr: _,
    } = original_expr.clone().rewrite(&mut rewriter)?;

    if !transformed {
        // The wildcard carrier remains deprecated while existing callers still use it.
        #[expect(deprecated)]
        if matches!(&transformed_expr, Expr::Column(_))
            || matches!(&transformed_expr, Expr::Wildcard { .. })
        {
            push_projection_dedupl(inner_projection_exprs, transformed_expr.clone());
            Ok(vec![transformed_expr])
        } else {
            // We need to evaluate the expr in the inner projection,
            // outer projection just selects its name. Alias the inner value
            // explicitly: a qualified expression's schema name is a display
            // spelling (for example `v.r`) and reconstructing a Column from
            // that spelling turns the qualifier into part of the bare column
            // name.
            let column_name = transformed_expr.schema_name().to_string();
            let inner_name = format!(
                "{UNNEST_PLACEHOLDER}(scalar={})",
                inner_projection_exprs.len()
            );
            push_projection_dedupl(
                inner_projection_exprs,
                transformed_expr.alias(inner_name.clone()),
            );
            Ok(vec![
                Expr::Column(Column::from_name(inner_name)).alias(column_name)
            ])
        }
    } else {
        if let Some(transformed_root_exprs) = rewriter.transformed_root_exprs {
            return Ok(transformed_root_exprs);
        }
        pass_through_columns(&transformed_expr, input.schema(), inner_projection_exprs)?;
        Ok(vec![transformed_expr])
    }
}

#[cfg(test)]
mod tests {
    use std::{ops::Add, sync::Arc};

    use crate::utils::{make_decimal_type, rewrite_recursive_unnest_bottom_up};
    use arrow::datatypes::{DataType as ArrowDataType, Field, Fields, Schema};
    use datafusion_common::{Column, DFSchema, Result};
    use datafusion_expr::{
        col, lit, unnest, ColumnUnnestList, EmptyRelation, Expr, LogicalPlan,
    };

    // Note: test_transform_non_consecutive_unnests is disabled because it uses
    // FieldAccessor from datafusion_functions which was removed from this workspace.
    use indexmap::IndexMap;

    fn column_unnests_eq(
        l: Vec<&str>,
        r: &IndexMap<Column, Option<Vec<ColumnUnnestList>>>,
    ) {
        let r_formatted: Vec<String> = r
            .iter()
            .map(|i| match i.1 {
                None => format!("{}", i.0),
                Some(vec) => format!(
                    "{}=>[{}]",
                    i.0,
                    vec.iter()
                        .map(|i| format!("{i}"))
                        .collect::<Vec<String>>()
                        .join(", ")
                ),
            })
            .collect();
        let l_formatted: Vec<String> = l.iter().map(|i| (*i).to_string()).collect();
        assert_eq!(l_formatted, r_formatted);
    }

    #[test]
    fn test_transform_bottom_unnest_recursive() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "3d_col",
                ArrowDataType::List(Arc::new(Field::new(
                    "2d_col",
                    ArrowDataType::List(Arc::new(Field::new(
                        "elements",
                        ArrowDataType::Int64,
                        true,
                    ))),
                    true,
                ))),
                true,
            ),
            Field::new("i64_col", ArrowDataType::Int64, true),
        ]);

        let dfschema = DFSchema::try_from(schema)?;

        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(dfschema),
        });

        let mut unnest_placeholder_columns = IndexMap::new();
        let mut inner_projection_exprs = vec![];

        // unnest(unnest(3d_col)) + unnest(unnest(3d_col))
        let original_expr = unnest(unnest(col("3d_col")))
            .add(unnest(unnest(col("3d_col"))))
            .add(col("i64_col"));
        let transformed_exprs = rewrite_recursive_unnest_bottom_up(
            &input,
            &mut unnest_placeholder_columns,
            &mut inner_projection_exprs,
            &original_expr,
        )?;
        // Only the bottom most unnest exprs are transformed
        assert_eq!(
            transformed_exprs,
            vec![col("__unnest_placeholder(3d_col,depth=2)")
                .alias("UNNEST(UNNEST(3d_col))")
                .add(
                    col("__unnest_placeholder(3d_col,depth=2)")
                        .alias("UNNEST(UNNEST(3d_col))")
                )
                .add(col("i64_col"))]
        );
        column_unnests_eq(
            vec![
                "__unnest_placeholder(3d_col)=>[__unnest_placeholder(3d_col,depth=2)|depth=2]",
            ],
            &unnest_placeholder_columns,
        );

        // Still reference struct_col in original schema but with alias,
        // to avoid colliding with the projection on the column itself if any
        assert_eq!(
            inner_projection_exprs,
            vec![
                col("3d_col").alias("__unnest_placeholder(3d_col)"),
                col("i64_col")
            ]
        );

        // unnest(3d_col) as 2d_col
        let original_expr_2 = unnest(col("3d_col")).alias("2d_col");
        let transformed_exprs = rewrite_recursive_unnest_bottom_up(
            &input,
            &mut unnest_placeholder_columns,
            &mut inner_projection_exprs,
            &original_expr_2,
        )?;

        assert_eq!(
            transformed_exprs,
            vec![
                (col("__unnest_placeholder(3d_col,depth=1)").alias("UNNEST(3d_col)"))
                    .alias("2d_col")
            ]
        );
        column_unnests_eq(
            vec![
                "__unnest_placeholder(3d_col)=>[__unnest_placeholder(3d_col,depth=2)|depth=2, __unnest_placeholder(3d_col,depth=1)|depth=1]",
            ],
            &unnest_placeholder_columns,
        );
        // Still reference struct_col in original schema but with alias,
        // to avoid colliding with the projection on the column itself if any
        assert_eq!(
            inner_projection_exprs,
            vec![
                col("3d_col").alias("__unnest_placeholder(3d_col)"),
                col("i64_col")
            ]
        );

        Ok(())
    }

    #[test]
    fn test_transform_bottom_unnest() -> Result<()> {
        let schema = Schema::new(vec![
            Field::new(
                "struct_col",
                ArrowDataType::Struct(Fields::from(vec![
                    Field::new("field1", ArrowDataType::Int32, false),
                    Field::new("field2", ArrowDataType::Int32, false),
                ])),
                false,
            ),
            Field::new(
                "array_col",
                ArrowDataType::List(Arc::new(Field::new_list_field(
                    ArrowDataType::Int64,
                    true,
                ))),
                true,
            ),
            Field::new("int_col", ArrowDataType::Int32, false),
        ]);

        let dfschema = DFSchema::try_from(schema)?;

        let input = LogicalPlan::EmptyRelation(EmptyRelation {
            produce_one_row: false,
            schema: Arc::new(dfschema),
        });

        let mut unnest_placeholder_columns = IndexMap::new();
        let mut inner_projection_exprs = vec![];

        // unnest(struct_col)
        let original_expr = unnest(col("struct_col"));
        let transformed_exprs = rewrite_recursive_unnest_bottom_up(
            &input,
            &mut unnest_placeholder_columns,
            &mut inner_projection_exprs,
            &original_expr,
        )?;
        assert_eq!(
            transformed_exprs,
            vec![
                Expr::Column(Column::from_name(
                    "__unnest_placeholder(struct_col).field1"
                )),
                Expr::Column(Column::from_name(
                    "__unnest_placeholder(struct_col).field2"
                )),
            ]
        );
        column_unnests_eq(
            vec!["__unnest_placeholder(struct_col)"],
            &unnest_placeholder_columns,
        );
        // Still reference struct_col in original schema but with alias,
        // to avoid colliding with the projection on the column itself if any
        assert_eq!(
            inner_projection_exprs,
            vec![col("struct_col").alias("__unnest_placeholder(struct_col)"),]
        );

        // unnest(array_col) + 1
        let original_expr = unnest(col("array_col")).add(lit(1i64));
        let transformed_exprs = rewrite_recursive_unnest_bottom_up(
            &input,
            &mut unnest_placeholder_columns,
            &mut inner_projection_exprs,
            &original_expr,
        )?;
        column_unnests_eq(
            vec![
                "__unnest_placeholder(struct_col)",
                "__unnest_placeholder(array_col)=>[__unnest_placeholder(array_col,depth=1)|depth=1]",
            ],
            &unnest_placeholder_columns,
        );
        // Only transform the unnest children
        assert_eq!(
            transformed_exprs,
            vec![col("__unnest_placeholder(array_col,depth=1)")
                .alias("UNNEST(array_col)")
                .add(lit(1i64))]
        );

        // Keep appending to the current vector
        // Still reference array_col in original schema but with alias,
        // to avoid colliding with the projection on the column itself if any
        assert_eq!(
            inner_projection_exprs,
            vec![
                col("struct_col").alias("__unnest_placeholder(struct_col)"),
                col("array_col").alias("__unnest_placeholder(array_col)")
            ]
        );

        Ok(())
    }

    /// A precision or scale is judged as written, not after it wrapped into
    /// the narrower integer the Arrow type holds.
    #[test]
    fn a_decimal_modifier_is_checked_before_it_is_narrowed() -> Result<()> {
        for (precision, scale) in [
            (Some(0), None),
            (Some(77), None),
            (Some(257), None),
            (Some(10), Some(11)),
            (Some(10), Some(256)),
            (Some(10), Some(-200)),
            (None, Some(2)),
        ] {
            assert!(
                make_decimal_type(precision, scale).is_err(),
                "{precision:?}, {scale:?}"
            );
        }
        assert_eq!(
            make_decimal_type(Some(10), Some(-2))?,
            ArrowDataType::Decimal128(10, -2)
        );
        assert_eq!(
            make_decimal_type(Some(76), Some(76))?,
            ArrowDataType::Decimal256(76, 76)
        );
        assert_eq!(
            make_decimal_type(None, None)?,
            ArrowDataType::Decimal128(38, 10)
        );
        Ok(())
    }

    // test_transform_non_consecutive_unnests is disabled - uses FieldAccessor from removed crate
}
