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

//! Set-returning calls in the arguments of a set-returning call that plans as
//! a subquery.
//!
//! `f(g(x))` in a select list calls `f` once for each row of `g(x)`. Where `f`
//! has rows of its own to read rather than a list to expand, the call is the
//! unnest of a subquery that gathers those rows, and what the arguments read is
//! read there by outer references. The rows of `g(x)` have no column to refer
//! to before that call is expanded. Until then the subquery reads each such
//! call by its place among them ([`take_calls`]), and the calls stand beside
//! the subquery ([`over_calls`]), where the expansion of the select list finds
//! them. With the last of them expanded, the subquery reads their columns
//! ([`read_expanded_calls`]).

use std::any::Any;
use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::ExprSchema;
use datafusion_common::{Column, DFSchema, Result, TableReference, internal_err};
use datafusion_expr::bound_row::{RowReads, rewrite_row_reads};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::{
    ColumnarValue, Expr, ExprSchemable, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF,
    ScalarUDFImpl, Signature, Volatility,
};

use crate::select::has_unnest_expr_recursively;

/// The relation whose columns are the calls a subquery reads by their places.
/// An SQL identifier holds no NUL.
const CALLS: &str = "calls\0";

/// `argument`, an expression over the rows of `schema`, with each set-returning
/// call in it read by its place in `calls`, to which the call is added.
pub(super) fn take_calls(
    argument: Expr,
    schema: &DFSchema,
    calls: &mut Vec<Expr>,
) -> Result<Expr> {
    argument
        .transform_down(|node| {
            if !matches!(node, Expr::Unnest(_)) {
                return Ok(Transformed::no(node));
            }
            // A call that ends before the ones expanded beside it is NULL in
            // the rows that remain.
            let (_, field) = node.to_field(schema)?;
            let field = Arc::new(field.as_ref().clone().with_nullable(true));
            let place = calls.iter().position(|call| *call == node).unwrap_or_else(|| {
                calls.push(node);
                calls.len() - 1
            });
            let column =
                Column::new(Some(TableReference::bare(CALLS)), place.to_string());
            Ok(Transformed::new(
                Expr::OuterReferenceColumn(field, column),
                true,
                TreeNodeRecursion::Jump,
            ))
        })
        .data()
}

/// `rows`, a subquery that reads `calls` by their places, with the calls beside
/// it.
pub(super) fn over_calls(rows: Expr, calls: Vec<Expr>) -> Expr {
    if calls.is_empty() {
        return rows;
    }
    let function = OverCalls {
        signature: Signature::user_defined(Volatility::Immutable),
    };
    let args = std::iter::once(rows).chain(calls).collect();
    Expr::ScalarFunction(ScalarFunction::new_udf(
        Arc::new(ScalarUDF::new_from_impl(function)),
        args,
    ))
}

/// `expr`, over the rows of `schema`, with each subquery whose calls are all
/// expanded ([`over_calls`]) in the place of the call that holds it, reading
/// the columns the calls became.
pub(crate) fn read_expanded_calls(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    expr.transform_up(|node| {
        let Some((rows, calls)) = OverCalls::parts(&node) else {
            return Ok(Transformed::no(node));
        };
        if calls.iter().any(has_unnest_expr_recursively) {
            return Ok(Transformed::no(node));
        }
        rewrite_row_reads(rows.clone(), &ExpandedCalls { calls, schema })
            .map(Transformed::yes)
    })
    .data()
}

/// The columns the calls of an [`OverCalls`] became, by their places.
struct ExpandedCalls<'a> {
    calls: &'a [Expr],
    schema: &'a DFSchema,
}

impl RowReads for ExpandedCalls<'_> {
    fn is_row(&self, column: &Column) -> bool {
        matches!(
            &column.relation,
            Some(TableReference::Bare { table }) if table.as_ref() == CALLS
        )
    }

    fn read(&self, column: &Column) -> Result<Expr> {
        let place: Option<usize> = column.name.parse().ok();
        match place.and_then(|place| self.calls.get(place)) {
            Some(call) => Ok(call.clone().unalias()),
            None => internal_err!("a subquery reads no set-returning call {column}"),
        }
    }

    fn outer(&self, column: &Column) -> Result<(FieldRef, Column)> {
        let field = self.schema.field_from_column(column)?;
        Ok((Arc::clone(field), column.clone()))
    }
}

/// The function that keeps the set-returning calls a subquery reads beside it
/// while the select list is expanded. Its value is its first argument, the
/// subquery. It is never evaluated.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct OverCalls {
    signature: Signature,
}

impl OverCalls {
    /// The subquery and the calls beside it, when `expr` is such a function.
    fn parts(expr: &Expr) -> Option<(&Expr, &[Expr])> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        call.func.inner().as_any().downcast_ref::<Self>()?;
        call.args.split_first()
    }
}

impl ScalarUDFImpl for OverCalls {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "__over_expanded_calls"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        match arg_types.first() {
            Some(rows) => Ok(rows.clone()),
            None => internal_err!("no subquery stands before its set-returning calls"),
        }
    }

    fn return_field_from_args(&self, args: ReturnFieldArgs) -> Result<FieldRef> {
        match args.arg_fields.first() {
            Some(rows) => Ok(Arc::clone(rows)),
            None => internal_err!("no subquery stands before its set-returning calls"),
        }
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("the calls in the arguments of a set-returning call are expanded")
    }
}
