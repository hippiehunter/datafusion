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

//! A row compared with the rows of a sub-select, at the query level that
//! writes it: `(a, b) op (query)`, `(a, b) IN (query)`,
//! `(a, b) op ANY (query)` and `(a, b) op ALL (query)`.
//!
//! The comparison is evaluated in a subquery over the rows of the sub-select,
//! which reads the members of the row through outer references. An outer
//! reference names a column of the rows its expression is evaluated over, and
//! those are not settled while the query level is planned: an aggregate, a
//! window function or a grouping expression among the members is a column of
//! them only when the level's aggregation and windows stand below the
//! expression. A level therefore plans its select list, its HAVING, GROUP BY,
//! ORDER BY, DISTINCT ON and QUALIFY clauses and its windows with each such
//! comparison as a [`RowSublink`]: a call over the members, which every rule
//! of the level reads as the expressions of the level they are. When the plan
//! of the level is complete, the subquery takes the place of each.
//!
//! A plan made to be printed as SQL keeps the call. Each member stands in it
//! as the operator compares it, converted to the operator's type
//! ([`RowMember::Compared`]).

use std::any::Any;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::DataType;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{DFSchema, Result, Spans, internal_err};
use datafusion_expr::expr::ScalarFunction;
use datafusion_expr::utils::merge_schema;
use datafusion_expr::{
    ColumnarValue, Expr, LogicalPlan, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl,
    Signature, Subquery, Volatility,
};
use sqlparser::ast::BinaryOperator;

use crate::planner::SqlToRel;

/// Which rows of the sub-select the row is compared with.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RowComparison {
    /// `row op (query)`: with its one row.
    One,
    /// `row op ANY (query)`: with every row, until the comparison holds for
    /// one. `row IN (query)` is `row = ANY (query)`.
    Any,
    /// `row op ALL (query)`: with every row, while it holds.
    All,
}

/// The function a comparison of a row with a sub-select is a call of at the
/// query level that writes it. Its arguments are the members of the row and
/// then the sub-select, a scalar subquery of all its columns. It is never
/// evaluated.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct RowSublink {
    comparison: RowComparison,
    operator: BinaryOperator,
    /// For each member, whether its argument is the comparison of the member
    /// with its column of the sub-select rather than the member itself.
    compared: Vec<bool>,
    /// The name of the column the call is where a query computes it: one for
    /// equal comparisons and another for every other one, however an
    /// analysis rewrites the arguments afterwards.
    column: String,
    signature: Signature,
}

/// A member of the row a [`RowSublink`] compares.
#[derive(Debug, Clone)]
pub enum RowMember<E> {
    /// The member as the query wrote it.
    Written(E),
    /// The comparison of the member, its left operand, with an
    /// [`Expr::QuantifiedOperand`] that stands for the member's column of the
    /// sub-select. The member is converted there as the operator reads it.
    Compared(E),
}

/// The parts of a call of a [`RowSublink`].
#[derive(Debug, Clone)]
pub struct RowSublinkCall<'e> {
    pub comparison: RowComparison,
    pub operator: &'e BinaryOperator,
    pub members: Vec<RowMember<&'e Expr>>,
    pub query: &'e Subquery,
}

impl RowSublink {
    /// The comparison of the row of `members` with the rows of `query`.
    pub(crate) fn call(
        comparison: RowComparison,
        operator: BinaryOperator,
        members: Vec<RowMember<Expr>>,
        query: LogicalPlan,
    ) -> Expr {
        let compared = members
            .iter()
            .map(|member| matches!(member, RowMember::Compared(_)))
            .collect();
        let outer_ref_columns = query.all_out_ref_exprs();
        let args = members
            .into_iter()
            .map(|member| match member {
                RowMember::Written(member) | RowMember::Compared(member) => member,
            })
            .chain([Expr::ScalarSubquery(Subquery {
                subquery: Arc::new(query),
                outer_ref_columns,
                spans: Spans::new(),
            })])
            .collect::<Vec<_>>();
        let mut hasher = DefaultHasher::new();
        (comparison, &operator, &args).hash(&mut hasher);
        let function = Self {
            comparison,
            operator,
            compared,
            column: format!("row_sublink_{:016x}", hasher.finish()),
            signature: Signature::user_defined(Volatility::Immutable),
        };
        Expr::ScalarFunction(ScalarFunction::new_udf(
            Arc::new(ScalarUDF::new_from_impl(function)),
            args,
        ))
    }

    /// The comparison `expr` is, when it is one.
    pub fn of(expr: &Expr) -> Option<RowSublinkCall<'_>> {
        let Expr::ScalarFunction(call) = expr else {
            return None;
        };
        let sublink = call.func.inner().as_any().downcast_ref::<Self>()?;
        let Some((Expr::ScalarSubquery(query), members)) = call.args.split_last() else {
            return None;
        };
        let members = members
            .iter()
            .zip(&sublink.compared)
            .map(|(member, compared)| {
                if *compared {
                    RowMember::Compared(member)
                } else {
                    RowMember::Written(member)
                }
            })
            .collect();
        Some(RowSublinkCall {
            comparison: sublink.comparison,
            operator: &sublink.operator,
            members,
            query,
        })
    }
}

impl ScalarUDFImpl for RowSublink {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn name(&self) -> &str {
        "__row_sublink"
    }

    fn schema_name(&self, _args: &[Expr]) -> Result<String> {
        Ok(self.column.clone())
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        Ok(arg_types.to_vec())
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        internal_err!("a row compared with a sub-select is evaluated by a subquery")
    }
}

/// Whether the schema of `node` names its columns after its expressions.
fn names_columns(node: &LogicalPlan) -> bool {
    !matches!(
        node,
        LogicalPlan::Filter(_)
            | LogicalPlan::Join(_)
            | LogicalPlan::Limit(_)
            | LogicalPlan::Sort(_)
    )
}

impl SqlToRel<'_> {
    /// `plan`, the plan of a query level, with the subquery each
    /// [`RowSublink`] in its expressions stands for in the place of the call.
    /// Every column keeps its name.
    pub(crate) fn plan_row_sublinks(&self, plan: LogicalPlan) -> Result<LogicalPlan> {
        self.row_sublinks_of_node(plan).map(|planned| planned.data)
    }

    fn row_sublinks_of_node(&self, node: LogicalPlan) -> Result<Transformed<LogicalPlan>> {
        let node = node.map_children(|child| self.row_sublinks_of_node(child))?;
        let mut compares = false;
        node.data.apply_expressions(|expr| {
            compares = expr.exists(|inner| Ok(RowSublink::of(inner).is_some()))?;
            Ok(if compares {
                TreeNodeRecursion::Stop
            } else {
                TreeNodeRecursion::Continue
            })
        })?;
        let node = if compares {
            let rows = merge_schema(&node.data.inputs());
            let names = names_columns(&node.data);
            node.transform_data(|node| {
                node.map_expressions(|expr| {
                    // An alias names the column whatever is beneath it.
                    let names = names && !matches!(expr, Expr::Alias(_));
                    self.row_sublinks_of(expr, &rows, names)
                })
            })?
        } else {
            node
        };
        if node.transformed {
            node.map_data(LogicalPlan::recompute_schema)
        } else {
            Ok(node)
        }
    }

    /// `expr`, a condition over the rows of `schema`, with the subquery each
    /// [`RowSublink`] in it stands for in the place of the call.
    pub(crate) fn plan_row_sublinks_of_condition(
        &self,
        expr: Expr,
        schema: &DFSchema,
    ) -> Result<Expr> {
        self.row_sublinks_of(expr, schema, false)
            .map(|planned| planned.data)
    }

    /// `expr` over the rows of `schema`, each [`RowSublink`] in it planned.
    /// With `named`, `expr` keeps its name: each planned comparison has the
    /// name its call had.
    fn row_sublinks_of(
        &self,
        expr: Expr,
        schema: &DFSchema,
        named: bool,
    ) -> Result<Transformed<Expr>> {
        expr.transform_up(|node| {
            let Some(sublink) = RowSublink::of(&node) else {
                return Ok(Transformed::no(node));
            };
            let members = sublink
                .members
                .iter()
                .map(|member| match member {
                    RowMember::Written(member) => Ok((*member).clone()),
                    RowMember::Compared(member) => {
                        internal_err!("a comparison made to be printed is evaluated: {member}")
                    }
                })
                .collect::<Result<Vec<_>>>()?;
            let planned = self.planned_row_sublink(
                sublink.comparison,
                sublink.operator,
                members,
                sublink.query.subquery.as_ref().clone(),
                schema,
            )?;
            Ok(Transformed::yes(if named {
                planned.alias(node.schema_name().to_string())
            } else {
                planned
            }))
        })
    }
}
