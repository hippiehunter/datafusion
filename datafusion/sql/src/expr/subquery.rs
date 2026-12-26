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

use crate::planner::{PlannerContext, PlannerResult, SqlToRel};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::refusal_err;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, Diagnostic, Result, ScalarValue, Span, Spans, internal_err,
    not_impl_err,
};
use datafusion_expr::expr::{
    Case, Exists, InSubquery, QuantifiedSource, ROW_COMPARE_SUBLINK, ROW_IN_SUBLINK,
    SUBLINK_METADATA_KEY, SUBLINK_OPERATOR_METADATA_KEY,
};
use datafusion_expr::logical_plan::shared_input::SharedInput;
use datafusion_expr::{
    Expr, ExprSchemable, GetFieldAccess, LogicalPlan, LogicalPlanBuilder, Subquery, lit,
};
use sqlparser::ast::{
    BinaryOperator, Expr as SQLExpr, FunctionArg, FunctionArgExpr, FunctionArguments,
    Query, SelectItem, SetExpr,
};
use arrow::datatypes::DataType;
use std::collections::HashMap;
use std::sync::Arc;

#[derive(Debug, Clone, Copy)]
enum RowQuantifier {
    Any,
    All,
}

/// The expression compared against a one-column subquery: a row constructor
/// is compared element-wise, so `ROW(x)` compares `x` itself, at any nesting
/// depth (`ROW(ROW(ROW(1))) = ANY (SELECT ROW(ROW(1)))` compares `ROW(ROW(1))`
/// to the column). Anything else is compared as written.
fn single_row_element<'a>(expr: &'a SQLExpr, row: Option<&[&'a SQLExpr]>) -> &'a SQLExpr {
    match row {
        Some([element]) => element,
        _ => expr,
    }
}

/// The name of the one column of a sub-select read as a row.
const ROW_COLUMN: &str = "row";

/// How PostgreSQL refuses a sub-select that is read as a row of another width
/// than what reads it has.
#[derive(Debug, Clone, Copy)]
pub(crate) enum RowWidthRefusal {
    /// It is compared with a row constructor.
    Compared,
    /// It is assigned to the columns of a `SET` list.
    Assigned,
}

impl RowWidthRefusal {
    /// Refuse a sub-select of `columns` columns where `width` are read.
    fn check(self, columns: usize, width: usize) -> Result<()> {
        if columns == width {
            return Ok(());
        }
        match self {
            Self::Compared => refusal_err!(
                "42601",
                "subquery has too {} columns",
                if columns < width { "few" } else { "many" }
            ),
            Self::Assigned => refusal_err!(
                "42601",
                "number of columns does not match number of values"
            ),
        }
    }
}

/// The sub-select `expr` is, in parentheses or not.
pub(super) fn written_subquery(expr: &SQLExpr) -> Option<&Query> {
    match expr {
        SQLExpr::Subquery(query, _) => Some(query),
        SQLExpr::Nested(inner, _) => written_subquery(inner),
        _ => None,
    }
}

/// `expr`, planned over a query's rows, as a subquery of that query reads it:
/// through outer references.
fn read_by_subquery(expr: Expr, schema: &DFSchema) -> Result<Expr> {
    expr.transform(|expr| match expr {
        Expr::Column(column) => {
            let (_, field) = schema.qualified_field_from_column(&column)?;
            Ok(Transformed::yes(Expr::OuterReferenceColumn(
                Arc::clone(field),
                column,
            )))
        }
        other => Ok(Transformed::no(other)),
    })
    .map(|read| read.data)
}

/// Whether some expression of `plan` can answer differently each time it is
/// evaluated.
fn computes_anew(plan: &LogicalPlan) -> Result<bool> {
    let mut volatile = false;
    plan.apply_with_subqueries(|node| {
        volatile = node.expressions().iter().any(Expr::is_volatile);
        Ok(if volatile {
            TreeNodeRecursion::Stop
        } else {
            TreeNodeRecursion::Continue
        })
    })?;
    Ok(volatile)
}

/// The elements of a syntactic row constructor: `(a, b)` or `ROW(a, b)`.
pub(super) fn row_constructor_elements(expr: &SQLExpr) -> Option<Vec<&SQLExpr>> {
    match expr {
        SQLExpr::Tuple(elements, _) => Some(elements.iter().collect()),
        SQLExpr::Nested(inner, _) => row_constructor_elements(inner),
        SQLExpr::Function(function)
            if function.name.to_string().eq_ignore_ascii_case("row") =>
        {
            let FunctionArguments::List(list) = &function.args else {
                return None;
            };
            list.args
                .iter()
                .map(|arg| match arg {
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Some(expr),
                    _ => None,
                })
                .collect()
        }
        _ => None,
    }
}

impl SqlToRel<'_> {
    pub(super) fn parse_exists_subquery(
        &self,
        subquery: &Query,
        negated: bool,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());
        let sub_plan = self.query_to_plan_ref(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);
        Ok(Expr::Exists(Exists {
            subquery: Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans: Spans::new(),
            },
            negated,
        }))
    }

    pub(super) fn parse_in_subquery(
        &self,
        expr: &SQLExpr,
        subquery: &Query,
        negated: bool,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());

        let mut spans = Spans::new();
        if let SetExpr::Select(select) = &subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::UnnamedExpr(SQLExpr::Identifier(ident)) = item
                    && let Some(span) = crate::utils::convert_parser_span(ident.span)
                {
                    spans.add_span(span);
                }
            }
        }

        let sub_plan = self.query_to_plan_ref(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);

        let row = row_constructor_elements(expr);
        if let Some(row) = &row
            && row.len() > 1
        {
            // `row IN (subquery)` is `row = ANY (subquery)`.
            let any = self.written_sublink(
                self.row_quantified_subquery(
                    row,
                    &BinaryOperator::Eq,
                    RowQuantifier::Any,
                    &sub_plan,
                    input_schema,
                    planner_context,
                )?,
                ROW_IN_SUBLINK,
            );
            return Ok(if negated {
                Expr::Not(Box::new(any))
            } else {
                any
            });
        }

        self.validate_single_column(
            &sub_plan,
            &spans,
            "subquery has too many columns",
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        let expr = single_row_element(expr, row.as_deref());
        let expr_obj = self.sql_to_expr_ref(expr, input_schema, planner_context)?;

        Ok(Expr::InSubquery(InSubquery::new(
            Box::new(expr_obj),
            Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            },
            negated,
        )))
    }

    /// `query`, a sub-select read as one row of `width` columns, as a scalar
    /// sub-select whose value is that row: NULL when the query has no row, and
    /// refused when it has a second. [`Self::row_column`] reads a column of
    /// it.
    pub(crate) fn row_subquery(
        &self,
        query: &Query,
        width: usize,
        refusal: RowWidthRefusal,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());
        let sub_plan = self.query_to_plan_ref(query, planner_context)?;
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);
        refusal.check(sub_plan.schema().fields().len(), width)?;
        self.row_of(sub_plan)
    }

    /// The one row of `sub_plan` as a scalar subquery.
    fn row_of(&self, sub_plan: LogicalPlan) -> Result<Expr> {
        let columns = sub_plan.schema().columns();
        let row =
            self.plan_row_constructor(columns.into_iter().map(Expr::Column).collect())?;
        let plan = LogicalPlanBuilder::from(sub_plan)
            .project(vec![row.alias(ROW_COLUMN)])?
            .build()?;
        let outer_ref_columns = plan.all_out_ref_exprs();
        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns,
            spans: Spans::new(),
        }))
    }

    /// The column at `position` of `row`, the value of a
    /// [`Self::row_subquery`] or a column of `schema` that holds one.
    pub(crate) fn row_column(
        &self,
        row: Expr,
        position: usize,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let DataType::Struct(fields) = row.get_type(schema)? else {
            return internal_err!("a sub-select read as a row is not of a row type: {row}");
        };
        let Some(field) = fields.get(position) else {
            return internal_err!("a row of {} columns has none at {position}", fields.len());
        };
        let name = ScalarValue::from(field.name().as_str());
        self.plan_one_field_access(
            row,
            GetFieldAccess::NamedStructField { name },
            schema,
            None,
        )
    }

    /// `row op (query)`, PostgreSQL's comparison of a row constructor with the
    /// one row of a sub-select: the row-wise comparison of the two, unknown
    /// when the sub-select has no row, and refused when it has a second.
    ///
    /// It is a scalar subquery that reads the row of the sub-select once and
    /// compares it. A sub-select that reads nothing of the query around it has
    /// one row for the whole statement, so one that computes something anew
    /// each time it is evaluated is a shared input: PostgreSQL's initplan.
    pub(super) fn parse_row_comparison_subquery(
        &self,
        row: &[&SQLExpr],
        compare_op: &BinaryOperator,
        query: &Query,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());
        let sub_plan = self.query_to_plan_ref(query, planner_context)?;
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);
        RowWidthRefusal::Compared.check(sub_plan.schema().fields().len(), row.len())?;
        let left = row
            .iter()
            .map(|element| {
                let planned =
                    self.sql_to_expr_ref(element, input_schema, planner_context)?;
                read_by_subquery(planned, input_schema)
            })
            .collect::<Result<Vec<_>>>()?;

        if self.context_provider.plans_definitions_as_written() {
            return self.written_row_comparison(left, compare_op, sub_plan);
        }
        let sub_plan =
            if sub_plan.all_out_ref_exprs().is_empty() && computes_anew(&sub_plan)? {
                SharedInput::new(sub_plan).of_statement().into_plan()
            } else {
                sub_plan
            };
        let read = LogicalPlanBuilder::empty(true)
            .project(vec![self.row_of(sub_plan)?.alias(ROW_COLUMN)])?
            .build()?;
        let schema = Arc::clone(read.schema());
        let right = (0..left.len())
            .map(|position| {
                let value = Expr::Column(Column::new_unqualified(ROW_COLUMN));
                self.row_column(value, position, &schema)
            })
            .collect::<Result<Vec<_>>>()?;
        let comparison = self.compare_rows(compare_op, left, right, &schema)?;
        let plan = LogicalPlanBuilder::from(read)
            .project(vec![comparison.alias("?column?")])?
            .build()?;
        let outer_ref_columns = plan.all_out_ref_exprs();
        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns,
            spans: Spans::new(),
        }))
    }

    /// The comparison of the rows whose members are `left` and `right`, over
    /// `schema`. Rows of one member compare the members.
    fn compare_rows(
        &self,
        compare_op: &BinaryOperator,
        mut left: Vec<Expr>,
        mut right: Vec<Expr>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let (left, right) = if left.len() == 1 && right.len() == 1 {
            (left.remove(0), right.remove(0))
        } else {
            (
                self.plan_row_constructor(left)?,
                self.plan_row_constructor(right)?,
            )
        };
        self.build_logical_expr(compare_op.clone(), left, right, schema)
    }

    /// [`Self::parse_row_comparison_subquery`] of a definition to be printed
    /// back as SQL: a scalar subquery over the sub-select as written, whose
    /// select list is the members of the row and then the comparison, which is
    /// its value, marked with the operator.
    fn written_row_comparison(
        &self,
        left: Vec<Expr>,
        compare_op: &BinaryOperator,
        sub_plan: LogicalPlan,
    ) -> Result<Expr> {
        let right = sub_plan
            .schema()
            .columns()
            .into_iter()
            .map(Expr::Column)
            .collect();
        let comparison =
            self.compare_rows(compare_op, left.clone(), right, sub_plan.schema())?;
        let members = left
            .into_iter()
            .enumerate()
            .map(|(position, member)| member.alias(format!("{ROW_COLUMN}_{position}")));
        let plan = LogicalPlanBuilder::from(sub_plan)
            .project(
                members
                    .chain([comparison.alias("?column?")])
                    .collect::<Vec<_>>(),
            )?
            .build()?;
        let outer_ref_columns = plan.all_out_ref_exprs();
        let planned = Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(plan),
            outer_ref_columns,
            spans: Spans::new(),
        });
        let name = planned.schema_name().to_string();
        Ok(planned.alias_with_metadata(
            name,
            Some(FieldMetadata::from(HashMap::from([
                (
                    SUBLINK_METADATA_KEY.to_string(),
                    ROW_COMPARE_SUBLINK.to_string(),
                ),
                (
                    SUBLINK_OPERATOR_METADATA_KEY.to_string(),
                    compare_op.to_string(),
                ),
            ]))),
        ))
    }

    /// `planned`, the plan of a sublink the query wrote as `kind`, marked
    /// with that kind when the plan is a definition to be printed back as
    /// SQL. An executed plan carries no mark.
    pub(super) fn written_sublink(&self, planned: Expr, kind: &str) -> Expr {
        if !self.context_provider.plans_definitions_as_written() {
            return planned;
        }
        let name = planned.schema_name().to_string();
        planned.alias_with_metadata(
            name,
            Some(FieldMetadata::from(HashMap::from([(
                SUBLINK_METADATA_KEY.to_string(),
                kind.to_string(),
            )]))),
        )
    }

    pub(super) fn parse_scalar_subquery(
        &self,
        subquery: &Query,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());
        let mut spans = Spans::new();
        if let SetExpr::Select(select) = subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::ExprWithAlias { alias, .. } = item
                    && let Some(span) = crate::utils::convert_parser_span(alias.span)
                {
                    spans.add_span(span);
                }
            }
        }
        let sub_plan = self.query_to_plan_ref(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);

        // Collapse trivial wrappers: (SELECT (SELECT agg(...) FROM ...))
        // where the outer query is Projection([ScalarSubquery], EmptyRelation).
        // This arises from ARRAY(SELECT ...) inside (SELECT ...) wrappers.
        if let LogicalPlan::Projection(proj) = &sub_plan
            && proj.expr.len() == 1
            && matches!(proj.input.as_ref(), LogicalPlan::EmptyRelation(_))
        {
            let expr = &proj.expr[0];
            let inner = match expr {
                Expr::ScalarSubquery(sq) => Some(sq),
                Expr::Alias(alias) => match alias.expr.as_ref() {
                    Expr::ScalarSubquery(sq) => Some(sq),
                    _ => None,
                },
                _ => None,
            };
            if let Some(inner_sq) = inner {
                return Ok(Expr::ScalarSubquery(inner_sq.clone()));
            }
        }

        self.validate_single_column(
            &sub_plan,
            &spans,
            "subquery must return only one column",
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        Ok(Expr::ScalarSubquery(Subquery {
            subquery: Arc::new(sub_plan),
            outer_ref_columns,
            spans,
        }))
    }

    /// Parse an ANY subquery expression like `x > ANY(SELECT ...)`
    pub(super) fn parse_any_subquery(
        &self,
        expr: &SQLExpr,
        compare_op: &BinaryOperator,
        subquery: &Query,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());

        let mut spans = Spans::new();
        if let SetExpr::Select(select) = &subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::UnnamedExpr(SQLExpr::Identifier(ident)) = item
                    && let Some(span) = crate::utils::convert_parser_span(ident.span)
                {
                    spans.add_span(span);
                }
            }
        }

        let sub_plan = self.query_to_plan_ref(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);

        let row = row_constructor_elements(expr);
        if let Some(row) = &row
            && row.len() > 1
        {
            return self.row_quantified_subquery(
                row,
                compare_op,
                RowQuantifier::Any,
                &sub_plan,
                input_schema,
                planner_context,
            );
        }

        self.validate_single_column(
            &sub_plan,
            &spans,
            "subquery has too many columns",
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        let expr = single_row_element(expr, row.as_deref());
        let expr_obj = self.sql_to_expr_ref(expr, input_schema, planner_context)?;
        self.plan_scalar_quantified(
            compare_op,
            expr_obj,
            QuantifiedSource::Subquery(Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            }),
            false,
            input_schema,
        )
    }

    /// Parse an ALL subquery expression like `x > ALL(SELECT ...)`
    pub(super) fn parse_all_subquery(
        &self,
        expr: &SQLExpr,
        compare_op: &BinaryOperator,
        subquery: &Query,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        planner_context.check_subquery_allowed()?;
        // Push current schema onto stack to enable multi-level correlation
        let prev_stack_len =
            planner_context.push_outer_query_schema(input_schema.clone().into());

        let mut spans = Spans::new();
        if let SetExpr::Select(select) = &subquery.body.as_ref() {
            for item in &select.projection {
                if let SelectItem::UnnamedExpr(SQLExpr::Identifier(ident)) = item
                    && let Some(span) = crate::utils::convert_parser_span(ident.span)
                {
                    spans.add_span(span);
                }
            }
        }

        let sub_plan = self.query_to_plan_ref(subquery, planner_context)?;
        let outer_ref_columns = sub_plan.all_out_ref_exprs();
        // Restore the stack to its previous state
        planner_context.pop_outer_query_schema(prev_stack_len);

        let row = row_constructor_elements(expr);
        if let Some(row) = &row
            && row.len() > 1
        {
            return self.row_quantified_subquery(
                row,
                compare_op,
                RowQuantifier::All,
                &sub_plan,
                input_schema,
                planner_context,
            );
        }

        self.validate_single_column(
            &sub_plan,
            &spans,
            "subquery has too many columns",
            "Too many columns! The subquery should only return one column",
            "Select only one column in the subquery",
        )?;

        let expr = single_row_element(expr, row.as_deref());
        let expr_obj = self.sql_to_expr_ref(expr, input_schema, planner_context)?;
        self.plan_scalar_quantified(
            compare_op,
            expr_obj,
            QuantifiedSource::Subquery(Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            }),
            true,
            input_schema,
        )
    }

    /// `row op ANY (subquery)` / `row op ALL (subquery)` over a subquery with
    /// as many columns as the row has elements.
    ///
    /// The quantified result is built from two correlated EXISTS tests over
    /// the subquery — one for rows where the comparison holds and one for
    /// rows where it is unknown — which gives the SQL three-valued result:
    /// ANY is true if some comparison is true, else unknown if some is
    /// unknown, else false; ALL is false if some comparison is false, else
    /// unknown if some is unknown, else true.
    fn row_quantified_subquery(
        &self,
        row: &[&SQLExpr],
        compare_op: &BinaryOperator,
        quantifier: RowQuantifier,
        sub_plan: &LogicalPlan,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let sub_schema = Arc::clone(sub_plan.schema());
        RowWidthRefusal::Compared.check(sub_schema.fields().len(), row.len())?;
        // The row's elements are outer expressions: plan them against the
        // outer schema, then turn their columns into outer references for
        // use inside the subquery.
        let mut left_elements = Vec::with_capacity(row.len());
        for element in row {
            let planned = self.sql_to_expr_ref(element, input_schema, planner_context)?;
            left_elements.push(read_by_subquery(planned, input_schema)?);
        }
        let right_elements = sub_schema
            .iter()
            .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
            .collect::<Vec<_>>();
        let comparison = self.compare_rows(
            compare_op,
            left_elements,
            right_elements,
            sub_schema.as_ref(),
        )?;

        let exists_where = |predicate: Expr| -> Result<Expr> {
            let plan = LogicalPlanBuilder::from(sub_plan.clone())
                .filter(predicate)?
                .build()?;
            let outer_ref_columns = plan.all_out_ref_exprs();
            Ok(Expr::Exists(Exists {
                subquery: Subquery {
                    subquery: Arc::new(plan),
                    outer_ref_columns,
                    spans: Spans::new(),
                },
                negated: false,
            }))
        };
        let unknown = exists_where(comparison.clone().is_null())?;
        let null_bool = Expr::Literal(ScalarValue::Boolean(None), None);
        Ok(match quantifier {
            RowQuantifier::Any => Expr::Case(Case {
                expr: None,
                when_then_expr: vec![
                    (Box::new(exists_where(comparison)?), Box::new(lit(true))),
                    (Box::new(unknown), Box::new(null_bool)),
                ],
                else_expr: Some(Box::new(lit(false))),
            }),
            RowQuantifier::All => Expr::Case(Case {
                expr: None,
                when_then_expr: vec![
                    (
                        Box::new(exists_where(Expr::Not(Box::new(comparison)))?),
                        Box::new(lit(false)),
                    ),
                    (Box::new(unknown), Box::new(null_bool)),
                ],
                else_expr: Some(Box::new(lit(true))),
            }),
        })
    }

    /// A row constructor over already-planned elements, through the
    /// expression planners' struct-literal hook as `ROW(...)` itself is.
    fn plan_row_constructor(&self, elements: Vec<Expr>) -> Result<Expr> {
        let mut args = elements;
        for planner in self.context_provider.get_expr_planners() {
            match planner.plan_struct_literal(args, false)? {
                PlannerResult::Planned(expr) => return Ok(expr),
                PlannerResult::Original(original) => args = original,
            }
        }
        not_impl_err!("Row constructor not supported by ExprPlanner: {args:?}")
    }

    /// Refuse a subquery that returns more than one column where one is
    /// compared or read, with PostgreSQL's `refusal` and a diagnostic that
    /// points at the extra columns.
    fn validate_single_column(
        &self,
        sub_plan: &LogicalPlan,
        spans: &Spans,
        refusal: &str,
        error_message: &str,
        help_message: &str,
    ) -> Result<()> {
        if sub_plan.schema().fields().len() > 1 {
            let diagnostic =
                self.build_multi_column_diagnostic(spans, error_message, help_message);
            refusal_err!("42601", "{refusal}"; diagnostic = diagnostic)
        } else {
            Ok(())
        }
    }

    fn build_multi_column_diagnostic(
        &self,
        spans: &Spans,
        error_message: &str,
        help_message: &str,
    ) -> Diagnostic {
        let full_span = Span::union_iter(spans.0.iter().cloned());
        let mut diagnostic = Diagnostic::new_error(error_message, full_span);

        for (i, span) in spans.iter().skip(1).enumerate() {
            diagnostic.add_note(format!("Extra column {}", i + 1), Some(*span));
        }

        diagnostic.add_help(help_message, None);
        diagnostic
    }
}
