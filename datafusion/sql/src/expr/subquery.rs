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

use crate::definition_plan::SetReturningCall;
use crate::planner::{PlannerContext, PlannerResult, SqlToRel};
use crate::row_sublink::{RowComparison, RowMember, RowSublink};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::refusal_err;
use datafusion_common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, Diagnostic, Result, ScalarValue, Span, Spans, internal_err,
    not_impl_err,
};
use datafusion_expr::expr::{
    Alias, BinaryExpr, Case, Exists, InSubquery, QuantifiedSource, SUBLINK_METADATA_KEY,
};
use datafusion_expr::logical_plan::shared_input::SharedInput;
use datafusion_expr::logical_plan::tree_node::EnteredQueries;
use datafusion_expr::{
    Expr, ExprSchemable, GetFieldAccess, LogicalPlan, LogicalPlanBuilder, Operator,
    Subquery, lit,
};
use sqlparser::ast::{
    AttachedToken, BinaryOperator, Expr as SQLExpr, FunctionArg, FunctionArgExpr,
    FunctionArguments, ObjectName, Query, SelectItem, SetExpr,
};
use arrow::datatypes::DataType;
use std::collections::HashMap;
use std::sync::Arc;

/// An element of a row constructor.
#[derive(Debug, Clone, Copy)]
pub(super) enum RowElement<'a> {
    Value(&'a SQLExpr),
    /// `relation.*`: each column of the relation is a member of the row.
    Columns(&'a ObjectName),
}

impl<'a> RowElement<'a> {
    pub(super) fn of(element: &'a SQLExpr) -> Self {
        match element {
            SQLExpr::QualifiedWildcard(relation, _) => Self::Columns(relation),
            value => Self::Value(value),
        }
    }
}

/// Whether a sub-select compared with `row` is read as rows of the row's
/// members rather than as values. A row constructor of one element is
/// compared element-wise, so `ROW(x)` compares `x` itself, at any nesting
/// depth (`ROW(ROW(ROW(1))) = ANY (SELECT ROW(ROW(1)))` compares `ROW(ROW(1))`
/// to the column).
fn compares_members(row: &[RowElement<'_>]) -> bool {
    match row {
        [] | [RowElement::Value(_)] => false,
        [RowElement::Columns(_)] | [_, _, ..] => true,
    }
}

/// The expression compared against a one-column subquery: the element of a row
/// constructor that has one, and anything else as written.
fn single_row_element<'a>(
    expr: &'a SQLExpr,
    row: Option<&[RowElement<'a>]>,
) -> &'a SQLExpr {
    match row {
        Some([RowElement::Value(element)]) => element,
        _ => expr,
    }
}

/// Refuse a set-returning function among `operands`, which a sub-select's
/// rows are compared with.
fn refuse_sets(operands: &[Expr]) -> Result<()> {
    for operand in operands {
        let returns_set = operand.exists(|node| {
            Ok(match node {
                Expr::Unnest(_) => true,
                Expr::ScalarFunction(call) => SetReturningCall::of(call).is_some(),
                _ => false,
            })
        })?;
        if returns_set {
            return refusal_err!(
                "42804",
                "row comparison operator must not return a set"
            );
        }
    }
    Ok(())
}

/// Whether `op` compares two values, whatever their type: it answers a
/// boolean.
fn is_comparison(op: &BinaryOperator) -> bool {
    matches!(
        op,
        BinaryOperator::Eq
            | BinaryOperator::NotEq
            | BinaryOperator::Lt
            | BinaryOperator::LtEq
            | BinaryOperator::Gt
            | BinaryOperator::GtEq
    )
}

/// Whether `comparison` is a call of an operator, whose first operand the
/// printer of a definition finds, rather than several joined by AND or OR.
fn is_operator_call(comparison: &Expr) -> bool {
    match comparison {
        Expr::Alias(Alias { expr, .. }) => is_operator_call(expr),
        Expr::BinaryExpr(BinaryExpr { op, .. }) => {
            !matches!(op, Operator::And | Operator::Or)
        }
        Expr::ScalarFunction(call) => call.args.len() >= 2,
        _ => false,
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
    let mut entered = EnteredQueries::default();
    plan.apply_with_subqueries(|node| {
        volatile = node.expressions().iter().any(Expr::is_volatile);
        Ok(if volatile {
            TreeNodeRecursion::Stop
        } else {
            entered.below(node)
        })
    })?;
    Ok(volatile)
}

/// The elements of a syntactic row constructor: `(a, b)` or `ROW(a, b)`.
pub(super) fn row_constructor_elements(expr: &SQLExpr) -> Option<Vec<RowElement<'_>>> {
    match expr {
        SQLExpr::Tuple(elements, _) => {
            Some(elements.iter().map(RowElement::of).collect())
        }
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
                    FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                        Some(RowElement::of(expr))
                    }
                    FunctionArg::Unnamed(FunctionArgExpr::QualifiedWildcard(relation)) => {
                        Some(RowElement::Columns(relation))
                    }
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
            && compares_members(row)
        {
            // `row IN (subquery)` is `row = ANY (subquery)`.
            let any = self.row_sublink(
                row,
                &BinaryOperator::Eq,
                RowComparison::Any,
                sub_plan,
                input_schema,
                planner_context,
            )?;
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
        refuse_sets(std::slice::from_ref(&expr_obj))?;

        let membership = InSubquery::new(
            Box::new(expr_obj),
            Subquery {
                subquery: Arc::new(sub_plan),
                outer_ref_columns,
                spans,
            },
            negated,
        );
        Ok(
            match self
                .context_provider
                .plan_in_subquery(membership, input_schema)?
            {
                PlannerResult::Planned(compared) => compared,
                PlannerResult::Original(membership) => Expr::InSubquery(membership),
            },
        )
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
    /// one row of a sub-select.
    pub(super) fn parse_row_comparison_subquery(
        &self,
        row: &[RowElement<'_>],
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
        self.row_sublink(
            row,
            compare_op,
            RowComparison::One,
            sub_plan,
            input_schema,
            planner_context,
        )
    }

    /// The members of the row constructor of `elements`, over the rows of
    /// `schema`.
    pub(super) fn row_members(
        &self,
        elements: &[RowElement<'_>],
        schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Vec<Expr>> {
        let mut members = Vec::with_capacity(elements.len());
        for element in elements {
            let relation = match element {
                RowElement::Value(value) => {
                    members.push(self.sql_to_expr_ref(value, schema, planner_context)?);
                    continue;
                }
                RowElement::Columns(relation) => *relation,
            };
            match self.columns_of_relation(relation, schema, planner_context)? {
                Some(columns) => members.extend(columns),
                // Planned as a value, it is refused as one.
                None => {
                    let wildcard = SQLExpr::QualifiedWildcard(
                        relation.clone(),
                        AttachedToken::empty(),
                    );
                    members.push(self.sql_to_expr_ref(
                        &wildcard,
                        schema,
                        planner_context,
                    )?);
                }
            }
        }
        Ok(members)
    }

    /// The comparison `row compare_op [ANY | ALL] (query)` of a row
    /// constructor, over the rows of `input_schema`, with the rows of
    /// `sub_plan`, the plan of the query.
    fn row_sublink(
        &self,
        row: &[RowElement<'_>],
        compare_op: &BinaryOperator,
        comparison: RowComparison,
        sub_plan: LogicalPlan,
        input_schema: &DFSchema,
        planner_context: &mut PlannerContext,
    ) -> Result<Expr> {
        let members = self.row_members(row, input_schema, planner_context)?;
        RowWidthRefusal::Compared
            .check(sub_plan.schema().fields().len(), members.len())?;
        refuse_sets(&members)?;
        if self.context_provider.plans_definitions_as_written() {
            return self.written_row_sublink(
                comparison,
                compare_op,
                members,
                sub_plan,
                input_schema,
            );
        }
        if planner_context.keep_row_sublink() {
            let members = members.into_iter().map(RowMember::Written).collect();
            return Ok(RowSublink::call(
                comparison,
                compare_op.clone(),
                members,
                sub_plan,
            ));
        }
        self.planned_row_sublink(
            comparison,
            compare_op,
            members,
            sub_plan,
            input_schema,
        )
    }

    /// [`Self::row_sublink`] of a definition to be printed back as SQL: the
    /// call that keeps the row and the query, each member as the operator
    /// compares it. A member that is a row itself is compared by several
    /// operators and stands as it is written.
    fn written_row_sublink(
        &self,
        comparison: RowComparison,
        compare_op: &BinaryOperator,
        members: Vec<Expr>,
        sub_plan: LogicalPlan,
        input_schema: &DFSchema,
    ) -> Result<Expr> {
        let columns = sub_plan
            .schema()
            .fields()
            .iter()
            .map(|field| Expr::quantified_operand(field))
            .collect::<Vec<_>>();
        // Planned for what it refuses: how the members are compared together
        // is no part of the definition.
        self.compare_rows(compare_op, members.clone(), columns.clone(), input_schema)?;
        let members = members
            .into_iter()
            .zip(columns)
            .map(|(member, column)| {
                if matches!(member.get_type(input_schema)?, DataType::Struct(_)) {
                    return Ok(RowMember::Written(member));
                }
                let compared = self.build_logical_expr(
                    compare_op.clone(),
                    member.clone(),
                    column,
                    input_schema,
                )?;
                Ok(if is_operator_call(&compared) {
                    RowMember::Compared(compared)
                } else {
                    RowMember::Written(member)
                })
            })
            .collect::<Result<Vec<_>>>()?;
        Ok(RowSublink::call(
            comparison,
            compare_op.clone(),
            members,
            sub_plan,
        ))
    }

    /// The subquery that compares the row of `members`, over the rows of
    /// `input_schema`, with the rows of `sub_plan`.
    pub(crate) fn planned_row_sublink(
        &self,
        comparison: RowComparison,
        compare_op: &BinaryOperator,
        members: Vec<Expr>,
        sub_plan: LogicalPlan,
        input_schema: &DFSchema,
    ) -> Result<Expr> {
        let members = members
            .into_iter()
            .map(|member| read_by_subquery(member, input_schema))
            .collect::<Result<Vec<_>>>()?;
        match comparison {
            RowComparison::One => {
                self.row_compared_with_one(members, compare_op, sub_plan)
            }
            RowComparison::Any => {
                self.row_compared_with_rows(members, compare_op, false, &sub_plan)
            }
            RowComparison::All => {
                self.row_compared_with_rows(members, compare_op, true, &sub_plan)
            }
        }
    }

    /// The row-wise comparison of the row of `left` with the one row of
    /// `sub_plan`, unknown when it has no row, and refused when it has a
    /// second.
    ///
    /// It is a scalar subquery that reads the row of the sub-select once and
    /// compares it. A sub-select that reads nothing of the query around it has
    /// one row for the whole statement, so one that computes something anew
    /// each time it is evaluated is a shared input: PostgreSQL's initplan.
    fn row_compared_with_one(
        &self,
        left: Vec<Expr>,
        compare_op: &BinaryOperator,
        sub_plan: LogicalPlan,
    ) -> Result<Expr> {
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
    /// `schema`. Rows of one member compare the members. An operator that is
    /// no comparison by its name is planned between the rows, where one that
    /// answers no boolean is refused.
    fn compare_rows(
        &self,
        compare_op: &BinaryOperator,
        mut left: Vec<Expr>,
        mut right: Vec<Expr>,
        schema: &DFSchema,
    ) -> Result<Expr> {
        let (left, right) =
            if left.len() == 1 && right.len() == 1 && is_comparison(compare_op) {
                (left.remove(0), right.remove(0))
            } else {
                (
                    self.plan_row_constructor(left)?,
                    self.plan_row_constructor(right)?,
                )
            };
        self.build_logical_expr(compare_op.clone(), left, right, schema)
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
            && compares_members(row)
        {
            return self.row_sublink(
                row,
                compare_op,
                RowComparison::Any,
                sub_plan,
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
        refuse_sets(std::slice::from_ref(&expr_obj))?;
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
            && compares_members(row)
        {
            return self.row_sublink(
                row,
                compare_op,
                RowComparison::All,
                sub_plan,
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
        refuse_sets(std::slice::from_ref(&expr_obj))?;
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

    /// The comparison of the row of `left` with the rows of `sub_plan`, which
    /// has as many columns as the row has members: whether it holds for
    /// `every` row, or for some.
    ///
    /// The quantified result is built from two correlated EXISTS tests over
    /// the subquery — one for rows where the comparison holds and one for
    /// rows where it is unknown — which gives the SQL three-valued result:
    /// ANY is true if some comparison is true, else unknown if some is
    /// unknown, else false; ALL is false if some comparison is false, else
    /// unknown if some is unknown, else true.
    fn row_compared_with_rows(
        &self,
        left: Vec<Expr>,
        compare_op: &BinaryOperator,
        every: bool,
        sub_plan: &LogicalPlan,
    ) -> Result<Expr> {
        let sub_schema = Arc::clone(sub_plan.schema());
        let right = sub_schema
            .iter()
            .map(|(qualifier, field)| Expr::Column(Column::from((qualifier, field))))
            .collect::<Vec<_>>();
        let comparison =
            self.compare_rows(compare_op, left, right, sub_schema.as_ref())?;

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
        let deciding = if every {
            Expr::Not(Box::new(comparison))
        } else {
            comparison
        };
        Ok(Expr::Case(Case {
            expr: None,
            when_then_expr: vec![
                (Box::new(exists_where(deciding)?), Box::new(lit(!every))),
                (Box::new(unknown), Box::new(null_bool)),
            ],
            else_expr: Some(Box::new(lit(every))),
        }))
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
