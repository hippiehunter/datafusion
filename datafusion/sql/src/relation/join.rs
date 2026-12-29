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

use crate::planner::{NameScope, PlannerContext, SqlToRel};
use datafusion_common::error::{
    sqlstate_datafusion_err_with_detail, unqualified_field_not_found,
};
use datafusion_common::refusal_datafusion_err;
use datafusion_common::{
    Column, DFSchema, NullEquality, Result, TableReference, ambiguous_reference,
    not_impl_err, sqlstate_datafusion_err,
};
use datafusion_expr::expr::{Alias, Case, Cast};
use datafusion_expr::logical_plan::{
    Join as LogicalJoin, JoinConstraint as LogicalJoinConstraint,
};
use datafusion_expr::type_coercion::binary::comparison_coercion;
use datafusion_expr::utils::is_system_column;
use datafusion_expr::{
    BinaryExpr, Expr, ExprSchemable, JoinType, LogicalPlan, LogicalPlanBuilder, Operator,
    lit,
};
use sqlparser::ast::{
    BinaryOperator, Join, JoinConstraint, JoinOperator, ObjectName, TableFactor,
    TableWithJoins,
};
use std::collections::HashSet;
use std::sync::Arc;

impl SqlToRel<'_> {
    pub(crate) fn plan_table_with_joins_ref(
        &self,
        t: &TableWithJoins,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let mut left = if is_lateral(&t.relation) {
            self.create_relation_subquery_ref(&t.relation, planner_context)?
        } else {
            self.create_relation_ref(&t.relation, planner_context)?
        };
        let old_outer_from_schema = planner_context.outer_from_schema();
        for join in &t.joins {
            // `left` holds every item joined before it, and in the place of a
            // column a join before it merged the one a later join merged.
            planner_context.set_outer_from_schema(old_outer_from_schema.clone());
            planner_context.extend_outer_from_schema(left.schema())?;
            left = self.parse_relation_join_ref(left, join, planner_context)?;
        }
        planner_context.set_outer_from_schema(old_outer_from_schema);
        Ok(left)
    }

    pub(crate) fn parse_relation_join_ref(
        &self,
        left: LogicalPlan,
        join: &Join,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let right = if is_lateral_join(join)? {
            self.create_relation_subquery_ref(&join.relation, planner_context)?
        } else {
            self.create_relation_ref(&join.relation, planner_context)?
        };
        if matches!(
            join.join_operator,
            JoinOperator::RightOuter(_) | JoinOperator::Right(_) | JoinOperator::FullOuter(_)
        ) {
            refuse_lateral_reference(&left, &right)?;
        }
        match &join.join_operator {
            JoinOperator::LeftOuter(constraint) | JoinOperator::Left(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Left, planner_context)
            }
            JoinOperator::RightOuter(constraint) | JoinOperator::Right(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Right, planner_context)
            }
            JoinOperator::Inner(constraint) | JoinOperator::Join(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Inner, planner_context)
            }
            JoinOperator::LeftSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftSemi,
                planner_context,
            ),
            JoinOperator::RightSemi(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightSemi,
                planner_context,
            ),
            JoinOperator::LeftAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::LeftAnti,
                planner_context,
            ),
            JoinOperator::RightAnti(constraint) => self.parse_join(
                left,
                right,
                constraint,
                JoinType::RightAnti,
                planner_context,
            ),
            JoinOperator::FullOuter(constraint) => {
                self.parse_join(left, right, constraint, JoinType::Full, planner_context)
            }
            // OUTER APPLY is a lateral left join that pairs each left row with
            // every row its right side produces for it: its condition is TRUE,
            // as `LEFT JOIN LATERAL ... ON TRUE` writes it.
            JoinOperator::OuterApply => LogicalPlanBuilder::from(left)
                .join_on(right, JoinType::Left, [lit(true)])?
                .build(),
            JoinOperator::CrossApply | JoinOperator::CrossJoin(JoinConstraint::None) => {
                self.parse_cross_join(left, right)
            }
            other => not_impl_err!("Unsupported JOIN operator {other:?}"),
        }
    }

    fn parse_cross_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
    ) -> Result<LogicalPlan> {
        LogicalPlanBuilder::from(left).cross_join(right)?.build()
    }

    fn parse_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        constraint: &JoinConstraint,
        join_type: JoinType,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        match constraint {
            JoinConstraint::On(sql_expr) => {
                let join_schema = left.schema().join(right.schema())?;
                // parse ON expression
                let expr = self.plan_for_each_row(
                    "JOIN conditions",
                    &join_schema,
                    planner_context,
                    |planner_context| {
                        self.plan_ansi_join_condition(
                            sql_expr.as_ref(),
                            &join_schema,
                            planner_context,
                        )
                    },
                )?;
                let expr = self.plan_condition_expr(expr, "JOIN/ON", &join_schema)?;
                LogicalPlanBuilder::from(left)
                    .join_on(right, join_type, Some(expr))?
                    .build()
            }
            JoinConstraint::UsingWithAlias { columns, alias } => {
                let keys = self.using_clause_keys(columns)?;
                let alias =
                    TableReference::bare(self.ident_normalizer.normalize(alias.clone()));
                // USING aliases name the merged join keys, not a base row.
                // They can shadow an outer range variable of the same name.
                planner_context.set_whole_row_source(alias.clone(), None);
                self.plan_using_join(
                    left,
                    right,
                    join_type,
                    &keys,
                    Some(&alias),
                    planner_context,
                )
            }
            JoinConstraint::Using(object_names) => {
                let keys = self.using_clause_keys(object_names)?;
                self.plan_using_join(left, right, join_type, &keys, None, planner_context)
            }
            JoinConstraint::Natural => {
                let names = |plan: &LogicalPlan| {
                    visible_column_names(&input_scope(plan, planner_context))
                };
                let left_names = names(&left);
                let keys: Vec<String> = names(&right)
                    .into_iter()
                    .filter(|name| left_names.contains(name))
                    .collect();
                if keys.is_empty() {
                    self.parse_cross_join(left, right)
                } else {
                    // The right side's visible names come back in no particular
                    // order; PostgreSQL merges them in the left input's order.
                    let mut ordered: Vec<String> = Vec::with_capacity(keys.len());
                    for (_, field) in left.schema().iter() {
                        if keys.contains(field.name()) && !ordered.contains(field.name())
                        {
                            ordered.push(field.name().clone());
                        }
                    }
                    self.plan_using_join(
                        left,
                        right,
                        join_type,
                        &ordered,
                        None,
                        planner_context,
                    )
                }
            }
            // A join other than CROSS JOIN takes ON, USING or NATURAL. One
            // written without them ends where its relation does, which
            // PostgreSQL's grammar refuses as a syntax error there (42601).
            JoinConstraint::None => Err(sqlstate_datafusion_err(
                "42601",
                "syntax error at end of input",
            )),
        }
    }

    /// The column names a USING clause lists, normalized.
    fn using_clause_keys(&self, object_names: &[ObjectName]) -> Result<Vec<String>> {
        object_names
            .iter()
            .map(|object_name| {
                let ObjectName(parts) = object_name;
                if parts.len() != 1 {
                    return not_impl_err!(
                        "Invalid identifier in USING clause. Expected single identifier, got {object_name}"
                    );
                }
                parts[0]
                    .as_ident()
                    .ok_or_else(|| refusal_datafusion_err!("42601", "Expected identifier in USING clause"))
                    .map(|ident| self.ident_normalizer.normalize(ident.clone()))
            })
            .collect()
    }

    /// A USING or NATURAL join in PostgreSQL's merged-column model.
    ///
    /// Each pair of join columns compares as `left.name = right.name` does in
    /// ON. The join's keys are the two operands of that comparison, so a key
    /// is its column or a conversion of it. A comparison that equal keys do
    /// not decide ([`ContextProvider::using_keys_decide`]) is the join's
    /// condition.
    ///
    /// [`ContextProvider::using_keys_decide`]: crate::planner::ContextProvider::using_keys_decide
    ///
    /// The join itself keeps both inputs' columns. The projection placed over
    /// it is the join's column list: one merged column per join name first —
    /// the left input's value for a left join, the right input's for a right
    /// join, whichever is not null for a full join, and for an inner join the
    /// one that needs no conversion, the left one where that does not decide,
    /// all in the two inputs' common type — then each input's columns in its
    /// own order, the inputs'
    /// copies of the join columns among them, and, for `USING (...) AS alias`,
    /// the merged columns again under that alias. A merged column is of the
    /// join itself ([`TableReference::join`]), so that rows hold the columns
    /// several joins merged under one name. The copies and the aliased
    /// columns are reachable by their qualifier (so `t.*` is `t`'s columns in
    /// `t`'s order), but are neither what an unqualified name means nor part of
    /// `*` (see `LogicalPlan::using_columns`). A copy no name reaches — the
    /// merged column of an unaliased join below, or a column of an item
    /// without a name — is replaced outright by the new merged column.
    fn plan_using_join(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        keys: &[String],
        alias: Option<&TableReference>,
        planner_context: &mut PlannerContext,
    ) -> Result<LogicalPlan> {
        let left_scope = input_scope(&left, planner_context);
        let left_keys = keys
            .iter()
            .map(|key| self.join_column(&left_scope, key))
            .collect::<Result<Vec<Column>>>()?;
        let right_scope = input_scope(&right, planner_context);
        let right_keys = keys
            .iter()
            .map(|key| self.join_column(&right_scope, key))
            .collect::<Result<Vec<Column>>>()?;
        let hidden_below: HashSet<Column> = [&left_scope, &right_scope]
            .into_iter()
            .flat_map(NameScope::hidden_columns)
            .cloned()
            .collect();
        let merging = planner_context.next_using_join();

        let join_schema = left.schema().join(right.schema())?;
        let mut compared = Vec::with_capacity(keys.len());
        let mut condition: Option<Expr> = None;
        let mut merged_exprs = Vec::with_capacity(keys.len());
        let mut alias_copies = Vec::new();
        for ((name, l), r) in keys.iter().zip(&left_keys).zip(&right_keys) {
            let left_column = Expr::Column(l.clone());
            let right_column = Expr::Column(r.clone());
            // The comparison is planned before the merged column asks for a
            // type: a pair no operator takes is refused as that.
            let equality = self.plan_binary_operator(
                BinaryOperator::Eq,
                left_column.clone(),
                right_column.clone(),
                &join_schema,
            )?;
            let equality =
                self.plan_condition_expr(equality, "JOIN/USING", &join_schema)?;
            if self
                .context_provider
                .using_keys_decide([&left_column, &right_column], &join_schema)?
            {
                compared.push(compared_operands(equality, l, r));
            } else {
                condition = Some(match condition.take() {
                    Some(condition) => condition.and(equality),
                    None => equality,
                });
            }
            let [left_value, right_value] = self.using_column_values(
                [left_column.clone(), right_column.clone()],
                &join_schema,
            )?;
            let merged = match join_type {
                JoinType::Inner
                    if left_value != left_column && right_value == right_column =>
                {
                    right_value
                }
                JoinType::Inner
                | JoinType::Left
                | JoinType::LeftSemi
                | JoinType::LeftAnti
                | JoinType::LeftMark
                | JoinType::LeftSemiCarry => left_value,
                JoinType::Right
                | JoinType::RightSemi
                | JoinType::RightAnti
                | JoinType::RightMark => right_value,
                JoinType::Full => Expr::Case(Case {
                    expr: None,
                    when_then_expr: vec![(
                        Box::new(left_value.clone().is_not_null()),
                        Box::new(left_value),
                    )],
                    else_expr: Some(Box::new(right_value)),
                }),
            };
            if let Some(alias) = alias {
                alias_copies.push(Expr::Alias(Alias::new(
                    merged.clone(),
                    Some(alias.clone()),
                    name.clone(),
                )));
            }
            merged_exprs.push(Expr::Alias(Alias::new(
                merged,
                Some(merging.clone()),
                name.clone(),
            )));
        }

        let join = LogicalPlan::Join(LogicalJoin::try_new(
            Arc::new(left),
            Arc::new(right),
            compared,
            condition,
            join_type,
            LogicalJoinConstraint::Using,
            NullEquality::NullEqualsNothing,
        )?);
        let key_columns: HashSet<&Column> = left_keys.iter().chain(&right_keys).collect();
        let mut exprs = merged_exprs;
        // Each input's columns in its own order, its copies of the join
        // columns where they stand, so `t.*` reads `t`'s columns in `t`'s
        // order.
        for (qualifier, field) in join.schema().iter() {
            let column = Column::from((qualifier, field));
            if hidden_below.contains(&column)
                || (column.written_relation().is_none() && key_columns.contains(&column))
            {
                continue;
            }
            exprs.push(Expr::Column(column));
        }
        for (qualifier, field) in join.schema().iter() {
            let column = Column::from((qualifier, field));
            if hidden_below.contains(&column) {
                exprs.push(Expr::Column(column));
            }
        }
        exprs.extend(alias_copies);
        let plan = LogicalPlanBuilder::from(join).project(exprs)?.build()?;
        for using in plan.using_columns()? {
            if let Some(merged) = using.merged
                && merged.relation.as_ref() == Some(&merging)
            {
                planner_context.set_merged_copies(merged, using.hidden);
            }
        }
        Ok(plan)
    }

    /// The column of a join input, whose rows are `input`, that the USING name
    /// `name` means: what the name written in the query would.
    fn join_column(&self, input: &NameScope<'_>, name: &str) -> Result<Column> {
        let named = input
            .column_named(name, || self.context_provider.reads_stored_text())
            .map_err(|columns| ambiguous_reference(name, None, &columns))?;
        named
            .map(Column::from)
            .ok_or_else(|| unqualified_field_not_found(name, input.schema))
    }

    /// The two values of a merged column, in the type the column has: the
    /// context's, or DataFusion's comparison type where the context names none.
    fn using_column_values(
        &self,
        columns: [Expr; 2],
        schema: &DFSchema,
    ) -> Result<[Expr; 2]> {
        if let Some(values) = self
            .context_provider
            .plan_using_column_values(columns.clone(), schema)?
        {
            return Ok(values);
        }
        let [left, right] = columns;
        let left_type = left.get_type(schema)?;
        let right_type = right.get_type(schema)?;
        if left_type == right_type {
            return Ok([left, right]);
        }
        let common = comparison_coercion(&left_type, &right_type).ok_or_else(|| {
            refusal_datafusion_err!(
                "42804",
                "JOIN/USING types {left_type} and {right_type} cannot be matched"
            )
        })?;
        Ok(
            [(left, left_type), (right, right_type)].map(|(column, data_type)| {
                if data_type == common {
                    column
                } else {
                    Expr::Cast(Cast::new(Box::new(column), common.clone()))
                }
            }),
        )
    }
}

/// The join keys of the USING columns `left` and `right`: the operands their
/// planned `equality` compares. A comparison planned as anything else than `=`
/// over one operand of each, such as `date` beside `timestamp`, keys the
/// columns, and the rules that read USING keys give the pair its meaning.
fn compared_operands(equality: Expr, left: &Column, right: &Column) -> (Expr, Expr) {
    if let Expr::BinaryExpr(BinaryExpr {
        left: left_operand,
        op: Operator::Eq,
        right: right_operand,
    }) = equality
        && left_operand.using_key_column() == Some(left)
        && right_operand.using_key_column() == Some(right)
    {
        return (*left_operand, *right_operand);
    }
    (Expr::Column(left.clone()), Expr::Column(right.clone()))
}

/// The rows of `plan`, an input of a join of the FROM clause being planned, as
/// a name written in the query reads them.
fn input_scope<'a>(
    plan: &'a LogicalPlan,
    planner_context: &'a PlannerContext,
) -> NameScope<'a> {
    NameScope {
        schema: plan.schema(),
        range_variables: planner_context.range_variables(),
        level: None,
    }
}

/// The names of the columns `*` lists of `rows`.
fn visible_column_names(rows: &NameScope<'_>) -> HashSet<String> {
    let hidden = rows.hidden_columns();
    rows.schema
        .iter()
        .filter(|(qualifier, field)| {
            !is_system_column(field.as_ref())
                && !hidden.contains(&Column::from((*qualifier, *field)))
        })
        .map(|(_, field)| field.name().clone())
        .collect()
}

/// PostgreSQL's `check_lateral_ref_ok`: a RIGHT or FULL join keeps every row
/// of its right input whatever the left holds, so the right input may not
/// read the left one.
fn refuse_lateral_reference(left: &LogicalPlan, right: &LogicalPlan) -> Result<()> {
    for expr in right.all_out_ref_exprs() {
        if let Expr::OuterReferenceColumn(_, column) = expr
            && left.schema().has_column(&column)
        {
            let table = column
                .relation
                .as_ref()
                .map_or_else(|| column.name.clone(), |relation| relation.table().to_string());
            return Err(sqlstate_datafusion_err_with_detail(
                "42P10",
                format!("invalid reference to FROM-clause entry for table \"{table}\""),
                "The combining JOIN type must be INNER or LEFT for a LATERAL reference.",
            ));
        }
    }
    Ok(())
}

/// Return `true` iff the given [`TableFactor`] is lateral. `UNNEST` and
/// `JSON_TABLE` read the FROM items before them without the keyword.
pub(crate) fn is_lateral(factor: &TableFactor) -> bool {
    match factor {
        TableFactor::Derived { lateral, .. } => *lateral,
        TableFactor::Function { lateral, .. } => *lateral,
        TableFactor::RowsFrom { lateral, .. } => *lateral,
        TableFactor::UNNEST { .. }
        | TableFactor::JsonTable { .. }
        | TableFactor::SqlJsonTable(_) => true,
        _ => false,
    }
}

/// Return `true` iff the given [`Join`] is lateral.
pub(crate) fn is_lateral_join(join: &Join) -> Result<bool> {
    let is_lateral_syntax = is_lateral(&join.relation);
    let is_apply_syntax = match join.join_operator {
        JoinOperator::RightAnti(..) | JoinOperator::RightSemi(..) if is_lateral_syntax => {
            return not_impl_err!("LATERAL syntax is not supported for RIGHT ANTI and RIGHT SEMI joins");
        }
        JoinOperator::CrossApply | JoinOperator::OuterApply => true,
        _ => false,
    };
    Ok(is_lateral_syntax || is_apply_syntax)
}
