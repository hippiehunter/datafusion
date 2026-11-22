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

//! Whether a write through a view reaches one base relation, decided on the
//! view's planned body.

use datafusion_common::tree_node::{Transformed, TreeNode};
use datafusion_common::{Column, Result};
use datafusion_expr::logical_plan::{FetchType, Projection, SkipType};
use datafusion_expr::{
    BoundSqlExpression, CreateViewColumn, CreateViewNotUpdatable, CreateViewUpdatability,
    Expr, LogicalPlan,
};

/// Whether a write through a view reaches one base relation, and how,
/// decided on `body`: the view's bound body, views it names left relations
/// of their names, never its text. The rules are PostgreSQL's automatic-update
/// rules: one relation (a table or an updatable view) read directly, no
/// DISTINCT, grouping, aggregate, window function, LIMIT/OFFSET, set
/// operation, join, derived table or common table expression; a `WHERE`
/// restricts the rows written. Each output column is its expression over the
/// relation's columns, writable when it is one of them.
pub fn view_updatability(body: &LogicalPlan) -> Result<CreateViewUpdatability> {
    let output = body.schema();
    let mut columns = (0..output.fields().len())
        .map(|index| Expr::Column(Column::from(output.qualified_field(index))))
        .collect::<Vec<_>>();
    let mut node = body;
    loop {
        match node {
            LogicalPlan::Projection(projection) => {
                columns = columns
                    .into_iter()
                    .map(|column| through_projection(column, projection))
                    .collect::<Result<_>>()?;
                node = projection.input.as_ref();
            }
            LogicalPlan::Sort(sort) if sort.fetch.is_none() => node = sort.input.as_ref(),
            // The zero offset a sorted query is planned with to keep its
            // order through SQL lowering is no clause of the view's.
            LogicalPlan::Limit(limit)
                if matches!(limit.get_skip_type()?, SkipType::Literal(0))
                    && matches!(limit.get_fetch_type()?, FetchType::Literal(None)) =>
            {
                node = limit.input.as_ref();
            }
            _ => break,
        }
    }
    let (restriction, relation) = match node {
        LogicalPlan::Filter(filter) => (Some(filter.predicate.clone()), filter.input.as_ref()),
        other => (None, other),
    };
    let scan = match relation {
        LogicalPlan::TableScan(scan) => scan,
        LogicalPlan::SubqueryAlias(alias) => match alias.input.as_ref() {
            LogicalPlan::TableScan(scan) => scan,
            _ => {
                return Ok(CreateViewUpdatability::NotUpdatable(
                    CreateViewNotUpdatable::NotARelation,
                ));
            }
        },
        other => {
            return Ok(CreateViewUpdatability::NotUpdatable(not_updatable_because(
                other,
            )));
        }
    };
    let relation_schema = relation.schema();
    let base_name = |column: &Column| -> Result<String> {
        let index = relation_schema.index_of_column(column)?;
        Ok(scan.projected_schema.field(index).name().clone())
    };
    let over_base = |expression: Expr| -> Result<Expr> {
        expression
            .transform(|expression| match expression {
                Expr::Column(column) => Ok(Transformed::yes(Expr::Column(
                    Column::new_unqualified(base_name(&column)?),
                ))),
                other => Ok(Transformed::no(other)),
            })
            .map(|transformed| transformed.data)
    };
    let columns = output
        .fields()
        .iter()
        .zip(columns)
        .map(|(field, expression)| {
            let expression = expression.unalias_nested().data;
            let write_source = match &expression {
                Expr::Column(column) => Some(base_name(column)?),
                _ => None,
            };
            Ok(CreateViewColumn {
                name: field.name().clone(),
                write_source,
                read_expression: BoundSqlExpression::new(over_base(expression)?),
            })
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(CreateViewUpdatability::Updatable {
        source: scan.table_name.clone(),
        columns,
        restriction: restriction
            .map(|predicate| over_base(predicate).map(BoundSqlExpression::new))
            .transpose()?,
    })
}

/// `expression`, over the output of `projection`, as an expression over the
/// projection's input.
fn through_projection(expression: Expr, projection: &Projection) -> Result<Expr> {
    expression
        .transform(|expression| match expression {
            Expr::Column(column) => {
                let index = projection.schema.index_of_column(&column)?;
                Ok(Transformed::yes(
                    projection.expr[index].clone().unalias_nested().data,
                ))
            }
            other => Ok(Transformed::no(other)),
        })
        .map(|transformed| transformed.data)
}

/// Why a view whose rows come from `plan`, which is not one relation read
/// directly, is not automatically updatable.
fn not_updatable_because(plan: &LogicalPlan) -> CreateViewNotUpdatable {
    match plan {
        LogicalPlan::Distinct(_) => CreateViewNotUpdatable::Distinct,
        LogicalPlan::Aggregate(_) => CreateViewNotUpdatable::Grouping,
        LogicalPlan::Window(_) => CreateViewNotUpdatable::WindowFunction,
        LogicalPlan::Limit(_) | LogicalPlan::Sort(_) => CreateViewNotUpdatable::LimitOffset,
        LogicalPlan::Union(_) => CreateViewNotUpdatable::SetOperation,
        LogicalPlan::Join(_) => CreateViewNotUpdatable::Join,
        LogicalPlan::Filter(filter) => not_updatable_because(filter.input.as_ref()),
        _ => CreateViewNotUpdatable::NotARelation,
    }
}
