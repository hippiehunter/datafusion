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

//! Rules that ask for the types of a node's operands, over expressions of
//! any depth.
//!
//! [`ExprSchemable::to_field`] walks the expression it is asked about. A rule
//! that asks it at every node of a chain `a + b + c ...`, where the left
//! operand is all that precedes, walks the whole chain once for each of its
//! operators. So a rule is shown a deep operand as a slot
//! ([`Expr::QuantifiedOperand`]) that carries the operand's field, and the
//! operand is put where the rule left the slot. An operand of few levels is
//! shown as it is, whatever a rule may look for in it.

use std::sync::Arc;

use arrow::datatypes::{DataType, FieldRef};
use datafusion_common::descent::check_descent;
use datafusion_common::tree_node::{
    Transformed, TransformedResult, TreeNode, TreeNodeRecursion,
};
use datafusion_common::{ExprSchema, Result, ScalarValue};

use crate::expr::ScalarFunction;
use crate::{Expr, ExprSchemable};

/// The most levels an operand may have that is shown to a rule as it is.
const SHOWN_LEVELS: usize = 32;

/// The most arguments a call may have whose operand slot stands for it. A
/// call with more is one a rule collects a chain's operands in, and is as
/// flat as the rule keeps it.
const SLOT_CALL_ARGUMENTS: usize = 4;

/// An operand, with how deep it is.
#[derive(Debug, Clone)]
pub struct TypedOperand {
    expr: Expr,
    levels: usize,
    /// The field of `expr`, once a rule was shown a slot inside it.
    field: Option<FieldRef>,
}

impl TypedOperand {
    /// `expr` as an operand whose own operands are not looked into: it counts
    /// as one level.
    pub fn new(expr: Expr) -> Self {
        Self {
            expr,
            levels: 1,
            field: None,
        }
    }

    pub fn into_expr(self) -> Expr {
        self.expr
    }
}

/// The operands of one node that a rule sees as slots.
#[derive(Debug, Default)]
pub struct HeldOperands {
    held: Vec<(FieldRef, Expr)>,
    /// The levels of the deepest operand shown.
    levels: usize,
}

impl HeldOperands {
    /// `operand` as a rule sees it: the operand, or its slot.
    pub fn show(&mut self, operand: TypedOperand, schema: &dyn ExprSchema) -> Expr {
        let TypedOperand {
            expr,
            levels,
            field,
        } = operand;
        self.levels = self.levels.max(levels);
        let takes_a_slot = match &expr {
            Expr::BinaryExpr(_)
            | Expr::Cast(_)
            | Expr::TryCast(_)
            | Expr::Case(_)
            | Expr::Negative(_)
            | Expr::Not(_)
            | Expr::IsNull(_)
            | Expr::IsNotNull(_)
            | Expr::IsTrue(_)
            | Expr::IsNotTrue(_)
            | Expr::IsFalse(_)
            | Expr::IsNotFalse(_)
            | Expr::IsUnknown(_)
            | Expr::IsNotUnknown(_) => true,
            Expr::ScalarFunction(ScalarFunction { args, .. }) => {
                args.len() <= SLOT_CALL_ARGUMENTS
            }
            _ => false,
        };
        if levels <= SHOWN_LEVELS || !takes_a_slot {
            return expr;
        }
        // What cannot be typed is shown whole, so that a rule refuses it with
        // its own error.
        let field = field.or_else(|| expr.to_field(schema).ok().map(|(_, field)| field));
        match field {
            // The fields of a row are read from the row that is written.
            Some(field) if !matches!(field.data_type(), DataType::Struct(_)) => {
                let slot = Arc::new(field.as_ref().clone().with_name(OPERAND_SLOT_NAME));
                self.held.push((Arc::clone(&slot), expr));
                Expr::QuantifiedOperand(slot)
            }
            _ => expr,
        }
    }

    /// Whether every operand was shown as it is.
    pub fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// What a rule made of the operands shown to it, as the operand of the
    /// node above.
    pub fn finish(mut self, expr: Expr, schema: &dyn ExprSchema) -> Result<TypedOperand> {
        let field = if self.held.is_empty() {
            None
        } else {
            expr.to_field(schema).ok().map(|(_, field)| field)
        };
        Ok(TypedOperand {
            expr: self.put_back(expr)?,
            levels: self.levels + 1,
            field,
        })
    }

    /// `expr` with each slot replaced by the operand it stands for. A rule
    /// may read an operand more than once or drop it.
    pub fn put_back(&mut self, expr: Expr) -> Result<Expr> {
        if self.held.is_empty() {
            return Ok(expr);
        }
        let mut reads = vec![0_usize; self.held.len()];
        expr.apply(|node| {
            if let Some(operand) = self.slot_of(node) {
                reads[operand] += 1;
            }
            Ok(TreeNodeRecursion::Continue)
        })?;
        expr.transform_down(|node| {
            let Some(operand) = self.slot_of(&node) else {
                return Ok(Transformed::no(node));
            };
            reads[operand] -= 1;
            let held = &mut self.held[operand].1;
            let value = if reads[operand] == 0 {
                std::mem::replace(held, Expr::Literal(ScalarValue::Null, None))
            } else {
                held.clone()
            };
            Ok(Transformed::new(value, true, TreeNodeRecursion::Jump))
        })
        .data()
    }

    fn slot_of(&self, node: &Expr) -> Option<usize> {
        let Expr::QuantifiedOperand(slot) = node else {
            return None;
        };
        self.held.iter().position(|(held, _)| Arc::ptr_eq(held, slot))
    }
}

/// The name of an operand's slot, for one that shows up in a plan in error.
const OPERAND_SLOT_NAME: &str = "operand";

/// Rewrite `expr` bottom-up as [`TreeNode::transform_up`] does, for a `rule`
/// that asks for the types of a node's operands: it is shown a deep operand
/// by its type. `rule` is called for every node, whatever recursion it asks
/// for.
pub fn transform_up_by_type<F>(
    expr: Expr,
    schema: &dyn ExprSchema,
    rule: &mut F,
) -> Result<Transformed<Expr>>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>>,
{
    let (operand, transformed) = rewrite_operand(expr, schema, rule)?;
    Ok(Transformed::new_transformed(operand.expr, transformed))
}

fn rewrite_operand<F>(
    expr: Expr,
    schema: &dyn ExprSchema,
    rule: &mut F,
) -> Result<(TypedOperand, bool)>
where
    F: FnMut(Expr) -> Result<Transformed<Expr>>,
{
    check_descent()?;
    let mut operands = HeldOperands::default();
    let node = expr.map_children(|child| {
        let (child, transformed) = rewrite_operand(child, schema, rule)?;
        Ok(Transformed::new_transformed(
            operands.show(child, schema),
            transformed,
        ))
    })?;
    let ruled = rule(node.data)?;
    Ok((
        operands.finish(ruled.data, schema)?,
        node.transformed || ruled.transformed,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{BinaryExpr, Operator, cast, col, lit};
    use arrow::datatypes::Field;
    use datafusion_common::DFSchema;

    fn schema() -> DFSchema {
        DFSchema::from_unqualified_fields(
            vec![Field::new("k", DataType::Int32, true)].into(),
            Default::default(),
        )
        .unwrap()
    }

    fn sum(terms: usize) -> Expr {
        (1..terms).fold(col("k"), |sum, _| sum + col("k"))
    }

    /// Reads the type of a sum's left operand, and casts the right one to it.
    fn cast_right_to_left(schema: &DFSchema, node: Expr) -> Result<Transformed<Expr>> {
        let Expr::BinaryExpr(BinaryExpr { left, op, right }) = node else {
            return Ok(Transformed::no(node));
        };
        let left_type = left.get_type(schema)?;
        Ok(Transformed::yes(Expr::BinaryExpr(BinaryExpr::new(
            left,
            op,
            Box::new(cast(*right, left_type)),
        ))))
    }

    #[test]
    fn a_rule_makes_the_same_of_a_chain_of_any_length() {
        let schema = schema();
        for terms in [2, SHOWN_LEVELS, SHOWN_LEVELS + 1, 3 * SHOWN_LEVELS] {
            let mut rule = |node| cast_right_to_left(&schema, node);
            let by_type = transform_up_by_type(sum(terms), &schema, &mut rule).unwrap();
            let plain = sum(terms)
                .transform_up(|node| cast_right_to_left(&schema, node))
                .unwrap();
            assert!(by_type.transformed);
            assert_eq!(by_type.data, plain.data);
        }
        let mut idle = |node| Ok(Transformed::no(node));
        let kept = transform_up_by_type(sum(3 * SHOWN_LEVELS), &schema, &mut idle).unwrap();
        assert!(!kept.transformed);
        assert_eq!(kept.data, sum(3 * SHOWN_LEVELS));
    }

    #[test]
    fn a_rule_is_shown_no_more_levels_than_it_may_walk() {
        let schema = schema();
        let mut deepest = 0;
        let mut rule = |node: Expr| {
            let mut nodes = 0;
            node.apply(|_| {
                nodes += 1;
                Ok(TreeNodeRecursion::Continue)
            })?;
            deepest = deepest.max(nodes);
            Ok(Transformed::no(node))
        };
        transform_up_by_type(sum(3 * SHOWN_LEVELS), &schema, &mut rule).unwrap();
        assert!(deepest <= 2 * SHOWN_LEVELS + 2, "shown {deepest} nodes");
    }

    #[test]
    fn an_operand_read_twice_is_put_in_both_places() {
        let schema = schema();
        let deep = sum(100);
        let mut operands = HeldOperands::default();
        let shown = operands.show(
            TypedOperand {
                expr: deep.clone(),
                levels: 100,
                field: None,
            },
            &schema,
        );
        assert!(matches!(shown, Expr::QuantifiedOperand(_)));
        let twice = Expr::BinaryExpr(BinaryExpr::new(
            Box::new(shown.clone()),
            Operator::Multiply,
            Box::new(shown + lit(1)),
        ));
        let finished = operands.finish(twice, &schema).unwrap();
        assert_eq!(finished.levels, 101);
        assert_eq!(
            finished.field.as_ref().unwrap().data_type(),
            &finished.expr.get_type(&schema).unwrap()
        );
        assert_eq!(finished.into_expr(), deep.clone() * (deep + lit(1)));
    }
}
