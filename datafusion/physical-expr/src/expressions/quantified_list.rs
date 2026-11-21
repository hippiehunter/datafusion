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

//! Oracle's quantified comparison with an expression list,
//! `operand op ANY | ALL (e1, ..., en)`
//! ([`datafusion_expr::expr::QuantifiedSource::Comparisons`]).
//!
//! The operand is evaluated once per batch into an array. Each comparison is
//! the comparison of the operand with one element, written over
//! [`QuantifiedOperandExpr`], which reads that array: the list evaluates its
//! comparisons over its input batch with the operand appended as the last
//! column, and the operand expression reads the last column of the batch it
//! is evaluated over. A list nested in an element appends its own operand
//! after it, so each operand read finds the operand of the innermost list
//! whose comparisons it belongs to. A `CASE` that projects its input batch to
//! the columns it reads keeps every [`Column`](super::Column) of a list
//! inside it, and a list inside such a `CASE` appends its operand to the
//! projected batch.
//!
//! The comparisons are evaluated in the order written, each only over the
//! rows the ones before it left undecided (ANY is decided by a TRUE
//! comparison, ALL by a FALSE one), so a later comparison's error is not
//! raised for a decided row: `1 = ANY (1, 1/0)` is TRUE. An undecided row is
//! NULL when one of its comparisons was NULL, else FALSE for ANY and TRUE for
//! ALL.

use std::any::Any;
use std::fmt;
use std::hash::Hash;
use std::sync::Arc;

use crate::PhysicalExpr;

use arrow::array::{Array, BooleanArray};
use arrow::compute::filter_record_batch;
use arrow::datatypes::{DataType, Field, FieldRef, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use datafusion_common::{Result, cast::as_boolean_array, internal_err};
use datafusion_expr::{ColumnarValue, Operator};

/// The name of the column a quantified comparison list appends its operand
/// as while its comparisons are planned and evaluated, followed by the
/// nesting depth of the list.
pub const QUANTIFIED_OPERAND_COLUMN: &str = "__quantified_operand_";

/// A quantified comparison with an expression list.
#[derive(Debug, Eq)]
pub struct QuantifiedListExpr {
    operand: Arc<dyn PhysicalExpr>,
    op: Operator,
    any: bool,
    comparisons: Vec<Arc<dyn PhysicalExpr>>,
}

// Manually derive PartialEq and Hash to work around https://github.com/rust-lang/rust/issues/78808
impl PartialEq for QuantifiedListExpr {
    fn eq(&self, other: &Self) -> bool {
        self.operand.eq(&other.operand)
            && self.op == other.op
            && self.any == other.any
            && self.comparisons == other.comparisons
    }
}

impl Hash for QuantifiedListExpr {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.operand.hash(state);
        self.op.hash(state);
        self.any.hash(state);
        self.comparisons.hash(state);
    }
}

impl QuantifiedListExpr {
    /// The list comparing `operand` by `op` under ANY (`any`) or ALL, its
    /// comparisons written over [`QuantifiedOperandExpr`]. There is at least
    /// one comparison.
    pub fn try_new(
        operand: Arc<dyn PhysicalExpr>,
        op: Operator,
        any: bool,
        comparisons: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Self> {
        if comparisons.is_empty() {
            return internal_err!("a quantified comparison list has no comparison");
        }
        Ok(Self {
            operand,
            op,
            any,
            comparisons,
        })
    }

    /// The compared operand.
    pub fn operand(&self) -> &Arc<dyn PhysicalExpr> {
        &self.operand
    }

    /// The comparison operator the SQL wrote.
    pub fn op(&self) -> Operator {
        self.op
    }

    /// Whether the list is quantified by ANY (or SOME) rather than ALL.
    pub fn any(&self) -> bool {
        self.any
    }

    /// The comparisons, in the order written.
    pub fn comparisons(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.comparisons
    }

    fn quantifier(&self) -> &'static str {
        if self.any { "ANY" } else { "ALL" }
    }
}

impl fmt::Display for QuantifiedListExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{} {} {} (", self.operand, self.op, self.quantifier())?;
        for (index, comparison) in self.comparisons.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            write!(f, "{comparison}")?;
        }
        write!(f, ")")
    }
}

impl PhysicalExpr for QuantifiedListExpr {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(true)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let rows = batch.num_rows();
        let operand = self.operand.evaluate(batch)?.into_array(rows)?;
        let schema = batch.schema();
        let depth = schema
            .fields()
            .iter()
            .filter(|field| field.name().starts_with(QUANTIFIED_OPERAND_COLUMN))
            .count();
        let mut fields = schema.fields().iter().cloned().collect::<Vec<FieldRef>>();
        fields.push(Arc::new(Field::new(
            format!("{QUANTIFIED_OPERAND_COLUMN}{depth}"),
            operand.data_type().clone(),
            true,
        )));
        let mut columns = batch.columns().to_vec();
        columns.push(operand);
        let bound = RecordBatch::try_new_with_options(
            Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone())),
            columns,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?;

        // A row is decided once a comparison is TRUE (ANY) or FALSE (ALL);
        // `unknown` records a NULL comparison of a row still undecided.
        let mut decided = vec![false; rows];
        let mut unknown = vec![false; rows];
        let mut undecided = (0..rows).collect::<Vec<usize>>();
        for comparison in &self.comparisons {
            if undecided.is_empty() {
                break;
            }
            let input = if undecided.len() == rows {
                bound.clone()
            } else {
                let selection = decided
                    .iter()
                    .map(|decided| Some(!decided))
                    .collect::<BooleanArray>();
                filter_record_batch(&bound, &selection)?
            };
            let compared = comparison
                .evaluate(&input)?
                .into_array(input.num_rows())?;
            let compared = as_boolean_array(&compared)?;
            if compared.len() != undecided.len() {
                return internal_err!(
                    "a quantified comparison evaluated {} rows of {}",
                    compared.len(),
                    undecided.len()
                );
            }
            let mut still_undecided = Vec::with_capacity(undecided.len());
            for (position, row) in undecided.iter().copied().enumerate() {
                if compared.is_null(position) {
                    unknown[row] = true;
                    still_undecided.push(row);
                } else if compared.value(position) == self.any {
                    decided[row] = true;
                } else {
                    still_undecided.push(row);
                }
            }
            undecided = still_undecided;
        }
        let result = (0..rows)
            .map(|row| {
                if decided[row] {
                    Some(self.any)
                } else if unknown[row] {
                    None
                } else {
                    Some(!self.any)
                }
            })
            .collect::<BooleanArray>();
        Ok(ColumnarValue::Array(Arc::new(result)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        std::iter::once(&self.operand)
            .chain(self.comparisons.iter())
            .collect()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let mut children = children.into_iter();
        let Some(operand) = children.next() else {
            return internal_err!("a quantified comparison list lost its operand");
        };
        Ok(Arc::new(Self::try_new(
            operand,
            self.op,
            self.any,
            children.collect(),
        )?))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.operand.fmt_sql(f)?;
        write!(f, " {} {} (", self.op, self.quantifier())?;
        for (index, comparison) in self.comparisons.iter().enumerate() {
            if index > 0 {
                write!(f, ", ")?;
            }
            comparison.fmt_sql(f)?;
        }
        write!(f, ")")
    }
}

/// The operand of the innermost quantified comparison list whose comparison
/// is evaluated: the last column of the batch the comparison is evaluated
/// over ([`QuantifiedListExpr`]).
#[derive(Debug, PartialEq, Eq, Hash)]
pub struct QuantifiedOperandExpr {
    field: FieldRef,
}

impl QuantifiedOperandExpr {
    /// The operand read, typed as `field`.
    pub fn new(field: FieldRef) -> Self {
        Self { field }
    }
}

impl fmt::Display for QuantifiedOperandExpr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "quantified_operand")
    }
}

impl PhysicalExpr for QuantifiedOperandExpr {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(self.field.data_type().clone())
    }

    fn nullable(&self, _input_schema: &Schema) -> Result<bool> {
        Ok(self.field.is_nullable())
    }

    fn return_field(&self, _input_schema: &Schema) -> Result<FieldRef> {
        Ok(Arc::clone(&self.field))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let schema = batch.schema();
        match schema.fields().last() {
            Some(last) if last.name().starts_with(QUANTIFIED_OPERAND_COLUMN) => Ok(
                ColumnarValue::Array(Arc::clone(batch.column(batch.num_columns() - 1))),
            ),
            _ => internal_err!(
                "a quantified comparison operand is read outside the comparisons of its list"
            ),
        }
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![]
    }

    fn with_new_children(
        self: Arc<Self>,
        _children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        Ok(self)
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use arrow::array::{ArrayRef, Int64Array};
    use datafusion_common::{DFSchema, ScalarValue};
    use datafusion_expr::execution_props::ExecutionProps;
    use datafusion_expr::expr::{AllExpr, AnyExpr, QuantifiedSource};
    use datafusion_expr::{Case, Expr, col, lit};

    use crate::create_physical_expr;

    fn batch(a: Vec<Option<i64>>, b: Vec<Option<i64>>) -> RecordBatch {
        RecordBatch::try_from_iter(vec![
            ("a", Arc::new(Int64Array::from(a)) as ArrayRef),
            ("b", Arc::new(Int64Array::from(b)) as ArrayRef),
        ])
        .unwrap()
    }

    fn operand_field() -> FieldRef {
        Arc::new(Field::new("a", DataType::Int64, true))
    }

    /// `operand op ANY | ALL (elements)`, typed as the planner types it.
    fn list(operand: Expr, op: Operator, any: bool, elements: Vec<Expr>) -> Expr {
        let comparisons = elements
            .into_iter()
            .map(|element| {
                Expr::BinaryExpr(datafusion_expr::BinaryExpr::new(
                    Box::new(Expr::QuantifiedOperand(operand_field())),
                    op,
                    Box::new(element),
                ))
            })
            .collect();
        let source = QuantifiedSource::Comparisons(comparisons);
        if any {
            Expr::AnyExpr(AnyExpr::new(Box::new(operand), op, source))
        } else {
            Expr::AllExpr(AllExpr::new(Box::new(operand), op, source))
        }
    }

    fn evaluate(expr: &Expr, batch: &RecordBatch) -> Result<Vec<Option<bool>>> {
        let schema = DFSchema::try_from(batch.schema().as_ref().clone())?;
        let physical = create_physical_expr(expr, &schema, &ExecutionProps::new())?;
        let evaluated = physical.evaluate(batch)?.into_array(batch.num_rows())?;
        Ok(as_boolean_array(&evaluated)?.iter().collect())
    }

    fn null() -> Expr {
        Expr::Literal(ScalarValue::Int64(None), None)
    }

    #[test]
    fn any_and_all_are_three_valued() {
        let rows = batch(
            vec![Some(1), Some(2), Some(3), None],
            vec![Some(1), Some(3), None, Some(4)],
        );
        // a = ANY (b, 3)
        assert_eq!(
            evaluate(&list(col("a"), Operator::Eq, true, vec![col("b"), lit(3_i64)]), &rows)
                .unwrap(),
            vec![Some(true), Some(false), Some(true), None]
        );
        // a = ANY (b, NULL): a NULL comparison makes an undecided row NULL.
        assert_eq!(
            evaluate(&list(col("a"), Operator::Eq, true, vec![col("b"), null()]), &rows)
                .unwrap(),
            vec![Some(true), None, None, None]
        );
        // a > ALL (b, 0)
        assert_eq!(
            evaluate(&list(col("a"), Operator::Gt, false, vec![col("b"), lit(0_i64)]), &rows)
                .unwrap(),
            vec![Some(false), Some(false), None, None]
        );
        // a <> ALL (5): one element is still a list.
        assert_eq!(
            evaluate(&list(col("a"), Operator::NotEq, false, vec![lit(5_i64)]), &rows)
                .unwrap(),
            vec![Some(true), Some(true), Some(true), None]
        );
    }

    /// A comparison after a deciding one is not evaluated for that row, so
    /// its error is not raised there (W1F/05, W1Q/01 C8, C9).
    #[test]
    fn a_decided_row_does_not_evaluate_later_comparisons() {
        let rows = batch(vec![Some(1), Some(1)], vec![Some(0), Some(0)]);
        let divide = lit(1_i64) / col("b");
        assert_eq!(
            evaluate(&list(col("a"), Operator::Eq, true, vec![lit(1_i64), divide.clone()]), &rows)
                .unwrap(),
            vec![Some(true), Some(true)]
        );
        assert_eq!(
            evaluate(&list(col("a"), Operator::Eq, false, vec![lit(2_i64), divide.clone()]), &rows)
                .unwrap(),
            vec![Some(false), Some(false)]
        );
        let reached = batch(vec![Some(1), Some(2)], vec![Some(0), Some(0)]);
        assert!(
            evaluate(&list(col("a"), Operator::Eq, true, vec![lit(1_i64), divide]), &reached)
                .is_err()
        );
    }

    /// The operand is evaluated once per batch and read by every comparison,
    /// whatever it is.
    #[test]
    fn a_computed_operand_is_compared_with_every_element() {
        let rows = batch(vec![Some(1), Some(2), Some(5)], vec![Some(3), Some(3), Some(3)]);
        let sum = col("a") + col("b");
        assert_eq!(
            evaluate(&list(sum, Operator::Eq, true, vec![lit(4_i64), lit(5_i64)]), &rows)
                .unwrap(),
            vec![Some(true), Some(true), Some(false)]
        );
    }

    /// A list inside a `CASE`, which projects its batch to the columns it
    /// reads, and a list nested in an element of another (W1Q/01 C20, C21,
    /// C22).
    #[test]
    fn lists_evaluate_inside_case_and_inside_each_other() {
        let rows = batch(vec![Some(1), Some(5), None], vec![Some(9), Some(9), Some(9)]);
        let flagged = Expr::Case(Case::new(
            None,
            vec![(
                Box::new(list(col("a"), Operator::Eq, true, vec![lit(1_i64), lit(2_i64)])),
                Box::new(lit(true)),
            )],
            Some(Box::new(lit(false))),
        ));
        assert_eq!(
            evaluate(&flagged, &rows).unwrap(),
            vec![Some(true), Some(false), Some(false)]
        );
        // a = ANY (CASE WHEN b = ANY (4, 9) THEN 5 END, 1)
        let inner = Expr::Case(Case::new(
            None,
            vec![(
                Box::new(list(col("b"), Operator::Eq, true, vec![lit(4_i64), lit(9_i64)])),
                Box::new(lit(5_i64)),
            )],
            None,
        ));
        assert_eq!(
            evaluate(&list(col("a"), Operator::Eq, true, vec![inner, lit(1_i64)]), &rows)
                .unwrap(),
            vec![Some(true), Some(true), None]
        );
    }

    #[test]
    fn an_operand_read_outside_a_list_is_refused() {
        let rows = batch(vec![Some(1)], vec![Some(1)]);
        assert!(
            evaluate(&Expr::QuantifiedOperand(operand_field()).eq(lit(1_i64)), &rows).is_err()
        );
    }
}
