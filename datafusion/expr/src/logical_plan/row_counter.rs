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

//! The row counter of a query block: Oracle's ROWNUM.
//!
//! Oracle numbers the rows of a query block as they pass its WHERE clause.
//! The rows of the block's FROM clause arrive in order; for each one the
//! WHERE clause is evaluated with ROWNUM standing for the number the row
//! would take, one more than the number of rows admitted so far, and a row
//! the clause admits takes that number. The counter advances only for an
//! admitted row: `ROWNUM = 1` keeps one row, `ROWNUM > 1` keeps none, and
//! `ROWNUM <= 2 OR c = 0` keeps the first two rows and then every row with
//! `c = 0`. Everything else the block does (grouping, DISTINCT, analytic
//! functions, ORDER BY) reads the numbered rows.
//!
//! [`RowCounter`] is that operator. Its output is its input's columns and the
//! counter column. Its predicate is the part of the WHERE clause that reads
//! the counter; in it, the number a row would take is the counter variable
//! ([`RowCounter::counter_variable`]), an [`Expr::ScalarVariable`] typed as
//! the counter column, because the predicate decides the number before the
//! row has one. Its stop condition holds the conjuncts of that predicate
//! that read no column of the row: once one of them is not true for the
//! number the next row would take, no later row can be admitted (the number
//! only changes when a row is admitted), so the counter ends its input
//! there.
//!
//! The counter numbers its input in the order the input delivers it, so no
//! predicate moves below it and no limit moves through it.
//!
//! A query block correlated with an enclosing query is evaluated once for
//! each enclosing row, and its numbering restarts for each one (astrm
//! ora/LANE_A/05 R8-R11, 08 B1-B20). Decorrelation evaluates such a block
//! once for every enclosing row together, joined with the correlation values
//! each row reads; the counter then numbers the rows of each correlation
//! value apart: its partition keys ([`RowCounter::partition_by`]) are those
//! values, its input arrives grouped by them, and the count, and with it the
//! stop condition, starts again wherever they change. A counter without
//! partition keys reads its whole input as one stream.

use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use arrow::datatypes::FieldRef;
use datafusion_common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion_common::{
    Column, DFSchema, DFSchemaRef, DataFusionError, Result, internal_err, plan_err,
};

use crate::expr::{AllExpr, AnyExpr, QuantifiedSource};
use crate::logical_plan::{Extension, LogicalPlan, UserDefinedLogicalNodeCore};
use crate::utils::{conjunction, split_conjunction};
use crate::Expr;

/// The row counter of a query block (Oracle's COUNT operator). See the
/// module documentation.
#[derive(Debug, Clone)]
pub struct RowCounter {
    input: LogicalPlan,
    /// The values whose rows are numbered apart, each run of input rows
    /// sharing them from 1 (none: the input is one run).
    partition_by: Vec<Expr>,
    /// The conjuncts of the block's WHERE clause that read the counter and
    /// are not in [`Self::stop`]. A row is admitted when this and the stop
    /// condition are both true for it.
    predicate: Option<Expr>,
    /// The conjuncts that read no column of the row.
    stop: Option<Expr>,
    /// The input's fields, then the counter column.
    schema: DFSchemaRef,
}

impl PartialEq for RowCounter {
    fn eq(&self, other: &Self) -> bool {
        self.input == other.input
            && self.partition_by == other.partition_by
            && self.predicate == other.predicate
            && self.stop == other.stop
            && self.schema == other.schema
    }
}

impl Eq for RowCounter {}

impl Hash for RowCounter {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.input.hash(state);
        self.partition_by.hash(state);
        self.predicate.hash(state);
        self.stop.hash(state);
        self.schema.hash(state);
    }
}

impl PartialOrd for RowCounter {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self.input.partial_cmp(&other.input) {
            Some(Ordering::Equal) => {}
            unequal => return unequal,
        }
        match self.partition_by.partial_cmp(&other.partition_by) {
            Some(Ordering::Equal) => {}
            unequal => return unequal,
        }
        match self.predicate.partial_cmp(&other.predicate) {
            Some(Ordering::Equal) => {}
            unequal => return unequal,
        }
        match self.stop.partial_cmp(&other.stop) {
            // Two counters over the same input with the same conditions
            // number alike; their schemas differ only if their counter
            // columns do, which ordering does not tell apart.
            Some(Ordering::Equal) if self.schema != other.schema => None,
            ordering => ordering,
        }
    }
}

impl RowCounter {
    /// The extension node's name.
    pub const NAME: &'static str = "RowCounter";

    /// A counter over `input` whose counter column is `counter`, admitting
    /// the rows `predicate` is true for (every row when `None`). The
    /// predicate reads the number a row would take as
    /// [`Self::counter_variable`] of `counter`.
    pub fn try_new(
        input: LogicalPlan,
        counter: FieldRef,
        predicate: Option<Expr>,
    ) -> Result<Self> {
        Self::try_new_partitioned(input, counter, Vec::new(), predicate, None)
    }

    /// A counter over `input` whose counter column is `counter`, numbering
    /// the rows of each value of `partition_by` apart, with the conditions
    /// `predicate` and `stop` (see [`Self::predicate`], [`Self::stop`]).
    pub fn try_new_partitioned(
        input: LogicalPlan,
        counter: FieldRef,
        partition_by: Vec<Expr>,
        predicate: Option<Expr>,
        stop: Option<Expr>,
    ) -> Result<Self> {
        let schema = Self::output_schema(&input, counter)?;
        Self::try_new_with_schema(input, partition_by, predicate, stop, schema)
    }

    /// A counter whose output schema is already known: `schema` must be
    /// `input`'s fields followed by the unqualified counter column.
    pub fn try_new_with_schema(
        input: LogicalPlan,
        partition_by: Vec<Expr>,
        predicate: Option<Expr>,
        stop: Option<Expr>,
        schema: DFSchemaRef,
    ) -> Result<Self> {
        let width = input.schema().fields().len();
        if schema.fields().len() != width + 1 {
            return internal_err!(
                "a row counter over {width} columns has {} output columns",
                schema.fields().len()
            );
        }
        if schema.qualified_field(width).0.is_some() {
            return internal_err!("the counter column of a row counter is qualified");
        }
        for index in 0..width {
            if schema.qualified_field(index) != input.schema().qualified_field(index) {
                return internal_err!(
                    "column {index} of a row counter is not its input's column"
                );
            }
        }
        let counter = Arc::clone(schema.field(width));
        for condition in predicate.iter().chain(&stop) {
            if reads_counter_column(condition, &counter) {
                return plan_err!(
                    "the condition of a row counter reads its own counter column {}",
                    counter.name()
                );
            }
        }
        // A partition key is a value of the row before it is numbered.
        for key in &partition_by {
            if reads_counter_column(key, &counter)
                || key.exists(|node| Ok(Self::is_counter_variable(node, &counter)))?
            {
                return plan_err!(
                    "the partition key {key} of a row counter reads its counter {}",
                    counter.name()
                );
            }
        }
        Ok(Self {
            input,
            partition_by,
            predicate,
            stop,
            schema,
        })
    }

    /// `input`'s fields followed by the unqualified `counter`, keeping the
    /// functional dependencies `input` states.
    fn output_schema(input: &LogicalPlan, counter: FieldRef) -> Result<DFSchemaRef> {
        let counter_schema = DFSchema::from_unqualified_fields(
            vec![counter].into(),
            Default::default(),
        )?;
        let joined = input.schema().join(&counter_schema)?;
        let joined = joined
            .with_functional_dependencies(input.schema().functional_dependencies().clone())?;
        Ok(Arc::new(joined))
    }

    /// The counted rows.
    pub fn input(&self) -> &LogicalPlan {
        &self.input
    }

    /// The values whose rows are numbered apart: the counter reads its input
    /// grouped by them and starts again from 1 at each new value. Empty for a
    /// counter whose input is one run.
    pub fn partition_by(&self) -> &[Expr] {
        &self.partition_by
    }

    /// The conditions on a row that read the row's columns.
    pub fn predicate(&self) -> Option<&Expr> {
        self.predicate.as_ref()
    }

    /// The conditions on a row that read none of its columns. In a counter
    /// with partition keys they read the keys' values at most, and once one
    /// is not true no later row of the same values is admitted.
    pub fn stop(&self) -> Option<&Expr> {
        self.stop.as_ref()
    }

    /// The counter column, the last output column.
    pub fn counter_field(&self) -> &FieldRef {
        self.schema.field(self.schema.fields().len() - 1)
    }

    /// The number the row being decided would take, as the conditions of a
    /// counter whose counter column is `counter` read it.
    pub fn counter_variable(counter: &FieldRef) -> Expr {
        Expr::ScalarVariable(Arc::clone(counter), vec![counter.name().clone()])
    }

    /// Whether `expr` is the counter variable of `counter`.
    pub fn is_counter_variable(expr: &Expr, counter: &FieldRef) -> bool {
        matches!(expr, Expr::ScalarVariable(field, names)
            if field == counter && names.len() == 1 && &names[0] == counter.name())
    }

    /// Every condition on a row, the stop condition first.
    pub fn condition(&self) -> Option<Expr> {
        conjunction(self.stop.iter().chain(&self.predicate).cloned())
    }

    /// The counter whose stop condition is the conjuncts of its conditions
    /// that read no column of the row, no subquery and no volatile function,
    /// and whose predicate is the others.
    pub fn with_stop_split(self) -> Result<Self> {
        let (predicate, stop) = Self::split_condition(self.condition());
        Self::try_new_with_schema(self.input, self.partition_by, predicate, stop, self.schema)
    }

    /// `condition` as `(predicate, stop)`: the stop condition is the
    /// conjuncts that read no column of the row and evaluate the same each
    /// time for the same number: no column, no subquery, and no volatile
    /// function.
    fn split_condition(condition: Option<Expr>) -> (Option<Expr>, Option<Expr>) {
        let Some(condition) = condition else {
            return (None, None);
        };
        let (stop, predicate): (Vec<&Expr>, Vec<&Expr>) = split_conjunction(&condition)
            .into_iter()
            .partition(|conjunct| Self::reads_no_row(conjunct));
        (
            conjunction(predicate.into_iter().cloned()),
            conjunction(stop.into_iter().cloned()),
        )
    }

    /// Whether `expr` evaluates the same for every row of the counter's
    /// input under the same counter value.
    fn reads_no_row(expr: &Expr) -> bool {
        let mut reads_row = false;
        let walked = expr.apply(|node| {
            if matches!(
                node,
                Expr::Column(_)
                    | Expr::ScalarSubquery(_)
                    | Expr::Exists(_)
                    | Expr::InSubquery(_)
                    | Expr::AnyExpr(AnyExpr {
                        source: QuantifiedSource::Subquery(_),
                        ..
                    })
                    | Expr::AllExpr(AllExpr {
                        source: QuantifiedSource::Subquery(_),
                        ..
                    })
            ) || node.is_volatile_node()
            {
                reads_row = true;
                return Ok(TreeNodeRecursion::Stop);
            }
            Ok(TreeNodeRecursion::Continue)
        });
        walked.is_ok() && !reads_row
    }

    /// This counter as a plan node.
    pub fn into_plan(self) -> LogicalPlan {
        LogicalPlan::Extension(Extension {
            node: Arc::new(self),
        })
    }

    /// The counter `plan` is, if it is one.
    pub fn of(plan: &LogicalPlan) -> Option<&RowCounter> {
        match plan {
            LogicalPlan::Extension(extension) => {
                extension.node.as_any().downcast_ref::<RowCounter>()
            }
            _ => None,
        }
    }
}

/// Whether `condition` reads `counter` as a column, which a condition of the
/// counter that produces the column cannot: it reads the counter variable.
fn reads_counter_column(condition: &Expr, counter: &FieldRef) -> bool {
    condition
        .exists(|node| {
            Ok(matches!(node, Expr::Column(column)
                if column.relation.is_none() && &column.name == counter.name()))
        })
        .unwrap_or(true)
}

impl UserDefinedLogicalNodeCore for RowCounter {
    fn name(&self) -> &str {
        Self::NAME
    }

    fn inputs(&self) -> Vec<&LogicalPlan> {
        vec![&self.input]
    }

    fn schema(&self) -> &DFSchemaRef {
        &self.schema
    }

    fn expressions(&self) -> Vec<Expr> {
        self.partition_by
            .iter()
            .chain(&self.predicate)
            .chain(&self.stop)
            .cloned()
            .collect()
    }

    // A predicate above the counter reads numbered rows: below it, it would
    // change which rows are numbered.
    fn blocks_predicate_push_down(&self) -> bool {
        true
    }

    fn fmt_for_explain(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "RowCounter: {}", self.counter_field().name())?;
        if !self.partition_by.is_empty() {
            let keys: Vec<String> = self.partition_by.iter().map(ToString::to_string).collect();
            write!(f, ", partition_by=[{}]", keys.join(", "))?;
        }
        if let Some(predicate) = &self.predicate {
            write!(f, ", predicate={predicate}")?;
        }
        if let Some(stop) = &self.stop {
            write!(f, ", stop={stop}")?;
        }
        Ok(())
    }

    fn with_exprs_and_inputs(
        &self,
        exprs: Vec<Expr>,
        inputs: Vec<LogicalPlan>,
    ) -> Result<Self> {
        let [input] = <[LogicalPlan; 1]>::try_from(inputs).map_err(|inputs| {
            DataFusionError::Internal(format!(
                "RowCounter rebuilt with {} inputs, expected 1",
                inputs.len()
            ))
        })?;
        let expected = self.partition_by.len()
            + usize::from(self.predicate.is_some())
            + usize::from(self.stop.is_some());
        if exprs.len() != expected {
            return internal_err!(
                "RowCounter rebuilt with {} expressions, expected {expected}",
                exprs.len()
            );
        }
        // The counter numbers the rows of one evaluation of its query block,
        // or of each value of its partition keys. An input that gains
        // columns is the counter's rows joined with other rows (a correlated
        // block's outer rows pushed beneath it), whose numbering would run
        // across the evaluations instead of restarting for each: only
        // decorrelation, which adds the correlation to the partition keys
        // ([`RowCounter::try_new_partitioned`]), widens the input.
        let current = self.input.schema();
        if let Some((qualifier, field)) = input
            .schema()
            .iter()
            .find(|qualified| !current.has_column(&Column::from(*qualified)))
        {
            return plan_err!(
                "a row counter's input cannot gain the column {}{}: its rows are numbered as one evaluation of its query block",
                qualifier.map(|qualifier| format!("{qualifier}.")).unwrap_or_default(),
                field.name()
            );
        }
        let mut exprs = exprs.into_iter();
        let partition_by = exprs.by_ref().take(self.partition_by.len()).collect();
        let predicate = self.predicate.as_ref().and_then(|_| exprs.next());
        let stop = self.stop.as_ref().and_then(|_| exprs.next());
        let schema = Self::output_schema(&input, Arc::clone(self.counter_field()))?;
        Self::try_new_with_schema(input, partition_by, predicate, stop, schema)
    }

    fn necessary_children_exprs(&self, output_columns: &[usize]) -> Option<Vec<Vec<usize>>> {
        let input_schema = self.input.schema();
        let width = input_schema.fields().len();
        let mut needed: BTreeSet<usize> = output_columns
            .iter()
            .copied()
            .filter(|index| *index < width)
            .collect();
        for condition in self.expressions() {
            for column in condition.column_refs() {
                needed.insert(input_schema.index_of_column(column).ok()?);
            }
        }
        Some(vec![needed.into_iter().collect()])
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::datatypes::{DataType, Field, FieldRef, Schema};
    use datafusion_common::Result;

    use super::RowCounter;
    use crate::logical_plan::builder::table_scan;
    use crate::logical_plan::{LogicalPlan, UserDefinedLogicalNodeCore};
    use crate::{Expr, LogicalPlanBuilder, col, lit};

    fn rows() -> Result<LogicalPlan> {
        table_scan(
            Some("t"),
            &Schema::new(vec![
                Field::new("k", DataType::Int64, true),
                Field::new("v", DataType::Int64, true),
            ]),
            None,
        )?
        .build()
    }

    fn counter() -> FieldRef {
        Arc::new(Field::new("ROWNUM", DataType::Int64, false))
    }

    fn rownum() -> Expr {
        RowCounter::counter_variable(&counter())
    }

    fn partitioned() -> Result<RowCounter> {
        RowCounter::try_new_partitioned(
            rows()?,
            counter(),
            vec![col("t.k")],
            Some(rownum().lt_eq(lit(2_i64)).or(col("t.v").eq(lit(0_i64)))),
            None,
        )
    }

    #[test]
    fn partition_keys_survive_a_rebuild_and_the_stop_split() -> Result<()> {
        let node = partitioned()?;
        assert_eq!(node.partition_by(), &[col("t.k")]);
        let rebuilt = node.with_exprs_and_inputs(node.expressions(), vec![rows()?])?;
        assert_eq!(rebuilt, node);

        let bounded = RowCounter::try_new_partitioned(
            rows()?,
            counter(),
            vec![col("t.k")],
            Some(rownum().lt_eq(lit(2_i64)).and(col("t.v").gt(lit(0_i64)))),
            None,
        )?
        .with_stop_split()?;
        assert_eq!(bounded.partition_by(), &[col("t.k")]);
        assert_eq!(bounded.stop(), Some(&rownum().lt_eq(lit(2_i64))));
        let rebuilt = bounded.with_exprs_and_inputs(bounded.expressions(), vec![rows()?])?;
        assert_eq!(rebuilt, bounded);
        assert_ne!(rebuilt, partitioned()?);
        Ok(())
    }

    #[test]
    fn partition_keys_are_displayed_and_read_from_the_input() -> Result<()> {
        let node = partitioned()?;
        let shown = format!("{}", node.clone().into_plan().display());
        assert!(shown.contains("partition_by=[t.k]"), "{shown}");
        // The key is read even where no output column needs it.
        assert_eq!(node.necessary_children_exprs(&[]), Some(vec![vec![0, 1]]));
        let unread = RowCounter::try_new_partitioned(rows()?, counter(), vec![col("t.k")], None, None)?;
        assert_eq!(unread.necessary_children_exprs(&[]), Some(vec![vec![0]]));
        Ok(())
    }

    #[test]
    fn a_partition_key_cannot_read_the_counter() -> Result<()> {
        let refused =
            RowCounter::try_new_partitioned(rows()?, counter(), vec![rownum()], None, None)
                .expect_err("a key reading the number");
        assert!(refused.to_string().contains("partition key"), "{refused}");
        Ok(())
    }

    #[test]
    fn an_input_that_gains_a_column_is_refused() -> Result<()> {
        let node = partitioned()?;
        let widened = LogicalPlanBuilder::from(rows()?)
            .project(vec![col("t.k"), col("t.v"), lit(1_i64).alias("extra")])?
            .build()?;
        let refused = node
            .with_exprs_and_inputs(node.expressions(), vec![widened])
            .expect_err("an input with another column");
        assert!(refused.to_string().contains("cannot gain the column extra"), "{refused}");
        Ok(())
    }
}
