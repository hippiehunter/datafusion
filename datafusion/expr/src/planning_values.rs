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

//! The values a statement is planned with, and the record of which of them
//! the planning read.
//!
//! A plan built while parameter values are present can depend on some of
//! them: a LIMIT count folded to a constant, a function's result type chosen
//! by a constant argument, an index range resolved to constants. Such a plan
//! is correct only for executions whose values agree with the ones it was
//! built from, so a cache that keeps it must key it by those values.
//! [`PlanningValues`] holds one planning's values and records every value it
//! hands out; the recorded set ([`ValueReads`]) is the plan's value
//! dependence. A placeholder that stands for one of the values while its
//! statement is planned carries a [`BoundValue`], and
//! [`Expr::constant`](crate::Expr::constant) is the way planning code reaches
//! it.
//!
//! One [`PlanningValues`] is shared, behind an [`Arc`], by every placeholder
//! bound to it and by every component of the planning that reads values, so
//! the record is thread-safe: reads from any thread land in the same set.

use std::fmt;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use datafusion_common::{Result, ScalarValue, internal_err};

/// How many zero-based ordinals a [`ValueReads`] holds as bits of one word:
/// `0..INLINE_READ_ORDINALS`. Any other ordinal is kept in a list.
pub const INLINE_READ_ORDINALS: usize = 31;

/// One planning's values, by zero-based ordinal, with the record of which of
/// them the planning read.
///
/// The values are reachable only through methods that either record the read
/// ([`Self::value`], [`Self::record_read`]) or state, by their contract, why
/// the read leaves every value's plan the same ([`Self::values_unrecorded`]).
pub struct PlanningValues {
    values: Arc<[ScalarValue]>,
    /// Bit `n` set: ordinal `n` (below [`INLINE_READ_ORDINALS`]) was read.
    inline_reads: AtomicU32,
    /// The ordinals from [`INLINE_READ_ORDINALS`] on that were read,
    /// ascending and distinct.
    spilled_reads: Mutex<Vec<usize>>,
}

impl PlanningValues {
    /// `values` with an empty record of reads.
    pub fn new(values: Arc<[ScalarValue]>) -> Self {
        Self {
            values,
            inline_reads: AtomicU32::new(0),
            spilled_reads: Mutex::new(Vec::new()),
        }
    }

    /// How many values the planning has.
    pub fn len(&self) -> usize {
        self.values.len()
    }

    /// Whether the planning has no values.
    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The value of zero-based `ordinal`, recorded as read. Whatever the
    /// caller derives from the value becomes part of the plan, which is then
    /// valid only for this value. An ordinal the planning has no value for
    /// records nothing.
    pub fn value(&self, ordinal: usize) -> Option<&ScalarValue> {
        let value = self.values.get(ordinal)?;
        self.record(ordinal);
        Some(value)
    }

    /// Records zero-based `ordinal` as read without handing out its value,
    /// for a caller that substitutes values wholesale after recording each
    /// one it substitutes. An ordinal the planning has no value for records
    /// nothing.
    pub fn record_read(&self, ordinal: usize) {
        if ordinal < self.values.len() {
            self.record(ordinal);
        }
    }

    /// Every value, unrecorded. The caller's contract must make the read
    /// irrelevant to which values the plan is valid for: ranking
    /// alternatives that are each correct for every value (cost and
    /// cardinality), reading a value's carrier type that the cache already
    /// keys, or checking a value that execution reads again from its own
    /// parameters. Never use it to decide what a plan computes.
    pub fn values_unrecorded(&self) -> &[ScalarValue] {
        &self.values
    }

    /// The ordinals read so far.
    pub fn reads(&self) -> ValueReads {
        ValueReads {
            inline: self.inline_reads.load(Ordering::Acquire),
            spilled: self.spilled().clone(),
        }
    }

    fn record(&self, ordinal: usize) {
        if ordinal < INLINE_READ_ORDINALS {
            self.inline_reads.fetch_or(1 << ordinal, Ordering::AcqRel);
            return;
        }
        let mut spilled = self.spilled();
        if let Err(position) = spilled.binary_search(&ordinal) {
            spilled.insert(position, ordinal);
        }
    }

    /// The spilled reads. Every update of the list is one insert into a
    /// sorted vector, so a panic elsewhere while the lock was held cannot
    /// have left it inconsistent; a poisoned lock is taken as it is.
    fn spilled(&self) -> MutexGuard<'_, Vec<usize>> {
        self.spilled_reads
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for PlanningValues {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PlanningValues")
            .field("count", &self.values.len())
            .field("read", &self.reads())
            .finish()
    }
}

/// The zero-based ordinals a planning read: those below
/// [`INLINE_READ_ORDINALS`] as the bits of one word, the rest as an ascending
/// list.
#[derive(Clone, Default, PartialEq, Eq, Hash)]
pub struct ValueReads {
    inline: u32,
    spilled: Vec<usize>,
}

impl ValueReads {
    /// The ordinals below [`INLINE_READ_ORDINALS`] that were read: bit `n`
    /// for ordinal `n`.
    pub fn inline_bits(&self) -> u32 {
        self.inline
    }

    /// The ordinals from [`INLINE_READ_ORDINALS`] on that were read,
    /// ascending and distinct.
    pub fn spilled(&self) -> &[usize] {
        &self.spilled
    }

    /// Whether nothing was read.
    pub fn is_empty(&self) -> bool {
        self.inline == 0 && self.spilled.is_empty()
    }

    /// Whether zero-based `ordinal` was read.
    pub fn contains(&self, ordinal: usize) -> bool {
        if ordinal < INLINE_READ_ORDINALS {
            return (self.inline >> ordinal) & 1 == 1;
        }
        self.spilled.binary_search(&ordinal).is_ok()
    }

    /// Every ordinal read, ascending.
    pub fn ordinals(&self) -> impl Iterator<Item = usize> + '_ {
        let inline = self.inline;
        (0..INLINE_READ_ORDINALS)
            .filter(move |ordinal| (inline >> ordinal) & 1 == 1)
            .chain(self.spilled.iter().copied())
    }
}

impl fmt::Debug for ValueReads {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_set().entries(self.ordinals()).finish()
    }
}

/// The value a placeholder stands for while its statement is planned: one
/// ordinal of a planning's [`PlanningValues`].
///
/// The value is read only through [`Self::value`], which records the read.
/// A placeholder's bound value is not part of the placeholder's identity
/// (see [`Placeholder`](crate::expr::Placeholder)).
#[derive(Clone)]
pub struct BoundValue {
    values: Arc<PlanningValues>,
    ordinal: u32,
}

impl BoundValue {
    /// Zero-based `ordinal` of `values`.
    ///
    /// # Errors
    ///
    /// When `values` has no value at `ordinal`.
    pub fn new(values: Arc<PlanningValues>, ordinal: u32) -> Result<Self> {
        if ordinal as usize >= values.len() {
            return internal_err!(
                "bound value ordinal {ordinal} is past the planning's {} values",
                values.len()
            );
        }
        Ok(Self { values, ordinal })
    }

    /// The value, recorded as read by the planning that owns it.
    pub fn value(&self) -> &ScalarValue {
        let ordinal = self.ordinal as usize;
        self.values.record(ordinal);
        // `new` admitted only an ordinal the values hold.
        &self.values.values[ordinal]
    }

    /// The zero-based ordinal of the value in its planning's values.
    pub fn ordinal(&self) -> u32 {
        self.ordinal
    }

    /// The planning values the value belongs to.
    pub fn planning_values(&self) -> &Arc<PlanningValues> {
        &self.values
    }
}

impl fmt::Debug for BoundValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundValue")
            .field("ordinal", &self.ordinal)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::Placeholder;
    use crate::{Expr, col, lit};
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    use std::thread;

    fn planning_values(count: i64) -> Arc<PlanningValues> {
        Arc::new(PlanningValues::new(Arc::from(
            (0..count)
                .map(|value| ScalarValue::Int64(Some(value * 10)))
                .collect::<Vec<_>>(),
        )))
    }

    fn bound_placeholder(values: &Arc<PlanningValues>, ordinal: u32) -> Expr {
        Expr::Placeholder(Placeholder::new_bound(
            format!("${}", ordinal + 1),
            None,
            BoundValue::new(Arc::clone(values), ordinal).unwrap(),
        ))
    }

    fn hash_of(expr: &Expr) -> u64 {
        let mut hasher = DefaultHasher::new();
        expr.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn identity_ignores_the_bound_value() {
        let first = planning_values(3);
        let second = planning_values(3);
        let unbound = Expr::Placeholder(Placeholder::new_with_field("$2".into(), None));
        let bound_first = bound_placeholder(&first, 1);
        let bound_second = bound_placeholder(&second, 1);
        for bound in [&bound_first, &bound_second] {
            assert_eq!(bound, &unbound);
            assert_eq!(hash_of(bound), hash_of(&unbound));
            assert_eq!(bound.partial_cmp(&unbound), Some(std::cmp::Ordering::Equal));
            assert_eq!(bound.to_string(), unbound.to_string());
            assert_eq!(format!("{bound:?}"), format!("{unbound:?}"));
            assert_eq!(
                bound.schema_name().to_string(),
                unbound.schema_name().to_string()
            );
        }
        assert_eq!(
            col("a").eq(bound_first.clone()),
            col("a").eq(bound_second.clone())
        );
        // Comparing, hashing and printing read nothing.
        assert!(first.reads().is_empty());
        assert!(second.reads().is_empty());
        // A different id or field is still a different placeholder.
        assert_ne!(bound_first, bound_placeholder(&first, 2));
    }

    #[test]
    fn constant_records_the_read_of_a_bound_placeholder() {
        let values = planning_values(40);
        let read = bound_placeholder(&values, 2);
        let spilled = bound_placeholder(&values, 35);
        let unread = bound_placeholder(&values, 1);
        assert_eq!(read.constant(), Some(&ScalarValue::Int64(Some(20))));
        assert_eq!(spilled.constant(), Some(&ScalarValue::Int64(Some(350))));
        let reads = values.reads();
        assert_eq!(reads.ordinals().collect::<Vec<_>>(), vec![2, 35]);
        assert!(reads.contains(2));
        assert!(reads.contains(35));
        assert!(!reads.contains(1));
        assert_eq!(reads.inline_bits(), 1 << 2);
        assert_eq!(reads.spilled(), &[35]);
        // Holding, cloning, comparing and walking a bound placeholder is not
        // a read.
        let tree = col("a").eq(unread.clone()).and(unread.clone());
        assert_eq!(tree.clone(), tree);
        assert_eq!(tree.column_refs().len(), 1);
        let _ = tree.to_string();
        assert!(!values.reads().contains(1));
        assert_eq!(values.reads().ordinals().collect::<Vec<_>>(), vec![2, 35]);
    }

    #[test]
    fn constant_of_other_expressions() {
        assert_eq!(lit(5i64).constant(), Some(&ScalarValue::Int64(Some(5))));
        assert_eq!(col("a").constant(), None);
        let unbound = Expr::Placeholder(Placeholder::new_with_field("$1".into(), None));
        assert_eq!(unbound.constant(), None);
        let values = planning_values(1);
        assert_eq!(
            bound_placeholder(&values, 0).alias("x").constant(),
            None,
            "only the placeholder itself is a constant"
        );
        assert!(values.reads().is_empty());
    }

    #[test]
    fn value_and_record_read_record_only_ordinals_with_values() {
        let values = planning_values(3);
        assert_eq!(values.value(5), None);
        values.record_read(7);
        assert!(values.reads().is_empty());
        assert_eq!(values.values_unrecorded().len(), 3);
        assert!(values.reads().is_empty());
        values.record_read(0);
        assert_eq!(values.value(2), Some(&ScalarValue::Int64(Some(20))));
        assert_eq!(values.reads().ordinals().collect::<Vec<_>>(), vec![0, 2]);
        assert!(BoundValue::new(Arc::clone(&values), 3).is_err());
    }

    #[test]
    fn concurrent_reads_record_every_ordinal() {
        let values = planning_values(512);
        let placeholders = (0..512u32)
            .map(|ordinal| bound_placeholder(&values, ordinal))
            .collect::<Vec<_>>();
        // Each thread reads every eighth ordinal from its own start, so the
        // threads together read the even ordinals, inline and spilled, and
        // two pairs of threads read the same ordinals at once.
        thread::scope(|scope| {
            for start in [0usize, 2, 4, 6, 0, 2] {
                let placeholders = &placeholders;
                scope.spawn(move || {
                    for placeholder in placeholders.iter().skip(start).step_by(8) {
                        assert!(placeholder.constant().is_some());
                    }
                });
            }
        });
        let reads = values.reads();
        assert_eq!(
            reads.ordinals().collect::<Vec<_>>(),
            (0..512).step_by(2).collect::<Vec<_>>()
        );
        assert!((1..512).step_by(2).all(|ordinal| !reads.contains(ordinal)));
    }
}
