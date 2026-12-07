//! MutableAntichain — a frontier tracker that supports incremental updates.
//!
//! Unlike [`Antichain`], which is a simple
//! set of mutually incomparable elements, `MutableAntichain` tracks a **multiset**
//! of timestamps where each timestamp has an integer count (multiplicity). The
//! frontier is the set of minimal timestamps with positive total count.
//!
//! # Why multiplicity matters
//!
//! Multiple capabilities can exist at the same timestamp. For example, two operators
//! might both hold a capability at time 5. The frontier should only advance past
//! time 5 when BOTH capabilities are dropped. `MutableAntichain` tracks that time 5
//! has count 2, so dropping one capability (count → 1) doesn't remove it from the
//! frontier. Only when count reaches 0 does the timestamp leave the frontier.
//!
//! # Role in the progress tracking pipeline
//!
//! `MutableAntichain` is used in two key places:
//! 1. **Pointstamp tracking** (in `reachability::PortInformation`): tracks the direct
//!    capability counts at each port. Its frontier changes seed the propagation worklist.
//! 2. **Implication tracking** (also in `PortInformation`): tracks the propagated
//!    implications from all reachable upstream capabilities. Its frontier is what
//!    operators observe as their "input frontier".
//!
//! # Three-field design
//!
//! - `updates`: A [`ChangeBatch`] accumulating raw `(timestamp, ±count)` changes.
//!   This is the source of truth for multiplicity.
//! - `frontier`: The current minimal elements with positive count (cached for fast reads).
//! - `changes`: A [`ChangeBatch`] recording frontier deltas from the last `update_iter()`.
//!   Callers read these to know what changed (e.g., to seed the propagation worklist).

#[cfg(feature = "transport")]
use crate::communication::checked_budget::{BudgetClass, BudgetLease, CheckedBudget};
#[cfg(feature = "transport")]
use crate::communication::checked_tasks::CheckedFailure;
use crate::order::PartialOrder;
use crate::progress::change_batch::ChangeBatch;
use crate::progress::frontier::Antichain;

/// A frontier tracker that supports incremental updates with multiplicity.
///
/// See the [module documentation](self) for a full explanation of the three-field
/// design and why multiplicity tracking is needed.
///
/// Updates can both advance and retreat the frontier. The frontier is rebuilt
/// from scratch when a batch of updates potentially changes it, which is efficient
/// for batched use but may be expensive for single-element updates to large sets.
#[derive(Clone, Debug)]
pub struct MutableAntichain<T> {
    /// Accumulated (timestamp, count) updates — the source of truth for multiplicity.
    /// After compaction, each timestamp appears at most once with its net count.
    updates: ChangeBatch<T>,
    /// The current frontier: minimal elements from `updates` that have positive count.
    /// This is a cached derivation of `updates`, rebuilt when updates might change it.
    frontier: Vec<T>,
    /// Frontier delta from the last `update_iter()` call: `(timestamp, +1)` for
    /// elements added to the frontier, `(timestamp, -1)` for elements removed.
    /// Consumed by callers to react to frontier changes (e.g., seeding the worklist).
    changes: ChangeBatch<T>,
}

impl<T> MutableAntichain<T> {
    /// Creates a new empty `MutableAntichain`.
    pub fn new() -> Self {
        MutableAntichain {
            updates: ChangeBatch::new(),
            frontier: Vec::new(),
            changes: ChangeBatch::new(),
        }
    }

    /// Returns the current frontier as a slice.
    #[inline]
    pub fn frontier(&self) -> &[T] {
        &self.frontier
    }

    /// Returns the current frontier as an `Antichain`.
    pub fn frontier_antichain(&self) -> Antichain<T>
    where
        T: Clone + PartialOrder,
    {
        Antichain::from_elem_iter(self.frontier.iter().cloned())
    }

    /// Returns `true` if the frontier is empty (no timestamps with positive count).
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.frontier.is_empty()
    }

    /// Removes all updates and resets the frontier.
    pub fn clear(&mut self) {
        self.updates.clear();
        self.frontier.clear();
        self.changes.clear();
    }
}

impl<T: Clone + PartialOrder + Ord> MutableAntichain<T> {
    /// Creates a new `MutableAntichain` with a single element at count 1.
    pub fn from_elem(element: T) -> Self {
        let mut result = Self::new();
        result.update_iter(std::iter::once((element, 1)));
        result
    }

    /// Returns `true` if any frontier element is strictly less than `time`.
    #[inline]
    pub fn less_than(&self, time: &T) -> bool {
        self.frontier.iter().any(|f| f.less_than(time))
    }

    /// Returns `true` if any frontier element is less than or equal to `time`.
    #[inline]
    pub fn less_equal(&self, time: &T) -> bool {
        self.frontier.iter().any(|f| f.less_equal(time))
    }

    /// Applies a batch of `(timestamp, delta)` updates.
    ///
    /// Returns an iterator over the resulting changes to the frontier:
    /// `(timestamp, +1)` for elements added and `(timestamp, -1)` for elements removed.
    ///
    /// # Rebuild heuristic
    ///
    /// Rebuilding the frontier from scratch is O(n²) in the worst case. To avoid
    /// unnecessary rebuilds, we check each update against the current frontier:
    /// - **Positive delta** (adding counts): The frontier only changes if the new
    ///   timestamp is NOT dominated by any current frontier element (it might be
    ///   a new minimal element).
    /// - **Negative delta** (removing counts): The frontier only changes if the
    ///   timestamp IS a current frontier element (removing it might reveal new
    ///   minimal elements behind it).
    ///
    /// Once a rebuild is detected as necessary, we skip the check for remaining
    /// updates (they'll all be processed in the rebuild anyway).
    pub fn update_iter<I>(&mut self, updates: I) -> Vec<(T, i64)>
    where
        I: IntoIterator<Item = (T, i64)>,
    {
        let mut rebuild_required = false;

        for (time, delta) in updates {
            if !rebuild_required {
                let dominated_by_frontier = self.frontier.iter().any(|f| f.less_equal(&time));
                if delta >= 0 {
                    // Adding counts: frontier changes only if the time is not
                    // dominated by (at or beyond) any current frontier element.
                    rebuild_required = !dominated_by_frontier;
                } else {
                    // Removing counts: frontier changes only if the time is at the
                    // frontier (could reduce its count to zero). "At the frontier"
                    // means dominated but not strictly — i.e., equal to a frontier element.
                    // Conservatively, we skip rebuild only when strictly beyond or strictly before.
                    let strictly_beyond = self.frontier.iter().any(|f| f.less_than(&time));
                    let before_frontier = !dominated_by_frontier;
                    rebuild_required = !(strictly_beyond || before_frontier);
                }
            }
            self.updates.update(time, delta);
        }

        if rebuild_required {
            self.rebuild();
        }

        self.changes.drain().collect()
    }

    /// Rebuilds the frontier from the current updates.
    ///
    /// # Correctness requirement
    ///
    /// This algorithm relies on `Ord` being a *linear extension* of `PartialOrder`:
    /// if `a.less_equal(&b)` then `a <= b` in `Ord`. This ensures that after sorting,
    /// we never encounter a timestamp that should evict an already-added frontier element.
    /// All built-in timestamp types (primitives and `Product`) satisfy this property.
    fn rebuild(&mut self) {
        // Record removal of current frontier elements.
        for time in self.frontier.drain(..) {
            self.changes.update(time, -1);
        }

        // Build new frontier from elements with positive count.
        // Since updates are sorted after compaction, we don't displace frontier elements.
        for (time, count) in self.updates.iter() {
            if *count > 0 && !self.frontier.iter().any(|f| f.less_equal(time)) {
                self.frontier.push(time.clone());
            }
        }

        // Record addition of new frontier elements.
        for time in &self.frontier {
            self.changes.update(time.clone(), 1);
        }
    }

    /// Returns the count for a specific timestamp.
    pub fn count_for(&self, time: &T) -> i64
    where
        T: PartialEq,
    {
        self.updates
            .unstable_internal_updates()
            .iter()
            .filter(|(t, _)| t == time)
            .map(|(_, c)| c)
            .sum()
    }

    /// Every timestamp with a non-zero net count, in timestamp order, in
    /// O(n log n) for n updates.
    pub(crate) fn net_counts(&self) -> Vec<(T, i64)> {
        let mut updates = self.updates.unstable_internal_updates().to_vec();
        updates.sort_by(|a, b| a.0.cmp(&b.0));
        let mut net: Vec<(T, i64)> = Vec::with_capacity(updates.len());
        for (time, count) in updates {
            match net.last_mut() {
                Some((last, c)) if *last == time => *c += count,
                _ => net.push((time, count)),
            }
        }
        net.retain(|(_, c)| *c != 0);
        net
    }

    /// Whether every timestamp's net count is zero (none is positive or
    /// negative). Amortized O(1): it compacts only when the uncompacted
    /// updates could cancel every compacted one.
    pub(crate) fn is_zero(&mut self) -> bool {
        self.updates.is_empty()
    }
}

impl<T> Default for MutableAntichain<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone + PartialOrder + Ord> From<Antichain<T>> for MutableAntichain<T> {
    fn from(antichain: Antichain<T>) -> Self {
        let mut result = MutableAntichain::new();
        result.update_iter(antichain.into_iter().map(|t| (t, 1)));
        result
    }
}

#[cfg(feature = "transport")]
pub(super) struct PrepaidAntichain<T> {
    inner: MutableAntichain<T>,
    slots: usize,
    _backing: BudgetLease,
}

#[cfg(feature = "transport")]
impl<T: Clone + PartialOrder + Ord> PrepaidAntichain<T> {
    pub(super) fn backing_bytes(slots: usize) -> Result<usize, CheckedFailure> {
        // One count per timestamp, the current frontier, and both sides of
        // a frontier replacement. Each frontier is no wider than the counts.
        slots
            .checked_mul(std::mem::size_of::<(T, i64)>())
            .and_then(|bytes| bytes.checked_mul(3))
            .and_then(|bytes| bytes.checked_add(slots.checked_mul(std::mem::size_of::<T>())?))
            .filter(|&bytes| bytes <= isize::MAX as usize)
            .ok_or(CheckedFailure::Protocol(
                "checked frontier backing overflow",
            ))
    }

    pub(super) fn new(budget: &CheckedBudget, slots: usize) -> Result<Self, CheckedFailure> {
        let bytes = Self::backing_bytes(slots)?;
        let backing = budget.try_reserve(bytes, BudgetClass::Metadata)?;
        Ok(Self {
            inner: MutableAntichain {
                updates: ChangeBatch::with_capacity(slots),
                frontier: Vec::with_capacity(slots),
                changes: ChangeBatch::with_capacity(2 * slots),
            },
            slots,
            _backing: backing,
        })
    }

    pub(super) fn frontier(&self) -> &[T] {
        self.inner.frontier()
    }

    /// Applies a sorted, coalesced batch and zeros its deltas on success.
    /// The returned drain borrows the paid frontier-delta backing.
    pub(super) fn apply(
        &mut self,
        changes: &mut [(T, i64)],
    ) -> Result<std::vec::Drain<'_, (T, i64)>, CheckedFailure> {
        self.inner.updates.merge_prepaid(changes, self.slots)?;
        self.inner.rebuild();
        Ok(self.inner.changes.drain())
    }
}

/// Compact prepaid antichain whose backing is paid by its owning checked
/// tracker and whose frontier-delta scratch is shared across ports.
#[cfg(feature = "transport")]
pub(super) struct CompactPrepaidAntichain<T> {
    updates: ChangeBatch<T>,
    frontier: Vec<T>,
    slots: usize,
    frontier_slots: usize,
}

#[cfg(feature = "transport")]
impl<T: Clone + PartialOrder + Ord> CompactPrepaidAntichain<T> {
    pub(super) fn backing_bytes(
        slots: usize,
        frontier_slots: usize,
    ) -> Result<usize, CheckedFailure> {
        slots
            .checked_mul(std::mem::size_of::<(T, i64)>())
            .and_then(|bytes| {
                bytes.checked_add(frontier_slots.checked_mul(std::mem::size_of::<T>())?)
            })
            .filter(|&bytes| bytes <= isize::MAX as usize)
            .ok_or(CheckedFailure::Protocol(
                "checked frontier backing overflow",
            ))
    }

    pub(super) fn with_slots(slots: usize, frontier_slots: usize) -> Self {
        Self {
            updates: ChangeBatch::with_capacity(slots),
            frontier: Vec::with_capacity(frontier_slots),
            slots,
            frontier_slots,
        }
    }

    #[inline]
    pub(super) fn frontier(&self) -> &[T] {
        &self.frontier
    }

    #[inline]
    pub(super) fn is_zero(&self) -> bool {
        self.updates.is_empty_clean()
    }

    pub(super) fn net_counts(&self) -> Vec<(T, i64)> {
        self.updates.unstable_internal_updates().to_vec()
    }

    /// Applies a sorted, coalesced batch and emits frontier deltas into the
    /// caller's prepaid scratch buffer without reallocating either buffer.
    pub(super) fn apply_into<'a>(
        &mut self,
        changes: &mut [(T, i64)],
        scratch: &'a mut ChangeBatch<T>,
    ) -> Result<std::vec::Drain<'a, (T, i64)>, CheckedFailure> {
        let needed_scratch = self
            .frontier_slots
            .checked_mul(2)
            .ok_or(CheckedFailure::Protocol(
                "checked frontier scratch overflow",
            ))?;
        if !scratch.is_empty_clean() || scratch.capacity() < needed_scratch {
            return Err(CheckedFailure::Protocol(
                "checked frontier scratch was not prepaid",
            ));
        }
        self.updates.merge_prepaid(changes, self.slots)?;
        for time in self.frontier.drain(..) {
            scratch.update(time, -1);
        }
        for (time, count) in self.updates.iter() {
            if *count > 0 && !self.frontier.iter().any(|f| f.less_equal(time)) {
                if self.frontier.len() == self.frontier_slots {
                    scratch.clear();
                    let elem_bytes = std::mem::size_of::<T>();
                    return Err(
                        crate::communication::checked_budget::BudgetError::TooLarge {
                            requested: (self.frontier.len() + 1).saturating_mul(elem_bytes),
                            limit: self.frontier_slots.saturating_mul(elem_bytes),
                        }
                        .into(),
                    );
                }
                self.frontier.push(time.clone());
            }
        }
        for time in &self.frontier {
            scratch.update(time.clone(), 1);
        }
        Ok(scratch.drain())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::order::Product;

    #[cfg(feature = "transport")]
    #[test]
    fn checked_frontier_reuses_a_full_count_table_and_prepays_releases() {
        let budget = CheckedBudget::new(65_536usize.try_into().unwrap(), 4_096).unwrap();
        let before = budget.snapshot().metadata_used;
        let (old, remaining, next) = (
            Product::new(0u64, 1u64),
            Product::new(1, 0),
            Product::new(0, 0),
        );
        {
            let mut live = PrepaidAntichain::new(&budget, 2).unwrap();
            let paid = budget.snapshot().metadata_used;
            assert!(paid > before);
            assert_eq!(
                live.apply(&mut [(old, 1), (remaining, 1)]).unwrap().len(),
                2
            );

            let mut refused = [(next, 1)];
            assert!(live.apply(&mut refused).is_err());
            assert_eq!(refused, [(next, 1)]);
            assert_eq!(live.frontier(), &[old, remaining]);

            let changes: Vec<_> = live.apply(&mut [(next, 1), (old, -1)]).unwrap().collect();
            assert_eq!(changes, [(next, 1), (old, -1), (remaining, -1)]);
            assert_eq!(live.frontier(), &[next]);

            let changes: Vec<_> = live.apply(&mut [(next, -1)]).unwrap().collect();
            assert_eq!(changes, [(next, -1), (remaining, 1)]);
            assert_eq!(live.frontier(), &[remaining]);
            assert_eq!(budget.snapshot().metadata_used, paid);
        }
        assert_eq!(budget.snapshot().metadata_used, before);
    }

    #[cfg(feature = "transport")]
    #[test]
    fn checked_frontier_refuses_count_overflow_before_mutating_the_batch() {
        let budget = CheckedBudget::new(65_536usize.try_into().unwrap(), 4_096).unwrap();
        let mut live = PrepaidAntichain::new(&budget, 2).unwrap();
        drop(live.apply(&mut [(0u64, i64::MAX)]).unwrap());
        let mut refused = [(0, 1), (1, 1)];
        assert!(live.apply(&mut refused).is_err());
        assert_eq!(refused, [(0, 1), (1, 1)]);
        drop(live.apply(&mut [(0, -i64::MAX)]).unwrap());
        assert!(live.frontier().is_empty());
    }

    // timely-dataflow 492787b, progress/frontier.rs::mutable_compaction.
    // Upstream license: instancy/examples/timely/LICENSE.
    #[test]
    fn timely_mutable_compaction() {
        let mut mutable = MutableAntichain::new();
        for _ in 0..6 {
            mutable.update_iter([(7u64, 1)]);
        }
        for _ in 0..5 {
            mutable.update_iter([(8, 1)]);
        }
        for _ in 0..1_000 {
            mutable.update_iter([(9, 1)]);
            mutable.update_iter([(9, -1)]);
        }
        assert!(mutable.updates.unstable_internal_updates().len() <= 32);
        assert_eq!(mutable.frontier(), &[7]);
        assert_eq!(mutable.count_for(&7), 6);
        assert_eq!(mutable.count_for(&8), 5);
        assert_eq!(mutable.count_for(&9), 0);
    }

    // --- Basic operations ---

    #[test]
    fn new_is_empty() {
        let mac = MutableAntichain::<u64>::new();
        assert!(mac.is_empty());
        assert_eq!(mac.frontier(), &[] as &[u64]);
    }

    #[test]
    fn from_elem() {
        let mac = MutableAntichain::from_elem(5u64);
        assert!(!mac.is_empty());
        assert_eq!(mac.frontier(), &[5]);
    }

    #[test]
    fn clear_resets() {
        let mut mac = MutableAntichain::from_elem(5u64);
        mac.clear();
        assert!(mac.is_empty());
    }

    // --- Single updates ---

    #[test]
    fn single_insert_and_remove() {
        let mut mac = MutableAntichain::new();
        let changes = mac.update_iter(vec![(5u64, 1)]);
        assert_eq!(mac.frontier(), &[5]);
        assert_eq!(changes, vec![(5, 1)]);

        let changes = mac.update_iter(vec![(5u64, -1)]);
        assert!(mac.is_empty());
        assert_eq!(changes, vec![(5, -1)]);
    }

    // --- Frontier advancement ---

    #[test]
    fn frontier_advances_when_lower_removed() {
        let mut mac = MutableAntichain::new();
        mac.update_iter(vec![(1u64, 1), (2, 1)]);
        assert_eq!(mac.frontier(), &[1]);

        // Remove the lower element
        let changes = mac.update_iter(vec![(1, -1)]);
        assert_eq!(mac.frontier(), &[2]);
        // Should report: 1 removed, 2 added
        assert!(changes.contains(&(1, -1)));
        assert!(changes.contains(&(2, 1)));
    }

    #[test]
    fn frontier_retreats_when_lower_added() {
        let mut mac = MutableAntichain::from_elem(5u64);
        let changes = mac.update_iter(vec![(3, 1)]);
        assert_eq!(mac.frontier(), &[3]);
        assert!(changes.contains(&(5, -1)));
        assert!(changes.contains(&(3, 1)));
    }

    // --- Multiple counts ---

    #[test]
    fn multiple_counts_same_timestamp() {
        let mut mac = MutableAntichain::new();
        mac.update_iter(vec![(5u64, 1)]);
        mac.update_iter(vec![(5, 1)]);
        assert_eq!(mac.frontier(), &[5]);
        assert_eq!(mac.count_for(&5), 2);

        // Remove one — frontier should remain
        let changes = mac.update_iter(vec![(5, -1)]);
        assert_eq!(mac.frontier(), &[5]);
        assert!(changes.is_empty()); // frontier unchanged

        // Remove last — frontier should clear
        let changes = mac.update_iter(vec![(5, -1)]);
        assert!(mac.is_empty());
        assert_eq!(changes, vec![(5, -1)]);
    }

    // --- Product timestamps (partial order) ---

    #[test]
    fn product_frontier_incomparable() {
        let mut mac = MutableAntichain::new();
        mac.update_iter(vec![(Product::new(1u64, 3u64), 1), (Product::new(3, 1), 1)]);
        assert_eq!(mac.frontier().len(), 2);
    }

    #[test]
    fn product_frontier_eviction() {
        let mut mac = MutableAntichain::new();
        mac.update_iter(vec![(Product::new(2u64, 2u64), 1), (Product::new(3, 3), 1)]);
        // Frontier should be {(2,2)} since (2,2) ≤ (3,3)
        assert_eq!(mac.frontier(), &[Product::new(2, 2)]);

        // Add (1, 1) which dominates (2, 2)
        mac.update_iter(vec![(Product::new(1, 1), 1)]);
        assert_eq!(mac.frontier(), &[Product::new(1, 1)]);
    }

    // --- less_than / less_equal ---

    #[test]
    fn less_than_and_less_equal() {
        let mac = MutableAntichain::from_elem(5u64);
        assert!(!mac.less_than(&4));
        assert!(!mac.less_than(&5));
        assert!(mac.less_than(&6));
        assert!(mac.less_equal(&5));
        assert!(!mac.less_equal(&4));
        // A time strictly above the frontier is also included.
        assert!(mac.less_equal(&6));
    }

    // --- Update beyond frontier is no-op for frontier ---

    #[test]
    fn update_beyond_frontier_no_rebuild() {
        let mut mac = MutableAntichain::from_elem(1u64);
        // Adding something strictly greater should not change the frontier
        let changes = mac.update_iter(vec![(5, 1)]);
        assert_eq!(mac.frontier(), &[1]);
        assert!(changes.is_empty());
    }

    // --- From<Antichain> ---

    #[test]
    fn from_antichain() {
        let ac: Antichain<u64> = vec![3, 5].into_iter().collect();
        let mac: MutableAntichain<u64> = ac.into();
        assert_eq!(mac.frontier(), &[3]);
    }

    // --- Batch update ---

    #[test]
    fn batch_update() {
        let mut mac = MutableAntichain::from_elem(1u64);
        let changes = mac.update_iter(vec![(1, -1), (2, 7)]);
        assert_eq!(mac.frontier(), &[2]);
        // Exactly these deltas, in this order.
        assert_eq!(changes, vec![(1, -1), (2, 1)]);
    }

    /// After the first update sets the frontier to 7, no update rebuilds it
    /// (each is dominated by 7 or strictly beyond it), and the raw update
    /// buffer still stays bounded.
    #[test]
    fn non_rebuilding_cancelling_updates_keep_the_raw_buffer_bounded() {
        let mut mac = MutableAntichain::new();
        for _ in 0..6 {
            mac.update_iter(Some((7u64, 1)));
        }
        for _ in 0..5 {
            mac.update_iter(Some((8u64, 1)));
        }
        for _ in 0..1000 {
            mac.update_iter(Some((9u64, 1)));
            mac.update_iter(Some((9u64, -1)));
        }
        let raw = mac.updates.unstable_internal_updates().len();
        assert!(raw <= 32, "{raw} raw updates");
    }

    // --- count_for ---

    #[test]
    fn net_counts_merges_sorts_and_drops_zeros() {
        let mut mac = MutableAntichain::new();
        // A frontier at 0 first: the updates below are each dominated by it
        // (or negative and beyond it), so no rebuild compacts them and
        // `net_counts` sees them raw.
        mac.update_iter(std::iter::once((0u64, 1)));
        mac.update_iter(vec![(5u64, 2), (3, 1), (5, -2), (7, -1), (3, 1), (9, 4)]);
        assert!(
            mac.updates.unstable_internal_updates().len() > 4,
            "the updates must still be uncompacted"
        );
        assert_eq!(mac.net_counts(), vec![(0, 1), (3, 2), (7, -1), (9, 4)]);
    }

    #[test]
    fn is_zero_sees_cancelling_updates() {
        let mut mac = MutableAntichain::new();
        assert!(mac.is_zero());
        for t in 0..100u64 {
            mac.update_iter(std::iter::once((t, 1)));
        }
        assert!(!mac.is_zero());
        for t in 0..99u64 {
            mac.update_iter(std::iter::once((t, -1)));
            assert!(!mac.is_zero(), "{t}");
        }
        mac.update_iter(std::iter::once((99, -1)));
        assert!(mac.is_zero());
        // A negative count is not zero.
        mac.update_iter(std::iter::once((4, -1)));
        assert!(!mac.is_zero());
    }

    #[test]
    fn count_for_returns_accumulated() {
        let mut mac = MutableAntichain::new();
        mac.update_iter(vec![(5u64, 3), (5, 2)]);
        assert_eq!(mac.count_for(&5), 5);
        assert_eq!(mac.count_for(&3), 0);
    }
}
