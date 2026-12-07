//! Run-wide reservations for the checked dedicated transport.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use crate::dataflow::channels::wake::WakeHandle;

/// A frame consumes a slot even if its payload is empty. This covers the
/// outbound/inbound frame struct and its intrusive queue node.
pub(crate) const FRAME_SLOT_BYTES: usize = 128;
const LEDGER_METADATA_BYTES: usize = 512;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum BudgetClass {
    /// Outbound data bytes.
    Normal,
    /// Outbound progress bytes. These still use the same FIFO writer.
    Progress,
    /// Typed exchange routing scratch retained across retries.
    Scratch,
    /// Prepaid normal receive windows, shared across every peer.
    Inbound,
    /// Progress wire bytes cannot be consumed by normal receive windows.
    ProgressInbound,
    /// Typed data retained while its wire bytes are live.
    Decoded,
    /// Progress decoding cannot be blocked by queued local data.
    ProgressDecoded,
    /// Persistent route, queue, and task storage.
    Metadata,
    /// Terminal control and FIFO markers use the essential reserve.
    Essential,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum BudgetError {
    #[error("reservation of {requested} bytes exceeds the {limit}-byte limit")]
    TooLarge { requested: usize, limit: usize },
    #[error("transport budget is temporarily exhausted")]
    Exhausted,
    #[error("transport admission is closed")]
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BudgetSnapshot {
    pub(crate) total: usize,
    pub(crate) essential_reserve: usize,
    pub(crate) decode_reserve: usize,
    pub(crate) normal_used: usize,
    pub(crate) outbound_used: usize,
    pub(crate) progress_used: usize,
    pub(crate) scratch_used: usize,
    pub(crate) inbound_used: usize,
    pub(crate) progress_inbound_used: usize,
    pub(crate) decoded_used: usize,
    pub(crate) progress_decoded_used: usize,
    pub(crate) metadata_used: usize,
    pub(crate) essential_used: usize,
    pub(crate) peak_used: usize,
    pub(crate) active_leases: usize,
}

struct BudgetState {
    outbound_used: usize,
    progress_used: usize,
    scratch_used: usize,
    inbound_used: usize,
    progress_inbound_used: usize,
    decoded_used: usize,
    progress_decoded_used: usize,
    metadata_used: usize,
    essential_used: usize,
    peak_used: usize,
    active_leases: usize,
    open: bool,
}

struct BudgetInner {
    total: usize,
    essential_reserve: usize,
    state: Mutex<BudgetState>,
    changed: Notify,
    wakes: Mutex<Option<Arc<[WakeHandle]>>>,
}

impl BudgetInner {
    fn wake_workers(&self) {
        let wakes = self.wakes.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(wakes) = wakes {
            for wake in wakes.iter() {
                wake.notify();
            }
        }
    }
}

// Incoming frames cannot consume outgoing capacity, and progress and routing
// scratch cannot be starved by data frames. Every share uses the same ledger.
fn wire_limits(wire: usize) -> (usize, usize, usize, usize, usize) {
    let inbound = wire / 2;
    let progress_inbound = inbound / 3;
    let outbound = wire - inbound;
    let scratch = outbound / 3;
    let remaining = outbound - scratch;
    let progress = remaining / 3;
    (
        remaining - progress,
        progress,
        scratch,
        inbound - progress_inbound,
        progress_inbound,
    )
}

// Keep decode space independent of retained wire bytes while scaling both
// from the post-metadata remainder, so static run metadata does not starve
// wire capacity behind an oversized fixed decode partition.
fn dynamic_limits(dynamic: usize) -> (usize, usize, usize, usize, usize, usize, usize) {
    let decode = dynamic / 3;
    let progress_decoded = decode / 3;
    let decoded = decode - progress_decoded;
    let wire = dynamic - decode;
    let (outbound, progress, scratch, inbound, progress_inbound) = wire_limits(wire);
    (
        outbound,
        progress,
        scratch,
        inbound,
        progress_inbound,
        decoded,
        progress_decoded,
    )
}

#[cfg(test)]
mod share_tests {
    use super::dynamic_limits;

    #[test]
    fn releasing_metadata_never_reduces_a_wire_share() {
        let mut previous = (0, 0, 0, 0, 0, 0, 0);
        for dynamic in 0..65_536 {
            let current = dynamic_limits(dynamic);
            assert_eq!(
                current.0 + current.1 + current.2 + current.3 + current.4 + current.5 + current.6,
                dynamic
            );
            assert!(current.0 >= previous.0);
            assert!(current.1 >= previous.1);
            assert!(current.2 >= previous.2);
            assert!(current.3 >= previous.3);
            assert!(current.4 >= previous.4);
            assert!(current.5 >= previous.5);
            assert!(current.6 >= previous.6);
            previous = current;
        }
    }
}

/// All peer lanes of one checked run share this single ledger.
#[derive(Clone)]
pub(crate) struct CheckedBudget {
    inner: Arc<BudgetInner>,
}

impl CheckedBudget {
    pub(crate) fn new(total: NonZeroUsize, essential_reserve: usize) -> Result<Self, BudgetError> {
        let total = total.get();
        if essential_reserve >= total || total - essential_reserve < LEDGER_METADATA_BYTES {
            return Err(BudgetError::TooLarge {
                requested: essential_reserve.saturating_add(LEDGER_METADATA_BYTES),
                limit: total,
            });
        }
        Ok(Self {
            inner: Arc::new(BudgetInner {
                total,
                essential_reserve,
                state: Mutex::new(BudgetState {
                    outbound_used: 0,
                    progress_used: 0,
                    scratch_used: 0,
                    inbound_used: 0,
                    progress_inbound_used: 0,
                    decoded_used: 0,
                    progress_decoded_used: 0,
                    metadata_used: LEDGER_METADATA_BYTES,
                    essential_used: 0,
                    peak_used: LEDGER_METADATA_BYTES,
                    active_leases: 0,
                    open: true,
                }),
                changed: Notify::new(),
                wakes: Mutex::new(None),
            }),
        })
    }

    pub(crate) fn snapshot(&self) -> BudgetSnapshot {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let dynamic = self.inner.total - self.inner.essential_reserve - state.metadata_used;
        BudgetSnapshot {
            total: self.inner.total,
            essential_reserve: self.inner.essential_reserve,
            decode_reserve: dynamic / 3,
            normal_used: state.outbound_used
                + state.progress_used
                + state.scratch_used
                + state.inbound_used
                + state.progress_inbound_used
                + state.decoded_used
                + state.progress_decoded_used,
            outbound_used: state.outbound_used,
            progress_used: state.progress_used,
            scratch_used: state.scratch_used,
            inbound_used: state.inbound_used + state.progress_inbound_used,
            progress_inbound_used: state.progress_inbound_used,
            decoded_used: state.decoded_used + state.progress_decoded_used,
            progress_decoded_used: state.progress_decoded_used,
            metadata_used: state.metadata_used,
            essential_used: state.essential_used,
            peak_used: state.peak_used,
            active_leases: state.active_leases,
        }
    }

    /// Largest single reservation that could fit after temporary leases
    /// drain. Persistent metadata remains charged.
    pub(crate) fn maximum(&self, class: BudgetClass) -> usize {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let dynamic = self.inner.total - self.inner.essential_reserve - state.metadata_used;
        let (outbound, progress, scratch, inbound, progress_inbound, decoded, progress_decoded) =
            dynamic_limits(dynamic);
        match class {
            BudgetClass::Normal => outbound,
            BudgetClass::Progress => progress,
            BudgetClass::Scratch => scratch,
            BudgetClass::Inbound => inbound,
            BudgetClass::ProgressInbound => progress_inbound,
            BudgetClass::Decoded => decoded,
            BudgetClass::ProgressDecoded => progress_decoded,
            BudgetClass::Metadata => dynamic,
            BudgetClass::Essential => self.inner.essential_reserve,
        }
    }

    /// Reserve before creating the storage or admitting its queue entry.
    pub(crate) fn try_reserve(
        &self,
        amount: usize,
        class: BudgetClass,
    ) -> Result<BudgetLease, BudgetError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.open {
            return Err(BudgetError::Closed);
        }
        let dynamic = self.inner.total - self.inner.essential_reserve - state.metadata_used;
        let (outbound, progress, scratch, inbound, progress_inbound, decoded, progress_decoded) =
            dynamic_limits(dynamic);
        let limit = match class {
            BudgetClass::Normal => outbound,
            BudgetClass::Progress => progress,
            BudgetClass::Scratch => scratch,
            BudgetClass::Inbound => inbound,
            BudgetClass::ProgressInbound => progress_inbound,
            BudgetClass::Decoded => decoded,
            BudgetClass::ProgressDecoded => progress_decoded,
            BudgetClass::Metadata => dynamic,
            BudgetClass::Essential => self.inner.essential_reserve,
        };
        if amount > limit {
            return Err(BudgetError::TooLarge {
                requested: amount,
                limit,
            });
        }
        let used = match class {
            BudgetClass::Normal => state.outbound_used,
            BudgetClass::Progress => state.progress_used,
            BudgetClass::Scratch => state.scratch_used,
            BudgetClass::Inbound => state.inbound_used,
            BudgetClass::ProgressInbound => state.progress_inbound_used,
            BudgetClass::Decoded => state.decoded_used,
            BudgetClass::ProgressDecoded => state.progress_decoded_used,
            BudgetClass::Metadata => 0,
            BudgetClass::Essential => state.essential_used,
        };
        if amount > limit - used {
            return Err(BudgetError::Exhausted);
        }
        if class == BudgetClass::Metadata {
            let remaining_dynamic = dynamic - amount;
            let (outbound, progress, scratch, inbound, progress_inbound, decoded, progress_decoded) =
                dynamic_limits(remaining_dynamic);
            if state.outbound_used > outbound
                || state.progress_used > progress
                || state.scratch_used > scratch
                || state.inbound_used > inbound
                || state.progress_inbound_used > progress_inbound
                || state.decoded_used > decoded
                || state.progress_decoded_used > progress_decoded
            {
                return Err(BudgetError::Exhausted);
            }
        }
        match class {
            BudgetClass::Normal => state.outbound_used += amount,
            BudgetClass::Progress => state.progress_used += amount,
            BudgetClass::Scratch => state.scratch_used += amount,
            BudgetClass::Inbound => state.inbound_used += amount,
            BudgetClass::ProgressInbound => state.progress_inbound_used += amount,
            BudgetClass::Decoded => state.decoded_used += amount,
            BudgetClass::ProgressDecoded => state.progress_decoded_used += amount,
            BudgetClass::Metadata => state.metadata_used += amount,
            BudgetClass::Essential => state.essential_used += amount,
        }
        state.active_leases += 1;
        state.peak_used = state.peak_used.max(
            state.outbound_used
                + state.progress_used
                + state.scratch_used
                + state.inbound_used
                + state.progress_inbound_used
                + state.decoded_used
                + state.progress_decoded_used
                + state.metadata_used
                + state.essential_used,
        );
        drop(state);
        if class == BudgetClass::Metadata {
            self.inner.changed.notify_waiters();
        }
        Ok(BudgetLease {
            inner: Arc::clone(&self.inner),
            amount,
            class,
        })
    }

    /// Wait for a reservation without losing a concurrent release notification.
    pub(crate) async fn reserve(
        &self,
        amount: usize,
        class: BudgetClass,
        cancel: &CancellationToken,
    ) -> Result<BudgetLease, BudgetError> {
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.try_reserve(amount, class) {
                Err(BudgetError::Exhausted) => {}
                other => return other,
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(BudgetError::Closed),
                _ = changed => {}
            }
        }
    }

    /// Install worker wakeups after reserving the list for the ledger's life.
    pub(crate) fn install_wakes(&self, wakes: &[WakeHandle]) -> Result<(), BudgetError> {
        let bytes = wakes
            .len()
            .checked_mul(std::mem::size_of::<WakeHandle>())
            .and_then(|bytes| bytes.checked_add(64))
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: self.inner.total,
            })?;
        let mut lease = self.try_reserve(bytes, BudgetClass::Metadata)?;
        let mut stored = self.inner.wakes.lock().unwrap_or_else(|e| e.into_inner());
        if stored.is_some() {
            return Err(BudgetError::Closed);
        }
        *stored = Some(Arc::from(wakes));
        drop(stored);
        // The list lives inside the ledger itself. Keep this metadata charged
        // until that ledger is dropped, without creating an Arc cycle.
        lease.amount = 0;
        drop(lease);
        Ok(())
    }

    pub(crate) fn close(&self) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .open = false;
        self.inner.changed.notify_waiters();
        self.wake_workers();
    }

    pub(crate) fn wake_workers(&self) {
        self.inner.wake_workers();
    }

    pub(crate) fn try_bytes(
        &self,
        length: usize,
        class: BudgetClass,
    ) -> Result<LeasedBytes, BudgetError> {
        let charge = length
            .checked_add(FRAME_SLOT_BYTES)
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: self.inner.total,
            })?;
        let lease = self.try_reserve(charge, class)?;
        Ok(LeasedBytes::new(length, lease))
    }

    pub(crate) async fn bytes(
        &self,
        length: usize,
        class: BudgetClass,
        cancel: &CancellationToken,
    ) -> Result<LeasedBytes, BudgetError> {
        let charge = length
            .checked_add(FRAME_SLOT_BYTES)
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: self.inner.total,
            })?;
        let lease = self.reserve(charge, class, cancel).await?;
        Ok(LeasedBytes::new(length, lease))
    }
}

/// The reservation moves with the allocation and is released only on drop.
pub(crate) struct BudgetLease {
    inner: Arc<BudgetInner>,
    amount: usize,
    class: BudgetClass,
}

impl BudgetLease {
    pub(crate) fn amount(&self) -> usize {
        self.amount
    }

    pub(crate) fn belongs_to(&self, budget: &CheckedBudget, class: BudgetClass) -> bool {
        Arc::ptr_eq(&self.inner, &budget.inner) && self.class == class
    }
}

impl Drop for BudgetLease {
    fn drop(&mut self) {
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.active_leases -= 1;
            match self.class {
                BudgetClass::Normal => state.outbound_used -= self.amount,
                BudgetClass::Progress => state.progress_used -= self.amount,
                BudgetClass::Scratch => state.scratch_used -= self.amount,
                BudgetClass::Inbound => state.inbound_used -= self.amount,
                BudgetClass::ProgressInbound => state.progress_inbound_used -= self.amount,
                BudgetClass::Decoded => state.decoded_used -= self.amount,
                BudgetClass::ProgressDecoded => state.progress_decoded_used -= self.amount,
                BudgetClass::Metadata => state.metadata_used -= self.amount,
                BudgetClass::Essential => state.essential_used -= self.amount,
            }
        }
        self.inner.changed.notify_waiters();
        self.inner.wake_workers();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ReceiveCredit {
    pub(crate) capacity: usize,
    pub(crate) returned: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("checked receive-credit counter overflow")]
pub(crate) struct ReceiveCreditOverflow;

struct ReceivePoolState {
    used: usize,
    returned: u64,
    overflow: bool,
}

struct ReceivePoolInner {
    state: Mutex<ReceivePoolState>,
    changed: Arc<Notify>,
    backing: BudgetLease,
    _metadata: Arc<dyn Send + Sync>,
}

/// One peer's receive window is reserved before it is advertised. Child
/// allocations adopt it; they never wait for the run ledger a second time.
#[derive(Clone)]
pub(crate) struct ReceivePool {
    inner: Arc<ReceivePoolInner>,
}

impl ReceivePool {
    pub(crate) fn new(
        backing: BudgetLease,
        metadata: Arc<dyn Send + Sync>,
        changed: Arc<Notify>,
    ) -> Self {
        Self {
            inner: Arc::new(ReceivePoolInner {
                state: Mutex::new(ReceivePoolState {
                    used: 0,
                    returned: 0,
                    overflow: false,
                }),
                changed,
                backing,
                _metadata: metadata,
            }),
        }
    }

    pub(crate) fn credit(&self) -> Result<ReceiveCredit, ReceiveCreditOverflow> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.overflow {
            return Err(ReceiveCreditOverflow);
        }
        Ok(ReceiveCredit {
            capacity: self.inner.backing.amount(),
            returned: state.returned,
        })
    }

    pub(crate) fn try_bytes(&self, length: usize) -> Result<LeasedBytes, BudgetError> {
        let capacity = self.inner.backing.amount();
        let amount = length
            .checked_add(FRAME_SLOT_BYTES)
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: capacity,
            })?;
        if amount > capacity {
            return Err(BudgetError::TooLarge {
                requested: amount,
                limit: capacity,
            });
        }
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.overflow
            || !self
                .inner
                .backing
                .inner
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .open
        {
            return Err(BudgetError::Closed);
        }
        if amount > capacity - state.used {
            return Err(BudgetError::Exhausted);
        }
        state.used += amount;
        drop(state);
        Ok(LeasedBytes::with_lease(
            length,
            BytesLease::Receive(ReceiveLease {
                inner: Arc::clone(&self.inner),
                amount,
            }),
        ))
    }
}

struct ReceiveLease {
    inner: Arc<ReceivePoolInner>,
    amount: usize,
}

impl Drop for ReceiveLease {
    fn drop(&mut self) {
        {
            let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            state.used -= self.amount;
            match u64::try_from(self.amount)
                .ok()
                .and_then(|amount| state.returned.checked_add(amount))
            {
                Some(returned) => state.returned = returned,
                None => state.overflow = true,
            }
        }
        self.inner.changed.notify_one();
    }
}

enum BytesLease {
    Direct(BudgetLease),
    Receive(ReceiveLease),
}

/// Fixed-size wire storage. Storage is destroyed before returning credit.
pub(crate) struct LeasedBytes {
    bytes: Box<[u8]>,
    lease: BytesLease,
}

impl LeasedBytes {
    fn new(length: usize, lease: BudgetLease) -> Self {
        Self::with_lease(length, BytesLease::Direct(lease))
    }

    fn with_lease(length: usize, lease: BytesLease) -> Self {
        let mut bytes = Box::<[u8]>::new_uninit_slice(length);
        for byte in &mut bytes {
            byte.write(0);
        }
        // Every element was initialized above, including the empty slice.
        let bytes = unsafe { bytes.assume_init() };
        Self { bytes, lease }
    }

    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.bytes
    }

    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.bytes
    }

    pub(crate) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(crate) fn belongs_to(&self, budget: &CheckedBudget, class: BudgetClass) -> bool {
        match &self.lease {
            BytesLease::Direct(lease) => lease.belongs_to(budget, class),
            BytesLease::Receive(lease) => lease.inner.backing.belongs_to(budget, class),
        }
    }
}

#[cfg(test)]
mod checked_tests {
    use super::*;

    fn receive_pool(budget: &CheckedBudget, capacity: usize) -> ReceivePool {
        let metadata: Arc<dyn Send + Sync> =
            Arc::new(budget.try_reserve(512, BudgetClass::Metadata).unwrap());
        let backing = budget.try_reserve(capacity, BudgetClass::Inbound).unwrap();
        ReceivePool::new(backing, metadata, Arc::new(Notify::new()))
    }

    #[test]
    fn receive_window_is_retained_until_its_last_payload_drops() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let charge = FRAME_SLOT_BYTES + 1;
        let pool = receive_pool(&budget, 2 * charge);
        let first = pool.try_bytes(1).unwrap();
        let second = pool.try_bytes(1).unwrap();
        assert!(matches!(pool.try_bytes(1), Err(BudgetError::Exhausted)));
        assert_eq!(pool.credit().unwrap().returned, 0);
        drop(first);
        assert_eq!(
            pool.credit().unwrap().returned,
            u64::try_from(charge).unwrap()
        );
        let replacement = pool.try_bytes(1).unwrap();
        drop(replacement);
        drop(pool);
        assert_eq!(budget.snapshot().inbound_used, 2 * charge);
        drop(second);
        assert_eq!(budget.snapshot().inbound_used, 0);
    }

    #[test]
    fn queued_normal_data_cannot_consume_progress_receive_or_decode_capacity() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let normal_wire = budget
            .try_reserve(budget.maximum(BudgetClass::Inbound), BudgetClass::Inbound)
            .unwrap();
        let normal_decoded = budget
            .try_reserve(budget.maximum(BudgetClass::Decoded), BudgetClass::Decoded)
            .unwrap();
        let progress_wire = budget
            .try_reserve(
                budget.maximum(BudgetClass::ProgressInbound),
                BudgetClass::ProgressInbound,
            )
            .unwrap();
        let progress_decoded = budget
            .try_reserve(
                budget.maximum(BudgetClass::ProgressDecoded),
                BudgetClass::ProgressDecoded,
            )
            .unwrap();
        assert!(progress_wire.amount() > 0);
        assert!(progress_decoded.amount() > 0);
        assert!(budget.snapshot().peak_used <= budget.snapshot().total);
        drop((normal_wire, normal_decoded, progress_wire, progress_decoded));
    }

    #[test]
    fn receive_credit_overflow_cannot_become_a_successful_return() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let pool = receive_pool(&budget, FRAME_SLOT_BYTES);
        let payload = pool.try_bytes(0).unwrap();
        pool.inner.state.lock().unwrap().returned = u64::MAX;
        drop(payload);
        assert_eq!(pool.credit(), Err(ReceiveCreditOverflow));
        assert!(matches!(pool.try_bytes(0), Err(BudgetError::Closed)));
    }

    #[test]
    fn peer_clones_share_one_budget_and_keep_decode_headroom() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 16 * 1024).unwrap();
        let other_peer = budget.clone();
        let outbound = budget
            .try_reserve(budget.maximum(BudgetClass::Normal), BudgetClass::Normal)
            .unwrap();
        assert!(matches!(
            other_peer.try_reserve(1, BudgetClass::Normal),
            Err(BudgetError::Exhausted)
        ));
        let progress = other_peer
            .try_reserve(budget.maximum(BudgetClass::Progress), BudgetClass::Progress)
            .unwrap();
        let inbound = budget
            .try_reserve(budget.maximum(BudgetClass::Inbound), BudgetClass::Inbound)
            .unwrap();
        let decoded = budget
            .try_reserve(budget.maximum(BudgetClass::Decoded), BudgetClass::Decoded)
            .unwrap();
        let essential = budget
            .try_reserve(
                budget.maximum(BudgetClass::Essential),
                BudgetClass::Essential,
            )
            .unwrap();
        let snapshot = budget.snapshot();
        assert!(snapshot.peak_used <= snapshot.total);
        assert_eq!(
            snapshot.normal_used,
            snapshot.outbound_used
                + snapshot.progress_used
                + snapshot.inbound_used
                + snapshot.decoded_used
        );
        drop((outbound, progress, inbound, decoded, essential));
        assert_eq!(budget.snapshot().normal_used, 0);
        assert_eq!(budget.snapshot().essential_used, 0);
    }

    #[test]
    fn metadata_cannot_take_space_from_an_active_wire_share() {
        let budget = CheckedBudget::new(NonZeroUsize::new(64 * 1024).unwrap(), 4096).unwrap();
        let limit = budget.maximum(BudgetClass::Normal);
        let active = budget.try_reserve(limit, BudgetClass::Normal).unwrap();
        assert!(matches!(
            budget.try_reserve(limit + 1, BudgetClass::Normal),
            Err(BudgetError::TooLarge { .. })
        ));
        assert!(matches!(
            budget.try_reserve(64, BudgetClass::Metadata),
            Err(BudgetError::Exhausted)
        ));
        drop(active);
        let metadata = budget.try_reserve(64, BudgetClass::Metadata).unwrap();
        assert!(budget.maximum(BudgetClass::Normal) < limit);
        drop(metadata);
        assert_eq!(budget.maximum(BudgetClass::Normal), limit);
    }

    #[test]
    fn metadata_cannot_take_space_from_an_active_decode_share() {
        let budget = CheckedBudget::new(NonZeroUsize::new(64 * 1024).unwrap(), 4096).unwrap();
        let limit = budget.maximum(BudgetClass::Decoded);
        let active = budget.try_reserve(limit, BudgetClass::Decoded).unwrap();
        assert!(matches!(
            budget.try_reserve(64, BudgetClass::Metadata),
            Err(BudgetError::Exhausted)
        ));
        drop(active);
        let metadata = budget.try_reserve(64, BudgetClass::Metadata).unwrap();
        assert!(budget.maximum(BudgetClass::Decoded) < limit);
        drop(metadata);
        assert_eq!(budget.maximum(BudgetClass::Decoded), limit);
    }

    #[test]
    fn zero_length_frames_still_consume_a_slot() {
        let budget = CheckedBudget::new(NonZeroUsize::new(64 * 1024).unwrap(), 4096).unwrap();
        let bytes = budget.try_bytes(0, BudgetClass::Normal).unwrap();
        assert_eq!(budget.snapshot().outbound_used, FRAME_SLOT_BYTES);
        drop(bytes);
        assert_eq!(budget.snapshot().outbound_used, 0);
    }
}
