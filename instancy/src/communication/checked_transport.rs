//! Bounded checked transport over the caller's dedicated streams.

use std::collections::LinkedList;
use std::mem::size_of;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::{Notify, oneshot, watch};
use tokio_util::sync::CancellationToken;

use super::checked_budget::{
    BudgetClass, BudgetError, BudgetLease, CheckedBudget, FRAME_SLOT_BYTES, LeasedBytes,
    ReceivePool,
};
use super::checked_tasks::{CheckedFailure, CheckedTasks};
use super::codec::MAX_MESSAGE_SIZE;
use super::transport_session::{
    CONTROL_CHANNEL_ID, ChannelRegistration, DATA_CHANNEL_BASE, PROGRESS_CHANNEL_BASE,
    PeerConnection, RESERVED_CHANNEL_BASE,
};
use crate::dataflow::channels::wake::WakeHandle;
use crate::dataflow::id::DataflowId;

/// A checked delivery fence uses the payload FIFO.
pub(crate) const CHECKED_FIFO_CHANNEL_ID: u64 = RESERVED_CHANNEL_BASE + 1;
/// Acknowledgements use the same FIFO but do not seal the sender's payloads.
pub(crate) const CHECKED_FIFO_ACK_CHANNEL_ID: u64 = RESERVED_CHANNEL_BASE + 2;
const CHECKED_CREDIT_CHANNEL_ID: u64 = RESERVED_CHANNEL_BASE + 3;
const HEADER_SIZE: usize = 28;
const CRC_SIZE: usize = 4;
const RECEIPT_BYTES: usize = 128;
const CREDIT_SIZE: usize = 41;
const CREDIT_SERVICE_BYTES: usize =
    2 * (FRAME_SLOT_BYTES + HEADER_SIZE + 2 * CRC_SIZE + CREDIT_SIZE);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CreditUpdate {
    capacity: usize,
    progress_wire: usize,
    progress_decoded: usize,
    returned: u64,
    progress_returned: u64,
}

impl CreditUpdate {
    fn encode(self) -> Result<[u8; CREDIT_SIZE], CheckedFailure> {
        let mut bytes = [0; CREDIT_SIZE];
        bytes[0] = 1;
        let counts = [
            u64::try_from(self.capacity),
            u64::try_from(self.progress_wire),
            u64::try_from(self.progress_decoded),
        ];
        for (index, count) in counts.into_iter().enumerate() {
            let count =
                count.map_err(|_| CheckedFailure::Protocol("checked credit size overflow"))?;
            let offset = 1 + index * 8;
            bytes[offset..offset + 8].copy_from_slice(&count.to_le_bytes());
        }
        bytes[25..33].copy_from_slice(&self.returned.to_le_bytes());
        bytes[33..41].copy_from_slice(&self.progress_returned.to_le_bytes());
        Ok(bytes)
    }

    fn decode(bytes: &[u8]) -> Result<Self, CheckedFailure> {
        if bytes.len() != CREDIT_SIZE || bytes[0] != 1 {
            return Err(CheckedFailure::Protocol("invalid checked credit update"));
        }
        let size = |offset: usize| {
            usize::try_from(u64::from_le_bytes(
                bytes[offset..offset + 8].try_into().unwrap(),
            ))
            .map_err(|_| CheckedFailure::Protocol("checked peer credit size overflow"))
        };
        Ok(Self {
            capacity: size(1)?,
            progress_wire: size(9)?,
            progress_decoded: size(17)?,
            returned: u64::from_le_bytes(bytes[25..33].try_into().unwrap()),
            progress_returned: u64::from_le_bytes(bytes[33..41].try_into().unwrap()),
        })
    }
}

struct LocalWindow {
    pool: ReceivePool,
    progress_pool: ReceivePool,
    progress_decoded: usize,
}

struct SendWindow {
    grant: Option<CreditUpdate>,
    reserved: usize,
    issued: u64,
    progress_reserved: usize,
    progress_issued: u64,
}

struct PeerCredits {
    incoming: Mutex<Option<LocalWindow>>,
    outgoing: Mutex<SendWindow>,
    writer_changed: Arc<Notify>,
    usable: Notify,
    activation: Arc<AtomicU8>,
    has_data: bool,
    budget: CheckedBudget,
    _service: BudgetLease,
    storage: Arc<SessionStorage>,
}

impl PeerCredits {
    fn new(
        writer_changed: Arc<Notify>,
        activation: Arc<AtomicU8>,
        has_data: bool,
        budget: CheckedBudget,
        storage: Arc<SessionStorage>,
    ) -> Result<Arc<Self>, CheckedFailure> {
        let service = budget.try_reserve(CREDIT_SERVICE_BYTES, BudgetClass::Essential)?;
        Ok(Arc::new(Self {
            incoming: Mutex::new(None),
            outgoing: Mutex::new(SendWindow {
                grant: None,
                reserved: 0,
                issued: 0,
                progress_reserved: 0,
                progress_issued: 0,
            }),
            writer_changed,
            usable: Notify::new(),
            activation,
            has_data,
            budget,
            _service: service,
            storage,
        }))
    }

    fn install(
        &self,
        capacity: usize,
        progress_wire: usize,
        progress_decoded: usize,
    ) -> Result<(), CheckedFailure> {
        let backing = self.budget.try_reserve(capacity, BudgetClass::Inbound)?;
        let progress_backing = self
            .budget
            .try_reserve(progress_wire, BudgetClass::ProgressInbound)?;
        let metadata: Arc<dyn Send + Sync> = self.storage.clone();
        let pool = ReceivePool::new(
            backing,
            Arc::clone(&metadata),
            Arc::clone(&self.writer_changed),
        );
        let progress_pool =
            ReceivePool::new(progress_backing, metadata, Arc::clone(&self.writer_changed));
        let mut incoming = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        if incoming.is_some() {
            return Err(CheckedFailure::Protocol(
                "checked receive window installed twice",
            ));
        }
        *incoming = Some(LocalWindow {
            pool,
            progress_pool,
            progress_decoded,
        });
        Ok(())
    }

    fn local_update(&self) -> Result<Option<CreditUpdate>, CheckedFailure> {
        if self.activation.load(Ordering::Acquire) != 2 {
            return Ok(None);
        }
        let incoming = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        let incoming = incoming.as_ref().ok_or(CheckedFailure::Protocol(
            "checked receive window is missing",
        ))?;
        let credit = incoming
            .pool
            .credit()
            .map_err(|_| CheckedFailure::Protocol("checked receive-credit counter overflow"))?;
        let progress_credit = incoming
            .progress_pool
            .credit()
            .map_err(|_| CheckedFailure::Protocol("checked progress-credit counter overflow"))?;
        Ok(Some(CreditUpdate {
            capacity: credit.capacity,
            progress_wire: progress_credit.capacity,
            progress_decoded: incoming.progress_decoded,
            returned: credit.returned,
            progress_returned: progress_credit.returned,
        }))
    }

    fn accept_update(&self, update: CreditUpdate) -> Result<(), CheckedFailure> {
        let mut state = self.outgoing.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(prior) = state.grant {
            if update.capacity != prior.capacity
                || update.progress_wire != prior.progress_wire
                || update.progress_decoded != prior.progress_decoded
                || update.returned < prior.returned
                || update.progress_returned < prior.progress_returned
            {
                return Err(CheckedFailure::Protocol(
                    "checked peer changed its credit grant",
                ));
            }
        } else if update.returned != 0 || update.progress_returned != 0 {
            return Err(CheckedFailure::Protocol(
                "checked initial credit has a return count",
            ));
        }
        if update.returned > state.issued || update.progress_returned > state.progress_issued {
            return Err(CheckedFailure::Protocol(
                "checked peer returned unissued credit",
            ));
        }
        state.grant = Some(update);
        drop(state);
        self.usable.notify_waiters();
        self.budget.wake_workers();
        Ok(())
    }

    fn remote(&self) -> Option<CreditUpdate> {
        self.outgoing
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .grant
    }

    fn reserve(
        self: &Arc<Self>,
        amount: usize,
        is_progress: bool,
    ) -> Result<SendPermit, BudgetError> {
        let mut state = self.outgoing.lock().unwrap_or_else(|e| e.into_inner());
        let grant = state.grant.ok_or(BudgetError::Exhausted)?;
        let (cap, issued, returned, reserved) = if is_progress {
            (
                grant.progress_wire,
                state.progress_issued,
                grant.progress_returned,
                &mut state.progress_reserved,
            )
        } else {
            (
                grant.capacity,
                state.issued,
                grant.returned,
                &mut state.reserved,
            )
        };
        if amount > cap {
            return Err(BudgetError::TooLarge {
                requested: amount,
                limit: cap,
            });
        }
        let outstanding = usize::try_from(issued - returned).map_err(|_| BudgetError::Closed)?;
        if amount > cap - outstanding - *reserved {
            return Err(BudgetError::Exhausted);
        }
        *reserved += amount;
        Ok(SendPermit {
            credits: Arc::clone(self),
            amount,
            is_progress,
            committed: false,
        })
    }

    fn receive(&self, length: usize, is_progress: bool) -> Result<LeasedBytes, CheckedFailure> {
        if self.activation.load(Ordering::Acquire) != 2 {
            return Err(CheckedFailure::Protocol(
                "checked data preceded receive-window activation",
            ));
        }
        let incoming = self.incoming.lock().unwrap_or_else(|e| e.into_inner());
        let window = incoming.as_ref().ok_or(CheckedFailure::Protocol(
            "checked receive window is missing",
        ))?;
        let pool = if is_progress {
            &window.progress_pool
        } else {
            &window.pool
        };
        pool.try_bytes(length).map_err(|error| match error {
            BudgetError::Closed => CheckedFailure::Budget(error),
            _ => CheckedFailure::Protocol("checked peer exceeded its receive credit"),
        })
    }

    async fn wait_ready(&self, cancel: &CancellationToken) -> Result<(), CheckedFailure> {
        loop {
            let usable = self.usable.notified();
            tokio::pin!(usable);
            usable.as_mut().enable();
            if self.remote().is_some() {
                return Ok(());
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(CheckedFailure::PeerClosed),
                _ = usable => {}
            }
        }
    }
}

struct SendPermit {
    credits: Arc<PeerCredits>,
    amount: usize,
    is_progress: bool,
    committed: bool,
}

impl SendPermit {
    fn commit(mut self) -> Result<(), CheckedFailure> {
        let mut guard = self
            .credits
            .outgoing
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let state = &mut *guard;
        let (issued_slot, reserved_slot) = if self.is_progress {
            (&mut state.progress_issued, &mut state.progress_reserved)
        } else {
            (&mut state.issued, &mut state.reserved)
        };
        let issued = u64::try_from(self.amount)
            .ok()
            .and_then(|amount| issued_slot.checked_add(amount))
            .ok_or(CheckedFailure::Protocol(
                "checked issued-credit counter overflow",
            ))?;
        *reserved_slot -= self.amount;
        *issued_slot = issued;
        self.committed = true;
        Ok(())
    }
}

impl Drop for SendPermit {
    fn drop(&mut self) {
        if !self.committed {
            let mut state = self
                .credits
                .outgoing
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if self.is_progress {
                state.progress_reserved -= self.amount;
            } else {
                state.reserved -= self.amount;
            }
            drop(state);
            self.credits.usable.notify_waiters();
            self.credits.budget.wake_workers();
        }
    }
}

pub(crate) struct CheckedFrame {
    bytes: LeasedBytes,
    credit: Option<SendPermit>,
}

impl CheckedFrame {
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        self.bytes.as_mut_slice()
    }
}

impl From<LeasedBytes> for CheckedFrame {
    fn from(bytes: LeasedBytes) -> Self {
        Self {
            bytes,
            credit: None,
        }
    }
}

struct DeliveryState {
    outstanding: AtomicUsize,
    sealed: AtomicBool,
    fence_inbox: Mutex<Option<std::sync::Weak<Inbox>>>,
}

impl DeliveryState {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            outstanding: AtomicUsize::new(0),
            sealed: AtomicBool::new(false),
            fence_inbox: Mutex::new(None),
        })
    }

    fn attach_fence_inbox(&self, inbox: &Arc<Inbox>) {
        *self.fence_inbox.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::downgrade(inbox));
    }

    fn is_empty(&self) -> bool {
        self.outstanding.load(Ordering::Acquire) == 0
    }

    fn register(self: &Arc<Self>) -> DeliveryGuard {
        self.outstanding.fetch_add(1, Ordering::AcqRel);
        DeliveryGuard(Arc::clone(self))
    }
}

struct DeliveryGuard(Arc<DeliveryState>);

impl Drop for DeliveryGuard {
    fn drop(&mut self) {
        if self.0.outstanding.fetch_sub(1, Ordering::AcqRel) == 1 {
            let inbox = self
                .0
                .fence_inbox
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .as_ref()
                .and_then(std::sync::Weak::upgrade);
            if let Some(inbox) = inbox {
                inbox.notify_ready();
            }
        }
    }
}

/// The wire allocation and its delivery obligation move together.
pub(crate) struct CheckedPayload {
    bytes: LeasedBytes,
    _delivery: Option<DeliveryGuard>,
}

impl CheckedPayload {
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.bytes.as_slice()
    }
}

struct InboxState {
    queue: LinkedList<CheckedPayload>,
    closed: bool,
    receiver_alive: bool,
    data_closed: bool,
    progress_sealed: bool,
    progress_ended: bool,
    wake: Option<WakeHandle>,
    signal: Option<Arc<Notify>>,
}

struct Inbox {
    state: Mutex<InboxState>,
    changed: Notify,
    tasks: CheckedTasks,
    delivery_gate: Option<Arc<DeliveryState>>,
    _storage: Arc<SessionStorage>,
}

impl Inbox {
    fn new(
        tasks: CheckedTasks,
        storage: Arc<SessionStorage>,
        delivery_gate: Option<Arc<DeliveryState>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(InboxState {
                queue: LinkedList::new(),
                closed: false,
                receiver_alive: true,
                data_closed: false,
                progress_sealed: false,
                progress_ended: false,
                wake: None,
                signal: None,
            }),
            changed: Notify::new(),
            tasks,
            delivery_gate,
            _storage: storage,
        })
    }

    fn is_gated(&self) -> bool {
        self.delivery_gate
            .as_ref()
            .is_some_and(|gate| !gate.is_empty())
    }

    fn notify_ready(&self) {
        let (wake, signal) = {
            let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            (state.wake.clone(), state.signal.clone())
        };
        self.changed.notify_waiters();
        if let Some(wake) = wake {
            wake.notify();
        }
        if let Some(signal) = signal {
            signal.notify_one();
        }
    }

    fn send(&self, channel: u64, payload: CheckedPayload) -> Result<(), CheckedFailure> {
        let (wake, signal) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if !state.receiver_alive
                && (DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&channel)
                && payload.as_slice() == [0xff]
            {
                // A finished operator can release its pull endpoint before
                // the peer's close arrives. The marker carries no data.
                return Ok(());
            }
            if state.closed || !state.receiver_alive {
                return Err(CheckedFailure::Protocol(
                    "checked route receiver was dropped",
                ));
            }
            // The payload's slot reservation was acquired before this node is
            // allocated. Linked-list nodes are freed on dequeue, so no queue
            // capacity remains hidden after the payload lease is released.
            state.queue.push_back(payload);
            (state.wake.clone(), state.signal.clone())
        };
        self.changed.notify_one();
        if let Some(wake) = wake {
            wake.notify();
        }
        if let Some(signal) = signal {
            signal.notify_one();
        }
        Ok(())
    }

    fn record_payload(&self, channel: u64, bytes: &[u8]) -> Result<(), CheckedFailure> {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if (DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&channel) {
            if state.data_closed {
                return Err(CheckedFailure::Protocol(
                    "checked data arrived after channel close",
                ));
            }
            if bytes == [0xff] {
                state.data_closed = true;
            }
        } else if (PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel) {
            let count = if bytes.len() == 8 {
                Some(u32::from_le_bytes(bytes[..4].try_into().unwrap()))
            } else {
                None
            };
            match count {
                Some(value) if value == u32::MAX - 2 && !state.progress_sealed => {
                    state.progress_sealed = true;
                }
                Some(value)
                    if value == u32::MAX && state.progress_sealed && !state.progress_ended =>
                {
                    state.progress_ended = true;
                }
                Some(value) if value == u32::MAX - 1 => {}
                _ if state.progress_sealed => {
                    return Err(CheckedFailure::Protocol(
                        "checked progress arrived after its seal",
                    ));
                }
                _ => {}
            }
        }
        Ok(())
    }

    fn ended(&self, channel: u64) -> bool {
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if (DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&channel) {
            state.data_closed
        } else if (PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel) {
            state.progress_sealed && state.progress_ended
        } else {
            true
        }
    }

    fn close(&self) {
        let (wake, signal) = {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
            state.closed = true;
            (state.wake.clone(), state.signal.clone())
        };
        self.changed.notify_waiters();
        if let Some(wake) = wake {
            wake.notify();
        }
        if let Some(signal) = signal {
            signal.notify_one();
        }
    }
}

/// Single-consumer checked route. Unlike the public legacy receiver, its
/// payload retains the reservation through dequeue and decode.
pub(crate) struct CheckedReceiver {
    inbox: Arc<Inbox>,
}

impl CheckedReceiver {
    pub(crate) fn set_wake(&self, wake: WakeHandle) {
        let notify = {
            let mut state = self.inbox.state.lock().unwrap_or_else(|e| e.into_inner());
            state.wake = Some(wake.clone());
            !state.queue.is_empty() || state.closed
        };
        if notify {
            wake.notify();
        }
    }

    pub(crate) fn set_signal(&self, signal: Arc<Notify>) {
        let notify = {
            let mut state = self.inbox.state.lock().unwrap_or_else(|e| e.into_inner());
            state.signal = Some(Arc::clone(&signal));
            !state.queue.is_empty() || state.closed
        };
        if notify {
            signal.notify_one();
        }
    }

    pub(crate) fn try_recv(&self) -> Result<CheckedPayload, std::sync::mpsc::TryRecvError> {
        let mut state = self.inbox.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.queue.is_empty() && self.inbox.is_gated() {
            return Err(std::sync::mpsc::TryRecvError::Empty);
        }
        match state.queue.pop_front() {
            Some(payload) => Ok(payload),
            None if state.closed => Err(std::sync::mpsc::TryRecvError::Disconnected),
            None => Err(std::sync::mpsc::TryRecvError::Empty),
        }
    }

    pub(crate) async fn recv(&mut self) -> Option<CheckedPayload> {
        loop {
            let changed = self.inbox.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.try_recv() {
                Ok(payload) => return Some(payload),
                Err(std::sync::mpsc::TryRecvError::Disconnected) => return None,
                Err(std::sync::mpsc::TryRecvError::Empty) => {}
            }
            let cancel = self.inbox.tasks.cancellation();
            tokio::select! {
                _ = cancel.cancelled() => return None,
                _ = changed => {}
            }
        }
    }
}

impl Drop for CheckedReceiver {
    fn drop(&mut self) {
        let pending = {
            let mut state = self.inbox.state.lock().unwrap_or_else(|e| e.into_inner());
            state.receiver_alive = false;
            !state.queue.is_empty()
        };
        if pending && !self.inbox.tasks.closing().is_cancelled() {
            self.inbox.tasks.fail(CheckedFailure::Protocol(
                "checked route dropped pending frames",
            ));
        }
        self.inbox.changed.notify_waiters();
    }
}

struct OutboundFrame {
    channel_id: u64,
    payload: LeasedBytes,
    receipt: Option<oneshot::Sender<Result<(), CheckedFailure>>>,
}

struct OutboxState {
    control: LinkedList<OutboundFrame>,
    fifo: LinkedList<OutboundFrame>,
    normal_sealed: bool,
    closed: bool,
}

struct Outbox {
    state: Mutex<OutboxState>,
    changed: Arc<Notify>,
}

impl Outbox {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(OutboxState {
                control: LinkedList::new(),
                fifo: LinkedList::new(),
                normal_sealed: false,
                closed: false,
            }),
            changed: Arc::new(Notify::new()),
        })
    }

    fn close(&self) {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).closed = true;
        self.changed.notify_waiters();
    }
}

/// A flush receipt resolves only after the actual writer flushed the frame.
pub(crate) struct WriteReceipt {
    receiver: oneshot::Receiver<Result<(), CheckedFailure>>,
    _lease: BudgetLease,
}

impl WriteReceipt {
    pub(crate) async fn wait(self) -> Result<(), CheckedFailure> {
        let result = self
            .receiver
            .await
            .unwrap_or(Err(CheckedFailure::PeerClosed));
        drop(self._lease);
        result
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CheckedLane {
    /// Data; admission stops when producers are sealed.
    Normal,
    /// Progress uses its own share but the same ordered payload lane.
    Progress,
    /// Close, seal, FIFO fence and FIFO acknowledgement.
    FifoMarker,
    /// Priority control; never delivery evidence.
    Control,
}

/// One peer's normal, marker and control producers use the same writer.
#[derive(Clone)]
pub(crate) struct CheckedSender {
    peer_id: Arc<str>,
    outbox: Arc<Outbox>,
    budget: CheckedBudget,
    tasks: CheckedTasks,
    _storage: Arc<SessionStorage>,
    max_frame: usize,
    max_control: usize,
    credits: Arc<PeerCredits>,
}

impl CheckedSender {
    pub(crate) fn peer(&self) -> &str {
        &self.peer_id
    }

    pub(crate) fn max_frame(&self) -> usize {
        let local = self.max_frame.min(
            self.budget
                .maximum(BudgetClass::Normal)
                .saturating_sub(FRAME_SLOT_BYTES),
        );
        self.credits.remote().map_or(local, |grant| {
            local.min(grant.capacity.saturating_sub(FRAME_SLOT_BYTES))
        })
    }

    pub(crate) fn max_progress_frame(&self) -> usize {
        let local = self.max_frame.min(
            self.budget
                .maximum(BudgetClass::Progress)
                .saturating_sub(FRAME_SLOT_BYTES),
        );
        self.credits.remote().map_or(local, |grant| {
            local.min(grant.progress_wire.saturating_sub(FRAME_SLOT_BYTES))
        })
    }

    pub(crate) fn max_progress_decoded(&self) -> Result<usize, BudgetError> {
        self.credits
            .remote()
            .map(|grant| grant.progress_decoded)
            .ok_or(BudgetError::Exhausted)
    }

    pub(crate) fn try_bytes(
        &self,
        length: usize,
        lane: CheckedLane,
    ) -> Result<CheckedFrame, BudgetError> {
        if matches!(lane, CheckedLane::Normal | CheckedLane::Progress)
            && self.credits.remote().is_none()
        {
            return Err(BudgetError::Exhausted);
        }
        let max = match lane {
            CheckedLane::Normal => self.max_frame(),
            CheckedLane::Progress => self.max_progress_frame(),
            CheckedLane::FifoMarker | CheckedLane::Control => self.max_control.min(
                self.budget
                    .maximum(BudgetClass::Essential)
                    .saturating_sub(FRAME_SLOT_BYTES),
            ),
        };
        if length > max {
            return Err(BudgetError::TooLarge {
                requested: length,
                limit: max,
            });
        }
        let credit = if matches!(lane, CheckedLane::Normal | CheckedLane::Progress) {
            let is_progress = lane == CheckedLane::Progress;
            let amount = length
                .checked_add(FRAME_SLOT_BYTES)
                .ok_or(BudgetError::TooLarge {
                    requested: usize::MAX,
                    limit: max,
                })?;
            Some(self.credits.reserve(amount, is_progress)?)
        } else {
            None
        };
        let bytes = self.budget.try_bytes(
            length,
            match lane {
                CheckedLane::Normal => BudgetClass::Normal,
                CheckedLane::Progress => BudgetClass::Progress,
                CheckedLane::FifoMarker | CheckedLane::Control => BudgetClass::Essential,
            },
        )?;
        Ok(CheckedFrame { bytes, credit })
    }

    /// Enqueue without waiting. The caller retains the original envelope on
    /// budget pressure; the leased encoded bytes can simply be dropped.
    pub(crate) fn enqueue(
        &self,
        channel_id: u64,
        payload: impl Into<CheckedFrame>,
        lane: CheckedLane,
        receipt: bool,
    ) -> Result<Option<WriteReceipt>, CheckedFailure> {
        let mut payload = payload.into();
        let class = match lane {
            CheckedLane::Normal => BudgetClass::Normal,
            CheckedLane::Progress => BudgetClass::Progress,
            CheckedLane::FifoMarker | CheckedLane::Control => BudgetClass::Essential,
        };
        if !payload.bytes.belongs_to(&self.budget, class) {
            return Err(CheckedFailure::Protocol(
                "checked payload has the wrong reservation",
            ));
        }
        if matches!(lane, CheckedLane::Normal | CheckedLane::Progress)
            && !payload.credit.as_ref().is_some_and(|permit| {
                Arc::ptr_eq(&permit.credits, &self.credits)
                    && permit.is_progress == (lane == CheckedLane::Progress)
            })
        {
            return Err(CheckedFailure::Protocol(
                "checked payload frame has no peer credit",
            ));
        }
        if (lane == CheckedLane::Control) != (channel_id == CONTROL_CHANNEL_ID) {
            return Err(CheckedFailure::Protocol("invalid checked control lane"));
        }
        let bytes = payload.bytes.as_slice();
        let marker = ((DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&channel_id)
            && bytes == [0xff])
            || ((PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel_id)
                && bytes.len() == 8
                && u32::from_le_bytes(bytes[..4].try_into().unwrap()) >= u32::MAX - 3);
        let fifo_evidence =
            channel_id == CHECKED_FIFO_CHANNEL_ID || channel_id == CHECKED_FIFO_ACK_CHANNEL_ID;
        if (matches!(lane, CheckedLane::Normal | CheckedLane::Progress)
            && (fifo_evidence || marker))
            || (lane == CheckedLane::Progress
                && !(PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel_id))
            || (lane == CheckedLane::FifoMarker && !fifo_evidence && !marker)
        {
            return Err(CheckedFailure::Protocol("invalid checked FIFO lane"));
        }
        let max = match lane {
            CheckedLane::Normal => self.max_frame(),
            CheckedLane::Progress => self.max_progress_frame(),
            CheckedLane::FifoMarker | CheckedLane::Control => self.max_control,
        };
        if payload.bytes.len() > max {
            return Err(CheckedFailure::FrameTooLarge {
                size: payload.bytes.len(),
                max,
            });
        }
        let (receipt_tx, receipt_rx) = if receipt {
            let lease = self.budget.try_reserve(RECEIPT_BYTES, class)?;
            let (tx, rx) = oneshot::channel();
            (
                Some(tx),
                Some(WriteReceipt {
                    receiver: rx,
                    _lease: lease,
                }),
            )
        } else {
            (None, None)
        };
        self.tasks.with_admission(|| {
            let mut state = self.outbox.state.lock().unwrap_or_else(|e| e.into_inner());
            if state.closed
                || (matches!(lane, CheckedLane::Normal | CheckedLane::Progress)
                    && state.normal_sealed)
            {
                return Err(CheckedFailure::Budget(BudgetError::Closed));
            }
            if let Some(credit) = payload.credit.take() {
                credit.commit()?;
            }
            let frame = OutboundFrame {
                channel_id,
                payload: payload.bytes,
                receipt: receipt_tx,
            };
            if lane == CheckedLane::Control {
                state.control.push_back(frame);
            } else {
                state.fifo.push_back(frame);
            }
            Ok(())
        })?;
        self.outbox.changed.notify_one();
        Ok(receipt_rx)
    }

    pub(crate) fn seal_normal(&self) {
        self.outbox
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .normal_sealed = true;
    }
}

struct PeerState {
    sender: CheckedSender,
    eof: Arc<PeerEof>,
}

struct PeerEof {
    expected: AtomicBool,
    observed: watch::Sender<bool>,
    changed: Notify,
    signal: Mutex<Option<Arc<Notify>>>,
}

impl PeerEof {
    fn new() -> Arc<Self> {
        let (observed, _) = watch::channel(false);
        Arc::new(Self {
            expected: AtomicBool::new(false),
            observed,
            changed: Notify::new(),
            signal: Mutex::new(None),
        })
    }

    fn set_signal(&self, signal: Arc<Notify>) {
        *self.signal.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::clone(&signal));
        if *self.observed.borrow() {
            signal.notify_one();
        }
    }

    fn mark_observed(&self) {
        self.observed.send_replace(true);
        if let Some(signal) = self
            .signal
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .as_ref()
        {
            signal.notify_one();
        }
    }

    async fn wait_expected(&self, cancel: &CancellationToken) -> Result<(), CheckedFailure> {
        loop {
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.expected.load(Ordering::Acquire) {
                return Ok(());
            }
            tokio::select! {
                _ = cancel.cancelled() => return Ok(()),
                _ = changed => {}
            }
        }
    }
}

type ReaderRoutes = Vec<(u64, Arc<Inbox>)>;
type ReceiverSlot = (u64, Option<CheckedReceiver>);

pub(crate) struct CheckedPeerReceivers {
    slots: Vec<ReceiverSlot>,
    _storage: Arc<SessionStorage>,
}

impl CheckedPeerReceivers {
    pub(crate) fn remove(&mut self, channel: &u64) -> Option<CheckedReceiver> {
        let index = self
            .slots
            .binary_search_by_key(channel, |(id, _)| *id)
            .ok()?;
        self.slots[index].1.take()
    }
}

/// One fixed slot per registered route, including the control and fence lanes.
pub(crate) struct CheckedReceivers {
    peers: Vec<(Arc<str>, CheckedPeerReceivers)>,
    _storage: Arc<SessionStorage>,
}

impl CheckedReceivers {
    pub(crate) fn get_mut(&mut self, peer: &str) -> Option<&mut CheckedPeerReceivers> {
        self.peers
            .iter_mut()
            .find_map(|(id, routes)| (id.as_ref() == peer).then_some(routes))
    }

    #[cfg(test)]
    fn remove(&mut self, peer: &str) -> Option<CheckedPeerReceivers> {
        let index = self.peers.iter().position(|(id, _)| id.as_ref() == peer)?;
        Some(self.peers.swap_remove(index).1)
    }
}

pub(crate) struct CheckedSession {
    peers: Vec<PeerState>,
    activation: Arc<AtomicU8>,
    _storage: Arc<SessionStorage>,
}

struct SessionStorage {
    _metadata: BudgetLease,
}

impl CheckedSession {
    /// Reserve room for simultaneous inbound/outbound control, channel
    /// markers, and FIFO fences without adding a second byte grant.
    pub(crate) fn essential_reserve(
        peers: usize,
        routes: usize,
        max_control: usize,
    ) -> Option<usize> {
        let control = max_control
            .checked_add(FRAME_SLOT_BYTES)?
            .checked_add(RECEIPT_BYTES)?;
        // Per-route close, seal and EOS do not request writer receipts.
        // At most four markers can coexist per route (outbound + inbound seal and EOS).
        let marker = 8usize.checked_add(FRAME_SLOT_BYTES)?;
        peers
            .checked_mul(8)?
            .checked_mul(control)?
            .checked_add(routes.checked_mul(4)?.checked_mul(marker)?)?
            .checked_add(peers.checked_mul(4)?.checked_mul(control)?)?
            .checked_add(peers.checked_mul(CREDIT_SERVICE_BYTES)?)
    }

    /// Reserve route and queue metadata before building them or starting a
    /// reader or writer. Every spawned task is registered with `tasks`.
    pub(crate) fn new<R, W>(
        dataflow_id: DataflowId,
        connections: Vec<PeerConnection<R, W>>,
        registrations: &[ChannelRegistration],
        max_frame: usize,
        max_control: usize,
        tasks: &CheckedTasks,
        runtime: &tokio::runtime::Handle,
    ) -> Result<(Self, CheckedReceivers), CheckedFailure>
    where
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        if max_frame < 8
            || max_control < CREDIT_SIZE
            || max_frame > MAX_MESSAGE_SIZE
            || max_control > MAX_MESSAGE_SIZE
        {
            return Err(CheckedFailure::Protocol("invalid checked frame limits"));
        }
        for (index, connection) in connections.iter().enumerate() {
            if connections[..index]
                .iter()
                .any(|other| other.node_id == connection.node_id)
            {
                return Err(CheckedFailure::Protocol("duplicate checked peer"));
            }
        }
        for (index, route) in registrations.iter().enumerate() {
            if route.channel_id < PROGRESS_CHANNEL_BASE
                || route.channel_id >= RESERVED_CHANNEL_BASE
                || !connections
                    .iter()
                    .any(|peer| peer.node_id == route.peer_node_id)
                || registrations[..index].iter().any(|prior| {
                    prior.peer_node_id == route.peer_node_id && prior.channel_id == route.channel_id
                })
            {
                return Err(CheckedFailure::Protocol("invalid checked route"));
            }
        }

        let arc_header = 2 * size_of::<usize>();
        let peer_names = connections.iter().try_fold(0usize, |total, peer| {
            peer.node_id
                .len()
                .checked_add(arc_header + size_of::<usize>() - 1)?
                .checked_add(peer.node_id.capacity())?
                .checked_add(total)
        });
        let route_count = connections
            .len()
            .checked_mul(3)
            .and_then(|reserved| reserved.checked_add(registrations.len()));
        let route_bytes = size_of::<(u64, Arc<Inbox>)>()
            + size_of::<ReceiverSlot>()
            + size_of::<Inbox>()
            + arc_header
            + std::mem::align_of::<Inbox>()
            - 1;
        // The per-peer allowance covers watch, credit, delivery and outbox
        // state plus Arc/Notify backing. Inbox and route backing are charged
        // separately above.
        let peer_bytes = size_of::<PeerState>()
            + size_of::<(Arc<str>, CheckedPeerReceivers)>()
            + size_of::<Outbox>()
            + size_of::<PeerCredits>()
            + size_of::<PeerEof>()
            + size_of::<DeliveryState>()
            + 6 * (arc_header + 64);
        let shared_bytes = 2 * arc_header + size_of::<SessionStorage>() + size_of::<usize>();
        let metadata_bytes = connections
            .len()
            .checked_mul(peer_bytes)
            .and_then(|bytes| route_count?.checked_mul(route_bytes)?.checked_add(bytes))
            .and_then(|bytes| peer_names?.checked_add(bytes))
            .and_then(|bytes| bytes.checked_add(shared_bytes))
            .ok_or(CheckedFailure::Protocol("checked route metadata overflow"))?;
        let metadata = tasks
            .budget()
            .try_reserve(metadata_bytes, BudgetClass::Metadata)?;
        let required = Self::essential_reserve(connections.len(), registrations.len(), max_control)
            .ok_or(CheckedFailure::Protocol("checked control reserve overflow"))?;
        if required > tasks.budget().snapshot().essential_reserve {
            return Err(CheckedFailure::Protocol(
                "checked control and marker reserve is too small",
            ));
        }
        let storage = Arc::new(SessionStorage {
            _metadata: metadata,
        });
        let activation = Arc::new(AtomicU8::new(0));

        let mut peers = Vec::with_capacity(connections.len());
        let mut receivers = Vec::with_capacity(connections.len());
        for connection in connections {
            let peer_id: Arc<str> = Arc::from(connection.node_id.as_str());
            let outbox = Outbox::new();
            let eof = PeerEof::new();
            let credits = PeerCredits::new(
                Arc::clone(&outbox.changed),
                Arc::clone(&activation),
                registrations.iter().any(|route| {
                    route.peer_node_id.as_str() == peer_id.as_ref()
                        && (DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&route.channel_id)
                }),
                tasks.budget().clone(),
                Arc::clone(&storage),
            )?;
            let sender = CheckedSender {
                peer_id: Arc::clone(&peer_id),
                outbox: Arc::clone(&outbox),
                budget: tasks.budget().clone(),
                tasks: tasks.clone(),
                _storage: Arc::clone(&storage),
                max_frame,
                max_control,
                credits: Arc::clone(&credits),
            };
            let user_channels = registrations
                .iter()
                .filter(|route| route.peer_node_id.as_str() == peer_id.as_ref());
            let route_count = 3 + user_channels.clone().count();
            let mut routes = Vec::with_capacity(route_count);
            let mut slots = Vec::with_capacity(route_count);
            let delivery = DeliveryState::new();
            let channels = std::iter::once(CONTROL_CHANNEL_ID)
                .chain(std::iter::once(CHECKED_FIFO_CHANNEL_ID))
                .chain(std::iter::once(CHECKED_FIFO_ACK_CHANNEL_ID))
                .chain(user_channels.map(|route| route.channel_id));
            for channel in channels {
                let gate = (channel == CHECKED_FIFO_CHANNEL_ID).then(|| Arc::clone(&delivery));
                let inbox = Inbox::new(tasks.clone(), Arc::clone(&storage), gate);
                if channel == CHECKED_FIFO_CHANNEL_ID {
                    delivery.attach_fence_inbox(&inbox);
                }
                slots.push((
                    channel,
                    Some(CheckedReceiver {
                        inbox: Arc::clone(&inbox),
                    }),
                ));
                routes.push((channel, inbox));
            }
            slots.sort_unstable_by_key(|(id, _)| *id);
            routes.sort_unstable_by_key(|(id, _)| *id);
            tasks.spawn(
                runtime,
                "checked writer",
                checked_writer(
                    dataflow_id,
                    connection.writer,
                    outbox,
                    Arc::clone(&credits),
                    tasks.clone(),
                    Arc::clone(&storage),
                ),
            )?;
            tasks.spawn(
                runtime,
                "checked reader",
                checked_reader(
                    dataflow_id,
                    connection.reader,
                    (routes, delivery),
                    Arc::clone(&eof),
                    (max_frame, max_control),
                    credits,
                    tasks.clone(),
                    Arc::clone(&storage),
                ),
            )?;
            peers.push(PeerState { sender, eof });
            receivers.push((
                peer_id,
                CheckedPeerReceivers {
                    slots,
                    _storage: Arc::clone(&storage),
                },
            ));
        }
        Ok((
            Self {
                peers,
                activation,
                _storage: Arc::clone(&storage),
            },
            CheckedReceivers {
                peers: receivers,
                _storage: storage,
            },
        ))
    }

    pub(crate) fn sender(&self, peer: &str) -> Option<CheckedSender> {
        self.peer(peer).map(|state| state.sender.clone())
    }

    fn peer(&self, peer: &str) -> Option<&PeerState> {
        self.peers.iter().find(|state| state.sender.peer() == peer)
    }

    /// Call after all persistent run metadata is reserved, before workers or
    /// normal source pumps start. A failed initialization is not retryable.
    pub(crate) fn initialize_receive_windows(&self) -> Result<(), CheckedFailure> {
        self.activation
            .compare_exchange(0, 1, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| CheckedFailure::Protocol("checked receive windows already initialized"))?;
        let result = (|| {
            let Some(first) = self.peers.first() else {
                return Ok(());
            };
            let budget = &first.sender.budget;
            let data_peers = self
                .peers
                .iter()
                .filter(|peer| peer.sender.credits.has_data)
                .count();
            let capacity = budget.maximum(BudgetClass::Inbound) / data_peers.max(1);
            let progress_wire = budget.maximum(BudgetClass::ProgressInbound) / self.peers.len();
            let progress_decoded = budget.maximum(BudgetClass::ProgressDecoded) / self.peers.len();
            if data_peers != 0 && capacity <= FRAME_SLOT_BYTES {
                return Err(CheckedFailure::Budget(BudgetError::TooLarge {
                    requested: FRAME_SLOT_BYTES + 1,
                    limit: capacity,
                }));
            }
            for peer in &self.peers {
                peer.sender.credits.install(
                    if peer.sender.credits.has_data {
                        capacity
                    } else {
                        0
                    },
                    progress_wire,
                    progress_decoded,
                )?;
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.activation.store(3, Ordering::Release);
            if let Some(peer) = self.peers.first() {
                peer.sender.tasks.fail(error.clone());
            }
            return Err(error);
        }
        self.activation.store(2, Ordering::Release);
        for peer in &self.peers {
            peer.sender.outbox.changed.notify_one();
        }
        Ok(())
    }

    /// Credit is storage admission only, not peer readiness or delivery proof.
    pub(crate) async fn receive_windows_ready(&self) -> Result<(), CheckedFailure> {
        if self.activation.load(Ordering::Acquire) != 2 {
            return Err(CheckedFailure::Protocol(
                "checked receive windows are not active",
            ));
        }
        for peer in &self.peers {
            peer.sender
                .credits
                .wait_ready(&peer.sender.tasks.cancellation())
                .await?;
        }
        Ok(())
    }

    /// Validate the advertised common frame cap after all persistent run
    /// metadata and tasks have been registered, before activating workers.
    pub(crate) fn validate_frame_capacity(&self) -> Result<(), CheckedFailure> {
        if self.activation.load(Ordering::Acquire) != 2 {
            return Err(CheckedFailure::Protocol(
                "checked receive windows are not active",
            ));
        }
        for state in &self.peers {
            let sender = &state.sender;
            if sender.credits.remote().is_none() {
                return Err(CheckedFailure::Protocol("checked peer credit is not ready"));
            }
            if sender.max_frame > sender.max_frame()
                && sender
                    .credits
                    .remote()
                    .is_some_and(|grant| grant.capacity != 0)
            {
                return Err(CheckedFailure::FrameTooLarge {
                    size: sender.max_frame,
                    max: sender.max_frame(),
                });
            }
        }
        Ok(())
    }

    /// EOF may follow a final packet before its dispatcher has consumed it.
    pub(crate) fn subscribe_eof(&self, peer: &str) -> Option<watch::Receiver<bool>> {
        self.peer(peer).map(|peer| peer.eof.observed.subscribe())
    }

    pub(crate) fn set_eof_signal(&self, peer: &str, signal: Arc<Notify>) -> bool {
        if let Some(peer) = self.peer(peer) {
            peer.eof.set_signal(signal);
            true
        } else {
            false
        }
    }

    /// The lifecycle calls this only after the required inbound evidence.
    pub(crate) fn expect_eof(&self, peer: &str) -> Result<(), CheckedFailure> {
        let state = self
            .peer(peer)
            .ok_or(CheckedFailure::Protocol("unknown checked peer"))?;
        state.eof.expected.store(true, Ordering::Release);
        state.eof.changed.notify_waiters();
        Ok(())
    }
}

async fn checked_writer<W: AsyncWrite + Unpin>(
    dataflow_id: DataflowId,
    mut writer: W,
    outbox: Arc<Outbox>,
    credits: Arc<PeerCredits>,
    tasks: CheckedTasks,
    _storage: Arc<SessionStorage>,
) -> Result<(), CheckedFailure> {
    let closing = tasks.closing();
    let mut announced = None;
    let mut credit_turn = true;
    loop {
        let changed = outbox.changed.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        let (frame, closed) = {
            let mut state = outbox.state.lock().unwrap_or_else(|e| e.into_inner());
            let frame = state.control.pop_front();
            (frame, state.closed)
        };
        if let Some(mut frame) = frame {
            let result = write_frame(&mut writer, dataflow_id, &frame).await;
            if let Some(receipt) = frame.receipt.take() {
                let _ = receipt.send(result.clone());
            }
            result?;
            continue;
        }
        if credit_turn {
            let update = credits.local_update()?;
            if let Some(current) = update
                && update != announced
            {
                let bytes = current.encode()?;
                write_payload(&mut writer, dataflow_id, CHECKED_CREDIT_CHANNEL_ID, &bytes).await?;
                announced = update;
                credit_turn = false;
                continue;
            }
        }
        let frame = outbox
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .fifo
            .pop_front();
        credit_turn = true;
        if let Some(mut frame) = frame {
            let result = write_frame(&mut writer, dataflow_id, &frame).await;
            if let Some(receipt) = frame.receipt.take() {
                let _ = receipt.send(result.clone());
            }
            result?;
        } else if credits.local_update()? != announced {
            continue;
        } else if closed {
            writer.shutdown().await.map_err(io_failure)?;
            return Ok(());
        } else {
            tokio::select! {
                _ = closing.cancelled() => outbox.close(),
                _ = changed => {}
            }
        }
    }
}

async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    dataflow_id: DataflowId,
    frame: &OutboundFrame,
) -> Result<(), CheckedFailure> {
    write_payload(
        writer,
        dataflow_id,
        frame.channel_id,
        frame.payload.as_slice(),
    )
    .await
}

async fn write_payload<W: AsyncWrite + Unpin>(
    writer: &mut W,
    dataflow_id: DataflowId,
    channel_id: u64,
    payload: &[u8],
) -> Result<(), CheckedFailure> {
    let length = payload
        .len()
        .checked_add(CRC_SIZE)
        .and_then(|length| u32::try_from(length).ok())
        .ok_or(CheckedFailure::Protocol("checked wire length overflow"))?;
    let mut header = [0u8; HEADER_SIZE];
    header[..16].copy_from_slice(dataflow_id.as_bytes());
    header[16..24].copy_from_slice(&channel_id.to_le_bytes());
    header[24..28].copy_from_slice(&length.to_le_bytes());
    let header_crc = crc32fast::hash(&header).to_le_bytes();
    let mut crc = crc32fast::Hasher::new();
    crc.update(&header);
    crc.update(payload);
    let frame_crc = crc.finalize().to_le_bytes();
    writer.write_all(&header).await.map_err(io_failure)?;
    writer.write_all(&header_crc).await.map_err(io_failure)?;
    writer.write_all(payload).await.map_err(io_failure)?;
    writer.write_all(&frame_crc).await.map_err(io_failure)?;
    writer.flush().await.map_err(io_failure)
}

#[allow(clippy::too_many_arguments)]
async fn checked_reader<R: AsyncRead + Unpin>(
    dataflow_id: DataflowId,
    mut reader: R,
    (routes, delivery): (ReaderRoutes, Arc<DeliveryState>),
    eof: Arc<PeerEof>,
    (max_frame, max_control): (usize, usize),
    credits: Arc<PeerCredits>,
    tasks: CheckedTasks,
    _storage: Arc<SessionStorage>,
) -> Result<(), CheckedFailure> {
    let cancel = tasks.cancellation();
    let result = loop {
        let read = read_frame(
            &mut reader,
            dataflow_id,
            &routes,
            &delivery,
            max_frame,
            max_control,
            &credits,
            &tasks,
        );
        tokio::select! {
            _ = cancel.cancelled() => break Ok(()),
            result = read => match result {
                Ok(true) => {}
                Ok(false) => {
                    eof.mark_observed();
                    break eof.wait_expected(&cancel).await;
                }
                Err(error) => break Err(error),
            }
        }
    };
    for (_, inbox) in &routes {
        inbox.close();
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn read_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
    dataflow_id: DataflowId,
    routes: &[(u64, Arc<Inbox>)],
    delivery: &Arc<DeliveryState>,
    max_frame: usize,
    max_control: usize,
    credits: &PeerCredits,
    tasks: &CheckedTasks,
) -> Result<bool, CheckedFailure> {
    let mut header = [0u8; HEADER_SIZE];
    let first = reader.read(&mut header[..1]).await.map_err(io_failure)?;
    if first == 0 {
        return Ok(false);
    }
    reader
        .read_exact(&mut header[1..])
        .await
        .map_err(io_failure)?;
    let mut crc_bytes = [0u8; CRC_SIZE];
    reader
        .read_exact(&mut crc_bytes)
        .await
        .map_err(io_failure)?;
    if crc32fast::hash(&header) != u32::from_le_bytes(crc_bytes) {
        return Err(CheckedFailure::Protocol("checked header checksum mismatch"));
    }
    if &header[..16] != dataflow_id.as_bytes() {
        return Err(CheckedFailure::Protocol("checked dataflow id mismatch"));
    }
    let channel_id = u64::from_le_bytes(header[16..24].try_into().unwrap());
    let wire_len = u32::from_le_bytes(header[24..28].try_into().unwrap()) as usize;
    let length = wire_len
        .checked_sub(CRC_SIZE)
        .ok_or(CheckedFailure::Protocol("checked frame missing checksum"))?;
    if channel_id == CHECKED_CREDIT_CHANNEL_ID {
        if length != CREDIT_SIZE || length > max_control {
            return Err(CheckedFailure::Protocol(
                "invalid checked credit frame size",
            ));
        }
        let mut bytes = [0; CREDIT_SIZE];
        reader.read_exact(&mut bytes).await.map_err(io_failure)?;
        reader
            .read_exact(&mut crc_bytes)
            .await
            .map_err(io_failure)?;
        let mut crc = crc32fast::Hasher::new();
        crc.update(&header);
        crc.update(&bytes);
        if crc.finalize() != u32::from_le_bytes(crc_bytes) {
            return Err(CheckedFailure::Protocol("checked credit checksum mismatch"));
        }
        credits.accept_update(CreditUpdate::decode(&bytes)?)?;
        return Ok(true);
    }
    let route = routes
        .binary_search_by_key(&channel_id, |(id, _)| *id)
        .map_err(|_| CheckedFailure::Protocol("unregistered checked channel"))?;
    let inbox = &routes[route].1;
    let fifo_evidence =
        channel_id == CHECKED_FIFO_CHANNEL_ID || channel_id == CHECKED_FIFO_ACK_CHANNEL_ID;
    if delivery.sealed.load(Ordering::Acquire) && channel_id != CONTROL_CHANNEL_ID && !fifo_evidence
    {
        return Err(CheckedFailure::Protocol(
            "checked payload arrived after the delivery fence",
        ));
    }
    let maximum = if channel_id == CONTROL_CHANNEL_ID || fifo_evidence {
        max_control
    } else {
        max_frame
    };
    if length > maximum || length > MAX_MESSAGE_SIZE {
        return Err(CheckedFailure::FrameTooLarge {
            size: length,
            max: maximum.min(MAX_MESSAGE_SIZE),
        });
    }
    // Inspect at most eight stack bytes to distinguish essential close and
    // progress markers without allocating or trusting an advertised size.
    let mut prefix = [0u8; 8];
    let prefix_len = length.min(prefix.len());
    reader
        .read_exact(&mut prefix[..prefix_len])
        .await
        .map_err(io_failure)?;
    let marker = channel_id == CONTROL_CHANNEL_ID
        || fifo_evidence
        || ((DATA_CHANNEL_BASE..RESERVED_CHANNEL_BASE).contains(&channel_id)
            && length == 1
            && prefix[0] == 0xff)
        || ((PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel_id)
            && length == 8
            && u32::from_le_bytes(prefix[..4].try_into().unwrap()) >= u32::MAX - 3);
    let class = if marker {
        BudgetClass::Essential
    } else if (PROGRESS_CHANNEL_BASE..DATA_CHANNEL_BASE).contains(&channel_id) {
        BudgetClass::ProgressInbound
    } else {
        BudgetClass::Inbound
    };
    let charged = length
        .checked_add(FRAME_SLOT_BYTES)
        .ok_or(CheckedFailure::Protocol("checked frame charge overflow"))?;
    if charged > tasks.budget().maximum(class) {
        return Err(CheckedFailure::FrameTooLarge {
            size: charged,
            max: tasks.budget().maximum(class),
        });
    }
    let cancel = tasks.cancellation();
    let mut bytes = match class {
        BudgetClass::Inbound => credits.receive(length, false)?,
        BudgetClass::ProgressInbound => credits.receive(length, true)?,
        _ => tasks.budget().bytes(length, class, &cancel).await?,
    };
    bytes.as_mut_slice()[..prefix_len].copy_from_slice(&prefix[..prefix_len]);
    reader
        .read_exact(&mut bytes.as_mut_slice()[prefix_len..])
        .await
        .map_err(io_failure)?;
    reader
        .read_exact(&mut crc_bytes)
        .await
        .map_err(io_failure)?;
    let mut crc = crc32fast::Hasher::new();
    crc.update(&header);
    crc.update(bytes.as_slice());
    if crc.finalize() != u32::from_le_bytes(crc_bytes) {
        return Err(CheckedFailure::Protocol("checked frame checksum mismatch"));
    }
    if channel_id == CHECKED_FIFO_CHANNEL_ID {
        if routes.iter().any(|(channel, inbox)| !inbox.ended(*channel)) {
            return Err(CheckedFailure::Protocol(
                "checked delivery fence preceded a channel end",
            ));
        }
        delivery.sealed.store(true, Ordering::Release);
    } else if !fifo_evidence && channel_id != CONTROL_CHANNEL_ID {
        inbox.record_payload(channel_id, bytes.as_slice())?;
    }
    let guard = if channel_id == CONTROL_CHANNEL_ID || fifo_evidence {
        None
    } else {
        Some(delivery.register())
    };
    inbox.send(
        channel_id,
        CheckedPayload {
            bytes,
            _delivery: guard,
        },
    )?;
    Ok(true)
}

fn io_failure(error: std::io::Error) -> CheckedFailure {
    CheckedFailure::Io(Arc::new(error))
}

#[cfg(test)]
mod checked_tests {
    use super::*;
    use crate::communication::checked_tasks::CheckedTaskOwner;
    use std::num::NonZeroUsize;
    use std::time::Duration;

    async fn receive(receiver: &mut CheckedReceiver) -> CheckedPayload {
        tokio::time::timeout(Duration::from_secs(2), receiver.recv())
            .await
            .unwrap()
            .unwrap()
    }

    fn credits_fixture(capacity: usize) -> Arc<PeerCredits> {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let storage = Arc::new(SessionStorage {
            _metadata: budget.try_reserve(4096, BudgetClass::Metadata).unwrap(),
        });
        let credits = PeerCredits::new(
            Arc::new(Notify::new()),
            Arc::new(AtomicU8::new(2)),
            true,
            budget,
            storage,
        )
        .unwrap();
        credits.install(capacity, 2048, 2048).unwrap();
        credits
    }

    #[test]
    fn normal_credit_refunds_unpublished_frames_but_requires_returns_after_commit() {
        let amount = FRAME_SLOT_BYTES + 1;
        let credits = credits_fixture(2 * amount);
        let initial = credits.local_update().unwrap().unwrap();
        credits.accept_update(initial).unwrap();
        let first = credits.reserve(amount, false).unwrap();
        let second = credits.reserve(amount, false).unwrap();
        assert!(matches!(
            credits.reserve(amount, false),
            Err(BudgetError::Exhausted)
        ));
        drop(first);
        let replacement = credits.reserve(amount, false).unwrap();
        replacement.commit().unwrap();
        second.commit().unwrap();
        assert!(matches!(
            credits.reserve(amount, false),
            Err(BudgetError::Exhausted)
        ));
        let returned = CreditUpdate {
            returned: u64::try_from(amount).unwrap(),
            ..initial
        };
        credits.accept_update(returned).unwrap();
        let next = credits.reserve(amount, false).unwrap();
        credits.accept_update(returned).unwrap();
        assert!(matches!(
            credits.reserve(amount, false),
            Err(BudgetError::Exhausted)
        ));
        drop(next);
        assert!(credits.reserve(amount, false).is_ok());
    }

    #[test]
    fn peer_credit_rejects_changed_grants_regressions_and_unissued_returns() {
        let amount = FRAME_SLOT_BYTES + 1;
        let credits = credits_fixture(2 * amount);
        let initial = credits.local_update().unwrap().unwrap();
        assert!(
            credits
                .accept_update(CreditUpdate {
                    returned: 1,
                    ..initial
                })
                .is_err()
        );
        credits.accept_update(initial).unwrap();
        credits.reserve(amount, false).unwrap().commit().unwrap();
        let returned = CreditUpdate {
            returned: u64::try_from(amount).unwrap(),
            ..initial
        };
        credits.accept_update(returned).unwrap();
        assert!(
            credits
                .accept_update(CreditUpdate {
                    capacity: initial.capacity + 1,
                    ..returned
                })
                .is_err()
        );
        assert!(
            credits
                .accept_update(CreditUpdate {
                    returned: returned.returned - 1,
                    ..returned
                })
                .is_err()
        );
        assert!(
            credits
                .accept_update(CreditUpdate {
                    returned: returned.returned + 1,
                    ..returned
                })
                .is_err()
        );
    }

    #[test]
    fn terminal_route_state_rejects_data_after_close() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 0).unwrap();
        let storage = Arc::new(SessionStorage {
            _metadata: budget.try_reserve(4096, BudgetClass::Metadata).unwrap(),
        });
        let inbox = Inbox::new(owner.tasks(), storage, None);
        assert!(!inbox.ended(DATA_CHANNEL_BASE));
        inbox.record_payload(DATA_CHANNEL_BASE, &[0]).unwrap();
        inbox.record_payload(DATA_CHANNEL_BASE, &[0xff]).unwrap();
        assert!(inbox.ended(DATA_CHANNEL_BASE));
        assert!(inbox.record_payload(DATA_CHANNEL_BASE, &[0]).is_err());
    }

    #[test]
    fn sender_rejects_a_foreign_run_lease() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let foreign = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 0).unwrap();
        let storage = Arc::new(SessionStorage {
            _metadata: budget.try_reserve(4096, BudgetClass::Metadata).unwrap(),
        });
        let outbox = Outbox::new();
        let credits = PeerCredits::new(
            Arc::clone(&outbox.changed),
            Arc::new(AtomicU8::new(0)),
            true,
            budget.clone(),
            Arc::clone(&storage),
        )
        .unwrap();
        let sender = CheckedSender {
            peer_id: Arc::from("peer"),
            outbox,
            budget,
            tasks: owner.tasks(),
            _storage: storage,
            max_frame: 1024,
            max_control: 128,
            credits,
        };
        let bytes = foreign.try_bytes(1, BudgetClass::Normal).unwrap();
        assert!(matches!(
            sender.enqueue(DATA_CHANNEL_BASE, bytes, CheckedLane::Normal, false),
            Err(CheckedFailure::Protocol(_))
        ));
    }

    #[tokio::test]
    async fn fifo_fence_waits_for_delivery_and_ack_does_not_seal() {
        let reserve = CheckedSession::essential_reserve(1, 1, 128).unwrap();
        let budget_a =
            CheckedBudget::new(NonZeroUsize::new(1024 * 1024).unwrap(), reserve).unwrap();
        let budget_b =
            CheckedBudget::new(NonZeroUsize::new(1024 * 1024).unwrap(), reserve).unwrap();
        let owner_a = CheckedTaskOwner::new(budget_a, 2).unwrap();
        let owner_b = CheckedTaskOwner::new(budget_b, 2).unwrap();
        let (a, b) = tokio::io::duplex(4096);
        let (a_read, a_write) = tokio::io::split(a);
        let (b_read, b_write) = tokio::io::split(b);
        let id = DataflowId::new();
        let runtime = tokio::runtime::Handle::current();
        let registration_a = [ChannelRegistration {
            peer_node_id: "b".into(),
            channel_id: DATA_CHANNEL_BASE,
        }];
        let registration_b = [ChannelRegistration {
            peer_node_id: "a".into(),
            channel_id: DATA_CHANNEL_BASE,
        }];
        let (session_a, mut receivers_a) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "b".into(),
                reader: a_read,
                writer: a_write,
            }],
            &registration_a,
            1024,
            128,
            &owner_a.tasks(),
            &runtime,
        )
        .unwrap();
        let (session_b, mut receivers_b) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "a".into(),
                reader: b_read,
                writer: b_write,
            }],
            &registration_b,
            1024,
            128,
            &owner_b.tasks(),
            &runtime,
        )
        .unwrap();
        session_a.initialize_receive_windows().unwrap();
        session_b.initialize_receive_windows().unwrap();
        tokio::try_join!(
            session_a.receive_windows_ready(),
            session_b.receive_windows_ready(),
        )
        .unwrap();
        let mut routes_a = receivers_a.remove("b").unwrap();
        let mut routes_b = receivers_b.remove("a").unwrap();
        let mut data_a = routes_a.remove(&DATA_CHANNEL_BASE).unwrap();
        let mut data_b = routes_b.remove(&DATA_CHANNEL_BASE).unwrap();
        let mut fence_a = routes_a.remove(&CHECKED_FIFO_CHANNEL_ID).unwrap();
        let mut fence_b = routes_b.remove(&CHECKED_FIFO_CHANNEL_ID).unwrap();
        let mut ack_a = routes_a.remove(&CHECKED_FIFO_ACK_CHANNEL_ID).unwrap();
        let send_a = session_a.sender("b").unwrap();
        let send_b = session_b.sender("a").unwrap();

        let data = send_a.try_bytes(1, CheckedLane::Normal).unwrap();
        send_a
            .enqueue(DATA_CHANNEL_BASE, data, CheckedLane::Normal, false)
            .unwrap();
        send_a.seal_normal();
        let mut close = send_a.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        close.as_mut_slice()[0] = 0xff;
        send_a
            .enqueue(DATA_CHANNEL_BASE, close, CheckedLane::FifoMarker, false)
            .unwrap();
        let fence = send_a.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        let receipt = send_a
            .enqueue(
                CHECKED_FIFO_CHANNEL_ID,
                fence,
                CheckedLane::FifoMarker,
                true,
            )
            .unwrap()
            .unwrap();
        let held_data = receive(&mut data_b).await;
        let held_close = receive(&mut data_b).await;
        assert_eq!(held_data.as_slice(), &[0]);
        assert_eq!(held_close.as_slice(), &[0xff]);
        assert_eq!(send_a.credits.remote().unwrap().returned, 0);
        tokio::time::timeout(Duration::from_secs(2), receipt.wait())
            .await
            .unwrap()
            .unwrap();
        assert!(
            tokio::time::timeout(Duration::from_millis(20), fence_b.recv())
                .await
                .is_err()
        );
        drop((held_data, held_close));
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let usable = send_a.credits.usable.notified();
                tokio::pin!(usable);
                usable.as_mut().enable();
                if send_a.credits.remote().unwrap().returned
                    == u64::try_from(FRAME_SLOT_BYTES + 1).unwrap()
                {
                    break;
                }
                usable.await;
            }
        })
        .await
        .unwrap();
        drop(receive(&mut fence_b).await);

        let ack = send_b.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        send_b
            .enqueue(
                CHECKED_FIFO_ACK_CHANNEL_ID,
                ack,
                CheckedLane::FifoMarker,
                false,
            )
            .unwrap();
        drop(receive(&mut ack_a).await);
        let data = send_b.try_bytes(1, CheckedLane::Normal).unwrap();
        send_b
            .enqueue(DATA_CHANNEL_BASE, data, CheckedLane::Normal, false)
            .unwrap();
        send_b.seal_normal();
        let mut close = send_b.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        close.as_mut_slice()[0] = 0xff;
        send_b
            .enqueue(DATA_CHANNEL_BASE, close, CheckedLane::FifoMarker, false)
            .unwrap();
        let fence = send_b.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        send_b
            .enqueue(
                CHECKED_FIFO_CHANNEL_ID,
                fence,
                CheckedLane::FifoMarker,
                false,
            )
            .unwrap();
        drop(receive(&mut data_a).await);
        drop(receive(&mut data_a).await);
        drop(receive(&mut fence_a).await);

        let mut eof_a = session_a.subscribe_eof("b").unwrap();
        let mut eof_b = session_b.subscribe_eof("a").unwrap();
        owner_a.close();
        owner_b.close();
        if !*eof_a.borrow() {
            tokio::time::timeout(Duration::from_secs(2), eof_a.changed())
                .await
                .unwrap()
                .unwrap();
        }
        if !*eof_b.borrow() {
            tokio::time::timeout(Duration::from_secs(2), eof_b.changed())
                .await
                .unwrap()
                .unwrap();
        }
        session_a.expect_eof("b").unwrap();
        session_b.expect_eof("a").unwrap();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        owner_a.join_until(deadline).await.unwrap();
        owner_b.join_until(deadline).await.unwrap();
    }

    #[tokio::test]
    async fn control_frame_arrives_while_fifo_fence_waits_for_held_data() {
        let reserve = CheckedSession::essential_reserve(1, 1, 128).unwrap();
        let budget_a =
            CheckedBudget::new(NonZeroUsize::new(1024 * 1024).unwrap(), reserve).unwrap();
        let budget_b =
            CheckedBudget::new(NonZeroUsize::new(1024 * 1024).unwrap(), reserve).unwrap();
        let owner_a = CheckedTaskOwner::new(budget_a, 2).unwrap();
        let owner_b = CheckedTaskOwner::new(budget_b, 2).unwrap();
        let (a, b) = tokio::io::duplex(4096);
        let (a_read, a_write) = tokio::io::split(a);
        let (b_read, b_write) = tokio::io::split(b);
        let id = DataflowId::new();
        let runtime = tokio::runtime::Handle::current();
        let reg_a = [ChannelRegistration {
            peer_node_id: "b".into(),
            channel_id: DATA_CHANNEL_BASE,
        }];
        let reg_b = [ChannelRegistration {
            peer_node_id: "a".into(),
            channel_id: DATA_CHANNEL_BASE,
        }];
        let (session_a, _receivers_a) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "b".into(),
                reader: a_read,
                writer: a_write,
            }],
            &reg_a,
            1024,
            128,
            &owner_a.tasks(),
            &runtime,
        )
        .unwrap();
        let (session_b, mut receivers_b) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "a".into(),
                reader: b_read,
                writer: b_write,
            }],
            &reg_b,
            1024,
            128,
            &owner_b.tasks(),
            &runtime,
        )
        .unwrap();
        session_a.initialize_receive_windows().unwrap();
        session_b.initialize_receive_windows().unwrap();
        tokio::try_join!(
            session_a.receive_windows_ready(),
            session_b.receive_windows_ready(),
        )
        .unwrap();
        let mut routes_b = receivers_b.remove("a").unwrap();
        let mut data_b = routes_b.remove(&DATA_CHANNEL_BASE).unwrap();
        let mut fence_b = routes_b.remove(&CHECKED_FIFO_CHANNEL_ID).unwrap();
        let mut control_b = routes_b.remove(&CONTROL_CHANNEL_ID).unwrap();
        let send_a = session_a.sender("b").unwrap();

        // Peer A sends data, close, FIFO fence, and then a control refusal.
        let data = send_a.try_bytes(1, CheckedLane::Normal).unwrap();
        send_a
            .enqueue(DATA_CHANNEL_BASE, data, CheckedLane::Normal, false)
            .unwrap();
        send_a.seal_normal();
        let mut close = send_a.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        close.as_mut_slice()[0] = 0xff;
        send_a
            .enqueue(DATA_CHANNEL_BASE, close, CheckedLane::FifoMarker, false)
            .unwrap();
        let fence = send_a.try_bytes(1, CheckedLane::FifoMarker).unwrap();
        let fence_receipt = send_a
            .enqueue(
                CHECKED_FIFO_CHANNEL_ID,
                fence,
                CheckedLane::FifoMarker,
                true,
            )
            .unwrap()
            .unwrap();
        // Await fence flush BEFORE enqueuing priority control to prove wire order.
        tokio::time::timeout(Duration::from_secs(2), fence_receipt.wait())
            .await
            .unwrap()
            .unwrap();
        let mut ctrl = send_a.try_bytes(4, CheckedLane::Control).unwrap();
        ctrl.as_mut_slice()
            .copy_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        send_a
            .enqueue(CONTROL_CHANNEL_ID, ctrl, CheckedLane::Control, false)
            .unwrap();

        // Peer B holds data & close unconsumed so the FIFO fence stays gated.
        let held_data = receive(&mut data_b).await;
        let held_close = receive(&mut data_b).await;
        // Control frame written AFTER the fence MUST still arrive immediately!
        let arrived = receive(&mut control_b).await;
        assert_eq!(arrived.as_slice(), &[0xde, 0xad, 0xbe, 0xef]);
        assert!(
            tokio::time::timeout(Duration::from_millis(20), fence_b.recv())
                .await
                .is_err()
        );
        // Once held data drops, the gated FIFO fence becomes deliverable.
        drop((held_data, held_close));
        drop(receive(&mut fence_b).await);

        owner_a.tasks().fail(CheckedFailure::Abandoned);
        owner_b.tasks().fail(CheckedFailure::Abandoned);
        owner_a.close();
        owner_b.close();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let _ = owner_a.join_until(deadline).await;
        let _ = owner_b.join_until(deadline).await;
    }

    #[tokio::test]
    async fn control_frame_arrives_while_progress_inbound_window_is_full() {
        let reserve = CheckedSession::essential_reserve(1, 1, 128).unwrap();
        // Give Peer A a larger budget than Peer B so filling hits Peer B's
        // ProgressInbound credit window rather than Peer A's local outbound share.
        let budget_a = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), reserve).unwrap();
        let budget_b = CheckedBudget::new(NonZeroUsize::new(64 * 1024).unwrap(), reserve).unwrap();
        let owner_a = CheckedTaskOwner::new(budget_a, 2).unwrap();
        let owner_b = CheckedTaskOwner::new(budget_b, 2).unwrap();
        let (a, b) = tokio::io::duplex(16 * 1024);
        let (a_read, a_write) = tokio::io::split(a);
        let (b_read, b_write) = tokio::io::split(b);
        let id = DataflowId::new();
        let runtime = tokio::runtime::Handle::current();
        let reg_a = [ChannelRegistration {
            peer_node_id: "b".into(),
            channel_id: PROGRESS_CHANNEL_BASE,
        }];
        let reg_b = [ChannelRegistration {
            peer_node_id: "a".into(),
            channel_id: PROGRESS_CHANNEL_BASE,
        }];
        let (session_a, _receivers_a) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "b".into(),
                reader: a_read,
                writer: a_write,
            }],
            &reg_a,
            1024,
            128,
            &owner_a.tasks(),
            &runtime,
        )
        .unwrap();
        let (session_b, mut receivers_b) = CheckedSession::new(
            id,
            vec![PeerConnection {
                node_id: "a".into(),
                reader: b_read,
                writer: b_write,
            }],
            &reg_b,
            1024,
            128,
            &owner_b.tasks(),
            &runtime,
        )
        .unwrap();
        session_a.initialize_receive_windows().unwrap();
        session_b.initialize_receive_windows().unwrap();
        tokio::try_join!(
            session_a.receive_windows_ready(),
            session_b.receive_windows_ready(),
        )
        .unwrap();
        let mut routes_b = receivers_b.remove("a").unwrap();
        let mut prog_b = routes_b.remove(&PROGRESS_CHANNEL_BASE).unwrap();
        let mut control_b = routes_b.remove(&CONTROL_CHANNEL_ID).unwrap();
        let send_a = session_a.sender("b").unwrap();

        // Fill Peer B's ProgressInbound receive window completely without
        // consuming on Peer B.
        let mut sent = 0usize;
        let mut last_receipt = None;
        while let Ok(frame) = send_a.try_bytes(16, CheckedLane::Progress) {
            last_receipt = send_a
                .enqueue(PROGRESS_CHANNEL_BASE, frame, CheckedLane::Progress, true)
                .unwrap();
            sent += 1;
        }
        assert!(sent > 0, "must have admitted at least one progress frame");
        assert!(
            matches!(
                send_a.try_bytes(16, CheckedLane::Progress),
                Err(BudgetError::Exhausted)
            ),
            "progress credit window must be exhausted"
        );
        if let Some(receipt) = last_receipt {
            tokio::time::timeout(Duration::from_secs(2), receipt.wait())
                .await
                .unwrap()
                .unwrap();
        }

        // Send priority control while ProgressInbound is full: Peer B's reader
        // MUST NOT block and MUST deliver control immediately.
        let mut ctrl = send_a.try_bytes(4, CheckedLane::Control).unwrap();
        ctrl.as_mut_slice()
            .copy_from_slice(&[0xca, 0xfe, 0xba, 0xbe]);
        send_a
            .enqueue(CONTROL_CHANNEL_ID, ctrl, CheckedLane::Control, false)
            .unwrap();
        let arrived = receive(&mut control_b).await;
        assert_eq!(arrived.as_slice(), &[0xca, 0xfe, 0xba, 0xbe]);

        // Draining progress returns progress credit to Peer A.
        for _ in 0..sent {
            drop(receive(&mut prog_b).await);
        }
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let usable = send_a.credits.usable.notified();
                tokio::pin!(usable);
                usable.as_mut().enable();
                if send_a.try_bytes(16, CheckedLane::Progress).is_ok() {
                    break;
                }
                usable.await;
            }
        })
        .await
        .unwrap();

        owner_a.tasks().fail(CheckedFailure::Abandoned);
        owner_b.tasks().fail(CheckedFailure::Abandoned);
        owner_a.close();
        owner_b.close();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        let _ = owner_a.join_until(deadline).await;
        let _ = owner_b.join_until(deadline).await;
    }
}
