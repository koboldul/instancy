//! Cross-worker progress exchange channels.
//!
//! When multiple workers run the same dataflow graph, each worker's
//! [`ProgressTracker`](super::subgraph::ProgressTracker) only sees local
//! capability changes. To make completion detection correct across workers,
//! capability changes must be broadcast so that every worker's tracker
//! reflects the **global** state of all capabilities.
//!
//! # Why this is needed
//!
//! Without progress exchange, worker A may release all its capabilities while
//! worker B still holds some. Worker A's tracker says "completed" and
//! force-closes operators, even though worker B's data hasn't arrived yet
//! via exchange channels. This causes silent data loss or hangs.
//!
//! With progress exchange, worker A's tracker knows about worker B's
//! capabilities (and vice versa). Completion is only reported when ALL
//! workers across the entire dataflow have released ALL capabilities.
//! No global barrier is needed — each worker independently verifies
//! completion because its tracker's implications already contain global
//! information from the broadcasts.
//!
//! # Architecture
//!
//! For N workers, we create N × (N-1) unidirectional FIFO channels.
//! Each worker gets:
//! - (N-1) senders: one to each peer worker
//! - (N-1) receivers: one from each peer worker
//!
//! Progress messages are `Vec<ProgressChange<T>>` batches containing
//! `(operator_index, output_port, timestamp, diff)` tuples.
//!
//! Channels are FIFO-ordered per sender to ensure that a capability
//! release (-1) is never observed before the corresponding acquire (+1).
//!
//! Senders notify the target worker's [`WakeHandle`] on send, ensuring
//! idle workers are woken to process incoming progress updates.
//!
//! # Network progress
//!
//! For cross-node progress exchange, the `Network` variant of
//! [`ProgressSender`] serializes changes and sends them via an unbounded
//! intermediary channel to a bridge task that feeds into the
//! [`TransportSession`](crate::communication::TransportSession)'s
//! priority progress channel. On the receiving side, a bridge task
//! reads from the Demuxer, deserializes, and pushes into the same
//! `SharedBuffer` used by local progress, waking the target worker.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use crate::dataflow::channels::wake::WakeHandle;
use crate::error::{DataflowError, LockResultExt};
use crate::progress::timestamp::Timestamp;

#[cfg(feature = "transport")]
use super::checked_delivery::{CheckedProgressDelivery, ProgressApplySignal};
#[cfg(feature = "transport")]
use super::network_progress::{CheckedNetworkProgress, CheckedProgressCursor};
#[cfg(feature = "transport")]
use crate::communication::checked_budget::{BudgetClass, BudgetLease};
#[cfg(feature = "transport")]
use crate::communication::checked_tasks::{CheckedFailure, CheckedTasks};

/// Whether a [`ProgressChange`] is a capability change at an operator output
/// (a *source* pointstamp) or an in-flight message change at an operator input
/// (a *target* pointstamp).
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ProgressKind {
    /// Capability change at `(node, output_port)` — applied via `update_source`.
    Source,
    /// In-flight message change at `(node, input_port)` — applied via
    /// `update_target`. Used by boundary (exchange) channels: the sender
    /// broadcasts `+count` and the consumer `-count`, so every worker's tracker
    /// observes the global in-flight total.
    Target,
}

/// A single progress change broadcast between workers.
///
/// - `kind`: whether this is a source (capability) or target (in-flight message)
///   change — selects `Tracker::update_source` vs `update_target` on receipt.
/// - `node`/`port`: the operator and its output (source) or input (target) port.
/// - `time`: the timestamp.
/// - `diff`: `> 0` acquired/produced, `< 0` released/consumed.
#[derive(Clone, Debug, PartialEq)]
pub struct ProgressChange<T> {
    pub kind: ProgressKind,
    pub node: usize,
    pub port: usize,
    pub time: T,
    pub diff: i64,
}

impl<T> ProgressChange<T> {
    /// A capability change at an operator output port.
    #[cfg(test)]
    pub fn source(node: usize, port: usize, time: T, diff: i64) -> Self {
        Self {
            kind: ProgressKind::Source,
            node,
            port,
            time,
            diff,
        }
    }

    /// An in-flight message change at an operator input port.
    #[cfg(all(test, feature = "transport"))]
    pub fn target(node: usize, port: usize, time: T, diff: i64) -> Self {
        Self {
            kind: ProgressKind::Target,
            node,
            port,
            time,
            diff,
        }
    }
}

/// One commit of one worker: the root scope's changes, plus one section per
/// nested (loop) scope that changed, each a `Vec<ProgressChange<_>>` of that
/// scope's time. A commit's sections always travel together, so a receiver
/// applies all of them before any scope propagates (design §5.1.7).
#[derive(Clone)]
pub(crate) struct ProgressBatch<T> {
    /// The root scope's changes.
    pub(crate) root: Vec<ProgressChange<T>>,
    /// `(scope id, Vec<ProgressChange<scope time>>)` per nested scope.
    pub(crate) scopes: Vec<(usize, Arc<dyn std::any::Any + Send + Sync>)>,
}

impl<T> ProgressBatch<T> {
    /// A batch of root-scope changes only.
    #[cfg(test)]
    pub(crate) fn flat(root: Vec<ProgressChange<T>>) -> Self {
        Self {
            root,
            scopes: Vec::new(),
        }
    }

    /// Whether the batch changes nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.root.is_empty() && self.scopes.is_empty()
    }
}

impl<T: std::fmt::Debug> std::fmt::Debug for ProgressBatch<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProgressBatch")
            .field("root", &self.root)
            .field(
                "scopes",
                &self.scopes.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
            )
            .finish()
    }
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedCommitSlot {
    backing: Arc<CommitBacking>,
}

#[cfg(feature = "transport")]
struct CommitBacking {
    state: Mutex<CommitSlotState>,
    wake: WakeHandle,
    _lease: BudgetLease,
}

#[cfg(feature = "transport")]
#[derive(Default)]
struct CommitSlotState {
    busy: bool,
    waiting: bool,
}

#[cfg(feature = "transport")]
impl CheckedCommitSlot {
    /// Reserve one commit before workers run, including the largest root and
    /// nested backing the admitted producer can build.
    pub(crate) fn new<T>(
        tasks: &CheckedTasks,
        wake: WakeHandle,
        max_storage_bytes: usize,
    ) -> Result<Self, CheckedFailure> {
        let arc_header = 2 * std::mem::size_of::<usize>();
        let bytes = max_storage_bytes
            .checked_add(std::mem::size_of::<CommitBacking>() + arc_header)
            .and_then(|bytes| {
                bytes.checked_add(
                    std::mem::size_of::<CheckedProgressCommit<T>>()
                        + arc_header
                        + std::mem::align_of::<CheckedProgressCommit<T>>()
                        - 1,
                )
            })
            .ok_or(CheckedFailure::Protocol("checked commit storage overflow"))?;
        let lease = tasks.budget().try_reserve(bytes, BudgetClass::Metadata)?;
        Ok(Self {
            backing: Arc::new(CommitBacking {
                state: Mutex::new(CommitSlotState::default()),
                wake,
                _lease: lease,
            }),
        })
    }

    pub(crate) fn try_begin(&self) -> Option<CheckedCommitPermit> {
        let mut state = self.backing.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.busy {
            state.waiting = true;
            return None;
        }
        state.busy = true;
        Some(CheckedCommitPermit(Arc::clone(&self.backing)))
    }
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedCommitPermit(Arc<CommitBacking>);

#[cfg(feature = "transport")]
impl CheckedCommitPermit {
    pub(crate) fn finish<T>(
        self,
        build: impl FnOnce() -> ProgressBatch<T>,
    ) -> Arc<CheckedProgressCommit<T>> {
        Arc::new(CheckedProgressCommit {
            batch: build(),
            _permit: self,
        })
    }
}

#[cfg(feature = "transport")]
impl Drop for CheckedCommitPermit {
    fn drop(&mut self) {
        let waiting = {
            let mut state = self.0.state.lock().unwrap_or_else(|e| e.into_inner());
            state.busy = false;
            std::mem::take(&mut state.waiting)
        };
        if waiting {
            self.0.wake.notify();
        }
    }
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedProgressCommit<T> {
    pub(crate) batch: ProgressBatch<T>,
    _permit: CheckedCommitPermit,
}

#[cfg(feature = "transport")]
impl<T> CheckedProgressCommit<T> {
    pub(crate) fn belongs_to(&self, tasks: &CheckedTasks) -> bool {
        self._permit
            .0
            ._lease
            .belongs_to(tasks.budget(), BudgetClass::Metadata)
    }
}

/// Shared buffer between a sender/receiver pair: the lane's queued batches
/// and how the lane ended.
pub(crate) struct SharedBuffer<T> {
    pub(crate) queue: VecDeque<ProgressBatch<T>>,
    #[cfg(feature = "transport")]
    pub(crate) checked: Option<CheckedMailbox<T>>,
    #[cfg(feature = "transport")]
    local: Option<CheckedLocalMailbox<T>>,
    /// The sender sealed its stream after the batches queued before it: it
    /// will send nothing more (design §2.2, seal markers).
    pub(crate) sealed: bool,
    /// The lane closed: the sender is gone (in-process: dropped; network:
    /// its end-of-stream arrived or the link ended). With `sealed`, a clean
    /// end; without it, the peer stopped without finishing its part.
    pub(crate) closed: bool,
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedMailbox<T> {
    pub(crate) signal: Arc<ProgressApplySignal>,
    pub(crate) batch: Option<CheckedProgressDelivery<T>>,
}

#[cfg(feature = "transport")]
struct CheckedLocalMailbox<T> {
    batch: Option<Arc<CheckedProgressCommit<T>>>,
    applying: bool,
    receiver_alive: bool,
    source_wake: WakeHandle,
    tasks: CheckedTasks,
    _storage: Arc<dyn std::any::Any + Send + Sync>,
}

#[cfg(feature = "transport")]
pub(crate) enum CheckedIncomingProgress<T> {
    Network(CheckedProgressDelivery<T>),
    Local(CheckedLocalDelivery<T>),
}

#[cfg(feature = "transport")]
impl<T> CheckedIncomingProgress<T> {
    pub(crate) fn batch(&self) -> &ProgressBatch<T> {
        match self {
            Self::Network(message) => &message.batch,
            Self::Local(message) => {
                &message
                    .batch
                    .as_ref()
                    .expect("pending local delivery")
                    .batch
            }
        }
    }

    pub(crate) fn applied(self) {
        match self {
            Self::Network(message) => message.applied(),
            Self::Local(mut message) => {
                drop(message.batch.take());
                {
                    let mut buffer = message.buffer.lock().unwrap_or_else(|e| e.into_inner());
                    let mailbox = buffer
                        .local
                        .as_mut()
                        .expect("local checked progress mailbox");
                    mailbox.applying = false;
                }
                message.source_wake.notify();
            }
        }
    }
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedLocalDelivery<T> {
    batch: Option<Arc<CheckedProgressCommit<T>>>,
    buffer: Arc<Mutex<SharedBuffer<T>>>,
    source_wake: WakeHandle,
    tasks: CheckedTasks,
}

#[cfg(feature = "transport")]
impl<T> Drop for CheckedLocalDelivery<T> {
    fn drop(&mut self) {
        if self.batch.is_some() {
            self.tasks.fail(CheckedFailure::Protocol(
                "local checked progress was dropped before application",
            ));
        }
    }
}

impl<T> SharedBuffer<T> {
    /// An empty, open lane.
    pub(crate) fn new() -> Self {
        Self {
            queue: VecDeque::new(),
            #[cfg(feature = "transport")]
            checked: None,
            #[cfg(feature = "transport")]
            local: None,
            sealed: false,
            closed: false,
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn new_checked(
        tasks: CheckedTasks,
        storage: Arc<dyn std::any::Any + Send + Sync>,
    ) -> Self {
        Self {
            checked: Some(CheckedMailbox {
                signal: ProgressApplySignal::new(tasks, storage),
                batch: None,
            }),
            ..Self::new()
        }
    }
}

/// How a peer's progress lane stands, after the batches drained with it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct LaneState {
    /// The peer sealed its stream: nothing follows the drained batches.
    pub(crate) sealed: bool,
    /// The lane closed (see [`SharedBuffer::closed`]).
    pub(crate) closed: bool,
}

/// Sends progress updates to a single peer worker.
///
/// # Variants
///
/// - **Local**: Appends to a shared in-memory buffer and wakes the target
///   worker directly. Used for same-process workers.
/// - **Network** (requires `transport` feature): Serializes the batch and
///   sends it via an unbounded channel to a bridge task that feeds the
///   [`TransportSession`](crate::communication::TransportSession).
///   Delivery is reliable — the unbounded channel never drops frames.
///   The bridge task handles backpressure to the bounded transport layer.
pub struct ProgressSender<T: Timestamp> {
    pub(crate) inner: SenderInner<T>,
}

pub(crate) enum SenderInner<T: Timestamp> {
    Local {
        buffer: Arc<Mutex<SharedBuffer<T>>>,
        target_wake: WakeHandle,
    },
    #[cfg(feature = "transport")]
    Network {
        /// Type-erased send function that serializes and sends.
        /// Captures the codec, channel IDs, and unbounded sender at
        /// construction time so ProgressSender<T> doesn't require
        /// T: ExchangeData.
        send_fn: Box<dyn Fn(ProgressBatch<T>) + Send + Sync>,
        /// Sends the seal marker, in order behind every batch sent before.
        seal_fn: Box<dyn Fn() + Send + Sync>,
        /// Sends the abandon marker (the stream ends without a seal), in
        /// order behind every batch sent before.
        abandon_fn: Box<dyn Fn() + Send + Sync>,
        /// The stream was sealed (so dropping the sender abandons nothing).
        sealed: std::sync::atomic::AtomicBool,
    },
    #[cfg(feature = "transport")]
    CheckedNetwork(Box<CheckedNetworkProgress<T>>),
    #[cfg(feature = "transport")]
    CheckedLocal {
        buffer: Arc<Mutex<SharedBuffer<T>>>,
        target_wake: WakeHandle,
        tasks: CheckedTasks,
    },
}

/// Receives progress updates from a single peer worker.
///
/// Drains all queued batches in FIFO order. This is called during
/// the progress propagation phase of the executor sweep.
///
/// For network progress, a background bridge task pushes deserialized
/// batches into the same shared buffer, so this type works identically
/// for both local and network progress.
pub struct ProgressReceiver<T: Timestamp> {
    buffer: Arc<Mutex<SharedBuffer<T>>>,
    #[cfg(feature = "transport")]
    checked: bool,
}

#[cfg(feature = "transport")]
impl<T: Timestamp> Drop for ProgressReceiver<T> {
    fn drop(&mut self) {
        if !self.checked {
            return;
        }
        let (pending, signal, sealed) = {
            let mut buffer = self
                .buffer
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let sealed = buffer.sealed;
            if let Some(mailbox) = buffer.local.as_mut() {
                mailbox.receiver_alive = false;
                let pending = mailbox.batch.take();
                let abandoned = !sealed || pending.is_some() || mailbox.applying;
                let tasks = mailbox.tasks.clone();
                drop(buffer);
                if abandoned {
                    tasks.fail(CheckedFailure::Protocol(
                        "local checked progress receiver was abandoned",
                    ));
                }
                drop(pending);
                return;
            }
            let Some(mailbox) = buffer.checked.as_mut() else {
                return;
            };
            (mailbox.batch.take(), Arc::clone(&mailbox.signal), sealed)
        };
        if !sealed {
            signal.abandon();
        }
        drop(pending);
    }
}

/// Per-worker collection of progress exchange channels.
///
/// Contains one sender per peer (for broadcasting local changes)
/// and one receiver per peer (for absorbing peer workers' changes).
/// Self-slots (own worker index) are `None`.
pub struct WorkerProgressChannels<T: Timestamp> {
    /// Senders indexed by target worker id. `senders[i]` sends to worker `i`.
    /// `senders[own_worker_id]` is `None` (no self-channel).
    pub senders: Vec<Option<ProgressSender<T>>>,
    /// Receivers indexed by source worker id. `receivers[i]` receives from worker `i`.
    /// `receivers[own_worker_id]` is `None`.
    pub receivers: Vec<Option<ProgressReceiver<T>>>,
}

#[cfg(feature = "transport")]
pub(crate) struct CheckedProgressBroadcast<T: Timestamp> {
    pending: Option<Arc<CheckedProgressCommit<T>>>,
    senders: Vec<Option<ProgressSender<T>>>,
    cursors: Vec<CheckedProgressCursor>,
    tasks: CheckedTasks,
    sealed: bool,
    _cursors_lease: BudgetLease,
}

#[cfg(feature = "transport")]
impl<T: Timestamp> CheckedProgressBroadcast<T> {
    pub(crate) fn new(
        tasks: CheckedTasks,
        senders: Vec<Option<ProgressSender<T>>>,
    ) -> Result<Self, CheckedFailure> {
        if senders.iter().flatten().any(|sender| !sender.is_checked()) {
            return Err(CheckedFailure::Protocol(
                "checked progress broadcast has a legacy sender",
            ));
        }
        let bytes = senders
            .len()
            .checked_mul(std::mem::size_of::<CheckedProgressCursor>())
            .ok_or(CheckedFailure::Protocol(
                "checked progress cursor storage overflow",
            ))?;
        let cursors_lease = tasks.budget().try_reserve(bytes, BudgetClass::Metadata)?;
        let cursors = (0..senders.len())
            .map(|_| CheckedProgressCursor::default())
            .collect();
        Ok(Self {
            pending: None,
            senders,
            cursors,
            tasks,
            sealed: false,
            _cursors_lease: cursors_lease,
        })
    }

    pub(crate) fn queue(
        &mut self,
        commit: Arc<CheckedProgressCommit<T>>,
    ) -> Result<(), CheckedFailure> {
        if self.sealed || self.pending.is_some() || !commit.belongs_to(&self.tasks) {
            return Err(CheckedFailure::Protocol(
                "checked progress cannot replace a pending or sealed commit",
            ));
        }
        if commit.batch.is_empty() {
            return Ok(());
        }
        self.cursors.fill_with(CheckedProgressCursor::default);
        self.pending = Some(commit);
        Ok(())
    }

    /// Retry every destination; one full lane does not stop another.
    pub(crate) fn try_flush(&mut self) -> Result<bool, CheckedFailure> {
        if let Some(error) = self.tasks.failure() {
            return Err((*error).clone());
        }
        let Some(commit) = &self.pending else {
            return Ok(true);
        };
        let mut complete = true;
        for (sender, cursor) in self.senders.iter().zip(&mut self.cursors) {
            if let Some(sender) = sender {
                complete &= sender.try_send_checked(commit, cursor)?;
            }
        }
        if complete {
            self.pending = None;
        }
        Ok(complete)
    }

    pub(crate) fn try_seal(&mut self) -> Result<bool, CheckedFailure> {
        if !self.try_flush()? {
            return Ok(false);
        }
        if !self.sealed {
            for sender in self.senders.iter().flatten() {
                sender.seal();
            }
            if let Some(error) = self.tasks.failure() {
                return Err((*error).clone());
            }
            self.sealed = true;
        }
        Ok(true)
    }
}

impl<T: Timestamp> ProgressSender<T> {
    /// Create a local in-memory progress sender.
    pub(crate) fn local(buffer: Arc<Mutex<SharedBuffer<T>>>, target_wake: WakeHandle) -> Self {
        Self {
            inner: SenderInner::Local {
                buffer,
                target_wake,
            },
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn checked_local_pair(
        tasks: &CheckedTasks,
        source_wake: WakeHandle,
        target_wake: WakeHandle,
        storage: Arc<dyn std::any::Any + Send + Sync>,
    ) -> (Self, ProgressReceiver<T>) {
        let buffer = Arc::new(Mutex::new(SharedBuffer {
            local: Some(CheckedLocalMailbox {
                batch: None,
                applying: false,
                receiver_alive: true,
                source_wake,
                tasks: tasks.clone(),
                _storage: storage,
            }),
            ..SharedBuffer::new()
        }));
        let receiver = ProgressReceiver::new_checked(Arc::clone(&buffer));
        let sender = Self {
            inner: SenderInner::CheckedLocal {
                buffer,
                target_wake,
                tasks: tasks.clone(),
            },
        };
        (sender, receiver)
    }

    /// Send a batch of progress changes to the peer.
    ///
    /// The batch is appended to the FIFO queue and the target worker is woken.
    /// Empty batches are ignored (no wake notification sent).
    ///
    /// For network senders, the batch is serialized and enqueued into an
    /// unbounded channel for reliable delivery. The send never fails
    /// (unless the bridge task has exited, which indicates a fatal error).
    #[cfg(test)]
    pub fn send(&self, changes: Vec<ProgressChange<T>>) {
        self.send_batch(ProgressBatch::flat(changes));
    }

    /// Send one commit (every scope's section) to the peer.
    pub(crate) fn send_batch(&self, changes: ProgressBatch<T>) {
        if changes.is_empty() {
            return;
        }
        match &self.inner {
            SenderInner::Local {
                buffer,
                target_wake,
            } => {
                {
                    let mut buf = match buffer.lock().or_poison("progress channel") {
                        Ok(buf) => buf,
                        Err(_) => {
                            // NOTE: Cannot propagate lock poison here — `ProgressSender::send`
                            // returns `()` and is used as a fire-and-forget notification path.
                            // Poisoned lock means another thread panicked; dropping this batch is
                            // acceptable because the surrounding dataflow will be torn down.
                            return;
                        }
                    };
                    buf.queue.push_back(changes);
                }
                target_wake.notify();
            }
            #[cfg(feature = "transport")]
            SenderInner::Network { send_fn, .. } => {
                send_fn(changes);
            }
            #[cfg(feature = "transport")]
            SenderInner::CheckedNetwork(route) => route.fail(CheckedFailure::Protocol(
                "checked progress requires retained commit admission",
            )),
            #[cfg(feature = "transport")]
            SenderInner::CheckedLocal { tasks, .. } => tasks.fail(CheckedFailure::Protocol(
                "checked progress requires retained commit admission",
            )),
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn try_send_checked(
        &self,
        commit: &Arc<CheckedProgressCommit<T>>,
        cursor: &mut CheckedProgressCursor,
    ) -> Result<bool, CheckedFailure> {
        match &self.inner {
            SenderInner::CheckedNetwork(route) => route.try_send(commit, cursor),
            SenderInner::CheckedLocal {
                buffer,
                target_wake,
                tasks,
            } => {
                if let Some(failure) = tasks.failure() {
                    return Err((*failure).clone());
                }
                if matches!(cursor, CheckedProgressCursor::Complete) {
                    return Ok(true);
                }
                if !commit.belongs_to(tasks) {
                    let error = CheckedFailure::Protocol("checked progress commit is not prepaid");
                    tasks.fail(error.clone());
                    return Err(error);
                }
                let accepted = tasks.with_admission(|| {
                    let mut state = buffer.lock().map_err(|_| {
                        CheckedFailure::Protocol("local checked progress lock poisoned")
                    })?;
                    if state.sealed || state.closed {
                        return Err(CheckedFailure::Protocol(
                            "local checked progress was sent after its seal",
                        ));
                    }
                    let mailbox = state.local.as_mut().ok_or(CheckedFailure::Protocol(
                        "missing local checked progress mailbox",
                    ))?;
                    if !mailbox.receiver_alive {
                        return Err(CheckedFailure::Protocol(
                            "local checked progress receiver stopped",
                        ));
                    }
                    if mailbox.batch.is_some() || mailbox.applying {
                        return Ok(false);
                    }
                    mailbox.batch = Some(Arc::clone(commit));
                    Ok(true)
                });
                match accepted {
                    Ok(true) => {
                        *cursor = CheckedProgressCursor::Complete;
                        target_wake.notify();
                    }
                    Ok(false) => {}
                    Err(ref error) => tasks.fail(error.clone()),
                }
                accepted
            }
            _ => Err(CheckedFailure::Protocol(
                "checked progress cannot use a legacy route",
            )),
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn is_checked(&self) -> bool {
        matches!(
            &self.inner,
            SenderInner::CheckedNetwork(_) | SenderInner::CheckedLocal { .. }
        )
    }
}

impl<T: Timestamp> ProgressSender<T> {
    /// Seal this worker's progress stream to the peer: the marker travels in
    /// order behind every batch sent before it, and nothing may follow it.
    pub(crate) fn seal(&self) {
        match &self.inner {
            SenderInner::Local {
                buffer,
                target_wake,
            } => {
                if let Ok(mut buf) = buffer.lock().or_poison("progress channel") {
                    debug_assert!(!buf.sealed, "a progress stream was sealed twice");
                    buf.sealed = true;
                }
                target_wake.notify();
            }
            #[cfg(feature = "transport")]
            SenderInner::Network {
                seal_fn, sealed, ..
            } => {
                sealed.store(true, std::sync::atomic::Ordering::SeqCst);
                seal_fn();
            }
            #[cfg(feature = "transport")]
            SenderInner::CheckedNetwork(route) => route.seal(),
            #[cfg(feature = "transport")]
            SenderInner::CheckedLocal {
                buffer,
                target_wake,
                tasks,
            } => {
                let previous = {
                    let mut state = buffer.lock().unwrap_or_else(|error| error.into_inner());
                    std::mem::replace(&mut state.sealed, true)
                };
                if previous {
                    tasks.fail(CheckedFailure::Protocol(
                        "local checked progress was sealed twice",
                    ));
                }
                target_wake.notify();
            }
        }
    }
}

impl<T: Timestamp> Drop for ProgressSender<T> {
    fn drop(&mut self) {
        // A lane closes when its sender goes away (the worker finished or
        // stopped). In-process, the shared buffer records it. On the network,
        // a sender that never sealed sends the abandon marker behind its last
        // batch; a sealed one's lane closes with its end-of-stream or the link
        // (the receive bridge records both).
        match &self.inner {
            SenderInner::Local {
                buffer,
                target_wake,
            } => {
                if let Ok(mut buf) = buffer.lock().or_poison("progress channel") {
                    buf.closed = true;
                }
                target_wake.notify();
            }
            #[cfg(feature = "transport")]
            SenderInner::Network {
                abandon_fn, sealed, ..
            } => {
                if !sealed.load(std::sync::atomic::Ordering::SeqCst) {
                    abandon_fn();
                }
            }
            #[cfg(feature = "transport")]
            SenderInner::CheckedNetwork(_) => {}
            #[cfg(feature = "transport")]
            SenderInner::CheckedLocal {
                buffer,
                target_wake,
                tasks,
            } => {
                let sealed = {
                    let mut state = buffer.lock().unwrap_or_else(|error| error.into_inner());
                    state.closed = true;
                    state.sealed
                };
                if !sealed {
                    tasks.fail(CheckedFailure::Protocol(
                        "local checked progress producer was abandoned",
                    ));
                }
                target_wake.notify();
            }
        }
    }
}

impl<T: Timestamp> ProgressReceiver<T> {
    /// Create a progress receiver from a shared buffer.
    pub(crate) fn new(buffer: Arc<Mutex<SharedBuffer<T>>>) -> Self {
        Self {
            buffer,
            #[cfg(feature = "transport")]
            checked: false,
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn new_checked(buffer: Arc<Mutex<SharedBuffer<T>>>) -> Self {
        Self {
            buffer,
            checked: true,
        }
    }

    #[cfg(feature = "transport")]
    pub(crate) fn is_checked(&self) -> bool {
        self.checked
    }

    #[cfg(feature = "transport")]
    pub(crate) fn take_checked_with_state(
        &self,
    ) -> crate::Result<(Option<CheckedIncomingProgress<T>>, LaneState)> {
        let mut buffer = self.buffer.lock().or_poison("checked progress channel")?;
        let state = LaneState {
            sealed: buffer.sealed,
            closed: buffer.closed,
        };
        let batch = if let Some(mailbox) = buffer.local.as_mut() {
            mailbox.batch.take().map(|batch| {
                mailbox.applying = true;
                CheckedIncomingProgress::Local(CheckedLocalDelivery {
                    batch: Some(batch),
                    buffer: Arc::clone(&self.buffer),
                    source_wake: mailbox.source_wake.clone(),
                    tasks: mailbox.tasks.clone(),
                })
            })
        } else if let Some(mailbox) = buffer.checked.as_mut() {
            mailbox.batch.take().map(CheckedIncomingProgress::Network)
        } else {
            return Err(crate::Error::Dataflow(DataflowError::InvalidConfig(
                "checked progress receiver has no checked mailbox".into(),
            )));
        };
        Ok((batch, state))
    }

    /// Drain all queued progress batches from this peer, in FIFO order.
    #[cfg(test)]
    pub(crate) fn drain_all(&self) -> crate::Result<Vec<ProgressBatch<T>>> {
        Ok(self.drain_with_state()?.0)
    }

    /// Drain all queued progress batches from this peer, in FIFO order, with
    /// the lane's state after them: a seal (or close) covers exactly the
    /// batches drained with it, because the sender records it after them.
    pub(crate) fn drain_with_state(&self) -> crate::Result<(Vec<ProgressBatch<T>>, LaneState)> {
        let mut buf = self.buffer.lock().or_poison("progress channel")?;
        #[cfg(feature = "transport")]
        if self.checked {
            return Err(crate::Error::Dataflow(DataflowError::InvalidConfig(
                "checked progress must retain its application guard".into(),
            )));
        }
        let batches = buf.queue.drain(..).collect();
        Ok((
            batches,
            LaneState {
                sealed: buf.sealed,
                closed: buf.closed,
            },
        ))
    }

    /// Returns `true` if there are queued progress updates.
    #[cfg(test)]
    pub fn has_pending(&self) -> crate::Result<bool> {
        let buf = self.buffer.lock().or_poison("progress channel")?;
        #[cfg(feature = "transport")]
        if let Some(mailbox) = &buf.checked {
            return Ok(mailbox.batch.is_some());
        }
        #[cfg(feature = "transport")]
        if let Some(mailbox) = &buf.local {
            return Ok(mailbox.batch.is_some());
        }
        Ok(!buf.queue.is_empty())
    }
}

/// Create progress exchange channels for `num_workers` workers.
///
/// Returns a `Vec` of length `num_workers`, where element `i` contains
/// the channels for worker `i`. Each worker gets senders to all peers
/// and receivers from all peers (self-slots are `None`).
///
/// The `wake_handles[i]` is the [`WakeHandle`] for worker `i`, used to
/// notify worker `i` when a peer sends it progress updates.
///
/// # Panics
///
/// Panics if `wake_handles.len() != num_workers`.
pub fn create_progress_channels<T: Timestamp>(
    num_workers: usize,
    wake_handles: &[WakeHandle],
) -> crate::Result<Vec<WorkerProgressChannels<T>>> {
    if wake_handles.len() != num_workers {
        return Err(crate::Error::Dataflow(DataflowError::InvalidConfig(
            format!(
                "wake_handles length ({}) must match num_workers ({num_workers})",
                wake_handles.len()
            ),
        )));
    }

    // Initialize per-worker channel collections.
    let mut all_channels: Vec<WorkerProgressChannels<T>> = (0..num_workers)
        .map(|_| WorkerProgressChannels {
            senders: (0..num_workers).map(|_| None).collect(),
            receivers: (0..num_workers).map(|_| None).collect(),
        })
        .collect();

    // Create a channel for each (sender_worker, receiver_worker) pair.
    for src in 0..num_workers {
        for dst in 0..num_workers {
            if src == dst {
                continue; // No self-channel.
            }

            let shared = Arc::new(Mutex::new(SharedBuffer::new()));

            let sender = ProgressSender::local(Arc::clone(&shared), wake_handles[dst].clone());
            let receiver = ProgressReceiver::new(shared);

            all_channels[src].senders[dst] = Some(sender);
            all_channels[dst].receivers[src] = Some(receiver);
        }
    }

    Ok(all_channels)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(feature = "transport")]
    #[tokio::test]
    async fn checked_local_slot_and_commit_stay_owned_through_application() {
        use crate::communication::checked_budget::CheckedBudget;
        use crate::communication::checked_tasks::CheckedTaskOwner;
        use std::{num::NonZeroUsize, time::Duration};

        let budget = CheckedBudget::new(NonZeroUsize::new(1 << 20).unwrap(), 8192).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 0).unwrap();
        let tasks = owner.tasks();
        let source_wake = WakeHandle::new();
        let target_wake = WakeHandle::new();
        let _ = source_wake.take_notification();
        let _ = target_wake.take_notification();
        let storage = budget.try_reserve(1024, BudgetClass::Metadata).unwrap();
        let (sender, receiver) = ProgressSender::checked_local_pair(
            &tasks,
            source_wake.clone(),
            target_wake.clone(),
            Arc::new(storage),
        );
        let slot = CheckedCommitSlot::new::<u64>(
            &tasks,
            source_wake.clone(),
            std::mem::size_of::<ProgressChange<u64>>(),
        )
        .unwrap();
        let change = ProgressChange::source(0, 0, 7u64, 1);
        let pending = slot
            .try_begin()
            .unwrap()
            .finish(|| ProgressBatch::flat(vec![change.clone()]));
        let mut broadcast =
            CheckedProgressBroadcast::new(tasks.clone(), vec![Some(sender)]).unwrap();
        broadcast.queue(pending).unwrap();
        assert!(broadcast.try_flush().unwrap());
        assert!(target_wake.take_notification());

        let delivery = receiver.take_checked_with_state().unwrap().0.unwrap();
        assert_eq!(delivery.batch().root, [change]);
        assert!(slot.try_begin().is_none());
        assert!(!source_wake.take_notification());
        delivery.applied();
        assert!(source_wake.take_notification());
        assert!(slot.try_begin().is_some());

        assert!(broadcast.try_seal().unwrap());
        let (batch, state) = receiver.take_checked_with_state().unwrap();
        assert!(state.sealed && batch.is_none());
        drop(broadcast);
        drop(receiver);
        owner
            .join_until(tokio::time::Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[test]
    fn send_and_receive_progress() {
        let wakes: Vec<WakeHandle> = (0..3).map(|_| WakeHandle::new()).collect();
        let channels = create_progress_channels::<u64>(3, &wakes).unwrap();

        // Worker 0 sends to Worker 1.
        let w0 = &channels[0];
        w0.senders[1]
            .as_ref()
            .unwrap()
            .send(vec![ProgressChange::source(0, 0, 42u64, 1)]);
        w0.senders[1]
            .as_ref()
            .unwrap()
            .send(vec![ProgressChange::source(0, 0, 42u64, -1)]);

        // Worker 1 receives from Worker 0.
        let w1 = &channels[1];
        let batches = w1.receivers[0].as_ref().unwrap().drain_all().unwrap();
        assert_eq!(batches.len(), 2);
        assert_eq!(
            batches[0].root,
            vec![ProgressChange::source(0, 0, 42u64, 1)]
        );
        assert_eq!(
            batches[1].root,
            vec![ProgressChange::source(0, 0, 42u64, -1)]
        );
    }

    #[test]
    fn empty_send_does_not_wake() {
        let wakes: Vec<WakeHandle> = (0..2).map(|_| WakeHandle::new()).collect();
        let channels = create_progress_channels::<u64>(2, &wakes).unwrap();

        // Empty send — should not enqueue.
        channels[0].senders[1].as_ref().unwrap().send(vec![]);

        let batches = channels[1].receivers[0]
            .as_ref()
            .unwrap()
            .drain_all()
            .unwrap();
        assert!(batches.is_empty());
    }

    #[test]
    fn fifo_ordering_preserved() {
        let wakes: Vec<WakeHandle> = (0..2).map(|_| WakeHandle::new()).collect();
        let channels = create_progress_channels::<u64>(2, &wakes).unwrap();

        let sender = channels[0].senders[1].as_ref().unwrap();
        for i in 0..10 {
            sender.send(vec![ProgressChange::source(0, 0, i as u64, 1)]);
        }

        let batches = channels[1].receivers[0]
            .as_ref()
            .unwrap()
            .drain_all()
            .unwrap();
        assert_eq!(batches.len(), 10);
        for (i, batch) in batches.iter().enumerate() {
            assert_eq!(batch.root[0].time, i as u64);
        }
    }

    #[test]
    fn self_channels_are_none() {
        let wakes: Vec<WakeHandle> = (0..3).map(|_| WakeHandle::new()).collect();
        let channels = create_progress_channels::<u64>(3, &wakes).unwrap();

        for (i, ch) in channels.iter().enumerate() {
            assert!(ch.senders[i].is_none());
            assert!(ch.receivers[i].is_none());
        }
    }

    #[test]
    fn has_pending_reflects_state() {
        let wakes: Vec<WakeHandle> = (0..2).map(|_| WakeHandle::new()).collect();
        let channels = create_progress_channels::<u64>(2, &wakes).unwrap();

        let recv = channels[1].receivers[0].as_ref().unwrap();
        assert!(!recv.has_pending().unwrap());

        channels[0].senders[1]
            .as_ref()
            .unwrap()
            .send(vec![ProgressChange::source(0, 0, 1u64, 1)]);
        assert!(recv.has_pending().unwrap());

        recv.drain_all().unwrap();
        assert!(!recv.has_pending().unwrap());
    }

    /// Each lane transition (a commit, the seal, the sender going away)
    /// wakes the receiving worker once it is published: a worker that drains
    /// the lane whenever it is woken sees exactly that transition, before the
    /// next one could wake it instead.
    #[test]
    fn every_lane_transition_wakes_the_worker_once_published() {
        use std::task::{Wake, Waker};

        type Inner = crate::order::Product<u64, u32>;
        /// One drained commit: its root changes and its loop sections.
        type Commit = (
            Vec<ProgressChange<u64>>,
            Vec<(usize, Option<Vec<ProgressChange<Inner>>>)>,
        );
        type Drained = std::result::Result<(Vec<Commit>, LaneState), String>;

        /// A worker that drains its lane, through a second receiver on the
        /// same buffer, whenever it is woken. It only records what it saw:
        /// it also runs inside the sender's `Drop`.
        struct DrainOnWake {
            lane: ProgressReceiver<u64>,
            seen: Mutex<Vec<Drained>>,
        }
        impl Wake for DrainOnWake {
            fn wake(self: Arc<Self>) {
                let drained = self
                    .lane
                    .drain_with_state()
                    .map(|(batches, state)| {
                        let commits = batches.into_iter().map(|batch| {
                            let sections = batch.scopes.iter().map(|(scope, section)| {
                                let typed = section.downcast_ref::<Vec<ProgressChange<Inner>>>();
                                (*scope, typed.cloned())
                            });
                            (batch.root, sections.collect())
                        });
                        (commits.collect(), state)
                    })
                    .map_err(|e| e.to_string());
                if let Ok(mut seen) = self.seen.lock() {
                    seen.push(drained);
                }
            }
        }
        fn seen_since_last(worker: &DrainOnWake) -> Vec<Drained> {
            std::mem::take(&mut *worker.seen.lock().unwrap())
        }

        for seals in [true, false] {
            let buffer = Arc::new(Mutex::new(SharedBuffer::new()));
            let wake = WakeHandle::new();
            let worker = Arc::new(DrainOnWake {
                lane: ProgressReceiver::new(Arc::clone(&buffer)),
                seen: Mutex::new(Vec::new()),
            });
            wake.register_waker(&Waker::from(Arc::clone(&worker)));
            let sender = ProgressSender::local(buffer, wake);

            let root = vec![ProgressChange::source(1, 0, 7u64, 1)];
            let section = vec![ProgressChange::source(2, 0, Inner::new(7, 3), -1)];
            let erased: Arc<dyn std::any::Any + Send + Sync> = Arc::new(section.clone());
            sender.send_batch(ProgressBatch {
                root: root.clone(),
                scopes: vec![(1, erased)],
            });
            let open = LaneState::default();
            let commit = (root, vec![(1, Some(section))]);
            assert_eq!(
                seen_since_last(&worker),
                [Ok((vec![commit], open))],
                "the commit"
            );
            if seals {
                sender.seal();
                let sealed = LaneState {
                    sealed: true,
                    closed: false,
                };
                assert_eq!(seen_since_last(&worker), [Ok((vec![], sealed))], "the seal");
            }
            drop(sender);
            let ended = LaneState {
                sealed: seals,
                closed: true,
            };
            assert_eq!(
                seen_since_last(&worker),
                [Ok((vec![], ended))],
                "the sender going away (sealed: {seals})"
            );
        }
    }
}
