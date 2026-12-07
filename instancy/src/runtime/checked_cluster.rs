//! Checked cluster runs: bounded dedicated transport, versioned handshake,
//! unanimous outcome agreement, and awaited run-owned task cleanup.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::mem::size_of;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::task::Poll;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite};
use tokio::sync::{Notify, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken as TokioCancelToken;

use super::checked_agreement::{Action, Agreement, Event, Failure, MemberState, Vote};
use super::checked_io::{CheckedClusterIo, CheckedIoSplit, OutputState, OutputTracker};
use super::checked_protocol::{
    Hello, LinkIdentity, PACKET_BYTES, PacketKind, PeerIdentity, ProtocolError, REFUSAL_CALLER,
    REFUSAL_CANCELLED, REFUSAL_CLEANUP, REFUSAL_DEADLINE, REFUSAL_OUTPUT_DROPPED,
    REFUSAL_PEER_DISCONNECTED, REFUSAL_PEER_REFUSED, REFUSAL_PROTOCOL, REFUSAL_STARTUP,
    REFUSAL_TRANSPORT, REFUSAL_WORKERS, refusal_code_label,
};
use super::{
    ClusterCancelHandle, CompletionNotifier, DataflowCompletion, IoMode, MarkCompleted,
    PeerRegistry, RuntimeHandle, SpawnOptions, SpawnedDataflow, WorkerProgress,
    validate_multi_worker_topologies, validate_stage_parallelism,
};
use crate::cancellation::{CancellationReason, CancellationToken};
use crate::communication::checked_budget::{BudgetClass, BudgetLease, CheckedBudget};
use crate::communication::checked_tasks::{CheckedFailure, CheckedTaskOwner};
use crate::communication::checked_transport::{
    CHECKED_FIFO_ACK_CHANNEL_ID, CHECKED_FIFO_CHANNEL_ID, CheckedLane, CheckedPayload,
    CheckedReceiver, CheckedSender, CheckedSession, WriteReceipt,
};
use crate::communication::cluster_transport::ClusterSpawnTransport;
use crate::communication::codec::{ExchangeData, MAX_MESSAGE_SIZE};
use crate::communication::control_protocol::graph_fingerprint;
use crate::communication::transport_session::{
    CONTROL_CHANNEL_ID, ChannelRegistration, PeerConnection,
};
use crate::dataflow::channel_operators::ChannelMode;
use crate::dataflow::channels::exchange_channel::{
    CheckedMaterializerParams, NetworkMaterializerParams,
};
use crate::dataflow::channels::network::NetworkEdgeMaterializer;
use crate::dataflow::channels::wake::WakeHandle;
use crate::dataflow::control::{ControlBroadcast, ControlReceiver, ControlSender};
use crate::dataflow::dataflow_builder::DataflowBuilder;
use crate::dataflow::id::DataflowId;
use crate::dataflow::plan::{Parallelism, PhysicalPlan};
use crate::error::{CommunicationError, Error, Result, RuntimeError, TopologyError};
use crate::execute::ClusterTopology;
use crate::progress::network_progress::{
    CheckedProgressHandles, CheckedProgressParams, DEFAULT_MAX_BATCH_SIZE, ProgressCodecs,
    create_checked_network_progress_channels, progress_channel_id,
};
use crate::progress::timestamp::Timestamp;
use crate::worker::WorkerContext;

/// Conservative metadata overhead for the supervisor's watch/oneshot channels,
/// boxed EOS/flush scratch, and Tokio task header.
const SUPERVISOR_CONTROL_BYTES: usize = 2048;

/// Options for [`RuntimeHandle::spawn_cluster_checked_async`].
///
/// Checked cluster runs require [`IoMode::Async`], a positive per-run transport
/// byte allowance, and a positive finish timeout bounding terminal agreement
/// and awaited cleanup.
#[derive(Clone, Debug)]
pub struct CheckedClusterOptions {
    spawn: SpawnOptions,
    transport_bytes: NonZeroUsize,
    finish_timeout: Duration,
    max_frame_bytes: Option<NonZeroUsize>,
}

impl CheckedClusterOptions {
    /// Construct validated options for a checked cluster run.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfig`] if `spawn` uses [`IoMode::Sync`],
    /// enables `drain_on_cancel`, or if `finish_timeout` is zero.
    pub fn new(
        spawn: SpawnOptions,
        transport_bytes: NonZeroUsize,
        finish_timeout: Duration,
    ) -> Result<Self> {
        if spawn.io_mode != IoMode::Async {
            return Err(invalid_config(
                "checked cluster runs require SpawnOptions::io_mode(IoMode::Async)",
            ));
        }
        if spawn.drain_timeout.is_some() {
            return Err(invalid_config(
                "checked cluster runs do not support drain_on_cancel",
            ));
        }
        if finish_timeout.is_zero() || Instant::now().checked_add(finish_timeout).is_none() {
            return Err(invalid_config(
                "checked cluster finish_timeout must be non-zero and representable",
            ));
        }
        Ok(Self {
            spawn,
            transport_bytes,
            finish_timeout,
            max_frame_bytes: None,
        })
    }

    /// Override the common maximum normal-frame payload size advertised during
    /// the checked handshake.
    ///
    /// All peers in a checked run must agree on the same frame limit, and each
    /// peer's post-metadata outbound and remote inbound shares must accommodate
    /// the configured frame limit plus slot overhead.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfig`] if `max_frame_bytes` is below
    /// 8 bytes, exceeds the transport maximum frame size, or overflows `u32`.
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: NonZeroUsize) -> Result<Self> {
        let limit = max_frame_bytes.get();
        if !(8..=MAX_MESSAGE_SIZE).contains(&limit) || u32::try_from(limit).is_err() {
            return Err(invalid_config(format!(
                "checked max_frame_bytes {limit} must be between 8 and {MAX_MESSAGE_SIZE}"
            )));
        }
        self.max_frame_bytes = Some(max_frame_bytes);
        Ok(self)
    }

    /// Underlying [`SpawnOptions`].
    pub fn spawn_options(&self) -> &SpawnOptions {
        &self.spawn
    }

    /// Total run-scoped native transport byte budget.
    pub fn transport_bytes(&self) -> NonZeroUsize {
        self.transport_bytes
    }

    /// Deadline bounding checked finish agreement and awaited task cleanup.
    pub fn finish_timeout(&self) -> Duration {
        self.finish_timeout
    }

    /// Explicitly configured common frame limit, if any.
    pub fn max_frame_bytes(&self) -> Option<NonZeroUsize> {
        self.max_frame_bytes
    }
}

/// Failure returned by [`CheckedClusterCompletion::finish`].
///
/// The caller's local error `E` is never serialized across peers and is never
/// replaced by secondary native cancellation or cleanup context.
#[derive(Debug)]
pub enum CheckedFinishError<E> {
    /// The caller reported an input or sink failure.
    ///
    /// `native` carries any independent native worker, transport, peer, or
    /// cleanup failure observed for the run.
    Caller {
        /// The caller-supplied error.
        source: E,
        /// Optional concurrent or subsequent native error.
        native: Option<Arc<Error>>,
    },
    /// Native workers, transport, peer agreement, cancellation, or cleanup failed.
    Native(Arc<Error>),
}

impl<E: fmt::Display> fmt::Display for CheckedFinishError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Caller {
                source,
                native: None,
            } => write!(f, "checked cluster caller failed: {source}"),
            Self::Caller {
                source,
                native: Some(native),
            } => write!(
                f,
                "checked cluster caller failed: {source} (native failure: {native})"
            ),
            Self::Native(error) => write!(f, "{error}"),
        }
    }
}

impl<E: std::error::Error + 'static> std::error::Error for CheckedFinishError<E> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Caller { source, .. } => Some(source),
            Self::Native(error) => Some(error.as_ref()),
        }
    }
}

/// Snapshot of run-scoped checked transport accounting and cleanup status.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CheckedTransportStats {
    /// Configured run-wide native transport budget in bytes.
    pub total_bytes: usize,
    /// Peak accounted bytes observed across all classes during the run.
    pub peak_used_bytes: usize,
    /// Currently active non-metadata bytes (wire, scratch, inbound, decoded, essential).
    pub active_wire_bytes: usize,
    /// Currently active metadata bytes (including fixed ledger/wake backing).
    pub metadata_used_bytes: usize,
    /// Number of currently live `BudgetLease` guards.
    ///
    /// Drops to `0` once `finish().await` returns and the caller drops
    /// [`CheckedClusterIo`] and all [`CheckedOutputReceiver`](super::CheckedOutputReceiver)s.
    pub active_leases: usize,
    /// Whether every task registered with the run's task owner has been joined.
    pub tasks_joined: bool,
    /// Whether cleanup encountered forced abort, panic, or unconfirmed join.
    pub cleanup_failed: bool,
    /// Whether a local worker reported a non-cancellation originating error.
    pub originating_worker_failed: bool,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct RunCompletionFlags {
    tasks_joined: bool,
    cleanup_failed: bool,
    originating_worker_failed: bool,
    native_failed: bool,
}

/// Read-only observer of a checked run's transport accounting and task joins.
#[derive(Clone)]
pub struct CheckedTransportObserver {
    budget: CheckedBudget,
    flags: watch::Receiver<RunCompletionFlags>,
}

impl CheckedTransportObserver {
    /// Read the current run-scoped accounting and task-join snapshot.
    pub fn stats(&self) -> CheckedTransportStats {
        let snap = self.budget.snapshot();
        let flags = *self.flags.borrow();
        CheckedTransportStats {
            total_bytes: snap.total,
            peak_used_bytes: snap.peak_used,
            active_wire_bytes: snap.normal_used + snap.essential_used,
            metadata_used_bytes: snap.metadata_used,
            active_leases: snap.active_leases,
            tasks_joined: flags.tasks_joined,
            cleanup_failed: flags.cleanup_failed,
            originating_worker_failed: flags.originating_worker_failed,
        }
    }

    /// Wait until every run-owned transport task and worker completion has
    /// settled (including background reaping after unconfirmed cleanup).
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::ClusterSetup`] if the cleanup watch closes
    /// before confirming that all tasks were joined.
    pub async fn wait_joined(&self) -> Result<()> {
        let mut rx = self.flags.clone();
        while !rx.borrow_and_update().tasks_joined {
            if rx.changed().await.is_err() {
                return if rx.borrow().tasks_joined {
                    Ok(())
                } else {
                    Err(checked_error(
                        "cleanup",
                        None,
                        "checked cleanup observer closed before all tasks were joined",
                    ))
                };
            }
        }
        Ok(())
    }

    /// Wait until the checked run latches a non-caller native failure,
    /// peer refusal, cancellation, or cleanup abort (even if a local worker
    /// remains blocked and `local_workers()` has not yet settled).
    ///
    /// Returns `true` if such a failure was observed, or `false` if the run
    /// observer closed without latching failure (for example, after healthy
    /// completion or a clean caller-only refusal).
    pub async fn wait_failed(&self) -> bool {
        let mut rx = self.flags.clone();
        loop {
            if rx.borrow_and_update().native_failed {
                return true;
            }
            if rx.changed().await.is_err() {
                return rx.borrow().native_failed;
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CallerVerdict {
    Accepted,
    Refused,
}

#[derive(Debug)]
struct SupervisorOutcome {
    result: std::result::Result<(), Failure>,
    /// Independent native error (if any); `None` when the only refusal was
    /// `Failure::Caller` with clean task teardown.
    native_error: Option<Arc<Error>>,
}

/// Completion and agreement handle for a checked cluster run.
///
/// Separate from [`CheckedClusterIo`], so callers can drain outputs while
/// observing [`local_workers`](Self::local_workers) and then drive unanimous
/// terminal agreement and awaited cleanup via [`finish`](Self::finish).
///
/// Dropping this handle without calling [`finish`](Self::finish) signals
/// abandonment to the run supervisor; it does not wait for cleanup.
pub struct CheckedClusterCompletion {
    local_workers: watch::Receiver<Option<std::result::Result<(), Arc<Error>>>>,
    verdict_tx: Option<oneshot::Sender<CallerVerdict>>,
    supervisor: Option<JoinHandle<SupervisorOutcome>>,
    observer: CheckedTransportObserver,
}

impl CheckedClusterCompletion {
    /// Return an owned, cancellation-safe future that resolves once local
    /// workers finish.
    ///
    /// Local worker completion is not cluster success; callers must still
    /// drain all required outputs and await [`finish`](Self::finish).
    pub fn local_workers(
        &self,
    ) -> impl Future<Output = std::result::Result<(), Arc<Error>>> + Send + 'static {
        let mut rx = self.local_workers.clone();
        async move {
            loop {
                if let Some(outcome) = rx.borrow_and_update().clone() {
                    return outcome;
                }
                if rx.changed().await.is_err() {
                    return Err(Arc::new(checked_error(
                        "local_workers",
                        None,
                        "checked worker observer ended before reporting completion",
                    )));
                }
            }
        }
    }

    /// Return a read-only observer for run-scoped transport accounting and
    /// task-join verification.
    pub fn transport_observer(&self) -> CheckedTransportObserver {
        self.observer.clone()
    }

    /// Submit the caller's input/sink verdict synchronously and return a future
    /// that completes after all-peer agreement and awaited run cleanup.
    ///
    /// Submitting `Ok(())` records caller acceptance; readiness still requires
    /// local worker success, all required output EOFs, and peer delivery proofs.
    /// Submitting `Err(source)` records caller refusal immediately, preserves
    /// `source` locally without serializing it, notifies peers best-effort, and
    /// awaits run cleanup.
    pub fn finish<E: Send>(
        mut self,
        caller_io: std::result::Result<(), E>,
    ) -> impl Future<Output = std::result::Result<(), CheckedFinishError<E>>> + Send {
        let verdict = if caller_io.is_ok() {
            CallerVerdict::Accepted
        } else {
            CallerVerdict::Refused
        };
        if let Some(tx) = self.verdict_tx.take() {
            let _ = tx.send(verdict);
        }
        let supervisor = self.supervisor.take();
        async move {
            let outcome = match supervisor {
                Some(handle) => match handle.await {
                    Ok(outcome) => outcome,
                    Err(join_err) => SupervisorOutcome {
                        result: Err(Failure::Cleanup),
                        native_error: Some(Arc::new(checked_error(
                            "supervisor",
                            None,
                            format!("checked cluster supervisor terminated: {join_err}"),
                        ))),
                    },
                },
                None => SupervisorOutcome {
                    result: Err(Failure::Cleanup),
                    native_error: Some(Arc::new(Error::Runtime(RuntimeError::AlreadyConsumed {
                        resource: "checked cluster completion".into(),
                    }))),
                },
            };

            match (caller_io, outcome.result) {
                (Ok(()), Ok(())) => Ok(()),
                (Ok(()), Err(failure)) => {
                    let error = outcome.native_error.unwrap_or_else(|| {
                        Arc::new(checked_error(
                            "agreement",
                            None,
                            format!("checked run refused: {failure:?}"),
                        ))
                    });
                    Err(CheckedFinishError::Native(error))
                }
                (Err(source), _) => Err(CheckedFinishError::Caller {
                    source,
                    native: outcome.native_error,
                }),
            }
        }
    }
}

impl Drop for CheckedClusterCompletion {
    fn drop(&mut self) {
        // Dropping `verdict_tx` closes the channel and wakes the supervisor
        // to cancel workers, announce refusal best-effort, and reap tasks.
        drop(self.verdict_tx.take());
    }
}

#[derive(Clone, Debug)]
enum WorkerStatus {
    Running,
    FailedEarly(Arc<Error>),
    Finished(std::result::Result<(), Arc<Error>>),
}

struct PeerChannel {
    index: usize,
    node_id: String,
    sender: CheckedSender,
    outbound_peer: PeerIdentity,
    outbound_link: Option<LinkIdentity>,
    inbound_link: Option<LinkIdentity>,
    control_rx: CheckedReceiver,
    fence_rx: CheckedReceiver,
    ack_rx: CheckedReceiver,
    eof_rx: watch::Receiver<bool>,
    hello_received: bool,
    start_ready_received: bool,
    fence_sent: bool,
    fence_received: bool,
    ack_received: bool,
    eof_reported: bool,
}

enum PeerEvent {
    Fence(usize, CheckedPayload),
    Ack(usize, CheckedPayload),
    Control(usize, CheckedPayload),
    Eof(usize),
}

struct StartupPeerLinks {
    session: Arc<CheckedSession>,
    peers: Vec<PeerChannel>,
}

/// Internal marker error carried inside `RuntimeError::SpawnFailed`'s
/// `io::Error` source when checked startup cleanup itself failed.
#[derive(Debug)]
pub(crate) struct CheckedStartupCleanupError(String);

impl fmt::Display for CheckedStartupCleanupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for CheckedStartupCleanupError {}

fn invalid_config(detail: impl Into<String>) -> Error {
    Error::Runtime(RuntimeError::InvalidConfig(detail.into()))
}

fn checked_error(phase: &'static str, peer: Option<String>, detail: impl Into<String>) -> Error {
    let detail = detail.into();
    let msg = match peer {
        Some(peer) => {
            format!("checked cluster run failed during {phase} (peer '{peer}'): {detail}")
        }
        None => format!("checked cluster run failed during {phase}: {detail}"),
    };
    Error::Runtime(RuntimeError::ClusterSetup(msg))
}

fn map_checked_failure(phase: &'static str, failure: &CheckedFailure) -> Error {
    match failure {
        CheckedFailure::FrameTooLarge { size, max } => {
            Error::Communication(CommunicationError::FrameTooLarge {
                peer_id: "checked-peer".into(),
                channel_id: 0,
                size: *size,
                max: *max,
            })
        }
        CheckedFailure::Io(io) => Error::Io(std::io::Error::new(io.kind(), io.to_string())),
        other => checked_error(phase, None, other.to_string()),
    }
}

fn refusal_code_for_failure(failure: Failure) -> u16 {
    match failure {
        Failure::Workers => REFUSAL_WORKERS,
        Failure::Caller => REFUSAL_CALLER,
        Failure::OutputDropped => REFUSAL_OUTPUT_DROPPED,
        Failure::Cancelled => REFUSAL_CANCELLED,
        Failure::Transport => REFUSAL_TRANSPORT,
        Failure::Deadline => REFUSAL_DEADLINE,
        Failure::Cleanup => REFUSAL_CLEANUP,
        Failure::PeerRefused { .. } => REFUSAL_PEER_REFUSED,
        Failure::PeerDisconnected { .. } => REFUSAL_PEER_DISCONNECTED,
        Failure::InvalidPeer { .. }
        | Failure::InvalidVote { .. }
        | Failure::InvalidLocalTransition => REFUSAL_PROTOCOL,
    }
}

fn enqueue_packet(
    sender: &CheckedSender,
    channel_id: u64,
    lane: CheckedLane,
    packet: PacketKind,
    identity: LinkIdentity,
    receipt: bool,
) -> std::result::Result<Option<WriteReceipt>, CheckedFailure> {
    let mut frame = sender.try_bytes(PACKET_BYTES, lane)?;
    packet
        .encode(identity, frame.as_mut_slice())
        .map_err(|_| CheckedFailure::Protocol("checked control packet encode failed"))?;
    sender.enqueue(channel_id, frame, lane, receipt)
}

fn poll_ready_peer_event(peers: &mut [PeerChannel]) -> Option<PeerEvent> {
    for peer in peers.iter_mut() {
        if let Ok(payload) = peer.fence_rx.try_recv() {
            return Some(PeerEvent::Fence(peer.index, payload));
        }
    }
    for peer in peers.iter_mut() {
        if let Ok(payload) = peer.ack_rx.try_recv() {
            return Some(PeerEvent::Ack(peer.index, payload));
        }
    }
    for peer in peers.iter_mut() {
        if let Ok(payload) = peer.control_rx.try_recv() {
            return Some(PeerEvent::Control(peer.index, payload));
        }
    }
    for peer in peers.iter_mut() {
        if peer.eof_reported {
            continue;
        }
        match peer.control_rx.try_recv() {
            Ok(payload) => return Some(PeerEvent::Control(peer.index, payload)),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                if let Ok(payload) = peer.fence_rx.try_recv() {
                    return Some(PeerEvent::Fence(peer.index, payload));
                }
                if let Ok(payload) = peer.ack_rx.try_recv() {
                    return Some(PeerEvent::Ack(peer.index, payload));
                }
                peer.eof_reported = true;
                return Some(PeerEvent::Eof(peer.index));
            }
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if *peer.eof_rx.borrow() {
                    if let Ok(payload) = peer.fence_rx.try_recv() {
                        return Some(PeerEvent::Fence(peer.index, payload));
                    }
                    if let Ok(payload) = peer.ack_rx.try_recv() {
                        return Some(PeerEvent::Ack(peer.index, payload));
                    }
                    if let Ok(payload) = peer.control_rx.try_recv() {
                        return Some(PeerEvent::Control(peer.index, payload));
                    }
                    peer.eof_reported = true;
                    return Some(PeerEvent::Eof(peer.index));
                }
            }
        }
    }
    None
}

async fn wait_peer_event(peers: &mut [PeerChannel], notify: &Notify) -> PeerEvent {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(event) = poll_ready_peer_event(peers) {
            return event;
        }
        notified.await;
    }
}

fn poll_startup_hello_event(peers: &mut [PeerChannel]) -> Option<(usize, Option<CheckedPayload>)> {
    for peer in peers.iter_mut() {
        if peer.hello_received {
            continue;
        }
        match peer.control_rx.try_recv() {
            Ok(payload) => return Some((peer.index, Some(payload))),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Some((peer.index, None)),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if *peer.eof_rx.borrow() {
                    if let Ok(payload) = peer.control_rx.try_recv() {
                        return Some((peer.index, Some(payload)));
                    }
                    return Some((peer.index, None));
                }
            }
        }
    }
    None
}

async fn wait_startup_hello_event(
    peers: &mut [PeerChannel],
    notify: &Notify,
) -> (usize, Option<CheckedPayload>) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(event) = poll_startup_hello_event(peers) {
            return event;
        }
        notified.await;
    }
}

fn poll_startup_ready_event(peers: &mut [PeerChannel]) -> Option<(usize, Option<CheckedPayload>)> {
    for peer in peers.iter_mut() {
        if peer.start_ready_received {
            continue;
        }
        match peer.control_rx.try_recv() {
            Ok(payload) => return Some((peer.index, Some(payload))),
            Err(std::sync::mpsc::TryRecvError::Disconnected) => return Some((peer.index, None)),
            Err(std::sync::mpsc::TryRecvError::Empty) => {
                if *peer.eof_rx.borrow() {
                    if let Ok(payload) = peer.control_rx.try_recv() {
                        return Some((peer.index, Some(payload)));
                    }
                    return Some((peer.index, None));
                }
            }
        }
    }
    None
}

async fn wait_startup_ready_event(
    peers: &mut [PeerChannel],
    notify: &Notify,
) -> (usize, Option<CheckedPayload>) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(event) = poll_startup_ready_event(peers) {
            return event;
        }
        notified.await;
    }
}

async fn wait_external_cancel(token: Option<&TokioCancelToken>) {
    match token {
        Some(token) => token.cancelled().await,
        None => std::future::pending::<()>().await,
    }
}

async fn best_effort_broadcast_refusal(peers: &[PeerChannel], code: u16, max_wait: Duration) {
    let mut receipts = Vec::new();
    for peer in peers {
        if peer.eof_reported {
            continue;
        }
        let Some(identity) = peer.outbound_link else {
            continue;
        };
        if let Ok(Some(receipt)) = enqueue_packet(
            &peer.sender,
            CONTROL_CHANNEL_ID,
            CheckedLane::Control,
            PacketKind::Refused { code },
            identity,
            true,
        ) {
            receipts.push(receipt);
        }
    }
    if receipts.is_empty() || max_wait.is_zero() {
        return;
    }
    let flush_all = async move {
        let mut futures = Vec::with_capacity(receipts.len());
        for receipt in receipts {
            futures.push(receipt.wait());
        }
        let _ = futures_util::future::join_all(futures).await;
    };
    let _ = tokio::time::timeout(max_wait, flush_all).await;
}

/// Drive all local worker completions concurrently without blocking early
/// failure propagation. Retains `outputs` and its metadata lease until every
/// worker completion actually settles (never aborted on cleanup timeout).
async fn drive_checked_workers(
    mut completions: Vec<DataflowCompletion>,
    worker_cancels: Vec<CancellationToken>,
    dataflow_cancel: CancellationToken,
    outputs: Arc<OutputTracker>,
    worker_status_tx: watch::Sender<WorkerStatus>,
    local_workers_tx: watch::Sender<Option<std::result::Result<(), Arc<Error>>>>,
    _task_lease: BudgetLease,
) {
    let mut resolved = vec![false; completions.len()];
    let mut first_error: Option<Arc<Error>> = None;
    let mut published_early_non_cancel = false;
    let mut published_early_any = false;

    std::future::poll_fn(|cx| {
        let mut all_done = true;
        for idx in 0..completions.len() {
            if resolved[idx] {
                continue;
            }
            match Pin::new(&mut completions[idx]).poll(cx) {
                Poll::Ready(Ok(())) => {
                    resolved[idx] = true;
                }
                Poll::Ready(Err(err)) => {
                    resolved[idx] = true;
                    let is_cancel = err.is_cancellation();
                    let err = Arc::new(err);
                    let upgraded = match &first_error {
                        None => {
                            first_error = Some(Arc::clone(&err));
                            true
                        }
                        Some(existing) if existing.is_cancellation() && !is_cancel => {
                            first_error = Some(Arc::clone(&err));
                            true
                        }
                        Some(_) => false,
                    };
                    if !dataflow_cancel.is_cancelled() {
                        dataflow_cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                            detail: first_error
                                .as_ref()
                                .map_or_else(|| "checked worker failed".into(), |e| e.to_string()),
                        });
                    }
                    for cancel in &worker_cancels {
                        if !cancel.is_cancelled() {
                            cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                                detail: "sibling checked worker failed".into(),
                            });
                        }
                    }
                    if upgraded
                        && (!published_early_any || (!is_cancel && !published_early_non_cancel))
                    {
                        published_early_any = true;
                        if !is_cancel {
                            published_early_non_cancel = true;
                        }
                        if let Some(err) = &first_error {
                            let _ =
                                worker_status_tx.send(WorkerStatus::FailedEarly(Arc::clone(err)));
                        }
                    }
                }
                Poll::Pending => {
                    all_done = false;
                }
            }
        }
        if all_done {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await;

    let final_outcome = match first_error {
        Some(err) => Err(err),
        None => Ok(()),
    };
    let _ = worker_status_tx.send(WorkerStatus::Finished(final_outcome.clone()));
    let _ = local_workers_tx.send(Some(final_outcome));
    drop(outputs);
}

struct CleanupResult {
    all_joined: bool,
    error: Option<CheckedFailure>,
}

async fn join_owner_and_workers(
    owner: CheckedTaskOwner,
    worker_join: Option<JoinHandle<()>>,
    deadline: Instant,
    abort_mode: bool,
    budget: &CheckedBudget,
    flags_tx: Arc<watch::Sender<RunCompletionFlags>>,
    runtime_handle: &tokio::runtime::Handle,
) -> CleanupResult {
    owner.close();
    if abort_mode {
        budget.close();
    }
    let owner_res = owner.join_until(deadline).await;
    let owner_unconfirmed = matches!(owner_res, Err(CheckedFailure::CleanupUnconfirmed));
    if !abort_mode {
        budget.close();
    }

    // Never abort `worker_join`: aborting the observer drops worker
    // completions without stopping a non-cooperative blocking callback.
    let (worker_unconfirmed, unjoined_worker, worker_panicked) = match worker_join {
        None => (false, None, false),
        Some(mut handle) => match tokio::time::timeout_at(deadline, &mut handle).await {
            Ok(Ok(())) => (false, None, false),
            Ok(Err(_)) => (false, None, true),
            Err(_) => (true, Some(handle), false),
        },
    };

    if owner_unconfirmed || worker_unconfirmed {
        flags_tx.send_modify(|flags| {
            flags.cleanup_failed = true;
        });
        let unjoined_owner = owner_unconfirmed.then_some(owner);
        runtime_handle.spawn(async move {
            if let Some(owner) = unjoined_owner {
                let _ = owner.reap().await;
            }
            if let Some(handle) = unjoined_worker {
                let _ = handle.await;
            }
            flags_tx.send_modify(|flags| {
                flags.tasks_joined = true;
            });
        });
        return CleanupResult {
            all_joined: false,
            error: Some(CheckedFailure::CleanupUnconfirmed),
        };
    }

    drop(owner);
    let error = if worker_panicked {
        Some(CheckedFailure::TaskPanicked("checked worker observer"))
    } else {
        match owner_res {
            Ok(()) => None,
            Err(err @ (CheckedFailure::CleanupForced | CheckedFailure::TaskPanicked(_))) => {
                Some(err)
            }
            Err(err) if !abort_mode => Some(err),
            Err(_) => None,
        }
    };
    flags_tx.send_modify(|flags| {
        if error.is_some() {
            flags.cleanup_failed = true;
        }
        flags.tasks_joined = true;
    });
    CleanupResult {
        all_joined: true,
        error,
    }
}

struct StartupCleanupGuard {
    owner: Option<CheckedTaskOwner>,
    worker_join: Option<JoinHandle<()>>,
    links: Option<StartupPeerLinks>,
    dataflow_cancel: CancellationToken,
    budget: CheckedBudget,
    flags_tx: Option<Arc<watch::Sender<RunCompletionFlags>>>,
    finish_timeout: Duration,
    runtime_handle: tokio::runtime::Handle,
}

impl StartupCleanupGuard {
    fn disarm(
        &mut self,
    ) -> (
        CheckedTaskOwner,
        Option<JoinHandle<()>>,
        Option<StartupPeerLinks>,
        Arc<watch::Sender<RunCompletionFlags>>,
    ) {
        (
            self.owner.take().expect("startup owner already taken"),
            self.worker_join.take(),
            self.links.take(),
            self.flags_tx
                .take()
                .expect("startup flags watch already taken"),
        )
    }

    /// Spawn cleanup onto an independent task before awaiting it, so dropping
    /// the startup future mid-cleanup still finishes abort/reap of stalled
    /// writers and workers.
    async fn cleanup_async(mut self, detail: String) -> Option<CheckedFailure> {
        let owner = self.owner.take()?;
        let worker_join = self.worker_join.take();
        let links = self.links.take();
        let flags_tx = self
            .flags_tx
            .take()
            .expect("startup flags watch still owned");
        let dataflow_cancel = self.dataflow_cancel.clone();
        let budget = self.budget.clone();
        let finish_timeout = self.finish_timeout;
        let runtime_handle = self.runtime_handle.clone();

        let task = self.runtime_handle.spawn(async move {
            if !dataflow_cancel.is_cancelled() {
                dataflow_cancel.cancel_with_reason(CancellationReason::WorkerFailed { detail });
            }
            if let Some(links) = links {
                let refusal_wait = (finish_timeout / 4).min(Duration::from_millis(200));
                best_effort_broadcast_refusal(&links.peers, REFUSAL_STARTUP, refusal_wait).await;
                drop(links);
            }
            owner.tasks().fail(CheckedFailure::Abandoned);
            let now = Instant::now();
            let deadline = now.checked_add(finish_timeout).unwrap_or(now);
            join_owner_and_workers(
                owner,
                worker_join,
                deadline,
                true,
                &budget,
                flags_tx,
                &runtime_handle,
            )
            .await
            .error
        });

        match task.await {
            Ok(err) => err,
            Err(_) => Some(CheckedFailure::TaskPanicked("checked startup cleanup")),
        }
    }
}

impl Drop for StartupCleanupGuard {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else {
            return;
        };
        let Some(flags_tx) = self.flags_tx.take() else {
            return;
        };
        if !self.dataflow_cancel.is_cancelled() {
            self.dataflow_cancel
                .cancel_with_reason(CancellationReason::HandleDropped);
        }
        owner.tasks().fail(CheckedFailure::Abandoned);
        owner.close();
        self.budget.close();
        let links = self.links.take();
        let worker_join = self.worker_join.take();
        let budget = self.budget.clone();
        let runtime_handle = self.runtime_handle.clone();
        let finish_timeout = self.finish_timeout;
        self.runtime_handle.spawn(async move {
            drop(links);
            let now = Instant::now();
            let deadline = now.checked_add(finish_timeout).unwrap_or(now);
            let _ = join_owner_and_workers(
                owner,
                worker_join,
                deadline,
                true,
                &budget,
                flags_tx,
                &runtime_handle,
            )
            .await;
        });
    }
}

struct SupervisorArgs {
    owner: CheckedTaskOwner,
    worker_join: JoinHandle<()>,
    flags_tx: Arc<watch::Sender<RunCompletionFlags>>,
    session: Arc<CheckedSession>,
    progress_handles: CheckedProgressHandles,
    peers: Vec<PeerChannel>,
    peer_notify: Arc<Notify>,
    agreement: Agreement,
    _metadata_lease: BudgetLease,
    dataflow_cancel: CancellationToken,
    runtime_cancel: CancellationToken,
    peer_down_cancel: CancellationToken,
    user_cancel: Option<TokioCancelToken>,
    worker_status_rx: watch::Receiver<WorkerStatus>,
    local_workers_rx: watch::Receiver<Option<std::result::Result<(), Arc<Error>>>>,
    output_watch: watch::Receiver<OutputState>,
    verdict_rx: oneshot::Receiver<CallerVerdict>,
    task_failure_rx: watch::Receiver<Option<Arc<CheckedFailure>>>,
    peer_registry: Arc<PeerRegistry>,
    peer_reg_id: Option<u64>,
    finish_timeout: Duration,
    runtime_handle: tokio::runtime::Handle,
}

async fn run_checked_supervisor(args: SupervisorArgs) -> SupervisorOutcome {
    let SupervisorArgs {
        owner,
        worker_join,
        flags_tx,
        session,
        progress_handles,
        mut peers,
        peer_notify,
        mut agreement,
        _metadata_lease,
        dataflow_cancel,
        runtime_cancel,
        peer_down_cancel,
        user_cancel,
        mut worker_status_rx,
        local_workers_rx,
        mut output_watch,
        mut verdict_rx,
        mut task_failure_rx,
        peer_registry,
        peer_reg_id,
        finish_timeout,
        runtime_handle,
    } = args;

    let tasks = owner.tasks();
    let budget = tasks.budget().clone();
    let mut owner_opt = Some(owner);
    let mut worker_join_opt = Some(worker_join);
    let mut progress_handles_opt = Some(progress_handles);
    let mut eos_fut: Option<
        Pin<
            Box<
                dyn Future<Output = std::result::Result<CheckedProgressHandles, CheckedFailure>>
                    + Send,
            >,
        >,
    > = None;
    let mut final_flushes: Option<
        Pin<Box<dyn Future<Output = std::result::Result<(), CheckedFailure>> + Send>>,
    > = None;

    let mut workers_finished_sent = false;
    let mut workers_failed_sent = false;
    let mut outputs_drained_sent = false;
    let mut outputs_abandoned_sent = false;
    let mut verdict_received = false;
    let mut external_cancel_sent = false;
    let mut task_failure_sent = false;
    let mut deadline_sent = false;

    let mut total_deadline: Option<Instant> = None;
    let mut agreement_deadline: Option<Instant> = None;

    let mut worker_error: Option<Arc<Error>> = None;
    let mut cancel_error: Option<Arc<Error>> = None;
    let mut transport_error: Option<Arc<Error>> = None;
    let mut cleanup_error: Option<Arc<Error>> = None;
    let mut protocol_error: Option<Arc<Error>> = None;

    let cleanup_reserve = (finish_timeout / 4)
        .min(Duration::from_millis(250))
        .max(Duration::from_millis(1).min(finish_timeout));

    let arm_deadlines = |total_dl: &mut Option<Instant>, agree_dl: &mut Option<Instant>| {
        if total_dl.is_none() {
            let now = Instant::now();
            let total = now.checked_add(finish_timeout).unwrap_or(now);
            *total_dl = Some(total);
            *agree_dl = Some(total.checked_sub(cleanup_reserve).unwrap_or(now));
        }
    };

    // Check initial output state (e.g., 0 required outputs or already abandoned).
    {
        let state = *output_watch.borrow_and_update();
        if state.abandoned {
            outputs_abandoned_sent = true;
            agreement.on_event(Event::OutputDropped);
        } else if state.remaining == 0 {
            outputs_drained_sent = true;
            agreement.on_event(Event::OutputsDrained);
        }
    }

    // Check initial task failure or cancellation state.
    if let Some(failure) = task_failure_rx.borrow_and_update().clone() {
        task_failure_sent = true;
        transport_error.get_or_insert_with(|| Arc::new(map_checked_failure("transport", &failure)));
        agreement.on_event(Event::TransportFailed);
    }

    loop {
        // Drain every ready action produced by the agreement state machine.
        while let Some(action) = agreement.next_action() {
            match action {
                Action::Broadcast(Vote::Ready) => {
                    for peer in &peers {
                        let Some(identity) = peer.outbound_link else {
                            continue;
                        };
                        if let Err(err) = enqueue_packet(
                            &peer.sender,
                            CONTROL_CHANNEL_ID,
                            CheckedLane::Control,
                            PacketKind::Ready,
                            identity,
                            false,
                        ) {
                            transport_error.get_or_insert_with(|| {
                                Arc::new(map_checked_failure("agreement", &err))
                            });
                            agreement.on_event(Event::TransportFailed);
                            break;
                        }
                    }
                }
                Action::Broadcast(Vote::Yes) => {
                    for peer in &peers {
                        let Some(identity) = peer.outbound_link else {
                            continue;
                        };
                        if let Err(err) = enqueue_packet(
                            &peer.sender,
                            CONTROL_CHANNEL_ID,
                            CheckedLane::Control,
                            PacketKind::Yes,
                            identity,
                            false,
                        ) {
                            transport_error.get_or_insert_with(|| {
                                Arc::new(map_checked_failure("agreement", &err))
                            });
                            agreement.on_event(Event::TransportFailed);
                            break;
                        }
                    }
                }
                Action::Broadcast(Vote::Receipt) => {
                    if peers.is_empty() {
                        agreement.on_event(Event::FinalWritesFlushed);
                    } else {
                        let mut receipts = Vec::with_capacity(peers.len());
                        let mut send_err = None;
                        for peer in &peers {
                            let Some(identity) = peer.outbound_link else {
                                continue;
                            };
                            match enqueue_packet(
                                &peer.sender,
                                CONTROL_CHANNEL_ID,
                                CheckedLane::Control,
                                PacketKind::Receipt,
                                identity,
                                true,
                            ) {
                                Ok(Some(receipt)) => receipts.push(receipt),
                                Ok(None) => {
                                    send_err = Some(CheckedFailure::Protocol(
                                        "missing write receipt for final checked receipt",
                                    ));
                                    break;
                                }
                                Err(err) => {
                                    send_err = Some(err);
                                    break;
                                }
                            }
                        }
                        if let Some(err) = send_err {
                            transport_error.get_or_insert_with(|| {
                                Arc::new(map_checked_failure("agreement", &err))
                            });
                            agreement.on_event(Event::TransportFailed);
                        } else {
                            final_flushes = Some(Box::pin(async move {
                                for receipt in receipts {
                                    receipt.wait().await?;
                                }
                                Ok(())
                            }));
                        }
                    }
                }
                Action::BroadcastRefusal(failure) => {
                    if !matches!(failure, Failure::Caller) {
                        flags_tx.send_modify(|flags| {
                            flags.native_failed = true;
                        });
                    }
                    arm_deadlines(&mut total_deadline, &mut agreement_deadline);
                    if !dataflow_cancel.is_cancelled() {
                        dataflow_cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                            detail: format!("checked cluster run refused: {failure:?}"),
                        });
                    }
                    let remaining = total_deadline
                        .unwrap()
                        .saturating_duration_since(Instant::now());
                    let wait = (remaining / 4).min(Duration::from_millis(250));
                    best_effort_broadcast_refusal(&peers, refusal_code_for_failure(failure), wait)
                        .await;
                }
                Action::DrainAndJoin => {
                    arm_deadlines(&mut total_deadline, &mut agreement_deadline);
                    eos_fut = None;
                    final_flushes = None;
                    for peer in &peers {
                        let _ = session.expect_eof(&peer.node_id);
                    }
                    let deadline = total_deadline.unwrap();
                    let successful = if let Some(owner) = owner_opt.take() {
                        let res = join_owner_and_workers(
                            owner,
                            worker_join_opt.take(),
                            deadline,
                            false,
                            &budget,
                            Arc::clone(&flags_tx),
                            &runtime_handle,
                        )
                        .await;
                        if let Some(err) = res.error {
                            cleanup_error.get_or_insert_with(|| {
                                Arc::new(map_checked_failure("cleanup", &err))
                            });
                            false
                        } else {
                            res.all_joined
                        }
                    } else {
                        false
                    };
                    agreement.on_event(Event::CleanupJoined { successful });
                }
                Action::AbortAndJoin => {
                    arm_deadlines(&mut total_deadline, &mut agreement_deadline);
                    eos_fut = None;
                    final_flushes = None;
                    if !dataflow_cancel.is_cancelled() {
                        dataflow_cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                            detail: "checked cluster aborting run".into(),
                        });
                    }
                    tasks.fail(CheckedFailure::Abandoned);
                    let deadline = total_deadline.unwrap();
                    let successful = if let Some(owner) = owner_opt.take() {
                        let res = join_owner_and_workers(
                            owner,
                            worker_join_opt.take(),
                            deadline,
                            true,
                            &budget,
                            Arc::clone(&flags_tx),
                            &runtime_handle,
                        )
                        .await;
                        if let Some(err) = res.error {
                            cleanup_error.get_or_insert_with(|| {
                                Arc::new(map_checked_failure("cleanup", &err))
                            });
                            false
                        } else {
                            res.all_joined
                        }
                    } else {
                        false
                    };
                    agreement.on_event(Event::CleanupJoined { successful });
                }
            }
        }

        if let Some(result) = agreement.outcome() {
            if let Some(reg_id) = peer_reg_id {
                peer_registry.unregister(reg_id);
            }
            // Refresh worker error from both `worker_status_rx` (captures early
            // failure even if another worker remains blocked during cleanup)
            // and `local_workers_rx` (captures final settled non-cancel error).
            let latest_early = match worker_status_rx.borrow().clone() {
                WorkerStatus::FailedEarly(err) | WorkerStatus::Finished(Err(err)) => Some(err),
                _ => None,
            };
            let latest_final = match local_workers_rx.borrow().clone() {
                Some(Err(err)) => Some(err),
                _ => None,
            };
            for candidate in [latest_early, latest_final].into_iter().flatten() {
                let should_upgrade = match &worker_error {
                    None => !candidate.is_cancellation(),
                    Some(existing) => existing.is_cancellation() && !candidate.is_cancellation(),
                };
                if should_upgrade {
                    worker_error = Some(candidate);
                }
            }
            let has_non_caller_or_cleanup_failure = matches!(result, Err(failure) if !matches!(failure, Failure::Caller))
                || cleanup_error.is_some();
            let (native_error, returned_originating_worker) = build_native_error(
                result,
                &peers,
                worker_error,
                cancel_error,
                transport_error,
                protocol_error,
                cleanup_error,
            );
            if returned_originating_worker || has_non_caller_or_cleanup_failure {
                flags_tx.send_modify(|flags| {
                    if returned_originating_worker {
                        flags.originating_worker_failed = true;
                    }
                    if has_non_caller_or_cleanup_failure {
                        flags.native_failed = true;
                    }
                });
            }
            drop(progress_handles_opt);
            drop(peers);
            drop(session);
            return SupervisorOutcome {
                result,
                native_error,
            };
        }

        // Wait for the next event while polling all sources concurrently.
        tokio::select! {
            // 1. Worker observer milestones (early failure or all-workers done).
            changed = worker_status_rx.changed(), if !workers_finished_sent => {
                if changed.is_err() {
                    if !workers_failed_sent {
                        workers_failed_sent = true;
                        agreement.on_event(Event::WorkersFailed);
                    }
                    workers_finished_sent = true;
                } else {
                    let status = worker_status_rx.borrow_and_update().clone();
                    match status {
                        WorkerStatus::Running => {}
                        WorkerStatus::FailedEarly(err) => {
                            let upgrade = match &worker_error {
                                None => true,
                                Some(existing) => existing.is_cancellation() && !err.is_cancellation(),
                            };
                            if upgrade {
                                worker_error = Some(err);
                            }
                            if !workers_failed_sent {
                                workers_failed_sent = true;
                                agreement.on_event(Event::WorkersFailed);
                            }
                        }
                        WorkerStatus::Finished(Ok(())) => {
                            workers_finished_sent = true;
                            if let Some(mut handles) = progress_handles_opt.take() {
                                eos_fut = Some(Box::pin(async move {
                                    handles.enqueue_end_of_streams().await?;
                                    if !handles.outbound_complete() {
                                        return Err(CheckedFailure::Protocol(
                                            "checked progress outbound seals/EOS incomplete",
                                        ));
                                    }
                                    Ok(handles)
                                }));
                            }
                        }
                        WorkerStatus::Finished(Err(err)) => {
                            workers_finished_sent = true;
                            let upgrade = match &worker_error {
                                None => true,
                                Some(existing) => existing.is_cancellation() && !err.is_cancellation(),
                            };
                            if upgrade {
                                worker_error = Some(err);
                            }
                            if !workers_failed_sent {
                                workers_failed_sent = true;
                                agreement.on_event(Event::WorkersFailed);
                            }
                        }
                    }
                }
            }

            // 2. Progress EOS completion -> seal normal lanes -> enqueue FIFO fences.
            eos_res = async { eos_fut.as_mut().unwrap().await }, if eos_fut.is_some() => {
                eos_fut = None;
                match eos_res {
                    Ok(handles) => {
                        progress_handles_opt = Some(handles);
                        let mut fence_err = None;
                        for peer in &mut peers {
                            peer.sender.seal_normal();
                            if let Some(identity) = peer.outbound_link {
                                match enqueue_packet(
                                    &peer.sender,
                                    CHECKED_FIFO_CHANNEL_ID,
                                    CheckedLane::FifoMarker,
                                    PacketKind::FifoFence,
                                    identity,
                                    false,
                                ) {
                                    Ok(_) => peer.fence_sent = true,
                                    Err(err) => {
                                        fence_err = Some(err);
                                        break;
                                    }
                                }
                            }
                        }
                        if let Some(err) = fence_err {
                            transport_error
                                .get_or_insert_with(|| Arc::new(map_checked_failure("fifo_fence", &err)));
                            agreement.on_event(Event::TransportFailed);
                        } else {
                            agreement.on_event(Event::WorkersSucceeded);
                        }
                    }
                    Err(err) => {
                        transport_error
                            .get_or_insert_with(|| Arc::new(map_checked_failure("progress_eos", &err)));
                        agreement.on_event(Event::TransportFailed);
                    }
                }
            }

            // 3. Final Receipt write flush completion.
            flush_res = async { final_flushes.as_mut().unwrap().await }, if final_flushes.is_some() => {
                final_flushes = None;
                match flush_res {
                    Ok(()) => agreement.on_event(Event::FinalWritesFlushed),
                    Err(err) => {
                        transport_error
                            .get_or_insert_with(|| Arc::new(map_checked_failure("final_flush", &err)));
                        agreement.on_event(Event::TransportFailed);
                    }
                }
            }

            // 4. Required output EOF / abandonment witness.
            changed = output_watch.changed(), if !outputs_abandoned_sent && !outputs_drained_sent => {
                if changed.is_err() {
                    outputs_abandoned_sent = true;
                    agreement.on_event(Event::OutputDropped);
                } else {
                    let state = *output_watch.borrow_and_update();
                    if state.abandoned {
                        outputs_abandoned_sent = true;
                        agreement.on_event(Event::OutputDropped);
                    } else if state.remaining == 0 {
                        outputs_drained_sent = true;
                        agreement.on_event(Event::OutputsDrained);
                    }
                }
            }

            // 5. Caller finish() verdict or handle abandonment.
            verdict = &mut verdict_rx, if !verdict_received => {
                verdict_received = true;
                arm_deadlines(&mut total_deadline, &mut agreement_deadline);
                match verdict {
                    Ok(CallerVerdict::Accepted) => agreement.on_event(Event::CallerAccepted),
                    Ok(CallerVerdict::Refused) => agreement.on_event(Event::CallerRefused),
                    Err(_) => {
                        cancel_error.get_or_insert_with(|| {
                            Arc::new(Error::Cancelled {
                                reason: Some(CancellationReason::HandleDropped),
                            })
                        });
                        agreement.on_event(Event::Cancelled);
                    }
                }
            }

            // 6. External cancellation (caller token, runtime shutdown, peer_down)
            // stays active through checked finish.
            _ = wait_external_cancel(user_cancel.as_ref()), if !external_cancel_sent && user_cancel.is_some() => {
                external_cancel_sent = true;
                dataflow_cancel.cancel_with_reason(CancellationReason::UserRequested);
                cancel_error.get_or_insert_with(|| {
                    Arc::new(Error::Cancelled {
                        reason: Some(CancellationReason::UserRequested),
                    })
                });
                agreement.on_event(Event::Cancelled);
            }
            _ = runtime_cancel.cancelled_async(), if !external_cancel_sent => {
                external_cancel_sent = true;
                let reason = runtime_cancel.reason().or(Some(CancellationReason::RuntimeShutdown));
                if let Some(r) = reason.clone() {
                    dataflow_cancel.cancel_with_reason(r);
                } else {
                    dataflow_cancel.cancel();
                }
                cancel_error.get_or_insert_with(|| Arc::new(Error::Cancelled { reason }));
                agreement.on_event(Event::Cancelled);
            }
            _ = peer_down_cancel.cancelled_async(), if !external_cancel_sent => {
                external_cancel_sent = true;
                let reason = peer_down_cancel.reason();
                if let Some(r) = reason.clone() {
                    dataflow_cancel.cancel_with_reason(r);
                } else {
                    dataflow_cancel.cancel();
                }
                cancel_error.get_or_insert_with(|| Arc::new(Error::Cancelled { reason }));
                agreement.on_event(Event::Cancelled);
            }

            // 7. Transport / owned task failure notification.
            changed = task_failure_rx.changed(), if !task_failure_sent => {
                if changed.is_ok()
                    && let Some(failure) = task_failure_rx.borrow_and_update().clone()
                {
                    task_failure_sent = true;
                    transport_error
                        .get_or_insert_with(|| Arc::new(map_checked_failure("transport", &failure)));
                    agreement.on_event(Event::TransportFailed);
                }
            }

            // 8. Inbound peer FIFO fences, FIFO acks, control packets, and EOF.
            event = wait_peer_event(&mut peers, &peer_notify), if !peers.is_empty() => {
                match event {
                    PeerEvent::Fence(idx, payload) => {
                        let peer = &mut peers[idx];
                        let decoded = peer
                            .inbound_link
                            .ok_or(ProtocolError::Nonce)
                            .and_then(|id| PacketKind::decode_expected(payload.as_slice(), id));
                        drop(payload);
                        match decoded {
                            Ok(PacketKind::FifoFence) if !peer.fence_received => {
                                peer.fence_received = true;
                                if let Some(identity) = peer.outbound_link {
                                    if let Err(err) = enqueue_packet(
                                        &peer.sender,
                                        CHECKED_FIFO_ACK_CHANNEL_ID,
                                        CheckedLane::FifoMarker,
                                        PacketKind::FifoAck,
                                        identity,
                                        false,
                                    ) {
                                        transport_error.get_or_insert_with(|| {
                                            Arc::new(map_checked_failure("fifo_ack", &err))
                                        });
                                        agreement.on_event(Event::TransportFailed);
                                        continue;
                                    }
                                }
                                agreement.on_event(Event::InboundSealed(idx));
                            }
                            Ok(PacketKind::FifoFence) => {
                                // Exact duplicate fence with verified LinkIdentity is idempotent.
                            }
                            Ok(other) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "fifo_fence",
                                        Some(peer.node_id.clone()),
                                        format!("unexpected packet {other:?} on FIFO fence channel"),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                            Err(err) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "fifo_fence",
                                        Some(peer.node_id.clone()),
                                        err.to_string(),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                        }
                    }
                    PeerEvent::Ack(idx, payload) => {
                        let peer = &mut peers[idx];
                        let decoded = peer
                            .inbound_link
                            .ok_or(ProtocolError::Nonce)
                            .and_then(|id| PacketKind::decode_expected(payload.as_slice(), id));
                        drop(payload);
                        match decoded {
                            Ok(PacketKind::FifoAck) if peer.fence_sent && !peer.ack_received => {
                                peer.ack_received = true;
                                agreement.on_event(Event::OutboundAcknowledged(idx));
                            }
                            Ok(PacketKind::FifoAck) if peer.fence_sent && peer.ack_received => {
                                // Exact duplicate FIFO acknowledgement is idempotent.
                            }
                            Ok(PacketKind::FifoAck) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "fifo_ack",
                                        Some(peer.node_id.clone()),
                                        "premature checked FIFO acknowledgement before fence",
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                            Ok(other) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "fifo_ack",
                                        Some(peer.node_id.clone()),
                                        format!("unexpected packet {other:?} on FIFO ack channel"),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                            Err(err) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "fifo_ack",
                                        Some(peer.node_id.clone()),
                                        err.to_string(),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                        }
                    }
                    PeerEvent::Control(idx, payload) => {
                        let peer = &peers[idx];
                        let decoded = peer
                            .inbound_link
                            .ok_or(ProtocolError::Nonce)
                            .and_then(|id| PacketKind::decode_expected(payload.as_slice(), id));
                        drop(payload);
                        match decoded {
                            Ok(PacketKind::Ready) => agreement.on_event(Event::PeerVote {
                                peer: idx,
                                vote: Vote::Ready,
                            }),
                            Ok(PacketKind::Yes) => agreement.on_event(Event::PeerVote {
                                peer: idx,
                                vote: Vote::Yes,
                            }),
                            Ok(PacketKind::Receipt) => agreement.on_event(Event::PeerVote {
                                peer: idx,
                                vote: Vote::Receipt,
                            }),
                            Ok(PacketKind::Refused { code }) => {
                                agreement.on_event(Event::PeerRefused { peer: idx, code });
                            }
                            Ok(other) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "control",
                                        Some(peer.node_id.clone()),
                                        format!("unexpected control packet {other:?}"),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                            Err(err) => {
                                protocol_error.get_or_insert_with(|| {
                                    Arc::new(checked_error(
                                        "control",
                                        Some(peer.node_id.clone()),
                                        err.to_string(),
                                    ))
                                });
                                agreement.on_event(Event::TransportFailed);
                            }
                        }
                    }
                    PeerEvent::Eof(idx) => {
                        agreement.on_event(Event::PeerClosed(idx));
                        if agreement.failure().is_none() {
                            let _ = session.expect_eof(&peers[idx].node_id);
                        }
                    }
                }
            }

            // 9. Agreement deadline (leaves cleanup_reserve inside finish_timeout).
            _ = tokio::time::sleep_until(agreement_deadline.unwrap_or_else(Instant::now)), if agreement_deadline.is_some() && !deadline_sent => {
                deadline_sent = true;
                agreement.on_event(Event::Deadline);
            }
        }
    }
}

#[derive(Debug)]
struct CleanupChainedError {
    primary: Arc<Error>,
    cleanup: Arc<Error>,
}

impl fmt::Display for CleanupChainedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}; cleanup failed: {}", self.primary, self.cleanup)
    }
}

impl std::error::Error for CleanupChainedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.primary.as_ref())
    }
}

fn attach_cleanup_context(
    primary: Arc<Error>,
    cleanup: Option<Arc<Error>>,
    preserve_worker_chain: bool,
) -> Arc<Error> {
    let Some(cleanup) = cleanup else {
        return primary;
    };
    match primary.as_ref() {
        Error::Operator {
            operator,
            worker_index,
            ..
        }
        | Error::OperatorPanic {
            operator,
            worker_index,
            ..
        } => Arc::new(Error::Operator {
            operator: operator.clone(),
            worker_index: *worker_index,
            source: Box::new(CleanupChainedError { primary, cleanup }),
        }),
        _ if preserve_worker_chain => Arc::new(Error::Operator {
            operator: "checked-worker".into(),
            worker_index: None,
            source: Box::new(CleanupChainedError { primary, cleanup }),
        }),
        _ => Arc::new(checked_error(
            "cleanup",
            None,
            format!("{primary}; cleanup failed: {cleanup}"),
        )),
    }
}

/// Returns `(native_error, returned_originating_worker)` where the boolean is
/// `true` iff the returned error actually represents the non-cancellation local
/// worker error (optionally chained with cleanup failure context).
fn build_native_error(
    result: std::result::Result<(), Failure>,
    peers: &[PeerChannel],
    worker_error: Option<Arc<Error>>,
    cancel_error: Option<Arc<Error>>,
    transport_error: Option<Arc<Error>>,
    protocol_error: Option<Arc<Error>>,
    cleanup_error: Option<Arc<Error>>,
) -> (Option<Arc<Error>>, bool) {
    let Err(failure) = result else {
        return (None, false);
    };
    let peer_name = |idx: usize| peers.get(idx).map(|p| p.node_id.clone());
    let non_cancel_worker = worker_error
        .as_ref()
        .filter(|err| !err.is_cancellation())
        .cloned();
    match failure {
        Failure::Workers => {
            let is_originating = non_cancel_worker.is_some();
            let primary = worker_error.unwrap_or_else(|| {
                Arc::new(checked_error(
                    "workers",
                    None,
                    "local checked worker failed",
                ))
            });
            (
                Some(attach_cleanup_context(
                    primary,
                    cleanup_error,
                    is_originating,
                )),
                is_originating,
            )
        }
        Failure::Caller => {
            let is_originating = non_cancel_worker.is_some();
            let primary = non_cancel_worker.or(protocol_error).or(transport_error);
            match (primary, cleanup_error) {
                (Some(p), c) => (
                    Some(attach_cleanup_context(p, c, is_originating)),
                    is_originating,
                ),
                (None, Some(c)) => (Some(c), false),
                (None, None) => (None, false),
            }
        }
        Failure::OutputDropped => {
            let is_originating = non_cancel_worker.is_some();
            let primary = non_cancel_worker.unwrap_or_else(|| {
                Arc::new(checked_error(
                    "output",
                    None,
                    "required checked output receiver was dropped or left untaken before EOF",
                ))
            });
            (
                Some(attach_cleanup_context(
                    primary,
                    cleanup_error,
                    is_originating,
                )),
                is_originating,
            )
        }
        Failure::Cancelled => {
            let cancel_err = cancel_error.unwrap_or_else(|| {
                Arc::new(Error::Cancelled {
                    reason: Some(CancellationReason::UserRequested),
                })
            });
            match non_cancel_worker {
                Some(worker_err) => (
                    Some(attach_cleanup_context(worker_err, cleanup_error, true)),
                    true,
                ),
                None => (
                    Some(attach_cleanup_context(cancel_err, cleanup_error, false)),
                    false,
                ),
            }
        }
        Failure::Transport => {
            let is_originating = protocol_error.is_none() && non_cancel_worker.is_some();
            let primary = protocol_error
                .or(non_cancel_worker)
                .or(transport_error)
                .unwrap_or_else(|| {
                    Arc::new(checked_error("transport", None, "checked transport failed"))
                });
            (
                Some(attach_cleanup_context(
                    primary,
                    cleanup_error,
                    is_originating,
                )),
                is_originating,
            )
        }
        Failure::Deadline => {
            let primary = Arc::new(checked_error(
                "finish_timeout",
                None,
                "checked finish timed out waiting for peer agreement",
            ));
            (
                Some(attach_cleanup_context(primary, cleanup_error, false)),
                false,
            )
        }
        Failure::Cleanup => (
            Some(cleanup_error.unwrap_or_else(|| {
                Arc::new(checked_error(
                    "cleanup",
                    None,
                    "checked task cleanup failed or required forced abort",
                ))
            })),
            false,
        ),
        Failure::PeerRefused { peer, code } => {
            // Preserve a local non-cancellation worker error if one originated
            // on this node concurrently with a peer's refusal.
            let is_originating = non_cancel_worker.is_some();
            let primary = non_cancel_worker.unwrap_or_else(|| {
                Arc::new(checked_error(
                    "agreement",
                    peer_name(peer),
                    format!("peer refused ({}, code {code})", refusal_code_label(code)),
                ))
            });
            (
                Some(attach_cleanup_context(
                    primary,
                    cleanup_error,
                    is_originating,
                )),
                is_originating,
            )
        }
        Failure::PeerDisconnected { peer } => {
            let is_originating = non_cancel_worker.is_some();
            let primary = non_cancel_worker.unwrap_or_else(|| {
                Arc::new(checked_error(
                    "agreement",
                    peer_name(peer),
                    "peer closed connection before completing checked agreement",
                ))
            });
            (
                Some(attach_cleanup_context(
                    primary,
                    cleanup_error,
                    is_originating,
                )),
                is_originating,
            )
        }
        Failure::InvalidPeer { peer } => {
            let primary = Arc::new(checked_error(
                "agreement",
                peer_name(peer),
                format!("invalid peer slot {peer}"),
            ));
            (
                Some(attach_cleanup_context(primary, cleanup_error, false)),
                false,
            )
        }
        Failure::InvalidVote { peer } => {
            let primary = Arc::new(checked_error(
                "agreement",
                peer_name(peer),
                "out-of-order or invalid peer agreement vote",
            ));
            (
                Some(attach_cleanup_context(primary, cleanup_error, false)),
                false,
            )
        }
        Failure::InvalidLocalTransition => {
            let primary = Arc::new(checked_error(
                "agreement",
                None,
                "invalid local checked agreement transition",
            ));
            (
                Some(attach_cleanup_context(primary, cleanup_error, false)),
                false,
            )
        }
    }
}

impl RuntimeHandle {
    /// Spawn a multi-node cluster dataflow with bounded dedicated transport,
    /// unanimous application-level outcome agreement, and awaited run cleanup.
    ///
    /// Unlike [`spawn_cluster_async`](Self::spawn_cluster_async), checked runs:
    /// - Share one run-wide native transport byte allowance across all peer lanes.
    /// - Reject legacy v6 peers, shared transport, [`IoMode::Sync`],
    ///   `source_async`, probes, and `drain_on_cancel` explicitly.
    /// - Separate local worker completion ([`CheckedClusterCompletion::local_workers`])
    ///   and required output EOF witnessing ([`CheckedClusterIo`]) from unanimous
    ///   terminal agreement and awaited task cleanup ([`CheckedClusterCompletion::finish`]).
    ///
    /// Any error after transport resources are constructed awaits cleanup of
    /// those run-owned tasks before returning `Err`.
    ///
    /// # Example
    ///
    /// ```no_run
    /// # use std::num::NonZeroUsize;
    /// # use std::time::Duration;
    /// # use instancy::{
    /// #     CheckedClusterOptions, ClusterTopology, DataflowId, IoMode, NodeConfig,
    /// #     RuntimeConfig, RuntimeHandle, SpawnOptions,
    /// #     communication::ClusterSpawnTransport,
    /// # };
    /// # async fn example() -> instancy::Result<()> {
    /// let rt = RuntimeHandle::new(RuntimeConfig::default())?;
    /// let topology = ClusterTopology::multi_node(vec![NodeConfig::new("node-a", 1)])?;
    /// let options = CheckedClusterOptions::new(
    ///     SpawnOptions::new().io_mode(IoMode::Async),
    ///     NonZeroUsize::new(128 * 1024).unwrap(),
    ///     Duration::from_secs(5),
    /// )?;
    /// let (mut io, completion) = rt
    ///     .spawn_cluster_checked_async::<u64, _, tokio::io::DuplexStream, tokio::io::DuplexStream>(
    ///         "checked-example",
    ///         topology,
    ///         "node-a",
    ///         DataflowId::new(),
    ///         ClusterSpawnTransport::dedicated(Vec::new(), 1),
    ///         Duration::from_secs(5),
    ///         |b| {
    ///             b.input::<u64>("in")?.with_capacity(2)?.output("out")?;
    ///             Ok(())
    ///         },
    ///         rt.tokio_handle(),
    ///         options,
    ///     )
    ///     .await?;
    /// let input = io.take_async_input::<u64>(0, "in")?;
    /// let mut output = io.take_async_output::<u64>(0, "out")?;
    /// drop(input);
    /// while output.recv().await.is_some() {}
    /// let _ = completion.local_workers().await;
    /// let _ = completion.finish::<std::io::Error>(Ok(())).await;
    /// # Ok(())
    /// # }
    /// ```
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_cluster_checked_async<T, F, R, W>(
        &self,
        name: &str,
        topology: ClusterTopology,
        local_node_id: &str,
        dataflow_id: DataflowId,
        transport_config: ClusterSpawnTransport<R, W>,
        handshake_timeout: Duration,
        build: F,
        runtime_handle: &tokio::runtime::Handle,
        options: CheckedClusterOptions,
    ) -> Result<(CheckedClusterIo<T>, CheckedClusterCompletion)>
    where
        T: Timestamp + ExchangeData,
        F: Fn(&mut DataflowBuilder<T>) -> Result<()>,
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        if dataflow_id.is_nil() {
            return Err(invalid_config(
                "checked cluster requires a non-nil DataflowId",
            ));
        }
        if handshake_timeout.is_zero() || Instant::now().checked_add(handshake_timeout).is_none() {
            return Err(invalid_config(
                "checked cluster handshake_timeout must be non-zero and representable",
            ));
        }
        if options.finish_timeout.is_zero()
            || Instant::now().checked_add(options.finish_timeout).is_none()
        {
            return Err(invalid_config(
                "checked cluster finish_timeout must be non-zero and representable",
            ));
        }
        if options.spawn.io_mode != IoMode::Async {
            return Err(invalid_config(
                "checked cluster runs require SpawnOptions::io_mode(IoMode::Async)",
            ));
        }
        if options.spawn.drain_timeout.is_some() {
            return Err(invalid_config(
                "checked cluster runs do not support drain_on_cancel",
            ));
        }

        let (connections, transport_capacity) = match transport_config {
            ClusterSpawnTransport::Dedicated {
                connections,
                capacity,
            } => (connections, capacity),
            ClusterSpawnTransport::Shared { .. } => {
                return Err(invalid_config(
                    "checked cluster runs require ClusterSpawnTransport::Dedicated; shared transport is unsupported",
                ));
            }
        };
        if transport_capacity == 0 {
            return Err(invalid_config(
                "cluster transport capacity must be at least 1",
            ));
        }

        topology.validate()?;
        let total_workers = topology.total_workers();
        let (local_start, local_end) = topology.worker_range(local_node_id).ok_or_else(|| {
            Error::Topology(TopologyError::NodeNotFound {
                node_id: local_node_id.to_string(),
            })
        })?;
        let local_member_idx = topology
            .nodes
            .iter()
            .position(|node| node.node_id == local_node_id)
            .and_then(|idx| u32::try_from(idx).ok())
            .ok_or_else(|| invalid_config("local node index overflows u32"))?;
        let num_local = local_end - local_start;

        // Validate dedicated peer connections match topology exactly.
        let mut conn_by_peer: HashMap<String, PeerConnection<R, W>> =
            HashMap::with_capacity(connections.len());
        {
            let mut expected_peers: HashSet<&str> = topology
                .nodes
                .iter()
                .map(|n| n.node_id.as_str())
                .filter(|id| *id != local_node_id)
                .collect();
            for conn in connections {
                if conn.node_id == local_node_id {
                    return Err(invalid_config(format!(
                        "connection to self ('{local_node_id}') is not allowed"
                    )));
                }
                if !expected_peers.remove(conn.node_id.as_str()) {
                    return Err(invalid_config(format!(
                        "unexpected or duplicate connection to peer '{}'",
                        conn.node_id
                    )));
                }
                conn_by_peer.insert(conn.node_id.clone(), conn);
            }
            if !expected_peers.is_empty() {
                let mut missing: Vec<_> = expected_peers.into_iter().collect();
                missing.sort_unstable();
                return Err(invalid_config(format!(
                    "missing connections to peers: {missing:?}"
                )));
            }
        }

        // Order remote peers deterministically in topology order.
        let mut remote_peers: Vec<(String, usize, usize, u32)> = Vec::new();
        let mut ordered_connections: Vec<PeerConnection<R, W>> =
            Vec::with_capacity(conn_by_peer.len());
        for (member_idx, node) in topology.nodes.iter().enumerate() {
            if node.node_id == local_node_id {
                continue;
            }
            let member_idx = u32::try_from(member_idx)
                .map_err(|_| invalid_config("topology member index overflows u32"))?;
            let (start, end) = topology.worker_range(&node.node_id).ok_or_else(|| {
                Error::Topology(TopologyError::NodeNotFound {
                    node_id: node.node_id.clone(),
                })
            })?;
            let conn = conn_by_peer.remove(&node.node_id).ok_or_else(|| {
                invalid_config(format!("missing connection to peer '{}'", node.node_id))
            })?;
            remote_peers.push((node.node_id.clone(), start, end, member_idx));
            ordered_connections.push(conn);
        }

        // Phase 1: Build and validate local workers before allocating transport.
        let metrics_config = options.spawn.metrics_config.clone();
        let mut dataflows = Vec::with_capacity(num_local);
        for worker_idx in local_start..local_end {
            let mut builder = DataflowBuilder::new(format!("{name}/worker-{worker_idx}"));
            build(&mut builder)?;
            let mut df = builder.build()?;
            if !df.async_source_wiring.is_empty() || !df.probes.is_empty() {
                return Err(invalid_config(
                    "checked workers require async ports and do not support source_async or probes",
                ));
            }
            df.collect_metrics = metrics_config.operator_summary;
            df.channel_counters = metrics_config.channel_counters;
            df.activation_timeline = metrics_config.activation_timeline;
            df.frontier_timeline = metrics_config.frontier_timeline;
            df.transfer_timeline = metrics_config.transfer_timeline;
            df.min_activation_duration = metrics_config.min_activation_duration;
            df.max_timeline_events = metrics_config.max_timeline_events;
            df.drain_timeout = None;
            dataflows.push(df);
        }

        if num_local > 1 {
            validate_multi_worker_topologies(&dataflows)?;
        }
        validate_stage_parallelism(&dataflows[0], total_workers)?;
        let plan = PhysicalPlan::new(
            &dataflows[0].graph,
            &dataflows[0].stages,
            Parallelism::Uniform(total_workers),
        )?;
        let exchange_indices = dataflows[0].exchange_edge_indices();
        if exchange_indices.len() != dataflows[0].exchange_network_creators.len() {
            return Err(invalid_config(format!(
                "dataflow has {} exchange edges but {} network exchange creators",
                exchange_indices.len(),
                dataflows[0].exchange_network_creators.len()
            )));
        }
        let fingerprint = graph_fingerprint(&dataflows[0], &topology, plan.digest());

        let last_worker = total_workers - 1;
        progress_channel_id(last_worker, last_worker, total_workers)?;
        if let Some(last_edge) = exchange_indices.len().checked_sub(1) {
            NetworkEdgeMaterializer::<T, u8>::channel_id(
                last_edge,
                last_worker,
                last_worker,
                total_workers,
            )?;
        }
        let progress_codecs = ProgressCodecs::new(
            dataflows
                .first()
                .map(|df| df.progress_codec_makers.as_slice())
                .unwrap_or_default(),
        );
        progress_codecs.validate_checked().map_err(|err| {
            Error::Communication(CommunicationError::InvalidSetup(err.to_string()))
        })?;

        // Size route registrations arithmetically and admit the run budget
        // BEFORE allocating the registration vector and cloned peer names.
        let routes_per_pair = 1usize
            .checked_add(exchange_indices.len())
            .ok_or_else(|| invalid_config("checked route count overflow"))?;
        let mut registration_count = 0usize;
        let mut registration_bytes = 0usize;
        for (peer_id, peer_start, peer_end, _) in &remote_peers {
            let pairs = (peer_end - peer_start)
                .checked_mul(num_local)
                .ok_or_else(|| invalid_config("checked worker pair overflow"))?;
            let peer_routes = pairs
                .checked_mul(routes_per_pair)
                .ok_or_else(|| invalid_config("checked route count overflow"))?;
            let entry_bytes = size_of::<ChannelRegistration>()
                .checked_add(peer_id.len())
                .ok_or_else(|| invalid_config("checked route metadata overflow"))?;
            registration_count = registration_count
                .checked_add(peer_routes)
                .ok_or_else(|| invalid_config("checked route count overflow"))?;
            registration_bytes = registration_bytes
                .checked_add(
                    peer_routes
                        .checked_mul(entry_bytes)
                        .ok_or_else(|| invalid_config("checked route metadata overflow"))?,
                )
                .ok_or_else(|| invalid_config("checked route metadata overflow"))?;
        }

        let hello_len = Hello::encoded_len(&topology)
            .map_err(|err| invalid_config(format!("invalid checked topology: {err}")))?;
        let max_control = hello_len.max(PACKET_BYTES);
        let max_frame = match options.max_frame_bytes {
            Some(limit) => limit.get(),
            None => (options.transport_bytes.get() / (48 * remote_peers.len().max(1)))
                .clamp(8, MAX_MESSAGE_SIZE),
        };
        let frame_limit = u32::try_from(max_frame)
            .map_err(|_| invalid_config("checked max_frame_bytes overflows u32"))?;

        let essential =
            CheckedSession::essential_reserve(remote_peers.len(), registration_count, max_control)
                .ok_or_else(|| invalid_config("checked control reserve overflow"))?;
        let budget = CheckedBudget::new(options.transport_bytes, essential)
            .map_err(|err| map_checked_failure("budget", &CheckedFailure::Budget(err)))?;
        let max_tasks = remote_peers
            .len()
            .checked_mul(3)
            .ok_or_else(|| invalid_config("checked task count overflow"))?;
        let owner = CheckedTaskOwner::new(budget.clone(), max_tasks)
            .map_err(|err| map_checked_failure("startup", &err))?;

        // Reserve temporary setup storage before allocating `registrations`;
        // dropped immediately after `CheckedSession::new` consumes it.
        let registration_lease = if registration_bytes > 0 {
            Some(
                budget
                    .try_reserve(registration_bytes, BudgetClass::Metadata)
                    .map_err(|err| map_checked_failure("startup", &CheckedFailure::Budget(err)))?,
            )
        } else {
            None
        };
        let mut registrations = Vec::with_capacity(registration_count);
        for (peer_id, peer_start, peer_end, _) in &remote_peers {
            for src in *peer_start..*peer_end {
                for dst in local_start..local_end {
                    registrations.push(ChannelRegistration {
                        peer_node_id: peer_id.clone(),
                        channel_id: progress_channel_id(src, dst, total_workers)?,
                    });
                    for edge_order in 0..exchange_indices.len() {
                        registrations.push(ChannelRegistration {
                            peer_node_id: peer_id.clone(),
                            channel_id: NetworkEdgeMaterializer::<T, u8>::channel_id(
                                edge_order,
                                src,
                                dst,
                                total_workers,
                            )?,
                        });
                    }
                }
            }
        }

        // Guard owns `owner`, `worker_join`, and `links` across every `?` exit
        // AND future drop, guaranteeing bounded abort/reap of stalled writers.
        let dataflow_cancel = self.cancel.child_token();
        let peer_down_cancel = CancellationToken::new();
        let (flags_tx, flags_rx) = watch::channel(RunCompletionFlags::default());
        let flags_tx = Arc::new(flags_tx);
        let startup_deadline = Instant::now()
            .checked_add(handshake_timeout)
            .ok_or_else(|| invalid_config("checked cluster handshake_timeout overflows Instant"))?;
        let mut guard = StartupCleanupGuard {
            owner: Some(owner),
            worker_join: None,
            links: None,
            dataflow_cancel: dataflow_cancel.clone(),
            budget: budget.clone(),
            flags_tx: Some(flags_tx),
            finish_timeout: options.finish_timeout,
            runtime_handle: runtime_handle.clone(),
        };

        let setup_result = self
            .prepare_checked_cluster(
                &mut guard,
                &budget,
                dataflow_cancel.clone(),
                peer_down_cancel.clone(),
                startup_deadline,
                CheckedSetupInput {
                    name,
                    topology,
                    local_node_id,
                    local_member_idx,
                    local_range: (local_start, local_end),
                    total_workers,
                    dataflow_id,
                    fingerprint,
                    max_frame,
                    frame_limit,
                    max_control,
                    hello_len,
                    remote_peers,
                    ordered_connections,
                    registrations,
                    registration_lease,
                    dataflows,
                    plan,
                    progress_codecs,
                    runtime_handle,
                    options: options.clone(),
                },
            )
            .await;

        match setup_result {
            Ok(ready) => {
                let (owner, worker_join, links, flags_tx) = guard.disarm();
                let links = links.expect("startup links set before point of no return");
                let worker_join =
                    worker_join.expect("worker observer spawned before point of no return");
                let observer = CheckedTransportObserver {
                    budget: budget.clone(),
                    flags: flags_rx,
                };
                let supervisor_handle =
                    runtime_handle.spawn(run_checked_supervisor(SupervisorArgs {
                        owner,
                        worker_join,
                        flags_tx,
                        session: links.session,
                        progress_handles: ready.progress_handles,
                        peers: links.peers,
                        peer_notify: ready.peer_notify,
                        agreement: ready.agreement,
                        _metadata_lease: ready.supervisor_metadata,
                        dataflow_cancel,
                        runtime_cancel: self.cancel.clone(),
                        peer_down_cancel,
                        user_cancel: options.spawn.cancellation_token.clone(),
                        worker_status_rx: ready.worker_status_rx,
                        local_workers_rx: ready.local_workers_rx.clone(),
                        output_watch: ready.output_watch,
                        verdict_rx: ready.verdict_rx,
                        task_failure_rx: ready.task_failure_rx,
                        peer_registry: Arc::clone(&self.peer_registry),
                        peer_reg_id: ready.peer_reg_id,
                        finish_timeout: options.finish_timeout,
                        runtime_handle: runtime_handle.clone(),
                    }));
                let completion = CheckedClusterCompletion {
                    local_workers: ready.local_workers_rx,
                    verdict_tx: Some(ready.verdict_tx),
                    supervisor: Some(supervisor_handle),
                    observer,
                };
                Ok((ready.io, completion))
            }
            Err(error) => {
                let cleanup_err = guard
                    .cleanup_async(format!("checked cluster startup failed: {error}"))
                    .await;
                if let Some(clean) = cleanup_err {
                    return Err(Error::Runtime(RuntimeError::SpawnFailed {
                        context: format!("checked cluster startup cleanup failed after: {error}"),
                        source: Some(std::io::Error::other(CheckedStartupCleanupError(
                            clean.to_string(),
                        ))),
                    }));
                }
                Err(error)
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_checked_cluster<'a, T, R, W>(
        &self,
        guard: &mut StartupCleanupGuard,
        budget: &CheckedBudget,
        dataflow_cancel: CancellationToken,
        peer_down_cancel: CancellationToken,
        startup_deadline: Instant,
        mut input: CheckedSetupInput<'a, T, R, W>,
    ) -> Result<PreparedCheckedCluster<T>>
    where
        T: Timestamp + ExchangeData,
        R: AsyncRead + Unpin + Send + 'static,
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let tasks = guard
            .owner
            .as_ref()
            .expect("startup guard holds owner")
            .tasks();
        let (local_start, local_end) = input.local_range;
        let num_local = local_end - local_start;
        let user_cancel = input.options.spawn.cancellation_token.clone();

        if self.cancel.is_cancelled() {
            return Err(Error::Cancelled {
                reason: self
                    .cancel
                    .reason()
                    .or(Some(CancellationReason::RuntimeShutdown)),
            });
        }
        if user_cancel
            .as_ref()
            .is_some_and(TokioCancelToken::is_cancelled)
        {
            return Err(Error::Cancelled {
                reason: Some(CancellationReason::UserRequested),
            });
        }

        // Step A: Start bounded dedicated session and run checked Hello handshake.
        let (session, mut receivers) = CheckedSession::new(
            input.dataflow_id,
            input.ordered_connections,
            &input.registrations,
            input.max_frame,
            input.max_control,
            &tasks,
            input.runtime_handle,
        )
        .map_err(|err| map_checked_failure("session", &err))?;
        drop(input.registrations);
        drop(input.registration_lease);
        let session = Arc::new(session);
        let peer_notify = Arc::new(Notify::new());

        let mut peers = Vec::with_capacity(input.remote_peers.len());
        let mut local_nonces = Vec::with_capacity(input.remote_peers.len());
        for (index, (peer_id, _, _, member_idx)) in input.remote_peers.iter().enumerate() {
            let sender = session
                .sender(peer_id)
                .ok_or_else(|| invalid_config(format!("missing checked sender for '{peer_id}'")))?;
            let peer_receivers = receivers.get_mut(peer_id).ok_or_else(|| {
                invalid_config(format!("missing checked receivers for '{peer_id}'"))
            })?;
            let control_rx = peer_receivers.remove(&CONTROL_CHANNEL_ID).ok_or_else(|| {
                invalid_config(format!("missing checked control receiver for '{peer_id}'"))
            })?;
            let fence_rx = peer_receivers
                .remove(&CHECKED_FIFO_CHANNEL_ID)
                .ok_or_else(|| {
                    invalid_config(format!("missing checked fence receiver for '{peer_id}'"))
                })?;
            let ack_rx = peer_receivers
                .remove(&CHECKED_FIFO_ACK_CHANNEL_ID)
                .ok_or_else(|| {
                    invalid_config(format!("missing checked ack receiver for '{peer_id}'"))
                })?;
            let eof_rx = session.subscribe_eof(peer_id).ok_or_else(|| {
                invalid_config(format!("missing checked EOF watch for '{peer_id}'"))
            })?;
            control_rx.set_signal(Arc::clone(&peer_notify));
            fence_rx.set_signal(Arc::clone(&peer_notify));
            ack_rx.set_signal(Arc::clone(&peer_notify));
            session.set_eof_signal(peer_id, Arc::clone(&peer_notify));

            let outbound_peer = PeerIdentity {
                run: input.dataflow_id,
                fingerprint: input.fingerprint,
                source: input.local_member_idx,
                target: *member_idx,
            };
            let local_nonce = DataflowId::new();
            let hello = Hello {
                peer: outbound_peer,
                nonce: local_nonce,
                frame_limit: input.frame_limit,
            };
            let mut frame = sender
                .try_bytes(input.hello_len, CheckedLane::Control)
                .map_err(|err| map_checked_failure("handshake", &CheckedFailure::Budget(err)))?;
            hello
                .encode(&input.topology, frame.as_mut_slice())
                .map_err(|err| {
                    checked_error("handshake", Some(peer_id.clone()), err.to_string())
                })?;
            sender
                .enqueue(CONTROL_CHANNEL_ID, frame, CheckedLane::Control, false)
                .map_err(|err| map_checked_failure("handshake", &err))?;

            local_nonces.push(local_nonce);
            peers.push(PeerChannel {
                index,
                node_id: peer_id.clone(),
                sender,
                outbound_peer,
                outbound_link: None,
                inbound_link: None,
                control_rx,
                fence_rx,
                ack_rx,
                eof_rx,
                hello_received: false,
                start_ready_received: false,
                fence_sent: false,
                fence_received: false,
                ack_received: false,
                eof_reported: false,
            });
        }

        // Wait for every peer's Hello while enforcing handshake_timeout,
        // cancellation, and transport errors.
        let mut remaining_hellos = peers.len();
        let mut task_failure_rx = tasks.subscribe();
        while remaining_hellos > 0 {
            if let Some(failure) = task_failure_rx.borrow_and_update().clone() {
                return Err(map_checked_failure("handshake", &failure));
            }
            tokio::select! {
                _ = tokio::time::sleep_until(startup_deadline) => {
                    return Err(checked_error(
                        "handshake",
                        None,
                        "checked cluster handshake timed out",
                    ));
                }
                _ = wait_external_cancel(user_cancel.as_ref()), if user_cancel.is_some() => {
                    return Err(Error::Cancelled {
                        reason: Some(CancellationReason::UserRequested),
                    });
                }
                _ = self.cancel.cancelled_async() => {
                    return Err(Error::Cancelled {
                        reason: self.cancel.reason().or(Some(CancellationReason::RuntimeShutdown)),
                    });
                }
                changed = task_failure_rx.changed() => {
                    if changed.is_ok()
                        && let Some(failure) = task_failure_rx.borrow_and_update().clone()
                    {
                        return Err(map_checked_failure("handshake", &failure));
                    }
                }
                (idx, maybe_payload) = wait_startup_hello_event(&mut peers, &peer_notify) => {
                    let peer = &mut peers[idx];
                    let Some(payload) = maybe_payload else {
                        return Err(checked_error(
                            "handshake",
                            Some(peer.node_id.clone()),
                            "peer disconnected before completing checked hello",
                        ));
                    };
                    let remote_hello = Hello::decode_expected(
                        payload.as_slice(),
                        peer.outbound_peer.reversed(),
                        &input.topology,
                        input.frame_limit,
                    )
                    .map_err(|err| {
                        checked_error("handshake", Some(peer.node_id.clone()), err.to_string())
                    })?;
                    drop(payload);
                    let outbound_link = LinkIdentity {
                        peer: peer.outbound_peer,
                        sender_nonce: local_nonces[idx],
                        receiver_nonce: remote_hello.nonce,
                    };
                    peer.outbound_link = Some(outbound_link);
                    peer.inbound_link = Some(outbound_link.reversed());
                    peer.hello_received = true;
                    remaining_hellos -= 1;
                }
            }
        }

        // Publish links into `guard` so any subsequent setup error or drop can
        // send a best-effort `PacketKind::Refused { code: REFUSAL_STARTUP }`.
        guard.links = Some(StartupPeerLinks {
            session: Arc::clone(&session),
            peers,
        });

        // Step B: Wire checked progress, checked exchange channels, workers,
        // CheckedClusterIo, Agreement storage, and worker-observer BEFORE
        // opening receive windows.
        let wake_handles: Vec<WakeHandle> = (0..input.total_workers)
            .map(|_| WakeHandle::new())
            .collect();
        budget
            .install_wakes(&wake_handles[local_start..local_end])
            .map_err(|err| map_checked_failure("startup", &CheckedFailure::Budget(err)))?;
        let worker_completed: Vec<Arc<AtomicBool>> = (0..input.total_workers)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect();

        let progress_peers: Vec<(String, usize, usize)> = input
            .remote_peers
            .iter()
            .map(|(id, start, end, _)| (id.clone(), *start, *end))
            .collect();

        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let progress_batch_cap = input
            .dataflows
            .first()
            .and_then(|df| df.check_progress_batch_cap)
            .unwrap_or(DEFAULT_MAX_BATCH_SIZE);
        #[cfg(not(any(debug_assertions, feature = "progress-check")))]
        let progress_batch_cap = DEFAULT_MAX_BATCH_SIZE;

        let (mut progress_channels, progress_handles) = create_checked_network_progress_channels(
            CheckedProgressParams {
                session: Arc::clone(&session),
                tasks: tasks.clone(),
                receivers: &mut receivers,
                local_worker_range: (local_start, local_end),
                remote_peers: &progress_peers,
                num_workers: input.total_workers,
                wakes: &wake_handles,
                max_batch_size: progress_batch_cap,
                runtime: input.runtime_handle,
            },
            input.progress_codecs,
        )
        .map_err(Error::Communication)?;

        let network_creators = std::mem::take(&mut input.dataflows[0].exchange_network_creators);
        let mut all_channel_collectors = Vec::new();
        for (edge_order, (edge_idx, edge_capacity, creator)) in
            network_creators.into_iter().enumerate()
        {
            let ch_metrics = if input.options.spawn.metrics_config.channel_counters {
                let c = Arc::new(crate::metrics::ChannelMetricsCollector::new(
                    edge_idx,
                    format!("network_exchange[{edge_idx}]"),
                ));
                all_channel_collectors.push(Arc::clone(&c));
                Some(c)
            } else {
                None
            };
            let params = NetworkMaterializerParams {
                dataflow_id: input.dataflow_id,
                topology: input.topology.clone(),
                local_node_id: input.local_node_id.to_string(),
                transport: None,
                checked: Some(CheckedMaterializerParams {
                    session: Arc::clone(&session),
                    tasks: tasks.clone(),
                    receivers: &mut receivers,
                }),
                receivers: HashMap::new(),
                capacity: edge_capacity,
                num_workers: input.total_workers,
                edge_index: edge_order,
                wake_handles: wake_handles.clone(),
                runtime_handle: input.runtime_handle.clone(),
                channel_metrics: ch_metrics,
                peer_outboxes: HashMap::new(),
                inbound_bridges: None,
                worker_completed: worker_completed.clone(),
            };
            let all_factories = creator.create(params)?;
            if all_factories.len() != input.total_workers {
                return Err(invalid_config(format!(
                    "network exchange factory for edge {edge_idx} produced {} factories, expected {}",
                    all_factories.len(),
                    input.total_workers
                )));
            }
            for (local_idx, factory) in all_factories
                .into_iter()
                .skip(local_start)
                .take(num_local)
                .enumerate()
            {
                let pos = input.dataflows[local_idx]
                    .channel_factories
                    .iter()
                    .position(|(idx, _)| *idx == edge_idx)
                    .ok_or_else(|| {
                        invalid_config(format!(
                            "exchange edge {edge_idx} not found in worker {}'s channel factories",
                            local_start + local_idx
                        ))
                    })?;
                input.dataflows[local_idx].channel_factories[pos].1 = factory;
            }
        }
        drop(receivers);

        for df in &mut input.dataflows {
            df.exchange_creators.clear();
            df.exchange_network_creators.clear();
        }
        if !all_channel_collectors.is_empty() {
            for df in &mut input.dataflows {
                df.channel_metrics_collectors = all_channel_collectors.clone();
            }
        }

        let mut worker_nodes = vec![String::new(); input.total_workers];
        for node in &input.topology.nodes {
            if let Some((start, end)) = input.topology.worker_range(&node.node_id) {
                for slot in worker_nodes.iter_mut().take(end).skip(start) {
                    *slot = node.node_id.clone();
                }
            }
        }

        let local_wake_handles: Vec<WakeHandle> = (local_start..local_end)
            .map(|i| wake_handles[i].clone())
            .collect();
        let mut control_pairs: Vec<Option<(ControlSender, ControlReceiver)>> = if num_local > 1 {
            let (senders, receivers) =
                ControlBroadcast::new(num_local, &local_wake_handles, dataflow_cancel.clone())?;
            senders
                .into_iter()
                .zip(receivers)
                .map(|(s, r)| Some((s, r)))
                .collect()
        } else {
            vec![None]
        };

        let timeline_start = if input.options.spawn.metrics_config.activation_timeline
            || input.options.spawn.metrics_config.frontier_timeline
            || input.options.spawn.metrics_config.transfer_timeline
        {
            Some(std::time::Instant::now())
        } else {
            None
        };

        let mut spawned_workers: Vec<SpawnedDataflow<T>> = Vec::with_capacity(num_local);
        let mut executors = Vec::with_capacity(num_local);
        let mut notifiers: Vec<CompletionNotifier> = Vec::with_capacity(num_local);
        for (local_idx, dataflow) in input.dataflows.iter_mut().enumerate() {
            let global_idx = local_start + local_idx;
            let ctx = WorkerContext::new(global_idx, input.total_workers)?;
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            {
                dataflow.check =
                    crate::progress::check::oracle::<T>(input.dataflow_id, input.total_workers);
            }
            traced! {
                dataflow.trace_site = Some((input.dataflow_id, input.local_node_id.to_string()));
            }
            let channels = progress_channels.remove(0);
            let wh = wake_handles[global_idx].clone();
            let ctrl = control_pairs[local_idx].take();
            let (spawned, mut executor, notifier, pumps) = self.prepare_worker_deferred(
                dataflow,
                &input.plan,
                ChannelMode::Async,
                ctx,
                WorkerProgress::Checked {
                    channels,
                    tasks: tasks.clone(),
                },
                Some(wh),
                Some(dataflow_cancel.clone()),
                ctrl,
                timeline_start,
            )?;
            if !pumps.pumps.is_empty() {
                return Err(invalid_config(
                    "checked workers do not support source_async pumps",
                ));
            }
            executor.as_mut().set_peer_names(worker_nodes.clone());
            spawned_workers.push(spawned);
            executors.push(executor);
            notifiers.push(notifier);
        }

        let worker_cancels: Vec<CancellationToken> =
            spawned_workers.iter().map(|w| w.cancel.clone()).collect();
        let io_bytes = CheckedClusterIo::<T>::storage_bytes(num_local)
            .ok_or_else(|| invalid_config("checked I/O metadata overflow"))?;
        let io_lease = budget
            .try_reserve(io_bytes, BudgetClass::Metadata)
            .map_err(|err| map_checked_failure("startup", &CheckedFailure::Budget(err)))?;
        let CheckedIoSplit {
            io,
            completions,
            outputs,
        } = CheckedClusterIo::split(
            spawned_workers,
            (local_start, local_end),
            input.total_workers,
            budget,
            io_lease,
        )?;
        let output_watch = outputs.subscribe();

        // Precharge agreement member storage and supervisor state before
        // opening receive windows.
        let peer_count = input.remote_peers.len();
        let agreement_bytes = Agreement::storage_bytes(peer_count)
            .and_then(|bytes| bytes.checked_add(peer_count.checked_mul(size_of::<PeerChannel>())?))
            .and_then(|bytes| bytes.checked_add(SUPERVISOR_CONTROL_BYTES))
            .ok_or_else(|| invalid_config("checked supervisor metadata overflow"))?;
        let supervisor_metadata = budget
            .try_reserve(agreement_bytes, BudgetClass::Metadata)
            .map_err(|err| map_checked_failure("startup", &CheckedFailure::Budget(err)))?;
        let members = vec![MemberState::default(); peer_count].into_boxed_slice();
        let agreement = Agreement::new(members);

        let (worker_status_tx, worker_status_rx) = watch::channel(WorkerStatus::Running);
        let (local_workers_tx, local_workers_rx) = watch::channel(None);
        let (verdict_tx, verdict_rx) = oneshot::channel();

        // Precharge and spawn the non-abortable worker observer before
        // initializing receive windows so blocking callbacks stay tracked until
        // they actually terminate.
        let worker_task_bytes = num_local
            .checked_mul(size_of::<CancellationToken>() + 1)
            .and_then(|bytes| bytes.checked_add(1024))
            .ok_or_else(|| invalid_config("checked worker observer metadata overflow"))?;
        let worker_lease = budget
            .try_reserve(worker_task_bytes, BudgetClass::Metadata)
            .map_err(|err| map_checked_failure("startup", &CheckedFailure::Budget(err)))?;
        let worker_join = input.runtime_handle.spawn(drive_checked_workers(
            completions,
            worker_cancels.clone(),
            dataflow_cancel.clone(),
            outputs,
            worker_status_tx,
            local_workers_tx,
            worker_lease,
        ));
        guard.worker_join = Some(worker_join);

        // Step C: Open receive windows, await peer credit grants, validate
        // common frame capacity, and pass the StartReady barrier.
        session
            .initialize_receive_windows()
            .map_err(|err| map_checked_failure("receive_windows", &err))?;

        {
            let links = guard.links.as_mut().expect("startup links set after hello");
            let ready_fut = session.receive_windows_ready();
            tokio::pin!(ready_fut);
            loop {
                tokio::select! {
                    res = &mut ready_fut => {
                        res.map_err(|err| map_checked_failure("receive_windows", &err))?;
                        break;
                    }
                    _ = tokio::time::sleep_until(startup_deadline) => {
                        return Err(checked_error(
                            "receive_windows",
                            None,
                            "timed out waiting for peer receive-window credits",
                        ));
                    }
                    _ = wait_external_cancel(user_cancel.as_ref()), if user_cancel.is_some() => {
                        return Err(Error::Cancelled {
                            reason: Some(CancellationReason::UserRequested),
                        });
                    }
                    _ = self.cancel.cancelled_async() => {
                        return Err(Error::Cancelled {
                            reason: self.cancel.reason().or(Some(CancellationReason::RuntimeShutdown)),
                        });
                    }
                    changed = task_failure_rx.changed() => {
                        if changed.is_ok()
                            && let Some(failure) = task_failure_rx.borrow_and_update().clone()
                        {
                            return Err(map_checked_failure("receive_windows", &failure));
                        }
                    }
                    (idx, maybe_payload) = wait_startup_ready_event(&mut links.peers, &peer_notify), if !links.peers.is_empty() => {
                        let peer = &mut links.peers[idx];
                        let Some(payload) = maybe_payload else {
                            return Err(checked_error(
                                "receive_windows",
                                Some(peer.node_id.clone()),
                                "peer disconnected before exchanging receive credits",
                            ));
                        };
                        let packet = PacketKind::decode_expected(
                            payload.as_slice(),
                            peer.inbound_link.expect("inbound link set after hello"),
                        )
                        .map_err(|err| {
                            checked_error("start_barrier", Some(peer.node_id.clone()), err.to_string())
                        })?;
                        drop(payload);
                        match packet {
                            PacketKind::StartReady => {
                                peer.start_ready_received = true;
                            }
                            PacketKind::Refused { code } => {
                                return Err(checked_error(
                                    "start_barrier",
                                    Some(peer.node_id.clone()),
                                    format!("peer refused during startup ({}, code {code})", refusal_code_label(code)),
                                ));
                            }
                            other => {
                                return Err(checked_error(
                                    "start_barrier",
                                    Some(peer.node_id.clone()),
                                    format!("unexpected startup packet {other:?}"),
                                ));
                            }
                        }
                    }
                }
            }
        }

        session
            .validate_frame_capacity()
            .map_err(|err| map_checked_failure("frame_capacity", &err))?;

        // Send StartReady to all peers and await every peer's StartReady.
        {
            let links = guard.links.as_mut().expect("startup links set after hello");
            for peer in &links.peers {
                let identity = peer.outbound_link.expect("outbound link set after hello");
                enqueue_packet(
                    &peer.sender,
                    CONTROL_CHANNEL_ID,
                    CheckedLane::Control,
                    PacketKind::StartReady,
                    identity,
                    false,
                )
                .map_err(|err| map_checked_failure("start_barrier", &err))?;
            }
            let mut remaining = links
                .peers
                .iter()
                .filter(|peer| !peer.start_ready_received)
                .count();
            while remaining > 0 {
                if let Some(failure) = task_failure_rx.borrow_and_update().clone() {
                    return Err(map_checked_failure("start_barrier", &failure));
                }
                tokio::select! {
                    _ = tokio::time::sleep_until(startup_deadline) => {
                        return Err(checked_error(
                            "start_barrier",
                            None,
                            "checked start barrier timed out",
                        ));
                    }
                    _ = wait_external_cancel(user_cancel.as_ref()), if user_cancel.is_some() => {
                        return Err(Error::Cancelled {
                            reason: Some(CancellationReason::UserRequested),
                        });
                    }
                    _ = self.cancel.cancelled_async() => {
                        return Err(Error::Cancelled {
                            reason: self.cancel.reason().or(Some(CancellationReason::RuntimeShutdown)),
                        });
                    }
                    changed = task_failure_rx.changed() => {
                        if changed.is_ok()
                            && let Some(failure) = task_failure_rx.borrow_and_update().clone()
                        {
                            return Err(map_checked_failure("start_barrier", &failure));
                        }
                    }
                    (idx, maybe_payload) = wait_startup_ready_event(&mut links.peers, &peer_notify) => {
                        let peer = &mut links.peers[idx];
                        let Some(payload) = maybe_payload else {
                            return Err(checked_error(
                                "start_barrier",
                                Some(peer.node_id.clone()),
                                "peer disconnected before start barrier",
                            ));
                        };
                        let packet = PacketKind::decode_expected(
                            payload.as_slice(),
                            peer.inbound_link.expect("inbound link set after hello"),
                        )
                        .map_err(|err| {
                            checked_error("start_barrier", Some(peer.node_id.clone()), err.to_string())
                        })?;
                        drop(payload);
                        match packet {
                            PacketKind::StartReady => {
                                peer.start_ready_received = true;
                                remaining -= 1;
                            }
                            PacketKind::Refused { code } => {
                                return Err(checked_error(
                                    "start_barrier",
                                    Some(peer.node_id.clone()),
                                    format!("peer refused during startup ({}, code {code})", refusal_code_label(code)),
                                ));
                            }
                            other => {
                                return Err(checked_error(
                                    "start_barrier",
                                    Some(peer.node_id.clone()),
                                    format!("unexpected startup packet {other:?}"),
                                ));
                            }
                        }
                    }
                }
            }
        }

        // Step D: Point of no return — move ownership out of startup cleanup,
        // register workers, register peer_down cancellation, and spawn supervisor.
        let _finished = self.track_completion(notifiers.iter_mut());
        let priority = input.options.spawn.priority;
        for (local_idx, (executor, notifier)) in executors.into_iter().zip(notifiers).enumerate() {
            let worker = local_start + local_idx;
            let executor = MarkCompleted {
                inner: executor,
                flag: Arc::clone(&worker_completed[worker]),
            };
            self.registry
                .register(Box::pin(executor), notifier, input.dataflow_id, priority);
        }

        let remote_peer_ids: Vec<String> = input
            .remote_peers
            .iter()
            .map(|(id, _, _, _)| id.clone())
            .collect();
        let peer_reg_id = if !remote_peer_ids.is_empty() {
            let cancel_handle = ClusterCancelHandle {
                dataflow_cancel: peer_down_cancel.clone(),
                worker_tokens: worker_cancels,
                bridge_cancel: TokioCancelToken::new(),
            };
            Some(
                self.peer_registry
                    .register(&remote_peer_ids, input.name, cancel_handle),
            )
        } else {
            None
        };

        Ok(PreparedCheckedCluster {
            io,
            progress_handles,
            peer_notify,
            agreement,
            supervisor_metadata,
            worker_status_rx,
            local_workers_rx,
            output_watch,
            verdict_tx,
            verdict_rx,
            task_failure_rx,
            peer_reg_id,
        })
    }
}

struct PreparedCheckedCluster<T: Timestamp> {
    io: CheckedClusterIo<T>,
    progress_handles: CheckedProgressHandles,
    peer_notify: Arc<Notify>,
    agreement: Agreement,
    supervisor_metadata: BudgetLease,
    worker_status_rx: watch::Receiver<WorkerStatus>,
    local_workers_rx: watch::Receiver<Option<std::result::Result<(), Arc<Error>>>>,
    output_watch: watch::Receiver<OutputState>,
    verdict_tx: oneshot::Sender<CallerVerdict>,
    verdict_rx: oneshot::Receiver<CallerVerdict>,
    task_failure_rx: watch::Receiver<Option<Arc<CheckedFailure>>>,
    peer_reg_id: Option<u64>,
}

struct CheckedSetupInput<'a, T: Timestamp, R, W> {
    name: &'a str,
    topology: ClusterTopology,
    local_node_id: &'a str,
    local_member_idx: u32,
    local_range: (usize, usize),
    total_workers: usize,
    dataflow_id: DataflowId,
    fingerprint: u64,
    max_frame: usize,
    frame_limit: u32,
    max_control: usize,
    hello_len: usize,
    remote_peers: Vec<(String, usize, usize, u32)>,
    ordered_connections: Vec<PeerConnection<R, W>>,
    registrations: Vec<ChannelRegistration>,
    registration_lease: Option<BudgetLease>,
    dataflows: Vec<crate::dataflow::dataflow_builder::LogicalDataflow<T>>,
    plan: PhysicalPlan,
    progress_codecs: ProgressCodecs<T>,
    runtime_handle: &'a tokio::runtime::Handle,
    options: CheckedClusterOptions,
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use tokio::io::{ReadHalf, WriteHalf, duplex};
    use tokio_util::sync::CancellationToken as TokioCancelToken;

    use super::*;
    use crate::communication::cluster_transport::ClusterSpawnTransport;
    use crate::communication::transport_session::PeerConnection;
    use crate::dataflow::CheckedNotifyEvent;
    use crate::dataflow::operators::output::OutputEvent;
    use crate::execute::{ClusterTopology, NodeConfig};
    use crate::runtime::{IoMode, RuntimeConfig, RuntimeHandle, SpawnOptions};

    fn test_runtime(workers: usize) -> RuntimeHandle {
        RuntimeHandle::new(RuntimeConfig {
            worker_threads: workers,
            ..Default::default()
        })
        .unwrap()
    }

    fn duplex_pair(
        a: &str,
        b: &str,
        buf: usize,
    ) -> (
        PeerConnection<ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>,
        PeerConnection<ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>,
    ) {
        let (s1, s2) = duplex(buf);
        let (r1, w1) = tokio::io::split(s1);
        let (r2, w2) = tokio::io::split(s2);
        (
            PeerConnection {
                node_id: b.into(),
                reader: r1,
                writer: w1,
            },
            PeerConnection {
                node_id: a.into(),
                reader: r2,
                writer: w2,
            },
        )
    }

    async fn drain_values<T: Timestamp, D: Send + 'static>(
        mut rx: super::super::CheckedOutputReceiver<T, D>,
    ) -> Vec<D> {
        let mut out = Vec::new();
        while let Some(event) = rx.recv().await {
            if let OutputEvent::Data { data: batch, .. } = event {
                out.extend(batch);
            }
        }
        out
    }

    #[tokio::test]
    async fn checked_options_and_startup_reject_unsupported_modes() {
        let budget = NonZeroUsize::new(128 * 1024).unwrap();
        let timeout = Duration::from_secs(2);
        assert!(CheckedClusterOptions::new(SpawnOptions::new(), budget, timeout).is_err());
        assert!(
            CheckedClusterOptions::new(
                SpawnOptions::new()
                    .io_mode(IoMode::Async)
                    .drain_on_cancel(Duration::from_secs(1)),
                budget,
                timeout,
            )
            .is_err()
        );
        assert!(
            CheckedClusterOptions::new(
                SpawnOptions::new().io_mode(IoMode::Async),
                budget,
                Duration::ZERO,
            )
            .is_err()
        );
        assert!(
            CheckedClusterOptions::new(
                SpawnOptions::new().io_mode(IoMode::Async),
                budget,
                Duration::MAX,
            )
            .is_err()
        );

        let rt = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![NodeConfig::new("a", 1)]).unwrap();
        let opts =
            CheckedClusterOptions::new(SpawnOptions::new().io_mode(IoMode::Async), budget, timeout)
                .unwrap();

        // Nil DataflowId rejected.
        let res = rt
            .spawn_cluster_checked_async::<u64, _, ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>(
                "nil-id",
                topo.clone(),
                "a",
                DataflowId::nil(),
                ClusterSpawnTransport::dedicated(Vec::new(), 1),
                timeout,
                |b| {
                    b.input::<u64>("in")?.output("out")?;
                    Ok(())
                },
                &handle,
                opts.clone(),
            )
            .await;
        assert!(res.is_err());

        // Shared transport rejected explicitly.
        let shared = ClusterSpawnTransport::<
            ReadHalf<tokio::io::DuplexStream>,
            WriteHalf<tokio::io::DuplexStream>,
        >::Shared {
            peer_managers: Arc::new(HashMap::new()),
            capacity: 1,
        };
        let res = rt
            .spawn_cluster_checked_async::<u64, _, _, _>(
                "shared-rejected",
                topo.clone(),
                "a",
                DataflowId::new(),
                shared,
                timeout,
                |b| {
                    b.input::<u64>("in")?.output("out")?;
                    Ok(())
                },
                &handle,
                opts.clone(),
            )
            .await;
        assert!(res.is_err());

        // Probes rejected explicitly.
        let res = rt
            .spawn_cluster_checked_async::<u64, _, ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>(
                "probe-rejected",
                topo,
                "a",
                DataflowId::new(),
                ClusterSpawnTransport::dedicated(Vec::new(), 1),
                timeout,
                |b| {
                    let (pipe, _probe) = b.input::<u64>("in")?.probe();
                    pipe.output("out")?;
                    Ok(())
                },
                &handle,
                opts,
            )
            .await;
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn checked_single_node_run_succeeds_and_releases_resources() {
        let rt = test_runtime(2);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![NodeConfig::new("solo", 2)]).unwrap();
        let budget = NonZeroUsize::new(128 * 1024).unwrap();
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            budget,
            Duration::from_secs(2),
        )
        .unwrap();

        let (mut io, completion) = rt
            .spawn_cluster_checked_async::<u64, _, ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>(
                "checked-solo",
                topo,
                "solo",
                DataflowId::new(),
                ClusterSpawnTransport::dedicated(Vec::new(), 1),
                Duration::from_secs(2),
                |b| {
                    b.input::<u64>("in")?
                        .with_capacity(2)?
                        .exchange_by_hash("ex", |v: &u64| *v)
                        .with_capacity(2)?
                        .output("out")?;
                    Ok(())
                },
                &handle,
                opts,
            )
            .await
            .unwrap();

        let observer = completion.transport_observer();
        let in0 = io.take_async_input::<u64>(0, "in").unwrap();
        let in1 = io.take_async_input::<u64>(1, "in").unwrap();
        let out0 = io.take_async_output::<u64>(0, "out").unwrap();
        let out1 = io.take_async_output::<u64>(1, "out").unwrap();

        let drain = async {
            let (mut a, b) = tokio::join!(drain_values(out0), drain_values(out1));
            a.extend(b);
            a.sort_unstable();
            a
        };
        let feed = async {
            in0.send(0, vec![1, 2, 3]).await.unwrap();
            in1.send(0, vec![4, 5]).await.unwrap();
            drop((in0, in1));
        };
        let ((), rows) = tokio::join!(feed, drain);
        assert_eq!(rows, vec![1, 2, 3, 4, 5]);
        completion.local_workers().await.unwrap();
        completion.finish::<&str>(Ok(())).await.unwrap();
        drop(io);

        let stats = observer.stats();
        assert!(stats.tasks_joined);
        assert_eq!(stats.active_wire_bytes, 0);
        assert_eq!(stats.active_leases, 0);
        assert!(stats.peak_used_bytes <= stats.total_bytes);
        assert!(
            !observer.wait_failed().await,
            "healthy completion must close wait_failed() as false"
        );
    }

    #[tokio::test]
    async fn checked_two_node_two_exchange_run_succeeds_at_128_kib_slice() {
        type Wire = (i128, (i64, (u8, f64)));

        const NATIVE_SLICE: usize = 128 * 1024;
        const LOCAL_GROUPS: usize = 11;
        const GLOBAL_GROUPS: usize = 44;

        let rt_a = test_runtime(2);
        let rt_b = test_runtime(2);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 2),
            NodeConfig::new("node-b", 2),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 16 * 1024);

        let opts = CheckedClusterOptions::new(
            SpawnOptions::new()
                .io_mode(IoMode::Async)
                .per_stage_parallelism(false),
            NonZeroUsize::new(NATIVE_SLICE).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            let mut local_counts: std::collections::HashMap<i128, i64> =
                std::collections::HashMap::new();
            let mut global_counts: std::collections::HashMap<i128, i64> =
                std::collections::HashMap::new();
            let mut final_rows: Vec<(i128, i64)> = Vec::new();
            b.input::<(i128, i64)>("in")?
                .with_capacity(1)?
                .unary_notify_checked(
                    "local-agg",
                    LOCAL_GROUPS,
                    NonZeroUsize::MIN,
                    move |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, batch) => {
                                for &(k, v) in batch {
                                    *local_counts.entry(k).or_insert(0) += v;
                                }
                                out.notify()?;
                            }
                            CheckedNotifyEvent::Notification(_) => {
                                for (k, v) in local_counts.drain() {
                                    out.push((k, (v, (1u8, v as f64))))?;
                                }
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)?
                .exchange_by_hash("ex-key", |r: &Wire| r.0 as u64)
                .with_capacity(1)?
                .unary_notify_checked(
                    "global-agg",
                    GLOBAL_GROUPS,
                    NonZeroUsize::MIN,
                    move |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, batch) => {
                                for &(k, (v, _)) in batch {
                                    *global_counts.entry(k).or_insert(0) += v;
                                }
                                out.notify()?;
                            }
                            CheckedNotifyEvent::Notification(_) => {
                                for (k, v) in global_counts.drain() {
                                    out.push((k, (v, (1u8, v as f64))))?;
                                }
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)?
                .exchange_by_hash("ex-gather", |_: &Wire| 0)
                .with_capacity(1)?
                .unary_notify_checked(
                    "finalize",
                    GLOBAL_GROUPS,
                    NonZeroUsize::MIN,
                    move |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, batch) => {
                                for &(k, (v, _)) in batch {
                                    final_rows.push((k, v));
                                }
                                out.notify()?;
                            }
                            CheckedNotifyEvent::Notification(_) => {
                                final_rows.sort_unstable();
                                for row in final_rows.drain(..) {
                                    out.push(row)?;
                                }
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)?
                .output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-2ex",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(5),
                build,
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-2ex",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(5),
                build,
                &handle,
                opts,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();

        let node_a = async {
            let in0 = io_a.take_async_input::<(i128, i64)>(0, "in").unwrap();
            let in1 = io_a.take_async_input::<(i128, i64)>(1, "in").unwrap();
            let out0 = io_a.take_async_output::<(i128, i64)>(0, "out").unwrap();
            let out1 = io_a.take_async_output::<(i128, i64)>(1, "out").unwrap();
            let feed = async {
                in0.send(0, vec![(1, 10), (2, 20), (3, 30)]).await.unwrap();
                in1.send(0, vec![(2, 5), (4, 40)]).await.unwrap();
                drop((in0, in1));
            };
            let drain = async {
                let (mut r0, r1) = tokio::join!(drain_values(out0), drain_values(out1));
                r0.extend(r1);
                r0
            };
            let ((), rows) = tokio::join!(feed, drain);
            comp_a.local_workers().await.unwrap();
            comp_a.finish::<&str>(Ok(())).await.unwrap();
            drop(io_a);
            rows
        };

        let node_b = async {
            let in0 = io_b.take_async_input::<(i128, i64)>(0, "in").unwrap();
            let in1 = io_b.take_async_input::<(i128, i64)>(1, "in").unwrap();
            let out0 = io_b.take_async_output::<(i128, i64)>(0, "out").unwrap();
            let out1 = io_b.take_async_output::<(i128, i64)>(1, "out").unwrap();
            let feed = async {
                in0.send(0, vec![(1, 1), (3, 3), (5, 50)]).await.unwrap();
                in1.send(0, vec![(4, 4), (5, 5)]).await.unwrap();
                drop((in0, in1));
            };
            let drain = async {
                let (mut r0, r1) = tokio::join!(drain_values(out0), drain_values(out1));
                r0.extend(r1);
                r0
            };
            let ((), rows) = tokio::join!(feed, drain);
            comp_b.local_workers().await.unwrap();
            comp_b.finish::<&str>(Ok(())).await.unwrap();
            drop(io_b);
            rows
        };

        let (rows_a, rows_b) = tokio::join!(node_a, node_b);
        assert_eq!(rows_a, vec![(1, 11), (2, 25), (3, 33), (4, 44), (5, 55)]);
        assert!(rows_b.is_empty());

        for stats in [obs_a.stats(), obs_b.stats()] {
            assert!(stats.tasks_joined, "tasks must be joined: {stats:?}");
            assert_eq!(stats.active_wire_bytes, 0, "wire must drain: {stats:?}");
            assert_eq!(stats.active_leases, 0, "leases must release: {stats:?}");
            assert!(
                stats.peak_used_bytes <= NATIVE_SLICE,
                "peak exceeded slice: {stats:?}"
            );
        }
    }

    #[tokio::test]
    async fn checked_empty_early_peer_fails_when_remote_operator_fails() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |fail_here: bool| {
            move |b: &mut DataflowBuilder<u64>| -> Result<()> {
                b.input::<u64>("in")?
                    .with_capacity(2)?
                    .exchange_by_hash("ex", |v: &u64| *v)
                    .with_capacity(2)?
                    .unary_notify_checked(
                        "budget-guard",
                        4,
                        NonZeroUsize::MIN,
                        move |event, out| {
                            if let CheckedNotifyEvent::Input(_, batch) = event {
                                if fail_here && batch.contains(&999) {
                                    return Err(Error::operator(
                                        "budget-guard",
                                        std::io::Error::other("simulated state budget exceeded"),
                                    ));
                                }
                                for &v in batch {
                                    out.push(v)?;
                                }
                            }
                            Ok(())
                        },
                    )
                    .with_capacity(2)?
                    .output("out")?;
                Ok(())
            }
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-op-fail",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build(false),
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-op-fail",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build(true),
                &handle,
                opts,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();

        let peer_a = async {
            // Empty shard: closes input immediately and tries to finish Ok(()).
            let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
            let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
            drop(in_a);
            let rows = drain_values(out_a).await;
            let _ = comp_a.local_workers().await;
            let res = comp_a.finish::<&str>(Ok(())).await;
            drop(io_a);
            (rows, res)
        };

        let peer_b = async {
            let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
            let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
            // Send a key that hashes to worker 1 (node-b) and triggers operator error.
            let _ = in_b.send(0, vec![999]).await;
            drop(in_b);
            let rows = drain_values(out_b).await;
            let worker_res = comp_b.local_workers().await;
            let finish_res = comp_b.finish::<&str>(Ok(())).await;
            drop(io_b);
            (rows, worker_res, finish_res)
        };

        let ((rows_a, res_a), (_rows_b, worker_b, res_b)) = tokio::join!(peer_a, peer_b);
        assert!(rows_a.is_empty());
        assert!(
            matches!(
                res_a,
                Err(CheckedFinishError::Native(ref err)) if err.to_string().contains("node-b")
            ),
            "early empty peer must fail on remote refusal, got: {res_a:?}"
        );
        assert!(worker_b.is_err());
        assert!(
            matches!(
                res_b,
                Err(CheckedFinishError::Native(ref err))
                    if matches!(err.as_ref(), Error::Operator { operator, .. } if operator == "budget-guard")
            ),
            "originating peer must preserve operator error, got: {res_b:?}"
        );

        for stats in [obs_a.stats(), obs_b.stats()] {
            assert!(stats.tasks_joined);
            assert_eq!(stats.active_wire_bytes, 0);
            assert_eq!(stats.active_leases, 0);
        }
    }

    #[tokio::test]
    async fn checked_late_caller_refusal_vetoes_healthy_peer_and_preserves_local_error() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(2)?
                .exchange_by_hash("ex", |v: &u64| *v)
                .with_capacity(2)?
                .output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-caller-refusal",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-caller-refusal",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();

        let peer_a = async {
            let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
            let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
            in_a.send(0, vec![1, 2]).await.unwrap();
            drop(in_a);
            let _ = drain_values(out_a).await;
            comp_a.local_workers().await.unwrap();
            let res = comp_a.finish::<&str>(Ok(())).await;
            drop(io_a);
            res
        };

        let peer_b = async {
            let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
            let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
            in_b.send(0, vec![3, 4]).await.unwrap();
            drop(in_b);
            let _ = drain_values(out_b).await;
            comp_b.local_workers().await.unwrap();
            let res = comp_b.finish(Err("caller sink failed")).await;
            drop(io_b);
            res
        };

        let (res_a, res_b) = tokio::join!(peer_a, peer_b);
        assert!(
            matches!(
                res_a,
                Err(CheckedFinishError::Native(ref err)) if err.to_string().contains("node-b")
            ),
            "peer A must fail when peer B caller refuses: {res_a:?}"
        );
        assert!(
            matches!(
                res_b,
                Err(CheckedFinishError::Caller {
                    source: "caller sink failed",
                    native: None
                })
            ),
            "peer B must preserve local caller error without spurious native error: {res_b:?}"
        );

        for stats in [obs_a.stats(), obs_b.stats()] {
            assert!(stats.tasks_joined);
            assert_eq!(stats.active_wire_bytes, 0);
            assert_eq!(stats.active_leases, 0);
        }
    }

    #[tokio::test]
    async fn checked_dropped_output_before_eof_vetoes_both_peers() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(2)?
                .exchange_by_hash("ex", |v: &u64| *v)
                .with_capacity(2)?
                .output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-drop-output",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-drop-output",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts,
            ),
        )
        .unwrap();

        let peer_a = async {
            let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
            let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
            // Drop output receiver before observing EOF!
            drop(out_a);
            drop(in_a);
            let res = comp_a.finish::<&str>(Ok(())).await;
            drop(io_a);
            res
        };
        let peer_b = async {
            let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
            let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
            drop(in_b);
            let _ = drain_values(out_b).await;
            let res = comp_b.finish::<&str>(Ok(())).await;
            drop(io_b);
            res
        };

        let (res_a, res_b) = tokio::join!(peer_a, peer_b);
        assert!(matches!(res_a, Err(CheckedFinishError::Native(_))));
        assert!(matches!(res_b, Err(CheckedFinishError::Native(_))));
    }

    #[tokio::test]
    async fn checked_external_cancellation_during_finish_refuses_both_peers() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let cancel_a = TokioCancelToken::new();
        let opts_a = CheckedClusterOptions::new(
            SpawnOptions::new()
                .io_mode(IoMode::Async)
                .cancellation_token(cancel_a.clone()),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();
        let opts_b = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(2)?
                .exchange_by_hash("ex", |v: &u64| *v)
                .with_capacity(2)?
                .output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-cancel-finish",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts_a,
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-cancel-finish",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts_b,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();
        let (b_hold_tx, b_hold_rx) = oneshot::channel::<()>();
        let a_entered_finish = Arc::new(AtomicBool::new(false));
        let a_entered = Arc::clone(&a_entered_finish);

        let peer_a = async {
            let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
            let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
            drop(in_a);
            let _ = drain_values(out_a).await;
            comp_a.local_workers().await.unwrap();
            a_entered.store(true, Ordering::Release);
            let finish = comp_a.finish::<&str>(Ok(()));
            // Cancel AFTER workers succeeded and finish() started!
            cancel_a.cancel();
            let res = finish.await;
            let _ = b_hold_tx.send(());
            drop(io_a);
            res
        };
        let peer_b = async {
            let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
            let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
            drop(in_b);
            let _ = drain_values(out_b).await;
            comp_b.local_workers().await.unwrap();
            let _ = b_hold_rx.await;
            let res = comp_b.finish::<&str>(Ok(())).await;
            drop(io_b);
            res
        };

        let (res_a, res_b) = tokio::join!(peer_a, peer_b);
        assert!(a_entered_finish.load(Ordering::Acquire));
        assert!(
            matches!(
                res_a,
                Err(CheckedFinishError::Native(ref err)) if err.is_cancellation()
            ),
            "external cancel during finish must return Cancelled: {res_a:?}"
        );
        assert!(matches!(res_b, Err(CheckedFinishError::Native(_))));
        assert!(obs_a.stats().tasks_joined);
        assert!(obs_b.stats().tasks_joined);
    }

    #[tokio::test]
    async fn checked_and_legacy_peers_reject_each_other_at_handshake() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(2),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?.output("out")?;
            Ok(())
        };

        let (res_checked, res_legacy) = tokio::join!(
            rt_a.spawn_cluster_checked_async(
                "checked-vs-legacy",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(2),
                build,
                &handle,
                opts,
            ),
            rt_b.spawn_cluster_async(
                "checked-vs-legacy",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(2),
                build,
                &handle,
                SpawnOptions::new().io_mode(IoMode::Async),
            ),
        );

        assert!(res_checked.is_err(), "checked peer must reject legacy v6");
        assert!(res_legacy.is_err(), "legacy v6 peer must reject checked");
    }

    #[tokio::test]
    async fn checked_frame_limit_admits_at_limit_and_rejects_one_byte_over() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();

        // Fixed envelope for u64 timestamp (8 B) + u64 payload (8 B):
        // header (13 B) + count * 8 B.
        // 4 records = 13 + 32 = 45 bytes exactly; 5 records = 53 bytes (> 45).
        let exact_limit = NonZeroUsize::new(45).unwrap();
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap()
        .with_max_frame_bytes(exact_limit)
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(2)?
                .exchange_by_hash("ex", |_: &u64| 1)
                .with_capacity(2)?
                .output("out")?;
            Ok(())
        };

        // 1. At-limit (4 records -> 45 B == 45 B) succeeds cleanly.
        {
            let df_id = DataflowId::new();
            let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
            let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
                rt_a.spawn_cluster_checked_async(
                    "at-limit",
                    topo.clone(),
                    "node-a",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                    Duration::from_secs(3),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_b.spawn_cluster_checked_async(
                    "at-limit",
                    topo.clone(),
                    "node-b",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                    Duration::from_secs(3),
                    build,
                    &handle,
                    opts.clone(),
                ),
            )
            .unwrap();

            let pa = async {
                let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
                let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
                in_a.send(0, vec![10, 20, 30, 40]).await.unwrap();
                drop(in_a);
                let _ = drain_values(out_a).await;
                comp_a.finish::<&str>(Ok(())).await.unwrap();
                drop(io_a);
            };
            let pb = async {
                let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
                let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
                drop(in_b);
                let rows = drain_values(out_b).await;
                comp_b.finish::<&str>(Ok(())).await.unwrap();
                drop(io_b);
                rows
            };
            let ((), rows_b) = tokio::join!(pa, pb);
            assert_eq!(rows_b, vec![10, 20, 30, 40]);
        }

        // 2. Over-limit (5 records -> 53 B > 45 B) fails explicitly on both peers.
        {
            let df_id = DataflowId::new();
            let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
            let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
                rt_a.spawn_cluster_checked_async(
                    "over-limit",
                    topo.clone(),
                    "node-a",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                    Duration::from_secs(3),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_b.spawn_cluster_checked_async(
                    "over-limit",
                    topo,
                    "node-b",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                    Duration::from_secs(3),
                    build,
                    &handle,
                    opts,
                ),
            )
            .unwrap();

            let pa = async {
                let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
                let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
                let _ = in_a.send(0, vec![1, 2, 3, 4, 5]).await;
                drop(in_a);
                let _ = drain_values(out_a).await;
                let res = comp_a.finish::<&str>(Ok(())).await;
                drop(io_a);
                res
            };
            let pb = async {
                let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
                let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
                drop(in_b);
                let _ = drain_values(out_b).await;
                let res = comp_b.finish::<&str>(Ok(())).await;
                drop(io_b);
                res
            };
            let (res_a, res_b) = tokio::join!(pa, pb);
            assert!(res_a.is_err(), "over-limit sender must fail: {res_a:?}");
            assert!(res_b.is_err(), "peer must also fail: {res_b:?}");
        }
    }

    #[tokio::test]
    async fn checked_silent_peer_times_out_within_finish_timeout_and_joins_tasks() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts_a = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_millis(250),
        )
        .unwrap();
        let opts_b = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?.with_capacity(2)?.output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-timeout",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts_a,
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-timeout",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts_b,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();

        // Both peers finish local work and drain outputs, then peer B stays
        // silent (does not call `finish`) past peer A's 250ms finish_timeout.
        let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
        let out_a = io_a.take_async_output::<u64>(0, "out").unwrap();
        let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
        let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
        drop((in_a, in_b));
        let (_, _) = tokio::join!(drain_values(out_a), drain_values(out_b));
        comp_a.local_workers().await.unwrap();
        comp_b.local_workers().await.unwrap();

        let res_a = tokio::time::timeout(Duration::from_secs(2), comp_a.finish::<&str>(Ok(())))
            .await
            .expect("finish must stay bounded by finish_timeout");
        assert!(matches!(res_a, Err(CheckedFinishError::Native(_))));
        drop(io_a);
        assert!(obs_a.stats().tasks_joined);
        assert_eq!(obs_a.stats().active_wire_bytes, 0);
        assert_eq!(obs_a.stats().active_leases, 0);

        // Peer B should now also fail cleanly when finishing.
        let res_b = comp_b.finish::<&str>(Ok(())).await;
        assert!(matches!(res_b, Err(CheckedFinishError::Native(_))));
        drop(io_b);
        assert!(obs_b.stats().tasks_joined);
        assert_eq!(obs_b.stats().active_leases, 0);
    }

    #[tokio::test]
    async fn checked_three_node_run_succeeds_and_propagates_single_node_refusal() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let rt_c = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
            NodeConfig::new("node-c", 1),
        ])
        .unwrap();
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(256 * 1024).unwrap(),
            Duration::from_secs(5),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(2)?
                .exchange_by_hash("ex", |v: &u64| *v)
                .with_capacity(2)?
                .output("out")?;
            Ok(())
        };

        // 1. Healthy 3-node run succeeds unanimously.
        {
            let df_id = DataflowId::new();
            let (ab, ba) = duplex_pair("node-a", "node-b", 8192);
            let (ac, ca) = duplex_pair("node-a", "node-c", 8192);
            let (bc, cb) = duplex_pair("node-b", "node-c", 8192);

            let ((io_a, comp_a), (io_b, comp_b), (io_c, comp_c)) = tokio::try_join!(
                rt_a.spawn_cluster_checked_async(
                    "three-ok",
                    topo.clone(),
                    "node-a",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ab, ac], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_b.spawn_cluster_checked_async(
                    "three-ok",
                    topo.clone(),
                    "node-b",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ba, bc], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_c.spawn_cluster_checked_async(
                    "three-ok",
                    topo.clone(),
                    "node-c",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ca, cb], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts.clone(),
                ),
            )
            .unwrap();

            let run_peer = |mut io: CheckedClusterIo<u64>,
                            comp: CheckedClusterCompletion,
                            vals: Vec<u64>| async move {
                let obs = comp.transport_observer();
                let tx = io.take_async_input::<u64>(0, "in").unwrap();
                let rx = io.take_async_output::<u64>(0, "out").unwrap();
                let feed = async {
                    if !vals.is_empty() {
                        tx.send(0, vals).await.unwrap();
                    }
                    drop(tx);
                };
                let ((), rows) = tokio::join!(feed, drain_values(rx));
                comp.local_workers().await.unwrap();
                comp.finish::<&str>(Ok(())).await.unwrap();
                drop(io);
                (rows, obs.stats())
            };

            let ((mut ra, sa), (rb, sb), (rc, sc)) = tokio::join!(
                run_peer(io_a, comp_a, vec![1, 2]),
                run_peer(io_b, comp_b, vec![3, 4]),
                run_peer(io_c, comp_c, vec![5, 6]),
            );
            ra.extend(rb);
            ra.extend(rc);
            ra.sort_unstable();
            assert_eq!(ra, vec![1, 2, 3, 4, 5, 6]);
            for stats in [sa, sb, sc] {
                assert!(stats.tasks_joined);
                assert_eq!(stats.active_wire_bytes, 0);
                assert_eq!(stats.active_leases, 0);
            }
        }

        // 2. Refusal on node-c vetoes both node-a and node-b.
        {
            let df_id = DataflowId::new();
            let (ab, ba) = duplex_pair("node-a", "node-b", 8192);
            let (ac, ca) = duplex_pair("node-a", "node-c", 8192);
            let (bc, cb) = duplex_pair("node-b", "node-c", 8192);

            let ((io_a, comp_a), (io_b, comp_b), (io_c, comp_c)) = tokio::try_join!(
                rt_a.spawn_cluster_checked_async(
                    "three-refuse",
                    topo.clone(),
                    "node-a",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ab, ac], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_b.spawn_cluster_checked_async(
                    "three-refuse",
                    topo.clone(),
                    "node-b",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ba, bc], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts.clone(),
                ),
                rt_c.spawn_cluster_checked_async(
                    "three-refuse",
                    topo,
                    "node-c",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![ca, cb], 1),
                    Duration::from_secs(5),
                    build,
                    &handle,
                    opts,
                ),
            )
            .unwrap();

            let run_peer =
                |mut io: CheckedClusterIo<u64>,
                 comp: CheckedClusterCompletion,
                 verdict: std::result::Result<(), &'static str>| async move {
                    let obs = comp.transport_observer();
                    let tx = io.take_async_input::<u64>(0, "in").unwrap();
                    let rx = io.take_async_output::<u64>(0, "out").unwrap();
                    drop(tx);
                    let _ = drain_values(rx).await;
                    let res = comp.finish(verdict).await;
                    drop(io);
                    (res, obs.stats())
                };

            let ((ra, sa), (rb, sb), (rc, sc)) = tokio::join!(
                run_peer(io_a, comp_a, Ok(())),
                run_peer(io_b, comp_b, Ok(())),
                run_peer(io_c, comp_c, Err("node-c refused")),
            );
            assert!(matches!(ra, Err(CheckedFinishError::Native(_))));
            assert!(matches!(rb, Err(CheckedFinishError::Native(_))));
            assert!(matches!(
                rc,
                Err(CheckedFinishError::Caller {
                    source: "node-c refused",
                    native: None
                })
            ));
            for stats in [sa, sb, sc] {
                assert!(stats.tasks_joined);
                assert_eq!(stats.active_wire_bytes, 0);
                assert_eq!(stats.active_leases, 0);
            }
        }
    }

    #[tokio::test]
    async fn checked_startup_failure_awaits_cleanup_and_notifies_peer() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);

        // Deliberately mismatched frame limits fail at Hello promptly.
        let opts_a = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(2),
        )
        .unwrap()
        .with_max_frame_bytes(NonZeroUsize::new(1024).unwrap())
        .unwrap();
        let opts_b = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(2),
        )
        .unwrap()
        .with_max_frame_bytes(NonZeroUsize::new(2048).unwrap())
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?.with_capacity(2)?.output("out")?;
            Ok(())
        };

        let (res_a, res_b) = tokio::time::timeout(Duration::from_secs(2), async {
            tokio::join!(
                rt_a.spawn_cluster_checked_async(
                    "mismatch",
                    topo.clone(),
                    "node-a",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                    Duration::from_secs(10),
                    build,
                    &handle,
                    opts_a,
                ),
                rt_b.spawn_cluster_checked_async(
                    "mismatch",
                    topo,
                    "node-b",
                    df_id,
                    ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                    Duration::from_secs(10),
                    build,
                    &handle,
                    opts_b,
                ),
            )
        })
        .await
        .expect("mismatched handshake must fail promptly without waiting for 10s timeout");
        assert!(res_a.is_err());
        assert!(res_b.is_err());
    }

    #[tokio::test]
    async fn checked_completion_drop_without_finish_aborts_peer_and_reaps_tasks() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?.with_capacity(2)?.output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-abandon",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-abandon",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts,
            ),
        )
        .unwrap();

        let obs_b = comp_b.transport_observer();
        // Node A drops its completion handle without calling finish().
        drop(comp_a);
        drop(io_a.take_async_input::<u64>(0, "in").unwrap());
        drop(io_a);

        // Node B finishes its local work and calls finish(Ok(())): must fail!
        let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
        let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
        drop(in_b);
        let _ = drain_values(out_b).await;
        let res_b = comp_b.finish::<&str>(Ok(())).await;
        drop(io_b);
        assert!(matches!(res_b, Err(CheckedFinishError::Native(_))));
        assert!(obs_b.stats().tasks_joined);
        assert_eq!(obs_b.stats().active_wire_bytes, 0);
        assert_eq!(obs_b.stats().active_leases, 0);
    }

    #[tokio::test]
    async fn checked_peer_refusal_arrives_while_local_output_is_backpressured_behind_fence() {
        let rt_a = test_runtime(1);
        let rt_b = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let df_id = DataflowId::new();
        let (conn_a, conn_b) = duplex_pair("node-a", "node-b", 8192);
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_secs(3),
        )
        .unwrap();

        let build = |b: &mut DataflowBuilder<u64>| -> Result<()> {
            b.input::<u64>("in")?
                .with_capacity(1)?
                .exchange_by_hash("ex", |_: &u64| 0)
                .with_capacity(1)?
                .output("out")?;
            Ok(())
        };

        let ((mut io_a, comp_a), (mut io_b, comp_b)) = tokio::try_join!(
            rt_a.spawn_cluster_checked_async(
                "checked-backpressured-refusal",
                topo.clone(),
                "node-a",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_a], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts.clone(),
            ),
            rt_b.spawn_cluster_checked_async(
                "checked-backpressured-refusal",
                topo,
                "node-b",
                df_id,
                ClusterSpawnTransport::dedicated(vec![conn_b], 1),
                Duration::from_secs(3),
                build,
                &handle,
                opts,
            ),
        )
        .unwrap();

        let obs_a = comp_a.transport_observer();
        let obs_b = comp_b.transport_observer();

        let in_a = io_a.take_async_input::<u64>(0, "in").unwrap();
        let _out_a_held_full = io_a.take_async_output::<u64>(0, "out").unwrap();
        drop(in_a);

        // Node B sends several batches routed to node-a (filling node-a's
        // capacity-1 output channel so node-a's workers stay backpressured),
        // then refuses via caller error without waiting for node-a to drain.
        let in_b = io_b.take_async_input::<u64>(0, "in").unwrap();
        let out_b = io_b.take_async_output::<u64>(0, "out").unwrap();
        for batch_id in 0..8u64 {
            let _ = in_b.send(0, vec![batch_id]).await;
        }
        drop(in_b);

        let local_a = comp_a.local_workers();
        let b_refuse = comp_b.finish(Err("peer-b late sink failure"));
        let (a_workers_res, b_res, _) = tokio::time::timeout(Duration::from_secs(3), async {
            tokio::join!(local_a, b_refuse, drain_values(out_b))
        })
        .await
        .expect("peer refusal must not hang while local output is backpressured");
        assert!(a_workers_res.is_err());
        assert!(matches!(
            b_res,
            Err(CheckedFinishError::Caller {
                source: "peer-b late sink failure",
                ..
            })
        ));
        drop(_out_a_held_full);
        let a_res = comp_a.finish::<&str>(Ok(())).await;
        drop((io_a, io_b));
        assert!(matches!(a_res, Err(CheckedFinishError::Native(_))));
        assert!(obs_a.stats().tasks_joined);
        assert!(obs_b.stats().tasks_joined);
        assert!(
            obs_a.wait_failed().await,
            "peer refusal on node-a must observe wait_failed() == true"
        );
        assert!(
            !obs_b.wait_failed().await,
            "clean caller-only refusal on node-b must observe wait_failed() == false"
        );
        assert_eq!(obs_a.stats().active_leases, 0);
        assert_eq!(obs_b.stats().active_leases, 0);
    }

    #[tokio::test]
    async fn checked_blocking_worker_reports_unconfirmed_cleanup_until_reaped() {
        let rt = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![NodeConfig::new("solo", 1)]).unwrap();
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_millis(120),
        )
        .unwrap();

        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Arc::new(std::sync::Mutex::new(Some(entered_tx)));
        let release_rx = Arc::new(std::sync::Mutex::new(Some(release_rx)));

        let (mut io, completion) = rt
            .spawn_cluster_checked_async::<u64, _, ReadHalf<tokio::io::DuplexStream>, WriteHalf<tokio::io::DuplexStream>>(
                "blocking-worker",
                topo,
                "solo",
                DataflowId::new(),
                ClusterSpawnTransport::dedicated(Vec::new(), 1),
                Duration::from_secs(2),
                move |b| {
                    let entered_tx = Arc::clone(&entered_tx);
                    let release_rx = Arc::clone(&release_rx);
                    b.input::<u64>("in")?
                        .with_capacity(2)?
                        .unary_notify_checked("blocker", 2, NonZeroUsize::MIN, move |event, out| {
                            if let CheckedNotifyEvent::Input(_, batch) = event {
                                if let Some(tx) = entered_tx.lock().unwrap().take() {
                                    let _ = tx.send(());
                                }
                                if let Some(rx) = release_rx.lock().unwrap().take() {
                                    let _ = rx.recv();
                                }
                                for &v in batch {
                                    out.push(v)?;
                                }
                            }
                            Ok(())
                        })
                        .with_capacity(2)?
                        .output("out")?;
                    Ok(())
                },
                &handle,
                opts,
            )
            .await
            .unwrap();

        let obs = completion.transport_observer();
        let input = io.take_async_input::<u64>(0, "in").unwrap();
        let output = io.take_async_output::<u64>(0, "out").unwrap();
        input.send(0, vec![42]).await.unwrap();
        drop(input);

        // Wait until the worker thread is genuinely blocked inside the callback.
        tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
            .await
            .unwrap();

        // Caller reports failure; cleanup must time out with CleanupUnconfirmed
        // while keeping `tasks_joined == false` and retaining leases!
        let res = tokio::time::timeout(
            Duration::from_secs(2),
            completion.finish(Err("caller gave up")),
        )
        .await
        .expect("finish must stay bounded by finish_timeout");
        assert!(
            matches!(
                res,
                Err(CheckedFinishError::Caller {
                    source: "caller gave up",
                    native: Some(ref err),
                }) if err.to_string().contains("confirm")
            ),
            "expected CleanupUnconfirmed native error alongside caller error, got: {res:?}"
        );
        drop((output, io));
        let while_blocked = obs.stats();
        assert!(
            !while_blocked.tasks_joined,
            "must not claim tasks_joined while worker is still blocked: {while_blocked:?}"
        );
        assert!(
            while_blocked.active_leases > 0,
            "reaper must retain worker leases while blocked: {while_blocked:?}"
        );

        // Unblock the worker callback; the runtime reaper finishes joining and
        // releases all remaining leases.
        release_tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(2), obs.wait_joined())
            .await
            .expect("reaper must join worker once callback exits")
            .expect("wait_joined must confirm join");
        assert!(obs.stats().tasks_joined);
        assert_eq!(obs.stats().active_leases, 0);
    }

    #[tokio::test]
    async fn checked_dropped_startup_future_reaps_stalled_writer() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

        struct StalledIo {
            _life: Arc<()>,
        }
        impl AsyncRead for StalledIo {
            fn poll_read(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &mut ReadBuf<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }
        impl AsyncWrite for StalledIo {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<std::io::Result<usize>> {
                Poll::Pending
            }
            fn poll_flush(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
            fn poll_shutdown(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }

        let rt = test_runtime(1);
        let handle = tokio::runtime::Handle::current();
        let topo = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 1),
            NodeConfig::new("node-b", 1),
        ])
        .unwrap();
        let life = Arc::new(());
        let conn = PeerConnection {
            node_id: "node-b".into(),
            reader: StalledIo {
                _life: Arc::clone(&life),
            },
            writer: StalledIo {
                _life: Arc::clone(&life),
            },
        };
        let opts = CheckedClusterOptions::new(
            SpawnOptions::new().io_mode(IoMode::Async),
            NonZeroUsize::new(128 * 1024).unwrap(),
            Duration::from_millis(120),
        )
        .unwrap();

        {
            let spawn = rt.spawn_cluster_checked_async::<u64, _, StalledIo, StalledIo>(
                "dropped-startup",
                topo,
                "node-a",
                DataflowId::new(),
                ClusterSpawnTransport::dedicated(vec![conn], 1),
                Duration::from_secs(10),
                |b| {
                    b.input::<u64>("in")?.with_capacity(2)?.output("out")?;
                    Ok(())
                },
                &handle,
                opts,
            );
            tokio::pin!(spawn);
            // Poll startup until Hello is queued and writer is stalled in poll_write,
            // then drop the startup future abruptly.
            let _ = tokio::time::timeout(Duration::from_millis(30), &mut spawn).await;
            assert!(
                Arc::strong_count(&life) > 1,
                "writer/reader tasks must have spawned before drop"
            );
        }

        // StartupCleanupGuard::drop must abort and reap the stalled writer
        // within finish_timeout, dropping both StalledIo halves!
        tokio::time::timeout(Duration::from_secs(2), async {
            while Arc::strong_count(&life) != 1 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("dropped startup future must abort and reap stalled writer");
    }

    #[test]
    fn checked_user_cancellation_preserves_concurrent_worker_error() {
        let user_cancel = Arc::new(Error::Cancelled {
            reason: Some(CancellationReason::UserRequested),
        });
        let worker_err = Arc::new(Error::Operator {
            operator: "concurrent-op".into(),
            worker_index: Some(0),
            source: Box::new(std::io::Error::other("boom")),
        });

        let (native, originating) = build_native_error(
            Err(Failure::Cancelled),
            &[],
            Some(Arc::clone(&worker_err)),
            Some(Arc::clone(&user_cancel)),
            None,
            None,
            None,
        );
        assert!(originating);
        let native = native.expect("concurrent worker error must be preserved in native");
        assert!(
            matches!(
                native.as_ref(),
                Error::Operator { operator, worker_index: Some(0), .. } if operator == "concurrent-op"
            ),
            "expected typed Error::Operator preserved, got: {native:?}"
        );

        let (cancel_only, cancel_originating) = build_native_error(
            Err(Failure::Cancelled),
            &[],
            None,
            Some(user_cancel),
            None,
            None,
            None,
        );
        assert!(!cancel_originating);
        assert!(matches!(
            cancel_only.as_deref(),
            Some(Error::Cancelled {
                reason: Some(CancellationReason::UserRequested)
            })
        ));
    }
}
