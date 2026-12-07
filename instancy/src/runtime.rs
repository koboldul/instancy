//! Self-contained runtimes for hosting instancy dataflows.
//!
//! Instancy provides two runtime tiers:
//!
//! - `SimpleRuntime` (feature `test-utils`) — lightweight, single-thread execution
//!   for tests and simple scripts. Each dataflow gets a dedicated background thread.
//! - [`RuntimeHandle`] — production runtime with a shared worker thread pool,
//!   configurable scheduling policy, and centralized cancellation.
//!
//! Both runtimes accept a [`LogicalDataflow`]
//! and return a [`SpawnedDataflow`] handle for channel-based I/O.
//!
//! ## Async completion
//!
//! [`SpawnedDataflow::join()`] returns a [`DataflowCompletion`] future — callers
//! can `.await` it in async code or call [`.wait()`](DataflowCompletion::wait)
//! for blocking synchronous use.
//!
//! **No global state:** All shared state flows from runtime instances.

use std::future::Future;
use std::marker::PhantomData;
use std::pin::Pin;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Waker};

use crate::cancellation::{CancellationReason, CancellationToken};
use crate::dataflow::DataflowId;
use crate::dataflow::channel_operators::ChannelMode;
use crate::dataflow::channels::wake::WakeHandle;
use crate::dataflow::control::{ControlBroadcast, ControlReceiver, ControlSender};
use crate::dataflow::dataflow_builder::{DataflowBuilder, LogicalDataflow, PortWiringMode};
use crate::dataflow::executor::{DataflowExecutor, ExecutorConfig};
#[cfg(any(feature = "transport", feature = "test-utils"))]
use crate::dataflow::graph::OperatorInfo;
use crate::dataflow::plan::{Parallelism, PhysicalPlan};
#[cfg(feature = "transport")]
use crate::error::TopologyError;
use crate::error::{Error, Result, RuntimeError};
use crate::progress::progress_channel::{WorkerProgressChannels, create_progress_channels};
use crate::progress::timestamp::Timestamp;
use crate::scheduler::policy::SchedulePolicy;
use crate::worker::WorkerContext;
use crate::worker_pool::{WorkerPool, WorkerPoolConfig};

#[cfg(feature = "transport")]
mod checked_agreement;
#[cfg(feature = "transport")]
mod checked_cluster;
#[cfg(feature = "transport")]
mod checked_io;
#[cfg(feature = "transport")]
mod checked_protocol;
#[cfg(feature = "transport")]
mod cluster_lifecycle;

#[cfg(feature = "transport")]
pub(crate) use checked_cluster::CheckedStartupCleanupError;
#[cfg(feature = "transport")]
pub use checked_cluster::{
    CheckedClusterCompletion, CheckedClusterOptions, CheckedFinishError, CheckedTransportObserver,
    CheckedTransportStats,
};
#[cfg(feature = "transport")]
pub use checked_io::{CheckedClusterIo, CheckedOutputReceiver};

enum WorkerProgress<T: Timestamp> {
    Legacy(Option<WorkerProgressChannels<T>>),
    #[cfg(feature = "transport")]
    Checked {
        channels: WorkerProgressChannels<T>,
        tasks: crate::communication::checked_tasks::CheckedTasks,
    },
}

impl<T: Timestamp> WorkerProgress<T> {
    fn port_mode(&self, legacy: ChannelMode) -> PortWiringMode {
        match self {
            Self::Legacy(_) => PortWiringMode::Legacy(legacy),
            #[cfg(feature = "transport")]
            Self::Checked { tasks, .. } => PortWiringMode::Checked(tasks.clone()),
        }
    }
}

/// Configuration for creating a [`RuntimeHandle`].
///
/// Each `RuntimeHandle` gets its own worker pool, task queue, and scheduling
/// policy — fully isolated from other runtime instances.
pub struct RuntimeConfig {
    /// Number of worker threads in the pool.
    pub worker_threads: usize,
    /// Scheduling policy for the task queue.
    ///
    /// - `None` (default) — pure FIFO queue, O(1) dequeue, no comparisons.
    /// - `Some(policy)` — ordered by the policy via a binary heap, O(log n) dequeue.
    pub schedule_policy: Option<Box<dyn SchedulePolicy>>,
    /// Name for this runtime (used in thread names and diagnostics).
    pub name: String,
    /// Tokio runtime mode — controls how instancy obtains a tokio runtime
    /// for async operations (bridge tasks, timers, async I/O).
    pub tokio_mode: TokioMode,
    /// Optional initial cluster topology.
    ///
    /// If the topology has a membership provider attached (via
    /// `ClusterTopology::with_membership`), the runtime will automatically
    /// start a background listener for membership events.
    #[cfg(feature = "transport")]
    pub topology: Option<crate::execute::ClusterTopology>,
}

/// Controls how instancy obtains a tokio runtime for async operations.
///
/// Instancy requires a tokio runtime for bridge tasks (external cancellation
/// tokens), async I/O channels, timers, and network transport. This enum
/// lets the hosting application decide whether instancy should create its
/// own runtime or share an existing one.
#[derive(Clone, Debug)]
pub enum TokioMode {
    /// Create a new multi-threaded tokio runtime owned by this `RuntimeHandle`.
    ///
    /// The runtime is shut down when the `RuntimeHandle` is dropped. The
    /// `worker_threads` parameter controls the number of tokio worker threads
    /// (separate from instancy's dataflow worker threads).
    ///
    /// Use this when your application doesn't already have a tokio runtime,
    /// or when you want instancy to be fully self-contained.
    ///
    /// # Errors
    ///
    /// Returns an error if called inside an existing tokio context (e.g.,
    /// `#[tokio::main]` or `#[tokio::test]`), because dropping the owned
    /// runtime from within an async context would panic. Use [`TokioMode::Auto`]
    /// or [`TokioMode::CurrentContext`] instead. Also returns an error if
    /// `worker_threads` is 0.
    Create {
        /// Number of tokio async worker threads (at least 1). Defaults to 2.
        worker_threads: usize,
    },
    /// Use an existing tokio runtime via its handle.
    ///
    /// The caller is responsible for keeping the tokio runtime alive for the
    /// lifetime of the `RuntimeHandle`. If the tokio runtime shuts down while
    /// instancy is running, async operations will fail.
    ///
    /// Use this when your application already runs on tokio and you want
    /// instancy to share the same runtime (e.g., in an Actix/Axum server).
    External(tokio::runtime::Handle),
    /// Use the tokio runtime of the calling context, like
    /// `External(tokio::runtime::Handle::current())`.
    ///
    /// `RuntimeHandle::new` returns an `InvalidConfig` error when it is called
    /// outside a tokio context. Unlike [`TokioMode::Auto`] (the default), it
    /// never creates a runtime.
    CurrentContext,
    /// Automatically detect: use the current tokio runtime if one is active,
    /// otherwise create a new multi-threaded runtime with 2 worker threads.
    ///
    /// An active runtime is borrowed, as with [`TokioMode::External`]; a
    /// created one belongs to the `RuntimeHandle`, as with
    /// [`TokioMode::Create`].
    ///
    /// This is the recommended default — it works both inside existing tokio
    /// applications (Actix, Axum, standalone `#[tokio::main]`) and in plain
    /// synchronous contexts (tests, CLI tools).
    Auto,
}

impl std::fmt::Debug for RuntimeConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut s = f.debug_struct("RuntimeConfig");
        s.field("worker_threads", &self.worker_threads)
            .field("schedule_policy", &"<dyn SchedulePolicy>")
            .field("name", &self.name)
            .field("tokio_mode", &self.tokio_mode);
        #[cfg(feature = "transport")]
        s.field("topology", &self.topology);
        s.finish()
    }
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            worker_threads: num_cpus(),
            schedule_policy: None,
            name: "instancy".to_string(),
            tokio_mode: TokioMode::default(),
            #[cfg(feature = "transport")]
            topology: None,
        }
    }
}

impl Default for TokioMode {
    /// Defaults to [`TokioMode::Auto`] — uses the current tokio runtime if
    /// available, otherwise creates a new one.
    fn default() -> Self {
        Self::Auto
    }
}

// ---------------------------------------------------------------------------
// SpawnOptions — per-spawn configuration
// ---------------------------------------------------------------------------

/// Selects the channel backend for external I/O ports when spawning a dataflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoMode {
    /// Use `std::sync::mpsc` channels — blocking send/recv, no async runtime needed.
    Sync,
    /// Use `tokio::sync::mpsc` channels — enables async send/recv via
    /// [`SpawnedDataflow::take_async_input()`] / [`SpawnedDataflow::take_async_output()`].
    Async,
}

/// Options for spawning a dataflow on a runtime.
///
/// Pass to [`RuntimeHandle::spawn()`] or [`RuntimeHandle::spawn_multi()`]
/// to configure channel mode and other per-spawn settings.
///
/// # Example
///
/// ```ignore
/// let opts = SpawnOptions::default(); // sync channels, no metrics
/// let opts = SpawnOptions::new().io_mode(IoMode::Async).collect_metrics(true);
/// ```
#[derive(Clone, Debug)]
pub struct SpawnOptions {
    /// Channel mode for external I/O ports. Default: [`IoMode::Sync`].
    pub(crate) io_mode: IoMode,
    /// Metrics granularity configuration. Default: `MetricsConfig::none()` (disabled).
    ///
    /// Use [`MetricsConfig::summary_only()`] for cheap operator-level stats,
    /// or [`MetricsConfig::full()`] for operator + channel counters.
    pub(crate) metrics_config: crate::metrics::MetricsConfig,
    /// Scheduling priority for this dataflow (higher = scheduled sooner).
    pub(crate) priority: u32,
    /// Optional external cancellation token.
    ///
    /// When this token is cancelled (by the hosting application), the dataflow
    /// is automatically cancelled with [`CancellationReason::UserRequested`].
    /// This allows the caller to control dataflow lifetime externally — e.g.,
    /// implementing timeouts, graceful shutdown, or request-scoped cancellation.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use tokio_util::sync::CancellationToken;
    ///
    /// let token = CancellationToken::new();
    /// // Cancel after 5 seconds:
    /// tokio::spawn({
    ///     let t = token.clone();
    ///     async move { tokio::time::sleep(Duration::from_secs(5)).await; t.cancel(); }
    /// });
    ///
    /// let opts = SpawnOptions::new().cancellation_token(token);
    /// let handle = rt.spawn(dataflow, opts)?;
    /// ```
    pub(crate) cancellation_token: Option<tokio_util::sync::CancellationToken>,
    /// When set, cancellation triggers a graceful drain phase instead of
    /// immediate termination. The executor closes external inputs (later
    /// sends fail with [`Error::ChannelClosed`]; everything already accepted
    /// is still delivered) and continues processing in-flight data until all
    /// operators complete or the timeout expires.
    ///
    /// If the drain completes before the timeout, the dataflow returns
    /// successfully. If the timeout expires, it returns `Err(Cancelled)`.
    /// Cancellation caused by a failure (operator error, failed sibling
    /// worker, lost peer) stops immediately without draining.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use std::time::Duration;
    ///
    /// let opts = SpawnOptions::new()
    ///     .drain_on_cancel(Duration::from_secs(5));
    /// ```
    pub(crate) drain_timeout: Option<std::time::Duration>,
    /// Enable per-stage parallelism for multi-worker dataflows.
    ///
    /// When `true` (the default), [`spawn_multi`](RuntimeHandle::spawn_multi)
    /// respects the parallelism specified via
    /// [`exchange_to`](crate::dataflow::Pipe::exchange_to),
    /// [`gather`](crate::dataflow::Pipe::gather), or
    /// [`rebalance_to`](crate::dataflow::Pipe::rebalance_to). Stages with
    /// explicit parallelism get that many active workers; stages without
    /// explicit parallelism use `num_workers` as the default.
    ///
    /// Exchange edges between stages with different parallelism are wired as
    /// asymmetric M×N channels automatically. Workers only materialize
    /// operators for stages they participate in (no idle operators).
    ///
    /// When `false`, all stages must have the same parallelism as
    /// `num_workers` (legacy uniform behavior).
    ///
    /// # Example
    ///
    /// ```ignore
    /// // 1 source worker → 4 parallel workers → 1 aggregator
    /// let multi = rt.spawn_multi(
    ///     "pipeline", 1,
    ///     |builder| {
    ///         let input = builder.input::<i32>("data");
    ///         input
    ///             .exchange_to("scatter", 4, |v: &i32| *v as u64)
    ///             .map("process", |_t, x| x * 2)
    ///             .gather("collect")
    ///             .output("results");
    ///         Ok(())
    ///     },
    ///     SpawnOptions::new().per_stage_parallelism(true),
    /// )?;
    /// ```
    pub(crate) per_stage_parallelism: bool,
    /// Enable automatic parallelism detection from graph structure (default: `true`).
    ///
    /// When `true`, stage 0 parallelism is automatically determined by the
    /// number of physical input sources (`input()` + `source_async()` calls
    /// in stage 0). The `num_workers` parameter to
    /// [`spawn_multi`](RuntimeHandle::spawn_multi) acts as a minimum — the
    /// auto-detected count is used only if it is higher. Pass `num_workers=0`
    /// to use only the auto-detected parallelism without imposing a minimum.
    /// Auto-detection always produces at least 1 worker, even with zero inputs.
    ///
    /// Subsequent stages use the parallelism specified at repartition points
    /// (`exchange_to`, `gather`, `rebalance_to`). Stages without explicit
    /// parallelism inherit the effective stage 0 count (`max(auto, num_workers)`).
    /// For example, with 1 input and `num_workers=4`, all stages without
    /// explicit parallelism get 4 workers.
    ///
    /// This implicitly enables per-stage parallelism.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Stage 0 par=2 (max of auto=1, num_workers=2), Stage 1 par=4
    /// let multi = rt.spawn_multi(
    ///     "pipeline", 2,
    ///     |builder| {
    ///         let input = builder.input::<i32>("data");
    ///         input
    ///             .exchange_to("scatter", 4, |v: &i32| *v as u64)
    ///             .map("process", |_t, x| x * 2)
    ///             .gather("collect")
    ///             .output("results");
    ///         Ok(())
    ///     },
    ///     SpawnOptions::new(), // auto_parallelism is enabled by default
    /// )?;
    /// ```
    pub(crate) auto_parallelism: bool,
}

impl SpawnOptions {
    /// Create spawn options with defaults.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::SpawnOptions;
    ///
    /// let opts = SpawnOptions::new();
    /// ```
    pub fn new() -> Self {
        Self::default()
    }

    /// Set the I/O channel mode.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::{SpawnOptions, IoMode};
    ///
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// ```
    pub fn io_mode(mut self, mode: IoMode) -> Self {
        self.io_mode = mode;
        self
    }

    /// Enable or disable per-operator metrics collection.
    ///
    /// Convenience method: `collect_metrics(true)` is equivalent to
    /// `metrics(MetricsConfig::summary_only())` and `collect_metrics(false)`
    /// is equivalent to `metrics(MetricsConfig::none())`.
    ///
    /// For finer control use [`metrics`](Self::metrics).
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::SpawnOptions;
    ///
    /// let opts = SpawnOptions::new().collect_metrics(true);
    /// ```
    pub fn collect_metrics(mut self, enable: bool) -> Self {
        if enable {
            self.metrics_config = crate::metrics::MetricsConfig::summary_only();
        } else {
            self.metrics_config = crate::metrics::MetricsConfig::none();
        }
        self
    }

    /// Set the metrics configuration for this dataflow.
    ///
    /// Controls which categories of observability data are collected.
    /// See [`MetricsConfig`](crate::metrics::MetricsConfig) for details.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::{SpawnOptions, metrics::MetricsConfig};
    ///
    /// let opts = SpawnOptions::new().metrics(MetricsConfig::full());
    /// ```
    pub fn metrics(mut self, config: crate::metrics::MetricsConfig) -> Self {
        self.metrics_config = config;
        self
    }

    /// Set the scheduling priority for this dataflow.
    ///
    /// Higher values mean the dataflow is scheduled sooner when multiple
    /// dataflows compete for worker threads.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::SpawnOptions;
    ///
    /// let opts = SpawnOptions::new().priority(10);
    /// ```
    pub fn priority(mut self, priority: u32) -> Self {
        self.priority = priority;
        self
    }

    /// Set an external cancellation token.
    ///
    /// When this token is cancelled, the dataflow is automatically cancelled
    /// with [`CancellationReason::UserRequested`]. This allows the hosting
    /// application to control dataflow lifetime — e.g., timeouts, graceful
    /// shutdown, or request-scoped cancellation.
    pub fn cancellation_token(mut self, token: tokio_util::sync::CancellationToken) -> Self {
        self.cancellation_token = Some(token);
        self
    }

    /// Enable graceful drain on cancellation with the given timeout.
    ///
    /// When cancellation is triggered, instead of stopping immediately the
    /// executor closes external inputs and continues processing in-flight
    /// data. If all operators complete within `timeout`, the dataflow
    /// returns successfully. Otherwise it returns `Err(Cancelled)`.
    ///
    /// Once the drain begins, `send()` / `advance_to()` on the dataflow's
    /// input senders fail with [`Error::ChannelClosed`]; every call that
    /// already returned `Ok` is delivered. `source_async` producers are
    /// stopped, and their sources end once what they sent is delivered: an
    /// error a producer returns once the cancellation is observed counts as
    /// the cancellation, not as a failure of the drain, though a producer
    /// panic fails the drain. The drain therefore does not wait for callers
    /// to drop their senders. Failure-driven cancellation (an operator
    /// error, a failed sibling worker, a lost peer) never drains.
    ///
    /// `timeout` bounds the dataflow's completion, not user code: a stopped
    /// producer whose destruction blocks may keep its pump thread running,
    /// after the dataflow has ended, until that code returns.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use std::time::Duration;
    ///
    /// let opts = SpawnOptions::new()
    ///     .drain_on_cancel(Duration::from_secs(5));
    /// ```
    pub fn drain_on_cancel(mut self, timeout: std::time::Duration) -> Self {
        self.drain_timeout = Some(timeout);
        self
    }

    /// Enable or disable per-stage parallelism.
    ///
    /// Per-stage parallelism is enabled by default. When enabled, stages with
    /// explicit parallelism (via `exchange_to`, `gather`, `rebalance_to`) get
    /// their specified worker count. Pass `false` to force legacy uniform
    /// parallelism where all stages use `num_workers`.
    ///
    /// Disabling per-stage parallelism also disables auto-parallelism, since
    /// auto-parallelism relies on per-stage parallelism.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().per_stage_parallelism(true);
    /// ```
    pub fn per_stage_parallelism(mut self, enable: bool) -> Self {
        self.per_stage_parallelism = enable;
        if !enable {
            self.auto_parallelism = false;
        }
        self
    }

    /// Enable or disable automatic parallelism detection from graph structure.
    ///
    /// When enabled (the default), stage 0 parallelism is auto-detected from
    /// the number of `input()` + `source_async()` calls. The `num_workers`
    /// parameter to `spawn_multi` acts as a minimum — auto-detection is used
    /// only if it yields a higher count. Pass `num_workers=0` to use only
    /// the auto-detected count. Auto-detection always produces at least 1
    /// worker. This implicitly enables per-stage parallelism.
    ///
    /// Pass `false` to disable and use the explicit `num_workers` argument.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Disable auto and use explicit 4 workers:
    /// let opts = SpawnOptions::new().auto_parallelism(false);
    /// ```
    pub fn auto_parallelism(mut self, enable: bool) -> Self {
        self.auto_parallelism = enable;
        if enable {
            self.per_stage_parallelism = true;
        }
        self
    }
}

impl Default for SpawnOptions {
    fn default() -> Self {
        Self {
            io_mode: IoMode::Sync,
            metrics_config: crate::metrics::MetricsConfig::none(),
            priority: 0,
            cancellation_token: None,
            drain_timeout: None,
            per_stage_parallelism: true,
            auto_parallelism: true,
        }
    }
}

impl From<IoMode> for ChannelMode {
    fn from(mode: IoMode) -> Self {
        match mode {
            IoMode::Sync => ChannelMode::Sync,
            IoMode::Async => ChannelMode::Async,
        }
    }
}

// ---------------------------------------------------------------------------
// SourcePumps — deferred async-source pump threads
// ---------------------------------------------------------------------------

/// The async-source pump threads of a prepared worker, not started yet.
///
/// A pump runs user code (the `source_async` producer), so it must not start
/// before the worker is allowed to run: a cluster dataflow starts its pumps
/// only after the ready barrier, so a failed spawn never runs them.
struct SourcePumps {
    name: String,
    pumps: Vec<Box<dyn FnOnce() + Send>>,
}

impl SourcePumps {
    fn start(self) -> Result<()> {
        for (pump_idx, pump) in self.pumps.into_iter().enumerate() {
            std::thread::Builder::new()
                .name(format!("source-pump-{}-{}", self.name, pump_idx))
                .spawn(pump)
                .map_err(|e| {
                    Error::Runtime(RuntimeError::SpawnFailed {
                        context: "failed to spawn pump thread".into(),
                        source: Some(e),
                    })
                })?;
        }
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// MarkCompleted — record a cluster worker's success before its executor drops
// ---------------------------------------------------------------------------

/// Wraps a cluster worker's executor future and sets `flag` when the worker
/// completes successfully, before the task drops the executor.
#[cfg(feature = "transport")]
struct MarkCompleted<F: std::future::Future<Output = Result<bool>>> {
    inner: Pin<Box<F>>,
    flag: Arc<std::sync::atomic::AtomicBool>,
}

#[cfg(feature = "transport")]
impl<F: std::future::Future<Output = Result<bool>>> std::future::Future for MarkCompleted<F> {
    type Output = Result<bool>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let poll = self.inner.as_mut().poll(cx);
        if let Poll::Ready(Ok(true)) = &poll {
            self.flag.store(true, std::sync::atomic::Ordering::Release);
        }
        poll
    }
}

// ---------------------------------------------------------------------------
// SpawnAbortGuard — tell peers when spawn_cluster fails
// ---------------------------------------------------------------------------

/// Where a failed `spawn_cluster` sends its `Cancel`.
#[cfg(feature = "transport")]
enum SpawnAbortTarget {
    /// Nobody to tell (dedicated connections before the transport exists:
    /// dropping them is the signal).
    Nobody,
    /// Shared managers, before this dataflow registered with them (never
    /// when the id belongs to another run: see [`SpawnAbortGuard`]).
    Managers(
        Arc<
            std::collections::HashMap<
                String,
                crate::communication::shared_transport::SharedPeerManager,
            >,
        >,
    ),
    /// The dataflow's transport.
    Transport(Arc<crate::communication::cluster_transport::ClusterTransport>),
}

/// Broadcasts `Cancel` to every peer if `spawn_cluster` returns an error or
/// its future is dropped before the lifecycle coordinator takes over.
///
/// Without it, peers still in the handshake or ready barrier wait for their
/// timeout, and a peer that already passed the ready barrier would run (and
/// possibly report success) without this node.
///
/// In Shared mode a spawn first claims its `DataflowId` with every peer
/// manager (in peer order), and the guard is armed only once it holds every
/// claim. A spawn refused because another run holds the id (registered,
/// claimed, or already ran there) drops only its own claims and sends
/// nothing: under that id, a `Cancel` would reach the other run. A spawn that
/// held its claims and then fails retires the claims it has not registered
/// (synchronously, on drop): the id is never claimed again.
///
/// The guard holds the peer managers until its `Cancel` has passed their
/// bridges (bounded by the timeout, and as long as the tokio runtime runs):
/// whoever releases the managers last aborts the bridges, which would lose a
/// `Cancel` still queued there. A disarmed guard sends nothing but still
/// releases the managers the same way.
#[cfg(feature = "transport")]
struct SpawnAbortGuard {
    target: SpawnAbortTarget,
    /// The Shared peer managers, released (and, if this is the last
    /// reference, closed) only after the `Cancel` passed them.
    managers: Option<
        Arc<
            std::collections::HashMap<
                String,
                crate::communication::shared_transport::SharedPeerManager,
            >,
        >,
    >,
    /// The registration token whose claims on the id this spawn holds (set
    /// once it holds every claim): retired on drop unless registered.
    claim_token: Option<u64>,
    dataflow_id: crate::dataflow::id::DataflowId,
    local_node_id: String,
    timeout: std::time::Duration,
    runtime_handle: tokio::runtime::Handle,
    reason: Option<String>,
}

#[cfg(feature = "transport")]
impl SpawnAbortGuard {
    /// Record why the spawn failed (forwarded to peers) and pass the error on.
    fn fail(&mut self, error: Error) -> Error {
        if self.reason.is_none() {
            self.reason = Some(error.to_string());
        }
        error
    }

    /// The lifecycle coordinator now owns cancellation and the registration:
    /// send nothing, and leave the claims (now registrations) alone.
    fn disarm(&mut self) {
        self.target = SpawnAbortTarget::Nobody;
        self.claim_token = None;
    }

    /// The spawn was refused because another run holds the id: drop this
    /// spawn's own claims (the id stays the other run's) and send nothing.
    fn refuse(&mut self, token: u64) {
        if let Some(managers) = &self.managers {
            for manager in managers.values() {
                manager.drop_claim(&self.dataflow_id, token);
            }
        }
        self.disarm();
    }
}

#[cfg(feature = "transport")]
impl Drop for SpawnAbortGuard {
    fn drop(&mut self) {
        let target = std::mem::replace(&mut self.target, SpawnAbortTarget::Nobody);
        let managers = self.managers.take();
        // An admitted spawn that failed: its unregistered claims retire now,
        // even if the tasks below never run.
        if let (Some(managers), Some(token)) = (&managers, self.claim_token.take()) {
            for manager in managers.values() {
                manager.retire_claim(&self.dataflow_id, token);
            }
        }
        if matches!(target, SpawnAbortTarget::Nobody) {
            if let Some(managers) = managers {
                let timeout = self.timeout;
                self.runtime_handle.spawn(async move {
                    crate::communication::shared_transport::release_managers(managers, timeout)
                        .await;
                });
            }
            return;
        }
        // Forwarded as a failure, so peers do not treat it as a graceful stop.
        let reason = CancellationReason::WorkerFailed {
            detail: format!(
                "spawn_cluster failed on node {}: {}",
                self.local_node_id,
                self.reason
                    .as_deref()
                    .unwrap_or("aborted before the dataflow started")
            ),
        }
        .to_string();
        let dataflow_id = self.dataflow_id;
        let timeout = self.timeout;
        self.runtime_handle.spawn(async move {
            use crate::communication::control_protocol::{
                ControlMessage, broadcast_cancel_with_transport, encode_control_message, join_all,
            };
            let notify = async {
                match &target {
                    SpawnAbortTarget::Transport(transport) => {
                        broadcast_cancel_with_transport(transport, dataflow_id, &reason).await;
                    }
                    SpawnAbortTarget::Managers(managers) => {
                        let payload = encode_control_message(&ControlMessage::Cancel {
                            reason: reason.clone(),
                        });
                        let sends: Vec<_> = managers
                            .values()
                            .map(|manager| {
                                let frame = crate::communication::transport::Frame {
                                    dataflow_id,
                                    channel_id:
                                        crate::communication::transport_session::CONTROL_CHANNEL_ID,
                                    payload: payload.clone(),
                                };
                                manager.send_control_connected(frame)
                            })
                            .collect();
                        join_all(sends).await;
                    }
                    SpawnAbortTarget::Nobody => {}
                }
                // The Cancel is queued on the managers' bridges: wait until
                // each bridge has handed it to a connection writer before
                // letting the managers go (the writers finish what they were
                // handed, even once the managers are dropped). Bounded by the
                // timeout below; if it expires, or the tokio runtime shuts
                // down first, the Cancel may be lost and peers fall back to
                // their own handshake timeout.
                if let Some(managers) = &managers {
                    join_all(managers.values().map(|manager| manager.flush()).collect()).await;
                }
            };
            let _ = tokio::time::timeout(timeout, notify).await;
            // Releasing the transport now lets a dedicated session flush the
            // Cancel (its writers drain their queues) and close.
            drop(target);
            if let Some(managers) = managers {
                crate::communication::shared_transport::release_managers(managers, timeout).await;
            }
        });
    }
}

// ---------------------------------------------------------------------------
// PeerRegistry — tracks cluster dataflows for peer-down notification
// ---------------------------------------------------------------------------

/// Lightweight handle for cancelling all local workers + network bridges
/// of a cluster dataflow. Stored in [`PeerRegistry`].
#[cfg(feature = "transport")]
struct ClusterCancelHandle {
    /// Shared dataflow-level token. Cancelling this propagates to all child
    /// worker tokens AND triggers the distributed cancel broadcaster.
    dataflow_cancel: CancellationToken,
    worker_tokens: Vec<CancellationToken>,
    bridge_cancel: tokio_util::sync::CancellationToken,
}

#[cfg(feature = "transport")]
impl ClusterCancelHandle {
    fn cancel_with_reason(&self, reason: CancellationReason) {
        // Cancel the shared dataflow token first — this triggers the
        // distributed cancel broadcaster (Phase 8.5) which notifies
        // healthy peer nodes before we tear down bridges.
        self.dataflow_cancel.cancel_with_reason(reason.clone());
        for token in &self.worker_tokens {
            token.cancel_with_reason(reason.clone());
        }
        self.bridge_cancel.cancel();
    }

    /// Returns true if this dataflow is already cancelled or completed.
    ///
    /// Checks the bridge cancel token (which is always cancelled when the
    /// `ClusterSpawnedDataflow` is dropped, including on normal completion)
    /// and the first worker token (which is cancelled on explicit cancellation
    /// or runtime shutdown). All worker tokens are always cancelled together
    /// via `cancel_with_reason` or parent token propagation.
    fn is_cancelled(&self) -> bool {
        self.bridge_cancel.is_cancelled()
            || self.worker_tokens.first().is_some_and(|t| t.is_cancelled())
    }
}

#[cfg(feature = "transport")]
struct SharedRegistrationCleanup {
    dataflow_id: crate::dataflow::id::DataflowId,
    /// The token of the registrations to remove (not a later dataflow's).
    token: u64,
    peer_managers: Option<
        Arc<
            std::collections::HashMap<
                String,
                crate::communication::shared_transport::SharedPeerManager,
            >,
        >,
    >,
    runtime_handle: tokio::runtime::Handle,
    /// Bounds closing the managers if this cleanup releases the last
    /// reference to them.
    timeout: std::time::Duration,
}

#[cfg(feature = "transport")]
impl SharedRegistrationCleanup {
    fn new(
        dataflow_id: crate::dataflow::id::DataflowId,
        token: u64,
        peer_managers: Arc<
            std::collections::HashMap<
                String,
                crate::communication::shared_transport::SharedPeerManager,
            >,
        >,
        runtime_handle: &tokio::runtime::Handle,
        timeout: std::time::Duration,
    ) -> Self {
        Self {
            dataflow_id,
            token,
            peer_managers: Some(peer_managers),
            runtime_handle: runtime_handle.clone(),
            timeout,
        }
    }

    fn disarm(&mut self) {
        self.peer_managers = None;
    }
}

#[cfg(feature = "transport")]
impl Drop for SharedRegistrationCleanup {
    fn drop(&mut self) {
        if let Some(peer_managers) = self.peer_managers.take() {
            let dataflow_id = self.dataflow_id;
            let token = self.token;
            let timeout = self.timeout;
            self.runtime_handle.spawn(async move {
                for manager in peer_managers.values() {
                    manager.unregister_registration(&dataflow_id, token).await;
                }
                // The spawn's abort guard holds the managers until its Cancel
                // has passed them (bounded by its timeout), so releasing them
                // here does not lose it.
                crate::communication::shared_transport::release_managers(peer_managers, timeout)
                    .await;
            });
        }
    }
}

#[cfg(feature = "transport")]
struct PeerRegistration {
    id: u64,
    _dataflow_name: String, // retained for diagnostics
    cancel_handle: ClusterCancelHandle,
}

/// Registry mapping peer node IDs to active cluster dataflows.
///
/// When the hosting application reports a peer as down via
/// [`RuntimeHandle::report_node_leave()`], the registry cancels all
/// dataflows that have workers on the departed node.
///
/// Nodes reported as left are remembered in a `down_peers` set, so
/// dataflows registered *after* a node-leave report are immediately
/// cancelled (preventing a race between `spawn_cluster` and
/// `report_node_leave`). Call [`RuntimeHandle::report_node_join()`] to
/// clear this state when a node recovers or a new node is added.
#[cfg(feature = "transport")]
pub(crate) struct PeerRegistry {
    next_id: std::sync::atomic::AtomicU64,
    /// Protected state: peer-to-registration map + set of known-down peers.
    state: Mutex<PeerRegistryState>,
}

#[cfg(feature = "transport")]
struct PeerRegistryState {
    /// Maps peer_node_id → list of registrations referencing that peer.
    entries: std::collections::HashMap<String, Vec<PeerRegistration>>,
    /// Peers that have been reported as down. Registrations against these
    /// peers are immediately cancelled. Bounded: the oldest reports are
    /// forgotten first (see [`MAX_DOWN_PEERS`]).
    down_peers: std::collections::HashSet<String>,
    /// `down_peers` in the order they were reported.
    down_order: std::collections::VecDeque<String>,
}

/// How many departed nodes a [`PeerRegistry`] remembers. A dataflow spawned
/// against a node forgotten here is no longer cancelled at once; it fails
/// when it cannot connect or handshake with it.
#[cfg(feature = "transport")]
const MAX_DOWN_PEERS: usize = 1024;

#[cfg(feature = "transport")]
impl PeerRegistry {
    fn new() -> Self {
        Self {
            next_id: std::sync::atomic::AtomicU64::new(1),
            state: Mutex::new(PeerRegistryState {
                entries: std::collections::HashMap::new(),
                down_peers: std::collections::HashSet::new(),
                down_order: std::collections::VecDeque::new(),
            }),
        }
    }

    /// Register a cluster dataflow for all its remote peer nodes.
    /// Returns the registration ID.
    ///
    /// If any of the peers have already been reported as down, the
    /// dataflow is immediately cancelled with `CancellationReason::PeerDown`.
    fn register(
        &self,
        peer_node_ids: &[String],
        dataflow_name: &str,
        cancel_handle: ClusterCancelHandle,
    ) -> u64 {
        let id = self
            .next_id
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

        // Check if any peer is already known to be down.
        let already_down: Option<String> = peer_node_ids
            .iter()
            .find(|pid| state.down_peers.contains(pid.as_str()))
            .cloned();

        if let Some(down_peer) = already_down {
            // Release lock before cancelling to avoid nested lock contention.
            drop(state);
            cancel_handle.cancel_with_reason(CancellationReason::PeerDown { node_id: down_peer });
            return id;
        }

        for peer_id in peer_node_ids {
            let bucket = state.entries.entry(peer_id.clone()).or_default();
            bucket.push(PeerRegistration {
                id,
                _dataflow_name: dataflow_name.to_string(),
                cancel_handle: ClusterCancelHandle {
                    dataflow_cancel: cancel_handle.dataflow_cancel.clone(),
                    worker_tokens: cancel_handle.worker_tokens.clone(),
                    bridge_cancel: cancel_handle.bridge_cancel.clone(),
                },
            });
        }

        // Periodic pruning: remove stale (already-cancelled) entries to
        // prevent unbounded growth in long-running systems.
        if id % 64 == 0 {
            state.entries.retain(|_peer, bucket| {
                bucket.retain(|r| !r.cancel_handle.is_cancelled());
                !bucket.is_empty()
            });
        }

        id
    }

    /// Remove a registration by ID. Called when a dataflow completes normally.
    /// Returns the number of entries removed.
    fn unregister(&self, registration_id: u64) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        for bucket in state.entries.values_mut() {
            bucket.retain(|r| r.id != registration_id);
        }
        state.entries.retain(|_, bucket| !bucket.is_empty());
    }

    /// Cancel all dataflows associated with the given peer and prune stale entries.
    /// Returns the number of dataflows that were newly cancelled.
    fn report_peer_down(&self, peer_node_id: &str) -> usize {
        // Collect handles to cancel, then release lock before cancelling.
        // This avoids holding the registry lock during CancellationToken
        // operations (which acquire their own internal locks + notify wakers).
        let to_cancel: Vec<ClusterCancelHandle>;
        let cancelled_count;

        {
            let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());

            // Mark peer as down so future registrations are rejected.
            if state.down_peers.insert(peer_node_id.to_string()) {
                state.down_order.push_back(peer_node_id.to_string());
                while state.down_order.len() > MAX_DOWN_PEERS {
                    if let Some(oldest) = state.down_order.pop_front() {
                        state.down_peers.remove(&oldest);
                    }
                }
            }

            // Remove the downed peer's bucket and collect non-cancelled handles.
            if let Some(bucket) = state.entries.remove(peer_node_id) {
                // Collect cancelled registration IDs for cross-pruning.
                let cancelled_ids: std::collections::HashSet<u64> =
                    bucket.iter().map(|r| r.id).collect();

                // Separate into to-cancel and already-cancelled.
                to_cancel = bucket
                    .into_iter()
                    .filter(|r| !r.cancel_handle.is_cancelled())
                    .map(|r| r.cancel_handle)
                    .collect();
                cancelled_count = to_cancel.len();

                // Remove these registration IDs from all other peer buckets.
                for bucket in state.entries.values_mut() {
                    bucket.retain(|r| !cancelled_ids.contains(&r.id));
                }
            } else {
                to_cancel = Vec::new();
                cancelled_count = 0;
            }

            // Prune empty buckets and stale entries.
            state.entries.retain(|_peer, bucket| {
                bucket.retain(|r| !r.cancel_handle.is_cancelled());
                !bucket.is_empty()
            });
        }

        // Cancel outside the lock to avoid nested lock contention.
        let reason = CancellationReason::PeerDown {
            node_id: peer_node_id.to_string(),
        };
        for handle in &to_cancel {
            handle.cancel_with_reason(reason.clone());
        }

        cancelled_count
    }

    /// Remove a peer from the "known down" set, allowing future registrations.
    /// Returns true if the peer was in the down set.
    fn report_peer_recovered(&self, peer_node_id: &str) -> bool {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let was_down = state.down_peers.remove(peer_node_id);
        if was_down {
            state.down_order.retain(|peer| peer != peer_node_id);
        }
        was_down
    }
}

/// A self-contained instancy runtime. Multiple `RuntimeHandle` instances
/// can coexist in the same process with full isolation.
///
/// Each runtime owns:
/// - A dedicated worker thread pool
/// - A task queue with configurable scheduling policy
/// - A cancellation scope (shutting down the runtime cancels all its dataflows)
///
/// # No Global State
///
/// The instancy crate contains zero `static`, `lazy_static`, `once_cell`, or
/// `thread_local!` variables. All state is rooted in `RuntimeHandle` instances.
pub struct RuntimeHandle {
    /// The worker thread pool for this runtime.
    worker_pool: WorkerPool,
    /// Scheduling policy for task ordering (None = FIFO).
    _schedule_policy: Option<Arc<dyn SchedulePolicy>>,
    /// Cancellation token for graceful shutdown of all dataflows in this runtime.
    cancel: CancellationToken,
    /// Runtime name for diagnostics.
    name: String,
    /// Executor registry for cooperative multiplexing of dataflow futures.
    /// Created lazily on first run()/spawn() call.
    registry: Arc<crate::executor_task::ExecutorRegistry>,
    /// Registry of cluster dataflows indexed by peer node ID for peer-down
    /// notification. Only used with the `transport` feature.
    #[cfg(feature = "transport")]
    peer_registry: Arc<PeerRegistry>,
    /// Tokio runtime handle for spawning async bridge tasks, timers, etc.
    tokio_handle: tokio::runtime::Handle,
    /// Owned tokio runtime (`TokioMode::Create`, or `TokioMode::Auto` outside
    /// a tokio context).
    /// Kept alive for the lifetime of RuntimeHandle; dropped on RuntimeHandle::drop.
    _owned_tokio_runtime: Option<tokio::runtime::Runtime>,
    /// Number of currently active (not yet completed) dataflows.
    active_count: Arc<AtomicUsize>,
    /// Notified whenever the active count reaches zero.
    idle_notify: Arc<tokio::sync::Notify>,
    /// Live cluster topology, updated by membership events.
    /// Protected by RwLock for concurrent read access from spawn_cluster.
    #[cfg(feature = "transport")]
    live_topology: Arc<std::sync::RwLock<Option<crate::execute::ClusterTopology>>>,
    /// Cancel token for the current membership event loop task.
    /// Wrapped in Mutex so `start_membership_listener()` can replace it atomically.
    /// Each listener gets a child of the runtime cancel token; cancelling
    /// this token stops only the current listener without affecting the runtime.
    #[cfg(feature = "transport")]
    membership_cancel: std::sync::Mutex<CancellationToken>,
    /// Health event broadcast sender. Hosting applications subscribe via
    /// [`health_events()`](Self::health_events). Uses broadcast so multiple
    /// subscribers can coexist. Capacity 16 — events are rare.
    health_tx: tokio::sync::broadcast::Sender<crate::runtime_event::RuntimeEvent>,
}

impl RuntimeHandle {
    /// Create a new isolated runtime with the given configuration.
    ///
    /// This spawns a dedicated worker thread pool. The runtime is ready to
    /// accept dataflow submissions immediately.
    ///
    /// # Errors
    /// Returns an error if the worker pool configuration is invalid.
    ///
    /// # Example
    ///
    /// ```ignore
    /// use instancy::{RuntimeConfig, RuntimeHandle};
    ///
    /// let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
    /// ```
    pub fn new(config: RuntimeConfig) -> Result<Self> {
        let pool_config = WorkerPoolConfig {
            min_threads: config.worker_threads,
            max_threads: config.worker_threads,
            ..Default::default()
        };
        let worker_pool = WorkerPool::new(pool_config).map_err(Error::Runtime)?;
        let schedule_policy: Option<Arc<dyn SchedulePolicy>> = config
            .schedule_policy
            .map(|p| Arc::from(p) as Arc<dyn SchedulePolicy>);
        let registry = worker_pool.create_registry(schedule_policy.clone())?;

        // Resolve the tokio runtime handle.
        let (tokio_handle, owned_runtime) = match config.tokio_mode {
            TokioMode::Create { worker_threads } => {
                if worker_threads == 0 {
                    return Err(Error::Runtime(RuntimeError::InvalidConfig(
                        "TokioMode::Create needs at least one tokio worker thread".to_string(),
                    )));
                }
                if tokio::runtime::Handle::try_current().is_ok() {
                    return Err(Error::Runtime(RuntimeError::InvalidConfig(
                        "TokioMode::Create cannot be used inside an existing tokio context \
                         (dropping the owned runtime would panic). \
                         Use TokioMode::Auto, TokioMode::CurrentContext, or \
                         TokioMode::External instead."
                            .to_string(),
                    )));
                }
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(worker_threads)
                    .enable_all()
                    .thread_name(format!("{}-tokio", config.name))
                    .build()
                    .map_err(|e| {
                        Error::Runtime(RuntimeError::SpawnFailed {
                            context: "failed to create tokio runtime".into(),
                            source: Some(e),
                        })
                    })?;
                let handle = rt.handle().clone();
                (handle, Some(rt))
            }
            TokioMode::External(handle) => (handle, None),
            TokioMode::CurrentContext => {
                let handle = tokio::runtime::Handle::try_current().map_err(|_| {
                    Error::Runtime(RuntimeError::InvalidConfig(
                        "TokioMode::CurrentContext requires an active tokio runtime; \
                         use TokioMode::Create or TokioMode::External instead"
                            .to_string(),
                    ))
                })?;
                (handle, None)
            }
            TokioMode::Auto => {
                match tokio::runtime::Handle::try_current() {
                    Ok(handle) => (handle, None),
                    Err(_) => {
                        // No active tokio runtime — create one.
                        let rt = tokio::runtime::Builder::new_multi_thread()
                            .worker_threads(2)
                            .enable_all()
                            .thread_name(format!("{}-tokio", config.name))
                            .build()
                            .map_err(|e| {
                                Error::Runtime(RuntimeError::SpawnFailed {
                                    context: "failed to create tokio runtime".into(),
                                    source: Some(e),
                                })
                            })?;
                        let handle = rt.handle().clone();
                        (handle, Some(rt))
                    }
                }
            }
        };

        // Extract topology and membership from config.
        #[cfg(feature = "transport")]
        let (initial_topology, membership_provider) = {
            match config.topology {
                Some(mut topo) => {
                    let provider = topo.take_membership();
                    (Some(topo), provider)
                }
                None => (None, None),
            }
        };

        let cancel = CancellationToken::new();
        let (health_tx, _) =
            tokio::sync::broadcast::channel::<crate::runtime_event::RuntimeEvent>(16);

        let handle = Self {
            worker_pool,
            _schedule_policy: schedule_policy,
            cancel: cancel.clone(),
            name: config.name,
            registry,
            #[cfg(feature = "transport")]
            peer_registry: Arc::new(PeerRegistry::new()),
            tokio_handle,
            _owned_tokio_runtime: owned_runtime,
            active_count: Arc::new(AtomicUsize::new(0)),
            idle_notify: Arc::new(tokio::sync::Notify::new()),
            #[cfg(feature = "transport")]
            live_topology: Arc::new(std::sync::RwLock::new(initial_topology)),
            #[cfg(feature = "transport")]
            membership_cancel: std::sync::Mutex::new(cancel.child_token()),
            health_tx,
        };

        // Auto-start membership listener if a provider was attached.
        #[cfg(feature = "transport")]
        if let Some(provider) = membership_provider {
            handle.start_membership_listener(provider)?;
        }

        Ok(handle)
    }

    /// Returns the cancellation token for this runtime.
    ///
    /// Cancelling this token will gracefully shut down all dataflows
    /// running within this runtime.
    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Returns the tokio runtime handle used by this runtime.
    ///
    /// Use this to spawn async tasks that should run on the same tokio runtime
    /// as instancy's internal bridge tasks and async I/O.
    pub fn tokio_handle(&self) -> &tokio::runtime::Handle {
        &self.tokio_handle
    }

    /// Shut down the runtime by cancelling all running dataflows.
    ///
    /// This is **cooperative**: it signals cancellation to all dataflows but
    /// does not forcibly terminate worker threads or the tokio runtime.
    /// Worker threads will drain once operators observe cancellation and stop
    /// producing work. Bridge tasks exit when they observe cancellation.
    ///
    /// The owned tokio runtime (if any) is shut down when this `RuntimeHandle`
    /// is dropped — not by this method. To fully clean up, call `shutdown()`
    /// and then drop the handle.
    pub fn shutdown(&self) {
        self.cancel
            .cancel_with_reason(CancellationReason::RuntimeShutdown);
    }

    /// Shut down the runtime and wait for all active dataflows to complete.
    ///
    /// This method:
    /// 1. Signals cancellation to all running dataflows (same as [`shutdown()`](Self::shutdown))
    /// 2. Awaits until every active dataflow has finished executing
    ///
    /// Returns immediately if no dataflows are active.
    ///
    /// # Example
    ///
    /// ```ignore
    /// rt.shutdown_async().await;
    /// // All dataflows have now completed — safe to drop the runtime.
    /// ```
    pub async fn shutdown_async(&self) {
        self.cancel
            .cancel_with_reason(CancellationReason::RuntimeShutdown);
        self.wait_idle().await;
    }

    /// Wait until all active dataflows have completed.
    ///
    /// Returns immediately if no dataflows are currently running. Otherwise,
    /// waits for all spawned dataflows to finish (whether by normal completion,
    /// cancellation, or error).
    ///
    /// This does NOT cancel anything — it purely waits. Use
    /// [`shutdown_async()`](Self::shutdown_async) to cancel and wait.
    pub async fn wait_idle(&self) {
        loop {
            // Register interest BEFORE checking the counter to avoid a race
            // where a notification fires between our check and the await.
            let notified = self.idle_notify.notified();
            if self.active_count.load(std::sync::atomic::Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }

    /// Returns the number of currently active (not yet completed) dataflows.
    ///
    /// A dataflow is counted as active from the moment it is spawned until its
    /// executor completes (successfully, with error, or via cancellation).
    pub fn active_dataflows(&self) -> usize {
        self.active_count.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Count every notifier as active before any of them is registered, so
    /// [`wait_idle`](Self::wait_idle) never observes a partially registered
    /// multi-worker dataflow as idle.
    ///
    /// Returns a token that is cancelled once all of these notifiers have
    /// completed (or been dropped); per-dataflow helper tasks select on it so
    /// they exit when the dataflow does.
    fn track_completion<'a>(
        &self,
        notifiers: impl ExactSizeIterator<Item = &'a mut CompletionNotifier>,
    ) -> tokio_util::sync::CancellationToken {
        let finished = tokio_util::sync::CancellationToken::new();
        let all_finished = Arc::new(finished.clone().drop_guard());
        self.active_count
            .fetch_add(notifiers.len(), std::sync::atomic::Ordering::AcqRel);
        for notifier in notifiers {
            let active_count = Arc::clone(&self.active_count);
            let idle_notify = Arc::clone(&self.idle_notify);
            let all_finished = Arc::clone(&all_finished);
            notifier.set_on_complete(Box::new(move || {
                let prev = active_count.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                if prev == 1 {
                    idle_notify.notify_waiters();
                }
                drop(all_finished);
            }));
        }
        finished
    }

    /// Forward cancellation of the caller's token to `cancel` while the
    /// dataflow runs. The bridge task exits when the user token fires, the
    /// dataflow is cancelled, or the dataflow finishes (`finished`).
    fn bridge_external_cancel(
        &self,
        user_token: Option<tokio_util::sync::CancellationToken>,
        cancel: CancellationToken,
        finished: tokio_util::sync::CancellationToken,
    ) {
        let Some(user_token) = user_token else {
            return;
        };
        self.tokio_handle.spawn(async move {
            tokio::select! {
                _ = user_token.cancelled() => {
                    cancel.cancel_with_reason(CancellationReason::UserRequested);
                }
                _ = cancel.cancelled_async() => {}
                _ = finished.cancelled() => {}
            }
        });
    }

    /// Returns the runtime name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Returns a reference to the worker pool.
    pub fn worker_pool(&self) -> &WorkerPool {
        &self.worker_pool
    }

    /// Returns true if the runtime has been shut down.
    pub fn is_shutdown(&self) -> bool {
        self.cancel.is_cancelled()
    }

    /// Subscribe to runtime health events.
    ///
    /// Returns a receiver that yields [`RuntimeEvent`](crate::RuntimeEvent)
    /// values when the runtime encounters conditions it cannot self-recover
    /// from (e.g., poisoned transport locks).
    ///
    /// The hosting application should monitor this channel and take appropriate
    /// action — typically shutting down the runtime and creating a fresh one.
    ///
    /// Can be called multiple times — each call returns an independent receiver
    /// (broadcast semantics). If no subscriber exists, events are silently dropped.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut health_rx = runtime.health_events();
    /// tokio::spawn(async move {
    ///     while let Ok(event) = health_rx.recv().await {
    ///         eprintln!("Runtime health event: {event}");
    ///         // Decide whether to shut down and restart the runtime.
    ///     }
    /// });
    /// ```
    pub fn health_events(
        &self,
    ) -> tokio::sync::broadcast::Receiver<crate::runtime_event::RuntimeEvent> {
        self.health_tx.subscribe()
    }

    /// Get a clone of the health event sender.
    ///
    /// Use this when constructing shared transport components (e.g.,
    /// [`SharedPeerManager`](crate::communication::shared_transport::SharedPeerManager))
    /// to enable them to emit runtime health events.
    pub fn health_tx(&self) -> tokio::sync::broadcast::Sender<crate::runtime_event::RuntimeEvent> {
        self.health_tx.clone()
    }

    /// Report that a node has left the cluster (crashed, shut down, or network-partitioned).
    ///
    /// The hosting application is responsible for health-monitoring peer nodes.
    /// When a peer is detected as unreachable, call this method to cancel all
    /// cluster dataflows that depend on the departed node.
    ///
    /// Each affected dataflow receives [`CancellationReason::PeerDown`] with
    /// the given `node_id`. The hosting application can then retry the
    /// dataflow on healthy nodes if desired.
    ///
    /// Returns the number of dataflows that were newly cancelled. Returns 0
    /// if no active dataflows reference the given node (including if the node
    /// ID is unknown).
    ///
    /// This method is idempotent: calling it again for the same node after
    /// all its dataflows are already cancelled returns 0.
    ///
    /// The node is remembered as "left" until
    /// [`report_node_join()`](Self::report_node_join) is called.
    /// Any `spawn_cluster` that includes a left node will have its dataflow
    /// immediately cancelled.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Hosting application detects node-3 is unreachable
    /// let cancelled = runtime.report_node_leave("node-3");
    /// println!("Cancelled {cancelled} dataflows due to node-3 departure");
    /// ```
    #[cfg(feature = "transport")]
    pub fn report_node_leave(&self, node_id: &str) -> usize {
        self.peer_registry.report_peer_down(node_id)
    }

    /// Report that a node has joined (or re-joined) the cluster.
    ///
    /// This removes the node from the internal "left" set, allowing
    /// future [`spawn_cluster()`](Self::spawn_cluster) calls that include
    /// this node to proceed normally instead of being immediately cancelled.
    ///
    /// Call this when:
    /// - A previously-down node recovers and rejoins the cluster.
    /// - A brand-new node is added to the cluster topology.
    ///
    /// Already-cancelled dataflows are **not** restarted — the hosting
    /// application must re-spawn them if desired.
    ///
    /// Returns `true` if the node was previously marked as left, `false`
    /// if it was not in the left set (no-op for new nodes).
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Hosting application detects node-3 is back online (or newly added)
    /// runtime.report_node_join("node-3");
    /// // Now safe to spawn_cluster with node-3 in the topology
    /// ```
    #[cfg(feature = "transport")]
    pub fn report_node_join(&self, node_id: &str) -> bool {
        self.peer_registry.report_peer_recovered(node_id)
    }

    /// Get a snapshot of the current live cluster topology.
    ///
    /// Returns `None` if no topology was provided via [`RuntimeConfig`].
    ///
    /// The returned topology reflects all membership events processed so far.
    /// Already-running dataflows use the topology they were spawned with —
    /// they are not affected by subsequent changes.
    #[cfg(feature = "transport")]
    pub fn current_topology(&self) -> Option<crate::execute::ClusterTopology> {
        let guard = self.live_topology.read().unwrap_or_else(|e| e.into_inner());
        guard.clone()
    }

    /// Start a background membership listener that processes node join/leave events.
    ///
    /// Called automatically during construction if the topology has a membership
    /// provider attached.
    #[cfg(feature = "transport")]
    fn start_membership_listener(
        &self,
        membership: Box<dyn crate::execute::ClusterMembership>,
    ) -> Result<()> {
        use crate::execute::MembershipEvent;

        let mut rx = membership.events().ok_or_else(|| {
            Error::Runtime(RuntimeError::AlreadyConsumed {
                resource: "membership provider events".into(),
            })
        })?;

        // Cancel any previous membership listener by cancelling its token.
        // Then create a fresh child token for the new listener.
        let listener_cancel = {
            let mut guard = self
                .membership_cancel
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.cancel_with_reason(CancellationReason::UserRequested);
            let new_token = self.cancel.child_token();
            *guard = new_token.clone();
            new_token
        };

        let peer_registry = self.peer_registry.clone();
        let live_topology = self.live_topology.clone();
        let runtime_name = self.name.clone();
        let _ = &runtime_name;

        self.tokio_handle.spawn(async move {
            loop {
                tokio::select! {
                    biased;
                    _ = listener_cancel.cancelled_async() => {
                        #[cfg(feature = "tracing")]
                        tracing::debug!(
                            runtime = %runtime_name,
                            "membership listener stopped"
                        );
                        break;
                    }
                    event = rx.recv() => {
                        match event {
                            Some(MembershipEvent::NodeJoined { node_id, logical_workers }) => {
                                // Validate: skip events with zero workers.
                                if logical_workers == 0 {
                                    #[cfg(feature = "tracing")]
                                    tracing::warn!(
                                        runtime = %runtime_name,
                                        node_id = %node_id,
                                        "membership: ignoring NodeJoined with 0 workers"
                                    );
                                    continue;
                                }

                                #[cfg(feature = "tracing")]
                                tracing::info!(
                                    runtime = %runtime_name,
                                    node_id = %node_id,
                                    logical_workers = logical_workers,
                                    "membership: node joined"
                                );

                                // Clear "down" state so future spawn_cluster calls succeed.
                                peer_registry.report_peer_recovered(&node_id);

                                // Update live topology.
                                let mut guard = live_topology
                                    .write()
                                    .unwrap_or_else(|e| e.into_inner());
                                if let Some(ref mut topo) = *guard {
                                    if let Some(existing) =
                                        topo.nodes.iter_mut().find(|n| n.node_id == node_id)
                                    {
                                        // A rejoin with the same worker count is
                                        // idempotent. A changed count means the node
                                        // restarted with a new configuration: the live
                                        // topology must reflect it, or later
                                        // spawn_cluster calls would use stale worker
                                        // ranges.
                                        if existing.logical_workers != logical_workers {
                                            #[cfg(feature = "tracing")]
                                            tracing::warn!(
                                                runtime = %runtime_name,
                                                node_id = %node_id,
                                                old_workers = existing.logical_workers,
                                                new_workers = logical_workers,
                                                "membership: node rejoined with a different worker count"
                                            );
                                            existing.logical_workers = logical_workers;
                                        }
                                    } else if let Err(_e) = topo.add_node(
                                        crate::execute::NodeConfig::new(&node_id, logical_workers),
                                    ) {
                                        #[cfg(feature = "tracing")]
                                        tracing::warn!(
                                            runtime = %runtime_name,
                                            node_id = %node_id,
                                            error = %_e,
                                            "membership: failed to add joined node"
                                        );
                                    }
                                } else {
                                    // No topology set yet — create one with just this node.
                                    let topo = crate::execute::ClusterTopology::multi_node(vec![
                                        crate::execute::NodeConfig::new(&node_id, logical_workers),
                                    ]);
                                    if let Ok(t) = topo {
                                        *guard = Some(t);
                                    }
                                }
                            }
                            Some(MembershipEvent::NodeLeft { node_id, reason }) => {
                                let _ = &reason;
                                #[cfg(feature = "tracing")]
                                tracing::warn!(
                                    runtime = %runtime_name,
                                    node_id = %node_id,
                                    reason = %reason,
                                    "membership: node left"
                                );

                                // Cancel affected dataflows.
                                let _cancelled = peer_registry.report_peer_down(&node_id);
                                #[cfg(feature = "tracing")]
                                if _cancelled > 0 {
                                    tracing::info!(
                                        runtime = %runtime_name,
                                        node_id = %node_id,
                                        cancelled = _cancelled,
                                        "membership: cancelled dataflows for departed node"
                                    );
                                }

                                // Update live topology.
                                let mut guard = live_topology
                                    .write()
                                    .unwrap_or_else(|e| e.into_inner());
                                if let Some(ref mut topo) = *guard {
                                    match topo.remove_node(&node_id) {
                                        Ok(_) => {}
                                        Err(_) if topo.contains_node(&node_id) && topo.node_count() == 1 => {
                                            // Last node departed — clear topology entirely.
                                            *guard = None;
                                        }
                                        Err(_) => {
                                            // Node not found — idempotent, ignore.
                                        }
                                    }
                                }
                            }
                            None => {
                                // Stream ended — provider shut down.
                                #[cfg(feature = "tracing")]
                                tracing::info!(
                                    runtime = %runtime_name,
                                    "membership listener stopped: event stream ended"
                                );
                                break;
                            }
                        }
                    }
                }
            }
        });

        Ok(())
    }

    /// Spawn a dataflow on the worker pool.
    ///
    /// Returns a [`SpawnedDataflow`] handle for feeding data and collecting
    /// results. The channel mode (sync vs async) is controlled by
    /// [`SpawnOptions::io_mode`].
    ///
    /// # Execution model
    ///
    /// The executor is registered as an `ExecutorTask` in the pool's
    /// `ExecutorRegistry`. Pool threads cooperatively poll the task via
    /// `poll_run()`, yielding after each poll budget to allow other
    /// dataflows to make progress on the same threads.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Sync I/O (default)
    /// let mut handle = rt.spawn(dataflow, SpawnOptions::default())?;
    /// let sender = handle.take_input::<i32>("data")?;
    ///
    /// // Async I/O
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut handle = rt.spawn(dataflow, opts)?;
    /// let sender = handle.take_async_input::<i32>("data")?;
    /// ```
    pub fn spawn<T: Timestamp>(
        &self,
        mut dataflow: LogicalDataflow<T>,
        options: SpawnOptions,
    ) -> Result<SpawnedDataflow<T>> {
        dataflow.collect_metrics = options.metrics_config.operator_summary;
        dataflow.channel_counters = options.metrics_config.channel_counters;
        dataflow.activation_timeline = options.metrics_config.activation_timeline;
        dataflow.frontier_timeline = options.metrics_config.frontier_timeline;
        dataflow.transfer_timeline = options.metrics_config.transfer_timeline;
        dataflow.min_activation_duration = options.metrics_config.min_activation_duration;
        dataflow.max_timeline_events = options.metrics_config.max_timeline_events;
        dataflow.drain_timeout = options.drain_timeout;
        let plan = PhysicalPlan::single(&dataflow.graph, &dataflow.stages)?;
        self.spawn_internal(
            dataflow,
            &plan,
            options.io_mode.into(),
            options.priority,
            options.cancellation_token,
            WorkerContext::single(),
            None,
            None,
        )
    }

    /// Spawn N replicated workers from the same dataflow builder closure.
    ///
    /// The `build` closure is called once per spawn to construct a single
    /// [`LogicalDataflow`], which the runtime then materializes independently on
    /// each worker. The closure should be free of one-time side effects:
    /// `SimpleRuntime::spawn_multi` and [`spawn_cluster`](Self::spawn_cluster)
    /// still call it once per worker.
    ///
    /// Returns a [`MultiSpawnedDataflow`] with per-worker input senders and
    /// output receivers, shared cancellation, and aggregated completion.
    ///
    /// # Per-stage parallelism (default)
    ///
    /// By default ([`SpawnOptions::per_stage_parallelism`] is `true`),
    /// stages with explicit parallelism (via `exchange_to`, `gather`,
    /// `rebalance_to`) get their specified worker count, while stages without
    /// explicit parallelism use `num_workers`. A stage with parallelism `p`
    /// runs on workers `0..p`, and workers only materialize operators for
    /// stages they participate in — there are no idle operators. The dataflow
    /// has as many workers as its largest stage
    /// ([`MultiSpawnedDataflow::num_workers`]); every worker has an input
    /// sender and an output receiver for every port, and those of a worker
    /// that does not run the port are a sender that can only be dropped and a
    /// receiver that stays empty.
    ///
    /// A pipeline edge between stages needs every worker that runs its source
    /// to run its target too (the source's stage has at most the target's
    /// parallelism); otherwise the spawn fails. A worker that runs only the
    /// target sees that input as already ended. A loop's feedback edge needs
    /// equal parallelism at both ends.
    ///
    /// With [`SpawnOptions::per_stage_parallelism(false)`](SpawnOptions::per_stage_parallelism),
    /// the legacy uniform behavior is used: all stages must have the same
    /// parallelism as `num_workers`, and exchange operators are rejected.
    ///
    /// With [`SpawnOptions::auto_parallelism(true)`](SpawnOptions::auto_parallelism)
    /// (the default), stage 0 parallelism is auto-detected from the number of
    /// input sources, and `num_workers` acts as a minimum floor
    /// (`max(auto_detected, num_workers)`). Pass `num_workers=0` to let
    /// auto-detection fully control parallelism.
    ///
    /// `num_workers` controls **logical** parallelism — the number of
    /// independent executor instances per stage. The runtime's `worker_threads`
    /// configuration controls **physical** parallelism. For example, 4
    /// logical workers on a pool with 1 thread will run cooperatively and
    /// sequentially.
    ///
    /// # Execution model
    ///
    /// Each worker runs as an independent executor on the shared
    /// pool, hosting the operators of the stages it participates in. Every
    /// worker tracks progress over the whole graph and exchanges its progress
    /// with every other worker. Cross-worker data routing is handled by
    /// exchange channels at stage boundaries.
    ///
    /// # Errors
    ///
    /// - `num_workers` is 0 (when `auto_parallelism` is disabled)
    /// - `build` closure returns an error
    /// - With `per_stage_parallelism(false)`: dataflow contains exchange
    ///   operators with parallelism != `num_workers`
    /// - A pipeline edge from a stage with more workers to one with fewer, or
    ///   a feedback edge between stages with different parallelism
    ///
    /// # Example: partitioned input with multiple workers
    ///
    /// A common pattern is processing physically partitioned data. Each
    /// partition maps to one logical worker, and the hosting application
    /// feeds each partition's data into its corresponding worker's input
    /// stream.
    ///
    /// ```rust
    /// use instancy::{RuntimeConfig, RuntimeHandle, SpawnOptions};
    /// use instancy::DataflowBuilder;
    ///
    /// // Simulate 4 data partitions.
    /// let partitions: Vec<Vec<i32>> = vec![
    ///     vec![1, 2, 3],       // partition 0
    ///     vec![10, 20],        // partition 1
    ///     vec![100],           // partition 2
    ///     vec![1000, 2000],    // partition 3
    /// ];
    /// let num_workers = partitions.len();
    ///
    /// // Create a runtime — worker_threads controls physical parallelism.
    /// // Here 2 threads service 4 logical workers cooperatively.
    /// let rt = RuntimeHandle::new(RuntimeConfig {
    ///     worker_threads: 2,
    ///     ..RuntimeConfig::default()
    /// }).unwrap();
    ///
    /// // Spawn 4 replicated workers, each with identical graph topology.
    /// // The graph is purely logical and must be the same for every worker.
    /// let mut multi = rt.spawn_multi(
    ///     "partitioned-sum",
    ///     num_workers,
    ///     |builder: &mut DataflowBuilder<u64>| {
    ///         let input = builder.input::<i32>("data").unwrap();
    ///         // Each worker independently doubles its partition's values.
    ///         input.map("double", |_t, x| x * 2).output("results").unwrap();
    ///         Ok(())
    ///     },
    ///     SpawnOptions::default(),
    /// ).unwrap();
    ///
    /// // Wire each partition to its corresponding worker's input stream.
    /// let mut senders = Vec::new();
    /// let mut receivers = Vec::new();
    /// for i in 0..num_workers {
    ///     senders.push(multi.take_input::<i32>(i, "data").unwrap());
    ///     receivers.push(multi.take_output::<i32>(i, "results").unwrap());
    /// }
    ///
    /// // Feed partitioned data — each sender maps to one logical worker.
    /// for (i, partition) in partitions.into_iter().enumerate() {
    ///     senders[i].send(0, partition).unwrap();
    /// }
    /// // Close all inputs to signal end-of-data.
    /// drop(senders);
    ///
    /// // Collect results from each worker independently.
    /// let results: Vec<Vec<i32>> = receivers
    ///     .into_iter()
    ///     .map(|r| r.collect_data().into_iter().flat_map(|(_, d)| d).collect())
    ///     .collect();
    ///
    /// assert_eq!(results[0], vec![2, 4, 6]);
    /// assert_eq!(results[1], vec![20, 40]);
    /// assert_eq!(results[2], vec![200]);
    /// assert_eq!(results[3], vec![2000, 4000]);
    ///
    /// // Wait for all workers to finish.
    /// multi.join_blocking().unwrap();
    /// ```
    pub fn spawn_multi<T, F>(
        &self,
        name: &str,
        num_workers: usize,
        build: F,
        options: SpawnOptions,
    ) -> Result<MultiSpawnedDataflow<T>>
    where
        T: Timestamp,
        F: Fn(&mut DataflowBuilder<T>) -> Result<()>,
    {
        let mut builder = DataflowBuilder::new(name);
        build(&mut builder)?;
        let dataflow = builder.build()?;
        let physical_inputs = dataflow.input_ports.len() + dataflow.async_source_wiring.len();
        let parallelism = Parallelism::for_spawn_multi(
            num_workers,
            options.auto_parallelism,
            options.per_stage_parallelism,
            physical_inputs,
        );
        if let Parallelism::Uniform(n) = parallelism {
            if n == 0 {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(
                    "num_workers must be >= 1".into(),
                )));
            }
            validate_stage_parallelism(&dataflow, n)?;
        }
        let plan = PhysicalPlan::new(&dataflow.graph, &dataflow.stages, parallelism)?;
        self.spawn_planned(
            name,
            dataflow,
            plan,
            options.io_mode.into(),
            options.metrics_config.clone(),
            options.priority,
            options.cancellation_token,
            options.drain_timeout,
        )
    }

    // -- Private sync implementations --

    #[allow(clippy::too_many_arguments)]
    fn spawn_internal<T: Timestamp>(
        &self,
        mut dataflow: LogicalDataflow<T>,
        plan: &PhysicalPlan,
        mode: ChannelMode,
        priority: u32,
        external_cancel: Option<tokio_util::sync::CancellationToken>,
        worker_context: WorkerContext,
        progress_channels: Option<WorkerProgressChannels<T>>,
        pre_created_wake_handle: Option<WakeHandle>,
    ) -> Result<SpawnedDataflow<T>> {
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            dataflow.check =
                crate::progress::check::oracle::<T>(dataflow_id, worker_context.num_workers());
        }
        traced! {
            dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
        }
        let (spawned, executor, mut notifier) = self.prepare_worker(
            &mut dataflow,
            plan,
            mode,
            worker_context,
            progress_channels,
            pre_created_wake_handle,
            None,
            None,
            None, // single worker — no shared start time needed
        )?;

        // Track active dataflow count for wait_idle()/shutdown_async().
        let finished = self.track_completion(std::iter::once(&mut notifier));

        self.registry
            .register(executor, notifier, dataflow_id, priority);

        // If an external cancellation token was provided, bridge it to our
        // internal token until the dataflow finishes.
        self.bridge_external_cancel(external_cancel, spawned.cancel.clone(), finished);

        Ok(spawned)
    }

    /// Materialize a worker (executor + I/O wiring) without registering it
    /// on the task registry. Returns the SpawnedDataflow handle, the pinned
    /// executor future, and the completion notifier.
    ///
    /// This separation allows `spawn_multi_internal` to materialize ALL workers
    /// (including their progress tracker initialization) before registering any
    /// of them. This is critical for correctness: progress tracker initialization
    /// broadcasts initial capabilities to peer workers' channels. If workers
    /// were registered (and thus polled) immediately, a fast worker could see
    /// incomplete global state before slower workers have initialized.
    #[allow(clippy::too_many_arguments)]
    fn prepare_worker<T: Timestamp>(
        &self,
        dataflow: &mut LogicalDataflow<T>,
        plan: &PhysicalPlan,
        mode: ChannelMode,
        worker_context: WorkerContext,
        progress_channels: Option<WorkerProgressChannels<T>>,
        pre_created_wake_handle: Option<WakeHandle>,
        parent_cancel: Option<CancellationToken>,
        control_broadcast: Option<(ControlSender, ControlReceiver)>,
        timeline_start_time: Option<std::time::Instant>,
    ) -> Result<(
        SpawnedDataflow<T>,
        Pin<Box<DataflowExecutor<T>>>,
        CompletionNotifier,
    )> {
        let (spawned, executor, notifier, pumps) = self.prepare_worker_deferred(
            dataflow,
            plan,
            mode,
            worker_context,
            WorkerProgress::Legacy(progress_channels),
            pre_created_wake_handle,
            parent_cancel,
            control_broadcast,
            timeline_start_time,
        )?;
        pumps.start()?;
        Ok((spawned, executor, notifier))
    }

    /// [`prepare_worker`](Self::prepare_worker) without starting the
    /// async-source pumps: the caller starts them once the worker may run
    /// (for a cluster dataflow, after the ready barrier).
    #[allow(clippy::too_many_arguments, clippy::type_complexity)]
    fn prepare_worker_deferred<T: Timestamp>(
        &self,
        dataflow: &mut LogicalDataflow<T>,
        plan: &PhysicalPlan,
        mode: ChannelMode,
        worker_context: WorkerContext,
        progress: WorkerProgress<T>,
        pre_created_wake_handle: Option<WakeHandle>,
        parent_cancel: Option<CancellationToken>,
        control_broadcast: Option<(ControlSender, ControlReceiver)>,
        timeline_start_time: Option<std::time::Instant>,
    ) -> Result<(
        SpawnedDataflow<T>,
        Pin<Box<DataflowExecutor<T>>>,
        CompletionNotifier,
        SourcePumps,
    )> {
        let has_async_sources = !dataflow.async_source_wiring.is_empty();

        #[cfg(feature = "transport")]
        if matches!(&progress, WorkerProgress::Checked { .. })
            && (!matches!(mode, ChannelMode::Async)
                || has_async_sources
                || !dataflow.probes.is_empty())
        {
            return Err(RuntimeError::InvalidConfig(
                "checked workers require async ports and do not support source_async or probes"
                    .into(),
            )
            .into());
        }

        if dataflow.operator_factories.is_empty()
            && dataflow.input_port_wiring.is_empty()
            && !has_async_sources
        {
            return Err(Error::Runtime(RuntimeError::EmptyDataflow));
        }

        let parent = parent_cancel.as_ref().unwrap_or(&self.cancel);
        let cancel = parent.child_token();
        let cancel_handle = cancel.clone();
        let external_inputs_open = Arc::new(AtomicUsize::new(0));
        let name = dataflow.name().to_string();
        let base_factory_count = dataflow.operator_factories.len();

        // Use pre-created wake handle if provided (for multi-worker with
        // progress channels that already reference it), otherwise create one.
        let wake_handle = pre_created_wake_handle.unwrap_or_default();

        // Register wake handle on the cancellation token (and all ancestors)
        // so that cancel() wakes the sleeping executor promptly.
        cancel.register_wake_handle_weak(&wake_handle);

        // --- Wire input ports ---
        // Every worker gets a sender, so `take_input` succeeds everywhere; a
        // worker that does not run the input drops its source (the sender
        // can only be dropped) and does not wait for it.
        let worker = worker_context.worker_index();
        let mut input_senders: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)> =
            Vec::new();
        let mut input_count = 0;
        let input_ports = &dataflow.input_ports;
        let operator_factories = &mut dataflow.operator_factories;
        for (info, wiring) in input_ports
            .iter()
            .zip(dataflow.input_port_wiring.iter_mut())
        {
            let (factory, sender_any) = match wiring(
                Arc::clone(&external_inputs_open),
                wake_handle.clone(),
                progress.port_mode(mode),
            ) {
                Ok(wired) => wired,
                Err(error) => {
                    operator_factories.truncate(base_factory_count);
                    return Err(error);
                }
            };
            if plan.runs(worker, info.operator_index) {
                operator_factories.push((info.operator_index, factory));
                input_count += 1;
            }
            input_senders.push((info.name.clone(), info.type_name, sender_any));
        }

        // --- Wire async source ports (on the workers that run them) ---
        let mut pump_tasks: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
        {
            let drains_on_cancel = dataflow.drain_timeout.is_some();
            let operator_factories = &mut dataflow.operator_factories;
            for (op_idx, wiring) in dataflow.async_source_wiring.iter_mut() {
                if !plan.runs(worker, *op_idx) {
                    continue;
                }
                let (factory, pump) = wiring(
                    Arc::clone(&external_inputs_open),
                    wake_handle.clone(),
                    cancel.clone(),
                    drains_on_cancel,
                );
                operator_factories.push((*op_idx, factory));
                pump_tasks.push(pump);
                input_count += 1;
            }
        }

        // --- Wire output ports ---
        // Every worker gets a receiver; one that does not run the output
        // operator gets an empty one.
        let mut output_receivers: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)> =
            Vec::new();
        let output_ports = &dataflow.output_ports;
        let operator_factories = &mut dataflow.operator_factories;
        for (info, wiring) in output_ports
            .iter()
            .zip(dataflow.output_port_wiring.iter_mut())
        {
            let (replacement_factory, receiver_any) =
                match wiring(progress.port_mode(mode), Some(wake_handle.clone())) {
                    Ok(wired) => wired,
                    Err(error) => {
                        operator_factories.truncate(base_factory_count);
                        return Err(error);
                    }
                };
            if plan.runs(worker, info.operator_index) {
                if let Some(pos) = operator_factories
                    .iter()
                    .position(|(idx, _)| *idx == info.operator_index)
                {
                    operator_factories[pos] = (info.operator_index, replacement_factory);
                }
            }
            output_receivers.push((info.name.clone(), info.type_name, receiver_any));
        }

        // --- Materialize executor (but do NOT register yet) ---
        let executor_result = materialize_executor(
            dataflow,
            plan,
            cancel,
            Some(wake_handle),
            worker_context,
            progress,
            timeline_start_time,
            None,
        );
        dataflow.operator_factories.truncate(base_factory_count);
        let mut executor = executor_result?;

        external_inputs_open.store(input_count, std::sync::atomic::Ordering::SeqCst);
        executor.replace_external_inputs_counter(external_inputs_open);

        // Attach cross-worker control broadcast if provided.
        if let Some((sender, receiver)) = control_broadcast {
            executor.set_control_broadcast(sender, receiver);
        }

        let (completion, mut notifier) = DataflowCompletion::new();
        notifier.cancel_on_failure(parent_cancel.unwrap_or_else(|| cancel_handle.clone()));

        // Capture metrics handle before executor is moved into the registry.
        let metrics = executor.metrics().cloned();

        let pumps = SourcePumps {
            name: name.clone(),
            pumps: pump_tasks,
        };

        let spawned = SpawnedDataflow {
            name,
            cancel: cancel_handle,
            completion: Some(completion),
            input_senders,
            output_receivers,
            metrics,
            _phantom: PhantomData,
        };

        Ok((spawned, Box::pin(executor), notifier, pumps))
    }

    /// Spawns `dataflow` on the workers of `plan`: the one routine behind
    /// every [`spawn_multi`](Self::spawn_multi), whether every stage runs on
    /// every worker or stages have different parallelism.
    ///
    /// The dataflow is built once and materialized per worker; each worker
    /// runs the operators the plan assigns to it, with one progress tracker
    /// over the whole graph connected to every other worker.
    #[allow(clippy::too_many_arguments)]
    fn spawn_planned<T: Timestamp>(
        &self,
        name: &str,
        mut dataflow: LogicalDataflow<T>,
        plan: PhysicalPlan,
        mode: ChannelMode,
        metrics_config: crate::metrics::MetricsConfig,
        priority: u32,
        external_cancel: Option<tokio_util::sync::CancellationToken>,
        drain_timeout: Option<std::time::Duration>,
    ) -> Result<MultiSpawnedDataflow<T>> {
        let num_workers = plan.total_workers();
        dataflow.collect_metrics = metrics_config.operator_summary;
        dataflow.channel_counters = metrics_config.channel_counters;
        dataflow.activation_timeline = metrics_config.activation_timeline;
        dataflow.frontier_timeline = metrics_config.frontier_timeline;
        dataflow.transfer_timeline = metrics_config.transfer_timeline;
        dataflow.min_activation_duration = metrics_config.min_activation_duration;
        dataflow.max_timeline_events = metrics_config.max_timeline_events;
        dataflow.drain_timeout = drain_timeout;

        // Phase 1: Create per-worker exchange channel factories: an exchange
        // edge has one factory per worker that runs either end, from the
        // source's workers to the target's.
        let mut worker_exchange_factories: Vec<
            Vec<(usize, crate::dataflow::schedulable::ChannelFactory)>,
        > = (0..num_workers).map(|_| Vec::new()).collect();
        // The progress checker's matrix can route exchanges through the mock
        // network (every batch encoded and decoded).
        #[cfg(all(
            feature = "transport",
            any(debug_assertions, feature = "progress-check")
        ))]
        if dataflow.check_mock_network {
            if !plan.is_uniform() {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(
                    "the mock network needs every stage to run on every worker".into(),
                )));
            }
            dataflow.exchange_creators.clear();
            for (edge_idx, edge_capacity, creator) in
                std::mem::take(&mut dataflow.exchange_network_creators)
            {
                let factories = creator.create_mock(num_workers, edge_capacity);
                for (worker_idx, factory) in factories.into_iter().enumerate() {
                    worker_exchange_factories[worker_idx].push((edge_idx, factory));
                }
            }
        }
        if num_workers > 1 {
            let creators = std::mem::take(&mut dataflow.exchange_creators);
            let mut all_channel_collectors = Vec::new();
            for (edge_idx, edge_capacity, mut creator) in creators {
                let edge = plan.edge(edge_idx).ok_or_else(|| {
                    Error::Runtime(RuntimeError::InvalidConfig(format!(
                        "exchange edge {edge_idx} is not in the physical plan"
                    )))
                })?;
                let (sources, targets) = (edge.source_hosts, edge.target_hosts);
                let ch_metrics = if metrics_config.channel_counters {
                    let c = std::sync::Arc::new(crate::metrics::ChannelMetricsCollector::new(
                        edge_idx,
                        format!("exchange[{edge_idx}]"),
                    ));
                    all_channel_collectors.push(std::sync::Arc::clone(&c));
                    Some(c)
                } else {
                    None
                };
                let shared_factories = creator(sources, targets, edge_capacity, ch_metrics);
                let expected = sources.max(targets);
                if shared_factories.len() != expected {
                    return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                        "exchange factory creator for edge {edge_idx} produced {} factories, \
                         expected {expected} ({sources} senders, {targets} receivers)",
                        shared_factories.len()
                    ))));
                }
                for (worker_idx, factory) in shared_factories.into_iter().enumerate() {
                    worker_exchange_factories[worker_idx].push((edge_idx, factory));
                }
            }
            if !all_channel_collectors.is_empty() {
                dataflow.channel_metrics_collectors = all_channel_collectors;
            }
        }

        // Phase 4: Create per-worker wake handles and progress exchange channels.
        // Wake handles must be created first since progress channels reference them
        // for cross-worker notification (waking idle workers on progress arrival).
        let wake_handles: Vec<WakeHandle> = (0..num_workers).map(|_| WakeHandle::new()).collect();

        let mut progress_channels = if num_workers > 1 {
            create_progress_channels::<T>(num_workers, &wake_handles)?
        } else {
            Vec::new()
        };

        // Phase 4b: Create cross-worker control broadcast channel.
        // For multi-worker dataflows, all workers share a broadcast channel for
        // error propagation and control signals. A shared dataflow-level cancel
        // token ensures that any worker's error cascades to all siblings.
        let dataflow_cancel = if num_workers > 1 {
            Some(self.cancel.child_token())
        } else {
            None
        };
        let mut control_pairs: Vec<Option<(ControlSender, ControlReceiver)>> = if num_workers > 1 {
            // SAFETY: dataflow_cancel is unconditionally set before entering multi-worker spawn
            let df_cancel = dataflow_cancel
                .as_ref()
                .expect("dataflow_cancel set for multi-worker")
                .clone();
            let (senders, receivers) =
                ControlBroadcast::new(num_workers, &wake_handles, df_cancel)?;
            senders
                .into_iter()
                .zip(receivers)
                .map(|(s, r)| Some((s, r)))
                .collect()
        } else {
            (0..num_workers).map(|_| None).collect()
        };

        // Phase 5: Materialize all workers WITHOUT registering them yet.
        //
        // Every tracker seeds every worker's initial capabilities from the
        // plan (A4), so a worker that ran early would not see incomplete
        // state; registering only once every worker is materialized still
        // keeps a failed materialization from leaving running siblings.
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            dataflow.check = crate::progress::check::oracle::<T>(dataflow_id, num_workers);
        }
        traced! {
            dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
        }
        let mut prepared = Vec::with_capacity(num_workers);
        let mut spawned_count = 0usize;

        // Capture a single timeline start time shared by all workers so that
        // activation event offsets (start_us) are comparable across workers.
        let timeline_start = if metrics_config.activation_timeline {
            Some(std::time::Instant::now())
        } else {
            None
        };

        for worker_idx in 0..num_workers {
            for (edge_idx, factory) in std::mem::take(&mut worker_exchange_factories[worker_idx]) {
                let pos = dataflow
                    .channel_factories
                    .iter()
                    .position(|(idx, _)| *idx == edge_idx)
                    .ok_or_else(|| {
                        Error::Runtime(RuntimeError::InvalidConfig(format!(
                            "exchange edge {edge_idx} not found in channel factories"
                        )))
                    })?;
                dataflow.channel_factories[pos].1 = factory;
            }

            let ctx = WorkerContext::new(worker_idx, num_workers)?;
            let pc = if !progress_channels.is_empty() {
                // Take this worker's progress channels (replace with empty placeholder).
                Some(std::mem::replace(
                    &mut progress_channels[worker_idx],
                    WorkerProgressChannels {
                        senders: Vec::new(),
                        receivers: Vec::new(),
                    },
                ))
            } else {
                None
            };
            let wh = wake_handles[worker_idx].clone();
            let ctrl = control_pairs[worker_idx].take();
            match self.prepare_worker(
                &mut dataflow,
                &plan,
                mode,
                ctx,
                pc,
                Some(wh),
                dataflow_cancel.clone(),
                ctrl,
                timeline_start,
            ) {
                Ok(worker) => {
                    prepared.push(worker);
                    spawned_count += 1;
                }
                Err(e) => {
                    // Cancel and drop already-prepared workers (they haven't
                    // been registered, so just cancel their tokens).
                    for (w, _, _) in &prepared {
                        w.cancel
                            .cancel_with_reason(CancellationReason::WorkerFailed {
                                detail: format!("sibling worker {spawned_count} failed to spawn"),
                            });
                    }
                    return Err(Error::Runtime(RuntimeError::SpawnFailed {
                        context: format!("failed to spawn worker {spawned_count}"),
                        source: Some(std::io::Error::other(e.to_string())),
                    }));
                }
            }
        }

        // Phase 6: Register all workers now that every one is materialized.
        //
        // Track each worker as an active dataflow for wait_idle()/shutdown_async().
        // All workers are counted before any is registered.
        let finished = self.track_completion(prepared.iter_mut().map(|(_, _, n)| n));
        let mut workers = Vec::with_capacity(num_workers);
        for (spawned, executor, notifier) in prepared {
            self.registry
                .register(executor, notifier, dataflow_id, priority);
            workers.push(spawned);
        }

        let multi = MultiSpawnedDataflow {
            name: name.to_string(),
            num_workers,
            workers,
            _dataflow_cancel: dataflow_cancel.clone(),
            _phantom: PhantomData,
        };

        // If an external cancellation token was provided, bridge it to all
        // workers until the dataflow finishes.
        let cancel = if let Some(ref dc) = multi._dataflow_cancel {
            dc.clone()
        } else {
            multi.workers[0].cancel.clone()
        };
        self.bridge_external_cancel(external_cancel, cancel, finished);

        Ok(multi)
    }

    /// Spawn a multi-node cluster dataflow.
    ///
    /// Each physical node in the cluster calls this method independently with
    /// the same topology, dataflow ID, and build closure. Only workers assigned
    /// to `local_node_id` are created on this node; remote workers are
    /// communicated with via the transport specified in `transport_config`.
    ///
    /// # Protocol
    ///
    /// 1. Build local workers from the closure
    /// 2. Validate graph topology consistency
    /// 3. Create/register transport (dedicated or shared)
    /// 4. Handshake: exchange graph fingerprints with all peers
    /// 5. Wire exchange channels (network for cross-node, local for same-node)
    /// 6. Wire progress channels (network + local)
    /// 7. Materialize all local workers
    /// 8. Ready barrier: wait for all peers to finish materialization
    /// 9. Register workers for execution
    ///
    /// # Arguments
    ///
    /// - `name`: Human-readable name for this dataflow.
    /// - `topology`: Cluster topology (must be identical on all nodes).
    /// - `local_node_id`: This node's ID in the topology.
    /// - `dataflow_id`: Unique dataflow ID (must be the same on all nodes).
    /// - `transport_config`: Transport mode — dedicated connections or shared pool.
    /// - `handshake_timeout`: Timeout for handshake and ready barrier.
    /// - `build`: Closure that builds the dataflow graph (called once per local worker).
    /// - `runtime_handle`: Tokio runtime handle for async bridge tasks.
    ///
    /// # Errors
    ///
    /// - `local_node_id` not found in topology
    /// - Connections/peer_managers don't match expected remote peers
    /// - Build closure fails
    /// - Graph fingerprint mismatch with any peer
    /// - Handshake or ready barrier timeout
    ///
    /// This synchronous wrapper blocks on async transport setup, handshake, and
    /// ready barrier work. Async callers should use
    /// [`spawn_cluster_async`](Self::spawn_cluster_async) instead.
    #[cfg(feature = "transport")]
    #[allow(clippy::too_many_arguments)]
    pub fn spawn_cluster<T, F, R, W>(
        &self,
        name: &str,
        topology: crate::execute::ClusterTopology,
        local_node_id: &str,
        dataflow_id: crate::dataflow::id::DataflowId,
        transport_config: crate::communication::cluster_transport::ClusterSpawnTransport<R, W>,
        handshake_timeout: std::time::Duration,
        build: F,
        runtime_handle: &tokio::runtime::Handle,
        options: SpawnOptions,
    ) -> Result<ClusterSpawnedDataflow<T>>
    where
        T: Timestamp + crate::communication::codec::ExchangeData,
        F: Fn(&mut DataflowBuilder<T>) -> Result<()>,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        runtime_handle.block_on(self.spawn_cluster_async(
            name,
            topology,
            local_node_id,
            dataflow_id,
            transport_config,
            handshake_timeout,
            build,
            runtime_handle,
            options,
        ))
    }

    /// Spawn a multi-node cluster dataflow asynchronously.
    ///
    /// This async variant preserves the behavior of
    /// [`spawn_cluster`](Self::spawn_cluster), but awaits transport setup,
    /// handshake, and ready barrier work directly instead of calling
    /// [`tokio::runtime::Handle::block_on`].
    #[cfg(feature = "transport")]
    #[allow(clippy::too_many_arguments)]
    pub async fn spawn_cluster_async<T, F, R, W>(
        &self,
        name: &str,
        topology: crate::execute::ClusterTopology,
        local_node_id: &str,
        dataflow_id: crate::dataflow::id::DataflowId,
        transport_config: crate::communication::cluster_transport::ClusterSpawnTransport<R, W>,
        handshake_timeout: std::time::Duration,
        build: F,
        runtime_handle: &tokio::runtime::Handle,
        options: SpawnOptions,
    ) -> Result<ClusterSpawnedDataflow<T>>
    where
        T: Timestamp + crate::communication::codec::ExchangeData,
        F: Fn(&mut DataflowBuilder<T>) -> Result<()>,
        R: tokio::io::AsyncRead + Unpin + Send + 'static,
        W: tokio::io::AsyncWrite + Unpin + Send + 'static,
    {
        use crate::communication::cluster_transport::{ClusterSpawnTransport, ClusterTransport};
        use crate::communication::control_protocol::{
            graph_fingerprint, perform_handshake, perform_handshake_with_transport,
            perform_ready_barrier, perform_ready_barrier_with_transport, spawn_control_dispatcher,
        };
        use crate::communication::peer_link::{
            InboundBridges, LifecycleEvent, LinkEvent, report_link_event, spawn_peer_outbox,
        };
        use crate::communication::transport_session::{
            CONTROL_CHANNEL_ID, ChannelRegistration, TransportSession,
        };
        use crate::dataflow::channels::exchange_channel::NetworkMaterializerParams;
        use crate::dataflow::channels::network::NetworkEdgeMaterializer;
        use crate::progress::network_progress::{
            DEFAULT_MAX_BATCH_SIZE, create_network_progress_channels, progress_channel_id,
        };
        use cluster_lifecycle::{ClusterLifecycle, Coordinator, LifecycleMachine, teardown_signal};

        // Tells the peers if this spawn fails (or this future is dropped)
        // before the lifecycle coordinator takes over. In Shared mode it is
        // armed only once the spawn holds its id (below).
        let registration_token = crate::communication::shared_transport::new_registration_token();
        let mut abort_guard = SpawnAbortGuard {
            // Dedicated: dropping the connections closes them, which peers
            // notice.
            target: SpawnAbortTarget::Nobody,
            managers: match &transport_config {
                ClusterSpawnTransport::Shared { peer_managers, .. } => {
                    Some(Arc::clone(peer_managers))
                }
                ClusterSpawnTransport::Dedicated { .. } => None,
            },
            claim_token: None,
            dataflow_id,
            local_node_id: local_node_id.to_string(),
            timeout: handshake_timeout,
            runtime_handle: runtime_handle.clone(),
            reason: None,
        };
        // A DataflowId identifies one run. Claim it with every peer manager,
        // in peer order, before anything else can fail. If another run holds
        // it (registered, claimed, or already ran there), refuse the spawn:
        // drop this spawn's own claims and send nothing, since under that id
        // a Cancel would reach the other run. Holding every claim, the spawn
        // owns the id: from here on a failure tells every peer.
        if let ClusterSpawnTransport::Shared { peer_managers, .. } = &transport_config {
            let mut peers: Vec<&String> = peer_managers.keys().collect();
            peers.sort();
            for peer in peers {
                if let Err(error) = peer_managers[peer].claim(dataflow_id, registration_token) {
                    abort_guard.refuse(registration_token);
                    return Err(Error::Communication(error.into()));
                }
            }
            abort_guard.claim_token = Some(registration_token);
            abort_guard.target = SpawnAbortTarget::Managers(Arc::clone(peer_managers));
        }
        // `nodes` is public, so the topology may not have gone through
        // `multi_node`: reject duplicate node ids (which would create phantom
        // workers) and zero-worker nodes before anything indexes into them.
        topology.validate().map_err(|e| abort_guard.fail(e))?;
        let transport_capacity = match &transport_config {
            ClusterSpawnTransport::Dedicated { capacity, .. }
            | ClusterSpawnTransport::Shared { capacity, .. } => *capacity,
        };
        if transport_capacity == 0 {
            return Err(abort_guard.fail(Error::Runtime(RuntimeError::InvalidConfig(
                "cluster transport capacity must be at least 1".into(),
            ))));
        }

        let total_workers = topology.total_workers();
        let (local_start, local_end) = topology.worker_range(local_node_id).ok_or_else(|| {
            Error::Topology(TopologyError::NodeNotFound {
                node_id: local_node_id.to_string(),
            })
        })?;
        let num_local = local_end - local_start;

        // A blocking wait from a multi-thread runtime's worker must hand that
        // worker's work to another thread, and tokio cannot tell such a
        // worker apart from other threads; learn how the threads of the
        // transport runtime and of the runtime calling this are named (see
        // `ClusterCompletion::wait`). Done first, so that dropping this future
        // here leaves nothing behind.
        let mut runtime_thread_names = Vec::new();
        let calling_runtime = tokio::runtime::Handle::try_current().ok();
        for runtime in std::iter::once(runtime_handle.clone()).chain(calling_runtime) {
            if runtime.runtime_flavor() != tokio::runtime::RuntimeFlavor::MultiThread {
                continue;
            }
            let name = runtime.spawn(async { std::thread::current().name().map(str::to_owned) });
            if let Ok(Ok(Some(name))) = tokio::time::timeout(handshake_timeout, name).await {
                runtime_thread_names.push(name);
            }
        }

        // Phase 1: Build local workers from the closure.
        let metrics_config = options.metrics_config.clone();
        let mut dataflows = Vec::with_capacity(num_local);
        for worker_idx in local_start..local_end {
            let mut builder = DataflowBuilder::new(format!("{name}/worker-{worker_idx}"));
            build(&mut builder).map_err(|e| abort_guard.fail(e))?;
            let mut df = builder.build().map_err(|e| abort_guard.fail(e))?;
            df.collect_metrics = metrics_config.operator_summary;
            df.channel_counters = metrics_config.channel_counters;
            df.activation_timeline = metrics_config.activation_timeline;
            df.frontier_timeline = metrics_config.frontier_timeline;
            df.transfer_timeline = metrics_config.transfer_timeline;
            df.min_activation_duration = metrics_config.min_activation_duration;
            df.max_timeline_events = metrics_config.max_timeline_events;
            df.drain_timeout = options.drain_timeout;
            dataflows.push(df);
        }

        // Phase 2: Validate topologies match across local workers.
        if num_local > 1 {
            validate_multi_worker_topologies(&dataflows).map_err(|e| abort_guard.fail(e))?;
        }
        validate_stage_parallelism(&dataflows[0], total_workers)
            .map_err(|e| abort_guard.fail(e))?;
        // Clusters run every stage on every worker. The plan's digest joins
        // the fingerprint, so nodes that would seed different multiplicities
        // fail the handshake.
        let plan = PhysicalPlan::new(
            &dataflows[0].graph,
            &dataflows[0].stages,
            Parallelism::Uniform(total_workers),
        )
        .map_err(|e| abort_guard.fail(e))?;

        // Phase 3: Compute fingerprint and create transport.
        let exchange_indices = dataflows[0].exchange_edge_indices();
        if exchange_indices.len() != dataflows[0].exchange_network_creators.len() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "dataflow has {} exchange edges but {} network exchange creators",
                exchange_indices.len(),
                dataflows[0].exchange_network_creators.len()
            ))));
        }
        let fingerprint = graph_fingerprint(&dataflows[0], &topology, plan.digest());

        // Fail fast, before allocating per-worker-pair state, if this cluster's
        // channel ids do not fit their namespaces (the largest ids are those of
        // the last worker pair on the last exchange edge).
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

        // Create transport and extract receivers based on transport mode.
        // After this block: `transport`, `receivers`, `control_receivers` are set.
        // For dedicated mode, `dedicated_session` holds the raw session for handshake/barrier.
        let transport: Arc<ClusterTransport>;
        let mut receivers: std::collections::HashMap<
            String,
            std::collections::HashMap<u64, tokio::sync::mpsc::Receiver<Vec<u8>>>,
        >;
        let mut control_receivers: std::collections::HashMap<
            String,
            tokio::sync::mpsc::Receiver<Vec<u8>>,
        > = std::collections::HashMap::new();
        let dedicated_session: Option<Arc<TransportSession>>;
        // Shared mode: the token of this spawn's registrations.
        let mut shared_registration = None;
        // Shared peer managers Arc (keeps managers alive for the dataflow lifetime).
        let shared_managers_arc: Option<
            Arc<
                std::collections::HashMap<
                    String,
                    crate::communication::shared_transport::SharedPeerManager,
                >,
            >,
        >;
        let mut shared_registration_cleanup = None;
        // Per-peer connection events (EOF, read/write failures, rejected frames).
        let peer_io_events;

        match transport_config {
            ClusterSpawnTransport::Dedicated {
                connections,
                capacity,
            } => {
                // Validate connections match topology.
                {
                    let mut expected_peers: std::collections::HashSet<&str> = topology
                        .nodes
                        .iter()
                        .map(|n| n.node_id.as_str())
                        .filter(|id| *id != local_node_id)
                        .collect();
                    for conn in &connections {
                        if conn.node_id == local_node_id {
                            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                                "connection to self ('{local_node_id}') is not allowed"
                            ))));
                        }
                        if !expected_peers.remove(conn.node_id.as_str()) {
                            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                                "unexpected or duplicate connection to peer '{}'",
                                conn.node_id
                            ))));
                        }
                    }
                    if !expected_peers.is_empty() {
                        let missing: Vec<_> = expected_peers.into_iter().collect();
                        return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                            "missing connections to peers: {:?}",
                            missing
                        ))));
                    }
                }

                // Build channel registrations.
                let mut data_regs = Vec::new();
                for (edge_order, &_edge_idx) in exchange_indices.iter().enumerate() {
                    for node in &topology.nodes {
                        if node.node_id == local_node_id {
                            continue;
                        }
                        let peer_id = &node.node_id;
                        let (peer_start, peer_end) =
                            topology.worker_range(peer_id).ok_or_else(|| {
                                Error::Topology(TopologyError::NodeNotFound {
                                    node_id: peer_id.clone(),
                                })
                            })?;
                        for src in peer_start..peer_end {
                            for dst in local_start..local_end {
                                let channel_id = NetworkEdgeMaterializer::<T, u8>::channel_id(
                                    edge_order,
                                    src,
                                    dst,
                                    total_workers,
                                )?;
                                data_regs.push(ChannelRegistration {
                                    peer_node_id: peer_id.clone(),
                                    channel_id,
                                });
                            }
                        }
                    }
                }

                let mut progress_regs = Vec::new();
                for node in &topology.nodes {
                    if node.node_id == local_node_id {
                        continue;
                    }
                    let peer_id = &node.node_id;
                    let (peer_start, peer_end) =
                        topology.worker_range(peer_id).ok_or_else(|| {
                            Error::Topology(TopologyError::NodeNotFound {
                                node_id: peer_id.clone(),
                            })
                        })?;
                    for src in peer_start..peer_end {
                        for dst in local_start..local_end {
                            let ch_id = progress_channel_id(src, dst, total_workers)?;
                            progress_regs.push(ChannelRegistration {
                                peer_node_id: peer_id.clone(),
                                channel_id: ch_id,
                            });
                        }
                    }
                }

                let (session, mut raw_receivers) = TransportSession::new(
                    dataflow_id,
                    connections,
                    &data_regs,
                    &progress_regs,
                    capacity,
                    runtime_handle,
                )
                .map_err(crate::error::CommunicationError::from)?;
                peer_io_events = session.take_io_events();
                let session = Arc::new(session);
                transport = Arc::new(ClusterTransport::Dedicated(Arc::clone(&session)));

                // Extract control receivers.
                for (peer_id, peer_map) in raw_receivers.iter_mut() {
                    if let Some(rx) = peer_map.remove(&CONTROL_CHANNEL_ID) {
                        control_receivers.insert(peer_id.clone(), rx);
                    }
                }
                receivers = raw_receivers;
                dedicated_session = Some(session);
                shared_managers_arc = None;
            }

            ClusterSpawnTransport::Shared {
                peer_managers,
                capacity,
            } => {
                // Validate peer_managers match topology.
                {
                    let mut expected_peers: std::collections::HashSet<&str> = topology
                        .nodes
                        .iter()
                        .map(|n| n.node_id.as_str())
                        .filter(|id| *id != local_node_id)
                        .collect();
                    for peer_id in peer_managers.keys() {
                        if !expected_peers.remove(peer_id.as_str()) {
                            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                                "unexpected peer_manager for '{peer_id}' not in topology"
                            ))));
                        }
                    }
                    if !expected_peers.is_empty() {
                        return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                            "missing peer_managers for: {:?}",
                            expected_peers
                        ))));
                    }
                }

                // Compute channel IDs to register.
                let mut all_channel_ids: Vec<u64> = Vec::new();
                for (edge_order, &_edge_idx) in exchange_indices.iter().enumerate() {
                    for node in &topology.nodes {
                        if node.node_id == local_node_id {
                            continue;
                        }
                        let (peer_start, peer_end) =
                            topology.worker_range(&node.node_id).ok_or_else(|| {
                                Error::Topology(TopologyError::NodeNotFound {
                                    node_id: node.node_id.clone(),
                                })
                            })?;
                        for src in peer_start..peer_end {
                            for dst in local_start..local_end {
                                let ch_id = NetworkEdgeMaterializer::<T, u8>::channel_id(
                                    edge_order,
                                    src,
                                    dst,
                                    total_workers,
                                )?;
                                all_channel_ids.push(ch_id);
                            }
                        }
                    }
                }
                for node in &topology.nodes {
                    if node.node_id == local_node_id {
                        continue;
                    }
                    let (peer_start, peer_end) =
                        topology.worker_range(&node.node_id).ok_or_else(|| {
                            Error::Topology(TopologyError::NodeNotFound {
                                node_id: node.node_id.clone(),
                            })
                        })?;
                    for src in peer_start..peer_end {
                        for dst in local_start..local_end {
                            let ch_id = progress_channel_id(src, dst, total_workers)?;
                            all_channel_ids.push(ch_id);
                        }
                    }
                }

                // Register with SharedPeerManagers, establishing missing pooled
                // connections first, within the handshake timeout. Each
                // registration takes over this spawn's claim on the id. The
                // cleanup guard unregisters this spawn's registrations (and
                // only those: they carry its token) if this future is dropped
                // mid-registration or spawn fails later; the abort guard
                // retires the claims that were not registered.
                shared_registration_cleanup = Some(SharedRegistrationCleanup::new(
                    dataflow_id,
                    registration_token,
                    Arc::clone(&peer_managers),
                    runtime_handle,
                    handshake_timeout,
                ));
                let registered = tokio::time::timeout(
                    handshake_timeout,
                    crate::communication::shared_transport::SharedTransportSession::with_token(
                        dataflow_id,
                        registration_token,
                        &peer_managers,
                        &all_channel_ids,
                        capacity,
                    ),
                )
                .await;
                let mut session = match registered {
                    Ok(Ok(session)) => session,
                    Ok(Err(refused)) => {
                        if refused.id_unavailable {
                            // Another run holds the id (not expected while
                            // this spawn holds its claims): send nothing.
                            abort_guard.refuse(registration_token);
                        }
                        return Err(Error::Communication(refused.error.into()));
                    }
                    Err(_) => {
                        return Err(Error::Communication(
                            crate::communication::transport::TransportError::Io(
                                std::io::Error::new(
                                    std::io::ErrorKind::TimedOut,
                                    format!(
                                        "connecting to the peers took longer than the \
                                         handshake timeout ({handshake_timeout:?})"
                                    ),
                                ),
                            )
                            .into(),
                        ));
                    }
                };

                let mut raw_receivers = session.take_receivers().ok_or_else(|| {
                    Error::Runtime(RuntimeError::AlreadyConsumed {
                        resource: "receivers".into(),
                    })
                })?;
                peer_io_events = session.take_io_events();

                transport = Arc::new(ClusterTransport::Shared {
                    session: Arc::new(session),
                });
                // Extract control receivers.
                for (peer_id, peer_map) in raw_receivers.iter_mut() {
                    if let Some(rx) = peer_map.remove(&CONTROL_CHANNEL_ID) {
                        control_receivers.insert(peer_id.clone(), rx);
                    }
                }
                receivers = raw_receivers;
                dedicated_session = None;
                shared_registration = Some(registration_token);
                shared_managers_arc = Some(peer_managers);
            }
        }

        // Phase 4: Handshake — exchange fingerprints with all peers.
        abort_guard.target = SpawnAbortTarget::Transport(Arc::clone(&transport));
        if let Some(ref session) = dedicated_session {
            perform_handshake(
                session,
                &mut control_receivers,
                local_node_id,
                fingerprint,
                dataflow_id,
                handshake_timeout,
            )
            .await
            .map_err(|e| abort_guard.fail(Error::Runtime(RuntimeError::Handshake(e))))?;
        } else {
            perform_handshake_with_transport(
                &transport,
                &mut control_receivers,
                local_node_id,
                fingerprint,
                dataflow_id,
                handshake_timeout,
            )
            .await
            .map_err(|e| abort_guard.fail(Error::Runtime(RuntimeError::Handshake(e))))?;
        }

        // Phase 4.5: Per-peer ordered outbound lanes and the lifecycle event
        // channel. Progress deltas, close sentinels and the end-of-stream
        // markers all travel through these lanes (see cluster_lifecycle).
        let (events_tx, events_rx) = tokio::sync::mpsc::unbounded_channel::<LifecycleEvent>();
        let inbound_bridges = InboundBridges::default();
        let mut outboxes = std::collections::HashMap::new();
        let mut forwarders = std::collections::HashMap::new();
        for peer_id in transport.peer_node_ids() {
            let payload_sender = transport.progress_sender(&peer_id).ok_or_else(|| {
                Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "missing payload sender for peer {peer_id}"
                )))
            })?;
            let (outbox, forwarder) =
                spawn_peer_outbox(&peer_id, payload_sender, events_tx.clone(), runtime_handle);
            traced! {
                outbox.link().attach_trace(crate::progress::trace::bridge(
                    dataflow_id,
                    local_node_id,
                    &peer_id,
                    total_workers,
                ));
            }
            outboxes.insert(peer_id.clone(), outbox);
            forwarders.insert(peer_id, forwarder);
        }

        // Phase 5: Wire exchange channels using network-backed factories.
        // Create wake handles BEFORE exchange wiring so bridge tasks can use them.
        // Wake handles for ALL workers (remote ones are placeholders for API compat).
        let wake_handles: Vec<WakeHandle> = (0..total_workers).map(|_| WakeHandle::new()).collect();
        // Set when a local worker completes successfully, before its executor
        // (and its network pushes) are dropped: only then do dropped pushes
        // close their channels cleanly (see `NetworkPush`).
        let worker_completed: Vec<Arc<std::sync::atomic::AtomicBool>> = (0..total_workers)
            .map(|_| Arc::new(std::sync::atomic::AtomicBool::new(false)))
            .collect();

        // Take network creators from worker 0 (all workers have identical topology).
        let network_creators = std::mem::take(&mut dataflows[0].exchange_network_creators);
        let mut all_channel_collectors: Vec<
            std::sync::Arc<crate::metrics::ChannelMetricsCollector>,
        > = Vec::new();

        for (edge_order, (edge_idx, edge_capacity, creator)) in
            network_creators.into_iter().enumerate()
        {
            traced! {
                crate::progress::trace::describe_exchanges(dataflow_id, [(edge_order, edge_idx)]);
            }
            // Extract receivers for this specific exchange edge from the shared map.
            let mut edge_receivers: std::collections::HashMap<
                String,
                std::collections::HashMap<u64, tokio::sync::mpsc::Receiver<Vec<u8>>>,
            > = std::collections::HashMap::new();
            for node in &topology.nodes {
                if node.node_id == local_node_id {
                    continue;
                }
                let peer_id = &node.node_id;
                let (peer_start, peer_end) = topology.worker_range(peer_id).ok_or_else(|| {
                    Error::Topology(TopologyError::NodeNotFound {
                        node_id: peer_id.clone(),
                    })
                })?;
                let mut extracted = std::collections::HashMap::new();
                if let Some(peer_map) = receivers.get_mut(peer_id) {
                    for src in peer_start..peer_end {
                        for dst in local_start..local_end {
                            let channel_id = NetworkEdgeMaterializer::<T, u8>::channel_id(
                                edge_order,
                                src,
                                dst,
                                total_workers,
                            )?;
                            if let Some(rx) = peer_map.remove(&channel_id) {
                                extracted.insert(channel_id, rx);
                            }
                        }
                    }
                }
                if !extracted.is_empty() {
                    edge_receivers.insert(peer_id.clone(), extracted);
                }
            }

            let ch_metrics = if metrics_config.channel_counters {
                let c = std::sync::Arc::new(crate::metrics::ChannelMetricsCollector::new(
                    edge_idx,
                    format!("network_exchange[{edge_idx}]"),
                ));
                all_channel_collectors.push(std::sync::Arc::clone(&c));
                Some(c)
            } else {
                None
            };

            let params = NetworkMaterializerParams {
                dataflow_id,
                topology: topology.clone(),
                local_node_id: local_node_id.to_string(),
                transport: Some(Arc::clone(&transport)),
                checked: None,
                receivers: edge_receivers,
                capacity: edge_capacity,
                num_workers: total_workers,
                edge_index: edge_order,
                wake_handles: wake_handles.clone(),
                runtime_handle: runtime_handle.clone(),
                channel_metrics: ch_metrics,
                peer_outboxes: outboxes.clone(),
                inbound_bridges: Some(inbound_bridges.clone()),
                worker_completed: worker_completed.clone(),
            };
            let all_factories = creator.create(params)?;

            if all_factories.len() != total_workers {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "network exchange factory for edge {edge_idx} produced {} factories, expected {total_workers}",
                    all_factories.len()
                ))));
            }

            // Install only local workers' factories.
            for (local_idx, factory) in all_factories
                .into_iter()
                .skip(local_start)
                .take(num_local)
                .enumerate()
            {
                let pos = dataflows[local_idx]
                    .channel_factories
                    .iter()
                    .position(|(idx, _)| *idx == edge_idx)
                    .ok_or_else(|| {
                        Error::Runtime(RuntimeError::InvalidConfig(format!(
                            "exchange edge {edge_idx} not found in worker {}'s channel factories",
                            local_start + local_idx
                        )))
                    })?;
                dataflows[local_idx].channel_factories[pos].1 = factory;
            }
        }

        // Drain unused exchange_creators from all workers.
        for df in dataflows.iter_mut() {
            df.exchange_creators.clear();
            df.exchange_network_creators.clear();
        }
        // Store channel metrics collectors on all worker dataflows so they
        // can be registered in each worker's DataflowMetrics.
        if !all_channel_collectors.is_empty() {
            for df in dataflows.iter_mut() {
                df.channel_metrics_collectors = all_channel_collectors.clone();
            }
        }

        // Phase 6: Create progress channels (wake handles already created in Phase 5).

        // Create local progress channels between local workers.
        let all_local_progress = create_progress_channels::<T>(total_workers, &wake_handles)?;

        // Extract only local workers' progress channels.
        let local_progress: Vec<_> = all_local_progress
            .into_iter()
            .skip(local_start)
            .take(num_local)
            .collect();

        // Compute remote peer info for network progress.
        let remote_peers: Vec<(String, usize, usize)> = topology
            .nodes
            .iter()
            .filter(|n| n.node_id != local_node_id)
            .map(|n| {
                let (s, e) = topology.worker_range(&n.node_id).ok_or_else(|| {
                    Error::Runtime(RuntimeError::InvalidConfig(format!(
                        "topology missing worker range for node {:?}",
                        n.node_id
                    )))
                })?;
                Ok((n.node_id.clone(), s, e))
            })
            .collect::<Result<_>>()?;

        // Create a dataflow-level cancel token for local workers. When any local
        // worker fails, this cascades cancellation to all siblings.
        let dataflow_cancel = Some(self.cancel.child_token());
        // Stops the network bridges and the control dispatcher at teardown.
        let bridge_cancel = tokio_util::sync::CancellationToken::new();

        // Forward connection events (both modes) to the lifecycle
        // coordinator, which ignores them on retired links (see
        // cluster_lifecycle).
        if let Some(io_events) = peer_io_events {
            use crate::communication::peer_link::LinkFailure;
            use crate::communication::transport::TransportError;
            use crate::communication::transport_session::PeerIoEvent;
            for (peer_id, mut io_rx) in io_events {
                let events = events_tx.clone();
                runtime_handle.spawn(async move {
                    while let Some(notice) = io_rx.recv().await {
                        let (io_event, delivered) = notice.into_parts();
                        let event = match io_event {
                            PeerIoEvent::Closed => {
                                LinkEvent::ConnectionFailed(TransportError::ConnectionClosed)
                            }
                            PeerIoEvent::ReadFailed(e) => LinkEvent::ConnectionFailed(e),
                            // The frame being written and everything queued
                            // behind it are lost: the peer may need them.
                            PeerIoEvent::WriteFailed(e) => {
                                #[cfg(feature = "tracing")]
                                tracing::warn!(peer = %peer_id, error = %e, "writing to the peer failed");
                                #[cfg(not(feature = "tracing"))]
                                let _ = e;
                                LinkEvent::OutboundFailed(LinkFailure::SendFailed)
                            }
                            PeerIoEvent::FrameRejected(e) => {
                                LinkEvent::OutboundFailed(LinkFailure::Transport(e))
                            }
                        };
                        report_link_event(&events, &peer_id, event);
                        // Only now may the peer's channels close (see
                        // `PeerIoNotice`): the coordinator learns why the
                        // connection ended before it sees them close.
                        drop(delivered);
                    }
                });
            }
            match &*transport {
                ClusterTransport::Dedicated(session) => session.hold_channels_for_io_events(),
                ClusterTransport::Shared { session } => session.hold_channels_for_io_events(),
            }
        }
        // Create control broadcast for local workers (error propagation + control signals).
        let local_wake_handles: Vec<WakeHandle> = (local_start..local_end)
            .map(|i| wake_handles[i].clone())
            .collect();
        let mut control_pairs: Vec<Option<(ControlSender, ControlReceiver)>> = if num_local > 1 {
            // SAFETY: dataflow_cancel is unconditionally set for cluster dataflows
            let df_cancel = dataflow_cancel
                .as_ref()
                .expect("dataflow_cancel always set for cluster dataflows")
                .clone();
            let (senders, receivers) =
                ControlBroadcast::new(num_local, &local_wake_handles, df_cancel)?;
            senders
                .into_iter()
                .zip(receivers)
                .map(|(s, r)| Some((s, r)))
                .collect()
        } else {
            vec![None]
        };

        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let progress_batch_cap = dataflows
            .first()
            .and_then(|df| df.check_progress_batch_cap)
            .unwrap_or(DEFAULT_MAX_BATCH_SIZE);
        #[cfg(not(any(debug_assertions, feature = "progress-check")))]
        let progress_batch_cap = DEFAULT_MAX_BATCH_SIZE;
        let (progress_channels, progress_handles) = create_network_progress_channels::<T>(
            local_progress,
            &outboxes,
            receivers,
            dataflow_id,
            (local_start, local_end),
            &remote_peers,
            total_workers,
            &wake_handles,
            bridge_cancel.clone(),
            events_tx.clone(),
            progress_batch_cap,
            runtime_handle,
            crate::progress::network_progress::ProgressCodecs::new(
                dataflows
                    .first()
                    .map(|df| df.progress_codec_makers.as_slice())
                    .unwrap_or_default(),
            ),
        )
        .map_err(Error::Communication)?;

        // Phase 7: Materialize all local workers (without registering).
        let mut worker_nodes = vec![String::new(); total_workers];
        for node in &topology.nodes {
            if let Some((start, end)) = topology.worker_range(&node.node_id) {
                for name in worker_nodes.iter_mut().take(end).skip(start) {
                    *name = node.node_id.clone();
                }
            }
        }
        let mode: ChannelMode = options.io_mode.into();
        let dataflow_priority = options.priority;
        let mut prepared = Vec::with_capacity(num_local);
        let mut source_pumps = Vec::with_capacity(num_local);
        let mut progress_channels_iter = progress_channels.into_iter();

        // Capture a single timeline start time shared by all local workers
        // so activation event offsets are comparable across workers.
        let timeline_start = if metrics_config.activation_timeline
            || metrics_config.frontier_timeline
            || metrics_config.transfer_timeline
        {
            Some(std::time::Instant::now())
        } else {
            None
        };

        for (local_idx, dataflow) in dataflows.iter_mut().enumerate() {
            let global_idx = local_start + local_idx;
            let ctx = WorkerContext::new(global_idx, total_workers)?;
            // All nodes of the cluster in this process share one oracle.
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            {
                dataflow.check = crate::progress::check::oracle::<T>(dataflow_id, total_workers);
            }
            traced! {
                dataflow.trace_site = Some((dataflow_id, local_node_id.to_string()));
            }
            let pc = progress_channels_iter.next().map(Some).unwrap_or(None);
            let wh = wake_handles[global_idx].clone();
            let ctrl = control_pairs[local_idx].take();
            // Async sources start only after the ready barrier (Phase 9).
            match self.prepare_worker_deferred(
                dataflow,
                &plan,
                mode,
                ctx,
                WorkerProgress::Legacy(pc),
                Some(wh),
                dataflow_cancel.clone(),
                ctrl,
                timeline_start,
            ) {
                Ok((spawned, mut executor, notifier, pumps)) => {
                    // A stopped peer is reported by its node's id.
                    executor.as_mut().set_peer_names(worker_nodes.clone());
                    prepared.push((spawned, executor, notifier));
                    source_pumps.push(pumps);
                }
                Err(e) => {
                    for (w, _, _) in &prepared {
                        w.cancel
                            .cancel_with_reason(CancellationReason::WorkerFailed {
                                detail: format!("cluster worker {global_idx} failed to spawn"),
                            });
                    }
                    return Err(abort_guard.fail(Error::Runtime(RuntimeError::SpawnFailed {
                        context: format!("failed to spawn cluster worker {global_idx}"),
                        source: Some(std::io::Error::other(e.to_string())),
                    })));
                }
            }
        }

        // Phase 8: Ready barrier — wait for all peers to finish materialization.
        if let Some(ref session) = dedicated_session {
            perform_ready_barrier(
                session,
                &mut control_receivers,
                local_node_id,
                dataflow_id,
                handshake_timeout,
            )
            .await
            .map_err(|e| abort_guard.fail(Error::Runtime(RuntimeError::Handshake(e))))?;
        } else {
            perform_ready_barrier_with_transport(
                &transport,
                &mut control_receivers,
                local_node_id,
                dataflow_id,
                handshake_timeout,
            )
            .await
            .map_err(|e| abort_guard.fail(Error::Runtime(RuntimeError::Handshake(e))))?;
        }

        // Phase 8.5: Keep listening on the control channels for peer
        // cancellation and end-of-stream acknowledgements. Local cancellation
        // is broadcast by the lifecycle coordinator (Phase 11).
        let dispatcher = spawn_control_dispatcher(
            std::mem::take(&mut control_receivers),
            dataflow_cancel
                .as_ref()
                .expect("dataflow_cancel always set for cluster dataflows")
                .clone(),
            bridge_cancel.clone(),
            events_tx.clone(),
            runtime_handle,
        );

        // Phase 9: Register all workers for execution.
        // Track each worker as an active dataflow for wait_idle()/shutdown_async();
        // all workers are counted before any is registered. Each worker also
        // reports its outcome to the lifecycle coordinator; its executor (with
        // every network push and progress sender) is dropped before that report.
        let finished = self.track_completion(prepared.iter_mut().map(|(_, _, n)| n));
        let mut workers = Vec::with_capacity(num_local);
        for (local_idx, (spawned, executor, mut notifier)) in prepared.into_iter().enumerate() {
            let worker = local_start + local_idx;
            let events = events_tx.clone();
            #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
            let recorder = executor.trace_recorder();
            notifier.set_result_observer(Box::new(move |success, failure| {
                traced! {
                    use crate::progress::trace::{Ev, Kind};
                    if let Some(recorder) = &recorder {
                        recorder.record(Ev::new(Kind::Reported).a(usize::from(success)));
                    }
                }
                let _ = events.send(LifecycleEvent::WorkerFinished { success, failure });
            }));
            let executor = MarkCompleted {
                inner: executor,
                flag: Arc::clone(&worker_completed[worker]),
            };
            self.registry
                .register(Box::pin(executor), notifier, dataflow_id, dataflow_priority);
            workers.push(spawned);
        }
        drop(events_tx);

        // Phase 10: Register in peer registry for peer-down notification.
        let remote_peer_ids: Vec<String> = topology
            .nodes
            .iter()
            .map(|n| n.node_id.clone())
            .filter(|id| id != local_node_id)
            .collect();
        let peer_reg_id = if !remote_peer_ids.is_empty() {
            let worker_tokens: Vec<CancellationToken> =
                workers.iter().map(|w| w.cancel.clone()).collect();
            let cancel_handle = ClusterCancelHandle {
                dataflow_cancel: dataflow_cancel
                    .as_ref()
                    .expect("dataflow_cancel always set for cluster dataflows")
                    .clone(),
                worker_tokens,
                bridge_cancel: bridge_cancel.clone(),
            };
            Some(
                self.peer_registry
                    .register(&remote_peer_ids, name, cancel_handle),
            )
        } else {
            None
        };

        // Phase 11: Spawn the lifecycle coordinator. It owns the transport,
        // bridges and registrations and releases them only after the clean
        // shutdown handshake (or a failure), independently of the join handle.
        let (teardown_notifier, teardown_waiter) = teardown_signal(runtime_handle.clone());
        {
            let peer_workers: std::collections::HashMap<String, (usize, usize)> = remote_peers
                .iter()
                .map(|(peer, start, end)| (peer.clone(), (*start, *end)))
                .collect();
            let machine = LifecycleMachine::new(
                num_local,
                remote_peers.iter().filter_map(|(peer, start, end)| {
                    outboxes.get(peer).map(|outbox| {
                        (
                            peer.clone(),
                            (end - start) * num_local,
                            Arc::clone(outbox.link()),
                        )
                    })
                }),
            );
            let lifecycle = ClusterLifecycle {
                coordinator: Coordinator::new(machine),
                events: events_rx,
                dataflow_id,
                dataflow_cancel: dataflow_cancel
                    .as_ref()
                    .expect("dataflow_cancel always set for cluster dataflows")
                    .clone(),
                bridge_cancel,
                local_workers: (local_start, local_end),
                peer_workers,
                total_workers,
                cancel_broadcast_timeout: handshake_timeout,
                outboxes,
                forwarders,
                inbound: inbound_bridges,
                progress_handles: Some(progress_handles),
                dispatcher: Some(dispatcher),
                peer_registry: Arc::clone(&self.peer_registry),
                peer_registration: peer_reg_id,
                shared_managers: shared_managers_arc,
                shared_registration,
                transport,
                #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
                loss_dumped: false,
                _teardown: teardown_notifier,
            };
            runtime_handle.spawn(lifecycle.run());
            if let Some(cleanup) = shared_registration_cleanup.as_mut() {
                cleanup.disarm();
            }
        }
        for name in &runtime_thread_names {
            teardown_waiter.remember_runtime_thread(name);
        }

        // The lifecycle coordinator now broadcasts any cancellation.
        abort_guard.disarm();

        // Async sources run user code; start them only now that every peer
        // passed the ready barrier.
        for pumps in source_pumps {
            if let Err(e) = pumps.start() {
                if let Some(cancel) = dataflow_cancel.as_ref() {
                    cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                        detail: format!("cluster async source could not start: {e}"),
                    });
                }
                return Err(e);
            }
        }

        // If an external cancellation token was provided, bridge it to all
        // cluster workers until the dataflow finishes.
        if options.cancellation_token.is_some() {
            let cancel = dataflow_cancel
                .as_ref()
                .expect("dataflow_cancel always set for cluster dataflows")
                .clone();
            self.bridge_external_cancel(options.cancellation_token, cancel, finished);
        }

        Ok(ClusterSpawnedDataflow {
            inner: Some(MultiSpawnedDataflow {
                name: name.to_string(),
                num_workers: num_local,
                workers,
                _dataflow_cancel: dataflow_cancel,
                _phantom: PhantomData,
            }),
            local_worker_range: (local_start, local_end),
            total_workers,
            teardown: Some(teardown_waiter),
        })
    }
}

impl Drop for RuntimeHandle {
    /// Cancel all running dataflows before the worker pool shuts down.
    ///
    /// Without this, `WorkerPool::drop()` would join worker threads that are
    /// still running executor loops, causing a deadlock. Cancelling the token
    /// first ensures executors observe cancellation and exit promptly.
    ///
    /// Once the pool's threads have stopped, any dataflow that has not
    /// finished (including one in a graceful drain) is torn down: its executor
    /// is dropped, closing its input and output channels, and its completion
    /// resolves to `Err(Cancelled { reason: Some(RuntimeShutdown) })`. Use
    /// [`shutdown_async`](Self::shutdown_async) first to let drains finish.
    ///
    /// **Note:** Cancellation is cooperative — executors check the token at the
    /// top of each sweep iteration. If an operator's `activate()` call blocks
    /// for a long time (e.g., heavy computation), the pool join will wait until
    /// that activation completes. Operators should avoid unbounded blocking in
    /// `activate()`.
    fn drop(&mut self) {
        self.cancel
            .cancel_with_reason(CancellationReason::RuntimeShutdown);
    }
}

// ---------------------------------------------------------------------------
// SimpleRuntime — lightweight single-thread runtime (test-utils only)
// ---------------------------------------------------------------------------

#[cfg(feature = "test-utils")]
/// A lightweight runtime that runs each dataflow on a dedicated background thread.
///
/// `SimpleRuntime` is the easiest way to execute a dataflow. It provides:
/// - **[`run()`](Self::run)** — run a pre-loaded dataflow to completion (blocking)
/// - **[`spawn()`](Self::spawn)** — launch a dataflow with channel-based I/O
///
/// For production workloads where multiple dataflows share a thread pool,
/// use [`RuntimeHandle`] instead.
///
/// # Example
///
/// ```ignore
/// let rt = SimpleRuntime::new();
///
/// // Build a logical dataflow
/// let builder = DataflowBuilder::<u64>::new("demo");
/// let input = builder.input::<i32>("numbers");
/// input.map("double", |_t, x| x * 2).output("results");
/// let dataflow = builder.build()?;
///
/// // Spawn on the runtime
/// let mut handle = rt.spawn(dataflow)?;
/// let sender = handle.take_input::<i32>("numbers")?;
/// sender.send(0, vec![1, 2, 3])?;
/// sender.close();
/// let results = handle.take_output::<i32>("results")?.collect_data();
/// handle.join()?;
/// ```
pub struct SimpleRuntime {
    cancel: CancellationToken,
}

#[cfg(feature = "test-utils")]
impl SimpleRuntime {
    /// Create a new simple runtime.
    pub fn new() -> Self {
        Self {
            cancel: CancellationToken::new(),
        }
    }

    /// Create a simple runtime with an existing cancellation token.
    pub fn with_cancel(cancel: CancellationToken) -> Self {
        Self { cancel }
    }

    /// Returns the cancellation token for this runtime.
    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Run a pre-loaded dataflow to completion (blocking).
    ///
    /// The dataflow must not have declared `input()` ports — use [`spawn()`](Self::spawn)
    /// for dataflows that receive external data at runtime.
    ///
    /// # Errors
    ///
    /// Returns an error if the dataflow has input ports, or if the executor
    /// encounters an error during execution.
    pub fn run<T: Timestamp>(&self, dataflow: LogicalDataflow<T>) -> Result<()> {
        if dataflow.has_input_ports() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(
                "cannot run() a dataflow with declared input ports — \
                 use spawn() for dataflows that receive external data."
                    .into(),
            )));
        }

        if dataflow.operator_factories.is_empty() {
            return Ok(());
        }

        let wake_handle = WakeHandle::new();
        self.cancel.register_wake_handle_weak(&wake_handle);
        let mut dataflow = dataflow;
        #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            dataflow.check = crate::progress::check::oracle::<T>(dataflow_id, 1);
        }
        traced! {
            dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
        }
        let plan = PhysicalPlan::single(&dataflow.graph, &dataflow.stages)?;
        let mut executor = materialize_executor(
            &mut dataflow,
            &plan,
            self.cancel.clone(),
            Some(wake_handle),
            WorkerContext::single(),
            WorkerProgress::Legacy(None),
            None,
            None,
        )?;

        let completed = executor.run()?;
        if !completed {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(
                "dataflow did not complete (quiescence without termination)".into(),
            )));
        }

        Ok(())
    }

    /// Run a dataflow to completion and return collected metrics.
    ///
    /// Always enables metrics collection regardless of builder settings.
    /// Returns the per-operator metrics on success.
    pub fn run_with_metrics<T: Timestamp>(
        &self,
        mut dataflow: LogicalDataflow<T>,
    ) -> Result<Option<std::sync::Arc<crate::metrics::DataflowMetrics>>> {
        if dataflow.has_input_ports() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(
                "cannot run() a dataflow with declared input ports — \
                 use spawn() for dataflows that receive external data."
                    .into(),
            )));
        }

        if dataflow.operator_factories.is_empty() {
            return Ok(None);
        }

        dataflow.collect_metrics = true;

        let wake_handle = WakeHandle::new();
        self.cancel.register_wake_handle_weak(&wake_handle);
        #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        {
            dataflow.check = crate::progress::check::oracle::<T>(dataflow_id, 1);
        }
        traced! {
            dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
        }
        let plan = PhysicalPlan::single(&dataflow.graph, &dataflow.stages)?;
        let mut executor = materialize_executor(
            &mut dataflow,
            &plan,
            self.cancel.clone(),
            Some(wake_handle),
            WorkerContext::single(),
            WorkerProgress::Legacy(None),
            None,
            None,
        )?;

        let completed = executor.run()?;
        if !completed {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(
                "dataflow did not complete (quiescence without termination)".into(),
            )));
        }

        Ok(executor.metrics().cloned())
    }

    /// Spawn a dataflow on a dedicated background thread with channel-based I/O.
    ///
    /// Returns a [`SpawnedDataflow`] handle for feeding data and collecting results.
    ///
    /// # Channel wiring
    ///
    /// For each [`input()`](crate::dataflow::DataflowBuilder::input) port:
    /// - Creates a bounded `mpsc` channel
    /// - Installs a `ChannelSourceOperator` that drains the receiver into the graph
    /// - Returns the sender via [`SpawnedDataflow::take_input()`]
    ///
    /// For each [`output()`](crate::dataflow::Pipe::output) port:
    /// - Replaces the `CollectingSink` with a `ChannelSinkOperator`
    /// - Returns the receiver via [`SpawnedDataflow::take_output()`]
    ///
    /// # Example
    ///
    /// ```ignore
    /// let rt = SimpleRuntime::new();
    /// let mut handle = rt.spawn(dataflow)?;
    /// let sender = handle.take_input::<i32>("numbers")?;
    /// sender.send(0, vec![1, 2, 3])?;
    /// sender.close();
    /// let results = handle.take_output::<i32>("results")?.collect_data();
    /// handle.join()?;
    /// ```
    pub fn spawn<T: Timestamp>(&self, dataflow: LogicalDataflow<T>) -> Result<SpawnedDataflow<T>> {
        let plan = PhysicalPlan::single(&dataflow.graph, &dataflow.stages)?;
        self.spawn_with_context(dataflow, &plan, WorkerContext::single(), None, None, None)
    }

    /// Materializes one worker of `plan` and starts it on its own thread.
    /// `wake_handle` is the one `progress_channels` (a multi-worker
    /// dataflow's) wake this worker through.
    fn spawn_with_context<T: Timestamp>(
        &self,
        mut dataflow: LogicalDataflow<T>,
        plan: &PhysicalPlan,
        worker_context: WorkerContext,
        parent_cancel: Option<CancellationToken>,
        wake_handle: Option<WakeHandle>,
        progress_channels: Option<WorkerProgressChannels<T>>,
    ) -> Result<SpawnedDataflow<T>> {
        if dataflow.operator_factories.is_empty()
            && dataflow.input_port_wiring.is_empty()
            && dataflow.async_source_wiring.is_empty()
        {
            return Err(Error::Runtime(RuntimeError::EmptyDataflow));
        }

        let cancel = parent_cancel.as_ref().unwrap_or(&self.cancel).child_token();
        let cancel_handle = cancel.clone();
        let external_inputs_open = Arc::new(AtomicUsize::new(0));
        let name = dataflow.name().to_string();

        // Create the WakeHandle early so it can be shared with InputSenders
        // and the executor's internal channels.
        let wake_handle = wake_handle.unwrap_or_default();

        // Register wake handle on the cancellation token so cancel() wakes
        // a sleeping executor.
        cancel.register_wake_handle_weak(&wake_handle);

        // --- Wire input ports (as prepare_worker_deferred does) ---
        let worker = worker_context.worker_index();
        let mut input_senders: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)> =
            Vec::new();
        let mut input_count = 0;

        for (info, mut wiring) in dataflow
            .input_ports
            .iter()
            .zip(dataflow.input_port_wiring.drain(..))
        {
            let (factory, sender_any) = wiring(
                Arc::clone(&external_inputs_open),
                wake_handle.clone(),
                PortWiringMode::Legacy(ChannelMode::Sync),
            )?;
            if plan.runs(worker, info.operator_index) {
                dataflow
                    .operator_factories
                    .push((info.operator_index, factory));
                input_count += 1;
            }
            input_senders.push((info.name.clone(), info.type_name, sender_any));
        }

        // --- Wire async source ports ---
        let mut pump_tasks: Vec<Box<dyn FnOnce() + Send>> = Vec::new();
        {
            let drains_on_cancel = dataflow.drain_timeout.is_some();
            for (op_idx, mut wiring) in dataflow.async_source_wiring.drain(..) {
                if !plan.runs(worker, op_idx) {
                    continue;
                }
                input_count += 1;
                let (factory, pump) = wiring(
                    Arc::clone(&external_inputs_open),
                    wake_handle.clone(),
                    cancel.clone(),
                    drains_on_cancel,
                );
                dataflow.operator_factories.push((op_idx, factory));
                pump_tasks.push(pump);
            }
        }

        // --- Wire output ports ---
        let mut output_receivers: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)> =
            Vec::new();

        for (info, mut wiring) in dataflow
            .output_ports
            .iter()
            .zip(dataflow.output_port_wiring.drain(..))
        {
            let (replacement_factory, receiver_any) =
                wiring(PortWiringMode::Legacy(ChannelMode::Sync), None)?;
            if plan.runs(worker, info.operator_index) {
                if let Some(pos) = dataflow
                    .operator_factories
                    .iter()
                    .position(|(idx, _)| *idx == info.operator_index)
                {
                    dataflow.operator_factories[pos] = (info.operator_index, replacement_factory);
                }
            }
            output_receivers.push((info.name.clone(), info.type_name, receiver_any));
        }

        // --- Materialize and run on background thread ---
        #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        if dataflow.check.is_none() {
            dataflow.check =
                crate::progress::check::oracle::<T>(dataflow_id, worker_context.num_workers());
        }
        traced! {
            if dataflow.trace_site.is_none() {
                dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
            }
        }
        let mut executor = materialize_executor(
            &mut dataflow,
            plan,
            cancel,
            Some(wake_handle),
            worker_context,
            WorkerProgress::Legacy(progress_channels),
            None,
            None,
        )?;

        external_inputs_open.store(input_count, std::sync::atomic::Ordering::SeqCst);
        executor.replace_external_inputs_counter(external_inputs_open);

        let (completion, mut notifier) = DataflowCompletion::new();
        notifier.cancel_on_failure(parent_cancel.unwrap_or_else(|| cancel_handle.clone()));
        let metrics = executor.metrics().cloned();

        // --- Spawn async source pump tasks ---
        for (pump_idx, pump) in pump_tasks.into_iter().enumerate() {
            std::thread::Builder::new()
                .name(format!("source-pump-{}-{}", name, pump_idx))
                .spawn(pump)
                .map_err(|e| {
                    Error::Runtime(RuntimeError::SpawnFailed {
                        context: "failed to spawn pump thread".into(),
                        source: Some(e),
                    })
                })?;
        }

        std::thread::Builder::new()
            .name(format!("dataflow-{}", name))
            .spawn(move || {
                let result = executor.run_contained();
                notifier.complete(result);
            })
            .map_err(|e| {
                Error::Runtime(RuntimeError::SpawnFailed {
                    context: "failed to spawn dataflow thread".into(),
                    source: Some(e),
                })
            })?;

        Ok(SpawnedDataflow {
            name,
            cancel: cancel_handle,
            completion: Some(completion),
            input_senders,
            output_receivers,
            metrics,
            _phantom: PhantomData,
        })
    }

    /// Spawn N replicated workers from the same dataflow builder closure.
    ///
    /// Like [`RuntimeHandle::spawn_multi()`] but each worker gets a dedicated
    /// background thread instead of running on a shared pool.
    ///
    /// See [`RuntimeHandle::spawn_multi()`] for full documentation.
    pub fn spawn_multi<T, F>(
        &self,
        name: &str,
        num_workers: usize,
        build: F,
    ) -> Result<MultiSpawnedDataflow<T>>
    where
        T: Timestamp,
        F: Fn(&mut DataflowBuilder<T>) -> Result<()>,
    {
        if num_workers == 0 {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(
                "num_workers must be >= 1".into(),
            )));
        }

        // Phase 1: Build all N dataflows.
        let mut dataflows = Vec::with_capacity(num_workers);
        for worker_idx in 0..num_workers {
            let mut builder = DataflowBuilder::new(format!("{name}/worker-{worker_idx}"));
            build(&mut builder)?;
            let df = builder.build()?;
            dataflows.push(df);
        }

        // Phase 2: Validate topologies match.
        if num_workers > 1 {
            validate_multi_worker_topologies(&dataflows)?;
        }

        // Phase 2b: Validate per-stage parallelism compatibility.
        validate_stage_parallelism(&dataflows[0], num_workers)?;
        let plan = PhysicalPlan::new(
            &dataflows[0].graph,
            &dataflows[0].stages,
            Parallelism::Uniform(num_workers),
        )?;

        // Phase 3: Wire up exchange channels (replace placeholder factories
        // with shared cross-worker exchange channel factories).
        if num_workers > 1 {
            let creators = std::mem::take(&mut dataflows[0].exchange_creators);
            for (edge_idx, edge_capacity, mut creator) in creators {
                let shared_factories = creator(num_workers, num_workers, edge_capacity, None);
                if shared_factories.len() != num_workers {
                    return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                        "exchange factory creator for edge {edge_idx} produced {} factories, expected {num_workers}",
                        shared_factories.len()
                    ))));
                }
                for (worker_idx, factory) in shared_factories.into_iter().enumerate() {
                    let pos = dataflows[worker_idx]
                        .channel_factories
                        .iter()
                        .position(|(idx, _)| *idx == edge_idx)
                        .ok_or_else(|| Error::Runtime(RuntimeError::InvalidConfig(format!(
                            "exchange edge {edge_idx} not found in worker {worker_idx}'s channel factories"
                        ))))?;
                    dataflows[worker_idx].channel_factories[pos].1 = factory;
                }
            }
            for df in dataflows.iter_mut().skip(1) {
                df.exchange_creators.clear();
            }
        }

        // Phase 4: Spawn all workers on dedicated threads. Each worker
        // starts as soon as it is materialized: its tracker is seeded with
        // every worker's initial capabilities (A4), so it never sees a peer's
        // missing, and the progress channels (created for all workers up
        // front) carry every later change to every worker.
        let dataflow_cancel = self.cancel.child_token();
        let mut workers = Vec::with_capacity(num_workers);
        let mut spawned_count = 0usize;
        let wake_handles: Vec<WakeHandle> = (0..num_workers).map(|_| WakeHandle::new()).collect();
        let mut progress_channels = if num_workers > 1 {
            create_progress_channels::<T>(num_workers, &wake_handles)?
                .into_iter()
                .map(Some)
                .collect()
        } else {
            vec![None]
        };
        #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
        let dataflow_id = DataflowId::new();
        #[cfg(any(debug_assertions, feature = "progress-check"))]
        let check_oracle = crate::progress::check::oracle::<T>(dataflow_id, num_workers);

        for (worker_idx, dataflow) in dataflows.into_iter().enumerate() {
            let ctx = WorkerContext::new(worker_idx, num_workers)?;
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            let dataflow = {
                let mut dataflow = dataflow;
                dataflow.check = check_oracle.clone();
                dataflow
            };
            #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
            let dataflow = {
                let mut dataflow = dataflow;
                dataflow.trace_site = Some((dataflow_id, LOCAL_NODE.into()));
                dataflow
            };
            match self.spawn_with_context(
                dataflow,
                &plan,
                ctx,
                Some(dataflow_cancel.clone()),
                Some(wake_handles[worker_idx].clone()),
                progress_channels[worker_idx].take(),
            ) {
                Ok(spawned) => {
                    workers.push(spawned);
                    spawned_count += 1;
                }
                Err(e) => {
                    for w in &workers {
                        w.cancel
                            .cancel_with_reason(CancellationReason::WorkerFailed {
                                detail: format!("sibling worker {spawned_count} failed to spawn"),
                            });
                    }
                    for w in workers {
                        let _ = w.join_blocking();
                    }
                    return Err(Error::Runtime(RuntimeError::SpawnFailed {
                        context: format!("failed to spawn worker {spawned_count}"),
                        source: Some(std::io::Error::other(e.to_string())),
                    }));
                }
            }
        }

        Ok(MultiSpawnedDataflow {
            name: name.to_string(),
            num_workers,
            workers,
            _dataflow_cancel: Some(dataflow_cancel),
            _phantom: PhantomData,
        })
    }
}

#[cfg(feature = "test-utils")]
impl Default for SimpleRuntime {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// DataflowCompletion — async/sync completion future
// ---------------------------------------------------------------------------

/// Shared state between the executor thread and the completion future.
struct SharedCompletionState {
    result: Option<Result<bool>>,
    waker: Option<Waker>,
}

/// Internal writer side: signals that the executor has finished.
///
/// If dropped without calling [`complete()`](Self::complete) (e.g., due to
/// a panic), the `Drop` impl publishes an error so the future never hangs.
pub struct CompletionNotifier {
    shared: Arc<Mutex<SharedCompletionState>>,
    condvar: Arc<Condvar>,
    on_complete: Option<Box<dyn FnOnce() + Send>>,
    on_result: Option<Box<dyn FnOnce(bool, Option<String>) + Send>>,
    failure_cancel: Option<CancellationToken>,
    completed: bool,
}

impl CompletionNotifier {
    /// Stop this execution's producers and siblings even when nobody polls its join.
    fn cancel_on_failure(&mut self, cancel: CancellationToken) {
        self.failure_cancel = Some(cancel);
    }

    /// Attach a callback that fires when the notifier completes or is dropped.
    ///
    /// Used by `RuntimeHandle` to track active dataflow count.
    pub(crate) fn set_on_complete(&mut self, f: Box<dyn FnOnce() + Send>) {
        self.on_complete = Some(f);
    }

    /// Attach a callback that receives whether the executor completed
    /// successfully (`Ok(true)`), and the error if it failed for another
    /// reason than a cancellation. Fires once, from `complete()` or from
    /// `Drop` (with `false`). The executor future has already been dropped
    /// by then.
    #[cfg(feature = "transport")]
    pub(crate) fn set_result_observer(&mut self, f: Box<dyn FnOnce(bool, Option<String>) + Send>) {
        self.on_result = Some(f);
    }

    /// Publish the executor result and wake any waiting future/condvar.
    pub fn complete(mut self, result: Result<bool>) {
        if let Err(error) = &result {
            if let Some(cancel) = &self.failure_cancel {
                cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                    detail: error.to_string(),
                });
            }
        }
        if let Some(observer) = self.on_result.take() {
            let failure = match &result {
                Err(error) if !matches!(error, Error::Cancelled { .. }) => Some(error.to_string()),
                _ => None,
            };
            observer(matches!(result, Ok(true)), failure);
        }
        self.completed = true;
        {
            let mut state = match self.shared.lock() {
                Ok(s) => s,
                Err(e) => e.into_inner(),
            };
            state.result = Some(result);
            if let Some(waker) = state.waker.take() {
                waker.wake();
            }
            self.condvar.notify_all();
        }
        // Fire the lifecycle callback once, then release the notifier's resources.
        if let Some(cb) = self.on_complete.take() {
            cb();
        }
    }
}

impl Drop for CompletionNotifier {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        if let Some(cancel) = &self.failure_cancel {
            cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                detail: "dataflow executor terminated unexpectedly (possible panic)".into(),
            });
        }
        if let Some(observer) = self.on_result.take() {
            observer(
                false,
                Some("dataflow executor terminated unexpectedly (possible panic)".into()),
            );
        }
        // Executor panicked or was killed without publishing a result.
        let mut state = match self.shared.lock() {
            Ok(s) => s,
            Err(e) => e.into_inner(),
        };
        if state.result.is_none() {
            state.result = Some(Err(Error::Runtime(RuntimeError::InvalidConfig(
                "dataflow executor terminated unexpectedly (possible panic)".into(),
            ))));
            if let Some(waker) = state.waker.take() {
                waker.wake();
            }
            self.condvar.notify_all();
        }
        // Fire on_complete callback.
        if let Some(cb) = self.on_complete.take() {
            cb();
        }
    }
}

/// A future that resolves when a dataflow completes execution.
///
/// Can be used in two ways:
/// - **Async**: `.await` the future (implements [`Future`])
/// - **Sync**: call [`wait()`](Self::wait) to block the current thread
///
/// # Examples
///
/// ```ignore
/// // Async usage
/// let handle = rt.spawn(dataflow, SpawnOptions::default())?;
/// handle.join().await?;
///
/// // Sync (blocking) usage
/// rt.spawn(dataflow, SpawnOptions::default())?.join_blocking()?;
/// ```
pub struct DataflowCompletion {
    shared: Arc<Mutex<SharedCompletionState>>,
    condvar: Arc<Condvar>,
}

impl std::fmt::Debug for DataflowCompletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let status = match self.shared.lock() {
            Ok(state) => {
                if state.result.is_some() {
                    "ready"
                } else {
                    "pending"
                }
            }
            Err(_) => "poisoned",
        };
        f.debug_struct("DataflowCompletion")
            .field("status", &status)
            .finish()
    }
}

impl DataflowCompletion {
    /// Create a new completion pair (future + notifier).
    pub fn new() -> (Self, CompletionNotifier) {
        let shared = Arc::new(Mutex::new(SharedCompletionState {
            result: None,
            waker: None,
        }));
        let condvar = Arc::new(Condvar::new());
        let completion = DataflowCompletion {
            shared: Arc::clone(&shared),
            condvar: Arc::clone(&condvar),
        };
        let notifier = CompletionNotifier {
            shared,
            condvar,
            on_complete: None,
            on_result: None,
            failure_cancel: None,
            completed: false,
        };
        (completion, notifier)
    }

    /// Create an already-completed future with a successful result.
    fn ready_ok() -> Self {
        let shared = Arc::new(Mutex::new(SharedCompletionState {
            result: Some(Ok(true)),
            waker: None,
        }));
        let condvar = Arc::new(Condvar::new());
        DataflowCompletion { shared, condvar }
    }

    /// Block the current thread until the dataflow completes.
    ///
    /// Returns `Ok(())` if the dataflow ran to completion, or an error if
    /// the executor failed or reached quiescence without completing.
    pub fn wait(self) -> Result<()> {
        let mut state = self.shared.lock().map_err(|_| Error::LockPoisoned {
            context: "completion mutex poisoned".into(),
        })?;
        while state.result.is_none() {
            state = self.condvar.wait(state).map_err(|_| Error::LockPoisoned {
                context: "completion mutex poisoned during wait".into(),
            })?;
        }
        interpret_completion(state.result.take().ok_or_else(|| {
            Error::Runtime(RuntimeError::InvalidConfig(
                "internal: result missing after wait loop".into(),
            ))
        })?)
    }
}

impl Future for DataflowCompletion {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = match self.shared.lock() {
            Ok(s) => s,
            Err(_) => {
                return Poll::Ready(Err(Error::LockPoisoned {
                    context: "completion mutex poisoned".into(),
                }));
            }
        };
        if let Some(result) = state.result.take() {
            Poll::Ready(interpret_completion(result))
        } else {
            state.waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }
}

/// Translate executor's `Result<bool>` into the public `Result<()>`.
fn interpret_completion(result: Result<bool>) -> Result<()> {
    match result {
        Ok(true) => Ok(()),
        Ok(false) => Err(Error::Runtime(RuntimeError::InvalidConfig(
            "dataflow reached quiescence without completing — \
             some operators could not make progress"
                .into(),
        ))),
        Err(e) => Err(e),
    }
}

// ---------------------------------------------------------------------------
// SpawnedDataflow — handle for a running dataflow
// ---------------------------------------------------------------------------

/// A handle to a running dataflow spawned on a background thread.
///
/// Provides typed access to input senders and output receivers for each
/// named port declared during graph construction. The dataflow runs
/// independently on its own thread; use the methods below to feed data,
/// collect results, cancel execution, or wait for completion.
///
/// # Type safety
///
/// Port types are validated at runtime: calling `take_input::<i32>("x")` on a
/// port declared as `input::<String>("x")` will return an error.
///
/// # Lifecycle
///
/// 1. Take input senders via [`take_input()`](Self::take_input)
/// 2. Send data, then close inputs (drop or call `.close()`)
/// 3. Take output receivers via [`take_output()`](Self::take_output)
/// 4. Call [`join()`](Self::join) to get a completion future
///
/// Dropping a `SpawnedDataflow` without calling `join()` will cancel the
/// dataflow. The executor will stop at the next cancellation check point.
pub struct SpawnedDataflow<T: Timestamp> {
    name: String,
    cancel: CancellationToken,
    completion: Option<DataflowCompletion>,
    /// `(name, type_name, Box<InputSender<T, D>> as Box<dyn Any>)`
    input_senders: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)>,
    /// `(name, type_name, Box<OutputReceiver<T, D>> as Box<dyn Any>)`
    output_receivers: Vec<(String, &'static str, Box<dyn std::any::Any + Send>)>,
    /// Collected per-operator metrics (None if metrics not enabled).
    metrics: Option<Arc<crate::metrics::DataflowMetrics>>,
    _phantom: PhantomData<T>,
}

impl<T: Timestamp> SpawnedDataflow<T> {
    /// Get the dataflow name.
    ///
    /// # Example
    ///
    /// ```ignore
    /// assert_eq!(handle.name(), "my-dataflow");
    /// ```
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Get the collected dataflow metrics.
    ///
    /// Returns `Some` if metrics collection was enabled via
    /// [`SpawnOptions::collect_metrics`]. The metrics are live —
    /// values update as the dataflow executes.
    ///
    /// Returns `None` if metrics collection was not enabled.
    pub fn metrics(&self) -> Option<&Arc<crate::metrics::DataflowMetrics>> {
        self.metrics.as_ref()
    }

    /// Take the input sender for the named port (consumes it from the handle).
    ///
    /// Input senders can only be taken once — subsequent calls for the
    /// same port will return an error. Drop the returned sender (or call
    /// `.close()`) to signal that no more data will arrive on this port.
    ///
    /// A failed take (unknown name, wrong data type, or a port wired for
    /// async I/O) leaves the port in place, so a corrected call still works.
    ///
    /// # Type safety
    ///
    /// The type parameter `D` must match the type used in `builder.input::<D>(name)`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let sender = handle.take_input::<i32>("data").unwrap();
    /// sender.send(0, vec![1, 2, 3]).unwrap();
    /// sender.close();
    /// ```
    pub fn take_input<D: Clone + Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::InputSender<T, D>> {
        Self::take_port(
            &mut self.input_senders,
            name,
            std::any::type_name::<D>(),
            "input",
            "was wired for async I/O (spawned with IoMode::Async) — use take_async_input()",
        )
    }

    /// Remove and return the named port's endpoint as `C`.
    ///
    /// Every check — name, data type, and channel mode (sync vs async) —
    /// runs before the port is removed. A failed take therefore leaves the
    /// port in place for a corrected call; removing first would drop the
    /// endpoint, silently closing the input or abandoning the output.
    fn take_port<C: 'static>(
        ports: &mut Vec<(String, &'static str, Box<dyn std::any::Any + Send>)>,
        name: &str,
        type_name: &str,
        direction: &str,
        mode_mismatch: &str,
    ) -> Result<C> {
        Self::take_port_or::<C, C>(ports, name, type_name, direction, mode_mismatch, |c| c)
    }

    /// Like [`take_port`](Self::take_port), but also accepts an endpoint stored
    /// as `Alt` (an output declared inside an `iterate` body), converted with
    /// `from_alt`.
    fn take_port_or<C: 'static, Alt: 'static>(
        ports: &mut Vec<(String, &'static str, Box<dyn std::any::Any + Send>)>,
        name: &str,
        type_name: &str,
        direction: &str,
        mode_mismatch: &str,
        from_alt: impl FnOnce(Alt) -> C,
    ) -> Result<C> {
        let pos = ports
            .iter()
            .position(|(n, _, _)| n == name)
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "no {direction} port named '{name}'"
                )))
            })?;
        let (_, port_type, port) = &ports[pos];
        if *port_type != type_name {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "{direction} port '{name}' has type {port_type}, but requested {type_name}"
            ))));
        }
        if !port.is::<C>() && !port.is::<Alt>() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "{direction} port '{name}' {mode_mismatch}"
            ))));
        }
        let (_, _, port) = ports.remove(pos);
        let changed_type = || {
            Error::Runtime(RuntimeError::InvalidConfig(format!(
                "internal: {direction} port '{name}' changed type during take"
            )))
        };
        match port.downcast::<C>() {
            Ok(boxed) => Ok(*boxed),
            Err(port) => port
                .downcast::<Alt>()
                .map(|boxed| from_alt(*boxed))
                .map_err(|_| changed_type()),
        }
    }

    /// Take the output receiver for the named port (consumes it from the handle).
    ///
    /// Output receivers can only be taken once — subsequent calls for the
    /// same port will return an error.
    ///
    /// Dropping the receiver (or never taking it before [`join()`](Self::join))
    /// abandons the port: the dataflow keeps running and discards the port's
    /// output rather than blocking upstream operators or input senders.
    ///
    /// A failed take (unknown name, wrong data type, or a port wired for
    /// async I/O) leaves the port in place, so a corrected call still works.
    ///
    /// # Type safety
    ///
    /// The type parameter `D` must match the type used in `stream.output(name)`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let receiver = handle.take_output::<i32>("results").unwrap();
    /// // After dataflow completes:
    /// let data = receiver.collect_data();
    /// ```
    pub fn take_output<D: Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::OutputReceiver<T, D>> {
        Self::take_port_or(
            &mut self.output_receivers,
            name,
            std::any::type_name::<D>(),
            "output",
            "was wired for async I/O (spawned with IoMode::Async) — use take_async_output()",
            crate::dataflow::channel_operators::OutputReceiver::from_projected,
        )
    }

    /// Take the async input sender for the named port (consumes it).
    ///
    /// Only works when the dataflow was spawned with async I/O (`IoMode::Async`).
    /// Returns an error if the port was wired as sync or does not exist.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut handle = rt.spawn(dataflow, opts)?;
    /// let sender = handle.take_async_input::<i32>("data")?;
    /// sender.send(0, vec![1, 2, 3]).await?;
    /// sender.close().await;
    /// ```
    pub fn take_async_input<D: Clone + Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncInputSender<T, D>> {
        Self::take_port(
            &mut self.input_senders,
            name,
            std::any::type_name::<D>(),
            "input",
            "was not wired for async I/O (spawn with IoMode::Async, or use take_input())",
        )
    }

    /// Take the async output receiver for the named port (consumes it).
    ///
    /// Only works when the dataflow was spawned with async I/O (`IoMode::Async`).
    /// Returns an error if the port was wired as sync or does not exist.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut handle = rt.spawn(dataflow, opts)?;
    /// let receiver = handle.take_async_output::<i32>("results")?;
    /// while let Some((time, data)) = receiver.recv().await {
    ///     println!("t={time}: {data:?}");
    /// }
    /// ```
    pub fn take_async_output<D: Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncOutputReceiver<T, D>> {
        Self::take_port_or(
            &mut self.output_receivers,
            name,
            std::any::type_name::<D>(),
            "output",
            "was not wired for async I/O (spawn with IoMode::Async, or use take_output())",
            crate::dataflow::channel_operators::AsyncOutputReceiver::from_projected,
        )
    }

    /// Cancel the running dataflow.
    ///
    /// Signals the executor's cancellation token with [`CancellationReason::UserRequested`].
    /// The executor will stop at the next cancellation check point. Does not block.
    ///
    /// # Example
    ///
    /// ```ignore
    /// handle.cancel();
    /// let result = handle.join().await;
    /// assert!(result.is_err()); // Cancelled
    /// ```
    pub fn cancel(&self) {
        self.cancel.cancel();
    }

    /// Get a reference to the dataflow's cancellation token.
    ///
    /// Useful for observing the cancellation state (e.g., checking the
    /// reason after completion) or cloning the token for use in other contexts.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let token = handle.cancel_token().clone();
    /// handle.cancel();
    /// assert_eq!(token.reason(), Some(CancellationReason::UserRequested));
    /// ```
    pub fn cancel_token(&self) -> &CancellationToken {
        &self.cancel
    }

    /// Cancel the running dataflow with a specific reason.
    ///
    /// Signals the executor's cancellation token. The executor will stop
    /// at the next cancellation check point. Does not block.
    ///
    /// # Example
    ///
    /// ```ignore
    /// handle.cancel_with_reason(CancellationReason::NetworkError {
    ///     detail: "lost connection".into(),
    /// });
    /// ```
    pub fn cancel_with_reason(&self, reason: CancellationReason) {
        self.cancel.cancel_with_reason(reason);
    }

    /// Get a completion future for the dataflow.
    ///
    /// Returns a [`DataflowCompletion`] that resolves when the executor finishes.
    /// The caller can `.await` it or call [`.wait()`](DataflowCompletion::wait)
    /// to block synchronously.
    ///
    /// Consumes the handle — calling `join()` transfers lifecycle ownership
    /// to the returned future. The dataflow will **not** be cancelled on drop.
    ///
    /// # Example
    ///
    /// ```ignore
    /// // Async — consumes the handle:
    /// let result = handle.join().await;
    ///
    /// // Or sync — also consumes the handle:
    /// // let result = handle.join().wait();
    /// ```
    pub fn join(mut self) -> DataflowCompletion {
        self.completion
            .take()
            .unwrap_or_else(DataflowCompletion::ready_ok)
    }

    /// Wait for the dataflow to complete, blocking the current thread.
    ///
    /// Convenience wrapper around [`join()`](Self::join) + [`DataflowCompletion::wait()`].
    ///
    /// # Example
    ///
    /// ```ignore
    /// handle.join_blocking().unwrap();
    /// ```
    pub fn join_blocking(self) -> Result<()> {
        self.join().wait()
    }
}

impl<T: Timestamp> Drop for SpawnedDataflow<T> {
    fn drop(&mut self) {
        // Only cancel if join() wasn't called — if it was, completion is None
        // and the caller owns the lifecycle via the returned DataflowCompletion.
        if self.completion.is_some() {
            self.cancel
                .cancel_with_reason(CancellationReason::HandleDropped);
        }
        // Don't block waiting — cancel and detach. The executor will stop
        // at the next cancellation check point.
    }
}

// ---------------------------------------------------------------------------
// MultiSpawnedDataflow — handle for N replicated workers
// ---------------------------------------------------------------------------

/// A handle to N replicated dataflow workers spawned from the same builder closure.
///
/// Each worker is an independent [`SpawnedDataflow`] with its own executor,
/// input senders, and output receivers. There is no cross-worker data routing —
/// all channels are worker-local.
///
/// ## Per-stage parallelism
///
/// By default, stages with explicit parallelism (via `exchange_to`, `gather`,
/// `rebalance_to`) get their specified worker count, while stages without
/// explicit parallelism use `num_workers`. Workers only materialize operators
/// for stages they participate in. With
/// [`SpawnOptions::per_stage_parallelism(false)`](SpawnOptions::per_stage_parallelism),
/// the legacy uniform behavior is restored: all stages must have the same
/// parallelism as `num_workers`.
///
/// ## Logical vs physical parallelism
///
/// `num_workers` controls **logical** parallelism — the number of independent
/// executor instances. The runtime's thread pool controls **physical**
/// parallelism. It is valid to have more logical workers than physical
/// threads; the executors will be scheduled cooperatively on the pool.
///
/// # Lifecycle
///
/// 1. Access per-worker handles via [`worker_mut()`](Self::worker_mut)
/// 2. Take per-worker inputs/outputs from each handle
/// 3. Feed data, then close inputs
/// 4. Call [`join_blocking()`](Self::join_blocking) or [`join()`](Self::join)
///    to wait for all workers to finish
///
/// Dropping without calling `join()` cancels all workers.
pub struct MultiSpawnedDataflow<T: Timestamp> {
    name: String,
    num_workers: usize,
    workers: Vec<SpawnedDataflow<T>>,
    /// Shared cancellation token for all workers in this dataflow.
    /// Cancelling this token cascades to all worker tokens.
    /// `None` for single-worker dataflows (no intermediate token).
    /// Held for lifetime — dropping cancels all workers.
    _dataflow_cancel: Option<CancellationToken>,
    _phantom: PhantomData<T>,
}

impl<T: Timestamp> MultiSpawnedDataflow<T> {
    /// Get the dataflow name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Number of workers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// assert_eq!(multi.num_workers(), 4);
    /// ```
    pub fn num_workers(&self) -> usize {
        self.num_workers
    }

    /// Get a mutable reference to a worker's handle for taking inputs/outputs.
    ///
    /// This does not provide isolated worker removal. If cancelling this worker
    /// makes it complete with an error (including `Error::Cancelled`), its
    /// completion cancels the other workers in the same dataflow. The shared
    /// token records `WorkerFailed` unless it already has a cancellation reason.
    /// Use [`Self::cancel`] to request cancellation of the whole dataflow.
    ///
    /// # Panics
    ///
    /// Panics if `worker_idx >= num_workers`.
    pub fn worker_mut(&mut self, worker_idx: usize) -> &mut SpawnedDataflow<T> {
        &mut self.workers[worker_idx]
    }

    /// Take the input sender from a specific worker.
    ///
    /// Convenience for `worker_mut(idx).take_input(name)`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut multi = rt.spawn_multi("ex", 4, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// })?;
    /// let sender = multi.take_input::<i32>(0, "data")?;
    /// sender.send(0, vec![1, 2, 3])?;
    /// ```
    pub fn take_input<D: Clone + Send + 'static>(
        &mut self,
        worker_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::InputSender<T, D>> {
        if worker_idx >= self.num_workers {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker index {worker_idx} out of range (num_workers={})",
                self.num_workers
            ))));
        }
        self.workers[worker_idx].take_input(name)
    }

    /// Take the output receiver from a specific worker.
    ///
    /// Convenience for `worker_mut(idx).take_output(name)`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut multi = rt.spawn_multi("ex", 4, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// })?;
    /// let receiver = multi.take_output::<i32>(0, "out")?;
    /// ```
    pub fn take_output<D: Send + 'static>(
        &mut self,
        worker_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::OutputReceiver<T, D>> {
        if worker_idx >= self.num_workers {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker index {worker_idx} out of range (num_workers={})",
                self.num_workers
            ))));
        }
        self.workers[worker_idx].take_output(name)
    }

    /// Take the async input sender from a specific worker.
    ///
    /// Only works when the dataflow was spawned with `IoMode::Async`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut multi = rt.spawn_multi("ex", 4, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, opts)?;
    /// let sender = multi.take_async_input::<i32>(0, "data")?;
    /// sender.send(0, vec![1, 2, 3]).await?;
    /// ```
    pub fn take_async_input<D: Clone + Send + 'static>(
        &mut self,
        worker_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncInputSender<T, D>> {
        if worker_idx >= self.num_workers {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker index {worker_idx} out of range (num_workers={})",
                self.num_workers
            ))));
        }
        self.workers[worker_idx].take_async_input(name)
    }

    /// Take the async output receiver from a specific worker.
    ///
    /// Only works when the dataflow was spawned with `IoMode::Async`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut multi = rt.spawn_multi("ex", 4, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, opts)?;
    /// let receiver = multi.take_async_output::<i32>(0, "out")?;
    /// while let Some((time, data)) = receiver.recv().await {
    ///     println!("t={time}: {data:?}");
    /// }
    /// ```
    pub fn take_async_output<D: Send + 'static>(
        &mut self,
        worker_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncOutputReceiver<T, D>> {
        if worker_idx >= self.num_workers {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker index {worker_idx} out of range (num_workers={})",
                self.num_workers
            ))));
        }
        self.workers[worker_idx].take_async_output(name)
    }

    // -- Batch convenience APIs -------------------------------------------

    /// Take input senders from **all** workers for the named port.
    ///
    /// Returns a `Vec` of length `num_workers`, where element `i` is the
    /// `InputSender` for worker `i`. This is an all-or-nothing operation:
    /// if any worker is missing the port or the type doesn't match, no
    /// senders are consumed and an error is returned.
    ///
    /// # Example
    ///
    /// ```rust,no_run
    /// use instancy::DataflowBuilder;
    /// use instancy::SimpleRuntime;
    /// let rt = SimpleRuntime::new();
    /// let mut multi = rt.spawn_multi("ex", 4, |b: &mut DataflowBuilder<u64>| {
    ///     b.input::<i32>("data").unwrap().output("out").unwrap(); Ok(())
    /// }).unwrap();
    /// let senders = multi.take_all_inputs::<i32>("data").unwrap();
    /// assert_eq!(senders.len(), 4);
    /// ```
    pub fn take_all_inputs<D: Clone + Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<Vec<crate::dataflow::channel_operators::InputSender<T, D>>> {
        let type_name = std::any::type_name::<D>();
        // Pre-validate: every worker must have this port with the right type
        // and correct channel mode (sync).
        for (idx, w) in self.workers.iter().enumerate() {
            Self::validate_port::<
                crate::dataflow::channel_operators::InputSender<T, D>,
                crate::dataflow::channel_operators::InputSender<T, D>,
            >(&w.input_senders, idx, name, type_name, "input")?;
        }
        // Consume from each worker. After full validation this cannot fail.
        let mut senders = Vec::with_capacity(self.num_workers);
        for w in &mut self.workers {
            senders.push(
                // SAFETY: port names were validated to exist in the preceding loop
                w.take_input::<D>(name)
                    .expect("take_all_inputs: pre-validated port disappeared"),
            );
        }
        Ok(senders)
    }

    /// Take output receivers from **all** workers for the named port.
    ///
    /// Returns a `Vec` of length `num_workers`. All-or-nothing semantics
    /// (see [`take_all_inputs`](Self::take_all_inputs)).
    pub fn take_all_outputs<D: Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<Vec<crate::dataflow::channel_operators::OutputReceiver<T, D>>> {
        let type_name = std::any::type_name::<D>();
        for (idx, w) in self.workers.iter().enumerate() {
            Self::validate_port::<
                crate::dataflow::channel_operators::OutputReceiver<T, D>,
                crate::dataflow::channel_operators::ProjectedOutputReceiver<D>,
            >(&w.output_receivers, idx, name, type_name, "output")?;
        }
        let mut receivers = Vec::with_capacity(self.num_workers);
        for w in &mut self.workers {
            receivers.push(
                // SAFETY: port names were validated to exist in the preceding loop
                w.take_output::<D>(name)
                    .expect("take_all_outputs: pre-validated port disappeared"),
            );
        }
        Ok(receivers)
    }

    /// Take async input senders from **all** workers for the named port.
    ///
    /// Only works when the dataflow was spawned with async channels.
    /// All-or-nothing semantics (see [`take_all_inputs`](Self::take_all_inputs)).
    pub fn take_all_async_inputs<D: Clone + Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<Vec<crate::dataflow::channel_operators::AsyncInputSender<T, D>>> {
        let type_name = std::any::type_name::<D>();
        for (idx, w) in self.workers.iter().enumerate() {
            Self::validate_port::<
                crate::dataflow::channel_operators::AsyncInputSender<T, D>,
                crate::dataflow::channel_operators::AsyncInputSender<T, D>,
            >(&w.input_senders, idx, name, type_name, "input")?;
        }
        let mut senders = Vec::with_capacity(self.num_workers);
        for w in &mut self.workers {
            senders.push(
                // SAFETY: port names were validated to exist in the preceding loop
                w.take_async_input::<D>(name)
                    .expect("take_all_async_inputs: pre-validated port disappeared"),
            );
        }
        Ok(senders)
    }

    /// Take async output receivers from **all** workers for the named port.
    ///
    /// Only works when the dataflow was spawned with async channels.
    /// All-or-nothing semantics (see [`take_all_inputs`](Self::take_all_inputs)).
    pub fn take_all_async_outputs<D: Send + 'static>(
        &mut self,
        name: &str,
    ) -> Result<Vec<crate::dataflow::channel_operators::AsyncOutputReceiver<T, D>>> {
        let type_name = std::any::type_name::<D>();
        for (idx, w) in self.workers.iter().enumerate() {
            Self::validate_port::<
                crate::dataflow::channel_operators::AsyncOutputReceiver<T, D>,
                crate::dataflow::channel_operators::ProjectedAsyncOutputReceiver<D>,
            >(&w.output_receivers, idx, name, type_name, "output")?;
        }
        let mut receivers = Vec::with_capacity(self.num_workers);
        for w in &mut self.workers {
            receivers.push(
                // SAFETY: port names were validated to exist in the preceding loop
                w.take_async_output::<D>(name)
                    .expect("take_all_async_outputs: pre-validated port disappeared"),
            );
        }
        Ok(receivers)
    }

    // -- Validation helpers ------------------------------------------------

    /// Check that a worker has a port with the given name, data type, and
    /// concrete channel type (sync vs async), without consuming it. `Alt` is
    /// an alternative channel type accepted for the same port (the projected
    /// receiver of an output declared inside an `iterate` body).
    fn validate_port<C: 'static, Alt: 'static>(
        ports: &[(String, &'static str, Box<dyn std::any::Any + Send>)],
        worker_idx: usize,
        name: &str,
        type_name: &str,
        direction: &str,
    ) -> Result<()> {
        match ports.iter().find(|(n, _, _)| n == name) {
            None => Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {worker_idx} has no {direction} port named '{name}'"
            )))),
            Some((_, port_type, _)) if *port_type != type_name => {
                Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {worker_idx} {direction} port '{name}' has type {port_type}, but requested {type_name}"
                ))))
            }
            Some((_, _, any_box)) if !any_box.is::<C>() && !any_box.is::<Alt>() => {
                Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {worker_idx} {direction} port '{name}' channel mode mismatch \
                     (sync port with async take, or vice versa)"
                ))))
            }
            _ => Ok(()),
        }
    }

    /// Cancel all workers.
    ///
    /// Each worker's cancellation token is signalled. The executors will stop
    /// at the next cancellation check point.
    ///
    /// # Example
    ///
    /// ```ignore
    /// multi.cancel();
    /// ```
    pub fn cancel(&self) {
        for w in &self.workers {
            w.cancel();
        }
    }

    /// Cancel all workers with a specific reason.
    ///
    /// # Example
    ///
    /// ```ignore
    /// multi.cancel_with_reason(CancellationReason::UserRequested);
    /// ```
    pub fn cancel_with_reason(&self, reason: CancellationReason) {
        for w in &self.workers {
            w.cancel_with_reason(reason.clone());
        }
    }

    /// Wait for all workers to complete, blocking the current thread.
    ///
    /// Returns `Ok(())` if all workers ran to completion. If any worker
    /// fails, the remaining workers are cancelled. The first observed non-cancellation
    /// error takes precedence over cancellation errors from sibling workers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// multi.join_blocking().unwrap();
    /// ```
    pub fn join_blocking(self) -> Result<()> {
        self.join().wait()
    }

    /// Get completion futures for all workers.
    ///
    /// Returns a [`MultiDataflowCompletion`] that resolves when all workers
    /// finish. On first error, remaining workers are cancelled.
    ///
    /// The returned future implements [`Future`] and can be `.await`ed in
    /// async code, or blocked on via [`.wait()`](MultiDataflowCompletion::wait).
    /// Originating failures take precedence over sibling cancellation errors.
    pub fn join(mut self) -> MultiDataflowCompletion {
        let workers = std::mem::take(&mut self.workers);
        // Collect per-worker cancel tokens so MultiDataflowCompletion can
        // cancel remaining workers directly on first error.
        let worker_cancels: Vec<CancellationToken> =
            workers.iter().map(|w| w.cancel.clone()).collect();
        let completions: Vec<DataflowCompletion> = workers.into_iter().map(|w| w.join()).collect();
        MultiDataflowCompletion {
            resolved: vec![false; completions.len()],
            worker_cancels,
            completions,
            first_error: None,
        }
    }
}

impl<T: Timestamp> Drop for MultiSpawnedDataflow<T> {
    fn drop(&mut self) {
        // Cancel all workers if join() wasn't called.
        for w in &self.workers {
            w.cancel();
        }
    }
}

// ---------------------------------------------------------------------------
// ClusterSpawnedDataflow — handle for a cluster-deployed dataflow
// ---------------------------------------------------------------------------

/// Handle for a cluster-deployed dataflow.
///
/// Wraps [`MultiSpawnedDataflow`] for the local workers and keeps alive the
/// network infrastructure (transport session, progress bridges) needed for
/// cross-node communication.
///
/// # Worker Indexing
///
/// Workers are indexed locally: `take_input(0, ...)` refers to the first
/// LOCAL worker, not global worker 0. Use [`local_worker_range()`](Self::local_worker_range)
/// to map between local and global indices.
///
/// # Lifetime
///
/// The network resources (transport session, bridges, shared-manager
/// registration) are owned by a per-dataflow lifecycle task, not by this
/// handle. They are released only after the clean shutdown handshake: every
/// peer has acknowledged this node's end-of-stream or has finished itself
/// (see `docs/design/cluster.md` §5.5.3).
///
/// Dropping this handle without calling [`join()`](Self::join) cancels the
/// dataflow on this node and broadcasts the cancellation to every peer.
#[cfg(feature = "transport")]
pub struct ClusterSpawnedDataflow<T: Timestamp> {
    inner: Option<MultiSpawnedDataflow<T>>,
    local_worker_range: (usize, usize),
    total_workers: usize,
    /// Resolves once the lifecycle task has torn the dataflow down.
    teardown: Option<cluster_lifecycle::TeardownWaiter>,
}

#[cfg(feature = "transport")]
impl<T: Timestamp> ClusterSpawnedDataflow<T> {
    /// Get the dataflow name.
    pub fn name(&self) -> &str {
        // SAFETY: inner is always Some until join() consumes it via take(),
        // and join(mut self) takes ownership preventing further access.
        self.inner.as_ref().expect("dataflow already joined").name()
    }

    /// Number of LOCAL workers on this node.
    pub fn num_local_workers(&self) -> usize {
        // SAFETY: inner is always Some until join() consumes it.
        self.inner
            .as_ref()
            .expect("dataflow already joined")
            .num_workers()
    }

    /// Total worker count across all nodes in the cluster.
    pub fn total_workers(&self) -> usize {
        self.total_workers
    }

    /// Global worker index range for this node: `(start, end)`.
    ///
    /// Local worker `i` corresponds to global worker `start + i`.
    pub fn local_worker_range(&self) -> (usize, usize) {
        self.local_worker_range
    }

    /// Get collected metrics for a specific local worker.
    ///
    /// `local_idx` is 0-based within this node's workers.
    /// Returns `Some` if metrics collection was enabled via
    /// [`SpawnOptions::metrics`] and `local_idx` is in range.
    /// Metrics are live — values update as the dataflow executes.
    ///
    /// Returns `None` if metrics collection was not enabled, the index is
    /// out of range, or the dataflow has already been joined.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().metrics(MetricsConfig::full());
    /// let cluster = rt.spawn_cluster("ex", topology, node_id, df_id,
    ///     transport, timeout, build, &rt_handle, opts)?;
    /// if let Some(m) = cluster.worker_metrics(0) {
    ///     println!("activations: {}", m.total_activations());
    /// }
    /// ```
    pub fn worker_metrics(
        &self,
        local_idx: usize,
    ) -> Option<&Arc<crate::metrics::DataflowMetrics>> {
        self.inner.as_ref()?.workers.get(local_idx)?.metrics()
    }

    /// Collect metrics from all local workers.
    ///
    /// Returns a `Vec` with one entry per local worker. Each entry is `Some`
    /// if metrics were enabled. Returns an empty vec if the dataflow was
    /// already joined.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().metrics(MetricsConfig::summary_only());
    /// let cluster = rt.spawn_cluster("ex", topology, node_id, df_id,
    ///     transport, timeout, build, &rt_handle, opts)?;
    /// // ... run dataflow ...
    /// for (i, m) in cluster.all_worker_metrics().iter().enumerate() {
    ///     if let Some(m) = m {
    ///         println!("worker {i}: {} activations", m.total_activations());
    ///     }
    /// }
    /// ```
    pub fn all_worker_metrics(&self) -> Vec<Option<&Arc<crate::metrics::DataflowMetrics>>> {
        match self.inner.as_ref() {
            Some(inner) => inner.workers.iter().map(|w| w.metrics()).collect(),
            None => Vec::new(),
        }
    }

    /// Take the input sender from a local worker.
    ///
    /// `local_idx` is 0-based within this node's workers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut cluster = rt.spawn_cluster("ex", config, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, SpawnOptions::new())?;
    /// let sender = cluster.take_input::<i32>(0, "data")?;
    /// sender.send(0, vec![1, 2, 3])?;
    /// ```
    pub fn take_input<D: Clone + Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::InputSender<T, D>> {
        self.inner
            .as_mut()
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "dataflow join handle".into(),
                })
            })?
            .take_input(local_idx, name)
    }

    /// Take the output receiver from a local worker.
    ///
    /// `local_idx` is 0-based within this node's workers.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let mut cluster = rt.spawn_cluster("ex", config, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, SpawnOptions::new())?;
    /// let receiver = cluster.take_output::<i32>(0, "out")?;
    /// ```
    pub fn take_output<D: Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::OutputReceiver<T, D>> {
        self.inner
            .as_mut()
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "dataflow join handle".into(),
                })
            })?
            .take_output(local_idx, name)
    }

    /// Take the async input sender from a local worker.
    ///
    /// `local_idx` is 0-based within this node's workers.
    /// Only works when the dataflow was spawned with `IoMode::Async`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut cluster = rt.spawn_cluster("ex", config, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, opts)?;
    /// let sender = cluster.take_async_input::<i32>(0, "data")?;
    /// sender.send(0, vec![1, 2, 3]).await?;
    /// ```
    pub fn take_async_input<D: Clone + Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncInputSender<T, D>> {
        self.inner
            .as_mut()
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "dataflow join handle".into(),
                })
            })?
            .take_async_input(local_idx, name)
    }

    /// Take the async output receiver from a local worker.
    ///
    /// `local_idx` is 0-based within this node's workers.
    /// Only works when the dataflow was spawned with `IoMode::Async`.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let opts = SpawnOptions::new().io_mode(IoMode::Async);
    /// let mut cluster = rt.spawn_cluster("ex", config, |b| {
    ///     b.input::<i32>("data")?.output("out")?; Ok(())
    /// }, opts)?;
    /// let receiver = cluster.take_async_output::<i32>(0, "out")?;
    /// while let Some((time, data)) = receiver.recv().await {
    ///     println!("t={time}: {data:?}");
    /// }
    /// ```
    pub fn take_async_output<D: Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<crate::dataflow::channel_operators::AsyncOutputReceiver<T, D>> {
        self.inner
            .as_mut()
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "dataflow join handle".into(),
                })
            })?
            .take_async_output(local_idx, name)
    }

    /// Cancel all local workers and propagate the cancellation to every peer.
    ///
    /// The lifecycle task broadcasts the cancellation and releases network
    /// resources once the local workers have stopped. Has no effect on peers
    /// once this node's workers have completed successfully.
    pub fn cancel(&self) {
        if let Some(ref inner) = self.inner {
            if let Some(ref dataflow_cancel) = inner._dataflow_cancel {
                dataflow_cancel.cancel();
            } else {
                for i in 0..inner.num_workers() {
                    inner.workers[i].cancel();
                }
            }
        }
    }

    /// Cancel all local workers with a specific reason and propagate the
    /// cancellation to every peer. See [`cancel()`](Self::cancel).
    pub fn cancel_with_reason(&self, reason: CancellationReason) {
        if let Some(ref inner) = self.inner {
            if let Some(ref dataflow_cancel) = inner._dataflow_cancel {
                dataflow_cancel.cancel_with_reason(reason);
            } else {
                for i in 0..inner.num_workers() {
                    inner.workers[i].cancel_with_reason(reason.clone());
                }
            }
        }
    }

    /// Take the completion handles from all local workers.
    ///
    /// Returns a [`ClusterCompletion`] that resolves once all local workers
    /// have finished **and** the cluster shutdown handshake has completed:
    /// every peer has acknowledged everything this node sent, or has finished
    /// itself. The result is the local workers' result, except that records
    /// addressed to this node that arrived after their operator finished
    /// turn a success into [`CommunicationError::DataLoss`](crate::error::CommunicationError::DataLoss).
    ///
    /// The returned handle implements [`Future`] and can be `.await`ed in
    /// async code, or blocked on via [`.wait()`](ClusterCompletion::wait).
    /// Dropping it does not stop the dataflow (see [`ClusterCompletion`]).
    pub fn join(mut self) -> Result<ClusterCompletion<T>> {
        let completion = self
            .inner
            .take()
            .ok_or_else(|| {
                Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "dataflow join handle".into(),
                })
            })?
            .join();
        let teardown = self.teardown.take().ok_or_else(|| {
            Error::Runtime(RuntimeError::AlreadyConsumed {
                resource: "cluster teardown handle".into(),
            })
        })?;
        Ok(ClusterCompletion {
            completion: Some(completion),
            result: None,
            teardown,
            _phantom: PhantomData,
        })
    }

    /// Block until all local workers complete and the cluster shutdown
    /// handshake has finished. See [`join()`](Self::join).
    ///
    /// The network runs on the tokio runtime passed to `spawn_cluster`, so it
    /// must be able to make progress while this thread blocks. On a
    /// multi-thread runtime's worker thread that is ensured with
    /// `block_in_place`; if it is a
    /// `current_thread` runtime driven by this very thread (or by no thread),
    /// this returns an error instead of deadlocking (see
    /// [`ClusterCompletion::wait`]); use `.await` on the completion, or block
    /// from another thread.
    pub fn join_blocking(self) -> Result<()> {
        self.join()?.wait()
    }
}

#[cfg(feature = "transport")]
impl<T: Timestamp> Drop for ClusterSpawnedDataflow<T> {
    fn drop(&mut self) {
        // Not joined: cancel locally; the lifecycle task tells the peers.
        if let Some(ref inner) = self.inner {
            if let Some(ref dataflow_cancel) = inner._dataflow_cancel {
                dataflow_cancel.cancel_with_reason(CancellationReason::HandleDropped);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// ClusterCompletion — local completion plus the cluster shutdown handshake
// ---------------------------------------------------------------------------

/// Completion handle for a cluster-spawned dataflow.
///
/// Resolves once every local worker has finished and the dataflow's
/// lifecycle task has completed the clean shutdown handshake and released
/// the transport. The output is the local workers' result.
///
/// Implements [`Future`] for async usage and provides [`wait()`](Self::wait)
/// for blocking usage. Dropping an unresolved `ClusterCompletion` detaches
/// it: the dataflow keeps running to completion and the lifecycle task still
/// performs the handshake, exactly as if the handle had been awaited. Use
/// [`ClusterSpawnedDataflow::cancel`] (before joining) or the
/// `SpawnOptions` cancellation token to stop a cluster dataflow.
#[cfg(feature = "transport")]
pub struct ClusterCompletion<T: Timestamp> {
    completion: Option<MultiDataflowCompletion>,
    /// Local workers' result, held until teardown completes.
    result: Option<Result<()>>,
    teardown: cluster_lifecycle::TeardownWaiter,
    _phantom: PhantomData<T>,
}

#[cfg(feature = "transport")]
impl<T: Timestamp> ClusterCompletion<T> {
    /// Block the current thread until all workers complete and the cluster
    /// shutdown handshake has finished.
    ///
    /// Returns `Ok(())` if all workers succeeded and no records addressed to
    /// this node were lost. On first error, cancels remaining workers,
    /// preferring an originating failure over cancellation.
    ///
    /// The network and the shutdown handshake run on the tokio runtime
    /// passed to `spawn_cluster`. Called from a task on a worker thread of a
    /// multi-thread runtime (that one or the application's), the wait uses
    /// [`block_in_place`](tokio::task::block_in_place), so the runtime keeps
    /// making progress even if it has a single worker thread. Workers are
    /// recognised by their thread names (tokio's default, or the names of the
    /// transport runtime's threads and of the runtime that called
    /// `spawn_cluster`); a runtime that gives every worker its own name may
    /// have workers that are not recognised, which then block without handing
    /// their work over.
    ///
    /// # Errors
    ///
    /// Returns [`RuntimeError::InvalidConfig`] promptly, without waiting,
    /// if the wait could never finish because the dataflow's transport runs
    /// on a `current_thread` tokio runtime that is not making progress (for
    /// example when called from the thread driving that runtime, or when no
    /// thread drives it). The dataflow keeps running, as if the completion
    /// had been dropped.
    pub fn wait(mut self) -> Result<()> {
        let result = self.result.take();
        let completion = self.completion.take();
        let teardown = &self.teardown;
        teardown.block(move || {
            let result = match result {
                Some(result) => result,
                None => completion
                    .ok_or_else(|| {
                        Error::Runtime(RuntimeError::AlreadyConsumed {
                            resource: "cluster completion".into(),
                        })
                    })?
                    .wait(),
            };
            teardown.wait();
            merge_data_loss(result, teardown.data_loss())
        })?
    }
}

/// Records lost on the way to this node fail an otherwise successful run;
/// they also explain a cancellation they caused.
#[cfg(feature = "transport")]
fn merge_data_loss(result: Result<()>, loss: Option<cluster_lifecycle::DataLoss>) -> Result<()> {
    match (result, loss) {
        (Ok(()), Some(loss)) | (Err(Error::Cancelled { .. }), Some(loss)) => Err(loss.into_error()),
        (result, _) => result,
    }
}

#[cfg(feature = "transport")]
impl<T: Timestamp> Unpin for ClusterCompletion<T> {}

#[cfg(feature = "transport")]
impl<T: Timestamp> Future for ClusterCompletion<T> {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        if this.result.is_none() {
            let Some(completion) = this.completion.as_mut() else {
                return Poll::Ready(Err(Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "cluster completion".into(),
                })));
            };
            match Pin::new(completion).poll(cx) {
                Poll::Ready(result) => {
                    this.completion = None;
                    this.result = Some(result);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
        match this.teardown.poll_done(cx) {
            Poll::Ready(()) => match this.result.take() {
                Some(result) => Poll::Ready(merge_data_loss(result, this.teardown.data_loss())),
                None => Poll::Ready(Err(Error::Runtime(RuntimeError::AlreadyConsumed {
                    resource: "cluster completion".into(),
                }))),
            },
            Poll::Pending => Poll::Pending,
        }
    }
}

/// Aggregated completion handle for multiple replicated dataflow workers.
///
/// Waits for all workers to finish. On first error, remaining workers are
/// cancelled. The first observed non-cancellation error is returned when
/// available, rather than a sibling's cancellation error.
pub struct MultiDataflowCompletion {
    /// Per-worker cancellation tokens for direct cancellation.
    worker_cancels: Vec<CancellationToken>,
    completions: Vec<DataflowCompletion>,
    /// Tracks which completions have already resolved (for Future impl).
    resolved: Vec<bool>,
    /// First error encountered, preferring an originating failure over cancellation.
    first_error: Option<Error>,
}

impl MultiDataflowCompletion {
    /// Block the current thread until all workers complete.
    ///
    /// Returns `Ok(())` if all workers succeeded. On first error, cancels
    /// remaining workers. Polls all workers so a later worker's failure can
    /// interrupt an earlier worker that is still waiting for input. Originating
    /// failures take precedence over sibling cancellation errors.
    pub fn wait(mut self) -> Result<()> {
        struct CompletionWake(std::thread::Thread);
        impl std::task::Wake for CompletionWake {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }

        let waker = Waker::from(Arc::new(CompletionWake(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        loop {
            if let Poll::Ready(result) = Pin::new(&mut self).poll(&mut cx) {
                return result;
            }
            // unpark retains a token if a completion wakes us between poll and park.
            std::thread::park();
        }
    }
}

impl Future for MultiDataflowCompletion {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut all_done = true;

        for i in 0..this.completions.len() {
            if this.resolved[i] {
                continue;
            }

            let completion = Pin::new(&mut this.completions[i]);
            match completion.poll(cx) {
                Poll::Ready(Ok(())) => {
                    this.resolved[i] = true;
                }
                Poll::Ready(Err(e)) => {
                    this.resolved[i] = true;
                    if this.first_error.is_none() {
                        this.first_error = Some(e);
                        // Cancel remaining unresolved workers.
                        for (j, cancel) in this.worker_cancels.iter().enumerate() {
                            if !this.resolved[j] {
                                cancel.cancel_with_reason(CancellationReason::WorkerFailed {
                                    detail: "sibling worker failed".into(),
                                });
                            }
                        }
                    } else if this
                        .first_error
                        .as_ref()
                        .is_some_and(Error::is_cancellation)
                        && !e.is_cancellation()
                    {
                        this.first_error = Some(e);
                    }
                }
                Poll::Pending => {
                    all_done = false;
                }
            }
        }

        if all_done {
            match this.first_error.take() {
                Some(e) => Poll::Ready(Err(e)),
                None => Poll::Ready(Ok(())),
            }
        } else {
            Poll::Pending
        }
    }
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Validate that all N LogicalDataflows have matching graph topologies.
///
/// Checks: operator count, edge count, feedback edge count, input port
/// names/types, and output port names/types. All must match across replicas
/// for correct replicated execution.
#[cfg(any(feature = "transport", feature = "test-utils"))]
fn validate_multi_worker_topologies<T: Timestamp>(dataflows: &[LogicalDataflow<T>]) -> Result<()> {
    if dataflows.len() <= 1 {
        return Ok(());
    }

    let ref_df = &dataflows[0];
    let ref_graph = ref_df.graph();
    let mut ref_ops: Vec<&OperatorInfo> = ref_graph.operators().collect();
    ref_ops.sort_by_key(|op| op.index);
    let ref_edges = ref_graph.edges();
    let ref_feedback_count = ref_graph.feedback_edges().len();
    let ref_inputs = ref_df.input_names();
    let ref_outputs = ref_df.output_names();

    for (i, df) in dataflows.iter().enumerate().skip(1) {
        let graph = df.graph();

        // Operator count.
        let mut ops: Vec<&OperatorInfo> = graph.operators().collect();
        ops.sort_by_key(|op| op.index);
        if ops.len() != ref_ops.len() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {i} has {} operators but worker 0 has {}",
                ops.len(),
                ref_ops.len()
            ))));
        }

        // Operator names, stages, and port counts must match at each index.
        for (j, (a, b)) in ref_ops.iter().zip(ops.iter()).enumerate() {
            if a.name != b.name {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {i} operator {j} is named '{}' but worker 0 has '{}'",
                    b.name, a.name
                ))));
            }
            if a.stage_id != b.stage_id {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {i} operator {j} ('{}') has stage {:?} but worker 0 has {:?}",
                    a.name, b.stage_id, a.stage_id
                ))));
            }
            if a.input_count != b.input_count || a.output_count != b.output_count {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {i} operator {j} ('{}') has {}/{} in/out ports but worker 0 has {}/{}",
                    a.name, b.input_count, b.output_count, a.input_count, a.output_count
                ))));
            }
        }

        // Edge count and endpoints.
        let edges = graph.edges();
        if edges.len() != ref_edges.len() {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {i} has {} edges but worker 0 has {}",
                edges.len(),
                ref_edges.len()
            ))));
        }
        for (j, (a, b)) in ref_edges.iter().zip(edges.iter()).enumerate() {
            if a.source != b.source || a.target != b.target {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "worker {i} edge {j} has {:?}->{:?} but worker 0 has {:?}->{:?}",
                    b.source, b.target, a.source, a.target
                ))));
            }
        }

        // Feedback edges.
        if graph.feedback_edges().len() != ref_feedback_count {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {i} has {} feedback edges but worker 0 has {ref_feedback_count}",
                graph.feedback_edges().len()
            ))));
        }

        // Input/output port names.
        let inputs = df.input_names();
        if inputs != ref_inputs {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {i} has different input ports than worker 0: \
                 expected {ref_inputs:?}, got {inputs:?}"
            ))));
        }
        let outputs = df.output_names();
        if outputs != ref_outputs {
            return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                "worker {i} has different output ports than worker 0: \
                 expected {ref_outputs:?}, got {outputs:?}"
            ))));
        }
    }
    Ok(())
}

/// Validates that every stage with explicit parallelism runs on all
/// `num_workers` workers.
///
/// This validation is used where every stage must run on every worker:
/// [`spawn_multi`](RuntimeHandle::spawn_multi) with
/// [`SpawnOptions::per_stage_parallelism(false)`](SpawnOptions::per_stage_parallelism)
/// and without auto-parallelism, [`spawn_cluster`](RuntimeHandle::spawn_cluster),
/// and `SimpleRuntime::spawn_multi`. Stages without explicit parallelism
/// (None) run on every worker and are always valid.
///
/// For heterogeneous parallelism (stage A on M workers, stage B on N), use
/// [`spawn_multi`](RuntimeHandle::spawn_multi) with per-stage parallelism
/// (the default).
fn validate_stage_parallelism<T: Timestamp>(
    dataflow: &LogicalDataflow<T>,
    num_workers: usize,
) -> Result<()> {
    let stages = dataflow.stages();
    if stages.is_empty() {
        return Ok(());
    }

    for stage in stages {
        if let Some(parallelism) = stage.parallelism {
            if parallelism != num_workers {
                return Err(Error::Runtime(RuntimeError::InvalidConfig(format!(
                    "stage {} has explicit parallelism {} but every stage runs on all {} \
                     workers here. For different parallelism per stage, use \
                     `RuntimeHandle::spawn_multi` with \
                     `SpawnOptions::per_stage_parallelism(true)` (the default); clusters and \
                     `SimpleRuntime::spawn_multi` need every explicit parallelism to equal \
                     the total worker count.",
                    stage.id.0, parallelism, num_workers
                ))));
            }
        }
    }

    Ok(())
}

/// The node name of a dataflow that runs in this process only, in the
/// flight recorder's dumps.
#[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
const LOCAL_NODE: &str = "local";

/// Materialize a LogicalDataflow into a ready-to-run DataflowExecutor.
///
/// If `wake_handle` is provided, the executor uses it (shared with InputSenders
/// and CancellationTokens). Otherwise a fresh one is created internally.
///
/// Automatically enables fused activation (topological operator ordering) for
/// reduced scheduling overhead.
#[allow(clippy::too_many_arguments)]
fn materialize_executor<T: Timestamp>(
    dataflow: &mut LogicalDataflow<T>,
    plan: &PhysicalPlan,
    cancel: CancellationToken,
    wake_handle: Option<WakeHandle>,
    worker_context: WorkerContext,
    progress: WorkerProgress<T>,
    timeline_start_time: Option<std::time::Instant>,
    progress_reporters: Option<Arc<dyn std::any::Any + Send + Sync>>,
) -> Result<DataflowExecutor<T>> {
    #[cfg(feature = "transport")]
    let checked = match &progress {
        WorkerProgress::Checked { tasks, .. } => Some(tasks),
        WorkerProgress::Legacy(_) => None,
    };
    let executor_config = ExecutorConfig {
        max_activations_per_step: 1024,
        max_idle_sweeps: dataflow.max_idle_sweeps.unwrap_or(64),
        max_sweeps_per_poll: 64,
        catch_panics: dataflow.catch_panics,
        collect_metrics: dataflow.collect_metrics,
        drain_timeout: dataflow.drain_timeout,
        stopped_peer_grace: ExecutorConfig::default().stopped_peer_grace,
        channel_metrics_collectors: dataflow.channel_metrics_collectors.clone(),
        activation_timeline: dataflow.activation_timeline,
        frontier_timeline: dataflow.frontier_timeline,
        transfer_timeline: dataflow.transfer_timeline,
        min_activation_duration: dataflow.min_activation_duration,
        max_timeline_events: dataflow.max_timeline_events,
        timeline_start_time,
    };
    let mut worker_subgraph_builder = dataflow.subgraph_builder.clone();
    // Progress edges are the materialized graph's data edges (P-8), each in
    // its progress scope and counted with the plan's multiplicity (R35).
    worker_subgraph_builder.assign_graph(&dataflow.graph, Some(plan))?;
    #[cfg(feature = "transport")]
    if checked.is_some() {
        worker_subgraph_builder
            .record_checked_edge_capacities(&dataflow.graph, &dataflow.channel_factories);
    }
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let check_oracle = dataflow.check.clone();
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let check: crate::progress::CheckCtx = check_oracle.as_ref().map(|oracle| {
        let names: Vec<(usize, String)> = dataflow
            .graph
            .operators()
            .map(|op| (op.index, op.name.clone()))
            .collect();
        oracle.register_names(names.clone());
        oracle
            .ctx(worker_context.worker_index())
            .with_scopes(&dataflow.check_scopes, &names)
    });
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    if let Some(ctx) = &check {
        worker_subgraph_builder.attach_check_reporters(ctx);
    }
    #[cfg(not(any(debug_assertions, feature = "progress-check")))]
    let check: crate::progress::CheckCtx = ();
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let check_ctx = check.clone();
    let progress_reporters = progress_reporters.or_else(|| {
        Some(
            Arc::new(worker_subgraph_builder.materialization_reporters())
                as Arc<dyn std::any::Any + Send + Sync>,
        )
    });

    let mut executor: DataflowExecutor<T> = DataflowExecutor::materialize(
        &dataflow.graph,
        plan,
        &mut dataflow.operator_factories,
        &mut dataflow.channel_factories,
        executor_config,
        cancel,
        wake_handle,
        worker_context,
        progress_reporters,
        check,
        #[cfg(feature = "transport")]
        checked,
    )?;
    traced! {
        if let Some((id, node)) = &dataflow.trace_site {
            executor.set_trace(crate::progress::trace::worker(
                *id,
                node,
                worker_context.worker_index(),
                worker_context.num_workers(),
            ));
            let graph = &dataflow.graph;
            let edges = graph.edges();
            crate::progress::trace::describe_graph(
                *id,
                graph.operators().map(|op| (op.index, op.name.clone())),
                edges
                    .iter()
                    .chain(graph.feedback_edges().iter())
                    .enumerate()
                    .map(|(index, edge)| {
                        (
                            index,
                            (edge.source.operator_index, edge.source.slot_index),
                            (edge.target.operator_index, edge.target.slot_index),
                        )
                    }),
            );
        }
    }

    // Enable stage-task scheduling if stages were inferred.
    // This groups operators by stage and activates them in fused topological
    // order within each stage task, reducing scheduling overhead.
    // (The progress checker's conformance matrix may force a strategy.)
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    let forced = match dataflow.check_activation {
        Some(crate::progress::check::Activation::Unfused) => true,
        Some(crate::progress::check::Activation::Fused) => {
            executor.enable_fusion_from_graph(&dataflow.graph)?;
            true
        }
        Some(crate::progress::check::Activation::StageTasks) => {
            executor.enable_stage_tasks(&dataflow.stages);
            true
        }
        None => false,
    };
    #[cfg(not(any(debug_assertions, feature = "progress-check")))]
    let forced = false;
    if !forced {
        if !dataflow.stages.is_empty() {
            executor.enable_stage_tasks(&dataflow.stages);
        } else {
            // Fallback: enable whole-graph fused activation.
            if let Err(_e) = executor.enable_fusion_from_graph(&dataflow.graph) {
                #[cfg(feature = "tracing")]
                tracing::debug!("Fused activation disabled: {_e}");
            }
        }
    }

    // Build and attach progress tracker. A multi-worker dataflow's tracker
    // is attached to cross-worker progress channels, so it broadcasts its
    // changes to peers and absorbs theirs: every worker's view covers the
    // whole graph and every worker.
    let mut tracker = worker_subgraph_builder.try_build()?;
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    if let (Some(oracle), Some(ctx)) = (check_oracle, &check_ctx) {
        tracker.attach_check(oracle, worker_context.worker_index(), "worker tracker");
        tracker.attach_check_children(ctx, "worker tracker");
    }
    match progress {
        WorkerProgress::Legacy(Some(channels)) => tracker.set_progress_channels(channels)?,
        WorkerProgress::Legacy(None) => {}
        #[cfg(feature = "transport")]
        WorkerProgress::Checked { channels, tasks } => {
            tracker.set_checked_progress_channels(
                channels,
                &tasks,
                executor.wake_handle(),
                worker_context,
            )?;
            executor.prepare_checked_frontiers(&tasks, &mut tracker)?;
        }
    }
    // A4: every initial capability is seeded once per worker running its
    // operator; nothing initial is broadcast.
    #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
    let recording = crate::progress::trace::enter(&executor.trace_recorder());
    tracker.initialize_for_plan(plan, Some(&dataflow.graph), worker_context.worker_index())?;
    #[cfg(any(debug_assertions, feature = "progress-check", feature = "test-utils"))]
    drop(recording);
    // Injected accounting faults (a test knob): committed with this worker's
    // first commit, as if the operator had consumed records no channel
    // delivered.
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    for (worker, operator, input, time, diff) in &dataflow.check_faults {
        if *worker != worker_context.worker_index() {
            continue;
        }
        let op = dataflow
            .graph
            .operators()
            .find(|op| &op.name == operator)
            .map(|op| op.index);
        if let Some(ledger) = op
            .and_then(|op| tracker.operator_progress(op))
            .and_then(|progress| progress.consumed.get(*input))
        {
            ledger.update(time.clone(), -*diff);
        }
    }
    executor.set_progress_tracker(tracker);

    // Register probes. Each worker that runs a probed operator attaches its
    // own writer to the probe, which expects one writer per such worker
    // (`PhysicalPlan::probe_writers`); a probe shared by several workers
    // (build-once-materialize-N) reports the monotone meet of their views
    // (see `dataflow::probe`).
    for registration in &dataflow.probes {
        if plan.runs(worker_context.worker_index(), registration.operator) {
            executor.register_probe(registration, plan.probe_writers(registration.operator))?;
        }
    }

    Ok(executor)
}

/// Returns the number of available CPUs (minimum 1).
fn num_cpus() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Runs `f` on its own thread; the test fails if it takes over 30 s, so a
    /// dataflow that never completes fails instead of hanging.
    fn within<R: Send + 'static>(what: &str, f: impl FnOnce() -> R + Send + 'static) -> R {
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let _ = tx.send(f());
        });
        rx.recv_timeout(std::time::Duration::from_secs(30))
            .unwrap_or_else(|_| panic!("{what}: did not finish within 30 s"))
    }

    #[test]
    fn create_default_runtime() {
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        assert!(!rt.is_shutdown());
        assert_eq!(rt.name(), "instancy");
    }

    #[test]
    fn custom_runtime_config() {
        let config = RuntimeConfig {
            worker_threads: 2,
            schedule_policy: None,
            name: "test-runtime".to_string(),
            ..Default::default()
        };
        let rt = RuntimeHandle::new(config).unwrap();
        assert_eq!(rt.name(), "test-runtime");
        assert!(!rt.is_shutdown());
    }

    #[test]
    fn shutdown_cancels_token() {
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            schedule_policy: None,
            name: "shutdown-test".to_string(),
            ..Default::default()
        })
        .unwrap();
        assert!(!rt.is_shutdown());
        rt.shutdown();
        assert!(rt.is_shutdown());
        assert!(rt.cancel_token().is_cancelled());
    }

    #[test]
    fn multiple_isolated_runtimes() {
        let rt1 = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            schedule_policy: None,
            name: "rt1".to_string(),
            ..Default::default()
        })
        .unwrap();
        let rt2 = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            schedule_policy: None,
            name: "rt2".to_string(),
            ..Default::default()
        })
        .unwrap();

        // Shutting down rt1 doesn't affect rt2
        rt1.shutdown();
        assert!(rt1.is_shutdown());
        assert!(!rt2.is_shutdown());
    }

    #[cfg(feature = "transport")]
    #[tokio::test]
    async fn checked_worker_retries_output_without_replaying_steps() {
        use std::num::NonZeroUsize;
        use std::sync::atomic::Ordering;
        use std::time::Duration;

        use crate::communication::checked_budget::CheckedBudget;
        use crate::communication::checked_tasks::CheckedTaskOwner;
        use crate::dataflow::CheckedNotifyEvent;
        use crate::dataflow::operators::output::OutputEvent;

        let runtime = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 0).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 0).unwrap();
        let builder = DataflowBuilder::<u64>::new("checked worker");
        let calls = Arc::new(AtomicUsize::new(0));
        let callback_calls = Arc::clone(&calls);
        builder
            .input::<u64>("in")
            .unwrap()
            .with_capacity(1)
            .unwrap()
            .unary_notify_checked("check", 1, NonZeroUsize::MIN, move |event, out| {
                callback_calls.fetch_add(1, Ordering::SeqCst);
                match event {
                    CheckedNotifyEvent::Input(&0, [value]) => {
                        out.notify()?;
                        out.notify()?;
                        out.push(*value)
                    }
                    CheckedNotifyEvent::Notification(&0) => out.push(99),
                    _ => panic!("unexpected callback event"),
                }
            })
            .with_capacity(1)
            .unwrap()
            .output("out")
            .unwrap();
        let mut dataflow = builder.build().unwrap();
        let plan = PhysicalPlan::single(&dataflow.graph, &dataflow.stages).unwrap();
        let (mut spawned, mut executor, _notifier, _pumps) = runtime
            .prepare_worker_deferred(
                &mut dataflow,
                &plan,
                ChannelMode::Async,
                WorkerContext::single(),
                WorkerProgress::Checked {
                    channels: WorkerProgressChannels {
                        senders: vec![None],
                        receivers: vec![None],
                    },
                    tasks: owner.tasks(),
                },
                None,
                None,
                None,
                None,
            )
            .unwrap();
        let input = spawned.take_async_input::<u64>("in").unwrap();
        let mut output = spawned.take_async_output::<u64>("out").unwrap();
        let metadata_after_setup = budget.snapshot().metadata_used;
        tokio::time::timeout(Duration::from_secs(5), async {
            // Fill the caller slot, pending egress, and the local pipe.
            for value in 1..=4 {
                input.send(0, vec![value]).await.unwrap();
                let mut cx = Context::from_waker(Waker::noop());
                assert!(executor.as_mut().poll(&mut cx).is_pending());
            }
            assert_eq!(calls.load(Ordering::SeqCst), 4);
            assert_eq!(budget.snapshot().metadata_used, metadata_after_setup);
            let before = budget.snapshot().decoded_used;
            let first = output.try_recv().expect("checked caller slot is full");
            assert!(budget.snapshot().decoded_used < before);

            input.advance_to(1).await.unwrap();
            input.close();
            let exec_budget = budget.clone();
            let (done, events) = tokio::join!(
                async move {
                    let done = executor.as_mut().await;
                    assert_eq!(exec_budget.snapshot().metadata_used, metadata_after_setup);
                    drop(executor);
                    done
                },
                async {
                    let mut events = vec![first];
                    while let Some(event) = output.recv().await {
                        events.push(event);
                    }
                    events
                }
            );
            assert!(done.unwrap());
            assert_eq!(calls.load(Ordering::SeqCst), 5);
            assert_eq!(
                events,
                [1, 2, 3, 4, 99].map(|value| OutputEvent::data(0, vec![value])),
            );
            assert_eq!(budget.snapshot().decoded_used, 0);
        })
        .await
        .expect("checked worker did not drain");
    }

    /// Size a two-peer, two-workers-per-node, two-exchange, 12-remote-route
    /// topology (48-byte tuple records, u64 timestamps) against a 128 KiB
    /// native slice so 128 KiB remains for caller state inside a 256 KiB grant.
    #[cfg(feature = "transport")]
    #[tokio::test]
    async fn checked_two_exchange_topology_fits_half_of_256_kib_grant() {
        use std::collections::HashMap;
        use std::num::NonZeroUsize;
        use std::sync::atomic::AtomicBool;
        use std::time::Duration;

        use crate::communication::checked_budget::{BudgetClass, CheckedBudget, FRAME_SLOT_BYTES};
        use crate::communication::checked_tasks::CheckedTaskOwner;
        use crate::communication::checked_transport::CheckedSession;
        use crate::communication::transport_session::{
            ChannelRegistration, PeerConnection, data_channel_id, progress_channel_id,
        };
        use crate::dataflow::CheckedNotifyEvent;
        use crate::dataflow::channels::exchange_channel::{
            CheckedMaterializerParams, NetworkMaterializerParams,
        };
        use crate::dataflow::id::DataflowId;
        use crate::execute::{ClusterTopology, NodeConfig};
        use crate::progress::network_progress::{
            CheckedProgressParams, DEFAULT_MAX_BATCH_SIZE, ProgressCodecs,
            create_checked_network_progress_channels,
        };

        type Wire = (i128, (i64, (u8, f64)));
        type OutputRow = (Option<i64>, (i64, Option<f64>), Option<f64>);

        const TOTAL_GRANT: usize = 256 * 1024;
        const NATIVE_SLICE: usize = 128 * 1024;
        const LOCAL_GROUPS: usize = 11;
        const GLOBAL_GROUPS: usize = 44;
        const MAX_CONTROL: usize = 160;
        const MAX_FRAME: usize = 2048;

        let topology = ClusterTopology::multi_node(vec![
            NodeConfig::new("node-a", 2),
            NodeConfig::new("node-b", 2),
        ])
        .unwrap();
        let total_workers = topology.total_workers();
        let (local_start, local_end) = topology.worker_range("node-a").unwrap();
        let (peer_start, peer_end) = topology.worker_range("node-b").unwrap();

        let mut registrations = Vec::new();
        for src in peer_start..peer_end {
            for dst in local_start..local_end {
                registrations.push(ChannelRegistration {
                    peer_node_id: "node-b".into(),
                    channel_id: progress_channel_id(src, dst, total_workers).unwrap(),
                });
                for edge_order in 0..2 {
                    registrations.push(ChannelRegistration {
                        peer_node_id: "node-b".into(),
                        channel_id: data_channel_id(edge_order, src, dst, total_workers).unwrap(),
                    });
                }
            }
        }
        assert_eq!(registrations.len(), 12);

        let essential = CheckedSession::essential_reserve(1, registrations.len(), MAX_CONTROL)
            .expect("essential reserve");
        let budget =
            CheckedBudget::new(NonZeroUsize::new(NATIVE_SLICE).unwrap(), essential).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 8).unwrap();
        let tasks = owner.tasks();
        let tokio_handle = tokio::runtime::Handle::current();
        let dataflow_id = DataflowId::new();

        let (local_stream, _peer_stream) = tokio::io::duplex(4096);
        let (reader, writer) = tokio::io::split(local_stream);
        let (session, mut receivers) = CheckedSession::new(
            dataflow_id,
            vec![PeerConnection {
                node_id: "node-b".into(),
                reader,
                writer,
            }],
            &registrations,
            MAX_FRAME,
            MAX_CONTROL,
            &tasks,
            &tokio_handle,
        )
        .unwrap();
        let session = Arc::new(session);

        let wakes: Vec<WakeHandle> = (0..total_workers).map(|_| WakeHandle::new()).collect();
        budget
            .install_wakes(&wakes[local_start..local_end])
            .unwrap();
        let (mut progress_channels, _progress_handles) = create_checked_network_progress_channels(
            CheckedProgressParams {
                session: Arc::clone(&session),
                tasks: tasks.clone(),
                receivers: &mut receivers,
                local_worker_range: (local_start, local_end),
                remote_peers: &[("node-b".into(), peer_start, peer_end)],
                num_workers: total_workers,
                wakes: &wakes,
                max_batch_size: DEFAULT_MAX_BATCH_SIZE,
                runtime: &tokio_handle,
            },
            ProgressCodecs::<u64>::flat(),
        )
        .unwrap();

        let build_pipeline = || {
            let b = DataflowBuilder::<u64>::new("checked-two-exchange-run");
            b.input::<Arc<u64>>("checked-source")
                .unwrap()
                .with_capacity(1)
                .unwrap()
                .unary_notify_checked(
                    "local-aggregate",
                    LOCAL_GROUPS,
                    NonZeroUsize::MIN,
                    |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, _) => out.notify()?,
                            CheckedNotifyEvent::Notification(_) => {
                                out.push((0i128, (1i64, (1u8, 1.0f64))))?;
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)
                .unwrap()
                .exchange_by_hash("partition-by-key", |r: &Wire| r.0 as u64)
                .with_capacity(1)
                .unwrap()
                .unary_notify_checked(
                    "global-aggregate",
                    GLOBAL_GROUPS,
                    NonZeroUsize::MIN,
                    |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, _) => out.notify()?,
                            CheckedNotifyEvent::Notification(_) => {
                                out.push((0i128, (1i64, (1u8, 1.0f64))))?;
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)
                .unwrap()
                .exchange_by_hash("gather-to-worker0", |_: &Wire| 0)
                .with_capacity(1)
                .unwrap()
                .unary_notify_checked(
                    "ordered-finalize",
                    GLOBAL_GROUPS,
                    NonZeroUsize::MIN,
                    |event, out| {
                        match event {
                            CheckedNotifyEvent::Input(_, _) => out.notify()?,
                            CheckedNotifyEvent::Notification(_) => {
                                let row: OutputRow = (Some(0), (1, Some(1.0)), Some(1.0));
                                out.push(row)?;
                            }
                        }
                        Ok(())
                    },
                )
                .with_capacity(1)
                .unwrap()
                .output("checked-sink")
                .unwrap();
            b.build().unwrap()
        };

        let mut dataflows = vec![build_pipeline(), build_pipeline()];
        let plan = PhysicalPlan::new(
            &dataflows[0].graph,
            &dataflows[0].stages,
            Parallelism::Uniform(4),
        )
        .unwrap();
        let worker_completed: Vec<Arc<AtomicBool>> = (0..total_workers)
            .map(|_| Arc::new(AtomicBool::new(false)))
            .collect();
        let network_creators = std::mem::take(&mut dataflows[0].exchange_network_creators);
        assert_eq!(network_creators.len(), 2);
        for (edge_order, (edge_idx, edge_capacity, creator)) in
            network_creators.into_iter().enumerate()
        {
            let all_factories = creator
                .create(NetworkMaterializerParams {
                    dataflow_id,
                    topology: topology.clone(),
                    local_node_id: "node-a".into(),
                    transport: None,
                    checked: Some(CheckedMaterializerParams {
                        session: Arc::clone(&session),
                        tasks: tasks.clone(),
                        receivers: &mut receivers,
                    }),
                    receivers: HashMap::new(),
                    capacity: edge_capacity,
                    num_workers: total_workers,
                    edge_index: edge_order,
                    wake_handles: wakes.clone(),
                    runtime_handle: tokio_handle.clone(),
                    channel_metrics: None,
                    peer_outboxes: HashMap::new(),
                    inbound_bridges: None,
                    worker_completed: worker_completed.clone(),
                })
                .unwrap();
            for (local_idx, factory) in all_factories
                .into_iter()
                .skip(local_start)
                .take(local_end - local_start)
                .enumerate()
            {
                let pos = dataflows[local_idx]
                    .channel_factories
                    .iter()
                    .position(|(idx, _)| *idx == edge_idx)
                    .unwrap();
                dataflows[local_idx].channel_factories[pos].1 = factory;
            }
        }
        for df in &mut dataflows {
            df.exchange_creators.clear();
            df.exchange_network_creators.clear();
        }

        let runtime = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        let mut prepared = Vec::new();
        for (local_idx, mut df) in dataflows.into_iter().enumerate() {
            let global_idx = local_start + local_idx;
            let channels = progress_channels.remove(0);
            prepared.push(
                runtime
                    .prepare_worker_deferred(
                        &mut df,
                        &plan,
                        ChannelMode::Async,
                        WorkerContext::new(global_idx, total_workers).unwrap(),
                        WorkerProgress::Checked {
                            channels,
                            tasks: tasks.clone(),
                        },
                        Some(wakes[global_idx].clone()),
                        None,
                        None,
                        None,
                    )
                    .unwrap(),
            );
        }

        // Reserve headroom for the output-EOF watch and 3 cluster supervisor
        // tasks (dispatcher, worker observer, lifecycle) before opening windows.
        let _supervisor_reserve = budget
            .try_reserve(4_352 + 3 * 1_536, BudgetClass::Metadata)
            .unwrap();
        session.initialize_receive_windows().unwrap();

        // Verify all seven dynamic shares fit a full 44-record Wire frame and
        // progress traffic simultaneously while leaving 128 KiB for caller state.
        let required_wire_frame = 13 + GLOBAL_GROUPS * 33 + FRAME_SLOT_BYTES;
        let required_decoded_batch = GLOBAL_GROUPS * std::mem::size_of::<Wire>() + 128;
        let required_scratch = GLOBAL_GROUPS * std::mem::size_of::<Wire>();
        let required_progress_frame = 45 + FRAME_SLOT_BYTES;
        let required_progress_decoded = 17 * 40;

        let snap = budget.snapshot();
        assert!(
            budget.maximum(BudgetClass::Normal) >= required_wire_frame,
            "normal={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::Normal),
            required_wire_frame,
        );
        assert!(
            budget.maximum(BudgetClass::Inbound) >= required_wire_frame,
            "inbound={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::Inbound),
            required_wire_frame,
        );
        assert!(
            budget.maximum(BudgetClass::Scratch) >= required_scratch,
            "scratch={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::Scratch),
            required_scratch,
        );
        assert!(
            budget.maximum(BudgetClass::Decoded) >= required_decoded_batch,
            "decoded={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::Decoded),
            required_decoded_batch,
        );
        assert!(
            budget.maximum(BudgetClass::Progress) >= required_progress_frame,
            "progress={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::Progress),
            required_progress_frame,
        );
        assert!(
            budget.maximum(BudgetClass::ProgressInbound) >= required_progress_frame,
            "progress_in={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::ProgressInbound),
            required_progress_frame,
        );
        assert!(
            budget.maximum(BudgetClass::ProgressDecoded) >= required_progress_decoded,
            "progress_dec={} < required={}, snap={snap:?}",
            budget.maximum(BudgetClass::ProgressDecoded),
            required_progress_decoded,
        );
        assert_eq!(TOTAL_GRANT - NATIVE_SLICE, 128 * 1024);

        drop(prepared);
        drop(_peer_stream);
        owner.close();
        let _ = owner
            .join_until(tokio::time::Instant::now() + Duration::from_secs(2))
            .await;
    }

    #[cfg(feature = "transport")]
    #[tokio::test]
    async fn spawn_cluster_async_can_be_awaited_with_dedicated_and_shared_transport() {
        use std::collections::HashMap;

        use crate::communication::cluster_transport::ClusterSpawnTransport;
        use crate::communication::transport_session::PeerConnection;
        use crate::execute::ClusterTopology;

        fn build(builder: &mut DataflowBuilder<u64>) -> Result<()> {
            builder.input::<i32>("data").unwrap().output("out").unwrap();
            Ok(())
        }

        let tokio_handle = tokio::runtime::Handle::current();

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let dedicated_connections: Vec<
            PeerConnection<tokio::io::DuplexStream, tokio::io::DuplexStream>,
        > = Vec::new();
        let dedicated = rt
            .spawn_cluster_async(
                "async-dedicated",
                ClusterTopology::single_node(1),
                "local",
                DataflowId::new(),
                ClusterSpawnTransport::dedicated(dedicated_connections, 1024),
                std::time::Duration::from_secs(1),
                build,
                &tokio_handle,
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(dedicated.local_worker_range(), (0, 1));
        assert_eq!(dedicated.total_workers(), 1);
        rt.shutdown_async().await;
        drop(dedicated);

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..RuntimeConfig::default()
        })
        .unwrap();
        let shared = rt
            .spawn_cluster_async(
                "async-shared",
                ClusterTopology::single_node(1),
                "local",
                DataflowId::new(),
                ClusterSpawnTransport::shared(Arc::new(HashMap::new()), 1024),
                std::time::Duration::from_secs(1),
                build,
                &tokio_handle,
                SpawnOptions::new(),
            )
            .await
            .unwrap();
        assert_eq!(shared.local_worker_range(), (0, 1));
        assert_eq!(shared.total_workers(), 1);
        rt.shutdown_async().await;
        drop(shared);
    }

    // --- SimpleRuntime tests ---

    #[test]
    fn simple_runtime_run_source_pipeline() {
        use crate::dataflow::DataflowBuilder;

        let builder = DataflowBuilder::<u64>::new("rt_run");
        let port = builder
            .source("nums", vec![(0u64, vec![1i32, 2, 3])])
            .map("double", |_t, x| x * 2)
            .output("results")
            .unwrap();
        let dataflow = builder.build().unwrap();

        SimpleRuntime::new().run(dataflow).unwrap();

        let c = port.collector();
        let r = c.lock().unwrap();
        assert_eq!(r[0].1, vec![2, 4, 6]);
    }

    #[test]
    fn simple_runtime_rejects_input_ports_on_run() {
        use crate::dataflow::DataflowBuilder;

        let builder = DataflowBuilder::<u64>::new("reject_test");
        let _ = builder.input::<i32>("data").unwrap().output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let result = SimpleRuntime::new().run(dataflow);
        assert!(result.is_err());
        assert!(format!("{}", result.unwrap_err()).contains("input ports"));
    }

    #[test]
    fn simple_runtime_spawn_pipeline() {
        use crate::dataflow::DataflowBuilder;

        let builder = DataflowBuilder::<u64>::new("rt_spawn");
        let input = builder.input::<i32>("data").unwrap();
        input.map("inc", |_t, x| x + 1).output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = SimpleRuntime::new().spawn(dataflow).unwrap();
        let sender = handle.take_input::<i32>("data").unwrap();
        sender.send(0, vec![10, 20]).unwrap();
        sender.close();

        let receiver = handle.take_output::<i32>("out").unwrap();
        let results = receiver.collect_data();
        assert_eq!(results[0].1, vec![11, 21]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn simple_runtime_cancel_propagates() {
        use crate::dataflow::DataflowBuilder;

        let rt = SimpleRuntime::new();
        let builder = DataflowBuilder::<u64>::new("cancel_rt");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let handle = rt.spawn(dataflow).unwrap();
        // Cancel via the runtime's token
        rt.cancel_token().cancel();
        // Should not hang
        let _ = handle.join_blocking();
    }

    // --- RuntimeHandle execution tests ---

    #[test]
    fn runtime_handle_run_basic() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("rt_run");
        builder
            .source("nums", vec![(0u64, vec![1i32, 2, 3])])
            .map("double", |_t, x| x * 2)
            .output("results")
            .unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let receiver = handle.take_output::<i32>("results").unwrap();
        let results = receiver.collect_data();
        assert_eq!(results[0].1, vec![2, 4, 6]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn runtime_handle_spawn_basic() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("rt_spawn");
        let input = builder.input::<i32>("data").unwrap();
        input
            .map("double", |_t, x| x * 2)
            .output("results")
            .unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let sender = handle.take_input::<i32>("data").unwrap();
        sender.send(0u64, vec![10, 20]).unwrap();
        sender.close();

        let receiver = handle.take_output::<i32>("results").unwrap();
        let results = receiver.collect_data();
        assert_eq!(results[0].1, vec![20, 40]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn runtime_handle_shutdown_cancels() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("rt_cancel");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        rt.shutdown();
        // Should complete (cancelled), not hang
        let _ = handle.join_blocking();
    }

    #[test]
    fn runtime_handle_multiple_dataflows() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        for i in 0..3 {
            let builder = DataflowBuilder::<u64>::new(format!("df_{i}"));
            builder
                .source("data", vec![(0u64, vec![i])])
                .output("out")
                .unwrap();
            let dataflow = builder.build().unwrap();
            rt.spawn(dataflow, SpawnOptions::default())
                .unwrap()
                .join_blocking()
                .unwrap();
        }
    }

    #[test]
    fn runtime_handle_spawn_accepts_input_ports() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("spawn_with_inputs");
        let input = builder.input::<i32>("x").unwrap();
        input.map("inc", |_t, x| x + 1).output("y").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let sender = handle.take_input::<i32>("x").unwrap();
        sender.send(0, vec![1, 2, 3]).unwrap();
        sender.close();

        let receiver = handle.take_output::<i32>("y").unwrap();
        let results = receiver.collect_data();
        assert_eq!(results[0].1, vec![2, 3, 4]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn dataflow_completion_future_poll() {
        use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};

        // Create a minimal waker for manual polling
        fn noop_raw_waker() -> RawWaker {
            fn no_op(_: *const ()) {}
            fn clone(p: *const ()) -> RawWaker {
                RawWaker::new(p, &VTABLE)
            }
            const VTABLE: RawWakerVTable = RawWakerVTable::new(clone, no_op, no_op, no_op);
            RawWaker::new(std::ptr::null(), &VTABLE)
        }
        let waker = unsafe { Waker::from_raw(noop_raw_waker()) };
        let mut cx = Context::from_waker(&waker);

        let (mut completion, notifier) = DataflowCompletion::new();

        // Before completion, polling returns Pending
        let pinned = Pin::new(&mut completion);
        assert!(matches!(pinned.poll(&mut cx), Poll::Pending));

        // After notifier signals, polling returns Ready
        notifier.complete(Ok(true));

        let pinned = Pin::new(&mut completion);
        match pinned.poll(&mut cx) {
            Poll::Ready(Ok(())) => {} // expected
            other => panic!("expected Ready(Ok(())), got {:?}", other),
        }
    }

    #[test]
    fn dataflow_completion_notifier_drop_signals_error() {
        // If the notifier is dropped without calling complete(),
        // the future should resolve to an error (panic safety).
        let (completion, notifier) = DataflowCompletion::new();
        drop(notifier);

        let result = completion.wait();
        assert!(result.is_err());
        assert!(format!("{}", result.unwrap_err()).contains("unexpectedly"));
    }

    #[test]
    fn completion_publication_releases_resources_and_cancels_only_on_failure() {
        for failed in [false, true] {
            let (completion, mut notifier) = DataflowCompletion::new();
            let shared = Arc::downgrade(&completion.shared);
            let token = CancellationToken::new();
            notifier.cancel_on_failure(token.clone());
            let result = if failed {
                Err(Error::ChannelClosed)
            } else {
                Ok(true)
            };
            notifier.complete(result);
            assert_eq!(token.is_cancelled(), failed);
            assert_eq!(completion.wait().is_err(), failed);
            assert!(
                shared.upgrade().is_none(),
                "published notifier must not leak completion state"
            );
        }
    }

    #[test]
    fn dropped_notifier_cancels_failed_execution_without_a_join_waiter() {
        let (completion, mut notifier) = DataflowCompletion::new();
        let token = CancellationToken::new();
        notifier.cancel_on_failure(token.clone());
        drop(notifier);
        assert!(token.is_cancelled());
        assert!(completion.wait().is_err());
    }

    #[tokio::test]
    async fn dataflow_completion_await_async() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("await_test");
        builder
            .source("nums", vec![(0u64, vec![1i32, 2, 3])])
            .output("out")
            .unwrap();
        let dataflow = builder.build().unwrap();

        // Exercise the async completion path: .await on DataflowCompletion
        let handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        handle.join().await.unwrap();
    }

    #[test]
    fn spawned_dataflow_drop_without_join_cancels() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("drop_cancel");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        // Drop without calling join() — should cancel and not hang
        let _handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        // handle dropped here — cancellation + detach, no blocking
    }

    #[tokio::test]
    async fn spawn_async_roundtrip() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("async_roundtrip");
        let input = builder.input::<i32>("data").unwrap();
        input.map("mul10", |_t, x| x * 10).output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt
            .spawn(dataflow, SpawnOptions::new().io_mode(IoMode::Async))
            .unwrap();
        let sender = handle.take_async_input::<i32>("data").unwrap();
        let mut receiver = handle.take_async_output::<i32>("out").unwrap();

        sender.send(0, vec![1, 2, 3]).await.unwrap();
        sender.advance_to(0).await.unwrap();
        sender.close();

        let results = receiver.collect_data().await;
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].0, 0);
        let mut vals = results[0].1.clone();
        vals.sort();
        assert_eq!(vals, vec![10, 20, 30]);

        handle.join().await.unwrap();
    }

    #[tokio::test]
    async fn sync_take_on_async_port_gives_helpful_error() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("cross_mode_err");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt
            .spawn(dataflow, SpawnOptions::new().io_mode(IoMode::Async))
            .unwrap();

        // Using sync take_input on an async-wired port should give a helpful error
        let err = handle.take_input::<i32>("data").unwrap_err();
        assert!(
            format!("{err}").contains("IoMode::Async"),
            "error should hint at async mode: {err}"
        );

        let err = handle.take_output::<i32>("out");
        assert!(err.is_err());
        let msg = format!("{}", err.err().unwrap());
        assert!(
            msg.contains("IoMode::Async"),
            "error should hint at async mode: {msg}"
        );
    }

    #[tokio::test]
    async fn spawn_async_multiple_timestamps() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("async_multi_ts");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt
            .spawn(dataflow, SpawnOptions::new().io_mode(IoMode::Async))
            .unwrap();
        let sender = handle.take_async_input::<i32>("data").unwrap();
        let mut receiver = handle.take_async_output::<i32>("out").unwrap();

        sender.send(0, vec![10, 20]).await.unwrap();
        sender.send(1, vec![30, 40]).await.unwrap();
        sender.advance_to(1).await.unwrap();
        sender.close();

        let results = receiver.collect_data().await;
        assert!(!results.is_empty()); // may be batched
        let all_data: Vec<i32> = results.into_iter().flat_map(|(_, d)| d).collect();
        let mut sorted = all_data;
        sorted.sort();
        assert_eq!(sorted, vec![10, 20, 30, 40]);

        handle.join().await.unwrap();
    }

    #[tokio::test]
    async fn async_input_sender_is_clone() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("clone_sender");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt
            .spawn(dataflow, SpawnOptions::new().io_mode(IoMode::Async))
            .unwrap();
        let sender1 = handle.take_async_input::<i32>("data").unwrap();
        let sender2 = sender1.clone();

        // Both clones can send data
        sender1.send(0, vec![1]).await.unwrap();
        sender2.send(0, vec![2]).await.unwrap();
        sender1.advance_to(0).await.unwrap();
        drop(sender1);
        drop(sender2); // channel closes when all clones drop

        let mut receiver = handle.take_async_output::<i32>("out").unwrap();
        let results = receiver.collect_data().await;
        let all_data: Vec<i32> = results.into_iter().flat_map(|(_, d)| d).collect();
        let mut sorted = all_data;
        sorted.sort();
        assert_eq!(sorted, vec![1, 2]);

        handle.join().await.unwrap();
    }

    // -----------------------------------------------------------------------
    // spawn_multi tests
    // -----------------------------------------------------------------------

    #[test]
    fn spawn_multi_single_worker_matches_spawn() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("test", 1, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.map("double", |_t, x| x * 2).output("out").unwrap();
                Ok(())
            })
            .unwrap();

        assert_eq!(multi.num_workers(), 1);
        assert_eq!(multi.name(), "test");

        let sender = multi.take_input::<i32>(0, "data").unwrap();
        sender.send(0, vec![10, 20]).unwrap();
        sender.close();

        let receiver = multi.take_output::<i32>(0, "out").unwrap();
        let results = receiver.collect_data();
        let data: Vec<i32> = results.into_iter().flat_map(|(_, d)| d).collect();
        assert_eq!(data, vec![20, 40]);

        multi.join_blocking().unwrap();
    }

    #[test]
    fn spawn_multi_parallel_workers() {
        let rt = SimpleRuntime::new();
        let num = 4;
        let mut multi = rt
            .spawn_multi("parallel", num, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.map("triple", |_t, x| x * 3).output("out").unwrap();
                Ok(())
            })
            .unwrap();

        assert_eq!(multi.num_workers(), num);

        // Feed different data to each worker.
        let mut senders = Vec::new();
        for i in 0..num {
            let sender = multi.take_input::<i32>(i, "data").unwrap();
            sender.send(0, vec![(i as i32) * 10]).unwrap();
            senders.push(sender);
        }
        for s in senders {
            s.close();
        }

        // Collect results from each worker.
        let mut all_results = Vec::new();
        for i in 0..num {
            let receiver = multi.take_output::<i32>(i, "out").unwrap();
            let results = receiver.collect_data();
            let data: Vec<i32> = results.into_iter().flat_map(|(_, d)| d).collect();
            all_results.push(data);
        }

        assert_eq!(all_results[0], vec![0]); // 0 * 3
        assert_eq!(all_results[1], vec![30]); // 10 * 3
        assert_eq!(all_results[2], vec![60]); // 20 * 3
        assert_eq!(all_results[3], vec![90]); // 30 * 3

        multi.join_blocking().unwrap();
    }

    #[test]
    fn spawn_multi_zero_workers_rejected() {
        let rt = SimpleRuntime::new();
        let result = rt.spawn_multi::<u64, _>("test", 0, |_: &mut DataflowBuilder<u64>| Ok(()));
        assert!(result.is_err());
        let err = match result {
            Err(e) => e,
            Ok(_) => panic!("expected error"),
        };
        assert!(err.to_string().contains("num_workers"));
    }

    #[test]
    fn spawn_multi_cancel_stops_all() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("cancel-test", 3, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        // Take senders to keep workers alive (inputs open).
        let _sender0 = multi.take_input::<i32>(0, "data").unwrap();
        let _sender1 = multi.take_input::<i32>(1, "data").unwrap();
        let _sender2 = multi.take_input::<i32>(2, "data").unwrap();

        multi.cancel();

        // After cancel, join should complete (possibly with cancellation error).
        let result = multi.join_blocking();
        // We accept either Ok or Err (cancellation race).
        let _ = result;
    }

    #[test]
    fn spawn_multi_on_runtime_handle() {
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "pool-test",
                2,
                |builder: &mut DataflowBuilder<u64>| {
                    let input = builder.input::<i32>("data").unwrap();
                    input.map("inc", |_t, x| x + 1).output("out").unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Feed data to worker 0 and 1.
        let s0 = multi.take_input::<i32>(0, "data").unwrap();
        let s1 = multi.take_input::<i32>(1, "data").unwrap();
        s0.send(0, vec![100]).unwrap();
        s1.send(0, vec![200]).unwrap();
        s0.close();
        s1.close();

        let r0 = multi.take_output::<i32>(0, "out").unwrap();
        let r1 = multi.take_output::<i32>(1, "out").unwrap();

        let d0: Vec<i32> = r0.collect_data().into_iter().flat_map(|(_, d)| d).collect();
        let d1: Vec<i32> = r1.collect_data().into_iter().flat_map(|(_, d)| d).collect();

        assert_eq!(d0, vec![101]);
        assert_eq!(d1, vec![201]);

        multi.join_blocking().unwrap();
    }

    #[test]
    fn spawn_multi_join_returns_completion() {
        let rt = SimpleRuntime::new();
        let multi = rt
            .spawn_multi("join-test", 2, |builder: &mut DataflowBuilder<u64>| {
                builder.source::<i32>("src", vec![]);
                Ok(())
            })
            .unwrap();

        let completion = multi.join();
        completion.wait().unwrap();
    }

    #[test]
    fn spawn_multi_worker_out_of_range() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("range-test", 2, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        assert!(multi.take_input::<i32>(5, "data").is_err());
        assert!(multi.take_output::<i32>(5, "out").is_err());

        multi.cancel();
        let _ = multi.join_blocking();
    }

    // -- take_all_* tests --------------------------------------------------

    #[test]
    fn take_all_inputs_returns_all_senders() {
        let rt = SimpleRuntime::new();
        let n = 3;
        let mut multi = rt
            .spawn_multi("all-in", n, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        let senders = multi.take_all_inputs::<i32>("data").unwrap();
        assert_eq!(senders.len(), n);

        // Send distinct data to each worker.
        for (i, s) in senders.iter().enumerate() {
            s.send(0, vec![i as i32 * 10]).unwrap();
        }
        drop(senders);

        // Collect per-worker outputs.
        for i in 0..n {
            let out = multi.take_output::<i32>(i, "out").unwrap();
            let data: Vec<i32> = out
                .collect_data()
                .into_iter()
                .flat_map(|(_, d)| d)
                .collect();
            assert_eq!(data, vec![i as i32 * 10]);
        }

        multi.join_blocking().unwrap();
    }

    #[test]
    fn take_all_outputs_returns_all_receivers() {
        let rt = SimpleRuntime::new();
        let n = 4;
        let mut multi = rt
            .spawn_multi("all-out", n, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("nums").unwrap();
                input
                    .map("double", |_t, x| x * 2)
                    .output("results")
                    .unwrap();
                Ok(())
            })
            .unwrap();

        let senders = multi.take_all_inputs::<i32>("nums").unwrap();
        let receivers = multi.take_all_outputs::<i32>("results").unwrap();
        assert_eq!(receivers.len(), n);

        for (i, s) in senders.iter().enumerate() {
            s.send(0, vec![i as i32 + 1]).unwrap();
        }
        drop(senders);

        for (i, r) in receivers.iter().enumerate() {
            let data: Vec<i32> = r.collect_data().into_iter().flat_map(|(_, d)| d).collect();
            assert_eq!(data, vec![(i as i32 + 1) * 2]);
        }

        multi.join_blocking().unwrap();
    }

    #[test]
    fn take_all_inputs_wrong_type_fails_without_consuming() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("type-err", 2, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        // Wrong type — should fail.
        assert!(multi.take_all_inputs::<String>("data").is_err());

        // Original ports are still available (no partial consumption).
        let senders = multi.take_all_inputs::<i32>("data").unwrap();
        assert_eq!(senders.len(), 2);
        drop(senders);

        multi.cancel();
        let _ = multi.join_blocking();
    }

    #[test]
    fn take_all_outputs_missing_port_fails_without_consuming() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("missing", 2, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        // Port doesn't exist.
        assert!(multi.take_all_outputs::<i32>("nonexistent").is_err());

        // Original ports are still available.
        let receivers = multi.take_all_outputs::<i32>("out").unwrap();
        assert_eq!(receivers.len(), 2);
        drop(receivers);

        multi.cancel();
        let _ = multi.join_blocking();
    }

    #[test]
    fn take_all_inputs_idempotence_fails_after_consumed() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("idem", 2, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        let senders = multi.take_all_inputs::<i32>("data").unwrap();
        assert_eq!(senders.len(), 2);

        // Second call should fail — ports already consumed.
        assert!(multi.take_all_inputs::<i32>("data").is_err());

        drop(senders);
        multi.cancel();
        let _ = multi.join_blocking();
    }

    #[test]
    fn take_all_end_to_end_partitioned_pipeline() {
        let rt = SimpleRuntime::new();
        let n = 4;
        let mut multi = rt
            .spawn_multi("e2e", n, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<String>("words").unwrap();
                input
                    .map("upper", |_t, s: String| s.to_uppercase())
                    .output("results")
                    .unwrap();
                Ok(())
            })
            .unwrap();

        let senders = multi.take_all_inputs::<String>("words").unwrap();
        let receivers = multi.take_all_outputs::<String>("results").unwrap();

        let partitions = [
            vec!["hello".to_string()],
            vec!["world".to_string()],
            vec!["foo".to_string(), "bar".to_string()],
            vec![],
        ];

        for (i, partition) in partitions.iter().enumerate() {
            if !partition.is_empty() {
                senders[i].send(0, partition.clone()).unwrap();
            }
        }
        drop(senders);

        let results: Vec<Vec<String>> = receivers
            .iter()
            .map(|r| r.collect_data().into_iter().flat_map(|(_, d)| d).collect())
            .collect();

        assert_eq!(results[0], vec!["HELLO"]);
        assert_eq!(results[1], vec!["WORLD"]);
        assert_eq!(results[2], vec!["FOO", "BAR"]);
        assert!(results[3].is_empty());

        multi.join_blocking().unwrap();
    }

    #[test]
    fn take_all_async_inputs_on_sync_spawned_returns_error() {
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("mode-err", 2, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.output("out").unwrap();
                Ok(())
            })
            .unwrap();

        // sync-spawned → take_all_async_inputs should fail gracefully (not panic).
        let result = multi.take_all_async_inputs::<i32>("data");
        assert!(result.is_err());

        // Ports should still be available for sync take.
        let senders = multi.take_all_inputs::<i32>("data").unwrap();
        assert_eq!(senders.len(), 2);
        drop(senders);

        multi.cancel();
        let _ = multi.join_blocking();
    }

    // -----------------------------------------------------------------------
    // Exchange channel integration tests
    // -----------------------------------------------------------------------

    #[test]
    fn spawn_multi_exchange_routes_data_between_workers() {
        // 2 workers with exchange: input → exchange(mod 2) → output
        // Even numbers go to worker 0, odd numbers go to worker 1.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_test",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    // Use exchange_by_hash for direct u64 routing (no extra hashing).
                    input
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Get per-worker outputs and inputs.
        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Send data through worker 0's input.
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![10, 11, 12, 13, 14, 15]).unwrap();
        in0.close();

        // Also send through worker 1's input.
        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.send(0u64, vec![20, 21, 22, 23]).unwrap();
        in1.close();

        let (out0, out1) = within("exchange to two workers", move || {
            multi.join_blocking().unwrap();
            (out0.collect_data(), out1.collect_data())
        });

        // Complete timestamped output per destination worker; records are
        // routed by the closure's value modulo the number of workers.
        let mut worker0_data: Vec<(u64, i32)> = out0
            .into_iter()
            .flat_map(|(t, batch)| batch.into_iter().map(move |x| (t, x)))
            .collect();
        worker0_data.sort();

        let mut worker1_data: Vec<(u64, i32)> = out1
            .into_iter()
            .flat_map(|(t, batch)| batch.into_iter().map(move |x| (t, x)))
            .collect();
        worker1_data.sort();

        assert_eq!(
            worker0_data,
            vec![(0, 10), (0, 12), (0, 14), (0, 20), (0, 22)],
            "worker0 got wrong data"
        );
        assert_eq!(
            worker1_data,
            vec![(0, 11), (0, 13), (0, 15), (0, 21), (0, 23)],
            "worker1 got wrong data; worker0 was: {worker0_data:?}"
        );
    }

    #[test]
    fn spawn_multi_exchange_single_worker_passthrough() {
        // With 1 worker, exchange degenerates to a pass-through.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_1w",
                1,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange("by_key", |x: &i32| *x as u64)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out = multi.take_output::<i32>(0, "out").unwrap();
        let inp = multi.take_input::<i32>(0, "data").unwrap();
        inp.send(0u64, vec![1, 2, 3]).unwrap();
        inp.close();

        let out = within("exchange on one worker", move || {
            multi.join_blocking().unwrap();
            out.collect_data()
        });

        // On one worker every record arrives once, at its time.
        let mut results: Vec<(u64, i32)> = out
            .into_iter()
            .flat_map(|(t, batch)| batch.into_iter().map(move |x| (t, x)))
            .collect();
        results.sort();
        assert_eq!(results, vec![(0, 1), (0, 2), (0, 3)]);
    }

    #[test]
    fn spawn_multi_exchange_with_computation() {
        // 2 workers: input → map(double) → exchange(mod 2) → map(+100) → output
        // Tests that computation works both before and after exchange.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_compute",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .map("double", |_t, x| x * 2)
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .map("add100", |_t, x| x + 100)
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Input: [1, 2, 3, 4, 5] → doubled: [2, 4, 6, 8, 10]
        // After exchange(hash % 2): all doubled values are even, so hash % 2 == 0
        // and all route to worker 0.  After +100: [102, 104, 106, 108, 110]
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![1, 2, 3, 4, 5]).unwrap();
        in0.close();

        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.close();

        multi
            .join_blocking()
            .expect("dataflow should complete without error");

        let mut w0: Vec<i32> = out0
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();
        w0.sort();
        let mut w1: Vec<i32> = out1
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();
        w1.sort();

        // All doubled values are even → hash % 2 == 0 → all route to worker 0.
        assert_eq!(w0, vec![102, 104, 106, 108, 110]);
        assert!(w1.is_empty());
    }

    #[test]
    fn spawn_multi_exchange_bidirectional_data() {
        // Both workers send data, exchange redistributes.
        // Tests that data flows correctly in both directions.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_bidir",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "out").unwrap();
        let out1 = multi.take_output::<i32>(1, "out").unwrap();

        // Worker 0 sends [0, 1, 2, 3], worker 1 sends [4, 5, 6, 7].
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![0, 1, 2, 3]).unwrap();
        in0.close();

        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.send(0u64, vec![4, 5, 6, 7]).unwrap();
        in1.close();

        multi
            .join_blocking()
            .expect("dataflow should complete without error");

        let mut w0: Vec<i32> = out0
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();
        w0.sort();
        let mut w1: Vec<i32> = out1
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();
        w1.sort();

        // hash % 2: evens → w0, odds → w1
        assert_eq!(w0, vec![0, 2, 4, 6]);
        assert_eq!(w1, vec![1, 3, 5, 7]);
    }

    // ========================================================================
    // Exchange + Notification integration tests
    //
    // These tests validate that `unary_notify` works correctly when combined
    // with `exchange_by_hash` in multi-worker dataflows. They verify:
    // - Exchange routing + notification-based aggregation produce correct results
    // - Per-epoch notifications fire for the right timestamps
    // - No data loss or duplication across workers
    //
    // NOTE: With channel-fed inputs (take_input/send/close), all notifications
    // fire at end-of-stream when the input frontier is exhausted. Testing
    // mid-stream frontier-driven notification timing requires AsyncInputSender
    // with explicit advance_to() calls — a scenario for future tests.
    //
    // IMPORTANT: With multi-worker exchange, data for the same timestamp from
    // different source workers may arrive in separate activations. This means
    // a notification can fire multiple times for the same epoch (each time
    // new data arrives and notify_at is called again). Tests must assert on
    // total aggregated values per epoch, not assume exactly one emission.
    // ========================================================================

    #[test]
    fn spawn_multi_exchange_notify_basic_aggregation() {
        // 2 workers: input → exchange(value % 2) → unary_notify(sum per epoch) → output
        // Evens go to worker 0, odds to worker 1. Each worker sums its partition.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_notify_basic",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .unary_notify("sum", {
                            let mut stash: std::collections::HashMap<u64, Vec<i32>> =
                                std::collections::HashMap::new();
                            move |input, output, ctx| {
                                while let Some((time, data)) = input.next() {
                                    stash.entry(time).or_default().extend(data);
                                    ctx.notify_at(time);
                                }
                                while let Some(time) = ctx.next_notification() {
                                    if let Some(data) = stash.remove(&time) {
                                        let sum: i32 = data.iter().sum();
                                        output.push_vec(time, vec![sum]);
                                    }
                                }
                                Ok(())
                            }
                        })
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Worker 0 sends 1..8
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![1, 2, 3, 4, 5, 6, 7, 8]).unwrap();
        in0.close();

        // Worker 1 also sends data — all routes through exchange.
        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.close();

        multi.join_blocking().expect("dataflow should complete");

        // After exchange(value % 2): worker 0 gets evens [2,4,6,8], worker 1 gets odds [1,3,5,7]
        // Each worker's unary_notify sums its partition on notification.
        // With multi-worker exchange, partial sums may be emitted across multiple
        // activations, so we aggregate all outputs per epoch.
        let sum0: i32 = out0.collect_data().iter().flat_map(|(_, v)| v).sum();
        let sum1: i32 = out1.collect_data().iter().flat_map(|(_, v)| v).sum();

        assert_eq!(sum0, 20, "worker 0: evens 2+4+6+8=20");
        assert_eq!(sum1, 16, "worker 1: odds 1+3+5+7=16");
    }

    #[test]
    fn spawn_multi_exchange_notify_multi_epoch() {
        // 2 workers: multiple epochs, verify per-epoch notification correctness.
        // Each epoch's data is aggregated independently.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_notify_epochs",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .unary_notify("sum_per_epoch", {
                            let mut stash: std::collections::HashMap<u64, Vec<i32>> =
                                std::collections::HashMap::new();
                            move |input, output, ctx| {
                                while let Some((time, data)) = input.next() {
                                    stash.entry(time).or_default().extend(data);
                                    ctx.notify_at(time);
                                }
                                while let Some(time) = ctx.next_notification() {
                                    if let Some(data) = stash.remove(&time) {
                                        let sum: i32 = data.iter().sum();
                                        output.push_vec(time, vec![sum]);
                                    }
                                }
                                Ok(())
                            }
                        })
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Worker 0: epoch 0 → [10,11], epoch 1 → [20,21]
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![10, 11]).unwrap();
        in0.send(1u64, vec![20, 21]).unwrap();
        in0.close();

        // Worker 1: epoch 0 → [12,13], epoch 1 → [22,23]
        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.send(0u64, vec![12, 13]).unwrap();
        in1.send(1u64, vec![22, 23]).unwrap();
        in1.close();

        multi.join_blocking().expect("dataflow should complete");

        // After exchange(mod 2):
        //   epoch 0: w0=[10,12], w1=[11,13] → sums: w0=22, w1=24
        //   epoch 1: w0=[20,22], w1=[21,23] → sums: w0=42, w1=44
        // Aggregate per epoch (multiple emissions possible per epoch).
        let mut sums0: std::collections::HashMap<u64, i32> = std::collections::HashMap::new();
        for (t, vs) in out0.collect_data() {
            *sums0.entry(t).or_default() += vs.iter().sum::<i32>();
        }
        let mut sums1: std::collections::HashMap<u64, i32> = std::collections::HashMap::new();
        for (t, vs) in out1.collect_data() {
            *sums1.entry(t).or_default() += vs.iter().sum::<i32>();
        }

        assert_eq!(sums0.get(&0), Some(&22), "worker 0 epoch 0 sum");
        assert_eq!(sums0.get(&1), Some(&42), "worker 0 epoch 1 sum");
        assert_eq!(sums1.get(&0), Some(&24), "worker 1 epoch 0 sum");
        assert_eq!(sums1.get(&1), Some(&44), "worker 1 epoch 1 sum");
    }

    #[test]
    fn spawn_multi_exchange_notify_computation_chain() {
        // 2 workers: input → map(double) → exchange → unary_notify(count) → output
        // Tests computation before exchange combined with notification after.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_notify_chain",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .map("double", |_t, x| x * 2)
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .unary_notify("count", {
                            let mut stash: std::collections::HashMap<u64, usize> =
                                std::collections::HashMap::new();
                            move |input, output, ctx| {
                                while let Some((time, data)) = input.next() {
                                    *stash.entry(time).or_default() += data.len();
                                    ctx.notify_at(time);
                                }
                                while let Some(time) = ctx.next_notification() {
                                    if let Some(count) = stash.remove(&time) {
                                        output.push_vec(time, vec![count as i32]);
                                    }
                                }
                                Ok(())
                            }
                        })
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Worker 0 sends [1,2,3]: doubled → [2,4,6], all even → all to worker 0
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![1, 2, 3]).unwrap();
        in0.close();

        // Worker 1 sends [5,7]: doubled → [10,14], all even → all to worker 0
        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.send(0u64, vec![5, 7]).unwrap();
        in1.close();

        multi.join_blocking().expect("dataflow should complete");

        // All 5 items doubled are even → value % 2 == 0 → all route to worker 0.
        // NOTE: With multi-worker exchange, data from different source workers
        // may arrive in separate activations. The notification can fire multiple
        // times for the same timestamp (once per activation that delivers new data),
        // so we assert on the total count per epoch, not the number of emissions.
        let total_count_w0: i32 = out0.collect_data().iter().flat_map(|(_, v)| v).sum();
        let total_count_w1: i32 = out1.collect_data().iter().flat_map(|(_, v)| v).sum();

        assert_eq!(total_count_w0, 5, "worker 0 should count all 5 items");
        assert_eq!(total_count_w1, 0, "worker 1 should receive nothing");
    }

    #[test]
    fn spawn_multi_exchange_notify_multi_batch_same_epoch() {
        // 2 workers: both send data at t=0 in separate batches.
        // Verifies correct final aggregation despite multi-batch inputs — each
        // worker should emit exactly one sum at t=0 after all batches are collected.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "exchange_notify_multibatch",
                2,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange_by_hash("mod2", |x: &i32| *x as u64)
                        .unary_notify("sum", {
                            let mut stash: std::collections::HashMap<u64, Vec<i32>> =
                                std::collections::HashMap::new();
                            move |input, output, ctx| {
                                while let Some((time, data)) = input.next() {
                                    stash.entry(time).or_default().extend(data);
                                    ctx.notify_at(time);
                                }
                                while let Some(time) = ctx.next_notification() {
                                    if let Some(data) = stash.remove(&time) {
                                        let sum: i32 = data.iter().sum();
                                        output.push_vec(time, vec![sum]);
                                    }
                                }
                                Ok(())
                            }
                        })
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<i32>(0, "results").unwrap();
        let out1 = multi.take_output::<i32>(1, "results").unwrap();

        // Worker 0 sends t=0 in two separate batches.
        let in0 = multi.take_input::<i32>(0, "data").unwrap();
        in0.send(0u64, vec![2, 4]).unwrap();
        in0.send(0u64, vec![6, 8]).unwrap();
        in0.close();

        // Worker 1 also sends t=0 in two batches.
        let in1 = multi.take_input::<i32>(1, "data").unwrap();
        in1.send(0u64, vec![1, 3]).unwrap();
        in1.send(0u64, vec![5, 7]).unwrap();
        in1.close();

        multi.join_blocking().expect("dataflow should complete");

        // After exchange: w0=[2,4,6,8], w1=[1,3,5,7]
        // Aggregate per epoch (multiple emissions possible from multi-batch arrivals).
        let sum0: i32 = out0.collect_data().iter().flat_map(|(_, v)| v).sum();
        let sum1: i32 = out1.collect_data().iter().flat_map(|(_, v)| v).sum();

        assert_eq!(sum0, 20, "worker 0: evens 2+4+6+8=20");
        assert_eq!(sum1, 16, "worker 1: odds 1+3+5+7=16");

        // Verify total data integrity: no loss, no duplication.
        assert_eq!(sum0 + sum1, 36, "total sum should be 1+2+...+8=36");
    }

    #[test]
    fn spawn_multi_exchange_notify_four_workers() {
        // 4 workers: tests N×N matrix wiring with notifications.
        // All 4 workers feed data, exchange routes by hash % 4.
        // Uses fewer items per worker to reduce contention on the 4×4 matrix.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let num_workers = 4;
        let mut multi = rt
            .spawn_multi(
                "exchange_notify_4w",
                num_workers,
                |builder| {
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .exchange_by_hash("mod4", |x: &i32| *x as u64)
                        .unary_notify("collect", {
                            let mut stash: std::collections::HashMap<u64, Vec<i32>> =
                                std::collections::HashMap::new();
                            move |input, output, ctx| {
                                while let Some((time, data)) = input.next() {
                                    stash.entry(time).or_default().extend(data);
                                    ctx.notify_at(time);
                                }
                                while let Some(time) = ctx.next_notification() {
                                    if let Some(mut data) = stash.remove(&time) {
                                        data.sort();
                                        output.push_vec(time, data);
                                    }
                                }
                                Ok(())
                            }
                        })
                        .output("results")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Each worker sends values 0..8 — exchange routes each value to
        // worker (value % 4). All 4 workers send identical data, so each
        // worker receives 4 copies of its assigned values.
        for i in 0..num_workers {
            let inp = multi.take_input::<i32>(i, "data").unwrap();
            inp.send(0u64, (0..8i32).collect()).unwrap();
            inp.close();
        }

        // Take all output receivers before join — take_output moves the receiver.
        let receivers: Vec<_> = (0..num_workers)
            .map(|i| multi.take_output::<i32>(i, "results").unwrap())
            .collect();

        multi.join_blocking().expect("dataflow should complete");

        let mut all_results: Vec<Vec<i32>> = Vec::new();
        for recv in &receivers {
            let mut data: Vec<i32> = recv
                .collect_data()
                .into_iter()
                .flat_map(|(_, v)| v)
                .collect();
            data.sort();
            all_results.push(data);
        }

        // Worker i should receive all values where value % 4 == i,
        // with 4 copies each (one from each sending worker).
        for (worker, data) in all_results.iter().enumerate() {
            let expected: Vec<i32> = (0..8i32)
                .filter(|x| (*x as u64) % 4 == worker as u64)
                .flat_map(|x| std::iter::repeat_n(x, num_workers))
                .collect();
            let mut expected_sorted = expected;
            expected_sorted.sort();
            assert_eq!(
                data, &expected_sorted,
                "worker {worker} received wrong data"
            );
        }

        // Total data integrity: 4 workers × 8 values = 32 total items.
        let total: usize = all_results.iter().map(|v| v.len()).sum();
        assert_eq!(total, 32, "total items across all workers");
    }

    // -----------------------------------------------------------------------
    // No-serialization in-process verification (G3.1)
    //
    // These tests prove that in-process channels never invoke serialization
    // or deserialization (Codec). Exchange routing may clone records for
    // multi-target distribution, but no byte encoding occurs.
    //
    // The compile-time proof: NonSerializable is Clone+Send but has no
    // Serialize/Deserialize impl. If any code path tried to serialize it,
    // compilation would fail.
    //
    // Exchange-level tests are gated on `not(feature = "transport")` because
    // the transport-enabled `exchange` API requires `ExchangeData` at the
    // type level (even though local exchange never actually serializes).
    // This is a compile-time safety measure for cross-process deployability.
    //
    // The bounded-channel test and pipeline test run with ALL features,
    // ensuring the core no-serialization guarantee is always verified.
    // -----------------------------------------------------------------------

    /// A data type that is Clone + Send but NOT Serialize/Deserialize.
    /// If any code path attempts to serialize this, it would be a compile error.
    #[derive(Debug, Clone, PartialEq, Eq)]
    struct NonSerializable {
        value: i32,
        /// Data integrity marker — survives Clone but would fail at compile
        /// time if serialization were attempted (no Serialize impl).
        tag: String,
    }

    impl NonSerializable {
        fn new(value: i32) -> Self {
            Self {
                value,
                tag: format!("original-{value}"),
            }
        }
    }

    #[test]
    fn no_serialization_bounded_channel() {
        // Runs with ALL features. Proves the bounded channel (used by both
        // pipeline and in-process exchange) passes NonSerializable by value
        // without any Codec invocation.
        use crate::dataflow::channels::bounded::bounded_channel;
        use crate::dataflow::channels::envelope::{Envelope, Payload};
        use crate::dataflow::channels::pushpull::{Pull, Push};

        let (mut push, mut pull) = bounded_channel::<u64, NonSerializable, ()>(16);

        let items = vec![
            NonSerializable::new(1),
            NonSerializable::new(2),
            NonSerializable::new(3),
        ];
        let envelope = Envelope {
            payload: Payload::Data {
                time: 0u64,
                data: items,
            },
            metadata: (),
        };
        push.push(envelope).unwrap();

        let received = pull.pull().expect("should have data");
        match received.payload {
            Payload::Data { time, data } => {
                assert_eq!(time, 0);
                assert_eq!(data.len(), 3);
                for item in &data {
                    assert!(
                        item.tag.starts_with("original-"),
                        "data integrity check failed: {:?}",
                        item
                    );
                }
                assert_eq!(data[0].value, 1);
                assert_eq!(data[1].value, 2);
                assert_eq!(data[2].value, 3);
            }
            _ => panic!("expected Data payload"),
        }
    }

    #[cfg(not(feature = "transport"))]
    #[test]
    fn no_serialization_exchange_multi_worker() {
        // Compile-time proof: NonSerializable flows through multi-worker
        // exchange. This wouldn't compile if exchange used Codec.
        // Hash routing: even values → worker 0, odd values → worker 1.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "no_ser_exchange",
                2,
                |builder| {
                    let input = builder.input::<NonSerializable>("data").unwrap();
                    input
                        .exchange_by_hash("by_val", |x: &NonSerializable| x.value as u64)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let out0 = multi.take_output::<NonSerializable>(0, "out").unwrap();
        let out1 = multi.take_output::<NonSerializable>(1, "out").unwrap();

        let in0 = multi.take_input::<NonSerializable>(0, "data").unwrap();
        in0.send(
            0u64,
            vec![
                NonSerializable::new(10),
                NonSerializable::new(11),
                NonSerializable::new(20),
                NonSerializable::new(21),
            ],
        )
        .unwrap();
        in0.close();

        let in1 = multi.take_input::<NonSerializable>(1, "data").unwrap();
        in1.close();

        multi.join_blocking().expect("dataflow should complete");

        // Collect all values regardless of which worker received them.
        let mut all: Vec<i32> = out0
            .collect_data()
            .into_iter()
            .chain(out1.collect_data())
            .flat_map(|(_, d)| d)
            .map(|x| x.value)
            .collect();
        all.sort();
        assert_eq!(all, vec![10, 11, 20, 21], "all data should arrive intact");
    }

    #[cfg(not(feature = "transport"))]
    #[test]
    fn no_serialization_exchange_4_workers_integrity() {
        // 4 workers, all send data, exchange redistributes. Verifies all
        // NonSerializable items arrive intact at their destination workers.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let num_workers = 4;
        let mut multi = rt
            .spawn_multi(
                "integrity",
                num_workers,
                |builder| {
                    let input = builder.input::<NonSerializable>("data").unwrap();
                    input
                        .exchange_by_hash("route", |x: &NonSerializable| x.value as u64)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let outputs: Vec<_> = (0..num_workers)
            .map(|i| multi.take_output::<NonSerializable>(i, "out").unwrap())
            .collect();

        for i in 0..num_workers {
            let inp = multi.take_input::<NonSerializable>(i, "data").unwrap();
            let items: Vec<NonSerializable> = (0..8)
                .map(|v| NonSerializable::new(i as i32 * 100 + v))
                .collect();
            inp.send(0u64, items).unwrap();
            inp.close();
        }

        multi.join_blocking().unwrap();

        let mut all_values: Vec<i32> = Vec::new();
        for out in outputs {
            let data: Vec<NonSerializable> = out
                .collect_data()
                .into_iter()
                .flat_map(|(_, d)| d)
                .collect();
            for item in &data {
                assert!(
                    item.tag.starts_with("original-"),
                    "data integrity failed: {:?}",
                    item
                );
            }
            all_values.extend(data.into_iter().map(|x| x.value));
        }

        all_values.sort();
        let mut expected: Vec<i32> = (0..num_workers as i32)
            .flat_map(|w| (0..8).map(move |v| w * 100 + v))
            .collect();
        expected.sort();
        assert_eq!(all_values, expected, "all data should arrive intact");
    }

    #[test]
    fn no_serialization_pipeline_multi_worker() {
        // Pipeline edges never require Codec bounds regardless of features.
        // Proves NonSerializable flows through map + filter in multi-worker.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let mut multi = rt
            .spawn_multi(
                "no_ser_pipe",
                2,
                |builder| {
                    let input = builder.input::<NonSerializable>("data").unwrap();
                    input
                        .map("transform", |_t, mut x| {
                            x.value *= 2;
                            x
                        })
                        .filter("positive", |_t, x| x.value > 0)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        let outputs: Vec<_> = (0..2)
            .map(|i| multi.take_output::<NonSerializable>(i, "out").unwrap())
            .collect();

        for i in 0..2 {
            let inp = multi.take_input::<NonSerializable>(i, "data").unwrap();
            inp.send(0u64, vec![NonSerializable::new((i as i32 + 1) * 5)])
                .unwrap();
            inp.close();
        }

        multi.join_blocking().unwrap();

        for (i, out) in outputs.into_iter().enumerate() {
            let data: Vec<NonSerializable> = out
                .collect_data()
                .into_iter()
                .flat_map(|(_, d)| d)
                .collect();
            assert_eq!(data.len(), 1);
            assert_eq!(data[0].value, (i as i32 + 1) * 10);
            assert!(
                data[0].tag.starts_with("original-"),
                "pipeline data integrity failed"
            );
        }
    }

    // -----------------------------------------------------------------------
    // Context injection tests
    // -----------------------------------------------------------------------

    #[derive(Debug, Clone, PartialEq)]
    struct TestConfig {
        multiplier: i32,
    }

    #[derive(Debug, Clone, PartialEq)]
    struct TestLabel {
        name: String,
    }

    #[test]
    fn context_set_and_get_in_builder() {
        let builder = DataflowBuilder::<u64>::new("ctx-test");
        builder.with_context(TestConfig { multiplier: 42 });

        let cfg = builder.get_context::<TestConfig>().unwrap();
        assert_eq!(cfg.multiplier, 42);

        // Missing type returns None
        assert!(builder.get_context::<TestLabel>().is_none());
    }

    #[test]
    fn context_multiple_types() {
        let builder = DataflowBuilder::<u64>::new("ctx-multi");
        builder
            .with_context(TestConfig { multiplier: 10 })
            .with_context(TestLabel {
                name: "test".into(),
            });

        assert_eq!(builder.get_context::<TestConfig>().unwrap().multiplier, 10);
        assert_eq!(builder.get_context::<TestLabel>().unwrap().name, "test");
    }

    #[test]
    fn context_survives_build() {
        let builder = DataflowBuilder::<u64>::new("ctx-build");
        builder.with_context(TestConfig { multiplier: 7 });

        let input = builder.input::<i32>("data").unwrap();
        let _out = input.output("sink").unwrap();
        let dataflow = builder.build().unwrap();

        // Context is accessible on the LogicalDataflow
        let cfg = dataflow.contexts().get::<TestConfig>().unwrap();
        assert_eq!(cfg.multiplier, 7);
    }

    #[test]
    fn context_used_in_map_operator() {
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();

        let builder = DataflowBuilder::<u64>::new("ctx-map");
        builder.with_context(TestConfig { multiplier: 3 });

        let cfg = builder.get_context::<TestConfig>().unwrap();
        let input = builder.input::<i32>("data").unwrap();
        let _out = input
            .map("multiply", move |_t, x| x * cfg.multiplier)
            .output("result")
            .unwrap();

        let dataflow = builder.build().unwrap();
        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();

        let sender = handle.take_input::<i32>("data").unwrap();
        sender.send(0, vec![1, 2, 3]).unwrap();
        sender.close();

        let receiver = handle.take_output::<i32>("result").unwrap();
        handle.join_blocking().unwrap();

        let mut data: Vec<i32> = receiver
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();
        data.sort();
        assert_eq!(data, vec![3, 6, 9]);
    }

    #[test]
    fn context_in_multi_worker_dataflow() {
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();

        let mut handle = rt
            .spawn_multi(
                "ctx-multi-worker",
                3,
                move |builder| {
                    builder.with_context(TestConfig { multiplier: 5 });

                    let cfg = builder.get_context::<TestConfig>().unwrap();
                    let input = builder.input::<i32>("data").unwrap();
                    input
                        .map("multiply", move |_t, x| x * cfg.multiplier)
                        .output("result")
                        .unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Send to worker 0
        let sender = handle.take_input::<i32>(0, "data").unwrap();
        sender.send(0, vec![1, 2]).unwrap();
        sender.close();

        // Workers 1 and 2 each send 1, so each of the three workers' maps
        // shows the value it observed: every one of the three workers
        // observes the configured value.
        for i in 1..3 {
            let s = handle.take_input::<i32>(i, "data").unwrap();
            s.send(0, vec![1]).unwrap();
            s.close();
        }

        // Collect results from all workers
        let mut all_data = Vec::new();
        for i in 0..3 {
            let receiver = handle.take_output::<i32>(i, "result").unwrap();
            all_data.push(receiver);
        }

        let per_worker: Vec<Vec<(u64, i32)>> = within("context on three workers", move || {
            handle.join_blocking().unwrap();
            all_data
                .into_iter()
                .map(|r| r.collect_data())
                .collect::<Vec<_>>()
        })
        .into_iter()
        .map(|batches| {
            let mut data: Vec<(u64, i32)> = batches
                .into_iter()
                .flat_map(|(t, d)| d.into_iter().map(move |x| (t, x)))
                .collect();
            data.sort();
            data
        })
        .collect();
        assert_eq!(
            per_worker,
            vec![vec![(0, 5), (0, 10)], vec![(0, 5)], vec![(0, 5)]]
        );
    }

    /// Every operator is built with its own worker's `WorkerContext`: index 0
    /// of 1 on one worker, and each worker's own index of 3 on three. The
    /// test wraps the `observe` operator's factory to record the context each
    /// worker builds it with, on one worker (`spawn`) and on three
    /// (`spawn_planned`, the path `spawn_multi` takes after building).
    #[test]
    fn executing_operators_receive_their_worker_context() {
        use crate::dataflow::schedulable::OperatorFactory;

        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();
        let build = |seen: &Arc<Mutex<Vec<(usize, usize)>>>| {
            let builder = DataflowBuilder::<u64>::new("worker-context");
            builder
                .input::<i32>("data")
                .unwrap()
                .map("observe", |_t, x| x)
                .output("out")
                .unwrap();
            let mut dataflow = builder.build().unwrap();
            let observe = dataflow
                .graph
                .operators()
                .find(|op| op.name == "observe")
                .unwrap()
                .index;
            let (_, factory) = dataflow
                .operator_factories
                .iter_mut()
                .find(|(index, _)| *index == observe)
                .unwrap();
            let mut inner = std::mem::replace(factory, OperatorFactory::new(|_, _| unreachable!()));
            let seen = Arc::clone(seen);
            *factory = OperatorFactory::new(move |ctx, endpoints| {
                seen.lock()
                    .unwrap()
                    .push((ctx.worker_index(), ctx.num_workers()));
                inner.build(ctx, endpoints)
            });
            dataflow
        };

        let seen = Arc::new(Mutex::new(Vec::new()));
        let mut handle = rt.spawn(build(&seen), SpawnOptions::default()).unwrap();
        let out = handle.take_output::<i32>("out").unwrap();
        let input = handle.take_input::<i32>("data").unwrap();
        input.send(0, vec![1]).unwrap();
        input.close();
        let output: Vec<(u64, i32)> = within("context on one worker", move || {
            handle.join_blocking().unwrap();
            out.collect_data()
        })
        .into_iter()
        .flat_map(|(t, d)| d.into_iter().map(move |x| (t, x)))
        .collect();
        assert_eq!(output, vec![(0, 1)]);
        assert_eq!(*seen.lock().unwrap(), vec![(0, 1)]);

        let seen = Arc::new(Mutex::new(Vec::new()));
        let dataflow = build(&seen);
        let plan =
            PhysicalPlan::new(&dataflow.graph, &dataflow.stages, Parallelism::Uniform(3)).unwrap();
        let options = SpawnOptions::default();
        let mut multi = rt
            .spawn_planned(
                "worker-context",
                dataflow,
                plan,
                options.io_mode.into(),
                options.metrics_config,
                options.priority,
                None,
                None,
            )
            .unwrap();
        let outs = multi.take_all_outputs::<i32>("out").unwrap();
        for (w, input) in multi
            .take_all_inputs::<i32>("data")
            .unwrap()
            .into_iter()
            .enumerate()
        {
            input.send(0, vec![w as i32]).unwrap();
            input.close();
        }
        let per_worker: Vec<Vec<(u64, i32)>> =
            within("context on three planned workers", move || {
                multi.join_blocking().unwrap();
                outs.into_iter()
                    .map(|out| out.collect_data())
                    .collect::<Vec<_>>()
            })
            .into_iter()
            .map(|batches| {
                batches
                    .into_iter()
                    .flat_map(|(t, d)| d.into_iter().map(move |x| (t, x)))
                    .collect()
            })
            .collect();
        assert_eq!(per_worker, vec![vec![(0, 0)], vec![(0, 1)], vec![(0, 2)]]);
        let mut seen = seen.lock().unwrap().clone();
        seen.sort();
        assert_eq!(seen, vec![(0, 3), (1, 3), (2, 3)]);
    }

    #[test]
    fn context_override_latest_wins() {
        let builder = DataflowBuilder::<u64>::new("ctx-override");
        builder.with_context(TestConfig { multiplier: 1 });
        builder.with_context(TestConfig { multiplier: 99 });

        let cfg = builder.get_context::<TestConfig>().unwrap();
        assert_eq!(cfg.multiplier, 99);
    }

    #[test]
    fn context_with_arc_avoids_double_wrap() {
        let shared = Arc::new(TestConfig { multiplier: 77 });
        let builder = DataflowBuilder::<u64>::new("ctx-arc");
        builder.with_context_arc(shared.clone());

        let retrieved = builder.get_context::<TestConfig>().unwrap();
        // Same Arc allocation — no double-wrapping
        assert!(Arc::ptr_eq(&shared, &retrieved));
        assert_eq!(retrieved.multiplier, 77);
    }

    #[test]
    fn context_inherited_in_iterate() {
        use crate::dataflow::dataflow_builder::IterateResult;

        let builder = DataflowBuilder::<u64>::new("ctx-iterate");
        builder.with_context(TestConfig { multiplier: 2 });

        let input = builder.input::<i32>("data").unwrap();

        // Context captured outside iterate should work, AND the inner scope
        // should also have the context available via the shared BuilderState.
        let cfg = builder.get_context::<TestConfig>().unwrap();
        let out = input.iterate("loop", 1u32, move |iter_var| {
            let cfg_cap = cfg.clone();
            let result = iter_var.map("double", move |_t: &crate::order::Product<u64, u32>, x| {
                x * cfg_cap.multiplier
            });
            IterateResult {
                feedback: result.clone(),
                output: result,
            }
        });
        out.output("result").unwrap();

        let dataflow = builder.build().unwrap();

        // Verify context survives through iterate into the LogicalDataflow
        let ctx = dataflow.contexts().get::<TestConfig>().unwrap();
        assert_eq!(ctx.multiplier, 2);
    }

    // ── Cross-worker control broadcast tests ──────────────────────────

    #[test]
    fn control_broadcast_worker_error_cancels_siblings() {
        // When one worker's operator errors, the sibling should be cancelled.
        let rt = SimpleRuntime::new();

        // Use a shared flag to make only worker 0 fail.
        let fail_flag = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_clone = fail_flag.clone();

        let mut multi = rt
            .spawn_multi("ctrl-err", 2, move |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                let flag = fail_clone.clone();
                input
                    .map("process", move |_t, x: i32| -> i32 {
                        if flag.load(std::sync::atomic::Ordering::Relaxed) {
                            panic!("intentional failure from worker");
                        }
                        x + 1
                    })
                    .output("out")
                    .unwrap();
                Ok(())
            })
            .unwrap();

        // Set the flag so worker 0 fails when it processes data
        fail_flag.store(true, std::sync::atomic::Ordering::Relaxed);

        // Feed data to worker 0 to trigger the error.
        let tx0 = multi.take_input::<i32>(0, "data").unwrap();
        tx0.send(0, vec![1]).unwrap();
        tx0.close();

        // Close worker 1's input too.
        let tx1 = multi.take_input::<i32>(1, "data").unwrap();
        tx1.close();

        // Join — should see error from worker 0; worker 1 should be cancelled.
        let result = multi.join_blocking();
        assert!(
            result.is_err(),
            "multi-worker join should fail when a worker errors"
        );
        // Verify the error message relates to the worker failure.
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("process")
                || err_msg.contains("intentional")
                || err_msg.contains("cancel")
                || err_msg.contains("panic")
                || err_msg.contains("terminated"),
            "error should relate to the failing worker: {err_msg}"
        );
    }

    #[test]
    fn control_broadcast_single_worker_no_overhead() {
        // Single-worker spawn works without any control broadcast.
        let rt = SimpleRuntime::new();
        let mut multi = rt
            .spawn_multi("single", 1, |builder: &mut DataflowBuilder<u64>| {
                let input = builder.input::<i32>("data").unwrap();
                input.map("inc", |_t, x: i32| x + 1).output("out").unwrap();
                Ok(())
            })
            .unwrap();

        assert_eq!(multi.num_workers(), 1);
        let sender = multi.take_input::<i32>(0, "data").unwrap();
        sender.send(0, vec![10]).unwrap();
        sender.close();

        let receiver = multi.take_output::<i32>(0, "out").unwrap();
        let results = receiver.collect_data();
        let data: Vec<i32> = results.into_iter().flat_map(|(_, d)| d).collect();
        assert_eq!(data, vec![11]);

        multi.join_blocking().unwrap();
    }

    #[test]
    fn control_broadcast_unit_test_sender_receiver() {
        // Direct test of ControlBroadcast types.
        use crate::dataflow::channels::wake::WakeHandle;
        use crate::dataflow::control::{ControlBroadcast, WorkerControl};

        let parent = CancellationToken::new();
        let df_cancel = parent.child_token();
        let wakes: Vec<WakeHandle> = (0..3).map(|_| WakeHandle::new()).collect();
        let (senders, mut receivers) = ControlBroadcast::new(3, &wakes, df_cancel.clone()).unwrap();

        // Broadcast error from worker 1
        senders[1].broadcast_error("Map".into(), "boom".into());

        // Token should be cancelled
        assert!(df_cancel.is_cancelled());

        // All receivers should see the signal
        for (i, rx) in receivers.iter_mut().enumerate() {
            let signals = rx.try_recv();
            assert_eq!(signals.len(), 1, "receiver {i} should have 1 signal");
            assert!(matches!(
                &signals[0],
                WorkerControl::WorkerError { worker_index: 1, operator, message }
                    if operator == "Map" && message == "boom"
            ));
        }
    }

    #[test]
    fn control_broadcast_limit_does_not_cancel() {
        use crate::dataflow::channels::wake::WakeHandle;
        use crate::dataflow::control::ControlBroadcast;

        let parent = CancellationToken::new();
        let df_cancel = parent.child_token();
        let wakes: Vec<WakeHandle> = (0..2).map(|_| WakeHandle::new()).collect();
        let (senders, _receivers) = ControlBroadcast::new(2, &wakes, df_cancel.clone()).unwrap();

        senders[0].broadcast_limit("row budget exceeded".into());

        // LimitReached should NOT cancel the token
        assert!(!df_cancel.is_cancelled());
    }

    // -----------------------------------------------------------------------
    // source_async tests
    // -----------------------------------------------------------------------

    #[test]
    fn source_async_basic_roundtrip() {
        use crate::dataflow::DataflowBuilder;

        let rt = SimpleRuntime::new();
        let builder = DataflowBuilder::<u64>::new("async_src");
        let pipe = builder.source_async::<i32, _, _>("gen", |sender| async move {
            sender.send(0, vec![1, 2, 3]).await?;
            sender.send(1, vec![4, 5]).await?;
            Ok(())
        });
        pipe.map("double", |_t, x| x * 2).output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow).unwrap();
        let receiver = handle.take_output::<i32>("out").unwrap();
        let data: Vec<i32> = receiver
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();

        let mut sorted = data.clone();
        sorted.sort();
        assert_eq!(sorted, vec![2, 4, 6, 8, 10]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn source_async_empty_producer() {
        use crate::dataflow::DataflowBuilder;

        let rt = SimpleRuntime::new();
        let builder = DataflowBuilder::<u64>::new("empty_src");
        let pipe = builder.source_async::<i32, _, _>("gen", |_sender| async move {
            // Produce nothing — just return immediately.
            Ok(())
        });
        pipe.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow).unwrap();
        let receiver = handle.take_output::<i32>("out").unwrap();
        let data: Vec<(u64, Vec<i32>)> = receiver.collect_data();
        assert!(data.is_empty() || data.iter().all(|(_, v)| v.is_empty()));
        handle.join_blocking().unwrap();
    }

    #[test]
    fn source_async_cancellation() {
        use crate::dataflow::DataflowBuilder;

        let rt = SimpleRuntime::new();
        let builder = DataflowBuilder::<u64>::new("cancel_src");
        let pipe = builder.source_async::<i32, _, _>("gen", |sender| async move {
            // Infinite producer — should be stopped by cancellation.
            let mut i = 0;
            loop {
                if sender.send(0, vec![i]).await.is_err() {
                    break;
                }
                i += 1;
            }
            Ok(())
        });
        pipe.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let handle = rt.spawn(dataflow).unwrap();
        // Cancel after a short delay.
        std::thread::sleep(std::time::Duration::from_millis(50));
        handle.cancel();
        // Should complete without hanging.
        let _ = handle.join_blocking();
    }

    #[test]
    fn source_async_with_runtime_handle() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("rt_async_src");
        let pipe = builder.source_async::<i32, _, _>("gen", |sender| async move {
            for i in 0..5 {
                sender.send(0, vec![i]).await?;
            }
            Ok(())
        });
        pipe.map("inc", |_t, x| x + 100).output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let receiver = handle.take_output::<i32>("out").unwrap();
        let data: Vec<i32> = receiver
            .collect_data()
            .into_iter()
            .flat_map(|(_, d)| d)
            .collect();

        let mut sorted = data;
        sorted.sort();
        assert_eq!(sorted, vec![100, 101, 102, 103, 104]);
        handle.join_blocking().unwrap();
    }

    #[test]
    fn source_async_with_frontier_advancement() {
        use crate::dataflow::DataflowBuilder;

        let rt = SimpleRuntime::new();
        let builder = DataflowBuilder::<u64>::new("frontier_src");
        let pipe = builder.source_async::<i32, _, _>("gen", |sender| async move {
            sender.send(0, vec![10]).await?;
            sender.advance_to(1).await?;
            sender.send(1, vec![20]).await?;
            sender.advance_to(2).await?;
            sender.send(2, vec![30]).await?;
            Ok(())
        });
        pipe.output("out").unwrap();
        let dataflow = builder.build().unwrap();

        let mut handle = rt.spawn(dataflow).unwrap();
        let receiver = handle.take_output::<i32>("out").unwrap();
        let (data, joined): (Vec<(u64, Vec<i32>)>, _) =
            within("finite generated source", move || {
                let data = receiver.collect_data();
                (data, handle.join_blocking())
            });
        joined.unwrap();

        // Verify all timestamps and data are present, each exactly once and
        // nothing else: the finite generated source gives each value at its
        // own time and then completes.
        let mut all_data: Vec<(u64, i32)> = data
            .into_iter()
            .flat_map(|(t, vs)| vs.into_iter().map(move |v| (t, v)))
            .collect();
        all_data.sort();
        assert_eq!(all_data, vec![(0, 10), (1, 20), (2, 30)]);
    }

    // -----------------------------------------------------------------------
    // PeerRegistry unit tests
    // -----------------------------------------------------------------------

    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_report_peer_down_cancels_dataflows() {
        let registry = PeerRegistry::new();

        // Create mock cancel tokens for two cluster dataflows.
        let token1 = CancellationToken::new();
        let token2 = CancellationToken::new();
        let bridge1 = tokio_util::sync::CancellationToken::new();
        let bridge2 = tokio_util::sync::CancellationToken::new();

        // Dataflow 1 uses peers ["node-b", "node-c"]
        let handle1 = ClusterCancelHandle {
            dataflow_cancel: token1.clone(),
            worker_tokens: vec![token1.clone()],
            bridge_cancel: bridge1.clone(),
        };
        registry.register(&["node-b".into(), "node-c".into()], "df1", handle1);

        // Dataflow 2 uses peers ["node-b", "node-d"]
        let handle2 = ClusterCancelHandle {
            dataflow_cancel: token2.clone(),
            worker_tokens: vec![token2.clone()],
            bridge_cancel: bridge2.clone(),
        };
        registry.register(&["node-b".into(), "node-d".into()], "df2", handle2);

        // Report node-c down — should cancel df1 only.
        let count = registry.report_peer_down("node-c");
        assert_eq!(count, 1);
        assert!(token1.is_cancelled());
        assert!(!token2.is_cancelled());
        assert!(bridge1.is_cancelled());
        assert!(!bridge2.is_cancelled());
        assert_eq!(
            token1.reason(),
            Some(CancellationReason::PeerDown {
                node_id: "node-c".into(),
            })
        );

        // Report node-b down — df1 already cancelled, only df2 is new.
        let count = registry.report_peer_down("node-b");
        assert_eq!(count, 1);
        assert!(token2.is_cancelled());
        assert!(bridge2.is_cancelled());
        assert_eq!(
            token2.reason(),
            Some(CancellationReason::PeerDown {
                node_id: "node-b".into(),
            })
        );

        // Reporting again is a no-op.
        let count = registry.report_peer_down("node-b");
        assert_eq!(count, 0);
    }

    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_unknown_peer_returns_zero() {
        let registry = PeerRegistry::new();
        assert_eq!(registry.report_peer_down("unknown-node"), 0);
    }

    /// Departed nodes are remembered boundedly: the oldest reports go first.
    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_remembers_departed_nodes_boundedly() {
        let registry = PeerRegistry::new();
        for i in 0..MAX_DOWN_PEERS + 10 {
            registry.report_peer_down(&format!("node-{i}"));
        }
        let state = registry.state.lock().unwrap();
        assert_eq!(state.down_peers.len(), MAX_DOWN_PEERS);
        assert_eq!(state.down_order.len(), MAX_DOWN_PEERS);
        assert!(!state.down_peers.contains("node-0"));
        assert!(
            state
                .down_peers
                .contains(&format!("node-{}", MAX_DOWN_PEERS + 9))
        );
        drop(state);
        assert!(registry.report_peer_recovered(&format!("node-{}", MAX_DOWN_PEERS + 9)));
        assert_eq!(
            registry.state.lock().unwrap().down_order.len(),
            MAX_DOWN_PEERS - 1
        );
    }

    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_stale_entries_pruned() {
        let registry = PeerRegistry::new();
        let token = CancellationToken::new();
        let bridge = tokio_util::sync::CancellationToken::new();

        let handle = ClusterCancelHandle {
            dataflow_cancel: token.clone(),
            worker_tokens: vec![token.clone()],
            bridge_cancel: bridge.clone(),
        };
        registry.register(&["node-x".into(), "node-y".into()], "df_stale", handle);

        // Cancel externally (simulating natural completion).
        token.cancel();
        bridge.cancel();

        // Reporting either peer should find 0 newly cancelled.
        assert_eq!(registry.report_peer_down("node-x"), 0);
        assert_eq!(registry.report_peer_down("node-y"), 0);
    }

    #[cfg(feature = "transport")]
    #[test]
    fn report_node_leave_on_runtime_handle() {
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();

        // No cluster dataflows registered, should return 0.
        assert_eq!(rt.report_node_leave("some-peer"), 0);
    }

    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_register_after_peer_down_immediately_cancels() {
        let registry = PeerRegistry::new();

        // Report node-x down before any dataflows are registered.
        assert_eq!(registry.report_peer_down("node-x"), 0);

        // Now register a dataflow that uses node-x — should be cancelled immediately.
        let token = CancellationToken::new();
        let bridge = tokio_util::sync::CancellationToken::new();
        let handle = ClusterCancelHandle {
            dataflow_cancel: token.clone(),
            worker_tokens: vec![token.clone()],
            bridge_cancel: bridge.clone(),
        };
        registry.register(&["node-x".into(), "node-y".into()], "late_df", handle);

        // Should have been cancelled immediately on registration.
        assert!(token.is_cancelled());
        assert!(bridge.is_cancelled());
        assert_eq!(
            token.reason(),
            Some(CancellationReason::PeerDown {
                node_id: "node-x".into(),
            })
        );
    }

    #[cfg(feature = "transport")]
    #[test]
    fn peer_registry_recovered_peer_allows_new_registrations() {
        let registry = PeerRegistry::new();

        // Report node-x down.
        registry.report_peer_down("node-x");

        // Recover node-x.
        assert!(registry.report_peer_recovered("node-x"));
        // Second call is a no-op.
        assert!(!registry.report_peer_recovered("node-x"));

        // Now register a dataflow using node-x — should NOT be cancelled.
        let token = CancellationToken::new();
        let bridge = tokio_util::sync::CancellationToken::new();
        let handle = ClusterCancelHandle {
            dataflow_cancel: token.clone(),
            worker_tokens: vec![token.clone()],
            bridge_cancel: bridge.clone(),
        };
        registry.register(&["node-x".into()], "recovered_df", handle);

        assert!(!token.is_cancelled());
        assert!(!bridge.is_cancelled());
    }

    /// A cluster run's completion reports records lost on the way to this
    /// node as `DataLoss` even when every local worker succeeded, whether it
    /// is waited for or polled. A cancellation the loss caused is reported as
    /// the loss too, and a run without loss keeps its result.
    #[cfg(feature = "transport")]
    #[test]
    fn cluster_completion_turns_local_success_with_lost_records_into_data_loss() {
        use cluster_lifecycle::{DataLoss, teardown_signal};
        let transport = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        // The local workers' result, then the teardown, which recorded `loss`.
        let completion = |result: Result<()>, loss: Option<DataLoss>| {
            let (notifier, waiter) = teardown_signal(transport.handle().clone());
            if let Some(loss) = loss {
                notifier.set_data_loss(loss);
            }
            drop(notifier);
            ClusterCompletion::<u64> {
                completion: None,
                result: Some(result),
                teardown: waiter,
                _phantom: PhantomData,
            }
        };
        let loss = || {
            Some(DataLoss {
                peer: "node-b".into(),
                detail: "records arrived after their operator finished".into(),
            })
        };
        let is_loss = |result: &Result<()>| {
            matches!(
                result,
                Err(Error::Communication(crate::error::CommunicationError::DataLoss { peer_id, .. }))
                    if peer_id == "node-b"
            )
        };

        let waited = completion(Ok(()), loss()).wait();
        assert!(is_loss(&waited), "waited: {waited:?}");
        let polled = transport.block_on(completion(Ok(()), loss()));
        assert!(is_loss(&polled), "polled: {polled:?}");
        let cancelled = completion(Err(Error::Cancelled { reason: None }), loss()).wait();
        assert!(is_loss(&cancelled), "cancelled: {cancelled:?}");
        assert!(completion(Ok(()), None).wait().is_ok());
    }

    #[test]
    fn validate_stage_parallelism_matching_passes() {
        // Build a dataflow with exchange_by_hash_to(par=2) and spawn with 2 workers.
        // Should succeed because parallelism matches num_workers (legacy uniform path).
        // auto_parallelism is disabled via per_stage_parallelism(false).
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            schedule_policy: None,
            name: "par-match".to_string(),
            ..Default::default()
        })
        .unwrap();

        let result = rt.spawn_multi(
            "par-match-df",
            2,
            |builder| {
                builder
                    .source("src", vec![(0u64, vec![1i32, 2, 3])])
                    .exchange_by_hash_to("ex", 2, |x: &i32| *x as u64)
                    .unwrap()
                    .map("noop", |_t, x| x)
                    .output("out")
                    .unwrap();
                Ok(())
            },
            SpawnOptions::new().per_stage_parallelism(false),
        );
        // Should succeed — parallelism matches worker count.
        match &result {
            Ok(_) => {}
            Err(e) => panic!("spawn_multi failed: {e}"),
        }
        rt.shutdown();
    }

    #[test]
    fn validate_stage_parallelism_mismatch_fails() {
        // Build a dataflow with exchange_by_hash_to(par=4) but spawn with 2 workers.
        // Should fail because parallelism (4) != num_workers (2) when
        // per_stage_parallelism is disabled (legacy uniform behavior).
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            schedule_policy: None,
            name: "par-mismatch".to_string(),
            ..Default::default()
        })
        .unwrap();

        let result = rt.spawn_multi(
            "par-mismatch-df",
            2,
            |builder| {
                builder
                    .source("src", vec![(0u64, vec![1i32, 2, 3])])
                    .exchange_by_hash_to("ex", 4, |x: &i32| *x as u64)
                    .unwrap()
                    .map("noop", |_t, x| x)
                    .output("out")
                    .unwrap();
                Ok(())
            },
            SpawnOptions::new()
                .per_stage_parallelism(false)
                .auto_parallelism(false),
        );
        // Should fail — parallelism (4) != num_workers (2).
        match result {
            Err(e) => {
                let err_msg = format!("{e}");
                assert!(
                    err_msg.contains("parallelism 4") || err_msg.contains("explicit parallelism 4"),
                    "unexpected error: {err_msg}"
                );
            }
            Ok(_) => panic!("expected error for parallelism mismatch"),
        }
        rt.shutdown();
    }

    #[test]
    fn validate_stage_parallelism_single_worker_mismatch_fails() {
        // Even with 1 worker, explicit parallelism > 1 should be rejected
        // when per_stage_parallelism is disabled (legacy uniform behavior).
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            schedule_policy: None,
            name: "par-single".to_string(),
            ..Default::default()
        })
        .unwrap();

        let result = rt.spawn_multi(
            "par-single-df",
            1,
            |builder| {
                builder
                    .source("src", vec![(0u64, vec![1i32, 2, 3])])
                    .exchange_by_hash_to("ex", 4, |x: &i32| *x as u64)
                    .unwrap()
                    .map("noop", |_t, x| x)
                    .output("out")
                    .unwrap();
                Ok(())
            },
            SpawnOptions::new()
                .per_stage_parallelism(false)
                .auto_parallelism(false),
        );
        match result {
            Err(e) => {
                let err_msg = format!("{e}");
                assert!(
                    err_msg.contains("parallelism 4") || err_msg.contains("explicit parallelism 4"),
                    "unexpected error: {err_msg}"
                );
            }
            Ok(_) => panic!("expected error for single-worker parallelism mismatch"),
        }
        rt.shutdown();
    }

    #[test]
    fn active_dataflows_counter() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();
        assert_eq!(rt.active_dataflows(), 0);

        // Spawn a dataflow with an input port (stays alive until input closes).
        let builder = DataflowBuilder::<u64>::new("active-count-test");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();
        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let sender = handle.take_input::<i32>("data").unwrap();

        // Should show 1 active dataflow.
        assert_eq!(rt.active_dataflows(), 1);

        // Close input and wait for completion.
        drop(sender);
        handle.join_blocking().ok();

        // Give the callback a moment to fire.
        std::thread::sleep(std::time::Duration::from_millis(50));
        assert_eq!(rt.active_dataflows(), 0);
        rt.shutdown();
    }

    #[tokio::test]
    async fn shutdown_async_awaits_completion() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("shutdown-async-test");
        let input = builder.input::<i32>("data").unwrap();
        input.output("out").unwrap();
        let dataflow = builder.build().unwrap();
        let mut handle = rt.spawn(dataflow, SpawnOptions::default()).unwrap();
        let sender = handle.take_input::<i32>("data").unwrap();

        assert_eq!(rt.active_dataflows(), 1);

        // Drop sender so the dataflow can finish.
        drop(sender);

        // shutdown_async should cancel + wait for idle.
        rt.shutdown_async().await;
        assert_eq!(rt.active_dataflows(), 0);
    }

    #[tokio::test]
    async fn wait_idle_returns_when_no_dataflows() {
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();

        // Should return immediately — no active dataflows.
        rt.wait_idle().await;
        assert_eq!(rt.active_dataflows(), 0);
    }

    #[tokio::test]
    async fn wait_idle_multi_worker() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();

        let mut handle = rt
            .spawn_multi(
                "idle-multi",
                3,
                |builder: &mut DataflowBuilder<u64>| {
                    let input = builder.input::<i32>("data").unwrap();
                    input.output("out").unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // 3 workers = 3 active.
        assert_eq!(rt.active_dataflows(), 3);

        // Close all inputs.
        for i in 0..3 {
            drop(handle.take_input::<i32>(i, "data").unwrap());
        }

        rt.wait_idle().await;
        assert_eq!(rt.active_dataflows(), 0);
    }

    #[tokio::test]
    async fn track_completion_counts_every_worker_before_registration() {
        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        let (mut completions, mut notifiers): (Vec<_>, Vec<_>) =
            (0..3).map(|_| DataflowCompletion::new()).unzip();
        let finished = rt.track_completion(notifiers.iter_mut());
        assert_eq!(rt.active_dataflows(), 3, "all workers counted up front");

        // The first worker finishing must not make the runtime look idle while
        // its siblings are still pending registration or running.
        notifiers.remove(0).complete(Ok(true));
        assert_eq!(rt.active_dataflows(), 2);
        assert!(!finished.is_cancelled());
        let idle = rt.wait_idle();
        tokio::pin!(idle);
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), idle.as_mut())
                .await
                .is_err(),
            "wait_idle returned while workers were still active"
        );

        // A dropped notifier (executor torn down) also counts as finished.
        drop(notifiers.remove(0));
        notifiers.remove(0).complete(Ok(true));
        idle.await;
        assert_eq!(rt.active_dataflows(), 0);
        assert!(
            finished.is_cancelled(),
            "finished fires after the last worker"
        );
        for completion in completions.drain(..) {
            let _ = completion.wait();
        }
    }

    #[test]
    fn root_token_does_not_retain_completed_dataflows() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 1,
            ..Default::default()
        })
        .unwrap();
        for i in 0..500 {
            let builder = DataflowBuilder::<u64>::new(format!("short-{i}"));
            builder
                .source("src", vec![(0u64, vec![1u64])])
                .for_each("sink", |_t, _v| {});
            let df = builder.build().unwrap();
            rt.spawn(df, SpawnOptions::new())
                .unwrap()
                .join_blocking()
                .unwrap();
        }
        let registered = rt.cancel.wake_registration_count();
        assert!(
            registered <= 64,
            "runtime root token retained {registered} wake handles for completed dataflows"
        );
    }

    #[tokio::test]
    async fn multi_dataflow_completion_future() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();

        let mut handle = rt
            .spawn_multi(
                "multi-future",
                3,
                |builder: &mut DataflowBuilder<u64>| {
                    let input = builder.input::<i32>("data").unwrap();
                    input.output("out").unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Close all inputs so the dataflow can finish.
        for i in 0..3 {
            drop(handle.take_input::<i32>(i, "data").unwrap());
        }

        // Await the MultiDataflowCompletion as a Future.
        let result = handle.join().await;
        assert!(result.is_ok());
    }

    fn failing_multi_completion() -> MultiDataflowCompletion {
        let (cancelled, notifier) = DataflowCompletion::new();
        notifier.complete(Err(Error::Cancelled {
            reason: Some(CancellationReason::WorkerFailed {
                detail: "sibling worker failed".into(),
            }),
        }));
        let (failed, notifier) = DataflowCompletion::new();
        notifier.complete(Err(crate::error::ProgressError::TimeNotAdvanced {
            from: "11".into(),
            to: "10".into(),
        }
        .into()));
        MultiDataflowCompletion {
            completions: vec![cancelled, failed],
            worker_cancels: vec![CancellationToken::new(), CancellationToken::new()],
            resolved: vec![false; 2],
            first_error: None,
        }
    }

    #[test]
    fn multi_completion_wait_preserves_failure_over_sibling_cancellation() {
        assert!(matches!(
            failing_multi_completion().wait(),
            Err(Error::Progress(
                crate::error::ProgressError::TimeNotAdvanced { .. }
            ))
        ));
    }

    #[tokio::test]
    async fn multi_completion_future_preserves_failure_over_sibling_cancellation() {
        assert!(matches!(
            failing_multi_completion().await,
            Err(Error::Progress(
                crate::error::ProgressError::TimeNotAdvanced { .. }
            ))
        ));
    }

    #[test]
    fn multi_completion_wait_observes_later_worker_before_waiting_on_earlier_worker() {
        let (waiting, waiting_notifier) = DataflowCompletion::new();
        let (failed, failed_notifier) = DataflowCompletion::new();
        let failed_state = failed.shared.clone();
        let waiting_cancel = CancellationToken::new();
        let completion = MultiDataflowCompletion {
            completions: vec![waiting, failed],
            worker_cancels: vec![waiting_cancel.clone(), CancellationToken::new()],
            resolved: vec![false; 2],
            first_error: None,
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let join = std::thread::spawn(move || tx.send(completion.wait()).unwrap());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while failed_state.lock().unwrap().waker.is_none() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        let registered = failed_state.lock().unwrap().waker.is_some();
        failed_notifier.complete(Err(crate::error::ProgressError::TimeNotAdvanced {
            from: "11".into(),
            to: "10".into(),
        }
        .into()));
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(2);
        while !waiting_cancel.is_cancelled() && std::time::Instant::now() < deadline {
            std::thread::yield_now();
        }
        let cancelled_before_completion = waiting_cancel.is_cancelled();
        // Always release the waiter, including on regression, so the test cannot leak a thread.
        waiting_notifier.complete(Ok(true));
        let result = rx.recv_timeout(std::time::Duration::from_secs(2)).unwrap();
        join.join().unwrap();
        assert!(
            registered,
            "wait must register for every worker's completion"
        );
        assert!(
            cancelled_before_completion,
            "later worker failure must cancel the waiting sibling"
        );
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn multi_completion_preserves_failure_after_wrapped_cancellation_on_earlier_poll() {
        for blocking in [false, true] {
            let (cancelled, notifier) = DataflowCompletion::new();
            notifier.complete(Err(Error::operator(
                "wrapper",
                Error::operator(
                    "cancelled_op",
                    Error::Cancelled {
                        reason: Some(CancellationReason::WorkerFailed {
                            detail: "sibling failed".into(),
                        }),
                    },
                ),
            )));
            let (failed, notifier) = DataflowCompletion::new();
            let mut completion = MultiDataflowCompletion {
                completions: vec![cancelled, failed],
                worker_cancels: vec![CancellationToken::new(), CancellationToken::new()],
                resolved: vec![false; 2],
                first_error: None,
            };
            assert!(
                Pin::new(&mut completion)
                    .poll(&mut Context::from_waker(Waker::noop()))
                    .is_pending()
            );
            notifier.complete(Err(crate::error::ProgressError::InputTimeBeforeFrontier {
                time: "10".into(),
                frontier: "11".into(),
            }
            .into()));
            let result = if blocking {
                completion.wait()
            } else {
                completion.await
            };
            assert!(
                matches!(
                    result,
                    Err(Error::Progress(
                        crate::error::ProgressError::InputTimeBeforeFrontier { .. }
                    ))
                ),
                "wrapped cancellation must not hide the later failure: {result:?}"
            );
        }
    }

    #[tokio::test]
    async fn multi_dataflow_completion_error_cancels_siblings() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..Default::default()
        })
        .unwrap();

        let mut handle = rt
            .spawn_multi(
                "multi-error",
                2,
                |builder: &mut DataflowBuilder<u64>| {
                    let input = builder.input::<i32>("data").unwrap();
                    input.output("out").unwrap();
                    Ok(())
                },
                SpawnOptions::default(),
            )
            .unwrap();

        // Close only worker 0's input — worker 1 stays blocked.
        drop(handle.take_input::<i32>(0, "data").unwrap());

        // Cancel worker 1 explicitly to simulate a failure.
        handle.worker_mut(1).cancel();

        // Awaiting should complete (either success or error from worker 1).
        let result = handle.join().await;
        // Worker 1 was cancelled, so result should be an error or Ok depending
        // on whether cancellation counts as error. Either way, it should not hang.
        let _ = result;
    }

    #[tokio::test]
    async fn test_unary_async_basic() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("async_pipeline");
        let input = builder.input::<i32>("data").unwrap();

        // Async operator that doubles each item with a simulated async delay
        let logic = Arc::new(|_time: u64, batch: Vec<i32>| async move {
            tokio::task::yield_now().await;
            Ok(batch.into_iter().map(|x| x * 2).collect::<Vec<i32>>())
        });

        let _output = input
            .unary_async("double_async", 4, logic)
            .output("results")
            .unwrap();
        let df = builder.build().unwrap();
        let mut handle = rt.spawn(df, SpawnOptions::default()).unwrap();

        let tx = handle.take_input::<i32>("data").unwrap();
        let rx = handle.take_output::<i32>("results").unwrap();
        tx.send(0, vec![10, 20, 30]).unwrap();
        tx.close();

        handle.join().await.unwrap();

        let mut results: Vec<i32> = Vec::new();
        while let Some(event) = rx.recv() {
            if let crate::dataflow::operators::output::OutputEvent::Data { data, .. } = event {
                results.extend(data);
            }
        }
        results.sort();
        assert_eq!(results, vec![20, 40, 60]);
    }

    #[tokio::test]
    async fn test_unary_async_concurrency_limit() {
        use crate::dataflow::DataflowBuilder;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("concurrency_test");
        let input = builder.input::<i32>("data").unwrap();

        let peak_concurrency = Arc::new(AtomicUsize::new(0));
        let current = Arc::new(AtomicUsize::new(0));
        let peak_clone = Arc::clone(&peak_concurrency);
        let current_clone = Arc::clone(&current);

        let logic = Arc::new(move |_time: u64, batch: Vec<i32>| {
            let current = Arc::clone(&current_clone);
            let peak = Arc::clone(&peak_clone);
            async move {
                let prev = current.fetch_add(1, Ordering::SeqCst);
                peak.fetch_max(prev + 1, Ordering::SeqCst);
                tokio::task::yield_now().await;
                current.fetch_sub(1, Ordering::SeqCst);
                Ok(batch)
            }
        });

        // max_concurrency = 2
        let _output = input
            .unary_async("limited", 2, logic)
            .output("out")
            .unwrap();
        let df = builder.build().unwrap();
        let mut handle = rt.spawn(df, SpawnOptions::default()).unwrap();

        let tx = handle.take_input::<i32>("data").unwrap();
        for i in 0..10 {
            tx.send(i as u64, vec![i]).unwrap();
        }
        tx.close();

        handle.join().await.unwrap();

        // Peak concurrency should not exceed 2
        assert!(peak_concurrency.load(Ordering::SeqCst) <= 2);
    }

    #[tokio::test]
    async fn test_unary_async_error_propagation() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("error_test");
        let input = builder.input::<i32>("data").unwrap();

        let logic = Arc::new(|_time: u64, _batch: Vec<i32>| async move {
            Err(Error::Runtime(RuntimeError::InvalidConfig(
                "async failure".into(),
            )))
        });

        let _output = input
            .unary_async::<i32, _, _>("failing", 4, logic)
            .output("out")
            .unwrap();
        let df = builder.build().unwrap();
        let mut handle = rt.spawn(df, SpawnOptions::default()).unwrap();

        let tx = handle.take_input::<i32>("data").unwrap();
        tx.send(0, vec![1]).unwrap();
        tx.close();

        let result = handle.join().await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_unary_async_panic_recovery() {
        use crate::dataflow::DataflowBuilder;

        let rt = RuntimeHandle::new(RuntimeConfig {
            worker_threads: 2,
            ..RuntimeConfig::default()
        })
        .unwrap();

        let builder = DataflowBuilder::<u64>::new("panic_test");
        let input = builder.input::<i32>("data").unwrap();

        let logic = Arc::new(|_time: u64, _batch: Vec<i32>| async move {
            panic!("intentional panic in async logic");
            #[allow(unreachable_code)]
            Ok(vec![])
        });

        let _output = input
            .unary_async::<i32, _, _>("panicking", 4, logic)
            .output("out")
            .unwrap();
        let df = builder.build().unwrap();
        let mut handle = rt.spawn(df, SpawnOptions::default()).unwrap();

        let tx = handle.take_input::<i32>("data").unwrap();
        tx.send(0, vec![1]).unwrap();
        tx.close();

        // Should complete with error rather than hanging
        let result = handle.join().await;
        assert!(result.is_err());
        let err_msg = format!("{}", result.unwrap_err());
        assert!(
            err_msg.contains("panic"),
            "error should mention panic: {err_msg}"
        );
    }

    // --- ClusterMembership tests ---

    #[cfg(feature = "transport")]
    mod membership_tests {
        use super::*;
        use crate::execute::{
            ChannelMembership, ClusterMembership, ClusterTopology, MembershipEvent, NodeConfig,
            NodeDepartureReason,
        };

        fn test_runtime() -> RuntimeHandle {
            RuntimeHandle::new(RuntimeConfig {
                worker_threads: 1,
                name: "membership-test".to_string(),
                ..Default::default()
            })
            .unwrap()
        }

        fn test_runtime_with_topology(topology: ClusterTopology) -> RuntimeHandle {
            RuntimeHandle::new(RuntimeConfig {
                worker_threads: 1,
                name: "membership-test".to_string(),
                topology: Some(topology),
                ..Default::default()
            })
            .unwrap()
        }

        fn test_runtime_with_membership(
            topology: ClusterTopology,
        ) -> (
            RuntimeHandle,
            tokio::sync::mpsc::UnboundedSender<MembershipEvent>,
        ) {
            let membership = ChannelMembership::new();
            let tx = membership.sender();
            let rt = RuntimeHandle::new(RuntimeConfig {
                worker_threads: 1,
                name: "membership-test".to_string(),
                topology: Some(topology.with_membership(membership)),
                ..Default::default()
            })
            .unwrap();
            (rt, tx)
        }

        #[test]
        fn set_and_get_topology() {
            let rt = test_runtime();
            assert!(rt.current_topology().is_none());
            drop(rt);

            let topo = ClusterTopology::multi_node(vec![
                NodeConfig::new("node-a", 2),
                NodeConfig::new("node-b", 3),
            ])
            .unwrap();
            let rt = test_runtime_with_topology(topo.clone());

            let got = rt.current_topology().unwrap();
            assert_eq!(got, topo);
            assert_eq!(got.total_workers(), 5);
            assert!(got.contains_node("node-a"));
            assert!(got.contains_node("node-b"));
        }

        #[tokio::test]
        async fn membership_node_join_updates_topology() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(2));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-2".into(),
                logical_workers: 4,
            })
            .unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 2);
            assert!(topo.contains_node("node-2"));
            assert_eq!(topo.total_workers(), 6);
        }

        #[tokio::test]
        async fn membership_node_leave_updates_topology() {
            let (rt, tx) = test_runtime_with_membership(
                ClusterTopology::multi_node(vec![
                    NodeConfig::new("node-a", 2),
                    NodeConfig::new("node-b", 3),
                ])
                .unwrap(),
            );

            tx.send(MembershipEvent::NodeLeft {
                node_id: "node-b".into(),
                reason: NodeDepartureReason::Graceful,
            })
            .unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 1);
            assert!(!topo.contains_node("node-b"));
            assert_eq!(topo.total_workers(), 2);
        }

        #[tokio::test]
        async fn membership_node_leave_then_rejoin() {
            let (rt, tx) = test_runtime_with_membership(
                ClusterTopology::multi_node(vec![
                    NodeConfig::new("node-a", 2),
                    NodeConfig::new("node-b", 3),
                ])
                .unwrap(),
            );

            tx.send(MembershipEvent::NodeLeft {
                node_id: "node-b".into(),
                reason: NodeDepartureReason::ConnectionLost,
            })
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            assert!(!rt.current_topology().unwrap().contains_node("node-b"));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-b".into(),
                logical_workers: 5,
            })
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert!(topo.contains_node("node-b"));
            assert_eq!(topo.total_workers(), 7);
        }

        #[tokio::test]
        async fn membership_rapid_events_processed_in_order() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(1));

            for i in 0..10 {
                tx.send(MembershipEvent::NodeJoined {
                    node_id: format!("node-{i}"),
                    logical_workers: 1,
                })
                .unwrap();
            }

            tokio::time::sleep(std::time::Duration::from_millis(100)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 11);
            assert_eq!(topo.total_workers(), 11);
        }

        #[tokio::test]
        async fn membership_stream_end_does_not_crash() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(1));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-1".into(),
                logical_workers: 2,
            })
            .unwrap();
            drop(tx);

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            assert!(!rt.is_shutdown());
            let topo = rt.current_topology().unwrap();
            assert!(topo.contains_node("node-1"));
        }

        #[tokio::test]
        async fn membership_runtime_shutdown_stops_listener() {
            let (rt, _tx) = test_runtime_with_membership(ClusterTopology::single_node(1));

            rt.shutdown();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            assert!(rt.is_shutdown());
        }

        #[tokio::test]
        async fn membership_idempotent_join() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(2));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-x".into(),
                logical_workers: 3,
            })
            .unwrap();
            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-x".into(),
                logical_workers: 3,
            })
            .unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 2);
            assert_eq!(topo.total_workers(), 5);
        }

        #[tokio::test]
        async fn membership_rejoin_with_new_worker_count_updates_topology() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(2));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-x".into(),
                logical_workers: 3,
            })
            .unwrap();
            tx.send(MembershipEvent::NodeJoined {
                node_id: "node-x".into(),
                logical_workers: 5,
            })
            .unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 2);
            assert_eq!(topo.worker_range("node-x").map(|(s, e)| e - s), Some(5));
            assert_eq!(topo.total_workers(), 7);
        }

        #[tokio::test]
        async fn membership_idempotent_leave() {
            let (rt, tx) = test_runtime_with_membership(
                ClusterTopology::multi_node(vec![
                    NodeConfig::new("node-a", 2),
                    NodeConfig::new("node-b", 3),
                ])
                .unwrap(),
            );

            tx.send(MembershipEvent::NodeLeft {
                node_id: "node-b".into(),
                reason: NodeDepartureReason::Removed,
            })
            .unwrap();
            tx.send(MembershipEvent::NodeLeft {
                node_id: "node-b".into(),
                reason: NodeDepartureReason::Removed,
            })
            .unwrap();

            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 1);
            assert_eq!(topo.total_workers(), 2);
        }

        #[test]
        fn set_membership_rejects_consumed_provider() {
            let membership = ChannelMembership::new();
            let _rx = membership.events();
            let topology = ClusterTopology::single_node(1).with_membership(membership);

            let result = RuntimeHandle::new(RuntimeConfig {
                worker_threads: 1,
                name: "membership-test".to_string(),
                topology: Some(topology),
                ..Default::default()
            });

            let err = match result {
                Ok(_) => panic!("expected runtime construction to fail"),
                Err(err) => err,
            };
            assert!(err.to_string().contains("already consumed"));
        }

        #[tokio::test]
        async fn node_joined_zero_workers_ignored() {
            let (rt, tx) = test_runtime_with_membership(ClusterTopology::single_node(1));

            tx.send(MembershipEvent::NodeJoined {
                node_id: "bad-node".into(),
                logical_workers: 0,
            })
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            let topo = rt.current_topology().unwrap();
            assert_eq!(topo.node_count(), 1);
            assert_eq!(topo.total_workers(), 1);
            assert!(!topo.contains_node("bad-node"));
        }

        #[tokio::test]
        async fn node_left_removes_last_node_clears_topology() {
            let (rt, tx) = test_runtime_with_membership(
                ClusterTopology::multi_node(vec![NodeConfig::new("only-node", 2)]).unwrap(),
            );

            tx.send(MembershipEvent::NodeLeft {
                node_id: "only-node".into(),
                reason: NodeDepartureReason::Graceful,
            })
            .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;

            assert!(rt.current_topology().is_none());
        }
    }

    #[tokio::test]
    async fn channel_metrics_collected_with_full_config() {
        // Spawn a 2-worker exchange dataflow with MetricsConfig::full() and
        // verify that channel metrics report non-zero items/bytes.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();

        let opts = SpawnOptions::new().metrics(crate::metrics::MetricsConfig::full());
        let mut spawned = rt
            .spawn_multi::<u64, _>(
                "channel-metrics-test",
                2,
                |builder: &mut DataflowBuilder<u64>| {
                    builder
                        .source::<i32>("src", vec![(0u64, vec![1, 2, 3, 4, 5])])
                        .exchange("ex", |x: &i32| *x as u64)
                        .map("add", |_t, x| x + 1)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                opts,
            )
            .unwrap();

        // Drain outputs to let the dataflow complete.
        let receivers = spawned.take_all_outputs::<i32>("out").unwrap();
        for rx in receivers {
            while rx.recv().is_some() {}
        }

        // All workers share the same channel metrics collectors. Verify presence.
        let mut found_channel_data = false;
        for w in 0..2 {
            if let Some(m) = spawned.worker_mut(w).metrics() {
                if m.channel_count() > 0 && m.total_items_transferred() > 0 {
                    found_channel_data = true;
                    break;
                }
            }
        }
        assert!(
            found_channel_data,
            "expected channel metrics with non-zero items transferred"
        );

        spawned.cancel();
        let _ = spawned.join_blocking();
    }

    #[tokio::test]
    async fn activation_timeline_records_events() {
        // Spawn a 2-worker exchange dataflow with activation_timeline enabled
        // and verify that timeline events are recorded with valid timestamps.
        let rt = RuntimeHandle::new(RuntimeConfig::default()).unwrap();

        let opts = SpawnOptions::new().metrics(crate::metrics::MetricsConfig::full());
        let mut spawned = rt
            .spawn_multi::<u64, _>(
                "timeline-test",
                2,
                |builder: &mut DataflowBuilder<u64>| {
                    builder
                        .source::<i32>("src", vec![(0u64, vec![1, 2, 3, 4, 5])])
                        .exchange("ex", |x: &i32| *x as u64)
                        .map("add", |_t, x| x + 1)
                        .output("out")
                        .unwrap();
                    Ok(())
                },
                opts,
            )
            .unwrap();

        // Drain outputs to let the dataflow complete.
        let receivers = spawned.take_all_outputs::<i32>("out").unwrap();
        for rx in receivers {
            while rx.recv().is_some() {}
        }

        // Verify activation timeline events were recorded across workers.
        let mut total_events = 0usize;
        for w in 0..2 {
            if let Some(m) = spawned.worker_mut(w).metrics() {
                let events = m.drain_timeline_events();
                total_events += events.len();
                for ev in &events {
                    // Each event should have a valid duration and a non-zero start offset
                    // (except possibly the very first activation).
                    assert!(
                        ev.duration_us > 0 || ev.start_us > 0,
                        "event should have meaningful timing: start_us={}, duration_us={}",
                        ev.start_us,
                        ev.duration_us
                    );
                    assert!(ev.worker_index < 2, "worker_index out of range");
                }
            }
        }
        // At least some activations should have been recorded.
        assert!(
            total_events > 0,
            "expected activation timeline events to be recorded, got 0"
        );

        spawned.cancel();
        let _ = spawned.join_blocking();
    }
}
