//! Ownership and cancellation of the checked run's original Tokio tasks.

use std::collections::LinkedList;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::checked_budget::{BudgetClass, BudgetError, BudgetLease, CheckedBudget};

#[derive(Clone, Debug, thiserror::Error)]
pub(crate) enum CheckedFailure {
    #[error("checked transport budget: {0}")]
    Budget(#[from] BudgetError),
    #[error("checked transport protocol: {0}")]
    Protocol(&'static str),
    #[error("checked frame of {size} bytes exceeds the {max}-byte limit")]
    FrameTooLarge { size: usize, max: usize },
    #[error("checked peer connection closed")]
    PeerClosed,
    #[error("checked transport I/O: {0}")]
    Io(Arc<std::io::Error>),
    #[error("checked task {0} panicked")]
    TaskPanicked(&'static str),
    #[error("checked run was abandoned")]
    Abandoned,
    #[error("checked cleanup required forced cancellation")]
    CleanupForced,
    #[error("checked cleanup could not confirm every task was joined")]
    CleanupUnconfirmed,
}

/// Conservative Tokio `RawTask` header, trailer and waker overhead per task;
/// the future or blocking closure itself is charged separately by `size_of_val`.
const TASK_HEADER_BYTES: usize = 512;

struct TaskSlot {
    name: &'static str,
    handle: Option<JoinHandle<()>>,
    // Includes the spawned future or blocking closure and Tokio task allocation.
    _lease: BudgetLease,
}

struct TaskState {
    accepting: bool,
    slots: Vec<TaskSlot>,
    metadata: LinkedList<(BudgetLease, BudgetLease)>,
}

struct TaskInner {
    budget: CheckedBudget,
    state: Mutex<TaskState>,
    _registry_lease: BudgetLease,
    closing: CancellationToken,
    cancelled: CancellationToken,
    failure: watch::Sender<Option<Arc<CheckedFailure>>>,
    joining: AtomicBool,
    joined: Arc<AtomicBool>,
}

/// Cloneable handle passed to the actual reader, writer and bridge tasks.
#[derive(Clone)]
pub(crate) struct CheckedTasks {
    inner: Arc<TaskInner>,
}

/// The unique run owner. Dropping it signals abandonment; it is not a join.
pub(crate) struct CheckedTaskOwner {
    tasks: CheckedTasks,
}

impl CheckedTaskOwner {
    pub(crate) fn new(budget: CheckedBudget, max_tasks: usize) -> Result<Self, CheckedFailure> {
        let bytes = max_tasks
            .checked_mul(std::mem::size_of::<TaskSlot>())
            .and_then(|bytes| {
                bytes.checked_add(
                    std::mem::size_of::<TaskInner>() + 2 * std::mem::size_of::<usize>() + 128,
                )
            })
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: budget.snapshot().total,
            })?;
        let registry_lease = budget.try_reserve(bytes, BudgetClass::Metadata)?;
        let slots = Vec::with_capacity(max_tasks);
        let (failure, _) = watch::channel(None);
        Ok(Self {
            tasks: CheckedTasks {
                inner: Arc::new(TaskInner {
                    budget,
                    state: Mutex::new(TaskState {
                        accepting: true,
                        slots,
                        metadata: LinkedList::new(),
                    }),
                    _registry_lease: registry_lease,
                    closing: CancellationToken::new(),
                    cancelled: CancellationToken::new(),
                    failure,
                    joining: AtomicBool::new(false),
                    joined: Arc::new(AtomicBool::new(false)),
                }),
            },
        })
    }

    pub(crate) fn tasks(&self) -> CheckedTasks {
        self.tasks.clone()
    }

    /// Stop new registrations and ask owned tasks to drain and half-close.
    pub(crate) fn close(&self) {
        self.tasks.close();
    }

    /// Join the original task handles under one absolute deadline.
    ///
    /// Leave part of the deadline for aborting and awaiting remaining tasks.
    /// Handles still unjoined at the deadline stay registered and report
    /// `CleanupUnconfirmed`, never success.
    ///
    /// The caller must retain this owner and retry joining after an
    /// unconfirmed cleanup. Dropping the owner only signals abandonment and
    /// does not reap the retained handles. A later successful join remains a
    /// cleanup failure; it cannot erase the earlier timeout.
    pub(crate) async fn join_until(&self, deadline: Instant) -> Result<(), CheckedFailure> {
        let remaining = deadline.saturating_duration_since(Instant::now());
        let abort_window = (remaining / 4).min(std::time::Duration::from_millis(100));
        self.join(Some((deadline - abort_window, deadline))).await
    }

    /// Retain the run owner until every remaining original task is joined.
    ///
    /// The runtime supervisor owns this future after unconfirmed cleanup.
    /// It has no deadline because a blocking user callback cannot be forcibly
    /// terminated. Reaping never clears a previously recorded failure.
    pub(crate) async fn reap(self) -> Result<(), CheckedFailure> {
        self.join(None).await
    }

    async fn join(&self, deadlines: Option<(Instant, Instant)>) -> Result<(), CheckedFailure> {
        self.close();
        if self.tasks.inner.joining.swap(true, Ordering::AcqRel) {
            return Err(CheckedFailure::Protocol("concurrent cleanup"));
        }
        let _joining = JoiningGuard(&self.tasks.inner.joining);
        let count = self
            .tasks
            .inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .slots
            .len();
        let mut forced = false;

        for index in 0..count {
            let mut handle = TaskHandleGuard::take(&self.tasks, index);
            let Some(task) = handle.handle.as_mut() else {
                continue;
            };
            let result = match deadlines {
                Some((grace, _)) => tokio::time::timeout_at(grace, task).await,
                None => Ok(task.await),
            };
            match result {
                Ok(result) => {
                    handle.handle.take();
                    if let Err(error) = result {
                        if error.is_panic() {
                            self.tasks.fail(CheckedFailure::TaskPanicked(handle.name));
                        }
                        self.tasks.fail(CheckedFailure::CleanupForced);
                        forced = true;
                    }
                }
                Err(_) => {
                    let (_, deadline) =
                        deadlines.expect("only a deadline-bounded join can time out");
                    drop(handle);
                    // A later retry may reap the handles, but it must not
                    // turn a deadline failure into successful cleanup.
                    self.tasks.fail(CheckedFailure::CleanupForced);
                    self.tasks.abort_all();
                    let mut unconfirmed = false;
                    for remaining in 0..count {
                        let mut handle = TaskHandleGuard::take(&self.tasks, remaining);
                        let Some(task) = handle.handle.as_mut() else {
                            continue;
                        };
                        if tokio::time::timeout_at(deadline, task).await.is_ok() {
                            handle.handle.take();
                        } else {
                            unconfirmed = true;
                        }
                    }
                    if unconfirmed {
                        return Err(CheckedFailure::CleanupUnconfirmed);
                    }
                    self.tasks.inner.joined.store(true, Ordering::Release);
                    return Err(CheckedFailure::CleanupForced);
                }
            }
        }
        self.tasks.inner.joined.store(true, Ordering::Release);
        if forced {
            return Err(CheckedFailure::CleanupForced);
        }
        match self.tasks.failure() {
            Some(failure) => Err((*failure).clone()),
            None => Ok(()),
        }
    }
}

impl Drop for CheckedTaskOwner {
    fn drop(&mut self) {
        if !self.tasks.inner.joined.load(Ordering::Acquire) {
            self.tasks.fail(CheckedFailure::Abandoned);
            self.tasks.close();
        }
    }
}

struct JoiningGuard<'a>(&'a AtomicBool);

impl Drop for JoiningGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// Restores a checked-out handle if the cleanup future itself is dropped.
struct TaskHandleGuard {
    tasks: CheckedTasks,
    index: usize,
    name: &'static str,
    handle: Option<JoinHandle<()>>,
}

impl TaskHandleGuard {
    fn take(tasks: &CheckedTasks, index: usize) -> Self {
        let mut state = tasks.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let slot = &mut state.slots[index];
        Self {
            tasks: tasks.clone(),
            index,
            name: slot.name,
            handle: slot.handle.take(),
        }
    }
}

impl Drop for TaskHandleGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.handle.take() {
            self.tasks
                .inner
                .state
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .slots[self.index]
                .handle = Some(handle);
        }
    }
}

impl CheckedTasks {
    pub(crate) fn budget(&self) -> &CheckedBudget {
        &self.inner.budget
    }

    pub(crate) fn closing(&self) -> CancellationToken {
        self.inner.closing.clone()
    }

    pub(crate) fn cancellation(&self) -> CancellationToken {
        self.inner.cancelled.clone()
    }

    pub(crate) fn subscribe(&self) -> watch::Receiver<Option<Arc<CheckedFailure>>> {
        self.inner.failure.subscribe()
    }

    pub(crate) fn failure(&self) -> Option<Arc<CheckedFailure>> {
        self.inner.failure.borrow().clone()
    }

    /// The first failure wins and wakes every cancellation subscriber.
    pub(crate) fn fail(&self, failure: CheckedFailure) {
        self.inner.failure.send_if_modified(|slot| {
            if slot.is_some() {
                false
            } else {
                *slot = Some(Arc::new(failure));
                true
            }
        });
        self.inner.cancelled.cancel();
        self.inner.budget.wake_workers();
    }

    pub(crate) fn close(&self) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .accepting = false;
        self.inner.closing.cancel();
    }

    /// Order enqueueing against shutdown's admission close.
    pub(crate) fn with_admission<T>(
        &self,
        enqueue: impl FnOnce() -> Result<T, CheckedFailure>,
    ) -> Result<T, CheckedFailure> {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.accepting {
            return Err(CheckedFailure::Budget(BudgetError::Closed));
        }
        enqueue()
    }

    /// Keep a precharged allocation alive through worker and task teardown.
    pub(crate) fn retain_metadata(&self, lease: BudgetLease) -> Result<(), CheckedFailure> {
        if !lease.belongs_to(&self.inner.budget, BudgetClass::Metadata) {
            return Err(CheckedFailure::Protocol(
                "checked metadata has the wrong reservation",
            ));
        }
        let node_bytes = std::mem::size_of::<(BudgetLease, BudgetLease)>()
            + 2 * std::mem::size_of::<usize>()
            + 128;
        let node = self
            .inner
            .budget
            .try_reserve(node_bytes, BudgetClass::Metadata)?;
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.accepting {
            return Err(CheckedFailure::Budget(BudgetError::Closed));
        }
        state.metadata.push_back((lease, node));
        Ok(())
    }

    /// Reserve and register a slot before spawning the actual task.
    pub(crate) fn spawn<F>(
        &self,
        runtime: &tokio::runtime::Handle,
        name: &'static str,
        future: F,
    ) -> Result<(), CheckedFailure>
    where
        F: Future<Output = Result<(), CheckedFailure>> + Send + 'static,
    {
        let tasks = self.clone();
        let wrapped = async move {
            let mut future = std::pin::pin!(future);
            let outcome = std::future::poll_fn(|cx| {
                std::panic::catch_unwind(AssertUnwindSafe(|| future.as_mut().poll(cx)))
                    .map_or_else(|_| std::task::Poll::Ready(Err(())), |poll| poll.map(Ok))
            })
            .await;
            match outcome {
                Ok(Ok(())) => {}
                Ok(Err(failure)) => tasks.fail(failure),
                Err(_) => tasks.fail(CheckedFailure::TaskPanicked(name)),
            }
        };
        self.spawn_registered(name, std::mem::size_of_val(&wrapped), || {
            runtime.spawn(wrapped)
        })
    }

    /// Reserve and register a slot before spawning the original blocking task.
    /// Separately allocated native captures must already have their own leases.
    #[cfg(test)]
    pub(crate) fn spawn_blocking<F>(
        &self,
        runtime: &tokio::runtime::Handle,
        name: &'static str,
        closure: F,
    ) -> Result<(), CheckedFailure>
    where
        F: FnOnce() -> Result<(), CheckedFailure> + Send + 'static,
    {
        let tasks = self.clone();
        let wrapped = move || match std::panic::catch_unwind(AssertUnwindSafe(closure)) {
            Ok(Ok(())) => {}
            Ok(Err(failure)) => tasks.fail(failure),
            Err(_) => tasks.fail(CheckedFailure::TaskPanicked(name)),
        };
        self.spawn_registered(name, std::mem::size_of_val(&wrapped), || {
            runtime.spawn_blocking(wrapped)
        })
    }

    fn spawn_registered(
        &self,
        name: &'static str,
        task_bytes: usize,
        spawn: impl FnOnce() -> JoinHandle<()>,
    ) -> Result<(), CheckedFailure> {
        let bytes = task_bytes
            .checked_add(TASK_HEADER_BYTES)
            .ok_or(BudgetError::TooLarge {
                requested: usize::MAX,
                limit: self.inner.budget.snapshot().total,
            })?;
        let lease = self
            .inner
            .budget
            .try_reserve(bytes, BudgetClass::Metadata)?;
        let mut state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        if !state.accepting {
            return Err(CheckedFailure::Budget(BudgetError::Closed));
        }
        if state.slots.len() == state.slots.capacity() {
            return Err(CheckedFailure::Protocol("checked task capacity exceeded"));
        }
        let index = state.slots.len();
        state.slots.push(TaskSlot {
            name,
            handle: None,
            _lease: lease,
        });
        let handle = spawn();
        state.slots[index].handle = Some(handle);
        Ok(())
    }

    fn abort_all(&self) {
        let state = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        for slot in &state.slots {
            if let Some(handle) = &slot.handle {
                handle.abort();
            }
        }
    }
}

#[cfg(test)]
mod reaping_tests {
    use super::*;
    use futures_util::FutureExt;
    use std::num::NonZeroUsize;
    use std::time::Duration;

    #[tokio::test]
    async fn reaping_retains_blocking_captures_until_the_original_task_ends() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 1).unwrap();
        let tasks = owner.tasks();
        let capture = budget.try_reserve(128, BudgetClass::Metadata).unwrap();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        tasks
            .spawn_blocking(&tokio::runtime::Handle::current(), "reaped", move || {
                let _capture = capture;
                let _ = started_tx.send(());
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
        started_rx.await.unwrap();
        assert!(matches!(
            owner
                .join_until(Instant::now() + Duration::from_millis(20))
                .await,
            Err(CheckedFailure::CleanupUnconfirmed)
        ));
        let retained = budget.snapshot().metadata_used;
        let reaper = tokio::spawn(owner.reap());
        assert!(!reaper.is_finished());
        assert_eq!(budget.snapshot().metadata_used, retained);
        release_tx.send(()).unwrap();
        assert!(matches!(
            reaper.await.unwrap(),
            Err(CheckedFailure::CleanupForced)
        ));
        assert!(tasks.inner.state.lock().unwrap().slots[0].handle.is_none());
        assert_eq!(budget.snapshot().metadata_used, retained - 128);
    }

    #[tokio::test]
    async fn cancelling_a_reap_restores_the_original_handle() {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        let owner = CheckedTaskOwner::new(budget, 1).unwrap();
        let tasks = owner.tasks();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        tasks
            .spawn(&tokio::runtime::Handle::current(), "pending", async move {
                let _ = release_rx.await;
                Ok(())
            })
            .unwrap();
        assert!(owner.join(None).now_or_never().is_none());
        assert!(tasks.inner.state.lock().unwrap().slots[0].handle.is_some());
        release_tx.send(()).unwrap();
        owner.reap().await.unwrap();
        assert!(tasks.inner.state.lock().unwrap().slots[0].handle.is_none());
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::Duration;

    use super::*;

    fn owner(max_tasks: usize) -> CheckedTaskOwner {
        let budget = CheckedBudget::new(NonZeroUsize::new(128 * 1024).unwrap(), 8192).unwrap();
        CheckedTaskOwner::new(budget, max_tasks).unwrap()
    }

    #[tokio::test]
    async fn blocking_tasks_report_failures_and_panics() {
        let runtime = tokio::runtime::Handle::current();
        let failed = owner(1);
        failed
            .tasks()
            .spawn_blocking(&runtime, "failure", || {
                Err(CheckedFailure::Protocol("blocking failure"))
            })
            .unwrap();
        assert!(matches!(
            failed
                .join_until(Instant::now() + Duration::from_secs(5))
                .await,
            Err(CheckedFailure::Protocol("blocking failure"))
        ));

        let panicked = owner(1);
        panicked
            .tasks()
            .spawn_blocking(&runtime, "panic", || {
                panic!("blocking task panic");
            })
            .unwrap();
        assert!(matches!(
            panicked
                .join_until(Instant::now() + Duration::from_secs(5))
                .await,
            Err(CheckedFailure::TaskPanicked("panic"))
        ));
    }

    #[tokio::test]
    async fn blocking_task_timeout_retains_handle_and_retry_cannot_succeed() {
        let owner = owner(1);
        let tasks = owner.tasks();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        tasks
            .spawn_blocking(&tokio::runtime::Handle::current(), "blocked", move || {
                let _ = started_tx.send(());
                let _ = release_rx.recv();
                Ok(())
            })
            .unwrap();
        started_rx.await.unwrap();

        assert!(matches!(
            owner
                .join_until(Instant::now() + Duration::from_millis(20))
                .await,
            Err(CheckedFailure::CleanupUnconfirmed)
        ));
        assert!(tasks.inner.state.lock().unwrap().slots[0].handle.is_some());
        assert!(matches!(
            tasks.failure().as_deref(),
            Some(CheckedFailure::CleanupForced)
        ));

        release_tx.send(()).unwrap();
        assert!(matches!(
            owner
                .join_until(Instant::now() + Duration::from_secs(5))
                .await,
            Err(CheckedFailure::CleanupForced)
        ));
        assert!(tasks.inner.state.lock().unwrap().slots[0].handle.is_none());
    }

    #[tokio::test]
    async fn blocking_task_registration_failure_never_runs_closure() {
        let owner = owner(0);
        let tasks = owner.tasks();
        let ran = Arc::new(AtomicBool::new(false));
        let closure_ran = ran.clone();
        let metadata_before = tasks.budget().snapshot().metadata_used;
        assert!(matches!(
            tasks.spawn_blocking(&tokio::runtime::Handle::current(), "excess", move || {
                closure_ran.store(true, Ordering::Release);
                Ok(())
            }),
            Err(CheckedFailure::Protocol("checked task capacity exceeded"))
        ));
        assert!(!ran.load(Ordering::Acquire));
        assert_eq!(tasks.budget().snapshot().metadata_used, metadata_before);
        owner
            .join_until(Instant::now() + Duration::from_secs(5))
            .await
            .unwrap();
    }
}
