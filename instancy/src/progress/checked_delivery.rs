//! Checked progress ownership through application, not just queue removal.

use std::any::Any;
use std::num::NonZeroU64;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::Notify;

use crate::communication::checked_budget::BudgetLease;
use crate::communication::checked_tasks::{CheckedFailure, CheckedTasks};
use crate::communication::checked_transport::CheckedPayload;

use super::progress_channel::ProgressBatch;

pub(crate) struct ProgressApplySignal {
    applied: AtomicU64,
    abandoned: AtomicBool,
    notify: Notify,
    tasks: CheckedTasks,
    _storage: Arc<dyn Any + Send + Sync>,
}

impl ProgressApplySignal {
    /// The caller precharges this lane's persistent metadata before allocation.
    pub(crate) fn new(tasks: CheckedTasks, storage: Arc<dyn Any + Send + Sync>) -> Arc<Self> {
        Arc::new(Self {
            applied: AtomicU64::new(0),
            abandoned: AtomicBool::new(false),
            notify: Notify::new(),
            tasks,
            _storage: storage,
        })
    }

    pub(crate) fn abandon(&self) {
        self.abandoned.store(true, Ordering::Release);
        self.tasks.fail(CheckedFailure::Protocol(
            "checked progress was dropped before application",
        ));
        self.notify.notify_one();
    }
}

struct ApplyGuard {
    payload: Option<CheckedPayload>,
    decoded: Option<BudgetLease>,
    signal: Arc<ProgressApplySignal>,
    generation: NonZeroU64,
    applied: bool,
}

impl Drop for ApplyGuard {
    fn drop(&mut self) {
        if !self.applied {
            self.signal.abandon();
        }
        drop(self.payload.take());
        drop(self.decoded.take());
        if self.applied {
            self.signal
                .applied
                .store(self.generation.get(), Ordering::Release);
        }
        self.signal.notify.notify_one();
    }
}

/// Typed storage drops before the guard releases wire and decode ownership.
pub(crate) struct CheckedProgressDelivery<T> {
    pub(crate) batch: ProgressBatch<T>,
    guard: ApplyGuard,
}

impl<T> CheckedProgressDelivery<T> {
    pub(crate) fn new(
        batch: ProgressBatch<T>,
        payload: CheckedPayload,
        decoded: BudgetLease,
        signal: Arc<ProgressApplySignal>,
        generation: NonZeroU64,
    ) -> Self {
        Self {
            batch,
            guard: ApplyGuard {
                payload: Some(payload),
                decoded: Some(decoded),
                signal,
                generation,
                applied: false,
            },
        }
    }

    pub(crate) fn receipt(&self) -> ProgressApplied {
        ProgressApplied {
            signal: Arc::clone(&self.guard.signal),
            generation: self.guard.generation,
        }
    }

    pub(crate) fn applied(self) {
        let Self { batch, mut guard } = self;
        drop(batch);
        guard.applied = true;
    }
}

pub(crate) struct ProgressApplied {
    signal: Arc<ProgressApplySignal>,
    generation: NonZeroU64,
}

impl ProgressApplied {
    pub(crate) async fn wait(self) -> Result<(), CheckedFailure> {
        loop {
            let mut notified = std::pin::pin!(self.signal.notify.notified());
            notified.as_mut().enable();
            if self.signal.abandoned.load(Ordering::Acquire) {
                return Err(CheckedFailure::Protocol(
                    "checked progress was dropped before application",
                ));
            }
            if self.signal.applied.load(Ordering::Acquire) >= self.generation.get() {
                return Ok(());
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::NonZeroUsize;
    use std::sync::Mutex;
    use std::sync::atomic::AtomicUsize;
    use std::time::Duration;

    use futures_util::FutureExt;
    use tokio::time::Instant;

    use crate::communication::checked_budget::{BudgetClass, CheckedBudget};
    use crate::communication::checked_tasks::CheckedTaskOwner;
    use crate::progress::progress_channel::{ProgressChange, ProgressReceiver, SharedBuffer};

    type Lane = (
        CheckedTaskOwner,
        CheckedBudget,
        Arc<Mutex<SharedBuffer<u64>>>,
        ProgressReceiver<u64>,
    );

    fn lane() -> Lane {
        let budget = CheckedBudget::new(NonZeroUsize::new(1 << 20).unwrap(), 1 << 16).unwrap();
        let owner = CheckedTaskOwner::new(budget.clone(), 0).unwrap();
        let storage = Arc::new(budget.try_reserve(8192, BudgetClass::Metadata).unwrap());
        let buffer = Arc::new(Mutex::new(SharedBuffer::new_checked(
            owner.tasks(),
            storage,
        )));
        let receiver = ProgressReceiver::new_checked(Arc::clone(&buffer));
        (owner, budget, buffer, receiver)
    }

    fn enqueue(
        buffer: &Mutex<SharedBuffer<u64>>,
        budget: &CheckedBudget,
        batch: ProgressBatch<u64>,
    ) -> ProgressApplied {
        let mut buffer = buffer.lock().unwrap();
        let mailbox = buffer.checked.as_mut().unwrap();
        assert!(mailbox.batch.is_none());
        let delivery = CheckedProgressDelivery {
            batch,
            guard: ApplyGuard {
                payload: None,
                decoded: Some(
                    budget
                        .try_reserve(128, BudgetClass::ProgressDecoded)
                        .unwrap(),
                ),
                signal: Arc::clone(&mailbox.signal),
                generation: NonZeroU64::MIN,
                applied: false,
            },
        };
        let receipt = delivery.receipt();
        mailbox.batch = Some(delivery);
        receipt
    }

    #[tokio::test]
    async fn dequeue_keeps_decode_credit_and_does_not_acknowledge_application() {
        let (owner, budget, buffer, receiver) = lane();
        let receipt = enqueue(
            &buffer,
            &budget,
            ProgressBatch::flat(vec![ProgressChange::source(0, 0, 1, 1)]),
        );
        let mut applied = Box::pin(receipt.wait());
        let delivery = receiver.take_checked_with_state().unwrap().0.unwrap();
        assert_eq!(budget.snapshot().decoded_used, 128);
        assert!(applied.as_mut().now_or_never().is_none());

        delivery.applied();
        applied.await.unwrap();
        assert_eq!(budget.snapshot().decoded_used, 0);
        buffer.lock().unwrap().sealed = true;
        drop(receiver);
        owner
            .join_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn receiver_abandonment_does_not_release_a_tracker_owned_batch() {
        let (owner, budget, buffer, receiver) = lane();
        let receipt = enqueue(
            &buffer,
            &budget,
            ProgressBatch::flat(vec![ProgressChange::source(0, 0, 1, 1)]),
        );
        let delivery = receiver.take_checked_with_state().unwrap().0.unwrap();
        let metadata = budget.snapshot().metadata_used;
        drop(receiver);
        drop(buffer);
        assert!(receipt.wait().await.is_err());
        assert_eq!(budget.snapshot().decoded_used, 128);
        assert_eq!(budget.snapshot().metadata_used, metadata);

        drop(delivery);
        assert_eq!(budget.snapshot().decoded_used, 0);
        assert!(budget.snapshot().metadata_used < metadata);
        assert!(matches!(
            owner
                .join_until(Instant::now() + Duration::from_secs(1))
                .await,
            Err(CheckedFailure::Protocol(_))
        ));
    }

    struct ObserveDrop {
        budget: CheckedBudget,
        observed: Arc<AtomicUsize>,
    }

    impl Drop for ObserveDrop {
        fn drop(&mut self) {
            self.observed
                .store(self.budget.snapshot().decoded_used, Ordering::SeqCst);
        }
    }

    #[tokio::test]
    async fn nested_storage_drops_before_credit_returns_and_receipt_completes() {
        let (owner, budget, buffer, receiver) = lane();
        let observed = Arc::new(AtomicUsize::new(0));
        let receipt = enqueue(
            &buffer,
            &budget,
            ProgressBatch {
                root: Vec::new(),
                scopes: vec![(
                    1,
                    Arc::new(ObserveDrop {
                        budget: budget.clone(),
                        observed: Arc::clone(&observed),
                    }),
                )],
            },
        );
        receiver
            .take_checked_with_state()
            .unwrap()
            .0
            .unwrap()
            .applied();
        assert_eq!(observed.load(Ordering::SeqCst), 128);
        assert_eq!(budget.snapshot().decoded_used, 0);
        receipt.wait().await.unwrap();
        buffer.lock().unwrap().sealed = true;
        drop(receiver);
        owner
            .join_until(Instant::now() + Duration::from_secs(1))
            .await
            .unwrap();
    }
}
