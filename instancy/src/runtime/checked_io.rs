//! Checked ports keep output-EOF obligations separate from worker completion.

use std::mem::size_of;
use std::sync::Arc;

use tokio::sync::watch;

use super::{DataflowCompletion, SpawnedDataflow};
use crate::communication::checked_budget::{BudgetClass, BudgetLease, CheckedBudget};
use crate::dataflow::channel_operators::{AsyncInputSender, AsyncOutputReceiver};
use crate::dataflow::operators::output::OutputEvent;
use crate::error::{Error, Result, RuntimeError};
use crate::progress::timestamp::Timestamp;

const WATCH_METADATA_BYTES: usize = 4096;

#[derive(Clone, Copy, Debug)]
pub(super) struct OutputState {
    pub(super) remaining: usize,
    pub(super) abandoned: bool,
}

pub(super) struct OutputTracker {
    state: watch::Sender<OutputState>,
    _metadata: BudgetLease,
}

impl OutputTracker {
    pub(super) fn subscribe(&self) -> watch::Receiver<OutputState> {
        self.state.subscribe()
    }

    fn eof(&self) {
        self.state.send_modify(|state| {
            if let Some(remaining) = state.remaining.checked_sub(1) {
                state.remaining = remaining;
            } else {
                state.abandoned = true;
            }
        });
    }

    fn abandon(&self) {
        self.state.send_if_modified(|state| {
            if state.abandoned {
                false
            } else {
                state.abandoned = true;
                true
            }
        });
    }
}

pub(super) struct CheckedIoSplit<T: Timestamp> {
    pub(super) io: CheckedClusterIo<T>,
    pub(super) completions: Vec<DataflowCompletion>,
    pub(super) outputs: Arc<OutputTracker>,
}

/// Async ports for a checked cluster run, independent of its completion handle.
///
/// Every required output must be received through actual channel EOF. Dropping
/// an untaken output or a receiver before EOF refuses checked success.
pub struct CheckedClusterIo<T: Timestamp> {
    workers: Vec<SpawnedDataflow<T>>,
    local_worker_range: (usize, usize),
    total_workers: usize,
    outputs: Arc<OutputTracker>,
}

impl<T: Timestamp> CheckedClusterIo<T> {
    /// Storage for the completion array and the one output-tracker watch.
    pub(super) fn storage_bytes(local_workers: usize) -> Option<usize> {
        local_workers
            .checked_mul(size_of::<DataflowCompletion>())?
            .checked_add(size_of::<OutputTracker>())?
            .checked_add(WATCH_METADATA_BYTES)
    }

    /// The observer retains `outputs` until every completion has been consumed.
    pub(super) fn split(
        mut workers: Vec<SpawnedDataflow<T>>,
        local_worker_range: (usize, usize),
        total_workers: usize,
        budget: &CheckedBudget,
        metadata: BudgetLease,
    ) -> Result<CheckedIoSplit<T>> {
        let expected = Self::storage_bytes(workers.len())
            .ok_or_else(|| invalid_setup("checked I/O metadata overflow"))?;
        if !metadata.belongs_to(budget, BudgetClass::Metadata) || metadata.amount() < expected {
            return Err(invalid_setup("checked I/O metadata was not reserved"));
        }
        if local_worker_range.1.checked_sub(local_worker_range.0) != Some(workers.len())
            || local_worker_range.1 > total_workers
            || workers.iter().any(|worker| worker.completion.is_none())
        {
            return Err(invalid_setup("invalid checked I/O worker ownership"));
        }
        let remaining = workers
            .iter()
            .try_fold(0usize, |count, worker| {
                count.checked_add(worker.output_receivers.len())
            })
            .ok_or_else(|| invalid_setup("checked output count overflow"))?;
        let (state, _) = watch::channel(OutputState {
            remaining,
            abandoned: false,
        });
        let outputs = Arc::new(OutputTracker {
            state,
            _metadata: metadata,
        });
        let mut completions = Vec::with_capacity(workers.len());
        for worker in &mut workers {
            let completion = worker
                .completion
                .take()
                .ok_or_else(|| invalid_setup("checked worker completion was already taken"))?;
            completions.push(completion);
        }
        Ok(CheckedIoSplit {
            io: Self {
                workers,
                local_worker_range,
                total_workers,
                outputs: Arc::clone(&outputs),
            },
            completions,
            outputs,
        })
    }

    /// Number of workers hosted on this node.
    pub fn num_local_workers(&self) -> usize {
        self.workers.len()
    }

    /// Total number of workers across the topology.
    pub fn total_workers(&self) -> usize {
        self.total_workers
    }

    /// Global half-open worker range hosted on this node.
    pub fn local_worker_range(&self) -> (usize, usize) {
        self.local_worker_range
    }

    /// Take one local worker's input. A failed take leaves the port in place.
    pub fn take_async_input<D: Clone + Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<AsyncInputSender<T, D>> {
        self.worker_mut(local_idx)?.take_async_input(name)
    }

    /// Take one required output with an EOF witness.
    ///
    /// A failed take leaves the port and its obligation in place.
    pub fn take_async_output<D: Send + 'static>(
        &mut self,
        local_idx: usize,
        name: &str,
    ) -> Result<CheckedOutputReceiver<T, D>> {
        let inner = self.worker_mut(local_idx)?.take_async_output(name)?;
        Ok(CheckedOutputReceiver {
            inner,
            outputs: Arc::clone(&self.outputs),
            eof: false,
        })
    }

    fn worker_mut(&mut self, local_idx: usize) -> Result<&mut SpawnedDataflow<T>> {
        self.workers.get_mut(local_idx).ok_or_else(|| {
            invalid_setup(format!("checked local worker {local_idx} is out of range"))
        })
    }
}

impl<T: Timestamp> Drop for CheckedClusterIo<T> {
    fn drop(&mut self) {
        if self
            .workers
            .iter()
            .any(|worker| !worker.output_receivers.is_empty())
        {
            self.outputs.abandon();
        }
    }
}

/// A checked output receiver. Events and frontiers do not establish EOF.
pub struct CheckedOutputReceiver<T: Timestamp, D: Send + 'static> {
    inner: AsyncOutputReceiver<T, D>,
    outputs: Arc<OutputTracker>,
    eof: bool,
}

impl<T: Timestamp, D: Send + 'static> CheckedOutputReceiver<T, D> {
    /// Receive an event, recording successful drain only when the channel ends.
    pub async fn recv(&mut self) -> Option<OutputEvent<T, D>> {
        let event = self.inner.recv().await;
        if event.is_none() && !self.eof {
            self.eof = true;
            self.outputs.eof();
        }
        event
    }
}

impl<T: Timestamp, D: Send + 'static> Drop for CheckedOutputReceiver<T, D> {
    fn drop(&mut self) {
        if !self.eof {
            self.outputs.abandon();
        }
    }
}

fn invalid_setup(detail: impl Into<String>) -> Error {
    Error::Runtime(RuntimeError::InvalidConfig(detail.into()))
}

#[cfg(test)]
mod tests {
    use std::marker::PhantomData;
    use std::num::NonZeroUsize;

    use super::*;
    use crate::cancellation::CancellationToken;

    fn ports() -> (
        tokio::sync::mpsc::Sender<OutputEvent<u64, u64>>,
        CheckedIoSplit<u64>,
        CancellationToken,
    ) {
        let budget = CheckedBudget::new(NonZeroUsize::new(64 * 1024).unwrap(), 4096).unwrap();
        let metadata = budget
            .try_reserve(
                CheckedClusterIo::<u64>::storage_bytes(1).unwrap(),
                BudgetClass::Metadata,
            )
            .unwrap();
        let (sender, receiver) = tokio::sync::mpsc::channel::<OutputEvent<u64, u64>>(2);
        let cancel = CancellationToken::new();
        let worker = SpawnedDataflow {
            name: "checked-output".into(),
            cancel: cancel.clone(),
            completion: Some(DataflowCompletion::ready_ok()),
            input_senders: Vec::new(),
            output_receivers: vec![(
                "out".into(),
                std::any::type_name::<u64>(),
                Box::new(AsyncOutputReceiver::new(receiver)),
            )],
            metrics: None,
            _phantom: PhantomData,
        };
        let split = CheckedClusterIo::split(vec![worker], (0, 1), 1, &budget, metadata).unwrap();
        (sender, split, cancel)
    }

    #[tokio::test]
    async fn frontier_is_not_eof_and_repeated_eof_discharges_once() {
        let (sender, mut split, cancel) = ports();
        let state = split.outputs.subscribe();
        let mut output = split.io.take_async_output::<u64>(0, "out").unwrap();
        drop(split.io);
        assert!(!cancel.is_cancelled());
        sender.send(OutputEvent::Frontier(7)).await.unwrap();
        assert_eq!(output.recv().await, Some(OutputEvent::Frontier(7)));
        assert_eq!(state.borrow().remaining, 1);
        drop(sender);
        assert_eq!(output.recv().await, None);
        assert_eq!(output.recv().await, None);
        assert_eq!(state.borrow().remaining, 0);
        drop(output);
        assert!(!state.borrow().abandoned);
    }

    #[test]
    fn dropped_or_untaken_output_refuses_without_cancelling_empty_ports() {
        let (_sender, mut split, cancel) = ports();
        let state = split.outputs.subscribe();
        let output = split.io.take_async_output::<u64>(0, "out").unwrap();
        drop(split.io);
        assert!(!cancel.is_cancelled());
        assert!(!state.borrow().abandoned);
        drop(output);
        assert!(state.borrow().abandoned);

        let (_sender, split, _) = ports();
        let state = split.outputs.subscribe();
        drop(split.io);
        assert!(state.borrow().abandoned);
    }

    #[tokio::test]
    async fn failed_take_preserves_the_output_and_its_witness() {
        let (sender, mut split, _) = ports();
        let state = split.outputs.subscribe();
        assert!(split.io.take_async_output::<i32>(0, "out").is_err());
        assert!(!state.borrow().abandoned);
        let mut output = split.io.take_async_output::<u64>(0, "out").unwrap();
        drop(sender);
        assert!(output.recv().await.is_none());
        drop(split.io);
        assert_eq!(state.borrow().remaining, 0);
        assert!(!state.borrow().abandoned);
    }
}
