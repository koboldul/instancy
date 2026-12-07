use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::communication::checked_budget::{BudgetClass, BudgetLease};
use crate::communication::checked_tasks::{CheckedFailure, CheckedTasks};
use crate::dataflow::channel_operators::{RecvError, SendError};
use crate::dataflow::channels::pushpull::ReceiveLease;
use crate::dataflow::channels::wake::WakeHandle;
use crate::error::{CommunicationError, Error, Result};

pub(super) struct PortItem<E> {
    pub(super) event: E,
    pub(super) storage: ReceiveLease,
}

struct Slot<E> {
    pending: Option<PortItem<E>>,
    senders: usize,
    open: bool,
}

struct Port<E> {
    slot: Mutex<Slot<E>>,
    changed: Notify,
    wake: WakeHandle,
    tasks: CheckedTasks,
    _storage: BudgetLease,
}

impl<E> Port<E> {
    fn slot(&self) -> std::sync::MutexGuard<'_, Slot<E>> {
        self.slot.lock().unwrap_or_else(|error| error.into_inner())
    }

    fn notify(&self) {
        self.changed.notify_waiters();
        self.wake.notify();
    }

    async fn closed(&self) {
        loop {
            let changed = self.changed.notified();
            if !self.slot().open {
                return;
            }
            changed.await;
        }
    }
}

pub(super) struct PortSender<E>(Arc<Port<E>>);
pub(super) struct PortReceiver<E>(Arc<Port<E>>);

pub(super) fn pair<E>(
    tasks: &CheckedTasks,
    wake: WakeHandle,
) -> Result<(PortSender<E>, PortReceiver<E>)> {
    let bytes = std::mem::size_of::<Port<E>>() + 2 * std::mem::size_of::<usize>();
    let storage = tasks
        .budget()
        .try_reserve(bytes, BudgetClass::Metadata)
        .map_err(|error| CommunicationError::InvalidSetup(error.to_string()))?;
    let port = Arc::new(Port {
        slot: Mutex::new(Slot {
            pending: None,
            senders: 1,
            open: true,
        }),
        changed: Notify::new(),
        wake,
        tasks: tasks.clone(),
        _storage: storage,
    });
    Ok((PortSender(Arc::clone(&port)), PortReceiver(port)))
}

impl<E> PortSender<E> {
    pub(super) fn try_send(
        &self,
        item: PortItem<E>,
    ) -> std::result::Result<(), SendError<PortItem<E>>> {
        let mut slot = self.0.slot();
        if !slot.open {
            return Err(SendError::Disconnected(item));
        }
        if slot.pending.is_some() {
            return Err(SendError::Full(item));
        }
        slot.pending = Some(item);
        drop(slot);
        self.0.notify();
        Ok(())
    }

    pub(super) async fn send_input(&self, mut event: E, bytes: usize) -> Result<()> {
        let cancel = self.0.tasks.cancellation();
        loop {
            let changed = self.0.changed.notified();
            let (open, full) = {
                let slot = self.0.slot();
                (slot.open, slot.pending.is_some())
            };
            if !open || cancel.is_cancelled() {
                return Err(Error::ChannelClosed);
            }
            if full {
                tokio::select! {
                    _ = cancel.cancelled() => return Err(Error::ChannelClosed),
                    _ = changed => continue,
                }
            }
            let lease = tokio::select! {
                _ = self.0.closed() => return Err(Error::ChannelClosed),
                result = self.0.tasks.budget().reserve(bytes, BudgetClass::Decoded, &cancel) => result,
            };
            let lease = match lease {
                Ok(lease) => lease,
                Err(error) => {
                    if cancel.is_cancelled() {
                        return Err(Error::ChannelClosed);
                    }
                    self.0.tasks.fail(CheckedFailure::Budget(error));
                    return Err(CommunicationError::InvalidSetup(error.to_string()).into());
                }
            };
            match self.try_send(PortItem {
                event,
                storage: ReceiveLease::new(lease),
            }) {
                Ok(()) => return Ok(()),
                Err(SendError::Disconnected(_)) => return Err(Error::ChannelClosed),
                Err(SendError::Full(item)) => event = item.event,
            }
        }
    }
}

impl<E> Clone for PortSender<E> {
    fn clone(&self) -> Self {
        self.0.slot().senders += 1;
        Self(Arc::clone(&self.0))
    }
}

impl<E> Drop for PortSender<E> {
    fn drop(&mut self) {
        let last = {
            let mut slot = self.0.slot();
            slot.senders -= 1;
            slot.senders == 0
        };
        if last {
            self.0.notify();
        }
    }
}

impl<E> PortReceiver<E> {
    pub(super) fn try_recv(&self) -> std::result::Result<PortItem<E>, RecvError> {
        let mut slot = self.0.slot();
        if let Some(item) = slot.pending.take() {
            drop(slot);
            self.0.notify();
            Ok(item)
        } else if !slot.open || slot.senders == 0 {
            Err(RecvError::Disconnected)
        } else {
            Err(RecvError::Empty)
        }
    }

    pub(super) async fn recv(&mut self) -> Option<PortItem<E>> {
        loop {
            let changed = self.0.changed.notified();
            match self.try_recv() {
                Ok(item) => return Some(item),
                Err(RecvError::Disconnected) => return None,
                Err(RecvError::Empty) => changed.await,
            }
        }
    }

    pub(super) fn close(&self) {
        self.0.slot().open = false;
        self.0.notify();
    }
}

impl<E> Drop for PortReceiver<E> {
    fn drop(&mut self) {
        self.close();
        let pending = self.0.slot().pending.take();
        drop(pending);
    }
}
