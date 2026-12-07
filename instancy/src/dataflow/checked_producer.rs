use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::communication::checked_budget::{BudgetClass, BudgetLease};
use crate::communication::checked_tasks::CheckedTasks;
use crate::dataflow::channel_operators::{
    AsyncInputSender, AsyncOutputReceiver, RecvError, SendError,
};
use crate::dataflow::channels::wake::WakeHandle;
use crate::dataflow::operators::input::InputEvent;
use crate::dataflow::operators::output::OutputEvent;
use crate::dataflow::schedulable::{ChannelEndpoints, OperatorFactory};
use crate::dataflow::shell::{CountedInput, CountedOutput, OperatorLogic, OperatorShell};
use crate::dataflow::stage::StageId;
use crate::error::{CommunicationError, Error, ProgressError, Result};
use crate::progress::capability::Capability;
use crate::progress::frontier::Antichain;
use crate::progress::timestamp::Timestamp;

use super::checked_port::{self, PortItem, PortReceiver, PortSender};

/// One admitted event of a checked unary operator.
pub enum CheckedNotifyEvent<'a, T, D> {
    /// One data batch at its input time. The runtime owns the batch backing.
    Input(&'a T, &'a [D]),
    /// The input frontier has passed this requested time.
    Notification(&'a T),
}

/// Output for a single [`CheckedNotifyEvent`].
///
/// The runtime prepays the vector backing; the callback cannot resize it
/// beyond its declared limit or emit at another time. Any allocations owned
/// by individual records or by the callback still need the caller's budget.
pub struct CheckedNotifyOutput<D> {
    data: Vec<D>,
    limit: usize,
    can_notify: bool,
    notify: bool,
    failure: Option<&'static str>,
}

impl<D> CheckedNotifyOutput<D> {
    fn new(limit: usize, can_notify: bool) -> Self {
        Self {
            data: Vec::with_capacity(limit),
            limit,
            can_notify,
            notify: false,
            failure: None,
        }
    }

    /// Emit one record at the event's time, without growing the prepaid slot.
    ///
    /// Exceeding the declared bound fails the step even if the callback
    /// ignores the returned error.
    pub fn push(&mut self, record: D) -> Result<()> {
        if self.data.len() == self.limit {
            return self.refuse("checked callback exceeded its output record limit");
        }
        self.data.push(record);
        Ok(())
    }

    /// Request a notification for this input batch's time.
    ///
    /// Repeated requests for one time coalesce. A notification cannot request
    /// another notification for its completed time.
    pub fn notify(&mut self) -> Result<()> {
        if !self.can_notify {
            return self.refuse("a checked notification cannot request another notification");
        }
        self.notify = true;
        Ok(())
    }

    fn refuse(&mut self, reason: &'static str) -> Result<()> {
        self.failure.get_or_insert(reason);
        Err(setup_error(reason))
    }

    fn finish(self) -> Result<(Vec<D>, bool)> {
        match self.failure {
            Some(reason) => Err(setup_error(reason)),
            None => Ok((self.data, self.notify)),
        }
    }
}

fn setup_error(reason: &str) -> Error {
    CommunicationError::InvalidSetup(reason.into()).into()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn notify<T, D1, D2, F>(
    name: String,
    index: usize,
    stage: StageId,
    tasks: &CheckedTasks,
    mut input: CountedInput<T, D1>,
    mut output: CountedOutput<T, D2>,
    limits: (usize, std::num::NonZeroUsize),
    callback: F,
) -> Result<Box<dyn super::schedulable::SchedulableOperator>>
where
    T: Timestamp,
    D1: Send + 'static,
    D2: Send + 'static,
    F: FnMut(CheckedNotifyEvent<'_, T, D1>, &mut CheckedNotifyOutput<D2>) -> Result<()>
        + Send
        + 'static,
{
    let (output_limit, notification_limit) = (limits.0, limits.1.get());
    let bytes = notification_limit
        .checked_mul(std::mem::size_of::<(Capability<T>, bool)>())
        .filter(|&bytes| bytes <= isize::MAX as usize)
        .ok_or_else(|| setup_error("checked notification storage overflow"))?;
    let storage = tasks
        .budget()
        .try_reserve(bytes, BudgetClass::Metadata)
        .map_err(|error| CommunicationError::InvalidSetup(error.to_string()))?;
    input.prepare_checked(tasks)?;
    output.prepare_checked(tasks, output_limit, notification_limit)?;
    let logic = NotifyStep {
        callback,
        holds: Vec::with_capacity(notification_limit),
        output_limit,
        _types: std::marker::PhantomData,
        _storage: storage,
    };
    Ok(OperatorShell::new(name, index, stage, logic, input, output)
        .checked()
        .boxed())
}

struct NotifyStep<T: Timestamp, D1, D2, F> {
    callback: F,
    holds: Vec<(Capability<T>, bool)>,
    output_limit: usize,
    _types: std::marker::PhantomData<fn(D1) -> D2>,
    _storage: BudgetLease,
}

impl<T: Timestamp, D1, D2, F> NotifyStep<T, D1, D2, F> {
    fn ready(&self) -> Option<usize> {
        self.holds.iter().position(|(_, ready)| *ready)
    }
}

impl<T, D1, D2, F> OperatorLogic for NotifyStep<T, D1, D2, F>
where
    T: Timestamp,
    D1: Send + 'static,
    D2: Send + 'static,
    F: FnMut(CheckedNotifyEvent<'_, T, D1>, &mut CheckedNotifyOutput<D2>) -> Result<()>
        + Send
        + 'static,
{
    type Inputs = CountedInput<T, D1>;
    type Outputs = CountedOutput<T, D2>;
    type Time = T;

    fn wants_call(&self, input: &Self::Inputs) -> bool {
        input.has_pending() || self.ready().is_some()
    }

    fn call(&mut self, input: &mut Self::Inputs, output: &mut Self::Outputs) -> Result<bool> {
        if let Some(index) = self.ready() {
            let time = self.holds[index].0.time().clone();
            let mut step = CheckedNotifyOutput::new(self.output_limit, false);
            (self.callback)(CheckedNotifyEvent::Notification(&time), &mut step)?;
            let (records, _) = step.finish()?;
            output.queue_checked(time, (records, Default::default()))?;
            self.holds.swap_remove(index);
            return Ok(true);
        }

        let Some(time) = input.handle().peek_time().cloned() else {
            return Ok(false);
        };
        let already_held = self.holds.iter().any(|(held, _)| held.time() == &time);
        if !already_held {
            // Reserve the acquisition and its eventual release before the
            // callback sees the batch or changes its own state.
            output
                .reporter()
                .admit_checked_time(&time)
                .map_err(|error| CommunicationError::InvalidSetup(error.to_string()))?;
        }
        let mut step = CheckedNotifyOutput::new(self.output_limit, true);
        let (_, data, receipt) = input
            .handle()
            .next_on_credit()
            .ok_or_else(|| setup_error("checked callback lost its admitted input"))?;
        let received = (data, receipt);
        (self.callback)(CheckedNotifyEvent::Input(&time, &received.0), &mut step)?;
        let (records, notify) = step.finish()?;
        if notify && !already_held {
            let ready = !input.handle().frontier().less_equal(&time);
            self.holds.push((
                Capability::try_new(time.clone(), output.reporter().clone())?,
                ready,
            ));
        }
        output.queue_checked(time, (records, Default::default()))?;
        input.consume_checked(received.1.consumed.clone())?;
        Ok(true)
    }

    fn checks_justification(&self) -> bool {
        false // The event's input batch or held capability fixes the output time.
    }

    fn holds_work(&self) -> bool {
        !self.holds.is_empty()
    }

    fn has_ready_notifications(&self) -> bool {
        self.ready().is_some()
    }

    fn update_frontier(&mut self, meet: &dyn std::any::Any) {
        if let Some(frontier) = meet.downcast_ref::<Antichain<T>>() {
            for (capability, ready) in &mut self.holds {
                *ready = !frontier.less_equal(capability.time());
            }
        }
    }
}

pub(super) fn forward<T: Timestamp, D: Send + 'static>(
    name: String,
    index: usize,
    stage: StageId,
    tasks: &CheckedTasks,
    mut input: CountedInput<T, D>,
    mut output: CountedOutput<T, D>,
) -> Result<Box<dyn super::schedulable::SchedulableOperator>> {
    input.prepare_checked(tasks)?;
    output.prepare_checked(tasks, 0, 0)?;
    Ok(OperatorShell::new(
        name,
        index,
        stage,
        Forward::<T, D>(std::marker::PhantomData),
        input,
        output,
    )
    .checked()
    .boxed())
}

struct Forward<T, D>(std::marker::PhantomData<(T, D)>);

impl<T: Timestamp, D: Send + 'static> OperatorLogic for Forward<T, D> {
    type Inputs = CountedInput<T, D>;
    type Outputs = CountedOutput<T, D>;
    type Time = T;

    fn call(&mut self, input: &mut Self::Inputs, output: &mut Self::Outputs) -> Result<bool> {
        let Some((time, data, receipt)) = input.handle().next_on_credit() else {
            return Ok(false);
        };
        let (count, storage) = receipt.into_parts();
        output.queue_checked(time, (data, storage))?;
        input.consume_checked(count)?;
        Ok(true)
    }

    fn checks_justification(&self) -> bool {
        false // The forward keeps the input's time and data.
    }
}

pub(super) fn wire_input<T: Timestamp, D: Clone + Send + 'static>(
    name: String,
    index: usize,
    tasks: &CheckedTasks,
    wake: WakeHandle,
    open_inputs: Arc<AtomicUsize>,
) -> Result<(OperatorFactory, Box<dyn std::any::Any + Send>)> {
    let (sender, receiver) = checked_port::pair(tasks, wake)?;
    let mut receiver = Some(receiver);
    let factory = OperatorFactory::new(move |_ctx, mut endpoints: ChannelEndpoints| {
        let tasks = endpoints
            .checked
            .clone()
            .ok_or_else(|| setup_error("checked input requires a checked executor"))?;
        let mut output = endpoints.take_output::<T, D>(0, &name)?;
        output.prepare_checked(&tasks, 0, 2)?;
        let initial = T::minimum();
        output
            .reporter()
            .admit_checked_time(&initial)
            .map_err(|error| CommunicationError::InvalidSetup(error.to_string()))?;
        let receiver = receiver
            .take()
            .ok_or_else(|| setup_error("checked input already materialized"))?;
        let logic = InputStep {
            receiver,
            capability: Some(Capability::seeded(
                initial.clone(),
                output.reporter().clone(),
            )),
            current: initial,
            open_inputs: Arc::clone(&open_inputs),
        };
        Ok(
            OperatorShell::new(name.clone(), index, StageId::new(0), logic, (), output)
                .checked()
                .boxed(),
        )
    });
    Ok((factory, Box::new(AsyncInputSender::<T, D>::checked(sender))))
}

struct InputStep<T: Timestamp, D: Send + 'static> {
    receiver: PortReceiver<InputEvent<T, D>>,
    capability: Option<Capability<T>>,
    current: T,
    open_inputs: Arc<AtomicUsize>,
}

impl<T: Timestamp, D: Send + 'static> OperatorLogic for InputStep<T, D> {
    type Inputs = ();
    type Outputs = CountedOutput<T, D>;
    type Time = T;

    fn wants_call(&self, _: &()) -> bool {
        self.capability.is_some()
    }

    fn call(&mut self, _: &mut (), output: &mut Self::Outputs) -> Result<bool> {
        let Some(cap) = &mut self.capability else {
            return Ok(false);
        };
        match self.receiver.try_recv() {
            Ok(item) => match item.event {
                InputEvent::Data { time, data } => {
                    if !self.current.less_equal(&time) {
                        drop(data);
                        return Err(ProgressError::InputTimeBeforeFrontier {
                            time: format!("{time:?}"),
                            frontier: format!("{:?}", self.current),
                        }
                        .into());
                    }
                    output.queue_checked(time, (data, item.storage))?;
                }
                InputEvent::Frontier(time) => {
                    if time != self.current {
                        if !self.current.less_equal(&time) {
                            return Err(ProgressError::InvalidInputFrontier {
                                from: format!("{:?}", self.current),
                                to: format!("{time:?}"),
                            }
                            .into());
                        }
                        cap.downgrade(&time)?;
                        self.current = time;
                    }
                }
            },
            Err(RecvError::Empty) => return Ok(false),
            Err(RecvError::Disconnected) => {
                self.capability = None;
                self.open_inputs.fetch_sub(1, Ordering::SeqCst);
            }
        }
        Ok(true)
    }

    fn holds_work(&self) -> bool {
        self.capability.is_some()
    }

    fn close_external_input(&mut self) {
        self.receiver.close();
    }
}

pub(super) fn wire_output<T: Timestamp, D: Send + 'static>(
    name: String,
    index: usize,
    tasks: &CheckedTasks,
    wake: WakeHandle,
) -> Result<(OperatorFactory, Box<dyn std::any::Any + Send>)> {
    let (sender, receiver) = checked_port::pair(tasks, wake)?;
    let mut sender = Some(sender);
    let factory = OperatorFactory::new(move |_ctx, mut endpoints: ChannelEndpoints| {
        let tasks = endpoints
            .checked
            .clone()
            .ok_or_else(|| setup_error("checked output requires a checked executor"))?;
        let mut input = endpoints.take_input::<T, D>(0, &name)?;
        input.prepare_checked(&tasks)?;
        let logic = OutputStep {
            pending: None,
            sender: sender
                .take()
                .ok_or_else(|| setup_error("checked output already materialized"))?,
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            check: input.check_port().map(|port| {
                crate::progress::check::StoreCheck::new(port, crate::progress::check::Store::Egress)
            }),
        };
        Ok(
            OperatorShell::new(name.clone(), index, StageId::new(0), logic, input, ())
                .checked()
                .boxed(),
        )
    });
    Ok((
        factory,
        Box::new(AsyncOutputReceiver::<T, D>::checked(receiver)),
    ))
}

struct OutputStep<T: Timestamp, D: Send + 'static> {
    pending: Option<(PortItem<OutputEvent<T, D>>, (T, i64))>,
    sender: PortSender<OutputEvent<T, D>>,
    #[cfg(any(debug_assertions, feature = "progress-check"))]
    check: Option<crate::progress::check::StoreCheck<T>>,
}

impl<T: Timestamp, D: Send + 'static> OperatorLogic for OutputStep<T, D> {
    type Inputs = CountedInput<T, D>;
    type Outputs = ();
    type Time = T;

    fn call(&mut self, input: &mut Self::Inputs, _: &mut ()) -> Result<bool> {
        let (item, count) = if let Some((item, count)) = self.pending.take() {
            #[cfg(any(debug_assertions, feature = "progress-check"))]
            if let Some(check) = &self.check {
                check.remove(&count.0, count.1 as usize);
            }
            (item, count)
        } else {
            let Some((time, data, receipt)) = input.handle().next_on_credit() else {
                return Ok(false);
            };
            let (count, storage) = receipt.into_parts();
            (
                PortItem {
                    event: OutputEvent::data(time, data),
                    storage,
                },
                count,
            )
        };
        match self.sender.try_send(item) {
            Ok(()) => {
                input.consume_checked(count)?;
                Ok(true)
            }
            Err(SendError::Full(item)) => {
                #[cfg(any(debug_assertions, feature = "progress-check"))]
                if let Some(check) = &self.check {
                    check.add(&count.0, count.1 as usize);
                }
                self.pending = Some((item, count));
                Ok(false)
            }
            Err(SendError::Disconnected(_)) => Err(Error::ChannelClosed),
        }
    }

    fn holds_work(&self) -> bool {
        self.pending.is_some()
    }

    fn blocked(&self) -> bool {
        self.holds_work()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ignoring_a_writer_refusal_does_not_commit_partial_output() {
        let mut output = CheckedNotifyOutput::new(1, true);
        output.push(1).unwrap();
        let _ = output.push(2);
        assert!(output.finish().is_err());
    }
}
