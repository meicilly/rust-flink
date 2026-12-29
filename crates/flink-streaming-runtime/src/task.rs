//! A bounded, mailbox-driven one-input task. A scheduler can also feed one event
//! at a time with process_input, interleaving several tasks on the same thread.
mod channel_state;
use channel_state::TaskChannels;

use crate::{
    worker::AsyncWorker, AsyncTaskController, BarrierAction, CheckpointBarrierHandler,
    MailboxProcessor, MemoryCheckpointStreamFactory, OneInputStreamOperator,
    SingleCheckpointBarrierHandler, StatusWatermarkValve, StreamElement, StreamTask,
    TestProcessingTimeService, WatermarkEvent, CONTROL_PRIORITY,
};
use flink_core::{StateFuture, Watermark, WatermarkStatus};
use flink_network::{BarrierOptions, CheckpointBarrier, InputChannelInfo};
use flink_state::{
    CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState, TaskStateSnapshot,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Arc,
    },
    time::Duration,
};
use tokio::task::AbortHandle;

pub const DEFAULT_INPUT: InputChannelInfo = InputChannelInfo {
    gate_index: 0,
    channel_index: 0,
};

#[derive(Debug)]
pub enum TaskInput<I> {
    Element(InputChannelInfo, StreamElement<I>),
    ProcessingTime(i64),
    Barrier(InputChannelInfo, CheckpointBarrier),
    CancelCheckpointMarker(InputChannelInfo, u64),
    EndOfPartition(InputChannelInfo),
    TriggerCheckpoint(CheckpointBarrier),
    CheckpointComplete(u64),
    CheckpointAborted(u64),
}

impl<I> TaskInput<I> {
    // Cancellation markers can overtake data on a blocked channel. The
    // barrier handler still validates the marker's channel before aborting.
    fn ordered_channel(&self) -> Option<InputChannelInfo> {
        match self {
            Self::Element(c, _) | Self::Barrier(c, _) | Self::EndOfPartition(c) => Some(*c),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub struct TaskCancellation {
    cancelled: Arc<AtomicBool>,
    executor: Arc<dyn crate::MailboxExecutor>,
}

impl TaskCancellation {
    pub fn cancel(&self) {
        if !self.cancelled.swap(true, Ordering::AcqRel) {
            // Wake a suspended default action or a yield waiting for state I/O.
            let _ = self.executor.execute(Box::new(|| Err(cancelled())));
        }
    }
    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }
}

fn cancelled() -> RhError {
    RhError::new(ErrorCode::Cancelled, "stream task cancelled")
}

struct QueuedInput<I> {
    input: TaskInput<I>,
    recorded: Option<u64>,
}

struct PendingSnapshot {
    result: mpsc::Receiver<Result<OperatorSubtaskState>>,
    work: AbortHandle,
}
impl Drop for PendingSnapshot {
    fn drop(&mut self) {
        self.work.abort();
    }
}

#[derive(PartialEq, Eq)]
enum Phase {
    Created,
    Opening,
    Running,
    Finished,
    Closed,
}

pub struct OneInputStreamTask<I, O: OneInputStreamOperator<I>> {
    pub operator: O,
    pub output: Vec<StreamElement<O::Output>>,
    pub clock: TestProcessingTimeService,
    phase: Phase,
    mailbox: Arc<MailboxProcessor>,
    cancellation: TaskCancellation,
    async_state: Option<Arc<dyn AsyncTaskController>>,
    inputs: VecDeque<QueuedInput<I>>,
    channels: TaskChannels<I, O::Output>,
    open: BTreeSet<InputChannelInfo>,
    blocked: BTreeSet<InputChannelInfo>,
    valve: StatusWatermarkValve,
    last_watermark_status: WatermarkStatus,
    alignment: SingleCheckpointBarrierHandler,
    storage: Arc<dyn CheckpointStreamFactory>,
    worker: Option<AsyncWorker>,
    pending: BTreeMap<u64, PendingSnapshot>,
    snapshots: BTreeMap<u64, TaskStateSnapshot>,
    latest_trigger: Option<u64>,
    latest_complete: Option<u64>,
}

pub type DefaultStreamTask<I, O> = OneInputStreamTask<I, O>;

impl<I, O: OneInputStreamOperator<I>> OneInputStreamTask<I, O> {
    pub fn new(operator: O) -> Self {
        Self::with_channels(operator, [DEFAULT_INPUT])
    }

    pub fn with_channels(
        operator: O,
        channels: impl IntoIterator<Item = InputChannelInfo>,
    ) -> Self {
        let open: BTreeSet<_> = channels.into_iter().collect();
        let mailbox = Arc::new(MailboxProcessor::new());
        Self {
            operator,
            output: Vec::new(),
            clock: TestProcessingTimeService::default(),
            phase: Phase::Created,
            cancellation: TaskCancellation {
                cancelled: Arc::default(),
                executor: mailbox.executor(CONTROL_PRIORITY),
            },
            mailbox,
            async_state: None,
            inputs: VecDeque::new(),
            channels: TaskChannels::default(),
            blocked: BTreeSet::new(),
            valve: StatusWatermarkValve::new(open.iter().copied()),
            last_watermark_status: WatermarkStatus::Active,
            alignment: SingleCheckpointBarrierHandler::new(open.iter().copied()),
            open,
            storage: Arc::new(MemoryCheckpointStreamFactory),
            worker: None,
            pending: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            latest_trigger: None,
            latest_complete: None,
        }
    }

    pub fn set_checkpoint_storage(&mut self, storage: Arc<dyn CheckpointStreamFactory>) {
        self.storage = storage;
    }

    pub fn set_async_state_controller(&mut self, controller: Arc<dyn AsyncTaskController>) {
        self.async_state = Some(controller);
    }

    pub fn cancellation_handle(&self) -> TaskCancellation {
        self.cancellation.clone()
    }

    pub fn enqueue_input(&mut self, input: TaskInput<I>) {
        self.inputs.push_back(QueuedInput {
            input,
            recorded: None,
        });
    }

    pub fn take_output(&mut self) -> Vec<StreamElement<O::Output>> {
        std::mem::take(&mut self.output)
    }

    fn ensure_running(&self) -> Result<()> {
        if self.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        if self.phase != Phase::Running {
            return Err(RhError::new(ErrorCode::State, "task is not running"));
        }
        Ok(())
    }

    fn emit_watermark_event(&mut self, event: WatermarkEvent) -> Result<()> {
        if let Some(driver) = &self.async_state {
            driver.barrier()?;
        }
        match event {
            WatermarkEvent::Watermark(mark) => {
                self.operator.process_watermark(mark, &mut self.output)?
            }
            WatermarkEvent::Status(status) => {
                self.operator
                    .process_watermark_status(status, &mut self.output)?;
                self.last_watermark_status = status;
            }
        }
        if let Some(driver) = &self.async_state {
            driver.drain()?;
        }
        Ok(())
    }

    fn apply_alignment(
        &mut self,
        actions: Vec<BarrierAction>,
        cut: Option<(InputChannelInfo, usize)>,
    ) -> Result<()> {
        let aborting = actions.iter().find_map(|a| {
            if let BarrierAction::Abort(id) = a {
                Some(*id)
            } else {
                None
            }
        });
        for action in actions {
            match action {
                BarrierAction::Block(c) => {
                    self.blocked.insert(c);
                }
                BarrierAction::Resume(c) => {
                    self.blocked.remove(&c);
                }
                BarrierAction::Trigger(barrier) => self.trigger_checkpoint_on_barrier(barrier)?,
                BarrierAction::Abort(id) => self.notify_checkpoint_aborted(id)?,
                BarrierAction::StartChannelState(barrier) => {
                    if self.latest_trigger.is_none_or(|id| id < barrier.id) {
                        if let Err(e) = self.start_capture(barrier, cut) {
                            self.channels.abort(barrier.id, &e);
                            return Err(e);
                        }
                    }
                }
                BarrierAction::StopChannelState(id) => {
                    if aborting != Some(id) {
                        if let Err(e) = self.finish_capture(id) {
                            self.channels.abort(id, &e);
                            self.pending.remove(&id);
                            return Err(e);
                        }
                    }
                }
                // Network announcements are handled by CheckpointedInputGate.
                // The local queue promotes barriers directly in poll_next_input.
                BarrierAction::Prioritize(..) => {}
            }
        }
        Ok(())
    }

    /// Processes a single input on the owner thread. Post-barrier records on a
    /// blocked channel stay queued until all other channels have aligned.
    pub fn process_input(&mut self, input: TaskInput<I>) -> Result<()> {
        self.process_at(input, None, self.inputs.len())
    }

    fn process_at(
        &mut self,
        input: TaskInput<I>,
        recorded: Option<u64>,
        position: usize,
    ) -> Result<()> {
        self.ensure_running()?;
        self.poll_alignment_timeout()?;
        if let Some(c) = input.ordered_channel() {
            if !self.open.contains(&c) {
                return Err(RhError::new(
                    ErrorCode::Network,
                    "closed or unknown input channel",
                ));
            }
            if self.blocked.contains(&c)
                && !matches!(&input, TaskInput::Barrier(_, b) if b.options == BarrierOptions::Unaligned)
            {
                self.inputs.push_back(QueuedInput { input, recorded });
                return Ok(());
            }
        }
        if let TaskInput::Element(channel, element) = &input {
            if let Err(e) = self.channels.persist_element(*channel, element, recorded) {
                if let Some(capture) = &self.channels.capture {
                    let id = capture.id;
                    self.channels.abort(id, &e);
                    self.pending.remove(&id);
                }
                return Err(e);
            }
        }
        match input {
            TaskInput::Element(channel, element) => match element {
                StreamElement::Record(record) => {
                    self.operator.process_element(record, &mut self.output)?
                }
                StreamElement::LatencyMarker(marker) => self
                    .operator
                    .process_latency_marker(marker, &mut self.output)?,
                StreamElement::Watermark(mark) => {
                    if let Some(event) = self.valve.input_watermark(channel, mark)? {
                        self.emit_watermark_event(event)?;
                    }
                }
                StreamElement::WatermarkStatus(status) => {
                    for event in self.valve.input_watermark_status(channel, status)? {
                        self.emit_watermark_event(event)?;
                    }
                }
            },
            TaskInput::ProcessingTime(time) => {
                self.clock.set_current_time(time)?;
                self.poll_alignment_timeout()?;
                self.operator
                    .advance_processing_time(time, &mut self.output)?;
            }
            TaskInput::Barrier(channel, barrier) => {
                self.receive_barrier(channel, barrier.id, position)?;
                let actions = self.alignment.process_barrier(barrier, channel, false)?;
                self.arm_timeout(barrier);
                self.apply_alignment(actions, Some((channel, position)))?;
                self.poll_alignment_timeout()?;
            }
            TaskInput::CancelCheckpointMarker(channel, id) => {
                let actions = self
                    .alignment
                    .process_cancel_checkpoint_marker(id, channel)?;
                self.apply_alignment(actions, None)?;
            }
            TaskInput::EndOfPartition(channel) => {
                self.open.remove(&channel);
                let actions = self.alignment.process_end_of_partition(channel)?;
                self.apply_alignment(actions, None)?;
                for event in self.valve.end_channel(channel)? {
                    self.emit_watermark_event(event)?;
                }
            }
            TaskInput::TriggerCheckpoint(barrier) => {
                self.trigger_checkpoint(barrier)?;
            }
            TaskInput::CheckpointComplete(id) => self.notify_checkpoint_complete(id)?,
            TaskInput::CheckpointAborted(id) => {
                let actions = self.alignment.process_cancellation_barrier(id);
                self.apply_alignment(actions, None)?;
                self.notify_checkpoint_aborted(id)?;
            }
        }
        self.try_flush_output()?;
        Ok(())
    }

    /// Process one queued item without implicitly closing idle channels. A
    /// priority barrier can bypass data, but not an earlier control event.
    pub fn poll_next_input(&mut self) -> Result<bool> {
        self.ensure_running()?;
        self.poll_alignment_timeout()?;
        let priority = self.inputs.iter().position(|q| !matches!(q.input, TaskInput::Element(..)))
            .filter(|&i| matches!(&self.inputs[i].input, TaskInput::Barrier(_, b)
                if b.options == BarrierOptions::Unaligned || self.channels.capture.as_ref().is_some_and(|s| s.id == b.id)));
        let index = priority.or_else(|| {
            self.inputs.iter().position(|q| {
                q.input
                    .ordered_channel()
                    .is_none_or(|c| !self.blocked.contains(&c))
            })
        });
        let Some(index) = index else {
            return Ok(false);
        };
        let queued = self.inputs.remove(index).unwrap();
        self.process_at(queued.input, queued.recorded, index)?;
        Ok(true)
    }

    /// Prepare the snapshot on the task thread and persist the frozen image on
    /// a worker. The trigger result indicates acceptance, not coordinator commit.
    pub fn trigger_checkpoint(&mut self, barrier: CheckpointBarrier) -> Result<bool> {
        if !self.is_running() || self.latest_trigger.is_some_and(|id| barrier.id <= id) {
            return Ok(false);
        }
        let result = self.prepare_checkpoint(barrier);
        if let Err(error) = &result {
            self.channels.abort(barrier.id, error);
        }
        result
    }

    fn prepare_checkpoint(&mut self, barrier: CheckpointBarrier) -> Result<bool> {
        // A source/RPC trigger has no further input barriers to wait for.
        if barrier.options == BarrierOptions::Unaligned
            && self
                .channels
                .capture
                .as_ref()
                .is_none_or(|c| c.id != barrier.id)
        {
            self.start_capture(barrier, None)?;
            self.finish_capture(barrier.id)?;
        }
        if let Some(driver) = &self.async_state {
            driver.barrier()?;
        }
        self.operator.prepare_snapshot_pre_barrier(barrier.id)?;
        let channels = self.broadcast_barrier(barrier)?;
        let storage = self.channels.factory(barrier.id, &self.storage)?;
        let snapshot = crate::snapshot::with_channel_state(
            self.operator.snapshot_state(barrier, storage),
            channels,
        );
        if self.worker.is_none() {
            self.worker = Some(AsyncWorker::new()?);
        }
        let (tx, result) = mpsc::channel();
        let work = self.worker.as_ref().unwrap().spawn(async move {
            let _ = tx.send(snapshot.await);
        });
        self.pending
            .insert(barrier.id, PendingSnapshot { result, work });
        self.latest_trigger = Some(barrier.id);
        Ok(true)
    }

    pub fn wait_for_checkpoint(&mut self, id: u64) -> Result<Option<&TaskStateSnapshot>> {
        // The mailbox must stay available to receive the remaining barriers.
        if self.channels.capture.as_ref().is_some_and(|c| c.id == id) {
            return Ok(None);
        }
        if let Some(pending) = self.pending.remove(&id) {
            let state = loop {
                if self.cancellation.is_cancelled() {
                    return Err(cancelled());
                }
                match pending.result.recv_timeout(Duration::from_millis(10)) {
                    Ok(Ok(state)) => break state,
                    Ok(Err(e)) => {
                        self.channels.abort(id, &e);
                        return Err(e);
                    }
                    Err(mpsc::RecvTimeoutError::Timeout) => continue,
                    Err(mpsc::RecvTimeoutError::Disconnected) => {
                        return Err(RhError::new(
                            ErrorCode::Checkpoint,
                            "snapshot worker stopped",
                        ));
                    }
                }
            };
            self.snapshots.insert(
                id,
                TaskStateSnapshot {
                    subtask_states_by_operator_id: [(self.operator.operator_id(), state)].into(),
                    ..Default::default()
                },
            );
        }
        Ok(self.snapshots.get(&id))
    }

    pub fn latest_completed_checkpoint(&self) -> Option<(u64, &TaskStateSnapshot)> {
        let id = self.latest_complete?;
        Some((id, self.snapshots.get(&id)?))
    }

    /// Complete bounded event time before finish, including for an idle input.
    pub fn finish_input(&mut self) -> Result<()> {
        self.ensure_running()?;
        if !self.blocked.is_empty() || !self.inputs.is_empty() {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "input still pending at end of task",
            ));
        }
        if self.valve.current_watermark() < Watermark::MAX_WATERMARK {
            // Once the last channel ends the valve has zero active channels
            // regardless of whether it actually emitted Idle.
            if self.last_watermark_status == WatermarkStatus::Idle {
                self.emit_watermark_event(WatermarkEvent::Status(WatermarkStatus::Active))?;
            }
            self.emit_watermark_event(WatermarkEvent::Watermark(Watermark::MAX_WATERMARK))?;
        }
        if let Some(driver) = &self.async_state {
            driver.drain()?;
        }
        self.operator.finish(&mut self.output)?;
        if let Some(driver) = &self.async_state {
            driver.drain()?;
        }
        self.try_flush_output()?;
        if let Some(capture) = &self.channels.capture {
            self.finish_capture(capture.id)?;
        }
        while let Some(&id) = self.pending.keys().next() {
            self.wait_for_checkpoint(id)?;
        }
        self.phase = Phase::Finished;
        Ok(())
    }

    pub fn clean_up(&mut self) -> Result<()> {
        if self.phase == Phase::Closed {
            return Ok(());
        }
        let close_operator = self.phase != Phase::Created;
        self.phase = Phase::Closed;
        self.mailbox.close();
        self.clock.shutdown_service();
        self.inputs.clear();
        for &id in self.pending.keys() {
            self.channels.abort(id, &cancelled());
        }
        let channels = self.channels.close();
        self.pending.clear();
        self.worker.take();
        let shutdown = self
            .async_state
            .take()
            .map_or(Ok(()), |driver| driver.shutdown());
        let close = if close_operator {
            self.operator.close()
        } else {
            Ok(())
        };
        channels.and(shutdown).and(close)
    }
}

impl<I, O: OneInputStreamOperator<I>> CheckpointListener for OneInputStreamTask<I, O> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        if self.latest_complete.is_some_and(|last| last >= id)
            || self.wait_for_checkpoint(id)?.is_none()
        {
            return Ok(());
        }
        self.channels.complete(id);
        self.operator.notify_checkpoint_complete(id)?;
        self.latest_complete = Some(id);
        self.snapshots.retain(|&key, _| key >= id);
        self.pending.retain(|&key, _| key > id);
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        if self.latest_complete.is_some_and(|last| last >= id) {
            return Ok(());
        }
        self.channels.abort(
            id,
            &RhError::new(ErrorCode::Checkpoint, "checkpoint aborted"),
        );
        if self.pending.remove(&id).is_some()
            || self.snapshots.remove(&id).is_some()
            || self.latest_trigger.is_none_or(|last| id > last)
        {
            self.latest_trigger = Some(self.latest_trigger.map_or(id, |last| last.max(id)));
            self.operator.notify_checkpoint_aborted(id)?;
        }
        Ok(())
    }
}

impl<I, O: OneInputStreamOperator<I>> StreamTask for OneInputStreamTask<I, O> {
    fn restore(&mut self, snapshot: Option<TaskStateSnapshot>) -> Result<()> {
        if self.cancellation.is_cancelled() {
            return Err(cancelled());
        }
        if self.phase != Phase::Created {
            return Err(RhError::new(ErrorCode::State, "task already initialized"));
        }
        if snapshot
            .as_ref()
            .is_some_and(|s| s.is_task_deployed_as_finished)
        {
            self.inputs.clear();
            self.phase = Phase::Finished;
            return Ok(());
        }
        let mut state = snapshot.and_then(|mut s| {
            s.subtask_states_by_operator_id
                .remove(&self.operator.operator_id())
        });
        self.phase = Phase::Opening;
        let replay = state
            .as_mut()
            .map(|s| self.restore_channels(s))
            .transpose()?
            .unwrap_or_default();
        self.operator.initialize_state(state)?;
        self.operator.open()?;
        self.phase = Phase::Running;
        for (channel, element) in replay {
            if let Err(e) = self.process_input(TaskInput::Element(channel, element)) {
                self.phase = Phase::Opening;
                return Err(e);
            }
        }
        Ok(())
    }

    fn invoke(&mut self) -> Result<()> {
        let result = (|| {
            if self.phase == Phase::Created {
                self.restore(None)?;
            }
            if self.phase == Phase::Finished {
                return Ok(());
            }
            self.ensure_running()?;
            let mailbox = self.mailbox.clone();
            mailbox.run_with_default_action(|processor: &MailboxProcessor| {
                self.ensure_running()?;
                if self.poll_next_input()? {
                    return Ok(());
                }
                // A finite input implicitly closes any remaining channels.
                if let Some(channel) = self.open.difference(&self.blocked).next().copied() {
                    self.process_input(TaskInput::EndOfPartition(channel))?;
                } else {
                    self.finish_input()?;
                    processor.all_actions_completed();
                }
                Ok(())
            })?;
            if self.cancellation.is_cancelled() {
                return Err(cancelled());
            }
            mailbox.quiesce();
            mailbox.drain()
        })();
        result.and(self.clean_up())
    }

    fn mailbox_processor(&self) -> &MailboxProcessor {
        &self.mailbox
    }

    fn trigger_checkpoint_async(&mut self, barrier: CheckpointBarrier) -> StateFuture<bool> {
        let result = self.trigger_checkpoint(barrier);
        Box::pin(async move { result })
    }
    fn trigger_checkpoint_on_barrier(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        self.trigger_checkpoint(barrier).map(|_| ())
    }
    fn abort_checkpoint_on_barrier(&mut self, id: u64, _: &RhError) -> Result<()> {
        self.process_input(TaskInput::CheckpointAborted(id))
    }
    fn cancel(&mut self) -> Result<()> {
        if self.phase != Phase::Closed {
            self.cancellation.cancel();
            self.mailbox.all_actions_completed();
            self.clean_up()?;
        }
        Ok(())
    }
    fn is_running(&self) -> bool {
        self.phase == Phase::Running && !self.cancellation.is_cancelled()
    }
}
