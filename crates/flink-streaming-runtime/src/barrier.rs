//! SingleCheckpointBarrierHandler expressed as ordered actions for the task
//! and its CheckpointableInputs. No I/O or wall-clock reads during transitions.
use crate::channel::{
    channel_state_persister::InputCapture, ChannelStateReader, ChannelStateWriter,
    InputChannelStateHandle,
};
use flink_core::{Buffer, DataType};
use flink_network::{
    BarrierOptions, BufferOrEvent, CheckpointBarrier, CheckpointableInput, EventSerializer,
    InputChannelInfo, InputGate, NetworkEvent,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::Arc,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierAction {
    Block(InputChannelInfo),
    Resume(InputChannelInfo),
    Prioritize(InputChannelInfo, i32),
    StartChannelState(CheckpointBarrier),
    Trigger(CheckpointBarrier),
    StopChannelState(u64),
    Abort(u64),
}

pub trait CheckpointBarrierHandler {
    fn process_barrier(
        &mut self,
        barrier: CheckpointBarrier,
        channel: InputChannelInfo,
        rpc_triggered: bool,
    ) -> Result<Vec<BarrierAction>>;
    fn process_barrier_announcement(
        &mut self,
        barrier: CheckpointBarrier,
        sequence: i32,
        channel: InputChannelInfo,
    ) -> Result<Vec<BarrierAction>>;
    fn aligned_checkpoint_timeout(&mut self, id: u64) -> Vec<BarrierAction>;
    fn process_cancellation_barrier(&mut self, id: u64) -> Vec<BarrierAction>;
    fn process_end_of_partition(&mut self, channel: InputChannelInfo)
        -> Result<Vec<BarrierAction>>;
    fn latest_checkpoint_id(&self) -> Option<u64>;
}

struct Alignment {
    barrier: CheckpointBarrier,
    received: BTreeSet<InputChannelInfo>,
    blocked: BTreeSet<InputChannelInfo>,
    announced: BTreeMap<InputChannelInfo, i32>,
    capturing: bool,
}

impl Alignment {
    fn switch_to_unaligned(&mut self, actions: &mut Vec<BarrierAction>) {
        self.barrier = self.barrier.as_unaligned();
        for (channel, sequence) in std::mem::take(&mut self.announced) {
            actions.push(BarrierAction::Prioritize(channel, sequence));
        }
        if !self.capturing && !self.received.is_empty() {
            self.capturing = true;
            actions.push(BarrierAction::StartChannelState(self.barrier));
            actions.push(BarrierAction::Trigger(self.barrier));
        }
    }

    fn finish(self, aborted: bool, actions: &mut Vec<BarrierAction>) {
        if self.capturing {
            actions.push(BarrierAction::StopChannelState(self.barrier.id));
        } else if !aborted && !self.received.is_empty() {
            // An announcement alone must not trigger when the last channel closes.
            actions.push(BarrierAction::Trigger(self.barrier));
        }
        actions.extend(self.blocked.into_iter().map(BarrierAction::Resume));
        if aborted {
            actions.push(BarrierAction::Abort(self.barrier.id));
        }
    }
}

pub struct SingleCheckpointBarrierHandler {
    open: BTreeSet<InputChannelInfo>,
    // Keep the high-water mark after completion or cancellation so a late
    // barrier cannot start another alignment for the same checkpoint.
    latest: Option<u64>,
    pending: Option<Alignment>,
}

impl SingleCheckpointBarrierHandler {
    pub fn new(channels: impl IntoIterator<Item = InputChannelInfo>) -> Self {
        Self {
            open: channels.into_iter().collect(),
            latest: None,
            pending: None,
        }
    }

    pub fn is_aligning(&self) -> bool {
        self.pending.is_some()
    }

    pub fn current_alignment_id(&self) -> Option<u64> {
        self.pending.as_ref().map(|p| p.barrier.id)
    }

    pub(crate) fn resume_after_timeout(&mut self) -> BTreeSet<InputChannelInfo> {
        self.pending
            .as_mut()
            .filter(|p| p.capturing)
            .map(|p| std::mem::take(&mut p.blocked))
            .unwrap_or_default()
    }

    pub fn blocked_channels(&self) -> &BTreeSet<InputChannelInfo> {
        static EMPTY: BTreeSet<InputChannelInfo> = BTreeSet::new();
        self.pending.as_ref().map_or(&EMPTY, |p| &p.blocked)
    }

    pub fn num_open_channels(&self) -> usize {
        self.open.len()
    }

    pub fn process_cancel_checkpoint_marker(
        &mut self,
        id: u64,
        channel: InputChannelInfo,
    ) -> Result<Vec<BarrierAction>> {
        self.check_channel(channel)?;
        Ok(self.process_cancellation_barrier(id))
    }

    fn check_channel(&self, channel: InputChannelInfo) -> Result<()> {
        if !self.open.contains(&channel) {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "closed or unknown channel",
            ));
        }
        Ok(())
    }

    fn begin(
        &mut self,
        barrier: CheckpointBarrier,
        actions: &mut Vec<BarrierAction>,
    ) -> Option<&mut Alignment> {
        if self.latest.is_some_and(|id| id > barrier.id) {
            return None;
        }
        if self.latest != Some(barrier.id) {
            if let Some(previous) = self.pending.take() {
                previous.finish(true, actions);
            }
            self.latest = Some(barrier.id);
            self.pending = Some(Alignment {
                barrier,
                received: BTreeSet::new(),
                blocked: BTreeSet::new(),
                announced: BTreeMap::new(),
                capturing: false,
            });
        }
        self.pending.as_mut()
    }

    fn finish_if_ready(&mut self, actions: &mut Vec<BarrierAction>) {
        if self
            .pending
            .as_ref()
            .is_some_and(|p| self.open.is_subset(&p.received))
        {
            if let Some(pending) = self.pending.take() {
                pending.finish(false, actions);
            }
        }
    }
}

impl CheckpointBarrierHandler for SingleCheckpointBarrierHandler {
    fn process_barrier(
        &mut self,
        barrier: CheckpointBarrier,
        channel: InputChannelInfo,
        rpc_triggered: bool,
    ) -> Result<Vec<BarrierAction>> {
        self.check_channel(channel)?;
        let mut actions = Vec::new();
        let aligned = barrier.options == BarrierOptions::Aligned;
        let Some(pending) = self.begin(barrier, &mut actions) else {
            if aligned && !rpc_triggered {
                actions.push(BarrierAction::Resume(channel));
            }
            return Ok(actions);
        };
        if !pending.received.insert(channel) {
            return Ok(actions);
        }
        pending.announced.remove(&channel);
        if aligned && !rpc_triggered && pending.capturing {
            // The transport blocked on an aligned event that arrived after
            // promotion. Its channel is now past the cut and can run again.
            actions.push(BarrierAction::Resume(channel));
        } else if aligned && !rpc_triggered {
            pending.blocked.insert(channel);
            actions.push(BarrierAction::Block(channel));
        }
        if !aligned || pending.barrier.options == BarrierOptions::Unaligned {
            pending.switch_to_unaligned(&mut actions);
        }
        self.finish_if_ready(&mut actions);
        Ok(actions)
    }

    fn process_barrier_announcement(
        &mut self,
        barrier: CheckpointBarrier,
        sequence: i32,
        channel: InputChannelInfo,
    ) -> Result<Vec<BarrierAction>> {
        self.check_channel(channel)?;
        let mut actions = Vec::new();
        if let Some(pending) = self.begin(barrier, &mut actions) {
            if !pending.received.contains(&channel) {
                if pending.barrier.options == BarrierOptions::Unaligned {
                    actions.push(BarrierAction::Prioritize(channel, sequence));
                } else {
                    pending.announced.insert(channel, sequence);
                }
            }
        }
        Ok(actions)
    }

    fn aligned_checkpoint_timeout(&mut self, id: u64) -> Vec<BarrierAction> {
        let mut actions = Vec::new();
        if let Some(pending) = self.pending.as_mut().filter(|p| p.barrier.id == id) {
            pending.switch_to_unaligned(&mut actions);
        }
        actions
    }

    fn process_cancellation_barrier(&mut self, id: u64) -> Vec<BarrierAction> {
        let mut actions = Vec::new();
        if self
            .latest
            .is_some_and(|latest| id < latest || (latest == id && self.pending.is_none()))
        {
            return actions;
        }
        if let Some(pending) = self.pending.take() {
            pending.finish(true, &mut actions);
        }
        if self.latest != Some(id) {
            actions.push(BarrierAction::Abort(id));
        }
        self.latest = Some(id);
        actions
    }

    fn process_end_of_partition(
        &mut self,
        channel: InputChannelInfo,
    ) -> Result<Vec<BarrierAction>> {
        self.check_channel(channel)?;
        self.open.remove(&channel);
        if let Some(pending) = &mut self.pending {
            pending.announced.remove(&channel);
            pending.blocked.remove(&channel);
        }
        let mut actions = Vec::new();
        self.finish_if_ready(&mut actions);
        Ok(actions)
    }
    fn latest_checkpoint_id(&self) -> Option<u64> {
        self.latest
    }
}

/// Checkpoint callbacks executed on the thread polling the input gate.
pub trait CheckpointTriggerTarget {
    fn trigger_checkpoint_on_barrier(&mut self, barrier: CheckpointBarrier) -> Result<()>;
    fn abort_checkpoint_on_barrier(&mut self, checkpoint_id: u64) -> Result<()>;
}

/// Applies checkpoint actions before returning each buffer or event to the caller.
pub struct CheckpointedInputGate<G, T> {
    gate: G,
    handler: SingleCheckpointBarrierHandler,
    target: T,
    writer: Option<Arc<dyn ChannelStateWriter>>,
    capture: Option<InputCapture>,
    replay: VecDeque<(InputChannelInfo, Buffer)>,
}

impl<G: InputGate + CheckpointableInput, T: CheckpointTriggerTarget> CheckpointedInputGate<G, T> {
    pub fn new(gate: G, target: T) -> Self {
        let handler = SingleCheckpointBarrierHandler::new(gate.channel_infos());
        Self {
            gate,
            handler,
            target,
            writer: None,
            capture: None,
            replay: VecDeque::new(),
        }
    }

    /// The gate owns start/finish_input. The trigger target owns the output
    /// side and claims the write result when taking its operator snapshot.
    pub fn set_channel_state_writer(&mut self, writer: Arc<dyn ChannelStateWriter>) {
        self.writer = Some(writer);
    }

    pub fn restore_input_channels(
        &mut self,
        reader: &ChannelStateReader,
        handles: &[InputChannelStateHandle],
    ) -> Result<()> {
        let buffers = reader.read_input_data(handles)?;
        let channels = self.gate.channel_infos();
        if buffers.iter().any(|(info, _)| !channels.contains(info)) {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "unknown restored input channel",
            ));
        }
        self.replay.extend(buffers);
        Ok(())
    }

    pub fn handler(&self) -> &SingleCheckpointBarrierHandler {
        &self.handler
    }

    pub fn gate(&self) -> &G {
        &self.gate
    }

    pub fn gate_mut(&mut self) -> &mut G {
        &mut self.gate
    }

    pub fn target(&self) -> &T {
        &self.target
    }

    pub fn target_mut(&mut self) -> &mut T {
        &mut self.target
    }

    pub fn poll_next(&mut self) -> Result<Option<(InputChannelInfo, BufferOrEvent)>> {
        if let Some((channel, buffer)) = self.replay.pop_front() {
            return Ok(Some((channel, BufferOrEvent::Buffer(buffer))));
        }
        let Some((channel, item)) = self.gate.poll_next()? else {
            return Ok(None);
        };
        // SingleInputGate already decodes events. Also accept gates that
        // deliver the serialized event in a typed buffer.
        let item = match item {
            BufferOrEvent::Buffer(buffer)
                if !matches!(
                    buffer.data_type,
                    DataType::DataBuffer | DataType::DataBufferWithClearEnd
                ) =>
            {
                BufferOrEvent::Event {
                    event: EventSerializer::from_buffer(&buffer)?,
                    priority: buffer.data_type == DataType::PrioritizedEventBuffer,
                }
            }
            item => item,
        };
        if let (Some(capture), BufferOrEvent::Buffer(buffer)) = (&mut self.capture, &item) {
            capture.persist(channel, buffer)?;
        }
        if let BufferOrEvent::Event { event, .. } = &item {
            let actions = match *event {
                NetworkEvent::Barrier(barrier) => {
                    if let Some(capture) = &mut self.capture {
                        capture.received(channel, barrier.id);
                    }
                    self.handler.process_barrier(barrier, channel, false)?
                }
                NetworkEvent::BarrierAnnouncement {
                    barrier,
                    sequence_number,
                } => {
                    self.handler
                        .process_barrier_announcement(barrier, sequence_number, channel)?
                }
                NetworkEvent::CancelCheckpoint(id) => {
                    self.handler.process_cancel_checkpoint_marker(id, channel)?
                }
                NetworkEvent::EndOfPartition => self.handler.process_end_of_partition(channel)?,
                NetworkEvent::EndOfData | NetworkEvent::Task(_) => Vec::new(),
            };
            self.apply_actions(
                actions,
                matches!(event, NetworkEvent::Barrier(_)).then_some(channel),
            )?;
        }
        Ok(Some((channel, item)))
    }

    pub fn aligned_checkpoint_timeout(&mut self, id: u64) -> Result<()> {
        let actions = self.handler.aligned_checkpoint_timeout(id);
        self.apply_actions(actions, None)
    }

    fn start_capture(
        &mut self,
        barrier: CheckpointBarrier,
        current: Option<InputChannelInfo>,
    ) -> Result<()> {
        let blocked = self.handler.resume_after_timeout();
        if let Some(writer) = &self.writer {
            let mut capture =
                InputCapture::start(writer.clone(), barrier, self.gate.channel_infos())?;
            for channel in blocked.iter().copied().chain(current) {
                capture.received(channel, barrier.id);
            }
            self.capture = Some(capture);
        }
        self.gate.checkpoint_started(barrier)?;
        for channel in blocked {
            self.gate.resume_consumption(channel)?;
        }
        Ok(())
    }

    fn apply_actions(
        &mut self,
        actions: Vec<BarrierAction>,
        current: Option<InputChannelInfo>,
    ) -> Result<()> {
        // A failed callback must not strand the channels waiting to resume.
        // Preserve the first error and never trigger after failed setup.
        let mut result = Ok(());
        for action in actions {
            let step = match action {
                BarrierAction::Block(channel) => self.gate.block_consumption(channel),
                BarrierAction::Resume(channel) => self.gate.resume_consumption(channel),
                BarrierAction::Prioritize(channel, sequence) => self
                    .gate
                    .convert_to_priority_event(channel.channel_index, sequence),
                BarrierAction::StartChannelState(barrier) => self.start_capture(barrier, current),
                BarrierAction::StopChannelState(id) => self
                    .gate
                    .checkpoint_stopped(id)
                    .and(self.capture.take().map_or(Ok(()), InputCapture::finish)),
                BarrierAction::Trigger(_) if result.is_err() => continue,
                BarrierAction::Trigger(barrier) => {
                    self.target.trigger_checkpoint_on_barrier(barrier)
                }
                BarrierAction::Abort(id) => {
                    if let Some(writer) = &self.writer {
                        writer.abort(
                            id,
                            &RhError::new(ErrorCode::Checkpoint, "barrier cancelled"),
                            true,
                        );
                    }
                    self.target.abort_checkpoint_on_barrier(id)
                }
            };
            result = result.and(step);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use super::{BarrierAction::*, *};

    const A: InputChannelInfo = InputChannelInfo {
        gate_index: 0,
        channel_index: 0,
    };
    const B: InputChannelInfo = InputChannelInfo {
        gate_index: 0,
        channel_index: 1,
    };
    const BARRIER: CheckpointBarrier = CheckpointBarrier {
        id: 4,
        timestamp: 12,
        options: BarrierOptions::Aligned,
    };

    #[test]
    fn aligned_waits_for_last_distinct_channel() -> Result<()> {
        let mut handler = SingleCheckpointBarrierHandler::new([A, B]);
        assert_eq!(handler.process_barrier(BARRIER, A, false)?, [Block(A)]);
        assert!(handler.process_barrier(BARRIER, A, false)?.is_empty());
        assert_eq!(
            handler.process_barrier(BARRIER, B, false)?,
            [Block(B), Trigger(BARRIER), Resume(A), Resume(B)]
        );
        assert_eq!(handler.process_barrier(BARRIER, A, false)?, [Resume(A)]);
        Ok(())
    }

    #[test]
    fn unaligned_captures_only_until_last_barrier() -> Result<()> {
        let mut handler = SingleCheckpointBarrierHandler::new([A, B]);
        let unaligned = BARRIER.as_unaligned();
        assert_eq!(
            handler.process_barrier(unaligned, A, false)?,
            [StartChannelState(unaligned), Trigger(unaligned)]
        );
        assert_eq!(
            handler.process_barrier(unaligned, B, false)?,
            [StopChannelState(4)]
        );
        assert!(handler.process_barrier(unaligned, A, false)?.is_empty());
        Ok(())
    }

    #[test]
    fn timeout_prioritizes_announced_buffers_and_triggers_once() -> Result<()> {
        let mut handler = SingleCheckpointBarrierHandler::new([A, B]);
        let unaligned = BARRIER.as_unaligned();
        handler.process_barrier_announcement(BARRIER, 7, B)?;
        handler.process_barrier(BARRIER, A, false)?;
        assert_eq!(
            handler.aligned_checkpoint_timeout(4),
            [
                Prioritize(B, 7),
                StartChannelState(unaligned),
                Trigger(unaligned)
            ]
        );
        assert!(handler.aligned_checkpoint_timeout(4).is_empty());
        assert_eq!(
            handler.process_end_of_partition(B)?,
            [StopChannelState(4), Resume(A)]
        );
        Ok(())
    }

    #[test]
    fn cancellation_and_subsumption_release_blocked_channels() -> Result<()> {
        let mut handler = SingleCheckpointBarrierHandler::new([A, B]);
        handler.process_barrier(BARRIER, A, false)?;
        let next = CheckpointBarrier { id: 5, ..BARRIER };
        assert_eq!(
            handler.process_barrier(next, B, false)?,
            [Resume(A), Abort(4), Block(B)]
        );
        assert_eq!(
            handler.process_cancellation_barrier(5),
            [Resume(B), Abort(5)]
        );
        assert!(handler.process_cancellation_barrier(5).is_empty());
        Ok(())
    }
}
