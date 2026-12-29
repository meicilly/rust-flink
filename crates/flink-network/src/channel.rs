use crate::buffer::is_data;
use crate::pipeline::{network_error, Delay, Injector};
use crate::{
    BufferAndBacklog, BufferOrEvent, CheckpointBarrier, CheckpointableInput, EventSerializer,
    IndexedInputGate, InputChannel, InputChannelInfo, InputGate, NetworkAction, NetworkEvent,
    NetworkFaultInjector, PipelinedSubpartition, ResultSubpartitionView, UnknownInputChannel,
};
use async_trait::async_trait;
use flink_core::DataType;
use flink_core::ResultPartitionID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::VecDeque;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};

pub(crate) struct Location {
    pub partition: ResultPartitionID,
    pub index: u32,
    pub output: Option<PipelinedSubpartition>,
    pub closed: bool,
    pub reader: Option<Waker>,
}

struct Pending {
    item: BufferAndBacklog,
    delay: Option<Delay>,
}

pub struct LocalInputChannel {
    info: InputChannelInfo,
    partition: ResultPartitionID,
    location: Option<Arc<Mutex<Location>>>,
    view: Option<Box<dyn ResultSubpartitionView>>,
    injector: Injector,
    requested: bool,
    released: bool,
    checkpoint: Option<u64>,
    // A priority event can overtake delayed data and itself be delayed
    // or duplicated. Keep both packets until they are delivered.
    pending: VecDeque<Pending>,
}

impl LocalInputChannel {
    pub fn new(
        info: InputChannelInfo,
        partition: ResultPartitionID,
        view: Box<dyn ResultSubpartitionView>,
    ) -> Self {
        Self {
            info,
            partition,
            location: None,
            view: Some(view),
            injector: Injector::default(),
            requested: false,
            released: false,
            checkpoint: None,
            pending: VecDeque::new(),
        }
    }

    pub fn from_subpartition(
        info: InputChannelInfo,
        output: &PipelinedSubpartition,
    ) -> Result<Self> {
        let mut channel = Self::new(info, output.partition_id(), Box::new(output.create_view()?));
        channel.injector = output.injector.clone();
        Ok(channel)
    }

    pub fn set_fault_injector(&mut self, injector: Option<Arc<dyn NetworkFaultInjector>>) {
        self.injector = Arc::new(std::sync::RwLock::new(injector));
    }

    // An input gate may be deployed before its producer. The shuffle
    // environment fills the location and wakes the gate when it is known.
    fn resolve(&mut self, waker: Option<&Waker>) -> Result<bool> {
        if self.released {
            return Err(network_error("input channel released"));
        }
        if let Some(location) = &self.location {
            let mut state = location.lock().unwrap();
            if state.closed {
                return Err(network_error("shuffle location closed"));
            }
            let Some(output) = &state.output else {
                if let Some(waker) = waker {
                    state.reader = Some(waker.clone());
                }
                return Ok(false);
            };
            self.view = Some(Box::new(output.create_view()?));
            self.injector = output.injector.clone();
            self.partition = state.partition;
            drop(state);
            self.location = None;
        }
        Ok(true)
    }

    fn pending_ready(&mut self, waker: Option<&Waker>) -> Result<Option<DataType>> {
        let Some(pending) = self.pending.front_mut() else {
            return Ok(None);
        };
        if let Some(delay) = &mut pending.delay {
            if !delay.ready(waker)? {
                return Ok(None);
            }
        }
        Ok(Some(pending.item.buffer.data_type))
    }
}

impl InputChannel for LocalInputChannel {
    fn channel_info(&self) -> InputChannelInfo {
        self.info
    }
    fn partition_id(&self) -> ResultPartitionID {
        self.location
            .as_ref()
            .map_or(self.partition, |l| l.lock().unwrap().partition)
    }
    fn request_subpartitions(&mut self) -> Result<()> {
        self.requested = true;
        self.resolve(None)?;
        Ok(())
    }
    fn peek_data_type(&mut self, waker: Option<&Waker>) -> Result<Option<DataType>> {
        if !self.requested || !self.resolve(waker)? {
            return Ok(None);
        }
        let front = self.view.as_mut().unwrap().peek_data_type(waker)?;
        if self.pending.front().is_none_or(|pending| {
            front == Some(DataType::PrioritizedEventBuffer)
                && pending.item.buffer.data_type != DataType::PrioritizedEventBuffer
        }) {
            return Ok(front);
        }
        self.pending_ready(waker)
    }
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        let mut dropped_priority = false;
        loop {
            let Some(kind) = self.peek_data_type(None)? else {
                return Ok(None);
            };
            // Give the gate a chance to recheck alignment after a dropped
            // priority event. Normal data might still be blocked.
            if dropped_priority && kind != DataType::PrioritizedEventBuffer {
                return Ok(None);
            }
            if self
                .pending
                .front()
                .is_some_and(|p| p.item.buffer.data_type == kind)
            {
                return Ok(self.pending.pop_front().map(|p| p.item));
            }
            let Some(item) = self.view.as_mut().unwrap().next_buffer()? else {
                return Ok(None);
            };
            let injector = self.injector.read().unwrap().clone();
            let action = match injector {
                Some(injector) => injector.before_receive(self.info, item.sequence_number)?,
                None => NetworkAction::Pass,
            };
            match action {
                NetworkAction::Pass => return Ok(Some(item)),
                NetworkAction::Drop => {
                    dropped_priority = kind == DataType::PrioritizedEventBuffer;
                    if item.buffer.data_type == DataType::AlignedCheckpointBarrier {
                        self.resume_consumption()?;
                    }
                }
                NetworkAction::Delay(duration) => {
                    self.pending.push_front(Pending {
                        item,
                        delay: Some(Delay::new(duration)?),
                    });
                    return Ok(None);
                }
                NetworkAction::Duplicate => {
                    let duplicate = BufferAndBacklog {
                        buffer: item.buffer.clone(),
                        ..item
                    };
                    self.pending.push_front(Pending {
                        item: duplicate,
                        delay: None,
                    });
                    return Ok(Some(item));
                }
            }
        }
    }
    fn resume_consumption(&mut self) -> Result<()> {
        if let Some(view) = &mut self.view {
            view.resume_consumption()?;
        }
        Ok(())
    }
    fn convert_to_priority_event(&mut self, sequence_number: i32) -> Result<()> {
        if self.resolve(None)? {
            self.view.as_mut().unwrap().promote_event(sequence_number)?;
        }
        Ok(())
    }
    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        if self.released {
            return Err(network_error("input channel released"));
        }
        if self.checkpoint.is_some_and(|id| id > barrier.id) {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "stale channel checkpoint",
            ));
        }
        self.checkpoint = Some(barrier.id);
        Ok(())
    }
    fn checkpoint_stopped(&mut self, checkpoint_id: u64) {
        if self.checkpoint == Some(checkpoint_id) {
            self.checkpoint = None;
        }
    }
    fn release_all_resources(&mut self) -> Result<()> {
        self.released = true;
        self.pending.clear();
        self.location = None;
        if let Some(view) = &mut self.view {
            view.release_all_resources()?;
        }
        Ok(())
    }
    fn is_released(&self) -> bool {
        self.released || self.view.as_ref().is_some_and(|view| view.is_released())
    }
}

/// A placeholder is consumed once. Local resolution can itself be deferred
/// until the partition is registered with the shuffle environment.
pub struct PlaceholderUnknownInputChannel {
    info: InputChannelInfo,
    location: Arc<Mutex<Location>>,
    requested: bool,
    released: bool,
    checkpoint: Option<u64>,
}

impl PlaceholderUnknownInputChannel {
    pub fn new(info: InputChannelInfo, output: PipelinedSubpartition) -> Self {
        let location = Location {
            partition: output.partition_id(),
            index: output.index(),
            output: Some(output),
            closed: false,
            reader: None,
        };
        Self::deferred(info, Arc::new(Mutex::new(location)))
    }
    pub(crate) fn deferred(info: InputChannelInfo, location: Arc<Mutex<Location>>) -> Self {
        Self {
            info,
            location,
            requested: false,
            released: false,
            checkpoint: None,
        }
    }
}

impl InputChannel for PlaceholderUnknownInputChannel {
    fn channel_info(&self) -> InputChannelInfo {
        self.info
    }
    fn partition_id(&self) -> ResultPartitionID {
        self.location.lock().unwrap().partition
    }
    fn request_subpartitions(&mut self) -> Result<()> {
        if self.released {
            return Err(network_error("placeholder released"));
        }
        self.requested = true;
        Ok(())
    }
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>> {
        Ok(None)
    }
    fn peek_data_type(&mut self, _: Option<&Waker>) -> Result<Option<DataType>> {
        Ok(None)
    }
    fn resume_consumption(&mut self) -> Result<()> {
        Ok(())
    }
    fn convert_to_priority_event(&mut self, _: i32) -> Result<()> {
        Ok(())
    }
    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        self.checkpoint = Some(barrier.id);
        Ok(())
    }
    fn checkpoint_stopped(&mut self, id: u64) {
        if self.checkpoint == Some(id) {
            self.checkpoint = None;
        }
    }
    fn release_all_resources(&mut self) -> Result<()> {
        self.released = true;
        Ok(())
    }
    fn is_released(&self) -> bool {
        self.released
    }
}

impl UnknownInputChannel for PlaceholderUnknownInputChannel {
    fn into_local(self: Box<Self>, partition: ResultPartitionID) -> Result<Box<dyn InputChannel>> {
        if self.released || self.partition_id() != partition {
            return Err(network_error(
                "released placeholder or mismatched partition",
            ));
        }
        let mut channel = LocalInputChannel {
            info: self.info,
            partition,
            location: Some(self.location),
            view: None,
            injector: Injector::default(),
            requested: self.requested,
            released: false,
            checkpoint: self.checkpoint,
            pending: VecDeque::new(),
        };
        if channel.requested {
            channel.resolve(None)?;
        }
        Ok(Box::new(channel))
    }
    fn into_remote(
        self: Box<Self>,
        _: SocketAddr,
        _: ResultPartitionID,
    ) -> Result<Box<dyn InputChannel>> {
        Err(network_error(
            "remote shuffle is unavailable in the local environment",
        ))
    }
}

struct GateChannel {
    input: Box<dyn InputChannel>,
    blocked: bool,
    finished: bool,
}

pub struct SingleInputGate {
    index: u32,
    channels: Vec<GateChannel>,
    cursor: usize,
    remaining: usize,
    requested: bool,
}

type GateItem = (InputChannelInfo, BufferOrEvent);

impl SingleInputGate {
    pub fn new(index: u32, channels: Vec<Box<dyn InputChannel>>) -> Result<Self> {
        for (i, channel) in channels.iter().enumerate() {
            let info = channel.channel_info();
            if info.gate_index != index || info.channel_index as usize != i {
                return Err(network_error("non-contiguous channel identities"));
            }
        }
        Ok(Self {
            index,
            remaining: channels.len(),
            cursor: 0,
            requested: false,
            channels: channels
                .into_iter()
                .map(|input| GateChannel {
                    input,
                    blocked: false,
                    finished: false,
                })
                .collect(),
        })
    }

    fn channel_mut(&mut self, info: InputChannelInfo) -> Result<&mut GateChannel> {
        self.channels
            .get_mut(info.channel_index as usize)
            .filter(|c| c.input.channel_info() == info && !c.finished)
            .ok_or_else(|| network_error("closed or unknown input channel"))
    }

    // Scan from the previous winner. All priority queues outrank regular
    // data, including priority events on channels blocked by alignment.
    fn select(&mut self, waker: Option<&Waker>, priority_only: bool) -> Result<Option<usize>> {
        let mut first = None;
        let count = self.channels.len();
        for offset in 0..count {
            let index = (self.cursor + offset) % count;
            let channel = &mut self.channels[index];
            if channel.finished {
                continue;
            }
            match channel.input.peek_data_type(waker)? {
                Some(DataType::PrioritizedEventBuffer) => return Ok(Some(index)),
                Some(_) if !priority_only && !channel.blocked && first.is_none() => {
                    first = Some(index)
                }
                _ => {}
            }
        }
        Ok(first)
    }

    fn poll_item(&mut self, waker: Option<&Waker>) -> Result<Option<GateItem>> {
        if !self.requested {
            self.request_partitions()?;
        }
        for _ in 0..self.channels.len() {
            let Some(index) = self.select(waker, false)? else {
                break;
            };
            self.cursor = (index + 1) % self.channels.len();
            let channel = &mut self.channels[index];
            let Some(item) = channel.input.next_buffer()? else {
                // A receive fault may have dropped or delayed the packet.
                if channel.input.peek_data_type(waker)?.is_some() {
                    if let Some(waker) = waker {
                        waker.wake_by_ref();
                    }
                }
                continue;
            };
            let info = channel.input.channel_info();
            let kind = item.buffer.data_type;
            let value = if is_data(kind) {
                BufferOrEvent::Buffer(item.buffer)
            } else {
                let event = EventSerializer::from_buffer(&item.buffer)?;
                if kind == DataType::AlignedCheckpointBarrier {
                    channel.blocked = true;
                }
                if event == NetworkEvent::EndOfPartition {
                    channel.finished = true;
                    self.remaining -= 1;
                    channel.input.release_all_resources()?;
                }
                BufferOrEvent::Event {
                    event,
                    priority: kind == DataType::PrioritizedEventBuffer,
                }
            };
            return Ok(Some((info, value)));
        }
        Ok(None)
    }
}

#[async_trait]
impl InputGate for SingleInputGate {
    fn setup(&mut self) -> Result<()> {
        self.request_partitions()
    }
    fn request_partitions(&mut self) -> Result<()> {
        if !self.requested {
            for c in &mut self.channels {
                c.input.request_subpartitions()?;
            }
            self.requested = true;
        }
        Ok(())
    }
    fn number_of_input_channels(&self) -> usize {
        self.channels.len()
    }
    fn channel(&self, index: u32) -> Option<&dyn InputChannel> {
        self.channels.get(index as usize).map(|c| c.input.as_ref())
    }
    fn poll_next(&mut self) -> Result<Option<GateItem>> {
        self.poll_item(None)
    }
    async fn next(&mut self) -> Result<Option<GateItem>> {
        poll_fn(|cx| match self.poll_item(Some(cx.waker()))? {
            None if !self.is_finished() => Poll::Pending,
            item => Poll::Ready(Ok(item)),
        })
        .await
    }
    async fn priority_event_available(&mut self) -> Result<()> {
        self.request_partitions()?;
        poll_fn(|cx| {
            if self.is_finished() || self.select(Some(cx.waker()), true)?.is_some() {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        })
        .await
    }
    fn is_finished(&self) -> bool {
        self.remaining == 0
    }
}

impl CheckpointableInput for SingleInputGate {
    fn channel_infos(&self) -> Vec<InputChannelInfo> {
        self.channels
            .iter()
            .map(|c| c.input.channel_info())
            .collect()
    }
    fn block_consumption(&mut self, channel: InputChannelInfo) -> Result<()> {
        self.channel_mut(channel)?.blocked = true;
        Ok(())
    }
    fn resume_consumption(&mut self, channel: InputChannelInfo) -> Result<()> {
        let channel = self.channel_mut(channel)?;
        channel.input.resume_consumption()?;
        channel.blocked = false;
        Ok(())
    }
    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        for channel in &mut self.channels {
            if !channel.finished {
                channel.input.checkpoint_started(barrier)?;
            }
        }
        Ok(())
    }
    fn checkpoint_stopped(&mut self, checkpoint_id: u64) -> Result<()> {
        for channel in &mut self.channels {
            channel.input.checkpoint_stopped(checkpoint_id);
        }
        Ok(())
    }
    fn convert_to_priority_event(&mut self, channel: u32, sequence_number: i32) -> Result<()> {
        let info = InputChannelInfo {
            gate_index: self.index,
            channel_index: channel,
        };
        self.channel_mut(info)?
            .input
            .convert_to_priority_event(sequence_number)
    }
}

impl IndexedInputGate for SingleInputGate {
    fn gate_index(&self) -> u32 {
        self.index
    }
    fn unfinished_channels(&self) -> Vec<InputChannelInfo> {
        self.channels
            .iter()
            .filter(|c| !c.finished)
            .map(|c| c.input.channel_info())
            .collect()
    }
}

impl Drop for SingleInputGate {
    fn drop(&mut self) {
        for c in &mut self.channels {
            if !c.finished {
                let _ = c.input.release_all_resources();
            }
        }
    }
}
