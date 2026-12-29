//! One instance per input channel. A priority barrier can be observed by the
//! receiver before the task starts the corresponding checkpoint.
use super::{data_buffer, invalid, ChannelStateWriter, InputChannelInfo, SEQUENCE_NUMBER_UNKNOWN};
use flink_core::Buffer;
use flink_network::{EventSerializer, NetworkEvent};
use rh_common_error::Result;
use std::sync::Arc;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointStatus {
    #[default]
    BarrierNotSeen,
    Checkpointing,
    BarrierSeen,
}

pub struct ChannelStatePersister {
    writer: Arc<dyn ChannelStateWriter>,
    channel: InputChannelInfo,
    last: Option<u64>,
    status: CheckpointStatus,
    started: bool,
}

impl ChannelStatePersister {
    pub fn new(writer: Arc<dyn ChannelStateWriter>, channel: InputChannelInfo) -> Self {
        Self {
            writer,
            channel,
            last: None,
            status: CheckpointStatus::BarrierNotSeen,
            started: false,
        }
    }

    pub fn status(&self) -> CheckpointStatus {
        self.status
    }

    pub fn has_barrier_received(&self) -> bool {
        self.status == CheckpointStatus::BarrierSeen
    }

    /// Receivers that already decoded the event need not serialize it again.
    pub fn barrier_received(&mut self, id: u64) -> Option<u64> {
        if self.last.is_some_and(|last| {
            id < last || (last == id && self.status != CheckpointStatus::Checkpointing)
        }) {
            return None;
        }
        if self.last != Some(id) {
            self.started = false;
        }
        self.last = Some(id);
        self.status = CheckpointStatus::BarrierSeen;
        Some(id)
    }

    pub fn check_for_barrier(&mut self, buffer: &Buffer) -> Result<Option<u64>> {
        if data_buffer(buffer) {
            return Ok(None);
        }
        Ok(match EventSerializer::from_buffer(buffer)? {
            NetworkEvent::Barrier(b) => self.barrier_received(b.id),
            // Announcements only supply a position for later promotion.
            NetworkEvent::BarrierAnnouncement { barrier, .. } => Some(barrier.id),
            _ => None,
        })
    }

    /// Known buffers are exactly the prefix overtaken by the barrier. Submit
    /// them even if the receiver has already observed that barrier.
    pub fn start_persisting(&mut self, id: u64, known: Vec<Buffer>) -> Result<()> {
        if self
            .last
            .is_some_and(|last| last > id || (last == id && self.started))
        {
            return Err(invalid("duplicate or subsumed channel checkpoint"));
        }
        if !known.is_empty() {
            self.writer
                .add_input_data(id, self.channel, SEQUENCE_NUMBER_UNKNOWN, known)?;
        }
        if self.last != Some(id) {
            self.last = Some(id);
            self.status = CheckpointStatus::Checkpointing;
        }
        self.started = true;
        Ok(())
    }

    pub fn maybe_persist(&mut self, buffer: &Buffer) -> Result<()> {
        if self.status == CheckpointStatus::Checkpointing && data_buffer(buffer) {
            self.writer.add_input_data(
                self.last.unwrap(),
                self.channel,
                SEQUENCE_NUMBER_UNKNOWN,
                vec![buffer.clone()],
            )?;
        }
        Ok(())
    }

    pub fn stop_persisting(&mut self, id: u64) {
        if self.last.is_none_or(|last| last <= id) {
            self.last = Some(id);
            self.status = CheckpointStatus::BarrierNotSeen;
            self.started = true;
        }
    }
}

impl flink_network::ChannelStatePersister for ChannelStatePersister {
    fn start_persisting(&mut self, id: u64, known: Vec<Buffer>) -> Result<()> {
        self.start_persisting(id, known)
    }
    fn stop_persisting(&mut self, id: u64) {
        self.stop_persisting(id)
    }
    fn maybe_persist(&mut self, buffer: &Buffer) -> Result<()> {
        self.maybe_persist(buffer)
    }
    fn check_for_barrier(&mut self, buffer: &Buffer) -> Result<Option<u64>> {
        self.check_for_barrier(buffer)
    }
    fn has_barrier_received(&self) -> bool {
        self.has_barrier_received()
    }
}

/// Task-thread view of an input checkpoint. Each channel stops independently,
/// while finish_input is sent only when the barrier handler closes the cut.
pub(crate) struct InputCapture {
    pub id: u64,
    pub writer: Arc<dyn ChannelStateWriter>,
    channels: std::collections::BTreeMap<InputChannelInfo, ChannelStatePersister>,
}

impl InputCapture {
    pub fn start(
        writer: Arc<dyn ChannelStateWriter>,
        barrier: flink_network::CheckpointBarrier,
        channels: impl IntoIterator<Item = InputChannelInfo>,
    ) -> Result<Self> {
        writer.start(barrier.id, barrier.options)?;
        let mut persisters = std::collections::BTreeMap::new();
        for channel in channels {
            let mut p = ChannelStatePersister::new(writer.clone(), channel);
            p.start_persisting(barrier.id, Vec::new())?;
            persisters.insert(channel, p);
        }
        Ok(Self {
            id: barrier.id,
            writer,
            channels: persisters,
        })
    }

    pub fn received(&mut self, channel: InputChannelInfo, id: u64) {
        if let Some(p) = self.channels.get_mut(&channel) {
            p.barrier_received(id);
        }
    }

    pub fn capturing(&self, channel: InputChannelInfo) -> bool {
        self.channels
            .get(&channel)
            .is_some_and(|p| p.status() == CheckpointStatus::Checkpointing)
    }

    pub fn persist(&mut self, channel: InputChannelInfo, buffer: &Buffer) -> Result<()> {
        self.channels
            .get_mut(&channel)
            .ok_or_else(|| invalid("unknown input channel"))?
            .maybe_persist(buffer)
    }

    pub fn finish(mut self) -> Result<()> {
        for channel in self.channels.values_mut() {
            channel.stop_persisting(self.id);
        }
        self.writer.finish_input(self.id)
    }
}
