use crate::buffer::is_data;
use crate::codec::owned_buffer;
use crate::pipeline::network_error;
use flink_core::Buffer;
use rh_common_error::Result;

// A Buffer clone shares the segment and its recycler. Checkpoint state must
// neither pin a producer's pool nor retain (or return) a connection's credit.
fn detached(buffer: &Buffer) -> Buffer {
    let mut copy = owned_buffer(buffer.as_slice().to_vec(), buffer.data_type);
    copy.compressed = buffer.compressed;
    copy
}

pub(crate) fn snapshot_data<'a>(buffers: impl Iterator<Item = &'a Buffer>) -> Vec<Buffer> {
    buffers
        .filter(|buffer| is_data(buffer.data_type))
        .map(detached)
        .collect()
}

pub(crate) fn prepare_replay(buffers: &[Buffer]) -> Result<Vec<Buffer>> {
    if buffers.iter().any(|buffer| !is_data(buffer.data_type)) {
        return Err(network_error("expected only in-flight data buffers"));
    }
    Ok(buffers.iter().map(detached).collect())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct InputChannelInfo {
    pub gate_index: u32,
    pub channel_index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct ResultSubpartitionInfo {
    pub partition_index: u32,
    pub subpartition_index: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BarrierOptions {
    Aligned,
    Unaligned,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointBarrier {
    pub id: u64,
    pub timestamp: i64,
    pub options: BarrierOptions,
}

impl CheckpointBarrier {
    pub fn as_unaligned(self) -> Self {
        Self {
            options: BarrierOptions::Unaligned,
            ..self
        }
    }
}

pub trait CheckpointableInput {
    fn channel_infos(&self) -> Vec<InputChannelInfo>;
    fn block_consumption(&mut self, channel: InputChannelInfo) -> Result<()>;
    fn resume_consumption(&mut self, channel: InputChannelInfo) -> Result<()>;
    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()>;
    fn checkpoint_stopped(&mut self, checkpoint_id: u64) -> Result<()>;
    fn convert_to_priority_event(&mut self, channel: u32, sequence_number: i32) -> Result<()>;
}

pub trait ChannelStatePersister: Send {
    fn start_persisting(&mut self, barrier_id: u64, known_buffers: Vec<Buffer>) -> Result<()>;
    fn stop_persisting(&mut self, barrier_id: u64);
    fn maybe_persist(&mut self, buffer: &Buffer) -> Result<()>;
    fn check_for_barrier(&mut self, buffer: &Buffer) -> Result<Option<u64>>;
    fn has_barrier_received(&self) -> bool;
}
