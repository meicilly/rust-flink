use crate::{CheckpointBarrier, CheckpointableInput, InputChannelInfo};
use async_trait::async_trait;
use bytes::Bytes;
use flink_core::{Buffer, DataType, ResultPartitionID};
use rh_common_error::{Result, RhError};
use std::net::SocketAddr;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ResultPartitionType {
    Pipelined,
    PipelinedBounded,
    Blocking,
}

impl ResultPartitionType {
    pub fn must_be_pipelined_consumed(self) -> bool {
        self != Self::Blocking
    }
    pub fn is_bounded(self) -> bool {
        self == Self::PipelinedBounded
    }
    pub fn is_reconsumable(self) -> bool {
        self == Self::Blocking
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NetworkEvent {
    Barrier(CheckpointBarrier),
    BarrierAnnouncement {
        barrier: CheckpointBarrier,
        sequence_number: i32,
    },
    CancelCheckpoint(u64),
    EndOfPartition,
    EndOfData,
    Task(Bytes),
}

pub enum BufferOrEvent {
    Buffer(Buffer),
    Event { event: NetworkEvent, priority: bool },
}

pub struct BufferAndBacklog {
    pub buffer: Buffer,
    pub backlog: usize,
    pub next_data_type: Option<DataType>,
    pub sequence_number: i32,
}

#[async_trait]
pub trait ResultPartitionWriter: Send {
    fn setup(&mut self) -> Result<()>;
    fn partition_id(&self) -> ResultPartitionID;
    fn number_of_subpartitions(&self) -> u32;
    async fn available(&mut self) -> Result<()>;
    fn emit_record(&mut self, record: Bytes, target: u32) -> Result<()>;
    fn broadcast_record(&mut self, record: Bytes) -> Result<()>;
    fn broadcast_event(&mut self, event: NetworkEvent, priority: bool) -> Result<()>;
    fn aligned_barrier_timeout(&mut self, checkpoint_id: u64) -> Result<()>;
    fn abort_checkpoint(&mut self, checkpoint_id: u64, cause: &RhError);
    fn create_subpartition_view(&mut self, index: u32) -> Result<Box<dyn ResultSubpartitionView>>;
    fn flush_all(&mut self) -> Result<()>;
    fn finish(&mut self) -> Result<()>;
    fn is_finished(&self) -> bool;
    fn release(&mut self, cause: Option<RhError>);
}

pub trait ResultSubpartitionView: Send {
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>>;
    /// Inspect readiness without consuming. Local transports arm the single
    /// reader's waker atomically with this check. Legacy views are polled
    /// optimistically when no readiness information is available.
    fn peek_data_type(&mut self, _waker: Option<&std::task::Waker>) -> Result<Option<DataType>> {
        Ok(Some(DataType::DataBuffer))
    }

    fn promote_event(&mut self, _sequence_number: i32) -> Result<()> {
        Err(RhError::new(
            rh_common_error::ErrorCode::Network,
            "view does not support event promotion",
        ))
    }
    fn notify_data_available(&self);
    fn notify_priority_event(&self, sequence_number: i32);
    fn resume_consumption(&mut self) -> Result<()>;
    fn acknowledge_all_data_processed(&mut self);
    fn release_all_resources(&mut self) -> Result<()>;
    fn is_released(&self) -> bool;
}

#[async_trait]
pub trait InputGate: Send {
    fn setup(&mut self) -> Result<()>;
    fn request_partitions(&mut self) -> Result<()>;
    fn number_of_input_channels(&self) -> usize;
    fn channel(&self, index: u32) -> Option<&dyn InputChannel>;
    fn poll_next(&mut self) -> Result<Option<(InputChannelInfo, BufferOrEvent)>>;
    async fn next(&mut self) -> Result<Option<(InputChannelInfo, BufferOrEvent)>>;
    async fn priority_event_available(&mut self) -> Result<()>;
    fn is_finished(&self) -> bool;
}

pub trait IndexedInputGate: InputGate + CheckpointableInput {
    fn gate_index(&self) -> u32;
    fn unfinished_channels(&self) -> Vec<InputChannelInfo>;
}

pub trait InputChannel: Send {
    fn channel_info(&self) -> InputChannelInfo;
    fn partition_id(&self) -> ResultPartitionID;
    fn request_subpartitions(&mut self) -> Result<()>;
    fn next_buffer(&mut self) -> Result<Option<BufferAndBacklog>>;
    /// Inspect readiness without consuming. Local transports arm the single
    /// reader's waker atomically with this check. Legacy views are polled
    /// optimistically when no readiness information is available.
    fn peek_data_type(&mut self, _waker: Option<&std::task::Waker>) -> Result<Option<DataType>> {
        Ok(Some(DataType::DataBuffer))
    }

    fn resume_consumption(&mut self) -> Result<()>;
    fn convert_to_priority_event(&mut self, sequence_number: i32) -> Result<()>;
    fn checkpoint_started(&mut self, barrier: CheckpointBarrier) -> Result<()>;
    fn checkpoint_stopped(&mut self, checkpoint_id: u64);
    fn release_all_resources(&mut self) -> Result<()>;
    fn is_released(&self) -> bool;
}

/// Consume the placeholder exactly once when producer location becomes known.
pub trait UnknownInputChannel: InputChannel {
    fn into_local(self: Box<Self>, partition: ResultPartitionID) -> Result<Box<dyn InputChannel>>;
    fn into_remote(
        self: Box<Self>,
        producer: SocketAddr,
        partition: ResultPartitionID,
    ) -> Result<Box<dyn InputChannel>>;
}

pub mod bounded_blocking_subpartition;
pub mod bounded_data;
pub mod hybrid;
pub use bounded_blocking_subpartition::*;
pub use bounded_data::*;
pub use hybrid::*;

use crate::codec::owned_buffer;
use crate::pipeline::network_error;
use crate::{EventSerializer, MAX_FRAME_SIZE};
use std::path::{Path, PathBuf};

// Include the attempt and fan-out so retries or incompatible layouts cannot
// silently pick up another producer's files in a shared shuffle directory.
fn file_base(dir: &Path, mode: &str, id: ResultPartitionID, count: u32, index: u32) -> PathBuf {
    let partition = id.partition_id;
    let producer = id.producer_id;
    let vertex = producer.execution_vertex_id;
    dir.join(format!(
        "{mode}-{}-{}-{}-{}-{}-{}-{count}-{index}",
        partition.intermediate_data_set_id,
        partition.partition_number,
        producer.execution_graph_id,
        vertex.job_vertex_id,
        vertex.subtask_index.0,
        producer.attempt_number.0
    ))
}

fn check_buffer_size(size: usize) -> Result<()> {
    if !(1..=MAX_FRAME_SIZE).contains(&size) {
        return Err(network_error("invalid shuffle buffer size"));
    }
    Ok(())
}

// Same big-endian RecordWriter framing as PipelinedResultPartition. Publish
// the tail immediately for live readers, without staging a second full record.
fn write_record(
    bytes: &[u8],
    buffer_size: usize,
    mut append: impl FnMut(Buffer) -> Result<()>,
) -> Result<()> {
    let length = i32::try_from(bytes.len()).map_err(|_| network_error("record too large"))?;
    let header = length.to_be_bytes();
    let mut header = header.as_slice();
    let mut payload = bytes;
    while !header.is_empty() || !payload.is_empty() {
        let mut chunk = Vec::with_capacity(buffer_size.min(header.len() + payload.len()));
        let n = header.len().min(buffer_size);
        chunk.extend_from_slice(&header[..n]);
        header = &header[n..];
        let n = payload.len().min(buffer_size - n);
        chunk.extend_from_slice(&payload[..n]);
        payload = &payload[n..];
        append(owned_buffer(chunk, DataType::DataBuffer))?;
    }
    Ok(())
}

fn event_buffer(event: &NetworkEvent, priority: bool) -> Buffer {
    let mut buffer = EventSerializer::to_buffer(event, priority);
    EventSerializer::prioritize_unaligned(&mut buffer);
    buffer
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Created,
    Writing,
    Finished,
    Failed,
    Released,
}

impl Phase {
    fn setup(&mut self) -> Result<()> {
        if *self == Self::Created {
            *self = Self::Writing;
        }
        self.writable()
    }

    fn writable(self) -> Result<()> {
        if self == Self::Writing {
            Ok(())
        } else {
            Err(network_error("partition is not writable"))
        }
    }
}
