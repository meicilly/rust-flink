//! Unaligned checkpoint state. Buffers are submitted in gate order and indexed
//! by their logical channel, independently of the producer's execution attempt.
pub mod channel_state_persister;
pub mod channel_state_reader;
pub mod channel_state_writer_impl;
mod serializer;

pub use channel_state_persister::{ChannelStatePersister, CheckpointStatus};
pub use channel_state_reader::{ChannelStateReader, SequentialChannelStateReaderImpl};
pub use channel_state_writer_impl::ChannelStateWriterImpl;
pub use flink_network::{InputChannelInfo, ResultSubpartitionInfo};
pub use flink_state::{
    ChannelStateHandle, ChannelStateWriteResult, ChannelStateWriter, InputChannelStateHandle,
    ResultSubpartitionStateHandle, SEQUENCE_NUMBER_RESTORED, SEQUENCE_NUMBER_UNKNOWN,
};

use flink_core::{Buffer, DataType, MemorySegment};
use rh_common_error::{ErrorCode, RhError};
use std::sync::Arc;

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

fn data_buffer(buffer: &Buffer) -> bool {
    matches!(
        buffer.data_type,
        DataType::DataBuffer | DataType::DataBufferWithClearEnd
    )
}

pub(crate) fn owned_buffer(bytes: Vec<u8>) -> Buffer {
    Buffer::new(MemorySegment::from_vec(bytes), Arc::new(drop))
}
