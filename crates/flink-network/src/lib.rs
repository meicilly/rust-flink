//! Transport contracts. State storage depends on channel identities here.
//!
//! [TcpShuffleEnvironment::bind] sends the original uncompressed frames.
//! Use [TcpShuffleEnvironment::bind_with_compression] with a [CompressionConfig]
//! for LZ4 or Zstd and [TcpShuffleEnvironment::compression_stats] to measure
//! the reduction in completed response bytes.
//!
//! For unaligned checkpoints, [PipelinedSubpartition], [PipelinedResultPartition]
//! and [RemoteInputChannel] expose queued data in FIFO order. Use
//! [TcpShuffleEnvironment::snapshot_inflight_buffers] to capture deployed
//! writers and input gates together in [TcpInflightBuffers]. Persist the
//! snapshot with [TcpInflightBuffers::encode] and read it back with
//! [TcpInflightBuffers::decode]. Restore after deployment and before
//! requesting live input partitions.
mod blob;
pub use blob::InMemoryBlobService;
pub mod buffer;
mod channel;
pub use channel::*;
pub mod checkpoint;
pub mod codec;
pub mod compression;
pub use compression::*;
mod local_shuffle;
pub use local_shuffle::{LocalShuffleEnvironment, LocalShuffleMaster};
pub mod partition;
mod pipeline;
mod pool;
mod wait;
pub use pipeline::*;
pub mod shuffle;
pub mod tcp;
pub use buffer::*;
pub use checkpoint::*;
pub use codec::*;
pub use partition::*;
pub use pool::*;
pub use shuffle::*;
pub use tcp::*;

use async_trait::async_trait;
use bytes::Bytes;
use flink_core::{JobID, ResultPartitionID};
use rh_common_error::Result;
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PermanentBlobKey {
    pub hash: [u8; 20],
    pub random: [u8; 16],
}

#[async_trait]
pub trait BlobService: Send + Sync {
    fn port(&self) -> u16;
    async fn put_permanent(&self, job: JobID, data: Bytes) -> Result<PermanentBlobKey>;
    async fn get_permanent(&self, job: JobID, key: PermanentBlobKey) -> Result<Bytes>;
    async fn close(&self) -> Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NetworkAction {
    Pass,
    Drop,
    Delay(Duration),
    Duplicate,
}

pub trait NetworkFaultInjector: Send + Sync {
    fn before_send(
        &self,
        partition: ResultPartitionID,
        subpartition: u32,
        sequence: i32,
    ) -> Result<NetworkAction>;
    fn before_receive(&self, channel: InputChannelInfo, sequence: i32) -> Result<NetworkAction>;
}

#[cfg(test)]
mod tests;
