use crate::{InputChannelStateHandle, ResultSubpartitionStateHandle, StreamStateHandle};
use flink_core::{Buffer, StateFuture};
pub use flink_network::{BarrierOptions, CheckpointBarrier};
use flink_network::{InputChannelInfo, ResultSubpartitionInfo};
use rh_common_error::{Result, RhError};
use rh_common_fs::{FsDataOutputStream, FsPath};
use std::sync::Arc;

pub trait CheckpointListener {
    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()>;
    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()>;
}

/// A task-local copy always has a corresponding JobManager-owned snapshot.
#[derive(Debug, Clone)]
pub enum SnapshotResult<T> {
    Empty,
    Snapshot {
        job_manager_owned_snapshot: T,
        task_local_snapshot: Option<T>,
    },
}

pub trait SnapshotStrategy {
    type Resources: Send + 'static;
    type Handle: Send + 'static;
    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Self::Resources>;
    fn async_snapshot(
        &self,
        resources: Self::Resources,
        barrier: CheckpointBarrier,
        stream_factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointedStateScope {
    Exclusive,
    Shared,
}

pub trait CheckpointStateOutputStream: FsDataOutputStream {
    fn close_and_get_handle(self: Box<Self>) -> Result<Option<StreamStateHandle>>;

    /// Dropping an uncommitted stream releases its private buffers or temporary file.
    fn close_and_abort(self: Box<Self>) -> Result<()> {
        Ok(())
    }
}

/// Metadata is the commit record and always has a file handle.
pub trait CheckpointMetadataOutputStream: FsDataOutputStream {
    fn close_and_finalize_checkpoint(&mut self) -> Result<StreamStateHandle>;
    fn close_and_abort(&mut self) -> Result<()>;
}

pub trait CheckpointStreamFactory: Send + Sync {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>>;
    fn duplicate(
        &self,
        handles: &[StreamStateHandle],
        scope: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>>;
}

/// The coordinator can publish metadata and clean up a failed snapshot.
/// Workers only need the stream factory and a serializable location reference.
pub trait CheckpointStorageLocation: CheckpointStreamFactory {
    fn create_metadata_output_stream(&self) -> Result<Box<dyn CheckpointMetadataOutputStream>>;
    fn location_reference(&self) -> FsPath;
    fn dispose_on_failure(&self) -> Result<()>;
}

/// Coordinator location management and worker stream resolution.
pub trait CheckpointStorageAccess: Send + Sync {
    fn supports_highly_available_storage(&self) -> bool;
    fn initialize_base_locations_for_checkpoint(&self) -> Result<()>;
    fn initialize_location_for_checkpoint(&self, checkpoint_id: u64) -> Result<FsPath>;
    fn initialize_location_for_savepoint(
        &self,
        checkpoint_id: u64,
        external: Option<&FsPath>,
    ) -> Result<FsPath>;
    fn resolve_checkpoint(&self, external_pointer: &str) -> Result<StreamStateHandle>;
    fn resolve_checkpoint_storage_location(
        &self,
        checkpoint_id: u64,
        reference: &FsPath,
    ) -> Result<Arc<dyn CheckpointStreamFactory>>;
    fn create_task_owned_state_stream(&self) -> Result<Box<dyn CheckpointStateOutputStream>>;
}

pub struct ChannelStateWriteResult {
    pub input: StateFuture<Vec<InputChannelStateHandle>>,
    pub output: StateFuture<Vec<ResultSubpartitionStateHandle>>,
}

pub const SEQUENCE_NUMBER_RESTORED: i32 = -1;
pub const SEQUENCE_NUMBER_UNKNOWN: i32 = -2;

pub trait ChannelStateWriter: Send + Sync {
    fn start(&self, checkpoint_id: u64, options: BarrierOptions) -> Result<()>;
    fn add_input_data(
        &self,
        checkpoint_id: u64,
        info: InputChannelInfo,
        start_seq_num: i32,
        data: Vec<Buffer>,
    ) -> Result<()>;
    fn add_output_data(
        &self,
        checkpoint_id: u64,
        info: ResultSubpartitionInfo,
        start_seq_num: i32,
        data: Vec<Buffer>,
    ) -> Result<()>;
    fn finish_input(&self, checkpoint_id: u64) -> Result<()>;
    fn finish_output(&self, checkpoint_id: u64) -> Result<()>;
    fn abort(&self, checkpoint_id: u64, cause: &RhError, cleanup: bool);
    fn get_and_remove_write_result(&self, checkpoint_id: u64) -> Result<ChannelStateWriteResult>;
    fn close(&self) -> Result<()>;
}
