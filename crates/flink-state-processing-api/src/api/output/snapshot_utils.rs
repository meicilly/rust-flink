use flink_core::{KeyGroupRange, StateFuture};
use flink_state::{
    storage::KeyedStore, BarrierOptions, CheckpointBarrier, CheckpointStreamFactory,
    FsCheckpointStreamFactory, KeyGroupsStateHandle, SnapshotResult, SnapshotStrategy,
    StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{sync::Arc, thread};

/// Finalize offline snapshots without retaining any task-local files.
pub struct SnapshotUtils;

impl SnapshotUtils {
    /// Run the backend's configured snapshot strategy, retaining only the
    /// coordinator-owned handle. Bootstrap tasks use full heap snapshots.
    pub fn snapshot<B: SnapshotStrategy>(backend: &mut B) -> Result<Option<B::Handle>> {
        let barrier = Self::barrier();
        let resources = backend.sync_prepare_resources(barrier.id)?;
        Self::finish(backend.async_snapshot(resources, barrier, Self::inline_factory()))
    }

    pub(crate) fn barrier() -> CheckpointBarrier {
        CheckpointBarrier {
            id: 0,
            timestamp: 0,
            options: BarrierOptions::Aligned,
        }
    }

    pub(crate) fn inline_factory() -> Arc<dyn CheckpointStreamFactory> {
        // No destination exists until SavepointWriter::write. The threshold
        // keeps the entire stream inline, so neither directory is opened.
        let temp = FsPath::new(std::env::temp_dir());
        Arc::new(FsCheckpointStreamFactory::new(
            Arc::new(LocalFileSystem),
            temp.clone(),
            temp,
            8192,
            usize::MAX,
        ))
    }

    pub(crate) fn finish<T: Send + 'static>(
        future: StateFuture<SnapshotResult<T>>,
    ) -> Result<Option<T>> {
        // The public reader and writer are synchronous and can also be used
        // from a current-thread Tokio runtime. Never nest block_on there.
        let run = move || {
            tokio::runtime::Builder::new_current_thread()
                .build()?
                .block_on(future)
        };
        let result = if tokio::runtime::Handle::try_current().is_ok() {
            thread::Builder::new()
                .spawn(run)?
                .join()
                .map_err(|_| RhError::new(ErrorCode::Internal, "snapshot worker panicked"))??
        } else {
            run()?
        };
        Ok(match result {
            SnapshotResult::Empty => None,
            SnapshotResult::Snapshot {
                job_manager_owned_snapshot,
                ..
            } => Some(job_manager_owned_snapshot),
        })
    }

    pub(crate) fn full_handle(
        store: &KeyedStore,
        range: KeyGroupRange,
    ) -> Result<KeyGroupsStateHandle> {
        let (bytes, offsets) = store.encode()?;
        Ok(KeyGroupsStateHandle {
            range,
            offsets,
            delegate: StreamStateHandle::Inline(bytes.into()),
        })
    }
}
