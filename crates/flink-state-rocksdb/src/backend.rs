use crate::{
    database::{Database, Shared, Snapshot, SstStaging},
    states::{Cell, MapCodec, Typed},
    RocksDBConfigurableOptions, RocksDBFactory, RocksDBOptions, RocksDBStats, RocksDBTuning,
};
use flink_core::{
    state::v1, AppendingState, JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, ListState,
    MapState, Serializer, StateDescriptor, StateFuture, ValueState,
};
use flink_state::{
    storage::{blocking_io, serialize, Accumulator},
    CheckpointBarrier, CheckpointListener, CheckpointStreamFactory, CheckpointType,
    KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle, SnapshotResult, SnapshotStrategy,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsPath;
use std::{path::Path, sync::Arc};

#[derive(Debug, Clone, Copy, Default)]
pub struct EmbeddedRocksDBFactory;

pub struct LocalRocksDBKeyedStateBackend<K> {
    db: Shared,
    directory: FsPath,
    current: Option<K>,
    serializer: Serializer<K>,
    max_parallelism: i32,
    range: KeyGroupRange,
}

impl<K: JavaHashCode> RocksDBFactory<K> for EmbeddedRocksDBFactory {
    type Backend = LocalRocksDBKeyedStateBackend<K>;

    fn open(
        &self,
        options: &RocksDBOptions,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        RocksDBTuning::default().open(options, parameters)
    }
}

impl<K: JavaHashCode> RocksDBFactory<K> for RocksDBTuning {
    type Backend = LocalRocksDBKeyedStateBackend<K>;

    fn open(
        &self,
        options: &RocksDBOptions,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        self.validate()?;
        LocalRocksDBKeyedStateBackend::open(options, *self, SstStaging::Direct, parameters)
    }
}

impl<K: JavaHashCode> RocksDBFactory<K> for RocksDBConfigurableOptions {
    type Backend = LocalRocksDBKeyedStateBackend<K>;

    fn open(
        &self,
        options: &RocksDBOptions,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        let tuning = self.to_tuning()?;
        let mut options = options.clone();
        options.incremental_checkpoints = self.incremental_checkpoints;
        // A single coalesced journal stands in for the mergeable buffers.
        let merge_bytes = self.write_buffer_size * self.min_write_buffer_number_to_merge as u64;
        options.write_batch_size = Some(
            options
                .write_batch_size
                .unwrap_or(merge_bytes)
                .min(merge_bytes),
        );
        let staging = if self.use_hard_links_for_incremental_sst {
            SstStaging::LinkOrCopy
        } else {
            SstStaging::Copy
        };
        LocalRocksDBKeyedStateBackend::open(&options, tuning, staging, parameters)
    }
}

impl<K> LocalRocksDBKeyedStateBackend<K> {
    fn open(
        options: &RocksDBOptions,
        tuning: RocksDBTuning,
        staging: SstStaging,
        mut parameters: KeyedBackendParameters<K>,
    ) -> Result<Self> {
        parameters.validate()?;
        let range = parameters.key_group_range;
        let max_parallelism = parameters.max_parallelism;
        let root = if options.local_db_paths.is_empty() {
            std::env::temp_dir().join("flink-state-rocksdb")
        } else {
            options.local_db_paths[range.start() as usize % options.local_db_paths.len()].clone()
        };
        let directory = FsPath::new(root).join(format!(
            "{}-{}-{}-{}",
            parameters.operator_id,
            max_parallelism,
            range.start(),
            range.end()
        ));
        let db = Database::open(directory.clone(), options, tuning, staging, &mut parameters)?;
        Ok(LocalRocksDBKeyedStateBackend {
            db: Shared::new(db)?,
            directory,
            current: None,
            serializer: parameters.key_serializer,
            range,
            max_parallelism,
        })
    }

    /// Freeze the state before returning the future. A savepoint uses a single
    /// exclusive FKGS stream and never participates in SST reuse or retirement.
    /// Pass the factory resolved for the savepoint directory to write in place.
    pub fn snapshot_with_type(
        &mut self,
        barrier: CheckpointBarrier,
        kind: CheckpointType,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        let snapshot = match kind {
            CheckpointType::Checkpoint => self
                .sync_prepare_resources(barrier.id)
                .map(|cut| self.async_snapshot(cut, barrier, factory)),
            CheckpointType::Savepoint => self
                .db
                .update(Database::prepare_savepoint)
                .map(|store| store.snapshot(factory)),
        };
        snapshot.unwrap_or_else(|error| Box::pin(async move { Err(error) }))
    }

    /// Private directory for this operator, parallelism and owned key groups.
    pub fn local_db_path(&self) -> &Path {
        self.directory.as_path()
    }

    pub fn stats(&self) -> Result<RocksDBStats> {
        self.db.with(|db| db.stats())
    }

    /// Wait until background merges finish, returning any compaction error.
    pub fn wait_for_compaction(&self) -> Result<()> {
        self.db.wait_for_compaction()
    }

    /// Remove abandoned temporary files and SSTs outside the live manifest
    /// and all in-flight checkpoints. Returns the number of files removed.
    pub fn cleanup_expired_files(&self) -> Result<usize> {
        self.db.with(|db| db.cleanup())
    }

    fn cell<N, D: StateDescriptor>(
        &self,
        namespace: N,
        serializer: Serializer<N>,
        descriptor: &D,
    ) -> Result<Cell> {
        let name = Arc::<str>::from(descriptor.name());
        let namespace = serialize(&serializer, &namespace)?;
        self.db
            .with(|db| db.store.register(name.clone(), D::KIND))?;
        Ok(Cell {
            db: self.db.clone(),
            name,
            namespace,
            kind: D::KIND,
        })
    }
}

impl<K: JavaHashCode> KeyedStateBackend<K> for LocalRocksDBKeyedStateBackend<K> {
    fn set_current_key(&mut self, key: K) -> Result<()> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, self.max_parallelism)?;
        let bytes = serialize(&self.serializer, &key)?;
        self.db.with(|db| {
            db.store.check_group(group)?;
            db.current = Some((group, bytes));
            Ok(())
        })?;
        self.current = Some(key);
        Ok(())
    }

    fn current_key(&self) -> Option<&K> {
        self.current.as_ref()
    }

    fn key_serializer(&self) -> &Serializer<K> {
        &self.serializer
    }

    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }

    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueState<T>>> {
        Ok(Arc::new(Typed(
            self.cell(namespace, namespace_serializer, descriptor)?,
            descriptor.serializer.clone(),
        )))
    }

    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        Ok(Arc::new(Typed(
            self.cell(namespace, namespace_serializer, descriptor)?,
            descriptor.element_serializer.clone(),
        )))
    }

    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapState<MK, MV>>> {
        Ok(Arc::new(Typed(
            self.cell(namespace, namespace_serializer, descriptor)?,
            MapCodec {
                key: descriptor.key_serializer.clone(),
                value: descriptor.value_serializer.clone(),
            },
        )))
    }

    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingState<T, T>>> {
        Ok(Arc::new(Typed(
            self.cell(namespace, namespace_serializer, descriptor)?,
            Accumulator::reducing(descriptor.serializer.clone(), descriptor.reduce.clone()),
        )))
    }

    fn get_aggregating_state<
        N: 'static + Send + Sync,
        I: 'static + Send + Sync,
        A: 'static + Send + Sync,
        O: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::AggregatingStateDescriptor<I, A, O>,
    ) -> Result<Arc<dyn AppendingState<I, O>>> {
        Ok(Arc::new(Typed(
            self.cell(namespace, namespace_serializer, descriptor)?,
            Accumulator::aggregating(descriptor.serializer.clone(), descriptor.aggregate.clone()),
        )))
    }

    fn dispose(&mut self) -> Result<()> {
        self.current = None;
        self.db.close()
    }
}

impl<K> SnapshotStrategy for LocalRocksDBKeyedStateBackend<K> {
    type Resources = Snapshot;
    type Handle = Arc<dyn KeyedStateHandle>;

    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Snapshot> {
        self.db.with(|db| db.prepare(checkpoint_id))
    }

    fn async_snapshot(
        &self,
        resources: Snapshot,
        barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        let db = self.db.clone();
        blocking_io(move || {
            if resources.id() != barrier.id {
                return Err(RhError::new(
                    ErrorCode::Checkpoint,
                    "snapshot barrier ID mismatch",
                ));
            }
            resources.upload(db, factory.as_ref())
        })
    }
}

impl<K> CheckpointListener for LocalRocksDBKeyedStateBackend<K> {
    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        self.db.update(|db| db.complete(checkpoint_id))
    }

    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        self.db.update(|db| db.abort(checkpoint_id))
    }
}

impl<K> Drop for LocalRocksDBKeyedStateBackend<K> {
    fn drop(&mut self) {
        // Do not let a late publication race a subsequent local reopen.
        let _ = self.db.wait_for_compaction();
    }
}
