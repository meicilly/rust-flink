use crate::{
    checkpoint::{self, SpillableSnapshot},
    heap::{Heap, Shared},
    lru::EntryKey,
    state_views::{Cell, MapCodec, Typed},
    SpillStats, SpillableOptions,
};
use bytes::Bytes;
use flink_core::{
    state::v1, AppendingState, JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, ListState,
    MapState, Serializer, StateDescriptor, StateFuture, ValueState,
};
use flink_state::{
    storage::{blocking_io, serialize, Accumulator, StateKey},
    CheckpointBarrier, CheckpointListener, CheckpointStreamFactory, CheckpointType,
    DefaultOperatorStateBackend, KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle,
    OperatorStateHandle, SnapshotResult, SnapshotStrategy, StateBackend,
};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, LocalFileSystem};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    thread::JoinHandle,
};

/// Factory for private spillable keyed backends and standard operator state.
#[derive(Clone)]
pub struct SpillableStateBackend {
    pub options: SpillableOptions,
    fs: Arc<dyn FileSystem>,
}

impl Default for SpillableStateBackend {
    fn default() -> Self {
        Self::new(SpillableOptions::default())
    }
}

impl SpillableStateBackend {
    /// Programmatic options are validated each time a backend is opened.
    pub fn new(options: SpillableOptions) -> Self {
        Self {
            options,
            fs: Arc::new(LocalFileSystem),
        }
    }

    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        Ok(Self::new(SpillableOptions::from_configuration(config)?))
    }

    /// Select the filesystem for checkpoint recovery. Spill files stay local.
    pub fn with_filesystem(mut self, fs: Arc<dyn FileSystem>) -> Self {
        self.fs = fs;
        self
    }

    pub fn create_operator_state_backend(
        &self,
        restore_handles: Vec<OperatorStateHandle>,
    ) -> Result<DefaultOperatorStateBackend> {
        DefaultOperatorStateBackend::new(self.fs.clone(), restore_handles)
    }
}

impl<K: JavaHashCode> StateBackend<K> for SpillableStateBackend {
    type Keyed = SpillableKeyedStateBackend<K>;

    fn create_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        parameters.validate()?;
        self.options.validate()?;
        let mut heap = Heap::new(self.options.clone())?;
        checkpoint::restore(&mut heap, self.fs.as_ref(), &parameters)?;
        let directory = heap.cold.path().to_owned();
        let shared = Shared::new(heap);
        let worker = self
            .options
            .async_spill_enabled
            .then(|| shared.start_worker())
            .transpose()?;
        Ok(SpillableKeyedStateBackend {
            shared,
            directory,
            worker,
            current: None,
            serializer: parameters.key_serializer,
            range: parameters.key_group_range,
            max_parallelism: parameters.max_parallelism,
        })
    }
}

pub struct SpillableKeyedStateBackend<K> {
    shared: Arc<Shared>,
    directory: PathBuf,
    worker: Option<JoinHandle<()>>,
    current: Option<K>,
    serializer: Serializer<K>,
    range: KeyGroupRange,
    max_parallelism: i32,
}

impl<K> SpillableKeyedStateBackend<K> {
    /// Private segment directory, unique even for concurrent restores.
    pub fn spill_dir(&self) -> &Path {
        &self.directory
    }

    pub fn stats(&self) -> Result<SpillStats> {
        self.shared.with(|heap| Ok(heap.stats()))
    }

    /// Check the index without changing residency or recency. Supply key and
    /// namespace bytes as produced by their flink-core serializers.
    pub fn is_entry_spilled(
        &self,
        state_name: &str,
        key_group: i32,
        namespace_bytes: &[u8],
        key_bytes: &[u8],
    ) -> Result<bool> {
        let key = EntryKey {
            group: key_group,
            state: StateKey {
                name: state_name.into(),
                namespace: Bytes::copy_from_slice(namespace_bytes),
                key: Bytes::copy_from_slice(key_bytes),
            },
        };
        self.shared.with(|heap| Ok(heap.cold.contains(&key)))
    }

    /// Evict to the low watermark immediately, returning the number moved.
    pub fn spill_cold_to_budget(&self) -> Result<usize> {
        self.shared.with(Heap::spill_to_target)
    }

    /// Finish outstanding pressure work and surface worker errors. Holding
    /// the state lock also waits for any active round of eviction.
    pub fn flush_cold_entries(&self) -> Result<()> {
        self.shared.with(|heap| {
            heap.spill_to_target()?;
            if heap
                .cold
                .needs_compaction(heap.options.compact_tombstone_ratio)
            {
                heap.cold.compact()?;
            }
            Ok(())
        })
    }

    /// Rewrite only live records, returning the number of dead bytes removed
    /// from the live file set. Outstanding snapshots can still pin old files.
    pub fn compact_spill_segments(&self) -> Result<u64> {
        self.shared.with(|heap| heap.cold.compact())
    }

    /// Both checkpoint types produce a self-contained, exclusive FKGS stream.
    /// The caller chooses the destination via the supplied stream factory.
    pub fn snapshot_with_type(
        &mut self,
        barrier: CheckpointBarrier,
        _kind: CheckpointType,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        match self.sync_prepare_resources(barrier.id) {
            Ok(cut) => self.async_snapshot(cut, barrier, factory),
            Err(error) => Box::pin(async move { Err(error) }),
        }
    }

    fn cell<N, D: StateDescriptor>(
        &self,
        namespace: N,
        serializer: Serializer<N>,
        descriptor: &D,
    ) -> Result<Cell> {
        let name = Arc::<str>::from(descriptor.name());
        let namespace = serialize(&serializer, &namespace)?;
        self.shared
            .with(|heap| heap.register(name.clone(), D::KIND))?;
        Ok(Cell {
            shared: self.shared.clone(),
            name,
            namespace,
        })
    }
}

impl<K: JavaHashCode> KeyedStateBackend<K> for SpillableKeyedStateBackend<K> {
    fn set_current_key(&mut self, key: K) -> Result<()> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, self.max_parallelism)?;
        if !self.range.contains(group) {
            return Err(RhError::new(
                ErrorCode::State,
                "key group outside backend range",
            ));
        }
        let bytes = serialize(&self.serializer, &key)?;
        self.shared.with(|heap| {
            heap.current = Some((group, bytes));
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
        self.shared.close(self.worker.take())
    }
}

impl<K> SnapshotStrategy for SpillableKeyedStateBackend<K> {
    type Resources = SpillableSnapshot;
    type Handle = Arc<dyn KeyedStateHandle>;

    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Self::Resources> {
        self.shared.with(|heap| {
            Ok(SpillableSnapshot::freeze(
                heap,
                checkpoint_id,
                self.range,
                self.max_parallelism,
            ))
        })
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        blocking_io(move || resources.write(barrier.id, factory.as_ref()))
    }
}

// No remote files are shared across checkpoints.
impl<K> CheckpointListener for SpillableKeyedStateBackend<K> {
    fn notify_checkpoint_complete(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
}

impl<K> Drop for SpillableKeyedStateBackend<K> {
    fn drop(&mut self) {
        let _ = self.shared.close(self.worker.take());
    }
}
