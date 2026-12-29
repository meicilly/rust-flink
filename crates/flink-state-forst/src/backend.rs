use crate::{
    states::{AppendCodec, Binding, LocalState, MapCodec, View},
    ForStConfigurableOptions, ForStDatabase, ForStFactory, ForStKeyedStateBackend,
    ForStMemoryConfiguration, ForStOptions, ForStStateExecutor, ForStStats, ForStStorage,
    LocalForStDatabase, TunedForStFactory,
};
use flink_core::{
    state::v2, AppendingStateV2, JavaHashCode, KeyGroupRange, ListStateV2, MapStateV2, Serializer,
    StateDescriptor, StateFuture, ValueStateV2,
};
use flink_state::{
    storage::{serialize, Accumulator, KeyedStore},
    AsyncKeyedStateBackend, CheckpointBarrier, CheckpointListener, CheckpointStreamFactory,
    CheckpointType, KeyedBackendParameters, KeyedStateHandle, RecordContext, SnapshotResult,
    SnapshotStrategy, StateRequestHandler, StateRequestType,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    hash::Hash,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Debug, Default, Clone, Copy)]
pub struct LocalForStFactory;

impl LocalForStFactory {
    pub fn with_incremental_checkpoints(self, enabled: bool) -> ForStOptions {
        ForStOptions::default().with_incremental_checkpoints(enabled)
    }
}

pub struct LocalForStKeyedStateBackend<K> {
    storage: ForStStorage,
    database: Arc<LocalForStDatabase<K>>,
    range: KeyGroupRange,
    binding: Arc<Mutex<Binding<K>>>,
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStFactory<K>
    for LocalForStFactory
{
    type Backend = LocalForStKeyedStateBackend<K>;

    fn open(
        &self,
        storage: &ForStStorage,
        memory: &ForStMemoryConfiguration,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        ForStOptions::default().open(storage, memory, parameters)
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStFactory<K> for ForStOptions {
    type Backend = LocalForStKeyedStateBackend<K>;

    fn open(
        &self,
        storage: &ForStStorage,
        memory: &ForStMemoryConfiguration,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        memory.validate()?;
        let range = parameters.key_group_range;
        let database = LocalForStDatabase::open_with_options(storage, parameters, *self)?;
        Ok(LocalForStKeyedStateBackend::new(storage, range, database))
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStFactory<K>
    for TunedForStFactory
{
    type Backend = LocalForStKeyedStateBackend<K>;

    fn open(
        &self,
        storage: &ForStStorage,
        memory: &ForStMemoryConfiguration,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        memory.validate()?;
        let range = parameters.key_group_range;
        let database =
            LocalForStDatabase::open_with_tuning(storage, parameters, self.options, self.tuning)?;
        Ok(LocalForStKeyedStateBackend::new(storage, range, database))
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStFactory<K>
    for ForStConfigurableOptions
{
    type Backend = LocalForStKeyedStateBackend<K>;

    fn open(
        &self,
        storage: &ForStStorage,
        memory: &ForStMemoryConfiguration,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend> {
        memory.validate()?;
        let range = parameters.key_group_range;
        let database =
            LocalForStDatabase::open_with_configurable_options(storage, parameters, *self)?;
        Ok(LocalForStKeyedStateBackend::new(storage, range, database))
    }
}

impl<K> LocalForStKeyedStateBackend<K> {
    fn new(storage: &ForStStorage, range: KeyGroupRange, database: LocalForStDatabase<K>) -> Self {
        Self {
            storage: storage.clone(),
            database: Arc::new(database),
            range,
            binding: Arc::new(Mutex::new(Binding {
                handler: None,
                context: None,
            })),
        }
    }

    /// Freeze completed executor writes before returning the future. Savepoints
    /// use the exclusive FKGS stream and acquire no incremental file references.
    /// As for a checkpoint, drain outstanding state requests before the cut.
    pub fn snapshot_with_type(
        &mut self,
        barrier: CheckpointBarrier,
        kind: CheckpointType,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        self.database
            .freeze(barrier.id, kind)
            .map(|store| match kind {
                CheckpointType::Checkpoint => self.async_snapshot(store, barrier, factory),
                CheckpointType::Savepoint => store.snapshot(factory),
            })
            .unwrap_or_else(|error| Box::pin(async move { Err(error) }))
    }

    /// Directory containing this backend's local data.
    pub fn local_db_path(&self) -> &Path {
        self.database.local_db_path()
    }

    pub fn stats(&self) -> Result<ForStStats> {
        self.database.stats()
    }

    pub fn wait_for_compaction(&self) -> Result<()> {
        self.database.wait_for_compaction()
    }

    /// Release a retained checkpoint when its owner evicts it. Completing a
    /// newer checkpoint supersedes older pending cuts but preserves confirmed
    /// checkpoints until this call.
    pub fn subsume_checkpoint(&self, checkpoint_id: u64) -> Result<()> {
        self.database.subsume_checkpoint(checkpoint_id)
    }

    /// Remove unreferenced files and return the number removed. Remote deletion
    /// is limited to streams created by this database, including before a local
    /// reopen. Files supplied by an external restore remain with their owner.
    pub fn cleanup_expired_files(&self) -> Result<usize> {
        self.database.cleanup_expired_files()
    }

    fn view<N, D: StateDescriptor>(
        &self,
        namespace: N,
        serializer: Serializer<N>,
        descriptor: &D,
    ) -> Result<View<K>> {
        let namespace = serialize(&serializer, &namespace)?;
        self.database.register(descriptor.name(), D::KIND)?;
        Ok(View {
            name: descriptor.name().into(),
            namespace,
            binding: self.binding.clone(),
        })
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> ForStKeyedStateBackend<K>
    for LocalForStKeyedStateBackend<K>
{
    fn storage(&self) -> &ForStStorage {
        &self.storage
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> AsyncKeyedStateBackend<K>
    for LocalForStKeyedStateBackend<K>
{
    type Executor = ForStStateExecutor<K>;

    fn setup(&mut self, handler: Arc<dyn StateRequestHandler<K>>) -> Result<()> {
        self.binding
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "ForSt context lock poisoned"))?
            .handler = Some(handler);
        Ok(())
    }

    fn create_state_executor(&self) -> Result<Self::Executor> {
        Ok(ForStStateExecutor {
            database: self.database.clone(),
        })
    }

    fn key_group_range(&self) -> KeyGroupRange {
        self.range
    }

    fn switch_context(&mut self, context: Option<Arc<RecordContext<K>>>) {
        self.binding
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .context = context;
    }

    fn dispose(&mut self) -> Result<()> {
        *self.binding.lock().unwrap_or_else(|e| e.into_inner()) = Binding {
            handler: None,
            context: None,
        };
        self.database.shutdown()
    }

    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueStateV2<T>>> {
        Ok(Arc::new(LocalState(
            self.view(namespace, namespace_serializer, descriptor)?,
            descriptor.serializer.clone(),
        )))
    }

    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListStateV2<T>>> {
        Ok(Arc::new(LocalState(
            self.view(namespace, namespace_serializer, descriptor)?,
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
        descriptor: &v2::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapStateV2<MK, MV>>> {
        Ok(Arc::new(LocalState(
            self.view(namespace, namespace_serializer, descriptor)?,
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
        descriptor: &v2::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingStateV2<T, T>>> {
        Ok(Arc::new(LocalState(
            self.view(namespace, namespace_serializer, descriptor)?,
            AppendCodec {
                accumulator: Accumulator::reducing(
                    descriptor.serializer.clone(),
                    descriptor.reduce.clone(),
                ),
                get: StateRequestType::ReducingGet,
                add: StateRequestType::ReducingAdd,
            },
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
        descriptor: &v2::AggregatingStateDescriptor<I, A, O>,
    ) -> Result<Arc<dyn AppendingStateV2<I, O>>> {
        Ok(Arc::new(LocalState(
            self.view(namespace, namespace_serializer, descriptor)?,
            AppendCodec {
                accumulator: Accumulator::aggregating(
                    descriptor.serializer.clone(),
                    descriptor.aggregate.clone(),
                ),
                get: StateRequestType::AggregatingGet,
                add: StateRequestType::AggregatingAdd,
            },
        )))
    }
}

impl<K> SnapshotStrategy for LocalForStKeyedStateBackend<K> {
    type Resources = KeyedStore;
    type Handle = Arc<dyn KeyedStateHandle>;

    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Self::Resources> {
        self.database
            .freeze(checkpoint_id, CheckpointType::Checkpoint)
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        self.database.snapshot(resources, barrier.id, factory)
    }
}

impl<K> CheckpointListener for LocalForStKeyedStateBackend<K> {
    fn notify_checkpoint_complete(&mut self, checkpoint_id: u64) -> Result<()> {
        self.database.complete(checkpoint_id)
    }
    fn notify_checkpoint_aborted(&mut self, checkpoint_id: u64) -> Result<()> {
        self.database.abort(checkpoint_id)
    }
}
