//! Heap keyed state with a shared current key and per-handle namespace.
use crate::{
    storage::{serialize, Accumulator, KeyedStore, StateData, StateKey},
    typed::{Access, MapSerializers, Typed},
    CheckpointBarrier, CheckpointListener, CheckpointStreamFactory, KeyedBackendParameters,
    KeyedStateBackend, KeyedStateHandle, SnapshotResult, SnapshotStrategy, StateBackend,
};
use bytes::Bytes;
use flink_core::{
    state::v1, AppendingState, JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, ListState,
    MapState, Serializer, StateDescriptor, StateFuture, ValueState,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, LocalFileSystem};
use std::{hash::Hash, sync::Arc};

#[derive(Clone)]
pub struct HashMapStateBackend {
    fs: Arc<dyn FileSystem>,
}

impl HashMapStateBackend {
    pub fn new(fs: Arc<dyn FileSystem>) -> Self {
        Self { fs }
    }
}

impl Default for HashMapStateBackend {
    fn default() -> Self {
        Self::new(Arc::new(LocalFileSystem))
    }
}

struct Heap {
    store: KeyedStore,
    current: Option<(i32, Bytes)>,
}

struct KeyedCell {
    heap: Arc<Mutex<Option<Heap>>>,
    name: Arc<str>,
    namespace: Bytes,
}

fn disposed() -> RhError {
    RhError::new(ErrorCode::State, "keyed backend disposed")
}

impl Access for KeyedCell {
    fn with<R>(&self, action: impl FnOnce(&mut StateData) -> Result<R>) -> Result<R> {
        let mut heap = self.heap.lock();
        let heap = heap.as_mut().ok_or_else(disposed)?;
        let (group, key) = heap
            .current
            .as_ref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "no current key"))?;
        heap.store.with_cell(
            *group,
            StateKey {
                name: self.name.clone(),
                key: key.clone(),
                namespace: self.namespace.clone(),
            },
            action,
        )
    }
}

pub struct HashMapKeyedStateBackend<K> {
    heap: Arc<Mutex<Option<Heap>>>,
    current: Option<K>,
    key_serializer: Serializer<K>,
    range: KeyGroupRange,
    max_parallelism: i32,
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> StateBackend<K>
    for HashMapStateBackend
{
    type Keyed = HashMapKeyedStateBackend<K>;

    fn create_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        let store = KeyedStore::restore(self.fs.as_ref(), &parameters)?;
        Ok(HashMapKeyedStateBackend {
            heap: Arc::new(Mutex::new(Some(Heap {
                store,
                current: None,
            }))),
            current: None,
            key_serializer: parameters.key_serializer,
            range: parameters.key_group_range,
            max_parallelism: parameters.max_parallelism,
        })
    }
}

impl<K> HashMapKeyedStateBackend<K> {
    fn cell<N, D: StateDescriptor>(
        &self,
        namespace: N,
        serializer: Serializer<N>,
        descriptor: &D,
    ) -> Result<KeyedCell> {
        let name = Arc::<str>::from(descriptor.name());
        let namespace = serialize(&serializer, &namespace)?;
        self.heap
            .lock()
            .as_mut()
            .ok_or_else(disposed)?
            .store
            .register(name.clone(), D::KIND)?;
        Ok(KeyedCell {
            heap: self.heap.clone(),
            name,
            namespace,
        })
    }
}

impl<K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static> KeyedStateBackend<K>
    for HashMapKeyedStateBackend<K>
{
    fn set_current_key(&mut self, key: K) -> Result<()> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, self.max_parallelism)?;
        if !self.range.contains(group) {
            return Err(RhError::new(
                ErrorCode::State,
                "key group outside backend range",
            ));
        }
        let serialized = serialize(&self.key_serializer, &key)?;
        self.heap.lock().as_mut().ok_or_else(disposed)?.current = Some((group, serialized));
        self.current = Some(key);
        Ok(())
    }

    fn current_key(&self) -> Option<&K> {
        self.current.as_ref()
    }

    fn key_serializer(&self) -> &Serializer<K> {
        &self.key_serializer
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
            MapSerializers {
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
        self.heap.lock().take();
        self.current = None;
        Ok(())
    }
}

impl<K> SnapshotStrategy for HashMapKeyedStateBackend<K> {
    type Resources = KeyedStore;
    type Handle = Arc<dyn KeyedStateHandle>;

    fn sync_prepare_resources(&mut self, _checkpoint_id: u64) -> Result<Self::Resources> {
        Ok(self
            .heap
            .lock()
            .as_ref()
            .ok_or_else(disposed)?
            .store
            .clone())
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        _barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        resources.snapshot(factory)
    }
}

// Full snapshots retain no shared files or pending commits.
impl<K> CheckpointListener for HashMapKeyedStateBackend<K> {
    fn notify_checkpoint_complete(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, _checkpoint_id: u64) -> Result<()> {
        Ok(())
    }
}
