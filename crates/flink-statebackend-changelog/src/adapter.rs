//! Expose the synchronous operations of a V2 backend to the changelog.
//! A request completes inside the journal's mutation critical section, so a
//! materialization cut never has to drain an asynchronous request queue.
use crate::{invalid, state_error};
use flink_core::{
    state::{v1, v2},
    AppendingState, JavaHashCode, KeyGroupRange, KeyGroupRangeAssignment, ListState, MapState,
    Serializer, State, StateFuture, ValueState,
};
use flink_state::{
    AsyncKeyedStateBackend, AsyncStateBackend, Bytes, CheckpointBarrier, CheckpointListener,
    CheckpointStreamFactory, EpochId, KeyedBackendParameters, KeyedStateBackend, RecordContext,
    SnapshotResult, SnapshotStrategy, StateBackend, StateExecutor, StateRequest,
    StateRequestHandler,
};
use rh_common_error::Result;
use std::sync::Arc;

/// Adapts an asynchronous backend factory (including local ForSt) for use
/// with `ChangelogStateBackend::new` and a materialization stream factory.
#[derive(Clone)]
pub struct AsyncStateBackendAdapter<S>(pub S);

impl<S, K> StateBackend<K> for AsyncStateBackendAdapter<S>
where
    S: AsyncStateBackend<K>,
    <S::Keyed as AsyncKeyedStateBackend<K>>::Executor: 'static,
    K: JavaHashCode + Clone,
{
    type Keyed = AsyncKeyedStateBackendAdapter<S::Keyed, K>;

    fn create_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        let max = parameters.max_parallelism;
        let serializer = parameters.key_serializer.clone();
        let delegate = self.0.create_async_keyed_state_backend(parameters)?;
        AsyncKeyedStateBackendAdapter::new(delegate, serializer, max)
    }
}

struct Direct<E>(E);

impl<K, E: StateExecutor<K>> StateRequestHandler<K> for Direct<E> {
    fn handle_request(&self, request: StateRequest<K>) -> Result<()> {
        self.0.execute_request_sync(request)
    }

    fn handle_request_sync(&self, request: StateRequest<K>) -> Result<()> {
        self.0.execute_request_sync(request)
    }

    fn set_current_namespace_for_state(&self, _: &str, _: Bytes) -> Result<()> {
        Err(state_error(
            "a synchronous view binds its namespace at creation",
        ))
    }
}

/// Synchronous access to a freshly opened V2 keyed backend. The adapter owns
/// its request handler and record context for the lifetime of the delegate.
pub struct AsyncKeyedStateBackendAdapter<B, K> {
    delegate: B,
    serializer: Serializer<K>,
    max_parallelism: i32,
    current: Option<K>,
}

impl<B: AsyncKeyedStateBackend<K>, K> AsyncKeyedStateBackendAdapter<B, K> {
    pub fn new(mut delegate: B, serializer: Serializer<K>, max_parallelism: i32) -> Result<Self>
    where
        B::Executor: 'static,
    {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        let range = delegate.key_group_range();
        if range.is_empty() || range.end() >= max_parallelism {
            return Err(invalid("invalid asynchronous key-group range"));
        }
        delegate.setup(Arc::new(Direct(delegate.create_state_executor()?)))?;
        delegate.switch_context(None);
        Ok(Self {
            delegate,
            serializer,
            max_parallelism,
            current: None,
        })
    }
}

impl<B: SnapshotStrategy, K> SnapshotStrategy for AsyncKeyedStateBackendAdapter<B, K> {
    // Keep this cut distinct from a heap KeyedStore. ForSt may freeze the same
    // type while its incremental upload still needs to run on the delegate.
    type Resources = (B::Resources,);
    type Handle = B::Handle;

    fn sync_prepare_resources(&mut self, checkpoint_id: u64) -> Result<Self::Resources> {
        Ok((self.delegate.sync_prepare_resources(checkpoint_id)?,))
    }

    fn async_snapshot(
        &self,
        resources: Self::Resources,
        barrier: CheckpointBarrier,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Self::Handle>> {
        self.delegate.async_snapshot(resources.0, barrier, factory)
    }
}

impl<B: CheckpointListener, K> CheckpointListener for AsyncKeyedStateBackendAdapter<B, K> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        self.delegate.notify_checkpoint_complete(id)
    }

    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        self.delegate.notify_checkpoint_aborted(id)
    }
}

impl<B: AsyncKeyedStateBackend<K>, K: JavaHashCode + Clone> KeyedStateBackend<K>
    for AsyncKeyedStateBackendAdapter<B, K>
{
    fn set_current_key(&mut self, key: K) -> Result<()> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, self.max_parallelism)?;
        if !self.key_group_range().contains(group) {
            return Err(state_error("key outside asynchronous backend range"));
        }
        let context = RecordContext::new(Arc::new(()), key.clone(), group, EpochId(0), 0);
        self.delegate.switch_context(Some(Arc::new(context)));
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
        self.delegate.key_group_range()
    }

    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        ns: N,
        serializer: Serializer<N>,
        d: &v1::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueState<T>>> {
        let descriptor = v2::ValueStateDescriptor {
            name: d.name.clone(),
            ttl: d.ttl,
            serializer: d.serializer.clone(),
        };
        Ok(Arc::new(SyncView(self.delegate.get_value_state(
            ns,
            serializer,
            &descriptor,
        )?)))
    }

    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        ns: N,
        serializer: Serializer<N>,
        d: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        let descriptor = v2::ListStateDescriptor {
            name: d.name.clone(),
            ttl: d.ttl,
            element_serializer: d.element_serializer.clone(),
        };
        Ok(Arc::new(SyncView(self.delegate.get_list_state(
            ns,
            serializer,
            &descriptor,
        )?)))
    }

    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        ns: N,
        serializer: Serializer<N>,
        d: &v1::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapState<MK, MV>>> {
        let descriptor = v2::MapStateDescriptor {
            name: d.name.clone(),
            ttl: d.ttl,
            key_serializer: d.key_serializer.clone(),
            value_serializer: d.value_serializer.clone(),
        };
        Ok(Arc::new(SyncView(self.delegate.get_map_state(
            ns,
            serializer,
            &descriptor,
        )?)))
    }

    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        ns: N,
        serializer: Serializer<N>,
        d: &v1::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingState<T, T>>> {
        let descriptor = v2::ReducingStateDescriptor {
            name: d.name.clone(),
            ttl: d.ttl,
            serializer: d.serializer.clone(),
            reduce: d.reduce.clone(),
        };
        Ok(Arc::new(SyncView(self.delegate.get_reducing_state(
            ns,
            serializer,
            &descriptor,
        )?)))
    }

    fn get_aggregating_state<
        N: 'static + Send + Sync,
        I: 'static + Send + Sync,
        A: 'static + Send + Sync,
        O: 'static + Send + Sync,
    >(
        &mut self,
        ns: N,
        serializer: Serializer<N>,
        d: &v1::AggregatingStateDescriptor<I, A, O>,
    ) -> Result<Arc<dyn AppendingState<I, O>>> {
        let descriptor = v2::AggregatingStateDescriptor {
            name: d.name.clone(),
            ttl: d.ttl,
            serializer: d.serializer.clone(),
            aggregate: d.aggregate.clone(),
        };
        Ok(Arc::new(SyncView(self.delegate.get_aggregating_state(
            ns,
            serializer,
            &descriptor,
        )?)))
    }

    fn dispose(&mut self) -> Result<()> {
        self.current = None;
        self.delegate.switch_context(None);
        self.delegate.dispose()
    }
}

// Trait-object upcasting is unavailable on the workspace's Rust 1.85 target.
// Forward only the synchronous supertrait methods, without polling futures.
struct SyncView<S: ?Sized>(Arc<S>);

impl<S: State + ?Sized> State for SyncView<S> {
    fn clear(&self) -> Result<()> {
        self.0.clear()
    }
}

impl<T, S: ValueState<T> + ?Sized> ValueState<T> for SyncView<S> {
    fn value(&self) -> Result<Option<T>> {
        self.0.value()
    }
    fn update(&self, value: T) -> Result<()> {
        self.0.update(value)
    }
}

impl<T, S: ListState<T> + ?Sized> ListState<T> for SyncView<S> {
    fn get(&self) -> Result<Vec<T>> {
        self.0.get()
    }
    fn add(&self, value: T) -> Result<()> {
        self.0.add(value)
    }
    fn update(&self, values: Vec<T>) -> Result<()> {
        self.0.update(values)
    }
    fn add_all(&self, values: Vec<T>) -> Result<()> {
        self.0.add_all(values)
    }
}

impl<M, V, S: MapState<M, V> + ?Sized> MapState<M, V> for SyncView<S> {
    fn get(&self, key: &M) -> Result<Option<V>> {
        self.0.get(key)
    }
    fn put(&self, key: M, value: V) -> Result<()> {
        self.0.put(key, value)
    }
    fn put_all(&self, entries: Vec<(M, V)>) -> Result<()> {
        self.0.put_all(entries)
    }
    fn remove(&self, key: &M) -> Result<()> {
        self.0.remove(key)
    }
    fn contains(&self, key: &M) -> Result<bool> {
        self.0.contains(key)
    }
    fn entries(&self) -> Result<Vec<(M, V)>> {
        self.0.entries()
    }
    fn keys(&self) -> Result<Vec<M>> {
        self.0.keys()
    }
    fn values(&self) -> Result<Vec<V>> {
        self.0.values()
    }
    fn is_empty(&self) -> Result<bool> {
        self.0.is_empty()
    }
}

impl<I, O, S: AppendingState<I, O> + ?Sized> AppendingState<I, O> for SyncView<S> {
    fn get(&self) -> Result<Option<O>> {
        self.0.get()
    }
    fn add(&self, value: I) -> Result<()> {
        self.0.add(value)
    }
}
