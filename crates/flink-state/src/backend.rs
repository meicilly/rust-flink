use crate::{
    CheckpointListener, KeyedStateHandle, MemoryManager, OperatorStateHandle, RecordContext,
    SnapshotStrategy, StateExecutor, StateRequestHandler,
};
use flink_core::{
    state::{
        v1, v2, AppendingState, AppendingStateV2, ListState, ListStateV2, MapState, MapStateV2,
        Serializer, ValueState, ValueStateV2,
    },
    KeyGroupRange, KeyGroupRangeAssignment, OperatorID,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

pub struct KeyedBackendParameters<K> {
    pub operator_id: OperatorID,
    pub key_group_range: KeyGroupRange,
    pub max_parallelism: i32,
    pub key_serializer: Serializer<K>,
    pub memory_manager: Arc<MemoryManager>,
    pub restore_handles: Vec<Arc<dyn KeyedStateHandle>>,
}

impl<K> KeyedBackendParameters<K> {
    pub fn validate(&self) -> Result<()> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(self.max_parallelism)?;
        if self.key_group_range.is_empty() || self.key_group_range.end() >= self.max_parallelism {
            return Err(RhError::new(
                ErrorCode::Config,
                "key groups outside backend parallelism",
            ));
        }
        Ok(())
    }
}

pub trait StateBackend<K> {
    type Keyed: KeyedStateBackend<K>;
    fn create_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed>;
}

pub trait AsyncStateBackend<K> {
    type Keyed: AsyncKeyedStateBackend<K>;
    fn create_async_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed>;
}

pub trait KeyedStateBackend<K>:
    SnapshotStrategy<Handle = Arc<dyn KeyedStateHandle>> + CheckpointListener
{
    fn set_current_key(&mut self, key: K) -> Result<()>;
    fn current_key(&self) -> Option<&K>;
    fn key_serializer(&self) -> &Serializer<K>;
    fn key_group_range(&self) -> KeyGroupRange;
    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueState<T>>>;
    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>>;
    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapState<MK, MV>>>;
    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v1::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingState<T, T>>>;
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
    ) -> Result<Arc<dyn AppendingState<I, O>>>;
    fn dispose(&mut self) -> Result<()>;
}

pub trait OperatorStateBackend: SnapshotStrategy<Handle = OperatorStateHandle> {
    fn get_list_state<T: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>>;
    fn get_union_list_state<T: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>>;
    fn get_broadcast_state<K: 'static + Send + Sync, V: 'static + Send + Sync>(
        &mut self,
        descriptor: &v1::MapStateDescriptor<K, V>,
    ) -> Result<Arc<dyn MapState<K, V>>>;
    fn dispose(&mut self) -> Result<()>;
}

pub trait AsyncKeyedStateBackend<K>:
    SnapshotStrategy<Handle = Arc<dyn KeyedStateHandle>> + CheckpointListener
{
    type Executor: StateExecutor<K>;
    fn setup(&mut self, handler: Arc<dyn StateRequestHandler<K>>) -> Result<()>;
    fn get_value_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ValueStateDescriptor<T>,
    ) -> Result<Arc<dyn ValueStateV2<T>>>;
    fn get_list_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListStateV2<T>>>;
    fn get_map_state<
        N: 'static + Send + Sync,
        MK: 'static + Send + Sync,
        MV: 'static + Send + Sync,
    >(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::MapStateDescriptor<MK, MV>,
    ) -> Result<Arc<dyn MapStateV2<MK, MV>>>;
    fn get_reducing_state<N: 'static + Send + Sync, T: 'static + Send + Sync>(
        &mut self,
        namespace: N,
        namespace_serializer: Serializer<N>,
        descriptor: &v2::ReducingStateDescriptor<T>,
    ) -> Result<Arc<dyn AppendingStateV2<T, T>>>;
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
    ) -> Result<Arc<dyn AppendingStateV2<I, O>>>;
    fn create_state_executor(&self) -> Result<Self::Executor>;
    fn key_group_range(&self) -> KeyGroupRange;
    fn switch_context(&mut self, context: Option<Arc<RecordContext<K>>>);
    fn dispose(&mut self) -> Result<()>;
}
