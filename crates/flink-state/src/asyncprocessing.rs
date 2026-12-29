//! Per-key exclusion, ordered epochs and batched state request contracts.
pub use bytes::Bytes;
use flink_core::StateFuture;
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    any::Any,
    collections::{hash_map::Entry, HashMap, VecDeque},
    hash::Hash,
    sync::Arc,
};
pub use tokio::{runtime, sync::oneshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateRequestType {
    SyncPoint,
    Clear,
    ValueGet,
    ValueUpdate,
    ListGet,
    ListAdd,
    ListUpdate,
    ListAddAll,
    MapGet,
    MapContains,
    MapPut,
    MapPutAll,
    MapIter,
    MapIterKey,
    MapIterValue,
    MapRemove,
    MapIsEmpty,
    IteratorLoading,
    ReducingGet,
    ReducingAdd,
    AggregatingGet,
    AggregatingAdd,
    Customized,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpochId(pub u64);

pub struct RecordContext<K> {
    pub record: Arc<dyn Any + Send + Sync>,
    pub key: K,
    pub key_group: i32,
    pub epoch: EpochId,
    pub priority: u32,
    namespaces: Mutex<HashMap<String, Bytes>>,
}

impl<K> RecordContext<K> {
    pub fn new(
        record: Arc<dyn Any + Send + Sync>,
        key: K,
        key_group: i32,
        epoch: EpochId,
        priority: u32,
    ) -> Self {
        Self {
            record,
            key,
            key_group,
            epoch,
            priority,
            namespaces: Mutex::default(),
        }
    }

    pub fn set_namespace(&self, state_id: &str, namespace: Bytes) {
        self.namespaces.lock().insert(state_id.into(), namespace);
    }

    pub fn namespace(&self, state_id: &str) -> Option<Bytes> {
        self.namespaces.lock().get(state_id).cloned()
    }
}

pub struct StateRequest<K, N = Bytes, I = Bytes, O = Option<Bytes>> {
    pub state_id: Option<String>,
    pub request_type: StateRequestType,
    pub sync: bool,
    pub payload: Option<I>,
    pub context: Arc<RecordContext<K>>,
    pub namespace: Option<N>,
    pub completion: oneshot::Sender<Result<O>>,
}

impl<K> StateRequest<K> {
    pub fn new(
        context: Arc<RecordContext<K>>,
        state_id: Option<String>,
        request_type: StateRequestType,
        payload: Option<Bytes>,
    ) -> (Self, StateFuture<Option<Bytes>>) {
        let (completion, rx) = oneshot::channel();
        let namespace = state_id.as_deref().and_then(|id| context.namespace(id));
        let request = Self {
            state_id,
            request_type,
            sync: false,
            payload,
            context,
            namespace,
            completion,
        };
        let response = Box::pin(async move {
            rx.await
                .map_err(|_| RhError::new(ErrorCode::Cancelled, "state request dropped"))?
        });
        (request, response)
    }
}

pub trait StateRequestContainer<K>: Send {
    fn offer(&mut self, request: StateRequest<K>) -> Result<()>;
    fn is_empty(&self) -> bool;
}

pub trait StateExecutor<K>: Send + Sync {
    type Container: StateRequestContainer<K>;
    fn create_state_request_container(&self) -> Self::Container;
    fn execute_batch_requests(&self, batch: Self::Container) -> StateFuture<()>;
    fn execute_request_sync(&self, request: StateRequest<K>) -> Result<()>;
    fn fully_loaded(&self) -> bool;
    fn shutdown(&self) -> Result<()>;
}

pub trait StateRequestHandler<K>: Send + Sync {
    fn handle_request(&self, request: StateRequest<K>) -> Result<()>;
    fn handle_request_sync(&self, request: StateRequest<K>) -> Result<()>;
    fn set_current_namespace_for_state(&self, state_id: &str, namespace: Bytes) -> Result<()>;
}

pub struct StateRequestBuffer<K> {
    active: VecDeque<StateRequest<K>>,
    blocked: HashMap<K, VecDeque<StateRequest<K>>>,
}

impl<K> Default for StateRequestBuffer<K> {
    fn default() -> Self {
        Self {
            active: VecDeque::new(),
            blocked: HashMap::new(),
        }
    }
}

impl<K: Clone + Eq + Hash> StateRequestBuffer<K> {
    pub fn active_queue_size(&self) -> usize {
        self.active.len()
    }
    pub fn blocking_queue_size(&self) -> usize {
        self.blocked.values().map(VecDeque::len).sum()
    }
    pub fn enqueue_to_active(&mut self, request: StateRequest<K>) {
        self.active.push_back(request);
    }

    pub fn enqueue_to_blocking(&mut self, request: StateRequest<K>) {
        let queue = self.blocked.entry(request.context.key.clone()).or_default();
        if request.context.priority == 0 {
            queue.push_back(request);
            return;
        }
        let index = queue
            .iter()
            .position(|r| r.context.priority < request.context.priority)
            .unwrap_or(queue.len());
        queue.insert(index, request);
    }

    pub fn unblock_one_by_key(&mut self, key: &K) -> Option<StateRequest<K>> {
        let queue = self.blocked.get_mut(key)?;
        let next = queue.pop_front();
        if queue.is_empty() {
            self.blocked.remove(key);
        }
        next
    }

    /// One record may have submitted several requests before it acquired the
    /// key. They must all make progress before its last callback can release it.
    pub fn unblock_next_record(&mut self, key: &K) -> VecDeque<StateRequest<K>> {
        let Some(queue) = self.blocked.remove(key) else {
            return VecDeque::new();
        };
        if queue.len() <= 1 {
            return queue;
        }
        let owner = queue[0].context.clone();
        let (ready, waiting): (VecDeque<_>, _) = queue
            .into_iter()
            .partition(|request| Arc::ptr_eq(&request.context, &owner));
        if !waiting.is_empty() {
            self.blocked.insert(key.clone(), waiting);
        }
        ready
    }

    pub fn pop_active<C: StateRequestContainer<K>>(
        &mut self,
        limit: usize,
        batch: &mut C,
    ) -> Result<usize> {
        let mut count = 0;
        while count < limit {
            let Some(request) = self.active.pop_front() else {
                break;
            };
            batch.offer(request)?;
            count += 1;
        }
        Ok(count)
    }
}

pub struct KeyAccountingUnit<K>(HashMap<K, Arc<RecordContext<K>>>);

impl<K> Default for KeyAccountingUnit<K> {
    fn default() -> Self {
        Self(HashMap::new())
    }
}

impl<K: Eq + Hash + Clone> KeyAccountingUnit<K> {
    pub fn occupy(&mut self, context: &Arc<RecordContext<K>>) -> bool {
        match self.0.entry(context.key.clone()) {
            Entry::Vacant(entry) => {
                entry.insert(context.clone());
                true
            }
            Entry::Occupied(_) => false,
        }
    }
    pub fn owns(&self, context: &Arc<RecordContext<K>>) -> bool {
        self.0
            .get(&context.key)
            .is_some_and(|owner| Arc::ptr_eq(owner, context))
    }
    pub fn release(&mut self, context: &Arc<RecordContext<K>>) -> Result<()> {
        if !self.owns(context) {
            return Err(RhError::new(ErrorCode::State, "record does not own key"));
        }
        self.0.remove(&context.key);
        Ok(())
    }
    pub fn occupied_count(&self) -> usize {
        self.0.len()
    }
}

/// Closed epochs become observable in FIFO order, even when records finish out of order.
#[derive(Default)]
pub struct EpochManager {
    active: u64,
    next_to_finish: u64,
    in_flight: HashMap<EpochId, usize>,
}

impl EpochManager {
    pub fn on_record(&mut self) -> EpochId {
        let epoch = EpochId(self.active);
        *self.in_flight.entry(epoch).or_default() += 1;
        epoch
    }

    pub fn on_non_record(&mut self) -> EpochId {
        let closed = EpochId(self.active);
        self.active += 1;
        closed
    }

    pub fn complete_one_record(&mut self, epoch: EpochId) -> Result<()> {
        let count = self
            .in_flight
            .get_mut(&epoch)
            .ok_or_else(|| RhError::new(ErrorCode::State, "unknown or already completed epoch"))?;
        *count -= 1;
        if *count == 0 {
            self.in_flight.remove(&epoch);
        }
        Ok(())
    }

    pub fn poll_finished(&mut self) -> Option<EpochId> {
        let next = EpochId(self.next_to_finish);
        if self.next_to_finish == self.active || self.in_flight.contains_key(&next) {
            return None;
        }
        self.next_to_finish += 1;
        Some(next)
    }

    pub fn in_flight(&self) -> usize {
        self.in_flight.values().sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn epochs_cannot_overtake() -> Result<()> {
        let mut epochs = EpochManager::default();
        let first = epochs.on_record();
        epochs.on_non_record();
        let second = epochs.on_record();
        epochs.on_non_record();
        epochs.complete_one_record(second)?;
        assert!(epochs.poll_finished().is_none());
        epochs.complete_one_record(first)?;
        assert_eq!(epochs.poll_finished(), Some(first));
        assert_eq!(epochs.poll_finished(), Some(second));
        assert!(epochs.complete_one_record(first).is_err());
        Ok(())
    }
}
