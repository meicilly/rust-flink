//! Per-key state coordination with both explicit M0 batching and a mailbox-driven execution path.
use bytes::Bytes;
use flink_core::{JavaHashCode, KeyGroupRangeAssignment, StateFuture};
use flink_state::{
    EpochId, EpochManager, KeyAccountingUnit, RecordContext, StateExecutor, StateRequest,
    StateRequestBuffer, StateRequestHandler, StateRequestType,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{any::Any, hash::Hash, num::NonZeroUsize, sync::Arc};

struct Coordination<K> {
    current: Option<Arc<RecordContext<K>>>,
    keys: KeyAccountingUnit<K>,
    epochs: EpochManager,
    requests: StateRequestBuffer<K>,
}

pub struct AsyncExecutionController<K, E> {
    executor: E,
    max_parallelism: i32,
    batch_size: NonZeroUsize,
    state: Mutex<Coordination<K>>,
}

impl<K, E> AsyncExecutionController<K, E>
where
    K: JavaHashCode + Clone + Eq + Hash + Send + Sync,
    E: StateExecutor<K>,
{
    pub fn new(executor: E, max_parallelism: i32, batch_size: NonZeroUsize) -> Result<Self> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        Ok(Self {
            executor,
            max_parallelism,
            batch_size,
            state: Mutex::new(Coordination {
                current: None,
                keys: KeyAccountingUnit::default(),
                epochs: EpochManager::default(),
                requests: StateRequestBuffer::default(),
            }),
        })
    }

    pub fn build_context(
        &self,
        record: Arc<dyn Any + Send + Sync>,
        key: K,
        priority: u32,
    ) -> Result<Arc<RecordContext<K>>> {
        let group = KeyGroupRangeAssignment::assign_to_key_group(&key, self.max_parallelism)?;
        let epoch = self.state.lock().epochs.on_record();
        Ok(Arc::new(RecordContext::new(
            record, key, group, epoch, priority,
        )))
    }

    pub fn set_current_context(&self, context: Option<Arc<RecordContext<K>>>) {
        self.state.lock().current = context;
    }

    /// Release after the last callback. Only the next waiting record may acquire the key.
    pub fn dispose_context(&self, context: &Arc<RecordContext<K>>) -> Result<()> {
        let mut state = self.state.lock();
        state.keys.release(context)?;
        state.epochs.complete_one_record(context.epoch)?;
        if state
            .current
            .as_ref()
            .is_some_and(|c| Arc::ptr_eq(c, context))
        {
            state.current = None;
        }
        let next = state.requests.unblock_next_record(&context.key);
        if let Some(request) = next.front() {
            // Transfer ownership under the lock so a concurrent submission cannot overtake.
            state.keys.occupy(&request.context);
        }
        drop(state);
        for request in next {
            self.handle_request(request)?;
        }
        Ok(())
    }

    pub fn trigger_if_needed(&self, force: bool) -> Result<Option<StateFuture<()>>> {
        let limit = self.batch_size.get();
        let mut state = self.state.lock();
        let ready = state.requests.active_queue_size();
        if ready == 0 || (!force && ready < limit) {
            return Ok(None);
        }
        let mut batch = self.executor.create_state_request_container();
        state.requests.pop_active(limit, &mut batch)?;
        drop(state);
        Ok(Some(self.executor.execute_batch_requests(batch)))
    }

    pub fn in_flight_record_count(&self) -> usize {
        self.state.lock().epochs.in_flight()
    }
    pub fn process_non_record(&self) -> EpochId {
        self.state.lock().epochs.on_non_record()
    }
    pub fn poll_finished_epoch(&self) -> Option<EpochId> {
        self.state.lock().epochs.poll_finished()
    }
}

impl<K, E> StateRequestHandler<K> for AsyncExecutionController<K, E>
where
    K: JavaHashCode + Clone + Eq + Hash + Send + Sync,
    E: StateExecutor<K>,
{
    fn handle_request(&self, request: StateRequest<K>) -> Result<()> {
        let mut state = self.state.lock();
        if !state.keys.owns(&request.context) && !state.keys.occupy(&request.context) {
            state.requests.enqueue_to_blocking(request);
        } else if request.request_type == StateRequestType::SyncPoint {
            drop(state);
            let _ = request.completion.send(Ok(None));
        } else if request.sync {
            drop(state);
            return self.executor.execute_request_sync(request);
        } else {
            state.requests.enqueue_to_active(request);
        }
        Ok(())
    }

    fn handle_request_sync(&self, mut request: StateRequest<K>) -> Result<()> {
        request.sync = true;
        self.handle_request(request)
    }

    fn set_current_namespace_for_state(&self, state_id: &str, namespace: Bytes) -> Result<()> {
        let state = self.state.lock();
        let context = state
            .current
            .as_ref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "no current record"))?;
        context.set_namespace(state_id, namespace);
        Ok(())
    }
}

use crate::{worker::AsyncWorker, MailboxExecutor};
use std::{
    collections::HashMap,
    ops::Deref,
    sync::atomic::{AtomicUsize, Ordering},
};

/// A task closes an epoch before passing a watermark or a checkpoint to the operator.
pub trait AsyncTaskController: Send + Sync {
    fn barrier(&self) -> Result<()>;
    fn drain(&self) -> Result<()>;
    fn shutdown(&self) -> Result<()>;
}

/// A single task-thread driver. I/O futures run on the worker, all state
/// callbacks, key transfers and epoch transitions run on the mailbox thread.
pub struct AsyncStateDriver<K, E> {
    controller: Arc<AsyncExecutionController<K, E>>,
    mailbox: Arc<dyn MailboxExecutor>,
    worker: AsyncWorker,
    // The response future holds an Arc until its callback has run. Pointer
    // identity distinguishes multiple records with the same key and epoch.
    callbacks: Mutex<HashMap<usize, usize>>,
    batches: Arc<AtomicUsize>,
}

impl<K, E> Deref for AsyncStateDriver<K, E> {
    type Target = AsyncExecutionController<K, E>;
    fn deref(&self) -> &Self::Target {
        &self.controller
    }
}

impl<K, E> AsyncExecutionController<K, E> {
    pub fn bind_mailbox(
        self: &Arc<Self>,
        mailbox: Arc<dyn MailboxExecutor>,
    ) -> Result<Arc<AsyncStateDriver<K, E>>> {
        Ok(Arc::new(AsyncStateDriver {
            controller: self.clone(),
            mailbox,
            worker: AsyncWorker::new()?,
            callbacks: Mutex::default(),
            batches: Arc::default(),
        }))
    }
    pub fn current_context(&self) -> Option<Arc<RecordContext<K>>> {
        self.state.lock().current.clone()
    }
}

impl<K, E> AsyncStateDriver<K, E>
where
    K: JavaHashCode + Clone + Hash + Eq + Send + Sync + 'static,
    E: StateExecutor<K> + 'static,
{
    /// Enqueue a request and retain its context through the last nested callback.
    pub fn submit_request(
        self: &Arc<Self>,
        context: Arc<RecordContext<K>>,
        state_id: Option<String>,
        request_type: StateRequestType,
        payload: Option<Bytes>,
        callback: impl FnOnce(&Arc<Self>, Option<Bytes>) -> Result<()> + Send + 'static,
    ) -> Result<()> {
        let (request, response) =
            StateRequest::new(context.clone(), state_id, request_type, payload);
        self.handle_request(request)?;
        let id = Arc::as_ptr(&context) as usize;
        *self.callbacks.lock().entry(id).or_default() += 1;
        let driver = Arc::downgrade(self);
        let mailbox = self.mailbox.clone();
        self.worker.spawn(async move {
            let result = response.await;
            let _ = mailbox.execute(Box::new(move || {
                let Some(driver) = driver.upgrade() else {
                    return Ok(());
                };
                let previous = driver.current_context();
                driver.set_current_context(Some(context.clone()));
                let result = result.and_then(|value| callback(&driver, value));
                driver.set_current_context(previous);
                let mut callbacks = driver.callbacks.lock();
                let count = callbacks.get_mut(&id).expect("retained callback");
                *count -= 1;
                if *count == 0 {
                    callbacks.remove(&id);
                    drop(callbacks);
                    driver.dispose_context(&context)?;
                    driver.submit_batches(false)?;
                }
                result
            }));
        });
        self.submit_batches(false)
    }

    fn submit_batches(&self, force: bool) -> Result<()> {
        while force || !self.executor.fully_loaded() {
            let Some(batch) = self.trigger_if_needed(force)? else {
                break;
            };
            let batches = self.batches.clone();
            batches.fetch_add(1, Ordering::SeqCst);
            let mailbox = self.mailbox.clone();
            self.worker.spawn(async move {
                let result = batch.await;
                let _ = mailbox.execute(Box::new(move || {
                    batches.fetch_sub(1, Ordering::SeqCst);
                    result
                }));
            });
        }
        Ok(())
    }

    pub fn drain_inflight_records(&self, target: usize) -> Result<()> {
        while self.in_flight_record_count() > target
            || (target == 0 && self.batches.load(Ordering::SeqCst) != 0)
        {
            if self.mailbox.try_yield()? {
                continue;
            }
            self.submit_batches(true)?;
            if self.callbacks.lock().is_empty() && self.batches.load(Ordering::SeqCst) == 0 {
                return Err(RhError::new(
                    ErrorCode::State,
                    "in-flight record has no managed callback",
                ));
            }
            self.mailbox.yield_mail()?;
        }
        Ok(())
    }

    /// Serial-between-epochs mode. Timer callbacks triggered here can themselves
    /// issue asynchronous requests, which must settle before the final action.
    pub fn process_epoch(
        &self,
        trigger: impl FnOnce() -> Result<()>,
        finish: impl FnOnce() -> Result<()>,
    ) -> Result<EpochId> {
        let closed = self.process_non_record();
        self.drain_inflight_records(0)?;
        let previous = self.current_context();
        self.set_current_context(None);
        let result = trigger()
            .and_then(|_| self.drain_inflight_records(0))
            .and_then(|_| finish());
        self.set_current_context(previous);
        result?;
        while let Some(epoch) = self.poll_finished_epoch() {
            if epoch == closed {
                return Ok(epoch);
            }
        }
        Err(RhError::new(
            ErrorCode::State,
            "epoch completion out of order",
        ))
    }
}

impl<K, E> AsyncTaskController for AsyncStateDriver<K, E>
where
    K: JavaHashCode + Clone + Eq + Hash + Send + Sync + 'static,
    E: StateExecutor<K> + 'static,
{
    fn barrier(&self) -> Result<()> {
        self.process_epoch(|| Ok(()), || Ok(())).map(|_| ())
    }
    fn drain(&self) -> Result<()> {
        self.drain_inflight_records(0)
    }
    fn shutdown(&self) -> Result<()> {
        self.executor.shutdown()
    }
}
