use super::{keyed::Sum, watermark};
use crate::{
    AsyncExecutionController, AsyncTaskController, MailboxProcessor, OneInputStreamTask,
    StreamTask, TaskInput, DEFAULT_INPUT, DEFAULT_PRIORITY,
};
use bytes::Bytes;
use flink_core::{OperatorID, StateFuture};
use flink_state::{
    StateExecutor, StateRequest, StateRequestContainer, StateRequestHandler,
    StateRequestType::{SyncPoint, ValueGet, ValueUpdate},
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    num::NonZeroUsize,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    thread,
};

struct Batch(Vec<StateRequest<i32>>);
impl StateRequestContainer<i32> for Batch {
    fn offer(&mut self, request: StateRequest<i32>) -> Result<()> {
        self.0.push(request);
        Ok(())
    }
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

// A single value state per key. Requests still go through the controller's
// actual batching, response futures, worker and task-thread mailbox.
#[derive(Clone, Default)]
struct Values {
    data: Arc<Mutex<HashMap<i32, Bytes>>>,
    stopped: Arc<AtomicBool>,
}

impl StateExecutor<i32> for Values {
    type Container = Batch;
    fn create_state_request_container(&self) -> Batch {
        Batch(Vec::new())
    }
    fn execute_batch_requests(&self, batch: Batch) -> StateFuture<()> {
        let executor = self.clone();
        Box::pin(async move {
            for request in batch.0 {
                executor.execute_request_sync(request)?;
            }
            Ok(())
        })
    }
    fn execute_request_sync(&self, request: StateRequest<i32>) -> Result<()> {
        let key = request.context.key;
        let value = match request.request_type {
            ValueGet => self.data.lock().get(&key).cloned(),
            ValueUpdate => self.data.lock().insert(key, request.payload.unwrap()),
            _ => unreachable!(),
        };
        request.completion.send(Ok(value)).unwrap();
        Ok(())
    }
    fn fully_loaded(&self) -> bool {
        false
    }
    fn shutdown(&self) -> Result<()> {
        self.stopped.store(true, Ordering::SeqCst);
        Ok(())
    }
}

fn controller(
    values: &Values,
    batch_size: usize,
) -> Result<Arc<AsyncExecutionController<i32, Values>>> {
    Ok(Arc::new(AsyncExecutionController::new(
        values.clone(),
        16,
        NonZeroUsize::new(batch_size).unwrap(),
    )?))
}

#[tokio::test]
async fn a_busy_key_queues_the_whole_next_record_without_blocking_other_keys() -> Result<()> {
    let values = Values::default();
    let c = controller(&values, 2)?;
    let first = c.build_context(Arc::new("first"), 1, 0)?;
    let waiting = c.build_context(Arc::new("waiting"), 1, 0)?;
    let other = c.build_context(Arc::new("other"), 2, 0)?;
    assert_eq!(c.in_flight_record_count(), 3);
    assert!(c
        .set_current_namespace_for_state("sum", Bytes::new())
        .is_err());
    c.set_current_context(Some(first.clone()));
    c.set_current_namespace_for_state("sum", Bytes::from_static(b"window"))?;
    let (write, written) = StateRequest::new(
        first.clone(),
        Some("sum".into()),
        ValueUpdate,
        Some(Bytes::from_static(b"first")),
    );
    assert_eq!(write.namespace, Some(Bytes::from_static(b"window")));
    c.handle_request(write)?;
    let (read, result) = StateRequest::new(waiting.clone(), None, ValueGet, None);
    c.handle_request(read)?;
    let (replace, replaced) = StateRequest::new(
        waiting.clone(),
        None,
        ValueUpdate,
        Some(Bytes::from_static(b"second")),
    );
    c.handle_request(replace)?;
    assert!(c.trigger_if_needed(false)?.is_none());
    let (independent, ready) = StateRequest::new(
        other.clone(),
        None,
        ValueUpdate,
        Some(Bytes::from_static(b"other")),
    );
    c.handle_request(independent)?;
    c.trigger_if_needed(false)?.unwrap().await?;
    assert_eq!(written.await?, None);
    assert_eq!(ready.await?, None);
    assert_eq!(values.data.lock()[&1], "first");
    assert_eq!(values.data.lock()[&2], "other");
    assert!(c.trigger_if_needed(true)?.is_none());
    c.dispose_context(&other)?;
    assert!(Arc::ptr_eq(&c.current_context().unwrap(), &first));
    c.dispose_context(&first)?;
    assert!(c.current_context().is_none());
    assert_eq!(c.in_flight_record_count(), 1);
    c.trigger_if_needed(false)?.unwrap().await?;
    assert_eq!(result.await?, Some(Bytes::from_static(b"first")));
    assert_eq!(replaced.await?, Some(Bytes::from_static(b"first")));
    assert_eq!(values.data.lock()[&1], "second");
    c.dispose_context(&waiting)?;
    assert_eq!(c.in_flight_record_count(), 0);
    Ok(())
}

#[tokio::test]
async fn closed_epochs_retire_in_order_even_when_later_records_finish_first() -> Result<()> {
    let c = controller(&Values::default(), 2)?;
    let older = c.build_context(Arc::new(()), 1, 0)?;
    let first = c.process_non_record();
    let newer = c.build_context(Arc::new(()), 2, 0)?;
    let second = c.process_non_record();
    let empty = c.process_non_record();
    assert_eq!(older.epoch, first);
    assert_eq!(newer.epoch, second);
    assert_ne!(first, second);
    for context in [&older, &newer] {
        let (request, ready) = StateRequest::new(context.clone(), None, SyncPoint, None);
        c.handle_request(request)?;
        assert_eq!(ready.await?, None);
    }
    c.dispose_context(&newer)?;
    assert_eq!(c.poll_finished_epoch(), None);
    c.dispose_context(&older)?;
    assert_eq!(c.poll_finished_epoch(), Some(first));
    assert_eq!(c.poll_finished_epoch(), Some(second));
    assert_eq!(c.poll_finished_epoch(), Some(empty));
    assert_eq!(c.poll_finished_epoch(), None);
    Ok(())
}

#[test]
fn epoch_drains_nested_mailbox_callbacks_before_key_transfer_and_timer_completion() -> Result<()> {
    let mailbox = MailboxProcessor::new();
    let c = controller(&Values::default(), 8)?;
    let driver = c.bind_mailbox(mailbox.executor(DEFAULT_PRIORITY))?;
    let owner = thread::current().id();
    let log = Arc::new(Mutex::new(Vec::new()));
    let first = c.build_context(Arc::new("first"), 1, 0)?;
    let next = c.build_context(Arc::new("next"), 1, 0)?;
    let events = log.clone();
    driver.submit_request(first.clone(), None, ValueGet, None, move |driver, value| {
        assert_eq!(thread::current().id(), owner);
        assert_eq!(value, None);
        let current = driver.current_context().unwrap();
        assert_eq!(current.record.downcast_ref::<&str>(), Some(&"first"));
        events.lock().push("read");
        driver.submit_request(
            current,
            None,
            ValueUpdate,
            Some(Bytes::from_static(b"nested")),
            move |driver, _| {
                assert_eq!(thread::current().id(), owner);
                assert_eq!(
                    driver
                        .current_context()
                        .unwrap()
                        .record
                        .downcast_ref::<&str>(),
                    Some(&"first")
                );
                events.lock().push("write");
                Ok(())
            },
        )
    })?;
    let events = log.clone();
    driver.submit_request(next.clone(), None, ValueGet, None, move |driver, value| {
        assert!(Arc::ptr_eq(&driver.current_context().unwrap(), &next));
        assert_eq!(value, Some(Bytes::from_static(b"nested")));
        events.lock().push("next record");
        Ok(())
    })?;
    assert_eq!(c.in_flight_record_count(), 2);
    assert!(log.lock().is_empty());
    let epoch = driver.process_epoch(
        || {
            assert!(c.current_context().is_none());
            assert_eq!(c.in_flight_record_count(), 0);
            log.lock().push("trigger");
            let context = c.build_context(Arc::new("timer"), 1, 0)?;
            assert_ne!(context.epoch, first.epoch);
            let events = log.clone();
            driver.submit_request(context, None, ValueGet, None, move |_, value| {
                assert_eq!(value, Some(Bytes::from_static(b"nested")));
                events.lock().push("timer callback");
                Ok(())
            })
        },
        || {
            assert_eq!(c.in_flight_record_count(), 0);
            log.lock().push("finish");
            Ok(())
        },
    )?;
    assert_eq!(epoch, first.epoch);
    assert_eq!(
        *log.lock(),
        [
            "read",
            "write",
            "next record",
            "trigger",
            "timer callback",
            "finish"
        ]
    );
    assert!(c.current_context().is_none());
    assert_eq!(c.poll_finished_epoch(), None);
    assert!(!mailbox.try_yield()?);
    driver.barrier()?;
    driver.shutdown()
}

#[test]
fn task_watermark_propagates_callback_error_and_shuts_down_executor() -> Result<()> {
    let values = Values::default();
    let c = controller(&values, 8)?;
    let mut task = OneInputStreamTask::new(Sum::default().operator(OperatorID::new())?);
    let driver = c.bind_mailbox(task.mailbox_processor().executor(DEFAULT_PRIORITY))?;
    let context = c.build_context(Arc::new(()), 1, 0)?;
    driver.submit_request(context, None, ValueGet, None, |_, _| {
        Err(RhError::new(ErrorCode::State, "callback failed"))
    })?;
    task.set_async_state_controller(driver);
    task.enqueue_input(TaskInput::Element(DEFAULT_INPUT, watermark(10)));
    let error = task.invoke().unwrap_err();
    assert_eq!(error.code, ErrorCode::State);
    assert_eq!(error.message, "callback failed");
    assert!(task.output.is_empty());
    assert_eq!(c.in_flight_record_count(), 0);
    assert!(c.current_context().is_none());
    assert!(values.stopped.load(Ordering::SeqCst));
    Ok(())
}
