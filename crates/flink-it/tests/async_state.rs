use bytes::Bytes;
use flink_core::StateFuture;
use flink_state::{StateRequest, StateRequestHandler, StateRequestType};
use flink_state_forst::{ForStDatabase, ForStStateExecutor, ForStStateRequestClassifier};
use flink_streaming_runtime::AsyncExecutionController;
use rh_common_error::Result;
use std::{num::NonZeroUsize, sync::Arc};

struct EchoDatabase;

impl ForStDatabase<i32> for EchoDatabase {
    fn execute(&self, batch: ForStStateRequestClassifier<i32>) -> StateFuture<()> {
        Box::pin(async move {
            for request in batch.gets {
                assert_eq!(request.request_type, StateRequestType::ValueGet);
                let _ = request.completion.send(Ok(request.namespace));
            }
            for request in batch.puts {
                assert_eq!(request.request_type, StateRequestType::ValueUpdate);
                let _ = request.completion.send(Ok(request.payload));
            }
            for request in batch.iterators {
                assert_eq!(request.request_type, StateRequestType::MapIter);
                let _ = request.completion.send(Ok(None));
            }
            Ok(())
        })
    }
    fn execute_sync(&self, request: StateRequest<i32>) -> Result<()> {
        let _ = request.completion.send(Ok(request.payload));
        Ok(())
    }
    fn fully_loaded(&self) -> bool {
        false
    }
    fn shutdown(&self) -> Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn forst_batch_preserves_record_namespace_key_order_and_epochs() -> Result<()> {
    use StateRequestType::*;
    let executor = ForStStateExecutor {
        database: Arc::new(EchoDatabase),
    };
    let aec = AsyncExecutionController::new(executor, 128, NonZeroUsize::new(2).unwrap())?;
    let first = aec.build_context(Arc::new("first"), 42, 0)?;
    assert_eq!(first.key_group, 29);
    let later = aec.build_context(Arc::new("later"), 42, 0)?;
    let urgent = aec.build_context(Arc::new("urgent"), 42, 1)?;
    let independent = aec.build_context(Arc::new("independent"), 1, 0)?;
    let epoch = aec.process_non_record();
    aec.set_current_context(Some(first.clone()));
    aec.set_current_namespace_for_state("value", Bytes::from_static(b"before"))?;
    let (get, get_result) = StateRequest::new(first.clone(), Some("value".into()), ValueGet, None);
    aec.set_current_namespace_for_state("value", Bytes::from_static(b"after"))?;
    aec.handle_request(get)?;
    let (put, put_result) = StateRequest::new(
        later.clone(),
        Some("value".into()),
        ValueUpdate,
        Some(Bytes::from_static(b"x")),
    );
    aec.handle_request(put)?;
    let (sync, sync_result) = StateRequest::new(urgent.clone(), None, SyncPoint, None);
    aec.handle_request(sync)?;
    assert!(aec.trigger_if_needed(false)?.is_none());
    let (iter, iter_result) =
        StateRequest::new(independent.clone(), Some("map".into()), MapIter, None);
    aec.handle_request(iter)?;
    aec.trigger_if_needed(false)?.unwrap().await?;
    assert_eq!(get_result.await?, Some(Bytes::from_static(b"before")));
    assert_eq!(iter_result.await?, None);
    aec.dispose_context(&independent)?;
    aec.dispose_context(&first)?;
    assert!(aec.trigger_if_needed(true)?.is_none());
    assert_eq!(sync_result.await?, None);
    aec.dispose_context(&urgent)?;
    aec.trigger_if_needed(true)?.unwrap().await?;
    assert_eq!(put_result.await?, Some(Bytes::from_static(b"x")));
    assert!(aec.poll_finished_epoch().is_none());
    aec.dispose_context(&later)?;
    assert_eq!(aec.in_flight_record_count(), 0);
    assert_eq!(aec.poll_finished_epoch(), Some(epoch));
    Ok(())
}

#[tokio::test]
async fn releasing_a_key_unblocks_every_request_of_the_next_record() -> Result<()> {
    let executor = ForStStateExecutor {
        database: Arc::new(EchoDatabase),
    };
    let aec = AsyncExecutionController::new(executor, 128, NonZeroUsize::new(2).unwrap())?;
    let first = aec.build_context(Arc::new(0), 1, 0)?;
    let next = aec.build_context(Arc::new(1), 1, 0)?;
    let (sync, acquired) =
        StateRequest::new(first.clone(), None, StateRequestType::SyncPoint, None);
    aec.handle_request(sync)?;
    acquired.await?;
    let mut replies = Vec::new();
    for value in [b"a", b"b"] {
        let (request, result) = StateRequest::new(
            next.clone(),
            Some("s".into()),
            StateRequestType::ValueUpdate,
            Some(Bytes::from_static(value)),
        );
        aec.handle_request(request)?;
        replies.push(result);
    }
    assert!(aec.trigger_if_needed(true)?.is_none());
    aec.dispose_context(&first)?;
    aec.trigger_if_needed(false)?
        .expect("both writes should be ready")
        .await?;
    for (future, value) in replies.into_iter().zip([b"a", b"b"]) {
        assert_eq!(future.await?, Some(Bytes::from_static(value)));
    }
    aec.dispose_context(&next)?;
    assert_eq!(aec.in_flight_record_count(), 0);
    Ok(())
}
