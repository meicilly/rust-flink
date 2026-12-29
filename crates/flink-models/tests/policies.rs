//! Verify cache and retry policies against calls observed at the provider boundary.

mod common;

use async_trait::async_trait;
use common::{int, signature};
use flink_models::*;
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        mpsc, Arc, Mutex,
    },
    time::{Duration, Instant},
};

fn cached(capacity: usize) -> InferenceConfig {
    InferenceConfig {
        cache: Some(CacheConfig::new(capacity)),
        ..InferenceConfig::default()
    }
}

#[test]
fn cache_hits_bypass_the_provider_and_preserve_changelog_kind() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo());
    let runner = SyncInferenceRunner::new(signature(), function.clone(), cached(2))?;
    let insert = int(3);
    let delete = RowData::with_kind(RowKind::Delete, insert.fields.clone());
    for row in [&insert, &delete] {
        assert_eq!(runner.predict(row)?, *row);
        let before = function.stats();
        assert_eq!(runner.predict(row)?, *row);
        assert_eq!(function.stats(), before);
    }
    assert_eq!(function.stats().single_calls, 2);
    let metrics = runner.metrics();
    assert_eq!(metrics.requests, 4);
    assert_eq!(metrics.attempts, 2);
    assert_eq!(metrics.output_rows, 4);
    assert_eq!(
        metrics.cache,
        CacheStats {
            hits: 2,
            misses: 2,
            entries: 2,
            ..CacheStats::default()
        }
    );
    assert_eq!(metrics.cache.hit_rate(), 0.5);
    Ok(())
}

#[tokio::test]
async fn mixed_hits_and_duplicate_misses_are_scattered_back_in_input_order() -> Result<()> {
    let function = Arc::new(MockPredictFunction::custom(|row| {
        let Some(FieldValue::Int(n)) = row.get(0) else {
            unreachable!()
        };
        Ok(int(n * 10))
    }));
    let runner = AsyncInferenceRunner::new(
        signature(),
        function.clone(),
        InferenceConfig {
            batch_size: 2,
            ..cached(4)
        },
    )?;
    assert_eq!(runner.predict_async(&int(2)).await?, int(20));
    let inputs = [int(1), int(2), int(1), int(3), int(4), int(2)];
    let expected = [int(10), int(20), int(10), int(30), int(40), int(20)];
    assert_eq!(runner.predict_batch_async(&inputs).await?, expected);
    let calls = function.stats();
    assert_eq!(
        calls,
        MockStats {
            single_calls: 1,
            batch_sizes: vec![2, 1]
        }
    );
    assert_eq!(runner.metrics().cache.hits, 2);
    assert_eq!(runner.metrics().cache.misses, 5);
    assert_eq!(runner.predict_batch_async(&inputs).await?, expected);
    assert_eq!(function.stats(), calls);
    assert_eq!(runner.metrics().cache.hits, 8);
    assert_eq!(runner.metrics().cache.entries, 4);
    Ok(())
}

#[test]
fn capacity_eviction_honors_recency_only_for_lru() -> Result<()> {
    for (policy, survivor, victim) in [(CachePolicy::Lru, 1, 2), (CachePolicy::Fifo, 2, 1)] {
        let function = Arc::new(MockPredictFunction::echo());
        let config = InferenceConfig {
            cache: Some(CacheConfig {
                policy,
                ..CacheConfig::new(2)
            }),
            ..InferenceConfig::default()
        };
        let runner = SyncInferenceRunner::new(signature(), function.clone(), config)?;
        for value in [1, 2, 1, 3, survivor] {
            assert_eq!(runner.predict(&int(value))?, int(value));
        }
        assert_eq!(function.stats().calls(), 3);
        assert_eq!(runner.metrics().cache.evictions, 1);
        assert_eq!(runner.predict(&int(victim))?, int(victim));
        assert_eq!(function.stats().calls(), 4);
        assert_eq!(runner.metrics().cache.evictions, 2);
        assert_eq!(runner.metrics().cache.entries, 2);
    }
    Ok(())
}

#[test]
fn expired_entry_is_recomputed_without_counting_a_capacity_eviction() -> Result<()> {
    let ttl = Duration::from_millis(10);
    let function = Arc::new(MockPredictFunction::echo());
    let config = InferenceConfig {
        cache: Some(CacheConfig {
            ttl: Some(ttl),
            ..CacheConfig::new(1)
        }),
        ..InferenceConfig::default()
    };
    let runner = SyncInferenceRunner::new(signature(), function.clone(), config)?;
    runner.predict(&int(1))?;
    std::thread::sleep(ttl);
    assert_eq!(runner.metrics().cache.expirations, 1);
    runner.predict(&int(1))?;
    assert_eq!(function.stats().calls(), 2);
    let cache = runner.metrics().cache;
    assert_eq!((cache.hits, cache.misses, cache.evictions), (0, 2, 0));
    Ok(())
}

#[test]
fn transient_batch_failure_retries_only_its_chunk_and_caches_success() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo().with_failures(2, ErrorCode::Network));
    let config = InferenceConfig {
        batch_size: 2,
        retry: RetryPolicy::new(2, Duration::from_millis(1)),
        ..cached(3)
    };
    let runner = SyncInferenceRunner::new(signature(), function.clone(), config)?;
    let inputs = [int(1), int(2), int(3)];
    let started = Instant::now();
    assert_eq!(runner.predict_batch(&inputs)?, inputs);
    assert!(started.elapsed() >= Duration::from_millis(2));
    assert_eq!(runner.predict_batch(&inputs)?, inputs);
    assert_eq!(function.stats().batch_sizes, [2, 2, 2, 1]);
    let metrics = runner.metrics();
    assert_eq!(
        (metrics.batches, metrics.attempts, metrics.retries),
        (2, 4, 2)
    );
    assert_eq!((metrics.failures, metrics.cache.hits), (0, 3));
    Ok(())
}

#[tokio::test]
async fn async_retry_uses_configured_error_categories_and_backoff() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo().with_failures(1, ErrorCode::State));
    let backoff = Duration::from_millis(5);
    let config = InferenceConfig {
        retry: RetryPolicy {
            retryable_codes: vec![ErrorCode::State],
            ..RetryPolicy::new(1, backoff)
        },
        ..InferenceConfig::default()
    };
    let runner = AsyncInferenceRunner::new(signature(), function.clone(), config)?;
    let start = Instant::now();
    assert_eq!(runner.predict_async(&int(5)).await?, int(5));
    assert!(start.elapsed() >= backoff);
    assert_eq!(function.stats().single_calls, 2);
    assert_eq!(runner.metrics().retries, 1);
    assert_eq!(runner.metrics().failures, 0);
    Ok(())
}

#[tokio::test]
async fn exhausted_budget_propagates_the_final_error_and_does_not_cache_it() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo().with_failures(3, ErrorCode::Backpressure));
    let config = InferenceConfig {
        retry: RetryPolicy::new(2, Duration::ZERO),
        ..cached(1)
    };
    let runner = AsyncInferenceRunner::new(signature(), function.clone(), config)?;
    let error = runner.predict_async(&int(7)).await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::Backpressure);
    assert!(error.message.ends_with("call 3"));
    assert_eq!(function.stats().calls(), 3);
    let metrics = runner.metrics();
    assert_eq!(
        (metrics.retries, metrics.failures, metrics.timeouts),
        (2, 1, 0)
    );
    assert_eq!((metrics.output_rows, metrics.cache.entries), (0, 0));
    assert_eq!(runner.predict_async(&int(7)).await?, int(7));
    assert_eq!(function.stats().calls(), 4);
    Ok(())
}

#[tokio::test]
async fn permanent_errors_fail_on_the_first_attempt_in_both_modes() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo().with_failures(10, ErrorCode::Config));
    let config = InferenceConfig {
        retry: RetryPolicy::new(5, Duration::ZERO),
        ..InferenceConfig::default()
    };
    let sync = SyncInferenceRunner::new(signature(), function.clone(), config.clone())?;
    let asynchronous = AsyncInferenceRunner::new(signature(), function.clone(), config)?;
    assert_eq!(sync.predict(&int(1)).unwrap_err().code(), ErrorCode::Config);
    assert_eq!(
        asynchronous
            .predict_async(&int(1))
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Config
    );
    assert_eq!(function.stats().calls(), 2);
    assert_eq!(sync.metrics().retries, 0);
    assert_eq!(sync.metrics().failures, 1);
    assert_eq!(sync.metrics(), asynchronous.metrics());
    Ok(())
}

#[tokio::test]
async fn tokio_timeout_cancels_the_delayed_batch_and_counts_each_attempt() -> Result<()> {
    let completed = Arc::new(AtomicUsize::new(0));
    let function = Arc::new(
        MockPredictFunction::custom({
            let completed = completed.clone();
            move |row| {
                completed.fetch_add(1, Ordering::SeqCst);
                Ok(row.clone())
            }
        })
        .with_delay(Duration::from_secs(10)),
    );
    let config = InferenceConfig {
        timeout: Some(Duration::from_millis(5)),
        retry: RetryPolicy::new(1, Duration::ZERO),
        ..cached(2)
    };
    let runner = AsyncInferenceRunner::new(signature(), function.clone(), config)?;
    let inputs = [int(1), int(2)];
    let error = tokio::time::timeout(Duration::from_secs(3), runner.predict_batch_async(&inputs))
        .await
        .expect("timeout was not enforced")
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Network);
    assert!(error.message.contains("timed out"));
    assert_eq!(function.stats().batch_sizes, [2, 2]);
    assert_eq!(completed.load(Ordering::SeqCst), 0);
    let metrics = runner.metrics();
    assert_eq!(
        (metrics.timeouts, metrics.retries, metrics.failures),
        (2, 1, 1)
    );
    assert_eq!(metrics.cache.entries, 0);
    Ok(())
}

struct PendingOnce(AtomicUsize);

#[async_trait]
impl AsyncPredictFunction for PendingOnce {
    async fn predict_async(&self, input: &RowData) -> Result<RowData> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            std::future::pending::<()>().await;
        }
        Ok(input.clone())
    }
}

#[tokio::test]
async fn a_timeout_can_recover_with_a_fresh_deadline() -> Result<()> {
    let runner = AsyncInferenceRunner::new(
        signature(),
        Arc::new(PendingOnce(AtomicUsize::new(0))),
        InferenceConfig {
            timeout: Some(Duration::from_millis(5)),
            retry: RetryPolicy::new(1, Duration::ZERO),
            ..cached(1)
        },
    )?;
    assert_eq!(runner.predict_async(&int(1)).await?, int(1));
    assert_eq!(runner.predict_async(&int(1)).await?, int(1));
    let metrics = runner.metrics();
    assert_eq!(
        (metrics.attempts, metrics.retries, metrics.timeouts),
        (2, 1, 1)
    );
    assert_eq!((metrics.failures, metrics.cache.hits), (0, 1));
    Ok(())
}

#[test]
fn blocking_timeout_returns_before_worker_release_and_ignores_late_reply() -> Result<()> {
    let (release, wait) = mpsc::channel();
    let (done, finished) = mpsc::channel();
    let wait = Mutex::new(wait);
    let function = Arc::new(MockPredictFunction::custom(move |row| {
        wait.lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .unwrap();
        done.send(()).unwrap();
        Ok(row.clone())
    }));
    let runner = SyncInferenceRunner::new(
        signature(),
        function.clone(),
        InferenceConfig {
            timeout: Some(Duration::from_millis(10)),
            ..cached(1)
        },
    )?;
    let error = runner.predict(&int(1)).unwrap_err();
    assert_eq!(error.code(), ErrorCode::Network);
    assert!(error.message.contains("timed out"));
    release.send(()).unwrap();
    finished.recv_timeout(Duration::from_secs(5)).unwrap();
    assert_eq!(function.stats().single_calls, 1);
    let metrics = runner.metrics();
    assert_eq!(
        (metrics.timeouts, metrics.failures, metrics.retries),
        (1, 1, 0)
    );
    assert_eq!(metrics.cache.entries, 0);
    Ok(())
}
