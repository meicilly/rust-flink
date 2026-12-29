//! Catalog-to-provider execution and row contract checks through the public API.

mod common;

use async_trait::async_trait;
use common::{int, signature};
use flink_models::*;
use std::sync::Arc;
use tokio::sync::{mpsc, oneshot};

fn model(name: &str, provider: &str, output: LogicalType) -> Result<CatalogModel> {
    let descriptor = ModelDescriptor::builder()
        .provider(provider)
        .input_schema(signature().input_schema().clone())
        .output_schema(Schema::new(vec![Column::new("y", output).not_null()]))
        .option("revision", "1")
        .comment("local test")
        .build()?;
    CatalogModel::new(ObjectIdentifier::new("main", "ml", name), descriptor)
}

#[tokio::test]
async fn catalog_routes_sync_and_async_predictions_to_the_named_provider() -> Result<()> {
    let echo = Arc::new(MockModelProvider::new("echo", MockPredictFunction::echo()));
    let scoring = Arc::new(MockModelProvider::new(
        "score",
        MockPredictFunction::linear(vec![2.0], 3.0),
    ));
    let mut providers = ModelProviderRegistry::new();
    providers.register(echo.clone())?;
    providers.register(scoring.clone())?;
    let mut catalog = ModelCatalog::new();
    catalog.register(model("first", "echo", LogicalType::Int)?)?;
    catalog.register(model("second", "score", LogicalType::Double)?)?;
    let first = catalog.lookup(&ObjectIdentifier::new("main", "ml", "first"))?;
    let second = catalog.lookup(&ObjectIdentifier::new("main", "ml", "second"))?;
    let sync = providers.sync_runner(first, InferenceConfig::default())?;
    let asynchronous = providers.async_runner(second, InferenceConfig::default())?;
    let batch = [int(1), int(2)];
    let score = |v| RowData::insert(vec![FieldValue::Double(v)]);
    assert_eq!(sync.predict(&int(2))?, int(2));
    assert_eq!(sync.predict_batch(&batch)?, batch);
    assert_eq!(asynchronous.predict_async(&int(2)).await?, score(7.0));
    assert_eq!(
        asynchronous.predict_batch_async(&batch).await?,
        [score(5.0), score(7.0)]
    );
    assert_eq!(
        echo.stats(),
        MockStats {
            single_calls: 1,
            batch_sizes: vec![2]
        }
    );
    assert_eq!(scoring.stats(), echo.stats());
    assert_eq!(
        providers
            .create_predict_function(second)?
            .predict(&int(0))?,
        score(3.0)
    );
    assert_eq!(
        providers
            .create_async_predict_function(first)?
            .predict_async(&int(3))
            .await?,
        int(3)
    );
    Ok(())
}

#[test]
fn registry_rejects_blank_duplicate_and_unknown_providers() -> Result<()> {
    let mut providers = ModelProviderRegistry::new();
    let provider = |name: &str| Arc::new(MockModelProvider::new(name, MockPredictFunction::echo()));
    assert!(providers.register(provider(" ")).is_err());
    let original = provider("local");
    providers.register(original.clone())?;
    assert!(providers.register(provider("local")).is_err());
    let known = model("m", "local", LogicalType::Int)?;
    providers
        .create_predict_function(&known)?
        .predict(&int(1))?;
    assert_eq!(original.stats().calls(), 1);
    let unknown = model("m", "missing", LogicalType::Int)?;
    let Err(error) = providers.create_predict_function(&unknown) else {
        panic!("unknown provider resolved")
    };
    assert_eq!(error.code(), ErrorCode::Config);
    assert!(error.message.contains("missing"));
    assert!(providers.create_async_predict_function(&unknown).is_err());
    Ok(())
}

struct Increment;

impl PredictFunction for Increment {
    fn predict(&self, input: &RowData) -> Result<RowData> {
        let Some(FieldValue::Int(value)) = input.get(0) else {
            return Err(RhError::new(ErrorCode::Config, "expected integer"));
        };
        Ok(int(value + 1))
    }
}

#[async_trait]
impl AsyncPredictFunction for Increment {
    async fn predict_async(&self, input: &RowData) -> Result<RowData> {
        self.predict(input)
    }
}

#[tokio::test]
async fn single_row_implementations_have_ordered_batch_fallbacks() -> Result<()> {
    let inputs = [int(3), int(0), int(3)];
    let expected = [int(4), int(1), int(4)];
    assert_eq!(Increment.predict_batch(&inputs)?, expected);
    assert_eq!(Increment.predict_batch_async(&inputs).await?, expected);
    let invalid = [int(3), RowData::insert(vec![])];
    assert!(Increment.predict_batch(&invalid).is_err());
    assert!(Increment.predict_batch_async(&invalid).await.is_err());
    Ok(())
}

#[tokio::test]
async fn both_modes_split_batches_preserve_duplicates_and_skip_empty_calls() -> Result<()> {
    let config = InferenceConfig {
        batch_size: 2,
        ..InferenceConfig::default()
    };
    let function = Arc::new(MockPredictFunction::echo());
    let sync = SyncInferenceRunner::new(signature(), function.clone(), config.clone())?;
    let asynchronous = AsyncInferenceRunner::new(signature(), function.clone(), config)?;
    let rows = [int(3), int(2), int(2), int(0), int(1)];
    assert!(sync.predict_batch(&[])?.is_empty());
    assert!(asynchronous.predict_batch_async(&[]).await?.is_empty());
    assert_eq!(function.stats().calls(), 0);
    assert_eq!(sync.predict_batch(&rows)?, rows);
    assert_eq!(function.stats().batch_sizes, [2, 2, 1]);
    assert_eq!(asynchronous.predict_batch_async(&rows).await?, rows);
    assert_eq!(function.stats().batch_sizes, [2, 2, 1, 2, 2, 1]);
    assert_eq!(
        sync.metrics(),
        InferenceMetrics {
            requests: 2,
            input_rows: 5,
            output_rows: 5,
            batches: 3,
            attempts: 3,
            ..InferenceMetrics::default()
        }
    );
    assert_eq!(asynchronous.metrics(), sync.metrics());
    Ok(())
}

#[test]
fn invalid_final_input_stops_the_request_before_any_lookup_or_provider_call() -> Result<()> {
    let function = Arc::new(MockPredictFunction::echo());
    let runner = SyncInferenceRunner::new(
        signature(),
        function.clone(),
        InferenceConfig {
            batch_size: 1,
            cache: Some(CacheConfig::new(2)),
            ..InferenceConfig::default()
        },
    )?;
    runner.predict(&int(1))?;
    let before = runner.metrics();
    let invalid = RowData::insert(vec![FieldValue::Null]);
    let error = runner
        .predict_batch(&[int(1), int(2), invalid])
        .unwrap_err();
    assert!(error.message.contains("input"));
    assert_eq!(function.stats().calls(), 1);
    assert_eq!(runner.metrics().cache, before.cache);
    assert_eq!(runner.metrics().failures, 1);
    Ok(())
}

#[tokio::test]
async fn invalid_output_never_retries_or_partially_populates_the_cache() -> Result<()> {
    let function = Arc::new(MockPredictFunction::custom(|row| {
        if row == &int(2) {
            Ok(RowData::insert(vec![FieldValue::BigInt(2)]))
        } else {
            Ok(row.clone())
        }
    }));
    let runner = AsyncInferenceRunner::new(
        signature(),
        function.clone(),
        InferenceConfig {
            batch_size: 1,
            retry: RetryPolicy {
                max_retries: 2,
                retryable_codes: vec![ErrorCode::Config],
                ..RetryPolicy::default()
            },
            cache: Some(CacheConfig::new(2)),
            ..InferenceConfig::default()
        },
    )?;
    let error = runner
        .predict_batch_async(&[int(1), int(2)])
        .await
        .unwrap_err();
    assert!(error.message.contains("output"));
    assert_eq!(runner.metrics().retries, 0);
    assert_eq!(runner.metrics().cache.entries, 0);
    assert_eq!(runner.metrics().output_rows, 0);
    assert_eq!(runner.predict_async(&int(1)).await?, int(1));
    assert_eq!(function.stats().calls(), 3);
    Ok(())
}

struct WrongCount(usize);

impl PredictFunction for WrongCount {
    fn predict(&self, row: &RowData) -> Result<RowData> {
        Ok(row.clone())
    }

    fn predict_batch(&self, _: &[RowData]) -> Result<Vec<RowData>> {
        Ok(vec![int(1); self.0])
    }
}

#[test]
fn provider_must_return_exactly_one_output_per_input() -> Result<()> {
    for count in [0, 1, 3] {
        let runner = SyncInferenceRunner::new(
            signature(),
            Arc::new(WrongCount(count)),
            InferenceConfig {
                cache: Some(CacheConfig::new(5)),
                ..InferenceConfig::default()
            },
        )?;
        let error = runner.predict_batch(&[int(1), int(2)]).unwrap_err();
        assert!(error.message.contains("expected 2 rows"));
        assert_eq!(runner.metrics().failures, 1);
        assert_eq!(runner.metrics().cache.entries, 0);
    }
    Ok(())
}

// An external coordinator can complete each prediction independently, without
// relying on sleep durations or on Tokio scheduling a particular task first.
struct Controlled(mpsc::UnboundedSender<(RowData, oneshot::Sender<()>)>);

#[async_trait]
impl AsyncPredictFunction for Controlled {
    async fn predict_async(&self, input: &RowData) -> Result<RowData> {
        let (release, wait) = oneshot::channel();
        self.0.send((input.clone(), release)).unwrap();
        wait.await.unwrap();
        Ok(input.clone())
    }
}

#[tokio::test]
async fn concurrent_chunks_are_bounded_and_reassembled_in_input_order() -> Result<()> {
    let (send, mut started) = mpsc::unbounded_channel();
    let runner = AsyncInferenceRunner::new(
        signature(),
        Arc::new(Controlled(send)),
        InferenceConfig {
            batch_size: 1,
            max_in_flight: 2,
            cache: Some(CacheConfig::new(3)),
            ..InferenceConfig::default()
        },
    )?;
    let inputs = [int(1), int(2), int(3)];
    let task = tokio::spawn({
        let runner = runner.clone();
        let inputs = inputs.clone();
        async move { runner.predict_batch_async(&inputs).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut first = started.recv().await.unwrap();
        let mut second = started.recv().await.unwrap();
        if second.0 == int(1) {
            std::mem::swap(&mut first, &mut second);
        }
        assert_eq!(first.0, int(1));
        assert_eq!(second.0, int(2));
        assert!(started.try_recv().is_err());
        second.1.send(()).unwrap();
        let (last, finish) = started.recv().await.unwrap();
        assert_eq!(last, int(3));
        finish.send(()).unwrap();
        first.1.send(()).unwrap();
        assert_eq!(task.await.unwrap().unwrap(), inputs);
        assert_eq!(runner.predict_batch_async(&inputs).await.unwrap(), inputs);
    })
    .await
    .expect("concurrent prediction stalled");
    assert_eq!(runner.metrics().attempts, 3);
    assert_eq!(runner.metrics().cache.hits, 3);
    Ok(())
}
