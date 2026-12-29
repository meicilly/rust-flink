//! Shared validation, batching and accounting for blocking and Tokio inference.

use crate::{
    cache::{Cache, Lookup},
    invalid, AsyncPredictFunction, CacheStats, ErrorCode, InferenceConfig, ModelSchema,
    PredictFunction, Result, RhError, RowData,
};
use async_trait::async_trait;
use parking_lot::Mutex;
use std::{
    slice,
    sync::{mpsc, Arc},
    thread,
    time::{Duration, Instant},
};
use tokio::task::JoinSet;

/// Snapshot for one runner, including both single and batch requests.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct InferenceMetrics {
    /// Calls to the runner, including validation failures and cache hits.
    pub requests: u64,
    /// Rows submitted before validation.
    pub input_rows: u64,
    /// Rows returned by successful requests, including cache hits.
    pub output_rows: u64,
    /// Non-empty provider chunks started, excluding retries.
    pub batches: u64,
    /// Provider invocations, including retries.
    pub attempts: u64,
    /// Additional provider invocations after a retryable failure.
    pub retries: u64,
    /// Attempts that exceeded the configured deadline.
    pub timeouts: u64,
    /// Requests ending in an error, counted once after any retries.
    pub failures: u64,
    /// Per-row cache counters and current size.
    pub cache: CacheStats,
}

struct Execution {
    schema: ModelSchema,
    config: InferenceConfig,
    metrics: Mutex<InferenceMetrics>,
    cache: Option<Mutex<Cache>>,
}

impl Execution {
    fn new(schema: ModelSchema, config: InferenceConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            schema,
            cache: config
                .cache
                .map(|settings| Mutex::new(Cache::new(settings))),
            config,
            metrics: Mutex::default(),
        })
    }

    fn metrics(&self) -> InferenceMetrics {
        let mut metrics = *self.metrics.lock();
        if let Some(cache) = &self.cache {
            metrics.cache = cache.lock().stats(Instant::now());
        }
        metrics
    }

    fn prepare(&self, inputs: &[RowData]) -> Result<Option<Lookup>> {
        {
            let mut metrics = self.metrics.lock();
            metrics.requests += 1;
            metrics.input_rows += inputs.len() as u64;
        }
        // Even an invalid final row must prevent all provider calls and cache probes.
        for input in inputs {
            self.schema.validate_input(input)?;
        }
        Ok(self
            .cache
            .as_ref()
            .map(|cache| cache.lock().lookup(inputs, Instant::now())))
    }

    fn finish(&self, lookup: Option<Lookup>, outputs: Vec<RowData>) -> Vec<RowData> {
        match (&self.cache, lookup) {
            (Some(cache), Some(lookup)) => cache.lock().fill(lookup, outputs, Instant::now()),
            _ => outputs,
        }
    }

    fn account(&self, result: Result<Vec<RowData>>) -> Result<Vec<RowData>> {
        let mut metrics = self.metrics.lock();
        match &result {
            Ok(rows) => metrics.output_rows += rows.len() as u64,
            Err(_) => metrics.failures += 1,
        }
        result
    }

    fn start_attempt(&self, attempt: usize) {
        let mut metrics = self.metrics.lock();
        metrics.attempts += 1;
        if attempt == 0 {
            metrics.batches += 1;
        } else {
            metrics.retries += 1;
        }
    }

    fn timeout(&self, limit: Duration) -> RhError {
        self.metrics.lock().timeouts += 1;
        RhError::new(
            ErrorCode::Network,
            format!("model inference timed out after {limit:?}"),
        )
    }

    // Only provider errors enter the retry classifier. A malformed successful
    // response is a contract violation, regardless of the retryable error codes.
    fn check_attempt(
        &self,
        attempt: usize,
        expected: usize,
        result: Result<Vec<RowData>>,
    ) -> Result<Option<Vec<RowData>>> {
        let retry = &self.config.retry;
        let rows = match result {
            Err(error) if attempt < retry.max_retries && retry.is_retryable(&error) => {
                return Ok(None)
            }
            result => result?,
        };
        if rows.len() != expected {
            return Err(invalid(format!(
                "model output expected {expected} rows, got {}",
                rows.len()
            )));
        }
        for row in &rows {
            self.schema.validate_output(row)?;
        }
        Ok(Some(rows))
    }
}

/// A blocking prediction function with a private cache and execution metrics.
///
/// Without a deadline the provider runs inline. A timed attempt runs on a
/// worker thread. Rust cannot interrupt arbitrary blocking code, so a timed-out
/// call may finish in the background. Its reply cannot populate the cache.
pub struct SyncInferenceRunner {
    execution: Execution,
    function: Arc<dyn PredictFunction>,
}

impl SyncInferenceRunner {
    /// Wrap any synchronous function. Invalid policy settings fail at construction.
    pub fn new(
        schema: ModelSchema,
        function: Arc<dyn PredictFunction>,
        config: InferenceConfig,
    ) -> Result<Self> {
        Ok(Self {
            execution: Execution::new(schema, config)?,
            function,
        })
    }

    /// Return cumulative counters and live cache size.
    pub fn metrics(&self) -> InferenceMetrics {
        self.execution.metrics()
    }

    fn invoke(&self, rows: &[RowData], single: bool) -> Result<Vec<RowData>> {
        let call = move |function: &dyn PredictFunction, rows: &[RowData]| {
            if single {
                function.predict(&rows[0]).map(|row| vec![row])
            } else {
                function.predict_batch(rows)
            }
        };
        let Some(limit) = self.execution.config.timeout else {
            return call(self.function.as_ref(), rows);
        };
        let function = self.function.clone();
        let inputs = rows.to_vec();
        let (send, recv) = mpsc::sync_channel(1);
        thread::Builder::new().spawn(move || {
            let _ = send.send(call(function.as_ref(), &inputs));
        })?;
        match recv.recv_timeout(limit) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Timeout) => Err(self.execution.timeout(limit)),
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(RhError::new(
                ErrorCode::Internal,
                "prediction worker stopped",
            )),
        }
    }

    fn run(&self, inputs: &[RowData], single: bool) -> Result<Vec<RowData>> {
        let exec = &self.execution;
        let lookup = exec.prepare(inputs)?;
        let pending = lookup.as_ref().map_or(inputs, |lookup| &lookup.inputs);
        let mut outputs = Vec::with_capacity(pending.len());
        for chunk in pending.chunks(exec.config.batch_size) {
            let mut attempt = 0;
            loop {
                exec.start_attempt(attempt);
                let result = self.invoke(chunk, single);
                if let Some(rows) = exec.check_attempt(attempt, chunk.len(), result)? {
                    outputs.extend(rows);
                    break;
                }
                attempt += 1;
                if !exec.config.retry.backoff.is_zero() {
                    thread::sleep(exec.config.retry.backoff);
                }
            }
        }
        Ok(exec.finish(lookup, outputs))
    }
}

impl PredictFunction for SyncInferenceRunner {
    fn predict(&self, input: &RowData) -> Result<RowData> {
        let rows = self
            .execution
            .account(self.run(slice::from_ref(input), true))?;
        Ok(rows.into_iter().next().expect("one validated prediction"))
    }

    fn predict_batch(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        self.execution.account(self.run(inputs, false))
    }
}

/// A Tokio prediction function with per-attempt deadlines and ordered results.
///
/// Clones share cache and metrics. A request can execute up to `max_in_flight`
/// chunks concurrently. Only a fully successful request fills the cache, in input
/// order. Dropping a timed-out future cancels its local work at a yield point.
#[derive(Clone)]
pub struct AsyncInferenceRunner {
    execution: Arc<Execution>,
    function: Arc<dyn AsyncPredictFunction>,
}

impl AsyncInferenceRunner {
    /// Wrap an asynchronous function. Run it on a Tokio runtime with time enabled
    /// when using deadlines, retry delays or a delayed mock.
    pub fn new(
        schema: ModelSchema,
        function: Arc<dyn AsyncPredictFunction>,
        config: InferenceConfig,
    ) -> Result<Self> {
        Ok(Self {
            execution: Arc::new(Execution::new(schema, config)?),
            function,
        })
    }

    /// Return cumulative counters and live cache size across all clones.
    pub fn metrics(&self) -> InferenceMetrics {
        self.execution.metrics()
    }

    async fn chunk(&self, inputs: &[RowData], single: bool) -> Result<Vec<RowData>> {
        let exec = &self.execution;
        let mut attempt = 0;
        loop {
            exec.start_attempt(attempt);
            let call = async {
                if single {
                    self.function
                        .predict_async(&inputs[0])
                        .await
                        .map(|row| vec![row])
                } else {
                    self.function.predict_batch_async(inputs).await
                }
            };
            let result = match exec.config.timeout {
                Some(limit) => tokio::time::timeout(limit, call)
                    .await
                    .unwrap_or_else(|_| Err(exec.timeout(limit))),
                None => call.await,
            };
            if let Some(rows) = exec.check_attempt(attempt, inputs.len(), result)? {
                return Ok(rows);
            }
            attempt += 1;
            if !exec.config.retry.backoff.is_zero() {
                tokio::time::sleep(exec.config.retry.backoff).await;
            }
        }
    }

    async fn parallel(&self, pending: &[RowData]) -> Result<Vec<RowData>> {
        let config = &self.execution.config;
        let chunks = pending.chunks(config.batch_size);
        let mut outputs = vec![Vec::new(); chunks.len()];
        let mut chunks = chunks.enumerate();
        let mut tasks = JoinSet::new();
        loop {
            while tasks.len() < config.max_in_flight {
                let Some((index, chunk)) = chunks.next() else {
                    break;
                };
                let runner = self.clone();
                let inputs = chunk.to_vec();
                tasks.spawn(async move { (index, runner.chunk(&inputs, false).await) });
            }
            let Some(result) = tasks.join_next().await else {
                break;
            };
            let (index, rows) = result.map_err(|error| {
                RhError::new(
                    ErrorCode::Internal,
                    format!("prediction task failed: {error}"),
                )
            })?;
            outputs[index] = rows?;
        }
        Ok(outputs.into_iter().flatten().collect())
    }

    async fn run(&self, inputs: &[RowData], single: bool) -> Result<Vec<RowData>> {
        let exec = &self.execution;
        let lookup = exec.prepare(inputs)?;
        let pending = lookup.as_ref().map_or(inputs, |lookup| &lookup.inputs);
        let outputs = if exec.config.max_in_flight > 1 && pending.len() > exec.config.batch_size {
            self.parallel(pending).await?
        } else {
            let mut outputs = Vec::with_capacity(pending.len());
            for chunk in pending.chunks(exec.config.batch_size) {
                outputs.extend(self.chunk(chunk, single).await?);
            }
            outputs
        };
        Ok(exec.finish(lookup, outputs))
    }
}

#[async_trait]
impl AsyncPredictFunction for AsyncInferenceRunner {
    async fn predict_async(&self, input: &RowData) -> Result<RowData> {
        let rows = self
            .execution
            .account(self.run(slice::from_ref(input), true).await)?;
        Ok(rows.into_iter().next().expect("one validated prediction"))
    }

    async fn predict_batch_async(&self, inputs: &[RowData]) -> Result<Vec<RowData>> {
        self.execution.account(self.run(inputs, false).await)
    }
}
