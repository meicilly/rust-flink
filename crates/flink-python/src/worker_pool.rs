//! A bounded pool of trusted Python interpreters sharing one environment
//! configuration. An exclusive lease covers registration, all input bundles
//! and the final flush. Only a complete attempt can publish its output.
//!
//! Replay requires idempotent functions. External side effects of an attempt
//! that lost its response may already have happened. Mark non-replayable
//! descriptors as non-deterministic or disable restarts.
//!
//! ```
//! use flink_python::{PythonConfigOptions, PythonFunctionKind, PythonFunctionRunner,
//!     PythonUdfDescriptor, PythonWorkerPool, PythonWorkerPoolConfig};
//! use flink_table_common::{FieldValue, LogicalType, RowData};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> rh_common_error::Result<()> {
//! let pool = PythonWorkerPool::new(PythonConfigOptions::default(),
//!     PythonWorkerPoolConfig::default()).await?;
//! let abs = PythonUdfDescriptor::new("abs", "builtins", "abs",
//!     PythonFunctionKind::ScalarFunction, vec![LogicalType::Int], LogicalType::Int);
//! let rows = [RowData::insert(vec![FieldValue::Int(-7)])];
//! let result = PythonFunctionRunner::execute_udf_pooled(&pool, &abs, &rows).await?;
//! assert_eq!(result[0].fields, [FieldValue::Int(7)]);
//! pool.shutdown().await?;
//! # Ok(())
//! # }
//! ```

use crate::{
    config_error, runner::Session, PythonConfigOptions, PythonExecutionMode, PythonFunctionKind,
    PythonProcessTransport, PythonUdfDescriptor, VectorizedPythonUdf,
};
use flink_table_common::RowData;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    sync::{Notify, RwLock, Semaphore, SemaphorePermit},
    task::JoinHandle,
    time::{sleep, timeout, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonWorkerPoolConfig {
    /// Number of interpreters to prestart and retain when idle.
    pub min_workers: usize,
    pub max_workers: usize,
    /// Consecutive replacements allowed before a successful call. Zero
    /// disables automatic recovery.
    pub max_restarts_per_worker: u32,
    /// Maximum wait for a free slot, excluding Python environment staging.
    pub acquire_timeout_ms: u64,
    /// Idle workers are also checked unconditionally at checkout.
    pub health_check_interval_ms: u64,
    /// Idle lifetime above the minimum. Zero disables idle eviction.
    pub idle_timeout_ms: u64,
    /// Initial delay, doubled on each failure up to 30 seconds.
    pub restart_backoff_ms: u64,
}

impl Default for PythonWorkerPoolConfig {
    fn default() -> Self {
        Self {
            min_workers: 1,
            max_workers: 4,
            max_restarts_per_worker: 3,
            acquire_timeout_ms: 30_000,
            health_check_interval_ms: 10_000,
            idle_timeout_ms: 60_000,
            restart_backoff_ms: 50,
        }
    }
}

impl PythonWorkerPoolConfig {
    pub fn validate(&self) -> Result<()> {
        if self.max_workers == 0 || self.max_workers > Semaphore::MAX_PERMITS {
            return Err(config_error("invalid Python worker pool max_workers"));
        }
        if self.min_workers > self.max_workers {
            return Err(config_error("min_workers must not exceed max_workers"));
        }
        if self.acquire_timeout_ms == 0 || self.health_check_interval_ms == 0 {
            return Err(config_error(
                "acquire_timeout_ms and health_check_interval_ms must be positive",
            ));
        }
        if !(1..=30_000).contains(&self.restart_backoff_ms) {
            return Err(config_error("restart_backoff_ms must be in 1..=30000"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WorkerPoolMetrics {
    /// Reserved slots, including startup, recovery and retirement.
    pub active_workers: usize,
    /// Unreserved processes, excluding vacant slots.
    pub idle_workers: usize,
    /// Includes prestarted workers and successful replacements.
    pub total_spawned: u64,
    /// Checkouts of a process that was previously leased.
    pub total_reused: u64,
    pub total_crashes: u64,
    pub total_restarts: u64,
    /// Successful checkouts, including explicit leases. Replay is internal.
    pub total_requests: u64,
}

struct Worker {
    session: Session<PythonProcessTransport>,
    registered: Option<PythonUdfDescriptor>,
    restarts: u32,
    used: bool,
}

impl Worker {
    fn check(&mut self) -> Result<()> {
        let child = self.session.transport();
        if let Some(status) = child.try_wait()? {
            return Err(RhError::new(
                ErrorCode::Network,
                format!("Python worker {} exited with {status}", child.id()),
            ));
        }
        Ok(())
    }

    fn crashed(&mut self, error: &RhError) -> bool {
        let child = self.session.transport();
        matches!(error.code, ErrorCode::Network | ErrorCode::Io)
            || child.disconnected()
            || matches!(child.try_wait(), Ok(Some(status)) if !status.success())
    }
}

#[derive(Default)]
struct Slot {
    worker: Option<Worker>,
    // None reserves the slot even while the worker is being replaced.
    idle_since: Option<Instant>,
    // Replenish after a cancelled exchange or a terminal application error,
    // but never let the monitor bypass an exhausted restart budget.
    refill: bool,
}

enum Maintenance {
    Refill,
    Restart(Worker, RhError),
    Retire(Worker),
}

impl Slot {
    fn maintenance(
        &mut self,
        config: &PythonWorkerPoolConfig,
        index: usize,
    ) -> Option<Maintenance> {
        let since = self.idle_since?;
        let keep_warm = index < config.min_workers;
        if let Some(worker) = &mut self.worker {
            if let Err(error) = worker.check() {
                return Some(Maintenance::Restart(self.worker.take()?, error));
            }
            if !keep_warm
                && config.idle_timeout_ms != 0
                && since.elapsed() >= Duration::from_millis(config.idle_timeout_ms)
            {
                return Some(Maintenance::Retire(self.worker.take()?));
            }
        } else if keep_warm && std::mem::take(&mut self.refill) {
            return Some(Maintenance::Refill);
        }
        None
    }
}

#[derive(Default)]
struct State {
    slots: Vec<Slot>,
    metrics: WorkerPoolMetrics,
}

struct Pool {
    config: PythonWorkerPoolConfig,
    options: PythonConfigOptions,
    capacity: Semaphore,
    closing: Notify,
    // Only operations which can own a child outside State hold a read lock.
    // Shutdown can drain checked-out but unused leases without waiting on them.
    lifecycle: RwLock<()>,
    state: Mutex<State>,
}

struct Owner {
    pool: Arc<Pool>,
    monitor: JoinHandle<()>,
}

impl Drop for Owner {
    fn drop(&mut self) {
        self.monitor.abort();
        // Dropping the last Pool drops every transport. WorkerChild kills and
        // waits synchronously even if there is no Tokio runtime left.
    }
}

/// Clones share the same process limit, staged workers and shutdown state.
#[derive(Clone)]
pub struct PythonWorkerPool(Arc<Owner>);

impl fmt::Debug for PythonWorkerPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PythonWorkerPool")
            .field("metrics", &self.metrics())
            .finish_non_exhaustive()
    }
}

/// A single exclusive checkout. Dropping it returns the worker. Executing a
/// call consumes the lease and releases it on success, failure or cancellation.
#[must_use = "dropping the lease returns the worker to the pool"]
pub struct PooledWorkerGuard<'a> {
    slot: Reservation<'a>,
    pid: u32,
}

impl fmt::Debug for PooledWorkerGuard<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PooledWorkerGuard")
            .field("pid", &self.pid)
            .finish_non_exhaustive()
    }
}

// An in-progress checkout and maintenance also need cancellation-safe release.
// The permit is released only after the slot has been made available again.
struct Reservation<'a> {
    pool: &'a Pool,
    index: usize,
    _permit: SemaphorePermit<'a>,
}

impl Reservation<'_> {
    fn take(&self) -> Option<Worker> {
        let mut state = self.pool.state();
        let slot = &mut state.slots[self.index];
        slot.refill = slot.worker.is_some();
        slot.worker.take()
    }

    fn put(&self, worker: Worker) {
        self.pool.state().slots[self.index].worker = Some(worker);
    }

    async fn recover(&self, mut worker: Worker, error: &RhError) -> Result<Worker> {
        let pool = self.pool;
        pool.state().metrics.total_crashes += 1;
        let mut restarts = worker.restarts;
        tracing::warn!(pid = worker.session.transport().id(), restarts, %error, "Python worker disconnected");
        drop(worker);
        let mut cause = error.to_string();
        while restarts < pool.config.max_restarts_per_worker {
            let closing = pool.closing.notified();
            pool.check_open()?;
            let delay = (pool.config.restart_backoff_ms << restarts.min(15)).min(30_000);
            tokio::select! {
                _ = closing => return Err(closed()),
                _ = sleep(Duration::from_millis(delay)) => {}
            }
            pool.check_open()?;
            restarts += 1;
            match pool.spawn(restarts).await {
                Ok(replacement) => return Ok(replacement),
                Err(error) => cause = error.to_string(),
            }
        }
        pool.state().slots[self.index].refill = false;
        Err(RhError::new(
            ErrorCode::Rpc,
            format!("Python worker restart limit reached ({restarts}): {cause}"),
        ))
    }
}

impl Drop for Reservation<'_> {
    fn drop(&mut self) {
        if let Some(slot) = self.pool.state().slots.get_mut(self.index) {
            slot.idle_since = Some(Instant::now());
        }
    }
}

fn closed() -> RhError {
    RhError::new(ErrorCode::State, "Python worker pool is shut down")
}

impl PythonWorkerPool {
    pub async fn new(options: PythonConfigOptions, config: PythonWorkerPoolConfig) -> Result<Self> {
        options.validate()?;
        config.validate()?;
        if options.execution_mode != PythonExecutionMode::Process {
            return Err(config_error(
                "Python worker pool requires process execution mode",
            ));
        }
        let pool = Arc::new(Pool {
            capacity: Semaphore::new(config.max_workers),
            closing: Notify::new(),
            config,
            options,
            lifecycle: RwLock::new(()),
            state: Mutex::default(),
        });
        for _ in 0..pool.config.min_workers {
            let worker = pool.spawn(0).await?;
            pool.state().slots.push(Slot {
                worker: Some(worker),
                idle_since: Some(Instant::now()),
                refill: false,
            });
        }
        let interval = Duration::from_millis(pool.config.health_check_interval_ms);
        let weak = Arc::downgrade(&pool);
        let monitor = tokio::spawn(async move {
            loop {
                sleep(interval).await;
                let Some(pool) = weak.upgrade() else { break };
                pool.maintain().await;
            }
        });
        Ok(Self(Arc::new(Owner { pool, monitor })))
    }

    pub fn metrics(&self) -> WorkerPoolMetrics {
        let state = self.0.pool.state();
        let mut metrics = state.metrics;
        for slot in &state.slots {
            if slot.idle_since.is_none() {
                metrics.active_workers += 1;
            } else if slot.worker.is_some() {
                metrics.idle_workers += 1;
            }
        }
        metrics
    }

    /// Wait in FIFO order for capacity. A failed or cancelled checkout frees
    /// its slot, including when staging or restart backoff is still in flight.
    pub async fn acquire(&self) -> Result<PooledWorkerGuard<'_>> {
        let pool = &self.0.pool;
        let ms = pool.config.acquire_timeout_ms;
        let permit = timeout(Duration::from_millis(ms), pool.capacity.acquire())
            .await
            .map_err(|_| {
                RhError::new(
                    ErrorCode::Backpressure,
                    format!("Python worker pool acquire timed out after {ms} ms"),
                )
            })?
            .map_err(|_| closed())?;
        let _running = pool.lifecycle.read().await;
        pool.check_open()?;
        let slot = pool.reserve(permit);
        let mut worker = match slot.take() {
            Some(worker) => worker,
            None => pool.spawn(0).await?,
        };
        while let Err(error) = worker.check() {
            worker = slot.recover(worker, &error).await?;
        }
        pool.check_open()?;
        let pid = worker.session.transport().id();
        {
            let mut state = pool.state();
            state.metrics.total_requests += 1;
            state.metrics.total_reused += u64::from(worker.used);
        }
        worker.used = true;
        slot.put(worker);
        Ok(PooledWorkerGuard { slot, pid })
    }

    /// Lease one interpreter for all Arrow batches. A disconnect discards
    /// the whole attempt and follows the descriptor's replay policy.
    pub async fn execute_vectorized(
        &self,
        udf: &VectorizedPythonUdf,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        self.execute(udf.descriptor(), PythonFunctionKind::ScalarFunction, rows)
            .await
    }

    pub(crate) async fn execute(
        &self,
        udf: &PythonUdfDescriptor,
        expected: PythonFunctionKind,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        if udf.kind != expected {
            return Err(config_error(format!("expected Python {expected:?}")));
        }
        udf.validate()?;
        self.acquire().await?.execute(udf, rows).await
    }

    /// Reject new requests, wake waiters, drain in-flight calls, and reap
    /// every child, including those held by unused leases. Safe to repeat.
    pub async fn shutdown(&self) -> Result<()> {
        let pool = &self.0.pool;
        pool.capacity.close();
        pool.closing.notify_waiters();
        self.0.monitor.abort();
        let _exclusive = pool.lifecycle.write().await;
        let slots = std::mem::take(&mut pool.state().slots);
        let mut result = Ok(());
        for mut worker in slots.into_iter().filter_map(|slot| slot.worker) {
            if worker.check().is_err() {
                pool.state().metrics.total_crashes += 1;
            } else if let Err(error) = worker.session.shutdown().await {
                // Continue closing the rest even if a Python close hook failed.
                result = result.and(Err(error));
            }
        }
        result
    }
}

impl PooledWorkerGuard<'_> {
    /// OS process ID at checkout. Recovery may replace it during execution.
    pub fn pid(&self) -> u32 {
        self.pid
    }

    /// Execute a complete scalar, vectorized, table, process or independent aggregate call.
    /// A failed attempt retains no partial output, even across automatic
    /// size or time flushes. Non-deterministic calls are never replayed.
    pub async fn execute(
        self,
        udf: &PythonUdfDescriptor,
        rows: &[RowData],
    ) -> Result<Vec<RowData>> {
        udf.validate()?;
        let pool = self.slot.pool;
        let _running = pool.lifecycle.read().await;
        pool.check_open()?;
        // Move the entire session into this future. Dropping the future after
        // a partial write must reap the child instead of recycling the stream.
        let mut worker = self.slot.take().ok_or_else(closed)?;
        loop {
            let register = matches!(
                udf.kind,
                PythonFunctionKind::AggregateFunction | PythonFunctionKind::ProcessFunction
            ) || worker.registered.as_ref() != Some(udf);
            match worker.session.execute(udf, register, rows).await {
                Ok(outputs) => {
                    if register {
                        worker.registered = Some(udf.clone());
                    }
                    worker.restarts = 0;
                    worker.used = true;
                    self.slot.put(worker);
                    return Ok(outputs);
                }
                Err(error) if worker.crashed(&error) => {
                    worker = self.slot.recover(worker, &error).await?;
                    if !udf.deterministic {
                        self.slot.put(worker);
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }
}

impl Pool {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .expect("Python worker pool state poisoned")
    }

    fn check_open(&self) -> Result<()> {
        if self.capacity.is_closed() {
            Err(closed())
        } else {
            Ok(())
        }
    }

    fn reserve<'a>(&'a self, permit: SemaphorePermit<'a>) -> Reservation<'a> {
        let mut state = self.state();
        let slots = &mut state.slots;
        // Prefer a warm process over a vacant slot left by failure/eviction.
        let index = slots
            .iter()
            .position(|s| s.idle_since.is_some() && s.worker.is_some())
            .or_else(|| slots.iter().position(|s| s.idle_since.is_some()))
            .unwrap_or_else(|| {
                slots.push(Slot::default());
                slots.len() - 1
            });
        slots[index].idle_since = None;
        Reservation {
            pool: self,
            index,
            _permit: permit,
        }
    }

    async fn spawn(&self, restarts: u32) -> Result<Worker> {
        let transport = PythonProcessTransport::spawn(&self.options).await?;
        let mut state = self.state();
        state.metrics.total_spawned += 1;
        state.metrics.total_restarts += u64::from(restarts != 0);
        Ok(Worker {
            session: Session::new(self.options.clone(), transport),
            registered: None,
            restarts,
            used: false,
        })
    }

    async fn maintain(&self) {
        let _running = self.lifecycle.read().await;
        let count = self.state().slots.len();
        for index in 0..count {
            // Do not queue ahead of callers or inspect a checked-out worker.
            let Ok(permit) = self.capacity.try_acquire() else {
                break;
            };
            let (slot, work) = {
                let mut state = self.state();
                let entry = &mut state.slots[index];
                let Some(work) = entry.maintenance(&self.config, index) else {
                    continue;
                };
                entry.idle_since = None;
                let slot = Reservation {
                    pool: self,
                    index,
                    _permit: permit,
                };
                (slot, work)
            };
            let replacement = match work {
                Maintenance::Refill => self.spawn(0).await,
                Maintenance::Restart(worker, error) => slot.recover(worker, &error).await,
                Maintenance::Retire(worker) => {
                    if let Err(error) = worker.session.shutdown().await {
                        tracing::warn!(%error, "Idle Python worker shutdown failed");
                    }
                    continue;
                }
            };
            match replacement {
                Ok(worker) => slot.put(worker),
                Err(error) => tracing::warn!(%error, "Python worker recovery failed"),
            }
        }
    }
}
