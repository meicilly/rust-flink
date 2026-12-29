//! Process the common live source prefix between barriers for timer jobs.
//! Reconcile exact per-slot positions before snapshotting and at end-of-input.
//! Publish all operator snapshots in the same store transaction.
//! No user code or user-supplied file path crosses the TaskExecutor RPC.
mod checkpoint;
mod pipeline;

use crate::JobGraphExecution;
use checkpoint::RecoveryPoint;
use flink_runtime_control::{jvm_worker::JvmWorkerConfig, CompletedCheckpoint, OperatorStates};
use pipeline::Pipeline;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    thread,
    time::Duration,
};
use tokio::{
    runtime::Builder,
    sync::{mpsc as queue, oneshot},
    time::sleep,
};

type Outputs = BTreeMap<u32, u64>;

enum Request {
    Restore(Arc<CompletedCheckpoint>),
    Barrier {
        id: u64,
        timestamp: i64,
        positions: Vec<u64>,
        reply: mpsc::Sender<Result<OperatorStates>>,
    },
    Finish(Outputs),
}

/// The store is synchronous, including on a single-threaded JobManager. Drive
/// the sockets on an independent reactor so a barrier never awaits its own RPC
/// executor. The store owns only a sender, never the worker processes.
pub(crate) struct JvmBarriers {
    sender: queue::UnboundedSender<Request>,
    failed: AtomicBool,
    progress: AtomicU64,
}

pub(crate) struct JvmExecution {
    pub barriers: Arc<JvmBarriers>,
    requests: queue::UnboundedReceiver<Request>,
    max_restarts: u32,
    worker_config: JvmWorkerConfig,
}

struct Supervisor<'a> {
    pipeline: Pipeline<'a>,
    last: Option<RecoveryPoint>,
    restarts_used: u32,
    max_restarts: u32,
}

impl<'a> Supervisor<'a> {
    /// An interrupted batch can already have changed upstream operators or
    /// Rust keyed state. Discard the entire attempt before replaying input.
    async fn run<T>(
        &mut self,
        mut operation: impl AsyncFnMut(&mut Pipeline<'a>) -> Result<T>,
    ) -> Result<T> {
        let mut result = operation(&mut self.pipeline).await;
        while let Err(error) = result {
            if error.code() != ErrorCode::Network {
                return Err(error);
            }
            if self.restarts_used >= self.max_restarts {
                // Preserve the job's public failure category on exhaustion.
                return Err(RhError::new(ErrorCode::State, error.message));
            }
            self.restarts_used += 1;
            tracing::warn!(
                job = %self.pipeline.plan.graph.job_id,
                attempt = self.restarts_used,
                max_restarts = self.max_restarts,
                checkpoint = self.last.as_ref().map(|point| point.id),
                %error,
                "JVM worker disconnected, restarting worker pipeline"
            );
            self.pipeline = Pipeline::new(self.pipeline.plan, self.pipeline.worker_config)?;
            // A replacement can also die during startup or restore. Charge
            // those failures to the same job-wide budget.
            result = async {
                self.pipeline.check_workers().await?;
                if let Some(point) = &self.last {
                    self.pipeline.restore(point).await?;
                }
                operation(&mut self.pipeline).await
            }
            .await;
        }
        result
    }

    async fn barrier(
        &mut self,
        id: u64,
        timestamp: i64,
        positions: Vec<u64>,
        reply: mpsc::Sender<Result<OperatorStates>>,
    ) -> Result<()> {
        let snapshot = self
            .run(async |pipeline| pipeline.snapshot(id, timestamp, &positions).await)
            .await;
        match snapshot {
            Ok(states) => {
                let point = (self.max_restarts > 0).then(|| RecoveryPoint {
                    id,
                    positions,
                    states: states.clone(),
                });
                // A timed-out request cannot supersede the previous barrier.
                if reply.send(Ok(states)).is_ok() {
                    self.last = point;
                }
                Ok(())
            }
            Err(error) => {
                let _ = reply.send(Err(RhError::new(error.code(), &error.message)));
                Err(error)
            }
        }
    }
}

/// The supervisor owns the thread. When the REST service shuts down mid-RPC,
/// cancellation first drops the in-flight worker guards, then joins the thread.
pub(crate) struct JvmTask {
    cancel: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
    pub result: oneshot::Receiver<Result<Outputs>>,
}

impl Drop for JvmTask {
    fn drop(&mut self) {
        self.cancel.take();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn checkpoint_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

impl JvmBarriers {
    pub fn progress(&self, position: u64) {
        self.progress.fetch_max(position, Ordering::Relaxed);
    }

    pub fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    pub fn restore(&self, saved: Arc<CompletedCheckpoint>) -> Result<()> {
        self.sender
            .send(Request::Restore(saved))
            .map_err(|_| checkpoint_error("JVM task unavailable"))
    }

    pub fn snapshot(&self, id: u64, timestamp: i64, states: &mut OperatorStates) -> Result<()> {
        let positions = checkpoint::positions(states)?;
        let (reply, result) = mpsc::channel();
        self.sender
            .send(Request::Barrier {
                id,
                timestamp,
                positions,
                reply,
            })
            .map_err(|_| checkpoint_error("JVM task unavailable"))?;
        // Bound the synchronous part of publication by the coordinator's
        // checkpoint timeout, including when a user function never returns.
        let snapshots = result
            .recv_timeout(Duration::from_secs(5))
            .map_err(|e| checkpoint_error(format!("JVM barrier {id}: {e}")))??;
        for (operator, tasks) in snapshots {
            if states.insert(operator, tasks).is_some() {
                return Err(checkpoint_error(
                    "JVM operator ID conflicts with counter state",
                ));
            }
        }
        Ok(())
    }

    pub fn finish(&self, outputs: Outputs) {
        // A disconnected receiver has already returned its task error.
        let _ = self.sender.send(Request::Finish(outputs));
    }
}

impl JvmExecution {
    pub fn new(
        plan: &JobGraphExecution,
        configured_max_restarts: Option<u32>,
        worker_heap_mb: Option<(u32, u32)>,
    ) -> Result<Self> {
        let mut worker_config = JvmWorkerConfig::default();
        if let Some((min, max)) = worker_heap_mb {
            worker_config.min_heap_mb = min;
            worker_config.max_heap_mb = max;
        }
        worker_config.validate_heap()?;
        let metadata = plan
            .graph
            .vertices
            .iter()
            .find_map(|vertex| vertex.metadata.get("m16.worker_max_restarts"));
        let parse = |key: &str, value: &str| {
            value
                .parse::<u32>()
                .map_err(|_| RhError::new(ErrorCode::Config, format!("invalid {key} {value:?}")))
        };
        let max_restarts = if let Some(value) = metadata {
            parse("m16.worker_max_restarts", value)?
        } else if let Some(value) = configured_max_restarts {
            value
        } else if let Ok(value) = std::env::var("FLINK_JVM_WORKER_MAX_RESTARTS") {
            parse("FLINK_JVM_WORKER_MAX_RESTARTS", &value)?
        } else {
            0
        };
        let (sender, requests) = queue::unbounded_channel();
        Ok(Self {
            barriers: Arc::new(JvmBarriers {
                sender,
                failed: AtomicBool::new(false),
                progress: AtomicU64::new(0),
            }),
            requests,
            max_restarts,
            worker_config,
        })
    }

    /// Start only after the distributed deployment succeeds.
    pub fn start(
        self,
        owner: Arc<impl AsRef<JobGraphExecution> + Send + Sync + 'static>,
    ) -> Result<JvmTask> {
        let (cancel, cancelled) = oneshot::channel();
        let (done, result) = oneshot::channel();
        let barriers = self.barriers.clone();
        let thread = thread::Builder::new()
            .name("flink-jvm-job".into())
            .spawn(move || {
                let outcome = Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(RhError::from)
                    .and_then(|runtime| {
                        runtime.block_on(async {
                            tokio::select! {
                                biased;
                                _ = cancelled => Err(RhError::new(ErrorCode::Cancelled, "JVM job stopped")),
                                result = self.drive(owner.as_ref().as_ref()) => result,
                            }
                        })
                    });
                if outcome
                    .as_ref()
                    .is_err_and(|e| e.code() != ErrorCode::Cancelled)
                {
                    barriers.failed.store(true, Ordering::Release);
                }
                let _ = done.send(outcome);
            })?;
        Ok(JvmTask {
            cancel: Some(cancel),
            thread: Some(thread),
            result,
        })
    }

    async fn drive(mut self, plan: &JobGraphExecution) -> Result<Outputs> {
        let mut workers = Supervisor {
            pipeline: Pipeline::new(plan, &self.worker_config)?,
            last: None,
            restarts_used: 0,
            max_restarts: self.max_restarts,
        };
        workers
            .run(async |pipeline| pipeline.check_workers().await)
            .await?;
        loop {
            tokio::select! {
                biased;
                request = self.requests.recv() => match request {
                    Some(Request::Restore(saved)) => {
                        let point = RecoveryPoint::from_checkpoint(saved)?;
                        workers.run(async |pipeline| pipeline.restore(&point).await).await?;
                        if self.max_restarts > 0 {
                            workers.last = Some(point);
                        }
                    }
                    Some(Request::Barrier { id, timestamp, positions, reply }) => {
                        workers.barrier(id, timestamp, positions, reply).await?;
                    }
                    Some(Request::Finish(outputs)) => {
                        return workers.run(async |pipeline| pipeline.finish(&outputs).await).await;
                    }
                    None => return Err(RhError::new(ErrorCode::Cancelled, "JVM job detached")),
                },
                // start() checks try_wait on existing children. Detect a kill
                // between batches without issuing a user-visible empty batch.
                _ = sleep(Duration::from_millis(100)) => {
                    let prefix = self.barriers.progress.load(Ordering::Relaxed);
                    workers.run(async |pipeline| pipeline.poll(prefix).await).await?;
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn only_disconnects_use_the_job_wide_restart_budget() -> Result<()> {
        let file = crate::JobGraphLoader::from_bytes(
            br#"{"schema_version":1,"job_name":"restart policy","vertices":[
                {"id":"source","name":"source","metadata":{"m16.worker_max_restarts":"1"}}]}"#,
        )?;
        let plan = JobGraphExecution::new(file, 3, 0)?;
        let execution = JvmExecution::new(&plan, Some(5), Some((48, 48)))?;
        let mut workers = Supervisor {
            pipeline: Pipeline::new(&plan, &execution.worker_config)?,
            last: None,
            restarts_used: 0,
            max_restarts: execution.max_restarts,
        };
        let failure =
            |code| pipeline::task_error(&plan.graph.vertices[0], 0, RhError::new(code, "test"));
        for (code, expected) in [
            (ErrorCode::Cancelled, ErrorCode::Cancelled),
            (ErrorCode::Rpc, ErrorCode::State),
        ] {
            let result = workers.run(async |_| Err::<(), _>(failure(code))).await;
            assert_eq!(result.unwrap_err().code(), expected);
            assert_eq!(workers.restarts_used, 0);
        }

        let mut calls = 0;
        workers
            .run(async |_| {
                calls += 1;
                if calls == 1 {
                    return Err(failure(ErrorCode::Io));
                }
                Ok(())
            })
            .await?;
        assert_eq!(calls, 2);
        assert_eq!(workers.pipeline.worker_config.min_heap_mb, 48);
        assert_eq!(workers.pipeline.worker_config.max_heap_mb, 48);
        let result = workers
            .run(async |_| Err::<(), _>(failure(ErrorCode::Network)))
            .await;
        assert_eq!(result.unwrap_err().code(), ErrorCode::State);
        assert_eq!(workers.restarts_used, 1);
        Ok(())
    }
}
