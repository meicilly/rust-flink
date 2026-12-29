//! Backends report a missing job as `Ok(None)`, separately from RPC failures
//! and rejected operations on jobs that exist.
mod distributed;
mod log;
mod memory;

pub use distributed::DistributedBackend;
pub use memory::InMemoryBackend;

use super::{
    BackPressureSample, CheckpointInfo, CheckpointingStatistics, ClusterOverview, FlameGraphSample,
    FlameGraphType, JobDetailsInfo, JobID, JobSubmissionOptions, JobSummary,
};
use flink_core::{JobVertexID, ResourceID};
use flink_runtime_control::{JobGraph, RegisteredTaskExecutor, StreamingReport};
use rh_common_error::Result;
use std::{
    future::{ready, Future},
    sync::Arc,
};

/// Implementations can use ordinary `async fn` methods. Each connection runs
/// independently, so futures must be safe to move between runtime threads.
pub trait WebMonitorBackend: Send + Sync + 'static {
    fn overview(&self) -> impl Future<Output = Result<ClusterOverview>> + Send;

    /// The original cluster listener serves a compact overview and worker
    /// list to unversioned clients that do not send an Accept header.
    fn legacy_overview(&self) -> bool {
        false
    }

    /// Configured native process budget when the monitor runs with a JobManager guard.
    fn jobmanager_memory_limit_bytes(&self) -> Option<u64> {
        None
    }

    fn list_jobs(&self) -> impl Future<Output = Result<Vec<JobSummary>>> + Send;
    fn job_details(
        &self,
        job_id: JobID,
    ) -> impl Future<Output = Result<Option<JobDetailsInfo>>> + Send;
    /// The latest aligned source/consumer cut, when the job has a TCP pipeline.
    fn streaming_report(
        &self,
        _id: JobID,
    ) -> impl Future<Output = Result<Option<StreamingReport>>> + Send {
        ready(Ok(None))
    }

    /// Only backends with a checkpoint coordinator opt into manual triggers.
    fn trigger_checkpoint(&self, _id: JobID) -> impl Future<Output = Result<Option<u64>>> + Send {
        ready(Ok(None))
    }

    fn job_checkpoints(
        &self,
        job_id: JobID,
    ) -> impl Future<Output = Result<Option<CheckpointingStatistics>>> + Send;
    fn trigger_savepoint(
        &self,
        job_id: JobID,
        target_directory: Option<String>,
        cancel_job: bool,
        drain: bool,
    ) -> impl Future<Output = Result<Option<CheckpointInfo>>> + Send;
    fn cancel_job(&self, job_id: JobID) -> impl Future<Output = Result<Option<()>>> + Send;

    /// Registered TaskManager resource IDs. Only `None` falls back to `tm-N` IDs
    /// derived from the overview count.
    fn taskmanager_ids(&self) -> impl Future<Output = Result<Option<Vec<String>>>> + Send {
        ready(Ok(None))
    }

    /// Resource IDs and endpoints for vertex views. Older monitors only know IDs.
    fn taskmanager_locations(&self) -> impl Future<Output = Result<Vec<(String, String)>>> + Send {
        async {
            let ids = match self.taskmanager_ids().await? {
                Some(ids) => ids,
                None => (0..self.overview().await?.taskmanagers)
                    .map(|i| format!("tm-{i}"))
                    .collect(),
            };
            Ok(ids.into_iter().map(|id| (id.clone(), id)).collect())
        }
    }

    /// Legacy monitors only expose aggregate slot counts. Distribute slots
    /// and reservations in the same round-robin order as the vertex views.
    fn taskmanagers(&self) -> impl Future<Output = Result<Vec<RegisteredTaskExecutor>>> + Send {
        async {
            let workers = self.taskmanager_locations().await?;
            let count = workers.len() as u64;
            if count == 0 {
                return Ok(Vec::new());
            }
            let overview = self.overview().await?;
            let used = overview
                .slots_total
                .saturating_sub(overview.slots_available);
            Ok(workers
                .into_iter()
                .enumerate()
                .map(|(index, (id, rpc_address))| {
                    let share = |slots: u64| {
                        let n = slots / count + u64::from((index as u64) < slots % count);
                        u32::try_from(n).unwrap_or(u32::MAX)
                    };
                    let num_slots = share(overview.slots_total);
                    RegisteredTaskExecutor {
                        resource_id: ResourceID::new(id),
                        rpc_address,
                        num_slots,
                        free_slots: num_slots.saturating_sub(share(used)),
                        hardware: Default::default(),
                        memory_configuration: Default::default(),
                    }
                })
                .collect())
        }
    }

    fn job_restarts(&self, _id: JobID) -> impl Future<Output = Result<u32>> + Send {
        ready(Ok(0))
    }

    /// Periodic checkpoint interval and timeout in milliseconds, if enabled.
    fn checkpoint_schedule(&self, _id: JobID) -> Option<(u64, u64)> {
        None
    }

    /// The graph has been validated and has the effective parallelism.
    /// Return None for monitors that do not own submission (e.g. bound applications).
    fn submit_job(
        &self,
        _graph: JobGraph,
        _options: JobSubmissionOptions,
    ) -> impl Future<Output = Result<Option<JobID>>> + Send {
        ready(Ok(None))
    }

    /// None falls back to the ordered vertices in job_details.
    fn job_graph(&self, _id: JobID) -> impl Future<Output = Result<Option<Arc<JobGraph>>>> + Send {
        ready(Ok(None))
    }

    /// The router checks job and vertex identity before requesting a sample.
    /// None selects the deterministic per-subtask fallback.
    fn backpressure_sample(
        &self,
        _job: JobID,
        _vertex: JobVertexID,
    ) -> impl Future<Output = Result<Option<BackPressureSample>>> + Send {
        ready(Ok(None))
    }

    fn flamegraph_sample(
        &self,
        _job: JobID,
        _vertex: JobVertexID,
        _kind: FlameGraphType,
    ) -> impl Future<Output = Result<Option<FlameGraphSample>>> + Send {
        ready(Ok(None))
    }

    /// A whole-vertex sample cannot be attributed to a single subtask.
    fn subtask_flamegraph_sample(
        &self,
        _job: JobID,
        _vertex: JobVertexID,
        _kind: FlameGraphType,
        _index: usize,
    ) -> impl Future<Output = Result<Option<FlameGraphSample>>> + Send {
        ready(Ok(None))
    }

    /// Legacy monitors can report observed job states without a log store.
    fn jobmanager_log(&self) -> impl Future<Output = Result<String>> + Send {
        async { Ok(log::snapshot("JobManager", self.list_jobs().await?)) }
    }

    fn taskmanager_log(&self, id: &str) -> impl Future<Output = Result<Option<String>>> + Send {
        async move {
            if !self
                .taskmanager_locations()
                .await?
                .iter()
                .any(|(tm, _)| tm == id)
            {
                return Ok(None);
            }
            Ok(Some(log::snapshot(
                &format!("TaskManager {id}"),
                self.list_jobs().await?,
            )))
        }
    }
}
