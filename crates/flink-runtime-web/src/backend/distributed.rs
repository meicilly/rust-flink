use super::super::{
    dto::now_ms, graph::required_slots, CheckpointInfo, CheckpointStatistics,
    CheckpointingStatistics, ClusterOverview, JobDetailsInfo, JobID, JobSubmissionOptions,
    JobSummary, RestoredCheckpoint, WebMonitorBackend,
};
use flink_core::JobVertexID;
use flink_runtime_control::{
    CancelJobError, DispatcherGateway, DistributedClusterClient, JobGraph, JobVertex,
    RegisteredTaskExecutor,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::HashMap, ops::Range, sync::Arc, time::Duration};
use tokio::sync::Mutex;

/// Uses the fenced JobMaster client for monitoring and job control.
pub struct DistributedBackend {
    client: DistributedClusterClient,
    dispatcher: Option<Arc<dyn DispatcherGateway>>,
    metadata: Mutex<HashMap<JobID, JobMetadata>>,
}

struct JobMetadata {
    parallelism: u32,
    vertex: Option<(JobVertexID, String)>,
    graph: Option<Arc<JobGraph>>,
    start_time: i64,
    end_time: Option<i64>,
}

impl DistributedBackend {
    pub fn new(client: DistributedClusterClient) -> Self {
        Self {
            client,
            dispatcher: None,
            metadata: Mutex::default(),
        }
    }

    /// Enable JobGraph submissions and delegate cancellation to the dispatcher.
    pub fn with_dispatcher(mut self, dispatcher: Arc<dyn DispatcherGateway>) -> Self {
        self.dispatcher = Some(dispatcher);
        self
    }

    /// Supply submission metadata omitted from the M3 JobSummary. Unknown
    /// timestamps and parallelism are represented by -1 on the wire.
    pub fn with_job_metadata(
        mut self,
        id: JobID,
        parallelism: u32,
        start_time: i64,
        end_time: Option<i64>,
    ) -> Self {
        self.metadata.get_mut().insert(
            id,
            JobMetadata {
                parallelism,
                vertex: None,
                graph: None,
                start_time,
                end_time,
            },
        );
        self
    }

    /// Preserve the identity of a supplied application vertex in REST details.
    pub fn with_job_vertex(mut self, id: JobID, vertex: &JobVertex) -> Self {
        self.metadata.get_mut().insert(
            id,
            JobMetadata {
                parallelism: vertex.parallelism,
                vertex: Some((vertex.id, vertex.name.clone())),
                graph: None,
                start_time: now_ms(),
                end_time: None,
            },
        );
        self
    }

    async fn find_job(&self, id: JobID) -> Result<Option<JobSummary>> {
        Ok(self
            .client
            .list_jobs()
            .await?
            .into_iter()
            .find(|job| job.job_id == id))
    }

    /// Map physical counter slots to logical vertices in topological order.
    /// A shared slot acknowledges each vertex but contributes state only once.
    pub async fn job_checkpoints_for_vertices(
        &self,
        id: JobID,
        vertices: &[(JobVertexID, Range<usize>)],
    ) -> Result<Option<CheckpointingStatistics>> {
        let Some(report) = self.client.query_job_checkpoints(id).await? else {
            return Ok(None);
        };
        let native_vertex = self
            .metadata
            .lock()
            .await
            .get(&id)
            .and_then(|m| m.vertex.as_ref().map(|(id, _)| *id))
            .unwrap_or_else(|| JobVertexID::from_bytes(*id.as_bytes()));
        let mut history = Vec::with_capacity(report.completed.len());
        for snapshot in report.completed {
            let mut slots = snapshot.subtasks;
            let ack = slots
                .iter()
                .map(|s| s.ack_timestamp)
                .max()
                .unwrap_or(snapshot.completion_timestamp);
            let mut stats = CheckpointStatistics::completed(
                &snapshot.info,
                snapshot.kind,
                snapshot.trigger_timestamp,
                ack,
            );
            stats.metrics.state_size = slots.iter().map(|s| s.state_size).sum();
            stats.metrics.checkpointed_size = stats.metrics.state_size;
            for (vertex, range) in vertices {
                let tasks = slots.get_mut(range.clone()).ok_or_else(|| {
                    RhError::new(
                        ErrorCode::State,
                        "Checkpoint slots do not match the job graph",
                    )
                })?;
                stats.subtasks.insert(*vertex, tasks.to_vec());
                for task in tasks {
                    task.state_size = 0;
                }
            }
            if vertices.is_empty() {
                stats.subtasks.insert(native_vertex, slots);
            }
            history.push(stats);
        }
        let restored = report.restored.map(|(id, restore_timestamp)| {
            let source = history.iter().find(|c| c.id == id);
            RestoredCheckpoint {
                id: i64::try_from(id).unwrap_or(-1),
                restore_timestamp,
                is_savepoint: source.is_some_and(|c| c.is_savepoint),
                external_path: source.and_then(|c| c.external_path.clone()),
            }
        });
        Ok(Some(CheckpointingStatistics::from_completed(
            history, restored,
        )))
    }
}

impl WebMonitorBackend for DistributedBackend {
    async fn overview(&self) -> Result<ClusterOverview> {
        self.client.cluster_overview().await
    }

    async fn taskmanager_ids(&self) -> Result<Option<Vec<String>>> {
        Ok(Some(
            self.taskmanagers()
                .await?
                .into_iter()
                .map(|tm| tm.resource_id.resource_id)
                .collect(),
        ))
    }

    async fn taskmanagers(&self) -> Result<Vec<RegisteredTaskExecutor>> {
        self.client.list_task_executors().await
    }

    async fn taskmanager_locations(&self) -> Result<Vec<(String, String)>> {
        Ok(self
            .taskmanagers()
            .await?
            .into_iter()
            .map(|tm| (tm.resource_id.resource_id, tm.rpc_address))
            .collect())
    }

    async fn job_restarts(&self, id: JobID) -> Result<u32> {
        Ok(self.client.query_job_status(id).await?.failover_count)
    }

    async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        self.client.list_jobs().await
    }

    async fn job_details(&self, id: JobID) -> Result<Option<JobDetailsInfo>> {
        let job = self.find_job(id).await?;
        let metadata = self.metadata.lock().await;
        let metadata = metadata.get(&id);
        Ok(job.map(|job| {
            let end_time = if job.status.is_terminal() {
                metadata.and_then(|m| m.end_time).unwrap_or(-1)
            } else {
                -1
            };
            let mut details = JobDetailsInfo::for_job(
                job,
                metadata.map_or(-1, |m| m.parallelism.into()),
                metadata.map_or(-1, |m| m.start_time),
                end_time,
                metadata.and_then(|m| m.graph.as_deref()),
            );
            if let Some((id, name)) = metadata.and_then(|m| m.vertex.as_ref()) {
                details.vertices[0].id = *id;
                details.vertices[0].name.clone_from(name);
            }
            details
        }))
    }

    async fn submit_job(
        &self,
        graph: JobGraph,
        options: JobSubmissionOptions,
    ) -> Result<Option<JobID>> {
        // The native counter RPC only takes a DistributedJobSpec. A general
        // JobGraph must go to a dispatcher that can actually execute it.
        let Some(dispatcher) = &self.dispatcher else {
            return Ok(None);
        };
        if options.from_savepoint.is_some()
            || options.step_delay_ms.is_some()
            || options.dynamic_properties.is_some_and(|p| !p.is_empty())
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "DispatcherGateway cannot apply restore paths, step delays or dynamic properties",
            ));
        }
        let id = graph.job_id;
        let start_time = now_ms();
        dispatcher
            .submit_job(graph.clone(), Duration::from_secs(10))
            .await?;
        self.metadata.lock().await.insert(
            id,
            JobMetadata {
                parallelism: required_slots(&graph),
                vertex: None,
                graph: Some(Arc::new(graph)),
                start_time,
                end_time: None,
            },
        );
        Ok(Some(id))
    }

    async fn job_graph(&self, id: JobID) -> Result<Option<Arc<JobGraph>>> {
        let graph = self
            .metadata
            .lock()
            .await
            .get(&id)
            .and_then(|m| m.graph.clone());
        if graph.is_some() && self.find_job(id).await?.is_none() {
            return Ok(None);
        }
        Ok(graph)
    }

    async fn taskmanager_log(&self, id: &str) -> Result<Option<String>> {
        let worker = self
            .taskmanagers()
            .await?
            .into_iter()
            .find(|tm| tm.resource_id.resource_id == id);
        Ok(worker.map(|tm| {
            format!(
                "{} TaskManager {id} registered, {} of {} slots free\n",
                now_ms(),
                tm.free_slots,
                tm.num_slots
            )
        }))
    }

    async fn job_checkpoints(&self, id: JobID) -> Result<Option<CheckpointingStatistics>> {
        self.job_checkpoints_for_vertices(id, &[]).await
    }

    async fn trigger_savepoint(
        &self,
        id: JobID,
        target_directory: Option<String>,
        cancel_job: bool,
        drain: bool,
    ) -> Result<Option<CheckpointInfo>> {
        if self.find_job(id).await?.is_none() {
            return Ok(None);
        }
        if target_directory
            .as_deref()
            .is_some_and(|dir| dir.contains("://") && !dir.starts_with("file:///"))
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "Expected a local target-directory",
            ));
        }
        let target = target_directory.map(Into::into);
        let saved = if cancel_job {
            self.client.stop_with_savepoint(id, target, drain).await?
        } else {
            self.client.trigger_savepoint(id, target).await?
        };
        Ok(Some(saved))
    }

    async fn cancel_job(&self, id: JobID) -> Result<Option<()>> {
        if let Some(dispatcher) = &self.dispatcher {
            if self.find_job(id).await?.is_none() {
                return Ok(None);
            }
            dispatcher.cancel_job(id, Duration::from_secs(10)).await?;
            return Ok(Some(()));
        }
        match self.client.cancel_job(id).await {
            Ok(()) => Ok(Some(())),
            Err(CancelJobError::NotFound(_)) => Ok(None),
            Err(CancelJobError::Operation(error)) => Err(error),
        }
    }
}
