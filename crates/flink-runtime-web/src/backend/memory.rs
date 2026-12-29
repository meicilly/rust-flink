use super::super::{
    dto::now_ms, graph::required_slots, BackPressureSample, CheckpointInfo, CheckpointStatistics,
    CheckpointingStatistics, ClusterOverview, JobDetailsInfo, JobID, JobStatus,
    JobSubmissionOptions, JobSummary, RestoredCheckpoint, StopMode, WebMonitorBackend,
};
use super::log::{known_taskmanager, EventLog};
use flink_core::JobVertexID;
use flink_runtime_control::{JobGraph, SnapshotKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};
use tokio::sync::Mutex;

/// A deterministic, shareable test backend. Locations describe simulated
/// snapshots. No files are written and no worker processes are started.
#[derive(Clone)]
pub struct InMemoryBackend {
    taskmanagers: usize,
    slots_total: u64,
    state: Arc<Mutex<State>>,
}

#[derive(Default)]
struct State {
    jobs: BTreeMap<JobID, Job>,
    events: EventLog,
}

struct Job {
    summary: JobSummary,
    graph: Option<Arc<JobGraph>>,
    options: JobSubmissionOptions,
    backpressure: HashMap<JobVertexID, BackPressureSample>,
    parallelism: u32,
    start_time: i64,
    end_time: i64,
    history: Vec<CheckpointStatistics>,
    stop_mode: Option<StopMode>,
}

impl Job {
    fn new(job_id: JobID, name: String, parallelism: u32) -> Self {
        Self {
            summary: JobSummary {
                job_id,
                name,
                status: JobStatus::Running,
                latest_checkpoint: None,
                latest_savepoint: None,
            },
            graph: None,
            options: JobSubmissionOptions::default(),
            backpressure: HashMap::new(),
            parallelism,
            start_time: now_ms(),
            end_time: -1,
            history: Vec::new(),
            stop_mode: None,
        }
    }

    fn details(&self) -> JobDetailsInfo {
        JobDetailsInfo::for_job(
            self.summary.clone(),
            self.parallelism.into(),
            self.start_time,
            self.end_time,
            self.graph.as_deref(),
        )
    }

    fn ensure_running(&self) -> Result<()> {
        if self.summary.status != JobStatus::Running {
            return Err(RhError::new(ErrorCode::State, "Job is not running"));
        }
        Ok(())
    }

    fn finish(&mut self, status: JobStatus) {
        self.summary.status = status;
        self.end_time = now_ms();
    }

    fn snapshot(&mut self, target: Option<&str>, synchronous_stop: bool) -> Result<CheckpointInfo> {
        self.ensure_running()?;
        let trigger = now_ms();
        let checkpoint_id = self.history.len() as u64 + 1;
        let id = self.summary.job_id;
        let external_pointer = match target {
            Some(dir) => format!(
                "{}/savepoint-{id}-{checkpoint_id}",
                dir.trim_end_matches('/')
            ),
            None => format!("checkpoint://{id}/{checkpoint_id}"),
        };
        let info = CheckpointInfo {
            checkpoint_id,
            external_pointer,
        };
        let kind = if synchronous_stop {
            SnapshotKind::SyncSavepoint
        } else if target.is_some() {
            SnapshotKind::Savepoint
        } else {
            SnapshotKind::Checkpoint
        };
        self.history.push(CheckpointStatistics::completed(
            &info,
            kind,
            trigger,
            now_ms(),
        ));
        if target.is_some() {
            self.summary.latest_savepoint = Some(info.clone());
        } else {
            self.summary.latest_checkpoint = Some(info.clone());
        }
        Ok(info)
    }
}

impl InMemoryBackend {
    pub fn new(taskmanagers: usize, slots_total: u64) -> Self {
        Self {
            taskmanagers,
            slots_total,
            state: Arc::default(),
        }
    }

    pub async fn add_job(
        &self,
        job_id: JobID,
        name: impl Into<String>,
        parallelism: u32,
    ) -> Result<()> {
        self.register(Job::new(job_id, name.into(), parallelism))
            .await
    }

    async fn register(&self, job: Job) -> Result<()> {
        let mut state = self.state.lock().await;
        let id = job.summary.job_id;
        if state.jobs.contains_key(&id) {
            return Err(RhError::new(ErrorCode::State, "Job already exists"));
        }
        if job.parallelism == 0 || u64::from(job.parallelism) > self.free_slots(&state.jobs) {
            return Err(RhError::new(
                ErrorCode::Config,
                "Invalid parallelism or insufficient slots",
            ));
        }
        state.events.record(&job.summary, "Submitted");
        state.events.record(&job.summary, "RUNNING");
        state.jobs.insert(id, job);
        Ok(())
    }

    /// Submission settings are retained for the simulated job, never logged.
    pub async fn submission_options(&self, id: JobID) -> Option<JobSubmissionOptions> {
        Some(self.state.lock().await.jobs.get(&id)?.options.clone())
    }

    pub async fn set_backpressure_sample(
        &self,
        id: JobID,
        vertex: JobVertexID,
        sample: BackPressureSample,
    ) -> Result<()> {
        let mut state = self.state.lock().await;
        let job = state
            .jobs
            .get_mut(&id)
            .ok_or_else(|| RhError::new(ErrorCode::State, "Unknown job"))?;
        let info = job
            .details()
            .vertices
            .into_iter()
            .find(|v| v.id == vertex)
            .ok_or_else(|| RhError::new(ErrorCode::State, "Unknown vertex"))?;
        if !sample.valid_for(info.parallelism) {
            return Err(RhError::new(
                ErrorCode::Config,
                "Invalid backpressure sample",
            ));
        }
        job.backpressure.insert(vertex, sample);
        Ok(())
    }

    pub async fn complete_checkpoint(&self, id: JobID) -> Result<CheckpointInfo> {
        self.state
            .lock()
            .await
            .jobs
            .get_mut(&id)
            .ok_or_else(|| RhError::new(ErrorCode::State, "Unknown job"))?
            .snapshot(None, false)
    }

    pub async fn stop_mode(&self, id: JobID) -> Option<StopMode> {
        self.state.lock().await.jobs.get(&id)?.stop_mode
    }

    fn free_slots(&self, jobs: &BTreeMap<JobID, Job>) -> u64 {
        let used: u64 = jobs
            .values()
            .filter(|job| !job.summary.status.is_terminal())
            .map(|job| u64::from(job.parallelism))
            .sum();
        self.slots_total - used
    }
}

impl WebMonitorBackend for InMemoryBackend {
    async fn overview(&self) -> Result<ClusterOverview> {
        let state = self.state.lock().await;
        let mut overview = ClusterOverview {
            taskmanagers: self.taskmanagers,
            slots_total: self.slots_total,
            slots_available: self.free_slots(&state.jobs),
            flink_version: "2.0.0".into(),
            ..Default::default()
        };
        for job in state.jobs.values() {
            match job.summary.status {
                JobStatus::Finished => overview.jobs_finished += 1,
                JobStatus::Canceled | JobStatus::Suspended => overview.jobs_cancelled += 1,
                JobStatus::Failed => overview.jobs_failed += 1,
                _ => overview.jobs_running += 1,
            }
        }
        Ok(overview)
    }

    async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        Ok(self
            .state
            .lock()
            .await
            .jobs
            .values()
            .map(|job| job.summary.clone())
            .collect())
    }

    async fn job_details(&self, job_id: JobID) -> Result<Option<JobDetailsInfo>> {
        Ok(self.state.lock().await.jobs.get(&job_id).map(Job::details))
    }

    async fn submit_job(
        &self,
        graph: JobGraph,
        options: JobSubmissionOptions,
    ) -> Result<Option<JobID>> {
        let id = graph.job_id;
        let mut job = Job::new(id, graph.job_name.clone(), required_slots(&graph));
        job.graph = Some(Arc::new(graph));
        job.options = options;
        self.register(job).await?;
        Ok(Some(id))
    }

    async fn job_graph(&self, id: JobID) -> Result<Option<Arc<JobGraph>>> {
        Ok(self
            .state
            .lock()
            .await
            .jobs
            .get(&id)
            .and_then(|job| job.graph.clone()))
    }

    async fn backpressure_sample(
        &self,
        id: JobID,
        vertex: JobVertexID,
    ) -> Result<Option<BackPressureSample>> {
        Ok(self
            .state
            .lock()
            .await
            .jobs
            .get(&id)
            .and_then(|job| job.backpressure.get(&vertex).cloned()))
    }

    async fn jobmanager_log(&self) -> Result<String> {
        Ok(self.state.lock().await.events.render("JobManager"))
    }

    async fn taskmanager_log(&self, id: &str) -> Result<Option<String>> {
        if !known_taskmanager(id, self.taskmanagers) {
            return Ok(None);
        }
        Ok(Some(
            self.state
                .lock()
                .await
                .events
                .render(&format!("TaskManager {id}")),
        ))
    }

    async fn job_checkpoints(&self, job_id: JobID) -> Result<Option<CheckpointingStatistics>> {
        Ok(self.state.lock().await.jobs.get(&job_id).map(|job| {
            CheckpointingStatistics::from_completed(
                job.history.clone(),
                job.options
                    .from_savepoint
                    .as_ref()
                    .map(|path| RestoredCheckpoint {
                        id: -1,
                        restore_timestamp: job.start_time,
                        is_savepoint: true,
                        external_path: Some(path.clone()),
                    }),
            )
        }))
    }

    async fn trigger_savepoint(
        &self,
        job_id: JobID,
        target_directory: Option<String>,
        cancel_job: bool,
        drain: bool,
    ) -> Result<Option<CheckpointInfo>> {
        let State { jobs, events } = &mut *self.state.lock().await;
        let Some(job) = jobs.get_mut(&job_id) else {
            return Ok(None);
        };
        let saved = job.snapshot(
            Some(target_directory.as_deref().unwrap_or("memory://savepoints")),
            cancel_job,
        )?;
        events.record(&job.summary, "Completed savepoint for");
        if cancel_job {
            job.stop_mode = Some(if drain {
                StopMode::Terminate
            } else {
                StopMode::Suspend
            });
            // Synchronous stop finishes the graph in both modes, as in the JM.
            job.finish(JobStatus::Finished);
            events.record(&job.summary, "FINISHED");
        }
        Ok(Some(saved))
    }

    async fn cancel_job(&self, job_id: JobID) -> Result<Option<()>> {
        let State { jobs, events } = &mut *self.state.lock().await;
        let Some(job) = jobs.get_mut(&job_id) else {
            return Ok(None);
        };
        job.ensure_running()?;
        job.finish(JobStatus::Canceled);
        events.record(&job.summary, "CANCELED");
        Ok(Some(()))
    }
}
