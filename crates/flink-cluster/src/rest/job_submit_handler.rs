use super::{ClusterRestBackend, SessionSettings};
use crate::{
    ha::HaSession,
    jvm_worker_execution::{JvmBarriers, JvmExecution},
    savepoint_restore_settings::{load_initial_state, PendingJob, PendingRestores},
    yarn_session_entrypoint::YarnWorkers,
    JobGraphExecution, JobGraphLoader,
};
use flink_core::JobID;
use flink_runtime_control::{
    DistributedClusterClient, DistributedJobReport, ExecutionState, JobGraph, JobStatus,
    RegisteredTaskExecutor, StopMode, StreamingReport,
};
use flink_runtime_web::{
    CheckpointInfo, CheckpointingStatistics, ClusterOverview, JobDetailsInfo, JobSubmissionOptions,
    JobSummary, JobVertexInfo, WebMonitorBackend,
};
use flink_state::CheckpointType;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, OnceLock, RwLock},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    sync::{Mutex, MutexGuard},
    task::JoinSet,
    time::{sleep, timeout, Instant},
};

const DEFAULT_TARGET_COUNT: u64 = 100_000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum SubmissionKind {
    Session,
    Application,
    Recovery,
}

#[derive(Serialize)]
pub(super) struct Submission {
    job_id: JobID,
    status: JobStatus,
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

struct Job {
    plan: JobGraphExecution,
    started: i64,
    initial: Option<(u64, CheckpointType)>,
    ha: Option<HaSession>,
    terminal: OnceLock<(Result<DistributedJobReport>, i64)>,
}

impl AsRef<JobGraphExecution> for Job {
    fn as_ref(&self) -> &JobGraphExecution {
        &self.plan
    }
}

impl Job {
    fn clear_persisted(&self, status: JobStatus) {
        if let Some(ha) = self.ha.as_ref().filter(|_| status.is_globally_terminal()) {
            let id = self.plan.graph.job_id;
            if let Err(error) = ha.remove(id) {
                tracing::error!(job = %id, %error, "Failed to remove terminal HA job");
            }
        }
    }

    async fn source_report(
        &self,
        client: &DistributedClusterClient,
    ) -> Result<DistributedJobReport> {
        let mut report = client.query_job_status(self.plan.graph.job_id).await?;
        report
            .completed_checkpoints
            .retain(|id| Some(*id) != self.initial.map(|(id, _)| id));
        Ok(report)
    }

    fn status(&self, physical: JobStatus) -> JobStatus {
        match self.terminal.get() {
            Some((Err(_), _)) => JobStatus::Failed,
            Some((Ok(report), _)) => report.status,
            // A worker failure cancels its physical source to release slots.
            // Don't report that internal cancellation as a user cancellation.
            None if physical.is_terminal() && self.plan.has_jvm_worker_vertices() => {
                JobStatus::Running
            }
            None => physical,
        }
    }

    async fn report(&self, client: &DistributedClusterClient) -> Result<DistributedJobReport> {
        if let Some((report, _)) = self.terminal.get() {
            return report
                .as_ref()
                .cloned()
                .map_err(|e| RhError::new(e.code(), &e.message));
        }
        let mut report = self.source_report(client).await?;
        if self.plan.has_jvm_worker_vertices() {
            // Only the supervisor may complete this job. A status poll must
            // neither execute user code twice nor expose the counter partials.
            report.outputs.clear();
            if report.status.is_terminal() {
                report.status = JobStatus::Running;
            }
            return Ok(report);
        }
        if report.status.is_terminal() {
            return self
                .terminal
                .get_or_init(|| {
                    self.plan.finish(&mut report);
                    self.clear_persisted(report.status);
                    (Ok(report), now())
                })
                .0
                .as_ref()
                .cloned()
                .map_err(|e| RhError::new(e.code(), &e.message));
        }
        Ok(report)
    }

    async fn run_jvm(
        self: &Arc<Self>,
        client: &DistributedClusterClient,
        execution: JvmExecution,
    ) -> Result<DistributedJobReport> {
        let barriers = execution.barriers.clone();
        let mut worker = execution.start(self.clone())?;
        let failed = |e| RhError::new(ErrorCode::State, format!("JVM task failed: {e}"));
        let mut report = tokio::select! {
            result = &mut worker.result => {
                result.map_err(failed)??;
                return Err(RhError::new(ErrorCode::State, "JVM task ended before its source"));
            }
            report = self.poll(client, Some(&barriers)) => report,
        };
        if report.status == JobStatus::Finished && report.stop_mode != Some(StopMode::Suspend) {
            barriers.finish(std::mem::take(&mut report.outputs));
            report.outputs = (&mut worker.result).await.map_err(failed)??;
        } else {
            report.outputs.clear();
        }
        Ok(report)
    }

    async fn poll(
        &self,
        client: &DistributedClusterClient,
        jvm: Option<&JvmBarriers>,
    ) -> DistributedJobReport {
        let mut last = Instant::now();
        let interval = self
            .plan
            .checkpoint
            .as_ref()
            .map(|c| Duration::from_millis(c.interval_ms));
        let poll = Duration::from_millis(100).min(interval.unwrap_or(Duration::MAX));
        loop {
            sleep(poll).await;
            let result = if jvm.is_some() {
                self.source_report(client).await
            } else {
                self.report(client).await
            };
            match result {
                Ok(report) if report.status.is_terminal() => return report,
                Err(e) => {
                    tracing::warn!(error = %e, "JobGraph status query failed");
                    continue;
                }
                _ => {}
            }
            if let Some(barriers) = jvm.filter(|_| self.plan.has_timers()) {
                // A live prefix is advisory. Barriers and final results always
                // carry authoritative positions, even if a poll was missed.
                if let Ok(Some(position)) =
                    client.query_source_position(self.plan.graph.job_id).await
                {
                    barriers.progress(position);
                }
            }
            if interval.is_some_and(|period| last.elapsed() >= period) {
                let limit = self
                    .plan
                    .checkpoint
                    .as_ref()
                    .and_then(|c| c.timeout_ms)
                    .unwrap_or(10_000);
                let result = timeout(
                    Duration::from_millis(limit),
                    client.trigger_checkpoint(self.plan.graph.job_id),
                )
                .await;
                if !matches!(result, Ok(Ok(_))) {
                    tracing::warn!(job = %self.plan.graph.job_id, ?result, "periodic checkpoint failed");
                }
                last = Instant::now();
            }
        }
    }
}

pub(super) struct JobSubmitHandler {
    client: DistributedClusterClient,
    monitor: ClusterRestBackend,
    accepts_submissions: bool,
    jobs: RwLock<HashMap<JobID, Arc<Job>>>,
    // Serialize registration with preparing/consuming a job-specific restore.
    tasks: Mutex<JoinSet<()>>,
    restores: Option<PendingRestores>,
    workers: Option<Arc<YarnWorkers>>,
    settings: SessionSettings,
}

impl JobSubmitHandler {
    pub(super) fn new(
        client: DistributedClusterClient,
        restores: Option<PendingRestores>,
        workers: Option<Arc<YarnWorkers>>,
        accepts_submissions: bool,
        settings: SessionSettings,
    ) -> Self {
        Self {
            monitor: ClusterRestBackend::new(client.clone()),
            client,
            accepts_submissions,
            jobs: RwLock::default(),
            tasks: Mutex::new(JoinSet::new()),
            restores,
            workers,
            settings,
        }
    }

    pub(super) fn recover(self: &Arc<Self>) -> Result<JoinSet<()>> {
        let mut recovery = JoinSet::new();
        if let Some(ha) = &self.settings.ha {
            // Enumerate before opening REST admission. New submissions will
            // publish their own files and must never enter this recovery set.
            for path in ha.jobs()? {
                let handler = self.clone();
                let ha = ha.clone();
                recovery.spawn(async move {
                    match handler.recover_job(&ha, &path).await {
                        Ok(job) => tracing::info!(job = %job.job_id, "Recovered HA job"),
                        Err(error) => tracing::error!(file = %path.display(), %error, "HA job recovery failed, keeping persisted graph"),
                    }
                });
            }
        }
        Ok(recovery)
    }

    async fn recover_job(&self, ha: &HaSession, path: &Path) -> Result<Submission> {
        // A transient refusal during leader promotion must not strand a
        // previously accepted job until the next JobManager restart.
        loop {
            if self.check_admission().is_ok() {
                let file = ha.load(path)?;
                let plan = JobGraphExecution::new(
                    file,
                    DEFAULT_TARGET_COUNT,
                    self.settings.step_delay_ms,
                )?;
                match self.submit(plan, SubmissionKind::Recovery).await {
                    Err(e) if e.code() == ErrorCode::Backpressure => {}
                    result => return result,
                }
            }
            sleep(Duration::from_millis(500)).await;
        }
    }

    /// Keep the registration lock from the successful overview through
    /// deployment so two recoveries cannot both claim the same slots.
    async fn wait_for_slots(&self, slots: u32) -> Result<MutexGuard<'_, JoinSet<()>>> {
        timeout(Duration::from_secs(20), async {
            loop {
                let tasks = self.tasks.lock().await;
                if self
                    .client
                    .cluster_overview()
                    .await
                    .is_ok_and(|o| o.slots_available >= u64::from(slots))
                {
                    break tasks;
                }
                drop(tasks);
                sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .map_err(|_| {
            RhError::new(
                ErrorCode::State,
                format!("timed out waiting for {slots} TaskManager slots"),
            )
        })
    }

    pub(super) fn check_admission(&self) -> Result<()> {
        crate::memory::check_job_admission(self.settings.rss_guard.as_deref())
    }

    pub(super) async fn submit_json(&self, body: &[u8]) -> Result<Submission> {
        self.check_admission()?;
        if !self.accepts_submissions {
            return Err(RhError::new(
                ErrorCode::State,
                "application cluster already has a bound JobGraph",
            ));
        }
        let file = JobGraphLoader::from_bytes(body)?;
        let plan = JobGraphExecution::new(file, DEFAULT_TARGET_COUNT, self.settings.step_delay_ms)?;
        self.submit(plan, SubmissionKind::Session).await
    }

    pub(super) async fn submit(
        &self,
        plan: JobGraphExecution,
        kind: SubmissionKind,
    ) -> Result<Submission> {
        let job_id = plan.graph.job_id;
        let application = kind == SubmissionKind::Application;
        let mut tasks = if kind == SubmissionKind::Recovery {
            self.wait_for_slots(plan.required_slots()).await?
        } else {
            self.tasks.lock().await
        };
        // Pressure can change while another submission holds the lock.
        self.check_admission()?;
        while tasks.try_join_next().is_some() {}
        if self.job(job_id).is_some() {
            return Err(RhError::new(ErrorCode::State, "job already submitted"));
        }
        let execution = plan
            .has_jvm_worker_vertices()
            .then(|| {
                JvmExecution::new(
                    &plan,
                    self.settings.jvm_worker_max_restarts,
                    self.settings.jvm_worker_heap_mb,
                )
            })
            .transpose()?;
        let ha = self.settings.ha.as_ref();
        let mut initial = None;
        let streaming = plan.streaming_pipeline.is_some() && self.restores.is_some();
        if !application
            && (plan.restore_savepoint_path.is_some()
                || execution.is_some()
                || ha.is_some()
                || streaming)
        {
            let pending = self.restores.as_ref().ok_or_else(|| {
                RhError::new(
                    ErrorCode::Config,
                    "restore or JVM execution requires a local standalone JobManager",
                )
            })?;
            let snapshot = load_initial_state(&plan).await?;
            initial = snapshot
                .as_ref()
                .map(|(kind, saved)| (saved.checkpoint_id, *kind));
            if let Some(ha) = ha.filter(|_| kind == SubmissionKind::Session) {
                // Publish before dispatch, so even a crash before the
                // submission response cannot orphan a running deployment.
                ha.save(&plan)?;
            }
            if snapshot.is_some() || execution.is_some() || ha.is_some() || streaming {
                pending.lock().unwrap().insert(
                    job_id,
                    PendingJob {
                        streaming,
                        ha: ha.cloned(),
                        initial: snapshot.map(|(_, saved)| saved),
                        barriers: execution.as_ref().map(|jvm| jvm.barriers.clone()),
                    },
                );
            }
        }
        let started = now();
        let result = match &self.workers {
            Some(workers) => workers.submit(&self.client, &plan).await,
            None => plan.submit(&self.client).await,
        };
        if let Some(pending) = &self.restores {
            pending.lock().unwrap().remove(&job_id);
        }
        if let Err(error) = result {
            if let Some(ha) = ha.filter(|_| kind == SubmissionKind::Session) {
                ha.remove(job_id)?;
            }
            if let Some(workers) = &self.workers {
                let _ = workers.release_idle(&self.client).await;
            }
            return Err(error);
        }
        let job = Arc::new(Job {
            plan,
            started,
            initial,
            terminal: OnceLock::new(),
            ha: ha.cloned(),
        });
        self.jobs.write().unwrap().insert(job_id, job.clone());
        let (running, client, workers) = (job.clone(), self.client.clone(), self.workers.clone());
        let release = async move |client: &DistributedClusterClient| {
            if let Some(workers) = workers.filter(|_| !application) {
                if let Err(error) = workers.release_idle(client).await {
                    tracing::warn!(%error, "failed to release idle TaskManagers");
                }
            }
        };
        if let Some(execution) = execution {
            tasks.spawn(async move {
                let result = running.run_jvm(&client, execution).await;
                if let Err(error) = &result {
                    tracing::warn!(job = %job_id, %error, "JVM job failed");
                    // Wait for remote cancellation and slot release before
                    // exposing the error. The source may already be finished.
                    let _ = client.cancel_job(job_id).await;
                }
                running.clear_persisted(
                    result
                        .as_ref()
                        .map_or(JobStatus::Failed, |report| report.status),
                );
                let _ = running.terminal.set((result, now()));
                release(&client).await;
            });
        } else {
            tasks.spawn(async move {
                running.poll(&client, None).await;
                release(&client).await;
            });
        }
        let status = job.report(&self.client).await?.status;
        Ok(Submission { job_id, status })
    }

    fn job(&self, id: JobID) -> Option<Arc<Job>> {
        self.jobs.read().unwrap().get(&id).cloned()
    }

    #[cfg(test)]
    pub(super) fn submitted_step_delay_ms(&self, id: JobID) -> Option<u64> {
        self.job(id).map(|job| job.plan.spec.step_delay_ms)
    }

    pub(super) async fn shutdown(&self) {
        self.tasks.lock().await.shutdown().await;
    }

    pub(super) async fn report(&self, id: JobID) -> Result<DistributedJobReport> {
        match self.job(id) {
            Some(job) => job.report(&self.client).await,
            None => self.client.query_job_status(id).await,
        }
    }
}

/// Supply the logical graph and schedule that the counter RPC does not carry.
pub(super) struct GraphBackend(pub Arc<JobSubmitHandler>);

impl WebMonitorBackend for GraphBackend {
    async fn submit_job(
        &self,
        graph: JobGraph,
        options: JobSubmissionOptions,
    ) -> Result<Option<JobID>> {
        self.0.check_admission()?;
        if !self.0.accepts_submissions {
            return Ok(None);
        }
        let plan = JobGraphExecution::from_job_graph(
            graph,
            &options,
            DEFAULT_TARGET_COUNT,
            self.0.settings.step_delay_ms,
        )?;
        let submission = self.0.submit(plan, SubmissionKind::Session).await?;
        Ok(Some(submission.job_id))
    }

    async fn overview(&self) -> Result<ClusterOverview> {
        let mut overview = self.0.monitor.overview().await?;
        if self
            .0
            .jobs
            .read()
            .unwrap()
            .values()
            .any(|job| job.plan.has_jvm_worker_vertices())
        {
            // The physical job may have released its slots while the logical
            // job is still draining, or after the JVM failed.
            overview.jobs_running = 0;
            overview.jobs_cancelled = 0;
            overview.jobs_failed = 0;
            overview.jobs_finished = 0;
            for job in self.list_jobs().await? {
                match job.status {
                    JobStatus::Finished => overview.jobs_finished += 1,
                    JobStatus::Canceled | JobStatus::Suspended => overview.jobs_cancelled += 1,
                    JobStatus::Failed => overview.jobs_failed += 1,
                    _ => overview.jobs_running += 1,
                }
            }
        }
        Ok(overview)
    }

    fn legacy_overview(&self) -> bool {
        true
    }

    fn jobmanager_memory_limit_bytes(&self) -> Option<u64> {
        self.0
            .settings
            .rss_guard
            .as_ref()
            .map(|guard| guard.limit_bytes())
    }

    async fn job_graph(&self, id: JobID) -> Result<Option<Arc<JobGraph>>> {
        Ok(self.0.job(id).map(|job| Arc::new(job.plan.graph.clone())))
    }

    fn checkpoint_schedule(&self, id: JobID) -> Option<(u64, u64)> {
        let job = self.0.job(id)?;
        let config = job.plan.checkpoint.as_ref()?;
        Some((config.interval_ms, config.timeout_ms.unwrap_or(10_000)))
    }

    async fn job_restarts(&self, id: JobID) -> Result<u32> {
        self.0.monitor.job_restarts(id).await
    }

    async fn taskmanager_locations(&self) -> Result<Vec<(String, String)>> {
        self.0.monitor.taskmanager_locations().await
    }

    async fn taskmanagers(&self) -> Result<Vec<RegisteredTaskExecutor>> {
        self.0.monitor.taskmanagers().await
    }

    async fn taskmanager_ids(&self) -> Result<Option<Vec<String>>> {
        self.0.monitor.taskmanager_ids().await
    }

    async fn taskmanager_log(&self, id: &str) -> Result<Option<String>> {
        self.0.monitor.taskmanager_log(id).await
    }

    async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        let mut jobs = self.0.monitor.list_jobs().await?;
        for summary in &mut jobs {
            let Some(job) = self.0.job(summary.job_id) else {
                continue;
            };
            summary.status = job.status(summary.status);
            if let Some((initial, _)) = job.initial {
                if summary
                    .latest_checkpoint
                    .as_ref()
                    .is_some_and(|c| c.checkpoint_id == initial)
                {
                    summary.latest_checkpoint = None;
                }
            }
        }
        Ok(jobs)
    }

    async fn job_details(&self, id: JobID) -> Result<Option<JobDetailsInfo>> {
        let mut details = self.0.monitor.job_details(id).await?;
        if let (Some(details), Some(job)) = (&mut details, self.0.job(id)) {
            details.state = job.status(details.state);
            let status = match details.state {
                JobStatus::Failed => ExecutionState::Failed,
                JobStatus::Running => ExecutionState::Running,
                _ => details.vertices[0].status,
            };
            details.vertices = job
                .plan
                .graph
                .vertices
                .iter()
                .map(|v| JobVertexInfo {
                    id: v.id,
                    name: v.name.clone(),
                    parallelism: v.parallelism.into(),
                    status,
                })
                .collect();
            details.start_time = job.started;
            if details.state.is_terminal() {
                if job.terminal.get().is_none() {
                    job.report(&self.0.client).await?;
                }
                details.end_time = job.terminal.get().map_or(-1, |(_, time)| *time);
            }
            details.duration =
                (job.terminal.get().map_or_else(now, |(_, time)| *time) - job.started).max(0);
        }
        Ok(details)
    }

    async fn streaming_report(&self, id: JobID) -> Result<Option<StreamingReport>> {
        let Some(job) = self
            .0
            .job(id)
            .filter(|j| j.plan.streaming_pipeline.is_some())
        else {
            return Ok(None);
        };
        Ok(job.report(&self.0.client).await?.streaming)
    }

    async fn trigger_checkpoint(&self, id: JobID) -> Result<Option<u64>> {
        self.0.client.trigger_checkpoint(id).await.map(Some)
    }

    async fn job_checkpoints(&self, id: JobID) -> Result<Option<CheckpointingStatistics>> {
        let Some(job) = self.0.job(id) else {
            return self.0.monitor.job_checkpoints(id).await;
        };
        let mut stats = self
            .0
            .monitor
            .job_checkpoints_for_vertices(id, &job.plan.checkpoint_vertices())
            .await?;
        if let (Some(stats), Some((initial, kind))) = (&mut stats, job.initial) {
            // The store presents both types as a recovery checkpoint. Retain the
            // persisted type for this restore, but not for a later failover.
            if let Some(restored) = &mut stats.latest.restored {
                if u64::try_from(restored.id) == Ok(initial) {
                    restored.is_savepoint = kind.is_savepoint();
                }
            }
            stats.history.retain(|c| c.id != initial);
            stats.counts.total = stats.history.len() as u64;
            stats.counts.completed = stats.counts.total;
            stats.latest.completed = stats.history.iter().find(|c| !c.is_savepoint).cloned();
        }
        Ok(stats)
    }

    async fn trigger_savepoint(
        &self,
        id: JobID,
        target_directory: Option<String>,
        cancel_job: bool,
        drain: bool,
    ) -> Result<Option<CheckpointInfo>> {
        self.0
            .monitor
            .trigger_savepoint(id, target_directory, cancel_job, drain)
            .await
    }

    async fn cancel_job(&self, id: JobID) -> Result<Option<()>> {
        let canceled = self.0.monitor.cancel_job(id).await?;
        if let (Some(()), Some(job)) = (canceled, self.0.job(id)) {
            job.clear_persisted(JobStatus::Canceled);
        }
        Ok(canceled)
    }
}
