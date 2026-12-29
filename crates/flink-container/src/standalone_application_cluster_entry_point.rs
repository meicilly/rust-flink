use crate::{
    config,
    services::{ApplicationMonitor, Services},
    ApplicationStatus, EntryPointConfig, JobGraphSource, StandaloneApplicationClusterConfiguration,
    StandaloneSessionClusterEntryPoint,
};
use flink_cluster::{JobGraphExecution, JobGraphLoader, SerializedJobGraph};
use flink_core::JobID;
use flink_runtime_control::{
    DistributedClusterClient, DistributedJobReport, DistributedJobSpec, JobGraph, JobStatus,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{net::SocketAddr, path::Path};
use tokio::sync::watch;

pub struct StandaloneApplicationClusterEntryPoint {
    cluster: StandaloneSessionClusterEntryPoint,
    job_id: JobID,
    terminal: watch::Receiver<Option<DistributedJobReport>>,
}

/// The standalone job entry point runs one bound application.
pub type StandaloneJobClusterEntryPoint = StandaloneApplicationClusterEntryPoint;

impl StandaloneApplicationClusterEntryPoint {
    pub async fn start_with_configuration(
        config: StandaloneApplicationClusterConfiguration,
    ) -> Result<Self> {
        match config.job_graph {
            Some(JobGraphSource::File(path)) => {
                Self::start_with_job_graph_file(config.entry_point, path).await
            }
            Some(JobGraphSource::Json(json)) => {
                Self::start_with_job_graph_json(config.entry_point, &json).await
            }
            None => Self::start(config.entry_point).await,
        }
    }

    pub async fn start_with_job_graph_file(
        config: EntryPointConfig,
        path: impl AsRef<Path>,
    ) -> Result<Self> {
        Self::start_with_serialized_job_graph(config, JobGraphLoader::from_file(path)?).await
    }

    pub async fn start_with_job_graph_json(config: EntryPointConfig, json: &str) -> Result<Self> {
        Self::start_with_serialized_job_graph(config, JobGraphLoader::from_json(json)?).await
    }

    /// Retain the original generated application when no graph is selected.
    pub async fn start(config: EntryPointConfig) -> Result<Self> {
        let spec = DistributedJobSpec {
            job_id: config.job_id.unwrap_or_default(),
            name: config.job_name.clone(),
            parallelism: config.parallelism,
            target_count: config.target_count,
            step_delay_ms: config.step_delay_ms,
        };
        Self::start_with_job_graph(config, spec.job_graph()).await
    }

    pub async fn start_with_job_graph(config: EntryPointConfig, graph: JobGraph) -> Result<Self> {
        Self::start_with_serialized_job_graph(config, SerializedJobGraph::from_job_graph(&graph)?)
            .await
    }

    pub async fn start_with_serialized_job_graph(
        mut config: EntryPointConfig,
        mut graph: SerializedJobGraph,
    ) -> Result<Self> {
        if matches!((config.job_id, graph.job_id), (Some(a), Some(b)) if a != b) {
            return Err(config::invalid(
                "job.id conflicts with the application graph",
            ));
        }
        graph.job_id = graph.job_id.or(config.job_id);
        graph.parallelism.get_or_insert(config.parallelism);
        config.restore_savepoint_path = config
            .restore_savepoint_path
            .or(graph.restore_savepoint_path);
        graph.restore_savepoint_path = config.restore_savepoint_path.clone();
        graph.allow_non_restored_state |= config.allow_non_restored_state;
        let plan = JobGraphExecution::new(graph, config.target_count, config.step_delay_ms)?;
        let job_id = plan.job_graph().job_id;
        let services = Services::start(&config, Some(plan)).await?;
        let (sender, terminal) = watch::channel(None);
        let monitor = ApplicationMonitor {
            job_id,
            terminal: sender,
            auto_shutdown: config.shutdown_on_job_finish,
        };
        Ok(Self {
            cluster: StandaloneSessionClusterEntryPoint::supervise(services, Some(monitor)),
            job_id,
            terminal,
        })
    }

    pub fn job_id(&self) -> JobID {
        self.job_id
    }

    pub fn rpc_addr(&self) -> SocketAddr {
        self.cluster.rpc_addr()
    }

    pub fn rest_addr(&self) -> SocketAddr {
        self.cluster.rest_addr()
    }

    pub fn client(&self) -> &DistributedClusterClient {
        self.cluster.client()
    }

    pub async fn health_probe(&self) -> bool {
        self.cluster.health_probe().await
    }

    pub async fn readiness_probe(&self) -> bool {
        self.health_probe().await && matches!(self.job_status().await, Ok(JobStatus::Running))
    }

    pub async fn job_status(&self) -> Result<JobStatus> {
        if let Some(report) = self.terminal.borrow().as_ref() {
            return Ok(report.status);
        }
        match self.client().query_job_status(self.job_id).await {
            Ok(report) => Ok(report.status),
            // Automatic shutdown can close the connection during the query.
            Err(error) => self
                .terminal
                .borrow()
                .as_ref()
                .map(|r| r.status)
                .ok_or(error),
        }
    }

    /// The terminal report remains available after automatic shutdown.
    pub async fn wait_for_job(&self) -> Result<DistributedJobReport> {
        let mut terminal = self.terminal.clone();
        let report = terminal.wait_for(Option::is_some).await.map_err(|_| {
            RhError::new(ErrorCode::State, "application stopped without a job result")
        })?;
        Ok(report.as_ref().unwrap().clone())
    }

    pub async fn wait_for_termination(&mut self) -> Result<ApplicationStatus> {
        self.cluster.wait_for_termination().await
    }

    pub async fn run_until_stopped(&mut self) -> Result<ApplicationStatus> {
        self.cluster.run_until_stopped().await
    }

    pub async fn shutdown(&mut self) -> Result<ApplicationStatus> {
        self.cluster.shutdown().await
    }
}
