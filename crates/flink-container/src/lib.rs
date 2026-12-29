//! Standalone session and single-application entry points. Both expose a
//! fenced TCP control plane and a Flink v1 WebMonitor on the bound ports.
//!
//! The `flink-container` executable reads TOML, then FLINK_* variables and
//! command-line options. For example, `--execution-mode application
//! --rpc-addr 127.0.0.1:0 --rest-addr 127.0.0.1:0 --parallelism 2` starts
//! a counter application with two local slots and dynamically assigned ports.
//! Use `--job-graph plan.json` or `--job-graph-json '{...}'` to run a custom DAG.
//! Equivalent keys are `application.job-graph-file`, `application.job-graph-json`,
//! `FLINK_JOB_GRAPH_FILE` and `FLINK_JOB_GRAPH_JSON`.
mod config;
mod services;
mod standalone_application_cluster_entry_point;
pub use standalone_application_cluster_entry_point::{
    StandaloneApplicationClusterEntryPoint, StandaloneJobClusterEntryPoint,
};
#[cfg(test)]
mod tests;

pub use config::{
    EntryPointConfig, ExecutionMode, JobGraphSource, StandaloneApplicationClusterConfiguration,
};
use flink_runtime_control::{DistributedClusterClient, JobStatus};
use rh_common_error::{ErrorCode, Result, RhError};
use services::{ApplicationMonitor, Services};
use std::net::SocketAddr;
use tokio::{sync::oneshot, task::JoinHandle};

/// Flink's ApplicationStatus and corresponding process exit codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApplicationStatus {
    Succeeded,
    Canceled,
    Failed,
    Unknown,
}

impl ApplicationStatus {
    pub fn process_exit_code(self) -> i32 {
        match self {
            Self::Succeeded | Self::Canceled => 0,
            Self::Failed => 1443,
            Self::Unknown => 1445,
        }
    }
}

impl From<JobStatus> for ApplicationStatus {
    fn from(status: JobStatus) -> Self {
        match status {
            JobStatus::Finished => Self::Succeeded,
            JobStatus::Canceled => Self::Canceled,
            JobStatus::Failed => Self::Failed,
            _ => Self::Unknown,
        }
    }
}

/// A running cluster. Dropping the handle also signals its supervisor to stop.
pub struct StandaloneSessionClusterEntryPoint {
    rpc_addr: SocketAddr,
    rest_addr: SocketAddr,
    client: DistributedClusterClient,
    stop: Option<oneshot::Sender<()>>,
    supervisor: JoinHandle<Result<ApplicationStatus>>,
    exit: Option<ApplicationStatus>,
}

impl StandaloneSessionClusterEntryPoint {
    pub async fn start(config: EntryPointConfig) -> Result<Self> {
        let services = Services::start(&config, None).await?;
        Ok(Self::supervise(services, None))
    }

    fn supervise(services: Services, application: Option<ApplicationMonitor>) -> Self {
        let (stop, receiver) = oneshot::channel();
        let rpc_addr = services.rpc.rpc_addr();
        let rest_addr = services.rest.local_addr();
        tracing::info!(%rpc_addr, %rest_addr, "Standalone cluster ready");
        Self {
            rpc_addr,
            rest_addr,
            client: services.rpc.client().clone(),
            stop: Some(stop),
            supervisor: tokio::spawn(services.run(application, receiver)),
            exit: None,
        }
    }

    pub fn rpc_addr(&self) -> SocketAddr {
        self.rpc_addr
    }

    pub fn rest_addr(&self) -> SocketAddr {
        self.rest_addr
    }

    pub fn client(&self) -> &DistributedClusterClient {
        &self.client
    }

    pub async fn health_probe(&self) -> bool {
        !self.supervisor.is_finished() && services::probe(&self.client, self.rest_addr).await
    }

    /// External workers may register after the session becomes ready.
    pub async fn readiness_probe(&self) -> bool {
        self.health_probe().await
    }

    pub async fn shutdown(&mut self) -> Result<ApplicationStatus> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.wait_for_termination().await
    }

    pub async fn wait_for_termination(&mut self) -> Result<ApplicationStatus> {
        if let Some(status) = self.exit {
            return Ok(status);
        }
        let result = (&mut self.supervisor)
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))
            .and_then(|result| result);
        self.exit = Some(*result.as_ref().unwrap_or(&ApplicationStatus::Failed));
        result
    }

    pub async fn run_until_stopped(&mut self) -> Result<ApplicationStatus> {
        tokio::select! {
            result = self.wait_for_termination() => result,
            signal = flink_cluster::shutdown_signal() => {
                let result = self.shutdown().await;
                signal.and(result)
            }
        }
    }
}
