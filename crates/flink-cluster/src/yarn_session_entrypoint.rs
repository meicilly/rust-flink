//! Native counterparts of YarnSessionClusterEntrypoint and
//! YarnApplicationClusterEntryPoint. A session stays available between jobs.
//! An application owns one graph and reports its global outcome to YARN.
mod config;
mod workers;

pub use config::YarnAmEntrypointConfig;
pub use flink_yarn::YarnDeploymentTarget as YarnAmMode;
pub(crate) use workers::YarnWorkers;

use crate::{shutdown_signal, JobGraphExecution, RestServer, StandaloneRpcCluster};
use flink_core::JobID;
use flink_runtime_control::{DistributedClusterClient, DistributedJobReport};
use flink_yarn::{
    AMRMClient, Container, ContainerId, DefaultYarnNodeManagerClientFactory,
    DefaultYarnResourceManagerClientFactory, StaticDelegationTokenProvider, YarnApplicationState,
    YarnNodeManagerClient,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    net::TcpListener,
    sync::{oneshot, watch},
    task::JoinHandle,
    time::sleep,
};

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn state_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::State, message)
}

/// A registered AM. Dropping this handle also signals its supervisor to shut down.
pub struct YarnSessionClusterEntrypoint {
    rpc: SocketAddr,
    rest: SocketAddr,
    client: DistributedClusterClient,
    workers: Arc<YarnWorkers>,
    job_id: Option<JobID>,
    terminal: watch::Receiver<Option<DistributedJobReport>>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<Result<YarnApplicationState>>,
    outcome: Option<YarnApplicationState>,
}

impl YarnSessionClusterEntrypoint {
    pub async fn start(config: YarnAmEntrypointConfig) -> Result<Self> {
        let provider = Arc::new(StaticDelegationTokenProvider::new(config.security.clone()));
        let rm = DefaultYarnResourceManagerClientFactory::new(config.transport.clone())?
            .with_token_provider(provider.clone())
            .create_amrm_client();
        let nm = DefaultYarnNodeManagerClientFactory::new(config.transport.clone())?
            .with_token_provider(provider)
            .create_node_manager_client();
        Self::start_with_clients(config, Arc::new(rm), Arc::new(nm)).await
    }

    /// Bind both listeners before registration so an ephemeral tracking port
    /// is never guessed or released between discovery and publication.
    pub async fn start_with_clients(
        config: YarnAmEntrypointConfig,
        rm: Arc<dyn AMRMClient>,
        nm: Arc<dyn YarnNodeManagerClient>,
    ) -> Result<Self> {
        if config.dry_run {
            return Err(invalid("use validate() for a YARN dry run"));
        }
        let application = config.application()?;
        let job_id = application.as_ref().map(|plan| plan.job_graph().job_id);
        let listener = TcpListener::bind(config.rest_bind).await?;
        let rest = listener.local_addr()?;
        let cluster = StandaloneRpcCluster::bind(
            &config.rpc_host,
            config.rpc_port,
            config.heartbeat_timeout,
            config.checkpoint_dir.clone(),
            application
                .as_ref()
                .map(JobGraphExecution::distributed_application),
        )
        .await?;
        let rpc = cluster.rpc_addr();
        let advertised = if rest.ip().is_unspecified() {
            SocketAddr::new(rpc.ip(), rest.port())
        } else {
            rest
        };
        let tracking = format!("http://{advertised}");
        let workers = match YarnWorkers::start(&config, rm, nm, rpc, &tracking).await {
            Ok(workers) => workers,
            Err(error) => {
                cluster.shutdown().await?;
                return Err(error);
            }
        };
        let client = cluster.client().clone();
        let restores = application.is_none().then(|| cluster.restores.clone());
        let server = match RestServer::configured(
            listener,
            client.clone(),
            restores,
            Some(workers.clone()),
            application.is_none(),
            crate::rest::SessionSettings {
                step_delay_ms: config.step_delay_ms,
                ..Default::default()
            },
        )
        .await
        {
            Ok(server) => server,
            Err(error) => {
                workers.close_admission();
                let _ = workers
                    .shutdown(YarnApplicationState::Failed, &error.message)
                    .await;
                cluster.shutdown().await?;
                return Err(error);
            }
        };
        let (stop, stopped) = oneshot::channel();
        let (reports, terminal) = watch::channel(None);
        let task = tokio::spawn(supervise(
            cluster,
            server,
            workers.clone(),
            application,
            reports,
            stopped,
        ));
        tracing::info!(%tracking, %rpc, ?job_id, "YARN ApplicationMaster registered");
        Ok(Self {
            rpc,
            rest: advertised,
            client,
            workers,
            job_id,
            terminal,
            stop: Some(stop),
            task,
            outcome: None,
        })
    }

    pub fn rest_addr(&self) -> SocketAddr {
        self.rest
    }
    pub fn rpc_addr(&self) -> SocketAddr {
        self.rpc
    }
    pub fn client(&self) -> &DistributedClusterClient {
        &self.client
    }
    pub fn job_id(&self) -> Option<JobID> {
        self.job_id
    }
    pub fn terminal_report(&self) -> Option<DistributedJobReport> {
        self.terminal.borrow().clone()
    }
    pub fn active_workers(&self) -> Vec<Container> {
        self.workers.active()
    }

    /// Request a TaskManager with the configured memory and vcores.
    pub async fn request_worker(&self) -> Result<u64> {
        self.workers.request().await
    }
    pub async fn release_worker(&self, id: ContainerId) -> Result<()> {
        self.workers.release(id).await
    }
    pub fn wake_up(&self) {
        self.workers.wake_up();
    }

    pub async fn wait_for_termination(&mut self) -> Result<YarnApplicationState> {
        if let Some(state) = self.outcome {
            return Ok(state);
        }
        let result = (&mut self.task)
            .await
            .map_err(|e| state_error(format!("YARN supervisor failed: {e}")))
            .and_then(|result| result);
        self.outcome = Some(*result.as_ref().unwrap_or(&YarnApplicationState::Failed));
        result
    }

    pub async fn shutdown(&mut self) -> Result<YarnApplicationState> {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        self.wait_for_termination().await
    }

    pub async fn run_until_stopped(&mut self) -> Result<YarnApplicationState> {
        tokio::select! {
            result = self.wait_for_termination() => result,
            signal = shutdown_signal() => signal.and(self.shutdown().await),
        }
    }
}

async fn supervise(
    cluster: StandaloneRpcCluster,
    rest: RestServer,
    workers: Arc<YarnWorkers>,
    plan: Option<JobGraphExecution>,
    reports: watch::Sender<Option<DistributedJobReport>>,
    stopped: oneshot::Receiver<()>,
) -> Result<YarnApplicationState> {
    let requested = if plan.is_some() {
        YarnApplicationState::Killed
    } else {
        YarnApplicationState::Finished
    };
    let outcome = tokio::select! {
        error = workers.stopped() => Err(error),
        _ = stopped => Ok(requested),
        result = run_application(&rest, plan, reports) => result,
    };
    // Interrupt pending slot waits before draining accepted REST operations.
    // Fence the JobMaster while its remote TaskExecutors are still reachable.
    workers.close_admission();
    let closed = rest.shutdown().await.and(cluster.shutdown().await);
    let outcome = outcome.and_then(|state| closed.map(|()| state));
    let (state, diagnostics) = match &outcome {
        Ok(state) => (*state, ""),
        Err(error) => (YarnApplicationState::Failed, error.message.as_str()),
    };
    let shutdown = workers.shutdown(state, diagnostics).await;
    outcome.and(shutdown.map(|()| state))
}

async fn run_application(
    rest: &RestServer,
    plan: Option<JobGraphExecution>,
    reports: watch::Sender<Option<DistributedJobReport>>,
) -> Result<YarnApplicationState> {
    let Some(plan) = plan else {
        return std::future::pending().await;
    };
    let id = plan.job_graph().job_id;
    rest.submit_application(plan).await?;
    loop {
        let report = rest.job_report(id).await?;
        if report.status.is_globally_terminal() {
            let state = YarnApplicationState::try_from(report.status)?;
            reports.send_replace(Some(report));
            return Ok(state);
        }
        sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests;
