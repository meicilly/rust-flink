use crate::{ApplicationStatus, EntryPointConfig};
use flink_cluster::{JobGraphExecution, RestServer, StandaloneRpcCluster};
use flink_core::JobID;
use flink_runtime_control::{CancelJobError, DistributedClusterClient, DistributedJobReport};
use flink_runtime_web::{http::read_response, ClusterOverview};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::TcpStream,
    sync::{oneshot, watch},
    time::{sleep, timeout},
};

pub(super) struct Services {
    pub rpc: StandaloneRpcCluster,
    pub rest: RestServer,
}

impl Services {
    pub async fn start(config: &EntryPointConfig, app: Option<JobGraphExecution>) -> Result<Self> {
        config.validate()?;
        let rpc = StandaloneRpcCluster::bind(
            &config.jobmanager_rpc_address,
            config.jobmanager_rpc_port,
            Duration::from_secs(3),
            None,
            app.as_ref().map(JobGraphExecution::distributed_application),
        )
        .await?;
        let startup = async {
            let slots = config
                .task_slots
                .or_else(|| app.as_ref().map(JobGraphExecution::required_slots));
            if let Some(slots) = slots {
                rpc.start_local_worker(slots).await?;
            }
            let address = (config.rest_bind_address.as_str(), config.rest_port);
            match app {
                Some(plan) => {
                    RestServer::bind_application(address, rpc.client().clone(), plan).await
                }
                None => rpc.bind_rest(address).await,
            }
        }
        .await;
        match startup {
            Ok(rest) => Ok(Self { rpc, rest }),
            Err(error) => {
                rpc.shutdown().await?;
                Err(error)
            }
        }
    }

    pub async fn run(
        self,
        application: Option<ApplicationMonitor>,
        stop: oneshot::Receiver<()>,
    ) -> Result<ApplicationStatus> {
        let outcome = match application {
            Some(monitor) => monitor.run(self.rpc.client(), &self.rest, stop).await,
            None => {
                let _ = stop.await;
                Ok(ApplicationStatus::Succeeded)
            }
        };
        // Drain accepted REST operations before fencing new RPC submissions.
        let closed = self.rest.shutdown().await.and(self.rpc.shutdown().await);
        outcome.and_then(|status| closed.map(|()| status))
    }
}

pub(super) struct ApplicationMonitor {
    pub job_id: JobID,
    pub terminal: watch::Sender<Option<DistributedJobReport>>,
    pub auto_shutdown: bool,
}

impl ApplicationMonitor {
    async fn run(
        self,
        client: &DistributedClusterClient,
        rest: &RestServer,
        mut stop: oneshot::Receiver<()>,
    ) -> Result<ApplicationStatus> {
        let (report, stopped) = tokio::select! {
            report = self.wait_for_terminal(rest) => (report?, false),
            _ = &mut stop => {
                // Natural completion may win the race with the stop signal.
                if let Err(error) = client.cancel_job(self.job_id).await {
                    if !matches!(&error, CancelJobError::Operation(e) if e.code() == ErrorCode::State) {
                        return Err(error.into());
                    }
                }
                let report = rest.job_report(self.job_id).await?;
                if !report.status.is_terminal() {
                    return Err(RhError::new(ErrorCode::State, "job still running after cancel"));
                }
                (report, true)
            }
        };
        let status = report.status.into();
        self.terminal.send_replace(Some(report));
        if !self.auto_shutdown && !stopped {
            let _ = stop.await;
        }
        Ok(status)
    }

    async fn wait_for_terminal(&self, rest: &RestServer) -> Result<DistributedJobReport> {
        loop {
            let report = rest.job_report(self.job_id).await?;
            if report.status.is_terminal() {
                return Ok(report);
            }
            sleep(Duration::from_millis(50)).await;
        }
    }
}

/// A live TCP socket alone does not establish that the RPC mailboxes and
/// the REST router can actually serve requests.
pub(super) async fn probe(client: &DistributedClusterClient, rest: SocketAddr) -> bool {
    let check = async {
        let mut socket = TcpStream::connect(rest).await?;
        socket
            .write_all(
                format!("GET /overview HTTP/1.1\r\nHost: {rest}\r\nConnection: close\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let (status, body) = read_response(&mut socket, 64 * 1024).await?;
        if status != 200 || serde_json::from_slice::<ClusterOverview>(&body).is_err() {
            return Ok::<_, RhError>(false);
        }
        client.cluster_overview().await?;
        Ok(true)
    };
    matches!(timeout(Duration::from_secs(2), check).await, Ok(Ok(true)))
}
