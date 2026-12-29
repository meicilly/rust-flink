//! Web monitor backed by the fenced JobMaster RPC client.
mod job_submit_handler;
mod submission_listener;
pub use flink_runtime_web::DistributedBackend as ClusterRestBackend;
pub use ClusterRestBackend as ClusterRestState;
#[cfg(test)]
mod tests;

use crate::{
    memory::RssGuardHandle, savepoint_restore_settings::PendingRestores,
    yarn_session_entrypoint::YarnWorkers, JobGraphExecution,
};
use flink_core::JobID;
use flink_runtime_control::{DistributedClusterClient, DistributedJobReport};
use flink_runtime_web::WebMonitorServer;
use job_submit_handler::{GraphBackend, JobSubmitHandler, SubmissionKind};
use rh_common_error::Result;
use std::{net::SocketAddr, sync::Arc};
use submission_listener::SubmissionListener;
use tokio::{
    net::{TcpListener, ToSocketAddrs},
    task::JoinSet,
};

#[derive(Default)]
pub(crate) struct SessionSettings {
    pub ha: Option<crate::ha::HaSession>,
    /// Submission fallback. Zero runs the source without a timer between steps.
    pub step_delay_ms: u64,
    pub jvm_worker_max_restarts: Option<u32>,
    /// The guard also owns the effective jobmanager.memory.process.size.
    pub rss_guard: Option<Arc<RssGuardHandle>>,
    pub jvm_worker_heap_mb: Option<(u32, u32)>,
}

/// Compatibility entry point for users of the M3 REST server.
pub struct RestServer {
    monitor: WebMonitorServer,
    submissions: Option<SubmissionListener>,
    handler: Arc<JobSubmitHandler>,
    recovery: JoinSet<()>,
}

impl RestServer {
    pub async fn bind(
        address: impl ToSocketAddrs,
        client: DistributedClusterClient,
    ) -> Result<Self> {
        Self::configured(
            TcpListener::bind(address).await?,
            client,
            None,
            None,
            true,
            SessionSettings::default(),
        )
        .await
    }

    pub(crate) async fn configured(
        listener: TcpListener,
        client: DistributedClusterClient,
        restores: Option<PendingRestores>,
        workers: Option<Arc<YarnWorkers>>,
        accepts_submissions: bool,
        settings: SessionSettings,
    ) -> Result<Self> {
        let handler = Arc::new(JobSubmitHandler::new(
            client,
            restores,
            workers,
            accepts_submissions,
            settings,
        ));
        let recovery = handler.recover()?;
        let monitor =
            WebMonitorServer::bind_behind_proxy(&listener, GraphBackend(handler.clone())).await?;
        let submissions = Some(SubmissionListener::start(
            listener,
            monitor.local_addr(),
            handler.clone(),
        )?);
        Ok(Self {
            monitor,
            submissions,
            recovery,
            handler,
        })
    }

    /// A bound application accepts only its initial graph.
    pub async fn bind_application(
        address: impl ToSocketAddrs,
        client: DistributedClusterClient,
        plan: JobGraphExecution,
    ) -> Result<Self> {
        let handler = Arc::new(JobSubmitHandler::new(
            client,
            None,
            None,
            false,
            SessionSettings::default(),
        ));
        handler.submit(plan, SubmissionKind::Application).await?;
        let monitor = WebMonitorServer::bind(address, GraphBackend(handler.clone())).await?;
        Ok(Self {
            monitor,
            submissions: None,
            recovery: JoinSet::new(),
            handler,
        })
    }

    pub(crate) async fn submit_application(&self, plan: JobGraphExecution) -> Result<()> {
        self.handler
            .submit(plan, SubmissionKind::Application)
            .await
            .map(drop)
    }

    pub async fn job_report(&self, id: JobID) -> Result<DistributedJobReport> {
        self.handler.report(id).await
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.submissions
            .as_ref()
            .map_or_else(|| self.monitor.local_addr(), |s| s.address)
    }

    pub async fn shutdown(mut self) -> Result<()> {
        self.recovery.shutdown().await;
        let result = if let Some(listener) = self.submissions {
            listener.stop();
            self.monitor.shutdown().await.and(listener.join().await)
        } else {
            self.monitor.shutdown().await
        };
        self.handler.shutdown().await;
        result
    }
}
