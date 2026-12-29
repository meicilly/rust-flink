//! RPC services shared by the standalone JobManager process and container entry points.
use crate::savepoint_restore_settings::{PendingRestores, RestoringStore};
use flink_core::{JobID, ResourceID};
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    CompletedCheckpointStore, DistributedApplication, DistributedClusterClient,
    DistributedJobMaster, DistributedResourceManager, DistributedTaskExecutor, JobMasterId,
    LeaderSessionID, ResourceManagerId, StandaloneCompletedCheckpointStore,
};
use flink_state::FsCompletedCheckpointStore;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::net::{TcpListener, ToSocketAddrs};

pub(crate) fn open_store(
    dir: Option<&Path>,
    id: JobID,
) -> Result<Arc<dyn CompletedCheckpointStore>> {
    match dir {
        Some(dir) => Ok(Arc::new(FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            FsPath::new(dir.join(id.to_string())),
            id,
            2,
        )?)),
        None => Ok(Arc::new(StandaloneCompletedCheckpointStore::new(2)?)),
    }
}

pub struct StandaloneRpcCluster {
    rpc: Arc<TcpRpcService>,
    local_workers: Mutex<Vec<Arc<TcpRpcService>>>,
    master: DistributedJobMaster,
    client: DistributedClusterClient,
    pub(crate) restores: PendingRestores,
}

impl StandaloneRpcCluster {
    pub async fn bind(
        host: &str,
        port: u16,
        heartbeat_timeout: Duration,
        checkpoint_dir: Option<PathBuf>,
        application: Option<DistributedApplication>,
    ) -> Result<Self> {
        Self::bind_with_guard(
            host,
            port,
            heartbeat_timeout,
            checkpoint_dir,
            application,
            None,
        )
        .await
    }

    pub(crate) async fn bind_with_guard(
        host: &str,
        port: u16,
        heartbeat_timeout: Duration,
        checkpoint_dir: Option<PathBuf>,
        application: Option<DistributedApplication>,
        rss_guard: Option<Arc<crate::memory::RssGuardHandle>>,
    ) -> Result<Self> {
        let rpc = Arc::new(TcpRpcService::bind(host, port).await?);
        let services = async {
            let rm = DistributedResourceManager::start(
                rpc.clone(),
                ResourceManagerId(LeaderSessionID(*JobID::new().as_bytes())),
                heartbeat_timeout,
            )?;
            let id = JobMasterId(LeaderSessionID(*JobID::new().as_bytes()));
            let restores = PendingRestores::default();
            let pending = restores.clone();
            let master = match application {
                Some(app) => {
                    DistributedJobMaster::start_for_application(
                        rpc.clone(),
                        id,
                        &rm.address,
                        rm.id,
                        app,
                    )
                    .await?
                }
                None => {
                    DistributedJobMaster::start_with_store_factory(
                        rpc.clone(),
                        id,
                        &rm.address,
                        rm.id,
                        move |id| {
                            // Direct RPC clients bypass REST. This factory runs once
                            // per new submission, before any store or slot is opened.
                            crate::memory::check_job_admission(rss_guard.as_deref())?;
                            let submission = pending.lock().unwrap().remove(&id);
                            // Keep a durable recovery point even when a standalone
                            // streaming submission has no configured checkpoint.dir.
                            let fallback = submission.as_ref().filter(|s| s.streaming)
                                .map(|_| std::env::temp_dir().join("flink-checkpoints"));
                            let open = || open_store(checkpoint_dir.as_deref().or(fallback.as_deref()), id);
                            let store = match submission.as_ref().and_then(|job| job.ha.as_ref()) {
                                Some(ha) => ha.fenced(open)?,
                                None => open()?,
                            };
                            if let Some(job) = submission {
                                let latest = store.latest_checkpoint();
                                if job.initial.is_some() && latest.is_some() {
                                    return Err(RhError::new(
                                        ErrorCode::Checkpoint,
                                        "existing recovery checkpoints conflict with explicit savepoint",
                                    ));
                                }
                                let initial = job.initial.map(Arc::new);
                                if let (Some(barriers), Some(snapshot)) =
                                    (&job.barriers, latest.or_else(|| initial.clone()))
                                {
                                    barriers.restore(snapshot)?;
                                }
                                return Ok(Arc::new(RestoringStore {
                                    store,
                                    initial,
                                    barriers: job.barriers,
                                    ha: job.ha,
                                }));
                            }
                            Ok(store)
                        },
                    )
                    .await?
                }
            };
            let client = DistributedClusterClient::connect(&rpc, &master.leaders).await?;
            Ok(Self {
                rpc: rpc.clone(),
                local_workers: Mutex::default(),
                master,
                client,
                restores,
            })
        }
        .await;
        if services.is_err() {
            rpc.close().await?;
        }
        services
    }

    pub fn rpc_addr(&self) -> SocketAddr {
        SocketAddr::new(
            self.rpc.address().parse().expect("bound IP"),
            self.rpc.port(),
        )
    }

    pub fn client(&self) -> &DistributedClusterClient {
        &self.client
    }

    /// Keep filesystem restore on the JobManager side of the RPC boundary.
    pub async fn bind_rest(&self, address: impl ToSocketAddrs) -> Result<crate::RestServer> {
        self.serve_rest(TcpListener::bind(address).await?, Default::default())
            .await
    }

    pub(crate) fn session_id(&self) -> JobID {
        let JobMasterId(LeaderSessionID(bytes)) = self.master.leaders.job_master_id;
        JobID::from_bytes(bytes)
    }

    pub(crate) async fn serve_rest(
        &self,
        listener: TcpListener,
        settings: crate::rest::SessionSettings,
    ) -> Result<crate::RestServer> {
        crate::RestServer::configured(
            listener,
            self.client.clone(),
            Some(self.restores.clone()),
            None,
            true,
            settings,
        )
        .await
    }

    /// A local worker registers, heartbeats and runs tasks over the same TCP
    /// protocol as an external TaskManager. Each needs its own listener because
    /// the endpoint name is always "taskexecutor".
    pub async fn start_local_worker(&self, slots: u32) -> Result<()> {
        let rpc = Arc::new(TcpRpcService::bind(self.rpc.address(), 0).await?);
        if let Err(error) = DistributedTaskExecutor::start(
            rpc.clone(),
            ResourceID::new(JobID::new().to_string()),
            slots,
            &self.master.leaders,
            Duration::from_millis(250),
        )
        .await
        {
            rpc.close().await?;
            return Err(error);
        }
        self.local_workers.lock().unwrap().push(rpc);
        Ok(())
    }

    pub async fn shutdown(self) -> Result<()> {
        let mut result = self.master.shutdown().await;
        for worker in self.local_workers.into_inner().unwrap() {
            result = result.and(worker.close().await);
        }
        result.and(self.rpc.close().await)
    }
}
