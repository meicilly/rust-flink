//! `MiniClusterFixture` lifecycle hooks, TCP JobMaster/TaskManager failover cluster,
//! fencing validation, and `ManualClock` + `FaultInjector` restart-strategy supervisor.

use crate::fixtures::FaultBridge;
use flink_core::{ExecutionAttemptID, ExecutionVertexID, JobID, ResourceID};
use flink_datastream::RestartStrategy;
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    ClusterLeaders, CompletedCheckpointStore, DefaultExecutionGraph, DistributedClusterClient,
    DistributedJobMaster, DistributedJobReport, DistributedJobSpec, DistributedResourceManager,
    DistributedTaskExecutor, ExecutionGraph, ExecutionState, FailoverStrategy,
    HeartbeatServicesImpl, JobMasterId, JobStatus, LeaderSessionID, ResourceManagerId,
    RestartPipelinedRegionFailoverStrategy, StandaloneCompletedCheckpointStore,
};
use flink_test_utils::{
    ManualClock, MiniClusterConfig, MiniClusterFixture, MiniClusterHooks, MiniClusterPorts,
    MiniClusterState, MultiShotLatch, OneShotLatch, PortAllocator, PortLease, TestClock,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashSet,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::{sleep, timeout};

type LifecycleEvent = (&'static str, MiniClusterState, Option<MiniClusterPorts>);

/// Records every [`MiniClusterHooks`] callback and signals synchronization latches.
#[derive(Clone, Default)]
pub struct ClusterLifecycleTracker {
    events: Arc<Mutex<Vec<LifecycleEvent>>>,
    pub started: Arc<OneShotLatch>,
    pub stopped: Arc<OneShotLatch>,
    pub transitions: Arc<MultiShotLatch>,
}

impl ClusterLifecycleTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn recorded_events(&self) -> Vec<LifecycleEvent> {
        self.events.lock().unwrap().clone()
    }

    fn push(&self, hook: &'static str, cluster: &MiniClusterFixture) {
        self.events
            .lock()
            .unwrap()
            .push((hook, cluster.state(), cluster.ports()));
        self.transitions.trigger();
    }
}

impl MiniClusterHooks for ClusterLifecycleTracker {
    fn before_start(&self, cluster: &MiniClusterFixture) -> Result<()> {
        self.push("before_start", cluster);
        Ok(())
    }

    fn after_start(&self, cluster: &MiniClusterFixture) -> Result<()> {
        self.push("after_start", cluster);
        self.started.trigger();
        Ok(())
    }

    fn before_stop(&self, cluster: &MiniClusterFixture) -> Result<()> {
        self.push("before_stop", cluster);
        Ok(())
    }

    fn after_stop(&self, cluster: &MiniClusterFixture) -> Result<()> {
        self.push("after_stop", cluster);
        self.stopped.trigger();
        Ok(())
    }
}

struct ManagedWorker {
    resource_id: ResourceID,
    rpc: Arc<TcpRpcService>,
    executor: DistributedTaskExecutor,
    // The fixture itself holds the first TaskManager lease.
    _lease: Option<PortLease>,
}

/// Live distributed control-plane cluster bound to [`MiniClusterFixture`]'s leased
/// loopback ports and temporary `checkpoint.dir`, with active heartbeat monitoring.
pub struct FailoverClusterHarness {
    pub fixture: MiniClusterFixture,
    pub lifecycle: ClusterLifecycleTracker,
    pub jm_rpc: Arc<TcpRpcService>,
    pub rm: DistributedResourceManager,
    pub jm: DistributedJobMaster,
    pub leaders: ClusterLeaders,
    pub client: DistributedClusterClient,
    pub store: Arc<dyn CompletedCheckpointStore>,
    workers: Vec<ManagedWorker>,
}

impl FailoverClusterHarness {
    /// Start `MiniClusterFixture` and bind `DistributedResourceManager` (with active
    /// [`HeartbeatServicesImpl`]) and `DistributedJobMaster` on the fixture's leased JM port.
    pub async fn start(
        task_slots: u32,
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        store: Option<Arc<dyn CompletedCheckpointStore>>,
        jm_session_seed: u8,
    ) -> Result<Self> {
        let lifecycle = ClusterLifecycleTracker::new();
        let mut fixture = MiniClusterFixture::with_hooks(
            MiniClusterConfig {
                temp_dir_prefix: "flink_tests_failover".into(),
                task_slots,
            },
            lifecycle.clone(),
        );
        fixture.start()?;
        let ports = fixture
            .ports()
            .ok_or_else(|| RhError::new(ErrorCode::State, "missing MiniClusterPorts"))?;

        let jm_rpc = Arc::new(TcpRpcService::bind("127.0.0.1", ports.jobmanager_rpc).await?);
        let hb_services = HeartbeatServicesImpl::new(heartbeat_interval, heartbeat_timeout, 2)?;
        let rm = DistributedResourceManager::start_with_heartbeat_services(
            jm_rpc.clone(),
            ResourceManagerId(LeaderSessionID([jm_session_seed.wrapping_add(1); 16])),
            hb_services,
        )?;
        let store: Arc<dyn CompletedCheckpointStore> = match store {
            Some(s) => s,
            None => Arc::new(StandaloneCompletedCheckpointStore::new(3)?),
        };
        let jm = DistributedJobMaster::start(
            jm_rpc.clone(),
            JobMasterId(LeaderSessionID([jm_session_seed; 16])),
            &rm.address,
            rm.id,
            store.clone(),
        )
        .await?;
        let leaders =
            ClusterLeaders::discover(&jm_rpc, ([127, 0, 0, 1], jm_rpc.port()).into()).await?;
        let client = DistributedClusterClient::connect(&jm_rpc, &leaders).await?;

        Ok(Self {
            fixture,
            lifecycle,
            jm_rpc,
            rm,
            jm,
            leaders,
            client,
            store,
            workers: Vec::new(),
        })
    }

    /// Directory created by `MiniClusterFixture` for checkpoints.
    pub fn checkpoint_dir(&self) -> Result<PathBuf> {
        let cfg = self
            .fixture
            .configuration()
            .ok_or_else(|| RhError::new(ErrorCode::State, "cluster not running"))?;
        let dir = cfg
            .get_string("checkpoint.dir")
            .ok_or_else(|| RhError::new(ErrorCode::Config, "missing checkpoint.dir"))?;
        Ok(PathBuf::from(dir))
    }

    /// Spawn a `DistributedTaskExecutor` on an isolated `TcpRpcService` (optionally wired
    /// with a [`FaultBridge`]) so individual TaskManagers can be faulted or killed independently.
    pub async fn add_task_manager(
        &mut self,
        name: &str,
        slots: u32,
        heartbeat_interval: Duration,
        fault_bridge: Option<Arc<FaultBridge>>,
    ) -> Result<ResourceID> {
        let (port, lease) = if self.workers.is_empty() {
            let ports = self
                .fixture
                .ports()
                .ok_or_else(|| RhError::new(ErrorCode::State, "cluster not running"))?;
            (ports.taskmanager_rpc, None)
        } else {
            let lease = PortAllocator::allocate_one()?;
            (lease.port(), Some(lease))
        };
        let mut tm_rpc = TcpRpcService::bind("127.0.0.1", port).await?;
        if let Some(bridge) = fault_bridge {
            tm_rpc.set_fault_injector(Some(bridge));
        }
        let tm_rpc = Arc::new(tm_rpc);
        let resource_id = ResourceID::new(name);
        let executor = DistributedTaskExecutor::start(
            tm_rpc.clone(),
            resource_id.clone(),
            slots,
            &self.leaders,
            heartbeat_interval,
        )
        .await?;
        self.workers.push(ManagedWorker {
            resource_id: resource_id.clone(),
            rpc: tm_rpc,
            executor,
            _lease: lease,
        });
        Ok(resource_id)
    }

    /// Abruptly kill a TaskManager's endpoint & TCP transport without deregistering,
    /// forcing ResourceManager heartbeat timeout detection and JobMaster task failover.
    pub async fn kill_task_manager(&mut self, resource_id: &ResourceID) -> Result<()> {
        let idx = self
            .workers
            .iter()
            .position(|w| &w.resource_id == resource_id)
            .ok_or_else(|| RhError::new(ErrorCode::State, "unknown TaskManager resource_id"))?;
        let worker = self.workers.remove(idx);
        let result = worker.executor.shutdown().await;
        result.and(worker.rpc.close().await)
    }

    pub fn deployed_attempts(&self, resource_id: &ResourceID) -> Result<Vec<ExecutionAttemptID>> {
        self.workers
            .iter()
            .find(|w| &w.resource_id == resource_id)
            .map(|worker| worker.executor.deployed_attempts())
            .ok_or_else(|| RhError::new(ErrorCode::State, "unknown TaskManager resource_id"))
    }

    /// Poll [`DistributedClusterClient::query_job_status`] with a bounded timeout until `predicate` holds.
    pub async fn wait_for_job(
        &self,
        job_id: JobID,
        limit: Duration,
        predicate: impl Fn(&DistributedJobReport) -> bool,
    ) -> Result<DistributedJobReport> {
        timeout(limit, async {
            loop {
                let report = self.client.query_job_status(job_id).await?;
                if predicate(&report) {
                    return Ok(report);
                }
                if report.status.is_globally_terminal() {
                    return Err(RhError::new(
                        ErrorCode::State,
                        format!("job reached terminal state prematurely: {report:?}"),
                    ));
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .map_err(|_| RhError::new(ErrorCode::Network, "timed out waiting for job condition"))?
    }

    /// Build a standard parallel counter [`DistributedJobSpec`].
    pub fn counter_job_spec(
        name: &str,
        parallelism: u32,
        target_count: u64,
        step_delay_ms: u64,
    ) -> DistributedJobSpec {
        DistributedJobSpec {
            job_id: JobID::new(),
            name: name.into(),
            parallelism,
            target_count,
            step_delay_ms,
        }
    }

    /// Cleanly shut down all remaining TaskManagers, JobMaster, ResourceManager, RPC listeners,
    /// and [`MiniClusterFixture`] (releasing all temporary files and `PortLease`s).
    pub async fn shutdown(mut self) -> Result<PathBuf> {
        let work_dir = self
            .fixture
            .work_dir()
            .map(PathBuf::from)
            .unwrap_or_default();
        // Stop deployments while their workers are still reachable. Attempt
        // every cleanup even if an earlier endpoint returned an error.
        let mut result = self.jm.shutdown().await;
        for worker in self.workers.drain(..) {
            result = result.and(worker.executor.shutdown().await);
            result = result.and(worker.rpc.close().await);
        }
        result = result.and(self.rm.shutdown().await);
        result = result.and(self.jm_rpc.close().await);
        result.and(self.fixture.stop())?;
        Ok(work_dir)
    }
}

/// Outcome of evaluating a task failure against [`RestartStrategy`] and
/// [`RestartPipelinedRegionFailoverStrategy`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestartDecision {
    Restart {
        attempt: u32,
        scheduled_at_ms: u64,
        vertices: HashSet<ExecutionVertexID>,
    },
    TerminalFailure {
        attempts_used: u32,
        final_status: JobStatus,
    },
}

/// Evaluates [`RestartStrategy`] (`NoRestart` / `FixedDelay`) over a [`DefaultExecutionGraph`]
/// using [`ManualClock`] to advance virtual restart backoff without wall-clock sleeps.
pub struct RestartPolicySupervisor {
    strategy: RestartStrategy,
    clock: ManualClock,
    attempts_used: u32,
}

impl RestartPolicySupervisor {
    pub fn new(strategy: RestartStrategy, clock: ManualClock) -> Self {
        Self {
            strategy,
            clock,
            attempts_used: 0,
        }
    }

    pub fn attempts_used(&self) -> u32 {
        self.attempts_used
    }

    pub fn clock(&self) -> &ManualClock {
        &self.clock
    }

    /// Handle a failure on `failed_attempt_vertex` inside `graph`, advancing [`ManualClock`]
    /// by the configured backoff delay when a restart is permitted.
    pub fn on_vertex_failure(
        &mut self,
        graph: &mut DefaultExecutionGraph,
        failed_vertex: ExecutionVertexID,
        cause: &RhError,
    ) -> Result<RestartDecision> {
        let attempt_id = graph
            .execution_vertex(failed_vertex)
            .ok_or_else(|| RhError::new(ErrorCode::State, "unknown ExecutionVertexID"))?
            .attempt_id;
        if !graph.update_state(attempt_id, ExecutionState::Failed)? {
            return Err(RhError::new(ErrorCode::State, "inactive execution attempt"));
        }

        let affected = RestartPipelinedRegionFailoverStrategy::new(graph.scheduling_topology())
            .tasks_needing_restart(failed_vertex, cause)?;

        if let RestartStrategy::FixedDelay { attempts, delay_ms } = self.strategy {
            if self.attempts_used < attempts {
                graph.restart()?;
                self.attempts_used += 1;
                self.clock.advance(Duration::from_millis(delay_ms));
                return Ok(RestartDecision::Restart {
                    attempt: self.attempts_used,
                    scheduled_at_ms: self.clock.now_millis(),
                    vertices: affected,
                });
            }
        }
        graph.fail_job(
            RhError::new(cause.code(), &cause.message),
            self.clock.now_millis() as i64,
        );
        Ok(RestartDecision::TerminalFailure {
            attempts_used: self.attempts_used,
            final_status: graph.status(),
        })
    }
}
