//! TCP control plane for checkpointed counters and keyed streaming jobs.
mod streaming;
use crate::{
    checkpoint::checkpoint_coordinator::timestamp_millis, AcknowledgeCheckpoint,
    CheckpointCoordinator, CheckpointCoordinatorConfig, CheckpointExecutionPlan,
    CheckpointIDCounter, CompletedCheckpoint, CompletedCheckpointStore,
    DefaultCheckpointCoordinator, DefaultExecutionGraph, DefaultExecutionGraphBuilder,
    ExecutionGraph, ExecutionState, FailoverStrategy, HeartbeatListener, HeartbeatManager,
    HeartbeatManagerSenderImpl, HeartbeatServices, HeartbeatServicesImpl, HeartbeatTarget,
    JobGraph, JobManagerTaskRestore, JobMasterId, JobStatus, JobVertex, LeaderSessionID,
    MaybeOffloaded, ResourceManagerId, RestartPipelinedRegionFailoverStrategy,
    StandaloneCheckpointIDCounter, StopMode, TaskDeploymentDescriptor, TaskExecutorGateway,
};
use async_trait::async_trait;
use flink_core::{
    AllocationID, ExecutionAttemptID, ExecutionVertexID, JobID, JobVertexID, OperatorID, ResourceID,
};
use flink_network::{CheckpointBarrier, ShuffleDescriptor};
use flink_rpc::{
    FencedTcpRpcGateway, MailboxMainThreadExecutor, MainThreadExecutor, RpcEndpoint, RpcGateway,
    RpcService, TcpRpcGateway, TcpRpcService,
};
use flink_state::{
    OperatorStateHandle, OperatorSubtaskState, StreamStateHandle, TaskStateSnapshot,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    future::Future,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, Weak,
    },
    time::Duration,
};
use streaming::{StreamingJob, StreamingTask};
pub use streaming::{
    StreamingPipeline, StreamingReport, StreamingStateConfig, StreamingSubtaskReport,
    StreamingWorkload,
};
use tokio::{
    runtime::Handle,
    sync::{MappedMutexGuard, Mutex as AsyncMutex, MutexGuard, OwnedMutexGuard},
    task::AbortHandle,
    time::{self, Instant},
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJobSpec {
    pub job_id: JobID,
    pub name: String,
    pub parallelism: u32,
    pub target_count: u64,
    pub step_delay_ms: u64,
}

impl DistributedJobSpec {
    pub fn job_graph(&self) -> JobGraph {
        JobGraph {
            job_id: self.job_id,
            job_name: self.name.clone(),
            vertices: vec![JobVertex {
                id: JobVertexID::from_bytes(*self.job_id.as_bytes()),
                name: self.name.clone(),
                operator_ids: vec![operator_id(self.job_id)],
                metadata: Default::default(),
                parallelism: self.parallelism,
                max_parallelism: None,
                inputs: Vec::new(),
                results: Vec::new(),
            }],
        }
    }
}

/// A standalone application fixes the graph and restore policy at startup.
/// Only the local entry point can supply the filesystem path.
pub struct DistributedApplication {
    pub graph: JobGraph,
    pub restore_savepoint_path: Option<PathBuf>,
    pub allow_non_restored_state: bool,
}

impl DistributedApplication {
    /// The distributed executor currently runs one parallel counter source.
    pub fn counter_vertex(&self) -> Result<&JobVertex> {
        match self.graph.vertices.as_slice() {
            [vertex]
                if vertex.inputs.is_empty()
                    && vertex.results.is_empty()
                    && vertex.operator_ids.len() <= 1 =>
            {
                Ok(vertex)
            }
            _ => Err(RhError::new(
                ErrorCode::Config,
                "distributed application requires a single counter vertex without edges",
            )),
        }
    }

    fn restore(&self, operator: OperatorID) -> Result<Option<CompletedCheckpoint>> {
        let Some(path) = &self.restore_savepoint_path else {
            return Ok(None);
        };
        let mut saved = flink_state::load_savepoint(&LocalFileSystem, &FsPath::new(path))?;
        // Generated counter IDs track the job ID. Explicit operator IDs stay
        // stable across submissions, even when the new job has a different ID.
        let previous = if operator == operator_id(self.graph.job_id)
            && !saved.operator_states.contains_key(&operator)
        {
            operator_id(saved.job_id)
        } else {
            operator
        };
        let state = saved.operator_states.remove(&previous);
        if !saved.operator_states.is_empty() && !self.allow_non_restored_state {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "savepoint contains unmapped operator state (allow-non-restored-state is false)",
            ));
        }
        let Some(state) = state else {
            return Ok(None);
        };
        saved.operator_states = HashMap::from([(operator, state)]);
        saved.job_id = self.graph.job_id;
        Ok(Some(saved))
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedJobReport {
    pub job_id: JobID,
    pub status: JobStatus,
    pub completed_checkpoints: Vec<u64>,
    pub latest_savepoint: Option<SavepointResult>,
    pub stop_mode: Option<StopMode>,
    pub failover_count: u32,
    pub restored_from_checkpoint: Option<u64>,
    pub outputs: BTreeMap<u32, u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub streaming: Option<StreamingReport>,
}

#[derive(Serialize, Deserialize)]
enum CancelJobResponse {
    Canceled,
    NotFound,
}

/// A missing job is distinct from a rejected operation or a transport failure.
#[derive(Debug)]
pub enum CancelJobError {
    NotFound(JobID),
    Operation(RhError),
}

impl std::fmt::Display for CancelJobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound(id) => write!(f, "NotFound: unknown job {id}"),
            Self::Operation(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CancelJobError {}

impl From<CancelJobError> for RhError {
    fn from(error: CancelJobError) -> Self {
        match error {
            CancelJobError::NotFound(_) => state_error(error.to_string()),
            CancelJobError::Operation(error) => error,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct CheckpointInfo {
    pub checkpoint_id: u64,
    pub external_pointer: String,
}

impl From<&CompletedCheckpoint> for CheckpointInfo {
    fn from(checkpoint: &CompletedCheckpoint) -> Self {
        Self {
            checkpoint_id: checkpoint.checkpoint_id,
            external_pointer: checkpoint.external_pointer.clone(),
        }
    }
}

pub type SavepointResult = CheckpointInfo;

/// Lightweight completion records survive state eviction. Only checkpoint
/// queries fetch these details, keeping frequent job status polls small.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedCheckpointHistory {
    pub completed: Vec<DistributedCheckpoint>,
    /// Checkpoint ID and wall-clock time of the most recent deployment from state.
    pub restored: Option<(u64, i64)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SnapshotKind {
    Checkpoint,
    Savepoint,
    SyncSavepoint,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DistributedCheckpoint {
    pub info: CheckpointInfo,
    pub kind: SnapshotKind,
    pub trigger_timestamp: i64,
    pub completion_timestamp: i64,
    /// Indexed by the physical counter subtask.
    pub subtasks: Vec<CheckpointSubtask>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointSubtask {
    pub ack_timestamp: i64,
    pub state_size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct JobSummary {
    #[serde(rename = "id")]
    pub job_id: JobID,
    pub name: String,
    pub status: JobStatus,
    pub latest_checkpoint: Option<CheckpointInfo>,
    pub latest_savepoint: Option<SavepointResult>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct ClusterOverview {
    pub taskmanagers: usize,
    pub slots_total: u64,
    pub slots_available: u64,
    pub jobs_running: usize,
    pub jobs_finished: usize,
    pub jobs_cancelled: usize,
    pub jobs_failed: usize,
    pub flink_version: String,
}

/// TaskManager resources reported at registration. Memory sizes are in bytes.
#[derive(Default, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskManagerHardwareDescription {
    pub cpu_cores: u32,
    pub physical_memory: u64,
    pub free_memory: u64,
    pub managed_memory: u64,
}

/// TaskManager process budget, including the Flink and JVM components, in bytes.
#[derive(Default, Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TaskManagerMemoryConfiguration {
    pub framework_heap: u64,
    pub framework_off_heap: u64,
    pub task_heap: u64,
    pub task_off_heap: u64,
    pub network_memory: u64,
    pub managed_memory: u64,
    pub jvm_metaspace: u64,
    pub jvm_overhead: u64,
    pub total_flink_memory: u64,
    pub total_process_memory: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RegisteredTaskExecutor {
    pub resource_id: ResourceID,
    pub rpc_address: String,
    pub num_slots: u32,
    pub free_slots: u32,
    #[serde(default)]
    pub hardware: TaskManagerHardwareDescription,
    #[serde(default)]
    pub memory_configuration: TaskManagerMemoryConfiguration,
}

// Keep the wire shape of older registrations. Only new workers can answer a
// live slot admission check before the RM commits a batch of reservations.
#[derive(Serialize, Deserialize)]
struct TaskExecutorRegistration {
    #[serde(flatten)]
    info: RegisteredTaskExecutor,
    #[serde(default)]
    supports_slot_admission: bool,
}

/// Observed load. Slot reservations remain authoritative at the ResourceManager
/// even between allocation and deployment or while a task is being canceled.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TaskExecutorHeartbeatPayload {
    pub resource_id: ResourceID,
    pub num_slots: u32,
    pub deployed_tasks: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotAssignment {
    pub allocation_id: AllocationID,
    pub resource_id: ResourceID,
    pub rpc_address: String,
    pub slot_index: u32,
}

/// An unfenced lookup supplies the current sessions. Each subsequent call is fenced.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterLeaders {
    pub resource_manager_address: String,
    pub resource_manager_id: ResourceManagerId,
    pub job_master_address: String,
    pub job_master_id: JobMasterId,
}

impl ClusterLeaders {
    pub async fn discover(rpc: &TcpRpcService, socket: SocketAddr) -> Result<Self> {
        let address = format!("tcp://{socket}/leaders");
        let gateway = bounded(rpc.connect::<TcpRpcGateway>(&address)).await?;
        decode(&bounded(gateway.call("get_leaders", encode(&())?)).await?)
    }
}

fn serialization(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

fn encode(value: &impl Serialize) -> Result<Vec<u8>> {
    serde_json::to_vec(value).map_err(serialization)
}

fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(serialization)
}

fn state_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::State, message)
}

fn service(rpc: &Weak<TcpRpcService>) -> Result<Arc<TcpRpcService>> {
    rpc.upgrade()
        .ok_or_else(|| RhError::new(ErrorCode::Cancelled, "RPC service stopped"))
}

const RPC_TIMEOUT: Duration = Duration::from_secs(10);

async fn bounded<T>(operation: impl Future<Output = Result<T>>) -> Result<T> {
    time::timeout(RPC_TIMEOUT, operation)
        .await
        .map_err(|_| RhError::new(ErrorCode::Network, "RPC timed out"))?
}

#[derive(Clone)]
struct Leader(Arc<FencedTcpRpcGateway>);

impl Leader {
    async fn connect(rpc: &TcpRpcService, address: &str, session: LeaderSessionID) -> Result<Self> {
        Ok(Self(
            bounded(rpc.connect_fenced(address, session.0.to_vec())).await?,
        ))
    }

    async fn call<R: DeserializeOwned>(&self, method: &str, request: &impl Serialize) -> Result<R> {
        decode(&bounded(self.0.call(method, encode(request)?)).await?)
    }

    // These notifications are idempotent by attempt or resource ID. In particular
    // a burst of simultaneous completions must not lose a vote to a full mailbox.
    async fn notify(&self, method: &str, request: &impl Serialize) {
        let deadline = Instant::now() + RPC_TIMEOUT;
        loop {
            match self.call::<()>(method, request).await {
                Err(e)
                    if Instant::now() < deadline
                        && matches!(e.code(), ErrorCode::Backpressure | ErrorCode::Rpc) =>
                {
                    time::sleep(Duration::from_millis(20)).await;
                }
                _ => return,
            }
        }
    }
}

struct Endpoint {
    id: &'static str,
    host: String,
    mailbox: MailboxMainThreadExecutor,
}

impl RpcGateway for Endpoint {
    fn address(&self) -> &str {
        self.id
    }
    fn hostname(&self) -> &str {
        &self.host
    }
}

#[async_trait]
impl RpcEndpoint for Endpoint {
    fn endpoint_id(&self) -> &str {
        self.id
    }
    fn main_thread_executor(&self) -> &dyn MainThreadExecutor {
        &self.mailbox
    }
    fn on_start(&mut self) -> Result<()> {
        Ok(())
    }
    async fn on_stop(&mut self) -> Result<()> {
        Ok(())
    }
}

// TcpRpcService callbacks are synchronous. A dedicated mailbox thread can wait
// on the caller's runtime without blocking the TCP reactor, even on current_thread.
struct Server<'a, S> {
    rpc: &'a TcpRpcService,
    address: String,
    session: Option<LeaderSessionID>,
    state: Arc<S>,
}

impl<'a, S: Send + Sync + 'static> Server<'a, S> {
    fn start(
        rpc: &'a TcpRpcService,
        id: &'static str,
        session: Option<LeaderSessionID>,
        state: Arc<S>,
    ) -> Result<Self> {
        let endpoint = rpc.start_server(Box::new(Endpoint {
            id,
            host: rpc.address().to_owned(),
            mailbox: MailboxMainThreadExecutor::new(id, 256)?,
        }))?;
        Ok(Self {
            rpc,
            address: endpoint.address().to_owned(),
            session,
            state,
        })
    }

    fn on<RpcRequest, RpcResponse, F>(
        &self,
        method: &'static str,
        handle: impl Fn(Arc<S>, RpcRequest) -> F + Send + Sync + 'static,
    ) -> Result<()>
    where
        RpcRequest: DeserializeOwned,
        RpcResponse: Serialize,
        F: Future<Output = Result<RpcResponse>>,
    {
        self.on_raw(method, move |state, payload| {
            let request = decode(&payload).map(|request| handle(state, request));
            async move { encode(&request?.await?) }
        })
    }

    fn on_raw<F: Future<Output = Result<Vec<u8>>>>(
        &self,
        method: &'static str,
        handle: impl Fn(Arc<S>, Vec<u8>) -> F + Send + Sync + 'static,
    ) -> Result<()> {
        let state = self.state.clone();
        let runtime = Handle::current();
        let handler = Arc::new(move |payload| runtime.block_on(handle(state.clone(), payload)));
        match self.session {
            Some(session) => {
                self.rpc
                    .register_fenced_handler(&self.address, method, session.0.to_vec(), handler)
            }
            None => self.rpc.register_handler(&self.address, method, handler),
        }
    }
}

struct Worker {
    registration: RegisteredTaskExecutor,
    supports_slot_admission: bool,
    last_heartbeat: Instant,
    report: Option<TaskExecutorHeartbeatPayload>,
    occupied: HashMap<u32, AllocationID>,
}

type ActiveHeartbeats = HeartbeatManagerSenderImpl<TaskExecutorHeartbeatPayload, ResourceManagerId>;

#[derive(Default)]
struct Resources {
    workers: BTreeMap<String, Worker>,
    master: Option<Leader>,
    active: Option<Arc<ActiveHeartbeats>>,
}

#[derive(Serialize, Deserialize)]
#[serde(untagged)]
enum SlotRequest {
    Legacy(u32),
    Streaming { streaming_slots: u32 },
}

impl Resources {
    fn register(
        &mut self,
        mut info: RegisteredTaskExecutor,
        supports_slot_admission: bool,
    ) -> Result<()> {
        if info.num_slots == 0 || info.resource_id.resource_id.is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid task executor registration",
            ));
        }
        let key = info.resource_id.resource_id.clone();
        if let Some(worker) = self.workers.get_mut(&key) {
            if worker.registration.rpc_address != info.rpc_address
                || worker.registration.num_slots != info.num_slots
            {
                return Err(state_error("resource ID already registered"));
            }
            worker.registration.hardware = info.hardware;
            worker.registration.memory_configuration = info.memory_configuration;
            worker.supports_slot_admission = supports_slot_admission;
            worker.last_heartbeat = Instant::now();
            return Ok(());
        }
        info.free_slots = info.num_slots;
        self.workers.insert(
            key,
            Worker {
                registration: info,
                supports_slot_admission,
                last_heartbeat: Instant::now(),
                report: None,
                occupied: HashMap::new(),
            },
        );
        Ok(())
    }

    async fn allocate_slots(
        rm: Arc<Mutex<Self>>,
        rpc: Weak<TcpRpcService>,
        request: SlotRequest,
    ) -> Result<Vec<SlotAssignment>> {
        let (count, streaming) = match request {
            SlotRequest::Legacy(count) => (count, false),
            SlotRequest::Streaming { streaming_slots } => (streaming_slots, true),
        };
        // Probe at most once per candidate, without holding the resources lock
        // across an RPC. A healthy worker may cover a busy worker's share.
        let mut candidates: Vec<_> = rm
            .lock()
            .unwrap()
            .workers
            .iter()
            .filter(|(_, w)| w.registration.free_slots > 0)
            .filter_map(|(id, w)| {
                let first = (0..w.registration.num_slots).find(|i| !w.occupied.contains_key(i))?;
                let address = (streaming || w.supports_slot_admission)
                    .then(|| w.registration.rpc_address.clone());
                Some((first, id.clone(), address))
            })
            .collect();
        // Match the allocator's slot-index order, keeping resource IDs stable
        // within each pass even when earlier slots are already occupied.
        candidates.sort_by_key(|(first, ..)| *first);
        let mut eligible = HashSet::new();
        let mut overload = None;
        for (_, id, address) in candidates {
            if eligible.len() == count as usize {
                break;
            }
            if let Some(address) = address {
                let probe = async {
                    let gateway = service(&rpc)?.connect::<TcpRpcGateway>(&address).await?;
                    gateway.call("request_slot", encode(&())?).await
                };
                match probe.await {
                    Ok(_) => {}
                    // A shuffle EOF can beat the RM heartbeat timeout. Skip
                    // the disconnected worker for this placement only.
                    Err(e)
                        if e.code() == ErrorCode::Backpressure
                            || (streaming && e.code() == ErrorCode::Network) =>
                    {
                        overload = Some(e);
                        continue;
                    }
                    Err(e) => return Err(e),
                }
            }
            eligible.insert(id);
        }
        rm.lock().unwrap().allocate(count, &eligible, overload)
    }

    fn allocate(
        &mut self,
        count: u32,
        eligible: &HashSet<String>,
        overload: Option<RhError>,
    ) -> Result<Vec<SlotAssignment>> {
        let available: u64 = self
            .workers
            .values()
            .filter(|w| eligible.contains(&w.registration.resource_id.resource_id))
            .map(|w| u64::from(w.registration.free_slots))
            .sum();
        if available < u64::from(count) {
            if let Some(error) = overload {
                return Err(error);
            }
            return Err(state_error(format!(
                "need {count} slots, only {available} available"
            )));
        }
        // Allocate one slot per worker per pass, in stable resource ID order.
        let mut slots = Vec::new();
        for slot_index in 0..self
            .workers
            .values()
            .map(|w| w.registration.num_slots)
            .max()
            .unwrap_or(0)
        {
            for worker in self.workers.values_mut() {
                if slots.len() == count as usize {
                    return Ok(slots);
                }
                let info = &mut worker.registration;
                if slot_index >= info.num_slots
                    || worker.occupied.contains_key(&slot_index)
                    || !eligible.contains(&info.resource_id.resource_id)
                {
                    continue;
                }
                let allocation_id = AllocationID::new();
                worker.occupied.insert(slot_index, allocation_id);
                info.free_slots -= 1;
                slots.push(SlotAssignment {
                    allocation_id,
                    resource_id: info.resource_id.clone(),
                    rpc_address: info.rpc_address.clone(),
                    slot_index,
                });
            }
        }
        Ok(slots)
    }

    fn release(&mut self, slots: Vec<SlotAssignment>) {
        for slot in slots {
            if let Some(worker) = self.workers.get_mut(&slot.resource_id.resource_id) {
                if worker.occupied.get(&slot.slot_index) == Some(&slot.allocation_id) {
                    worker.occupied.remove(&slot.slot_index);
                    worker.registration.free_slots += 1;
                }
            }
        }
    }

    fn expire(&mut self, timeout: Duration) -> Vec<ResourceID> {
        let mut lost = Vec::new();
        self.workers.retain(|_, worker| {
            if worker.last_heartbeat.elapsed() < timeout {
                return true;
            }
            lost.push(worker.registration.resource_id.clone());
            false
        });
        lost
    }
}

// The legacy event contains just a ResourceID. Active probes also fence a late
// loss notification against a new registration that reuses the resource ID.
#[derive(Serialize, Deserialize)]
struct WorkerLoss {
    #[serde(flatten)]
    id: ResourceID,
    #[serde(default)]
    allocations: Option<HashSet<AllocationID>>,
}

impl WorkerLoss {
    fn matches(&self, slot: &SlotAssignment) -> bool {
        slot.resource_id == self.id
            && self
                .allocations
                .as_ref()
                .is_none_or(|ids| ids.contains(&slot.allocation_id))
    }
}

struct WorkerHeartbeatListener {
    rm: Weak<Mutex<Resources>>,
    token: ResourceManagerId,
}

impl HeartbeatListener<TaskExecutorHeartbeatPayload, ResourceManagerId>
    for WorkerHeartbeatListener
{
    fn notify_heartbeat_timeout(&self, id: &ResourceID) {
        let Some(resources) = self.rm.upgrade() else {
            return;
        };
        let (worker, master) = {
            let mut rm = resources.lock().unwrap();
            let Some(worker) = rm.workers.remove(&id.resource_id) else {
                return;
            };
            if let Some(active) = &rm.active {
                active.unmonitor_target(id);
            }
            (worker, rm.master.clone())
        };
        if let Some(master) = master {
            let loss = WorkerLoss {
                id: worker.registration.resource_id,
                allocations: Some(worker.occupied.into_values().collect()),
            };
            tokio::spawn(async move {
                master.notify("notify_task_executor_lost", &loss).await;
            });
        }
    }

    fn report_payload(&self, id: &ResourceID, report: TaskExecutorHeartbeatPayload) {
        if let Some(resources) = self.rm.upgrade() {
            if let Some(worker) = resources.lock().unwrap().workers.get_mut(&id.resource_id) {
                worker.last_heartbeat = Instant::now();
                worker.report = Some(report);
            }
        }
    }

    fn retrieve_payload(&self, _: &ResourceID) -> ResourceManagerId {
        self.token
    }
}

/// Reuse the TCP connection while healthy. A transport failure forces the
/// next probe to reconnect. Only a decoded, matching reply refreshes liveness.
struct WorkerHeartbeatTarget {
    registration: RegisteredTaskExecutor,
    rpc: Weak<TcpRpcService>,
    gateway: AsyncMutex<Option<Arc<TcpRpcGateway>>>,
    manager: Weak<ActiveHeartbeats>,
}

impl WorkerHeartbeatTarget {
    async fn exchange(
        &self,
        origin: &ResourceID,
        token: ResourceManagerId,
    ) -> Result<TaskExecutorHeartbeatPayload> {
        let mut gateway = self.gateway.lock().await;
        if gateway.is_none() {
            *gateway = Some(
                service(&self.rpc)?
                    .connect(&self.registration.rpc_address)
                    .await?,
            );
        }
        let reply = gateway
            .as_ref()
            .unwrap()
            .call("request_heartbeat", encode(&(origin, token))?)
            .await;
        let bytes = match reply {
            Ok(bytes) => bytes,
            Err(error) => {
                *gateway = None;
                return Err(error);
            }
        };
        let report: TaskExecutorHeartbeatPayload = decode(&bytes)?;
        if report.resource_id != self.registration.resource_id
            || report.num_slots != self.registration.num_slots
            || report.deployed_tasks > report.num_slots
        {
            return Err(state_error("invalid task executor heartbeat reply"));
        }
        Ok(report)
    }
}

#[async_trait]
impl HeartbeatTarget<ResourceManagerId> for WorkerHeartbeatTarget {
    async fn receive_heartbeat(&self, origin: &ResourceID, token: ResourceManagerId) -> Result<()> {
        self.exchange(origin, token).await.map(drop)
    }

    async fn request_heartbeat(&self, origin: &ResourceID, token: ResourceManagerId) -> Result<()> {
        let report = self.exchange(origin, token).await?;
        if let Some(manager) = self.manager.upgrade() {
            manager
                .receive_heartbeat(&self.registration.resource_id, report)
                .await?;
        }
        Ok(())
    }
}

pub struct DistributedResourceManager {
    pub address: String,
    pub id: ResourceManagerId,
    rpc: Arc<TcpRpcService>,
}

impl DistributedResourceManager {
    pub fn start(
        rpc: Arc<TcpRpcService>,
        id: ResourceManagerId,
        heartbeat_timeout: Duration,
    ) -> Result<Self> {
        Self::start_configured(rpc, id, heartbeat_timeout, None)
    }

    /// Enable active, response-based liveness detection for every registration.
    /// The original start method retains TaskExecutor-initiated heartbeats.
    pub fn start_with_heartbeat_services(
        rpc: Arc<TcpRpcService>,
        id: ResourceManagerId,
        services: HeartbeatServicesImpl,
    ) -> Result<Self> {
        Self::start_configured(rpc, id, services.heartbeat_timeout(), Some(services))
    }

    fn start_configured(
        rpc: Arc<TcpRpcService>,
        id: ResourceManagerId,
        heartbeat_timeout: Duration,
        active_services: Option<HeartbeatServicesImpl>,
    ) -> Result<Self> {
        if heartbeat_timeout.is_zero() {
            return Err(RhError::new(
                ErrorCode::Config,
                "heartbeat timeout must be positive",
            ));
        }
        let server = Server::start(
            &rpc,
            "resourcemanager",
            Some(id.0),
            Arc::new(Mutex::new(Resources::default())),
        )?;
        if let Some(services) = active_services {
            let listener = Arc::new(WorkerHeartbeatListener {
                rm: Arc::downgrade(&server.state),
                token: id,
            });
            server.state.lock().unwrap().active = Some(
                services
                    .create_heartbeat_manager_sender(ResourceID::new(&server.address), listener),
            );
        }
        let transport = Arc::downgrade(&rpc);
        server.on(
            "register_task_executor",
            move |rm, registration: TaskExecutorRegistration| {
                let rpc = transport.clone();
                async move {
                    let info = registration.info;
                    let mut rm = rm.lock().unwrap();
                    rm.register(info.clone(), registration.supports_slot_admission)?;
                    if let Some(active) = &rm.active {
                        active.monitor_target(
                            info.resource_id.clone(),
                            Arc::new(WorkerHeartbeatTarget {
                                registration: info,
                                rpc,
                                gateway: AsyncMutex::new(None),
                                manager: Arc::downgrade(active),
                            }),
                        );
                    }
                    Ok(())
                }
            },
        )?;
        server.on("task_executor_heartbeat", |rm, id: ResourceID| async move {
            Ok(rm
                .lock()
                .unwrap()
                .workers
                .get(&id.resource_id)
                .and_then(|w| w.report.clone()))
        })?;
        server.on("heartbeat", |rm, id: ResourceID| async move {
            let mut rm = rm.lock().unwrap();
            let worker = rm
                .workers
                .get_mut(&id.resource_id)
                .ok_or_else(|| state_error("unknown task executor"))?;
            worker.last_heartbeat = Instant::now();
            Ok(())
        })?;
        let transport = Arc::downgrade(&rpc);
        // The same mailbox processes worker heartbeats. Leave time for them to
        // drain even if an admission RPC hangs. No slots are held while waiting.
        let admission_timeout =
            (heartbeat_timeout / 2).clamp(Duration::from_millis(1), RPC_TIMEOUT);
        server.on("allocate_slots", move |rm, count| {
            let allocation = Resources::allocate_slots(rm, transport.clone(), count);
            async move {
                time::timeout(admission_timeout, allocation)
                    .await
                    .map_err(|_| RhError::new(ErrorCode::Network, "slot admission timed out"))?
            }
        })?;
        server.on("release_slots", |rm, slots| async move {
            rm.lock().unwrap().release(slots);
            Ok(())
        })?;
        server.on("list_task_executors", |rm, (): ()| async move {
            Ok(rm
                .lock()
                .unwrap()
                .workers
                .values()
                .map(|w| w.registration.clone())
                .collect::<Vec<_>>())
        })?;
        let transport = Arc::downgrade(&rpc);
        server.on(
            "register_job_master",
            move |rm, (address, token): (String, JobMasterId)| {
                let rpc = transport.clone();
                async move {
                    let master =
                        Leader::connect(service(&rpc)?.as_ref(), &address, token.0).await?;
                    rm.lock().unwrap().master = Some(master);
                    Ok(())
                }
            },
        )?;
        if active_services.is_none() {
            let resources = Arc::downgrade(&server.state);
            tokio::spawn(async move {
                let period = (heartbeat_timeout / 3).max(Duration::from_millis(1));
                loop {
                    time::sleep(period).await;
                    let Some(resources) = resources.upgrade() else {
                        break;
                    };
                    let (lost, master) = {
                        let mut rm = resources.lock().unwrap();
                        (rm.expire(heartbeat_timeout), rm.master.clone())
                    };
                    if let Some(master) = master {
                        for id in lost {
                            master.notify("notify_task_executor_lost", &id).await;
                        }
                    }
                }
            });
        }
        Ok(Self {
            address: server.address,
            id,
            rpc,
        })
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.rpc.stop_server(&self.address).await
    }
}

#[derive(Serialize, Deserialize)]
struct Deployment {
    spec: DistributedJobSpec,
    attempt: ExecutionAttemptID,
    allocation_id: AllocationID,
    slot_index: u32,
    master_address: String,
    token: JobMasterId,
    restored_state: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    streaming: Option<StreamingPipeline>,
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    job_id: JobID,
    attempt: ExecutionAttemptID,
    checkpoint_id: u64,
    state: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct Decline {
    job_id: JobID,
    attempt: ExecutionAttemptID,
    checkpoint_id: u64,
    message: String,
}

#[derive(Serialize, Deserialize)]
pub(crate) enum TaskOutcome {
    Finished(u64),
    Failed(String),
}

type Counter = Arc<AsyncMutex<(u64, u64)>>;

struct PausedSource {
    id: u64,
    mode: StopMode,
    // Keep the source exactly at its acknowledged position. Dropping this
    // guard resumes it on abort, even if it was asleep during the barrier.
    _position: OwnedMutexGuard<(u64, u64)>,
}

struct RunningTask {
    job_id: JobID,
    slot: u32,
    allocation: AllocationID,
    master: Leader,
    counter: Counter,
    stream: Option<StreamingTask>,
    paused: Option<PausedSource>,
    pending: HashSet<u64>,
    worker: AbortHandle,
}

impl Drop for RunningTask {
    fn drop(&mut self) {
        self.worker.abort();
    }
}

async fn count(counter: Counter, spec: &DistributedJobSpec) -> TaskOutcome {
    let delay = Duration::from_millis(spec.step_delay_ms);
    loop {
        {
            // The step and a barrier's snapshot are mutually exclusive.
            let mut state = counter.lock().await;
            let (next, sum) = *state;
            if next > spec.target_count {
                return TaskOutcome::Finished(sum);
            }
            let Some(sum) = sum.checked_add(next) else {
                return TaskOutcome::Failed("counter overflow".into());
            };
            *state = (next + 1, sum);
            if next == spec.target_count {
                return TaskOutcome::Finished(sum);
            }
        }
        if delay.is_zero() {
            tokio::task::yield_now().await;
        } else {
            time::sleep(delay).await;
        }
    }
}

struct Tasks {
    rpc: Weak<TcpRpcService>,
    num_slots: u32,
    memory_pressure: Arc<AtomicBool>,
    active_heartbeats: AtomicBool,
    streaming_state: StreamingStateConfig,
    running: Mutex<HashMap<ExecutionAttemptID, RunningTask>>,
}

impl Tasks {
    fn check_admission(&self) -> Result<()> {
        if self.memory_pressure.load(Ordering::Acquire) {
            return Err(RhError::new(
                ErrorCode::Backpressure,
                "taskmanager under memory pressure, retry after RSS falls below the soft limit",
            ));
        }
        Ok(())
    }

    async fn deploy(self: Arc<Self>, deployment: Deployment) -> Result<()> {
        let Deployment {
            spec,
            attempt,
            slot_index,
            allocation_id,
            master_address,
            token,
            restored_state,
            streaming,
        } = deployment;
        if slot_index >= self.num_slots
            || attempt.execution_vertex_id.subtask_index.0 >= spec.parallelism
        {
            return Err(state_error("invalid slot or subtask index"));
        }
        let state: (u64, u64) = restored_state
            .as_deref()
            .map(decode)
            .transpose()?
            .unwrap_or((1, 0));
        if state.0 == 0 || state.0 - 1 > spec.target_count {
            return Err(state_error("invalid restored counter position"));
        }
        let rpc = service(&self.rpc)?;
        let master = Leader::connect(&rpc, &master_address, token.0).await?;
        let stream = match streaming {
            Some(pipeline) => Some(
                StreamingTask::deploy(&self, spec.clone(), pipeline, attempt, master.clone())
                    .await?,
            ),
            None => None,
        };
        let mut tasks = self.running.lock().unwrap();
        if let Some(task) = tasks.get(&attempt) {
            if task.allocation == allocation_id {
                return Ok(());
            }
            return Err(state_error("attempt already deployed"));
        }
        // RSS may have risen since the RM reserved this slot. Existing attempts
        // keep running and their idempotent deployment retries remain valid.
        self.check_admission()?;
        if tasks.values().any(|task| task.slot == slot_index) {
            return Err(state_error("slot already occupied"));
        }
        let counter = Arc::new(AsyncMutex::new(state));
        let output = master.clone();
        let work = counter.clone();
        let job_id = spec.job_id;
        let (stream, worker) = match stream {
            Some((task, worker)) => (Some(task), worker),
            None => (
                None,
                tokio::spawn(async move {
                    let outcome = count(work, &spec).await;
                    output
                        .notify("task_state_update", &(job_id, attempt, outcome))
                        .await;
                })
                .abort_handle(),
            ),
        };
        tasks.insert(
            attempt,
            RunningTask {
                job_id,
                slot: slot_index,
                allocation: allocation_id,
                master,
                counter,
                paused: None,
                pending: HashSet::new(),
                stream,
                worker,
            },
        );
        Ok(())
    }

    async fn trigger(
        self: Arc<Self>,
        attempt: ExecutionAttemptID,
        checkpoint_id: u64,
        stop: Option<StopMode>,
    ) -> Result<()> {
        let counter = {
            let tasks = self.running.lock().unwrap();
            let task = tasks
                .get(&attempt)
                .ok_or_else(|| state_error("unknown checkpoint attempt"))?;
            if let Some(stream) = &task.stream {
                if stop.is_some() {
                    return Err(state_error(
                        "synchronous stop is unavailable for streaming pipelines",
                    ));
                }
                return stream.trigger(checkpoint_id);
            }
            if task.paused.is_some() {
                return Err(state_error("source already stopping"));
            }
            task.counter.clone()
        };
        let position = counter.lock_owned().await;
        let mut tasks = self.running.lock().unwrap();
        let task = tasks
            .get_mut(&attempt)
            .ok_or_else(|| state_error("unknown checkpoint attempt"))?;
        let snapshot = Snapshot {
            job_id: task.job_id,
            attempt,
            checkpoint_id,
            state: encode(&*position)?,
        };
        if let Some(mode) = stop {
            task.paused = Some(PausedSource {
                id: checkpoint_id,
                mode,
                _position: position,
            });
        }
        task.pending.insert(checkpoint_id);
        let master = task.master.clone();
        // Never hold up cancellation on an acknowledgement in flight.
        tokio::spawn(async move {
            if let Err(error) = master.call::<()>("acknowledge_checkpoint", &snapshot).await {
                let decline = Decline {
                    job_id: snapshot.job_id,
                    attempt,
                    checkpoint_id,
                    message: error.message,
                };
                master.notify("decline_checkpoint", &decline).await;
            }
        });
        Ok(())
    }

    async fn complete(
        self: Arc<Self>,
        attempt: ExecutionAttemptID,
        id: u64,
        aborted: bool,
    ) -> Result<()> {
        if let Some(task) = self.running.lock().unwrap().get_mut(&attempt) {
            task.pending.remove(&id);
            if aborted && task.paused.as_ref().is_some_and(|pause| pause.id == id) {
                task.paused = None;
            }
        }
        Ok(())
    }

    async fn stop(
        self: Arc<Self>,
        (attempt, id, mode): (ExecutionAttemptID, u64, StopMode),
    ) -> Result<()> {
        let mut tasks = self.running.lock().unwrap();
        let task = tasks
            .get(&attempt)
            .ok_or_else(|| state_error("unknown stop attempt"))?;
        if task.pending.contains(&id)
            || !task
                .paused
                .as_ref()
                .is_some_and(|pause| (pause.id, pause.mode) == (id, mode))
        {
            return Err(state_error("source has no matching confirmed savepoint"));
        }
        tasks.remove(&attempt);
        Ok(())
    }
}

pub struct DistributedTaskExecutor {
    pub address: String,
    rpc: Arc<TcpRpcService>,
    tasks: Weak<Tasks>,
}

#[derive(Default)]
struct TaskExecutorResources {
    hardware: TaskManagerHardwareDescription,
    memory_configuration: TaskManagerMemoryConfiguration,
    memory_pressure: Option<Arc<AtomicBool>>,
    streaming_state: StreamingStateConfig,
}

impl DistributedTaskExecutor {
    pub async fn start(
        rpc: Arc<TcpRpcService>,
        resource_id: ResourceID,
        num_slots: u32,
        leaders: &ClusterLeaders,
        heartbeat_interval: Duration,
    ) -> Result<Self> {
        Self::start_configured(
            rpc,
            resource_id,
            num_slots,
            leaders,
            heartbeat_interval,
            TaskExecutorResources::default(),
        )
        .await
    }

    /// Publish the resolved process budget and gate new work on the live RSS flag.
    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_resources(
        rpc: Arc<TcpRpcService>,
        resource_id: ResourceID,
        num_slots: u32,
        leaders: &ClusterLeaders,
        heartbeat_interval: Duration,
        hardware: TaskManagerHardwareDescription,
        memory_configuration: TaskManagerMemoryConfiguration,
        memory_pressure: Arc<AtomicBool>,
    ) -> Result<Self> {
        Self::start_with_streaming_state(
            rpc,
            resource_id,
            num_slots,
            leaders,
            heartbeat_interval,
            hardware,
            memory_configuration,
            memory_pressure,
            StreamingStateConfig::default(),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_streaming_state(
        rpc: Arc<TcpRpcService>,
        resource_id: ResourceID,
        num_slots: u32,
        leaders: &ClusterLeaders,
        heartbeat_interval: Duration,
        hardware: TaskManagerHardwareDescription,
        memory_configuration: TaskManagerMemoryConfiguration,
        memory_pressure: Arc<AtomicBool>,
        streaming_state: StreamingStateConfig,
    ) -> Result<Self> {
        Self::start_configured(
            rpc,
            resource_id,
            num_slots,
            leaders,
            heartbeat_interval,
            TaskExecutorResources {
                hardware,
                memory_configuration,
                memory_pressure: Some(memory_pressure),
                streaming_state,
            },
        )
        .await
    }

    async fn start_configured(
        rpc: Arc<TcpRpcService>,
        resource_id: ResourceID,
        num_slots: u32,
        leaders: &ClusterLeaders,
        heartbeat_interval: Duration,
        resources: TaskExecutorResources,
    ) -> Result<Self> {
        if heartbeat_interval.is_zero() || num_slots == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "heartbeat interval and slot count must be positive",
            ));
        }
        let rm = Leader::connect(
            &rpc,
            &leaders.resource_manager_address,
            leaders.resource_manager_id.0,
        )
        .await?;
        let supports_slot_admission = resources.memory_pressure.is_some();
        let tasks = Arc::new(Tasks {
            rpc: Arc::downgrade(&rpc),
            num_slots,
            memory_pressure: resources.memory_pressure.unwrap_or_default(),
            active_heartbeats: AtomicBool::new(false),
            streaming_state: resources.streaming_state,
            running: Mutex::default(),
        });
        let server = Server::start(&rpc, "taskexecutor", None, tasks)?;
        let expected = (
            ResourceID::new(&leaders.resource_manager_address),
            leaders.resource_manager_id,
        );
        let worker_id = resource_id.clone();
        server.on(
            "request_heartbeat",
            move |tasks, request: (ResourceID, ResourceManagerId)| {
                let valid = request == expected;
                let resource_id = worker_id.clone();
                async move {
                    if !valid {
                        return Err(RhError::new(ErrorCode::Fencing, "stale heartbeat leader"));
                    }
                    tasks.active_heartbeats.store(true, Ordering::Release);
                    Ok(TaskExecutorHeartbeatPayload {
                        resource_id,
                        num_slots: tasks.num_slots,
                        deployed_tasks: tasks.running.lock().unwrap().len() as u32,
                    })
                }
            },
        )?;
        server.on("request_slot", |tasks, (): ()| async move {
            tasks.check_admission()
        })?;
        server.on("deploy_task", Tasks::deploy)?;
        StreamingTask::register(&server)?;
        server.on(
            "source_position",
            |tasks, attempt: ExecutionAttemptID| async move {
                let tasks = tasks.running.lock().unwrap();
                // A barrier has already frozen an earlier cursor. Do not let
                // live processing overtake it while publication is pending.
                Ok(tasks
                    .get(&attempt)
                    .filter(|task| {
                        task.stream.is_none() && task.pending.is_empty() && task.paused.is_none()
                    })
                    .and_then(|task| task.counter.try_lock().ok())
                    .map(|state| state.0 - 1))
            },
        )?;
        server.on(
            "cancel_task",
            |tasks, attempt: ExecutionAttemptID| async move {
                tasks.running.lock().unwrap().remove(&attempt);
                Ok(())
            },
        )?;
        server.on("trigger_checkpoint", |tasks, (attempt, id)| {
            tasks.trigger(attempt, id, None)
        })?;
        server.on(
            "trigger_synchronous_savepoint",
            |tasks, (attempt, id, mode)| tasks.trigger(attempt, id, Some(mode)),
        )?;
        server.on("confirm_checkpoint", |tasks, (attempt, id)| {
            tasks.complete(attempt, id, false)
        })?;
        server.on("abort_checkpoint", |tasks, (attempt, id)| {
            tasks.complete(attempt, id, true)
        })?;
        server.on("stop_task", Tasks::stop)?;
        let registration = TaskExecutorRegistration {
            info: RegisteredTaskExecutor {
                resource_id: resource_id.clone(),
                rpc_address: server.address.clone(),
                num_slots,
                free_slots: num_slots,
                hardware: resources.hardware,
                memory_configuration: resources.memory_configuration,
            },
            supports_slot_admission,
        };
        if let Err(error) = rm.call::<()>("register_task_executor", &registration).await {
            rpc.stop_server(&server.address).await?;
            return Err(error);
        }
        let tasks = Arc::downgrade(&server.state);
        tokio::spawn(async move {
            loop {
                time::sleep(heartbeat_interval).await;
                // A validated probe switches this worker to responding only.
                if tasks
                    .upgrade()
                    .is_none_or(|tasks| tasks.active_heartbeats.load(Ordering::Acquire))
                {
                    break;
                }
                if let Err(e) = rm.call::<()>("heartbeat", &resource_id).await {
                    if !matches!(e.code(), ErrorCode::Backpressure | ErrorCode::Rpc) {
                        break;
                    }
                }
            }
        });
        Ok(Self {
            address: server.address,
            tasks: Arc::downgrade(&server.state),
            rpc,
        })
    }

    /// Current deployments, including finished counters retained until job completion.
    pub fn deployed_attempts(&self) -> Vec<ExecutionAttemptID> {
        self.tasks
            .upgrade()
            .map(|tasks| tasks.running.lock().unwrap().keys().copied().collect())
            .unwrap_or_default()
    }

    /// Stop the endpoint, its running attempts and its heartbeat without a deregistration RPC.
    pub async fn shutdown(&self) -> Result<()> {
        self.rpc.stop_server(&self.address).await
    }
}

fn operator_id(job_id: JobID) -> OperatorID {
    OperatorID::from_bytes(*job_id.as_bytes())
}

fn state_bytes(state: &OperatorSubtaskState) -> Result<Vec<u8>> {
    match state
        .managed_operator_state
        .first()
        .map(|handle| &handle.delegate)
    {
        Some(StreamStateHandle::Inline(data)) => Ok(data.to_vec()),
        _ => Err(RhError::new(ErrorCode::Checkpoint, "missing counter state")),
    }
}

struct TcpTaskExecutorGateway {
    inner: Arc<TcpRpcGateway>,
    slot: SlotAssignment,
    master_address: String,
    operator: OperatorID,
}

impl RpcGateway for TcpTaskExecutorGateway {
    fn address(&self) -> &str {
        self.inner.address()
    }
    fn hostname(&self) -> &str {
        self.inner.hostname()
    }
}

impl TcpTaskExecutorGateway {
    async fn send(&self, method: &str, request: &impl Serialize) -> Result<()> {
        decode(&bounded(self.inner.call(method, encode(request)?)).await?)
    }
}

#[async_trait]
impl TaskExecutorGateway for TcpTaskExecutorGateway {
    async fn request_slot(
        &self,
        slot: u32,
        _: JobID,
        allocation: AllocationID,
        _: ResourceManagerId,
        _: Duration,
    ) -> Result<()> {
        // The RM has already reserved this exact slot for this gateway.
        if (slot, allocation) != (self.slot.slot_index, self.slot.allocation_id) {
            return Err(state_error("slot allocation mismatch"));
        }
        self.send("request_slot", &()).await
    }

    async fn submit_task(
        &self,
        task: TaskDeploymentDescriptor,
        token: JobMasterId,
        _: Duration,
    ) -> Result<()> {
        let MaybeOffloaded::Inline(info) = task.serialized_job_information else {
            return Err(state_error("counter job requires inline job information"));
        };
        let spec: DistributedJobSpec = decode(&info)?;
        if task.job_id != spec.job_id || task.allocation_id != self.slot.allocation_id {
            return Err(state_error("job or allocation mismatch"));
        }
        let restored_state = task
            .task_restore
            .map(|restore| {
                let state = restore.task_state_snapshot.subtask_states_by_operator_id;
                state_bytes(
                    state
                        .get(&self.operator)
                        .ok_or_else(|| state_error("missing restored operator"))?,
                )
            })
            .transpose()?;
        let streaming = match task.serialized_task_information {
            MaybeOffloaded::Inline(bytes) if !bytes.is_empty() => Some(decode(&bytes)?),
            _ => None,
        };
        let (restored_state, stream_restore) = if streaming.is_some() {
            (None, restored_state)
        } else {
            (restored_state, None)
        };
        self.send(
            "deploy_task",
            &Deployment {
                spec,
                attempt: task.execution_id,
                allocation_id: task.allocation_id,
                slot_index: self.slot.slot_index,
                master_address: self.master_address.clone(),
                token,
                restored_state,
                streaming,
            },
        )
        .await?;
        if let Some(data) = stream_restore.as_deref() {
            streaming::restore(&self.inner, task.job_id, task.execution_id, data).await?;
        }
        Ok(())
    }

    async fn cancel_task(&self, attempt: ExecutionAttemptID, _: Duration) -> Result<()> {
        self.send("cancel_task", &attempt).await
    }

    async fn update_partitions(
        &self,
        _: ExecutionAttemptID,
        partitions: Vec<ShuffleDescriptor>,
    ) -> Result<()> {
        if !partitions.is_empty() {
            return Err(state_error("counter tasks have no input partitions"));
        }
        Ok(())
    }

    async fn trigger_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
    ) -> Result<()> {
        self.send("trigger_checkpoint", &(attempt, barrier.id))
            .await
    }

    async fn trigger_synchronous_savepoint(
        &self,
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
        mode: StopMode,
    ) -> Result<()> {
        self.send(
            "trigger_synchronous_savepoint",
            &(attempt, barrier.id, mode),
        )
        .await
    }

    async fn stop_task(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        mode: StopMode,
        _: Duration,
    ) -> Result<()> {
        self.send("stop_task", &(attempt, id, mode)).await
    }

    async fn confirm_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        _: i64,
        _: Option<u64>,
    ) -> Result<()> {
        self.send("confirm_checkpoint", &(attempt, id)).await
    }

    async fn abort_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        _: Option<u64>,
        _: i64,
    ) -> Result<()> {
        self.send("abort_checkpoint", &(attempt, id)).await
    }
}

struct Control {
    rpc: Weak<TcpRpcService>,
    rm: Leader,
    events: String,
    token: JobMasterId,
}

struct Job {
    control: Arc<Control>,
    spec: DistributedJobSpec,
    graph: DefaultExecutionGraph,
    operator: OperatorID,
    initial_savepoint: Option<Arc<CompletedCheckpoint>>,
    deployed: HashMap<ExecutionAttemptID, Arc<TcpTaskExecutorGateway>>,
    store: Arc<dyn CompletedCheckpointStore>,
    counter: Arc<StandaloneCheckpointIDCounter>,
    coordinator: Option<Arc<DefaultCheckpointCoordinator>>,
    // Retain the last checkpoint's statistics when shutdown disposes its state.
    archived_checkpoint: Option<CheckpointInfo>,
    checkpoint_history: DistributedCheckpointHistory,
    // The client mailbox serializes triggers. Keep one accepted ACK per slot,
    // fenced by checkpoint ID so an aborted attempt cannot supply a later time.
    last_acks: HashMap<u32, (u64, i64)>,
    report: DistributedJobReport,
    stream: Option<StreamingJob>,
}

impl Job {
    fn new(
        spec: DistributedJobSpec,
        control: Arc<Control>,
        store: Arc<dyn CompletedCheckpointStore>,
        application: Option<&DistributedApplication>,
        pipeline: Option<StreamingPipeline>,
    ) -> Result<Self> {
        if let Some(pipeline) = &pipeline {
            pipeline.validate()?;
        }
        let target = u128::from(spec.target_count);
        if target * (target + 1) / 2 > u128::from(u64::MAX) {
            return Err(RhError::new(ErrorCode::Config, "counter sum exceeds u64"));
        }
        let job_id = spec.job_id;
        let (graph, operator, initial_savepoint) = if let Some(app) = application {
            let vertex = app.counter_vertex()?;
            if app.graph.job_id != job_id
                || app.graph.job_name != spec.name
                || vertex.parallelism != spec.parallelism
            {
                return Err(state_error(
                    "submission does not match the bound application graph",
                ));
            }
            let operator = vertex
                .operator_ids
                .first()
                .copied()
                .unwrap_or_else(|| operator_id(job_id));
            (
                DefaultExecutionGraphBuilder::build(&app.graph)?,
                operator,
                app.restore(operator)?.map(Arc::new),
            )
        } else {
            (
                DefaultExecutionGraphBuilder::build(&spec.job_graph())?,
                operator_id(job_id),
                None,
            )
        };
        let checkpoints = store.all_checkpoints();
        if checkpoints.iter().any(|c| c.job_id != job_id) {
            return Err(state_error("checkpoint store belongs to another job"));
        }
        let counter = Arc::new(StandaloneCheckpointIDCounter::new());
        if let Some(latest) = checkpoints.last().or(initial_savepoint.as_ref()) {
            counter.set_count(
                latest
                    .checkpoint_id
                    .checked_add(1)
                    .ok_or_else(|| state_error("checkpoint IDs exhausted"))?,
            )?;
        }
        let mut job = Self {
            control,
            spec,
            graph,
            operator,
            initial_savepoint,
            store,
            counter,
            coordinator: None,
            archived_checkpoint: None,
            checkpoint_history: DistributedCheckpointHistory::default(),
            last_acks: HashMap::new(),
            deployed: HashMap::new(),
            stream: pipeline.map(StreamingJob::new),
            report: DistributedJobReport {
                streaming: None,
                job_id,
                status: JobStatus::Created,
                completed_checkpoints: Vec::new(),
                latest_savepoint: None,
                stop_mode: None,
                failover_count: 0,
                restored_from_checkpoint: None,
                outputs: BTreeMap::new(),
            },
        };
        for checkpoint in checkpoints {
            job.record_checkpoint(&checkpoint, SnapshotKind::Checkpoint);
        }
        Ok(job)
    }

    fn record_checkpoint(&mut self, checkpoint: &CompletedCheckpoint, kind: SnapshotKind) {
        let info = CheckpointInfo::from(checkpoint);
        match kind {
            SnapshotKind::Checkpoint => self.report.completed_checkpoints.push(info.checkpoint_id),
            _ => self.report.latest_savepoint = Some(info.clone()),
        }
        let trigger = checkpoint.timestamp;
        let completion = checkpoint.completion_timestamp.max(trigger);
        let states = checkpoint.operator_states.get(&self.operator);
        let subtasks = (0..self.spec.parallelism)
            .map(|index| {
                // Recovered metadata retains completion time but no individual ACKs.
                let ack_timestamp = self
                    .last_acks
                    .get(&index)
                    .filter(|(id, _)| *id == checkpoint.checkpoint_id)
                    .map_or(completion, |&(_, time)| time.max(trigger));
                // Each distributed counter writes its full managed state inline.
                let state_size = states
                    .and_then(|s| s.get(&flink_core::SubtaskIndex(index)))
                    .into_iter()
                    .flat_map(|s| &s.managed_operator_state)
                    .map(|handle| handle.delegate.state_size())
                    .sum();
                CheckpointSubtask {
                    ack_timestamp,
                    state_size,
                }
            })
            .collect();
        self.checkpoint_history
            .completed
            .push(DistributedCheckpoint {
                info,
                kind,
                trigger_timestamp: trigger,
                completion_timestamp: completion,
                subtasks,
            });
    }

    fn coordinator(&self) -> Result<Arc<DefaultCheckpointCoordinator>> {
        self.coordinator
            .clone()
            .ok_or_else(|| state_error("job is not running"))
    }

    fn rebuild_coordinator(&mut self) -> Result<()> {
        let attempts: Vec<_> = self.deployed.keys().copied().collect();
        let plan = CheckpointExecutionPlan {
            tasks_to_trigger: attempts.clone(),
            tasks_to_ack: attempts.clone(),
            tasks_to_commit_to: attempts,
            gateways: self
                .deployed
                .iter()
                .map(|(&attempt, gateway)| {
                    (attempt, gateway.clone() as Arc<dyn TaskExecutorGateway>)
                })
                .collect(),
        };
        self.coordinator = Some(Arc::new(DefaultCheckpointCoordinator::new(
            self.spec.job_id,
            CheckpointCoordinatorConfig {
                checkpoint_timeout: RPC_TIMEOUT / 2,
                ..Default::default()
            },
            plan,
            self.counter.clone(),
            self.store.clone(),
        )?));
        Ok(())
    }

    fn counter_state<'a>(
        &self,
        checkpoint: &'a CompletedCheckpoint,
        vertex: ExecutionVertexID,
    ) -> Result<&'a OperatorSubtaskState> {
        let states = checkpoint
            .operator_states
            .get(&self.operator)
            .filter(|states| {
                checkpoint.job_id == self.spec.job_id
                    && states.len() == self.spec.parallelism as usize
            })
            .ok_or_else(|| {
                RhError::new(ErrorCode::Checkpoint, "incompatible counter checkpoint")
            })?;
        states
            .get(&vertex.subtask_index)
            .ok_or_else(|| RhError::new(ErrorCode::Checkpoint, "missing subtask checkpoint"))
    }

    fn restore(
        &self,
        checkpoint: &CompletedCheckpoint,
        vertex: ExecutionVertexID,
    ) -> Result<JobManagerTaskRestore> {
        let state = self.counter_state(checkpoint, vertex)?;
        Ok(JobManagerTaskRestore {
            restore_checkpoint_id: checkpoint.checkpoint_id,
            task_state_snapshot: TaskStateSnapshot {
                subtask_states_by_operator_id: HashMap::from([(self.operator, state.clone())]),
                ..Default::default()
            },
        })
    }

    async fn deploy(&mut self) -> Result<()> {
        let latest = self
            .store
            .latest_checkpoint()
            .or_else(|| self.initial_savepoint.clone());
        let attempts: Vec<_> = self
            .graph
            .execution_vertices()
            .iter()
            .filter(|v| v.state() == ExecutionState::Created)
            .map(|v| v.attempt_id)
            .collect();
        let count = attempts.len() as u32;
        let request = if self.stream.is_some() {
            SlotRequest::Streaming {
                streaming_slots: count,
            }
        } else {
            SlotRequest::Legacy(count)
        };
        let slots: Vec<SlotAssignment> = self.control.rm.call("allocate_slots", &request).await?;
        if let Err(error) = self
            .deploy_attempts(&attempts, &slots, latest.as_deref())
            .await
        {
            // Reservations are atomic even if only a prefix reached its TaskExecutor.
            self.cancel(&attempts, None).await;
            self.control.rm.call::<()>("release_slots", &slots).await?;
            return Err(error);
        }
        self.report.restored_from_checkpoint = latest.map(|c| c.checkpoint_id);
        self.checkpoint_history.restored = self
            .report
            .restored_from_checkpoint
            .map(|id| (id, timestamp_millis()));
        self.rebuild_coordinator()
    }

    async fn deploy_attempts(
        &mut self,
        attempts: &[ExecutionAttemptID],
        slots: &[SlotAssignment],
        latest: Option<&CompletedCheckpoint>,
    ) -> Result<()> {
        let rpc = service(&self.control.rpc)?;
        self.graph.transition_to_running()?;
        for (&attempt, slot) in attempts.iter().zip(slots) {
            self.graph
                .update_state(attempt, ExecutionState::Scheduled)?;
            let gateway = Arc::new(TcpTaskExecutorGateway {
                inner: bounded(rpc.connect(&slot.rpc_address)).await?,
                slot: slot.clone(),
                master_address: self.control.events.clone(),
                operator: self.operator,
            });
            let descriptor = TaskDeploymentDescriptor {
                job_id: self.spec.job_id,
                execution_id: attempt,
                allocation_id: slot.allocation_id,
                serialized_job_information: MaybeOffloaded::Inline(encode(&self.spec)?),
                serialized_task_information: MaybeOffloaded::Inline(match &self.stream {
                    Some(stream) => stream.task_information()?,
                    None => Vec::new(),
                }),
                produced_partitions: Vec::new(),
                input_gates: Vec::new(),
                task_restore: latest
                    .map(|c| self.restore(c, attempt.execution_vertex_id))
                    .transpose()?,
            };
            self.graph
                .update_state(attempt, ExecutionState::Deploying)?;
            self.deployed.insert(attempt, gateway.clone());
            gateway
                .submit_task(descriptor, self.control.token, RPC_TIMEOUT)
                .await?;
            self.graph.update_state(attempt, ExecutionState::Running)?;
        }
        if self.stream.is_some() {
            self.start_stream(latest).await?;
        }
        Ok(())
    }

    async fn cancel(
        &mut self,
        attempts: &[ExecutionAttemptID],
        lost: Option<&ResourceID>,
    ) -> Vec<SlotAssignment> {
        let mut slots = Vec::new();
        for attempt in attempts {
            if let Some(gateway) = self.deployed.remove(attempt) {
                if Some(&gateway.slot.resource_id) != lost {
                    let _ = gateway.cancel_task(*attempt, RPC_TIMEOUT).await;
                }
                slots.push(gateway.slot.clone());
            }
        }
        slots
    }

    fn abort_pending(&mut self, cause: RhError) {
        if let Some(coordinator) = self.coordinator.take() {
            coordinator.abort_pending_checkpoints(cause);
        }
    }

    async fn finish(&mut self) -> Result<()> {
        self.abort_pending(RhError::new(ErrorCode::Cancelled, "job terminated"));
        self.archive_stream()?;
        let attempts: Vec<_> = self.deployed.keys().copied().collect();
        let slots = self.cancel(&attempts, None).await;
        self.control.rm.call("release_slots", &slots).await
    }

    async fn cancel_job(&mut self) -> Result<()> {
        let status = self.graph.status();
        if status.is_terminal() {
            return Err(state_error(format!(
                "job {} is already {status:?}",
                self.spec.job_id
            )));
        }
        self.graph.begin_cancellation()?;
        let shutdown = if let Some(coordinator) = self.coordinator.take() {
            self.archived_checkpoint = self.store.latest_checkpoint().as_deref().map(Into::into);
            coordinator.shutdown(JobStatus::Canceled).await
        } else {
            Ok(())
        };

        // Keep the assignments until both sides acknowledge. Both RPCs are
        // idempotent, so a retry after a failed response can finish cleanup.
        let mut cancellations = tokio::task::JoinSet::new();
        for (&attempt, gateway) in &self.deployed {
            let gateway = gateway.clone();
            cancellations.spawn(async move {
                gateway
                    .cancel_task(attempt, RPC_TIMEOUT)
                    .await
                    .map(|()| attempt)
            });
        }
        let mut confirmed = Vec::new();
        let mut result = Ok(());
        while let Some(reply) = cancellations.join_next().await {
            match reply
                .map_err(|e| state_error(e.to_string()))
                .and_then(|r| r)
            {
                Ok(attempt) => confirmed.push(attempt),
                Err(error) => result = Err(error),
            }
        }
        let slots: Vec<_> = confirmed.iter().map(|a| &self.deployed[a].slot).collect();
        self.control.rm.call::<()>("release_slots", &slots).await?;
        for attempt in confirmed {
            self.deployed.remove(&attempt);
            self.graph.update_state(attempt, ExecutionState::Canceled)?;
        }
        result?;
        self.graph.cancel();
        self.archive_stream()?;
        shutdown
    }

    // Synchronous stop has already confirmed and stopped every deployed source.
    // Both Flink stop modes finish the executions. Only DRAIN emits end-of-input.
    async fn finish_savepoint(
        &mut self,
        saved: &CompletedCheckpoint,
        mode: StopMode,
    ) -> Result<()> {
        for &attempt in self.deployed.keys() {
            let vertex = attempt.execution_vertex_id;
            if mode == StopMode::Terminate {
                let state = self.counter_state(saved, vertex)?;
                let (_, sum): (u64, u64) = decode(&state_bytes(state)?)?;
                self.report.outputs.insert(vertex.subtask_index.0, sum);
            }
            self.graph.update_state(attempt, ExecutionState::Finished)?;
        }
        self.report.stop_mode = Some(mode);
        self.coordinator = None;
        let slots: Vec<_> = self
            .deployed
            .drain()
            .map(|(_, gateway)| gateway.slot.clone())
            .collect();
        self.control.rm.call("release_slots", &slots).await
    }

    async fn recover(
        &mut self,
        failed: Vec<ExecutionAttemptID>,
        lost: Option<&ResourceID>,
        cause: RhError,
    ) -> Result<()> {
        if failed.is_empty() || self.graph.status() != JobStatus::Running {
            return Ok(());
        }
        if self
            .coordinator
            .as_ref()
            .is_some_and(|c| c.stop_mode().is_some())
        {
            // Some regions may already have stopped. They cannot participate in
            // a partial restart after the final barrier has been committed.
            self.graph.fail_job(cause, 0);
            return self.finish().await;
        }
        if let Some(stream) = &mut self.stream {
            // Never loop forever on an unreadable image or a broken state
            // directory. A newly committed checkpoint renews the retry.
            if std::mem::replace(&mut stream.retrying, true) {
                self.graph.fail_job(cause, 0);
                return self.finish().await;
            }
        }
        let mut affected = HashSet::new();
        for attempt in failed {
            self.graph.update_state(attempt, ExecutionState::Failed)?;
            let strategy =
                RestartPipelinedRegionFailoverStrategy::new(self.graph.scheduling_topology());
            affected.extend(strategy.tasks_needing_restart(attempt.execution_vertex_id, &cause)?);
        }
        if self.stream.is_some() {
            // All sources and consumers share one pipelined region. Rebuild
            // every channel from the same durable cut on any attempt loss.
            affected.extend(self.deployed.keys().map(|a| a.execution_vertex_id));
        }
        self.abort_pending(cause);
        let attempts: Vec<_> = self
            .deployed
            .keys()
            .filter(|a| affected.contains(&a.execution_vertex_id))
            .copied()
            .collect();
        for attempt in &attempts {
            self.report
                .outputs
                .remove(&attempt.execution_vertex_id.subtask_index.0);
        }
        let slots = self.cancel(&attempts, lost).await;
        self.report.failover_count += 1;
        let result = async {
            self.control.rm.call::<()>("release_slots", &slots).await?;
            self.graph.restart_matching(|id| affected.contains(&id))?;
            self.deploy().await
        }
        .await;
        if let Err(error) = result {
            self.graph.fail_job(error, 0);
            self.finish().await?;
        }
        Ok(())
    }

    fn acknowledge(&mut self, snapshot: Snapshot) -> Result<()> {
        if self.graph.status() != JobStatus::Running
            || !self.deployed.contains_key(&snapshot.attempt)
        {
            return Ok(());
        }
        let state = OperatorSubtaskState {
            managed_operator_state: vec![OperatorStateHandle {
                state_name_to_partition_offsets: HashMap::new(),
                delegate: StreamStateHandle::Inline(snapshot.state.into()),
            }],
            ..Default::default()
        };
        let received = timestamp_millis();
        let accepted = self
            .coordinator()?
            .receive_acknowledge_message(AcknowledgeCheckpoint {
                job_id: snapshot.job_id,
                execution_id: snapshot.attempt,
                checkpoint_id: snapshot.checkpoint_id,
                metrics: Default::default(),
                subtask_state: TaskStateSnapshot {
                    subtask_states_by_operator_id: HashMap::from([(self.operator, state)]),
                    ..Default::default()
                },
            })?;
        if accepted {
            self.last_acks.insert(
                snapshot.attempt.execution_vertex_id.subtask_index.0,
                (snapshot.checkpoint_id, received),
            );
        }
        Ok(())
    }

    async fn update(&mut self, attempt: ExecutionAttemptID, outcome: TaskOutcome) -> Result<()> {
        let index = attempt.execution_vertex_id.subtask_index.0;
        if self.graph.status() != JobStatus::Running
            || !self.deployed.contains_key(&attempt)
            || self.report.outputs.contains_key(&index)
        {
            return Ok(());
        }
        match outcome {
            TaskOutcome::Finished(sum) => {
                if self.graph.update_state(attempt, ExecutionState::Finished)? {
                    self.report.outputs.insert(index, sum);
                    if self.graph.status() == JobStatus::Finished {
                        self.finish().await?;
                    }
                }
                Ok(())
            }
            TaskOutcome::Failed(message) => {
                self.recover(vec![attempt], None, state_error(message))
                    .await
            }
        }
    }
}

#[derive(Default)]
struct Jobs(AsyncMutex<HashMap<JobID, Job>>);

impl Jobs {
    async fn cancel_job(self: Arc<Self>, id: JobID) -> Result<CancelJobResponse> {
        let mut jobs = self.0.lock().await;
        let Some(job) = jobs.get_mut(&id) else {
            return Ok(CancelJobResponse::NotFound);
        };
        job.cancel_job().await?;
        Ok(CancelJobResponse::Canceled)
    }

    async fn lookup(&self, id: JobID) -> Result<MappedMutexGuard<'_, Job>> {
        MutexGuard::try_map(self.0.lock().await, |jobs| jobs.get_mut(&id))
            .map_err(|_| state_error(format!("unknown job {id}")))
    }

    async fn trigger(self: Arc<Self>, id: JobID) -> Result<u64> {
        let _guard = self.stream_guard(id).await?;
        self.checkpoint(id).await
    }

    async fn checkpoint(&self, id: JobID) -> Result<u64> {
        let coordinator = self.lookup(id).await?.coordinator()?;
        // No job lock is held while the worker event mailbox processes ACKs,
        // declines and failovers. Return only after durable store publication.
        let result = coordinator.trigger_checkpoint(false).await;
        let mut job = self.lookup(id).await?;
        let completed = match result {
            Ok(completed) => completed,
            Err(error) => {
                job.recover_barrier(&coordinator, &error).await?;
                return Err(error);
            }
        };
        // A filesystem store assigns its own external pointer at publication.
        let stored = job
            .store
            .latest_checkpoint()
            .filter(|c| c.checkpoint_id == completed.checkpoint_id);
        job.record_checkpoint(
            stored.as_deref().unwrap_or(&completed),
            SnapshotKind::Checkpoint,
        );
        if let Some(stream) = &mut job.stream {
            stream.retrying = false;
            job.report.streaming = Some(job.stream_report(&completed)?);
        }
        Ok(completed.checkpoint_id)
    }

    async fn savepoint(
        self: Arc<Self>,
        id: JobID,
        target_dir: Option<PathBuf>,
        stop: Option<bool>,
    ) -> Result<SavepointResult> {
        let _guard = self.stream_guard(id).await?;
        if _guard.is_some() && stop.is_some() {
            return Err(state_error(
                "synchronous stop is unavailable for streaming pipelines",
            ));
        }
        let coordinator = self.lookup(id).await?.coordinator()?;
        let result = match stop {
            Some(drain) => coordinator.stop_with_savepoint(target_dir, drain).await,
            None => coordinator.trigger_savepoint(target_dir).await,
        };
        let mut job = self.lookup(id).await?;
        let saved = match result {
            Ok(saved) => saved,
            Err(error) => {
                job.recover_barrier(&coordinator, &error).await?;
                if coordinator.stop_mode().is_some() {
                    // A stop RPC failed after publication. Preserve the pointer
                    // and clean up all attempts, including partially stopped ones.
                    if let Some(saved) = coordinator.latest_savepoint() {
                        job.record_checkpoint(&saved, SnapshotKind::SyncSavepoint);
                    }
                    if job
                        .coordinator
                        .as_ref()
                        .is_some_and(|c| Arc::ptr_eq(c, &coordinator))
                    {
                        job.graph.fail_job(state_error(&error.message), 0);
                        job.finish().await?;
                    }
                }
                return Err(error);
            }
        };
        let info = SavepointResult::from(saved.as_ref());
        let kind = if stop.is_some() {
            SnapshotKind::SyncSavepoint
        } else {
            SnapshotKind::Savepoint
        };
        job.record_checkpoint(&saved, kind);
        if let Some(mode) = coordinator.stop_mode() {
            if !job
                .coordinator
                .as_ref()
                .is_some_and(|c| Arc::ptr_eq(c, &coordinator))
            {
                return Err(state_error("job changed while stopping with savepoint"));
            }
            job.finish_savepoint(&saved, mode).await?;
        }
        Ok(info)
    }

    async fn list(self: Arc<Self>, (): ()) -> Result<Vec<JobSummary>> {
        let mut jobs: Vec<_> = self
            .0
            .lock()
            .await
            .values()
            .map(|job| JobSummary {
                job_id: job.spec.job_id,
                name: job.spec.name.clone(),
                status: job.graph.status(),
                latest_checkpoint: job
                    .archived_checkpoint
                    .clone()
                    .or_else(|| job.store.latest_checkpoint().as_deref().map(Into::into)),
                latest_savepoint: job.report.latest_savepoint.clone(),
            })
            .collect();
        jobs.sort_unstable_by_key(|job| job.job_id);
        Ok(jobs)
    }

    async fn overview(&self, rm: &Leader) -> Result<ClusterOverview> {
        let jobs = self.0.lock().await;
        let workers: Vec<RegisteredTaskExecutor> = rm.call("list_task_executors", &()).await?;
        let mut overview = ClusterOverview {
            taskmanagers: workers.len(),
            slots_total: workers.iter().map(|w| u64::from(w.num_slots)).sum(),
            slots_available: workers.iter().map(|w| u64::from(w.free_slots)).sum(),
            flink_version: env!("CARGO_PKG_VERSION").into(),
            ..Default::default()
        };
        for job in jobs.values() {
            match job.graph.status() {
                JobStatus::Finished => overview.jobs_finished += 1,
                JobStatus::Canceled | JobStatus::Suspended => overview.jobs_cancelled += 1,
                JobStatus::Failed => overview.jobs_failed += 1,
                _ => overview.jobs_running += 1,
            }
        }
        Ok(overview)
    }

    async fn query(self: Arc<Self>, id: JobID) -> Result<DistributedJobReport> {
        let job = self.lookup(id).await?;
        Ok(DistributedJobReport {
            status: job.graph.status(),
            ..job.report.clone()
        })
    }

    async fn source_position(self: Arc<Self>, id: JobID) -> Result<Option<u64>> {
        let deployed = self.lookup(id).await?.deployed.clone();
        let mut frontier = None;
        for (attempt, gateway) in deployed {
            let response =
                bounded(gateway.inner.call("source_position", encode(&attempt)?)).await?;
            let Some(position) = decode::<Option<u64>>(&response)? else {
                return Ok(None);
            };
            frontier = Some(position.min(frontier.unwrap_or(u64::MAX)));
        }
        Ok(frontier)
    }

    async fn lost(self: Arc<Self>, loss: WorkerLoss) -> Result<()> {
        for job in self.0.lock().await.values_mut() {
            if job.graph.status() == JobStatus::Cancelling {
                // Expired registrations and their reservations are already gone.
                job.deployed
                    .retain(|_, gateway| !loss.matches(&gateway.slot));
                if job.deployed.is_empty() {
                    job.graph.cancel();
                }
                continue;
            }
            let failed = job
                .deployed
                .iter()
                .filter(|(_, gateway)| loss.matches(&gateway.slot))
                .map(|(&attempt, gateway)| {
                    // A one-way partition can leave an old attempt running.
                    // Never wait for the expired peer on the recovery path.
                    if loss.allocations.is_some() {
                        let gateway = gateway.clone();
                        tokio::spawn(async move {
                            let _ = gateway.cancel_task(attempt, RPC_TIMEOUT).await;
                        });
                    }
                    attempt
                })
                .collect();
            job.recover(
                failed,
                Some(&loss.id),
                RhError::new(
                    ErrorCode::Network,
                    format!("lost task executor {}", loss.id),
                ),
            )
            .await?;
        }
        Ok(())
    }

    fn register_events(server: &Server<'_, Self>) -> Result<()> {
        server.on("cancel_job", Jobs::cancel_job)?;
        StreamingJob::register(server)?;
        server.on("acknowledge_checkpoint", |jobs, ack: Snapshot| async move {
            jobs.lookup(ack.job_id).await?.acknowledge(ack)
        })?;
        server.on("decline_checkpoint", |jobs, decline: Decline| async move {
            let job = jobs.lookup(decline.job_id).await?;
            if job.graph.status() == JobStatus::Running
                && job.deployed.contains_key(&decline.attempt)
            {
                let cause = RhError::new(ErrorCode::Checkpoint, decline.message);
                job.coordinator()?.receive_decline_message(
                    decline.checkpoint_id,
                    decline.attempt,
                    cause,
                )?;
            }
            Ok(())
        })?;
        server.on(
            "task_state_update",
            |jobs, (id, attempt, outcome)| async move {
                jobs.lookup(id).await?.update(attempt, outcome).await
            },
        )?;
        server.on("notify_task_executor_lost", Jobs::lost)
    }
}

pub struct DistributedJobMaster {
    pub leaders: ClusterLeaders,
    jobs: Arc<Jobs>,
    rpc: Arc<TcpRpcService>,
    events: String,
    discovery: String,
}

impl DistributedJobMaster {
    /// Start a JobMaster with a single job's checkpoint store.
    pub async fn start(
        rpc: Arc<TcpRpcService>,
        id: JobMasterId,
        rm_address: &str,
        rm_id: ResourceManagerId,
        store: Arc<dyn CompletedCheckpointStore>,
    ) -> Result<Self> {
        Self::start_with_store_factory(rpc, id, rm_address, rm_id, move |_| Ok(store.clone())).await
    }

    /// A long-running cluster creates a separate store for each submitted job.
    pub async fn start_with_store_factory(
        rpc: Arc<TcpRpcService>,
        id: JobMasterId,
        rm_address: &str,
        rm_id: ResourceManagerId,
        create_store: impl Fn(JobID) -> Result<Arc<dyn CompletedCheckpointStore>>
            + Send
            + Sync
            + 'static,
    ) -> Result<Self> {
        Self::start_configured(rpc, id, rm_address, rm_id, create_store, None).await
    }

    pub async fn start_for_application(
        rpc: Arc<TcpRpcService>,
        id: JobMasterId,
        rm_address: &str,
        rm_id: ResourceManagerId,
        application: DistributedApplication,
    ) -> Result<Self> {
        Self::start_configured(
            rpc,
            id,
            rm_address,
            rm_id,
            |_| Ok(Arc::new(crate::StandaloneCompletedCheckpointStore::new(2)?)),
            Some(application),
        )
        .await
    }

    async fn start_configured(
        rpc: Arc<TcpRpcService>,
        id: JobMasterId,
        rm_address: &str,
        rm_id: ResourceManagerId,
        create_store: impl Fn(JobID) -> Result<Arc<dyn CompletedCheckpointStore>>
            + Send
            + Sync
            + 'static,
        application: Option<DistributedApplication>,
    ) -> Result<Self> {
        let rm = Leader::connect(&rpc, rm_address, rm_id.0).await?;
        let jobs = Arc::new(Jobs::default());
        let server = Server::start(&rpc, "jobmaster", Some(id.0), jobs.clone())?;
        Jobs::register_events(&server)?;
        // The client mailbox can be waiting for a checkpoint when a worker calls back.
        let events = Server::start(&rpc, "jobmaster/events", Some(id.0), jobs.clone())?;
        Jobs::register_events(&events)?;
        rm.call::<()>("register_job_master", &(&events.address, id))
            .await?;
        let overview_rm = rm.clone();
        server.on("cluster_overview", move |jobs, (): ()| {
            let rm = overview_rm.clone();
            async move { jobs.overview(&rm).await }
        })?;
        let control = Arc::new(Control {
            rpc: Arc::downgrade(&rpc),
            rm,
            events: events.address.clone(),
            token: id,
        });
        let create_store = Arc::new(create_store);
        let application = application.map(Arc::new);
        server.on("submit_job", move |jobs, submission: Submission| {
            let Submission {
                spec,
                streaming_pipeline,
            } = submission;
            let control = control.clone();
            let create_store = create_store.clone();
            let application = application.clone();
            async move {
                let id = spec.job_id;
                let mut jobs = jobs.0.lock().await;
                if jobs.contains_key(&id) {
                    return Err(state_error("job already submitted"));
                }
                let store = create_store(id)?;
                if jobs.values().any(|job| Arc::ptr_eq(&job.store, &store)) {
                    return Err(state_error(
                        "checkpoint store already assigned to another job",
                    ));
                }
                let mut job = Job::new(
                    spec,
                    control,
                    store,
                    application.as_deref(),
                    streaming_pipeline,
                )?;
                job.deploy().await?;
                jobs.insert(id, job);
                Ok(id)
            }
        })?;
        server.on("trigger_checkpoint", Jobs::trigger)?;
        server.on("trigger_savepoint", |jobs, (id, target)| {
            jobs.savepoint(id, target, None)
        })?;
        server.on("stop_with_savepoint", |jobs, (id, target, drain)| {
            jobs.savepoint(id, target, Some(drain))
        })?;
        server.on("list_jobs", Jobs::list)?;
        server.on("query_job_status", Jobs::query)?;
        server.on("query_source_position", Jobs::source_position)?;
        server.on("query_job_checkpoints", |jobs, id: JobID| async move {
            Ok(jobs
                .0
                .lock()
                .await
                .get(&id)
                .map(|job| job.checkpoint_history.clone()))
        })?;
        let leaders = ClusterLeaders {
            resource_manager_address: rm_address.to_owned(),
            resource_manager_id: rm_id,
            job_master_address: server.address,
            job_master_id: id,
        };
        let discovery = Server::start(&rpc, "leaders", None, Arc::new(leaders.clone()))?;
        discovery.on("get_leaders", |leaders, (): ()| async move {
            Ok((*leaders).clone())
        })?;
        Ok(Self {
            leaders,
            jobs,
            events: events.address,
            discovery: discovery.address,
            rpc,
        })
    }

    pub fn address(&self) -> &str {
        &self.leaders.job_master_address
    }

    pub async fn shutdown(&self) -> Result<()> {
        self.rpc.stop_server(&self.discovery).await?;
        self.rpc.stop_server(self.address()).await?;
        // Fence submissions and release remote deployments while the RM is
        // reachable. Shutting down a session preserves its recovery checkpoints.
        let mut result = Ok(());
        for job in self.jobs.0.lock().await.values_mut() {
            if !job.graph.status().is_terminal() {
                job.graph
                    .suspend(RhError::new(ErrorCode::Cancelled, "JobMaster shut down"));
                if let Some(coordinator) = job.coordinator.take() {
                    result = result.and(coordinator.shutdown(JobStatus::Suspended).await);
                }
                result = result.and(job.finish().await);
            }
        }
        result.and(self.rpc.stop_server(&self.events).await)
    }
}

#[derive(Serialize, Deserialize)]
struct Submission {
    #[serde(flatten)]
    spec: DistributedJobSpec,
    #[serde(default)]
    streaming_pipeline: Option<StreamingPipeline>,
}

#[derive(Clone)]
pub struct DistributedClusterClient {
    rm: Leader,
    jm: Leader,
    events: Leader,
}

impl DistributedClusterClient {
    pub async fn connect(rpc: &TcpRpcService, leaders: &ClusterLeaders) -> Result<Self> {
        Ok(Self {
            rm: Leader::connect(
                rpc,
                &leaders.resource_manager_address,
                leaders.resource_manager_id.0,
            )
            .await?,
            jm: Leader::connect(rpc, &leaders.job_master_address, leaders.job_master_id.0).await?,
            events: Leader::connect(
                rpc,
                &format!("{}/events", leaders.job_master_address),
                leaders.job_master_id.0,
            )
            .await?,
        })
    }

    pub async fn submit_job(&self, spec: DistributedJobSpec) -> Result<JobID> {
        self.jm.call("submit_job", &spec).await
    }

    pub async fn submit_streaming_job(
        &self,
        spec: DistributedJobSpec,
        pipeline: StreamingPipeline,
    ) -> Result<JobID> {
        pipeline.validate()?;
        self.jm
            .call(
                "submit_job",
                &Submission {
                    spec,
                    streaming_pipeline: Some(pipeline),
                },
            )
            .await
    }

    /// Interrupt even a JobMaster currently waiting on a checkpoint in its
    /// client mailbox. The event mailbox uses the same leader fencing token.
    pub async fn cancel_job(&self, job_id: JobID) -> std::result::Result<(), CancelJobError> {
        match self
            .events
            .call("cancel_job", &job_id)
            .await
            .map_err(CancelJobError::Operation)?
        {
            CancelJobResponse::Canceled => Ok(()),
            CancelJobResponse::NotFound => Err(CancelJobError::NotFound(job_id)),
        }
    }

    pub async fn trigger_checkpoint(&self, job_id: JobID) -> Result<u64> {
        self.jm.call("trigger_checkpoint", &job_id).await
    }

    pub async fn trigger_savepoint(
        &self,
        job_id: JobID,
        target_dir: Option<PathBuf>,
    ) -> Result<SavepointResult> {
        self.jm
            .call("trigger_savepoint", &(job_id, target_dir))
            .await
    }

    pub async fn stop_with_savepoint(
        &self,
        job_id: JobID,
        target_dir: Option<PathBuf>,
        drain: bool,
    ) -> Result<SavepointResult> {
        self.jm
            .call("stop_with_savepoint", &(job_id, target_dir, drain))
            .await
    }

    pub async fn cluster_overview(&self) -> Result<ClusterOverview> {
        self.jm.call("cluster_overview", &()).await
    }

    pub async fn list_jobs(&self) -> Result<Vec<JobSummary>> {
        self.jm.call("list_jobs", &()).await
    }

    pub async fn query_job_status(&self, job_id: JobID) -> Result<DistributedJobReport> {
        self.jm.call("query_job_status", &job_id).await
    }

    /// Largest prefix observed on every running source outside a barrier.
    pub async fn query_source_position(&self, job_id: JobID) -> Result<Option<u64>> {
        self.jm.call("query_source_position", &job_id).await
    }

    pub async fn query_job_checkpoints(
        &self,
        job_id: JobID,
    ) -> Result<Option<DistributedCheckpointHistory>> {
        self.jm.call("query_job_checkpoints", &job_id).await
    }

    pub async fn list_task_executors(&self) -> Result<Vec<RegisteredTaskExecutor>> {
        self.rm.call("list_task_executors", &()).await
    }

    pub async fn task_executor_heartbeat(
        &self,
        id: &ResourceID,
    ) -> Result<Option<TaskExecutorHeartbeatPayload>> {
        self.rm.call("task_executor_heartbeat", id).await
    }
}
