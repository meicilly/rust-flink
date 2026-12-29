//! One JobManager and two TaskManagers in separate copies of this test binary.
//! Each TM starts with a source and a keyed sum. All four shuffle edges use
//! TCP, including the two that stay on the same worker. Only checkpoint files
//! are shared. The controller never tells the JM that it killed a worker.
#![cfg(unix)]

use bytes::{Buf, Bytes};
use flink_core::{
    state::v1, AllocationID, ExecutionAttemptID, IntSerializer, IntermediateDataSetID,
    IntermediateResultPartitionID, JobID, JobVertexID, KeyGroupRangeAssignment as Groups,
    OperatorID, ResultPartitionID, SubtaskIndex, ValueState,
};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_network::{
    BarrierOptions, BufferOrEvent, CheckpointBarrier, CheckpointableInput, InputChannel,
    InputChannelInfo, InputGate, NetworkEvent, PartitionRequest, PipelinedResultPartition,
    RemoteInputChannel, ResultPartitionType, ResultPartitionWriter, ShuffleDescriptor,
    SingleInputGate, TcpPartitionServer,
};
use flink_rpc::{
    MailboxMainThreadExecutor, MainThreadExecutor, RpcEndpoint, RpcGateway, RpcService,
    TcpRpcGateway, TcpRpcService,
};
use flink_runtime_control::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointExecutionPlan, CompletedCheckpoint,
    CompletedCheckpointStore, DefaultCheckpointCoordinator, DefaultExecutionGraph,
    DefaultExecutionGraphBuilder, DistributionPattern, ExecutionGraph, ExecutionState,
    FailoverStrategy, IntermediateDataSet, JobEdge, JobGraph, JobMasterId, JobStatus, JobVertex,
    ResourceManagerId, RestartPipelinedRegionFailoverStrategy, StandaloneCheckpointIDCounter,
    TaskDeploymentDescriptor, TaskExecutorGateway,
};
use flink_state::{
    decode_checkpoint_metadata, encode_checkpoint_metadata, load_checkpoint_metadata,
    CheckpointListener, CompletedCheckpointPayload, DefaultOperatorStateBackend,
    FsCheckpointStreamFactory, FsCompletedCheckpointStore, KeyedBackendParameters,
    KeyedStateBackend, MemoryManager, OperatorStateBackend, OperatorSubtaskState, SnapshotResult,
    SnapshotStrategy, StateBackend, StoredCompletedCheckpoint, StreamStateHandle,
    TaskStateSnapshot,
};
use flink_state_rocksdb::{LocalRocksDBKeyedStateBackend, RocksDBOptions, RocksDBStateBackend};
use flink_streaming_runtime::{
    BarrierAction, CheckpointBarrierHandler, SingleCheckpointBarrierHandler,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap, HashSet},
    env,
    future::Future,
    os::unix::process::ExitStatusExt,
    path::{Path, PathBuf},
    pin::Pin,
    process::{self, Command},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    runtime::Handle,
    sync::Notify,
    time::{interval, timeout},
};

const HOST: &str = "127.0.0.1";
const ROLE: &str = "FLINK_IT_FAILOVER_ROLE";
const PORT: &str = "FLINK_IT_FAILOVER_PORT";
const IN_FLIGHT: &str = "FLINK_IT_FAILOVER_IN_FLIGHT";
const SLOTS: usize = 4;
const JOB: JobID = JobID::from_bytes([1; 16]);
const SOURCE: JobVertexID = JobVertexID::from_bytes([2; 16]);
const SUM: JobVertexID = JobVertexID::from_bytes([3; 16]);
const OFFSETS: OperatorID = OperatorID::from_bytes([4; 16]);
const TOTALS: OperatorID = OperatorID::from_bytes([5; 16]);
const DATA: IntermediateDataSetID = IntermediateDataSetID::from_bytes([6; 16]);
const MAX_PARALLELISM: i32 = 8;
const KEYS: i32 = 17;
// Distinct, non-periodic cuts make swapped offsets and off-by-one replay visible.
const CUT: [i32; 2] = [43, 57];
const DIRTY: [i32; 2] = [72, 89];
const END: [i32; 2] = [128, 139];

type Totals = BTreeMap<i32, i32>;
type Inputs = [(ExecutionAttemptID, u16); 2];
type RpcReply<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

fn record(source: usize, offset: i32) -> (i32, i32) {
    let shard = source as i32;
    // One key exists only in the checkpoint and one first appears at EOF.
    let key = if offset == 0 {
        0
    } else if offset == END[source] - 1 {
        KEYS - 1
    } else {
        1 + (offset * 7 + shard * 3) % (KEYS - 2)
    };
    (key, 1 + 1000 * shard + offset)
}

fn golden(ends: [i32; 2]) -> Totals {
    let mut sums = Totals::new();
    for (source, end) in ends.into_iter().enumerate() {
        for offset in 0..end {
            let (key, value) = record(source, offset);
            *sums.entry(key).or_default() += value;
        }
    }
    sums
}

#[tokio::test]
async fn sigkill_replays_uncommitted_records_exactly_once_on_survivor() -> Result<()> {
    run(false).await
}

#[tokio::test]
async fn sigkill_during_alignment_aborts_second_checkpoint_and_restores_first() -> Result<()> {
    run(true).await
}

async fn run(in_flight: bool) -> Result<()> {
    let mut cluster = ProcessClusterHarness::new()?;
    let dir = cluster.temp_dir().to_owned();
    let outcome = timeout(Duration::from_secs(10), exercise(&mut cluster, in_flight)).await;
    let pids = match outcome {
        Ok(Ok(pids)) => pids,
        failure => {
            for role in ["JM", "TM1", "TM2"] {
                if let Ok(child) = cluster.process_mut(role) {
                    eprintln!(
                        "{role} ({:?})\n{}",
                        child.try_wait()?,
                        child.combined_logs()?
                    );
                }
            }
            panic!("distributed job failed: {failure:?}");
        }
    };
    drop(cluster);
    assert!(!dir.try_exists()?);
    for pid in pids {
        assert_ne!(pid, process::id());
        #[cfg(target_os = "linux")]
        assert!(!Path::new(&format!("/proc/{pid}")).try_exists()?);
    }
    Ok(())
}

async fn exercise(cluster: &mut ProcessClusterHarness, in_flight: bool) -> Result<[u32; 3]> {
    let listener = TcpListener::bind((HOST, 0)).await?;
    let jm = spawn(cluster, "JM", listener.local_addr()?.port(), in_flight)?;
    let (mut controller, _) = listener.accept().await?;
    let port = controller.read_u16().await?;
    let tm1 = spawn(cluster, "TM1", port, in_flight)?;
    let tm2 = spawn(cluster, "TM2", port, in_flight)?;
    assert_eq!(HashSet::from([jm, tm1, tm2]).len(), 3);

    assert_eq!(controller.read_u32().await?, tm1);
    verify_checkpoint(&cluster.temp_dir().join("checkpoints"))?;
    let killed = cluster.sigkill_process("TM1")?;
    assert!(!killed.success());
    assert_eq!(killed.signal(), Some(9));
    assert_eq!(cluster.process_mut("TM1")?.try_wait()?, Some(killed));

    let mut report = Vec::new();
    controller.read_to_end(&mut report).await?;
    if report.is_empty() {
        return Err(RhError::new(
            ErrorCode::Rpc,
            "JM stopped before reporting recovery",
        ));
    }
    let (worker, restored, restarted, output): (u32, u64, usize, Totals) =
        serde_json::from_slice(&report).unwrap();
    assert_eq!((worker, restored, restarted), (tm2, 1, 4));
    assert_eq!(output, golden(END));
    for role in ["JM", "TM2"] {
        let child = cluster.process_mut(role)?;
        let status = child.wait_with_timeout(Duration::from_secs(1))?;
        assert!(
            status.is_some_and(|s| s.success()),
            "{role}: {status:?}\n{}",
            child.combined_logs()?
        );
    }
    Ok([jm, tm1, tm2])
}

fn spawn(
    cluster: &mut ProcessClusterHarness,
    role: &str,
    port: u16,
    in_flight: bool,
) -> Result<u32> {
    let mut command = Command::new(env::current_exe()?);
    command
        .args(["--exact", "distributed_worker", "--nocapture"])
        .env(ROLE, role)
        .env(PORT, port.to_string())
        .env(IN_FLIGHT, in_flight.to_string());
    Ok(cluster.spawn(role, &mut command)?.id())
}

#[tokio::test]
async fn distributed_worker() -> Result<()> {
    let Ok(role) = env::var(ROLE) else {
        return Ok(());
    };
    let port = env::var(PORT).unwrap().parse().unwrap();
    match role.as_str() {
        "JM" => job_manager(port, env::var(IN_FLIGHT).unwrap() == "true").await,
        "TM1" => task_manager(0, port).await,
        "TM2" => task_manager(1, port).await,
        _ => panic!("unexpected role {role}"),
    }
}

fn index(task: ExecutionAttemptID) -> usize {
    task.execution_vertex_id.subtask_index.0 as usize
}

fn operator(task: ExecutionAttemptID) -> OperatorID {
    match task.execution_vertex_id.job_vertex_id {
        SOURCE => OFFSETS,
        SUM => TOTALS,
        _ => panic!("unexpected task {task:?}"),
    }
}

fn partition(producer_id: ExecutionAttemptID) -> ResultPartitionID {
    ResultPartitionID {
        partition_id: IntermediateResultPartitionID {
            intermediate_data_set_id: DATA,
            partition_number: index(producer_id) as u32,
        },
        producer_id,
    }
}

// The harness sets the working directory of all three children to the same
// private directory. Absolute handles also let the parent reopen the store.
fn checkpoints() -> Result<FsPath> {
    Ok(FsPath::new(env::current_dir()?.join("checkpoints")))
}

// The byte RPC handlers are synchronous. Give each endpoint a dedicated
// mailbox thread so the Tokio thread can keep driving shuffle and RPC sockets
// while a task awaits input, an asynchronous snapshot or an ACK response.
struct Endpoint {
    id: &'static str,
    address: String,
    executor: MailboxMainThreadExecutor,
}

impl RpcGateway for Endpoint {
    fn address(&self) -> &str {
        &self.address
    }
    fn hostname(&self) -> &str {
        HOST
    }
}

impl RpcEndpoint for Endpoint {
    fn endpoint_id(&self) -> &str {
        self.id
    }
    fn main_thread_executor(&self) -> &dyn MainThreadExecutor {
        &self.executor
    }
    fn on_start(&mut self) -> Result<()> {
        Ok(())
    }
    fn on_stop<'a: 'f, 'f>(&'a mut self) -> RpcReply<'f> {
        Box::pin(async { Ok(()) })
    }
}

async fn endpoint(id: &'static str) -> Result<(TcpRpcService, String)> {
    let rpc = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = rpc.start_server(Box::new(Endpoint {
        id,
        address: format!("tcp://{HOST}:{}/{id}", rpc.port()),
        executor: MailboxMainThreadExecutor::new(id, 32)?,
    }))?;
    Ok((rpc, endpoint.address().to_owned()))
}

// JobManager. Only the first execution has a live checkpoint coordinator.
async fn job_manager(port: u16, in_flight: bool) -> Result<()> {
    let (rpc, address) = endpoint("jm").await?;
    let mut controller = TcpStream::connect((HOST, port)).await?;
    let peers = discover(&rpc, &address, &mut controller).await?;
    let [tm1, tm2] = &peers;
    let mut graph = execution_graph()?;
    let initial = Region::deploy(&mut graph, peers.clone(), None).await?;
    let coordinator = initial.coordinator(&rpc, &address)?;
    initial.emit(CUT).await?;
    let first = coordinator.trigger_checkpoint(false).await?;
    assert_eq!(first.checkpoint_id, 1);
    for peer in &peers {
        peer.confirmed.notified().await;
    }
    assert_eq!(
        coordinator
            .latest_completed_checkpoint()
            .unwrap()
            .checkpoint_id,
        1
    );
    initial.emit(DIRTY).await?;
    assert_eq!(initial.collect("progress").await?, golden(DIRTY));

    let pending = if in_flight {
        let owner = coordinator.clone();
        let mut trigger = tokio::spawn(async move { owner.trigger_checkpoint(false).await });
        for peer in &peers {
            tokio::select! {
                _ = peer.second_trigger.notified() => {}
                result = &mut trigger => panic!("checkpoint 2 ended before the kill: {result:?}"),
            }
        }
        assert_eq!(coordinator.pending_checkpoint_count(), 1);
        Some(trigger)
    } else {
        // Leave the tail in the shuffle. The failed attempt has applied
        // only the prefix through DIRTY, and both portions must be replayed.
        initial.emit(END).await?;
        None
    };

    // One-way signal to the parent. Only failure of the live TM1 gateway
    // can advance the JM past this point.
    controller.write_u32(tm1.pid).await?;
    let mut probe = interval(Duration::from_millis(10));
    let failure = loop {
        probe.tick().await;
        if let Err(error) = tm1.rpc.call("probe", []).await {
            assert_eq!(error.code, ErrorCode::Network);
            break error;
        }
    };
    let failed = initial.sums[0];
    assert!(graph.update_state(failed, ExecutionState::Failed)?);
    let restart = RestartPipelinedRegionFailoverStrategy::new(graph.scheduling_topology())
        .tasks_needing_restart(failed.execution_vertex_id, &failure)?;
    assert_eq!(
        restart,
        graph
            .execution_vertices()
            .iter()
            .map(|task| task.id())
            .collect()
    );
    assert!(restart.len() <= tm2.slots);
    if let Some(trigger) = pending {
        coordinator.receive_decline_message(2, failed, failure)?;
        assert_eq!(trigger.await.unwrap().unwrap_err().code, ErrorCode::Network);
        tm2.aborted.notified().await;
        assert_eq!(coordinator.failed_checkpoint_count(), 1);
    }
    assert_eq!(coordinator.pending_checkpoint_count(), 0);
    coordinator.shutdown(JobStatus::Suspended).await?;
    tm2.rpc.call("cancel", []).await?;

    // Reopen the published metadata after shutting down the coordinator.
    let latest = verify_checkpoint(checkpoints()?.as_path())?;
    graph.restart()?;
    let recovered = Region::deploy(&mut graph, [tm2.clone(), tm2.clone()], Some(&latest)).await?;
    assert_eq!(recovered.collect("restored").await?, golden(CUT));
    recovered.emit(END).await?;
    let output = recovered.collect("finish").await?;
    for task in recovered.sources.into_iter().chain(recovered.sums) {
        assert!(restart.contains(&task.execution_vertex_id));
        assert!(graph.update_state(task, ExecutionState::Finished)?);
    }
    assert_eq!(graph.status(), JobStatus::Finished);
    let report = (tm2.pid, latest.checkpoint_id, restart.len(), output);
    controller
        .write_all(&serde_json::to_vec(&report).unwrap())
        .await?;
    rpc.close().await
}

fn verify_checkpoint(base: &Path) -> Result<Arc<StoredCompletedCheckpoint>> {
    let store = open_store(base)?;
    let latest = store
        .latest_checkpoint()
        .expect("no completed checkpoint on disk");
    assert_eq!(store.all_checkpoints().len(), 1);
    assert_eq!((latest.job_id, latest.checkpoint_id), (JOB, 1));
    assert_eq!(latest.operator_states.len(), 2);
    assert_eq!(latest.operator_states[&OFFSETS].len(), 2);
    assert_eq!(latest.operator_states[&TOTALS].len(), 2);
    assert!(!base.join("chk-2/_metadata").try_exists()?);
    let check_file = |handle: &StreamStateHandle| {
        let StreamStateHandle::File { path, size } = handle else {
            panic!("inline snapshot")
        };
        assert!(path.as_path().starts_with(base));
        assert!(*size > 0);
        assert_eq!(path.as_path().metadata().unwrap().len(), *size);
    };
    check_file(&latest.metadata_handle);
    for (i, expected) in CUT.into_iter().enumerate() {
        let subtask = SubtaskIndex(i as u32);
        let source = &latest.operator_states[&OFFSETS][&subtask];
        check_file(&source.managed_operator_state[0].delegate);
        assert_eq!(read_offset(source)?, expected);
        let sum = &latest.operator_states[&TOTALS][&subtask];
        let handle = sum.managed_keyed_state[0].as_incremental_remote().unwrap();
        assert_eq!(handle.checkpoint_id, latest.checkpoint_id);
        check_file(&handle.meta_state_handle);
        assert!(!handle.shared_state.is_empty());
        for sst in &handle.shared_state {
            check_file(&sst.handle);
        }
    }
    Ok(latest)
}

fn execution_graph() -> Result<DefaultExecutionGraph> {
    let vertex = |id, name: &str, operator| JobVertex {
        id,
        name: name.into(),
        operator_ids: vec![operator],
        metadata: Default::default(),
        parallelism: 2,
        max_parallelism: Some(MAX_PARALLELISM as u32),
        inputs: vec![],
        results: vec![],
    };
    let mut source = vertex(SOURCE, "bounded source", OFFSETS);
    let mut sum = vertex(SUM, "keyed sum", TOTALS);
    source.results.push(IntermediateDataSet {
        id: DATA,
        producer: SOURCE,
        result_type: ResultPartitionType::PipelinedBounded,
    });
    sum.inputs.push(JobEdge {
        output_tag: None,
        source: DATA,
        target: SUM,
        distribution_pattern: DistributionPattern::AllToAll,
        is_broadcast: false,
        is_forward: false,
        type_number: 0,
    });
    DefaultExecutionGraphBuilder::build(&JobGraph {
        job_id: JOB,
        job_name: "distributed failover".into(),
        vertices: vec![source, sum],
    })
}

struct Region {
    peers: [Arc<Peer>; 2],
    sources: [ExecutionAttemptID; 2],
    sums: [ExecutionAttemptID; 2],
}

impl Region {
    async fn deploy(
        graph: &mut DefaultExecutionGraph,
        peers: [Arc<Peer>; 2],
        restore: Option<&StoredCompletedCheckpoint>,
    ) -> Result<Self> {
        graph.transition_to_running()?;
        let attempts = |id| {
            let vertices = &graph.job_vertex(id).unwrap().task_vertices;
            std::array::from_fn(|i| graph.execution_vertex(vertices[i]).unwrap().attempt_id)
        };
        let region = Self {
            peers,
            sources: attempts(SOURCE),
            sums: attempts(SUM),
        };
        let inputs: Inputs = region
            .sources
            .map(|task| (task, region.peers[index(task)].port));
        let restore = restore.map(|c| (c.checkpoint_id, &c.external_pointer));
        let mut used = HashMap::new();
        // Publish both source partitions before connecting either input gate.
        for task in region.sources.into_iter().chain(region.sums) {
            let peer = &region.peers[index(task)];
            let slot = used.entry(peer.pid).or_insert(0_usize);
            assert!(*slot < peer.slots);
            assert!(graph.update_state(task, ExecutionState::Scheduled)?);
            assert!(graph.update_state(task, ExecutionState::Deploying)?);
            let request = serde_json::to_vec(&(*slot, task, inputs, restore)).unwrap();
            peer.rpc.call("deploy", request).await?;
            *slot += 1;
            assert!(graph.update_state(task, ExecutionState::Running)?);
        }
        Ok(region)
    }

    async fn emit(&self, ends: [i32; 2]) -> Result<()> {
        for task in self.sources {
            let payload = serde_json::to_vec(&(task, ends)).unwrap();
            self.peers[index(task)].rpc.call("emit", payload).await?;
        }
        Ok(())
    }

    async fn collect(&self, method: &str) -> Result<Totals> {
        let mut output = Totals::new();
        for task in self.sums {
            let peer = &self.peers[index(task)];
            let reply = peer
                .rpc
                .call(method, serde_json::to_vec(&task).unwrap())
                .await?;
            let (pid, rows): (u32, Totals) = serde_json::from_slice(&reply).unwrap();
            assert_eq!(pid, peer.pid);
            assert!(!rows.is_empty());
            for (key, sum) in rows {
                assert!(
                    output.insert(key, sum).is_none(),
                    "duplicate output for key {key}"
                );
            }
        }
        Ok(output)
    }

    fn coordinator(
        &self,
        rpc: &TcpRpcService,
        address: &str,
    ) -> Result<Arc<DefaultCheckpointCoordinator>> {
        let mut plan = CheckpointExecutionPlan {
            tasks_to_trigger: self.sources.to_vec(),
            tasks_to_ack: self.sources.into_iter().chain(self.sums).collect(),
            tasks_to_commit_to: self.sums.to_vec(),
            ..Default::default()
        };
        let mut attempts = HashMap::new();
        for task in &plan.tasks_to_ack {
            plan.gateways
                .insert(*task, self.peers[index(*task)].clone());
            attempts.insert(
                (operator(*task), task.execution_vertex_id.subtask_index),
                *task,
            );
        }
        let coordinator = Arc::new(DefaultCheckpointCoordinator::new(
            JOB,
            Default::default(),
            plan,
            Arc::new(StandaloneCheckpointIDCounter::new()),
            Arc::new(Store(open_store(checkpoints()?.as_path())?)),
        )?);
        let owner = coordinator.clone();
        rpc.register_handler(
            address,
            "ack",
            Arc::new(move |payload| {
                let report = decode_checkpoint_metadata(&payload)?;
                assert_eq!(report.operator_states.len(), 1);
                let (operator, subtasks) = report.operator_states.into_iter().next().unwrap();
                assert_eq!(subtasks.len(), 1);
                let (subtask, state) = subtasks.into_iter().next().unwrap();
                let message = AcknowledgeCheckpoint {
                    job_id: report.job_id,
                    execution_id: attempts[&(operator, subtask)],
                    checkpoint_id: report.checkpoint_id,
                    metrics: Default::default(),
                    subtask_state: TaskStateSnapshot {
                        subtask_states_by_operator_id: [(operator, state)].into(),
                        ..Default::default()
                    },
                };
                assert!(owner.receive_acknowledge_message(message)?);
                Ok(Vec::new())
            }),
        )?;
        Ok(coordinator)
    }
}

#[derive(Default)]
struct Registration {
    // PID, RPC port, partition port, available slots.
    info: OnceLock<(u32, u16, u16, usize)>,
    heartbeat: Notify,
}

struct Peer {
    rpc: Arc<TcpRpcGateway>,
    pid: u32,
    port: u16,
    slots: usize,
    confirmed: Notify,
    second_trigger: Notify,
    aborted: Notify,
}

async fn discover(
    rpc: &TcpRpcService,
    address: &str,
    controller: &mut TcpStream,
) -> Result<[Arc<Peer>; 2]> {
    let workers = Arc::new([Registration::default(), Registration::default()]);
    let registry = workers.clone();
    rpc.register_handler(
        address,
        "register",
        Arc::new(move |bytes| {
            let (i, pid, rpc, port, slots): (usize, u32, u16, u16, usize) =
                serde_json::from_slice(&bytes).unwrap();
            assert!(slots >= 2);
            registry[i].info.set((pid, rpc, port, slots)).unwrap();
            Ok(Vec::new())
        }),
    )?;
    let registry = workers.clone();
    rpc.register_handler(
        address,
        "heartbeat",
        Arc::new(move |bytes| {
            let (i, pid): (usize, u32) = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(registry[i].info.get().unwrap().0, pid);
            registry[i].heartbeat.notify_one();
            Ok(Vec::new())
        }),
    )?;
    // Publish a bound port only once the handlers are ready. No port probing
    // or sleep-based startup ordering is necessary, even for concurrent tests.
    controller.write_u16(rpc.port()).await?;
    let mut peers = Vec::new();
    for worker in workers.iter() {
        worker.heartbeat.notified().await;
        let &(pid, rpc_port, port, slots) = worker.info.get().unwrap();
        let target = format!("tcp://{HOST}:{rpc_port}/tm");
        peers.push(Arc::new(Peer {
            rpc: rpc.connect(&target).await?,
            pid,
            port,
            slots,
            confirmed: Notify::new(),
            second_trigger: Notify::new(),
            aborted: Notify::new(),
        }));
    }
    assert_ne!(peers[0].pid, peers[1].pid);
    assert_ne!(peers[0].port, peers[1].port);
    Ok(peers.try_into().ok().unwrap())
}

impl RpcGateway for Peer {
    fn address(&self) -> &str {
        self.rpc.address()
    }
    fn hostname(&self) -> &str {
        self.rpc.hostname()
    }
}

// Only checkpoint calls are made by the coordinator. Each notification below
// is local to the JM and follows a successful response from the remote TM.
impl TaskExecutorGateway for Peer {
    fn request_slot<'a: 'f, 'f>(
        &'a self,
        _: u32,
        _: JobID,
        _: AllocationID,
        _: ResourceManagerId,
        _: Duration,
    ) -> RpcReply<'f> {
        unreachable!()
    }
    fn submit_task<'a: 'f, 'f>(
        &'a self,
        _: TaskDeploymentDescriptor,
        _: JobMasterId,
        _: Duration,
    ) -> RpcReply<'f> {
        unreachable!()
    }
    fn cancel_task<'a: 'f, 'f>(&'a self, _: ExecutionAttemptID, _: Duration) -> RpcReply<'f> {
        unreachable!()
    }
    fn update_partitions<'a: 'f, 'f>(
        &'a self,
        _: ExecutionAttemptID,
        _: Vec<ShuffleDescriptor>,
    ) -> RpcReply<'f> {
        unreachable!()
    }

    fn trigger_checkpoint<'a: 'f, 'f>(
        &'a self,
        task: ExecutionAttemptID,
        cut: CheckpointBarrier,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            assert_eq!(cut.options, BarrierOptions::Aligned);
            let request = serde_json::to_vec(&(task, cut.id, cut.timestamp)).unwrap();
            let reply = self.rpc.call("trigger", request).await?;
            let aligning: Option<u64> = serde_json::from_slice(&reply).unwrap();
            assert_eq!(aligning, (cut.id == 2 && index(task) == 0).then_some(2));
            if cut.id == 2 {
                self.second_trigger.notify_one();
            }
            Ok(())
        })
    }

    fn confirm_checkpoint<'a: 'f, 'f>(
        &'a self,
        task: ExecutionAttemptID,
        id: u64,
        _: i64,
        _: Option<u64>,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            assert_eq!(id, 1);
            self.rpc
                .call("confirm", serde_json::to_vec(&(task, id)).unwrap())
                .await?;
            self.confirmed.notify_one();
            Ok(())
        })
    }

    fn abort_checkpoint<'a: 'f, 'f>(
        &'a self,
        task: ExecutionAttemptID,
        id: u64,
        latest: Option<u64>,
        _: i64,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            assert_eq!((id, latest), (2, Some(1)));
            self.rpc
                .call("abort", serde_json::to_vec(&(task, id)).unwrap())
                .await?;
            self.aborted.notify_one();
            Ok(())
        })
    }
}

// Adapt the filesystem store to the coordinator's CompletedCheckpoint interface.
struct Store(FsCompletedCheckpointStore);

fn open_store(base: &Path) -> Result<FsCompletedCheckpointStore> {
    FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(base), JOB, 2)
}

fn completed(stored: Arc<StoredCompletedCheckpoint>) -> Arc<CompletedCheckpoint> {
    Arc::new(CompletedCheckpoint {
        job_id: stored.job_id,
        checkpoint_id: stored.checkpoint_id,
        timestamp: stored.timestamp,
        completion_timestamp: stored.completion_timestamp,
        operator_states: stored.operator_states.clone(),
        metadata_handle: stored.metadata_handle.clone(),
        external_pointer: stored.external_pointer.clone(),
    })
}

impl CompletedCheckpointStore for Store {
    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>> {
        let evicted = self
            .0
            .add_checkpoint_and_subsume_oldest_one(CompletedCheckpointPayload {
                job_id: checkpoint.job_id,
                checkpoint_id: checkpoint.checkpoint_id,
                timestamp: checkpoint.timestamp,
                completion_timestamp: checkpoint.completion_timestamp,
                operator_states: checkpoint.operator_states.clone(),
            })?;
        Ok(evicted.map(completed))
    }

    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.0
            .all_checkpoints()
            .into_iter()
            .map(completed)
            .collect()
    }

    fn max_number_of_retained_checkpoints(&self) -> usize {
        self.0.max_number_of_retained_checkpoints()
    }

    fn shutdown(&self, status: JobStatus) -> Result<()> {
        self.0.shutdown(!status.is_globally_terminal())
    }
}

// TaskManager. Each deployment owns its attempt-specific partitions and state.
async fn task_manager(i: usize, jm_port: u16) -> Result<()> {
    let (rpc, address) = endpoint("tm").await?;
    let server = TcpPartitionServer::bind((HOST, 0)).await?;
    let jm = rpc
        .connect::<TcpRpcGateway>(&format!("tcp://{HOST}:{jm_port}/jm"))
        .await?;
    let registration = (i, process::id(), rpc.port(), server.port(), SLOTS);
    let tasks = Arc::new(Mutex::new(Tasks {
        jm: jm.clone(),
        server,
        sources: HashMap::new(),
        sums: HashMap::new(),
    }));
    for method in [
        "deploy", "cancel", "emit", "trigger", "confirm", "abort", "progress", "restored", "finish",
    ] {
        let tasks = tasks.clone();
        let runtime = Handle::current();
        rpc.register_handler(
            &address,
            method,
            Arc::new(move |bytes| runtime.block_on(tasks.lock().unwrap().execute(method, &bytes))),
        )?;
    }
    rpc.register_handler(&address, "probe", Arc::new(Ok))?;
    jm.call("register", serde_json::to_vec(&registration).unwrap())
        .await?;
    let mut heartbeat = interval(Duration::from_millis(20));
    loop {
        heartbeat.tick().await;
        let identity = serde_json::to_vec(&(i, process::id())).unwrap();
        if let Err(error) = jm.call("heartbeat", identity).await {
            // The JM closes its service only after receiving the final output.
            assert_eq!(error.code, ErrorCode::Network);
            let tasks = tasks.lock().unwrap();
            assert_eq!((i, tasks.sums.len()), (1, 2));
            assert!(tasks.sums.values().all(|sum| sum.gate.is_finished()));
            break;
        }
    }
    rpc.close().await?;
    let tasks = Arc::into_inner(tasks)
        .expect("RPC still owns tasks")
        .into_inner()
        .unwrap();
    tasks.server.close().await
}

struct Tasks {
    jm: Arc<TcpRpcGateway>,
    server: TcpPartitionServer,
    sources: HashMap<ExecutionAttemptID, Source>,
    sums: HashMap<ExecutionAttemptID, Aggregate>,
}

impl Tasks {
    async fn deploy(&mut self, bytes: &[u8]) -> Result<()> {
        let (slot, task, inputs, restore): (
            usize,
            ExecutionAttemptID,
            Inputs,
            Option<(u64, String)>,
        ) = serde_json::from_slice(bytes).unwrap();
        assert_eq!(slot, self.sources.len() + self.sums.len());
        assert!(slot < SLOTS);
        let vertex = task.execution_vertex_id;
        let state = if let Some((id, pointer)) = restore {
            let restored = load_checkpoint_metadata(
                &LocalFileSystem,
                &FsPath::new(pointer).join("_metadata"),
            )?;
            assert_eq!((restored.job_id, restored.checkpoint_id), (JOB, id));
            assert_eq!(task.attempt_number.0, 1);
            restored.operator_states[&operator(task)][&vertex.subtask_index].clone()
        } else {
            assert_eq!(task.attempt_number.0, 0);
            OperatorSubtaskState::default()
        };
        if vertex.job_vertex_id == SOURCE {
            let offset = if task.attempt_number.0 == 0 {
                0
            } else {
                read_offset(&state)?
            };
            let mut output = PipelinedResultPartition::new(partition(task), 2, 12 * 8)?;
            output.setup()?;
            self.server.register_partition(&output)?;
            assert!(self
                .sources
                .insert(task, Source { output, offset })
                .is_none());
        } else {
            assert_eq!(vertex.job_vertex_id, SUM);
            let aggregate = Aggregate::open(task, inputs, state).await?;
            assert!(self.sums.insert(task, aggregate).is_none());
        }
        Ok(())
    }

    async fn execute(&mut self, method: &str, bytes: &[u8]) -> Result<Vec<u8>> {
        match method {
            "deploy" => self.deploy(bytes).await?,
            "cancel" => {
                self.sources.clear();
                for (_, mut sum) in self.sums.drain() {
                    sum.db.dispose()?;
                }
            }
            "emit" => {
                let (task, ends) = serde_json::from_slice(bytes).unwrap();
                self.sources.get_mut(&task).unwrap().emit(ends)?;
            }
            "trigger" => {
                let (task, id, timestamp): (ExecutionAttemptID, u64, i64) =
                    serde_json::from_slice(bytes).unwrap();
                let cut = CheckpointBarrier {
                    id,
                    timestamp,
                    options: BarrierOptions::Aligned,
                };
                self.sources
                    .get_mut(&task)
                    .unwrap()
                    .trigger(&self.jm, cut)
                    .await?;
                // During the initial execution each TM hosts one downstream
                // task. Only the two incoming wire barriers can trigger it.
                assert_eq!(self.sums.len(), 1);
                let (consumer, sum) = self.sums.iter_mut().next().unwrap();
                assert_eq!(index(*consumer), index(task));
                sum.align(&self.jm, cut, consumer.execution_vertex_id.subtask_index)
                    .await?;
                return Ok(serde_json::to_vec(&sum.alignment.current_alignment_id()).unwrap());
            }
            "confirm" | "abort" => {
                let (task, id): (ExecutionAttemptID, u64) = serde_json::from_slice(bytes).unwrap();
                self.sums
                    .get_mut(&task)
                    .unwrap()
                    .notify(id, method == "confirm")?;
            }
            "progress" | "restored" | "finish" => {
                let task: ExecutionAttemptID = serde_json::from_slice(bytes).unwrap();
                let aggregate = self.sums.get_mut(&task).unwrap();
                if method != "restored" {
                    aggregate.drain(method == "finish").await?;
                }
                return Ok(serde_json::to_vec(&(process::id(), aggregate.totals()?)).unwrap());
            }
            _ => unreachable!(),
        }
        Ok(Vec::new())
    }
}

// Operators and checkpoint reporting.
struct Source {
    output: PipelinedResultPartition,
    offset: i32,
}

fn offsets() -> v1::ListStateDescriptor<i32> {
    v1::ListStateDescriptor::new("next-offset", Arc::new(IntSerializer))
}

fn read_offset(state: &OperatorSubtaskState) -> Result<i32> {
    let mut operator = DefaultOperatorStateBackend::new(
        Arc::new(LocalFileSystem),
        state.managed_operator_state.clone(),
    )?;
    let saved = operator.get_list_state(&offsets())?.get()?;
    assert_eq!(saved.len(), 1);
    Ok(saved[0])
}

impl Source {
    fn emit(&mut self, ends: [i32; 2]) -> Result<()> {
        let i = index(self.output.partition_id().producer_id);
        assert!(self.offset < ends[i]);
        while self.offset < ends[i] {
            let (key, value) = record(i, self.offset);
            let target = Groups::assign_key_to_parallel_operator(&key, MAX_PARALLELISM, 2)?;
            let payload = [key.to_be_bytes(), value.to_be_bytes()].concat();
            self.output.emit_record(payload.into(), target as u32)?;
            self.offset += 1;
        }
        if ends == END {
            self.output.finish()?;
        } else if ends == DIRTY {
            // An ordered marker proves that downstream has applied every
            // post-checkpoint record before the controller injects the fault.
            self.output
                .broadcast_event(NetworkEvent::Task(Bytes::from_static(b"dirty")), false)?;
        }
        Ok(())
    }

    async fn trigger(&mut self, jm: &TcpRpcGateway, cut: CheckpointBarrier) -> Result<()> {
        let mut operator = DefaultOperatorStateBackend::default();
        operator
            .get_list_state(&offsets())?
            .update(vec![self.offset])?;
        self.output
            .broadcast_event(NetworkEvent::Barrier(cut), false)?;
        let state = OperatorSubtaskState {
            managed_operator_state: vec![snapshot(&mut operator, cut).await?],
            ..Default::default()
        };
        let task = self.output.partition_id().producer_id;
        acknowledge(
            jm,
            cut,
            OFFSETS,
            task.execution_vertex_id.subtask_index,
            state,
        )
        .await
    }
}

struct Aggregate {
    gate: SingleInputGate,
    alignment: SingleCheckpointBarrierHandler,
    db: LocalRocksDBKeyedStateBackend<i32>,
    sum: Arc<dyn ValueState<i32>>,
    records: [usize; 2],
    pending_sst: Option<(u64, PathBuf)>,
}

impl Aggregate {
    async fn open(
        task: ExecutionAttemptID,
        inputs: Inputs,
        state: OperatorSubtaskState,
    ) -> Result<Self> {
        let i = index(task);
        let mut channels: Vec<Box<dyn InputChannel>> = Vec::new();
        for (source, port) in inputs {
            let request = PartitionRequest {
                partition_id: partition(source),
                subpartition_index: i as u32,
                receiver_id: InputChannelInfo {
                    gate_index: 0,
                    channel_index: index(source) as u32,
                },
                credit: 4,
            };
            channels.push(Box::new(
                RemoteInputChannel::connect((HOST, port), request).await?,
            ));
        }
        let mut gate = SingleInputGate::new(0, channels)?;
        gate.setup()?;
        let alignment = SingleCheckpointBarrierHandler::new(gate.channel_infos());
        // Never reopen a dirty local manifest, including on the surviving TM.
        let local = format!("tm-{}-attempt-{}", process::id(), task.attempt_number.0);
        let mut db = RocksDBStateBackend::embedded(RocksDBOptions {
            incremental_checkpoints: true,
            local_db_paths: vec![env::current_dir()?.join(local)],
            ..Default::default()
        })
        .create_keyed_state_backend(KeyedBackendParameters {
            operator_id: TOTALS,
            key_group_range: Groups::compute_key_group_range_for_operator_index(
                MAX_PARALLELISM,
                2,
                i as i32,
            )?,
            max_parallelism: MAX_PARALLELISM,
            key_serializer: Arc::new(IntSerializer),
            memory_manager: Arc::new(MemoryManager::new(4096)),
            restore_handles: state.managed_keyed_state,
        })?;
        let sum = db.get_value_state(
            0,
            Arc::new(IntSerializer),
            &v1::ValueStateDescriptor::new("sum", Arc::new(IntSerializer)),
        )?;
        Ok(Self {
            gate,
            alignment,
            db,
            sum,
            records: [0; 2],
            pending_sst: None,
        })
    }

    async fn next_event(&mut self) -> Result<(InputChannelInfo, NetworkEvent)> {
        loop {
            let (channel, item) = self.gate.next().await?.expect("premature end of input");
            match item {
                BufferOrEvent::Buffer(buffer) => {
                    let mut frame = buffer.as_slice();
                    // Segments hold an integral number of length-prefixed pairs.
                    while frame.has_remaining() {
                        assert_eq!(frame.get_i32(), 8);
                        let key = frame.get_i32();
                        assert!((0..KEYS).contains(&key));
                        self.db.set_current_key(key)?;
                        self.sum
                            .update(self.sum.value()?.unwrap_or_default() + frame.get_i32())?;
                        self.records[channel.channel_index as usize] += 1;
                    }
                }
                BufferOrEvent::Event { event, priority } => {
                    assert!(!priority);
                    return Ok((channel, event));
                }
            }
        }
    }

    async fn align(
        &mut self,
        jm: &TcpRpcGateway,
        cut: CheckpointBarrier,
        subtask: SubtaskIndex,
    ) -> Result<()> {
        for n in 1..=2 {
            let (channel, event) = self.next_event().await?;
            let NetworkEvent::Barrier(received) = event else {
                panic!("expected a checkpoint barrier, received {event:?}");
            };
            assert_eq!(received, cut);
            for action in self.alignment.process_barrier(received, channel, false)? {
                match action {
                    BarrierAction::Block(c) => self.gate.block_consumption(c)?,
                    BarrierAction::Resume(c) => self.gate.resume_consumption(c)?,
                    BarrierAction::Trigger(barrier) => {
                        assert_eq!((n, barrier), (2, cut));
                        let handle = snapshot(&mut self.db, barrier).await?;
                        let remote = handle.as_incremental_remote().unwrap();
                        let delta = remote.shared_state.last().expect("new SST");
                        let path = self.db.local_db_path().join(&delta.local_path);
                        assert!(self
                            .pending_sst
                            .replace((remote.checkpoint_id, path))
                            .is_none());
                        let state = OperatorSubtaskState {
                            managed_keyed_state: vec![handle],
                            ..Default::default()
                        };
                        acknowledge(jm, barrier, TOTALS, subtask, state).await?;
                    }
                    other => panic!("unexpected alignment action {other:?}"),
                }
            }
            if n == 1 {
                assert_eq!(self.alignment.current_alignment_id(), Some(cut.id));
                assert_eq!(self.alignment.blocked_channels().len(), 1);
                assert!(self.pending_sst.is_none());
                // Freeze TM1 between gate polls. A second barrier already on
                // the socket must not turn the first one into an ACK.
                if cut.id == 2 && subtask == SubtaskIndex(0) {
                    return Ok(());
                }
            }
        }
        assert!(!self.alignment.is_aligning());
        assert_eq!(self.pending_sst.as_ref().map(|(id, _)| *id), Some(cut.id));
        if cut.id == 1 {
            self.check_channels();
        }
        Ok(())
    }

    fn notify(&mut self, id: u64, completed: bool) -> Result<()> {
        let (prepared, sst) = self
            .pending_sst
            .take()
            .expect("snapshot before notification");
        assert_eq!(prepared, id);
        assert!(sst.is_file());
        let metadata = checkpoints()?.join(format!("chk-{id}/_metadata"));
        assert_eq!(metadata.as_path().try_exists()?, completed);
        if completed {
            self.db.notify_checkpoint_complete(id)?;
        } else {
            self.db.notify_checkpoint_aborted(id)?;
        }
        assert_eq!(
            sst.try_exists()?,
            completed,
            "local SST after checkpoint {id}"
        );
        Ok(())
    }

    fn check_channels(&mut self) {
        assert!(
            self.records.iter().all(|&n| n > 0),
            "empty channel: {:?}",
            self.records
        );
        self.records = [0; 2];
    }

    async fn drain(&mut self, finish: bool) -> Result<()> {
        let mut seen = HashSet::new();
        for _ in 0..2 {
            let (channel, event) = self.next_event().await?;
            assert!(seen.insert(channel));
            if finish {
                assert_eq!(event, NetworkEvent::EndOfPartition);
                assert!(self.alignment.process_end_of_partition(channel)?.is_empty());
            } else {
                assert_eq!(event, NetworkEvent::Task(Bytes::from_static(b"dirty")));
            }
        }
        assert_eq!(self.gate.is_finished(), finish);
        self.check_channels();
        Ok(())
    }

    fn totals(&mut self) -> Result<Totals> {
        let mut rows = Totals::new();
        for key in 0..KEYS {
            if self
                .db
                .key_group_range()
                .contains(Groups::assign_to_key_group(&key, MAX_PARALLELISM)?)
            {
                self.db.set_current_key(key)?;
                if let Some(value) = self.sum.value()? {
                    rows.insert(key, value);
                }
            }
        }
        Ok(rows)
    }
}

async fn snapshot<B: SnapshotStrategy>(
    backend: &mut B,
    cut: CheckpointBarrier,
) -> Result<B::Handle> {
    let base = checkpoints()?;
    let streams = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        base.join(format!("chk-{}", cut.id)),
        base.join("shared"),
        4096,
        0,
    ));
    let prepared = backend.sync_prepare_resources(cut.id)?;
    match backend.async_snapshot(prepared, cut, streams).await? {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => Ok(job_manager_owned_snapshot),
        SnapshotResult::Empty => panic!("empty snapshot for checkpoint {}", cut.id),
    }
}

// Use the checkpoint codec for the RPC payload so the JM receives the actual
// file handles. The store assigns the final metadata location after all ACKs.
async fn acknowledge(
    jm: &TcpRpcGateway,
    cut: CheckpointBarrier,
    operator: OperatorID,
    subtask: SubtaskIndex,
    state: OperatorSubtaskState,
) -> Result<()> {
    let report = StoredCompletedCheckpoint {
        job_id: JOB,
        checkpoint_id: cut.id,
        timestamp: cut.timestamp,
        completion_timestamp: 0,
        operator_states: [(operator, [(subtask, state)].into())].into(),
        metadata_handle: StreamStateHandle::Inline(Bytes::new()),
        external_pointer: String::new(),
    };
    jm.call("ack", encode_checkpoint_metadata(&report)?).await?;
    Ok(())
}
