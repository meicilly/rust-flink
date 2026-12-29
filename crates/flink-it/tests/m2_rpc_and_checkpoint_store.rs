use flink_core::{state::v1, IntSerializer, JobID, KeyGroupRange, OperatorID, SubtaskIndex};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_rpc::{
    FencedRpcGateway, FencedTcpRpcGateway, MainThreadExecutor, RpcAction, RpcEndpoint,
    RpcFaultInjector, RpcGateway, RpcService, TcpRpcGateway, TcpRpcService,
    TokioMainThreadExecutor,
};
use flink_state::{
    decode_checkpoint_metadata, encode_checkpoint_metadata, BarrierOptions, CheckpointBarrier,
    CheckpointStreamFactory, CompletedCheckpointPayload, DefaultOperatorStateBackend,
    FsCheckpointStreamFactory, FsCompletedCheckpointStore, HashMapKeyedStateBackend,
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle,
    MemoryManager, OperatorStateBackend, OperatorSubtaskState, SnapshotResult, SnapshotStrategy,
    StateBackend, StoredCompletedCheckpoint, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    fs,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    task::JoinSet,
    time::{timeout, Instant},
};

const HOST: &str = "127.0.0.1";
const DELAY: Duration = Duration::from_millis(25);
const CONCURRENT_CALLS: usize = 256;

#[derive(Clone)]
struct Endpoint {
    id: &'static str,
    address: String,
    executor: TokioMainThreadExecutor,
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
        assert!(self.executor.is_main_thread());
        Ok(())
    }

    // Match RpcEndpoint's boxed async method without adding a macro dependency.
    fn on_stop<'a, 'f>(&'a mut self) -> Pin<Box<dyn Future<Output = Result<()>> + Send + 'f>>
    where
        'a: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            assert!(self.executor.is_main_thread());
            Ok(())
        })
    }
}

async fn with_rpc(
    id: &'static str,
    run: impl AsyncFnOnce(&TcpRpcService, &mut TcpRpcService, &Endpoint) -> Result<()>,
) -> Result<()> {
    timeout(Duration::from_secs(15), async {
        let server = TcpRpcService::bind(HOST, 0).await?;
        let mut client = TcpRpcService::bind(HOST, 0).await?;
        assert_ne!(server.port(), 0);
        assert_ne!(client.port(), 0);
        assert_ne!(server.port(), client.port());
        let endpoint = Endpoint {
            id,
            address: format!("tcp://{HOST}:{}/{id}", server.port()),
            executor: TokioMainThreadExecutor::new(CONCURRENT_CALLS)?,
        };
        let handle = server.start_server(Box::new(endpoint.clone()))?;
        assert_eq!(handle.address(), endpoint.address());
        let result = run(&server, &mut client, &endpoint).await;
        server.stop_server(handle.address()).await?;
        client.close().await?;
        server.close().await?;
        endpoint.executor.close().await?;
        result
    })
    .await
    .expect("TCP RPC test timed out")
}

struct Faults;

impl RpcFaultInjector for Faults {
    fn before_call(&self, _: &str, method: &str) -> Result<RpcAction> {
        Ok(match method {
            "echo" => RpcAction::Drop,
            "slow" => RpcAction::Delay(DELAY),
            _ => RpcAction::Pass,
        })
    }
}

#[tokio::test]
async fn tcp_rpc_multiplexes_calls_and_propagates_errors_and_faults() -> Result<()> {
    with_rpc("worker", async |server, client, endpoint| {
        let address = endpoint.address();
        let delivered = Arc::new(AtomicUsize::new(0));
        for method in ["echo", "slow"] {
            let delivered = delivered.clone();
            server.register_handler(
                address,
                method,
                Arc::new(move |payload| {
                    delivered.fetch_add(1, Ordering::Relaxed);
                    Ok(payload)
                }),
            )?;
        }
        server.register_handler(
            address,
            "fail",
            Arc::new(|_| Err(RhError::new(ErrorCode::State, "snapshot unavailable"))),
        )?;
        let gateway = client.connect::<TcpRpcGateway>(address).await?;
        assert_eq!(gateway.call("echo", [0, 255, 0]).await?, [0, 255, 0]);
        let error = gateway.call("fail", []).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::State);
        assert_eq!(error.message, "snapshot unavailable");

        // Exceed the transport's in-flight limit on one multiplexed connection.
        let mut calls = JoinSet::new();
        for id in 0..CONCURRENT_CALLS {
            let gateway = gateway.clone();
            calls.spawn(async move {
                let payload = vec![id as u8; 1024 + id];
                let reply = gateway.call("echo", payload.clone()).await?;
                assert_eq!(reply, payload);
                Ok::<_, RhError>(())
            });
        }
        while let Some(call) = calls.join_next().await {
            call.unwrap()?;
        }
        let before_faults = delivered.load(Ordering::Relaxed);
        assert_eq!(before_faults, 1 + CONCURRENT_CALLS);

        client.set_fault_injector(Some(Arc::new(Faults)));
        let dropped = gateway.call("echo", b"lost").await.unwrap_err();
        assert_eq!(dropped.code, ErrorCode::Rpc);
        assert_eq!(delivered.load(Ordering::Relaxed), before_faults);
        let start = Instant::now();
        assert_eq!(gateway.call("slow", b"late").await?, b"late");
        assert!(start.elapsed() >= DELAY);
        client.set_fault_injector(None);
        assert_eq!(gateway.call("echo", b"back").await?, b"back");
        assert_eq!(delivered.load(Ordering::Relaxed), before_faults + 2);
        Ok(())
    })
    .await
}

fn assert_fenced<T>(result: Result<T>) {
    assert_eq!(
        result.err().expect("expected fencing rejection").code,
        ErrorCode::Fencing
    );
}

#[tokio::test]
async fn tcp_fencing_checks_handshakes_and_open_gateways_on_leader_change() -> Result<()> {
    with_rpc("leader", async |server, client, endpoint| {
        let address = endpoint.address();
        server.register_handler(address, "ping", Arc::new(Ok))?;
        let plain = client.connect::<TcpRpcGateway>(address).await?;
        assert_eq!(plain.call("ping", [0]).await?, [0]);

        let mut previous: Option<Arc<FencedTcpRpcGateway>> = None;
        for epoch in [1, 2] {
            server.stop_server(address).await?;
            let handle = server.start_server(Box::new(endpoint.clone()))?;
            assert_eq!(handle.address(), address);
            let token = vec![0, epoch, 255];
            server.register_fenced_handler(address, "ping", token.clone(), Arc::new(Ok))?;
            assert_fenced(client.connect::<TcpRpcGateway>(address).await);
            assert_fenced(plain.call("ping", []).await);
            assert_fenced(
                client
                    .connect_fenced::<FencedTcpRpcGateway>(address, vec![9])
                    .await,
            );
            if let Some(old) = previous {
                assert_fenced(old.call("ping", [epoch]).await);
                assert_fenced(
                    client
                        .connect_fenced::<FencedTcpRpcGateway>(address, old.fencing_token().clone())
                        .await,
                );
            }
            let leader = client
                .connect_fenced::<FencedTcpRpcGateway>(address, token)
                .await?;
            assert_eq!(leader.call("ping", [epoch]).await?, [epoch]);
            previous = Some(leader);
        }
        Ok(())
    })
    .await
}

const JOB: JobID = JobID::from_bytes([1; 16]);
const OPERATOR: OperatorID = OperatorID::from_bytes([2; 16]);
const SUBTASK: SubtaskIndex = SubtaskIndex(0);

fn open_store(base: &FsPath) -> Result<FsCompletedCheckpointStore> {
    FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, 2)
}

fn retained_ids(store: &FsCompletedCheckpointStore) -> Vec<u64> {
    store
        .all_checkpoints()
        .iter()
        .map(|c| c.checkpoint_id)
        .collect()
}

fn keyed_backend(handles: Vec<Arc<dyn KeyedStateHandle>>) -> Result<HashMapKeyedStateBackend<i32>> {
    HashMapStateBackend::default().create_keyed_state_backend(KeyedBackendParameters {
        operator_id: OPERATOR,
        key_group_range: KeyGroupRange::new(0, 3)?,
        max_parallelism: 4,
        key_serializer: Arc::new(IntSerializer),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles: handles,
    })
}

async fn snapshot<B: SnapshotStrategy>(
    backend: &mut B,
    barrier: CheckpointBarrier,
    streams: Arc<dyn CheckpointStreamFactory>,
) -> Result<B::Handle> {
    let resources = backend.sync_prepare_resources(barrier.id)?;
    match backend.async_snapshot(resources, barrier, streams).await? {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => Ok(job_manager_owned_snapshot),
        SnapshotResult::Empty => panic!("expected non-empty state for checkpoint {}", barrier.id),
    }
}

async fn checkpoint_report(base: &FsPath, id: u64) -> Result<StoredCompletedCheckpoint> {
    let barrier = CheckpointBarrier {
        id,
        timestamp: 1000 * id as i64,
        options: BarrierOptions::Aligned,
    };
    // A zero inline threshold forces both snapshots into the exclusive directory.
    let streams = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        base.join(format!("chk-{id}")),
        base.join("shared"),
        4096,
        0,
    ));
    let mut operator = DefaultOperatorStateBackend::default();
    let mut keyed = keyed_backend(vec![])?;
    let value = id as i32;
    operator
        .get_list_state(&v1::ListStateDescriptor::new(
            "offsets",
            Arc::new(IntSerializer),
        ))?
        .update(vec![value, value + 10])?;
    keyed.set_current_key(42)?;
    keyed
        .get_value_state(
            0,
            Arc::new(IntSerializer),
            &v1::ValueStateDescriptor::new("count", Arc::new(IntSerializer)),
        )?
        .update(value * 100)?;
    let state = OperatorSubtaskState {
        managed_operator_state: vec![snapshot(&mut operator, barrier, streams.clone()).await?],
        managed_keyed_state: vec![snapshot(&mut keyed, barrier, streams).await?],
        ..Default::default()
    };
    Ok(StoredCompletedCheckpoint {
        job_id: JOB,
        checkpoint_id: id,
        timestamp: barrier.timestamp,
        completion_timestamp: barrier.timestamp + 25,
        operator_states: [(OPERATOR, [(SUBTASK, state)].into())].into(),
        // The report uses the checkpoint codec. Only the store assigns a published location.
        metadata_handle: StreamStateHandle::Inline(Default::default()),
        external_pointer: String::new(),
    })
}

fn payload(report: StoredCompletedCheckpoint) -> CompletedCheckpointPayload {
    CompletedCheckpointPayload {
        job_id: report.job_id,
        checkpoint_id: report.checkpoint_id,
        timestamp: report.timestamp,
        completion_timestamp: report.completion_timestamp,
        operator_states: report.operator_states,
    }
}

fn check_checkpoint(
    base: &FsPath,
    checkpoint: &StoredCompletedCheckpoint,
    id: u64,
) -> Result<Vec<u8>> {
    assert_eq!(checkpoint.job_id, JOB);
    assert_eq!(checkpoint.checkpoint_id, id);
    assert_eq!(checkpoint.timestamp, 1000 * id as i64);
    assert_eq!(checkpoint.completion_timestamp, checkpoint.timestamp + 25);
    let dir = base.join(format!("chk-{id}"));
    assert_eq!(FsPath::new(&checkpoint.external_pointer), dir);
    let StreamStateHandle::File { path, size } = &checkpoint.metadata_handle else {
        panic!("expected a metadata file");
    };
    assert_eq!(path, &dir.join("_metadata"));
    let metadata = fs::read(path.as_path())?;
    assert_eq!(*size, metadata.len() as u64);
    assert_eq!(encode_checkpoint_metadata(checkpoint)?, metadata);

    assert_eq!(checkpoint.operator_states.len(), 1);
    let subtasks = &checkpoint.operator_states[&OPERATOR];
    assert_eq!(subtasks.len(), 1);
    let state = &subtasks[&SUBTASK];
    assert_eq!(state.managed_operator_state.len(), 1);
    assert_eq!(state.managed_keyed_state.len(), 1);
    let keyed_handle = state.managed_keyed_state[0].as_key_groups().unwrap();
    assert_eq!(keyed_handle.range, KeyGroupRange::new(0, 3)?);
    assert_eq!(keyed_handle.offsets.len(), 4);
    for handle in [
        &state.managed_operator_state[0].delegate,
        &keyed_handle.delegate,
    ] {
        let StreamStateHandle::File { path, size } = handle else {
            panic!("expected file-backed state");
        };
        assert_eq!(path.as_path().parent(), Some(dir.as_path()));
        assert!(*size > 0);
        assert_eq!(fs::metadata(path.as_path())?.len(), *size);
    }

    // Read the files through the backends to validate the recovered partition offsets and values.
    let mut operator = DefaultOperatorStateBackend::new(
        Arc::new(LocalFileSystem),
        state.managed_operator_state.clone(),
    )?;
    let mut keyed = keyed_backend(state.managed_keyed_state.clone())?;
    let value = id as i32;
    let offsets = operator.get_list_state(&v1::ListStateDescriptor::new(
        "offsets",
        Arc::new(IntSerializer),
    ))?;
    assert_eq!(offsets.get()?, [value, value + 10]);
    keyed.set_current_key(42)?;
    let count = keyed.get_value_state(
        0,
        Arc::new(IntSerializer),
        &v1::ValueStateDescriptor::new("count", Arc::new(IntSerializer)),
    )?;
    assert_eq!(count.value()?, Some(value * 100));
    Ok(metadata)
}

#[tokio::test]
async fn checkpoint_store_evicts_oldest_files_and_recovers_retained_state() -> Result<()> {
    let harness = ProcessClusterHarness::new()?;
    let base = FsPath::new(harness.temp_dir());
    let store = open_store(&base)?;
    assert!(store.latest_checkpoint().is_none());
    let mut metadata = Vec::new();
    for id in 1..=3 {
        let report = checkpoint_report(&base, id).await?;
        let evicted = store.add_checkpoint_and_subsume_oldest_one(payload(report))?;
        assert_eq!(evicted.map(|c| c.checkpoint_id), (id == 3).then_some(1));
        metadata.push(check_checkpoint(
            &base,
            &store.latest_checkpoint().unwrap(),
            id,
        )?);
    }
    assert_eq!(retained_ids(&store), [2, 3]);
    assert!(!LocalFileSystem.exists(&base.join("chk-1/_metadata"))?);
    assert!(!LocalFileSystem.exists(&base.join("chk-1"))?);
    for id in [2, 3] {
        assert!(LocalFileSystem.exists(&base.join(format!("chk-{id}/_metadata")))?);
    }
    drop(store);

    let reopened = open_store(&base)?;
    assert_eq!(retained_ids(&reopened), [2, 3]);
    assert_eq!(reopened.latest_checkpoint().unwrap().checkpoint_id, 3);
    for (checkpoint, id) in reopened.all_checkpoints().iter().zip([2, 3]) {
        assert_eq!(
            check_checkpoint(&base, checkpoint, id)?,
            metadata[id as usize - 1]
        );
    }
    Ok(())
}

const ACK: &str = "acknowledge_checkpoint";

fn register_ack_handler(
    server: &TcpRpcService,
    address: &str,
    token: &[u8],
    store: Arc<FsCompletedCheckpointStore>,
) -> Result<()> {
    server.register_fenced_handler(
        address,
        ACK,
        token.to_vec(),
        Arc::new(move |bytes| {
            let report = decode_checkpoint_metadata(&bytes)?;
            let id = report.checkpoint_id;
            store.add_checkpoint_and_subsume_oldest_one(payload(report))?;
            Ok(id.to_be_bytes().to_vec())
        }),
    )
}

#[tokio::test]
async fn fenced_tcp_acks_recover_after_restart_and_reject_the_old_leader() -> Result<()> {
    let harness = ProcessClusterHarness::new()?;
    let base = FsPath::new(harness.temp_dir());
    with_rpc("coordinator", async |server, client, endpoint| {
        let address = endpoint.address();
        let store = Arc::new(open_store(&base)?);
        register_ack_handler(server, address, b"first", store.clone())?;
        let old = client
            .connect_fenced::<FencedTcpRpcGateway>(address, b"first".to_vec())
            .await?;
        for id in 1..=3 {
            let bytes = encode_checkpoint_metadata(&checkpoint_report(&base, id).await?)?;
            assert_eq!(old.call(ACK, bytes).await?, id.to_be_bytes());
        }
        let expected = check_checkpoint(&base, &store.latest_checkpoint().unwrap(), 3)?;
        server.stop_server(address).await?;
        // The stopped handler must release the store, even with the old socket still open.
        let retired = Arc::downgrade(&store);
        drop(store);
        assert!(retired.upgrade().is_none());

        let store = Arc::new(open_store(&base)?);
        assert_eq!(retained_ids(&store), [2, 3]);
        assert_eq!(
            check_checkpoint(&base, &store.latest_checkpoint().unwrap(), 3)?,
            expected
        );
        let handle = server.start_server(Box::new(endpoint.clone()))?;
        assert_eq!(handle.address(), address);
        register_ack_handler(server, address, b"second", store.clone())?;

        // The task has written its files. Only an authorized ack may publish the metadata.
        let next = encode_checkpoint_metadata(&checkpoint_report(&base, 4).await?)?;
        let index = fs::read(base.join("_index").as_path())?;
        assert_fenced(old.call(ACK, next.clone()).await);
        assert_eq!(retained_ids(&store), [2, 3]);
        assert_eq!(fs::read(base.join("_index").as_path())?, index);
        assert!(!LocalFileSystem.exists(&base.join("chk-4/_metadata"))?);

        let leader = client
            .connect_fenced::<FencedTcpRpcGateway>(address, b"second".to_vec())
            .await?;
        assert_eq!(leader.call(ACK, next).await?, 4u64.to_be_bytes());
        assert_eq!(retained_ids(&store), [3, 4]);
        Ok(())
    })
    .await?;

    let recovered = open_store(&base)?;
    assert_eq!(retained_ids(&recovered), [3, 4]);
    check_checkpoint(&base, &recovered.latest_checkpoint().unwrap(), 4)?;
    Ok(())
}
