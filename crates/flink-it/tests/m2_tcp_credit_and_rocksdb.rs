use bytes::Bytes;
use flink_core::{
    state::v1, AllocationID, AttemptNumber, DataType, ExecutionAttemptID, ExecutionGraphID,
    ExecutionVertexID, IntSerializer, IntermediateDataSetID, IntermediateResultPartitionID, JobID,
    JobVertexID, KeyGroupRange, KeyGroupRangeAssignment, OperatorID, ResultPartitionID,
    SubtaskIndex, ValueState,
};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_network::{
    BarrierOptions, BufferAndBacklog, BufferPool, CheckpointBarrier, DefaultNetworkBufferPool,
    EventSerializer, InputChannel, InputChannelInfo, LocalBufferPool, NetworkBufferPool,
    NetworkEvent, PartitionRequest, PipelinedResultPartition, RemoteInputChannel,
    ResultPartitionWriter, ShuffleDescriptor, TcpPartitionServer,
};
use flink_rpc::RpcGateway;
use flink_runtime_control::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointExecutionPlan, CheckpointIDCounter,
    CompletedCheckpoint, CompletedCheckpointStore, DefaultCheckpointCoordinator, JobMasterId,
    JobStatus, ResourceManagerId, StandaloneCheckpointIDCounter, TaskDeploymentDescriptor,
    TaskExecutorGateway,
};
use flink_state::{
    CheckpointListener, CompletedCheckpointPayload, FsCheckpointStreamFactory,
    FsCompletedCheckpointStore, HandleAndLocalPath, IncrementalRemoteKeyedStateHandle,
    KeyedBackendParameters, KeyedStateBackend, KeyedStateHandle, MemoryManager,
    OperatorSubtaskState, SnapshotResult, SnapshotStrategy, StateBackend,
    StoredCompletedCheckpoint, StreamStateHandle, TaskStateSnapshot,
};
use flink_state_rocksdb::{LocalRocksDBKeyedStateBackend, RocksDBOptions, RocksDBStateBackend};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::{HashMap, HashSet},
    fs,
    future::{poll_fn, Future},
    path::{Path, PathBuf},
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::Duration,
};
use tokio::{
    sync::{mpsc, Mutex},
    time::timeout,
};

const JOB: JobID = JobID::from_bytes([1; 16]);
const OPERATOR: OperatorID = OperatorID::from_bytes([2; 16]);

fn attempt(index: u32) -> ExecutionAttemptID {
    ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::from_bytes([3; 16]),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::from_bytes([4; 16]),
            subtask_index: SubtaskIndex(index),
        },
        attempt_number: AttemptNumber(0),
    }
}

fn barrier(id: u64) -> CheckpointBarrier {
    CheckpointBarrier {
        id,
        timestamp: 1000 * id as i64,
        options: BarrierOptions::Aligned,
    }
}

async fn next_buffer(channel: &mut RemoteInputChannel) -> Result<BufferAndBacklog> {
    poll_fn(|cx| {
        if channel.peek_data_type(Some(cx.waker()))?.is_none() {
            return Poll::Pending;
        }
        Poll::Ready(Ok(channel.next_buffer()?.expect("ready channel")))
    })
    .await
}

fn record(id: i32) -> Bytes {
    Bytes::copy_from_slice(&id.to_be_bytes())
}

fn check_record(item: &BufferAndBacklog, id: i32, sequence: i32) {
    assert_eq!(item.sequence_number, sequence);
    assert_eq!(item.buffer.data_type, DataType::DataBuffer);
    let (len, payload) = item.buffer.as_slice().split_at(4);
    assert_eq!(len, 4_i32.to_be_bytes());
    assert_eq!(payload, id.to_be_bytes(), "record {id}");
}

#[tokio::test]
async fn tcp_credit_stalls_the_producer_and_recycles_every_record_in_order() -> Result<()> {
    const CREDIT: i32 = 4;
    const SEGMENTS: usize = 16;
    const RECORDS: i32 = 32_768;
    const PAUSE: Duration = Duration::from_millis(50);

    timeout(Duration::from_secs(30), async {
        let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
        let id = ResultPartitionID {
            partition_id: IntermediateResultPartitionID {
                intermediate_data_set_id: IntermediateDataSetID::new(),
                partition_number: 0,
            },
            producer_id: attempt(0),
        };
        // Each segment holds exactly one length-prefixed i32, so one lease costs one credit.
        let network = DefaultNetworkBufferPool::new(SEGMENTS, 8)?;
        let pool = Arc::new(LocalBufferPool::new(&network, SEGMENTS, SEGMENTS)?);
        pool.reserve_segments(SEGMENTS)?;
        let mut partition = PipelinedResultPartition::new(id, 1, network.segment_size())?
            .with_buffer_pool(pool.clone());
        partition.setup()?;
        server.register_partition(&partition)?;
        for n in 0..SEGMENTS as i32 {
            partition.emit_record(record(n), 0)?;
        }
        assert_eq!(pool.available_segments(), 0);

        let request = PartitionRequest {
            partition_id: id,
            subpartition_index: 0,
            receiver_id: InputChannelInfo {
                gate_index: 0,
                channel_index: 0,
            },
            credit: CREDIT,
        };
        let mut channel = RemoteInputChannel::connect(server.local_addr(), request).await?;
        let mut held = Vec::new();
        for n in 0..CREDIT {
            let item = next_buffer(&mut channel).await?;
            check_record(&item, n, n);
            assert_eq!(item.backlog, SEGMENTS - n as usize - 1);
            held.push(item.buffer);
        }
        assert_eq!(pool.available_segments(), CREDIT as usize);

        // Fill the producer pool again while the consumer retains the entire window.
        let retry = SEGMENTS as i32 + CREDIT;
        for n in SEGMENTS as i32..retry {
            partition.emit_record(record(n), 0)?;
        }
        assert_eq!(
            partition.emit_record(record(retry), 0).unwrap_err().code(),
            ErrorCode::Backpressure
        );
        let event = NetworkEvent::Barrier(barrier(1).as_unaligned());
        partition.broadcast_event(event.clone(), true)?;
        let priority = next_buffer(&mut channel).await?;
        assert_eq!(priority.buffer.data_type, DataType::PrioritizedEventBuffer);
        assert_eq!(
            (priority.sequence_number, priority.backlog),
            (CREDIT, SEGMENTS)
        );
        assert_eq!(EventSerializer::from_buffer(&priority.buffer)?, event);
        drop(priority);

        // Neither an event nor dropping a non-final reference may issue AddCredit.
        let last = held.pop().unwrap();
        let slice = last.slice(4..8)?;
        drop(last);
        assert!(timeout(PAUSE, partition.available()).await.is_err());
        assert_eq!(pool.available_segments(), 0);
        assert!(channel.next_buffer()?.is_none());

        // One final recycle must release exactly one queued record.
        drop(slice);
        let resumed = next_buffer(&mut channel).await?;
        check_record(&resumed, CREDIT, CREDIT + 1);
        assert_eq!(resumed.backlog, SEGMENTS - 1);
        assert!(timeout(PAUSE, next_buffer(&mut channel)).await.is_err());
        assert_eq!(pool.available_segments(), 1);
        drop(resumed);
        drop(held);

        let produce = async {
            for n in retry..RECORDS {
                partition.available().await?;
                partition.emit_record(record(n), 0)?;
            }
            partition.finish()
        };
        let consume = async {
            for n in CREDIT + 1..RECORDS {
                let item = next_buffer(&mut channel).await?;
                check_record(&item, n, n + 1);
            }
            let end = next_buffer(&mut channel).await?;
            assert_eq!((end.sequence_number, end.backlog), (RECORDS + 1, 0));
            assert_eq!(
                EventSerializer::from_buffer(&end.buffer)?,
                NetworkEvent::EndOfPartition
            );
            assert!(channel.next_buffer()?.is_none());
            channel.release_all_resources()
        };
        tokio::try_join!(produce, consume)?;
        server.close().await?;
        assert_eq!(pool.available_segments(), SEGMENTS);
        pool.lazy_destroy();
        assert_eq!(network.available_segments(), network.total_segments());
        Ok(())
    })
    .await
    .expect("loopback credit transfer stalled")
}

type Backend = LocalRocksDBKeyedStateBackend<i32>;
type Handle = Arc<dyn KeyedStateHandle>;
const MAX_PARALLELISM: i32 = 8;

fn open_db(root: PathBuf, range: KeyGroupRange, handles: Vec<Handle>) -> Result<Backend> {
    RocksDBStateBackend::embedded(RocksDBOptions {
        incremental_checkpoints: true,
        local_db_paths: vec![root],
        ..Default::default()
    })
    .create_keyed_state_backend(KeyedBackendParameters {
        operator_id: OPERATOR,
        key_group_range: range,
        max_parallelism: MAX_PARALLELISM,
        key_serializer: Arc::new(IntSerializer),
        memory_manager: Arc::new(MemoryManager::new(4096)),
        restore_handles: handles,
    })
}

fn balances(db: &mut Backend) -> Result<Arc<dyn ValueState<i32>>> {
    db.get_value_state(
        0,
        Arc::new(IntSerializer),
        &v1::ValueStateDescriptor::new("balance", Arc::new(IntSerializer)),
    )
}

async fn snapshot(db: &mut Backend, base: &Path, barrier: CheckpointBarrier) -> Result<Handle> {
    let streams = Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        FsPath::new(base.join(format!("chk-{}", barrier.id))),
        FsPath::new(base.join("shared")),
        4096,
        0, // Force both the manifest and the SSTs onto disk.
    ));
    let cut = db.sync_prepare_resources(barrier.id)?;
    match db.async_snapshot(cut, barrier, streams).await? {
        SnapshotResult::Snapshot {
            job_manager_owned_snapshot,
            ..
        } => Ok(job_manager_owned_snapshot),
        SnapshotResult::Empty => panic!("missing RocksDB snapshot for checkpoint {}", barrier.id),
    }
}

fn incremental(handle: &Handle) -> &IncrementalRemoteKeyedStateHandle {
    handle
        .as_incremental_remote()
        .expect("incremental snapshot")
}

fn file(handle: &StreamStateHandle) -> &Path {
    let StreamStateHandle::File { path, size } = handle else {
        panic!("expected a file-backed handle");
    };
    assert!(*size > 0);
    assert_eq!(fs::metadata(path.as_path()).unwrap().len(), *size);
    path.as_path()
}

fn local_delta(db: &Backend, handle: &Handle) -> PathBuf {
    let delta = incremental(handle).shared_state.last().unwrap();
    db.local_db_path().join(&delta.local_path)
}

fn check_reused(reused: &[HandleAndLocalPath], previous: &[HandleAndLocalPath]) {
    assert_eq!(reused.len(), previous.len());
    for (part, original) in reused.iter().zip(previous) {
        assert_eq!(part.local_path, original.local_path);
        assert_eq!(file(&part.handle), file(&original.handle));
    }
}

fn check_delta(base: &Path, id: u64, handle: &Handle, previous: Option<&Handle>) {
    let current = incremental(handle);
    assert_eq!(current.checkpoint_id, id);
    assert!(current.private_state.is_empty());
    assert!(file(&current.meta_state_handle).starts_with(base.join(format!("chk-{id}"))));
    let (delta, reused) = current
        .shared_state
        .split_last()
        .expect("missing delta SST");
    let path = file(&delta.handle);
    assert!(path.starts_with(base.join("shared")));
    assert!(reused.iter().all(|part| file(&part.handle) != path));
    assert_eq!(
        handle.checkpointed_size(),
        current.meta_state_handle.state_size() + delta.handle.state_size()
    );
    if let Some(previous) = previous {
        let old = incremental(previous);
        assert_eq!(current.backend_identifier, old.backend_identifier);
        check_reused(reused, &old.shared_state);
    } else {
        assert!(reused.is_empty());
    }
}

#[tokio::test]
async fn rocksdb_reuses_ssts_cleans_up_and_restores_the_third_checkpoint() -> Result<()> {
    let harness = ProcessClusterHarness::new()?;
    let base = harness.temp_dir();
    let range = KeyGroupRange::new(0, MAX_PARALLELISM - 1)?;
    let history = v1::ListStateDescriptor::new("history", Arc::new(IntSerializer));
    let entries: Vec<i32> = (0..4096).collect();
    let mut db = open_db(base.join("live"), range, vec![])?;
    let balance = balances(&mut db)?;
    for key in 0..64 {
        db.set_current_key(key)?;
        balance.update(1000 + key)?;
    }
    // Later changes to this key must not re-upload its large, untouched list.
    db.set_current_key(0)?;
    db.get_list_state(0, Arc::new(IntSerializer), &history)?
        .update(entries.clone())?;
    let first = snapshot(&mut db, base, barrier(1)).await?;
    check_delta(base, 1, &first, None);
    db.notify_checkpoint_complete(1)?;

    balance.update(2000)?;
    db.set_current_key(1)?;
    balance.update(2001)?;
    let second = snapshot(&mut db, base, barrier(2)).await?;
    check_delta(base, 2, &second, Some(&first));
    db.notify_checkpoint_complete(2)?;
    let superseded = local_delta(&db, &second);

    balance.clear()?;
    db.set_current_key(0)?;
    balance.update(3000)?;
    db.set_current_key(64)?;
    balance.update(3064)?;
    let third = snapshot(&mut db, base, barrier(3)).await?;
    check_delta(base, 3, &third, Some(&second));
    assert_eq!(fs::read_dir(base.join("shared"))?.count(), 3);
    let ssts = &incremental(&third).shared_state;
    let history_bytes = std::mem::size_of_val(entries.as_slice()) as u64;
    assert!(ssts[0].handle.state_size() > history_bytes);
    assert!(ssts[1..]
        .iter()
        .all(|part| part.handle.state_size() < history_bytes));
    assert!(superseded.is_file());
    db.notify_checkpoint_complete(3)?;
    // Every cell of the second local SST was replaced. The remote copy is still pinned by chk-3.
    assert!(!superseded.try_exists()?);
    assert!(file(&ssts[1].handle).is_file());
    assert!(local_delta(&db, &first).is_file());
    assert!(local_delta(&db, &third).is_file());

    balance.update(-1)?;
    let pending = snapshot(&mut db, base, barrier(4)).await?;
    let abandoned = local_delta(&db, &pending);
    assert!(abandoned.is_file());
    db.notify_checkpoint_aborted(4)?;
    assert!(!abandoned.try_exists()?);
    assert_eq!(balance.value()?, Some(-1));
    assert_eq!(db.cleanup_expired_files()?, 0);
    db.dispose()?;
    drop(db);
    fs::remove_dir_all(base.join("live"))?;

    let mut restored = open_db(base.join("restarted"), range, vec![third.clone()])?;
    let balance = balances(&mut restored)?;
    for key in 0..=64 {
        restored.set_current_key(key)?;
        let expected = match key {
            0 | 64 => Some(3000 + key),
            1 => None,
            _ => Some(1000 + key),
        };
        assert_eq!(balance.value()?, expected, "key {key}");
    }
    restored.set_current_key(0)?;
    assert_eq!(
        restored
            .get_list_state(0, Arc::new(IntSerializer), &history)?
            .get()?,
        entries
    );

    // A fresh worker can reuse every restored SST before its first mutation.
    let uploads = fs::read_dir(base.join("shared"))?.count();
    let unchanged = snapshot(&mut restored, base, barrier(5)).await?;
    let remote = incremental(&unchanged);
    check_reused(&remote.shared_state, ssts);
    assert_eq!(
        unchanged.checkpointed_size(),
        remote.meta_state_handle.state_size()
    );
    assert_eq!(fs::read_dir(base.join("shared"))?.count(), uploads);
    restored.notify_checkpoint_complete(5)?;
    balance.update(3001)?;
    assert_eq!(balance.value()?, Some(3001));
    Ok(())
}

// Only the filesystem store assigns the durable metadata handle and external pointer.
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Notification {
    Confirm(Option<u64>),
    Abort(Option<u64>),
}

struct RocksTask {
    base: PathBuf,
    db: Mutex<Backend>,
    snapshots: mpsc::UnboundedSender<(ExecutionAttemptID, CheckpointBarrier, Handle)>,
    notifications: mpsc::UnboundedSender<(ExecutionAttemptID, u64, i64, Notification)>,
}

impl RpcGateway for RocksTask {
    fn address(&self) -> &str {
        "local://rocks-task"
    }

    fn hostname(&self) -> &str {
        "localhost"
    }
}

// Match the gateway's boxed async methods without adding a direct async-trait dependency.
type RpcReply<'a> = Pin<Box<dyn Future<Output = Result<()>> + Send + 'a>>;

impl TaskExecutorGateway for RocksTask {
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
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            let mut db = self.db.lock().await;
            let handle = snapshot(&mut db, &self.base, barrier).await?;
            self.snapshots.send((attempt, barrier, handle)).unwrap();
            Ok(())
        })
    }

    fn confirm_checkpoint<'a: 'f, 'f>(
        &'a self,
        attempt: ExecutionAttemptID,
        id: u64,
        timestamp: i64,
        last_subsumed: Option<u64>,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            assert!(self.base.join(format!("chk-{id}/_metadata")).is_file());
            self.db.lock().await.notify_checkpoint_complete(id)?;
            self.notifications
                .send((attempt, id, timestamp, Notification::Confirm(last_subsumed)))
                .unwrap();
            Ok(())
        })
    }

    fn abort_checkpoint<'a: 'f, 'f>(
        &'a self,
        attempt: ExecutionAttemptID,
        id: u64,
        latest_completed: Option<u64>,
        timestamp: i64,
    ) -> RpcReply<'f> {
        Box::pin(async move {
            self.db.lock().await.notify_checkpoint_aborted(id)?;
            self.notifications
                .send((
                    attempt,
                    id,
                    timestamp,
                    Notification::Abort(latest_completed),
                ))
                .unwrap();
            Ok(())
        })
    }
}

fn ack(
    execution_id: ExecutionAttemptID,
    checkpoint_id: u64,
    handle: Handle,
) -> AcknowledgeCheckpoint {
    let state = OperatorSubtaskState {
        managed_keyed_state: vec![handle],
        ..Default::default()
    };
    AcknowledgeCheckpoint {
        job_id: JOB,
        execution_id,
        checkpoint_id,
        metrics: Default::default(),
        subtask_state: TaskStateSnapshot {
            subtask_states_by_operator_id: [(OPERATOR, state)].into(),
            ..Default::default()
        },
    }
}

fn subtask_range(index: SubtaskIndex) -> Result<KeyGroupRange> {
    KeyGroupRangeAssignment::compute_key_group_range_for_operator_index(
        MAX_PARALLELISM,
        2,
        index.0 as i32,
    )
}

fn owned_keys(range: KeyGroupRange) -> impl Iterator<Item = i32> {
    (0..64).filter(move |key| {
        range.contains(KeyGroupRangeAssignment::assign_to_key_group(key, MAX_PARALLELISM).unwrap())
    })
}

async fn run_checkpoints(base: &Path) -> Result<()> {
    let attempts = [attempt(0), attempt(1)];
    let mut plan = CheckpointExecutionPlan {
        tasks_to_trigger: attempts.to_vec(),
        tasks_to_ack: attempts.to_vec(),
        tasks_to_commit_to: attempts.to_vec(),
        ..Default::default()
    };
    let (snapshots, mut reports) = mpsc::unbounded_channel();
    let (notifications, mut notices) = mpsc::unbounded_channel();
    let mut tasks = HashMap::new();
    for task in attempts {
        let range = subtask_range(task.execution_vertex_id.subtask_index)?;
        let worker = Arc::new(RocksTask {
            base: base.to_owned(),
            db: Mutex::new(open_db(base.join("workers"), range, vec![])?),
            snapshots: snapshots.clone(),
            notifications: notifications.clone(),
        });
        plan.gateways.insert(task, worker.clone());
        tasks.insert(task, worker);
    }
    let counter = Arc::new(StandaloneCheckpointIDCounter::new());
    let coordinator = Arc::new(DefaultCheckpointCoordinator::new(
        JOB,
        Default::default(),
        plan,
        counter.clone(),
        Arc::new(Store(open_store(base)?)),
    )?);

    for id in 1..=3 {
        // Checkpoint 2 changes only even keys. The declined checkpoint overwrites every key.
        for worker in tasks.values() {
            let mut db = worker.db.lock().await;
            let balance = balances(&mut db)?;
            for key in owned_keys(db.key_group_range()) {
                if id != 2 || key % 2 == 0 {
                    db.set_current_key(key)?;
                    balance.update(1000 * id as i32 + key)?;
                }
            }
        }
        let previous = coordinator.latest_completed_checkpoint();
        let owner = coordinator.clone();
        let mut trigger = tokio::spawn(async move { owner.trigger_checkpoint(false).await });
        let mut prepared = HashMap::new();
        let mut deltas = Vec::new();
        for _ in attempts {
            let (task, cut, handle) = tokio::select! {
                report = reports.recv() => report.unwrap(),
                result = &mut trigger => panic!("checkpoint {id} ended before any ACKs: {result:?}"),
            };
            assert_eq!(cut.id, id);
            assert_eq!(cut.options, BarrierOptions::Aligned);
            let index = task.execution_vertex_id.subtask_index;
            assert_eq!(handle.key_group_range(), subtask_range(index)?);
            let prior = previous.as_ref().map(|checkpoint| {
                &checkpoint.operator_states[&OPERATOR][&index].managed_keyed_state[0]
            });
            check_delta(base, id, &handle, prior);
            let db = tasks[&task].db.lock().await;
            let path = local_delta(&db, &handle);
            assert!(path.is_file());
            deltas.push(path);
            assert!(prepared.insert(task, (cut, handle)).is_none());
        }
        let [left, right] = attempts;
        let cut = prepared[&left].0;
        assert_eq!(cut, prepared[&right].0);
        let acknowledge = |task| {
            coordinator.receive_acknowledge_message(ack(task, id, prepared[&task].1.clone()))
        };
        let metadata = base.join(format!("chk-{id}/_metadata"));
        assert!(acknowledge(right)?);
        assert!(!acknowledge(right)?);
        assert_eq!(coordinator.pending_checkpoint_count(), 1);
        assert!(!metadata.try_exists()?);
        assert!(notices.is_empty());

        let expected = if id == 3 {
            coordinator.receive_decline_message(
                id,
                left,
                RhError::new(ErrorCode::Checkpoint, "subtask declined"),
            )?;
            let error = trigger.await.unwrap().unwrap_err();
            assert_eq!(error.code(), ErrorCode::Checkpoint);
            assert_eq!(error.message, "subtask declined");
            assert!(!acknowledge(left)?);
            assert!(!metadata.try_exists()?);
            assert_eq!(
                coordinator
                    .latest_completed_checkpoint()
                    .unwrap()
                    .checkpoint_id,
                2
            );
            Notification::Abort(Some(2))
        } else {
            assert!(acknowledge(left)?);
            let committed = trigger.await.unwrap()?;
            assert_eq!(committed.checkpoint_id, id);
            assert_eq!(committed.timestamp, cut.timestamp);
            let stored = coordinator.latest_completed_checkpoint().unwrap();
            assert_eq!(stored.checkpoint_id, id);
            assert_eq!(file(&stored.metadata_handle), metadata);
            assert_eq!(stored.operator_states[&OPERATOR].len(), attempts.len());
            Notification::Confirm(None)
        };
        assert_eq!(coordinator.pending_checkpoint_count(), 0);
        let mut waiting = HashSet::from(attempts);
        while !waiting.is_empty() {
            let (task, checkpoint, timestamp, notice) = notices.recv().await.unwrap();
            assert!(
                waiting.remove(&task),
                "unexpected notification for {task:?}"
            );
            assert_eq!(
                (checkpoint, timestamp, notice),
                (id, cut.timestamp, expected)
            );
        }
        for path in deltas {
            assert_eq!(path.try_exists()?, id != 3);
        }
        assert!(notices.is_empty());
    }
    assert_eq!(counter.get(), 4);
    assert_eq!(coordinator.failed_checkpoint_count(), 1);
    coordinator.shutdown(JobStatus::Suspended).await
}

#[tokio::test]
async fn coordinator_commits_reversed_acks_and_restores_rocksdb_after_decline() -> Result<()> {
    let harness = ProcessClusterHarness::new()?;
    let base = harness.temp_dir();
    timeout(Duration::from_secs(20), run_checkpoints(base))
        .await
        .expect("checkpoint trigger, acknowledgement or notification stalled")?;
    fs::remove_dir_all(base.join("workers"))?;

    // Reopen from disk with no live coordinator, worker databases or in-memory handles.
    let store = open_store(base)?;
    assert_eq!(store.all_checkpoints().len(), 2);
    let latest = store.latest_checkpoint().unwrap();
    assert_eq!(latest.job_id, JOB);
    assert_eq!(latest.checkpoint_id, 2);
    assert_eq!(file(&latest.metadata_handle), base.join("chk-2/_metadata"));
    let states = &latest.operator_states[&OPERATOR];
    assert_eq!(states.len(), 2);
    let mut checked = 0;
    for index in [SubtaskIndex(0), SubtaskIndex(1)] {
        let range = subtask_range(index)?;
        let handles = &states[&index].managed_keyed_state;
        assert_eq!(handles.len(), 1);
        assert_eq!(handles[0].key_group_range(), range);
        assert_eq!(incremental(&handles[0]).checkpoint_id, latest.checkpoint_id);
        let mut db = open_db(base.join("recovered"), range, handles.clone())?;
        let balance = balances(&mut db)?;
        for key in owned_keys(range) {
            db.set_current_key(key)?;
            let expected = if key % 2 == 0 { 2000 + key } else { 1000 + key };
            assert_eq!(
                balance.value()?,
                Some(expected),
                "subtask {index:?}, key {key}"
            );
            checked += 1;
        }
    }
    assert_eq!(checked, 64);
    Ok(())
}
