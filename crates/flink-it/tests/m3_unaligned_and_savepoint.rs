use bytes::Bytes;
use flink_core::{
    state::v1, AttemptNumber, Buffer, DataType, ExecutionAttemptID, ExecutionGraphID,
    ExecutionVertexID, IntSerializer, IntermediateDataSetID, IntermediateResultPartitionID, JobID,
    JobVertexID, KeyGroupRange, KeyGroupRangeAssignment as Assignment, OperatorID,
    ResultPartitionID, StreamRecord, SubtaskIndex, Watermark, WatermarkStatus,
};
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_network::{
    BarrierOptions, BufferOrEvent, CheckpointBarrier, IndexedInputGate, InputChannelInfo,
    InputGateDeploymentDescriptor, NetworkEvent, PartitionDescriptor, ResultPartitionType,
    ResultPartitionWriter, ResultSubpartitionInfo, ShuffleDescriptor, ShuffleEnvironment,
    TcpChannelId, TcpInflightBuffers, TcpShuffleEnvironment,
};
use flink_state::{
    load_checkpoint_metadata_with_type, load_savepoint, rescale_operator_states,
    ChannelStateHandle, CheckpointStreamFactory, CheckpointType, CompletedCheckpointPayload,
    DefaultOperatorStateBackend, FsCheckpointStreamFactory, FsCompletedCheckpointStore,
    HashMapKeyedStateBackend, HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend,
    MemoryManager, OperatorStateBackend, OperatorStates, OperatorSubtaskState, SnapshotResult,
    SnapshotStrategy, StateBackend, StreamStateHandle, TaskStateSnapshot,
};
use flink_streaming_runtime::{
    EventTimeWindows, OneInputStreamTask, StreamElement, StreamTask, TaskInput, TimeWindow,
    WatermarkAlignmentController, WatermarkAlignmentCoordinator, WatermarkAlignmentParams,
    WatermarkEvent, WindowOperator, DEFAULT_INPUT,
};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::{HashMap, VecDeque},
    fs,
    sync::Arc,
    time::Duration,
};
use tokio::time::timeout;

const JOB: JobID = JobID::from_bytes([1; 16]);
const OP: OperatorID = OperatorID::from_bytes([2; 16]);

// Preserve arrival order in the window result so that a sum cannot mask a missing
// record, a duplicate or a reordering across a checkpoint boundary.
type WindowTask = OneInputStreamTask<i32, WindowOperator<i32, i32, Vec<i32>, Vec<i32>>>;

fn window_task(
    size: i64,
    channels: impl IntoIterator<Item = InputChannelInfo>,
) -> Result<WindowTask> {
    let window = WindowOperator::new(
        OP,
        1,
        KeyGroupRange::new(0, 0)?,
        EventTimeWindows::tumbling(size)?,
        |_: &i32| 0_i32,
        |_: &i32, _: TimeWindow, rows: &[i32]| Ok(rows.to_vec()),
    )?;
    Ok(OneInputStreamTask::with_channels(window, channels))
}

fn record(channel: InputChannelInfo, id: i32) -> TaskInput<i32> {
    TaskInput::Element(
        channel,
        StreamElement::Record(StreamRecord::with_timestamp(id, id.into())),
    )
}

const SPLITS: [&str; 3] = ["fast", "slow", "sporadic"];

fn channel(split: usize) -> InputChannelInfo {
    InputChannelInfo {
        gate_index: 0,
        channel_index: split as u32,
    }
}

struct AlignedSource {
    params: WatermarkAlignmentParams,
    coordinator: WatermarkAlignmentCoordinator,
    reader: WatermarkAlignmentController,
    pending: [VecDeque<i32>; 3],
    task: WindowTask,
}

impl AlignedSource {
    fn poll(&mut self, split: usize) -> Result<Option<i32>> {
        if !self.reader.can_consume(SPLITS[split]) {
            return Ok(None);
        }
        let id = self.pending[split].pop_front().expect("split exhausted");
        self.task.process_input(record(channel(split), id))?;
        self.report(split, WatermarkEvent::Watermark(Watermark(id.into())))?;
        Ok(Some(id))
    }

    fn report(&mut self, split: usize, event: WatermarkEvent) -> Result<()> {
        let name = SPLITS[split];
        self.reader.on_split_event(name, event)?;
        let report = self.reader.split_report(name)?;
        if let Some(limit) = self
            .coordinator
            .report_watermark(&self.params, name, report)?
        {
            self.reader.handle_event(&limit);
        }
        // Feed the original split events to the task's independent watermark valve.
        let element = match event {
            WatermarkEvent::Watermark(mark) => StreamElement::Watermark(mark),
            WatermarkEvent::Status(status) => StreamElement::WatermarkStatus(status),
        };
        self.task
            .process_input(TaskInput::Element(channel(split), element))?;
        if let Some(current) = self.reader.current_report() {
            let minimum = self
                .coordinator
                .min_active_watermark(self.params.watermark_group())
                .unwrap();
            assert_eq!(current.watermark, minimum);
            let drift = self.params.max_allowed_watermark_drift().as_millis() as i64;
            assert_eq!(
                self.reader.max_allowed_watermark(),
                Watermark(minimum.0 + drift)
            );
            assert_eq!(
                self.task.output.last(),
                Some(&StreamElement::Watermark(minimum))
            );
        }
        Ok(())
    }
}

#[test]
fn watermark_alignment_pauses_and_resumes_without_losing_slow_window_records() -> Result<()> {
    const FAST: usize = 0;
    const SLOW: usize = 1;
    const SPORADIC: usize = 2;
    let params =
        WatermarkAlignmentParams::with_default_interval("events", Duration::from_millis(10))?;
    let mut reader = WatermarkAlignmentController::new(params.clone());
    let mut coordinator = WatermarkAlignmentCoordinator::new();
    for name in SPLITS {
        reader.register_split(name);
        coordinator.register(&params, name);
    }
    let mut source = AlignedSource {
        params,
        reader,
        coordinator,
        pending: [
            [10, 19, 28, 29].into(),
            [0, 8, 11, 18, 30].into(),
            [9].into(),
        ],
        task: window_task(10, (0..3).map(channel))?,
    };
    source.task.restore(None)?;
    assert_eq!(source.poll(SLOW)?, Some(0));
    assert_eq!(source.poll(SPORADIC)?, Some(9));
    assert_eq!(source.poll(FAST)?, Some(10));
    // Equality is allowed. The first watermark above the limit stops the next poll.
    assert_eq!(source.poll(FAST)?, Some(19));
    assert!(source.reader.paused_splits().contains("fast"));
    assert_eq!(source.poll(FAST)?, None);
    assert_eq!(source.poll(SLOW)?, Some(8));
    assert_eq!(source.poll(FAST)?, None);
    assert_eq!(source.reader.split_report("fast")?.watermark, Watermark(19));
    let mark = |t| StreamElement::Watermark(Watermark(t));
    let window = |rows, t| StreamElement::Record(StreamRecord::with_timestamp(rows, t));
    assert_eq!(source.task.take_output(), [mark(0), mark(8)]);

    assert_eq!(source.poll(SLOW)?, Some(11));
    assert_eq!(source.reader.max_allowed_watermark(), Watermark(19));
    assert_eq!(source.poll(FAST)?, Some(28));
    assert_eq!(source.poll(SLOW)?, Some(18));
    assert_eq!(source.poll(FAST)?, None);
    // The sporadic split still pins the minimum at 9 even though slow reached 18.
    assert_eq!(
        source.task.take_output(),
        [window(vec![0, 9, 8], 9), mark(9)]
    );
    source.report(SPORADIC, WatermarkEvent::Status(WatermarkStatus::Idle))?;
    assert_eq!(source.reader.max_allowed_watermark(), Watermark(28));
    assert_eq!(source.poll(FAST)?, Some(29));
    assert_eq!(source.poll(SLOW)?, Some(30));
    assert!(source.reader.paused_splits().is_empty());
    assert!(source.pending.iter().all(VecDeque::is_empty));
    source.task.finish_input()?;
    assert_eq!(
        source.task.take_output(),
        [
            mark(18),
            window(vec![10, 19, 11, 18], 19),
            window(vec![28, 29], 29),
            mark(29),
            window(vec![30], 39),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    assert_eq!(source.task.operator.num_late_records_dropped(), 0);
    assert_eq!(source.task.operator.num_windows(), 0);
    source.task.clean_up()
}

fn barrier(id: u64) -> CheckpointBarrier {
    CheckpointBarrier {
        id,
        timestamp: id as i64 * 1000,
        options: BarrierOptions::Aligned,
    }
}

fn payload(
    barrier: CheckpointBarrier,
    operator_states: OperatorStates,
) -> CompletedCheckpointPayload {
    CompletedCheckpointPayload {
        job_id: JOB,
        checkpoint_id: barrier.id,
        timestamp: barrier.timestamp,
        completion_timestamp: barrier.timestamp + 1,
        operator_states,
    }
}

async fn snapshot<B: SnapshotStrategy>(
    backend: &mut B,
    barrier: CheckpointBarrier,
    factory: Arc<dyn CheckpointStreamFactory>,
) -> Result<B::Handle> {
    let frozen = backend.sync_prepare_resources(barrier.id)?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot,
        ..
    } = backend.async_snapshot(frozen, barrier, factory).await?
    else {
        panic!("missing state for checkpoint {}", barrier.id);
    };
    Ok(job_manager_owned_snapshot)
}

// Neither parallelism divides 17. Both transitions split and combine handles.
const MAX_GROUPS: u16 = 17;
type Heap = HashMapKeyedStateBackend<i32>;

fn keyed_backends(parallelism: u16, saved: Option<&OperatorStates>) -> Result<Vec<Heap>> {
    let targets = saved
        .map(|states| rescale_operator_states(states, MAX_GROUPS, &[(OP, parallelism)].into()))
        .transpose()?;
    let mut backends = Vec::new();
    for index in 0..parallelism {
        let range = Assignment::compute_key_group_range_for_operator_index(
            MAX_GROUPS.into(),
            parallelism.into(),
            index.into(),
        )?;
        let restore_handles = if let Some(states) = &targets {
            assert_eq!(states[&OP].len(), usize::from(parallelism));
            let handles = &states[&OP][&SubtaskIndex(index.into())].managed_keyed_state;
            let groups = handles.iter().flat_map(|h| h.key_group_range().iter());
            assert!(
                groups.eq(range.iter()),
                "wrong groups for subtask {index} at p={parallelism}"
            );
            handles.clone()
        } else {
            Vec::new()
        };
        backends.push(HashMapStateBackend::default().create_keyed_state_backend(
            KeyedBackendParameters {
                operator_id: OP,
                key_group_range: range,
                max_parallelism: MAX_GROUPS.into(),
                key_serializer: Arc::new(IntSerializer),
                memory_manager: Arc::new(MemoryManager::new(1 << 20)),
                restore_handles,
            },
        )?);
    }
    Ok(backends)
}

fn apply_round(backends: &mut [Heap], round: i32) -> Result<()> {
    let p = backends.len() as i32;
    let mut covered = [false; MAX_GROUPS as usize];
    let int = || Arc::new(IntSerializer);
    for (index, backend) in backends.iter_mut().enumerate() {
        let balance =
            backend.get_value_state(0, int(), &v1::ValueStateDescriptor::new("balance", int()))?;
        let history =
            backend.get_list_state(0, int(), &v1::ListStateDescriptor::new("history", int()))?;
        let ledger = backend.get_map_state(
            0,
            int(),
            &v1::MapStateDescriptor::new("ledger", int(), int()),
        )?;
        for key in -128..128 {
            let group = Assignment::assign_to_key_group(&key, MAX_GROUPS.into())?;
            let owner = Assignment::assign_key_to_parallel_operator(&key, MAX_GROUPS.into(), p)?;
            assert_eq!(owner, group * p / i32::from(MAX_GROUPS));
            if owner != index as i32 {
                assert!(backend.set_current_key(key).is_err());
                continue;
            }
            covered[group as usize] = true;
            backend.set_current_key(key)?;
            let delta = |r: i32| r * 1000 + key;
            let check = |rounds: i32| -> Result<()> {
                let expected: Vec<_> = (1..=rounds).map(delta).collect();
                let total = (rounds > 0).then(|| expected.iter().sum::<i32>());
                assert_eq!(balance.value()?, total, "balance for key {key} at p={p}");
                assert_eq!(history.get()?, expected, "history for key {key} at p={p}");
                let mut entries = ledger.entries()?;
                entries.sort_unstable();
                assert_eq!(
                    entries,
                    (1..=rounds).zip(expected).collect::<Vec<_>>(),
                    "ledger for key {key} at p={p}"
                );
                Ok(())
            };
            check(round - 1)?;
            balance.update(balance.value()?.unwrap_or_default() + delta(round))?;
            history.add(delta(round))?;
            ledger.put(round, delta(round))?;
            check(round)?;
        }
    }
    assert!(covered.into_iter().all(|seen| seen));
    Ok(())
}

fn file_factory(dir: &FsPath) -> Arc<dyn CheckpointStreamFactory> {
    Arc::new(FsCheckpointStreamFactory::new(
        Arc::new(LocalFileSystem),
        dir.clone(),
        dir.clone(),
        4096,
        0,
    ))
}

async fn keyed_snapshot(
    backends: &mut [Heap],
    id: u64,
    dir: &FsPath,
) -> Result<CompletedCheckpointPayload> {
    let factory = file_factory(dir);
    let mut subtasks = HashMap::new();
    for (index, backend) in backends.iter_mut().enumerate() {
        let handle = snapshot(backend, barrier(id), factory.clone()).await?;
        assert_eq!(handle.key_group_range(), backend.key_group_range());
        subtasks.insert(
            SubtaskIndex(index as u32),
            OperatorSubtaskState {
                managed_keyed_state: vec![handle],
                ..Default::default()
            },
        );
    }
    Ok(payload(barrier(id), [(OP, subtasks)].into()))
}

#[tokio::test]
async fn savepoint_survives_retention_and_rescales_keyed_state_2_to_3_to_2() -> Result<()> {
    let tmp = ProcessClusterHarness::new()?;
    let root = FsPath::new(tmp.temp_dir());
    let base = root.join("checkpoints");
    let initial = root.join("exports/p2");
    let expanded = root.join("exports/p3");
    let open_store =
        || FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, 2);
    let store = open_store()?;
    let mut two = keyed_backends(2, None)?;
    apply_round(&mut two, 1)?;
    apply_round(&mut two, 2)?;
    let saved = store.save_savepoint(keyed_snapshot(&mut two, 1, &initial).await?, &initial)?;
    assert!(store.all_checkpoints().is_empty());
    assert_eq!(saved.external_pointer, initial.as_path().to_str().unwrap());
    let mut files = Vec::new();
    let delegates = saved.operator_states[&OP]
        .values()
        .flat_map(|s| &s.managed_keyed_state)
        .map(|h| &h.as_key_groups().unwrap().delegate);
    for handle in delegates.chain([&saved.metadata_handle]) {
        let StreamStateHandle::File { path, size } = handle else {
            panic!("savepoint state must be on disk");
        };
        assert_eq!(path.as_path().parent(), Some(initial.as_path()));
        let bytes = fs::read(path.as_path())?;
        assert!(!bytes.is_empty());
        assert_eq!(bytes.len() as u64, *size);
        files.push((path.clone(), bytes));
    }
    assert_eq!(files.len(), 3);
    drop(saved);

    // Move the live job beyond the savepoint so restoring the latest checkpoint
    // instead would produce observably different values for every key.
    for id in 2..=5 {
        apply_round(&mut two, id as i32 + 1)?;
        let image = keyed_snapshot(&mut two, id, &base.join(format!("chk-{id}"))).await?;
        let evicted = store.add_checkpoint_and_subsume_oldest_one(image)?;
        let evicted_id = evicted.map(|c| c.checkpoint_id);
        assert_eq!(evicted_id, (id >= 4).then_some(id - 2));
        if let Some(old) = evicted_id {
            assert!(!base.join(format!("chk-{old}")).as_path().try_exists()?);
        }
    }
    drop(two);
    drop(store);
    let store = open_store()?;
    let retained: Vec<_> = store
        .all_checkpoints()
        .iter()
        .map(|c| c.checkpoint_id)
        .collect();
    assert_eq!(retained, [4, 5]);
    for id in retained {
        let metadata = base.join(format!("chk-{id}/_metadata"));
        let (kind, checkpoint) = load_checkpoint_metadata_with_type(&LocalFileSystem, &metadata)?;
        assert_eq!(kind, CheckpointType::Checkpoint);
        assert_eq!(checkpoint.checkpoint_id, id);
    }
    for (path, original) in files {
        assert_eq!(fs::read(path.as_path())?, original, "changed file {path:?}");
    }
    let (kind, _) =
        load_checkpoint_metadata_with_type(&LocalFileSystem, &initial.join("_metadata"))?;
    assert_eq!(kind, CheckpointType::Savepoint);
    let restored = load_savepoint(&LocalFileSystem, &initial)?;
    assert_eq!((restored.job_id, restored.checkpoint_id), (JOB, 1));
    let mut three = keyed_backends(3, Some(&restored.operator_states))?;
    apply_round(&mut three, 3)?;

    // Take a real three-subtask snapshot, including the post-expansion updates.
    store.save_savepoint(keyed_snapshot(&mut three, 6, &expanded).await?, &expanded)?;
    drop(three);
    store.shutdown(false)?;
    let restored = load_savepoint(&LocalFileSystem, &expanded)?;
    assert_eq!(restored.operator_states[&OP].len(), 3);
    let mut two = keyed_backends(2, Some(&restored.operator_states))?;
    apply_round(&mut two, 4)
}

const SOURCE: OperatorID = OperatorID::from_bytes([3; 16]);
const CHANNEL: TcpChannelId = TcpChannelId {
    partition_id: IntermediateResultPartitionID {
        intermediate_data_set_id: IntermediateDataSetID::from_bytes([4; 16]),
        partition_number: 0,
    },
    subpartition_index: 0,
};
const OUTPUT: ResultSubpartitionInfo = ResultSubpartitionInfo {
    partition_index: 0,
    subpartition_index: 0,
};
const CREDIT: i32 = 8;
const SEGMENTS: i32 = 64;
const PROCESSED: i32 = 32;
const RECORDS: i32 = 1024;

struct Shuffle {
    env: TcpShuffleEnvironment,
    writer: Box<dyn ResultPartitionWriter>,
    gate: Box<dyn IndexedInputGate>,
}

async fn deploy(attempt: u32) -> Result<Shuffle> {
    // One segment holds one length-prefixed i32. The input reserves CREDIT
    // segments and the producer can occupy all the remaining segments.
    let env = TcpShuffleEnvironment::bind("127.0.0.1:0", SEGMENTS as usize, 8, CREDIT).await?;
    let owner = |vertex| ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::from_bytes([5; 16]),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::from_bytes([vertex; 16]),
            subtask_index: SubtaskIndex(0),
        },
        attempt_number: AttemptNumber(attempt),
    };
    let descriptor = ShuffleDescriptor {
        partition: PartitionDescriptor {
            partition_id: ResultPartitionID {
                partition_id: CHANNEL.partition_id,
                producer_id: owner(6),
            },
            partition_type: ResultPartitionType::PipelinedBounded,
            num_subpartitions: 1,
            max_parallelism: 1,
        },
        producer: env.resource_id(),
        address: Some(env.local_addr()),
    };
    let mut writer = env
        .create_result_partition_writers(owner(6), std::slice::from_ref(&descriptor))?
        .remove(0);
    writer.setup()?;
    let input = InputGateDeploymentDescriptor {
        consumed_result: CHANNEL.partition_id.intermediate_data_set_id,
        consumed_subpartitions: 0..1,
        channels: vec![descriptor],
    };
    // Defer the partition request until any recovered queues have been installed.
    let gate = env.create_input_gates(owner(7), &[input])?.remove(0);
    Ok(Shuffle { env, writer, gate })
}

fn emit(writer: &mut dyn ResultPartitionWriter, id: i32) -> Result<()> {
    writer.emit_record(Bytes::copy_from_slice(&id.to_be_bytes()), 0)
}

fn sequence(buffer: &Buffer) -> i32 {
    assert_eq!(buffer.data_type, DataType::DataBuffer);
    assert!(!buffer.compressed);
    let (length, bytes) = buffer.as_slice().split_at(4);
    assert_eq!(length, 4_i32.to_be_bytes());
    i32::from_be_bytes(bytes.try_into().unwrap())
}

async fn consume(gate: &mut dyn IndexedInputGate, task: &mut WindowTask, count: i32) -> Result<()> {
    for _ in 0..count {
        let Some((channel, BufferOrEvent::Buffer(buffer))) = gate.next().await? else {
            panic!("expected a data frame");
        };
        task.process_input(record(channel, sequence(&buffer)))?;
    }
    Ok(())
}

// Each channel handle contains one encoded FIFO in the checkpoint metadata.
fn channel_handle<I>(info: I, buffers: TcpInflightBuffers) -> Result<ChannelStateHandle<I>> {
    let bytes = buffers.encode()?;
    Ok(ChannelStateHandle {
        subtask_index: SubtaskIndex(0),
        info,
        offsets: vec![0],
        size: bytes.len() as u64,
        delegate: StreamStateHandle::Inline(bytes.into()),
    })
}

fn read_channel<I: std::fmt::Debug + PartialEq>(
    handles: &[ChannelStateHandle<I>],
    expected: I,
) -> Result<TcpInflightBuffers> {
    let [handle] = handles else {
        panic!("expected a single channel snapshot for {expected:?}");
    };
    assert_eq!(handle.subtask_index, SubtaskIndex(0));
    assert_eq!(handle.info, expected);
    assert_eq!(handle.offsets, [0]);
    let StreamStateHandle::Inline(bytes) = &handle.delegate else {
        panic!("missing inline channel snapshot");
    };
    assert_eq!(handle.size, bytes.len() as u64);
    TcpInflightBuffers::decode(bytes)
}

async fn checkpoint_backlog(base: &FsPath) -> Result<()> {
    let store = FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, 1)?;
    let Shuffle {
        env,
        mut writer,
        mut gate,
    } = deploy(0).await?;
    gate.setup()?;
    let checkpoint = barrier(7).as_unaligned();
    let factory = file_factory(&base.join(format!("chk-{}", checkpoint.id)));
    let mut task = window_task(RECORDS.into(), [DEFAULT_INPUT])?;
    task.set_checkpoint_storage(factory.clone());
    task.restore(None)?;
    for id in 0..PROCESSED {
        emit(&mut *writer, id)?;
    }
    consume(&mut *gate, &mut task, PROCESSED).await?;
    assert_eq!(task.operator.num_windows(), 1);
    assert!(task.output.is_empty());

    gate.block_consumption(DEFAULT_INPUT)?;
    let mut next = PROCESSED;
    while next < PROCESSED + SEGMENTS {
        writer.available().await?;
        emit(&mut *writer, next)?;
        next += 1;
    }
    assert_eq!(
        emit(&mut *writer, next).unwrap_err().code,
        ErrorCode::Backpressure
    );
    writer.broadcast_event(NetworkEvent::Barrier(checkpoint), false)?;
    gate.priority_event_available().await?;
    let Some((
        channel,
        BufferOrEvent::Event {
            event: NetworkEvent::Barrier(received),
            priority: true,
        },
    )) = gate.poll_next()?
    else {
        panic!("unaligned barrier did not overtake the blocked data");
    };
    assert_eq!(received, checkpoint);
    assert_eq!(channel, DEFAULT_INPUT);
    assert!(gate.poll_next()?.is_none());

    // The barrier has crossed the socket. All credits are held in the inbox,
    // so neither queue can drain while the task and both FIFOs are frozen.
    gate.checkpoint_started(received)?;
    task.process_input(TaskInput::Barrier(channel, received))?;
    let inflight = env.snapshot_inflight_buffers()?;
    gate.checkpoint_stopped(received.id)?;
    assert_eq!((inflight.inputs.len(), inflight.outputs.len()), (1, 1));
    let boundary = PROCESSED + CREDIT;
    assert!(inflight.inputs[&CHANNEL]
        .iter()
        .map(sequence)
        .eq(PROCESSED..boundary));
    assert!(inflight.outputs[&CHANNEL]
        .iter()
        .map(sequence)
        .eq(boundary..next));

    let mut source = DefaultOperatorStateBackend::default();
    let offset = v1::ListStateDescriptor::new("next", Arc::new(IntSerializer));
    source.get_list_state(&offset)?.add(next)?;
    let producer = OperatorSubtaskState {
        managed_operator_state: vec![snapshot(&mut source, received, factory).await?],
        result_subpartition_state: vec![channel_handle(
            OUTPUT,
            TcpInflightBuffers {
                outputs: inflight.outputs,
                ..Default::default()
            },
        )?],
        ..Default::default()
    };
    let image = task
        .wait_for_checkpoint(received.id)?
        .expect("barrier did not trigger a snapshot");
    let mut consumer = image.subtask_states_by_operator_id[&OP].clone();
    consumer.input_channel_state.push(channel_handle(
        channel,
        TcpInflightBuffers {
            inputs: inflight.inputs,
            ..Default::default()
        },
    )?);
    let states = [
        (SOURCE, [(SubtaskIndex(0), producer)].into()),
        (OP, [(SubtaskIndex(0), consumer)].into()),
    ]
    .into();
    store.add_checkpoint_and_subsume_oldest_one(payload(received, states))?;
    task.process_input(TaskInput::CheckpointComplete(received.id))?;
    task.cancel()?;
    drop(gate);
    env.shutdown().await
}

async fn replay_backlog(base: &FsPath) -> Result<()> {
    let store = FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), base.clone(), JOB, 1)?;
    let saved = store
        .latest_checkpoint()
        .expect("missing completed checkpoint");
    assert_eq!(saved.checkpoint_id, 7);
    let producer = &saved.operator_states[&SOURCE][&SubtaskIndex(0)];
    let consumer = &saved.operator_states[&OP][&SubtaskIndex(0)];
    let mut source = DefaultOperatorStateBackend::new(
        Arc::new(LocalFileSystem),
        producer.managed_operator_state.clone(),
    )?;
    let offset = v1::ListStateDescriptor::new("next", Arc::new(IntSerializer));
    let offsets = source.get_list_state(&offset)?.get()?;
    assert_eq!(offsets, [PROCESSED + SEGMENTS]);
    let mut task = window_task(RECORDS.into(), [DEFAULT_INPUT])?;
    let mut consumer_for_task = consumer.clone();
    consumer_for_task.input_channel_state.clear();
    task.restore(Some(TaskStateSnapshot {
        subtask_states_by_operator_id: [(OP, consumer_for_task)].into(),
        ..Default::default()
    }))?;
    assert_eq!(task.operator.num_windows(), 1);

    let Shuffle {
        env,
        mut writer,
        mut gate,
    } = deploy(1).await?;
    let input = read_channel(&consumer.input_channel_state, DEFAULT_INPUT)?;
    let output = read_channel(&producer.result_subpartition_state, OUTPUT)?;
    assert!(input.outputs.is_empty() && output.inputs.is_empty());
    env.restore_inflight_buffers(&TcpInflightBuffers {
        inputs: input.inputs,
        outputs: output.outputs,
    })?;
    gate.setup()?;
    let produce = async {
        for id in offsets[0]..RECORDS {
            writer.available().await?;
            emit(&mut *writer, id)?;
        }
        writer.finish()
    };
    let receive = async {
        consume(&mut *gate, &mut task, RECORDS - PROCESSED).await?;
        let Some((
            channel,
            BufferOrEvent::Event {
                event: NetworkEvent::EndOfPartition,
                ..
            },
        )) = gate.next().await?
        else {
            panic!("extra data or missing end of partition");
        };
        assert!(gate.is_finished());
        task.process_input(TaskInput::EndOfPartition(channel))
    };
    tokio::try_join!(produce, receive)?;
    task.finish_input()?;
    assert_eq!(
        task.take_output(),
        [
            StreamElement::Record(StreamRecord::with_timestamp(
                (0..RECORDS).collect(),
                (RECORDS - 1).into()
            )),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    task.clean_up()?;
    env.shutdown().await
}

#[tokio::test]
async fn unaligned_checkpoint_replays_both_tcp_queues_and_continues_exactly_once() -> Result<()> {
    let tmp = ProcessClusterHarness::new()?;
    let base = FsPath::new(tmp.temp_dir());
    timeout(Duration::from_secs(4), async {
        checkpoint_backlog(&base).await?;
        // Only the on-disk checkpoint and the logical deployment survive the restart.
        replay_backlog(&base).await
    })
    .await
    .expect("TCP checkpoint or recovery stalled")
}
