//! Disk-backed shuffle, channel-state recovery and spillable heap acceptance tests.
use bytes::Bytes;
use flink_core::{
    state::v1, AttemptNumber, DataType, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID,
    IntSerializer, IntermediateDataSetID, IntermediateResultPartitionID, JobID, JobVertexID,
    KeyGroupRange, KeyGroupRangeAssignment, ListState, MapState, OperatorID, ResultPartitionID,
    Serializer, StreamRecord, SubtaskIndex, TypeSerializer, ValueState,
};
use flink_network::{
    BarrierOptions, BoundedBlockingResultPartition, CheckpointBarrier, DefaultNetworkBufferPool,
    EventSerializer, HsBufferLocation, HsResultPartition, HybridShuffleConfig,
    HybridSpillingStrategy, InputChannelInfo, NetworkBufferPool, NetworkEvent,
    PipelinedResultPartition, ResultPartitionWriter, ResultSubpartitionView,
    StreamElementSerializer,
};
use flink_runtime_control::{
    AcknowledgeCheckpoint, CheckpointAlignment, CheckpointCoordinator, CheckpointCoordinatorConfig,
    CheckpointExecutionPlan, CheckpointMetrics, DefaultCheckpointCoordinator,
    StandaloneCheckpointIDCounter,
};
use flink_state::{
    FsCheckpointStorage, FsCompletedCheckpointStore, HashMapStateBackend, KeyedBackendParameters,
    KeyedStateBackend, KeyedStateHandle, MemoryManager, SnapshotResult, SnapshotStrategy,
    StateBackend, StreamStateHandle,
};
use flink_statebackend_heap_spillable::{
    SpillableKeyedStateBackend, SpillableOptions, SpillableStateBackend,
};
use flink_streaming_runtime::{
    ChannelStateReader, ChannelStateWriterImpl, DefaultKeyedProcessOperator, KeyedProcessFunction,
    OneInputStreamTask, ProcessContext, StreamElement, StreamTask, TaskInput, TimestampedCollector,
};
use rh_common_error::Result;
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    env, fs,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::task::JoinSet;

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> std::io::Result<Self> {
        let path = std::env::temp_dir().join(format!("flink-m9s3-{}", OperatorID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn partition_id() -> ResultPartitionID {
    ResultPartitionID {
        partition_id: IntermediateResultPartitionID {
            intermediate_data_set_id: IntermediateDataSetID::new(),
            partition_number: 0,
        },
        producer_id: ExecutionAttemptID {
            execution_graph_id: ExecutionGraphID::new(),
            execution_vertex_id: ExecutionVertexID {
                job_vertex_id: JobVertexID::new(),
                subtask_index: SubtaskIndex(0),
            },
            attempt_number: AttemptNumber(0),
        },
    }
}

const OUTPUTS: u32 = 4;
const RECORDS: usize = 256;
const FRAME: usize = 128;

fn payload(target: u32, seq: usize) -> Bytes {
    let mut data = vec![seq as u8; FRAME - 4];
    data[..4].copy_from_slice(&target.to_be_bytes());
    data[4..8].copy_from_slice(&(seq as u32).to_be_bytes());
    data.into()
}

fn check_records(
    view: &mut dyn ResultSubpartitionView,
    target: u32,
    range: std::ops::Range<usize>,
) -> Result<()> {
    for seq in range {
        let item = view.next_buffer()?.expect("missing shuffle buffer");
        assert_eq!(item.sequence_number, seq as i32);
        assert_eq!(item.buffer.data_type, DataType::DataBuffer);
        let bytes = item.buffer.as_slice();
        let expected = payload(target, seq);
        assert_eq!(&bytes[..4], &(expected.len() as i32).to_be_bytes());
        assert_eq!(&bytes[4..], expected.as_ref());
    }
    Ok(())
}

fn check_end(view: &mut dyn ResultSubpartitionView) -> Result<()> {
    let end = view.next_buffer()?.expect("missing end of partition");
    assert_eq!(end.sequence_number, RECORDS as i32);
    assert_eq!(
        EventSerializer::from_buffer(&end.buffer)?,
        NetworkEvent::EndOfPartition
    );
    assert_eq!(end.backlog, 0);
    assert!(view.next_buffer()?.is_none());
    Ok(())
}

async fn consume_all(partition: &mut impl ResultPartitionWriter) -> Result<()> {
    let mut readers = JoinSet::new();
    for target in 0..OUTPUTS {
        let mut view = partition.create_subpartition_view(target)?;
        readers.spawn_blocking(move || {
            check_records(&mut *view, target, 0..RECORDS)?;
            check_end(&mut *view)
        });
    }
    while let Some(result) = readers.join_next().await {
        result.unwrap()?;
    }
    Ok(())
}

#[tokio::test]
async fn blocking_concurrent_reconsumption_and_reopen() -> Result<()> {
    let dir = TestDir::new()?;
    let id = partition_id();
    let mut partition = BoundedBlockingResultPartition::new(id, OUTPUTS, FRAME, &dir.0)?;
    partition.setup()?;
    let mut writers = JoinSet::new();
    for target in 0..OUTPUTS {
        let mut writer = partition.clone();
        writers.spawn_blocking(move || {
            (0..RECORDS).try_for_each(|seq| writer.emit_record(payload(target, seq), target))
        });
    }
    while let Some(result) = writers.join_next().await {
        result.unwrap()?;
    }
    assert!(partition.create_view(0).is_err());
    partition.finish()?;
    consume_all(&mut partition).await?;
    consume_all(&mut partition).await?;
    drop(partition);
    let mut recovered = BoundedBlockingResultPartition::open_existing(id, OUTPUTS, &dir.0)?;
    consume_all(&mut recovered).await?;
    eprintln!(
        "blocking: {OUTPUTS} x {RECORDS} records, {} framed bytes per pass, 3 passes",
        OUTPUTS as usize * RECORDS * FRAME
    );
    recovered.try_release()
}

async fn hybrid(strategy: HybridSpillingStrategy) -> Result<()> {
    const BATCH: usize = 4;
    const BUDGET: usize = OUTPUTS as usize * BATCH * FRAME;
    let dir = TestDir::new()?;
    let id = partition_id();
    let config = HybridShuffleConfig {
        memory_budget_bytes: BUDGET,
        buffer_size: FRAME,
        spilling_strategy: strategy,
        data_dir: dir.0.clone(),
        compression: Default::default(),
    };
    let mut partition = HsResultPartition::new(id, OUTPUTS, config.clone())?;
    partition.setup()?;
    // One complete round fits. Slow views lag one round, so their entire
    // next batch must have left the cache before they advance.
    let mut fast = Vec::new();
    let mut slow = Vec::new();
    for target in 0..OUTPUTS {
        fast.push((target, partition.create_view(target)?));
        slow.push((target, partition.create_view(target)?));
    }
    for start in (0..RECORDS).step_by(BATCH) {
        let mut writers = JoinSet::new();
        let mut readers = JoinSet::new();
        for (target, view) in fast.drain(..) {
            let mut writer = partition.clone();
            writers.spawn_blocking(move || {
                for seq in start..start + BATCH {
                    writer.emit_record(payload(target, seq), target)?;
                }
                Ok::<_, rh_common_error::RhError>((target, view))
            });
        }
        // Each fast reader starts as soon as its producer publishes the
        // batch, independently of the other writers.
        while let Some(result) = writers.join_next().await {
            let (target, mut view) = result.unwrap()?;
            assert!(matches!(
                partition.memory_manager().buffer_location(target, start),
                Some(HsBufferLocation::Memory | HsBufferLocation::MemoryAndDisk)
            ));
            readers.spawn_blocking(move || {
                check_records(&mut view, target, start..start + BATCH)?;
                Ok::<_, rh_common_error::RhError>((target, view))
            });
        }
        let mut lagging = JoinSet::new();
        if start == 0 {
            let mirrored = strategy == HybridSpillingStrategy::Full;
            assert_eq!(
                partition.metrics().spilled_buffers,
                if mirrored { (BUDGET / FRAME) as u64 } else { 0 }
            );
        } else {
            for (target, mut view) in slow.drain(..) {
                assert_eq!(
                    partition
                        .memory_manager()
                        .buffer_location(target, start - 1),
                    Some(HsBufferLocation::Disk)
                );
                lagging.spawn_blocking(move || {
                    check_records(&mut view, target, start - BATCH..start)?;
                    Ok::<_, rh_common_error::RhError>((target, view))
                });
            }
        }
        while let Some(result) = readers.join_next().await {
            fast.push(result.unwrap()?);
        }
        while let Some(result) = lagging.join_next().await {
            slow.push(result.unwrap()?);
        }
    }
    let metrics = partition.metrics();
    let peak = partition.memory_manager().peak_memory_used_bytes();
    assert!(peak <= BUDGET);
    assert!(metrics.spilled_buffers > 0 && metrics.spilled_bytes > 0);
    assert_eq!(metrics.memory_hits, OUTPUTS as u64 * RECORDS as u64);
    assert_eq!(
        metrics.disk_reads,
        OUTPUTS as u64 * (RECORDS - BATCH) as u64
    );
    partition.finish()?;
    for (_, mut view) in fast {
        check_end(&mut view)?;
    }
    for (target, mut slow) in slow {
        check_records(&mut slow, target, RECORDS - BATCH..RECORDS)?;
        check_end(&mut slow)?;
    }
    drop(partition);
    let mut recovered = HsResultPartition::open_existing(id, OUTPUTS, config)?;
    consume_all(&mut recovered).await?;
    let reads = recovered.metrics().disk_reads;
    assert_eq!(reads, OUTPUTS as u64 * (RECORDS + 1) as u64);
    assert_eq!(recovered.metrics().memory_hits, 0);
    eprintln!("{strategy:?} before finish: {metrics:?}, peak={peak}, reopened disk reads={reads}");
    recovered.try_release(None)
}

#[tokio::test]
async fn hybrid_full() -> Result<()> {
    hybrid(HybridSpillingStrategy::Full).await
}

#[tokio::test]
async fn hybrid_selective() -> Result<()> {
    hybrid(HybridSpillingStrategy::Selective).await
}

fn storage(dir: &Path) -> Result<FsCheckpointStorage> {
    FsCheckpointStorage::new(Default::default(), dir.to_str().unwrap(), None, 0, 4096)
}

const OP: OperatorID = OperatorID::from_bytes([3; 16]);
const JOB: JobID = JobID::from_bytes([9; 16]);
const OUT: i32 = 512;
const CUT: i32 = 1024;
const TOTAL: i32 = 2048;

struct Sequence;

impl KeyedProcessFunction<i32, i32> for Sequence {
    type State = i32;
    type Output = i32;

    fn process_element(
        &mut self,
        value: i32,
        ctx: &mut ProcessContext<i32, i32>,
        out: &mut TimestampedCollector<i32>,
    ) -> Result<()> {
        assert_eq!(value, ctx.value().copied().unwrap_or_default() + 1);
        ctx.update(value);
        out.collect(value)
    }
}

fn channel(index: u32) -> InputChannelInfo {
    InputChannelInfo {
        gate_index: 0,
        channel_index: index,
    }
}

fn record(n: i32) -> TaskInput<i32> {
    TaskInput::Element(
        channel(n as u32 % 2),
        StreamElement::Record(StreamRecord::new(n)),
    )
}

fn drain(view: &mut dyn ResultSubpartitionView) -> Result<Vec<i32>> {
    let mut bytes = Vec::new();
    while let Some(item) = view.next_buffer()? {
        bytes.extend_from_slice(item.buffer.as_slice());
    }
    let mut input = bytes.as_slice();
    let mut values = Vec::new();
    let codec = StreamElementSerializer::new(IntSerializer);
    while !input.is_empty() {
        let len = IntSerializer.deserialize(&mut input)? as usize;
        let (frame, rest) = input.split_at(len);
        let flink_network::StreamElement::Record(r) = codec.decode(frame)? else {
            panic!("unexpected control element");
        };
        values.push(r.value);
        input = rest;
    }
    Ok(values)
}

async fn worker(root: &Path, role: &str) -> Result<()> {
    let base = root.join("checkpoints");
    let storage = storage(&base)?;
    let store =
        FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(&base), JOB, 1)?;
    let id = partition_id();
    let coordinator = DefaultCheckpointCoordinator::new(
        JOB,
        CheckpointCoordinatorConfig {
            alignment: CheckpointAlignment::Unaligned,
            ..Default::default()
        },
        CheckpointExecutionPlan {
            tasks_to_ack: vec![id.producer_id],
            ..Default::default()
        },
        Arc::new(StandaloneCheckpointIDCounter::new()),
        Arc::new(store),
    )?;
    let op = DefaultKeyedProcessOperator::new(OP, 1, KeyGroupRange::new(0, 0)?, |_| 0, Sequence)?;
    let mut task = OneInputStreamTask::with_channels(op, [channel(0), channel(1)]);
    task.set_channel_state_storage(SubtaskIndex(0), storage.clone());
    task.set_channel_serializers(IntSerializer, IntSerializer);
    let partition = PipelinedResultPartition::new(id, 1, 32)?;
    if role == "crash" {
        let pool = DefaultNetworkBufferPool::new(1, 32)?.create_buffer_pool(1, 1)?;
        task.set_output_partition(partition.with_buffer_pool(pool.clone()))?;
        task.set_channel_state_writer(Arc::new(ChannelStateWriterImpl::from_storage(
            SubtaskIndex(0),
            storage,
        )));
        task.restore(None)?;
        for n in 1..=OUT {
            task.process_input(record(n))?;
        }
        assert_eq!(pool.available_segments(), 0);
        assert!(!task.try_flush_output()?);
        let ack = async {
            assert_eq!(
                coordinator.pending_checkpoint_alignment(1),
                Some(CheckpointAlignment::Unaligned)
            );
            let barrier = CheckpointBarrier {
                id: 1,
                timestamp: 1,
                options: BarrierOptions::Unaligned,
            };
            for n in OUT + 1..=CUT {
                task.enqueue_input(record(n));
            }
            // The first priority barrier overtakes the queued input. Its
            // per-channel persisters must stop independently at each barrier.
            task.enqueue_input(TaskInput::Barrier(channel(0), barrier));
            assert!(task.poll_next_input()?);
            let mut view = task
                .output_partition_mut()
                .unwrap()
                .create_subpartition_view(0)?;
            let first = view.next_buffer()?.unwrap();
            assert_eq!(
                EventSerializer::from_buffer(&first.buffer)?,
                NetworkEvent::Barrier(barrier)
            );
            assert_eq!(task.operator.state_for_key(&0), Some(&OUT));
            assert!(task.wait_for_checkpoint(1)?.is_none());
            for _ in 0..64 {
                assert!(task.poll_next_input()?);
            }
            assert_eq!(task.operator.state_for_key(&0), Some(&(OUT + 64)));
            task.enqueue_input(TaskInput::Barrier(channel(1), barrier));
            assert!(task.poll_next_input()?);
            let subtask_state = task.wait_for_checkpoint(1)?.unwrap().clone();
            assert_eq!(pool.available_segments(), 0);
            assert!(
                coordinator.receive_acknowledge_message(AcknowledgeCheckpoint {
                    job_id: JOB,
                    execution_id: id.producer_id,
                    checkpoint_id: 1,
                    metrics: CheckpointMetrics {
                        unaligned_checkpoint: true,
                        ..Default::default()
                    },
                    subtask_state,
                })?
            );
            Ok::<_, rh_common_error::RhError>(())
        };
        let (completed, ()) = tokio::try_join!(biased; coordinator.trigger_checkpoint(false), ack)?;
        assert_eq!(completed.checkpoint_id, 1);
        task.process_input(TaskInput::CheckpointComplete(1))?;
        while task.poll_next_input()? {}
        for n in CUT + 1..=CUT + 128 {
            task.process_input(record(n))?;
        }
        assert_eq!(task.operator.state_for_key(&0), Some(&(CUT + 128)));
        assert!(!task.try_flush_output()?);
        fs::File::create(root.join("signals/ready"))?;
        return std::future::pending().await;
    }
    assert_eq!(role, "recover");
    let restore = coordinator
        .latest_task_restore(SubtaskIndex(0), [OP])?
        .unwrap();
    assert_eq!(restore.restore_checkpoint_id, 1);
    let snapshot = restore.task_state_snapshot;
    let state = &snapshot.subtask_states_by_operator_id[&OP];
    assert_eq!(state.input_channel_state.len(), 2);
    assert_eq!(state.result_subpartition_state.len(), 1);
    for handle in state
        .input_channel_state
        .iter()
        .map(|h| &h.delegate)
        .chain(state.result_subpartition_state.iter().map(|h| &h.delegate))
    {
        assert!(matches!(handle, StreamStateHandle::File { size, .. } if *size > 0));
    }
    let reader = ChannelStateReader::new(storage).for_checkpoint(1);
    let inputs = reader.read_input_data(&state.input_channel_state)?;
    let outputs = reader.read_output_data(&state.result_subpartition_state)?;
    assert_eq!(inputs.len(), (CUT - OUT) as usize);
    assert!(outputs.len() >= OUT as usize / 2);
    for ((info, buf), n) in inputs.iter().zip(OUT + 1..=CUT) {
        assert_eq!(*info, channel(n as u32 % 2));
        assert_eq!(
            StreamElementSerializer::new(IntSerializer).from_buffer(buf)?,
            flink_network::StreamElement::Record(StreamRecord::new(n))
        );
    }
    task.set_channel_state_reader(reader);
    task.set_output_partition(partition)?;
    task.enqueue_input(record(CUT + 1));
    task.restore(Some(snapshot))?;
    assert_eq!(task.operator.state_for_key(&0), Some(&CUT));
    let output = task.output_partition_mut().unwrap();
    output.flush_all()?;
    let mut view = output.create_subpartition_view(0)?;
    let mut values = drain(&mut *view)?;
    assert_eq!(values, (1..=CUT).collect::<Vec<_>>());
    assert!(task.poll_next_input()?);
    assert!(!task.poll_next_input()?);
    for n in CUT + 2..=TOTAL {
        task.process_input(record(n))?;
    }
    task.output_partition_mut().unwrap().flush_all()?;
    values.extend(drain(&mut *view)?);
    eprintln!(
        "checkpoint 1: input buffers={}, output buffers={}, replayed={CUT}, total={}",
        inputs.len(),
        outputs.len(),
        values.len()
    );
    fs::write(
        root.join("output"),
        values
            .into_iter()
            .flat_map(i32::to_be_bytes)
            .collect::<Vec<_>>(),
    )?;
    task.clean_up()
}

#[cfg(unix)]
#[tokio::test]
async fn unaligned_sigkill_replays_before_live_input() -> Result<()> {
    use std::{
        os::unix::process::ExitStatusExt,
        process::{Child, Command},
    };
    const ROLE: &str = "FLINK_M9S3_TASK_ROLE";
    const ROOT: &str = "FLINK_M9S3_TASK_ROOT";
    if let Ok(role) = env::var(ROLE) {
        return worker(Path::new(&env::var_os(ROOT).unwrap()), &role).await;
    }
    struct Guard(Child);
    impl Drop for Guard {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let dir = TestDir::new()?;
    fs::create_dir(dir.0.join("checkpoints"))?;
    fs::create_dir(dir.0.join("signals"))?;
    fs::File::create(dir.0.join("output"))?;
    let spawn = |role: &str| -> Result<Guard> {
        Ok(Guard(
            Command::new(env::current_exe()?)
                .args([
                    "--exact",
                    "unaligned_sigkill_replays_before_live_input",
                    "--nocapture",
                ])
                .env(ROLE, role)
                .env(ROOT, &dir.0)
                .spawn()?,
        ))
    };
    let mut crash = spawn("crash")?;
    let mut poll = tokio::time::interval(Duration::from_millis(5));
    tokio::time::timeout(Duration::from_secs(20), async {
        while !dir.0.join("signals/ready").exists() {
            assert!(crash.0.try_wait()?.is_none(), "worker exited before ACK");
            poll.tick().await;
        }
        Ok::<_, std::io::Error>(())
    })
    .await
    .expect("checkpoint stalled")?;
    crash.0.kill()?;
    assert_eq!(crash.0.wait()?.signal(), Some(9));
    let mut recovery = spawn("recover")?;
    let status = tokio::time::timeout(Duration::from_secs(20), async {
        while recovery.0.try_wait()?.is_none() {
            poll.tick().await;
        }
        recovery.0.wait()
    })
    .await
    .expect("recovery stalled")?;
    assert_eq!(status.code(), Some(0));
    let expected: Vec<_> = (1..=TOTAL).flat_map(i32::to_be_bytes).collect();
    assert_eq!(fs::read(dir.0.join("output"))?, expected);
    Ok(())
}

const KEYS: i32 = 1024;
const LIMIT: u64 = 1024;

fn int() -> Serializer<i32> {
    Arc::new(IntSerializer)
}

fn params(restore_handles: Vec<Arc<dyn KeyedStateHandle>>) -> Result<KeyedBackendParameters<i32>> {
    Ok(KeyedBackendParameters {
        operator_id: OP,
        key_group_range: KeyGroupRange::new(0, 7)?,
        max_parallelism: 8,
        key_serializer: int(),
        memory_manager: Arc::new(MemoryManager::new(1 << 20)),
        restore_handles,
    })
}

struct States {
    value: Arc<dyn ValueState<i32>>,
    list: Arc<dyn ListState<i32>>,
    map: Arc<dyn MapState<i32, i32>>,
}

impl States {
    fn new(backend: &mut impl KeyedStateBackend<i32>) -> Result<Self> {
        Ok(Self {
            value: backend.get_value_state(0, int(), &v1::ValueStateDescriptor::new("v", int()))?,
            list: backend.get_list_state(0, int(), &v1::ListStateDescriptor::new("l", int()))?,
            map: backend.get_map_state(
                0,
                int(),
                &v1::MapStateDescriptor::new("m", int(), int()),
            )?,
        })
    }

    fn check(&self, key: i32) -> Result<()> {
        assert_eq!(self.value.value()?, Some(key * 17));
        assert_eq!(self.list.get()?, [key, -key, key + 7]);
        assert_eq!(self.map.entries()?, [(1, key + 1), (2, key * 3)]);
        Ok(())
    }
}

fn spilled(backend: &SpillableKeyedStateBackend<i32>, key: i32) -> Result<bool> {
    backend.is_entry_spilled(
        "v",
        KeyGroupRangeAssignment::assign_to_key_group(&key, 8)?,
        &0i32.to_be_bytes(),
        &key.to_be_bytes(),
    )
}

#[tokio::test]
async fn spillable_lru_reload_and_merged_checkpoint_across_backends() -> Result<()> {
    let dir = TestDir::new()?;
    let factory = SpillableStateBackend::new(SpillableOptions {
        memory_budget_bytes: LIMIT,
        spill_dir: Some(dir.0.join("spill")),
        max_segment_size_bytes: 4096,
        ..Default::default()
    });
    let mut backend = factory.create_keyed_state_backend(params(vec![])?)?;
    let states = States::new(&mut backend)?;
    for key in 0..KEYS {
        backend.set_current_key(key)?;
        states.value.update(key * 17)?;
        states.list.update(vec![key, -key, key + 7])?;
        states.map.put_all(vec![(1, key + 1), (2, key * 3)])?;
    }
    let before = backend.stats()?;
    assert!(before.spill_count > 0 && before.segment_count > 0 && before.disk_bytes > 0);
    assert!(before.spilled_bytes > LIMIT * 50);
    assert!(spilled(&backend, 0)? && !spilled(&backend, KEYS - 1)?);
    let private = backend.spill_dir().to_owned();
    assert!(fs::read_dir(&private)?.next().unwrap()?.metadata()?.len() > 0);
    // A seeded permutation of the cold half gives reproducible random reads.
    let mut seed = 19;
    for _ in 0..128 {
        seed = (seed * 109 + 89) % (KEYS / 2);
        assert!(spilled(&backend, seed)?);
        backend.set_current_key(seed)?;
        states.check(seed)?;
        assert!(!spilled(&backend, seed)?);
        assert!(backend.stats()?.hot_bytes <= LIMIT);
    }
    let cut = backend.stats()?;
    assert_eq!(cut.reload_count - before.reload_count, 128 * 3);
    assert!(cut.peak_hot_bytes <= LIMIT && cut.hot_entries > 0 && cut.spilled_entries > 0);
    assert_eq!(cut.hot_entries + cut.spilled_entries, KEYS as usize * 3);
    let storage = storage(&dir.0.join("checkpoints"))?;
    let location = storage
        .create_access()
        .storage_location(1, &FsPath::new(""))?;
    let barrier = CheckpointBarrier {
        id: 1,
        timestamp: 1,
        options: BarrierOptions::Aligned,
    };
    let frozen = backend.sync_prepare_resources(1)?;
    let SnapshotResult::Snapshot {
        job_manager_owned_snapshot: handle,
        ..
    } = backend
        .async_snapshot(frozen, barrier, Arc::new(location))
        .await?
    else {
        panic!("empty checkpoint")
    };
    assert_eq!(backend.stats()?, cut);
    let delegate = &handle.as_key_groups().unwrap().delegate;
    assert!(matches!(delegate, StreamStateHandle::File { .. }));
    let size = storage.read_state_handle(delegate)?.len();
    assert!(size > LIMIT as usize);
    eprintln!("spillable: {cut:?}, snapshot={size}, keys={KEYS}");
    drop(states);
    drop(backend);
    assert!(!private.exists());
    let mut restored = factory.create_keyed_state_backend(params(vec![handle.clone()])?)?;
    let mut heap =
        HashMapStateBackend::default().create_keyed_state_backend(params(vec![handle])?)?;
    let spill_states = States::new(&mut restored)?;
    let heap_states = States::new(&mut heap)?;
    for key in 0..KEYS {
        restored.set_current_key(key)?;
        heap.set_current_key(key)?;
        spill_states.check(key)?;
        heap_states.check(key)?;
    }
    assert!(restored.stats()?.peak_hot_bytes <= LIMIT);
    Ok(())
}
