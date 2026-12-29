//! Exercise the task snapshot, ACK and durable recovery path together.
use super::*;
use crate::{CheckpointAlignment, TaskChannelState};
use flink_core::{
    IntSerializer, IntermediateDataSetID, IntermediateResultPartitionID, KeyGroupRange,
    ResultPartitionID, StreamRecord, TypeSerializer,
};
use flink_network::{
    DefaultNetworkBufferPool, EventSerializer, InputChannelInfo, NetworkBufferPool, NetworkEvent,
    PipelinedResultPartition, ResultPartitionWriter, StreamElementSerializer,
};
use flink_state::{FsCheckpointStorage, FsCompletedCheckpointStore};
use flink_streaming_runtime::{
    DefaultKeyedProcessOperator, KeyedProcessFunction, OneInputStreamTask, ProcessContext,
    StreamElement, StreamTask, TaskInput, TimestampedCollector, DEFAULT_INPUT as A,
};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    fs,
    path::Path,
    process::{Command, Stdio},
};

const B: InputChannelInfo = InputChannelInfo {
    gate_index: 0,
    channel_index: 1,
};

fn unaligned() -> CheckpointCoordinatorConfig {
    CheckpointCoordinatorConfig {
        alignment: CheckpointAlignment::Unaligned,
        ..Default::default()
    }
}

async fn next_unaligned(f: &mut Fixture) -> CheckpointBarrier {
    let rpc = within(f.triggers.recv()).await.unwrap();
    assert_eq!(rpc.barrier.options, BarrierOptions::Unaligned);
    assert_eq!(
        f.coordinator.pending_checkpoint_alignment(rpc.barrier.id),
        Some(CheckpointAlignment::Unaligned)
    );
    rpc.reply.send(Ok(())).unwrap();
    rpc.barrier
}

#[tokio::test(start_paused = true)]
async fn alignment_deadline_promotes_once_without_extending_the_checkpoint_timeout() -> Result<()> {
    let delay = Duration::from_secs(1);
    let mut f = Fixture::new(CheckpointCoordinatorConfig {
        alignment: CheckpointAlignment::AlignedWithTimeout(delay),
        checkpoint_timeout: delay * 3,
        ..Default::default()
    })?;
    let completed = f.complete(None).await?;
    let start = Instant::now();
    let trigger = f.trigger();
    let barrier = f.next_barrier().await;
    let id = barrier.id;
    assert_eq!(
        f.coordinator.pending_checkpoint_alignment(id),
        Some(CheckpointAlignment::Aligned)
    );
    tokio::time::advance(delay).await;
    let mut participants = HashSet::from([SOURCE, LEFT, RIGHT]);
    while !participants.is_empty() {
        let (attempt, checkpoint, _, event) = within(f.notifications.recv()).await.unwrap();
        assert!(participants.remove(&attempt));
        assert_eq!((checkpoint, event), (id, Notification::Promote));
    }
    assert_eq!(
        f.coordinator.pending_checkpoint_alignment(id),
        Some(CheckpointAlignment::Unaligned)
    );
    assert!(!trigger.is_finished());
    assert!(within(trigger)
        .await
        .unwrap()
        .unwrap_err()
        .message
        .contains("timed out"));
    assert_eq!(start.elapsed(), delay * 3);
    f.expect_notifications(&[barrier], Notification::Abort(Some(completed)))
        .await;
    Ok(())
}

#[tokio::test]
async fn savepoints_still_align_when_periodic_checkpoints_are_unaligned() -> Result<()> {
    let mut f = Fixture::new(unaligned())?;
    let c = f.coordinator.clone();
    let periodic = tokio::spawn(async move { c.trigger_checkpoint(true).await });
    let barrier = next_unaligned(&mut f).await;
    f.acknowledge_all(barrier.id)?;
    within(periodic).await.unwrap()?;
    f.expect_notifications(&[barrier], Notification::Confirm(None))
        .await;
    let c = f.coordinator.clone();
    let trigger = tokio::spawn(async move { c.trigger_savepoint(None).await });
    let barrier = f.next_barrier().await;
    assert_eq!(
        f.coordinator.pending_checkpoint_alignment(barrier.id),
        Some(CheckpointAlignment::Aligned)
    );
    f.acknowledge_all(barrier.id)?;
    let saved = within(trigger).await.unwrap()?;
    f.expect_notifications(&[barrier], Notification::Confirm(None))
        .await;
    flink_state::dispose_savepoint(&LocalFileSystem, &FsPath::new(&saved.external_pointer))
}

struct RunningSum;

impl KeyedProcessFunction<i32, i32> for RunningSum {
    type State = i32;
    type Output = i32;

    fn process_element(
        &mut self,
        value: i32,
        ctx: &mut ProcessContext<i32, i32>,
        out: &mut TimestampedCollector<i32>,
    ) -> Result<()> {
        let sum = ctx.value().copied().unwrap_or_default() + value;
        ctx.update(sum);
        out.collect(sum)
    }
}

type Task = OneInputStreamTask<i32, DefaultKeyedProcessOperator<i32, i32, RunningSum>>;

fn task(storage: &FsCheckpointStorage, attempt: ExecutionAttemptID) -> Result<Task> {
    let operator = DefaultKeyedProcessOperator::new(
        OPERATOR,
        1,
        KeyGroupRange::new(0, 0)?,
        |_| 0,
        RunningSum,
    )?;
    let mut task = OneInputStreamTask::with_channels(operator, [A, B]);
    task.set_channel_state_storage(attempt.execution_vertex_id.subtask_index, storage.clone());
    task.set_channel_serializers(IntSerializer, IntSerializer);
    Ok(task)
}

fn record(channel: InputChannelInfo, value: i32) -> TaskInput<i32> {
    TaskInput::Element(channel, StreamElement::Record(StreamRecord::new(value)))
}

#[tokio::test]
async fn task_timeout_acks_merge_both_directions_by_subtask_once() -> Result<()> {
    let mut f = Fixture::new(Default::default())?;
    let storage = FsCheckpointStorage::new(Default::default(), "mem://job/cuts", None, 0, 128)?;
    let trigger = f.trigger();
    let barrier = f.next_barrier().await;
    let id = barrier.id;
    let c = &f.coordinator;
    assert_eq!(
        c.pending_checkpoint_alignment(id),
        Some(CheckpointAlignment::Aligned)
    );
    for attempt in [RIGHT, LEFT] {
        let mut task = task(&storage, attempt)?;
        task.restore(None)?;
        task.process_input(record(A, 1))?;
        task.set_alignment_timeout(Some(Duration::ZERO));
        task.process_input(TaskInput::Barrier(A, barrier))?;
        task.process_input(record(B, 2))?;
        task.process_input(TaskInput::Barrier(B, barrier))?;
        let mut message = ack(id, attempt);
        message.subtask_state = task.wait_for_checkpoint(id)?.unwrap().clone();
        assert!(c.receive_acknowledge_message(message)?);
        assert!(!c.receive_acknowledge_message(ack(id, attempt))?);
        assert_eq!(
            c.pending_checkpoint_alignment(id),
            Some(CheckpointAlignment::Unaligned)
        );
        assert!(c
            .latest_task_restore(SubtaskIndex(0), [OPERATOR])?
            .is_none());
    }
    assert!(c.receive_acknowledge_message(ack(id, SOURCE))?);
    within(trigger).await.unwrap()?;
    assert_eq!(c.pending_checkpoint_alignment(id), None);
    for index in [SubtaskIndex(0), SubtaskIndex(1)] {
        let restore = c.latest_task_restore(index, [OPERATOR])?.unwrap();
        assert_eq!(restore.restore_checkpoint_id, id);
        let state = restore.task_state_snapshot;
        let inputs: Vec<_> = state
            .input_channel_states()
            .map(|h| (h.subtask_index, h.info))
            .collect();
        let outputs: Vec<_> = state
            .result_subpartition_states()
            .map(|h| h.subtask_index)
            .collect();
        assert_eq!(inputs, [(index, B)]);
        assert_eq!(outputs, [index]);
    }
    assert!(c.latest_task_restore(SubtaskIndex(2), [OPERATOR]).is_err());
    f.expect_notifications(&[barrier], Notification::Confirm(None))
        .await;
    Ok(())
}

fn open(dir: &Path) -> Result<(Fixture, FsCheckpointStorage)> {
    let store =
        FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(dir), JOB, 1)?;
    let storage =
        FsCheckpointStorage::new(Default::default(), dir.to_str().unwrap(), None, 0, 128)?;
    Ok((Fixture::with_store(unaligned(), Arc::new(store))?, storage))
}

#[tokio::test]
async fn decline_discards_unpublished_channel_files_and_rejects_late_acks() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("flink-decline-{}", JobID::new()));
    let (mut f, storage) = open(&dir)?;
    let trigger = f.trigger();
    let barrier = next_unaligned(&mut f).await;
    let id = barrier.id;
    let mut task = task(&storage, SOURCE)?;
    task.restore(None)?;
    task.process_input(record(A, 1))?;
    task.enqueue_input(record(B, 2));
    assert!(task.trigger_checkpoint_async(barrier).await?);
    let mut message = ack(id, SOURCE);
    message.subtask_state = task.wait_for_checkpoint(id)?.unwrap().clone();
    let input = message
        .subtask_state
        .input_channel_states()
        .next()
        .unwrap()
        .delegate
        .clone();
    assert!(storage.read_state_handle(&input).is_ok());
    assert!(f.coordinator.receive_acknowledge_message(message)?);
    f.coordinator.receive_decline_message(
        id,
        RIGHT,
        RhError::new(ErrorCode::Checkpoint, "declined"),
    )?;
    assert!(within(trigger).await.unwrap().is_err());
    assert!(!f.coordinator.receive_acknowledge_message(ack(id, RIGHT))?);
    assert!(storage.read_state_handle(&input).is_err());
    assert!(!dir.join(format!("chk-{id}")).exists());
    assert!(f.retained_ids().is_empty());
    f.expect_notifications(&[barrier], Notification::Abort(None))
        .await;
    fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn cancellation_and_subsumption_clean_partial_cuts_without_job_listeners() -> Result<()> {
    let dir = std::env::temp_dir().join(format!("flink-partial-{}", JobID::new()));
    let store =
        FsCompletedCheckpointStore::new(Arc::new(LocalFileSystem), FsPath::new(&dir), JOB, 1)?;
    let mut f = Fixture::with_store(
        CheckpointCoordinatorConfig {
            max_concurrent_checkpoints: 2,
            ..unaligned()
        },
        Arc::new(store),
    )?;
    for cancel in [true, false] {
        let pending = f.trigger();
        let barrier = next_unaligned(&mut f).await;
        let partial = dir.join(format!("chk-{}", barrier.id));
        fs::create_dir(&partial)?;
        fs::write(partial.join("in-flight"), b"partial")?;
        if cancel {
            pending.abort();
            assert!(within(pending).await.unwrap_err().is_cancelled());
            f.expect_notifications(&[barrier], Notification::Abort(None))
                .await;
        } else {
            let later = f.trigger();
            let next = next_unaligned(&mut f).await;
            f.acknowledge_all(next.id)?;
            within(later).await.unwrap()?;
            assert!(within(pending)
                .await
                .unwrap()
                .unwrap_err()
                .message
                .contains("subsumed"));
            assert_eq!(f.retained_ids(), [next.id]);
            let mut expected = HashSet::new();
            for task in [LEFT, RIGHT] {
                expected.insert((task, barrier.id, Notification::Abort(Some(next.id))));
                expected.insert((task, next.id, Notification::Confirm(None)));
            }
            while !expected.is_empty() {
                let (task, id, _, event) = within(f.notifications.recv()).await.unwrap();
                assert!(expected.remove(&(task, id, event)));
            }
        }
        assert!(!partial.exists());
        assert!(!f
            .coordinator
            .receive_acknowledge_message(ack(barrier.id, LEFT))?);
    }
    fs::remove_dir_all(dir)?;
    Ok(())
}

fn partition() -> Result<PipelinedResultPartition> {
    PipelinedResultPartition::new(
        ResultPartitionID {
            partition_id: IntermediateResultPartitionID {
                intermediate_data_set_id: IntermediateDataSetID::new(),
                partition_number: 0,
            },
            producer_id: LEFT,
        },
        1,
        32,
    )
}

async fn checkpoint_under_backpressure(dir: &Path) -> Result<()> {
    let (mut f, storage) = open(dir)?;
    let mut task = task(&storage, LEFT)?;
    let pool = DefaultNetworkBufferPool::new(1, 32)?.create_buffer_pool(1, 1)?;
    task.set_output_partition(partition()?.with_buffer_pool(pool.clone()))?;
    task.restore(None)?;
    for n in 1..=128 {
        task.process_input(record(A, n))?;
    }
    assert_eq!(pool.available_segments(), 0);
    assert!(!task.try_flush_output()?);
    let trigger = f.trigger();
    let barrier = next_unaligned(&mut f).await;
    for n in 129..=192 {
        task.enqueue_input(record(if n % 2 == 0 { A } else { B }, n));
    }
    task.enqueue_input(TaskInput::Barrier(A, barrier));
    // A's priority barrier overtakes queued records and seals the partial
    // output frame with no free segment and no barrier yet on B.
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
    assert!(task.wait_for_checkpoint(barrier.id)?.is_none());
    assert_eq!(task.operator.state_for_key(&0), Some(&(128 * 129 / 2)));

    for n in 193..=224 {
        task.enqueue_input(record(B, n));
    }
    // Process some of the copied prefix and a newly arriving buffer. The
    // remaining B prefix is overtaken by its barrier. A's next record is live.
    for _ in 0..65 {
        assert!(task.poll_next_input()?);
    }
    task.enqueue_input(record(A, 225));
    task.enqueue_input(TaskInput::Barrier(B, barrier));
    assert!(task.poll_next_input()?);
    let mut message = ack(barrier.id, LEFT);
    message.subtask_state = task.wait_for_checkpoint(barrier.id)?.unwrap().clone();
    assert_eq!(pool.available_segments(), 0);
    assert!(f.coordinator.receive_acknowledge_message(message)?);
    for attempt in [SOURCE, RIGHT] {
        assert!(f
            .coordinator
            .receive_acknowledge_message(ack(barrier.id, attempt))?);
    }
    within(trigger).await.unwrap()?;
    // Remain alive with the task, writer and network queues still in memory.
    fs::File::create(dir.join("committed"))?;
    std::future::pending().await
}

#[tokio::test]
async fn full_output_pool_checkpoint_survives_process_kill_and_replays_before_live_data(
) -> Result<()> {
    const CHILD_DIR: &str = "FLINK_TEST_UNALIGNED_CHILD_DIR";
    if let Some(dir) = std::env::var_os(CHILD_DIR) {
        return checkpoint_under_backpressure(Path::new(&dir)).await;
    }

    let dir = std::env::temp_dir().join(format!("flink-crash-{}", JobID::new()));
    let mut child = Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            std::thread::current().name().unwrap(),
            "--nocapture",
        ])
        .env(CHILD_DIR, &dir)
        .stdout(Stdio::null())
        .spawn()?;
    let deadline = Instant::now() + Duration::from_secs(10);
    while !dir.join("committed").exists() {
        if let Some(status) = child.try_wait()? {
            panic!("checkpoint process exited before publication: {status}");
        }
        if Instant::now() >= deadline {
            child.kill()?;
            child.wait()?;
            panic!("checkpoint stalled with a full output pool");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    child.kill()?;
    assert!(!child.wait()?.success());

    let (f, storage) = open(&dir)?;
    let restored = f
        .coordinator
        .latest_task_restore(SubtaskIndex(0), [OPERATOR])?
        .unwrap();
    assert_eq!(f.counter.get(), restored.restore_checkpoint_id + 1);
    let state = restored.task_state_snapshot;
    assert_eq!(state.input_channel_states().count(), 2);
    assert_eq!(state.result_subpartition_states().count(), 1);
    for delegate in state
        .input_channel_states()
        .map(|h| &h.delegate)
        .chain(state.result_subpartition_states().map(|h| &h.delegate))
    {
        assert!(matches!(delegate, StreamStateHandle::File { .. }));
        assert!(!storage.read_state_handle(delegate)?.is_empty());
    }
    let mut task = task(&storage, LEFT)?;
    task.set_output_partition(partition()?)?;
    for n in 225..=256 {
        task.enqueue_input(record(A, n));
    }
    task.restore(Some(state))?;
    assert_eq!(task.operator.state_for_key(&0), Some(&(224 * 225 / 2)));
    while task.poll_next_input()? {}
    let output = task.output_partition_mut().unwrap();
    output.flush_all()?;
    let mut view = output.create_subpartition_view(0)?;
    let mut bytes = Vec::new();
    while let Some(item) = view.next_buffer()? {
        bytes.extend_from_slice(item.buffer.as_slice());
    }
    let mut data = bytes.as_slice();
    let codec = StreamElementSerializer::new(IntSerializer);
    for n in 1..=256 {
        let len = IntSerializer.deserialize(&mut data)? as usize;
        let (frame, tail) = data.split_at(len);
        assert_eq!(
            codec.decode(frame)?,
            flink_network::StreamElement::Record(StreamRecord::new(n * (n + 1) / 2))
        );
        data = tail;
    }
    assert!(data.is_empty());
    fs::remove_dir_all(dir)?;
    Ok(())
}
