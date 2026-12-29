use crate::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointCoordinatorConfig,
    CheckpointExecutionPlan, CheckpointIDCounter, CompletedCheckpoint, CompletedCheckpointStore,
    DefaultCheckpointCoordinator, JobMasterId, JobStatus, ResourceManagerId,
    StandaloneCheckpointIDCounter, StandaloneCompletedCheckpointStore, StopMode,
    TaskDeploymentDescriptor, TaskExecutorGateway, INITIAL_CHECKPOINT_ID,
};
use async_trait::async_trait;
use flink_core::{
    AllocationID, AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, JobID,
    JobVertexID, OperatorID, SubtaskIndex,
};
use flink_network::{BarrierOptions, CheckpointBarrier, ShuffleDescriptor};
use flink_rpc::RpcGateway;
use flink_state::{OperatorStateHandle, OperatorSubtaskState, StreamStateHandle};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::HashSet, future::Future, sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{timeout, Instant},
};

const JOB: JobID = JobID::from_bytes([1; 16]);
const OPERATOR: OperatorID = OperatorID::from_bytes([2; 16]);
const SOURCE: ExecutionAttemptID = attempt(1, 0);
const LEFT: ExecutionAttemptID = attempt(2, 0);
const RIGHT: ExecutionAttemptID = attempt(2, 1);

const fn attempt(vertex: u8, index: u32) -> ExecutionAttemptID {
    ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::from_bytes([3; 16]),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::from_bytes([vertex; 16]),
            subtask_index: SubtaskIndex(index),
        },
        attempt_number: AttemptNumber(0),
    }
}

fn ack(checkpoint_id: u64, execution_id: ExecutionAttemptID) -> AcknowledgeCheckpoint {
    AcknowledgeCheckpoint {
        job_id: JOB,
        execution_id,
        checkpoint_id,
        metrics: Default::default(),
        subtask_state: Default::default(),
    }
}

fn state_ack(id: u64, task: ExecutionAttemptID, data: &'static str) -> AcknowledgeCheckpoint {
    let mut message = ack(id, task);
    message.subtask_state.subtask_states_by_operator_id.insert(
        OPERATOR,
        OperatorSubtaskState {
            managed_operator_state: vec![OperatorStateHandle {
                state_name_to_partition_offsets: Default::default(),
                delegate: StreamStateHandle::Inline(data.into()),
            }],
            ..Default::default()
        },
    );
    message
}

struct Trigger {
    attempt: ExecutionAttemptID,
    barrier: CheckpointBarrier,
    reply: oneshot::Sender<Result<()>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Notification {
    Promote,
    Confirm(Option<u64>),
    Abort(Option<u64>),
    Stop(StopMode),
}

type Delivery = (ExecutionAttemptID, u64, i64, Notification);

struct RecordingGateway {
    triggers: mpsc::UnboundedSender<Trigger>,
    notifications: mpsc::UnboundedSender<Delivery>,
}

impl RpcGateway for RecordingGateway {
    fn address(&self) -> &str {
        "test://executor"
    }

    fn hostname(&self) -> &str {
        "localhost"
    }
}

#[async_trait]
impl TaskExecutorGateway for RecordingGateway {
    async fn request_slot(
        &self,
        _: u32,
        _: JobID,
        _: AllocationID,
        _: ResourceManagerId,
        _: Duration,
    ) -> Result<()> {
        unreachable!()
    }

    async fn submit_task(
        &self,
        _: TaskDeploymentDescriptor,
        _: JobMasterId,
        _: Duration,
    ) -> Result<()> {
        unreachable!()
    }

    async fn cancel_task(&self, _: ExecutionAttemptID, _: Duration) -> Result<()> {
        unreachable!()
    }

    async fn stop_task(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        mode: StopMode,
        _: Duration,
    ) -> Result<()> {
        self.notifications
            .send((attempt, id, 0, Notification::Stop(mode)))
            .unwrap();
        Ok(())
    }

    async fn update_partitions(
        &self,
        _: ExecutionAttemptID,
        _: Vec<ShuffleDescriptor>,
    ) -> Result<()> {
        unreachable!()
    }

    async fn trigger_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
    ) -> Result<()> {
        let (reply, result) = oneshot::channel();
        self.triggers
            .send(Trigger {
                attempt,
                barrier,
                reply,
            })
            .unwrap();
        result.await.unwrap()
    }

    async fn aligned_checkpoint_timeout(&self, attempt: ExecutionAttemptID, id: u64) -> Result<()> {
        self.notifications
            .send((attempt, id, 0, Notification::Promote))
            .unwrap();
        Ok(())
    }

    async fn confirm_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        timestamp: i64,
        last_subsumed: Option<u64>,
    ) -> Result<()> {
        self.notifications
            .send((attempt, id, timestamp, Notification::Confirm(last_subsumed)))
            .unwrap();
        Ok(())
    }

    async fn abort_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        latest_completed: Option<u64>,
        timestamp: i64,
    ) -> Result<()> {
        self.notifications
            .send((
                attempt,
                id,
                timestamp,
                Notification::Abort(latest_completed),
            ))
            .unwrap();
        Ok(())
    }
}

// Bound waits even if a regression drops a notification or leaves a trigger pending.
async fn within<T>(future: impl Future<Output = T>) -> T {
    timeout(Duration::from_secs(5), future)
        .await
        .expect("checkpoint operation stalled")
}

struct Fixture {
    coordinator: Arc<DefaultCheckpointCoordinator>,
    counter: Arc<StandaloneCheckpointIDCounter>,
    store: Arc<dyn CompletedCheckpointStore>,
    triggers: mpsc::UnboundedReceiver<Trigger>,
    notifications: mpsc::UnboundedReceiver<Delivery>,
}

impl Fixture {
    fn new(config: CheckpointCoordinatorConfig) -> Result<Self> {
        Self::with_store(
            config,
            Arc::new(StandaloneCompletedCheckpointStore::new(2)?),
        )
    }

    fn with_store(
        config: CheckpointCoordinatorConfig,
        store: Arc<dyn CompletedCheckpointStore>,
    ) -> Result<Self> {
        let (trigger_tx, triggers) = mpsc::unbounded_channel();
        let (notification_tx, notifications) = mpsc::unbounded_channel();
        let gateway: Arc<dyn TaskExecutorGateway> = Arc::new(RecordingGateway {
            triggers: trigger_tx,
            notifications: notification_tx,
        });
        let plan = CheckpointExecutionPlan {
            tasks_to_trigger: vec![SOURCE],
            tasks_to_ack: vec![SOURCE, LEFT, RIGHT],
            tasks_to_commit_to: vec![LEFT, RIGHT],
            gateways: [SOURCE, LEFT, RIGHT]
                .map(|task| (task, gateway.clone()))
                .into(),
        };
        let counter = Arc::new(StandaloneCheckpointIDCounter::new());
        let coordinator = Arc::new(DefaultCheckpointCoordinator::new(
            JOB,
            config,
            plan,
            counter.clone(),
            store.clone(),
        )?);
        Ok(Self {
            coordinator,
            counter,
            store,
            triggers,
            notifications,
        })
    }

    fn trigger(&self) -> JoinHandle<Result<Arc<CompletedCheckpoint>>> {
        let coordinator = self.coordinator.clone();
        tokio::spawn(async move { coordinator.trigger_checkpoint(false).await })
    }

    async fn next_barrier(&mut self) -> CheckpointBarrier {
        let rpc = within(self.triggers.recv()).await.unwrap();
        assert_eq!(rpc.attempt, SOURCE);
        assert_eq!(rpc.barrier.options, BarrierOptions::Aligned);
        rpc.reply.send(Ok(())).unwrap();
        rpc.barrier
    }

    fn acknowledge_all(&self, id: u64) -> Result<()> {
        for attempt in [SOURCE, LEFT, RIGHT] {
            assert!(self
                .coordinator
                .receive_acknowledge_message(ack(id, attempt))?);
        }
        Ok(())
    }

    async fn expect_notifications(&mut self, barriers: &[CheckpointBarrier], event: Notification) {
        // Both the order of concurrent aborts and the order of recipients are unspecified.
        let mut expected = HashSet::new();
        for barrier in barriers {
            for task in [LEFT, RIGHT] {
                expected.insert((task, barrier.id, barrier.timestamp, event));
            }
        }
        while !expected.is_empty() {
            let actual = within(self.notifications.recv()).await.unwrap();
            assert!(
                expected.remove(&actual),
                "unexpected notification {actual:?}"
            );
        }
        assert!(self.notifications.is_empty());
    }

    async fn complete(&mut self, last_subsumed: Option<u64>) -> Result<u64> {
        let trigger = self.trigger();
        let barrier = self.next_barrier().await;
        self.acknowledge_all(barrier.id)?;
        let completed = within(trigger).await.unwrap()?;
        assert_eq!(completed.checkpoint_id, barrier.id);
        self.expect_notifications(&[barrier], Notification::Confirm(last_subsumed))
            .await;
        Ok(barrier.id)
    }

    fn retained_ids(&self) -> Vec<u64> {
        self.store
            .all_checkpoints()
            .iter()
            .map(|c| c.checkpoint_id)
            .collect()
    }
}

#[tokio::test]
async fn out_of_order_acks_preserve_state_and_confirm_subsumption() -> Result<()> {
    let mut fixture = Fixture::new(Default::default())?;
    let trigger = fixture.trigger();
    let barrier = fixture.next_barrier().await;
    let id = barrier.id;
    let receive = |message| fixture.coordinator.receive_acknowledge_message(message);

    assert!(receive(state_ack(id, RIGHT, "right"))?);
    assert!(!receive(state_ack(id, RIGHT, "duplicate"))?);
    assert!(!receive(ack(id, attempt(3, 0)))?);
    let mut foreign = ack(id, SOURCE);
    foreign.job_id = JobID::from_bytes([4; 16]);
    assert_eq!(receive(foreign).unwrap_err().code(), ErrorCode::Checkpoint);
    assert!(receive(state_ack(id, LEFT, "left"))?);
    tokio::task::yield_now().await;
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 1);
    assert!(fixture.retained_ids().is_empty());

    assert!(receive(ack(id, SOURCE))?);
    let completed = within(trigger).await.unwrap()?;
    assert_eq!(completed.job_id, JOB);
    assert_eq!(completed.checkpoint_id, id);
    assert_eq!(completed.timestamp, barrier.timestamp);
    let states = &completed.operator_states[&OPERATOR];
    assert_eq!(states.len(), 2);
    for (index, expected) in [(0, "left"), (1, "right")] {
        let handle = &states[&SubtaskIndex(index)].managed_operator_state[0].delegate;
        assert!(matches!(handle, StreamStateHandle::Inline(data) if data == expected));
    }
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);
    assert!(!receive(ack(id, SOURCE))?);
    fixture
        .expect_notifications(&[barrier], Notification::Confirm(None))
        .await;

    let second = fixture.complete(None).await?;
    assert_eq!(fixture.retained_ids(), [id, second]);
    let third = fixture.complete(Some(id)).await?;
    assert_eq!(fixture.retained_ids(), [second, third]);
    let latest = fixture.coordinator.latest_completed_checkpoint().unwrap();
    assert_eq!(latest.checkpoint_id, third);
    assert_eq!(fixture.coordinator.failed_checkpoint_count(), 0);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timeout_aborts_with_the_latest_completed_checkpoint() -> Result<()> {
    let checkpoint_timeout = Duration::from_secs(1);
    let mut fixture = Fixture::new(CheckpointCoordinatorConfig {
        checkpoint_timeout,
        ..Default::default()
    })?;
    let latest = fixture.complete(None).await?;
    let start = Instant::now();
    let trigger = fixture.trigger();
    let barrier = fixture.next_barrier().await;
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 1);

    let error = within(trigger).await.unwrap().unwrap_err();
    assert!(start.elapsed() >= checkpoint_timeout);
    // The coordinator uses Checkpoint because ErrorCode has no Timeout variant.
    assert_eq!(error.code(), ErrorCode::Checkpoint);
    assert!(error.message.contains("timed out"));
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);
    assert_eq!(fixture.coordinator.failed_checkpoint_count(), 1);
    assert_eq!(fixture.retained_ids(), [latest]);
    fixture
        .expect_notifications(&[barrier], Notification::Abort(Some(latest)))
        .await;
    Ok(())
}

#[tokio::test]
async fn decline_aborts_the_checkpoint_and_propagates_the_cause() -> Result<()> {
    let mut fixture = Fixture::new(Default::default())?;
    let trigger = fixture.trigger();
    let barrier = fixture.next_barrier().await;
    let coordinator = &fixture.coordinator;
    assert!(coordinator.receive_acknowledge_message(ack(barrier.id, SOURCE))?);
    coordinator.receive_decline_message(
        barrier.id,
        LEFT,
        RhError::new(ErrorCode::State, "snapshot failed"),
    )?;

    let error = within(trigger).await.unwrap().unwrap_err();
    assert_eq!(error.code(), ErrorCode::State);
    assert_eq!(error.message, "snapshot failed");
    assert_eq!(coordinator.pending_checkpoint_count(), 0);
    assert_eq!(coordinator.failed_checkpoint_count(), 1);
    assert!(!coordinator.receive_acknowledge_message(ack(barrier.id, RIGHT))?);
    assert!(fixture.retained_ids().is_empty());
    fixture
        .expect_notifications(&[barrier], Notification::Abort(None))
        .await;
    Ok(())
}

#[tokio::test]
async fn abort_pending_checkpoints_fails_all_concurrent_triggers() -> Result<()> {
    let mut fixture = Fixture::new(CheckpointCoordinatorConfig {
        max_concurrent_checkpoints: 2,
        ..Default::default()
    })?;
    let triggers = [fixture.trigger(), fixture.trigger()];
    let barriers = [fixture.next_barrier().await, fixture.next_barrier().await];
    assert_ne!(barriers[0].id, barriers[1].id);
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 2);

    fixture
        .coordinator
        .abort_pending_checkpoints(RhError::new(ErrorCode::Cancelled, "job canceled"));
    for trigger in triggers {
        let error = within(trigger).await.unwrap().unwrap_err();
        assert_eq!(error.code(), ErrorCode::Cancelled);
        assert_eq!(error.message, "job canceled");
    }
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);
    assert_eq!(fixture.coordinator.failed_checkpoint_count(), 2);
    assert!(fixture.retained_ids().is_empty());
    fixture
        .expect_notifications(&barriers, Notification::Abort(None))
        .await;
    Ok(())
}

#[tokio::test]
async fn concurrency_limit_and_trigger_failure_preserve_monotonic_ids() -> Result<()> {
    let mut fixture = Fixture::new(CheckpointCoordinatorConfig {
        max_concurrent_checkpoints: 1,
        ..Default::default()
    })?;
    assert_eq!(fixture.counter.get(), INITIAL_CHECKPOINT_ID);
    let trigger = fixture.trigger();
    let rpc = within(fixture.triggers.recv()).await.unwrap();
    assert_eq!(rpc.attempt, SOURCE);
    assert_eq!(rpc.barrier.id, INITIAL_CHECKPOINT_ID);
    let next = rpc.barrier.id + 1;
    let rejected = within(fixture.coordinator.trigger_checkpoint(false))
        .await
        .unwrap_err();
    assert_eq!(rejected.code(), ErrorCode::Checkpoint);
    assert!(fixture.triggers.is_empty());
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 1);
    assert_eq!(fixture.coordinator.failed_checkpoint_count(), 0);
    assert!(fixture.counter.set_count(rpc.barrier.id).is_err());
    assert_eq!(fixture.counter.get(), next);

    // Even a fully acknowledged checkpoint must wait for the trigger RPC.
    fixture.acknowledge_all(rpc.barrier.id)?;
    assert!(fixture.retained_ids().is_empty());
    rpc.reply
        .send(Err(RhError::new(ErrorCode::Rpc, "trigger failed")))
        .unwrap();
    let error = within(trigger).await.unwrap().unwrap_err();
    assert_eq!(error.code(), ErrorCode::Rpc);
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);
    assert_eq!(fixture.coordinator.failed_checkpoint_count(), 1);
    assert!(fixture.retained_ids().is_empty());
    fixture
        .expect_notifications(&[rpc.barrier], Notification::Abort(None))
        .await;

    assert_eq!(fixture.complete(None).await?, next);
    assert_eq!(fixture.counter.get(), next + 1);
    assert_eq!(fixture.retained_ids(), [next]);
    fixture.counter.set_count(100)?;
    assert_eq!(fixture.counter.get_and_increment()?, 100);
    assert_eq!(fixture.counter.get(), 101);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn periodic_scheduler_stops_restarts_and_shuts_down_cleanly() -> Result<()> {
    let interval = Duration::from_secs(1);
    let mut fixture = Fixture::new(CheckpointCoordinatorConfig {
        checkpoint_interval: interval,
        ..Default::default()
    })?;
    let start = Instant::now();
    fixture.coordinator.start_checkpoint_scheduler()?;
    let first = fixture.next_barrier().await;
    assert!(start.elapsed() >= interval);
    fixture.acknowledge_all(first.id)?;
    fixture
        .expect_notifications(&[first], Notification::Confirm(None))
        .await;
    let second = fixture.next_barrier().await;
    assert!(start.elapsed() >= interval * 2);
    fixture.coordinator.stop_checkpoint_scheduler();
    fixture.acknowledge_all(second.id)?;
    fixture
        .expect_notifications(&[second], Notification::Confirm(None))
        .await;
    assert_eq!(fixture.retained_ids(), [first.id, second.id]);
    assert!(timeout(interval * 3, fixture.triggers.recv())
        .await
        .is_err());
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);

    fixture.coordinator.start_checkpoint_scheduler()?;
    let pending = fixture.next_barrier().await;
    fixture.coordinator.shutdown(JobStatus::Canceled).await?;
    fixture
        .expect_notifications(&[pending], Notification::Abort(Some(second.id)))
        .await;
    assert_eq!(fixture.coordinator.pending_checkpoint_count(), 0);
    assert!(fixture.retained_ids().is_empty());
    assert!(fixture.coordinator.start_checkpoint_scheduler().is_err());
    assert!(within(fixture.coordinator.trigger_checkpoint(false))
        .await
        .is_err());
    Ok(())
}

#[tokio::test]
async fn savepoint_uses_acknowledged_state_without_subsuming_checkpoints() -> Result<()> {
    use flink_state::{dispose_savepoint, load_savepoint};
    use rh_common_fs::{FsPath, LocalFileSystem};

    let mut fixture = Fixture::new(Default::default())?;
    let first = fixture.complete(None).await?;
    let second = fixture.complete(None).await?;
    let coordinator = fixture.coordinator.clone();
    let trigger = tokio::spawn(async move { coordinator.trigger_savepoint(None).await });
    let barrier = fixture.next_barrier().await;
    fixture
        .coordinator
        .receive_acknowledge_message(state_ack(barrier.id, LEFT, "left"))?;
    fixture
        .coordinator
        .receive_acknowledge_message(ack(barrier.id, SOURCE))?;
    assert!(!trigger.is_finished());
    fixture
        .coordinator
        .receive_acknowledge_message(state_ack(barrier.id, RIGHT, "right"))?;
    let saved = within(trigger).await.unwrap()?;
    assert_eq!(saved.checkpoint_id, barrier.id);
    fixture
        .expect_notifications(&[barrier], Notification::Confirm(None))
        .await;
    assert_eq!(fixture.retained_ids(), [first, second]);
    assert_eq!(
        fixture
            .coordinator
            .latest_completed_checkpoint()
            .unwrap()
            .checkpoint_id,
        second
    );
    assert_eq!(
        fixture
            .coordinator
            .latest_savepoint()
            .unwrap()
            .checkpoint_id,
        barrier.id
    );
    fixture.complete(Some(first)).await?;
    fixture.complete(Some(second)).await?;
    fixture.coordinator.shutdown(JobStatus::Finished).await?;

    let location = FsPath::new(&saved.external_pointer);
    let loaded = load_savepoint(&LocalFileSystem, &location)?;
    assert_eq!(loaded.checkpoint_id, barrier.id);
    for (index, expected) in [(0, "left"), (1, "right")] {
        let state = &loaded.operator_states[&OPERATOR][&SubtaskIndex(index)];
        assert!(
            matches!(&state.managed_operator_state[0].delegate, StreamStateHandle::Inline(bytes) if bytes == expected)
        );
    }
    dispose_savepoint(&LocalFileSystem, &location)
}

#[tokio::test(start_paused = true)]
async fn synchronous_savepoint_timeout_aborts_sources_and_allows_retry() -> Result<()> {
    let mut fixture = Fixture::new(CheckpointCoordinatorConfig {
        max_concurrent_checkpoints: 2,
        checkpoint_timeout: Duration::from_secs(1),
        ..Default::default()
    })?;
    let latest = fixture.complete(None).await?;
    let coordinator = fixture.coordinator.clone();
    let trigger = tokio::spawn(async move { coordinator.stop_with_savepoint(None, true).await });
    let barrier = fixture.next_barrier().await;
    assert!(fixture.coordinator.trigger_checkpoint(false).await.is_err());
    let error = within(trigger).await.unwrap().unwrap_err();
    assert_eq!(error.code(), ErrorCode::Checkpoint);
    assert!(error.message.contains("timed out"));
    assert_eq!(fixture.coordinator.stop_mode(), None);
    assert!(fixture.coordinator.latest_savepoint().is_none());
    assert_eq!(fixture.retained_ids(), [latest]);
    let mut tasks = HashSet::from([SOURCE, LEFT, RIGHT]);
    while !tasks.is_empty() {
        let (attempt, id, _, event) = within(fixture.notifications.recv()).await.unwrap();
        assert!(tasks.remove(&attempt));
        assert_eq!((id, event), (barrier.id, Notification::Abort(Some(latest))));
    }
    fixture.complete(None).await?;
    Ok(())
}

#[tokio::test]
async fn both_stop_modes_wait_for_commits_and_fence_further_barriers() -> Result<()> {
    use rh_common_fs::{FsPath, LocalFileSystem};

    for (drain, mode) in [(false, StopMode::Suspend), (true, StopMode::Terminate)] {
        let mut fixture = Fixture::new(Default::default())?;
        let coordinator = fixture.coordinator.clone();
        coordinator.start_checkpoint_scheduler()?;
        let trigger =
            tokio::spawn(async move { coordinator.stop_with_savepoint(None, drain).await });
        let barrier = fixture.next_barrier().await;
        assert!(fixture.notifications.is_empty());
        fixture.acknowledge_all(barrier.id)?;
        let saved = within(trigger).await.unwrap()?;
        let location = FsPath::new(&saved.external_pointer);
        assert_eq!(
            flink_state::load_savepoint(&LocalFileSystem, &location)?.checkpoint_id,
            barrier.id
        );

        // All confirmations precede the first stop. Both phases have finished
        // when stop_with_savepoint resolves, including the source-only gateway.
        let mut commits = HashSet::from([LEFT, RIGHT]);
        let mut stops = HashSet::from([SOURCE, LEFT, RIGHT]);
        while !commits.is_empty() {
            let (task, id, _, event) = fixture.notifications.try_recv().unwrap();
            assert!(commits.remove(&task));
            assert_eq!((id, event), (barrier.id, Notification::Confirm(None)));
        }
        while !stops.is_empty() {
            let (task, id, _, event) = fixture.notifications.try_recv().unwrap();
            assert!(stops.remove(&task));
            assert_eq!((id, event), (barrier.id, Notification::Stop(mode)));
        }
        assert_eq!(fixture.coordinator.stop_mode(), Some(mode));
        assert!(fixture.coordinator.start_checkpoint_scheduler().is_err());
        assert!(fixture.coordinator.trigger_checkpoint(false).await.is_err());
        flink_state::dispose_savepoint(&LocalFileSystem, &location)?;
    }
    Ok(())
}

mod callbacks;
mod operators;
mod unaligned;
