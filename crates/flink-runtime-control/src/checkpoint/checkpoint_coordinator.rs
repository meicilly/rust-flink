use super::{
    checkpoint_error,
    checkpoint_listener::{CheckpointListeners, CoordinatorSnapshots},
    committer::Request,
    committer_operator::CommitterOperator,
    sink_coordinator::SinkCheckpoint,
    CheckpointIDCounter, CheckpointMetrics, Committable, Committer, CommitterStatus,
    CompletedCheckpoint, CompletedCheckpointStore, OperatorCoordinator,
    OperatorCoordinatorCheckpointContext, PendingCheckpoint, TaskAcknowledgeResult,
};
use crate::{JobManagerTaskRestore, JobStatus, TaskExecutorGateway};
use async_trait::async_trait;
use flink_core::{ExecutionAttemptID, JobID, OperatorID, SubtaskIndex};
use flink_network::{BarrierOptions, CheckpointBarrier};
use flink_state::{
    CheckpointStorageAccess, CheckpointType, FsCheckpointStorageAccess, StreamStateHandle,
    TaskStateSnapshot,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    path::PathBuf,
    sync::{Arc, Mutex, Weak},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{
    runtime::Handle,
    sync::oneshot,
    task::{AbortHandle, JoinSet},
    time::{self, Instant},
};

/// Synchronous savepoints either skip end-of-input or drain buffered output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum StopMode {
    Suspend,
    Terminate,
}

#[derive(Default)]
struct CheckpointRequest {
    kind: CheckpointType,
    periodic: bool,
    target_dir: Option<PathBuf>,
    stop: Option<StopMode>,
}

pub struct AcknowledgeCheckpoint {
    pub job_id: JobID,
    pub execution_id: ExecutionAttemptID,
    pub checkpoint_id: u64,
    pub metrics: CheckpointMetrics,
    pub subtask_state: TaskStateSnapshot,
}

#[async_trait]
pub trait CheckpointCoordinator: Send + Sync {
    async fn trigger_checkpoint(&self, is_periodic: bool) -> Result<Arc<CompletedCheckpoint>>;
    async fn trigger_savepoint(
        &self,
        target_dir: Option<PathBuf>,
    ) -> Result<Arc<CompletedCheckpoint>>;
    async fn stop_with_savepoint(
        &self,
        target_dir: Option<PathBuf>,
        drain: bool,
    ) -> Result<Arc<CompletedCheckpoint>>;
    fn receive_acknowledge_message(&self, message: AcknowledgeCheckpoint) -> Result<bool>;
    fn receive_decline_message(
        &self,
        checkpoint_id: u64,
        attempt: ExecutionAttemptID,
        cause: RhError,
    ) -> Result<()>;
    fn abort_pending_checkpoints(&self, cause: RhError);
    fn start_checkpoint_scheduler(&self) -> Result<()>;
    fn stop_checkpoint_scheduler(&self);
}

/// Initial barrier mode for regular checkpoints. Savepoints always align.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum CheckpointAlignment {
    #[default]
    Aligned,
    Unaligned,
    /// Promote a pending alignment after this delay. Zero skips alignment.
    AlignedWithTimeout(Duration),
}

impl CheckpointAlignment {
    fn for_kind(self, kind: CheckpointType) -> Self {
        match (kind, self) {
            (CheckpointType::Savepoint, _) => Self::Aligned,
            (_, Self::AlignedWithTimeout(Duration::ZERO)) => Self::Unaligned,
            _ => self,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct CheckpointCoordinatorConfig {
    pub alignment: CheckpointAlignment,
    pub checkpoint_interval: Duration,
    pub checkpoint_timeout: Duration,
    pub min_pause_between_checkpoints: Duration,
    pub max_concurrent_checkpoints: usize,
    /// The job's failure policy decides what to do when this limit is exceeded.
    pub tolerable_failed_checkpoints: u32,
}

impl Default for CheckpointCoordinatorConfig {
    fn default() -> Self {
        Self {
            alignment: CheckpointAlignment::default(),
            checkpoint_interval: Duration::from_secs(60),
            checkpoint_timeout: Duration::from_secs(600),
            min_pause_between_checkpoints: Duration::ZERO,
            max_concurrent_checkpoints: 1,
            tolerable_failed_checkpoints: 0,
        }
    }
}

/// Only trigger and commit targets require an outbound gateway.
#[derive(Clone, Default)]
pub struct CheckpointExecutionPlan {
    pub tasks_to_trigger: Vec<ExecutionAttemptID>,
    pub tasks_to_ack: Vec<ExecutionAttemptID>,
    pub tasks_to_commit_to: Vec<ExecutionAttemptID>,
    pub gateways: HashMap<ExecutionAttemptID, Arc<dyn TaskExecutorGateway>>,
}

impl CheckpointExecutionPlan {
    fn participants(&self) -> HashMap<ExecutionAttemptID, Arc<dyn TaskExecutorGateway>> {
        self.tasks_to_trigger
            .iter()
            .chain(&self.tasks_to_ack)
            .chain(&self.tasks_to_commit_to)
            .filter_map(|id| self.gateways.get(id).map(|gateway| (*id, gateway.clone())))
            .collect()
    }
}

type CheckpointResult = Result<Arc<CompletedCheckpoint>>;

/// Only explicit client triggers have an owner future. The scheduler intentionally
/// ignores its receiver and must not cancel periodic checkpoints.
struct TriggerGuard<'a> {
    coordinator: &'a DefaultCheckpointCoordinator,
    id: u64,
}

impl Drop for TriggerGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.coordinator.state.lock().unwrap();
        if state
            .pending
            .get(&self.id)
            .is_some_and(|entry| state.needs_rollback(entry))
        {
            state.abort(
                self.id,
                RhError::new(ErrorCode::Cancelled, "checkpoint trigger cancelled"),
            );
        }
    }
}

struct InFlightCheckpoint {
    checkpoint: PendingCheckpoint,
    request: CheckpointRequest,
    owner: Weak<Mutex<CoordinatorState>>,
    completion: oneshot::Sender<CheckpointResult>,
    // None until every coordinator has taken its cut, before task barriers.
    snapshots: Option<CoordinatorSnapshots>,
    remaining_triggers: usize,
    // Dropping the set cancels both the timeout and any outstanding trigger RPCs.
    tasks: JoinSet<()>,
    // Acknowledgements and declines can arrive on a non-Tokio thread.
    runtime: Handle,
}

struct CoordinatorState {
    job_id: JobID,
    config: CheckpointCoordinatorConfig,
    plan: Arc<CheckpointExecutionPlan>,
    id_counter: Arc<dyn CheckpointIDCounter>,
    completed_store: Arc<dyn CompletedCheckpointStore>,
    storage: Arc<dyn CheckpointStorageAccess>,
    pending: HashMap<u64, InFlightCheckpoint>,
    listeners: CheckpointListeners,
    notification_tail: Option<oneshot::Receiver<()>>,
    restoring: bool,
    latest_completed_id: Option<u64>,
    latest_savepoint: Option<Arc<CompletedCheckpoint>>,
    stop_mode: Option<StopMode>,
    last_completion_instant: Option<Instant>,
    failed_checkpoints: u32,
    scheduler: Option<AbortHandle>,
    shutdown: bool,
}

/// Coordinates checkpoint barriers, acknowledgements and task notifications for one job.
pub struct DefaultCheckpointCoordinator {
    state: Arc<Mutex<CoordinatorState>>,
}

impl DefaultCheckpointCoordinator {
    pub fn new(
        job_id: JobID,
        config: CheckpointCoordinatorConfig,
        plan: CheckpointExecutionPlan,
        id_counter: Arc<dyn CheckpointIDCounter>,
        completed_store: Arc<dyn CompletedCheckpointStore>,
    ) -> Result<Self> {
        if config.max_concurrent_checkpoints == 0 || config.checkpoint_timeout.is_zero() {
            return Err(RhError::new(
                ErrorCode::Config,
                "checkpoint concurrency and timeout must be positive",
            ));
        }
        for attempt in plan.tasks_to_trigger.iter().chain(&plan.tasks_to_commit_to) {
            if !plan.gateways.contains_key(attempt) {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("missing checkpoint gateway for {attempt:?}"),
                ));
            }
        }
        id_counter.start()?;
        let latest = completed_store.latest_checkpoint();
        if let Some(checkpoint) = &latest {
            if checkpoint.job_id != job_id {
                return Err(checkpoint_error("checkpoint store belongs to another job"));
            }
            // A new standalone counter must not reuse a recovered channel directory.
            advance_counter(id_counter.as_ref(), checkpoint.checkpoint_id)?;
        }
        let base = std::env::temp_dir().join("flink").join(job_id.to_string());
        let storage = Arc::new(FsCheckpointStorageAccess::new(
            Arc::new(LocalFileSystem),
            FsPath::new(base.join("checkpoints")),
            Some(FsPath::new(base.join("savepoints"))),
            8192,
            0,
        ));
        Ok(Self {
            state: Arc::new(Mutex::new(CoordinatorState {
                job_id,
                config,
                plan: Arc::new(plan),
                id_counter,
                completed_store,
                storage,
                pending: HashMap::new(),
                listeners: CheckpointListeners::default(),
                notification_tail: None,
                restoring: false,
                latest_completed_id: latest.map(|c| c.checkpoint_id),
                latest_savepoint: None,
                stop_mode: None,
                last_completion_instant: None,
                failed_checkpoints: 0,
                scheduler: None,
                shutdown: false,
            })),
        })
    }

    /// Membership is stable for the entire trigger, including asynchronous
    /// savepoint publication. Coordinators receive notifications in registration order.
    pub fn register_operator_coordinator(
        &self,
        operator_id: OperatorID,
        coordinator: Arc<dyn OperatorCoordinator>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.ensure_idle()?;
        let operators = &mut state.listeners.operators;
        if operators.iter().any(|c| c.operator_id == operator_id) {
            return Err(checkpoint_error(format!(
                "duplicate coordinator {operator_id}"
            )));
        }
        operators.push(OperatorCoordinatorCheckpointContext {
            operator_id,
            coordinator,
        });
        Ok(())
    }

    pub fn unregister_operator_coordinator(&self, operator_id: OperatorID) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        state.ensure_idle()?;
        let operators = &mut state.listeners.operators;
        let before = operators.len();
        operators.retain(|c| c.operator_id != operator_id);
        Ok(operators.len() != before)
    }

    pub(super) fn source_emission_gate(&self) -> impl Fn() -> bool + Send + 'static {
        self.state.lock().unwrap().listeners.emission_gate()
    }

    pub fn register_committer(
        &self,
        operator_id: OperatorID,
        committer: Box<dyn Committer>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.ensure_idle()?;
        if state.listeners.committers.contains_key(&operator_id)
            || state.listeners.sinks.contains_key(&operator_id)
        {
            return Err(checkpoint_error(format!(
                "duplicate committer {operator_id}"
            )));
        }
        state
            .listeners
            .committers
            .insert(operator_id, Arc::new(CommitterOperator::new(committer)));
        Ok(())
    }

    pub(super) fn register_sink_checkpoint(
        &self,
        committer: OperatorID,
        sink: Arc<dyn SinkCheckpoint>,
    ) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        state.ensure_idle()?;
        let listeners = &mut state.listeners;
        if listeners.committers.contains_key(&committer)
            || listeners.sinks.contains_key(&committer)
            || listeners
                .sinks
                .values()
                .any(|s| s.writer_id() == sink.writer_id())
        {
            return Err(checkpoint_error("duplicate sink writer or committer"));
        }
        listeners.sinks.insert(committer, sink);
        Ok(())
    }

    pub fn unregister_committer(&self, operator_id: OperatorID) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        state.ensure_idle()?;
        let committers = &mut state.listeners.committers;
        if committers
            .get(&operator_id)
            .is_some_and(|c| !c.status().pending.is_empty())
        {
            return Err(checkpoint_error(
                "committer still owns prepared transactions",
            ));
        }
        Ok(committers.remove(&operator_id).is_some())
    }

    /// Accept a writer's prepared transactions only while the checkpoint is
    /// open. Identical retransmissions are harmless. Conflicting data is rejected.
    pub fn stage_committables<C: Committable>(
        &self,
        operator_id: OperatorID,
        checkpoint_id: u64,
        committables: impl IntoIterator<Item = C>,
    ) -> Result<()> {
        let requests = committables
            .into_iter()
            .map(|c| Request::new(checkpoint_id, &c))
            .collect();
        let state = self.state.lock().unwrap();
        if !state
            .pending
            .get(&checkpoint_id)
            .is_some_and(|entry| entry.checkpoint.accepts_committables())
        {
            return Err(checkpoint_error(format!(
                "checkpoint {checkpoint_id} is not open"
            )));
        }
        state.committer(operator_id)?.stage(checkpoint_id, requests)
    }

    pub fn committer_status(&self, operator_id: OperatorID) -> Option<CommitterStatus> {
        self.state
            .lock()
            .unwrap()
            .listeners
            .committers
            .get(&operator_id)
            .map(|c| c.status())
    }

    /// Retry just the outstanding requests up to the last completion watermark.
    pub fn retry_pending_committables(&self, operator_id: OperatorID) -> Result<()> {
        let committer = {
            let state = self.state.lock().unwrap();
            if state.shutdown || state.restoring {
                return Err(checkpoint_error("committer unavailable"));
            }
            if let Some(sink) = state.listeners.sinks.get(&operator_id).cloned() {
                drop(state);
                return sink.retry();
            }
            state.committer(operator_id)?.clone()
        };
        committer.drain(false)
    }

    /// Recover by stable operator ID after registering all job-side participants.
    pub fn restore_checkpoint(&self, checkpoint: &CompletedCheckpoint) -> Result<()> {
        if self.state.lock().unwrap().job_id != checkpoint.job_id {
            return Err(checkpoint_error("checkpoint belongs to another job"));
        }
        self.restore(checkpoint)
    }

    /// Savepoints can be deliberately imported into a different job.
    pub fn restore_savepoint(&self, fs: &dyn FileSystem, location: &FsPath) -> Result<()> {
        let checkpoint = flink_state::load_savepoint(fs, location)?;
        self.restore(&checkpoint)
    }

    fn restore(&self, checkpoint: &CompletedCheckpoint) -> Result<()> {
        let listeners = {
            let mut state = self.state.lock().unwrap();
            state.ensure_idle()?;
            if state.has_notifications()
                || state
                    .listeners
                    .committers
                    .values()
                    .any(|c| !c.status().pending.is_empty())
            {
                return Err(checkpoint_error(
                    "checkpoint notifications still outstanding",
                ));
            }
            advance_counter(state.id_counter.as_ref(), checkpoint.checkpoint_id)?;
            state.restoring = true;
            state.listeners.clone()
        };
        let result = listeners.restore(checkpoint);
        let mut state = self.state.lock().unwrap();
        state.restoring = false;
        if result.is_ok() {
            state.latest_completed_id = Some(checkpoint.checkpoint_id);
        }
        result
    }

    pub fn pending_checkpoint_count(&self) -> usize {
        self.state.lock().unwrap().pending.len()
    }

    /// Effective mode, including promotions reported by task ACKs.
    pub fn pending_checkpoint_alignment(&self, id: u64) -> Option<CheckpointAlignment> {
        let state = self.state.lock().unwrap();
        let checkpoint = &state.pending.get(&id)?.checkpoint;
        Some(if checkpoint.is_unaligned() {
            CheckpointAlignment::Unaligned
        } else {
            CheckpointAlignment::Aligned
        })
    }

    pub fn latest_completed_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.state
            .lock()
            .unwrap()
            .completed_store
            .latest_checkpoint()
    }

    /// Select the task's operator and channel handles from the same published cut.
    pub fn latest_task_restore(
        &self,
        subtask: SubtaskIndex,
        operators: impl IntoIterator<Item = OperatorID>,
    ) -> Result<Option<JobManagerTaskRestore>> {
        self.latest_completed_checkpoint()
            .map(|checkpoint| {
                JobManagerTaskRestore::from_checkpoint(&checkpoint, subtask, operators)
            })
            .transpose()
    }

    pub fn failed_checkpoint_count(&self) -> u32 {
        self.state.lock().unwrap().failed_checkpoints
    }

    pub fn latest_savepoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.state.lock().unwrap().latest_savepoint.clone()
    }

    pub fn stop_mode(&self) -> Option<StopMode> {
        self.state.lock().unwrap().stop_mode
    }

    /// Each request owns a fresh directory under the target (or job default).
    pub async fn trigger_savepoint(&self, target_dir: Option<PathBuf>) -> CheckpointResult {
        self.trigger(CheckpointRequest {
            kind: CheckpointType::Savepoint,
            target_dir,
            ..Default::default()
        })
        .await
    }

    pub async fn stop_with_savepoint(
        &self,
        target_dir: Option<PathBuf>,
        drain: bool,
    ) -> CheckpointResult {
        self.trigger(CheckpointRequest {
            kind: CheckpointType::Savepoint,
            target_dir,
            stop: Some(if drain {
                StopMode::Terminate
            } else {
                StopMode::Suspend
            }),
            ..Default::default()
        })
        .await
    }

    async fn trigger(&self, request: CheckpointRequest) -> CheckpointResult {
        let (id, result) = self
            .state
            .lock()
            .unwrap()
            .trigger_checkpoint(Arc::downgrade(&self.state), request)?;
        let _guard = TriggerGuard {
            coordinator: self,
            id,
        };
        result
            .await
            .map_err(|_| checkpoint_error("checkpoint result channel closed"))?
    }

    pub async fn shutdown(&self, status: JobStatus) -> Result<()> {
        let (store, counter, notifications) = {
            let mut state = self.state.lock().unwrap();
            if state.shutdown {
                return Ok(());
            }
            state.shutdown = true;
            state.stop_scheduler();
            state.abort_all(RhError::new(
                ErrorCode::Cancelled,
                "checkpoint coordinator shut down",
            ));
            (
                state.completed_store.clone(),
                state.id_counter.clone(),
                state.notification_tail.take(),
            )
        };
        if let Some(done) = notifications {
            let _ = done.await;
        }
        let store_result = store.shutdown(status);
        store_result.and(counter.shutdown(status).await)
    }
}

impl CoordinatorState {
    // Channel files need the same rollback as listener-owned transactions,
    // even for a job without a coordinator or a committer.
    fn needs_rollback(&self, entry: &InFlightCheckpoint) -> bool {
        !self.listeners.is_empty()
            || entry.checkpoint.is_unaligned()
            || self.config.alignment.for_kind(entry.request.kind) != CheckpointAlignment::Aligned
    }

    fn ensure_idle(&self) -> Result<()> {
        if self.shutdown || self.stop_mode.is_some() || self.restoring || !self.pending.is_empty() {
            return Err(checkpoint_error(
                "operation requires an idle checkpoint coordinator",
            ));
        }
        Ok(())
    }

    fn committer(&self, operator_id: OperatorID) -> Result<&Arc<CommitterOperator>> {
        self.listeners
            .committers
            .get(&operator_id)
            .ok_or_else(|| checkpoint_error(format!("unknown committer {operator_id}")))
    }

    // Registration and admission are atomic. Background tasks only hold weak
    // references, so neither a timer nor the scheduler keeps the job alive.
    fn trigger_checkpoint(
        &mut self,
        coordinator: Weak<Mutex<Self>>,
        request: CheckpointRequest,
    ) -> Result<(u64, oneshot::Receiver<CheckpointResult>)> {
        if self.shutdown || self.stop_mode.is_some() {
            return Err(checkpoint_error("checkpoint coordinator shut down"));
        }
        if self.restoring {
            return Err(checkpoint_error("checkpoint restore in progress"));
        }
        // The final barrier is exclusive. A failed stop leaves the existing
        // periodic scheduler intact; ticks resume once the request is removed.
        if (request.stop.is_some() && !self.pending.is_empty())
            || self
                .pending
                .values()
                .any(|entry| entry.request.stop.is_some())
        {
            return Err(checkpoint_error(
                "synchronous savepoint requires an idle coordinator",
            ));
        }
        if request
            .target_dir
            .as_ref()
            .is_some_and(|p| p.as_os_str().is_empty())
        {
            return Err(RhError::new(ErrorCode::Config, "empty savepoint directory"));
        }
        if self.pending.len() >= self.config.max_concurrent_checkpoints {
            return Err(checkpoint_error("maximum concurrent checkpoints reached"));
        }
        if request.periodic
            && self
                .last_completion_instant
                .is_some_and(|last| last.elapsed() < self.config.min_pause_between_checkpoints)
        {
            return Err(checkpoint_error("minimum checkpoint pause has not elapsed"));
        }

        let runtime =
            Handle::try_current().map_err(|_| checkpoint_error("checkpoint requires Tokio"))?;
        let id = self.id_counter.get_and_increment()?;
        let timestamp = timestamp_millis();
        let mut checkpoint = PendingCheckpoint::new(
            self.job_id,
            id,
            timestamp,
            self.plan.tasks_to_ack.iter().copied(),
        );
        checkpoint.unaligned_checkpoint =
            self.config.alignment.for_kind(request.kind) == CheckpointAlignment::Unaligned;
        let (completion, result) = oneshot::channel();
        let mut tasks = JoinSet::new();
        let timeout = time::sleep(self.config.checkpoint_timeout);
        let kind = if request.kind.is_savepoint() {
            "savepoint"
        } else {
            "checkpoint"
        };
        let owner = coordinator.clone();
        tasks.spawn(async move {
            timeout.await;
            if let Some(state) = owner.upgrade() {
                state
                    .lock()
                    .unwrap()
                    .abort(id, checkpoint_error(format!("{kind} {id} timed out")));
            }
        });

        let mut entry = InFlightCheckpoint {
            checkpoint,
            request,
            owner: coordinator.clone(),
            completion,
            snapshots: None,
            remaining_triggers: self.plan.tasks_to_trigger.len(),
            tasks,
            runtime,
        };
        if self.listeners.operators.is_empty() && self.listeners.sinks.is_empty() {
            self.pending.insert(id, entry);
            self.trigger_tasks(id, Vec::new())?;
        } else {
            let listeners = self.listeners.clone();
            entry.tasks.spawn(async move {
                let result = listeners.snapshot_coordinators(id).await;
                if let Some(owner) = coordinator.upgrade() {
                    let mut state = owner.lock().unwrap();
                    match result {
                        Ok(snapshots) => {
                            let _ = state.trigger_tasks(id, snapshots);
                        }
                        Err(error) => state.abort(id, error),
                    }
                }
            });
            self.pending.insert(id, entry);
        }
        Ok((id, result))
    }

    fn trigger_tasks(&mut self, id: u64, snapshots: CoordinatorSnapshots) -> Result<()> {
        let Some(entry) = self.pending.get_mut(&id) else {
            return Ok(());
        };
        entry.snapshots = Some(snapshots);
        let alignment = self.config.alignment.for_kind(entry.request.kind);
        let barrier = CheckpointBarrier {
            id,
            timestamp: entry.checkpoint.timestamp,
            options: if alignment == CheckpointAlignment::Unaligned {
                BarrierOptions::Unaligned
            } else {
                BarrierOptions::Aligned
            },
        };
        // Count alignment time from barrier dispatch, not coordinator snapshots.
        // Completing or aborting the checkpoint drops this timer with its RPCs.
        if let CheckpointAlignment::AlignedWithTimeout(delay) = alignment {
            let owner = entry.owner.clone();
            let timer = time::sleep(delay);
            entry.tasks.spawn(async move {
                timer.await;
                if let Some(owner) = owner.upgrade() {
                    owner.lock().unwrap().promote_alignment(id);
                }
            });
        }
        for &attempt in &self.plan.tasks_to_trigger {
            let gateway = self.plan.gateways[&attempt].clone();
            let owner = entry.owner.clone();
            let stop = entry.request.stop;
            entry.tasks.spawn(async move {
                let result = match stop {
                    Some(mode) => {
                        gateway
                            .trigger_synchronous_savepoint(attempt, barrier, mode)
                            .await
                    }
                    None => gateway.trigger_checkpoint(attempt, barrier).await,
                };
                if let Some(state) = owner.upgrade() {
                    state.lock().unwrap().trigger_finished(id, result);
                }
            });
        }
        // An empty plan has no RPC or acknowledgement to drive completion.
        self.complete_if_ready(id)
    }

    fn promote_alignment(&mut self, id: u64) {
        let Some(entry) = self.pending.get_mut(&id) else {
            return;
        };
        if entry.checkpoint.is_fully_acknowledged() {
            return;
        }
        entry.checkpoint.unaligned_checkpoint = true;
        for (attempt, gateway) in self.plan.participants() {
            let owner = entry.owner.clone();
            entry.tasks.spawn(async move {
                if let Err(error) = gateway.aligned_checkpoint_timeout(attempt, id).await {
                    if let Some(owner) = owner.upgrade() {
                        owner.lock().unwrap().abort(id, error);
                    }
                }
            });
        }
    }

    fn trigger_finished(&mut self, id: u64, result: Result<()>) {
        if let Err(cause) = result {
            self.abort(id, cause);
        } else if let Some(entry) = self.pending.get_mut(&id) {
            entry.remaining_triggers -= 1;
            // Persistence errors are also delivered to the trigger's receiver.
            let _ = self.complete_if_ready(id);
        }
    }

    fn persist(
        &self,
        checkpoint: &mut PendingCheckpoint,
    ) -> Result<(Arc<CompletedCheckpoint>, Option<u64>)> {
        let pointer = format!("checkpoint://{}/{}", self.job_id, checkpoint.checkpoint_id);
        let completed = Arc::new(checkpoint.finalize(
            timestamp_millis(),
            StreamStateHandle::Inline(pointer.clone().into()),
            pointer,
        )?);
        let subsumed = self
            .completed_store
            .add_checkpoint_and_subsume_oldest_one(completed.clone())?;
        Ok((completed, subsumed.map(|c| c.checkpoint_id)))
    }

    fn complete_if_ready(&mut self, id: u64) -> Result<()> {
        // An earlier intermediate savepoint cannot be subsumed. Wait for it
        // to publish or abort before cutting the next sink collector snapshot.
        if self.listeners.has_sinks()
            && self
                .pending
                .iter()
                .any(|(&earlier, e)| earlier < id && e.request.kind.is_savepoint())
        {
            return Ok(());
        }
        // ACKs can race both coordinator snapshots and the trigger RPCs.
        let Some(entry) = self.pending.get_mut(&id) else {
            return Ok(());
        };
        if entry.remaining_triggers != 0 || !entry.checkpoint.is_fully_acknowledged() {
            return Ok(());
        }
        let Some(snapshots) = entry.snapshots.as_mut() else {
            return Ok(());
        };
        if let Err(error) = self
            .listeners
            .attach_state(&mut entry.checkpoint, std::mem::take(snapshots))
        {
            self.abort(id, RhError::new(error.code(), error.message.clone()));
            return Err(error);
        }
        if entry.request.kind.is_savepoint() {
            // File copies and fsync must not block the ACK mailbox or timer.
            // Keep the entry registered until publication wins against abort.
            let payload = entry.checkpoint.take_payload(timestamp_millis())?;
            let target = entry.request.target_dir.take().map(FsPath::new);
            let owner = entry.owner.clone();
            let storage = self.storage.clone();
            let store = self.completed_store.clone();
            entry.tasks.spawn_blocking_on(
                move || {
                    let result = storage
                        .initialize_location_for_savepoint(id, target.as_ref())
                        .and_then(|location| {
                            let result = store.save_savepoint(payload, &location);
                            if result.is_err() {
                                // Only remove our newly allocated directory if it is empty.
                                let _ = LocalFileSystem.delete(&location, false);
                            }
                            result
                        });
                    if let Some(owner) = owner.upgrade() {
                        let mut state = owner.lock().unwrap();
                        if let Some(entry) = state.pending.remove(&id) {
                            match result {
                                Ok(saved) => state.confirm(entry, Arc::new(saved), None),
                                Err(error) => state.fail(entry, error),
                            }
                            state.resume_after_savepoint(id);
                        }
                    }
                },
                &entry.runtime,
            );
            return Ok(());
        }
        let mut entry = self.pending.remove(&id).unwrap();
        let (completed, last_subsumed) = match self.persist(&mut entry.checkpoint) {
            Ok(result) => result,
            Err(error) => {
                self.fail(entry, RhError::new(error.code(), error.message.clone()));
                return Err(error);
            }
        };
        self.confirm(entry, completed, last_subsumed);
        Ok(())
    }

    fn resume_after_savepoint(&mut self, id: u64) {
        if !self.listeners.has_sinks() {
            return;
        }
        let mut waiting: Vec<_> = self
            .pending
            .keys()
            .copied()
            .filter(|&key| key > id)
            .collect();
        waiting.sort_unstable();
        for key in waiting {
            let _ = self.complete_if_ready(key);
        }
    }

    fn has_notifications(&mut self) -> bool {
        if self
            .notification_tail
            .as_mut()
            .is_some_and(|done| matches!(done.try_recv(), Err(oneshot::error::TryRecvError::Empty)))
        {
            return true;
        }
        self.notification_tail = None;
        false
    }

    /// Link notifications in the order publication/abort won the job lock.
    /// User code runs outside that lock, including for ACKs on non-Tokio threads.
    fn dispatch(
        &mut self,
        runtime: &Handle,
        notify: impl FnOnce(CheckpointListeners) -> Result<()> + Send + 'static,
        finish: impl FnOnce(Result<()>) + Send + 'static,
    ) {
        if self.listeners.is_empty() {
            finish(Ok(()));
            return;
        }
        let listeners = self.listeners.clone();
        let (done, tail) = oneshot::channel();
        let previous = self.notification_tail.replace(tail);
        runtime.spawn(async move {
            if let Some(previous) = previous {
                let _ = previous.await;
            }
            let result = tokio::task::spawn_blocking(move || notify(listeners))
                .await
                .unwrap_or_else(|e| Err(checkpoint_error(format!("checkpoint callback: {e}"))));
            let _ = done.send(());
            finish(result);
        });
    }

    fn confirm(
        &mut self,
        entry: InFlightCheckpoint,
        completed: Arc<CompletedCheckpoint>,
        last_subsumed: Option<u64>,
    ) {
        drop(entry.tasks);
        let id = completed.checkpoint_id;
        let stop = entry.request.stop;
        let savepoint = entry.request.kind.is_savepoint();
        if savepoint {
            if self
                .latest_savepoint
                .as_ref()
                .is_none_or(|previous| previous.checkpoint_id < id)
            {
                self.latest_savepoint = Some(completed.clone());
            }
        } else {
            self.latest_completed_id = self.latest_completed_id.max(Some(id));
            self.last_completion_instant = Some(Instant::now());
        }
        if let Some(mode) = stop {
            self.stop_mode = Some(mode);
            self.stop_scheduler();
        }

        // Flink's intermediate savepoints snapshot transactions without
        // committing side effects. A later checkpoint or recovery covers them.
        let notify = !savepoint || stop.is_some();
        if notify {
            let mut subsumed: Vec<_> = self
                .pending
                .iter()
                .filter_map(|(&key, e)| {
                    (key < id && !e.request.kind.is_savepoint() && self.needs_rollback(e))
                        .then_some(key)
                })
                .collect();
            subsumed.sort_unstable();
            for key in subsumed {
                self.abort(
                    key,
                    checkpoint_error(format!("checkpoint {key} subsumed by {id}")),
                );
            }
        }
        for committer in self.listeners.committers.values() {
            committer.published(id);
        }
        for sink in self.listeners.sinks.values() {
            sink.published(id);
        }

        let plan = self.plan.clone();
        let timeout = self.config.checkpoint_timeout;
        let runtime = entry.runtime.clone();
        self.dispatch(
            &runtime,
            move |listeners| {
                if notify {
                    listeners.notify_checkpoint_complete(id, stop.is_some())?;
                }
                Ok(())
            },
            move |result| {
                // Keep the existing task gateway contract for all savepoints.
                let mut confirmations = JoinSet::new();
                let timestamp = completed.timestamp;
                for &attempt in &plan.tasks_to_commit_to {
                    let gateway = plan.gateways[&attempt].clone();
                    confirmations.spawn_on(
                        async move {
                            gateway
                                .confirm_checkpoint(attempt, id, timestamp, last_subsumed)
                                .await
                        },
                        &entry.runtime,
                    );
                }
                if let Err(error) = result {
                    // A commit failure cannot unpublish a checkpoint. Do not tell
                    // sources it aborted or report a successful synchronous stop.
                    confirmations.detach_all();
                    let _ = entry.completion.send(Err(checkpoint_error(format!(
                        "checkpoint {id} persisted at {}, {error}",
                        completed.external_pointer
                    ))));
                    return;
                }
                if let Some(mode) = stop {
                    let gateways = plan.participants();
                    entry.runtime.spawn(async move {
                        let stop = async {
                            wait_for_tasks(confirmations).await?;
                            let mut stops = JoinSet::new();
                            for (attempt, gateway) in gateways {
                                stops.spawn(async move {
                                    gateway.stop_task(attempt, id, mode, timeout).await
                                });
                            }
                            wait_for_tasks(stops).await
                        };
                        let result = time::timeout(timeout, stop)
                            .await
                            .unwrap_or_else(|_| Err(checkpoint_error("task termination timed out")))
                            .map_err(|error| {
                                checkpoint_error(format!(
                                    "savepoint persisted at {}, stopping tasks failed: {error}",
                                    completed.external_pointer
                                ))
                            })
                            .map(|()| completed);
                        let _ = entry.completion.send(result);
                    });
                } else {
                    confirmations.detach_all();
                    let _ = entry.completion.send(Ok(completed));
                }
            },
        );
    }

    fn fail(&mut self, mut entry: InFlightCheckpoint, mut cause: RhError) {
        drop(entry.tasks);
        entry.checkpoint.abort();
        self.failed_checkpoints = self.failed_checkpoints.saturating_add(1);
        let id = entry.checkpoint.checkpoint_id;
        // The store owns the private directory, including files written before
        // an ACK reached us. Never delete paths supplied by individual ACKs.
        if !entry.request.kind.is_savepoint() {
            if let Err(error) = self.completed_store.discard_incomplete_checkpoint(id) {
                cause
                    .message
                    .push_str(&format!(", checkpoint cleanup failed: {error}"));
            }
        }
        let triggering = entry.snapshots.is_none() || entry.remaining_triggers != 0;
        let timestamp = entry.checkpoint.timestamp;
        let latest = self.latest_completed_id;
        let synchronous = entry.request.stop.is_some();
        let recipients = if synchronous {
            self.plan.participants()
        } else {
            self.plan
                .tasks_to_commit_to
                .iter()
                .map(|&attempt| (attempt, self.plan.gateways[&attempt].clone()))
                .collect()
        };
        let mut aborts = JoinSet::new();
        for (attempt, gateway) in recipients {
            aborts.spawn_on(
                async move {
                    let _ = gateway
                        .abort_checkpoint(attempt, id, latest, timestamp)
                        .await;
                },
                &entry.runtime,
            );
        }
        let reason = cause.message.clone();
        let timeout = self.config.checkpoint_timeout;
        let runtime = entry.runtime.clone();
        self.dispatch(
            &runtime,
            move |listeners| {
                listeners.notify_checkpoint_aborted(id, triggering, &reason);
                Ok(())
            },
            move |_| {
                if synchronous {
                    // Resume paused sources before a client can retry.
                    entry.runtime.spawn(async move {
                        let _ = time::timeout(timeout, async {
                            while aborts.join_next().await.is_some() {}
                        })
                        .await;
                        aborts.detach_all();
                        let _ = entry.completion.send(Err(cause));
                    });
                } else {
                    aborts.detach_all();
                    let _ = entry.completion.send(Err(cause));
                }
            },
        );
    }

    fn abort(&mut self, id: u64, cause: RhError) {
        if let Some(entry) = self.pending.remove(&id) {
            let savepoint = entry.request.kind.is_savepoint();
            self.fail(entry, cause);
            if savepoint {
                self.resume_after_savepoint(id);
            }
        }
    }

    fn abort_all(&mut self, cause: RhError) {
        for entry in std::mem::take(&mut self.pending).into_values() {
            self.fail(entry, RhError::new(cause.code(), cause.message.clone()));
        }
    }

    fn stop_scheduler(&mut self) {
        if let Some(scheduler) = self.scheduler.take() {
            scheduler.abort();
        }
    }
}

async fn wait_for_tasks(mut tasks: JoinSet<Result<()>>) -> Result<()> {
    while let Some(result) = tasks.join_next().await {
        result.map_err(|error| checkpoint_error(error.to_string()))??;
    }
    Ok(())
}

#[async_trait]
impl CheckpointCoordinator for DefaultCheckpointCoordinator {
    async fn trigger_savepoint(&self, target_dir: Option<PathBuf>) -> CheckpointResult {
        DefaultCheckpointCoordinator::trigger_savepoint(self, target_dir).await
    }

    async fn stop_with_savepoint(
        &self,
        target_dir: Option<PathBuf>,
        drain: bool,
    ) -> CheckpointResult {
        DefaultCheckpointCoordinator::stop_with_savepoint(self, target_dir, drain).await
    }

    async fn trigger_checkpoint(&self, is_periodic: bool) -> Result<Arc<CompletedCheckpoint>> {
        self.trigger(CheckpointRequest {
            periodic: is_periodic,
            ..Default::default()
        })
        .await
    }

    fn receive_acknowledge_message(&self, message: AcknowledgeCheckpoint) -> Result<bool> {
        let mut state = self.state.lock().unwrap();
        if message.job_id != state.job_id {
            return Err(checkpoint_error("acknowledgement belongs to another job"));
        }
        let id = message.checkpoint_id;
        let Some(entry) = state.pending.get_mut(&id) else {
            return Ok(false);
        };
        let result = entry.checkpoint.acknowledge_task(
            message.execution_id,
            message.subtask_state,
            message.metrics,
        );
        if result != TaskAcknowledgeResult::Success {
            return Ok(false);
        }
        state.complete_if_ready(id)?;
        Ok(true)
    }

    fn receive_decline_message(
        &self,
        checkpoint_id: u64,
        _attempt: ExecutionAttemptID,
        cause: RhError,
    ) -> Result<()> {
        self.state.lock().unwrap().abort(checkpoint_id, cause);
        Ok(())
    }

    fn abort_pending_checkpoints(&self, cause: RhError) {
        self.state.lock().unwrap().abort_all(cause);
    }

    fn start_checkpoint_scheduler(&self) -> Result<()> {
        let mut state = self.state.lock().unwrap();
        if state.shutdown || state.stop_mode.is_some() {
            return Err(checkpoint_error("checkpoint coordinator shut down"));
        }
        if state.scheduler.is_some() {
            return Ok(());
        }
        let period = state.config.checkpoint_interval;
        if period.is_zero() {
            return Err(RhError::new(
                ErrorCode::Config,
                "checkpoint interval must be positive",
            ));
        }
        let runtime = Handle::try_current()
            .map_err(|_| checkpoint_error("checkpoint scheduler requires Tokio"))?;
        let coordinator = Arc::downgrade(&self.state);
        let scheduler = runtime.spawn(async move {
            let mut ticks = time::interval(period);
            ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
            ticks.tick().await; // The first interval tick is immediate.
            loop {
                ticks.tick().await;
                let Some(state) = coordinator.upgrade() else {
                    break;
                };
                let mut state = state.lock().unwrap();
                // A tick may have raced with stop and an immediate restart.
                if state.scheduler.as_ref().map(AbortHandle::id) != Some(tokio::task::id()) {
                    break;
                }
                let _ = state.trigger_checkpoint(
                    coordinator.clone(),
                    CheckpointRequest {
                        periodic: true,
                        ..Default::default()
                    },
                );
            }
        });
        state.scheduler = Some(scheduler.abort_handle());
        Ok(())
    }

    fn stop_checkpoint_scheduler(&self) {
        self.state.lock().unwrap().stop_scheduler();
    }
}

impl Drop for DefaultCheckpointCoordinator {
    fn drop(&mut self) {
        let mut state = self.state.lock().unwrap();
        state.stop_scheduler();
        if state
            .pending
            .values()
            .any(|entry| state.needs_rollback(entry))
        {
            state.abort_all(RhError::new(
                ErrorCode::Cancelled,
                "checkpoint coordinator dropped",
            ));
        }
    }
}

fn advance_counter(counter: &dyn CheckpointIDCounter, id: u64) -> Result<()> {
    let next = id
        .checked_add(1)
        .ok_or_else(|| checkpoint_error("checkpoint ID exhausted"))?;
    if counter.get() < next {
        counter.set_count(next)?;
    }
    Ok(())
}

pub(crate) fn timestamp_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}
