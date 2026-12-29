use super::{CompletedCheckpoint, OperatorStates, TaskChannelState};
use flink_core::{ExecutionAttemptID, JobID};
use flink_state::{CompletedCheckpointPayload, StreamStateHandle, TaskStateSnapshot};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashMap, HashSet};

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CheckpointMetrics {
    pub bytes_processed_during_alignment: u64,
    pub bytes_persisted_during_alignment: u64,
    pub alignment_duration_nanos: u64,
    pub sync_duration_millis: u64,
    pub async_duration_millis: u64,
    pub checkpoint_start_delay_nanos: u64,
    pub unaligned_checkpoint: bool,
    pub bytes_persisted_of_this_checkpoint: u64,
    pub total_bytes_persisted: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskAcknowledgeResult {
    Success,
    Duplicate,
    Unknown,
    Discarded,
}

pub struct PendingCheckpoint {
    pub job_id: JobID,
    pub checkpoint_id: u64,
    pub timestamp: i64,
    pending: HashSet<ExecutionAttemptID>,
    acknowledged: HashMap<ExecutionAttemptID, CheckpointMetrics>,
    pub(super) operator_states: OperatorStates,
    discarded: bool,
    pub(super) unaligned_checkpoint: bool,
}

impl PendingCheckpoint {
    pub fn new(
        job_id: JobID,
        checkpoint_id: u64,
        timestamp: i64,
        tasks: impl IntoIterator<Item = ExecutionAttemptID>,
    ) -> Self {
        Self {
            job_id,
            checkpoint_id,
            timestamp,
            pending: tasks.into_iter().collect(),
            acknowledged: HashMap::new(),
            operator_states: HashMap::new(),
            discarded: false,
            unaligned_checkpoint: false,
        }
    }

    pub fn acknowledge_task(
        &mut self,
        attempt: ExecutionAttemptID,
        snapshot: TaskStateSnapshot,
        mut metrics: CheckpointMetrics,
    ) -> TaskAcknowledgeResult {
        if self.discarded {
            return TaskAcknowledgeResult::Discarded;
        }
        if self.acknowledged.contains_key(&attempt) {
            return TaskAcknowledgeResult::Duplicate;
        }
        if !self.pending.remove(&attempt) {
            return TaskAcknowledgeResult::Unknown;
        }
        metrics.unaligned_checkpoint |= self.unaligned_checkpoint
            || snapshot.input_channel_states().next().is_some()
            || snapshot.result_subpartition_states().next().is_some();
        self.unaligned_checkpoint |= metrics.unaligned_checkpoint;
        let index = attempt.execution_vertex_id.subtask_index;
        for (id, state) in snapshot.subtask_states_by_operator_id {
            self.operator_states
                .entry(id)
                .or_default()
                .insert(index, state);
        }
        self.acknowledged.insert(attempt, metrics);
        TaskAcknowledgeResult::Success
    }

    pub fn is_unaligned(&self) -> bool {
        self.unaligned_checkpoint
    }

    pub fn task_metrics(&self, attempt: &ExecutionAttemptID) -> Option<&CheckpointMetrics> {
        self.acknowledged.get(attempt)
    }

    pub fn is_fully_acknowledged(&self) -> bool {
        !self.discarded && self.pending.is_empty()
    }

    pub(super) fn accepts_committables(&self) -> bool {
        !self.discarded
    }

    pub fn abort(&mut self) {
        self.discarded = true;
        self.operator_states.clear();
        self.pending.clear();
        self.acknowledged.clear();
    }

    pub fn finalize(
        &mut self,
        completion_timestamp: i64,
        metadata_handle: StreamStateHandle,
        external_pointer: String,
    ) -> Result<CompletedCheckpoint> {
        let payload = self.take_payload(completion_timestamp)?;
        Ok(CompletedCheckpoint {
            job_id: payload.job_id,
            checkpoint_id: payload.checkpoint_id,
            timestamp: payload.timestamp,
            completion_timestamp,
            operator_states: payload.operator_states,
            metadata_handle,
            external_pointer,
        })
    }

    pub(super) fn take_payload(
        &mut self,
        completion_timestamp: i64,
    ) -> Result<CompletedCheckpointPayload> {
        if !self.is_fully_acknowledged() {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "checkpoint is incomplete or discarded",
            ));
        }
        self.discarded = true;
        Ok(CompletedCheckpointPayload {
            job_id: self.job_id,
            checkpoint_id: self.checkpoint_id,
            timestamp: self.timestamp,
            completion_timestamp,
            operator_states: std::mem::take(&mut self.operator_states),
        })
    }
}
