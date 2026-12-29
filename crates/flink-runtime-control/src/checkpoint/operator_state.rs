//! Store job-side state in the existing checkpoint format. Flink's OperatorState
//! has a separate coordinator handle. Our shared format has only subtask handles,
//! so use reserved, versioned raw state names on subtask zero. The handles travel
//! with the operator through the same atomic publication and retention as task data.
use super::{checkpoint_error, OperatorStates};
use flink_core::{OperatorID, SubtaskIndex};
use flink_state::{DistributionMode, OperatorStateHandle, StateMetaInfo, StreamStateHandle};
use rh_common_error::Result;

pub(super) const COORDINATOR: &str = "__flink_runtime_control.coordinator.v1";
pub(super) const COMMITTER: &str = "__flink_runtime_control.committer.v1";

pub(super) fn write(
    states: &mut OperatorStates,
    operator: OperatorID,
    name: &str,
    data: Vec<u8>,
) -> Result<()> {
    if read(states, operator, name)?.is_some() {
        return Err(checkpoint_error(format!("duplicate {name} for {operator}")));
    }
    let state = states
        .entry(operator)
        .or_default()
        .entry(SubtaskIndex(0))
        .or_default();
    state.raw_operator_state.push(OperatorStateHandle {
        state_name_to_partition_offsets: [(
            name.to_owned(),
            StateMetaInfo {
                offsets: vec![0],
                distribution_mode: DistributionMode::SplitDistribute,
            },
        )]
        .into(),
        delegate: StreamStateHandle::Inline(data.into()),
    });
    Ok(())
}

pub(super) fn read<'a>(
    states: &'a OperatorStates,
    operator: OperatorID,
    name: &str,
) -> Result<Option<&'a [u8]>> {
    // Split distribution may have assigned the handle to another subtask on rescale.
    let mut handles = states
        .get(&operator)
        .into_iter()
        .flat_map(|subtasks| subtasks.values())
        .flat_map(|state| &state.raw_operator_state)
        .filter(|handle| handle.state_name_to_partition_offsets.contains_key(name));
    match (handles.next(), handles.next()) {
        (None, _) => Ok(None),
        (
            Some(OperatorStateHandle {
                delegate: StreamStateHandle::Inline(bytes),
                ..
            }),
            None,
        ) => Ok(Some(bytes)),
        _ => Err(checkpoint_error(format!("invalid {name} for {operator}"))),
    }
}

use crate::JobManagerTaskRestore;
use flink_state::{InputChannelStateHandle, ResultSubpartitionStateHandle, TaskStateSnapshot};

/// A view over the native per-operator handles. Keeping one owner avoids
/// duplicate entries in the versioned completed-checkpoint metadata.
pub trait TaskChannelState {
    fn input_channel_states(&self) -> impl Iterator<Item = &InputChannelStateHandle>;
    fn result_subpartition_states(&self) -> impl Iterator<Item = &ResultSubpartitionStateHandle>;
    fn set_channel_states(
        &mut self,
        operator: OperatorID,
        input: Vec<InputChannelStateHandle>,
        output: Vec<ResultSubpartitionStateHandle>,
    );
}

impl TaskChannelState for TaskStateSnapshot {
    fn input_channel_states(&self) -> impl Iterator<Item = &InputChannelStateHandle> {
        self.subtask_states_by_operator_id
            .values()
            .flat_map(|s| &s.input_channel_state)
    }

    fn result_subpartition_states(&self) -> impl Iterator<Item = &ResultSubpartitionStateHandle> {
        self.subtask_states_by_operator_id
            .values()
            .flat_map(|s| &s.result_subpartition_state)
    }

    fn set_channel_states(
        &mut self,
        operator: OperatorID,
        input: Vec<InputChannelStateHandle>,
        output: Vec<ResultSubpartitionStateHandle>,
    ) {
        let state = self
            .subtask_states_by_operator_id
            .entry(operator)
            .or_default();
        state.input_channel_state = input;
        state.result_subpartition_state = output;
    }
}

impl JobManagerTaskRestore {
    /// Select exactly this chain and subtask, independent of the failed
    /// execution attempt. Job-side callbacks own the reserved raw handles.
    pub fn from_checkpoint(
        checkpoint: &super::CompletedCheckpoint,
        subtask: SubtaskIndex,
        operators: impl IntoIterator<Item = OperatorID>,
    ) -> Result<Self> {
        let mut task_state_snapshot = TaskStateSnapshot::default();
        for operator in operators {
            let mut state = checkpoint
                .operator_states
                .get(&operator)
                .and_then(|subtasks| subtasks.get(&subtask))
                .ok_or_else(|| {
                    checkpoint_error(format!("missing operator {operator} subtask {}", subtask.0))
                })?
                .clone();
            state.raw_operator_state.retain(|handle| {
                ![COORDINATOR, COMMITTER]
                    .iter()
                    .any(|&name| handle.state_name_to_partition_offsets.contains_key(name))
            });
            task_state_snapshot
                .subtask_states_by_operator_id
                .insert(operator, state);
        }
        Ok(Self {
            restore_checkpoint_id: checkpoint.checkpoint_id,
            task_state_snapshot,
        })
    }
}
