use crate::api::OperatorIdentifier;
use flink_core::{JobID, KeyGroupRangeAssignment, OperatorID, SubtaskIndex};
use flink_state::{
    CompletedCheckpointPayload, OperatorStates, OperatorSubtaskState, StoredCompletedCheckpoint,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::{HashMap, HashSet};

/// All subtask snapshots belonging to a single operator.
pub type OperatorState = HashMap<SubtaskIndex, OperatorSubtaskState>;

/// The original checkpoint identity and the operator edits pending publication.
#[derive(Debug)]
pub struct SavepointMetadataV2 {
    max_parallelism: i32,
    existing: CompletedCheckpointPayload,
    removed: HashSet<OperatorID>,
    added: OperatorStates,
}

impl SavepointMetadataV2 {
    pub fn new(max_parallelism: i32) -> Result<Self> {
        Self::with_payload(
            max_parallelism,
            CompletedCheckpointPayload {
                job_id: JobID::new(),
                checkpoint_id: 0,
                timestamp: 0,
                completion_timestamp: 0,
                operator_states: OperatorStates::new(),
            },
        )
    }

    pub(super) fn from_checkpoint(checkpoint: StoredCompletedCheckpoint) -> Result<Self> {
        // FCPM records subtask indices and key-group ranges, but no global
        // parallelism. Keyed reads use the exact per-operator FKGS header.
        let max_parallelism = checkpoint
            .operator_states
            .values()
            .map(parallelism_bound)
            .max()
            .unwrap_or(1);
        Self::with_payload(
            max_parallelism,
            CompletedCheckpointPayload {
                job_id: checkpoint.job_id,
                checkpoint_id: checkpoint.checkpoint_id,
                timestamp: checkpoint.timestamp,
                completion_timestamp: checkpoint.completion_timestamp,
                operator_states: checkpoint.operator_states,
            },
        )
    }

    fn with_payload(max_parallelism: i32, existing: CompletedCheckpointPayload) -> Result<Self> {
        KeyGroupRangeAssignment::check_parallelism_preconditions(max_parallelism)?;
        Ok(Self {
            max_parallelism,
            existing,
            removed: HashSet::new(),
            added: OperatorStates::new(),
        })
    }

    /// The configured maximum, raised if an imported snapshot spans more
    /// groups. For loaded savepoints this is inferred from the largest saved
    /// key group or subtask index. Empty savepoints load with a value of one.
    pub fn get_max_parallelism(&self) -> i32 {
        self.max_parallelism
    }

    pub fn get_existing_operators(&self) -> &OperatorStates {
        &self.existing.operator_states
    }

    pub fn get_removed_operators(&self) -> &HashSet<OperatorID> {
        &self.removed
    }

    pub fn get_new_operators(&self) -> &OperatorStates {
        &self.added
    }

    pub fn get_operator_state(&self, identifier: &OperatorIdentifier) -> Result<&OperatorState> {
        let id = identifier.get_operator_id();
        self.added
            .get(&id)
            .or_else(|| self.existing.operator_states.get(&id))
            .ok_or_else(|| {
                RhError::new(
                    ErrorCode::State,
                    format!("savepoint has no operator {identifier}"),
                )
            })
    }

    pub(crate) fn remove_operator(&mut self, identifier: &OperatorIdentifier) -> Result<()> {
        self.get_operator_state(identifier)?;
        let id = identifier.get_operator_id();
        if self.existing.operator_states.remove(&id).is_some() {
            self.removed.insert(id);
        } else {
            self.added.remove(&id);
        }
        Ok(())
    }

    pub(crate) fn get_operator_state_mut(
        &mut self,
        identifier: &OperatorIdentifier,
    ) -> Result<&mut OperatorState> {
        let id = identifier.get_operator_id();
        self.added
            .get_mut(&id)
            .or_else(|| self.existing.operator_states.get_mut(&id))
            .ok_or_else(|| {
                RhError::new(
                    ErrorCode::State,
                    format!("savepoint has no operator {identifier}"),
                )
            })
    }

    pub(crate) fn check_new_operator(&self, identifier: &OperatorIdentifier) -> Result<()> {
        let id = identifier.get_operator_id();
        if self.existing.operator_states.contains_key(&id) || self.added.contains_key(&id) {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("duplicate operator {identifier}"),
            ));
        }
        Ok(())
    }

    pub(crate) fn add_operator(
        &mut self,
        identifier: &OperatorIdentifier,
        state: OperatorState,
    ) -> Result<()> {
        self.check_new_operator(identifier)?;
        let bound = parallelism_bound(&state);
        KeyGroupRangeAssignment::check_parallelism_preconditions(bound)?;
        self.max_parallelism = self.max_parallelism.max(bound);
        self.added.insert(identifier.get_operator_id(), state);
        Ok(())
    }

    pub(crate) fn payload(
        &self,
        renames: &HashMap<OperatorID, OperatorID>,
    ) -> Result<CompletedCheckpointPayload> {
        // Apply all substitutions in one pass so A -> B and B -> A can swap.
        let mut operator_states = OperatorStates::new();
        for (&id, state) in self.existing.operator_states.iter().chain(&self.added) {
            let target = *renames.get(&id).unwrap_or(&id);
            if operator_states.insert(target, state.clone()).is_some() {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("duplicate target operator {target}"),
                ));
            }
        }
        Ok(CompletedCheckpointPayload {
            operator_states,
            ..self.existing
        })
    }
}

fn parallelism_bound(state: &OperatorState) -> i32 {
    state
        .iter()
        .map(|(index, subtask)| {
            let last_group = subtask
                .managed_keyed_state
                .iter()
                .chain(&subtask.raw_keyed_state)
                .map(|handle| handle.key_group_range().end())
                .max()
                .unwrap_or(-1);
            let index = i32::try_from(index.0).unwrap_or(i32::MAX);
            last_group.max(index).saturating_add(1)
        })
        .max()
        .unwrap_or(1)
}
