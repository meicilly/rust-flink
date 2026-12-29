//! Checkpoint admission, durable state, and completion callbacks.
pub mod checkpoint_coordinator;
pub mod checkpoint_id_counter;
mod checkpoint_listener;
pub mod committer;
mod committer_operator;
pub mod completed_checkpoint_store;
pub mod operator_coordinator;
mod operator_state;
pub mod pending_checkpoint;
mod sink_coordinator;
pub mod source_coordinator;

pub use checkpoint_coordinator::{
    AcknowledgeCheckpoint, CheckpointAlignment, CheckpointCoordinator, CheckpointCoordinatorConfig,
    CheckpointExecutionPlan, DefaultCheckpointCoordinator, StopMode,
};
pub use checkpoint_id_counter::{
    CheckpointIDCounter, StandaloneCheckpointIDCounter, INITIAL_CHECKPOINT_ID,
};
pub use committer::{
    CommitRequest, CommitRollback, Committable, Committer, CommitterStatus, PendingCommittable,
};
pub use completed_checkpoint_store::{
    CompletedCheckpointStore, StandaloneCompletedCheckpointStore,
};
pub use flink_state::{
    InputChannelStateHandle, OperatorStates, ResultSubpartitionStateHandle,
    StoredCompletedCheckpoint as CompletedCheckpoint, TaskStateSnapshot,
};
pub use operator_coordinator::{OperatorCoordinator, OperatorCoordinatorCheckpointContext};
pub use operator_state::TaskChannelState;
pub use pending_checkpoint::{CheckpointMetrics, PendingCheckpoint, TaskAcknowledgeResult};
pub use source_coordinator::SourceCoordinator;

use rh_common_error::{ErrorCode, RhError};

fn checkpoint_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}
