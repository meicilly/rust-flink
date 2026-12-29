//! Source V2 callbacks corresponding to OperatorCoordinator and
//! runtime.checkpoint.OperatorCoordinatorCheckpointContext.
use super::{operator_state, CompletedCheckpoint};
use async_trait::async_trait;
use flink_core::OperatorID;
use rh_common_error::Result;
use std::sync::Arc;

/// A job-side operator, e.g. a source split enumerator. The snapshot future
/// must establish the checkpoint cut before returning. It can be cancelled
/// on timeout or abort. Different checkpoint IDs may be in flight together.
#[async_trait]
pub trait OperatorCoordinator: Send + Sync {
    async fn checkpoint_coordinator(&self, checkpoint_id: u64) -> Result<Vec<u8>>;

    /// Release any event gate held for a trigger that did not finish.
    fn abort_current_triggering(&self, _checkpoint_id: u64) {}

    fn notify_checkpoint_complete(&self, checkpoint_id: u64);
    fn notify_checkpoint_aborted(&self, _checkpoint_id: u64) {}

    /// An operator added since the snapshot receives None, distinct from an
    /// operator that saved an empty byte array.
    fn reset_to_checkpoint(&self, checkpoint_id: u64, state: Option<&[u8]>) -> Result<()>;
}

/// Stable identity paired with the callbacks used for a single job.
#[derive(Clone)]
pub struct OperatorCoordinatorCheckpointContext {
    pub operator_id: OperatorID,
    pub coordinator: Arc<dyn OperatorCoordinator>,
}

impl OperatorCoordinatorCheckpointContext {
    /// Inspect the coordinator bytes in either a checkpoint or a loaded savepoint.
    pub fn state(
        checkpoint: &CompletedCheckpoint,
        operator_id: OperatorID,
    ) -> Result<Option<&[u8]>> {
        operator_state::read(
            &checkpoint.operator_states,
            operator_id,
            operator_state::COORDINATOR,
        )
    }

    pub(super) fn reset(&self, checkpoint: &CompletedCheckpoint) -> Result<()> {
        self.coordinator.reset_to_checkpoint(
            checkpoint.checkpoint_id,
            Self::state(checkpoint, self.operator_id)?,
        )
    }
}
