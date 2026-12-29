//! Participants in a job's checkpoint cut. A notification captures the same
//! registrations as the trigger, even if the job replaces them after the cut.
use super::{
    checkpoint_error, committer_operator::CommitterOperator, operator_state,
    sink_coordinator::SinkCheckpoint, CompletedCheckpoint, OperatorCoordinatorCheckpointContext,
    PendingCheckpoint,
};
use flink_core::OperatorID;
use rh_common_error::Result;
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
};

pub(super) type CoordinatorSnapshots = Vec<(OperatorID, Vec<u8>)>;

// Keep post-cut records out of the writer until all local sinks are sealed.
// A guard releases the gate on errors and cancellation as well as success.
struct Triggering<'a>(&'a AtomicUsize);

impl Drop for Triggering<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

#[derive(Default, Clone)]
pub(super) struct CheckpointListeners {
    pub operators: Vec<OperatorCoordinatorCheckpointContext>,
    pub committers: BTreeMap<OperatorID, Arc<CommitterOperator>>,
    pub sinks: BTreeMap<OperatorID, Arc<dyn SinkCheckpoint>>,
    triggering: Arc<AtomicUsize>,
}

impl CheckpointListeners {
    pub fn is_empty(&self) -> bool {
        self.operators.is_empty() && !self.has_sinks()
    }

    pub fn has_sinks(&self) -> bool {
        !self.committers.is_empty() || !self.sinks.is_empty()
    }

    pub fn emission_gate(&self) -> impl Fn() -> bool + Send + 'static {
        let triggering = self.triggering.clone();
        move || triggering.load(Ordering::Acquire) == 0
    }

    pub async fn snapshot_coordinators(&self, id: u64) -> Result<CoordinatorSnapshots> {
        self.triggering.fetch_add(1, Ordering::AcqRel);
        let _guard = Triggering(&self.triggering);
        let mut snapshots = Vec::with_capacity(self.operators.len());
        for context in &self.operators {
            let bytes = context.coordinator.checkpoint_coordinator(id).await?;
            snapshots.push((context.operator_id, bytes));
        }
        for sink in self.sinks.values() {
            let sink = sink.clone();
            tokio::task::spawn_blocking(move || sink.prepare(id))
                .await
                .map_err(|e| checkpoint_error(format!("sink preparation: {e}")))??;
        }
        Ok(snapshots)
    }

    /// Merge only after all task ACKs, so a task cannot overwrite its
    /// coordinator's handle, even when both belong to the same operator.
    pub fn attach_state(
        &self,
        pending: &mut PendingCheckpoint,
        snapshots: CoordinatorSnapshots,
    ) -> Result<()> {
        let states = &mut pending.operator_states;
        for (operator, bytes) in snapshots {
            operator_state::write(states, operator, operator_state::COORDINATOR, bytes)?;
        }
        for (&operator, committer) in &self.committers {
            if let Some(bytes) = committer.snapshot(pending.checkpoint_id)? {
                operator_state::write(states, operator, operator_state::COMMITTER, bytes)?;
            }
        }
        for sink in self.sinks.values() {
            sink.attach(pending.checkpoint_id, states)?;
        }
        Ok(())
    }

    pub fn notify_checkpoint_complete(&self, id: u64, final_barrier: bool) -> Result<()> {
        for context in &self.operators {
            context.coordinator.notify_checkpoint_complete(id);
        }
        self.commit(id, final_barrier)
    }

    fn commit(&self, id: u64, final_barrier: bool) -> Result<()> {
        // Do not skip a different sink because a previous sink failed.
        let mut result = Ok(());
        for (operator, committer) in &self.committers {
            result = result.and(
                committer
                    .notify_checkpoint_complete(id, final_barrier)
                    .map_err(|e| checkpoint_error(format!("committer {operator}: {e}"))),
            );
        }
        for sink in self.sinks.values() {
            result = result.and(sink.complete(id, final_barrier));
        }
        result
    }

    pub fn notify_checkpoint_aborted(&self, id: u64, triggering: bool, reason: &str) {
        if triggering {
            for context in &self.operators {
                context.coordinator.abort_current_triggering(id);
            }
        }
        for context in &self.operators {
            context.coordinator.notify_checkpoint_aborted(id);
        }
        for committer in self.committers.values() {
            committer.notify_checkpoint_aborted(id, reason);
        }
        for sink in self.sinks.values() {
            sink.abort(id);
        }
    }

    pub fn restore(&self, checkpoint: &CompletedCheckpoint) -> Result<()> {
        let id = checkpoint.checkpoint_id;
        for context in &self.operators {
            context.reset(checkpoint)?;
        }
        for (&operator, committer) in &self.committers {
            let bytes = operator_state::read(
                &checkpoint.operator_states,
                operator,
                operator_state::COMMITTER,
            )?;
            committer.restore(id, bytes)?;
        }
        for sink in self.sinks.values() {
            sink.restore(checkpoint)?;
        }
        // Restoring a durable cut authorizes replay, even if the original
        // process failed before sending the completion notification.
        self.commit(id, false)
    }
}
