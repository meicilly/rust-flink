//! The session JobMaster asks its store for the starting checkpoint and next
//! ID. Expose a restore as an initial snapshot without publishing it into the
//! new job's checkpoint directory or taking ownership of the savepoint.
use flink_core::{JobID, OperatorID};
use flink_runtime_control::{CompletedCheckpoint, CompletedCheckpointStore, JobStatus};
use flink_state::{
    load_checkpoint_metadata_with_type, load_savepoint, CheckpointType, CompletedCheckpointPayload,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use crate::{ha::HaSession, jvm_worker_execution::JvmBarriers, JobGraphExecution};

pub(crate) type PendingRestores = Arc<Mutex<HashMap<JobID, PendingJob>>>;

pub(crate) struct PendingJob {
    pub streaming: bool,
    pub initial: Option<CompletedCheckpoint>,
    pub barriers: Option<Arc<JvmBarriers>>,
    pub ha: Option<HaSession>,
}

pub(crate) async fn load_initial_state(
    plan: &JobGraphExecution,
) -> Result<Option<(CheckpointType, CompletedCheckpoint)>> {
    let Some(path) = &plan.restore_savepoint_path else {
        return Ok(None);
    };
    let mixed = plan.has_jvm_worker_vertices();
    let streaming = plan.streaming_pipeline.is_some();
    let path = FsPath::new(path);
    let (kind, mut saved) = tokio::task::spawn_blocking(move || {
        if mixed || streaming {
            let file = if path.as_path().ends_with("_metadata") {
                path
            } else {
                path.join("_metadata")
            };
            load_checkpoint_metadata_with_type(&LocalFileSystem, &file)
        } else {
            load_savepoint(&LocalFileSystem, &path).map(|saved| (CheckpointType::Savepoint, saved))
        }
    })
    .await
    .map_err(|e| RhError::new(ErrorCode::Checkpoint, e.to_string()))??;
    let previous = OperatorID::from_bytes(*saved.job_id.as_bytes());
    if mixed {
        // Only the physical cursor changes ID. Never remap the first logical
        // operator's snapshot onto the TaskExecutor's counter.
        let cursor = saved
            .operator_states
            .remove(&previous)
            .ok_or_else(|| RhError::new(ErrorCode::Checkpoint, "missing JVM job source state"))?;
        saved.job_id = plan.graph.job_id;
        let current = OperatorID::from_bytes(*saved.job_id.as_bytes());
        if saved.operator_states.insert(current, cursor).is_some() {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "conflicting source and operator IDs",
            ));
        }
        return Ok(Some((kind, saved)));
    }
    // A bound application records the explicit ID. Session workers use the
    // generated ID of the source instead, including after a resubmission.
    let explicit = plan.source_operator();
    let state = explicit
        .and_then(|id| saved.operator_states.remove(&id))
        .or_else(|| saved.operator_states.remove(&previous));
    if !saved.operator_states.is_empty() && !plan.allow_non_restored_state {
        return Err(RhError::new(
            ErrorCode::Checkpoint,
            "savepoint contains unmapped operator state",
        ));
    }
    let Some(state) = state else {
        if streaming {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "missing streaming pipeline state",
            ));
        }
        return Ok(None);
    };
    saved.job_id = plan.graph.job_id;
    saved
        .operator_states
        .insert(OperatorID::from_bytes(*saved.job_id.as_bytes()), state);
    Ok(Some((kind, saved)))
}

pub(crate) struct RestoringStore {
    pub store: Arc<dyn CompletedCheckpointStore>,
    pub initial: Option<Arc<CompletedCheckpoint>>,
    pub barriers: Option<Arc<JvmBarriers>>,
    pub ha: Option<HaSession>,
}

impl RestoringStore {
    // Snapshot workers before taking the election lock. Only publication
    // and cleanup of shared files need to be fenced against a successor.
    fn publish<T>(&self, operation: impl FnOnce() -> Result<T>) -> Result<T> {
        match &self.ha {
            Some(session) => session.fenced(operation),
            None => operation(),
        }
    }
}

impl CompletedCheckpointStore for RestoringStore {
    fn save_savepoint(
        &self,
        mut payload: CompletedCheckpointPayload,
        location: &FsPath,
    ) -> Result<CompletedCheckpoint> {
        if let Some(barriers) = &self.barriers {
            barriers.snapshot(
                payload.checkpoint_id,
                payload.timestamp,
                &mut payload.operator_states,
            )?;
        }
        self.publish(|| self.store.save_savepoint(payload, location))
    }

    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        mut checkpoint: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>> {
        if let Some(barriers) = &self.barriers {
            let snapshot = Arc::make_mut(&mut checkpoint);
            barriers.snapshot(
                snapshot.checkpoint_id,
                snapshot.timestamp,
                &mut snapshot.operator_states,
            )?;
        }
        self.publish(|| self.store.add_checkpoint_and_subsume_oldest_one(checkpoint))
    }

    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        let stored = self.store.all_checkpoints();
        if stored.is_empty() {
            self.initial.iter().cloned().collect()
        } else {
            stored
        }
    }

    fn discard_incomplete_checkpoint(&self, id: u64) -> Result<()> {
        self.publish(|| self.store.discard_incomplete_checkpoint(id))
    }

    fn max_number_of_retained_checkpoints(&self) -> usize {
        self.store.max_number_of_retained_checkpoints()
    }

    fn shutdown(&self, status: JobStatus) -> Result<()> {
        // Internal source cancellation releases slots after a JVM failure.
        // Keep committed recovery points available for the next deployment.
        if status == JobStatus::Canceled && self.barriers.as_ref().is_some_and(|b| b.failed()) {
            self.store.shutdown(JobStatus::Suspended)
        } else {
            self.publish(|| self.store.shutdown(status))
        }
    }
}
