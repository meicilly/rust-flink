use super::{checkpoint_error, CompletedCheckpoint};
use crate::JobStatus;
use flink_core::JobID;
use flink_state::{CompletedCheckpointPayload, FsCompletedCheckpointStore};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

pub trait CompletedCheckpointStore: Send + Sync {
    /// Publish in a dedicated directory, outside the retained checkpoint index.
    fn save_savepoint(
        &self,
        _payload: CompletedCheckpointPayload,
        _location: &FsPath,
    ) -> Result<CompletedCheckpoint> {
        Err(checkpoint_error("store does not support savepoints"))
    }

    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>>;
    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>>;
    fn latest_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.all_checkpoints().pop()
    }
    /// Only the store can determine whether a private directory was published.
    fn discard_incomplete_checkpoint(&self, _id: u64) -> Result<()> {
        Ok(())
    }
    fn max_number_of_retained_checkpoints(&self) -> usize;
    fn shutdown(&self, status: JobStatus) -> Result<()>;
}

pub struct StandaloneCompletedCheckpointStore {
    max_retained: usize,
    checkpoints: Mutex<BTreeMap<u64, Arc<CompletedCheckpoint>>>,
}

impl StandaloneCompletedCheckpointStore {
    pub fn new(max_retained: usize) -> Result<Self> {
        if max_retained == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "must retain at least one checkpoint",
            ));
        }
        Ok(Self {
            max_retained,
            checkpoints: Mutex::default(),
        })
    }
}

impl CompletedCheckpointStore for StandaloneCompletedCheckpointStore {
    fn save_savepoint(
        &self,
        payload: CompletedCheckpointPayload,
        location: &FsPath,
    ) -> Result<CompletedCheckpoint> {
        // Even an in-memory job needs the filesystem store's handle copying and
        // atomic metadata publication. Never run index recovery on a user path.
        let scratch = std::env::temp_dir().join(format!("flink-store-{}", JobID::new()));
        std::fs::create_dir(&scratch)?;
        let result = FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            FsPath::new(&scratch),
            payload.job_id,
            1,
        )
        .and_then(|store| store.save_savepoint(payload, location));
        let _ = std::fs::remove_dir(scratch);
        result
    }

    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>> {
        let mut checkpoints = self.checkpoints.lock().unwrap();
        checkpoints.insert(checkpoint.checkpoint_id, checkpoint);
        if checkpoints.len() > self.max_retained {
            return Ok(checkpoints.pop_first().map(|(_, checkpoint)| checkpoint));
        }
        Ok(None)
    }

    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.checkpoints.lock().unwrap().values().cloned().collect()
    }

    fn latest_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.checkpoints
            .lock()
            .unwrap()
            .last_key_value()
            .map(|(_, c)| c.clone())
    }

    fn max_number_of_retained_checkpoints(&self) -> usize {
        self.max_retained
    }

    fn shutdown(&self, _status: JobStatus) -> Result<()> {
        self.checkpoints.lock().unwrap().clear();
        Ok(())
    }
}

impl CompletedCheckpointStore for FsCompletedCheckpointStore {
    fn discard_incomplete_checkpoint(&self, id: u64) -> Result<()> {
        self.cleanup_aborted_checkpoint(id).map(|_| ())
    }

    fn save_savepoint(
        &self,
        payload: CompletedCheckpointPayload,
        location: &FsPath,
    ) -> Result<CompletedCheckpoint> {
        self.save_savepoint(payload, location)
    }

    fn add_checkpoint_and_subsume_oldest_one(
        &self,
        checkpoint: Arc<CompletedCheckpoint>,
    ) -> Result<Option<Arc<CompletedCheckpoint>>> {
        self.add_checkpoint_and_subsume_oldest_one(CompletedCheckpointPayload {
            job_id: checkpoint.job_id,
            checkpoint_id: checkpoint.checkpoint_id,
            timestamp: checkpoint.timestamp,
            completion_timestamp: checkpoint.completion_timestamp,
            operator_states: checkpoint.operator_states.clone(),
        })
    }

    fn all_checkpoints(&self) -> Vec<Arc<CompletedCheckpoint>> {
        self.all_checkpoints()
    }

    fn latest_checkpoint(&self) -> Option<Arc<CompletedCheckpoint>> {
        self.latest_checkpoint()
    }

    fn max_number_of_retained_checkpoints(&self) -> usize {
        self.max_number_of_retained_checkpoints()
    }

    fn shutdown(&self, status: JobStatus) -> Result<()> {
        self.shutdown(!status.is_globally_terminal())
    }
}
