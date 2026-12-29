use crate::api::runtime::savepoint_loader::local_directory;
use flink_core::JobID;
use flink_state::{CompletedCheckpointPayload, FsCompletedCheckpointStore};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::{fs, path::Path, sync::Arc};

/// Publishes one local savepoint. All referenced files are copied before
/// the store atomically commits the savepoint's metadata.
pub struct SavepointOutputFormat {
    directory: FsPath,
}

impl SavepointOutputFormat {
    pub fn new(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            directory: local_directory(path.as_ref())?,
        })
    }

    /// An existing checkpoint or savepoint at the destination is an error.
    pub fn write_record(&self, payload: CompletedCheckpointPayload) -> Result<()> {
        // The public store owns a checkpoint index and sweeps stale files on
        // open. Isolate it from both the user's files and the savepoint itself.
        let parent = self.directory.as_path().parent().ok_or_else(|| {
            RhError::new(
                ErrorCode::Config,
                "expected a savepoint directory below the filesystem root",
            )
        })?;
        fs::create_dir_all(parent)?;
        let scratch = parent.join(format!(".checkpoints-{}", JobID::new()));
        fs::create_dir(&scratch)?;
        let result = FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            FsPath::new(&scratch),
            payload.job_id,
            1,
        )
        .and_then(|store| store.save_savepoint(payload, &self.directory));
        let _ = fs::remove_dir(scratch);
        result.map(|_| ())
    }
}
