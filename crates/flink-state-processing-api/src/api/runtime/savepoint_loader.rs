use super::SavepointMetadataV2;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FsPath, LocalFileSystem};
use std::path::Path;

pub struct SavepointLoader;

impl SavepointLoader {
    /// Load a local directory or file URI. The state loader checks the CRC
    /// and the savepoint type before returning any operator handles.
    pub fn load_savepoint_metadata(path: impl AsRef<Path>) -> Result<SavepointMetadataV2> {
        let directory = local_directory(path.as_ref())?;
        let checkpoint = flink_state::load_savepoint(&LocalFileSystem, &directory)?;
        SavepointMetadataV2::from_checkpoint(checkpoint)
    }
}

pub(crate) fn local_directory(path: &Path) -> Result<FsPath> {
    let path = path
        .to_str()
        .ok_or_else(|| RhError::new(ErrorCode::Config, "savepoint path must be UTF-8"))?;
    let local = flink_filesystems::Path::parse(path)?.to_local()?;
    // File handles embedded in a new savepoint must survive a change of cwd.
    Ok(FsPath::new(std::path::absolute(local.as_path())?))
}
