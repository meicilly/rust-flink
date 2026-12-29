//! Synchronous, scheme-routed file systems for Flink sources, sinks and storage.
//! A registry owns its built-ins, including a shared in-memory namespace.
//!
//! ```
//! use flink_filesystems::{FileSystemRegistry, WriteMode};
//!
//! let registry = FileSystemRegistry::new();
//! let (fs, path) = registry.resolve("mem://job/checkpoints/42")?;
//! fs.write_atomic(&path, b"state", WriteMode::NoOverwrite)?;
//! assert_eq!(fs.read(&path)?, b"state");
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

pub mod crypto;
pub mod hdfs;
mod http;
mod local;
mod memory;
mod object_store;
pub mod oss;
mod path;
mod registry;
pub mod s3;

pub use hdfs::{
    HadoopFileSystem, HadoopFileSystemFactory, TlsConfig, WebHdfsConfig, WebHdfsFileSystemFactory,
};
pub use local::LocalFileSystem;
pub use memory::MemoryFileSystem;
pub use oss::{OssConfig, OssFileSystem, OssFileSystemFactory, OssSignatureVersion};
pub use path::Path;
pub use registry::{FileSystemFactory, FileSystemRegistry};
pub use s3::{S3Config, S3FileSystem, S3FileSystemFactory};

use rh_common_error::{ErrorCode, Result, RhError};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileStatus {
    pub path: Path,
    /// Length in bytes, or zero for a directory.
    pub len: u64,
    pub is_dir: bool,
    /// Milliseconds since the Unix epoch.
    pub modified_time_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WriteMode {
    NoOverwrite,
    Overwrite,
}

/// Whole-file operations. Each path must belong to this file system's scheme.
pub trait FileSystem: Send + Sync {
    fn scheme(&self) -> &str;
    fn exists(&self, path: &Path) -> Result<bool>;
    fn stat(&self, path: &Path) -> Result<FileStatus>;
    fn read(&self, path: &Path) -> Result<Vec<u8>>;
    /// Create missing parent directories and write the complete file.
    fn write(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()>;
    /// Publish the complete contents in one step. Readers cannot see partial data.
    fn write_atomic(&self, path: &Path, data: &[u8], mode: WriteMode) -> Result<()>;
    /// Move within a file system. The destination parent must already exist.
    fn rename_atomic(&self, src: &Path, dst: &Path, mode: WriteMode) -> Result<()>;
    fn delete(&self, path: &Path, recursive: bool) -> Result<()>;
    fn mkdirs(&self, path: &Path) -> Result<()>;
    /// Return immediate children in path order, or the file's own status.
    fn list_status(&self, path: &Path) -> Result<Vec<FileStatus>>;
}

fn millis(time: SystemTime) -> i64 {
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => duration.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

/// Stage beside the destination so publication stays within the same authority.
/// Only remove a temporary object after a successful exclusive create.
fn stage_and_rename(fs: &dyn FileSystem, path: &Path, data: &[u8], mode: WriteMode) -> Result<()> {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(0);
    path.ensure_scheme(fs.scheme())?;
    if path.path().ends_with('/') {
        return Err(http::error("cannot write a directory"));
    }
    let uri = path.to_string();
    let (parent, _) = uri
        .rsplit_once('/')
        .ok_or_else(|| http::error("missing parent"))?;
    let id = NEXT.fetch_add(1, Ordering::Relaxed);
    let timestamp = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let tmp = Path::parse(&format!(
        "{parent}/.flink-{}-{timestamp}-{id}.tmp",
        std::process::id()
    ))?;
    fs.write(&tmp, data, WriteMode::NoOverwrite)?;
    if let Err(err) = fs.rename_atomic(&tmp, path, mode) {
        let _ = fs.delete(&tmp, false);
        return Err(err);
    }
    Ok(())
}

fn poisoned<T>(_: std::sync::PoisonError<T>) -> RhError {
    RhError::new(ErrorCode::Internal, "filesystem lock poisoned")
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod remote_tests;
