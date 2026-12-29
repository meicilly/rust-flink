//! Filesystem checkpoint storage for both streaming and URI-based filesystems.
mod fs_checkpoint_storage;
mod fs_state_output_stream;

pub use fs_checkpoint_storage::{
    FsCheckpointStorage, FsCheckpointStorageAccess, FsCheckpointStorageLocation,
};
pub use fs_state_output_stream::{FsMetadataOutputStream, FsStateOutputStream};

use crate::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CheckpointedStateScope, StreamStateHandle,
};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsDataOutputStream, FsPath};
use std::{
    collections::BTreeSet,
    ffi::OsStr,
    io::{self, BufWriter, Write},
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
    time::SystemTime,
};

pub(crate) fn checkpoint_id(name: &OsStr) -> Option<u64> {
    let suffix = name.to_str()?.strip_prefix("chk-")?;
    let id = suffix.parse::<u64>().ok()?;
    (suffix == id.to_string()).then_some(id)
}

fn is_temp(name: &OsStr) -> bool {
    name.as_encoded_bytes().ends_with(b".tmp")
}

// FileSystem has no listing operation. Only enumerate local paths, keeping
// the original FsPath (including any file:// prefix) for all file I/O.
pub(crate) fn local_path(base: &FsPath) -> Option<&Path> {
    let path = base.as_path();
    match path.to_str().and_then(|s| s.split_once("://")) {
        Some(("file", path)) if path.starts_with('/') => Some(Path::new(path)),
        Some(_) => None,
        None => Some(path),
    }
}

// State streams and the completed checkpoint store can share a directory
// without sharing a lock. Register before create and release after rename/abort.
static ACTIVE_TEMPS: Mutex<BTreeSet<PathBuf>> = Mutex::new(BTreeSet::new());

pub(crate) struct TempPath(FsPath);

impl TempPath {
    pub(crate) fn new(dir: &FsPath) -> Self {
        let path = dir.join(format!(".{}.tmp", unique_name()));
        if let Some(local) = local_path(&path) {
            ACTIVE_TEMPS.lock().insert(local.to_owned());
        }
        Self(path)
    }

    pub(crate) fn active_in(dir: &FsPath) -> bool {
        local_path(dir).is_some_and(|dir| ACTIVE_TEMPS.lock().iter().any(|p| p.starts_with(dir)))
    }
}

impl std::ops::Deref for TempPath {
    type Target = FsPath;

    fn deref(&self) -> &FsPath {
        &self.0
    }
}

impl Drop for TempPath {
    fn drop(&mut self) {
        if let Some(local) = local_path(&self.0) {
            ACTIVE_TEMPS.lock().remove(local);
        }
    }
}

/// Discover checkpoint IDs and sweep temporary files in the same pass.
/// Only descend into checkpoint and explicitly requested state directories.
pub(crate) fn sweep_checkpoint_temps(
    fs: &dyn FileSystem,
    base: &FsPath,
    state_dirs: &[&str],
) -> Result<(BTreeSet<u64>, usize)> {
    let mut ids = BTreeSet::new();
    let mut removed = 0;
    let Some(root) = local_path(base) else {
        return Ok((ids, removed));
    };
    let mut pending = vec![(root.to_owned(), base.clone())];
    while let Some((path, dir)) = pending.pop() {
        let entries = match std::fs::read_dir(path) {
            Ok(entries) => entries,
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        for entry in entries {
            let entry = entry?;
            let name = entry.file_name();
            let kind = entry.file_type()?;
            if kind.is_dir() {
                if dir == *base {
                    if let Some(id) = checkpoint_id(&name) {
                        ids.insert(id);
                    } else if !state_dirs.iter().any(|&s| name == s) {
                        continue;
                    }
                }
                pending.push((entry.path(), dir.join(name)));
            } else if kind.is_file()
                && is_temp(&name)
                && !ACTIVE_TEMPS.lock().contains(&entry.path())
            {
                let file = dir.join(name);
                match fs.delete(&file, false) {
                    Ok(()) => removed += 1,
                    // A concurrent rename or abort may have won the race.
                    Err(_) if !fs.exists(&file)? => continue,
                    Err(e) => return Err(e),
                }
            }
        }
    }
    Ok((ids, removed))
}

fn unique_name() -> String {
    static SEQUENCE: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!(
        "{nanos:x}-{:x}-{:x}",
        std::process::id(),
        SEQUENCE.fetch_add(1, Ordering::Relaxed)
    )
}

pub struct FsCheckpointStateOutputStream {
    fs: Arc<dyn FileSystem>,
    directory: FsPath,
    write_buffer_size: usize,
    file_state_threshold: usize,
    inline: Vec<u8>,
    file: Option<BufWriter<Box<dyn FsDataOutputStream>>>,
    temporary: Option<TempPath>,
    size: u64,
    failed: bool,
}

impl FsCheckpointStateOutputStream {
    pub fn new(
        fs: Arc<dyn FileSystem>,
        directory: FsPath,
        write_buffer_size: usize,
        file_state_threshold: usize,
    ) -> Self {
        Self {
            fs,
            directory,
            write_buffer_size,
            file_state_threshold,
            inline: Vec::new(),
            file: None,
            temporary: None,
            size: 0,
            failed: false,
        }
    }

    fn spill(&mut self) -> io::Result<()> {
        self.fs.mkdirs(&self.directory).map_err(io::Error::other)?;
        let path = TempPath::new(&self.directory);
        let file = self.fs.create(&path, false).map_err(io::Error::other)?;
        self.temporary = Some(path);
        let mut writer = BufWriter::with_capacity(self.write_buffer_size, file);
        writer.write_all(&self.inline)?;
        self.inline = Vec::new();
        self.file = Some(writer);
        Ok(())
    }

    // A failed partial write or flush must never be published by a later close.
    fn check_open(&self) -> io::Result<()> {
        if self.failed {
            Err(io::Error::other("checkpoint stream has failed"))
        } else {
            Ok(())
        }
    }
}

impl Write for FsCheckpointStateOutputStream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.check_open()?;
        let size = self
            .size
            .checked_add(data.len() as u64)
            .ok_or_else(|| io::Error::other("checkpoint too large"))?;
        if size <= self.file_state_threshold as u64 {
            self.inline.extend_from_slice(data);
        } else {
            self.failed = true;
            if self.file.is_none() {
                self.spill()?;
            }
            self.file.as_mut().unwrap().write_all(data)?;
            self.failed = false;
        }
        self.size = size;
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.check_open()?;
        if let Some(file) = &mut self.file {
            self.failed = true;
            file.flush()?;
            self.failed = false;
        }
        Ok(())
    }
}

impl FsDataOutputStream for FsCheckpointStateOutputStream {
    fn position(&mut self) -> io::Result<u64> {
        Ok(self.size)
    }

    fn sync(&mut self) -> io::Result<()> {
        self.flush()?;
        if let Some(file) = &mut self.file {
            self.failed = true;
            file.get_mut().sync()?;
            self.failed = false;
        }
        Ok(())
    }
}

impl CheckpointStateOutputStream for FsCheckpointStateOutputStream {
    fn close_and_get_handle(mut self: Box<Self>) -> Result<Option<StreamStateHandle>> {
        self.check_open()?;
        if self.size == 0 {
            return Ok(None);
        }
        if self.file.is_none() {
            return Ok(Some(StreamStateHandle::Inline(
                std::mem::take(&mut self.inline).into(),
            )));
        }
        self.sync()?;
        drop(self.file.take());
        let path = self.directory.join(unique_name());
        self.fs.rename(self.temporary.as_ref().unwrap(), &path)?;
        self.temporary = None;
        Ok(Some(StreamStateHandle::File {
            path,
            size: self.size,
        }))
    }
}

impl Drop for FsCheckpointStateOutputStream {
    fn drop(&mut self) {
        if let Some(path) = self.temporary.take() {
            drop(self.file.take());
            let _ = self.fs.delete(&path, false);
        }
    }
}

#[derive(Clone)]
pub struct FsCheckpointStreamFactory {
    fs: Arc<dyn FileSystem>,
    exclusive: FsPath,
    shared: FsPath,
    write_buffer_size: usize,
    file_state_threshold: usize,
}

impl FsCheckpointStreamFactory {
    pub fn new(
        fs: Arc<dyn FileSystem>,
        exclusive: FsPath,
        shared: FsPath,
        write_buffer_size: usize,
        file_state_threshold: usize,
    ) -> Self {
        Self {
            fs,
            exclusive,
            shared,
            write_buffer_size,
            file_state_threshold,
        }
    }

    fn stream(
        &self,
        scope: CheckpointedStateScope,
        threshold: usize,
    ) -> Box<FsCheckpointStateOutputStream> {
        let directory = match scope {
            CheckpointedStateScope::Exclusive => &self.exclusive,
            CheckpointedStateScope::Shared => &self.shared,
        };
        Box::new(FsCheckpointStateOutputStream::new(
            self.fs.clone(),
            directory.clone(),
            self.write_buffer_size,
            threshold,
        ))
    }

    pub(crate) fn duplicate_one(
        &self,
        handle: &StreamStateHandle,
        scope: CheckpointedStateScope,
    ) -> Result<StreamStateHandle> {
        let StreamStateHandle::File { path, size } = handle else {
            return Ok(handle.clone());
        };
        let mut input = self.fs.open(path)?;
        let mut output = self.stream(scope, 0);
        if io::copy(&mut input, &mut output)? != *size {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "checkpoint file size mismatch",
            ));
        }
        Ok(output
            .close_and_get_handle()?
            .unwrap_or_else(|| StreamStateHandle::Inline(Default::default())))
    }
}

impl CheckpointStreamFactory for FsCheckpointStreamFactory {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>> {
        Ok(self.stream(scope, self.file_state_threshold))
    }

    fn duplicate(
        &self,
        handles: &[StreamStateHandle],
        scope: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>> {
        let mut copies = Vec::with_capacity(handles.len());
        for handle in handles {
            match self.duplicate_one(handle, scope) {
                Ok(copy) => copies.push(copy),
                Err(error) => {
                    for copy in &copies {
                        if let StreamStateHandle::File { path, .. } = copy {
                            let _ = self.fs.delete(path, false);
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok(copies)
    }
}
