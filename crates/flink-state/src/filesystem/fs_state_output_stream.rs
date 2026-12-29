//! The registry exposes whole-file writes. Nothing leaves the stream until a
//! successful close, so dropping an unfinished stream only releases its buffer.
use super::unique_name;
use crate::{
    storage::{crc32, invalid},
    CheckpointMetadataOutputStream, CheckpointStateOutputStream, StreamStateHandle,
};
use flink_filesystems::{FileSystem, Path, WriteMode};
use rh_common_error::Result;
use rh_common_fs::{FsDataOutputStream, FsPath};
use std::{
    io::{self, Write},
    sync::Arc,
};

enum Target {
    File(Path),
    Directory(Path),
}

fn publish(fs: &dyn FileSystem, target: &Path, data: &[u8]) -> Result<StreamStateHandle> {
    fs.write_atomic(target, data, WriteMode::NoOverwrite)?;
    Ok(StreamStateHandle::File {
        path: FsPath::new(target.to_string()),
        size: data.len() as u64,
    })
}

// Keep the checksum in the generated name so it travels with the existing
// handle format. No sidecar or second commit is needed, even on object stores.
pub(super) fn publish_state(
    fs: &dyn FileSystem,
    directory: &Path,
    data: &[u8],
) -> Result<StreamStateHandle> {
    let name = format!("state-{}.crc32-{:08x}", unique_name(), crc32(data));
    publish(fs, &directory.join(&name)?, data)
}

pub(super) fn verify_state(path: &Path, data: &[u8]) -> Result<()> {
    let name = path.path().rsplit('/').next().unwrap_or_default();
    if let Some((_, checksum)) = name
        .strip_prefix("state-")
        .and_then(|s| s.rsplit_once(".crc32-"))
    {
        if checksum.len() != 8 || u32::from_str_radix(checksum, 16).ok() != Some(crc32(data)) {
            return Err(invalid("checkpoint state CRC32 mismatch"));
        }
    }
    Ok(())
}

/// A buffered state stream for a registry filesystem. Flush and sync check
/// liveness. Publication and durability are delegated to `write_atomic` on close.
pub struct FsStateOutputStream {
    fs: Arc<dyn FileSystem>,
    target: Target,
    file_state_threshold: usize,
    buffer: Option<Vec<u8>>,
}

impl FsStateOutputStream {
    /// Use an explicit destination. Storage locations generate unique names
    /// with checksums instead. The buffer size is an initial capacity in bytes.
    pub fn new(
        fs: Arc<dyn FileSystem>,
        target_path: Path,
        file_state_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        Self {
            fs,
            target: Target::File(target_path),
            file_state_threshold,
            buffer: Some(Vec::with_capacity(write_buffer_size)),
        }
    }

    pub(super) fn in_directory(
        fs: Arc<dyn FileSystem>,
        directory: Path,
        file_state_threshold: usize,
        write_buffer_size: usize,
    ) -> Self {
        Self {
            fs,
            target: Target::Directory(directory),
            file_state_threshold,
            buffer: Some(Vec::with_capacity(write_buffer_size)),
        }
    }

    fn closed() -> io::Error {
        io::Error::new(io::ErrorKind::BrokenPipe, "closed checkpoint stream")
    }

    pub fn pos(&self) -> io::Result<u64> {
        Ok(self.buffer.as_ref().ok_or_else(Self::closed)?.len() as u64)
    }

    pub fn close_and_abort(&mut self) -> Result<()> {
        self.buffer = None;
        Ok(())
    }

    pub fn close_and_get_handle(&mut self) -> Result<Option<StreamStateHandle>> {
        // Take the buffer before any fallible I/O. A failed close cannot be
        // retried and must never delete a competing writer's committed file.
        let data = self.buffer.take().ok_or_else(Self::closed)?;
        if data.is_empty() {
            return Ok(None);
        }
        if data.len() <= self.file_state_threshold {
            return Ok(Some(StreamStateHandle::Inline(data.into())));
        }
        let fs = self.fs.as_ref();
        match &self.target {
            Target::File(path) => publish(fs, path, &data),
            Target::Directory(dir) => publish_state(fs, dir, &data),
        }
        .map(Some)
    }
}

impl Write for FsStateOutputStream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        let buffer = self.buffer.as_mut().ok_or_else(Self::closed)?;
        buffer.extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.pos().map(|_| ())
    }
}

impl FsDataOutputStream for FsStateOutputStream {
    fn position(&mut self) -> io::Result<u64> {
        self.pos()
    }

    fn sync(&mut self) -> io::Result<()> {
        self.flush()
    }
}

impl CheckpointStateOutputStream for FsStateOutputStream {
    fn close_and_get_handle(mut self: Box<Self>) -> Result<Option<StreamStateHandle>> {
        FsStateOutputStream::close_and_get_handle(&mut self)
    }
}

/// The metadata file is the final, non-empty commit record, never inline.
pub struct FsMetadataOutputStream(FsStateOutputStream);

impl FsMetadataOutputStream {
    pub fn new(fs: Arc<dyn FileSystem>, metadata_path: Path, write_buffer_size: usize) -> Self {
        Self(FsStateOutputStream::new(
            fs,
            metadata_path,
            0,
            write_buffer_size,
        ))
    }
}

impl Write for FsMetadataOutputStream {
    fn write(&mut self, data: &[u8]) -> io::Result<usize> {
        self.0.write(data)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl FsDataOutputStream for FsMetadataOutputStream {
    fn position(&mut self) -> io::Result<u64> {
        self.0.position()
    }

    fn sync(&mut self) -> io::Result<()> {
        self.0.sync()
    }
}

impl CheckpointMetadataOutputStream for FsMetadataOutputStream {
    fn close_and_finalize_checkpoint(&mut self) -> Result<StreamStateHandle> {
        self.0
            .close_and_get_handle()?
            .ok_or_else(|| invalid("empty checkpoint metadata"))
    }

    fn close_and_abort(&mut self) -> Result<()> {
        self.0.close_and_abort()
    }
}
