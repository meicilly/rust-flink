use super::uri;
use crate::{CommitRequest, CommitStatus, Committer, Sink, SinkWriter};
use flink_core::OperatorID;
use flink_filesystems::{FileSystem, FileSystemRegistry, Path, WriteMode};
use flink_formats::SerializationSchema;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{marker::PhantomData, sync::Arc};

/// A recoverable, immutable part file awaiting publication.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileCommittable {
    #[serde(with = "uri")]
    pub pending_path: Path,
    #[serde(with = "uri")]
    pub final_path: Path,
}

/// Writes one part per non-empty batch to the given output directory.
pub struct FileSink<T, F> {
    fs: Arc<dyn FileSystem>,
    directory: Path,
    format: Arc<F>,
    delimiter: u8,
    marker: PhantomData<fn(&T)>,
}

impl<T, F: SerializationSchema<T>> FileSink<T, F> {
    pub fn new(registry: &FileSystemRegistry, directory: &str, format: F) -> Result<Self> {
        let (fs, directory) = registry.resolve(directory)?;
        Ok(Self {
            fs,
            directory,
            format: Arc::new(format),
            delimiter: b'\n',
            marker: PhantomData,
        })
    }

    /// Select a single byte separating messages. It must not occur in the payload.
    pub fn with_record_delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }
}

impl<T, F: SerializationSchema<T>> Sink<T> for FileSink<T, F> {
    type Committable = FileCommittable;
    type Writer = FileSinkWriter<T, F>;
    type Committer = FileCommitter;

    fn create_writer(&self) -> Result<Self::Writer> {
        self.fs.mkdirs(&self.directory)?;
        Ok(FileSinkWriter {
            fs: self.fs.clone(),
            directory: self.directory.clone(),
            format: self.format.clone(),
            delimiter: self.delimiter,
            writer_id: OperatorID::new(),
            part: 0,
            buffer: Vec::new(),
            staged_len: 0,
            finished: false,
            marker: PhantomData,
        })
    }

    fn create_committer(&self) -> Result<Option<Self::Committer>> {
        Ok(Some(FileCommitter {
            fs: self.fs.clone(),
        }))
    }
}

pub struct FileSinkWriter<T, F> {
    fs: Arc<dyn FileSystem>,
    directory: Path,
    format: Arc<F>,
    delimiter: u8,
    writer_id: OperatorID,
    part: u64,
    // The filesystem offers whole-file writes. Keep the current batch until
    // prepare_commit so a flush followed by more writes can extend the part.
    buffer: Vec<u8>,
    staged_len: usize,
    finished: bool,
    marker: PhantomData<fn(&T)>,
}

impl<T, F> FileSinkWriter<T, F> {
    fn paths(&self) -> Result<FileCommittable> {
        let name = format!("part-{}-{:020}", self.writer_id, self.part);
        Ok(FileCommittable {
            pending_path: self.directory.join(&format!(".{name}.pending"))?,
            final_path: self.directory.join(&name)?,
        })
    }

    fn abort(&mut self) -> Result<()> {
        if self.staged_len != 0 {
            self.fs.delete(&self.paths()?.pending_path, false)?;
            self.staged_len = 0;
        }
        self.buffer.clear();
        self.finished = true;
        Ok(())
    }
}

impl<T, F: SerializationSchema<T>> SinkWriter<T> for FileSinkWriter<T, F> {
    type Committable = FileCommittable;

    fn write(&mut self, element: &T, _: Option<i64>) -> Result<()> {
        if self.finished {
            return Err(RhError::new(ErrorCode::State, "file writer is finished"));
        }
        let bytes = self.format.serialize(element)?;
        // CSV already supplies its terminator. JSON normally needs one.
        let payload = bytes.strip_suffix(&[self.delimiter]).unwrap_or(&bytes);
        if payload.contains(&self.delimiter) {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "serialized record contains the file record delimiter",
            ));
        }
        self.buffer.extend_from_slice(payload);
        self.buffer.push(self.delimiter);
        Ok(())
    }

    fn flush(&mut self, end_of_input: bool) -> Result<()> {
        if self.buffer.len() != self.staged_len {
            let mode = if self.staged_len == 0 {
                WriteMode::NoOverwrite
            } else {
                WriteMode::Overwrite
            };
            self.fs
                .write_atomic(&self.paths()?.pending_path, &self.buffer, mode)?;
            self.staged_len = self.buffer.len();
        }
        self.finished |= end_of_input;
        Ok(())
    }

    fn prepare_commit(&mut self) -> Result<Vec<Self::Committable>> {
        if self.buffer.is_empty() {
            return Ok(Vec::new());
        }
        self.flush(false)?;
        let sealed = self.paths()?;
        // This writer can no longer modify or clean up the sealed part.
        self.part += 1;
        self.buffer.clear();
        self.staged_len = 0;
        Ok(vec![sealed])
    }

    fn close(&mut self) -> Result<()> {
        self.abort()
    }
}

impl<T, F> Drop for FileSinkWriter<T, F> {
    fn drop(&mut self) {
        let _ = self.abort();
    }
}

pub struct FileCommitter {
    fs: Arc<dyn FileSystem>,
}

impl Committer<FileCommittable> for FileCommitter {
    fn commit(&mut self, committables: &mut [CommitRequest<FileCommittable>]) -> Result<()> {
        for request in committables {
            let FileCommittable {
                pending_path,
                final_path,
            } = &request.committable;
            let result = self
                .fs
                .rename_atomic(pending_path, final_path, WriteMode::NoOverwrite);
            request.status = match result {
                Ok(()) => CommitStatus::Committed,
                Err(error) => {
                    // A successful rename consumes the pending file. Both paths
                    // present indicate a collision, so preserve the original error.
                    if self.fs.exists(pending_path)?
                        || !self.fs.exists(final_path)?
                        || self.fs.stat(final_path)?.is_dir
                    {
                        return Err(error);
                    }
                    CommitStatus::AlreadyCommitted
                }
            };
        }
        Ok(())
    }
}
