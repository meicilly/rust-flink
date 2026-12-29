use super::uri;
use crate::{
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SourceSplit, SplitAssignment,
    SplitEnumerator,
};
use flink_filesystems::{FileSystem, FileSystemRegistry, Path};
use flink_formats::DeserializationSchema;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    marker::PhantomData,
    sync::Arc,
};

/// A split owns records whose first byte falls in [offset, offset + length).
/// Reader snapshots advance the offset and shorten the remaining range.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSourceSplit {
    pub id: String,
    #[serde(with = "uri")]
    pub path: Path,
    pub offset: u64,
    pub length: u64,
}

impl SourceSplit for FileSourceSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FileSourceEnumState {
    pub pending_splits: VecDeque<FileSourceSplit>,
    /// Split IDs by subtask. Only the reader knows the current byte offsets.
    pub assigned_splits: BTreeMap<u32, BTreeSet<String>>,
    pub discovered_paths: BTreeSet<String>,
}

/// A bounded, recursive listing of immutable files. Directory discovery skips
/// hidden files and directories (names beginning with '.' or '_').
pub struct FileSource<T, F> {
    fs: Arc<dyn FileSystem>,
    path: Path,
    format: Arc<F>,
    split_size: u64,
    delimiter: u8,
    marker: PhantomData<fn() -> T>,
}

impl<T, F: DeserializationSchema<T>> FileSource<T, F> {
    pub fn new(registry: &FileSystemRegistry, uri: &str, format: F) -> Result<Self> {
        let (fs, path) = registry.resolve(uri)?;
        Ok(Self {
            fs,
            path,
            format: Arc::new(format),
            split_size: u64::MAX,
            delimiter: b'\n',
            marker: PhantomData,
        })
    }

    /// Select a single byte separating messages, for example 0x1e for multiline JSON.
    pub fn with_record_delimiter(mut self, delimiter: u8) -> Self {
        self.delimiter = delimiter;
        self
    }

    /// By default each file is one split. Smaller byte ranges allow several
    /// readers to share a file, even when a boundary falls inside a record.
    pub fn with_split_size(mut self, bytes: u64) -> Result<Self> {
        if bytes == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "split size must be positive",
            ));
        }
        self.split_size = bytes;
        Ok(self)
    }

    fn discover(&self) -> Result<FileSourceEnumState> {
        let mut state = FileSourceEnumState::default();
        let mut stack = vec![self.fs.stat(&self.path)?];
        while let Some(status) = stack.pop() {
            if status.is_dir {
                let children = self.fs.list_status(&status.path)?;
                stack.extend(children.into_iter().rev().filter(|child| {
                    let name = child.path.path().rsplit('/').next().unwrap_or_default();
                    !name.starts_with(['.', '_'])
                }));
                continue;
            }
            let path = status.path;
            if !state.discovered_paths.insert(path.to_string()) {
                continue;
            }
            let mut offset = 0;
            while offset < status.len {
                let length = self.split_size.min(status.len - offset);
                state.pending_splits.push_back(FileSourceSplit {
                    id: format!("{path}#{offset}"),
                    path: path.clone(),
                    offset,
                    length,
                });
                offset += length;
            }
        }
        Ok(state)
    }
}

impl<T, F: DeserializationSchema<T>> Source<T> for FileSource<T, F> {
    type Split = FileSourceSplit;
    type EnumCheckpoint = FileSourceEnumState;
    type Reader = FileSourceReader<T, F>;
    type Enumerator = FileSourceEnumerator;

    fn boundedness(&self) -> Boundedness {
        Boundedness::Bounded
    }

    fn create_reader(&self) -> Result<Self::Reader> {
        Ok(FileSourceReader {
            fs: self.fs.clone(),
            format: self.format.clone(),
            delimiter: self.delimiter,
            splits: VecDeque::new(),
            cached_file: None,
            no_more_splits: false,
            marker: PhantomData,
        })
    }

    fn create_enumerator(&self) -> Result<Self::Enumerator> {
        self.restore_enumerator(self.discover()?)
    }

    fn restore_enumerator(&self, state: Self::EnumCheckpoint) -> Result<Self::Enumerator> {
        // A bounded restore must not enumerate newly arrived files or replay
        // work already assigned to a reader at the checkpoint.
        Ok(FileSourceEnumerator { state })
    }
}

pub struct FileSourceEnumerator {
    state: FileSourceEnumState,
}

impl SplitEnumerator for FileSourceEnumerator {
    type Split = FileSourceSplit;
    type Checkpoint = FileSourceEnumState;

    fn handle_split_request(&mut self, subtask_id: u32) -> Result<SplitAssignment<Self::Split>> {
        let Some(split) = self.state.pending_splits.pop_front() else {
            return Ok(SplitAssignment::NoMoreSplits);
        };
        self.state
            .assigned_splits
            .entry(subtask_id)
            .or_default()
            .insert(split.id.clone());
        Ok(SplitAssignment::Split(split))
    }

    fn add_splits_back(&mut self, splits: Vec<Self::Split>, subtask_id: u32) -> Result<()> {
        if splits.is_empty() {
            return Ok(());
        }
        let assigned = self
            .state
            .assigned_splits
            .get_mut(&subtask_id)
            .ok_or_else(|| RhError::new(ErrorCode::State, "unknown file source subtask"))?;
        // Validate the entire return before changing ownership.
        let mut seen = BTreeSet::new();
        for split in &splits {
            if !assigned.contains(&split.id) || !seen.insert(&split.id) {
                return Err(RhError::new(
                    ErrorCode::State,
                    format!("unexpected split {}", split.id),
                ));
            }
        }
        for split in splits.into_iter().rev() {
            assigned.remove(&split.id);
            self.state.pending_splits.push_front(split);
        }
        if assigned.is_empty() {
            self.state.assigned_splits.remove(&subtask_id);
        }
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Self::Checkpoint> {
        Ok(self.state.clone())
    }
}

struct LoadedSplit {
    split: FileSourceSplit,
    bytes: Arc<Vec<u8>>,
}

fn record_length(bytes: &[u8], delimiter: u8) -> usize {
    bytes
        .iter()
        .position(|&byte| byte == delimiter)
        .map_or(bytes.len(), |i| i + 1)
}

impl LoadedSplit {
    fn load(mut split: FileSourceSplit, bytes: Arc<Vec<u8>>, delimiter: u8) -> Result<Self> {
        let end = split
            .offset
            .checked_add(split.length)
            .filter(|&end| end <= bytes.len() as u64)
            .ok_or_else(|| {
                RhError::new(
                    ErrorCode::Checkpoint,
                    format!("split {} exceeds file length", split.id),
                )
            })?;
        let start = split.offset as usize;
        if start > 0 && bytes[start - 1] != delimiter {
            // The preceding split owns this partial record. Stop at the range
            // boundary so a long record spanning many splits is skipped once.
            let skip = record_length(&bytes[start..end as usize], delimiter) as u64;
            split.offset += skip;
            split.length -= skip;
        }
        Ok(Self { split, bytes })
    }
}

pub struct FileSourceReader<T, F> {
    fs: Arc<dyn FileSystem>,
    format: Arc<F>,
    delimiter: u8,
    splits: VecDeque<LoadedSplit>,
    // Keep one immutable file across successive requests for its byte ranges.
    cached_file: Option<(Path, Arc<Vec<u8>>)>,
    no_more_splits: bool,
    marker: PhantomData<fn() -> T>,
}

impl<T, F: DeserializationSchema<T>> SourceReader<T> for FileSourceReader<T, F> {
    type Split = FileSourceSplit;

    fn add_splits(&mut self, splits: Vec<Self::Split>) -> Result<()> {
        if self.no_more_splits {
            return Err(RhError::new(ErrorCode::State, "file reader is finished"));
        }
        // The filesystem has a synchronous whole-file API. Load on assignment
        // to keep polling non-blocking and share bytes across adjacent ranges.
        let mut loaded = VecDeque::new();
        for split in splits {
            let bytes = match self.cached_file.take() {
                Some((path, bytes)) if path == split.path => bytes,
                _ => Arc::new(self.fs.read(&split.path)?),
            };
            let current = LoadedSplit::load(split, bytes, self.delimiter)?;
            if current.split.offset + current.split.length < current.bytes.len() as u64 {
                self.cached_file = Some((current.split.path.clone(), current.bytes.clone()));
            }
            if current.split.length > 0 {
                loaded.push_back(current);
            }
        }
        self.splits.append(&mut loaded);
        Ok(())
    }

    fn notify_no_more_splits(&mut self) -> Result<()> {
        self.cached_file = None;
        self.no_more_splits = true;
        Ok(())
    }

    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus> {
        while let Some(current) = self.splits.front_mut() {
            // Finish the record even if its terminator lies in the next range.
            let rest = &current.bytes[current.split.offset as usize..];
            let consumed = record_length(rest, self.delimiter);
            let frame = &rest[..consumed];
            let message = match self.delimiter {
                b'\n' if frame.ends_with(b"\r\n") => &frame[..consumed - 2],
                byte => frame.strip_suffix(&[byte]).unwrap_or(frame),
            };
            let record = match self.format.deserialize_or_skip(message) {
                // A CSV record with one empty field is represented by its
                // terminator alone. An empty byte slice means no CSV record.
                Err(_) if message.is_empty() && self.delimiter == b'\n' => {
                    self.format.deserialize_or_skip(frame)?
                }
                result => result?,
            };
            let emitted = record.is_some();
            if let Some(value) = record {
                if self.format.is_end_of_stream(&value) {
                    self.close()?;
                    return Ok(InputStatus::EndOfInput);
                }
                output.collect(value, None)?;
            }
            // Only advance after successful delivery or an explicit schema skip.
            current.split.offset += consumed as u64;
            current.split.length = current.split.length.saturating_sub(consumed as u64);
            if current.split.length == 0 {
                self.splits.pop_front();
            }
            if emitted {
                return Ok(InputStatus::MoreAvailable);
            }
        }
        Ok(if self.no_more_splits {
            InputStatus::EndOfInput
        } else {
            InputStatus::NothingAvailable
        })
    }

    fn snapshot_state(&self, _: u64) -> Result<Vec<Self::Split>> {
        Ok(self
            .splits
            .iter()
            .map(|loaded| loaded.split.clone())
            .collect())
    }

    fn close(&mut self) -> Result<()> {
        self.splits.clear();
        self.notify_no_more_splits()
    }
}
