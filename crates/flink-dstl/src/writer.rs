use crate::{
    format, invalid, FsStateChangelogReader, GcStats, SegmentMeta, SequenceNumber, StateChange,
    StateChangelogHandle, StateChangelogWriter,
};
use flink_core::{KeyGroupRange, OperatorID};
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone)]
pub struct FsStateChangelogStorage {
    root: PathBuf,
}

impl FsStateChangelogStorage {
    /// Open a dedicated log directory. Immediate children ending in `.tmp`
    /// are reserved for unpublished files. Writers append directly to unique
    /// `.dstl` files and never have a live `.tmp` file.
    pub fn new(root: impl AsRef<Path>) -> Result<Self> {
        let root = root.as_ref();
        let root = match root.to_str().and_then(|s| s.split_once("://")) {
            Some(("file", local)) if local.starts_with('/') => Path::new(local),
            Some(_) => return Err(invalid("expected a local DSTL path")),
            None => root,
        };
        fs::create_dir_all(root)?;
        let storage = Self {
            root: fs::canonicalize(root)?,
        };
        storage.cleanup_temp_files()?;
        Ok(storage)
    }

    pub fn cleanup_temp_files(&self) -> Result<usize> {
        let mut removed = 0;
        for entry in fs::read_dir(&self.root)? {
            let entry = entry?;
            if entry.file_name().as_encoded_bytes().ends_with(b".tmp")
                && entry.file_type()?.is_file()
                && remove(&entry.path())?
            {
                removed += 1;
            }
        }
        Ok(removed)
    }

    pub fn create_writer(&self, range: KeyGroupRange) -> Result<FsStateChangelogWriter> {
        self.create_writer_from(range, SequenceNumber::initial())
    }

    pub fn create_writer_from(
        &self,
        range: KeyGroupRange,
        initial: SequenceNumber,
    ) -> Result<FsStateChangelogWriter> {
        if range.is_empty() {
            return Err(invalid("empty DSTL writer key-group range"));
        }
        Ok(FsStateChangelogWriter {
            root: self.root.clone(),
            range,
            initial,
            floor: initial,
            next: initial,
            active: None,
            sealed: VecDeque::new(),
            pending: BTreeMap::new(),
            gc: GcStats::default(),
        })
    }

    pub fn create_reader(&self) -> FsStateChangelogReader {
        FsStateChangelogReader
    }
}

struct Active {
    file: File,
    meta: SegmentMeta,
    failed: bool,
}

struct Sealed {
    meta: SegmentMeta,
    pending: usize,
    confirmed: bool,
}

pub struct FsStateChangelogWriter {
    root: PathBuf,
    range: KeyGroupRange,
    initial: SequenceNumber,
    floor: SequenceNumber,
    next: SequenceNumber,
    active: Option<Active>,
    sealed: VecDeque<Sealed>,
    // Two checkpoints may have exactly the same cut.
    pending: BTreeMap<(SequenceNumber, SequenceNumber), usize>,
    gc: GcStats,
}

fn remove(path: &Path) -> Result<bool> {
    match fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e.into()),
    }
}

impl GcStats {
    fn reclaim(&mut self, meta: &SegmentMeta) -> Result<()> {
        let bytes = match fs::symlink_metadata(&meta.path) {
            Ok(metadata) => metadata.len(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        if remove(&meta.path)? {
            self.reclaimed_segments += 1;
            self.reclaimed_bytes += bytes;
            self.reclaimed_records += meta.to_sqn.0 - meta.from_sqn.0;
        }
        Ok(())
    }
}

impl FsStateChangelogWriter {
    pub fn lowest_sequence_number(&self) -> SequenceNumber {
        self.floor
    }

    pub fn active_segment(&self) -> Option<&SegmentMeta> {
        self.active.as_ref().map(|a| &a.meta)
    }

    /// Advance the logical truncation boundary and return statistics for this
    /// pass. Supply all still-retained confirmed handles on each pass. Pending
    /// uploads pin their files automatically. A selected key-group slice pins
    /// the entire physical file. Repeat at the same boundary after retirement.
    pub fn collect_garbage(
        &mut self,
        to: SequenceNumber,
        retained: &[StateChangelogHandle],
    ) -> Result<GcStats> {
        let pinned: HashSet<_> = retained
            .iter()
            .flat_map(|h| h.segments.iter().map(|s| &s.path))
            .collect();
        self.reclaim(to, |s| pinned.contains(&s.path))
    }

    fn reclaim(
        &mut self,
        to: SequenceNumber,
        pinned: impl Fn(&SegmentMeta) -> bool,
    ) -> Result<GcStats> {
        if to < self.floor || to > self.next {
            return Err(invalid("invalid DSTL truncation boundary"));
        }
        self.floor = to;
        let before = self.gc;
        // Keep failed removals indexed for a retry, including after partial GC.
        if self.sealed.front().is_some_and(|s| s.meta.to_sqn <= to) {
            let mut result = Ok(());
            self.sealed.retain(|s| {
                if result.is_err() || s.meta.to_sqn > to || s.pending != 0 || pinned(&s.meta) {
                    return true;
                }
                result = self.gc.reclaim(&s.meta);
                result.is_err()
            });
            result?;
        }
        if let Some(active) = &self.active {
            if active.meta.to_sqn <= to && !pinned(&active.meta) {
                self.gc.reclaim(&active.meta)?;
                self.active = None;
            }
        }
        #[cfg(unix)]
        if self.gc.reclaimed_segments > before.reclaimed_segments {
            File::open(&self.root)?.sync_all()?;
        }
        Ok(GcStats {
            reclaimed_segments: self.gc.reclaimed_segments - before.reclaimed_segments,
            reclaimed_bytes: self.gc.reclaimed_bytes - before.reclaimed_bytes,
            reclaimed_records: self.gc.reclaimed_records - before.reclaimed_records,
        })
    }

    fn open(&self) -> Result<Active> {
        let path = self
            .root
            .join(format!("{}-{}.dstl", OperatorID::new(), self.next));
        let mut file = OpenOptions::new()
            .append(true)
            .create_new(true)
            .open(&path)?;
        let header = format::header(self.next, self.range);
        if let Err(e) = file.write_all(&header) {
            let _ = remove(&path);
            return Err(e.into());
        }
        Ok(Active {
            file,
            failed: false,
            meta: SegmentMeta {
                path,
                offset: 0,
                length: header.len() as u64,
                from_sqn: self.next,
                to_sqn: self.next,
                key_group_range: self.range,
            },
        })
    }

    fn seal(&mut self) -> Result<()> {
        if let Some(active) = &self.active {
            if active.failed {
                return Err(invalid("cannot persist a failed DSTL append"));
            }
            active.file.sync_all()?;
            #[cfg(unix)]
            File::open(&self.root)?.sync_all()?;
            let meta = self.active.take().unwrap().meta;
            self.sealed.push_back(Sealed {
                meta,
                pending: 0,
                confirmed: false,
            });
        }
        Ok(())
    }

    fn finish(&mut self, from: SequenceNumber, to: SequenceNumber, confirmed: bool) -> Result<()> {
        if from > to || to > self.next || from < self.initial {
            return Err(invalid("invalid DSTL checkpoint interval"));
        }
        if from == to || (to <= self.floor && !self.pending.contains_key(&(from, to))) {
            return Ok(());
        }
        let count = self
            .pending
            .get_mut(&(from, to))
            .ok_or_else(|| invalid("unknown DSTL checkpoint interval"))?;
        *count -= 1;
        if *count == 0 {
            self.pending.remove(&(from, to));
        }
        for s in &mut self.sealed {
            if s.meta.to_sqn > from && s.meta.from_sqn < to {
                s.pending -= 1;
                s.confirmed |= confirmed;
            }
        }
        Ok(())
    }
}

impl StateChangelogWriter for FsStateChangelogWriter {
    fn initial_sequence_number(&self) -> SequenceNumber {
        self.initial
    }

    fn next_sequence_number(&self) -> SequenceNumber {
        self.next
    }

    fn append(&mut self, change: StateChange) -> Result<SequenceNumber> {
        if !self.range.contains(change.key_group) {
            return Err(invalid("change outside DSTL writer key-group range"));
        }
        let sqn = self.next;
        let next = sqn
            .checked_next()
            .ok_or_else(|| invalid("DSTL sequence exhausted"))?;
        let frame = format::frame(sqn, &change)?;
        if self.active.is_none() {
            self.active = Some(self.open()?);
        }
        let active = self.active.as_mut().unwrap();
        if active.failed {
            return Err(invalid("previous DSTL append failed"));
        }
        active.failed = true;
        active.file.write_all(&frame)?;
        active.failed = false;
        active.meta.length += frame.len() as u64;
        active.meta.to_sqn = next;
        self.next = next;
        Ok(sqn)
    }

    fn persist(&mut self, from: SequenceNumber) -> Result<StateChangelogHandle> {
        if from < self.floor || from > self.next {
            return Err(invalid("DSTL persist outside retained range"));
        }
        self.seal()?;
        let mut segments = Vec::new();
        let mut persisted_size = 0;
        if from < self.next {
            *self.pending.entry((from, self.next)).or_default() += 1;
            for s in &mut self.sealed {
                if s.meta.to_sqn > from {
                    if !s.confirmed && s.pending == 0 {
                        persisted_size += s.meta.length;
                    }
                    s.pending += 1;
                    segments.push(s.meta.clone());
                }
            }
        }
        Ok(StateChangelogHandle {
            segments,
            from_sqn: from,
            to_sqn: self.next,
            key_group_range: self.range,
            persisted_size,
        })
    }

    fn confirm(&mut self, from: SequenceNumber, to: SequenceNumber) -> Result<()> {
        self.finish(from, to, true)
    }

    fn reset(&mut self, from: SequenceNumber, to: SequenceNumber) -> Result<()> {
        self.finish(from, to, false)
    }

    fn truncate(&mut self, to: SequenceNumber) -> Result<()> {
        self.reclaim(to, |_| false).map(drop)
    }

    fn truncate_retaining(
        &mut self,
        to: SequenceNumber,
        retained: &[(SequenceNumber, SequenceNumber)],
    ) -> Result<()> {
        self.reclaim(to, |s| {
            retained
                .iter()
                .any(|&(start, end)| start < s.to_sqn && end > s.from_sqn)
        })
        .map(drop)
    }

    fn gc_stats(&self) -> GcStats {
        self.gc
    }
}

impl Drop for FsStateChangelogWriter {
    fn drop(&mut self) {
        // In-flight and confirmed handles can outlive the writer.
        if let Some(active) = &self.active {
            let _ = remove(&active.meta.path);
        }
        for s in &self.sealed {
            if !s.confirmed && s.pending == 0 {
                let _ = remove(&s.meta.path);
            }
        }
    }
}
