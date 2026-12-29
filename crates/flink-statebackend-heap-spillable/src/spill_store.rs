//! Volatile spill storage. A frame is published by updating the index only
//! after writing its magic, big-endian length, payload and CRC. Published
//! ranges are immutable, even in a segment still open for append.

use crate::{crc::Crc32, lru::EntryKey, SpillStats, SpillableOptions};
use bytes::Bytes;
use flink_core::OperatorID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

const MAGIC: &[u8; 4] = b"SPL1";
const OVERHEAD: u64 = 4 + 8 + 4;

fn corrupt(reason: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, reason)
}

fn checksum(header: &[u8], value: &[u8]) -> u32 {
    let mut crc = Crc32::default();
    crc.update(header);
    crc.update(value);
    crc.finish()
}

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        // Only this backend's private directory, never the user-supplied root.
        let _ = fs::remove_dir(&self.0);
    }
}

struct Segment {
    dir: Arc<Directory>,
    id: u64,
}

impl Segment {
    fn path(&self) -> PathBuf {
        self.dir.0.join(format!("segment-{:016x}.spill", self.id))
    }
}

impl Drop for Segment {
    fn drop(&mut self) {
        let _ = fs::remove_file(self.path());
    }
}

/// Cloning a location pins the segment and its private directory across
/// compaction, backend disposal and asynchronous checkpoint upload.
#[derive(Clone)]
pub(crate) struct Record {
    segment: Arc<Segment>,
    offset: u64,
    pub len: usize,
    crc32: u32,
}

impl Record {
    pub fn read(&self, verify: bool) -> Result<Bytes> {
        let mut file = File::open(self.segment.path())?;
        file.seek(SeekFrom::Start(self.offset))?;
        let mut header = [0; 12];
        file.read_exact(&mut header)?;
        if &header[..4] != MAGIC || header[4..] != (self.len as u64).to_be_bytes() {
            return Err(corrupt("invalid spill record header"));
        }
        // Always allocate from trusted index metadata, never a disk length.
        let mut value = vec![0; self.len];
        file.read_exact(&mut value)?;
        let mut trailer = [0; 4];
        file.read_exact(&mut trailer)?;
        if verify
            && (u32::from_be_bytes(trailer) != self.crc32
                || checksum(&header, &value) != self.crc32)
        {
            return Err(corrupt("spill record CRC32 mismatch"));
        }
        Ok(value.into())
    }
}

pub(crate) struct SpillStore {
    // Close the append handle before releasing segment references on drop.
    writer: Option<File>,
    dir: Arc<Directory>,
    segments: Vec<Arc<Segment>>,
    next_id: u64,
    position: u64,
    max_size: u64,
    verify: bool,
    index: BTreeMap<EntryKey, Record>,
    live_bytes: u64,
    disk_bytes: u64,
    dead_bytes: u64,
    compactions: u64,
}

impl SpillStore {
    pub fn new(options: &SpillableOptions) -> Result<Self> {
        let root = options
            .local_root()?
            .map_or_else(std::env::temp_dir, Path::to_owned);
        fs::create_dir_all(&root)?;
        let dir = root.join(format!("flink-spill-{}", OperatorID::new()));
        fs::create_dir(&dir)?;
        Ok(Self::empty(
            Arc::new(Directory(dir)),
            options.max_segment_size_bytes,
            options.verify_checksums,
            0,
        ))
    }

    fn empty(dir: Arc<Directory>, max_size: u64, verify: bool, next_id: u64) -> Self {
        Self {
            writer: None,
            dir,
            segments: Vec::new(),
            next_id,
            position: 0,
            max_size,
            verify,
            index: BTreeMap::new(),
            live_bytes: 0,
            disk_bytes: 0,
            dead_bytes: 0,
            compactions: 0,
        }
    }

    pub fn path(&self) -> &Path {
        &self.dir.0
    }

    pub fn populate_stats(&self, stats: &mut SpillStats) {
        stats.spilled_entries = self.index.len();
        stats.spilled_bytes = self.live_bytes;
        stats.disk_bytes = self.disk_bytes;
        stats.dead_bytes = self.dead_bytes;
        stats.segment_count = self.segments.len();
        stats.compaction_count = self.compactions;
    }

    pub fn contains(&self, key: &EntryKey) -> bool {
        self.index.contains_key(key)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&EntryKey, &Record)> {
        self.index.iter()
    }

    pub fn get(&self, key: &EntryKey) -> Result<Option<Bytes>> {
        self.index
            .get(key)
            .map(|record| record.read(self.verify))
            .transpose()
    }

    pub fn remove(&mut self, key: &EntryKey) {
        if let Some(old) = self.index.remove(key) {
            self.live_bytes -= key.size(old.len);
            self.dead_bytes += OVERHEAD + old.len as u64;
        }
    }

    fn roll(&mut self) -> Result<()> {
        let id = self.next_id;
        let path = self.dir.0.join(format!("segment-{id:016x}.spill"));
        let file = File::create_new(path)?;
        self.segments.push(Arc::new(Segment {
            dir: self.dir.clone(),
            id,
        }));
        self.writer = Some(file);
        self.position = 0;
        self.next_id += 1;
        Ok(())
    }

    pub fn put(&mut self, key: &EntryKey, value: &[u8]) -> Result<()> {
        let len = value.len();
        let frame_size = OVERHEAD + len as u64;
        if self.writer.is_none() || self.position.saturating_add(frame_size) > self.max_size {
            self.roll()?;
        }
        let writer = self.writer.as_mut().unwrap();
        if writer.metadata()?.len() != self.position {
            return Err(corrupt("spill segment size changed before append"));
        }
        let mut header = [0; 12];
        header[..4].copy_from_slice(MAGIC);
        header[4..].copy_from_slice(&(len as u64).to_be_bytes());
        let crc32 = checksum(&header, value);
        let write = writer
            .write_all(&header)
            .and_then(|()| writer.write_all(value))
            .and_then(|()| writer.write_all(&crc32.to_be_bytes()));
        if let Err(error) = write {
            // No index entry points into this tail. Never append behind it.
            let _ = writer.set_len(self.position);
            self.writer = None;
            return Err(error.into());
        }
        let record = Record {
            segment: self.segments.last().unwrap().clone(),
            offset: self.position,
            len,
            crc32,
        };
        self.position += frame_size;
        self.disk_bytes += frame_size;
        self.remove(key);
        self.index.insert(key.clone(), record);
        self.live_bytes += key.size(len);
        Ok(())
    }

    pub fn needs_compaction(&self, threshold: f64) -> bool {
        self.dead_bytes != 0 && self.dead_bytes as f64 >= threshold * self.disk_bytes as f64
    }

    /// Stage an independent set of files. A failed read or rewrite leaves
    /// every old index entry and file intact. Only one value is buffered.
    pub fn compact(&mut self) -> Result<u64> {
        if self.dead_bytes == 0 {
            return Ok(0);
        }
        let mut next = Self::empty(self.dir.clone(), self.max_size, self.verify, self.next_id);
        for (key, record) in &self.index {
            next.put(key, &record.read(self.verify)?)?;
        }
        let reclaimed = self.dead_bytes;
        next.compactions = self.compactions + 1;
        *self = next;
        Ok(reclaimed)
    }
}
