//! Durable short-term log. Sequence intervals are always [from, to).
//! A sequence number identifies one change within a single writer's log.
mod format;
mod reader;
mod writer;

pub use format::crc32;
pub use reader::FsStateChangelogReader;
pub use writer::{FsStateChangelogStorage, FsStateChangelogWriter};

use flink_core::KeyGroupRange;
use flink_state::KeyedStateHandle;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{fmt, path::PathBuf, sync::Arc};

fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, reason)
}

/// Whole segment files actually unlinked by GC. Reused segments are counted
/// once, regardless of the number of checkpoints that referenced them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct GcStats {
    pub reclaimed_segments: u64,
    pub reclaimed_bytes: u64,
    pub reclaimed_records: u64,
}

#[derive(
    Debug, Default, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[serde(transparent)]
pub struct SequenceNumber(pub u64);

impl SequenceNumber {
    pub const fn initial() -> Self {
        Self(0)
    }

    pub fn checked_next(self) -> Option<Self> {
        self.0.checked_add(1).map(Self)
    }

    /// Like Flink's SequenceNumber.next, never roll over at exhaustion.
    pub fn next(self) -> Self {
        self.checked_next().expect("sequence number exhausted")
    }
}

impl fmt::Display for SequenceNumber {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Operation codes follow Flink's StateChangeOperation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[repr(u8)]
pub enum StateChangeOperation {
    Clear = 0,
    Set = 1,
    SetInternal = 2,
    Add = 3,
    MergeNamespaces = 4,
    AddElement = 5,
    AddOrUpdateElement = 6,
    RemoveElement = 7,
    Metadata = 8,
}

impl TryFrom<u8> for StateChangeOperation {
    type Error = RhError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Clear),
            1 => Ok(Self::Set),
            2 => Ok(Self::SetInternal),
            3 => Ok(Self::Add),
            4 => Ok(Self::MergeNamespaces),
            5 => Ok(Self::AddElement),
            6 => Ok(Self::AddOrUpdateElement),
            7 => Ok(Self::RemoveElement),
            8 => Ok(Self::Metadata),
            _ => Err(invalid("unknown state change operation")),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateChange {
    pub key_group: i32,
    pub operation: StateChangeOperation,
    pub payload: Vec<u8>,
}

impl StateChange {
    pub fn new(
        key_group: i32,
        operation: StateChangeOperation,
        payload: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            key_group,
            operation,
            payload: payload.into(),
        }
    }
}

mod range {
    use flink_core::KeyGroupRange;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    pub fn serialize<S: Serializer>(range: &KeyGroupRange, s: S) -> Result<S::Ok, S::Error> {
        (range.start(), range.end()).serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<KeyGroupRange, D::Error> {
        let (start, end) = Deserialize::deserialize(d)?;
        KeyGroupRange::new(start, end).map_err(serde::de::Error::custom)
    }
}

/// Physical extent, including its header. An intersected handle keeps the
/// original extent so the reader can still validate every frame in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SegmentMeta {
    pub path: PathBuf,
    pub offset: u64,
    pub length: u64,
    pub from_sqn: SequenceNumber,
    pub to_sqn: SequenceNumber,
    #[serde(with = "range")]
    pub key_group_range: KeyGroupRange,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StateChangelogHandle {
    pub segments: Vec<SegmentMeta>,
    pub from_sqn: SequenceNumber,
    pub to_sqn: SequenceNumber,
    #[serde(with = "range")]
    pub key_group_range: KeyGroupRange,
    /// Only bytes newly persisted by this call, excluding reused segments.
    pub persisted_size: u64,
}

impl StateChangelogHandle {
    pub fn select(&self, range: KeyGroupRange) -> Option<Self> {
        let key_group_range = self.key_group_range.intersection(range);
        (!key_group_range.is_empty()).then(|| Self {
            key_group_range,
            ..self.clone()
        })
    }
}

impl KeyedStateHandle for StateChangelogHandle {
    fn key_group_range(&self) -> KeyGroupRange {
        self.key_group_range
    }

    fn state_size(&self) -> u64 {
        self.segments.iter().map(|s| s.length).sum()
    }

    fn checkpointed_size(&self) -> u64 {
        self.persisted_size
    }

    fn intersection(self: Arc<Self>, range: KeyGroupRange) -> Option<Arc<dyn KeyedStateHandle>> {
        Some(Arc::new(self.select(range)?))
    }
}

/// A successful persist freezes a reusable set of segments. Reset releases an
/// aborted upload, keeping its changes available for the next checkpoint.
/// The caller may truncate only a prefix no longer needed by any checkpoint.
pub trait StateChangelogWriter: Send {
    fn initial_sequence_number(&self) -> SequenceNumber;
    fn next_sequence_number(&self) -> SequenceNumber;
    fn append(&mut self, change: StateChange) -> Result<SequenceNumber>;
    fn persist(&mut self, from_sqn: SequenceNumber) -> Result<StateChangelogHandle>;
    fn confirm(&mut self, from: SequenceNumber, to: SequenceNumber) -> Result<()>;
    fn reset(&mut self, from: SequenceNumber, to: SequenceNumber) -> Result<()>;
    fn truncate(&mut self, to_sqn: SequenceNumber) -> Result<()>;

    /// Release materialized changes except those in the current writer's
    /// retained checkpoint intervals. Prefix-only implementations can stop
    /// at the first reference. Pass the complete set on every call.
    fn truncate_retaining(
        &mut self,
        to: SequenceNumber,
        retained: &[(SequenceNumber, SequenceNumber)],
    ) -> Result<()> {
        let safe_to = retained
            .iter()
            .map(|&(start, _)| start)
            .fold(to, SequenceNumber::min);
        self.truncate(safe_to)
    }

    /// Cumulative counters for this writer. Custom writers may omit metrics.
    fn gc_stats(&self) -> GcStats {
        GcStats::default()
    }
}
