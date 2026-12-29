use super::{
    database::{Image, Operation},
    BinlogOffset, CdcKey, CdcOffset, CdcRecord, CdcStartupMode, CdcTable, CdcTableId,
    PostgresWalOffset,
};
use crate::{
    common::invalid, Boundedness, Source, SourceReader, SourceSplit, SplitAssignment,
    SplitEnumerator,
};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
};

pub type MySqlCdcSource = CdcSource<BinlogOffset>;
pub type PostgresCdcSource = CdcSource<PostgresWalOffset>;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcPhase {
    /// Keys in [start, end). Missing bounds include all keys on that side,
    /// including keys first inserted after discovery.
    Snapshot {
        chunk: usize,
        start: Option<CdcKey>,
        end: Option<CdcKey>,
        low_watermark: CdcOffset,
        high_watermark: Option<CdcOffset>,
        last_key: Option<CdcKey>,
    },
    Incremental {
        /// Last accepted or snapshot-covered image, never a prefetched cursor.
        offset: CdcOffset,
        until: Option<u64>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcSplit {
    id: String,
    run: u64,
    pub phase: CdcPhase,
}

impl SourceSplit for CdcSplit {
    fn split_id(&self) -> &str {
        &self.id
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Chunk {
    start: Option<CdcKey>,
    // Published only once the entire range has been successfully collected.
    high: Option<CdcOffset>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CdcEnumeratorCheckpoint {
    run: u64,
    table: CdcTableId,
    origin: CdcOffset,
    pub unassigned: VecDeque<CdcSplit>,
    chunks: Vec<Chunk>,
}

impl CdcEnumeratorCheckpoint {
    // Skip the prefix covered by every range. Only the interval between
    // the earliest and latest completed watermarks needs per-key filtering.
    fn prepare_stream(&mut self, offset: &mut CdcOffset) -> bool {
        let mut earliest: Option<&CdcOffset> = None;
        let mut latest = 0;
        for chunk in &self.chunks {
            let Some(high) = &chunk.high else {
                return false;
            };
            if earliest.is_none_or(|min| high.position() < min.position()) {
                earliest = Some(high);
            }
            latest = latest.max(high.position());
        }
        if let Some(high) = earliest.filter(|min| min.position() > offset.position()) {
            offset.clone_from(high);
        }
        if offset.position() >= latest {
            self.chunks.clear();
        }
        true
    }

    fn covers(&self, image: &Image) -> bool {
        let index = self
            .chunks
            .partition_point(|chunk| chunk.start.as_ref().is_none_or(|start| start <= &image.key));
        index > 0
            && self.chunks[index - 1]
                .high
                .as_ref()
                .is_some_and(|high| image.position <= high.position())
    }

    fn validate(&self, split: &CdcSplit) -> Result<()> {
        if split.run != self.run {
            return Err(invalid("CDC split belongs to another scan"));
        }
        let valid = match &split.phase {
            CdcPhase::Snapshot {
                chunk,
                start,
                end,
                low_watermark,
                high_watermark,
                last_key,
            } => {
                split.id == format!("snapshot-{chunk}")
                    && self
                        .chunks
                        .get(*chunk)
                        .is_some_and(|c| c.start == *start && c.high.is_none())
                    && self.chunks.get(*chunk + 1).and_then(|c| c.start.as_ref()) == end.as_ref()
                    && self.origin.same_log(low_watermark)
                    && high_watermark.as_ref().is_none_or(|high| {
                        self.origin.same_log(high) && high.position() >= low_watermark.position()
                    })
                    && last_key.as_ref().is_none_or(|key| {
                        high_watermark.is_some()
                            && start.as_ref().is_none_or(|a| key >= a)
                            && end.as_ref().is_none_or(|b| key < b)
                    })
            }
            CdcPhase::Incremental { offset, until } => {
                split.id == "incremental"
                    && self.origin.same_log(offset)
                    && until.is_none_or(|end| offset.position() <= end)
            }
        };
        if !valid {
            return Err(invalid("invalid CDC split bounds or offset"));
        }
        Ok(())
    }

    fn validate_splits<'a>(
        &self,
        existing: &VecDeque<CdcSplit>,
        splits: impl IntoIterator<Item = &'a CdcSplit>,
    ) -> Result<()> {
        let mut ids: BTreeSet<_> = existing.iter().map(SourceSplit::split_id).collect();
        for split in splits {
            self.validate(split)?;
            if !ids.insert(split.split_id()) {
                return Err(invalid("duplicate CDC split"));
            }
        }
        Ok(())
    }
}

type Plan = Arc<Mutex<CdcEnumeratorCheckpoint>>;

/// A source and its clones coordinate readers in process. Each discovery has
/// its own plan. Restoring replaces the live plan with a deep checkpoint copy.
#[derive(Clone, Default)]
struct Plans(Arc<Mutex<BTreeMap<u64, Plan>>>);

static NEXT_RUN: AtomicU64 = AtomicU64::new(1);

impl Plans {
    fn install(&self, state: CdcEnumeratorCheckpoint) -> CdcEnumerator {
        let mut plans = self.0.lock().unwrap();
        plans.retain(|_, plan| Arc::strong_count(plan) > 1);
        let run = state.run;
        let plan = Arc::new(Mutex::new(state));
        plans.insert(run, plan.clone());
        CdcEnumerator(plan)
    }

    fn get(&self, run: u64) -> Result<Plan> {
        self.0
            .lock()
            .unwrap()
            .get(&run)
            .cloned()
            .ok_or_else(|| invalid("restore the CDC enumerator before assigning its splits"))
    }
}

/// The offset type selects the log and makes specific offsets type-safe.
#[derive(Clone)]
pub struct CdcSource<O> {
    table: CdcTable,
    origin: CdcOffset,
    mode: CdcStartupMode,
    specific: Option<O>,
    chunk_size: usize,
    bounded: bool,
    plans: Plans,
}

impl MySqlCdcSource {
    pub fn new(table: CdcTable) -> Self {
        Self::from_log(
            table,
            BinlogOffset {
                file: "mysql-bin.000001".into(),
                position: 0,
                gtid_set: None,
            },
        )
    }
}

impl PostgresCdcSource {
    pub fn new(table: CdcTable, slot_name: impl Into<String>) -> Self {
        Self::from_log(
            table,
            PostgresWalOffset {
                lsn: 0,
                tx_id: 0,
                slot_name: slot_name.into(),
            },
        )
    }
}

impl<O: Clone + Into<CdcOffset>> CdcSource<O> {
    fn from_log(table: CdcTable, origin: O) -> Self {
        Self {
            table,
            origin: origin.into(),
            mode: CdcStartupMode::Initial,
            specific: None,
            chunk_size: 8096,
            bounded: false,
            plans: Plans::default(),
        }
    }

    pub fn with_chunk_size(mut self, chunk_size: usize) -> Self {
        self.chunk_size = chunk_size;
        self
    }

    pub fn with_startup_mode(mut self, mode: CdcStartupMode) -> Self {
        self.mode = mode;
        self
    }

    pub fn with_specific_offset(mut self, offset: O) -> Self {
        self.mode = CdcStartupMode::SpecificOffset;
        self.specific = Some(offset);
        self
    }

    /// Bound a scan at the log head observed during discovery.
    pub fn with_boundedness(mut self, bounded: bool) -> Self {
        self.bounded = bounded;
        self
    }

    pub fn current_offset(&self) -> Result<CdcOffset> {
        Ok(self
            .table
            .request(Operation::Discover {
                chunk_size: None,
                position: None,
            })?
            .offset(&self.origin))
    }

    pub fn restore(&self, splits: Vec<CdcSplit>) -> Result<CdcReader> {
        let mut reader = self.create_reader()?;
        reader.add_splits(splits)?;
        Ok(reader)
    }

    pub(super) fn validate(&self) -> Result<()> {
        let id = self.table.id();
        if id.database.trim().is_empty()
            || id.schema.trim().is_empty()
            || id.table.trim().is_empty()
        {
            return Err(invalid("expected a CDC database, schema and table"));
        }
        if self.chunk_size == 0 {
            return Err(invalid(
                "scan.incremental.snapshot.chunk.size must be positive",
            ));
        }
        if let CdcOffset::Postgres(offset) = &self.origin {
            let name = &offset.slot_name;
            if name.is_empty()
                || name.len() > 63
                || !name
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            {
                return Err(invalid("invalid PostgreSQL slot.name"));
            }
        }
        if self.mode == CdcStartupMode::SpecificOffset {
            let offset = self
                .specific
                .clone()
                .ok_or_else(|| invalid("missing CDC specific offset"))?;
            if !self.origin.same_log(&offset.into()) {
                return Err(invalid("specific offset belongs to another CDC log"));
            }
        }
        Ok(())
    }
}

impl<O: Clone + Into<CdcOffset>> Source<CdcRecord> for CdcSource<O> {
    type Split = CdcSplit;
    type EnumCheckpoint = CdcEnumeratorCheckpoint;
    type Enumerator = CdcEnumerator;
    type Reader = CdcReader;

    fn boundedness(&self) -> Boundedness {
        if self.bounded {
            Boundedness::Bounded
        } else {
            Boundedness::ContinuousUnbounded
        }
    }

    fn create_enumerator(&self) -> Result<CdcEnumerator> {
        self.validate()?;
        let initial = self.mode == CdcStartupMode::Initial;
        let position = match self.mode {
            CdcStartupMode::Initial | CdcStartupMode::LatestOffset => None,
            CdcStartupMode::EarliestOffset => Some(0),
            CdcStartupMode::SpecificOffset => self
                .specific
                .clone()
                .map(|o| o.into().position().saturating_sub(1)),
        };
        let reply = self.table.request(Operation::Discover {
            chunk_size: initial.then_some(self.chunk_size),
            position,
        })?;
        let low = reply.offset(&self.origin);
        let run = NEXT_RUN.fetch_add(1, Ordering::Relaxed);
        let mut unassigned = VecDeque::new();
        let mut chunks = Vec::new();
        if initial {
            let mut start = None;
            for end in reply.boundaries.into_iter().map(Some).chain([None]) {
                let chunk = chunks.len();
                unassigned.push_back(CdcSplit {
                    id: format!("snapshot-{chunk}"),
                    run,
                    phase: CdcPhase::Snapshot {
                        chunk,
                        start: start.clone(),
                        end: end.clone(),
                        low_watermark: low.clone(),
                        high_watermark: self.bounded.then(|| low.clone()),
                        last_key: None,
                    },
                });
                chunks.push(Chunk { start, high: None });
                start = end;
            }
        }
        unassigned.push_back(CdcSplit {
            id: "incremental".into(),
            run,
            phase: CdcPhase::Incremental {
                offset: low,
                until: self.bounded.then_some(reply.head),
            },
        });
        Ok(self.plans.install(CdcEnumeratorCheckpoint {
            run,
            table: self.table.id().clone(),
            origin: self.origin.clone(),
            unassigned,
            chunks,
        }))
    }

    fn restore_enumerator(&self, state: CdcEnumeratorCheckpoint) -> Result<CdcEnumerator> {
        self.validate()?;
        if state.table != *self.table.id() || !self.origin.same_log(&state.origin) {
            return Err(invalid("CDC checkpoint belongs to another table or log"));
        }
        state.validate_splits(&VecDeque::new(), &state.unassigned)?;
        NEXT_RUN.fetch_max(state.run.saturating_add(1), Ordering::Relaxed);
        Ok(self.plans.install(state))
    }

    fn create_reader(&self) -> Result<CdcReader> {
        self.validate()?;
        Ok(CdcReader::new(self.table.clone(), self.plans.clone()))
    }
}

pub struct CdcEnumerator(Plan);

impl SplitEnumerator for CdcEnumerator {
    type Split = CdcSplit;
    type Checkpoint = CdcEnumeratorCheckpoint;

    fn handle_split_request(&mut self, _: u32) -> Result<SplitAssignment<CdcSplit>> {
        Ok(self
            .0
            .lock()
            .unwrap()
            .unassigned
            .pop_front()
            .map_or(SplitAssignment::NoMoreSplits, SplitAssignment::Split))
    }

    fn add_splits_back(&mut self, splits: Vec<CdcSplit>, _: u32) -> Result<()> {
        let mut state = self.0.lock().unwrap();
        state.validate_splits(&state.unassigned, &splits)?;
        for split in splits.into_iter().rev() {
            match split.phase {
                CdcPhase::Snapshot { .. } => state.unassigned.push_front(split),
                CdcPhase::Incremental { .. } => state.unassigned.push_back(split),
            }
        }
        Ok(())
    }

    fn snapshot_state(&self, _: u64) -> Result<Self::Checkpoint> {
        Ok(self.0.lock().unwrap().clone())
    }
}

mod reader;
pub use reader::CdcReader;
