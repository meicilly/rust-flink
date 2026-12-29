//! One managed cell per occurrence, including duplicates. The lookup index
//! and cleanup timers contain only keys and row IDs and are rebuilt on restore.

use super::{JoinSpec, Side};
use crate::{
    key::{encode_fields, encode_payload},
    key_decode::decode_fields,
    state::TableState,
};
use bytes::Bytes;
use flink_core::{
    BytesSerializer, LongSerializer, OperatorID, TypeSerializer, Watermark, WatermarkStatus,
};
use flink_state::{storage::KeyedStore, OperatorSubtaskState};
use flink_streaming_runtime::WatermarkEvent;
use flink_table_common::{RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    ops::RangeInclusive,
    sync::Arc,
};

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::State, message)
}

pub(super) struct StoredRow {
    pub side: Side,
    pub time: i64,
    pub row: RowData,
    // A live association count for streaming joins, a sticky 0/1 for interval joins.
    pub matches: i64,
    // Silent TTL eviction can leave zero live matches without a visible padded row.
    pub padded: bool,
}

struct RowSerializer;

impl TypeSerializer<StoredRow> for RowSerializer {
    fn serialize(&self, record: &StoredRow, out: &mut Vec<u8>) -> Result<()> {
        // Temporal joins retain changelog kinds. Insert is zero, so existing
        // streaming and interval records keep their original wire format.
        let flags = ((record.row.kind as u8) << 1) | u8::from(record.padded);
        out.extend([record.side as u8, flags]);
        LongSerializer.serialize(&record.time, out)?;
        LongSerializer.serialize(&record.matches, out)?;
        BytesSerializer.serialize(&encode_payload(&record.row.fields).into(), out)
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<StoredRow> {
        let (&[side, flags], rest) = input
            .split_first_chunk::<2>()
            .ok_or_else(|| invalid("truncated join record"))?;
        *input = rest;
        let side = match side {
            0 => Side::Left,
            1 => Side::Right,
            _ => return Err(invalid("invalid join input side")),
        };
        let kind = RowKind::from_byte(flags >> 1)?;
        let padded = flags & 1 != 0;
        let time = LongSerializer.deserialize(input)?;
        let matches = LongSerializer.deserialize(input)?;
        if matches < 0 || (padded && matches != 0) {
            return Err(invalid("invalid join match state"));
        }
        let row = RowData::with_kind(kind, decode_fields(&BytesSerializer.deserialize(input)?)?);
        Ok(StoredRow {
            side,
            time,
            row,
            matches,
            padded,
        })
    }
}

#[derive(Serialize, Deserialize)]
pub(super) struct Progress {
    pub processing_time: i64,
    pub watermark: i64,
    inputs: [i64; 2],
    idle: [bool; 2],
}

impl Default for Progress {
    fn default() -> Self {
        Self {
            processing_time: 0,
            watermark: Watermark::UNINITIALIZED.0,
            inputs: [Watermark::UNINITIALIZED.0; 2],
            idle: [false; 2],
        }
    }
}

impl Progress {
    // A caller driving the combined watermark directly has already advanced
    // both inputs. Preserve an individual input that was further ahead.
    pub fn advance_combined(&mut self, time: i64) {
        self.inputs = self.inputs.map(|old| old.max(time));
        self.watermark = time;
    }

    // Ignore a reactivated input until it catches up to the last output.
    pub fn observe(
        &mut self,
        side: Side,
        event: WatermarkEvent,
    ) -> (Option<Watermark>, Option<WatermarkStatus>) {
        let index = side as usize;
        let was_idle = self.idle == [true; 2];
        match event {
            WatermarkEvent::Watermark(mark) if !self.idle[index] => {
                self.inputs[index] = self.inputs[index].max(mark.0);
            }
            WatermarkEvent::Watermark(_) => return (None, None),
            WatermarkEvent::Status(status) => self.idle[index] = status == WatermarkStatus::Idle,
        }
        let idle = self.idle == [true; 2];
        let status = (idle != was_idle).then_some(if idle {
            WatermarkStatus::Idle
        } else {
            WatermarkStatus::Active
        });
        let next = if idle {
            self.inputs.into_iter().max()
        } else {
            self.inputs
                .into_iter()
                .zip(self.idle)
                .filter_map(|(t, idle)| (!idle && t >= self.watermark).then_some(t))
                .min()
        };
        (next.filter(|&t| t > self.watermark).map(Watermark), status)
    }
}

fn id_bytes(id: u64) -> Bytes {
    Bytes::copy_from_slice(&id.to_be_bytes())
}

// Widening the timestamp arithmetic avoids overflow and spurious matches at
// i64::MIN/MAX when one or both bounds fall outside the timestamp domain.
type TimeIndex = BTreeSet<(i128, u64)>;

pub(crate) struct JoinState {
    table: TableState<StoredRow>,
    index: BTreeMap<(Side, Bytes), TimeIndex>,
    // Temporal probes must all run before build-side cleanup. Other joins
    // fire the earliest (deadline, row ID) across both inputs.
    timers: [TimeIndex; 2],
    delays: [Option<i128>; 2],
    next_id: u64,
    pub(super) progress: Progress,
}

impl JoinState {
    pub(super) fn new(
        id: OperatorID,
        spec: &JoinSpec,
        plan: impl Serialize,
        delays: [Option<i128>; 2],
    ) -> Result<Self> {
        spec.validate()?;
        let table = TableState::new(id, (spec.plan(), plan), Arc::new(RowSerializer))?;
        Ok(Self::empty(table, delays))
    }

    fn empty(table: TableState<StoredRow>, delays: [Option<i128>; 2]) -> Self {
        Self {
            table,
            index: BTreeMap::new(),
            timers: Default::default(),
            delays,
            next_id: 0,
            progress: Progress::default(),
        }
    }

    pub(crate) fn freeze(&mut self, checkpoint_id: u64) -> Result<KeyedStore> {
        let progress = serde_json::to_vec(&self.progress)
            .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()))?;
        self.table.progress.update(progress.into())?;
        self.table.freeze(checkpoint_id)
    }

    pub(super) fn restored(
        &self,
        id: OperatorID,
        snapshot: Option<OperatorSubtaskState>,
        spec: &JoinSpec,
    ) -> Result<Self> {
        let table = self.table.restored(id, snapshot)?;
        let mut state = Self::empty(table, self.delays);
        if let Some(bytes) = state.table.progress.value()? {
            state.progress = serde_json::from_slice(&bytes)
                .map_err(|e| RhError::new(ErrorCode::Checkpoint, e.to_string()))?;
        }
        for (bytes, record) in state.table.entries.entries()? {
            let id = u64::from_be_bytes(
                bytes
                    .as_ref()
                    .try_into()
                    .map_err(|_| invalid("invalid join row ID"))?,
            );
            let key = spec.key(record.side, &record.row)?;
            state.add_index(key, id, record.side, record.time);
            state.next_id = state.next_id.max(
                id.checked_add(1)
                    .ok_or_else(|| invalid("join row ID overflow"))?,
            );
        }
        Ok(state)
    }

    pub(super) fn len(&self) -> usize {
        self.index.values().map(TimeIndex::len).sum()
    }

    fn add_index(&mut self, key: Bytes, id: u64, side: Side, time: i64) {
        let time = i128::from(time);
        self.index
            .entry((side, key))
            .or_default()
            .insert((time, id));
        if let Some(delay) = self.delays[side as usize] {
            self.timers[side as usize].insert((time + delay, id));
        }
    }

    // Serialize the new occurrence and any changed opposite rows as one
    // MapState batch. Only publish its index entries after the write succeeds.
    pub(super) fn insert(
        &mut self,
        key: Bytes,
        record: StoredRow,
        mut changes: Vec<(u64, StoredRow)>,
    ) -> Result<()> {
        let id = self.next_id;
        let next = id
            .checked_add(1)
            .ok_or_else(|| invalid("join row ID overflow"))?;
        let (side, time) = (record.side, record.time);
        if changes.is_empty() {
            self.table.entries.put(id_bytes(id), record)?;
        } else {
            changes.push((id, record));
            self.update(changes)?;
        }
        self.add_index(key, id, side, time);
        self.next_id = next;
        Ok(())
    }

    pub(super) fn update(&self, records: Vec<(u64, StoredRow)>) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        self.table.entries.put_all(
            records
                .into_iter()
                .map(|(id, record)| (id_bytes(id), record))
                .collect(),
        )
    }

    pub(super) fn remove(&mut self, key: Bytes, id: u64, record: &StoredRow) -> Result<()> {
        self.remove_at(record.side, key, i128::from(record.time), id)
    }

    pub(super) fn remove_at(&mut self, side: Side, key: Bytes, time: i128, id: u64) -> Result<()> {
        let group = (side, key);
        let bucket = self
            .index
            .get_mut(&group)
            .ok_or_else(|| invalid("missing join key"))?;
        self.table.entries.remove(&id_bytes(id))?;
        bucket.remove(&(time, id));
        if bucket.is_empty() {
            self.index.remove(&group);
        }
        if let Some(delay) = self.delays[side as usize] {
            self.timers[side as usize].remove(&(time + delay, id));
        }
        Ok(())
    }

    pub(super) fn get(&self, id: u64) -> Result<StoredRow> {
        self.table
            .entries
            .get(&id_bytes(id))?
            .ok_or_else(|| invalid("missing join record"))
    }

    pub(super) fn due(&self, now: i128) -> Result<Option<(i128, u64, StoredRow)>> {
        match self.timers.iter().filter_map(TimeIndex::first).min() {
            Some(&(time, id)) if time <= now => Ok(Some((time, id, self.get(id)?))),
            _ => Ok(None),
        }
    }

    pub(super) fn due_probes(&self, now: i128) -> impl Iterator<Item = u64> + '_ {
        self.timers[Side::Left as usize]
            .range(..=(now, u64::MAX))
            .map(|&(_, id)| id)
    }

    pub(super) fn retain_version(&mut self, time: i128, id: u64) {
        self.timers[Side::Right as usize].remove(&(time, id));
    }

    // Temporal build records are unique by (key, time). A replacement at
    // the watermark must also rearm a previously retained version's timer.
    pub(super) fn put_version(&mut self, key: Bytes, record: StoredRow) -> Result<()> {
        let time = i128::from(record.time);
        if let Some((_, id)) = self.version_at(&key, time).filter(|&(t, _)| t == time) {
            self.table.entries.put(id_bytes(id), record)?;
            self.timers[Side::Right as usize].insert((time, id));
            Ok(())
        } else {
            self.insert(key, record, Vec::new())
        }
    }

    pub(super) fn version_at(&self, key: &Bytes, time: i128) -> Option<(i128, u64)> {
        self.index
            .get(&(Side::Right, key.clone()))?
            .range(..=(time, u64::MAX))
            .next_back()
            .copied()
    }

    // Retract the oldest copy by full SQL row identity, ignoring RowKind.
    pub(super) fn find(
        &self,
        side: Side,
        key: &Bytes,
        row: &RowData,
    ) -> Result<Option<(u64, StoredRow)>> {
        let Some(group) = self.index.get(&(side, key.clone())) else {
            return Ok(None);
        };
        let target = encode_fields(&row.fields);
        for &(_, id) in group {
            let record = self.get(id)?;
            if encode_fields(&record.row.fields) == target {
                return Ok(Some((id, record)));
            }
        }
        Ok(None)
    }

    // Read detached records so a failing predicate cannot partially apply a change.
    pub(super) fn matches(
        &self,
        spec: &JoinSpec,
        key: &Bytes,
        input: &StoredRow,
        range: RangeInclusive<i128>,
    ) -> Result<Vec<(u64, StoredRow)>> {
        let mut matches = Vec::new();
        let Some(group) = self.index.get(&(input.side.other(), key.clone())) else {
            return Ok(matches);
        };
        if spec.keys[input.side as usize]
            .iter()
            .any(|&i| input.row.fields[i].is_null())
        {
            return Ok(matches);
        }
        for &(_, id) in group.range((*range.start(), 0)..=(*range.end(), u64::MAX)) {
            let other = self.get(id)?;
            let (left, right) = input.side.ordered(&input.row, &other.row);
            if let Some(condition) = &spec.condition {
                if !condition(left, right)? {
                    continue;
                }
            }
            matches.push((id, other));
        }
        Ok(matches)
    }
}
