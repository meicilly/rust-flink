//! Event-time TUMBLE with zero allowed lateness. Windows are [start, end)
//! and fire at end - 1 ms. Output columns are keys, aggregates, window_start
//! and window_end. Window boundaries are TIMESTAMP values in milliseconds.

use crate::{
    aggregate::{Accumulator, AccumulatorSerializer, AggregateCall},
    column, is_add,
    key::{append_key, ordered_i64},
    state::TableState,
};
use bytes::Bytes;
use flink_core::{OperatorID, StreamRecord, Watermark};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{
    EventTimeWindows, OneInputStreamOperator, Output, StreamElement, TimeWindow,
};
use flink_table_common::{FieldValue as V, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeSet, sync::Arc};

pub struct TumbleWindowAggregateOperator {
    pub(crate) id: OperatorID,
    keys: Vec<usize>,
    calls: Arc<[AggregateCall]>,
    time_column: usize,
    assigner: EventTimeWindows,
    size: i64,
    watermark: i64,
    dropped: u64,
    // Ordered by trigger timestamp and then SQL key. Rebuild from managed
    // state on restore instead of independently checkpointing duplicate timers.
    timers: BTreeSet<Bytes>,
    pub(crate) state: TableState<Accumulator>,
}

impl TumbleWindowAggregateOperator {
    pub fn new(
        keys: Vec<usize>,
        calls: Vec<AggregateCall>,
        time_column: usize,
        size_ms: i64,
        offset_ms: i64,
    ) -> Result<Self> {
        let assigner = EventTimeWindows::tumbling(size_ms)?.with_offset(offset_ms)?;
        let id = OperatorID::new();
        let calls = Arc::<[AggregateCall]>::from(calls);
        let state = TableState::new(
            id,
            ("tumble-v1", &keys, &*calls, time_column, size_ms, offset_ms),
            Arc::new(AccumulatorSerializer(calls.clone())),
        )?;
        Ok(Self {
            id,
            keys,
            calls,
            time_column,
            assigner,
            size: size_ms,
            watermark: Watermark::UNINITIALIZED.0,
            dropped: 0,
            timers: BTreeSet::new(),
            state,
        })
    }

    pub(crate) fn reset(&mut self, snapshot: Option<OperatorSubtaskState>) -> Result<()> {
        let state = self.state.restored(self.id, snapshot)?;
        let (watermark, dropped) = match state.progress.value()? {
            Some(bytes) => {
                let data: [u8; 16] = bytes
                    .as_ref()
                    .try_into()
                    .map_err(|_| invalid("invalid window progress"))?;
                (
                    i64::from_be_bytes(data[..8].try_into().unwrap()),
                    u64::from_be_bytes(data[8..].try_into().unwrap()),
                )
            }
            None => (Watermark::UNINITIALIZED.0, 0),
        };
        let mut timers = BTreeSet::new();
        for key in state.entries.keys()? {
            let time = trigger_time(&key)?;
            if time <= watermark || self.assign_window(time)?.max_timestamp() != time {
                return Err(invalid("expired or misaligned window in checkpoint"));
            }
            timers.insert(key);
        }
        self.state = state;
        self.watermark = watermark;
        self.dropped = dropped;
        self.timers = timers;
        Ok(())
    }

    fn update_progress(&mut self, watermark: i64, dropped: u64) -> Result<()> {
        let mut bytes = Vec::with_capacity(16);
        bytes.extend(watermark.to_be_bytes());
        bytes.extend(dropped.to_be_bytes());
        self.state.progress.update(bytes.into())?;
        self.watermark = watermark;
        self.dropped = dropped;
        Ok(())
    }

    pub fn assign_window(&self, timestamp: i64) -> Result<TimeWindow> {
        self.assigner
            .assign_windows(timestamp)?
            .pop()
            .ok_or_else(|| invalid("no tumbling window"))
    }

    pub fn num_windows(&self) -> usize {
        self.timers.len()
    }

    pub fn current_watermark(&self) -> i64 {
        self.watermark
    }

    pub fn num_late_records_dropped(&self) -> u64 {
        self.dropped
    }

    pub fn process(&mut self, row: &RowData) -> Result<()> {
        let timestamp = match column(row, self.time_column)? {
            V::Timestamp(t) | V::BigInt(t) => *t,
            _ => return Err(invalid("event time must be a non-null TIMESTAMP or BIGINT")),
        };
        let fire = self.assign_window(timestamp)?.max_timestamp();
        if fire <= self.watermark {
            return self.update_progress(self.watermark, self.dropped.saturating_add(1));
        }
        let mut key = ordered_i64(fire).to_vec();
        append_key(&mut key, row, &self.keys)?;
        let key = Bytes::from(key);
        let mut acc = match self.state.entries.get(&key)? {
            Some(acc) => acc,
            None if !is_add(row.kind) => return Ok(()),
            None => Accumulator::new(&self.calls),
        };
        acc.apply(&self.calls, row, &mut self.state, &key)?;
        if acc.is_empty() {
            self.state.entries.remove(&key)?;
            self.timers.remove(&key);
        } else {
            self.state.entries.put(key.clone(), acc)?;
            self.timers.insert(key);
        }
        Ok(())
    }

    /// Emit one INSERT per nonempty window, in trigger-time and key order.
    pub fn advance_watermark(&mut self, timestamp: i64) -> Result<Vec<RowData>> {
        let mut rows = Vec::new();
        self.fire_until(timestamp, |_, row| {
            rows.push(row);
            Ok(())
        })?;
        Ok(rows)
    }

    fn fire_until(
        &mut self,
        timestamp: i64,
        mut emit: impl FnMut(i64, RowData) -> Result<()>,
    ) -> Result<()> {
        if timestamp <= self.watermark {
            return Ok(());
        }
        while let Some(key) = self.timers.first() {
            let time = trigger_time(key)?;
            if time > timestamp {
                break;
            }
            let acc = self
                .state
                .entries
                .get(key)?
                .ok_or_else(|| invalid("missing window state"))?;
            let mut fields = acc.result(&key[8..])?;
            let end = time
                .checked_add(1)
                .ok_or_else(|| invalid("window end overflow"))?;
            let start = end
                .checked_sub(self.size)
                .ok_or_else(|| invalid("window start overflow"))?;
            fields.extend([V::Timestamp(start), V::Timestamp(end)]);
            emit(time, RowData::insert(fields))?;
            self.state.clear_window(key, &self.calls)?;
            self.timers.pop_first();
        }
        self.update_progress(timestamp, self.dropped)
    }
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::State, message)
}

fn trigger_time(key: &[u8]) -> Result<i64> {
    let bytes = key
        .first_chunk::<8>()
        .ok_or_else(|| invalid("truncated window key"))?;
    Ok(i64::from_be_bytes(*bytes) ^ i64::MIN)
}

impl OneInputStreamOperator<RowData> for TumbleWindowAggregateOperator {
    fn process_element(
        &mut self,
        record: StreamRecord<RowData>,
        _: &mut dyn Output<RowData>,
    ) -> Result<()> {
        self.process(&record.value)
    }

    fn process_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        if mark.0 <= self.watermark {
            return Ok(());
        }
        self.fire_until(mark.0, |time, row| {
            output.emit(StreamElement::Record(StreamRecord::with_timestamp(
                row, time,
            )))
        })?;
        output.emit(StreamElement::Watermark(mark))
    }
}
