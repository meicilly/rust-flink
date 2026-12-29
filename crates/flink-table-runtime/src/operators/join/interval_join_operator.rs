//! Append-only time interval join. For a left timestamp L and right timestamp
//! R, both ends of L + lower_bound <= R <= L + upper_bound are inclusive.

use super::{
    config, event_time,
    state::{JoinState, StoredRow},
    JoinSpec, Side,
};
use flink_core::{OperatorID, StreamRecord, Watermark};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{Output, StreamElement};
use flink_table_common::{RowData, RowKind};
use rh_common_error::Result;
use serde::Serialize;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum IntervalTimeMode {
    EventTime,
    ProcTime,
}

/// A match is emitted immediately. Only the first millisecond after the
/// inclusive interval can finalize an unmatched outer row.
pub struct IntervalJoinOperator {
    pub(crate) id: OperatorID,
    spec: JoinSpec,
    mode: IntervalTimeMode,
    lower: i128,
    upper: i128,
    time_columns: [Option<usize>; 2],
    pub(crate) state: JoinState,
}

impl IntervalJoinOperator {
    /// Bounds and clocks are in milliseconds. Event time uses a TIMESTAMP or
    /// BIGINT column on each side. Pass None for both columns in processing
    /// time mode, where the clock starts at 0.
    pub fn new(
        spec: JoinSpec,
        mode: IntervalTimeMode,
        lower_bound: i64,
        upper_bound: i64,
        left_time_column: Option<usize>,
        right_time_column: Option<usize>,
    ) -> Result<Self> {
        if lower_bound > upper_bound {
            return Err(config("interval join lower bound exceeds upper bound"));
        }
        let time_columns = [left_time_column, right_time_column];
        for (column, arity) in time_columns.into_iter().zip(spec.arities) {
            match mode {
                IntervalTimeMode::EventTime if column.is_none_or(|index| index >= arity) => {
                    return Err(config("interval join requires valid event-time columns"));
                }
                IntervalTimeMode::ProcTime if column.is_some() => {
                    return Err(config("processing-time join does not use time columns"));
                }
                _ => (),
            }
        }
        let id = OperatorID::new();
        let lower = i128::from(lower_bound);
        let upper = i128::from(upper_bound);
        let state = JoinState::new(
            id,
            &spec,
            (
                "interval-join-v1",
                mode,
                lower_bound,
                upper_bound,
                time_columns,
            ),
            [Some(upper + 1), Some(1 - lower)],
        )?;
        Ok(Self {
            id,
            spec,
            mode,
            lower,
            upper,
            time_columns,
            state,
        })
    }

    pub(crate) fn reset(&mut self, snapshot: Option<OperatorSubtaskState>) -> Result<()> {
        self.state = self.state.restored(self.id, snapshot, &self.spec)?;
        Ok(())
    }

    pub fn current_watermark(&self) -> i64 {
        self.state.progress.watermark
    }

    pub fn current_processing_time(&self) -> i64 {
        self.state.progress.processing_time
    }

    pub(super) fn process(&mut self, side: Side, row: &RowData) -> Result<Vec<RowData>> {
        if row.kind != RowKind::Insert {
            return Err(config("interval join requires insert-only inputs"));
        }
        let key = self.spec.key(side, row)?;
        let (time, now) = match self.time_columns[side as usize] {
            Some(column_index) => (event_time(row, column_index)?, self.current_watermark()),
            None => (
                self.current_processing_time(),
                self.current_processing_time(),
            ),
        };
        let t = i128::from(time);
        let range = match side {
            Side::Left => t + self.lower..=t + self.upper,
            Side::Right => t - self.upper..=t - self.lower,
        };
        // A late row can still match the live opposite cache. If its own
        // horizon has passed, finalize it immediately instead of rearming it.
        let expired = i128::from(now) > *range.end() || now == i64::MAX;
        let mut input = StoredRow {
            side,
            time,
            row: row.clone(),
            matches: 0,
            padded: false,
        };
        let mut matches = self.state.matches(&self.spec, &key, &input, range)?;
        let mut out = Vec::with_capacity(matches.len());
        for (_, other) in &matches {
            out.push(side.join(row, &other.row, RowKind::Insert));
        }
        input.matches = i64::from(!matches.is_empty());
        if self.spec.join_type.preserves(side.other()) {
            matches.retain_mut(|(_, other)| {
                let first = other.matches == 0;
                other.matches = 1;
                first
            });
        } else {
            matches.clear();
        }
        if expired {
            self.state.update(matches)?;
            if input.matches == 0 && self.spec.join_type.preserves(side) {
                out.push(self.spec.pad(side, row, RowKind::Insert));
            }
        } else {
            self.state.insert(key, input, matches)?;
        }
        Ok(out)
    }

    fn fire_until(
        &mut self,
        now: i64,
        mut emit: impl FnMut(Option<i64>, RowData) -> Result<()>,
    ) -> Result<()> {
        let until = if now == i64::MAX {
            i128::MAX
        } else {
            i128::from(now)
        };
        while let Some((deadline, id, record)) = self.state.due(until)? {
            if record.matches == 0 && self.spec.join_type.preserves(record.side) {
                // A single watermark may trigger many distinct event-time timers.
                let timestamp = (self.mode == IntervalTimeMode::EventTime)
                    .then(|| i64::try_from(deadline).unwrap_or(i64::MAX));
                emit(
                    timestamp,
                    self.spec.pad(record.side, &record.row, RowKind::Insert),
                )?;
            }
            let key = self.spec.key(record.side, &record.row)?;
            self.state.remove(key, id, &record)?;
        }
        Ok(())
    }

    fn collect_until(&mut self, now: i64) -> Result<Vec<RowData>> {
        let mut rows = Vec::new();
        self.fire_until(now, |_, row| {
            rows.push(row);
            Ok(())
        })?;
        Ok(rows)
    }

    fn emit_until(&mut self, now: i64, output: &mut dyn Output<RowData>) -> Result<()> {
        self.fire_until(now, |timestamp, value| {
            output.emit(StreamElement::Record(StreamRecord { value, timestamp }))
        })
    }

    /// Advance the combined watermark of both inputs. MAX ends event time.
    pub fn advance_watermark(&mut self, timestamp: i64) -> Result<Vec<RowData>> {
        if self.mode != IntervalTimeMode::EventTime || timestamp <= self.current_watermark() {
            return Ok(Vec::new());
        }
        let out = self.collect_until(timestamp)?;
        self.state.progress.advance_combined(timestamp);
        Ok(out)
    }

    /// Advance the logical processing clock. Event-time joins ignore this clock.
    pub fn on_processing_time(&mut self, timestamp: i64) -> Result<Vec<RowData>> {
        if self.mode != IntervalTimeMode::ProcTime || timestamp <= self.current_processing_time() {
            return Ok(Vec::new());
        }
        let out = self.collect_until(timestamp)?;
        self.state.progress.processing_time = timestamp;
        Ok(out)
    }

    pub(crate) fn process_timer(
        &mut self,
        time: i64,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        if self.mode == IntervalTimeMode::ProcTime && time > self.current_processing_time() {
            self.emit_until(time, output)?;
            self.state.progress.processing_time = time;
        }
        Ok(())
    }

    pub(crate) fn flush(&mut self, output: &mut dyn Output<RowData>) -> Result<()> {
        self.emit_until(i64::MAX, output)
    }

    pub(super) fn emit_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        let mut downstream = mark;
        if self.mode == IntervalTimeMode::EventTime {
            self.emit_until(mark.0, output)?;
            if mark != Watermark::MAX_WATERMARK {
                // Hold back the downstream watermark for results still pending on either side.
                let delay = self.upper.max(-self.lower);
                downstream.0 = (i128::from(mark.0) - delay).max(i128::from(i64::MIN)) as i64;
            }
        }
        output.emit(StreamElement::Watermark(downstream))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlinkJoinType::{self, *};
    use flink_core::WatermarkStatus;
    use flink_streaming_runtime::{StreamOperatorTestHarness, TwoInputStreamOperator};
    use flink_table_common::FieldValue::*;
    use rh_common_error::ErrorCode;
    use IntervalTimeMode::*;

    fn spec(kind: FlinkJoinType) -> JoinSpec {
        JoinSpec::new(kind, vec![0], vec![0], 2, 2)
    }

    fn event(kind: FlinkJoinType, lower: i64, upper: i64) -> Result<IntervalJoinOperator> {
        IntervalJoinOperator::new(spec(kind), EventTime, lower, upper, Some(1), Some(1))
    }

    fn row(key: i32, time: i64) -> RowData {
        RowData::insert(vec![Int(key), Timestamp(time)])
    }

    fn pair(key: i32, left: i64, right: i64) -> RowData {
        RowData::insert(vec![Int(key), Timestamp(left), Int(key), Timestamp(right)])
    }

    fn left(key: i32, time: i64) -> RowData {
        RowData::insert(vec![Int(key), Timestamp(time), Null, Null])
    }

    fn right(key: i32, time: i64) -> RowData {
        RowData::insert(vec![Null, Null, Int(key), Timestamp(time)])
    }

    #[test]
    fn inner_event_time_includes_both_boundaries_in_both_directions() -> Result<()> {
        let mut op = event(Inner, -2, 4)?;
        for time in [105, 104, 97, 98, 98] {
            assert!(op.process_right(&row(1, time))?.is_empty());
        }
        op.process_right(&row(2, 100))?;
        assert_eq!(
            op.process_left(&row(1, 100))?,
            [pair(1, 100, 98), pair(1, 100, 98), pair(1, 100, 104),]
        );
        for time in [203, 195, 196, 202] {
            assert!(op.process_left(&row(1, time))?.is_empty());
        }
        assert_eq!(
            op.process_right(&row(1, 200))?,
            [pair(1, 196, 200), pair(1, 202, 200)]
        );
        assert!(op.on_processing_time(999)?.is_empty());
        assert_eq!(op.num_buffered_rows(), 12);
        assert!(op.advance_watermark(i64::MAX)?.is_empty());
        assert_eq!(op.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn outer_timers_expire_after_the_last_eligible_millisecond_once() -> Result<()> {
        for kind in [Left, Right, Full] {
            let mut op = event(kind, -2, 5)?;
            assert!(op.process_left(&row(1, 10))?.is_empty());
            assert!(op.process_right(&row(2, 10))?.is_empty());
            assert!(op.advance_watermark(12)?.is_empty());
            assert_eq!(op.num_buffered_rows(), 2);
            let expected = if kind == Left {
                vec![]
            } else {
                vec![right(2, 10)]
            };
            assert_eq!(op.advance_watermark(13)?, expected);
            assert_eq!(op.num_buffered_rows(), 1);
            assert!(op.advance_watermark(13)?.is_empty());
            assert!(op.advance_watermark(9)?.is_empty());
            assert_eq!(op.current_watermark(), 13);
            assert!(op.advance_watermark(15)?.is_empty());
            let expected = if kind == Right {
                vec![]
            } else {
                vec![left(1, 10)]
            };
            assert_eq!(op.advance_watermark(16)?, expected);
            assert_eq!(op.num_buffered_rows(), 0);
            assert!(op.advance_watermark(i64::MAX)?.is_empty());
        }
        Ok(())
    }

    #[test]
    fn matched_flags_are_per_occurrence_and_survive_one_sided_cleanup_and_restore() -> Result<()> {
        let build = || {
            let spec = JoinSpec::new(Full, vec![0], vec![1], 3, 2).with_condition(|l, r| {
                Ok(l.fields[2] == Boolean(true) && r.fields[0] == BigInt(10))
            });
            IntervalJoinOperator::new(spec, EventTime, -1, 5, Some(1), Some(0))
        };
        let l = |flag| RowData::insert(vec![Int(1), Timestamp(10), Boolean(flag)]);
        let r = |time| RowData::insert(vec![BigInt(time), Int(1)]);
        let mut op = build()?;
        op.process_left(&l(true))?;
        op.process_left(&l(false))?;
        assert_eq!(
            op.process_right(&r(10))?,
            [RowData::insert(vec![
                Int(1),
                Timestamp(10),
                Boolean(true),
                BigInt(10),
                Int(1)
            ])]
        );
        assert!(op.process_right(&r(11))?.is_empty());
        assert!(op.advance_watermark(11)?.is_empty());
        let snapshot = op.snapshot()?;
        op.advance_watermark(i64::MAX)?;
        let mut restored = build()?;
        restored.restore(snapshot)?;
        assert_eq!(restored.current_watermark(), 11);
        assert_eq!(restored.num_buffered_rows(), 4);
        assert!(restored.advance_watermark(12)?.is_empty());
        assert_eq!(
            restored.advance_watermark(13)?,
            [RowData::insert(vec![Null, Null, Null, BigInt(11), Int(1)])]
        );
        assert_eq!(
            restored.advance_watermark(16)?,
            [RowData::insert(vec![
                Int(1),
                Timestamp(10),
                Boolean(false),
                Null,
                Null
            ])]
        );
        assert_eq!(restored.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn processing_clock_replays_inclusive_range_and_unmatched_timers() -> Result<()> {
        let build = || IntervalJoinOperator::new(spec(Full), ProcTime, -3, 2, None, None);
        let mut op = build()?;
        op.on_processing_time(10)?;
        op.process_right(&row(1, 99))?;
        op.process_left(&row(2, 11))?;
        assert!(op.advance_watermark(i64::MAX)?.is_empty());
        assert!(op.on_processing_time(12)?.is_empty());
        // Processing time ignores the contents of timestamp fields.
        assert_eq!(op.process_right(&row(2, -40))?, [pair(2, 11, -40)]);
        op.process_left(&row(3, 45))?;
        let snapshot = op.snapshot()?;
        let mut replay = build()?;
        replay.restore(snapshot)?;
        assert_eq!(replay.current_processing_time(), 12);
        assert!(replay.on_processing_time(13)?.is_empty());
        assert_eq!(replay.process_left(&row(1, 0))?, [pair(1, 0, 99)]);
        assert!(replay.on_processing_time(14)?.is_empty());
        assert!(replay.process_left(&row(1, 77))?.is_empty());
        assert_eq!(replay.on_processing_time(15)?, [left(3, 45)]);
        assert_eq!(replay.on_processing_time(17)?, [left(1, 77)]);
        assert_eq!(replay.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn signed_one_sided_intervals_probe_before_immediate_expiration() -> Result<()> {
        let mut future = IntervalJoinOperator::new(spec(Full), ProcTime, 2, 4, None, None)?;
        future.on_processing_time(10)?;
        future.process_left(&row(1, 0))?;
        future.on_processing_time(11)?;
        assert_eq!(future.process_right(&row(1, 2))?, [right(1, 2)]);
        future.on_processing_time(12)?;
        assert_eq!(future.process_right(&row(1, 3))?, [pair(1, 0, 3)]);
        assert_eq!(future.num_buffered_rows(), 1);
        assert!(future.on_processing_time(15)?.is_empty());

        let mut past = IntervalJoinOperator::new(spec(Full), ProcTime, -4, -2, None, None)?;
        past.on_processing_time(10)?;
        past.process_right(&row(1, 4))?;
        past.on_processing_time(14)?;
        assert_eq!(past.process_left(&row(1, 2))?, [pair(1, 2, 4)]);
        assert_eq!(past.process_left(&row(2, 2))?, [left(2, 2)]);
        assert!(past.on_processing_time(15)?.is_empty());
        assert_eq!(past.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn late_rows_probe_live_cache_but_do_not_reopen_closed_intervals() -> Result<()> {
        let mut op = event(Full, -3, 4)?;
        op.advance_watermark(100)?;
        assert!(op.process_left(&row(1, 98))?.is_empty());
        assert_eq!(op.process_right(&row(1, 102))?, [pair(1, 98, 102)]);
        assert_eq!(op.process_left(&row(2, 91))?, [left(2, 91)]);
        assert_eq!(op.process_right(&row(2, 95))?, [right(2, 95)]);
        assert_eq!(op.num_buffered_rows(), 2);
        assert!(op.advance_watermark(106)?.is_empty());
        assert_eq!(op.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn zero_width_interval_matches_same_tick_and_never_joins_null_keys() -> Result<()> {
        let mut op = event(Full, 0, 0)?;
        let null = RowData::insert(vec![Null, Timestamp(-5)]);
        op.process_left(&null)?;
        op.process_right(&null)?;
        op.process_left(&row(1, -5))?;
        assert!(op.advance_watermark(-5)?.is_empty());
        assert_eq!(op.process_right(&row(1, -5))?, [pair(1, -5, -5)]);
        assert_eq!(
            op.advance_watermark(-4)?,
            [
                RowData::insert(vec![Null, Timestamp(-5), Null, Null]),
                RowData::insert(vec![Null, Null, Null, Timestamp(-5)])
            ]
        );
        Ok(())
    }

    #[test]
    fn overflow_does_not_turn_out_of_range_times_into_matches() -> Result<()> {
        let mut op = event(Full, 1, 2)?;
        op.process_left(&row(1, i64::MAX))?;
        assert!(op.process_right(&row(1, i64::MAX))?.is_empty());
        assert_eq!(
            op.advance_watermark(i64::MAX)?,
            [right(1, i64::MAX), left(1, i64::MAX)]
        );
        let mut reverse = event(Inner, i64::MIN, 0)?;
        reverse.process_right(&row(1, i64::MIN))?;
        assert_eq!(reverse.process_left(&row(1, 0))?, [pair(1, 0, i64::MIN)]);
        assert!(reverse.advance_watermark(i64::MAX)?.is_empty());
        assert_eq!(reverse.num_buffered_rows(), 0);
        Ok(())
    }

    #[test]
    fn runtime_combines_watermarks_and_restores_ahead_input_before_firing() -> Result<()> {
        let mut op = event(Left, -1, 3)?;
        let mut output = Vec::new();
        op.process_element1(StreamRecord::new(row(2, 13)), &mut output)?;
        op.process_element1(StreamRecord::new(row(1, 10)), &mut output)?;
        op.process_watermark1(Watermark(20), &mut output)?;
        assert!(output.is_empty());
        let mut replay = event(Left, -1, 3)?;
        replay.restore(op.snapshot()?)?;
        replay.process_watermark2(Watermark(13), &mut output)?;
        assert_eq!(output, [StreamElement::Watermark(Watermark(10))]);
        replay.process_watermark_status2(WatermarkStatus::Idle, &mut output)?;
        assert_eq!(
            output[1..],
            [
                StreamElement::Record(StreamRecord::with_timestamp(left(1, 10), 14)),
                StreamElement::Record(StreamRecord::with_timestamp(left(2, 13), 17)),
                StreamElement::Watermark(Watermark(17)),
            ]
        );
        assert_eq!(replay.current_watermark(), 20);
        assert_eq!(replay.num_buffered_rows(), 0);
        replay.process_watermark_status2(WatermarkStatus::Active, &mut output)?;
        replay.process_watermark2(Watermark(18), &mut output)?;
        replay.process_watermark1(Watermark(25), &mut output)?;
        assert_eq!(replay.current_watermark(), 25);
        replay.process_watermark2(Watermark(25), &mut output)?;
        replay.process_watermark1(Watermark(30), &mut output)?;
        assert_eq!(replay.current_watermark(), 25);
        Ok(())
    }

    #[test]
    fn runtime_processing_time_and_finish_emit_each_unmatched_row_once() -> Result<()> {
        let mut harness = StreamOperatorTestHarness::new(IntervalJoinOperator::new(
            spec(Right),
            ProcTime,
            -2,
            1,
            None,
            None,
        )?);
        harness.open(None)?;
        harness.set_processing_time(7)?;
        harness
            .operator
            .process_element2(StreamRecord::new(row(1, 4)), &mut harness.output)?;
        harness.set_processing_time(9)?;
        assert!(harness.output.is_empty());
        harness.set_processing_time(10)?;
        assert_eq!(
            harness.output,
            [StreamElement::Record(StreamRecord::new(right(1, 4)))]
        );
        harness
            .operator
            .process_element2(StreamRecord::new(row(2, 4)), &mut harness.output)?;
        harness.close()?;
        assert_eq!(
            harness.output[1..],
            [StreamElement::Record(StreamRecord::new(right(2, 4)))]
        );
        Ok(())
    }

    #[test]
    fn invalid_intervals_and_rows_leave_state_untouched() -> Result<()> {
        assert!(event(Inner, 4, 3).is_err());
        assert!(IntervalJoinOperator::new(spec(Inner), EventTime, 0, 0, None, Some(1)).is_err());
        assert!(IntervalJoinOperator::new(spec(Inner), EventTime, 0, 0, Some(1), Some(2)).is_err());
        let mut op = event(Inner, 0, 0)?;
        assert!(op
            .process_left(&RowData::insert(vec![Int(1), Null]))
            .is_err());
        assert!(op
            .process_right(&RowData::with_kind(
                RowKind::Delete,
                vec![Int(1), Timestamp(0)]
            ))
            .is_err());
        assert_eq!(op.num_buffered_rows(), 0);
        op.process_left(&row(1, 5))?;
        assert_eq!(
            op.restore(event(Inner, -1, 0)?.snapshot()?)
                .unwrap_err()
                .code,
            ErrorCode::Checkpoint
        );
        assert_eq!(op.process_right(&row(1, 5))?, [pair(1, 5, 5)]);
        Ok(())
    }
}
