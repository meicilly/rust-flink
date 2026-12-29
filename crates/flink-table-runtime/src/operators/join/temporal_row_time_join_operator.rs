//! Event-time temporal join (`FOR SYSTEM_TIME AS OF`). The right input is
//! a versioned table. Each left changelog record probes it at its own time.

use super::{
    config, event_time, matches_condition,
    state::{JoinState, StoredRow},
    JoinSpec, Side,
};
use crate::is_add;
use bytes::Bytes;
use flink_core::{OperatorID, StreamRecord, Watermark};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{Output, StreamElement};
use flink_table_common::RowData;
use rh_common_error::Result;

/// A combined watermark closes all probes up to and including its timestamp.
/// Inputs strictly behind the watermark are late. Records at the watermark
/// can still participate in the next firing.
pub struct TemporalRowTimeJoinOperator {
    pub(crate) id: OperatorID,
    spec: JoinSpec,
    time_columns: [usize; 2],
    pub(crate) state: JoinState,
}

impl TemporalRowTimeJoinOperator {
    /// Supply keys, arities and the optional predicate in the join spec. Both
    /// time columns must be TIMESTAMP or BIGINT. Use `with_operator_id` to
    /// assign a stable job-graph ID before opening the operator.
    pub fn new(spec: JoinSpec, left_time_index: usize, right_time_index: usize) -> Result<Self> {
        if spec.join_type.is_right_outer() {
            return Err(config("temporal join supports only INNER and LEFT"));
        }
        let time_columns = [left_time_index, right_time_index];
        if time_columns
            .into_iter()
            .zip(spec.arities)
            .any(|(i, arity)| i >= arity)
        {
            return Err(config("temporal join requires valid event-time columns"));
        }
        let id = OperatorID::new();
        let state = JoinState::new(
            id,
            &spec,
            ("temporal-row-time-join-v1", time_columns),
            [Some(0), Some(0)],
        )?;
        Ok(Self {
            id,
            spec,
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

    pub(super) fn process(&mut self, side: Side, row: &RowData) -> Result<Vec<RowData>> {
        let key = self.spec.key(side, row)?;
        let time = event_time(row, self.time_columns[side as usize])?;
        if time < self.current_watermark() {
            return Ok(Vec::new());
        }
        // No probe can match a NULL build key, even a probe with the same NULLs.
        if side == Side::Right
            && self.spec.keys[side as usize]
                .iter()
                .any(|&i| row.fields[i].is_null())
        {
            return Ok(Vec::new());
        }
        let record = StoredRow {
            side,
            time,
            row: row.clone(),
            matches: 0,
            padded: false,
        };
        match side {
            Side::Left => self.state.insert(key, record, Vec::new())?,
            Side::Right => self.state.put_version(key, record)?,
        }
        Ok(Vec::new())
    }

    fn probe(&self, key: &Bytes, left: &StoredRow) -> Result<Option<RowData>> {
        // Select the version before testing its kind or residual predicate.
        // Neither a tombstone nor a failed predicate can expose its predecessor.
        if let Some((_, id)) = self.state.version_at(key, i128::from(left.time)) {
            let right = self.state.get(id)?.row;
            if is_add(right.kind) && matches_condition(&self.spec.condition, &left.row, &right)? {
                return Ok(Some(Side::Left.join(&left.row, &right, left.row.kind)));
            }
        }
        Ok(self
            .spec
            .join_type
            .is_left_outer()
            .then(|| self.spec.pad(Side::Left, &left.row, left.row.kind)))
    }

    fn fire_until(
        &mut self,
        watermark: i64,
        mut emit: impl FnMut(i64, RowData) -> Result<()>,
    ) -> Result<()> {
        let until = i128::from(watermark);
        // Evaluate before mutating state. The monotonically assigned row ID
        // restores probe arrival order across keys, timestamps and checkpoints.
        let mut results = Vec::new();
        for id in self.state.due_probes(until) {
            let record = self.state.get(id)?;
            let key = self.spec.key(Side::Left, &record.row)?;
            let result = self.probe(&key, &record)?;
            results.push((id, record.time, key, result));
        }
        results.sort_unstable_by_key(|&(id, ..)| id);
        for (id, time, key, result) in results {
            if let Some(row) = result {
                emit(time, row)?;
            }
            self.state
                .remove_at(Side::Left, key, i128::from(time), id)?;
        }

        // Timers fire in timestamp order. Each new version supersedes the
        // one retained by the previous firing, including across watermarks.
        while let Some((time, id, record)) = self.state.due(until)? {
            let key = self.spec.key(Side::Right, &record.row)?;
            if let Some((previous_time, previous)) = self.state.version_at(&key, time - 1) {
                self.state
                    .remove_at(Side::Right, key.clone(), previous_time, previous)?;
            }
            if is_add(record.row.kind) {
                self.state.retain_version(time, id);
            } else {
                self.state.remove(key, id, &record)?;
            }
        }
        Ok(())
    }

    /// Advance the combined watermark of both inputs.
    pub fn advance_watermark(&mut self, watermark: i64) -> Result<Vec<RowData>> {
        let mut rows = Vec::new();
        if watermark > self.current_watermark() {
            self.fire_until(watermark, |_, row| {
                rows.push(row);
                Ok(())
            })?;
            self.state.progress.advance_combined(watermark);
        }
        Ok(rows)
    }

    fn emit_until(&mut self, time: i64, output: &mut dyn Output<RowData>) -> Result<()> {
        self.fire_until(time, |timestamp, row| {
            output.emit(StreamElement::Record(StreamRecord::with_timestamp(
                row, timestamp,
            )))
        })
    }

    pub(crate) fn flush(&mut self, output: &mut dyn Output<RowData>) -> Result<()> {
        self.emit_until(i64::MAX, output)
    }

    pub(super) fn emit_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        self.emit_until(mark.0, output)?;
        output.emit(StreamElement::Watermark(mark))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlinkJoinType::{self, *};
    use flink_core::WatermarkStatus;
    use flink_state::{BarrierOptions, CheckpointBarrier};
    use flink_streaming_runtime::{
        StreamOperator, StreamOperatorTestHarness, TwoInputStreamOperator,
    };
    use flink_table_common::{
        FieldValue::*,
        RowKind::{self, *},
    };
    use rh_common_error::ErrorCode;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn spec(kind: FlinkJoinType) -> JoinSpec {
        JoinSpec::new(kind, vec![0], vec![1], 2, 3)
    }

    fn join(kind: FlinkJoinType) -> Result<TemporalRowTimeJoinOperator> {
        TemporalRowTimeJoinOperator::new(spec(kind), 1, 0)
    }

    fn probe(kind: RowKind, time: i64) -> RowData {
        RowData::with_kind(kind, vec![Int(1), Timestamp(time)])
    }

    fn version(kind: RowKind, time: i64, value: i32) -> RowData {
        RowData::with_kind(kind, vec![BigInt(time), Int(1), Int(value)])
    }

    fn pair(kind: RowKind, left: i64, right: i64, value: i32) -> RowData {
        RowData::with_kind(
            kind,
            vec![Int(1), Timestamp(left), BigInt(right), Int(1), Int(value)],
        )
    }

    fn padded(kind: RowKind, time: i64) -> RowData {
        RowData::with_kind(kind, vec![Int(1), Timestamp(time), Null, Null, Null])
    }

    #[test]
    fn out_of_order_versions_resolve_as_of_each_probe_in_arrival_order() -> Result<()> {
        let mut op = join(Inner)?;
        for time in [7, 1, 10, 4, 7] {
            assert!(op.process_left(&probe(Insert, time))?.is_empty());
        }
        for row in [
            version(Insert, 9, 90),
            version(UpdateBefore, 7, 20),
            version(Insert, 2, 20),
            version(UpdateAfter, 7, 70),
        ] {
            assert!(op.process_right(&row)?.is_empty());
        }
        assert_eq!(op.num_buffered_rows(), 8);
        assert_eq!(
            op.advance_watermark(7)?,
            [
                pair(Insert, 7, 7, 70),
                pair(Insert, 4, 2, 20),
                pair(Insert, 7, 7, 70),
            ]
        );
        // One pending probe and both the active and future versions.
        assert_eq!(op.num_buffered_rows(), 3);
        op.process_left(&probe(Delete, 8))?;
        assert_eq!(
            op.advance_watermark(10)?,
            [pair(Insert, 10, 9, 90), pair(Delete, 8, 7, 70)]
        );
        assert_eq!(op.num_buffered_rows(), 1);
        Ok(())
    }

    #[test]
    fn retractions_end_validity_and_do_not_resurrect_predecessors() -> Result<()> {
        let mut op = join(Left)?;
        for row in [
            version(Delete, 8, 7),
            version(Insert, 1, 1),
            version(UpdateAfter, 7, 7),
            version(UpdateBefore, 5, 1),
            version(Insert, 10, 10),
        ] {
            op.process_right(&row)?;
        }
        for time in [0, 4, 5, 6, 7, 8, 9, 10] {
            op.process_left(&probe(Insert, time))?;
        }
        assert_eq!(
            op.advance_watermark(8)?,
            [
                padded(Insert, 0),
                pair(Insert, 4, 1, 1),
                padded(Insert, 5),
                padded(Insert, 6),
                pair(Insert, 7, 7, 7),
                padded(Insert, 8),
            ]
        );
        assert_eq!(op.num_buffered_rows(), 3);
        assert_eq!(
            op.advance_watermark(10)?,
            [padded(Insert, 9), pair(Insert, 10, 10, 10)]
        );
        Ok(())
    }

    #[test]
    fn strict_lateness_and_replacing_the_retained_version_at_the_watermark() -> Result<()> {
        let mut op = join(Left)?;
        op.process_right(&version(Insert, 5, 1))?;
        op.advance_watermark(5)?;
        op.process_left(&probe(Insert, 4))?;
        op.process_left(&probe(UpdateBefore, 5))?;
        op.process_right(&version(Delete, 5, 1))?;
        assert!(op.advance_watermark(4)?.is_empty());
        assert_eq!(op.current_watermark(), 5);
        assert_eq!(op.advance_watermark(6)?, [padded(UpdateBefore, 5)]);
        assert_eq!(op.num_buffered_rows(), 0);
        op.process_right(&version(Insert, 4, 2))?;
        op.process_left(&probe(Insert, 6))?;
        assert_eq!(op.advance_watermark(7)?, [padded(Insert, 6)]);
        Ok(())
    }

    #[test]
    fn residual_tests_only_the_latest_live_version_and_null_keys_never_match() -> Result<()> {
        for kind in [Inner, Left] {
            let plan = spec(kind).with_condition(|left, right| {
                assert_eq!((left.kind, right.kind), (Insert, Insert));
                Ok(right.fields[2] == Int(1))
            });
            let mut op = TemporalRowTimeJoinOperator::new(plan, 1, 0)?;
            op.process_right(&version(Insert, 2, 1))?;
            op.process_right(&version(UpdateAfter, 3, 2))?;
            op.process_right(&RowData::insert(vec![BigInt(1), Null, Int(1)]))?;
            op.process_left(&probe(UpdateAfter, 2))?;
            op.process_left(&probe(Delete, 3))?;
            op.process_left(&RowData::insert(vec![Null, Timestamp(4)]))?;
            let mut expected = vec![pair(UpdateAfter, 2, 2, 1)];
            if kind == Left {
                expected.push(padded(Delete, 3));
                expected.push(RowData::insert(vec![Null, Timestamp(4), Null, Null, Null]));
            }
            assert_eq!(op.advance_watermark(4)?, expected);
            assert_eq!(op.num_buffered_rows(), 1);
        }
        Ok(())
    }

    #[test]
    fn failed_predicate_leaves_probes_history_and_clock_intact() -> Result<()> {
        let fail = AtomicBool::new(true);
        let plan = spec(Inner).with_condition(move |left, _| {
            if left.fields[1] == Timestamp(3) && fail.swap(false, Ordering::Relaxed) {
                return Err(config("predicate failed"));
            }
            Ok(true)
        });
        let mut op = TemporalRowTimeJoinOperator::new(plan, 1, 0)?;
        op.process_right(&version(Insert, 0, 42))?;
        op.advance_watermark(1)?;
        op.process_left(&probe(Insert, 2))?;
        op.process_left(&probe(Insert, 3))?;
        assert!(op.advance_watermark(3).is_err());
        assert_eq!(op.current_watermark(), 1);
        assert_eq!(op.num_buffered_rows(), 3);
        assert_eq!(
            op.advance_watermark(3)?,
            [pair(Insert, 2, 0, 42), pair(Insert, 3, 0, 42)]
        );
        Ok(())
    }

    #[tokio::test]
    async fn runtime_checkpoint_freezes_input_progress_versions_and_probe_kinds() -> Result<()> {
        let id = OperatorID::from_parts(3, 5);
        let build = || -> Result<_> {
            Ok(StreamOperatorTestHarness::new(
                join(Left)?.with_operator_id(id),
            ))
        };
        let mut first = build()?;
        first.open(None)?;
        assert_eq!(first.operator.operator_id(), id);
        let op = &mut first.operator;
        op.process_element2(StreamRecord::new(version(Insert, 1, 10)), &mut first.output)?;
        op.process_watermark1(Watermark(9), &mut first.output)?;
        op.process_watermark2(Watermark(2), &mut first.output)?;
        op.process_element1(StreamRecord::new(probe(Delete, 8)), &mut first.output)?;
        op.process_left(&probe(UpdateBefore, 4))?;
        op.process_right(&version(UpdateBefore, 7, 10))?;
        op.process_right(&version(UpdateAfter, 9, 90))?;
        let frozen = first.snapshot(CheckpointBarrier {
            id: 11,
            timestamp: 123,
            options: BarrierOptions::Aligned,
        })?;
        first.operator.process_right(&version(Insert, 7, 70))?;
        first.operator.advance_watermark(i64::MAX)?;

        let mut replay = build()?;
        let snapshot = frozen.await?;
        assert_eq!(snapshot.managed_keyed_state.len(), 1);
        replay.open(Some(snapshot))?;
        assert_eq!(replay.operator.current_watermark(), 2);
        replay.operator.process_left(&probe(UpdateAfter, 9))?;
        replay
            .operator
            .process_watermark_status2(WatermarkStatus::Idle, &mut replay.output)?;
        assert_eq!(
            replay.output,
            [
                StreamElement::Record(StreamRecord::with_timestamp(padded(Delete, 8), 8)),
                StreamElement::Record(StreamRecord::with_timestamp(
                    pair(UpdateBefore, 4, 1, 10),
                    4
                )),
                StreamElement::Record(StreamRecord::with_timestamp(pair(UpdateAfter, 9, 9, 90), 9)),
                StreamElement::Watermark(Watermark(9)),
            ]
        );
        assert_eq!(replay.operator.num_buffered_rows(), 1);
        replay.operator.process_left(&probe(Insert, 10))?;
        replay.close()?;
        assert_eq!(
            replay.output[4..],
            [StreamElement::Record(StreamRecord::with_timestamp(
                pair(Insert, 10, 9, 90),
                10
            ))]
        );
        Ok(())
    }

    #[test]
    fn invalid_inputs_and_incompatible_plans_leave_state_intact() -> Result<()> {
        for kind in [Right, Full] {
            assert_eq!(join(kind).err().unwrap().code, ErrorCode::Config);
        }
        for (left, right) in [(2, 0), (1, 3)] {
            assert!(TemporalRowTimeJoinOperator::new(spec(Inner), left, right).is_err());
        }
        let mut op = join(Inner)?;
        assert_eq!(
            op.process_left(&RowData::insert(vec![Int(1), Null]))
                .unwrap_err()
                .code,
            ErrorCode::State
        );
        assert!(op.process_right(&probe(Insert, 1)).is_err());
        op.process_right(&version(Insert, i64::MIN, 9))?;
        op.process_left(&probe(Insert, i64::MAX))?;
        assert_eq!(
            op.restore(join(Left)?.snapshot()?).unwrap_err().code,
            ErrorCode::Checkpoint
        );
        assert_eq!(
            op.advance_watermark(i64::MAX)?,
            [pair(Insert, i64::MAX, i64::MIN, 9)]
        );
        Ok(())
    }
}
