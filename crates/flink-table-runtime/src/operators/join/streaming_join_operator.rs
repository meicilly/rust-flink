//! Unbounded changelog join. Each occurrence tracks its own outer padding
//! because a residual predicate can match a subset of a key's rows.

use super::{
    config,
    state::{JoinState, StoredRow},
    JoinSpec, Side,
};
use crate::is_add;
use bytes::Bytes;
use flink_core::{OperatorID, Watermark};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{Output, StreamElement};
use flink_table_common::{RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::ops::RangeInclusive;

const ALL_TIMES: RangeInclusive<i128> = i128::MIN..=i128::MAX;

/// Accepts INSERT/UPDATE_AFTER and DELETE/UPDATE_BEFORE on either input.
/// As in Flink's JoinHelper, inner matches forward the input kind. Outer
/// additions are INSERTs and retractions from a preserved side are DELETEs.
pub struct StreamingJoinOperator {
    pub(crate) id: OperatorID,
    spec: JoinSpec,
    pub(crate) state: JoinState,
}

impl StreamingJoinOperator {
    /// Each optional TTL is a positive number of processing-time milliseconds,
    /// measured independently from the arrival of each copy. The clock starts at 0.
    pub fn new(
        spec: JoinSpec,
        left_ttl_ms: Option<i64>,
        right_ttl_ms: Option<i64>,
    ) -> Result<Self> {
        let ttl = [left_ttl_ms, right_ttl_ms];
        if ttl.iter().flatten().any(|&duration| duration <= 0) {
            return Err(config("join state TTL must be positive"));
        }
        let id = OperatorID::new();
        let state = JoinState::new(
            id,
            &spec,
            ("stream-join-v1", ttl),
            ttl.map(|v| v.map(i128::from)),
        )?;
        Ok(Self { id, spec, state })
    }

    pub(crate) fn reset(&mut self, snapshot: Option<OperatorSubtaskState>) -> Result<()> {
        self.state = self.state.restored(self.id, snapshot, &self.spec)?;
        Ok(())
    }

    pub(super) fn process(&mut self, side: Side, row: &RowData) -> Result<Vec<RowData>> {
        let key = self.spec.key(side, row)?;
        if !is_add(row.kind) {
            let Some((id, record)) = self.state.find(side, &key, row)? else {
                // A retraction may refer to an already evicted occurrence.
                return Ok(Vec::new());
            };
            return self.retract(key, id, record, Some(row.kind));
        }

        let mut input = StoredRow {
            side,
            time: self.current_processing_time(),
            row: RowData::insert(row.fields.clone()),
            matches: 0,
            padded: false,
        };
        let mut matches = self.state.matches(&self.spec, &key, &input, ALL_TIMES)?;
        let join_type = self.spec.join_type;
        let mut out = Vec::new();
        if join_type.preserves(side) {
            input.matches = matches.len() as i64;
            input.padded = matches.is_empty();
            if input.padded {
                out.push(self.spec.pad(side, &input.row, RowKind::Insert));
            }
        }
        // Retract every affected NULL row before emitting any joined rows.
        if join_type.preserves(side.other()) {
            for (_, other) in &mut matches {
                if other.padded {
                    out.push(self.spec.pad(other.side, &other.row, RowKind::Delete));
                    other.padded = false;
                }
                other.matches = other.matches.checked_add(1).ok_or_else(count_error)?;
            }
        }
        let kind = if join_type.is_outer() {
            RowKind::Insert
        } else {
            row.kind
        };
        for (_, other) in &matches {
            out.push(side.join(&input.row, &other.row, kind));
        }
        if !join_type.preserves(side.other()) {
            matches.clear();
        }
        self.state.insert(key, input, matches)?;
        Ok(out)
    }

    // None is TTL cleanup. It must remove live associations silently, without
    // inventing a new padded row that a later match would have to retract.
    fn retract(
        &mut self,
        key: Bytes,
        id: u64,
        input: StoredRow,
        kind: Option<RowKind>,
    ) -> Result<Vec<RowData>> {
        let side = input.side;
        let join_type = self.spec.join_type;
        let mut out = Vec::new();
        let mut matches = if input.padded || (kind.is_none() && !join_type.preserves(side.other()))
        {
            Vec::new()
        } else {
            self.state.matches(&self.spec, &key, &input, ALL_TIMES)?
        };
        if let Some(kind) = kind {
            if input.padded {
                out.push(self.spec.pad(side, &input.row, RowKind::Delete));
            }
            let kind = if join_type.preserves(side) {
                RowKind::Delete
            } else {
                kind
            };
            for (_, other) in &matches {
                out.push(side.join(&input.row, &other.row, kind));
            }
        }
        if join_type.preserves(side.other()) {
            for (_, other) in &mut matches {
                if other.matches == 0 {
                    return Err(count_error());
                }
                other.matches -= 1;
                if other.matches == 0 && kind.is_some() {
                    out.push(self.spec.pad(other.side, &other.row, RowKind::Insert));
                    other.padded = true;
                }
            }
            self.state.update(matches)?;
        }
        self.state.remove(key, id, &input)?;
        Ok(out)
    }

    pub fn current_processing_time(&self) -> i64 {
        self.state.progress.processing_time
    }

    /// Expire all occurrences whose TTL has elapsed. As with Flink state TTL,
    /// eviction is silent and never emits downstream changelog messages.
    pub fn on_processing_time(&mut self, timestamp: i64) -> Result<()> {
        if timestamp <= self.current_processing_time() {
            return Ok(());
        }
        while let Some((_, id, record)) = self.state.due(i128::from(timestamp))? {
            let key = self.spec.key(record.side, &record.row)?;
            self.retract(key, id, record, None)?;
        }
        self.state.progress.processing_time = timestamp;
        Ok(())
    }

    pub(crate) fn process_timer(&mut self, time: i64, _: &mut dyn Output<RowData>) -> Result<()> {
        self.on_processing_time(time)
    }

    pub(super) fn emit_watermark(
        &mut self,
        mark: Watermark,
        output: &mut dyn Output<RowData>,
    ) -> Result<()> {
        output.emit(StreamElement::Watermark(mark))
    }
}

fn count_error() -> RhError {
    RhError::new(
        ErrorCode::State,
        "join association count underflow or overflow",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlinkJoinType::{self, *};
    use flink_core::StreamRecord;
    use flink_state::{BarrierOptions, CheckpointBarrier};
    use flink_streaming_runtime::{StreamOperatorTestHarness, TwoInputStreamOperator};
    use flink_table_common::{FieldValue::*, RowKind::*};

    fn spec(kind: FlinkJoinType) -> JoinSpec {
        JoinSpec::new(kind, vec![0], vec![0], 2, 2)
    }

    fn join(kind: FlinkJoinType) -> Result<StreamingJoinOperator> {
        StreamingJoinOperator::new(spec(kind), None, None)
    }

    fn row(kind: RowKind, value: i32) -> RowData {
        RowData::with_kind(kind, vec![Int(1), Int(value)])
    }

    fn pair(kind: RowKind, left: i32, right: i32) -> RowData {
        RowData::with_kind(kind, vec![Int(1), Int(left), Int(1), Int(right)])
    }

    fn left(kind: RowKind, value: i32) -> RowData {
        RowData::with_kind(kind, vec![Int(1), Int(value), Null, Null])
    }

    fn right(kind: RowKind, value: i32) -> RowData {
        RowData::with_kind(kind, vec![Null, Null, Int(1), Int(value)])
    }

    #[test]
    fn inner_forwards_all_kinds_and_retracts_one_copy_at_a_time() -> Result<()> {
        let mut op = join(Inner)?;
        for _ in 0..2 {
            assert!(op.process_right(&row(Insert, 4))?.is_empty());
        }
        assert_eq!(
            op.process_left(&row(Insert, 2))?,
            vec![pair(Insert, 2, 4); 2]
        );
        assert_eq!(
            op.process_left(&row(UpdateBefore, 2))?,
            vec![pair(UpdateBefore, 2, 4); 2]
        );
        assert_eq!(
            op.process_left(&row(UpdateAfter, 3))?,
            vec![pair(UpdateAfter, 3, 4); 2]
        );
        assert!(op.process_right(&row(Delete, 8))?.is_empty());
        assert_eq!(
            op.process_right(&row(UpdateBefore, 4))?,
            [pair(UpdateBefore, 3, 4)]
        );
        assert_eq!(
            op.process_right(&row(UpdateAfter, 5))?,
            [pair(UpdateAfter, 3, 5)]
        );
        assert_eq!(op.process_right(&row(Delete, 4))?, [pair(Delete, 3, 4)]);
        assert_eq!(op.process_left(&row(Delete, 3))?, [pair(Delete, 3, 5)]);
        assert_eq!(op.num_buffered_rows(), 1);
        Ok(())
    }

    #[test]
    fn left_only_pads_on_first_and_last_match_transitions() -> Result<()> {
        let mut op = join(Left)?;
        assert_eq!(op.process_left(&row(UpdateAfter, 2))?, [left(Insert, 2)]);
        assert_eq!(
            op.process_right(&row(UpdateAfter, 3))?,
            [left(Delete, 2), pair(Insert, 2, 3)]
        );
        assert_eq!(op.process_right(&row(Insert, 4))?, [pair(Insert, 2, 4)]);
        assert_eq!(
            op.process_right(&row(UpdateBefore, 3))?,
            [pair(UpdateBefore, 2, 3)]
        );
        assert_eq!(
            op.process_right(&row(Delete, 4))?,
            [pair(Delete, 2, 4), left(Insert, 2)]
        );
        assert_eq!(op.process_left(&row(UpdateBefore, 2))?, [left(Delete, 2)]);
        assert!(op.process_right(&row(Insert, 5))?.is_empty());
        Ok(())
    }

    #[test]
    fn right_outer_residual_is_per_row_and_always_in_left_right_order() -> Result<()> {
        let spec = JoinSpec::new(Right, vec![1, 0], vec![0, 2], 3, 4).with_condition(|l, r| {
            assert_eq!((l.kind, r.kind), (Insert, Insert));
            Ok(l.fields[2].as_i64() < r.fields[1].as_i64())
        });
        let mut op = StreamingJoinOperator::new(spec, None, None)?;
        let r = |n| RowData::insert(vec![Int(1), Int(n), Int(2), Boolean(true)]);
        let l = |kind| RowData::with_kind(kind, vec![Int(2), Int(1), Int(5)]);
        let pad = |kind, n| {
            RowData::with_kind(
                kind,
                vec![Null, Null, Null, Int(1), Int(n), Int(2), Boolean(true)],
            )
        };
        let joined = |kind| {
            RowData::with_kind(
                kind,
                vec![
                    Int(2),
                    Int(1),
                    Int(5),
                    Int(1),
                    Int(8),
                    Int(2),
                    Boolean(true),
                ],
            )
        };
        assert_eq!(op.process_right(&r(3))?, [pad(Insert, 3)]);
        assert_eq!(op.process_right(&r(8))?, [pad(Insert, 8)]);
        assert_eq!(
            op.process_left(&l(UpdateAfter))?,
            [pad(Delete, 8), joined(Insert)]
        );
        assert_eq!(
            op.process_left(&l(UpdateBefore))?,
            [joined(UpdateBefore), pad(Insert, 8)]
        );
        let mut delete = r(3);
        delete.kind = Delete;
        assert_eq!(op.process_right(&delete)?, [pad(Delete, 3)]);
        Ok(())
    }

    #[test]
    fn full_outer_duplicate_counts_and_padding_survive_restore() -> Result<()> {
        let mut op = join(Full)?;
        for _ in 0..2 {
            assert_eq!(op.process_left(&row(Insert, 2))?, [left(Insert, 2)]);
        }
        assert_eq!(
            op.process_right(&row(Insert, 9))?,
            [
                left(Delete, 2),
                left(Delete, 2),
                pair(Insert, 2, 9),
                pair(Insert, 2, 9)
            ]
        );
        assert_eq!(
            op.process_right(&row(UpdateAfter, 9))?,
            vec![pair(Insert, 2, 9); 2]
        );
        let snapshot = op.snapshot()?;
        assert_eq!(snapshot.managed_keyed_state.len(), 1);
        let mut restored = join(Full)?;
        restored.restore(snapshot)?;
        assert_eq!(
            restored.process_left(&row(UpdateBefore, 2))?,
            vec![pair(Delete, 2, 9); 2]
        );
        assert_eq!(
            restored.process_left(&row(Delete, 2))?,
            [
                pair(Delete, 2, 9),
                pair(Delete, 2, 9),
                right(Insert, 9),
                right(Insert, 9)
            ]
        );
        assert_eq!(restored.process_right(&row(Delete, 9))?, [right(Delete, 9)]);
        assert_eq!(
            restored.process_left(&row(Insert, 5))?,
            [right(Delete, 9), pair(Insert, 5, 9)]
        );
        assert_eq!(
            restored.process_right(&row(UpdateBefore, 9))?,
            [pair(Delete, 5, 9), left(Insert, 5)]
        );
        Ok(())
    }

    #[test]
    fn null_keys_never_match_and_global_join_accepts_empty_projections() -> Result<()> {
        let mut op = join(Full)?;
        let null = RowData::insert(vec![Null, Int(2)]);
        assert_eq!(
            op.process_left(&null)?,
            [RowData::insert(vec![Null, Int(2), Null, Null])]
        );
        assert_eq!(
            op.process_right(&null)?,
            [RowData::insert(vec![Null, Null, Null, Int(2)])]
        );
        let mut global =
            StreamingJoinOperator::new(JoinSpec::new(Inner, vec![], vec![], 2, 2), None, None)?;
        global.process_left(&null)?;
        assert_eq!(
            global.process_right(&row(Insert, 4))?,
            [RowData::insert(vec![Null, Int(2), Int(1), Int(4)])]
        );
        Ok(())
    }

    #[test]
    fn predicate_failure_does_not_change_any_associations() -> Result<()> {
        let spec = spec(Full).with_condition(|l, r| {
            if l.fields[1] == Int(2) && r.fields[1] == Int(8) {
                return Err(config("predicate failed"));
            }
            Ok(true)
        });
        let mut op = StreamingJoinOperator::new(spec, None, None)?;
        op.process_left(&row(Insert, 1))?;
        op.process_left(&row(Insert, 2))?;
        assert!(op.process_right(&row(Insert, 8)).is_err());
        assert_eq!(op.num_buffered_rows(), 2);
        assert_eq!(
            op.process_right(&row(Insert, 9))?,
            [
                left(Delete, 1),
                left(Delete, 2),
                pair(Insert, 1, 9),
                pair(Insert, 2, 9)
            ]
        );
        Ok(())
    }

    #[test]
    fn ttl_is_per_copy_and_restores_original_deadlines_and_clock() -> Result<()> {
        let build = || StreamingJoinOperator::new(spec(Full), Some(10), Some(20));
        let mut op = build()?;
        op.on_processing_time(5)?;
        op.process_left(&row(Insert, 2))?;
        op.on_processing_time(8)?;
        op.process_left(&row(Insert, 2))?;
        op.process_right(&row(Insert, 3))?;
        let checkpoint = op.snapshot()?;
        op.on_processing_time(30)?;
        assert_eq!(op.num_buffered_rows(), 0);
        let mut restored = build()?;
        restored.restore(checkpoint)?;
        assert_eq!(restored.current_processing_time(), 8);
        restored.on_processing_time(14)?;
        assert_eq!(restored.num_buffered_rows(), 3);
        restored.on_processing_time(15)?;
        assert_eq!(restored.num_buffered_rows(), 2);
        restored.on_processing_time(18)?;
        assert_eq!(restored.num_buffered_rows(), 1);
        assert!(restored.process_left(&row(Delete, 2))?.is_empty());
        // TTL emitted no padding, so the next match has none to retract.
        assert_eq!(
            restored.process_left(&row(Insert, 6))?,
            [pair(Insert, 6, 3)]
        );
        assert_eq!(
            restored.process_left(&row(Delete, 6))?,
            [pair(Delete, 6, 3), right(Insert, 3)]
        );
        restored.on_processing_time(28)?;
        assert_eq!(restored.num_buffered_rows(), 0);
        Ok(())
    }

    #[tokio::test]
    async fn runtime_barrier_freezes_state_before_later_input_and_timers() -> Result<()> {
        let build = || -> Result<_> {
            Ok(StreamOperatorTestHarness::new(StreamingJoinOperator::new(
                spec(Inner),
                None,
                Some(5),
            )?))
        };
        let mut first = build()?;
        first.open(None)?;
        first.set_processing_time(6)?;
        first
            .operator
            .process_element2(StreamRecord::new(row(Insert, 7)), &mut first.output)?;
        let frozen = first.snapshot(CheckpointBarrier {
            id: 7,
            timestamp: 6,
            options: BarrierOptions::Aligned,
        })?;
        first.set_processing_time(11)?;
        assert_eq!(first.operator.num_buffered_rows(), 0);
        let mut replay = build()?;
        replay.open(Some(frozen.await?))?;
        replay.operator.process_element1(
            StreamRecord::with_timestamp(row(Insert, 4), 91),
            &mut replay.output,
        )?;
        assert_eq!(
            replay.output,
            [StreamElement::Record(StreamRecord::with_timestamp(
                pair(Insert, 4, 7),
                91
            ))]
        );
        replay.set_processing_time(11)?;
        assert_eq!(replay.operator.num_buffered_rows(), 1);
        Ok(())
    }

    #[test]
    fn invalid_plans_rows_and_incompatible_checkpoints_are_rejected() -> Result<()> {
        assert!(StreamingJoinOperator::new(spec(Left), Some(-1), None).is_err());
        for bad in [
            JoinSpec::new(Inner, vec![0], vec![], 2, 1),
            JoinSpec::new(Inner, vec![2], vec![0], 2, 1),
        ] {
            assert!(StreamingJoinOperator::new(bad, None, None).is_err());
        }
        let mut op = join(Left)?;
        assert!(op.process_left(&RowData::insert(vec![Int(1)])).is_err());
        op.process_left(&row(Insert, 2))?;
        assert_eq!(
            op.restore(join(Right)?.snapshot()?).unwrap_err().code,
            ErrorCode::Checkpoint
        );
        assert_eq!(
            op.process_right(&row(Insert, 9))?,
            [left(Delete, 2), pair(Insert, 2, 9)]
        );
        Ok(())
    }
}
