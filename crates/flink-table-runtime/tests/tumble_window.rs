use flink_core::{StreamRecord, Watermark};
use flink_streaming_runtime::{StreamElement, StreamOperatorTestHarness, TimeWindow};
use flink_table_common::{
    FieldValue::{self as V, *},
    RowData,
    RowKind::{self, *},
};
use flink_table_runtime::{AggregateCall::*, TumbleWindowAggregateOperator};
use rh_common_error::Result;

fn windows() -> Result<TumbleWindowAggregateOperator> {
    TumbleWindowAggregateOperator::new(
        vec![0],
        vec![CountStar, Count(1), Sum(1), Min(1), Max(1)],
        2,
        10,
        0,
    )
}

fn input(kind: RowKind, key: i32, value: V, timestamp: i64) -> RowData {
    RowData::with_kind(kind, vec![Int(key), value, Timestamp(timestamp)])
}

fn singleton(key: i32, v: i32, start: i64) -> RowData {
    RowData::insert(vec![
        Int(key),
        BigInt(1),
        BigInt(1),
        BigInt(v.into()),
        Int(v),
        Int(v),
        Timestamp(start),
        Timestamp(start + 10),
    ])
}

#[test]
fn unordered_input_fires_in_window_then_key_order_and_cleans_up() -> Result<()> {
    let mut op = windows()?;
    for (k, n, t) in [
        (1, 8, 10),
        (2, -2, 9),
        (1, 4, 2),
        (-1, 5, 11),
        (1, 7, 0),
        (1, 1, 9),
    ] {
        op.process(&input(Insert, k, Int(n), t))?;
    }
    assert_eq!(op.num_windows(), 4);
    assert!(op.advance_watermark(8)?.is_empty());
    assert_eq!(
        op.advance_watermark(9)?,
        [
            RowData::insert(vec![
                Int(1),
                BigInt(3),
                BigInt(3),
                BigInt(12),
                Int(1),
                Int(7),
                Timestamp(0),
                Timestamp(10)
            ]),
            singleton(2, -2, 0)
        ]
    );
    assert_eq!(op.num_windows(), 2);
    assert!(op.advance_watermark(9)?.is_empty());
    assert!(op.advance_watermark(3)?.is_empty());
    assert_eq!(op.current_watermark(), 9);
    assert_eq!(
        op.advance_watermark(i64::MAX)?,
        [singleton(-1, 5, 10), singleton(1, 8, 10)]
    );
    assert_eq!(op.num_windows(), 0);
    assert!(op.advance_watermark(i64::MAX)?.is_empty());
    Ok(())
}

#[test]
fn before_epoch_and_offset_use_floor_division() -> Result<()> {
    let mut op = TumbleWindowAggregateOperator::new(vec![0], vec![CountStar], 2, 10, 3)?;
    for (t, start) in [
        (-18, -27),
        (-17, -17),
        (-8, -17),
        (-7, -7),
        (-1, -7),
        (2, -7),
        (3, 3),
    ] {
        assert_eq!(
            op.assign_window(t)?,
            TimeWindow {
                start,
                end: start + 10
            }
        );
        op.process(&input(Insert, 5, Null, t))?;
    }
    let out = op.advance_watermark(2)?;
    let result = |start, count| {
        RowData::insert(vec![
            Int(5),
            BigInt(count),
            Timestamp(start),
            Timestamp(start + 10),
        ])
    };
    assert_eq!(out, [result(-27, 1), result(-17, 2), result(-7, 3)]);
    assert_eq!(op.advance_watermark(12)?, [result(3, 1)]);
    let negative = TumbleWindowAggregateOperator::new(vec![], vec![], 0, 10, -3)?;
    assert_eq!(negative.assign_window(0)?, TimeWindow { start: -3, end: 7 });
    Ok(())
}

#[test]
fn lateness_is_determined_by_window_end_and_progress_survives_recovery() -> Result<()> {
    let mut op = windows()?;
    op.process(&input(Insert, 1, Int(2), 2))?;
    op.process(&input(Insert, 2, Int(8), 12))?;
    assert_eq!(op.advance_watermark(15)?, [singleton(1, 2, 0)]);
    op.process(&input(Insert, 1, Int(99), 9))?;
    assert_eq!(op.num_late_records_dropped(), 1);
    let snapshot = op.snapshot()?;
    op.advance_watermark(29)?;
    let mut restored = windows()?;
    restored.restore(snapshot)?;
    assert_eq!(restored.current_watermark(), 15);
    assert_eq!(restored.num_windows(), 1);
    assert_eq!(restored.num_late_records_dropped(), 1);
    restored.process(&input(Delete, 1, Int(2), 2))?;
    restored.process(&input(UpdateAfter, 2, Int(3), 10))?;
    restored.process(&input(Insert, 3, Null, 19))?;
    assert_eq!(restored.num_late_records_dropped(), 2);
    assert_eq!(
        restored.advance_watermark(19)?,
        [
            RowData::insert(vec![
                Int(2),
                BigInt(2),
                BigInt(2),
                BigInt(11),
                Int(3),
                Int(8),
                Timestamp(10),
                Timestamp(20)
            ]),
            RowData::insert(vec![
                Int(3),
                BigInt(1),
                BigInt(0),
                Null,
                Null,
                Null,
                Timestamp(10),
                Timestamp(20)
            ]),
        ]
    );
    assert_eq!(restored.num_windows(), 0);
    let mut empty = windows()?;
    empty.restore(restored.snapshot()?)?;
    empty.process(&input(Insert, 4, Int(42), 19))?;
    assert_eq!(empty.num_windows(), 0);
    assert_eq!(empty.num_late_records_dropped(), 3);
    Ok(())
}

#[test]
fn retractions_cancel_timers_and_adjust_min_max() -> Result<()> {
    let mut op = windows()?;
    op.process(&input(Delete, 1, Int(4), 2))?;
    assert_eq!(op.num_windows(), 0);
    for (kind, k, n) in [
        (Insert, 1, 4),
        (Insert, 2, 2),
        (UpdateAfter, 1, 8),
        (Delete, 2, 2),
        (UpdateBefore, 1, 4),
        (UpdateAfter, 1, 10),
        (Delete, 1, 10),
    ] {
        op.process(&input(kind, k, Int(n), 2))?;
    }
    assert_eq!(op.num_windows(), 1);
    assert_eq!(op.advance_watermark(9)?, [singleton(1, 8, 0)]);
    Ok(())
}

#[test]
fn reject_invalid_configuration_time_and_incompatible_restore() -> Result<()> {
    for (size, offset) in [(0, 0), (-1, 0), (5, -5), (5, 6)] {
        assert!(TumbleWindowAggregateOperator::new(vec![], vec![], 0, size, offset).is_err());
    }
    let mut op = windows()?;
    for time in [
        Null,
        VarChar("1".into()),
        Timestamp(i64::MAX),
        Timestamp(i64::MIN),
    ] {
        assert!(op
            .process(&RowData::insert(vec![Int(0), Int(2), time]))
            .is_err());
    }
    let mut other = TumbleWindowAggregateOperator::new(vec![0], vec![CountStar], 2, 10, 1)?;
    assert!(op.restore(other.snapshot()?).is_err());
    assert_eq!(op.num_windows(), 0);
    Ok(())
}

#[test]
fn stream_emits_timestamped_results_before_the_watermark() -> Result<()> {
    let mut harness = StreamOperatorTestHarness::new(windows()?);
    harness.open(None)?;
    harness.process_element(StreamRecord::with_timestamp(
        input(Insert, 1, Int(4), 7),
        1000,
    ))?;
    assert!(harness.output.is_empty());
    harness.process_watermark(Watermark(8))?;
    harness.process_watermark(Watermark(9))?;
    harness.process_watermark(Watermark(7))?;
    assert_eq!(
        harness.output,
        [
            StreamElement::Watermark(Watermark(8)),
            StreamElement::Record(StreamRecord::with_timestamp(singleton(1, 4, 0), 9)),
            StreamElement::Watermark(Watermark(9)),
        ]
    );
    harness.close()
}

#[test]
fn firing_clears_managed_frequency_maps_as_well_as_timers() -> Result<()> {
    let mut active = windows()?;
    for t in 0..20 {
        active.process(&input(Insert, 1, Int(t as i32), t))?;
    }
    let mut empty = windows()?;
    active.advance_watermark(19)?;
    empty.advance_watermark(19)?;
    assert_eq!(active.num_windows(), 0);
    let checkpoint_size = |op: &mut TumbleWindowAggregateOperator| -> Result<u64> {
        Ok(op.snapshot()?.managed_keyed_state[0].state_size())
    };
    assert_eq!(checkpoint_size(&mut active)?, checkpoint_size(&mut empty)?);
    Ok(())
}
