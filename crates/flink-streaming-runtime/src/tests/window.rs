use super::{barrier, record, watermark};
use crate::{
    EventTimeWindows, SlidingEventTimeWindows, StreamOperatorTestHarness, TimeWindow,
    TumblingEventTimeWindows, WindowOperator,
};
use flink_core::{KeyGroupRange, OperatorID, StreamRecord, Watermark};
use rh_common_error::{ErrorCode, Result};
use std::sync::Arc;

#[test]
fn tumbling_windows_refire_late_updates_until_cleanup_then_drop_them() -> Result<()> {
    let operator = WindowOperator::new(
        OperatorID::new(),
        16,
        KeyGroupRange::new(0, 15)?,
        TumblingEventTimeWindows::of(10)?,
        |row: &(i32, i32)| row.0,
        |key: &i32, window: TimeWindow, rows: &[(i32, i32)]| {
            Ok((*key, window.start, rows.iter().map(|r| r.1).sum::<i32>()))
        },
    )?
    .with_allowed_lateness(3)?;
    let mut h = StreamOperatorTestHarness::new(operator);
    h.open(None)?;
    assert_eq!(
        h.process_element(StreamRecord::new((1, 99)))
            .unwrap_err()
            .code,
        ErrorCode::State
    );
    for (key, value, time) in [(1, 2, 0), (1, 3, 9), (2, 7, 5), (1, 11, 10)] {
        h.process_element(StreamRecord::with_timestamp((key, value), time))?;
    }
    assert_eq!(h.operator.num_windows(), 3);
    assert_eq!(h.operator.num_event_time_timers(), 6);
    h.process_watermark(Watermark(8))?;
    assert_eq!(h.output, [watermark(8)]);
    h.process_watermark(Watermark(9))?;
    h.process_watermark(Watermark(9))?;
    h.process_watermark(Watermark(6))?;
    assert_eq!(
        h.output,
        [
            watermark(8),
            record((1, 0, 5), 9),
            record((2, 0, 7), 9),
            watermark(9),
        ]
    );
    assert_eq!(h.operator.num_event_time_timers(), 4);
    h.output.clear();
    h.process_watermark(Watermark(11))?;
    h.process_element(StreamRecord::with_timestamp((1, 4), 5))?;
    assert_eq!(h.output, [watermark(11), record((1, 0, 9), 9)]);
    assert_eq!(h.operator.num_windows(), 3);
    h.process_watermark(Watermark(12))?;
    assert_eq!(h.operator.num_windows(), 1);
    assert_eq!(h.operator.num_event_time_timers(), 2);
    h.process_element(StreamRecord::with_timestamp((1, 50), 8))?;
    assert_eq!(h.operator.num_late_records_dropped(), 1);
    h.process_watermark(Watermark(22))?;
    assert_eq!(
        h.output,
        [
            watermark(11),
            record((1, 0, 9), 9),
            watermark(12),
            record((1, 10, 11), 19),
            watermark(22),
        ]
    );
    assert_eq!(h.operator.num_windows(), 0);
    assert_eq!(h.operator.num_event_time_timers(), 0);
    h.close()
}

#[tokio::test]
async fn sliding_windows_restore_overlapping_sums_without_reviving_expired_windows() -> Result<()> {
    let id = OperatorID::new();
    let build = || -> Result<_> {
        let op = WindowOperator::reduce(
            id,
            16,
            KeyGroupRange::new(0, 15)?,
            SlidingEventTimeWindows::of(10, 5)?,
            |_: &i32| 1_i32,
            Arc::new(|a, b| Ok(a + b)),
        )?;
        Ok(StreamOperatorTestHarness::new(op))
    };
    let mut h = build()?;
    h.open(None)?;
    for (value, time) in [(1, 2), (2, 5), (3, 8), (4, 10)] {
        h.process_element(StreamRecord::with_timestamp(value, time))?;
    }
    assert_eq!(h.operator.num_windows(), 4);
    // With zero lateness the firing and cleanup timers coincide.
    assert_eq!(h.operator.num_event_time_timers(), 4);
    h.process_watermark(Watermark(4))?;
    assert_eq!(h.output, [record(1, 4), watermark(4)]);
    // Timestamp 4 also belongs to [0, 10), which is still open.
    h.process_element(StreamRecord::with_timestamp(5, 4))?;
    assert_eq!(h.operator.num_late_records_dropped(), 0);
    h.process_element(StreamRecord::with_timestamp(100, -1))?;
    assert_eq!(h.operator.num_late_records_dropped(), 1);
    assert_eq!(h.operator.num_windows(), 3);
    let image = h.snapshot(barrier(8))?.await?;
    h.close()?;

    let mut restored = build()?;
    restored.open(Some(image))?;
    assert_eq!(restored.operator.num_windows(), 3);
    assert_eq!(restored.operator.num_event_time_timers(), 3);
    restored.process_watermark(Watermark(9))?;
    assert_eq!(restored.operator.num_windows(), 2);
    restored.process_watermark(Watermark(19))?;
    assert_eq!(
        restored.output,
        [
            record(11, 9),
            watermark(9),
            record(9, 14),
            record(4, 19),
            watermark(19),
        ]
    );
    assert_eq!(restored.operator.num_windows(), 0);
    assert_eq!(restored.operator.num_event_time_timers(), 0);
    restored.close()
}

#[test]
fn assignment_handles_negative_timestamps_offsets_and_invalid_boundaries() -> Result<()> {
    let windows = EventTimeWindows::sliding(10, 5)?.with_offset(2)?;
    assert_eq!(
        windows.assign_windows(-3)?,
        [
            TimeWindow { start: -3, end: 7 },
            TimeWindow { start: -8, end: 2 },
        ]
    );
    assert_eq!(
        windows.assign_windows(2)?,
        [
            TimeWindow { start: 2, end: 12 },
            TimeWindow { start: -3, end: 7 },
        ]
    );
    assert!(EventTimeWindows::tumbling(0).is_err());
    assert!(EventTimeWindows::sliding(10, -1).is_err());
    assert!(windows.with_offset(-5).is_err());
    assert!(windows.assign_windows(i64::MIN).is_err());
    assert!(windows.assign_windows(i64::MAX).is_err());
    Ok(())
}
