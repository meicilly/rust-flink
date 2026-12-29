use flink_core::{KeyGroupRange, OperatorID, StreamRecord, Watermark, WatermarkStatus};
use flink_network::InputChannelInfo;
use flink_state::{BarrierOptions, CheckpointBarrier};
use flink_streaming_runtime::{
    EventTimeWindows, StatusWatermarkValve, StreamElement, StreamOperatorTestHarness, TimeWindow,
    WatermarkEvent, WindowOperator,
};
use flink_test_utils::ManualClock;
use flink_tests::{
    ClockWatermarkGenerator, LateRecordEnvelope, SideOutputWindowOperator, WindowEmission,
};
use rh_common_error::{ErrorCode, Result};
use std::time::Duration;

type Emission = WindowEmission<(i32, i64, i32), i32>;
type Windows = StreamOperatorTestHarness<SideOutputWindowOperator<i32, i32, (i32, i64, i32)>>;

fn windows(assigner: EventTimeWindows, lateness: i64) -> Result<Windows> {
    let operator = WindowOperator::new(
        OperatorID::from_parts(1, 2),
        16,
        KeyGroupRange::new(0, 15)?,
        assigner,
        |value: &i32| value.rem_euclid(2),
        |key: &i32, window: TimeWindow, values: &[i32]| {
            Ok((*key, window.start, values.iter().sum()))
        },
    )?
    .with_allowed_lateness(lateness)?;
    Ok(StreamOperatorTestHarness::new(
        SideOutputWindowOperator::new(operator, "late")?,
    ))
}

fn main_output(key: i32, start: i64, total: i32) -> StreamElement<Emission> {
    StreamElement::Record(StreamRecord::with_timestamp(
        WindowEmission::Main((key, start, total)),
        start + 9,
    ))
}

fn late(value: i32, timestamp: i64, watermark: i64) -> StreamElement<Emission> {
    StreamElement::Record(StreamRecord::with_timestamp(
        WindowEmission::LateSideOutput(LateRecordEnvelope {
            side_output_tag: "late".into(),
            value,
            event_timestamp: timestamp,
            current_watermark: watermark,
        }),
        timestamp,
    ))
}

#[test]
fn periodic_watermarks_are_monotone_and_idle_transitions_are_edge_triggered() -> Result<()> {
    let clock = ManualClock::new(100);
    let mut generator = ClockWatermarkGenerator::new(clock.clone(), 5, 10, 30)?;
    assert!(generator.on_event(25).is_empty());
    assert!(generator.on_event(17).is_empty());
    clock.advance(Duration::from_millis(9));
    assert!(generator.on_periodic_check().is_empty());
    clock.advance(Duration::from_millis(1));
    assert_eq!(
        generator.on_periodic_check(),
        [WatermarkEvent::Watermark(Watermark(19))]
    );
    clock.advance(Duration::from_millis(20));
    assert_eq!(
        generator.on_periodic_check(),
        [WatermarkEvent::Status(WatermarkStatus::Idle)]
    );
    assert!(generator.is_idle());
    clock.advance(Duration::from_millis(50));
    assert!(generator.on_periodic_check().is_empty());
    assert_eq!(
        generator.on_event(4),
        [WatermarkEvent::Status(WatermarkStatus::Active)]
    );
    assert!(generator.on_periodic_check().is_empty());
    assert_eq!(generator.last_watermark(), Watermark(19));
    assert!(generator.on_event(30).is_empty());
    clock.advance(Duration::from_millis(10));
    assert_eq!(
        generator.on_periodic_check(),
        [WatermarkEvent::Watermark(Watermark(24))]
    );
    Ok(())
}

#[test]
fn idle_input_unblocks_the_minimum_and_must_catch_up_when_active() -> Result<()> {
    let clock = ManualClock::new(0);
    let mut slow = ClockWatermarkGenerator::new(clock.clone(), 0, 5, 10)?;
    let mut fast = ClockWatermarkGenerator::new(clock.clone(), 0, 5, 20)?;
    let a = InputChannelInfo {
        gate_index: 0,
        channel_index: 0,
    };
    let b = InputChannelInfo {
        gate_index: 0,
        channel_index: 1,
    };
    let mut valve = StatusWatermarkValve::new([a, b]);
    let mut feed = |channel, events: Vec<WatermarkEvent>| -> Result<Vec<WatermarkEvent>> {
        let mut output = Vec::new();
        for event in events {
            match event {
                WatermarkEvent::Watermark(w) => output.extend(valve.input_watermark(channel, w)?),
                WatermarkEvent::Status(s) => {
                    output.extend(valve.input_watermark_status(channel, s)?)
                }
            }
        }
        Ok(output)
    };
    let mark = |ms| WatermarkEvent::Watermark(Watermark(ms));
    slow.on_event(5);
    fast.on_event(20);
    clock.advance(Duration::from_millis(5));
    assert!(feed(b, fast.on_periodic_check())?.is_empty());
    assert_eq!(feed(a, slow.on_periodic_check())?, [mark(4)]);
    clock.advance(Duration::from_millis(5));
    assert_eq!(feed(a, slow.on_periodic_check())?, [mark(19)]);
    assert!(feed(a, slow.on_event(8))?.is_empty());
    fast.on_event(30);
    clock.advance(Duration::from_millis(5));
    assert!(feed(a, slow.on_periodic_check())?.is_empty());
    assert_eq!(feed(b, fast.on_periodic_check())?, [mark(29)]);
    slow.on_event(33);
    fast.on_event(40);
    clock.advance(Duration::from_millis(5));
    assert!(feed(a, slow.on_periodic_check())?.is_empty());
    assert_eq!(feed(b, fast.on_periodic_check())?, [mark(32)]);
    assert_eq!(valve.current_watermark(), Watermark(32));
    Ok(())
}

#[test]
fn tumbling_window_refires_until_the_exact_cleanup_watermark() -> Result<()> {
    let mut task = windows(EventTimeWindows::tumbling(10)?, 3)?;
    task.open(None)?;
    task.process_element(StreamRecord::with_timestamp(4, 9))?;
    task.process_element(StreamRecord::with_timestamp(2, 1))?;
    assert_eq!(task.operator.num_event_time_timers(), 2);
    task.process_watermark(Watermark(8))?;
    task.process_watermark(Watermark(9))?;
    task.process_watermark(Watermark(9))?;
    task.process_watermark(Watermark(7))?;
    task.process_watermark(Watermark(11))?;
    task.process_element(StreamRecord::with_timestamp(8, 0))?;
    assert_eq!(task.operator.num_event_time_timers(), 1);
    task.process_watermark(Watermark(12))?;
    task.process_element(StreamRecord::with_timestamp(16, 9))?;
    assert_eq!(
        task.output,
        [
            StreamElement::Watermark(Watermark(8)),
            main_output(0, 0, 6),
            StreamElement::Watermark(Watermark(9)),
            StreamElement::Watermark(Watermark(11)),
            main_output(0, 0, 14),
            StreamElement::Watermark(Watermark(12)),
            late(16, 9, 12),
        ]
    );
    assert_eq!(task.operator.num_late_records_dropped(), 1);
    assert_eq!(task.operator.num_side_output_records(), 1);
    assert_eq!(task.operator.num_windows(), 0);
    assert_eq!(task.operator.num_event_time_timers(), 0);
    task.close()
}

#[test]
fn overlapping_windows_route_a_record_only_when_every_window_has_expired() -> Result<()> {
    let mut task = windows(EventTimeWindows::sliding(10, 5)?, 0)?;
    task.open(None)?;
    task.process_element(StreamRecord::with_timestamp(3, 7))?;
    task.process_watermark(Watermark(9))?;
    task.process_element(StreamRecord::with_timestamp(5, 7))?;
    assert_eq!(task.operator.num_windows(), 1);
    assert_eq!(task.operator.num_side_output_records(), 0);
    task.process_watermark(Watermark(14))?;
    task.process_element(StreamRecord::with_timestamp(7, 7))?;
    assert_eq!(
        task.output,
        [
            main_output(1, 0, 3),
            StreamElement::Watermark(Watermark(9)),
            main_output(1, 5, 8),
            StreamElement::Watermark(Watermark(14)),
            late(7, 7, 14),
        ]
    );
    task.close()
}

#[tokio::test]
async fn restore_preserves_the_watermark_pending_timers_and_late_count() -> Result<()> {
    let assigner = EventTimeWindows::tumbling(10)?;
    let mut task = windows(assigner, 3)?;
    task.open(None)?;
    task.process_element(StreamRecord::with_timestamp(2, 1))?;
    task.process_element(StreamRecord::with_timestamp(3, 10))?;
    task.process_watermark(Watermark(9))?;
    task.process_element(StreamRecord::with_timestamp(1, -1))?;
    assert_eq!(task.output.last(), Some(&late(1, -1, 9)));
    let snapshot = task.snapshot(CheckpointBarrier {
        id: 1,
        timestamp: 20,
        options: BarrierOptions::Aligned,
    })?;
    // None of the mutations after the barrier may leak into the restored state.
    task.process_element(StreamRecord::with_timestamp(101, 11))?;
    task.process_watermark(Watermark::MAX_WATERMARK)?;
    let state = snapshot.await?;
    drop(task);
    let mut restored = windows(assigner, 3)?;
    restored.open(Some(state))?;
    assert_eq!(restored.operator.current_watermark(), 9);
    assert_eq!(restored.operator.num_side_output_records(), 1);
    assert_eq!(restored.operator.num_event_time_timers(), 3);
    restored.process_watermark(Watermark(8))?;
    restored.process_element(StreamRecord::with_timestamp(4, 2))?;
    restored.process_element(StreamRecord::with_timestamp(5, -5))?;
    restored.process_watermark(Watermark::MAX_WATERMARK)?;
    assert_eq!(
        restored.output,
        [
            main_output(0, 0, 6),
            late(5, -5, 9),
            main_output(1, 10, 3),
            StreamElement::Watermark(Watermark::MAX_WATERMARK),
        ]
    );
    assert_eq!(restored.operator.num_side_output_records(), 2);
    assert_eq!(restored.operator.num_windows(), 0);
    assert_eq!(restored.operator.num_event_time_timers(), 0);
    restored.close()
}

#[test]
fn invalid_time_configuration_and_undated_records_are_rejected() -> Result<()> {
    let clock = ManualClock::new(0);
    for (period, idle) in [(0, 10), (10, 0)] {
        assert_eq!(
            ClockWatermarkGenerator::new(clock.clone(), 0, period, idle)
                .unwrap_err()
                .code(),
            ErrorCode::Config
        );
    }
    let assigner = EventTimeWindows::tumbling(10)?;
    assert!(windows(assigner, -1).is_err());
    let mut task = windows(assigner, 0)?;
    task.open(None)?;
    assert_eq!(
        task.process_element(StreamRecord::new(2))
            .unwrap_err()
            .code(),
        ErrorCode::State
    );
    assert_eq!(task.operator.num_windows(), 0);
    assert!(task.output.is_empty());
    task.close()
}
