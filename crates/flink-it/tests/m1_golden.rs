use flink_core::{
    KeyGroupRange, KeyGroupRangeAssignment, OperatorID, StreamRecord, Watermark, WatermarkStatus,
};
use flink_it::golden::{
    validate_keyed_snapshot, validate_wordcount, wordcount_tokens, KeyedSnapshotEntry,
    WindowResult, WindowStep, WordCountMode, TUMBLING_WINDOW_STEPS, WINDOW_SIZE_MS,
};
use flink_network::{BarrierOptions, CheckpointBarrier, InputChannelInfo};
use flink_state::OperatorSubtaskState;
use flink_streaming_runtime::{
    DefaultKeyedProcessOperator, InternalTimer, InternalTimerService, KeyedProcessFunction,
    OnTimerContext, ProcessContext, StatusWatermarkValve, StreamElement, StreamOperatorTestHarness,
    TimeDomain, TimerService, TimestampedCollector, TumblingEventTimeWindows, WatermarkEvent,
    WindowOperator,
};
use rh_common_error::{ErrorCode, Result};
use std::collections::BTreeSet;

const MAX_PARALLELISM: i32 = 128;
const OPERATOR: OperatorID = OperatorID::from_bytes([1; 16]);
const A: InputChannelInfo = InputChannelInfo {
    gate_index: 0,
    channel_index: 0,
};
const B: InputChannelInfo = InputChannelInfo {
    gate_index: 0,
    channel_index: 1,
};
const BARRIER: CheckpointBarrier = CheckpointBarrier {
    id: 7,
    timestamp: 100,
    options: BarrierOptions::Aligned,
};

fn full_range() -> Result<KeyGroupRange> {
    KeyGroupRange::new(0, MAX_PARALLELISM - 1)
}

struct WordCount;

impl KeyedProcessFunction<String, String> for WordCount {
    type State = u64;
    type Output = (String, u64);

    fn process_element(
        &mut self,
        word: String,
        ctx: &mut ProcessContext<String, u64>,
        out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        assert_eq!(&word, ctx.key);
        let count = ctx.value().copied().unwrap_or(0) + 1;
        ctx.update(count);
        out.collect((word, count))
    }
}

#[test]
fn wordcount_matches_streaming_updates_and_batch_totals() -> Result<()> {
    use WordCountMode::{Batch, Streaming};
    let operator = DefaultKeyedProcessOperator::new(
        OPERATOR,
        MAX_PARALLELISM,
        full_range()?,
        String::clone,
        WordCount,
    )?;
    let mut harness = StreamOperatorTestHarness::new(operator);
    harness.open(None)?;
    let mut keys = BTreeSet::new();
    for word in wordcount_tokens() {
        keys.insert(word.clone());
        harness.process_element(StreamRecord::new(word))?;
    }
    let updates: Vec<_> = harness
        .output
        .iter()
        .map(|element| {
            let StreamElement::Record(record) = element else {
                panic!("unexpected {element:?}")
            };
            assert_eq!(record.timestamp, None);
            (record.value.0.as_str(), record.value.1)
        })
        .collect();
    validate_wordcount(Streaming, updates.iter().copied())?;

    // A bounded reduction has one final value per distinct input key.
    let totals: Vec<_> = keys
        .iter()
        .map(|word| {
            (
                word.as_str(),
                *harness
                    .operator
                    .state_for_key(word)
                    .expect("missing keyed count"),
            )
        })
        .collect();
    validate_wordcount(Batch, totals.iter().copied())?;

    // These mutations leave the final map unchanged. The row checks must catch them.
    assert!(validate_wordcount(Streaming, updates[1..].iter().copied()).is_err());
    assert!(validate_wordcount(Streaming, updates.iter().copied().chain([updates[0]])).is_err());
    assert!(validate_wordcount(Batch, totals.iter().copied().chain([totals[0]])).is_err());
    assert!(validate_wordcount(Batch, totals[1..].iter().copied()).is_err());
    harness.close()
}

#[test]
fn watermarks_follow_active_channels_and_realign_after_idleness() -> Result<()> {
    use WatermarkStatus::{Active, Idle};
    let mark = |time| WatermarkEvent::Watermark(Watermark(time));
    let mut valve = StatusWatermarkValve::new([A, B]);
    assert_eq!(valve.input_watermark(A, Watermark(20))?, None);
    assert_eq!(valve.current_watermark(), Watermark::UNINITIALIZED);
    assert_eq!(valve.input_watermark(B, Watermark(9))?, Some(mark(9)));
    assert_eq!(valve.input_watermark(B, Watermark(8))?, None);
    assert_eq!(valve.input_watermark_status(B, Idle)?, [mark(20)]);
    assert_eq!(valve.input_watermark(B, Watermark(90))?, None);
    assert!(valve.input_watermark_status(B, Active)?.is_empty());
    assert_eq!(valve.input_watermark(A, Watermark(24))?, Some(mark(24)));
    assert_eq!(valve.input_watermark(B, Watermark(23))?, None);
    assert_eq!(valve.input_watermark(B, Watermark(26))?, None);
    assert_eq!(valve.input_watermark(A, Watermark(30))?, Some(mark(26)));
    assert_eq!(valve.end_channel(B)?, [mark(30)]);
    assert_eq!(
        valve.input_watermark_status(A, Idle)?,
        [WatermarkEvent::Status(Idle)]
    );
    assert!(valve.is_idle());
    assert_eq!(
        valve.input_watermark_status(A, Active)?,
        [WatermarkEvent::Status(Active)]
    );
    assert_eq!(valve.current_watermark(), Watermark(30));
    Ok(())
}

#[test]
fn timers_are_unique_and_cancellable_per_key_and_time_domain() -> Result<()> {
    let mut timers = InternalTimerService::new();
    timers.set_current_key(42);
    timers.register_event_time_timer(20)?;
    timers.register_event_time_timer(10)?;
    timers.register_event_time_timer(20)?;
    timers.register_processing_time_timer(10)?;
    timers.set_current_key(-1);
    timers.register_event_time_timer(10)?;
    timers.set_current_key(42);
    timers.delete_event_time_timer(10);
    assert_eq!(timers.num_event_time_timers(), 2);
    assert!(timers.advance_watermark(9).is_empty());
    assert_eq!(
        timers.advance_watermark(10),
        [InternalTimer {
            key: -1,
            timestamp: 10
        }]
    );
    assert_eq!(*timers.current_key()?, -1);
    assert!(timers.advance_watermark(8).is_empty());
    assert_eq!(timers.current_watermark(), 10);
    assert_eq!(
        timers.advance_watermark(30),
        [InternalTimer {
            key: 42,
            timestamp: 20
        }]
    );
    assert!(timers.advance_processing_time(9).is_empty());
    assert_eq!(
        timers.advance_processing_time(10),
        [InternalTimer {
            key: 42,
            timestamp: 10
        }]
    );
    assert!(timers.advance_processing_time(10).is_empty());
    Ok(())
}

type WindowInput = (i32, i32);
type SumWindows = WindowOperator<i32, WindowInput, Vec<WindowInput>, WindowResult>;

fn sum_windows() -> Result<SumWindows> {
    WindowOperator::new(
        OPERATOR,
        MAX_PARALLELISM,
        full_range()?,
        TumblingEventTimeWindows::of(WINDOW_SIZE_MS)?,
        |&(key, _)| key,
        |&key: &i32, window, values: &[WindowInput]| {
            Ok(WindowResult {
                key,
                window,
                sum: values.iter().map(|(_, value)| value).sum(),
            })
        },
    )
}

#[tokio::test]
async fn keyed_tumbling_windows_match_each_step_with_and_without_restore() -> Result<()> {
    for restore in [false, true] {
        let mut harness = StreamOperatorTestHarness::new(sum_windows()?);
        harness.open(None)?;
        for &step in TUMBLING_WINDOW_STEPS {
            let dropped = harness.operator.num_late_records_dropped();
            match step {
                WindowStep::Event {
                    key,
                    timestamp,
                    value,
                    ..
                } => {
                    harness
                        .process_element(StreamRecord::with_timestamp((key, value), timestamp))?;
                }
                WindowStep::Watermark(time, _) => harness.process_watermark(Watermark(time))?,
            }
            step.validate(
                &harness.output,
                harness.operator.num_late_records_dropped() - dropped,
            )?;
            harness.output.clear();

            if restore && matches!(step, WindowStep::Watermark(8, _)) {
                let snapshot = harness.snapshot(BARRIER)?.await?;
                harness.close()?;
                harness = StreamOperatorTestHarness::new(sum_windows()?);
                harness.open(Some(snapshot))?;
                assert_eq!(harness.operator.num_windows(), 3);
                assert_eq!(harness.operator.num_event_time_timers(), 3);
            }
        }
        assert_eq!(harness.operator.num_windows(), 0);
        assert_eq!(harness.operator.num_event_time_timers(), 0);
        harness.close()?;
    }
    Ok(())
}

struct TimedTotals;

impl KeyedProcessFunction<i32, (i32, i64)> for TimedTotals {
    type State = i64;
    type Output = (TimeDomain, i32, i64, i64);

    fn process_element(
        &mut self,
        (_, delta): (i32, i64),
        ctx: &mut ProcessContext<i32, i64>,
        _: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        let timestamp = ctx.timestamp.expect("timestamped input");
        ctx.update(ctx.value().copied().unwrap_or(0) + delta);
        ctx.timer_service
            .register_event_time_timer(timestamp + 10)?;
        ctx.timer_service
            .register_processing_time_timer(timestamp + 20)
    }

    fn on_timer(
        &mut self,
        time: i64,
        ctx: &mut OnTimerContext<i32, i64>,
        out: &mut TimestampedCollector<Self::Output>,
    ) -> Result<()> {
        let total = *ctx.value().expect("timer lost its keyed state");
        out.collect((ctx.time_domain, *ctx.key, time, total))?;
        if ctx.time_domain == TimeDomain::ProcessingTime {
            ctx.clear();
        }
        Ok(())
    }
}

// Key groups from the Flink 2.0 Java vectors in flink-core, max parallelism 128.
const SNAPSHOT: &[KeyedSnapshotEntry<'_>] = &[
    KeyedSnapshotEntry {
        key: 42,
        key_group: 29,
        value: Some(5),
        event_timers: &[15],
        processing_timers: &[25],
    },
    KeyedSnapshotEntry {
        key: -1,
        key_group: 80,
        value: Some(11),
        event_timers: &[20],
        processing_timers: &[30],
    },
    KeyedSnapshotEntry {
        key: 1,
        key_group: 86,
        value: Some(7),
        event_timers: &[25],
        processing_timers: &[35],
    },
    // This key first appears after the checkpoint.
    KeyedSnapshotEntry {
        key: 0,
        key_group: 94,
        value: None,
        event_timers: &[],
        processing_timers: &[],
    },
];

type TotalsOperator = DefaultKeyedProcessOperator<i32, (i32, i64), TimedTotals>;

fn totals_operator(max: i32, range: KeyGroupRange) -> Result<TotalsOperator> {
    DefaultKeyedProcessOperator::new(OPERATOR, max, range, |&(key, _)| key, TimedTotals)
}

async fn frozen_snapshot() -> Result<OperatorSubtaskState> {
    let mut harness =
        StreamOperatorTestHarness::new(totals_operator(MAX_PARALLELISM, full_range()?)?);
    harness.open(None)?;
    for (key, delta, time) in [(1, 7, 15), (42, 2, 5), (-1, 11, 10), (42, 3, 5)] {
        harness.process_element(StreamRecord::with_timestamp((key, delta), time))?;
    }
    validate_keyed_snapshot(&harness.operator, full_range()?, SNAPSHOT)?;
    let pending = harness.snapshot(BARRIER)?;
    // Exercise the synchronous snapshot boundary before polling the write future.
    // Reuse key 42's timers so only the processing-time timer at 25 clears its state.
    harness.process_element(StreamRecord::with_timestamp((42, 100), 5))?;
    harness.process_element(StreamRecord::with_timestamp((0, 100), 17))?;
    assert_eq!(harness.operator.state_for_key(&42), Some(&105));
    assert_eq!(harness.operator.state_for_key(&0), Some(&100));
    harness.process_watermark(Watermark::MAX_WATERMARK)?;
    harness.set_processing_time(40)?;
    assert_eq!(harness.operator.state_for_key(&42), None);
    let snapshot = pending.await?;
    harness.close()?;
    Ok(snapshot)
}

#[tokio::test]
async fn restored_timers_fire_once_in_their_own_domain_with_checkpointed_values() -> Result<()> {
    use StreamElement::Record;
    use TimeDomain::{EventTime, ProcessingTime};
    let mut harness =
        StreamOperatorTestHarness::new(totals_operator(MAX_PARALLELISM, full_range()?)?);
    harness.open(Some(frozen_snapshot().await?))?;
    validate_keyed_snapshot(&harness.operator, full_range()?, SNAPSHOT)?;
    harness.set_processing_time(24)?;
    assert!(harness.output.is_empty());
    harness.process_watermark(Watermark(14))?;
    assert_eq!(harness.output, [StreamElement::Watermark(Watermark(14))]);
    harness.output.clear();
    harness.process_watermark(Watermark(25))?;
    harness.process_watermark(Watermark(25))?;
    harness.process_watermark(Watermark(20))?;
    harness.set_processing_time(35)?;
    harness.set_processing_time(36)?;
    assert_eq!(
        harness.output,
        [
            Record(StreamRecord::with_timestamp((EventTime, 42, 15, 5), 15)),
            Record(StreamRecord::with_timestamp((EventTime, -1, 20, 11), 20)),
            Record(StreamRecord::with_timestamp((EventTime, 1, 25, 7), 25)),
            StreamElement::Watermark(Watermark(25)),
            Record(StreamRecord::new((ProcessingTime, 42, 25, 5))),
            Record(StreamRecord::new((ProcessingTime, -1, 30, 11))),
            Record(StreamRecord::new((ProcessingTime, 1, 35, 7))),
        ]
    );
    assert_eq!(harness.operator.timers().num_event_time_timers(), 0);
    assert_eq!(harness.operator.timers().num_processing_time_timers(), 0);
    for entry in SNAPSHOT {
        assert_eq!(harness.operator.state_for_key(&entry.key), None);
    }
    harness.close()
}

#[tokio::test]
async fn rescaling_filters_both_timer_domains_and_keyed_values() -> Result<()> {
    let snapshot = frozen_snapshot().await?;
    for index in 0..3 {
        let range = KeyGroupRangeAssignment::compute_key_group_range_for_operator_index(
            MAX_PARALLELISM,
            3,
            index,
        )?;
        let mut harness = StreamOperatorTestHarness::new(totals_operator(MAX_PARALLELISM, range)?);
        harness.open(Some(snapshot.clone()))?;
        validate_keyed_snapshot(&harness.operator, range, SNAPSHOT)?;
        assert_eq!(harness.operator.timers().num_event_time_timers(), 1);
        assert_eq!(harness.operator.timers().num_processing_time_timers(), 1);
        harness.close()?;
    }
    let mut incompatible =
        StreamOperatorTestHarness::new(totals_operator(64, KeyGroupRange::new(0, 63)?)?);
    assert_eq!(
        incompatible.open(Some(snapshot)).unwrap_err().code(),
        ErrorCode::State
    );
    Ok(())
}
