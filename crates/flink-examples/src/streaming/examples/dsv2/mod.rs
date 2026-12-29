//! Bounded DataStream V2 pipelines.

pub mod eventtime;
pub mod join;
pub mod windowing;
pub mod wordcount;

use flink_datastream::{
    DataStream, ExecutionEnvironment, StreamEvent, WatermarkEvent, WatermarkStrategy,
};

const HOUR_MS: i64 = 3_600_000;

// The local runner consumes explicit watermarks. Use the same strategy as the
// translated source, emitting after each new maximum instead of using wall time.
fn watermarked_source<T: 'static>(
    env: &ExecutionEnvironment,
    records: impl IntoIterator<Item = T>,
    timestamp: impl Fn(&T) -> i64,
    strategy: WatermarkStrategy,
) -> DataStream<T> {
    let mut last = i64::MIN;
    let events = records.into_iter().flat_map(|record| {
        let next = strategy.watermark_for_max_timestamp(timestamp(&record));
        let mark = (next > last).then(|| {
            last = next;
            StreamEvent::watermark(WatermarkEvent::event_time(next))
        });
        std::iter::once(StreamEvent::Record(record)).chain(mark)
    });
    env.from_events(events).with_watermark_strategy(strategy)
}
