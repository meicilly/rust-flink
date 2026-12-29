use flink_datastream::{ExecutionEnvironment, Result, StreamEvent, WatermarkEvent};
use flink_examples::{CountNewsClicks, NewsEvent};

fn main() -> Result<()> {
    let stream = CountNewsClicks::stream(
        &ExecutionEnvironment::new(),
        [
            NewsEvent::click(7, 5_000),
            NewsEvent::publish(7, 0),
            NewsEvent::click(7, 15_000),
            NewsEvent::click(7, 1_000), // late
            NewsEvent::publish(8, 3_610_001),
            NewsEvent::click(8, 3_611_000),
        ],
    );
    for event in stream.collect_events()? {
        match event {
            StreamEvent::Record(row) => {
                println!("news_id={} clicks={}", row.news_id, row.clicks)
            }
            StreamEvent::Watermark(WatermarkEvent::Long(mark)) => {
                println!("Watermark {} ms", mark.value)
            }
            _ => {}
        }
    }
    Ok(())
}
