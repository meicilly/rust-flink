//! Drive bounded Source V2 readers and observe event time at their output.

use crate::TestResult;
use flink_connectors::{
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SplitAssignment, SplitEnumerator,
};
use flink_core::{StreamRecord, Watermark};
use rh_common_error::Result;

pub struct BoundedOutput<T> {
    pub records: Vec<StreamRecord<T>>,
    /// Number of records delivered before each watermark.
    pub watermarks: Vec<(usize, Watermark)>,
}

impl<T> BoundedOutput<T> {
    fn advance(&mut self, watermark: Watermark) {
        let previous = self
            .watermarks
            .last()
            .map_or(Watermark::UNINITIALIZED, |w| w.1);
        if watermark > previous {
            self.watermarks.push((self.records.len(), watermark));
        }
    }
}

// ReaderOutput exposes timestamps only. Apply a monotone high-water mark
// to the single reader's stream, including out-of-order deliveries.
impl<T> ReaderOutput<T> for BoundedOutput<T> {
    fn collect(&mut self, value: T, timestamp: Option<i64>) -> Result<()> {
        self.records.push(StreamRecord { value, timestamp });
        if let Some(time) = timestamp {
            self.advance(Watermark(time));
        }
        Ok(())
    }
}

pub fn read_bounded<T>(source: &impl Source<T>) -> TestResult<BoundedOutput<T>> {
    assert_eq!(source.boundedness(), Boundedness::Bounded);
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    let mut output = BoundedOutput {
        records: Vec::new(),
        watermarks: Vec::new(),
    };
    enumerator.start()?;
    reader.start()?;
    let mut exhausted = false;
    loop {
        match reader.poll_next(&mut output)? {
            InputStatus::NothingAvailable => {
                assert!(!exhausted, "bounded reader stalled after the final split");
                let assignment = enumerator.handle_split_request(0)?;
                exhausted = matches!(assignment, SplitAssignment::NoMoreSplits);
                assignment.assign_to(&mut reader)?;
            }
            InputStatus::MoreAvailable => continue,
            InputStatus::EndOfInput => {
                output.advance(Watermark::MAX_WATERMARK);
                break;
            }
        }
    }
    reader.close()?;
    enumerator.close()?;
    Ok(output)
}
