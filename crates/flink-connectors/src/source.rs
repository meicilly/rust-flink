//! Pull-based split assignment and record delivery.

use flink_core::StreamRecord;
use rh_common_error::Result;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Boundedness {
    Bounded,
    ContinuousUnbounded,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputStatus {
    /// Poll again without waiting.
    MoreAvailable,
    /// Wait for more data or another assignment.
    NothingAvailable,
    EndOfInput,
}

pub trait SourceSplit {
    /// The identifier stays stable as the reader advances within the split.
    fn split_id(&self) -> &str;
}

pub trait ReaderOutput<T> {
    fn collect(&mut self, value: T, timestamp: Option<i64>) -> Result<()>;
}

#[derive(Debug)]
pub struct CollectingReaderOutput<T> {
    pub records: Vec<StreamRecord<T>>,
}

impl<T> CollectingReaderOutput<T> {
    pub fn new() -> Self {
        Self {
            records: Vec::new(),
        }
    }
}

impl<T> Default for CollectingReaderOutput<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> ReaderOutput<T> for CollectingReaderOutput<T> {
    fn collect(&mut self, value: T, timestamp: Option<i64>) -> Result<()> {
        self.records.push(StreamRecord { value, timestamp });
        Ok(())
    }
}

/// A synchronous reply to the requesting subtask in place of a callback context.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SplitAssignment<S> {
    Split(S),
    NoMoreSplits,
}

impl<S: SourceSplit> SplitAssignment<S> {
    pub fn assign_to<T>(self, reader: &mut impl SourceReader<T, Split = S>) -> Result<()> {
        match self {
            Self::Split(split) => reader.add_splits(vec![split]),
            Self::NoMoreSplits => reader.notify_no_more_splits(),
        }
    }
}

pub trait SplitEnumerator {
    type Split: SourceSplit;
    type Checkpoint;

    fn start(&mut self) -> Result<()> {
        Ok(())
    }
    fn handle_split_request(&mut self, subtask_id: u32) -> Result<SplitAssignment<Self::Split>>;
    fn add_splits_back(&mut self, splits: Vec<Self::Split>, subtask_id: u32) -> Result<()>;
    fn snapshot_state(&self, checkpoint_id: u64) -> Result<Self::Checkpoint>;
    fn close(&mut self) -> Result<()> {
        Ok(())
    }
}

pub trait SourceReader<T> {
    type Split: SourceSplit;

    fn start(&mut self) -> Result<()> {
        Ok(())
    }
    fn poll_next(&mut self, output: &mut dyn ReaderOutput<T>) -> Result<InputStatus>;
    fn add_splits(&mut self, splits: Vec<Self::Split>) -> Result<()>;
    fn notify_no_more_splits(&mut self) -> Result<()>;
    /// Includes unfinished work at its next unread position, in reading order.
    fn snapshot_state(&self, checkpoint_id: u64) -> Result<Vec<Self::Split>>;
    fn close(&mut self) -> Result<()>;
}

pub trait Source<T> {
    type Split: SourceSplit;
    type EnumCheckpoint;
    type Reader: SourceReader<T, Split = Self::Split>;
    type Enumerator: SplitEnumerator<Split = Self::Split, Checkpoint = Self::EnumCheckpoint>;

    fn boundedness(&self) -> Boundedness;
    fn create_reader(&self) -> Result<Self::Reader>;
    fn create_enumerator(&self) -> Result<Self::Enumerator>;
    fn restore_enumerator(&self, checkpoint: Self::EnumCheckpoint) -> Result<Self::Enumerator>;
}
