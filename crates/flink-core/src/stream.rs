use crate::{OperatorID, SubtaskIndex};

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Watermark(pub i64);

impl Watermark {
    pub const MAX_WATERMARK: Self = Self(i64::MAX);
    pub const UNINITIALIZED: Self = Self(i64::MIN);
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamRecord<T> {
    pub value: T,
    pub timestamp: Option<i64>,
}

impl<T> StreamRecord<T> {
    pub fn new(value: T) -> Self {
        Self {
            value,
            timestamp: None,
        }
    }
    pub fn with_timestamp(value: T, timestamp: i64) -> Self {
        Self {
            value,
            timestamp: Some(timestamp),
        }
    }
    pub fn replace<U>(self, value: U) -> StreamRecord<U> {
        StreamRecord {
            value,
            timestamp: self.timestamp,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LatencyMarker {
    pub marked_time: i64,
    pub operator_id: OperatorID,
    pub subtask_index: SubtaskIndex,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum WatermarkStatus {
    Idle = -1,
    Active = 0,
}
