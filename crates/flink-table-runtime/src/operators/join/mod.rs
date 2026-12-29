//! Two-input table joins. Keys use SQL equality (a NULL key never matches).
//! All results contain the left fields followed by the right fields.

pub mod async_lookup_join_runner;
pub mod interval_join_operator;
mod state;
pub mod streaming_join_operator;
pub mod temporal_row_time_join_operator;

pub use async_lookup_join_runner::{
    AsyncLookupFunction, AsyncLookupJoinConfig, AsyncLookupJoinRunner, AsyncOutputMode,
    LookupBackoff, LookupCacheConfig, LookupCacheMetrics, LookupRetryPolicy,
};
pub use interval_join_operator::{IntervalJoinOperator, IntervalTimeMode};
pub use streaming_join_operator::StreamingJoinOperator;
pub use temporal_row_time_join_operator::TemporalRowTimeJoinOperator;

use crate::{column, encode_key};
use bytes::Bytes;
use flink_core::{LatencyMarker, StreamRecord, Watermark, WatermarkStatus};
use flink_streaming_runtime::{Output, StreamElement, TwoInputStreamOperator, WatermarkEvent};
use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use std::borrow::Cow;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub enum FlinkJoinType {
    Inner,
    Left,
    Right,
    Full,
}

impl FlinkJoinType {
    pub fn is_outer(self) -> bool {
        self != Self::Inner
    }

    pub fn is_left_outer(self) -> bool {
        matches!(self, Self::Left | Self::Full)
    }

    pub fn is_right_outer(self) -> bool {
        matches!(self, Self::Right | Self::Full)
    }

    fn preserves(self, side: Side) -> bool {
        match side {
            Side::Left => self.is_left_outer(),
            Side::Right => self.is_right_outer(),
        }
    }
}

/// A deterministic residual predicate. Arguments are always (left, right)
/// with RowKind erased, including when processing a retraction.
pub type JoinCondition = Box<dyn Fn(&RowData, &RowData) -> Result<bool> + Send + Sync>;

// Probe joins preserve changelog kinds on output but evaluate predicates on values.
fn matches_condition(
    condition: &Option<JoinCondition>,
    left: &RowData,
    right: &RowData,
) -> Result<bool> {
    fn values(row: &RowData) -> Cow<'_, RowData> {
        if row.kind == RowKind::Insert {
            Cow::Borrowed(row)
        } else {
            Cow::Owned(RowData::insert(row.fields.clone()))
        }
    }
    match condition {
        Some(test) => test(&values(left), &values(right)),
        None => Ok(true),
    }
}

fn event_time(row: &RowData, index: usize) -> Result<i64> {
    match column(row, index)? {
        FieldValue::Timestamp(t) | FieldValue::BigInt(t) => Ok(*t),
        _ => Err(RhError::new(
            ErrorCode::State,
            "event time must be a non-null TIMESTAMP or BIGINT",
        )),
    }
}

/// The shared equi-join projection and optional residual predicate. Empty
/// projections put all records in one group. Reinstall the same predicate
/// when restoring a checkpoint, as executable code is not part of state.
pub struct JoinSpec {
    join_type: FlinkJoinType,
    keys: [Vec<usize>; 2],
    arities: [usize; 2],
    condition: Option<JoinCondition>,
}

impl JoinSpec {
    pub fn new(
        join_type: FlinkJoinType,
        left_keys: Vec<usize>,
        right_keys: Vec<usize>,
        left_arity: usize,
        right_arity: usize,
    ) -> Self {
        Self {
            join_type,
            keys: [left_keys, right_keys],
            arities: [left_arity, right_arity],
            condition: None,
        }
    }

    pub fn with_condition(
        mut self,
        condition: impl Fn(&RowData, &RowData) -> Result<bool> + Send + Sync + 'static,
    ) -> Self {
        self.condition = Some(Box::new(condition));
        self
    }

    fn validate(&self) -> Result<()> {
        if self.keys[0].len() != self.keys[1].len() {
            return Err(config("join key projections must have the same length"));
        }
        for (keys, arity) in self.keys.iter().zip(self.arities) {
            if keys.iter().any(|&index| index >= arity) {
                return Err(config("join key column outside input arity"));
            }
        }
        Ok(())
    }

    fn plan(&self) -> impl Serialize + '_ {
        (
            self.join_type,
            &self.keys,
            self.arities,
            self.condition.is_some(),
        )
    }

    fn key(&self, side: Side, row: &RowData) -> Result<Bytes> {
        if row.arity() != self.arities[side as usize] {
            return Err(config("join row does not match its input arity"));
        }
        Ok(encode_key(row, &self.keys[side as usize])?.into())
    }

    fn pad(&self, side: Side, row: &RowData, kind: RowKind) -> RowData {
        match side {
            Side::Left => pad_left(row, self.arities[1], kind),
            Side::Right => pad_right(row, self.arities[0], kind),
        }
    }
}

/// Pad a left input row with a NULL right side.
pub fn pad_left(left: &RowData, right_arity: usize, kind: RowKind) -> RowData {
    let mut fields = Vec::with_capacity(left.arity() + right_arity);
    fields.extend_from_slice(&left.fields);
    fields.resize(left.arity() + right_arity, FieldValue::Null);
    RowData::with_kind(kind, fields)
}

/// Pad a right input row with a NULL left side.
pub fn pad_right(right: &RowData, left_arity: usize, kind: RowKind) -> RowData {
    let mut fields = Vec::with_capacity(left_arity + right.arity());
    fields.resize(left_arity, FieldValue::Null);
    fields.extend_from_slice(&right.fields);
    RowData::with_kind(kind, fields)
}

fn config(message: &str) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Side {
    Left,
    Right,
}

impl Side {
    fn other(self) -> Self {
        match self {
            Self::Left => Self::Right,
            Self::Right => Self::Left,
        }
    }

    fn ordered<T>(self, input: T, opposite: T) -> (T, T) {
        match self {
            Self::Left => (input, opposite),
            Self::Right => (opposite, input),
        }
    }

    fn join(self, input: &RowData, opposite: &RowData, kind: RowKind) -> RowData {
        let (left, right) = self.ordered(input, opposite);
        let mut fields = Vec::with_capacity(left.arity() + right.arity());
        fields.extend_from_slice(&left.fields);
        fields.extend_from_slice(&right.fields);
        RowData::with_kind(kind, fields)
    }
}

fn emit_rows(
    rows: Vec<RowData>,
    timestamp: Option<i64>,
    output: &mut dyn Output<RowData>,
) -> Result<()> {
    for value in rows {
        output.emit(StreamElement::Record(StreamRecord { value, timestamp }))?;
    }
    Ok(())
}

// Keep the local and two-input APIs on the same processing path.
macro_rules! join_input {
    ($side:expr, $element:ident, $watermark:ident, $status:ident, $latency:ident) => {
        fn $element(
            &mut self,
            record: StreamRecord<RowData>,
            output: &mut dyn Output<RowData>,
        ) -> Result<()> {
            emit_rows(
                self.process($side, &record.value)?,
                record.timestamp,
                output,
            )
        }

        fn $watermark(&mut self, mark: Watermark, output: &mut dyn Output<RowData>) -> Result<()> {
            self.control($side, WatermarkEvent::Watermark(mark), output)
        }

        fn $status(
            &mut self,
            status: WatermarkStatus,
            output: &mut dyn Output<RowData>,
        ) -> Result<()> {
            self.control($side, WatermarkEvent::Status(status), output)
        }

        fn $latency(
            &mut self,
            marker: LatencyMarker,
            output: &mut dyn Output<RowData>,
        ) -> Result<()> {
            output.emit(StreamElement::LatencyMarker(marker))
        }
    };
}

macro_rules! two_input_join {
    ($operator:ty) => {
        impl $operator {
            pub fn process_left(&mut self, row: &RowData) -> Result<Vec<RowData>> {
                self.process(Side::Left, row)
            }

            pub fn process_right(&mut self, row: &RowData) -> Result<Vec<RowData>> {
                self.process(Side::Right, row)
            }

            pub fn num_buffered_rows(&self) -> usize {
                self.state.len()
            }

            fn control(
                &mut self,
                side: Side,
                event: WatermarkEvent,
                output: &mut dyn Output<RowData>,
            ) -> Result<()> {
                let (mark, status) = self.state.progress.observe(side, event);
                if let Some(mark) = mark {
                    self.emit_watermark(mark, output)?;
                    self.state.progress.watermark = mark.0;
                }
                if let Some(status) = status {
                    output.emit(StreamElement::WatermarkStatus(status))?;
                }
                Ok(())
            }
        }

        impl TwoInputStreamOperator<RowData, RowData> for $operator {
            join_input!(
                Side::Left,
                process_element1,
                process_watermark1,
                process_watermark_status1,
                process_latency_marker1
            );
            join_input!(
                Side::Right,
                process_element2,
                process_watermark2,
                process_watermark_status2,
                process_latency_marker2
            );
        }
    };
}

two_input_join!(StreamingJoinOperator);
two_input_join!(IntervalJoinOperator);
two_input_join!(TemporalRowTimeJoinOperator);
