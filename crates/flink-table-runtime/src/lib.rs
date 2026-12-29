//! Streaming Table/SQL runtime operators and binary row codecs aligned with Apache Flink 2.0.0.
//!
//! Column references are zero-based. Stateful operators use the same row API for
//! local execution and for the streaming runtime's operator interfaces.

pub mod aggregate;
pub mod binary;
pub mod calc;
pub mod key;
mod key_decode;
pub mod operators;
pub mod sink;
mod state;
pub mod window;

pub use aggregate::{AggregateCall, GroupAggregateOperator};
pub use binary::BinaryRowData;
pub use calc::{BinaryOp, CalcOperator, Expr};
pub use key::encode_key;
pub use operators::join::{
    pad_left, pad_right, AsyncLookupFunction, AsyncLookupJoinConfig, AsyncLookupJoinRunner,
    AsyncOutputMode, FlinkJoinType, IntervalJoinOperator, IntervalTimeMode, JoinCondition,
    JoinSpec, LookupBackoff, LookupCacheConfig, LookupCacheMetrics, LookupRetryPolicy,
    StreamingJoinOperator, TemporalRowTimeJoinOperator,
};
pub use sink::ChangelogSinkMaterializer;
pub use window::TumbleWindowAggregateOperator;

use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};

fn column(row: &RowData, index: usize) -> Result<&FieldValue> {
    row.get(index).ok_or_else(|| {
        RhError::new(
            ErrorCode::Config,
            format!("column {index} outside row of arity {}", row.arity()),
        )
    })
}

fn is_add(kind: RowKind) -> bool {
    matches!(kind, RowKind::Insert | RowKind::UpdateAfter)
}
