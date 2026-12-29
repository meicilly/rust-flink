//! Asynchronous JDBC-style access to Flink SQL Gateway REST v2.
//!
//! Column and parameter indices start at one. Statements own their current
//! operation. Executing again closes the previous result set, and closing a
//! connection invalidates all its statements and result sets. Explicitly
//! `close().await` resources to release them on the gateway.
//!
//! `execute` exposes SUCCESS_WITH_CONTENT (including INSERT) as a result set.
//! Use `execute_update` for the bounded Rust gateway's affected-row count.

mod flink_connection;
mod flink_driver;
mod flink_prepared_statement;
mod flink_result_set;
mod flink_result_set_meta_data;
mod flink_statement;
mod http_client;
mod rest_client;
mod temporal;
mod wire;

pub use flink_connection::FlinkConnection;
pub use flink_driver::{DriverUri, FlinkDriver};
pub use flink_prepared_statement::FlinkPreparedStatement;
pub use flink_result_set::{ColumnIndex, FlinkResultSet};
pub use flink_result_set_meta_data::{FlinkResultSetMetaData, SqlType};
pub use flink_statement::FlinkStatement;
pub use flink_table_common::{Column, FieldValue, LogicalType, RowData, RowKind, Schema};
pub use rest_client::{GatewayInfo, OperationStatus, RestClient};
pub use rh_common_error::{ErrorCode, Result, RhError};
pub use wire::{ResultKind, ResultPage, ResultType};

pub type Properties = std::collections::BTreeMap<String, String>;

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn state(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::State, message)
}

fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn quote_string(value: &str) -> String {
    format!("'{}'", value.replace('\'', "''"))
}
