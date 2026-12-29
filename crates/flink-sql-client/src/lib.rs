//! Interactive and batch SQL client for the bounded SQL Gateway.
//!
//! [`Executor`] owns one session. Use [`Executor::execute`] for a complete
//! statement, or submit, poll, fetch and close an operation individually.
//! [`CliClient`] adds script parsing, local commands and result rendering.
//! Explicitly close the client before stopping the Tokio runtime so asynchronous
//! cleanup can finish.
//!
//! The Rust v2 server exposes no catalog or configuration routes. The CLI keeps
//! session-local table metadata and uses statement overrides for remote settings.
//! See [`cli`] and [`gateway`] for the scope of these adaptations.

pub mod cli;
pub mod gateway;

pub use cli::{CliClient, CliOptions, ResultMode};
pub use flink_sql_gateway::{
    Configuration, OperationHandle, OperationStatus, ResultKind, RowKind, SessionEnvironment,
    SessionHandle,
};
pub use gateway::{Executor, ResultColumn, ResultRow, StatementResult};
pub use rh_common_error::{Result, RhError};

use rh_common_error::ErrorCode;

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

pub const RESULT_MODE: &str = "sql-client.execution.result-mode";
