//! Bounded, in-memory Flink SQL Gateway with asynchronous operations and REST v2.
//!
//! Each session owns a FIFO executor and a fresh TableEnvironment. Submission
//! returns a handle. Poll `fetch_results` or await `wait_operation` before reading
//! a result. The initial token is zero and each payload has a continuation token.
//! Close operations after use to release their buffers.
//!
//! Grouped queries return the final table by default. Set
//! `sql-client.execution.result-mode` to `changelog` in the session properties or
//! execution config to see the runtime's individual changes. INSERT always writes
//! the bounded table. A selected TUMBLE expression denotes the window start.
//!
//! ```
//! use flink_sql_gateway::{FieldValue, GatewayResult, SessionEnvironment, SqlGatewayService};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> GatewayResult<()> {
//! let service = SqlGatewayService::new();
//! let session = service.open_session(SessionEnvironment::default()).await?;
//! for sql in ["CREATE TABLE t (n INT)", "INSERT INTO t VALUES (1), (2)"] {
//!     let op = service.execute_statement(session, sql, Default::default()).await?;
//!     service.wait_operation(session, op).await?;
//!     service.fetch_results(session, op, 0, 1).await?;
//!     service.close_operation(session, op).await?;
//! }
//! let query = service.execute_statement(session, "SELECT SUM(n) FROM t", Default::default()).await?;
//! service.wait_operation(session, query).await?;
//! let page = service.fetch_results(session, query, 0, 10).await?;
//! assert_eq!(page.data[0].fields, [FieldValue::Int(3)]);
//! service.close_session(session).await?;
//! # Ok(())
//! # }
//! ```

mod engine;
mod operation;
pub mod rest;
mod service;

pub use flink_table_common::{Column, FieldValue, LogicalType, RowData, RowKind, Schema};
pub use operation::{OperationStatus, ResultKind, ResultSet, ResultType};
pub use rest::SqlGatewayRestServer;
pub use service::SqlGatewayService;

use rh_common_error::{ErrorCode, RhError};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt, str::FromStr};
use uuid::Uuid;

pub type Configuration = BTreeMap<String, String>;

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default, rename_all = "camelCase")]
pub struct SessionEnvironment {
    pub session_name: Option<String>,
    #[serde(deserialize_with = "properties")]
    pub properties: Configuration,
}

// Flink's OpenSessionRequestBody treats an explicit null as an empty map.
fn properties<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Configuration, D::Error> {
    Ok(Option::<Configuration>::deserialize(input)?.unwrap_or_default())
}

macro_rules! handle {
    ($name:ident) => {
        #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = uuid::Error;
            fn from_str(value: &str) -> Result<Self, Self::Err> {
                value.parse().map(Self)
            }
        }
    };
}
handle!(SessionHandle);
handle!(OperationHandle);

/// An unknown handle is distinct from a failed SQL operation.
#[derive(Debug)]
pub enum GatewayError {
    NotFound(String),
    InvalidRequest(String),
    Execution(RhError),
}

impl fmt::Display for GatewayError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound(message) | Self::InvalidRequest(message) => f.write_str(message),
            Self::Execution(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for GatewayError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Execution(error) => Some(error),
            _ => None,
        }
    }
}

impl From<RhError> for GatewayError {
    fn from(error: RhError) -> Self {
        Self::Execution(error)
    }
}

impl From<GatewayError> for RhError {
    fn from(error: GatewayError) -> Self {
        match error {
            GatewayError::NotFound(message) => Self::new(ErrorCode::State, message),
            GatewayError::InvalidRequest(message) => Self::new(ErrorCode::Config, message),
            GatewayError::Execution(error) => error,
        }
    }
}

pub type GatewayResult<T> = Result<T, GatewayError>;

fn invalid(message: impl Into<String>) -> GatewayError {
    GatewayError::InvalidRequest(message.into())
}

#[cfg(test)]
mod tests;
