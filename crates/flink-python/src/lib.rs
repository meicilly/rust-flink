//! PyFlink UDF bridge, IPC framing, and Python worker lifecycle aligned with Apache Flink 2.0.0.
//!
//! The bridge uses its own length-prefixed wire format with Beam-style bundle
//! semantics. [`PythonFunctionRunner::process`] executes trusted user code in
//! a staged Python environment. The local worker runs registered Rust handlers.
//!
//! ```
//! use flink_python::{LocalMockPythonWorker, PythonConfigOptions, PythonFunctionKind,
//!     PythonFunctionRunner, PythonUdfDescriptor};
//! use flink_table_common::LogicalType;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> rh_common_error::Result<()> {
//! let udf = PythonUdfDescriptor::new(
//!     "upper", "jobs.text", "upper", PythonFunctionKind::ScalarFunction,
//!     vec![LogicalType::VarChar], LogicalType::VarChar,
//! );
//! let mut worker = LocalMockPythonWorker::new();
//! worker.register_handler("upper", |_, bytes| Ok(vec![bytes.to_ascii_uppercase()]));
//! let (mut runner, task) = PythonFunctionRunner::local(PythonConfigOptions::default(), udf, worker)?;
//! runner.open().await?;
//! runner.process_element(b"flink").await?;
//! assert_eq!(runner.finish_bundle().await?, [b"FLINK"]);
//! runner.close().await?;
//! task.await.unwrap()?;
//! # Ok(())
//! # }
//! ```

pub mod api;
pub mod arrow_ipc;
pub mod config;
pub mod environment;
pub mod fn_execution;
pub mod ipc;
pub mod runner;
pub mod transport;
pub mod udf;
pub mod worker;
pub mod worker_pool;

pub use api::*;
pub use arrow_ipc::*;
pub use config::*;
pub use environment::*;
pub use ipc::*;
pub use runner::*;
pub use transport::*;
pub use udf::*;
pub use worker::*;
pub use worker_pool::*;

use rh_common_error::{ErrorCode, RhError};

fn config_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

#[cfg(test)]
mod tests;
