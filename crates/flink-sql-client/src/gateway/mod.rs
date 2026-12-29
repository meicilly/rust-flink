//! SQL Gateway REST v2 over HTTP/1.1.
//!
//! Session properties are sent when opening a session. Embedded sessions have
//! access to the service's configuration API. For remote servers supporting
//! Flink's GET session and POST configure-session routes, use those routes.
//! The Rust v2 server has neither, so changes are passed as `executionConfig`
//! on subsequent submissions without discarding the session's tables.

pub mod executor;
mod http;
mod results;

pub use executor::Executor;
pub use results::{ResultColumn, ResultRow, StatementResult};
