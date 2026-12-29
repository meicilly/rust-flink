//! SQL scripts and the line-oriented shell share one parser and one session.
//! On the Rust gateway, USE and SHOW refer to the CLI's session-local catalog.
//! DROP hides a binding until the session ends, allocating a fresh physical
//! table on recreation. EXPLAIN describes logical operations without running
//! the SQL. Native configuration-capable gateways receive the original SQL.

mod catalog;
pub mod cli_client;
pub mod cli_options;
pub mod result_view;
pub mod sql_parser;

pub use cli_client::CliClient;
pub use cli_options::{CliOptions, Mode};
pub use result_view::ResultMode;
