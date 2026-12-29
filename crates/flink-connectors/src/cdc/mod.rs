//! Live change data capture with [`RealMySqlCdcClient`] (binlog ROW events)
//! and [`RealPostgresCdcClient`] (logical replication), plus simulated sources.
//!
//! Both the in-memory database and the Tokio loopback server retain history
//! for replay. The server speaks a private JSON protocol over TCP.
//!
//! Create an enumerator and readers from the same source (or its clones).
//! To recover, restore the enumerator first, then add each reader's saved
//! splits. The enumerator coordinates snapshot completion across readers.

pub mod cdc_dynamic_table_factory;
mod database;
pub mod mock_server;
pub mod mysql_binlog_cdc;
pub mod pg_logical_cdc;
mod source;
mod types;

pub use cdc_dynamic_table_factory::CdcDynamicTableFactory;
pub use database::{CdcDatabase, CdcTable};
pub use mock_server::CdcMockServer;
pub use mysql_binlog_cdc::*;
pub use pg_logical_cdc::*;
pub use source::*;
pub use types::*;

#[cfg(test)]
mod tests;
