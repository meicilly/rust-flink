//! Elasticsearch 7/8 typeless bulk writes and bounded searches.
//!
//! The synchronous connector contracts use blocking HTTP. In async applications
//! run the connector on a blocking worker. With checkpoint flushing enabled,
//! writes are at least once. Use stable document IDs for replayable mutations.

pub mod elasticsearch_dynamic_table_factory;
pub mod elasticsearch_sink;
pub mod elasticsearch_source;
mod http;
mod store;

pub use elasticsearch_dynamic_table_factory::*;
pub use elasticsearch_sink::*;
pub use elasticsearch_source::*;
pub use store::ElasticsearchStore;

use rh_common_error::{ErrorCode, RhError};

fn serialization(error: impl std::fmt::Display) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

#[cfg(test)]
mod mock_server;
#[cfg(test)]
mod tests;
