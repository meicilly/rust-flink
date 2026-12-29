//! MongoDB Source V2, Sink V2, and SQL DynamicTableFactory connectors.
//!
//! Bounded scans and ordered, batched writes use MongoDB OP_MSG with BSON.
//! The in-memory store and loopback mock also support staged checkpoint
//! transactions. Run synchronous connector calls on a blocking worker in
//! async applications.

mod bson;
pub mod mock_server;
pub mod mongodb_dynamic_table_factory;
pub mod mongodb_sink;
pub mod mongodb_source;
pub mod store;
mod wire;

#[cfg(test)]
mod tests;

pub use mock_server::*;
pub use mongodb_dynamic_table_factory::*;
pub use mongodb_sink::*;
pub use mongodb_source::*;
pub use store::*;

use crate::common::invalid;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::Duration;

pub(crate) fn serialization(error: impl std::fmt::Display) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

/// Strategy used by [`MongoSource`] to split a collection into parallel ranges.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MongoPartitionStrategy {
    /// Scan the entire collection in a single split.
    #[default]
    Single,
    /// Sample document `_id` keys to build balanced `[min_key, max_key)` splits.
    Sample,
    /// Compute exact chunk boundary keys every `partition_record_size` documents.
    SplitVector,
    /// Align splits with shard chunk metadata (`config.chunks`).
    Sharded,
    /// Partition using `skip` / `limit` pages of `partition_record_size` documents.
    Pagination,
}

impl MongoPartitionStrategy {
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "default" | "single" => Ok(Self::Single),
            "sample" => Ok(Self::Sample),
            "split-vector" | "splitvector" => Ok(Self::SplitVector),
            "sharded" => Ok(Self::Sharded),
            "pagination" => Ok(Self::Pagination),
            other => Err(invalid(format!(
                "invalid MongoDB scan.partition.strategy: {other}"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Single => "single",
            Self::Sample => "sample",
            Self::SplitVector => "split-vector",
            Self::Sharded => "sharded",
            Self::Pagination => "pagination",
        }
    }
}

/// Delivery guarantee enforced by [`MongoSink`] across Flink checkpoints.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum MongoDeliveryGuarantee {
    /// Flush on row count, timer, close, or end of input only.
    None,
    /// Flush directly and checkpoint receipts for acknowledged operations.
    #[default]
    AtLeastOnce,
    /// Stage batches in a transaction and publish only on checkpoint commit.
    ExactlyOnce,
}

impl MongoDeliveryGuarantee {
    pub fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "none" => Ok(Self::None),
            "at-least-once" => Ok(Self::AtLeastOnce),
            "exactly-once" => Ok(Self::ExactlyOnce),
            other => Err(invalid(format!(
                "invalid MongoDB sink.delivery-guarantee: {other}"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::AtLeastOnce => "at-least-once",
            Self::ExactlyOnce => "exactly-once",
        }
    }
}

/// Shared configuration for [`MongoSource`] and [`MongoSink`].
#[derive(Clone, Debug)]
pub struct MongoConfig {
    pub uri: String,
    pub database: String,
    pub collection: String,
    pub fetch_size: usize,
    pub partition_strategy: MongoPartitionStrategy,
    pub partition_record_size: usize,
    pub partition_samples: usize,
    pub filter: Value,
    pub projection: Option<Vec<String>>,
    /// Zero disables the row-count trigger.
    pub batch_size: usize,
    /// Zero disables the background timer.
    pub batch_interval_ms: u64,
    pub max_retries: usize,
    pub retry_backoff_ms: u64,
    pub delivery_guarantee: MongoDeliveryGuarantee,
    /// Disabling this lets buffered records cross checkpoint boundaries.
    /// Exactly-once delivery requires it to be enabled.
    pub flush_on_checkpoint: bool,
}

impl Default for MongoConfig {
    fn default() -> Self {
        Self {
            uri: String::new(),
            database: String::new(),
            collection: String::new(),
            fetch_size: 1000,
            partition_strategy: MongoPartitionStrategy::Single,
            partition_record_size: 64,
            partition_samples: 10,
            filter: json!({}),
            projection: None,
            batch_size: 1000,
            batch_interval_ms: 0,
            max_retries: 3,
            retry_backoff_ms: 50,
            delivery_guarantee: MongoDeliveryGuarantee::AtLeastOnce,
            flush_on_checkpoint: true,
        }
    }
}

impl MongoConfig {
    pub fn new(
        uri: impl Into<String>,
        database: impl Into<String>,
        collection: impl Into<String>,
    ) -> Self {
        Self {
            uri: uri.into(),
            database: database.into(),
            collection: collection.into(),
            ..Self::default()
        }
    }

    pub fn with_fetch_size(mut self, fetch_size: usize) -> Self {
        self.fetch_size = fetch_size;
        self
    }

    pub fn with_partition_strategy(mut self, strategy: MongoPartitionStrategy) -> Self {
        self.partition_strategy = strategy;
        self
    }

    pub fn with_partition_record_size(mut self, record_size: usize) -> Self {
        self.partition_record_size = record_size;
        self
    }

    pub fn with_partition_samples(mut self, samples: usize) -> Self {
        self.partition_samples = samples;
        self
    }

    pub fn with_filter(mut self, filter: Value) -> Self {
        self.filter = filter;
        self
    }

    pub fn with_projection(mut self, fields: Vec<String>) -> Self {
        self.projection = Some(fields);
        self
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size;
        self
    }

    pub fn with_batch_interval_ms(mut self, interval_ms: u64) -> Self {
        self.batch_interval_ms = interval_ms;
        self
    }

    pub fn with_max_retries(mut self, max_retries: usize) -> Self {
        self.max_retries = max_retries;
        self
    }

    pub fn with_retry_backoff_ms(mut self, backoff_ms: u64) -> Self {
        self.retry_backoff_ms = backoff_ms;
        self
    }

    pub fn with_delivery_guarantee(mut self, guarantee: MongoDeliveryGuarantee) -> Self {
        self.delivery_guarantee = guarantee;
        self
    }

    pub fn with_flush_on_checkpoint(mut self, flush_on_checkpoint: bool) -> Self {
        self.flush_on_checkpoint = flush_on_checkpoint;
        self
    }

    pub fn validate(&self) -> Result<()> {
        self.validate_common()?;
        wire::parse_mongo_uri(&self.uri)?;
        Ok(())
    }

    // The retry budget counts additional attempts, so zero still makes one call.
    fn retry<T>(&self, mut operation: impl FnMut(usize) -> Result<T>) -> Result<T> {
        let mut attempt = 0;
        let mut delay = Duration::from_millis(self.retry_backoff_ms);
        loop {
            match operation(attempt) {
                Err(e)
                    if attempt < self.max_retries
                        && matches!(e.code, ErrorCode::Network | ErrorCode::Io) =>
                {
                    std::thread::sleep(delay);
                    delay = delay.saturating_mul(2).min(Duration::from_secs(30));
                    attempt += 1;
                }
                result => return result,
            }
        }
    }

    pub(crate) fn validate_common(&self) -> Result<()> {
        if self.database.is_empty()
            || self.database.len() > 63
            || self.database.chars().any(|c| {
                c.is_control()
                    || matches!(
                        c,
                        '/' | '\\' | '.' | ' ' | '"' | '$' | '*' | '<' | '>' | ':' | '|' | '?'
                    )
            })
        {
            return Err(invalid("invalid MongoDB database name"));
        }
        if self.collection.trim().is_empty()
            || self.collection.len() > 255
            || self.collection.starts_with("system.")
            || self
                .collection
                .chars()
                .any(|c| c == '$' || c == '\0' || c.is_control())
        {
            return Err(invalid("invalid MongoDB collection name"));
        }
        if self.fetch_size == 0 {
            return Err(invalid("MongoDB scan.fetch-size must be positive"));
        }
        if self.partition_record_size == 0 || self.partition_samples == 0 {
            return Err(invalid(
                "MongoDB partition record size and sample count must be positive",
            ));
        }
        store::validate_filter(&self.filter)?;
        if let Some(fields) = &self.projection {
            if fields.is_empty() || fields.iter().any(|f| f.trim().is_empty()) {
                return Err(invalid(
                    "MongoDB scan.projection cannot contain empty field names",
                ));
            }
        }
        if self.delivery_guarantee == MongoDeliveryGuarantee::ExactlyOnce
            && !self.flush_on_checkpoint
        {
            return Err(invalid(
                "MongoDB exactly-once delivery requires sink.flush-on-checkpoint=true",
            ));
        }
        Ok(())
    }
}
