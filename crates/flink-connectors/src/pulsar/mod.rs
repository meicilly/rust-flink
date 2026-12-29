//! Synchronous Pulsar sources and sinks. Use [`PulsarBroker::connect_binary`]
//! with `pulsar://host:6650` for a native standalone broker, or
//! [`PulsarBinaryClient`] for direct control of delivery and acknowledgements.
//! [`PulsarBroker::connect`] retains the memory and loopback JSON backends.

pub mod broker;
pub mod mock_server;
pub mod pulsar_dynamic_table_factory;
pub mod pulsar_sink;
pub mod pulsar_source;
mod wire_protocol;

#[cfg(test)]
mod tests;

pub use broker::*;
pub use mock_server::*;
pub use pulsar_dynamic_table_factory::*;
pub use pulsar_sink::*;
pub use pulsar_source::*;
pub use wire_protocol::{PulsarAckType, PulsarBinaryClient, PulsarInitialPosition};

use serde::{Deserialize, Serialize};

/// The mock keeps one ledger (zero) per partition, with zero-based entries.
/// A cursor with partition -1 applies to every partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PulsarMessageId {
    pub ledger_id: u64,
    pub entry_id: u64,
    pub partition: i32,
}

impl PulsarMessageId {
    pub fn new(ledger_id: u64, entry_id: u64, partition: i32) -> Self {
        Self {
            ledger_id,
            entry_id,
            partition,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PulsarMessage {
    pub topic: String,
    pub message_id: PulsarMessageId,
    pub key: Option<Vec<u8>>,
    pub payload: Vec<u8>,
    pub publish_time: i64,
    pub event_time: Option<i64>,
}

impl PulsarMessage {
    pub fn new(topic: impl Into<String>, payload: impl Into<Vec<u8>>) -> Self {
        Self {
            topic: topic.into(),
            message_id: PulsarMessageId::new(0, 0, 0),
            key: None,
            payload: payload.into(),
            publish_time: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
            event_time: None,
        }
    }

    pub fn with_key(mut self, key: impl Into<Vec<u8>>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// For direct broker appends. Sink writers determine the partition by routing mode.
    pub fn with_partition(mut self, partition: i32) -> Self {
        self.message_id.partition = partition;
        self
    }
}

// Stable across processes and writer restarts (FNV-1a).
fn key_hash(key: &[u8]) -> u32 {
    key.iter().fold(2166136261, |h, b| {
        (h ^ u32::from(*b)).wrapping_mul(16777619)
    })
}
