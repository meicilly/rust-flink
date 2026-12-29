//! Spillable keyed heap state for Rust-Flink.
//!
//! A keyed backend owns a private directory of append-only, checksummed spill
//! segments. The memory budget covers serialized hot entries. The lookup index,
//! transient serialization buffers and outstanding snapshot references are
//! separate. Checkpoints and savepoints are full FKGS streams and do not depend
//! on the continued existence of the local spill directory.
//!
//! Configure [`SpillableOptions`] programmatically or via the
//! `state.backend.spillable.*` keys. The default policy spills synchronously.
//! With background spilling, writes still enforce the hard memory budget.

mod backend;
mod checkpoint;
pub mod config;
mod crc;
mod heap;
mod lru;
pub mod metrics;
mod spill_store;
mod state_views;

pub use backend::{SpillableKeyedStateBackend, SpillableStateBackend};
pub use checkpoint::SpillableSnapshot;
pub use config::{SpillableOptions, SpillableStateBackendConfig};
pub use metrics::{SpillMetrics, SpillStats};
