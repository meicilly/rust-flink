//! Embedded keyed state backed by immutable local segments. The native feature
//! is reserved for a future factory. The embedded implementation is pure Rust.
//!
//! Writes coalesce in memory until the batch limit or a snapshot. Enable
//! [`RocksDBTuning::write_sync_wal`] to sync each mutation to the local
//! manifest. Only confirmed uploads can be reused in later checkpoints. Background
//! compaction publishes new local files without changing published checkpoints.
//! Configure the byte target on [`RocksDBOptions`] and the buffer budget and
//! compaction limits through [`RocksDBStateBackend::with_tuning`]. To use Flink
//! keys, pass [`RocksDBConfigurableOptions::from_config`] output to
//! [`RocksDBStateBackend::with_configurable_options`].
//!
//! [`LocalRocksDBKeyedStateBackend::snapshot_with_type`] always writes a
//! canonical FKGS savepoint, even with incremental checkpoints enabled. Feed
//! the managed handles assigned by [`flink_state::rescale_operator_state`]
//! into [`RocksDBStateBackend::restore_savepoint_shard`] for strict recovery.
mod backend;
mod database;
mod format;
mod rocksdb_configurable_options;
mod states;
mod tuning;

pub use backend::{EmbeddedRocksDBFactory, LocalRocksDBKeyedStateBackend};
pub use rocksdb_configurable_options::{CompactionStyle, RocksDBConfigurableOptions};
pub use tuning::{RocksDBStats, RocksDBTuning};

use flink_state::{KeyedBackendParameters, KeyedStateBackend, StateBackend};
use rh_common_error::Result;
use std::path::PathBuf;

#[derive(Debug, Clone, Default)]
pub struct RocksDBOptions {
    /// Share confirmed SSTs between checkpoints. Defaults to full snapshots.
    pub incremental_checkpoints: bool,
    /// Roots for per-operator, per-range directories. An empty list selects
    /// the system temporary directory.
    pub local_db_paths: Vec<PathBuf>,
    /// Target size in bytes for flushing the local write batch between
    /// checkpoints. Defaults to 256 KiB.
    pub write_batch_size: Option<u64>,
}

impl RocksDBOptions {
    pub fn with_write_batch_size(mut self, bytes: u64) -> Self {
        self.write_batch_size = Some(bytes);
        self
    }
}

pub trait RocksDBFactory<K>: Send + Sync {
    type Backend: KeyedStateBackend<K>;
    fn open(
        &self,
        options: &RocksDBOptions,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend>;
}

pub struct RocksDBStateBackend<F = EmbeddedRocksDBFactory> {
    pub options: RocksDBOptions,
    pub factory: F,
}

impl Default for RocksDBStateBackend {
    fn default() -> Self {
        Self::embedded(RocksDBOptions::default())
    }
}

impl RocksDBStateBackend<EmbeddedRocksDBFactory> {
    /// Use the built-in local store without a native RocksDB installation.
    pub fn embedded(options: RocksDBOptions) -> Self {
        Self {
            options,
            factory: EmbeddedRocksDBFactory,
        }
    }

    /// Configure the embedded engine without changing existing option literals.
    pub fn with_tuning(self, tuning: RocksDBTuning) -> RocksDBStateBackend<RocksDBTuning> {
        RocksDBStateBackend {
            options: self.options,
            factory: tuning,
        }
    }

    /// Select Flink settings while retaining local paths and any explicit
    /// batch byte cap. Opening the backend also validates programmatic edits.
    pub fn with_configurable_options(
        mut self,
        config: RocksDBConfigurableOptions,
    ) -> RocksDBStateBackend<RocksDBConfigurableOptions> {
        self.options.incremental_checkpoints = config.incremental_checkpoints;
        RocksDBStateBackend {
            options: self.options,
            factory: config,
        }
    }
}

impl<F> RocksDBStateBackend<F> {
    /// Open one canonical savepoint shard after `flink_state::rescale_operator_state`.
    /// Full source handles are also accepted. Require exact target coverage here
    /// so a missing assignment cannot fall back to stale local state. The general
    /// backend constructor still permits partial imports and local recovery.
    pub fn restore_savepoint_shard<K>(
        &self,
        mut parameters: KeyedBackendParameters<K>,
    ) -> Result<F::Backend>
    where
        F: RocksDBFactory<K>,
    {
        parameters.validate()?;
        let target = parameters.key_group_range;
        let mut selected = Vec::new();
        for handle in parameters.restore_handles {
            let full = handle
                .as_key_groups()
                .ok_or_else(|| format::invalid("expected canonical savepoint"))?;
            if full.range != handle.key_group_range()
                || full.range.is_empty()
                || full.range.end() >= parameters.max_parallelism
                || full.offsets.len() != full.range.number_of_key_groups() as usize
            {
                return Err(format::invalid("invalid savepoint key-group index"));
            }
            if let Some(part) = handle.intersection(target) {
                selected.push(part);
            }
        }
        selected.sort_unstable_by_key(|part| part.key_group_range().start());
        if !selected
            .iter()
            .flat_map(|part| part.key_group_range().iter())
            .eq(target.iter())
        {
            return Err(format::invalid(
                "missing or overlapping savepoint key groups",
            ));
        }
        parameters.restore_handles = selected;
        self.create_keyed_state_backend(parameters)
    }
}

impl<K, F: RocksDBFactory<K>> StateBackend<K> for RocksDBStateBackend<F> {
    type Keyed = F::Backend;
    fn create_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        parameters.validate()?;
        self.factory.open(&self.options, parameters)
    }
}
