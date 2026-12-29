//! ForSt's remote storage and asynchronous database boundaries.
//!
//! [`ForStStateBackend::with_tuning`] selects the segment engine for either
//! checkpoint mode. Untuned full checkpoints retain the single-image local
//! store until it is imported into a segment directory.
//! [`ForStStateBackend::with_configurable_options`] selects the same segment
//! engine with Flink byte thresholds and bounded async batch dispatch.
//!
//! Drain outstanding executor requests before calling
//! [`LocalForStKeyedStateBackend::snapshot_with_type`]. A canonical FKGS
//! savepoint is independent of retained incremental files. Use the target
//! managed handles from [`flink_state::rescale_operator_state`] with
//! [`ForStStateBackend::restore_savepoint_shard`] for strict recovery.
mod backend;
mod database;
mod format;
mod forst_configurable_options;
mod incremental;
mod states;
mod tuning;

pub use backend::{LocalForStFactory, LocalForStKeyedStateBackend};
pub use database::LocalForStDatabase;
pub use forst_configurable_options::{ForStCompactionStyle, ForStConfigurableOptions};
pub use tuning::{ForStStats, ForStTuning};

use flink_core::StateFuture;
use flink_state::{
    AsyncKeyedStateBackend, AsyncStateBackend, KeyedBackendParameters, StateExecutor, StateRequest,
    StateRequestContainer, StateRequestType,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath};
use std::sync::Arc;

/// Configured local factory. Use `LocalForStFactory.with_incremental_checkpoints(true)`
/// or enable it on the enclosing `ForStStateBackend`.
#[derive(Debug, Clone, Copy, Default)]
pub struct ForStOptions {
    /// Share confirmed segments between checkpoints. Defaults to full,
    /// Heap-compatible snapshots.
    pub incremental_checkpoints: bool,
}

impl ForStOptions {
    pub fn with_incremental_checkpoints(mut self, enabled: bool) -> Self {
        self.incremental_checkpoints = enabled;
        self
    }

    pub fn with_tuning(self, tuning: ForStTuning) -> TunedForStFactory {
        TunedForStFactory {
            options: self,
            tuning,
        }
    }
}

/// Explicit tuning selects the segment engine even for full checkpoints.
#[derive(Debug, Default, Clone, Copy)]
pub struct TunedForStFactory {
    pub options: ForStOptions,
    pub tuning: ForStTuning,
}

impl From<LocalForStFactory> for ForStOptions {
    fn from(_: LocalForStFactory) -> Self {
        Self::default()
    }
}

#[derive(Debug, Clone)]
pub struct ForStMemoryConfiguration {
    pub use_managed_memory: bool,
    pub fixed_memory_per_slot: Option<u64>,
    pub write_buffer_ratio: f64,
    pub high_priority_pool_ratio: f64,
    pub partitioned_index_filters: bool,
}

impl Default for ForStMemoryConfiguration {
    fn default() -> Self {
        Self {
            use_managed_memory: true,
            fixed_memory_per_slot: None,
            write_buffer_ratio: 0.5,
            high_priority_pool_ratio: 0.1,
            partitioned_index_filters: true,
        }
    }
}

impl ForStMemoryConfiguration {
    pub fn validate(&self) -> Result<()> {
        let w = self.write_buffer_ratio;
        let h = self.high_priority_pool_ratio;
        if !(w > 0.0 && w < 1.0 && h > 0.0 && h < 1.0 && 2.0 * w / (3.0 - w) + h < 1.0)
            || self.fixed_memory_per_slot == Some(0)
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid ForSt cache budget",
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct ForStStorage {
    pub local_base_path: FsPath,
    pub remote_base_path: FsPath,
    pub remote_fs: Arc<dyn FileSystem>,
}

pub trait ForStKeyedStateBackend<K>: AsyncKeyedStateBackend<K> {
    fn storage(&self) -> &ForStStorage;
}

pub trait ForStFactory<K>: Send + Sync {
    type Backend: ForStKeyedStateBackend<K>;
    fn open(
        &self,
        storage: &ForStStorage,
        memory: &ForStMemoryConfiguration,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Backend>;
}

pub struct ForStStateBackend<F> {
    pub storage: ForStStorage,
    pub memory: ForStMemoryConfiguration,
    pub factory: F,
}

impl ForStStateBackend<LocalForStFactory> {
    /// Keep the storage and memory configuration and apply Flink settings
    /// when opening the local database.
    pub fn with_configurable_options(
        self,
        config: ForStConfigurableOptions,
    ) -> ForStStateBackend<ForStConfigurableOptions> {
        ForStStateBackend {
            storage: self.storage,
            memory: self.memory,
            factory: config,
        }
    }

    pub fn with_incremental_checkpoints(self, enabled: bool) -> ForStStateBackend<ForStOptions> {
        ForStStateBackend {
            storage: self.storage,
            memory: self.memory,
            factory: self.factory.with_incremental_checkpoints(enabled),
        }
    }
}

impl<F: Into<ForStOptions>> ForStStateBackend<F> {
    pub fn with_tuning(self, tuning: ForStTuning) -> ForStStateBackend<TunedForStFactory> {
        ForStStateBackend {
            storage: self.storage,
            memory: self.memory,
            factory: self.factory.into().with_tuning(tuning),
        }
    }
}

impl<F> ForStStateBackend<F> {
    /// Open one canonical savepoint shard after `flink_state::rescale_operator_state`.
    /// Full source handles are also accepted. Require exact target coverage here
    /// so a missing assignment cannot fall back to stale local state. The general
    /// backend constructor still permits partial imports and local recovery.
    pub fn restore_savepoint_shard<K>(
        &self,
        mut parameters: KeyedBackendParameters<K>,
    ) -> Result<F::Backend>
    where
        F: ForStFactory<K>,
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
        self.create_async_keyed_state_backend(parameters)
    }
}

impl<K, F: ForStFactory<K>> AsyncStateBackend<K> for ForStStateBackend<F> {
    type Keyed = F::Backend;

    fn create_async_keyed_state_backend(
        &self,
        parameters: KeyedBackendParameters<K>,
    ) -> Result<Self::Keyed> {
        self.memory.validate()?;
        parameters.validate()?;
        self.storage
            .remote_fs
            .mkdirs(&self.storage.remote_base_path)?;
        self.factory.open(&self.storage, &self.memory, parameters)
    }
}

enum Queue {
    Get,
    Put,
    Iterate,
}

pub struct ForStStateRequestClassifier<K> {
    // The separate queues are useful to parallel executors. A serial executor
    // must retain the order of a read and a write offered in the same batch.
    order: Vec<Queue>,
    pub gets: Vec<StateRequest<K>>,
    pub puts: Vec<StateRequest<K>>,
    pub iterators: Vec<StateRequest<K>>,
}

impl<K> Default for ForStStateRequestClassifier<K> {
    fn default() -> Self {
        Self {
            order: Vec::new(),
            gets: Vec::new(),
            puts: Vec::new(),
            iterators: Vec::new(),
        }
    }
}

impl<K: Send + Sync> StateRequestContainer<K> for ForStStateRequestClassifier<K> {
    fn offer(&mut self, request: StateRequest<K>) -> Result<()> {
        use StateRequestType::*;
        let queue = match request.request_type {
            ValueGet | ListGet | MapGet | MapIsEmpty | MapContains | ReducingGet
            | AggregatingGet => Queue::Get,
            Clear | ValueUpdate | ListUpdate | ListAdd | ListAddAll | MapPut | MapPutAll
            | MapRemove | ReducingAdd | AggregatingAdd => Queue::Put,
            MapIter | MapIterKey | MapIterValue | IteratorLoading => Queue::Iterate,
            SyncPoint | Customized => {
                return Err(RhError::new(
                    ErrorCode::State,
                    "request requires a dedicated handler",
                ))
            }
        };
        match queue {
            Queue::Get => self.gets.push(request),
            Queue::Put => self.puts.push(request),
            Queue::Iterate => self.iterators.push(request),
        }
        self.order.push(queue);
        Ok(())
    }
    fn is_empty(&self) -> bool {
        self.gets.is_empty() && self.puts.is_empty() && self.iterators.is_empty()
    }
}

impl<K> ForStStateRequestClassifier<K> {
    fn into_requests(self) -> Vec<StateRequest<K>> {
        let mut gets = self.gets.into_iter();
        let mut puts = self.puts.into_iter();
        let mut iterators = self.iterators.into_iter();
        let mut requests = Vec::with_capacity(gets.len() + puts.len() + iterators.len());
        for queue in self.order {
            let request = match queue {
                Queue::Get => gets.next(),
                Queue::Put => puts.next(),
                Queue::Iterate => iterators.next(),
            };
            if let Some(request) = request {
                requests.push(request);
            }
        }
        // Callers may also have populated the public queues directly.
        requests.extend(gets.chain(puts).chain(iterators));
        requests
    }
}

/// Inject the database implementation or a deterministic test double.
pub trait ForStDatabase<K>: Send + Sync {
    fn execute(&self, batch: ForStStateRequestClassifier<K>) -> StateFuture<()>;
    fn execute_sync(&self, request: StateRequest<K>) -> Result<()>;
    fn fully_loaded(&self) -> bool;
    fn shutdown(&self) -> Result<()>;
}

pub struct ForStStateExecutor<K> {
    pub database: Arc<dyn ForStDatabase<K>>,
}

impl<K: Send + Sync> StateExecutor<K> for ForStStateExecutor<K> {
    type Container = ForStStateRequestClassifier<K>;
    fn create_state_request_container(&self) -> Self::Container {
        Self::Container::default()
    }
    fn execute_batch_requests(&self, batch: Self::Container) -> StateFuture<()> {
        self.database.execute(batch)
    }
    fn execute_request_sync(&self, request: StateRequest<K>) -> Result<()> {
        self.database.execute_sync(request)
    }
    fn fully_loaded(&self) -> bool {
        self.database.fully_loaded()
    }
    fn shutdown(&self) -> Result<()> {
        self.database.shutdown()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_capacity_includes_write_buffers() {
        let mut config = ForStMemoryConfiguration::default();
        assert!(config.validate().is_ok());
        config.high_priority_pool_ratio = 0.6;
        assert!(config.validate().is_err());
        config.write_buffer_ratio = f64::NAN;
        assert!(config.validate().is_err());
    }
}
