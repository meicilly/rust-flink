use super::{
    functions::KeyedStateReaderFunction,
    input::{
        BroadcastStateInputFormat, KeyedStateInputFormat, ListStateInputFormat,
        UnionStateInputFormat,
    },
    runtime::{OperatorState, SavepointLoader, SavepointMetadataV2},
    OperatorIdentifier,
};
use flink_core::{ListStateDescriptor, MapStateDescriptor};
use rh_common_error::Result;
use std::path::Path;

/// Offline access to managed state in a local Rust-Flink savepoint.
/// Loading reads only metadata. The input formats restore state on demand.
/// A missing operator is an error. An unregistered state name yields an empty
/// collection, as it does in the operator backend.
#[derive(Debug)]
pub struct SavepointReader {
    metadata: SavepointMetadataV2,
}

impl SavepointReader {
    pub fn read(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            metadata: SavepointLoader::load_savepoint_metadata(path)?,
        })
    }

    pub fn metadata(&self) -> &SavepointMetadataV2 {
        &self.metadata
    }

    pub fn get_operator_state(&self, identifier: &OperatorIdentifier) -> Result<&OperatorState> {
        self.metadata.get_operator_state(identifier)
    }

    /// Visit keys in key-group order, then serialized key order within each group.
    /// Supports full key groups and incremental RocksDB and ForSt snapshots.
    /// Raw state is available through
    /// [`Self::get_operator_state`] and is preserved when rewriting a savepoint.
    pub fn read_keyed_state<Out>(
        &self,
        identifier: &OperatorIdentifier,
        function: impl KeyedStateReaderFunction<Out>,
    ) -> Result<Vec<Out>> {
        KeyedStateInputFormat::read(
            identifier.get_operator_id(),
            self.get_operator_state(identifier)?,
            function,
        )
    }

    pub fn read_list_state<T: Send + Sync + 'static>(
        &self,
        identifier: &OperatorIdentifier,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Vec<T>> {
        ListStateInputFormat::read(self.get_operator_state(identifier)?, descriptor)
    }

    pub fn read_union_state<T: Send + Sync + 'static>(
        &self,
        identifier: &OperatorIdentifier,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Vec<T>> {
        UnionStateInputFormat::read(self.get_operator_state(identifier)?, descriptor)
    }

    pub fn read_broadcast_state<K: Send + Sync + 'static, V: Send + Sync + 'static>(
        &self,
        identifier: &OperatorIdentifier,
        descriptor: &MapStateDescriptor<K, V>,
    ) -> Result<Vec<(K, V)>> {
        BroadcastStateInputFormat::read(self.get_operator_state(identifier)?, descriptor)
    }
}
