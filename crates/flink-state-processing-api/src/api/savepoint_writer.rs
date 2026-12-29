use super::{
    functions::KeyedStateContext,
    keyed_state_transformation::{self, KeyedStateAction},
    output::SavepointOutputFormat,
    runtime::{OperatorState, SavepointLoader, SavepointMetadataV2},
    OperatorIdentifier, StateBootstrapTransformation,
};
use flink_core::{JavaHashCode, OperatorID, Serializer};
use rh_common_error::Result;
use std::{collections::HashMap, path::Path};

/// Creates self-contained local savepoints from existing or bootstrapped state.
#[derive(Debug)]
pub struct SavepointWriter {
    metadata: SavepointMetadataV2,
    renames: HashMap<OperatorID, OperatorID>,
}

impl SavepointWriter {
    /// Start with no operators and a maximum parallelism in `1..=32768`.
    pub fn new_savepoint(max_parallelism: i32) -> Result<Self> {
        Ok(Self {
            metadata: SavepointMetadataV2::new(max_parallelism)?,
            renames: HashMap::new(),
        })
    }

    pub fn from_existing_savepoint(path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            metadata: SavepointLoader::load_savepoint_metadata(path)?,
            renames: HashMap::new(),
        })
    }

    /// Operator sets before the final identifier substitutions.
    pub fn metadata(&self) -> &SavepointMetadataV2 {
        &self.metadata
    }

    /// Bootstrap an operator from the snapshots of its individual subtasks.
    /// Supplied key-group assignments are preserved without repartitioning.
    pub fn with_operator(
        &mut self,
        identifier: &OperatorIdentifier,
        state: OperatorState,
    ) -> Result<&mut Self> {
        self.metadata.add_operator(identifier, state)?;
        Ok(self)
    }

    /// Run a bounded bootstrap transformation and add the resulting operator.
    /// A duplicate identifier is rejected before the input is consumed.
    pub fn with_bootstrap(
        &mut self,
        identifier: &OperatorIdentifier,
        transformation: StateBootstrapTransformation<'_>,
    ) -> Result<&mut Self> {
        self.metadata.check_new_operator(identifier)?;
        let state =
            transformation.write_operator_state(identifier, self.metadata.get_max_parallelism())?;
        self.with_operator(identifier, state)
    }

    pub fn remove_operator(&mut self, identifier: &OperatorIdentifier) -> Result<&mut Self> {
        self.metadata.remove_operator(identifier)?;
        self.renames.remove(&identifier.get_operator_id());
        Ok(self)
    }

    /// Edit managed keyed state in key-group and serialized-key order. Supply
    /// the original key serializer. Return [`KeyedStateAction::Keep`] for keys
    /// that should stay in place. Moves are simultaneous, so swaps are valid.
    /// Collisions, missing destination groups and callback errors leave the
    /// writer unchanged. Rewritten handles are full, independent FKGS images.
    pub fn rewrite_keyed_state<K: JavaHashCode>(
        &mut self,
        identifier: &OperatorIdentifier,
        key_serializer: Serializer<K>,
        edit: impl FnMut(&K, &mut KeyedStateContext) -> Result<KeyedStateAction<K>>,
    ) -> Result<&mut Self> {
        keyed_state_transformation::rewrite(
            identifier.get_operator_id(),
            self.metadata.get_operator_state_mut(identifier)?,
            &key_serializer,
            edit,
        )?;
        Ok(self)
    }

    /// Apply renames simultaneously on write. Swaps are allowed and duplicate
    /// final IDs are rejected before any output is created.
    pub fn change_operator_identifier(
        &mut self,
        from: &OperatorIdentifier,
        to: &OperatorIdentifier,
    ) -> Result<&mut Self> {
        self.metadata.get_operator_state(from)?;
        self.renames
            .insert(from.get_operator_id(), to.get_operator_id());
        Ok(self)
    }

    /// Copy file-backed state and atomically publish typed savepoint metadata.
    /// The destination must not already contain a checkpoint or savepoint.
    pub fn write(&self, path: impl AsRef<Path>) -> Result<()> {
        let payload = self.metadata.payload(&self.renames)?;
        SavepointOutputFormat::new(path)?.write_record(payload)
    }
}
