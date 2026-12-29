//! A savepoint owns its directory and has no entry in the checkpoint index.
use super::{
    invalid_metadata_entry, load_checkpoint_metadata_with_type, periodic_metadata, CheckpointType,
    Checkpoints, CompletedCheckpointPayload, FsCompletedCheckpointStore, OperatorStates,
    StoredCompletedCheckpoint, INDEX, METADATA,
};
use crate::{
    filesystem::{checkpoint_id, local_path},
    storage::invalid,
    CheckpointedStateScope, FsCheckpointStreamFactory, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath};
use std::{
    collections::{hash_map::Entry, HashMap},
    path::{Component, PathBuf},
    sync::Arc,
};

/// Read a savepoint directly from its directory, independently of any job store.
pub fn load_savepoint(
    fs: &dyn FileSystem,
    target_dir: &FsPath,
) -> Result<StoredCompletedCheckpoint> {
    let (kind, checkpoint) = load_checkpoint_metadata_with_type(fs, &target_dir.join(METADATA))?;
    if !kind.is_savepoint() {
        return Err(invalid("expected savepoint metadata"));
    }
    Ok(checkpoint)
}

/// Delete only the explicitly supplied, verified savepoint directory.
pub fn dispose_savepoint(fs: &dyn FileSystem, target_dir: &FsPath) -> Result<()> {
    load_savepoint(fs, target_dir)?;
    fs.delete(target_dir, true)
}

impl FsCompletedCheckpointStore {
    pub(super) fn contains_savepoint(&self, dir: &FsPath) -> Result<bool> {
        let path = dir.join(METADATA);
        if !self.fs.exists(&path)? {
            return Ok(false);
        }
        match periodic_metadata(self.fs.as_ref(), &path) {
            Ok(checkpoint) => Ok(checkpoint.is_none()),
            Err(e) if invalid_metadata_entry(&e) => Ok(false),
            Err(e) => Err(e),
        }
    }

    /// Atomically publish into a dedicated directory. Files already written
    /// there by the snapshot factory are reused. Other files are copied before
    /// publication so expiring the original checkpoint cannot break restore.
    pub fn save_savepoint(
        &self,
        mut payload: CompletedCheckpointPayload,
        target_dir: &FsPath,
    ) -> Result<StoredCompletedCheckpoint> {
        if payload.job_id != self.job_id {
            return Err(invalid("savepoint belongs to another job"));
        }
        let checkpoints = self.checkpoints.lock();
        check_target(&self.checkpoint_base, target_dir, &checkpoints)?;
        self.fs.mkdirs(target_dir)?;
        if self.fs.exists(&target_dir.join(METADATA))? {
            return Err(invalid("savepoint target already contains metadata"));
        }

        let factory = FsCheckpointStreamFactory::new(
            self.fs.clone(),
            target_dir.clone(),
            target_dir.clone(),
            8192,
            0,
        );
        let mut copies = HashMap::new();
        let result = (|| {
            visit_streams(&mut payload.operator_states, |stream| {
                let StreamStateHandle::File { path, size } = &*stream else {
                    return Ok(());
                };
                if path.as_path().parent() == Some(target_dir.as_path()) {
                    return Ok(());
                }
                let copy = match copies.entry(path.clone()) {
                    Entry::Occupied(entry) => entry.into_mut(),
                    Entry::Vacant(entry) => entry
                        .insert(factory.duplicate_one(stream, CheckpointedStateScope::Exclusive)?),
                };
                if copy.state_size() != *size {
                    return Err(invalid("conflicting sizes for savepoint state file"));
                }
                *stream = copy.clone();
                Ok(())
            })?;
            let (checkpoint, data) = payload.prepare(target_dir, CheckpointType::Savepoint)?;
            self.write_atomic(target_dir, METADATA, &data)?;
            Ok(checkpoint)
        })();
        if result.is_err() {
            for copy in copies.into_values() {
                if let StreamStateHandle::File { path, .. } = copy {
                    let _ = self.fs.delete(&path, false);
                }
            }
        }
        result
    }
}

// A new target may not exist yet, but its parent may be a symlink into chk-N.
fn resolve(path: &FsPath) -> Result<PathBuf> {
    let Some(local) = local_path(path) else {
        return Ok(path.as_path().to_owned());
    };
    let absolute = std::path::absolute(local)?;
    let mut existing = absolute.as_path();
    while let Some(parent) = existing.parent() {
        if existing.try_exists()? {
            break;
        }
        existing = parent;
    }
    let mut resolved = existing.canonicalize()?;
    for component in absolute.strip_prefix(existing).unwrap().components() {
        if component == Component::ParentDir {
            resolved.pop();
        } else {
            resolved.push(component);
        }
    }
    Ok(resolved)
}

// Neither lifecycle may recursively delete a directory owned by the other.
fn check_target(base: &FsPath, target: &FsPath, checkpoints: &Checkpoints) -> Result<()> {
    let base = resolve(base)?;
    let target = resolve(target)?;
    if base.starts_with(&target)
        || target.strip_prefix(&base).is_ok_and(|relative| {
            let mut names = relative.iter();
            names.next().is_some_and(|first| {
                first == INDEX
                    || checkpoint_id(first)
                        .is_some_and(|id| names.next().is_some() || checkpoints.contains_key(&id))
            })
        })
    {
        return Err(RhError::new(
            ErrorCode::Config,
            "overlapping savepoint and checkpoint directories",
        ));
    }
    Ok(())
}

// Keyed handles can be shared with a retained checkpoint. Rewrite private
// copies only, preserving incremental manifests and their logical file names.
pub(crate) fn visit_streams(
    states: &mut OperatorStates,
    mut visit: impl FnMut(&mut StreamStateHandle) -> Result<()>,
) -> Result<()> {
    for state in states
        .values_mut()
        .flat_map(|subtasks| subtasks.values_mut())
    {
        for handle in state
            .managed_operator_state
            .iter_mut()
            .chain(&mut state.raw_operator_state)
        {
            visit(&mut handle.delegate)?;
        }
        for handle in state
            .managed_keyed_state
            .iter_mut()
            .chain(&mut state.raw_keyed_state)
        {
            if let Some(full) = handle.as_key_groups() {
                let mut full = full.clone();
                visit(&mut full.delegate)?;
                *handle = Arc::new(full);
            } else if let Some(remote) = handle.as_incremental_remote() {
                let mut remote = remote.clone();
                visit(&mut remote.meta_state_handle)?;
                for part in remote
                    .shared_state
                    .iter_mut()
                    .chain(&mut remote.private_state)
                {
                    visit(&mut part.handle)?;
                }
                *handle = Arc::new(remote);
            } else {
                return Err(invalid("unsupported keyed state handle"));
            }
        }
        for channel in &mut state.input_channel_state {
            visit(&mut channel.delegate)?;
        }
        for partition in &mut state.result_subpartition_state {
            visit(&mut partition.delegate)?;
        }
    }
    Ok(())
}
