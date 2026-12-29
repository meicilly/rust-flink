use super::{filename, Run, MANIFEST};
use crate::format::{apply, invalid, Batch, Entries, Handles, Location, Manifest, Segment};
use flink_core::{KeyGroupRange, OperatorID};
use flink_state::{
    storage::KeyedStore, Bytes, IncrementalRemoteKeyedStateHandle, KeyedBackendParameters,
    KeyedStateHandle, StreamStateHandle,
};
use rh_common_error::Result;
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    collections::{HashMap, HashSet},
    fs,
    io::Read,
    sync::Arc,
};

pub(super) struct Restored {
    pub store: KeyedStore,
    pub manifest: Manifest,
    pub dirty: Batch,
    pub shared: Handles,
    pub runs: HashMap<OperatorID, Run>,
    pub publish: bool,
}

fn read(handle: &StreamStateHandle) -> Result<Bytes> {
    match handle {
        StreamStateHandle::Inline(bytes) => Ok(bytes.clone()),
        StreamStateHandle::File { path, size } => {
            let mut bytes = Vec::new();
            LocalFileSystem
                .open(path)?
                .take(size.saturating_add(1))
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != *size {
                return Err(invalid("checkpoint file size mismatch"));
            }
            Ok(bytes.into())
        }
    }
}

#[derive(Default)]
struct Replay {
    bases: Vec<Arc<dyn KeyedStateHandle>>,
    deltas: Vec<(KeyGroupRange, Entries)>,
    runs: HashMap<OperatorID, Run>,
    shared: Handles,
}

impl Replay {
    fn segment(&mut self, manifest: &Manifest, id: OperatorID, bytes: &[u8]) -> Result<()> {
        match Segment::decode(id, bytes, manifest.range)? {
            Segment::Base(full) => {
                if manifest.files.first() != Some(&id) {
                    return Err(invalid("base image must be the first SST"));
                }
                self.bases.push(Arc::new(full));
            }
            Segment::Delta { entries, compacted } => {
                self.runs.insert(
                    id,
                    Run {
                        keys: entries.iter().map(|(key, _)| key.clone()).collect(),
                        compacted,
                    },
                );
                self.deltas.push((manifest.range, entries));
            }
        }
        Ok(())
    }

    fn remote(
        &mut self,
        handle: &IncrementalRemoteKeyedStateHandle,
        max: i32,
        copy_to: Option<&FsPath>,
    ) -> Result<Manifest> {
        let (manifest, journal, locations) =
            Manifest::decode(&read(&handle.meta_state_handle)?, max, handle.range)?;
        if *manifest.backend.as_bytes() != handle.backend_identifier
            || manifest.checkpoint != handle.checkpoint_id
            || !journal.is_empty()
            || !locations.is_empty()
        {
            return Err(invalid("incremental checkpoint metadata mismatch"));
        }
        let mut parts = HashMap::new();
        for (items, shared) in [(&handle.shared_state, true), (&handle.private_state, false)] {
            for part in items {
                if parts
                    .insert(&part.local_path, (&part.handle, shared))
                    .is_some()
                {
                    return Err(invalid("duplicate SST in checkpoint"));
                }
            }
        }
        // Only locally generated names derived from the checked manifest are
        // used as paths. Handle order is immaterial, manifest order is not.
        for &id in &manifest.files {
            let name = filename(id);
            let (stream, shared) = parts
                .remove(&name)
                .ok_or_else(|| invalid("missing checkpoint SST"))?;
            let bytes = read(stream)?;
            self.segment(&manifest, id, &bytes)?;
            if let Some(dir) = copy_to {
                LocalFileSystem.atomic_write(&dir.join(name), &bytes)?;
                if shared {
                    self.shared.insert(id, stream.clone());
                }
            }
        }
        if !parts.is_empty() {
            return Err(invalid("unlisted SST in checkpoint"));
        }
        Ok(manifest)
    }
}

pub(super) fn load<K>(dir: &FsPath, params: &mut KeyedBackendParameters<K>) -> Result<Restored> {
    let range = params.key_group_range;
    let max = params.max_parallelism;
    let handles = std::mem::take(&mut params.restore_handles);
    let mut manifest = Manifest {
        backend: OperatorID::new(),
        max_parallelism: max,
        range,
        checkpoint: 0,
        files: Vec::new(),
    };
    let mut journal = Vec::new();
    let mut replay = Replay::default();
    let local_path = dir.join(MANIFEST);
    let reopen = handles.is_empty() && LocalFileSystem.exists(&local_path)?;
    let mut rebuild = !handles.is_empty();
    if reopen {
        let mut locations;
        (manifest, journal, locations) =
            Manifest::decode(&fs::read(local_path.as_path())?, max, range)?;
        for &id in &manifest.files {
            let bytes = fs::read(dir.join(filename(id)).as_path())?;
            replay.segment(&manifest, id, &bytes)?;
            let handle = match locations.remove(&id) {
                Some(Location::Inline) => StreamStateHandle::Inline(bytes.into()),
                Some(Location::File(path)) if LocalFileSystem.exists(&path).unwrap_or(false) => {
                    StreamStateHandle::File {
                        path,
                        size: bytes.len() as u64,
                    }
                }
                _ => continue,
            };
            replay.shared.insert(id, handle);
        }
    } else {
        let mut owned = HashSet::new();
        for handle in &handles {
            let source = handle.key_group_range();
            let selected = range.intersection(source);
            if selected.is_empty() {
                continue;
            }
            if selected.iter().any(|group| !owned.insert(group)) {
                return Err(invalid("overlapping key-group restore handles"));
            }
            if let Some(remote) = handle.as_incremental_remote() {
                let exact = handles.len() == 1 && range == source;
                let restored = replay.remote(remote, max, exact.then_some(dir))?;
                if exact {
                    manifest = restored;
                    rebuild = false;
                }
            } else if handle.as_key_groups().is_some() {
                replay.bases.push(handle.clone());
            } else {
                return Err(invalid("unsupported keyed state handle"));
            }
        }
    }

    // KeyedStore validates FKGS offsets, CRC, state kinds and intersections.
    params.restore_handles = replay.bases;
    let mut store = KeyedStore::restore(&LocalFileSystem, params)?;
    for (source, entries) in replay.deltas {
        apply(&mut store, source, range, entries)?;
    }
    apply(&mut store, range, range, journal.clone())?;
    if rebuild {
        // A resized image must not retain segments containing unowned keys.
        let id = OperatorID::new();
        LocalFileSystem.atomic_write(&dir.join(filename(id)), &Segment::base(id, &store)?)?;
        manifest.files.push(id);
        replay.runs.clear();
    }
    Ok(Restored {
        store,
        manifest,
        dirty: journal
            .into_iter()
            .map(|(key, value)| (key, (0, value)))
            .collect(),
        shared: replay.shared,
        runs: replay.runs,
        publish: !reopen,
    })
}
