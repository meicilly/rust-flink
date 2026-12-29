use super::{Run, Segments, State};
use crate::format::{
    apply, filename, invalid, Id, Index, Journal, Layout, Location, Part, References, Segment,
};
use flink_core::KeyGroupRange;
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

impl Segments {
    // An upload may finish before a restart and be confirmed afterwards.
    // Only the last segment can be the cut's write batch. Retire a journal
    // value only if it still matches that batch, preserving any later write.
    pub(super) fn recover_cut(
        &self,
        state: &mut State,
        files: &[Part],
        journal: &mut Journal,
    ) -> Result<()> {
        for (offset, part) in files.iter().rev().enumerate() {
            if offset != 0 && state.runs.contains_key(&part.id) {
                continue;
            }
            let bytes = fs::read(self.dir.join(filename(part.id)).as_path())?;
            let Segment::Delta { entries, compacted } =
                Segment::decode(part.id, &bytes, self.layout.range)?
            else {
                continue;
            };
            let mut keys = Vec::new();
            for (key, value) in entries {
                if offset == 0 && journal.get(&key).map(|(_, v)| v) == Some(&value) {
                    journal.remove(&key);
                }
                keys.push(key);
            }
            state.runs.insert(part.id, Run { keys, compacted });
        }
        Ok(())
    }
}

// An explicit rollback replaces live data and the journal. It does not
// subsume other confirmed checkpoints owned by this directory.
fn retained(manifest: &FsPath, layout: Layout) -> Result<Index> {
    if LocalFileSystem.exists(manifest)? {
        let bytes = fs::read(manifest.as_path())?;
        if let Ok((old, mut index, _)) = Index::decode(&bytes, layout.max, layout.range) {
            if old.backend == layout.backend {
                index
                    .checkpoints
                    .retain(|&id, _| Some(id) <= index.confirmed);
                return Ok(index);
            }
        }
    }
    Ok(Index::default())
}

fn read(fs: &dyn FileSystem, stream: &StreamStateHandle) -> Result<Bytes> {
    match stream {
        StreamStateHandle::Inline(bytes) => Ok(bytes.clone()),
        StreamStateHandle::File { path, size } => {
            let mut bytes = Vec::new();
            fs.open(path)?
                .take(size.saturating_add(1))
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != *size {
                return Err(invalid("ForSt checkpoint file size mismatch"));
            }
            Ok(bytes.into())
        }
    }
}

#[derive(Default)]
struct Replay {
    bases: Vec<Arc<dyn KeyedStateHandle>>,
    deltas: Vec<(KeyGroupRange, Vec<(Bytes, Bytes)>)>,
    runs: HashMap<Id, Run>,
    copies: Vec<(Id, Bytes)>,
}

impl Replay {
    fn segment(&mut self, range: KeyGroupRange, id: Id, first: bool, bytes: &[u8]) -> Result<()> {
        match Segment::decode(id, bytes, range)? {
            Segment::Base(handle) if first => self.bases.push(Arc::new(handle)),
            Segment::Base(_) => return Err(invalid("ForSt base must precede deltas")),
            Segment::Delta { entries, compacted } => {
                self.runs.insert(
                    id,
                    Run {
                        keys: entries.iter().map(|(key, _)| key.clone()).collect(),
                        compacted,
                    },
                );
                self.deltas.push((range, entries));
            }
        }
        Ok(())
    }

    fn remote(
        &mut self,
        fs: &dyn FileSystem,
        max: i32,
        handle: &IncrementalRemoteKeyedStateHandle,
        exact: bool,
    ) -> Result<(Layout, Vec<Part>)> {
        let layout = Layout {
            backend: Id::from_bytes(handle.backend_identifier),
            range: handle.range,
            max,
        };
        let ids =
            layout.read_checkpoint(handle.checkpoint_id, &read(fs, &handle.meta_state_handle)?)?;
        let mut parts = HashMap::new();
        for (entries, shared) in [(&handle.shared_state, true), (&handle.private_state, false)] {
            for part in entries {
                if parts
                    .insert(&part.local_path, (&part.handle, shared))
                    .is_some()
                {
                    return Err(invalid("duplicate ForSt segment"));
                }
            }
        }
        let mut files = Vec::new();
        for (position, id) in ids.into_iter().enumerate() {
            // Paths are derived only from checked IDs. The order of handles
            // supplied by the coordinator does not determine replay order.
            let (stream, shared) = parts
                .remove(&filename(id))
                .ok_or_else(|| invalid("missing ForSt segment"))?;
            let bytes = read(fs, stream)?;
            self.segment(layout.range, id, position == 0, &bytes)?;
            if exact {
                self.copies.push((id, bytes));
                let location = if shared {
                    Location::from_stream(stream)
                } else {
                    Location::Local
                };
                files.push(Part { id, location });
            }
        }
        if !parts.is_empty() {
            return Err(invalid("unlisted ForSt segment"));
        }
        Ok((layout, files))
    }
}

pub(super) fn load<K>(
    dir: &FsPath,
    image: &FsPath,
    remote: &dyn FileSystem,
    params: &mut KeyedBackendParameters<K>,
) -> Result<(KeyedStore, Layout, State)> {
    let max = params.max_parallelism;
    let range = params.key_group_range;
    let handles = std::mem::take(&mut params.restore_handles);
    let manifest = dir.join("MANIFEST");
    let reopen = handles.is_empty() && LocalFileSystem.exists(&manifest)?;
    let mut replay = Replay::default();
    let mut layout = Layout {
        backend: Id::new(),
        max,
        range,
    };
    let mut index = Index::default();
    let mut journal = Vec::new();
    let mut rebuild = !handles.is_empty();
    if reopen {
        (layout, index, journal) = Index::decode(&fs::read(manifest.as_path())?, max, range)?;
        for (position, part) in index.live.iter_mut().enumerate() {
            let bytes = fs::read(dir.join(filename(part.id)).as_path())?;
            replay.segment(range, part.id, position == 0, &bytes)?;
            if let Location::File(path, _) = &part.location {
                if !remote.exists(path).unwrap_or(false) {
                    part.location = Location::Local;
                }
            }
        }
    } else {
        let mut groups = HashSet::new();
        for handle in &handles {
            let source = handle.key_group_range();
            let selected = source.intersection(range);
            if selected.is_empty() {
                continue;
            }
            if selected.iter().any(|group| !groups.insert(group)) {
                return Err(invalid("overlapping ForSt restore handles"));
            }
            if let Some(incremental) = handle.as_incremental_remote() {
                let exact = handles.len() == 1 && source == range;
                let (source_layout, files) = replay.remote(remote, max, incremental, exact)?;
                if exact {
                    layout = source_layout;
                    index = retained(&manifest, layout)?;
                    index.live = files.clone();
                    index.prune(&replay.runs);
                    index.confirmed = index.confirmed.max(Some(incremental.checkpoint_id));
                    index.checkpoints.insert(
                        incremental.checkpoint_id,
                        References {
                            files,
                            metadata: Location::from_stream(&incremental.meta_state_handle)
                                .path()
                                .cloned(),
                        },
                    );
                    rebuild = false;
                }
            } else if handle.as_key_groups().is_some() {
                replay.bases.push(handle.clone());
            } else {
                return Err(invalid("unsupported ForSt restore handle"));
            }
        }
    }
    params.restore_handles = replay.bases;
    let mut store = KeyedStore::restore(remote, params)?;
    for (source, entries) in replay.deltas {
        apply(&mut store, source, range, entries)?;
    }
    apply(&mut store, range, range, journal.clone())?;
    if !reopen && handles.is_empty() && LocalFileSystem.exists(image)? {
        store.load_local(&fs::read(image.as_path())?)?;
        rebuild = true;
    }
    if rebuild {
        // Never share a segment containing out-of-range keys after rescaling.
        let id = Id::new();
        replay.copies.push((id, Segment::base(id, &store)?.into()));
        index.live.push(Part {
            id,
            location: Location::Local,
        });
        replay.runs.clear();
    }
    let journal = journal
        .into_iter()
        .map(|(key, value)| (key, (0, value)))
        .collect();
    if !reopen {
        // Validate the entire restore before replacing the local commit point.
        for (id, bytes) in replay.copies {
            LocalFileSystem.atomic_write(&dir.join(filename(id)), &bytes)?;
        }
        LocalFileSystem.atomic_write(&manifest, &index.encode(layout, &journal)?)?;
    }
    Ok((
        store,
        layout,
        State {
            index,
            journal,
            runs: replay.runs,
            ..State::default()
        },
    ))
}
