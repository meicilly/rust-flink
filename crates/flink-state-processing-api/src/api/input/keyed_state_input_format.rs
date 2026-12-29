use crate::api::{
    functions::{KeyedStateContext, KeyedStateEntry, KeyedStateReaderFunction},
    output::SnapshotUtils,
    runtime::OperatorState,
};
use bytes::{Buf, Bytes};
use flink_core::{
    IntSerializer, JobID, KeyGroupRange, KeyGroupRangeAssignment, OperatorID, StateKind,
    SubtaskIndex,
};
use flink_state::{
    storage::{KeyedStore, StateKey},
    AsyncStateBackend, CheckpointType, IncrementalRemoteKeyedStateHandle, KeyGroupsStateHandle,
    KeyedBackendParameters, KeyedStateHandle, MemoryManager, StateBackend, StreamStateHandle,
};
use flink_state_forst::{ForStStateBackend, ForStStorage, LocalForStFactory};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath, LocalFileSystem};
use std::{
    collections::{BTreeMap, HashMap},
    fs,
    io::Read,
    path::PathBuf,
    sync::Arc,
};

/// Offline traversal of FKGS and incremental RocksDB and ForSt snapshots.
pub struct KeyedStateInputFormat;

impl KeyedStateInputFormat {
    pub fn read<Out>(
        operator_id: OperatorID,
        operator: &OperatorState,
        mut function: impl KeyedStateReaderFunction<Out>,
    ) -> Result<Vec<Out>> {
        let mut out = Vec::new();
        if let Some(snapshot) = KeyedSnapshot::restore(operator_id, operator)? {
            snapshot.for_each(|key, context| function.read_key(&key, &context, &mut out))?;
        }
        Ok(out)
    }
}

/// All handles are checked before invoking user code. Both readers and
/// rewrites walk the exact bytes validated by KeyedStore, even for files.
pub(crate) struct KeyedSnapshot {
    pub max_parallelism: i32,
    pub shards: Vec<(SubtaskIndex, Arc<KeyGroupsStateHandle>)>,
    store: KeyedStore,
}

impl KeyedSnapshot {
    pub fn restore(operator_id: OperatorID, operator: &OperatorState) -> Result<Option<Self>> {
        let mut shards = Vec::new();
        let mut incremental = HashMap::new();
        for (&index, subtask) in operator {
            for handle in &subtask.managed_keyed_state {
                if let Some(full) = handle.as_key_groups() {
                    shards.push((
                        index,
                        Arc::new(KeyGroupsStateHandle {
                            range: full.range,
                            offsets: full.offsets.clone(),
                            delegate: StreamStateHandle::Inline(read_stream(&full.delegate)?),
                        }),
                    ));
                } else if let Some(remote) = handle.as_incremental_remote() {
                    let id = (
                        remote.backend_identifier,
                        remote.checkpoint_id,
                        remote.range,
                    );
                    let (first, owners) = incremental
                        .entry(id)
                        .or_insert_with(|| (remote, Vec::new()));
                    if !same_files(first, remote) {
                        return Err(invalid("conflicting incremental checkpoint references"));
                    }
                    owners.push(index);
                } else {
                    return Err(invalid("unsupported managed keyed state handle"));
                }
            }
        }
        for (remote, mut owners) in incremental.into_values() {
            let full = Arc::new(materialize(operator_id, remote)?);
            if owners.len() == 1 {
                shards.push((owners[0], full));
                continue;
            }
            // Incremental handles are indivisible. During rescaling the runtime
            // assigns the same files to every overlapping subtask. Intersect
            // the canonical image only after replaying the manifest once.
            let max = full_parallelism(&full)?;
            owners.sort_unstable();
            let mut next = remote.range.start();
            for owner in owners {
                let range = KeyGroupRangeAssignment::compute_key_group_range_for_operator_index(
                    max,
                    operator.len() as i32,
                    owner.0 as i32,
                )?;
                let selected = full
                    .clone()
                    .intersection(range)
                    .and_then(|handle| handle.as_key_groups().cloned())
                    .ok_or_else(|| invalid("incremental handle outside assigned range"))?;
                if selected.range.start() != next {
                    return Err(invalid("incomplete or overlapping incremental assignment"));
                }
                next = selected.range.end() + 1;
                shards.push((owner, Arc::new(selected)));
            }
            if next != remote.range.end() + 1 {
                return Err(invalid("incomplete incremental assignment"));
            }
        }
        shards.sort_unstable_by_key(|(_, handle)| handle.range.start());
        let Some((_, first)) = shards.first() else {
            return Ok(None);
        };

        let max_parallelism = full_parallelism(first)?;
        let mut params = parameters(
            operator_id,
            max_parallelism,
            KeyGroupRange::new(0, max_parallelism - 1)?,
        );
        for (_, handle) in &shards {
            if handle.range.is_empty() || handle.range.end() >= max_parallelism {
                return Err(invalid("handle outside snapshot key-group range"));
            }
            params.restore_handles.push(handle.clone());
        }
        let store = KeyedStore::restore(&LocalFileSystem, &params)?;
        Ok(Some(Self {
            max_parallelism,
            shards,
            store,
        }))
    }

    pub fn for_each(
        mut self,
        mut visit: impl FnMut(Bytes, KeyedStateContext) -> Result<()>,
    ) -> Result<()> {
        for (_, handle) in self.shards {
            let bytes = read_stream(&handle.delegate)?;
            for (group, &offset) in handle.range.iter().zip(&handle.offsets) {
                let records = bytes.get(offset as usize..).ok_or_else(truncated)?;
                for (key, entries) in group_entries(&mut self.store, group, records)? {
                    visit(
                        key,
                        KeyedStateContext {
                            key_group: group,
                            entries,
                        },
                    )?;
                }
            }
        }
        Ok(())
    }
}

fn full_parallelism(handle: &KeyGroupsStateHandle) -> Result<i32> {
    // An intersected handle may cover only a subset of the original range.
    let bytes = read_stream(&handle.delegate)?;
    let mut header = bytes
        .strip_prefix(b"FKGS\0\0\0\x01")
        .ok_or_else(|| invalid("expected FKGS version 1"))?;
    let max = header.try_get_i32().map_err(|_| truncated())?;
    KeyGroupRangeAssignment::check_parallelism_preconditions(max)?;
    Ok(max)
}

fn same_files(
    a: &IncrementalRemoteKeyedStateHandle,
    b: &IncrementalRemoteKeyedStateHandle,
) -> bool {
    fn same_stream(a: &StreamStateHandle, b: &StreamStateHandle) -> bool {
        match (a, b) {
            (StreamStateHandle::Inline(a), StreamStateHandle::Inline(b)) => a == b,
            (
                StreamStateHandle::File { path: a, size: x },
                StreamStateHandle::File { path: b, size: y },
            ) => a == b && x == y,
            _ => false,
        }
    }
    std::ptr::eq(a, b)
        || (same_stream(&a.meta_state_handle, &b.meta_state_handle)
            && [&a.shared_state, &a.private_state]
                .into_iter()
                .zip([&b.shared_state, &b.private_state])
                .all(|(left, right)| {
                    left.len() == right.len()
                        && left.iter().zip(right).all(|(l, r)| {
                            l.local_path == r.local_path && same_stream(&l.handle, &r.handle)
                        })
                }))
}

// Restore and snapshot operate on serialized cells. Neither selects a current
// key, so the backend's required key serializer is never used for the data.
pub(crate) fn parameters(
    operator_id: OperatorID,
    max_parallelism: i32,
    key_group_range: KeyGroupRange,
) -> KeyedBackendParameters<i32> {
    KeyedBackendParameters {
        operator_id,
        max_parallelism,
        key_group_range,
        key_serializer: Arc::new(IntSerializer),
        memory_manager: Arc::new(MemoryManager::new(0)),
        restore_handles: Vec::new(),
    }
}

struct RestoreDirectory(PathBuf);

impl Drop for RestoreDirectory {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn materialize(
    operator_id: OperatorID,
    remote: &IncrementalRemoteKeyedStateHandle,
) -> Result<KeyGroupsStateHandle> {
    // Both v1 manifests start with magic, a 16-byte backend ID and max
    // parallelism. Delegate all validation, file ordering, base/delta replay
    // and tombstone handling to the backend that wrote the manifest.
    let meta = read_stream(&remote.meta_state_handle)?;
    let (magic, rest) = meta.split_first_chunk::<4>().ok_or_else(truncated)?;
    let mut layout = rest.get(16..).ok_or_else(truncated)?;
    let max = layout.try_get_i32().map_err(|_| truncated())?;
    let mut params = parameters(operator_id, max, remote.range);
    params.validate()?;
    params
        .restore_handles
        .push(Arc::new(IncrementalRemoteKeyedStateHandle {
            meta_state_handle: StreamStateHandle::Inline(meta.clone()),
            ..remote.clone()
        }));

    // A fresh directory prevents local recovery from seeing or replacing a
    // running backend's data. Only checked backend-generated filenames enter it.
    let path = std::env::temp_dir().join(format!("flink-offline-{}", JobID::new()));
    fs::create_dir(&path)?;
    let scratch = RestoreDirectory(path);
    let barrier = SnapshotUtils::barrier();
    let factory = SnapshotUtils::inline_factory();
    let snapshot = match magic {
        b"RKM1" => {
            let mut backend = RocksDBStateBackend::embedded(RocksDBOptions {
                local_db_paths: vec![scratch.0.clone()],
                ..Default::default()
            })
            .create_keyed_state_backend(params)?;
            backend.snapshot_with_type(barrier, CheckpointType::Savepoint, factory)
        }
        b"FSC1" => {
            let mut backend = ForStStateBackend {
                storage: ForStStorage {
                    local_base_path: FsPath::new(&scratch.0),
                    remote_base_path: FsPath::new(&scratch.0).join("remote"),
                    remote_fs: Arc::new(LocalFileSystem),
                },
                memory: Default::default(),
                factory: LocalForStFactory,
            }
            .create_async_keyed_state_backend(params)?;
            backend.snapshot_with_type(barrier, CheckpointType::Savepoint, factory)
        }
        _ => return Err(invalid("unsupported incremental checkpoint manifest")),
    };
    SnapshotUtils::finish(snapshot)?
        .and_then(|handle| handle.as_key_groups().cloned())
        .ok_or_else(|| invalid("backend did not produce a canonical savepoint"))
}

fn read_stream(handle: &StreamStateHandle) -> Result<Bytes> {
    match handle {
        StreamStateHandle::Inline(data) => Ok(data.clone()),
        StreamStateHandle::File { path, size } => {
            let mut bytes = Vec::new();
            LocalFileSystem
                .open(path)?
                .take(size.saturating_add(1))
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != *size {
                return Err(invalid("keyed state file size mismatch"));
            }
            Ok(bytes.into())
        }
    }
}

// KeyedStore validates the CRC, selected ranges, group boundaries, offsets
// and records but exposes no key iterator. Walk just the FKGS v1 framing of
// each validated group, taking the actual cell contents from the restored store.
fn group_entries(
    store: &mut KeyedStore,
    group: i32,
    mut input: &[u8],
) -> Result<BTreeMap<Bytes, Vec<KeyedStateEntry>>> {
    let mut keys = BTreeMap::<Bytes, Vec<KeyedStateEntry>>::new();
    for _ in 0..input.try_get_u32().map_err(|_| truncated())? {
        let name: Arc<str> = std::str::from_utf8(field(&mut input)?)
            .map_err(|_| invalid("invalid keyed state name"))?
            .into();
        let kind = match input.try_get_u8().map_err(|_| truncated())? {
            0 => StateKind::Value,
            1 => StateKind::List,
            2 => StateKind::Map,
            3 => StateKind::Reducing,
            4 => StateKind::Aggregating,
            _ => return Err(invalid("unknown keyed state kind")),
        };
        let key = Bytes::copy_from_slice(field(&mut input)?);
        let namespace = Bytes::copy_from_slice(field(&mut input)?);
        let state_key = StateKey {
            name: name.clone(),
            key: key.clone(),
            namespace: namespace.clone(),
        };
        let data = store.with_cell(group, state_key, |cell| Ok(cell.clone()))?;
        keys.entry(key).or_default().push(KeyedStateEntry {
            name,
            namespace,
            kind,
            data,
        });

        let count = match kind {
            StateKind::List | StateKind::Map => input.try_get_u32().map_err(|_| truncated())?,
            _ => 1,
        };
        for _ in 0..count {
            if kind == StateKind::Map {
                field(&mut input)?;
            }
            field(&mut input)?;
        }
    }
    Ok(keys)
}

fn field<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = input.try_get_u32().map_err(|_| truncated())? as usize;
    let (field, rest) = input.split_at_checked(len).ok_or_else(truncated)?;
    *input = rest;
    Ok(field)
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

fn truncated() -> RhError {
    invalid("truncated keyed state snapshot")
}
