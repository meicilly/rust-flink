//! Completed checkpoints for a job-specific filesystem location.
mod savepoint;
pub(crate) use savepoint::visit_streams;
pub use savepoint::{dispose_savepoint, load_savepoint};

use crate::{
    filesystem::{local_path, sweep_checkpoint_temps, TempPath},
    storage::{header, invalid, put_bytes, put_len, seal, versioned_header, Reader},
    ChannelStateHandle, DistributionMode, HandleAndLocalPath, IncrementalRemoteKeyedStateHandle,
    KeyGroupsStateHandle, KeyedStateHandle, OperatorStateHandle, OperatorSubtaskState,
    StateMetaInfo, StreamStateHandle,
};
use bytes::Bytes;
use flink_core::{JobID, KeyGroupRange, OperatorID, SubtaskIndex};
use flink_network::{InputChannelInfo, ResultSubpartitionInfo};
use parking_lot::Mutex;
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::{FileSystem, FsPath};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    hash::Hash,
    io::{self, Read, Write},
    sync::Arc,
};
#[cfg(unix)]
use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

pub(crate) const METADATA_MAGIC: &[u8; 4] = b"FCPM";
const TYPED_METADATA_VERSION: u32 = 2;
const INDEX_MAGIC: &[u8; 4] = b"FCPI";
pub(crate) const METADATA: &str = "_metadata";
const INDEX: &str = "_index";

pub type OperatorStates = HashMap<OperatorID, HashMap<SubtaskIndex, OperatorSubtaskState>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CheckpointType {
    #[default]
    Checkpoint,
    Savepoint,
}

impl CheckpointType {
    pub fn is_savepoint(&self) -> bool {
        matches!(self, Self::Savepoint)
    }
}

/// State supplied by the coordinator before the store assigns a location.
#[derive(Debug, Clone)]
pub struct CompletedCheckpointPayload {
    pub job_id: JobID,
    pub checkpoint_id: u64,
    pub timestamp: i64,
    pub completion_timestamp: i64,
    pub operator_states: OperatorStates,
}

#[derive(Debug, Clone)]
pub struct StoredCompletedCheckpoint {
    pub job_id: JobID,
    pub checkpoint_id: u64,
    pub timestamp: i64,
    pub completion_timestamp: i64,
    pub operator_states: OperatorStates,
    pub metadata_handle: StreamStateHandle,
    pub external_pointer: String,
}

// Sort maps for reproducible metadata. Lists preserve the order of the handles.
pub(crate) fn sorted<K: Ord, V>(map: &HashMap<K, V>) -> Vec<(&K, &V)> {
    let mut entries: Vec<_> = map.iter().collect();
    entries.sort_unstable_by_key(|(key, _)| *key);
    entries
}

fn read_map<K: Eq + Hash, V>(
    input: &mut Reader<'_>,
    read: impl Fn(&mut Reader<'_>) -> Result<(K, V)>,
) -> Result<HashMap<K, V>> {
    let mut map = HashMap::new();
    for _ in 0..input.u32()? {
        let (key, value) = read(input)?;
        if map.insert(key, value).is_some() {
            return Err(invalid("duplicate key in checkpoint metadata"));
        }
    }
    Ok(map)
}

fn put_list<T>(
    out: &mut Vec<u8>,
    items: &[T],
    put: impl Fn(&mut Vec<u8>, &T) -> Result<()>,
) -> Result<()> {
    put_len(out, items.len())?;
    for item in items {
        put(out, item)?;
    }
    Ok(())
}

fn read_list<T>(
    input: &mut Reader<'_>,
    read: impl Fn(&mut Reader<'_>) -> Result<T>,
) -> Result<Vec<T>> {
    (0..input.u32()?).map(|_| read(input)).collect()
}

fn put_offsets(out: &mut Vec<u8>, offsets: &[u64]) -> Result<()> {
    put_len(out, offsets.len())?;
    for offset in offsets {
        out.extend(offset.to_be_bytes());
    }
    Ok(())
}

fn read_offsets(input: &mut Reader<'_>) -> Result<Vec<u64>> {
    read_list(input, |r| r.u64())
}

fn path_str(path: &FsPath) -> Result<&str> {
    path.as_path()
        .to_str()
        .ok_or_else(|| invalid("checkpoint pointer is not UTF-8"))
}

fn put_stream(out: &mut Vec<u8>, handle: &StreamStateHandle) -> Result<()> {
    match handle {
        StreamStateHandle::Inline(data) => {
            out.push(0);
            put_bytes(out, data)?;
        }
        StreamStateHandle::File { path, size } => {
            out.push(1);
            #[cfg(unix)]
            put_bytes(out, path.as_path().as_os_str().as_bytes())?;
            #[cfg(not(unix))]
            put_bytes(out, path_str(path)?.as_bytes())?;
            out.extend(size.to_be_bytes());
        }
    }
    Ok(())
}

fn read_stream(input: &mut Reader<'_>) -> Result<StreamStateHandle> {
    match input.byte()? {
        0 => Ok(StreamStateHandle::Inline(Bytes::copy_from_slice(
            input.bytes()?,
        ))),
        1 => {
            #[cfg(unix)]
            let path = FsPath::new(OsStr::from_bytes(input.bytes()?));
            #[cfg(not(unix))]
            let path = FsPath::new(input.name()?);
            Ok(StreamStateHandle::File {
                path,
                size: input.u64()?,
            })
        }
        _ => Err(invalid("unknown stream handle")),
    }
}

fn put_operator(out: &mut Vec<u8>, handle: &OperatorStateHandle) -> Result<()> {
    let states = &handle.state_name_to_partition_offsets;
    put_len(out, states.len())?;
    for (name, meta) in sorted(states) {
        put_bytes(out, name.as_bytes())?;
        out.push(match meta.distribution_mode {
            DistributionMode::SplitDistribute => 0,
            DistributionMode::Union => 1,
            DistributionMode::Broadcast => 2,
        });
        put_offsets(out, &meta.offsets)?;
    }
    put_stream(out, &handle.delegate)
}

fn read_operator(input: &mut Reader<'_>) -> Result<OperatorStateHandle> {
    let state_name_to_partition_offsets = read_map(input, |r| {
        let name = r.name()?.to_owned();
        let distribution_mode = match r.byte()? {
            0 => DistributionMode::SplitDistribute,
            1 => DistributionMode::Union,
            2 => DistributionMode::Broadcast,
            _ => return Err(invalid("unknown operator distribution mode")),
        };
        Ok((
            name,
            StateMetaInfo {
                distribution_mode,
                offsets: read_offsets(r)?,
            },
        ))
    })?;
    Ok(OperatorStateHandle {
        state_name_to_partition_offsets,
        delegate: read_stream(input)?,
    })
}

fn put_part(out: &mut Vec<u8>, part: &HandleAndLocalPath) -> Result<()> {
    put_stream(out, &part.handle)?;
    put_bytes(out, part.local_path.as_bytes())
}

fn read_part(input: &mut Reader<'_>) -> Result<HandleAndLocalPath> {
    Ok(HandleAndLocalPath {
        handle: read_stream(input)?,
        local_path: input.name()?.to_owned(),
    })
}

fn put_keyed(out: &mut Vec<u8>, handle: &Arc<dyn KeyedStateHandle>) -> Result<()> {
    let range = handle.key_group_range();
    out.extend(range.start().to_be_bytes());
    out.extend(range.end().to_be_bytes());
    if let Some(full) = handle.as_key_groups() {
        out.push(0);
        put_offsets(out, &full.offsets)?;
        put_stream(out, &full.delegate)?;
    } else if let Some(remote) = handle.as_incremental_remote() {
        out.push(1);
        out.extend(remote.backend_identifier);
        out.extend(remote.checkpoint_id.to_be_bytes());
        put_list(out, &remote.shared_state, put_part)?;
        put_list(out, &remote.private_state, put_part)?;
        put_stream(out, &remote.meta_state_handle)?;
        out.extend(remote.persisted_size_of_this_checkpoint.to_be_bytes());
    } else {
        return Err(invalid("unsupported keyed state handle"));
    }
    Ok(())
}

fn read_keyed(input: &mut Reader<'_>) -> Result<Arc<dyn KeyedStateHandle>> {
    let range = match (input.u32()? as i32, input.u32()? as i32) {
        (0, -1) => KeyGroupRange::EMPTY,
        (start, end) => KeyGroupRange::new(start, end)
            .map_err(|_| invalid("invalid checkpoint key-group range"))?,
    };
    match input.byte()? {
        0 => Ok(Arc::new(KeyGroupsStateHandle {
            range,
            offsets: read_offsets(input)?,
            delegate: read_stream(input)?,
        })),
        1 => Ok(Arc::new(IncrementalRemoteKeyedStateHandle {
            range,
            backend_identifier: input.array()?,
            checkpoint_id: input.u64()?,
            shared_state: read_list(input, read_part)?,
            private_state: read_list(input, read_part)?,
            meta_state_handle: read_stream(input)?,
            persisted_size_of_this_checkpoint: input.u64()?,
        })),
        _ => Err(invalid("unknown keyed state handle")),
    }
}

fn put_channels<I>(
    out: &mut Vec<u8>,
    channels: &[ChannelStateHandle<I>],
    indices: impl Fn(&I) -> (u32, u32),
) -> Result<()> {
    put_list(out, channels, |out, channel| {
        let (first, second) = indices(&channel.info);
        out.extend(channel.subtask_index.0.to_be_bytes());
        out.extend(first.to_be_bytes());
        out.extend(second.to_be_bytes());
        put_stream(out, &channel.delegate)?;
        put_offsets(out, &channel.offsets)?;
        out.extend(channel.size.to_be_bytes());
        Ok(())
    })
}

fn read_channels<I>(
    input: &mut Reader<'_>,
    info: impl Fn(u32, u32) -> I,
) -> Result<Vec<ChannelStateHandle<I>>> {
    read_list(input, |r| {
        Ok(ChannelStateHandle {
            subtask_index: SubtaskIndex(r.u32()?),
            info: info(r.u32()?, r.u32()?),
            delegate: read_stream(r)?,
            offsets: read_offsets(r)?,
            size: r.u64()?,
        })
    })
}

fn metadata_body(checkpoint: &StoredCompletedCheckpoint, kind: CheckpointType) -> Result<Vec<u8>> {
    // Keep periodic checkpoints byte-compatible with v1. In v2 the type byte
    // follows the version and is covered by the same CRC as the state.
    let mut out = match kind {
        CheckpointType::Checkpoint => header(METADATA_MAGIC),
        CheckpointType::Savepoint => {
            let mut out = versioned_header(METADATA_MAGIC, TYPED_METADATA_VERSION);
            out.push(1);
            out
        }
    };
    out.extend(checkpoint.job_id.as_bytes());
    out.extend(checkpoint.checkpoint_id.to_be_bytes());
    out.extend(checkpoint.timestamp.to_be_bytes());
    out.extend(checkpoint.completion_timestamp.to_be_bytes());
    put_len(&mut out, checkpoint.operator_states.len())?;
    for (operator, subtasks) in sorted(&checkpoint.operator_states) {
        out.extend(operator.as_bytes());
        put_len(&mut out, subtasks.len())?;
        for (index, state) in sorted(subtasks) {
            out.extend(index.0.to_be_bytes());
            put_list(&mut out, &state.managed_operator_state, put_operator)?;
            put_list(&mut out, &state.raw_operator_state, put_operator)?;
            put_list(&mut out, &state.managed_keyed_state, put_keyed)?;
            put_list(&mut out, &state.raw_keyed_state, put_keyed)?;
            put_channels(&mut out, &state.input_channel_state, |i| {
                (i.gate_index, i.channel_index)
            })?;
            put_channels(&mut out, &state.result_subpartition_state, |i| {
                (i.partition_index, i.subpartition_index)
            })?;
        }
    }
    put_bytes(&mut out, checkpoint.external_pointer.as_bytes())?;
    put_stream(&mut out, &checkpoint.metadata_handle)?;
    Ok(out)
}

pub fn encode_checkpoint_metadata(checkpoint: &StoredCompletedCheckpoint) -> Result<Vec<u8>> {
    encode_checkpoint_metadata_with_type(checkpoint, CheckpointType::Checkpoint)
}

/// Encode a v1 checkpoint or a typed v2 savepoint, including the CRC32.
pub fn encode_checkpoint_metadata_with_type(
    checkpoint: &StoredCompletedCheckpoint,
    kind: CheckpointType,
) -> Result<Vec<u8>> {
    let mut out = metadata_body(checkpoint, kind)?;
    seal(&mut out);
    Ok(out)
}

pub fn decode_checkpoint_metadata(bytes: &[u8]) -> Result<StoredCompletedCheckpoint> {
    decode_checkpoint_metadata_with_type(bytes).map(|(_, checkpoint)| checkpoint)
}

/// Return the persisted type separately so existing checkpoint literals remain valid.
pub fn decode_checkpoint_metadata_with_type(
    bytes: &[u8],
) -> Result<(CheckpointType, StoredCompletedCheckpoint)> {
    let (version, mut input) = Reader::checked_versioned(bytes, METADATA_MAGIC)?;
    let kind = match version {
        1 => CheckpointType::Checkpoint,
        TYPED_METADATA_VERSION => match input.byte()? {
            0 => CheckpointType::Checkpoint,
            1 => CheckpointType::Savepoint,
            _ => return Err(invalid("unknown checkpoint type")),
        },
        _ => return Err(invalid("unsupported checkpoint metadata version")),
    };
    let checkpoint = StoredCompletedCheckpoint {
        job_id: JobID::from_bytes(input.array()?),
        checkpoint_id: input.u64()?,
        timestamp: i64::from_be_bytes(input.array()?),
        completion_timestamp: i64::from_be_bytes(input.array()?),
        operator_states: read_map(&mut input, |r| {
            let operator = OperatorID::from_bytes(r.array()?);
            let subtasks = read_map(r, |r| {
                let index = SubtaskIndex(r.u32()?);
                let state = OperatorSubtaskState {
                    managed_operator_state: read_list(r, read_operator)?,
                    raw_operator_state: read_list(r, read_operator)?,
                    managed_keyed_state: read_list(r, read_keyed)?,
                    raw_keyed_state: read_list(r, read_keyed)?,
                    input_channel_state: read_channels(r, |gate_index, channel_index| {
                        InputChannelInfo {
                            gate_index,
                            channel_index,
                        }
                    })?,
                    result_subpartition_state: read_channels(
                        r,
                        |partition_index, subpartition_index| ResultSubpartitionInfo {
                            partition_index,
                            subpartition_index,
                        },
                    )?,
                };
                Ok((index, state))
            })?;
            Ok((operator, subtasks))
        })?,
        external_pointer: input.name()?.to_owned(),
        metadata_handle: read_stream(&mut input)?,
    };
    input.finish()?;
    Ok((kind, checkpoint))
}

fn read_file(fs: &dyn FileSystem, path: &FsPath) -> Result<Vec<u8>> {
    let mut data = Vec::new();
    fs.open(path)?.read_to_end(&mut data)?;
    Ok(data)
}

/// Load a checkpoint from its `_metadata` file.
pub fn load_checkpoint_metadata(
    fs: &dyn FileSystem,
    path: &FsPath,
) -> Result<StoredCompletedCheckpoint> {
    load_checkpoint_metadata_with_type(fs, path).map(|(_, checkpoint)| checkpoint)
}

/// Load and CRC-check the type and contents of a checkpoint or savepoint.
pub fn load_checkpoint_metadata_with_type(
    fs: &dyn FileSystem,
    path: &FsPath,
) -> Result<(CheckpointType, StoredCompletedCheckpoint)> {
    decode_checkpoint_metadata_with_type(&read_file(fs, path)?)
}

// A directory named chk-<id> can be an explicit savepoint target. Leave it
// alone if the typed envelope is damaged and ownership cannot be established.
// Normal loads always report the decoding error.
fn periodic_metadata(
    fs: &dyn FileSystem,
    path: &FsPath,
) -> Result<Option<StoredCompletedCheckpoint>> {
    let bytes = read_file(fs, path)?;
    match decode_checkpoint_metadata_with_type(&bytes) {
        Ok((CheckpointType::Checkpoint, checkpoint)) => Ok(Some(checkpoint)),
        Ok((CheckpointType::Savepoint, _)) => Ok(None),
        Err(_) if bytes.starts_with(&versioned_header(METADATA_MAGIC, TYPED_METADATA_VERSION)) => {
            Ok(None)
        }
        Err(e) => Err(e),
    }
}

impl CompletedCheckpointPayload {
    pub(crate) fn prepare(
        self,
        dir: &FsPath,
        kind: CheckpointType,
    ) -> Result<(StoredCompletedCheckpoint, Vec<u8>)> {
        let mut checkpoint = StoredCompletedCheckpoint {
            job_id: self.job_id,
            checkpoint_id: self.checkpoint_id,
            timestamp: self.timestamp,
            completion_timestamp: self.completion_timestamp,
            operator_states: self.operator_states,
            metadata_handle: StreamStateHandle::File {
                path: dir.join(METADATA),
                size: 0,
            },
            external_pointer: path_str(dir)?.to_owned(),
        };
        let mut data = metadata_body(&checkpoint, kind)?;
        // The file handle ends the body. Fill in its own size, including the CRC,
        // without encoding all the operator states twice.
        if let StreamStateHandle::File { size, .. } = &mut checkpoint.metadata_handle {
            *size = data.len() as u64 + 4;
            *data.last_chunk_mut::<8>().unwrap() = size.to_be_bytes();
        }
        seal(&mut data);
        Ok((checkpoint, data))
    }
}

fn decode_index(data: &[u8], job_id: JobID) -> Result<Vec<u64>> {
    let mut input = Reader::checked(data, INDEX_MAGIC)?;
    if JobID::from_bytes(input.array()?) != job_id {
        return Err(invalid("checkpoint index belongs to another job"));
    }
    let ids = read_offsets(&mut input)?;
    input.finish()?;
    Ok(ids)
}

// A stale index can point at a missing directory or one with the wrong
// layout. Propagate other I/O failures to keep the index intact on a retry.
fn invalid_metadata_entry(error: &RhError) -> bool {
    error.code == ErrorCode::Checkpoint
        || std::error::Error::source(error)
            .and_then(|source| source.downcast_ref::<io::Error>())
            .is_some_and(|e| {
                matches!(
                    e.kind(),
                    io::ErrorKind::NotFound
                        | io::ErrorKind::NotADirectory
                        | io::ErrorKind::IsADirectory
                )
            })
}

type Checkpoints = BTreeMap<u64, Arc<StoredCompletedCheckpoint>>;

/// Completed checkpoints for one job. The lock covers publication and deletion
/// as well as the map, so cleanup cannot race a checkpoint being committed.
pub struct FsCompletedCheckpointStore {
    fs: Arc<dyn FileSystem>,
    checkpoint_base: FsPath,
    job_id: JobID,
    max_retained: usize,
    checkpoints: Mutex<Checkpoints>,
}

impl FsCompletedCheckpointStore {
    pub fn new(
        fs: Arc<dyn FileSystem>,
        checkpoint_base: FsPath,
        job_id: JobID,
        max_retained: usize,
    ) -> Result<Self> {
        if max_retained == 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "must retain at least one checkpoint",
            ));
        }
        fs.mkdirs(&checkpoint_base)?;
        let store = Self {
            fs,
            checkpoint_base,
            job_id,
            max_retained,
            checkpoints: Mutex::default(),
        };
        store.recover()?;
        Ok(store)
    }

    fn checkpoint_dir(&self, id: u64) -> FsPath {
        self.checkpoint_base.join(format!("chk-{id}"))
    }

    fn write_atomic(&self, dir: &FsPath, name: &str, data: &[u8]) -> Result<()> {
        let temp = TempPath::new(dir);
        let mut stream = self.fs.create(&temp, false)?;
        let result = (|| {
            stream.write_all(data)?;
            stream.sync()?;
            drop(stream);
            self.fs.rename(&temp, &dir.join(name))
        })();
        if result.is_err() {
            let _ = self.fs.delete(&temp, false);
        }
        result
    }

    fn write_index(&self, checkpoints: &Checkpoints) -> Result<()> {
        let mut data = header(INDEX_MAGIC);
        data.extend(self.job_id.as_bytes());
        put_len(&mut data, checkpoints.len())?;
        for id in checkpoints.keys() {
            data.extend(id.to_be_bytes());
        }
        seal(&mut data);
        self.write_atomic(&self.checkpoint_base, INDEX, &data)
    }

    /// A crash can publish metadata before the index, or the index before
    /// removal of an old directory. Validate both sources against the metadata.
    pub fn recover(&self) -> Result<Option<Arc<StoredCompletedCheckpoint>>> {
        let mut checkpoints = self.checkpoints.lock();
        self.reconcile(&mut checkpoints, false)?;
        Ok(checkpoints.last_key_value().map(|(_, c)| c.clone()))
    }

    fn reconcile(
        &self,
        checkpoints: &mut Checkpoints,
        remove_incomplete: bool,
    ) -> Result<Vec<u64>> {
        let (mut ids, _) = sweep_checkpoint_temps(self.fs.as_ref(), &self.checkpoint_base, &[])?;
        // Only explicit expiry may delete incomplete directories. Never take
        // deletion candidates for such directories from a stale index.
        let mut expired = if remove_incomplete {
            ids.clone()
        } else {
            BTreeSet::new()
        };
        let index = self.checkpoint_base.join(INDEX);
        let indexed = if self.fs.exists(&index)? {
            let data = read_file(self.fs.as_ref(), &index)?;
            decode_index(&data, self.job_id).ok()
        } else {
            Some(Vec::new())
        };
        ids.extend(indexed.iter().flatten());
        let mut recovered = Checkpoints::new();
        for id in ids.into_iter().rev() {
            let path = self.checkpoint_dir(id).join(METADATA);
            let checkpoint = match periodic_metadata(self.fs.as_ref(), &path) {
                Ok(Some(checkpoint)) => checkpoint,
                Ok(None) => {
                    expired.remove(&id);
                    continue;
                }
                Err(e) if invalid_metadata_entry(&e) || !self.fs.exists(&path)? => continue,
                Err(e) => return Err(e),
            };
            if checkpoint.job_id != self.job_id || checkpoint.checkpoint_id != id {
                continue;
            }
            if recovered.len() < self.max_retained {
                expired.remove(&id);
                recovered.insert(id, Arc::new(checkpoint));
            } else {
                expired.insert(id);
            }
        }
        // A corrupt local index needs repair even if no checkpoint survived.
        let rewrite = match indexed {
            Some(ids) => !ids.iter().eq(recovered.keys()),
            None => local_path(&self.checkpoint_base).is_some(),
        };
        if rewrite {
            self.write_index(&recovered)?;
        }
        *checkpoints = recovered;
        let mut removed = Vec::new();
        for id in expired {
            let dir = self.checkpoint_dir(id);
            if !TempPath::active_in(&dir) && self.delete_if_present(&dir, true)? {
                removed.push(id);
            }
        }
        Ok(removed)
    }

    /// Publish the checkpoint and return the lowest ID evicted by retention.
    /// A late completion can itself be the oldest checkpoint.
    pub fn add_checkpoint_and_subsume_oldest_one(
        &self,
        payload: CompletedCheckpointPayload,
    ) -> Result<Option<Arc<StoredCompletedCheckpoint>>> {
        if payload.job_id != self.job_id {
            return Err(invalid("checkpoint belongs to another job"));
        }
        let id = payload.checkpoint_id;
        let dir = self.checkpoint_dir(id);
        let (checkpoint, data) = payload.prepare(&dir, CheckpointType::Checkpoint)?;
        let mut checkpoints = self.checkpoints.lock();
        if !checkpoints.contains_key(&id) && self.contains_savepoint(&dir)? {
            return Err(invalid("checkpoint directory contains a savepoint"));
        }
        self.fs.mkdirs(&dir)?;
        self.write_atomic(&dir, METADATA, &data)?;

        // Replacing an existing ID leaves the index unchanged.
        if let Some(existing) = checkpoints.get_mut(&id) {
            *existing = Arc::new(checkpoint);
            return Ok(None);
        }
        let mut next = checkpoints.clone();
        next.insert(id, Arc::new(checkpoint));
        let subsumed = if next.len() > self.max_retained {
            next.pop_first().map(|(_, checkpoint)| checkpoint)
        } else {
            None
        };
        if let Err(error) = self.write_index(&next) {
            // Keep the previous index and its state intact on failed publication.
            let _ = self.fs.delete(&dir.join(METADATA), false);
            return Err(error);
        }
        *checkpoints = next;
        if let Some(old) = &subsumed {
            self.delete_if_present(&self.checkpoint_dir(old.checkpoint_id), true)?;
        }
        Ok(subsumed)
    }

    pub fn all_checkpoints(&self) -> Vec<Arc<StoredCompletedCheckpoint>> {
        self.checkpoints.lock().values().cloned().collect()
    }

    pub fn latest_checkpoint(&self) -> Option<Arc<StoredCompletedCheckpoint>> {
        self.checkpoints
            .lock()
            .last_key_value()
            .map(|(_, c)| c.clone())
    }

    pub fn max_number_of_retained_checkpoints(&self) -> usize {
        self.max_retained
    }

    fn delete_if_present(&self, path: &FsPath, recursive: bool) -> Result<bool> {
        if !self.fs.exists(path)? {
            return Ok(false);
        }
        self.fs.delete(path, recursive)?;
        Ok(true)
    }

    pub fn cleanup_aborted_checkpoint(&self, checkpoint_id: u64) -> Result<bool> {
        let checkpoints = self.checkpoints.lock();
        let dir = self.checkpoint_dir(checkpoint_id);
        if checkpoints.contains_key(&checkpoint_id) || self.contains_savepoint(&dir)? {
            return Ok(false);
        }
        self.delete_if_present(&dir, true)
    }

    /// Reconcile on-disk metadata before removing unretained local directories
    /// in ascending ID order.
    pub fn cleanup_expired_checkpoints(&self) -> Result<Vec<u64>> {
        self.reconcile(&mut self.checkpoints.lock(), true)
    }

    pub fn shutdown(&self, retain_on_disk: bool) -> Result<()> {
        let mut checkpoints = self.checkpoints.lock();
        if !retain_on_disk {
            while let Some((&id, _)) = checkpoints.first_key_value() {
                self.delete_if_present(&self.checkpoint_dir(id), true)?;
                checkpoints.remove(&id);
            }
            self.delete_if_present(&self.checkpoint_base.join(INDEX), false)?;
        }
        Ok(())
    }
}
