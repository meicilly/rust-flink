//! Serialized state shared by heap and local ForSt backends. Only immutable
//! bytes cross a checkpoint boundary, so user types need not be Clone.
pub use crate::accumulator::Accumulator;
use crate::{
    CheckpointStreamFactory, CheckpointedStateScope, KeyGroupsStateHandle, KeyedBackendParameters,
    KeyedStateHandle, SnapshotResult, StreamStateHandle,
};
use bytes::Bytes;
use flink_core::{KeyGroupRange, Serializer, StateFuture, StateKind};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FileSystem;
use std::{
    collections::{BTreeMap, HashMap},
    io::{Read, Write},
    sync::Arc,
};

pub fn serialize<T>(serializer: &Serializer<T>, value: &T) -> Result<Bytes> {
    let mut bytes = Vec::new();
    serializer.serialize(value, &mut bytes)?;
    Ok(bytes.into())
}

pub fn deserialize<T>(serializer: &Serializer<T>, mut bytes: &[u8]) -> Result<T> {
    let value = serializer.deserialize(&mut bytes)?;
    if !bytes.is_empty() {
        return Err(RhError::new(
            ErrorCode::Serialization,
            "trailing bytes in state value",
        ));
    }
    Ok(value)
}

pub fn blocking_io<T: Send + 'static>(
    work: impl FnOnce() -> Result<T> + Send + 'static,
) -> StateFuture<T> {
    Box::pin(async move {
        tokio::task::spawn_blocking(work)
            .await
            .map_err(|error| RhError::new(ErrorCode::Internal, error.to_string()))?
    })
}

pub(crate) fn invalid(reason: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, reason)
}

pub(crate) fn read_stream(fs: &dyn FileSystem, handle: &StreamStateHandle) -> Result<Bytes> {
    match handle {
        StreamStateHandle::Inline(data) => Ok(data.clone()),
        StreamStateHandle::File { path, size } => {
            let mut bytes = Vec::new();
            fs.open(path)?
                .take(size.saturating_add(1))
                .read_to_end(&mut bytes)?;
            if bytes.len() as u64 != *size {
                return Err(invalid("checkpoint size mismatch"));
            }
            Ok(bytes.into())
        }
    }
}

pub(crate) fn write_stream(
    factory: &dyn CheckpointStreamFactory,
    data: &[u8],
) -> Result<StreamStateHandle> {
    let mut stream =
        factory.create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
    stream.write_all(data)?;
    stream
        .close_and_get_handle()?
        .ok_or_else(|| invalid("missing checkpoint stream handle"))
}

// Reflected IEEE CRC-32. The checksum covers everything, including the index.
const CRC_TABLE: [u32; 256] = {
    let mut table = [0; 256];
    let mut i = 0;
    while i < 256 {
        let mut x = i as u32;
        let mut j = 0;
        while j < 8 {
            x = (x >> 1) ^ if x & 1 != 0 { 0xedb88320 } else { 0 };
            j += 1;
        }
        table[i] = x;
        i += 1;
    }
    table
};

pub(crate) fn crc32(data: &[u8]) -> u32 {
    !data.iter().fold(!0u32, |crc, byte| {
        (crc >> 8) ^ CRC_TABLE[(crc as u8 ^ byte) as usize]
    })
}

const VERSION: u32 = 1;

pub(crate) fn header(magic: &[u8; 4]) -> Vec<u8> {
    versioned_header(magic, VERSION)
}

pub(crate) fn versioned_header(magic: &[u8; 4], version: u32) -> Vec<u8> {
    let mut out = magic.to_vec();
    out.extend(version.to_be_bytes());
    out
}

pub(crate) fn seal(out: &mut Vec<u8>) {
    out.extend(crc32(out).to_be_bytes());
}

pub(crate) fn put_len(out: &mut Vec<u8>, len: usize) -> Result<()> {
    let len = u32::try_from(len).map_err(|_| invalid("state field too large"))?;
    out.extend(len.to_be_bytes());
    Ok(())
}

pub(crate) fn put_bytes(out: &mut Vec<u8>, data: &[u8]) -> Result<()> {
    put_len(out, data.len())?;
    out.extend_from_slice(data);
    Ok(())
}

/// Big-endian, length-prefixed fields. Never allocate from an unchecked count.
pub(crate) struct Reader<'a>(pub(crate) &'a [u8]);

impl<'a> Reader<'a> {
    pub(crate) fn checked(data: &'a [u8], magic: &[u8; 4]) -> Result<Self> {
        let (version, reader) = Self::checked_versioned(data, magic)?;
        if version != VERSION {
            return Err(invalid("invalid checkpoint magic or version"));
        }
        Ok(reader)
    }

    pub(crate) fn checked_versioned(data: &'a [u8], magic: &[u8; 4]) -> Result<(u32, Self)> {
        let (body, checksum) = data
            .split_last_chunk::<4>()
            .ok_or_else(|| invalid("truncated checkpoint checksum"))?;
        if *checksum != crc32(body).to_be_bytes() {
            return Err(invalid("checkpoint CRC32 mismatch"));
        }
        let mut reader = Self(body);
        if reader.take(4)? != magic {
            return Err(invalid("invalid checkpoint magic or version"));
        }
        Ok((reader.u32()?, reader))
    }

    fn take(&mut self, count: usize) -> Result<&'a [u8]> {
        let (bytes, remaining) = self
            .0
            .split_at_checked(count)
            .ok_or_else(|| invalid("truncated state data"))?;
        self.0 = remaining;
        Ok(bytes)
    }

    pub(crate) fn byte(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }

    pub(crate) fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }

    pub(crate) fn bytes(&mut self) -> Result<&'a [u8]> {
        let len = self.u32()?;
        self.take(len as usize)
    }

    pub(crate) fn name(&mut self) -> Result<&'a str> {
        std::str::from_utf8(self.bytes()?).map_err(|_| invalid("invalid state name"))
    }

    pub(crate) fn finish(self) -> Result<()> {
        if !self.0.is_empty() {
            return Err(invalid("trailing state data"));
        }
        Ok(())
    }

    fn list(&mut self) -> Result<Vec<Bytes>> {
        (0..self.u32()?)
            .map(|_| Ok(Bytes::copy_from_slice(self.bytes()?)))
            .collect()
    }

    fn pair(&mut self) -> Result<(Bytes, Bytes)> {
        Ok((
            Bytes::copy_from_slice(self.bytes()?),
            Bytes::copy_from_slice(self.bytes()?),
        ))
    }

    pub(crate) fn entries(&mut self) -> Result<Vec<(Bytes, Bytes)>> {
        (0..self.u32()?).map(|_| self.pair()).collect()
    }
}

// Collection request payloads share the checkpoint framing. Individual
// elements (e.g. ValueUpdate, ListAdd and MapGet) are raw serializer output.
pub fn pack_list<'a>(values: impl ExactSizeIterator<Item = &'a Bytes>) -> Result<Bytes> {
    let mut out = Vec::new();
    put_len(&mut out, values.len())?;
    for value in values {
        put_bytes(&mut out, value)?;
    }
    Ok(out.into())
}

pub fn unpack_list(data: &[u8]) -> Result<Vec<Bytes>> {
    let mut reader = Reader(data);
    let result = reader.list()?;
    reader.finish()?;
    Ok(result)
}

pub fn pack_entries<'a>(
    entries: impl ExactSizeIterator<Item = (&'a Bytes, &'a Bytes)>,
) -> Result<Bytes> {
    let mut out = Vec::new();
    put_entries(&mut out, entries)?;
    Ok(out.into())
}

pub(crate) fn put_entries<'a>(
    out: &mut Vec<u8>,
    entries: impl ExactSizeIterator<Item = (&'a Bytes, &'a Bytes)>,
) -> Result<()> {
    put_len(out, entries.len())?;
    for (key, value) in entries {
        put_bytes(out, key)?;
        put_bytes(out, value)?;
    }
    Ok(())
}

pub fn unpack_entries(data: &[u8]) -> Result<Vec<(Bytes, Bytes)>> {
    let mut reader = Reader(data);
    let result = reader.entries()?;
    reader.finish()?;
    Ok(result)
}

#[derive(Clone)]
pub enum StateData {
    Scalar(Option<Bytes>),
    List(Vec<Bytes>),
    Map(BTreeMap<Bytes, Bytes>),
}

fn wrong_kind() -> RhError {
    RhError::new(ErrorCode::State, "incompatible state kind for this name")
}

impl StateData {
    fn empty(kind: StateKind) -> Self {
        match kind {
            StateKind::List => Self::List(Vec::new()),
            StateKind::Map => Self::Map(BTreeMap::new()),
            _ => Self::Scalar(None),
        }
    }

    fn is_empty(&self) -> bool {
        match self {
            Self::Scalar(value) => value.is_none(),
            Self::List(values) => values.is_empty(),
            Self::Map(entries) => entries.is_empty(),
        }
    }

    pub fn clear(&mut self) {
        match self {
            Self::Scalar(value) => *value = None,
            Self::List(values) => values.clear(),
            Self::Map(entries) => entries.clear(),
        }
    }

    pub fn scalar(&mut self) -> Result<&mut Option<Bytes>> {
        match self {
            Self::Scalar(value) => Ok(value),
            _ => Err(wrong_kind()),
        }
    }

    pub fn list(&mut self) -> Result<&mut Vec<Bytes>> {
        match self {
            Self::List(values) => Ok(values),
            _ => Err(wrong_kind()),
        }
    }

    pub fn map(&mut self) -> Result<&mut BTreeMap<Bytes, Bytes>> {
        match self {
            Self::Map(entries) => Ok(entries),
            _ => Err(wrong_kind()),
        }
    }
}

#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct StateKey {
    pub name: Arc<str>,
    pub key: Bytes,
    pub namespace: Bytes,
}

type Group = HashMap<StateKey, StateData>;

/// Cloning a store freezes its groups. Each group is copied on first mutation
/// after the freeze, while the payloads remain shared immutable Bytes.
#[derive(Clone)]
pub struct KeyedStore {
    range: KeyGroupRange,
    max_parallelism: i32,
    kinds: HashMap<Arc<str>, StateKind>,
    groups: HashMap<i32, Arc<Group>>,
}

const KEYED_MAGIC: &[u8; 4] = b"FKGS";

fn kind_tag(kind: StateKind) -> u8 {
    match kind {
        StateKind::Value => 0,
        StateKind::List => 1,
        StateKind::Map => 2,
        StateKind::Reducing => 3,
        StateKind::Aggregating => 4,
    }
}

fn read_kind(tag: u8) -> Result<StateKind> {
    match tag {
        0 => Ok(StateKind::Value),
        1 => Ok(StateKind::List),
        2 => Ok(StateKind::Map),
        3 => Ok(StateKind::Reducing),
        4 => Ok(StateKind::Aggregating),
        _ => Err(invalid("invalid state kind")),
    }
}

impl KeyedStore {
    pub fn restore<K>(fs: &dyn FileSystem, parameters: &KeyedBackendParameters<K>) -> Result<Self> {
        parameters.validate()?;
        let mut store = Self {
            range: parameters.key_group_range,
            max_parallelism: parameters.max_parallelism,
            kinds: HashMap::new(),
            groups: HashMap::new(),
        };
        for handle in &parameters.restore_handles {
            if store
                .range
                .intersection(handle.key_group_range())
                .is_empty()
            {
                continue;
            }
            let full = handle
                .as_key_groups()
                .ok_or_else(|| invalid("expected full key-group snapshot"))?;
            let bytes = read_stream(fs, &full.delegate)?;
            store.load(&bytes, Some(full))?;
        }
        Ok(store)
    }

    pub fn register(&mut self, name: Arc<str>, kind: StateKind) -> Result<()> {
        if *self.kinds.entry(name).or_insert(kind) != kind {
            return Err(wrong_kind());
        }
        Ok(())
    }

    pub fn check_group(&self, group: i32) -> Result<()> {
        if self.range.contains(group) {
            Ok(())
        } else {
            Err(RhError::new(
                ErrorCode::State,
                "key group outside backend range",
            ))
        }
    }

    pub fn clear(&mut self, group: i32, key: &StateKey) -> Result<()> {
        self.check_group(group)?;
        if let Some(cells) = self.groups.get_mut(&group) {
            Arc::make_mut(cells).remove(key);
        }
        Ok(())
    }

    pub fn with_cell<R>(
        &mut self,
        group: i32,
        key: StateKey,
        action: impl FnOnce(&mut StateData) -> Result<R>,
    ) -> Result<R> {
        self.check_group(group)?;
        let kind = self.kinds.get(&key.name).ok_or_else(wrong_kind)?;
        let cells = Arc::make_mut(self.groups.entry(group).or_default());
        let cell = cells
            .entry(key.clone())
            .or_insert_with(|| StateData::empty(*kind));
        let result = action(cell);
        if cell.is_empty() {
            cells.remove(&key);
        }
        result
    }

    // Header, max parallelism, inclusive range, one absolute u64 per group,
    // then length-prefixed records sorted by (name, key, namespace), and CRC.
    pub fn encode(&self) -> Result<(Vec<u8>, Vec<u64>)> {
        let mut out = header(KEYED_MAGIC);
        out.extend(self.max_parallelism.to_be_bytes());
        out.extend(self.range.start().to_be_bytes());
        out.extend(self.range.end().to_be_bytes());
        let table = out.len();
        let count = self.range.number_of_key_groups() as usize;
        out.resize(table + 8 * count, 0);
        let mut offsets = Vec::with_capacity(count);
        for (index, group) in self.range.iter().enumerate() {
            let offset = out.len() as u64;
            offsets.push(offset);
            let slot = table + index * 8;
            out[slot..slot + 8].copy_from_slice(&offset.to_be_bytes());
            let Some(cells) = self.groups.get(&group) else {
                put_len(&mut out, 0)?;
                continue;
            };
            let mut sorted: Vec<_> = cells.iter().collect();
            sorted.sort_unstable_by_key(|(key, _)| *key);
            put_len(&mut out, sorted.len())?;
            for (key, data) in sorted {
                put_bytes(&mut out, key.name.as_bytes())?;
                out.push(kind_tag(self.kinds[&key.name]));
                put_bytes(&mut out, &key.key)?;
                put_bytes(&mut out, &key.namespace)?;
                match data {
                    StateData::Scalar(Some(bytes)) => put_bytes(&mut out, bytes)?,
                    StateData::Scalar(None) => return Err(invalid("empty scalar in keyed state")),
                    StateData::List(items) => {
                        put_len(&mut out, items.len())?;
                        for item in items {
                            put_bytes(&mut out, item)?;
                        }
                    }
                    StateData::Map(entries) => put_entries(&mut out, entries.iter())?,
                }
            }
        }
        seal(&mut out);
        Ok((out, offsets))
    }

    /// Reopen the complete, range-specific local image of this store.
    pub fn load_local(&mut self, bytes: &[u8]) -> Result<()> {
        self.load(bytes, None)
    }

    fn load(&mut self, bytes: &[u8], handle: Option<&KeyGroupsStateHandle>) -> Result<()> {
        let mut input = Reader::checked(bytes, KEYED_MAGIC)?;
        if input.u32()? != self.max_parallelism as u32 {
            return Err(invalid("checkpoint max parallelism mismatch"));
        }
        let source = KeyGroupRange::new(input.u32()? as i32, input.u32()? as i32)?;
        if source.end() >= self.max_parallelism {
            return Err(invalid("invalid checkpoint key-group range"));
        }
        let count = source.number_of_key_groups() as usize;
        let body_len = bytes.len() - 4;
        let mut offsets = Vec::with_capacity(count + 1);
        for _ in 0..count {
            offsets.push(input.u64()?);
        }
        offsets.push(body_len as u64);
        if offsets[0] != (body_len - input.0.len()) as u64
            || offsets.windows(2).any(|w| w[0] >= w[1])
        {
            return Err(invalid("invalid key-group index"));
        }
        let selected = if let Some(handle) = handle {
            if source.intersection(handle.range) != handle.range || handle.range.is_empty() {
                return Err(invalid("handle range outside checkpoint"));
            }
            let start = (handle.range.start() - source.start()) as usize;
            let end = start + handle.range.number_of_key_groups() as usize;
            if handle.offsets != offsets[start..end] {
                return Err(invalid("handle offsets do not match checkpoint"));
            }
            self.range.intersection(handle.range)
        } else {
            if source != self.range {
                return Err(invalid("local image key-group range mismatch"));
            }
            source
        };
        for group in selected.iter() {
            let index = (group - source.start()) as usize;
            let mut reader = Reader(&bytes[offsets[index] as usize..offsets[index + 1] as usize]);
            let mut cells = Group::new();
            for _ in 0..reader.u32()? {
                let name = Arc::<str>::from(reader.name()?);
                let kind = read_kind(reader.byte()?)?;
                self.register(name.clone(), kind)?;
                let key = StateKey {
                    name,
                    key: Bytes::copy_from_slice(reader.bytes()?),
                    namespace: Bytes::copy_from_slice(reader.bytes()?),
                };
                let data = match kind {
                    StateKind::List => StateData::List(reader.list()?),
                    StateKind::Map => StateData::Map(reader.entries()?.into_iter().collect()),
                    _ => StateData::Scalar(Some(Bytes::copy_from_slice(reader.bytes()?))),
                };
                if cells.insert(key, data).is_some() {
                    return Err(invalid("duplicate keyed state entry"));
                }
            }
            reader.finish()?;
            if self.groups.insert(group, Arc::new(cells)).is_some() {
                return Err(invalid("overlapping key-group restore handles"));
            }
        }
        Ok(())
    }

    pub fn snapshot(
        self,
        factory: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<SnapshotResult<Arc<dyn KeyedStateHandle>>> {
        blocking_io(move || {
            let (data, offsets) = self.encode()?;
            let delegate = write_stream(factory.as_ref(), &data)?;
            let handle = KeyGroupsStateHandle {
                range: self.range,
                offsets,
                delegate,
            };
            Ok(SnapshotResult::Snapshot {
                job_manager_owned_snapshot: Arc::new(handle) as Arc<dyn KeyedStateHandle>,
                task_local_snapshot: None,
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn crc_matches_ieee_check_value() {
        assert_eq!(crc32(b"123456789"), 0xcbf43926);
    }

    #[test]
    fn rejects_invalid_envelopes_even_with_matching_crc() {
        for mut bytes in [header(b"FOOB"), header(KEYED_MAGIC), Vec::new()] {
            if bytes.starts_with(KEYED_MAGIC) {
                bytes[7] = 2;
            }
            seal(&mut bytes);
            assert!(Reader::checked(&bytes, KEYED_MAGIC).is_err());
        }
        for len in 0..4 {
            assert!(Reader::checked(&[0; 4][..len], KEYED_MAGIC).is_err());
        }
    }

    #[test]
    fn truncated_collections_and_trailing_data_are_invalid() {
        assert!(unpack_list(&u32::MAX.to_be_bytes()).is_err());
        assert!(unpack_entries(&[0, 0, 0, 0, 0]).is_err());
    }
}
