//! Immutable sorted runs of serialized cells. Empty cells are tombstones.
//! The same framing is used for the unflushed write batch in the local manifest.
use flink_core::{KeyGroupRange, OperatorID, StateKind};
use flink_state::{
    storage::{
        pack_entries, pack_list, unpack_entries, unpack_list, KeyedStore, StateData, StateKey,
    },
    Bytes, KeyGroupsStateHandle, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsPath;
use std::collections::{BTreeMap, HashMap};
#[cfg(unix)]
use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

pub(crate) fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

// Reflected IEEE CRC-32, including the magic and version.
fn crc32(bytes: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < table.len() {
            let mut x = i as u32;
            let mut bits = 8;
            while bits > 0 {
                x = (x >> 1) ^ if x & 1 != 0 { 0xedb88320 } else { 0 };
                bits -= 1;
            }
            table[i] = x;
            i += 1;
        }
        table
    };
    !bytes.iter().fold(!0u32, |crc, byte| {
        (crc >> 8) ^ TABLE[(crc as u8 ^ byte) as usize]
    })
}

fn seal(mut bytes: Vec<u8>) -> Vec<u8> {
    bytes.extend(crc32(&bytes).to_be_bytes());
    bytes
}

fn checked(bytes: &[u8]) -> Result<&[u8]> {
    let (body, sum) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| invalid("missing CRC32"))?;
    if crc32(body).to_be_bytes() != *sum {
        return Err(invalid("RocksDB CRC32 mismatch"));
    }
    Ok(body)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk::<N>()
        .ok_or_else(|| invalid("truncated RocksDB data"))?;
    *input = rest;
    Ok(*bytes)
}

fn count(input: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_be_bytes(take(input)?) as usize)
}

fn put_count(out: &mut Vec<u8>, len: usize) -> Result<()> {
    out.extend(
        u32::try_from(len)
            .map_err(|_| invalid("too many entries"))?
            .to_be_bytes(),
    );
    Ok(())
}

pub(crate) fn cell_key(group: i32, key: &StateKey, kind: StateKind) -> Result<Bytes> {
    let mut out = group.to_be_bytes().to_vec();
    out.push(match kind {
        StateKind::Value => 0,
        StateKind::List => 1,
        StateKind::Map => 2,
        StateKind::Reducing => 3,
        StateKind::Aggregating => 4,
    });
    let name = Bytes::copy_from_slice(key.name.as_bytes());
    out.extend(pack_list([&name, &key.key, &key.namespace].into_iter())?);
    Ok(out.into())
}

pub(crate) fn cell_value(data: &StateData) -> Result<Bytes> {
    match data {
        StateData::Scalar(value) => pack_list(value.iter()),
        StateData::List(values) => pack_list(values.iter()),
        StateData::Map(entries) => pack_entries(entries.iter()),
    }
}

pub(crate) type Entries = Vec<(Bytes, Bytes)>;

pub(crate) fn apply(
    store: &mut KeyedStore,
    source: KeyGroupRange,
    target: KeyGroupRange,
    entries: Entries,
) -> Result<()> {
    for (key, value) in entries {
        let mut input = key.as_ref();
        let group = i32::from_be_bytes(take(&mut input)?);
        if !source.contains(group) {
            return Err(invalid("SST key outside source range"));
        }
        if !target.contains(group) {
            continue;
        }
        let kind = match take::<1>(&mut input)?[0] {
            0 => StateKind::Value,
            1 => StateKind::List,
            2 => StateKind::Map,
            3 => StateKind::Reducing,
            4 => StateKind::Aggregating,
            _ => return Err(invalid("invalid SST state kind")),
        };
        let [name, key, namespace]: [Bytes; 3] = unpack_list(input)?
            .try_into()
            .map_err(|_| invalid("invalid SST key"))?;
        let key = StateKey {
            name: std::str::from_utf8(&name)
                .map_err(|_| invalid("invalid SST state name"))?
                .into(),
            key,
            namespace,
        };
        store.register(key.name.clone(), kind)?;
        store.with_cell(group, key, |cell| {
            match cell {
                StateData::List(items) => *items = unpack_list(&value)?,
                StateData::Map(map) => *map = unpack_entries(&value)?.into_iter().collect(),
                StateData::Scalar(item) => {
                    let mut values = unpack_list(&value)?;
                    if values.len() > 1 {
                        return Err(invalid("invalid scalar in SST"));
                    }
                    *item = values.pop();
                }
            }
            Ok(())
        })?;
    }
    Ok(())
}

// Generations only distinguish writes made before and after a snapshot within
// one running backend. On reopen every journal entry is uncheckpointed.
pub(crate) type Batch = BTreeMap<Bytes, (u64, Bytes)>;

// pack_entries writes a u32 count and two length-prefixed byte strings
// per entry. Keep the byte budget exact without repacking on every write.
pub(crate) fn entry_bytes(key: &Bytes, value: &Bytes) -> u64 {
    8 + key.len() as u64 + value.len() as u64
}

pub(crate) fn batch_bytes(batch: &Batch) -> u64 {
    if batch.is_empty() {
        return 0;
    }
    4 + batch
        .iter()
        .map(|(key, (_, value))| entry_bytes(key, value))
        .sum::<u64>()
}

pub(crate) fn pack_batch(batch: &Batch) -> Result<Bytes> {
    pack_entries(batch.iter().map(|(key, (_, value))| (key, value)))
}

pub(crate) type Handles = HashMap<OperatorID, StreamStateHandle>;

// Only local manifests cache confirmed destinations. Inline handles can be
// reconstructed from the local SST without duplicating the payload here.
pub(crate) enum Location {
    Inline,
    File(FsPath),
}
type Locations = HashMap<OperatorID, Location>;

#[derive(Clone)]
pub(crate) struct Manifest {
    pub backend: OperatorID,
    pub max_parallelism: i32,
    pub range: KeyGroupRange,
    pub checkpoint: u64,
    pub files: Vec<OperatorID>,
}

impl Manifest {
    pub fn encode(&self, journal: &[u8], shared: &Handles) -> Result<Vec<u8>> {
        let mut out = b"RKM1".to_vec();
        out.extend(self.backend.as_bytes());
        out.extend(self.max_parallelism.to_be_bytes());
        out.extend(self.range.start().to_be_bytes());
        out.extend(self.range.end().to_be_bytes());
        out.extend(self.checkpoint.to_be_bytes());
        put_count(&mut out, self.files.len())?;
        for id in &self.files {
            out.extend(id.as_bytes());
            match shared.get(id) {
                None => out.push(0),
                Some(StreamStateHandle::Inline(_)) => out.push(1),
                Some(StreamStateHandle::File { path, .. }) => {
                    #[cfg(unix)]
                    let bytes = path.as_path().as_os_str().as_bytes();
                    #[cfg(not(unix))]
                    let Some(bytes) = path.as_path().to_str().map(str::as_bytes) else {
                        out.push(0);
                        continue;
                    };
                    out.push(2);
                    put_count(&mut out, bytes.len())?;
                    out.extend(bytes);
                }
            }
        }
        out.extend(journal);
        Ok(seal(out))
    }

    pub fn decode(
        bytes: &[u8],
        max: i32,
        expected: KeyGroupRange,
    ) -> Result<(Self, Entries, Locations)> {
        let mut input = checked(bytes)?;
        if &take::<4>(&mut input)? != b"RKM1" {
            return Err(invalid("invalid RocksDB manifest version"));
        }
        let backend = OperatorID::from_bytes(take(&mut input)?);
        let max_parallelism = i32::from_be_bytes(take(&mut input)?);
        let range = KeyGroupRange::new(
            i32::from_be_bytes(take(&mut input)?),
            i32::from_be_bytes(take(&mut input)?),
        )?;
        if max_parallelism != max || range != expected || range.end() >= max {
            return Err(invalid("RocksDB manifest key-group layout mismatch"));
        }
        let checkpoint = u64::from_be_bytes(take(&mut input)?);
        let mut files = Vec::new();
        let mut locations = Locations::new();
        for _ in 0..count(&mut input)? {
            let id = OperatorID::from_bytes(take(&mut input)?);
            files.push(id);
            let location = match take::<1>(&mut input)?[0] {
                0 => continue,
                1 => Location::Inline,
                2 => {
                    let len = count(&mut input)?;
                    let (bytes, rest) = input
                        .split_at_checked(len)
                        .ok_or_else(|| invalid("truncated SST location"))?;
                    input = rest;
                    #[cfg(unix)]
                    let path = OsStr::from_bytes(bytes);
                    #[cfg(not(unix))]
                    let path =
                        std::str::from_utf8(bytes).map_err(|_| invalid("invalid SST location"))?;
                    Location::File(FsPath::new(path))
                }
                _ => return Err(invalid("invalid SST location tag")),
            };
            locations.insert(id, location);
        }
        let journal = if input.is_empty() {
            Vec::new()
        } else {
            unpack_entries(input)?
        };
        Ok((
            Self {
                backend,
                max_parallelism,
                range,
                checkpoint,
                files,
            },
            journal,
            locations,
        ))
    }
}

pub(crate) enum Segment {
    Base(KeyGroupsStateHandle),
    Delta { entries: Entries, compacted: bool },
}

impl Segment {
    // After rescaling or importing a full snapshot, one range-specific base
    // can be replayed by KeyedStore without decoding the FKGS format here.
    pub fn base(id: OperatorID, store: &KeyedStore) -> Result<Vec<u8>> {
        let (data, offsets) = store.encode()?;
        let mut out = b"RKB1".to_vec();
        out.extend(id.as_bytes());
        for offset in offsets {
            out.extend(offset.to_be_bytes());
        }
        out.extend(data);
        Ok(seal(out))
    }

    pub fn delta(id: OperatorID, entries: &[u8]) -> Vec<u8> {
        Self::run(b"RKS1", id, entries)
    }

    // Persist the level so reopening a set of size-limited outputs doesn't
    // immediately schedule the very same compaction again.
    pub fn compacted(id: OperatorID, entries: &[u8]) -> Vec<u8> {
        Self::run(b"RKC1", id, entries)
    }

    fn run(magic: &[u8; 4], id: OperatorID, entries: &[u8]) -> Vec<u8> {
        let mut out = magic.to_vec();
        out.extend(id.as_bytes());
        out.extend(entries);
        seal(out)
    }

    // Upload checks the envelope without materializing all the cells again.
    pub fn checked_payload(id: OperatorID, bytes: &[u8]) -> Result<([u8; 4], &[u8])> {
        let mut input = checked(bytes)?;
        let magic = take::<4>(&mut input)?;
        if take::<16>(&mut input)? != *id.as_bytes() {
            return Err(invalid("SST identifier mismatch"));
        }
        Ok((magic, input))
    }

    pub fn decode(id: OperatorID, bytes: &[u8], range: KeyGroupRange) -> Result<Self> {
        let (magic, mut input) = Self::checked_payload(id, bytes)?;
        match &magic {
            b"RKS1" | b"RKC1" => Ok(Self::Delta {
                entries: unpack_entries(input)?,
                compacted: &magic == b"RKC1",
            }),
            b"RKB1" => {
                let mut offsets = Vec::new();
                for _ in range.iter() {
                    offsets.push(u64::from_be_bytes(take(&mut input)?));
                }
                Ok(Self::Base(KeyGroupsStateHandle {
                    range,
                    offsets,
                    delegate: StreamStateHandle::Inline(Bytes::copy_from_slice(input)),
                }))
            }
            _ => Err(invalid("invalid RocksDB SST version")),
        }
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ieee_check_value() {
        assert_eq!(super::crc32(b"123456789"), 0xcbf43926);
    }
}
