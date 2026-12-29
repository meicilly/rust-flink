//! ForSt's private, checksummed formats. A delta replaces whole state cells,
//! identified by group, state name, key and namespace. An empty value deletes.
use flink_core::{KeyGroupRange, OperatorID, StateKind};
use flink_state::{
    storage::{
        pack_entries, pack_list, unpack_entries, unpack_list, KeyedStore, StateData, StateKey,
    },
    Bytes, KeyGroupsStateHandle, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FsPath;
use std::collections::{BTreeMap, HashSet};

pub(crate) type Changes = BTreeMap<Bytes, Bytes>;
pub(crate) type Journal = BTreeMap<Bytes, (u64, Bytes)>;
pub(crate) type Id = OperatorID;
type Entries = Vec<(Bytes, Bytes)>;

pub(crate) fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

pub(crate) fn filename(id: Id) -> String {
    format!("seg-{id}.fst")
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
    let (data, sum) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| invalid("missing ForSt CRC32"))?;
    if crc32(data).to_be_bytes() != *sum {
        return Err(invalid("ForSt CRC32 mismatch"));
    }
    Ok(data)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("truncated ForSt data"))?;
    *input = rest;
    Ok(*bytes)
}

fn put_len(out: &mut Vec<u8>, len: usize) -> Result<()> {
    out.extend(
        u32::try_from(len)
            .map_err(|_| invalid("ForSt field too large"))?
            .to_be_bytes(),
    );
    Ok(())
}

fn len(input: &mut &[u8]) -> Result<usize> {
    Ok(u32::from_be_bytes(take(input)?) as usize)
}

pub(crate) fn cell_key(group: i32, key: &StateKey) -> Result<Bytes> {
    let mut bytes = group.to_be_bytes().to_vec();
    let name = Bytes::copy_from_slice(key.name.as_bytes());
    bytes.extend(pack_list([&name, &key.key, &key.namespace].into_iter())?);
    Ok(bytes.into())
}

pub(crate) fn cell_value(kind: StateKind, data: &StateData) -> Result<Bytes> {
    let mut out = vec![match kind {
        StateKind::Value => 0,
        StateKind::List => 1,
        StateKind::Map => 2,
        StateKind::Reducing => 3,
        StateKind::Aggregating => 4,
    }];
    match data {
        StateData::Scalar(None) => return Ok(Bytes::new()),
        StateData::Scalar(Some(value)) => out.extend(value),
        StateData::List(list) => out.extend(pack_list(list.iter())?),
        StateData::Map(map) => out.extend(pack_entries(map.iter())?),
    }
    Ok(out.into())
}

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
            return Err(invalid("ForSt key outside segment range"));
        }
        if !target.contains(group) {
            continue;
        }
        let [name, key, namespace]: [Bytes; 3] = unpack_list(input)?
            .try_into()
            .map_err(|_| invalid("invalid ForSt cell key"))?;
        let key = StateKey {
            name: std::str::from_utf8(&name)
                .map_err(|_| invalid("invalid ForSt state name"))?
                .into(),
            key,
            namespace,
        };
        let Some((&tag, bytes)) = value.split_first() else {
            store.clear(group, &key)?;
            continue;
        };
        let kind = match tag {
            0 => StateKind::Value,
            1 => StateKind::List,
            2 => StateKind::Map,
            3 => StateKind::Reducing,
            4 => StateKind::Aggregating,
            _ => return Err(invalid("invalid ForSt state kind")),
        };
        store.register(key.name.clone(), kind)?;
        store.with_cell(group, key, |data| {
            match data {
                StateData::Scalar(item) => *item = Some(value.slice(1..)),
                StateData::List(list) => *list = unpack_list(bytes)?,
                StateData::Map(map) => *map = unpack_entries(bytes)?.into_iter().collect(),
            }
            Ok(())
        })?;
    }
    Ok(())
}

fn pack(journal: &Journal) -> Result<Bytes> {
    pack_entries(journal.iter().map(|(key, (_, value))| (key, value)))
}

pub(crate) enum Segment {
    Base(KeyGroupsStateHandle),
    Delta { entries: Entries, compacted: bool },
}

impl Segment {
    // Full imports and rescaled stores get one self-contained, range-specific
    // base. KeyedStore remains responsible for decoding the workspace format.
    pub fn base(id: Id, store: &KeyedStore) -> Result<Vec<u8>> {
        let (bytes, offsets) = store.encode()?;
        let mut out = b"FSB1".to_vec();
        out.extend(id.as_bytes());
        for offset in offsets {
            out.extend(offset.to_be_bytes());
        }
        out.extend(bytes);
        Ok(seal(out))
    }

    pub fn delta(id: Id, journal: &Journal) -> Result<Vec<u8>> {
        Ok(Self::run(b"FSD1", id, &pack(journal)?))
    }

    pub fn compacted(id: Id, cells: &Changes) -> Result<Vec<u8>> {
        Ok(Self::run(b"FSM1", id, &pack_entries(cells.iter())?))
    }

    fn run(magic: &[u8; 4], id: Id, packed: &[u8]) -> Vec<u8> {
        let mut out = magic.to_vec();
        out.extend(id.as_bytes());
        out.extend(packed);
        seal(out)
    }

    pub fn payload(id: Id, bytes: &[u8]) -> Result<([u8; 4], &[u8])> {
        let mut input = checked(bytes)?;
        let magic = take::<4>(&mut input)?;
        if !matches!(&magic, b"FSB1" | b"FSD1" | b"FSM1")
            || take::<16>(&mut input)? != *id.as_bytes()
        {
            return Err(invalid("invalid ForSt segment version or identifier"));
        }
        Ok((magic, input))
    }

    pub fn decode(id: Id, bytes: &[u8], range: KeyGroupRange) -> Result<Self> {
        let (magic, mut input) = Self::payload(id, bytes)?;
        if &magic != b"FSB1" {
            return Ok(Self::Delta {
                entries: unpack_entries(input)?,
                compacted: &magic == b"FSM1",
            });
        }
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
}

#[derive(Clone, Copy)]
pub(crate) struct Layout {
    pub backend: Id,
    pub max: i32,
    pub range: KeyGroupRange,
}

impl Layout {
    fn header(self, magic: &[u8; 4]) -> Vec<u8> {
        let mut out = magic.to_vec();
        out.extend(self.backend.as_bytes());
        out.extend(self.max.to_be_bytes());
        out.extend(self.range.start().to_be_bytes());
        out.extend(self.range.end().to_be_bytes());
        out
    }

    fn read(input: &mut &[u8], magic: &[u8; 4], max: i32, range: KeyGroupRange) -> Result<Self> {
        if &take::<4>(input)? != magic {
            return Err(invalid("unknown ForSt manifest version"));
        }
        let backend = Id::from_bytes(take(input)?);
        if i32::from_be_bytes(take(input)?) != max
            || i32::from_be_bytes(take(input)?) != range.start()
            || i32::from_be_bytes(take(input)?) != range.end()
            || range.end() >= max
        {
            return Err(invalid("ForSt manifest key-group layout mismatch"));
        }
        Ok(Self {
            backend,
            max,
            range,
        })
    }

    // A remote manifest contains no local paths, journal or retention data.
    pub fn checkpoint(self, id: u64, files: &[Part]) -> Vec<u8> {
        let mut out = self.header(b"FSC1");
        out.extend(id.to_be_bytes());
        for part in files {
            out.extend(part.id.as_bytes());
        }
        seal(out)
    }

    pub fn read_checkpoint(self, id: u64, bytes: &[u8]) -> Result<Vec<Id>> {
        let mut input = checked(bytes)?;
        let layout = Self::read(&mut input, b"FSC1", self.max, self.range)?;
        if layout.backend != self.backend || u64::from_be_bytes(take(&mut input)?) != id {
            return Err(invalid("ForSt checkpoint identity mismatch"));
        }
        let mut files = Vec::new();
        while !input.is_empty() {
            files.push(Id::from_bytes(take(&mut input)?));
        }
        Ok(files)
    }
}

// Inline data is already present in the immutable local segment.
#[derive(Clone)]
pub(crate) enum Location {
    Local,
    Inline,
    File(FsPath, u64),
}

impl Location {
    pub fn from_stream(handle: &StreamStateHandle) -> Self {
        match handle {
            StreamStateHandle::Inline(_) => Self::Inline,
            StreamStateHandle::File { path, size } => Self::File(path.clone(), *size),
        }
    }

    pub fn path(&self) -> Option<&FsPath> {
        match self {
            Self::File(path, _) => Some(path),
            _ => None,
        }
    }
}

#[derive(Clone)]
pub(crate) struct Part {
    pub id: Id,
    pub location: Location,
}

#[derive(Clone, Default)]
pub(crate) struct References {
    pub files: Vec<Part>,
    pub metadata: Option<FsPath>,
}

#[derive(Clone, Default)]
pub(crate) struct Index {
    pub confirmed: Option<u64>,
    pub live: Vec<Part>,
    pub checkpoints: BTreeMap<u64, References>,
    // Only files created through our own checkpoint streams may be deleted.
    pub owned: HashSet<FsPath>,
}

fn put_path(out: &mut Vec<u8>, path: &FsPath) -> Result<()> {
    #[cfg(unix)]
    use std::os::unix::ffi::OsStrExt;
    #[cfg(unix)]
    let bytes = path.as_path().as_os_str().as_bytes();
    #[cfg(not(unix))]
    let bytes = path
        .as_path()
        .to_str()
        .ok_or_else(|| invalid("invalid ForSt path"))?
        .as_bytes();
    put_len(out, bytes.len())?;
    out.extend(bytes);
    Ok(())
}

fn read_path(input: &mut &[u8]) -> Result<FsPath> {
    let length = len(input)?;
    let (bytes, rest) = input
        .split_at_checked(length)
        .ok_or_else(|| invalid("truncated ForSt path"))?;
    *input = rest;
    #[cfg(unix)]
    use std::os::unix::ffi::OsStrExt;
    #[cfg(unix)]
    let path = std::ffi::OsStr::from_bytes(bytes);
    #[cfg(not(unix))]
    let path = std::str::from_utf8(bytes).map_err(|_| invalid("invalid ForSt path"))?;
    Ok(FsPath::new(path))
}

fn put_files(out: &mut Vec<u8>, files: &[Part]) -> Result<()> {
    put_len(out, files.len())?;
    for part in files {
        out.extend(part.id.as_bytes());
        match &part.location {
            Location::Local => out.push(0),
            Location::Inline => out.push(1),
            Location::File(path, size) => {
                out.push(2);
                put_path(out, path)?;
                out.extend(size.to_be_bytes());
            }
        }
    }
    Ok(())
}

fn read_files(input: &mut &[u8]) -> Result<Vec<Part>> {
    let mut files = Vec::new();
    for _ in 0..len(input)? {
        let id = Id::from_bytes(take(input)?);
        let location = match take::<1>(input)?[0] {
            0 => Location::Local,
            1 => Location::Inline,
            2 => Location::File(read_path(input)?, u64::from_be_bytes(take(input)?)),
            _ => return Err(invalid("invalid ForSt segment location")),
        };
        files.push(Part { id, location });
    }
    Ok(files)
}

impl Index {
    pub fn encode(&self, layout: Layout, journal: &Journal) -> Result<Vec<u8>> {
        let mut out = layout.header(b"FSL1");
        if let Some(id) = self.confirmed {
            out.push(1);
            out.extend(id.to_be_bytes());
        } else {
            out.push(0);
        }
        put_files(&mut out, &self.live)?;
        put_len(&mut out, self.checkpoints.len())?;
        for (id, refs) in &self.checkpoints {
            out.extend(id.to_be_bytes());
            put_files(&mut out, &refs.files)?;
            if let Some(path) = &refs.metadata {
                out.push(1);
                put_path(&mut out, path)?;
            } else {
                out.push(0);
            }
        }
        put_len(&mut out, self.owned.len())?;
        for path in &self.owned {
            put_path(&mut out, path)?;
        }
        out.extend(pack(journal)?);
        Ok(seal(out))
    }

    pub fn decode(bytes: &[u8], max: i32, range: KeyGroupRange) -> Result<(Layout, Self, Entries)> {
        let mut input = checked(bytes)?;
        let layout = Layout::read(&mut input, b"FSL1", max, range)?;
        let confirmed = match take::<1>(&mut input)?[0] {
            0 => None,
            1 => Some(u64::from_be_bytes(take(&mut input)?)),
            _ => return Err(invalid("invalid ForSt confirmation flag")),
        };
        let live = read_files(&mut input)?;
        let mut checkpoints = BTreeMap::new();
        for _ in 0..len(&mut input)? {
            let id = u64::from_be_bytes(take(&mut input)?);
            let files = read_files(&mut input)?;
            let metadata = match take::<1>(&mut input)?[0] {
                0 => None,
                1 => Some(read_path(&mut input)?),
                _ => return Err(invalid("invalid ForSt metadata flag")),
            };
            if checkpoints
                .insert(id, References { files, metadata })
                .is_some()
            {
                return Err(invalid("duplicate ForSt checkpoint"));
            }
        }
        let mut owned = HashSet::new();
        for _ in 0..len(&mut input)? {
            owned.insert(read_path(&mut input)?);
        }
        Ok((
            layout,
            Self {
                confirmed,
                live,
                checkpoints,
                owned,
            },
            unpack_entries(input)?,
        ))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn ieee_crc32() {
        assert_eq!(super::crc32(b"123456789"), 0xcbf43926);
    }
}
