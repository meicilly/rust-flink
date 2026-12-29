//! Big-endian channel stream v1. Each side has one stream, with interleaved
//! frames and per-channel offsets. A trailing IEEE CRC32 covers the header,
//! channel identities, flags, frame lengths and payloads, even for inline state.
use super::{invalid, owned_buffer, ChannelStateHandle, InputChannelInfo, ResultSubpartitionInfo};
use flink_core::{Buffer, DataType, SubtaskIndex};
use flink_state::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CheckpointedStateScope, StreamStateHandle,
};
use rh_common_error::Result;
use std::{collections::BTreeMap, io::Write};

const MAGIC: &[u8; 4] = b"FCS\x01";
pub(super) type Key = (u32, u32);

pub(super) trait Channel: Copy {
    const SIDE: u8;
    fn key(self) -> Key;
    fn from_key(key: Key) -> Self;
}
impl Channel for InputChannelInfo {
    const SIDE: u8 = 0;
    fn key(self) -> Key {
        (self.gate_index, self.channel_index)
    }
    fn from_key((gate_index, channel_index): Key) -> Self {
        Self {
            gate_index,
            channel_index,
        }
    }
}
impl Channel for ResultSubpartitionInfo {
    const SIDE: u8 = 1;
    fn key(self) -> Key {
        (self.partition_index, self.subpartition_index)
    }
    fn from_key((partition_index, subpartition_index): Key) -> Self {
        Self {
            partition_index,
            subpartition_index,
        }
    }
}

fn update_crc(crc: u32, data: &[u8]) -> u32 {
    const TABLE: [u32; 256] = {
        let mut table = [0; 256];
        let mut i = 0;
        while i < 256 {
            let mut x = i as u32;
            let mut bit = 0;
            while bit < 8 {
                x = (x >> 1) ^ if x & 1 == 1 { 0xedb88320 } else { 0 };
                bit += 1;
            }
            table[i] = x;
            i += 1;
        }
        table
    };
    data.iter()
        .fold(crc, |c, &b| (c >> 8) ^ TABLE[(c as u8 ^ b) as usize])
}

#[derive(Default)]
struct Index {
    offsets: Vec<u64>,
    size: u64,
}

pub(super) struct ChannelStream {
    stream: Box<dyn CheckpointStateOutputStream>,
    index: BTreeMap<Key, Index>,
    crc: u32,
}

impl ChannelStream {
    pub fn new(
        factory: &dyn CheckpointStreamFactory,
        id: u64,
        subtask: SubtaskIndex,
        side: u8,
    ) -> Result<Self> {
        let mut this = Self {
            stream: factory
                .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?,
            index: BTreeMap::new(),
            crc: !0,
        };
        this.write(MAGIC)?;
        this.write(&id.to_be_bytes())?;
        this.write(&subtask.0.to_be_bytes())?;
        this.write(&[side])?;
        Ok(this)
    }

    fn write(&mut self, bytes: &[u8]) -> Result<()> {
        self.stream.write_all(bytes)?;
        self.crc = update_crc(self.crc, bytes);
        Ok(())
    }

    pub fn append(&mut self, key: Key, data: Vec<Buffer>) -> Result<()> {
        for buffer in data {
            let offset = self.stream.position()?;
            let len = u32::try_from(buffer.readable_bytes())
                .map_err(|_| invalid("channel buffer too large"))?;
            let flags = u8::from(buffer.compressed)
                | (u8::from(buffer.data_type == DataType::DataBufferWithClearEnd) << 1);
            self.write(&key.0.to_be_bytes())?;
            self.write(&key.1.to_be_bytes())?;
            self.write(&[flags])?;
            self.write(&len.to_be_bytes())?;
            self.write(buffer.as_slice())?;
            let index = self.index.entry(key).or_default();
            index.offsets.push(offset);
            index.size += self.stream.position()? - offset;
        }
        Ok(())
    }

    pub fn finish<I: Channel>(
        mut self,
        subtask_index: SubtaskIndex,
    ) -> Result<Vec<ChannelStateHandle<I>>> {
        self.stream.write_all(&(!self.crc).to_be_bytes())?;
        let delegate = self
            .stream
            .close_and_get_handle()?
            .ok_or_else(|| invalid("empty channel stream"))?;
        Ok(self
            .index
            .into_iter()
            .map(|(key, index)| ChannelStateHandle {
                subtask_index,
                info: I::from_key(key),
                offsets: index.offsets,
                size: index.size,
                delegate: delegate.clone(),
            })
            .collect())
    }
}

fn take<const N: usize>(data: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, tail) = data
        .split_first_chunk()
        .ok_or_else(|| invalid("truncated channel state"))?;
    *data = tail;
    Ok(*bytes)
}

fn same_stream(a: &StreamStateHandle, b: &StreamStateHandle) -> bool {
    match (a, b) {
        (StreamStateHandle::Inline(x), StreamStateHandle::Inline(y)) => x == y,
        (
            StreamStateHandle::File { path: x, size: n },
            StreamStateHandle::File { path: y, size: m },
        ) => x == y && n == m,
        _ => false,
    }
}

/// Validate the entire index before returning anything to the gate. Reading
/// in physical order preserves the task's original interleaving across FIFOs.
pub(super) fn decode<I: Channel>(
    bytes: &[u8],
    handles: &[ChannelStateHandle<I>],
    expected_id: Option<u64>,
) -> Result<Vec<(I, Buffer)>> {
    let (body, checksum) = bytes
        .split_last_chunk::<4>()
        .ok_or_else(|| invalid("truncated channel CRC32"))?;
    if !update_crc(!0, body) != u32::from_be_bytes(*checksum) {
        return Err(invalid("channel state CRC32 mismatch"));
    }
    let mut data = body;
    let first = &handles[0];
    if take::<4>(&mut data)? != *MAGIC {
        return Err(invalid("unknown channel state version"));
    }
    let id = u64::from_be_bytes(take(&mut data)?);
    if expected_id.is_some_and(|expected| id != expected)
        || u32::from_be_bytes(take(&mut data)?) != first.subtask_index.0
        || take::<1>(&mut data)? != [I::SIDE]
    {
        return Err(invalid("wrong checkpoint, subtask or channel direction"));
    }
    let mut index = BTreeMap::new();
    for handle in handles {
        if handle.subtask_index != first.subtask_index
            || !same_stream(&handle.delegate, &first.delegate)
            || handle.offsets.is_empty()
            || index
                .insert(handle.info.key(), (handle.offsets.as_slice(), handle.size))
                .is_some()
        {
            return Err(invalid("inconsistent or duplicate channel handle"));
        }
    }
    let mut buffers = Vec::new();
    while !data.is_empty() {
        let start = data.len();
        let offset = (body.len() - start) as u64;
        let key = (
            u32::from_be_bytes(take(&mut data)?),
            u32::from_be_bytes(take(&mut data)?),
        );
        let (offsets, remaining) = index
            .get_mut(&key)
            .ok_or_else(|| invalid("unindexed channel buffer"))?;
        if offsets.first() != Some(&offset) {
            return Err(invalid("invalid channel offset"));
        }
        *offsets = &offsets[1..];
        let [flags] = take(&mut data)?;
        if flags > 3 {
            return Err(invalid("invalid channel buffer flags"));
        }
        let len = u32::from_be_bytes(take(&mut data)?) as usize;
        let (payload, rest) = data
            .split_at_checked(len)
            .ok_or_else(|| invalid("truncated channel buffer"))?;
        data = rest;
        *remaining = remaining
            .checked_sub((start - data.len()) as u64)
            .ok_or_else(|| invalid("channel size mismatch"))?;
        let mut buffer = owned_buffer(payload.to_vec());
        buffer.compressed = flags & 1 != 0;
        if flags & 2 != 0 {
            buffer.data_type = DataType::DataBufferWithClearEnd;
        }
        buffers.push((I::from_key(key), buffer));
    }
    if index
        .values()
        .any(|(offsets, size)| !offsets.is_empty() || *size != 0)
    {
        return Err(invalid("incomplete channel index"));
    }
    Ok(buffers)
}
