//! Validate a full FKGS envelope while admitting individual selected entries
//! through the normal budget policy. The heap is private until the final CRC
//! passes, so failure drops all partially restored files.

use super::{invalid, Crc32, EntryKey, Heap, KeyGroupRange, StateKind, HEADER};
use bytes::Bytes;
use flink_state::{
    storage::StateKey, KeyGroupsStateHandle, KeyedBackendParameters, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use rh_common_fs::FileSystem;
use std::{
    collections::BTreeSet,
    io::{BufReader, ErrorKind, Read},
    sync::Arc,
};

pub(crate) fn restore<K>(
    heap: &mut Heap,
    fs: &dyn FileSystem,
    parameters: &KeyedBackendParameters<K>,
) -> Result<()> {
    let mut restored = BTreeSet::new();
    for handle in &parameters.restore_handles {
        let selected = parameters
            .key_group_range
            .intersection(handle.key_group_range());
        if selected.is_empty() {
            continue;
        }
        let full = handle
            .as_key_groups()
            .ok_or_else(|| invalid("expected full key-group snapshot"))?;
        if full.range != handle.key_group_range() {
            return Err(invalid("inconsistent key-group handle range"));
        }
        if !selected.iter().all(|g| restored.insert(g)) {
            return Err(invalid("overlapping key-group restore handles"));
        }
        let mut stream: Box<dyn Read + '_> = match &full.delegate {
            StreamStateHandle::Inline(bytes) => Box::new(bytes.as_ref()),
            StreamStateHandle::File { path, .. } => Box::new(BufReader::new(fs.open(path)?)),
        };
        let size = full.delegate.state_size();
        let input = Input {
            stream: stream.as_mut(),
            crc: Crc32::default(),
            position: 0,
            limit: size
                .checked_sub(4)
                .ok_or_else(|| invalid("missing checkpoint CRC32"))?,
        };
        input.load(heap, full, selected, parameters.max_parallelism)?;
    }
    Ok(())
}

struct Input<'a> {
    stream: &'a mut dyn Read,
    crc: Crc32,
    position: u64,
    limit: u64,
}

fn read_exact(stream: &mut dyn Read, buf: &mut [u8]) -> Result<()> {
    stream.read_exact(buf).map_err(|error| {
        if error.kind() == ErrorKind::UnexpectedEof {
            invalid("truncated checkpoint")
        } else {
            error.into()
        }
    })
}

impl Input<'_> {
    fn read(&mut self, buf: &mut [u8]) -> Result<()> {
        if buf.len() as u64 > self.limit - self.position {
            return Err(invalid("field crosses checkpoint boundary"));
        }
        read_exact(self.stream, buf)?;
        self.crc.update(buf);
        self.position += buf.len() as u64;
        Ok(())
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut buf = [0; N];
        self.read(&mut buf)?;
        Ok(buf)
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }

    fn append(&mut self, out: &mut Vec<u8>, mut len: usize) -> Result<()> {
        // A corrupt stream may advertise both an inflated file size and a
        // huge field. Grow only as data arrives, never from a count alone.
        while len != 0 {
            let n = len.min(8192);
            let start = out.len();
            out.resize(start + n, 0);
            self.read(&mut out[start..])?;
            len -= n;
        }
        Ok(())
    }

    fn bytes(&mut self) -> Result<Bytes> {
        let len = self.u32()? as usize;
        let mut out = Vec::new();
        self.append(&mut out, len)?;
        Ok(out.into())
    }

    fn value(&mut self, kind: StateKind) -> Result<Bytes> {
        let fields = match kind {
            StateKind::List => 1,
            StateKind::Map => 2,
            _ => return self.bytes(),
        };
        let count = self.u32()?;
        let mut out = count.to_be_bytes().to_vec();
        for _ in 0..count {
            for _ in 0..fields {
                let len = self.u32()?;
                out.extend(len.to_be_bytes());
                self.append(&mut out, len as usize)?;
            }
        }
        Ok(out.into())
    }

    fn group(&mut self, heap: &mut Heap, group: i32) -> Result<()> {
        for _ in 0..self.u32()? {
            let name = self.bytes()?;
            let name = Arc::<str>::from(
                std::str::from_utf8(&name).map_err(|_| invalid("invalid state name"))?,
            );
            let kind = match self.array::<1>()?[0] {
                0 => StateKind::Value,
                1 => StateKind::List,
                2 => StateKind::Map,
                3 => StateKind::Reducing,
                4 => StateKind::Aggregating,
                _ => return Err(invalid("unknown keyed state kind")),
            };
            heap.register(name.clone(), kind)
                .map_err(|_| invalid("conflicting state kinds"))?;
            let key = EntryKey {
                group,
                state: StateKey {
                    name,
                    key: self.bytes()?,
                    namespace: self.bytes()?,
                },
            };
            if heap.hot.size_of(&key) != 0 || heap.cold.contains(&key) {
                return Err(invalid("duplicate keyed state entry"));
            }
            heap.put(key, self.value(kind)?)?;
        }
        if self.position != self.limit {
            return Err(invalid("trailing data in key group"));
        }
        Ok(())
    }

    fn load(
        mut self,
        heap: &mut Heap,
        full: &KeyGroupsStateHandle,
        selected: KeyGroupRange,
        max: i32,
    ) -> Result<()> {
        if &self.array::<8>()? != HEADER || self.u32()? != max as u32 {
            return Err(invalid("invalid FKGS header or max parallelism"));
        }
        let source = KeyGroupRange::new(self.u32()? as i32, self.u32()? as i32)
            .map_err(|_| invalid("invalid checkpoint key-group range"))?;
        if source.end() >= max || source.intersection(full.range) != full.range {
            return Err(invalid("handle range outside checkpoint"));
        }
        let count = source.number_of_key_groups() as usize;
        let mut offsets = Vec::with_capacity(count + 1);
        for _ in 0..count {
            offsets.push(u64::from_be_bytes(self.array()?));
        }
        offsets.push(self.limit);
        if offsets[0] != self.position || offsets.windows(2).any(|w| w[0] >= w[1]) {
            return Err(invalid("invalid key-group index"));
        }
        let start = (full.range.start() - source.start()) as usize;
        let end = start + full.range.number_of_key_groups() as usize;
        if full.offsets != offsets[start..end] {
            return Err(invalid("handle offsets do not match checkpoint"));
        }

        let mut scratch = [0; 8192];
        for (group, end) in source.iter().zip(offsets.into_iter().skip(1)) {
            self.limit = end;
            if selected.contains(group) {
                self.group(heap, group)?;
            } else {
                // Unassigned groups still participate in the full stream CRC.
                while self.position < end {
                    let n = (end - self.position).min(scratch.len() as u64) as usize;
                    self.read(&mut scratch[..n])?;
                }
            }
        }
        let mut checksum = [0; 4];
        read_exact(self.stream, &mut checksum)?;
        if checksum != self.crc.finish().to_be_bytes() {
            return Err(invalid("checkpoint CRC32 mismatch"));
        }
        if self.stream.read(&mut [0])? != 0 {
            return Err(RhError::new(
                ErrorCode::Checkpoint,
                "checkpoint size mismatch",
            ));
        }
        Ok(())
    }
}
