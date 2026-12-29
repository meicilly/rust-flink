//! The small FlatBuffers subset used by Arrow Schema.fbs and Message.fbs.
//! Build forward and patch relative offsets. The reader follows vtables
//! (including shared vtables after their table), never writer-specific offsets.

use crate::invalid;
use rh_common_error::Result;

pub(super) fn size(n: usize) -> Result<i32> {
    n.try_into()
        .map_err(|_| invalid("Arrow offset exceeds int32"))
}

pub(super) fn pad(bytes: &mut Vec<u8>) {
    bytes.resize(bytes.len().next_multiple_of(8), 0);
}

pub(super) struct Builder(pub Vec<u8>);

impl Builder {
    pub fn new() -> Self {
        Self(vec![0; 4])
    }

    pub fn put(&mut self, pos: usize, value: &[u8]) {
        self.0[pos..pos + value.len()].copy_from_slice(value);
    }

    /// The vtable lists byte offsets of inline fields in schema order.
    pub fn table(&mut self, width: u16, slots: &[u16]) -> usize {
        let vtable = self.0.len();
        self.0
            .extend_from_slice(&(4 + 2 * slots.len() as u16).to_le_bytes());
        self.0.extend_from_slice(&width.to_le_bytes());
        for slot in slots {
            self.0.extend_from_slice(&slot.to_le_bytes());
        }
        pad(&mut self.0);
        let pos = self.0.len();
        self.0.resize(pos + width as usize, 0);
        self.put(pos, &((pos - vtable) as i32).to_le_bytes());
        pos
    }

    pub fn link(&mut self, from: usize, to: usize) -> Result<()> {
        self.put(from, &size(to - from)?.to_le_bytes());
        Ok(())
    }

    /// Align the vector data, which starts after the element count.
    pub fn vector(&mut self, from: usize, count: usize) -> Result<usize> {
        let pos = (self.0.len() + 4).next_multiple_of(8) - 4;
        self.0.resize(pos, 0);
        self.link(from, pos)?;
        self.0.extend_from_slice(&size(count)?.to_le_bytes());
        Ok(pos + 4)
    }

    pub fn string(&mut self, from: usize, value: &str) -> Result<()> {
        self.vector(from, value.len())?;
        self.0.extend_from_slice(value.as_bytes());
        self.0.push(0);
        pad(&mut self.0);
        Ok(())
    }
}

fn range(bytes: &[u8], start: usize, len: usize) -> Result<&[u8]> {
    bytes
        .get(start..)
        .and_then(|s| s.get(..len))
        .ok_or_else(|| invalid("truncated Arrow metadata"))
}

fn read<const N: usize>(bytes: &[u8], pos: usize) -> Result<[u8; N]> {
    Ok(*bytes
        .get(pos..)
        .and_then(<[u8]>::first_chunk)
        .ok_or_else(|| invalid("truncated Arrow metadata value"))?)
}

fn count(bytes: &[u8], pos: usize) -> Result<usize> {
    usize::try_from(i32::from_le_bytes(read(bytes, pos)?))
        .map_err(|_| invalid("negative Arrow metadata size"))
}

pub(super) fn nonnegative(bytes: &[u8]) -> Result<usize> {
    usize::try_from(i64::from_le_bytes(read(bytes, 0)?))
        .map_err(|_| invalid("invalid Arrow length or offset"))
}

fn target(bytes: &[u8], field: usize) -> Result<usize> {
    let offset = count(bytes, field)?;
    if offset < 4 || offset % 4 != 0 {
        return Err(invalid("invalid Arrow metadata reference"));
    }
    field
        .checked_add(offset)
        .ok_or_else(|| invalid("Arrow metadata overflow"))
}

pub(super) struct Table<'a> {
    bytes: &'a [u8],
    pos: usize,
    width: usize,
    vtable: &'a [u8],
}

impl<'a> Table<'a> {
    pub fn root(bytes: &'a [u8]) -> Result<Self> {
        Self::at(bytes, 0)
    }

    fn at(bytes: &'a [u8], field: usize) -> Result<Self> {
        let pos = target(bytes, field)?;
        let delta = i32::from_le_bytes(read(bytes, pos)?);
        let v = usize::try_from(pos as i64 - i64::from(delta))
            .map_err(|_| invalid("invalid Arrow vtable offset"))?;
        let len = u16::from_le_bytes(read(bytes, v)?) as usize;
        let vtable = range(bytes, v, len)?;
        let width = u16::from_le_bytes(read(vtable, 2)?) as usize;
        if width < 4 || len % 2 != 0 || v % 2 != 0 || delta == 0 {
            return Err(invalid("invalid Arrow vtable"));
        }
        range(bytes, pos, width)?;
        Ok(Self {
            bytes,
            pos,
            width,
            vtable,
        })
    }

    fn field(&self, slot: usize, width: usize) -> Result<Option<usize>> {
        let index = 4 + 2 * slot;
        if index >= self.vtable.len() {
            return Ok(None);
        }
        let off = u16::from_le_bytes(read(self.vtable, index)?) as usize;
        if off == 0 {
            return Ok(None);
        }
        if off < 4 || off + width > self.width || (self.pos + off) % width != 0 {
            return Err(invalid("invalid Arrow table field offset"));
        }
        Ok(Some(self.pos + off))
    }

    pub fn has(&self, slot: usize) -> Result<bool> {
        Ok(self.field(slot, 4)?.is_some())
    }

    pub fn scalar<const N: usize>(&self, slot: usize) -> Result<[u8; N]> {
        match self.field(slot, N)? {
            Some(pos) => read(self.bytes, pos),
            None => Ok([0; N]),
        }
    }

    pub fn length(&self, slot: usize) -> Result<usize> {
        nonnegative(&self.scalar::<8>(slot)?)
    }

    pub fn child(&self, slot: usize) -> Result<Self> {
        let field = self
            .field(slot, 4)?
            .ok_or_else(|| invalid("missing Arrow table"))?;
        Self::at(self.bytes, field)
    }

    fn vector_start(&self, slot: usize) -> Result<(usize, usize)> {
        let Some(field) = self.field(slot, 4)? else {
            return Ok((0, 0));
        };
        let pos = target(self.bytes, field)?;
        let len = count(self.bytes, pos)?;
        Ok((pos + 4, len))
    }

    pub fn vector(&self, slot: usize, width: usize) -> Result<&'a [u8]> {
        let (pos, len) = self.vector_start(slot)?;
        range(
            self.bytes,
            pos,
            len.checked_mul(width)
                .ok_or_else(|| invalid("Arrow vector overflow"))?,
        )
    }

    pub fn tables(&self, slot: usize) -> Result<impl Iterator<Item = Result<Self>> + 'a> {
        let (pos, len) = self.vector_start(slot)?;
        let bytes = self.bytes;
        range(
            bytes,
            pos,
            len.checked_mul(4)
                .ok_or_else(|| invalid("Arrow table vector overflow"))?,
        )?;
        Ok((0..len).map(move |i| Self::at(bytes, pos + 4 * i)))
    }

    pub fn string(&self, slot: usize) -> Result<&'a str> {
        let (pos, len) = self.vector_start(slot)?;
        if pos == 0 || range(self.bytes, pos, len + 1)?[len] != 0 {
            return Err(invalid("missing or unterminated Arrow string"));
        }
        std::str::from_utf8(&self.bytes[pos..pos + len])
            .map_err(|_| invalid("invalid Arrow field name"))
    }
}
