//! Schema-directed binary rows. The portable header includes a big-endian u32
//! arity after RowKind, followed by a low-bit-first NULL bitmap. The header and
//! each variable payload are padded with zeros to an eight-byte boundary.
//! Each field occupies one big-endian eight-byte slot. Short strings and binary
//! values use the high bit and a length in byte zero, followed by up to 7 bytes.
//! Longer values use an absolute u31 offset and a u32 length.

use crate::key::{append_field, append_variable};
use bytes::Bytes;
use flink_table_common::{FieldValue as V, LogicalType as T, RowData, RowKind, Schema};
use rh_common_error::{ErrorCode, Result, RhError};

const HEADER: usize = 5;
const WORD: usize = 8;

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn align(len: usize) -> Result<usize> {
    len.checked_next_multiple_of(WORD)
        .ok_or_else(|| invalid("binary row size overflow"))
}

fn layout(arity: usize) -> Result<(usize, usize)> {
    let slots = align(HEADER + arity.div_ceil(8))?;
    let end = arity
        .checked_mul(WORD)
        .and_then(|n| slots.checked_add(n))
        .ok_or_else(|| invalid("binary row arity overflow"))?;
    Ok((slots, end))
}

fn check_zero(bytes: &[u8]) -> Result<()> {
    if bytes.iter().any(|&b| b != 0) {
        return Err(invalid("nonzero padding or NULL slot"));
    }
    Ok(())
}

/// A validated row backed by shared bytes. The schema is borrowed, never
/// serialized into the row. Cloning the row does not copy its payload.
#[derive(Debug, Clone)]
pub struct BinaryRowData<'a> {
    data: Bytes,
    schema: &'a Schema,
    kind: RowKind,
    slots: usize,
}

impl<'a> BinaryRowData<'a> {
    pub fn encode(row: &RowData, schema: &'a Schema) -> Result<Self> {
        if row.arity() != schema.columns.len() {
            return Err(invalid("row and schema arity mismatch"));
        }
        let arity = u32::try_from(row.arity()).map_err(|_| invalid("too many columns"))?;
        let (slots, fixed_end) = layout(row.arity())?;
        let mut data = vec![0; fixed_end];
        data[0] = row.kind as u8;
        data[1..HEADER].copy_from_slice(&arity.to_be_bytes());
        for (index, (field, col)) in row.fields.iter().zip(&schema.columns).enumerate() {
            let pos = slots + WORD * index;
            let mut slot = [0; WORD];
            match (field, &col.data_type) {
                (V::Null, _) if col.nullable => data[HEADER + index / 8] |= 1 << (index % 8),
                (V::Null, _) => return Err(invalid("NULL in a NOT NULL column")),
                (V::Boolean(v), T::Boolean) => slot[0] = u8::from(*v),
                (V::TinyInt(v), T::TinyInt) => slot[0] = *v as u8,
                (V::SmallInt(v), T::SmallInt) => slot[..2].copy_from_slice(&v.to_be_bytes()),
                (V::Int(v), T::Int) => slot[..4].copy_from_slice(&v.to_be_bytes()),
                (V::BigInt(v), T::BigInt) | (V::Timestamp(v), T::Timestamp { .. }) => {
                    slot = v.to_be_bytes()
                }
                (V::Float(v), T::Float) => slot[..4].copy_from_slice(&v.to_be_bytes()),
                (V::Double(v), T::Double) => slot = v.to_be_bytes(),
                (V::VarChar(v), T::VarChar) => slot = write_variable(&mut data, v.as_bytes())?,
                (V::VarBinary(v), T::VarBinary) => slot = write_variable(&mut data, v)?,
                _ => return Err(invalid("field type does not match schema")),
            }
            data[pos..pos + WORD].copy_from_slice(&slot);
        }
        Ok(Self {
            data: data.into(),
            schema,
            kind: row.kind,
            slots,
        })
    }

    /// Validate the full layout, including offsets, UTF-8 and padding, before
    /// allowing random access. A Bytes input is retained without copying.
    pub fn from_bytes(data: Bytes, schema: &'a Schema) -> Result<Self> {
        let header = data
            .first_chunk::<HEADER>()
            .ok_or_else(|| invalid("truncated header"))?;
        let kind = RowKind::from_byte(header[0])?;
        let arity = u32::from_be_bytes(header[1..].try_into().unwrap()) as usize;
        if arity != schema.columns.len() {
            return Err(invalid("row and schema arity mismatch"));
        }
        let (slots, mut end) = layout(arity)?;
        if data.len() < end {
            return Err(invalid("truncated fixed region"));
        }
        let bitmap_end = HEADER + arity.div_ceil(8);
        check_zero(&data[bitmap_end..slots])?;
        if arity % 8 != 0 && data[bitmap_end - 1] >> (arity % 8) != 0 {
            return Err(invalid("unused null bits set"));
        }
        let row = Self {
            data,
            schema,
            kind,
            slots,
        };
        for (i, col) in schema.columns.iter().enumerate() {
            let slot = row.slot(i);
            if row.null_bit(i) {
                if !col.nullable {
                    return Err(invalid("NULL in a NOT NULL column"));
                }
                check_zero(slot)?;
                continue;
            }
            match col.data_type {
                T::Boolean if slot[0] > 1 => return Err(invalid("invalid boolean")),
                T::Boolean | T::TinyInt => check_zero(&slot[1..])?,
                T::SmallInt => check_zero(&slot[2..])?,
                T::Int | T::Float => check_zero(&slot[4..])?,
                T::BigInt | T::Double | T::Timestamp { .. } => (),
                T::VarBinary | T::VarChar => {
                    let (offset, len) = variable_range(slot);
                    if let Some(offset) = offset {
                        if offset != end || len < WORD {
                            return Err(invalid("noncanonical variable offset or length"));
                        }
                        let limit = end
                            .checked_add(len)
                            .ok_or_else(|| invalid("length overflow"))?;
                        end = align(limit)?;
                        if end > row.data.len() {
                            return Err(invalid("truncated variable data"));
                        }
                        check_zero(&row.data[limit..end])?;
                    } else {
                        if len >= WORD {
                            return Err(invalid("invalid inline length"));
                        }
                        check_zero(&slot[1 + len..])?;
                    }
                    if col.data_type == T::VarChar {
                        std::str::from_utf8(row.variable(i))
                            .map_err(|_| invalid("invalid UTF-8"))?;
                    }
                }
                T::Decimal { .. } => return Err(invalid("FieldValue cannot represent DECIMAL")),
            }
        }
        if end != row.data.len() {
            return Err(invalid("trailing binary row data"));
        }
        Ok(row)
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.data
    }

    pub fn into_bytes(self) -> Bytes {
        self.data
    }

    pub fn kind(&self) -> RowKind {
        self.kind
    }

    pub fn arity(&self) -> usize {
        self.schema.columns.len()
    }

    fn slot(&self, index: usize) -> &[u8; WORD] {
        let start = self.slots + WORD * index;
        self.data[start..start + WORD].try_into().unwrap()
    }

    fn null_bit(&self, index: usize) -> bool {
        self.data[HEADER + index / 8] & (1 << (index % 8)) != 0
    }

    fn variable(&self, index: usize) -> &[u8] {
        let slot = self.slot(index);
        let (offset, len) = variable_range(slot);
        match offset {
            Some(pos) => &self.data[pos..pos + len],
            None => &slot[1..1 + len],
        }
    }

    fn data_type(&self, index: usize) -> Result<&T> {
        self.schema
            .columns
            .get(index)
            .map(|c| &c.data_type)
            .ok_or_else(|| invalid("column index out of range"))
    }

    pub fn is_null_at(&self, index: usize) -> Result<bool> {
        self.data_type(index)?;
        Ok(self.null_bit(index))
    }

    /// Borrow the UTF-8 or binary payload. Empty and NULL remain distinct.
    pub fn get_bytes(&self, index: usize) -> Result<Option<&[u8]>> {
        if !matches!(self.data_type(index)?, T::VarChar | T::VarBinary) {
            return Err(invalid("expected VARCHAR or VARBINARY"));
        }
        Ok((!self.null_bit(index)).then(|| self.variable(index)))
    }

    /// Produce the same ordered key as [`crate::encode_key`] without decoding
    /// unselected columns or materializing owned strings and byte arrays.
    pub fn encode_key(&self, columns: &[usize]) -> Result<Vec<u8>> {
        let mut key = Vec::new();
        for &index in columns {
            let ty = self.data_type(index)?;
            if matches!(ty, T::VarChar | T::VarBinary) && !self.null_bit(index) {
                append_variable(&mut key, self.variable(index), *ty == T::VarBinary);
            } else {
                append_field(&mut key, &self.get(index)?);
            }
        }
        Ok(key)
    }

    pub fn get(&self, index: usize) -> Result<V> {
        let ty = self.data_type(index)?;
        if self.null_bit(index) {
            return Ok(V::Null);
        }
        let slot = self.slot(index);
        Ok(match ty {
            T::Boolean => V::Boolean(slot[0] != 0),
            T::TinyInt => V::TinyInt(slot[0] as i8),
            T::SmallInt => V::SmallInt(i16::from_be_bytes(slot[..2].try_into().unwrap())),
            T::Int => V::Int(i32::from_be_bytes(slot[..4].try_into().unwrap())),
            T::BigInt => V::BigInt(i64::from_be_bytes(*slot)),
            T::Timestamp { .. } => V::Timestamp(i64::from_be_bytes(*slot)),
            T::Float => V::Float(f32::from_be_bytes(slot[..4].try_into().unwrap())),
            T::Double => V::Double(f64::from_be_bytes(*slot)),
            T::VarChar => V::VarChar(
                std::str::from_utf8(self.variable(index))
                    .map_err(|_| invalid("invalid UTF-8"))?
                    .to_owned(),
            ),
            T::VarBinary => V::VarBinary(self.variable(index).to_vec()),
            T::Decimal { .. } => return Err(invalid("FieldValue cannot represent DECIMAL")),
        })
    }

    pub fn decode(&self) -> Result<RowData> {
        let fields = (0..self.arity())
            .map(|i| self.get(i))
            .collect::<Result<_>>()?;
        Ok(RowData::with_kind(self.kind, fields))
    }
}

fn write_variable(data: &mut Vec<u8>, bytes: &[u8]) -> Result<[u8; WORD]> {
    let mut slot = [0; WORD];
    if bytes.len() < WORD {
        slot[0] = 0x80 | bytes.len() as u8;
        slot[1..1 + bytes.len()].copy_from_slice(bytes);
    } else {
        let offset = i32::try_from(data.len()).map_err(|_| invalid("offset too large"))?;
        let len = u32::try_from(bytes.len()).map_err(|_| invalid("value too long"))?;
        slot[..4].copy_from_slice(&offset.to_be_bytes());
        slot[4..].copy_from_slice(&len.to_be_bytes());
        data.extend_from_slice(bytes);
        data.resize(align(data.len())?, 0);
    }
    Ok(slot)
}

fn variable_range(slot: &[u8; WORD]) -> (Option<usize>, usize) {
    if slot[0] & 0x80 != 0 {
        (None, (slot[0] & 0x7f) as usize)
    } else {
        let offset = u32::from_be_bytes(slot[..4].try_into().unwrap());
        let len = u32::from_be_bytes(slot[4..].try_into().unwrap());
        (Some(offset as usize), len as usize)
    }
}
