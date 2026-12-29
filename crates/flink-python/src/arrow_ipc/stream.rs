use super::{
    bit, bitmap,
    flatbuffer::{nonnegative, pad, size, Builder, Table},
    ArrowArray, ArrowDataType as Ty, ArrowField, ArrowRecordBatch, ArrowSchema, ArrowValues,
};
use crate::invalid;
use rh_common_error::Result;

const MARKER: [u8; 4] = [0xff; 4];
// MessageHeader and Type union discriminants in the Arrow FlatBuffers schemas.
const SCHEMA: u8 = 1;
const RECORD_BATCH: u8 = 3;
const INT: u8 = 2;
const FLOAT: u8 = 3;
const UTF8: u8 = 5;
const BOOL: u8 = 6;

fn message(tag: u8, body_len: usize) -> Result<(Builder, usize)> {
    let mut fb = Builder::new();
    let root = fb.table(24, &[4, 6, 8, 16]);
    fb.link(0, root)?;
    fb.put(root + 4, &4i16.to_le_bytes()); // MetadataVersion::V5
    fb.0[root + 6] = tag;
    fb.put(root + 16, &(body_len as i64).to_le_bytes());
    Ok((fb, root + 8))
}

fn write_message(out: &mut Vec<u8>, mut fb: Builder) -> Result<()> {
    pad(&mut fb.0);
    out.extend_from_slice(&MARKER);
    out.extend_from_slice(&size(fb.0.len())?.to_le_bytes());
    out.extend_from_slice(&fb.0);
    Ok(())
}

fn write_schema(out: &mut Vec<u8>, schema: &ArrowSchema) -> Result<()> {
    let (mut fb, header) = message(SCHEMA, 0)?;
    let table = fb.table(8, &[0, 4]); // default little endian
    fb.link(header, table)?;
    let entries = fb.vector(table + 4, schema.fields.len())?;
    fb.0.resize(entries + 4 * schema.fields.len(), 0);
    for (i, field) in schema.fields.iter().enumerate() {
        let pos = fb.table(16, &[4, 8, 9, 12]);
        fb.link(entries + i * 4, pos)?;
        fb.string(pos + 4, &field.name)?;
        fb.0[pos + 8] = u8::from(field.nullable);
        let (tag, ty) = match field.data_type {
            Ty::Int64 => {
                let ty = fb.table(12, &[4, 8]);
                fb.put(ty + 4, &64i32.to_le_bytes());
                fb.0[ty + 8] = 1; // signed
                (INT, ty)
            }
            Ty::Float64 => {
                let ty = fb.table(8, &[4]);
                fb.put(ty + 4, &2i16.to_le_bytes()); // Precision::DOUBLE
                (FLOAT, ty)
            }
            Ty::Utf8 => (UTF8, fb.table(4, &[])),
            Ty::Boolean => (BOOL, fb.table(4, &[])),
        };
        fb.0[pos + 9] = tag;
        fb.link(pos + 12, ty)?;
    }
    write_message(out, fb)
}

#[derive(Default)]
struct Body {
    bytes: Vec<u8>,
    buffers: Vec<(usize, usize)>,
}

impl Body {
    fn append(&mut self, bytes: impl IntoIterator<Item = u8>) {
        let pos = self.bytes.len();
        self.bytes.extend(bytes);
        self.buffers.push((pos, self.bytes.len() - pos));
        pad(&mut self.bytes);
    }

    fn column(&mut self, array: &ArrowArray) -> Result<()> {
        self.append(array.validity.iter().copied());
        match &array.values {
            ArrowValues::Int64(values) => self.append(values.iter().flat_map(|n| n.to_le_bytes())),
            ArrowValues::Float64(values) => {
                self.append(values.iter().flat_map(|n| n.to_le_bytes()))
            }
            ArrowValues::Boolean(values) => self.append(bitmap(values.iter().copied())),
            ArrowValues::Utf8(values) => {
                let mut offsets = vec![0i32];
                let mut end = 0;
                for s in values {
                    end += s.len();
                    offsets.push(size(end)?);
                }
                self.append(offsets.into_iter().flat_map(i32::to_le_bytes));
                self.append(values.iter().flat_map(|s| s.bytes()));
            }
        }
        Ok(())
    }
}

fn write_batch(out: &mut Vec<u8>, batch: &ArrowRecordBatch) -> Result<()> {
    let mut body = Body::default();
    for col in &batch.columns {
        body.column(col)?;
    }
    let (mut fb, header) = message(RECORD_BATCH, body.bytes.len())?;
    let table = fb.table(24, &[8, 16, 20]);
    fb.link(header, table)?;
    fb.put(table + 8, &(batch.num_rows() as i64).to_le_bytes());
    fb.vector(table + 16, batch.num_columns())?;
    for col in &batch.columns {
        fb.0.extend_from_slice(&(col.len() as i64).to_le_bytes());
        fb.0.extend_from_slice(&(col.null_count as i64).to_le_bytes());
    }
    fb.vector(table + 20, body.buffers.len())?;
    for (offset, len) in body.buffers {
        fb.0.extend_from_slice(&(offset as i64).to_le_bytes());
        fb.0.extend_from_slice(&(len as i64).to_le_bytes());
    }
    write_message(out, fb)?;
    out.extend_from_slice(&body.bytes);
    Ok(())
}

/// Encode a single schema and all batches followed by the eight-byte EOS.
pub fn encode_arrow_ipc_batches(batches: &[ArrowRecordBatch]) -> Result<Vec<u8>> {
    let first = batches
        .first()
        .ok_or_else(|| invalid("missing Arrow stream schema"))?;
    let mut out = Vec::new();
    write_schema(&mut out, &first.schema)?;
    for batch in batches {
        if batch.schema != first.schema {
            return Err(invalid("Arrow stream schema changed between batches"));
        }
        write_batch(&mut out, batch)?;
    }
    out.extend_from_slice(&MARKER);
    out.extend_from_slice(&[0; 4]);
    Ok(out)
}

pub fn encode_arrow_ipc_stream(batch: &ArrowRecordBatch) -> Result<Vec<u8>> {
    encode_arrow_ipc_batches(std::slice::from_ref(batch))
}

fn read_schema(schema: Table<'_>) -> Result<ArrowSchema> {
    if schema.scalar::<2>(0)? != [0; 2] {
        return Err(invalid("expected little-endian Arrow schema"));
    }
    let mut fields = Vec::new();
    for field in schema.tables(1)? {
        let field = field?;
        if field.has(4)? || !field.vector(5, 4)?.is_empty() {
            return Err(invalid("nested or dictionary Arrow column"));
        }
        let nullable = match field.scalar(1)? {
            [0] => false,
            [1] => true,
            _ => return Err(invalid("invalid Arrow nullability")),
        };
        let ty = field.child(3)?;
        let data_type = match field.scalar(2)? {
            [INT] if i32::from_le_bytes(ty.scalar(0)?) == 64 && ty.scalar(1)? == [1] => Ty::Int64,
            [FLOAT] if i16::from_le_bytes(ty.scalar(0)?) == 2 => Ty::Float64,
            [UTF8] => Ty::Utf8,
            [BOOL] => Ty::Boolean,
            _ => return Err(invalid("unsupported Arrow column type")),
        };
        fields.push(ArrowField::new(field.string(0)?, data_type, nullable));
    }
    Ok(ArrowSchema::new(fields))
}

// Some Arrow writers include 8- or 64-byte padding in buffer lengths.
// Only the logical bytes participate in bitmap counts and string values.
fn logical_bytes(bytes: &[u8], len: usize) -> Result<&[u8]> {
    if len > bytes.len()
        || ![len, len.next_multiple_of(8), len.next_multiple_of(64)].contains(&bytes.len())
    {
        return Err(invalid("invalid Arrow buffer length"));
    }
    Ok(&bytes[..len])
}

struct Buffers<'a> {
    descriptors: std::slice::ChunksExact<'a, u8>,
    body: &'a [u8],
    end: usize,
}

impl<'a> Buffers<'a> {
    fn next(&mut self) -> Result<&'a [u8]> {
        let entry = self
            .descriptors
            .next()
            .ok_or_else(|| invalid("missing Arrow buffer"))?;
        let offset = nonnegative(entry)?;
        let len = nonnegative(&entry[8..])?;
        if offset % 8 != 0 || offset < self.end {
            return Err(invalid("misaligned or overlapping Arrow buffers"));
        }
        let data = self
            .body
            .get(offset..)
            .and_then(|bytes| bytes.get(..len))
            .ok_or_else(|| invalid("Arrow buffer outside body"))?;
        self.end = offset + len;
        Ok(data)
    }

    fn column(&mut self, ty: Ty, n: usize, nulls: usize) -> Result<ArrowArray> {
        let validity = self.next()?;
        if nulls > n || (nulls > 0 && validity.is_empty()) {
            return Err(invalid("invalid Arrow null count"));
        }
        let validity = if validity.is_empty() {
            validity
        } else {
            logical_bytes(validity, n.div_ceil(8))?
        };
        let data = self.next()?;
        let values = match ty {
            Ty::Int64 | Ty::Float64 => {
                if n.checked_mul(8) != Some(data.len()) {
                    return Err(invalid("invalid Arrow numeric buffer size"));
                }
                let words = data.chunks_exact(8).map(|word| word.try_into().unwrap());
                if ty == Ty::Int64 {
                    ArrowValues::Int64(words.map(i64::from_le_bytes).collect())
                } else {
                    ArrowValues::Float64(words.map(f64::from_le_bytes).collect())
                }
            }
            Ty::Boolean => {
                let data = logical_bytes(data, n.div_ceil(8))?;
                ArrowValues::Boolean((0..n).map(|i| bit(data, i)).collect())
            }
            Ty::Utf8 => {
                let bytes = self.next()?;
                if n == 0 && data.is_empty() && bytes.is_empty() {
                    ArrowValues::Utf8(vec![])
                } else {
                    ArrowValues::Utf8(read_strings(n, data, bytes)?)
                }
            }
        };
        let array = ArrowArray::new(values, validity.to_vec())?;
        if array.null_count != nulls {
            return Err(invalid("Arrow validity bitmap and null count differ"));
        }
        Ok(array)
    }
}

fn read_strings(n: usize, offsets: &[u8], bytes: &[u8]) -> Result<Vec<String>> {
    let len = n
        .checked_add(1)
        .and_then(|count| count.checked_mul(4))
        .ok_or_else(|| invalid("Arrow UTF-8 offsets overflow"))?;
    let offsets = logical_bytes(offsets, len)?;
    if !offsets.starts_with(&[0; 4]) {
        return Err(invalid("invalid Arrow UTF-8 offset buffer"));
    }
    let mut start = 0;
    let mut values = Vec::new();
    for word in offsets[4..].chunks_exact(4) {
        let end = i32::from_le_bytes(word.try_into().unwrap()) as usize;
        let data = bytes
            .get(start..end)
            .ok_or_else(|| invalid("invalid Arrow UTF-8 range"))?;
        values.push(
            std::str::from_utf8(data)
                .map_err(|_| invalid("invalid Arrow UTF-8"))?
                .to_owned(),
        );
        start = end;
    }
    logical_bytes(bytes, start)?;
    Ok(values)
}

fn read_batch(schema: &ArrowSchema, batch: Table<'_>, body: &[u8]) -> Result<ArrowRecordBatch> {
    if batch.has(3)? || !batch.vector(4, 8)?.is_empty() {
        return Err(invalid("compressed or variadic Arrow batch"));
    }
    let n = batch.length(0)?;
    let nodes = batch.vector(1, 16)?.chunks_exact(16);
    if nodes.len() != schema.fields.len() || (nodes.len() == 0 && n != 0) {
        return Err(invalid("invalid Arrow field node count"));
    }
    let mut buffers = Buffers {
        descriptors: batch.vector(2, 16)?.chunks_exact(16),
        body,
        end: 0,
    };
    let mut columns = Vec::new();
    for (node, field) in nodes.zip(&schema.fields) {
        if nonnegative(node)? != n {
            return Err(invalid("Arrow field length differs from batch"));
        }
        columns.push(buffers.column(field.data_type, n, nonnegative(&node[8..])?)?);
    }
    if buffers.descriptors.len() != 0 || buffers.end.next_multiple_of(8) != body.len() {
        return Err(invalid("unexpected Arrow buffers or body length"));
    }
    ArrowRecordBatch::new(schema.clone(), columns)
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (data, rest) = input
        .split_at_checked(n)
        .ok_or_else(|| invalid("truncated Arrow stream"))?;
    *input = rest;
    Ok(data)
}

/// Decode one complete stream. Reject missing EOS, trailing data, and
/// unsupported metadata before interpreting any column buffers.
pub fn decode_arrow_ipc_stream(mut input: &[u8]) -> Result<Vec<ArrowRecordBatch>> {
    let mut schema = None;
    let mut batches = Vec::new();
    loop {
        if take(&mut input, 4)? != MARKER {
            return Err(invalid("invalid Arrow continuation marker"));
        }
        let len = i32::from_le_bytes(take(&mut input, 4)?.try_into().unwrap());
        if len == 0 {
            if schema.is_none() || !input.is_empty() {
                return Err(invalid("missing Arrow schema or trailing bytes after EOS"));
            }
            return Ok(batches);
        }
        if len < 0 || len % 8 != 0 {
            return Err(invalid("invalid padded Arrow metadata length"));
        }
        let message = Table::root(take(&mut input, len as usize)?)?;
        let body_len = message.length(3)?;
        if !matches!(i16::from_le_bytes(message.scalar(0)?), 3 | 4) || body_len % 8 != 0 {
            return Err(invalid("invalid Arrow version or body alignment"));
        }
        let body = take(&mut input, body_len)?;
        let header = message.child(2)?;
        match (message.scalar(1)?, &schema) {
            ([SCHEMA], None) if body.is_empty() => schema = Some(read_schema(header)?),
            ([RECORD_BATCH], Some(schema)) => batches.push(read_batch(schema, header, body)?),
            _ => return Err(invalid("unexpected Arrow IPC message")),
        }
    }
}
