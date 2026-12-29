//! Binary batches preserve empty records, row kinds, nulls and float bits.
//! Counts and blob lengths are u32. Decoders never reserve untrusted counts.

use super::{invalid, length, put_blob, utf8, Input};
use bytes::BufMut;
use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::Result;

pub fn encode_record_batch(records: &[Vec<u8>]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.put_u32(length(records.len())?);
    for record in records {
        put_blob(&mut out, record)?;
    }
    Ok(out)
}

pub fn decode_record_batch(bytes: &[u8]) -> Result<Vec<Vec<u8>>> {
    let mut input = Input(bytes);
    let mut records = Vec::new();
    for _ in 0..input.u32()? {
        records.push(input.blob()?.to_owned());
    }
    input.complete(records)
}

/// Each row starts with its RowKind and field count. Each field carries a
/// single type tag followed by its fixed-width value or length-prefixed blob.
pub fn encode_row_batch(rows: &[RowData]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    out.put_u32(length(rows.len())?);
    for row in rows {
        out.put_u8(row.kind as u8);
        out.put_u32(length(row.arity())?);
        for field in &row.fields {
            match field {
                FieldValue::Null => out.put_u8(0),
                FieldValue::Boolean(v) => {
                    out.put_u8(1);
                    out.put_u8(u8::from(*v));
                }
                FieldValue::TinyInt(v) => {
                    out.put_u8(2);
                    out.put_i8(*v);
                }
                FieldValue::SmallInt(v) => {
                    out.put_u8(3);
                    out.put_i16(*v);
                }
                FieldValue::Int(v) => {
                    out.put_u8(4);
                    out.put_i32(*v);
                }
                FieldValue::BigInt(v) => {
                    out.put_u8(5);
                    out.put_i64(*v);
                }
                FieldValue::Float(v) => {
                    out.put_u8(6);
                    out.put_f32(*v);
                }
                FieldValue::Double(v) => {
                    out.put_u8(7);
                    out.put_f64(*v);
                }
                FieldValue::VarChar(v) => {
                    out.put_u8(8);
                    put_blob(&mut out, v.as_bytes())?;
                }
                FieldValue::VarBinary(v) => {
                    out.put_u8(9);
                    put_blob(&mut out, v)?;
                }
                FieldValue::Timestamp(v) => {
                    out.put_u8(10);
                    out.put_i64(*v);
                }
            }
        }
    }
    Ok(out)
}

pub fn decode_row_batch(bytes: &[u8]) -> Result<Vec<RowData>> {
    let mut input = Input(bytes);
    let mut rows = Vec::new();
    for _ in 0..input.u32()? {
        let kind = RowKind::from_byte(input.byte()?)?;
        let mut fields = Vec::new();
        for _ in 0..input.u32()? {
            fields.push(match input.byte()? {
                0 => FieldValue::Null,
                1 => FieldValue::Boolean(input.boolean()?),
                2 => FieldValue::TinyInt(i8::from_be_bytes(input.read()?)),
                3 => FieldValue::SmallInt(i16::from_be_bytes(input.read()?)),
                4 => FieldValue::Int(i32::from_be_bytes(input.read()?)),
                5 => FieldValue::BigInt(i64::from_be_bytes(input.read()?)),
                6 => FieldValue::Float(f32::from_be_bytes(input.read()?)),
                7 => FieldValue::Double(f64::from_be_bytes(input.read()?)),
                8 => FieldValue::VarChar(utf8(input.blob()?)?),
                9 => FieldValue::VarBinary(input.blob()?.to_owned()),
                10 => FieldValue::Timestamp(i64::from_be_bytes(input.read()?)),
                _ => return Err(invalid("unknown row field tag")),
            });
        }
        rows.push(RowData::with_kind(kind, fields));
    }
    input.complete(rows)
}
