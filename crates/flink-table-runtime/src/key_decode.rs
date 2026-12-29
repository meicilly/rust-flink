//! Recover grouping columns, histogram values and materialized rows from state.

use flink_table_common::FieldValue as V;
use rh_common_error::{ErrorCode, Result, RhError};

fn invalid() -> RhError {
    RhError::new(ErrorCode::Serialization, "invalid encoded table key")
}

fn read<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (bytes, rest) = input.split_first_chunk::<N>().ok_or_else(invalid)?;
    *input = rest;
    Ok(*bytes)
}

fn unescape(input: &mut &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    loop {
        match read::<1>(input)?[0] {
            0 => match read::<1>(input)?[0] {
                0 => return Ok(bytes),
                255 => bytes.push(0),
                _ => return Err(invalid()),
            },
            b => bytes.push(b),
        }
    }
}

pub(crate) fn decode_fields(mut input: &[u8]) -> Result<Vec<V>> {
    let mut fields = Vec::new();
    while !input.is_empty() {
        let value = match read::<1>(&mut input)?[0] {
            0 => V::Null,
            1 => match read::<1>(&mut input)?[0] {
                0 => V::Boolean(false),
                1 => V::Boolean(true),
                _ => return Err(invalid()),
            },
            2 => V::TinyInt(i8::from_be_bytes(read(&mut input)?) ^ i8::MIN),
            3 => V::SmallInt(i16::from_be_bytes(read(&mut input)?) ^ i16::MIN),
            4 => V::Int(i32::from_be_bytes(read(&mut input)?) ^ i32::MIN),
            5 => V::BigInt(i64::from_be_bytes(read(&mut input)?) ^ i64::MIN),
            6 => {
                let n = u32::from_be_bytes(read(&mut input)?);
                V::Float(f32::from_bits(if n >> 31 == 0 {
                    !n
                } else {
                    n ^ (1 << 31)
                }))
            }
            7 => {
                let n = u64::from_be_bytes(read(&mut input)?);
                V::Double(f64::from_bits(if n >> 63 == 0 {
                    !n
                } else {
                    n ^ (1 << 63)
                }))
            }
            8 => V::VarChar(String::from_utf8(unescape(&mut input)?).map_err(|_| invalid())?),
            9 => V::VarBinary(unescape(&mut input)?),
            10 => V::Timestamp(i64::from_be_bytes(read(&mut input)?) ^ i64::MIN),
            _ => return Err(invalid()),
        };
        fields.push(value);
    }
    Ok(fields)
}
