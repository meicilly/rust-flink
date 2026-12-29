//! Flink DataInputView / DataOutputView encodings. Each read consumes one value.
use bytes::Bytes;
use rh_common_error::{ErrorCode, Result, RhError};

pub trait TypeSerializer<T>: Send + Sync {
    fn fixed_length(&self) -> Option<usize> {
        None
    }
    fn serialize(&self, value: &T, out: &mut Vec<u8>) -> Result<()>;
    fn deserialize(&self, input: &mut &[u8]) -> Result<T>;
}

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

fn take<'a>(input: &mut &'a [u8], count: usize) -> Result<&'a [u8]> {
    let (value, rest) = input
        .split_at_checked(count)
        .ok_or_else(|| invalid("truncated record"))?;
    *input = rest;
    Ok(value)
}

macro_rules! integer {
    ($name:ident, $t:ty) => {
        #[derive(Clone, Copy, Debug, Default)]
        pub struct $name;
        impl TypeSerializer<$t> for $name {
            fn fixed_length(&self) -> Option<usize> {
                Some(size_of::<$t>())
            }
            fn serialize(&self, value: &$t, out: &mut Vec<u8>) -> Result<()> {
                out.extend_from_slice(&value.to_be_bytes());
                Ok(())
            }
            fn deserialize(&self, input: &mut &[u8]) -> Result<$t> {
                let mut bytes = [0; size_of::<$t>()];
                bytes.copy_from_slice(take(input, size_of::<$t>())?);
                Ok(<$t>::from_be_bytes(bytes))
            }
        }
    };
}
integer!(IntSerializer, i32);
integer!(LongSerializer, i64);

#[derive(Clone, Copy, Debug, Default)]
pub struct BytesSerializer;
impl TypeSerializer<Bytes> for BytesSerializer {
    fn serialize(&self, value: &Bytes, out: &mut Vec<u8>) -> Result<()> {
        let len = i32::try_from(value.len()).map_err(|_| invalid("byte array too long"))?;
        IntSerializer.serialize(&len, out)?;
        out.extend_from_slice(value);
        Ok(())
    }
    fn deserialize(&self, input: &mut &[u8]) -> Result<Bytes> {
        let count = usize::try_from(IntSerializer.deserialize(input)?)
            .map_err(|_| invalid("negative array length"))?;
        Ok(Bytes::copy_from_slice(take(input, count)?))
    }
}

fn write_varint(mut n: u32, out: &mut Vec<u8>) {
    while n >= 128 {
        out.push(n as u8 | 0x80);
        n >>= 7;
    }
    out.push(n as u8);
}

fn read_varint(input: &mut &[u8]) -> Result<u32> {
    let mut value = 0;
    for shift in (0..=28).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 28 && byte > 7 {
            return Err(invalid("varint overflow"));
        }
        value |= u32::from(byte & 127) << shift;
        if byte < 128 {
            return Ok(value);
        }
    }
    Err(invalid("invalid varint"))
}

#[derive(Clone, Copy, Debug, Default)]
pub struct StringSerializer;

impl StringSerializer {
    // StringValue reserves length 0 for null, length 1 for the empty string.
    pub fn serialize_nullable(&self, value: Option<&str>, out: &mut Vec<u8>) -> Result<()> {
        let Some(s) = value else {
            out.push(0);
            return Ok(());
        };
        let len = i32::try_from(s.encode_utf16().count())
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| invalid("string too long"))?;
        write_varint(len as u32, out);
        for code in s.encode_utf16() {
            write_varint(code.into(), out);
        }
        Ok(())
    }

    pub fn deserialize_nullable(&self, input: &mut &[u8]) -> Result<Option<String>> {
        let len = read_varint(input)? as usize;
        if len == 0 {
            return Ok(None);
        }
        if len - 1 > input.len() {
            return Err(invalid("truncated string"));
        }
        let mut units = Vec::with_capacity(len - 1);
        for _ in 1..len {
            units.push(
                u16::try_from(read_varint(input)?)
                    .map_err(|_| invalid("invalid UTF-16 code unit"))?,
            );
        }
        String::from_utf16(&units)
            .map(Some)
            .map_err(|_| invalid("unpaired UTF-16 surrogate"))
    }
}

impl TypeSerializer<String> for StringSerializer {
    fn serialize(&self, value: &String, out: &mut Vec<u8>) -> Result<()> {
        self.serialize_nullable(Some(value), out)
    }
    fn deserialize(&self, input: &mut &[u8]) -> Result<String> {
        self.deserialize_nullable(input)?
            .ok_or_else(|| invalid("expected non-null string"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn flink_encodings_are_composable() -> Result<()> {
        let mut out = Vec::new();
        IntSerializer.serialize(&-2, &mut out)?;
        StringSerializer.serialize(&"Aé".into(), &mut out)?;
        BytesSerializer.serialize(&Bytes::from_static(b"B"), &mut out)?;
        assert_eq!(out, [255, 255, 255, 254, 3, 65, 233, 1, 0, 0, 0, 1, 66]);
        let text = "水🌊".repeat(90);
        StringSerializer.serialize(&text, &mut out)?;
        LongSerializer.serialize(&i64::MIN, &mut out)?;
        let mut input = out.as_slice();
        assert_eq!(IntSerializer.deserialize(&mut input)?, -2);
        assert_eq!(StringSerializer.deserialize(&mut input)?, "Aé");
        assert_eq!(BytesSerializer.deserialize(&mut input)?, &b"B"[..]);
        assert_eq!(StringSerializer.deserialize(&mut input)?, text);
        assert_eq!(LongSerializer.deserialize(&mut input)?, i64::MIN);
        assert!(input.is_empty());
        Ok(())
    }

    #[test]
    fn null_empty_and_malformed() -> Result<()> {
        assert_eq!(StringSerializer.deserialize_nullable(&mut &[0][..])?, None);
        assert_eq!(StringSerializer.deserialize(&mut &[1][..])?, "");
        for bytes in [&[255; 5][..], &[3, 65], &[2, 128, 128, 4], &[0]] {
            assert_eq!(
                StringSerializer.deserialize(&mut &*bytes).unwrap_err().code,
                ErrorCode::Serialization
            );
        }
        assert!(BytesSerializer.deserialize(&mut &[255; 4][..]).is_err());
        Ok(())
    }
}
