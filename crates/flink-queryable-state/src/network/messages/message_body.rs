//! A Flink message body and its corresponding MessageDeserializer.

use bytes::BufMut;
use rh_common_error::{ErrorCode, Result, RhError};

pub trait MessageBody: Sized {
    /// Append the body without the frame header or request ID.
    fn write_to(&self, out: &mut Vec<u8>) -> Result<()>;

    fn serialize(&self) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.write_to(&mut out)?;
        Ok(out)
    }

    /// Decode exactly one body, rejecting unconsumed bytes.
    fn deserialize(input: &[u8]) -> Result<Self>;
}

pub(crate) fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

pub(crate) fn read_array<const N: usize>(input: &mut &[u8]) -> Result<[u8; N]> {
    let (field, rest) = input
        .split_first_chunk()
        .ok_or_else(|| invalid("truncated field"))?;
    *input = rest;
    Ok(*field)
}

pub(crate) fn take<'a>(input: &mut &'a [u8], len: usize) -> Result<&'a [u8]> {
    let (field, rest) = input
        .split_at_checked(len)
        .ok_or_else(|| invalid("truncated payload"))?;
    *input = rest;
    Ok(field)
}

pub(crate) fn write_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    out.put_i32(i32::try_from(bytes.len()).map_err(|_| invalid("field exceeds Java int length"))?);
    out.extend_from_slice(bytes);
    Ok(())
}

pub(crate) fn read_bytes<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let len = i32::from_be_bytes(read_array(input)?);
    take(
        input,
        usize::try_from(len).map_err(|_| invalid("negative field length"))?,
    )
}

pub(crate) fn read_last_bytes(mut input: &[u8]) -> Result<Vec<u8>> {
    let field = read_bytes(&mut input)?;
    if !input.is_empty() {
        return Err(invalid("trailing bytes in message body"));
    }
    Ok(field.to_vec())
}
