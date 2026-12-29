//! Protobuf primitives used by Hadoop IPC. Encoders append to the given buffer.
//! Decoders return a value and the number of bytes consumed, so a caller can
//! read successive fields or delimited messages from the same packet.
use rh_common_error::{ErrorCode, Result, RhError};

pub(crate) fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

/// A message that can be written bare or with a Java `MessageLite` length prefix.
pub trait ProtoMessage: Sized {
    /// Append all fields in wire format.
    fn encode_proto(&self, buf: &mut Vec<u8>);

    /// Decode one complete message within the supplied bounds.
    fn decode_proto(buf: &[u8]) -> Result<Self>;

    /// Serialize without a length prefix.
    fn to_proto_bytes(&self) -> Vec<u8> {
        let mut buf = Vec::new();
        self.encode_proto(&mut buf);
        buf
    }

    /// Append a varint32 length followed by the serialized message.
    fn encode_delimited(&self, buf: &mut Vec<u8>) {
        // Reserve the common one-byte length in place. Larger messages need
        // just one shift, with no temporary allocation per nested field.
        let start = buf.len();
        buf.push(0);
        self.encode_proto(buf);
        let end = buf.len();
        let mut len = end - start - 1;
        let mut pos = start;
        if len >= 128 {
            let extra = (len.ilog2() / 7) as usize;
            buf.resize(end + extra, 0);
            buf.copy_within(start + 1..end, start + 1 + extra);
            while len >= 128 {
                buf[pos] = len as u8 | 0x80;
                pos += 1;
                len >>= 7;
            }
        }
        buf[pos] = len as u8;
    }

    /// Parse the first delimited message and return its total framed length.
    fn decode_delimited(buf: &[u8]) -> Result<(Self, usize)> {
        let (payload, used) = decode_delimited(buf)?;
        Ok((Self::decode_proto(payload)?, used))
    }
}

/// The wire types used by Hadoop's schemas.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum WireType {
    /// Base-128 integer, boolean or enum.
    Varint = 0,
    /// Eight bytes in little-endian order.
    Fixed64 = 1,
    /// Length-prefixed bytes, text or message.
    LengthDelimited = 2,
    /// Four bytes in little-endian order.
    Fixed32 = 5,
}

impl TryFrom<u8> for WireType {
    type Error = RhError;

    fn try_from(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Self::Varint),
            1 => Ok(Self::Fixed64),
            2 => Ok(Self::LengthDelimited),
            5 => Ok(Self::Fixed32),
            _ => Err(invalid("unsupported protobuf wire type")),
        }
    }
}

/// Write an unsigned base-128 integer, least significant group first.
pub fn encode_varint(mut value: u64, buf: &mut Vec<u8>) {
    while value >= 128 {
        buf.push(value as u8 | 0x80);
        value >>= 7;
    }
    buf.push(value as u8);
}

/// Read at most ten bytes, including at most one data bit in byte ten.
pub fn decode_varint(buf: &[u8]) -> Result<(u64, usize)> {
    let mut value = 0;
    for (i, &byte) in buf.iter().take(10).enumerate() {
        if i == 9 && byte > 1 {
            return Err(invalid("protobuf varint overflow"));
        }
        value |= u64::from(byte & 0x7f) << (7 * i);
        if byte < 128 {
            return Ok((value, i + 1));
        }
    }
    Err(invalid("truncated protobuf varint"))
}

/// Encode a `uint32` value.
pub fn encode_uint32(value: u32, buf: &mut Vec<u8>) {
    encode_varint(value.into(), buf);
}

/// Decode a varint that fits in five bytes and 32 bits.
pub fn decode_uint32(buf: &[u8]) -> Result<(u32, usize)> {
    let (value, used) = decode_varint(buf)?;
    if used > 5 || value > u32::MAX.into() {
        return Err(invalid("protobuf uint32 overflow"));
    }
    Ok((value as u32, used))
}

/// Encode an `int32`, sign extending negative values to ten bytes.
pub fn encode_int32(value: i32, buf: &mut Vec<u8>) {
    encode_varint(value as u64, buf);
}

/// Decode a 32-bit integer, allowing a sign-extended negative value.
pub fn decode_int32(buf: &[u8]) -> Result<(i32, usize)> {
    let (value, used) = decode_varint(buf)?;
    if value > u32::MAX.into() && value < i32::MIN as u64 {
        return Err(invalid("protobuf int32 overflow"));
    }
    Ok((value as i32, used))
}

/// Encode an `int64` in two's complement.
pub fn encode_int64(value: i64, buf: &mut Vec<u8>) {
    encode_varint(value as u64, buf);
}

/// Decode a two's complement `int64`.
pub fn decode_int64(buf: &[u8]) -> Result<(i64, usize)> {
    let (value, used) = decode_varint(buf)?;
    Ok((value as i64, used))
}

/// Encode a boolean as zero or one.
pub fn encode_bool(value: bool, buf: &mut Vec<u8>) {
    buf.push(value.into());
}

/// Read a boolean using the Java protobuf convention that any nonzero value is true.
pub fn decode_bool(buf: &[u8]) -> Result<(bool, usize)> {
    let (value, used) = decode_varint(buf)?;
    Ok((value != 0, used))
}

/// Read the numeric value of an enum.
pub use decode_int32 as decode_enum;
/// Write the numeric value of an enum.
pub use encode_int32 as encode_enum;

/// Map signed 32-bit values to unsigned integers in order 0, -1, 1, -2, 2, ...
pub fn zigzag_encode32(value: i32) -> u32 {
    ((value << 1) ^ (value >> 31)) as u32
}

/// Invert the 32-bit ZigZag mapping.
pub fn zigzag_decode32(value: u32) -> i32 {
    (value >> 1) as i32 ^ -((value & 1) as i32)
}

/// Map signed 64-bit values to unsigned integers by interleaving signs.
pub fn zigzag_encode64(value: i64) -> u64 {
    ((value << 1) ^ (value >> 63)) as u64
}

/// Invert the 64-bit ZigZag mapping.
pub fn zigzag_decode64(value: u64) -> i64 {
    (value >> 1) as i64 ^ -((value & 1) as i64)
}

/// Write a ZigZag-encoded `sint32`.
pub fn encode_sint32(value: i32, buf: &mut Vec<u8>) {
    encode_uint32(zigzag_encode32(value), buf);
}

/// Read a ZigZag-encoded `sint32`.
pub fn decode_sint32(buf: &[u8]) -> Result<(i32, usize)> {
    let (value, used) = decode_uint32(buf)?;
    Ok((zigzag_decode32(value), used))
}

/// Write a ZigZag-encoded `sint64`.
pub fn encode_sint64(value: i64, buf: &mut Vec<u8>) {
    encode_varint(zigzag_encode64(value), buf);
}

/// Read a ZigZag-encoded `sint64`.
pub fn decode_sint64(buf: &[u8]) -> Result<(i64, usize)> {
    let (value, used) = decode_varint(buf)?;
    Ok((zigzag_decode64(value), used))
}

/// Write a little-endian fixed-width 32-bit value.
pub fn encode_fixed32(value: u32, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Read a little-endian fixed-width 32-bit value.
pub fn decode_fixed32(buf: &[u8]) -> Result<(u32, usize)> {
    let bytes = buf
        .first_chunk()
        .ok_or_else(|| invalid("truncated fixed32"))?;
    Ok((u32::from_le_bytes(*bytes), 4))
}

/// Write a little-endian fixed-width 64-bit value.
pub fn encode_fixed64(value: u64, buf: &mut Vec<u8>) {
    buf.extend_from_slice(&value.to_le_bytes());
}

/// Read a little-endian fixed-width 64-bit value.
pub fn decode_fixed64(buf: &[u8]) -> Result<(u64, usize)> {
    let bytes = buf
        .first_chunk()
        .ok_or_else(|| invalid("truncated fixed64"))?;
    Ok((u64::from_le_bytes(*bytes), 8))
}

/// Write the key preceding a field's encoded value.
pub fn encode_key(number: u32, wire: WireType, buf: &mut Vec<u8>) {
    encode_varint((u64::from(number) << 3) | wire as u64, buf);
}

/// Read a nonzero 29-bit field number, wire type and key length.
pub fn decode_key(buf: &[u8]) -> Result<(u32, WireType, usize)> {
    let (key, used) = decode_uint32(buf)?;
    if key >> 3 == 0 {
        return Err(invalid("protobuf field number zero"));
    }
    Ok((key >> 3, WireType::try_from((key & 7) as u8)?, used))
}

/// Append a serialized payload with the varint32 prefix used by Hadoop IPC.
pub fn encode_delimited(payload: &[u8], buf: &mut Vec<u8>) {
    encode_varint(payload.len() as u64, buf);
    buf.extend_from_slice(payload);
}

/// Borrow one complete delimited payload. The byte count includes the prefix.
pub fn decode_delimited(buf: &[u8]) -> Result<(&[u8], usize)> {
    let (len, prefix) = decode_uint32(buf)?;
    if len > i32::MAX as u32 {
        return Err(invalid("protobuf length exceeds Java message size"));
    }
    let end = prefix + len as usize;
    let payload = buf
        .get(prefix..end)
        .ok_or_else(|| invalid("truncated protobuf payload"))?;
    Ok((payload, end))
}

/// Borrow the contents of a `bytes` field.
pub use decode_delimited as decode_bytes;
/// Write a `bytes` field's length and contents.
pub use encode_delimited as encode_bytes;

/// Write a UTF-8 string with its byte length.
pub fn encode_string(value: &str, buf: &mut Vec<u8>) {
    encode_bytes(value.as_bytes(), buf);
}

/// Read a string, rejecting invalid UTF-8.
pub fn decode_string(buf: &[u8]) -> Result<(&str, usize)> {
    let (bytes, used) = decode_bytes(buf)?;
    let value = std::str::from_utf8(bytes).map_err(|_| invalid("invalid protobuf UTF-8"))?;
    Ok((value, used))
}

/// Write a length-delimited nested message.
pub fn encode_message(value: &impl ProtoMessage, buf: &mut Vec<u8>) {
    value.encode_delimited(buf);
}

/// Read a nested message within its declared bounds.
pub fn decode_message<M: ProtoMessage>(buf: &[u8]) -> Result<(M, usize)> {
    M::decode_delimited(buf)
}

/// Return the byte count of an unknown field's value, starting after its key.
pub fn skip_field(wire: WireType, buf: &[u8]) -> Result<usize> {
    Ok(match wire {
        WireType::Varint => decode_varint(buf)?.1,
        WireType::Fixed64 => decode_fixed64(buf)?.1,
        WireType::LengthDelimited => decode_delimited(buf)?.1,
        WireType::Fixed32 => decode_fixed32(buf)?.1,
    })
}
