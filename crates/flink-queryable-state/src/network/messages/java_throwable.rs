//! The ObjectOutputStream subset used by Flink's query exceptions.
//!
//! These subclasses add no fields to Throwable. We match the full descriptor
//! chain (including serialVersionUIDs) and read the detailMessage for the
//! default self-referencing or null cause. Nested causes are unsupported.
//! Rust-originated exceptions have an empty Java stack trace. We keep received
//! streams verbatim, including stack frames and suppressed exceptions. We do
//! not instantiate arbitrary Java classes or interpret their object graphs.

use super::message_body::{invalid, read_array, take};
use crate::exceptions::{
    KvStateException, UnknownKeyOrNamespaceException, UnknownKvStateIdException,
    UnknownKvStateKeyGroupLocationException, UnknownLocationException,
};
use crate::network::BadRequestException;
use bytes::BufMut;
use rh_common_error::Result;

const STREAM_HEADER: &[u8] = &[0xac, 0xed, 0, 5];
const TC_NULL: u8 = 0x70;
const TC_REFERENCE: u8 = 0x71;
const TC_CLASSDESC: u8 = 0x72;
const TC_OBJECT: u8 = 0x73;
const TC_STRING: u8 = 0x74;
const TC_ARRAY: u8 = 0x75;
const TC_ENDBLOCKDATA: u8 = 0x78;
const TC_LONGSTRING: u8 = 0x7c;
const BASE_HANDLE: u32 = 0x7e0000;
const SC_SERIALIZABLE: u8 = 2;
const SC_WRITE_METHOD: u8 = 1;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Class(&'static str, i64);

const BAD_REQUEST: Class = Class(
    "org.apache.flink.queryablestate.network.BadRequestException",
    3458743952407632903,
);
const UNKNOWN_KEY: Class = Class(
    "org.apache.flink.queryablestate.exceptions.UnknownKeyOrNamespaceException",
    1,
);
const UNKNOWN_ID: Class = Class(
    "org.apache.flink.queryablestate.exceptions.UnknownKvStateIdException",
    1,
);
const UNKNOWN_GROUP: Class = Class(
    "org.apache.flink.queryablestate.exceptions.UnknownKvStateKeyGroupLocationException",
    1,
);
const UNKNOWN_LOCATION: Class = Class(
    "org.apache.flink.queryablestate.exceptions.UnknownLocationException",
    9092442511708951209,
);
const FLINK_EXCEPTION: Class = Class("org.apache.flink.util.FlinkException", 450688772469004724);
const EXCEPTION: Class = Class("java.lang.Exception", -3387516993124229948);
const THROWABLE: Class = Class("java.lang.Throwable", -3042686055658047285);
const STACK_TRACE: Class = Class("[Ljava.lang.StackTraceElement;", 163864874655228473);
const EMPTY_LIST: Class = Class("java.util.Collections$EmptyList", 8842843931221139166);
const FIELDS: [(&str, &str); 4] = [
    ("cause", "Ljava/lang/Throwable;"),
    ("detailMessage", "Ljava/lang/String;"),
    ("stackTrace", "[Ljava/lang/StackTraceElement;"),
    ("suppressedExceptions", "Ljava/util/List;"),
];

/// A remote exception and its complete Java serialization stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JavaThrowable {
    exception: KvStateException,
    serialized: Vec<u8>,
}

impl JavaThrowable {
    pub fn new(exception: impl Into<KvStateException>) -> Result<Self> {
        let exception = exception.into();
        let class = match &exception {
            KvStateException::BadRequest(_) => BAD_REQUEST,
            KvStateException::UnknownKeyOrNamespace(_) => UNKNOWN_KEY,
            KvStateException::UnknownKvStateId(_) => UNKNOWN_ID,
            KvStateException::UnknownKvStateKeyGroupLocation(_) => UNKNOWN_GROUP,
            KvStateException::UnknownLocation(_) => UNKNOWN_LOCATION,
            KvStateException::Unknown { .. } => {
                return Err(invalid(
                    "unknown exceptions require their original Java stream",
                ))
            }
        };
        let (mut out, handle) = write_header(class);
        // Throwable's uninitialized cause is a reference to the object itself.
        out.push(TC_REFERENCE);
        out.put_u32(handle);
        write_string(&mut out, &exception.to_string());
        out.push(TC_ARRAY);
        write_empty_descriptor(&mut out, STACK_TRACE);
        out.push(TC_NULL);
        out.put_i32(0);
        out.push(TC_OBJECT);
        write_empty_descriptor(&mut out, EMPTY_LIST);
        out.extend_from_slice(&[TC_NULL, TC_ENDBLOCKDATA]);
        Ok(Self {
            exception,
            serialized: out,
        })
    }

    pub fn exception(&self) -> &KvStateException {
        &self.exception
    }

    pub fn as_bytes(&self) -> &[u8] {
        &self.serialized
    }

    pub fn deserialize(bytes: &[u8]) -> Result<Self> {
        let mut input = bytes;
        if take(&mut input, 4)? != STREAM_HEADER
            || read_array::<2>(&mut input)? != [TC_OBJECT, TC_CLASSDESC]
        {
            return Err(invalid("expected a Java ObjectOutputStream exception"));
        }
        let class_name = read_utf(&mut input)?;
        let uid = i64::from_be_bytes(read_array(&mut input)?);
        let class = [
            BAD_REQUEST,
            UNKNOWN_KEY,
            UNKNOWN_ID,
            UNKNOWN_GROUP,
            UNKNOWN_LOCATION,
        ]
        .into_iter()
        .find(|c| c.0 == class_name);
        let exception = if let Some(class) = class {
            if uid != class.1 {
                return Err(invalid("unexpected Java exception serialVersionUID"));
            }
            let message = read_message(bytes, class)?;
            match class {
                BAD_REQUEST => BadRequestException(message).into(),
                UNKNOWN_KEY => UnknownKeyOrNamespaceException(message).into(),
                UNKNOWN_ID => UnknownKvStateIdException(message).into(),
                UNKNOWN_GROUP => UnknownKvStateKeyGroupLocationException(message).into(),
                UNKNOWN_LOCATION => UnknownLocationException(message).into(),
                _ => unreachable!(),
            }
        } else {
            // Unknown types can have custom fields, causes and writeObject data.
            // Only the enclosing frame establishes the end of such a stream.
            KvStateException::Unknown { class_name }
        };
        Ok(Self {
            exception,
            serialized: bytes.to_vec(),
        })
    }
}

// All descriptor names, field names and type signatures used here are ASCII.
fn write_ascii(out: &mut Vec<u8>, text: &'static str) {
    out.put_u16(text.len() as u16);
    out.extend_from_slice(text.as_bytes());
}

fn write_descriptor(out: &mut Vec<u8>, class: Class, flags: u8, field_count: u16) {
    out.push(TC_CLASSDESC);
    write_ascii(out, class.0);
    out.put_i64(class.1);
    out.push(flags);
    out.put_u16(field_count);
}

fn write_empty_descriptor(out: &mut Vec<u8>, class: Class) {
    write_descriptor(out, class, SC_SERIALIZABLE, 0);
    out.push(TC_ENDBLOCKDATA);
}

/// This prefix is fixed for each known class in a fresh ObjectOutputStream.
/// Each class descriptor and each field type string consumes a wire handle.
fn write_header(class: Class) -> (Vec<u8>, u32) {
    let mut out = Vec::with_capacity(512);
    out.extend_from_slice(STREAM_HEADER);
    out.push(TC_OBJECT);
    write_empty_descriptor(&mut out, class);
    let parent = match class {
        BAD_REQUEST => None,
        UNKNOWN_LOCATION => Some(FLINK_EXCEPTION),
        _ => Some(BAD_REQUEST),
    };
    if let Some(parent) = parent {
        write_empty_descriptor(&mut out, parent);
    }
    write_empty_descriptor(&mut out, EXCEPTION);
    write_descriptor(
        &mut out,
        THROWABLE,
        SC_SERIALIZABLE | SC_WRITE_METHOD,
        FIELDS.len() as u16,
    );
    for (name, signature) in FIELDS {
        out.push(signature.as_bytes()[0]);
        write_ascii(&mut out, name);
        out.push(TC_STRING);
        write_ascii(&mut out, signature);
    }
    out.extend_from_slice(&[TC_ENDBLOCKDATA, TC_NULL]);
    let descriptors = 3 + u32::from(parent.is_some());
    (out, BASE_HANDLE + descriptors + FIELDS.len() as u32)
}

fn read_message(bytes: &[u8], class: Class) -> Result<String> {
    let (header, handle) = write_header(class);
    let mut input = bytes
        .strip_prefix(header.as_slice())
        .ok_or_else(|| invalid("unexpected Java exception class descriptors"))?;
    match read_array::<1>(&mut input)?[0] {
        TC_NULL => {}
        TC_REFERENCE if u32::from_be_bytes(read_array(&mut input)?) == handle => {}
        _ => return Err(invalid("unsupported nested Java exception cause")),
    }
    let message = match read_array::<1>(&mut input)?[0] {
        TC_STRING => read_utf(&mut input)?,
        TC_LONGSTRING => {
            let len = usize::try_from(i64::from_be_bytes(read_array(&mut input)?))
                .map_err(|_| invalid("invalid Java long string length"))?;
            decode_modified_utf8(take(&mut input, len)?)?
        }
        TC_NULL => String::new(),
        _ => return Err(invalid("invalid Java exception detailMessage")),
    };
    check_throwable_tail(input)?;
    Ok(message)
}

// Stack frames and suppressed exceptions can reference arbitrary objects.
// Check the array header and JDK collection terminators without traversing
// the object graph or allocating based on the declared element count.
fn check_throwable_tail(mut input: &[u8]) -> Result<()> {
    let count = match read_array::<1>(&mut input)?[0] {
        TC_NULL => 0,
        TC_ARRAY => {
            let mut descriptor = Vec::new();
            write_empty_descriptor(&mut descriptor, STACK_TRACE);
            descriptor.push(TC_NULL);
            input = input
                .strip_prefix(descriptor.as_slice())
                .ok_or_else(|| invalid("invalid Java stack trace descriptor"))?;
            usize::try_from(i32::from_be_bytes(read_array(&mut input)?))
                .map_err(|_| invalid("negative Java stack trace length"))?
        }
        _ => return Err(invalid("invalid Java stack trace")),
    };
    // Each stack element needs at least one token. The suppressed list ends
    // with TC_NULL (null or Collections$EmptyList) or TC_ENDBLOCKDATA
    // (ArrayList), followed by Throwable.writeObject's own terminator.
    if input.len() < count + 2 || !matches!(input, [.., TC_NULL | TC_ENDBLOCKDATA, TC_ENDBLOCKDATA])
    {
        return Err(invalid("incomplete Java Throwable data"));
    }
    Ok(())
}

// Java modified UTF-8 encodes NUL as C0 80 and encodes each UTF-16
// surrogate separately. String lengths count encoded bytes.
fn write_string(out: &mut Vec<u8>, text: &str) {
    let mut encoded = Vec::with_capacity(text.len());
    for unit in text.encode_utf16() {
        match unit {
            1..=0x7f => encoded.push(unit as u8),
            0..=0x7ff => {
                encoded.push(0xc0 | (unit >> 6) as u8);
                encoded.push(0x80 | (unit & 0x3f) as u8);
            }
            _ => {
                encoded.push(0xe0 | (unit >> 12) as u8);
                encoded.push(0x80 | ((unit >> 6) & 0x3f) as u8);
                encoded.push(0x80 | (unit & 0x3f) as u8);
            }
        }
    }
    if let Ok(len) = u16::try_from(encoded.len()) {
        out.push(TC_STRING);
        out.put_u16(len);
    } else {
        out.push(TC_LONGSTRING);
        out.put_u64(encoded.len() as u64);
    }
    out.extend_from_slice(&encoded);
}

fn read_utf(input: &mut &[u8]) -> Result<String> {
    let len = u16::from_be_bytes(read_array(input)?);
    decode_modified_utf8(take(input, len.into())?)
}

fn decode_modified_utf8(mut input: &[u8]) -> Result<String> {
    fn continuation(input: &mut &[u8]) -> Result<u16> {
        let [byte] = read_array(input)?;
        if byte & 0xc0 != 0x80 {
            return Err(invalid("invalid modified UTF-8 continuation"));
        }
        Ok(u16::from(byte & 0x3f))
    }

    let mut units = Vec::new();
    while !input.is_empty() {
        let [first] = read_array(&mut input)?;
        let unit = match first {
            1..=0x7f => first.into(),
            0xc0..=0xdf => {
                let unit = (u16::from(first & 0x1f) << 6) | continuation(&mut input)?;
                if (1..=0x7f).contains(&unit) {
                    return Err(invalid("overlong modified UTF-8 character"));
                }
                unit
            }
            0xe0..=0xef => {
                let unit = (u16::from(first & 15) << 12)
                    | (continuation(&mut input)? << 6)
                    | continuation(&mut input)?;
                if unit < 0x800 {
                    return Err(invalid("overlong modified UTF-8 character"));
                }
                unit
            }
            _ => return Err(invalid("invalid modified UTF-8 character")),
        };
        units.push(unit);
    }
    String::from_utf16(&units).map_err(|_| invalid("unpaired surrogate in Java string"))
}
