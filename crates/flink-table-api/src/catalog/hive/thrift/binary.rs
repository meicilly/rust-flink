//! TFramedTransport and strict TBinaryProtocol for the mock's IDL subset.
//! Each frame contains one message and one argument/result struct.
use crate::{Result, RhError};
use rh_common_error::ErrorCode;
use std::collections::BTreeMap;
use std::io::{Read, Write};

pub(super) const CALL: u8 = 1;
pub(super) const REPLY: u8 = 2;
pub(super) const EXCEPTION: u8 = 3;

const VERSION: u32 = 0x8001_0000;
const MAX_FRAME: usize = 8 * 1024 * 1024;
const STOP: u8 = 0;
const BOOL: u8 = 2;
const I16: u8 = 6;
const I32: u8 = 8;
const STRING: u8 = 11;
const STRUCT: u8 = 12;
const MAP: u8 = 13;
const LIST: u8 = 15;

pub(super) fn protocol(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Rpc, message)
}

#[derive(Debug)]
pub(super) enum Value {
    Bool(bool),
    I16(i16),
    I32(i32),
    Text(String),
    Struct(Fields),
    Map(BTreeMap<String, String>),
    Strings(Vec<String>),
    Structs(Vec<Fields>),
}

impl From<&str> for Value {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}

#[derive(Debug, Default)]
pub(super) struct Fields(BTreeMap<i16, Value>);

impl Fields {
    pub fn with(mut self, id: i16, value: impl Into<Value>) -> Self {
        self.0.insert(id, value.into());
        self
    }

    pub fn optional(mut self, id: i16, value: &Option<String>) -> Self {
        if let Some(s) = value {
            self.0.insert(id, Value::Text(s.clone()));
        }
        self
    }

    pub fn get(&self, id: i16) -> Option<&Value> {
        self.0.get(&id)
    }

    /// A Thrift result is either void, success (field 0), or one declared
    /// exception. A declared error also uses a REPLY message header.
    pub fn result_exception(&self) -> Result<Option<(i16, &str)>> {
        if self.0.len() > 1 {
            return Err(protocol("multiple fields in Thrift result"));
        }
        match self.0.first_key_value() {
            None | Some((0, _)) => Ok(None),
            Some((&id, Value::Struct(error))) => Ok(Some((id, error.text(1)?))),
            _ => Err(protocol("invalid declared Thrift exception")),
        }
    }

    pub fn text(&self, id: i16) -> Result<&str> {
        match self.get(id) {
            Some(Value::Text(s)) => Ok(s),
            _ => Err(protocol(format!("expected string in Thrift field {id}"))),
        }
    }

    pub fn optional_text(&self, id: i16) -> Result<Option<String>> {
        self.get(id)
            .map(|_| self.text(id).map(str::to_owned))
            .transpose()
    }

    pub fn object(&self, id: i16) -> Result<&Fields> {
        match self.get(id) {
            Some(Value::Struct(fields)) => Ok(fields),
            _ => Err(protocol(format!("expected struct in Thrift field {id}"))),
        }
    }

    pub fn strings(&self, id: i16) -> Result<&[String]> {
        match self.get(id) {
            Some(Value::Strings(values)) => Ok(values),
            _ => Err(protocol(format!(
                "expected list<string> in Thrift field {id}"
            ))),
        }
    }

    pub fn objects(&self, id: i16) -> Result<&[Fields]> {
        match self.get(id) {
            Some(Value::Structs(values)) => Ok(values),
            _ => Err(protocol(format!(
                "expected list<struct> in Thrift field {id}"
            ))),
        }
    }

    pub fn flag(&self, id: i16, default: bool) -> Result<bool> {
        match self.get(id) {
            Some(Value::Bool(value)) => Ok(*value),
            None => Ok(default),
            _ => Err(protocol(format!("expected bool in Thrift field {id}"))),
        }
    }

    pub fn properties(&self, id: i16) -> Result<BTreeMap<String, String>> {
        match self.get(id) {
            Some(Value::Map(map)) => Ok(map.clone()),
            None => Ok(BTreeMap::new()),
            _ => Err(protocol(format!("expected map in Thrift field {id}"))),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<()> {
        for (id, value) in &self.0 {
            let tag = match value {
                Value::Bool(_) => BOOL,
                Value::I16(_) => I16,
                Value::I32(_) => I32,
                Value::Text(_) => STRING,
                Value::Struct(_) => STRUCT,
                Value::Map(_) => MAP,
                Value::Strings(_) | Value::Structs(_) => LIST,
            };
            out.push(tag);
            out.extend(id.to_be_bytes());
            match value {
                Value::Bool(b) => out.push(u8::from(*b)),
                Value::I16(n) => out.extend(n.to_be_bytes()),
                Value::I32(n) => out.extend(n.to_be_bytes()),
                Value::Text(text) => put_text(out, text)?,
                Value::Struct(fields) => fields.encode(out)?,
                Value::Map(map) => {
                    out.extend([STRING, STRING]);
                    put_size(out, map.len())?;
                    for (key, value) in map {
                        put_text(out, key)?;
                        put_text(out, value)?;
                    }
                }
                Value::Strings(items) => {
                    out.push(STRING);
                    put_size(out, items.len())?;
                    for item in items {
                        put_text(out, item)?;
                    }
                }
                Value::Structs(items) => {
                    out.push(STRUCT);
                    put_size(out, items.len())?;
                    for item in items {
                        item.encode(out)?;
                    }
                }
            }
        }
        out.push(STOP);
        Ok(())
    }
}

fn put_size(out: &mut Vec<u8>, size: usize) -> Result<()> {
    if size > MAX_FRAME || out.len() > MAX_FRAME {
        return Err(protocol("Thrift frame too large"));
    }
    out.extend((size as u32).to_be_bytes());
    Ok(())
}

fn put_text(out: &mut Vec<u8>, text: &str) -> Result<()> {
    put_size(out, text.len())?;
    out.extend(text.as_bytes());
    Ok(())
}

pub(super) struct Message {
    pub kind: u8,
    pub method: String,
    pub seq: i32,
    pub fields: Fields,
}

impl Message {
    pub fn write(&self, mut stream: impl Write) -> Result<()> {
        let mut frame = Vec::new();
        frame.extend((VERSION | u32::from(self.kind)).to_be_bytes());
        put_text(&mut frame, &self.method)?;
        frame.extend(self.seq.to_be_bytes());
        self.fields.encode(&mut frame)?;
        if frame.len() > MAX_FRAME {
            return Err(protocol("Thrift frame too large"));
        }
        stream.write_all(&(frame.len() as u32).to_be_bytes())?;
        stream.write_all(&frame)?;
        Ok(())
    }

    pub fn read(mut stream: impl Read) -> Result<Self> {
        let mut size = [0; 4];
        stream.read_exact(&mut size)?;
        let size = u32::from_be_bytes(size) as usize;
        if !(13..=MAX_FRAME).contains(&size) {
            return Err(protocol("invalid Thrift frame length"));
        }
        let mut frame = vec![0; size];
        stream.read_exact(&mut frame)?;
        let mut reader = Reader(&frame);
        let version = u32::from_be_bytes(reader.bytes()?);
        if version & 0xffff_ff00 != VERSION {
            return Err(protocol("invalid Thrift binary protocol version"));
        }
        let message = Self {
            kind: version as u8,
            method: reader.text()?,
            seq: i32::from_be_bytes(reader.bytes()?),
            fields: reader.fields(0)?,
        };
        if !reader.0.is_empty() {
            return Err(protocol("trailing bytes in Thrift frame"));
        }
        Ok(message)
    }
}

struct Reader<'a>(&'a [u8]);

impl Reader<'_> {
    fn bytes<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut bytes = [0; N];
        self.0
            .read_exact(&mut bytes)
            .map_err(|_| protocol("truncated Thrift frame"))?;
        Ok(bytes)
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.bytes::<1>()?[0])
    }

    fn text(&mut self) -> Result<String> {
        let len = u32::from_be_bytes(self.bytes()?) as usize;
        let (bytes, rest) = self
            .0
            .split_at_checked(len)
            .ok_or_else(|| protocol("invalid Thrift string length"))?;
        self.0 = rest;
        std::str::from_utf8(bytes)
            .map(str::to_owned)
            .map_err(|_| protocol("invalid Thrift UTF-8"))
    }

    fn count(&mut self) -> Result<usize> {
        let count = u32::from_be_bytes(self.bytes()?) as usize;
        if count > self.0.len() || count > 100_000 {
            return Err(protocol("invalid Thrift collection length"));
        }
        Ok(count)
    }

    fn fields(&mut self, depth: u8) -> Result<Fields> {
        if depth > 16 {
            return Err(protocol("Thrift nesting limit exceeded"));
        }
        let mut fields = Fields::default();
        loop {
            let tag = self.byte()?;
            if tag == STOP {
                return Ok(fields);
            }
            let id = i16::from_be_bytes(self.bytes()?);
            let value = match tag {
                BOOL => Value::Bool(match self.byte()? {
                    0 => false,
                    1 => true,
                    _ => return Err(protocol("invalid Thrift boolean")),
                }),
                I16 => Value::I16(i16::from_be_bytes(self.bytes()?)),
                I32 => Value::I32(i32::from_be_bytes(self.bytes()?)),
                STRING => Value::Text(self.text()?),
                STRUCT => Value::Struct(self.fields(depth + 1)?),
                MAP if self.bytes::<2>()? == [STRING, STRING] => {
                    let mut map = BTreeMap::new();
                    for _ in 0..self.count()? {
                        if map.insert(self.text()?, self.text()?).is_some() {
                            return Err(protocol("duplicate Thrift map key"));
                        }
                    }
                    Value::Map(map)
                }
                LIST => {
                    let item_type = self.byte()?;
                    let range = 0..self.count()?;
                    match item_type {
                        STRING => {
                            Value::Strings(range.map(|_| self.text()).collect::<Result<_>>()?)
                        }
                        STRUCT => Value::Structs(
                            range
                                .map(|_| self.fields(depth + 1))
                                .collect::<Result<_>>()?,
                        ),
                        _ => return Err(protocol("unsupported Thrift list element type")),
                    }
                }
                _ => return Err(protocol("unsupported Thrift field type")),
            };
            if fields.0.insert(id, value).is_some() {
                return Err(protocol("duplicate Thrift field"));
            }
        }
    }
}
