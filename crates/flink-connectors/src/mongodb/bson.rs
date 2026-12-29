//! BSON on the wire, JSON values at the connector boundary. Types without a
//! JSON equivalent use MongoDB Extended JSON wrappers. Decimal128 is exposed
//! as a string containing its exact 16 bytes in wire order.

use super::serialization;
use flink_filesystems::crypto::{base64, hex};
use rh_common_error::Result;
use serde_json::{json, Map, Value};

const MAX_DEPTH: usize = 100;

pub(super) fn int64(n: i64) -> Value {
    json!({"$numberLong": n.to_string()})
}

/// A command's first field is significant, even when serde_json sorts its keys.
pub(super) fn encode_document(out: &mut Vec<u8>, doc: &Value, first: Option<&str>) -> Result<()> {
    let fields = doc
        .as_object()
        .ok_or_else(|| serialization("expected BSON document"))?;
    encode_fields(out, fields, first, 0)
}

fn encode_fields(
    out: &mut Vec<u8>,
    fields: &Map<String, Value>,
    first: Option<&str>,
    depth: usize,
) -> Result<()> {
    let start = begin(out, depth)?;
    if let Some(key) = first {
        let value = fields
            .get(key)
            .ok_or_else(|| serialization("missing BSON first field"))?;
        encode_element(out, key, value, depth)?;
    }
    for (key, value) in fields {
        if first != Some(key) {
            encode_element(out, key, value, depth)?;
        }
    }
    end(out, start)
}

fn length(n: usize) -> Result<[u8; 4]> {
    Ok(i32::try_from(n)
        .map_err(|_| serialization("BSON length overflow"))?
        .to_le_bytes())
}

fn begin(out: &mut Vec<u8>, depth: usize) -> Result<usize> {
    if depth > MAX_DEPTH {
        return Err(serialization("BSON nesting limit exceeded"));
    }
    let start = out.len();
    out.extend_from_slice(&[0; 4]);
    Ok(start)
}

fn end(out: &mut Vec<u8>, start: usize) -> Result<()> {
    out.push(0);
    let size = length(out.len() - start)?;
    out[start..start + 4].copy_from_slice(&size);
    Ok(())
}

fn encode_element(out: &mut Vec<u8>, key: &str, value: &Value, depth: usize) -> Result<()> {
    if key.as_bytes().contains(&0) {
        return Err(serialization("NUL in BSON field name"));
    }
    let tag = out.len();
    out.push(0);
    out.extend_from_slice(key.as_bytes());
    out.push(0);
    out[tag] = match value {
        Value::Null => 0x0a,
        Value::Bool(b) => {
            out.push(u8::from(*b));
            0x08
        }
        Value::Number(n) if n.is_f64() => {
            out.extend_from_slice(&n.as_f64().unwrap().to_le_bytes());
            0x01
        }
        Value::Number(n) => {
            let i = n
                .as_i64()
                .ok_or_else(|| serialization("integer outside BSON Int64 range"))?;
            if let Ok(small) = i32::try_from(i) {
                out.extend_from_slice(&small.to_le_bytes());
                0x10
            } else {
                out.extend_from_slice(&i.to_le_bytes());
                0x12
            }
        }
        Value::String(s) => {
            out.extend_from_slice(&length(s.len() + 1)?);
            out.extend_from_slice(s.as_bytes());
            out.push(0);
            0x02
        }
        Value::Array(items) => {
            let start = begin(out, depth + 1)?;
            for (i, item) in items.iter().enumerate() {
                encode_element(out, &i.to_string(), item, depth + 1)?;
            }
            end(out, start)?;
            0x04
        }
        Value::Object(fields) => {
            if let Some(kind) = encode_extended(out, fields)? {
                kind
            } else {
                encode_fields(out, fields, None, depth + 1)?;
                0x03
            }
        }
    };
    Ok(())
}

fn decode_hex<const N: usize>(value: &Value) -> Result<[u8; N]> {
    let bad = || serialization("invalid BSON hexadecimal value");
    let text = value
        .as_str()
        .filter(|s| s.len() == 2 * N && s.bytes().all(|b| b.is_ascii_hexdigit()))
        .ok_or_else(bad)?;
    let mut bytes = [0; N];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16).map_err(|_| bad())?;
    }
    Ok(bytes)
}

fn decode_base64(text: &str) -> Result<Vec<u8>> {
    let bad = || serialization("invalid BSON binary base64");
    let payload = text.trim_end_matches('=');
    if text.len() % 4 != 0 || text.len() - payload.len() > 2 {
        return Err(bad());
    }
    let mut out = Vec::with_capacity(text.len() / 4 * 3);
    let mut bits = 0;
    let mut rest = 0u16;
    for c in payload.bytes() {
        let digit = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(bad()),
        };
        rest = (rest << 6) | u16::from(digit);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((rest >> bits) as u8);
            rest &= (1 << bits) - 1;
        }
    }
    if rest != 0 {
        return Err(bad());
    }
    Ok(out)
}

/// Extended JSON scalars (notably server-generated ObjectIds) can also
/// appear as equality operands in filters. Their keys are not operators.
pub(super) fn is_extended_literal(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| {
        fields.len() == 1
            && fields.keys().any(|k| {
                matches!(
                    k.as_str(),
                    "$numberLong" | "$numberDouble" | "$date" | "$timestamp" | "$oid" | "$binary"
                )
            })
    })
}

fn encode_extended(out: &mut Vec<u8>, fields: &Map<String, Value>) -> Result<Option<u8>> {
    if fields.len() != 1 {
        return Ok(None);
    }
    let (key, value) = fields.iter().next().unwrap();
    let bad = || serialization(format!("invalid BSON {key}"));
    let kind = match key.as_str() {
        "$numberLong" | "$date" => {
            let date = key == "$date";
            let number = if date { &value["$numberLong"] } else { value };
            let n: i64 = number
                .as_str()
                .and_then(|v| v.parse().ok())
                .ok_or_else(bad)?;
            out.extend_from_slice(&n.to_le_bytes());
            if date {
                0x09
            } else {
                0x12
            }
        }
        "$numberDouble" => {
            let d: f64 = value
                .as_str()
                .and_then(|v| v.parse().ok())
                .ok_or_else(bad)?;
            out.extend_from_slice(&d.to_le_bytes());
            0x01
        }
        "$oid" => {
            out.extend_from_slice(&decode_hex::<12>(value)?);
            0x07
        }
        "$timestamp" => {
            for field in ["i", "t"] {
                let n = value[field]
                    .as_u64()
                    .and_then(|v| u32::try_from(v).ok())
                    .ok_or_else(bad)?;
                out.extend_from_slice(&n.to_le_bytes());
            }
            0x11
        }
        "$binary" => {
            let [subtype] = decode_hex(&value["subType"])?;
            let data = decode_base64(value["base64"].as_str().ok_or_else(bad)?)?;
            // The deprecated subtype 2 embeds a second length inside the payload.
            let extra = if subtype == 2 { 4 } else { 0 };
            out.extend_from_slice(&length(data.len() + extra)?);
            out.push(subtype);
            if subtype == 2 {
                out.extend_from_slice(&length(data.len())?);
            }
            out.extend_from_slice(&data);
            0x05
        }
        _ => return Ok(None),
    };
    Ok(Some(kind))
}

pub(super) fn decode_document(bytes: &[u8]) -> Result<Value> {
    let mut reader = Reader(bytes);
    let doc = reader.document(false, 0)?;
    if !reader.0.is_empty() {
        return Err(serialization("trailing bytes after BSON document"));
    }
    Ok(doc)
}

pub(super) fn decode_command(bytes: &[u8]) -> Result<(&str, Value)> {
    let doc = decode_document(bytes)?;
    // Recover the first key in wire order, before serde_json's sorting.
    let mut reader = Reader(bytes);
    reader.take(5)?; // document length and first element's type
    Ok((reader.key()?, doc))
}

/// Each nested reader is confined to its parent document, excluding the
/// parent's trailing NUL. No field can consume bytes from the next section.
struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, size: usize) -> Result<&'a [u8]> {
        let (bytes, rest) = self
            .0
            .split_at_checked(size)
            .ok_or_else(|| serialization("truncated BSON value"))?;
        self.0 = rest;
        Ok(bytes)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N]> {
        Ok(self.take(N)?.try_into().unwrap())
    }

    fn byte(&mut self) -> Result<u8> {
        Ok(self.fixed::<1>()?[0])
    }

    fn length(&mut self) -> Result<usize> {
        usize::try_from(i32::from_le_bytes(self.fixed()?))
            .map_err(|_| serialization("negative BSON length"))
    }

    fn terminated(&mut self, size: usize) -> Result<&'a [u8]> {
        self.take(size)?
            .strip_suffix(&[0])
            .ok_or_else(|| serialization("missing BSON terminator"))
    }

    fn key(&mut self) -> Result<&'a str> {
        let n = self
            .0
            .iter()
            .position(|b| *b == 0)
            .ok_or_else(|| serialization("unterminated BSON key"))?;
        std::str::from_utf8(self.terminated(n + 1)?).map_err(serialization)
    }

    fn document(&mut self, array: bool, depth: usize) -> Result<Value> {
        if depth > MAX_DEPTH {
            return Err(serialization("BSON nesting limit exceeded"));
        }
        let size = self.length()?;
        if size < 5 {
            return Err(serialization("invalid BSON document length"));
        }
        let mut body = Reader(self.terminated(size - 4)?);
        let mut fields = Map::new();
        let mut items = Vec::new();
        while !body.0.is_empty() {
            let kind = body.byte()?;
            let key = body.key()?;
            let value = body.value(kind, depth)?;
            if array {
                if key != items.len().to_string() {
                    return Err(serialization("non-sequential BSON array index"));
                }
                items.push(value);
            } else if fields.insert(key.to_owned(), value).is_some() {
                return Err(serialization("duplicate BSON key"));
            }
        }
        Ok(if array {
            Value::Array(items)
        } else {
            Value::Object(fields)
        })
    }

    fn value(&mut self, kind: u8, depth: usize) -> Result<Value> {
        Ok(match kind {
            0x01 => {
                let d = f64::from_le_bytes(self.fixed()?);
                if d.is_finite() {
                    Value::from(d)
                } else {
                    let special = if d.is_nan() {
                        "NaN"
                    } else if d.is_sign_negative() {
                        "-Infinity"
                    } else {
                        "Infinity"
                    };
                    json!({"$numberDouble": special})
                }
            }
            0x02 => {
                let len = self.length()?;
                let s = std::str::from_utf8(self.terminated(len)?).map_err(serialization)?;
                Value::String(s.to_owned())
            }
            0x03 | 0x04 => self.document(kind == 0x04, depth + 1)?,
            0x05 => {
                let len = self.length()?;
                let subtype = self.byte()?;
                let mut binary = Reader(self.take(len)?);
                if subtype == 2 && binary.length()? != binary.0.len() {
                    return Err(serialization("inconsistent BSON binary lengths"));
                }
                json!({"$binary": {"base64": base64(binary.0), "subType": hex(&[subtype])}})
            }
            0x07 => json!({"$oid": hex(self.take(12)?)}),
            0x08 => match self.byte()? {
                0 => Value::Bool(false),
                1 => Value::Bool(true),
                _ => return Err(serialization("invalid BSON Boolean")),
            },
            0x09 => json!({"$date": int64(i64::from_le_bytes(self.fixed()?))}),
            0x0a => Value::Null,
            0x10 => Value::from(i32::from_le_bytes(self.fixed()?)),
            0x11 => {
                let i = u32::from_le_bytes(self.fixed()?);
                let t = u32::from_le_bytes(self.fixed()?);
                json!({"$timestamp": {"t": t, "i": i}})
            }
            0x12 => Value::from(i64::from_le_bytes(self.fixed()?)),
            0x13 => Value::String(hex(self.take(16)?)),
            _ => return Err(serialization(format!("unsupported BSON type 0x{kind:02x}"))),
        })
    }
}
