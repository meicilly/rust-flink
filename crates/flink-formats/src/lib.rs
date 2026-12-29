//! Message-oriented Flink serialization and deserialization schemas.
//!
//! ```
//! use flink_formats::{DeserializationSchema, JsonFormat, JsonOptions};
//!
//! let schema = JsonFormat::<u64>::with_options(JsonOptions {
//!     ignore_parse_errors: true,
//!     ..JsonOptions::default()
//! })?;
//! assert_eq!(schema.deserialize_or_skip(b"42")?, Some(42));
//! assert_eq!(schema.deserialize_or_skip(b"malformed")?, None);
//! # Ok::<(), rh_common_error::RhError>(())
//! ```

pub mod csv;
pub mod csv_format_factory;
mod format_factory;
pub mod json;
pub mod json_format_factory;
mod text_row;

pub use csv::{CsvFormat, CsvOptions, CsvRecord};
pub use csv_format_factory::CsvFormatFactory;
pub use json::{JsonFormat, JsonOptions};
pub use json_format_factory::JsonFormatFactory;

use rh_common_error::{ErrorCode, Result, RhError};
use std::fmt::Display;

/// Decode one message. A source may also consume a schema through a trait object.
pub trait DeserializationSchema<T>: Send + Sync {
    fn deserialize(&self, message: &[u8]) -> Result<T>;

    /// A skipped record does not terminate the stream.
    fn deserialize_or_skip(&self, message: &[u8]) -> Result<Option<T>> {
        self.deserialize(message).map(Some)
    }

    fn is_end_of_stream(&self, _element: &T) -> bool {
        false
    }

    fn produced_type(&self) -> &'static str {
        std::any::type_name::<T>()
    }
}

pub trait SerializationSchema<T>: Send + Sync {
    fn serialize(&self, element: &T) -> Result<Vec<u8>>;
}

fn invalid(format: &str, reason: impl Display) -> RhError {
    RhError::new(ErrorCode::Serialization, format!("{format}: {reason}"))
}

fn config(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

pub mod avro;
pub mod orc;
pub mod parquet;
pub mod protobuf;
pub use avro::*;
pub use orc::*;
pub use parquet::*;
pub use protobuf::*;

/// Register each built-in in both format namespaces. Registration stops at
/// the first registry error and does not replace any existing factory.
pub fn register_builtin_format_factories(
    registry: &mut flink_table_common::factories::FactoryRegistry,
) -> rh_common_error::Result<()> {
    use flink_table_common::{
        DeserializationFormatFactory, FactoryRegistry, SerializationFormatFactory,
    };
    use std::sync::Arc;

    fn register<F>(registry: &FactoryRegistry, factory: F) -> Result<()>
    where
        F: DeserializationFormatFactory + SerializationFormatFactory + 'static,
    {
        let factory = Arc::new(factory);
        registry.register_decoding_format_factory(factory.clone())?;
        registry.register_encoding_format_factory(factory)
    }

    register(registry, ParquetFileFormatFactory)?;
    register(registry, OrcFileFormatFactory)?;
    register(registry, AvroFormatFactory)?;
    register(registry, PbFormatFactory)?;
    register(registry, JsonFormatFactory)?;
    register(registry, CsvFormatFactory)
}

#[cfg(test)]
mod factory_tests;

use flink_table_common::{Column, FieldValue as V, LogicalType as L, RowData, RowKind, Schema};
fn bad() -> RhError {
    invalid("binary", "invalid or truncated data")
}
fn take<'a>(s: &mut &'a [u8], n: usize) -> Result<&'a [u8]> {
    let (a, b) = s.split_at_checked(n).ok_or_else(bad)?;
    *s = b;
    Ok(a)
}
fn fixed<const N: usize>(s: &mut &[u8]) -> Result<[u8; N]> {
    Ok(take(s, N)?.try_into().unwrap())
}
fn put(mut x: u64, b: &mut Vec<u8>) {
    while x >= 128 {
        b.push(x as u8 | 128);
        x >>= 7
    }
    b.push(x as u8)
}
fn get(s: &mut &[u8]) -> Result<u64> {
    let mut x = 0;
    for i in 0..10 {
        let c = take(s, 1)?[0];
        if i == 9 && c > 1 {
            return Err(bad());
        }
        x |= ((c & 127) as u64) << (7 * i);
        if c < 128 {
            return Ok(x);
        }
    }
    Err(bad())
}
fn long(x: i64, b: &mut Vec<u8>) {
    put(((x << 1) ^ (x >> 63)) as u64, b)
}
fn read_long(s: &mut &[u8]) -> Result<i64> {
    let x = get(s)?;
    Ok((x >> 1) as i64 ^ -((x & 1) as i64))
}
fn kind(k: &RowKind) -> u8 {
    match k {
        RowKind::Insert => 0,
        RowKind::UpdateBefore => 1,
        RowKind::UpdateAfter => 2,
        RowKind::Delete => 3,
    }
}
fn row_kind(x: u64) -> Result<RowKind> {
    Ok(match x {
        0 => RowKind::Insert,
        1 => RowKind::UpdateBefore,
        2 => RowKind::UpdateAfter,
        3 => RowKind::Delete,
        _ => return Err(bad()),
    })
}
fn names(s: &Schema, n: &[impl AsRef<str>]) -> Result<Vec<usize>> {
    n.iter()
        .map(|x| {
            s.columns
                .iter()
                .position(|c| c.name == x.as_ref())
                .ok_or_else(|| config("unknown column"))
        })
        .collect()
}
fn check(s: &Schema, p: &[usize]) -> Result<()> {
    for (i, x) in p.iter().enumerate() {
        if *x >= s.columns.len() || p[..i].contains(x) {
            return Err(config("invalid projection"));
        }
    }
    Ok(())
}
#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Avro,
    Pb,
    Plain,
}
fn encode(t: &L, v: &V, m: Mode, b: &mut Vec<u8>) -> Result<()> {
    let num = match (t, v) {
        (L::Boolean, V::Boolean(x)) => {
            b.push(*x as u8);
            return Ok(());
        }
        (L::TinyInt, V::TinyInt(x)) => *x as i64,
        (L::SmallInt, V::SmallInt(x)) => *x as i64,
        (L::Int, V::Int(x)) => *x as i64,
        (L::BigInt | L::Decimal { .. }, V::BigInt(x)) | (L::Timestamp { .. }, V::Timestamp(x)) => {
            *x
        }
        (L::Float, V::Float(x)) => {
            b.extend(x.to_le_bytes());
            return Ok(());
        }
        (L::Double, V::Double(x)) => {
            b.extend(x.to_le_bytes());
            return Ok(());
        }
        (L::VarChar, V::VarChar(_)) | (L::VarBinary, V::VarBinary(_)) => {
            let a = match v {
                V::VarChar(x) => x.as_bytes(),
                V::VarBinary(x) => x.as_slice(),
                _ => unreachable!(),
            };
            match m {
                Mode::Avro => long(a.len() as i64, b),
                Mode::Pb => put(a.len() as u64, b),
                Mode::Plain => b.extend(u32::try_from(a.len()).map_err(|_| bad())?.to_le_bytes()),
            }
            b.extend(a);
            return Ok(());
        }
        _ => return Err(bad()),
    };
    match m {
        Mode::Avro => long(num, b),
        Mode::Pb => put(num as u64, b),
        Mode::Plain => {
            if matches!(t, L::TinyInt | L::SmallInt | L::Int) {
                b.extend((num as i32).to_le_bytes())
            } else {
                b.extend(num.to_le_bytes())
            }
        }
    }
    Ok(())
}
fn decode(t: &L, m: Mode, s: &mut &[u8], keep: bool) -> Result<V> {
    Ok(match t {
        L::Boolean => match take(s, 1)?[0] {
            0 => V::Boolean(false),
            1 => V::Boolean(true),
            _ => return Err(bad()),
        },
        L::Float => V::Float(f32::from_le_bytes(fixed(s)?)),
        L::Double => V::Double(f64::from_le_bytes(fixed(s)?)),
        L::VarChar | L::VarBinary => {
            let n = match m {
                Mode::Avro => read_long(s)? as u64,
                Mode::Pb => get(s)?,
                Mode::Plain => u32::from_le_bytes(fixed(s)?) as u64,
            };
            let a = take(s, n.try_into().map_err(|_| bad())?)?;
            if !keep {
                V::Null
            } else if matches!(t, L::VarChar) {
                V::VarChar(std::str::from_utf8(a).map_err(|_| bad())?.into())
            } else {
                V::VarBinary(a.into())
            }
        }
        _ => {
            let x = match m {
                Mode::Avro => read_long(s)?,
                Mode::Pb => get(s)? as i64,
                Mode::Plain => {
                    if matches!(t, L::TinyInt | L::SmallInt | L::Int) {
                        i32::from_le_bytes(fixed(s)?) as i64
                    } else {
                        i64::from_le_bytes(fixed(s)?)
                    }
                }
            };
            match t {
                L::TinyInt => V::TinyInt(x.try_into().map_err(|_| bad())?),
                L::SmallInt => V::SmallInt(x.try_into().map_err(|_| bad())?),
                L::Int => V::Int(x.try_into().map_err(|_| bad())?),
                L::Timestamp { .. } => V::Timestamp(x),
                _ => V::BigInt(x),
            }
        }
    })
}

#[derive(serde::Serialize, serde::Deserialize)]
struct Block {
    start: usize,
    count: usize,
    ends: Vec<usize>,
    stats: Vec<(usize, Option<String>, Option<String>)>,
}
fn magic(orc: bool) -> (&'static [u8], &'static [u8]) {
    if orc {
        (b"ORC", b"ORC\x07")
    } else {
        (b"PAR1", b"PAR1")
    }
}
fn column_file(s: &Schema, rows: &[RowData], size: usize, orc: bool) -> Result<Vec<u8>> {
    if size == 0 {
        return Err(config("zero block size"));
    }
    let (h, t) = magic(orc);
    let mut b = h.to_vec();
    let mut blocks = vec![];
    for g in rows.chunks(size) {
        let mut block = Block {
            start: b.len(),
            count: g.len(),
            ends: vec![],
            stats: vec![],
        };
        b.extend(g.iter().map(|r| kind(&r.kind)));
        for (i, c) in s.columns.iter().enumerate() {
            let off = b.len();
            b.resize(off + g.len().div_ceil(8), 0);
            let mut nulls = 0;
            let mut values = vec![];
            for (j, r) in g.iter().enumerate() {
                let v = &r.fields[i];
                if matches!(v, V::Null) {
                    if !c.nullable {
                        return Err(bad());
                    }
                    nulls += 1;
                    continue;
                }
                b[off + j / 8] |= 1 << (j % 8);
                encode(&c.data_type, v, Mode::Plain, &mut b)?;
                values.push(format!("{v:?}"))
            }
            block.ends.push(b.len());
            block.stats.push((
                nulls,
                values.iter().min().cloned(),
                values.into_iter().max(),
            ))
        }
        blocks.push(block)
    }
    let footer = serde_json::to_vec(&blocks).map_err(|_| bad())?;
    b.extend(&footer);
    b.extend(
        u32::try_from(footer.len())
            .map_err(|_| bad())?
            .to_le_bytes(),
    );
    b.extend(t);
    Ok(b)
}
fn groups(b: &[u8], s: &Schema, p: &[usize], orc: bool) -> Result<Vec<Vec<RowData>>> {
    let (h, t) = magic(orc);
    if !b.starts_with(h) || !b.ends_with(t) || b.len() < 12 {
        return Err(bad());
    }
    let end = b.len() - 8;
    let n = u32::from_le_bytes(fixed(&mut &b[end..])?) as usize;
    let pos = end.checked_sub(n).ok_or_else(bad)?;
    let blocks: Vec<Block> = serde_json::from_slice(&b[pos..end]).map_err(|_| bad())?;
    let mut out = vec![];
    let mut off = h.len();
    for g in blocks {
        if g.start != off || g.ends.len() != s.columns.len() {
            return Err(bad());
        }
        let mut data = b.get(off..pos).ok_or_else(bad)?;
        let mut rows = vec![];
        for k in take(&mut data, g.count)? {
            rows.push(RowData {
                kind: row_kind(*k as u64)?,
                fields: vec![],
            })
        }
        off += g.count;
        for &i in p {
            let start = if i == 0 { off } else { g.ends[i - 1] };
            let mut col = b[..pos].get(start..g.ends[i]).ok_or_else(bad)?;
            let bits = take(&mut col, g.count.div_ceil(8))?;
            for (j, r) in rows.iter_mut().enumerate() {
                r.fields.push(if bits[j / 8] & (1 << (j % 8)) == 0 {
                    V::Null
                } else {
                    decode(&s.columns[i].data_type, Mode::Plain, &mut col, true)?
                })
            }
            if !col.is_empty() {
                return Err(bad());
            }
        }
        off = g.ends.last().copied().unwrap_or(off);
        out.push(rows)
    }
    if off != pos {
        return Err(bad());
    }
    Ok(out)
}
#[cfg(test)]
fn sample() -> (Schema, RowData) {
    let pairs = vec![
        (L::Int, V::Int(-4)),
        (L::VarChar, V::VarChar("中文".into())),
        (L::Boolean, V::Boolean(true)),
        (L::TinyInt, V::TinyInt(-1)),
        (L::SmallInt, V::SmallInt(-5)),
        (L::BigInt, V::BigInt(-3)),
        (L::Float, V::Float(1.5)),
        (L::Double, V::Double(-3.5)),
        (L::Timestamp { precision: 3 }, V::Timestamp(10)),
        (
            L::Decimal {
                precision: 9,
                scale: 2,
            },
            V::BigInt(-512),
        ),
        (L::VarBinary, V::VarBinary(vec![255])),
        (L::Int, V::Null),
    ];
    let columns = pairs
        .iter()
        .enumerate()
        .map(|(i, (t, _))| Column {
            name: format!("f{i}"),
            data_type: t.clone(),
            nullable: true,
        })
        .collect();
    (
        Schema {
            columns,
            primary_key: Default::default(),
            watermark_column: None,
        },
        RowData {
            kind: RowKind::Delete,
            fields: pairs.into_iter().map(|x| x.1).collect(),
        },
    )
}
