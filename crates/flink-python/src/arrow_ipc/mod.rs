//! Arrow IPC streams for flat, uncompressed, little-endian record batches.
//! A stream has one schema, zero or more batches and an explicit end marker.
//! Row kinds are a Flink concern. The runner retains them in input order
//! outside the Arrow columns, so UDFs see only the declared arguments.

mod flatbuffer;
mod stream;

pub use stream::{decode_arrow_ipc_stream, encode_arrow_ipc_batches, encode_arrow_ipc_stream};

use crate::invalid;
use flink_table_common::{FieldValue as F, RowData};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ArrowDataType {
    Int64,
    Float64,
    Utf8,
    Boolean,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrowField {
    pub name: String,
    pub data_type: ArrowDataType,
    pub nullable: bool,
}

impl ArrowField {
    pub fn new(name: impl Into<String>, data_type: ArrowDataType, nullable: bool) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArrowSchema {
    pub fields: Vec<ArrowField>,
}

impl ArrowSchema {
    pub fn new(fields: Vec<ArrowField>) -> Self {
        Self { fields }
    }

    pub(crate) fn check_names(&self) -> Result<()> {
        let mut names = std::collections::HashSet::new();
        for field in &self.fields {
            if field.name.is_empty() || !names.insert(&field.name) {
                return Err(invalid("expected unique, nonempty Arrow column names"));
            }
        }
        Ok(())
    }
}

/// Typed value slots. A slot at a null position has no semantic value.
#[derive(Debug, Clone, PartialEq)]
pub enum ArrowValues {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Utf8(Vec<String>),
    Boolean(Vec<bool>),
}

#[derive(Debug, Clone, PartialEq)]
pub struct ArrowArray {
    values: ArrowValues,
    validity: Vec<u8>,
    null_count: usize,
}

fn bit(bytes: &[u8], i: usize) -> bool {
    bytes[i / 8] & (1 << (i % 8)) != 0
}

fn bitmap(bits: impl ExactSizeIterator<Item = bool>) -> Vec<u8> {
    let mut bytes = vec![0; bits.len().div_ceil(8)];
    for (i, set) in bits.enumerate() {
        bytes[i / 8] |= u8::from(set) << (i % 8);
    }
    bytes
}

impl ArrowArray {
    /// The least significant bit represents the first slot. An empty
    /// validity buffer denotes an all-valid array, including length zero.
    pub fn new(values: ArrowValues, mut validity: Vec<u8>) -> Result<Self> {
        let len = match &values {
            ArrowValues::Int64(v) => v.len(),
            ArrowValues::Float64(v) => v.len(),
            ArrowValues::Utf8(v) => v.len(),
            ArrowValues::Boolean(v) => v.len(),
        };
        let mut null_count = 0;
        if !validity.is_empty() {
            if validity.len() != len.div_ceil(8) {
                return Err(invalid("invalid Arrow validity bitmap length"));
            }
            if len % 8 != 0 {
                validity[len / 8] &= (1 << (len % 8)) - 1;
            }
            null_count = len
                - validity
                    .iter()
                    .map(|b| b.count_ones() as usize)
                    .sum::<usize>();
            if null_count == 0 {
                validity.clear();
            }
        }
        Ok(Self {
            values,
            validity,
            null_count,
        })
    }

    fn from_options<T: Default>(slots: Vec<Option<T>>, wrap: fn(Vec<T>) -> ArrowValues) -> Self {
        let validity = bitmap(slots.iter().map(Option::is_some));
        let values = slots.into_iter().map(Option::unwrap_or_default).collect();
        Self::new(wrap(values), validity).expect("bitmap has one bit per slot")
    }

    pub fn int64(slots: Vec<Option<i64>>) -> Self {
        Self::from_options(slots, ArrowValues::Int64)
    }

    pub fn float64(slots: Vec<Option<f64>>) -> Self {
        Self::from_options(slots, ArrowValues::Float64)
    }

    pub fn utf8(slots: Vec<Option<String>>) -> Self {
        Self::from_options(slots, ArrowValues::Utf8)
    }

    pub fn boolean(slots: Vec<Option<bool>>) -> Self {
        Self::from_options(slots, ArrowValues::Boolean)
    }

    pub fn values(&self) -> &ArrowValues {
        &self.values
    }

    pub fn validity(&self) -> &[u8] {
        &self.validity
    }

    pub fn null_count(&self) -> usize {
        self.null_count
    }

    pub fn is_null(&self, i: usize) -> bool {
        !self.validity.is_empty() && !bit(&self.validity, i)
    }

    pub fn len(&self) -> usize {
        match &self.values {
            ArrowValues::Int64(v) => v.len(),
            ArrowValues::Float64(v) => v.len(),
            ArrowValues::Utf8(v) => v.len(),
            ArrowValues::Boolean(v) => v.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn data_type(&self) -> ArrowDataType {
        match self.values {
            ArrowValues::Int64(_) => ArrowDataType::Int64,
            ArrowValues::Float64(_) => ArrowDataType::Float64,
            ArrowValues::Utf8(_) => ArrowDataType::Utf8,
            ArrowValues::Boolean(_) => ArrowDataType::Boolean,
        }
    }

    fn value(&self, i: usize) -> F {
        if self.is_null(i) {
            return F::Null;
        }
        match &self.values {
            ArrowValues::Int64(v) => F::BigInt(v[i]),
            ArrowValues::Float64(v) => F::Double(v[i]),
            ArrowValues::Utf8(v) => F::VarChar(v[i].clone()),
            ArrowValues::Boolean(v) => F::Boolean(v[i]),
        }
    }

    fn from_fields(ty: ArrowDataType, rows: &[RowData], index: usize) -> Result<Self> {
        let fields = rows.iter().map(|row| &row.fields[index]);
        let validity = bitmap(fields.clone().map(|v| !v.is_null()));
        let mismatch = || invalid(format!("expected {ty:?} in Arrow column {index}"));
        let values = match ty {
            ArrowDataType::Int64 => ArrowValues::Int64(
                fields
                    .map(|v| match v {
                        F::Null => Ok(0),
                        F::TinyInt(_) | F::SmallInt(_) | F::Int(_) | F::BigInt(_) => {
                            v.as_i64().ok_or_else(mismatch)
                        }
                        _ => Err(mismatch()),
                    })
                    .collect::<Result<_>>()?,
            ),
            ArrowDataType::Float64 => ArrowValues::Float64(
                fields
                    .map(|v| match v {
                        F::Null => Ok(0.0),
                        F::Float(x) => Ok(f64::from(*x)),
                        F::Double(x) => Ok(*x),
                        _ => Err(mismatch()),
                    })
                    .collect::<Result<_>>()?,
            ),
            ArrowDataType::Utf8 => ArrowValues::Utf8(
                fields
                    .map(|v| match v {
                        F::Null => Ok(String::new()),
                        F::VarChar(x) => Ok(x.clone()),
                        _ => Err(mismatch()),
                    })
                    .collect::<Result<_>>()?,
            ),
            ArrowDataType::Boolean => ArrowValues::Boolean(
                fields
                    .map(|v| match v {
                        F::Null => Ok(false),
                        F::Boolean(x) => Ok(*x),
                        _ => Err(mismatch()),
                    })
                    .collect::<Result<_>>()?,
            ),
        };
        Self::new(values, validity)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct ArrowRecordBatch {
    schema: ArrowSchema,
    columns: Vec<ArrowArray>,
}

impl ArrowRecordBatch {
    pub fn new(schema: ArrowSchema, columns: Vec<ArrowArray>) -> Result<Self> {
        if schema.fields.len() != columns.len() {
            return Err(invalid("Arrow schema and column count differ"));
        }
        for (field, col) in schema.fields.iter().zip(&columns) {
            if field.data_type != col.data_type()
                || col.len() != columns[0].len()
                || (!field.nullable && col.null_count() != 0)
            {
                return Err(invalid(format!("invalid Arrow column {}", field.name)));
            }
        }
        Ok(Self { schema, columns })
    }

    pub fn schema(&self) -> &ArrowSchema {
        &self.schema
    }

    pub fn columns(&self) -> &[ArrowArray] {
        &self.columns
    }

    pub fn num_rows(&self) -> usize {
        self.columns.first().map_or(0, ArrowArray::len)
    }

    pub fn num_columns(&self) -> usize {
        self.columns.len()
    }

    /// Project the fields of Flink rows into the physical Arrow types.
    pub fn from_rows(schema: ArrowSchema, rows: &[RowData]) -> Result<Self> {
        if (schema.fields.is_empty() && !rows.is_empty())
            || rows.iter().any(|row| row.arity() != schema.fields.len())
        {
            return Err(invalid("invalid Arrow input arity"));
        }
        let columns = schema
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| ArrowArray::from_fields(f.data_type, rows, i))
            .collect::<Result<_>>()?;
        Self::new(schema, columns)
    }

    /// Materialize insert rows, using BigInt and Double for 64-bit numbers.
    pub fn to_rows(&self) -> Vec<RowData> {
        (0..self.num_rows())
            .map(|i| RowData::insert(self.columns.iter().map(|col| col.value(i)).collect()))
            .collect()
    }

    /// JSON rows may be named objects or positional arrays.
    pub fn from_json_rows(schema: ArrowSchema, rows: &[Value]) -> Result<Self> {
        schema.check_names()?;
        let mut parsed = Vec::with_capacity(rows.len());
        for row in rows {
            let width = match row {
                Value::Object(map) => map.len(),
                Value::Array(array) => array.len(),
                _ => return Err(invalid("expected JSON object or array")),
            };
            if width != schema.fields.len() {
                return Err(invalid("invalid Arrow JSON row width"));
            }
            let mut fields = Vec::with_capacity(width);
            for (i, field) in schema.fields.iter().enumerate() {
                let error = || invalid(format!("invalid JSON field {}", field.name));
                let value = row
                    .get(i)
                    .or_else(|| row.get(&field.name))
                    .ok_or_else(error)?;
                fields.push(match field.data_type {
                    _ if value.is_null() => F::Null,
                    ArrowDataType::Int64 => F::BigInt(value.as_i64().ok_or_else(error)?),
                    ArrowDataType::Float64 => F::Double(value.as_f64().ok_or_else(error)?),
                    ArrowDataType::Utf8 => F::VarChar(value.as_str().ok_or_else(error)?.to_owned()),
                    ArrowDataType::Boolean => F::Boolean(value.as_bool().ok_or_else(error)?),
                });
            }
            parsed.push(RowData::insert(fields));
        }
        Self::from_rows(schema, &parsed)
    }

    pub fn to_json_rows(&self) -> Result<Vec<Value>> {
        self.schema.check_names()?;
        let mut rows = Vec::with_capacity(self.num_rows());
        for i in 0..self.num_rows() {
            let mut row = serde_json::Map::new();
            for (field, col) in self.schema.fields.iter().zip(&self.columns) {
                let value = match col.value(i) {
                    F::Null => Value::Null,
                    F::BigInt(v) => v.into(),
                    F::Double(v) if v.is_finite() => v.into(),
                    F::Double(_) => return Err(invalid("non-finite Arrow float in JSON")),
                    F::VarChar(v) => v.into(),
                    F::Boolean(v) => v.into(),
                    _ => unreachable!("only Arrow physical types"),
                };
                row.insert(field.name.clone(), value);
            }
            rows.push(Value::Object(row));
        }
        Ok(rows)
    }
}
