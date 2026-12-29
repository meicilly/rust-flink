//! Common types, schemas, catalogs, and dynamic table contracts aligned with Apache Flink 2.0.0.

pub mod connector;
pub mod factories;

pub use connector::{
    ChangelogMode, ChangelogModeBuilder, DecodingFormat, DynamicTableSink, DynamicTableSource,
    EncodingFormat, Format, RowDataDeserializer, RowDataSerializer,
};
pub use factories::{
    ConfigOption, CreateTableDdl, DecodingFormatFactory, DeserializationFormatFactory,
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, EncodingFormatFactory, Factory, FactoryRegistry, FactoryUtil,
    FormatFactory, SerializationFormatFactory, TableFactoryHelper, CONNECTOR, FORMAT,
    FORMAT_SUFFIX, KEY_FORMAT, PROPERTY_VERSION, VALUE_FORMAT,
};

use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

/// Logical SQL/Table data types aligned with Flink 2.0.0 `LogicalTypeRoot`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum LogicalType {
    Boolean,
    TinyInt,
    SmallInt,
    Int,
    BigInt,
    Float,
    Double,
    VarChar,
    VarBinary,
    Timestamp { precision: u8 },
    Decimal { precision: u8, scale: u8 },
}

/// Changelog row kind aligned with Flink `RowKind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[repr(u8)]
pub enum RowKind {
    Insert = 0,
    UpdateBefore = 1,
    UpdateAfter = 2,
    Delete = 3,
}

impl RowKind {
    pub fn from_byte(byte: u8) -> Result<Self> {
        match byte {
            0 => Ok(Self::Insert),
            1 => Ok(Self::UpdateBefore),
            2 => Ok(Self::UpdateAfter),
            3 => Ok(Self::Delete),
            other => Err(RhError::new(
                ErrorCode::Serialization,
                format!("unknown RowKind byte: {other}"),
            )),
        }
    }

    pub fn short_string(self) -> &'static str {
        match self {
            Self::Insert => "+I",
            Self::UpdateBefore => "-U",
            Self::UpdateAfter => "+U",
            Self::Delete => "-D",
        }
    }
}

/// Typed field value inside a [`RowData`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum FieldValue {
    Null,
    Boolean(bool),
    TinyInt(i8),
    SmallInt(i16),
    Int(i32),
    BigInt(i64),
    Float(f32),
    Double(f64),
    VarChar(String),
    VarBinary(Vec<u8>),
    Timestamp(i64),
}

impl FieldValue {
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Null)
    }

    pub fn as_i64(&self) -> Option<i64> {
        match *self {
            Self::TinyInt(v) => Some(i64::from(v)),
            Self::SmallInt(v) => Some(i64::from(v)),
            Self::Int(v) => Some(i64::from(v)),
            Self::BigInt(v) | Self::Timestamp(v) => Some(v),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            Self::Float(v) => Some(f64::from(v)),
            Self::Double(v) => Some(v),
            Self::TinyInt(v) => Some(f64::from(v)),
            Self::SmallInt(v) => Some(f64::from(v)),
            Self::Int(v) => Some(f64::from(v)),
            Self::BigInt(v) => Some(v as f64),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::VarChar(s) => Some(s.as_str()),
            _ => None,
        }
    }
}

/// Generic changelog row aligned with Flink `RowData` / `GenericRowData`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowData {
    pub kind: RowKind,
    pub fields: Vec<FieldValue>,
}

impl RowData {
    pub fn insert(fields: Vec<FieldValue>) -> Self {
        Self {
            kind: RowKind::Insert,
            fields,
        }
    }

    pub fn with_kind(kind: RowKind, fields: Vec<FieldValue>) -> Self {
        Self { kind, fields }
    }

    pub fn arity(&self) -> usize {
        self.fields.len()
    }

    pub fn get(&self, index: usize) -> Option<&FieldValue> {
        self.fields.get(index)
    }
}

/// Column definition inside a table [`Schema`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub data_type: LogicalType,
    pub nullable: bool,
}

impl Column {
    pub fn new(name: impl Into<String>, data_type: LogicalType) -> Self {
        Self {
            name: name.into(),
            data_type,
            nullable: true,
        }
    }

    pub fn not_null(mut self) -> Self {
        self.nullable = false;
        self
    }
}

/// Resolved table schema aligned with Flink `ResolvedSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Schema {
    pub columns: Vec<Column>,
    pub primary_key: Vec<String>,
    pub watermark_column: Option<String>,
}

impl Schema {
    pub fn new(columns: Vec<Column>) -> Self {
        Self {
            columns,
            primary_key: Vec::new(),
            watermark_column: None,
        }
    }

    pub fn with_primary_key(mut self, pk: Vec<String>) -> Self {
        self.primary_key = pk;
        self
    }

    pub fn with_watermark_column(mut self, col: impl Into<String>) -> Self {
        self.watermark_column = Some(col.into());
        self
    }

    pub fn index_of(&self, name: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.name == name)
    }
}

/// Fully qualified catalog object identifier (`catalog.database.table`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct ObjectIdentifier {
    pub catalog: String,
    pub database: String,
    pub object: String,
}

impl ObjectIdentifier {
    pub fn new(
        catalog: impl Into<String>,
        database: impl Into<String>,
        object: impl Into<String>,
    ) -> Self {
        Self {
            catalog: catalog.into(),
            database: database.into(),
            object: object.into(),
        }
    }
}

/// Table metadata stored in a [`Catalog`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogTable {
    pub schema: Schema,
    pub options: BTreeMap<String, String>,
    pub comment: Option<String>,
}

impl CatalogTable {
    pub fn new(schema: Schema, options: BTreeMap<String, String>) -> Self {
        Self {
            schema,
            options,
            comment: None,
        }
    }
}

/// Metadata catalog trait aligned with Flink `Catalog`.
#[async_trait]
pub trait Catalog: Send + Sync {
    fn name(&self) -> &str;
    fn default_database(&self) -> &str;
    async fn create_database(&self, name: &str, ignore_if_exists: bool) -> Result<()>;
    async fn list_databases(&self) -> Result<Vec<String>>;
    async fn create_table(
        &self,
        database: &str,
        table: &str,
        definition: CatalogTable,
        ignore_if_exists: bool,
    ) -> Result<()>;
    async fn get_table(&self, database: &str, table: &str) -> Result<Option<CatalogTable>>;
    async fn drop_table(
        &self,
        database: &str,
        table: &str,
        ignore_if_not_exists: bool,
    ) -> Result<()>;
    async fn list_tables(&self, database: &str) -> Result<Vec<String>>;
}
