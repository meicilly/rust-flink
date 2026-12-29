use crate::common::invalid;
use flink_table_common::{FieldValue, RowData, RowKind};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcSourceType {
    MySql,
    Postgres,
}

impl CdcSourceType {
    pub fn identifier(self) -> &'static str {
        match self {
            Self::MySql => "mysql-cdc",
            Self::Postgres => "postgres-cdc",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcStartupMode {
    #[default]
    Initial,
    EarliestOffset,
    LatestOffset,
    /// Include the image at the supplied position. Checkpoints, in contrast,
    /// resume strictly after the last successfully collected image.
    SpecificOffset,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BinlogOffset {
    pub file: String,
    pub position: u64,
    pub gtid_set: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PostgresWalOffset {
    pub lsn: u64,
    pub tx_id: u64,
    pub slot_name: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CdcOffset {
    MySql(BinlogOffset),
    Postgres(PostgresWalOffset),
}

impl From<BinlogOffset> for CdcOffset {
    fn from(value: BinlogOffset) -> Self {
        Self::MySql(value)
    }
}

impl From<PostgresWalOffset> for CdcOffset {
    fn from(value: PostgresWalOffset) -> Self {
        Self::Postgres(value)
    }
}

impl CdcOffset {
    pub fn position(&self) -> u64 {
        match self {
            Self::MySql(offset) => offset.position,
            Self::Postgres(offset) => offset.lsn,
        }
    }

    pub(super) fn at(&self, position: u64, tx_id: u64) -> Self {
        let mut offset = self.clone();
        match &mut offset {
            Self::MySql(binlog) => binlog.position = position,
            Self::Postgres(wal) => {
                wal.lsn = position;
                wal.tx_id = tx_id;
            }
        }
        offset
    }

    pub(super) fn same_log(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::MySql(a), Self::MySql(b)) => a.file == b.file,
            (Self::Postgres(a), Self::Postgres(b)) => a.slot_name == b.slot_name,
            _ => false,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CdcTableId {
    pub database: String,
    pub schema: String,
    pub table: String,
}

/// Ordered keys used by the simulator for half-open snapshot ranges.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum CdcKey {
    Integer(i64),
    Text(String),
    Binary(Vec<u8>),
}

impl CdcKey {
    pub(super) fn extract(row: &RowData, index: usize) -> Result<Self> {
        match row.get(index) {
            Some(FieldValue::TinyInt(n)) => Ok(Self::Integer((*n).into())),
            Some(FieldValue::SmallInt(n)) => Ok(Self::Integer((*n).into())),
            Some(FieldValue::Int(n)) => Ok(Self::Integer((*n).into())),
            Some(FieldValue::BigInt(n)) => Ok(Self::Integer(*n)),
            Some(FieldValue::VarChar(s)) => Ok(Self::Text(s.clone())),
            Some(FieldValue::VarBinary(b)) => Ok(Self::Binary(b.clone())),
            _ => Err(invalid(
                "CDC requires a non-null integer, text or binary primary key",
            )),
        }
    }
}

impl From<i64> for CdcKey {
    fn from(value: i64) -> Self {
        Self::Integer(value)
    }
}

impl From<&str> for CdcKey {
    fn from(value: &str) -> Self {
        Self::Text(value.into())
    }
}

/// One row image. The simulator assigns distinct positions to update images.
/// In live PostgreSQL both images of one update share a WAL record and LSN.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CdcRecord {
    pub table: CdcTableId,
    pub row: RowData,
    pub offset: CdcOffset,
    /// Event time in milliseconds.
    pub timestamp: i64,
}

impl CdcRecord {
    pub fn kind(&self) -> RowKind {
        self.row.kind
    }
}

pub type ChangeEvent = CdcRecord;
