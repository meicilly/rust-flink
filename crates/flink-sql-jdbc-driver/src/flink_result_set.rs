use crate::{
    flink_statement::Operation, invalid, protocol, state, FieldValue, FlinkResultSetMetaData,
    LogicalType, Result, ResultPage, RowData, RowKind,
};
use std::sync::{Arc, Mutex};
use tokio::sync::Mutex as AsyncMutex;
use uuid::Uuid;

/// Getters accept either a one-based position or a column label.
#[derive(Debug, Clone, Copy)]
pub enum ColumnIndex<'a> {
    Index(usize),
    Label(&'a str),
}

impl From<usize> for ColumnIndex<'_> {
    fn from(value: usize) -> Self {
        Self::Index(value)
    }
}

impl<'a> From<&'a str> for ColumnIndex<'a> {
    fn from(value: &'a str) -> Self {
        Self::Label(value)
    }
}

impl<'a> From<&'a String> for ColumnIndex<'a> {
    fn from(value: &'a String) -> Self {
        Self::Label(value)
    }
}

#[derive(Debug)]
struct Cursor {
    rows: std::vec::IntoIter<RowData>,
    next_token: Option<u64>,
    delivered: usize,
}

#[derive(Debug, Default)]
struct Position {
    row: Option<RowData>,
    was_null: bool,
}

#[derive(Debug)]
struct Inner {
    operation: Arc<Operation>,
    meta: FlinkResultSetMetaData,
    size: usize,
    limit: usize,
    cursor: AsyncMutex<Cursor>,
    position: Mutex<Position>,
}

/// A forward-only cursor. Clones (including `statement.get_result_set()`)
/// share the current position, the last NULL indicator and the page buffer.
/// Primitive getters return zero/false for SQL NULL. Reference getters return
/// `None`, and `get_value` preserves `FieldValue::Null`.
#[derive(Debug, Clone)]
pub struct FlinkResultSet(Arc<Inner>);

impl FlinkResultSet {
    pub(crate) fn new(
        operation: Arc<Operation>,
        page: ResultPage,
        size: usize,
        limit: usize,
    ) -> Self {
        Self(Arc::new(Inner {
            operation,
            meta: FlinkResultSetMetaData::from_schema(page.schema),
            size,
            limit,
            cursor: AsyncMutex::new(Cursor {
                rows: page.data.into_iter(),
                next_token: page.next_token,
                delivered: 0,
            }),
            position: Mutex::new(Position::default()),
        }))
    }

    pub fn operation_handle(&self) -> Uuid {
        self.0.operation.id
    }

    pub fn meta_data(&self) -> &FlinkResultSetMetaData {
        &self.0.meta
    }

    pub fn is_closed(&self) -> bool {
        self.0.operation.is_closed()
    }

    pub async fn close(&self) -> Result<()> {
        self.0.operation.close().await?;
        let mut cursor = self.0.cursor.lock().await;
        cursor.rows = Vec::new().into_iter();
        cursor.next_token = None;
        *self.0.position.lock().unwrap() = Position::default();
        Ok(())
    }

    pub async fn next(&self) -> Result<bool> {
        let mut cursor = self.0.cursor.lock().await;
        self.0.operation.ensure_open()?;
        *self.0.position.lock().unwrap() = Position::default();
        if self.0.limit != 0 && cursor.delivered >= self.0.limit {
            return Ok(false);
        }
        loop {
            if let Some(row) = cursor.rows.next() {
                cursor.delivered += 1;
                self.0.position.lock().unwrap().row = Some(row);
                return Ok(true);
            }
            let Some(token) = cursor.next_token else {
                return Ok(false);
            };
            let size = if self.0.limit == 0 {
                self.0.size
            } else {
                self.0.size.min(self.0.limit - cursor.delivered)
            };
            let page = self.0.operation.page(token, size).await?;
            if &page.schema != self.meta_data().schema() {
                return Err(protocol("Gateway changed the result schema between pages"));
            }
            cursor.rows = page.data.into_iter();
            cursor.next_token = page.next_token;
        }
    }

    pub fn row_kind(&self) -> Option<RowKind> {
        if self.is_closed() {
            return None;
        }
        self.0.position.lock().unwrap().row.as_ref().map(|r| r.kind)
    }

    pub fn was_null(&self) -> bool {
        self.0.position.lock().unwrap().was_null
    }

    pub fn find_column(&self, label: &str) -> Result<usize> {
        self.0.operation.ensure_open()?;
        self.meta_data().find_column(label)
    }

    fn resolve(&self, column: ColumnIndex<'_>) -> Result<usize> {
        match column {
            ColumnIndex::Index(index) => {
                self.meta_data().column(index)?;
                Ok(index)
            }
            ColumnIndex::Label(label) => self.find_column(label),
        }
    }

    pub fn get_value<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<FieldValue> {
        self.0.operation.ensure_open()?;
        let index = self.resolve(column.into())?;
        let mut position = self.0.position.lock().unwrap();
        let row = position
            .row
            .as_ref()
            .ok_or_else(|| state("Cursor is not on a row"))?;
        let value = row.fields[index - 1].clone();
        position.was_null = value.is_null();
        Ok(value)
    }

    pub fn get_bool<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<bool> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(false),
            FieldValue::Boolean(b) => Ok(b),
            _ => Err(invalid("Expected BOOLEAN")),
        }
    }

    pub fn get_i64<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<i64> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(0),
            FieldValue::Timestamp(_) => Err(invalid("Expected an integer")),
            value => value.as_i64().ok_or_else(|| invalid("Expected an integer")),
        }
    }

    pub fn get_i32<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<i32> {
        self.get_i64(column)?
            .try_into()
            .map_err(|_| invalid("INT overflow"))
    }

    pub fn get_i16<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<i16> {
        self.get_i64(column)?
            .try_into()
            .map_err(|_| invalid("SMALLINT overflow"))
    }

    pub fn get_i8<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<i8> {
        self.get_i64(column)?
            .try_into()
            .map_err(|_| invalid("TINYINT overflow"))
    }

    pub fn get_f64<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<f64> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(0.0),
            value => value.as_f64().ok_or_else(|| invalid("Expected a number")),
        }
    }

    pub fn get_f32<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<f32> {
        let value = self.get_f64(column)? as f32;
        if !value.is_finite() {
            return Err(invalid("FLOAT overflow"));
        }
        Ok(value)
    }

    pub fn get_string<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<Option<String>> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(None),
            FieldValue::VarChar(value) => Ok(Some(value)),
            _ => Err(invalid("Expected a string")),
        }
    }

    pub fn get_bytes<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<Option<Vec<u8>>> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(None),
            FieldValue::VarBinary(value) => Ok(Some(value)),
            _ => Err(invalid("Expected VARBINARY")),
        }
    }

    /// Wall-clock milliseconds since 1970-01-01, without a zone adjustment.
    pub fn get_timestamp<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<Option<i64>> {
        match self.get_value(column)? {
            FieldValue::Null => Ok(None),
            FieldValue::Timestamp(value) => Ok(Some(value)),
            _ => Err(invalid("Expected TIMESTAMP")),
        }
    }

    pub fn get_decimal<'a>(&self, column: impl Into<ColumnIndex<'a>>) -> Result<Option<String>> {
        let index = self.resolve(column.into())?;
        if !matches!(
            self.meta_data().logical_type(index)?,
            LogicalType::Decimal { .. }
        ) {
            return Err(invalid("Expected DECIMAL"));
        }
        self.get_string(index)
    }
}
