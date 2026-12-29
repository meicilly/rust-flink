use crate::{invalid, Column, LogicalType, Result, Schema};

/// Values from `java.sql.Types` for the logical types in flink-table-common.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(i32)]
pub enum SqlType {
    Boolean = 16,
    TinyInt = -6,
    SmallInt = 5,
    Integer = 4,
    BigInt = -5,
    Float = 6,
    Double = 8,
    VarChar = 12,
    VarBinary = -3,
    Decimal = 3,
    Timestamp = 93,
}

impl SqlType {
    pub fn code(self) -> i32 {
        self as i32
    }
}

impl From<&LogicalType> for SqlType {
    fn from(ty: &LogicalType) -> Self {
        use LogicalType::*;
        match ty {
            Boolean => Self::Boolean,
            TinyInt => Self::TinyInt,
            SmallInt => Self::SmallInt,
            Int => Self::Integer,
            BigInt => Self::BigInt,
            Float => Self::Float,
            Double => Self::Double,
            VarChar => Self::VarChar,
            VarBinary => Self::VarBinary,
            Timestamp { .. } => Self::Timestamp,
            Decimal { .. } => Self::Decimal,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FlinkResultSetMetaData {
    schema: Schema,
}

impl FlinkResultSetMetaData {
    pub fn new(columns: Vec<Column>) -> Self {
        Self::from_schema(Schema::new(columns))
    }

    pub fn from_schema(schema: Schema) -> Self {
        Self { schema }
    }

    pub fn schema(&self) -> &Schema {
        &self.schema
    }

    pub fn get_column_count(&self) -> usize {
        self.schema.columns.len()
    }

    pub fn column(&self, index: usize) -> Result<&Column> {
        index
            .checked_sub(1)
            .and_then(|i| self.schema.columns.get(i))
            .ok_or_else(|| {
                invalid(format!(
                    "Column index {index} outside 1..={}",
                    self.get_column_count()
                ))
            })
    }

    /// Return the first matching column's one-based index.
    pub fn find_column(&self, label: &str) -> Result<usize> {
        self.schema
            .index_of(label)
            .map(|i| i + 1)
            .ok_or_else(|| invalid(format!("Unknown column '{label}'")))
    }

    pub fn get_column_name(&self, index: usize) -> Result<&str> {
        Ok(&self.column(index)?.name)
    }

    pub fn get_column_label(&self, index: usize) -> Result<&str> {
        self.get_column_name(index)
    }

    pub fn logical_type(&self, index: usize) -> Result<&LogicalType> {
        Ok(&self.column(index)?.data_type)
    }

    pub fn get_column_type(&self, index: usize) -> Result<SqlType> {
        Ok(self.logical_type(index)?.into())
    }

    /// Flink JDBC uses LogicalType.asSummaryString(), including nullability.
    pub fn get_column_type_name(&self, index: usize) -> Result<String> {
        use LogicalType::*;
        let column = self.column(index)?;
        let mut name = match column.data_type {
            Boolean => "BOOLEAN".into(),
            TinyInt => "TINYINT".into(),
            SmallInt => "SMALLINT".into(),
            Int => "INT".into(),
            BigInt => "BIGINT".into(),
            Float => "FLOAT".into(),
            Double => "DOUBLE".into(),
            VarChar => "STRING".into(),
            VarBinary => "BYTES".into(),
            Timestamp { precision } => format!("TIMESTAMP({precision})"),
            Decimal { precision, scale } => format!("DECIMAL({precision}, {scale})"),
        };
        if !column.nullable {
            name.push_str(" NOT NULL");
        }
        Ok(name)
    }

    pub fn is_nullable(&self, index: usize) -> Result<bool> {
        Ok(self.column(index)?.nullable)
    }

    pub fn is_signed(&self, index: usize) -> Result<bool> {
        use LogicalType::*;
        Ok(matches!(
            self.logical_type(index)?,
            TinyInt | SmallInt | Int | BigInt | Float | Double | Decimal { .. }
        ))
    }

    // (precision, scale, display size) from Flink JDBC ColumnInfo.
    fn sizes(&self, index: usize) -> Result<(u32, u32, u32)> {
        use LogicalType::*;
        Ok(match *self.logical_type(index)? {
            Boolean => (0, 0, 5),
            TinyInt => (3, 0, 4),
            SmallInt => (5, 0, 6),
            Int => (10, 0, 11),
            BigInt => (19, 0, 20),
            Float => (9, 0, 16),
            Double => (17, 0, 24),
            VarChar | VarBinary => (1 << 30, 0, 1 << 30),
            Timestamp { precision } => (precision.into(), 0, 23),
            Decimal { precision, scale } => {
                (precision.into(), scale.into(), u32::from(precision) + 2)
            }
        })
    }

    pub fn get_precision(&self, index: usize) -> Result<u32> {
        Ok(self.sizes(index)?.0)
    }

    pub fn get_scale(&self, index: usize) -> Result<u32> {
        Ok(self.sizes(index)?.1)
    }

    pub fn get_column_display_size(&self, index: usize) -> Result<u32> {
        Ok(self.sizes(index)?.2)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn jdbc_types_and_sizes() -> Result<()> {
        use LogicalType::*;
        let cases = [
            (Boolean, 16, "BOOLEAN", 0, 0, 5),
            (TinyInt, -6, "TINYINT", 3, 0, 4),
            (SmallInt, 5, "SMALLINT", 5, 0, 6),
            (Int, 4, "INT", 10, 0, 11),
            (BigInt, -5, "BIGINT", 19, 0, 20),
            (Float, 6, "FLOAT", 9, 0, 16),
            (Double, 8, "DOUBLE", 17, 0, 24),
            (VarChar, 12, "STRING", 1 << 30, 0, 1 << 30),
            (VarBinary, -3, "BYTES", 1 << 30, 0, 1 << 30),
            (Timestamp { precision: 6 }, 93, "TIMESTAMP(6)", 6, 0, 23),
            (
                Decimal {
                    precision: 10,
                    scale: 5,
                },
                3,
                "DECIMAL(10, 5)",
                10,
                5,
                12,
            ),
        ];
        let meta = FlinkResultSetMetaData::new(
            cases
                .iter()
                .map(|(ty, _, name, ..)| Column::new(*name, ty.clone()))
                .collect(),
        );
        assert_eq!(meta.get_column_count(), cases.len());
        for (i, (ty, code, name, precision, scale, size)) in cases.into_iter().enumerate() {
            let index = i + 1;
            assert_eq!(meta.get_column_label(index)?, name);
            assert_eq!(meta.logical_type(index)?, &ty);
            assert_eq!(meta.get_column_type(index)?.code(), code);
            assert_eq!(meta.get_column_type_name(index)?, name);
            assert_eq!(meta.get_precision(index)?, precision);
            assert_eq!(meta.get_scale(index)?, scale);
            assert_eq!(meta.get_column_display_size(index)?, size);
            assert!(meta.is_nullable(index)?);
        }
        assert!(meta.column(0).is_err());
        assert!(meta.get_column_type(12).is_err());
        assert!(meta.find_column("missing").is_err());
        Ok(())
    }
}
