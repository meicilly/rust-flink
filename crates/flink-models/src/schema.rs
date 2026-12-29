//! Model signatures and positional checks against Flink table rows.

use crate::{invalid, FieldValue, LogicalType, Result, RowData, Schema};
use std::collections::HashSet;

/// The ordered input and output columns of one prediction.
///
/// Rows carry values by position. Their changelog kind is independent of the
/// signature. A nullable column accepts `Null`, with no implicit casts for
/// non-null values. Decimal metadata is supported, but [FieldValue] has no
/// non-null decimal representation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelSchema {
    input: Schema,
    output: Schema,
}

impl ModelSchema {
    /// Check both schemas, including column names, type parameters and references.
    pub fn new(input: Schema, output: Schema) -> Result<Self> {
        validate_schema("input", &input)?;
        validate_schema("output", &output)?;
        Ok(Self { input, output })
    }

    /// Columns consumed by the model, in argument order.
    pub fn input_schema(&self) -> &Schema {
        &self.input
    }

    /// Columns produced for each input row.
    pub fn output_schema(&self) -> &Schema {
        &self.output
    }

    /// Check input arity, logical types and nullability before inference.
    pub fn validate_input(&self, row: &RowData) -> Result<()> {
        validate_row("input", &self.input, row)
    }

    /// Check output arity, logical types and nullability before caching a result.
    pub fn validate_output(&self, row: &RowData) -> Result<()> {
        validate_row("output", &self.output, row)
    }
}

fn validate_schema(side: &str, schema: &Schema) -> Result<()> {
    if schema.columns.is_empty() {
        return Err(invalid(format!("model {side} schema has no columns")));
    }
    let mut names = HashSet::new();
    for column in &schema.columns {
        let name = &column.name;
        if name.trim().is_empty() || !names.insert(name) {
            return Err(invalid(format!(
                "empty or duplicate {side} column '{name}'"
            )));
        }
        let valid = match column.data_type {
            LogicalType::Timestamp { precision } => precision <= 9,
            LogicalType::Decimal { precision, scale } => {
                (1..=38).contains(&precision) && scale <= precision
            }
            _ => true,
        };
        if !valid {
            return Err(invalid(format!(
                "invalid type {:?} for {side} column '{name}'",
                column.data_type
            )));
        }
    }
    for name in schema.primary_key.iter().chain(&schema.watermark_column) {
        if !names.contains(name) {
            return Err(invalid(format!(
                "unknown {side} key or watermark column '{name}'"
            )));
        }
    }
    Ok(())
}

fn validate_row(side: &str, schema: &Schema, row: &RowData) -> Result<()> {
    use FieldValue as V;
    use LogicalType as T;

    if row.arity() != schema.columns.len() {
        return Err(invalid(format!(
            "model {side} expected {} fields, got {}",
            schema.columns.len(),
            row.arity()
        )));
    }
    for (column, value) in schema.columns.iter().zip(&row.fields) {
        // Report the physical type without copying feature values into errors.
        let expected = &column.data_type;
        let (valid, actual) = match value {
            V::Null => (column.nullable, "NULL"),
            V::Boolean(_) => (matches!(expected, T::Boolean), "Boolean"),
            V::TinyInt(_) => (matches!(expected, T::TinyInt), "TinyInt"),
            V::SmallInt(_) => (matches!(expected, T::SmallInt), "SmallInt"),
            V::Int(_) => (matches!(expected, T::Int), "Int"),
            V::BigInt(_) => (matches!(expected, T::BigInt), "BigInt"),
            V::Float(_) => (matches!(expected, T::Float), "Float"),
            V::Double(_) => (matches!(expected, T::Double), "Double"),
            V::VarChar(_) => (matches!(expected, T::VarChar), "VarChar"),
            V::VarBinary(_) => (matches!(expected, T::VarBinary), "VarBinary"),
            V::Timestamp(_) => (matches!(expected, T::Timestamp { .. }), "Timestamp"),
        };
        if !valid {
            let constraint = if column.nullable { "" } else { " NOT NULL" };
            return Err(invalid(format!(
                "model {side} column '{}' expected {expected:?}{constraint}, got {actual}",
                column.name
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, ErrorCode, FieldValue as V, LogicalType as T, RowKind};

    fn one(ty: T) -> Schema {
        Schema::new(vec![Column::new("feature", ty)])
    }

    #[test]
    fn validates_all_physical_types_positionally() -> Result<()> {
        let fields = [
            (T::Boolean, V::Boolean(true)),
            (T::TinyInt, V::TinyInt(-3)),
            (T::SmallInt, V::SmallInt(123)),
            (T::Int, V::Int(12)),
            (T::BigInt, V::BigInt(123)),
            (T::Float, V::Float(0.5)),
            (T::Double, V::Double(1.25)),
            (T::VarChar, V::VarChar("模型".into())),
            (T::VarBinary, V::VarBinary(vec![0, 255])),
            (T::Timestamp { precision: 9 }, V::Timestamp(42)),
        ];
        let columns = fields
            .iter()
            .enumerate()
            .map(|(i, (ty, _))| Column::new(format!("c{i}"), ty.clone()).not_null())
            .collect();
        let schema = Schema::new(columns);
        let model = ModelSchema::new(schema.clone(), schema)?;
        let mut row = RowData::with_kind(
            RowKind::UpdateAfter,
            fields.into_iter().map(|(_, v)| v).collect(),
        );
        model.validate_input(&row)?;
        model.validate_output(&row)?;
        for index in 0..row.arity() {
            let old = std::mem::replace(&mut row.fields[index], V::Null);
            assert!(model.validate_input(&row).is_err());
            row.fields[index] = old;
        }
        row.fields.swap(4, 9);
        assert!(model.validate_output(&row).is_err());
        Ok(())
    }

    #[test]
    fn reports_side_arity_and_column_without_numeric_coercion() -> Result<()> {
        let model = ModelSchema::new(
            one(T::Int),
            Schema::new(vec![Column::new("score", T::Double).not_null()]),
        )?;
        model.validate_input(&RowData::insert(vec![V::Null]))?;
        for value in [V::Float(1.0), V::Null] {
            let error = model
                .validate_output(&RowData::insert(vec![value]))
                .unwrap_err();
            assert_eq!(error.code(), ErrorCode::Config);
            assert!(error.message.contains("output") && error.message.contains("score"));
        }
        let wrong = model
            .validate_input(&RowData::insert(vec![V::BigInt(3)]))
            .unwrap_err();
        assert!(wrong.message.contains("input") && wrong.message.contains("feature"));
        assert!(model.validate_input(&RowData::insert(vec![])).is_err());
        assert!(model
            .validate_output(&RowData::insert(vec![V::Double(0.0); 2]))
            .is_err());
        Ok(())
    }

    #[test]
    fn type_errors_describe_the_field_without_exposing_its_contents() -> Result<()> {
        let model = ModelSchema::new(one(T::Int), one(T::Double))?;
        let row = RowData::insert(vec![V::VarChar("private text".into())]);
        for error in [
            model.validate_input(&row).unwrap_err(),
            model.validate_output(&row).unwrap_err(),
        ] {
            assert!(error.message.contains("VarChar"));
            assert!(!error.message.contains("private text"));
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_column_definitions_and_references() {
        for bad in [
            Schema::new(vec![]),
            Schema::new(vec![Column::new(" ", T::Int)]),
            Schema::new(vec![Column::new("x", T::Int), Column::new("x", T::Double)]),
            one(T::Timestamp { precision: 10 }),
            one(T::Decimal {
                precision: 0,
                scale: 0,
            }),
            one(T::Decimal {
                precision: 39,
                scale: 0,
            }),
            one(T::Decimal {
                precision: 2,
                scale: 3,
            }),
            one(T::Int).with_primary_key(vec!["missing".into()]),
            one(T::Int).with_watermark_column("missing"),
        ] {
            assert!(ModelSchema::new(bad.clone(), one(T::Int)).is_err());
            assert!(ModelSchema::new(one(T::Int), bad).is_err());
        }
    }

    #[test]
    fn decimal_metadata_never_accepts_approximate_numeric_values() -> Result<()> {
        let decimal = one(T::Decimal {
            precision: 38,
            scale: 2,
        });
        let model = ModelSchema::new(decimal.clone(), one(T::Int))?;
        assert_eq!(model.input_schema(), &decimal);
        model.validate_input(&RowData::insert(vec![V::Null]))?;
        assert!(model
            .validate_input(&RowData::insert(vec![V::Double(1.25)]))
            .is_err());
        Ok(())
    }
}
