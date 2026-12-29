use crate::format_factory::{flag, impl_format_factory, Options};
use crate::text_row::{check_row, field_error, format_field, parse_field};
use crate::{
    config, invalid, Column, DeserializationSchema, JsonFormat, JsonOptions, SerializationSchema,
    L, V,
};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowData, RowDataDeserializer, RowDataSerializer,
    Schema,
};
use rh_common_error::Result;
use serde_json::{Map, Value};
use std::collections::BTreeSet;

/// Maps physical columns to the properties of a JSON object by name.
#[derive(Debug, Clone, Copy, Default)]
pub struct JsonFormatFactory;

impl_format_factory!(JsonFormatFactory, "json", JsonTableFormat, forward: [
    "timestamp-format.standard", "encode.ignore-null-fields"
]);

impl JsonFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![
            ConfigOption::new("ignore-parse-errors").with_default("false"),
            ConfigOption::new("fail-on-missing-field").with_default("false"),
            ConfigOption::new("encode.ignore-null-fields").with_default("false"),
            ConfigOption::new("timestamp-format.standard").with_default("SQL"),
            ConfigOption::new("pretty").with_default("false"),
        ]
    }

    fn parse(options: &Options) -> Result<JsonTableFormat> {
        let timestamp_separator = match options.get("timestamp-format.standard").map(String::as_str)
        {
            None | Some("SQL") => ' ',
            Some("ISO-8601") => 'T',
            _ => {
                return Err(config(
                    "'timestamp-format.standard' must be SQL or ISO-8601",
                ))
            }
        };
        let json = JsonOptions {
            ignore_parse_errors: flag(options, "ignore-parse-errors")?,
            fail_on_missing_field: flag(options, "fail-on-missing-field")?,
            pretty: flag(options, "pretty")?,
            ..JsonOptions::default()
        };
        json.validate()?;
        Ok(JsonTableFormat {
            options: json,
            ignore_null_fields: flag(options, "encode.ignore-null-fields")?,
            timestamp_separator,
        })
    }
}

struct JsonTableFormat {
    options: JsonOptions,
    ignore_null_fields: bool,
    timestamp_separator: char,
}

impl JsonTableFormat {
    fn runtime(&self, schema: &Schema) -> Result<JsonRowCodec> {
        let mut names = BTreeSet::new();
        let mut options = self.options.clone();
        for column in &schema.columns {
            if !names.insert(&column.name) {
                return Err(config(format!("duplicate JSON field '{}'", column.name)));
            }
            options.fields.push(column.name.clone());
        }
        Ok(JsonRowCodec {
            schema: schema.clone(),
            format: JsonFormat::with_options(options)?,
            ignore_parse_errors: self.options.ignore_parse_errors,
            ignore_null_fields: self.ignore_null_fields,
            timestamp_separator: self.timestamp_separator,
        })
    }
}

impl DecodingFormat for JsonTableFormat {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(self.runtime(schema)?))
    }
}

impl EncodingFormat for JsonTableFormat {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(self.runtime(schema)?))
    }
}

struct JsonRowCodec {
    schema: Schema,
    format: JsonFormat<Value>,
    ignore_parse_errors: bool,
    ignore_null_fields: bool,
    timestamp_separator: char,
}

impl JsonRowCodec {
    fn decode(&self, bytes: &[u8]) -> Result<RowData> {
        let value = self.format.deserialize(bytes)?;
        let object = value
            .as_object()
            .ok_or_else(|| invalid("JSON", "expected a row object"))?;
        let mut fields = Vec::with_capacity(self.schema.columns.len());
        for column in &self.schema.columns {
            let parse = |text: Option<&str>| parse_field(column, text, self.timestamp_separator);
            let value = object.get(&column.name).unwrap_or(&Value::Null);
            let bad = || field_error(column);
            let integer = || value.as_i64().ok_or_else(bad);
            let field = match (&column.data_type, value) {
                (_, Value::Null) => parse(None)?,
                (L::Boolean, Value::Bool(b)) => V::Boolean(*b),
                (L::TinyInt, _) => V::TinyInt(integer()?.try_into().map_err(|_| bad())?),
                (L::SmallInt, _) => V::SmallInt(integer()?.try_into().map_err(|_| bad())?),
                (L::Int, _) => V::Int(integer()?.try_into().map_err(|_| bad())?),
                (L::BigInt, _) => V::BigInt(integer()?),
                (L::Double, Value::Number(n)) => V::Double(n.as_f64().ok_or_else(bad)?),
                (L::VarChar | L::VarBinary | L::Timestamp { .. }, Value::String(s)) => {
                    parse(Some(s))?
                }
                (L::Float | L::Decimal { .. }, Value::Number(n)) => parse(Some(&n.to_string()))?,
                _ => return Err(field_error(column)),
            };
            fields.push(field);
        }
        Ok(RowData::insert(fields))
    }

    fn encode_field(&self, column: &Column, value: &V) -> Result<Value> {
        Ok(match (&column.data_type, value) {
            (_, V::Null) if column.nullable => Value::Null,
            (L::Boolean, V::Boolean(b)) => Value::Bool(*b),
            (L::TinyInt, V::TinyInt(n)) => Value::from(*n),
            (L::SmallInt, V::SmallInt(n)) => Value::from(*n),
            (L::Int, V::Int(n)) => Value::from(*n),
            (L::BigInt, V::BigInt(n)) => Value::from(*n),
            (L::Double, V::Double(n)) if n.is_finite() => Value::from(*n),
            _ => {
                let text = format_field(column, value, self.timestamp_separator)?
                    .ok_or_else(|| field_error(column))?;
                if !matches!(column.data_type, L::Float | L::Decimal { .. }) {
                    return Ok(Value::String(text));
                }
                let number: serde_json::Number = text.parse().map_err(|_| field_error(column))?;
                // Do not silently round an unscaled decimal through a JSON float.
                if matches!(column.data_type, L::Decimal { .. })
                    && parse_field(column, Some(&number.to_string()), self.timestamp_separator)?
                        != *value
                {
                    return Err(invalid(
                        "JSON",
                        format!("loss of decimal precision in '{}'", column.name),
                    ));
                }
                Value::Number(number)
            }
        })
    }
}

impl RowDataDeserializer for JsonRowCodec {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        match self.decode(bytes) {
            Err(_) if self.ignore_parse_errors => Ok(None),
            result => result.map(Some),
        }
    }
}

impl RowDataSerializer for JsonRowCodec {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        check_row("JSON", &self.schema, row)?;
        let mut object = Map::new();
        for (column, value) in self.schema.columns.iter().zip(&row.fields) {
            let value = self.encode_field(column, value)?;
            if !self.ignore_null_fields || !value.is_null() {
                object.insert(column.name.clone(), value);
            }
        }
        self.format.serialize(&Value::Object(object))
    }
}
