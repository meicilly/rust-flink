use crate::format_factory::{flag, impl_format_factory, Options};
use crate::text_row::{check_row, format_field, parse_field};
use crate::{
    config, invalid, CsvFormat, CsvOptions, CsvRecord, DeserializationSchema, SerializationSchema,
};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowData, RowDataDeserializer, RowDataSerializer,
    Schema,
};
use rh_common_error::Result;

/// One CSV record per message. By default an unquoted empty field is null
/// and a quoted empty field is an empty string.
#[derive(Debug, Clone, Copy, Default)]
pub struct CsvFormatFactory;

impl_format_factory!(CsvFormatFactory, "csv", CsvTableFormat, forward: [
    "field-delimiter", "quote-character", "escape-character", "null-literal", "line-delimiter"
]);

fn character(key: &str, value: &str) -> Result<char> {
    match value {
        r"\t" => Ok('\t'),
        r"\n" => Ok('\n'),
        r"\r" => Ok('\r'),
        r"\\" => Ok('\\'),
        _ => {
            let mut chars = value.chars();
            match (chars.next(), chars.next()) {
                (Some(c), None) => Ok(c),
                _ => Err(config(format!("'{key}' must be a single character"))),
            }
        }
    }
}

impl CsvFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![
            ConfigOption::new("field-delimiter").with_default(","),
            ConfigOption::new("quote-character").with_default("\""),
            ConfigOption::new("escape-character"),
            ConfigOption::new("null-literal").with_default(""),
            ConfigOption::new("line-delimiter").with_default("\r\n"),
            ConfigOption::new("ignore-parse-errors").with_default("false"),
        ]
    }

    fn parse(options: &Options) -> Result<CsvTableFormat> {
        let mut csv = CsvOptions::default();
        if let Some(value) = options.get("field-delimiter") {
            csv.delimiter = character("field-delimiter", value)?;
        }
        if let Some(value) = options.get("quote-character") {
            csv.quote = character("quote-character", value)?;
        }
        if let Some(value) = options.get("escape-character") {
            csv.escape = Some(character("escape-character", value)?);
        }
        if let Some(value) = options.get("line-delimiter") {
            csv.line_delimiter = match value.as_str() {
                r"\r\n" => "\r\n".into(),
                r"\n" => "\n".into(),
                r"\r" => "\r".into(),
                _ => value.clone(),
            };
        }
        csv.null_literal = Some(options.get("null-literal").cloned().unwrap_or_default());
        Ok(CsvTableFormat {
            format: CsvFormat::with_options(csv)?,
            ignore_parse_errors: flag(options, "ignore-parse-errors")?,
        })
    }
}

#[derive(Clone)]
struct CsvTableFormat {
    format: CsvFormat,
    ignore_parse_errors: bool,
}

impl CsvTableFormat {
    fn runtime(&self, schema: &Schema) -> Result<CsvRowCodec> {
        if schema.columns.is_empty() {
            return Err(config("CSV requires at least one column"));
        }
        Ok(CsvRowCodec {
            schema: schema.clone(),
            options: self.clone(),
        })
    }
}

impl DecodingFormat for CsvTableFormat {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(self.runtime(schema)?))
    }
}

impl EncodingFormat for CsvTableFormat {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(self.runtime(schema)?))
    }
}

struct CsvRowCodec {
    schema: Schema,
    options: CsvTableFormat,
}

impl CsvRowCodec {
    fn decode(&self, bytes: &[u8]) -> Result<RowData> {
        let record = self.options.format.deserialize(bytes)?;
        if record.fields.len() != self.schema.columns.len() {
            return Err(invalid("CSV", "record does not match schema width"));
        }
        let fields = self
            .schema
            .columns
            .iter()
            .zip(record.fields)
            .map(|(column, text)| parse_field(column, text.as_deref(), ' '))
            .collect::<Result<_>>()?;
        Ok(RowData::insert(fields))
    }
}

impl RowDataDeserializer for CsvRowCodec {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        match self.decode(bytes) {
            Err(_) if self.options.ignore_parse_errors => Ok(None),
            result => result.map(Some),
        }
    }
}

impl RowDataSerializer for CsvRowCodec {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        check_row("CSV", &self.schema, row)?;
        let fields = self
            .schema
            .columns
            .iter()
            .zip(&row.fields)
            .map(|(column, value)| format_field(column, value, ' '))
            .collect::<Result<_>>()?;
        self.options.format.serialize(&CsvRecord::new(fields))
    }
}
