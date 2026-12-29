//! Common binding between table factories and message-oriented codecs.

use crate::{config, invalid, DeserializationSchema, SerializationSchema};
use flink_table_common::{RowData, RowDataDeserializer, RowDataSerializer, Schema};
use rh_common_error::Result;
use std::collections::BTreeMap;

pub(crate) type Options = BTreeMap<String, String>;

// Both directions must accept the same projected options, including when
// invoked directly (without TableFactoryHelper validating the keys first).
macro_rules! impl_format_factory {
    ($factory:ident, $id:literal, $format:ty $(, forward: [$($key:literal),+])?) => {
        impl flink_table_common::Factory for $factory {
            fn factory_identifier(&self) -> &str {
                $id
            }

            fn required_options(&self) -> Vec<flink_table_common::ConfigOption> {
                Vec::new()
            }

            fn optional_options(&self) -> Vec<flink_table_common::ConfigOption> {
                Self::options()
            }

            $(
                fn forward_options(&self) -> Vec<flink_table_common::ConfigOption> {
                    Self::options().into_iter()
                        .filter(|option| matches!(option.key.as_str(), $($key)|+))
                        .collect()
                }
            )?
        }

        impl flink_table_common::FormatFactory for $factory {}

        impl $factory {
            fn create(
                &self,
                options: &$crate::format_factory::Options,
            ) -> rh_common_error::Result<$format> {
                flink_table_common::FactoryUtil::validate_factory_options(self, options)?;
                Self::parse(options)
            }
        }

        impl flink_table_common::DeserializationFormatFactory for $factory {
            fn create_decoding_format(
                &self,
                _context: &flink_table_common::DynamicTableFactoryContext,
                options: &$crate::format_factory::Options,
            ) -> rh_common_error::Result<Box<dyn flink_table_common::DecodingFormat>> {
                Ok(Box::new(self.create(options)?))
            }
        }

        impl flink_table_common::SerializationFormatFactory for $factory {
            fn create_encoding_format(
                &self,
                _context: &flink_table_common::DynamicTableFactoryContext,
                options: &$crate::format_factory::Options,
            ) -> rh_common_error::Result<Box<dyn flink_table_common::EncodingFormat>> {
                Ok(Box::new(self.create(options)?))
            }
        }

        impl flink_table_common::Format for $format {
            fn changelog_mode(&self) -> flink_table_common::ChangelogMode {
                flink_table_common::ChangelogMode::insert_only()
            }
        }
    };
}
pub(crate) use impl_format_factory;

pub(crate) fn flag(options: &Options, key: &str) -> Result<bool> {
    match options.get(key) {
        None => Ok(false),
        Some(v) if v.eq_ignore_ascii_case("true") => Ok(true),
        Some(v) if v.eq_ignore_ascii_case("false") => Ok(false),
        Some(_) => Err(config(format!("'{key}' must be true or false"))),
    }
}

pub(crate) fn positive_size(options: &Options, key: &str, default: usize) -> Result<usize> {
    let Some(value) = options.get(key) else {
        return Ok(default);
    };
    value
        .parse()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| config(format!("'{key}' must be a positive integer")))
}

// Wrap existing schemas rather than adding a second serialize/deserialize
// method to their public API.
pub(crate) struct RowCodec<T>(pub T);

impl<T: DeserializationSchema<RowData>> RowDataDeserializer for RowCodec<T> {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        self.0.deserialize_or_skip(bytes)
    }
}

impl<T: SerializationSchema<RowData>> RowDataSerializer for RowCodec<T> {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        self.0.serialize(row)
    }
}

// Use the same file writer as the bulk APIs, without buffering or cloning
// the row for a single-message write.
pub(crate) struct ColumnarEncoder {
    pub schema: Schema,
    pub size: usize,
    pub orc: bool,
}

impl RowDataSerializer for ColumnarEncoder {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        if row.arity() != self.schema.columns.len() {
            return Err(invalid("columnar", "row does not match schema width"));
        }
        crate::column_file(&self.schema, std::slice::from_ref(row), self.size, self.orc)
    }
}

pub(crate) fn single_row(format: &str, mut rows: Vec<RowData>) -> Result<Option<RowData>> {
    if rows.len() > 1 {
        return Err(invalid(
            format,
            "multiple rows in file, use deserialize_batch",
        ));
    }
    Ok(rows.pop())
}
