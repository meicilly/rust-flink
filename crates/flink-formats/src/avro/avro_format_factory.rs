use super::{AvroFormatOptions, AvroRowDataDeserializationSchema, AvroRowDataSerializationSchema};
use crate::format_factory::{flag, impl_format_factory, Options, RowCodec};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowDataDeserializer, RowDataSerializer, Schema,
};
use rh_common_error::Result;

/// Binary Avro messages with a schema derived from the physical table columns.
#[derive(Debug, Clone, Copy, Default)]
pub struct AvroFormatFactory;

impl_format_factory!(AvroFormatFactory, "avro", AvroFormatOptions);

impl AvroFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![ConfigOption::new("ignore-parse-errors").with_default("false")]
    }

    fn parse(options: &Options) -> Result<AvroFormatOptions> {
        Ok(AvroFormatOptions {
            ignore_parse_errors: flag(options, "ignore-parse-errors")?,
        })
    }
}

impl DecodingFormat for AvroFormatOptions {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(RowCodec(
            AvroRowDataDeserializationSchema::with_options(schema.clone(), self.clone()),
        )))
    }

    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        let decoder = AvroRowDataDeserializationSchema::with_options(schema.clone(), self.clone());
        Ok(Box::new(RowCodec(
            decoder.with_projection(projection.to_vec())?,
        )))
    }
}

impl EncodingFormat for AvroFormatOptions {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(RowCodec(AvroRowDataSerializationSchema::new(
            schema.clone(),
        ))))
    }
}
