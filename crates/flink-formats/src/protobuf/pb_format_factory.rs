use super::{PbFormatOptions, PbRowDataDeserializationSchema, PbRowDataSerializationSchema};
use crate::format_factory::{flag, impl_format_factory, Options, RowCodec};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowDataDeserializer, RowDataSerializer, Schema,
};
use rh_common_error::Result;

/// Protobuf messages use the column order in the runtime schema as field numbers.
#[derive(Debug, Clone, Copy, Default)]
pub struct PbFormatFactory;

impl_format_factory!(PbFormatFactory, "protobuf", PbFormatOptions);

impl PbFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![ConfigOption::new("ignore-parse-errors").with_default("false")]
    }

    fn parse(options: &Options) -> Result<PbFormatOptions> {
        Ok(PbFormatOptions {
            ignore_parse_errors: flag(options, "ignore-parse-errors")?,
        })
    }
}

impl DecodingFormat for PbFormatOptions {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(RowCodec(
            PbRowDataDeserializationSchema::with_options(schema.clone(), self.clone()),
        )))
    }

    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        let decoder = PbRowDataDeserializationSchema::with_options(schema.clone(), self.clone());
        Ok(Box::new(RowCodec(
            decoder.with_projection(projection.to_vec())?,
        )))
    }
}

impl EncodingFormat for PbFormatOptions {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(RowCodec(PbRowDataSerializationSchema::new(
            schema.clone(),
        ))))
    }
}
