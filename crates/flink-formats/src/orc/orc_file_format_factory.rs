use super::{OrcColumnarRowInputFormat, OrcFormatOptions};
use crate::format_factory::{
    impl_format_factory, positive_size, single_row, ColumnarEncoder, Options,
};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowData, RowDataDeserializer, RowDataSerializer,
    Schema,
};
use rh_common_error::Result;

/// Each message uses the same file representation as [`super::OrcBulkWriter`].
#[derive(Debug, Clone, Copy, Default)]
pub struct OrcFileFormatFactory;

impl_format_factory!(OrcFileFormatFactory, "orc", OrcFormatOptions);

impl OrcFileFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![ConfigOption::new("stripe-size")
            .with_default(OrcFormatOptions::default().stripe_size.to_string())]
    }

    fn parse(options: &Options) -> Result<OrcFormatOptions> {
        Ok(OrcFormatOptions {
            stripe_size: positive_size(
                options,
                "stripe-size",
                OrcFormatOptions::default().stripe_size,
            )?,
        })
    }
}

impl DecodingFormat for OrcFormatOptions {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(OrcColumnarRowInputFormat::new(schema.clone())))
    }

    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(
            OrcColumnarRowInputFormat::new(schema.clone()).with_projection(projection.to_vec())?,
        ))
    }
}

impl RowDataDeserializer for OrcColumnarRowInputFormat {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        single_row("ORC", self.read(bytes)?)
    }

    fn deserialize_batch(&self, bytes: &[u8]) -> Result<Vec<RowData>> {
        self.read(bytes)
    }
}

impl EncodingFormat for OrcFormatOptions {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(ColumnarEncoder {
            schema: schema.clone(),
            size: self.stripe_size,
            orc: true,
        }))
    }
}
