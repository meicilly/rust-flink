use super::{ParquetColumnarRowInputFormat, ParquetFormatOptions};
use crate::format_factory::{
    impl_format_factory, positive_size, single_row, ColumnarEncoder, Options,
};
use flink_table_common::{
    ConfigOption, DecodingFormat, EncodingFormat, RowData, RowDataDeserializer, RowDataSerializer,
    Schema,
};
use rh_common_error::Result;

/// Each message uses the same file representation as [`super::ParquetBulkWriter`].
#[derive(Debug, Clone, Copy, Default)]
pub struct ParquetFileFormatFactory;

impl_format_factory!(ParquetFileFormatFactory, "parquet", ParquetFormatOptions);

impl ParquetFileFormatFactory {
    fn options() -> Vec<ConfigOption> {
        vec![ConfigOption::new("row-group-size")
            .with_default(ParquetFormatOptions::default().row_group_size.to_string())]
    }

    fn parse(options: &Options) -> Result<ParquetFormatOptions> {
        Ok(ParquetFormatOptions {
            row_group_size: positive_size(
                options,
                "row-group-size",
                ParquetFormatOptions::default().row_group_size,
            )?,
        })
    }
}

impl DecodingFormat for ParquetFormatOptions {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(ParquetColumnarRowInputFormat::new(schema.clone())))
    }

    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(
            ParquetColumnarRowInputFormat::new(schema.clone())
                .with_projection(projection.to_vec())?,
        ))
    }
}

impl RowDataDeserializer for ParquetColumnarRowInputFormat {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        single_row("Parquet", self.read(bytes)?)
    }

    fn deserialize_batch(&self, bytes: &[u8]) -> Result<Vec<RowData>> {
        self.read(bytes)
    }
}

impl EncodingFormat for ParquetFormatOptions {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(ColumnarEncoder {
            schema: schema.clone(),
            size: self.row_group_size,
            orc: false,
        }))
    }
}
