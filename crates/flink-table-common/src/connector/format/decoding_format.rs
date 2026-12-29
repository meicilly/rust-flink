use super::Format;
use crate::{RowData, Schema};
use rh_common_error::{ErrorCode, Result, RhError};

pub trait RowDataDeserializer: Send + Sync {
    /// A skipped message produces no row.
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>>;

    fn deserialize_batch(&self, bytes: &[u8]) -> Result<Vec<RowData>> {
        Ok(self.deserialize(bytes)?.into_iter().collect())
    }
}

pub trait DecodingFormat: Format {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>>;

    /// Decode the physical schema and project top-level fields in the requested
    /// order. Formats with native projection pushdown can override this method.
    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        if let Some(index) = projection.iter().find(|&&i| i >= schema.columns.len()) {
            return Err(RhError::new(
                ErrorCode::Config,
                format!(
                    "projection index {index} out of bounds for {} columns",
                    schema.columns.len()
                ),
            ));
        }
        Ok(Box::new(ProjectedDecoder {
            decoder: self.create_runtime_decoder(schema)?,
            projection: projection.to_vec(),
        }))
    }
}

struct ProjectedDecoder {
    decoder: Box<dyn RowDataDeserializer>,
    projection: Vec<usize>,
}

impl ProjectedDecoder {
    fn project(&self, row: RowData) -> Result<RowData> {
        let fields = self
            .projection
            .iter()
            .map(|&i| {
                row.get(i).cloned().ok_or_else(|| {
                    RhError::new(
                        ErrorCode::Serialization,
                        format!("decoded row has no field at index {i}"),
                    )
                })
            })
            .collect::<Result<_>>()?;
        Ok(RowData::with_kind(row.kind, fields))
    }
}

impl RowDataDeserializer for ProjectedDecoder {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        self.decoder
            .deserialize(bytes)?
            .map(|row| self.project(row))
            .transpose()
    }

    fn deserialize_batch(&self, bytes: &[u8]) -> Result<Vec<RowData>> {
        self.decoder
            .deserialize_batch(bytes)?
            .into_iter()
            .map(|row| self.project(row))
            .collect()
    }
}
