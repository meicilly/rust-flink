use super::Format;
use crate::{RowData, Schema};
use rh_common_error::Result;

pub trait RowDataSerializer: Send + Sync {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>>;
}

pub trait EncodingFormat: Format {
    fn create_runtime_encoder(&self, schema: &Schema) -> Result<Box<dyn RowDataSerializer>>;
}
