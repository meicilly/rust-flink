use super::{DynamicTableFactoryContext, Factory};
use crate::{DecodingFormat, EncodingFormat};
use rh_common_error::Result;
use std::collections::BTreeMap;

pub trait FormatFactory: Factory {}

pub trait DecodingFormatFactory: FormatFactory {
    fn create_decoding_format(
        &self,
        context: &DynamicTableFactoryContext,
        format_options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn DecodingFormat>>;
}

pub trait EncodingFormatFactory: FormatFactory {
    fn create_encoding_format(
        &self,
        context: &DynamicTableFactoryContext,
        format_options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn EncodingFormat>>;
}

pub use DecodingFormatFactory as DeserializationFormatFactory;
pub use EncodingFormatFactory as SerializationFormatFactory;
