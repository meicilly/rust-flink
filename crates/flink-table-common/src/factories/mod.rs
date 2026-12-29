//! Discovery and validation of connector and format factories.
mod create_table_ddl;
pub mod dynamic_table_factory;
pub mod factory;
mod factory_registry;
pub mod factory_util;
pub mod format_factory;

pub use dynamic_table_factory::{
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory,
};
pub use factory::{ConfigOption, Factory};
pub use factory_util::{
    CreateTableDdl, FactoryRegistry, FactoryUtil, TableFactoryHelper, CONNECTOR, FORMAT,
    FORMAT_SUFFIX, KEY_FORMAT, PROPERTY_VERSION, VALUE_FORMAT,
};
pub use format_factory::{
    DecodingFormatFactory, DeserializationFormatFactory, EncodingFormatFactory, FormatFactory,
    SerializationFormatFactory,
};

fn invalid(message: impl Into<String>) -> rh_common_error::RhError {
    rh_common_error::RhError::new(rh_common_error::ErrorCode::Config, message)
}
