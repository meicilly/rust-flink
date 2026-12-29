//! Local, bounded Flink 2.0 Table API.
//!
//! Catalog operations are asynchronous. A [Table] is an immutable snapshot, so
//! scalar transformations and [Table::execute] run synchronously. Tables with
//! a connector use registered sources and sinks. Other rows live in the session.
//!
//! ```
//! use flink_table_api::*;
//! let env = TableEnvironment::new();
//! let schema = Schema::new(vec![Column::new("n", LogicalType::Int)]);
//! let result = env.from_values(schema, vec![RowData::insert(vec![FieldValue::Int(2)])])?
//!     .filter(col("n").gt(lit(0)))?
//!     .select([col("n").mul(lit(3)).alias("triple")])?
//!     .execute();
//! assert_eq!(result.rows()[0].fields[0], FieldValue::Int(6));
//! # Ok::<(), RhError>(())
//! ```

pub mod catalog;
mod environment;
mod expression;
mod table;

pub use catalog::{
    register_builtin_catalog_factories, CatalogFactory, CatalogFactoryContext,
    CatalogPartitionSpec, CatalogRegistry, GenericInMemoryCatalogFactory, HiveCatalog,
    HiveCatalogConfig, HiveCatalogFactory, HiveDatabase, HivePartition, HivePartitionFilter,
    MockHiveMetastoreServer,
};
pub use catalog::{InMemoryCatalog, DEFAULT_CATALOG, DEFAULT_DATABASE};
pub use environment::{StatementSet, TableEnvironment};
pub use expression::{col, lit, null_lit, Expression, IntoLiteral};
pub use flink_table_common::connector::{
    ChangelogMode, ChangelogModeBuilder, DecodingFormat, DynamicTableSink, DynamicTableSource,
    EncodingFormat, Format, RowDataDeserializer, RowDataSerializer,
};
pub use flink_table_common::factories::{
    ConfigOption, CreateTableDdl, DecodingFormatFactory, DeserializationFormatFactory,
    DynamicTableFactory, DynamicTableFactoryContext, DynamicTableSinkFactory,
    DynamicTableSourceFactory, EncodingFormatFactory, Factory, FactoryRegistry, FactoryUtil,
    FormatFactory, SerializationFormatFactory, TableFactoryHelper, CONNECTOR, FORMAT,
    FORMAT_SUFFIX, KEY_FORMAT, PROPERTY_VERSION, VALUE_FORMAT,
};
pub use flink_table_common::{
    Catalog, CatalogTable, Column, FieldValue, LogicalType, ObjectIdentifier, RowData, RowKind,
    Schema,
};
pub use rh_common_error::{Result, RhError};
pub use table::{ExecutionStatus, GroupedTable, Table, TableResult};

fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(rh_common_error::ErrorCode::Config, message)
}

#[cfg(test)]
mod tests;
