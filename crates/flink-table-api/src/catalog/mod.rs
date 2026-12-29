//! Catalog implementations and session-scoped factory discovery.
mod factory;
pub mod hive;
mod in_memory;

pub use factory::{
    register_builtin_catalog_factories, CatalogFactory, CatalogFactoryContext, CatalogRegistry,
    GenericInMemoryCatalogFactory,
};
pub use hive::{
    CatalogPartitionSpec, HiveCatalog, HiveCatalogConfig, HiveCatalogFactory, HiveDatabase,
    HivePartition, HivePartitionFilter, MockHiveMetastoreServer,
};
pub use in_memory::{InMemoryCatalog, DEFAULT_CATALOG, DEFAULT_DATABASE};

type CatalogFuture<'a, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = crate::Result<T>> + Send + 'a>>;
