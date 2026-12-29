//! Hive metadata for local warehouses and the framed TCP mock metastore.
//!
//! Declare partition columns in `CatalogTable.options["partition-keys"]` as a
//! comma-separated list in Hive order. The catalog stores metadata only.
//! File and TCP operations are blocking, including when polling Catalog futures.
mod config;
mod local;
mod metastore;
mod partition;
mod thrift;

pub use config::{HiveCatalogConfig, HiveCatalogFactory};
pub use partition::{CatalogPartitionSpec, HivePartition, HivePartitionFilter};
pub use thrift::MockHiveMetastoreServer;

use super::CatalogFuture;
use crate::{invalid, Catalog, CatalogTable, Result};
use local::LocalMetastore;
use metastore::{Change, Metastore};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HiveDatabase {
    pub properties: BTreeMap<String, String>,
    pub comment: Option<String>,
    pub location_uri: Option<String>,
}

/// A catalog name is a session alias. Multiple aliases may share a metastore.
pub struct HiveCatalog {
    name: String,
    config: HiveCatalogConfig,
    store: Box<dyn Metastore>,
}

impl std::fmt::Debug for HiveCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveCatalog")
            .field("name", &self.name)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl HiveCatalog {
    /// A fresh local store is initialized with the configured default database.
    /// An existing store must already contain that database.
    pub fn new(name: impl Into<String>, config: HiveCatalogConfig) -> Result<Self> {
        let name = name.into();
        if name.trim().is_empty() {
            return Err(invalid("catalog name cannot be empty"));
        }
        config.validate()?;
        let store: Box<dyn Metastore> = if let Some(uris) = &config.metastore_uris {
            let client = thrift::Client::new(uris)?;
            if client.get_database(&config.default_database)?.is_none() {
                return Err(invalid(format!(
                    "default database '{}' does not exist",
                    config.default_database
                )));
            }
            Box::new(client)
        } else {
            Box::new(LocalMetastore::open(
                config.local_path()?,
                &config.default_database,
            )?)
        };
        Ok(Self {
            name,
            config,
            store,
        })
    }

    pub fn config(&self) -> &HiveCatalogConfig {
        &self.config
    }

    /// The common Catalog method creates a database with empty properties.
    pub async fn create_database_with_metadata(
        &self,
        name: &str,
        database: HiveDatabase,
        ignore_if_exists: bool,
    ) -> Result<()> {
        self.store
            .change_database(name, Change::Create(database), ignore_if_exists, false)
    }

    pub async fn get_database(&self, name: &str) -> Result<Option<HiveDatabase>> {
        self.store.get_database(name)
    }

    pub async fn alter_database(
        &self,
        name: &str,
        database: HiveDatabase,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.store
            .change_database(name, Change::Alter(database), ignore_if_not_exists, false)
    }

    pub async fn drop_database(&self, name: &str, ignore_if_not_exists: bool) -> Result<()> {
        self.drop_database_with_cascade(name, ignore_if_not_exists, false)
            .await
    }

    pub async fn drop_database_with_cascade(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        self.store
            .change_database(name, Change::Drop, ignore_if_not_exists, cascade)
    }

    pub async fn alter_table(
        &self,
        database: &str,
        table: &str,
        definition: CatalogTable,
        ignore_if_not_exists: bool,
    ) -> Result<()> {
        self.store.change_table(
            database,
            table,
            Change::Alter(definition),
            ignore_if_not_exists,
        )
    }
}

impl Catalog for HiveCatalog {
    fn name(&self) -> &str {
        &self.name
    }

    fn default_database(&self) -> &str {
        &self.config.default_database
    }

    fn create_database<'s: 'f, 'd: 'f, 'f>(
        &'s self,
        name: &'d str,
        ignore_if_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(self.create_database_with_metadata(
            name,
            HiveDatabase::default(),
            ignore_if_exists,
        ))
    }

    fn list_databases<'s: 'f, 'f>(&'s self) -> CatalogFuture<'f, Vec<String>> {
        Box::pin(async move { self.store.list_databases() })
    }

    fn create_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
        definition: CatalogTable,
        ignore_if_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(async move {
            self.store.change_table(
                database,
                table,
                Change::Create(definition),
                ignore_if_exists,
            )
        })
    }

    fn get_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
    ) -> CatalogFuture<'f, Option<CatalogTable>> {
        Box::pin(async move { self.store.get_table(database, table) })
    }

    fn drop_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
        ignore_if_not_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(async move {
            self.store
                .change_table(database, table, Change::Drop, ignore_if_not_exists)
        })
    }

    fn list_tables<'s: 'f, 'd: 'f, 'f>(
        &'s self,
        database: &'d str,
    ) -> CatalogFuture<'f, Vec<String>> {
        Box::pin(async move { self.store.list_tables(database) })
    }
}
