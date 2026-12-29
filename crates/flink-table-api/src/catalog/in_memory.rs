use super::CatalogFuture;
use crate::{invalid, Catalog, CatalogTable, Result};
use std::collections::{btree_map::Entry, BTreeMap};
use std::sync::{Mutex, MutexGuard};

pub const DEFAULT_CATALOG: &str = "default_catalog";
pub const DEFAULT_DATABASE: &str = "default_database";

type Databases = BTreeMap<String, BTreeMap<String, CatalogTable>>;

#[derive(Debug)]
pub struct InMemoryCatalog {
    name: String,
    default_database: String,
    databases: Mutex<Databases>,
}

impl Default for InMemoryCatalog {
    fn default() -> Self {
        Self::new(DEFAULT_CATALOG)
    }
}

impl InMemoryCatalog {
    pub fn new(name: impl Into<String>) -> Self {
        Self::with_default_database(name, DEFAULT_DATABASE)
    }

    pub fn with_default_database(name: impl Into<String>, database: impl Into<String>) -> Self {
        let default_database = database.into();
        let databases = BTreeMap::from([(default_database.clone(), BTreeMap::new())]);
        Self {
            name: name.into(),
            default_database,
            databases: Mutex::new(databases),
        }
    }

    fn databases(&self) -> Result<MutexGuard<'_, Databases>> {
        self.databases
            .lock()
            .map_err(|_| invalid("catalog lock poisoned"))
    }

    /// DROP DATABASE with RESTRICT semantics.
    pub async fn drop_database(&self, name: &str, ignore_if_not_exists: bool) -> Result<()> {
        self.drop_database_with_cascade(name, ignore_if_not_exists, false)
            .await
    }

    /// With CASCADE, remove the database and all of its tables together.
    pub async fn drop_database_with_cascade(
        &self,
        name: &str,
        ignore_if_not_exists: bool,
        cascade: bool,
    ) -> Result<()> {
        if name.trim().is_empty() {
            return Err(invalid("database name cannot be empty"));
        }
        let mut databases = self.databases()?;
        match databases.get(name) {
            None if ignore_if_not_exists => Ok(()),
            None => Err(missing_database(name)),
            Some(tables) if !cascade && !tables.is_empty() => {
                Err(invalid(format!("database '{name}' is not empty")))
            }
            Some(_) => {
                databases.remove(name);
                Ok(())
            }
        }
    }
}

fn missing_database(database: &str) -> crate::RhError {
    invalid(format!("database '{database}' does not exist"))
}

impl Catalog for InMemoryCatalog {
    fn name(&self) -> &str {
        &self.name
    }

    fn default_database(&self) -> &str {
        &self.default_database
    }

    fn create_database<'s: 'f, 'd: 'f, 'f>(
        &'s self,
        name: &'d str,
        ignore_if_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(async move {
            if name.trim().is_empty() {
                return Err(invalid("database name cannot be empty"));
            }
            match self.databases()?.entry(name.into()) {
                Entry::Occupied(_) if !ignore_if_exists => {
                    Err(invalid(format!("database '{name}' already exists")))
                }
                entry => {
                    entry.or_default();
                    Ok(())
                }
            }
        })
    }

    fn list_databases<'s: 'f, 'f>(&'s self) -> CatalogFuture<'f, Vec<String>> {
        Box::pin(async move { Ok(self.databases()?.keys().cloned().collect()) })
    }

    fn create_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
        definition: CatalogTable,
        ignore_if_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(async move {
            let mut databases = self.databases()?;
            let tables = databases
                .get_mut(database)
                .ok_or_else(|| missing_database(database))?;
            if table.trim().is_empty() {
                return Err(invalid("table name cannot be empty"));
            }
            match tables.entry(table.into()) {
                Entry::Occupied(_) if !ignore_if_exists => Err(invalid(format!(
                    "table '{database}.{table}' already exists"
                ))),
                Entry::Occupied(_) => Ok(()),
                Entry::Vacant(entry) => {
                    crate::table::validate_schema(&definition.schema)?;
                    entry.insert(definition);
                    Ok(())
                }
            }
        })
    }

    fn get_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
    ) -> CatalogFuture<'f, Option<CatalogTable>> {
        Box::pin(async move {
            let databases = self.databases()?;
            let tables = databases
                .get(database)
                .ok_or_else(|| missing_database(database))?;
            Ok(tables.get(table).cloned())
        })
    }

    fn drop_table<'s: 'f, 'd: 'f, 't: 'f, 'f>(
        &'s self,
        database: &'d str,
        table: &'t str,
        ignore_if_not_exists: bool,
    ) -> CatalogFuture<'f, ()> {
        Box::pin(async move {
            let mut databases = self.databases()?;
            let removed = databases
                .get_mut(database)
                .and_then(|tables| tables.remove(table));
            if removed.is_none() && !ignore_if_not_exists {
                return Err(invalid(format!(
                    "table '{database}.{table}' does not exist"
                )));
            }
            Ok(())
        })
    }

    fn list_tables<'s: 'f, 'd: 'f, 'f>(
        &'s self,
        database: &'d str,
    ) -> CatalogFuture<'f, Vec<String>> {
        Box::pin(async move {
            let databases = self.databases()?;
            let tables = databases
                .get(database)
                .ok_or_else(|| missing_database(database))?;
            Ok(tables.keys().cloned().collect())
        })
    }
}
