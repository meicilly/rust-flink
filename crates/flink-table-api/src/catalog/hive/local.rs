use super::metastore::{partition_keys, Change, Metastore, Partition};
use super::{HiveDatabase, HivePartition};
use crate::{invalid, table::validate_schema, CatalogTable, Result, RhError};
use rh_common_error::ErrorCode;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

#[derive(Debug, Serialize, Deserialize)]
struct Metadata {
    databases: BTreeMap<String, Database>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Database {
    metadata: HiveDatabase,
    tables: BTreeMap<String, Table>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Table {
    definition: CatalogTable,
    // Sorted by the ordered tuple, so arbitrary values (including '/', '='
    // and quotes) round-trip without a delimiter or JSON map-key escaping.
    partitions: Vec<Partition>,
}

impl Table {
    fn check_values(&self, values: &[String]) -> Result<()> {
        let keys = partition_keys(&self.definition)?;
        if keys.is_empty()
            || keys.len() != values.len()
            || values.iter().any(|v| v.trim().is_empty())
        {
            return Err(invalid(format!(
                "invalid partition values for keys {keys:?}"
            )));
        }
        Ok(())
    }
}

impl Metadata {
    fn new(default: &str) -> Self {
        Self {
            databases: BTreeMap::from([(default.to_owned(), Database::default())]),
        }
    }

    fn database(&self, name: &str) -> Result<&Database> {
        self.databases
            .get(name)
            .ok_or_else(|| missing_database(name))
    }

    fn table(&self, db: &str, name: &str) -> Result<&Table> {
        self.database(db)?
            .tables
            .get(name)
            .ok_or_else(|| missing_table(db, name))
    }

    fn load(path: &Path) -> Result<Self> {
        serde_json::from_slice(&fs::read(path)?).map_err(|e| json_error(path, e))
    }

    fn validate(&self) -> Result<()> {
        for (db, database) in &self.databases {
            check_name("database", db)?;
            for (name, table) in &database.tables {
                check_name("table", name)?;
                validate_schema(&table.definition.schema)?;
                partition_keys(&table.definition)?;
                for partition in &table.partitions {
                    table.check_values(&partition.values)?;
                }
                if table
                    .partitions
                    .windows(2)
                    .any(|pair| pair[0].values >= pair[1].values)
                {
                    return Err(invalid(format!(
                        "duplicate or unordered partitions in '{db}.{name}'"
                    )));
                }
            }
        }
        Ok(())
    }

    fn persist(&self, path: &Path) -> Result<()> {
        static NEXT_TEMP: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_TEMP.fetch_add(1, Ordering::Relaxed);
        let temp = path.with_file_name(format!(".hive-metastore-{}-{id}.tmp", std::process::id()));
        let mut file = File::create_new(&temp)?;
        let result = (|| {
            let bytes = serde_json::to_vec(self).map_err(|e| json_error(path, e))?;
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temp, path)?;
            Ok(())
        })();
        if result.is_err() {
            let _ = fs::remove_file(temp);
        }
        result
    }
}

fn json_error(path: &Path, error: serde_json::Error) -> RhError {
    RhError::new(
        ErrorCode::Serialization,
        format!("Hive metadata '{}': {error}", path.display()),
    )
}

fn check_name(kind: &str, name: &str) -> Result<()> {
    if name.trim().is_empty() {
        return Err(invalid(format!("{kind} name cannot be empty")));
    }
    Ok(())
}

fn missing_database(name: &str) -> RhError {
    invalid(format!("database '{name}' does not exist"))
}

fn missing_table(db: &str, table: &str) -> RhError {
    invalid(format!("table '{db}.{table}' does not exist"))
}

// All file-backed handles in this process reload the last committed snapshot
// under the same lock. A failed write never becomes visible to any handle.
static FILE_TRANSACTION: Mutex<()> = Mutex::new(());

pub(super) struct LocalMetastore {
    path: Option<PathBuf>,
    memory: Mutex<Metadata>,
}

impl LocalMetastore {
    pub fn open(path: Option<PathBuf>, default: &str) -> Result<Self> {
        let initial = Metadata::new(default);
        if let Some(path) = &path {
            let _guard = FILE_TRANSACTION
                .lock()
                .map_err(|_| invalid("Hive file lock poisoned"))?;
            if path.try_exists()? {
                let metadata = Metadata::load(path)?;
                metadata.validate()?;
                if !metadata.databases.contains_key(default) {
                    return Err(missing_database(default));
                }
            } else {
                if let Some(parent) = path.parent() {
                    fs::create_dir_all(parent)?;
                }
                initial.persist(path)?;
            }
        }
        Ok(Self {
            path,
            memory: Mutex::new(initial),
        })
    }

    fn access<T>(&self, write: bool, op: impl FnOnce(&mut Metadata) -> Result<T>) -> Result<T> {
        if let Some(path) = &self.path {
            let _guard = FILE_TRANSACTION
                .lock()
                .map_err(|_| invalid("Hive file lock poisoned"))?;
            let mut snapshot = Metadata::load(path)?;
            let result = op(&mut snapshot)?;
            if write {
                snapshot.persist(path)?;
            }
            Ok(result)
        } else {
            let mut metadata = self
                .memory
                .lock()
                .map_err(|_| invalid("Hive metastore lock poisoned"))?;
            op(&mut metadata)
        }
    }
}

impl Metastore for LocalMetastore {
    fn change_database(
        &self,
        db: &str,
        change: Change<HiveDatabase>,
        ignore: bool,
        cascade: bool,
    ) -> Result<()> {
        check_name("database", db)?;
        self.access(true, |m| {
            let databases = &mut m.databases;
            if change.skip(
                databases.contains_key(db),
                ignore,
                &format!("database '{db}'"),
            )? {
                return Ok(());
            }
            match change {
                Change::Create(metadata) | Change::Alter(metadata) => {
                    databases.entry(db.into()).or_default().metadata = metadata;
                }
                Change::Drop => {
                    if !cascade && !databases[db].tables.is_empty() {
                        return Err(invalid(format!("database '{db}' is not empty")));
                    }
                    databases.remove(db);
                }
            }
            Ok(())
        })
    }

    fn get_database(&self, db: &str) -> Result<Option<HiveDatabase>> {
        self.access(false, |m| {
            Ok(m.databases.get(db).map(|d| d.metadata.clone()))
        })
    }

    fn list_databases(&self) -> Result<Vec<String>> {
        self.access(false, |m| Ok(m.databases.keys().cloned().collect()))
    }

    fn change_table(
        &self,
        db: &str,
        table: &str,
        change: Change<CatalogTable>,
        ignore: bool,
    ) -> Result<()> {
        check_name("table", table)?;
        self.access(true, |m| {
            let Some(database) = m.databases.get_mut(db) else {
                return if ignore && !matches!(change, Change::Create(_)) {
                    Ok(())
                } else {
                    Err(missing_database(db))
                };
            };
            let tables = &mut database.tables;
            if change.skip(
                tables.contains_key(table),
                ignore,
                &format!("table '{db}.{table}'"),
            )? {
                return Ok(());
            }
            match change {
                Change::Create(definition) | Change::Alter(definition) => {
                    validate_schema(&definition.schema)?;
                    let keys = partition_keys(&definition)?;
                    if let Some(existing) = tables.get_mut(table) {
                        if !existing.partitions.is_empty()
                            && partition_keys(&existing.definition)? != keys
                        {
                            return Err(invalid(
                                "cannot change partition keys while partitions exist",
                            ));
                        }
                        existing.definition = definition;
                    } else {
                        tables.insert(
                            table.into(),
                            Table {
                                definition,
                                partitions: vec![],
                            },
                        );
                    }
                }
                Change::Drop => {
                    tables.remove(table);
                }
            }
            Ok(())
        })
    }

    fn get_table(&self, db: &str, table: &str) -> Result<Option<CatalogTable>> {
        self.access(false, |m| {
            Ok(m.database(db)?
                .tables
                .get(table)
                .map(|t| t.definition.clone()))
        })
    }

    fn list_tables(&self, db: &str) -> Result<Vec<String>> {
        self.access(false, |m| {
            Ok(m.database(db)?.tables.keys().cloned().collect())
        })
    }

    fn change_partition(
        &self,
        db: &str,
        table: &str,
        values: Vec<String>,
        change: Change<HivePartition>,
        ignore: bool,
    ) -> Result<()> {
        self.access(true, |m| {
            let t = m
                .databases
                .get_mut(db)
                .ok_or_else(|| missing_database(db))?
                .tables
                .get_mut(table)
                .ok_or_else(|| missing_table(db, table))?;
            t.check_values(&values)?;
            let parts = &mut t.partitions;
            let pos = parts.binary_search_by(|p| p.values.cmp(&values));
            if change.skip(
                pos.is_ok(),
                ignore,
                &format!("partition {values:?} of '{db}.{table}'"),
            )? {
                return Ok(());
            }
            match (change, pos) {
                (Change::Create(metadata), Err(i)) => {
                    parts.insert(i, Partition { values, metadata })
                }
                (Change::Alter(metadata), Ok(i)) => parts[i].metadata = metadata,
                (Change::Drop, Ok(i)) => {
                    parts.remove(i);
                }
                _ => unreachable!("existence checked above"),
            }
            Ok(())
        })
    }

    fn get_partition(
        &self,
        db: &str,
        table: &str,
        values: &[String],
    ) -> Result<Option<HivePartition>> {
        self.access(false, |m| {
            let t = m.table(db, table)?;
            t.check_values(values)?;
            Ok(t.partitions
                .binary_search_by(|p| p.values.as_slice().cmp(values))
                .ok()
                .map(|i| t.partitions[i].metadata.clone()))
        })
    }

    fn list_partitions(&self, db: &str, table: &str) -> Result<Vec<Partition>> {
        self.access(false, |m| Ok(m.table(db, table)?.partitions.clone()))
    }
}
