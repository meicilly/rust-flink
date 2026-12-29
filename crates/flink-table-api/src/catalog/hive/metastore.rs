use super::{HiveDatabase, HivePartition};
use crate::{invalid, CatalogTable, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub(super) enum Change<T> {
    Create(T),
    Alter(T),
    Drop,
}

impl<T> Change<T> {
    /// Check the existence precondition before validation or mutation. A
    /// successful IF [NOT] EXISTS no-op must preserve all child objects.
    pub fn skip(&self, exists: bool, ignore: bool, object: &str) -> Result<bool> {
        if matches!(self, Self::Create(_)) != exists {
            return Ok(false);
        }
        if ignore {
            return Ok(true);
        }
        let reason = if exists {
            "already exists"
        } else {
            "does not exist"
        };
        Err(invalid(format!("{object} {reason}")))
    }
}

/// Hive represents partition identities as values in table key order.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Partition {
    pub values: Vec<String>,
    pub metadata: HivePartition,
}

pub(super) trait Metastore: Send + Sync {
    fn change_database(
        &self,
        db: &str,
        change: Change<HiveDatabase>,
        ignore: bool,
        cascade: bool,
    ) -> Result<()>;
    fn get_database(&self, db: &str) -> Result<Option<HiveDatabase>>;
    fn list_databases(&self) -> Result<Vec<String>>;

    fn change_table(
        &self,
        db: &str,
        table: &str,
        change: Change<CatalogTable>,
        ignore: bool,
    ) -> Result<()>;
    fn get_table(&self, db: &str, table: &str) -> Result<Option<CatalogTable>>;
    fn list_tables(&self, db: &str) -> Result<Vec<String>>;

    fn change_partition(
        &self,
        db: &str,
        table: &str,
        values: Vec<String>,
        change: Change<HivePartition>,
        ignore: bool,
    ) -> Result<()>;
    fn get_partition(
        &self,
        db: &str,
        table: &str,
        values: &[String],
    ) -> Result<Option<HivePartition>>;
    fn list_partitions(&self, db: &str, table: &str) -> Result<Vec<Partition>>;
}

pub(super) fn partition_keys(table: &CatalogTable) -> Result<Vec<&str>> {
    let Some(keys) = table.options.get("partition-keys") else {
        return Ok(vec![]);
    };
    let mut seen = BTreeSet::new();
    keys.split(',')
        .map(|s| {
            let key = s.trim();
            if key.is_empty() || table.schema.index_of(key).is_none() || !seen.insert(key) {
                return Err(invalid(format!(
                    "unknown or duplicate partition key '{key}'"
                )));
            }
            Ok(key)
        })
        .collect()
}
