mod hbase_dynamic_table_factory;
mod hbase_row_data_lookup_function;
mod hbase_table_sink;
mod hbase_table_source;
use crate::common::{invalid, keys};
use flink_table_common::{FieldValue, Schema};
pub use hbase_dynamic_table_factory::*;
pub use hbase_row_data_lookup_function::*;
pub use hbase_table_sink::*;
pub use hbase_table_source::*;
use rh_common_error::Result;
use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

#[derive(Debug, Clone, PartialEq)]
pub struct HBaseRow {
    pub row_key: Vec<u8>,
    pub families: BTreeMap<String, BTreeMap<String, FieldValue>>,
}
impl HBaseRow {
    pub fn new(row_key: impl Into<Vec<u8>>) -> Self {
        Self {
            row_key: row_key.into(),
            families: BTreeMap::new(),
        }
    }
    pub fn put(&mut self, family: &str, qualifier: &str, value: FieldValue) {
        self.families
            .entry(family.into())
            .or_default()
            .insert(qualifier.into(), value);
    }
    pub fn get(&self, family: &str, qualifier: &str) -> Option<&FieldValue> {
        self.families.get(family)?.get(qualifier)
    }
}
#[derive(Default, Clone)]
pub struct HBaseStore(Arc<RwLock<BTreeMap<Vec<u8>, HBaseRow>>>);
impl HBaseStore {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn put(&self, row: HBaseRow) {
        self.0.write().unwrap().insert(row.row_key.clone(), row);
    }
    pub fn get(&self, key: &[u8]) -> Option<HBaseRow> {
        self.0.read().unwrap().get(key).cloned()
    }
    pub fn scan(&self) -> Vec<HBaseRow> {
        self.0.read().unwrap().values().cloned().collect()
    }
    pub fn delete(&self, key: &[u8]) -> bool {
        self.0.write().unwrap().remove(key).is_some()
    }
}
fn row_key_index(schema: &Schema) -> Result<usize> {
    if schema.columns.is_empty() || schema.primary_key.len() > 1 {
        return Err(invalid("HBase requires a single row key"));
    }
    Ok(keys(schema)?.first().copied().unwrap_or(0))
}
fn cell(name: &str) -> (&str, &str) {
    name.split_once(':')
        .or_else(|| name.split_once('.'))
        .unwrap_or(("cf", name))
}
fn encode_key(key: &FieldValue) -> Result<Vec<u8>> {
    if key.is_null() {
        return Err(invalid("null row key"));
    }
    serde_json::to_vec(key).map_err(|e| invalid(e.to_string()))
}
