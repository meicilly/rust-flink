use super::Factory;
use crate::{CatalogTable, DynamicTableSink, DynamicTableSource, ObjectIdentifier, Schema};
use rh_common_error::Result;
use std::collections::BTreeMap;

/// A resolved table and the session configuration visible at binding time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DynamicTableFactoryContext {
    pub object_identifier: ObjectIdentifier,
    pub catalog_table: CatalogTable,
    pub configuration: BTreeMap<String, String>,
    pub is_temporary: bool,
}

impl DynamicTableFactoryContext {
    pub fn new(object_identifier: ObjectIdentifier, catalog_table: CatalogTable) -> Self {
        Self {
            object_identifier,
            catalog_table,
            configuration: BTreeMap::new(),
            is_temporary: false,
        }
    }

    pub fn with_configuration(mut self, configuration: BTreeMap<String, String>) -> Self {
        self.configuration = configuration;
        self
    }

    pub fn with_temporary(mut self, is_temporary: bool) -> Self {
        self.is_temporary = is_temporary;
        self
    }

    pub fn object_identifier(&self) -> &ObjectIdentifier {
        &self.object_identifier
    }

    pub fn catalog_table(&self) -> &CatalogTable {
        &self.catalog_table
    }

    pub fn configuration(&self) -> &BTreeMap<String, String> {
        &self.configuration
    }

    pub fn is_temporary(&self) -> bool {
        self.is_temporary
    }

    pub fn options(&self) -> &BTreeMap<String, String> {
        &self.catalog_table.options
    }

    pub fn schema(&self) -> &Schema {
        &self.catalog_table.schema
    }
}

pub trait DynamicTableFactory: Factory {}

pub trait DynamicTableSourceFactory: DynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>>;
}

pub trait DynamicTableSinkFactory: DynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>>;
}
