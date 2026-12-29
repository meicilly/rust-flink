use super::{HBaseStore, HBaseTableSink, HBaseTableSource};
use crate::common::*;
use crate::LookupOptions;
use flink_table_common::*;
use rh_common_error::Result;
use std::{collections::BTreeMap, sync::Mutex};
type TableId = (String, String, String);
#[derive(Default)]
pub struct HBaseDynamicTableFactory {
    stores: Mutex<BTreeMap<TableId, HBaseStore>>,
}
factory!(
    HBaseDynamicTableFactory,
    "hbase",
    ["table-name", "zookeeper.quorum"],
    ["zookeeper.znode.parent", "sink.buffer-flush.max-rows"],
    LookupOptions::config_options()
);
impl HBaseDynamicTableFactory {
    fn store(&self, c: &DynamicTableFactoryContext) -> Result<(HBaseStore, LookupOptions)> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        let options = LookupOptions::from_options(c.options())?;
        let id = (
            required(c, "zookeeper.quorum")?.into(),
            c.options()
                .get("zookeeper.znode.parent")
                .cloned()
                .unwrap_or_else(|| "/hbase".into()),
            required(c, "table-name")?.into(),
        );
        let store = self.stores.lock().unwrap().entry(id).or_default().clone();
        Ok((store, options))
    }

    /// Return the concrete source so callers can also use `LookupTableSource`.
    pub fn create_lookup_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<HBaseTableSource> {
        let (store, options) = self.store(c)?;
        Ok(HBaseTableSource::new(store, c.schema().clone())?.with_lookup_options(options))
    }
}
impl DynamicTableSourceFactory for HBaseDynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        Ok(Box::new(self.create_lookup_table_source(c)?))
    }
}
impl DynamicTableSinkFactory for HBaseDynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let mut sink = HBaseTableSink::new(self.store(c)?.0, c.schema().clone())?;
        sink.batch = batch_size(c)?;
        Ok(Box::new(sink))
    }
}
