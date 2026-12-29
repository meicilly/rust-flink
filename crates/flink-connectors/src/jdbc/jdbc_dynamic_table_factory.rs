use super::{JdbcConnectionPool, JdbcSink, JdbcSource};
use crate::common::*;
use crate::LookupOptions;
use flink_table_common::*;
use rh_common_error::Result;
use std::{collections::BTreeMap, sync::Mutex};
#[derive(Default)]
pub struct JdbcDynamicTableFactory {
    pools: Mutex<BTreeMap<String, JdbcConnectionPool>>,
}
factory!(
    JdbcDynamicTableFactory,
    "jdbc",
    ["url", "table-name"],
    [
        "username",
        "password",
        "driver",
        "sink.buffer-flush.max-rows",
        "sink.max-retries",
        "pool.max-size",
        "scan.limit",
        "scan.partition.index",
        "scan.partition.num"
    ],
    LookupOptions::config_options()
);
impl JdbcDynamicTableFactory {
    fn pool(&self, c: &DynamicTableFactoryContext) -> Result<(JdbcConnectionPool, LookupOptions)> {
        FactoryUtil::validate_factory_options(self, c.options())?;
        let options = LookupOptions::from_options(c.options())?;
        let max = number(c, "pool.max-size", 8)?;
        let mut pools = self.pools.lock().unwrap();
        let pool = pools
            .entry(required(c, "url")?.into())
            .or_insert(JdbcConnectionPool::new(max)?)
            .clone();
        Ok((pool, options))
    }

    /// Return the concrete source so callers can also use `LookupTableSource`.
    pub fn create_lookup_table_source(&self, c: &DynamicTableFactoryContext) -> Result<JdbcSource> {
        let (pool, options) = self.pool(c)?;
        let mut source = JdbcSource::new(pool, required(c, "table-name")?)
            .with_lookup_options(options)
            .with_limit(number(c, "scan.limit", usize::MAX)?)
            .with_partition(
                number(c, "scan.partition.index", 0)?,
                number(c, "scan.partition.num", 1)?,
            )?;
        source.schema_width = Some(c.schema().columns.len());
        Ok(source)
    }
}
impl DynamicTableSourceFactory for JdbcDynamicTableFactory {
    fn create_dynamic_table_source(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        Ok(Box::new(self.create_lookup_table_source(c)?))
    }
}
impl DynamicTableSinkFactory for JdbcDynamicTableFactory {
    fn create_dynamic_table_sink(
        &self,
        c: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let mut sink = JdbcSink::new(
            self.pool(c)?.0,
            required(c, "table-name")?,
            keys(c.schema())?,
            batch_size(c)?,
        );
        sink.retries = number(c, "sink.max-retries", 3)?;
        Ok(Box::new(sink))
    }
}
