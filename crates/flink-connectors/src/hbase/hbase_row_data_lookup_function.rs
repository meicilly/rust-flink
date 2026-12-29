use super::{cell, row_key_index, HBaseStore, HBaseTableSource};
use crate::{
    common::invalid,
    lookup::{BatchLookup, LocalLookup, TcpLookup, TcpTarget},
    AsyncLookupFunction, CachedAsyncLookupFunction, LookupCacheMetrics, LookupContext,
    LookupOptions,
};
use async_trait::async_trait;
use flink_table_common::{FieldValue, RowData, Schema};
use rh_common_error::Result;
use std::sync::Arc;

impl LocalLookup for HBaseTableSource {
    fn key_arity(&self) -> usize {
        1
    }

    fn fetch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        self.lookup_batch(keys)
    }
}

fn projection(schema: &Schema, context: &LookupContext) -> Result<Vec<usize>> {
    context.validate(Some(schema.columns.len()))?;
    if context.key_indices != [row_key_index(schema)?] {
        return Err(invalid("HBase lookup requires the schema row key"));
    }
    Ok(context
        .projected_fields
        .clone()
        .unwrap_or_else(|| (0..schema.columns.len()).collect()))
}

/// Point lookups and multi-get by the HBase row key.
pub struct HBaseRowDataLookupFunction {
    inner: CachedAsyncLookupFunction<BatchLookup>,
}

impl HBaseRowDataLookupFunction {
    pub fn new(
        store: HBaseStore,
        schema: Schema,
        context: LookupContext,
        options: LookupOptions,
    ) -> Result<Self> {
        let fields = projection(&schema, &context)?;
        let source = HBaseTableSource::new(store, schema)?.with_projection(fields)?;
        let backend = BatchLookup::Local(Arc::new(source));
        Ok(Self {
            inner: CachedAsyncLookupFunction::new(backend, options)?,
        })
    }

    /// Uses the same newline-delimited JSON protocol as
    /// [JDBC](crate::JdbcRowDataLookupFunction::new_tcp), with `connector` set to
    /// "hbase". The extra `columns` array contains a `[family, qualifier]` pair
    /// for each projected cell and null for the row key, in projection order.
    pub fn new_tcp(
        address: impl ToString,
        table: impl Into<String>,
        schema: Schema,
        mut context: LookupContext,
        options: LookupOptions,
    ) -> Result<Self> {
        let fields = projection(&schema, &context)?;
        let columns = fields
            .iter()
            .map(|&i| {
                if i == context.key_indices[0] {
                    None
                } else {
                    let (family, qualifier) = cell(&schema.columns[i].name);
                    Some((family.to_owned(), qualifier.to_owned()))
                }
            })
            .collect();
        context.projected_fields = Some(fields);
        let client = TcpLookup::new(address, table, TcpTarget::HBase { columns }, context)?;
        Ok(Self {
            inner: CachedAsyncLookupFunction::new(BatchLookup::Tcp(client), options)?,
        })
    }
}

#[async_trait]
impl AsyncLookupFunction for HBaseRowDataLookupFunction {
    async fn async_lookup(&self, key: &[FieldValue]) -> Result<Vec<RowData>> {
        self.inner.lookup_one(key).await
    }

    async fn async_lookup_batch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        self.inner.lookup_many(keys).await
    }

    fn cache_metrics(&self) -> LookupCacheMetrics {
        self.inner.cache_metrics()
    }
}
