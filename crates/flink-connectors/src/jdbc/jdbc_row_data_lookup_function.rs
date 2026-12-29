use super::JdbcConnectionPool;
use crate::{
    common::{invalid, project},
    lookup::{BatchLookup, LocalLookup, TcpLookup, TcpTarget},
    AsyncLookupFunction, CachedAsyncLookupFunction, LookupCacheMetrics, LookupContext,
    LookupOptions,
};
use async_trait::async_trait;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::Result;
use std::{
    collections::HashMap,
    hash::{DefaultHasher, Hash, Hasher},
    sync::Arc,
};

struct LocalTable {
    pool: JdbcConnectionPool,
    table: String,
    context: LookupContext,
}

// FieldValue has floating-point variants and only implements PartialEq.
// Hash into candidate buckets, then verify equality on the original fields.
fn key_hash<'a>(fields: impl Iterator<Item = &'a FieldValue>) -> u64 {
    let mut hash = DefaultHasher::new();
    for field in fields {
        std::mem::discriminant(field).hash(&mut hash);
        match field {
            FieldValue::VarChar(s) => s.hash(&mut hash),
            FieldValue::VarBinary(b) => b.hash(&mut hash),
            FieldValue::Boolean(b) => b.hash(&mut hash),
            // Positive and negative zero compare equal.
            FieldValue::Float(n) if *n != 0.0 => n.to_bits().hash(&mut hash),
            FieldValue::Double(n) if *n != 0.0 => n.to_bits().hash(&mut hash),
            _ => field.as_i64().hash(&mut hash),
        }
    }
    hash.finish()
}

impl LocalLookup for LocalTable {
    fn key_arity(&self) -> usize {
        self.context.key_indices.len()
    }

    fn fetch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        // Index the requested keys before taking the table lock. Single-key
        // calls use a direct comparison without allocating an index.
        let mut buckets = HashMap::<_, Vec<usize>>::new();
        if keys.len() > 1 {
            for (i, key) in keys.iter().enumerate() {
                buckets.entry(key_hash(key.iter())).or_default().push(i);
            }
        }

        // Use one snapshot for the entire batch. Borrow the in-memory table
        // directly so only matching rows are cloned.
        let connection = self.pool.acquire()?;
        let tables;
        let snapshot;
        let rows = if connection.postgres.is_some() {
            snapshot = connection.try_query(&self.table)?;
            snapshot.as_slice()
        } else {
            tables = connection.pool.0.tables.lock().unwrap();
            tables.get(&self.table).map_or(&[][..], Vec::as_slice)
        };
        let mut results = vec![Vec::new(); keys.len()];
        let indices = &self.context.key_indices;
        for row in rows {
            if indices.iter().any(|&i| i >= row.arity()) {
                return Err(invalid("invalid JDBC lookup key index"));
            }
            let candidates = if keys.len() == 1 {
                &[0][..]
            } else {
                let hash = key_hash(indices.iter().map(|&i| &row.fields[i]));
                let Some(bucket) = buckets.get(&hash) else {
                    continue;
                };
                bucket.as_slice()
            };
            for &position in candidates {
                if indices
                    .iter()
                    .zip(&keys[position])
                    .all(|(&i, value)| &row.fields[i] == value)
                {
                    results[position].push(match &self.context.projected_fields {
                        Some(fields) => project(row, fields)?,
                        None => row.clone(),
                    });
                }
            }
        }
        Ok(results)
    }
}

/// JDBC lookup by one or more fields. A non-unique lookup may return many rows.
pub struct JdbcRowDataLookupFunction {
    inner: CachedAsyncLookupFunction<BatchLookup>,
}

impl JdbcRowDataLookupFunction {
    pub fn new(
        pool: JdbcConnectionPool,
        table: impl Into<String>,
        context: LookupContext,
        options: LookupOptions,
    ) -> Result<Self> {
        context.validate(None)?;
        let backend = BatchLookup::Local(Arc::new(LocalTable {
            pool,
            table: table.into(),
            context,
        }));
        Ok(Self {
            inner: CachedAsyncLookupFunction::new(backend, options)?,
        })
    }

    /// Connect to a lookup service at `host:port`. Each connection exchanges
    /// two newline-terminated JSON objects. The request contains `connector`
    /// ("jdbc"), `table`, `key_indices`, `projected_fields` (null means all),
    /// and `keys` (arrays of serialized FieldValue). Reply with `{"rows":[...]}`
    /// containing one array of projected RowData per key, or `{"error":"..."}`.
    pub fn new_tcp(
        address: impl ToString,
        table: impl Into<String>,
        context: LookupContext,
        options: LookupOptions,
    ) -> Result<Self> {
        context.validate(None)?;
        let backend = BatchLookup::Tcp(TcpLookup::new(address, table, TcpTarget::Jdbc, context)?);
        Ok(Self {
            inner: CachedAsyncLookupFunction::new(backend, options)?,
        })
    }
}

#[async_trait]
impl AsyncLookupFunction for JdbcRowDataLookupFunction {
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
