use super::{
    cache::key_bytes, LookupCacheMetrics, LookupOptions, LookupRetryStrategy, LruLookupCache,
    TcpLookup,
};
use crate::common::invalid;
use async_trait::async_trait;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    future::{poll_fn, Future},
    sync::Arc,
    task::Poll,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore},
    time::{sleep, timeout},
};

#[async_trait]
pub trait AsyncLookupFunction: Send + Sync {
    /// Returns an empty vector when there is no match.
    async fn async_lookup(&self, key: &[FieldValue]) -> Result<Vec<RowData>>;

    /// One result per input key, in input order, including misses and duplicates.
    async fn async_lookup_batch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        concurrent_lookups(self, keys, LookupOptions::default().max_concurrent_requests).await
    }

    fn cache_metrics(&self) -> LookupCacheMetrics {
        LookupCacheMetrics::default()
    }
}

#[async_trait]
impl<F: AsyncLookupFunction + ?Sized> AsyncLookupFunction for Arc<F> {
    async fn async_lookup(&self, key: &[FieldValue]) -> Result<Vec<RowData>> {
        (**self).async_lookup(key).await
    }

    async fn async_lookup_batch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        (**self).async_lookup_batch(keys).await
    }

    fn cache_metrics(&self) -> LookupCacheMetrics {
        (**self).cache_metrics()
    }
}

// Poll borrowed futures in a bounded window. Dropping the batch cancels every
// outstanding lookup, including those waiting for a semaphore permit.
async fn concurrent_lookups<F: AsyncLookupFunction + ?Sized>(
    function: &F,
    keys: &[Vec<FieldValue>],
    limit: usize,
) -> Result<Vec<Vec<RowData>>> {
    let mut results = vec![Vec::new(); keys.len()];
    let mut pending = Vec::new();
    let mut next = 0;
    while next < keys.len() || !pending.is_empty() {
        while pending.len() < limit && next < keys.len() {
            pending.push((next, function.async_lookup(&keys[next])));
            next += 1;
        }
        let (index, result) = poll_fn(|cx| {
            for (i, (_, future)) in pending.iter_mut().enumerate() {
                if let Poll::Ready(result) = future.as_mut().poll(cx) {
                    return Poll::Ready((i, result));
                }
            }
            Poll::Pending
        })
        .await;
        let (position, _) = pending.swap_remove(index);
        results[position] = result?;
    }
    Ok(results)
}

/// Adds per-function concurrency control, per-attempt timeouts, retries and
/// optional caching. Each active backend request holds one permit.
pub struct CachedAsyncLookupFunction<F> {
    inner: F,
    cache: Option<LruLookupCache>,
    retry: LookupRetryStrategy,
    permits: Arc<Semaphore>,
    limit: usize,
}

impl<F> CachedAsyncLookupFunction<F> {
    pub fn new(inner: F, options: LookupOptions) -> Result<Self> {
        options.validate_requests()?;
        if !options.async_enabled {
            return Err(invalid("lookup.async is disabled"));
        }
        Ok(Self {
            inner,
            cache: options.cache.map(LruLookupCache::new).transpose()?,
            retry: options.retry,
            permits: Arc::new(Semaphore::new(options.max_concurrent_requests)),
            limit: options.max_concurrent_requests,
        })
    }

    pub fn cache_metrics(&self) -> LookupCacheMetrics {
        self.cache
            .as_ref()
            .map_or_else(LookupCacheMetrics::default, LruLookupCache::metrics)
    }

    async fn request<T, Fut: Future<Output = Result<T>>>(
        &self,
        mut send: impl FnMut(OwnedSemaphorePermit) -> Fut,
    ) -> Result<T> {
        let mut retries = self.retry.max_retries;
        loop {
            let result = {
                let permit = self
                    .permits
                    .clone()
                    .acquire_owned()
                    .await
                    .expect("private semaphore never closed");
                timeout(self.retry.timeout, send(permit))
                    .await
                    .unwrap_or_else(|_| {
                        Err(RhError::new(
                            ErrorCode::Network,
                            format!("lookup timed out after {:?}", self.retry.timeout),
                        ))
                    })
            };
            if result.is_ok() || retries == 0 {
                return result;
            }
            retries -= 1;
            sleep(self.retry.retry_delay).await;
        }
    }
}

#[async_trait]
impl<F: AsyncLookupFunction> AsyncLookupFunction for CachedAsyncLookupFunction<F> {
    async fn async_lookup(&self, key: &[FieldValue]) -> Result<Vec<RowData>> {
        if let Some(rows) = self.cache.as_ref().and_then(|cache| cache.get(key)) {
            return Ok(rows);
        }
        let rows = self
            .request(|permit| async move {
                let _permit = permit;
                self.inner.async_lookup(key).await
            })
            .await?;
        if let Some(cache) = &self.cache {
            cache.put(key, rows.clone());
        }
        Ok(rows)
    }

    async fn async_lookup_batch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
        concurrent_lookups(self, keys, self.limit).await
    }

    fn cache_metrics(&self) -> LookupCacheMetrics {
        self.cache_metrics()
    }
}

/// Local stores perform synchronous reads on Tokio's blocking pool.
pub(crate) trait LocalLookup: Send + Sync {
    fn key_arity(&self) -> usize;

    fn fetch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>>;
}

/// A native multi-get consumes one permit for the entire request.
pub(crate) enum BatchLookup {
    Local(Arc<dyn LocalLookup>),
    Tcp(TcpLookup),
}

impl BatchLookup {
    fn key_arity(&self) -> usize {
        match self {
            Self::Local(table) => table.key_arity(),
            Self::Tcp(client) => client.key_indices.len(),
        }
    }

    async fn fetch(
        &self,
        keys: &[Vec<FieldValue>],
        permit: OwnedSemaphorePermit,
    ) -> Result<Vec<Vec<RowData>>> {
        let rows = match self {
            Self::Local(table) => {
                let table = table.clone();
                let keys = keys.to_vec();
                // A running blocking task survives cancellation of its JoinHandle.
                // Keep it counted until the actual database read has finished.
                tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    table.fetch(&keys)
                })
                .await
                .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))??
            }
            Self::Tcp(client) => client.fetch(keys).await?,
        };
        if rows.len() != keys.len() {
            return Err(RhError::new(
                ErrorCode::Serialization,
                "wrong lookup batch result count",
            ));
        }
        Ok(rows)
    }
}

impl CachedAsyncLookupFunction<BatchLookup> {
    pub(crate) async fn lookup_one(&self, key: &[FieldValue]) -> Result<Vec<RowData>> {
        let mut results = self.lookup_many(&[key]).await?;
        Ok(results.remove(0))
    }

    pub(crate) async fn lookup_many(
        &self,
        keys: &[impl AsRef<[FieldValue]> + Sync],
    ) -> Result<Vec<Vec<RowData>>> {
        let arity = self.inner.key_arity();
        if keys
            .iter()
            .map(AsRef::as_ref)
            .any(|key| key.len() != arity || key.iter().any(FieldValue::is_null))
        {
            return Err(invalid(format!(
                "expected {arity} non-null lookup key fields"
            )));
        }
        let mut results = vec![Vec::new(); keys.len()];
        let mut missing = Vec::new();
        let mut unique = HashMap::new();
        let mut positions = Vec::new();
        let mut duplicates = Vec::new();
        for (position, key) in keys.iter().map(AsRef::as_ref).enumerate() {
            if let Some(rows) = self.cache.as_ref().and_then(|cache| cache.get(key)) {
                results[position] = rows;
                continue;
            }
            if keys.len() > 1 {
                if let Some(bytes) = key_bytes(key) {
                    let first = *unique.entry(bytes).or_insert(position);
                    if first != position {
                        duplicates.push((position, first));
                        continue;
                    }
                }
            }
            missing.push(key.to_vec());
            positions.push(position);
        }
        if !missing.is_empty() {
            let rows = self
                .request(|permit| self.inner.fetch(&missing, permit))
                .await?;
            for ((key, position), group) in missing.iter().zip(positions).zip(rows) {
                if let Some(cache) = &self.cache {
                    cache.put(key, group.clone());
                }
                results[position] = group;
            }
            for (position, first) in duplicates {
                results[position] = results[first].clone();
            }
        }
        Ok(results)
    }
}
