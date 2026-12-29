//! Bounded asynchronous dimension-table lookups. Cache entries hold the
//! provider's rows, so each probe applies its own residual predicate.

use super::{config, matches_condition, pad_left, FlinkJoinType, JoinCondition, Side};
use crate::{column, key::encode_fields};
use async_trait::async_trait;
use bytes::Bytes;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    sync::Semaphore,
    task::JoinSet,
    time::{sleep, timeout, Instant},
};

#[async_trait]
pub trait AsyncLookupFunction: Send + Sync {
    /// The key is an INSERT containing only the projected fields, in order.
    /// Return an empty vector if the key has no matches.
    async fn async_lookup(&self, lookup_key: &RowData) -> Result<Vec<RowData>>;
}

#[async_trait]
impl<F: AsyncLookupFunction + ?Sized> AsyncLookupFunction for Arc<F> {
    async fn async_lookup(&self, lookup_key: &RowData) -> Result<Vec<RowData>> {
        (**self).async_lookup(lookup_key).await
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AsyncOutputMode {
    Ordered,
    Unordered,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LookupBackoff {
    Fixed(Duration),
    /// The initial delay doubles after each retry.
    Exponential(Duration),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupRetryPolicy {
    /// Includes the first attempt. Network, RPC, I/O and backpressure
    /// failures, including per-attempt timeouts, are retryable.
    pub max_attempts: usize,
    pub backoff: LookupBackoff,
}

impl LookupRetryPolicy {
    pub fn fixed(max_attempts: usize, delay: Duration) -> Self {
        Self {
            max_attempts,
            backoff: LookupBackoff::Fixed(delay),
        }
    }

    pub fn exponential(max_attempts: usize, initial_delay: Duration) -> Self {
        Self {
            max_attempts,
            backoff: LookupBackoff::Exponential(initial_delay),
        }
    }
}

impl Default for LookupRetryPolicy {
    fn default() -> Self {
        Self::fixed(1, Duration::ZERO)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LookupCacheConfig {
    pub max_entries: usize,
    /// Expire after writing, regardless of subsequent hits.
    pub ttl: Option<Duration>,
    pub cache_missing_keys: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupCacheMetrics {
    pub hits: u64,
    pub misses: u64,
    /// Entries removed by expiration or capacity pressure.
    pub evictions: u64,
    pub retries: u64,
    pub timeouts: u64,
}

pub struct AsyncLookupJoinConfig {
    pub join_type: FlinkJoinType,
    pub left_key_indices: Vec<usize>,
    pub right_arity: usize,
    pub output_mode: AsyncOutputMode,
    pub capacity: usize,
    pub timeout: Duration,
    pub retry_policy: LookupRetryPolicy,
    pub cache_config: Option<LookupCacheConfig>,
    pub condition: Option<JoinCondition>,
}

struct Entry {
    rows: Arc<[RowData]>,
    written: u64,
    accessed: u64,
}

// Separate write and access orders let an expired, frequently read key leave
// before a live LRU key. Both indices have at most one entry per cached key.
#[derive(Default)]
struct LookupState {
    metrics: LookupCacheMetrics,
    entries: HashMap<Bytes, Entry>,
    writes: BTreeMap<u64, (Instant, Bytes)>,
    accesses: BTreeMap<u64, Bytes>,
    sequence: u64,
}

impl LookupState {
    fn remove(&mut self, key: &Bytes) {
        if let Some(entry) = self.entries.remove(key) {
            self.writes.remove(&entry.written);
            self.accesses.remove(&entry.accessed);
        }
    }

    fn expire(&mut self, now: Instant, ttl: Option<Duration>) {
        let Some(ttl) = ttl else { return };
        while let Some((_, (written, key))) = self.writes.first_key_value() {
            if now.duration_since(*written) < ttl {
                break;
            }
            self.remove(&key.clone());
            self.metrics.evictions += 1;
        }
    }

    fn get(&mut self, key: &Bytes, ttl: Option<Duration>) -> Option<Arc<[RowData]>> {
        self.expire(Instant::now(), ttl);
        let Some(entry) = self.entries.get_mut(key) else {
            self.metrics.misses += 1;
            return None;
        };
        self.metrics.hits += 1;
        self.sequence += 1;
        self.accesses.remove(&entry.accessed);
        entry.accessed = self.sequence;
        self.accesses.insert(self.sequence, key.clone());
        Some(entry.rows.clone())
    }

    fn put(&mut self, key: Bytes, rows: Arc<[RowData]>, config: LookupCacheConfig) {
        let now = Instant::now();
        self.expire(now, config.ttl);
        // Another in-flight lookup may have populated the same key.
        self.remove(&key);
        if rows.is_empty() && !config.cache_missing_keys {
            return;
        }
        if self.entries.len() == config.max_entries {
            if let Some((_, oldest)) = self.accesses.pop_first() {
                self.remove(&oldest);
                self.metrics.evictions += 1;
            }
        }
        self.sequence += 1;
        let id = self.sequence;
        self.accesses.insert(id, key.clone());
        if config.ttl.is_some() {
            self.writes.insert(id, (now, key.clone()));
        }
        self.entries.insert(
            key,
            Entry {
                rows,
                written: id,
                accessed: id,
            },
        );
    }
}

struct Lookup<F> {
    function: F,
    config: AsyncLookupJoinConfig,
    permits: Semaphore,
    state: Mutex<LookupState>,
}

impl<F: AsyncLookupFunction> Lookup<F> {
    fn state(&self) -> MutexGuard<'_, LookupState> {
        self.state.lock().expect("lookup state lock poisoned")
    }

    async fn fetch(&self, key: &RowData) -> Result<Vec<RowData>> {
        let policy = self.config.retry_policy;
        let mut delay = match policy.backoff {
            LookupBackoff::Fixed(d) | LookupBackoff::Exponential(d) => d,
        };
        let mut attempt = 1;
        loop {
            let result = timeout(self.config.timeout, self.function.async_lookup(key)).await;
            let error = match result {
                Ok(Ok(rows)) => return Ok(rows),
                Ok(Err(error)) => error,
                Err(_) => {
                    self.state().metrics.timeouts += 1;
                    RhError::new(
                        ErrorCode::Network,
                        format!("lookup timed out after {:?}", self.config.timeout),
                    )
                }
            };
            if attempt == policy.max_attempts
                || !matches!(
                    error.code,
                    ErrorCode::Network | ErrorCode::Rpc | ErrorCode::Io | ErrorCode::Backpressure
                )
            {
                return Err(error);
            }
            if !delay.is_zero() {
                sleep(delay).await;
            }
            if matches!(policy.backoff, LookupBackoff::Exponential(_)) {
                delay = delay.saturating_mul(2);
            }
            attempt += 1;
            self.state().metrics.retries += 1;
        }
    }

    async fn lookup(&self, key: RowData) -> Result<Arc<[RowData]>> {
        // The semaphore is shared by all batches and individual calls. Queue
        // time does not consume the timeout of a provider attempt.
        let _permit = self
            .permits
            .acquire()
            .await
            .expect("private semaphore never closed");
        let cache = self
            .config
            .cache_config
            .map(|config| (Bytes::from(encode_fields(&key.fields)), config));
        if let Some((bytes, config)) = &cache {
            if let Some(rows) = self.state().get(bytes, config.ttl) {
                return Ok(rows);
            }
        }
        let rows = self.fetch(&key).await?;
        if rows
            .iter()
            .any(|row| row.arity() != self.config.right_arity)
        {
            return Err(config("lookup row does not match right arity"));
        }
        let rows: Arc<[RowData]> = rows.into();
        if let Some((bytes, config)) = cache {
            self.state().put(bytes, rows.clone(), config);
        }
        Ok(rows)
    }

    async fn join(&self, left: &RowData) -> Result<Vec<RowData>> {
        let fields = self
            .config
            .left_key_indices
            .iter()
            .map(|&i| column(left, i).cloned())
            .collect::<Result<Vec<_>>>()?;
        let mut out = Vec::new();
        if !fields.iter().any(FieldValue::is_null) {
            let rows = self.lookup(RowData::insert(fields)).await?;
            for right in rows.iter() {
                if matches_condition(&self.config.condition, left, right)? {
                    out.push(Side::Left.join(left, right, left.kind));
                }
            }
        }
        if out.is_empty() && self.config.join_type.is_left_outer() {
            out.push(pad_left(left, self.config.right_arity, left.kind));
        }
        Ok(out)
    }
}

/// Runs at most `capacity` simultaneous lookups across all calls. Only the
/// short cache and metrics operations hold a lock, never user code or awaits.
pub struct AsyncLookupJoinRunner<F: AsyncLookupFunction> {
    inner: Arc<Lookup<F>>,
}

impl<F: AsyncLookupFunction> AsyncLookupJoinRunner<F> {
    pub fn new(function: F, options: AsyncLookupJoinConfig) -> Result<Self> {
        if options.join_type.is_right_outer() {
            return Err(config("async lookup join supports only INNER and LEFT"));
        }
        if !(1..=Semaphore::MAX_PERMITS).contains(&options.capacity) {
            return Err(config("invalid async lookup capacity"));
        }
        if options.timeout.is_zero() || options.retry_policy.max_attempts == 0 {
            return Err(config("lookup timeout and max attempts must be positive"));
        }
        if let Some(cache) = options.cache_config {
            if cache.max_entries == 0 || cache.ttl == Some(Duration::ZERO) {
                return Err(config("lookup cache size and TTL must be positive"));
            }
        }
        Ok(Self {
            inner: Arc::new(Lookup {
                function,
                permits: Semaphore::new(options.capacity),
                config: options,
                state: Mutex::default(),
            }),
        })
    }

    /// Cumulative counters for this runner. Retries and timeouts are counted
    /// even if caching is disabled.
    pub fn metrics(&self) -> LookupCacheMetrics {
        self.inner.state().metrics
    }

    pub async fn lookup_one(&self, left_row: &RowData) -> Result<Vec<RowData>> {
        self.inner.join(left_row).await
    }

    /// Keep all results of one probe together, in provider order. Dropping
    /// the batch (including on error) aborts the remaining tasks.
    pub async fn process_batch(&self, rows: Vec<RowData>) -> Result<Vec<RowData>>
    where
        F: 'static,
    {
        let mut tasks = JoinSet::new();
        let mut groups = vec![Vec::new(); rows.len()];
        let mut pending = rows.into_iter().enumerate();
        for completed in 0..groups.len() {
            for (index, row) in pending
                .by_ref()
                .take(self.inner.config.capacity - tasks.len())
            {
                let lookup = self.inner.clone();
                tasks.spawn(async move { lookup.join(&row).await.map(|rows| (index, rows)) });
            }
            let (index, joined) = tasks
                .join_next()
                .await
                .expect("positive capacity and remaining rows")
                .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))??;
            let position = match self.inner.config.output_mode {
                AsyncOutputMode::Ordered => index,
                AsyncOutputMode::Unordered => completed,
            };
            groups[position] = joined;
        }
        Ok(groups.into_iter().flatten().collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FlinkJoinType::*;
    use flink_table_common::{FieldValue::*, RowKind::*};
    use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
    use tokio::sync::Notify;

    fn options(join_type: FlinkJoinType) -> AsyncLookupJoinConfig {
        AsyncLookupJoinConfig {
            join_type,
            left_key_indices: vec![0],
            right_arity: 1,
            output_mode: AsyncOutputMode::Ordered,
            capacity: 2,
            timeout: Duration::from_secs(2),
            retry_policy: LookupRetryPolicy::default(),
            cache_config: None,
            condition: None,
        }
    }

    fn cache() -> LookupCacheConfig {
        LookupCacheConfig {
            max_entries: 2,
            ttl: None,
            cache_missing_keys: true,
        }
    }

    fn row(value: i32) -> RowData {
        RowData::insert(vec![Int(value)])
    }

    fn pair(left: i32, right: i32) -> RowData {
        RowData::insert(vec![Int(left), Int(right)])
    }

    // One result per key field, except key zero which is always missing.
    struct Fields;

    #[async_trait]
    impl AsyncLookupFunction for Fields {
        async fn async_lookup(&self, key: &RowData) -> Result<Vec<RowData>> {
            assert_eq!(key.kind, Insert);
            assert!(!key.fields.iter().any(FieldValue::is_null));
            if key.fields == [Int(0)] {
                return Ok(Vec::new());
            }
            Ok(key
                .fields
                .iter()
                .map(|v| RowData::with_kind(UpdateAfter, vec![v.clone()]))
                .collect())
        }
    }

    #[tokio::test]
    async fn composite_key_cache_precedes_residual_and_preserves_probe_kind() -> Result<()> {
        let mut config = options(Left);
        config.left_key_indices = vec![2, 0];
        config.cache_config = Some(cache());
        config.condition = Some(Box::new(|left, right| {
            assert_eq!((left.kind, right.kind), (Insert, Insert));
            Ok(left.fields[1].as_i64() < right.fields[0].as_i64())
        }));
        let runner = AsyncLookupJoinRunner::new(Fields, config)?;
        let probe = |kind, n| RowData::with_kind(kind, vec![Int(7), Int(n), Int(2)]);
        let joined = |kind, n, v| RowData::with_kind(kind, vec![Int(7), Int(n), Int(2), v]);
        assert_eq!(
            runner.lookup_one(&probe(UpdateBefore, 0)).await?,
            [
                joined(UpdateBefore, 0, Int(2)),
                joined(UpdateBefore, 0, Int(7)),
            ]
        );
        assert_eq!(
            runner.lookup_one(&probe(UpdateAfter, 4)).await?,
            [joined(UpdateAfter, 4, Int(7))]
        );
        assert_eq!(
            runner.lookup_one(&probe(Delete, 8)).await?,
            [joined(Delete, 8, Null)]
        );
        let null = RowData::insert(vec![Null, Int(1), Int(2)]);
        assert_eq!(
            runner.lookup_one(&null).await?,
            [RowData::insert(vec![Null, Int(1), Int(2), Null])]
        );
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 2,
                misses: 1,
                ..Default::default()
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn empty_results_are_cached_only_when_enabled() -> Result<()> {
        for negative in [false, true] {
            let mut config = options(Left);
            config.cache_config = Some(LookupCacheConfig {
                cache_missing_keys: negative,
                ..cache()
            });
            let runner = AsyncLookupJoinRunner::new(Fields, config)?;
            for _ in 0..2 {
                assert_eq!(
                    runner.lookup_one(&row(0)).await?,
                    [RowData::insert(vec![Int(0), Null])]
                );
            }
            assert_eq!(runner.metrics().hits, u64::from(negative));
            assert_eq!(runner.metrics().misses, if negative { 1 } else { 2 });
        }
        let inner = AsyncLookupJoinRunner::new(Fields, options(Inner))?;
        assert!(inner
            .process_batch(vec![row(0), RowData::insert(vec![Null])])
            .await?
            .is_empty());
        assert_eq!(inner.metrics(), LookupCacheMetrics::default());
        Ok(())
    }

    #[tokio::test]
    async fn hits_refresh_recency_and_capacity_evicts_the_least_recent_key() -> Result<()> {
        let mut config = options(Inner);
        config.cache_config = Some(cache());
        let runner = AsyncLookupJoinRunner::new(Fields, config)?;
        for n in [1, 2, 1, 3, 1, 2] {
            assert_eq!(runner.lookup_one(&row(n)).await?, [pair(n, n)]);
        }
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 2,
                misses: 4,
                evictions: 2,
                ..Default::default()
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn expired_entries_miss_and_are_reloaded() -> Result<()> {
        let mut config = options(Inner);
        let ttl = Duration::from_millis(2);
        config.cache_config = Some(LookupCacheConfig {
            ttl: Some(ttl),
            ..cache()
        });
        let runner = AsyncLookupJoinRunner::new(Fields, config)?;
        runner.lookup_one(&row(5)).await?;
        sleep(ttl).await;
        assert_eq!(runner.lookup_one(&row(5)).await?, [pair(5, 5)]);
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 0,
                misses: 2,
                evictions: 1,
                ..Default::default()
            }
        );
        Ok(())
    }

    #[derive(Default)]
    struct Concurrent {
        active: AtomicUsize,
        peak: AtomicUsize,
        release_first: Notify,
    }

    #[async_trait]
    impl AsyncLookupFunction for Concurrent {
        async fn async_lookup(&self, key: &RowData) -> Result<Vec<RowData>> {
            let active = self.active.fetch_add(1, SeqCst) + 1;
            self.peak.fetch_max(active, SeqCst);
            let Int(n) = key.fields[0] else {
                unreachable!()
            };
            match n {
                1 => self.release_first.notified().await,
                3 => self.release_first.notify_one(),
                _ => tokio::task::yield_now().await,
            }
            self.active.fetch_sub(1, SeqCst);
            Ok(vec![row(n), row(-n)])
        }
    }

    #[tokio::test]
    async fn both_output_modes_keep_matches_grouped_by_probe() -> Result<()> {
        use AsyncOutputMode::*;
        for (mode, order) in [(Ordered, [1, 2, 3]), (Unordered, [2, 3, 1])] {
            let function = Arc::new(Concurrent::default());
            let mut config = options(Inner);
            config.output_mode = mode;
            let runner = AsyncLookupJoinRunner::new(function.clone(), config)?;
            assert!(runner.process_batch(Vec::new()).await?.is_empty());
            // Probe 1 waits for 3, which cannot start until 2 completes.
            let rows = runner.process_batch(vec![row(1), row(2), row(3)]).await?;
            let expected: Vec<_> = order
                .into_iter()
                .flat_map(|n| [pair(n, n), pair(n, -n)])
                .collect();
            assert_eq!(rows, expected);
            assert_eq!(function.peak.load(SeqCst), 2);
        }
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_batches_and_individual_calls_share_one_capacity_limit() -> Result<()> {
        let function = Arc::new(Concurrent::default());
        let runner = AsyncLookupJoinRunner::new(function.clone(), options(Inner))?;
        let input = row(10);
        let (a, b, c) = tokio::try_join!(
            runner.process_batch((4..7).map(row).collect()),
            runner.process_batch((7..10).map(row).collect()),
            runner.lookup_one(&input),
        )?;
        assert_eq!((a.len(), b.len(), c.len()), (6, 6, 2));
        assert_eq!(function.peak.load(SeqCst), 2);
        assert_eq!(function.active.load(SeqCst), 0);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_fills_for_the_same_key_use_one_cache_slot() -> Result<()> {
        let mut config = options(Inner);
        config.cache_config = Some(LookupCacheConfig {
            ttl: Some(Duration::from_secs(60)),
            ..cache()
        });
        let runner = AsyncLookupJoinRunner::new(Concurrent::default(), config)?;
        let input = row(4);
        // Both requests miss and yield inside the provider before either writes.
        let (first, second) =
            tokio::try_join!(runner.lookup_one(&input), runner.lookup_one(&input))?;
        assert_eq!(first, second);
        for n in [5, 4, 6, 4] {
            assert_eq!(runner.lookup_one(&row(n)).await?, [pair(n, n), pair(n, -n)]);
        }
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 2,
                misses: 4,
                evictions: 1,
                ..Default::default()
            }
        );
        Ok(())
    }

    #[derive(Default)]
    struct Flaky(AtomicUsize);

    #[async_trait]
    impl AsyncLookupFunction for Flaky {
        async fn async_lookup(&self, key: &RowData) -> Result<Vec<RowData>> {
            let attempt = self.0.fetch_add(1, SeqCst);
            match (&key.fields[0], attempt) {
                (Int(0), _) => Err(config("permanent failure")),
                (Int(1), 0) => Err(RhError::new(ErrorCode::Backpressure, "try later")),
                (Int(1), 1) | (Int(2), _) => std::future::pending().await,
                _ => Ok(vec![key.clone()]),
            }
        }
    }

    #[tokio::test]
    async fn transient_error_and_timeout_retry_then_cache_success() -> Result<()> {
        let mut config = options(Inner);
        config.cache_config = Some(cache());
        config.timeout = Duration::from_millis(3);
        config.retry_policy = LookupRetryPolicy::exponential(3, Duration::from_millis(1));
        let runner = AsyncLookupJoinRunner::new(Flaky::default(), config)?;
        let start = Instant::now();
        assert_eq!(runner.lookup_one(&row(1)).await?, [pair(1, 1)]);
        assert!(start.elapsed() >= Duration::from_millis(6));
        assert_eq!(runner.lookup_one(&row(1)).await?, [pair(1, 1)]);
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 1,
                misses: 1,
                evictions: 0,
                retries: 2,
                timeouts: 1,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn exhausted_timeouts_and_permanent_errors_are_never_padded_or_cached() -> Result<()> {
        let mut config = options(Left);
        config.timeout = Duration::from_millis(2);
        config.retry_policy = LookupRetryPolicy::fixed(2, Duration::from_millis(1));
        config.cache_config = Some(cache());
        let function = Arc::new(Flaky::default());
        let runner = AsyncLookupJoinRunner::new(function.clone(), config)?;
        let error = runner.process_batch(vec![row(2)]).await.unwrap_err();
        assert_eq!(error.code, ErrorCode::Network);
        for _ in 0..2 {
            assert_eq!(
                runner.lookup_one(&row(0)).await.unwrap_err().code,
                ErrorCode::Config
            );
        }
        assert_eq!(function.0.load(SeqCst), 4);
        assert_eq!(
            runner.metrics(),
            LookupCacheMetrics {
                hits: 0,
                misses: 3,
                evictions: 0,
                retries: 1,
                timeouts: 2,
            }
        );
        Ok(())
    }

    #[tokio::test]
    async fn invalid_plans_and_row_arities_fail_before_caching() -> Result<()> {
        for bad in [
            options(Right),
            options(Full),
            AsyncLookupJoinConfig {
                capacity: 0,
                ..options(Inner)
            },
            AsyncLookupJoinConfig {
                capacity: usize::MAX,
                ..options(Inner)
            },
            AsyncLookupJoinConfig {
                timeout: Duration::ZERO,
                ..options(Inner)
            },
            AsyncLookupJoinConfig {
                retry_policy: LookupRetryPolicy::fixed(0, Duration::ZERO),
                ..options(Inner)
            },
            AsyncLookupJoinConfig {
                cache_config: Some(LookupCacheConfig {
                    max_entries: 0,
                    ..cache()
                }),
                ..options(Inner)
            },
            AsyncLookupJoinConfig {
                cache_config: Some(LookupCacheConfig {
                    ttl: Some(Duration::ZERO),
                    ..cache()
                }),
                ..options(Inner)
            },
        ] {
            assert_eq!(
                AsyncLookupJoinRunner::new(Fields, bad).err().unwrap().code,
                ErrorCode::Config
            );
        }
        let mut config = options(Left);
        config.cache_config = Some(cache());
        config.right_arity = 2;
        let runner = AsyncLookupJoinRunner::new(Fields, config)?;
        assert!(runner.lookup_one(&RowData::insert(vec![])).await.is_err());
        for _ in 0..2 {
            assert_eq!(
                runner.lookup_one(&row(1)).await.unwrap_err().code,
                ErrorCode::Config
            );
        }
        assert_eq!(runner.metrics().misses, 2);
        Ok(())
    }
}
