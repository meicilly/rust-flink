use super::*;
use crate::{
    HBaseDynamicTableFactory, HBaseRowDataLookupFunction, HBaseStore, HBaseTableSink,
    HBaseTableSource, JdbcConnectionPool, JdbcDynamicTableFactory, JdbcRowDataLookupFunction,
    JdbcSource,
};
use async_trait::async_trait;
use flink_table_common::{
    CatalogTable, Column, DynamicTableFactoryContext, DynamicTableSink, DynamicTableSinkFactory,
    DynamicTableSourceFactory, FieldValue, LogicalType, ObjectIdentifier, RowData, Schema,
};
use rh_common_error::{ErrorCode, Result};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::{advance, sleep};

fn key(id: i32) -> Vec<FieldValue> {
    vec![FieldValue::Int(id)]
}

fn value(id: i32) -> Vec<RowData> {
    vec![RowData::insert(key(id))]
}

#[derive(Default)]
struct Echo {
    active: AtomicUsize,
    peak: AtomicUsize,
    calls: AtomicUsize,
}

#[async_trait]
impl AsyncLookupFunction for Echo {
    async fn async_lookup(&self, fields: &[FieldValue]) -> Result<Vec<RowData>> {
        self.calls.fetch_add(1, Ordering::Relaxed);
        let active = self.active.fetch_add(1, Ordering::Relaxed) + 1;
        self.peak.fetch_max(active, Ordering::Relaxed);
        // The first request finishes last within each group.
        let id = fields[0].as_i64().unwrap() as u64;
        sleep(Duration::from_millis(5 - id % 5)).await;
        self.active.fetch_sub(1, Ordering::Relaxed);
        Ok(vec![RowData::insert(fields.to_vec())])
    }
}

#[tokio::test(start_paused = true)]
async fn default_batch_and_decorator_bound_concurrency_and_preserve_order() -> Result<()> {
    let keys: Vec<_> = (0..80).map(key).collect();
    let expected: Vec<_> = (0..80).map(value).collect();
    let echo = Arc::new(Echo::default());
    assert_eq!(echo.async_lookup_batch(&keys).await?, expected);
    assert_eq!(
        echo.peak.load(Ordering::Relaxed),
        LookupOptions::default().max_concurrent_requests
    );

    let echo = Arc::new(Echo::default());
    let function = CachedAsyncLookupFunction::new(
        echo.clone(),
        LookupOptions {
            max_concurrent_requests: 3,
            cache: Some(LookupCacheConfig::default()),
            ..Default::default()
        },
    )?;
    let (first, second) = tokio::join!(
        function.async_lookup_batch(&keys[..40]),
        function.async_lookup_batch(&keys[40..])
    );
    assert_eq!(first?, expected[..40]);
    assert_eq!(second?, expected[40..]);
    assert_eq!(echo.peak.load(Ordering::Relaxed), 3);
    assert_eq!(function.async_lookup_batch(&keys).await?, expected);
    assert_eq!(function.cache_metrics().hits, 80);
    assert_eq!(echo.calls.load(Ordering::Relaxed), 80);
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn lru_promotes_on_hit_without_extending_ttl() -> Result<()> {
    let cache = LruLookupCache::new(LookupCacheConfig {
        max_rows: 2,
        ttl: Duration::from_millis(100),
        cache_missing_keys: true,
    })?;
    cache.put(&key(1), value(1));
    cache.put(&key(2), Vec::new());
    advance(Duration::from_millis(70)).await;
    assert_eq!(cache.get(&key(1)), Some(value(1)));
    cache.put(&key(3), value(3));
    assert_eq!(cache.get(&key(2)), None);
    advance(Duration::from_millis(30)).await;
    assert_eq!(cache.get(&key(1)), None);
    assert_eq!(cache.get(&key(3)), Some(value(3)));
    assert_eq!(
        cache.metrics(),
        LookupCacheMetrics {
            hits: 2,
            misses: 2,
            evictions: 1,
            expirations: 1,
            size: 1,
        }
    );
    cache.put(&key(3), Vec::new());
    assert_eq!(cache.get(&key(3)), Some(Vec::new()));
    advance(Duration::from_millis(100)).await;
    assert_eq!(cache.metrics().size, 0);
    assert_eq!(cache.metrics().expirations, 2);
    Ok(())
}

fn schema() -> Schema {
    Schema::new(vec![
        Column::new("info:label", LogicalType::VarChar),
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("meta.tenant", LogicalType::Int),
    ])
    .with_primary_key(vec!["id".into()])
}

fn dimension(id: i32, tenant: i32) -> RowData {
    RowData::insert(vec![
        FieldValue::VarChar(format!("row-{id}")),
        FieldValue::Int(id),
        FieldValue::Int(tenant),
    ])
}

fn composite(id: i32, tenant: i32) -> Vec<FieldValue> {
    vec![FieldValue::Int(tenant), FieldValue::Int(id)]
}

fn projected(id: i32, tenant: i32) -> Vec<RowData> {
    vec![RowData::insert(vec![
        FieldValue::Int(tenant),
        FieldValue::VarChar(format!("row-{id}")),
    ])]
}

fn lookup_context(indices: Vec<usize>) -> LookupContext {
    LookupContext {
        key_indices: indices,
        projected_fields: Some(vec![2, 0]),
    }
}

#[tokio::test]
async fn jdbc_composite_keys_non_unique_results_and_source_projection() -> Result<()> {
    let pool = JdbcConnectionPool::new(1)?;
    let mut writer = pool.acquire()?;
    for (id, tenant) in [(1, 7), (1, 8), (2, 7)] {
        writer.write("dim", &dimension(id, tenant), &[2, 1])?;
    }
    drop(writer);
    let source = JdbcSource::new(pool.clone(), "dim").with_projection(vec![1]);
    let lookup = source.create_async_lookup_function(&lookup_context(vec![2, 1]))?;
    assert_eq!(
        lookup.async_lookup(&composite(1, 8)).await?,
        projected(1, 8)
    );
    let keys = [
        composite(2, 7),
        composite(1, 9),
        composite(1, 7),
        composite(2, 7),
    ];
    assert_eq!(
        lookup.async_lookup_batch(&keys).await?,
        [projected(2, 7), vec![], projected(1, 7), projected(2, 7)]
    );
    let by_tenant = source.create_async_lookup_function(&LookupContext {
        key_indices: vec![2],
        projected_fields: None,
    })?;
    assert_eq!(
        by_tenant.async_lookup(&key(7)).await?,
        [RowData::insert(key(1)), RowData::insert(key(2))]
    );
    assert_eq!(pool.active_connections(), 0);
    assert!(lookup.async_lookup(&key(7)).await.is_err());
    assert!(source
        .create_async_lookup_function(&lookup_context(vec![1, 1]))
        .is_err());
    Ok(())
}

#[tokio::test]
async fn jdbc_indexed_batch_matches_typed_field_equality() -> Result<()> {
    let pool = JdbcConnectionPool::new(1)?;
    let mut connection = pool.acquire()?;
    let fields = [
        FieldValue::Double(-0.0),
        FieldValue::Float(0.0),
        FieldValue::Int(0),
        FieldValue::BigInt(0),
        FieldValue::VarBinary(vec![0, 1]),
        FieldValue::VarChar("0".to_owned()),
    ];
    for (index, field) in fields.into_iter().enumerate() {
        let row = RowData::insert(vec![field, FieldValue::Int(index as i32)]);
        connection.write("dim", &row, &[])?;
    }
    drop(connection);
    let lookup = JdbcSource::new(pool, "dim").create_async_lookup_function(&LookupContext {
        key_indices: vec![0],
        projected_fields: Some(vec![1]),
    })?;
    let keys = [
        vec![FieldValue::Float(-0.0)],
        vec![FieldValue::Double(0.0)],
        vec![FieldValue::BigInt(0)],
        key(0),
        vec![FieldValue::VarChar("0".to_owned())],
        vec![FieldValue::VarBinary(vec![0, 1])],
        vec![FieldValue::Double(-0.0)],
    ];
    assert_eq!(
        lookup.async_lookup_batch(&keys).await?,
        [1, 0, 3, 2, 5, 4, 0].map(value)
    );
    Ok(())
}

#[tokio::test]
async fn hbase_row_key_and_family_qualifier_projection() -> Result<()> {
    let store = HBaseStore::new();
    let sink = HBaseTableSink::new(store.clone(), schema())?;
    sink.write_rows(&[dimension(1, 7), dimension(2, 8)])?;
    let source = HBaseTableSource::new(store, schema())?.with_projection(vec![1])?;
    let lookup = source.create_async_lookup_function(&lookup_context(vec![1]))?;
    assert_eq!(lookup.async_lookup(&key(2)).await?, projected(2, 8));
    assert_eq!(
        lookup
            .async_lookup_batch(&[key(2), key(3), key(1), key(2)])
            .await?,
        [projected(2, 8), vec![], projected(1, 7), projected(2, 8)]
    );
    let row_key_only = source.create_async_lookup_function(&LookupContext {
        key_indices: vec![1],
        projected_fields: None,
    })?;
    assert_eq!(row_key_only.async_lookup(&key(1)).await?, value(1));
    assert!(lookup.async_lookup(&[FieldValue::Null]).await.is_err());
    assert!(source
        .create_async_lookup_function(&lookup_context(vec![0]))
        .is_err());
    assert!(source
        .create_async_lookup_function(&lookup_context(vec![1, 2]))
        .is_err());
    assert!(source
        .create_async_lookup_function(&LookupContext {
            key_indices: vec![1],
            projected_fields: Some(vec![3]),
        })
        .is_err());
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn jdbc_cache_refreshes_hits_and_optional_negative_entries_after_ttl() -> Result<()> {
    for cache_missing_keys in [false, true] {
        let pool = JdbcConnectionPool::new(1)?;
        pool.acquire()?.write("dim", &dimension(1, 7), &[1])?;
        let lookup = JdbcRowDataLookupFunction::new(
            pool.clone(),
            "dim",
            lookup_context(vec![1]),
            LookupOptions {
                cache: Some(LookupCacheConfig {
                    ttl: Duration::from_secs(1),
                    cache_missing_keys,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )?;
        let keys = [key(1), key(2)];
        assert_eq!(
            lookup.async_lookup_batch(&keys).await?,
            [projected(1, 7), vec![]]
        );
        pool.acquire()?.write("dim", &dimension(1, 9), &[1])?;
        pool.acquire()?.write("dim", &dimension(2, 8), &[1])?;
        let second = if cache_missing_keys {
            vec![]
        } else {
            projected(2, 8)
        };
        assert_eq!(
            lookup.async_lookup_batch(&keys).await?,
            [projected(1, 7), second]
        );
        assert_eq!(
            lookup.cache_metrics().hits,
            if cache_missing_keys { 2 } else { 1 }
        );
        advance(Duration::from_secs(1)).await;
        assert_eq!(
            lookup.async_lookup_batch(&keys).await?,
            [projected(1, 9), projected(2, 8)]
        );
        assert_eq!(lookup.cache_metrics().expirations, 2);
    }
    Ok(())
}

mod loopback {
    use super::*;
    use serde_json::{json, Value};
    use std::net::SocketAddr;
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        task::{JoinHandle, JoinSet},
    };

    #[derive(Clone, Copy)]
    enum Connector {
        Jdbc,
        HBase,
    }

    impl Connector {
        fn key(self, id: i32) -> Vec<FieldValue> {
            match self {
                Self::Jdbc => composite(id, 7),
                Self::HBase => key(id),
            }
        }

        fn lookup(
            self,
            addr: SocketAddr,
            options: LookupOptions,
        ) -> Result<Arc<dyn AsyncLookupFunction>> {
            match self {
                Self::Jdbc => Ok(Arc::new(JdbcRowDataLookupFunction::new_tcp(
                    addr,
                    "dim",
                    lookup_context(vec![2, 1]),
                    options,
                )?)),
                Self::HBase => Ok(Arc::new(HBaseRowDataLookupFunction::new_tcp(
                    addr,
                    "dim",
                    schema(),
                    lookup_context(vec![1]),
                    options,
                )?)),
            }
        }

        fn check_request(self, request: &Value) {
            assert_eq!(request["table"], "dim");
            assert_eq!(request["projected_fields"], json!([2, 0]));
            match self {
                Self::Jdbc => {
                    assert_eq!(request["connector"], "jdbc");
                    assert_eq!(request["key_indices"], json!([2, 1]));
                }
                Self::HBase => {
                    assert_eq!(request["connector"], "hbase");
                    assert_eq!(request["key_indices"], json!([1]));
                    assert_eq!(
                        request["columns"],
                        json!([["meta", "tenant"], ["info", "label"]])
                    );
                }
            }
        }
    }

    #[derive(Default)]
    struct Counters {
        calls: AtomicUsize,
        keys: AtomicUsize,
        active: AtomicUsize,
        peak: AtomicUsize,
    }

    #[derive(Clone, Copy)]
    enum Fault {
        Timeout,
        Transient,
        ShortBatch,
    }

    struct Server {
        addr: SocketAddr,
        counts: Arc<Counters>,
        task: JoinHandle<()>,
    }

    impl Drop for Server {
        fn drop(&mut self) {
            self.task.abort();
        }
    }

    impl Server {
        async fn start(connector: Connector, failures: usize, fault: Fault) -> Result<Self> {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let counts = Arc::new(Counters::default());
            let stats = counts.clone();
            let task = tokio::spawn(async move {
                let mut handlers = JoinSet::new();
                loop {
                    tokio::select! {
                        accepted = listener.accept() => {
                            let (stream, _) = accepted.unwrap();
                            handlers.spawn(serve(stream, connector, stats.clone(), failures, fault));
                        }
                        Some(done) = handlers.join_next(), if !handlers.is_empty() => {
                            done.unwrap();
                        }
                    }
                }
            });
            Ok(Self { addr, counts, task })
        }

        fn calls(&self) -> usize {
            self.counts.calls.load(Ordering::Relaxed)
        }
    }

    async fn serve(
        stream: TcpStream,
        connector: Connector,
        stats: Arc<Counters>,
        failures: usize,
        fault: Fault,
    ) {
        let mut stream = BufReader::new(stream);
        let mut line = String::new();
        stream.read_line(&mut line).await.unwrap();
        let request: Value = serde_json::from_str(&line).unwrap();
        connector.check_request(&request);
        let keys: Vec<Vec<FieldValue>> = serde_json::from_value(request["keys"].clone()).unwrap();
        let attempt = stats.calls.fetch_add(1, Ordering::Relaxed);
        stats.keys.fetch_add(keys.len(), Ordering::Relaxed);
        let reply = if attempt < failures {
            match fault {
                Fault::Timeout => {
                    // The server withholds its reply until the timed-out client disconnects.
                    let _ = stream.read(&mut [0]).await;
                    return;
                }
                Fault::Transient => json!({"error": "transient failure"}),
                Fault::ShortBatch => json!({"rows": []}),
            }
        } else {
            let active = stats.active.fetch_add(1, Ordering::Relaxed) + 1;
            stats.peak.fetch_max(active, Ordering::Relaxed);
            sleep(Duration::from_millis(3)).await;
            let rows: Vec<_> = keys
                .iter()
                .map(|fields| {
                    let id = fields.last().unwrap().as_i64().unwrap() as i32;
                    assert_eq!(fields, &connector.key(id));
                    if id < 0 {
                        Vec::new()
                    } else {
                        projected(id, 7)
                    }
                })
                .collect();
            stats.active.fetch_sub(1, Ordering::Relaxed);
            json!({"rows": rows})
        };
        let mut response = serde_json::to_vec(&reply).unwrap();
        response.push(b'\n');
        stream.get_mut().write_all(&response).await.unwrap();
    }

    fn options() -> LookupOptions {
        LookupOptions {
            cache: Some(LookupCacheConfig::default()),
            retry: LookupRetryStrategy {
                max_retries: 0,
                retry_delay: Duration::from_millis(2),
                timeout: Duration::from_secs(5),
            },
            max_concurrent_requests: 8,
            async_enabled: true,
        }
    }

    #[tokio::test]
    async fn single_and_native_batch_fetch_only_distinct_uncached_keys() -> Result<()> {
        for connector in [Connector::Jdbc, Connector::HBase] {
            let server = Server::start(connector, 0, Fault::Transient).await?;
            let lookup = connector.lookup(server.addr, options())?;
            assert!(lookup.async_lookup_batch(&[]).await?.is_empty());
            let first = connector.key(1);
            assert_eq!(lookup.async_lookup(&first).await?, projected(1, 7));
            let keys = [connector.key(2), first, connector.key(-1), connector.key(2)];
            let expected = [projected(2, 7), projected(1, 7), vec![], projected(2, 7)];
            assert_eq!(lookup.async_lookup_batch(&keys).await?, expected);
            assert_eq!(server.calls(), 2);
            assert_eq!(server.counts.keys.load(Ordering::Relaxed), 3);
            assert_eq!(lookup.async_lookup_batch(&keys).await?, expected);
            assert!(lookup.async_lookup(&connector.key(-1)).await?.is_empty());
            assert_eq!(server.calls(), 2);
            assert_eq!(lookup.cache_metrics().hits, 6);
        }
        Ok(())
    }

    #[tokio::test]
    async fn eviction_expiration_and_negative_caching_control_tcp_requests() -> Result<()> {
        for connector in [Connector::Jdbc, Connector::HBase] {
            for cache_missing_keys in [false, true] {
                let server = Server::start(connector, 0, Fault::Transient).await?;
                let mut config = options();
                let ttl = Duration::from_secs(60);
                config.cache = Some(LookupCacheConfig {
                    max_rows: 2,
                    ttl,
                    cache_missing_keys,
                });
                let lookup = connector.lookup(server.addr, config)?;
                for id in [1, 2, 1, 3, 1] {
                    assert_eq!(
                        lookup.async_lookup(&connector.key(id)).await?,
                        projected(id, 7)
                    );
                }
                assert_eq!(server.calls(), 3);
                assert_eq!(lookup.cache_metrics().evictions, 1);
                assert_eq!(
                    lookup.async_lookup(&connector.key(2)).await?,
                    projected(2, 7)
                );
                assert_eq!(server.calls(), 4);

                // Only advance the cache clock while no network request is in flight.
                tokio::time::pause();
                advance(ttl).await;
                tokio::time::resume();
                assert_eq!(
                    lookup.async_lookup(&connector.key(2)).await?,
                    projected(2, 7)
                );
                assert_eq!(server.calls(), 5);
                assert_eq!(lookup.cache_metrics().expirations, 2);
                for _ in 0..2 {
                    assert!(lookup.async_lookup(&connector.key(-1)).await?.is_empty());
                }
                assert_eq!(server.calls(), if cache_missing_keys { 6 } else { 7 });
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn retries_timeouts_and_transient_errors_without_caching_failures() -> Result<()> {
        for (connector, fault) in [
            (Connector::Jdbc, Fault::Timeout),
            (Connector::HBase, Fault::Transient),
        ] {
            let server = Server::start(connector, 2, fault).await?;
            let mut config = options();
            config.retry.max_retries = 2;
            config.retry.timeout = Duration::from_millis(150);
            let lookup = connector.lookup(server.addr, config.clone())?;
            let keys = [connector.key(1), connector.key(2)];
            assert_eq!(
                lookup.async_lookup_batch(&keys).await?,
                [projected(1, 7), projected(2, 7)]
            );
            assert_eq!(server.calls(), 3);
            assert_eq!(lookup.cache_metrics().size, 2);

            let server = Server::start(connector, 2, fault).await?;
            config.retry.max_retries = 1;
            let lookup = connector.lookup(server.addr, config)?;
            let error = lookup.async_lookup(&keys[0]).await.unwrap_err();
            assert_eq!(error.code(), ErrorCode::Network);
            assert_eq!(server.calls(), 2);
            assert_eq!(lookup.cache_metrics().size, 0);
            assert_eq!(lookup.async_lookup(&keys[0]).await?, projected(1, 7));
            assert_eq!(server.calls(), 3);
        }
        Ok(())
    }

    #[tokio::test]
    async fn malformed_batch_is_rejected_before_any_cache_write() -> Result<()> {
        let server = Server::start(Connector::HBase, 1, Fault::ShortBatch).await?;
        let lookup = Connector::HBase.lookup(server.addr, options())?;
        let error = lookup
            .async_lookup_batch(&[key(1), key(2)])
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Serialization);
        assert_eq!(lookup.cache_metrics().size, 0);
        Ok(())
    }

    #[tokio::test]
    async fn concurrent_hot_and_cold_keys_respect_the_shared_request_limit() -> Result<()> {
        for connector in [Connector::Jdbc, Connector::HBase] {
            let server = Server::start(connector, 0, Fault::Transient).await?;
            let lookup = connector.lookup(server.addr, options())?;
            let warm: Vec<_> = (0..4).map(|id| connector.key(id)).collect();
            let expected: Vec<_> = (0..4).map(|id| projected(id, 7)).collect();
            assert_eq!(lookup.async_lookup_batch(&warm).await?, expected);
            let mut tasks = JoinSet::new();
            for id in 0..128 {
                let lookup = lookup.clone();
                tasks.spawn(async move {
                    let hot = id % 4;
                    let cold = id + 4;
                    if id % 2 == 0 {
                        let keys = [connector.key(hot), connector.key(cold)];
                        assert_eq!(
                            lookup.async_lookup_batch(&keys).await?,
                            [projected(hot, 7), projected(cold, 7)]
                        );
                    } else {
                        assert_eq!(
                            lookup.async_lookup(&connector.key(cold)).await?,
                            projected(cold, 7)
                        );
                        assert_eq!(
                            lookup.async_lookup(&connector.key(hot)).await?,
                            projected(hot, 7)
                        );
                    }
                    assert_eq!(
                        lookup.async_lookup(&connector.key(cold)).await?,
                        projected(cold, 7)
                    );
                    Ok::<_, rh_common_error::RhError>(())
                });
            }
            while let Some(task) = tasks.join_next().await {
                task.unwrap()?;
            }
            assert_eq!(server.calls(), 129);
            assert_eq!(server.counts.keys.load(Ordering::Relaxed), 132);
            assert!((2..=8).contains(&server.counts.peak.load(Ordering::Relaxed)));
            assert_eq!(
                lookup.cache_metrics(),
                LookupCacheMetrics {
                    hits: 256,
                    misses: 132,
                    size: 132,
                    ..Default::default()
                }
            );
        }
        Ok(())
    }
}

#[tokio::test]
async fn timed_out_blocking_read_still_counts_against_the_limit() -> Result<()> {
    check_blocking_read_limit(false).await
}

#[tokio::test]
async fn cancelling_a_local_query_keeps_the_running_read_counted() -> Result<()> {
    check_blocking_read_limit(true).await
}

async fn check_blocking_read_limit(cancel: bool) -> Result<()> {
    use std::sync::{mpsc, Mutex};
    use tokio::{sync::Notify, time::timeout};

    struct HeldRead {
        calls: AtomicUsize,
        started: Notify,
        release: Mutex<mpsc::Receiver<()>>,
    }
    impl LocalLookup for HeldRead {
        fn key_arity(&self) -> usize {
            1
        }

        fn fetch(&self, keys: &[Vec<FieldValue>]) -> Result<Vec<Vec<RowData>>> {
            if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                self.started.notify_one();
                self.release
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(5))
                    .unwrap();
            }
            Ok(vec![vec![RowData::insert(keys[0].clone())]])
        }
    }

    let (release, receiver) = mpsc::channel();
    let table = Arc::new(HeldRead {
        calls: AtomicUsize::default(),
        started: Notify::new(),
        release: Mutex::new(receiver),
    });
    let lookup = Arc::new(CachedAsyncLookupFunction::new(
        BatchLookup::Local(table.clone()),
        LookupOptions {
            max_concurrent_requests: 1,
            retry: LookupRetryStrategy {
                max_retries: 0,
                timeout: if cancel {
                    Duration::from_secs(5)
                } else {
                    Duration::from_millis(150)
                },
                ..Default::default()
            },
            ..Default::default()
        },
    )?);
    let reader = lookup.clone();
    let first = tokio::spawn(async move { reader.lookup_one(&key(1)).await });
    timeout(Duration::from_secs(5), table.started.notified())
        .await
        .unwrap();
    if cancel {
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());
    } else {
        assert_eq!(first.await.unwrap().unwrap_err().code(), ErrorCode::Network);
    }

    // The worker is still reading even though its caller has stopped waiting.
    let second_key = key(2);
    let waiting = lookup.lookup_one(&second_key);
    tokio::pin!(waiting);
    assert!(timeout(Duration::from_millis(20), &mut waiting)
        .await
        .is_err());
    assert_eq!(table.calls.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();
    assert_eq!(
        timeout(Duration::from_secs(5), waiting).await.unwrap()?,
        value(2)
    );
    Ok(())
}

#[tokio::test]
async fn tcp_timeout_drops_the_previous_connection_before_retry() -> Result<()> {
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        time::timeout,
    };

    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let lookup = HBaseTableSource::new(HBaseStore::new(), schema())?
        .with_lookup_endpoint(address, "dim")
        .with_lookup_options(LookupOptions {
            max_concurrent_requests: 1,
            retry: LookupRetryStrategy {
                max_retries: 2,
                retry_delay: Duration::from_millis(1),
                timeout: Duration::from_millis(150),
            },
            ..Default::default()
        })
        .create_async_lookup_function(&lookup_context(vec![1]))?;

    let server = async {
        for attempt in 0..3 {
            let (stream, _) = listener.accept().await?;
            let mut reader = BufReader::new(stream);
            let mut request = String::new();
            reader.read_line(&mut request).await?;
            let request: serde_json::Value = serde_json::from_str(&request).unwrap();
            assert_eq!(request["keys"], serde_json::json!([key(9)]));
            if attempt < 2 {
                // No response. EOF proves that the timed-out request released its socket.
                assert_eq!(reader.read(&mut [0; 1]).await?, 0);
            } else {
                let response = serde_json::json!({ "rows": [projected(9, 7)] });
                reader
                    .get_mut()
                    .write_all(format!("{response}\n").as_bytes())
                    .await?;
            }
        }
        Ok::<_, rh_common_error::RhError>(())
    };
    let client = async {
        assert_eq!(lookup.async_lookup(&key(9)).await?, projected(9, 7));
        Ok::<_, rh_common_error::RhError>(())
    };
    timeout(Duration::from_secs(5), async {
        tokio::try_join!(server, client)
    })
    .await
    .expect("timed-out connection remained open")?;
    Ok(())
}

fn factory_context(address_option: &str) -> DynamicTableFactoryContext {
    let options = [
        ("table-name", "dim"),
        (address_option, "mem://dim"),
        ("lookup.cache.max-rows", "23"),
        ("lookup.cache.ttl", "1m"),
        ("lookup.cache.caching-missing-key", "false"),
        ("lookup.max-retries", "2"),
        ("lookup.retry.delay", "100ms"),
        ("lookup.timeout", "5s"),
        ("lookup.async", "true"),
        ("lookup.max-concurrent-requests", "4"),
    ]
    .into_iter()
    .map(|(k, v)| (k.to_owned(), v.to_owned()))
    .collect();
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("catalog", "db", "dim"),
        CatalogTable::new(schema(), options),
    )
}

#[tokio::test]
async fn both_factories_apply_lookup_options_and_share_sink_data() -> Result<()> {
    let jdbc = JdbcDynamicTableFactory::default();
    let hbase = HBaseDynamicTableFactory::default();
    let jdbc_context = factory_context("url");
    let hbase_context = factory_context("zookeeper.quorum");
    let expected = LookupOptions {
        cache: Some(LookupCacheConfig {
            max_rows: 23,
            ttl: Duration::from_secs(60),
            cache_missing_keys: false,
        }),
        retry: LookupRetryStrategy {
            max_retries: 2,
            retry_delay: Duration::from_millis(100),
            timeout: Duration::from_secs(5),
        },
        max_concurrent_requests: 4,
        async_enabled: true,
    };
    let rows = [dimension(5, 7)];
    jdbc.create_dynamic_table_sink(&jdbc_context)?
        .write_rows(&rows)?;
    hbase
        .create_dynamic_table_sink(&hbase_context)?
        .write_rows(&rows)?;
    assert_eq!(
        jdbc.create_dynamic_table_source(&jdbc_context)?
            .scan_rows()?,
        rows
    );
    assert_eq!(
        hbase
            .create_dynamic_table_source(&hbase_context)?
            .scan_rows()?,
        rows
    );
    let jdbc_source = jdbc.create_lookup_table_source(&jdbc_context)?;
    let hbase_source = hbase.create_lookup_table_source(&hbase_context)?;
    for source in [&jdbc_source as &dyn LookupTableSource, &hbase_source] {
        assert_eq!(source.lookup_options(), &expected);
        let lookup = source.create_async_lookup_function(&lookup_context(vec![1]))?;
        assert_eq!(lookup.async_lookup(&key(5)).await?, projected(5, 7));
        assert!(source
            .create_async_lookup_function(&lookup_context(vec![3]))
            .is_err());
    }
    Ok(())
}

#[test]
fn factories_reject_invalid_lookup_options_and_allow_synchronous_scans() -> Result<()> {
    let jdbc = JdbcDynamicTableFactory::default();
    let hbase = HBaseDynamicTableFactory::default();
    for (name, value) in [
        ("lookup.cache.max-rows", "0"),
        ("lookup.cache.ttl", "0ms"),
        ("lookup.cache.ttl", "18446744073709551615m"),
        ("lookup.cache.caching-missing-key", "yes"),
        ("lookup.max-retries", "-1"),
        ("lookup.retry.delay", "no"),
        ("lookup.timeout", "0s"),
        ("lookup.async", "123"),
        ("lookup.max-concurrent-requests", "0"),
        ("lookup.max-concurrent-requests", "18446744073709551615"),
        ("lookup.unknown", "1"),
    ] {
        let mut jc = factory_context("url");
        let mut hc = factory_context("zookeeper.quorum");
        for c in [&mut jc, &mut hc] {
            c.catalog_table.options.insert(name.into(), value.into());
        }
        assert!(
            jdbc.create_dynamic_table_source(&jc).is_err(),
            "{name}={value}"
        );
        assert!(
            hbase.create_dynamic_table_source(&hc).is_err(),
            "{name}={value}"
        );
        assert!(
            jdbc.create_dynamic_table_sink(&jc).is_err(),
            "{name}={value}"
        );
        assert!(
            hbase.create_dynamic_table_sink(&hc).is_err(),
            "{name}={value}"
        );
    }
    let mut disabled = factory_context("url");
    disabled
        .catalog_table
        .options
        .insert("lookup.async".into(), "false".into());
    disabled
        .catalog_table
        .options
        .insert("lookup.timeout".into(), "250".into());
    let source = jdbc.create_lookup_table_source(&disabled)?;
    assert_eq!(
        source.lookup_options().retry.timeout,
        Duration::from_millis(250)
    );
    assert!(source
        .create_async_lookup_function(&lookup_context(vec![1]))
        .is_err());
    assert!(jdbc
        .create_dynamic_table_source(&disabled)?
        .scan_rows()?
        .is_empty());
    Ok(())
}
