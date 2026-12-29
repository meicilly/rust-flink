//! M10 joins, Hive metastore recovery and SQL Gateway REST v2 integration.

#[cfg(test)]
use flink_table_common::{
    Column,
    FieldValue::{Int, Null, Timestamp, VarChar},
    LogicalType, RowData,
    RowKind::{Delete, Insert, UpdateAfter, UpdateBefore},
    Schema,
};
#[cfg(test)]
use flink_table_runtime::{
    FlinkJoinType::{Inner, Left},
    IntervalJoinOperator, IntervalTimeMode, JoinSpec, StreamingJoinOperator,
    TemporalRowTimeJoinOperator,
};
#[cfg(test)]
use rh_common_error::Result;
#[cfg(test)]
use std::{fs, path::PathBuf, sync::Arc};

#[cfg(test)]
fn regular_join() -> Result<()> {
    let row = |kind, value| RowData::with_kind(kind, vec![Int(1), Int(value)]);
    let pair = |kind, value| RowData::with_kind(kind, vec![Int(1), Int(7), Int(1), Int(value)]);
    let padded = |kind| RowData::with_kind(kind, vec![Int(1), Int(7), Null, Null]);
    for kind in [Inner, Left] {
        let create = || {
            StreamingJoinOperator::new(
                JoinSpec::new(kind, vec![0], vec![0], 2, 2),
                Some(10),
                Some(20),
            )
        };
        let mut live = create()?;
        let outer = kind == Left;
        let padding = |kind| if outer { vec![padded(kind)] } else { vec![] };
        assert_eq!(live.process_left(&row(Insert, 7))?, padding(Insert));
        let mut first = padding(Delete);
        first.push(pair(Insert, 10));
        assert_eq!(live.process_right(&row(Insert, 10))?, first);
        live.on_processing_time(4)?;
        let mut restored = create()?;
        restored.restore(live.snapshot()?)?;
        for join in [&mut live, &mut restored] {
            assert_eq!(join.current_processing_time(), 4);
            let mut before = vec![pair(UpdateBefore, 10)];
            before.extend(padding(Insert));
            assert_eq!(join.process_right(&row(UpdateBefore, 10))?, before);
            let mut after = padding(Delete);
            after.push(pair(if outer { Insert } else { UpdateAfter }, 11));
            assert_eq!(join.process_right(&row(UpdateAfter, 11))?, after);
            let mut deleted = vec![pair(Delete, 11)];
            deleted.extend(padding(Insert));
            assert_eq!(join.process_right(&row(Delete, 11))?, deleted);
            join.on_processing_time(9)?;
            assert_eq!(join.num_buffered_rows(), 1);
            join.on_processing_time(10)?;
            assert_eq!(join.num_buffered_rows(), 0);
            assert!(join.process_right(&row(Insert, 20))?.is_empty());
            join.on_processing_time(30)?;
            assert_eq!(join.num_buffered_rows(), 0);
        }
    }
    Ok(())
}

#[cfg(test)]
fn event(time: i64) -> RowData {
    RowData::insert(vec![Int(1), Timestamp(time)])
}

#[cfg(test)]
fn interval_join() -> Result<()> {
    let create = || {
        IntervalJoinOperator::new(
            JoinSpec::new(Left, vec![0], vec![0], 2, 2),
            IntervalTimeMode::EventTime,
            -2,
            3,
            Some(1),
            Some(1),
        )
    };
    let mut live = create()?;
    assert!(live.process_left(&event(10))?.is_empty());
    assert!(live.process_left(&event(20))?.is_empty());
    assert!(live.advance_watermark(7)?.is_empty());
    let mut restored = create()?;
    restored.restore(live.snapshot()?)?;
    for join in [&mut live, &mut restored] {
        assert_eq!(join.current_watermark(), 7);
        for t in [8, 13] {
            assert_eq!(
                join.process_right(&event(t))?,
                [RowData::insert(vec![
                    Int(1),
                    Timestamp(10),
                    Int(1),
                    Timestamp(t)
                ])]
            );
        }
        assert!(join.process_right(&event(14))?.is_empty());
        assert!(join.advance_watermark(23)?.is_empty());
        assert_eq!(join.num_buffered_rows(), 1);
        assert_eq!(
            join.advance_watermark(24)?,
            [RowData::insert(vec![Int(1), Timestamp(20), Null, Null])]
        );
        assert_eq!(join.num_buffered_rows(), 0);
    }
    Ok(())
}

#[cfg(test)]
fn temporal_join() -> Result<()> {
    let create =
        || TemporalRowTimeJoinOperator::new(JoinSpec::new(Left, vec![0], vec![0], 2, 3), 1, 1);
    let mut live = create()?;
    let version =
        |kind, time, price| RowData::with_kind(kind, vec![Int(1), Timestamp(time), Int(price)]);
    for row in [version(UpdateAfter, 15, 90), version(Insert, 5, 60)] {
        assert!(live.process_right(&row)?.is_empty());
    }
    for t in [14, 15, 19] {
        assert!(live.process_left(&event(t))?.is_empty());
    }
    assert!(live.advance_watermark(6)?.is_empty());
    let mut restored = create()?;
    restored.restore(live.snapshot()?)?;
    let priced =
        |t, v, price| RowData::insert(vec![Int(1), Timestamp(t), Int(1), Timestamp(v), Int(price)]);
    for join in [&mut live, &mut restored] {
        assert_eq!(join.current_watermark(), 6);
        assert_eq!(
            join.advance_watermark(15)?,
            [priced(14, 5, 60), priced(15, 15, 90)]
        );
        assert_eq!(join.num_buffered_rows(), 2);
        assert_eq!(join.advance_watermark(19)?, [priced(19, 15, 90)]);
        assert_eq!(join.num_buffered_rows(), 1);
        join.process_right(&version(Delete, 20, 90))?;
        join.process_left(&event(21))?;
        assert_eq!(
            join.advance_watermark(21)?,
            [RowData::insert(vec![
                Int(1),
                Timestamp(21),
                Null,
                Null,
                Null
            ])]
        );
        assert_eq!(join.num_buffered_rows(), 0);
    }
    Ok(())
}

#[cfg(test)]
#[tokio::test]
async fn streaming_joins_retraction_lookup_cache_and_checkpoint_recovery() -> Result<()> {
    regular_join()?;
    interval_join()?;
    temporal_join()?;
    lookup::run().await
}

#[cfg(test)]
mod lookup {
    use super::*;
    use flink_connectors::{
        AsyncLookupFunction as Connector, HBaseRowDataLookupFunction, JdbcRowDataLookupFunction,
        LookupContext, LookupOptions,
    };
    use flink_table_runtime::{
        AsyncLookupFunction, AsyncLookupJoinConfig, AsyncLookupJoinRunner, AsyncOutputMode,
        LookupCacheConfig, LookupCacheMetrics, LookupRetryPolicy,
    };
    use serde_json::{json, Value};
    use std::{future::Future, pin::Pin, time::Duration};
    use tokio::{
        io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
        net::TcpListener,
        sync::Semaphore,
    };

    // The connector accepts a field slice, whereas the runtime projects a RowData key.
    struct Dimension(Box<dyn Connector>, Semaphore);

    impl AsyncLookupFunction for Dimension {
        fn async_lookup<'a, 'b, 'f>(
            &'a self,
            key: &'b RowData,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<RowData>>> + Send + 'f>>
        where
            'a: 'f,
            'b: 'f,
            Self: 'f,
        {
            Box::pin(async move {
                let rows = self.0.async_lookup(&key.fields).await?;
                // Make the second probe finish first, independent of TCP scheduling.
                if key.fields == [Int(1)] {
                    drop(self.1.acquire().await.unwrap());
                } else if key.fields == [Int(2)] {
                    self.1.add_permits(1);
                }
                Ok(rows)
            })
        }
    }

    async fn serve(listener: TcpListener, connector: &str) -> Result<Vec<i32>> {
        let mut calls = Vec::new();
        loop {
            let (socket, _) = listener.accept().await?;
            let mut socket = BufReader::new(socket);
            let mut line = String::new();
            socket.read_line(&mut line).await?;
            let request: Value = serde_json::from_str(&line).unwrap();
            assert_eq!(request["connector"], connector);
            assert_eq!(request["table"], "rates");
            assert_eq!(request["key_indices"], json!([0]));
            assert_eq!(request["projected_fields"], json!([1]));
            if connector == "hbase" {
                assert_eq!(request["columns"], json!([["cf", "rate"]]));
            }
            let keys: Vec<Vec<flink_table_common::FieldValue>> =
                serde_json::from_value(request["keys"].clone()).unwrap();
            let [Int(id)] = keys[0][..] else {
                panic!("unexpected keys {keys:?}")
            };
            calls.push(id);
            if id == 3 && calls.iter().filter(|&&k| k == 3).count() == 1 {
                // Hold this request until the runner times out and closes the socket.
                assert_eq!(socket.read(&mut [0]).await?, 0);
                continue;
            }
            let response = json!({"rows": [[RowData::insert(vec![Int(id * 10)])]]});
            socket
                .get_mut()
                .write_all(format!("{response}\n").as_bytes())
                .await?;
            if calls.len() == 5 {
                return Ok(calls);
            }
        }
    }

    pub async fn run() -> Result<()> {
        use AsyncOutputMode::{Ordered, Unordered};
        for (connector, mode) in [("jdbc", Ordered), ("hbase", Unordered)] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let server = tokio::spawn(serve(listener, connector));
            let context = LookupContext {
                key_indices: vec![0],
                projected_fields: Some(vec![1]),
            };
            let mut options = LookupOptions::default();
            options.retry.max_retries = 0;
            let source: Box<dyn Connector> = match mode {
                Ordered => Box::new(JdbcRowDataLookupFunction::new_tcp(
                    addr, "rates", context, options,
                )?),
                Unordered => Box::new(HBaseRowDataLookupFunction::new_tcp(
                    addr,
                    "rates",
                    Schema::new(vec![
                        Column::new("id", LogicalType::Int),
                        Column::new("cf:rate", LogicalType::Int),
                    ]),
                    context,
                    options,
                )?),
            };
            let runner = AsyncLookupJoinRunner::new(
                Dimension(source, Semaphore::new(0)),
                AsyncLookupJoinConfig {
                    join_type: Inner,
                    left_key_indices: vec![0],
                    right_arity: 1,
                    output_mode: mode,
                    capacity: 2,
                    timeout: Duration::from_millis(500),
                    retry_policy: LookupRetryPolicy::fixed(2, Duration::ZERO),
                    cache_config: Some(LookupCacheConfig {
                        max_entries: 2,
                        ttl: None,
                        cache_missing_keys: false,
                    }),
                    condition: None,
                },
            )?;
            let probe = |id| RowData::insert(vec![Int(id)]);
            let joined = |id| RowData::insert(vec![Int(id), Int(id * 10)]);
            let order = if mode == Ordered { [1, 2] } else { [2, 1] };
            assert_eq!(
                runner.process_batch(vec![probe(1), probe(2)]).await?,
                order.map(joined)
            );
            // Key 2 finished first. Promote it so LRU evicts 1, unlike FIFO.
            for id in [2, 3, 2, 1] {
                assert_eq!(runner.lookup_one(&probe(id)).await?, [joined(id)]);
            }
            assert_eq!(
                runner.metrics(),
                LookupCacheMetrics {
                    hits: 2,
                    misses: 4,
                    evictions: 2,
                    retries: 1,
                    timeouts: 1,
                }
            );
            let mut calls = server.await.unwrap()?;
            calls[..2].sort_unstable();
            assert_eq!(calls, [1, 2, 3, 3, 1]);
        }
        Ok(())
    }
}

#[cfg(test)]
struct TestDir(PathBuf);

#[cfg(test)]
impl TestDir {
    fn new() -> Result<Self> {
        let path = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("m10-{}", flink_core::JobID::new()));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

#[cfg(test)]
impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[cfg(test)]
#[tokio::test]
async fn hive_catalog_thrift_mock_partitions_and_restart_recovery() -> Result<()> {
    use flink_table_api::{
        Catalog, CatalogPartitionSpec, CatalogTable, HiveCatalog, HiveCatalogConfig, HiveDatabase,
        HivePartition, MockHiveMetastoreServer, TableEnvironment,
    };
    use flink_table_planner::Planner;
    let dir = TestDir::new()?;
    let server = MockHiveMetastoreServer::start()?;
    let db = HiveDatabase {
        properties: [("owner".into(), "finance".into())].into(),
        comment: Some("daily sales".into()),
        location_uri: None,
    };
    let definition = CatalogTable::new(
        Schema::new(vec![
            Column::new("id", LogicalType::Int),
            Column::new("region", LogicalType::VarChar),
        ]),
        [("partition-keys".into(), "region".into())].into(),
    );
    let partitions = ["east", "west"].map(|region| {
        (
            CatalogPartitionSpec::from([("region", region)]),
            HivePartition {
                location: Some(format!("file://{}/region={region}", dir.0.display())),
                comment: Some(format!("sales in {region}")),
                ..Default::default()
            },
        )
    });
    // The mock owns its metastore. Exercise disk persistence independently.
    for config in [
        HiveCatalogConfig::default().with_metastore_uris(server.uri()),
        HiveCatalogConfig::default().with_warehouse(&dir.0),
    ] {
        for initialize in [true, false] {
            let catalog = Arc::new(HiveCatalog::new("h", config.clone())?);
            if initialize {
                catalog
                    .create_database_with_metadata("sales", db.clone(), false)
                    .await?;
                catalog
                    .create_table("sales", "orders", definition.clone(), false)
                    .await?;
                for (spec, part) in &partitions {
                    catalog
                        .create_partition("sales", "orders", spec, part.clone(), false)
                        .await?;
                }
            }
            assert_eq!(catalog.list_databases().await?, ["default", "sales"]);
            assert_eq!(catalog.get_database("sales").await?, Some(db.clone()));
            assert_eq!(catalog.list_tables("sales").await?, ["orders"]);
            assert_eq!(
                catalog.get_table("sales", "orders").await?,
                Some(definition.clone())
            );
            assert_eq!(
                catalog.list_partitions("sales", "orders").await?,
                partitions.clone().map(|(spec, _)| spec)
            );
            for (spec, part) in &partitions {
                assert_eq!(
                    catalog.get_partition("sales", "orders", spec).await?,
                    Some(part.clone())
                );
                assert_eq!(
                    catalog
                        .list_partitions_by_filter("sales", "orders", spec)
                        .await?,
                    [spec.clone()]
                );
            }
            let select = "SELECT * FROM h.sales.orders";
            assert_eq!(
                Planner::new(catalog.as_ref())
                    .plan_sql(select)
                    .await?
                    .output_schema(),
                definition.schema
            );
            let env = TableEnvironment::new();
            env.register_catalog(catalog)?;
            // Hive owns metadata. Unconnected table rows belong to the TableEnvironment.
            if initialize {
                env.execute_sql("INSERT INTO h.sales.orders VALUES (1, 'east'), (2, 'west')")?;
                let data = env.execute_sql(select)?;
                assert_eq!(data.schema(), &definition.schema);
                assert_eq!(
                    data.rows(),
                    [
                        RowData::insert(vec![Int(1), VarChar("east".into())]),
                        RowData::insert(vec![Int(2), VarChar("west".into())]),
                    ]
                );
            } else {
                assert_eq!(
                    env.from_table("h.sales.orders").await?.schema(),
                    &definition.schema
                );
            }
        }
    }
    assert!(dir.0.join("hive-metastore.json").is_file());
    Ok(())
}

// These three workspace libraries are not dependencies of flink-it. Build them
// together and link this same file as a standalone client, without a second
// manifest. Cargo's artifact messages select the matching Tokio feature set.
#[test]
fn sql_client_and_jdbc_driver_query_live_sql_gateway_v2() -> Result<()> {
    use std::process::Command;
    const TOOLCHAIN: &str = "+1.85.1-x86_64-unknown-linux-gnu";
    const TARGET: &str = "/tmp/flink-m10s3-it-target";
    let temp = TestDir::new()?;
    let binary = temp.0.join("gateway-v2");
    let build = Command::new("/home/box/.cargo/bin/cargo")
        .args([
            TOOLCHAIN,
            "build",
            "--locked",
            "--lib",
            "--target-dir",
            TARGET,
            "--message-format=json-render-diagnostics",
            "-p",
            "flink-sql-gateway",
            "-p",
            "flink-sql-client",
            "-p",
            "flink-sql-jdbc-driver",
        ])
        .output()?;
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let mut rustc = Command::new("/home/box/.cargo/bin/rustc");
    rustc
        .args([TOOLCHAIN, "--edition=2021", "-Dwarnings", "-L"])
        .arg(format!("dependency={TARGET}/debug/deps"));
    for line in build
        .stdout
        .split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
    {
        let message: serde_json::Value = serde_json::from_slice(line).unwrap();
        if message["reason"] != "compiler-artifact" {
            continue;
        }
        let name = message["target"]["name"].as_str().unwrap();
        if matches!(
            name,
            "flink_sql_gateway" | "flink_sql_client" | "flink_sql_jdbc_driver" | "tokio"
        ) {
            let lib = message["filenames"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|v| v.as_str())
                .find(|p| p.ends_with(".rlib"))
                .unwrap();
            rustc.arg("--extern").arg(format!("{name}={lib}"));
        }
    }
    let source = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("tests/m10_sql_joins_and_distributed_e2e.rs");
    assert!(rustc.arg(source).arg("-o").arg(&binary).status()?.success());
    assert!(Command::new(binary).status()?.success());
    Ok(())
}

#[cfg(not(test))]
#[tokio::main(flavor = "current_thread")]
async fn main() -> flink_sql_client::Result<()> {
    use flink_sql_client::{CliClient, Configuration, Executor, ResultMode, RESULT_MODE};
    use flink_sql_gateway::{
        OperationHandle, SessionHandle, SqlGatewayRestServer, SqlGatewayService,
    };
    use flink_sql_jdbc_driver::{
        Column, FlinkConnection, FlinkDriver, FlinkPreparedStatement, FlinkResultSet,
        FlinkResultSetMetaData, FlinkStatement, LogicalType, Properties, RestClient,
        RowKind::{Insert, UpdateAfter, UpdateBefore},
        Schema, SqlType,
    };
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind("127.0.0.1:0", service.clone()).await?;
    let addr = server.local_addr();
    let executor = Executor::connect(&format!("http://{addr}"), Configuration::new()).await?;
    let cli_session = executor.session_handle();
    let mut cli = CliClient::new(executor)?;
    let url = format!("jdbc:flink://{addr}/default_catalog/default_database");
    let rest = RestClient::new(&FlinkDriver::parse_url(&url)?);
    assert_eq!(rest.api_versions().await?, ["V2"]);
    let connection: FlinkConnection = FlinkDriver::connect(&url, Properties::new()).await?;
    let session = SessionHandle(connection.session_handle());
    assert_ne!(cli_session, session);

    // Each REST session has its own catalog. Load identical inputs via both clients.
    const CREATE: &str = "CREATE TABLE orders (
        id INT NOT NULL,
        label STRING
    )";
    const INSERT: &str = "INSERT INTO orders VALUES
        (1, 'east'),
        (2, NULL),
        (3, 'west')";
    const SELECT: &str = "SELECT id, label
        FROM orders";
    const SUM: &str = "SELECT SUM(id) AS total FROM orders";
    let mut output = Vec::new();
    cli.execute_script(&format!("{CREATE};\n{INSERT};"), &mut output)
        .await?;
    assert!(String::from_utf8(output).unwrap().starts_with("OK\n"));
    let grid = "+----+-------+\n| id | label |\n+----+-------+\n| 1  | east  |\n| 2  | NULL  |\n| 3  | west  |\n+----+-------+\n";
    for (mode, name, query, expected) in [
        (
            ResultMode::Table,
            "table",
            SELECT,
            format!("{grid}3 rows\n"),
        ),
        (
            ResultMode::Changelog,
            "changelog",
            SUM,
            "+I[1]\n-U[1]\n+U[3]\n-U[3]\n+U[6]\n".to_string(),
        ),
        (
            ResultMode::Tableau,
            "tableau",
            SELECT,
            format!("{grid}3 rows in set\n"),
        ),
    ] {
        let mut out = Vec::new();
        cli.execute_script(&format!("SET {RESULT_MODE} = {name};\n{query};"), &mut out)
            .await?;
        assert_eq!(cli.result_mode(), mode);
        assert_eq!(String::from_utf8(out).unwrap(), format!("OK\n{expected}"));
    }

    let statement: FlinkStatement = connection.create_statement()?;
    assert_eq!(statement.execute_update(CREATE).await?, 0);
    assert_eq!(statement.execute_update(INSERT).await?, 3);
    let mut prepared: FlinkPreparedStatement =
        connection.prepare_statement("SELECT id, label FROM orders WHERE id >= ?")?;
    prepared.set_i32(1, 2)?;
    prepared.set_fetch_size(1)?;
    let rows: FlinkResultSet = prepared.execute_query().await?;
    let meta: &FlinkResultSetMetaData = rows.meta_data();
    assert_eq!(
        meta.schema(),
        &Schema::new(vec![
            Column::new("id", LogicalType::Int).not_null(),
            Column::new("label", LogicalType::VarChar),
        ])
    );
    assert_eq!(meta.get_column_count(), 2);
    assert_eq!(meta.get_column_type(1)?, SqlType::Integer);
    assert_eq!(meta.get_column_type(2)?, SqlType::VarChar);
    let op = OperationHandle(rows.operation_handle());
    let first = service.fetch_results(session, op, 0, 1).await?;
    assert_eq!(first.data.len(), 1);
    assert_eq!(first.next_token, Some(1));
    for (id, label) in [(2, None), (3, Some("west"))] {
        assert!(rows.next().await?);
        assert_eq!(rows.row_kind(), Some(Insert));
        assert_eq!(rows.get_i32(1)?, id);
        assert_eq!(rows.get_string("label")?.as_deref(), label);
        assert_eq!(rows.was_null(), label.is_none());
    }
    assert!(!rows.next().await?);
    rows.close().await?;
    prepared.close().await?;

    connection.set_client_info(RESULT_MODE, "changelog").await?;
    statement.set_fetch_size(2)?;
    let changes = statement.execute_query(SUM).await?;
    assert_eq!(changes.meta_data().get_column_name(1)?, "total");
    assert_eq!(changes.meta_data().get_column_type(1)?, SqlType::Integer);
    for (kind, total) in [
        (Insert, 1),
        (UpdateBefore, 1),
        (UpdateAfter, 3),
        (UpdateBefore, 3),
        (UpdateAfter, 6),
    ] {
        assert!(changes.next().await?);
        assert_eq!(changes.row_kind(), Some(kind));
        assert_eq!(changes.get_i32("total")?, total);
    }
    assert!(!changes.next().await?);
    changes.close().await?;
    statement.close().await?;
    connection.close().await?;
    cli.close().await?;
    assert!(service.get_session_config(session).await.is_err());
    assert!(service.get_session_config(cli_session).await.is_err());
    server.shutdown().await
}

#[cfg(test)]
struct ChildGuard(std::process::Child);

#[cfg(test)]
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[cfg(test)]
mod distributed {
    use super::*;
    use flink_core::{KeyGroupRange, SubtaskIndex};
    use flink_datastream::{
        CheckpointConfig, DataStream, ExecutionEnvironment, JobGraphTranslationConfig,
        JobGraphTranslator, StreamPartitioner, TranslatedJobGraph,
    };
    use flink_libraries::cep::{
        CepDistributedCheckpointConfig, CepJobGraphTranslator, CepPartitioner,
        CepTranslationConfig, KeyedCepOperator, Pattern, PatternStream, TranslatedCepJobGraph,
    };
    use flink_runtime_control::DistributionPattern::{AllToAll, Pointwise};
    use flink_state::{
        CheckpointStorageAccess, CheckpointType, CheckpointedStateScope,
        CompletedCheckpointPayload, FsCheckpointStorage, KeyGroupsStateHandle, OperatorStates,
        StreamStateHandle,
    };
    use rh_common_fs::FsPath;
    use std::{
        env,
        io::{Read, Write},
        os::unix::process::ExitStatusExt,
        path::Path,
        process::{Command, Stdio},
        time::Duration,
    };

    const ROOT: &str = "FLINK_M10_TM_ROOT";
    const ROLE: &str = "FLINK_M10_TM_ROLE";
    const KEYS: std::ops::RangeInclusive<i32> = 1..=16;
    type Record = (i32, i32);
    type Match = (i32, i32, i32);
    type Ack = (PathBuf, u64);

    fn pipeline(env: &ExecutionEnvironment, input: Vec<Record>) -> DataStream<Record> {
        env.from_collection(input)
            .key_by(|r| r.0)
            .with_key_selector_name("account")
            .reduce(|(key, sum), (_, value)| (key, sum + value))
    }

    fn plans(root: &Path) -> Result<(TranslatedJobGraph, TranslatedCepJobGraph)> {
        let env = ExecutionEnvironment::new();
        env.set_parallelism(2)?;
        let records = (1..=4).flat_map(|step| KEYS.map(move |k| (k, k * step)));
        pipeline(&env, records.collect()).to_sink(drop);
        let storage = Some(root.to_str().unwrap().to_owned());
        let checkpoint = CheckpointConfig {
            storage: storage.clone(),
            ..CheckpointConfig::new(1000)
        };
        let ds = JobGraphTranslator::new(JobGraphTranslationConfig {
            max_parallelism: Some(2),
            checkpoint: Some(checkpoint.clone()),
            ..JobGraphTranslationConfig::new("account totals")
        })
        .translate_to_job_graph(&env)?;
        let pattern = Pattern::<i32>::begin("open")
            .where_cond(|n| n % 2 == 1)
            .next("close")
            .where_cond(|n| n % 2 == 0);
        let cp = CepDistributedCheckpointConfig {
            storage,
            ..CepDistributedCheckpointConfig::new(1000)
        };
        let cep = CepJobGraphTranslator::new(CepTranslationConfig {
            // Both stateful operators participate in one coordinated checkpoint.
            job_id: ds.job_graph.job_id,
            max_parallelism: Some(2),
            checkpoint: Some(cp.clone()),
            ..CepTranslationConfig::keyed("account pairs", 2, "account", "i32")
        })
        .translate(&PatternStream::new(pattern)?)?;
        assert_eq!(ds.config.checkpoint.as_ref(), Some(&checkpoint));
        assert_eq!(cep.config.checkpoint.as_ref(), Some(&cp));
        assert_eq!(
            checkpoint.mode,
            flink_datastream::CheckpointingMode::ExactlyOnce
        );
        assert_eq!(cp.mode, flink_libraries::CepCheckpointingMode::ExactlyOnce);
        for (graph, operator) in [(&ds.job_graph, "Reduce"), (&cep.job_graph, "CepOperator")] {
            let v = &graph.vertices;
            assert_eq!(
                v.iter().map(|v| v.name.as_str()).collect::<Vec<_>>(),
                ["Source", operator, "Sink"]
            );
            assert!(v
                .iter()
                .all(|v| v.parallelism == 2 && v.max_parallelism == Some(2)));
            for (pair, pattern) in v.windows(2).zip([AllToAll, Pointwise]) {
                let edge = &pair[1].inputs[0];
                assert_eq!(edge.source, pair[0].results[0].id);
                assert_eq!(edge.target, pair[1].id);
                assert_eq!(edge.distribution_pattern, pattern);
                assert_eq!(edge.is_forward, pattern == Pointwise);
            }
        }
        let v = &ds.job_graph.vertices;
        assert!(matches!(
            &ds.partitioners[&v[1].inputs[0].source],
            StreamPartitioner::KeyBy { selector, parallelism: 2, max_parallelism: 2 }
                if selector.name == "account" && selector.key_type == "i32"
        ));
        assert_eq!(
            ds.vertices[&v[1].id].operators[0].states[0].name,
            "_op_state"
        );
        assert_eq!(
            ds.partitioners[&v[2].inputs[0].source],
            StreamPartitioner::Forward
        );
        assert_eq!(cep.operator.nfa_state_name, "nfaStateName");
        assert!(matches!(
            &cep.partitioners[&cep.job_graph.vertices[1].inputs[0].source],
            CepPartitioner::KeyBy { selector, parallelism: 2, max_parallelism: 2 }
                if selector.name == "account" && selector.key_type == "i32"
        ));
        assert_eq!(
            cep.partitioners[&cep.job_graph.vertices[2].inputs[0].source],
            CepPartitioner::Forward
        );
        Ok((ds, cep))
    }

    fn storage(root: &Path) -> Result<FsCheckpointStorage> {
        FsCheckpointStorage::new(Default::default(), root.to_str().unwrap(), None, 0, 4096)
    }

    fn worker(root: &Path, role: &str) -> Result<()> {
        let index = u32::from(role != "0");
        let ds: TranslatedJobGraph =
            serde_json::from_slice(&fs::read(root.join("stream"))?).unwrap();
        ds.validate()?;
        let cep = TranslatedCepJobGraph::from_json(&fs::read_to_string(root.join("cep"))?)?;
        assert_eq!(cep.job_graph.job_id, ds.job_graph.job_id);
        let pattern = cep.operator.pattern.bind_conditions(|stage| {
            let odd = stage == "open";
            Some(move |n: &i32| (n % 2 == 1) == odd)
        })?;
        let mut keys = Vec::new();
        for key in KEYS {
            let shard = ds.partitioners[&ds.job_graph.vertices[1].inputs[0].source]
                .partition_for_key(&key)?;
            assert_eq!(
                shard,
                cep.partitioners[&cep.job_graph.vertices[1].inputs[0].source]
                    .partition_for_key(&key)?
            );
            if shard == index {
                keys.push(key);
            }
        }
        assert!(!keys.is_empty());
        let store = storage(root)?;
        let access = store.create_access();
        let location = FsPath::new(root.join("chk-1"));
        let recovered = role == "1-recovered";
        let (mut totals, mut nfa) = if recovered {
            let (kind, cp) = store.restore_checkpoint(location.as_path().to_str().unwrap())?;
            assert_eq!(kind, CheckpointType::Checkpoint);
            assert_eq!((cp.job_id, cp.checkpoint_id), (ds.job_graph.job_id, 1));
            let read = |id| {
                let handle = cp.operator_states[&id][&SubtaskIndex(index)].raw_keyed_state[0]
                    .as_key_groups()
                    .unwrap();
                assert_eq!(handle.range, KeyGroupRange::new(1, 1)?);
                store.read_state_handle(&handle.delegate)
            };
            let sums = read(ds.job_graph.vertices[1].operator_ids[0])?;
            let snapshot = read(cep.operator.id)?;
            (
                serde_json::from_slice::<Vec<Record>>(&sums).unwrap(),
                KeyedCepOperator::restore(pattern, serde_json::from_slice(&snapshot).unwrap())?,
            )
        } else {
            (Vec::new(), KeyedCepOperator::new(pattern)?)
        };
        let mut matches = Vec::new();
        for step in if recovered { 2..=4 } else { 1..=4 } {
            // Seed each keyed reduction with its previous accumulator, then consume
            // exactly one new record per key. Only new reductions reach the sink.
            let seed = totals.len();
            totals.extend(keys.iter().map(|&key| (key, key * step)));
            totals = pipeline(&ExecutionEnvironment::new(), totals)
                .collect()?
                .split_off(seed);
            for &key in &keys {
                // Encode the account in each event so crossed NFA paths are detectable.
                let output = nfa.process_element(key, key * 10 + step, step.into());
                for m in output.matches {
                    let ([open], [close]) =
                        (m.events["open"].as_slice(), m.events["close"].as_slice())
                    else {
                        panic!("unexpected CEP match {m:?}");
                    };
                    matches.push((key, *open, *close));
                }
            }
            if step == 1 {
                assert_eq!(nfa.active_paths(), keys.len());
                let factory = access.resolve_checkpoint_storage_location(1, &location)?;
                let persist = |bytes: Vec<u8>| -> Result<Ack> {
                    let mut stream = factory
                        .create_checkpoint_state_output_stream(CheckpointedStateScope::Exclusive)?;
                    stream.write_all(&bytes)?;
                    let Some(StreamStateHandle::File { path, size }) =
                        stream.close_and_get_handle()?
                    else {
                        panic!("checkpoint must be file-backed");
                    };
                    Ok((path.as_path().to_owned(), size))
                };
                let ack = [
                    persist(serde_json::to_vec(&totals).unwrap())?,
                    persist(serde_json::to_vec(&nfa.snapshot()).unwrap())?,
                ];
                let temp = root.join(format!("ack-{index}.tmp"));
                fs::write(&temp, serde_json::to_vec(&ack).unwrap())?;
                fs::rename(temp, root.join(format!("ack-{index}")))?;
                std::io::stdin().read_exact(&mut [0])?;
            }
            if step == 2 {
                assert_eq!(matches.len(), keys.len());
                fs::write(root.join(format!("processing-{role}")), [])?;
                // Hold uncommitted output until the coordinator releases this attempt.
                std::io::stdin().read_exact(&mut [0])?;
            }
        }
        assert_eq!(nfa.active_paths(), 0);
        fs::write(
            root.join(format!("out-{index}")),
            serde_json::to_vec(&(totals, matches)).unwrap(),
        )?;
        Ok(())
    }

    async fn ready(child: &mut ChildGuard, path: &Path) -> Result<()> {
        let mut poll = tokio::time::interval(Duration::from_millis(5));
        while !path.exists() {
            assert!(child.0.try_wait()?.is_none(), "TM exited before {path:?}");
            poll.tick().await;
        }
        Ok(())
    }

    pub async fn run(test: &str) -> Result<()> {
        if let Ok(role) = env::var(ROLE) {
            return worker(Path::new(&env::var_os(ROOT).unwrap()), &role);
        }
        let dir = TestDir::new()?;
        let root = &dir.0;
        let (ds, cep) = plans(root)?;
        fs::write(root.join("stream"), serde_json::to_vec(&ds).unwrap())?;
        fs::write(root.join("cep"), cep.to_json()?)?;
        let access = storage(root)?.create_access();
        access.initialize_base_locations_for_checkpoint()?;
        let location = access.initialize_location_for_checkpoint(1)?;
        let spawn = |role: &str| -> Result<ChildGuard> {
            Ok(ChildGuard(
                Command::new(env::current_exe()?)
                    .args(["--exact", test, "--nocapture"])
                    .env(ROOT, root)
                    .env(ROLE, role)
                    .stdin(Stdio::piped())
                    .stdout(Stdio::null())
                    .spawn()?,
            ))
        };
        let mut workers = [spawn("0")?, spawn("1")?];
        let mut states = OperatorStates::new();
        for (i, tm) in workers.iter_mut().enumerate() {
            let path = root.join(format!("ack-{i}"));
            ready(tm, &path).await?;
            let handles: [Ack; 2] = serde_json::from_slice(&fs::read(path)?).unwrap();
            for (id, (path, size)) in [ds.job_graph.vertices[1].operator_ids[0], cep.operator.id]
                .into_iter()
                .zip(handles)
            {
                let state = states
                    .entry(id)
                    .or_default()
                    .entry(SubtaskIndex(i as u32))
                    .or_default();
                state.raw_keyed_state.push(Arc::new(KeyGroupsStateHandle {
                    range: KeyGroupRange::new(i as i32, i as i32)?,
                    offsets: vec![0],
                    delegate: StreamStateHandle::File {
                        path: FsPath::new(path),
                        size,
                    },
                }));
            }
        }
        access.storage_location(1, &location)?.finalize_checkpoint(
            CompletedCheckpointPayload {
                job_id: ds.job_graph.job_id,
                checkpoint_id: 1,
                timestamp: 1,
                completion_timestamp: 2,
                operator_states: states,
            },
            CheckpointType::Checkpoint,
        )?;
        for tm in &mut workers {
            tm.0.stdin.as_mut().unwrap().write_all(&[1])?;
        }
        for (i, tm) in workers.iter_mut().enumerate() {
            ready(tm, &root.join(format!("processing-{i}"))).await?;
        }
        workers[1].0.kill()?;
        assert_eq!(workers[1].0.wait()?.signal(), Some(9));
        assert!(!root.join("out-1").exists());
        workers[1] = spawn("1-recovered")?;
        ready(&mut workers[1], &root.join("processing-1-recovered")).await?;
        for tm in &mut workers {
            tm.0.stdin.as_mut().unwrap().write_all(&[2])?;
        }
        let mut sums = Vec::new();
        let mut matches = Vec::new();
        for (i, tm) in workers.iter_mut().enumerate() {
            let mut poll = tokio::time::interval(Duration::from_millis(5));
            while tm.0.try_wait()?.is_none() {
                poll.tick().await;
            }
            assert!(tm.0.wait()?.success());
            let (s, m): (Vec<Record>, Vec<Match>) =
                serde_json::from_slice(&fs::read(root.join(format!("out-{i}")))?).unwrap();
            sums.extend(s);
            matches.extend(m);
        }
        sums.sort_unstable();
        matches.sort_unstable();
        assert_eq!(sums, KEYS.map(|k| (k, 10 * k)).collect::<Vec<_>>());
        assert_eq!(
            matches,
            KEYS.flat_map(|k| [(k, 10 * k + 1, 10 * k + 2), (k, 10 * k + 3, 10 * k + 4)])
                .collect::<Vec<_>>()
        );
        Ok(())
    }
}

#[cfg(test)]
#[tokio::test]
async fn datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery() -> Result<()> {
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        distributed::run("datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery"),
    )
    .await
    .expect("TM checkpoint/recovery stalled")
}

#[cfg(test)]
fn generic_graph(parallelism: u32) -> Result<flink_cluster::SerializedJobGraph> {
    flink_cluster::JobGraphLoader::from_json(
        &serde_json::json!({
            "schema_version": 1, "job_name": "counter", "parallelism": parallelism,
            "vertices": [{"id":"in","name":"numbers"}, {"id":"out","name":"sum"}],
            "edges": [{"source":"in","target":"out","distribution_pattern":"ALL_TO_ALL"}]
        })
        .to_string(),
    )
}

#[cfg(test)]
#[tokio::test]
async fn flink_run_cli_flags_and_generic_jobgraph_rest_e2e() -> Result<()> {
    use flink_clients::{cli::run_cli, JobStatus, RestClusterClient};
    use flink_cluster::{JobGraphLoader, StandaloneRpcCluster};
    use flink_core::{JobID, OperatorID};
    use flink_state::{load_savepoint, CompletedCheckpointPayload, FsCompletedCheckpointStore};
    use rh_common_fs::{FsPath, LocalFileSystem};
    use std::time::Duration;

    let dir = TestDir::new()?;
    let cluster = StandaloneRpcCluster::bind(
        "127.0.0.1",
        0,
        Duration::from_secs(10),
        Some(dir.0.join("checkpoints")),
        None,
    )
    .await?;
    cluster.start_local_worker(2).await?;
    let rest = cluster.bind_rest("127.0.0.1:0").await?;
    let address = rest.local_addr().to_string();
    let client = RestClusterClient::new(&address)?;

    // Capture native source state, then retain an obsolete operator to make -n observable.
    let mut seed = generic_graph(2)?;
    seed.step_delay_ms = Some(1000);
    let seed_id = client
        .submit_job_graph(&serde_json::to_value(seed).unwrap())
        .await?
        .job_id;
    let saved = client
        .trigger_savepoint(&seed_id.to_string(), dir.0.to_str(), true, false)
        .await?;
    let mut cp = load_savepoint(&LocalFileSystem, &FsPath::new(saved.location))?;
    let old = OperatorID::from_bytes(*seed_id.as_bytes());
    cp.operator_states
        .insert(OperatorID::new(), cp.operator_states[&old].clone());
    let savepoint = dir.0.join("with-obsolete-state");
    FsCompletedCheckpointStore::new(
        Arc::new(LocalFileSystem),
        FsPath::new(dir.0.join("store")),
        seed_id,
        1,
    )?
    .save_savepoint(
        CompletedCheckpointPayload {
            job_id: seed_id,
            checkpoint_id: cp.checkpoint_id,
            timestamp: cp.timestamp,
            completion_timestamp: cp.completion_timestamp,
            operator_states: cp.operator_states,
        },
        &FsPath::new(&savepoint),
    )?;
    let path = dir.0.join("graph.json");
    JobGraphLoader::write_to_file(&path, &generic_graph(1)?)?;
    let base = [
        "run",
        "-m",
        &address,
        "-p",
        "2",
        "-s",
        savepoint.to_str().unwrap(),
        path.to_str().unwrap(),
    ];
    let denied = run_cli(base.into_iter().chain(["-d"])).await;
    assert_eq!(denied.exit_code, 1, "{denied:?}");
    assert!(
        denied.stderr.contains("unmapped operator state"),
        "{denied:?}"
    );
    for detached in [true, false] {
        let id = JobID::new();
        let name = if detached { "detached" } else { "attached" };
        let count = if detached { 1_000_000 } else { 32 };
        let mut args = base.map(String::from).to_vec();
        args.push("-n".into());
        for setting in [
            format!("job.id={id}"),
            format!("job.name={name}"),
            format!("job.target-count={count}"),
            "parallelism.default=1".into(),
            "job.step-delay-ms=5".into(),
            "client.poll-interval-ms=5".into(),
            "client.timeout=15s".into(),
        ] {
            args.extend(["-D".into(), setting]);
        }
        if detached {
            args.push("-d".into());
        }
        let output = run_cli(args).await;
        assert_eq!(output.exit_code, 0, "{output:?}");
        assert!(output.stderr.is_empty());
        assert!(
            output
                .stdout
                .contains(&format!("Submitted job {id} (RUNNING)")),
            "{output:?}"
        );
        let details = client.get_job_details(&id.to_string()).await?;
        assert_eq!(details.jid, id);
        assert_eq!(details.name, name);
        assert_eq!(details.vertices.len(), 2);
        assert!(details.vertices.iter().all(|v| v.parallelism == 2));
        let report = rest.job_report(id).await?;
        assert_eq!(report.restored_from_checkpoint, Some(cp.checkpoint_id));
        assert_eq!(details.state, report.status);
        if detached {
            assert_eq!(details.state, JobStatus::Running);
            assert!(!output.stdout.contains("FINISHED"));
            client.cancel_job(&id.to_string()).await?;
            assert_eq!(rest.job_report(id).await?.status, JobStatus::Canceled);
        } else {
            assert!(output.stdout.contains(&format!("Job {id} is FINISHED")));
            assert_eq!(details.state, JobStatus::Finished);
            assert_eq!(report.outputs, [(0, 528), (1, 528)].into());
        }
    }
    rest.shutdown().await?;
    cluster.shutdown().await
}

// flink-it only depends on the web monitor transitively. Link its public server
// in a tiny host so the native /jobs route isn't intercepted by the v1 session
// submission listener. Keep the HTTP client and all assertions in this test.
#[cfg(test)]
fn web_monitor(dir: &TestDir) -> Result<(ChildGuard, std::net::SocketAddr)> {
    use std::{
        io::{BufRead, BufReader, Write},
        process::{Command, Stdio},
    };
    const TOOLCHAIN: &str = "+1.85.1-x86_64-unknown-linux-gnu";
    const TARGET: &str = "/tmp/flink-m10s3-it-target";
    let build = Command::new("/home/box/.cargo/bin/cargo")
        .args([
            TOOLCHAIN,
            "build",
            "--locked",
            "--lib",
            "-p",
            "flink-runtime-web",
            "--target-dir",
            TARGET,
            "--message-format=json-render-diagnostics",
        ])
        .output()?;
    assert!(
        build.status.success(),
        "{}",
        String::from_utf8_lossy(&build.stderr)
    );
    let binary = dir.0.join("web-monitor");
    let mut compiler = Command::new("/home/box/.cargo/bin/rustc");
    compiler
        .args([TOOLCHAIN, "--edition=2021", "-Dwarnings", "-L"])
        .arg(format!("dependency={TARGET}/debug/deps"));
    for line in build
        .stdout
        .split(|&b| b == b'\n')
        .filter(|l| !l.is_empty())
    {
        let msg: serde_json::Value = serde_json::from_slice(line).unwrap();
        if msg["reason"] == "compiler-artifact" {
            let name = msg["target"]["name"].as_str().unwrap();
            if matches!(name, "flink_runtime_web" | "tokio") {
                let lib = msg["filenames"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter_map(|v| v.as_str())
                    .find(|p| p.ends_with(".rlib"))
                    .unwrap();
                compiler.arg("--extern").arg(format!("{name}={lib}"));
            }
        }
    }
    let mut rustc = ChildGuard(
        compiler
            .arg("-o")
            .arg(&binary)
            .arg("-")
            .stdin(Stdio::piped())
            .spawn()?,
    );
    rustc.0.stdin.take().unwrap().write_all(br#"
        use flink_runtime_web::{InMemoryBackend, WebMonitorServer};
        #[tokio::main(flavor = "current_thread")]
        async fn main() {
            let server = WebMonitorServer::bind("127.0.0.1:0", InMemoryBackend::new(2, 6)).await.unwrap();
            println!("{}", server.local_addr());
            tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new()).unwrap()).await.unwrap();
            server.shutdown().await.unwrap();
        }
    "#)?;
    assert!(rustc.0.wait()?.success());
    let mut server = ChildGuard(
        Command::new(binary)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?,
    );
    let mut address = String::new();
    BufReader::new(server.0.stdout.take().unwrap()).read_line(&mut address)?;
    Ok((server, address.trim().parse().unwrap()))
}

#[cfg(test)]
#[tokio::test]
async fn runtime_web_plan_backpressure_flamegraph_logs_and_spa_e2e() -> Result<()> {
    use serde_json::{json, Value};
    use std::{net::SocketAddr, time::Duration};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    async fn request(addr: SocketAddr, path: &str, payload: &str, mime: &str) -> Result<String> {
        let (method, status) = if payload.is_empty() {
            ("GET", "200 OK")
        } else {
            ("POST", "202 Accepted")
        };
        let mut socket = TcpStream::connect(addr).await?;
        let request = format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{payload}", payload.len());
        socket.write_all(request.as_bytes()).await?;
        let mut response = String::new();
        tokio::time::timeout(
            Duration::from_secs(10),
            socket.read_to_string(&mut response),
        )
        .await
        .expect("HTTP response stalled")?;
        let (headers, body) = response.split_once("\r\n\r\n").unwrap();
        assert_eq!(
            headers.lines().next().unwrap(),
            format!("HTTP/1.1 {status}"),
            "{path}: {body}"
        );
        assert!(headers
            .to_ascii_lowercase()
            .contains(&format!("content-type: {mime}")));
        Ok(body.to_owned())
    }
    async fn get(addr: SocketAddr, path: &str) -> Result<Value> {
        Ok(serde_json::from_str(&request(addr, path, "", "application/json").await?).unwrap())
    }

    let dir = TestDir::new()?;
    let (mut server, addr) = web_monitor(&dir)?;
    let graph = generic_graph(3)?.to_job_graph()?;
    let response = request(
        addr,
        "/jobs",
        &serde_json::to_string(&graph).unwrap(),
        "application/json",
    )
    .await?;
    let submitted: Value = serde_json::from_str(&response).unwrap();
    let id: flink_core::JobID = serde_json::from_value(submitted["jobid"].clone()).unwrap();
    assert_eq!(id, graph.job_id);
    let dag = get(addr, &format!("/jobs/{id}/plan")).await?;
    let plan = &dag["plan"];
    assert_eq!(plan["jid"], id.to_string());
    let nodes = plan["nodes"].as_array().unwrap();
    assert_eq!(nodes.len(), 2);
    for (node, vertex) in nodes.iter().zip(&graph.vertices) {
        assert_eq!(node["id"], vertex.id.to_string());
        assert_eq!(node["operator"], vertex.name);
        assert_eq!(node["parallelism"], 3);
    }
    assert_eq!(nodes[0]["inputs"], json!([]));
    assert_eq!(
        nodes[1]["inputs"],
        json!([{"num":0, "id":graph.vertices[0].id, "ship_strategy":"ALL_TO_ALL", "exchange":"pipelined"}])
    );
    let vertex = format!("/jobs/{id}/vertices/{}", graph.vertices[1].id);
    let bp = get(addr, &format!("{vertex}/backpressure")).await?;
    assert_eq!(bp["status"], "ok");
    assert_eq!(bp["backpressure-level"], "high");
    let tasks = bp["subtasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 3);
    for (i, task) in tasks.iter().enumerate() {
        assert_eq!(task["subtask"], i);
        assert_eq!(task["backpressure-level"], ["ok", "low", "high"][i]);
        assert_eq!(task["ratio"], [0.05, 0.25, 0.75][i]);
        let ratios = ["ratio", "idleRatio", "busyRatio"].map(|key| task[key].as_f64().unwrap());
        assert!(ratios.iter().all(|r| (0.0..=1.0).contains(r)));
        assert!((ratios.iter().sum::<f64>() - 1.0).abs() < 1e-9);
    }
    for (query, kind) in [
        ("", "on_cpu"),
        ("?type=on-cpu", "on_cpu"),
        ("?type=off-cpu", "off_cpu"),
        ("?type=full", "full"),
    ] {
        let sample = get(addr, &format!("{vertex}/flamegraph{query}")).await?;
        assert_eq!(sample["type"], kind);
        assert!(sample["endTimestamp"].as_i64().unwrap() > 0);
        let root = &sample["data"];
        assert_eq!(root["name"], "root");
        let branch = &root["children"][0];
        assert_eq!(branch["name"], "sum");
        let leaves = branch["children"].as_array().unwrap();
        assert_eq!(leaves.len(), if kind == "full" { 2 } else { 1 });
        assert!(leaves
            .iter()
            .all(|l| !l["name"].as_str().unwrap().is_empty() && l["value"].as_u64().unwrap() > 0));
        assert_eq!(
            branch["value"],
            leaves
                .iter()
                .map(|l| l["value"].as_u64().unwrap())
                .sum::<u64>()
        );
        assert_eq!(root["value"], branch["value"]);
    }
    for (path, component) in [
        ("/jobmanager/log", "JobManager"),
        ("/taskmanagers/tm-0/log", "TaskManager tm-0"),
    ] {
        let log = request(addr, path, "", "text/plain").await?;
        assert!(
            log.contains(component) && log.contains(&id.to_string()) && log.contains("RUNNING")
        );
    }
    let html = request(addr, "/", "", "text/html")
        .await?
        .to_ascii_lowercase();
    assert!(html.contains("<html") && html.contains("</html>"));
    drop(server.0.stdin.take());
    assert!(server.0.wait()?.success());
    Ok(())
}
