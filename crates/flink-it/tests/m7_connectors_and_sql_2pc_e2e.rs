//! M7-Step2 connector protocols and checkpoint-driven sink transactions.
mod m7;

use flink_connectors::{KafkaBroker, KafkaTopicPartition};
use flink_core::{
    AttemptNumber, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, JobID, JobVertexID,
    OperatorID, SubtaskIndex,
};
use flink_runtime_control::{
    AcknowledgeCheckpoint, CheckpointCoordinator, CheckpointExecutionPlan, CheckpointIDCounter,
    CommitRequest, Committer, DefaultCheckpointCoordinator, JobStatus,
    StandaloneCheckpointIDCounter, StandaloneCompletedCheckpointStore,
};
use flink_table_api::{
    Column,
    FieldValue::{BigInt, Int, VarChar},
    LogicalType, RowData, Schema, TableEnvironment,
};
use m7::connectors_mock_server::{
    Client, HBaseMockServer, JdbcMockServer, KafkaMockServer, MockServer, Protocol,
};
use rh_common_error::{ErrorCode, Result as FlinkResult, RhError};
use serde_json::{json, Value};
use std::{fs, io, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, runtime::Handle, time::timeout};

type TestResult = Result<(), Box<dyn std::error::Error>>;

// Leave idle sockets open to prove shutdown joins the handlers and releases the port.
async fn shutdown<P: Protocol>(server: MockServer<P>) -> TestResult {
    let addr = server.addr;
    timeout(Duration::from_secs(5), server.shutdown()).await??;
    let _rebound = TcpListener::bind(addr).await?;
    Ok(())
}

async fn rejected(client: &mut Client, request: Value, expected: &str) {
    let error = client.request(request).await.unwrap_err();
    assert_eq!(error.to_string(), expected);
}

async fn init(client: &mut Client, name: &str) -> io::Result<Value> {
    client
        .request(json!({"op": "INIT_PRODUCER", "transactional_id": name}))
        .await
}

fn tx(op: &str, producer: &Value, id: u64) -> Value {
    json!({"op": op, "producer": producer, "tx_id": id})
}

fn produce(producer: &Value, id: u64, partition: u64, values: &[&str]) -> Value {
    json!({
        "op": "PRODUCE_TX", "producer": producer, "tx_id": id,
        "topic": "orders", "partition": partition, "values": values,
    })
}

fn fetch(partition: u64, offset: u64, isolation: &str) -> Value {
    json!({
        "op": "FETCH", "topic": "orders", "partition": partition,
        "offset": offset, "isolation": isolation,
    })
}

#[tokio::test]
async fn kafka_mock_server_enforces_2pc_read_committed_and_epoch_fencing() -> TestResult {
    let server = KafkaMockServer::start().await?;
    let mut writer = Client::connect(server.addr).await?;
    let mut reader = Client::connect(server.addr).await?;
    let producer = init(&mut writer, "sink-0").await?;
    let committed = fetch(0, 0, "read_committed");
    let dirty = fetch(0, 0, "read_uncommitted");
    let first = json!([{"offset": 0, "value": "a"}, {"offset": 1, "value": "b"}]);

    writer.request(tx("BEGIN_TX", &producer, 1)).await?;
    writer
        .request(produce(&producer, 1, 0, &["a", "b"]))
        .await?;
    writer.request(produce(&producer, 1, 1, &["c"])).await?;
    assert_eq!(reader.request(dirty.clone()).await?, first);
    assert_eq!(reader.request(committed.clone()).await?, json!([]));
    let commit = tx("COMMIT_TX", &producer, 1);
    rejected(&mut writer, commit.clone(), "INVALID_TX_STATE").await;
    writer.request(tx("PREPARE_COMMIT", &producer, 1)).await?;
    rejected(
        &mut writer,
        produce(&producer, 1, 0, &["late"]),
        "INVALID_TX_STATE",
    )
    .await;
    server.fail_next_commit();
    rejected(&mut writer, commit.clone(), "TRANSIENT_COMMIT").await;
    for partition in [0, 1] {
        assert_eq!(
            reader
                .request(fetch(partition, 0, "read_committed"))
                .await?,
            json!([])
        );
    }
    assert_eq!(writer.request(commit.clone()).await?, "COMMITTED");
    assert_eq!(writer.request(commit).await?, "ALREADY_COMMITTED");
    assert_eq!(reader.request(committed.clone()).await?, first);
    assert_eq!(
        reader.request(fetch(1, 0, "read_committed")).await?,
        json!([{"offset": 0, "value": "c"}])
    );

    writer.request(tx("BEGIN_TX", &producer, 2)).await?;
    writer
        .request(produce(&producer, 2, 0, &["aborted"]))
        .await?;
    writer.request(tx("PREPARE_COMMIT", &producer, 2)).await?;
    assert_eq!(reader.request(dirty.clone()).await?[2]["value"], "aborted");
    assert_eq!(reader.request(committed.clone()).await?, first);
    writer.request(tx("ABORT_TX", &producer, 2)).await?;
    rejected(
        &mut writer,
        tx("COMMIT_TX", &producer, 2),
        "TRANSACTION_CLOSED",
    )
    .await;
    assert_eq!(reader.request(committed.clone()).await?, first);

    writer.request(tx("BEGIN_TX", &producer, 3)).await?;
    writer
        .request(produce(&producer, 3, 0, &["orphan"]))
        .await?;
    writer.request(tx("PREPARE_COMMIT", &producer, 3)).await?;
    drop(writer);
    let mut replacement = Client::connect(server.addr).await?;
    let next = init(&mut replacement, "sink-0").await?;
    assert_eq!(next["producer_id"], producer["producer_id"]);
    assert_eq!(next["epoch"], producer["epoch"].as_u64().unwrap() + 1);
    replacement.request(tx("BEGIN_TX", &next, 3)).await?;
    rejected(
        &mut reader,
        produce(&producer, 3, 0, &["zombie"]),
        "PRODUCER_FENCED",
    )
    .await;
    rejected(
        &mut reader,
        tx("COMMIT_TX", &producer, 3),
        "PRODUCER_FENCED",
    )
    .await;
    assert_eq!(reader.request(dirty).await?, first);
    replacement
        .request(produce(&next, 3, 0, &["recovered"]))
        .await?;
    replacement.request(tx("PREPARE_COMMIT", &next, 3)).await?;
    replacement.request(tx("COMMIT_TX", &next, 3)).await?;
    assert_eq!(
        reader.request(committed).await?,
        json!([
            {"offset": 0, "value": "a"}, {"offset": 1, "value": "b"}, {"offset": 4, "value": "recovered"}
        ])
    );
    let audit = server.requests();
    let attempts: Vec<_> = audit
        .iter()
        .filter(|r| r.request["op"] == "COMMIT_TX" && r.request["tx_id"] == 1)
        .map(|r| r.error)
        .collect();
    assert_eq!(
        attempts,
        [
            Some("INVALID_TX_STATE"),
            Some("TRANSIENT_COMMIT"),
            None,
            None
        ]
    );
    shutdown(server).await
}

#[tokio::test]
async fn kafka_mock_server_tracks_stable_offsets_and_consumer_groups() -> TestResult {
    let server = KafkaMockServer::start().await?;
    let mut client = Client::connect(server.addr).await?;
    let slow = init(&mut client, "slow").await?;
    let fast = init(&mut client, "fast").await?;
    for (producer, values) in [(&slow, &["pending"][..]), (&fast, &["one", "two"][..])] {
        client.request(tx("BEGIN_TX", producer, 1)).await?;
        client.request(produce(producer, 1, 0, values)).await?;
        client.request(tx("PREPARE_COMMIT", producer, 1)).await?;
    }
    // Matching epoch and transaction sequence alone cannot authorize another producer.
    let mut forged = slow.clone();
    forged["producer_id"] = fast["producer_id"].clone();
    rejected(&mut client, tx("ABORT_TX", &forged, 1), "PRODUCER_FENCED").await;
    client.request(tx("COMMIT_TX", &fast, 1)).await?;
    assert_eq!(
        client.request(fetch(0, 1, "read_committed")).await?,
        json!([])
    );
    assert_eq!(
        client.request(fetch(0, 0, "read_uncommitted")).await?,
        json!([
            {"offset": 0, "value": "pending"}, {"offset": 1, "value": "one"}, {"offset": 2, "value": "two"}
        ])
    );
    client.request(tx("ABORT_TX", &slow, 1)).await?;
    assert_eq!(
        client.request(fetch(0, 0, "read_committed")).await?,
        json!([
            {"offset": 1, "value": "one"}, {"offset": 2, "value": "two"}
        ])
    );

    let offset = |group: &str, partition: u64| {
        json!({
            "op": "FETCH_OFFSET", "group": group, "topic": "orders", "partition": partition
        })
    };
    client
        .request(json!({
            "op": "COMMIT_OFFSET", "group": "g1", "topic": "orders", "partition": 0, "offset": 2
        }))
        .await?;
    let mut resumed = Client::connect(server.addr).await?;
    let start = resumed.request(offset("g1", 0)).await?;
    assert_eq!(start, 2);
    assert_eq!(
        resumed
            .request(fetch(0, start.as_u64().unwrap(), "read_committed"))
            .await?,
        json!([{"offset": 2, "value": "two"}])
    );
    assert!(resumed.request(offset("g2", 0)).await?.is_null());
    assert!(resumed.request(offset("g1", 1)).await?.is_null());
    shutdown(server).await
}

#[tokio::test]
async fn hbase_mock_server_supports_row_cf_crud_and_range_scan() -> TestResult {
    let server = HBaseMockServer::start().await?;
    let mut client = Client::connect(server.addr).await?;
    client
        .request(json!({"op": "CREATE_TABLE", "table": "users"}))
        .await?;
    client
        .request(json!({
            "op": "PUT", "table": "users", "row": "r1", "cf": "profile",
            "qualifier": "name", "timestamp": 20, "value": "Ada"
        }))
        .await?;
    let get_name = json!({
        "op": "GET", "table": "users", "row": "r1", "cf": "profile", "qualifier": "name"
    });
    assert_eq!(client.request(get_name.clone()).await?, json!([20, "Ada"]));

    let cell = |row: &str, value: &str| {
        json!({
            "row": row, "cf": "profile", "qualifier": "name", "timestamp": 10, "value": value
        })
    };
    client
        .request(json!({"op": "BATCH_PUT", "table": "users", "cells": [
            cell("r3", "Eve"), cell("r2", "Grace"), cell("r10", "Lin"), cell("r0", "Bob"),
            cell("r1", "stale"),
            {"row": "r1", "cf": "profile", "qualifier": "city", "timestamp": 21, "value": "Paris"},
            {"row": "r1", "cf": "account", "qualifier": "name", "timestamp": 22, "value": "admin"}
        ]}))
        .await?;
    let get_row = json!({"op": "GET", "table": "users", "row": "r1"});
    let row = json!({
        "profile": {"name": [20, "Ada"], "city": [21, "Paris"]},
        "account": {"name": [22, "admin"]}
    });
    assert_eq!(client.request(get_row.clone()).await?, row);

    let scan = |limit: usize| {
        json!({
            "op": "SCAN", "table": "users", "start_row": "r1", "end_row": "r3", "limit": limit
        })
    };
    let expected = json!([
        {"row": "r1", "cells": row},
        {"row": "r10", "cells": {"profile": {"name": [10, "Lin"]}}},
        {"row": "r2", "cells": {"profile": {"name": [10, "Grace"]}}}
    ]);
    assert_eq!(client.request(scan(10)).await?, expected);
    assert_eq!(
        client.request(scan(2)).await?,
        json!(expected.as_array().unwrap()[..2])
    );
    assert_eq!(client.request(scan(0)).await?, json!([]));

    let mut delete = get_name.clone();
    delete["op"] = json!("DELETE");
    assert_eq!(client.request(delete).await?, true);
    assert!(client.request(get_name).await?.is_null());
    assert_eq!(
        client.request(get_row.clone()).await?,
        json!({
            "profile": {"city": [21, "Paris"]}, "account": {"name": [22, "admin"]}
        })
    );
    client
        .request(json!({"op": "DELETE", "table": "users", "row": "r1"}))
        .await?;
    assert!(client.request(get_row).await?.is_null());
    assert_eq!(
        client.request(scan(10)).await?,
        json!(expected.as_array().unwrap()[1..])
    );
    let audit = server.requests();
    assert_eq!(
        audit.iter().filter(|r| r.request["op"] == "DELETE").count(),
        2
    );
    assert!(audit.iter().all(|r| r.error.is_none()));
    shutdown(server).await
}

#[tokio::test]
async fn jdbc_mock_server_supports_batch_upsert_and_transaction_rollback() -> TestResult {
    let server = JdbcMockServer::start().await?;
    let mut writer = Client::connect(server.addr).await?;
    let mut reader = Client::connect(server.addr).await?;
    writer
        .request(json!({
            "op": "CREATE_TABLE", "table": "items", "primary_key": "id"
        }))
        .await?;
    let insert = |rows: Value| json!({"op": "INSERT_BATCH", "table": "items", "rows": rows});
    let all = json!({"op": "SELECT", "table": "items", "order_by": "id"});
    let initial = json!([{"id": 2, "name": "pear"}, {"id": 10, "name": "apple"}]);
    assert_eq!(writer.request(insert(initial.clone())).await?, 2);
    rejected(
        &mut writer,
        insert(json!([{"id": 1}, {"id": 10}])),
        "DUPLICATE_KEY",
    )
    .await;
    assert_eq!(reader.request(all.clone()).await?, initial);
    writer
        .request(json!({"op": "UPSERT_BATCH", "table": "items", "rows": [
            {"id": 2, "name": "peach", "stock": 5}, {"id": 3, "name": "fig", "stock": 5}
        ]}))
        .await?;
    let filtered =
        json!({"op": "SELECT", "table": "items", "where": {"stock": 5}, "order_by": "name"});
    assert_eq!(
        reader.request(filtered).await?,
        json!([
            {"id": 3, "name": "fig", "stock": 5}, {"id": 2, "name": "peach", "stock": 5}
        ])
    );
    let committed = json!([
        {"id": 2, "name": "peach", "stock": 5}, {"id": 3, "name": "fig", "stock": 5},
        {"id": 10, "name": "apple"}
    ]);
    assert_eq!(reader.request(all.clone()).await?, committed);

    writer.request(json!({"op": "BEGIN"})).await?;
    let new_row = insert(json!([{"id": 4, "name": "plum"}]));
    writer.request(new_row.clone()).await?;
    let by_id = |id: u64| json!({"op": "SELECT", "table": "items", "where": {"id": id}});
    assert_eq!(writer.request(by_id(4)).await?, new_row["rows"]);
    assert_eq!(reader.request(all.clone()).await?, committed);
    writer.request(json!({"op": "ROLLBACK"})).await?;
    assert_eq!(writer.request(all.clone()).await?, committed);
    assert_eq!(reader.request(all).await?, committed);

    // Committing an isolated view must preserve a concurrent auto-commit.
    writer.request(json!({"op": "BEGIN"})).await?;
    writer.request(new_row.clone()).await?;
    reader
        .request(insert(json!([{"id": 5, "name": "kiwi"}])))
        .await?;
    writer.request(json!({"op": "COMMIT"})).await?;
    assert_eq!(reader.request(by_id(4)).await?, new_row["rows"]);
    assert_eq!(
        reader.request(by_id(5)).await?,
        json!([{"id": 5, "name": "kiwi"}])
    );

    // A concurrent INSERT can invalidate a staged key. No earlier statement
    // in the losing transaction may leak into the committed view.
    writer.request(json!({"op": "BEGIN"})).await?;
    writer.request(insert(json!([{"id": 6}]))).await?;
    writer
        .request(insert(json!([{"id": 7, "name": "loser"}])))
        .await?;
    reader
        .request(insert(json!([{"id": 7, "name": "winner"}])))
        .await?;
    rejected(&mut writer, json!({"op": "COMMIT"}), "DUPLICATE_KEY").await;
    assert_eq!(reader.request(by_id(6)).await?, json!([]));
    assert_eq!(
        reader.request(by_id(7)).await?,
        json!([{"id": 7, "name": "winner"}])
    );

    writer.request(json!({"op": "BEGIN"})).await?;
    writer.request(insert(json!([{"id": 6}]))).await?;
    let stats = server.stats();
    let audit = server.requests();
    assert_eq!((stats.opened, stats.active, stats.peak), (2, 2, 2));
    assert_eq!(stats.reused, audit.len() - 2);
    assert!(audit
        .iter()
        .filter(|r| r.request["op"] == "BEGIN")
        .all(|r| r.connection == audit[0].connection));
    writer.close().await?;
    assert_eq!(server.stats().active, 1);
    assert_eq!(reader.request(by_id(6)).await?, json!([]));
    shutdown(server).await
}

// Adapter for the TCP mock's transaction protocol.
struct KafkaCommitter {
    client: Client,
    producer: Value,
}

impl KafkaCommitter {
    fn finish(&mut self, op: &str, id: u64) -> io::Result<Value> {
        // The coordinator dispatches synchronous notifications on spawn_blocking.
        // Wait for the broker's reply before completing the callback.
        Handle::current().block_on(self.client.request(tx(op, &self.producer, id)))
    }
}

// Only notify_checkpoint_complete and notify_checkpoint_aborted drive phase
// two. This single sink uses the checkpoint ID as its transaction sequence.
impl Committer for KafkaCommitter {
    fn commit(&mut self, requests: &mut [&mut dyn CommitRequest]) -> FlinkResult<()> {
        for request in requests {
            if request.transaction_id() != self.producer["transactional_id"] {
                request.fail_fatally("unexpected transactional ID");
                continue;
            }
            match self.finish("COMMIT_TX", request.checkpoint_id()) {
                Ok(status) if status == "COMMITTED" => {}
                Ok(status) if status == "ALREADY_COMMITTED" => request.already_committed(),
                Ok(_) => request.fail_fatally("unexpected commit reply"),
                Err(error) if error.to_string() == "TRANSIENT_COMMIT" => request.retry_later(),
                Err(error) => return Err(error.into()),
            }
        }
        Ok(())
    }

    fn abort_pending(&mut self, checkpoint_id: u64) -> FlinkResult<()> {
        self.finish("ABORT_TX", checkpoint_id)?;
        Ok(())
    }
}

#[tokio::test]
async fn m7s2_baseline_checkpoint_coordinator_2pc_callbacks_with_kafka_mock() -> TestResult {
    let server = KafkaMockServer::start().await?;
    let mut writer = Client::connect(server.addr).await?;
    let mut reader = Client::connect(server.addr).await?;
    let name = "orders-sink-0";
    let producer = init(&mut writer, name).await?;
    let job_id = JobID::new();
    let operator = OperatorID::new();
    let execution_id = ExecutionAttemptID {
        execution_graph_id: ExecutionGraphID::new(),
        execution_vertex_id: ExecutionVertexID {
            job_vertex_id: JobVertexID::new(),
            subtask_index: SubtaskIndex(0),
        },
        attempt_number: AttemptNumber(0),
    };
    let counter = Arc::new(StandaloneCheckpointIDCounter::new());
    let coordinator = DefaultCheckpointCoordinator::new(
        job_id,
        Default::default(),
        CheckpointExecutionPlan {
            tasks_to_ack: vec![execution_id],
            ..Default::default()
        },
        counter.clone(),
        Arc::new(StandaloneCompletedCheckpointStore::new(1)?),
    )?;
    coordinator.register_committer(
        operator,
        Box::new(KafkaCommitter {
            client: Client::connect(server.addr).await?,
            producer: producer.clone(),
        }),
    )?;

    let first = counter.get();
    let committed = fetch(0, 0, "read_committed");
    let visible = json!([{"offset": 0, "value": "paid"}]);
    for (value, complete) in [("paid", true), ("declined", false)] {
        let id = counter.get();
        let trigger = async {
            let result = coordinator.trigger_checkpoint(false).await;
            if complete {
                let saved = result?;
                assert_eq!(saved.checkpoint_id, id);
                assert!(saved.operator_states.contains_key(&operator));
            } else {
                assert_eq!(result.unwrap_err().message, "sink declined");
            }
            Ok::<_, RhError>(())
        };
        let sink = async {
            assert_eq!(coordinator.pending_checkpoint_count(), 1);
            writer.request(tx("BEGIN_TX", &producer, id)).await?;
            writer.request(produce(&producer, id, 0, &[value])).await?;
            writer.request(tx("PREPARE_COMMIT", &producer, id)).await?;
            coordinator.stage_committables(operator, id, [name])?;
            let pending = coordinator.committer_status(operator).unwrap().pending;
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].checkpoint_id, id);
            let dirty = reader.request(fetch(0, 0, "read_uncommitted")).await?;
            assert_eq!(dirty.as_array().unwrap().last().unwrap()["value"], value);
            let before = reader.request(committed.clone()).await?;
            if complete {
                assert_eq!(before, json!([]));
                assert!(
                    coordinator.receive_acknowledge_message(AcknowledgeCheckpoint {
                        job_id,
                        execution_id,
                        checkpoint_id: id,
                        metrics: Default::default(),
                        subtask_state: Default::default(),
                    })?
                );
            } else {
                assert_eq!(before, visible);
                coordinator.receive_decline_message(
                    id,
                    execution_id,
                    RhError::new(ErrorCode::Checkpoint, "sink declined"),
                )?;
            }
            Ok::<_, RhError>(())
        };
        // Poll the trigger first so the checkpoint is open before the writer
        // stages its batch. The trigger resolves after the notification returns.
        timeout(Duration::from_secs(5), async {
            tokio::try_join!(biased; trigger, sink)
        })
        .await??;
        assert_eq!(reader.request(committed.clone()).await?, visible);
        assert_eq!(
            reader.request(fetch(0, 0, "read_uncommitted")).await?,
            visible
        );
        let status = coordinator.committer_status(operator).unwrap();
        assert_eq!(status.committed, 1);
        assert_eq!(status.last_completed_checkpoint, Some(first));
        assert_eq!(status.last_committed_checkpoint, Some(first));
        assert!(status.pending.is_empty());
        assert!(status.fatal_error.is_none());
        if complete {
            assert!(status.last_rollback.is_none());
        } else {
            let rollback = status.last_rollback.unwrap();
            assert_eq!(rollback.checkpoint_id, id);
            assert_eq!(rollback.reason, "sink declined");
            assert!(rollback.rollback_error.is_none());
        }
    }
    assert_eq!(coordinator.failed_checkpoint_count(), 1);
    assert_eq!(
        coordinator
            .latest_completed_checkpoint()
            .unwrap()
            .checkpoint_id,
        first
    );
    let audit = server.requests();
    let phases: Vec<_> = audit
        .iter()
        .filter_map(|r| Some((r.request["op"].as_str()?, r.request["tx_id"].as_u64()?)))
        .collect();
    assert_eq!(
        phases,
        [
            ("BEGIN_TX", first),
            ("PRODUCE_TX", first),
            ("PREPARE_COMMIT", first),
            ("COMMIT_TX", first),
            ("BEGIN_TX", first + 1),
            ("PRODUCE_TX", first + 1),
            ("PREPARE_COMMIT", first + 1),
            ("ABORT_TX", first + 1),
        ]
    );
    coordinator.shutdown(JobStatus::Finished).await?;
    shutdown(server).await
}

struct TestDir(PathBuf);

impl TestDir {
    fn new() -> io::Result<Self> {
        let root = PathBuf::from(env!("CARGO_TARGET_TMPDIR"));
        fs::create_dir_all(&root)?;
        let path = root.join(format!("m7-{}", JobID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn sql_environment() -> FlinkResult<TableEnvironment> {
    let env = TableEnvironment::new();
    let mut registry = env.factory_registry();
    flink_formats::register_builtin_format_factories(&mut registry)?;
    flink_connectors::register_builtin_connector_factories(&mut registry)?;
    Ok(env)
}

fn insert(env: &TableEnvironment, sql: &str, count: i64) -> FlinkResult<()> {
    assert_eq!(
        env.execute_sql(sql)?.rows(),
        [RowData::insert(vec![BigInt(count)])],
        "{sql}"
    );
    Ok(())
}

#[test]
fn sql_datagen_round_trips_filesystem_formats_and_kafka_json() -> TestResult {
    let env = sql_environment()?;
    for (options, missing) in [
        (
            "'connector'='kafka', 'format'='json', 'topic'='events'",
            "properties.bootstrap.servers",
        ),
        (
            "'connector'='filesystem', 'path'='mem://m7/bad', 'format'='json', 'json.typo'='true'",
            "json.typo",
        ),
    ] {
        let error = env
            .execute_sql(&format!("CREATE TABLE events (id INT) WITH ({options})"))
            .unwrap_err();
        assert_eq!(error.code, ErrorCode::Config);
        assert!(error.message.contains(missing), "{error}");
    }
    env.execute_sql(
        "CREATE TABLE generated (id INT NOT NULL, name STRING) WITH (
            'connector'='datagen', 'number-of-rows'='4', 'seed'='3')",
    )?;
    let expected =
        [4, 5, 6].map(|id| RowData::insert(vec![Int(id), VarChar(format!("name-{id}"))]));
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ]);
    let dir = TestDir::new()?;
    for format in ["parquet", "json", "avro", "orc", "protobuf"] {
        let path = dir.0.join(format);
        env.execute_sql(&format!(
            "CREATE TABLE files_{format} (id INT NOT NULL, name STRING) WITH (
                'connector'='filesystem', 'path'='file://{}', 'format'='{format}')",
            path.display()
        ))?;
        insert(
            &env,
            &format!("INSERT INTO files_{format} SELECT id, name FROM generated WHERE id >= 4"),
            3,
        )?;
        assert!(
            fs::read_dir(&path)?.next().transpose()?.is_some(),
            "{format}"
        );
        let result = env.execute_sql(&format!("SELECT * FROM files_{format}"))?;
        assert_eq!(result.schema(), &schema, "{format}");
        assert_eq!(result.rows(), expected, "{format}");
    }

    env.execute_sql(
        "CREATE TABLE events (id INT NOT NULL, name STRING) WITH (
            'connector'='kafka', 'topic'='events', 'properties.bootstrap.servers'='mem://m7-sql',
            'format'='json', 'sink.delivery-guarantee'='exactly-once',
            'properties.group.id'='audit', 'scan.startup.mode'='group-offsets')",
    )?;
    insert(
        &env,
        "INSERT INTO events SELECT * FROM files_parquet WHERE id > 4",
        2,
    )?;
    let records = KafkaBroker::connect("mem://m7-sql")
        .read_committed(&KafkaTopicPartition::new("events", 0), 0)?;
    let payloads = records
        .iter()
        .map(|r| serde_json::from_slice::<Value>(&r.value))
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(
        payloads,
        [
            json!({"id":5,"name":"name-5"}),
            json!({"id":6,"name":"name-6"})
        ]
    );
    assert_eq!(
        env.execute_sql("SELECT * FROM events")?.rows(),
        &expected[1..]
    );
    assert!(env.execute_sql("SELECT * FROM events")?.rows().is_empty());
    Ok(())
}

#[test]
fn sql_hbase_column_families_feed_jdbc_batched_primary_key_upserts() -> TestResult {
    let env = sql_environment()?;
    let options = "'connector'='hbase', 'zookeeper.quorum'='mem://m7',
                   'table-name'='users', 'sink.buffer-flush.max-rows'='2'";
    env.execute_sql(&format!(
        "CREATE TABLE users (id INT, `profile:name` STRING, `account:name` STRING,
            PRIMARY KEY (id) NOT ENFORCED) WITH ({options})"
    ))?;
    // Read the same cells with reversed families and the alternate qualifier separator.
    env.execute_sql(&format!(
        "CREATE TABLE profiles (id INT, `account.name` STRING, `profile.name` STRING,
            PRIMARY KEY (id) NOT ENFORCED) WITH ({options})"
    ))?;
    insert(
        &env,
        "INSERT INTO users VALUES (1, 'Ada', 'admin'), (2, 'Lin', 'guest'), (3, 'Eve', 'staff')",
        3,
    )?;
    let user = |id, name: &str, role: &str| {
        RowData::insert(vec![Int(id), VarChar(name.into()), VarChar(role.into())])
    };
    assert_eq!(
        env.execute_sql("SELECT * FROM profiles WHERE id = 2")?
            .rows(),
        [user(2, "guest", "Lin")]
    );
    env.execute_sql(
        "CREATE TABLE directory (id INT, name STRING, role STRING, PRIMARY KEY (id) NOT ENFORCED)
         WITH ('connector'='jdbc', 'url'='jdbc:mem:m7', 'table-name'='directory',
               'sink.buffer-flush.max-rows'='2', 'pool.max-size'='1')",
    )?;
    insert(
        &env,
        "INSERT INTO directory SELECT id, `profile.name`, `account.name` FROM profiles",
        3,
    )?;
    assert_eq!(
        env.execute_sql("SELECT * FROM directory WHERE id = 2")?
            .rows(),
        [user(2, "Lin", "guest")]
    );
    insert(&env, "INSERT INTO users VALUES (2, '林', 'editor')", 1)?;
    insert(
        &env,
        "INSERT INTO directory SELECT * FROM users WHERE id = 2",
        1,
    )?;
    let expected = [
        user(1, "Ada", "admin"),
        user(2, "林", "editor"),
        user(3, "Eve", "staff"),
    ];
    for table in ["users", "directory"] {
        assert_eq!(
            env.execute_sql(&format!("SELECT * FROM {table}"))?.rows(),
            expected,
            "{table}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn kafka_v2_checkpoint_abort_and_disk_restore_deliver_exactly_once() -> TestResult {
    use flink_connectors::{
        CommitRequest as KafkaRequest, Committer as _, InputStatus, KafkaPartitionSplit,
        KafkaRecord, KafkaSink, KafkaSource, Sink,
    };
    use flink_runtime_control::OperatorCoordinatorCheckpointContext;
    use flink_state::FsCompletedCheckpointStore;
    use flink_streaming_runtime::{
        operators::{CommitterOperator, SinkWriterOperator, SourceOperator, SourceSnapshot},
        StreamElement,
    };
    use rh_common_fs::{FsPath, LocalFileSystem};
    use std::sync::Mutex;

    // Separate brokers let the writer forward complete records, including timestamps.
    let input = KafkaBroker::new();
    let output = KafkaBroker::new();
    let partition = KafkaTopicPartition::new("orders", 0);
    let mut expected = Vec::new();
    for (offset, value) in ["paid", "packed", "shipped", "delivered", "returned"]
        .into_iter()
        .enumerate()
    {
        let mut record = KafkaRecord::new("orders", 0, value);
        record.timestamp = Some(1000 + offset as i64);
        input.append(record.clone())?;
        record.offset = offset as u64;
        expected.push(record);
    }

    let job_id = JobID::new();
    let dir = TestDir::new()?;
    let counter = Arc::new(StandaloneCheckpointIDCounter::new());
    let source_id = OperatorID::new();
    let writer_id = OperatorID::new();
    let committer_id = OperatorID::new();
    let vertex = JobVertexID::new();
    let sink = KafkaSink::new(output.clone());
    for (attempt, checkpoints) in [(0, 1..=2), (1, 3..=3)] {
        let execution_id = ExecutionAttemptID {
            execution_graph_id: ExecutionGraphID::new(),
            execution_vertex_id: ExecutionVertexID {
                job_vertex_id: vertex,
                subtask_index: SubtaskIndex(0),
            },
            attempt_number: AttemptNumber(attempt),
        };
        let store = FsCompletedCheckpointStore::new(
            Arc::new(LocalFileSystem),
            FsPath::new(&dir.0),
            job_id,
            1,
        )?;
        let coordinator = DefaultCheckpointCoordinator::new(
            job_id,
            Default::default(),
            CheckpointExecutionPlan {
                tasks_to_ack: vec![execution_id],
                ..Default::default()
            },
            counter.clone(),
            Arc::new(store),
        )?;
        let source = Arc::new(Mutex::new(SourceOperator::new(
            source_id,
            KafkaSource::new(input.clone(), "orders").with_boundedness(true),
            0,
        )));
        let writer = Arc::new(Mutex::new(SinkWriterOperator::new(
            writer_id,
            sink.create_writer()?,
        )));
        let rollback = sink.create_committer()?.unwrap();
        let committer = Arc::new(Mutex::new(
            CommitterOperator::new(committer_id, sink.create_committer()?.unwrap())
                .with_rollback(move |_, batch| batch.iter().try_for_each(|tx| rollback.abort(tx))),
        ));
        coordinator.register_source_operator(source.clone())?;
        coordinator.register_sink_operators(writer.clone(), committer.clone())?;

        if attempt == 1 {
            let saved = coordinator.latest_completed_checkpoint().unwrap();
            assert_eq!(saved.checkpoint_id, 1);
            assert!(saved.operator_states.contains_key(&writer_id));
            assert!(saved.operator_states.contains_key(&committer_id));
            let bytes = OperatorCoordinatorCheckpointContext::state(&saved, source_id)?.unwrap();
            let snapshot: SourceSnapshot<Vec<KafkaPartitionSplit>, KafkaPartitionSplit> =
                serde_json::from_slice(bytes)?;
            assert_eq!(
                snapshot.assigned_splits,
                [KafkaPartitionSplit::new(partition.clone(), 2, Some(5))]
            );
            coordinator.restore_checkpoint(&saved)?;
            assert_eq!(source.lock().unwrap().last_completed_checkpoint(), Some(1));
            assert_eq!(output.read_committed(&partition, 0)?, expected[..2]);
        }

        for id in checkpoints {
            assert_eq!(counter.get(), id);
            let range = match id {
                1 => 0..2,
                2 => 2..4,
                _ => 2..5,
            };
            for next in &expected[range.clone()] {
                let mut out = vec![];
                assert_eq!(
                    source.lock().unwrap().poll_next(&mut out)?,
                    InputStatus::MoreAvailable
                );
                let [StreamElement::Record(record)] = out.as_slice() else {
                    panic!("expected a single Kafka record");
                };
                assert_eq!(&record.value, next);
                writer.lock().unwrap().write(record)?;
            }

            // Preparation runs on a blocking worker. Hold back the task ACK until
            // the real committer owns the sealed transaction and verify isolation.
            let respond = async {
                let transaction = loop {
                    if let Some(batch) = committer.lock().unwrap().pending().get(&id) {
                        assert_eq!(batch.len(), 1);
                        break batch[0].clone();
                    }
                    tokio::task::yield_now().await;
                };
                assert_eq!(
                    output.read_committed(&partition, 0)?,
                    expected[..range.start]
                );
                if id == 2 {
                    coordinator.receive_decline_message(
                        id,
                        execution_id,
                        RhError::new(ErrorCode::Checkpoint, "injected failure"),
                    )?;
                } else {
                    assert!(
                        coordinator.receive_acknowledge_message(AcknowledgeCheckpoint {
                            job_id,
                            execution_id,
                            checkpoint_id: id,
                            metrics: Default::default(),
                            subtask_state: Default::default(),
                        })?
                    );
                }
                Ok::<_, RhError>(transaction)
            };
            let (result, transaction) = timeout(Duration::from_secs(5), async {
                tokio::join!(coordinator.trigger_checkpoint(false), respond)
            })
            .await?;
            let transaction = transaction?;
            assert!(writer.lock().unwrap().prepared_batch(id).is_none());
            assert!(committer.lock().unwrap().pending().is_empty());
            if id == 2 {
                assert_eq!(result.unwrap_err().message, "injected failure");
                assert_eq!(source.lock().unwrap().last_aborted_checkpoint(), Some(2));
                assert_eq!(
                    coordinator
                        .latest_completed_checkpoint()
                        .unwrap()
                        .checkpoint_id,
                    1
                );
                // A merely hidden prepared transaction would still accept this commit.
                assert!(sink
                    .create_committer()?
                    .unwrap()
                    .commit(&mut [KafkaRequest::new(transaction)])
                    .is_err());
                assert_eq!(output.read_committed(&partition, 0)?, expected[..2]);
            } else {
                assert_eq!(result?.checkpoint_id, id);
                assert_eq!(source.lock().unwrap().last_completed_checkpoint(), Some(id));
                assert_eq!(
                    committer.lock().unwrap().last_committed_checkpoint(),
                    Some(id)
                );
                assert_eq!(output.read_committed(&partition, 0)?, expected[..range.end]);
            }
        }
        if attempt == 0 {
            coordinator.shutdown(JobStatus::Suspended).await?;
        } else {
            assert_eq!(
                source.lock().unwrap().poll_next(&mut vec![])?,
                InputStatus::EndOfInput
            );
            coordinator.shutdown(JobStatus::Finished).await?;
        }
    }
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once() -> TestResult {
    if let Some(role) = std::env::var_os("FLINK_IT_TM_CHILD_ROLE") {
        return multiprocess::task_manager(role == "restore").await;
    }
    let server = KafkaMockServer::start().await?;
    let result = timeout(Duration::from_secs(20), multiprocess::job_manager(&server)).await;
    shutdown(server).await?;
    result?
}

#[cfg(unix)]
mod multiprocess {
    use super::*;
    use flink_connectors::{InputStatus, KafkaPartitionSplit, KafkaSource};
    use flink_state::{
        CheckpointListener, FsCompletedCheckpointStore, OperatorStateHandle, OperatorSubtaskState,
        StreamStateHandle, TaskStateSnapshot,
    };
    use flink_streaming_runtime::{
        operators::{SourceOperator, SourceSnapshot},
        StreamElement,
    };
    use rh_common_fs::{FsPath, LocalFileSystem};
    use std::{
        env,
        os::unix::process::ExitStatusExt,
        process::{Child, Command},
    };
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::TcpStream,
    };

    const TASK: OperatorID = OperatorID::from_bytes([1; 16]);
    const TEST: &str = "kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once";
    type Snapshot = SourceSnapshot<Vec<KafkaPartitionSplit>, KafkaPartitionSplit>;

    // Always reap the worker, including on timeout or assertion failure.
    struct Worker(Child);
    impl Drop for Worker {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    pub(super) async fn task_manager(restore: bool) -> TestResult {
        let addr = env::var("FLINK_IT_BROKER")?;
        let dir = PathBuf::from(env::var_os("FLINK_IT_CHECKPOINTS").unwrap());
        let mut control = TcpStream::connect(env::var("FLINK_IT_CONTROL")?).await?;
        let mut sink = Client::connect(addr.parse()?).await?;
        let broker = KafkaBroker::connect(&format!("tcp://{addr}"));
        let mut source = SourceOperator::new(
            TASK,
            KafkaSource::new(broker, "input").with_boundedness(true),
            0,
        );
        let producer = if restore {
            let store = FsCompletedCheckpointStore::new(
                Arc::new(LocalFileSystem),
                FsPath::new(&dir),
                env::var("FLINK_IT_JOB")?.parse()?,
                1,
            )?;
            let saved = store.latest_checkpoint().unwrap();
            assert_eq!(saved.checkpoint_id, 1);
            let state = &saved.operator_states[&TASK][&SubtaskIndex(0)];
            let StreamStateHandle::File { path, size } = &state.managed_operator_state[0].delegate
            else {
                panic!("expected a disk checkpoint");
            };
            let bytes = fs::read(path.as_path())?;
            assert_eq!(bytes.len() as u64, *size);
            let (snapshot, old_tx): (Snapshot, Value) = serde_json::from_slice(&bytes)?;
            assert_eq!(snapshot.checkpoint_id, saved.checkpoint_id);
            assert_eq!(
                snapshot.assigned_splits,
                [KafkaPartitionSplit::new(
                    KafkaTopicPartition::new("input", 0),
                    3,
                    Some(6),
                )]
            );
            source.restore_state(snapshot)?;
            let old = &old_tx["producer"];
            assert_eq!(old_tx["tx_id"], saved.checkpoint_id);
            let next = init(&mut sink, old["transactional_id"].as_str().unwrap()).await?;
            assert_eq!(next["producer_id"], old["producer_id"]);
            assert_eq!(next["epoch"], old["epoch"].as_u64().unwrap() + 1);
            rejected(&mut sink, tx("COMMIT_TX", old, 2), "PRODUCER_FENCED").await;
            next
        } else {
            init(&mut sink, "orders-sink").await?
        };

        let first = source.last_completed_checkpoint().unwrap_or(0) + 1;
        for id in first..=2 {
            assert_eq!(control.read_u64().await?, id);
            sink.request(tx("BEGIN_TX", &producer, id)).await?;
            for _ in 0..3 {
                let mut out = vec![];
                assert_eq!(source.poll_next(&mut out)?, InputStatus::MoreAvailable);
                let [StreamElement::Record(record)] = out.as_slice() else {
                    panic!("expected one Kafka record");
                };
                let value = std::str::from_utf8(&record.value.value)?;
                sink.request(produce(&producer, id, 0, &[value])).await?;
            }
            sink.request(tx("PREPARE_COMMIT", &producer, id)).await?;
            let commit = tx("COMMIT_TX", &producer, id);
            let checkpoint = dir.join(format!("chk-{id}"));
            fs::create_dir(&checkpoint)?;
            fs::write(
                checkpoint.join("task.json"),
                serde_json::to_vec(&(source.snapshot_state(id)?, &commit))?,
            )?;
            // Ready to ACK. Phase two requires the coordinator's durable completion.
            control.write_u64(id).await?;
            assert_eq!(control.read_u64().await?, id);
            assert_eq!(sink.request(commit).await?, "COMMITTED");
            source.notify_checkpoint_complete(id)?;
        }
        assert_eq!(source.poll_next(&mut vec![])?, InputStatus::EndOfInput);
        Ok(())
    }

    pub(super) async fn job_manager(server: &KafkaMockServer) -> TestResult {
        let mut client = Client::connect(server.addr).await?;
        let input = init(&mut client, "input-writer").await?;
        let values = [
            "paid",
            "packed",
            "shipped",
            "delivered",
            "returned",
            "refunded",
        ];
        for (id, batch) in (1..).zip(values.chunks(3)) {
            client.request(tx("BEGIN_TX", &input, id)).await?;
            let mut request = produce(&input, id, 0, batch);
            request["topic"] = json!("input");
            client.request(request).await?;
            client.request(tx("PREPARE_COMMIT", &input, id)).await?;
            client.request(tx("COMMIT_TX", &input, id)).await?;
        }
        let expected = |offsets: &[u64]| -> Value {
            offsets
                .iter()
                .zip(values)
                .map(|(offset, value)| json!({"offset":offset,"value":value}))
                .collect()
        };
        let dir = TestDir::new()?;
        let job_id = JobID::new();
        let vertex = JobVertexID::new();
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        for attempt in 0..=1 {
            let execution_id = ExecutionAttemptID {
                execution_graph_id: ExecutionGraphID::new(),
                execution_vertex_id: ExecutionVertexID {
                    job_vertex_id: vertex,
                    subtask_index: SubtaskIndex(0),
                },
                attempt_number: AttemptNumber(attempt),
            };
            let store = Arc::new(FsCompletedCheckpointStore::new(
                Arc::new(LocalFileSystem),
                FsPath::new(&dir.0),
                job_id,
                1,
            )?);
            let counter = Arc::new(StandaloneCheckpointIDCounter::new());
            let coordinator = DefaultCheckpointCoordinator::new(
                job_id,
                Default::default(),
                CheckpointExecutionPlan {
                    tasks_to_ack: vec![execution_id],
                    ..Default::default()
                },
                counter.clone(),
                store.clone(),
            )?;
            if attempt == 1 {
                let saved = store.latest_checkpoint().unwrap();
                assert_eq!(saved.checkpoint_id, 1);
                coordinator.restore_checkpoint(&saved)?;
            }
            let mut worker = Worker(
                Command::new(env::current_exe()?)
                    .args(["--exact", TEST, "--nocapture"])
                    .env(
                        "FLINK_IT_TM_CHILD_ROLE",
                        if attempt == 0 { "initial" } else { "restore" },
                    )
                    .env("FLINK_IT_CONTROL", listener.local_addr()?.to_string())
                    .env("FLINK_IT_BROKER", server.addr.to_string())
                    .env("FLINK_IT_JOB", job_id.to_string())
                    .env("FLINK_IT_CHECKPOINTS", &dir.0)
                    .spawn()?,
            );
            let (mut control, _) = listener.accept().await?;
            for id in counter.get()..=2 {
                let crash = attempt == 0 && id == 2;
                let trigger = async {
                    let result = coordinator.trigger_checkpoint(false).await;
                    if crash {
                        assert_eq!(result.unwrap_err().message, "TaskManager SIGKILL");
                    } else {
                        assert_eq!(result?.checkpoint_id, id);
                    }
                    Ok::<_, Box<dyn std::error::Error>>(())
                };
                let respond = async {
                    control.write_u64(id).await?;
                    assert_eq!(control.read_u64().await?, id);
                    if crash {
                        assert_eq!(
                            client.request(fetch(0, 0, "read_committed")).await?,
                            expected(&[0, 1, 2])
                        );
                        assert_eq!(
                            client.request(fetch(0, 0, "read_uncommitted")).await?,
                            expected(&[0, 1, 2, 3, 4, 5])
                        );
                        worker.0.kill()?;
                        assert_eq!(worker.0.wait()?.signal(), Some(9));
                        coordinator.receive_decline_message(
                            id,
                            execution_id,
                            RhError::new(ErrorCode::Checkpoint, "TaskManager SIGKILL"),
                        )?;
                    } else {
                        let path = dir.0.join(format!("chk-{id}/task.json"));
                        let delegate = StreamStateHandle::File {
                            size: fs::metadata(&path)?.len(),
                            path: FsPath::new(path),
                        };
                        let state = OperatorSubtaskState {
                            managed_operator_state: vec![OperatorStateHandle {
                                state_name_to_partition_offsets: Default::default(),
                                delegate,
                            }],
                            ..Default::default()
                        };
                        let mut subtask_state = TaskStateSnapshot::default();
                        subtask_state
                            .subtask_states_by_operator_id
                            .insert(TASK, state);
                        assert!(coordinator.receive_acknowledge_message(
                            AcknowledgeCheckpoint {
                                job_id,
                                execution_id,
                                checkpoint_id: id,
                                metrics: Default::default(),
                                subtask_state,
                            }
                        )?);
                    }
                    Ok::<_, Box<dyn std::error::Error>>(())
                };
                tokio::try_join!(biased; trigger, respond)?;
                if crash {
                    assert_eq!(coordinator.failed_checkpoint_count(), 1);
                    assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, 1);
                    // M9 CheckpointCoordinator automatically cleans up aborted checkpoint dirs on decline.
                    let _ = store.cleanup_aborted_checkpoint(2)?;
                    assert!(!dir.0.join("chk-2").exists());
                } else {
                    control.write_u64(id).await?;
                }
            }
            if attempt == 0 {
                coordinator.shutdown(JobStatus::Suspended).await?;
            } else {
                assert_eq!(control.read(&mut [0]).await?, 0);
                assert_eq!(worker.0.wait()?.code(), Some(0));
                assert_eq!(store.latest_checkpoint().unwrap().checkpoint_id, 2);
                coordinator.shutdown(JobStatus::Finished).await?;
            }
        }
        let reads: Vec<_> = server
            .requests()
            .iter()
            .filter_map(|entry| entry.request["Read"][1].as_u64())
            .collect();
        assert_eq!(reads, [0, 1, 2, 3, 4, 5, 3, 4, 5]);
        // Reserved offsets 3..6 belong to the fenced transaction.
        assert_eq!(
            client.request(fetch(0, 0, "read_committed")).await?,
            expected(&[0, 1, 2, 6, 7, 8])
        );
        Ok(())
    }
}
