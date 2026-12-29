use super::mock_server::{Fault, MockServer};
use super::*;
use crate::{
    register_builtin_connector_factories, CollectingReaderOutput, CommitRequest, CommitStatus,
    Committer, InputStatus, ReaderOutput, Sink, SinkWriter, Source, SourceReader, SourceSplit,
    SplitEnumerator,
};
use flink_table_common::{
    ChangelogMode, Column, DynamicTableFactoryContext, DynamicTableSource, FactoryRegistry,
    FactoryUtil, FieldValue, LogicalType, ObjectIdentifier, RowData, RowKind, Schema,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

fn config(server: &MockServer) -> ElasticsearchConfig {
    ElasticsearchConfig {
        bulk_flush_backoff_delay_ms: 0,
        ..ElasticsearchConfig::new(
            vec![server.host.clone()],
            "events",
            ElasticsearchVersion::V8,
        )
    }
}

fn schema() -> Schema {
    Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ])
}

fn row(id: i32, name: &str) -> RowData {
    RowData::insert(vec![FieldValue::Int(id), FieldValue::VarChar(name.into())])
}

#[test]
fn bulk_wire_actions_and_count_trigger() -> Result<()> {
    let server = MockServer::start(1, Fault::None)?;
    let mut cfg = config(&server);
    cfg.bulk_flush_max_actions = 2;
    cfg.username = Some("Aladdin".into());
    cfg.password = Some("open sesame".into());
    let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
    writer.write(
        &BulkAction::index("1", json!({"id":1,"name":"old\nname"})),
        None,
    )?;
    assert!(server.requests().is_empty());
    writer.write(
        &BulkAction::upsert("2", json!({"id":2,"name":"second"})),
        None,
    )?;
    assert_eq!(server.store.count("events"), 2);
    writer.write(&BulkAction::update("1", json!({"name":"new"})), None)?;
    writer.write(&BulkAction::delete("2"), None)?;
    assert_eq!(server.store.count("events"), 1);
    assert_eq!(
        server.store.get("events", "1"),
        Some(json!({"id":1,"name":"new"}))
    );
    let requests = server.requests();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].path, "/_bulk");
    assert_eq!(
        requests[0].authorization.as_deref(),
        Some("Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==")
    );
    let lines: Vec<Value> = requests
        .iter()
        .flat_map(|r| r.body.lines())
        .map(|s| serde_json::from_str(s).unwrap())
        .collect();
    assert_eq!(
        lines,
        [
            json!({"index":{"_index":"events","_id":"1"}}),
            json!({"id":1,"name":"old\nname"}),
            json!({"update":{"_index":"events","_id":"2"}}),
            json!({"doc":{"id":2,"name":"second"},"doc_as_upsert":true}),
            json!({"update":{"_index":"events","_id":"1"}}),
            json!({"doc":{"name":"new"}}),
            json!({"delete":{"_index":"events","_id":"2"}}),
        ]
    );
    assert_eq!(writer.prepare_commit()?[0].actions, 4);
    Ok(())
}

#[test]
fn index_path_byte_trigger_counts_metadata_utf8_and_newlines() -> Result<()> {
    let server = MockServer::start(1, Fault::None)?;
    let mut cfg = config(&server);
    cfg.bulk_index_in_path = true;
    cfg.bulk_flush_max_actions = 0;
    let body = "{\"index\":{\"_id\":\"1\"}}\n{\"name\":\"雪\"}\n{\"delete\":{\"_id\":\"2\"}}\n";
    cfg.bulk_flush_max_size_bytes = body.len();
    let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
    writer.write(&BulkAction::index("1", json!({"name":"雪"})), None)?;
    assert!(server.requests().is_empty());
    writer.write(&BulkAction::delete("2"), None)?;
    let requests = server.requests();
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].path, "/events/_bulk");
    assert_eq!(requests[0].body, body);
    assert_eq!(writer.prepare_commit()?[0].actions, 2);
    Ok(())
}

#[test]
fn malformed_bulk_responses_cannot_acknowledge_writes() {
    let request = BulkRequest::new(vec![BulkAction::delete("1")]);
    for response in [
        json!({"errors":false}),
        json!({"items":[]}),
        json!({"items":[{"delete":{"status":200}},{"delete":{"status":200}}]}),
        json!({"items":[{"index":{"status":200}}]}),
        json!({"items":[{"delete":{"status":"200"}}]}),
        json!({"items":[{"delete":{"_id":"other","status":200}}]}),
        json!({"took":1,"errors":true,"items":[{"delete":{"_id":"1","status":200}}]}),
    ] {
        assert!(request
            .parse_response(response.to_string().as_bytes())
            .is_err());
    }
    assert!(BulkRequest::new(vec![BulkAction::upsert("", json!({}))])
        .encode_ndjson(None)
        .is_err());
    assert!(BulkRequest::new(vec![BulkAction::index("x", json!(1))])
        .encode_ndjson(None)
        .is_err());
}

#[test]
fn test_real_elasticsearch_bulk_sink_search_source_and_checkpoint_restore() -> Result<()> {
    let Ok(addr) = std::env::var("M17_REAL_ES_ADDR") else {
        return Ok(());
    };

    fn request(cfg: &ElasticsearchConfig, method: &str, path: &str, body: &[u8]) -> Result<Value> {
        let bytes = http::request(cfg, 0, method, path, "application/json", body)?;
        serde_json::from_slice(&bytes).map_err(serialization)
    }

    struct TestIndex<'a>(&'a ElasticsearchConfig);
    impl Drop for TestIndex<'_> {
        fn drop(&mut self) {
            let deleted = request(self.0, "DELETE", &format!("/{}", self.0.index), b"");
            if !std::thread::panicking() {
                assert_eq!(deleted.expect("delete test index")["acknowledged"], true);
            }
        }
    }

    let mut cfg = ElasticsearchConfig::new(
        vec![addr],
        format!("flink-m17-{}", flink_core::OperatorID::new()),
        ElasticsearchVersion::V8,
    );
    cfg.bulk_flush_max_actions = 8;
    cfg.scan_fetch_size = 2;
    let root = request(&cfg, "GET", "/", b"")?;
    let cluster = root["cluster_name"].as_str().expect("cluster_name");
    let version = root["version"]["number"].as_str().expect("version.number");
    println!("Elasticsearch cluster_name={cluster} version.number={version}");
    assert_eq!(version, "8.17.0");

    // A third offset page would exceed this window. The full scan must use search_after.
    let mapping = json!({
        "settings": {"number_of_shards": 1, "number_of_replicas": 0, "max_result_window": 4},
        "mappings": {
            "dynamic": "strict",
            "properties": {"id": {"type": "integer"}, "name": {"type": "keyword"}}
        }
    });
    let path = format!("/{}", cfg.index);
    let created = request(&cfg, "PUT", &path, mapping.to_string().as_bytes())?;
    let _cleanup = TestIndex(&cfg);
    assert_eq!(created["acknowledged"], true);
    let refresh = || -> Result<()> {
        let result = request(&cfg, "POST", &format!("{path}/_refresh"), b"")?;
        assert_eq!(result["_shards"]["failed"], 0);
        Ok(())
    };

    let sink = ElasticsearchSink::new(cfg.clone())?;
    let mut writer = sink.create_writer()?;
    for id in (1..=8).rev() {
        writer.write(
            &BulkAction::index(id.to_string(), json!({"id":id,"name":format!("row-{id}")})),
            None,
        )?;
    }
    writer.write(&BulkAction::update("2", json!({"name":"雪\n二"})), None)?;
    writer.write(&BulkAction::upsert("4", json!({"name":"updated"})), None)?;
    writer.write(&BulkAction::upsert("9", json!({"id":9,"name":"new"})), None)?;
    writer.write(&BulkAction::delete("3"), None)?;

    // Only the first batch is visible. Exercise the default _doc scan at the window limit.
    refresh()?;
    let mut before = cfg.clone();
    before.query = json!({"range":{"id":{"lte":4}}});
    let mut rows = ElasticsearchSource::new(before, schema())?.scan_rows()?;
    rows.sort_by_key(|r| r.fields[0].as_i64());
    assert_eq!(rows, [1, 2, 3, 4].map(|id| row(id, &format!("row-{id}"))));

    writer.flush(false)?;
    refresh()?;
    let source = ElasticsearchSource::new(cfg.clone(), schema())?.with_search_after("id")?;
    let expected = [
        row(1, "row-1"),
        row(2, "雪\n二"),
        row(4, "updated"),
        row(5, "row-5"),
        row(6, "row-6"),
        row(7, "row-7"),
        row(8, "row-8"),
        row(9, "new"),
    ];
    assert_eq!(source.scan_rows()?, expected);
    let mut receipts = writer.prepare_commit()?;
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].actions, 12);
    let mut requests = [CommitRequest::new(receipts.remove(0))];
    sink.create_committer()?.unwrap().commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::Committed);
    assert!(writer.prepare_commit()?.is_empty());
    writer.close()?;

    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let mut out = CollectingReaderOutput::new();
    for _ in 0..3 {
        assert_eq!(reader.poll_next(&mut out)?, InputStatus::MoreAvailable);
    }
    // The second page also contains id=5, which has not been accepted yet.
    assert!(reader.poll_next(&mut RejectOutput).is_err());
    let splits = reader.snapshot_state(1)?;
    assert_eq!(splits.len(), 1);
    assert_eq!(splits[0].from, 3);
    assert_eq!(splits[0].search_after, Some(vec![json!(4)]));
    let checkpoint = serde_json::to_vec(&splits).unwrap();
    reader.close()?;

    let source = ElasticsearchSource::new(cfg.clone(), schema())?.with_search_after("id")?;
    let mut restored = source.restore(serde_json::from_slice(&checkpoint).unwrap())?;
    restored.notify_no_more_splits()?;
    for _ in 3..expected.len() {
        assert_eq!(restored.poll_next(&mut out)?, InputStatus::MoreAvailable);
    }
    assert_eq!(restored.poll_next(&mut out)?, InputStatus::EndOfInput);
    assert!(restored.snapshot_state(2)?.is_empty());
    restored.close()?;
    let actual: Vec<_> = out.records.into_iter().map(|r| r.value).collect();
    assert_eq!(actual, expected);

    // Elasticsearch returns HTTP 200 even when an individual update fails.
    let mut failed = sink.create_writer()?;
    failed.write(&BulkAction::update("missing", json!({"name":"bad"})), None)?;
    let error = failed.flush(false).unwrap_err();
    assert!(error.message.contains("document_missing_exception"));
    Ok(())
}

fn write_three(writer: &mut ElasticsearchSinkWriter) -> Result<()> {
    for id in 1..=3 {
        writer.write(&BulkAction::index(id.to_string(), json!({"id":id})), None)?;
    }
    Ok(())
}

#[test]
fn retry_503_and_only_rejected_items() -> Result<()> {
    for fault in [Fault::Unavailable(2), Fault::RejectFirstItem(2)] {
        let server = MockServer::start(1, fault)?;
        let mut cfg = config(&server);
        cfg.bulk_flush_backoff_max_retries = 2;
        let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
        write_three(&mut writer)?;
        writer.flush(false)?;
        assert_eq!(writer.prepare_commit()?[0].actions, 3);
        assert_eq!(server.store.count("events"), 3);
        let requests = server.requests();
        assert_eq!(requests.len(), 3);
        let first = &requests[0].body;
        let retry = if matches!(fault, Fault::RejectFirstItem(_)) {
            first.lines().take(2).collect::<Vec<_>>().join("\n") + "\n"
        } else {
            first.clone()
        };
        assert_eq!(requests[1].body, retry);
        assert_eq!(requests[2].body, retry);
    }
    Ok(())
}

#[test]
fn a_rejected_old_value_cannot_overwrite_a_later_value_for_the_same_id() -> Result<()> {
    let server = MockServer::start(1, Fault::RejectFirstItem(1))?;
    let mut cfg = config(&server);
    cfg.bulk_flush_max_actions = 3;
    let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
    writer.write(&BulkAction::index("1", json!({"name":"old"})), None)?;
    writer.write(&BulkAction::insert(json!({"name":"other"})), None)?;
    assert!(server.requests().is_empty());
    writer.write(&BulkAction::upsert("1", json!({"name":"new"})), None)?;
    assert_eq!(server.store.get("events", "1"), Some(json!({"name":"new"})));
    assert_eq!(server.store.count("events"), 2);
    assert_eq!(writer.prepare_commit()?[0].actions, 3);
    Ok(())
}

#[test]
fn permanent_item_errors_are_not_retried_or_counted_as_acknowledged() -> Result<()> {
    let server = MockServer::start(1, Fault::None)?;
    for handler in [
        ElasticsearchFailureHandler::Fail,
        ElasticsearchFailureHandler::Ignore,
    ] {
        let mut cfg = config(&server);
        cfg.failure_handler = handler;
        let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
        writer.write(&BulkAction::index("1", json!({"id":1})), None)?;
        writer.write(&BulkAction::update("missing", json!({"id":2})), None)?;
        let result = writer.prepare_commit();
        if handler == ElasticsearchFailureHandler::Fail {
            assert!(result
                .unwrap_err()
                .message
                .contains("document_missing_exception"));
        } else {
            assert_eq!(result?[0].actions, 1);
        }
    }
    assert_eq!(server.requests().len(), 2);
    assert_eq!(server.store.count("events"), 1);
    Ok(())
}

#[test]
fn exhausted_retries_preserve_only_unacknowledged_actions() -> Result<()> {
    for fault in [Fault::Unavailable(2), Fault::RejectFirstItem(2)] {
        let server = MockServer::start(1, fault)?;
        let mut cfg = config(&server);
        cfg.bulk_flush_backoff_max_retries = 1;
        let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
        write_three(&mut writer)?;
        let error: RhError = writer.prepare_commit().unwrap_err();
        let partial = matches!(fault, Fault::RejectFirstItem(_));
        assert!(error.message.contains(if partial { "429" } else { "503" }));
        assert_eq!(server.requests().len(), 2);
        assert_eq!(server.store.count("events"), if partial { 2 } else { 0 });
        assert_eq!(writer.prepare_commit()?[0].actions, 3);
        assert_eq!(
            server.requests()[2].body.lines().count(),
            if partial { 2 } else { 6 }
        );
        assert_eq!(server.store.count("events"), 3);
    }
    Ok(())
}

#[test]
fn checkpoint_waits_for_acknowledgement_and_commit_is_idempotent() -> Result<()> {
    let server = MockServer::start(1, Fault::None)?;
    let sink = ElasticsearchSink::new(config(&server))?;
    let mut writer = sink.create_writer()?;
    writer.write(&BulkAction::insert(json!({"name":"one"})), None)?;
    assert_eq!(server.store.count("events"), 0);
    writer.flush(false)?;
    assert_eq!(server.store.count("events"), 1);
    let mut requests = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert_eq!(requests[0].committable.actions, 1);
    let mut committer = sink.create_committer()?.unwrap();
    committer.commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::Committed);
    committer.commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::AlreadyCommitted);
    assert!(writer.prepare_commit()?.is_empty());
    assert_eq!(server.requests().len(), 1);

    writer.write(&BulkAction::insert(json!({"name":"two"})), None)?;
    assert_eq!(writer.prepare_commit()?[0].actions, 1);
    assert_eq!(server.store.count("events"), 2);

    let mut cfg = config(&server);
    cfg.flush_on_checkpoint = false;
    let mut writer = ElasticsearchSink::new(cfg)?.create_writer()?;
    writer.write(&BulkAction::delete("missing"), None)?;
    writer.flush(false)?;
    assert!(writer.prepare_commit()?.is_empty());
    assert_eq!(server.requests().len(), 2);
    writer.flush(true)?;
    assert_eq!(writer.prepare_commit()?[0].actions, 1);
    writer.close()?;
    assert!(writer.write(&BulkAction::delete("1"), None).is_err());
    assert_eq!(server.requests().len(), 3);
    Ok(())
}

#[test]
fn idle_interval_flush_and_in_process_query() -> Result<()> {
    let store = ElasticsearchStore::new();
    let cfg = ElasticsearchConfig {
        index: "events".into(),
        query: json!({"term":{"name":"Ada"}}),
        bulk_flush_interval_ms: 5,
        ..Default::default()
    };
    let sink = ElasticsearchSink::with_store(cfg.clone(), store.clone())?;
    let mut writer = sink.create_writer()?;
    writer.write(&BulkAction::upsert("1", json!({"id":1,"name":"Ada"})), None)?;
    let end = Instant::now() + Duration::from_secs(3);
    while store.count("events") == 0 {
        assert!(Instant::now() < end, "idle writer did not flush");
        std::thread::sleep(Duration::from_millis(2));
    }
    writer.write(&BulkAction::index("2", json!({"id":2,"name":"Ben"})), None)?;
    writer.close()?;
    assert_eq!(store.count("events"), 2);
    assert_eq!(
        ElasticsearchSource::with_store(cfg, schema(), store)?.scan_rows()?,
        [row(1, "Ada")]
    );
    Ok(())
}

struct RejectOutput;

impl ReaderOutput<RowData> for RejectOutput {
    fn collect(&mut self, _: RowData, _: Option<i64>) -> Result<()> {
        Err(RhError::new(
            ErrorCode::Backpressure,
            "downstream unavailable",
        ))
    }
}

#[test]
fn search_by_shard_and_term_restores_reader_and_enumerator_mid_page() -> Result<()> {
    let server = MockServer::start(2, Fault::None)?;
    let mut cfg = config(&server);
    cfg.scan_fetch_size = 2;
    cfg.scan_shards = 2;
    cfg.query = json!({"term":{"active":true}});
    let mut writer = ElasticsearchSink::new(cfg.clone())?.create_writer()?;
    for id in 0..10 {
        writer.write(
            &BulkAction::index(
                id.to_string(),
                json!({"id":id,"name":"row","active":id%3!=0}),
            ),
            None,
        )?;
    }
    writer.flush(true)?;
    let source = ElasticsearchSource::new(cfg, schema())?;
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    let mut out = CollectingReaderOutput::new();
    assert_eq!(reader.poll_next(&mut out)?, InputStatus::NothingAvailable);
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    assert!(reader.poll_next(&mut RejectOutput).is_err());
    assert_eq!(reader.snapshot_state(0)?[0].from, 0);
    assert_eq!(reader.poll_next(&mut out)?, InputStatus::MoreAvailable);
    let splits = reader.snapshot_state(1)?;
    assert_eq!(splits[0].from, 1);
    assert_eq!(splits[0].split_id(), "events-0");
    let remaining = enumerator.snapshot_state(1)?;
    assert_eq!(remaining.len(), 1);
    assert_eq!(remaining[0].shard_id, 1);
    let state = serde_json::to_vec(&splits).unwrap();
    reader.close()?;

    let mut reader = source.restore(serde_json::from_slice(&state).unwrap())?;
    let mut enumerator = source.restore_enumerator(remaining)?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    while reader.poll_next(&mut out)? == InputStatus::MoreAvailable {}
    assert_eq!(reader.poll_next(&mut out)?, InputStatus::EndOfInput);
    assert!(reader.snapshot_state(2)?.is_empty());
    let mut rows: Vec<_> = out.records.into_iter().map(|r| r.value).collect();
    rows.sort_by_key(|r| r.fields[0].as_i64());
    assert_eq!(rows, [1, 2, 4, 5, 7, 8].map(|i| row(i, "row")));
    let requests = server.requests();
    assert!(requests[1]
        .path
        .starts_with("/events/_search?preference=_shards:0"));
    assert!(requests
        .iter()
        .any(|r| r.path.starts_with("/events/_search?preference=_shards:1")));
    let resumed: Value = serde_json::from_str(&requests[2].body).unwrap();
    assert_eq!(resumed["from"], 1);
    assert_eq!(resumed["size"], 2);
    assert_eq!(resumed["query"], json!({"term":{"active":true}}));
    Ok(())
}

#[test]
fn scroll_recovery_handles_a_cursor_advanced_after_the_checkpoint() -> Result<()> {
    let server = MockServer::start(1, Fault::None)?;
    let mut cfg = config(&server);
    cfg.scan_scroll = true;
    cfg.scan_fetch_size = 2;
    let mut writer = ElasticsearchSink::new(cfg.clone())?.create_writer()?;
    write_three(&mut writer)?;
    writer.flush(true)?;
    let source = ElasticsearchSource::new(cfg, schema())?;
    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let mut out = CollectingReaderOutput::new();
    reader.poll_next(&mut out)?;
    let state = reader.snapshot_state(1)?;
    assert_eq!(state[0].scroll_id.as_deref(), Some("cursor-0"));
    let mut later = CollectingReaderOutput::new();
    reader.poll_next(&mut later)?;
    reader.poll_next(&mut later)?;
    assert_eq!(later.records.len(), 2);
    let mut restored = source.restore(state)?;
    restored.notify_no_more_splits()?;
    while restored.poll_next(&mut out)? == InputStatus::MoreAvailable {}
    assert_eq!(
        out.records
            .into_iter()
            .map(|record| record.value.fields[0].clone())
            .collect::<Vec<_>>(),
        [1, 2, 3].map(FieldValue::Int)
    );
    assert!(server
        .requests()
        .iter()
        .any(|r| r.path == "/_search/scroll"));
    Ok(())
}

fn registry() -> Result<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    register_builtin_connector_factories(&mut registry)?;
    Ok(registry)
}

fn context(connector: &str, host: &str) -> Result<DynamicTableFactoryContext> {
    let ddl = FactoryUtil::parse_create_table_with_options(&format!(
        "CREATE TABLE events (tenant STRING, id INT, name STRING NOT NULL,
          PRIMARY KEY (tenant, id) NOT ENFORCED) WITH (
          'connector'='{connector}', 'hosts'='{host}', 'index'='events',
          'sink.bulk-flush.max-actions'='2', 'sink.bulk-flush.max-size'='2 MB',
          'sink.bulk-flush.interval'='5 s','sink.bulk-flush.back-off.max-retries'='2',
          'sink.bulk-flush.back-off.delay'='1 ms','sink.flush-on-checkpoint'='true',
          'key-delimiter'='::','scan.fetch-size'='1',
          'username'='user','password'='pass')"
    ))?;
    Ok(DynamicTableFactoryContext::new(
        ObjectIdentifier::new("cat", "db", "events"),
        ddl.into_catalog_table(),
    ))
}

#[test]
fn sql_factories_round_trip_both_versions_and_composite_keys() -> Result<()> {
    let registry = registry()?;
    for version in [ElasticsearchVersion::V7, ElasticsearchVersion::V8] {
        let server = MockServer::start(1, Fault::None)?;
        let connector = version.identifier();
        let c = context(connector, &server.host)?;
        let cfg = ElasticsearchDynamicTableFactory::new(version).config(&c)?;
        assert_eq!(cfg.version, version);
        assert_eq!(cfg.bulk_flush_interval_ms, 5000);
        assert_eq!(cfg.bulk_flush_backoff_delay_ms, 1);
        assert_eq!(cfg.bulk_flush_max_size_bytes, 2 * 1024 * 1024);
        let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
        let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
        assert_eq!(sink.as_summary_string(), connector);
        assert_eq!(source.as_summary_string(), connector);
        assert_eq!(
            sink.changelog_mode(&ChangelogMode::all()),
            ChangelogMode::upsert()
        );
        let event = |id, name: &str| {
            RowData::insert(vec![
                FieldValue::VarChar("east".into()),
                FieldValue::Int(id),
                FieldValue::VarChar(name.into()),
            ])
        };
        let mut update = event(1, "new");
        update.kind = RowKind::UpdateAfter;
        let mut delete = event(2, "old");
        delete.kind = RowKind::Delete;
        delete.fields[2] = FieldValue::Null;
        assert_eq!(
            sink.write_rows(&[event(1, "old"), event(2, "two"), update, delete])?,
            4
        );
        assert_eq!(
            server.store.get("events", "east::1").unwrap()["name"],
            "new"
        );
        assert_eq!(source.scan_rows()?, [event(1, "new")]);
        let requests = server.requests();
        assert_eq!(requests.len(), 3, "the exact full page ended the scan");
        assert_eq!(requests[2].path, "/events/_search");
        assert!(requests
            .iter()
            .all(|r| r.authorization.as_deref() == Some("Basic dXNlcjpwYXNz")));
    }
    Ok(())
}

#[test]
fn memory_factory_without_primary_key_is_insert_only() -> Result<()> {
    let registry = registry()?;
    let mut c = context("elasticsearch-7", "mem://local")?;
    c.catalog_table.schema = schema();
    let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
    assert_eq!(
        sink.changelog_mode(&ChangelogMode::all()),
        ChangelogMode::insert_only()
    );
    let events = [row(1, "one"), row(1, "two")];
    assert_eq!(sink.write_rows(&events)?, 2);
    assert_eq!(
        FactoryUtil::create_dynamic_table_source(&registry, &c)?.scan_rows()?,
        events
    );
    let mut update = row(1, "bad");
    update.kind = RowKind::UpdateAfter;
    assert!(sink.write_rows(&[update]).is_err());
    Ok(())
}

#[test]
fn invalid_options_fail_for_both_roles_before_connecting() -> Result<()> {
    let registry = registry()?;
    let original = context("elasticsearch-8", "http://127.0.0.1:9200")?;
    for (key, value) in [
        ("hosts", None),
        ("index", None),
        ("hosts", Some("bad")),
        ("hosts", Some("http://localhost:9200;")),
        ("hosts", Some("http://host:65536")),
        ("hosts", Some("http://host:9200\r\nX: bad")),
        ("index", Some("")),
        ("index", Some("a/b")),
        ("index", Some("BadName")),
        ("sink.bulk-flush.max-actions", Some("-1")),
        ("sink.bulk-flush.max-size", Some("3 puppies")),
        ("sink.bulk-flush.max-size", Some("18446744073709551615gb")),
        ("sink.bulk-flush.interval", Some("-1s")),
        ("sink.bulk-flush.back-off.max-retries", Some("-1")),
        ("sink.bulk-flush.back-off.delay", Some("1MB")),
        ("sink.flush-on-checkpoint", Some("nope")),
        ("username", None),
        ("password", None),
        ("username", Some("")),
        ("key-delimiter", Some("")),
        ("scan.fetch-size", Some("0")),
        ("scan.shards", Some("0")),
        ("scan.query", Some("null")),
        ("failure-handler", Some("unknown")),
        ("unsupported", Some("value")),
    ] {
        let mut c = original.clone();
        if let Some(value) = value {
            c.catalog_table.options.insert(key.into(), value.into());
        } else {
            c.catalog_table.options.remove(key);
        }
        assert!(
            FactoryUtil::create_dynamic_table_sink(&registry, &c).is_err(),
            "{key}"
        );
        assert!(
            FactoryUtil::create_dynamic_table_source(&registry, &c).is_err(),
            "{key}"
        );
    }
    Ok(())
}
