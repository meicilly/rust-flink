use super::*;
use crate::{
    register_builtin_connector_factories, Boundedness, CollectingReaderOutput, CommitRequest,
    CommitStatus, Committer, InputStatus, ReaderOutput, Sink, SinkWriter, Source, SourceReader,
    SourceSplit, SplitAssignment, SplitEnumerator,
};
use flink_table_common::{
    ChangelogMode, Column, DynamicTableFactoryContext, FactoryRegistry, FactoryUtil, FieldValue,
    LogicalType, ObjectIdentifier, RowData, RowKind, Schema,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

fn config(uri: &str) -> MongoConfig {
    MongoConfig::new(uri, "db", "events")
        .with_fetch_size(2)
        .with_partition_record_size(4)
        .with_retry_backoff_ms(0)
}

fn event(id: i32) -> Value {
    json!({"_id":id, "name":format!("event-{id}"), "nested":{"group":id%3,"extra":true}})
}

fn seed(store: &MongoStore, count: i32) -> Result<()> {
    store.insert_many("db", "events", (0..count).rev().map(event))?;
    Ok(())
}

fn finish(
    reader: &mut MongoReader,
    enumerator: &mut impl SplitEnumerator<Split = MongoPartitionSplit>,
    output: &mut CollectingReaderOutput<Value>,
) -> Result<()> {
    loop {
        match reader.poll_next(output)? {
            InputStatus::MoreAvailable => (),
            InputStatus::NothingAvailable => {
                enumerator.handle_split_request(0)?.assign_to(reader)?
            }
            InputStatus::EndOfInput => return Ok(()),
        }
    }
}

fn values(output: CollectingReaderOutput<Value>) -> Vec<Value> {
    output
        .records
        .into_iter()
        .map(|record| record.value)
        .collect()
}

fn scan(source: &MongoSource) -> Result<Vec<Value>> {
    let mut out = CollectingReaderOutput::new();
    finish(
        &mut source.create_reader()?,
        &mut source.create_enumerator()?,
        &mut out,
    )?;
    Ok(values(out))
}

const STRATEGIES: [MongoPartitionStrategy; 5] = [
    MongoPartitionStrategy::Single,
    MongoPartitionStrategy::Sample,
    MongoPartitionStrategy::SplitVector,
    MongoPartitionStrategy::Sharded,
    MongoPartitionStrategy::Pagination,
];

#[test]
fn partition_strategies_cover_every_match_once_in_both_transports() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    seed(&server.store, 17)?;
    server.store.set_shard_chunks(
        "db",
        "events",
        vec![
            MongoShardChunk::new("east", None, Some(json!(5))),
            MongoShardChunk::new("west", Some(json!(5)), Some(json!(13))),
            MongoShardChunk::new("south", Some(json!(13)), None),
        ],
    );
    let expected: Vec<_> = (0..17).filter(|i| i % 3 != 1).map(event).collect();
    for strategy in STRATEGIES {
        let c = config(&server.uri)
            .with_partition_strategy(strategy)
            .with_partition_samples(2)
            .with_filter(json!({"nested.group":{"$ne":1}}));
        for source in [
            MongoSource::with_store(c.clone(), server.store.clone())?,
            MongoSource::new(c)?,
        ] {
            assert_eq!(source.boundedness(), Boundedness::Bounded);
            let splits = source.create_enumerator()?.snapshot_state(1)?;
            let count = match strategy {
                MongoPartitionStrategy::Single => 1,
                MongoPartitionStrategy::Sample | MongoPartitionStrategy::SplitVector => 5,
                MongoPartitionStrategy::Sharded | MongoPartitionStrategy::Pagination => 3,
            };
            assert_eq!(splits.len(), count);
            if strategy == MongoPartitionStrategy::Pagination {
                assert_eq!(splits[1].skip, 4);
                assert_eq!(splits[1].limit, Some(4));
                assert_eq!(splits[2].skip, 8);
            } else {
                assert!(splits.first().unwrap().min_key.is_none());
                assert!(splits.last().unwrap().max_key.is_none());
                for pair in splits.windows(2) {
                    assert_eq!(pair[0].max_key, pair[1].min_key);
                    assert_ne!(pair[0].split_id(), pair[1].split_id());
                }
            }
            if strategy == MongoPartitionStrategy::Sharded {
                assert_eq!(splits[1].min_key, Some(json!(5)));
                assert_eq!(splits[1].max_key, Some(json!(13)));
                assert!(splits[1].split_id().contains("west"));
            }
            assert_eq!(scan(&source)?, expected, "{strategy:?}");
            assert_eq!(server.store.active_cursors(), 0);
        }
    }
    Ok(())
}

#[test]
fn empty_collections_and_empty_ranges_terminate() -> Result<()> {
    let store = MongoStore::new();
    for strategy in STRATEGIES {
        let c = config("").with_partition_strategy(strategy);
        assert!(scan(&MongoSource::with_store(c, store.clone())?)?.is_empty());
    }
    seed(&store, 12)?;
    let c = config("")
        .with_partition_strategy(MongoPartitionStrategy::SplitVector)
        .with_filter(json!({"_id":{"$in":[0,11]}}));
    assert_eq!(
        scan(&MongoSource::with_store(c, store)?)?,
        [event(0), event(11)]
    );
    Ok(())
}

#[test]
fn loopback_ping_find_get_more_push_down_filter_and_projection() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    seed(&server.store, 13)?;
    server.require_auth("reader", "secret");
    assert!(MongoSource::new(config(&server.uri))?.ping().is_err());
    let uri = server.uri.replace("mongodb://", "mongodb://reader:secret@");
    let filter = json!({"$and":[{"_id":{"$gte":2,"$lt":12}},{"nested.group":{"$in":[0,2]}}]});
    let source = MongoSource::new(
        config(&uri)
            .with_filter(filter.clone())
            .with_projection(vec!["name".into(), "nested.group".into()]),
    )?;
    source.ping()?;
    let expected: Vec<_> = (2..12)
        .filter(|i| i % 3 != 1)
        .map(|i| json!({"name":format!("event-{i}"),"nested":{"group":i%3}}))
        .collect();
    assert_eq!(scan(&source)?, expected);
    let commands = server.commands();
    assert!(commands
        .iter()
        .all(|c| c.database == "db" && c.body.get("$auth").is_none()));
    assert_eq!(commands[1].name, "ping");
    assert_eq!(commands[2].name, "planSplits");
    assert_eq!(commands[3].name, "find");
    assert_eq!(commands[3].body["filter"], filter);
    assert_eq!(
        commands[3].body["projection"],
        json!(["name", "nested.group"])
    );
    assert_eq!(commands[3].body["sort"], json!({"_id":1}));
    assert_eq!(commands.len(), 7);
    for cmd in &commands[4..] {
        assert_eq!(cmd.name, "getMore");
        assert_eq!(cmd.body["collection"], "events");
        assert_eq!(cmd.body["batchSize"], 2);
        assert!(cmd.body["getMore"].as_u64().unwrap() > 0);
    }
    assert_eq!(server.store.active_cursors(), 0);
    Ok(())
}

struct Reject;
impl ReaderOutput<Value> for Reject {
    fn collect(&mut self, _: Value, _: Option<i64>) -> Result<()> {
        Err(RhError::new(ErrorCode::Backpressure, "downstream busy"))
    }
}

#[test]
fn serialized_checkpoint_restores_unassigned_and_partly_read_splits_after_crash() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    seed(&server.store, 19)?;
    for strategy in STRATEGIES {
        let c = config(&server.uri)
            .with_partition_strategy(strategy)
            .with_filter(json!({"_id":{"$gte":1}}))
            .with_projection(vec!["name".into()]);
        let source = MongoSource::new(c)?;
        let mut enumerator = source.create_enumerator()?;
        let mut reader = source.create_reader()?;
        let mut output = CollectingReaderOutput::new();
        assert_eq!(
            reader.poll_next(&mut output)?,
            InputStatus::NothingAvailable
        );
        enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
        if strategy != MongoPartitionStrategy::Single {
            enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
        }
        assert!(reader.poll_next(&mut Reject).is_err());
        assert_eq!(reader.snapshot_state(0)?[0].offset, 0);
        reader.poll_next(&mut output)?;
        let splits = reader.snapshot_state(1)?;
        assert_eq!(splits[0].offset, 1);
        assert!(splits[0].cursor_id.is_some());
        let remaining = enumerator.snapshot_state(1)?;
        if strategy != MongoPartitionStrategy::Single {
            assert_eq!(splits.len(), 2);
            assert!(!remaining.is_empty());
        }
        let checkpoint = serde_json::to_vec(&(splits, remaining)).unwrap();
        // The live cursor moves past another page before the failed attempt
        // and its uncheckpointed output are discarded.
        let mut discarded = CollectingReaderOutput::new();
        reader.poll_next(&mut discarded)?;
        reader.poll_next(&mut discarded)?;
        drop(reader);
        let (assigned, unassigned) = serde_json::from_slice(&checkpoint).unwrap();
        let mut restored = source.restore(assigned)?;
        let mut enumerator = source.restore_enumerator(unassigned)?;
        finish(&mut restored, &mut enumerator, &mut output)?;
        assert!(restored.snapshot_state(2)?.is_empty());
        assert_eq!(
            values(output),
            (1..19)
                .map(|id| json!({"name":format!("event-{id}")}))
                .collect::<Vec<_>>(),
            "{strategy:?}"
        );
        assert_eq!(server.store.active_cursors(), 0);
    }
    let commands = server.commands();
    assert_eq!(
        commands.iter().filter(|c| c.name == "planSplits").count(),
        STRATEGIES.len()
    );
    assert!(commands
        .iter()
        .any(|c| c.name == "find" && c.body["skip"] == 1 && c.body["limit"] == 3));
    Ok(())
}

#[test]
fn returned_pagination_split_preserves_base_skip_and_remaining_limit() -> Result<()> {
    let store = MongoStore::new();
    seed(&store, 12)?;
    let c = config("").with_partition_strategy(MongoPartitionStrategy::Pagination);
    let source = MongoSource::with_store(c, store.clone())?;
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    for _ in 0..3 {
        enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    }
    let mut out = CollectingReaderOutput::new();
    for _ in 0..6 {
        reader.poll_next(&mut out)?;
    }
    let state = reader.snapshot_state(1)?;
    assert_eq!((state[0].skip, state[0].offset), (4, 2));
    enumerator.add_splits_back(state, 0)?;
    reader.close()?;
    assert_eq!(store.active_cursors(), 0);
    let mut next = source.create_reader()?;
    finish(&mut next, &mut enumerator, &mut out)?;
    assert_eq!(values(out), (0..12).map(event).collect::<Vec<_>>());
    assert_eq!(
        enumerator.handle_split_request(1)?,
        SplitAssignment::NoMoreSplits
    );
    let foreign = MongoPartitionSplit::key_range("abc", "db", "other", None, None);
    assert!(next.add_splits(vec![foreign.clone()]).is_err());
    assert!(source.restore_enumerator(vec![foreign]).is_err());
    Ok(())
}

#[test]
fn live_cursor_expiry_read_timeout_and_early_close() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::TransientReadTimeout(1))?;
    seed(&server.store, 10)?;
    let source = MongoSource::new(config(&server.uri).with_max_retries(1))?;
    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let mut out = CollectingReaderOutput::new();
    reader.poll_next(&mut out)?;
    let id = reader.snapshot_state(0)?[0].cursor_id.unwrap();
    assert!(server.store.kill_cursor(id));
    reader.poll_next(&mut out)?;
    reader.poll_next(&mut out)?;
    server.set_fault(MongoFault::TransientReadTimeout(1));
    reader.poll_next(&mut out)?;
    reader.poll_next(&mut out)?;
    assert_eq!(values(out), (0..5).map(event).collect::<Vec<_>>());
    assert_eq!(server.store.active_cursors(), 1);
    reader.close()?;
    assert_eq!(server.store.active_cursors(), 0);
    assert!(server.commands().iter().any(|c| c.name == "killCursors"));
    Ok(())
}

#[test]
fn mixed_id_types_and_invalid_chunk_metadata() -> Result<()> {
    let store = MongoStore::new();
    let ids = [
        json!(-1),
        json!(1.5),
        json!(2),
        json!(10),
        json!("10"),
        json!({"key":1}),
        json!(false),
    ];
    let docs = ids.map(|id| json!({"_id":id}));
    store.insert_many("db", "events", docs.clone().into_iter().rev())?;
    for strategy in STRATEGIES {
        let c = config("")
            .with_partition_strategy(strategy)
            .with_partition_record_size(2);
        assert_eq!(scan(&MongoSource::with_store(c, store.clone())?)?, docs);
    }
    let source = MongoSource::with_store(
        config("").with_partition_strategy(MongoPartitionStrategy::Sharded),
        store.clone(),
    )?;
    for boundary in [1, 3] {
        store.set_shard_chunks(
            "db",
            "events",
            vec![
                MongoShardChunk::new("a", None, Some(json!(2))),
                MongoShardChunk::new("b", Some(json!(boundary)), None),
            ],
        );
        assert!(source.create_enumerator().is_err());
    }
    Ok(())
}

fn insert(id: i32) -> MongoWriteOperation {
    MongoWriteOperation::insert_one(event(id))
}

fn increment(id: i32) -> MongoWriteOperation {
    MongoWriteOperation::update_one(json!({"_id":id}), json!({"$inc":{"count":1}}), true)
}

#[test]
fn store_bulk_counts_ordered_updates_and_immutable_ids() -> Result<()> {
    let store = MongoStore::new();
    let result = store.bulk_write(
        "db",
        "events",
        &[
            insert(1),
            MongoWriteOperation::upsert_by_id(json!(1), json!({"name":"changed","old":true})),
            MongoWriteOperation::upsert_by_id(json!(2), json!({"name":"second"})),
            MongoWriteOperation::update_one(
                json!({"_id":1}),
                json!({"$set":{"nested.group":3},"$unset":{"old":1},"$inc":{"count":2}}),
                false,
            ),
            MongoWriteOperation::delete_one(json!({"name":"second"})),
            MongoWriteOperation::delete_one(json!({"_id":404})),
            MongoWriteOperation::update_one(
                json!({"_id":3}),
                json!({"$setOnInsert":{"count":2}}),
                true,
            ),
            increment(3),
        ],
    )?;
    assert_eq!(
        result,
        MongoBulkWriteResult {
            inserted_count: 1,
            upserted_count: 2,
            matched_count: 3,
            modified_count: 3,
            deleted_count: 1,
        }
    );
    let expected = vec![
        json!({"_id":1,"name":"changed","nested":{"group":3},"count":2}),
        json!({"_id":3,"count":3}),
    ];
    assert_eq!(store.all_documents("db", "events"), expected);
    for invalid in [
        MongoWriteOperation::insert_one(json!(17)),
        MongoWriteOperation::delete_one(json!("bad")),
        MongoWriteOperation::delete_one(json!({"_id":{"$not":{"$invalid":1}}})),
        MongoWriteOperation::update_one(json!({"_id":1}), json!({"$unknown":{"count":2}}), false),
        MongoWriteOperation::update_one(json!({"_id":1}), json!({"$set":{"_id":7}}), false),
        MongoWriteOperation::update_one(json!({"_id":1}), json!({"$set":{"_id.part":7}}), false),
        MongoWriteOperation::upsert_by_id(json!(8), json!({"_id":9})),
        MongoWriteOperation::upsert_by_id(json!(1), json!({"_id":2})),
        insert(1),
    ] {
        assert!(store
            .bulk_write("db", "events", &[insert(4), invalid])
            .is_err());
        assert_eq!(store.all_documents("db", "events"), expected);
    }
    Ok(())
}

#[test]
fn ordered_tcp_bulk_row_trigger_checkpoint_and_receipt_replay() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    let c = config(&server.uri).with_batch_size(3);
    let sink = MongoSink::new(c.clone())?;
    let mut writer = sink.create_writer()?;
    writer.write(&insert(1), None)?;
    writer.write(
        &MongoWriteOperation::upsert_by_id(json!(2), json!({"name":"two"})),
        None,
    )?;
    assert!(server.commands().is_empty());
    writer.write(&increment(2), None)?;
    assert_eq!(server.store.count("db", "events"), 2);
    writer.write(&MongoWriteOperation::delete_one(json!({"_id":1})), None)?;
    assert_eq!(server.store.count("db", "events"), 2);
    writer.flush(false)?;
    let commands = server.commands();
    assert_eq!(commands.len(), 2);
    assert!(commands
        .iter()
        .all(|c| c.name == "bulkWrite" && c.body["ordered"] == true));
    assert_eq!(commands[0].body["operations"][0]["op"], "insertOne");
    assert_eq!(commands[0].body["operations"][1]["op"], "replaceOne");
    assert_eq!(commands[0].body["operations"][2]["op"], "updateOne");
    assert_eq!(commands[1].body["operations"][0]["op"], "deleteOne");
    let mut requests = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert_eq!(requests[0].committable.operations, 4);
    assert!(requests[0].committable.transaction_id.is_none());
    assert!(writer.prepare_commit()?.is_empty());
    let mut committer = sink.create_committer()?.unwrap();
    committer.commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::Committed);
    committer.commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::AlreadyCommitted);
    assert_eq!(server.commands().len(), 2);
    assert_eq!(
        scan(&MongoSource::new(c)?)?,
        [json!({"_id":2,"name":"two","count":1})]
    );
    writer.close()?;
    assert!(writer.write(&insert(3), None).is_err());
    Ok(())
}

#[test]
fn transient_errors_back_off_and_permanent_errors_fail_immediately() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::TransientWriteUnavailable(2))?;
    let c = config(&server.uri)
        .with_retry_backoff_ms(5)
        .with_max_retries(2);
    let mut writer = MongoSink::new(c)?.create_writer()?;
    writer.write(&insert(1), None)?;
    let start = Instant::now();
    assert_eq!(writer.prepare_commit()?[0].operations, 1);
    assert!(start.elapsed() >= Duration::from_millis(15));
    let commands = server.commands();
    assert_eq!(commands.len(), 3);
    assert!(commands.iter().all(|cmd| cmd.body == commands[0].body));
    writer.write(&insert(1), None)?;
    assert!(writer.flush(true).unwrap_err().message.contains("11000"));
    assert_eq!(server.commands().len(), 4);
    Ok(())
}

#[test]
fn ordered_partial_retries_preserve_only_the_unacknowledged_suffix() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::PartialBulkTransient {
        op_index: 1,
        times: 2,
    })?;
    let mut writer = MongoSink::new(config(&server.uri).with_max_retries(1))?.create_writer()?;
    for op in [increment(1), insert(2), increment(1)] {
        writer.write(&op, None)?;
    }
    assert!(writer.prepare_commit().unwrap_err().message.contains("91"));
    assert_eq!(
        server.store.get("db", "events", &json!(1)).unwrap()["count"],
        1
    );
    assert_eq!(server.store.count("db", "events"), 2);
    assert_eq!(writer.prepare_commit()?[0].operations, 3);
    assert_eq!(
        server.store.get("db", "events", &json!(1)).unwrap()["count"],
        2
    );
    let batches: Vec<_> = server
        .commands()
        .into_iter()
        .map(|c| c.body["operations"].as_array().unwrap().len())
        .collect();
    assert_eq!(batches, [3, 2, 1]);
    Ok(())
}

fn wait_for(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(
            Instant::now() < deadline,
            "timed out waiting for MongoDB flush"
        );
        std::thread::sleep(Duration::from_millis(2));
    }
}

#[test]
fn interval_flushes_idle_writer_and_surfaces_timer_errors() -> Result<()> {
    let store = MongoStore::new();
    let c = config("").with_batch_size(0).with_batch_interval_ms(5);
    let mut writer = MongoSink::with_store(c, store.clone())?.create_writer()?;
    writer.write(&insert(1), None)?;
    wait_for(|| store.count("db", "events") == 1);
    assert_eq!(writer.prepare_commit()?[0].operations, 1);
    writer.close()?;

    let server = MongoMockServer::start(MongoFault::TransientWriteUnavailable(1))?;
    let c = config(&server.uri)
        .with_batch_interval_ms(5)
        .with_max_retries(0);
    let mut writer = MongoSink::new(c)?.create_writer()?;
    writer.write(&insert(1), None)?;
    wait_for(|| !server.commands().is_empty());
    assert!(writer.prepare_commit().unwrap_err().message.contains("189"));
    assert_eq!(writer.prepare_commit()?[0].operations, 1);
    assert_eq!(server.store.count("db", "events"), 1);
    writer.close()?;
    Ok(())
}

#[test]
fn disabled_checkpoint_flush_still_drains_on_end_of_input_or_close() -> Result<()> {
    for guarantee in [
        MongoDeliveryGuarantee::None,
        MongoDeliveryGuarantee::AtLeastOnce,
    ] {
        let store = MongoStore::new();
        let c = config("")
            .with_delivery_guarantee(guarantee)
            .with_flush_on_checkpoint(false)
            .with_batch_size(0);
        let mut writer = MongoSink::with_store(c, store.clone())?.create_writer()?;
        writer.write(&insert(1), None)?;
        writer.flush(false)?;
        assert!(writer.prepare_commit()?.is_empty());
        assert_eq!(store.count("db", "events"), 0);
        writer.flush(true)?;
        assert_eq!(store.count("db", "events"), 1);
        assert_eq!(
            writer.prepare_commit()?.is_empty(),
            guarantee == MongoDeliveryGuarantee::None
        );
        writer.write(&insert(2), None)?;
        writer.close()?;
        assert_eq!(store.count("db", "events"), 2);
    }
    Ok(())
}

#[test]
fn exactly_once_stages_multiple_flushes_and_recovers_committer_on_both_backends() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    let c = config(&server.uri)
        .with_delivery_guarantee(MongoDeliveryGuarantee::ExactlyOnce)
        .with_batch_size(2);
    let memory = MongoStore::new();
    for (sink, store) in [
        (MongoSink::with_store(c.clone(), memory.clone())?, memory),
        (MongoSink::new(c)?, server.store.clone()),
    ] {
        let mut writer = sink.create_writer()?;
        writer.write(&increment(1), None)?;
        writer.write(&increment(1), None)?;
        writer.write(&insert(2), None)?;
        writer.flush(false)?;
        let batch = writer.prepare_commit()?.remove(0);
        assert!(batch.transaction_id.is_some());
        assert_eq!(batch.operations, 3);
        assert!(writer.prepare_commit()?.is_empty());
        let state = serde_json::to_vec(&batch).unwrap();
        writer.write(&increment(1), None)?;
        let aborted = writer.prepare_commit()?.remove(0);
        writer.close()?;
        assert_eq!(store.count("db", "events"), 0);
        let mut committer = sink.create_committer()?.unwrap();
        committer.abort(&aborted)?;
        committer.abort(&aborted)?;
        assert!(committer
            .commit(&mut [CommitRequest::new(aborted)])
            .is_err());
        let mut wrong = batch.clone();
        wrong.collection = "other".into();
        assert!(committer.commit(&mut [CommitRequest::new(wrong)]).is_err());
        let mut requests = [CommitRequest::new(batch)];
        committer.commit(&mut requests)?;
        assert_eq!(requests[0].status, CommitStatus::Committed);
        let mut replay = [CommitRequest::new(serde_json::from_slice(&state).unwrap())];
        sink.create_committer()?.unwrap().commit(&mut replay)?;
        assert_eq!(replay[0].status, CommitStatus::AlreadyCommitted);
        assert!(committer.abort(&replay[0].committable).is_err());
        assert_eq!(
            store.get("db", "events", &json!(1)),
            Some(json!({"_id":1,"count":2}))
        );
        assert_eq!(store.count("db", "events"), 2);
    }
    let commands = server.commands();
    assert_eq!(commands[0].name, "prepareTransaction");
    assert_eq!(commands[1].name, "prepareTransaction");
    assert_eq!(commands[1].body["txnNumber"], 1);
    assert!(commands.iter().any(|c| c.name == "abortTransaction"));
    assert!(commands.iter().any(|c| c.name == "commitTransaction"));
    Ok(())
}

#[test]
fn transaction_retry_abort_on_drop_and_atomic_commit_failure() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::TransientWriteUnavailable(1))?;
    let c = config(&server.uri)
        .with_delivery_guarantee(MongoDeliveryGuarantee::ExactlyOnce)
        .with_batch_size(1);
    let sink = MongoSink::new(c)?;
    let mut writer = sink.create_writer()?;
    writer.write(&insert(1), None)?;
    let sealed = writer.prepare_commit()?.remove(0);
    writer.write(&insert(2), None)?;
    drop(writer);
    assert_eq!(server.commands().last().unwrap().name, "abortTransaction");
    server.set_fault(MongoFault::TransientWriteUnavailable(1));
    let mut committer = sink.create_committer()?.unwrap();
    committer.commit(&mut [CommitRequest::new(sealed)])?;
    assert_eq!(server.store.all_documents("db", "events"), [event(1)]);
    let mut writer = sink.create_writer()?;
    writer.write(&insert(2), None)?;
    writer.write(&insert(1), None)?;
    let mut requests = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert!(committer.commit(&mut requests).is_err());
    assert_eq!(requests[0].status, CommitStatus::Pending);
    assert_eq!(server.store.all_documents("db", "events"), [event(1)]);
    committer.abort(&requests[0].committable)?;
    Ok(())
}

fn registry() -> Result<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    register_builtin_connector_factories(&mut registry)?;
    Ok(registry)
}

fn context(uri: &str) -> Result<DynamicTableFactoryContext> {
    let ddl = FactoryUtil::parse_create_table_with_options(&format!(
        "CREATE TABLE events (tenant STRING, id INT, name STRING NOT NULL,
         PRIMARY KEY (tenant, id) NOT ENFORCED) WITH (
        'connector'='mongodb', 'uri'='{uri}', 'database'='db', 'collection'='events',
        'scan.fetch-size'='1', 'scan.partition.strategy'='split-vector',
        'scan.partition.record-size'='3', 'scan.partition.samples'='2',
        'sink.buffer-flush.max-rows'='2', 'sink.buffer-flush.interval'='2 s',
        'sink.max-retries'='1', 'sink.retry-backoff'='5 ms',
        'sink.delivery-guarantee'='exactly-once', 'sink.flush-on-checkpoint'='true')"
    ))?;
    Ok(DynamicTableFactoryContext::new(
        ObjectIdentifier::new("catalog", "db", "events"),
        ddl.into_catalog_table(),
    ))
}

fn row(id: i32, name: &str) -> RowData {
    RowData::insert(vec![
        FieldValue::VarChar("east".into()),
        FieldValue::Int(id),
        FieldValue::VarChar(name.into()),
    ])
}

#[test]
fn registry_sql_composite_key_round_trip_filter_projection_and_tombstone() -> Result<()> {
    let registry = registry()?;
    let server = MongoMockServer::start(MongoFault::None)?;
    for uri in ["mem://factory", &server.uri] {
        let mut c = context(uri)?;
        let cfg = MongoDynamicTableFactory::new().config(&c)?;
        assert_eq!(cfg.partition_strategy, MongoPartitionStrategy::SplitVector);
        assert_eq!(cfg.fetch_size, 1);
        assert_eq!(cfg.batch_interval_ms, 2_000);
        assert_eq!(cfg.batch_size, 2);
        assert_eq!(cfg.retry_backoff_ms, 5);
        assert_eq!(cfg.max_retries, 1);
        assert_eq!(cfg.delivery_guarantee, MongoDeliveryGuarantee::ExactlyOnce);
        assert!(cfg.flush_on_checkpoint);
        let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
        let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
        assert_eq!(source.as_summary_string(), "mongodb");
        assert_eq!(sink.as_summary_string(), "mongodb");
        assert_eq!(source.changelog_mode(), ChangelogMode::insert_only());
        assert_eq!(
            sink.changelog_mode(&ChangelogMode::all()),
            ChangelogMode::upsert()
        );
        let mut update = row(1, "new");
        update.kind = RowKind::UpdateAfter;
        let mut delete = row(2, "unused");
        delete.kind = RowKind::Delete;
        delete.fields[2] = FieldValue::Null;
        assert_eq!(
            sink.write_rows(&[row(1, "old"), row(2, "two"), row(3, "雪"), update, delete])?,
            5
        );
        assert_eq!(source.scan_rows()?, [row(1, "new"), row(3, "雪")]);
        let mut before = row(1, "new");
        before.kind = RowKind::UpdateBefore;
        assert!(sink.write_rows(&[before]).is_err());
        let mut missing = row(1, "no id");
        missing.fields[1] = FieldValue::Null;
        assert!(sink.write_rows(&[missing]).is_err());
        c.catalog_table
            .options
            .insert("scan.filter".into(), r#"{"id":{"$gt":1}}"#.into());
        c.catalog_table
            .options
            .insert("scan.projection".into(), "name, id".into());
        let projected = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
        assert_eq!(
            projected.scan_rows()?,
            [RowData::insert(vec![
                FieldValue::VarChar("雪".into()),
                FieldValue::Int(3)
            ])]
        );
        c.catalog_table
            .options
            .insert("collection".into(), "other".into());
        assert!(FactoryUtil::create_dynamic_table_source(&registry, &c)?
            .scan_rows()?
            .is_empty());
    }
    let id = json!({"tenant":"east","id":1});
    assert_eq!(
        server.store.get("db", "events", &id).unwrap()["name"],
        "new"
    );
    assert!(server.commands().iter().any(|c| c.name == "getMore"));
    Ok(())
}

#[test]
fn registry_insert_only_generated_ids_and_explicit_id_upserts() -> Result<()> {
    let registry = registry()?;
    let mut c = context("mem://append")?;
    c.catalog_table.schema = Schema::new(vec![Column::new("value", LogicalType::Int)]);
    c.catalog_table
        .options
        .insert("sink.delivery-guarantee".into(), "none".into());
    let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
    let value = RowData::insert(vec![FieldValue::Int(12)]);
    let events = [
        value.clone(),
        value.clone(),
        RowData::insert(vec![FieldValue::Null]),
    ];
    assert_eq!(
        sink.changelog_mode(&ChangelogMode::all()),
        ChangelogMode::insert_only()
    );
    assert_eq!(sink.write_rows(&events)?, 3);
    assert_eq!(
        FactoryUtil::create_dynamic_table_source(&registry, &c)?.scan_rows()?,
        events
    );
    let mut delete = value;
    delete.kind = RowKind::Delete;
    assert!(sink.write_rows(&[delete]).is_err());

    c.catalog_table.schema = Schema::new(vec![
        Column::new("_id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ])
    .with_primary_key(vec!["_id".into()]);
    c.catalog_table
        .options
        .insert("uri".into(), "mem://explicit".into());
    c.catalog_table
        .options
        .insert("sink.delivery-guarantee".into(), "at-least-once".into());
    let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
    let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
    let record =
        |name: &str| RowData::insert(vec![FieldValue::Int(1), FieldValue::VarChar(name.into())]);
    assert!(source.scan_rows()?.is_empty());
    assert_eq!(sink.write_rows(&[record("one"), record("two")])?, 2);
    assert_eq!(source.scan_rows()?, [record("two")]);
    Ok(())
}

#[test]
fn factory_rejects_invalid_options_for_both_roles_before_connecting() -> Result<()> {
    let registry = registry()?;
    let original = context("mongodb://localhost:27017")?;
    for (key, value) in [
        ("uri", None),
        ("database", None),
        ("collection", None),
        ("uri", Some("http://localhost:27017")),
        ("uri", Some("mongodb://")),
        ("uri", Some("mongodb://host:0")),
        ("uri", Some("mongodb://host:65536")),
        ("uri", Some("mongodb://host, ")),
        ("uri", Some("mongodb://user:@host")),
        ("uri", Some("mem://")),
        ("uri", Some("mem://bad name")),
        ("database", Some(" ")),
        ("database", Some("db.name")),
        ("collection", Some("")),
        ("collection", Some("system.hidden")),
        ("collection", Some("a$b")),
        ("scan.fetch-size", Some("0")),
        ("scan.fetch-size", Some("-1")),
        ("scan.partition.strategy", Some("unknown")),
        ("scan.partition.record-size", Some("0")),
        ("scan.partition.samples", Some("0")),
        ("scan.filter", Some("[]")),
        ("scan.filter", Some(r#"{"id":{"$in":5}}"#)),
        ("scan.filter", Some("{")),
        ("scan.projection", Some("name,unknown")),
        ("sink.buffer-flush.max-rows", Some("-1")),
        ("sink.buffer-flush.interval", Some("-1 ms")),
        ("sink.buffer-flush.interval", Some("10 MB")),
        ("sink.buffer-flush.interval", Some("18446744073709551615h")),
        ("sink.max-retries", Some("-1")),
        ("sink.retry-backoff", Some("s")),
        ("sink.delivery-guarantee", Some("maybe")),
        ("sink.flush-on-checkpoint", Some("1")),
        ("sink.flush-on-checkpoint", Some("false")),
        ("unknown", Some("1")),
    ] {
        let mut c = original.clone();
        match value {
            Some(v) => c.catalog_table.options.insert(key.into(), v.into()),
            None => c.catalog_table.options.remove(key),
        };
        assert!(
            FactoryUtil::create_dynamic_table_source(&registry, &c).is_err(),
            "{key}={value:?}"
        );
        assert!(
            FactoryUtil::create_dynamic_table_sink(&registry, &c).is_err(),
            "{key}={value:?}"
        );
    }
    for strategy in STRATEGIES {
        let mut c = original.clone();
        c.catalog_table
            .options
            .insert("scan.partition.strategy".into(), strategy.as_str().into());
        assert_eq!(
            MongoDynamicTableFactory::default()
                .config(&c)?
                .partition_strategy,
            strategy
        );
    }
    Ok(())
}

#[test]
fn wire_frames_reject_invalid_lengths_opcodes_and_truncated_payloads() -> Result<()> {
    let ping = json!({"ping":1,"$db":"db"});
    let frame = wire::encode_op_msg(7, 0, &ping)?;
    assert_eq!(
        u32::from_le_bytes(frame[..4].try_into().unwrap()) as usize,
        frame.len()
    );
    assert_eq!(wire::decode_op_msg(frame.as_slice())?, (7, 0, ping));
    for bad_length in [0, wire::HEADER_BYTES - 1, wire::MAX_MESSAGE_BYTES + 1] {
        let mut bad = frame.clone();
        bad[..4].copy_from_slice(&(bad_length as u32).to_le_bytes());
        assert!(wire::decode_op_msg(bad.as_slice()).is_err());
    }
    for index in [12, 20] {
        let mut bad = frame.clone();
        bad[index] ^= 1;
        assert!(wire::decode_op_msg(bad.as_slice()).is_err());
    }
    assert!(wire::decode_op_msg(&frame[..frame.len() - 1]).is_err());
    Ok(())
}

#[test]
fn lost_prepare_acknowledgement_never_repeats_a_staged_increment() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::LostPrepareReply(1))?;
    let c = config(&server.uri)
        .with_batch_size(1)
        .with_max_retries(1)
        .with_delivery_guarantee(MongoDeliveryGuarantee::ExactlyOnce);
    let sink = MongoSink::new(c)?;
    let mut writer = sink.create_writer()?;
    writer.write(&increment(1), None)?;
    server.set_fault(MongoFault::LostPrepareReply(2));
    assert!(writer.write(&increment(1), None).is_err());
    // Resume after the retry budget was exhausted. This is a new mutation,
    // even though its contents are identical to the previous batch.
    writer.write(&increment(1), None)?;
    let sealed = writer.prepare_commit()?.remove(0);
    assert_eq!(sealed.operations, 3);
    let commands = server.commands();
    assert_eq!(commands.len(), 6);
    assert_eq!(commands[0].body, commands[1].body);
    assert_eq!(commands[2].body, commands[4].body);
    assert_ne!(commands[4].body["batchId"], commands[5].body["batchId"]);
    assert_eq!(server.store.count("db", "events"), 0);
    sink.create_committer()?
        .unwrap()
        .commit(&mut [CommitRequest::new(sealed)])?;
    assert_eq!(
        server.store.get("db", "events", &json!(1)),
        Some(json!({"_id":1,"count":3}))
    );
    Ok(())
}

#[test]
fn test_real_mongodb_sink_source_upsert_cursor_and_checkpoint_restore() -> Result<()> {
    let Ok(addr) = std::env::var("M17_REAL_MONGO_ADDR") else {
        return Ok(());
    };
    let config = MongoConfig::new(
        format!("mongodb://{addr}"),
        "flink_m17",
        format!("events_{}", flink_core::OperatorID::new()),
    )
    .with_batch_size(6)
    .with_fetch_size(2)
    .with_max_retries(0);

    let info = wire::command(&config, 0, json!({"buildInfo": 1}))?;
    assert_eq!(info["version"], "8.0.4");
    assert_eq!(info["versionArray"][0], 8);
    let source = MongoSource::new(config.clone())?;
    source.ping()?;

    // The guard also cleans up if an assertion panics or a command fails.
    struct TestCollection<'a>(&'a MongoConfig);
    impl Drop for TestCollection<'_> {
        fn drop(&mut self) {
            let result = wire::command(self.0, 0, json!({"drop": self.0.collection}));
            if !std::thread::panicking() {
                result.expect("drop MongoDB test collection");
            }
        }
    }
    let _cleanup = TestCollection(&config);
    let sink = MongoSink::new(config.clone())?;
    let mut writer = sink.create_writer()?;
    for id in (0..12).rev() {
        writer.write(&insert(id), None)?;
    }
    let replacement = json!({
        "name":"更新", "values":[true, null, 0.25, 9_007_199_254_740_993_i64],
        "externalId": {"$oid": "112233445566778899aabbcc"},
        "data": {"$binary":{"base64":"AP8B/g==", "subType":"00"}},
        "time": {"$date":{"$numberLong":"1735689600123"}},
        "stamp": {"$timestamp":{"t":12345,"i":6}}
    });
    writer.write(
        &MongoWriteOperation::upsert_by_id(json!(3), replacement.clone()),
        None,
    )?;
    writer.write(
        &MongoWriteOperation::upsert_by_id(json!(12), event(12)),
        None,
    )?;
    writer.write(&increment(12), None)?;
    writer.write(&MongoWriteOperation::delete_one(json!({"_id": 7})), None)?;

    // Only the two full insert batches have been sent. The remaining writes
    // must be visible after the checkpoint, without closing the writer.
    assert_eq!(scan(&source)?, (0..12).map(event).collect::<Vec<_>>());
    writer.flush(false)?;
    let receipts = writer.prepare_commit()?;
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].operations, 16);
    let mut requests = [CommitRequest::new(receipts.into_iter().next().unwrap())];
    sink.create_committer()?.unwrap().commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::Committed);
    assert!(writer.prepare_commit()?.is_empty());

    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    let mut out = CollectingReaderOutput::new();
    // Cross a getMore boundary and checkpoint halfway through the second batch.
    for _ in 0..3 {
        assert_eq!(reader.poll_next(&mut out)?, InputStatus::MoreAvailable);
    }
    let assigned = reader.snapshot_state(1)?;
    assert_eq!(assigned.len(), 1);
    assert_eq!(assigned[0].offset, 3);
    assert!(assigned[0].cursor_id.is_some());
    let checkpoint = serde_json::to_vec(&(assigned, enumerator.snapshot_state(1)?)).unwrap();
    let mut discarded = CollectingReaderOutput::new();
    for _ in 0..2 {
        assert_eq!(
            reader.poll_next(&mut discarded)?,
            InputStatus::MoreAvailable
        );
    }
    reader.close()?; // killCursors for the still-live, now advanced cursor

    let (assigned, unassigned) = serde_json::from_slice(&checkpoint).unwrap();
    let mut restored = source.restore(assigned)?;
    assert!(restored.snapshot_state(1)?[0].cursor_id.is_none());
    let mut enumerator = source.restore_enumerator(unassigned)?;
    finish(&mut restored, &mut enumerator, &mut out)?;
    assert!(restored.snapshot_state(2)?.is_empty());
    let mut expected = (0..=12).map(event).collect::<Vec<_>>();
    expected[3] = replacement;
    expected[3]["_id"] = json!(3);
    expected[12]["count"] = json!(1);
    expected.remove(7);
    let actual = values(out);
    assert_eq!(actual.len(), 12);
    assert_eq!(actual, expected);
    writer.close()?;

    // Duplicate-key failures arrive as writeErrors even when ok is 1.
    let mut duplicate = sink.create_writer()?;
    duplicate.write(&insert(1), None)?;
    assert!(duplicate.flush(true).unwrap_err().message.contains("11000"));

    let by_oid = MongoSource::new(
        config
            .clone()
            .with_filter(json!({"externalId":expected[3]["externalId"]})),
    )?;
    assert_eq!(scan(&by_oid)?, [expected[3].clone()]);

    // Exercise the standard projected find, range hint and paginated skip/limit
    // paths too, without relying on the mock's partition planner.
    let names: Vec<_> = expected
        .iter()
        .skip(2)
        .map(|v| json!({"name":v["name"]}))
        .collect();
    for strategy in [
        MongoPartitionStrategy::SplitVector,
        MongoPartitionStrategy::Pagination,
    ] {
        let projected = MongoSource::new(
            config
                .clone()
                .with_filter(json!({"_id":{"$gte":2}}))
                .with_projection(vec!["name".into()])
                .with_partition_strategy(strategy)
                .with_partition_record_size(4),
        )?;
        assert_eq!(scan(&projected)?, names, "{strategy:?}");
    }
    Ok(())
}

#[test]
fn op_msg_bson_command_order_and_small_cursor_widths() -> Result<()> {
    let ping = wire::encode_op_msg(7, 0, &json!({"ping":1, "$db":"db"}))?;
    assert_eq!(&ping[16..21], &[0; 5]);
    assert_eq!(
        &ping[21..],
        b"\x1b\0\0\0\x10ping\0\x01\0\0\0\x02$db\0\x03\0\0\0db\0\0"
    );
    let mut bad = ping.clone();
    bad[16] = 1;
    assert!(wire::decode_op_msg(&bad[..]).is_err());
    assert!(wire::encode_op_msg(1, 0, &json!({"ping":1})).is_err());

    let more = wire::encode_op_msg(
        8,
        0,
        &json!({
            "getMore":7,"collection":"events","batchSize":1,"$db":"db"
        }),
    )?;
    assert!(more[25..].starts_with(b"\x12getMore\0\x07\0\0\0\0\0\0\0"));
    let kill = wire::encode_op_msg(
        9,
        0,
        &json!({
            "killCursors":"events","cursors":[1,2],"$db":"db"
        }),
    )?;
    let array = b"\x04cursors\0\x1b\0\0\0\x120\0\x01\0\0\0\0\0\0\0\x121\0\x02\0\0\0\0\0\0\0\0";
    assert!(kill.windows(array.len()).any(|w| w == array));
    Ok(())
}

#[test]
fn bson_round_trip_scalars_arrays_and_extended_types() -> Result<()> {
    let doc = json!({
        "fields": [i32::MIN, i32::MAX, i64::MIN, i64::MAX, 1.5, "雪\u{0}❄", true, false, null, {}, []],
        "nested": {"array": [[1, 2], [3]]},
        "bytes": {"$binary":{"base64":"AP8B/g==", "subType":"80"}},
        "old_binary":{"$binary":{"base64":"AQI=", "subType":"02"}},
        "id": {"$oid":"00112233445566778899aabb"},
        "date": {"$date": {"$numberLong":"-1500"}},
        "time": {"$timestamp": {"i":u32::MAX, "t":1}},
        "nan": {"$numberDouble":"NaN"}
    });
    let mut bytes = Vec::new();
    bson::encode_document(&mut bytes, &doc, None)?;
    assert_eq!(bson::decode_document(&bytes)?, doc);
    for cut in 0..bytes.len() {
        assert!(bson::decode_document(&bytes[..cut]).is_err());
    }
    let mut decimal = vec![0x1b, 0, 0, 0, 0x13, b'd', 0];
    decimal.extend(0u8..16);
    decimal.extend([0x0a, b'x', 0, 0]);
    assert_eq!(
        bson::decode_document(&decimal)?,
        json!({"d":"000102030405060708090a0b0c0d0e0f","x":null})
    );
    Ok(())
}

#[test]
fn bson_rejects_malformed_lengths_values_and_nesting() {
    for bad in [
        &b"\xff\xff\xff\xff\0"[..], // negative length
        b"\x04\0\0\0",
        b"\x05\0\0\0\0\0", // trailing byte
        b"\x05\0\0\0\x01",
        b"\x08\0\0\0\x0axz\0", // no key terminator inside the body
        b"\x08\0\0\0\x0a\xff\0\0",
        b"\x08\0\0\0\x70x\0\0",
        b"\x09\0\0\0\x08x\0\x02\0",
        b"\x0c\0\0\0\x02x\0\0\0\0\0\0", // zero string length
        b"\x0e\0\0\0\x02x\0\x02\0\0\0ab\0",
        b"\x0e\0\0\0\x02x\0\x02\0\0\0\xff\0\0",
        b"\x0d\0\0\0\x05x\0\xff\xff\xff\x7f\0\0",
        b"\x11\0\0\0\x05x\0\x04\0\0\0\x02\x01\0\0\0\0",
        b"\x0d\0\0\0\x03x\0\x06\0\0\0\0\0", // child overlaps parent terminator
        b"\x10\0\0\0\x04x\0\x08\0\0\0\x0a1\0\0\0", // array starts at 1
        b"\x0b\0\0\0\x0ax\0\x0ax\0\0",      // duplicate field
    ] {
        assert!(bson::decode_document(bad).is_err(), "accepted {bad:?}");
    }
    for bad in [
        json!([]),
        json!({"x\u{0}y": 1}),
        json!({"unsigned": u64::MAX}),
        json!({"id":{"$oid":"xyz"}}),
        json!({"b":{"$binary":{"base64":"!@#$", "subType":"00"}}}),
    ] {
        assert!(bson::encode_document(&mut Vec::new(), &bad, None).is_err());
    }
    let mut bytes = vec![5, 0, 0, 0, 0];
    let mut doc = json!({});
    for _ in 0..101 {
        let mut parent = ((bytes.len() + 8) as i32).to_le_bytes().to_vec();
        parent.extend([0x03, b'x', 0]);
        parent.append(&mut bytes);
        parent.push(0);
        bytes = parent;
        doc = Value::Object([("x".into(), doc)].into_iter().collect());
    }
    assert!(bson::decode_document(&bytes).is_err());
    assert!(bson::encode_document(&mut Vec::new(), &doc, None).is_err());
}

#[test]
fn standard_commands_preserve_order_counts_and_partial_retry() -> Result<()> {
    let server = MongoMockServer::start(MongoFault::None)?;
    let c = config(server.standard_uri());
    let ops = [
        insert(1),
        insert(2),
        MongoWriteOperation::upsert_by_id(json!(1), json!({"name":"new"})),
        increment(3),
        MongoWriteOperation::delete_one(json!({"_id":2})),
        MongoWriteOperation::delete_one(json!({"_id":404})),
        insert(2),
    ];
    let wire::WireBulkOutcome::Complete(result) = wire::bulk_write(&c, 0, &ops)? else {
        panic!("expected a successful standard batch");
    };
    assert_eq!(
        result,
        MongoBulkWriteResult {
            inserted_count: 3,
            matched_count: 1,
            modified_count: 1,
            deleted_count: 1,
            upserted_count: 1,
        }
    );
    let cmds = server.commands();
    assert_eq!(
        cmds.iter().map(|cmd| cmd.name.as_str()).collect::<Vec<_>>(),
        ["insert", "update", "delete", "insert"]
    );
    assert!(cmds
        .iter()
        .all(|cmd| cmd.body["$db"] == "db" && cmd.body["ordered"] == true));
    assert_eq!(cmds[0].body["documents"], json!([event(1), event(2)]));
    assert_eq!(
        cmds[1].body["updates"][1],
        json!({"q":{"_id":3},"u":{"$inc":{"count":1}},"upsert":true,"multi":false})
    );
    assert_eq!(cmds[2].body["deletes"][0], json!({"q":{"_id":2},"limit":1}));

    server.set_fault(MongoFault::PartialBulkTransient {
        op_index: 1,
        times: 2,
    });
    let mut writer = MongoSink::new(c.clone())?.create_writer()?;
    for op in [insert(4), increment(1), increment(1)] {
        writer.write(&op, None)?;
    }
    assert_eq!(writer.prepare_commit()?[0].operations, 3);
    assert_eq!(
        server.store.get("db", "events", &json!(1)).unwrap()["count"],
        2
    );
    writer.write(&insert(4), None)?;
    assert!(writer.flush(true).unwrap_err().message.contains("11000"));
    wire::command(&c, 0, json!({"drop":c.collection}))?;
    assert!(scan(&MongoSource::new(c)?)?.is_empty());
    Ok(())
}
