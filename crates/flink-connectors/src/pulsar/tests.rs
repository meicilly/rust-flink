use super::*;
use crate::{
    common::invalid, register_builtin_connector_factories, Boundedness, CollectingReaderOutput,
    CommitRequest, CommitStatus, Committer, InputStatus, ReaderOutput, Sink, SinkWriter, Source,
    SourceReader, SourceSplit, SplitAssignment, SplitEnumerator,
};
use flink_table_common::{
    CatalogTable, Column, DynamicTableFactoryContext, FactoryRegistry, FactoryUtil, FieldValue,
    LogicalType, ObjectIdentifier, RowData, Schema,
};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Serialize};

type Output = CollectingReaderOutput<PulsarMessage>;

fn roundtrip<T: Serialize + DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn message(i: u8) -> PulsarMessage {
    let mut m = PulsarMessage::new("events", [i]);
    m.publish_time = 100 + i64::from(i) * 10;
    m.event_time = Some(i64::from(i));
    m
}

fn assigned(source: &PulsarSource) -> Result<PulsarReader> {
    let mut reader = source.restore(source.create_enumerator()?.snapshot_state(0)?)?;
    reader.notify_no_more_splits()?;
    Ok(reader)
}

fn drain(reader: &mut PulsarReader, output: &mut Output) -> Result<()> {
    loop {
        match reader.poll_next(output)? {
            InputStatus::MoreAvailable => (),
            InputStatus::EndOfInput => return Ok(()),
            InputStatus::NothingAvailable => panic!("unexpected idle bounded reader"),
        }
    }
}

fn values(output: &Output) -> Vec<u8> {
    output.records.iter().map(|r| r.value.payload[0]).collect()
}

#[test]
fn discovery_and_crash_restore_preserve_pending_and_assigned_cursors() -> Result<()> {
    let broker = PulsarBroker::new();
    broker.create_topic("events", 2)?;
    for i in 0..6 {
        broker.append(message(i).with_partition(i32::from(i % 2)))?;
    }
    broker.append(PulsarMessage::new("other", [6]))?;
    let source =
        PulsarSource::from_topics(broker.clone(), vec!["events".into(), "other".into()], "job")
            .with_stop_cursor(StopCursor::Latest);
    assert_eq!(source.boundedness(), Boundedness::Bounded);
    let mut enumerator = source.create_enumerator()?;
    let plans = enumerator.snapshot_state(0)?;
    assert_eq!(
        plans.iter().map(SourceSplit::split_id).collect::<Vec<_>>(),
        ["events-0", "events-1", "other-0"]
    );
    let mut reader = source.create_reader()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    let mut output = Output::new();
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(broker.acknowledged("job", "events", 0)?, None);
    let pending = roundtrip(&enumerator.snapshot_state(7)?);
    let active = roundtrip(&reader.snapshot_state(7)?);
    assert_eq!(active[0].current_message_id, PulsarMessageId::new(0, 1, 0));
    assert_eq!(active[0].split_id(), "events-0");
    assert_eq!(
        broker.acknowledged("job", "events", 0)?,
        Some(PulsarMessageId::new(0, 0, 0))
    );

    // This output is lost with the task. Neither newly published records nor a
    // newly discovered partition belong to the original bounded snapshot.
    reader.poll_next(&mut Output::new())?;
    broker.create_topic("events", 3)?;
    broker.append(message(7).with_partition(1))?;
    broker.append(message(8).with_partition(2))?;
    let mut restored = source.restore(active)?;
    assert!(reader.poll_next(&mut output).is_err());
    let mut enumerator = source.restore_enumerator(pending)?;
    for _ in 0..3 {
        enumerator
            .handle_split_request(1)?
            .assign_to(&mut restored)?;
    }
    assert_eq!(
        enumerator.handle_split_request(1)?,
        SplitAssignment::NoMoreSplits
    );
    drain(&mut restored, &mut output)?;
    let mut actual = values(&output);
    actual.sort_unstable();
    assert_eq!(actual, [0, 1, 2, 3, 4, 5, 6]);
    assert!(restored.snapshot_state(8)?.is_empty());
    restored.close()?;
    let mut fresh = Output::new();
    drain(&mut assigned(&source)?, &mut fresh)?;
    assert_eq!(values(&fresh), [7, 8]);
    Ok(())
}

#[test]
fn start_and_stop_boundaries_distinguish_publish_and_event_time() -> Result<()> {
    let broker = PulsarBroker::new();
    let mut ids = vec![];
    for i in 0..5 {
        ids.push(broker.append(message(i))?);
    }
    let source = PulsarSource::new(broker.clone(), "events", "cursor");
    for (start, stop, expected) in [
        (
            StartCursor::Earliest,
            StopCursor::AtMessageId(ids[2]),
            vec![0, 1],
        ),
        (
            StartCursor::MessageId(ids[2]),
            StopCursor::Latest,
            vec![2, 3, 4],
        ),
        (
            StartCursor::Timestamp(110),
            StopCursor::AtTimestamp(130),
            vec![1, 2],
        ),
        (
            StartCursor::Timestamp(111),
            StopCursor::AfterEventTime(3),
            vec![2, 3],
        ),
        (StartCursor::Latest, StopCursor::Latest, vec![]),
    ] {
        let bounded = source
            .clone()
            .with_start_cursor(start)
            .with_stop_cursor(stop);
        let mut output = Output::new();
        drain(&mut assigned(&bounded)?, &mut output)?;
        assert_eq!(values(&output), expected);
    }
    let continuous = source
        .with_start_cursor(StartCursor::Latest)
        .with_stop_cursor(StopCursor::Never);
    assert_eq!(continuous.boundedness(), Boundedness::ContinuousUnbounded);
    let mut reader = assigned(&continuous)?;
    let mut output = Output::new();
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    let checkpoint = reader.snapshot_state(1)?;
    broker.append(message(5))?;
    let mut restored = continuous.restore(checkpoint)?;
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(values(&output), [5]);
    assert_eq!(output.records[0].timestamp, Some(5));
    assert_eq!(
        restored.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    Ok(())
}

#[test]
fn future_timestamp_seek_survives_an_idle_checkpoint() -> Result<()> {
    let broker = PulsarBroker::new();
    let source = PulsarSource::new(broker.clone(), "events", "future")
        .with_start_cursor(StartCursor::Timestamp(130));
    let mut reader = assigned(&source)?;
    let mut output = Output::new();
    broker.append(message(1))?;
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    let mut restored = source.restore(roundtrip(&reader.snapshot_state(1)?))?;
    broker.append(message(2))?;
    broker.append(message(3))?;
    broker.append(message(0))?;
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::MoreAvailable);
    // The timestamp is a one-time seek, not a permanent filter.
    assert_eq!(values(&output), [3, 0]);
    Ok(())
}

#[test]
fn shared_consumer_join_cannot_steal_an_in_flight_message() -> Result<()> {
    struct Join<'a>(&'a PulsarSource, Option<PulsarReader>);
    impl ReaderOutput<PulsarMessage> for Join<'_> {
        fn collect(&mut self, m: PulsarMessage, _: Option<i64>) -> Result<()> {
            assert_eq!(m.payload, [1]);
            let mut other = assigned(self.0)?;
            assert_eq!(
                other.poll_next(&mut Output::new())?,
                InputStatus::NothingAvailable
            );
            self.1 = Some(other);
            Ok(())
        }
    }
    let broker = PulsarBroker::new();
    broker.append(message(0))?;
    broker.append(message(1))?;
    let source = PulsarSource::new(broker, "events", "join")
        .with_subscription_type(SubscriptionType::Shared)
        .with_stop_cursor(StopCursor::Latest);
    let mut reader = assigned(&source)?;
    reader.poll_next(&mut Output::new())?;
    let mut join = Join(&source, None);
    assert_eq!(reader.poll_next(&mut join)?, InputStatus::MoreAvailable);
    assert_eq!(
        join.1.unwrap().poll_next(&mut Output::new())?,
        InputStatus::EndOfInput
    );
    Ok(())
}

#[test]
fn failed_collect_never_advances_and_returned_split_resumes() -> Result<()> {
    struct Reject;
    impl ReaderOutput<PulsarMessage> for Reject {
        fn collect(&mut self, _: PulsarMessage, _: Option<i64>) -> Result<()> {
            Err(invalid("downstream failed"))
        }
    }
    let broker = PulsarBroker::new();
    broker.append(message(0))?;
    broker.append(message(1))?;
    let source =
        PulsarSource::new(broker.clone(), "events", "retry").with_stop_cursor(StopCursor::Latest);
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    assert!(reader.poll_next(&mut Reject).is_err());
    assert_eq!(reader.snapshot_state(1)?[0].current_message_id.entry_id, 0);
    assert_eq!(broker.acknowledged("retry", "events", 0)?, None);
    let mut output = Output::new();
    reader.poll_next(&mut output)?;
    enumerator.add_splits_back(reader.snapshot_state(2)?, 0)?;
    reader.close()?;
    let mut replacement = source.create_reader()?;
    enumerator
        .handle_split_request(1)?
        .assign_to(&mut replacement)?;
    enumerator
        .handle_split_request(1)?
        .assign_to(&mut replacement)?;
    drain(&mut replacement, &mut output)?;
    assert_eq!(values(&output), [0, 1]);
    Ok(())
}

#[test]
fn subscription_ownership_sharing_and_failover() -> Result<()> {
    use SubscriptionType::*;
    let broker = PulsarBroker::new();
    for i in 0..6 {
        broker.append(message(i).with_key([i / 2]))?;
    }
    for kind in [Exclusive, Shared, Failover, KeyShared] {
        let source = PulsarSource::new(broker.clone(), "events", format!("{kind:?}"))
            .with_subscription_type(kind)
            .with_stop_cursor(StopCursor::Latest);
        let mut first = assigned(&source)?;
        let mut a = Output::new();
        let mut b = Output::new();
        if kind == Exclusive {
            assert!(assigned(&source).is_err());
            drain(&mut first, &mut a)?;
            assert_eq!(values(&a), [0, 1, 2, 3, 4, 5]);
            continue;
        }
        let mut second = assigned(&source)?;
        if kind == Failover {
            assert_eq!(second.poll_next(&mut b)?, InputStatus::NothingAvailable);
            first.poll_next(&mut a)?;
            first.close()?;
            drain(&mut second, &mut b)?;
            assert_eq!(values(&b), [1, 2, 3, 4, 5]);
        } else {
            for _ in 0..7 {
                first.poll_next(&mut a)?;
                second.poll_next(&mut b)?;
            }
            if kind == Shared {
                assert_eq!(values(&a), [0, 2, 4]);
                assert_eq!(values(&b), [1, 3, 5]);
            } else {
                let mut by_owner = [values(&a), values(&b)];
                by_owner.sort();
                assert_eq!(by_owner, [vec![0, 1, 4, 5], vec![2, 3]]);
            }
        }
    }
    Ok(())
}

#[test]
fn routing_is_per_topic_and_key_hash_is_stable_across_writers() -> Result<()> {
    use PulsarMessageRoutingMode::*;
    for mode in [RoundRobin, Single, KeyHash] {
        let broker = PulsarBroker::new();
        broker.create_topic("events", 3)?;
        let sink = PulsarSink::new(broker.clone()).with_routing_mode(mode);
        for _ in 0..2 {
            let mut writer = sink.create_writer()?;
            for i in 0..6 {
                writer.write(&message(i).with_key([i % 3]), Some(77))?;
            }
            writer.close()?;
            assert!(writer.write(&message(1), None).is_err());
        }
        let mut partitions = vec![];
        for partition in 0..3 {
            let log = broker.read_committed("events", partition, 0)?;
            for (i, m) in log.iter().enumerate() {
                assert_eq!(m.message_id, PulsarMessageId::new(0, i as u64, partition));
                assert_eq!(m.event_time, Some(77));
            }
            partitions.push(log.into_iter().map(|m| m.payload[0]).collect::<Vec<_>>());
        }
        match mode {
            Single => {
                assert_eq!(partitions[0].len(), 12);
                assert!(partitions[1..].iter().all(Vec::is_empty));
            }
            RoundRobin => assert_eq!(
                partitions,
                [vec![0, 3, 0, 3], vec![1, 4, 1, 4], vec![2, 5, 2, 5],]
            ),
            KeyHash => {
                assert!(partitions.iter().filter(|p| !p.is_empty()).count() >= 2);
                for key in 0..3 {
                    let owners: Vec<_> = partitions.iter().filter(|p| p.contains(&key)).collect();
                    assert_eq!(owners.len(), 1);
                    assert_eq!(owners[0].iter().filter(|&&v| v % 3 == key).count(), 4);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn count_and_byte_batches_and_nontransactional_checkpoints() -> Result<()> {
    use PulsarDeliveryGuarantee::*;
    for guarantee in [None, AtLeastOnce] {
        let broker = PulsarBroker::new();
        broker.create_topic("events", 1)?;
        let sink = PulsarSink::new(broker.clone())
            .with_batch_size(3)
            .with_max_batch_bytes(5)
            .with_delivery_guarantee(guarantee);
        let mut w = sink.create_writer()?;
        assert!(sink.create_committer()?.is_none());
        let count =
            || Ok::<_, rh_common_error::RhError>(broker.read_committed("events", 0, 0)?.len());
        w.write(&message(0), Option::None)?;
        w.write(&message(1), Option::None)?;
        assert_eq!(count()?, 0);
        w.write(&message(2), Option::None)?;
        assert_eq!(count()?, 3);
        w.write(&message(3).with_key([1, 2]), Option::None)?;
        w.write(&message(4).with_key([1, 2]), Option::None)?;
        assert_eq!(count()?, 4);
        w.write(&message(5).with_key([1]), Option::None)?;
        assert_eq!(count()?, 6);
        assert!(w.write(&message(6).with_key([0; 5]), Option::None).is_err());
        w.write(&message(6), Option::None)?;
        assert!(w.prepare_commit()?.is_empty());
        assert_eq!(count()?, if guarantee == AtLeastOnce { 7 } else { 6 });
        w.flush(true)?;
        assert_eq!(count()?, 7);
        w.write(&message(7), Option::None)?;
        w.close()?;
        assert_eq!(count()?, 8);
        assert!(sink.clone().with_batch_size(0).create_writer().is_err());
        assert!(sink.with_max_batch_bytes(0).create_writer().is_err());
    }
    Ok(())
}

fn check_transactions(broker: PulsarBroker) -> Result<()> {
    broker.create_topic("events", 2)?;
    let source = PulsarSource::new(broker.clone(), "events", "live");
    let mut reader = assigned(&source)?;
    let mut output = Output::new();
    let sink = PulsarSink::new(broker.clone())
        .with_delivery_guarantee(PulsarDeliveryGuarantee::ExactlyOnce)
        .with_batch_size(2);
    let mut writer = sink.create_writer()?;
    let mut committer = sink.create_committer()?.unwrap();
    for i in 0..5 {
        writer.write(&message(i), None)?;
    }
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    writer.flush(true)?;
    let prepared = roundtrip(&writer.prepare_commit()?);
    assert_eq!(prepared.len(), 1);
    assert!(writer.prepare_commit()?.is_empty());
    assert_eq!(broker.partitions("events")?, [(0, 0), (1, 0)]);
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    let mut batch = [CommitRequest::new(prepared[0].clone())];
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::Committed);
    // Retry the serialized transaction on a new committer with a fresh Pending request.
    let mut replay = [CommitRequest::new(prepared[0].clone())];
    sink.create_committer()?.unwrap().commit(&mut replay)?;
    assert_eq!(replay[0].status, CommitStatus::AlreadyCommitted);
    assert!(committer.abort(&prepared[0]).is_err());
    assert_eq!(broker.partitions("events")?, [(0, 3), (1, 2)]);
    for _ in 0..2 {
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    }
    let saved = roundtrip(&reader.snapshot_state(1)?);
    reader.close()?;
    let mut reader = source.restore(saved)?;
    while reader.poll_next(&mut output)? == InputStatus::MoreAvailable {}
    assert_eq!(values(&output), [0, 1, 2, 3, 4]);
    reader.snapshot_state(2)?;
    assert_eq!(
        broker.acknowledged("live", "events", 0)?.unwrap().entry_id,
        2
    );

    writer.write(&message(5), None)?;
    let aborted = writer.prepare_commit()?.remove(0);
    committer.abort(&aborted)?;
    assert!(committer
        .commit(&mut [CommitRequest::new(aborted)])
        .is_err());
    writer.write(&message(6), None)?;
    writer.flush(false)?;
    writer.close()?;
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    assert_eq!(broker.partitions("events")?, [(0, 3), (1, 2)]);
    Ok(())
}

#[test]
fn exactly_once_checkpoint_visibility_replay_and_rollback() -> Result<()> {
    check_transactions(PulsarBroker::new())
}

#[test]
fn loopback_transactions_and_recovery_use_tcp() -> Result<()> {
    let server = PulsarMockServer::start()?;
    assert!(server.service_url.starts_with("pulsar://127.0.0.1:"));
    let client = PulsarBroker::connect(&server.service_url)?;
    check_transactions(client.clone())?;
    assert_eq!(server.broker.partitions("events")?, [(0, 3), (1, 2)]);
    let mut writer = PulsarSink::new(client.clone()).create_writer()?;
    writer.write(&message(7), None)?;
    writer.flush(true)?;
    assert_eq!(
        server.broker.read_committed("events", 0, 3)?[0].payload,
        [7]
    );
    drop(server);
    assert!(client.partitions("events").is_err());
    Ok(())
}

#[test]
fn staged_batch_retries_and_partial_commit_replay_are_idempotent() -> Result<()> {
    let broker = PulsarBroker::new();
    let tx = broker.begin_tx()?;
    broker.stage_tx(tx, 0, vec![message(0)])?;
    broker.stage_tx(tx, 0, vec![message(0)])?;
    assert!(broker.stage_tx(tx, 0, vec![message(1)]).is_err());
    assert!(broker.stage_tx(tx, 2, vec![message(1)]).is_err());
    assert!(broker.read_committed("events", 0, 0)?.is_empty());
    let sink = PulsarSink::new(broker.clone())
        .with_delivery_guarantee(PulsarDeliveryGuarantee::ExactlyOnce);
    let mut requests = [tx, u64::MAX]
        .map(|transaction_id| CommitRequest::new(PulsarCommittable { transaction_id }));
    let mut committer = sink.create_committer()?.unwrap();
    assert!(committer.commit(&mut requests).is_err());
    assert_eq!(requests[0].status, CommitStatus::Committed);
    requests[1].committable.transaction_id = broker.begin_tx()?;
    committer.commit(&mut requests)?;
    assert_eq!(requests[0].status, CommitStatus::AlreadyCommitted);
    assert_eq!(requests[1].status, CommitStatus::Committed);
    assert_eq!(broker.read_committed("events", 0, 0)?.len(), 1);
    Ok(())
}

fn registry() -> Result<FactoryRegistry> {
    let mut registry = FactoryRegistry::new();
    register_builtin_connector_factories(&mut registry)?;
    flink_formats::register_builtin_format_factories(&mut registry)?;
    Ok(registry)
}

fn context(service_url: &str, format: &str) -> DynamicTableFactoryContext {
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ])
    .with_primary_key(vec!["id".into()]);
    let options = [
        ("connector", "pulsar"),
        ("service-url", service_url),
        ("topics", "events"),
        ("subscription-name", "table-scan"),
        ("subscription-type", "key-shared"),
        ("sink.delivery-guarantee", "exactly-once"),
        ("sink.routing-mode", "key-hash"),
        ("format", format),
    ]
    .into_iter()
    .map(|(k, v)| (k.into(), v.into()))
    .collect();
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("catalog", "db", "events"),
        CatalogTable::new(schema, options),
    )
}

fn row(id: i32, name: &str) -> RowData {
    RowData::insert(vec![FieldValue::Int(id), FieldValue::VarChar(name.into())])
}

#[test]
fn table_registry_formats_routing_and_subscription_offsets() -> Result<()> {
    let registry = registry()?;
    let server = PulsarMockServer::start()?;
    for (url, format) in [
        ("mem://pulsar-json", "json"),
        (server.service_url.as_str(), "csv"),
    ] {
        let broker = PulsarBroker::connect(url)?;
        broker.create_topic("events", 3)?;
        let mut c = context(url, format);
        if format == "json" {
            c.catalog_table
                .options
                .insert("json.pretty".into(), "true".into());
        }
        let rows = [row(1, "a,b"), row(1, "新しい")];
        let sink = FactoryUtil::create_dynamic_table_sink(&registry, &c)?;
        let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
        assert_eq!(sink.write_rows(&rows)?, 2);
        let partitions = broker.partitions("events")?;
        let p = partitions.iter().find(|(_, len)| *len == 2).unwrap().0;
        let messages = broker.read_committed("events", p, 0)?;
        assert!(messages[0].key.is_some());
        assert_eq!(messages[0].key, messages[1].key);
        if format == "json" {
            assert!(messages[0].payload.contains(&b'\n'));
        }
        assert_eq!(source.scan_rows()?, rows);
        assert!(source.scan_rows()?.is_empty());
        let start = "source.start.message-id";
        for (cursor, expected) in [
            ("earliest", &rows[..]),
            ("0:1:-1", &rows[1..]),
            ("latest", &rows[2..]),
        ] {
            c.catalog_table.options.insert(start.into(), cursor.into());
            assert_eq!(
                FactoryUtil::create_dynamic_table_source(&registry, &c)?.scan_rows()?,
                expected
            );
        }
    }
    Ok(())
}

#[test]
fn multi_topic_round_robin_and_failed_decode_does_not_acknowledge() -> Result<()> {
    let registry = registry()?;
    let url = "mem://pulsar-multiple";
    let mut c = context(url, "json");
    for (key, value) in [
        ("topics", "a; b"),
        ("sink.routing-mode", "round-robin"),
        ("subscription-type", "shared"),
        ("sink.delivery-guarantee", "at-least-once"),
    ] {
        c.catalog_table.options.insert(key.into(), value.into());
    }
    let rows = [row(1, "a"), row(2, "b"), row(3, "c")];
    let broker = PulsarBroker::connect(url)?;
    FactoryUtil::create_dynamic_table_sink(&registry, &c)?.write_rows(&rows)?;
    assert_eq!(broker.partitions("a")?, [(0, 2)]);
    assert_eq!(broker.partitions("b")?, [(0, 1)]);
    let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
    broker.append(PulsarMessage::new("b", b"malformed".to_vec()))?;
    assert!(source.scan_rows().is_err());
    for topic in ["a", "b"] {
        assert_eq!(broker.acknowledged("table-scan", topic, 0)?, None);
    }
    Ok(())
}

#[test]
fn table_option_validation_and_source_only_subscription() -> Result<()> {
    let registry = registry()?;
    let valid = context("mem://pulsar-validation", "json");
    for (key, value) in [
        ("service-url", "http://broker:80"),
        ("service-url", "pulsar://127.0.0.1:0"),
        ("service-url", "mem://"),
        ("topics", " "),
        ("topics", "a,,b"),
        ("topics", "a;a"),
        ("subscription-name", " "),
        ("subscription-type", "unknown"),
        ("source.start.message-id", "earlier"),
        ("source.start.message-id", "0:-1:-1"),
        ("source.start.message-id", "0:3:2:0"),
        ("sink.delivery-guarantee", "twice"),
        ("sink.routing-mode", "random"),
        ("format", "unregistered"),
        ("unknown-option", "1"),
    ] {
        let mut c = valid.clone();
        c.catalog_table.options.insert(key.into(), value.into());
        assert!(
            FactoryUtil::create_dynamic_table_source(&registry, &c).is_err(),
            "{key}={value}"
        );
        assert!(
            FactoryUtil::create_dynamic_table_sink(&registry, &c).is_err(),
            "{key}={value}"
        );
    }
    for key in ["service-url", "topics", "format", "subscription-name"] {
        let mut c = valid.clone();
        c.catalog_table.options.remove(key);
        assert!(
            FactoryUtil::create_dynamic_table_source(&registry, &c).is_err(),
            "{key}"
        );
        assert_eq!(
            FactoryUtil::create_dynamic_table_sink(&registry, &c).is_ok(),
            key == "subscription-name"
        );
    }
    Ok(())
}

#[test]
fn binary_base_command_and_message_id_match_pulsar_proto() -> Result<()> {
    use wire_protocol::{decode_id, encode_frame, encode_id, read_frame, Fields, Proto};

    // Fixture bytes use PulsarApi.proto field tags, independently of the decoder.
    let connect = Proto::default().bytes(1, b"v").uint(4, 17);
    let frame = encode_frame(2, &connect.0, None)?;
    assert_eq!(
        frame,
        [0, 0, 0, 13, 0, 0, 0, 9, 8, 2, 18, 5, 10, 1, b'v', 32, 17]
    );
    let decoded = read_frame(&mut frame.as_slice())?;
    assert_eq!(decoded.kind, 2);
    assert_eq!(Fields::parse(&decoded.body)?.uint(4)?, 17);
    let id = PulsarMessageId::new(300, 4, 2);
    let encoded = [8, 0xac, 2, 16, 4, 24, 2];
    assert_eq!(encode_id(id), encoded);
    assert_eq!(decode_id(&encoded)?, id);
    assert_eq!(decode_id(&encoded[..5])?, PulsarMessageId::new(300, 4, -1));
    let earliest = PulsarMessageId::new(u64::MAX, u64::MAX, -1);
    assert_eq!(decode_id(&encode_id(earliest))?, earliest);
    let seek = Proto::default().uint(1, 8).uint(2, 9).bytes(3, &encoded);
    let command = encode_frame(28, &seek.0, None)?;
    assert_eq!(&command[8..13], &[8, 28, 0xe2, 1, 13]);
    let decoded = read_frame(&mut command.as_slice())?;
    assert_eq!(decode_id(Fields::parse(&decoded.body)?.bytes(3)?)?, id);

    // Unknown fixed32, fixed64, varint and length-delimited fields.
    let mut extra = encoded.to_vec();
    extra.extend([37, 1, 2, 3, 4, 41, 1, 2, 3, 4, 5, 6, 7, 8, 48, 3, 58, 1, 4]);
    assert_eq!(decode_id(&extra)?, id);
    for bad in [
        &[8, 1][..],
        &[8, 1, 16, 0x80],
        &[0, 8, 1, 16, 2],
        &[8, 1, 16, 2, 34, 5, 0],
        &[8, 1, 16, 2, 37, 0],
        &[8, 1, 16, 2, 39],
        &[
            8, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2, 16, 1,
        ],
    ] {
        assert!(decode_id(bad).is_err(), "{bad:?}");
    }
    Ok(())
}

#[test]
fn binary_metadata_crc32c_and_corrupt_frames() -> Result<()> {
    use wire_protocol::{crc32c, encode_frame, read_frame, MessageMetadata};

    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    assert_eq!(crc32c(&[]), 0);
    let mut metadata = MessageMetadata {
        producer_name: "p".into(),
        sequence_id: 8,
        publish_time: 123,
        key: Some(b"key".to_vec()),
        event_time: Some(45),
    };
    let bytes = [10, 1, b'p', 16, 8, 24, 123, 50, 3, b'k', b'e', b'y', 96, 45];
    assert_eq!(metadata.encode()?, bytes);
    assert_eq!(MessageMetadata::decode(&bytes)?, metadata);
    let payload = b"\x00\xffpayload";
    let command = [8, 7, 16, 8, 24, 1];
    let frame = encode_frame(6, &command, Some((&bytes, payload)))?;
    assert_eq!(&frame[18..20], &[0x0e, 0x01]);
    assert_eq!(&frame[20..24], &crc32c(&frame[24..]).to_be_bytes());
    assert_eq!(&frame[24..28], &[0, 0, 0, 14]);
    let decoded = read_frame(&mut frame.as_slice())?;
    assert_eq!(decoded.kind, 6);
    assert_eq!(decoded.body, command);
    let (decoded_metadata, decoded_payload) = decoded.message.unwrap();
    assert_eq!(decoded_metadata, metadata);
    assert_eq!(decoded_payload, payload);
    for len in 0..frame.len() {
        assert!(read_frame(&mut &frame[..len]).is_err());
    }
    for index in [0, 4, 9, 10, 18, 21, 27, 30, frame.len() - 1] {
        let mut bad = frame.clone();
        bad[index] ^= 0xff;
        assert!(read_frame(&mut bad.as_slice()).is_err(), "byte {index}");
    }
    let mut invalid_size = frame.clone();
    invalid_size[24..28].copy_from_slice(&u32::MAX.to_be_bytes());
    let crc = crc32c(&invalid_size[24..]);
    invalid_size[20..24].copy_from_slice(&crc.to_be_bytes());
    assert!(read_frame(&mut invalid_size.as_slice()).is_err());
    assert!(encode_frame(9, &[], None).is_err());
    assert!(encode_frame(13, &[], Some((&bytes, payload))).is_err());
    assert!(MessageMetadata::decode(&bytes[3..]).is_err());
    for key in [
        None,
        Some(vec![]),
        Some(vec![0, 255, 0, 128]),
        Some(vec![255]),
    ] {
        metadata.key = key;
        metadata.event_time = None;
        assert_eq!(MessageMetadata::decode(&metadata.encode()?)?, metadata);
    }
    Ok(())
}

fn consume_until(reader: &mut PulsarReader, output: &mut Output, count: usize) -> Result<()> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(15);
    while output.records.len() < count {
        assert!(
            std::time::Instant::now() < deadline,
            "timed out waiting for message {count}"
        );
        assert_ne!(reader.poll_next(output)?, InputStatus::EndOfInput);
    }
    Ok(())
}

#[test]
fn test_real_pulsar_binary_produce_consume_ack_and_checkpoint_restore() -> Result<()> {
    let Ok(address) = std::env::var("M17_REAL_PULSAR_ADDR") else {
        return Ok(());
    };
    let url = format!("pulsar://{}", address.trim_start_matches("pulsar://"));
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let topic = format!("persistent://public/default/flink-m17-real-{nanos}");
    let subscription = format!("flink-m17-sub-{nanos}");
    let mut producer = PulsarBinaryClient::connect(&url)?;
    println!(
        "Pulsar server_version={} protocol_version={}",
        producer.server_version(),
        producer.protocol_version()
    );
    assert!(!producer.server_version().is_empty());
    assert!(producer.protocol_version() >= 17);
    producer.create_producer(&topic, Some(&format!("flink-producer-{nanos}")))?;
    let mut expected = Vec::new();
    let mut previous = None;
    for i in 0..8u8 {
        let key = if i % 2 == 0 {
            format!("key-{i}").into_bytes()
        } else {
            vec![b'k', i, 0xff]
        };
        let mut m = PulsarMessage::new(&topic, format!("record-{i}").into_bytes()).with_key(key);
        m.event_time = Some(1_730_000_000_000 + i64::from(i));
        let receipt = producer.send(&m)?;
        assert!(receipt.ledger_id <= i64::MAX as u64);
        assert!(receipt.entry_id <= i64::MAX as u64);
        let position = (receipt.ledger_id, receipt.entry_id);
        assert!(previous.is_none_or(|last| last < position), "{receipt:?}");
        previous = Some(position);
        m.message_id = receipt;
        expected.push(m);
    }
    producer.close_producer()?;
    drop(producer);

    // Inspect the durable cursor on a fresh socket before SEEK can change it.
    let verify_ack = |expected: PulsarMessageId| -> Result<PulsarBinaryClient> {
        let mut check = PulsarBinaryClient::connect(&url)?;
        check.subscribe(
            &topic,
            &subscription,
            SubscriptionType::Exclusive,
            PulsarInitialPosition::Earliest,
        )?;
        let (_, mark) = check.positions()?;
        assert_eq!(mark, Some(expected));
        Ok(check)
    };
    let source = PulsarSource::new(PulsarBroker::connect_binary(&url)?, &topic, &subscription);
    let mut reader = assigned(&source)?;
    let mut output = Output::new();
    let half = expected.len() / 2;
    consume_until(&mut reader, &mut output, half)?;
    let saved = roundtrip(&reader.snapshot_state(1)?);
    assert_eq!(saved.len(), 1);
    let last = expected[half - 1].message_id;
    assert_eq!(
        saved[0].current_message_id,
        PulsarMessageId::new(last.ledger_id, last.entry_id + 1, last.partition)
    );
    reader.close()?;
    drop(reader);
    verify_ack(last)?.close_consumer()?;

    let mut restored = source.restore(saved)?;
    consume_until(&mut restored, &mut output, expected.len())?;
    let final_state = restored.snapshot_state(2)?;
    let last = expected.last().unwrap().message_id;
    assert_eq!(
        final_state[0].current_message_id,
        PulsarMessageId::new(last.ledger_id, last.entry_id + 1, last.partition)
    );
    assert_eq!(
        restored.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    restored.close()?;
    assert_eq!(output.records.len(), expected.len());
    for (record, sent) in output.records.iter().zip(&expected) {
        assert_eq!(&record.value, sent);
        assert_eq!(record.timestamp, sent.event_time);
    }

    // A fresh join without SEEK also must see the final durable ACK.
    let mut check = verify_ack(last)?;
    assert_eq!(check.receive(std::time::Duration::from_millis(500))?, None);
    check.unsubscribe()?;
    Ok(())
}

// Exercise the production connector path offline. This scripted peer checks
// literal Pulsar command/field numbers and never uses the JSON mock.
#[test]
fn binary_sink_source_ping_ack_and_seek_across_ledgers() -> Result<()> {
    use std::{
        io::Write,
        net::{TcpListener, TcpStream},
        time::Duration,
    };
    use wire_protocol::{decode_id, encode_frame, encode_id, read_frame, Fields, Frame, Proto};

    fn read(stream: &mut TcpStream, kind: u32) -> Result<Frame> {
        let frame = read_frame(stream)?;
        assert_eq!(frame.kind, kind);
        Ok(frame)
    }

    fn reply(stream: &mut TcpStream, kind: u32, body: Proto) -> Result<()> {
        stream.write_all(&encode_frame(kind, &body.0, None)?)?;
        Ok(())
    }

    fn handshake(listener: &TcpListener) -> Result<TcpStream> {
        let (mut stream, _) = listener.accept()?;
        stream.set_read_timeout(Some(Duration::from_secs(5)))?;
        let connect = read(&mut stream, 2)?;
        let p = Fields::parse(&connect.body)?;
        assert!(!p.text(1)?.is_empty());
        assert_eq!(p.uint(4)?, 17);
        reply(&mut stream, 18, Proto::default())?;
        assert!(read(&mut stream, 19)?.body.is_empty());
        reply(
            &mut stream,
            3,
            Proto::default().bytes(1, b"3.3.2").uint(2, 17),
        )?;
        let lookup = read(&mut stream, 23)?;
        let p = Fields::parse(&lookup.body)?;
        assert_eq!(p.text(1)?, "events");
        reply(
            &mut stream,
            24,
            Proto::default().uint(3, 1).uint(4, p.uint(2)?),
        )?;
        Ok(stream)
    }

    fn join(stream: &mut TcpStream) -> Result<u64> {
        let frame = read(stream, 4)?;
        let p = Fields::parse(&frame.body)?;
        assert_eq!(p.text(1)?, "events");
        assert_eq!(p.text(2)?, "native");
        assert_eq!(p.uint(3)?, 0);
        assert_eq!(p.uint(13)?, 1);
        reply(stream, 13, Proto::default().uint(1, p.uint(5)?))?;
        p.uint(4)
    }

    fn close(stream: &mut TcpStream, kind: u32, id: u64) -> Result<()> {
        let frame = read(stream, kind)?;
        let p = Fields::parse(&frame.body)?;
        assert_eq!(p.uint(1)?, id);
        reply(stream, 13, Proto::default().uint(1, p.uint(2)?))
    }

    fn acknowledgement(
        stream: &mut TcpStream,
        consumer: u64,
        id: PulsarMessageId,
    ) -> Result<Proto> {
        let ack = read(stream, 10)?;
        let p = Fields::parse(&ack.body)?;
        assert_eq!(p.uint(1)?, consumer);
        assert_eq!(p.uint(2)?, 1);
        assert_eq!(decode_id(p.bytes(3)?)?, id);
        Ok(Proto::default().uint(1, consumer).uint(6, p.uint(8)?))
    }

    let listener = TcpListener::bind("127.0.0.1:0")?;
    let url = format!("pulsar://{}", listener.local_addr()?);
    let ids = [
        PulsarMessageId::new(101, 99, -1),
        PulsarMessageId::new(125, 0, -1),
    ];
    let peer = std::thread::spawn(move || -> Result<()> {
        let mut stream = handshake(&listener)?;
        let producer = read(&mut stream, 5)?;
        let p = Fields::parse(&producer.body)?;
        assert_eq!(p.text(1)?, "events");
        let producer_id = p.uint(2)?;
        reply(
            &mut stream,
            17,
            Proto::default()
                .uint(1, p.uint(3)?)
                .bytes(2, b"broker-name")
                .uint(3, 40),
        )?;
        let mut deliveries = Vec::new();
        for (index, id) in ids.into_iter().enumerate() {
            let send = read(&mut stream, 6)?;
            let p = Fields::parse(&send.body)?;
            assert_eq!(p.uint(1)?, producer_id);
            assert_eq!(p.uint(2)?, 41 + index as u64);
            assert_eq!(p.uint(3)?, 1);
            let (metadata, payload) = send.message.unwrap();
            assert_eq!(metadata.producer_name, "broker-name");
            assert_eq!(metadata.sequence_id, p.uint(2)?);
            assert_eq!(metadata.event_time, Some(700 + index as i64));
            assert_eq!(metadata.key, Some(vec![index as u8, 0xff]));
            assert_eq!(payload, [index as u8]);
            deliveries.push((metadata.encode()?, payload));
            let receipt = Proto::default()
                .uint(1, producer_id)
                .uint(2, p.uint(2)?)
                .bytes(3, &encode_id(id));
            reply(&mut stream, 7, receipt)?;
        }
        close(&mut stream, 15, producer_id)?;
        drop(stream);
        for (index, (metadata, payload)) in deliveries.into_iter().enumerate() {
            let mut stream = handshake(&listener)?;
            let mut consumer = join(&mut stream)?;
            if index == 1 {
                let seek = read(&mut stream, 28)?;
                let p = Fields::parse(&seek.body)?;
                assert_eq!(p.uint(1)?, consumer);
                assert_eq!(decode_id(p.bytes(3)?)?, PulsarMessageId::new(101, 100, -1));
                reply(
                    &mut stream,
                    16,
                    Proto::default().uint(1, consumer).uint(2, u64::MAX),
                )?;
                reply(&mut stream, 13, Proto::default().uint(1, p.uint(2)?))?;
                let fresh = join(&mut stream)?;
                assert_ne!(fresh, consumer);
                consumer = fresh;
            }
            let flow = read(&mut stream, 11)?;
            let p = Fields::parse(&flow.body)?;
            assert_eq!(p.uint(1)?, consumer);
            assert_eq!(p.uint(2)?, 1);
            let body = Proto::default()
                .uint(1, consumer)
                .bytes(2, &encode_id(ids[index]));
            let delivery = encode_frame(9, &body.0, Some((&metadata, &payload)))?;
            stream.write_all(&delivery[..3])?;
            stream.write_all(&delivery[3..])?;
            if index == 0 {
                let failed = acknowledgement(&mut stream, consumer, ids[index])?;
                reply(
                    &mut stream,
                    38,
                    failed.uint(4, 2).bytes(5, b"persistence error"),
                )?;
            }
            let ack = acknowledgement(&mut stream, consumer, ids[index])?;
            reply(&mut stream, 38, ack)?;
            close(&mut stream, 16, consumer)?;
        }
        let mut stream = handshake(&listener)?;
        let consumer = join(&mut stream)?;
        let positions = read(&mut stream, 29)?;
        let p = Fields::parse(&positions.body)?;
        assert_eq!(p.uint(1)?, consumer);
        let last = encode_id(ids[1]);
        let response = Proto::default()
            .bytes(1, &last)
            .uint(2, p.uint(2)?)
            .bytes(3, &last);
        reply(&mut stream, 30, response)?;
        close(&mut stream, 16, consumer)?;
        Ok(())
    });

    let broker = PulsarBroker::connect_binary(&url)?;
    let mut writer = PulsarSink::new(broker.clone()).create_writer()?;
    for i in 0..2u8 {
        writer.write(&message(i).with_key([i, 0xff]), Some(700 + i64::from(i)))?;
    }
    writer.close()?;
    let source = PulsarSource::new(broker, "events", "native");
    let mut output = Output::new();
    let mut first = assigned(&source)?;
    consume_until(&mut first, &mut output, 1)?;
    // No checkpoint may be returned until the broker confirms the ACK.
    let failed = first.snapshot_state(1).unwrap_err();
    assert!(failed.message.contains("persistence error"));
    let checkpoint = roundtrip(&first.snapshot_state(1)?);
    first.close()?;
    let mut second = source.restore(checkpoint)?;
    consume_until(&mut second, &mut output, 2)?;
    let checkpoint = second.snapshot_state(2)?;
    assert_eq!(
        checkpoint[0].current_message_id,
        PulsarMessageId::new(125, 1, -1)
    );
    second.close()?;
    let bounded = source.with_stop_cursor(StopCursor::Latest);
    assert_eq!(
        assigned(&bounded)?.poll_next(&mut output)?,
        InputStatus::EndOfInput
    );
    peer.join().unwrap()?;
    assert_eq!(values(&output), [0, 1]);
    for (index, record) in output.records.iter().enumerate() {
        assert_eq!(record.value.message_id, ids[index]);
        assert_eq!(record.value.key, Some(vec![index as u8, 0xff]));
        assert_eq!(record.timestamp, Some(700 + index as i64));
    }
    Ok(())
}
