use super::{
    wire_protocol::*, KafkaBroker, KafkaPartitionSplit, KafkaReader, KafkaRecord, KafkaSink,
    KafkaSource, KafkaTopicPartition, Request,
};
use crate::{
    CollectingReaderOutput, CommitRequest, CommitStatus, Committer, InputStatus, Sink, SinkWriter,
    Source, SourceReader, SplitEnumerator,
};
use rh_common_error::Result;
use std::{
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn codec_sanity() -> Result<()> {
    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    let mut encoded = Vec::new();
    encode_varint(-65, &mut encoded);
    encode_varlong(i64::MIN, &mut encoded);
    let mut pos = 0;
    assert_eq!(decode_varint(&encoded, &mut pos)?, -65);
    assert_eq!(decode_varlong(&encoded, &mut pos)?, i64::MIN);
    assert_eq!(encoded.len(), pos);

    let record = RawRecordInput::new(None, Some(b"payload".to_vec()), 123);
    let batch = encode_record_batch_v2(
        &[record.clone()],
        &RecordBatchEncodeOptions::non_transactional(),
    )?;
    let decoded = decode_record_batches_v2(&batch)?;
    assert_eq!(decoded[0].records[0].value, record.value);
    assert_eq!(decoded[0].next_offset, 1);
    Ok(())
}

fn bounded_reader(broker: &KafkaBroker, topic: &str) -> Result<KafkaReader> {
    let source = KafkaSource::new(broker.clone(), topic).with_boundedness(true);
    let splits = source.create_enumerator()?.snapshot_state(0)?;
    let mut reader = source.restore(splits)?;
    reader.notify_no_more_splits()?;
    Ok(reader)
}

fn collect(reader: &mut KafkaReader, count: usize) -> Result<Vec<KafkaRecord>> {
    let mut output = CollectingReaderOutput::new();
    for _ in 0..count {
        assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    }
    assert_eq!(output.records.len(), count);
    Ok(output.records.into_iter().map(|r| r.value).collect())
}

fn assert_end(reader: &mut KafkaReader) -> Result<()> {
    let mut output = CollectingReaderOutput::new();
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
    assert!(output.records.is_empty());
    assert!(reader.snapshot_state(1)?.is_empty());
    Ok(())
}

fn values(records: &[KafkaRecord]) -> Vec<u8> {
    records
        .iter()
        .map(|record| {
            assert_eq!(record.value.len(), 1);
            record.value[0]
        })
        .collect()
}

// EndTxn can acknowledge before the coordinator's control batches are visible.
fn wait_for_markers(broker: &KafkaBroker, topic: &str, ends: [u64; 2]) -> Result<()> {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let partitions = broker.partitions(topic)?;
        let actual: Vec<_> = partitions.iter().map(|(_, offset)| *offset).collect();
        if actual == ends {
            return Ok(());
        }
        assert!(
            Instant::now() < deadline,
            "waiting for offsets {ends:?}, got {actual:?}"
        );
        thread::sleep(Duration::from_millis(25));
    }
}

#[test]
fn test_crc32c_and_zigzag_varint_codec() -> Result<()> {
    assert_eq!(crc32c(b""), 0x0000_0000);
    assert_eq!(crc32c(b"123456789"), 0xe306_9283);
    assert_eq!(crc32c(&[0u8; 32]), 0x8a91_36aa);
    assert_eq!(crc32c(&[0xffu8; 32]), 0x62a8_ab43);

    for v in [0, -1, 1, -2, 2, -64, 64, -12345, 12345, i32::MIN, i32::MAX] {
        let mut buf = Vec::new();
        encode_varint(v, &mut buf);
        let mut pos = 0;
        assert_eq!(decode_varint(&buf, &mut pos)?, v);
        assert_eq!(pos, buf.len());
    }
    for v in [0i64, -1, 1, -65536, 65536, i64::MIN, i64::MAX] {
        let mut buf = Vec::new();
        encode_varlong(v, &mut buf);
        let mut pos = 0;
        assert_eq!(decode_varlong(&buf, &mut pos)?, v);
        assert_eq!(pos, buf.len());
    }
    Ok(())
}

#[test]
fn test_record_batch_v2_roundtrip_transactional_and_control_skipping() -> Result<()> {
    let mut normal_opts = RecordBatchEncodeOptions::non_transactional();
    normal_opts.base_offset = 0;
    let normal_batch = encode_record_batch_v2(
        &[
            RawRecordInput::new(
                Some(b"k0".to_vec()),
                Some(b"v0".to_vec()),
                1_700_000_000_000,
            ),
            RawRecordInput::new(None, Some(b"v1".to_vec()), 1_700_000_000_025),
        ],
        &normal_opts,
    )?;

    let mut aborted_opts = RecordBatchEncodeOptions::transactional(42, 0, 0);
    aborted_opts.base_offset = 2;
    let aborted_batch = encode_record_batch_v2(
        &[RawRecordInput::new(
            Some(b"aborted".to_vec()),
            Some(b"bad".to_vec()),
            1_700_000_000_050,
        )],
        &aborted_opts,
    )?;
    let abort_ctrl = encode_control_batch_v2(3, 1_700_000_000_060, 42, 0, false)?;

    let mut committed_opts = RecordBatchEncodeOptions::transactional(42, 1, 0);
    committed_opts.base_offset = 4;
    let committed_batch = encode_record_batch_v2(
        &[RawRecordInput::new(
            Some(b"k4".to_vec()),
            Some(b"v4".to_vec()),
            1_700_000_000_070,
        )],
        &committed_opts,
    )?;
    let commit_ctrl = encode_control_batch_v2(5, 1_700_000_000_080, 42, 1, true)?;

    let mut stream = Vec::new();
    for part in [
        &normal_batch,
        &aborted_batch,
        &abort_ctrl,
        &committed_batch,
        &commit_ctrl,
    ] {
        stream.extend_from_slice(part);
    }

    let batches = decode_record_batches_v2(&stream)?;
    assert_eq!(batches.len(), 5);
    assert!(!batches[0].is_transactional && !batches[0].is_control);
    assert!(batches[1].is_transactional && !batches[1].is_control);
    assert!(batches[2].is_transactional && batches[2].is_control);
    assert_eq!(batches[2].control_type, Some(CONTROL_RECORD_ABORT));
    assert!(batches[2].records.is_empty());
    assert!(batches[4].is_control && batches[4].control_type == Some(CONTROL_RECORD_COMMIT));

    let filtered = filter_fetch_batches(
        &batches,
        0,
        ISOLATION_READ_COMMITTED,
        &[AbortedTxn {
            producer_id: 42,
            first_offset: 2,
        }],
    );
    assert_eq!(filtered.next_fetch_offset, 6);
    assert_eq!(
        filtered
            .records
            .iter()
            .map(|r| r.offset)
            .collect::<Vec<_>>(),
        [0, 1, 4]
    );
    Ok(())
}

#[test]
fn test_real_kafka_produce_consume_2pc_and_checkpoint_restore() -> Result<()> {
    codec_sanity()?;
    let addr = match std::env::var("M14_REAL_KAFKA_ADDR") {
        Ok(addr) => addr,
        Err(std::env::VarError::NotPresent) => return Ok(()),
        Err(error) => panic!("invalid Kafka address: {error}"),
    };
    let servers = format!("kafka://{addr}");
    let broker = KafkaBroker::connect(&servers);
    let versions = broker.api_versions()?;
    for (key, version) in [
        (0, 7),
        (1, 4),
        (2, 1),
        (3, 1),
        (10, 1),
        (18, 2),
        (19, 1),
        (22, 0),
        (24, 0),
        (26, 0),
    ] {
        let (min, max) = versions[&key];
        assert!(
            (min..=max).contains(&version),
            "Kafka API {key} v{version} unavailable"
        );
    }
    for version in [1, 2] {
        assert_eq!(broker.wire_client()?.api_versions(version)?, versions);
    }
    let suffix = format!(
        "{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let topic = format!("m14-wire-{suffix}");
    let p0 = KafkaTopicPartition::new(&topic, 0);
    let p1 = KafkaTopicPartition::new(&topic, 1);
    broker.create_topic(&topic, 2)?;
    broker.create_topic(&topic, 2)?; // TOPIC_ALREADY_EXISTS
    assert_eq!(
        broker.partitions(&topic)?,
        [(p0.clone(), 0), (p1.clone(), 0)]
    );

    let mut first = KafkaRecord::new(&topic, 0, [0]);
    first.key = Some(b"key".to_vec());
    first.timestamp = Some(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64,
    );
    broker.append(first.clone())?;
    broker.append(KafkaRecord::new(&topic, 0, [1]))?;
    let mut reader = bounded_reader(&broker, &topic)?;
    let initial = collect(&mut reader, 2)?;
    assert_eq!(initial[0], first);
    assert_eq!(values(&initial), [0, 1]);
    assert_end(&mut reader)?;

    let sink = KafkaSink::new(broker.clone());
    let mut writer = sink.create_writer()?;
    let mut committer = sink.create_committer()?.unwrap();
    writer.begin_transaction()?;
    for (partition, value) in [(0, 2), (1, 4), (0, 3)] {
        writer.write(&KafkaRecord::new(&topic, partition, [value]), None)?;
    }
    let mut prepared = writer.prepare_commit()?;
    assert_eq!(prepared.len(), 1);
    let aborted = prepared.pop().unwrap();
    assert_eq!(values(&broker.read_uncommitted(&p0, 2)?), [2, 3]);
    assert_eq!(values(&broker.read_uncommitted(&p1, 0)?), [4]);
    assert_eq!(values(&broker.read_committed(&p0, 0)?), [0, 1]);
    assert!(broker.read_committed(&p1, 0)?.is_empty());
    assert_eq!(
        broker
            .request(Request::Read(p0.clone(), 2, 1))?
            .next_fetch_offset,
        2
    );
    committer.abort(&aborted)?;
    committer.abort(&aborted)?;
    assert!(committer
        .commit(&mut [CommitRequest::new(aborted)])
        .is_err());
    wait_for_markers(&broker, &topic, [5, 2])?;
    assert_eq!(values(&broker.read_committed(&p0, 0)?), [0, 1]);
    assert!(broker.read_committed(&p1, 0)?.is_empty());
    assert_eq!(values(&broker.read_uncommitted(&p0, 2)?), [2, 3]);
    let skipped = broker.request(Request::Read(p0.clone(), 2, 1))?;
    assert!(skipped.records.is_empty());
    assert_eq!(skipped.next_fetch_offset, 5);
    let mut after_abort = bounded_reader(&broker, &topic)?;
    assert_eq!(values(&collect(&mut after_abort, 2)?), [0, 1]);
    assert_end(&mut after_abort)?;

    writer.begin_transaction()?;
    for (partition, value) in [(0, 5), (0, 6), (1, 8), (0, 7)] {
        writer.write(&KafkaRecord::new(&topic, partition, [value]), None)?;
    }
    let mut batch: Vec<_> = writer
        .prepare_commit()?
        .into_iter()
        .map(CommitRequest::new)
        .collect();
    assert_eq!(batch.len(), 1);
    assert!(broker.read_committed(&p0, 2)?.is_empty());
    assert_eq!(values(&broker.read_uncommitted(&p0, 5)?), [5, 6, 7]);
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::Committed);
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::AlreadyCommitted);
    assert!(committer.abort(&batch[0].committable).is_err());
    wait_for_markers(&broker, &topic, [9, 4])?;
    assert_eq!(values(&broker.read_committed(&p0, 0)?), [0, 1, 5, 6, 7]);
    assert_eq!(values(&broker.read_committed(&p1, 0)?), [8]);
    assert_eq!(values(&broker.read_committed(&p0, 6)?), [6, 7]);
    let mut reader = KafkaSource::new(broker.clone(), &topic)
        .restore(vec![KafkaPartitionSplit::new(p0.clone(), 2, Some(9))])?;
    reader.notify_no_more_splits()?;
    let first_visible = collect(&mut reader, 1)?;
    assert_eq!(first_visible[0].offset, 5);
    assert_eq!(reader.snapshot_state(1)?[0].offset, 6);
    assert_eq!(values(&collect(&mut reader, 2)?), [6, 7]);
    assert_end(&mut reader)?; // trailing commit marker

    let checkpoint_topic = format!("m14-restore-{suffix}");
    broker.create_topic(&checkpoint_topic, 1)?;
    for value in 0..6 {
        broker.append(KafkaRecord::new(&checkpoint_topic, 0, [value]))?;
    }
    let mut reader = bounded_reader(&broker, &checkpoint_topic)?;
    let mut all = collect(&mut reader, 3)?;
    let splits = reader.snapshot_state(1)?;
    assert_eq!(splits.len(), 1);
    assert_eq!((splits[0].offset, splits[0].end), (3, Some(6)));
    drop(reader);
    let restored_source =
        KafkaSource::new(KafkaBroker::connect(&servers), checkpoint_topic).with_boundedness(true);
    let mut restored = restored_source.restore(splits)?;
    all.extend(collect(&mut restored, 3)?);
    restored.notify_no_more_splits()?;
    assert_end(&mut restored)?;
    assert_eq!(values(&all), [0, 1, 2, 3, 4, 5]);
    assert_eq!(
        all.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [0, 1, 2, 3, 4, 5]
    );
    Ok(())
}

#[test]
fn classic_frames_and_response_headers() -> Result<()> {
    let body = [0xaa, 0xbb];
    assert_eq!(
        encode_request_frame_v0(18, 0, 123, &body)?,
        [0, 0, 0, 10, 0, 18, 0, 0, 0, 0, 0, 123, 0xaa, 0xbb]
    );
    assert_eq!(
        encode_request_frame_v1(1, 4, 123, Some("id"), &body)?,
        [0, 0, 0, 14, 0, 1, 0, 4, 0, 0, 0, 123, 0, 2, b'i', b'd', 0xaa, 0xbb]
    );
    let nullable = encode_request_frame_v1(18, 2, 1, None, &[])?;
    assert_eq!(&nullable[12..], &[0xff, 0xff]);
    assert_eq!(
        decode_response_header_v0(&[0, 0, 0, 123, 0xaa, 0xbb])?,
        (123, &body[..])
    );
    assert_eq!(
        decode_response_header_v1(&[0, 0, 0, 123, 1, 7, 1, 42, 0xaa, 0xbb])?,
        (123, &body[..])
    );
    assert!(decode_response_header_v0(&[0, 0, 0]).is_err());
    assert!(decode_response_header_v1(&[0, 0, 0, 0, 1, 7, 5, 42]).is_err());
    Ok(())
}

#[test]
fn zigzag_known_bytes_and_invalid_inputs() {
    for (n, bytes) in [
        (-1, &[1][..]),
        (1, &[2]),
        (-64, &[127]),
        (64, &[128, 1]),
        (-65, &[129, 1]),
        (i32::MIN, &[255, 255, 255, 255, 15]),
    ] {
        let mut encoded = Vec::new();
        encode_varint(n, &mut encoded);
        assert_eq!(encoded, bytes);
        encoded.clear();
        encode_varlong(i64::from(n), &mut encoded);
        assert_eq!(encoded, bytes);
    }
    assert!(decode_varint(&[128], &mut 0).is_err());
    assert!(decode_varint(&[255, 255, 255, 255, 16], &mut 0).is_err());
    assert!(decode_varlong(&[128; 9], &mut 0).is_err());
    assert!(decode_varlong(&[255; 10], &mut 0).is_err());
}

#[test]
fn batch_fields_crc_and_partial_fetch() -> Result<()> {
    let mut options = RecordBatchEncodeOptions::transactional(987, 3, 21);
    options.base_offset = 81;
    options.partition_leader_epoch = 7;
    let mut first = RawRecordInput::new(Some(vec![]), Some(vec![0xff; 200]), 1234);
    first.headers = vec![("a".into(), Some(vec![1, 2])), ("b".into(), None)];
    let second = RawRecordInput::new(None, None, 1000);
    let records = [first, second];
    let mut bytes = encode_record_batch_v2(&records, &options)?;
    let decoded = decode_record_batches_v2(&bytes)?;
    let batch = &decoded[0];
    assert_eq!(
        batch.header,
        RecordBatchHeader {
            base_offset: 81,
            batch_length: bytes.len() as i32 - 12,
            partition_leader_epoch: 7,
            magic: 2,
            crc32c: crc32c(&bytes[21..]),
            attributes: 0x0010,
            last_offset_delta: 1,
            base_timestamp: 1234,
            max_timestamp: 1234,
            producer_id: 987,
            producer_epoch: 3,
            base_sequence: 21,
            records_count: 2,
        }
    );
    for (index, (decoded, input)) in batch.records.iter().zip(&records).enumerate() {
        assert_eq!(decoded.offset, 81 + index as i64);
        assert_eq!(decoded.timestamp, input.timestamp);
        assert_eq!(decoded.key, input.key);
        assert_eq!(decoded.value, input.value);
    }
    assert_eq!(batch.next_offset, 83);
    let filtered = filter_fetch_batches(&decoded, 82, ISOLATION_READ_COMMITTED, &[]);
    assert_eq!(filtered.records, batch.records[1..]);
    assert_eq!(filtered.next_fetch_offset, 83);

    assert!(decode_record_batches_v2(&bytes[..bytes.len() - 1]).is_err());
    let mut partial = bytes.clone();
    partial.extend_from_slice(&bytes[..30]);
    assert_eq!(decode_record_batches_v2(&partial)?, decoded);
    bytes[16] = 1;
    assert!(decode_record_batches_v2(&bytes).is_err());
    bytes[16] = 2;
    bytes[61] ^= 0x01;
    assert!(decode_record_batches_v2(&bytes)
        .unwrap_err()
        .message
        .contains("CRC32C"));
    Ok(())
}

#[test]
fn interleaved_aborts_do_not_hide_other_producers_or_later_commits() -> Result<()> {
    let mut bytes = Vec::new();
    for (offset, producer) in [(10, 5), (11, 8), (12, 9), (13, 5)] {
        let mut options = RecordBatchEncodeOptions::transactional(producer, 0, 0);
        options.base_offset = offset;
        bytes.extend(encode_record_batch_v2(
            &[RawRecordInput::new(None, Some(vec![offset as u8]), 100)],
            &options,
        )?);
    }
    bytes.extend(encode_control_batch_v2(14, 100, 8, 0, false)?);
    bytes.extend(encode_control_batch_v2(15, 100, 5, 0, false)?);
    bytes.extend(encode_control_batch_v2(16, 100, 9, 0, true)?);
    let mut options = RecordBatchEncodeOptions::transactional(5, 0, 2);
    options.base_offset = 17;
    bytes.extend(encode_record_batch_v2(
        &[RawRecordInput::new(None, Some(vec![17]), 101)],
        &options,
    )?);
    let batches = decode_record_batches_v2(&bytes)?;
    let aborted = [
        AbortedTxn {
            producer_id: 8,
            first_offset: 11,
        },
        AbortedTxn {
            producer_id: 5,
            first_offset: 9,
        },
    ];
    let committed = filter_fetch_batches(&batches, 10, ISOLATION_READ_COMMITTED, &aborted);
    assert_eq!(
        committed
            .records
            .iter()
            .map(|r| r.offset)
            .collect::<Vec<_>>(),
        [12, 17]
    );
    assert_eq!(committed.next_fetch_offset, 18);
    let all = filter_fetch_batches(&batches, 10, ISOLATION_READ_UNCOMMITTED, &aborted);
    assert_eq!(
        all.records.iter().map(|r| r.offset).collect::<Vec<_>>(),
        [10, 11, 12, 13, 17]
    );
    let skipped = filter_fetch_batches(&batches[..7], 13, ISOLATION_READ_COMMITTED, &aborted);
    assert!(skipped.records.is_empty());
    assert_eq!(skipped.next_fetch_offset, 17);
    Ok(())
}

#[test]
fn tcp_json_mock_keeps_its_frame_and_transactions() -> Result<()> {
    let listener = std::net::TcpListener::bind("127.0.0.1:0")?;
    let broker = KafkaBroker::connect(&format!("tcp://{}", listener.local_addr()?));
    let server = thread::spawn(move || -> Result<()> {
        let memory = KafkaBroker::new();
        for _ in 0..6 {
            memory.serve_connection(listener.accept()?.0)?;
        }
        Ok(())
    });
    let tp = KafkaTopicPartition::new("mock", 0);
    broker.create_topic(&tp.topic, 1)?;
    let sink = KafkaSink::new(broker.clone());
    let mut writer = sink.create_writer()?;
    writer.write(&KafkaRecord::new("mock", 0, [1]), None)?;
    let mut batch = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert!(broker.read_committed(&tp, 0)?.is_empty());
    let mut committer = sink.create_committer()?.unwrap();
    committer.commit(&mut batch)?;
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::AlreadyCommitted);
    assert_eq!(values(&broker.read_committed(&tp, 0)?), [1]);
    server.join().unwrap()?;
    let reply = super::Reply {
        next_fetch_offset: 99,
        ..Default::default()
    };
    assert_eq!(
        serde_json::to_value(reply).unwrap(),
        serde_json::json!({
            "number": 0, "records": [], "partitions": []
        })
    );
    Ok(())
}
