use flink_connectors::{
    CollectingReaderOutput, CommitRequest, CommitStatus, Committer, FileSink, FileSource,
    InputStatus, KafkaBroker, KafkaRecord, KafkaSink, KafkaSource, KafkaTopicPartition, Sink,
    SinkWriter, Source, SourceReader, SplitEnumerator,
};
use flink_core::Watermark;
use flink_end_to_end_tests::{
    connectors::read_bounded, fixtures::with_workspace, gateway::with_gateway, TestResult,
};
use flink_formats::{
    CsvFormat, CsvOptions, CsvRecord, DeserializationSchema, JsonFormat, SerializationSchema,
};
use flink_sql_client::Executor;
use flink_test_utils::TempDirGuard;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs;

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
struct Sale {
    item: String,
    units: u32,
}

#[tokio::test]
async fn terminal_watermark_flushes_out_of_order_json_windows_only_after_commit() -> TestResult {
    with_gateway(|gateway| async move {
        let workspace = TempDirGuard::new("flink_e2e_windows")?;
        let uri = format!("file://{}", workspace.path().display());
        let sink = FileSink::new(&Default::default(), &uri, JsonFormat::<Value>::new())?;
        let mut writer = sink.create_writer()?;
        let mut parts = Vec::new();
        // One JSON message per part, as expected by the filesystem table source.
        for (ts, units) in [("10.000", 7), ("09.999", 3), ("00.000", 2)] {
            writer.write(
                &json!({"ts": format!("1970-01-01 00:00:{ts}"), "units": units}),
                None,
            )?;
            parts.extend(writer.prepare_commit()?.into_iter().map(CommitRequest::new));
        }
        writer.close()?;
        let client = Executor::connect(&gateway.endpoint, Default::default()).await?;
        client
            .execute(&format!(
                "CREATE TABLE sales (ts TIMESTAMP(3), units INT) WITH
             ('connector'='filesystem', 'format'='json', 'path'='{uri}')"
            ))
            .await?;
        let query = "SELECT TUMBLE(ts, INTERVAL '10' SECOND) AS w, SUM(units) AS total
                     FROM sales GROUP BY TUMBLE(ts, INTERVAL '10' SECOND)";
        assert!(client.execute(query).await?.data.is_empty());
        let mut committer = sink.create_committer()?.unwrap();
        committer.commit(&mut parts)?;
        committer.close()?;
        // No later record advances time past the second window. The gateway's
        // terminal MAX_WATERMARK must fire it when the file scan ends.
        let rows = client.execute(query).await?.data;
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].fields, [json!("1970-01-01T00:00:00"), json!(5)]);
        assert_eq!(rows[1].fields, [json!("1970-01-01T00:00:10"), json!(7)]);
        client.close_session().await?;
        Ok(())
    })
    .await
}

#[test]
fn json_transactions_replay_once_and_close_event_time_after_the_last_split() -> TestResult {
    let broker = KafkaBroker::new();
    broker.create_topic("sales", 2)?;
    let sink = KafkaSink::new(broker.clone());
    let source = KafkaSource::new(broker.clone(), "sales").with_boundedness(true);
    let format = JsonFormat::<Sale>::new();
    let mut writer = sink.create_writer()?;
    writer.begin_transaction()?;
    let sales = [
        Sale {
            item: "apple".into(),
            units: 3,
        },
        Sale {
            item: "pear".into(),
            units: 1,
        },
        Sale {
            item: "梨".into(),
            units: 5,
        },
    ];
    for ((partition, time), sale) in [(0, 10), (0, 8), (1, 25)].into_iter().zip(&sales) {
        let record = KafkaRecord::new("sales", partition, format.serialize(sale)?);
        writer.write(&record, Some(time))?;
    }
    writer.flush(true)?;
    let prepared = writer.prepare_commit()?;
    assert_eq!(prepared.len(), 1);
    assert!(writer.prepare_commit()?.is_empty());
    writer.close()?;
    let before = read_bounded(&source)?;
    assert!(before.records.is_empty());
    assert_eq!(before.watermarks, [(0, Watermark::MAX_WATERMARK)]);

    // Recover the committable from the checkpoint after the writer is gone.
    let checkpoint = serde_json::to_vec(&prepared[0])?;
    let mut batch = [CommitRequest::new(serde_json::from_slice(&checkpoint)?)];
    let mut committer = sink.create_committer()?.unwrap();
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::Committed);
    let mut replay = [CommitRequest::new(prepared[0].clone())];
    committer.commit(&mut replay)?;
    assert_eq!(replay[0].status, CommitStatus::AlreadyCommitted);
    assert!(committer.abort(&prepared[0]).is_err());
    committer.close()?;

    let output = read_bounded(&source)?;
    assert_eq!(output.records.len(), 3);
    for ((record, sale), (partition, offset, time)) in
        output
            .records
            .iter()
            .zip(sales)
            .zip([(0, 0, 10), (0, 1, 8), (1, 0, 25)])
    {
        assert_eq!(record.timestamp, Some(time));
        assert_eq!(record.value.timestamp, record.timestamp);
        assert_eq!(
            record.value.topic_partition,
            KafkaTopicPartition::new("sales", partition)
        );
        assert_eq!(record.value.offset, offset);
        assert_eq!(format.deserialize(&record.value.value)?, sale);
    }
    assert_eq!(
        output.watermarks,
        [
            (1, Watermark(10)),
            (3, Watermark(25)),
            (3, Watermark::MAX_WATERMARK)
        ]
    );
    Ok(())
}

#[test]
fn aborted_batches_stay_invisible_to_a_live_reader_across_recovery() -> TestResult {
    let broker = KafkaBroker::new();
    broker.create_topic("orders", 1)?;
    let sink = KafkaSink::new(broker.clone());
    let mut writer = sink.create_writer()?;
    let mut committer = sink.create_committer()?.unwrap();
    let source = KafkaSource::new(broker, "orders");
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    let mut output = CollectingReaderOutput::new();
    let format = JsonFormat::<u32>::new();
    let order = |n| -> TestResult<_> { Ok(KafkaRecord::new("orders", 0, format.serialize(&n)?)) };
    writer.write(&order(1)?, Some(1))?;
    writer.abort();
    assert!(writer.prepare_commit()?.is_empty());
    writer.write(&order(2)?, Some(2))?;
    let mut aborted = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    committer.abort(&aborted[0].committable)?;
    assert!(committer.commit(&mut aborted).is_err());
    assert_eq!(aborted[0].status, CommitStatus::Pending);
    assert_eq!(
        reader.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    assert!(output.records.is_empty());

    for n in [3, 4] {
        writer.write(&order(n)?, Some(i64::from(n)))?;
    }
    committer.commit(&mut [CommitRequest::new(writer.prepare_commit()?.remove(0))])?;
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    let splits = reader.snapshot_state(1)?;
    assert_eq!(splits[0].offset, 1);
    reader.close()?;
    let mut restored = source.restore(splits)?;
    restored.start()?;
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(
        restored.poll_next(&mut output)?,
        InputStatus::NothingAvailable
    );
    assert_eq!(output.records.len(), 2);
    for (record, expected) in output.records.iter().zip([3, 4]) {
        assert_eq!(format.deserialize(&record.value.value)?, expected);
        assert_eq!(record.timestamp, Some(i64::from(expected)));
    }
    restored.close()?;
    enumerator.close()?;
    writer.close()?;
    committer.close()?;
    Ok(())
}

#[test]
fn csv_file_parts_are_hidden_until_commit_and_split_without_row_loss() -> TestResult {
    with_workspace(|workspace| {
        let registry = Default::default();
        let path = workspace.path().join("sales");
        let uri = format!("file://{}", path.display());
        let csv = CsvFormat::with_options(CsvOptions {
            null_literal: Some("NULL".into()),
            ..Default::default()
        })?;
        let sink = FileSink::new(&registry, &uri, csv.clone())?;
        let source = FileSource::new(&registry, &uri, csv)?.with_split_size(7)?;
        let rows = [
            CsvRecord::from(vec!["1", "red, ripe", "NULL"]),
            CsvRecord::new(vec![Some("2".into()), Some("a \"pear\"".into()), None]),
        ];
        let mut abandoned = sink.create_writer()?;
        abandoned.write(&rows[0], None)?;
        abandoned.flush(false)?;
        assert_eq!(fs::read_dir(&path)?.count(), 1);
        abandoned.close()?;
        assert_eq!(fs::read_dir(&path)?.count(), 0);

        let mut writer = sink.create_writer()?;
        for row in &rows {
            writer.write(row, None)?;
        }
        writer.flush(true)?;
        let mut batch = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
        writer.close()?;
        assert!(read_bounded(&source)?.records.is_empty());
        let mut committer = sink.create_committer()?.unwrap();
        committer.commit(&mut batch)?;
        assert_eq!(batch[0].status, CommitStatus::Committed);
        committer.commit(&mut batch)?;
        assert_eq!(batch[0].status, CommitStatus::AlreadyCommitted);
        committer.close()?;
        let output = read_bounded(&source)?;
        assert_eq!(output.watermarks, [(2, Watermark::MAX_WATERMARK)]);
        let actual: Vec<_> = output.records.into_iter().map(|r| r.value).collect();
        assert_eq!(actual, rows);
        Ok(())
    })
}
