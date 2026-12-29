use crate::*;
use flink_table_common::*;
use rh_common_error::Result;

fn context(opts: &[(&str, &str)]) -> DynamicTableFactoryContext {
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ])
    .with_primary_key(vec!["id".into()]);
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("cat", "db", "events"),
        CatalogTable::new(
            schema,
            opts.iter().map(|&(k, v)| (k.into(), v.into())).collect(),
        ),
    )
}
fn row(id: i32, name: &str) -> RowData {
    RowData::insert(vec![FieldValue::Int(id), FieldValue::VarChar(name.into())])
}
fn registry() -> Result<FactoryRegistry> {
    let mut r = FactoryRegistry::new();
    register_builtin_connector_factories(&mut r)?;
    flink_formats::register_builtin_format_factories(&mut r)?;
    Ok(r)
}
#[test]
fn registers_all_roles_once() -> Result<()> {
    let mut r = registry()?;
    assert_eq!(
        r.list_table_source_factories(),
        [
            "datagen",
            "elasticsearch-7",
            "elasticsearch-8",
            "filesystem",
            "hbase",
            "jdbc",
            "kafka",
            "mongodb",
            "mysql-cdc",
            "postgres-cdc",
            "pulsar"
        ]
    );
    assert_eq!(
        r.list_table_sink_factories(),
        [
            "elasticsearch-7",
            "elasticsearch-8",
            "filesystem",
            "hbase",
            "jdbc",
            "kafka",
            "mongodb",
            "pulsar"
        ]
    );
    assert!(register_builtin_connector_factories(&mut r)
        .unwrap_err()
        .message
        .contains("already registered"));
    Ok(())
}
#[test]
fn datagen_splits_match_table() -> Result<()> {
    let c = context(&[("number-of-rows", "2"), ("seed", "4")]);
    let source = DatagenSource::new(
        c.schema().clone(),
        DatagenOptions {
            number_of_rows: Some(2),
            seed: 4,
            splits: 2,
            rows_per_second: u64::MAX,
        },
    )?;
    let mut reader = source.create_reader()?;
    let mut e = source.create_enumerator()?;
    for _ in 0..3 {
        e.handle_split_request(0)?.assign_to(&mut reader)?;
    }
    let mut out = CollectingReaderOutput::new();
    for _ in 0..2 {
        assert_eq!(reader.poll_next(&mut out)?, InputStatus::MoreAvailable);
    }
    assert_eq!(reader.poll_next(&mut out)?, InputStatus::EndOfInput);
    let rows = DatagenTableSourceFactory
        .create_dynamic_table_source(&c)?
        .scan_rows()?;
    assert_eq!(rows, [row(4, "name-4"), row(5, "name-5")]);
    assert_eq!(
        rows,
        out.records.into_iter().map(|r| r.value).collect::<Vec<_>>()
    );
    Ok(())
}
#[test]
fn kafka_transactions_and_recovery() -> Result<()> {
    let b = KafkaBroker::new();
    let p = KafkaTopicPartition::new("events", 0);
    let sink = KafkaSink::new(b.clone());
    let mut w = sink.create_writer()?;
    let mut committer = sink.create_committer()?.unwrap();
    for i in 0..2 {
        w.write(&KafkaRecord::new("events", 0, vec![i]), None)?;
    }
    let mut batch = [CommitRequest::new(w.prepare_commit()?.remove(0))];
    assert!(b.read_committed(&p, 0)?.is_empty());
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::Committed);
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::AlreadyCommitted);
    w.write(&KafkaRecord::new("events", 0, vec![2]), None)?;
    let aborted = w.prepare_commit()?.remove(0);
    committer.abort(&aborted)?;
    assert!(committer
        .commit(&mut [CommitRequest::new(aborted)])
        .is_err());
    assert_eq!(b.read_committed(&p, 0)?.len(), 2);
    let source = KafkaSource::new(b, "events").with_boundedness(true);
    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let mut out = CollectingReaderOutput::new();
    reader.poll_next(&mut out)?;
    let checkpoint = reader.snapshot_state(1)?;
    assert_eq!(checkpoint[0].offset, 1);
    let mut restored = source.restore(checkpoint)?;
    restored.notify_no_more_splits()?;
    assert_eq!(restored.poll_next(&mut out)?, InputStatus::MoreAvailable);
    assert_eq!(out.records[1].value.value, [1]);
    assert_eq!(restored.poll_next(&mut out)?, InputStatus::EndOfInput);
    Ok(())
}
#[test]
fn kafka_table_formats_and_group_offsets() -> Result<()> {
    let r = registry()?;
    let mut c = context(&[
        ("connector", "kafka"),
        ("topic", "events"),
        ("properties.bootstrap.servers", "mem://factory-test"),
        ("properties.group.id", "reader"),
        ("scan.startup.mode", "group-offsets"),
        ("sink.delivery-guarantee", "exactly-once"),
        ("value.format", "json"),
        ("value.json.pretty", "true"),
    ]);
    let rows = [row(7, "seven")];
    let sink = FactoryUtil::create_dynamic_table_sink(&r, &c)?;
    assert_eq!(sink.write_rows(&rows)?, 1);
    let source = FactoryUtil::create_dynamic_table_source(&r, &c)?;
    assert_eq!(source.scan_rows()?, rows);
    assert!(source.scan_rows()?.is_empty());
    let opts = &mut c.catalog_table.options;
    opts.remove("value.format");
    opts.remove("value.json.pretty");
    opts.insert("format".into(), "json".into());
    opts.insert("scan.startup.mode".into(), "earliest-offset".into());
    assert_eq!(
        FactoryUtil::create_dynamic_table_source(&r, &c)?.scan_rows()?,
        rows
    );
    Ok(())
}
#[test]
fn filesystem_roundtrip_and_projection() -> Result<()> {
    let r = registry()?;
    for format in ["json", "parquet", "csv"] {
        let mut c = context(&[
            ("connector", "filesystem"),
            ("format", format),
            ("path", &format!("mem://test/{format}")),
        ]);
        let rows = [row(1, "one"), row(2, "two")];
        assert_eq!(
            FactoryUtil::create_dynamic_table_sink(&r, &c)?.write_rows(&rows)?,
            2
        );
        assert_eq!(
            FactoryUtil::create_dynamic_table_source(&r, &c)?.scan_rows()?,
            rows
        );
        c.catalog_table
            .options
            .insert("projection".into(), "name".into());
        assert_eq!(
            FactoryUtil::create_dynamic_table_source(&r, &c)?.scan_rows()?,
            rows.map(|r| RowData::insert(vec![r.fields[1].clone()]))
        );
    }
    Ok(())
}
#[test]
fn hbase_upsert_lookup_delete() -> Result<()> {
    let store = HBaseStore::new();
    let schema = context(&[]).catalog_table.schema;
    let source = HBaseTableSource::new(store.clone(), schema.clone())?;
    let sink = HBaseTableSink::new(store, schema)?;
    let mut update = row(1, "new");
    update.kind = RowKind::UpdateAfter;
    sink.write_rows(&[row(1, "old"), update.clone()])?;
    assert_eq!(source.lookup(&FieldValue::Int(1))?, Some(row(1, "new")));
    update.kind = RowKind::Delete;
    sink.write_rows(&[update])?;
    assert_eq!(source.lookup(&FieldValue::Int(1))?, None);
    Ok(())
}
#[test]
fn jdbc_pool_batches_upsert_delete() -> Result<()> {
    let pool = JdbcConnectionPool::new(1)?;
    let held = pool.acquire()?;
    assert!(pool.acquire().is_err());
    drop(held);
    let source = JdbcSource::new(pool.clone(), "t");
    let sink = JdbcSink::new(pool.clone(), "t", vec![0], 2);
    let mut update = row(1, "new");
    update.kind = RowKind::UpdateAfter;
    assert_eq!(
        sink.write_rows(&[row(1, "old"), row(2, "two"), update.clone()])?,
        3
    );
    assert_eq!(source.scan_rows()?, [row(1, "new"), row(2, "two")]);
    update.kind = RowKind::Delete;
    sink.write_rows(&[update])?;
    assert_eq!(source.scan_rows()?, [row(2, "two")]);
    assert_eq!(pool.active_connections(), 0);
    Ok(())
}
