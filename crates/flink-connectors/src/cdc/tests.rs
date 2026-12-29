use super::*;
use crate::{
    common::invalid, register_builtin_connector_factories, Boundedness, CollectingReaderOutput,
    InputStatus, ReaderOutput, Source, SourceReader, SourceSplit, SplitAssignment, SplitEnumerator,
};
use flink_table_common::{
    CatalogTable, ChangelogMode, Column, DynamicTableFactoryContext, FactoryRegistry, FactoryUtil,
    FieldValue, LogicalType, ObjectIdentifier, RowData, RowKind,
    RowKind::{Delete, Insert, UpdateAfter, UpdateBefore},
    Schema,
};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Serialize};

type Output = CollectingReaderOutput<CdcRecord>;

fn row(id: i32, text: &str) -> RowData {
    RowData::insert(vec![FieldValue::Int(id), FieldValue::VarChar(text.into())])
}

fn change(kind: RowKind, id: i32, text: &str) -> RowData {
    RowData::with_kind(kind, row(id, text).fields)
}

fn rows(out: &Output) -> Vec<RowData> {
    out.records.iter().map(|r| r.value.row.clone()).collect()
}

fn positions(out: &Output) -> Vec<u64> {
    out.records
        .iter()
        .map(|r| r.value.offset.position())
        .collect()
}

fn roundtrip<T: Serialize + DeserializeOwned>(value: &T) -> T {
    serde_json::from_slice(&serde_json::to_vec(value).unwrap()).unwrap()
}

fn assign_all(e: &mut CdcEnumerator, r: &mut CdcReader) -> Result<()> {
    while let SplitAssignment::Split(split) = e.handle_split_request(0)? {
        r.add_splits(vec![split])?;
    }
    r.notify_no_more_splits()
}

fn drain(reader: &mut CdcReader, out: &mut Output, expected: InputStatus) -> Result<()> {
    loop {
        let status = reader.poll_next(out)?;
        if status != InputStatus::MoreAvailable {
            assert_eq!(status, expected);
            return Ok(());
        }
    }
}

fn take(reader: &mut CdcReader, out: &mut Output, count: usize) -> Result<()> {
    for _ in 0..count {
        assert_eq!(reader.poll_next(out)?, InputStatus::MoreAvailable);
    }
    Ok(())
}

fn table(db: &CdcDatabase, kind: CdcSourceType) -> CdcTable {
    let schema = match kind {
        CdcSourceType::MySql => "shop",
        CdcSourceType::Postgres => "public",
    };
    db.table("shop", schema, "orders")
}

fn postgres(table: CdcTable) -> PostgresCdcSource {
    PostgresCdcSource::new(table, "orders_slot")
}

fn offset(kind: CdcSourceType, position: u64, tx_id: u64) -> CdcOffset {
    match kind {
        CdcSourceType::MySql => CdcOffset::MySql(BinlogOffset {
            file: "mysql-bin.000001".into(),
            position,
            gtid_set: None,
        }),
        CdcSourceType::Postgres => CdcOffset::Postgres(PostgresWalOffset {
            lsn: position,
            tx_id,
            slot_name: "orders_slot".into(),
        }),
    }
}

// Assign the stream to a third reader before either snapshot reader finishes.
// Separate high watermarks must neither hide early-range updates nor replay
// changes already folded into the late range.
fn snapshot_and_stream<O: Clone + Into<CdcOffset>>(
    table: &CdcTable,
    source: CdcSource<O>,
    kind: CdcSourceType,
) -> Result<()> {
    for key in [40, 10, 30, 20] {
        table.insert(row(key, "base"), key.into())?;
    }
    let source = source.with_chunk_size(2);
    assert_eq!(source.boundedness(), Boundedness::ContinuousUnbounded);
    let mut e = source.create_enumerator()?;
    let mut left = source.create_reader()?;
    let mut right = source.create_reader()?;
    let mut stream = source.create_reader()?;
    for (i, reader) in [&mut left, &mut right, &mut stream].into_iter().enumerate() {
        e.handle_split_request(i as u32)?.assign_to(reader)?;
        reader.notify_no_more_splits()?;
    }
    assert_eq!(e.handle_split_request(0)?, SplitAssignment::NoMoreSplits);
    table.update(row(10, "intermediate"), 101)?;
    table.delete(20, 102)?;
    table.insert(row(5, "early"), 103)?;
    table.update(row(10, "snapshot"), 104)?;
    let mut first = Output::new();
    take(&mut left, &mut first, 1)?;
    let saved = left.snapshot_state(1)?;
    assert_eq!(saved[0].split_id(), "snapshot-0");
    assert_eq!(
        saved[0].phase,
        CdcPhase::Snapshot {
            chunk: 0,
            start: None,
            end: Some(30.into()),
            low_watermark: offset(kind, 4, 4),
            high_watermark: Some(offset(kind, 10, 8)),
            last_key: Some(5.into()),
        }
    );

    table.insert(row(15, "late"), 105)?;
    table.update(row(10, "stream"), 106)?;
    table.update(row(30, "merged"), 107)?;
    table.delete(40, 108)?;
    table.insert(row(50, "last"), 109)?;
    let mut second = Output::new();
    drain(&mut right, &mut second, InputStatus::EndOfInput)?;
    assert_eq!(rows(&second), [row(30, "merged"), row(50, "last")]);
    assert_eq!(positions(&second), [17, 17]);
    let mut log = Output::new();
    assert_eq!(stream.poll_next(&mut log)?, InputStatus::NothingAvailable);
    drain(&mut left, &mut first, InputStatus::EndOfInput)?;
    assert_eq!(rows(&first), [row(5, "early"), row(10, "snapshot")]);
    assert_eq!(positions(&first), [10, 10]);
    drain(&mut stream, &mut log, InputStatus::NothingAvailable)?;
    assert_eq!(positions(&log), [11, 12, 13]);
    table.delete(30, 110)?;
    table.insert(row(60, "tail"), 111)?;
    table.update(row(60, "changed"), 112)?;
    table.delete(60, 113)?;
    drain(&mut stream, &mut log, InputStatus::NothingAvailable)?;
    assert_eq!(
        rows(&log),
        [
            row(15, "late"),
            change(UpdateBefore, 10, "snapshot"),
            change(UpdateAfter, 10, "stream"),
            change(Delete, 30, "merged"),
            row(60, "tail"),
            change(UpdateBefore, 60, "tail"),
            change(UpdateAfter, 60, "changed"),
            change(Delete, 60, "changed"),
        ]
    );
    assert_eq!(positions(&log), [11, 12, 13, 18, 19, 20, 21, 22]);
    for (record, (tx_id, time)) in log.records.iter().zip([
        (9, 105),
        (10, 106),
        (10, 106),
        (14, 110),
        (15, 111),
        (16, 112),
        (16, 112),
        (17, 113),
    ]) {
        assert_eq!(&record.value.table, table.id());
        assert_eq!(record.timestamp, Some(time));
        assert_eq!(record.value.timestamp, time);
        assert_eq!(
            record.value.offset,
            offset(kind, record.value.offset.position(), tx_id)
        );
    }
    assert_eq!(source.current_offset()?, offset(kind, 22, 17));
    Ok(())
}

#[test]
fn mysql_chunk_watermarks_and_ordered_binlog() -> Result<()> {
    let kind = CdcSourceType::MySql;
    let t = table(&CdcDatabase::new(), kind);
    snapshot_and_stream(&t, MySqlCdcSource::new(t.clone()), kind)
}

#[test]
fn postgres_chunk_watermarks_and_ordered_wal() -> Result<()> {
    let kind = CdcSourceType::Postgres;
    let t = table(&CdcDatabase::new(), kind);
    snapshot_and_stream(&t, postgres(t.clone()), kind)
}

#[tokio::test]
async fn mysql_tcp_snapshot_and_binlog() -> Result<()> {
    let server = CdcMockServer::start()?;
    let kind = CdcSourceType::MySql;
    let remote = table(&server.client()?, kind);
    let local = table(&server.database, kind);
    snapshot_and_stream(&local, MySqlCdcSource::new(remote.clone()), kind)?;
    drop(server);
    assert!(MySqlCdcSource::new(remote).current_offset().is_err());
    Ok(())
}

#[tokio::test]
async fn postgres_tcp_snapshot_and_wal() -> Result<()> {
    let server = CdcMockServer::start()?;
    let kind = CdcSourceType::Postgres;
    let remote = table(&server.client()?, kind);
    let local = table(&server.database, kind);
    snapshot_and_stream(&local, postgres(remote.clone()), kind)?;
    assert!(remote.delete(60, 200).is_err());
    remote.insert(row(70, "remote"), 201)?;
    assert_eq!(postgres(local).current_offset()?, offset(kind, 23, 18));
    Ok(())
}

fn crash_recovery<O: Clone + Into<CdcOffset>>(
    kind: CdcSourceType,
    new_source: impl Fn(CdcTable) -> CdcSource<O>,
) -> Result<()> {
    let t = table(&CdcDatabase::new(), kind);
    for id in 1..=6 {
        t.insert(row(id, "base"), id.into())?;
    }
    let source = new_source(t.clone()).with_chunk_size(2);
    let mut e = source.create_enumerator()?;
    let mut r = source.create_reader()?;
    let mut out = Output::new();
    e.handle_split_request(0)?.assign_to(&mut r)?;
    take(&mut r, &mut out, 2)?;
    t.update(row(3, "snapshot"), 10)?;
    e.handle_split_request(0)?.assign_to(&mut r)?;
    take(&mut r, &mut out, 1)?;

    // One complete range, one partially drained range, one unassigned range.
    let pending = roundtrip(&e.snapshot_state(1)?);
    let active = roundtrip(&r.snapshot_state(1)?);
    assert_eq!(
        pending
            .unassigned
            .iter()
            .map(SourceSplit::split_id)
            .collect::<Vec<_>>(),
        ["snapshot-2", "incremental"]
    );
    assert_eq!(active.len(), 1);
    assert_eq!(
        active[0].phase,
        CdcPhase::Snapshot {
            chunk: 1,
            start: Some(3.into()),
            end: Some(5.into()),
            low_watermark: offset(kind, 6, 6),
            high_watermark: Some(offset(kind, 8, 7)),
            last_key: Some(3.into()),
        }
    );
    // Lose all work since checkpoint 1, including completion notifications.
    assign_all(&mut e, &mut r)?;
    drain(&mut r, &mut Output::new(), InputStatus::NothingAvailable)?;
    drop((source, e, r));
    t.update(row(4, "after"), 11)?;
    t.update(row(6, "merged"), 12)?;
    t.delete(1, 13)?;

    // Rebuild from serialized state with a fresh source and a different
    // default chunk size. Discovery must not run again.
    let restored = new_source(t.clone());
    let mut e = restored.restore_enumerator(pending)?;
    let mut r = restored.restore(active)?;
    assign_all(&mut e, &mut r)?;
    take(&mut r, &mut out, 4)?;
    assert_eq!(
        rows(&out),
        [
            row(1, "base"),
            row(2, "base"),
            row(3, "snapshot"),
            row(4, "base"),
            row(5, "base"),
            row(6, "merged"),
            change(UpdateBefore, 4, "base"),
        ]
    );
    assert_eq!(positions(&out), [6, 6, 8, 8, 13, 13, 9]);

    // Checkpoint between the two images of an update while later changes
    // are already prefetched. Only the accepted position is durable.
    let pending = roundtrip(&e.snapshot_state(2)?);
    let active = roundtrip(&r.snapshot_state(2)?);
    assert!(pending.unassigned.is_empty());
    assert_eq!(active.len(), 1);
    assert_eq!(
        active[0].phase,
        CdcPhase::Incremental {
            offset: offset(kind, 9, 8),
            until: None,
        }
    );
    drain(&mut r, &mut Output::new(), InputStatus::NothingAvailable)?;
    drop((restored, e, r));
    t.insert(row(7, "new"), 14)?;
    t.update(row(3, "final"), 15)?;

    let restored = new_source(t);
    let mut e = restored.restore_enumerator(pending)?;
    let mut r = restored.restore(active)?;
    assign_all(&mut e, &mut r)?;
    drain(&mut r, &mut out, InputStatus::NothingAvailable)?;
    assert_eq!(
        &rows(&out)[7..],
        [
            change(UpdateAfter, 4, "after"),
            change(Delete, 1, "base"),
            row(7, "new"),
            change(UpdateBefore, 3, "snapshot"),
            change(UpdateAfter, 3, "final"),
        ]
    );
    assert_eq!(&positions(&out)[7..], [10, 13, 14, 15, 16]);
    assert_eq!(
        r.snapshot_state(3)?[0].phase,
        CdcPhase::Incremental {
            offset: offset(kind, 16, 12),
            until: None,
        }
    );
    Ok(())
}

#[test]
fn mysql_restore_partial_snapshot_and_exact_binlog_position() -> Result<()> {
    crash_recovery(CdcSourceType::MySql, MySqlCdcSource::new)
}

#[test]
fn postgres_restore_partial_snapshot_and_exact_wal_position() -> Result<()> {
    crash_recovery(CdcSourceType::Postgres, postgres)
}

fn startup_modes<O: Clone + Into<CdcOffset>>(
    t: &CdcTable,
    source: CdcSource<O>,
    specific: O,
) -> Result<()> {
    t.insert(row(1, "old"), 1)?;
    t.update(row(1, "new"), 2)?;
    t.insert(row(2, "gone"), 3)?;
    t.delete(2, 4)?;
    for (source, expected) in [
        (source.clone(), vec![5]),
        (
            source
                .clone()
                .with_startup_mode(CdcStartupMode::EarliestOffset),
            vec![1, 2, 3, 4, 5],
        ),
        (
            source.clone().with_specific_offset(specific),
            vec![2, 3, 4, 5],
        ),
    ] {
        let source = source.with_boundedness(true);
        assert_eq!(source.boundedness(), Boundedness::Bounded);
        let mut r = source.create_reader()?;
        assign_all(&mut source.create_enumerator()?, &mut r)?;
        let mut out = Output::new();
        drain(&mut r, &mut out, InputStatus::EndOfInput)?;
        assert_eq!(positions(&out), expected);
        if expected.len() == 1 {
            assert_eq!(rows(&out), [row(1, "new")]);
        }
    }
    let latest = source
        .clone()
        .with_startup_mode(CdcStartupMode::LatestOffset);
    let mut e = latest.create_enumerator()?;
    let mut r = latest.create_reader()?;
    t.insert(row(3, "tail"), 5)?;
    assign_all(&mut e, &mut r)?;
    let mut out = Output::new();
    drain(&mut r, &mut out, InputStatus::NothingAvailable)?;
    assert_eq!(positions(&out), [6]);
    assert_eq!(rows(&out), [row(3, "tail")]);
    assert!(source
        .clone()
        .with_chunk_size(0)
        .create_enumerator()
        .is_err());
    assert!(source
        .with_startup_mode(CdcStartupMode::SpecificOffset)
        .create_enumerator()
        .is_err());
    Ok(())
}

#[test]
fn mysql_startup_modes() -> Result<()> {
    let t = table(&CdcDatabase::new(), CdcSourceType::MySql);
    startup_modes(
        &t,
        MySqlCdcSource::new(t.clone()),
        BinlogOffset {
            file: "mysql-bin.000001".into(),
            position: 2,
            gtid_set: None,
        },
    )
}

#[test]
fn postgres_startup_modes() -> Result<()> {
    let t = table(&CdcDatabase::new(), CdcSourceType::Postgres);
    startup_modes(
        &t,
        postgres(t.clone()),
        PostgresWalOffset {
            lsn: 2,
            tx_id: 2,
            slot_name: "orders_slot".into(),
        },
    )
}

#[test]
fn failed_collect_and_returned_split_keep_the_next_unread_image() -> Result<()> {
    struct Reject;
    impl ReaderOutput<CdcRecord> for Reject {
        fn collect(&mut self, _: CdcRecord, _: Option<i64>) -> Result<()> {
            Err(invalid("output rejected"))
        }
    }
    let t = table(&CdcDatabase::new(), CdcSourceType::MySql);
    t.insert(row(1, "base"), 1)?;
    let source = MySqlCdcSource::new(t.clone());
    let mut e = source.create_enumerator()?;
    let mut r = source.create_reader()?;
    e.handle_split_request(0)?.assign_to(&mut r)?;
    assert!(r.poll_next(&mut Reject).is_err());
    t.update(row(1, "new"), 2)?;
    e.add_splits_back(r.snapshot_state(1)?, 0)?;
    r.close()?;
    let mut r = source.create_reader()?;
    assign_all(&mut e, &mut r)?;
    let mut out = Output::new();
    take(&mut r, &mut out, 1)?;
    assert!(r.poll_next(&mut Reject).is_err());
    let mut r = source.restore(roundtrip(&r.snapshot_state(2)?))?;
    drain(&mut r, &mut out, InputStatus::NothingAvailable)?;
    assert_eq!(positions(&out), [1, 2, 3]);
    assert_eq!(
        rows(&out),
        [
            row(1, "base"),
            change(UpdateBefore, 1, "base"),
            change(UpdateAfter, 1, "new")
        ]
    );
    Ok(())
}

fn context(kind: CdcSourceType, hostname: &str, port: u16) -> DynamicTableFactoryContext {
    let identity = match kind {
        CdcSourceType::MySql => ("server-id", "123"),
        CdcSourceType::Postgres => ("slot.name", "orders_slot"),
    };
    let options = [
        ("connector", kind.identifier()),
        ("hostname", hostname),
        ("port", &port.to_string()),
        ("username", "test"),
        ("password", "secret"),
        ("database-name", "shop"),
        ("table-name", "orders"),
        identity,
        ("scan.incremental.snapshot.chunk.size", "1"),
    ]
    .into_iter()
    .map(|(key, value)| (key.into(), value.into()))
    .collect();
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("name", LogicalType::VarChar),
    ])
    .with_primary_key(vec!["id".into()]);
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("cat", "db", "orders"),
        CatalogTable::new(schema, options),
    )
}

#[test]
fn registry_scans_both_changelogs_in_memory_and_over_tcp() -> Result<()> {
    let mut registry = FactoryRegistry::new();
    register_builtin_connector_factories(&mut registry)?;
    let server = CdcMockServer::start()?;
    for kind in [CdcSourceType::MySql, CdcSourceType::Postgres] {
        for (host, port) in [
            ("mem://cdc-registry", 5432),
            ("127.0.0.1", server.address.port()),
        ] {
            let t = table(&CdcDatabase::connect(host, port)?, kind);
            t.insert(row(1, "old"), 1)?;
            t.update(row(1, "new"), 2)?;
            t.insert(row(2, "gone"), 3)?;
            t.delete(2, 4)?;
            t.insert(row(3, "third"), 5)?;
            let mut c = context(kind, host, port);
            assert!(FactoryUtil::create_dynamic_table_sink(&registry, &c).is_err());
            let source = FactoryUtil::create_dynamic_table_source(&registry, &c)?;
            assert_eq!(source.as_summary_string(), kind.identifier());
            assert_eq!(source.changelog_mode(), ChangelogMode::all());
            assert_eq!(source.scan_rows()?, [row(1, "new"), row(3, "third")]);
            let all = [
                change(Insert, 1, "old"),
                change(UpdateBefore, 1, "old"),
                change(UpdateAfter, 1, "new"),
                row(2, "gone"),
                change(Delete, 2, "gone"),
                row(3, "third"),
            ];
            for (mode, start) in [
                ("earliest-offset", 0),
                ("latest-offset", 6),
                ("specific-offset", 2),
            ] {
                let opts = &mut c.catalog_table.options;
                opts.insert("scan.startup.mode".into(), mode.into());
                if mode == "specific-offset" {
                    match kind {
                        CdcSourceType::MySql => {
                            opts.insert(
                                "scan.startup.specific-offset.file".into(),
                                "mysql-bin.000001".into(),
                            );
                            opts.insert("scan.startup.specific-offset.pos".into(), "3".into());
                        }
                        CdcSourceType::Postgres => {
                            opts.insert("scan.startup.specific-offset.lsn".into(), "3".into());
                        }
                    }
                }
                assert_eq!(
                    FactoryUtil::create_dynamic_table_source(&registry, &c)?.scan_rows()?,
                    all[start..]
                );
            }
        }
    }
    Ok(())
}

#[test]
fn registry_rejects_missing_invalid_and_cross_dialect_options() -> Result<()> {
    let mut registry = FactoryRegistry::new();
    register_builtin_connector_factories(&mut registry)?;
    for kind in [CdcSourceType::MySql, CdcSourceType::Postgres] {
        let identity = match kind {
            CdcSourceType::MySql => "server-id",
            CdcSourceType::Postgres => "slot.name",
        };
        let valid = || context(kind, "mem://cdc-validation", 3306);
        let check = |key: &str, value: Option<&str>| {
            let mut c = valid();
            let opts = &mut c.catalog_table.options;
            if let Some(value) = value {
                opts.insert(key.into(), value.into());
            } else {
                opts.remove(key);
            }
            assert!(
                FactoryUtil::create_dynamic_table_source(&registry, &c).is_err(),
                "accepted {key}={value:?} for {kind:?}"
            );
        };
        for key in [
            "hostname",
            "port",
            "username",
            "password",
            "database-name",
            "table-name",
            identity,
        ] {
            check(key, None);
            check(key, Some("  "));
        }
        for (key, value) in [
            ("hostname", "mem://"),
            ("hostname", "bad host"),
            ("port", "0"),
            ("port", "65536"),
            ("port", "-1"),
            ("scan.startup.mode", "garbage"),
            ("scan.startup.mode", "specific-offset"),
            ("scan.incremental.snapshot.chunk.size", "0"),
            ("scan.incremental.snapshot.chunk.size", "-1"),
            ("scan.incremental.snapshot.chunk.size", "10.5"),
            ("unknown", "option"),
        ] {
            check(key, Some(value));
        }
        match kind {
            CdcSourceType::MySql => {
                for value in ["0", "4294967296", "invalid"] {
                    check(identity, Some(value));
                }
                check("slot.name", Some("other"));
            }
            CdcSourceType::Postgres => {
                for value in ["slot-name", "UPPER", &"a".repeat(64)] {
                    check(identity, Some(value));
                }
                check("server-id", Some("1"));
            }
        }
    }
    Ok(())
}
