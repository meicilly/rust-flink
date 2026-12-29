use super::{
    pg_wire::{decode_field, decode_message, sql_literal, Message},
    *,
};
use crate::{
    CollectingReaderOutput, InputStatus, LookupContext, LookupTableSource, Sink, SinkWriter,
    Source, SourceReader, SplitEnumerator,
};
use flink_table_common::{DynamicTableSink, DynamicTableSource, FieldValue::*};
use std::time::{SystemTime, UNIX_EPOCH};

#[test]
fn pg_v3_startup_and_authentication() -> Result<()> {
    let mut config = PgConfig::new("localhost:5432", "alice", "orders");
    assert!(config.password_message().is_err());
    config.password = Some("secret".into());
    assert_eq!(config.password_message()?, b"p\0\0\0\x0bsecret\0");
    config
        .extra_params
        .insert("replication".into(), "database".into());
    let startup = config.startup_message()?;
    assert_eq!(&startup[..4], &(startup.len() as i32).to_be_bytes());
    assert_eq!(&startup[4..8], &196608_i32.to_be_bytes());
    assert_eq!(
        &startup[8..],
        b"user\0alice\0database\0orders\0client_encoding\0UTF8\0replication\0database\0\0"
    );
    config.user.push('\0');
    assert!(config.startup_message().is_err());
    assert!(matches!(
        decode_message(b'R', &0i32.to_be_bytes(), &[])?,
        Message::AuthenticationOk
    ));
    assert!(matches!(
        decode_message(b'R', &3i32.to_be_bytes(), &[])?,
        Message::CleartextPassword
    ));
    let error = decode_message(b'R', &10i32.to_be_bytes(), &[]).unwrap_err();
    assert!(error
        .message
        .contains("unsupported PostgreSQL authentication method 10"));
    config.password = Some("invalid\0password".into());
    assert!(config.password_message().is_err());
    Ok(())
}

#[test]
fn pg_v3_description_and_typed_data_row() -> Result<()> {
    let mut description = vec![0, 3];
    for (i, (name, oid, size)) in [("id", 20_u32, 8_i16), ("name", 25, -1), ("amount", 23, 4)]
        .into_iter()
        .enumerate()
    {
        description.extend(name.as_bytes());
        description.push(0);
        description.extend(12345_u32.to_be_bytes());
        description.extend(((i + 1) as i16).to_be_bytes());
        description.extend(oid.to_be_bytes());
        description.extend(size.to_be_bytes());
        description.extend((-1i32).to_be_bytes());
        description.extend(0_i16.to_be_bytes());
    }
    let Message::RowDescription(columns) = decode_message(b'T', &description, &[])? else {
        panic!("expected RowDescription")
    };
    assert_eq!(
        columns
            .iter()
            .map(|c| (c.name.as_str(), c.type_oid))
            .collect::<Vec<_>>(),
        [("id", 20), ("name", 25), ("amount", 23)]
    );
    let data = b"\x00\x03\x00\x00\x00\x02-7\x00\x00\x00\x03Ada\xff\xff\xff\xff";
    let Message::DataRow(row) = decode_message(b'D', data, &columns)? else {
        panic!("expected DataRow")
    };
    assert_eq!(
        row,
        RowData::insert(vec![BigInt(-7), VarChar("Ada".into()), Null])
    );
    assert!(decode_message(b'T', &description[..description.len() - 1], &[]).is_err());
    assert!(decode_message(b'D', data, &columns[..2]).is_err());
    assert!(decode_message(b'D', &data[..data.len() - 1], &columns).is_err());
    assert!(decode_message(b'D', b"\0\x01\xff\xff\xff\xfe", &columns[..1]).is_err());
    Ok(())
}

#[test]
fn pg_v3_ready_status_and_diagnostics() -> Result<()> {
    for status in [b'I', b'T', b'E'] {
        assert!(matches!(decode_message(b'Z', &[status], &[])?, Message::Ready(s) if s == status));
    }
    assert!(decode_message(b'Z', b"?", &[]).is_err());
    assert!(decode_message(b'Z', b"II", &[]).is_err());
    let fields = b"SERROR\0VERROR\0C23505\0Mduplicate key\0Ddetails\0\0";
    let Message::Error(error) = decode_message(b'E', fields, &[])? else {
        panic!("expected ErrorResponse")
    };
    assert_eq!(error.message, "PostgreSQL ERROR [23505] duplicate key");
    assert!(decode_message(b'E', &fields[..fields.len() - 1], &[]).is_err());
    assert!(
        matches!(decode_message(b'N', b"SNOTICE\0C00000\0Mhello\0\0", &[])?,
        Message::Notice(n) if n.message.contains("hello"))
    );
    assert!(
        matches!(decode_message(b'S', b"client_encoding\0UTF8\0", &[])?,
        Message::ParameterStatus(key, value) if key == "client_encoding" && value == "UTF8")
    );
    assert!(matches!(
        decode_message(b'K', b"\0\0\0\x01\xff\xff\xff\xfe", &[])?,
        Message::BackendKeyData(1, 0xffff_fffe)
    ));
    assert!(
        matches!(decode_message(b'C', b"SELECT 2\0", &[])?, Message::CommandComplete(s) if s == "SELECT 2")
    );
    assert!(matches!(
        decode_message(b'I', b"", &[])?,
        Message::EmptyQuery
    ));
    Ok(())
}

#[test]
fn pg_v3_field_values_and_sql_literals() -> Result<()> {
    for (oid, text, expected) in [
        (16, "t", Boolean(true)),
        (16, "f", Boolean(false)),
        (21, "-32768", SmallInt(i16::MIN)),
        (23, "2147483647", Int(i32::MAX)),
        (20, "-9223372036854775808", BigInt(i64::MIN)),
        (700, "1.25", Float(1.25)),
        (701, "-2.5e2", Double(-250.0)),
        (1700, "3.125", Double(3.125)),
        (25, "café", VarChar("café".into())),
        (1043, "", VarChar("".into())),
        (1042, "ab ", VarChar("ab ".into())),
        (17, r"\x00aBff", VarBinary(vec![0, 171, 255])),
        (17, r"A\000\\\377", VarBinary(vec![65, 0, 92, 255])),
    ] {
        assert_eq!(decode_field(oid, text)?, expected);
    }
    for (oid, text) in [
        (16, "maybe"),
        (21, "32768"),
        (17, r"\x1"),
        (17, r"\xzz"),
        (17, r"\80"),
    ] {
        assert!(decode_field(oid, text).is_err());
    }
    assert_eq!(sql_literal(&Null)?, "NULL");
    assert_eq!(
        sql_literal(&VarChar(r"O'Brien\x".into()))?,
        r"E'O''Brien\\x'"
    );
    assert_eq!(
        sql_literal(&VarBinary(vec![0, 255]))?,
        "decode('00ff','hex')"
    );
    assert!(sql_literal(&VarChar("x\0y".into())).is_err());
    assert_eq!(quote_table("app.Order")?, r#""app"."Order""#);
    assert_eq!(quote_identifier("a\"b")?, r#""a""b""#);
    assert!(quote_table("app..orders").is_err());
    Ok(())
}

fn order(id: i64, name: &str, amount: i64, active: bool) -> RowData {
    RowData::insert(vec![
        BigInt(id),
        VarChar(name.into()),
        BigInt(amount),
        Boolean(active),
    ])
}

#[test]
fn jdbc_writer_batch_and_reader_snapshot_in_memory() -> Result<()> {
    let pool = JdbcConnectionPool::new(1)?;
    let sink = JdbcSink::new(pool.clone(), "orders", vec![0], 2);
    let mut writer = sink.create_writer()?;
    let first = order(1, "one", 10, true);
    let second = order(2, "two", 20, false);
    writer.write(&first, None)?;
    assert_eq!(pool.active_connections(), 1);
    writer.write(&second, None)?;
    assert_eq!(pool.active_connections(), 0);
    writer.write(&order(3, "three", 30, true), None)?;
    assert!(writer.write(&RowData::insert(vec![Null]), None).is_err());
    writer.close()?;
    assert!(writer.write(&first, None).is_err());

    let source = JdbcSource::new(pool.clone(), "orders").with_projection(vec![1]);
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    let mut output = CollectingReaderOutput::new();
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    let checkpoint = reader.snapshot_state(1)?;
    reader.close()?;
    sink.write_rows(&[order(2, "changed", 200, true)])?;
    let mut restored = source.restore_enumerator(checkpoint)?;
    let mut reader = source.create_reader()?;
    restored.handle_split_request(0)?.assign_to(&mut reader)?;
    restored.handle_split_request(0)?.assign_to(&mut reader)?;
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(reader.poll_next(&mut output)?, InputStatus::EndOfInput);
    assert_eq!(output.records[0].value.fields, [VarChar("one".into())]);
    assert_eq!(output.records[1].value.fields, [VarChar("two".into())]);
    assert!(reader.snapshot_state(2)?.is_empty());
    assert_eq!(pool.active_connections(), 0);
    Ok(())
}

fn check_live_protocol(addr: &str) -> Result<()> {
    let mut client = PgWireClient::connect(&PgConfig::new(addr, "postgres", "postgres"))?;
    let version = &client.parameters()["server_version"];
    assert!(version.starts_with("17."));
    eprintln!("Connected to PostgreSQL {version} at {addr}");
    assert!(client.backend_key().is_some());
    assert_eq!(client.transaction_status(), Some(b'I'));
    let results = client.simple_query(
        "SELECT true, -3::int2, 7::int4, 8::int8, 1.25::float4, -4.5::float8, 2.5::numeric;
         SELECT NULL::text, ''::varchar, 'a'::char(2), decode('00ff5c','hex') AS bytes",
    )?;
    assert_eq!(results.len(), 2);
    assert_eq!(results[0].command_tag, "SELECT 1");
    assert_eq!(
        results[0].rows,
        [RowData::insert(vec![
            Boolean(true),
            SmallInt(-3),
            Int(7),
            BigInt(8),
            Float(1.25),
            Double(-4.5),
            Double(2.5)
        ])]
    );
    assert_eq!(
        results[1].columns[3],
        PgColumn {
            name: "bytes".into(),
            type_oid: 17
        }
    );
    assert_eq!(
        results[1].rows,
        [RowData::insert(vec![
            Null,
            VarChar("".into()),
            VarChar("a ".into()),
            VarBinary(vec![0, 255, 92])
        ])]
    );
    assert_eq!(client.simple_query(" ; ")?, [PgQueryResult::default()]);
    client.simple_query("DO $$ BEGIN RAISE NOTICE 'm14 notice'; END $$")?;
    assert!(client
        .notices()
        .iter()
        .any(|n| n.message.contains("m14 notice")));
    client.simple_query("BEGIN")?;
    assert_eq!(client.transaction_status(), Some(b'T'));
    let error = client.simple_query("SELECT 1 / 0; SELECT 2").unwrap_err();
    assert!(error.message.contains("22012"));
    assert_eq!(client.transaction_status(), Some(b'E'));
    client.simple_query("ROLLBACK")?;
    assert_eq!(client.transaction_status(), Some(b'I'));
    client.close()
}

fn check_composite_mutations(conn: &mut JdbcConnection) -> Result<()> {
    conn.begin()?;
    conn.execute_sql(
        r#"CREATE TEMP TABLE m14_composite (
            "key" BIGINT, "part""name" TEXT, "select" BYTEA,
            PRIMARY KEY ("key", "part""name")
        ) ON COMMIT DROP"#,
    )?;
    let table = "pg_temp.m14_composite";
    let mut row = RowData::insert(vec![BigInt(1), VarChar("a'b".into()), Null]);
    conn.write(table, &row, &[0, 1])?;
    assert_eq!(conn.try_query(table)?, [row.clone()]);
    row.fields[2] = VarBinary(vec![0, 39, 92, 255]);
    conn.write(table, &row, &[0, 1])?;
    assert_eq!(conn.try_query(table)?, [row.clone()]);
    row.kind = RowKind::Delete;
    conn.write(table, &row, &[0, 1])?;
    assert!(conn.try_query(table)?.is_empty());
    conn.commit()
}

struct TestTable<'a> {
    pool: &'a JdbcConnectionPool,
    name: &'a str,
}

impl Drop for TestTable<'_> {
    fn drop(&mut self) {
        let result = self.pool.execute_sql(&format!("DROP TABLE {}", self.name));
        if !std::thread::panicking() {
            result.expect("drop JDBC integration test table");
        }
    }
}

#[tokio::test]
async fn test_real_postgres_jdbc_source_sink_and_transactions() -> Result<()> {
    let addr = match std::env::var("M14_REAL_PG_ADDR") {
        Ok(addr) => addr,
        Err(std::env::VarError::NotPresent) => {
            pg_v3_startup_and_authentication()?;
            pg_v3_description_and_typed_data_row()?;
            pg_v3_ready_status_and_diagnostics()?;
            return pg_v3_field_values_and_sql_literals();
        }
        Err(e) => return Err(invalid(e.to_string())),
    };
    check_live_protocol(&addr)?;
    let pool = JdbcConnectionPool::connect_postgres(4, addr, "postgres", "postgres")?;
    let table = format!(
        "m14_jdbc_orders_{}_{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    pool.execute_sql(&format!(
        "CREATE TABLE {table} (
        id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT, active BOOLEAN)"
    ))?;
    let _cleanup = TestTable {
        pool: &pool,
        name: &table,
    };
    let select = format!("SELECT * FROM {table} ORDER BY 1");

    let initial = [
        order(1, "original", 10, true),
        order(2, "delete me", 20, false),
        order(3, "Zoë", 5_000_000_000, true),
    ];
    let mut writer = JdbcSink::new(pool.clone(), &table, vec![], 0).create_writer()?;
    for row in initial.iter().rev() {
        writer.write(row, None)?;
    }
    // A different session must not see any of the in-flight batch.
    assert!(pool.execute_sql(&select)?.is_empty());
    writer.flush(true)?;
    writer.close()?;
    assert_eq!(pool.execute_sql(&select)?, initial);

    let updated = order(1, r"O'Brien\west", 45, false);
    let expected = vec![updated.clone(), initial[2].clone()];
    let mut update = updated;
    update.kind = RowKind::UpdateAfter;
    let delete = RowData::with_kind(RowKind::Delete, vec![BigInt(2)]);
    let sink = JdbcSink::new(pool.clone(), &table, vec![0], 10);
    let mut writer = sink.create_writer()?;
    writer.write(&update, None)?;
    writer.write(&delete, None)?;
    assert_eq!(pool.execute_sql(&select)?, initial);
    assert!(writer.prepare_commit()?.is_empty());
    writer.close()?;
    assert_eq!(pool.execute_sql(&select)?, expected);

    let mut conn = pool.acquire()?;
    conn.begin()?;
    assert!(conn.begin().is_err());
    let transient = order(4, "rolled back", 999, true);
    conn.write(&table, &transient, &[])?;
    assert_eq!(conn.query(&table).last(), Some(&transient));
    assert_eq!(pool.execute_sql(&select)?, expected);
    conn.rollback()?;
    assert_eq!(conn.try_query(&table)?, expected);
    assert!(conn.commit().is_err());

    // An actual server-side failure must not desynchronize this session.
    conn.begin()?;
    let duplicate = conn.write(&table, &initial[0], &[]).unwrap_err();
    assert!(duplicate.message.contains("23505"));
    conn.rollback()?;
    assert_eq!(conn.try_query(&table)?, expected);
    check_composite_mutations(&mut conn)?;
    drop(conn);

    // The second INSERT fails. The first one must roll back when the Table
    // API releases its failed transaction, even without an explicit rollback.
    let inserts = JdbcSink::new(pool.clone(), &table, vec![], 2);
    let error = inserts
        .write_rows(&[transient, initial[0].clone()])
        .unwrap_err();
    assert!(error.message.contains("23505"));
    assert_eq!(pool.execute_sql(&select)?, expected);

    let source = JdbcSource::new(pool.clone(), &table);
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;
    let mut output = CollectingReaderOutput::new();
    loop {
        match reader.poll_next(&mut output)? {
            InputStatus::NothingAvailable => {
                enumerator.handle_split_request(0)?.assign_to(&mut reader)?
            }
            InputStatus::MoreAvailable => continue,
            InputStatus::EndOfInput => break,
        }
    }
    let rows: Vec<_> = output
        .records
        .into_iter()
        .map(|record| record.value)
        .collect();
    assert_eq!(rows, expected);
    reader.close()?;
    enumerator.close()?;
    let lookup = source.create_async_lookup_function(&LookupContext {
        key_indices: vec![0],
        projected_fields: Some(vec![1]),
    })?;
    assert_eq!(
        lookup.async_lookup(&[BigInt(1)]).await?,
        [RowData::insert(vec![VarChar(r"O'Brien\west".into())])]
    );
    assert_eq!(
        source.with_partition(1, 2)?.scan_rows()?,
        [initial[2].clone()]
    );
    assert_eq!(pool.active_connections(), 0);
    Ok(())
}
