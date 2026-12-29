use flink_table_api::*;
use rh_common_error::ErrorCode;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex, Weak};
use std::task::{Context, Poll, Waker};
use FieldValue::{BigInt, Boolean, Double, Float, Int, Null, SmallInt, TinyInt, VarChar};

fn config(message: impl ToString) -> RhError {
    RhError::new(ErrorCode::Config, message.to_string())
}

#[track_caller]
fn assert_config_error<T>(result: Result<T>, expected: &str) {
    let Err(error) = result else {
        panic!("expected a configuration error containing {expected:?}");
    };
    assert_eq!(error.code, ErrorCode::Config);
    assert!(
        error.message.contains(expected),
        "expected {expected:?} in {error}"
    );
}

struct WireFactory;

impl Factory for WireFactory {
    fn factory_identifier(&self) -> &str {
        "wire"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("prefix")]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

impl FormatFactory for WireFactory {}

impl DecodingFormatFactory for WireFactory {
    fn create_decoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn DecodingFormat>> {
        Ok(Box::new(Wire(options["prefix"].as_bytes().into())))
    }
}

impl EncodingFormatFactory for WireFactory {
    fn create_encoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn EncodingFormat>> {
        Ok(Box::new(Wire(options["prefix"].as_bytes().into())))
    }
}

#[derive(Clone)]
struct Wire(Vec<u8>);

impl Format for Wire {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl EncodingFormat for Wire {
    fn create_runtime_encoder(&self, _: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(self.clone()))
    }
}

impl RowDataSerializer for Wire {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        let mut bytes = self.0.clone();
        serde_json::to_writer(&mut bytes, row).map_err(config)?;
        Ok(bytes)
    }
}

impl DecodingFormat for Wire {
    fn create_runtime_decoder(&self, schema: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        self.apply_projection(schema, &(0..schema.columns.len()).collect::<Vec<_>>())
    }

    fn apply_projection(
        &self,
        schema: &Schema,
        projection: &[usize],
    ) -> Result<Box<dyn RowDataDeserializer>> {
        if let Some(index) = projection.iter().find(|&&i| i >= schema.columns.len()) {
            return Err(config(format!(
                "wire projection index {index} out of bounds"
            )));
        }
        Ok(Box::new(WireDecoder {
            prefix: self.0.clone(),
            projection: projection.to_vec(),
        }))
    }
}

struct WireDecoder {
    prefix: Vec<u8>,
    projection: Vec<usize>,
}

impl RowDataDeserializer for WireDecoder {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        let payload = bytes
            .strip_prefix(self.prefix.as_slice())
            .ok_or_else(|| config("bad prefix"))?;
        let row: RowData = serde_json::from_slice(payload).map_err(config)?;
        let fields = self
            .projection
            .iter()
            .map(|&i| row.get(i).cloned().ok_or_else(|| config("short row")))
            .collect::<Result<_>>()?;
        Ok(Some(RowData::with_kind(row.kind, fields)))
    }
}

// The only state shared by sink and source is the serialized data for each table.
type Messages = Arc<Mutex<Vec<Vec<u8>>>>;

struct ByteStore {
    env: Weak<TableEnvironment>,
    tables: Mutex<BTreeMap<ObjectIdentifier, Messages>>,
}

impl ByteStore {
    fn open(&self, context: &DynamicTableFactoryContext) -> Messages {
        self.tables
            .lock()
            .unwrap()
            .entry(context.object_identifier.clone())
            .or_default()
            .clone()
    }
}

impl Factory for ByteStore {
    fn factory_identifier(&self) -> &str {
        "bytes"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new(FORMAT)]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

impl DynamicTableFactory for ByteStore {}

impl DynamicTableSourceFactory for ByteStore {
    fn create_dynamic_table_source(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        let registry = self.env.upgrade().unwrap().factory_registry();
        let mut helper = FactoryUtil::create_table_factory_helper(&registry, self, context);
        let format = helper.discover_decoding_format(FORMAT)?;
        Ok(Box::new(Source {
            messages: self.open(context),
            decoder: format.create_runtime_decoder(context.schema())?,
        }))
    }
}

impl DynamicTableSinkFactory for ByteStore {
    fn create_dynamic_table_sink(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        let registry = self.env.upgrade().unwrap().factory_registry();
        let mut helper = FactoryUtil::create_table_factory_helper(&registry, self, context);
        let format = helper.discover_encoding_format(FORMAT)?;
        Ok(Box::new(Sink {
            messages: self.open(context),
            encoder: format.create_runtime_encoder(context.schema())?,
        }))
    }
}

struct Source {
    messages: Messages,
    decoder: Box<dyn RowDataDeserializer>,
}

impl DynamicTableSource for Source {
    fn as_summary_string(&self) -> String {
        "byte source".into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        let mut rows = vec![];
        for message in self.messages.lock().unwrap().iter() {
            rows.extend(self.decoder.deserialize_batch(message)?);
        }
        Ok(rows)
    }
}

struct Sink {
    messages: Messages,
    encoder: Box<dyn RowDataSerializer>,
}

impl DynamicTableSink for Sink {
    fn as_summary_string(&self) -> String {
        "byte sink".into()
    }

    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        let messages = rows
            .iter()
            .map(|row| self.encoder.serialize(row))
            .collect::<Result<Vec<_>>>()?;
        self.messages.lock().unwrap().extend(messages);
        Ok(rows.len() as u64)
    }
}

fn environment() -> Result<(Arc<TableEnvironment>, Arc<ByteStore>)> {
    let env = Arc::new(TableEnvironment::new());
    let store = Arc::new(ByteStore {
        env: Arc::downgrade(&env),
        tables: Mutex::default(),
    });
    env.register_table_source_factory(store.clone())?;
    env.register_table_sink_factory(store.clone())?;
    env.register_decoding_format_factory(Arc::new(WireFactory))?;
    env.register_encoding_format_factory(Arc::new(WireFactory))?;
    Ok((env, store))
}

const CREATE_SRC: &str = "CREATE TABLE src (
    id INT NOT NULL, name STRING, active BOOLEAN NOT NULL, score DOUBLE
) WITH ('connector' = 'bytes', 'format' = 'wire', 'wire.prefix' = 'src:')";

fn assert_ok(result: TableResult) {
    assert_eq!(result.schema().columns[0].name, "result");
    assert_eq!(result.rows(), [RowData::insert(vec![VarChar("OK".into())])]);
}

fn assert_count(result: TableResult, rows: i64) {
    assert_eq!(result.rows(), [RowData::insert(vec![BigInt(rows)])]);
}

#[test]
fn sql_inserts_filters_and_copies_between_encoded_dynamic_tables() -> Result<()> {
    let (env, store) = environment()?;
    assert_ok(env.execute_sql(CREATE_SRC)?);
    assert_count(
        env.execute_sql(
            "INSERT INTO src VALUES
            (1, 'O''Brien, (AND); FROM', TRUE, 12.5),
            (2, NULL, true, 2.5), (3, '上海', false, 10), (4, 'skip', FALSE, NULL);",
        )?,
        4,
    );
    let messages = store.tables.lock().unwrap()[&env.resolve_path("src")?].clone();
    let bytes = messages.lock().unwrap();
    assert_eq!(bytes.len(), 4);
    assert!(bytes.iter().all(|message| message.starts_with(b"src:")));
    drop(bytes);

    let result = env.execute_sql(
        "SELECT name AS label, id FROM src
         WHERE name = 'O''Brien, (AND); FROM' OR active = FALSE AND score < 11",
    )?;
    assert_eq!(
        result.schema().columns,
        [
            Column::new("label", LogicalType::VarChar),
            Column::new("id", LogicalType::Int).not_null(),
        ]
    );
    let first = RowData::insert(vec![VarChar("O'Brien, (AND); FROM".into()), Int(1)]);
    assert_eq!(
        result.rows(),
        [
            first.clone(),
            RowData::insert(vec![VarChar("上海".into()), Int(3)])
        ]
    );

    assert_ok(env.execute_sql(
        "CREATE TABLE dst (label STRING, user_id INT NOT NULL)
        WITH ('connector'='bytes', 'format'='wire', 'wire.prefix'='dst:')",
    )?);
    assert_count(
        env.execute_sql(
            "INSERT INTO dst SELECT name AS label, id FROM src
             WHERE active = TRUE AND (score > 10 OR name IS NULL)",
        )?,
        2,
    );
    assert_eq!(
        env.execute_sql("SELECT * FROM dst")?.rows(),
        [first, RowData::insert(vec![Null, Int(2)])]
    );
    assert_eq!(env.execute_sql("SELECT * FROM src")?.row_count(), 4);
    Ok(())
}

#[test]
fn projected_reads_preserve_column_order_and_nullability_and_support_views() -> Result<()> {
    let (env, store) = environment()?;
    env.execute_sql(CREATE_SRC)?;
    assert_config_error(
        env.from_table_projected("src", &["id", "missing"]),
        "missing",
    );
    assert_config_error(env.from_table_projected("src", &[]), "at least one");
    assert_config_error(env.execute_sql("SELECT missing AS id FROM src"), "missing");
    assert!(store.tables.lock().unwrap().is_empty());

    env.execute_sql("INSERT INTO src VALUES (7, 'x', FALSE, NULL)")?;
    let projected = env.from_table_projected("src", &["score", "id"])?;
    assert_eq!(
        projected.schema().columns,
        [
            Column::new("score", LogicalType::Double),
            Column::new("id", LogicalType::Int).not_null(),
        ]
    );
    assert_eq!(
        projected.execute().rows(),
        [RowData::insert(vec![Null, Int(7)])]
    );
    env.create_temporary_view("src", &projected)?;
    let view = env.from_table_projected("src", &["id"])?;
    assert_eq!(
        view.execute(),
        env.execute_sql("SELECT id FROM src WHERE score IS NULL")?
    );
    assert_config_error(env.from_table_projected("src", &["name"]), "name");
    Ok(())
}

#[test]
fn wire_formats_round_trip_and_validate_projection_before_decoding() -> Result<()> {
    let (env, store) = environment()?;
    let context = DynamicTableFactoryContext::new(
        env.resolve_path("src")?,
        FactoryUtil::parse_create_table_with_options(CREATE_SRC)?.into_catalog_table(),
    );
    let registry = env.factory_registry();
    let mut helper = FactoryUtil::create_table_factory_helper(&registry, &*store, &context);
    let schema = context.schema();
    let encoder = helper
        .discover_encoding_format(FORMAT)?
        .create_runtime_encoder(schema)?;
    let format = helper.discover_decoding_format(FORMAT)?;
    helper.validate()?;
    let row = RowData::insert(vec![Int(9), Null, Boolean(false), Double(1.5)]);
    let bytes = encoder.serialize(&row)?;
    assert!(bytes.starts_with(b"src:"));
    assert_eq!(
        format.create_runtime_decoder(schema)?.deserialize(&bytes)?,
        Some(row)
    );
    assert_eq!(
        format
            .apply_projection(schema, &[3, 1, 0])?
            .deserialize_batch(&bytes)?,
        [RowData::insert(vec![Double(1.5), Null, Int(9)])]
    );
    assert_config_error(
        format.apply_projection(schema, &[0, 4]),
        "wire projection index 4 out of bounds",
    );
    Ok(())
}

#[test]
fn sql_rejects_unknown_connector_and_invalid_format_before_publication() -> Result<()> {
    let (env, store) = environment()?;
    for (options, expected) in [
        ("'connector'='missing'", "unknown connector 'missing'"),
        (
            "'connector'='bytes','format'='missing'",
            "unknown decoding format 'missing'",
        ),
        ("'connector'='bytes','format'='wire'", "wire.prefix"),
        (
            "'connector'='bytes','format'='wire','wire.prefix'='x','wire.typo'='y'",
            "wire.typo",
        ),
    ] {
        let sql = format!("CREATE TABLE src (n INT) WITH ({options})");
        assert_config_error(env.execute_sql(&sql), expected);
        assert_config_error(env.execute_sql("SELECT * FROM src"), "does not exist");
    }
    assert!(store.tables.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn drop_and_if_exists_respect_temporary_tables_and_clear_local_rows() -> Result<()> {
    let (env, _) = environment()?;
    assert_ok(env.execute_sql(CREATE_SRC)?);
    assert_ok(env.execute_sql("DROP TEMPORARY TABLE IF EXISTS src")?);
    assert_config_error(
        env.execute_sql("DROP TEMPORARY TABLE src"),
        "does not exist",
    );
    assert_ok(env.execute_sql("DROP TABLE src;")?);
    assert_config_error(env.execute_sql("SELECT * FROM src"), "does not exist");
    assert_config_error(env.execute_sql("DROP TABLE src"), "does not exist");
    assert_ok(env.execute_sql("DROP TABLE IF EXISTS src")?);

    let ddl = "CREATE TEMPORARY TABLE IF NOT EXISTS src (id INT) WITH ('format' = 'local')";
    assert_ok(env.execute_sql(ddl)?);
    env.execute_sql("INSERT INTO src VALUES (1)")?;
    assert_ok(env.execute_sql(ddl)?);
    assert_eq!(env.execute_sql("SELECT * FROM src")?.row_count(), 1);
    assert_ok(env.execute_sql("DROP TEMPORARY TABLE src")?);
    assert_ok(env.execute_sql("DROP TEMPORARY TABLE IF EXISTS src")?);
    assert_ok(env.execute_sql(ddl)?);
    assert_eq!(env.execute_sql("SELECT * FROM src")?.row_count(), 0);
    Ok(())
}

#[test]
fn local_sql_handles_typed_literals_quoted_names_and_async_queries() -> Result<()> {
    let (env, store) = environment()?;
    env.execute_sql(
        "create table `local rows` (
        i TINYINT, j SMALLINT, k BIGINT, f FLOAT, d DOUBLE, `from` STRING, enabled BOOLEAN
    ) with ('format'='unregistered')",
    )?;
    assert_count(
        env.execute_sql(
            "insert into default_database.`local rows` values
         (-128, +32000, 9007199254740993, -2.5, 1e-2, 'it''s OR, WHERE', TRUE),
         (0, 0, 9007199254740992, 0, 1, NULL, false);",
        )?,
        2,
    );
    let query = "select * from default_catalog.default_database.`local rows`
        where i<0 and j<=32000 and k!=9007199254740992 and f<>0
        and d>=0.01 and `from` is not null and enabled = true;";
    let mut future = std::pin::pin!(env.execute_sql_async(query));
    let Poll::Ready(result) = future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
    else {
        panic!("in-memory catalog unexpectedly suspended");
    };
    assert_eq!(
        result?.rows(),
        [RowData::insert(vec![
            TinyInt(-128),
            SmallInt(32000),
            BigInt(9007199254740993),
            Float(-2.5),
            Double(0.01),
            VarChar("it's OR, WHERE".into()),
            Boolean(true),
        ])]
    );
    assert_eq!(
        env.from_table_projected("local rows", &["enabled", "i"])?
            .execute()
            .rows(),
        [
            RowData::insert(vec![Boolean(true), TinyInt(-128)]),
            RowData::insert(vec![Boolean(false), TinyInt(0)])
        ]
    );
    assert_eq!(
        env.execute_sql("SELECT i FROM `local rows` WHERE `from` = NULL")?
            .row_count(),
        0
    );
    assert_count(
        env.execute_sql("INSERT INTO `local rows` SELECT * FROM `local rows` WHERE k < 0")?,
        0,
    );
    assert!(store.tables.lock().unwrap().is_empty());
    Ok(())
}

#[test]
fn invalid_sql_does_not_write_partial_batches_or_execute_trailing_statements() -> Result<()> {
    let env = TableEnvironment::new();
    env.execute_sql("CREATE TABLE t (id INT NOT NULL, s STRING) WITH ('format'='local')")?;
    for sql in [
        "INSERT INTO t VALUES (1, 'ok'), (NULL, 'bad')",
        "INSERT INTO t VALUES (1, 'ok'), (2)",
        "INSERT INTO t VALUES (1, 2)",
        "INSERT INTO t VALUES (2147483648, 'overflow')",
        "INSERT INTO t VALUES (1, unquoted)",
        "INSERT INTO t VALUES (1, 'unterminated)",
        "INSERT INTO t VALUES (1, 'ok'); DROP TABLE t",
        "INSERT INTO t SELECT id FROM t",
        "SELECT id AS a, s AS a FROM t",
        "SELECT * FROM t WHERE unknown IS NOT NULL",
        "SELECT * FROM t WHERE id >",
        "SELECT * FROM t WHERE (id = 1 OR id = 2",
        "SELECT * FROM t WHERE s = TRUE",
        "DROP TABLE t garbage",
        "DELETE FROM t",
    ] {
        let error = env.execute_sql(sql).unwrap_err();
        assert_eq!(error.code, ErrorCode::Config, "{sql}: {error}");
    }
    let nested = format!(
        "SELECT * FROM t WHERE {}TRUE{}",
        "(".repeat(512),
        ")".repeat(512)
    );
    assert_config_error(env.execute_sql(&nested), "predicate too complex");
    assert_eq!(env.execute_sql("SELECT * FROM t")?.row_count(), 0);
    Ok(())
}
