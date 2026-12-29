use flink_table_api::*;
use rh_common_error::ErrorCode;
use std::collections::BTreeMap;
use std::future::Future;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

fn run(future: impl Future<Output = Result<()>>) -> Result<()> {
    match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("in-memory catalog unexpectedly suspended"),
    }
}

// Each topic lives outside the session so a fallback to session rows is observable.
#[derive(Default)]
struct BufferFactory {
    topics: Mutex<BTreeMap<String, Buffer>>,
}

impl BufferFactory {
    fn open(&self, context: &DynamicTableFactoryContext) -> Buffer {
        self.topics
            .lock()
            .unwrap()
            .entry(context.options()["topic"].clone())
            .or_default()
            .clone()
    }
}

impl Factory for BufferFactory {
    fn factory_identifier(&self) -> &str {
        "buffer"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("topic"), ConfigOption::new(FORMAT)]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

impl DynamicTableFactory for BufferFactory {}

impl DynamicTableSourceFactory for BufferFactory {
    fn create_dynamic_table_source(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        Ok(Box::new(self.open(context)))
    }
}

impl DynamicTableSinkFactory for BufferFactory {
    fn create_dynamic_table_sink(
        &self,
        context: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        Ok(Box::new(self.open(context)))
    }
}

#[derive(Clone, Default)]
struct Buffer(Arc<Mutex<Vec<RowData>>>);

impl DynamicTableSource for Buffer {
    fn as_summary_string(&self) -> String {
        "buffer source".into()
    }

    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn scan_rows(&self) -> Result<Vec<RowData>> {
        Ok(self.0.lock().unwrap().clone())
    }
}

impl DynamicTableSink for Buffer {
    fn as_summary_string(&self) -> String {
        "buffer sink".into()
    }

    fn changelog_mode(&self, _: &ChangelogMode) -> ChangelogMode {
        ChangelogMode::insert_only()
    }

    fn write_rows(&self, rows: &[RowData]) -> Result<u64> {
        self.0.lock().unwrap().extend_from_slice(rows);
        Ok(rows.len() as u64)
    }
}

struct Rows;

impl Factory for Rows {
    fn factory_identifier(&self) -> &str {
        "rows"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("version")]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

impl FormatFactory for Rows {}

impl DecodingFormatFactory for Rows {
    fn create_decoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn DecodingFormat>> {
        assert_eq!(options["version"], "1");
        Ok(Box::new(Rows))
    }
}

impl EncodingFormatFactory for Rows {
    fn create_encoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &BTreeMap<String, String>,
    ) -> Result<Box<dyn EncodingFormat>> {
        assert_eq!(options["version"], "1");
        Ok(Box::new(Rows))
    }
}

impl Format for Rows {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl DecodingFormat for Rows {
    fn create_runtime_decoder(&self, _: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        panic!("native RowData buffers require no byte decoder")
    }
}

impl EncodingFormat for Rows {
    fn create_runtime_encoder(&self, _: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        panic!("native RowData buffers require no byte encoder")
    }
}

const CREATE_INPUT: &str = "CREATE TABLE events (id INT NOT NULL) WITH (
    'connector' = 'buffer', 'topic' = 'input', 'format' = 'rows', 'rows.version' = '1'
)";

fn environment() -> Result<(TableEnvironment, Arc<BufferFactory>)> {
    let env = TableEnvironment::new();
    let buffers = Arc::new(BufferFactory::default());
    env.register_table_source_factory(buffers.clone())?;
    env.register_table_sink_factory(buffers.clone())?;
    env.register_decoding_format_factory(Arc::new(Rows))?;
    env.register_encoding_format_factory(Arc::new(Rows))?;
    Ok((env, buffers))
}

fn schema() -> Schema {
    Schema::new(vec![Column::new("id", LogicalType::Int).not_null()])
}

fn buffer_table(topic: &str) -> CatalogTable {
    CatalogTable::new(
        schema(),
        BTreeMap::from([
            (CONNECTOR.into(), "buffer".into()),
            ("topic".into(), topic.into()),
            (FORMAT.into(), "rows".into()),
            ("rows.version".into(), "1".into()),
        ]),
    )
}

fn row(id: i32) -> RowData {
    RowData::insert(vec![FieldValue::Int(id)])
}

#[test]
fn registration_and_discovery_are_scoped_by_role_and_session() -> Result<()> {
    let env = TableEnvironment::new();
    let session = env.clone();
    let buffers = Arc::new(BufferFactory::default());
    env.register_table_source_factory(buffers.clone())?;
    env.register_decoding_format_factory(Arc::new(Rows))?;
    assert_eq!(session.list_table_source_factories(), ["buffer"]);
    assert_eq!(session.list_decoding_format_factories(), ["rows"]);
    assert!(session.list_table_sink_factories().is_empty());
    assert!(session.list_encoding_format_factories().is_empty());

    env.register_table_sink_factory(buffers)?;
    assert_eq!(session.list_table_sink_factories(), ["buffer"]);
    let error = session.execute_create_table_sql(CREATE_INPUT).unwrap_err();
    assert!(
        error.message.contains("unknown encoding format 'rows'"),
        "{error}"
    );
    env.register_encoding_format_factory(Arc::new(Rows))?;
    assert_eq!(session.list_encoding_format_factories(), ["rows"]);
    session.execute_create_table_sql(CREATE_INPUT)?;
    assert!(TableEnvironment::new()
        .list_table_source_factories()
        .is_empty());
    Ok(())
}

#[test]
fn sql_and_programmatic_creation_reject_invalid_options_before_publication() -> Result<()> {
    run(async {
        let (env, buffers) = environment()?;
        let catalog = env.catalog(DEFAULT_CATALOG)?;
        let cases = [
            (
                "'connector'='buffer', 'format'='rows', 'rows.version'='1'",
                "missing required options for 'buffer': topic",
            ),
            (
                "'connector'='buffer', 'topic'='in'",
                "missing required options for 'buffer': format",
            ),
            (
                "'connector'='buffer', 'topic'='in', 'format'='rows', 'rows.version'='1', 'typo'='x'",
                "unsupported options for 'buffer': typo",
            ),
            (
                "'connector'='buffer', 'topic'='in', 'format'='rows'",
                "missing required options for 'rows': rows.version",
            ),
            (
                "'connector'='buffer', 'topic'='in', 'format'='rows', 'rows.version'='1', 'rows.typo'='x'",
                "unsupported options for 'rows': rows.typo",
            ),
            (
                "'connector'='unknown', 'format'='rows'",
                "unknown connector 'unknown'",
            ),
            (
                "'connector'='buffer', 'topic'='in', 'format'='unknown'",
                "unknown decoding format 'unknown'",
            ),
        ];
        for (options, expected) in cases {
            let sql = format!("CREATE TABLE rejected (id INT) WITH ({options})");
            let definition =
                FactoryUtil::parse_create_table_with_options(&sql)?.into_catalog_table();
            let sql_error = env.execute_create_table_sql(&sql).unwrap_err();
            let api_error = env.create_table("rejected", definition).await.unwrap_err();
            for error in [sql_error, api_error] {
                assert_eq!(error.code, ErrorCode::Config);
                assert!(
                    error.message.contains(expected),
                    "{sql}: expected {expected:?}, got {error}"
                );
            }
            assert_eq!(catalog.get_table(DEFAULT_DATABASE, "rejected").await?, None);
        }
        assert!(buffers.topics.lock().unwrap().is_empty());
        Ok(())
    })
}

#[test]
fn direct_connectors_and_table_operations_share_data_across_bindings() -> Result<()> {
    run(async {
        let (env, buffers) = environment()?;
        let id = env.execute_create_table_sql(CREATE_INPUT)?;
        assert_eq!(
            id,
            ObjectIdentifier::new(DEFAULT_CATALOG, DEFAULT_DATABASE, "events")
        );
        assert_eq!(
            env.catalog(&id.catalog)?
                .get_table(&id.database, &id.object)
                .await?,
            Some(buffer_table("input"))
        );
        env.create_table("selected", buffer_table("output")).await?;
        assert!(buffers.topics.lock().unwrap().is_empty());

        let rows = [row(1), row(2), row(3)];
        let sink = env.create_dynamic_table_sink("events")?;
        assert_eq!(sink.write_rows(&rows)?, 3);
        let input = env.from_table("events").await?;
        assert_eq!(input.execute().rows(), rows);

        let output = env.create_dynamic_table_source("selected")?;
        assert!(output.scan_rows()?.is_empty());
        let result = env
            .execute_insert("selected", input.filter(col("id").gt(1))?)
            .await?;
        assert_eq!(
            result.rows(),
            [RowData::insert(vec![FieldValue::BigInt(2)])]
        );
        assert_eq!(output.scan_rows()?, rows[1..]);
        assert_eq!(
            env.from_table("selected").await?.execute().rows(),
            &rows[1..]
        );
        assert_eq!(env.from_table("events").await?.execute().rows(), rows);
        Ok(())
    })
}

#[test]
fn tables_without_a_connector_keep_local_rows_with_factories_registered() -> Result<()> {
    run(async {
        let (env, buffers) = environment()?;
        env.create_table("local", CatalogTable::new(schema(), BTreeMap::new()))
            .await?;
        assert!(env.from_table("local").await?.execute().rows().is_empty());
        let input = env.from_values(schema(), vec![row(4), row(5)])?;
        input.execute_insert("local").await?;
        input.limit(1).execute_insert("local").await?;
        assert_eq!(
            env.from_table("local").await?.execute().rows(),
            [row(4), row(5), row(4)]
        );
        assert!(env.create_dynamic_table_source("local").is_err());
        assert!(env.create_dynamic_table_sink("local").is_err());

        // A format option alone must not trigger factory discovery.
        env.execute_create_table_sql(
            "CREATE TABLE legacy (id INT NOT NULL) WITH ('format' = 'unregistered')",
        )?;
        env.execute_insert("legacy", &input).await?;
        assert_eq!(env.from_table("legacy").await?.execute(), input.execute());
        assert!(buffers.topics.lock().unwrap().is_empty());
        Ok(())
    })
}
