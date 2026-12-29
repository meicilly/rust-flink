use flink_table_common::*;
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::BTreeMap;
use std::sync::Arc;

type Options = BTreeMap<String, String>;

fn options(entries: &[(&str, &str)]) -> Options {
    entries.iter().map(|&(k, v)| (k.into(), v.into())).collect()
}

fn context(entries: &[(&str, &str)]) -> DynamicTableFactoryContext {
    let schema = Schema::new(vec![Column::new("payload", LogicalType::VarBinary)]);
    DynamicTableFactoryContext::new(
        ObjectIdentifier::new("catalog", "db", "events"),
        CatalogTable::new(schema, options(entries)),
    )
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

struct Connector(&'static str);

impl Factory for Connector {
    fn factory_identifier(&self) -> &str {
        self.0
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("path").with_deprecated_keys(["old-path", "location"])]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![
            ConfigOption::new("batch-size").with_default("100"),
            ConfigOption::new(FORMAT),
            ConfigOption::new(KEY_FORMAT),
            ConfigOption::new(VALUE_FORMAT),
        ]
    }
}

#[test]
fn required_and_unsupported_options_identify_the_factory_and_key() {
    let factory = Connector("files");
    assert_config_error(
        FactoryUtil::validate_factory_options(&factory, &options(&[(CONNECTOR, "files")])),
        "missing required options for 'files': path",
    );
    assert_config_error(
        FactoryUtil::validate_factory_options(
            &factory,
            &options(&[("path", "/in"), ("typo", "x")]),
        ),
        "unsupported options for 'files': typo",
    );
}

#[test]
fn helper_resolves_defaults_and_deprecated_keys_without_changing_catalog_options() -> Result<()> {
    let registry = FactoryRegistry::new();
    let factory = Connector("files");
    let ctx = context(&[("location", "/legacy"), ("old-path", "/old")]);
    let helper = FactoryUtil::create_table_factory_helper(&registry, &factory, &ctx);
    helper.validate()?;
    assert_eq!(
        helper.options(),
        &options(&[("path", "/old"), ("batch-size", "100")])
    );
    assert_eq!(
        ctx.options(),
        &options(&[("location", "/legacy"), ("old-path", "/old")])
    );

    let ctx = context(&[("old-path", "/old"), ("path", "/new"), ("batch-size", "3")]);
    let helper = FactoryUtil::create_table_factory_helper(&registry, &factory, &ctx);
    helper.validate()?;
    assert_eq!(
        helper.options(),
        &options(&[("path", "/new"), ("batch-size", "3")])
    );
    Ok(())
}

// A one-column binary format whose wire prefix makes each selector observable.
struct TaggedFactory;

impl Factory for TaggedFactory {
    fn factory_identifier(&self) -> &str {
        "tagged"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("prefix").with_deprecated_keys(["tag"])]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![]
    }
}

impl FormatFactory for TaggedFactory {}

impl DecodingFormatFactory for TaggedFactory {
    fn create_decoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &Options,
    ) -> Result<Box<dyn DecodingFormat>> {
        Ok(Box::new(Tagged::new(options)?))
    }
}

impl EncodingFormatFactory for TaggedFactory {
    fn create_encoding_format(
        &self,
        _: &DynamicTableFactoryContext,
        options: &Options,
    ) -> Result<Box<dyn EncodingFormat>> {
        Ok(Box::new(Tagged::new(options)?))
    }
}

#[derive(Clone)]
struct Tagged(Vec<u8>);

impl Tagged {
    fn new(options: &Options) -> Result<Self> {
        assert_eq!(options.len(), 1, "unexpected format options: {options:?}");
        if options["prefix"].is_empty() {
            return Err(RhError::new(ErrorCode::Config, "empty wire prefix"));
        }
        Ok(Self(options["prefix"].as_bytes().to_vec()))
    }
}

impl Format for Tagged {
    fn changelog_mode(&self) -> ChangelogMode {
        ChangelogMode::insert_only()
    }
}

impl DecodingFormat for Tagged {
    fn create_runtime_decoder(&self, _: &Schema) -> Result<Box<dyn RowDataDeserializer>> {
        Ok(Box::new(self.clone()))
    }
}

impl EncodingFormat for Tagged {
    fn create_runtime_encoder(&self, _: &Schema) -> Result<Box<dyn RowDataSerializer>> {
        Ok(Box::new(self.clone()))
    }
}

impl RowDataDeserializer for Tagged {
    fn deserialize(&self, bytes: &[u8]) -> Result<Option<RowData>> {
        Ok(bytes
            .strip_prefix(self.0.as_slice())
            .map(|payload| RowData::insert(vec![FieldValue::VarBinary(payload.to_vec())])))
    }
}

impl RowDataSerializer for Tagged {
    fn serialize(&self, row: &RowData) -> Result<Vec<u8>> {
        let [FieldValue::VarBinary(payload)] = row.fields.as_slice() else {
            panic!("expected a single binary field");
        };
        Ok([self.0.as_slice(), payload].concat())
    }
}

fn formats() -> Result<FactoryRegistry> {
    let registry = FactoryRegistry::new();
    registry.register_decoding_format_factory(Arc::new(TaggedFactory))?;
    registry.register_encoding_format_factory(Arc::new(TaggedFactory))?;
    Ok(registry)
}

#[test]
fn format_discovery_isolates_and_strips_each_selector_prefix() -> Result<()> {
    let registry = formats()?;
    let factory = Arc::new(Connector("files"));
    registry.register_table_source_factory(factory.clone())?;
    registry.register_table_sink_factory(factory.clone())?;
    let ctx = context(&[
        (CONNECTOR, "files"),
        ("path", "/in"),
        (FORMAT, "tagged"),
        ("tagged.prefix", "row:"),
        (KEY_FORMAT, "tagged"),
        ("key.tagged.tag", "key:"),
        (VALUE_FORMAT, "tagged"),
        ("value.tagged.prefix", "value:"),
    ]);
    let mut helper = FactoryUtil::create_table_factory_helper(&registry, factory.as_ref(), &ctx);
    let row = RowData::insert(vec![FieldValue::VarBinary(b"abc".to_vec())]);
    for (key, wire) in [
        (FORMAT, "row:abc"),
        (KEY_FORMAT, "key:abc"),
        (VALUE_FORMAT, "value:abc"),
    ] {
        let decoder = helper
            .discover_decoding_format(key)?
            .create_runtime_decoder(ctx.schema())?;
        let encoder = helper
            .discover_encoding_format(key)?
            .create_runtime_encoder(ctx.schema())?;
        assert_eq!(decoder.deserialize(wire.as_bytes())?.as_ref(), Some(&row));
        assert_eq!(encoder.serialize(&row)?, wire.as_bytes());
    }
    helper.validate()?;
    FactoryUtil::validate_table_options(&registry, &ctx)
}

#[test]
fn format_discovery_rejects_missing_unknown_and_invalid_suboptions() -> Result<()> {
    let registry = formats()?;
    let ctx = context(&[
        ("path", "/in"),
        (FORMAT, "tagged"),
        ("tagged.prefix", ""),
        (KEY_FORMAT, "tagged"),
        (VALUE_FORMAT, "tagged"),
        ("value.tagged.prefix", "v"),
        ("value.tagged.typo", "x"),
    ]);
    let mut helper = FactoryUtil::create_table_factory_helper(&registry, &Connector("files"), &ctx);
    assert_config_error(
        helper.discover_decoding_format(KEY_FORMAT),
        "missing required options for 'tagged': key.tagged.prefix",
    );
    assert_config_error(
        helper.discover_encoding_format(VALUE_FORMAT),
        "unsupported options for 'tagged': value.tagged.typo",
    );
    assert_config_error(helper.discover_decoding_format(FORMAT), "empty wire prefix");
    // Failed discovery must not consume the rejected options.
    assert_config_error(helper.validate(), "value.tagged.typo");
    Ok(())
}

impl DynamicTableFactory for Connector {}

impl DynamicTableSourceFactory for Connector {
    fn create_dynamic_table_source(
        &self,
        _: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSource>> {
        panic!("discovery and validation must not open a source")
    }
}

impl DynamicTableSinkFactory for Connector {
    fn create_dynamic_table_sink(
        &self,
        _: &DynamicTableFactoryContext,
    ) -> Result<Box<dyn DynamicTableSink>> {
        panic!("discovery and validation must not open a sink")
    }
}

#[test]
fn connector_lookup_routes_by_role_and_identifier_without_opening_tables() -> Result<()> {
    let registry = FactoryRegistry::new();
    registry.register_table_source_factory(Arc::new(Connector("input")))?;
    registry.register_table_sink_factory(Arc::new(Connector("output")))?;
    let input = context(&[(CONNECTOR, "input"), ("path", "/in")]);
    let output = context(&[(CONNECTOR, "output"), ("path", "/out")]);
    FactoryUtil::validate_table_options(&registry, &input)?;
    FactoryUtil::validate_table_options(&registry, &output)?;
    assert_eq!(
        FactoryUtil::discover_table_source_factory(&registry, input.options())?
            .factory_identifier(),
        "input"
    );
    assert_eq!(
        FactoryUtil::discover_table_sink_factory(&registry, output.options())?.factory_identifier(),
        "output"
    );
    assert_config_error(
        FactoryUtil::discover_table_source_factory(&registry, output.options()),
        "unknown source connector 'output'",
    );
    assert_config_error(
        FactoryUtil::discover_table_sink_factory(&registry, input.options()),
        "unknown sink connector 'input'",
    );
    Ok(())
}

#[test]
fn connector_lookup_rejects_missing_blank_and_unknown_identifiers() {
    let registry = FactoryRegistry::new();
    for ctx in [context(&[]), context(&[(CONNECTOR, "  ")])] {
        assert_config_error(
            FactoryUtil::create_dynamic_table_source(&registry, &ctx),
            "missing required table option 'connector'",
        );
        assert_config_error(
            FactoryUtil::create_dynamic_table_sink(&registry, &ctx),
            "missing required table option 'connector'",
        );
    }
    let ctx = context(&[(CONNECTOR, "missing")]);
    assert_config_error(
        FactoryUtil::validate_table_options(&registry, &ctx),
        "unknown connector 'missing'",
    );
}

#[test]
fn duplicate_registration_is_scoped_to_each_factory_role() -> Result<()> {
    let registry = formats()?;
    registry.register_table_source_factory(Arc::new(Connector("files")))?;
    registry.register_table_sink_factory(Arc::new(Connector("files")))?;
    assert_config_error(
        registry.register_table_source_factory(Arc::new(Connector("files"))),
        "source connector factory 'files' is already registered",
    );
    assert_config_error(
        registry.register_table_sink_factory(Arc::new(Connector("files"))),
        "sink connector factory 'files' is already registered",
    );
    assert_config_error(
        registry.register_decoding_format_factory(Arc::new(TaggedFactory)),
        "decoding format factory 'tagged' is already registered",
    );
    assert_config_error(
        registry.register_encoding_format_factory(Arc::new(TaggedFactory)),
        "encoding format factory 'tagged' is already registered",
    );
    Ok(())
}

#[test]
fn create_table_parses_types_constraints_and_escaped_quotes() -> Result<()> {
    let ddl = FactoryUtil::parse_create_table_with_options(
        r#"CREATE TEMPORARY TABLE IF NOT EXISTS db.`order``log` (
            id BIGINT, "item""name" VARCHAR(32) NOT NULL,
            amount DECIMAL(12, 2), at TIMESTAMP(3), raw BYTES, active BOOLEAN NOT NULL,
            PRIMARY KEY (id, "item""name") NOT ENFORCED
        ) WITH ('connector' = 'files', 'format' = 'tagged',
                'path' = 'a,b=''quoted''(x)', 'tagged.prefix' = 'it''s:');"#,
    )?;
    assert_eq!(ddl.table_path, "db.order`log");
    assert!(ddl.is_temporary && ddl.if_not_exists);
    assert_eq!(
        ddl.schema,
        Schema::new(vec![
            Column::new("id", LogicalType::BigInt).not_null(),
            Column::new("item\"name", LogicalType::VarChar).not_null(),
            Column::new(
                "amount",
                LogicalType::Decimal {
                    precision: 12,
                    scale: 2
                }
            ),
            Column::new("at", LogicalType::Timestamp { precision: 3 }),
            Column::new("raw", LogicalType::VarBinary),
            Column::new("active", LogicalType::Boolean).not_null(),
        ])
        .with_primary_key(vec!["id".into(), "item\"name".into()])
    );
    assert_eq!(
        ddl.options,
        options(&[
            (CONNECTOR, "files"),
            (FORMAT, "tagged"),
            ("path", "a,b='quoted'(x)"),
            ("tagged.prefix", "it's:"),
        ])
    );
    Ok(())
}

#[test]
fn create_table_rejects_duplicate_with_keys() {
    assert_config_error(
        FactoryUtil::parse_create_table_with_options(
            "CREATE TABLE t (id INT) WITH ('connector'='files', 'format'='a', 'format'='b')",
        ),
        "duplicate WITH option 'format'",
    );
}
