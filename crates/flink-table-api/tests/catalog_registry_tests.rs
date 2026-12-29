use flink_table_api::*;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

fn options(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
    entries
        .iter()
        .map(|(key, value)| (key.to_string(), value.to_string()))
        .collect()
}

#[derive(Default)]
struct TestFactory(Mutex<Vec<CatalogFactoryContext>>);

impl Factory for TestFactory {
    fn factory_identifier(&self) -> &str {
        "tenant"
    }

    fn required_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("tenant-id").with_deprecated_keys(["old-id"])]
    }

    fn optional_options(&self) -> Vec<ConfigOption> {
        vec![ConfigOption::new("region").with_default("east")]
    }
}

impl CatalogFactory for TestFactory {
    fn create_catalog(&self, context: &CatalogFactoryContext) -> Result<Arc<dyn Catalog>> {
        self.0.lock().unwrap().push(context.clone());
        let options = context.options();
        let db = format!("{}-{}", options["region"], options["tenant-id"]);
        Ok(Arc::new(InMemoryCatalog::with_default_database(
            context.name(),
            db,
        )))
    }
}

#[test]
fn catalog_plugins_are_discovered_and_validated_before_creation() -> Result<()> {
    let registry = CatalogRegistry::new();
    assert!(registry.list_catalog_factories().is_empty());
    register_builtin_catalog_factories(&registry)?;
    assert!(register_builtin_catalog_factories(&registry).is_err());
    let factory = Arc::new(TestFactory::default());
    let shared = registry.clone();
    registry.register_catalog_factory(factory.clone())?;
    assert!(shared
        .register_catalog_factory(Arc::new(TestFactory::default()))
        .is_err());
    assert_eq!(
        shared.list_catalog_factories(),
        ["generic_in_memory", "hive", "tenant"]
    );
    assert_eq!(
        shared
            .discover_catalog_factory("hive")?
            .factory_identifier(),
        "hive"
    );
    assert!(registry.discover_catalog_factory("Hive").is_err());
    for (values, message) in [
        (options(&[]), "type"),
        (options(&[("type", "  ")]), "type"),
        (options(&[("type", "not-installed")]), "not-installed"),
        (options(&[("type", "tenant")]), "tenant-id"),
        (
            options(&[("type", "tenant"), ("tenant-id", " ")]),
            "tenant-id",
        ),
        (
            options(&[
                ("type", "tenant"),
                ("tenant-id", "x"),
                ("connector", "kafka"),
            ]),
            "connector",
        ),
        (
            options(&[("type", "generic_in_memory"), ("hive-version", "3.1.3")]),
            "hive-version",
        ),
        (
            options(&[("type", "hive"), ("warehouse", " ")]),
            "warehouse",
        ),
    ] {
        let Err(error) = shared.create_catalog("c", values) else {
            panic!("expected validation failure for {message}")
        };
        assert!(error.message.contains(message), "{error}");
    }
    assert!(factory.0.lock().unwrap().is_empty());

    let config = options(&[("key", "session")]);
    let context =
        CatalogFactoryContext::new("alias", options(&[("type", "tenant"), ("old-id", "42")]))
            .with_configuration(config.clone());
    let instance = registry.create_catalog_with_context(context)?;
    assert_eq!(instance.default_database(), "east-42");
    assert_eq!(instance.name(), "alias");
    let seen = factory.0.lock().unwrap().pop().unwrap();
    assert_eq!(seen.configuration(), &config);
    assert!(!seen.options().contains_key("old-id"));

    shared.unregister_catalog_factory("tenant")?;
    assert!(registry.unregister_catalog_factory("tenant").is_err());
    assert!(registry.discover_catalog_factory("tenant").is_err());
    assert_eq!(
        registry
            .create_catalog("temp", options(&[("type", "generic_in_memory")]))?
            .default_database(),
        DEFAULT_DATABASE
    );
    Ok(())
}

#[test]
fn environment_shares_plugins_and_routes_quoted_catalog_ddl() -> Result<()> {
    let env = TableEnvironment::new();
    let session = env.clone();
    let factory = Arc::new(TestFactory::default());
    env.register_catalog_factory(factory.clone())?;
    assert_eq!(
        session.list_catalog_factories(),
        ["generic_in_memory", "hive", "tenant"]
    );
    assert_eq!(
        TableEnvironment::new().list_catalog_factories(),
        ["generic_in_memory", "hive"]
    );
    env.create_catalog(
        "scratch",
        options(&[("type", "generic_in_memory"), ("default-database", "work")]),
    )?;
    assert_eq!(session.catalog("scratch")?.default_database(), "work");

    let ddl = "cReAtE CATALOG `my catalog` WITH ('type' = 'tenant', 'tenant-id'='a''b,=)', 'region'='west');";
    assert_eq!(
        session.execute_sql(ddl)?.rows()[0].fields,
        [FieldValue::VarChar("OK".into())]
    );
    assert!(env.execute_sql(ddl).is_err());
    env.execute_sql(
        "CREATE CATALOG IF NOT EXISTS \"my catalog\" WITH ('type'='tenant','tenant-id'='ignored')",
    )?;
    assert_eq!(factory.0.lock().unwrap().len(), 1);
    env.unregister_catalog_factory("tenant")?;
    assert!(session
        .execute_sql("CREATE CATALOG x WITH ('type'='tenant','tenant-id'='a')")
        .is_err());
    env.execute_sql("USE CATALOG `my catalog`")?;
    assert_eq!(session.current_catalog(), "my catalog");
    assert_eq!(session.current_database(), "west-a'b,=)");
    let shown = session.execute_sql("SHOW CATALOGS;")?;
    assert_eq!(shown.schema().columns[0].name, "catalog name");
    assert_eq!(
        shown
            .rows()
            .iter()
            .map(|r| r.fields[0].as_str().unwrap())
            .collect::<Vec<_>>(),
        [DEFAULT_CATALOG, "my catalog", "scratch"]
    );
    assert!(env
        .execute_sql("DROP CATALOG IF EXISTS `my catalog`")
        .is_err());
    env.execute_sql("USE CATALOG default_catalog")?;
    env.execute_sql("DROP CATALOG `my catalog`")?;
    assert!(env.execute_sql("DROP CATALOG `my catalog`").is_err());
    session.execute_sql("DROP CATALOG IF EXISTS `my catalog`")?;
    assert_eq!(env.list_catalogs(), [DEFAULT_CATALOG, "scratch"]);
    Ok(())
}

#[test]
fn malformed_catalog_sql_never_publishes_or_switches_a_catalog() -> Result<()> {
    let env = TableEnvironment::new();
    env.execute_sql("CREATE CATALOG test WITH ('type'='generic_in_memory')")?;
    for sql in [
        "CREATE CATALOG c",
        "CREATE CATALOG c WITH ()",
        "CREATE CATALOG c WITH ('default-database'='one')",
        "CREATE CATALOG c WITH ('type'='hive','type'='hive')",
        "CREATE CATALOG c WITH ('type'='hive', 'bad-key'='v')",
        "CREATE CATALOG c WITH ('type'='hive', 'default-database'='')",
        "CREATE CATALOG c WITH ('type'='hive', 'metastore-uris'='http://localhost:123')",
        "CREATE CATALOG c WITH ('type'='hive', 'metastore-uris'='thrift://localhost:0')",
        "CREATE CATALOG c WITH ('type'='hive', 'metastore-uris'='thrift://localhost:1','metadata-path'='file')",
        "CREATE CATALOG c WITH ('type'='hive', ''='v')",
        "CREATE CATALOG c WITH ('type'=hive)",
        "CREATE CATALOG c WITH ('type'='hive',)",
        "CREATE CATALOG c WITH ('type'='hive)",
        "CREATE CATALOG c WITH ('type'='hive'); SHOW CATALOGS",
        "CREATE CATALOG IF EXISTS c WITH ('type'='hive')",
        "DROP CATALOG test; SHOW CATALOGS",
        "USE CATALOG test trailing",
        "USE CATALOG missing",
        "SHOW CATALOGS extra",
    ] {
        assert!(env.execute_sql(sql).is_err(), "{sql}");
        assert_eq!(env.current_catalog(), DEFAULT_CATALOG);
        assert_eq!(env.list_catalogs(), [DEFAULT_CATALOG, "test"]);
    }
    Ok(())
}
