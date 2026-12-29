use flink_table_api::*;
use rh_common_error::ErrorCode;
use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Waker};

fn run<T>(future: impl Future<Output = Result<T>>) -> Result<T> {
    match std::pin::pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(result) => result,
        Poll::Pending => panic!("unexpected suspension in a blocking catalog"),
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let path = std::env::temp_dir().join(format!(
            "flink-hive-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn definition() -> CatalogTable {
    use LogicalType::*;
    let schema = Schema::new(vec![
        Column::new("id", BigInt).not_null(),
        Column::new("day", Int),
        Column::new("ts", Timestamp { precision: 3 }).not_null(),
        Column::new("region", VarChar),
        Column::new(
            "price",
            Decimal {
                precision: 18,
                scale: 2,
            },
        ),
        Column::new("valid", Boolean),
        Column::new("tiny", TinyInt),
        Column::new("small", SmallInt),
        Column::new("f", Float),
        Column::new("d", Double),
        Column::new("raw", VarBinary),
    ])
    .with_primary_key(vec!["id".into()])
    .with_watermark_column("ts");
    let mut table = CatalogTable::new(
        schema,
        BTreeMap::from([
            ("partition-keys".into(), "region, day".into()),
            ("format".into(), "parquet".into()),
            ("comment".into(), "table option".into()),
        ]),
    );
    table.comment = Some("订单".into());
    table
}

fn spec(region: &str, day: &str) -> CatalogPartitionSpec {
    CatalogPartitionSpec::from([("day", day), ("region", region)])
}

fn database() -> HiveDatabase {
    HiveDatabase {
        properties: BTreeMap::from([("owner".into(), "etl".into())]),
        comment: Some("analytics".into()),
        location_uri: Some("file:///data/analytics.db".into()),
    }
}

fn partition() -> HivePartition {
    HivePartition {
        properties: BTreeMap::from([("quality".into(), "checked".into())]),
        comment: Some("按天分区".into()),
        location: Some("file:///custom-partition".into()),
    }
}

const DB: &str = "analytics";
const TABLE: &str = "orders";
const REGION: &str = "西部/a=b'\"";

async fn populate(catalog: &HiveCatalog) -> Result<()> {
    assert_eq!(catalog.list_databases().await?, ["default"]);
    assert!(catalog.create_database(" ", false).await.is_err());
    assert!(catalog
        .create_table(DB, TABLE, definition(), false)
        .await
        .is_err());
    catalog
        .create_database_with_metadata(DB, database(), false)
        .await?;
    assert!(catalog.create_database(DB, false).await.is_err());
    catalog.create_database(DB, true).await?;
    assert_eq!(catalog.get_database(DB).await?, Some(database()));
    catalog.create_table(DB, TABLE, definition(), false).await?;
    assert!(catalog
        .create_table(DB, TABLE, definition(), false)
        .await
        .is_err());
    let mut ignored = definition();
    ignored.comment = None;
    catalog.create_table(DB, TABLE, ignored, true).await?;
    assert_eq!(catalog.get_table(DB, TABLE).await?, Some(definition()));
    assert!(catalog.drop_database(DB, false).await.is_err());

    let first = spec(REGION, "02");
    catalog
        .create_partition(DB, TABLE, &first, partition(), false)
        .await?;
    assert!(catalog
        .create_partition(DB, TABLE, &first, HivePartition::default(), false)
        .await
        .is_err());
    catalog
        .create_partition(DB, TABLE, &first, HivePartition::default(), true)
        .await?;
    assert_eq!(
        catalog.get_partition(DB, TABLE, &first).await?,
        Some(partition())
    );
    for id in [spec(REGION, "10"), spec("east", "03")] {
        catalog
            .create_partition(DB, TABLE, &id, HivePartition::default(), false)
            .await?;
    }
    let mut altered_db = database();
    altered_db.comment = Some("updated database".into());
    catalog.alter_database(DB, altered_db, false).await?;
    let mut altered_table = definition();
    altered_table.comment = Some("updated table".into());
    altered_table
        .schema
        .columns
        .push(Column::new("v2", LogicalType::Double));
    catalog.alter_table(DB, TABLE, altered_table, false).await?;
    let mut altered_part = partition();
    altered_part.comment = Some("updated partition".into());
    catalog
        .alter_partition(DB, TABLE, &first, altered_part, false)
        .await?;
    Ok(())
}

async fn verify_and_drop(catalog: &HiveCatalog) -> Result<()> {
    assert_eq!(catalog.list_databases().await?, [DB, "default"]);
    assert_eq!(catalog.list_tables(DB).await?, [TABLE]);
    let mut db = database();
    db.comment = Some("updated database".into());
    assert_eq!(catalog.get_database(DB).await?, Some(db));
    let mut table = definition();
    table.comment = Some("updated table".into());
    table
        .schema
        .columns
        .push(Column::new("v2", LogicalType::Double));
    assert_eq!(catalog.get_table(DB, TABLE).await?, Some(table));
    let first = spec(REGION, "02");
    let mut part = partition();
    part.comment = Some("updated partition".into());
    assert_eq!(catalog.get_partition(DB, TABLE, &first).await?, Some(part));
    assert_eq!(
        catalog.list_partitions(DB, TABLE).await?,
        [spec("east", "03"), first.clone(), spec(REGION, "10")]
    );
    let filter = CatalogPartitionSpec::from([("region", REGION)]);
    assert_eq!(
        catalog
            .list_partitions_by_filter(DB, TABLE, &filter)
            .await?,
        [first.clone(), spec(REGION, "10")]
    );
    assert_eq!(
        catalog
            .list_partitions_by_filter(DB, TABLE, &[col("region").eq(REGION), col("day").gt(2)])
            .await?,
        [spec(REGION, "10")]
    );
    assert!(catalog
        .list_partitions_by_filter(DB, TABLE, &[col("price").gt(1)])
        .await
        .is_err());
    assert!(catalog
        .list_partitions_by_filter(DB, TABLE, &CatalogPartitionSpec::from([("id", "1")]))
        .await
        .is_err());
    for invalid in [
        filter,
        spec("east", "  "),
        CatalogPartitionSpec::from([("region", "east"), ("id", "1")]),
    ] {
        assert!(catalog
            .create_partition(DB, TABLE, &invalid, partition(), false)
            .await
            .is_err());
    }
    let mut changed_keys = definition();
    changed_keys
        .options
        .insert("partition-keys".into(), "day,region".into());
    assert!(catalog
        .alter_table(DB, TABLE, changed_keys, false)
        .await
        .is_err());
    catalog.drop_partition(DB, TABLE, &first, false).await?;
    assert_eq!(catalog.get_partition(DB, TABLE, &first).await?, None);
    assert!(catalog
        .drop_partition(DB, TABLE, &first, false)
        .await
        .is_err());
    catalog.drop_partition(DB, TABLE, &first, true).await?;
    assert!(catalog
        .alter_partition(DB, TABLE, &first, partition(), false)
        .await
        .is_err());
    catalog
        .alter_partition(DB, TABLE, &first, partition(), true)
        .await?;
    assert_eq!(catalog.list_partitions(DB, TABLE).await?.len(), 2);

    catalog.drop_table(DB, TABLE, false).await?;
    assert_eq!(catalog.get_table(DB, TABLE).await?, None);
    assert!(catalog.drop_table(DB, TABLE, false).await.is_err());
    catalog.drop_table(DB, TABLE, true).await?;
    assert!(catalog
        .alter_table(DB, TABLE, definition(), false)
        .await
        .is_err());
    catalog.alter_table(DB, TABLE, definition(), true).await?;
    catalog.create_table(DB, TABLE, definition(), false).await?;
    assert!(catalog.list_partitions(DB, TABLE).await?.is_empty());
    catalog
        .create_partition(DB, TABLE, &first, partition(), false)
        .await?;
    catalog.drop_database_with_cascade(DB, false, true).await?;
    assert_eq!(catalog.get_database(DB).await?, None);
    assert!(catalog.list_tables(DB).await.is_err());
    assert!(catalog.alter_database(DB, database(), false).await.is_err());
    catalog.alter_database(DB, database(), true).await?;
    assert!(catalog.drop_database(DB, false).await.is_err());
    catalog.drop_database(DB, true).await?;
    catalog.create_database(DB, false).await?;
    assert!(catalog.list_tables(DB).await?.is_empty());
    catalog.drop_database(DB, false).await?;
    Ok(())
}

fn lifecycle(config: HiveCatalogConfig) -> Result<()> {
    run(populate(&HiveCatalog::new("first", config.clone())?))?;
    run(verify_and_drop(&HiveCatalog::new(
        "reopened",
        config.clone(),
    )?))?;
    let empty = HiveCatalog::new("empty", config)?;
    assert_eq!(run(empty.list_databases())?, ["default"]);
    Ok(())
}

#[test]
fn local_crud_survives_reopen_and_deletions() -> Result<()> {
    let dir = TempDir::new()?;
    let file = dir.0.join("nested").join("metastore.json");
    lifecycle(HiveCatalogConfig::default().with_metadata_path(&file))?;
    let json: serde_json::Value = serde_json::from_slice(&fs::read(&file)?).unwrap();
    assert!(json["databases"]["default"].is_object());
    assert_eq!(fs::read_dir(file.parent().unwrap())?.count(), 1);
    Ok(())
}

#[test]
fn thrift_crud_is_shared_across_clients_and_requires_a_live_server() -> Result<()> {
    let server = MockHiveMetastoreServer::start()?;
    let config = HiveCatalogConfig::default().with_metastore_uris(server.uri());
    lifecycle(config.clone())?;
    let client = HiveCatalog::new("other", config)?;
    let env = TableEnvironment::new();
    env.execute_sql(&format!(
        "CREATE CATALOG remote WITH ('type'='hive', 'metastore-uris'='{}')",
        server.uri()
    ))?;
    env.execute_sql("USE CATALOG remote")?;
    env.execute_sql("CREATE TABLE t (id INT) WITH ('format'='local')")?;
    assert_eq!(run(client.list_tables("default"))?, ["t"]);
    drop(server);
    assert_eq!(
        run(client.list_databases()).unwrap_err().code(),
        ErrorCode::Network
    );
    Ok(())
}

#[test]
fn sql_catalog_reopens_warehouse_but_drops_session_rows_and_views() -> Result<()> {
    let dir = TempDir::new()?;
    let path = dir.0.join("warehouse");
    let env = TableEnvironment::new();
    let ddl = format!(
        "CREATE CATALOG IF NOT EXISTS h WITH (
        'type'='hive', 'hive-conf-dir'='{}', 'warehouse'='file://{}',
        'default-database'='reports', 'hive-version'='3.1.3')",
        dir.0.display(),
        path.display()
    );
    env.execute_sql(&ddl)?;
    env.execute_sql("USE CATALOG h")?;
    assert_eq!(env.current_database(), "reports");
    env.execute_sql("CREATE TABLE events (id INT) WITH ('format'='local')")?;
    env.execute_sql("INSERT INTO events VALUES (7)")?;
    env.create_temporary_view("v", run(env.from_table("events"))?)?;
    env.execute_sql(&ddl)?;
    assert_eq!(env.execute_sql("SELECT * FROM v")?.row_count(), 1);
    env.execute_sql("USE CATALOG default_catalog")?;
    env.execute_sql("DROP CATALOG h")?;
    env.execute_sql(&ddl)?;
    env.execute_sql("USE CATALOG h")?;
    assert_eq!(env.execute_sql("SELECT * FROM events")?.row_count(), 0);
    assert!(env.execute_sql("SELECT * FROM v").is_err());
    assert!(path.join("hive-metastore.json").is_file());
    assert!(!dir.0.join("hive-metastore.json").exists());
    Ok(())
}

#[test]
fn explicit_and_implicit_local_paths_share_committed_snapshots_and_reject_corruption() -> Result<()>
{
    let dir = TempDir::new()?;
    let path = dir.0.join("hive-metastore.json");
    let config = HiveCatalogConfig::default().with_hive_conf_dir(&dir.0);
    let first = HiveCatalog::new("a", config.clone())?;
    let second = HiveCatalog::new("b", HiveCatalogConfig::default().with_metadata_path(&path))?;
    run(first.create_database("one", false))?;
    run(second.create_database("two", false))?;
    assert_eq!(run(first.list_databases())?, ["default", "one", "two"]);

    let committed = fs::read(&path)?;
    assert!(run(first.create_database("one", false)).is_err());
    assert_eq!(fs::read(&path)?, committed);
    fs::write(&path, b"{truncated")?;
    assert!(HiveCatalog::new("broken", config).is_err());
    assert!(run(first.create_database("three", false)).is_err());
    assert_eq!(fs::read(&path)?, b"{truncated");
    Ok(())
}

#[test]
fn hive_rejects_invalid_keys_and_non_partitioned_tables() -> Result<()> {
    let cat = HiveCatalog::new("mem", HiveCatalogConfig::default())?;
    run(async {
        for keys in ["missing", "day,day", "", "day, "] {
            let mut def = definition();
            def.options.insert("partition-keys".into(), keys.into());
            assert!(cat
                .create_table("default", TABLE, def, false)
                .await
                .is_err());
        }
        let mut plain = definition();
        plain.options.clear();
        cat.create_table("default", TABLE, plain, false).await?;
        assert!(cat.list_partitions("default", TABLE).await.is_err());
        assert!(cat
            .create_partition("default", TABLE, &spec("x", "1"), partition(), false)
            .await
            .is_err());
        Ok(())
    })
}
