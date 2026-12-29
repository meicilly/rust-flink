# Catalog 与 HiveCatalog

Catalog 管理数据库、表和分区等元数据。使用 `TableEnvironment` 时，可以在同一会话中注册多个目录，并用 `catalog.database.table` 引用其中的表。目录名是会话中的别名。两个目录即使名称不同，也可以打开同一份元数据。

如果要在重启后重新使用表定义，可以让 `HiveCatalog` 将元数据保存在本地文件中。如果要在测试中让多个客户端访问同一份元数据，可以启动 Mock Thrift Metastore。两种方式都只管理元数据。没有配置连接器的表，其行数据仍保存在 `TableEnvironment` 会话中。

## 创建和切换目录

[`TableEnvironment::new()`](../../../crates/flink-table-api/src/environment.rs) 创建默认的 [`InMemoryCatalog`](../../../crates/flink-table-api/src/catalog/in_memory.rs)，目录名为 `default_catalog`，数据库名为 `default_database`。它还注册了两种内置目录工厂。

| `type` | 工厂 | 默认数据库 | 元数据的存储位置 |
| --- | --- | --- | --- |
| `generic_in_memory` | `GenericInMemoryCatalogFactory` | `default_database` | 当前内存目录实例 |
| `hive` | `HiveCatalogFactory` | `default` | 由 Hive 目录选项决定 |

下面的示例使用 [Table API 的目录 SQL](../../../crates/flink-table-api/src/environment/sql.rs)，在本地仓库中创建表。`file:///tmp/rust-flink-warehouse` 是示例路径，可替换为当前进程有写权限的空目录。每次调用 `env.execute_sql(...)` 或 `env.execute_sql_async(...).await` 执行一条语句。

```sql
CREATE CATALOG IF NOT EXISTS h WITH (
    'type' = 'hive',
    'warehouse' = 'file:///tmp/rust-flink-warehouse',
    'default-database' = 'reports'
);
SHOW CATALOGS;
USE CATALOG h;
CREATE TABLE events (id INT) WITH ('format'='local');
INSERT INTO events VALUES (7);
SELECT * FROM events;
```

`USE CATALOG h` 同时将当前数据库切换到 `reports`。此时 `events` 和 `h.reports.events` 指向同一张表，查询返回一行，`id` 为 7。要选择该目录下已有的其他数据库，可调用 `env.use_database(name).await?`。

> **说明**　这里的 `CREATE CATALOG ... WITH (...)` 由 `TableEnvironment` 解析。连接 Rust SQL Gateway 时，SQL 客户端的 `CREATE CATALOG name` 只建立客户端会话中的命名空间，不会调用 `HiveCatalogFactory`。

### CatalogFactory 与 CatalogRegistry

[`CatalogFactory` 和 `CatalogRegistry`](../../../crates/flink-table-api/src/catalog/factory.rs) 将目录的创建和会话中的注册分开。

1. `CatalogRegistry::new()` 创建空注册表。独立使用时，可调用 `register_builtin_catalog_factories(&registry)?` 安装内置工厂。通过 `env.catalog_registry()` 可取得当前环境已初始化的注册表。克隆的注册表共享工厂，分别创建的环境相互独立。
2. 自定义工厂实现 `Factory` 和 `CatalogFactory`，声明工厂标识符、必填项和可选项。用 `register_catalog_factory` 注册，用 `list_catalog_factories` 列出标识符，用 `discover_catalog_factory` 查找工厂。标识符区分大小写，不能重复注册。
3. `registry.create_catalog(name, options)` 根据必填的 `type` 选择工厂。注册表解析废弃键，补充默认值，检查必填项并拒绝未声明的选项。`create_catalog_with_context` 还可以通过 `CatalogFactoryContext::with_configuration` 向工厂传递会话配置。
4. 工厂的 `create_catalog` 返回 `Arc<dyn Catalog>`。可用 `env.register_catalog(catalog)?` 注册已有实例，也可直接调用 `env.create_catalog(name, options)?` 完成创建和注册。使用 `IF NOT EXISTS` 且名称已存在时，环境跳过工厂调用。

`unregister_catalog_factory` 移除工厂，不影响之前创建的目录。`DROP CATALOG` 从当前会话注销目录，同时清除该目录下的会话行、临时视图和临时表标记。注销前必须先切换到另一个目录。

## HiveCatalog 配置

下表列出 [`HiveCatalogFactory`](../../../crates/flink-table-api/src/catalog/hive/config.rs) 接受的目录选项。通过 SQL 或注册表创建目录时，另需指定 `'type'='hive'`。在 Rust 中直接调用 `HiveCatalog::new(name, config)` 时传入 `HiveCatalogConfig` 即可。

| 选项 | 默认值 | 说明 |
| --- | --- | --- |
| `default-database` | `default` | 切换到此目录时使用的数据库。名称不能为空。新建本地存储时自动创建，打开已有存储时必须已存在。 |
| `metadata-path` | 未设置 | 直接指定本地 JSON 元数据文件。注册表也接受已废弃的 `local-metadata-path`。两者同时出现时优先取 `metadata-path`。 |
| `warehouse` | 未设置 | 未指定元数据文件时，使用该目录下的 `hive-metastore.json`。 |
| `hive-conf-dir` | 未设置 | 未指定 `metadata-path` 和 `warehouse` 时，使用该目录下的 `hive-metastore.json`。 |
| `hadoop-conf-dir` | 未设置 | 保留 Hadoop 配置目录路径，不参与本地元数据文件的选择。 |
| `hive-version` | 未设置 | 保存非空的版本字符串。设置此项不会加载对应版本的 Hive 客户端。 |
| `metastore-uris` | 未设置 | 一个或多个以逗号分隔的 `thrift://host:port` 地址。配置后使用 Thrift 客户端，不能同时指定 `metadata-path`。 |
| [`property-version`](../../../crates/flink-table-common/src/factories/factory_util.rs) | 未设置 | 工厂接受的通用属性，不参与后端选择或协议协商。 |

本地存储接受普通路径和 `file:///` 开头的绝对路径，不接受 `hdfs://` 等其他文件系统 URI。若未指定 `metastore-uris`、`metadata-path`、`warehouse` 和 `hive-conf-dir`，则 `HiveCatalogConfig::default()` 对应一个独立的内存存储。此时即使使用相同的目录名，新建实例也不会恢复前一实例的内容。

## 管理数据库、表和分区

通用的 [`Catalog` trait](../../../crates/flink-table-common/src/lib.rs) 提供基本的数据库和表操作。使用 [`HiveCatalog`](../../../crates/flink-table-api/src/catalog/hive/mod.rs) 的扩展方法可以修改元数据、删除数据库和管理分区。如果需要这些方法，可以保留 `Arc<HiveCatalog>`，并将其克隆注册到 `TableEnvironment`。

| 对象 | 创建 | 查询与列举 | 修改 | 删除 |
| --- | --- | --- | --- | --- |
| 数据库（Database） | `create_database`、`create_database_with_metadata` | `get_database`、`list_databases` | `alter_database` | `drop_database`、`drop_database_with_cascade` |
| 表（Table） | `create_table` | `get_table`、`list_tables` | `alter_table` | `drop_table` |
| 分区（Partition） | `create_partition` | `get_partition`、`list_partitions`、`list_partitions_by_filter` | `alter_partition` | `drop_partition` |

这些方法均通过 `.await` 取得结果。创建时设置 `ignore_if_exists = true` 会保留已有对象。修改或删除时设置 `ignore_if_not_exists = true` 可忽略目标不存在的情况。查询单个对象时，若上级对象有效而目标不存在，返回 `Ok(None)`。

- `HiveDatabase` 包含 `properties`、`comment` 和 `location_uri`。`create_database` 使用空的默认元数据。修改数据库元数据时保留已有表。`drop_database` 拒绝删除非空数据库，`drop_database_with_cascade(name, false, true)` 会一并删除该库的表和分区元数据。
- `CatalogTable` 包含 `schema`、`options` 和 `comment`。用表选项 `partition-keys` 按顺序列出分区列，以逗号分隔。列名必须存在且不能重复。表中已有分区时，`alter_table` 不能更换分区键或调整其顺序。删除表会同时移除分区元数据。
- `CatalogPartitionSpec` 指定分区键值，`HivePartition` 保存 `properties`、`comment` 和 `location`。创建、获取、修改和删除单个分区时，必须给出全部分区键，每个值都不能为空白。传入键的顺序不限，存储时按表声明的顺序排列。

### 创建和筛选分区

下面的函数在新目录中创建按地区和日期分区的订单表。分区值以字符串保存，即使 `day` 的列类型为 `INT`，也能保留 `"02"` 中的前导零。

```rust
use flink_table_api::{
    col, Catalog, CatalogPartitionSpec, CatalogTable, Column, HiveCatalog, HivePartition,
    LogicalType, Result, Schema,
};

async fn create_orders(catalog: &HiveCatalog) -> Result<()> {
    catalog.create_database("analytics", false).await?;
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::BigInt).not_null(),
        Column::new("region", LogicalType::VarChar),
        Column::new("day", LogicalType::Int),
    ]);
    let table = CatalogTable::new(
        schema,
        [("partition-keys".into(), "region, day".into())].into(),
    );
    catalog
        .create_table("analytics", "orders", table, false)
        .await?;

    for day in ["02", "10"] {
        let spec = CatalogPartitionSpec::from([("day", day), ("region", "east")]);
        let partition = HivePartition::default();
        catalog
            .create_partition("analytics", "orders", &spec, partition, false)
            .await?;
    }

    let filters = [col("region").eq("east"), col("day").gt(2)];
    let found = catalog
        .list_partitions_by_filter("analytics", "orders", &filters)
        .await?;
    let expected = CatalogPartitionSpec::from([("region", "east"), ("day", "10")]);
    assert_eq!(found, [expected]);
    Ok(())
}
```

[`list_partitions_by_filter`](../../../crates/flink-table-api/src/catalog/hive/partition.rs) 支持两种筛选方式。传入部分分区描述，如 `&CatalogPartitionSpec::from([("region", "east")])`，会按原始字符串比较，返回上述两个分区。传入 Table API 表达式时，先按分区列类型转换值，再要求所有表达式都为真，因此示例只返回 `day = "10"` 的分区。表达式不能引用非分区列，也不能用来比较当前无法转换的 `Decimal` 分区值。筛选在目录端取得分区列表后进行。

## 本地文件与重启恢复

接着执行开头的示例。先切回默认目录，注销 `h`，再指向同一个仓库重新注册。

```sql
USE CATALOG default_catalog;
DROP CATALOG h;
CREATE CATALOG h WITH (
    'type' = 'hive',
    'warehouse' = 'file:///tmp/rust-flink-warehouse',
    'default-database' = 'reports'
);
USE CATALOG h;
SELECT * FROM events;
```

查询仍能解析 `events` 的表结构，但结果为 0 行。`DROP CATALOG` 没有删除仓库里的 `hive-metastore.json`。进程重启后同样需要重新注册目录，指定原文件和已存在的默认数据库。表定义、分区和数据库属性从文件恢复。若要恢复表中的业务数据，还需使用能够持久化数据的连接器。

[本地 Metastore](../../../crates/flink-table-api/src/catalog/hive/local.rs) 在文件不存在时创建父目录并初始化默认数据库。打开已有文件时会校验元数据，文件损坏或默认数据库不存在会报错。写入时先在同一目录创建临时文件，写入并同步后再重命名。不同句柄在同一进程内通过互斥锁串行访问已提交的快照。该锁不提供跨进程并发写入协调。

## Mock Thrift Metastore

[`MockHiveMetastoreServer::start()`](../../../crates/flink-table-api/src/catalog/hive/thrift/server.rs) 在 `127.0.0.1` 的空闲端口上启动服务，初始数据库为 `default`。下面的两个目录通过 `server.uri()` 连接同一服务。

```rust
use flink_table_api::{Catalog, HiveCatalog, HiveCatalogConfig, MockHiveMetastoreServer, Result};

async fn share_metadata() -> Result<()> {
    let server = MockHiveMetastoreServer::start()?;
    let config = HiveCatalogConfig::default().with_metastore_uris(server.uri());
    let first = HiveCatalog::new("first", config.clone())?;
    first.create_database("sales", false).await?;

    let reopened = HiveCatalog::new("reopened", config)?;
    assert!(reopened.get_database("sales").await?.is_some());
    drop(server);
    assert!(reopened.list_databases().await.is_err());
    Ok(())
}
```

服务存活期间，重新创建客户端仍能读取已写入的元数据。释放服务句柄会停止服务。服务端使用内存存储，重启服务后不会恢复旧数据。配置多个地址时，[客户端](../../../crates/flink-table-api/src/catalog/hive/thrift/client.rs)只在发送请求之前依次尝试连接。请求已发出但响应丢失时，不会向另一地址重放写操作。

### 与 Hive 的兼容边界

- [二进制协议](../../../crates/flink-table-api/src/catalog/hive/thrift/binary.rs)在 TCP 上使用 `TFramedTransport` 和严格的 `TBinaryProtocol`，每帧包含一条消息，最大为 8 MiB。客户端检查响应的方法名和序列号。
- [元数据编码](../../../crates/flink-table-api/src/catalog/hive/thrift/metadata.rs)沿用部分 Hive 结构的字段编号，使用编号 100 及以上的扩展字段携带列顺序、可空性、时间戳精度、主键、水位线列和注释等信息。写操作还使用额外的参数字段 100 传递忽略存在性冲突的标志。
- **Mock Thrift Metastore 是本项目的测试服务。** 当前只实现所需的元数据 RPC 和类型子集，未实现 Hadoop 认证、生产 Metastore 服务发现或 Hive 数据文件读写。测试没有验证与真实 Hive Metastore 的互操作性。即使使用异步的目录接口，当前文件和 TCP 操作也会阻塞调用线程。

## 相关测试

- [catalog_registry_tests.rs](../../../crates/flink-table-api/tests/catalog_registry_tests.rs) 共 3 项，覆盖工厂发现、参数校验、会话共享和目录 SQL。
- [hive_catalog_tests.rs](../../../crates/flink-table-api/tests/hive_catalog_tests.rs) 共 5 项，覆盖本地文件重开、Mock 服务共享、分区操作、会话数据清理和损坏文件。
- [hive_thrift_tests.rs](../../../crates/flink-table-api/tests/hive_thrift_tests.rs) 共 3 项，使用独立构造的二进制帧验证请求、响应及异常处理。
- [M10 端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)共 6 项，其中 `hive_catalog_thrift_mock_partitions_and_restart_recovery` 分别验证连接存活的 Mock 服务和重新打开本地仓库，并检查规划器读取的表结构。

返回 [Table API 与 SQL 概览](overview.md)。
