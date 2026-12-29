# Table API & SQL 总览

Rust-Flink 提供两种深度协同的声明式关系型编程接口来实现**批流一体**数据处理：**Table API**（嵌入在 Rust 代码中的类型安全关系代数表达式 DSL）与 **SQL**（遵循 Apache Flink 2.0.0 习惯的声明式查询语言、SQL 客户端与 SQL Gateway）。无论底层输入是有界的历史归档文件，还是持续产出的数据库变更日志（CDC）与消息流，相同的查询定义都遵循统一的关系语义。

> **Rust-Flink 说明 / 兼容边界**：原生 Table API、SQL 规划器、`flink-sql-client` 与 SQL Gateway 均由纯 Rust 实现，**全程零 JVM / JDK 依赖**。如果你拥有包含自定义 Java UDF 的存量 Apache Flink 2.0.0 Table/SQL `.jar` 作业，也可以直接通过 [Java Flink 2.0.0 JAR 兼容指南](../java-jar/overview.md) 运行。

## 选择适合你的接入入口

你可以根据业务形态在以下四种接入方式中自由选择：

| 使用场景 | 推荐入口 | 核心特点 |
| --- | --- | --- |
| **零代码交互探索、ETL 脚本编排** | [`flink-sql-client`](sql.md#二使用-flink-sql-client) | 支持开箱即用的 `embedded` 内嵌网关模式与连接远端服务的 `gateway` 模式，提供 `table` / `changelog` / `tableau` 三种视图 |
| **多语言/微服务通过 HTTP 提交查询** | [SQL Gateway REST v2](sql.md#三sql-gateway-rest-v2-接入指南) | 标准 HTTP/JSON 会话与异步操作管理，支持分页游标拉取与操作取消 |
| **Rust 后端服务参数化查询 SQL 网关** | [Rust JDBC 风格异步驱动](sql.md#4-在-rust-应用中使用-jdbc-风格驱动) | 通过 `jdbc:flink://host:port/...` 连接 SQL Gateway，支持 `?` 参数绑定与类型化游标读取 |
| **在 Rust 工程中组合关系表达式与多表写入** | 本文介绍的 **Rust Table API** | 编译期组合 `col`、`lit`、`filter`、`group_by`、`StatementSet` 与 `HiveCatalog`，与原生连接器无缝集成 |

---

## 核心概念：动态表、变更流与批流一体语义

### 1. 流与动态表（Dynamic Table）的对偶性

关系数据库中的表是某一时刻的有界快照，而流是永不停歇的事件序列。Rust-Flink 通过**动态表**将两者统一：

1. **流转动态表**：上游数据源每到达一条事件，就视为向动态表追加（Insert）、更新（Update）或删除（Delete）一行记录。
2. **动态表上的连续查询（Continuous Query）**：定义在动态表上的过滤、分组聚合或时间窗口查询不会在读完一条记录后终止，而是随上游变化增量更新另一张**结果动态表**。
3. **动态表转输出流**：结果动态表的每一次变化编码为一条带变更标记的记录（`RowData`），写出到外部消息队列、搜索引擎或主键数据库。

当输入是有界历史表（如 Parquet 归档文件或 `datagen` 固定行数数据）时，同一套逻辑在输入结束时产出确定的最终表结果，从而在语义层面实现**批流一体**。

### 2. 表结构（Schema）与逻辑数据类型

`Schema` 定义表的有序字段列表、可空性、可选的主键（`PRIMARY KEY (...) NOT ENFORCED`）以及事件时间水位线列。下表列出了 Table API 的 `LogicalType`、运行时值载体 `FieldValue` 与 SQL 类型的对应关系（所有类型的空值统一表示为 `FieldValue::Null`）：

| `LogicalType` | SQL 数据类型 | 非空 `FieldValue` 变体 | 说明 |
| --- | --- | --- | --- |
| `Boolean` | `BOOLEAN` | `Boolean(bool)` | 布尔真假值 |
| `TinyInt`、`SmallInt` | `TINYINT`、`SMALLINT` | `TinyInt(i8)`、`SmallInt(i16)` | 8 位与 16 位有符号整数（主要供编程 Schema 与连接器映射） |
| `Int` | `INT`、`INTEGER` | `Int(i32)` | 32 位有符号整数 |
| `BigInt` | `BIGINT` | `BigInt(i64)` | 64 位有符号整数（`COUNT` 聚合的默认返回类型） |
| `Float`、`Double` | `FLOAT`、`DOUBLE` | `Float(f32)`、`Double(f64)` | 单精度与双精度浮点数 |
| `VarChar` | `STRING`、`VARCHAR`、`VARCHAR(n)` | `VarChar(String)` | UTF-8 变长字符串 |
| `VarBinary` | `VARBINARY` | `VarBinary(Vec<u8>)` | 原始字节数组（供编程 Schema 与二进制格式使用） |
| `Timestamp { precision }` | `TIMESTAMP`、`TIMESTAMP(0..9)` | `Timestamp(i64)` | 时间戳（SQL 省略精度时默认为 `6`；运行时按毫秒值参与窗口与水位线计算） |
| `Decimal { precision, scale }` | `DECIMAL(p, s)` | 元数据保留精度与小数位 | 精确十进制类型声明（当前公共行载体无独立非空十进制变体，驱动侧按字符串读取） |

### 3. 四种变更行标记（RowKind）与结果物化

每条 `RowData` 都携带一个 `RowKind` 变更标记，用以表达对动态表的增删改语义：

| `RowKind` 枚举 | 编码标识 | 文本简写 | 动态表语义 |
| --- | :---: | :---: | --- |
| `RowKind::Insert` | `0` | `+I` | 插入一条新行 |
| `RowKind::UpdateBefore` | `1` | `-U` | 撤回（Retract）更新前的旧值行 |
| `RowKind::UpdateAfter` | `2` | `+U` | 写入更新后的新值行（通常紧跟在 `-U` 之后出现） |
| `RowKind::Delete` | `3` | `-D` | 删除一条已有行 |

以按门店实时求和 `SELECT shop_id, SUM(amount) FROM orders GROUP BY shop_id` 为例：
- 当门店 `7` 收到首笔金额 `3`（`+I (7, 3)`）时，聚合算子输出 `+I (7, 3)`；
- 当门店 `7` 再收到第二笔金额 `5`（`+I (7, 5)`）时，聚合算子先发出 `-U (7, 3)` 撤回旧合计，再发出 `+U (7, 8)` 给出最新合计；
- 当下游对接声明了主键的存储（如 PostgreSQL、Elasticsearch、MongoDB）或使用运行时的 `ChangelogSinkMaterializer` 按主键物化时，最终表视图自动收敛为最新的一行 `(7, 8)`。若所有已累加明细均被上游 `-D` 撤回，分组被清空并向下游发出 `-D` 删除指令。

---

## 使用 Rust Table API 开发应用

### 1. 构建查询表达式与分组聚合

`TableEnvironment::new()` 初始化本地表执行环境（自带默认内存目录 `default_catalog` 和默认库 `default_database`）。你可以使用 `col("列名")` 引用字段，用 `lit(值)` 或 `null_lit()` 构造字面量，链式组合 `filter`、`select`、`group_by` 与 `aggregate`（支持 `sum`、`count`、`min`、`max`、`avg`）：

```rust
use flink_table_api::{
    col, lit, Column,
    FieldValue::{BigInt, Int, Null},
    LogicalType, Result, RowData, Schema, TableEnvironment,
};

fn main() -> Result<()> {
    let env = TableEnvironment::new();
    let schema = Schema::new(vec![
        Column::new("shop_id", LogicalType::Int).not_null(),
        Column::new("amount", LogicalType::BigInt),
    ]);

    let orders = env.from_values(
        schema,
        vec![
            RowData::insert(vec![Int(7), BigInt(30)]),
            RowData::insert(vec![Int(9), Null]),       // 空金额将被过滤
            RowData::insert(vec![Int(7), BigInt(50)]),
            RowData::insert(vec![Int(8), BigInt(20)]),
        ],
    )?;

    let summary = orders
        .filter(col("amount").gt(lit(0_i64)))?
        .group_by([col("shop_id")])
        .aggregate([
            col("amount").count().alias("order_cnt"),
            col("amount").sum().alias("total_amount"),
        ])?;

    // 同步执行并打印带变更标记的结果表格
    let result = summary.execute();
    result.print();
    assert_eq!(result.row_count(), 2);
    Ok(())
}
```

> **提示**：你也可以使用 `flink-quickstart` 库并传入 `QuickstartTemplate::TableSql`（模板标识 `"table-sql"`）一键生成独立的 Table API 工程骨架，生成步骤与 [实战教程导览](../../learn-flink/overview.md) 相同。

### 2. 使用 StatementSet 一次校验并写入多张目标表

当同一份清洗或聚合结果需要按不同条件分发至多张下游结果表时，使用 `StatementSet` 可以统一解析目标路径、校验全部目标表结构，并一次性执行写入：

```rust
use flink_table_api::{col, CatalogTable, Result, Table, TableEnvironment, TableResult};

async fn dispatch_shop_reports(env: &TableEnvironment, summary: &Table) -> Result<TableResult> {
    let sink_def = CatalogTable::new(summary.schema().clone(), Default::default());
    env.create_table("all_shop_totals", sink_def.clone()).await?;
    env.create_table("vip_shop_totals", sink_def).await?;

    let mut stmt_set = env.create_statement_set();
    stmt_set.add_insert("all_shop_totals", summary)?;
    stmt_set.add_insert(
        "vip_shop_totals",
        &summary.filter(col("total_amount").gte(50_i64))?,
    )?;

    // 返回单行结果，按目标表首次出现顺序列出各表成功写入的 BIGINT 行数
    stmt_set.execute().await
}
```

---

## Catalog 体系与 Hive Catalog 支持概况

Catalog 负责统一管理数据库（Database）、表（Table）、视图与分区（Partition）等元数据。所有数据对象均通过 `catalog.database.table` 三级标识符唯一定位；省略前缀时，自动使用会话当前的 Catalog 与 Database。

### 1. 内置 Catalog 类型对比

`TableEnvironment` 默认在 `CatalogRegistry` 中预置了两种 Catalog 工厂：

| Catalog `'type'` | 工厂实现 | 默认数据库名 | 元数据持久化能力 | 适用场景 |
| --- | --- | --- | --- | --- |
| `generic_in_memory` | `GenericInMemoryCatalogFactory` | `default_database` | 仅驻留当前进程内存，退出后释放 | 临时开发测试、单次脚本批处理、SQL Gateway 独立会话 |
| `hive` | `HiveCatalogFactory` | `default` | 支持本地 JSON 元数据文件持久化与重启恢复（亦提供测试用 Thrift 客户端） | 跨进程重启保留库表与分区 Schema、按分区表达式裁剪查询 |

### 2. HiveCatalog 配置选项与元数据重启恢复

在 `TableEnvironment` 中执行 `CREATE CATALOG`（或调用 `env.create_catalog(name, options)?`）即可注册 `HiveCatalog`：

```sql
CREATE CATALOG IF NOT EXISTS prod_hive WITH (
  'type' = 'hive',
  'warehouse' = 'file:///var/lib/rust-flink/warehouse',
  'default-database' = 'analytics'
);

USE CATALOG prod_hive;

CREATE TABLE dwd_orders (
  order_id BIGINT NOT NULL,
  region STRING,
  dt INT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///var/lib/rust-flink/data/dwd_orders',
  'format' = 'parquet',
  'partition-keys' = 'region, dt'
);
```

`HiveCatalogFactory` 支持的全部配置项如下：

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `type` | 必填，固定为 `'hive'` | 指定使用 HiveCatalog 工厂 |
| `default-database` | `'default'` | 切换至该 Catalog 时默认进入的数据库（新建本地存储时自动初始化） |
| `metadata-path` | 未设置 | 显式指定本地 JSON 元数据文件路径（兼容旧键名 `local-metadata-path`，不可与 `metastore-uris` 同时设置） |
| `warehouse` | 未设置 | 未指定 `metadata-path` 时，自动在该目录下读写 `hive-metastore.json` |
| `hive-conf-dir` | 未设置 | 未指定前两项时，自动在该目录下读写 `hive-metastore.json` |
| `hadoop-conf-dir` | 未设置 | 记录 Hadoop 配置目录路径（不改变本地元数据文件位置） |
| `hive-version` | 未设置 | 记录非空版本标识字符串 |
| `metastore-uris` | 未设置 | 逗号分隔的 `thrift://host:port` 地址列表，启用 Thrift Metastore 客户端通信 |

除了标准 `Catalog` 的库表管理外，`HiveCatalog` 还支持完整的**分区元数据生命周期管理**（`create_partition`、`get_partition`、`alter_partition`、`drop_partition`、`list_partitions`）以及基于类型化表达式的**分区过滤**（`list_partitions_by_filter("analytics", "dwd_orders", &[col("region").eq("east"), col("dt").gt(20261201)])`，自动按列类型比较数值而不受前导零字符串干扰）。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **本地持久化与业务数据分离**：本地模式接受普通路径或 `file:///` 路径，采用临时文件刷盘加原子重命名保证单进程元数据落盘安全（不提供多进程并发写锁）；进程重启后重新注册指向同一 `warehouse` 或 `metadata-path` 的 `HiveCatalog` 即可恢复全部库、表与分区定义，表中的实际业务行需依赖 `filesystem`、`jdbc` 等持久化连接器保存。
> 2. **外部 Hive Metastore 边界**：`metastore-uris` 当前用于对接内置测试服务 `MockHiveMetastoreServer`（基于 `TFramedTransport` + `TBinaryProtocol` 的元数据子集），**尚未完成与外部生产 Apache Hive Metastore（含 Kerberos 认证及 Hive 原生表存储直读）的互操作验证**。
> 3. **SQL Gateway 会话差异**：上述 `CREATE CATALOG ... WITH ('type' = 'hive', ...)` 由 Rust `TableEnvironment` 解析执行；在连接 `flink-sql-gateway` 时，SQL 客户端的 `CREATE CATALOG <name>;` 仅在客户端侧建立逻辑命名空间映射，不会调用服务端的 `HiveCatalogFactory`。

---

## 动态表连接器（Connector）与数据格式（Format）协同

在 `CREATE TABLE ... WITH (...)` 中配置 `'connector'` 选项后，表读写会自动委托给已注册的动态表连接器工厂。工厂辅助器会在建表或打开表时严格校验必填参数与可选参数，任何拼写错误的未知键都会立即报错拦截。

### 支持的动态表连接器与格式搭配矩阵

| 连接器标识符（`'connector'`） | 角色 | 格式选项要求 | 核心能力摘要 |
| --- | --- | --- | --- |
| `'datagen'` | Source（有界） | 无需指定 `'format'` | 按 `'number-of-rows'` 与确定性 `'seed'` 生成测试数据，开箱验证查询链路 |
| `'filesystem'` | Source / Sink | 必填 `'format'`（支持 6 种格式） | 支持本地 `file://`、MinIO / Amazon S3（`s3://`、`s3a://`）与 Hadoop WebHDFS 读写 |
| `'kafka'` | Source / Sink | `'format'` 与 `'value.format'` **二选一** | 原生二进制协议直连，支持消费组位点管理与两阶段提交（2PC）`'exactly-once'` 写入 |
| `'jdbc'` | Source / Sink | 无需指定 `'format'` | 支持 PostgreSQL、MariaDB / MySQL 等关系库读写；声明主键时自动启用幂等 Upsert |
| `'postgres-cdc'` | Source（只读） | 无需指定 `'format'` | 先做单列主键分块全量快照，再无缝衔接 PostgreSQL WAL `pgoutput` 逻辑复制增量流 |
| `'mysql-cdc'` | Source（只读） | 无需指定 `'format'` | 先做存量快照，再无缝切换 MariaDB / MySQL Binlog ROW 模式增量变更流 |
| `'elasticsearch-8'` / `'elasticsearch-7'` | Sink | **内置 JSON，禁止填 `'format'`** | 支持按主键生成文档 `_id` 执行幂等 Bulk Upsert / Delete 及 Checkpoint 刷写 |
| `'mongodb'` | Source / Sink | **内置 BSON，禁止填 `'format'`** | 纯 Rust 原生 BSON + `OP_MSG` 线协议直连，支持主键映射 `_id` 的 `bulkWrite` Upsert |
| `'pulsar'` | Source / Sink | 必填 `'format'` | 原生 Binary Protocol v2 直连；作为 Source 读取时必填 `'subscription-name'` |

**内置支持的 6 种数据格式（`'format'`）**：`'json'`、`'csv'`、`'avro'`、`'parquet'`、`'orc'`、`'protobuf'`。各连接器的完整 `WITH` 参数说明与生产调优请参阅 [连接器与数据格式总览](../../connectors/overview.md) 与 [数据格式指南](../../connectors/table/formats.md)。

> **Rust-Flink 说明 / 兼容边界**：
> - **S3 / MinIO 参数注册方式**：`filesystem` 连接器的 SQL `WITH` 校验器仅接受 `'connector'`、`'path'`、`'format'`、可选 `'projection'` 及对应格式选项。切勿在 SQL `WITH` 中直接写入未知的 `'s3.endpoint'` 等键；在 Rust `TableEnvironment` 中访问 MinIO / S3 时，请通过 `FileSystemTableFactory::filesystems().register_s3(S3Config { ... })` 预注册端点与凭据（详见 [文件系统连接器](../../connectors/datastream/filesystem.md)）。
> - **CDC 数据库协议边界**：PostgreSQL CDC 已在 PostgreSQL 17（`pgoutput`）上实测通过；MySQL 协议族 CDC 支持 MariaDB 11.x 及 MySQL 经典认证与 Binlog 协议，**暂不支持 Oracle MySQL 8.x 原生 `caching_sha2_password` 认证与第二版行变更事件（v2 Rows Event）**（详见 [CDC 连接器](../../connectors/datastream/cdc.md)）。

---

## 查询规划与自动优化规则

当 SQL 语句提交给 `Planner` 时，系统先经过词法/语法分析与 Catalog 元数据绑定生成未优化的逻辑计划（`RelNode`），随后在 `Planner::plan_exec(sql)` 中自动执行两项核心关系优化规则，再下推为流式物理执行计划（`ExecNode`）：

1. **谓词下推（`PushFilterIntoTableScanRule`）**：按 `AND` 拆解过滤条件，将可提前过滤的单表直接列谓词下推至数据源扫描节点的 `pushed_filters` 中，减少进入下游计算的数据行数。
2. **列裁剪（`PruneColumnsRule`）**：从 `SELECT` 输出、过滤条件、分组键、窗口时间列和聚合入参反向追踪最小必需列集，写入扫描节点的 `projected_columns`（对于列式格式如 Parquet / ORC 可大幅降低 I/O 读取开销）。

你可以随时通过 `plan.explain()` 或在 `flink-sql-client` 中执行 `EXPLAIN SELECT ...;` 查看优化后的执行计划、等值连接键与输出变更流模式推导结果。

![使用 flink-sql-client 执行动态表写入、分组聚合查询与 EXPLAIN 计划探查](../../assets/screenshots/dev_sql_client_cli.png)

---

## 下一步

- **[SQL 参考、SQL Client 与 SQL Gateway 指南](sql.md)**：查阅完整的 DDL/DML/DQL 语法、时间窗口、四类流式 Join、内置函数、`flink-sql-client` 交互命令与 SQL Gateway REST v2 接口。
- **[连接器与数据格式总览](../../connectors/overview.md)**：查看所有外部存储连接器的参数清单与完整建表示例。
- **[数据格式指南](../../connectors/table/formats.md)**：查阅 JSON、CSV、Avro、Parquet 与 ORC 的编解码选项。
- **[PyFlink 开发指南](../python/overview.md)**：了解如何在 Table 管道中注册并执行 Python UDF / UDTF / UDAF 与 Arrow 向量化标量函数。
