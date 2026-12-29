# Apache HBase 连接器

Apache HBase 是构建在分布式存储之上的面向列族（Column-Family）有序键值数据库，擅长海量稀疏宽表的按行键（RowKey）低延迟点查与高频幂等覆盖写入。Rust-Flink 提供内置的 `'connector' = 'hbase'` 动态表连接器与原生 Rust 编程接口，支持在 [Table API 与 SQL](../../dev/table/overview.md) 及流处理应用中完成有序全表/投影扫描、按单列 RowKey 批量幂等 Upsert 与删除，以及高并发带 LRU + TTL 缓存的异步维表关联（Lookup）。

由于连接器直接按照列族与列限定符命名规则完成表结构映射，创建 HBase 动态表时**无需也不能**指定 `'format'` 选项。

## 核心能力概览

- **直观的扁平列名到列族映射**：支持在 SQL 建表语句中直接使用 `` `family:qualifier` `` 或 `` `family.qualifier` `` 命名列族与列限定符；未携带分隔符的普通列名自动归入默认列族 `cf`，无需嵌套复杂 `ROW<...>` 结构即可在 SQL 中顺畅读写。
- **按单列 RowKey 幂等 Upsert 与删除**：表汇（`HBaseTableSink`）原生工作在 `ChangelogMode::upsert()` 模式，支持按行键批量插入（`+I`）、幂等覆盖更新（`+U`）以及按行键删除（`-D`）。
- **列裁剪扫描与同步/异步维表查找**：表源（`HBaseTableSource`）支持按行键字节字典序一致扫描与列下标投影裁剪，并完整实现 `LookupTableSource` 接口，内置单键点查与原生批量多键查询（Multi-Get）。
- **共享缓存与可选远程 TCP 查找协议**：全面支持全部 8 个 `lookup.*` 维表缓存、并发限流、超时与重试参数，并提供 `with_lookup_endpoint` / `HBaseRowDataLookupFunction::new_tcp` 换行分隔 JSON 协议客户端对接远程维表查询服务。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **集群实机联调状态说明**：**当前已完成单元测试与协议验证，尚未在真实独立 HBase 集群上做过实机联调；生产接入前请先在目标 HBase 集群环境中完成端到端连通性与权限验证。**
> 2. **内置隔离共享存储与 TCP 协议端点机制**：
>    - 在当前版本中，默认动态表工厂 `HBaseDynamicTableFactory` 在工厂实例内部按三元组 `(zookeeper.quorum, zookeeper.znode.parent, table-name)` 维护隔离的内置线程安全有序存储 `HBaseStore`（基于 `Arc<RwLock<BTreeMap<Vec<u8>, HBaseRow>>>`），不会直接向外部 ZooKeeper 或 HBase RegionServer 发起原生 Protobuf/RPC 连接。这使你无需启动笨重的外部 HBase 守护进程即可在 `flink-sql-client` 中完整验证 HBase DDL、列族映射与 Upsert 管道。
>    - 如需在 Rust 应用中将异步维表点查与批量 Multi-Get 路由至外部网关或代理服务，可通过 `HBaseTableSource::with_lookup_endpoint(address, table)` 或 `HBaseRowDataLookupFunction::new_tcp(...)` 接入内置的换行分隔 TCP JSON 查找协议（表源全表扫描与同步 `lookup` 仍读取本地 `HBaseStore`）。
> 3. **存量 Java HBase 连接器作业兼容**：若现有生产作业依赖官方 Java HBase Client 直连外部 ZooKeeper 与 HBase RegionServer 集群，可将连接器依赖随 Apache Flink 2.0.0 作业打包为 `.jar` 提交运行，由 JDK 17+ 进程外 JVM Worker 隔离执行，详见 [Java Flink 2.0.0 JAR 兼容指南](../../dev/java-jar/overview.md)。

## 表结构映射与读写规则

### 1. 单列 RowKey 主键约束

HBase 每张表严格通过单个行键（RowKey）索引整行数据，连接器按以下规则确定 RowKey 列：

- **单列主键声明**：建表 DDL 支持声明单列主键 `PRIMARY KEY (<col>) NOT ENFORCED`，该主键列可以位于表结构的任意列位置（不一定必须是第 1 列）。若声明了包含两列及以上的复合主键，连接器会直接报错 `HBase requires a single row key`。
- **缺省主键回退**：若建表语句未显式声明 `PRIMARY KEY`，连接器默认将表结构的**第 1 列（下标 `0`）**作为 RowKey 列（表至少须包含 1 列）。
- **非空约束与有序编码**：无论是写入还是维表查找，RowKey 字段值严禁为 `NULL`（遇到 `NULL` 报错 `null row key`）。内部对 RowKey 的 `FieldValue` 执行确定性序列化编码并按字节序存入有序树结构。

### 2. 列族与列限定符（Family & Qualifier）命名映射

除 RowKey 列以外的其余每一列，均对应 HBase 行（`HBaseRow`）中的一个单元格 `(family, qualifier)`。解析器按物理列名从高到低依次匹配以下三条规则：

| 列名书写形式 | SQL 建表列定义示例 | 解析后的列族（Family） | 解析后的列限定符（Qualifier） | 说明 |
| :--- | :--- | :--- | :--- | :--- |
| **`family:qualifier`** | `` `info:email` STRING `` | `info` | `email` | 按首个英文冒号 `:` 拆分；SQL 中含 `:` 的标识符须用反引号 `` ` `` 包裹。 |
| **`family.qualifier`** | `` `stat.score` BIGINT `` | `stat` | `score` | 未含 `:` 时按首个英文句点 `.` 拆分；SQL 中含 `.` 的标识符同样须用反引号包裹。 |
| **普通列名（无分隔符）** | `name STRING` | **`cf`**（默认列族） | `name` | 未携带 `:` 或 `.` 时，自动归入默认列族 `cf`。 |

读取或维表投影时，如果某行数据中尚未写入对应的 `(family, qualifier)` 单元格，该列会自动解码为 `NULL`（`FieldValue::Null`），天然契合 HBase 的稀疏列模型。

### 3. 写入变更流（Changelog）与分批刷写行为

`HBaseTableSink` 支持接收 Upsert 变更流，按 `'sink.buffer-flush.max-rows'`（默认 `'1000'` 行，设为 `'0'` 时单次整批提交）对输入批次分块加写锁原子提交：

- **插入（`+I`）与更新后镜像（`+U`）**：按编码后的 `row_key` 构造 `HBaseRow` 并写入/覆盖对应行记录。
- **删除（`-D`）**：提取 `row_key` 并将对应整行记录从存储中移除。
- **异常变更拦截**：不直接接收孤立的更新前撤回记录（`-U` / `UpdateBefore`）或列宽与表 `Schema` 不匹配的记录（遇到时返回 `invalid HBase mutation` 错误）。

## SQL DDL 配置指南

### 基础与存储写入参数

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'hbase'`。 |
| `'table-name'` | 是 | 无 | String | 目标 HBase 表名称（不允许为空或纯空白字符）。 |
| `'zookeeper.quorum'` | 是 | 无 | String | HBase 集群关联的 ZooKeeper 地址标识（如 `'localhost:2181'`，不允许为空），用于区分表存储命名空间。 |
| `'zookeeper.znode.parent'` | 否 | `'/hbase'` | String | HBase 在 ZooKeeper 中的根 ZNode 路径标识。 |
| `'sink.buffer-flush.max-rows'` | 否 | `'1000'` | Integer (`usize`) | 每次批量写入刷新的最大行数；设为 `'0'` 时不按行数拆批。 |

### 维表关联（`lookup.*`）参数

HBase 表源完整支持全部 8 个 `lookup.*` 异步维表查找与缓存配置项（时长参数支持 `'ms'`、`'s'`、`'m'` 后缀或纯毫秒数字，详细机制请参阅 [Lookup 维表关联指南](lookup.md)）：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'lookup.cache.max-rows'` | 否 | `'10000'`（启用缓存后生效） | Integer (`usize`) | 维表缓存可容纳的最大 RowKey 数量（含已缓存的未命中空键），必须大于 `0`。设置任一 `lookup.cache.*` 参数即启用缓存。 |
| `'lookup.cache.ttl'` | 否 | `'300s'`（启用缓存后生效） | Duration | 缓存条目自写入时刻起的固定有效生存时长，必须大于 `0`。 |
| `'lookup.cache.caching-missing-key'` | 否 | `'true'`（启用缓存后生效） | Boolean (`bool`) | 是否缓存 HBase 中查询不到对应行的缺失 RowKey（负缓存）。 |
| `'lookup.max-retries'` | 否 | `'3'` | Integer (`usize`) | 单次维表查询失败或超时后的额外重试次数。 |
| `'lookup.retry.delay'` | 否 | `'100ms'` | Duration | 相邻两次重试尝试之间的固定等待间隔。 |
| `'lookup.timeout'` | 否 | `'30s'` | Duration | 单次维表查询尝试的超时阈值（不含等待并发许可的排队时间），必须大于 `0`。 |
| `'lookup.async'` | 否 | `'true'` | Boolean (`bool`) | 是否启用异步维表查找模式。 |
| `'lookup.max-concurrent-requests'` | 否 | `'32'` | Integer (`usize`) | 异步维表查找允许的最大并发在途请求数，必须大于等于 `1`。 |

## SQL 实战示例

### 示例 1：本机使用 `flink-sql-client` 演练 HBase 建表、Upsert 写入与全表查询

在已完成构建的仓库根目录下（构建方式见 [快速入门与本地安装](../../try-flink/local_installation.md)），直接通过 `flink-sql-client` 创建带维表缓存选项的 `hbase_users` 表（`name` 与 `tier` 列自动映射到默认列族 `cf`），写入两行用户记录并查询读回：

```bash
cat > /tmp/hbase_demo.sql <<'SQL'
CREATE TABLE hbase_users (
  rowkey STRING,
  name STRING,
  tier STRING,
  PRIMARY KEY (rowkey) NOT ENFORCED
) WITH (
  'connector' = 'hbase',
  'table-name' = 'users',
  'zookeeper.quorum' = 'localhost:2181',
  'zookeeper.znode.parent' = '/hbase',
  'lookup.cache.max-rows' = '1000',
  'lookup.cache.ttl' = '60s'
);

INSERT INTO hbase_users VALUES
  ('u-1001', 'Alice', 'gold'),
  ('u-1002', 'Bob', 'silver');

SELECT rowkey, name, tier FROM hbase_users;
SQL

./target/release/flink-sql-client embedded -f /tmp/hbase_demo.sql
rm -f /tmp/hbase_demo.sql
```

真实终端运行输出如下：

```text
Flink SQL Client
Enter 'HELP;' for commands or 'QUIT;' to exit.
Flink SQL> OK
Flink SQL> +----------------------------------------------+
| default_catalog.default_database.hbase_users |
+----------------------------------------------+
| 2                                            |
+----------------------------------------------+
1 row in set
Flink SQL> +--------+-------+--------+
| rowkey | name  | tier   |
+--------+-------+--------+
| u-1001 | Alice | gold   |
| u-1002 | Bob   | silver |
+--------+-------+--------+
2 rows
Flink SQL> Exiting Flink SQL Client.
```

### 示例 2：多列族显式映射与 Lookup 维表关联 DDL

以下 SQL 定义了一张同时包含 `profile` 与 `risk` 两个列族的用户画像维表，并展示了按 RowKey 关联补全交易流的标准写法：

```sql
-- 1. 显式映射 profile:nickname、profile:region 与 risk.score 两个列族的 HBase 维表
CREATE TABLE dim_hbase_profile (
  user_id STRING NOT NULL,
  `profile:nickname` STRING,
  `profile:region` STRING,
  `risk.score` INT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'hbase',
  'table-name' = 'user_profile_v2',
  'zookeeper.quorum' = 'zk1.internal:2181,zk2.internal:2181,zk3.internal:2181',
  'zookeeper.znode.parent' = '/hbase',
  'sink.buffer-flush.max-rows' = '500',
  'lookup.cache.max-rows' = '50000',
  'lookup.cache.ttl' = '5m',
  'lookup.cache.caching-missing-key' = 'true',
  'lookup.max-concurrent-requests' = '64',
  'lookup.timeout' = '10s'
);

-- 2. 在处理时间 Lookup Join 中按单列主键 user_id 关联 HBase 维表列族字段
CREATE TABLE payment_events (
  pay_id BIGINT NOT NULL,
  user_id STRING NOT NULL,
  amount DOUBLE NOT NULL,
  pt AS PROCTIME()
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '20'
);

SELECT
  p.pay_id,
  p.user_id,
  p.amount,
  u.`profile:region` AS user_region,
  u.`risk.score` AS risk_score
FROM payment_events AS p
LEFT JOIN dim_hbase_profile FOR SYSTEM_TIME AS OF p.pt AS u
  ON p.user_id = u.user_id;
```

## Rust API 编程接入示例

### 示例 1：使用 `HBaseStore`、`HBaseTableSink`、`HBaseTableSource` 与 `HBaseDynamicTableFactory`

在原生 Rust 代码中，既可以通过 `HBaseDynamicTableFactory::create_lookup_table_source` 基于目录上下文构建共享表源，也可以直接操作 `HBaseStore`、`HBaseRow`、`HBaseTableSink` 与 `HBaseTableSource` 完成 Upsert、删除、列投影扫描和异步批量点查：

```rust
use flink_connectors::{
    AsyncLookupFunction, HBaseRowDataLookupFunction, HBaseStore, HBaseTableSink, HBaseTableSource,
    LookupCacheConfig, LookupContext, LookupOptions,
};
use flink_table_common::{
    Column, DynamicTableSink, FieldValue, LogicalType, RowData, RowKind, Schema,
};
use std::time::Duration;

#[tokio::main]
async fn main() -> rh_common_error::Result<()> {
    // 1. 定义包含多列族命名与非首列主键的 Schema（主键 id 位于下标 1）
    let schema = Schema::new(vec![
        Column::new("info:label", LogicalType::VarChar),
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("meta.tenant", LogicalType::Int),
    ])
    .with_primary_key(vec!["id".into()]);

    let store = HBaseStore::new();
    let sink = HBaseTableSink::new(store.clone(), schema.clone())?;

    // 2. 写入初始记录并针对 id=1 发送 +U 幂等覆盖更新
    let row1 = RowData::insert(vec![
        FieldValue::VarChar("v1".into()),
        FieldValue::Int(1),
        FieldValue::Int(100),
    ]);
    let mut row1_update = RowData::with_kind(
        RowKind::UpdateAfter,
        vec![
            FieldValue::VarChar("v2".into()),
            FieldValue::Int(1),
            FieldValue::Int(200),
        ],
    );
    sink.write_rows(&[row1, row1_update.clone()])?;

    // 3. 使用 HBaseTableSource 同步点查与全表扫描
    let source = HBaseTableSource::new(store.clone(), schema.clone())?;
    assert_eq!(
        source.lookup(&FieldValue::Int(1))?.unwrap().fields[0],
        FieldValue::VarChar("v2".into())
    );
    assert_eq!(source.scan()?.len(), 1);

    // 4. 使用 HBaseRowDataLookupFunction::new 执行带缓存与列裁剪的异步批量 Multi-Get
    let lookup = HBaseRowDataLookupFunction::new(
        store,
        schema,
        LookupContext {
            key_indices: vec![1],             // 必须指定表的 RowKey 列下标
            projected_fields: Some(vec![2, 0]), // 仅按顺序输出 meta.tenant 与 info:label
        },
        LookupOptions {
            cache: Some(LookupCacheConfig {
                max_rows: 1_000,
                ttl: Duration::from_secs(60),
                cache_missing_keys: true,
            }),
            ..Default::default()
        },
    )?;

    let batch = lookup
        .async_lookup_batch(&[vec![FieldValue::Int(1)], vec![FieldValue::Int(999)]])
        .await?;
    assert_eq!(
        batch[0],
        vec![RowData::insert(vec![
            FieldValue::Int(200),
            FieldValue::VarChar("v2".into()),
        ])]
    );
    assert!(batch[1].is_empty());

    // 5. 发送 -D 删除事件按 RowKey 移除记录
    row1_update.kind = RowKind::Delete;
    sink.write_rows(&[row1_update])?;
    assert!(source.lookup(&FieldValue::Int(1))?.is_none());
    Ok(())
}
```

### 示例 2：通过 `HBaseRowDataLookupFunction::new_tcp` 对接远程 TCP JSON 维表代理

当外部部署了将换行分隔 JSON 请求桥接至真实 HBase 集群的查询代理时，可直接使用 `HBaseRowDataLookupFunction::new_tcp`（或在 `HBaseTableSource` 上链式调用 `.with_lookup_endpoint("127.0.0.1:19090", "users")`）：

```rust
use flink_connectors::{
    AsyncLookupFunction, HBaseRowDataLookupFunction, LookupContext, LookupOptions,
};
use flink_table_common::{Column, FieldValue, LogicalType, Schema};

async fn query_remote_hbase_proxy() -> rh_common_error::Result<()> {
    let schema = Schema::new(vec![
        Column::new("rowkey", LogicalType::VarChar).not_null(),
        Column::new("info:name", LogicalType::VarChar),
        Column::new("stat.tier", LogicalType::VarChar),
    ])
    .with_primary_key(vec!["rowkey".into()]);

    // 客户端向 127.0.0.1:19090 发送单行 JSON 请求：
    // {"connector":"hbase","columns":[null,["info","name"],["stat","tier"]],
    //  "table":"users","key_indices":[0],"projected_fields":[0,1,2],"keys":[[{"VarChar":"u-1001"}]]}
    let tcp_lookup = HBaseRowDataLookupFunction::new_tcp(
        "127.0.0.1:19090",
        "users",
        schema,
        LookupContext {
            key_indices: vec![0],
            projected_fields: Some(vec![0, 1, 2]),
        },
        LookupOptions::default(),
    )?;

    let rows = tcp_lookup
        .async_lookup(&[FieldValue::VarChar("u-1001".into())])
        .await?;
    println!("远程 HBase 点查返回行数: {}", rows.len());
    Ok(())
}
```

## 实跑验证

HBase 连接器已通过 `flink-sql-client` 端到端 DDL 建表、Upsert 写入与全表查询实跑验证，以及 `flink-connectors` 单元测试与 TCP 远程批量查找协议测试验证（涵盖 `connector_tests::hbase_upsert_lookup_delete` 行键插入/覆盖更新/删除闭环，与 `lookup::tests::hbase_row_key_and_family_qualifier_projection` 列族双分隔符解析、字段投影及异常主键拦截）：

![HBase 连接器实测：SQL DDL 读写与单元测试/协议验证](../../assets/screenshots/conn_hbase_real.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [Lookup 维表关联指南](lookup.md)
- [JDBC 连接器](jdbc.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
