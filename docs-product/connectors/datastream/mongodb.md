# MongoDB 连接器

MongoDB 以灵活的文档模型广泛应用于用户画像、商品目录、订单快照与设备状态存储。Rust-Flink 内置了纯 Rust 原生实现的 MongoDB 连接器（`'connector' = 'mongodb'`），直接通过 MongoDB 标准 **`OP_MSG` 线协议（操作码 `2013`）与原生 BSON 编解码** 读写集合文档，无需安装任何外部驱动库或 Java 连接器 JAR 包。

连接器内部自动完成 SQL 表列与 MongoDB BSON/JSON 文档字段之间的双向转换，因此建表时**不需要也不能**在 `WITH` 子句中指定 `'format'` 参数。

## 核心特性概览

- **纯 Rust 原生 BSON 与 `OP_MSG` 协议栈**：直接编码和解析 `OP_MSG` 二进制帧（支持 `find`、`getMore`、`killCursors`、`insert`、`update`、`delete` 等核心数据库命令，自动将游标 ID 严格编码为 BSON `Int64`），同时支持 `mem://<名称>` 进程内共享文档库用于零外部依赖的本地联调。
- **五种集合并行分区扫描策略**：支持 `single`、`sample`、`split-vector`、`sharded` 和 `pagination` 五种分区切分方式，配合服务端查询过滤（`'scan.filter'`）与字段投影（`'scan.projection'`）下推，大幅减少网络传输体积。
- **有序批量写入与自动 `_id` 幂等 Upsert**：Sink 端按记录到达顺序合并相邻同类型写操作执行有序批量提交（Ordered Write）；声明表主键时自动将主键映射为 MongoDB 文档 `_id` 执行幂等覆盖更新（Upsert）与按键删除（`DeleteOne`）。
- **指数退避自动重试**：遇到瞬时网络抖动或 I/O 异常时，按初始退避延迟自动指数倍增重试（最高上限 30 秒），针对部分成功的有序批次精准续写剩余未应用操作。

## 读写与关联模式详解

### 1. 集合分区读取与下推优化（Source）

`MongoSource` 使用 `find` 与 `getMore` 游标按 `_id` 升序执行有界一致性读取，并提供五种分区切分策略（`'scan.partition.strategy'`）：

| 分区策略值 | 切分机制 | 适用场景 |
| :--- | :--- | :--- |
| **`'single'`**（默认，同 `'default'`） | 不拆分范围，在单个分片中按游标顺序读取整个集合。 | 中小规模集合、维表全量加载或对全局 `_id` 顺序有严格要求的读取。 |
| **`'sample'`** | 按 `'scan.partition.samples'` 对集合 `_id` 采样，构造均衡的 `[min_key, max_key)` 半开主键区间分片。 | 数据分布均匀的大规模普通集合并行扫描。 |
| **`'split-vector'`**（同 `'splitvector'`） | 每隔 `'scan.partition.record-size'` 条文档计算精确的分块边界键。 | 需要按固定文档条数精细控制每个读取分片负载的场景。 |
| **`'sharded'`** | 对齐分片集群的块元数据（`config.chunks`）边界生成读取分片。 | MongoDB 分片集群（Sharded Cluster）大规模并行抽取。 |
| **`'pagination'`** | 按 `'scan.partition.record-size'` 使用 `skip` / `limit` 分页划分分片。 | 主键类型不便于直接采样划界的中小集合并发读取。 |

**服务端过滤与列投影下推**：
- **`'scan.filter'`**：传入合法的 JSON 查询过滤对象（如 `'{"tier":"gold","points":{"$gte":100}}'`），在 MongoDB 服务端直接过滤不匹配的文档。
- **`'scan.projection'`**：以逗号分隔需要读取的表列名（如 `'user_id,tier'`），服务端仅返回指定字段，减少宽文档读取带宽。

> **检查点恢复提示**：`MongoSource` 在检查点快照中记录各分区已成功输出的文档计数，恢复时重新发起排序查询并跳过已输出前缀。为保证恢复位点准确，有界扫描期间应保持目标集合的过滤范围与文档集稳定。

### 2. 维表关联（Lookup / Join）模式说明

当流处理管道需要利用 MongoDB 中的文档信息（如商户档案、用户会员等级）丰富实时事件流时：

- **SQL 与流表常规连接**：可通过 `'scan.filter'` 与 `'scan.projection'` 定义只抽取有效业务字段的 MongoDB 源表，在流式管道中与上游事件流按业务键执行关联（Regular Join），或先将热数据同步至会话表中参与多步分析。
- **高频点查场景建议**：
  > **Rust-Flink 说明 / 兼容边界**：MongoDB 连接器当前未实现 `LookupTableSource` 异步点查接口，因此 `CREATE TABLE ... WITH ('connector' = 'mongodb', ...)` **不接受** `'lookup.cache.*'` 或 `'lookup.async'` 等 `lookup.*` 参数（写入未声明的 `lookup.*` 键会被工厂校验器拒绝）。若业务需要带 LRU + TTL 本地缓存的异步维表点查（`FOR SYSTEM_TIME AS OF` Lookup Join），请使用 [JDBC 连接器](jdbc.md) 或 [HBase 连接器](../overview.md#3-hbase-进程内列族表connector--hbase)。

### 3. 批量写入与主键 `_id` 映射（Sink）

`MongoSink` 根据表定义是否包含 `PRIMARY KEY (...) NOT ENFORCED` 自动切换文档写入行为：

1. **无主键表（仅追加模式 `InsertOne`）**
   - 仅接受插入行（`+I`），所有记录作为新文档批量插入集合。
2. **单列主键表（按 `_id` 幂等 Upsert 与删除）**
   - 连接器自动将主键列的值提取并映射为 MongoDB 文档的唯一主键 `_id`：
     - 收到插入（`+I`）或更新后镜像（`+U`）时，以 `{"_id": <主键值>}` 为匹配条件执行 `upsert: true` 的替换/更新写入；
     - 收到删除记录（`-D`）时，按 `{"_id": <主键值>}` 执行 `DeleteOne`（`limit: 1`）。
3. **复合主键表（子文档 `_id` 映射）**
   - 当声明多列复合主键（如 `PRIMARY KEY (tenant_id, user_id) NOT ENFORCED`）时，连接器自动将各主键字段组装为有序嵌套子文档作为 `_id`（即 `{"_id": {"tenant_id": ..., "user_id": ...}}`），同样支持完整的幂等 Upsert 与按复合键删除。
4. **显式 `_id` 列的约束**
   - 若表列定义中本身就包含名为 `_id` 的物理列，同时又声明了表级 `PRIMARY KEY`，则 **`_id` 必须是该表唯一的主键列**（不能将 `_id` 与其他列组合成复合主键，也不能在存在 `_id` 列时把其他列设为主键）。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

以下时间间隔参数（`'sink.buffer-flush.interval'` 与 `'sink.retry-backoff'`）支持纯数字（默认毫秒）或携带 `'ms'`、`'s'`、`'m'` / `'min'`、`'h'` 单位（如 `'50ms'`、`'2s'`、`'1min'`）：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'mongodb'`。 |
| `'uri'` | 是 | 无 | String | MongoDB 连接 URI。支持真实实例 `'mongodb://[user:pass@]host[:port]'`（多主机用逗号分隔，省略端口默认 `27017`，IPv6 用方括号如 `mongodb://[::1]:27017`）或进程内共享存储 `'mem://<名称>'`。 |
| `'database'` | 是 | 无 | String | 目标数据库名称。 |
| `'collection'` | 是 | 无 | String | 目标读取或写入的集合（Collection）名称。 |
| `'scan.fetch-size'` | 否 | `'1000'` | Integer | 每次游标批次拉取的文档数量，必须大于 `0`。 |
| `'scan.partition.strategy'` | 否 | `'single'` | String | 集合并行分区策略，可选 `'single'`（或 `'default'`）、`'sample'`、`'split-vector'`、`'sharded'`、`'pagination'`。 |
| `'scan.partition.record-size'` | 否 | `'64'` | Integer | `'split-vector'` 与 `'pagination'` 策略下每个分区的目标文档数，必须大于 `0`。 |
| `'scan.partition.samples'` | 否 | `'10'` | Integer | `'sample'` 策略下用于估算分区边界的采样文档数，必须大于 `0`。 |
| `'scan.filter'` | 否 | `'{}'` | String | 下推到服务端的 JSON 查询过滤条件，例如 `'{"active":true}'`。 |
| `'scan.projection'` | 否 | 读取全部列 | String | 逗号分隔的表列名列表（所有列名必须存在于当前表结构中），按列出顺序投影解码。 |
| `'sink.buffer-flush.max-rows'` | 否 | `'1000'` | Integer | 写入缓冲区触发批量刷写的最大行数；设为 `'0'` 时关闭按行数触发。 |
| `'sink.buffer-flush.interval'` | 否 | `'0'` | Duration | 定时刷写周期（如 `'1s'` 或 `'500ms'`）；默认 `'0'` 表示关闭后台定时刷写。 |
| `'sink.max-retries'` | 否 | `'3'` | Integer | 发生网络或 I/O 错误时的额外重试次数；设为 `'0'` 表示不重试（仅执行 1 次）。 |
| `'sink.retry-backoff'` | 否 | `'50'`（50 ms） | Duration | 首次重试前的等待时长；后续每次重试间隔自动翻倍（指数退避），单次等待上限为 `30s`。 |
| `'sink.delivery-guarantee'` | 否 | `'at-least-once'` | String | 写入交付保障级别，可选 `'none'`、`'at-least-once'` 或 `'exactly-once'`。 |
| `'sink.flush-on-checkpoint'` | 否 | `'true'` | Boolean | 检查点触发时是否强制刷写缓冲数据并等待确认。当 `'sink.delivery-guarantee' = 'exactly-once'` 时必须保持为 `'true'`。 |

## SQL 实战示例

### 示例 1：连接真实 MongoDB 实例读写用户画像集合

以下 SQL 定义了一张面向真实 MongoDB 服务（`127.0.0.1:27017`）的用户画像表，按 `user_id` 映射文档 `_id` 执行批量幂等 Upsert，并定义了另一张下推 JSON 过滤条件的高等级会员只读视图表：

```sql
-- 1. 用户画像写入与全量读取表（按 user_id 自动映射 MongoDB _id 执行幂等 Upsert）
CREATE TABLE mongo_user_profiles (
  user_id STRING NOT NULL,
  tier STRING,
  points BIGINT,
  city STRING,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mongodb://127.0.0.1:27017',
  'database' = 'crm',
  'collection' = 'user_profiles',
  'sink.buffer-flush.max-rows' = '1000',
  'sink.max-retries' = '3',
  'sink.retry-backoff' = '100ms',
  'sink.delivery-guarantee' = 'at-least-once'
);

-- 2. 下推过滤条件（仅在服务端筛选 tier = 'gold' 的会员文档）
CREATE TABLE mongo_gold_members (
  user_id STRING NOT NULL,
  tier STRING,
  points BIGINT,
  city STRING
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mongodb://127.0.0.1:27017',
  'database' = 'crm',
  'collection' = 'user_profiles',
  'scan.fetch-size' = '500',
  'scan.filter' = '{"tier":"gold"}'
);
```

### 示例 2：本机使用 `flink-sql-client` 验证主键 Upsert 与过滤下推

无需预先启动外部 `mongod` 进程，在仓库根目录下使用 `flink-sql-client embedded`（构建方法见 [快速入门与本地安装](../../try-flink/local_installation.md)）配合 `'mem://crm_local'` 即可完整演练文档插入、按 `_id` 覆盖更新及服务端 `scan.filter` 下推查询：

```bash
cat > /tmp/mongo_demo.sql <<'SQL'
CREATE TABLE user_profiles (
  user_id STRING NOT NULL,
  tier STRING,
  points BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mem://crm_local',
  'database' = 'crm',
  'collection' = 'profiles',
  'sink.delivery-guarantee' = 'at-least-once'
);

-- 首次写入 3 名用户文档
INSERT INTO user_profiles VALUES
  ('u-101', 'silver', 80),
  ('u-102', 'gold', 350),
  ('u-103', 'bronze', 20);

-- 对 u-101 升级会员等级与积分（按主键 _id 幂等覆盖原文档，不会产生重复记录）
INSERT INTO user_profiles VALUES
  ('u-101', 'gold', 210);

-- 定义一张使用 scan.filter 下推筛选 gold 会员的表（共享同一 mem://crm_local 存储）
CREATE TABLE gold_profiles (
  user_id STRING NOT NULL,
  tier STRING,
  points BIGINT
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mem://crm_local',
  'database' = 'crm',
  'collection' = 'profiles',
  'scan.filter' = '{"tier":"gold"}'
);

-- 查询结果：返回升级后的 u-101 (210) 与 u-102 (350) 两名金卡会员
SELECT user_id, tier, points FROM gold_profiles;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/mongo_demo.sql

rm -f /tmp/mongo_demo.sql
```

## DataStream API V2 编程接入

在原生 Rust 程序中，可通过 `MongoConfig` 构造 `MongoSource` 与 `MongoSink`，直接操纵 JSON/BSON 文档（`serde_json::Value`）与细粒度的 `MongoWriteOperation`（`InsertOne`、`ReplaceOne`、`UpdateOne`、`DeleteOne`）：

```rust
use flink_connectors::{
    CommitRequest, Committer, MongoConfig, MongoDeliveryGuarantee, MongoSink, MongoWriteOperation,
    Sink, SinkWriter,
};
use serde_json::json;

fn write_mongo_documents() -> Result<(), Box<dyn std::error::Error>> {
    let config = MongoConfig::new("mongodb://127.0.0.1:27017", "crm", "user_profiles")
        .with_batch_size(500)
        .with_delivery_guarantee(MongoDeliveryGuarantee::AtLeastOnce);

    let sink = MongoSink::new(config)?;
    let mut writer = sink.create_writer()?;

    // 按 _id 执行幂等 ReplaceOne Upsert
    writer.write(
        &MongoWriteOperation::ReplaceOne {
            filter: json!({"_id": "u-101"}),
            replacement: json!({"_id": "u-101", "tier": "platinum", "points": 1200}),
            upsert: true,
        },
        None,
    )?;

    writer.flush(true)?;
    let mut batch: Vec<_> = writer
        .prepare_commit()?
        .into_iter()
        .map(CommitRequest::new)
        .collect();
    if let Some(mut committer) = sink.create_committer()? {
        committer.commit(&mut batch)?;
    }
    writer.close()?;
    Ok(())
}
```

![MongoDB 连接器原生 BSON 编解码、多策略分片扫描与主键幂等 Upsert 实跑输出](../../assets/screenshots/connectors_mongodb_cli.png)

## 兼容边界与使用注意事项

> **Rust-Flink 说明 / 兼容边界**：
> 1. **跨检查点两阶段事务边界**：连接真实外部 MongoDB 实例时，请将 `'sink.delivery-guarantee'` 配置为默认的 **`'at-least-once'`**（或 `'none'`）并声明业务 `PRIMARY KEY` 实现按 `_id` 幂等 Upsert。当前 `'sink.delivery-guarantee' = 'exactly-once'` 使用的分阶段跨检查点 `prepareTransaction` 命令仅在 `mem://` 进程内存储与本地事务模拟服务上支持，直连标准外部 `mongod` 时启用 `'exactly-once'` 会直接返回配置错误。
> 2. **URI 语法与安全传输**：原生 `OP_MSG` 客户端接受 `mongodb://[user:pass@]host[:port]` 格式的明文 TCP URI（单帧上限 `48 MB`，单批有序写上限 `100,000` 条，默认连接与读写超时 `10s`），暂不支持 `mongodb+srv://` DNS 种子发现、TLS/SSL 加密连接及 SCRAM 多轮挑战认证握手；生产环境请在受保护的内网访问或搭配本地安全代理。
> 3. **投影列与全表查询注意事项**：在 SQL 动态表中，若设置了仅包含部分列的 `'scan.projection'`，请确保查询或建表列定义与投影返回的列集合一致，避免因非空列被投影裁剪导致解码校验报错；常规按需取列推荐直接在 `SELECT col1, col2 FROM ...` 语句中指定列名。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [Elasticsearch 连接器](elasticsearch.md)
- [JDBC 连接器（支持异步维表 Lookup 缓存）](jdbc.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
