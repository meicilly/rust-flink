# Apache Kafka 连接器

Apache Kafka 是实时流处理架构中最核心的事件总线。Rust-Flink 内置了纯 Rust 实现的 Apache Kafka 连接器，既支持在 [Table API 与 SQL](../../dev/table/overview.md) 中通过 `CREATE TABLE ... WITH ('connector' = 'kafka', ...)` 声明式读写 Kafka 主题，也支持在 [DataStream API V2](../../dev/datastream-v2/overview.md) 中使用 `KafkaSource` 与 `KafkaSink` 构建具备两阶段提交（2PC）精确一次保障的流处理管道。

无需安装 JVM 或挂载任何外部连接器 JAR 包，即可通过 Kafka 原生二进制协议直连生产 Kafka 集群。

## 核心特性概览

- **原生二进制线协议直连**：使用 `kafka://host:port` 地址前缀即可通过 Kafka 原生二进制线协议自动发现集群 Broker 元数据、定位各分区 Leader 节点、管理消费组位点并执行生产者事务协议。
- **零依赖本地联调模式**：内置进程内共享 Broker（如 `'mem://local-bus'`）与本地回环测试协议（`tcp://`），在无外部 Kafka 环境的开发机或 CI 流水线中也能直接验证完整的 SQL 与 2PC 容错逻辑。
- **灵活的起始位点与消费组策略**：支持从最早位点（`earliest-offset`）、最新位点（`latest-offset`）或已保存的消费组位点（`group-offsets`）启动。
- **端到端两阶段提交（2PC）Exactly-Once**：与 [检查点机制](../../ops/state/checkpoints.md) 深度协同，在检查点屏障对齐时预提交事务，待检查点持久化成功后再正式提交，确保下游 `read_committed` 消费者不读脏数据、故障恢复零丢零重。
- **多数据格式插拔**：全面支持 `json`、`csv`、`avro`、`parquet`、`orc` 与 `protobuf` 六种内置格式，详见 [数据格式指南](../table/formats.md)。

> **Rust-Flink 说明 / 兼容边界**：连接真实 Apache Kafka 集群时，`'properties.bootstrap.servers'` **必须显式带有 `kafka://` 前缀**（例如 `'kafka://127.0.0.1:9092'`）。若填写不带前缀的普通字符串（如 `'127.0.0.1:9092'` 或 `'mem://demo'`），连接器会将其作为进程内命名内存 Broker 处理，不会发起外部网络连接；`tcp://` 前缀仅用于本地 JSON 行协议模拟端点，不能连接真实 Kafka Broker。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

在 SQL 会话中创建 Kafka 动态表时，连接器工厂严格校验以下选项（未在表中列出的未知参数将被拒绝报错）：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'kafka'`。 |
| `'topic'` | 是 | 无 | String | 要读取或写入的单个 Kafka 主题名称（如 `'orders_topic'`）。 |
| `'properties.bootstrap.servers'` | 是 | 无 | String | Kafka 集群引导地址。连接真实 Kafka Broker 请填写 `'kafka://host:port'`；进程内测试可填 `'mem://<名称>'`。 |
| `'format'` | 与 `'value.format'` 二选一 | 无 | String | 消息体（Value）的序列化/反序列化格式，支持 `'json'`、`'csv'`、`'avro'`、`'parquet'`、`'orc'`、`'protobuf'`。使用此键时，格式子参数直接以格式名作前缀（如 `'json.ignore-parse-errors' = 'true'`）。 |
| `'value.format'` | 与 `'format'` 二选一 | 无 | String | 消息体格式的等价写法。使用此键时，格式子参数须加上 `value.` 前缀（如 `'value.json.ignore-parse-errors' = 'true'`）。**注意：`'format'` 与 `'value.format'` 必须且只能指定其中一个**。 |
| `'properties.group.id'` | 否（`group-offsets` 模式必填） | 无 | String | Kafka 消费组（Consumer Group）标识。配置非空值后，SQL 表源每次成功完成扫描都会自动向集群提交各分区的结束位点。 |
| `'scan.startup.mode'` | 否 | 配置了 `properties.group.id` 时为 `'group-offsets'`，否则为 `'earliest-offset'` | String | 表源读取起始位点策略，可选 `'earliest-offset'`、`'latest-offset'` 或 `'group-offsets'`。 |
| `'sink.delivery-guarantee'` | 否 | 未设置（直接追加） | String | 表汇写入投递语义，可选 `'exactly-once'`、`'at-least-once'` 或 `'none'`。 |

### Consumer Group 与 Offset 提交策略

合理规划 `'properties.group.id'` 与 `'scan.startup.mode'` 决定了作业首次启动与重跑时从何处消费数据：

1. **`'group-offsets'`（生产增量消费推荐）**
   - **前提**：必须同时提供非空的 `'properties.group.id'`（未提供时建表或扫描直接报错）。
   - **行为**：首次启动、集群尚无该消费组提交记录时，自动从分区最早可用位点开始读取；当 SQL 表源成功读完本次分区快照后，自动将每个分区的结束偏移量（High Watermark）持久化到该消费组下。下次使用相同 `properties.group.id` 查询时，将精确接续上次结束的位置，仅消费新增消息。
2. **`'earliest-offset'`（全量历史回放）**
   - **行为**：忽略已有的消费组历史位点，始终从各分区的起始偏移量（真实 Kafka 分区的最早保留位点 `earliest_offset`）开始全量扫描。若同时配置了 `'properties.group.id'`，扫描完成后仍会用本次读取终点更新该消费组的位点。
3. **`'latest-offset'`（跳过历史存量）**
   - **行为**：将起始位点对齐到当前分区的日志末尾。
   - **注意**：在 SQL 有界快照查询（`SELECT`）中，扫描在启动瞬间固定各分区的当前末尾作为读取终点，因此 `'latest-offset'` 的起点与终点重合，单次有界 `SELECT` 会立即返回空结果集；该模式主要用于持续无界流读取场景跳过历史积压。

在 DataStream 持续流作业中，`KafkaSource` 将每个分区的精确消费进度（`offset`）保存在引擎自身的检查点快照（`KafkaPartitionSplit`）中，故障恢复时严格以检查点内记录的分片位点为准进行回滚重放，不依赖外部消费组提交的异步位点来保证精确一次一致性。

### 两阶段提交（2PC）与 Exactly-Once 配置

Kafka 连接器通过 Kafka 原生事务协议与运行时检查点协调器配合实现端到端精确一次输出：

| `'sink.delivery-guarantee'` 取值 | 写入路径与事务行为 | 适用场景 |
| :--- | :--- | :--- |
| `'exactly-once'` | 启用 Kafka 事务生产者与两阶段提交（2PC）。写入记录先进入未提交事务缓冲区，预提交（`prepare_commit`）后对下游 `read_committed` 消费者仍不可见；直至确认提交（`commit`）才原子公开，失败或超时自动中止（`abort`）事务。 | 金融账务、订单计费、核心指标汇总等严禁数据重复或丢失的关键链路。 |
| `'at-least-once'` | 不开启事务包装，直接向分区追加（Append）消息并在刷写阶段确认写入完成。 | 下游具备主键幂等去重能力、追求更低端到端可见延迟的事件流。 |
| `'none'` | 直接追加写入，不做跨检查点事务协调。 | 高吞吐监控埋点、调试日志输出。 |

#### DataStream 流式 2PC 完整生命周期

在分布式流作业中，将 `KafkaSource`、`KafkaSink` 接入检查点协调器后，每个检查点周期按以下四步闭环运转：

1. **对齐并锁定输入位点**：触发检查点时，源协调器原子获取枚举器尚未分配的分片队列与各 `KafkaReader` 当前已消费的精确 `offset`。
2. **第一阶段——预提交（Pre-commit）**：`SinkWriterOperator` 调用 `flush(false)` 与 `prepare_commit()`，将当前周期缓冲的消息批次暂存到 Kafka 事务中，生成携带全局 `transaction_id` 的待提交句柄（`KafkaCommittable`），并将其连同算子状态一并写入持久化检查点存储。此时外部 `read_committed` 消费者尚看不到这批消息。
3. **第二阶段——正式提交（Commit）**：当所有算子确认快照成功、检查点 `_metadata` 落盘发布后，协调器广播 `notify_checkpoint_complete`，`CommitterOperator` 按检查点序号依次提交已获准的事务，下游消费者立即可见。
4. **故障隔离、回滚与 Producer Fencing**：
   - 若检查点超时或算子报错中止，协调器触发 `notify_checkpoint_aborted`，回滚函数调用 `KafkaCommitter::abort` 丢弃未提交事务；
   - 若 TaskManager 在预提交后、正式提交前意外崩溃（如进程被 `SIGKILL`），新拉起的任务从上一个已完成检查点的输入 `offset` 恢复：已记录在已完成检查点中的待提交事务会自动幂等重放提交（已提交过的事务返回 `AlreadyCommitted`，绝不重复追加），而崩溃前未完成检查点的悬挂事务由新 Producer Epoch 栅栏隔离并中止，严格达成**零丢失、零重复**。

> **SQL 有界写入提示**：在 `flink-sql-client` 中执行 `INSERT INTO kafka_table SELECT ...` 时，`'sink.delivery-guarantee' = 'exactly-once'` 会在单次 `write_rows` 调用内将整批结果放入一个 Kafka 事务中执行预提交与提交；若提交异常，连接器自动中止该事务并向上抛出错误，防止半批脏数据残留在目标主题中。

## SQL 实战示例

### 示例 1：连接真实 Kafka 集群构建订单清洗管道

假设生产或测试环境已在 `127.0.0.1:9092` 启动了 Apache Kafka 集群，并预先创建好了 `raw_orders` 与 `high_value_orders` 两个主题。在 SQL 脚本或交互式客户端中执行以下 DDL 与 DML：

```sql
-- 1. 定义 Kafka 原始订单源表（使用原生二进制协议 kafka://）
CREATE TABLE raw_orders (
  order_id BIGINT NOT NULL,
  customer_id STRING,
  region STRING,
  amount BIGINT,
  order_time STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'raw_orders',
  'properties.bootstrap.servers' = 'kafka://127.0.0.1:9092',
  'properties.group.id' = 'flink_order_etl_cg',
  'scan.startup.mode' = 'group-offsets',
  'format' = 'json',
  'json.ignore-parse-errors' = 'true'
);

-- 2. 定义高价值订单目标 Kafka 汇表（开启 2PC 精确一次事务提交与 ISO-8601 时间戳格式）
CREATE TABLE high_value_orders (
  order_id BIGINT NOT NULL,
  customer_id STRING,
  region STRING,
  amount BIGINT,
  order_time STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'high_value_orders',
  'properties.bootstrap.servers' = 'kafka://127.0.0.1:9092',
  'sink.delivery-guarantee' = 'exactly-once',
  'value.format' = 'json',
  'value.json.encode.ignore-null-fields' = 'true'
);

-- 3. 过滤金额 >= 1000 的订单并以事务方式写入目标主题，同时推进 raw_orders 消费组位点
INSERT INTO high_value_orders
SELECT order_id, customer_id, region, amount, order_time
FROM raw_orders
WHERE amount >= 1000;
```

> **格式参数前缀对照**：观察上方两张表，`raw_orders` 使用了 `'format' = 'json'`，因此格式选项写作 `'json.ignore-parse-errors'`；`high_value_orders` 使用了 `'value.format' = 'json'`，因此格式选项必须对应加上 `value.` 前缀写作 `'value.json.encode.ignore-null-fields'`。

### 示例 2：零外部依赖本机验证消费组位点续读

无需启动外部 Kafka 服务，在 Rust-Flink 源码根目录直接使用 `flink-sql-client embedded`（编译方法见 [快速入门与本地安装](../../try-flink/local_installation.md)）即可通过 `mem://` 共享内存 Broker 验证事务写入与消费组增量续读行为：

```bash
cat > /tmp/kafka_cg_demo.sql <<'SQL'
CREATE TABLE bus_events (
  event_id INT NOT NULL,
  event_type STRING
) WITH (
  'connector' = 'kafka',
  'topic' = 'user_clicks',
  'properties.bootstrap.servers' = 'mem://demo-cluster',
  'properties.group.id' = 'analytics_group',
  'scan.startup.mode' = 'group-offsets',
  'sink.delivery-guarantee' = 'exactly-once',
  'format' = 'json'
);

-- 第一批写入 2 条事件
INSERT INTO bus_events VALUES (101, 'login'), (102, 'add_cart');

-- 第一次查询：返回 101、102 两条记录，并将消费组位点推进至 2
SELECT event_id, event_type FROM bus_events;

-- 第二批追加写入 1 条新事件
INSERT INTO bus_events VALUES (103, 'checkout');

-- 第二次查询：从上次保存的消费组位点 2 继续读取，仅返回新增的 103
SELECT event_id, event_type FROM bus_events;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/kafka_cg_demo.sql

rm -f /tmp/kafka_cg_demo.sql
```

运行后你将看到：第一次 `SELECT` 输出 `101` 和 `102` 两行，第二次 `SELECT` 仅输出新增的 `103` 一行，直观展示了 `'scan.startup.mode' = 'group-offsets'` 的增量位点记忆效果。

## DataStream API V2 编程接入

在原生 Rust 流处理程序中，你可以直接使用 `KafkaBroker`、`KafkaSource` 与 `KafkaSink` 精细控制分区读写、预提交可见性与算子级检查点恢复：

```rust
use flink_connectors::{
    CollectingReaderOutput, CommitRequest, Committer, InputStatus, KafkaBroker, KafkaRecord,
    KafkaSink, KafkaSource, KafkaTopicPartition, Sink, SinkWriter, Source, SourceReader,
    SplitEnumerator,
};

fn run_kafka_pipeline() -> Result<(), Box<dyn std::error::Error>> {
    // 连接真实集群时改为 KafkaBroker::connect("kafka://127.0.0.1:9092")
    let broker = KafkaBroker::connect("mem://native-2pc-demo");
    broker.create_topic("payments", 1)?;

    // 1. 使用 KafkaSink 写入并执行两阶段提交
    let sink = KafkaSink::new(broker.clone());
    let mut writer = sink.create_writer()?;
    let mut committer = sink.create_committer()?.expect("Kafka provides 2PC committer");

    writer.write(&KafkaRecord::new("payments", 0, br#"{"id":1,"amt":500}"#.to_vec()), None)?;
    let mut committables: Vec<_> = writer
        .prepare_commit()?
        .into_iter()
        .map(CommitRequest::new)
        .collect();

    // 预提交阶段：read_committed 消费者此时仍不可见
    let tp = KafkaTopicPartition::new("payments", 0);
    assert!(broker.read_committed(&tp, 0)?.is_empty());

    // 检查点完成后正式提交：数据原子可见，且重复提交具备幂等性
    committer.commit(&mut committables)?;
    assert_eq!(broker.read_committed(&tp, 0)?.len(), 1);

    // 2. 使用 KafkaSource 按分区读取并制作位点快照
    let source = KafkaSource::new(broker, "payments").with_boundedness(true);
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;

    let mut out = CollectingReaderOutput::new();
    while reader.poll_next(&mut out)? == InputStatus::MoreAvailable {}

    let saved_splits = reader.snapshot_state(1)?;
    assert_eq!(out.records.len(), 1);
    let _ = saved_splits;
    Ok(())
}
```

在生产分布式运行中，只需将 `KafkaSource` 封装进 `SourceOperator`、将 `KafkaSink` 的写入器与提交器分别封装进 `SinkWriterOperator` 与 `CommitterOperator`（配置 `.with_rollback(...)` 回滚回调与 `.with_transaction_id(...)` 全局事务去重），并注册至检查点协调器，即可由运行时自动托管周期性屏障对齐与故障恢复。

![Kafka 连接器原生二进制协议、消费组位点与两阶段提交（2PC）容错恢复实跑输出](../../assets/screenshots/connectors_kafka_2pc_cli.png)

## 兼容边界与使用注意事项

> **Rust-Flink 说明 / 兼容边界**：
> 1. **连接地址协议前缀**：直连真实 Apache Kafka Broker 必须使用 `kafka://host:port` 前缀。当前原生二进制客户端通过明文 TCP Socket 通信，暂未内置 SASL / SSL（TLS）加密认证参数；若 Kafka 集群启用了公网 TLS 接入，建议在同内网环境访问或通过本地 TLS 代理转发。
> 2. **动态新增分区发现**：`KafkaSource` 在创建枚举器（`create_enumerator`）时获取目标主题当时的分区列表并分配分片，运行期间不会定时后台轮询动态扩容出的新分区；若对 Kafka 主题执行了分区扩容，请触发一次 [Savepoint 优雅停机并恢复作业](../../ops/state/checkpoints.md) 以重新枚举全部分区。
> 3. **SQL 表汇的目标分区与消息键**：当前 SQL 动态表 `KafkaDynamicTableFactory` 将整行按所选 `'format'` 编码为消息体（Value）并写入目标主题的分区 `0`（不单独接受 `key.format` 或 `key.fields` 等键格式拆分选项）；如需自定义消息 Key 或指定任意目标分区号，请使用 DataStream `KafkaRecord` 接口设置 `key` 与 `topic_partition`。
> 4. **变更流支持范围**：内置格式工厂均工作于仅插入模式（`insert-only`），因此 SQL Kafka 表不支持直接写入带有 `GROUP BY` 回撤更新（`-U` / `+U` / `-D`）的结果流，暂未提供 `upsert-kafka` 连接器标识。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [数据格式指南（JSON / CSV / Avro / Parquet / ORC）](../table/formats.md)
- [Apache Pulsar 连接器](pulsar.md)
- [检查点与容错恢复](../../ops/state/checkpoints.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
