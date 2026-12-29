# Apache Pulsar 连接器

Apache Pulsar 采用计算与存储分离的云原生消息架构，兼具队列高吞吐并行消费与流式按分区严格保序的双重优势。Rust-Flink 内置了纯 Rust 实现的 Apache Pulsar 连接器，提供面向 [Table API 与 SQL](../../dev/table/overview.md) 的 `'connector' = 'pulsar'` 动态表支持，以及面向 [DataStream API V2](../../dev/datastream-v2/overview.md) 的 `PulsarSource`、`PulsarSink` 与原生二进制线协议客户端。

## 核心特性概览

- **原生 Binary Protocol v2 支持**：内置纯 Rust 编写的 Pulsar 二进制线协议栈（对齐 Pulsar v3.3.2 协议帧规范，内置 Protobuf 变长帧编解码、CRC32C 载荷校验、Broker 主题分区路由发现 `LOOKUP`、`PING`/`PONG` 保活及流控许可用量 `FLOW` 管理），无需依赖 Java Pulsar Client 或 C++ 动态库。
- **四种完整订阅模式**：全面支持 `exclusive`（独占）、`failover`（主备故障切换）、`shared`（多消费者轮询共享）和 `key-shared`（按键哈希保序共享）四种订阅语义。
- **多主题订阅与确定性消息路由**：支持使用逗号或分号一次配置多个主题，写入端支持轮询分发（`round-robin`）、单分区汇总（`single`）以及按表主键 FNV-1a 稳定哈希路由（`key-hash`）。
- **本机内存与回环演练后端**：除原生二进制客户端外，还内置了 `mem://` 进程内共享 Broker 与本地回环端点，方便在离线环境中直接通过 `flink-sql-client` 演练多订阅位点与路由逻辑。

> **Rust-Flink 说明 / 兼容边界**：**Apache Pulsar 服务端 Transaction Coordinator 尚未完成大规模生产环境验证**。虽然连接器在进程内与模拟事务后端已完整实现 `exactly-once` 事务暂存、幂等提交与中止接口，但在连接真实生产 Apache Pulsar 集群时，建议优先选用 `'sink.delivery-guarantee' = 'at-least-once'` 搭配下游主键幂等去重，并在正式投产前结合实际 Pulsar 集群版本与网络环境开展专项压测。

## 订阅模式与路由策略详解

### 四种订阅模式（`subscription-type`）选型

Pulsar 通过“订阅（Subscription）”在服务端跟踪每个主题分区的消费确认进度。创建表源或配置 `PulsarSource` 时，可按业务对顺序性与横向扩展吞吐的要求选择 `'subscription-type'`：

| 订阅模式 | 配置值 | 分发与顺序语义 | 典型适用场景 |
| :--- | :--- | :--- | :--- |
| **独占模式** | `'exclusive'`（默认） | 同一订阅在每个主题分区上仅允许活跃一个消费者，严格按照消息写入分区的先后顺序逐条交付。若被崩溃消费者占用，恢复时连接器自动凭快照消费者标识执行栅栏替换。 | 单并发严格保序流水线、分区数与任务并行度一一对应的标准流处理。 |
| **主备接管模式** | `'failover'` | 同一分区可连接多个消费者，但仅排在首位的主消费者接收消息；当主消费者断开时，后续备消费者自动接管未确认消息，保持分区级严格有序。 | 高可用主备热备消费，避免单实例故障导致分区长时间停滞。 |
| **共享模式** | `'shared'` | 同一订阅下的多个并行消费者以轮询（Round-Robin）方式共同分担同一分区的消息吞吐，**不保证跨消费者的处理顺序**。 | 单分区流量极大、无顺序依赖的异步清洗、规则过滤或文本解析任务。 |
| **按键共享模式** | `'key-shared'` | 具有相同消息键（Message Key）的消息使用确定性 FNV-1a 哈希固定路由给同一个消费者处理（无 Key 消息归入默认槽位），在横向扩展单分区消费并发的同时，严格保障**同一业务主键内按序消费**。 | 同一订单 ID、设备 ID 或账户 ID 的状态演进、时序状态机与会话分析。 |

> **兼容拼写说明**：在 SQL `WITH` 子句中，`'key-shared'` 同时也兼容 `'key_shared'` 与 `'keyshared'` 两种拼写（大小写不敏感）。

### 起始消费游标（`source.start.message-id`）

- **默认行为（省略该项）**：表源自动从该 `'subscription-name'` 上次已确认（Acknowledged）的下一条消息位点接续读取；如果是全新的订阅名称，则自动从最早可用消息开始消费。
- **`'earliest'`**：忽略订阅已保存的历史确认位点，强制回退到主题分区的起始位置重新读取全部存量消息。
- **`'latest'`**：将读取起点设为当前分区的末尾。由于 SQL 表源默认采用 `StopCursor::Latest` 执行有界快照扫描，指定 `'latest'` 时本次有界 `SELECT` 会立即返回空结果；在持续流读取中则表示仅等待启动后新到达的消息。
- **`'ledger:entry:partition'` 精确消息 ID**：从指定的消息标识（包含该条消息本身）开始读取。在进程内或回环测试 Broker 上，`ledger` 固定为 `0`，将 `partition` 设为 `-1` 表示将该 `entry` 起点统一应用到所有分区（例如 `'0:1:-1'` 表示从所有分区的第 2 条消息即下标 `1` 处开始读取）。

### 写入端消息路由模式（`sink.routing-mode`）

向单个或多个 Pulsar 主题写入记录时，`'sink.routing-mode'` 决定每行数据落入哪个目标主题与分区：

1. **`'round-robin'`（默认）**：按写入行序号在 `'topics'` 列表与目标分区之间依次轮询分发，最大化利用多主题/多分区的写入带宽。
2. **`'single'`**：将所有记录固定发送至 `'topics'` 列表中第一个主题的分区 `0`，适用于小流量全局有序汇总流。
3. **`'key-hash'`**：当 SQL 表声明了 `PRIMARY KEY (...) NOT ENFORCED` 时，连接器使用所选 `'format'` 编码主键列字节，计算跨进程与重启保持一致的 FNV-1a 哈希值，将相同主键的记录稳定路由到同一目标主题与分区，同时把编码后的主键写入 Pulsar 消息的 `key` 字段（便于下游 `'key-shared'` 消费者按相同键保序消费）。若表未声明主键，则回退至首主题分区 `0`。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

以下选项严格对应 `pulsar` 动态表工厂的校验规则：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'pulsar'`。 |
| `'service-url'` | 是 | 无 | String | Pulsar 服务连接地址。支持进程内共享存储 `'mem://<名称>'` 或 `'pulsar://host:port'`（如 `'pulsar://127.0.0.1:6650'`）。 |
| `'topics'` | 是 | 无 | String | 一个或多个主题名称，多个主题之间用英文逗号 `,` 或分号 `;` 分隔（不允许为空、重复或包含空白字符），如 `'persistent://public/default/telemetry'`。 |
| `'format'` | 是 | 无 | String | 消息载荷（Payload）的编解码格式，支持 `'json'`、`'csv'`、`'avro'`、`'parquet'`、`'orc'`、`'protobuf'`，详见 [数据格式指南](../table/formats.md)。 |
| `'subscription-name'` | **作为表源读取时必填**（仅写入时可省略） | 无 | String | 消费订阅名称，用于在服务端标识并持久化各分区的消费进度。 |
| `'subscription-type'` | 否 | `'exclusive'` | String | 订阅类型，可选 `'exclusive'`、`'shared'`、`'failover'` 或 `'key-shared'`。 |
| `'source.start.message-id'` | 否 | 按订阅已确认位点续读 | String | 起始读取位点，可选 `'earliest'`、`'latest'` 或 `'ledger:entry:partition'`（如 `'0:0:-1'`）。 |
| `'sink.delivery-guarantee'` | 否 | `'at-least-once'` | String | 写入投递语义，可选 `'none'`、`'at-least-once'` 或 `'exactly-once'`。 |
| `'sink.routing-mode'` | 否 | `'round-robin'` | String | 写入路由策略，可选 `'round-robin'`、`'single'` 或 `'key-hash'`。 |

## SQL 实战示例

### 示例 1：IoT 设备遥测流主键保序接入与写入 DDL

以下 SQL 定义了一张按 `device_id` 主键哈希路由与 `'key-shared'` 订阅的设备遥测动态表，既可作为 Sink 接收上游清洗后的设备指标，也可作为 Source 按订阅位点读取：

```sql
CREATE TABLE pulsar_telemetry (
  device_id STRING NOT NULL,
  metric_name STRING,
  metric_val DOUBLE,
  report_ts STRING,
  PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
  'connector' = 'pulsar',
  'service-url' = 'pulsar://127.0.0.1:6650',
  'topics' = 'persistent://public/default/telemetry',
  'format' = 'json',
  'subscription-name' = 'flink_telemetry_sub',
  'subscription-type' = 'key-shared',
  'sink.routing-mode' = 'key-hash',
  'sink.delivery-guarantee' = 'at-least-once'
);
```

### 示例 2：本机使用 `flink-sql-client` 验证多主题路由与订阅续读

无需安装外部 Pulsar 集群，在已完成构建的仓库根目录下（构建方式见 [快速入门与本地安装](../../try-flink/local_installation.md)），直接使用 `mem://` 共享存储演练多主题轮询写入、订阅位点自动确认以及 `'earliest'` 重放：

```bash
cat > /tmp/pulsar_demo.sql <<'SQL'
-- 1. 定义跨两个主题的 Pulsar 表（默认 round-robin 路由，订阅名 ops_audit）
CREATE TABLE app_logs (
  seq_id INT NOT NULL,
  service STRING,
  level STRING
) WITH (
  'connector' = 'pulsar',
  'service-url' = 'mem://pulsar-local',
  'topics' = 'logs_part_a,logs_part_b',
  'format' = 'json',
  'subscription-name' = 'ops_audit',
  'subscription-type' = 'exclusive'
);

-- 2. 写入 4 条日志（将按 round-robin 均匀路由至 logs_part_a 与 logs_part_b）
INSERT INTO app_logs VALUES
  (1, 'gateway', 'INFO'),
  (2, 'auth', 'WARN'),
  (3, 'billing', 'ERROR'),
  (4, 'gateway', 'INFO');

-- 3. 首次使用 ops_audit 订阅扫描：读出全部 4 条日志并自动确认订阅位点
SELECT seq_id, service, level FROM app_logs;

-- 4. 追加写入第 5 条日志
INSERT INTO app_logs VALUES (5, 'shipping', 'INFO');

-- 5. 再次使用同一订阅扫描：仅返回尚未确认的新增记录 (5, 'shipping', 'INFO')
SELECT seq_id, service, level FROM app_logs;

-- 6. 创建一张显式指定 'source.start.message-id' = 'earliest' 的回放视图表
CREATE TABLE app_logs_replay (
  seq_id INT NOT NULL,
  service STRING,
  level STRING
) WITH (
  'connector' = 'pulsar',
  'service-url' = 'mem://pulsar-local',
  'topics' = 'logs_part_a,logs_part_b',
  'format' = 'json',
  'subscription-name' = 'ops_audit',
  'source.start.message-id' = 'earliest'
);

-- 7. 回放扫描：从头返回全部 5 条历史日志
SELECT COUNT(*) AS total_replayed FROM app_logs_replay;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/pulsar_demo.sql

rm -f /tmp/pulsar_demo.sql
```

## 原生 Pulsar Binary Protocol v2 编程接入

当需要在原生 Rust 应用中直连真实 Apache Pulsar Standalone 或集群 Broker（默认二进制端口 `6650`）时，可使用 `PulsarBroker::connect_binary` 或底层 `PulsarBinaryClient` 精细管理生产者发送、订阅起始位置（`PulsarInitialPosition`）与逐条/累计消息确认（`PulsarAckType::Individual` / `Cumulative`）：

```rust
use flink_connectors::{
    PulsarAckType, PulsarBinaryClient, PulsarBroker, PulsarInitialPosition, PulsarMessage,
};

fn send_and_consume_real_pulsar() -> Result<(), Box<dyn std::error::Error>> {
    let url = "pulsar://127.0.0.1:6650";
    let topic = "persistent://public/default/device_alerts";

    // 1. 通过原生 Binary Protocol v2 直连 Pulsar Broker 发送带 Key 消息
    let broker = PulsarBroker::connect_binary(url)?;
    let msg = PulsarMessage::new(topic, br#"{"device":"d-01","temp":88.5}"#.to_vec())
        .with_key(b"d-01".to_vec());
    let receipt_id = broker.append(msg)?;
    println!("已发布消息 ID: {:?}", receipt_id);

    // 2. 使用 PulsarBinaryClient 订阅并消费确认
    let mut client = PulsarBinaryClient::connect(url)?;
    client.subscribe(
        topic,
        "rust_alert_worker",
        flink_connectors::SubscriptionType::KeyShared,
        PulsarInitialPosition::Earliest,
    )?;
    if let Some(received) = client.receive()? {
        client.acknowledge(&received.message_id, PulsarAckType::Individual)?;
    }
    client.close_consumer()?;
    Ok(())
}
```

此外，`PulsarSink` 默认按每批最多 **1,000 条消息** 或 **1 MiB**（消息键与载荷字节数合计）自动分批缓冲，你也可以在 Rust 代码中通过 `PulsarSink::new(broker).with_batch_max_messages(...)` 与 `.with_batch_max_bytes(...)` 按实际网络带宽调优批处理阈值。

![Pulsar 连接器原生二进制协议收发、多主题主键路由与订阅游标恢复实跑输出](../../assets/screenshots/connectors_pulsar_cli.png)

## 兼容边界与使用注意事项

> **Rust-Flink 说明 / 兼容边界**：
> 1. **服务端 Transaction Coordinator 生产验证边界**：**Apache Pulsar 服务端 Transaction Coordinator 尚未完成大规模生产环境验证**。生产环境直连真实 Pulsar Broker 时，请使用 `'at-least-once'` 投递模式配合消费端幂等处理，切勿在未经专项压测的情况下依赖跨分区的 Pulsar 服务端分布式两阶段事务。
> 2. **SQL 动态表与原生二进制连接入口区分**：在当前版本中，SQL `PulsarDynamicTableFactory` 默认调用 `PulsarBroker::connect`（支持 `mem://<名称>` 进程内共享 Broker 以及本地回环 `pulsar://127.0.0.1:<port>` / `pulsar://localhost:<port>` 模拟测试服务）；直连远端真实 Pulsar 集群的 Binary Protocol v2（`pulsar://host:6650`）请通过 Rust 原生 `PulsarBroker::connect_binary` 或 `PulsarBinaryClient` 接入，支持单条未打包消息（Unbatched Message）的直连收发、主题重定向 Lookup 与消费确认。
> 3. **传输安全与消息批格式**：当前原生二进制客户端面向明文 TCP `pulsar://` 端点（默认超时 `15s`，最大单帧 `64 MiB`），暂未内置 `pulsar+ssl://` TLS 握手、Token/OAuth2 认证握手及 Broker 侧压缩复合批消息解包；请在受信任内网环境中连接 Pulsar 服务。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [Apache Kafka 连接器](kafka.md)
- [数据格式指南](../table/formats.md)
- [DataStream API V2 开发指南](../../dev/datastream-v2/overview.md)
- [检查点与容错恢复](../../ops/state/checkpoints.md)
