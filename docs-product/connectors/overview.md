# 连接器与数据格式总览

在实际生产中，流批计算管道很少孤立运行：你需要从消息队列持续接入业务事件，关联关系型数据库中的维表信息，捕获业务库的实时行级变更（CDC），并将清洗、聚合后的结果写入搜索引擎、文档数据库或对象存储数据湖。

Rust-Flink 提供了一套纯 Rust 原生实现的连接器（Connectors）与数据格式（Formats）体系，同时覆盖 [Table API 与 SQL](../dev/table/overview.md) 动态表声明式读写和 [DataStream API V2](../dev/datastream-v2/overview.md) 编程式 Source V2 / Sink V2 接口。在 `flink-sql-client` 与 SQL Gateway 会话中，所有内置连接器与格式均已开箱注册，无需手动下载或挂载任何第三方连接器 JAR 包。

> **Rust-Flink 说明 / 兼容边界**：使用纯 Rust 原生连接器和 SQL 动态表时全程无需安装 JDK。如果你直接提交存量 Java Apache Flink 2.0.0 `.jar` 作业且其中打包了第三方 Java 连接器，则需要在节点配置 JDK 17+，由进程外 JVM Worker 隔离执行，详见 [Java Flink 2.0.0 JAR 兼容指南](../dev/java-jar/overview.md)。

![Rust-Flink 连接器与数据格式生态全景图](../assets/diagrams/07-connectors-ecosystem.png)

## 连接器完整支持矩阵

下表汇总了当前内置的全部连接器、SQL `WITH ('connector' = '...')` 标识符、支持角色、底层接入协议及交付语义等级：

| 连接器名称 | SQL `'connector'` 标识 | 表源 (Source) | 表汇 (Sink) | 维表查找 (Lookup) | 接入协议与后端存储 | 格式要求 | 最高交付语义 | 专题文档 |
| :--- | :--- | :---: | :---: | :---: | :--- | :--- | :--- | :--- |
| **Apache Kafka** | `'kafka'` | 支持 | 支持 | 不支持 | 原生 Kafka 二进制线协议（`kafka://`）、内存共享（`mem://`）或本地回环 | 必填 `'format'` 或 `'value.format'` | Exactly-Once（2PC 事务） | [Kafka 连接器](datastream/kafka.md) |
| **Apache Pulsar** | `'pulsar'` | 支持 | 支持 | 不支持 | 原生 Pulsar Binary Protocol v2（`pulsar://`）、内存共享（`mem://`）或本地回环 | 必填 `'format'` | At-Least-Once / 事务暂存 | [Pulsar 连接器](datastream/pulsar.md) |
| **JDBC** | `'jdbc'` | 支持 | 支持（追加 / Upsert） | 支持（含异步缓存） | 纯 Rust PostgreSQL v3 线协议连接池及进程内共享连接池 | 内置列映射（无需 `format`） | At-Least-Once（主键幂等 Upsert） | [JDBC 连接器](datastream/jdbc.md) |
| **PostgreSQL CDC** | `'postgres-cdc'` | 支持（全量 + 增量） | 不支持 | 不支持 | PostgreSQL 原生 WAL 逻辑复制协议（`pgoutput` 插件）与内存模拟源 | 内置行变更映射（无需 `format`） | 快照与提交位点精确恢复 | [CDC 连接器](datastream/cdc.md) |
| **MariaDB / MySQL CDC** | `'mysql-cdc'` | 支持（全量 + 增量） | 不支持 | 不支持 | MariaDB 11.x / MySQL 经典协议认证与 Binlog ROW 事件流及内存模拟源 | 内置行变更映射（无需 `format`） | 快照与事务位点精确恢复 | [CDC 连接器](datastream/cdc.md) |
| **MongoDB** | `'mongodb'` | 支持（多策略分区） | 支持（批量 / Upsert） | 不支持 | 原生 BSON 编解码与 MongoDB `OP_MSG` 线协议（`mongodb://`）及 `mem://` | 内置 BSON / JSON 转换（无需 `format`） | At-Least-Once（主键幂等 Upsert） | [MongoDB 连接器](datastream/mongodb.md) |
| **Elasticsearch 8 / 7** | `'elasticsearch-8'` / `'elasticsearch-7'` | 支持（分页 / Scroll） | 支持（`_bulk` / Upsert） | 不支持 | HTTP `/_bulk` 与 `/_search` REST 接口（支持 Basic Auth）及 `mem://` | 内置 JSON 编解码（无需 `format`） | At-Least-Once（主键幂等 Upsert） | [Elasticsearch 连接器](datastream/elasticsearch.md) |
| **文件系统与对象存储** | `'filesystem'` | 支持 | 支持 | 不支持 | 本地 `file://`、内存 `mem://`、MinIO / S3 `s3://` & `s3a://`、WebHDFS `hdfs://` & `swebhdfs://`、阿里云 `oss://` | 必填 `'format'` | Exactly-Once（临时文件原子重命名） | [文件系统连接器](datastream/filesystem.md) |
| **Apache HBase** | `'hbase'` | 支持 | 支持（按行键覆盖 / 删除） | 支持（含异步缓存） | 内置隔离共享列族存储（`HBaseStore`）及可选 TCP JSON 查找协议（已完成单元测试与协议验证，尚未在真实独立 HBase 集群上实机联调） | 内置列族映射（无需 `format`） | 按行键幂等写入 | [HBase 连接器](datastream/hbase.md) |
| **Lookup 维表关联** | `lookup.*`（`'jdbc'` / `'hbase'` 共享） | — | — | 支持（异步点查 / 批量 Multi-Get） | 进程内 LRU+TTL 部分缓存、负缓存、信号量限流、固定延迟重试与可选 TCP JSON 协议 | 随宿主维表连接器 | 超时隔离与失败重试 | [Lookup 维表关联](datastream/lookup.md) |
| **DataGen 数据生成** | `'datagen'` | 支持（确定性有界 / 无界生成） | 不支持 | 不支持 | 按表结构与起始种子 `seed` 在内存中确定性生成分片数据 | 无需 `format` | 检查点分片位点可重放 | [DataGen 连接器](datastream/datagen.md) |
| **Socket 文本流** | 仅 DataStream Source V2 | 支持（无界文本流） | 不支持 | 不支持 | TCP 明文字符分隔流（`SocketTextSource`，支持多字节 Unicode 分隔符与断线重连） | UTF-8 文本记录 | 尽力读取（TCP 无位点重放） | [Socket 连接器](datastream/socket.md) |
| **Memory 会话内存表** | `'memory'` | 支持 | 支持 | 不支持 | SQL Gateway 单会话内存表（同一会话内源汇共享，跨会话隔离） | 无需 `format` | 会话内存级一致 | 见下文[内置辅助与进程内连接器](#内置辅助与进程内连接器) |

## 按场景分类导航

### 1. 消息队列与实时事件总线

适合高吞吐日志采集、订单事件解耦、流式计算上下游管道串联：

- **[Apache Kafka 连接器](datastream/kafka.md)**：支持消费组位点管理（`earliest-offset`、`latest-offset`、`group-offsets`）、多格式消息编解码，以及基于检查点协调器的两阶段提交（2PC）精确一次写入。
- **[Apache Pulsar 连接器](datastream/pulsar.md)**：支持 `exclusive`、`failover`、`shared`、`key-shared` 四种订阅模式、多主题读取以及基于主键稳定哈希（`key-hash`）或轮询（`round-robin`）的写入路由。

### 2. 关系型数据库、列族存储、维表关联与变更数据捕获（CDC）

适合业务库实时入湖、宽表维表补全、列族幂等写入与聚合指标落库服务：

- **[JDBC 连接器](datastream/jdbc.md)**：面向 PostgreSQL、MariaDB、MySQL 等关系型数据库，提供分步并行读取、按事务分批刷写、基于主键的幂等 Upsert / Delete，以及带 LRU + TTL 缓存的异步维表关联（Lookup）。
- **[Apache HBase 连接器](datastream/hbase.md)**：支持按单列非空 RowKey 与 `family:qualifier` / `family.qualifier`（缺省归入默认列族 `cf`）映射列族读写、幂等 Upsert / Delete 与异步批量维表查找（注：当前已完成单元测试与协议验证，尚未在真实独立 HBase 集群上做过实机联调）。
- **[Lookup 维表关联指南](datastream/lookup.md)**：详解共享于 JDBC、HBase 与自定义 `AsyncLookupFunction` 的全部 8 个 `lookup.*` 参数、按需启用的进程内 LRU + 写后固定 TTL 缓存、空键防穿透负缓存、并发信号量限流及批量去重机制。
- **[CDC 变更数据捕获连接器](datastream/cdc.md)**：直接捕获 PostgreSQL WAL 逻辑复制流（`pgoutput`）与 MariaDB 11.x / MySQL Binlog 行级变更流，支持存量全量快照与增量日志的无缝衔接，完整输出 `+I`、`-U`、`+U`、`-D` 变更记录。

### 3. 文档数据库与全文检索引擎

适合用户画像服务、实时大盘检索、日志可观测性归档：

- **[MongoDB 连接器](datastream/mongodb.md)**：基于原生 BSON 与 `OP_MSG` 协议，提供 5 种集合分片扫描策略、服务端查询过滤与字段投影下推，以及有序 `bulkWrite` 批量插入与按 `_id` 幂等 Upsert。
- **[Elasticsearch 连接器](datastream/elasticsearch.md)**：同时支持 Elasticsearch 8.x 与 7.x，提供按条数、字节大小与时间间隔触发的 `/_bulk` 批量缓冲写入、主键拼装文档 `_id` 幂等更新，以及针对 `408` / `429` / `5xx` 状态码的子项级退避重试。

### 4. 文件系统与云原生数据湖存储

适合批流一体归档、历史数据回放、跨云对象存储同步：

- **[文件系统连接器](datastream/filesystem.md)**：通过统一 URI 方案读写本地磁盘（`file://`）、MinIO / Amazon S3（`s3://`、`s3a://`）、Hadoop WebHDFS（`hdfs://`、`webhdfs://`、`swebhdfs://`，支持 HTTPS 与双向 mTLS）及阿里云 OSS（`oss://`），支持隐藏临时文件写入与检查点完成后原子重命名提交。

### 5. 数据生成与本地开发调试流

适合零外部依赖的 SQL 管道验证、算子基准压测与实时交互演示：

- **[DataGen 数据生成连接器](datastream/datagen.md)**：支持 SQL `'connector' = 'datagen'` 有界表扫描与 DataStream `DatagenSource` 有界/无界多并行分片生成，按 `seed.wrapping_add(index)` 为全部基础逻辑类型生成确定性可复现数据。
- **[Socket 文本流连接器](datastream/socket.md)**：面向 DataStream Source V2 的轻量 TCP 文本流源（`SocketTextSource`），支持单分片独占消费、多字节 Unicode 字符分帧、跨包 UTF-8 校验及网络断线自动重连。

### 6. 数据格式与序列化

当连接器读写原始字节流（如 `kafka`、`pulsar`、`filesystem`）时，需搭配数据格式完成字节与表列之间的转换：

- **[数据格式指南](table/formats.md)**：详解 `json`、`csv`、`avro`、`parquet`、`orc`（及 `protobuf`）六种内置格式的 SQL `WITH` 选项、数据类型映射、列投影下推与文件布局边界。

> **注意事项**：`jdbc`、`postgres-cdc`、`mysql-cdc`、`mongodb`、`elasticsearch-8`、`elasticsearch-7`、`hbase`、`datagen` 和 `memory` 均内置了专属结构映射或编解码器，建表时**不需要也不能**在 `WITH` 子句中指定 `'format'`，否则选项校验器会拒绝未知参数。

![内置 CSV、JSON、Avro 与 Parquet 数据格式 SQL 读写及编解码实跑输出](../assets/screenshots/connectors_table_formats_cli.png)

## 交付保障与 Exactly-Once 语义分级

理解连接器在不同运行模式下的交付保障，是构建零丢数、零重复生产管道的关键。关于检查点屏障对齐与状态快照的底层原理，请参阅 [有状态流处理](../concepts/stateful-stream-processing.md) 与 [检查点运维指南](../ops/state/checkpoints.md)。

### 三级投递语义对比

| 语义级别 | 配置值 | 核心机制 | 故障恢复表现 | 典型支持连接器 |
| :--- | :--- | :--- | :--- | :--- |
| **精确一次（Exactly-Once）** | `'exactly-once'` | **两阶段提交（2PC）或原子文件重命名**：检查点触发时先将批次数据写入未公开的预提交事务或 `.pending` 隐藏临时文件；待全局检查点元数据落盘确认后，再由 `Committer` 正式提交事务或重命名发布文件。 | 下游设置为 `read_committed` 或扫描正式目录时，每条输入记录的影响在输出端**恰好可见一次**，无丢失、无重复。 | `KafkaSink`（2PC 事务）、`FileSink`（`rename_atomic` 原子发布）、`MongoSink` / `PulsarSink`（内存及模拟事务端点） |
| **至少一次（At-Least-Once）** | `'at-least-once'` | **检查点刷写屏障（Flush on Checkpoint）**：每次制作检查点快照前，强制将内存缓冲区中的待写批次全部刷写至外部存储并等待服务端确认回执。 | 绝不丢失数据；若作业在外部写入成功后、检查点完成前崩溃，恢复重放时会再次写入该批数据。**搭配表级 `PRIMARY KEY` 执行幂等 Upsert 时，同样可达到最终结果无重复的等效一致性**。 | `ElasticsearchSink`（`_bulk` + 主键 `_id`）、`JdbcSink`（事务批次 + 主键 Upsert）、`MongoSink`（`bulkWrite` + `_id` Upsert）、`PulsarSink`、`KafkaSink` |
| **尽力投递（None）** | `'none'` | **纯异步/缓冲触发**：仅按缓冲区条数、字节阈值、定时器或流关闭事件刷写，检查点期间不阻塞等待外部系统刷盘。 | 吞吐开销最低，但故障恢复时仍停留在内存缓冲中的记录可能丢失。仅建议用于可容忍少量采样损耗的非关键监控日志。 | `KafkaSink`、`PulsarSink`、`MongoSink` |

### 持续流式作业与有界 SQL 会话的执行差异

在阅读各连接器配置时，请区分以下两种执行上下文：

1. **DataStream 持续流式作业**：由运行时检查点协调器周期性注入 Checkpoint Barrier，统一协调 `SourceOperator` 的分片位点快照、`SinkWriterOperator` 的 `prepare_commit` 预提交，以及 `CommitterOperator` 在检查点完成回调后的正式提交与跨检查点幂等去重。
2. **SQL 客户端与 SQL Gateway 有界执行**：通过 `flink-sql-client` 执行 `SELECT` 或 `INSERT INTO ... SELECT` 时，每个动态表源读取当前时刻的有界一致性快照（例如 Kafka 分区当时的最高水位、CDC 表当时的存量或日志末尾），动态表汇在单次 `write_rows` 调用内完成批次写入、预提交与提交闭环。关于 SQL 语句语法与会话模式，请参阅 [SQL 参考与客户端指南](../dev/table/sql.md)。

## 内置辅助与进程内连接器

除上述拥有独立专题文档的连接器外，Rust-Flink 还在 SQL Gateway 与 `flink-sql-client` 中提供了开箱即用的单会话内存临时表，并可与 [DataGen 数据生成连接器](datastream/datagen.md)、[Socket 文本流连接器](datastream/socket.md) 及内置共享存储模式的 [HBase 连接器](datastream/hbase.md) 组合用于本地快速联调：

### 1. Memory 会话内存表（`'connector' = 'memory'`）

在 SQL Gateway 与 `flink-sql-client` 的**同一个会话**内按表名在内存中暂存数据，支持同时作为 Source 与 Sink，无需其他配置参数（跨会话互不可见）：

```sql
CREATE TABLE temp_stage (
  user_id BIGINT NOT NULL,
  score INT
) WITH (
  'connector' = 'memory'
);
```

### 2. DataGen、Socket、Lookup 与 HBase 专题导航

- **[DataGen 数据生成连接器](datastream/datagen.md)**：查看 `'number-of-rows'`、`'rows-per-second'`、`'seed'`、`'scan.parallelism'` 参数详情及 11 种 SQL 逻辑类型的确定性生成公式。
- **[Socket 文本流连接器](datastream/socket.md)**：查看 `SocketTextSource` 的单分片独占分配、CRLF / 多字节分隔符解码与 `poll_next_async` 接入示例。
- **[Lookup 维表关联指南](datastream/lookup.md)**：查看全部 8 个 `'lookup.*'` 选项、进程内 `LruLookupCache` 指标监控与 `CachedAsyncLookupFunction` 装饰器用法。
- **[Apache HBase 连接器](datastream/hbase.md)**：查看单列 RowKey 约束、`family:qualifier` / `family.qualifier` 列族映射、内置共享 `HBaseStore` 以及 TCP JSON 远程维表查找协议（当前已完成单元测试与协议验证，尚未在真实独立 HBase 集群上做过实机联调）。

## 五分钟快速体验：多连接器串联 SQL 管道

无需搭建任何外部数据库或消息集群，直接在已完成编译的仓库根目录使用 `flink-sql-client embedded`（构建步骤见 [快速入门与本地安装](../try-flink/local_installation.md)），即可体验从 `datagen` 生成订单、经内存 `kafka` 主题事务流转、最终以 JSON 格式归档到本地 `filesystem` 并完成聚合查询的完整链路：

```bash
DEMO_DIR=$(mktemp -d /tmp/rust-flink-connectors.XXXXXX)

cat > "$DEMO_DIR/pipeline.sql" <<SQL
-- 1. 创建确定性数据生成源表
CREATE TABLE order_gen (
  order_id INT NOT NULL,
  paid BOOLEAN,
  amount INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '6',
  'seed' = '10'
);

-- 2. 创建进程内共享 Kafka 主题表（启用两阶段提交与消费组位点记忆）
CREATE TABLE kafka_orders (
  order_id INT NOT NULL,
  paid BOOLEAN,
  amount INT
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders_v1',
  'properties.bootstrap.servers' = 'mem://quickstart-broker',
  'properties.group.id' = 'archive_consumer',
  'scan.startup.mode' = 'group-offsets',
  'sink.delivery-guarantee' = 'exactly-once',
  'format' = 'json'
);

-- 3. 创建本地文件系统 JSON 归档表
CREATE TABLE fs_paid_orders (
  order_id INT NOT NULL,
  amount INT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file://$DEMO_DIR/paid_archive',
  'format' = 'json'
);

-- 4. 将生成的订单写入 Kafka，再从 Kafka 过滤已支付订单归档至文件系统
INSERT INTO kafka_orders SELECT order_id, paid, amount FROM order_gen;
INSERT INTO fs_paid_orders SELECT order_id, amount FROM kafka_orders WHERE paid = TRUE;

-- 5. 从落盘的文件系统表回读并汇总已支付笔数与总额
SELECT COUNT(*) AS paid_count, SUM(amount) AS paid_total FROM fs_paid_orders;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f "$DEMO_DIR/pipeline.sql"
```

执行完成后，你可以查看 `$DEMO_DIR/paid_archive` 目录下生成的 `part-*` JSON 文件，验证端到端流转结果；测试完毕后删除临时目录 `rm -rf "$DEMO_DIR"` 即可。

![使用 flink-sql-client 串联内置连接器执行动态表归档与分组聚合查询的实跑输出](../assets/screenshots/dev_sql_client_cli.png)

## 生产上线前的兼容边界速查

> **Rust-Flink 说明 / 兼容边界**：在规划生产架构与外部存储选型时，请提前核对以下关键边界：
> 1. **CDC 数据库版本与协议**：PostgreSQL CDC 基于原生 WAL 逻辑复制与 `pgoutput`（已在 PostgreSQL 17 验证）；MySQL 协议族 CDC 支持 MariaDB 11.x 与 MySQL 经典认证及 Binlog ROW 协议，**暂不支持 Oracle MySQL 8.x 原生 `caching_sha2_password` 认证与第二版行变更事件（v2 Rows Event）**，详见 [CDC 连接器](datastream/cdc.md)。
> 2. **Apache Pulsar 事务协调器**：Pulsar 原生二进制协议读写已就绪，但 **Pulsar 服务端 Transaction Coordinator 尚未完成大规模生产环境验证**，生产写入建议优先使用 `'at-least-once'` 配合幂等消费，详见 [Pulsar 连接器](datastream/pulsar.md)。
> 3. **远端对象存储凭据注册**：MinIO / S3、WebHDFS 与阿里云 OSS 的访问端点和密钥通过宿主程序的 `FileSystemRegistry` 注册，切勿将 `s3.endpoint` 等未声明参数直接写进 SQL `CREATE TABLE ... WITH (...)` 子句，详见 [文件系统连接器](datastream/filesystem.md)。
> 4. **Parquet 与 ORC 列式文件布局**：内置 `parquet` 与 `orc` 格式采用 Rust-Flink 自有的未压缩列式布局，仅限 Rust-Flink 作业之间读写，无法直接与 Java Flink、Spark 或 Hive 生成的标准 Parquet / ORC 文件互读；跨引擎数据交换请选用 `json` 或 `csv`，详见 [数据格式指南](table/formats.md)。
> 5. **Apache HBase 实机联调状态**：HBase 连接器**当前已完成单元测试与协议验证，尚未在真实独立 HBase 集群上做过实机联调；生产接入前请先在目标 HBase 集群环境中完成端到端连通性与权限验证**。默认表工厂在会话内使用按 `(zookeeper.quorum, zookeeper.znode.parent, table-name)` 隔离的内置共享 `HBaseStore` 及可选 TCP JSON 查找端点，详见 [HBase 连接器](datastream/hbase.md)。
> 6. **Lookup 维表缓存与开发调试源边界**：维表 `lookup.cache.*` 当前仅提供进程内 LRU+TTL 部分缓存（不支持 `FULL` 全量周期刷新）且对未知 `lookup.*` 参数严格报错拒绝，详见 [Lookup 维表关联指南](datastream/lookup.md)；`DataGen` 按确定性序列生成（暂不支持 `fields.<col>.kind='random'`），`SocketTextSource` 仅面向 DataStream Source V2 提供单分片接入且不保证故障恢复精确一次，详见 [DataGen 连接器](datastream/datagen.md) 与 [Socket 连接器](datastream/socket.md)。
