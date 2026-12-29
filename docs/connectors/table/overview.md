# Table API 与 SQL 动态表连接器

## 概述

在 `CREATE TABLE` 的 `WITH` 子句中，使用 `'connector'` 选择连接器。查询表时，[动态表源](../../../crates/flink-table-common/src/connector/source/dynamic_table_source.rs)通过 `scan_rows` 读取数据。向表中插入数据时，[动态表汇](../../../crates/flink-table-common/src/connector/sink/dynamic_table_sink.rs)通过 `write_rows` 写入数据并返回写入行数。读写文件或消息时，还需要指定[格式](formats/overview.md)，以便在字节和表中的列之间转换数据。

Rust-Flink 按标识符和读写方向在会话的工厂注册表中查找实现。同一张表可以同时作为源和汇，具体取决于连接器注册的角色。

| 连接器 | 表源 | 表汇 | 数据来源或存储位置 |
| --- | --- | --- | --- |
| [DataGen](#datagen) | 有界生成 | 不支持 | 按表结构和种子生成 |
| [Kafka](#kafka) | 分区快照 | 追加或事务写入 | 共享的事务型测试 broker |
| [HBase](#hbase) | 扫描 | 按行键插入、更新或删除 | 进程内列族存储 |
| [JDBC](#jdbc) | 扫描、分区读取 | 追加或按主键更新、删除 | 进程内连接池中的表 |
| [文件系统](#文件系统) | 文件或目录 | 逐行写文件 | 默认支持本地和内存文件系统 |
| [内存表](#内存表) | 读取会话中的行 | 追加变更行 | SQL Gateway 会话内存 |
| [Elasticsearch 7 / 8](#elasticsearch) | 按分片分页查询 | 批量插入、按主键更新或删除 | HTTP 索引或进程内存储 |
| [MongoDB](#mongodb) | 分区扫描集合 | 批量写入或事务提交 | 进程内存储或测试服务 |
| [Pulsar](#pulsar) | 多主题分区快照 | 路由到分区，支持事务提交 | 进程内 broker 或回环测试服务 |
| [MySQL 与 PostgreSQL CDC](#mysql-与-postgresql-cdc) | 快照或变更日志 | 不支持 | 模拟 MySQL Binlog 或 PostgreSQL WAL |

## 用法示例

### 注册内置工厂

直接使用 [`TableEnvironment::new()`](../../../crates/flink-table-api/src/environment.rs) 时，工厂注册表初始为空。[`TableEnvironment::factory_registry`](../../../crates/flink-table-api/src/environment/factories.rs) 返回共享注册表的句柄。以下代码取自 [M7 集成测试](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)，可在返回 `Result` 的函数中使用。

```rust
use flink_table_api::TableEnvironment;

let env = TableEnvironment::new();
let mut registry = env.factory_registry();
flink_formats::register_builtin_format_factories(&mut registry)?;
flink_connectors::register_builtin_connector_factories(&mut registry)?;
```

- [`register_builtin_format_factories`](../../../crates/flink-formats/src/lib.rs) 将 `parquet`、`orc`、`avro`、`protobuf`、`json` 和 `csv` 分别注册为解码格式和编码格式。
- [`register_builtin_connector_factories`](../../../crates/flink-connectors/src/lib.rs) 为 `filesystem`、`kafka`、`hbase` 和 `jdbc` 注册源和汇，为 `datagen` 注册源。
- 同一入口还为 `elasticsearch-7`、`elasticsearch-8`、`mongodb` 和 `pulsar` 注册源和汇，为 `mysql-cdc` 和 `postgres-cdc` 只注册源。完整的读写角色见[注册测试](../../../crates/flink-connectors/src/connector_tests.rs)。

[SQL Gateway](../../../crates/flink-sql-gateway/src/service.rs) 创建会话时会调用这两个入口，并为 `memory` 注册同一个 `MemoryFactory` 实例作为源工厂和汇工厂。在 SQL Gateway 中可直接使用这些连接器。

### 将生成的数据写入文件并回读

下面的语句取自 `sql_datagen_round_trips_filesystem_formats_and_kafka_json` 的 Parquet 用例。示例把测试生成的临时路径写作 `file:///tmp/m7/parquet`。请使用一个新的输出目录，并在同一个 `TableEnvironment` 中逐条调用 `execute_sql`。

```sql
CREATE TABLE generated (id INT NOT NULL, name STRING) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '4',
  'seed' = '3'
);

CREATE TABLE files_parquet (id INT NOT NULL, name STRING) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/m7/parquet',
  'format' = 'parquet'
);

INSERT INTO files_parquet SELECT id, name FROM generated WHERE id >= 4;

SELECT * FROM files_parquet;
```

`generated` 生成的 `id` 从 3 到 6。`INSERT INTO` 返回写入行数 3，查询结果如下。

| id | name |
| --- | --- |
| 4 | name-4 |
| 5 | name-5 |
| 6 | name-6 |

要将其中两行写入 Kafka 测试 broker，请继续阅读 [Kafka 表的读写示例](../datastream/kafka.md#使用-sql-读写-kafka)。

## 工厂接口与绑定

[`flink-table-common`](../../../crates/flink-table-common/src/factories/mod.rs) 定义了连接器和格式的工厂接口。工厂标识符区分大小写。源、汇、解码格式和编码格式各有独立的命名空间。同一角色下重复注册相同的标识符会报错。

| 接口或类型 | 职责 |
| --- | --- |
| [`Factory`](../../../crates/flink-table-common/src/factories/factory.rs) | `factory_identifier` 返回标识符。`required_options` 和 `optional_options` 声明必填和可选的 `ConfigOption`，`forward_options` 声明可转发的选项。 |
| [`DynamicTableFactory`](../../../crates/flink-table-common/src/factories/dynamic_table_factory.rs) | 动态表源工厂和汇工厂共用的基础接口，继承 `Factory`。 |
| [`DynamicTableFactoryContext`](../../../crates/flink-table-common/src/factories/dynamic_table_factory.rs) | 提供表标识符、`CatalogTable`、配置和临时表标志。工厂可从中取得表结构和原始选项。 |
| [`DynamicTableSourceFactory`](../../../crates/flink-table-common/src/factories/dynamic_table_factory.rs) | 通过 `create_dynamic_table_source` 创建 `DynamicTableSource`。 |
| [`DynamicTableSinkFactory`](../../../crates/flink-table-common/src/factories/dynamic_table_factory.rs) | 通过 `create_dynamic_table_sink` 创建 `DynamicTableSink`。 |
| [`FormatFactory`、`DecodingFormatFactory` 和 `EncodingFormatFactory`](../../../crates/flink-table-common/src/factories/format_factory.rs) | `FormatFactory` 是格式工厂的基础接口。两个子接口分别创建解码格式和编码格式，再由格式按表结构创建运行时解码器和编码器。 |
| [`FactoryRegistry`](../../../crates/flink-table-common/src/factories/factory_registry.rs) | 按角色注册、列举和查找工厂。注册表的副本共享注册结果。 |
| [`FactoryUtil`](../../../crates/flink-table-common/src/factories/factory_util.rs) | 解析建表语句，按 `connector` 发现工厂，校验选项，并在读写时创建表源或表汇。 |
| [`TableFactoryHelper`](../../../crates/flink-table-common/src/factories/factory_util.rs) | 处理声明的默认值和旧键，按前缀提取格式选项，检查缺失的必填项和不能识别的选项。 |

创建带 `connector` 的表时，`FactoryUtil::validate_table_options` 逐一校验已注册的源和汇角色，包括相应方向的格式选项。此时尚未打开源或汇。目录保留用户写入的原始选项。连接器还会在创建源、创建汇或扫描时检查具体取值，例如 Kafka 的格式选择和 DataGen 的有界行数。

格式选项的前缀取决于选择格式的键。例如，`'format' = 'json'` 对应 `'json.pretty'`，`'value.format' = 'json'` 对应 `'value.json.pretty'`。其余选项见[格式与 SQL 的集成](formats/overview.md#与-sql-的集成)。

## 使用 TableEnvironment 执行 SQL

[`TableEnvironment::execute_sql`](../../../crates/flink-table-api/src/environment/sql.rs) 每次在本地执行一条有界 SQL 语句，返回 `TableResult`。异步入口为 `execute_sql_async`。语句末尾可以带分号。

| 语句 | 支持的用法和结果 |
| --- | --- |
| `CREATE [TEMPORARY] TABLE [IF NOT EXISTS] ... WITH (...)` | [建表解析器](../../../crates/flink-table-common/src/factories/create_table_ddl.rs)支持物理列、`NOT NULL` 和表级 `PRIMARY KEY (...) NOT ENFORCED`。`WITH` 的键和值使用单引号，键不能重复。成功时返回一行 `OK`。 |
| `INSERT INTO ... VALUES ...` | 按目标列的顺序写入一行或多行字面量，返回受影响的行数。 |
| `INSERT INTO ... SELECT ...` | 先执行查询，再按列位置检查目标类型、行值和汇接受的变更类型，写入后返回行数。 |
| `SELECT ... FROM ... [WHERE ...]` | 从单张表读取快照，选择 `*` 或列名，支持 `AS` 别名。先按输入列过滤，再投影。条件支持比较、`IS [NOT] NULL`、`AND`、`OR` 和括号。 |
| `DROP [TEMPORARY] TABLE [IF EXISTS] ...` | 删除目录中的表定义并清理会话维护的本地行，成功时返回一行 `OK`。不会删除连接器写出的文件。 |

使用 Table API 时，`from_table_projected` 接受表路径和非空的列名列表。它在打开表源前检查列名，读取完整行后在本地按指定顺序投影，保留行的变更类型。若建表选项中没有 `connector`，[表环境](../../../crates/flink-table-api/src/environment.rs)直接读写会话中的本地行。

## 连接器选项

以下各表列出 `WITH` 中的选项。默认值表示省略该选项时的实际行为。“无”表示没有默认值。

### DataGen

[`DatagenTableSourceFactory`](../../../crates/flink-connectors/src/datagen/datagen_table_source_factory.rs) 只提供表源。相同的表结构和种子生成相同的行。例如，种子为 3 时，字符串列 `name` 的首个值为 `name-3`。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `datagen`。 |
| `number-of-rows` | 有界扫描时必填 | 无 | 生成的总行数。省略时可以建表，但 `scan_rows` 会报错。 |
| `rows-per-second` | 否 | `10000` | [DataGen 读取器](../../../crates/flink-connectors/src/datagen/datagen_source.rs)的每秒生成行数，必须大于 0。 |
| `seed` | 否 | `0` | 生成数据的起始值，按从 0 开始的行号递增。 |
| `scan.parallelism` | 否 | `1` | Source V2 的分片数设置，必须大于 0。 |

本地 `scan_rows` 按行号一次生成全部结果，不按 `rows-per-second` 限速，也不按 `scan.parallelism` 启动并行任务。

### Kafka

[`KafkaDynamicTableFactory`](../../../crates/flink-connectors/src/kafka/kafka_dynamic_table_factory.rs) 读写测试 broker 中的消息值。创建源或汇时，`format` 和 `value.format` 必须恰好指定一个。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `kafka`。 |
| `topic` | 是 | 无 | 单个主题名。汇写入分区 0。 |
| `properties.bootstrap.servers` | 是 | 无 | [`KafkaBroker`](../../../crates/flink-connectors/src/kafka/mod.rs) 的共享名称或 `tcp://` 测试端点。 |
| `properties.group.id` | 否 | 无 | 消费组标识。指定后，扫描成功时会保存每个分区的结束位点。 |
| `scan.startup.mode` | 否 | 有消费组时为 `group-offsets`，否则为 `earliest-offset` | 可取 `earliest-offset`、`latest-offset` 或 `group-offsets`。最后一种要求配置消费组，组位点不存在时从 0 开始。 |
| `sink.delivery-guarantee` | 否 | 未设置，直接追加 | `exactly-once` 在一次 `write_rows` 内预提交并立即提交。`at-least-once` 和 `none` 都直接追加。 |
| `format` | 二选一 | 无 | 消息值的格式，选项使用格式标识符作为前缀。 |
| `value.format` | 二选一 | 无 | 消息值的格式，选项前缀以 `value.` 开头。 |

SQL 读取的是扫描开始时的分区快照。`latest-offset` 将起点设为该快照的末尾，因此本次扫描返回空结果。关于检查点驱动的提交，参见 [DataStream Kafka 连接器](../datastream/kafka.md)。

### HBase

[`HBaseDynamicTableFactory`](../../../crates/flink-connectors/src/hbase/hbase_dynamic_table_factory.rs) 按 `zookeeper.quorum`、`zookeeper.znode.parent` 和 `table-name` 的组合共享 [`HBaseStore`](../../../crates/flink-connectors/src/hbase/mod.rs)。每个存储使用进程内的 `BTreeMap` 保存行。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `hbase`。 |
| `table-name` | 是 | 无 | 存储中的表名。 |
| `zookeeper.quorum` | 是 | 无 | 区分存储的非空标识。 |
| `zookeeper.znode.parent` | 否 | `/hbase` | 区分存储的父节点路径。 |
| `sink.buffer-flush.max-rows` | 否 | `1000` | 每批写入的最大行数。[设为 0](../../../crates/flink-connectors/src/common.rs) 时不按行数拆批。 |

使用单列主键作为行键。未声明主键时使用第一列，行键不能为 `NULL`，不支持复合行键。[表汇](../../../crates/flink-connectors/src/hbase/hbase_table_sink.rs)按行键插入、覆盖或删除整行。

其他列名按 `family:qualifier` 或 `family.qualifier` 拆分，省略列族时使用 `cf`。在 SQL 中请用反引号括起包含分隔符的列名。例如，[列族映射测试](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)用 `profile:name` 写入数据，再用 `profile.name` 读取同一列族中的同一个字段。

### JDBC

[`JdbcDynamicTableFactory`](../../../crates/flink-connectors/src/jdbc/jdbc_dynamic_table_factory.rs) 在同一工厂内按 `url` 共享 [`JdbcConnectionPool`](../../../crates/flink-connectors/src/jdbc/mod.rs)。连接池按表名保存进程内的行。[表汇](../../../crates/flink-connectors/src/jdbc/jdbc_sink.rs)在没有主键时只接受插入，有主键时可按键插入、更新或删除。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `jdbc`。 |
| `url` | 是 | 无 | 连接池的非空标识。 |
| `table-name` | 是 | 无 | 连接池内的表名。 |
| `username` | 否 | 无 | 工厂接受该键，内存实现不使用用户名。 |
| `password` | 否 | 无 | 工厂接受该键，内存实现不进行密码认证。 |
| `driver` | 否 | 无 | 工厂接受该键，内存实现不加载驱动。 |
| `sink.buffer-flush.max-rows` | 否 | `1000` | 每批单独提交。设为 0 时不按行数拆批。 |
| `sink.max-retries` | 否 | `3` | 汇获取连接失败后的额外尝试次数。 |
| `pool.max-size` | 否 | `8` | 创建连接池时的最大活动连接数，必须大于 0。 |
| `scan.limit` | 否 | `usize::MAX` | [表源](../../../crates/flink-connectors/src/jdbc/jdbc_source.rs)在所选分区中最多读取的行数。 |
| `scan.partition.index` | 否 | `0` | 从 0 开始的分区索引，必须小于 `scan.partition.num`。 |
| `scan.partition.num` | 否 | `1` | 分区总数。从分区索引对应的行开始，以分区总数为步长取行。 |

### 文件系统

[`FileSystemTableFactory`](../../../crates/flink-connectors/src/file/filesystem_table_factory.rs) 在初始化时调用 [`FileSystemRegistry::new()`](../../../crates/flink-filesystems/src/registry.rs)，表源和表汇共用该注册表。默认支持 `file://`、普通本地路径和 `mem://`。不同注册表的内存文件互不可见。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `filesystem`。 |
| `path` | 是 | 无 | 源文件或输入目录，写入时为输出目录。 |
| `format` | 是 | 无 | [格式工厂标识符](formats/overview.md#与-sql-的集成)。 |
| `projection` | 否 | 全部列 | 读取时传给解码器的投影。按逗号分隔列名或从 0 开始的列索引。 |

扫描目录时只读取当前层的文件，跳过子目录以及名称以 `.` 或 `_` 开头的文件。汇为每行写出一个独立的 `part-*` 文件。

`projection` 直接改变源返回的行。`TableEnvironment` 仍按目录中的完整表结构[校验行宽和类型](../../../crates/flink-table-api/src/table.rs)。如果只需查询部分列，请在 `SELECT` 中指定列名，避免缩减源返回的列数。

### 内存表

[SQL Gateway 的 `MemoryFactory`](../../../crates/flink-sql-gateway/src/service.rs) 按表标识符保存行。同一会话里的表源和表汇共享这些行，跨会话不共享。写入时追加变更行，扫描时返回已保存行的副本。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `memory`。该工厂没有其他必填或可选项。 |

### Elasticsearch

[`ElasticsearchDynamicTableFactory`](../../../crates/flink-connectors/src/elasticsearch/elasticsearch_dynamic_table_factory.rs) 为 `elasticsearch-7` 和 `elasticsearch-8` 分别注册表源和表汇。两个版本共用以下选项，内置 JSON 编解码，无需指定 `format`。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 按版本指定为 `elasticsearch-7` 或 `elasticsearch-8`。 |
| `hosts` | 是 | 无 | 用逗号或分号分隔的 `http://host[:port]` 地址，或单个 `mem://名称`。HTTP 省略端口时使用 `80`。 |
| `index` | 是 | 无 | 读写的索引名，例如 `events`。索引名不能含大写字母。 |
| `username` | 否 | 无 | HTTP Basic 认证用户名，须与 `password` 一起提供。 |
| `password` | 否 | 无 | HTTP Basic 认证密码。当前 HTTP 客户端不支持 TLS。 |
| `scan.fetch-size` | 否 | `1000` | 每页文档数，必须大于 0。 |
| `scan.shards` | 否 | `1` | 必须大于 0。为 1 时扫描整个索引，按分片读取时设为索引的主分片数。 |
| `scan.query` | 否 | `{"match_all":{}}` | 只含一个顶层键的 JSON 查询对象。内存存储支持 `match_all` 和单字段 `term`。 |
| `scan.scroll` | 否 | `false` | HTTP 查询默认用 `from` 和 `size` 分页，设为 `true` 时使用 Scroll 游标。 |
| `key-delimiter` | 否 | `_` | 拼接复合主键的非空分隔符。应避免不同主键拼出相同的 `_id`。 |
| `sink.bulk-flush.max-actions` | 否 | `1000` | 达到此操作数时刷写。设为 0 关闭此触发条件。 |
| `sink.bulk-flush.max-size` | 否 | `2097152` | 按 NDJSON 请求体字节数触发刷写，包含元数据和换行符。可写作 `2 MiB`，0 表示关闭。 |
| `sink.bulk-flush.interval` | 否 | `0` | 定时刷写间隔，单位为毫秒。0 表示关闭定时器。 |
| `sink.bulk-flush.back-off.max-retries` | 否 | `3` | 网络、I/O 或可重试的 HTTP 错误发生后，额外尝试的次数。 |
| `sink.bulk-flush.back-off.delay` | 否 | `50` | 两次尝试之间的固定等待时间，单位为毫秒。 |
| `sink.flush-on-checkpoint` | 否 | `true` | 检查点时刷写待处理的操作并等待确认。 |
| `failure-handler` | 否 | `fail` | 对不可重试或重试耗尽的失败项，`fail` 报错，`ignore` 跳过。传输失败或响应格式错误仍会报错。 |

[`ElasticsearchSource`](../../../crates/flink-connectors/src/elasticsearch/elasticsearch_source.rs) 有界读取命中的 `_source`。检查点记录各分片已成功输出的行数。恢复 Scroll 扫描时会重新打开游标并跳过这些行，因此扫描期间应保持索引内容和分片布局稳定。

[`ElasticsearchSink`](../../../crates/flink-connectors/src/elasticsearch/elasticsearch_sink.rs) 通过 `_bulk` 写入。无主键的表只接受插入，由存储分配 `_id`。有主键时，表汇以主键构造 `_id`，将插入和更新后镜像映射为 Upsert，按 `_id` 删除。收到逐项响应后，写入器只重试返回 `408`、`429` 或 `5xx` 的失败项。

默认启用检查点（Checkpoint）刷写，Sink V2 提供**至少一次**交付。提交器只确认已写入的回执，无法回滚已成功的批次。恢复后重放可能产生重复文档，建议使用稳定的主键。本地 `write_rows` 在返回前刷写并确认本次写入。

### MongoDB

[`MongoDynamicTableFactory`](../../../crates/flink-connectors/src/mongodb/mongodb_dynamic_table_factory.rs) 为 `mongodb` 注册表源和表汇，内置 JSON 编解码。同一工厂中的源和汇可以通过相同的 `mem://` 名称共享集合。[测试服务](../../../crates/flink-connectors/src/mongodb/mod.rs)在 OP_MSG 风格的帧中传递 JSON，不支持 MongoDB 原生 BSON 协议。

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `mongodb`。 |
| `uri` | 是 | 无 | `mem://名称` 或 `mongodb://host[:port]` 测试端点，省略端口时使用 `27017`。 |
| `database` | 是 | 无 | 数据库名。 |
| `collection` | 是 | 无 | 读取或写入的集合名。 |
| `scan.fetch-size` | 否 | `1000` | 每批从游标读取的文档数，必须大于 0。 |
| `scan.partition.strategy` | 否 | `single` | `single` 单分区、`sample` 采样、`split-vector` 按键切分、`sharded` 按分片元数据切分、`pagination` 分页。 |
| `scan.partition.record-size` | 否 | `64` | 每个分区的目标文档数，必须大于 0。 |
| `scan.partition.samples` | 否 | `10` | 估算分区边界的采样数，必须大于 0。 |
| `scan.filter` | 否 | `{}` | JSON 过滤条件，例如 `{"id":{"$gt":1}}`。 |
| `scan.projection` | 否 | 无 | 按逗号分隔表中的列名，按列出顺序返回。省略时读取全部列。 |
| `sink.buffer-flush.max-rows` | 否 | `1000` | 累积到指定行数时刷写。设为 0 关闭行数触发。 |
| `sink.buffer-flush.interval` | 否 | `0` | 定时刷写间隔，单位为毫秒。0 表示关闭定时器。 |
| `sink.max-retries` | 否 | `3` | 网络或 I/O 错误后的额外重试次数，0 表示只尝试一次。 |
| `sink.retry-backoff` | 否 | `50` | 初始重试间隔，单位为毫秒。后续等待时间逐次加倍，上限为 30 秒。 |
| `sink.delivery-guarantee` | 否 | `at-least-once` | 可选 `none`、`at-least-once` 或 `exactly-once`。 |
| `sink.flush-on-checkpoint` | 否 | `true` | 检查点时刷写缓存。`exactly-once` 要求为 `true`，`none` 不在检查点刷写。 |

[`MongoSource`](../../../crates/flink-connectors/src/mongodb/mongodb_source.rs) 用 `find` 和 `getMore` 按 `_id` 升序执行有界扫描，支持过滤和投影下推。恢复时按分区中已成功输出的文档数重新查询。为保证位点有效，扫描期间应保持集合内容和过滤条件稳定。

[`MongoSink`](../../../crates/flink-connectors/src/mongodb/mongodb_sink.rs) 按输入顺序执行 `bulkWrite`，支持 `InsertOne`、`ReplaceOne`、`UpdateOne` 和 `DeleteOne`。表汇在无主键时只插入文档，有主键时按 `_id` 替换或插入文档，也可按键删除。复合主键映射为子文档。若表中有 `_id` 列且声明了主键，主键只能是 `_id`。

Sink V2 在 `at-least-once` 下直接写入，检查点保存已确认操作的回执。`exactly-once` 将同一检查点周期的多批写入暂存到一个事务中，提交后才可见，未提交的事务可以中止。本地 `write_rows` 在一次调用内完成刷写和提交。

### Pulsar

[`PulsarDynamicTableFactory`](../../../crates/flink-connectors/src/pulsar/pulsar_dynamic_table_factory.rs) 为 `pulsar` 注册表源和表汇。读写消息时通过 `format` 查找解码器和编码器。可使用进程内 broker 或[回环测试服务](../../../crates/flink-connectors/src/pulsar/mod.rs)，后者通过 TCP 传输带长度前缀的 JSON，不支持 Pulsar 原生协议。

工厂只声明 `service-url`、`topics` 和 `format` 为必填项。创建表源时还必须提供 `subscription-name`。下表把工厂声明的默认值和创建源、汇时采用的行为分开列出。

| 选项名 | 必填 | 声明默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `pulsar`。 |
| `service-url` | 是 | 无 | `mem://名称` 或回环地址，例如 `pulsar://127.0.0.1:6650`。 |
| `topics` | 是 | 无 | 用逗号或分号分隔的主题名，不能为空、重复或包含空白字符。 |
| `format` | 是 | 无 | [已注册的格式](formats/overview.md)，例如 `json` 或 `csv`。 |
| `subscription-name` | 表源必填 | 无 | 订阅名，标识每个主题分区的消费进度。只写入时可以省略。 |
| `subscription-type` | 否 | 未设置 | 默认使用 `exclusive`，还支持 `shared`、`failover` 和 `key-shared`。 |
| `source.start.message-id` | 否 | 未设置 | 默认从订阅已确认的位点续读，新订阅从头读取。可指定 `earliest`、`latest` 或 `ledger:entry:partition`。 |
| `sink.delivery-guarantee` | 否 | 未设置 | 默认使用 `at-least-once`，还支持 `none` 和 `exactly-once`。 |
| `sink.routing-mode` | 否 | 未设置 | 默认按 `round-robin` 轮询。`single` 选首个主题的分区 0。`key-hash` 按编码后的主键路由，无主键时选首个主题的分区 0。 |

[`PulsarSource`](../../../crates/flink-connectors/src/pulsar/pulsar_source.rs) 默认持续读取，检查点记录每个分区下一条未读消息的 ID。SQL 使用 `StopCursor::Latest`，在发现分区时固定读取终点，成功扫描后确认订阅位点。同一订阅再次查询时，默认只读新增消息。

显式指定 `earliest` 可从头重读，`latest` 使本次有界扫描返回空结果。指定消息 ID 时包含起点，测试 broker 的 ledger 固定为 `0`，分区 `-1` 表示所有分区。例如 `0:1:-1` 从各分区第 2 条消息开始。

[`PulsarSink`](../../../crates/flink-connectors/src/pulsar/pulsar_sink.rs) 默认每批最多 1,000 条消息、1 MiB（键与载荷合计）。这两个限制只可通过 Rust API 调整。刷写失败后，写入器在接收新消息前重试原批次。`prepare_commit` 在 `none` 下保留缓存，在 `at-least-once` 下刷写并直接发布，在 `exactly-once` 下交出待提交的事务。提交器可幂等提交或中止事务。本地 `write_rows` 在返回前完成刷写和提交。

### MySQL 与 PostgreSQL CDC

[`CdcDynamicTableFactory`](../../../crates/flink-connectors/src/cdc/cdc_dynamic_table_factory.rs) 只注册表源。`mysql-cdc` 对应 `MySqlCdcSource`，`postgres-cdc` 对应 `PostgresCdcSource`。[内存数据库和回环测试服务](../../../crates/flink-connectors/src/cdc/mod.rs)模拟变更日志，回环端点使用私有 JSON 协议，不能直连生产数据库。下表中“—”表示该数据库不接受此选项。

| 选项名 | MySQL 必填 | PostgreSQL 必填 | 默认值 | 说明 |
| --- | --- | --- | --- | --- |
| `connector` | 是 | 是 | 无 | MySQL 使用 `mysql-cdc`，PostgreSQL 使用 `postgres-cdc`。 |
| `hostname` | 是 | 是 | 无 | `mem://名称`、`localhost` 或回环 IP 地址。 |
| `port` | 是 | 是 | 无 | 端口范围为 1 到 65535。内存数据库也按名称和端口区分实例。 |
| `username` | 是 | 是 | 无 | 非空用户名。模拟端点校验凭据是否填写，不执行认证。 |
| `password` | 是 | 是 | 无 | 非空密码。 |
| `database-name` | 是 | 是 | 无 | 数据库名。MySQL 同时用它作为模式名。 |
| `table-name` | 是 | 是 | 无 | 要捕获变更的单张表名。 |
| `server-id` | 是 | — | 无 | MySQL 服务 ID，取值为正的 `u32` 整数。 |
| `slot.name` | — | 是 | 无 | PostgreSQL 复制槽名，长度为 1 到 63 个字符，只允许小写英文字母、数字和下划线。 |
| `schema-name` | — | 否 | `public` | PostgreSQL 中表所在的模式。 |
| `scan.incremental.snapshot.chunk.size` | 否 | 否 | `8096` | 初始快照按主键切分时每块的目标行数，必须大于 0。 |
| `scan.startup.mode` | 否 | 否 | `initial` | 可选 `initial`、`earliest-offset`、`latest-offset` 或 `specific-offset`。 |
| `scan.startup.specific-offset.file` | 指定位点时必填 | — | 无 | Binlog 文件名，模拟日志使用 `mysql-bin.000001`。 |
| `scan.startup.specific-offset.pos` | 指定位点时必填 | — | 无 | Binlog 文件内的位置，取值为 `u64`。 |
| `scan.startup.specific-offset.lsn` | — | 指定位点时必填 | 无 | WAL 日志序列号（LSN），使用十进制 `u64`。 |

#### 快照与增量读取

[Source V2](../../../crates/flink-connectors/src/cdc/source.rs) 默认以 `initial` 启动，先按主键范围读取快照（Snapshot），再持续读取 MySQL Binlog 或 PostgreSQL WAL。未声明主键时使用第一列。只支持单列非空整数、文本或二进制键。

[读取器](../../../crates/flink-connectors/src/cdc/source/reader.rs)按键合并每块快照低、高水位之间的变更，输出当前行。所有块完成后，增量读取跳过快照已覆盖的变更。一次更新依次产生 `UpdateBefore` 和 `UpdateAfter` 两条记录。

其余三种模式都跳过快照。`earliest-offset` 回放全部日志，`latest-offset` 从当前日志末尾等待新变更，`specific-offset` 从指定位点开始并包含该条记录。只有 `specific-offset` 允许填写位点选项。MySQL 必须同时填写文件名和位置，PostgreSQL 只填 LSN。

**SQL 表源只执行有界扫描。** `scan_rows` 只读到本次扫描开始时的日志末尾。因此 `initial` 返回该时刻的存量行，`latest-offset` 返回空结果。例如在[两种数据库的表源测试](../../../crates/flink-connectors/src/cdc/tests.rs)中，同一张表用 `initial` 读到 2 行，用 `earliest-offset` 读到包含更新前后镜像和删除记录的 6 条变更。

#### 从检查点恢复

先恢复枚举器，再向各读取器分配保存的分片。未读完的快照块从最后成功输出的键之后继续。增量阶段从已处理的 [Binlog 位点或 WAL 位点](../../../crates/flink-connectors/src/cdc/types.rs)之后继续，避免重复输出检查点已覆盖的记录。

## 与 Apache Flink 2.0.0 的兼容性

- Rust-Flink 通过显式注册发现工厂，不加载 Java SPI 或连接器 JAR。
- 上述单语句范围适用于本地 `TableEnvironment::execute_sql`。[SQL Gateway 的执行引擎](../../../crates/flink-sql-gateway/src/engine/mod.rs)使用独立的规划器。两者共用表工厂，支持的 SQL 语法有所不同。
- Kafka 的 TCP 端点使用换行分隔的 JSON，无法连接真实 Kafka 集群。HBase 和 JDBC 只操作进程内存储，不连接 ZooKeeper、HBase 服务或外部数据库。
- 默认文件表工厂只注册本地和内存文件系统。在另一个注册表中注册[远端文件系统](../../deployment/filesystems/overview.md#远端文件系统)不会改变该工厂。Parquet 和 ORC 使用 Rust-Flink [自有的列式布局](formats/overview.md#文件布局与兼容性)。

## 验证

M7 全阶段正式签收（2026-12-27）时，工作区 34 个 crate 共通过 835 项测试，失败 0 项，忽略 0 项。在工作区根目录可分别运行以下测试。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m7_connectors_and_sql_2pc_e2e
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-table-api
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-sql-gateway
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-connectors
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-formats
```

| 验证内容 | 测试 |
| --- | --- |
| [工厂注册与会话隔离](../../../crates/flink-table-api/tests/factory_binding_tests.rs) | `registration_and_discovery_are_scoped_by_role_and_session` |
| [列投影、临时表与删除](../../../crates/flink-table-api/tests/dynamic_table_execution_tests.rs) | `projected_reads_preserve_column_order_and_nullability_and_support_views`、`drop_and_if_exists_respect_temporary_tables_and_clear_local_rows` |
| [连接器注册与文件投影](../../../crates/flink-connectors/src/connector_tests.rs) | `registers_all_roles_once`、`filesystem_roundtrip_and_projection` |
| [格式双向注册与选项校验](../../../crates/flink-formats/src/factory_tests.rs) | `registers_both_roles_and_propagates_duplicate_errors`、`rejects_unknown_and_malformed_options_in_both_directions` |
| [DataGen、文件格式和 Kafka JSON 读写](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `sql_datagen_round_trips_filesystem_formats_and_kafka_json` |
| [HBase 列族映射与 JDBC 按主键批量更新](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `sql_hbase_column_families_feed_jdbc_batched_primary_key_upserts` |
| [SQL Gateway 建表校验与跨会话读写](../../../crates/flink-sql-gateway/src/tests.rs) | `create_table_validates_builtin_connector_and_format_options`、`filesystem_json_and_csv_round_trip_across_sessions` |

## 相关文档

- [格式](formats/overview.md)
- [DataStream Kafka 连接器](../datastream/kafka.md)
- [DataStream 文件连接器](../datastream/file.md)
- [文件系统](../../deployment/filesystems/overview.md)
- [Table API 与 SQL 概览](../../dev/table/overview.md)
- [flink-connectors 模块与接口参考](../../internals/crates-reference.md#flink-connectors)
