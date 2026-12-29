# Elasticsearch 连接器

Elasticsearch 常用于实时日志检索、APM 链路可观测性大盘、商品全文搜索与低延迟多维指标聚合服务。Rust-Flink 内置了纯 Rust 原生实现的 Elasticsearch 连接器，同时支持 **Elasticsearch 8.x**（`'connector' = 'elasticsearch-8'`）与 **Elasticsearch 7.x**（`'connector' = 'elasticsearch-7'`），并少见地**同时提供动态表汇（Sink）与动态表源（Source）双向读写能力**。

连接器内部原生集成了 JSON 文档与 NDJSON 批量协议编解码，因此建表时**不需要也不能**在 `WITH` 子句中指定 `'format'` 参数。

## 核心特性概览

- **高吞吐 `/_bulk` 多维缓冲刷写**：支持按最大操作条数（`'sink.bulk-flush.max-actions'`）、请求体字节上限（`'sink.bulk-flush.max-size'`）、定时刷写间隔（`'sink.bulk-flush.interval'`）以及检查点屏障（`'sink.flush-on-checkpoint'`）四重条件协同触发 NDJSON 批量写入。
- **主键确定性 `_id` 组装与幂等 Upsert**：声明表级 `PRIMARY KEY` 后，自动提取单列或复合主键（按 `'key-delimiter'` 拼接）作为 Elasticsearch 文档 `_id`，将插入与更新映射为幂等覆盖写入，将删除事件映射为按 `_id` 删除，在 `at-least-once` 检查点重放时保证索引最终文档无重复。
- **子项级精准退避重试**：解析 `/_bulk` 返回的逐项结果，**仅挑选**状态码为 `408`（请求超时）、`429`（写入限流 `Too Many Requests`）或 `5xx`（服务端临时错误）的失败子项进行固定间隔重试，避免整批重复提交已成功的文档。
- **支持 DSL 下推与 Scroll 游标读取**：作为表源读取索引时，支持自定义 JSON 查询 DSL（`'scan.query'`）、按主分片数拆分读取（`'scan.shards'`），以及在 `from`/`size` 分页与 `Scroll` 快照游标之间按需切换。
- **HTTP Basic 认证与进程内内存模拟**：支持 `'username'` + `'password'` HTTP Basic 认证接入开启了安全认证的 Elasticsearch 8.x 集群，同时提供 `'mem://<名称>'` 进程内索引用于离线快速测试。

## 核心配置与写入机制详解

### 1. Bulk 批量刷写与退避重试机制

向 Elasticsearch 高频写入时，逐条发起 HTTP 请求会迅速耗尽协调节点的线程与连接资源。`ElasticsearchSink` 在内存中将多行变更组装为符合 `/_bulk` 规范的换行分隔 JSON（NDJSON）批次，满足以下**任一启用条件**即刻刷写：

1. **操作条数阈值（`'sink.bulk-flush.max-actions'`）**：默认累积满 `'1000'` 条操作（Insert / Upsert / Delete）触发一次刷写；设为 `'0'` 关闭条数触发。
2. **字节体积阈值（`'sink.bulk-flush.max-size'`）**：默认 NDJSON 请求体（含动作元数据行与换行符）达到 `'2097152'` 字节（即 `2 MiB`）时触发刷写；支持直接书写 `'2 mb'`、`'4 MiB'`、`'512 kb'` 等带单位形式，设为 `'0'` 关闭体积触发。
3. **定时刷写周期（`'sink.bulk-flush.interval'`）**：默认 `'0'`（关闭后台定时器）；在低峰期流量稀疏、希望控制端到端检索可见延迟的场景下，可设为 `'1s'` 或 `'500ms'`。
4. **检查点同步屏障（`'sink.flush-on-checkpoint'`）**：默认 `'true'`，每次制作 [检查点](../../ops/state/checkpoints.md) 时强制排空待写缓冲区并等待 Elasticsearch 确认回执，提供可靠的**至少一次（At-Least-Once）**投递保证。

**错误处理策略（`'failure-handler'`）**：
- 当发生网络 I/O 异常或部分子项返回 `408` / `429` / `5xx` 时，写入器按 `'sink.bulk-flush.back-off.delay'`（默认 `'50'` 毫秒）等待，最多额外重试 `'sink.bulk-flush.back-off.max-retries'`（默认 `'3'`）次。
- 对于不可重试的客户端错误（如字段映射类型冲突返回 `400`）或重试耗尽后仍失败的子项：
  - `'failure-handler' = 'fail'`（默认）：立即中止写入并向上抛出失败错误，触发作业容错恢复；
  - `'failure-handler' = 'ignore'`：跳过该条失败子项继续处理后续记录（注：底层网络连接中断或响应体格式损坏仍会正常报错，不会被静默吞掉）。

### 2. 文档 `_id` 映射、幂等 Upsert 与索引命名规范

#### 主键与文档 `_id` 映射规则

| 建表主键声明 | 接受的变更行类型 | 文档 `_id` 生成与 `/_bulk` 动作 |
| :--- | :--- | :--- |
| **无 `PRIMARY KEY`** | 仅插入（`+I`） | 发送不带 `_id` 的 `index` 插入动作，由 Elasticsearch 自动生成随机 `_id`。注意：故障恢复重放时可能产生重复文档。 |
| **单列主键**（如 `PRIMARY KEY (doc_id) NOT ENFORCED`） | 插入（`+I`）、更新后镜像（`+U`）、删除（`-D`） | 直接取该非空主键列的值作为 `_id`。插入与更新均按该 `_id` 幂等覆盖文档，收到 `-D`（允许非主键列为空的墓碑行）时按该 `_id` 执行 `delete`。 |
| **复合主键**（如 `PRIMARY KEY (service, trace_id) NOT ENFORCED`） | 插入（`+I`）、更新后镜像（`+U`）、删除（`-D`） | 按主键声明顺序提取各非空字段文本，使用 **`'key-delimiter'`**（默认为下划线 `'_'`）拼接生成唯一 `_id`（如 `gateway_9f81c2`）。请选取业务键中不会自然出现的分隔符（如 `'|'` 或 `':'`），避免不同复合键拼出相同 `_id`。 |

#### 索引命名与多索引路由说明

- **`'index'` 命名要求**：目标索引名不能为空，且按 Elasticsearch 规范**严禁包含任何大写英文字母**（如应使用 `'service_events_2026'` 而非 `'ServiceEvents'`）。若目标索引在集群中尚不存在且服务端开启了自动建索引（Elasticsearch 8.x 默认开启），首次 `/_bulk` 写入时会自动创建该索引；生产环境建议提前通过索引模板（Index Template）或数据流（Data Stream / ILM 别名）固定字段 Mapping。
- **动态索引边界与实践**：
  > **Rust-Flink 说明 / 兼容边界**：当前 `'index'` 参数接收静态全小写索引名称（或写入别名），**不支持**在 `'index'` 字符串中使用 `{field_name}` 或 `{log_ts|yyyy-MM-dd}` 等运行时行级动态占位符语法（在索引名中包含花括号或大写格式符会被校验器拦截或按字面量发送）。
  > - 若需要按日期自动滚动索引，推荐在 Elasticsearch 8.x 服务端配置 **Data Stream** 或 **ILM 写入别名（Write Alias）**，在 SQL `WITH` 中将 `'index'` 指向固定的全小写别名（如 `'logs_app_write'`）；
  > - 若需要按业务线分流写入少量固定索引，可在 SQL 中分别创建指向各自索引的目标表，再通过多条 `INSERT INTO ... SELECT ... WHERE ...` 过滤分流。

### 3. HTTP Basic 认证与安全接入

Elasticsearch 8.x 默认启用了安全特性（Security）。当集群开启 HTTP Basic 认证时，请在 `WITH` 子句中**同时提供** `'username'` 与 `'password'`（仅提供其中一个会被配置校验拒绝）：

```sql
  'hosts' = 'http://10.0.0.11:9200,http://10.0.0.12:9200',
  'username' = 'elastic',
  'password' = 'your_strong_password',
```

支持在 `'hosts'` 中以英文逗号 `,` 或分号 `;` 分隔填写多个协调节点地址（省略端口时默认使用 `80`，因此生产 `9200` 端口请务必显式写出 `'http://host:9200'`）。

> **Rust-Flink 说明 / 兼容边界**：当前 Elasticsearch 连接器内置的轻量 HTTP 客户端**仅支持 `http://` 明文端点，暂不支持直连 `https://` TLS 端点**。由于 Elasticsearch 8.x 默认安装包会自动开启 HTTP 层的自签名 HTTPS（`xpack.security.http.ssl.enabled: true`），接入时请采用以下任一标准方案：
> 1. 在计算节点本机或内网侧部署轻量反向代理（如 Nginx / Envoy），由代理监听本地 `http://127.0.0.1:19200` 并以 HTTPS 转发至远端 Elasticsearch 8.x 集群；
> 2. 在受隔离保护的私有内网测试/计算专网中，将 Elasticsearch `elasticsearch.yml` 的 `xpack.security.http.ssl.enabled` 设为 `false`（保留账号密码 Basic 认证与传输层 `transport.ssl`）。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 按目标集群主版本指定为 `'elasticsearch-8'` 或 `'elasticsearch-7'`。 |
| `'hosts'` | 是 | 无 | String | 逗号 `,` 或分号 `;` 分隔的一个或多个 `'http://host[:port]'` 地址，或单个进程内存储 `'mem://<名称>'`。 |
| `'index'` | 是 | 无 | String | 读写目标索引或写入别名（不能为空，**严禁含大写字母**）。 |
| `'username'` | 否 | 无 | String | HTTP Basic 认证用户名（必须与 `'password'` 成对配置）。 |
| `'password'` | 否 | 无 | String | HTTP Basic 认证密码（必须与 `'username'` 成对配置）。 |
| `'key-delimiter'` | 否 | `'_'` | String | 拼接多列复合主键生成文档 `_id` 时使用的非空分隔符。 |
| `'sink.bulk-flush.max-actions'` | 否 | `'1000'` | Integer | 每批累积的最大操作条数；设为 `'0'` 关闭按条数触发刷写。 |
| `'sink.bulk-flush.max-size'` | 否 | `'2097152'`（2 MiB） | MemorySize | 每批 NDJSON 请求体触发刷写的字节上限。支持纯字节数或带 `b`、`kb`、`kib`、`mb`、`mib`、`gb`、`gib` 单位（如 `'2 MiB'`）；设为 `'0'` 关闭按大小触发。 |
| `'sink.bulk-flush.interval'` | 否 | `'0'` | Duration | 定时刷写间隔，支持纯毫秒数或带 `ms`、`s`、`m`、`min`、`h` 单位（如 `'1s'`）；`'0'` 表示关闭定时触发。 |
| `'sink.bulk-flush.back-off.max-retries'` | 否 | `'3'` | Integer | 针对网络异常或 `408`/`429`/`5xx` 可重试子项的额外重试次数。 |
| `'sink.bulk-flush.back-off.delay'` | 否 | `'50'`（50 ms） | Duration | 两次重试之间的固定退避等待时长（支持 `ms`、`s`、`m`、`min`、`h` 单位）。 |
| `'sink.flush-on-checkpoint'` | 否 | `'true'` | Boolean | 是否在检查点时强制刷写缓冲区并等待确认回执。 |
| `'failure-handler'` | 否 | `'fail'` | String | 不可重试或重试耗尽的子项处理策略：`'fail'`（报错中止）或 `'ignore'`（跳过该子项）。 |
| `'scan.fetch-size'` | 否 | `'1000'` | Integer | 表源每次分页查询拉取的文档条数，必须大于 `0`。 |
| `'scan.shards'` | 否 | `'1'` | Integer | 表源并行扫描分片数，必须大于 `0`。为 `'1'` 时全索引扫描；大于 `'1'` 时建议设为目标索引的主分片数。 |
| `'scan.query'` | 否 | `'{"match_all":{}}'` | String | 表源下推的单顶层键 JSON 查询对象（例如 `'{"term":{"service":"payment"}}'`）。 |
| `'scan.scroll'` | 否 | `'false'` | Boolean | 表源 HTTP 读取分页模式：默认 `'false'` 使用 `from`/`size` 分页；设为 `'true'` 时开启 Scroll 快照游标扫描大结果集。 |

## SQL 实战示例

### 示例 1：向带认证的 Elasticsearch 8.x 集群批量 Upsert 微服务延迟指标

```sql
CREATE TABLE es_service_metrics (
  service STRING NOT NULL,
  window_end STRING NOT NULL,
  req_count BIGINT NOT NULL,
  p99_latency_ms BIGINT NOT NULL,
  PRIMARY KEY (service, window_end) NOT ENFORCED
) WITH (
  'connector' = 'elasticsearch-8',
  'hosts' = 'http://127.0.0.1:9200',
  'index' = 'apm_service_metrics',
  'username' = 'elastic',
  'password' = 'changeme',
  'key-delimiter' = '|',
  'sink.bulk-flush.max-actions' = '1000',
  'sink.bulk-flush.max-size' = '2 MiB',
  'sink.bulk-flush.interval' = '2s',
  'sink.bulk-flush.back-off.max-retries' = '3',
  'sink.bulk-flush.back-off.delay' = '100ms',
  'sink.flush-on-checkpoint' = 'true',
  'failure-handler' = 'fail'
);
```

上例声明了 `(service, window_end)` 复合主键并将 `'key-delimiter'` 设为 `'|'`，因此主键 `('checkout', '2026-12-29T09:00:00Z')` 会生成唯一文档 `_id` 为 `'checkout|2026-12-29T09:00:00Z'`，即使故障重放也只会幂等覆盖同一时间窗口的指标文档。

### 示例 2：本机使用 `flink-sql-client` 验证 Bulk Upsert 与 DSL 查询回读

无需安装外部 Elasticsearch 服务，在已完成编译的仓库根目录下（详见 [快速入门与本地安装](../../try-flink/local_installation.md)），利用 `'mem://es_demo'` 进程内索引即可直接验证复合主键 Upsert 和 `'scan.query'` 词项过滤下推：

```bash
cat > /tmp/es8_demo.sql <<'SQL'
-- 1. 定义带主键的 Elasticsearch 8 动态表
CREATE TABLE es_events (
  doc_id STRING NOT NULL,
  service STRING,
  latency_ms BIGINT,
  PRIMARY KEY (doc_id) NOT ENFORCED
) WITH (
  'connector' = 'elasticsearch-8',
  'hosts' = 'mem://es_demo',
  'index' = 'service_events',
  'sink.bulk-flush.max-actions' = '500'
);

-- 2. 批量写入 3 条追踪记录
INSERT INTO es_events VALUES
  ('req-1', 'payment', 45),
  ('req-2', 'catalog', 12),
  ('req-3', 'payment', 180);

-- 3. 对 req-1 执行主键幂等更新（修正延迟为 52 ms）
INSERT INTO es_events VALUES
  ('req-1', 'payment', 52);

-- 4. 定义一张下推 term 查询（仅检索 service = 'payment'）的表源视图
CREATE TABLE es_payment_events (
  doc_id STRING NOT NULL,
  service STRING,
  latency_ms BIGINT
) WITH (
  'connector' = 'elasticsearch-8',
  'hosts' = 'mem://es_demo',
  'index' = 'service_events',
  'scan.query' = '{"term":{"service":"payment"}}'
);

-- 5. 回读检索结果：返回更新后的 req-1 (52) 与 req-3 (180)
SELECT doc_id, service, latency_ms FROM es_payment_events;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/es8_demo.sql

rm -f /tmp/es8_demo.sql
```

![Elasticsearch 连接器 Bulk 批量刷写、主键幂等 Upsert 与分片游标恢复实跑输出](../../assets/screenshots/connectors_elasticsearch_cli.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [MongoDB 连接器](mongodb.md)
- [Apache Kafka 连接器](kafka.md)
- [检查点与容错恢复](../../ops/state/checkpoints.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
