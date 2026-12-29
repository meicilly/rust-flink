# 文件系统连接器

无论是批处理回放昨日归档文件、流式管道向数据湖持续落盘，还是生产集群将检查点（Checkpoint）与保存点（Savepoint）持久化到远端共享存储，都依赖统一可靠的文件系统层。

Rust-Flink 内置了纯 Rust 原生实现的文件系统抽象与文件连接器，无需挂载 Hadoop Common 类库或 AWS SDK JAR 包，即可在 [Table API 与 SQL](../../dev/table/overview.md)（`'connector' = 'filesystem'`）以及 [DataStream API V2](../../dev/datastream-v2/overview.md)（`FileSource` / `FileSink`）中无缝读写**本地文件系统、内存文件系统、MinIO / Amazon S3 对象存储、Hadoop WebHDFS 与阿里云 OSS**。

## 支持的存储后端与 URI Scheme

文件系统注册表（`FileSystemRegistry`）根据路径 URI 的 Scheme 自动路由至对应的存储实现：

| 存储系统 | 支持的 URI Scheme | 默认是否内置激活 | 核心传输与认证特性 |
| :--- | :--- | :---: | :--- |
| **本地文件系统** | `file://` 或普通本地路径（如 `/data/events`） | 是（开箱即用） | 支持相对路径、绝对路径与 `file://localhost/...`，提供本地临时文件写入与原子重命名。 |
| **内存文件系统** | `mem://<authority>/...` | 是（开箱即用） | 存放在当前进程内存中，按 authority 名称隔离独立目录树，适合高速单元测试与单会话验证。 |
| **MinIO / Amazon S3** | `s3://<bucket>/<key>`、`s3a://<bucket>/<key>` | 需在注册表中调用 `register_s3`（一次注册同时激活两种 Scheme） | 纯 Rust AWS Signature Version 4（SigV4）签名；默认启用路径式寻址（`path_style_access = true`，原生适配 MinIO）；达到 `16 MiB` 自动切换分片上传（Multipart Upload，默认单分片 `8 MiB`）。 |
| **Hadoop HDFS (WebHDFS)** | `hdfs://`、`webhdfs://`、`swebhdfs://` | 需在注册表中调用 `register_hdfs` 或 `register_hdfs_with_tls`（一次注册同时激活三种 Scheme） | 基于 WebHDFS REST API，自动跟随 NameNode 到 DataNode 的 `307`/`302` 重定向与 `100-continue` 握手；原生支持 HTTPS、私有 CA、双向 TLS（mTLS）、Delegation Token 及预置 Kerberos `Negotiate` 头。 |
| **阿里云对象存储 OSS** | `oss://<bucket>/<key>` | 需在注册表中调用 `register_oss` | 支持 OSS V1（HMAC-SHA1，默认）与 V4（HMAC-SHA256，需指定 `region`）请求签名及 STS 临时安全令牌。 |

> **Rust-Flink 说明 / 兼容边界**：
> 1. **严禁在 SQL `WITH` 子句中直接填写 `s3.*` / `fs.*` 凭据参数**：SQL `filesystem` 动态表工厂仅接受 `'connector'`、`'path'`、`'format'`、`'projection'` 以及对应数据格式的编码参数（如 `'parquet.row-group-size'`、`'csv.field-delimiter'`）。切勿在 `CREATE TABLE ... WITH (...)` 中直接写入 `'s3.endpoint'` 或 `'s3.access-key'` 等未声明键，否则会被表工厂选项校验器拦截报错。远端存储的端点与凭据请按下文方式在宿主环境的 `FileSystemRegistry` 中统一注册。
> 2. **未内置的云存储类型**：当前未内置 Azure Blob Storage（`wasb://` / `abfs://`）与 Google Cloud Storage（`gs://`）；如需扩展可通过实现自定义 `FileSystemFactory` 注册到 `FileSystemRegistry`。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'filesystem'`。 |
| `'path'` | 是 | 无 | String | 作为表源时指定输入文件或目录路径；作为表汇时指定输出目标目录 URI（如 `'file:///var/data/orders'`、`'s3a://lake-bucket/dwd_orders/'` 或 `'swebhdfs://nn.example.org/warehouse/orders'`）。 |
| `'format'` | 是 | 无 | String | 文件内数据的编解码格式，支持 `'json'`、`'csv'`、`'avro'`、`'parquet'`、`'orc'`、`'protobuf'`。各格式的附加调优选项详见 [数据格式指南](../table/formats.md)。 |
| `'projection'` | 否 | 读取全部列 | String | 传给底层解码器的列投影列表，支持按英文逗号分隔列名或从 `0` 开始的列下标（如 `'0,2'` 或 `'order_id,amount'`）。 |

> **关于 `'projection'` 选项的使用提醒**：`'projection'` 会直接缩减底层表源解码返回的物理列数，而 `TableEnvironment` 执行常规查询时仍会核对返回行宽是否与目录中的完整表结构一致。在日常 SQL 查询中如需只读取部分字段，**请直接在 `SELECT col1, col2 FROM table_name` 中指定列名**，无需在建表 `WITH` 中手动裁剪 `'projection'`。

## 文件发现、分区目录组织与两阶段提交机制

### 1. 目录扫描与隐藏文件过滤规则

为了确保下游读取作业绝不会读到上游正在写入一半的未提交文件或检查点元数据文件，文件连接器在读取目录时强制执行前缀过滤：
- **自动跳过隐藏与系统文件**：所有文件名以英文句点 **`.`**（如 `.part-0-0.pending`）或下划线 **`_`**（如 `_metadata`、`_SUCCESS`）开头的文件和目录都会被自动忽略。
- **SQL 表源与 DataStream `FileSource` 的目录层级差异**：
  - SQL `filesystem` 表源扫描 `'path'` 指定目录的**当前层直接数据文件**（跳过子目录）；
  - DataStream `FileSource` 枚举目录时会**递归遍历全部非隐藏子目录**，并支持通过 `.with_split_size(bytes)` 将单个大文件按字节范围切分为多个并行 `FileSourceSplit`。当一条文本记录跨越分片字节边界时，该记录严格归其**首字节**所在的分片读取直至行尾分隔符，相邻的下一个分片自动跳过开头属于上一条记录的尾部残余字节，确保跨分片切分**零截断、零重复**。

### 2. 文件级两阶段提交与分区提交实践

#### DataStream `FileSink` 原子重命名两阶段提交

在流批写入中，`FileSink` 通过 `FileSinkWriter` 与 `FileCommitter` 实现端到端精确一次（Exactly-Once）文件发布：

1. **第一阶段——写入隐藏待提交文件（Pre-commit）**：`write` 将序列化后的记录缓存在内存批次中；调用 `flush(false)` 或检查点触发 `prepare_commit()` 时，将批次原子写入目标目录下的隐藏临时文件 **`.part-<subtask>-<seq>.pending`**，并返回记录了 `pending_path` 与 `final_path` 的待提交句柄（`FileCommittable`）。此时读取同一目录的任何消费者都会自动跳过 `.pending` 文件。若写入器在预提交前关闭或异常丢弃，未封存的 `.pending` 临时文件会被自动清理。
2. **第二阶段——检查点完成后原子发布（Commit）**：待全局 [检查点](../../ops/state/checkpoints.md) 元数据持久化完成后，`FileCommitter` 对每个待提交项调用文件系统的 `rename_atomic`（采用 `WriteMode::NoOverwrite` 不覆盖保护），将 `.part-...pending` 重命名为正式可见的 **`part-...`** 数据文件。若批次中途发生瞬时故障，重新提交原批次时会自动识别已完成重命名的文件（标记为 `AlreadyCommitted`），安全完成幂等恢复。

#### SQL 表汇原子写出与分区目录管理

- **SQL 表汇文件组织**：在 SQL 会话中执行 `INSERT INTO fs_table ...` 时，表汇会自动创建不存在的目标目录，并以 `write_atomic`（`NoOverwrite` 模式）将每条编码后的记录输出为独立的 `part-<batch>-<operator_id>-<row>` 文件，写入完成前外部读取器不会看到半成品字节。
- **分区目录规划说明**：
  > **Rust-Flink 说明 / 兼容边界**：当前 SQL `filesystem` 动态表尚未内置 `PARTITIONED BY (dt, hr)` 动态分区目录自动分发以及 `'sink.partition-commit.trigger'` / `'sink.partition-commit.policy.kind'`（如自动写 `_SUCCESS` 标记或回调 Hive Metastore）参数。在按天或按业务分区组织数据湖目录时，请为目标分区子目录（如 `'path' = 's3a://analytics-bucket/dwd_events/dt=2026-12-29/'`）创建对应的表定义后执行写入。
- **对象存储重命名语义提示**：在 MinIO / S3 与阿里云 OSS 等对象存储上，底层没有 POSIX 目录树级原子 `rename` 系统调用，`rename_atomic` 与 `write_atomic` 通过同一存储桶内的“服务端条件写入/复制发布目标对象 + 删除临时源对象”两步完成（其中针对 MinIO 的独占移动会读取源对象并以不覆盖条件写出，严格维护 `NoOverwrite` 语义）。

## 远端文件系统接入配置详解

### 1. MinIO 与 Amazon S3 对象存储配置

在 Rust 原生 `TableEnvironment`、`FileSource`/`FileSink` 或持久化检查点存储中访问 `s3://` 与 `s3a://` 路径时，构造 `S3Config` 并注册到 `FileSystemRegistry` 即可（一次 `register_s3` 同时激活 `s3://` 和 `s3a://`）：

| `S3Config` 字段 | 默认值 | 说明 |
| :--- | :--- | :--- |
| `endpoint` | 空字符串（必填） | 对象存储 HTTP 服务地址，例如本地 MinIO `'http://127.0.0.1:9000'`。 |
| `region` | `"us-east-1"` | 参与 AWS SigV4 签名的区域标识。 |
| `access_key_id` | 空字符串（必填） | 访问密钥 ID（Access Key）。 |
| `secret_access_key` | 空字符串（必填） | 访问密钥口令（Secret Key）。 |
| `session_token` | `None` | 使用 STS 临时凭据时的会话令牌（可选）。 |
| `path_style_access` | `true` | 默认启用路径式寻址（`http://endpoint/<bucket>/<key>`），开箱兼容自建 MinIO 集群；若对接要求虚拟主机样式寻址的云端网关可设为 `false`。 |
| `multipart_threshold_bytes` | `16777216`（16 MiB） | 触发分片上传（Multipart Upload）的对象字节阈值；小于该阈值的对象通过单次 `PutObject` 写入。 |
| `multipart_part_size_bytes` | `8388608`（8 MiB） | 分片上传时单个分片的字节大小（对接标准 AWS S3 时非末片须不少于 `5 MiB`）。 |

**注册 MinIO / S3 并绑定至 SQL `FileSystemTableFactory` 示例**：

```rust
use flink_connectors::FileSystemTableFactory;
use flink_filesystems::S3Config;
use flink_table_api::TableEnvironment;
use std::sync::Arc;

fn setup_minio_table_env() -> Result<TableEnvironment, Box<dyn std::error::Error>> {
    let env = TableEnvironment::new();
    let mut registry = env.factory_registry();
    flink_formats::register_builtin_format_factories(&mut registry)?;

    // 创建文件系统表工厂并在其持有的 FileSystemRegistry 上注册 MinIO / S3
    let fs_factory = Arc::new(FileSystemTableFactory::new(registry.clone()));
    fs_factory.filesystems().register_s3(S3Config {
        endpoint: "http://127.0.0.1:9000".into(),
        region: "us-east-1".into(),
        access_key_id: "minioadmin".into(),
        secret_access_key: "minioadmin".into(),
        path_style_access: true,
        ..S3Config::default()
    })?;

    registry.register_source_factory(fs_factory.clone())?;
    registry.register_sink_factory(fs_factory)?;
    Ok(env)
}
```

> **S3 / OSS HTTPS 接入提示**：内置的 S3 与阿里云 OSS HTTP 客户端要求显式的 `http://` 端点；若远端云对象存储强制要求 HTTPS 加密传输，请将 `endpoint` 指向本机或内网的本地 TLS 代理（如 Nginx / Envoy 监听 `http://127.0.0.1:19000`），由本地代理建立出站 TLS 连接。

![对接文件系统连接器 s3:// 与 s3a:// 协议的 MinIO 对象存储管理控制台](../../assets/screenshots/connectors_minio_s3_webui.png)

### 2. Hadoop HDFS / WebHDFS（支持 HTTPS 与双向 mTLS）配置

调用 `register_hdfs` 或 `register_hdfs_with_tls` 会同时激活 `hdfs://`、`webhdfs://` 与 `swebhdfs://` 三种 URI Scheme：

- **自动端口推导与逻辑集群名映射**：当 `WebHdfsConfig.endpoint` 留空时，客户端直接取文件 URI 中的主机与端口（HTTP 默认端口 `9870`，`swebhdfs://` 或启用 TLS 时默认端口 `9871`）。如果业务 URI 中填写的是 Hadoop 逻辑服务名或 RPC 端口（如 `hdfs://prod-cluster/warehouse`），只需在 `WebHdfsConfig.endpoint` 中显式填写 NameNode（或 Knox 网关）的实际 WebHDFS 地址（如 `"https://nn1.example.org:9871"`）。
- **认证与重定向凭据保护**：
  - 支持配置 `user_name`（写入 `user.name` 查询参数）、`delegation_token`（Hadoop 委派令牌）及 `kerberos_auth_header`（调用方预先获取的 `Negotiate <SPNEGO_TOKEN>` 请求头）；
  - 当 NameNode 返回指向 DataNode 的 `307`/`302` 重定向且主机或端口发生变化时，客户端自动剥离原请求的 `Authorization` 与 `X-Hadoop-Delegation-Token` 敏感请求头，在 HTTPS 重定向链路上按规范通过查询参数安全传递委派令牌，且默认严禁从 HTTPS 降级重定向至明文 HTTP（除非显式开启 `TlsConfig.allow_http_redirects = true`）。
- **私有 CA 与双向 TLS（mTLS）**：基于纯 Rust `rustls` 实现，可通过 `TlsConfig` 指定集群私有根证书文件（`ca_file` / `ca_pem`）以及客户端身份证书链与未加密 PEM 私钥（`client_cert_pem` + `client_key_pem`）：

```rust
use flink_filesystems::{FileSystemRegistry, TlsConfig, WebHdfsConfig};
use std::fs;

fn register_secure_webhdfs(registry: &FileSystemRegistry) -> Result<(), Box<dyn std::error::Error>> {
    let hdfs_cfg = WebHdfsConfig {
        endpoint: "https://namenode.example.org:9871".into(),
        user_name: Some("flink".into()),
        connect_timeout_ms: 10_000,
        read_timeout_ms: 30_000,
        ..WebHdfsConfig::default()
    };
    let tls_cfg = TlsConfig {
        ca_file: Some("/etc/flink/tls/hadoop-ca.pem".into()),
        client_cert_pem: Some(fs::read("/etc/flink/tls/client.pem")?),
        client_key_pem: Some(fs::read("/etc/flink/tls/client-key.pem")?),
        ..TlsConfig::default()
    };
    registry.register_hdfs_with_tls(hdfs_cfg, tls_cfg)?;
    Ok(())
}
```

![对接 WebHDFS 连接器的本地实跑 Hadoop HDFS NameNode 状态概览页面](../../assets/screenshots/connectors_hdfs_namenode_webui.png)

## SQL 实战示例

### 示例 1：本机使用 `flink-sql-client` 写入与回读本地 JSON / Parquet 文件

在已完成编译的仓库根目录下（详见 [快速入门与本地安装](../../try-flink/local_installation.md)），无需任何外部服务即可直接体验本地文件系统的读写与聚合：

```bash
FS_DEMO=$(mktemp -d /tmp/rust-flink-fs.XXXXXX)

cat > "$FS_DEMO/fs_lake.sql" <<SQL
-- 1. 生成 5 条模拟订单明细
CREATE TABLE src_orders (
  order_id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '5',
  'seed' = '20'
);

-- 2. 创建本地文件系统 Parquet 表作为落盘目标
CREATE TABLE local_parquet_orders (
  order_id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file://$FS_DEMO/parquet_orders',
  'format' = 'parquet',
  'parquet.row-group-size' = '1024'
);

-- 3. 写入本地目录并直接从落盘目录读回统计
INSERT INTO local_parquet_orders SELECT order_id, active, amount FROM src_orders;

SELECT active, COUNT(*) AS cnt, SUM(amount) AS total_amt
FROM local_parquet_orders
GROUP BY active;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f "$FS_DEMO/fs_lake.sql"

ls -la "$FS_DEMO/parquet_orders"
rm -rf "$FS_DEMO"
```

### 示例 2：面向 MinIO / S3 与安全 WebHDFS 的生产建表 DDL

在已完成对应存储注册的运行环境中，SQL 建表语句只需将 `'path'` 切换为目标对象存储或 WebHDFS 的 URI：

```sql
-- 1. MinIO / Amazon S3 对象存储 JSON 事件归档表
CREATE TABLE s3_dwd_events (
  event_id BIGINT NOT NULL,
  region STRING,
  payload STRING,
  event_ts TIMESTAMP(3)
) WITH (
  'connector' = 'filesystem',
  'path' = 's3a://analytics-bucket/dwd_events/dt=2026-12-29/',
  'format' = 'json',
  'json.timestamp-format.standard' = 'ISO-8601',
  'json.encode.ignore-null-fields' = 'true'
);

-- 2. Hadoop WebHDFS (HTTPS) CSV 报表导出表
CREATE TABLE hdfs_daily_report (
  region STRING NOT NULL,
  order_cnt BIGINT NOT NULL,
  gross_amount BIGINT NOT NULL
) WITH (
  'connector' = 'filesystem',
  'path' = 'swebhdfs://namenode.example.org/warehouse/reports/2026-12-29',
  'format' = 'csv',
  'csv.field-delimiter' = ',',
  'csv.line-delimiter' = '\n'
);
```

## 附：DataStream `SocketTextSource` 轻量文本流源

除基于文件与对象存储的 `FileSource` / `FileSink` 外，DataStream 连接器库还提供了用于本机实时交互测试的无界 TCP 文本行源 `SocketTextSource`：
- 默认按换行符切分 UTF-8 文本记录，支持通过 `.with_delimiter(char)` 自定义分隔符，并通过 `.with_max_retries(n)` 设置断线后的自动重连次数（默认为 `0`）。
- 适合在快速原型调试（如配合本地 `nc -lk 9999` 手工输入单词体验实时 WordCount）中使用；由于普通 TCP 字节流不支持按历史偏移量重放，生产业务接入请使用 [Apache Kafka](kafka.md)、[Apache Pulsar](pulsar.md) 或本页的文件系统连接器。

## 兼容边界总结

> **Rust-Flink 说明 / 兼容边界**：
> 1. **有界文件扫描与滚动策略**：当前 `FileSource` 执行有界目录快照发现，不会在后台常驻轮询启动后新写入目录的文件；`FileSink` 按准备提交的批次生成文件，暂未提供按经过时长或文件大小自动切分滚动策略（Rolling Policy）及分桶分配器（BucketAssigner）。
> 2. **整文件加载内存提示**：底层同步 `FileSystem::read` 接口以整个文件为单位读取字节切片，相邻分片共享已加载内容，因此设置较小的分片字节数不能降低单个超大输入文件的单次读取内存占用；处理超大数据集时建议将上游产物切分为合理大小（如 64 MiB ~ 256 MiB）的多文件目录。
> 3. **Kerberos 票据获取范围**：WebHDFS 客户端的 `kerberos_auth_header` 负责安全透传调用方准备好的 SPNEGO 令牌，不会在进程内直接解析 `krb5.conf` / `keytab` 执行 KDC 登录或后台自动续期；此外实机 Kerberos KDC 认证集群尚未完成大规模生产环境压测验证，上线前请结合实际安全基线做专项验证。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [数据格式指南（JSON / CSV / Avro / Parquet / ORC）](../table/formats.md)
- [检查点与保存点存储运维](../../ops/state/checkpoints.md)
- [配置参考手册](../../deployment/config.md)
