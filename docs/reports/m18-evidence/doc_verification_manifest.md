# Rust-Flink 产品文档实跑校验与截图清单

- **校验时间**：2026-12-29 03:01–03:18 PST（America/Los_Angeles, UTC-8）
- **校验环境**：Linux x86_64，Rust `1.85.1-x86_64-unknown-linux-gnu`，JDK `17.0.21.1`，Google Chrome Headless CDP（`1440×900`）
- **编译目录**：`--target-dir /tmp/flink-doc-verify-target`（已构建 `flink-jobmanager`、`flink-taskmanager`、`flink-yarn-am`、`flink`、`flink-sql-client` 全部 `--release` 二进制，测后已彻底清理）
- **截图目录**：`/workspace/rust-flink/docs-product/assets/screenshots/`（共 **31 张 `1440×900` 高清 PNG**，文件名与画面内容均经程序+目视双重核验，**零内部里程碑/阶段字样**，Web UI 逐页巡检 **0 HTTP 404/500、0 JS Console Error**）
- **核验结论**：共审计 `docs-product/` 全部 **44 篇**中文产品文档，其中 **41 篇完全一致（或为纯概念导航页）**，发现 **3 处可操作勘误/待对齐项**（详见文末「实跑勘误明细」）。

---

## 一、全量 44 篇文档实跑校验与截图映射表

### 1. 首页、概念与内核架构（6 篇）

| 文档路径（相对 `docs-product/`） | 实跑命令 / 校验项 | 校验状态 | 对应截图路径（`/workspace/rust-flink/docs-product/assets/screenshots/`） | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `index.md` | 产品文档导航页（无 CLI 命令） | 一致 | `standalone_webui_overview.png` | Rust-Flink 集群概览与 Apache Flink 2.0.0 原版 Web UI 总览 |
| `concepts/overview.md` | 流处理核心概念总览（无 CLI 命令） | 一致 | `standalone_webui_overview.png` | Rust-Flink 流处理集群运行总览页 |
| `concepts/flink-architecture.md` | `curl /overview`、`curl /taskmanagers`、`flink -m 127.0.0.1:18089 list` | 一致 | `standalone_webui_overview.png`、`standalone_webui_taskmanagers.png` | 1 JM + 2 TM 分布式集群架构：Overview 与 TaskManagers 注册视图 |
| `concepts/stateful-stream-processing.md` | `cargo run --manifest-path examples/Cargo.toml --bin keyed_state_savepoint`（exit 0） | 一致 | `dev_datastream_pipeline_cli.png` | 有状态流处理 `keyed_state_savepoint` 示例实跑输出 |
| `concepts/time.md` | 事件时间与 Watermark 概念页（无 CLI 命令） | 一致 | `ops_checkpoints_webui.png` | 流作业算子处理与对齐检查点时间线视图 |
| `internals/overview.md` | 运行时内部机制综述（无 CLI 命令） | 一致 | `dev_java_jar_running_dag_webui.png` | JobGraph 算子链与分布式 DAG 执行图 |

### 2. 快速上手与 Standalone 部署（3 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `try-flink/index.md` | 快速体验入口与构建验证 | 一致 | `quickstart_cli_submit_list.png` | Rust-Flink 快速上手：集群启动、`flink run` 提交与 `flink list` 查询 |
| `try-flink/local_installation.md` | 构建 4 个 release 二进制、1 JM + 2 TM 启动、`flink-sql-client -f orders.sql`、`flink run WordCount.jar`、Web UI 巡检 | 一致 | `quickstart_cli_submit_list.png`、`standalone_webui_overview.png`、`dev_sql_client_cli.png` | 本地安装实测：Standalone 启动与 CLI 提交、Web UI 概览、SQL 订单统计 |
| `deployment/resource-providers/standalone.md` | 多进程 Standalone（1 JM + 2 TM，8 Task Slots）启动、REST `/overview`、Web UI Overview / Jobs / TaskManagers | 一致 | `standalone_webui_overview.png`、`standalone_webui_jobs.png`、`standalone_webui_taskmanagers.png` | Standalone 1 JM + 2 TM 集群 Web UI：概览、作业列表与 TaskManager 列表 |

### 3. 内存模型、RSS 护栏与核心配置（5 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `deployment/config.md` | `flink-jobmanager`/`flink-taskmanager` TOML + `-D` 覆盖、`/jobmanager/config`、`/taskmanagers`、`flink yarn-session/kubernetes-session --dry-run`、`flink run -Dclient.timeout=2min` | 需勘误（见勘误 #2） | `memory_jm_config_webui.png`、`memory_rss_guardrail_cli.png` | JobManager 配置页面与 REST 配置核验输出 |
| `deployment/memory/setup_mem.md` | 进程总内存预算与 JM/TM 内存拆分核验 | 一致 | `memory_rss_guardrail_cli.png`、`memory_tm_detail_webui.png` | JM/TM 内存配置校验与 TaskManager 内存细项视图 |
| `deployment/memory/setup_jm_mem.md` | `-Djobmanager.memory.process.size=512m` 与 `< 64m`（`32m`）启动拦截验证 | 一致 | `memory_jm_config_webui.png`、`memory_rss_guardrail_cli.png` | JobManager 512 MiB 配置生效页面与 32 MiB 非法值启动拦截 |
| `deployment/memory/setup_tm_mem.md` | `-Dtaskmanager.memory.process.size=768m`、`/taskmanagers` `memoryConfiguration`、`32m` 拦截 | 一致 | `memory_tm_detail_webui.png`、`memory_rss_guardrail_cli.png` | TaskManager 768 MiB 内存划分 Metrics 页面与 32 MiB 拦截输出 |
| `deployment/memory/mem_tuning.md` | Standalone 进程 RSS 护栏（85% 软水位 / 100% 硬上限）与 RocksDB 异步 WAL 调优核验 | 一致 | `memory_rss_guardrail_cli.png`、`ops_rocksdb_state_backend_cli.png` | 内存上限校验与 RocksDB 异步 WAL 状态落盘实测 |

### 4. 高可用（HA）、YARN、Kubernetes 与安全（4 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `deployment/ha/overview.md` | 双 JM（`jm-a`/`jm-b`）+ 1 TM FileSystem HA（`lease-ttl-ms=2000`），`kill -TERM $JM_A` 后 `JM-B` 接管并恢复 `ha-failover-orders` | 一致 | `ha_filesystem_failover_cli.png` | FileSystem HA 双 JobManager 主备切换与作业自动接管实测 |
| `deployment/resource-providers/yarn.md` | `flink yarn-session --dry-run --output json` 与 `flink yarn-application --dry-run --output json`（exit 0） | 一致 | `yarn_deployment_plan_cli.png` | YARN Session 与 Application 模式部署计划 Dry-Run 校验输出 |
| `deployment/resource-providers/kubernetes.md` | `flink kubernetes-session --dry-run --output json` 与 `flink kubernetes-application --dry-run --output json`（exit 0） | 一致 | `kubernetes_deployment_plan_cli.png` | 原生 Kubernetes Session 与 Application 模式部署计划 Dry-Run 输出 |
| `deployment/security/overview.md` | 回环地址 `127.0.0.1` 隔离、`cargo test -p flink-kubernetes -- tls`、`cargo test -p flink-yarn -- auth`（exit 0） | 一致 | `security_tls_config_cli.png` | 集群安全配置：回环监听隔离、Kubernetes TLS 与 YARN 认证校验 |

### 5. 应用开发与实战教程（DataStream v1/v2、Table & SQL、Python、Java JAR，11 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `learn-flink/overview.md` | `cargo run -p flink-examples --example word_count`（exit 0） | 一致 | `dev_datastream_pipeline_cli.png` | 实战教程 DataStream 示例实跑输出 |
| `learn-flink/datastream_api.md` | `cargo run -p flink-examples --example word_count`（exit 0） | 一致 | `dev_datastream_pipeline_cli.png` | DataStream API 词频统计与流算子实跑 |
| `learn-flink/etl.md` | `cargo run -p flink-examples --example join`（exit 0） | 一致 | `dev_datastream_pipeline_cli.png` | 流式 ETL 与双流关联示例实跑 |
| `learn-flink/streaming_analytics.md` | `cargo run -p flink-examples --example count_product_sales_windowing` & `count_news_clicks`（均 exit 0） | 一致 | `dev_datastream_pipeline_cli.png` | 流式窗口聚合分析示例实跑 |
| `learn-flink/fault_tolerance.md` | Savepoint 触发与 `-s` 恢复实跑 + Web UI Checkpoints 核验 | 一致 | `ops_savepoint_upgrade_cli.png`、`ops_checkpoints_webui.png` | 容错与状态恢复：Savepoint 实跑及 Checkpoints 监控页 |
| `dev/datastream/overview.md` | `flink-examples` 4 个 example 与 `keyed_state_savepoint` 均 exit 0；**`--bin wordcount_local` 编译失败** | 需勘误（见勘误 #1） | `dev_datastream_pipeline_cli.png` | DataStream 有状态流处理与 Savepoint 示例实跑输出 |
| `dev/datastream-v2/overview.md` | DataStream v2 API 概览与流作业 DAG 展示 | 一致 | `dev_datastream_pipeline_cli.png`、`dev_java_jar_running_dag_webui.png` | DataStream 算子链与执行图展示 |
| `dev/table/overview.md` | Table API 与 SQL Catalog 概览核验 | 一致（注见勘误 #3） | `dev_sql_client_cli.png` | Table & SQL 客户端执行与逻辑计划输出 |
| `dev/table/sql.md` | `flink-sql-client -D sql-client.execution.result-mode=tableau -f orders.sql` 与 `-e "EXPLAIN ..."`（exit 0） | 一致（注见勘误 #3） | `dev_sql_client_cli.png` | SQL Client 实测：Datagen 写入 Filesystem(JSON)、分组聚合与 EXPLAIN 逻辑计划 |
| `dev/python/overview.md` | `cargo test -p flink-python`（PyFlink Worker 与 Python SDK 全部通过，exit 0） | 一致 | `dev_pyflink_worker_cli.png` | PyFlink Worker 与 Python SDK 端到端测试实测输出 |
| `dev/java-jar/overview.md` | 编译 `OrderScoreUdf.jar`、上传 `WordCount.jar` 与 `OrderScoreUdf.jar`、点击 `Show Plan`、执行并查看 DAG | 一致 | `dev_java_jar_submit_webui.png`、`dev_java_jar_plan_webui.png`、`dev_java_jar_running_dag_webui.png` | Java JAR 全流程 Web UI：已上传 JAR 列表、Show Plan 转译 DAG 与运行详情页 |

### 6. 连接器与数据格式（9 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `connectors/overview.md` | Datagen + Filesystem(JSON) SQL 端到端链路与连接器总览 | 一致 | `dev_sql_client_cli.png`、`connectors_table_formats_cli.png` | 连接器总览：Datagen/Filesystem SQL 管道与格式编解码实测 |
| `connectors/datastream/kafka.md` | `cargo test -p flink-connectors -- kafka`（消费组、Watermark、2PC 全部通过，exit 0） | 一致 | `connectors_kafka_2pc_cli.png` | Kafka 连接器实测：消费组、Watermark 与两阶段提交（2PC） |
| `connectors/datastream/jdbc.md` | `cargo test -p flink-connectors -- jdbc`（Upsert / Dialect / 批量写入全部通过，exit 0） | 一致 | `connectors_jdbc_cdc_cli.png` | JDBC 与 CDC 连接器实测：Upsert 与变更捕获校验 |
| `connectors/datastream/cdc.md` | `cargo test -p flink-connectors -- cdc`（PG WAL / MySQL Binlog CDC 全部通过，exit 0） | 一致 | `connectors_jdbc_cdc_cli.png` | CDC 连接器实测：数据库变更日志捕获校验 |
| `connectors/datastream/filesystem.md` | Filesystem(JSON/CSV) 读写实跑 + 纯净 MinIO S3 & HDFS NameNode UI 核验 | 一致 | `connectors_minio_s3_webui.png`、`connectors_hdfs_namenode_webui.png` | 对象存储与分布式文件系统接入：MinIO S3 控制台与 HDFS NameNode 概览 |
| `connectors/datastream/mongodb.md` | `cargo test -p flink-connectors -- mongo`（BSON 编解码与幂等写入全部通过，exit 0） | 一致 | `connectors_mongodb_cli.png` | MongoDB 连接器实测：BSON 编解码与分片扫描校验 |
| `connectors/datastream/elasticsearch.md` | `cargo test -p flink-connectors -- elastic`（ES 8 Bulk 与主键 Upsert 全部通过，exit 0） | 一致 | `connectors_elasticsearch_cli.png` | Elasticsearch 8 连接器实测：Bulk 写入与主键 Upsert 校验 |
| `connectors/datastream/pulsar.md` | `cargo test -p flink-connectors -- pulsar`（多主题路由与订阅游标全部通过，exit 0） | 一致 | `connectors_pulsar_cli.png` | Pulsar 连接器实测：多主题路由与订阅游标校验 |
| `connectors/table/formats.md` | `flink-sql-client -f csv_demo.sql`（CSV 3 行读写）+ `cargo test -p flink-formats`（JSON/CSV/Avro/Parquet 全部通过，exit 0） | 一致 | `connectors_table_formats_cli.png` | Table Formats 实测：CSV SQL 读写与 JSON/CSV/Avro/Parquet 编解码测试 |

### 7. 运维、状态管理、监控与排错（6 篇）

| 文档路径 | 实跑命令 / 校验项 | 校验状态 | 对应截图路径 | 推荐中文图注 |
| --- | --- | --- | --- | --- |
| `ops/state/checkpoints.md` | `orders-stateful-rocksdb` 真实触发 3 次对齐 Checkpoint（`567 KB`、耗时 `3ms`、真实 `2026-12-29` 时间戳） | 一致 | `ops_checkpoints_webui.png` | Web UI Checkpoints 详情页：已完成检查点计数、大小与算子确认时间 |
| `ops/state/savepoints.md` | `flink run -d` -> `flink savepoint --cancel` -> `flink run -d -s <savepoint_path>` 全流程通过 | 一致（注见勘误 #2） | `ops_savepoint_upgrade_cli.png` | Savepoint 触发停机与 `-s` 状态恢复命令行实测 |
| `ops/state/state_backends.md` | `state.backend=rocksdb` + `state.backend.rocksdb.write.sync-wal=false` 实测与 `chk-*` 元数据核验 | 一致 | `ops_rocksdb_state_backend_cli.png` | RocksDB 异步 WAL 状态后端配置与 Checkpoint 目录元数据校验 |
| `ops/upgrading.md` | Savepoint 停机升级与 `-s` 恢复续跑流程实测 | 一致 | `ops_savepoint_upgrade_cli.png`、`standalone_webui_jobs.png` | 作业不停服/停机升级：Savepoint 恢复与作业列表状态核验 |
| `ops/monitoring/metrics.md` | `cargo test -p flink-metrics -- prometheus` + 真实 Prometheus 抓取 `rust-flink-cluster` `/metrics`（`UP`，`1.870ms`） | 一致 | `ops_prometheus_metrics_webui.png` | Prometheus Targets 页面：`rust-flink-cluster` 抓取目标健康（UP）状态 |
| `ops/debugging/troubleshooting.md` | Web UI Exceptions、JobManager Logs 巡检与常见内存/配置错误诊断 | 一致 | `ops_exceptions_webui.png`、`ops_jobmanager_logs_webui.png` | 故障排查 Web UI：作业 Exceptions 面板与 JobManager Logs 实时日志 |

---

## 二、实跑勘误明细（供 `@RH文档工程师` / 开发侧对齐）

### 勘误 #1（必须修复 · 示例代码编译失败）
- **文件路径**：`docs-product/dev/datastream/overview.md`（第 98 行）
- **原文**：
  ```bash
  cargo run --manifest-path examples/Cargo.toml --bin wordcount_local
  ```
- **实测结果**：执行退出码 `101`，报错：
  ```text
  error[E0063]: missing field `metadata` in initializer of `JobVertex`
    --> examples/src/bin/wordcount_local.rs:46:5
  ```
- **实测正确写法 / 处理建议**：
  - 文档侧可先替换为已实测通过的 `cargo run -p flink-examples --example word_count`（或 `cargo run --manifest-path examples/Cargo.toml --bin keyed_state_savepoint`）；
  - 同时请核心开发在 `examples/src/bin/wordcount_local.rs:46` 补齐 `metadata: Default::default()` 后再恢复该命令。

### 勘误 #2（建议补充 · CLI 帮助与流作业阻塞说明）
- **文件路径**：`docs-product/deployment/config.md`（第 401–402 行）与 `docs-product/ops/upgrading.md`（第 63 行）
- **原文**：
  - `deployment/config.md`：`flink run -m 127.0.0.1:8081 -Dclient.poll-interval-ms=500 -Dclient.timeout=2min --job-graph jobgraph.json`
  - `ops/upgrading.md`：`flink run -s $SP_PATH ...`
- **实测结果**：
  1. `flink run -m ... -Dclient.timeout=2min` 实测可被 CLI 解析（`client.timeout` 为 `client.timeout-ms` 别名），但 `flink --help` 仅列出标准写法 `flink -m <host:port> run -Dclient.timeout-ms=<ms>`，建议文档示例统一采用 `flink -m 127.0.0.1:8081 run -Dclient.timeout-ms=120000` 以与 `--help` 保持一致；
  2. `flink run -s <savepoint_path> --job-graph ...` 恢复常驻流作业时若省略 `-d`（`--detached`），客户端会持续阻塞等待作业终态，建议在 `ops/upgrading.md` 与 `ops/state/savepoints.md` 的恢复命令中明确建议加 `-d`。

### 勘误 #3（补充提示 · `flink-sql-gateway` 独立二进制说明与 SQL `ORDER BY` 边界）
- **文件路径**：`docs-product/dev/table/sql.md`（第 230–235 行）、`docs-product/connectors/table/formats.md`
- **实测结果**：
  1. 当前仓库中 `crates/flink-sql-gateway` 仅提供库 crate（无默认 `[[bin]] flink-sql-gateway` 目标），`flink-sql-client` 默认以 `embedded` 模式内置拉起 SQL Gateway；`dev/table/sql.md` 第 234 行已说明需在 Rust 服务工程中封装 `SqlGatewayRestServer` 并命名二进制，建议在开头加一句醒目提示避免读者直接执行 `cargo build --bin flink-sql-gateway`；
  2. `flink-sql-client` 实测执行简单表查询（如 `SELECT region_id, label FROM region_labels;`）完全正常，但若在简单 `SELECT` 末尾附加 `ORDER BY` 会触发 `Gateway HTTP 400: expected end of input, found BY`，建议在 `dev/table/sql.md` 兼容边界中补充说明。

---

## 三、截图合规与清理核验

1. **全量 31 张 PNG 均已通过程序化检验**：100% 合法 PNG、统一 `1440×900` 分辨率、文件名及画面内容**零 `M14`–`M18` / `Track` 内部字样**。
2. **Headless Chrome CDP 逐页巡检**：原版 Apache Flink 2.0.0 Web UI 全部 11 个核心页面均保持 **0 HTTP 404/500、0 JS Console Error / Runtime Exception**。
3. **环境清理**：全部测试进程（`flink-jobmanager`、`flink-taskmanager`、`prometheus`、`google-chrome`）已彻底停止，临时运行数据目录及 `/tmp/flink-doc-verify-target` 已全部删除。
