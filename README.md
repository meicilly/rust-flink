# Rust-Flink

对标 Apache Flink 2.0.0 的纯 Rust 流批一体计算引擎。无需 JVM 即可启动集群、运行原生 Rust 与 SQL 作业并托管原版 Apache Flink 2.0.0 Web UI；运行存量 Java Flink 2.0.0 JAR 时，纯标准算子零 JVM 下推执行，自定义 Java 算子由进程外隔离 JVM Worker 承载。

- **许可证**：Apache-2.0 · **Rust Edition**：2021 · **MSRV**：Rust 1.85.1+
- **在线文档**：[产品文档首页](./docs-product/index.md) · [快速入门与本地安装](./docs-product/try-flink/local_installation.md) · [连接器总览](./docs-product/connectors/overview.md) · [部署与内存配置](./docs-product/deployment/memory/setup_mem.md)
- **离线文档下载（含全部截图与测试报告）**：前往 [GitHub Releases (`v2.0.0-rust.1`)](https://github.com/meicilly/rust-flink/releases/tag/v2.0.0-rust.1) 下载 `rust-flink-product-docs.chm`（Windows 离线帮助）或 `rust-flink-product-docs.html`（macOS / 浏览器双击离线阅读）。

![Rust-Flink 产品全景能力图](./docs-product/assets/diagrams/01-product-overview.png)

---

## 快速入门（5 分钟本地跑通）

完整分步教程（含 SQL 统计示例、Rust 原生作业、存量 Java JAR 上传与停机清理）见 **[快速入门与本地安装](./docs-product/try-flink/local_installation.md)**。

### 1. 环境准备与编译

- **基础环境**：Linux x86_64 或 macOS，Rust `1.85.1+` 与 Cargo（仅在运行存量 Java JAR 作业时需要 JDK 17+）。

```bash
cargo build --locked --release \
  -p flink-cluster -p flink-clients -p flink-sql-client --bins
```

### 2. 准备最小集群配置

```bash
mkdir -p /tmp/rust-flink-quickstart/{conf,logs,checkpoints}

cat > /tmp/rust-flink-quickstart/conf/jm.toml <<'TOML'
[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[jobmanager.memory.process]
size = "512m"

[rest]
address = "127.0.0.1"
port = 18085

[checkpoint]
dir = "/tmp/rust-flink-quickstart/checkpoints"
TOML

cat > /tmp/rust-flink-quickstart/conf/tm.toml <<'TOML'
[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[taskmanager]
resource-id = "tm-0"
numberOfTaskSlots = 4

[taskmanager.memory.process]
size = "1024m"

[taskmanager.rpc]
address = "127.0.0.1"
port = 0
TOML
```

### 3. 启动 Standalone 集群并打开 Web UI

```bash
# 启动 JobManager
./target/release/flink-jobmanager /tmp/rust-flink-quickstart/conf/jm.toml --serve \
  > /tmp/rust-flink-quickstart/logs/jm.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/jm.pid

# 启动 TaskManager
./target/release/flink-taskmanager /tmp/rust-flink-quickstart/conf/tm.toml --serve \
  > /tmp/rust-flink-quickstart/logs/tm.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/tm.pid

# 验证集群就绪
curl -fsS http://127.0.0.1:18085/overview
./target/release/flink -m 127.0.0.1:18085 list
```

浏览器打开 `http://127.0.0.1:18085/#/overview` 即可进入原版 Apache Flink 2.0.0 Web UI：

![Rust-Flink Web UI 集群概览](./docs-product/assets/screenshots/standalone_webui_overview.png)

### 4. 运行第一个作业

- **SQL 作业**：直接通过内嵌 SQL 客户端执行建表与查询，详见 [SQL 语法与客户端](./docs-product/dev/table/sql.md)：
  ```bash
  ./target/release/flink-sql-client --help
  ```
- **Rust 原生作业**：运行仓库自带流计算示例或用脚手架新建项目，详见 [DataStream API 概览](./docs-product/dev/datastream/overview.md)：
  ```bash
  cargo run -p flink-examples --example word_count
  ```
- **存量 Java Flink 2.0.0 JAR**：配置 `FLINK_JAVA_HOME`、`FLINK_JVM_BRIDGE_JAR` 与 `FLINK_DIST_LIB_DIR` 后，通过 CLI（`./target/release/flink -m 127.0.0.1:18085 run your-job.jar`）或 Web UI **Submit New Job** 直接上传提交，详见 [Java JAR 兼容运行指南](./docs-product/dev/java-jar/overview.md)。

---

## 详细产品文档导航

产品文档严格对标 Apache Flink 2.0.0 中文官网结构，共 **48 篇图文文档**（全部经实机命令核验并配齐高清截图）：

| 栏目 | 详细文档入口 |
| --- | --- |
| **1. 体验 Rust-Flink** | [产品文档首页](./docs-product/index.md) · [体验导览](./docs-product/try-flink/index.md) · [快速入门与本地安装](./docs-product/try-flink/local_installation.md) |
| **2. 实战教程** | [教程路线图](./docs-product/learn-flink/overview.md) · [DataStream API 实战](./docs-product/learn-flink/datastream_api.md) · [无状态与有状态 ETL](./docs-product/learn-flink/etl.md) · [流式分析与窗口](./docs-product/learn-flink/streaming_analytics.md) · [容错与状态恢复](./docs-product/learn-flink/fault_tolerance.md) |
| **3. 核心概念** | [概念总览](./docs-product/concepts/overview.md) · [有状态流处理](./docs-product/concepts/stateful-stream-processing.md) · [及时流处理与水位线](./docs-product/concepts/time.md) · [集群架构](./docs-product/concepts/flink-architecture.md) |
| **4. 应用开发** | [DataStream API](./docs-product/dev/datastream/overview.md) · [DataStream API V2](./docs-product/dev/datastream-v2/overview.md) · [Table API 与 SQL 总览](./docs-product/dev/table/overview.md) · [SQL 语法与客户端](./docs-product/dev/table/sql.md) · [Java JAR 兼容](./docs-product/dev/java-jar/overview.md) · [Python API](./docs-product/dev/python/overview.md) |
| **5. 连接器与数据格式** | [连接器总览](./docs-product/connectors/overview.md) · [Kafka](./docs-product/connectors/datastream/kafka.md) · [Pulsar](./docs-product/connectors/datastream/pulsar.md) · [JDBC](./docs-product/connectors/datastream/jdbc.md) · [CDC](./docs-product/connectors/datastream/cdc.md) · [HBase](./docs-product/connectors/datastream/hbase.md) · [Lookup 维表](./docs-product/connectors/datastream/lookup.md) · [MongoDB](./docs-product/connectors/datastream/mongodb.md) · [Elasticsearch](./docs-product/connectors/datastream/elasticsearch.md) · [文件系统 / S3 / HDFS](./docs-product/connectors/datastream/filesystem.md) · [DataGen](./docs-product/connectors/datastream/datagen.md) · [Socket](./docs-product/connectors/datastream/socket.md) · [数据格式](./docs-product/connectors/table/formats.md) |
| **6. 部署与配置** | [Standalone 独立集群](./docs-product/deployment/resource-providers/standalone.md) · [YARN 部署](./docs-product/deployment/resource-providers/yarn.md) · [Kubernetes 部署](./docs-product/deployment/resource-providers/kubernetes.md) · [内存配置总览](./docs-product/deployment/memory/setup_mem.md) · [JobManager 内存](./docs-product/deployment/memory/setup_jm_mem.md) · [TaskManager 内存](./docs-product/deployment/memory/setup_tm_mem.md) · [内存调优与 RSS 护栏](./docs-product/deployment/memory/mem_tuning.md) · [高可用 HA](./docs-product/deployment/ha/overview.md) · [完整配置参考](./docs-product/deployment/config.md) · [安全与 TLS](./docs-product/deployment/security/overview.md) |
| **7. 运维与监控** | [状态后端](./docs-product/ops/state/state_backends.md) · [检查点 Checkpoints](./docs-product/ops/state/checkpoints.md) · [保存点 Savepoints](./docs-product/ops/state/savepoints.md) · [作业升级与恢复](./docs-product/ops/upgrading.md) · [监控指标 Metrics](./docs-product/ops/monitoring/metrics.md) · [故障排查](./docs-product/ops/debugging/troubleshooting.md) |
| **8. 内部原理** | [运行时与架构原理总览](./docs-product/internals/overview.md) |

---

## 测试与压测报告

- **[M18 严格同口径多进程分布式对比压测与内存上限报告](./docs/reports/M18-APPLES-TO-APPLES-BENCH-AND-MEMORY-REPORT.md)**（1 JM + 2 TM 真实跨 TM TCP Shuffle 与 4.21 MiB RocksDB 状态对比原版 Java Flink 2.0.0，含 Standalone 内存上限与 RSS 护栏实测）
- **[M17 生产准入专项报告](./docs/reports/M17-PRODUCTION-READINESS-REPORT.md)**（8 类真实外部服务端连接器、复杂 Java JAR、2 JM HA + 3 TM 故障演练）
- **[M16 存量 Java Flink 2.0.0 JAR 兼容实测报告](./docs/reports/M16-JAVA-JAR-COMPATIBILITY-REPORT.md)**
- **[M15 原版 Apache Flink 2.0.0 Web UI 联调报告](./docs/reports/M15-OFFICIAL-WEBUI-INTEGRATION-REPORT.md)**
- **[M14 真实外部环境集成测试报告](./docs/reports/M14-REAL-ENV-INTEGRATION-REPORT.md)**

> 如需本地重新编译离线合包文档（`.chm` 与单文件 `.html`），在安装 `fp-utils`（`chmcmd`）与 `python3-markdown` 后执行 `python3 scripts/build_product_docs.py` 即可。
