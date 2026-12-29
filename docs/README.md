# Rust-Flink 官方产品文档

> **快速上手入口 👉 [《Rust-Flink 使用入门指南》](./try-flink/quickstart.md)**  
> 5 分钟跑通源码编译与 `flink-dist` 发行打包、本地 Standalone 集群与官方 Apache Flink 2.0.0 Web UI、**SQL / Rust 原生 / 存量 Java Flink 2.0.0 JAR** 三种作业实战、6 类外部系统最小 SQL DDL 以及生产双 JM 高可用与排障手册。

Rust-Flink 是用 Rust 实现的流处理引擎，目标是与 Apache Flink `release-2.0.0` 对齐。它的本地执行引擎可以在进程内调度作业，按键处理记录、计算事件时间窗口，并对算子状态和键控状态执行快照与恢复。

初次了解 Rust-Flink，可以从 [Rust-Flink 架构](concepts/flink-architecture.md) 开始，跟随一条记录从数据源到达窗口，了解任务之间如何交换数据。要核对某项能力的实现范围，请查阅 [Apache Flink 2.0.0 兼容性与进度矩阵](compatibility/flink-2.0-compatibility.md)。

> **[M13 全仓正式签收](release-notes/changelog.md#m132026-12-28-正式签收)（2026-12-28）**　[工作区矩阵](#工作区矩阵51-个-crate)覆盖 **51 个 crate**，`crates/` 下有 **926 个 `.rs` 文件、225,256 LOC**。[全工作区门禁](compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)共 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。
>
> `flink-architecture-tests` 的依赖分层与 `snake_case` 命名检查 **0 违规**，[`flink-docs --verify-repo`](deployment/cli.md#flink-docs-文档生成与零漂移校验) **0 drift**。

| 里程碑 | 范围与阅读入口 |
| --- | --- |
| [M7 全阶段正式签收](release-notes/changelog.md#m7-生产落地核心) | 通过[远端文件系统](deployment/filesystems/overview.md#与检查点存储集成)保存检查点与保存点，使用[动态表连接器](connectors/table/overview.md)与[六种格式](connectors/table/formats/overview.md#与-sql-的集成)读写数据，了解 [Kafka 位点恢复与两阶段提交](connectors/datastream/kafka.md)。 |
| [M8 全阶段正式签收](release-notes/changelog.md#m8-全阶段正式签收) | 使用 [CLI 部署命令](deployment/cli.md#部署集群)在 [YARN](deployment/resource-providers/yarn.md#快速入门) 或 [Native Kubernetes](deployment/resource-providers/native_kubernetes.md#快速入门) 上启动会话或应用集群，通过 [REST 提交作业图](deployment/cli.md#提交作业)或[从 JSON 文件启动单个应用](deployment/cli.md#启动单个应用)。 |
| [M9 全阶段正式签收](release-notes/changelog.md#m9-全阶段正式签收) | 了解[持久化 Blob 与主动心跳](concepts/flink-architecture.md#持久化-blob-与主动心跳)，选择[批处理 Shuffle](ops/batch/batch_shuffle.md) 分区与 LZ4 / Zstd 压缩方式，查看[非对齐检查点与通道状态](ops/state/checkpoints.md#非对齐检查点与通道状态)、[可溢写堆](ops/state/state_backends.md#spillablestatebackend)及 [RocksDB 与 ForSt 的配置解析器](deployment/config.md#rocksdb-与-forst-的配置解析器)。 |
| [M10 全阶段正式签收](release-notes/changelog.md#m10-全阶段正式签收) | 将 [DataStream V2](dev/datastream-v2/overview.md#编译为分布式-jobgraph) 和 [CEP](libs/cep.md#编译为分布式-jobgraph) 编译为分布式作业图，了解[四类流式 Join](dev/table/joins.md)、[HiveCatalog](dev/table/hive_catalog.md) 和 [SQL 客户端与 JDBC 风格驱动](dev/table/sql_client_and_jdbc.md)。使用 [`flink run` 提交作业](deployment/cli.md#提交作业)，在 [Web UI](ops/debugging/web_ui.md#查看作业与诊断信息) 中查看作业图和诊断信息。 |
| [M11 全量里程碑正式签收](release-notes/changelog.md#m11-全阶段正式签收) | 使用[多个 Reporter 上报指标](ops/metrics.md#上报指标)，通过 [HDR 和 TDigest 直方图](ops/metrics.md#生产级直方图m11)统计延迟。配置 [WebHDFS HTTPS/TLS](deployment/filesystems/hdfs.md) 和 [YARN 原生 hrpc v9 直连](deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)，了解 [SASL 与 Kerberos 认证](deployment/resource-providers/yarn.md#sasl-认证与保护级别)。复用 [Python Worker 进程](dev/python/overview.md#复用-python-worker-进程)，通过 [Arrow IPC 执行向量化 UDF](dev/python/overview.md#使用-arrow-执行向量化-udf)。 |
| [M12 全里程碑正式签收](release-notes/changelog.md#m122026-12-28-0336-pst-正式签收) | 用 [State Processor API](libs/state_processor_api.md) 离线改写保存点，通过 [Queryable State](ops/state/queryable_state.md) 并发点查状态，按任务槽分配 [GPU 等外部资源](deployment/advanced/external_resources.md)。参照本地快速入门[打包发行版并启停集群](try-flink/local_installation.md#发行版打包与本地启停flink-dist)，或用[工程脚手架](try-flink/local_installation.md#作业工程脚手架flink-quickstart)生成作业工程。 |
| [M13 全仓正式签收](release-notes/changelog.md#m132026-12-28-正式签收) | 运行[六个示例](internals/crates-reference.md#flink-examples)和[三套新手演练](../crates/flink-walkthroughs/README.md)，查阅[四类扩展连接器](#m13-扩展连接器)与 [`flink-docs` CLI](deployment/cli.md#flink-docs-文档生成与零漂移校验)，核对[测试工具和专项测试的覆盖范围](compatibility/flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖)。 |

**本地启动与提交**　`flink-jobmanager` 和 `flink-taskmanager` 默认完成引导后退出。按[本地环境与快速入门](try-flink/local_installation.md)指定 `--serve` 或设置 `cluster.serve = true`。TaskManager 注册后，可用 `flink run --job-graph <path>` 向会话提交作业，用 `list`、`savepoint` 和 `cancel` 管理作业。

**选择 SQL 入口**　要查询有界表，可在终端使用 [`flink-sql-client`](internals/crates-reference.md#flink-sql-client)，或在 Rust 应用中使用 [`flink-sql-jdbc-driver`](internals/crates-reference.md#flink-sql-jdbc-driver)。两者都通过 SQL Gateway REST v2 访问独立会话。要查看[流式 Join 的物理计划](dev/table/joins.md#准备表和查看计划)，请使用规划器。当前 Gateway 尚不能执行这些 Join 节点。

**M8 验收边界**　[通用 `JobGraph` 入口](deployment/cli.md#jobgraph-格式与执行限制)支持有界数值作业，不加载任意用户代码或 JAR。YARN 与 Kubernetes 协议测试对接本地 Mock 服务。冒烟脚本的 `--dry-run` 只做四种部署模式的离线自检。这些结果不代表已通过生产集群互通验收。

## 工作区矩阵（51 个 crate）

[工作区清单](../Cargo.toml)中的 51 个 crate 均已通过 M13 签收，包括 M12 的 42 个成员和 [M13 新增的 9 个成员](compatibility/flink-2.0-compatibility.md#m13-新增-crate)。下表按[架构门禁的七层清单](../crates/flink-architecture-tests/src/rules/layer_dag_rules.rs)排列。各模块的职责见[工作区速览](../README.md#工作区速览)，层间关系见[工作区分层图](concepts/flink-architecture.md#工作区分层图)。

| 依赖层 | 数量 | M13 已签收的 crate |
| --- | ---: | --- |
| L0 基础内核 | 5 | `rh-common-error`、`rh-common-config`、`rh-common-telemetry`、`rh-common-fs`、`flink-core` |
| L1 传输与公共接口 | 7 | `flink-rpc`、`flink-network`、`flink-filesystems`、`flink-metrics`、`flink-table-common`、`flink-test-utils`、`flink-architecture-tests` |
| L2 状态、格式、连接器、表与发行工具 | 14 | `flink-state`、`flink-state-rocksdb`、`flink-state-forst`、`flink-dstl`、`flink-statebackend-changelog`、`flink-statebackend-heap-spillable`、`flink-formats`、`flink-connectors`、`flink-table-api`、`flink-table-planner`、`flink-python`、`flink-models`、`flink-dist`、`flink-quickstart` |
| L3 核心执行引擎 | 3 | `flink-streaming-runtime`、`flink-runtime-control`、`flink-table-runtime` |
| L4 运行时扩展、资源驱动、API 与文档 | 9 | `flink-runtime-web`、`flink-libraries`、`flink-kubernetes`、`flink-yarn`、`flink-datastream`、`flink-state-processing-api`、`flink-queryable-state`、`flink-external-resources`、`flink-docs` |
| L5 集群、容器、客户端与 SQL 服务 | 6 | `flink-cluster`、`flink-container`、`flink-clients`、`flink-sql-gateway`、`flink-sql-client`、`flink-sql-jdbc-driver` |
| L6 示例、演练与集成测试 | 7 | `flink-examples`、`flink-walkthroughs`、`flink-fs-tests`、`flink-yarn-tests`、`flink-tests`、`flink-end-to-end-tests`、`flink-it` |

## M13 扩展连接器

按 [Table 与 SQL 动态表连接器](connectors/table/overview.md)中的示例[注册内置工厂](connectors/table/overview.md#注册内置工厂)，在 `WITH` 中用 `connector` 选择实现。四类扩展共注册六个标识符，均属于 `flink-connectors`。

- **表源与表汇**　[Elasticsearch](connectors/table/overview.md#elasticsearch) 7/8 使用 `elasticsearch-7` 或 `elasticsearch-8`，[MongoDB](connectors/table/overview.md#mongodb) 使用 `mongodb`，[Pulsar](connectors/table/overview.md#pulsar) 使用 `pulsar`。
- **只读表源**　[MySQL 与 PostgreSQL CDC](connectors/table/overview.md#mysql-与-postgresql-cdc) 分别使用 `mysql-cdc` 和 `postgres-cdc`。两者都支持分块快照和增量日志读取。

验收使用内存存储和本地模拟服务。选项要求、位点恢复和协议限制见[扩展连接器兼容性矩阵](compatibility/flink-2.0-compatibility.md#m13-扩展连接器)。

## 文档导航

以下路径均相对于 `docs/`。**已创建**表示可以阅读该页面，**计划中**表示预留的文档主题。功能实现与验收状态见上方矩阵。

- **文档首页** · `README.md`（已创建）
- **快速入门** · `try-flink/`（已创建）
  - **[Rust-Flink 使用入门指南](./try-flink/quickstart.md)** · `try-flink/quickstart.md`（已创建）
  - [本地环境与快速入门](try-flink/local_installation.md) · `try-flink/local_installation.md`（已创建）
    - [发行版打包与本地启停](try-flink/local_installation.md#发行版打包与本地启停flink-dist)（M12）
    - [作业工程脚手架](try-flink/local_installation.md#作业工程脚手架flink-quickstart)（M12）
  - WordCount 示例与结果核对 · `try-flink/wordcount.md`（计划中）
- **示例与演练**
  - [六个本地流处理示例](internals/crates-reference.md#flink-examples) · `flink-examples`（M13）
  - [欺诈检测、小时支出报表与流式 SQL 指标](../crates/flink-walkthroughs/README.md) · `flink-walkthroughs`（M13）
  - [本地流式 WordCount](../examples/README.md) · `../examples/README.md`（已创建）
  - [键控状态的保存点与恢复](../examples/README.md#keyed_state_savepoint) · `../examples/src/bin/keyed_state_savepoint.rs`（已创建）
- **概念** · `concepts/`（已创建）
  - 流处理概述 · `concepts/overview.md`（计划中）
  - 有状态流处理 · `concepts/stateful-stream-processing.md`（计划中）
  - 时间与水位线 · `concepts/time.md`（计划中）
  - [Rust-Flink 架构](concepts/flink-architecture.md) · `concepts/flink-architecture.md`（已创建）
  - 术语表 · `concepts/glossary.md`（计划中）
- **应用开发** · `dev/`（已创建）
  - [Table API 与 SQL 概览](dev/table/overview.md)（已创建）
  - [流式 Join](dev/table/joins.md) · `dev/table/joins.md`（已创建）
  - [Catalog 与 HiveCatalog](dev/table/hive_catalog.md) · `dev/table/hive_catalog.md`（已创建）
  - [SQL 客户端与 JDBC 风格驱动](dev/table/sql_client_and_jdbc.md) · `dev/table/sql_client_and_jdbc.md`（已创建）
  - [DataStream API V2 概览](dev/datastream-v2/overview.md)（已创建）
  - **Python** · `dev/python/`（已创建）
    - [Python API（PyFlink）概览](dev/python/overview.md) · `dev/python/overview.md`（已创建）
- **连接器** · `connectors/`（已创建）
  - [文件连接器（FileSource / FileSink）](connectors/datastream/file.md) · `connectors/datastream/file.md`（已创建）
  - [DataStream Kafka 连接器](connectors/datastream/kafka.md) · `connectors/datastream/kafka.md`（已创建）
  - [Table & SQL 动态表连接器](connectors/table/overview.md) · `connectors/table/overview.md`（已创建）
    - [M13 扩展连接器](#m13-扩展连接器)与[读写和协议限制](compatibility/flink-2.0-compatibility.md#m13-扩展连接器)
  - [格式](connectors/table/formats/overview.md) · `connectors/table/formats/overview.md`（已创建）
- **库** · `libs/`（已创建）
  - [复杂事件处理（CEP）](libs/cep.md) · `libs/cep.md`（已创建）
  - [State Processor API 与保存点离线改写](libs/state_processor_api.md) · `libs/state_processor_api.md`（M12，已创建）
- **运维** · `ops/`（已创建）
  - [批处理 Shuffle](ops/batch/batch_shuffle.md)（Blocking / Hybrid Shuffle 与网络压缩） · `ops/batch/batch_shuffle.md`（已创建）
  - [嵌入式 Web UI](ops/debugging/web_ui.md) · `ops/debugging/web_ui.md`（已创建）
  - [状态后端](ops/state/state_backends.md) · `ops/state/state_backends.md`（已创建）
  - [状态变更日志（Changelog / DSTL）](ops/state/changelog.md) · `ops/state/changelog.md`（已创建）
  - [检查点与容错](ops/state/checkpoints.md) · `ops/state/checkpoints.md`（已创建）
  - [保存点](ops/state/savepoints.md) · `ops/state/savepoints.md`（已创建）
  - [Queryable State 与 TCP 并发点查](ops/state/queryable_state.md) · `ops/state/queryable_state.md`（M12，已创建）
  - 任务故障恢复 · `ops/state/task_failure_recovery.md`（计划中）
  - 监控反压 · `ops/monitoring/back_pressure.md`（计划中）
  - [指标系统与 Reporter](ops/metrics.md)（已创建）
    - [生产级直方图（M11）](ops/metrics.md#生产级直方图m11)
    - [Prometheus HTTP 导出器](ops/metrics.md#prometheus-http-导出器m11)、[OpenTelemetry OTLP HTTP](ops/metrics.md#opentelemetry-otlp-http-报告器m11)、[StatsD UDP](ops/metrics.md#statsd-udp-报告器m11) 和 [JMX 报告器](ops/metrics.md#jmx-报告器m11)（M11）
  - **性能基准** · `ops/benchmarks/`（已创建）
    - [与 Apache Flink 2.0.0 的性能基准](ops/benchmarks/flink-2.0-baseline.md) · `ops/benchmarks/flink-2.0-baseline.md`（已创建）
- **部署** · `deployment/`（已创建）
  - 部署概述 · `deployment/overview.md`（计划中）
  - [配置参考](deployment/config.md) · `deployment/config.md`（已创建）
  - [外部资源框架（External Resources）与 GPU 分配](deployment/advanced/external_resources.md) · `deployment/advanced/external_resources.md`（M12，已创建）
  - [命令行接口（CLI）与 REST API](deployment/cli.md) · `deployment/cli.md`（已创建）
    - [`flink-docs` CLI 文档生成与零漂移校验](deployment/cli.md#flink-docs-文档生成与零漂移校验) · [校验范围与命令示例](deployment/cli.md#校验范围与命令示例)（M13）
  - [Standalone 集群部署](deployment/resource-providers/standalone/overview.md) · `deployment/resource-providers/standalone/overview.md`（已创建）
  - [容器与 Docker 集群入口](deployment/resource-providers/standalone/docker.md)（已创建）
  - [Native Kubernetes 部署](deployment/resource-providers/native_kubernetes.md)（已创建）
  - [YARN 部署](deployment/resource-providers/yarn.md)（已创建）
    - [原生 Java Hadoop YARN 直连](deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)（M11）
  - 日志 · `deployment/advanced/logging.md`（计划中）
  - [文件系统](deployment/filesystems/overview.md) · `deployment/filesystems/overview.md`（已创建）
    - [HDFS 与 WebHDFS HTTPS/TLS](deployment/filesystems/hdfs.md) · `deployment/filesystems/hdfs.md`（已创建）
- **内部实现** · `internals/`（已创建）
  - [工作区矩阵](#工作区矩阵51-个-crate)与[51 个 crate 的模块及接口参考](internals/crates-reference.md)（M13）
  - [M9-Step1 决策记录｜RocksDB 与 ForSt 状态后端的演进](adr/M9-ROCKSDB-FORST-EVOLUTION.md)（已创建）。其中规划的可溢写堆已随 M9 签收，见 [`flink-statebackend-heap-spillable`](internals/crates-reference.md#flink-statebackend-heap-spillable)。
  - 作业调度 · `internals/job_scheduling.md`（计划中）
  - 任务生命周期 · `internals/task_lifecycle.md`（计划中）
  - 数据交换与网络缓冲区 · `internals/shuffle.md`（计划中）
- **兼容性** · `compatibility/`（已创建）
  - [Apache Flink 2.0.0 兼容性与进度矩阵](compatibility/flink-2.0-compatibility.md) · `compatibility/flink-2.0-compatibility.md`（已创建）
  - [功能对照测试报告](compatibility/flink-2.0-feature-test-report.md)（已创建）
    - [M13 全工作区签收结果](compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)、[9 个新增 crate 的测试覆盖](compatibility/flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖)和[4 类扩展连接器测试](compatibility/flink-2.0-feature-test-report.md#m13-扩展连接器测试覆盖)
- **发布说明** · `release-notes/`（已创建）
  - [里程碑发布说明与变更记录](release-notes/changelog.md) · `release-notes/changelog.md`（已创建）
- **工程基线** · [M0 架构契约与分期路线图](M0-ARCHITECTURE.md) · `M0-ARCHITECTURE.md`（已创建）

## M12 历史基线

### 工作区矩阵（42 个 crate）

M12 的 42 个成员包括 [M11 的 37 个成员](release-notes/changelog.md#m11-全阶段正式签收)和[当期新增的 5 个模块](compatibility/flink-2.0-compatibility.md#m12-状态处理外部资源与发行工具)。[M12 全工作区门禁](compatibility/flink-2.0-feature-test-report.md#m12-全工作区门禁汇总)覆盖 163 个测试套件，1,460/1,460 通过，包含[单 crate 复核](compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)和 [5 项端到端验收](compatibility/flink-2.0-feature-test-report.md#step3-端到端验收)。
