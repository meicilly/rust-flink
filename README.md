# Rust-Flink

Rust-Flink 的目标是用 Rust 1:1 重构 Apache Flink `release-2.0.0`。原版对照源码位于 `/workspace/flink`，基线提交为 `cc017da9ae12ea58d473d730a84d39440ef928a3`。

**许可证** Apache-2.0 · **Rust Edition** 2021 · **最低支持的 Rust 版本（MSRV）** 1.85

> **快速导航 👉 [《Rust-Flink 使用入门指南》](./docs/try-flink/quickstart.md)** ｜ [官方文档首页](./docs/README.md) ｜ [CLI 与 REST API](./docs/deployment/cli.md) ｜ [动态表连接器](./docs/connectors/table/overview.md) ｜ [配置参考](./docs/deployment/config.md)  
> 照着命令 5 分钟启动 Standalone 集群与官方 Apache Flink 2.0.0 Web UI，手把手运行 **SQL 作业、Rust 原生作业与存量 Java Flink 2.0.0 JAR 作业**。

> **[M13 全仓正式签收](docs/release-notes/changelog.md#m132026-12-28-正式签收)（2026-12-28）**　[工作区](#工作区速览)共 **51 个 crate**，`crates/` 下有 **926 个 `.rs` 文件、225,256 LOC**。[全工作区门禁](docs/compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)覆盖 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。
>
> `flink-architecture-tests` 的依赖分层与 `snake_case` 命名检查 **0 违规**，[`flink-docs --verify-repo`](docs/deployment/cli.md#flink-docs-文档生成与零漂移校验) **0 drift**。

## 里程碑

| 阶段 | 状态 | 范围 |
| --- | --- | --- |
| M0 | 已签收 | 架构契约与 14 个 crate 骨架 |
| M1 | 已签收 | 单机内核涵盖 `LocalExecutionScheduler`、StreamTask/Mailbox、Watermark/Window、HashMap/RocksDB/ForSt 本地状态与检查点，以及 golden 测试 |
| M2 | 已签收 | 分布式多进程集群、TCP RPC、基于 Credit 的 TCP 反压、`FsCompletedCheckpointStore` 崩溃恢复、对齐检查点（Aligned Checkpoint）与 `SIGKILL` 后的 Exactly-Once 故障恢复 |
| M3 | **已签收（2026-12-27 04:44 PST，含 M3-Step1 与 M3-Step2）** | Watermark Alignment、Savepoint 独立持久化与跨并行度恢复（Rescale）、Savepoint 协调与 `flink-jobmanager` 最小 REST 端点、Unaligned Checkpoint 在途缓冲区快照及其二进制编解码、CRC32 校验与反压回放，以及与 Java Flink 2.0.0 的基准对比脚手架。签收时，`cargo test --workspace` 276/276 通过（0 失败），`cargo clippy --workspace --all-targets -- -D warnings` 0 警告，`cargo fmt --all -- --check` 0 差异，44,253 行 Rust（含 `examples/`）。 |
| M4 | **二期 M4-Step1 已签收（2026-12-27 05:18 PST，356/356 通过，0 clippy 警告，0 fmt 差异，52,600 行 Rust）。M4-Step2 已签收（2026-12-27 约 05:46 PST，420/420 通过，0 clippy 警告，0 fmt 差异，57,560 行 Rust）** | M4-Step1 提供持久化状态变更日志（DSTL）、Changelog 状态后端、统一文件系统接口、JSON 和 CSV 格式、REST API v1、内置 Web UI、REST 客户端和 `flink` CLI。M4-Step2 涵盖 RocksDB 和 ForSt 的持久化物化、日志恢复与回收、连接器、复杂事件处理（CEP）、JobManager 与 Web UI 集成及端到端测试。 |
| M5 | **二期 M5-Step1 已正式签收，二期（M4 + M5）全量收官** | Standalone 会话与应用集群入口、Native Kubernetes 和 YARN 部署适配。`flink-cluster` 直连 `flink-runtime-web`，通过原生 `cancel_job` RPC 取消作业。集成测试覆盖部署、作业取消、连接器与 CEP。 |
| 三期 M6-Step1 | **正式签收（2026-12-27）** | 在一、二期 25 个 crate 的基础上新增 6 个，涵盖 [Table API 与 SQL](docs/dev/table/overview.md)、[DataStream API V2](docs/dev/datastream-v2/overview.md) 和[指标系统与 Reporter](docs/ops/metrics.md)。 |
| 三期 M6-Step2 | **正式签收（2026-12-27）** | 新增 `flink-sql-gateway`、`flink-python` 和 `flink-models`。连同 `flink-it` 的 4 项[端到端验收测试](crates/flink-it/tests/m6_sql_and_datastream_e2e.rs)，本步共新增 101 项测试。 |
| M7-Step1 | **正式签收（2026-12-27）** | 新增[远端文件系统](docs/deployment/filesystems/overview.md#远端文件系统)、按 URI 写入和恢复检查点与保存点的接口，以及 Parquet、ORC、Avro 和 Protobuf [格式](docs/connectors/table/formats/overview.md)。补齐动态表与格式工厂接口、Source V2 和 Sink V2 的检查点回调。 |
| M7 全阶段 | **正式签收（2026-12-27）** | M7-Step2 完成六种格式的 SQL 绑定，新增 DataGen、Kafka、HBase、JDBC 和文件系统动态表工厂。流执行运行时接入 Source V2 位点快照和 Sink V2 两阶段提交（2PC），通过文件表读写与 Kafka 多进程 `SIGKILL` 恢复测试。 |
| M8 全阶段 | **正式签收（2026-12-27 / 2026-12-28 UTC+8）** | YARN 与 Kubernetes 真实集群协议、原生二进制文件暂存、后台心跳、通用 `JobGraph` 应用入口与 REST 提交，以及[四种 CLI 部署命令](docs/deployment/cli.md#部署集群)。 |
| M9-Step1 | **已完成，纳入 M9 全阶段签收** | 持久化 `BlobServer` / `FileSystemBlobStore`、主动心跳与超时摘除、网络缓冲区 LZ4 / Zstd 压缩，以及 [RocksDB 与 ForSt 的演进决策](docs/adr/M9-ROCKSDB-FORST-EVOLUTION.md)和配置选项。 |
| M9 全阶段 | **[正式签收](docs/release-notes/changelog.md#m9-全阶段正式签收)** | 在 M9-Step1 基础上交付 [Blocking / Hybrid Shuffle](docs/ops/batch/batch_shuffle.md)、[非对齐检查点与通道状态](docs/ops/state/checkpoints.md#非对齐检查点与通道状态)和[可溢写堆状态后端](docs/ops/state/state_backends.md#spillablestatebackend)。 |
| M10 全阶段 | **[正式签收](docs/release-notes/changelog.md#m10-全阶段正式签收)** | 交付 DataStream V2 与 CEP 的分布式 JobGraph 编译器、[四类流式 Join](docs/dev/table/joins.md)、[目录工厂与 HiveCatalog](docs/dev/table/hive_catalog.md)、[SQL 客户端与 JDBC 风格驱动](docs/dev/table/sql_client_and_jdbc.md)、[嵌入式 Web UI](docs/ops/debugging/web_ui.md) 和完整的 [`flink run` 提交流程](docs/deployment/cli.md#提交作业)。 |
| M11 全阶段 | **[正式签收](docs/release-notes/changelog.md#m11-全阶段正式签收)** | [指标系统与 Reporter](docs/ops/metrics.md)、[WebHDFS HTTPS/TLS](docs/deployment/filesystems/hdfs.md)、[原生 Java Hadoop YARN 直连](docs/deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)和 [Python UDF 与 API 绑定](docs/dev/python/overview.md)。 |
| M12 全阶段 | **[正式签收](docs/release-notes/changelog.md#m122026-12-28-0336-pst-正式签收)** | [Savepoint 离线处理](docs/libs/state_processor_api.md)、[Queryable State](docs/ops/state/queryable_state.md)、[外部资源与 GPU 配额](docs/deployment/advanced/external_resources.md)、[发行版打包与本地启停](docs/try-flink/local_installation.md#发行版打包与本地启停flink-dist)和[工程脚手架](docs/try-flink/local_installation.md#作业工程脚手架flink-quickstart)。 |
| M13 全仓 | **[正式签收](docs/release-notes/changelog.md#m132026-12-28-正式签收)** | 新增测试工具、架构检查、文档生成、[流处理示例](docs/internals/crates-reference.md#flink-examples)与[新手演练](crates/flink-walkthroughs/README.md)，补齐文件系统、YARN、核心集成及端到端测试。`flink-connectors` 新增[四类扩展连接器](docs/compatibility/flink-2.0-compatibility.md#m13-扩展连接器)。 |

## 工作区速览

[工作区清单](Cargo.toml)包含 M12 已签收的 42 个 crate 和 [M13 新增的 9 个 crate](docs/compatibility/flink-2.0-compatibility.md#m13-新增-crate)，共 **51 个 crate**。下表按模块列出职责，依赖关系见[七层工作区矩阵](docs/README.md#工作区矩阵51-个-crate)。

| 分层或里程碑 | crate | 职责与现状 |
| --- | --- | --- |
| 基础层 | `rh-common-error` | 统一错误类型 `RhError`、错误码与 `Result<T>` |
| 基础层 | `rh-common-config` | 加载 TOML，按点分键读取和解析配置值 |
| 基础层 | `rh-common-telemetry` | 初始化 tracing 日志，提供计数器、Gauge 及 `MetricRegistry` 和 `Histogram` 接口。指标注册表的实现见 [`flink-metrics`](docs/internals/crates-reference.md#flink-metrics)。 |
| 基础层 | `rh-common-fs` | 文件系统接口、本地文件读写与原子替换 |
| 内核与通信层 | `flink-core` | 标识符、键组分配、内存缓冲区、序列化、状态与流记录类型 |
| 内核与通信层 | `flink-rpc` | 本地与 TCP RPC、主线程执行器、心跳和令牌校验 |
| 内核与通信层 | `flink-network` | 缓冲池、输入通道、流水线与 Blocking / Hybrid Shuffle、TCP Credit 反压和 LZ4 / Zstd 压缩 |
| 状态后端层 | `flink-state` | HashMap 状态后端、算子状态与快照。`FsCompletedCheckpointStore` 管理已完成的检查点，`FsCheckpointStorage` 按 URI 读写检查点和保存点。 |
| 状态后端层 | `flink-state-rocksdb` | 纯 Rust 内嵌实现，支持全量和增量检查点、写缓冲与合并参数配置。`rocksdb-native` 是预留空特性。 |
| 状态后端层 | `flink-state-forst` | 本地异步键控状态、读写批次并发控制与增量检查点 |
| 控制面与流执行层 | `flink-runtime-control` | 作业图与执行图、本地调度、检查点协调、`OperatorCoordinator` 与 `Committer` 回调、持久化 Blob、主动心跳与超时摘除，以及分布式计数作业的故障恢复。 |
| 控制面与流执行层 | `flink-streaming-runtime` | Mailbox 驱动的流任务、算子、水位线、事件时间窗口、屏障对齐与非对齐检查点的通道状态回放，以及 Source V2 快照和 Sink V2 两阶段提交算子。 |
| 集群入口 | `flink-cluster` | 常驻 JobManager 提供 REST API v1 和 Web UI，支持[提交 JSON 作业图](docs/deployment/cli.md#提交请求)和[取消作业并释放任务槽](docs/deployment/cli.md#取消请求)。原生 [`flink-yarn-am`](docs/deployment/resource-providers/yarn.md#原生-applicationmaster-入口) 启动 YARN 会话或执行单个应用。 |
| 二期 M4-Step1（已签收） | `flink-dstl` | 按序号追加状态变更，校验日志段和记录的 CRC32，支持截断不完整的日志尾部。工作区依赖为 `rh-common-error`、`flink-core`、`flink-state`。 |
| 二期 M4-Step1（已签收） | `flink-statebackend-changelog` | `ChangelogKeyedStateBackend` 将键控状态变更写入 DSTL，支持物化和增量恢复。工作区依赖为 `rh-common-error`、`flink-core`、`flink-state`、`flink-dstl`。 |
| M9（已签收） | `flink-statebackend-heap-spillable` | 第 35 个 crate。`SpillableStateBackend` 按 LRU 将冷条目溢写到本地磁盘，按需载入，快照合并冷热数据。 |
| 二期 M4-Step1（已签收） | `flink-filesystems` | `FileSystemRegistry` 默认仅注册 `file://` 和 `mem://`。M7-Step1 新增的 [HDFS、S3 和 OSS](docs/deployment/filesystems/overview.md#远端文件系统) 需显式注册。M11 的 [WebHDFS 客户端](docs/deployment/filesystems/hdfs.md#配置-https-和双向-tls)支持 HTTPS、自定义 CA 和双向 TLS。工作区依赖为 `rh-common-error`、`rh-common-fs`、`rh-common-config`。 |
| 二期 M4-Step1（已签收） | `flink-formats` | 提供 JSON 和 CSV 编解码，以及 Parquet、ORC、Avro 和 Protobuf 的 `RowData` 读写与列投影。六种格式均可通过 [SQL 格式工厂](docs/connectors/table/formats/overview.md#与-sql-的集成)绑定到动态表。Parquet 和 ORC 使用自有列式布局，无法与标准文件互读。工作区依赖为 `rh-common-error`、`flink-core`、`flink-table-common`。 |
| 二期 M4-Step1（已签收） | `flink-runtime-web` | `WebMonitorServer` 提供 REST API v1 和[嵌入式 Web UI](docs/ops/debugging/web_ui.md#查看作业与诊断信息)，可查看集群概况、作业图、反压、火焰图和日志。工作区依赖为 `rh-common-error`、`flink-core`、`flink-runtime-control`。 |
| 二期 M4-Step1（已签收） | `flink-clients` | `RestClusterClient` 和 `flink` CLI 通过 REST 提交和管理作业。CLI 支持 `run`、`list`、`savepoint`、`cancel`，以及 YARN 和 Kubernetes 的[会话与应用部署](docs/deployment/cli.md#部署集群)。`flink run` 支持[附加和分离模式](docs/deployment/cli.md#attached-与-detached-模式)。工作区依赖为 `rh-common-error`、`flink-core`、`flink-runtime-web`、`flink-yarn`、`flink-kubernetes`。 |
| M4-Step2、M13（已签收） | `flink-connectors` | 提供 Source V2、Sink V2、按字节偏移恢复的 `FileSource`、两阶段提交的 `FileSink` 和单分片 `SocketTextSource`。[动态表工厂](docs/connectors/table/overview.md)支持文件系统、DataGen、Kafka、HBase 和 JDBC。Kafka 使用事务型测试 broker，HBase 和 JDBC 使用进程内存储，[异步维表查询](docs/dev/table/joins.md#连接器与外部服务)也可访问 TCP Mock 服务。M13 的[四类扩展连接器](#m13-扩展连接器)增加了 6 个工厂标识符。工作区依赖为 `rh-common-error`、`flink-core`、`flink-filesystems`、`flink-formats`、`flink-table-common`。 |
| 二期 M4-Step2（已签收） | `flink-libraries` | `cep` 模块将 `Pattern` 编译为 `Nfa`，支持按键匹配、乱序事件缓冲、超时侧输出与快照恢复，也可将模式[编译为分布式 JobGraph](docs/libs/cep.md#编译为分布式-jobgraph)。工作区依赖为 `rh-common-error`、`flink-core`、`flink-runtime-control`。 |
| 二期 M5-Step1（已签收） | `flink-container` | `StandaloneSessionClusterEntryPoint` 通过 REST 接收作业图。`StandaloneApplicationClusterEntryPoint` 从 [JSON 文件或内联 JSON](docs/deployment/cli.md#启动单个应用) 加载单个作业图。 |
| 二期 M5-Step1（已签收） | `flink-kubernetes` | [`HttpKubeClient`](docs/deployment/resource-providers/native_kubernetes.md#kubernetes-客户端与资源管理) 通过 HTTP 或 HTTPS 管理资源，支持版本冲突检测和 Watch。异步驱动自动补建 TaskManager Pod，高可用服务支持 Lease 或 ConfigMap 选主。 |
| 二期 M5-Step1（已签收） | `flink-yarn` | `YarnClusterDescriptor` 支持 `hdfs://` 暂存和[原生二进制文件分发](docs/deployment/resource-providers/yarn.md#原生二进制文件分发)。客户端通过 RM REST v1 提交应用，原生 AM 通过后台心跳申请容器。Rust API 可为 AMRM 和 NM 客户端[选择 HTTP/JSON 网关或原生 Hadoop IPC](docs/deployment/resource-providers/yarn.md#选择-amrm-和-nm-的传输方式)。 |
| 三期 M6-Step1（已签收） | `flink-table-common` | 逻辑类型、变更行、表结构、对象标识、异步 `Catalog` 接口，以及动态表与格式工厂接口。 |
| 三期 M6-Step1（已签收） | `flink-table-api` | 本地有界表、表达式、分组聚合与内存 Catalog。`TableEnvironment` 按注册的工厂创建动态表源与表接收器，支持通过 SQL 建表、写入和查询。[HiveCatalog](docs/dev/table/hive_catalog.md#与-hive-的兼容边界) 管理数据库、表和分区元数据，Thrift 测试使用 Mock Metastore，尚未验证与真实 Hive Metastore 的互操作性。 |
| 三期 M6-Step1（已签收） | `flink-table-planner` | 解析 SQL 子集，优化逻辑计划并生成物理计划，支持[流式 Join 的策略选择和变更类型推导](docs/dev/table/joins.md#准备表和查看计划)。 |
| 三期 M6-Step1（已签收） | `flink-table-runtime` | 二进制行、键编码、过滤与投影、分组与滚动窗口聚合、变更记录物化，以及 Regular、Interval、Temporal 和 Async Lookup Join 算子。 |
| 三期 M6-Step1（已签收） | `flink-datastream` | DataStream API V2 的本地有界执行、按键处理、状态与水位线接口，以及[分布式 JobGraph 编译](docs/dev/datastream-v2/overview.md#编译为分布式-jobgraph)。 |
| 三期 M6-Step1（已签收） | `flink-metrics` | 指标注册与快照、Prometheus 文本和 tracing 日志输出。支持 [Prometheus HTTP 抓取](docs/ops/metrics.md#prometheus-http-导出器m11)、OpenTelemetry OTLP HTTP、StatsD UDP 和 JMX，以及 [HDR、TDigest 和滑动窗口直方图](docs/ops/metrics.md#生产级直方图m11)。 |
| 三期 M6-Step2（已签收） | `flink-sql-gateway` | 在本地有界表上异步执行 SQL，通过 8 条 REST v2 路由管理会话、操作和分页结果。每个会话默认注册内置格式、连接器和 `'memory'` 表工厂。当前有界执行引擎尚不能执行四类流式 Join 物理节点。 |
| M10（已签收） | `flink-sql-client` | 第 36 个 crate。[SQL 客户端](docs/dev/table/sql_client_and_jdbc.md#启动-sql-客户端)通过内嵌或远端 SQL Gateway 执行交互式查询和脚本，支持 Table、Changelog 和 Tableau 三种结果显示模式。 |
| M10（已签收） | `flink-sql-jdbc-driver` | 第 37 个 crate。面向 SQL Gateway REST v2 的[异步 JDBC 风格 Rust 驱动](docs/dev/table/sql_client_and_jdbc.md#在-rust-中使用-jdbc-风格驱动)，支持参数绑定、取消查询和分页读取结果，不提供 Java JDBC 驱动 JAR。 |
| 三期 M6-Step2（已签收） | `flink-python` | Python UDF、UDTF 和 UDAF 执行、环境准备与进程间通信。[Worker 进程池](docs/dev/python/overview.md#复用-python-worker-进程)复用解释器，[向量化 UDF](docs/dev/python/overview.md#使用-arrow-执行向量化-udf) 通过 Arrow IPC Stream 按批处理数据。`LocalMockPythonWorker` 只调用已注册的 Rust 函数。 |
| 三期 M6-Step2（已签收） | `flink-models` | 模型目录、同步与异步推理接口、批处理、重试和预测结果缓存。 |
| M12-Step1（已签收） | `flink-state-processing-api` | [State Processor API](docs/libs/state_processor_api.md) 从有界输入初始化状态，或离线读取本地 Savepoint，按算子 UID 改写指定键并写出独立保存点。**24/24 通过**。 |
| M12-Step1（已签收） | `flink-queryable-state` | [Queryable State](docs/ops/state/queryable_state.md) 客户端、代理和服务端通过 Tokio TCP 共享线协议。多个客户端可并发点查已注册的 `ValueState` 和 `MapState`，获取只读结果。**44/44 通过**。 |
| M12-Step2（已签收） | `flink-external-resources` | [外部资源驱动](docs/deployment/advanced/external_resources.md)发现 GPU。每个 TaskManager 的注册表按 Slot 校验配额，向算子提供本次分配的设备句柄。**20/20 通过**。 |
| M12-Step2（已签收） | `flink-dist` | [发行版打包](docs/try-flink/local_installation.md#发行版打包与本地启停flink-dist)生成目录、配置和清单。`bin/` 下 7 个脚本均通过 `bash -n`，`.tar.gz` 解压后按清单逐文件校验 CRC-32。**23/23 通过**。 |
| M12-Step2（已签收） | `flink-quickstart` | [工程脚手架](docs/try-flink/local_installation.md#作业工程脚手架flink-quickstart)可预览和生成 `DataStreamV2` 或 `TableSql` 独立 Rust 工程，支持按版本或本地工作区路径引用依赖。**18/18 通过**。 |
| M13（已签收） | `flink-test-utils` | 提供[共享测试工具](crates/flink-test-utils/src/lib.rs)，包括时钟、同步闩锁、端口租约、临时目录、故障注入与本地集群生命周期管理。 |
| M13（已签收） | `flink-architecture-tests` | [架构门禁](crates/flink-architecture-tests/tests/architecture_gate.rs)检查 51 个 crate 的七层依赖图、循环依赖、基础测试模块隔离与命名规范。 |
| M13（已签收） | `flink-docs` | [`flink-docs` CLI](docs/deployment/cli.md#flink-docs-文档生成与零漂移校验) 生成 Markdown 和 JSON 格式的配置表及连接器与格式索引，可只读检查仓库文档与生成结果。 |
| M13（已签收） | `flink-examples` | [六个本地有界示例](docs/internals/crates-reference.md#flink-examples)涵盖 WordCount、销售窗口、新闻点击、双流 Join、CEP 欺诈检测与状态机。 |
| M13（已签收） | `flink-walkthroughs` | [三套演练](crates/flink-walkthroughs/README.md)展示按账户设置欺诈告警定时器、汇总每小时支出和用 SQL 计算分钟级指标。 |
| M13（已签收） | `flink-fs-tests` | [文件系统测试](docs/internals/crates-reference.md#flink-fs-tests)覆盖本地与内存文件系统，以及 WebHDFS、S3、OSS 模拟服务上的读写、并发、故障恢复和 TLS。 |
| M13（已签收） | `flink-yarn-tests` | [YARN 协议测试](docs/internals/crates-reference.md#flink-yarn-tests)使用本机回环服务验证 AMRM/NM 通信、委派令牌、SASL 和双向 TLS。 |
| M13（已签收） | `flink-tests` | [核心集成测试](docs/internals/crates-reference.md#flink-tests)覆盖跨后端状态恢复、集群故障转移、网络与 RPC、事件时间，以及 DataStream、Table 和 SQL 结果核对。 |
| M13（已签收） | `flink-end-to-end-tests` | [端到端测试](docs/internals/crates-reference.md#flink-end-to-end-tests)覆盖发行包、工程脚手架、多作业与保存点、SQL Gateway 客户端和 JDBC 驱动，以及连接器与格式。 |
| 集成测试 | `flink-it` | 跨 crate 集成测试、黄金样例与故障注入。M8 覆盖[集群协议、部署命令与作业图执行](crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)。M9 覆盖 [Blob、心跳和压缩](crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs)以及 [Shuffle、非对齐恢复和可溢写堆](crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)。[M10 的 6 项测试](crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)覆盖流式 Join、HiveCatalog、SQL 客户端与驱动、多进程恢复、CLI 和 Web UI。[M11 端到端测试](crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs)覆盖指标上报、Python 执行、WebHDFS HTTPS 和 YARN 原生协议。[M12 端到端测试](crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) **5/5 通过**，验证了保存点离线改写与恢复、TCP 并发点查和 GPU 配额与 Slot 句柄。发行工具用例覆盖发行包解压、Session 集群启停与清理，以及双模板工程生成。`IntegrationHarness` 仅定义了 Trait。 |

**控制面接口**　`distributed.rs` 中的私有类型 `TcpTaskExecutorGateway` 已实现 `TaskExecutorGateway`，通过 `TcpRpcGateway` 调用远端 TaskExecutor。`JobMasterGateway`、`ResourceManagerGateway`、`DispatcherGateway` 以及 `LeaderElection`、`LeaderElectionService`、`LeaderRetrievalService` 仍仅定义了 Trait。

**集群入口**　[`flink-jobmanager` 和 `flink-taskmanager`](crates/flink-cluster/src/lib.rs) 接受可选的 TOML 文件路径和 `--serve`，顺序任意。日志过滤优先读取 `RUST_LOG`，其次读取 `log.level`，默认值为 `info`。

- 默认情况下，两个进程记录 `Flink M0 bootstrap complete` 后退出，不绑定 RPC 端口。
- 指定 `--serve` 或设置 `cluster.serve = true` 时，两个进程启动常驻 TCP RPC 服务。JobManager 默认监听 `127.0.0.1:6123`，TaskManager 默认绑定 `127.0.0.1:0`，发现 JobManager 后注册执行器。进程收到 `Ctrl-C` 或 Unix 上的 `SIGTERM` 后关闭服务。

**提交作业**　会话集群有可用任务槽后，执行 [`flink run --job-graph <path>`](docs/deployment/cli.md#提交作业) 提交 JSON 作业图。使用 `list`、`savepoint` 和 `cancel` 管理作业。Rust 客户端也可用 `RestClusterClient::submit_job_graph` 提交作业图，或用 `DistributedClusterClient::submit_job` 通过 RPC 提交 `DistributedJobSpec` 描述的计数作业。启动步骤见[本地环境与快速入门](docs/try-flink/local_installation.md)。

**编译与执行**　[DataStream V2](docs/dev/datastream-v2/overview.md#完整计划与提交文件) 和 [CEP](docs/libs/cep.md#保存计划与绑定条件) 都能导出 `flink run` 接受的版本 1 作业图。提交文件只保留该格式支持的字段，无法随图部署 Rust 闭包或 CEP 匹配条件。

> **M8 验收边界**　[作业图](docs/deployment/cli.md#jobgraph-格式与执行限制)支持有界数值计算，不加载任意用户代码或 JAR。YARN 与 Kubernetes 协议测试对接本地 Mock 服务。[冒烟脚本](tools/m8-cluster-smoke.sh)的 `--dry-run` 只做离线自检。这些结果不代表已通过生产集群互通验收。

### M13 扩展连接器

按[动态表连接器概览](docs/connectors/table/overview.md)注册工厂后，在 `CREATE TABLE` 的 `WITH` 子句中设置 `connector`。[Elasticsearch](docs/connectors/table/overview.md#elasticsearch)（`elasticsearch-7` / `elasticsearch-8`）、[MongoDB](docs/connectors/table/overview.md#mongodb)（`mongodb`）和 [Pulsar](docs/connectors/table/overview.md#pulsar)（`pulsar`）支持表源与表汇。[MySQL/PostgreSQL CDC](docs/connectors/table/overview.md#mysql-与-postgresql-cdc)（`mysql-cdc` / `postgres-cdc`）只提供表源。验收使用内存存储和本地模拟服务，协议与恢复限制见[兼容性矩阵](docs/compatibility/flink-2.0-compatibility.md#m13-扩展连接器)。

## 环境要求与常用命令

使用 Rust 1.85 及以上版本，在工作区根目录执行以下命令。

```bash
cargo check --workspace                     # 检查整个工作区
cargo test --workspace -- --test-threads=4  # 按 M13 签收参数运行工作区测试
cargo test -p flink-it                      # 单独运行跨 crate 集成测试
```

按 [CLI 构建与运行](docs/deployment/cli.md#构建与运行)编译工作区二进制后，在仓库根目录运行 `target/debug/flink-docs --verify-repo`，可只读核对配置、连接器和格式参考页。生成索引与检查输出目录的参数见 [`flink-docs` CLI](docs/deployment/cli.md#flink-docs-文档生成与零漂移校验)。

### 原版 Flink 2.0.0 黄金对照

```bash
bash tools/run_flink2_oracle.sh
```

脚本通过 `tools/env.sh` 使用 `tools/jdk` 和 `tools/flink-2.0.0`，校验 Flink 版本后，以并行度 1 在本地分别运行 BATCH 和 STREAMING 模式的 WordCount。两种模式均读取 `tools/wordcount_golden_input.txt`，并将最终词频与 `tools/wordcount_golden_expected.tsv` 比对。这两个文件也供 Rust golden 测试使用。

## 官方文档导航

| 文档 | 内容 | 状态 |
| --- | --- | --- |
| [docs/README.md](docs/README.md) | 官方产品文档首页与导航 | 已创建 |
| [docs/try-flink/quickstart.md](./docs/try-flink/quickstart.md) | **《Rust-Flink 使用入门指南》**：构建打包、Standalone 集群与官方 Web UI、SQL / Rust 原生 / Java JAR 三种作业实战、外部系统 DDL 与生产运维 | 已创建 |
| [docs/concepts/flink-architecture.md](docs/concepts/flink-architecture.md) | Rust-Flink 架构、任务执行与故障恢复 | 已创建 |
| [docs/compatibility/flink-2.0-compatibility.md](docs/compatibility/flink-2.0-compatibility.md) | Apache Flink 2.0.0 兼容性与进度矩阵 | 已创建 |
| [docs/compatibility/flink-2.0-feature-test-report.md](docs/compatibility/flink-2.0-feature-test-report.md) | 功能对照测试报告、M13 全工作区门禁与分项测试覆盖 | 已创建 |
| [docs/M0-ARCHITECTURE.md](docs/M0-ARCHITECTURE.md) | 源码映射、跨模块契约与分期路线图 | 已创建 |
| [docs/try-flink/local_installation.md](docs/try-flink/local_installation.md) | 本地环境与快速入门、[发行版打包与本地启停](docs/try-flink/local_installation.md#发行版打包与本地启停flink-dist)和[作业工程脚手架](docs/try-flink/local_installation.md#作业工程脚手架flink-quickstart) | 已创建 |
| [examples/README.md](examples/README.md) | 本地流式 WordCount 与键控状态保存点恢复示例 | 已创建 |
| [M13 示例与演练](docs/internals/crates-reference.md#m13-官方示例与演练) | [六个流处理示例](docs/internals/crates-reference.md#flink-examples)与[三套新手演练](crates/flink-walkthroughs/README.md) | 已创建 |
| [docs/dev/table/overview.md](docs/dev/table/overview.md) | Table API 与 SQL 概览 | 已创建 |
| [docs/dev/table/joins.md](docs/dev/table/joins.md) | 流式 Join 的规划、运行时算子与维表查询 | 已创建 |
| [docs/dev/table/hive_catalog.md](docs/dev/table/hive_catalog.md) | Catalog 与 HiveCatalog | 已创建 |
| [docs/dev/table/sql_client_and_jdbc.md](docs/dev/table/sql_client_and_jdbc.md) | SQL 客户端与 JDBC 风格驱动 | 已创建 |
| [docs/dev/datastream-v2/overview.md](docs/dev/datastream-v2/overview.md) | DataStream API V2 概览 | 已创建 |
| [docs/dev/python/overview.md](docs/dev/python/overview.md) | Python API（PyFlink）概览、Worker 进程池与向量化 UDF | 已创建 |
| [docs/connectors/datastream/file.md](docs/connectors/datastream/file.md) | 文件连接器（FileSource / FileSink） | 已创建 |
| [docs/connectors/datastream/kafka.md](docs/connectors/datastream/kafka.md) | DataStream Kafka 连接器 | 已创建 |
| [docs/connectors/table/overview.md](docs/connectors/table/overview.md) | Table & SQL 动态表工厂注册与 [M13 扩展连接器的读写边界](docs/compatibility/flink-2.0-compatibility.md#m13-扩展连接器) | 已创建 |
| [docs/connectors/table/formats/overview.md](docs/connectors/table/formats/overview.md) | 格式、表结构与列投影 | 已创建 |
| [docs/libs/cep.md](docs/libs/cep.md) | 复杂事件处理（CEP） | 已创建 |
| [docs/libs/state_processor_api.md](docs/libs/state_processor_api.md) | State Processor API 与 Savepoint 离线改写 | 已创建 |
| [docs/deployment/config.md](docs/deployment/config.md) | 配置参考 | 已创建 |
| [docs/deployment/advanced/external_resources.md](docs/deployment/advanced/external_resources.md) | 外部资源框架（External Resources）、GPU 发现与 Slot 配额 | 已创建 |
| [docs/deployment/cli.md](docs/deployment/cli.md) | CLI 构建、作业管理与 REST API v1，以及 [`flink-docs` CLI 的生成和校验命令](docs/deployment/cli.md#flink-docs-文档生成与零漂移校验) | 已创建 |
| [docs/deployment/filesystems/overview.md](docs/deployment/filesystems/overview.md) | 文件系统、URI 注册与检查点存储 | 已创建 |
| [docs/deployment/filesystems/hdfs.md](docs/deployment/filesystems/hdfs.md) | HDFS 与 WebHDFS HTTPS/TLS、DataNode 重定向与令牌传递 | 已创建 |
| [docs/deployment/resource-providers/standalone/overview.md](docs/deployment/resource-providers/standalone/overview.md) | Standalone 集群部署 | 已创建 |
| [docs/deployment/resource-providers/standalone/docker.md](docs/deployment/resource-providers/standalone/docker.md) | 容器与 Docker 集群入口 | 已创建 |
| [docs/deployment/resource-providers/native_kubernetes.md](docs/deployment/resource-providers/native_kubernetes.md) | Native Kubernetes 部署 | 已创建 |
| [docs/deployment/resource-providers/yarn.md](docs/deployment/resource-providers/yarn.md) | YARN 部署 | 已创建 |
| [docs/ops/batch/batch_shuffle.md](docs/ops/batch/batch_shuffle.md) | 批处理 Shuffle（Blocking / Hybrid Shuffle 与网络压缩） | 已创建 |
| [docs/ops/debugging/web_ui.md](docs/ops/debugging/web_ui.md) | 嵌入式 Web UI、作业图与诊断数据来源 | 已创建 |
| [docs/ops/state/state_backends.md](docs/ops/state/state_backends.md) | 状态后端 | 已创建 |
| [docs/ops/state/changelog.md](docs/ops/state/changelog.md) | 状态变更日志（Changelog / DSTL） | 已创建 |
| [docs/ops/state/checkpoints.md](docs/ops/state/checkpoints.md) | 检查点与容错 | 已创建 |
| [docs/ops/state/savepoints.md](docs/ops/state/savepoints.md) | 保存点的创建、恢复与并行度调整 | 已创建 |
| [docs/ops/state/queryable_state.md](docs/ops/state/queryable_state.md) | Queryable State 与 TCP 并发点查 | 已创建 |
| [docs/ops/metrics.md](docs/ops/metrics.md) | 指标系统与 Reporter | 已创建 |
| [docs/ops/benchmarks/flink-2.0-baseline.md](docs/ops/benchmarks/flink-2.0-baseline.md) | 与 Apache Flink 2.0.0 的性能基准 | 已创建 |
| [docs/internals/crates-reference.md](docs/internals/crates-reference.md) | 51 个工作区模块的职责、依赖与公开接口，含 [M13 扩展连接器与工厂注册](docs/internals/crates-reference.md#m13-扩展连接器与工厂注册) | 已创建 |
| [docs/release-notes/changelog.md](docs/release-notes/changelog.md) | 里程碑发布说明与变更记录 | 已创建 |

## 三期路线图

1. **一期（M0–M3，已签收）** 建设内核底座与执行引擎，涵盖基础库、核心类型、RPC、网络、三类状态后端、调度、流执行、异步执行控制器（AEC）、集群入口与集成测试。
2. **二期（M4–M5，已签收）** 提供 Changelog 状态后端、DSTL、文件系统插件接口、格式、连接器、客户端、REST API v1、Web UI、CEP、容器入口与 Kubernetes、YARN 部署适配。
3. **三期（M6，已签收）** M6-Step1 交付 Table API 与 SQL、DataStream API V2 和指标系统。M6-Step2 交付 SQL Gateway、Python UDF 桥接、模型推理与端到端验收测试。

**后续里程碑**　[M7](docs/release-notes/changelog.md#m7-生产落地核心) 交付远端存储与动态表读写，[M8](docs/release-notes/changelog.md#m8-全阶段正式签收) 交付 YARN 与 Kubernetes 集群协议和通用 `JobGraph` 应用入口。[M9 全阶段正式签收](docs/release-notes/changelog.md#m9-全阶段正式签收)，扩展了控制面、数据交换和状态恢复能力。[M10 全阶段正式签收](docs/release-notes/changelog.md#m10-全阶段正式签收)，新增分布式作业图编译、流式 Join、HiveCatalog 和两种 SQL 客户端入口，并完善作业提交与 Web UI。[M11 全量里程碑正式签收](docs/release-notes/changelog.md#m11-全阶段正式签收)，交付多 Reporter 指标上报、WebHDFS HTTPS/TLS、YARN 原生协议与认证，以及 Python Worker 进程池和 Arrow IPC 向量化 UDF。

[M12 全里程碑正式签收](docs/release-notes/changelog.md#m122026-12-28-0336-pst-正式签收)，交付离线状态处理、可查询状态、外部资源管理、发行版打包和工程脚手架。5 个新增 crate 均通过[单项复核](docs/compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)，`flink-it` 的 [M12 端到端测试](docs/compatibility/flink-2.0-feature-test-report.md#step3-端到端验收) **5/5 通过**。

[M13 全仓正式签收](docs/release-notes/changelog.md#m132026-12-28-正式签收)，[9 个新增 crate](docs/compatibility/flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖) 和 [4 类扩展连接器](docs/compatibility/flink-2.0-feature-test-report.md#m13-扩展连接器测试覆盖)合计新增 268 项测试。
