# 51 个 crate 的模块与接口参考

**M13 全仓正式签收基线（2026-12-28）**　**51 个 crate**，`crates/` 下共 **926 个 `.rs` 文件**、**225,256 LOC**。**203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。

[工作区清单](../../Cargo.toml)包含 M12 已签收的 42 个成员和 M13 新增的 9 个成员。[Elasticsearch、MongoDB、Pulsar 与 CDC](#m13-扩展连接器与工厂注册) 是 `flink-connectors` 的 4 个子模块，计入该 crate。

从[工作区总览](#工作区总览)选择 crate 可查看源码入口、依赖和公开接口。组件之间的协作见 [Rust-Flink 架构](../concepts/flink-architecture.md)，与 Apache Flink 2.0.0 的差异见[兼容性矩阵](../compatibility/flink-2.0-compatibility.md)。其他主题见[文档首页](../README.md)。

## M13 全仓门禁

| 检查项 | [2026-12-28 签收结果](../compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总) |
| --- | --- |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 全部二进制目标构建通过 |
| `cargo test --workspace -- --test-threads=4` | 203 套测试，1,728/1,728 通过，0 失败、0 忽略 |
| [`flink-architecture-tests`](#flink-architecture-tests) | 51 个 crate 的依赖分层与 `snake_case` 命名检查均为 0 违规 |
| [`flink-docs --verify-repo`](#flink-docs) | 0 drift |

## 实现状态与签收范围

| 状态 | 含义 |
| --- | --- |
| 已实现 | 工作区提供了所述能力的具体实现。 |
| 部分实现 | 已有可用实现，适用范围或功能仍有限制。 |
| 仅 Trait 占位 | 已定义 Trait，工作区中尚无实现类型。 |
| M3 已签收 | M3（含 M3-Step1 与 M3-Step2）已于 2026-12-27 04:44 PST 正式签收，一期核心内核（M0–M3）全部完成。 |
| M4-Step1 已签收 | RH 架构负责人已于 2026-12-27 05:18 PST 签收 6 个新增 crate 和 `m3_rest_and_savepoint_e2e` 集成测试。 |
| M4-Step2 已签收 | RH 架构负责人已于 2026-12-27 约 05:46 PST 签收连接器、CEP、状态物化与日志恢复、JobManager 与 Web UI 集成及相关测试。 |
| M5-Step1 已签收 | RH 架构负责人于 2026-12-27 约 06:28 PST 正式签收 M5-Step1，二期（M4 + M5）全量收官。签收时 504/504 项测试通过。 |
| M6-Step1 已签收 | 2026-12-27 正式签收 Table API 与 SQL、DataStream API V2、指标系统及相关测试。 |
| M6-Step2 正式签收 | 2026-12-27 正式签收 SQL Gateway、Python UDF 桥接、模型推理和 4 项端到端验收测试。 |
| M7-Step1 正式签收 | 2026-12-27 正式签收远端文件系统、检查点与保存点存储、Source V2 和 Sink V2 回调契约、四种新增格式以及动态表与格式工厂接口。 |
| M7 全阶段正式签收 | 2026-12-27 签收 M7-Step1 和 M7-Step2，涵盖远端存储、六种格式的 SQL 绑定、动态表读写、Source V2 快照、Sink V2 两阶段提交与端到端测试。 |
| M8 全阶段正式签收 | 签收 YARN 与 Kubernetes 真实集群协议、通用 `JobGraph` 应用入口、REST 提交与四种 CLI 部署命令。协议测试对接本地 Mock 服务。 |
| M9 全阶段正式签收 | 签收持久化 Blob、主动心跳与超时摘除、网络压缩、批处理 Shuffle、非对齐检查点通道状态、可溢写堆及 RocksDB / ForSt 配置与快照改进。 |
| M10 全量正式签收 | 签收四类流式 Join、HiveCatalog、SQL 客户端与 JDBC 风格驱动、DataStream V2 和 CEP 的分布式作业图、Web UI 及完整的 `flink run` 提交流程。 |
| M11 专项测试 | 覆盖指标报告器与直方图、Python Worker 与 Arrow IPC、WebHDFS HTTPS 和 YARN 原生协议。 |
| M12 正式签收 | 5 个新增 crate 均通过[单项复核](../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)，[`flink-it` 的 M12 端到端验收](#m12-端到端验收) **5/5 通过**。两类测试均已计入签收总数。 |
| M13 全仓正式签收 | 新增 9 个 crate，涵盖测试工具、架构门禁、文档自动化、官方示例与演练、专项测试、核心集成和端到端测试。4 个扩展连接器模块随本次签收。 |

> **注意**　各阶段的测试数只适用于当时列出的能力。模块映射依据 [M0 架构契约](../M0-ARCHITECTURE.md)，用于定位 Apache Flink `release-2.0.0` 中承担相同职责的代码，不保证协议或存储格式互通。

## 工作区总览

下表按引入阶段统计 M13 已签收的 **51 个 crate**。`flink-it` 只在一期计数。按依赖层和职责查找可参阅[架构分层与 Crate 映射表](../concepts/flink-architecture.md#crate-映射表)。

| 引入阶段 | 新增 crate 数 | 分组 |
| --- | ---: | --- |
| 一期 M0–M3 | 14 | [基础层](#基础层) 4、[内核与通信](#内核与通信层) 3、[状态后端](#状态后端层) 3、[控制面与流执行](#控制面与流执行层) 2、[集群入口](#集群入口) 1、[集成测试](#flink-it) 1 |
| 二期 M4–M5 | 11 | [M4-Step1](#二期-m4-step1已签收) 6、[M4-Step2](#二期-m4-step2已签收) 2、[M5 部署](#二期-m5-step1已签收) 3 |
| 三期 M6 | 9 | [Table、DataStream 与指标](#三期-m6-step1已签收) 6、[SQL Gateway、Python 与模型](#三期-m6-step2-正式签收2026-12-27) 3 |
| M9 | 1 | [可溢写堆状态后端](#flink-statebackend-heap-spillable) |
| M10 | 2 | [SQL 客户端](#flink-sql-client)和 [JDBC 风格驱动](#flink-sql-jdbc-driver) |
| M12-Step1 | 2 | [离线状态处理与在线查询](#m12-状态处理与查询) |
| M12-Step2 | 3 | [外部资源、发行版与脚手架](#m12-外部资源发行版与脚手架) |
| M13 | 9 | [测试工具与架构门禁](#m13-测试工具与架构门禁) 2、[文档自动化](#m13-文档自动化) 1、[官方示例与演练](#m13-官方示例与演练) 2、[多层测试](#m13-多层测试) 4 |
| **合计** | **51** | **M12 已签收 42 个，M13 新增 9 个** |

以下按工作区清单中的顺序列出全部 51 个成员。[M13 新增的 9 个 crate](../compatibility/flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖)共有 209 项测试，`flink-connectors` 的 [4 个新增模块](../compatibility/flink-2.0-feature-test-report.md#m13-扩展连接器测试覆盖)另有 59 项单元测试，均已计入[全仓门禁](#m13-全仓门禁)。

| crate | 分层或引入阶段 | Apache Flink 2.0.0 对应模块或能力 | 状态与范围 |
| --- | --- | --- | --- |
| [`rh-common-error`](#rh-common-error) | 基础层 | `flink-core`、`flink-runtime` | 已实现统一错误处理 |
| [`rh-common-config`](#rh-common-config) | 基础层 | `flink-core` | 部分实现，支持 TOML 和点分键 |
| [`rh-common-telemetry`](#rh-common-telemetry) | 基础层 | `flink-metrics/flink-metrics-core`、`flink-runtime` | 部分实现，支持日志、计数器和 Gauge |
| [`rh-common-fs`](#rh-common-fs) | 基础层 | `flink-core` | 已实现本地文件系统 |
| [`flink-core`](#flink-core) | 内核与通信层 | `flink-core`、`flink-core-api`、`flink-runtime` | 已实现核心类型、键组分配和基础序列化 |
| [`flink-rpc`](#flink-rpc) | 内核与通信层 | `flink-rpc/flink-rpc-core`、`flink-runtime` | 已实现本地与 TCP RPC，部分实现心跳管理 |
| [`flink-network`](#flink-network) | 内核与通信层 | `flink-runtime` | 本地与 TCP 流水线数据交换。M9 增加 Blocking / Hybrid Shuffle 和 LZ4 / Zstd 压缩。 |
| [`flink-state`](#flink-state) | 状态后端层 | `flink-runtime`、`flink-core` | 堆内状态、算子状态和检查点存储。M7-Step1 新增按 URI 读写检查点与保存点的接口。 |
| [`flink-state-rocksdb`](#flink-state-rocksdb) | 状态后端层 | `flink-state-backends/flink-statebackend-rocksdb` | 纯 Rust 内嵌存储。M9 增加写缓冲与合并配置、增量 SST 的硬链接暂存和复制回退。 |
| [`flink-state-forst`](#flink-state-forst) | 状态后端层 | `flink-state-backends/flink-statebackend-forst` | 本地异步键控状态。M9 支持配置写批次大小、读写并发和增量检查点。 |
| [`flink-runtime-control`](#flink-runtime-control) | 控制面与流执行层 | `flink-runtime`、`flink-core` | 本地调度、分布式计数作业控制面和原生 `cancel_job` RPC。M7-Step1 补齐 Source V2 与 Sink V2 的检查点回调。M9 增加持久化 Blob、主动心跳与检查点对齐策略。 |
| [`flink-streaming-runtime`](#flink-streaming-runtime) | 控制面与流执行层 | `flink-core`、`flink-runtime` 及其测试代码 | 单输入流任务、事件时间窗口和异步状态调度。M7 新增 Source V2 快照和 Sink V2 两阶段提交算子。M9 接入非对齐检查点的通道状态持久化与回放。 |
| [`flink-cluster`](#flink-cluster) | 集群入口 | `flink-runtime` | 引导与常驻 TCP RPC、REST API v1 和 Web UI。M8 增加作业图加载与提交、原生 `flink-yarn-am`。 |
| [`flink-dstl`](#flink-dstl) | 二期 M4 | 状态变更日志（DSTL） | M4-Step1 已签收，日志读写器和变更日志句柄 |
| [`flink-statebackend-changelog`](#flink-statebackend-changelog) | 二期 M4 | Changelog 状态后端 | M4-Step1 已签收，键控状态包装器与物化配置 |
| [`flink-statebackend-heap-spillable`](#flink-statebackend-heap-spillable) | M9 状态后端 | 可溢写堆键控状态 | 第 35 个 crate，M9 已签收。支持 LRU 溢写、按需载入和冷热数据合并快照。 |
| [`flink-filesystems`](#flink-filesystems) | 二期 M4 | 文件系统与插件 | M4-Step1 提供注册表和本地、内存文件系统。M7-Step1 新增 HDFS、S3 和 OSS。WebHDFS 支持 HTTPS/TLS。 |
| [`flink-formats`](#flink-formats) | 二期 M4 | 数据格式 | M4-Step1 提供 JSON 和 CSV。M7-Step1 新增 Parquet、ORC、Avro 和 Protobuf。M7-Step2 将六种格式绑定到 SQL。 |
| [`flink-runtime-web`](#flink-runtime-web) | 二期 M4 | REST API v1 与 Web UI | M4-Step1 已签收，分布式后端的原生取消随 M5-Step1 签收。M10 增加作业图、反压、火焰图、日志和提交页面。 |
| [`flink-clients`](#flink-clients) | 二期 M4 | REST 客户端与命令行 | M4-Step1 交付作业管理接口。M8 增加 REST 作业图提交与四种部署命令。M10 补齐 `flink run` 的作业包、恢复、部署与状态跟踪。 |
| [`flink-connectors`](#flink-connectors) | 二期 M4 | Source V2、Sink V2 与动态表连接器 | 提供 File、Socket、DataGen、Kafka、HBase、JDBC 和异步维表查找。M13 新增 [Elasticsearch、MongoDB、Pulsar 与 CDC](#m13-扩展连接器与工厂注册)，内置动态表连接器共 11 个标识。 |
| [`flink-libraries`](#flink-libraries) | 二期 M4 | 复杂事件处理（CEP） | M4-Step2 已签收。M10 支持将模式编译为分布式 `JobGraph`。 |
| [`flink-container`](#flink-container) | 二期 M5 | Standalone 会话与应用集群入口 | M8 支持会话 REST 提交和应用模式的 JSON 作业图。 |
| [`flink-kubernetes`](#flink-kubernetes) | 二期 M5 | Native Kubernetes 部署与资源管理 | M8 支持 HTTPS、资源读写、Watch、Pod 自动补建与 Lease 或 ConfigMap 选主。 |
| [`flink-yarn`](#flink-yarn) | 二期 M5 | YARN 部署与资源管理 | M8 支持 RM REST、AMRM 与 NM 网关、认证、原生资源暂存和后台心跳。另支持原生 Hadoop IPC、SASL、凭据编解码和 RM REST HTTPS。 |
| [`flink-table-common`](#flink-table-common) | 三期 M6 | Table 类型、变更行、表结构与 Catalog | M6-Step1 已签收。M7-Step1 新增动态表与格式工厂接口。 |
| [`flink-table-api`](#flink-table-api) | 三期 M6 | 本地有界 Table API | M6-Step1 已签收。M7 支持在 `TableEnvironment` 中注册工厂并通过 SQL 读写动态表。M10 增加目录工厂和 `HiveCatalog`。 |
| [`flink-table-planner`](#flink-table-planner) | 三期 M6 | SQL 解析、计划生成与优化 | M6-Step1 已签收。M10 增加四类流式 Join 的解析、校验与物理计划。 |
| [`flink-table-runtime`](#flink-table-runtime) | 三期 M6 | 二进制行与流式表算子 | M6-Step1 已签收。M10 增加三种双输入 Join 算子和异步维表查找。 |
| [`flink-datastream`](#flink-datastream) | 三期 M6 | DataStream API V2 | M6-Step1 签收本地执行。M10 支持将数据流编译为分布式 `JobGraph`。 |
| [`flink-metrics`](#flink-metrics) | 三期 M6 | 指标注册、快照与报告器 | 支持多报告器、HDR、TDigest 与滑动窗口直方图。 |
| [`flink-sql-gateway`](#flink-sql-gateway) | 三期 M6 | SQL Gateway 会话、异步操作与 REST v2 | M6-Step2 正式签收。M7 签收时，会话默认注册内置格式、连接器和 `'memory'` 表工厂。 |
| [`flink-sql-client`](#flink-sql-client) | M10 | SQL 客户端 | 第 36 个 crate，M10 已签收。支持交互式输入、脚本和三种结果显示模式。 |
| [`flink-sql-jdbc-driver`](#flink-sql-jdbc-driver) | M10 | SQL Gateway 的 JDBC 风格访问接口 | 第 37 个 crate，M10 已签收。支持异步会话、参数绑定、结果分页和元数据。 |
| [`flink-python`](#flink-python) | 三期 M6 | Python UDF 描述、环境准备与通信 | 支持 Worker 进程池、Arrow IPC 向量化 UDF、DataStream 与 Table 绑定。 |
| [`flink-models`](#flink-models) | 三期 M6 | 模型目录与行级推理 | M6-Step2 正式签收 |
| [`flink-state-processing-api`](#flink-state-processing-api) | M12-Step1 | [State Processor API](../libs/state_processor_api.md) | 单 crate 复核 **24/24 通过**。离线读取、初始化和改写本地 Rust-Flink 保存点。 |
| [`flink-queryable-state`](#flink-queryable-state) | M12-Step1 | [Queryable State](../ops/state/queryable_state.md) | 单 crate 复核 **44/44 通过**。多个客户端通过 Tokio TCP 并发点查已注册的值状态和映射状态。 |
| [`flink-external-resources`](#flink-external-resources) | M12-Step2 | [External Resources](../deployment/advanced/external_resources.md) | 单 crate 复核 **20/20 通过**。发现 GPU 等设备，按任务槽校验配额并向算子提供资源句柄。 |
| [`flink-dist`](#flink-dist) | M12-Step2 | [发行版组装与打包](../try-flink/local_installation.md#发行版打包与本地启停flink-dist) | 单 crate 复核 **23/23 通过**。生成发行目录和启动脚本，打包、解压及校验 `.tar.gz` 归档。 |
| [`flink-quickstart`](#flink-quickstart) | M12-Step2 | [作业工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart) | 单 crate 复核 **18/18 通过**。预览和生成 `DataStreamV2` 或 `TableSql` 独立 Rust 工程。 |
| [`flink-test-utils`](#flink-test-utils) | M13 · L1 | 共享测试工具 | 提供手动时钟、异步同步器、端口租约、临时目录、故障注入和小型集群测试环境。 |
| [`flink-architecture-tests`](#flink-architecture-tests) | M13 · L1 | 架构规则测试 | 解析工作区清单，检查七层依赖图、基础测试工具隔离和源码命名。 |
| [`flink-docs`](#flink-docs) | M13 · L4 | 配置与工厂文档生成 | 从工厂注册表生成 Markdown 和 JSON，核对生成文件与仓库中的参考页。 |
| [`flink-examples`](#flink-examples) | M13 · L6 | 官方流处理示例 | 6 个可独立运行的示例覆盖词频、窗口、事件时间、双流连接、CEP 和状态机。 |
| [`flink-walkthroughs`](#flink-walkthroughs) | M13 · L6 | 官方入门演练 | 用 DataStream、Table API 和流式 SQL 分别完成欺诈检测、小时消费报表和服务指标聚合。 |
| [`flink-fs-tests`](#flink-fs-tests) | M13 · L6 | 文件系统一致性测试 | 在本地、内存及模拟 WebHDFS、S3、OSS 服务上验证读写、重命名、并发和故障恢复。 |
| [`flink-yarn-tests`](#flink-yarn-tests) | M13 · L6 | YARN 协议测试 | 用本地协议对端验证 Hadoop IPC、SASL、委派令牌、HTTPS 和双向 TLS。 |
| [`flink-tests`](#flink-tests) | M13 · L6 | 核心集成测试 | 联合验证状态恢复、集群故障转移、网络与 RPC、事件时间、DataStream 和 Table / SQL。 |
| [`flink-end-to-end-tests`](#flink-end-to-end-tests) | M13 · L6 | 端到端测试 | 通过公开接口验证多作业与保存点、SQL 访问、连接器与格式、发行包和工程生成。 |
| [`flink-it`](#flink-it) | 集成测试 | 进程管理、故障注入和跨 crate 测试 | M7 覆盖远端存储、SQL 与 Kafka 故障恢复。M8 覆盖集群协议、部署与作业图。M9 覆盖 Blob、主动心跳、压缩、批处理 Shuffle、非对齐恢复与可溢写堆。M10 覆盖 Join、目录、SQL 客户端与驱动、分布式作业图恢复、CLI 和 Web UI。M11 覆盖指标、Python、WebHDFS 和原生 YARN。[M12 端到端验收](#m12-端到端验收) **5/5 通过**，覆盖保存点改写与恢复、TCP 点查、外部资源配额、会话集群启停和工程生成。`IntegrationHarness` 仅 Trait 占位。 |

下文按分层与里程碑介绍各成员。Apache Flink 包路径从 `org/apache/flink/` 开始。工作区直接依赖与开发依赖分别取自各 crate 的 `[dependencies]` 和 `[dev-dependencies]`。公开模块按 `pub mod` 列出。部分 crate 还通过 `pub use` 在根模块重新导出内部模块的公开类型。

## 基础层

### rh-common-error

路径 `crates/rh-common-error` · [源码入口](../../crates/rh-common-error/src/lib.rs) · [依赖清单](../../crates/rh-common-error/Cargo.toml)

- **Flink 对应模块**　`flink-core` 的 `util/FlinkException.java` 和 `util/FlinkRuntimeException.java`，`flink-runtime` 的 `runtime/checkpoint`。
- **工作区直接依赖**　无。
- **公开模块**　无，公共类型定义在 crate 根。

`RhError` 用 `ErrorCode` 和消息描述错误。`Result<T>` 是 `std::result::Result<T, RhError>` 的别名。通过 `From<std::io::Error>` 转换的错误保留原始错误来源，错误码为 `ErrorCode::Io`。

### rh-common-config

路径 `crates/rh-common-config` · [源码入口](../../crates/rh-common-config/src/lib.rs) · [依赖清单](../../crates/rh-common-config/Cargo.toml)

- **Flink 对应模块**　`flink-core` 的 `configuration`。
- **工作区直接依赖**　`rh-common-error`。
- **公开模块**　无，`Configuration` 定义在 crate 根。

`Configuration::load_toml` 从文件加载配置，`Configuration::from_toml` 解析文本。嵌套表展开为点分键，展开后重名的键会导致配置错误。可用 `set` 写入值，用 `get_string` 读取字符串。`get_u64`、`get_usize` 和 `get_bool` 对缺失键返回 `Ok(None)`，解析失败时返回错误，错误码为 `ErrorCode::Config`。

配置项的默认值由调用方指定。集群入口实际读取的键见[配置参考](../deployment/config.md)。

### rh-common-telemetry

路径 `crates/rh-common-telemetry` · [源码入口](../../crates/rh-common-telemetry/src/lib.rs) · [依赖清单](../../crates/rh-common-telemetry/Cargo.toml)

- **Flink 对应模块**　`flink-metrics/flink-metrics-core` 的 `metrics`，`flink-runtime` 的 `runtime/metrics`。
- **工作区直接依赖**　`rh-common-error`。
- **公开模块**　无，日志函数和指标接口定义在 crate 根。

`init_logging` 优先使用 `RUST_LOG`，未设置时使用调用方传入的过滤条件。`AtomicI64` 实现了 `Counter`，满足 `Fn() -> T + Send + Sync` 的闭包实现了 `Gauge<T>`。`Metric` 枚举可包装计数器、Gauge 和直方图。

`MetricRegistry` 定义指标注册与注销接口，三期的 [`MetricsRegistry`](#flink-metrics) 已提供实现。`Histogram` 定义采样、计数和分位数查询接口，具体实现见 [`flink-metrics` 的直方图](../ops/metrics.md#生产级直方图m11)。

### rh-common-fs

路径 `crates/rh-common-fs` · [源码入口](../../crates/rh-common-fs/src/lib.rs) · [依赖清单](../../crates/rh-common-fs/Cargo.toml)

- **Flink 对应模块**　`flink-core` 的 `core/fs` 和 `core/fs/local`。
- **工作区直接依赖**　`rh-common-error`。
- **公开模块**　无，路径、流和文件系统接口定义在 crate 根。

`LocalFileSystem` 实现 `FileSystem`，通过 `FsPath` 访问本地路径和绝对 `file://` 路径，拒绝其他 URI 方案。`std::fs::File` 实现了 `FsDataInputStream` 和 `FsDataOutputStream`。`atomic_write` 和 `write_atomically` 先写入同目录的临时文件，同步成功后再重命名，以原子方式替换目标文件。

## 内核与通信层

### flink-core

路径 `crates/flink-core` · [源码入口](../../crates/flink-core/src/lib.rs) · [依赖清单](../../crates/flink-core/Cargo.toml)

- **Flink 对应模块**　`flink-core` 和 `flink-core-api` 的 `api/common/state` 与 `api/common/state/v2`，`flink-core` 的 `api/common/typeutils`、`core/memory`、`types` 和 `util`，以及 `flink-runtime` 的作业图、执行图、键组、网络缓冲区和流记录相关包。
- **工作区直接依赖**　`rh-common-error`。
- **公开模块**　`ids`、`key_group`、`memory`、`serialization`、`state`、`stream`。其中 `state` 公开 `v1` 和 `v2`。

| 接口与类型 | 行为 |
| --- | --- |
| `JobID`、`OperatorID`、`ExecutionAttemptID`、`ResourceID` | 分别标识作业、算子、执行尝试和资源。 |
| [`JavaHashCode` 和 `KeyGroupRangeAssignment`](../../crates/flink-core/src/key_group.rs) | `i32`、`i64`、`str` 和 `String` 实现了 `JavaHashCode`。分配器用 `murmur_hash` 计算键组，再按闭区间 `KeyGroupRange` 分配给子任务。 |
| `TypeSerializer<T>` | `IntSerializer` 和 `LongSerializer` 使用大端序，`BytesSerializer` 写入长度前缀，`StringSerializer` 对 UTF-16 码元作变长编码。 |
| `MemorySegment`、`Buffer`、`BufferRecycler` | 克隆和切片共享内存段。最后一个引用释放时，回收器收到完整内存段。 |
| `StreamRecord<T>`、`Watermark`、`WatermarkStatus` | 表示带可选时间戳的记录、水位线和活跃或空闲状态。 |
| [`StateDescriptor`](../../crates/flink-core/src/state.rs) | `state::v1` 和 `state::v2` 分别提供值、列表、映射、归约和聚合状态描述符。V2 异步接口使用 `StateFuture` 和 `StateIterator`。 |

**当前限制**　描述符可以记录 `ttl`，当前工作区的状态后端尚未据此自动清理过期状态。

### flink-rpc

路径 `crates/flink-rpc` · [源码入口](../../crates/flink-rpc/src/lib.rs) · [依赖清单](../../crates/flink-rpc/Cargo.toml)

- **Flink 对应模块**　`flink-rpc/flink-rpc-core` 的 `runtime/rpc`，`flink-runtime` 的 `runtime/heartbeat`。
- **工作区直接依赖**　`flink-core`、`rh-common-error`。
- **公开模块**　无。`executor`、`heartbeat`、`service` 和 [`tcp`](../../crates/flink-rpc/src/tcp/mod.rs) 均为内部模块，公开类型从 crate 根导出。

`LocalRpcService` 和 `TcpRpcService` 实现 `RpcService`。本地服务用 `LocalGatewayRegistry` 按类型查找网关。TCP 服务通过 `TcpRpcGateway` 复用连接，按请求 ID 匹配响应。`FencedTcpRpcGateway` 实现 `FencedRpcGateway`，在握手和后续请求中携带令牌。对端异常断连时，在途和排队中的调用会快速返回错误。

`MailboxMainThreadExecutor` 与 `TokioMainThreadExecutor` 实现 `MainThreadExecutor`。`DefaultHeartbeatManager` 实现 `HeartbeatManager` 和 `HeartbeatTarget`，被动记录并响应受监控目标的心跳。分布式执行器的超时检测由 `DistributedResourceManager` 负责。

**仅 Trait 占位**　`FencedRpcEndpoint` 尚无实现类型。TCP 服务通过 `register_fenced_handler` 为处理函数启用令牌校验。

### flink-network

路径 `crates/flink-network` · [源码入口](../../crates/flink-network/src/lib.rs) · [依赖清单](../../crates/flink-network/Cargo.toml)

- **Flink 对应模块**　`flink-runtime` 的 `runtime/io/network`、`runtime/shuffle`、`runtime/blob`、`runtime/checkpoint` 和 `runtime/checkpoint/channel`。
- **工作区直接依赖**　`flink-core`、`rh-common-error`。
- **公开模块**　`buffer`、`checkpoint`、`codec`、[`compression`](../../crates/flink-network/src/compression/mod.rs)、[`partition`](../../crates/flink-network/src/partition/mod.rs)、`shuffle`、[`tcp`](../../crates/flink-network/src/tcp/mod.rs)。

| 接口 | 实现与用途 |
| --- | --- |
| `NetworkBufferPool`、`BufferPool` | `DefaultNetworkBufferPool` 提供内存段，`LocalBufferPool` 管理各自的预留量与容量上限。 |
| `ResultPartitionWriter`、`InputChannel`、`IndexedInputGate` | `PipelinedResultPartition` 写入子分区。`SingleInputGate` 汇集 `LocalInputChannel` 或 `RemoteInputChannel` 上的数据与事件。 |
| `ShuffleMaster`、`ShuffleEnvironment` | 本地实现为 `LocalShuffleMaster` 和 `LocalShuffleEnvironment`。TCP 实现为 `TcpShuffleMaster` 和 `TcpShuffleEnvironment`，每个请求的子分区独立维护连接和 Credit。 |
| `BlobService` | `InMemoryBlobService` 按作业隔离内存中的数据，关闭时清空。 |

`StreamElementSerializer` 和 `EventSerializer` 分别编解码流元素与网络事件。TCP Shuffle 通过 Credit 实施反压，只接受流水线分区，部署时需要能解析生产者地址。持久化 Blob 由 [`flink-runtime-control`](#flink-runtime-control) 提供。

**M9 全阶段正式签收**　[批处理 Shuffle](../ops/batch/batch_shuffle.md) 的分区实现可独立构造。两类分区都实现 `ResultPartitionWriter`，均可对写入本地文件的数据缓冲区启用压缩。

| 模块 | 公开接口与行为 |
| --- | --- |
| [`partition::bounded_data`](../../crates/flink-network/src/partition/bounded_data.rs) | `FileChannelBoundedData` 为每个子分区维护 `.data` 与 `.index` 文件。`BoundedDataReader` 支持顺序读和按缓冲区下标读取，校验索引和数据的 CRC32。 |
| [`partition::bounded_blocking_subpartition`](../../crates/flink-network/src/partition/bounded_blocking_subpartition.rs) | `BoundedBlockingResultPartition` 管理多个 `BoundedBlockingSubpartition`。调用 `finish()` 后可通过 `create_view` 并发重读。保留文件时可用 `open_existing` 重开，`try_release` 删除文件并报告错误。 |
| [`partition::hybrid`](../../crates/flink-network/src/partition/hybrid/mod.rs) | `HsResultPartition` 通过 `HsMemoryDataManager` 和 `HsFileDataManager` 管理内存与文件。`HsSubpartitionView` 在生产期间即可读取。`HybridShuffleConfig` 指定预算与 `HybridSpillingStrategy`，`Full` 逐块落盘，`Selective` 按需溢写。全程未溢写时，需直接用 `finish_persistent()` 结束写入才能重开。 |
| [`compression`](../../crates/flink-network/src/compression/mod.rs) | `BufferCompressor` 和 `BufferDecompressor` 支持 `CompressionCodec::Lz4` 与 `CompressionCodec::Zstd`。事件不压缩，压缩后未变小或节省比例低于 `min_compression_ratio` 时保留原数据。解码时校验长度与 CRC32。 |

[`TcpShuffleEnvironment::bind_with_compression`](../../crates/flink-network/src/tcp/environment.rs) 接受 `CompressionConfig`，普通 `bind` 使用 `CompressionCodec::None`。`compression_stats()` 返回 `CompressionStats`，按实际写完的响应统计字节数。压缩不改变 Credit 对内存段的计数。

**M3 已签收**　Unaligned Checkpoint 的在途缓冲快照接口按队列采样。[`TcpShuffleEnvironment::snapshot_inflight_buffers`](../../crates/flink-network/src/tcp/environment.rs) 按 `TcpChannelId` 将输入和输出队列中的数据缓冲区复制到 `TcpInflightBuffers`，`restore_inflight_buffers` 将其恢复到已部署的通道。[`TcpInflightBuffers::encode` 和 `decode`](../../crates/flink-network/src/tcp/inflight.rs) 按逻辑通道顺序编解码，保留通道内的缓冲区顺序，并通过 CRC32 校验快照。调用方仍需在屏障处协调跨连接的一致性。

[`flink_network::ChannelStatePersister`](../../crates/flink-network/src/checkpoint.rs) 定义输入通道状态持久化接口。M9 的实现类型为 [`flink_streaming_runtime::channel::ChannelStatePersister`](../../crates/flink-streaming-runtime/src/channel/channel_state_persister.rs)。

## 状态后端层

### flink-state

路径 `crates/flink-state` · [源码入口](../../crates/flink-state/src/lib.rs) · [依赖清单](../../crates/flink-state/Cargo.toml)

- **Flink 对应模块**　`flink-runtime` 的 `runtime/state`、`runtime/checkpoint`、`runtime/checkpoint/channel`、`runtime/memory` 和 `runtime/asyncprocessing`，`flink-core` 的 `api/common/state`。
- **工作区直接依赖**　`flink-core`、`flink-filesystems`、`flink-network`、`rh-common-error`、`rh-common-fs`。
- **公开模块**　`asyncprocessing`、`backend`、`checkpoint_store`、[`filesystem`](../../crates/flink-state/src/filesystem/mod.rs)、`handles`、`hashmap`、`memory`、`operator`、`rescale`（M3 已签收）、`snapshot`、`storage`。

| 职责 | 公开接口与实现 |
| --- | --- |
| 键控状态 | `HashMapStateBackend` 通过 `StateBackend` 接口创建 `HashMapKeyedStateBackend`。后者实现 `KeyedStateBackend`，在内存中维护值、列表、映射、归约和聚合状态。 |
| 算子状态 | `DefaultOperatorStateBackend` 实现 `OperatorStateBackend`，提供列表、联合列表和广播状态。 |
| 快照与恢复 | `SnapshotStrategy` 将快照分成同步准备和异步写出两步。`TaskStateSnapshot` 按算子标识和键组范围筛选状态。`KeyGroupsStateHandle` 和 `IncrementalRemoteKeyedStateHandle` 分别为全量和增量快照实现 `KeyedStateHandle`。 |
| 文件系统存储 | `FsCheckpointStorageAccess` 和 `FsCheckpointStreamFactory` 分别实现 `CheckpointStorageAccess` 和 `CheckpointStreamFactory`。[`FsCompletedCheckpointStore`](../../crates/flink-state/src/checkpoint_store.rs) 管理单个作业的已完成检查点、元数据和保留数量。 |
| 内存与异步请求 | `MemoryManager` 管理内存预留。`StateRequestBuffer` 保存可执行和等待中的请求，`KeyAccountingUnit` 管理键的占用，`EpochManager` 按顺序报告已完成的处理阶段。 |

**M7-Step1 正式签收（47/47 通过）**　`src/filesystem/` 通过 [`mod.rs`](../../crates/flink-state/src/filesystem/mod.rs) 导出 [`FsCheckpointStorage`](../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 和 [`FsStateOutputStream`](../../crates/flink-state/src/filesystem/fs_state_output_stream.rs)。`FsCheckpointStorage::new` 接收 `Arc<flink_filesystems::FileSystemRegistry>`，`create_access` 返回 `FsCheckpointStorageAccess`。检查点和保存点可使用 `mem://`、`file://` 以及已注册的 `hdfs://`、`s3://`、`s3a://` 和 `oss://` URI。

状态输出流成功关闭时，超过内联阈值的状态通过 `write_atomic` 发布。`FsCheckpointStorageLocation::finalize_checkpoint` 随后发布 `_metadata`。`FsCheckpointStorage::restore_checkpoint` 接受目录或 `_metadata` 的 URI，按句柄读取状态，校验文件长度和自动生成的文件名中的 CRC32。示例见[与检查点存储集成](../deployment/filesystems/overview.md#与检查点存储集成)。

| M3 已签收 | 当前接口与限制 |
| --- | --- |
| Savepoint 独立持久化 | [`FsCompletedCheckpointStore::save_savepoint`](../../crates/flink-state/src/checkpoint_store/savepoint.rs) 将 Savepoint 写入独立目录，不写入检查点索引 `_index`。`checkpoint_store` 从私有模块 `savepoint` 重新导出 `load_savepoint` 和 `dispose_savepoint`。前者从指定目录加载 Savepoint，后者校验 Savepoint 后删除整个目录。 |
| Rescale 契约 | [`rescale::rescale_operator_states`](../../crates/flink-state/src/rescale.rs) 在最大并行度不变时，按各算子的目标并行度重新分配键控状态和算子状态。若某个算子含有在途通道状态，则不能改变该算子的并行度。 |

**M9 已签收**　[`ChannelStateWriter`](../../crates/flink-state/src/snapshot.rs) 由 [`flink-streaming-runtime`](#flink-streaming-runtime) 的 `ChannelStateWriterImpl` 实现。`ChannelStateWriteResult` 分别返回输入通道的 `InputChannelStateHandle` 和输出子分区的 `ResultSubpartitionStateHandle`。

### flink-state-rocksdb

路径 `crates/flink-state-rocksdb` · [源码入口](../../crates/flink-state-rocksdb/src/lib.rs) · [依赖清单](../../crates/flink-state-rocksdb/Cargo.toml)

- **Flink 对应模块**　`flink-state-backends/flink-statebackend-rocksdb` 的 `state/rocksdb/EmbeddedRocksDBStateBackend.java`。
- **工作区直接依赖**　`flink-core`、`flink-state`、`rh-common-error`、`rh-common-fs`。
- **公开模块**　无。crate 根重新导出 `EmbeddedRocksDBFactory`、`LocalRocksDBKeyedStateBackend`、`RocksDBConfigurableOptions`、`CompactionStyle`、`RocksDBTuning` 和 `RocksDBStats`。

`RocksDBStateBackend` 实现 `StateBackend`。默认工厂 `EmbeddedRocksDBFactory` 实现 `RocksDBFactory`，创建同步的 `LocalRocksDBKeyedStateBackend`。后者实现了 `KeyedStateBackend`、`SnapshotStrategy` 和 `CheckpointListener`。默认写出全量快照。将 `RocksDBOptions` 的 `incremental_checkpoints` 设为 `true` 后，增量检查点可复用已确认的 SST 文件。

**M3 已签收**　`RocksDBStateBackend::restore_savepoint_shard` 按目标子任务的键组范围恢复[保存点](../ops/state/savepoints.md)。全量键组句柄与目标范围的交集必须恰好覆盖该范围，不能有缺失或重叠。

**M9 已签收**　[`RocksDBConfigurableOptions::from_config`](../../crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs) 解析 `state.backend.rocksdb.*` 和 `execution.checkpointing.incremental`。将结果传给 `RocksDBStateBackend::embedded(options).with_configurable_options(config)`，可以设置写缓冲、L0 合并触发文件数和目标段大小。增量快照只暂存尚未确认的 SST，默认优先使用[硬链接](../../crates/flink-state-rocksdb/src/database/staging.rs)，禁用或创建失败时改用复制。[M9 测试](../../crates/flink-state-rocksdb/tests/m9/mod.rs)覆盖暂存清理、合并、文件复用与全量快照。

> **注意：** 当前存储为纯 Rust 内嵌实现，SST 和 `MANIFEST` 使用该 crate 自己的格式。`rocksdb-native` 是预留空特性，启用它不会加载原生 RocksDB。

### flink-state-forst

路径 `crates/flink-state-forst` · [源码入口](../../crates/flink-state-forst/src/lib.rs) · [依赖清单](../../crates/flink-state-forst/Cargo.toml)

- **Flink 对应模块**　`flink-state-backends/flink-statebackend-forst` 的 `state/forst` 和 `state/forst/fs`。
- **工作区直接依赖**　`flink-core`、`flink-state`、`rh-common-error`、`rh-common-fs`。
- **公开模块**　无。crate 根重新导出 `LocalForStFactory`、`LocalForStKeyedStateBackend`、`LocalForStDatabase`、`ForStConfigurableOptions`、`ForStCompactionStyle`、`ForStTuning` 和 `ForStStats`。

`ForStStateBackend` 实现 `AsyncStateBackend`，通过 `ForStFactory` 创建键控状态后端。内置的 `LocalForStFactory` 返回 `LocalForStKeyedStateBackend`，后者实现 `AsyncKeyedStateBackend` 和 `ForStKeyedStateBackend`，提供 V2 状态视图。默认使用全量快照，可通过 `with_incremental_checkpoints(true)` 启用增量检查点。

**M3 已签收**　`ForStStateBackend::restore_savepoint_shard` 在创建异步后端前校验全量键组句柄。调整并行度后，每个子任务只恢复分配给它的键组。

`ForStStateRequestClassifier` 实现 `StateRequestContainer`，按读取、写入和迭代分类并保留批次内的请求顺序。`ForStStateExecutor` 实现 `StateExecutor`，将请求交给实现 `ForStDatabase` 的 `LocalForStDatabase` 执行。

**M9 已签收**　[`ForStConfigurableOptions::from_config`](../../crates/flink-state-forst/src/forst_configurable_options.rs) 解析 `state.backend.forst.*` 和 `execution.checkpointing.incremental`。在使用 `LocalForStFactory` 的后端上调用 `with_configurable_options`，可选择分段存储并配置写批次字节上限。[批次调度](../../crates/flink-state-forst/src/database/dispatch.rs)分别限制纯读批次和含写批次的并发数，混合批次保留提交顺序。

增量检查点只复用已确认的段。检查点被淘汰时，所有者可调用 [`LocalForStKeyedStateBackend::subsume_checkpoint`](../../crates/flink-state-forst/src/backend.rs) 释放引用。`cleanup_expired_files` 清理无引用文件，远端清理仅覆盖本库创建的文件。验证用例见 [M9 测试](../../crates/flink-state-forst/tests/m9/mod.rs)。

**当前限制**　内置数据库在本地运行。`ForStStorage` 通过调用方传入的 `FileSystem` 访问远端路径，`LocalFileSystem` 只处理本地路径。缓存容量和预留空间参数只做校验，未实现远端主存储的按需读取和本地缓存淘汰。详见 [RocksDB 与 ForSt 状态后端的演进](../adr/M9-ROCKSDB-FORST-EVOLUTION.md)。

## 控制面与流执行层

### flink-runtime-control

路径 `crates/flink-runtime-control` · [源码入口](../../crates/flink-runtime-control/src/lib.rs) · [依赖清单](../../crates/flink-runtime-control/Cargo.toml)

- **Flink 对应模块**　`flink-runtime` 的 `runtime/blob`、`runtime/heartbeat`、`runtime/jobgraph`、`runtime/executiongraph`、`runtime/scheduler/strategy`、`runtime/deployment`、`runtime/checkpoint`、`runtime/jobmaster`、`runtime/resourcemanager`、`runtime/taskexecutor`、`runtime/dispatcher` 及高可用相关包，`flink-core` 的 `api/common/JobStatus.java`。
- **工作区直接依赖**　`flink-core`、`flink-filesystems`、`flink-network`、`flink-rpc`、`flink-state`、`flink-streaming-runtime`、`rh-common-error`、`rh-common-fs`。
- **公开模块**　[`blob`](../../crates/flink-runtime-control/src/blob/mod.rs)、[`checkpoint`](../../crates/flink-runtime-control/src/checkpoint/mod.rs)、`distributed`、`execution_graph`、`failover`、`gateway`、`graph`、[`heartbeat`](../../crates/flink-runtime-control/src/heartbeat/mod.rs)、`leadership`、`local`。

#### 持久化 Blob 与主动心跳

**M9 全阶段正式签收**　`blob` 和 `heartbeat` 的主要类型均从 crate 根重新导出。[配置参考](../deployment/config.md#m9-组件配置)列出了构造参数和常驻进程的默认行为。

| 模块 | 公开接口与行为 |
| --- | --- |
| [`blob::blob_key`](../../crates/flink-runtime-control/src/blob/blob_key.rs) | `BlobKey` 记录类型、SHA-256 摘要和随机值。`PermanentBlobKey` 必须与作业关联，`TransientBlobKey` 也可用于无作业的命名空间。 |
| [`blob::blob_store`](../../crates/flink-runtime-control/src/blob/blob_store.rs) | `BlobStore` 定义 `put`、`get`、`delete`、`delete_all`。`BlobStoreService` 增加 `cleanup_all` 和 `close`。[`FileSystemBlobStore`](../../crates/flink-runtime-control/src/blob/file_system_blob_store.rs) 通过 `FileSystemRegistry` 解析 URI。另有 `InMemoryBlobStore` 和不保留后端副本的 `VoidBlobStore`。 |
| [`blob::blob_server`](../../crates/flink-runtime-control/src/blob/blob_server.rs) | `BlobServer::new` 接受 `BlobServerConfig` 和存储服务。`put_job_graph`、`get_job_graph` 读写作业图，`get_bytes`、`get_file` 返回字节或文件句柄。缓存按字节数和条目数执行 LRU 淘汰，`cleanup_job` 按作业清理缓存和存储。 |
| [`heartbeat::heartbeat_services`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_services.rs) | `HeartbeatServicesImpl` 通过 `HeartbeatServices` 创建接收端 `HeartbeatManagerImpl` 或主动发送端 `HeartbeatManagerSenderImpl`。连续 RPC 失败阈值设为 `FAILED_RPC_DETECTION_DISABLED`（-1）时，心跳超时检测仍生效。 |
| [`heartbeat::heartbeat_manager_impl`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_manager_impl.rs) | `HeartbeatManagerSenderImpl<I, O>` 是 `HeartbeatManagerImpl<I, O, true>` 的别名。每个目标最多有一个在途请求。[`HeartbeatMonitorImpl`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_monitor.rs) 独立检测超时与连续 RPC 失败，通过 `HeartbeatListener` 通知调用方。 |

#### 执行图、调度与检查点

`DefaultExecutionGraphBuilder` 将 `JobGraph` 展开为 `DefaultExecutionGraph`，后者实现 `ExecutionGraph` 和 `SchedulingTopology`。[`LocalExecutionScheduler`](../../crates/flink-runtime-control/src/local.rs) 在调用线程上协作调度数据源、单输入任务和输出端。`RestartPipelinedRegionFailoverStrategy` 实现 `FailoverStrategy` 和 `PipelinedRegionFailoverStrategy`，计算受故障影响的任务集合。本地调度器在任务失败时返回错误，不会自动重启这些任务。

`src/checkpoint/` 中的 [`DefaultCheckpointCoordinator`](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 实现 `CheckpointCoordinator`，用 [`PendingCheckpoint`](../../crates/flink-runtime-control/src/checkpoint/pending_checkpoint.rs) 收集执行尝试的确认。[`StandaloneCheckpointIDCounter`](../../crates/flink-runtime-control/src/checkpoint/checkpoint_id_counter.rs) 实现 `CheckpointIDCounter`。协调器通过 [`CompletedCheckpointStore`](../../crates/flink-runtime-control/src/checkpoint/completed_checkpoint_store.rs) 访问内存中的 `StandaloneCompletedCheckpointStore` 或文件系统中的 `FsCompletedCheckpointStore`。

**M7-Step1 正式签收（42/42 通过）**　`DefaultCheckpointCoordinator` 提供以下检查点回调和两阶段提交接口。

- **Source V2**　通过 `register_operator_coordinator` 注册 [`OperatorCoordinator`](../../crates/flink-runtime-control/src/checkpoint/operator_coordinator.rs)。`checkpoint_coordinator` 保存协调状态，`notify_checkpoint_complete` 和 `notify_checkpoint_aborted` 分别通知检查点完成和中止，`reset_to_checkpoint` 恢复协调状态。
- **Sink V2**　通过 `register_committer` 注册 [`Committer`](../../crates/flink-runtime-control/src/checkpoint/committer.rs)，在任务确认前调用 `stage_committables` 登记待提交事务。检查点持久化后，内部 [`CommitterOperator`](../../crates/flink-runtime-control/src/checkpoint/committer_operator.rs) 收到 `notify_checkpoint_complete` 通知，按检查点顺序调用 `Committer::commit`。检查点中止时，`abort_pending` 只回滚尚未提交的事务。

**M3 已签收**　协调器和 `DistributedClusterClient` 都提供 `trigger_savepoint` 和 `stop_with_savepoint`。前者在保存后继续运行作业，后者在保存点持久化并确认后停止任务。

**M9 已签收**　`CheckpointCoordinatorConfig.alignment` 使用 [`CheckpointAlignment`](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs)。普通检查点默认 `Aligned`，可选 `Unaligned` 或 `AlignedWithTimeout(Duration)`。对齐超时时间为零时直接使用非对齐模式。保存点始终使用 `BarrierOptions::Aligned`。

#### 分布式计数作业

[`distributed`](../../crates/flink-runtime-control/src/distributed.rs) 已由 crate 根公开导出，并接入 `flink-cluster` 的常驻模式。

| 公开类型 | 用途 |
| --- | --- |
| `ClusterLeaders` | `discover` 从 JobManager 获取资源管理器和 JobMaster 的 RPC 地址及会话标识。 |
| `DistributedResourceManager` | 管理执行器注册、心跳超时和槽位分配。`RegisteredTaskExecutor` 描述注册信息和可用槽位，`SlotAssignment` 描述一次槽位分配。 |
| `DistributedJobMaster` | `start` 接收单个作业的检查点存储，`start_with_store_factory` 按作业创建独立存储。负责部署、检查点协调和故障恢复。 |
| `DistributedTaskExecutor` | 向资源管理器注册并发送心跳，执行计数任务，保存和恢复计数位置与累计值。 |
| `DistributedClusterClient` | 通过 `connect` 建立连接，用 `list_task_executors` 查看执行器，用 `submit_job` 提交作业，用 `trigger_checkpoint` 触发检查点，用 `query_job_status` 获取 `DistributedJobReport`。 |

**M9 已签收**　`DistributedResourceManager::start_with_heartbeat_services` 启用主动探测。资源管理器在心跳超时或目标不可达时摘除执行器，并通知 JobMaster 丢失的槽位分配。`DistributedClusterClient::task_executor_heartbeat` 可查询最近一次收到的 `TaskExecutorHeartbeatPayload`。常驻集群入口调用 `DistributedResourceManager::start`，默认由执行器发送心跳。

**M5-Step1 已签收**　`DistributedClusterClient::cancel_job` 调用 JobMaster 的原生 `cancel_job` RPC。JobMaster 中止在途检查点，等待 TaskManager 确认任务取消，然后向 ResourceManager 归还任务槽（Slot），将执行图置为 `JobStatus::Canceled`。此操作不创建保存点。`CancelJobError::NotFound` 表示作业不存在，`CancelJobError::Operation` 表示操作失败。

`DistributedApplication` 指定底层分布式作业图与保存点恢复选项。`counter_vertex` 校验图中只有一个无输入输出边的计数顶点。[`flink-cluster`](#flink-cluster) 保留应用的多顶点作业图，通过 `JobGraphExecution::distributed_application` 将源进度交给底层计数任务管理。

> **M2 已签收**　`submit_job` 只接收 `DistributedJobSpec`，其中包含 `job_id`、`name`、`parallelism`、`target_count` 和 `step_delay_ms`。每个子任务独立累加从 1 到 `target_count` 的整数。提交 JSON 作业图请使用 [REST 客户端](#flink-clients)。

#### 网关与高可用接口

| 接口 | 状态 | 说明 |
| --- | --- | --- |
| [`TaskExecutorGateway`](../../crates/flink-runtime-control/src/gateway.rs) | 已实现 | `distributed.rs` 中的私有类型 `TcpTaskExecutorGateway` 通过 `TcpRpcGateway` 调用远端 TaskExecutor，支持部署、取消计数任务以及触发、确认和中止检查点。另有测试用实现。 |
| `JobMasterGateway`、`ResourceManagerGateway`、`DispatcherGateway` | 仅 Trait 占位 | 分布式组件直接向 TCP RPC 服务注册处理函数，尚无实现这三个 Trait 的类型。 |
| [`LeaderElection`、`LeaderElectionService`、`LeaderRetrievalService`](../../crates/flink-runtime-control/src/leadership.rs) | 仅 Trait 占位 | `ClusterLeaders::discover` 查询当前端点和会话，不执行领导者选举。 |

### flink-streaming-runtime

路径 `crates/flink-streaming-runtime` · [源码入口](../../crates/flink-streaming-runtime/src/lib.rs) · [依赖清单](../../crates/flink-streaming-runtime/Cargo.toml)

- **Flink 对应模块**　`flink-core` 的 `api/common/operators`，`flink-runtime` 的 `streaming/api`、`streaming/api/operators`、`streaming/runtime/tasks`、`streaming/runtime/tasks/mailbox`、`streaming/runtime/io/checkpointing`、`runtime/checkpoint/channel` 和 `runtime/asyncprocessing`，以及测试代码中的 `streaming/runtime/tasks` 与 `streaming/util`。
- **工作区直接依赖**　`flink-core`、`flink-network`、`flink-state`、`rh-common-error`、`rh-common-fs`、`flink-connectors`。
- **公开模块**　`async_execution`、`barrier`、[`channel`](../../crates/flink-streaming-runtime/src/channel/mod.rs)、`keyed`、`mailbox`、`operator`、[`operators`](../../crates/flink-streaming-runtime/src/operators/mod.rs)、`task`、`time`、`watermark`、`watermark_alignment`（M3 已签收）、`window`。

| 职责 | 公开接口与实现 |
| --- | --- |
| 流任务与邮箱 | `OneInputStreamTask` 实现 `StreamTask`。它通过 `MailboxProcessor` 驱动输入处理和邮件执行，也可以由调度器调用 `process_input` 逐个处理输入事件。 |
| 算子和定时器 | `DefaultKeyedProcessOperator` 实现 `KeyedProcessOperator`。`InternalTimerService` 实现 `TimerService`，管理事件时间与处理时间定时器。`StreamOperatorTestHarness` 用于独立测试算子。 |
| 水位线与窗口 | `StatusWatermarkValve` 合并多通道的水位线和活跃状态。`WindowOperator` 实现 `OneInputStreamOperator`，支持滚动和滑动事件时间窗口。 |
| 检查点屏障 | `SingleCheckpointBarrierHandler` 实现 `CheckpointBarrierHandler`，生成阻塞通道、触发快照和恢复消费等动作。`CheckpointedInputGate` 将这些动作应用到输入处理流程。 |
| Source V2 | [`SourceOperator`](../../crates/flink-streaming-runtime/src/operators/source_operator.rs) 通过 `poll_next` 读取记录。`snapshot_state` 将枚举器状态和读取器分片保存到 `SourceSnapshot`，`restore_state` 恢复分片分配与读取位置。 |
| Sink V2 写入 | [`SinkWriterOperator`](../../crates/flink-streaming-runtime/src/operators/sink_writer_operator.rs) 通过 `write` 接收流记录。快照前调用写入器的 `flush` 和 `prepare_commit`，可通过 `prepared_batch` 按检查点 ID 取得待提交批次。 |
| Sink V2 提交 | [`CommitterOperator`](../../crates/flink-streaming-runtime/src/operators/committer_operator.rs) 通过 `collect_committables` 收集待提交项，收到完成通知后按检查点顺序提交。`retry_pending_commits` 重试待提交项，`with_rollback` 设置回滚回调。 |
| 异步状态 | [`AsyncExecutionController`](../../crates/flink-streaming-runtime/src/async_execution.rs)（AEC）实现 `StateRequestHandler`，协调同键互斥、请求批处理和处理阶段的完成顺序。`AsyncStateDriver` 将回调交回邮箱线程。 |

**M7 全阶段正式签收**　crate 根重新导出上述三个流算子。触发或恢复检查点前，在 `DefaultCheckpointCoordinator` 上调用 [`register_source_operator`](../../crates/flink-runtime-control/src/checkpoint/source_coordinator.rs) 和 [`register_sink_operators`](../../crates/flink-runtime-control/src/checkpoint/sink_coordinator.rs)。检查点持久化后才执行第二阶段提交，详见 [Source V2 快照与 Sink V2 两阶段提交](../concepts/flink-architecture.md#source-v2-快照与-sink-v2-两阶段提交)。

**M3 已签收**　在数据源水位线对齐（Watermark Alignment）中，[`WatermarkAlignmentCoordinator`](../../crates/flink-streaming-runtime/src/watermark_alignment.rs) 根据组内最小活跃水位线和数据源允许的最大偏差计算水位线上限。`WatermarkAlignmentController` 返回 `SplitPauseResumeDiff`，列出需要暂停或恢复读取的分片。

**M9 全阶段正式签收**　[`OneInputStreamTask` 的通道状态接口](../../crates/flink-streaming-runtime/src/task/channel_state.rs)支持多条物理输入通道。可用 `set_channel_state_storage` 配置 `FsCheckpointStorage`，用 `set_channel_serializers` 指定输入输出序列化器，用 `set_output_partition` 接入 `PipelinedResultPartition`。

| `channel` 模块中的类型 | 职责 |
| --- | --- |
| [`ChannelStatePersister`](../../crates/flink-streaming-runtime/src/channel/channel_state_persister.rs) | 实现网络层的同名 Trait。每条输入通道独立跟踪屏障，保存被优先屏障越过的缓冲区。 |
| [`ChannelStateWriterImpl`](../../crates/flink-streaming-runtime/src/channel/channel_state_writer_impl.rs) | 实现 `flink_state::ChannelStateWriter`。复制数据后交由后台线程写入，`finish_input` 和 `finish_output` 分别结束两侧的写入。`get_and_remove_write_result` 取出本次检查点的异步结果。 |
| [`SequentialChannelStateReaderImpl`](../../crates/flink-streaming-runtime/src/channel/channel_state_reader.rs) | 别名为 `ChannelStateReader`。`read_input_data` 和 `read_output_data` 校验通道状态流的 CRC32 与索引，按写入顺序读回缓冲区。 |

任务恢复时先还原输出队列，再回放输入，最后处理新数据。详见[非对齐检查点与通道状态](../ops/state/checkpoints.md#非对齐检查点与通道状态)。

**输入范围**　上述恢复流程中的多条物理通道属于同一个逻辑输入。双输入算子使用 `TwoInputStreamOperator`，当前工作区的实现见 [`flink-table-runtime` 的 Join 算子](../../crates/flink-table-runtime/src/operators/join/mod.rs)。

## 集群入口

### flink-cluster

路径 `crates/flink-cluster` · [源码入口](../../crates/flink-cluster/src/lib.rs) · [依赖清单](../../crates/flink-cluster/Cargo.toml)

- **Flink 对应模块**　`flink-runtime` 的 `runtime/entrypoint`、`runtime/taskexecutor`、`runtime/messages/webmonitor`、`runtime/rest/messages/checkpoints` 和 `runtime/io/network/buffer`。
- **工作区直接依赖**　`flink-core`、`flink-rpc`、`flink-runtime-control`、`flink-runtime-web`、`flink-kubernetes`、`flink-state`、`flink-yarn`、`rh-common-config`、`rh-common-error`、`rh-common-fs`、`rh-common-telemetry`。
- **公开模块**　[`job_graph_loader`](../../crates/flink-cluster/src/job_graph_loader.rs)、[`rest`](../../crates/flink-cluster/src/rest.rs)、[`yarn_session_entrypoint`](../../crates/flink-cluster/src/yarn_session_entrypoint.rs)。crate 根重新导出 `JobGraphExecution`、`RestServer` 和 [`StandaloneRpcCluster`](../../crates/flink-cluster/src/standalone.rs) 等类型，并提供 `bootstrap`、`shutdown_signal`、`ProcessRole` 和状态数据类型。

[`flink-jobmanager`](../../crates/flink-cluster/src/bin/flink-jobmanager.rs) 与 [`flink-taskmanager`](../../crates/flink-cluster/src/bin/flink-taskmanager.rs) 分别传入对应的 `ProcessRole`。两个入口都接受可选的 TOML 文件路径和 `--serve`，顺序任意。默认记录 `Flink M0 bootstrap complete` 后退出。

指定 `--serve` 或设置 `cluster.serve = true` 时，进程在 Tokio 的 `current_thread` 运行时上启动常驻 TCP RPC 服务，并等待 `Ctrl-C` 或 Unix 上的 `SIGTERM`。

| 角色 | 默认绑定地址 | 常驻服务 |
| --- | --- | --- |
| JobManager | `127.0.0.1:6123` | 启动 `DistributedResourceManager` 和 `DistributedJobMaster`。设置 `checkpoint.dir` 时使用 `FsCompletedCheckpointStore`，否则使用 `StandaloneCompletedCheckpointStore`。每个作业最多保留 2 个已完成的检查点。 |
| TaskManager | `127.0.0.1:0` | 通过 `ClusterLeaders::discover` 发现端点后启动 `DistributedTaskExecutor`。默认提供 2 个任务槽，心跳间隔为 250 ms。 |

**M3 已签收**　常驻 JobManager 通过 `RestServer` 提供 `GET /overview`、`GET /jobs` 和 `POST /jobs/:id/savepoints`。`JobOverview`、`CheckpointStats` 和 `BufferPoolStats` 是可序列化的状态数据。

**M4-Step2 已签收**　`RestServer` 包装 `WebMonitorServer`，为常驻 JobManager 提供 REST API v1 和 Web UI。默认 REST 地址为 `127.0.0.1:8081`。版本差异见[命令行接口（CLI）与 REST API](../deployment/cli.md#选择服务端)。该阶段通过[分布式客户端](#分布式计数作业)提交计数作业。

**M5-Step1 已签收**　`flink-cluster` 已移除 `#[path]` 临时复用代码，直连 [`flink-runtime-web`](#flink-runtime-web)。`rest` 将 `DistributedBackend` 重新导出为 `ClusterRestBackend`，并保留别名 `ClusterRestState`。该阶段由 `RestServer::bind` 将此后端传给 `WebMonitorServer::bind`。[取消作业](../deployment/cli.md#取消请求)时，后端调用原生 `cancel_job` RPC，作业进入 `JobStatus::Canceled` 并释放任务槽（Slot）。

常驻 JobManager 和 [`flink-container`](#flink-container) 共用 `StandaloneRpcCluster`。`bind` 启动 RPC 服务，`client` 返回分布式客户端，`start_local_worker` 注册本地执行器，`shutdown` 关闭服务。

**M8 全阶段正式签收（15/15 通过）**　会话与应用入口共用[版本 1 的 JSON 作业图](../deployment/cli.md#jobgraph-格式与执行限制)。

| 模块或入口 | 公开接口与用途 |
| --- | --- |
| [`src/job_graph_loader.rs`](../../crates/flink-cluster/src/job_graph_loader.rs) | `JobGraphLoader::from_file`、`from_json` 和 `from_bytes` 读取并校验 `SerializedJobGraph`。`write_to_file` 写出 JSON。`SerializedJobGraph::to_job_graph` 与 `from_job_graph` 在序列化结构和 `JobGraph` 之间转换。 |
| [`src/job_graph_execution.rs`](../../crates/flink-cluster/src/job_graph_execution.rs) | `JobGraphExecution::new` 生成执行计划，`required_slots` 返回所需槽数。工作节点记录源进度，服务端按拓扑顺序归约有界数值分区结果，支持 `sum`、`min`、`max` 和 `count`，不加载用户代码或 JAR。 |
| [`src/rest.rs`](../../crates/flink-cluster/src/rest.rs) | `StandaloneRpcCluster::bind_rest` 启动会话服务。[提交监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)将 `POST /v1/jobs` 和 `POST /jobs` 交给[提交处理器](../../crates/flink-cluster/src/rest/job_submit_handler.rs)，其余请求转给 `WebMonitorServer`。`RestServer::bind_application` 绑定单个作业，`job_report` 返回作业报告。 |
| [`src/bin/flink-yarn-am.rs`](../../crates/flink-cluster/src/bin/flink-yarn-am.rs) | [原生 AM](../deployment/resource-providers/yarn.md#原生-applicationmaster-入口)通过 `YarnAmEntrypointConfig::from_args` 读取参数，调用 `YarnSessionClusterEntrypoint::start` 绑定 REST 与 RPC 端口并注册 AM。`run_until_stopped` 等待会话关闭或应用结束。 |

[`tests/yarn_am_process.rs`](../../crates/flink-cluster/tests/yarn_am_process.rs) **2/2 通过**。Unix 进程测试覆盖帮助与离线检查，并启动原生 AM 和 TaskManager，验证 AM 收到 `SIGTERM` 后先关闭 REST 监听，再停止并释放工作容器，最后注销 AM。网关由测试提供。

## 二期 M4-Step1（已签收）

以下 6 个 crate 于 2026-12-27 05:18 PST 随 M4-Step1 签收。后续里程碑的变更另行标注。

### flink-dstl

路径 `crates/flink-dstl` · [源码入口](../../crates/flink-dstl/src/lib.rs) · [依赖清单](../../crates/flink-dstl/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-state`。
- **外部依赖**　`tokio`、`serde`。
- **公开模块**　无。crate 根导出 `FsStateChangelogStorage`、`FsStateChangelogWriter`、`FsStateChangelogReader` 和 `crc32`。
- **公开类型与 Trait**　`StateChange` 记录键组、操作类型 `StateChangeOperation` 和数据。`SequenceNumber` 标识同一写入器内的变更。`SegmentMeta` 描述日志段，`StateChangelogHandle` 实现 `KeyedStateHandle`。

[`FsStateChangelogWriter`](../../crates/flink-dstl/src/writer.rs) 实现 `StateChangelogWriter`。`append` 追加一条变更，`persist` 封存日志段并返回句柄。序号区间左闭右开。[`FsStateChangelogReader`](../../crates/flink-dstl/src/reader.rs) 校验段头与记录的 CRC32，再按序号及键组筛选记录。只有最后一段的尾部允许截断恢复。

**M4-Step2 已签收**　`truncate_retaining` 和 `collect_garbage` 保留仍被检查点引用的日志段。`StateChangelogWriter::gc_stats` 返回 `GcStats`，记录回收的日志段数、字节数和记录数。详见[状态变更日志](../ops/state/changelog.md)。

### flink-statebackend-changelog

路径 `crates/flink-statebackend-changelog` · [源码入口](../../crates/flink-statebackend-changelog/src/lib.rs) · [依赖清单](../../crates/flink-statebackend-changelog/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-state`、`flink-dstl`。
- **工作区开发依赖**　`rh-common-fs`、`flink-state-rocksdb`、`flink-state-forst`。
- **外部依赖**　`tokio`、`serde`。
- **公开模块**　无。crate 根定义 `ChangelogStateBackend` 和 `ChangelogKeyedStateBackend`，重新导出 [`ChangelogStateBackendHandle`](../../crates/flink-statebackend-changelog/src/handle.rs) 和 [`MaterializationConfig`](../../crates/flink-statebackend-changelog/src/materialization.rs)。
- **状态写入与物化**　`ChangelogStateBackend` 实现 `StateBackend`，创建的 `ChangelogKeyedStateBackend` 实现 `KeyedStateBackend`。[写入状态时](../../crates/flink-statebackend-changelog/src/states.rs)，包装器先更新底层同步后端，再将变更追加到 DSTL。可按变更条数（`max_changes`）或时间间隔（`interval`）触发物化，也可以调用 `trigger_materialization` 手动触发。
- **快照与恢复**　`ChangelogKeyedStateBackend` 实现 `SnapshotStrategy` 和 `CheckpointListener`。`snapshot` 返回的 `ChangelogStateBackendHandle` 同时记录已物化的状态句柄和尚未物化的日志句柄。恢复时，`ChangelogStateBackend` 先恢复底层状态，再回放目标键组的变更。

**M4-Step2 已签收**　RocksDB 与 ForSt 支持[持久化物化](../ops/state/changelog.md#rocksdb-与-forst-的持久化物化)。crate 根重新导出 [`AsyncStateBackendAdapter` 和 `AsyncKeyedStateBackendAdapter`](../../crates/flink-statebackend-changelog/src/adapter.rs)，用于适配 ForSt 等异步状态后端。

### flink-filesystems

**M7-Step1 正式签收（33/33 通过）** · [文件系统](../deployment/filesystems/overview.md)

路径 `crates/flink-filesystems` · [源码入口](../../crates/flink-filesystems/src/lib.rs) · [依赖清单](../../crates/flink-filesystems/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`rh-common-fs`、`rh-common-config`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`rustls`、`tokio-rustls`、`rustls-pemfile`。
- **公开模块**　[`hdfs`](../../crates/flink-filesystems/src/hdfs/mod.rs)、[`s3`](../../crates/flink-filesystems/src/s3/mod.rs)、[`oss`](../../crates/flink-filesystems/src/oss/mod.rs) 和 [`crypto`](../../crates/flink-filesystems/src/crypto/mod.rs)。crate 根提供 `Path`、`FileStatus`、`WriteMode`、`FileSystemRegistry`、`LocalFileSystem` 和 `MemoryFileSystem`，并重新导出远端文件系统及其配置类型。
- **公开 Trait**　`FileSystem` 定义文件读写、目录操作、原子写入 `write_atomic` 和重命名 `rename_atomic`。`FileSystemFactory` 根据路径创建文件系统。

[`FileSystemRegistry::resolve`](../../crates/flink-filesystems/src/registry.rs) 根据 URI 方案返回文件系统和解析后的路径。默认仅注册 `file://` 和 `mem://`。使用内置远端实现前，请在同一注册表中调用相应的注册方法。自定义文件系统可通过 `register_factory` 注册。

| URI 方案 | 注册方法与配置 | 实现与用途 |
| --- | --- | --- |
| `hdfs://`、`webhdfs://`、`swebhdfs://` | `register_hdfs` 接收 `WebHdfsConfig`，`register_hdfs_with_tls` 另接收 `TlsConfig` | [`WebHdfsFileSystemFactory`](../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs) 为三种方案创建 `HadoopFileSystem`，通过 WebHDFS 读写。`swebhdfs://` 要求 NameNode 使用 HTTPS。 |
| `s3://`、`s3a://` | `register_s3`、`S3Config` | [`S3FileSystem`](../../crates/flink-filesystems/src/s3/s3_file_system.rs) 使用 `crypto` 中的纯 Rust SHA-256 和 HMAC-SHA256 实现 SigV4 签名，支持分片上传（Multipart Upload）。 |
| `oss://` | `register_oss`、`OssConfig` | [`OssFileSystem`](../../crates/flink-filesystems/src/oss/oss_file_system.rs) 的 V1 和 V4 签名分别使用 HMAC-SHA1 和 HMAC-SHA256。 |

[WebHDFS HTTPS/TLS](../deployment/filesystems/hdfs.md) 覆盖 NameNode 和 DataNode 两跳。`WebHdfsConfig.endpoint` 留空时，客户端根据文件 URI 推导端点。使用 `swebhdfs://` 或 `register_hdfs_with_tls` 时默认采用 HTTPS，未指定端口时使用 9871。显式设置的 `http://` 端点不会自动升级。

| 模块与源码 | 接口与行为 |
| --- | --- |
| [`hdfs::hadoop_file_system`](../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs) | 可通过 `HadoopFileSystem::with_tls` 直接创建实例。`read`、`write` 和 `append` 分别对应 `OPEN`、`CREATE` 和 `APPEND`，均支持 302、307 重定向。元数据操作直接访问 NameNode。 |
| [`http/tls.rs`](../../crates/flink-filesystems/src/http/tls.rs) | `http` 是内部模块。`TlsConfig` 由 `hdfs` 和 crate 根重新导出。`ca_pem`、`ca_file` 可指定替代系统信任库的 CA，`client_cert_pem` 与 `client_key_pem` 成对配置 mTLS。 |
| [`http/mod.rs`](../../crates/flink-filesystems/src/http/mod.rs) | 跨源重定向时移除原认证头，默认拒绝 HTTPS 降级。访问 HTTPS DataNode 时，WebHDFS 保留 `Location` 中已有的 `delegation` 参数，缺失时才补入配置的 Delegation Token。 |

[`tests/webhdfs_https_tls.rs`](../../crates/flink-filesystems/tests/webhdfs_https_tls.rs) **8/8 通过**。本地回环测试覆盖两跳证书和名称校验、mTLS、[重定向与令牌传递](../deployment/filesystems/hdfs.md#datanode-重定向与身份验证)、URI 方案、无效凭据与握手超时。

**对象存储限制**　S3 和 OSS 的 `rename_atomic` 仅支持同一存储桶内的单个对象，复制和删除不构成跨对象的原子事务。详见[对象存储中的目录和重命名](../deployment/filesystems/overview.md#对象存储中的目录和重命名)。

### flink-formats

**M7 全阶段正式签收** · [格式](../connectors/table/formats/overview.md)

路径 `crates/flink-formats` · [源码入口](../../crates/flink-formats/src/lib.rs) · [依赖清单](../../crates/flink-formats/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-table-common`。
- **外部依赖**　`serde`、`serde_json`。
- **公开模块**　[`json`](../../crates/flink-formats/src/json.rs)、[`csv`](../../crates/flink-formats/src/csv.rs)、`json_format_factory`、`csv_format_factory`、`parquet`、`orc`、`avro` 和 `protobuf`。crate 根重新导出各格式的公开类型。
- **公开 Trait**　`DeserializationSchema<T>` 定义单条消息的反序列化接口，`deserialize_or_skip` 可返回 `None` 表示跳过记录。`SerializationSchema<T>` 通过 `serialize` 将数据编码为字节。

`JsonFormat<T>` 使用 Serde 读写 JSON，可通过 `JsonOptions` 配置缺失字段和解析错误的处理方式。`CsvFormat` 通过 `CsvOptions` 配置读写选项，`deserialize` 要求消息中恰好有一条 `CsvRecord`。读写多条记录时，可使用 `deserialize_records` 和 `serialize_records`。

| 模块 | 表结构 | `RowData` 读写接口 |
| --- | --- | --- |
| [`parquet`](../../crates/flink-formats/src/parquet/parquet_columnar_row_input_format.rs) | `ParquetSchema` | `ParquetBulkWriter` 按行组写入，`ParquetColumnarRowInputFormat` 按行或批次读取。 |
| [`orc`](../../crates/flink-formats/src/orc/orc_columnar_row_input_format.rs) | `OrcTypeDescription` | `OrcBulkWriter` 按条带写入，`OrcColumnarRowInputFormat` 按行或批次读取。 |
| [`avro`](../../crates/flink-formats/src/avro/avro_row_data_serialization_schema.rs) | `AvroSchema` | `AvroRowDataSerializationSchema` 和 `AvroRowDataDeserializationSchema` 编解码单条消息。`AvroBulkWriter` 和 `AvroContainerReader` 读写容器文件。 |
| [`protobuf`](../../crates/flink-formats/src/protobuf/pb_row_data_serialization_schema.rs) | `PbMessageDescriptor` | `PbRowDataSerializationSchema` 和 `PbRowDataDeserializationSchema` 按字段编号编解码消息。 |

这四种格式均用纯 Rust 实现。`from_schema` 和 `to_schema` 用于与 `Schema` 双向转换。列式文件读取器和单条消息解码器都支持按下标（`with_projection`）或列名（`with_projected_columns`）选择列。Parquet 和 ORC 使用[自有列式布局](../connectors/table/formats/overview.md#文件布局与兼容性)，无法与标准 Parquet 或 ORC 文件互读。

**M7-Step2 的 SQL 格式绑定**　[`register_builtin_format_factories`](../../crates/flink-formats/src/lib.rs) 在 `FactoryRegistry` 中为每种格式同时注册解码和编码工厂。六个工厂均实现 [`FormatFactory`、`DecodingFormatFactory` 和 `EncodingFormatFactory`](../../crates/flink-table-common/src/factories/format_factory.rs)，创建的格式均声明 `ChangelogMode::insert_only()`。[SQL 建表选项](../connectors/table/formats/overview.md#与-sql-的集成)中的 `format` 对应以下工厂。

| `format` | 工厂及源码 |
| --- | --- |
| `parquet` | [`ParquetFileFormatFactory`](../../crates/flink-formats/src/parquet/parquet_file_format_factory.rs) |
| `orc` | [`OrcFileFormatFactory`](../../crates/flink-formats/src/orc/orc_file_format_factory.rs) |
| `avro` | [`AvroFormatFactory`](../../crates/flink-formats/src/avro/avro_format_factory.rs) |
| `protobuf` | [`PbFormatFactory`](../../crates/flink-formats/src/protobuf/pb_format_factory.rs) |
| `json` | [`JsonFormatFactory`](../../crates/flink-formats/src/json_format_factory.rs) |
| `csv` | [`CsvFormatFactory`](../../crates/flink-formats/src/csv_format_factory.rs) |

### flink-runtime-web

路径 `crates/flink-runtime-web` · [源码入口](../../crates/flink-runtime-web/src/lib.rs) · [依赖清单](../../crates/flink-runtime-web/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-runtime-control`。
- **外部依赖**　`tokio`、`serde`、`serde_json`。
- **公开模块**　[`http`](../../crates/flink-runtime-web/src/http.rs) 公开 `read_response`。
- **服务与后端**　[`WebMonitorServer`](../../crates/flink-runtime-web/src/server.rs) 将请求交给实现 `WebMonitorBackend` 的后端。`InMemoryBackend` 模拟作业和快照，不写入保存点文件。[`DistributedBackend`](../../crates/flink-runtime-web/src/backend/distributed.rs) 通过 `DistributedClusterClient` 查询作业和触发保存点。
- **作业取消（M5-Step1 已签收）**　常驻 JobManager 的 `DistributedBackend` 通过原生 `cancel_job` RPC 取消作业并释放 Slot。嵌入式调用方也可通过 `with_dispatcher` 显式指定 `DispatcherGateway`。
- **请求与响应**　crate 根导出 [`JobList`、`JobDetailsInfo`、`JobVertexInfo`、`CheckpointingStatistics`、`CheckpointCounts`、`LatestCheckpoints`、`CheckpointStatistics`、`SavepointRequest`、`SavepointResponse` 和 `EmptyResponse`](../../crates/flink-runtime-web/src/dto.rs)，并重新导出 `JobID`、`CheckpointInfo`、`ClusterOverview`、`ExecutionState`、`JobStatus`、`JobSummary` 和 `StopMode`。

路由接受带或不带 `/v1` 前缀的请求。`GET /` 返回的[内置页面](../../crates/flink-runtime-web/src/dashboard.html)显示集群概况和作业列表。请求和响应字段见 [REST API v1](../deployment/cli.md#rest-api-v1)。

**M10 全量正式签收（20/20 通过）**　[嵌入式 Web UI](../ops/debugging/web_ui.md) 的[脚本](../../crates/flink-runtime-web/src/assets/app.js)和[样式](../../crates/flink-runtime-web/src/assets/app.css)随服务编译。选择作业后可以查看拓扑，选择顶点后可以查看各子任务的反压比例和火焰图。

| 模块 | 公开接口与行为 |
| --- | --- |
| [`graph.rs`](../../crates/flink-runtime-web/src/graph.rs) | `JobSubmissionOptions` 指定并行度、保存点路径、未映射状态处理方式和动态属性。监控服务的 `POST /jobs` 和 `POST /jobs/submit` 接受原生 `JobGraph` 或带 `jobGraph` 的对象。`GET /jobs/:id/plan` 返回作业拓扑。 |
| [`sampling.rs`](../../crates/flink-runtime-web/src/sampling.rs) | `BackPressureSample` 包含各子任务的 `SubtaskSample`。`FlameGraphType`、`FlameGraphSample` 和 `FlameGraphNode` 描述采样类型和调用树。后端没有提供样本时，服务生成示例数据。 |
| [`backend.rs`](../../crates/flink-runtime-web/src/backend.rs) | `WebMonitorBackend` 提供 `submit_job`、`job_graph`、`backpressure_sample`、`flamegraph_sample`、`jobmanager_log` 和 `taskmanager_log`。内置后端返回事件记录或状态摘要，不读取进程日志文件。 |

[`InMemoryBackend`](../../crates/flink-runtime-web/src/backend/memory.rs) 只在内存中登记作业。直接使用 `DistributedBackend` 时，需通过 `with_dispatcher` 接入 `DispatcherGateway` 才能提交原生图。会话集群的[提交监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)优先处理 `POST /jobs` 和 `POST /v1/jobs`，接收[版本 1 的作业图](../ops/debugging/web_ui.md#提交-jobgraph)，无法直接使用页面表单的包装对象。

### flink-clients

路径 `crates/flink-clients` · [源码入口](../../crates/flink-clients/src/lib.rs) · [依赖清单](../../crates/flink-clients/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-kubernetes`、`flink-runtime-web`、`flink-yarn`。
- **外部依赖**　`tokio`、`serde`、`serde_json`。
- **公开模块**　[`cli`](../../crates/flink-clients/src/cli.rs) 提供 `run_cli`、`run_cli_with_deployer`、`run_cli_streaming` 和 `CliOutput`。[`deployment`](../../crates/flink-clients/src/deployment/mod.rs) 提供部署计划与部署接口。`rest` 为内部模块。
- **公开类型**　crate 根导出 [`RestClusterClient` 和 `JobSubmissionResponse`](../../crates/flink-clients/src/rest.rs)，重新导出 `CheckpointingStatistics`、`ClusterOverview`、`JobDetailsInfo`、`JobStatus`、`JobSummary` 和 `SavepointResponse`，并以 `FlinkError` 导出 `RhError`。

`RestClusterClient` 通过 `get_overview`、`list_jobs`、`get_job_details` 和 `get_job_checkpoints` 查询状态，通过 `trigger_savepoint` 和 `cancel_job` 管理作业。

[`flink` 命令行入口](../../crates/flink-clients/src/bin/flink.rs)调用 `run_cli_streaming`，在作业运行期间逐条输出进度。保留的管理命令包括 `list`、`savepoint` 和 `cancel`。`cancel` 发送 [`PATCH /jobs/:id?mode=cancel`](../deployment/cli.md#取消请求)。

**M8 全阶段正式签收（17/17 通过）**

- **提交作业**　[`flink run --job-graph <path>`](../deployment/cli.md#提交作业) 通过 [`src/cli/job_graph.rs`](../../crates/flink-clients/src/cli/job_graph.rs) 读取并预检 JSON。`RestClusterClient::submit_job_graph` 接受 `&serde_json::Value`，向会话提交作业图，返回含 `job_id` 和 `status` 的 `JobSubmissionResponse`。
- **解析部署选项**　[`src/cli/deployment.rs`](../../crates/flink-clients/src/cli/deployment.rs) 中的 `parse_deployment` 由 `cli` 重新导出。它按 `DeploymentTarget` 解析参数，返回包含 `ClusterDeploymentPlan` 的 `DeploymentCommand`。目标包括 `yarn-session`、`yarn-application`、`kubernetes-session` 和 `kubernetes-application`。
- **执行部署**　`RealClusterDeployer` 实现 `ClusterDeployer`，按目标调用 [`YarnClusterDeployer`](../../crates/flink-clients/src/deployment/yarn_cluster_deployer.rs) 或 [`KubernetesClusterDeployer`](../../crates/flink-clients/src/deployment/kubernetes_cluster_deployer.rs)。[部署命令](../deployment/cli.md#部署集群)指定 `--dry-run` 时由 `DryRunClusterDeployer` 校验计划，不读取作业图文件或访问集群。

**M10 全量正式签收（30/30 通过）**　[完整的 `flink run` 提交流程](../deployment/cli.md#提交作业)包括以下步骤。

1. [`cli/run.rs`](../../crates/flink-clients/src/cli/run.rs) 解析位置参数或 `--job-graph`，通过 `-m` 指定地址、`-t` 选择目标。`-p` 覆盖默认并行度，`-s` 指定恢复路径，`-n` 允许跳过未映射的保存点状态，`-D` 可重复设置属性。
2. crate 根导出的 [`JobGraphPackage::load`](../../crates/flink-clients/src/cli/job_graph.rs) 读取普通 JSON 作业图、包含图和配置的作业包，或包含 `jobgraph.json` 和可选 `config.json` 的目录。合并配置后校验并行度与拓扑。可通过 `job_graph()` 和 `configuration()` 读取结果。
3. [`RestClusterClient`](../../crates/flink-clients/src/rest.rs) 提供 `submit_job_graph_file` 和 `submit_package`。向新部署的会话提交时，客户端先等待会话就绪。应用模式由入口启动绑定的图，客户端不再重复提交。
4. [`cli/monitor.rs`](../../crates/flink-clients/src/cli/monitor.rs) 在默认的 Attached 模式下轮询作业状态，`-d` 选择 Detached 模式。各模式的返回时机见 [Attached 与 Detached 模式](../deployment/cli.md#attached-与-detached-模式)。作业包不包含可执行的 JAR 或 Rust 闭包。

## 二期 M4-Step2（已签收）

以下两个 crate 于 2026-12-27 约 05:46 PST 随 M4-Step2 签收。直接使用库接口时，分片分配、事件时间推进与快照恢复由调用方驱动。

### flink-connectors

路径 `crates/flink-connectors` · [源码入口](../../crates/flink-connectors/src/lib.rs) · [依赖清单](../../crates/flink-connectors/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-filesystems`、`flink-formats`、`flink-table-common`。
- **外部依赖**　`async-trait`、`tokio`（启用 `net` 和 `io-util`）、`serde`、`serde_json`。
- **开发依赖**　`tokio`（另启用 `test-util`）。
- **公开模块**　`source`、`sink`、`file`、`socket`、`datagen`、`kafka`、`hbase`、`jdbc`、[`lookup`](../../crates/flink-connectors/src/lookup/mod.rs)、`elasticsearch`、`mongodb`、`pulsar` 和 `cdc`。crate 根通过 `pub use` 重新导出各模块的公开接口。示例见[文件连接器（FileSource / FileSink）](../connectors/datastream/file.md)和 [DataStream Kafka 连接器](../connectors/datastream/kafka.md)。

| 模块 | 公开接口与用途 |
| --- | --- |
| [`source`](../../crates/flink-connectors/src/source.rs) | Source V2 的 `Source`、`SourceSplit`、`SplitEnumerator`、`SourceReader` 和 `ReaderOutput` 定义分片分配和记录读取。`Boundedness` 描述输入是否有界，`SplitAssignment` 和 `InputStatus` 分别表示分配结果和读取状态。`CollectingReaderOutput` 收集流记录。 |
| [`sink`](../../crates/flink-connectors/src/sink.rs) | Sink V2 的 `Sink` 创建 `SinkWriter` 和可选的 `Committer`。`prepare_commit` 返回待提交项，`CommitRequest` 通过 `CommitStatus` 记录提交状态。 |
| [`file`](../../crates/flink-connectors/src/file/mod.rs) | `FileSource` 和 `FileSink` 默认按行读写记录，可用 `with_record_delimiter` 指定记录分隔符。`FileSourceEnumerator` 和 `FileSourceReader` 分别保存 `FileSourceEnumState` 和未读的 `FileSourceSplit`。`FileSinkWriter` 准备 `FileCommittable`，由 `FileCommitter` 原子重命名后发布。 |
| [`socket`](../../crates/flink-connectors/src/socket.rs) | `SocketTextSource` 使用 `SocketSplitEnumerator` 分配单个 `SocketSplit`。`SocketTextReader` 读取 UTF-8 文本，默认按换行符分隔。恢复时可重新连接，TCP 流不支持按记录位置重放。 |
| [`datagen`](../../crates/flink-connectors/src/datagen/datagen_source.rs) | `DatagenSource` 根据表结构、种子和行号生成 `RowData`。[`DatagenTableSourceFactory`](../../crates/flink-connectors/src/datagen/datagen_table_source_factory.rs) 只创建表源，SQL 扫描需指定 `number-of-rows`。 |
| [`kafka`](../../crates/flink-connectors/src/kafka/mod.rs) | [`KafkaSource`](../../crates/flink-connectors/src/kafka/kafka_source.rs) 的读取器将分区位点保存到 `KafkaPartitionSplit`，`KafkaSource::restore` 从分片恢复读取器。[`KafkaSink`](../../crates/flink-connectors/src/kafka/kafka_sink.rs) 创建 `KafkaSinkWriter` 和 `KafkaCommitter`。写入器预提交后返回含事务 ID 的 `KafkaCommittable`，由提交器提交或中止。[`KafkaDynamicTableFactory`](../../crates/flink-connectors/src/kafka/kafka_dynamic_table_factory.rs) 使用同一套测试 broker 接口。 |
| [`hbase`](../../crates/flink-connectors/src/hbase/mod.rs) | [`HBaseDynamicTableFactory`](../../crates/flink-connectors/src/hbase/hbase_dynamic_table_factory.rs) 为表源和表接收器提供进程内 `HBaseStore`。[`HBaseTableSource`](../../crates/flink-connectors/src/hbase/hbase_table_source.rs) 支持行键查找和扫描，[`HBaseTableSink`](../../crates/flink-connectors/src/hbase/hbase_table_sink.rs) 按行键批量更新或删除。 |
| [`jdbc`](../../crates/flink-connectors/src/jdbc/mod.rs) | [`JdbcDynamicTableFactory`](../../crates/flink-connectors/src/jdbc/jdbc_dynamic_table_factory.rs) 按 URL 复用进程内 `JdbcConnectionPool`。[`JdbcSource`](../../crates/flink-connectors/src/jdbc/jdbc_source.rs) 支持分区读取和列投影，[`JdbcSink`](../../crates/flink-connectors/src/jdbc/jdbc_sink.rs) 按批次提交，有主键时支持 Upsert 和删除。 |
| [`lookup`](../../crates/flink-connectors/src/lookup/mod.rs) | [`LookupTableSource`](../../crates/flink-connectors/src/lookup/lookup_table_source.rs) 按 `LookupContext` 指定的键列和投影列创建 `AsyncLookupFunction`。`async_lookup` 查询单个键，`async_lookup_batch` 按输入键的顺序返回各组结果。 |

**M7 全阶段正式签收**　首批动态表连接器中，`datagen` 只提供表源，`filesystem`、`kafka`、`hbase` 和 `jdbc` 同时提供表源与表接收器。[`FileSystemTableFactory`](../../crates/flink-connectors/src/file/filesystem_table_factory.rs) 根据 `format` 选择编解码器，`filesystems()` 返回该工厂的文件系统注册表，默认仅注册 `file://` 与 `mem://`。格式工厂需[另行注册](../connectors/table/overview.md#注册内置工厂)。

**M10 全量正式签收（46/46 通过）**　[`JdbcRowDataLookupFunction`](../../crates/flink-connectors/src/jdbc/jdbc_row_data_lookup_function.rs) 支持复合键和一键多行，[`HBaseRowDataLookupFunction`](../../crates/flink-connectors/src/hbase/hbase_row_data_lookup_function.rs) 按行键查找并投影列族中的列。[`CachedAsyncLookupFunction`](../../crates/flink-connectors/src/lookup/async_lookup_function.rs) 使用 `LookupOptions` 控制并发、超时、重试和可选的 [`LruLookupCache`](../../crates/flink-connectors/src/lookup/cache.rs)。

两种查找函数均可访问进程内存储，`new_tcp` 使用[换行分隔的 JSON](../../crates/flink-connectors/src/lookup/tcp.rs) 访问 Mock 服务，未接入外部 JDBC 或 HBase 生产驱动。连接器的 `AsyncLookupFunction` 接收 `&[FieldValue]`，[表运行时](#flink-table-runtime)的同名接口接收 `&RowData`，两者需要[适配](../dev/table/joins.md#连接器与外部服务)。

#### M13 扩展连接器与工厂注册

[`register_builtin_connector_factories`](../../crates/flink-connectors/src/lib.rs) 在 [`FactoryRegistry`](#flink-table-common) 中按角色注册工厂。M13 新增 6 个 `connector` 标识，注册表中共有 **11 个表源工厂、8 个表接收器工厂**。`datagen`、`mysql-cdc`、`postgres-cdc` 只注册表源，其余 8 个标识的读写两端通过 `Arc` 共享各自的工厂实例。`socket` 仅提供 DataStream 源，`memory` 由 [SQL Gateway](#flink-sql-gateway) 另行注册。

| 模块与源码 | 工厂与 SQL 标识 | 公开接口与用途 |
| --- | --- | --- |
| [`elasticsearch`](../../crates/flink-connectors/src/elasticsearch/mod.rs) | [`ElasticsearchDynamicTableFactory`](../../crates/flink-connectors/src/elasticsearch/elasticsearch_dynamic_table_factory.rs) 按 `ElasticsearchVersion::V7` 和 `V8` 分别注册 `elasticsearch-7`、`elasticsearch-8`。必填 `hosts`、`index`。 | `ElasticsearchSource` 按分片分页检索，`ElasticsearchSplit` 保存已输出的位置。`ElasticsearchSink` 批量发送 `BulkAction`。启用检查点刷新时提供至少一次写入，`ElasticsearchCommittable` 记录已确认的操作。 |
| [`mongodb`](../../crates/flink-connectors/src/mongodb/mod.rs) | [`MongoDynamicTableFactory`](../../crates/flink-connectors/src/mongodb/mongodb_dynamic_table_factory.rs) 注册 `mongodb`。必填 `uri`、`database`、`collection`。 | `MongoSource` 用 `find` 和 `getMore` 分区扫描，支持过滤和列投影。`MongoSink` 批量执行 `MongoWriteOperation`。选择 `MongoDeliveryGuarantee::ExactlyOnce` 时，`MongoCommitter` 提交或中止暂存的事务。 |
| [`pulsar`](../../crates/flink-connectors/src/pulsar/mod.rs) | [`PulsarDynamicTableFactory`](../../crates/flink-connectors/src/pulsar/pulsar_dynamic_table_factory.rs) 注册 `pulsar`。必填 `service-url`、`topics`、`format`，表源还需 `subscription-name`。 | `PulsarSource` 按主题与分区保存订阅游标，表扫描以 `StopCursor::Latest` 为界。`PulsarSink` 支持固定分区、轮询和按键哈希路由。精确一次模式下，`PulsarCommitter` 按事务 ID 提交或中止。 |
| [`cdc`](../../crates/flink-connectors/src/cdc/mod.rs) | [`CdcDynamicTableFactory`](../../crates/flink-connectors/src/cdc/cdc_dynamic_table_factory.rs) 按 `CdcSourceType` 注册 `mysql-cdc` 和 `postgres-cdc`，分别要求 `server-id` 和 `slot.name`。 | `MySqlCdcSource` 与 `PostgresCdcSource` 支持分块快照和增量读取。`CdcSplit` 保存快照进度或增量位点（`BinlogOffset` 或 `PostgresWalOffset`）。恢复时先还原 `CdcEnumeratorCheckpoint`，再把已分配的分片交还读取器。 |

**格式与变更行**　直接使用 [`TableEnvironment`](#flink-table-api) 时，先在同一注册表中[注册内置格式和连接器](../connectors/table/overview.md#注册内置工厂)。Pulsar 按 `format` 查找编解码器。Elasticsearch 和 MongoDB 的表接收器在无主键时只接受插入，有主键时支持 Upsert 和删除。CDC 表源的 [`scan_rows`](../connectors/table/overview.md#快照与增量读取) 只读到扫描开始时的日志末尾。回放更新时会依次输出 `UpdateBefore`、`UpdateAfter`。

**协议范围**　Elasticsearch 支持 `mem://` 和同步 [HTTP 搜索与批量写入](../../crates/flink-connectors/src/elasticsearch/http.rs)。MongoDB、Pulsar 和 CDC 使用进程内实现或本地 TCP 模拟服务。这些模拟服务使用自定义 JSON 协议，无法直接对接原生 MongoDB、Pulsar 或数据库复制协议。详见[扩展连接器兼容性矩阵](../compatibility/flink-2.0-compatibility.md#m13-扩展连接器)。

**测试覆盖**　[Elasticsearch 的 14 项测试](../../crates/flink-connectors/src/elasticsearch/tests.rs)覆盖分片与滚动查询恢复、部分失败重试和批量写入确认。[MongoDB 的 20 项测试](../../crates/flink-connectors/src/mongodb/tests.rs)覆盖分区策略、游标恢复与事务重放。[Pulsar 的 14 项测试](../../crates/flink-connectors/src/pulsar/tests.rs)覆盖订阅切换、路由与提交可见性。[CDC 的 11 项测试](../../crates/flink-connectors/src/cdc/tests.rs)覆盖两种日志的启动模式、快照切换和断点恢复。

### flink-libraries

路径 `crates/flink-libraries` · [源码入口](../../crates/flink-libraries/src/lib.rs) · [依赖清单](../../crates/flink-libraries/Cargo.toml)

- **工作区直接依赖**　`rh-common-error`、`flink-core`、`flink-runtime-control`。
- **外部依赖**　`serde`、`serde_json`。
- **公开模块**　crate 根公开 [`cep`](../../crates/flink-libraries/src/cep/mod.rs)。通过 `flink_libraries::cep` 访问[复杂事件处理（CEP）](../libs/cep.md)接口。

[`Pattern::begin`](../../crates/flink-libraries/src/cep/pattern.rs) 创建模式。`where_cond` 添加条件，`followed_by` 匹配后续满足条件的事件，`within` 限定首尾事件的时间间隔。`compile` 将模式编译为 [`Nfa`](../../crates/flink-libraries/src/cep/nfa.rs)。`State` 和 `StateTransition` 描述自动机的状态和转换。

[`CepOperator`](../../crates/flink-libraries/src/cep/operator.rs) 处理有序事件，`KeyedCepOperator` 分别维护各个键的匹配状态。两者的快照类型为 `CepSnapshot` 和 `KeyedCepSnapshot`。`PatternStream` 在水位线推进时按时间戳处理乱序事件，`PatternStreamSnapshot` 同时保存匹配状态和缓冲的事件。

`CepOutput` 的 `matches` 字段包含完整匹配 `PatternMatch`，`timed_out` 字段包含超时侧输出 `TimedOutPartialMatch`。

**M10 全量正式签收（25/25 通过）**　[`cep::cep_job_graph_translator`](../../crates/flink-libraries/src/cep/cep_job_graph_translator.rs) 提供 `CepJobGraphTranslator`。`Pattern` 和 `PatternStream` 均可调用 `compile_to_job_graph`，传入 `CepTranslationConfig`，得到 `TranslatedCepJobGraph`。

- `CepOperatorMetadata` 和 `CepPatternSpec` 保留算子标识及模式定义。`CepPartitioner` 描述分区方式，`CepWatermarkConfig` 和 `CepDistributedCheckpointConfig` 分别描述水位线和检查点配置。
- `to_json` 和 `from_json` 保存和加载完整计划。通过 `CepPatternSpec::bind_conditions` 重新绑定条件函数。已有匹配路径和乱序缓冲区由算子快照保存。
- `to_submission_json` 导出版本 1 的调度拓扑。该文件不携带可执行条件或 NFA 快照。详见 [CEP 分布式作业图](../libs/cep.md#编译为分布式-jobgraph)。

## 二期 M5-Step1（已签收）

以下 3 个部署相关的 crate 于 2026-12-27 约 06:28 PST 随 M5-Step1 正式签收。M8 扩展了会话和应用入口，并为 Kubernetes 与 YARN 增加了协议客户端。内存实现仍可用于测试。

### flink-container

**M5-Step1 已签收，M8 全阶段正式签收（16/16 通过）** · [容器与 Docker 集群入口](../deployment/resource-providers/standalone/docker.md) · [启动单个应用](../deployment/cli.md#启动单个应用)

路径 `crates/flink-container` · [源码入口](../../crates/flink-container/src/lib.rs) · [依赖清单](../../crates/flink-container/Cargo.toml)

- **工作区直接依赖**　`flink-cluster`、`flink-core`、`flink-runtime-control`、`flink-runtime-web`、`rh-common-config`、`rh-common-error`、`rh-common-telemetry`。
- **外部依赖**　`serde`、`serde_json`、`tokio`（启用 `net`、`io-util` 和 `signal`）、`tracing`。
- **公开类型**　crate 根导出 `EntryPointConfig`、`ExecutionMode`、`StandaloneApplicationClusterConfiguration`、`JobGraphSource` 和集群入口，并定义 `ApplicationStatus`。
- **进程入口**　[`flink-container`](../../crates/flink-container/src/main.rs) 调用 [`StandaloneApplicationClusterConfiguration::from_args`](../../crates/flink-container/src/config.rs)，按 `ExecutionMode` 选择会话或应用模式。命令行参数优先于 `FLINK_*` 环境变量，环境变量优先于 TOML 文件。

`StandaloneSessionClusterEntryPoint::start` 启动会话集群，允许外部 TaskManager 注册。设置 `EntryPointConfig` 的 `task_slots` 字段后也可启动本地执行器。会话通过 [`StandaloneRpcCluster::bind_rest`](../../crates/flink-cluster/src/standalone.rs) 接收 JSON 作业图。

[`StandaloneApplicationClusterEntryPoint`](../../crates/flink-container/src/standalone_application_cluster_entry_point.rs) 将集群绑定到单个作业。`StandaloneJobClusterEntryPoint` 是它的类型别名。`start_with_configuration` 根据 `JobGraphSource` 选择入口。

| 作业图来源 | 入口方法 |
| --- | --- |
| 本地文件或内联 JSON | `start_with_job_graph_file` 和 `start_with_job_graph_json` 分别对应 `--job-graph` 和 `--job-graph-json`。 |
| Rust 对象 | `start_with_job_graph` 接收 `JobGraph`，`start_with_serialized_job_graph` 接收 `SerializedJobGraph`。两者均使用 [`JobGraphExecution`](#flink-cluster) 运行有界数值作业。 |
| 未指定作业图 | `start` 根据入口配置生成原有的并行计数作业。 |

两个入口都通过 [`StandaloneRpcCluster` 和 `RestServer`](../../crates/flink-container/src/services.rs) 提供 RPC 和 REST 服务。应用模式不接受第二次提交。`health_probe` 同时检查 REST 与 RPC。会话入口的 `readiness_probe` 与存活检查相同，应用入口还要求作业处于 `Running` 状态。

应用入口用 `job_status` 查询状态，用 `wait_for_job` 获取终态报告。主动调用 `shutdown` 关闭仍在运行的应用时，入口通过原生 `cancel_job` RPC 取消作业。`wait_for_termination` 返回集群退出状态，`ApplicationStatus::process_exit_code` 将其映射到进程退出码。

### flink-kubernetes

**M5-Step1 已签收，M8 全阶段正式签收（53/53 通过）** · [Native Kubernetes 部署](../deployment/resource-providers/native_kubernetes.md)

路径 `crates/flink-kubernetes` · [源码入口](../../crates/flink-kubernetes/src/lib.rs) · [依赖清单](../../crates/flink-kubernetes/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`。启用 `runtime-control` 特性时还依赖 `flink-runtime-control`。
- **外部依赖**　`async-trait`、`serde`、`serde_json`、`tokio`、`tracing`、`rustls`、`tokio-rustls`、`rustls-pemfile`。
- **公开模块**　`client`、`config`、`descriptor`、`driver`、`ha`、[`kubeclient`](../../crates/flink-kubernetes/src/kubeclient/mod.rs)、`manifest`、`model`。

`KubernetesConfigOptions` 读取并校验配置。[`KubernetesClusterDescriptor`](../../crates/flink-kubernetes/src/descriptor.rs) 提供 `deploy_session_cluster`、`deploy_application_cluster`、`retrieve` 和 `kill_cluster`。[`build_jobmanager_manifest`](../../crates/flink-kubernetes/src/manifest.rs) 构建 Deployment、内部 Service、REST Service 和 ConfigMap。`build_taskmanager_pod` 构建 TaskManager Pod。

描述符和驱动通过 [`KubernetesClient`](../../crates/flink-kubernetes/src/client.rs) 访问资源，`FlinkKubeClient` 是该接口的别名。`InMemoryKubernetesClient` 用于内存测试。访问 API Server 时，可通过以下接口创建客户端、监听资源和管理工作节点。

| 模块 | 公开接口与用途 |
| --- | --- |
| [`kubeclient/flink_kube_client_factory.rs`](../../crates/flink-kubernetes/src/kubeclient/flink_kube_client_factory.rs) | `FlinkKubeClientFactory::from_kubeconfig` 和 `in_cluster` 分别从 kubeconfig 和集群内 ServiceAccount 读取凭据，返回 `HttpKubeClient`。[`RustlsKubeTransport`](../../crates/flink-kubernetes/src/kubeclient/transport.rs) 支持 HTTP 和基于 `rustls` 的 HTTPS。 |
| [`kubeclient/http_kube_client.rs`](../../crates/flink-kubernetes/src/kubeclient/http_kube_client.rs) | `HttpKubeClient` 支持 Deployment、Service、Pod、ConfigMap、Lease 的 CRUD 与列举。更新按 `resourceVersion` 执行 CAS，HTTP 409 映射为 `ErrorCode::Fencing`。 |
| [`kubeclient/watch_stream.rs`](../../crates/flink-kubernetes/src/kubeclient/watch_stream.rs) | `HttpKubeClient` 的 `watch_pods` 与 `watch_config_maps` 返回 `KubernetesWatch`。内部监听循环收到 HTTP 410 或流内 410 事件时，[重新列举资源](../deployment/resource-providers/native_kubernetes.md#流式-watch-与版本过期)，补发差异事件并从列表的版本继续监听。 |
| [`driver.rs`](../../crates/flink-kubernetes/src/driver.rs) | `KubernetesResourceManagerDriver::from_flink_kube_client` 返回 `AsyncKubernetesResourceManagerDriver`。后台 Pod Watch 仅自动补建本实例申请、未主动释放的 TaskManager Pod。`next_replacement` 读取补建结果，`shutdown_and_cleanup` 停止监听并清理资源。 |
| [`kubeclient/resources/kubernetes_leader_elector.rs`](../../crates/flink-kubernetes/src/kubeclient/resources/kubernetes_leader_elector.rs) | `KubernetesLeaderElector` 按 `LeaderElectionMode` 选择 Lease 或 ConfigMap。[`KubernetesHaServices`](../../crates/flink-kubernetes/src/ha.rs) 提供 `try_acquire_leadership`、`renew_leadership` 和 `release_leadership`，由调用方驱动选主与续约。 |

同步驱动的 `initialize(true)` 可接管仍在运行的旧 Pod。`request_resource` 和 `release_resource` 分别申请和释放 TaskManager Pod。`reconcile_pods` 返回已丢失或终止的工作节点标识，调用方可据此申请替代 Pod。

[`KubernetesHaConfigMapLeaderElection`](../../crates/flink-kubernetes/src/ha.rs) 使用 ConfigMap 选举主节点。`KubernetesHaMetadataStore` 保存作业图元数据和已完成检查点的外部指针。启用 `runtime-control` 后，`put_runtime_checkpoint` 可从 `CompletedCheckpoint` 读取并保存该指针。

### flink-yarn

**M5-Step1 已签收，M8 全阶段正式签收（32/32 通过）** · [YARN 部署](../deployment/resource-providers/yarn.md)

路径 `crates/flink-yarn` · [源码入口](../../crates/flink-yarn/src/lib.rs) · [依赖清单](../../crates/flink-yarn/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-filesystems`、`flink-runtime-control`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **外部依赖**　`async-trait`、`bytes`、`serde`、`serde_json`、`tokio`、`tracing`、`rustls`、`tokio-rustls`、`rustls-pemfile`。
- **公开模块**　[`client`](../../crates/flink-yarn/src/client/mod.rs)、`cluster`、`config`、`context`、`driver`、[`ipc`](../../crates/flink-yarn/src/ipc/mod.rs)、`mock`、[`security`](../../crates/flink-yarn/src/security/mod.rs)、[`staging`](../../crates/flink-yarn/src/staging/mod.rs)、`types`。

[`YarnClusterDescriptor`](../../crates/flink-yarn/src/cluster/mod.rs) 读取 `YarnConfigOptions`，通过 `YarnClient` 提交应用。`deploy_session_cluster` 和 `deploy_application_cluster` 均返回 `YarnClusterClient`。可用 `get_application_report` 查询应用报告，或用 `kill` 终止应用并清理暂存文件。

[`ApplicationSubmissionContext` 和 `ContainerLaunchContext`](../../crates/flink-yarn/src/context.rs) 分别描述应用提交参数和容器启动参数。M8 的原生部署使用以下接口。

| 模块 | 公开接口与用途 |
| --- | --- |
| [`client/mod.rs`](../../crates/flink-yarn/src/client/mod.rs) | `HttpYarnClient` 实现 `YarnClient`，通过 RM REST v1 管理应用。`HttpAMRMClient` 实现 `AMRMClient`（也导出为 `YarnResourceManagerClient`），`HttpYarnNodeManagerClient` 实现 `YarnNodeManagerClient`。后两者需要 [HTTP/JSON 网关](../deployment/resource-providers/yarn.md#客户端接口)。 |
| [`client/default_yarn_resource_manager_client_factory.rs`](../../crates/flink-yarn/src/client/default_yarn_resource_manager_client_factory.rs) | `DefaultYarnResourceManagerClientFactory` 的 `create_yarn_client` 和 `create_amrm_client` 共享 RM 选择状态与凭据提供者，支持 [HA 切换和 302、307 重定向](../deployment/resource-providers/yarn.md#rm-高可用与重定向)。 |
| [`security/kerberos_delegation_token.rs`](../../crates/flink-yarn/src/security/kerberos_delegation_token.rs) | `YarnSecurityConfig` 接收外部生成的 SPNEGO 票据与 Delegation Token。`StaticDelegationTokenProvider` 使用现有凭据。Rust 调用方可显式使用 `RenewingDelegationTokenManager` 申请和续期令牌。 |
| [`staging/yarn_application_file_uploader.rs`](../../crates/flink-yarn/src/staging/yarn_application_file_uploader.rs) | `YarnApplicationFileUploader` 通过 `FileSystemRegistry` 暂存文件。注册 WebHDFS 后可使用 `hdfs://`。`register_remote_resource` 就地登记已有远端文件，[`LocalResource::verify`](../../crates/flink-yarn/src/staging/yarn_local_resource_descriptor.rs) 校验大小、修改时间和 CRC32。 |
| [`cluster/native_binary_dist.rs`](../../crates/flink-yarn/src/cluster/native_binary_dist.rs) | `NativeBinaryDistribution` 通过 `with_job_graph` 附加作业图，通过 `stage` 登记原生二进制文件、配置与作业图。CLI 默认把 `flink-yarn-am` 本地化为 `flink-jobmanager`，工作进程使用 `flink-taskmanager`。 |
| [`driver/heartbeat_loop.rs`](../../crates/flink-yarn/src/driver/heartbeat_loop.rs) | `YarnHeartbeatLoop::start` 注册 AM 并启动后台心跳，已注册的驱动可用 `spawn`。返回的 `YarnDriverHandle` 提供 `request_resource`、`release_resource`、`wake_up` 和 `shutdown`。 |

[`YarnResourceManagerDriver`](../../crates/flink-yarn/src/driver/mod.rs) 也支持调用方按 `heartbeat_interval` 手动调用 `heartbeat` 处理容器分配。[`MockYarnClient` 和 `MockAMRMClient`](../../crates/flink-yarn/src/mock.rs) 可在内存中共享应用注册信息和调度状态。[`tests/m8_native_staging_and_heartbeat.rs`](../../crates/flink-yarn/tests/m8_native_staging_and_heartbeat.rs) **12/12 通过**，覆盖暂存与回滚、资源校验、心跳唤醒、重试和关闭。

`YarnApplicationState` 实现 `TryFrom<JobStatus>`，可将作业终态 `Finished`、`Failed` 和 `Canceled` 分别转换为 `Finished`、`Failed` 和 `Killed`。

**M11 专项测试**　`flink-yarn` 的 **112/112 项测试通过**。[原生 Java Hadoop YARN 直连](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)覆盖 AM 与 RM 调度器、NM 之间的通信。提交、查询和终止应用仍使用 RM REST v1。

[RM 客户端工厂](../../crates/flink-yarn/src/client/default_yarn_resource_manager_client_factory.rs)的 `create_driver_clients` 根据 `YarnTransportMode` 创建一对客户端，供 `YarnResourceManagerDriver::with_clients` 使用。`HttpJson` 是默认的网关模式。`HadoopIpc(YarnIpcConfig)` 使用 SIMPLE 直连。启用 SASL 时，改用 `create_native_driver_clients` 分别传入调度器和 NM 的 `HrpcAuthConfig`。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`client/native/mod.rs`](../../crates/flink-yarn/src/client/native/mod.rs) | `YarnIpcConfig` 指定调度器地址、AM 注册地址和 RPC 配置。`client` 重新导出该类型、`YarnTransportMode` 和两个原生客户端。`native` 和 `tls` 均为内部模块。 |
| [`client/native/amrm.rs`](../../crates/flink-yarn/src/client/native/amrm.rs) | `NativeYarnAmrmClient` 实现 `AMRMClient`，负责 AM 注册和终态报告。容器申请和释放随 `allocate` 心跳发送。`node_manager_client` 返回配套的 NM 客户端，可使用 RM 签发的容器启动令牌。 |
| [`client/native/node_manager.rs`](../../crates/flink-yarn/src/client/native/node_manager.rs) | `NativeYarnNodeManagerClient` 实现 `YarnNodeManagerClient`，按节点复用连接，另提供 `start_containers`、`get_container_statuses`、`stop_containers` 三个批量接口。通过 [`DefaultYarnNodeManagerClientFactory`](../../crates/flink-yarn/src/client/default_yarn_node_manager_client_factory.rs) 单独创建的原生客户端不共享 AMRM 的容器启动令牌。 |
| [`client/tls.rs`](../../crates/flink-yarn/src/client/tls.rs)、[`client/http.rs`](../../crates/flink-yarn/src/client/http.rs) | `YarnTlsConfig` 配置 [RM REST 与网关的 HTTPS](../deployment/resource-providers/yarn.md#rm-rest-v1-的-https-与双向-tls)，支持自定义 CA、mTLS 和服务器名称校验。HTTP 传输拒绝从 HTTPS 重定向到 HTTP。[`client/wire.rs`](../../crates/flink-yarn/src/client/wire.rs) 负责 JSON 与客户端数据结构之间的转换。 |
| [`ipc::hrpc_client`](../../crates/flink-yarn/src/ipc/hrpc_client.rs) | `HrpcClient` 在一条 TCP 连接上复用 [Hadoop hrpc v9](../deployment/resource-providers/yarn.md#hadoop-hrpc-v9-二进制传输) 调用，按调用 ID 匹配乱序响应。`HrpcConfig::with_auth` 生成带认证策略的 `HrpcClientConfig`。 |
| [`ipc::hadoop_ipc_proto`](../../crates/flink-yarn/src/ipc/hadoop_ipc_proto.rs)、[`ipc::protobuf_wire`](../../crates/flink-yarn/src/ipc/protobuf_wire.rs)、[`ipc::yarn_protos`](../../crates/flink-yarn/src/ipc/yarn_protos.rs) | 分别定义连接和 RPC 头、`ProtoMessage` 编解码接口及 YARN 消息。[`schema.rs`](../../crates/flink-yarn/src/ipc/schema.rs) 提供内部字段声明。原生 AMRM 客户端使用 `ipc::apache` 的字段编号编解码注册响应、分配请求和分配响应。 |
| [`ipc::sasl`](../../crates/flink-yarn/src/ipc/sasl.rs)、[`ipc::sasl_proto`](../../crates/flink-yarn/src/ipc/sasl_proto.rs) | `HrpcAuthConfig` 选择 [TOKEN 或 Kerberos 认证](../deployment/resource-providers/yarn.md#sasl-认证与保护级别)，通过 `RpcSaslProto` 协商。`SaslQop` 支持 `auth`、`auth-int` 和 `auth-conf`，后两者由 [`SaslSecurityLayer`](../../crates/flink-yarn/src/ipc/sasl/layer.rs) 保护后续记录。 |
| [`ipc/sasl/digest.rs`](../../crates/flink-yarn/src/ipc/sasl/digest.rs)、[`ipc/sasl/gssapi.rs`](../../crates/flink-yarn/src/ipc/sasl/gssapi.rs) | TOKEN 使用 DIGEST-MD5。`KerberosConfig` 通过 `GssapiContextProvider` 创建上下文。Linux 的 [`SystemGssapiProvider`](../../crates/flink-yarn/src/ipc/sasl/system_gssapi.rs) 通过系统 MIT Kerberos 库使用 keytab 或票据缓存。 |
| [`security::hadoop_credentials`](../../crates/flink-yarn/src/security/hadoop_credentials.rs) | `HadoopCredentials` 按别名保存令牌和密钥，读写 [`HDTS` v0（Writable）与 v1（Protobuf）](../deployment/resource-providers/yarn.md#hadoop-凭据与委派令牌)。[原生请求转换](../../crates/flink-yarn/src/client/native/wire.rs)将 `DelegationTokens` 中的非空凭据原样写入启动上下文，与 RM 签发的容器启动令牌分开传递。 |

[`tests/https.rs`](../../crates/flink-yarn/tests/https.rs) 验证 RM 的 HTTPS 重定向、通过 mTLS 续期委派令牌及证书错误处理。[`tests/hrpc.rs`](../../crates/flink-yarn/tests/hrpc.rs) 与 [`tests/hrpc/native.rs`](../../crates/flink-yarn/tests/hrpc/native.rs) 使用[回环服务](../../crates/flink-yarn/tests/hrpc/server.rs)验证连接复用、错误传播、网关切换和容器管理。[凭据测试](../../crates/flink-yarn/src/security/tests.rs)核对两种 HDTS 格式，[SASL 回环测试](../../crates/flink-yarn/src/ipc/sasl/loopback.rs)覆盖认证协商和记录保护。

## 三期 M6-Step1（已签收）

以下 6 个 crate 于 2026-12-27 正式签收。前 4 个 crate 共同提供 [Table API 与 SQL](../dev/table/overview.md) 的类型、接口、规划与运行时算子。其余 2 个 crate 分别提供 [DataStream API V2](../dev/datastream-v2/overview.md) 和[指标系统与 Reporter](../ops/metrics.md)。

### flink-table-common

**M6-Step1 已签收** · 表类型与目录契约

路径 `crates/flink-table-common` · [源码入口](../../crates/flink-table-common/src/lib.rs) · [依赖清单](../../crates/flink-table-common/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`serde`、`serde_json`。
- **公开模块**　[`connector`](../../crates/flink-table-common/src/connector/mod.rs) 和 [`factories`](../../crates/flink-table-common/src/factories/mod.rs)。表类型和 `Catalog` Trait 定义在 crate 根。

| 公共契约 | 用途 |
| --- | --- |
| `LogicalType`、`FieldValue` | 分别描述列的逻辑类型和行中的字段值。`LogicalType` 可描述带精度和小数位数的 `Decimal`，当前 `FieldValue` 没有对应的十进制值变体。 |
| `RowKind`、`RowData` | `RowData::insert` 构造插入行，`RowData::with_kind` 可指定变更类型。`RowKind::from_byte` 将 0、1、2、3 分别解析为 `Insert`、`UpdateBefore`、`UpdateAfter`、`Delete`，`short_string` 对应返回 `+I`、`-U`、`+U`、`-D`。 |
| `Column`、`Schema` | `Column::new` 默认允许空值，可用 `not_null` 设为非空。`Schema` 记录列、主键和可选的水位线列，`index_of` 按列名查找下标。 |
| `ObjectIdentifier`、`CatalogTable` | 前者由目录名、数据库名和对象名组成，后者保存表结构、选项和可选注释。 |
| `Catalog` | `name` 和 `default_database` 返回目录名和默认数据库名。异步方法涵盖数据库的创建、列举，以及表的创建、查询、删除和列举。内存实现见 [`flink-table-api`](#flink-table-api)。 |

**M7-Step1 正式签收**　`src/connector/` 定义动态表和格式接口，`src/factories/` 提供工厂注册、查找和建表选项校验。

| 接口与类型 | 用途 |
| --- | --- |
| [`ChangelogMode`](../../crates/flink-table-common/src/connector/changelog_mode.rs) | 用一组 `RowKind` 描述表源可产生或表接收器可接受的变更类型。 |
| [`DynamicTableSource`](../../crates/flink-table-common/src/connector/source/dynamic_table_source.rs)、[`DynamicTableSink`](../../crates/flink-table-common/src/connector/sink/dynamic_table_sink.rs) | `scan_rows` 读取有界输入，`write_rows` 写入一批 `RowData` 并返回写入行数。 |
| [`Format`](../../crates/flink-table-common/src/connector/format/format.rs)、[`DecodingFormat`](../../crates/flink-table-common/src/connector/format/decoding_format.rs)、[`EncodingFormat`](../../crates/flink-table-common/src/connector/format/encoding_format.rs) | `Format` 声明变更模式。解码格式和编码格式根据 `Schema` 分别创建 `RowDataDeserializer` 和 `RowDataSerializer`。 |
| [`Factory`](../../crates/flink-table-common/src/factories/factory.rs)、[`DynamicTableFactory`](../../crates/flink-table-common/src/factories/dynamic_table_factory.rs)、[`FormatFactory`](../../crates/flink-table-common/src/factories/format_factory.rs) | `Factory` 声明工厂标识和必选、可选参数。`DynamicTableSourceFactory` 和 `DynamicTableSinkFactory` 创建表源和表接收器。`DecodingFormatFactory` 和 `EncodingFormatFactory` 创建解码和编码格式。 |
| [`FactoryRegistry`](../../crates/flink-table-common/src/factories/factory_registry.rs)、[`FactoryUtil`](../../crates/flink-table-common/src/factories/factory_util.rs)、[`CreateTableDdl`](../../crates/flink-table-common/src/factories/create_table_ddl.rs) | 注册表按工厂角色和标识查找工厂。`FactoryUtil::parse_create_table_with_options` 将 `CREATE TABLE … WITH (…)` 解析为 `CreateTableDdl`，`validate_table_options` 校验连接器和格式选项。 |

### flink-table-api

**M7 全阶段正式签收** · 本地有界表与[动态表连接器](../connectors/table/overview.md)

路径 `crates/flink-table-api` · [源码入口](../../crates/flink-table-api/src/lib.rs) · [依赖清单](../../crates/flink-table-api/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-table-common`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`serde`、`serde_json`。
- **模块与导出**　公开模块为 [`catalog`](../../crates/flink-table-api/src/catalog/mod.rs)。`environment` 及其子模块 `factories` 和 `sql` 均为内部模块。crate 根导出 `TableEnvironment`、`Table`、`GroupedTable`、`TableResult`、`StatementSet`、`InMemoryCatalog` 和表达式接口，并重新导出 `flink-table-common` 的动态表与工厂接口。

[`TableEnvironment`](../../crates/flink-table-api/src/environment.rs) 默认用 `InMemoryCatalog` 管理元数据。未指定连接器时，行数据保存在本地会话中。`from_values` 校验表结构和输入行，`from_table` 按名称读取表，同名的临时视图优先。`StatementSet::add_insert` 登记写入，`execute` 校验所有目标后再写入，并返回各目标的写入行数。

**M7-Step1 正式签收**　[`src/environment/factories.rs`](../../crates/flink-table-api/src/environment/factories.rs) 为 `TableEnvironment` 提供工厂注册和建表接口。`factory_registry` 返回当前会话共享的 `FactoryRegistry`。直接使用 `TableEnvironment::new()` 时，注册表初始为空。可在该注册表中[注册内置格式和连接器](../connectors/table/overview.md#注册内置工厂)。

| 方法 | 用途 |
| --- | --- |
| `register_table_source_factory`、`register_table_sink_factory` | 分别注册动态表源和表接收器工厂。 |
| `register_decoding_format_factory`、`register_encoding_format_factory` | 分别注册解码和编码格式工厂。 |
| `execute_create_table_sql`、`execute_create_table_sql_async` | 解析带 `WITH` 选项的建表语句，校验选项并创建表。 |
| `create_dynamic_table_source`、`create_dynamic_table_sink` | 按表名查找连接器工厂并创建动态表源或表接收器。 |

**M7-Step2 的动态表读写**　[`src/environment/sql.rs`](../../crates/flink-table-api/src/environment/sql.rs) 提供同步的 `execute_sql` 与异步的 `execute_sql_async`，每次执行一条 `CREATE TABLE`、`DROP TABLE`、`SELECT` 或 `INSERT INTO` 语句。`from_table_projected` 按指定列名和顺序在本地投影。

对于带 `connector` 选项的表，[`from_table` 和 `execute_insert`](../../crates/flink-table-api/src/environment.rs) 分别通过动态表源的 `scan_rows` 和表接收器的 `write_rows` 读写。查询返回有界快照，插入返回实际写入行数。

[`Table`](../../crates/flink-table-api/src/table.rs) 是不可变快照。用 [`col`、`lit` 和 `null_lit`](../../crates/flink-table-api/src/expression.rs) 构造表达式后，可调用 `filter`、`select` 和 `limit` 过滤、投影和限制行数。`group_by` 返回 `GroupedTable`，其 `aggregate` 支持 `sum`、`count`、`min`、`max` 和 `avg`。`Table::execute` 同步返回 `TableResult`，可通过 `rows` 和 `row_count` 查看结果。

**M10 全量正式签收（34/34 通过）**　[Catalog 与 HiveCatalog](../dev/table/hive_catalog.md) 管理目录及表元数据。`TableEnvironment::new` 调用 `register_builtin_catalog_factories` 注册内存目录和 Hive 目录工厂。这个目录工厂注册表与动态表、格式使用的 `FactoryRegistry` 相互独立。

| 模块文件 | 公开接口与行为 |
| --- | --- |
| [`catalog/factory.rs`](../../crates/flink-table-api/src/catalog/factory.rs) | `CatalogRegistry` 注册和查找 `CatalogFactory`，通过 `CatalogFactoryContext` 传递名称与选项。内置工厂包括 `GenericInMemoryCatalogFactory` 和 `HiveCatalogFactory`。 |
| [`environment/sql.rs`](../../crates/flink-table-api/src/environment/sql.rs) | `execute_sql` 和 `execute_sql_async` 支持 `CREATE CATALOG`、`USE CATALOG`、`SHOW CATALOGS` 和 `DROP CATALOG`。也可通过 `catalog_registry`、`register_catalog` 和 `use_catalog` 管理会话目录。 |
| [`catalog/hive/mod.rs`](../../crates/flink-table-api/src/catalog/hive/mod.rs)、[`config.rs`](../../crates/flink-table-api/src/catalog/hive/config.rs) | `HiveCatalog` 实现 `Catalog`，用 `HiveDatabase` 描述数据库。`HiveCatalogConfig` 可指定 `metadata-path` 或 `warehouse` 以启用本地 JSON 持久化。未指定文件、目录或远端地址时使用内存存储。 |
| [`catalog/hive/partition.rs`](../../crates/flink-table-api/src/catalog/hive/partition.rs) | `CatalogPartitionSpec` 和 `HivePartition` 分别描述分区键值和分区元数据。`list_partitions_by_filter` 接受可转换为 `HivePartitionFilter` 的筛选条件。 |
| [`catalog/hive/thrift/mod.rs`](../../crates/flink-table-api/src/catalog/hive/thrift/mod.rs) | `MockHiveMetastoreServer` 在本机回环地址上提供 Thrift 接口子集，使用 `TFramedTransport` 和严格的 `TBinaryProtocol`。可用 `with_metastore_uris` 指定服务地址。 |

`HiveCatalog` 只保存元数据。重新打开本地目录可恢复数据库、表定义和分区，未配置连接器的表数据与临时视图仍属于原会话。Mock 服务未实现 Hadoop 身份验证，也未验证与生产 Hive Metastore 的互通。详见[兼容边界](../dev/table/hive_catalog.md#与-hive-的兼容边界)。

### flink-table-planner

**M6-Step1 已签收** · SQL 解析与计划生成

路径 `crates/flink-table-planner` · [源码入口](../../crates/flink-table-planner/src/lib.rs) · [依赖清单](../../crates/flink-table-planner/Cargo.toml)

- **工作区直接依赖**　`flink-table-common`、`rh-common-error`。
- **外部开发依赖**　`async-trait`、`tokio`。
- **公开模块**　`ast`、`lexer`、`logical`、[`lookup_hint`](../../crates/flink-table-planner/src/lookup_hint.rs)、`optimizer`、`parser`、`physical`、`planner`、[`stream_physical_join`](../../crates/flink-table-planner/src/stream_physical_join.rs)。

[`parse_sql`](../../crates/flink-table-planner/src/parser.rs) 将单条 SQL 语句解析为 `Statement`，支持 `CREATE TABLE`、`SELECT`、`INSERT INTO … VALUES` 和 `INSERT INTO … SELECT` 的语法子集。[`Planner::plan_sql`](../../crates/flink-table-planner/src/planner.rs) 根据 `Catalog` 解析对象名，校验列引用和类型，生成逻辑计划 `RelNode`。规划 `CREATE TABLE` 不会修改目录。

`Planner::plan_exec` 调用 [`Optimizer`](../../crates/flink-table-planner/src/optimizer.rs)，默认依次执行过滤下推规则 `PushFilterIntoTableScanRule` 和列裁剪规则 `PruneColumnsRule`，再生成物理计划 `ExecNode`。如需自定义规则，可将 `Optimizer::with_rules` 创建的优化器用于逻辑计划，再调用 `RelNode::to_exec`。两类计划均可通过 `explain` 查看，生成计划不会执行作业。

**M10 全量正式签收（50/50 通过）**　[`parser/join.rs`](../../crates/flink-table-planner/src/parser/join.rs) 解析 Join 和 `LOOKUP` 提示。[`planner/join.rs`](../../crates/flink-table-planner/src/planner/join.rs) 解析输入表和字段引用，[`planner/join_rules.rs`](../../crates/flink-table-planner/src/planner/join_rules.rs) 提取等值键和剩余条件，选择 `JoinStrategy`。`LogicalJoin` 记录解析后的输入和连接条件，`JoinChangelog` 描述两侧输入和输出的变更模式。

| [物理计划节点](../../crates/flink-table-planner/src/stream_physical_join.rs) | 规划依据 |
| --- | --- |
| `StreamPhysicalJoin` | 普通连接。`key_indices` 按列裁剪后的输入布局解析键列位置。 |
| `StreamPhysicalIntervalJoin` | [区间规则](../../crates/flink-table-planner/src/planner/join_rules/interval_join.rs)提取时间上下界。`IntervalBounds` 表示左时间减右时间的范围。调用 `right_relative_bounds_ms` 可转换为相对左行的右侧区间。 |
| `StreamPhysicalTemporalJoin` | `FOR SYSTEM_TIME AS OF` 引用左表事件时间。要求右表有水位线，等值条件覆盖全部右表主键列。 |
| `StreamPhysicalLookupJoin` | `FOR SYSTEM_TIME AS OF` 引用左表处理时间。要求至少一个跨表等值键。[`LookupHint` 和 `LookupConfig`](../../crates/flink-table-planner/src/lookup_hint.rs) 描述查找模式、缓存和重试。默认模式为 `LookupMode::Sync`。 |

[`stream_joins.rs`](../../crates/flink-table-planner/tests/stream_joins.rs) 的 **16 项**测试覆盖 SQL 到物理计划的转换、谓词下推、时间属性和错误诊断。规划器不会实例化连接器或运行时算子。

### flink-table-runtime

**M6-Step1 已签收** · 行编码与流式表算子

路径 `crates/flink-table-runtime` · [源码入口](../../crates/flink-table-runtime/src/lib.rs) · [依赖清单](../../crates/flink-table-runtime/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-state`、`flink-streaming-runtime`、`flink-table-common`、`rh-common-error`。
- **外部依赖**　`async-trait`、`bytes`、`serde`、`serde_json`、`tokio`。
- **公开模块**　`aggregate`、`binary`、`calc`、`key`、[`operators`](../../crates/flink-table-runtime/src/operators/mod.rs)、`sink`、`window`。

[`BinaryRowData`](../../crates/flink-table-runtime/src/binary.rs) 按 `Schema` 编解码 `RowData`，可用 `get` 读取指定列。`encode_key` 按指定列顺序编码键，忽略 `RowKind`。`CalcOperator` 执行过滤和投影。[`GroupAggregateOperator`](../../crates/flink-table-runtime/src/aggregate.rs) 根据输入变更更新分组结果，`AggregateCall` 支持 `CountStar`、`Count`、`Sum`、`Min` 和 `Max`。

[`TumbleWindowAggregateOperator`](../../crates/flink-table-runtime/src/window.rs) 按事件时间划分滚动窗口。当水位线达到或超过窗口的 `end - 1` 毫秒时间戳时，`advance_watermark` 输出该窗口的结果，已关闭窗口的迟到记录计入 `num_late_records_dropped`。[`ChangelogSinkMaterializer`](../../crates/flink-table-runtime/src/sink.rs) 按主键维护可见行，`current_view` 按主键顺序返回结果。分组、窗口和物化算子均提供 [`snapshot` 与 `restore`](../../crates/flink-table-runtime/src/state.rs)。

**M10 全量正式签收（80/80 通过）**　[`operators::join`](../../crates/flink-table-runtime/src/operators/join/mod.rs) 及 crate 根导出以下[流式 Join](../dev/table/joins.md) 算子。前三个算子实现 `TwoInputStreamOperator`，使用运行时的 `JoinSpec` 指定 `FlinkJoinType`、键列索引、输入列数和可选的 `JoinCondition`。可用 `process_left` 和 `process_right` 直接输入变更行，通过 `snapshot` 和 `restore` 保存和恢复状态。

| 模块文件 | 公开接口与行为 |
| --- | --- |
| [`streaming_join_operator.rs`](../../crates/flink-table-runtime/src/operators/join/streaming_join_operator.rs) | `StreamingJoinOperator` 处理内连接和左、右、全外连接。按匹配数撤回或补发填充 `NULL` 的行，`on_processing_time` 按两侧各自的保留时间清理状态。 |
| [`interval_join_operator.rs`](../../crates/flink-table-runtime/src/operators/join/interval_join_operator.rs) | `IntervalJoinOperator` 仅接受插入行。`IntervalTimeMode` 选择事件时间或处理时间，分别通过 `advance_watermark` 或 `on_processing_time` 推进时钟。 |
| [`temporal_row_time_join_operator.rs`](../../crates/flink-table-runtime/src/operators/join/temporal_row_time_join_operator.rs) | `TemporalRowTimeJoinOperator` 在水位线推进时，为到期的左行查找同键且时间不晚于该行的最新右表版本。支持内连接和左外连接。 |
| [`async_lookup_join_runner.rs`](../../crates/flink-table-runtime/src/operators/join/async_lookup_join_runner.rs) | `AsyncLookupJoinRunner` 通过 `AsyncLookupFunction` 查找维表，提供 `lookup_one` 和 `process_batch`。`AsyncLookupJoinConfig` 指定并发上限、超时、`AsyncOutputMode`、`LookupRetryPolicy` 和可选的 `LookupCacheConfig`。`metrics()` 返回 `LookupCacheMetrics`。 |

[`m10_streaming_joins.rs`](../../crates/flink-table-runtime/tests/m10_streaming_joins.rs) 的 **1 项**测试将订单与账户、支付记录、历史汇率和币种名称依次关联，恢复 Temporal Join 的快照后核对结果及查找缓存命中数。算子由测试代码串联，[SQL Gateway](#flink-sql-gateway) 尚未自动执行 Join 计划。

### flink-datastream

**M6-Step1 已签收** · [DataStream API V2 概览](../dev/datastream-v2/overview.md)

路径 `crates/flink-datastream` · [源码入口](../../crates/flink-datastream/src/lib.rs) · [依赖清单](../../crates/flink-datastream/Cargo.toml)

- **工作区直接依赖**　`flink-connectors`、`flink-core`、`flink-runtime-control`、`flink-state`、`flink-streaming-runtime`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`serde`、`serde_json`、`tokio`。
- **公开模块**　[`translator`](../../crates/flink-datastream/src/translator/mod.rs)。crate 根导出执行环境、数据流、处理函数、上下文、状态声明和水位线类型。

[`ExecutionEnvironment`](../../crates/flink-datastream/src/stream.rs) 用 `from_collection` 或 `from_events` 创建有界 `DataStream`。`map`、`filter`、`flat_map` 定义转换，`key_by` 返回 `KeyedStream`，可用 `reduce` 按键归约。`collect` 立即运行并收集记录，`to_sink` 和 `to_connector` 则登记输出，由 `ExecutionEnvironment::execute` 在本地串行执行。

`process` 接受 `OneInputStreamProcessFunction`。`connect_and_process` 用 `TwoInputNonBroadcastStreamProcessFunction` 连接同一执行环境中的两个流。[处理函数](../../crates/flink-datastream/src/process.rs)通过 `uses_states` 声明所需状态，再经 `PartitionedContext` 访问 `StateManager` 的值、列表和映射状态，或注册处理时间与事件时间定时器。

[`WatermarkDeclaration`](../../crates/flink-datastream/src/watermark.rs) 定义合并策略。`i64` 水位线使用 `Min` 或 `Max`，`bool` 水位线使用 `And` 或 `Or`。`collect_events` 保留记录、水位线和处理时间事件。`RuntimeExecutionMode` 和并行度可供回调读取，本地执行器不会据此创建并行子任务。

**M10 全量正式签收（26/26 通过）**　[编译分布式 JobGraph](../dev/datastream-v2/overview.md#编译为分布式-jobgraph) 时，`ExecutionEnvironment::compile_to_job_graph` 从已登记的输出端回溯，`DataStream::compile_to_job_graph` 则以当前流为终点。两者都不会消费本地输入。

- [`translator/mod.rs`](../../crates/flink-datastream/src/translator/mod.rs) 定义 `JobGraphTranslationConfig`、`CheckpointConfig`、`OperatorConfig` 和 `WatermarkStrategy`。`StreamPartitioner` 支持 `Forward`、`Rebalance` 和 `KeyBy`。启用 `operator_chaining` 可将兼容的连续单输入算子合并到一个顶点。
- [`translator/job_graph_translator.rs`](../../crates/flink-datastream/src/translator/job_graph_translator.rs) 提供 `JobGraphTranslator` 和 `TranslatedJobGraph`。完整计划保留运行时 `JobGraph`、顶点与算子元数据和分区器。`partition_for_key` 根据键组计算目标子任务。
- `TranslatedJobGraph::to_submission_json` 导出 [`flink run` 接受的版本 1 作业图](../deployment/cli.md#jobgraph-格式与执行限制)。该格式仅支持有界数值源与数值聚合，不会传送 Rust 闭包。多进程分区与恢复的测试方式见 [`flink-it`](#flink-it)。

### flink-metrics

**M6-Step1 已签收** · [指标系统与 Reporter](../ops/metrics.md)

路径 `crates/flink-metrics` · [源码入口](../../crates/flink-metrics/src/lib.rs) · [依赖清单](../../crates/flink-metrics/Cargo.toml)

- **工作区直接依赖**　`rh-common-config`、`rh-common-error`、`rh-common-telemetry`。
- **外部依赖**　`parking_lot`、`serde`、`serde_json`、`tokio`、`tracing`。
- **外部开发依赖**　`tracing-subscriber`。
- **公开模块**　无。下列文件均为内部模块，公开类型由 crate 根导出。crate 根还重新导出 [`rh-common-telemetry`](#rh-common-telemetry) 的指标类型与 Trait。

[`MetricsRegistry`](../../crates/flink-metrics/src/snapshot.rs) 实现 `MetricRegistry`。`register_with_labels` 可为同名指标注册不同标签集，`register_meter` 注册速率计，`register_histogram` 注册带统计量的直方图。`snapshot` 返回 `MetricsSnapshot`，其 `readings` 保留速率计的计数和速率，以及直方图的附加统计量。

[`ReporterRegistry`](../../crates/flink-metrics/src/reporter.rs) 注册报告器时调用 `MetricReporter::open`，注销时调用 `close`。`report_all` 将同一份快照交给各报告器，按名称返回 `ReporterResults`。单个报告器失败不会阻止其他报告器运行。

[`PrometheusReporter`](../../crates/flink-metrics/src/prometheus.rs) 的 `render` 将指定快照转为文本，`last_rendered` 返回最近一次上报的文本。[`TracingReporter`](../../crates/flink-metrics/src/tracing_reporter.rs) 为每个指标序列写入一条结构化的 INFO 日志。

应用程序显式注册和调度[报告器](../ops/metrics.md#报告器接口与生命周期)。要让 Prometheus 主动抓取指标，需单独启动 HTTP 导出器。监控延迟时，可按样本范围和统计时段选择[直方图](../ops/metrics.md#生产级直方图m11)。

| 源码文件 | 接口与用途 |
| --- | --- |
| [`prometheus_exporter.rs`](../../crates/flink-metrics/src/prometheus_exporter.rs) | `PrometheusHttpExporter` 按 `PrometheusExporterConfig` 绑定监听地址。`bind` 模式在每次 `GET /metrics` 时实时采集。`bind_cached` 模式返回导出器和可注册的 `PrometheusReporter`，抓取时读取最近一次上报的文本。 |
| [`otel_reporter.rs`](../../crates/flink-metrics/src/otel_reporter.rs) | `OpenTelemetryReporter` 按 `OpenTelemetryReporterConfig` 通过明文 HTTP 推送 OTLP JSON。`payload` 可预览内容，`flush` 在收到 2xx 响应后才更新计数器的增量基线。 |
| [`statsd_reporter.rs`](../../crates/flink-metrics/src/statsd_reporter.rs) | `StatsDReporter` 按 `StatsDReporterConfig` 发送 UDP 数据报。`StatsDTagFormat` 选择标签格式，`packets` 按字节上限打包完整指标行。 |
| [`jmx_reporter.rs`](../../crates/flink-metrics/src/jmx_reporter.rs)、[`object_name.rs`](../../crates/flink-metrics/src/object_name.rs) | `JmxReporterConfig` 设置域名前缀和指标前缀。`JmxReporter` 每次成功上报都替换 `JmxMBeanServer` 的进程内 MBean 树。`ObjectName` 负责对象名和模式匹配，`JmxHttpBridge` 提供只读 JSON 查询。 |
| [`http.rs`](../../crates/flink-metrics/src/http.rs) | Prometheus 导出器与 JMX 桥共用的只读 HTTP 服务，分别提供 `/metrics` 和 `/jmx`。 |
| [`histogram.rs`](../../crates/flink-metrics/src/histogram.rs) | `HistogramWithStatistics::snapshot` 返回带 `HistogramStatistics` 的 `HistogramSnapshot`。`FlinkHistogram` 用最近若干条样本计算分位数，计数和统计量覆盖全部观测值。 |
| [`hdr_histogram.rs`](../../crates/flink-metrics/src/hdr_histogram.rs)、[`tdigest_histogram.rs`](../../crates/flink-metrics/src/tdigest_histogram.rs) | `HdrHistogram` 按范围与有效数字控制精度，`TDigestHistogram` 用加权质心估算有符号样本的分位数。两者均支持 `merge` 和 `reset`。 |
| [`sliding_window.rs`](../../crates/flink-metrics/src/sliding_window.rs) | `SlidingWindowHdrHistogram` 与 `SlidingWindowTDigestHistogram` 共用时间分桶逻辑。读写时清理过期桶，计数、统计量和分位数只覆盖窗口内的样本。 |

[基础指标测试](../../crates/flink-metrics/src/tests.rs)和[报告器测试](../../crates/flink-metrics/src/reporter_tests.rs)核对快照、格式、标签和对象名。[`tests/network.rs`](../../crates/flink-metrics/tests/network.rs) 通过回环网络验证抓取、推送、分包、查询及多报告器共享快照。[`tests/histograms.rs`](../../crates/flink-metrics/tests/histograms.rs) 验证分位数精度、窗口过期、合并和并发快照。

## 三期 M6-Step2 正式签收（2026-12-27）

本步新增的 **101 项测试**全部通过，其中 97 项来自以下 3 个 crate，另有 4 项来自 [`flink-it`](#flink-it)。SQL Gateway 连接规划器与表运行时。Python UDF 桥接和模型推理复用 `flink-table-common` 的类型，由应用分别接入。

### flink-sql-gateway

**M6-Step2 正式签收** · SQL 会话、异步操作与 REST v2 · M6-Step2 签收时 **17/17 通过**（11 项单元测试、5 项 TCP REST 集成测试、1 项文档测试）

路径 `crates/flink-sql-gateway` · [源码入口](../../crates/flink-sql-gateway/src/lib.rs) · [依赖清单](../../crates/flink-sql-gateway/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-connectors`、`flink-formats`、`flink-state`、`flink-table-api`、`flink-table-common`、`flink-table-planner`、`flink-table-runtime`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`parking_lot`、`serde`、`serde_json`、`tokio`（另启用 `net` 和 `io-util`）、`tracing`、`uuid`。
- **公开模块**　[`rest`](../../crates/flink-sql-gateway/src/rest/mod.rs)。crate 根导出 `SqlGatewayService`、`SqlGatewayRestServer`、会话与操作句柄、操作状态和结果类型。

[`SqlGatewayService::open_session`](../../crates/flink-sql-gateway/src/service.rs) 接收 `SessionEnvironment` 并返回 `SessionHandle`。每个会话有独立的 `TableEnvironment`，按提交顺序执行语句。`execute_statement` 返回 `OperationHandle`，可用 `get_operation_status` 查询状态或用 `wait_operation` 等待终态。

**M7 全阶段正式签收**　[创建会话](../../crates/flink-sql-gateway/src/service.rs)时，网关依次调用 [`register_builtin_format_factories`](#flink-formats) 和 [`register_builtin_connector_factories`](#flink-connectors)，再将同一个 `'memory'` 工厂注册为表源工厂和表接收器工厂。使用 `WITH ('connector' = 'memory')` 建表后，读写双方共享该会话中的表数据。[网关测试](../../crates/flink-sql-gateway/src/tests.rs)覆盖建表选项校验以及 JSON 和 CSV 文件表的跨会话写入与回读。

[`OperationStatus`](../../crates/flink-sql-gateway/src/operation.rs) 区分初始化（`Initialized`）、排队（`Pending`）、运行（`Running`）和四种终态（`Finished`、`Canceled`、`Closed`、`Error`）。`cancel_operation` 可取消尚未完成的操作。

`fetch_results` 从令牌 `0` 开始分页，按 `ResultSet` 的 `next_token` 继续读取。`ResultType` 区分 `NotReady`、`Payload` 和 `Eos`。读完后调用 `close_operation` 释放结果缓冲区。`close_session` 关闭会话及其操作。

内部 [`engine` 模块](../../crates/flink-sql-gateway/src/engine/mod.rs)使用 `flink-table-common` 的表类型和 `flink-table-api` 的会话环境，将 `flink-table-planner` 生成的物理计划映射到 `flink-table-runtime` 算子。网关支持 `CREATE TABLE`、`SELECT ... WHERE ... GROUP BY`、`TUMBLE` 和 `INSERT INTO`，通过 `TableEnvironment::from_table` 读取本地有界输入，通过 `execute_insert` 写入目标表。普通分组查询默认返回物化结果，可在会话或单条语句中设置 `sql-client.execution.result-mode=changelog` 以读取回撤流。

[`SqlGatewayRestServer::bind`](../../crates/flink-sql-gateway/src/rest/http.rs) 启动独立的 REST v2 服务。以下 [8 条路由](../../crates/flink-sql-gateway/src/rest/mod.rs)中的 `:id` 和 `:op` 分别表示会话和操作句柄。

| REST v2 路由 | 用途 |
| --- | --- |
| `GET /v2/info` | 查询产品名称和版本。 |
| `POST /v2/sessions` | 创建会话。 |
| `DELETE /v2/sessions/:id` | 关闭会话及其操作。 |
| `POST /v2/sessions/:id/statements` | 提交一条 SQL 语句，获取操作句柄。 |
| `GET /v2/sessions/:id/operations/:op/status` | 查询操作状态。 |
| `GET /v2/sessions/:id/operations/:op/result/:token` | 按令牌读取一页结果，按 `nextResultUri` 继续读取。 |
| `POST /v2/sessions/:id/operations/:op/cancel` | 取消操作。 |
| `DELETE /v2/sessions/:id/operations/:op/close` | 关闭操作并释放结果缓冲区。 |

**M10 签收基线（20/20 通过）**　[SQL 客户端](#flink-sql-client)和 [JDBC 风格驱动](#flink-sql-jdbc-driver)通过 REST v2 访问网关。网关仍在本地执行有界查询，尚未将四类流式 Join 的物理计划转换为运行时算子。

### flink-python

**M6-Step2 正式签收** · Python 用户自定义函数（UDF）桥接 · **43/43 通过**（42 项单元测试、1 项文档测试）

路径 `crates/flink-python` · [源码入口](../../crates/flink-python/src/lib.rs) · [依赖清单](../../crates/flink-python/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-table-common`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`bytes`、`serde`、`serde_json`、`tokio`（另启用 `net`、`io-util`、`process`）、`tracing`。
- **外部开发依赖**　`tokio`（另启用 `test-util`）。
- **公开模块**　[`api`](../../crates/flink-python/src/api/mod.rs)、[`arrow_ipc`](../../crates/flink-python/src/arrow_ipc/mod.rs)、`config`、`environment`、[`fn_execution`](../../crates/flink-python/src/fn_execution/mod.rs)、`ipc`、`runner`、`transport`、`udf`、`worker`、`worker_pool`。

[`PythonConfigOptions`](../../crates/flink-python/src/config.rs) 读取并校验配置。[`PythonEnvManager::open`](../../crates/flink-python/src/environment.rs) 创建私有工作目录，暂存本地文件和依赖清单，可[解压](../../crates/flink-python/src/unpack.py)打包的 venv 或 conda 环境。`prepare` 还会校验解释器，并通过 [`requirements.py`](../../crates/flink-python/src/requirements.py) 按清单安装依赖，支持[离线安装和缓存](../dev/python/overview.md#离线安装-requirements)。[`PythonUdfDescriptor`](../../crates/flink-python/src/udf.rs) 描述函数类型、导入路径或序列化内容，以及输入和输出的逻辑类型。

[`ipc`](../../crates/flink-python/src/ipc/mod.rs) 使用带长度前缀的跨进程二进制帧。**10 字节帧头**依次为大端 `u32` 载荷长度（不含帧头）、`u8` 魔数与版本（`0xf1`）、`u8` 帧类型（`kind`）和大端 `u32` 指令或批次 ID。`kind` 取值为 `1`（请求）、`2`（响应）、`3`（数据）或 `4`（定时器）。

[`WorkerChannel`](../../crates/flink-python/src/transport.rs) 通过 `PythonWorkerTransport` 收发帧，支持内存流、TCP 流和 Unix 域套接字。`FrameDecoder` 增量解码，`encode_row_batch` 和 `decode_row_batch` 在字节与成批的 `RowData` 之间转换。

[`PythonFunctionRunner`](../../crates/flink-python/src/runner.rs) 在 `open` 时注册函数，`process_element` 发送记录，批次可按记录数或时间自动结束。`finish_bundle` 和 `close` 返回尚未取走的输出。`local` 使用 [`LocalMockPythonWorker`](../../crates/flink-python/src/worker.rs)，仅调用通过 `register_handler` 注册的 Rust 函数，不直接执行 Python 代码。

**M11 专项测试**　`flink-python` 的 **98/98 项测试通过**。使用 [`PythonFunctionRunner::process`](../dev/python/overview.md#执行-python-用户自定义函数) 启动独立解释器，或通过 [Worker 进程池](../dev/python/overview.md#复用-python-worker-进程)复用进程。只应执行可信的函数和计划。

| 模块与源码 | 接口与行为 |
| --- | --- |
| [`worker.rs`](../../crates/flink-python/src/worker.rs)、[`fn_execution/worker.py`](../../crates/flink-python/src/fn_execution/worker.py) | `PythonProcessTransport::spawn` 调用 `PythonEnvManager::prepare`，启动解释器并通过标准输入、输出管道交换帧。Worker 执行标量函数、表函数、聚合函数和处理函数。 |
| [`fn_execution/mod.rs`](../../crates/flink-python/src/fn_execution/mod.rs) | 为 `PythonFunctionRunner` 提供按键聚合接口。`process_keyed_rows` 更新或撤回记录，`get_value` 读取结果。调用方通过 `snapshot_state` 和 `restore_state` 保存、恢复所有键的累加器。 |
| [`worker_pool.rs`](../../crates/flink-python/src/worker_pool.rs) | `PythonWorkerPoolConfig` 设置进程数、借用超时、健康检查和重启上限。`PythonWorkerPool::acquire` 返回独占的 `PooledWorkerGuard`，`metrics` 返回 `WorkerPoolMetrics`。崩溃恢复后仅重放确定性调用，外部写入需保证幂等。 |
| [`arrow_ipc/mod.rs`](../../crates/flink-python/src/arrow_ipc/mod.rs)、[`arrow_ipc/stream.rs`](../../crates/flink-python/src/arrow_ipc/stream.rs) | `ArrowRecordBatch` 由 `ArrowSchema` 和等长的 `ArrowArray` 列组成。支持 `Int64`、`Float64`、`Utf8`、`Boolean` 四种扁平列。`encode_arrow_ipc_batches` 和 `decode_arrow_ipc_stream` 编解码多批次流，内部使用 [FlatBuffers 元数据](../../crates/flink-python/src/arrow_ipc/flatbuffer.rs)。 |
| [`udf.rs`](../../crates/flink-python/src/udf.rs)、[`fn_execution/arrow_ipc.py`](../../crates/flink-python/src/fn_execution/arrow_ipc.py) | `VectorizedPythonUdf`（别名 `PandasScalarFunction`）描述[向量化标量函数](../dev/python/overview.md#使用-arrow-执行向量化-udf)。`process_vectorized` 启动独立执行器，`execute_vectorized_pooled` 复用进程。Worker 默认按列传递列表，可选用 `pandas.Series`。 |
| [`api::datastream`](../../crates/flink-python/src/api/datastream.rs) | `PythonStreamExecutionEnvironment::from_collection` 创建 `PythonDataStream`。`DataStreamBindingPlan` 支持 `map`、`flat_map`、`filter`、`key_by` 和 `process`。 |
| [`api::table`](../../crates/flink-python/src/api/table.rs) | `PythonTableEnvironment` 注册函数，通过 `from_elements` 创建 `PythonTable`。`TableBindingPlan` 支持标量投影、表函数展开、分组聚合和 `select_vectorized`。 |

两类[绑定计划](../dev/python/overview.md#使用-python-api-绑定)均可通过 `to_json` 和 `from_json` 保存和恢复，在 Rust 端对本地有界集合执行。当前不生成分布式作业图，通信帧也不兼容 Beam Fn API 的端口协议。详见 [PyFlink 实现边界](../dev/python/overview.md#实现边界)。

测试位于 `src/tests/`。[进程执行](../../crates/flink-python/src/tests/process.rs)与[依赖分发](../../crates/flink-python/src/tests/distribution.rs)验证真实解释器、聚合状态恢复和环境准备。[进程池](../../crates/flink-python/src/tests/worker_pool.rs)、[Arrow IPC](../../crates/flink-python/src/tests/arrow_ipc.rs)、[向量化执行](../../crates/flink-python/src/tests/vectorized.rs)和 [API 绑定](../../crates/flink-python/src/tests/bindings.rs)分别覆盖崩溃重放、空值位图、批次切分和计划恢复。

### flink-models

**M6-Step2 正式签收** · 模型目录与行级推理（Flink 2.0.0 FLIP-437） · **37/37 通过**（17 项单元测试、19 项集成测试、1 项文档测试）

路径 `crates/flink-models` · [源码入口](../../crates/flink-models/src/lib.rs) · [依赖清单](../../crates/flink-models/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-table-common`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`parking_lot`、`serde`、`serde_json`、`tokio`、`tracing`。
- **公开模块**　无。crate 根导出模型描述、目录、提供方、推理接口、执行配置和统计类型，并重新导出表类型。

[`ModelDescriptor::builder`](../../crates/flink-models/src/catalog.rs) 返回 `ModelDescriptorBuilder`，用于设置提供方和输入、输出表结构。`CatalogModel` 将 `ModelDescriptor` 绑定到 `ObjectIdentifier`，`ModelCatalog` 按完整名称在内存中注册和查找模型。[`ModelSchema`](../../crates/flink-models/src/schema.rs) 按列位置校验行的字段数、类型和可空性。

[`ModelProviderRegistry`](../../crates/flink-models/src/provider.rs) 按名称注册和查找 `ModelProvider`。`sync_runner` 创建实现 `PredictFunction` 的 `SyncInferenceRunner`，`async_runner` 创建实现 `AsyncPredictFunction` 的 `AsyncInferenceRunner`。[`MockModelProvider` 和 `MockPredictFunction`](../../crates/flink-models/src/mock.rs) 用于本地模拟，接入外部模型服务需提供相应实现。

[`InferenceConfig`](../../crates/flink-models/src/config.rs) 控制批大小、异步并发上限、超时和重试策略 `RetryPolicy`。可选的 `CacheConfig` 指定缓存容量、有效期和淘汰策略 `CachePolicy`（LRU 或 FIFO）。[推理执行器](../../crates/flink-models/src/inference.rs)按输入顺序返回预测行，`metrics` 返回 `InferenceMetrics`，其中包含重试、超时和缓存统计 [`CacheStats`](../../crates/flink-models/src/cache.rs)。

## 集成测试

### flink-it

路径 `crates/flink-it` · [源码入口](../../crates/flink-it/src/lib.rs) · [依赖清单](../../crates/flink-it/Cargo.toml)

- **Flink 对应模块**　`flink-runtime` 的 `runtime/minicluster`，`flink-test-utils-parent/flink-test-utils` 的 `test/junit5` 和 `test/util`，以及 `flink-tests` 的 `test/checkpointing`、`test/recovery` 和 `test/streaming`。
- **工作区直接依赖**　`flink-core`、`flink-network`、`flink-rpc`、`flink-runtime-control`、`flink-streaming-runtime`、`rh-common-error`。
- **工作区开发依赖**　`flink-clients`、`flink-cluster`、`flink-container`、`flink-kubernetes`、`flink-yarn`、`flink-datastream`、`flink-metrics`、`flink-table-api`、`flink-table-common`、`flink-table-planner`、`flink-table-runtime`、`flink-connectors`、`flink-filesystems`、`flink-formats`、`flink-libraries`、`flink-state`、`flink-state-forst`、`flink-state-rocksdb`、`flink-statebackend-heap-spillable`、`flink-state-processing-api`、`flink-queryable-state`、`flink-external-resources`、`flink-dist`、`flink-quickstart`、`rh-common-config`、`rh-common-fs`、`rh-common-telemetry`。
- **外部开发依赖**　`bytes`、`serde_json`、`tokio`。
- **公开模块**　[`bench`](../../crates/flink-it/src/bench.rs)（M3 已签收）、[`cluster_harness`](../../crates/flink-it/src/cluster_harness.rs)、[`golden`](../../crates/flink-it/src/golden.rs)。

`cluster_harness::ProcessClusterHarness` 在隔离目录中启动和回收子进程，通过 `ManagedProcess` 等待退出并读取标准输出与错误输出。crate 根的 `ChaosHarness::install` 将 `RpcFaultInjector` 和 `NetworkFaultInjector` 分别安装到 RPC 服务和 Shuffle 环境。

**仅 Trait 占位**　`IntegrationHarness` 定义集群启停、提交 `JobGraph` 和查询作业状态的接口。`ProcessClusterHarness` 和 `ChaosHarness` 是独立的测试工具，均未实现该 Trait。

`golden` 提供 WordCount、窗口和键控状态恢复的样例及校验函数。

**M3 已签收**　`bench` 为与 Java Flink 2.0.0 的基准对比提供 Rust 侧的单线程测试函数。`word_count` 按批次采样延迟，`keyed_state` 按记录采样。`Metrics` 记录吞吐量、延迟分位数和进程峰值常驻内存（RSS）等指标。

[`m3_unaligned_and_savepoint.rs`](../../crates/flink-it/tests/m3_unaligned_and_savepoint.rs) 验证水位线对齐、HashMap 保存点跨并行度恢复（2 → 3 → 2）和反压下非对齐检查点的 TCP 输入、输出队列回放。

**M4-Step1 已签收**　[`m3_rest_and_savepoint_e2e.rs`](../../crates/flink-it/tests/m3_rest_and_savepoint_e2e.rs) 覆盖常驻进程的 REST 保存点操作和 RocksDB、ForSt 后端的跨进程保存点恢复（2 → 3 → 2）。

**M4-Step2 已签收**　`cluster_harness::resolve_cluster_binary` 通过 `resolve_workspace_binary` 刷新测试所用的集群二进制文件。新增的 [`m4_changelog_and_web_cli.rs`](../../crates/flink-it/tests/m4_changelog_and_web_cli.rs) 覆盖 Changelog 恢复、Web UI 与 CLI 交互，以及 JSON 和 CSV 文件读写。

**M5-Step1 已签收**　[`m5_deploy_and_cancel_e2e.rs`](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs) 验证入口探针、RPC 和 REST 取消后的槽位复用、Kubernetes Pod 恢复与 HA 清理，以及 YARN 文件暂存、容器扩缩和失败上限。[`m5_connectors_and_cep_e2e.rs`](../../crates/flink-it/tests/m5_connectors_and_cep_e2e.rs) 验证文件分片、CEP 快照和文件提交的联合恢复，并用 Socket 输入检查乱序处理与超时侧输出。

**M6-Step1 已签收**　`m5_deploy_and_cancel_e2e` 也在本步签收的测试范围内。

**M6-Step2 正式签收（2026-12-27）**　[`m6_sql_and_datastream_e2e.rs`](../../crates/flink-it/tests/m6_sql_and_datastream_e2e.rs) 新增的端到端验收测试 **4/4 通过**。

| 测试函数 | 验证内容 |
| --- | --- |
| `sql_group_retractions_materialize_the_table_api_result` | SQL 分组聚合的回撤流经物化后，结果与 Table API 一致。 |
| `sql_tumble_checkpoint_replays_only_uncommitted_windows` | `TUMBLE` 滚动窗口从检查点恢复后只重放未提交的窗口。 |
| `aligned_inputs_drive_keyed_balances_and_both_timer_clocks` | 双输入水位线对齐后，按键核对账户余额及处理时间、事件时间定时器的输出。 |
| `prometheus_scrapes_live_datastream_metrics_across_batches` | 跨批次核对 DataStream 计数器、Gauge 和延迟分位数的 Prometheus 文本输出。 |

**M7-Step1 正式签收（8/8 通过）**　[`m7/remote_fs_mock_server.rs`](../../crates/flink-it/tests/m7/remote_fs_mock_server.rs) 为 WebHDFS、S3 和 OSS 提供本地模拟服务。[`m7_remote_fs_and_formats_e2e.rs`](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs) 验证远端文件操作、状态文件与元数据的发布顺序、按 URI 恢复检查点，以及 Parquet、ORC、Avro 和 Protobuf 的行数据与列投影结果。

**M7 全阶段正式签收**　[`m7_connectors_and_sql_2pc_e2e.rs`](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) 覆盖动态表读写与两阶段提交。下表列出其中四个用例。

| 测试函数 | 验证内容 |
| --- | --- |
| `sql_datagen_round_trips_filesystem_formats_and_kafka_json` | 用 SQL 将 DataGen 生成的行写入 `filesystem` 表并回读，逐一核对 Parquet、ORC、Avro、Protobuf 和 JSON 五种格式，再验证 Kafka JSON 读写与消费组位点。 |
| `sql_hbase_column_families_feed_jdbc_batched_primary_key_upserts` | 按列族读取 HBase 数据，批量写入 JDBC 表并核对按主键更新的结果。 |
| `kafka_v2_checkpoint_abort_and_disk_restore_deliver_exactly_once` | 将三个流算子注册到检查点协调器，验证预提交隔离、检查点中止时的回滚与磁盘恢复后的重放。 |
| `kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` | Unix 上重新执行测试二进制文件，以子进程模拟 TaskManager 并连接本地 [`KafkaMockServer`](../../crates/flink-it/tests/m7/connectors_mock_server.rs)。预提交后用 `SIGKILL` 终止子进程，验证恢复后六条已提交记录无丢失、无重复。 |

**M8 全阶段正式签收（8/8 通过）**　[`tests/m8_yarn_and_k8s_protocol_e2e.rs`](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs) 覆盖以下四组场景。

| 场景 | 代表用例与验证范围 |
| --- | --- |
| 作业图文件与 REST 提交 | `jobgraph_json_file_runs_custom_dag` 和 `rest_submits_and_executes_custom_dag` 通过两个入口执行同一张四顶点作业图。两个分区的和分别为 13 和 8，最小值与最大值汇合后求和，结果均为 21。 |
| CLI 部署计划 | `deployment_cli_validates_all_four_targets` 校验 YARN 和 Kubernetes 各自的会话与应用部署参数。 |
| Kubernetes 协议 | [本地 Mock API Server](../../crates/flink-it/tests/m8/k8s_mock_server.rs) 覆盖资源读写与过期版本冲突、Pod Watch 重新列举与续传、Lease 续约与交接。 |
| YARN 协议 | `yarn_session_native_lifecycle` 和 `yarn_application_native_lifecycle` 对接[本地 Mock RM、AMRM 和 NM](../../crates/flink-it/tests/m8/yarn_mock_server.rs)，验证暂存、应用提交、容器分配与清理。 |

[冒烟脚本](../../tools/m8-cluster-smoke.sh)的 `--dry-run` 只做离线自检。协议测试和离线自检不代表已通过生产集群互通验收。

**M9 全阶段正式签收**　两组端到端测试覆盖以下场景。Unix 故障用例重新执行测试程序，以子进程运行执行器或流任务。

| 测试文件 | 验证范围 |
| --- | --- |
| [`m9_blob_heartbeat_and_compression_e2e.rs`](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs) | 在 WebHDFS 模拟服务上验证 Blob 缓存淘汰、重启读回和按作业清理。用 `SIGSTOP` 暂停执行器，验证超时摘除和替代执行器从检查点恢复。对 LZ4 和 Zstd 分别检查 TCP 字节节省比例、原样透传与损坏帧拒绝。 |
| [`m9_shuffle_unaligned_and_spillable_e2e.rs`](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) | 验证 Blocking 并发重读和重开、Hybrid 两种溢写策略下的快慢消费者、`SIGKILL` 后先回放通道状态再消费新输入，以及在 1 KiB 热条目预算下写入 1,024 个键并用两种后端恢复同一快照。 |

**M10 全量正式签收**　`flink-it` 共 **90/90 通过**，其中 [`m10_sql_joins_and_distributed_e2e.rs`](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) **6/6 通过**。

| 测试函数 | 验证范围 |
| --- | --- |
| `streaming_joins_retraction_lookup_cache_and_checkpoint_recovery` | 验证普通连接的回撤和状态过期、区间边界、时态版本选择及三种双输入算子的快照恢复。用本地 JDBC、HBase Mock 服务验证异步查找顺序、缓存和超时重试。 |
| `hive_catalog_thrift_mock_partitions_and_restart_recovery` | 分别重新连接同一 Mock Thrift 服务和重新打开本地仓库，核对数据库、表、分区筛选及规划器读取的表结构。 |
| `sql_client_and_jdbc_driver_query_live_sql_gateway_v2` | 两个客户端连接同一个 Rust SQL Gateway，在独立会话中建表、插入和查询，核对三种显示模式、参数绑定、元数据、分页、空值与回撤流。 |
| `datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery` | 测试程序重新执行自身，启动两个子进程，按作业图的键组分区。用 `SIGKILL` 终止其中一个进程后，从同一文件系统检查点恢复归约结果和 CEP 匹配状态。未启动独立的 `flink-taskmanager`。 |
| `flink_run_cli_flags_and_generic_jobgraph_rest_e2e` | 通过 `run_cli` 向本地会话提交作业图，核对并行度覆盖、保存点恢复、未映射状态、动态属性、Detached 取消及 Attached 完成结果。 |
| `runtime_web_plan_backpressure_flamegraph_logs_and_spa_e2e` | 通过 HTTP 向使用 `InMemoryBackend` 的独立监控服务提交原生图，读取作业计划、反压、火焰图、日志和首页。未在浏览器中执行脚本。 |

**M11 专项测试**　[`tests/m11_metrics_python_and_yarn_native_e2e.rs`](../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs) 使用本机回环服务和 Python 子进程。Python 用例单独构建并链接 `flink-python`，该 crate 未列入 `flink-it` 的直接开发依赖。

| 测试函数 | 验证范围 |
| --- | --- |
| `metrics_multi_reporters_and_one_million_sample_histogram_accuracy_e2e` | 核对 Prometheus 抓取、OTLP JSON、StatsD 数据报和 JMX 属性。在该用例的 100 万条样本上，检查 HDR 和 TDigest 的 P50、P95、P99、P999 相对误差均小于 1%。 |
| `python_worker_pool_reuse_and_sigkill_self_healing_e2e` | 让 UDF、UDTF 和 UDAF 复用同一解释器。用 `SIGKILL` 终止 Worker 后，检查替换进程的 ID、计算结果、重启计数和关闭后的进程回收。 |
| `pyflink_arrow_ipc_vectorized_udf_and_datastream_table_bindings_e2e` | 用带空值的多批次 Arrow 流执行向量化 UDF。将 DataStream 和 Table 计划分别转为 JSON 再恢复，核对按键处理、分组聚合及向量化投影的结果。 |
| `webhdfs_https_and_yarn_native_hrpc_v9_lifecycle_e2e` | 通过 HTTPS 验证 WebHDFS 两跳读写和 RM 应用 ID 申请，再通过 SIMPLE 验证 hrpc v9 的 AM 注册、容器分配、启动、心跳、停止与注销。 |
| `yarn_native_hrpc_v9_sasl_kerberos_qop_e2e` | 用 TOKEN 的 `auth-int` 和 Kerberos/GSSAPI 的 `auth-conf` 验证 AMRM 和 NM 调用，检查客户端能否拒绝被篡改的响应。用例使用 `TokenGssapiProvider`，未连接真实 KDC。 |

架构复核还覆盖了 [`tools/yarn_native_interop_smoke.sh`](../../tools/yarn_native_interop_smoke.sh)。在[目标集群联调](../deployment/resource-providers/yarn.md#真实集群联调)时，脚本只读检查 RM 集群信息、WebHDFS 根目录状态和一个 NM。NM 可选 HTTP 或 hrpc v9，原生探针仅以 SIMPLE 查询空容器列表。脚本不提交应用、不注册 AM，也不分配或启动容器。

#### M12 端到端验收

[`tests/m12_state_queryable_external_and_dist_e2e.rs`](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) 随 M12 正式签收，**5/5 通过**。这 5 项属于 `flink-it`，与各 crate 的单项复核分开统计。

| 测试函数 | 验证范围 |
| --- | --- |
| `savepoint_offline_rewrite_and_restore_across_backends_e2e` | 用 [State Processor API](#flink-state-processing-api) 按算子 UID 改写值、列表和映射，删除一个键。移除源保存点后，分别用 HashMap 和内嵌 RocksDB 恢复，核对改写结果及另一个算子的原始状态。 |
| `queryable_state_real_tcp_concurrent_lookup_and_shutdown_e2e` | 8 个 [Queryable State 客户端](#flink-queryable-state)通过本机 TCP 代理并发查询值和映射。验证不同连接可以复用相同请求 ID，查询缺失的键或未知作业后仍能继续查询，停服后两个端口均可重新绑定。 |
| `external_resources_gpu_discovery_quota_and_slot_exposure_e2e` | 用模拟 GPU 标识和资源管理器分配的两个任务槽，验证[设备发现与配额](#flink-external-resources)。超额申请不消耗设备，DataStream 算子只能查询本次分配的句柄，槽位复用后旧提供方的查询被拒绝。 |
| `distribution_archive_and_session_cluster_e2e` | 在 Unix 上用 [`flink-dist`](#flink-dist) 组装、打包并解压发行目录，核对清单和执行权限。通过 `FLINK_BIN_DIR` 提供预编译程序，用解压后的脚本启动会话集群，经 REST 确认 1 个 TaskManager 和 1 个可用槽。停机后检查进程退出、PID 文件清理和端口释放。 |
| `quickstart_datastream_v2_and_table_sql_e2e` | 用 [`flink-quickstart`](#flink-quickstart) 分别生成 `DataStreamV2` 和 `TableSql` 工程，逐一比对每个工程的 4 个文件与内存预览，检查依赖、作业入口、配置和 README。该用例未编译或执行生成的工程。 |

## M9 可溢写堆状态后端

### flink-statebackend-heap-spillable

**第 35 个 crate，M9 全阶段正式签收** · [状态后端](../ops/state/state_backends.md#spillablestatebackend) · [配置参考](../deployment/config.md#可溢写堆状态后端)

路径 `crates/flink-statebackend-heap-spillable` · [源码入口](../../crates/flink-statebackend-heap-spillable/src/lib.rs) · [依赖清单](../../crates/flink-statebackend-heap-spillable/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-state`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **公开模块**　[`config`](../../crates/flink-statebackend-heap-spillable/src/config.rs) 和 [`metrics`](../../crates/flink-statebackend-heap-spillable/src/metrics.rs)。crate 根还导出 `SpillableStateBackend`、`SpillableKeyedStateBackend` 和 `SpillableSnapshot`。

[`SpillableStateBackend`](../../crates/flink-statebackend-heap-spillable/src/backend.rs) 实现 `StateBackend<K>`。可用 `new` 传入 `SpillableOptions`，或用 `from_configuration` 读取 `state.backend.spillable.*`。`create_keyed_state_backend` 创建同步 V1 键控后端，支持值、列表、映射、归约和聚合状态。算子状态沿用 `DefaultOperatorStateBackend`。

| 职责 | 接口与行为 |
| --- | --- |
| 热条目与溢写 | [堆管理逻辑](../../crates/flink-statebackend-heap-spillable/src/heap.rs)默认使用 64 MiB 热条目预算，超过 85% 时按 LRU 溢写，目标为 65%。超过整个预算的单条记录直接落盘。启用后台溢写后，写入仍受预算上限约束。索引、临时缓冲区和快照引用另占内存。 |
| 本地文件与统计 | 每个实例在私有目录维护[只追加的段文件](../../crates/flink-statebackend-heap-spillable/src/spill_store.rs)，默认读回时校验 CRC32。`compact_spill_segments` 重写有效记录。`stats()` 返回 `SpillStats`，可查看 `hot_bytes`、`disk_bytes`、`spill_count` 和 `reload_count`。 |
| 快照与恢复 | [`SpillableSnapshot`](../../crates/flink-statebackend-heap-spillable/src/checkpoint.rs) 固定热条目字节和冷条目文件引用。检查点和保存点均按键组合并写出独立的 `FKGS` 全量流。[恢复](../../crates/flink-statebackend-heap-spillable/src/checkpoint/restore.rs)时校验键组索引和 CRC32，无需原溢写目录。 |

[后端测试](../../crates/flink-statebackend-heap-spillable/tests/spillable_backend.rs)对五种状态逐字节比较快照，并验证与 `HashMapStateBackend` 的双向恢复。

## M10 SQL 客户端与 JDBC 风格驱动

两个 crate 均已随 M10 全量签收。它们通过 HTTP 访问 [SQL Gateway REST v2](#flink-sql-gateway)。命令行和 Rust 示例见 [SQL 客户端与 JDBC 风格驱动](../dev/table/sql_client_and_jdbc.md)。下表中的文件路径均相对于各自的 `src/` 目录。

### flink-sql-client

**第 36 个 crate，M10 全量正式签收（19/19 通过）** · [源码入口](../../crates/flink-sql-client/src/lib.rs) · [依赖清单](../../crates/flink-sql-client/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-sql-gateway`、`flink-table-common`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`serde`、`serde_json`、`tokio`（启用 `net` 和 `io-util`）。
- **公开模块**　`cli` 和 `gateway`。crate 根导出 `CliClient`、`CliOptions`、`ResultMode`、`Executor`、`ResultColumn`、`ResultRow` 和 `StatementResult`。

| 模块文件 | 公开类型与用途 |
| --- | --- |
| [`lib.rs`](../../crates/flink-sql-client/src/lib.rs) | 定义结果模式配置键常量 `RESULT_MODE`。另导出 `Configuration`、`OperationHandle`、`OperationStatus`、`ResultKind`、`RowKind`、`SessionEnvironment`、`SessionHandle`、`Result` 和 `RhError`。 |
| [`bin/flink-sql-client.rs`](../../crates/flink-sql-client/src/bin/flink-sql-client.rs) | 二进制入口。用 `CliOptions::parse` 解析参数，再用 `run` 接入标准输入和输出。 |
| [`cli/mod.rs`](../../crates/flink-sql-client/src/cli/mod.rs) | 导出 `CliClient`、`CliOptions`、`Mode` 和 `ResultMode`。`Mode` 位于 `cli` 模块。 |
| [`cli/cli_options.rs`](../../crates/flink-sql-client/src/cli/cli_options.rs) | `CliOptions` 和 `Mode` 选择默认的 `embedded` 模式或 `gateway --endpoint <url>`。`-i` 指定初始化脚本，`-f` 与 `-e` 分别执行文件和内联语句，二者互斥。 |
| [`cli/cli_client.rs`](../../crates/flink-sql-client/src/cli/cli_client.rs) | `CliClient::run_repl` 在一条语句失败后继续接受输入。`run_script` 和 `execute_script` 在首个错误处停止。调用 `close` 关闭会话。 |
| [`cli/sql_parser.rs`](../../crates/flink-sql-client/src/cli/sql_parser.rs) | `SqlParser` 和 `split_statements` 按语句边界拆分脚本，识别引号和注释中的分号。 |
| [`cli/result_view.rs`](../../crates/flink-sql-client/src/cli/result_view.rs) | `ResultMode` 提供 `Table`、`Changelog`、`Tableau` 三种[结果显示模式](../dev/table/sql_client_and_jdbc.md#显示查询结果)。 |
| [`cli/catalog.rs`](../../crates/flink-sql-client/src/cli/catalog.rs) | 内部模块。连接 Rust 网关时，在客户端维护会话内的名称绑定，处理 `USE`、`SHOW` 和 `EXPLAIN`。这里的目录操作不会访问 Hive Metastore。 |
| [`gateway/mod.rs`](../../crates/flink-sql-client/src/gateway/mod.rs) | 公开 `executor`，重新导出执行器和结果类型。`http`、`results` 是内部模块。 |
| [`gateway/executor.rs`](../../crates/flink-sql-client/src/gateway/executor.rs) | `Executor::embedded` 在回环地址启动网关，`connect` 连接现有网关。`execute` 提交语句、等待结果、读取各页并关闭操作。也可单独调用 `execute_statement`、`get_operation_status`、`cancel_operation`、`fetch_results` 和 `close_operation`。 |
| [`gateway/http.rs`](../../crates/flink-sql-client/src/gateway/http.rs) | 校验 `http://host:port` 端点并处理 HTTP 请求和响应，未提供 HTTPS 传输。 |
| [`gateway/results.rs`](../../crates/flink-sql-client/src/gateway/results.rs) | `ResultColumn`、`ResultRow`、`StatementResult` 分别描述结果列、变更行和语句结果。 |

签收用例包括 6 项单元测试、4 项[命令行进程测试](../../crates/flink-sql-client/tests/binary.rs)、6 项[交互与显示测试](../../crates/flink-sql-client/tests/client.rs)和 3 项[网关测试](../../crates/flink-sql-client/tests/gateway.rs)。

### flink-sql-jdbc-driver

**第 37 个 crate，M10 全量正式签收（17/17 通过）** · [源码入口](../../crates/flink-sql-jdbc-driver/src/lib.rs) · [依赖清单](../../crates/flink-sql-jdbc-driver/Cargo.toml)

- **工作区直接依赖**　`flink-core`、`flink-table-common`、`rh-common-error`。
- **工作区开发依赖**　`flink-sql-gateway`。
- **外部依赖**　`serde`、`serde_json`、`tokio`（启用 `net` 和 `io-util`）、`uuid`。
- **模块与导出**　各模块均为内部模块。使用下列公开类型时，从 `flink_sql_jdbc_driver` 根模块导入。

| 模块文件 | 公开类型与用途 |
| --- | --- |
| [`lib.rs`](../../crates/flink-sql-jdbc-driver/src/lib.rs) | 定义 `Properties` 类型别名，重新导出 `Column`、`FieldValue`、`LogicalType`、`RowData`、`RowKind`、`Schema`、`ErrorCode`、`Result` 和 `RhError`。 |
| [`flink_driver.rs`](../../crates/flink-sql-jdbc-driver/src/flink_driver.rs) | `FlinkDriver::parse_url` 将 `jdbc:flink://host:port` 形式的连接串解析为 `DriverUri`。`FlinkDriver::connect` 合并连接属性并打开会话。 |
| [`flink_connection.rs`](../../crates/flink-sql-jdbc-driver/src/flink_connection.rs) | `FlinkConnection` 管理会话、目录、数据库和客户端属性。`create_statement` 和 `prepare_statement` 创建语句，关闭连接使关联的语句和结果集失效。 |
| [`flink_statement.rs`](../../crates/flink-sql-jdbc-driver/src/flink_statement.rs) | `FlinkStatement` 提供 `execute`、`execute_query`、`execute_update`、`cancel` 和 `close`。再次执行会关闭上一结果集。 |
| [`flink_prepared_statement.rs`](../../crates/flink-sql-jdbc-driver/src/flink_prepared_statement.rs) | `FlinkPreparedStatement` 在客户端将 `?` 参数编码为 SQL 字面量，仅支持绑定值。参数从 1 开始编号。 |
| [`flink_result_set.rs`](../../crates/flink-sql-jdbc-driver/src/flink_result_set.rs) | `FlinkResultSet::next` 逐行读取并按需取下一页。`ColumnIndex` 支持列名或从 1 开始的列序号。`row_kind` 和 `was_null` 分别读取变更类型和空值标记。 |
| [`flink_result_set_meta_data.rs`](../../crates/flink-sql-jdbc-driver/src/flink_result_set_meta_data.rs) | `FlinkResultSetMetaData` 提供列名、类型、可空性、精度和小数位数。`SqlType` 表示 JDBC 风格的 SQL 类型。 |
| [`rest_client.rs`](../../crates/flink-sql-jdbc-driver/src/rest_client.rs) | `RestClient` 访问网关信息、会话、操作和结果。`GatewayInfo`、`OperationStatus` 分别描述网关信息和操作状态。 |
| [`wire.rs`](../../crates/flink-sql-jdbc-driver/src/wire.rs) | `ResultPage`、`ResultKind` 和 `ResultType` 表示分页数据、语句结果类别和结果页类型。 |
| [`http_client.rs`](../../crates/flink-sql-jdbc-driver/src/http_client.rs) | 内部 HTTP 传输，每次请求使用一个 TCP 连接。 |
| [`temporal.rs`](../../crates/flink-sql-jdbc-driver/src/temporal.rs) | 内部日期、时间和时间戳转换，不附加时区。 |

签收用例包括 10 项单元测试和 7 项[网关集成测试](../../crates/flink-sql-jdbc-driver/tests/gateway.rs)。这些异步 Rust 接口面向 [SQL Gateway](#flink-sql-gateway) 的 REST v2，未提供 JVM 可加载的 JDBC 驱动。读写外部表的 JDBC 连接器见 [`flink-connectors`](#flink-connectors)，其内置存储位于进程内。

## M12 状态处理与查询

### flink-state-processing-api

**M12 正式签收（单 crate 复核 24/24 通过）** · [State Processor API](../libs/state_processor_api.md) · [保存点与恢复](../ops/state/savepoints.md)

路径 `crates/flink-state-processing-api` · [源码入口](../../crates/flink-state-processing-api/src/lib.rs) · [依赖清单](../../crates/flink-state-processing-api/Cargo.toml)

**定位**　在作业之外读取本地 Rust-Flink 保存点（Savepoint），从有界输入初始化状态，或改写已有状态并写到新目录。入口接受本地目录和绝对 `file:///` URI，不接受周期性检查点、远端 URI 或 JVM 保存点。

- **工作区直接依赖**　`flink-core`、`flink-filesystems`、`flink-runtime-control`、`flink-state`、`flink-state-forst`、`flink-state-rocksdb`、`flink-statebackend-changelog`、`flink-statebackend-heap-spillable`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **外部依赖**　`async-trait`、`bytes`、`parking_lot`、`serde`、`serde_json`、`tokio`（另启用 `fs`）、`tracing`。
- **公开模块**　[`api`](../../crates/flink-state-processing-api/src/api/mod.rs) 对应 `org.apache.flink.state.api`。下表中的输入格式和元数据类型分别从 `api::input` 和 `api::runtime` 导入。
- **根模块导出**　`flink_state_processing_api` 直接导出读写器、算子标识、转换、上下文、状态条目和输出相关的结构体，以及 `KeyedStateAction` 枚举和 `api::functions` 中的 4 个回调 Trait。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`api::operator_identifier`](../../crates/flink-state-processing-api/src/api/operator_identifier.rs) | `OperatorIdentifier::for_uid` 从 UID 生成算子 ID，`for_uid_hash` 接受由 32 个十六进制字符组成的 ID。两种标识按算子 ID 比较。 |
| [`api::savepoint_reader`](../../crates/flink-state-processing-api/src/api/savepoint_reader.rs) | `SavepointReader::read` 只加载元数据。`get_operator_state` 取得子任务快照，`read_keyed_state`、`read_list_state`、`read_union_state` 和 `read_broadcast_state` 按需恢复相应状态。找不到算子时返回错误，算子中缺少指定名称的列表或广播状态时返回空集合。 |
| [`api::input`](../../crates/flink-state-processing-api/src/api/input/mod.rs) | `OperatorStateInputFormat` 按名称和分发模式恢复算子状态，供 `ListStateInputFormat`、`UnionStateInputFormat` 和 `BroadcastStateInputFormat` 使用。[`KeyedStateInputFormat`](../../crates/flink-state-processing-api/src/api/input/keyed_state_input_format.rs) 按键组、组内序列化键的顺序遍历托管键控状态。 |
| [`api::functions`](../../crates/flink-state-processing-api/src/api/functions/mod.rs) | 读取时，`KeyedStateReaderFunction::read_key` 对每个键调用一次。`KeyedStateContext` 汇集该键在各命名空间下的 `KeyedStateEntry`。初始化时，`StateBootstrapFunction`、`KeyedStateBootstrapFunction`、`BroadcastStateBootstrapFunction` 分别接收 `StateBootstrapContext`、`KeyedStateBootstrapContext`、`BroadcastStateBootstrapContext`。 |
| [`api::operator_transformation`](../../crates/flink-state-processing-api/src/api/operator_transformation.rs) 与 [`api::one_input_state_transformation`](../../crates/flink-state-processing-api/src/api/one_input_state_transformation.rs) | `OperatorTransformation::bootstrap_with` 返回 `OneInputStateTransformation`。可直接调用 `transform` 或 `transform_broadcast`，也可用 `key_by` 得到 `KeyedStateTransformation` 再调用 `transform`。 |
| [`api::state_bootstrap_transformation`](../../crates/flink-state-processing-api/src/api/state_bootstrap_transformation.rs) | `StateBootstrapTransformation` 封装一次性初始化任务。`with_bootstrap` 执行该任务，将生成的算子快照记在 `SubtaskIndex(0)` 下。 |
| [`api::savepoint_writer`](../../crates/flink-state-processing-api/src/api/savepoint_writer.rs) | `SavepointWriter::new_savepoint` 新建保存点，`from_existing_savepoint` 载入已有保存点。`with_operator` 添加子任务快照，`with_bootstrap` 执行初始化，`rewrite_keyed_state` 修改托管键控状态，`remove_operator` 移除算子。`write` 统一应用 `change_operator_identifier` 登记的改名，拒绝重复的目标 ID。 |
| [`api::keyed_state_transformation`](../../crates/flink-state-processing-api/src/api/keyed_state_transformation.rs) | `KeyedStateTransformation` 将按键分组的输入交给初始化函数。改写已有键时，回调通过 [`KeyedStateContext`](../../crates/flink-state-processing-api/src/api/functions/keyed_state_reader_function.rs) 的 `set_value`、`set_list`、`set_map` 或 `clear_state` 编辑状态，再返回 `KeyedStateAction` 枚举的 `Keep`、`Delete` 或 `MoveTo(K)`。目标键冲突、目标键组缺失或回调失败时，写入器保留改写前的状态。 |
| [`api::runtime`](../../crates/flink-state-processing-api/src/api/runtime/mod.rs) | `OperatorIDGenerator` 计算算子 ID。`SavepointLoader` 加载 `SavepointMetadataV2`。`OperatorState` 是从 `SubtaskIndex` 到 `OperatorSubtaskState` 的映射类型别名。 |
| [`api::output`](../../crates/flink-state-processing-api/src/api/output/mod.rs) | `BootstrapStreamTask` 在本地处理有界输入，`LazyTimerService` 记录事件时间和处理时间定时器，离线期间不触发回调。`SnapshotUtils` 完成快照，`SavepointOutputFormat` 先复制引用的文件，再原子发布 `_metadata`。 |

**改写与恢复**　调用 [`SavepointWriter::rewrite_keyed_state`](../libs/state_processor_api.md#按算子-uid-改写或清洗指定键) 时需传入原键序列化器。键迁移同时生效，允许两个键互换。改写后的托管键控状态保存为独立的 `FKGS` 全量快照。各子任务的键组分配、算子状态、原始状态和通道状态保持不变。

**测试覆盖**　3 项单元测试、20 项集成测试和 1 项文档测试。[保存点测试](../../crates/flink-state-processing-api/tests/savepoints.rs)验证跨子任务读取、算子改名和损坏检测。[初始化测试](../../crates/flink-state-processing-api/tests/bootstrap.rs)验证有界输入、键交换和失败回滚。[改写与恢复测试](../../crates/flink-state-processing-api/tests/rewrite.rs)覆盖 HashMap、可溢写堆的全量快照，以及保存点中引用的 RocksDB、ForSt 增量句柄。

### flink-queryable-state

**M12 正式签收（单 crate 复核 44/44 通过）** · [Queryable State](../ops/state/queryable_state.md) · [并发查询与停服](../ops/state/queryable_state.md#并发查询与停服)

路径 `crates/flink-queryable-state` · [源码入口](../../crates/flink-queryable-state/src/lib.rs) · [依赖清单](../../crates/flink-queryable-state/Cargo.toml)

**定位**　向外部应用提供按作业 ID、查询名称和键读取已发布状态的接口。任务负责注册和更新数据，应用向代理提供状态位置。客户端到代理、代理到状态服务均使用 Tokio TCP 连接。

- **工作区直接依赖**　`flink-core`、`flink-network`、`flink-rpc`、`flink-runtime-control`、`flink-state`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`bytes`、`parking_lot`、`serde`、`serde_json`、`tokio`（另启用 `net` 和 `io-util`）、`tracing`、`uuid`。
- **公开模块**　[`client`](../../crates/flink-queryable-state/src/client/mod.rs)、[`exceptions`](../../crates/flink-queryable-state/src/exceptions/mod.rs)、[`messages`](../../crates/flink-queryable-state/src/messages/mod.rs)、[`network`](../../crates/flink-queryable-state/src/network/mod.rs)、[`server`](../../crates/flink-queryable-state/src/server/mod.rs)。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`client::queryable_state_client`](../../crates/flink-queryable-state/src/client/queryable_state_client.rs) | `QueryableStateClient::connect` 建立到代理的长连接。`get_state` 用描述符解码空命名空间的结果，`get_kv_state` 接受序列化的键和命名空间。`QueryableStateError` 枚举区分 `Local`、`RequestFailure` 和 `ServerFailure`。 |
| [`client::proxy`](../../crates/flink-queryable-state/src/client/proxy/mod.rs) | `KvStateClientProxyImpl::update_kv_state_location_oracle` 注册或移除路由回调。`KvStateLocationOracle` 是函数对象的类型别名，按作业 ID、查询名称和键字节返回可选的 `KvStateLocation`。`DEFAULT_JOB_ID` 对应的全局回调优先。[`KvStateClientProxyHandler`](../../crates/flink-queryable-state/src/client/proxy/kv_state_client_proxy_handler.rs) 为每次转发单独连接状态服务。 |
| [`server::kv_state_registry`](../../crates/flink-queryable-state/src/server/kv_state_registry.rs) | `KvStateRegistry` 的 `register_value_state` 和 `register_map_state` 返回 `KvStateID`。任务构造 `KvStateKey`，连同 ID 传给 `put_value` 或 `put_map_entry` 来更新状态。`unregister` 撤销注册并使旧 ID 失效。 |
| [`server::kv_state_server_impl`](../../crates/flink-queryable-state/src/server/kv_state_server_impl.rs) | `KvStateServerImpl` 与代理都用 `start` 绑定端口，用 `shutdown` 关闭监听并等待连接任务结束。停服不会清空任务持有的注册表。`server` 模块的 `KvStateError` 枚举表示注册、查询和监听错误。 |
| [`server::kv_state_server_handler`](../../crates/flink-queryable-state/src/server/kv_state_server_handler.rs) | `KvStateServerHandler` 处理 `KvStateReadRequest`，返回 `KvStateReadResponse` 枚举中的值或映射。TCP 点查返回指定键和命名空间下的值或整张映射，本地 `query` 和 `handle_request` 还可指定单个映射键。 |
| [`messages`](../../crates/flink-queryable-state/src/messages/mod.rs) 与 [`network::messages`](../../crates/flink-queryable-state/src/network/messages/mod.rs) | 客户端发送 `KvStateRequest`，代理用 `KvStateID` 构造 `KvStateInternalRequest`，两段连接均以 `KvStateResponse` 返回结果。`MessageSerializer` 按 `MessageBody` Trait 编解码消息体，`Frame` 和 `MessageType` 枚举区分请求、结果、请求失败与服务端失败。`RequestFailure` 携带请求 ID 和 `JavaThrowable`。 |
| [`client::state`](../../crates/flink-queryable-state/src/client/state/mod.rs) | 状态描述符实现 `ImmutableStateFactory` Trait，构造实现 `ImmutableState` Trait 的只读视图，支持 `ImmutableValueState`、`ImmutableMapState`、`ImmutableListState`、`ImmutableReducingState` 和 `ImmutableAggregatingState`。当前服务端注册表只提供值状态与映射状态。 |
| [`client::state::serialization`](../../crates/flink-queryable-state/src/client/state/serialization/mod.rs) | `KvStateSerializer` 编解码键、命名空间和状态值。`VoidNamespaceSerializer` 为 `VoidNamespace` 提供默认的 `EMPTY` 和带填充字节的 `JAVA` 两种编码。 |
| [`exceptions`](../../crates/flink-queryable-state/src/exceptions/mod.rs) 与 [`network::bad_request_exception`](../../crates/flink-queryable-state/src/network/bad_request_exception.rs) | `KvStateException` 枚举区分 `BadRequestException`、`UnknownLocationException`、`UnknownKvStateIdException`、`UnknownKeyOrNamespaceException`、`UnknownKvStateKeyGroupLocationException` 和未知异常。 |

**根模块导出**　`flink_queryable_state` 直接导出以下类型和常量。只读视图和状态序列化器从 `client::state` 导入，`MessageBody`、`Frame` 和 `MessageSerializer` 等协议接口从 `network` 导入。

- **结构体**　`QueryableStateClient`、`KvStateClientProxyImpl`、`KvStateLocation`、`KvStateServerImpl`、`KvStateRegistry`、`KvStateKey`、`KvStateID`、`KvStateRequest`、`KvStateInternalRequest`、`KvStateResponse`，以及上表中的 5 个具体异常类型。
- **枚举**　`QueryableStateError`、`KvStateError` 和 `KvStateException`。
- **类型别名与常量**　`KvStateLocationOracle` 和 `DEFAULT_JOB_ID`。

**查询约束**　单个客户端连接同时只有一个在途请求，多个客户端可并发查询。收到与请求 ID 匹配的 `RequestFailure` 后可以复用连接。收到 `ServerFailure` 或响应 ID 不匹配时，客户端会丢弃连接。代理和服务端按第一个 `0x2A` 切分[键和命名空间](../ops/state/queryable_state.md#键和命名空间)，序列化后的键若包含该字节，查询可能定位到错误的键。

**测试覆盖**　44 项单元测试覆盖[消息体](../../crates/flink-queryable-state/src/messages/mod.rs)、[帧与异常编码](../../crates/flink-queryable-state/src/network/messages/tests.rs)、[只读视图](../../crates/flink-queryable-state/src/client/state/tests.rs)、[客户端响应 ID 校验](../../crates/flink-queryable-state/src/client/queryable_state_client.rs)、[并发路由](../../crates/flink-queryable-state/src/client/proxy/tests.rs)和[注册隔离与端口释放](../../crates/flink-queryable-state/src/server/tests.rs)。

## M12 外部资源、发行版与脚手架

### flink-external-resources

**M12 正式签收（单 crate 复核 20/20 通过）** · [External Resources](../deployment/advanced/external_resources.md) · [外部资源与任务槽](../concepts/flink-architecture.md#外部资源与任务槽)

路径 `crates/flink-external-resources` · [源码入口](../../crates/flink-external-resources/src/lib.rs) · [依赖清单](../../crates/flink-external-resources/Cargo.toml)

**定位**　每个 TaskManager 可维护一个外部资源注册表。调用方注册 GPU 等设备的发现驱动，按 [`SlotAssignment`](../../crates/flink-runtime-control/src/distributed.rs) 预留资源，并把本次分配的只读查询接口交给算子。

- **工作区直接依赖**　`flink-core`、`flink-runtime-control`、`rh-common-config`、`rh-common-error`。
- **外部依赖**　`async-trait`、`parking_lot`、`serde`、`serde_json`、`tracing`。
- **公开模块**　[`api`](../../crates/flink-external-resources/src/api/mod.rs)、[`externalresource`](../../crates/flink-external-resources/src/externalresource/mod.rs) 和 [`runtime`](../../crates/flink-external-resources/src/runtime/mod.rs)。
- **根模块导出**　`flink_external_resources` 重新导出下表中的 4 个 Trait、6 个结构体和 `ResourceHandle` 类型别名。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`api::common::externalresource`](../../crates/flink-external-resources/src/api/common/externalresource/mod.rs) | `ExternalResourceDriverFactory`、`ExternalResourceDriver` 和 `ExternalResourceInfo` 三个 Trait 分别负责创建驱动、发现设备和描述设备。`retrieve_resource_info` 返回 `ResourceHandle` 列表。该别名指向 `Arc<dyn ExternalResourceInfo>`，可通过 `index` 和 `get_property` 读取标识和属性。 |
| [`externalresource::gpu`](../../crates/flink-external-resources/src/externalresource/gpu/mod.rs) | `GpuDriverFactory::create_external_resource_driver` 创建 `GpuDriver`。`GpuDriverOptions` 解析 [`discovery-script.path` 和 `discovery-script.args`](../deployment/advanced/external_resources.md#配置发现脚本)。驱动读取脚本标准输出首行，按逗号拆分、去重，最多返回请求数量的设备。`GpuDriver::from_discovery_output` 用预先采集的输出创建驱动，发现设备时无需执行脚本。`GpuInfo` 提供字符串属性 `index`。 |
| [`runtime::externalresource::external_resource_utils`](../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs) | `ExternalResourceRegistry::register_driver` 按实际发现数建立资源池。`allocate_slot` 先校验所属 TaskManager、槽位和全部配额，再统一预留。任何一项不足都不会扣减资源。`available_count` 对未注册类型返回 `None`，资源耗尽时返回 `Some(0)`。`release_slot` 归还设备。 |
| [`runtime::externalresource::external_resource_info_provider`](../../crates/flink-external-resources/src/runtime/externalresource/external_resource_info_provider.rs) | `ExternalResourceRegistry::provider_for_slot` 返回实现 `ExternalResourceInfoProvider` 的 `SlotResourceProvider`。每次调用 `get_external_resource_infos` 都校验槽位和 `AllocationID`。未申请的资源类型返回空列表，槽位释放或以新 ID 重新分配后，旧提供方的查询失败。 |

**测试覆盖**　19 项单元测试和 1 项文档测试覆盖 [GPU 发现脚本](../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver.rs)的参数、超时和异常输出，以及[多类资源的配额、并发争用与释放](../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs)。测试使用模拟设备标识，未验证物理 GPU 隔离。

### flink-dist

**M12 正式签收（单 crate 复核 23/23 通过）** · [发行版打包与本地启停](../try-flink/local_installation.md#发行版打包与本地启停flink-dist) · [Standalone 部署](../deployment/resource-providers/standalone/overview.md)

路径 `crates/flink-dist` · [源码入口](../../crates/flink-dist/src/lib.rs) · [依赖清单](../../crates/flink-dist/Cargo.toml)

**定位**　将配置、启动脚本、示例和可选的预编译程序组装成独立发行目录，再打包、解压和校验 `.tar.gz` 发行包。默认只生成脚本和配套文件，运行时需另行提供原生程序。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **外部依赖**　`serde`、`serde_json`、`toml`、`tracing`。
- **公开模块**　无。`archive`、`builder`、`checksum`、`config`、`manifest`、`paths` 和 `scripts` 均为内部模块。
- **根模块导出**　下表中的 7 个公开结构体均从 `flink_dist` 导入。

| 模块文件 | 公开类型与用途 |
| --- | --- |
| [`config.rs`](../../crates/flink-dist/src/config.rs) | `DistributionConfig` 指定版本、`binary_source_dir`、`required_binaries` 和配置覆盖项。同一组配置生成 `conf/config.yaml` 和原生管理进程使用的 `conf/config.toml`。 |
| [`builder.rs`](../../crates/flink-dist/src/builder.rs) 与 [`paths.rs`](../../crates/flink-dist/src/paths.rs) | `DistributionBuilder::assemble` 在暂存区组装 `bin/`、`conf/`、`lib/`、`examples/`、`log/`、`VERSION` 和 `manifest.json`，发布后返回 `AssembledDistribution`。默认要求新目录或空目录，启用 `overwrite` 会替换整个目标目录。 |
| [`scripts.rs`](../../crates/flink-dist/src/scripts.rs) | 生成 7 个 Bash 脚本，覆盖集群启停、JobManager、TaskManager、`flink`、SQL Client 和 SQL Gateway。启动器依次在 `$FLINK_BIN_DIR`（默认为 `$FLINK_HOME/bin`）和 `$FLINK_HOME/lib` 中查找相应的可执行文件。 |
| [`manifest.rs`](../../crates/flink-dist/src/manifest.rs) 与 [`checksum.rs`](../../crates/flink-dist/src/checksum.rs) | `DistributionManifest` 记录版本、脚本、程序和文件清单。`ManifestFileEntry` 保存相对路径、大小、CRC-32 和可执行标志。`read_from` 仅读取清单。`verify_directory` 核对文件集合和内容，在 Unix 上还检查要求的执行权限。清单不对自身计算校验和。 |
| [`archive.rs`](../../crates/flink-dist/src/archive.rs) | `DistributionArchive::pack_tar_gz` 校验发行目录后调用支持 gzip 的系统 `tar`，返回 `ArchiveInfo`。归档文件须放在发行目录之外。`extract_tar_gz` 要求归档只有一个顶层目录，拒绝路径越界和链接，在暂存区校验后发布到新目录或空目录。`verify_extracted` 校验解压后的根目录并返回清单。 |

**测试覆盖**　4 项单元测试、18 项[打包与脚本集成测试](../../crates/flink-dist/tests/dist_packaging.rs)和 1 项文档测试覆盖两份配置的一致性、脚本语法、进程启停、启动失败回滚、归档往返、文件损坏和不安全路径。CRC-32 用于发现内容损坏，不能认证发布者身份。

### flink-quickstart

**M12 正式签收（单 crate 复核 18/18 通过）** · [作业工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart) · [DataStream API V2](../dev/datastream-v2/overview.md) · [Table API 与 SQL](../dev/table/overview.md)

路径 `crates/flink-quickstart` · [源码入口](../../crates/flink-quickstart/src/lib.rs) · [依赖清单](../../crates/flink-quickstart/Cargo.toml)

**定位**　预览或生成独立的 Rust 作业工程。两个示例都在本地处理有界输入，不自动加载示例配置。生成器不构建工程，也不向集群提交作业。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **外部依赖**　`serde`、`serde_json`、`toml`、`tracing`。
- **公开模块**　无。`config`、`template` 和 `generator` 均为内部模块。
- **根模块导出**　`flink_quickstart` 导出结构体 `QuickstartConfig`、`QuickstartGenerator`、`GeneratedProject` 和枚举 `QuickstartTemplate`。

| 模块文件 | 公开类型与用途 |
| --- | --- |
| [`config.rs`](../../crates/flink-quickstart/src/config.rs) | `QuickstartConfig::new` 接收包名和模板。`with_version` 设置新工程的版本。工程默认按 `flink-quickstart` 的包版本引用依赖，`with_rust_flink_workspace` 可改为本地路径依赖。相对路径以生成的清单所在目录为基准。 |
| [`template.rs`](../../crates/flink-quickstart/src/template.rs) | `QuickstartTemplate` 枚举提供 [`DataStreamV2`](../../crates/flink-quickstart/src/templates/datastream_v2.rs) 和 [`TableSql`](../../crates/flink-quickstart/src/templates/table_sql.rs)，对应模板名 `datastream-v2` 和 `table-sql`。前者用 `key_by` 和 `reduce` 按水果累计销量，后者用 Table API 的 `filter` 和 `select` 筛选销售记录并计算收入。 |
| [`generator.rs`](../../crates/flink-quickstart/src/generator.rs) | `QuickstartGenerator::render_files` 在内存中返回相对路径与内容的映射。`generate` 写出 `Cargo.toml`、`src/main.rs`、`conf/config.yaml` 和 `README.md`，返回包含根目录和文件列表的 `GeneratedProject`。 |

**工程依赖与覆盖范围**　生成的清单含独立的 `[workspace]`。两种模板都引用 `rh-common-error`，`DataStreamV2` 还引用 `flink-datastream`，`TableSql` 还引用 `flink-table-api` 和 `flink-table-common`。默认目标须为本地新目录或空目录。`with_overwrite(true)` 只逐个原子替换 4 个模板文件，保留其他文件。

**测试覆盖**　8 项单元测试、9 项[工程生成集成测试](../../crates/flink-quickstart/tests/generation.rs)和 1 项文档测试覆盖参数校验、模板选择、预览与落盘内容一致性、依赖来源、覆盖范围及符号链接拒绝。

## M13 测试工具与架构门禁

### flink-test-utils

**M13 正式签收（23/23 通过）** · [集成测试](../concepts/flink-architecture.md#集成测试) · [核心集成测试](#flink-tests)

路径 `crates/flink-test-utils` · [源码入口](../../crates/flink-test-utils/src/lib.rs) · [依赖清单](../../crates/flink-test-utils/Cargo.toml)

**定位**　为并发测试隔离时间、端口和文件，按可重放的规则注入故障。`MiniClusterFixture` 准备集群配置和本地资源，具体的 RPC、REST 和执行器服务由使用它的测试启动。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`rh-common-fs`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`tracing`、`uuid`。
- **公开模块**　`clock`、`fault_injection`、`mini_cluster`、`port_allocator`、`sync` 和 `temp_dir`。下表中的类型均可从 `flink_test_utils` 直接导入。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`clock`](../../crates/flink-test-utils/src/clock.rs) | `ManualClock` 和 `SystemClock` 实现 `TestClock`。手动时钟的副本共享时间线，`advance` 和 `set_millis` 只向前推进时间。 |
| [`sync`](../../crates/flink-test-utils/src/sync.rs) | `OneShotLatch::trigger` 放行当前与后续等待者。`MultiShotLatch` 每次触发都会递增计数，`wait_for(n)` 等待第 `n` 次触发。 |
| [`port_allocator`](../../crates/flink-test-utils/src/port_allocator.rs) | `PortAllocator::allocate_one` 和 `allocate_many` 返回进程内的 `PortLease`。需要同时占用系统端口时，`reserve_listener` 还返回已经绑定的 `TcpListener`。 |
| [`temp_dir`](../../crates/flink-test-utils/src/temp_dir.rs) | `TempDirGuard::child` 拒绝通过父目录或符号链接越界。`write_file` 原子写入文件，守卫默认在释放时删除目录，可用 `keep_on_drop` 保留现场。 |
| [`fault_injection`](../../crates/flink-test-utils/src/fault_injection.rs) | `FaultInjector::new` 接受 `ChaosSeed`。`add_rule` 按顺序添加 `FaultRule`，`maybe_inject` 和 `maybe_inject_async` 执行首条触发的规则。`history` 返回已触发的 `FaultEvent`。 |
| [`mini_cluster`](../../crates/flink-test-utils/src/mini_cluster.rs) | `MiniClusterFixture::with_hooks` 接受 `MiniClusterConfig` 和 `MiniClusterHooks`。`start` 准备三个端口、检查点目录和 `config.toml`。`stop` 或释放夹具时通知 `shutdown_receiver` 并回收资源。 |

**测试覆盖**　23 项单元测试覆盖时钟单调性、同步唤醒、端口并发分配、目录隔离、固定种子的故障重放和启停回调失败后的资源清理。[集群故障转移测试](../../crates/flink-tests/tests/cluster_failover.rs)演示如何接入控制面。

### flink-architecture-tests

**M13 正式签收（14/14 通过）** · [工作区分层图](../concepts/flink-architecture.md#工作区分层图) · [M0 架构契约](../M0-ARCHITECTURE.md)

路径 `crates/flink-architecture-tests` · [源码入口](../../crates/flink-architecture-tests/src/lib.rs) · [依赖清单](../../crates/flink-architecture-tests/Cargo.toml)

**定位**　从工作区与成员清单建立依赖图，检查全部 51 个成员的分层、依赖方向和源码命名。架构检查本身属于 L1，可直接读取清单与源码目录。

- **工作区直接依赖**　`flink-core`、`rh-common-error`。
- **外部依赖**　`serde`、`serde_json`、`toml`。
- **公开模块**　`workspace`、`rules` 和 `report`。根模块的 `run_all_checks(workspace_root)` 从仓库根目录开始检查，`run_checks_on_graph` 接受已构建的 `WorkspaceGraph`。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`workspace`](../../crates/flink-architecture-tests/src/workspace.rs) | `WorkspaceGraph::from_workspace_root` 读取成员清单。每个 `CrateNode` 分别记录工作区内的普通依赖和开发依赖。`from_nodes` 可构造测试用的图。 |
| [`rules::layer_dag_rules`](../../crates/flink-architecture-tests/src/rules/layer_dag_rules.rs) | `registered_crates`、`layer_of` 和 `crates_in_layer` 查询七层清单。`check_layer_dag` 按 `R-DAG-01` 至 `R-DAG-04` 检查成员覆盖、反向依赖、环路及基础测试工具的直接和传递依赖。 |
| [`rules::naming_rules`](../../crates/flink-architecture-tests/src/rules/naming_rules.rs) | `check_naming` 和 `check_crate_naming` 执行 `R-NAME-01` 至 `R-NAME-03`。校验包名、目录名和源码入口，检查 `src/`、`tests/`、`benches/`、`examples/` 下的目录和 Rust 文件名，并排查 `src/` 内残留的 Java、Scala 和 Kotlin 源文件。 |
| [`report`](../../crates/flink-architecture-tests/src/report.rs) | `ArchitectureReport` 记录 `checked_crates` 和 `violations`。用 `is_ok` 判断是否通过，用 `violations_for_rule` 按规则查看 `ArchitectureViolation`，或用 `summary` 输出摘要。 |

**依赖与命名规则**　普通依赖和开发依赖只能指向同层或更低层，且不能形成环。`flink-test-utils` 和 `flink-architecture-tests` 均不得直接或间接依赖 L2 及以上成员。目录名和 `.rs` 文件主名使用 `snake_case`，`src/bin/` 直属的 CLI 入口也允许 `kebab-case`。

**测试覆盖**　4 项单元测试和 10 项[架构门禁测试](../../crates/flink-architecture-tests/tests/architecture_gate.rs)覆盖真实工作区与反例，包括未登记成员、反向依赖、同层环路、测试工具隔离和非法文件名。M13 全仓检查 **51 个 crate，0 违规**。

## M13 文档自动化

### flink-docs

**M13 正式签收（17/17 通过）** · [配置参考](../deployment/config.md) · [动态表连接器](../connectors/table/overview.md) · [数据格式](../connectors/table/formats/overview.md)

路径 `crates/flink-docs` · [源码入口](../../crates/flink-docs/src/lib.rs) · [依赖清单](../../crates/flink-docs/Cargo.toml)

**定位**　根据配置元数据和实际注册的工厂生成配置表、连接器与格式索引。生成过程在内存中完成，可单独写出文件，也可只读核对已有内容。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`flink-connectors`、`flink-formats`。
- **外部依赖**　`serde`、`serde_json`、`toml`。
- **公开模块**　`catalog`、`configuration`、`generator` 和 `drift`。根模块导出生成器、元数据类型、漂移报告、`DocsError` 和 `Result`。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`catalog`](../../crates/flink-docs/src/catalog/connector_format_doc_generator.rs) | `ConnectorFormatDocGenerator::build_index` 分别枚举表源、表接收器、解码器和编码器。`ConnectorFormatIndex` 收录 11 个动态表连接器标识、仅提供 DataStream 源的 `socket` 和 6 种格式。 |
| [`configuration`](../../crates/flink-docs/src/configuration/config_options_doc_generator.rs) | `ConfigOptionsDocGenerator::from_index` 合并标准配置与工厂选项。`validate_sample` 校验 TOML 示例，`validate_defaults` 对照显式给出的默认值。[`scan_config_keys`](../../crates/flink-docs/src/configuration/scanner.rs) 扫描文件或目录中的配置键。 |
| [`generator`](../../crates/flink-docs/src/generator.rs) | `generate_docs(&GenerateOptions)` 返回按路径排序的 `DocsBundle`。`DocsFormat::All` 包含 `configuration.md`、`connectors-formats.md`、两份同名 JSON 和 `metadata.json`。`DocsBundle::write_to` 写入指定目录。 |
| [`drift`](../../crates/flink-docs/src/drift.rs) | `check_drift` 逐字节核对所选文件。[`verify_repo_docs`](../../crates/flink-docs/src/drift/repository.rs) 检查配置、动态表连接器和格式三个参考页。仓库包含 `crates/` 时，还核对集群入口和三种状态后端读取的配置键。两者均返回 `DriftReport`。 |

**[命令行入口](../../crates/flink-docs/src/bin/flink-docs.rs)**　[`flink-docs` 命令](../deployment/cli.md#flink-docs-文档生成与零漂移校验)的 `--format` 可选 `markdown`、`json` 或 `all`（默认）。只读检查可用 `--repo-root` 指定仓库，默认使用当前目录。

| 命令 | 行为 |
| --- | --- |
| `flink-docs --output-dir <目录>` | 写出选定格式的文件。 |
| `flink-docs --check --output-dir <目录>` | 同时核对输出目录中的生成文件与仓库参考页，不写文件。 |
| `flink-docs --verify-repo` | 只核对仓库参考页与对应配置键，无需输出目录。 |

**测试覆盖**　6 项单元测试、9 项[集成测试](../../crates/flink-docs/tests/docs_generator.rs)和 2 项文档测试覆盖输出可复现性、工厂角色、默认值、选项缺失、文件改动或删除、无效 JSON 与 CLI 退出状态。M13 签收时 `flink-docs --verify-repo` 为 **0 drift**。

## M13 官方示例与演练

### flink-examples

**M13 正式签收（18/18 通过）** · [DataStream API V2](../dev/datastream-v2/overview.md) · [复杂事件处理（CEP）](../libs/cep.md)

路径 `crates/flink-examples` · [源码入口](../../crates/flink-examples/src/lib.rs) · [依赖清单](../../crates/flink-examples/Cargo.toml)

**定位**　提供 6 个可单独运行的官方示例。每个示例用有界输入在本地执行，程序入口负责准备数据和显示结果，应用可直接调用库中的 `run` 方法。

- **工作区直接依赖**　`flink-core`、`flink-datastream`、`flink-libraries`、`flink-table-api`、`flink-table-common`、`flink-table-planner`、`flink-table-runtime`、`flink-connectors`、`flink-formats`、`flink-streaming-runtime`、`flink-cluster`、`flink-state`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`tracing`。
- **公开模块**　[`streaming`](../../crates/flink-examples/src/streaming/mod.rs) 下的 [`examples`](../../crates/flink-examples/src/streaming/examples/mod.rs) 包含 `dsv2`、`cep`、`statemachine` 和 `wordcount`。根模块导出示例类型、输入与结果类型、`RuntimeExecutionMode` 和语料 `WORDS`。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`dsv2::wordcount`](../../crates/flink-examples/src/streaming/examples/dsv2/wordcount/word_count.rs) | [`word_count`](../../crates/flink-examples/examples/word_count.rs) 用 `WordCount::run` 在批与流两种模式下计算词频，返回最终计数、编译后的作业图和执行结果。 |
| [`dsv2::windowing`](../../crates/flink-examples/src/streaming/examples/dsv2/windowing/count_product_sales_windowing.rs) | [`count_product_sales_windowing`](../../crates/flink-examples/examples/count_product_sales_windowing.rs) 用 `CountProductSalesWindowing::run` 按商品统计每个一小时滚动窗口内的销量，窗口按事件时间划分。 |
| [`dsv2::eventtime`](../../crates/flink-examples/src/streaming/examples/dsv2/eventtime/count_news_clicks.rs) | [`count_news_clicks`](../../crates/flink-examples/examples/count_news_clicks.rs) 用 `CountNewsClicks::stream` 观察水位线，按新闻 ID 统计发布后一小时内的点击，允许 10 秒乱序。 |
| [`dsv2::join`](../../crates/flink-examples/src/streaming/examples/dsv2/join/join.rs) | [`join`](../../crates/flink-examples/examples/join.rs) 用 `Join::run` 按订单 ID 关联 `Order` 和 `Shipment`，为每对匹配记录输出一个 `ShippedOrder`。 |
| [`cep::fraud_detection`](../../crates/flink-examples/src/streaming/examples/cep/fraud_detection.rs) | [`fraud_detection`](../../crates/flink-examples/examples/fraud_detection.rs) 用 `FraudDetection::pattern` 定义同一账户五分钟内两次登录失败后大额转账的模式。`run` 返回匹配结果和 CEP 作业图。 |
| [`statemachine`](../../crates/flink-examples/src/streaming/examples/statemachine/state_machine_example.rs) | [`state_machine_example`](../../crates/flink-examples/examples/state_machine_example.rs) 用 `StateMachineExample::run` 按源地址推进有限状态机，遇到非法转移时输出 `Alert`，到达终态后清除该键的状态。 |

**示例入口**　`cargo run -p flink-examples --example word_count` 运行词频示例。将 `word_count` 换成表中其他示例名即可切换程序。

**测试覆盖**　17 项单元测试和 1 项文档测试覆盖批流词频一致性、窗口边界、乱序点击、双流多对多匹配、CEP 超时与账户隔离、状态机告警和终态清理。

### flink-walkthroughs

**M13 正式签收（18/18 通过）** · [新手演练](../../crates/flink-walkthroughs/README.md) · [Table API 与 SQL](../dev/table/overview.md) · [水位线与事件时间窗口](../concepts/flink-architecture.md#水位线与事件时间窗口)

路径 `crates/flink-walkthroughs` · [源码入口](../../crates/flink-walkthroughs/src/lib.rs) · [依赖清单](../../crates/flink-walkthroughs/Cargo.toml)

**定位**　用三组有界数据演示从输入到结果的完整流程。每次调用创建独立的本地环境，报表与指标演练通过进程内 JDBC 表读写数据，无需启动外部服务。

- **工作区直接依赖**　`flink-core`、`flink-datastream`、`flink-table-api`、`flink-table-common`、`flink-table-planner`、`flink-table-runtime`、`flink-connectors`、`flink-streaming-runtime`、`flink-state`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`tracing`。
- **公开模块**　`fraud_detection`、`spend_report` 和 `streaming_sql_metrics`。三个演练入口以及 `Transaction`、`Alert`、`MetricEvent`、`MetricsReport` 等类型均从根模块导出。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`fraud_detection`](../../crates/flink-walkthroughs/src/fraud_detection.rs) | `run_fraud_detection` 用按时间排序的交易推进虚拟处理时钟。`FraudDetector` 按账户保存小于 1 美元的交易标记，一分钟内出现大于 500 美元的交易就向 `AlertSink` 发出告警。到期时先清除标记，再处理同一时刻的交易。 |
| [`spend_report`](../../crates/flink-walkthroughs/src/spend_report.rs) | 异步函数 `run_spend_report` 将交易时间归到 UTC 小时起点，按账户与小时汇总金额，写入以两列为主键的 `spend_report` 表并读回 `TableResult`。 |
| [`streaming_sql_metrics`](../../crates/flink-walkthroughs/src/streaming_sql_metrics/mod.rs) | 异步函数 `run_streaming_sql_metrics` 规划 `METRICS_SQL`。[执行模块](../../crates/flink-walkthroughs/src/streaming_sql_metrics/execution.rs) 绑定扫描、过滤、窗口聚合和投影，按服务统计一分钟内状态码小于 400 的请求数和延迟。`MetricsReport` 提供结果、物理计划、`explain()` 和迟到记录数。 |

**[命令行入口](../../crates/flink-walkthroughs/src/main.rs)**　`cargo run -p flink-walkthroughs` 依次输出账户告警、小时消费报表、指标 SQL、物理计划、窗口结果和丢弃的迟到记录数。

**测试覆盖**　1 项单元测试、14 项[端到端测试](../../crates/flink-walkthroughs/tests/walkthroughs_e2e.rs)和 3 项文档测试覆盖定时器续期、金额阈值、跨小时分组、过滤下推、物理计划、迟到记录、空输入与溢出。

## M13 多层测试

### flink-fs-tests

**M13 正式签收（46/46 通过）** · [文件系统](../deployment/filesystems/overview.md) · [HDFS 与 WebHDFS](../deployment/filesystems/hdfs.md)

路径 `crates/flink-fs-tests` · [源码入口](../../crates/flink-fs-tests/src/lib.rs) · [依赖清单](../../crates/flink-fs-tests/Cargo.toml)

**定位**　对不同的 `FileSystem` 实现复用同一套行为检查。远端测试在回环地址启动 WebHDFS、S3 或 OSS 模拟服务，通过文件系统注册表访问。同步文件操作交给 Tokio 阻塞线程池执行。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`rh-common-fs`、`flink-filesystems`、`flink-test-utils`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`rustls`、`tokio-rustls`、`rustls-pemfile`。
- **公开模块**　`harness`、`mock_servers` 和 `tls_fixtures`。根模块导出 `ScopedTempDir`、`DEFAULT_CONCURRENCY` 和下列五个异步测试入口。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`harness`](../../crates/flink-fs-tests/src/harness.rs) | `run_all_conformance_suites` 在独立子目录依次调用 `run_consistency_suite`、`run_atomic_rename_suite`、`run_concurrent_write_suite` 和 `run_error_recovery_suite`。默认并发数为 8。`FaultInjectingFileSystem` 通过 `FsFaultController` 注入指定操作的错误，`retry_transient` 只重试网络和 I/O 错误。 |
| [`mock_servers`](../../crates/flink-fs-tests/src/mock_servers.rs) | `MockServer::start` 选择后端与 TLS 模式，`registry` 注册文件系统客户端。`inject` 安排一次故障，`take_requests` 取出请求记录。`webhdfs` 可分别配置 NameNode 和 DataNode。 |
| [`tls_fixtures`](../../crates/flink-fs-tests/src/tls_fixtures.rs) | `TlsMode` 选择明文、HTTPS、双向 TLS 或不受信任的服务端证书。`TlsMaterials` 构造测试客户端配置和服务端 TLS 接入器。 |

**测试覆盖**　共 46 项集成测试。[本地与内存文件系统](../../crates/flink-fs-tests/tests/local_and_memory_fs_suite.rs)覆盖 12 项，[远端一致性](../../crates/flink-fs-tests/tests/remote_fs_conformance_suite.rs)覆盖 25 项，[TLS](../../crates/flink-fs-tests/tests/remote_fs_tls_suite.rs)覆盖 9 项。测试还检查上传中断后的清理、对象复制失败和 WebHDFS 两跳重定向的证书校验。

### flink-yarn-tests

**M13 正式签收（24/24 通过）** · [YARN 原生协议](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连) · [SASL 认证与保护级别](../deployment/resource-providers/yarn.md#sasl-认证与保护级别)

路径 `crates/flink-yarn-tests` · [源码入口](../../crates/flink-yarn-tests/src/lib.rs) · [依赖清单](../../crates/flink-yarn-tests/Cargo.toml)

**定位**　在回环地址模拟调度器、NodeManager 和 ResourceManager 的协议响应，驱动 [`flink-yarn`](#flink-yarn) 的公开客户端。Kerberos 路径使用本地 GSSAPI 测试实现，真实集群互通需[另行联调](../deployment/resource-providers/yarn.md#真实集群联调)。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`flink-yarn`、`flink-filesystems`、`flink-test-utils`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`bytes`、`rustls`、`tokio-rustls`、`rustls-pemfile`。
- **公开模块**　`hrpc_harness`、`sasl_harness`、`token_harness` 和 `tls_harness`。根模块的 `listen` 返回已绑定的监听器与地址，`exchange` 让客户端和模拟服务在同一个 15 秒超时限制内并发运行。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`hrpc_harness`](../../crates/flink-yarn-tests/src/hrpc_harness.rs) | `Peer::simple` 校验 Hadoop IPC v9 连接头和上下文。`call` 与 `reply` 处理 Protobuf 消息，`register`、`heartbeat`、`launch` 和 `finish` 验证 AMRM 与 NM 交互。 |
| [`sasl_harness`](../../crates/flink-yarn-tests/src/sasl_harness.rs) | `Peer::negotiate` 接受 SASL 协商。[`digest`](../../crates/flink-yarn-tests/src/sasl_harness/digest.rs) 和 [`gssapi`](../../crates/flink-yarn-tests/src/sasl_harness/gssapi.rs) 分别模拟 TOKEN 与 Kerberos 认证，`check_echo` 核对协商后的保护级别。 |
| [`token_harness`](../../crates/flink-yarn-tests/src/token_harness.rs) | `TokenFile` 创建隔离的 Hadoop 凭据文件。`load_credentials` 从模拟容器环境读取 HDTS，`RotatingProvider` 为请求提供轮换的凭据。 |
| [`tls_harness`](../../crates/flink-yarn-tests/src/tls_harness.rs) | `Rm::bind` 按 `Mode` 启动模拟 RM，`serve` 依次响应请求。`tls` 和 `identity` 分别构造服务端认证与双向认证所需的客户端配置。 |

**测试覆盖**　共 24 项集成测试，包括 [AMRM 与 NM IPC](../../crates/flink-yarn-tests/tests/amrm_nm_ipc.rs) 7 项、[SASL 与 Kerberos](../../crates/flink-yarn-tests/tests/sasl_kerberos_qop.rs) 6 项、[委派令牌](../../crates/flink-yarn-tests/tests/delegation_token.rs) 6 项和 [HTTPS 与双向 TLS](../../crates/flink-yarn-tests/tests/https_mtls.rs) 5 项，覆盖乱序响应、重新同步、令牌续期和重定向校验。

### flink-tests

**M13 正式签收（33/33 通过）** · [检查点与故障恢复](../concepts/flink-architecture.md#检查点与故障恢复) · [状态后端](../ops/state/state_backends.md) · [RPC 与网络](../concepts/flink-architecture.md#rpc-与网络)

路径 `crates/flink-tests` · [源码入口](../../crates/flink-tests/src/lib.rs) · [依赖清单](../../crates/flink-tests/Cargo.toml)

**定位**　在同一测试中组合多个运行时组件，验证故障前后的记录、状态、执行尝试和资源回收。底层时间、端口、目录与故障规则由 [`flink-test-utils`](#flink-test-utils) 提供。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`flink-state`、`flink-state-rocksdb`、`flink-state-forst`、`flink-streaming-runtime`、`flink-runtime-control`、`flink-network`、`flink-rpc`、`flink-cluster`、`flink-datastream`、`flink-table-api`、`flink-table-planner`、`flink-table-runtime`、`flink-test-utils`。
- **外部依赖**　`tokio`、`serde`、`serde_json`。
- **公开模块**　`fixtures`、`cluster_failover`、`state_harness`、`network_rpc`、`window_harness` 和 `table_datastream`。根模块重新导出下表中的测试工具和执行函数。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`fixtures`](../../crates/flink-tests/src/fixtures.rs) | `TestWorkspace` 管理临时目录和端口租约，`checkpoint_storage` 创建本地检查点存储。`FaultBridge` 将同一组故障规则接入 RPC 与网络传输。 |
| [`cluster_failover`](../../crates/flink-tests/src/cluster_failover.rs) | `FailoverClusterHarness::start` 绑定控制面，`add_task_manager` 和 `kill_task_manager` 控制执行器上线与失联。`RestartPolicySupervisor` 用手动时钟验证重启范围、退避和次数上限。 |
| [`state_harness`](../../crates/flink-tests/src/state_harness.rs) | `StateMatrixHarness::open_shards` 创建或恢复分片。`apply_and_verify_round` 逐轮核对状态，`snapshot_to_disk` 写出快照。`BackendKind` 覆盖 HashMap、RocksDB 和测试用的 `EmbeddedForStStateBackend`。 |
| [`network_rpc`](../../crates/flink-tests/src/network_rpc.rs) | `LoopbackShufflePair::deploy` 连接 TCP 写入器与输入门。`TcpRpcHarness::bind` 创建 RPC 服务，`MailboxRpcEndpoint` 提供有界邮箱。 |
| [`window_harness`](../../crates/flink-tests/src/window_harness.rs) | `ClockWatermarkGenerator` 用手动时钟驱动周期水位线和空闲检测。`SideOutputWindowOperator` 用 `WindowEmission` 区分窗口输出和超出允许迟到时间的侧输出。 |
| [`table_datastream`](../../crates/flink-tests/src/table_datastream.rs) | `TradeEvent` 在数据流与表之间传递交易。`execute_planned_group_aggregate` 执行分组聚合并核对变更行，`execute_planned_tumble_window` 可在指定记录数后保存并恢复窗口。 |

**测试覆盖**　共 33 项集成测试，覆盖[检查点回滚、调整并行度与跨后端保存点迁移](../../crates/flink-tests/tests/checkpoint_savepoint_recovery.rs) 8 项、[集群故障转移](../../crates/flink-tests/tests/cluster_failover.rs) 4 项、[网络与 RPC](../../crates/flink-tests/tests/network_rpc.rs) 10 项、[水位线与事件时间](../../crates/flink-tests/tests/watermark_event_time.rs) 6 项和 [DataStream、Table 与 SQL](../../crates/flink-tests/tests/datastream_table_sql.rs) 5 项。

### flink-end-to-end-tests

**M13 正式签收（16/16 通过）** · [命令行与 REST API](../deployment/cli.md) · [SQL 客户端与 JDBC 风格驱动](../dev/table/sql_client_and_jdbc.md) · [本地安装](../try-flink/local_installation.md)

路径 `crates/flink-end-to-end-tests` · [源码入口](../../crates/flink-end-to-end-tests/src/lib.rs) · [依赖清单](../../crates/flink-end-to-end-tests/Cargo.toml)

**定位**　从用户可调用的接口验证作业提交、SQL 会话、数据提交与回读、发行包和工程生成。每个场景独立管理工作目录或服务，在结束时检查端口和目录的释放。

- **工作区直接依赖**　`flink-core`、`rh-common-config`、`rh-common-error`、`flink-cluster`、`flink-clients`、`flink-dist`、`flink-quickstart`、`flink-sql-gateway`、`flink-sql-client`、`flink-sql-jdbc-driver`、`flink-connectors`、`flink-formats`、`flink-test-utils`。
- **外部依赖**　`tokio`、`serde`、`serde_json`、`toml`。
- **公开模块**　`fixtures`、`cluster`、`gateway`、`connectors` 和 `distribution`。从相应模块导入测试工具，根模块提供返回类型别名 `TestResult<T = ()>`。

| 模块与源码 | 公开接口与用途 |
| --- | --- |
| [`fixtures`](../../crates/flink-end-to-end-tests/src/fixtures.rs) | `with_workspace` 将临时目录交给测试闭包，结束后确认目录已移除。`read_settings` 读取发行版或脚手架生成的扁平配置。 |
| [`cluster`](../../crates/flink-end-to-end-tests/src/cluster.rs) | `with_cluster` 启动 `StandaloneRpcCluster`、本地执行器和 REST v1 服务。`Cluster` 暴露客户端、服务端和保存点目录，`wait_for_finish` 确认作业以 `Finished` 结束。 |
| [`gateway`](../../crates/flink-end-to-end-tests/src/gateway.rs) | `with_gateway` 在回环地址启动 SQL Gateway REST v2 服务。`Gateway` 提供 HTTP 端点、JDBC URL 和会话服务，便于核对不同客户端之间的隔离。 |
| [`connectors`](../../crates/flink-end-to-end-tests/src/connectors.rs) | `read_bounded` 驱动有界 Source V2 的枚举器和读取器。`BoundedOutput` 记录数据及每次推进水位线前的记录数，读完最后一个分片后推进至 `MAX_WATERMARK`。 |
| [`distribution`](../../crates/flink-end-to-end-tests/src/distribution.rs) | `launcher` 清理继承的环境变量并保留 `PATH`。`RunningManagers::start` 和 `stop` 调用发行版启停脚本，提前退出时守卫也会尝试停机。 |

**测试覆盖**　共 16 项集成测试。[多作业与保存点](../../crates/flink-end-to-end-tests/tests/multi_job_savepoint_e2e.rs)、[SQL Gateway、客户端与驱动](../../crates/flink-end-to-end-tests/tests/sql_gateway_client_jdbc_e2e.rs)、[发行包](../../crates/flink-end-to-end-tests/tests/distribution_e2e.rs)和[脚手架](../../crates/flink-end-to-end-tests/tests/quickstart_e2e.rs)各 3 项，[连接器与格式](../../crates/flink-end-to-end-tests/tests/connectors_formats_e2e.rs) 4 项。Unix 发行版用例通过探针进程检查脚本传参、PID 和清理，原生进程启停另见 [`flink-it` 的 M12 验收](#m12-端到端验收)。

## 相关文档

- [Rust-Flink 架构](../concepts/flink-architecture.md)介绍进程、任务与数据交换的关系。
- [批处理 Shuffle](../ops/batch/batch_shuffle.md)介绍 Blocking、Hybrid 和缓冲区压缩。
- [状态后端](../ops/state/state_backends.md)对比四种后端的状态访问、快照与恢复方式。
- [检查点与容错](../ops/state/checkpoints.md)介绍屏障、通道状态持久化与恢复顺序。
- [配置参考](../deployment/config.md)列出进程启动参数、配置键、默认值和 M9 组件参数。
- [命令行接口（CLI）与 REST API](../deployment/cli.md)介绍作业管理命令、REST 路由和响应字段。
- [里程碑发布说明与变更记录](../release-notes/changelog.md)按里程碑列出实现范围和验收状态。
