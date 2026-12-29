# Rust-Flink 架构

Rust-Flink 将作业的协调与数据的处理分开。控制面把作业展开为并行子任务，流执行运行时驱动算子处理记录，状态后端保存计算中间结果。任务之间通过数据通道交换记录、水位线和检查点屏障。

以按键求和为例，两个数据源都可能发出键为 `1` 的记录。下文将介绍这些记录如何到达同一个窗口、窗口何时输出结果，以及发生故障后如何确定需要恢复的状态。

> **注意**　`flink-jobmanager` 与 `flink-taskmanager` 默认完成 M0 引导后退出。指定 `--serve` 或设置 `cluster.serve = true` 可启动常驻的分布式控制面。任务槽就绪后，可用 [`flink run`](../deployment/cli.md#提交作业) 向会话提交 JSON 作业图，通过 [REST API v1 与 Web UI](../deployment/cli.md#选择服务端)查看作业详情和检查点统计。下文的窗口求和示例在进程内运行。

## 架构概览

**M13 全仓正式签收基线（2026-12-28）**　[工作区清单](../../Cargo.toml)中的 **51 个 crate** 均已签收，`crates/` 下共 **926 个 `.rs` 文件**、**225,256 LOC**。[全仓门禁](../internals/crates-reference.md#m13-全仓门禁)覆盖 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。

M13 在 M12 已签收的 42 个成员基础上[新增 9 个 crate](../internals/crates-reference.md#工作区总览)，分布在 L1、L4 和 L6。L2 的 `flink-connectors` 新增 4 个[扩展连接器模块](#m13-扩展连接器)。

- **测试工具与架构门禁（2）**　L1 的 `flink-test-utils` 提供可控时钟、临时目录、端口和故障注入。`flink-architecture-tests` 核对整个工作区的依赖与命名规则。
- **文档自动化（1）**　L4 的 `flink-docs` 从工厂注册表生成配置和连接器参考资料，校验仓库中的配置、连接器和格式文档。
- **官方示例与演练（2）**　L6 的 `flink-examples` 和 `flink-walkthroughs` 通过有界输入演示 DataStream、CEP、Table API 和流式 SQL，见[从示例到演练](#m13-官方示例与演练)。
- **专项、集成和端到端测试（4）**　L6 的 `flink-fs-tests`、`flink-yarn-tests`、`flink-tests` 和 `flink-end-to-end-tests` 分别验证存储、部署协议、核心组件协作和用户操作流程。原有的 `flink-it` 继续覆盖[跨里程碑集成测试](#集成测试)。

开发与部署可从[作业工程脚手架与发行版](#发行版与作业脚手架)开始。运行中的任务可[按槽位分配外部资源](#外部资源与任务槽)。状态维护包括[离线改写保存点与在线点查](#离线改写保存点与在线点查)。

### 工作区分层图

下图按[架构门禁的七层清单](../../crates/flink-architecture-tests/src/rules/layer_dag_rules.rs)排列。每个 crate 只出现一次，括号内为各层成员数。箭头从使用方指向依赖方，只展示代表性依赖。实线表示普通依赖，虚线以 [`flink-it`](../../crates/flink-it/Cargo.toml) 对 L4 资源驱动的开发依赖为例。

```mermaid
flowchart TB
    L6["L6 示例、演练与测试（7）<br/>flink-examples · flink-walkthroughs<br/>flink-fs-tests · flink-yarn-tests<br/>flink-tests · flink-end-to-end-tests · flink-it"]
    L5["L5 集群、客户端与 SQL 服务（6）<br/>flink-cluster · flink-container · flink-clients<br/>flink-sql-gateway · flink-sql-client · flink-sql-jdbc-driver"]
    L4["L4 运行时扩展、资源驱动、API 与文档（9）<br/>flink-runtime-web · flink-kubernetes · flink-yarn<br/>flink-datastream · flink-libraries · flink-docs<br/>flink-state-processing-api · flink-queryable-state<br/>flink-external-resources"]
    L3["L3 核心执行引擎（3）<br/>flink-runtime-control · flink-streaming-runtime<br/>flink-table-runtime"]
    L2["L2 状态、格式、连接器、表与发行工具（14）<br/>flink-state · flink-state-rocksdb · flink-state-forst<br/>flink-dstl · flink-statebackend-changelog<br/>flink-statebackend-heap-spillable · flink-formats<br/>flink-connectors（Elasticsearch、MongoDB、Pulsar、CDC）<br/>flink-table-api · flink-table-planner<br/>flink-python · flink-models · flink-dist · flink-quickstart"]
    L1["L1 传输与公共服务（7）<br/>flink-rpc · flink-network · flink-filesystems<br/>flink-metrics · flink-table-common<br/>flink-test-utils · flink-architecture-tests"]
    L0["L0 基础内核（5）<br/>rh-common-error · rh-common-config · flink-core<br/>rh-common-telemetry · rh-common-fs"]

    L6 --> L5
    L5 --> L4
    L4 --> L3
    L3 --> L2
    L2 --> L1
    L1 --> L0
    L6 --> L1
    L4 --> L2
    L6 -.-> L4
```

普通依赖与开发依赖都可以跨层向下，也可以指向同层成员，整个依赖图必须无环。例如，L4 的文档生成器直接读取 L2 的连接器与格式工厂。L6 的测试可使用 L1 的测试工具，L1 的两个测试 crate 则不能直接或间接依赖 L2 及以上的实现。

### Crate 映射表

下表按层级和职责列出 **51 个 crate**。单击名称可查看源码、依赖和公开接口。状态处理、在线查询、外部资源、发行版和脚手架的分项数字来自 [M12 单 crate 复核](../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)。

| 层级与职责（数量） | M13 已签收的 crate | 协作方式与复核结果 |
| --- | --- | --- |
| L0 基础服务（4） | [`rh-common-error`](../internals/crates-reference.md#rh-common-error)、[`rh-common-config`](../internals/crates-reference.md#rh-common-config)、[`rh-common-telemetry`](../internals/crates-reference.md#rh-common-telemetry)、[`rh-common-fs`](../internals/crates-reference.md#rh-common-fs) | 统一错误、配置、日志与指标接口，提供文件系统抽象和本地实现。 |
| L0 内核（1） | [`flink-core`](../internals/crates-reference.md#flink-core) | 定义共享标识、序列化器和[键组分配规则](#键组与并行度)。 |
| L1 通信（2） | [`flink-rpc`](../internals/crates-reference.md#flink-rpc)、[`flink-network`](../internals/crates-reference.md#flink-network) | RPC 传递控制消息，数据通道传递记录、水位线和检查点屏障。 |
| L1 文件系统（1） | [`flink-filesystems`](../internals/crates-reference.md#flink-filesystems) | 根据 URI 选择[本地、内存或远端文件系统](../deployment/filesystems/overview.md)，供连接器和快照存储使用。 |
| L1 指标（1） | [`flink-metrics`](../internals/crates-reference.md#flink-metrics) | 从注册表采集快照，向多个[指标报告器](../ops/metrics.md)分发。 |
| L1 表公共接口（1） | [`flink-table-common`](../internals/crates-reference.md#flink-table-common) | 定义表结构、变更行、目录、动态表与格式工厂接口。 |
| L1 测试工具与架构门禁（2） | [`flink-test-utils`](../internals/crates-reference.md#flink-test-utils)、[`flink-architecture-tests`](../internals/crates-reference.md#flink-architecture-tests) | 提供可重放的故障注入和隔离的测试资源，检查 51 个成员的依赖分层与 `snake_case` 命名。 |
| L2 状态后端与快照（4） | [`flink-state`](../internals/crates-reference.md#flink-state)、[`flink-state-rocksdb`](../internals/crates-reference.md#flink-state-rocksdb)、[`flink-state-forst`](../internals/crates-reference.md#flink-state-forst)、[`flink-statebackend-heap-spillable`](../internals/crates-reference.md#flink-statebackend-heap-spillable) | 管理[键控状态与算子状态](#状态后端)，生成快照句柄并按键组恢复。 |
| L2 状态变更日志（2） | [`flink-dstl`](../internals/crates-reference.md#flink-dstl)、[`flink-statebackend-changelog`](../internals/crates-reference.md#flink-statebackend-changelog) | 记录[状态变更](../ops/state/changelog.md)，将变更日志与物化后的后端快照关联。 |
| L2 格式与连接器（2） | [`flink-formats`](../internals/crates-reference.md#flink-formats)、[`flink-connectors`](../internals/crates-reference.md#flink-connectors) | 在字节与行之间转换数据，提供 Source V2、Sink V2 和动态表工厂。M13 扩展 [Elasticsearch、MongoDB、Pulsar 和 CDC](#m13-扩展连接器)。 |
| L2 Table API 与规划（2） | [`flink-table-api`](../internals/crates-reference.md#flink-table-api)、[`flink-table-planner`](../internals/crates-reference.md#flink-table-planner) | 管理会话与目录，构建表表达式，将 SQL 转换为优化后的物理计划。 |
| L2 Python 与模型（2） | [`flink-python`](../internals/crates-reference.md#flink-python)、[`flink-models`](../internals/crates-reference.md#flink-models) | 执行 Python 用户定义函数，管理模型元数据并提供行级推理。 |
| L2 发行版（1） | [`flink-dist`](../internals/crates-reference.md#flink-dist) | [组装发行目录](../try-flink/local_installation.md#发行版打包与本地启停flink-dist)，生成启停脚本，打包、解压并按清单校验 `.tar.gz` 发行包。**23/23 通过**。 |
| L2 作业脚手架（1） | [`flink-quickstart`](../internals/crates-reference.md#flink-quickstart) | 用 `DataStreamV2` 或 `TableSql` 模板[预览或生成独立 Rust 工程](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)。**18/18 通过**。 |
| L3 控制面与流执行（2） | [`flink-runtime-control`](../internals/crates-reference.md#flink-runtime-control)、[`flink-streaming-runtime`](../internals/crates-reference.md#flink-streaming-runtime) | 调度子任务、协调检查点，驱动算子、水位线和定时器。 |
| L3 表运行时（1） | [`flink-table-runtime`](../internals/crates-reference.md#flink-table-runtime) | 执行行级计算、聚合、窗口和[流式 Join](#m10-流式-join-的规划与执行)，支持算子状态恢复。 |
| L4 Web 与资源驱动（3） | [`flink-runtime-web`](../internals/crates-reference.md#flink-runtime-web)、[`flink-yarn`](../internals/crates-reference.md#flink-yarn)、[`flink-kubernetes`](../internals/crates-reference.md#flink-kubernetes) | 提供 REST API v1、[Web UI](#嵌入式-web-ui) 及 YARN、Kubernetes 资源管理接口。 |
| L4 流处理与模式匹配（2） | [`flink-datastream`](../internals/crates-reference.md#flink-datastream)、[`flink-libraries`](../internals/crates-reference.md#flink-libraries) | 构建 DataStream API V2 和 CEP 程序，支持[编译为分布式作业图](#m10-分布式作业图编译)。 |
| L4 离线状态处理（1） | [`flink-state-processing-api`](../internals/crates-reference.md#flink-state-processing-api) | 用 [State Processor API](../libs/state_processor_api.md) 从有界输入初始化状态，或按算子 UID 改写本地保存点，写出可独立恢复的新保存点。**24/24 通过**。 |
| L4 在线状态查询（1） | [`flink-queryable-state`](../internals/crates-reference.md#flink-queryable-state) | [Queryable State](../ops/state/queryable_state.md) 客户端经 TCP 代理按键读取任务显式注册的值或映射。多个客户端可以并发查询。**44/44 通过**。 |
| L4 外部资源（1） | [`flink-external-resources`](../internals/crates-reference.md#flink-external-resources) | [External Resources](../deployment/advanced/external_resources.md) 根据驱动实际发现的设备数建立资源池，按任务槽校验配额和分配标识。**20/20 通过**。 |
| L4 文档自动化（1） | [`flink-docs`](../internals/crates-reference.md#flink-docs) | 从注册表生成配置表和工厂索引。[仓库文档校验](#m13-文档自动化与架构门禁)结果为 0 drift。 |
| L5 集群、容器与客户端（3） | [`flink-cluster`](../internals/crates-reference.md#flink-cluster)、[`flink-container`](../internals/crates-reference.md#flink-container)、[`flink-clients`](../internals/crates-reference.md#flink-clients) | 启动[集群进程](#进程入口)和会话或应用入口，通过命令行与 REST 客户端部署、提交和管理作业。 |
| L5 SQL 服务与访问（3） | [`flink-sql-gateway`](../internals/crates-reference.md#flink-sql-gateway)、[`flink-sql-client`](../internals/crates-reference.md#flink-sql-client)、[`flink-sql-jdbc-driver`](../internals/crates-reference.md#flink-sql-jdbc-driver) | SQL Gateway 通过 REST v2 管理会话和操作，客户端与驱动按页读取结果。 |
| L6 官方示例与演练（2） | [`flink-examples`](../internals/crates-reference.md#flink-examples)、[`flink-walkthroughs`](../internals/crates-reference.md#flink-walkthroughs) | 提供 [6 个独立示例和 3 套入门演练](#m13-官方示例与演练)，可在本地观察作业图、告警、报表和窗口结果。 |
| L6 专项测试（2） | [`flink-fs-tests`](../internals/crates-reference.md#flink-fs-tests)、[`flink-yarn-tests`](../internals/crates-reference.md#flink-yarn-tests) | 用本地文件系统与回环服务验证文件系统语义、YARN 协议和身份认证。 |
| L6 核心集成测试（1） | [`flink-tests`](../internals/crates-reference.md#flink-tests) | 验证三种状态后端的恢复、故障转移、网络与 RPC、事件时间和 DataStream 与表的协作。 |
| L6 端到端测试（1） | [`flink-end-to-end-tests`](../internals/crates-reference.md#flink-end-to-end-tests) | 通过 REST v1、SQL Gateway REST v2、连接器、发行脚本和脚手架验证[用户操作流程](#集成测试)。 |
| L6 跨里程碑集成测试（1） | [`flink-it`](../internals/crates-reference.md#flink-it) | 通过[跨模块测试](#集成测试)验证作业执行、故障恢复、状态访问、资源分配与部署流程。[M12 端到端验收](../internals/crates-reference.md#m12-端到端验收) **5/5 通过**。 |

### 一期内核与执行引擎

下面展开一期 14 个成员之间的依赖，便于追踪用户作业从集群入口到流任务、状态后端和数据通道的依赖关系。箭头从使用方指向依赖方。实线表示 `[dependencies]`，虚线表示 `[dev-dependencies]`。

```mermaid
flowchart TB
    subgraph foundation["基础层"]
        Err["rh-common-error"]
        Config["rh-common-config"]
        Telemetry["rh-common-telemetry"]
        FS["rh-common-fs"]
    end
    subgraph kernel["内核与通信层"]
        Core["flink-core"]
        RPC["flink-rpc"]
        Network["flink-network"]
    end
    subgraph backends["状态后端层"]
        State["flink-state"]
        Rocks["flink-state-rocksdb"]
        ForSt["flink-state-forst"]
    end
    subgraph runtime["控制面与流执行层"]
        Control["flink-runtime-control"]
        Stream["flink-streaming-runtime"]
    end
    subgraph entry["集群入口与测试层"]
        Cluster["flink-cluster"]
        IT["flink-it"]
    end

    Config --> Err
    Telemetry --> Err
    FS --> Err
    Core --> Err
    RPC --> Core & Err
    Network --> Core & Err
    State --> Core & Network & Err & FS
    Rocks --> Core & State & Err & FS
    ForSt --> Core & State & Err & FS
    Control --> Core & Network & RPC & State & Err & Stream
    Control --> FS
    Stream --> Core & Network & State & Err & FS
    Cluster --> Core & RPC & Control & State & Config & Err & FS & Telemetry
    IT --> Core & Network & RPC & Control & Stream & Err
    IT -.-> Cluster & State & ForSt & Rocks & Config & FS & Telemetry
```

基础层提供各组件共用的服务。`rh-common-error` 用 `RhError` 和 `ErrorCode` 传递错误。`rh-common-config` 将嵌套的 TOML 表展开为点分键。`rh-common-telemetry` 初始化日志并提供计数器和 Gauge。`rh-common-fs` 提供文件系统接口和本地实现，支持通过临时文件和重命名原子替换目标文件。

各层通过 `flink-core` 共享作业、算子和执行尝试的标识，以及记录、键组和缓冲区等类型。例如，调度器和状态后端使用同一套键组分配规则，因而可以分别判断一条记录和它的状态属于哪个子任务。

### 二期存储、连接器与部署

- **二期 M4**　M4-Step1 新增 6 个 crate，涵盖[状态变更日志](../ops/state/changelog.md)、状态后端、文件系统、数据格式、Web 服务和客户端。M4-Step2 新增 `flink-connectors` 和 `flink-libraries`，提供[文件与 Socket 连接器](../connectors/datastream/file.md)和[复杂事件处理（CEP）](../libs/cep.md)。
- **二期 M5**　`flink-container` 提供[会话与应用入口](../deployment/resource-providers/standalone/docker.md)。`flink-kubernetes` 和 `flink-yarn` 提供资源管理接口与内存测试实现。[M8](#m8-集群部署与作业提交) 增加了面向集群的协议客户端和通用 `JobGraph` 入口。

### 三期 M6-Step1（已签收）

| 分层 | crate | 职责与协作方式 |
| --- | --- | --- |
| 表的公共类型 | `flink-table-common` | 定义 `Schema`、`RowData`、`RowKind` 和异步 `Catalog` 接口，供 Table API、规划器和表运行时共享。 |
| [Table API](../dev/table/overview.md) | `flink-table-api` | `TableEnvironment` 管理本地会话和有界表，`Table::execute` 同步返回结果。 |
| SQL 规划 | `flink-table-planner` | `Planner` 读取目录元数据，将 SQL 转换为逻辑计划，再优化并生成物理计划。调用方负责执行计划。 |
| 表运行时 | `flink-table-runtime` | 按列下标执行过滤、投影、分组聚合、滚动窗口聚合和变更记录物化。有状态算子通过 `flink-state` 保存快照，可接入 `flink-streaming-runtime` 的单输入算子接口。 |
| [DataStream API V2](../dev/datastream-v2/overview.md) | `flink-datastream` | 在本地串行处理有界输入，按键管理状态和定时器。可通过 `to_connector` 将结果写入 `flink-connectors` 的 Sink V2。 |
| [指标系统与 Reporter](../ops/metrics.md) | `flink-metrics` | 实现 `rh-common-telemetry` 的指标注册接口。报告器共享一次采集的快照，输出 Prometheus 文本或 tracing 日志。 |

### 三期 M6-Step2 正式签收（2026-12-27）

[`flink-sql-gateway`](../internals/crates-reference.md#flink-sql-gateway) 在每个会话中创建独立的 `TableEnvironment`，按提交顺序处理语句。内部 [`engine` 模块](../../crates/flink-sql-gateway/src/engine/mod.rs)调用 `Planner::plan_exec` 生成物理计划，将列名转换为列下标，再调用表运行时的算子对内存中的有界表执行过滤、投影、分组聚合和 `TUMBLE` 滚动窗口聚合。

普通分组查询默认由 `ChangelogSinkMaterializer` 物化最终结果。设置 `sql-client.execution.result-mode=changelog` 可读取包含回撤记录的变更流。客户端通过 REST v2 查询操作状态并分页读取结果。该服务独立于 JobManager 的 REST API v1，不向集群提交作业。

另外两个 crate 直接复用 `flink-table-common` 的类型，各自提供库接口。

- [`flink-python`](../internals/crates-reference.md#flink-python) 用逻辑类型描述 Python UDF 的输入和输出。`PythonFunctionRunner` 通过 `WorkerChannel` 收发带长度前缀的二进制帧。本地模拟实现 `LocalMockPythonWorker` 只执行显式注册的 Rust 函数。也可使用[独立解释器与 Worker 进程池](../dev/python/overview.md#复用-python-worker-进程)，支持通过 Arrow IPC 传递向量化 UDF 的成批数据。
- [`flink-models`](../internals/crates-reference.md#flink-models) 用 `ModelCatalog` 管理模型元数据。`ModelProviderRegistry` 按模型描述选择提供方，创建同步或异步推理执行器。执行器按 `ModelSchema` 校验输入和输出行。

### M7-Step1 存储、格式与动态表

应用程序通过 `FileSystemRegistry` 按 URI 选择[文件系统](../deployment/filesystems/overview.md)。注册表默认仅包含 `file://` 和 `mem://`。显式注册 HDFS、S3 或 OSS 后，应用可以通过同一注册表读写远端数据文件和[检查点](#快照与检查点存储)。[WebHDFS 客户端](../deployment/filesystems/hdfs.md)支持通过 HTTPS 访问 NameNode 和重定向后的 DataNode。

`flink-formats` 按 `Schema` 在字节序列与 `RowData` 之间转换数据。Parquet、ORC、Avro 和 Protobuf 的读取接口支持[按列名或下标投影](../connectors/table/formats/overview.md#表结构与列投影)。Parquet 和 ORC 使用自有列式布局，无法与标准文件互读。

`flink-table-common` 定义动态表与格式工厂接口。[`TableEnvironment`](../../crates/flink-table-api/src/environment/factories.rs) 在会话中注册工厂，根据建表选项创建动态表源和表接收器。

### M7-Step2 动态表读写与 SQL 格式绑定

[SQL Gateway](../../crates/flink-sql-gateway/src/service.rs) 为每个会话的 `TableEnvironment` 注册六种[格式工厂](../connectors/table/formats/overview.md#与-sql-的集成)、[内置动态表连接器](../connectors/table/overview.md#注册内置工厂)和独立的 `memory` 表工厂。内置连接器从 M7 的 5 个标识扩展到 [M13 的 11 个标识](#m13-扩展连接器)。直接创建 `TableEnvironment` 时，应用可在同一个注册表上依次调用 [`register_builtin_format_factories`](../../crates/flink-formats/src/lib.rs) 和 [`register_builtin_connector_factories`](../../crates/flink-connectors/src/lib.rs)。

以[将生成的数据写入文件并回读](../connectors/table/overview.md#将生成的数据写入文件并回读)为例，`INSERT INTO ... SELECT` 通过 `datagen` 表源的 `scan_rows` 读取有界输入，再调用 `filesystem` 表接收器的 `write_rows` 写入结果。查询文件表时，表源用相应的解码器还原行数据。`filesystem` 和 `kafka` 都能通过 `format` 选择 `parquet`、`orc`、`avro`、`protobuf`、`json` 或 `csv`。

[Kafka 连接器](../connectors/datastream/kafka.md)使用共享事务型测试 broker。SQL 表源按分区读取有界快照。启用事务后，表接收器在每次 `write_rows` 调用内完成预提交和提交。[流执行运行时的两阶段提交](#source-v2-快照与-sink-v2-两阶段提交)由检查点协调器驱动。HBase 按行键和列族读写数据，JDBC 支持连接池、批量写入和按主键更新或插入（Upsert），两者都使用进程内存储。

### M8 集群部署与作业提交

[`flink` 部署命令](../deployment/cli.md#部署集群)通过 `flink-clients` 将部署计划交给对应的集群描述符。两种资源提供者都支持会话和应用模式。

- **[YARN](../deployment/resource-providers/yarn.md#客户端接口)**　客户端暂存原生二进制文件，通过 RM REST v1 提交应用。原生 [`flink-yarn-am`](../deployment/resource-providers/yarn.md#原生-applicationmaster-入口) 注册后，在后台通过 AMRM 心跳获取容器分配结果，通过 NM 启停 TaskManager。默认通过 HTTP/JSON 网关访问 AMRM 和 NM。Rust 应用也可为这两段通信选择[原生 Hadoop IPC](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)。
- **[Native Kubernetes](../deployment/resource-providers/native_kubernetes.md#kubernetes-客户端与资源管理)**　`HttpKubeClient` 通过 HTTP 或 HTTPS 访问 API Server。集群描述符创建 Deployment、Service 和 ConfigMap。需要独立 TaskManager Pod 时，调用方可启动[异步资源管理驱动](../deployment/resource-providers/native_kubernetes.md#自动补建-taskmanager-pod)，通过 Pod Watch 跟踪本次申请的 Pod。Pod 终止或被删除时，驱动按原规格补建。调用方主动释放的 Pod 不会补建。

会话模式通过 [`POST /v1/jobs`](../deployment/cli.md#提交请求) 接收作业图，作业结束后可继续提交。应用模式在启动时[加载单个作业图](../deployment/cli.md#启动单个应用)。两个入口共用 [`JobGraphLoader`](../../crates/flink-cluster/src/job_graph_loader.rs) 校验版本 1 的 JSON，再由 [`JobGraphExecution`](../../crates/flink-cluster/src/job_graph_execution.rs) 计算所需的槽位并生成 `DistributedJobSpec`。工作节点按槽记录源进度，服务端在作业完成或排空后按拓扑顺序归约分区结果。

该入口支持带分支与汇合的[有界数值作业](../deployment/cli.md#jobgraph-格式与执行限制)，不加载任意用户代码或 JAR。作业图中的边描述分区方式，不能据此推断下游算子已跨节点交换数据。协议测试对接本地 Mock 服务，四种部署模式的 `--dry-run` 只做离线自检。生产集群互通需另行验证。

### M10 分布式作业图编译

同一个程序可以在本地处理记录，也可以先编译作业图，检查每个算子的并行度、输入分区和状态声明。编译器生成的原生 [`JobGraph`](../../crates/flink-runtime-control/src/graph.rs) 描述调度拓扑。完整计划还保存各个顶点和中间数据集对应的执行信息。

| 编程接口 | 编译器与返回值 | 完整计划中的信息 |
| --- | --- | --- |
| [DataStream API V2](../dev/datastream-v2/overview.md#编译为分布式-jobgraph) | [`JobGraphTranslator`](../../crates/flink-datastream/src/translator/job_graph_translator.rs) 生成 `TranslatedJobGraph` | 记录算子链、状态声明、水位线策略和检查点配置。根据输入边选择直接转发（`Forward`）、重新分区（`Rebalance`）或按键分区（`KeyBy`）。 |
| [复杂事件处理（CEP）](../libs/cep.md#编译为分布式-jobgraph) | [`CepJobGraphTranslator`](../../crates/flink-libraries/src/cep/cep_job_graph_translator.rs) 生成 `TranslatedCepJobGraph` | 源、匹配算子和输出端各占一个顶点。计划记录模式、非确定有限自动机（NFA）的结构和状态名称。按键模式可以并行匹配，全局模式的并行度固定为 1。 |

例如，按账户累计交易金额，同时为每个账户匹配一对相邻事件。为两份计划选择相同的键、并行度和最大并行度后，两个分区器的 `partition_for_key` 都按[键组](#键组与并行度)计算目标子任务。同一账户在两份计划中分配到相同编号的子任务。活跃的匹配路径和累计值由检查点保存，详见[多进程分区与恢复示例](../dev/datastream-v2/overview.md#多-taskmanager-分区与故障恢复)。

[`ExecutionEnvironment::compile_to_job_graph`](../../crates/flink-datastream/src/stream.rs) 读取已登记的 Sink，不会触发执行。随后调用 `execute()` 仍在本地串行处理有界输入。`PatternStream::compile_to_job_graph` 只读取模式定义。重新载入 CEP 计划时，应用通过 [`CepPatternSpec::bind_conditions`](../libs/cep.md#保存计划与绑定条件) 按模式节点名称提供匹配条件。

两种计划都可以用 `to_submission_json()` 导出[版本 1 作业图](../deployment/cli.md#jobgraph-格式与执行限制)。该格式保留拓扑、并行度、检查点间隔和保存点恢复选项等信息，无法携带 Rust 闭包、键选择函数或 CEP 匹配逻辑。只将该文件交给 `flink run`，集群会按有界数值作业执行。

### M10 SQL 客户端与目录

即使 SQL 客户端和 Rust 应用连接到同一个 SQL Gateway，它们也会分别打开会话。每个会话都有自己的 `TableEnvironment`，一个会话创建的内存表对另一个会话不可见。

- **[SQL 客户端（SQL Client）](../dev/table/sql_client_and_jdbc.md#启动-sql-客户端)**　`flink-sql-client` 默认启动内嵌 Gateway，也可通过 `--endpoint` 连接已启动的服务。`CliClient` 解析交互式输入和脚本，[`Executor`](../../crates/flink-sql-client/src/gateway/executor.rs) 提交语句、等待操作完成并获取各页结果。用户可选择 Table、Changelog 或 Tableau [显示模式](../dev/table/sql_client_and_jdbc.md#显示查询结果)。
- **[JDBC 风格驱动（JDBC Driver）](../dev/table/sql_client_and_jdbc.md#在-rust-中使用-jdbc-风格驱动)**　`flink-sql-jdbc-driver` 是异步 Rust 库，不提供 Java JDBC 驱动 JAR。`FlinkDriver::connect` 打开连接，`FlinkPreparedStatement` 在客户端把绑定值编码为 SQL 字面量，`FlinkResultSet` 在读完当前页后按需请求下一页。应用还可以取消查询和读取结果集元数据。

在 Table API 中，[`TableEnvironment`](../../crates/flink-table-api/src/environment.rs) 创建会话时向 [`CatalogRegistry`](../../crates/flink-table-api/src/catalog/factory.rs) 注册 `generic_in_memory` 和 `hive` 两种目录工厂。执行 [`CREATE CATALOG ... WITH (...)`](../dev/table/hive_catalog.md#创建和切换目录) 时，注册表按 `type` 查找 `CatalogFactory`，校验选项，再由工厂创建目录并由会话注册。连接本项目的 Gateway 时，SQL 客户端的 `CREATE CATALOG name` 只创建[客户端命名空间](../../crates/flink-sql-client/src/cli/catalog.rs)，不会调用 Hive 目录工厂。

[`HiveCatalog`](../../crates/flink-table-api/src/catalog/hive/mod.rs) 管理数据库、表和分区的元数据。使用[本地 JSON 文件](../dev/table/hive_catalog.md#本地文件与重启恢复)时，重开目录可以找回表定义。没有配置连接器的表，其行数据只保存在原会话中。[Mock Thrift Metastore](../dev/table/hive_catalog.md#mock-thrift-metastore) 在服务存活期间让多个客户端共享内存中的元数据，只实现部分元数据 RPC。当前测试未验证与真实 Hive Metastore 的互操作性。

### M10 流式 Join 的规划与执行

两张表按同一个键关联时，时间条件决定了哪些记录可以匹配。例如，订单可以关联下单后一定时间内的支付记录，也可以关联下单时生效的汇率。[`Planner::plan_exec`](../../crates/flink-table-planner/src/planner.rs) 从目录读取表结构，依据[连接条件、时间属性和主键](../../crates/flink-table-planner/src/planner/join_rules.rs)选择策略并推导输出的变更类型。

| 连接方式 | [物理节点](../../crates/flink-table-planner/src/stream_physical_join.rs) | [表运行时](../../crates/flink-table-runtime/src/operators/join/mod.rs)如何处理记录 |
| --- | --- | --- |
| [Regular Join](../dev/table/joins.md#regular-join) | `StreamPhysicalJoin` | `StreamingJoinOperator` 处理两侧的插入、更新和删除。外连接会在首次匹配时撤回先前补空的行。两侧可以分别设置状态生存时间（TTL）。 |
| [Interval Join](../dev/table/joins.md#interval-join) | `StreamPhysicalIntervalJoin` | `IntervalJoinOperator` 在事件时间或处理时间区间内匹配两个只插入的输入流，区间结束后清理过期状态。 |
| [Temporal Join](../dev/table/joins.md#temporal-join) | `StreamPhysicalTemporalJoin` | `TemporalRowTimeJoinOperator` 按键保存右表版本。水位线推进时，按左行的事件时间查找当时生效的版本。 |
| [Lookup Join](../dev/table/joins.md#async-lookup-join) | `StreamPhysicalLookupJoin` | 处理左行时按键查询维表。异步模式下，`AsyncLookupJoinRunner` 控制并发、超时、重试和缓存。 |

`FOR SYSTEM_TIME AS OF` 引用左表的事件时间属性时，规划器选择 Temporal Join，等值条件须覆盖右表主键。引用处理时间属性时，规划器选择 Lookup Join，默认生成同步计划，可用 [`LOOKUP` 提示](../dev/table/joins.md#lookup-hint)指定异步模式。

当前 [Gateway 的有界执行引擎](../../crates/flink-sql-gateway/src/engine/mod.rs)尚不能执行上述四类节点。生成物理计划后，调用方还需创建算子并提供输入。前三种算子都实现了 `TwoInputStreamOperator`，支持[快照与恢复](../../crates/flink-table-runtime/src/state.rs)。[四类 Join 的组合示例](../../crates/flink-table-runtime/tests/m10_streaming_joins.rs)直接调用 Rust 算子，先给订单补充账户和付款信息，再按下单时间查找历史汇率，最后异步查询币种名称。

异步查询需要将运行时与连接器的查询接口对接起来。[表运行时](../../crates/flink-table-runtime/src/operators/join/async_lookup_join_runner.rs)和[连接器](../../crates/flink-connectors/src/lookup/async_lookup_function.rs)各自定义了 `AsyncLookupFunction`。前者接收 `&RowData`，后者接收 `&[FieldValue]`。[端到端测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)通过适配器将查询键的 `&key.fields` 传给连接器。

[JDBC 和 HBase 维表查询函数](../dev/table/joins.md#连接器与外部服务)可以读取进程内存储，也可以用换行分隔的 JSON 消息访问 TCP Mock 服务。该协议不能直接连接外部生产数据库或 HBase 集群。这里的 JDBC 连接器用于读取维表，与访问 SQL Gateway 的 JDBC 风格驱动用途不同。

### M13 扩展连接器

[`flink-connectors` 的 4 个新模块](../internals/crates-reference.md#m13-扩展连接器与工厂注册)沿用 Source V2、Sink V2 和动态表接口。建表时，`connector` 指定工厂标识。读表和写表分别查找表源与表接收器工厂。6 个新增标识中，4 个同时支持读写，2 个只支持读取。

| 连接器与标识 | 读取与恢复 | 写入与提交 |
| --- | --- | --- |
| [Elasticsearch 7 / 8](../connectors/table/overview.md#elasticsearch)（`elasticsearch-7`、`elasticsearch-8`） | 按分片执行有界搜索。恢复时根据已输出的行数继续读取，要求索引和分片布局保持稳定。 | 通过 `_bulk` 批量写入。启用检查点刷新时等待写入确认，提供至少一次语义。按主键生成稳定的文档 ID 可使重复的 Upsert 落到同一文档。 |
| [MongoDB](../connectors/table/overview.md#mongodb)（`mongodb`） | 对集合分区，按游标分页读取。分片快照保存当前读取进度，恢复时可继续扫描。 | 按批执行插入、替换、更新和删除。精确一次模式先暂存事务，提交后才对读取器可见。 |
| [Pulsar](../connectors/table/overview.md#pulsar)（`pulsar`） | 按主题和分区跟踪订阅游标。表源读取有界快照，恢复的 Source V2 分片使用已保存的位置。 | 按路由策略选择分区。精确一次模式把待提交的事务 ID 交给提交器，以便提交、回滚和重放。 |
| [CDC](../connectors/table/overview.md#mysql-与-postgresql-cdc)（`mysql-cdc`、`postgres-cdc`） | 默认先分块读取快照，再按各块的高水位过滤快照已覆盖的变更。增量阶段分别记录 MySQL binlog 位点或 PostgreSQL WAL 的 LSN。 | 两个标识均只提供表源。更新时依次输出更新前和更新后的行。 |

表接口的 `scan_rows` 返回有限的行集合。MongoDB 和 Pulsar 的表接收器在一次 `write_rows` 内完成写入与提交。流作业通过[检查点协调器](#source-v2-快照与-sink-v2-两阶段提交)管理跨算子的提交时机。Elasticsearch 使用同步 HTTP 或内存存储，其余三个模块使用进程内实现或基于 JSON 的 TCP 模拟服务。

### M13 官方示例与演练

[`flink-examples`](../internals/crates-reference.md#flink-examples) 的 6 个程序分别演示批流词频、商品销量窗口、新闻点击、订单与发货记录连接、CEP 欺诈检测和有限状态机。以[词频示例](../../crates/flink-examples/examples/word_count.rs)为例，同一条流水线分别以批模式和流模式编译并在本地执行。可以对比两张作业图的边类型和写入次数，再核对最终词频。

[`flink-walkthroughs`](../../crates/flink-walkthroughs/README.md) 将 3 个场景串在同一个入口中。账户欺诈检测用交易时间戳推进虚拟处理时钟，小时消费报表用 Table API 分组并写回进程内 JDBC 表，服务指标演练把 `TUMBLE` 查询的物理计划[绑定到运行时算子](../../crates/flink-walkthroughs/src/streaming_sql_metrics/execution.rs)。指标演练中，即使某条请求被状态码过滤，源水位线仍会根据它的时间戳推进，影响后续请求是否迟到。

### M13 文档自动化与架构门禁

[`flink-docs`](../internals/crates-reference.md#flink-docs) 与 SQL Gateway 调用相同的内置注册函数。生成器枚举工厂的读写角色和选项，结合配置元数据生成 Markdown、JSON 与统计摘要。索引另列出仅提供 DataStream 源的 `socket`，网关会话自行注册的 `memory` 表不在该索引中。

[`flink-architecture-tests`](../internals/crates-reference.md#flink-architecture-tests) 解析工作区及各成员的清单，按[七层依赖图](#工作区分层图)检查成员覆盖、反向依赖、环路和基础测试工具隔离。命名规则检查包名、入口、目录和 Rust 文件名。`src/bin/` 直属的 CLI 文件允许采用 `kebab-case`。M13 签收时，51 个 crate 的分层与 `snake_case` 命名门禁 **0 违规**，[`flink-docs --verify-repo`](../deployment/cli.md#flink-docs-文档生成与零漂移校验) 核对[配置](../deployment/config.md)、[连接器](../connectors/table/overview.md)和[格式](../connectors/table/formats/overview.md)参考页的结果为 **0 drift**。

## Rust-Flink 集群剖析

### JobManager

JobManager 负责协调作业。在当前的[分布式控制面](../../crates/flink-runtime-control/src/distributed.rs)中，`DistributedResourceManager` 管理执行器注册、心跳和任务槽分配。`DistributedJobMaster` 直接接收计数作业，为每个作业构建执行图、部署子任务并协调检查点。Dispatcher 的通信接口 `DispatcherGateway` 仍只有 Trait 定义。

自 M5-Step1 起，[`flink-cluster` 直接依赖 `flink-runtime-web`](../../crates/flink-cluster/Cargo.toml)。常驻 JobManager 通过 [`StandaloneRpcCluster::bind_rest`](../../crates/flink-cluster/src/standalone.rs) 启动 [`RestServer`](../../crates/flink-cluster/src/rest.rs)。会话入口单独处理作业提交，其他请求交给 `WebMonitorServer`。[取消作业](../deployment/cli.md#取消请求)时，分布式后端通过原生 `cancel_job` RPC 通知 JobMaster。任务取消并释放任务槽（Slot）后，执行图进入 `JobStatus::Canceled`，REST 与 RPC 查询返回一致的终态。

例如，执行图跟踪每个子任务当前的执行尝试。重启时，新的尝试获得新的 `ExecutionAttemptID`。即使上一次尝试的完成消息此时才到达，执行图也不会将新尝试标记为已完成。

### TaskManager

TaskManager 负责执行任务，并在任务之间缓冲和交换数据。`TaskDeploymentDescriptor` 描述一次任务部署所需的执行标识、资源分配标识、输出分区、输入门和可选的恢复信息。流任务、网络缓冲池和状态后端分别承担记录处理、数据交换和状态访问。

任务槽（task slot）表示可分配给任务的资源。常驻模式下，`DistributedTaskExecutor` 注册可用槽位并定期发送心跳。每个计数子任务占用一个槽位，提交时空闲槽位不足会返回错误。本地调度器在调用线程上协作执行多个子任务，不分配集群任务槽。

### 外部资源与任务槽

[`flink-external-resources`](../deployment/advanced/external_resources.md) 将设备发现和任务槽分配关联起来。调用方为每个 TaskManager 创建 `ExternalResourceRegistry`，用 `register_driver` 注册驱动。内置 `GpuDriver` 读取发现脚本输出的第一行，对逗号分隔的设备标识去重。资源池容量取决于驱动实际返回的设备数。

资源管理器返回 [`SlotAssignment`](../../crates/flink-runtime-control/src/distributed.rs) 后，调用方通过 [`allocate_slot`](../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs) 一次预留该槽所需的各类设备，再用 `provider_for_slot` 把 `SlotResourceProvider` 交给算子。算子调用 `get_external_resource_infos("gpu")` 取得句柄，通过 `index()` 读取设备标识。任务结束时，调用方需分别向注册表归还设备（`release_slot`）和向资源管理器释放任务槽。

例如，两个槽共享一个有两块 GPU 的资源池。第一个槽占用一块后，第二个槽申请两块会失败，仍可改为申请一块。第一个槽释放后，即使同一槽位分配给新任务，旧提供方也无法凭原来的 `AllocationID` 查询新分配的设备。已取得的 `ResourceHandle` 只包含设备元数据，注册表不负责隔离物理设备。

### 持久化 Blob 与主动心跳

M9 在 `flink-runtime-control` 中新增两组接口。作业需要在进程重启后取回部署数据时，调用方可以使用 [`BlobServer`](../../crates/flink-runtime-control/src/blob/blob_server.rs)。例如，`put_job_graph` 把作业图序列化为 JSON，返回与作业关联的永久键。配置 [`FileSystemBlobStore`](../../crates/flink-runtime-control/src/blob/file_system_blob_store.rs) 后，服务先通过 `FileSystemRegistry` 选定的文件系统写入数据，再将副本放入本地缓存。

缓存按最近最少使用（LRU）顺序淘汰，同时受总字节数和条目数限制。缓存未命中时，服务从存储中读回数据并校验 SHA-256。即使本地缓存已清空，重启后仍可用原来的作业 ID 和永久键调用 `get_job_graph`。调用 `cleanup_job` 才会同时清理该作业的缓存和后端数据。保存依赖文件的字节不会使集群入口具备加载 JAR 的能力。

[主动心跳](../deployment/config.md#主动心跳)由资源管理器发起。调用 `DistributedResourceManager::start_with_heartbeat_services` 后，`HeartbeatServicesImpl` 创建 [`HeartbeatManagerImpl` 的发送版本](../../crates/flink-runtime-control/src/heartbeat/heartbeat_manager_impl.rs) `HeartbeatManagerSenderImpl`，为每个已注册执行器独立发送探测请求。有效应答刷新超时时间，并报告已部署的任务数。

若执行器未及时应答，或连续 RPC 失败达到配置的阈值，资源管理器会摘除该执行器，向 JobMaster 报告丢失的槽位分配。后续恢复依赖[可用槽位和已完成的检查点](#确定重启范围与恢复状态)。[常驻入口](../../crates/flink-cluster/src/standalone.rs)仍调用 `DistributedResourceManager::start`，默认由执行器发起心跳。这两种模式都独立于 YARN 的 AMRM 心跳。

### 进程入口

两个进程都调用 [`bootstrap`](../../crates/flink-cluster/src/lib.rs)，接受一个可选的 TOML 文件路径和 `--serve`，两者顺序任意。日志过滤优先采用环境变量 `RUST_LOG`，其次采用 `log.level`，两者均未设置时使用 `info`。

- **默认引导模式**　未指定 `--serve` 且未启用 `cluster.serve` 时，程序记录 `Flink M0 bootstrap complete` 后退出，不绑定 RPC 端口。
- **常驻模式**　传入 `--serve`，或将 `cluster.serve` 设为 `true` 时，程序在 Tokio 的 `current_thread` 运行时上启动 `TcpRpcService`。收到 `Ctrl-C` 或 Unix 上的 `SIGTERM` 后，进程关闭 RPC 服务并退出。

| 常驻进程 | RPC 绑定地址 | 启动行为 |
| --- | --- | --- |
| `flink-jobmanager` | `jobmanager.rpc.address` 和 `jobmanager.rpc.port`，默认 `127.0.0.1:6123` | 在同一监听端口启动 `DistributedResourceManager` 和 `DistributedJobMaster`。资源管理器按 `heartbeat.timeout` 检测执行器超时，默认 3000 ms。REST API 和 Web UI 共用[监听地址](../deployment/config.md#rest-监听地址)，默认为 `127.0.0.1:8081`。 |
| `flink-taskmanager` | `taskmanager.rpc.address` 和 `taskmanager.rpc.port`，默认 `127.0.0.1:0`，端口由系统分配 | 通过 `ClusterLeaders::discover` 从 JobManager 获取端点和会话标识，随后启动 `DistributedTaskExecutor`。默认提供 2 个任务槽（`taskmanager.numberOfTaskSlots`），每 250 ms 发送一次心跳（`heartbeat.interval`）。 |

TaskManager 发现端点失败时，在 10 秒的重试窗口内每隔 100 ms 重试。单次连接和 RPC 调用有各自的超时限制，发现过程的总耗时可能超过 10 秒。配置示例见[配置参考](../deployment/config.md)。

`flink-cluster` 还提供 `JobOverview`、`CheckpointStats` 和 `BufferPoolStats`，分别用于序列化作业、检查点和缓冲池的状态。

### 发行版与作业脚手架

[`flink-dist`](../try-flink/local_installation.md#发行版打包与本地启停flink-dist) 负责组装集群运行目录。`DistributionBuilder::assemble` 生成 `bin/`、`conf/`、`lib/`、`examples/` 和 `log/`，写入 `VERSION` 与 `manifest.json`。[`DistributionArchive::pack_tar_gz`](../../crates/flink-dist/src/archive.rs) 调用支持 gzip 的系统 `tar` 生成单根目录的 `.tar.gz` 发行包。打包前和解压后都按清单核对文件、大小与 CRC-32。解压时在暂存目录完成校验，再将文件发布到目标目录。

发行版默认不捆绑原生程序。可在组装时把预编译程序复制到 `lib/`，也可在启动时用 `FLINK_BIN_DIR` 指定程序目录。[集群启动脚本](../../crates/flink-dist/src/scripts/start-cluster.sh)依次启动 JobManager 和 TaskManager。管理脚本传入 `--serve`，默认读取随包生成的 `conf/config.toml`。这份配置默认设置 1 个任务槽，直接启动未提供槽位配置的 TaskManager 时则使用进程默认值 2。若 TaskManager 启动失败，脚本只回滚本次启动的 JobManager。

[`flink-quickstart`](../try-flink/local_installation.md#作业工程脚手架flink-quickstart) 负责生成独立的 Rust 作业工程。`QuickstartGenerator::render_files` 在内存中预览 4 个文件，`generate` 将包清单、入口源码、示例配置和说明写入本地目录。`DataStreamV2` 模板使用 `ExecutionEnvironment` 按水果累计销量，`TableSql` 模板使用 `TableEnvironment` 筛选记录并计算收入。两种模板把各自需要的 API 依赖写入生成工程的 `Cargo.toml`。两个示例均在本地处理有界输入，生成器不编译工程，也不向集群提交作业。

### 通过 Rust 客户端提交计数作业

1. 调用 `ClusterLeaders::discover` 获取端点信息，再用 `DistributedClusterClient::connect` 连接资源管理器和 JobMaster。可通过 `list_task_executors` 查看已注册的执行器及空闲槽位。
2. 调用 `submit_job` 提交 `DistributedJobSpec`，取得 `JobID`。每个子任务独立累加从 1 到 `target_count` 的整数。`step_delay_ms` 指定两次累加之间的等待时间，单位为毫秒。
3. 作业运行时，可用 `trigger_checkpoint` 手动触发检查点。`query_job_status` 返回的 `DistributedJobReport` 包含作业状态、已完成的检查点 ID、故障恢复次数、恢复所用的检查点和各子任务的输出。

例如，[控制面测试](../../crates/flink-runtime-control/src/tests/distributed.rs)将并行度设为 2，`target_count` 设为 80。两个子任务各自得到 `1 + 2 + … + 80 = 3240`。计数任务没有输入分区，后文介绍的 TCP Shuffle 用于需要在任务间交换数据的场景。

### 使用 `flink run` 提交作业

M10 完善了从读取作业包到跟踪作业状态的[完整提交流程](../deployment/cli.md#提交作业)。使用 `flink run <path>` 或 `flink run --job-graph <path>` 时，客户端按以下步骤处理。

1. **读取并校验作业图**　[`JobGraphPackage::load`](../../crates/flink-clients/src/cli/job_graph.rs) 接受版本 1 的 JSON 作业图、带配置的作业包或包含 `jobgraph.json` 的目录。[`-D` 动态配置](../deployment/cli.md#作业包与配置优先级)可覆盖包内配置。`-p` 覆盖默认并行度，保留顶点显式指定的并行度。`-s` 指定恢复用的保存点，`-n` 允许跳过无法映射的状态，使用时须提供恢复路径。
2. **选择运行目标**　[`-t` 选项](../deployment/cli.md#选择运行目标)默认使用已有的 REST 会话。也可以在 YARN 或 Kubernetes 上部署新会话，等服务就绪后由 `RestClusterClient` 向会话发送一次 `POST /v1/jobs`。选择应用模式时，[客户端](../../crates/flink-clients/src/cli/run.rs)随部署交付作业图，由应用入口启动作业，无需再次提交。
3. **跟踪结果**　默认的[附加模式（Attached）](../deployment/cli.md#attached-与-detached-模式)根据作业 ID 跟踪状态变化，直到作业完成、失败或取消。若设置了[跟踪超时](../../crates/flink-clients/src/cli/monitor.rs)，超时后客户端退出，不会取消或重新提交作业。指定 `-d` 后进入分离模式（Detached），客户端在会话接受作业或应用部署成功后返回。

### 嵌入式 Web UI

M10 的 [Web UI](../ops/debugging/web_ui.md#打开-web-ui) 是一个单页应用（SPA）。[`WebMonitorServer`](../../crates/flink-runtime-web/src/server.rs) 在编译时嵌入 HTML、CSS 和 JavaScript。浏览器从同一服务获取静态资源和[监控数据](../ops/debugging/web_ui.md#rest-端点)，无需单独部署前端服务。

选择一个作业时，页面通过 `GET /jobs/:jobid/plan` 读取执行计划并绘制作业图。单击顶点可以查看各子任务的反压比例和该顶点的火焰图。日志页可以分别查看 JobManager 和 TaskManager 的日志。排查问题前，请先确认[后端提供的数据](../ops/debugging/web_ui.md#数据来源与限制)。

- 会话入口的 [`GraphBackend`](../../crates/flink-cluster/src/rest/job_submit_handler.rs) 提供顶点列表。监控服务据此按顺序推断一条链，无法还原作业中的所有分支和汇合。
- [`WebMonitorBackend`](../../crates/flink-runtime-web/src/backend.rs) 未提供反压或调用栈样本时，监控服务会生成[示例数据](../../crates/flink-runtime-web/src/sampling.rs)。内置后端的日志是事件或状态摘要，不读取主机上的进程日志文件。

[提交表单](../ops/debugging/web_ui.md#提交-jobgraph)将原生 `JobGraph` 和选项发送到 `POST /jobs`，需要监控后端支持原生图提交。会话集群的[提交监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)会先处理 `POST /jobs` 和 `POST /v1/jobs`，要求请求体为版本 1 作业图。向这类会话提交作业时，请使用 [`flink run`](#使用-flink-run-提交作业)。

## 任务与算子链

### 从作业图到执行图

作业图（`JobGraph`）描述要执行的计算。每个 `JobVertex` 记录算子标识、并行度、输入边和中间结果。`DefaultExecutionGraphBuilder` 校验输入关系并按拓扑顺序展开顶点，得到执行图（`DefaultExecutionGraph`）。并行度为 2 的顶点对应两个 `ExecutionVertex`，每个执行顶点都有自己的键组范围和执行状态。

在[本地窗口求和示例](../../crates/flink-runtime-control/src/tests/local.rs)中，数据源、窗口、累计求和和输出端的并行度均为 2。四个作业顶点一共展开为八个子任务。数据源通过 `AllToAll` 边连接窗口，两个数据源子任务都能向任一窗口子任务发送记录。后两条边采用 `Pointwise`，在这个等并行度的例子中，上下游子任务一一对应。

### 本地调度与算子链

`LocalExecutionScheduler` 按顶点注册数据源、算子任务和输出端，检查相邻顶点的记录类型，再轮流从数据源或输入队列取出一个元素。流水线通道中尚有未消费的元素时，上游会让出执行机会。对于 `Blocking` 边，下游要等相应通道写完后才开始读取。

算子链将相邻算子放入同一个任务，减少任务间的数据交换。`JobVertex.operator_ids` 可以记录多个算子标识。当前的 `OneInputStreamTask` 持有一个单输入算子，本地调度器不会自动将相邻顶点合并成算子链。上例中窗口与累计求和仍是独立的任务。

### 键组与并行度

`key_by` 决定记录沿哪条通道发送。它作用于非广播的 `AllToAll` 边，不增加执行顶点。下游的最大并行度决定键组总数，实际并行度决定这些键组如何分配给子任务。

1. `JavaHashCode` 按对应 Java 类型的 `hashCode()` 规则计算哈希值。自定义键需要实现这个 Trait。
2. `KeyGroupRangeAssignment` 计算 `murmur_hash(key.java_hash_code()) % max_parallelism`，得到键组编号。
3. 每个子任务负责一个连续的闭区间 `KeyGroupRange`。键组编号落在哪个区间，记录就交给哪个子任务。

并行度的有效范围是 `1..=32768`，其中 `UPPER_BOUND_MAX_PARALLELISM = 1 << 15`，实际并行度不能超过最大并行度。上例的最大并行度为 16，两个窗口子任务分别负责 `[0, 7]` 和 `[8, 15]`。整数键 `1` 属于键组 6，因此两个数据源中键为 `1` 的记录都会到达第一个窗口子任务。

## 流执行运行时

### Mailbox 与流任务

`OneInputStreamTask` 在打开算子之前先初始化或恢复状态。一个逻辑输入可以有多条物理通道。任务从各通道接收记录、水位线和屏障，并将记录交给算子的 `process_element` 方法。

`MailboxProcessor` 在任务所属的线程上执行邮件。邮件按优先级处理，同一优先级内按到达顺序执行。任务调用 `invoke` 时，处理输入是邮箱循环的默认动作。默认动作挂起时，邮箱仍能处理异步状态回调和取消请求。本地调度器也可以调用 `process_input`，每次推进一个输入事件。

### 水位线与事件时间窗口

水位线（Watermark）表示事件时间的进度。`StatusWatermarkValve` 用活跃且已对齐的输入通道中的最小水位线推进下游时间。空闲通道不参与计算。通道恢复活跃后，要等自己的水位线追上已输出的水位线，才重新参与取最小值。

`WindowOperator` 支持滚动和滑动事件时间窗口。窗口区间左闭右开，水位线到达 `end - 1` 时触发计算。若设置了允许迟到时间，窗口在清理前仍可接收迟到的记录并更新结果。

回到求和示例，两个数据源分别在时间戳 1 和 3 发出键为 `1`、值为 3 和 7 的记录。它们属于同一个窗口 `[0, 10)`。当两条活跃输入的水位线都达到 9 时，窗口输出求和结果 `3 + 7 = 10`，时间戳为 9。时间戳为 10 的记录属于下一个窗口。

## RPC 与网络

### 控制消息

`LocalRpcService` 按地址和接口类型查找进程内的网关，通过端点的主线程执行器处理调用。`TcpRpcService` 为每个网关建立一条可复用的 TCP 连接，以请求 ID 匹配响应。每帧以大端 `u32` 表示帧体长度，帧体上限为 8 MiB。每个网关最多有 64 个在途请求（`MAX_IN_FLIGHT`）。

对启用了令牌校验的端点，TCP 服务在握手和每次调用入队前检查 fencing token。端点更换令牌后，旧网关即使仍保持连接，也无法继续使用过期令牌发起调用。

### 记录、缓冲区与结果分区

任务交换数据时，记录需要先编码成字节。`IntSerializer` 和 `LongSerializer` 按大端序写入整数。`BytesSerializer` 先写大端 `i32` 长度，再写字节数组。`StringSerializer` 用变长整数写入 UTF-16 码元数加一，再逐个写入变长编码的码元。可空编码中，长度 0 表示空值，1 表示空字符串。

`DefaultNetworkBufferPool` 管理固定大小的内存段。`LocalBufferPool` 在预留容量和上限之间使用这些段。`Buffer` 的克隆和切片通过引用计数共享同一个 `MemorySegment`。只有最后一个引用释放时，`BufferRecycler` 才会回收完整的内存段。

生产者把记录写入 `PipelinedResultPartition` 的目标子分区。消费者通过输入通道读取相应子分区，`SingleInputGate` 汇集多个通道的数据和事件。`LocalShuffleEnvironment` 在进程内连接生产者和消费者，也允许输入门先于生产者建立。上文的本地调度示例直接使用进程内队列，无需启动 Shuffle 服务。

### Blocking 与 Hybrid Shuffle

当批作业需要重复读取中间结果时，选择分区类型取决于下游何时可以开始消费。

| 类型 | 消费时机 | 结果如何保留 |
| --- | --- | --- |
| [Blocking Shuffle](../../crates/flink-network/src/partition/bounded_blocking_subpartition.rs) | `BoundedBlockingResultPartition` 完成 `finish()` 后，每个读视图都能从头独立消费。 | 每个 `BoundedBlockingSubpartition` 把数据和索引写入本地的 `.data` 与 `.index` 文件。文件保留期间，可用 `open_existing` 重新打开。 |
| [Hybrid Shuffle](../../crates/flink-network/src/partition/hybrid/mod.rs) | `HsResultPartition` 在写入期间就能发布缓冲区。快消费者可以读内存，慢消费者可以从磁盘补读。 | `Full` 逐块落盘，`Selective` 在内存不足时溢写。只要有过溢写，`finish()` 就会将所有子分区剩余的数据写完并封存。 |

如果 `Selective` 的结果全部留在内存中，又需要在分区对象销毁后重读，应在结束写入时直接调用 `finish_persistent()`。[批处理 Shuffle](../ops/batch/batch_shuffle.md) 介绍了创建分区、重开文件与释放资源的方法。这两种分区由调用方通过 Rust API 创建，本地和 TCP Shuffle 环境的自动部署路径仍只接受流水线分区。

### 基于 Credit 的反压

`TcpShuffleEnvironment` 为每个请求的子分区建立独立的 TCP 连接和 Credit 窗口。一个 Credit 代表接收端可以再接收一个数据缓冲区。

1. 接收端为输入通道预留内存段，`RemoteInputChannel` 在分区请求中携带初始 Credit。
2. 生产者每发送一个数据缓冲区就扣除一个 Credit。Credit 用完后，待发送的数据留在生产者一侧。控制事件不消耗数据 Credit。
3. 接收端释放数据缓冲区的最后一个引用后，回收器归还内存段，并通过 `AddCredit` 补回一个 Credit。

因此，即使消费者只保留了一个很小的切片，相应的 Credit 也要等切片释放后才能归还。消费速度持续低于生产速度时，上游可用缓冲区逐渐耗尽，反压随之向上游传递。

### 网络缓冲区压缩

`TcpShuffleEnvironment::bind` 默认发送未压缩的缓冲区。使用 `bind_with_compression` 传入 [`CompressionConfig`](../../crates/flink-network/src/compression/mod.rs) 可选择 LZ4 或 Zstd。发送端只压缩数据缓冲区。计入编码标识、长度和校验和后，只有体积变小且节省比例达到 `min_compression_ratio`，才发送压缩块。检查点屏障等事件直接透传。

接收端按块识别编码，校验 CRC32 和长度，并限制解压后的大小。队列、在途快照和 Credit 仍按未压缩的内存段工作。Blocking 和 Hybrid 分区也可以分别配置落盘压缩。计算方法与配置示例见[缓冲区压缩](../ops/batch/batch_shuffle.md#缓冲区压缩)。

## 状态后端

键控状态按键和命名空间隔离，算子状态则属于算子的并行实例。例如，窗口按键和窗口区间分别保存计算结果。`DefaultOperatorStateBackend` 提供列表状态、联合列表状态和广播状态。下表比较四种[键控状态后端](../ops/state/state_backends.md)。

| 后端 | 状态访问与快照 |
| --- | --- |
| `HashMapStateBackend` | 在内存中维护键控状态。同步准备快照后，发生修改的键组按需复制，异步阶段写出全量快照。 |
| `SpillableStateBackend` | 热条目驻留内存，冷条目溢写到本地段文件。检查点和保存点都合并冷热条目，生成可独立恢复的全量快照。 |
| `RocksDBStateBackend` | 用不可变的 SST 文件和清单文件 `MANIFEST` 保存本地状态。默认生成全量快照，也支持复用已确认 SST 的增量检查点。 |
| `ForStStateBackend` | 通过 `LocalForStDatabase` 提供本地异步键控状态，支持请求批处理、全量和增量检查点。远端路径通过传入的 `FileSystem` 访问。 |

M9 的 `RocksDBConfigurableOptions` 和 `ForStConfigurableOptions` 支持[配置写缓冲、合并和增量检查点](../deployment/config.md#rocksdb-与-forst-的配置解析器)。两个后端的点查仍访问内存中的工作状态。RocksDB 使用自有 SST 格式，`rocksdb-native` 是空的占位特性。ForSt 可通过注入的文件系统恢复远端快照，尚未实现从远端主存储按需读取数据段。详见 [RocksDB 与 ForSt 的演进决策](../adr/M9-ROCKSDB-FORST-EVOLUTION.md)。

### 可溢写堆

当窗口中只有少量键被频繁访问时，可以使用 [`flink-statebackend-heap-spillable`](../../crates/flink-statebackend-heap-spillable/src/lib.rs)。`SpillableKeyedStateBackend` 在超过触发水位时按 LRU 选择冷条目，写入实例私有的本地目录。再次访问这些条目时，后端按需读回。内存预算只计算序列化后的热条目，索引、临时缓冲区和未完成快照持有的引用还会占用额外内存。

准备快照时，后端固定热条目的字节和冷条目的文件引用。异步阶段按键组合并写出 `FKGS` 全量快照。快照完成后，即使原溢写目录已删除，也能用可溢写堆或 `HashMapStateBackend` 恢复。具体参数见[可溢写堆配置](../ops/state/state_backends.md#可溢写堆配置)。

### 异步状态访问

`flink_core::state::v1` 和 `flink_core::state::v2` 分别定义两套状态描述符。ForSt 的 V2 状态视图可提交异步请求，并通过 `StateFuture` 取得结果。`ForStStateRequestClassifier` 将读取、写入和迭代请求分类，保留批次内的提交顺序。

异步执行控制器（`AsyncExecutionController`，简称 AEC）位于 `flink-streaming-runtime`。它使用 `flink-state` 的两个组件协调记录处理。

- `KeyAccountingUnit` 确保同一时刻只有一个记录上下文持有某个键。同键的下一条记录需要等待，其他键的请求仍可进入批次。
- `EpochManager` 跟踪每个处理阶段（epoch）内尚未完成的记录。即使较晚的记录先完成，已关闭的 epoch 也按顺序结束。

绑定邮箱后，`AsyncStateDriver` 在后台执行批次，将回调交回任务线程，最后一个回调完成后释放记录上下文。这样，任务可以在推进水位线或开始检查点之前等待先前的异步操作完成。

### 离线改写保存点与在线点查

例如，要查看一个账户当前已发布的余额，可按键发起查询。要批量修正余额并从修正后的状态继续计算，则需要一份保存点。两条路径读取的数据和返回的结果不同。

| 访问方式 | 数据来源 | 返回结果 |
| --- | --- | --- |
| [State Processor API](../libs/state_processor_api.md) | 本地 Rust-Flink 保存点中的算子与子任务快照 | 遍历状态得到的记录，或可独立恢复的新保存点 |
| [Queryable State](../ops/state/queryable_state.md) | 任务显式注册并持续更新的 `KvStateRegistry` | 一次点查得到的只读值或指定键和命名空间下的映射快照 |

**离线读写**　`flink-state-processing-api` 的 `SavepointReader` 先加载元数据。调用方用 `OperatorIdentifier` 按 UID 或其哈希定位算子，再按需读取列表、联合列表、广播或键控状态。读取键控状态时，`KeyedStateInputFormat` 可以遍历全量快照，也可以调用对应后端重放保存点引用的 RocksDB 或 ForSt 增量文件。

`SavepointWriter` 可以从有界输入初始化状态，也可以通过 `from_existing_savepoint` 载入已有保存点。调用 [`rewrite_keyed_state`](../../crates/flink-state-processing-api/src/api/savepoint_writer.rs) 时，回调逐键编辑状态，选择保留、删除或迁移该键。写入器将改写后的托管键控状态编码为独立的 `FKGS` 全量快照。`write` 先复制引用的文件，再在目标目录发布 `_metadata`，原保存点保持不变。详见[从改写后的保存点恢复](../libs/state_processor_api.md#从改写后的保存点恢复)。

**在线点查**　`flink-queryable-state` 通过两段 Tokio TCP 连接完成查询。`QueryableStateClient` 把作业 ID、查询名称、键的哈希值以及序列化的键与命名空间发给 `KvStateClientProxyImpl`。代理将作业 ID、查询名称和键字节传给应用提供的 `KvStateLocationOracle`，取得服务地址和状态 ID，再向 `KvStateServerImpl` 转发查询。服务端从 `KvStateRegistry` 读取对应的值或整张映射，按原请求 ID 返回结果。客户端能解码[五种只读视图](../ops/state/queryable_state.md#客户端只读视图)，服务端注册表支持发布的类型为 `ValueState` 和 `MapState`。

单个客户端连接同时只有一个在途请求。多个客户端可并发点查，代理为每次转发单独连接服务端。任务须显式发布状态，启动 TaskManager 不会自动暴露后端中的键。多次点查也不保证读取同一个检查点时刻的数据。

## 检查点与故障恢复

[检查点](../ops/state/checkpoints.md)将输入流的读取位置与相应的计算状态关联起来。在 Rust-Flink 的多进程恢复测试中，数据源保存各自的读取位置，求和任务保存每个键的累计值。发生故障后，两者从同一个已完成的检查点恢复，数据源从保存的位置继续读取，求和任务便能接着原有的累计值计算。

### 检查点协调与屏障

`DefaultCheckpointCoordinator` 按执行计划向指定任务触发检查点。普通检查点默认对齐，也可以通过 `CheckpointCoordinatorConfig.alignment` 选择 `CheckpointAlignment::Unaligned`，或用 `AlignedWithTimeout` 在对齐超时后切换到非对齐模式。保存点始终对齐。

`PendingCheckpoint` 按 `ExecutionAttemptID` 收集确认，同一尝试重复确认不会增加已确认的任务数。所有触发调用成功且所需确认全部到齐后，协调器将检查点交给存储，再通知指定任务。整个检查点超时或任务拒绝会中止本次检查点。

M7-Step1 在[检查点协调器](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs)中补齐了 Source V2 和 Sink V2 的回调契约。触发任务快照前，协调器先通过 `OperatorCoordinator` 保存数据源的协调状态。Sink V2 在任务确认前登记待提交事务。检查点持久化后，`notify_checkpoint_complete` 通知数据源，并由 `Committer` 提交事务。检查点中止时，`abort_pending` 只回滚尚未提交的事务。

流任务通过 `SingleCheckpointBarrierHandler` 跟踪各输入通道的屏障，处理方式取决于屏障类型。

- **对齐屏障**到达某个通道时，暂停该通道的后续数据。其余未关闭通道的屏障到齐后，触发快照并恢复消费。
- **非对齐屏障**首次到达时，处理器发出开始记录通道状态和触发快照的动作。最后一个屏障到达后，处理器发出停止记录的动作。处理器也能响应对齐超时，切换到非对齐处理。

### 非对齐检查点与通道状态

反压时，优先屏障可以越过排队的数据。为了让恢复后的计算包含这些记录，M9 将[通道状态](../../crates/flink-streaming-runtime/src/channel/mod.rs)接入了有多条物理输入通道的 `OneInputStreamTask`。

1. **确定快照范围**　首个非对齐屏障触发算子快照。每个输入通道的 `ChannelStatePersister` 记录被屏障越过的数据，并在该通道的屏障到达后停止记录。任务同时捕获流水线输出子分区中尚未消费的缓冲区。
2. **持久化在途数据**　`ChannelStateWriterImpl` 复制缓冲区内容，通过后台线程分别写入输入流和输出流。任务把两侧的状态句柄与算子快照一并提交。这样，等待存储写入时无需一直占用原网络缓冲区。
3. **恢复后再接收新数据**　[`ChannelStateReader`](../../crates/flink-streaming-runtime/src/channel/channel_state_reader.rs) 校验 CRC32 和通道索引。任务先恢复输出队列，再按原有顺序回放输入，最后才处理新记录。

例如，在[反压恢复测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)中，首个屏障到达时算子已处理到 512，输入队列中还有 513 至 1,024。进程被 `SIGKILL` 终止后，新任务恢复到 512，回放至 1,024 后才处理新输入 1,025。含在途通道状态的算子恢复时须保持原并行度。常驻集群的计数作业没有输入分区，仍使用默认对齐模式。详见[检查点与容错](../ops/state/checkpoints.md#非对齐检查点与通道状态)。

### Source V2 快照与 Sink V2 两阶段提交

M7-Step2 通过 `DefaultCheckpointCoordinator` 将三个流算子接入 `CheckpointCoordinator` 的检查点流程。应用在触发或恢复检查点前，通过 [`register_source_operator`](../../crates/flink-runtime-control/src/checkpoint/source_coordinator.rs) 注册数据源，通过 [`register_sink_operators`](../../crates/flink-runtime-control/src/checkpoint/sink_coordinator.rs) 同时注册写入和提交算子。

1. **保存读取位置**　[`SourceOperator`](../../crates/flink-streaming-runtime/src/operators/source_operator.rs) 同时保存枚举器状态和读取器持有的分片及其位点。对 Kafka 而言，分片位点指向下一条待读记录。
2. **预提交**　[`SinkWriterOperator`](../../crates/flink-streaming-runtime/src/operators/sink_writer_operator.rs) 调用 `flush` 和 `prepare_commit`，把本批待提交项交给 [`CommitterOperator`](../../crates/flink-streaming-runtime/src/operators/committer_operator.rs)。协调器收齐任务确认后，将写入算子和提交算子的状态一并写入检查点。
3. **提交或中止**　检查点持久化后，`notify_checkpoint_complete` 触发第二阶段，提交算子按检查点顺序提交。检查点中止时，提交算子移除对应批次。应用可通过 `with_rollback` 注册回滚外部事务的回调。
4. **恢复**　协调器从已完成的检查点恢复分片位点和待提交项。若外部事务已提交但完成状态尚未写入下一次快照，连接器需能识别重复提交。Kafka 的 `KafkaCommitter` 在这种情况下将请求状态标记为 `CommitStatus::AlreadyCommitted`。

### 快照与检查点存储

状态后端通过 `SnapshotStrategy` 分两步生成快照。首先，`sync_prepare_resources` 同步固定本次检查点所见的状态。随后，`async_snapshot` 接管这些资源并异步写出快照，返回指向状态数据的句柄。这样，准备完成后的更新不会混入已经固定的快照。

`FsCompletedCheckpointStore` 管理一个作业已完成的检查点。它在 `chk-<id>/_metadata` 中保存元数据，用 `_index` 记录保留的检查点 ID。重新打开本地存储时，它核对索引和目录中的元数据，跳过损坏或不匹配的条目，并按保留数量留下 ID 最大的有效检查点。

协调器通过 `CompletedCheckpointStore` 接口访问存储。[`checkpoint` 模块](../../crates/flink-runtime-control/src/checkpoint/completed_checkpoint_store.rs)为 `FsCompletedCheckpointStore` 实现了该接口。常驻 JobManager 通过 `DistributedJobMaster::start_with_store_factory` 为每个作业单独创建存储。配置 `checkpoint.dir` 时，[常驻集群入口](../../crates/flink-cluster/src/standalone.rs)使用本地文件系统，文件存放在 `<checkpoint.dir>/<job_id>` 下。未配置时，使用内存中的 `StandaloneCompletedCheckpointStore`。两种存储都最多保留 2 个已完成的检查点。

通过 Rust API 读写远端检查点或保存点时，应用将注册表传给 [`FsCheckpointStorage`](../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs)。状态输出流在成功关闭时原子发布状态文件，`finalize_checkpoint` 随后发布 `_metadata`。恢复时，`restore_checkpoint` 从目录或 `_metadata` 的 URI 读取元数据，再按各状态句柄中的 URI 加载文件。示例见[与检查点存储集成](../deployment/filesystems/overview.md#与检查点存储集成)。

### 确定重启范围与恢复状态

`RestartPipelinedRegionFailoverStrategy` 从执行图中找到失败子任务所属的流水线区域，再沿输出分区查找受影响的下游区域。如果上游的阻塞分区仍可重新消费，就可以复用它。分区不可用时，策略还会检查生产该分区的上游区域。最终，策略返回需要重启的任务集合。当前本地调度器在任务失败时会结束作业并返回错误，不会自动重启这些任务。

在分布式计数作业中，每个子任务独占一个流水线区域。执行器心跳超时后，资源管理器通知 JobMaster。JobMaster 中止进行中的检查点，在有足够空闲槽位时重新部署受影响的子任务。若有已完成的检查点，子任务从最近一次保存的计数位置和累计值继续运行，其他区域可以继续执行。

恢复托管键控状态时，`TaskStateSnapshot` 先按 `OperatorID` 找到算子的状态，再按目标 `KeyGroupRange` 取交集。全量句柄可以裁剪键组索引。增量文件可能同时包含多个键组，只要范围相交就保留完整句柄，恢复时再过滤不属于当前子任务的键。

## 集成测试

### M13 多层测试

[`flink-test-utils`](../internals/crates-reference.md#flink-test-utils) 负责隔离测试资源。以 TaskManager 失联为例，`MiniClusterFixture` 准备端口和检查点目录，[`FailoverClusterHarness`](../../crates/flink-tests/src/cluster_failover.rs) 启动控制面与执行器。[故障转移测试](../../crates/flink-tests/tests/cluster_failover.rs)关闭一个执行器的 RPC 端点，等待心跳超时，再核对替换的执行尝试与已提交状态。

| 测试层次 | 测试入口 | 验证内容 |
| --- | --- | --- |
| 文件系统专项 | [`flink-fs-tests`](../internals/crates-reference.md#flink-fs-tests) | 对本地、内存、WebHDFS、S3 和 OSS 运行一致性、重命名、并发写入与错误恢复检查。回环服务还模拟传输中断、复制失败和 TLS 重定向。 |
| YARN 专项 | [`flink-yarn-tests`](../internals/crates-reference.md#flink-yarn-tests) | 原生客户端连接回环协议对端，验证 AMRM 与 NM 的 Hadoop IPC v9、SASL 保护级别、凭据传递和 RM REST 双向 TLS。 |
| 核心集成 | [`flink-tests`](../internals/crates-reference.md#flink-tests) | 在 HashMap、RocksDB 与测试用 ForSt 后端之间迁移保存点，核对调整并行度后的键组和状态。另覆盖集群故障转移、网络反压、RPC、水位线与 SQL 算子恢复。 |
| 端到端 | [`flink-end-to-end-tests`](../internals/crates-reference.md#flink-end-to-end-tests) | 从 REST v1 提交多个作业并跨作业 ID 恢复保存点，用 SQL 客户端与 JDBC 风格驱动跨会话读写文件，验证连接器提交、发行脚本和工程生成。 |

### 跨里程碑集成测试

`flink-it` 中的 `ProcessClusterHarness` 在隔离目录中启动、终止和回收子进程，并分别收集标准输出与错误输出。`ChaosHarness` 可向 RPC 服务和 Shuffle 环境安装故障注入器。下表列出跨 crate 测试及其覆盖范围。

| 测试文件 | 覆盖范围 |
| --- | --- |
| [`workspace_contract.rs`](../../crates/flink-it/tests/workspace_contract.rs) | 配置、状态投影、执行尝试确认与键组交集。 |
| [`m1_golden.rs`](../../crates/flink-it/tests/m1_golden.rs) | WordCount 流式更新与批式总数、水位线、窗口、定时器和调整并行度后的恢复。 |
| [`async_state.rs`](../../crates/flink-it/tests/async_state.rs) | 异步批次中的命名空间、同键互斥与 epoch 顺序。 |
| [`chaos.rs`](../../crates/flink-it/tests/chaos.rs) | RPC 丢弃、网络重复与过期令牌校验。 |
| [`m2_process_smoke.rs`](../../crates/flink-it/tests/m2_process_smoke.rs) | 两个引导程序读取 TOML 后退出，以及 Unix 子进程回收。 |
| [`m2_rpc_and_checkpoint_store.rs`](../../crates/flink-it/tests/m2_rpc_and_checkpoint_store.rs) | TCP 调用复用、令牌更换、检查点淘汰和重启恢复。 |
| [`m2_tcp_credit_and_rocksdb.rs`](../../crates/flink-it/tests/m2_tcp_credit_and_rocksdb.rs) | Credit 耗尽与归还、SST 复用、乱序确认和检查点被拒后的恢复。 |
| [`m2_distributed_failover.rs`](../../crates/flink-it/tests/m2_distributed_failover.rs) | 在 Unix 上用测试程序的三个进程模拟一个 JobManager 和两个 TaskManager，检查强制终止一个工作进程后的恢复与重放。 |
| [`m5_deploy_and_cancel_e2e.rs`](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs) | 会话和应用入口的探针、RPC 与 REST 取消后的槽位复用、Kubernetes Pod 恢复与 HA 清理、YARN 文件暂存与容器扩缩及失败上限。 |
| [`m5_connectors_and_cep_e2e.rs`](../../crates/flink-it/tests/m5_connectors_and_cep_e2e.rs) | 文件源、CEP 与两阶段提交的联合恢复，以及 Socket 输入的乱序处理和超时侧输出。 |
| [`m6_sql_and_datastream_e2e.rs`](../../crates/flink-it/tests/m6_sql_and_datastream_e2e.rs) | **M6-Step2 正式签收，4/4 通过**。验证 SQL 分组回撤与物化、滚动窗口的检查点恢复、DataStream 双输入水位线对齐与两类按键定时器，以及跨批次的 Prometheus 指标输出。 |
| [`m7_remote_fs_and_formats_e2e.rs`](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs) | **M7-Step1 正式签收，8/8 通过**。使用[本地模拟服务](../../crates/flink-it/tests/m7/remote_fs_mock_server.rs)验证远端文件读写、先发布状态再发布元数据、按 URI 恢复检查点，以及四种新增格式的行数据与列投影。 |
| [`m7_connectors_and_sql_2pc_e2e.rs`](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | **M7 全阶段正式签收**。验证 DataGen 到 `filesystem` 的 Parquet、ORC、Avro、Protobuf 和 JSON 五种格式 SQL 写入与回读、Kafka JSON 读写、HBase 列族映射与 JDBC 批量 Upsert，以及 Kafka 2PC 中止、磁盘恢复和多进程故障恢复。 |
| [`m8_yarn_and_k8s_protocol_e2e.rs`](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs) | **M8 全阶段正式签收，8/8 通过**。验证 YARN 会话与应用生命周期、Kubernetes 资源版本冲突、Watch 恢复和 Lease 选主、四种部署命令，以及同一作业图从文件加载和通过 REST 提交后的计算结果。 |
| [`m9_blob_heartbeat_and_compression_e2e.rs`](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs) | **M9 全阶段正式签收**。使用 WebHDFS 模拟服务验证重启读回与按作业清理，通过 TCP 验证 LZ4 / Zstd 压缩和损坏帧检测，在 Unix 上用 `SIGSTOP` 验证心跳超时摘除与计数作业恢复。 |
| [`m9_shuffle_unaligned_and_spillable_e2e.rs`](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) | **M9 全阶段正式签收**。验证 Blocking 并发重读、Hybrid 快慢消费者与重开、非对齐检查点的进程崩溃恢复，以及可溢写堆与 HashMap 从同一份快照恢复。 |
| [`m10_sql_joins_and_distributed_e2e.rs`](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) | **M10 全阶段正式签收，6/6 通过**。验证四类 Join、HiveCatalog 元数据恢复、SQL 客户端与 JDBC 风格驱动、DataStream 与 CEP 多进程恢复、`flink run` 提交与保存点恢复，以及 Web UI 和监控接口。 |
| [`m11_metrics_python_and_yarn_native_e2e.rs`](../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs) | 验证多报告器和直方图、Python Worker 进程池与 Arrow IPC、WebHDFS HTTPS 和 YARN 原生协议。 |
| [`m12_state_queryable_external_and_dist_e2e.rs`](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) | **M12 正式签收，5/5 通过**。验证保存点离线改写后用 HashMap 和内嵌 RocksDB 恢复、8 个客户端经 TCP 并发点查、两个任务槽的 GPU 配额与句柄隔离、发行包解压后的会话集群启停，以及 `DataStreamV2` 和 `TableSql` 两类工程生成。 |

其中，`kafka_v2_checkpoint_abort_and_disk_restore_deliver_exactly_once` 使用上述三个流算子和两个内存 broker，验证检查点中止后能从磁盘恢复并重放未提交的记录。

在 Unix 用例 `kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` 中，父进程运行协调器和本地 [`KafkaMockServer`](../../crates/flink-it/tests/m7/connectors_mock_server.rs)，并重新执行同一测试二进制文件，以子进程模拟 TaskManager。第二批事务预提交后，父进程在确认检查点前用 `SIGKILL` 终止子进程。新子进程从检查点 1 恢复并重读位点 3、4、5，最终六条记录各提交一次。详见[多进程故障恢复](../connectors/datastream/kafka.md#多进程故障恢复)。

## 当前实现边界

| 范围 | 状态 | 说明 |
| --- | --- | --- |
| `rh-common-telemetry` 与 `flink-metrics` 的指标注册表 | 已实现 | [`MetricsRegistry`](../../crates/flink-metrics/src/snapshot.rs) 实现 `MetricRegistry`，支持带标签的指标和快照。可选用 [HDR、TDigest 与滑动窗口直方图](../ops/metrics.md#生产级直方图m11)。`PrometheusReporter` 生成文本，HTTP 抓取需另行启动 `PrometheusHttpExporter`。 |
| `flink-runtime-control` 的作业与资源管理网关 | 仅 Trait 占位 | `JobMasterGateway`、`ResourceManagerGateway`、`DispatcherGateway` 定义了通信接口。 |
| `flink-runtime-control` 的执行器网关 | 已实现 | [`distributed.rs`](../../crates/flink-runtime-control/src/distributed.rs) 中的私有类型 `TcpTaskExecutorGateway` 实现了 `TaskExecutorGateway`，通过 `TcpRpcGateway` 远程部署、取消计数任务并传递检查点请求和通知。另有三个测试实现 `RecordingGateway`、`RocksTask` 和 `Peer`。 |
| `flink-runtime-control` 的高可用服务 | 仅 Trait 占位 | `LeaderElection`、`LeaderElectionService`、`LeaderRetrievalService` 尚无实现类型。 |
| `flink-it` 的 `IntegrationHarness` | 仅 Trait 占位 | 接口定义了集群启停、作业提交和状态查询。`ProcessClusterHarness` 和 `ChaosHarness` 是独立的测试工具。 |
| `flink-runtime-control::distributed` | 已实现（M2 已签收） | `DistributedClusterClient::submit_job` 的 RPC 参数仍为 `DistributedJobSpec`。提交 JSON 作业图时，[M8 集群入口](#m8-集群部署与作业提交)负责解析作业图并汇总分区结果。 |
| [分布式作业图编译](#m10-分布式作业图编译)与多进程恢复 | M10 已签收 | 两个测试子进程按键分区，故障后从同一检查点恢复 DataStream 累计值和 CEP 匹配进度。测试程序负责重启、重放与输出提交，未通过独立的 `flink-taskmanager` 进程传输 Shuffle 数据。 |
| [流式 Join](#m10-流式-join-的规划与执行)与 [SQL 客户端](#m10-sql-客户端与目录) | M10 已签收 | 四类 Join 可生成物理计划并通过 Rust 算子处理记录。SQL Gateway REST v2 客户端的执行范围受有界引擎限制。 |
| [作业提交](#使用-flink-run-提交作业)与 [Web UI](#嵌入式-web-ui) | M10 已签收 | 会话入口和原生图提交表单使用不同的请求格式。Web UI 的默认样本不能用于判断实际的性能瓶颈。 |
| [保存点离线改写](#离线改写保存点与在线点查) | M12 已签收 | 只读写本地 Rust-Flink 保存点。改写托管键控状态时需要原键序列化器，输出为独立的全量快照。 |
| [在线状态点查](#离线改写保存点与在线点查) | M12 已签收 | TCP 点查返回指定键和命名空间下的值或整张映射。服务端本地接口还可按映射键读取单个条目。 |
| [外部资源与任务槽](#外部资源与任务槽) | M12 已签收 | 注册表校验设备配额及分配身份。端到端测试使用模拟 GPU 标识，未验证物理设备隔离。 |
| [发行版](#发行版与作业脚手架) | M12 已签收 | Unix 验收用例通过 `FLINK_BIN_DIR` 提供预编译程序。停机后检查进程退出、PID 文件清理和端口释放。 |
| [作业脚手架](#发行版与作业脚手架) | M12 已签收 | 两类模板均验证了生成的 4 个文件与预览一致。验收用例未编译或执行生成的工程。 |
| [扩展连接器](#m13-扩展连接器) | M13 已签收 | Elasticsearch 测试使用内存存储与 HTTP 模拟服务。MongoDB、Pulsar 和 CDC 的回环测试使用自定义协议，测试结果不代表已与生产服务互通。 |
| [官方示例与演练](#m13-官方示例与演练) | M13 已签收 | 输入有界，程序在本地运行。SQL 指标演练只绑定示例查询所需的算子与表达式。 |
| [专项与端到端测试](#m13-多层测试) | M13 已签收 | 远端文件系统和 YARN 专项测试在本地运行。端到端套件中，REST 会话集群使用本地执行器，发行脚本使用探针进程检查参数与生命周期。 |

各模块的公开接口见 [51 个 crate 的模块与接口参考](../internals/crates-reference.md)。另请参阅 [Apache Flink 2.0.0 兼容性与进度矩阵](../compatibility/flink-2.0-compatibility.md)、[里程碑发布说明与变更记录](../release-notes/changelog.md)和[文档首页](../README.md)。
