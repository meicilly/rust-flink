# 里程碑发布说明与变更记录

本页按从新到旧的顺序记录 Rust-Flink 各里程碑的实现范围和签收状态。各模块的职责见[工作区速览](../../README.md#工作区速览)，公开接口与依赖见[模块与接口参考](../internals/crates-reference.md)。

## M13（2026-12-28 正式签收）

**M13 全仓正式签收**。[工作区](../README.md#工作区矩阵51-个-crate)从 M12 的 42 个 crate 扩展至 **51 个 crate**，`crates/` 下有 **926 个 `.rs` 文件、225,256 LOC**。[全工作区门禁](../compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)覆盖 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。

### M13 签收门禁

| 检查 | 结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 工作区二进制全部构建通过 |
| `cargo test --workspace -- --test-threads=4` | 203 个测试套件，1,728 项通过，0 失败，0 忽略 |
| [`flink-architecture-tests`](../../crates/flink-architecture-tests/tests/architecture_gate.rs) | 51 个 crate 的七层依赖与 `snake_case` 命名门禁 **0 违规** |
| [`flink-docs --verify-repo`](../deployment/cli.md#flink-docs-文档生成与零漂移校验) | 配置、表连接器与格式参考页及相关源码配置键校验 **0 drift** |

### M13 新增的 9 个 crate

新增成员共覆盖 [40 个测试套件、209 项测试](../compatibility/flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖)。各模块的适用范围见[兼容性矩阵](../compatibility/flink-2.0-compatibility.md#m13-新增-crate)。

- **测试工具与架构检查**　`flink-test-utils` 提供可控时钟、端口和临时目录管理、故障注入及本地集群测试工具。`flink-architecture-tests` 检查依赖方向、环路、基础测试模块隔离和源码命名。
- **文档生成**　`flink-docs` 提供独立的[命令行工具](../deployment/cli.md#flink-docs-文档生成与零漂移校验)，生成 Markdown 和 JSON 配置表、连接器与格式索引。`--check` 比对生成文件和仓库参考页，`--verify-repo` 只读核对仓库参考页及相关源码。
- **示例与演练**　`flink-examples` 提供[六个本地流处理示例](../internals/crates-reference.md#flink-examples)。`flink-walkthroughs` 提供[欺诈检测、小时支出报表和流式 SQL 指标](../../crates/flink-walkthroughs/README.md)三套演练。
- **文件系统与 YARN**　`flink-fs-tests` 验证本地与内存文件系统，以及 WebHDFS、S3 和 OSS 模拟服务的读写、故障恢复和 TLS。`flink-yarn-tests` 通过本机回环服务验证 AMRM/NM IPC、委派令牌、SASL 与双向 TLS。
- **集成与端到端测试**　`flink-tests` 覆盖跨后端恢复、集群故障转移、事件时间、网络与 RPC，以及 DataStream、Table 和 SQL 结果核对。`flink-end-to-end-tests` 覆盖多作业与保存点、SQL 客户端与 JDBC、连接器与格式、发行包及工程脚手架。

### M13 扩展连接器

`flink-connectors` 通过[动态表工厂](../connectors/table/overview.md#注册内置工厂)新增四类连接器，合计 [59 项测试](../compatibility/flink-2.0-feature-test-report.md#m13-扩展连接器测试覆盖)。这些连接器与上述 9 个新 crate 合计新增 268 项测试。

| 连接器 | `connector` 标识符 | 签收范围 |
| --- | --- | --- |
| [Elasticsearch](../connectors/table/overview.md#elasticsearch) | `elasticsearch-7` / `elasticsearch-8` | 有界分片搜索、Scroll 恢复、Bulk 批量写入、失败重试和检查点刷写。 |
| [MongoDB](../connectors/table/overview.md#mongodb) | `mongodb` | 分区扫描、过滤与投影、游标恢复、批写及模拟事务提交与中止。 |
| [Pulsar](../connectors/table/overview.md#pulsar) | `pulsar` | 分区发现、订阅与游标恢复、消息路由、事务提交与回滚。 |
| [MySQL/PostgreSQL CDC](../connectors/table/overview.md#mysql-与-postgresql-cdc) | `mysql-cdc` / `postgres-cdc` | 仅提供表源，支持分块快照和增量变更，分别按 binlog 位置和 WAL LSN 恢复。 |

四类扩展在内存存储和本地模拟服务上通过验收，尚未验证生产服务互通。交付语义与运行限制见[扩展连接器兼容性矩阵](../compatibility/flink-2.0-compatibility.md#m13-扩展连接器)。

## M12（2026-12-28 03:36 PST 正式签收）

**M12 全里程碑正式签收**。[全工作区门禁](../compatibility/flink-2.0-feature-test-report.md#m12-全工作区门禁汇总)覆盖 **42 个 crate、163 个测试套件**，**1,460/1,460 passed**（0 failed, 0 ignored）。签收时 `crates/` 下的 Rust 源码共 **193,518 LOC**。

[M12 工作区](../README.md#工作区矩阵42-个-crate)包含 [M11](#m11-全阶段正式签收) 的 37 个 crate 和 Step1、Step2 新增的 5 个 crate。下列[单 crate 复核](../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)与 [Step3 端到端验收](../compatibility/flink-2.0-feature-test-report.md#step3-端到端验收)均已计入总数。M13 预锁的 9 个骨架 crate 不计入本次签收。

### M12-Step1 离线状态处理与可查询状态

- **`flink-state-processing-api`（24/24 通过）**　用 [State Processor API](../libs/state_processor_api.md) 从有界输入初始化状态，或按算子 UID 离线改写本地 Savepoint。改写结果写入独立保存点，可保留其他算子及未修改的键。测试覆盖 HashMap、Spillable、内嵌 RocksDB 和 ForSt。
- **`flink-queryable-state`（44/44 通过）**　[Queryable State](../ops/state/queryable_state.md) 的 `QueryableStateClient` 经 `KvStateClientProxyImpl` 访问 `KvStateServerImpl`，两段真实 Tokio TCP 连接共享线协议。多个客户端可并发点查已注册的 `ValueState` 和 `MapState`。

### M12-Step2 外部资源、发行版打包与工程脚手架

- **`flink-external-resources`（20/20 通过）**　[外部资源驱动](../deployment/advanced/external_resources.md)发现 GPU 并去重设备标识。TaskManager 的资源注册表按 Slot 校验配额，向算子提供本次分配的设备句柄。释放后，旧提供者无法再查询设备。
- **`flink-dist`（23/23 通过）**　[发行版打包](../try-flink/local_installation.md#发行版打包与本地启停flink-dist)生成目录、配置和文件清单。`bin/` 下 7 个脚本均通过 `bash -n`，`.tar.gz` 打包、解压和逐文件 CRC-32 校验通过。默认发行包需另行提供原生程序。
- **`flink-quickstart`（18/18 通过）**　[工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)支持预览和生成 `DataStreamV2`、`TableSql` 两类独立 Rust 工程，可按版本或本地工作区路径引用依赖。

### M12-Step3 端到端验收与全站官方文档封版

- **M12 全量 E2E 5/5 通过**　`flink-it` 的 [`m12_state_queryable_external_and_dist_e2e.rs`](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) 验证了状态处理、资源分配和发行工具。
  - **状态与资源**　验证 Savepoint 离线改写与跨后端恢复、Queryable State TCP 并发点查，以及 External Resources 的 GPU 发现、配额校验与 Slot 句柄暴露。
  - **发行包启停冒烟测试**　在 Unix 上解压并校验 `flink-dist` 的 `.tar.gz` 包，用脚本启停 Session 集群。启动后确认 TaskManager 已注册且有可用 Slot，停机后检查进程退出、PID 文件清理及端口释放。
  - **工程脚手架**　用 `flink-quickstart` 分别生成 `DataStreamV2` 和 `TableSql` 工程，逐文件核对预览结果、依赖、作业入口、配置和使用说明。
- **全站官方文档封版**　[项目首页](../../README.md#工作区速览)与[文档首页](../README.md#工作区矩阵42-个-crate)同步了 M12 签收基线和 42 个 crate 的清单。新增 [State Processor API](../libs/state_processor_api.md)、[Queryable State](../ops/state/queryable_state.md) 和[外部资源](../deployment/advanced/external_resources.md)三篇专题，[本地快速入门](../try-flink/local_installation.md)补充发行版打包、集群启停与工程脚手架。[兼容性矩阵](../compatibility/flink-2.0-compatibility.md#m12-状态处理外部资源与发行工具)列明 5 个模块的适用范围，[测试报告](../compatibility/flink-2.0-feature-test-report.md#13-m12-分项复核)收录分项实测与全工作区签收结果。

## M11 全阶段正式签收

**M11 全量里程碑已正式签收**。[工作区](../../Cargo.toml)的 **37 个 crate** 全部通过验收。签收时，`crates/` 下全部 `.rs` 文件共 **181,666 行 Rust**（676 个 `.rs` 文件）。

### M11 签收门禁

以下门禁结果均以 M11 签收时工作区的 37 个 crate 为准。

| 验收命令 | 签收结果 |
| --- | --- |
| `cargo test --workspace` | **147 个测试套件，1,326/1,326 通过**（0 失败、0 忽略） |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 全部二进制构建通过 |

### M11 交付范围

- **`flink-metrics`**　[Prometheus HTTP Exporter Server](../ops/metrics.md#prometheus-http-导出器m11) 通过 `GET /metrics` 提供实时采集或缓存的指标。多个 Reporter 可以共享同一份快照。[OpenTelemetry OTLP HTTP Reporter](../ops/metrics.md#opentelemetry-otlp-http-报告器m11) 向收集器发送 JSON，[StatsD UDP Reporter](../ops/metrics.md#statsd-udp-报告器m11) 按数据报大小分包发送，[JMX Reporter](../ops/metrics.md#jmx-报告器m11) 维护进程内的 MBean 树，提供 JSON 快照和只读 HTTP 桥。[HDR 和 TDigest 直方图](../ops/metrics.md#生产级直方图m11)均提供滑动窗口版本。
- **`flink-filesystems`**　[WebHDFS 客户端](../deployment/filesystems/overview.md#hdfs)使用 `rustls` 和 `tokio-rustls` 实现 [HTTPS/TLS](../deployment/filesystems/hdfs.md#配置-https-和双向-tls)，支持自定义 CA 和可选的双向 TLS（mTLS）。`hdfs://` 和 `webhdfs://` 可配置 HTTPS 端点，`swebhdfs://` 要求 NameNode 使用 HTTPS。[重定向到 HTTPS DataNode](../deployment/filesystems/hdfs.md#datanode-重定向与身份验证) 时，客户端保留目标地址中的 `delegation` 参数，缺失时才透传已配置的委派令牌（Delegation Token）。
- **`flink-yarn`**　[RM REST v1](../deployment/resource-providers/yarn.md#rm-rest-v1-的-https-与双向-tls) 支持 HTTPS/TLS 和可选的 mTLS。通过 Rust API，可为 AMRM 和 NM 客户端选择默认的 HTTP/JSON 网关或[原生 Java Hadoop YARN 直连](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)。原生客户端通过 Hadoop hrpc v9（Protobuf-over-IPC）连接 RM 调度器和 NM。
  - [Hadoop 凭据与委派令牌](../deployment/resource-providers/yarn.md#hadoop-凭据与委派令牌)支持读写以 `HDTS` 开头的 Credentials 凭据流（v0 和 v1），也可单独编解码 `TokenProto` 令牌。
  - 默认的 SIMPLE 跳过 SASL。TOKEN（DIGEST-MD5）和 KERBEROS（GSSAPI）通过 `RpcSaslProto` 进行 [SASL 认证](../deployment/resource-providers/yarn.md#sasl-认证与保护级别)，可协商的保护级别（QOP）包括 `auth`、`auth-int` 和 `auth-conf`。
- **`flink-python`**　支持 [Python UDF、UDTF 和 UDAF](../dev/python/overview.md#选择函数类型)，可[分发 venv 或 conda 环境并离线安装 requirements 依赖](../dev/python/overview.md#管理-python-环境和依赖)。[Worker 进程池](../dev/python/overview.md#复用-python-worker-进程)复用解释器，Worker 被 `SIGKILL` 终止后可在重启次数上限内自动恢复。[向量化标量 UDF](../dev/python/overview.md#使用-arrow-执行向量化-udf) 通过 Arrow IPC Stream 按批交换列式数据。[Python DataStream 和 Table API 绑定](../dev/python/overview.md#使用-python-api-绑定)在 Rust 端构建计划，处理本地有界输入。

### M11 专项验证与联调

[直方图精度测试](../../crates/flink-metrics/tests/histograms.rs)将 100 万条对数正态分布的延迟样本排序，取对应位置的值作为基准。测试要求默认配置下的 HDR 和 TDigest 对这组样本的 P99 相对误差均小于 1%。

以下结果仅覆盖对应的测试文件或 crate。

| 验证范围 | 通过数 |
| --- | ---: |
| `flink-filesystems` 的 [`tests/webhdfs_https_tls.rs`](../../crates/flink-filesystems/tests/webhdfs_https_tls.rs) | 8/8 |
| [`flink-yarn`](../deployment/resource-providers/yarn.md#m11-原生协议与安全认证) | 112/112 |
| [`flink-python`](../dev/python/overview.md#验证) | 98/98 |

`flink-it` 的 [`m11_metrics_python_and_yarn_native_e2e.rs`](../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs) 共 5 个端到端用例，**5/5 通过**，其中包括 `yarn_native_hrpc_v9_sasl_kerberos_qop_e2e` 和 `pyflink_arrow_ipc_vectorized_udf_and_datastream_table_bindings_e2e`。这些用例覆盖多 Reporter 输出与直方图精度、Python Worker 复用与故障恢复、Arrow 向量化与 API 绑定、WebHDFS 两跳读写，以及 YARN 原生容器管理与 SASL 协商。协议测试使用本地回环服务。

[联调脚本 `tools/yarn_native_interop_smoke.sh`](../../tools/yarn_native_interop_smoke.sh) 已通过 `bash -n` 语法检查。脚本对 RM、WebHDFS 和 NM 执行只读检查。原生 IPC 探针仅使用 SIMPLE。AMRM 调度、SASL 认证和容器启停仍需在[目标集群](../deployment/resource-providers/yarn.md#真实集群联调)验证。

## M10 全阶段正式签收

**M10 全量里程碑已正式签收**。[工作区](../../Cargo.toml)的 **37 个 crate** 全部通过验收，包括第 36 个 crate [`flink-sql-client`](../internals/crates-reference.md#flink-sql-client) 和第 37 个 crate [`flink-sql-jdbc-driver`](../internals/crates-reference.md#flink-sql-jdbc-driver)。签收时，`crates/` 下全部 `.rs` 文件共 **161,931 行 Rust**。本次行数统计不含 `examples/`。

**M11-Step1 已启动，尚未签收**。以下结果均以 M10 签收时的工作区为准。

### M10 签收门禁

| 验收命令 | 签收结果 |
| --- | --- |
| `cargo test --workspace` | **141 个测试套件，1,180/1,180 通过**（0 失败、0 忽略） |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 全部二进制构建通过 |

### M10 交付范围

- **[DataStream API V2](../dev/datastream-v2/overview.md#编译为分布式-jobgraph)**　`JobGraphTranslator` 将转换编译为分布式作业图。完整计划记录并行度、算子链、按键分区、状态声明、水位线策略和检查点配置。`ExecutionEnvironment::execute()` 仍在本地串行处理有界输入。
- **[复杂事件处理（CEP）](../libs/cep.md#编译为分布式-jobgraph)**　`CepJobGraphTranslator` 将 `Pattern` 或 `PatternStream` 编译为包含源、匹配算子和输出端的作业图。按键模式沿用 DataStream 的键组分配规则，全局模式的并行度为 1。完整计划保存非确定有限自动机（NFA）的结构，恢复时需重新绑定条件。
- **[四类流式 Join](../dev/table/joins.md)**　SQL 规划器从连接条件和时间属性选择 Regular、Interval、Temporal 或 Lookup Join，并推导输出变更类型。表运行时支持普通连接的回撤与状态 TTL、区间连接的定时清理、按事件时间查找历史版本，以及异步维表查询。当前 [SQL Gateway 有界执行引擎](../../crates/flink-sql-gateway/src/engine/mod.rs)尚不能执行这四类物理节点，应用可直接调用 Rust 算子。
- **[异步维表查询](../dev/table/joins.md#并发重试与缓存)**　`AsyncLookupJoinRunner` 支持并发限制、有序和无序输出、超时、重试与 LRU 缓存。[JDBC 和 HBase 查询函数](../dev/table/joins.md#连接器与外部服务)使用内存存储或基于 TCP 的 JSON Mock 服务，未接入外部生产驱动。
- **[目录工厂与 HiveCatalog](../dev/table/hive_catalog.md#catalogfactory-与-catalogregistry)**　`TableEnvironment` 通过 `CatalogRegistry` 查找 `CatalogFactory`，内置 `generic_in_memory` 和 `hive` 两种工厂。`HiveCatalog` 支持数据库、表和分区元数据的管理与本地文件持久化。[Mock Thrift Metastore](../dev/table/hive_catalog.md#mock-thrift-metastore) 用于验证多个客户端共享元数据，尚未验证与真实 Hive Metastore 的互操作性。
- **[SQL 客户端](../dev/table/sql_client_and_jdbc.md#启动-sql-客户端)**　`flink-sql-client` 默认启动内嵌 SQL Gateway，也可用 `--endpoint` 连接远端服务。支持交互式输入、初始化文件、SQL 脚本和命令行 SQL，结果可按 Table、Changelog 或 Tableau 模式显示。
- **[JDBC 风格驱动](../dev/table/sql_client_and_jdbc.md#在-rust-中使用-jdbc-风格驱动)**　`flink-sql-jdbc-driver` 通过 SQL Gateway REST v2 管理会话和语句，支持客户端参数绑定、查询取消、结果集元数据和分页读取。这是异步 Rust 库，不提供 Java JDBC 驱动 JAR。
- **[完整的 `flink run` 提交流程](../deployment/cli.md#提交作业)**　客户端读取作业图或作业包，合并动态配置，支持覆盖默认并行度、从保存点恢复、附加（Attached）和分离（Detached）模式。可以复用已有会话，也可以在 YARN 或 Kubernetes 上部署会话或应用。[版本 1 作业图](../deployment/cli.md#jobgraph-格式与执行限制)只支持有界数值计算，不能执行任意 Rust 闭包、CEP 匹配条件或 JAR。
- **[嵌入式 Web UI](../ops/debugging/web_ui.md)**　`WebMonitorServer` 内嵌单页应用（SPA），提供集群概况、作业图、反压、火焰图、日志和原生作业图提交表单。提交能力取决于后端。后端缺少采样时页面显示示例数据，内置日志为事件或状态摘要，详见[数据来源与限制](../ops/debugging/web_ui.md#数据来源与限制)。

### M10 专项验证

以下测试均已计入工作区总数。

| 测试文件或 crate | 通过数 | 验证范围 |
| --- | ---: | --- |
| [`stream_joins.rs`](../../crates/flink-table-planner/tests/stream_joins.rs) | 16 | SQL 解析、连接策略、变更类型、时间属性、主键及 Lookup 提示的校验 |
| [`m10_streaming_joins.rs`](../../crates/flink-table-runtime/tests/m10_streaming_joins.rs) | 1 | 串联四类 Join，恢复后按订单时间匹配历史汇率，再异步查询币种名称 |
| [`lookup/tests.rs`](../../crates/flink-connectors/src/lookup/tests.rs) | 16 | JDBC 和 HBase 维表查询、批量读取、缓存、超时及重试 |
| [`catalog_registry_tests.rs`](../../crates/flink-table-api/tests/catalog_registry_tests.rs) | 3 | 目录工厂发现、参数校验与目录 SQL |
| [`hive_catalog_tests.rs`](../../crates/flink-table-api/tests/hive_catalog_tests.rs) | 5 | 分区操作、本地元数据重开、会话清理、损坏文件和 Mock 服务共享 |
| [`hive_thrift_tests.rs`](../../crates/flink-table-api/tests/hive_thrift_tests.rs) | 3 | 二进制帧、异常隔离、响应方法名和序列号校验 |
| [`flink-sql-client`](../../crates/flink-sql-client/src/lib.rs) | 19 | 交互式命令、脚本、会话、结果显示与可执行程序 |
| [`flink-sql-jdbc-driver`](../../crates/flink-sql-jdbc-driver/src/lib.rs) | 17 | 连接串、参数绑定、结果类型、分页和取消操作 |
| [`m10_sql_joins_and_distributed_e2e.rs`](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) | 6 | Join 回撤与恢复、HiveCatalog、两种客户端访问同一 Gateway、DataStream 与 CEP 多进程恢复、`flink run` 和 Web UI |

[多进程恢复测试](../dev/datastream-v2/overview.md#多-taskmanager-分区与故障恢复)用两个测试子进程处理不同键组。第一个检查点完成后，父进程用 `SIGKILL` 终止一个子进程，替代进程恢复累计值和 CEP 活跃匹配路径。分区、重放与输出提交由测试程序协调。该用例未覆盖独立 TaskManager 之间的 Shuffle 或外部 Sink 的事务提交。

[`flink run` 的部署目标测试](../../crates/flink-clients/tests/flink/providers.rs)使用模拟的 YARN 和 Kubernetes 客户端。Web UI 端到端测试通过 HTTP 检查内存后端上的作业图、诊断接口和首页，未在浏览器中执行脚本。这些测试未验证生产集群互通或实时性能采样。

### M10 各 crate 测试结果

下表按签收日志中的 `test result` 汇总行统计，包含文档测试（doc-tests）。没有测试用例的套件也计入套件数。`flink-it` 的结果包含 [Kafka 恢复测试](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)和[非对齐检查点恢复测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)各自的子进程汇总。

| crate | 通过数 | 测试套件数 |
| --- | ---: | ---: |
| `flink-clients` | 30 | 4 |
| `flink-cluster` | 17 | 6 |
| `flink-connectors` | 46 | 2 |
| `flink-container` | 17 | 4 |
| `flink-core` | 8 | 2 |
| `flink-datastream` | 26 | 2 |
| `flink-dstl` | 21 | 3 |
| `flink-filesystems` | 33 | 2 |
| `flink-formats` | 35 | 2 |
| `flink-it` | 90 | 25 |
| `flink-kubernetes` | 53 | 2 |
| `flink-libraries` | 25 | 2 |
| `flink-metrics` | 11 | 2 |
| `flink-models` | 37 | 4 |
| `flink-network` | 73 | 2 |
| `flink-python` | 43 | 2 |
| `flink-rpc` | 25 | 2 |
| `flink-runtime-control` | 73 | 2 |
| `flink-runtime-web` | 20 | 2 |
| `flink-sql-client` | 19 | 6 |
| `flink-sql-gateway` | 20 | 3 |
| `flink-sql-jdbc-driver` | 17 | 3 |
| `flink-state` | 47 | 7 |
| `flink-state-forst` | 35 | 4 |
| `flink-state-rocksdb` | 31 | 3 |
| `flink-statebackend-changelog` | 22 | 4 |
| `flink-statebackend-heap-spillable` | 11 | 3 |
| `flink-streaming-runtime` | 51 | 2 |
| `flink-table-api` | 34 | 7 |
| `flink-table-common` | 10 | 3 |
| `flink-table-planner` | 50 | 3 |
| `flink-table-runtime` | 80 | 8 |
| `flink-yarn` | 67 | 5 |
| `rh-common-config` | 1 | 2 |
| `rh-common-error` | 0 | 2 |
| `rh-common-fs` | 2 | 2 |
| `rh-common-telemetry` | 0 | 2 |
| **合计（37 个 crate）** | **1,180** | **141** |

## M9 全阶段正式签收

M9 签收范围为 **35 个 crate**，**1,000/1,000 项测试通过**（0 失败，0 忽略）。签收时，`crates/` 和 `examples/` 共 **137,505 行 Rust**。M9-Step1 已纳入本次签收。第 35 个 crate 是 [`flink-statebackend-heap-spillable`](../internals/crates-reference.md#flink-statebackend-heap-spillable)。

### M9 交付范围

- **持久化 Blob**　[`BlobServer`](../../crates/flink-runtime-control/src/blob/blob_server.rs) 先将作业图和二进制数据写入 `BlobStore`，再更新本地 LRU 缓存。[`FileSystemBlobStore`](../../crates/flink-runtime-control/src/blob/file_system_blob_store.rs) 通过文件系统注册表解析存储 URI，支持重启后按键读回、SHA-256 校验和按作业清理。
- **主动心跳与超时摘除**　`DistributedResourceManager::start_with_heartbeat_services` 使用 [`HeartbeatManagerImpl` 的主动发送模式](../../crates/flink-runtime-control/src/heartbeat/heartbeat_manager_impl.rs)逐个监控执行器。心跳超时或连续 RPC 失败达到启用的阈值时，资源管理器摘除执行器并通知 JobMaster。常驻集群默认仍由执行器发送心跳。
- **网络压缩**　[`flink-network` 的压缩模块](../../crates/flink-network/src/compression/mod.rs)支持 LZ4 / Zstd。TCP Shuffle 默认不压缩，可通过 `bind_with_compression` 启用。事件和节省空间不足的数据原样传输，接收端校验压缩块的长度和 CRC32。
- **[批处理 Shuffle](../ops/batch/batch_shuffle.md)**　Blocking 分区写完后支持并发重读和从文件重新打开。Hybrid 分区允许边写边读，支持逐块落盘（`Full`）和按内存压力溢写（`Selective`）。两类分区均通过 Rust API 创建，TCP Shuffle 环境仍只部署流水线分区。
- **[非对齐检查点与通道状态](../ops/state/checkpoints.md#非对齐检查点与通道状态)**　普通检查点可直接使用非对齐模式，也可在对齐超时后切换。多通道 `OneInputStreamTask` 通过 `ChannelStatePersister` 和 `ChannelStateWriterImpl` 保存输入通道与输出子分区的在途数据，恢复时先回放再处理新输入。保存点始终对齐。
- **[可溢写堆状态后端](../ops/state/state_backends.md#spillablestatebackend)**　`SpillableStateBackend` 按 LRU 将冷条目溢写到本地文件，按需载入。检查点和保存点将冷热数据合并为独立的 `FKGS` 全量快照，可用 `HashMapStateBackend` 恢复。
- **RocksDB 与 ForSt**　`RocksDBConfigurableOptions` 和 `ForStConfigurableOptions` 解析并校验[后端配置](../deployment/config.md#rocksdb-与-forst-的配置解析器)。RocksDB 增量快照优先用硬链接暂存新段，ForSt 分别限制读批次和含写批次的并发数。两者保留纯 Rust 实现，原生引擎与 ForSt 远端主存储的适用边界见[演进决策记录](../adr/M9-ROCKSDB-FORST-EVOLUTION.md)。

### M9 端到端验证

| 测试文件 | 验证范围 |
| --- | --- |
| [`m9_blob_heartbeat_and_compression_e2e.rs`](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs) | 通过本地 WebHDFS 模拟服务验证缓存淘汰、重启读回和作业隔离。在 Unix 上用 `SIGSTOP` 暂停执行器，验证超时摘除和替代执行器从检查点恢复。通过 TCP 验证两种压缩算法的节省率、透传和损坏帧检测。 |
| [`m9_shuffle_unaligned_and_spillable_e2e.rs`](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) | 验证 Blocking 重读、两种 Hybrid 策略下的快慢消费者与文件重开、可溢写堆与 HashMap 的跨后端恢复。在 Unix 上用 `SIGKILL` 终止反压下的流任务，恢复后逐条核对 1 至 2,048 的输出顺序。 |

故障测试以测试程序的子进程运行执行器或流任务。生产集群互通与自动部署范围见[兼容性与进度矩阵](../compatibility/flink-2.0-compatibility.md#m9-控制面数据交换与状态恢复)。

## M8 全阶段正式签收

**2026-12-27 / 2026-12-28 UTC+8**　M8 涵盖 YARN 与 Kubernetes 真实集群协议及通用 `JobGraph` 应用入口。[工作区](../../Cargo.toml)全部 **34 个 crate** 通过验收，**917/917 项测试通过**。签收时，`crates/` 和 `examples/` 共 **123,092 行 Rust**。

### M8 验收结果

验收统一使用 `/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu` 工具链。

| 验收命令 | 签收结果 |
| --- | --- |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 全部二进制构建通过，含原生 `flink-yarn-am`、`flink-jobmanager`、`flink-taskmanager`、`flink` 和 `flink-container` |
| `cargo test --workspace --no-fail-fast` | **917/917 通过**，0 失败，0 忽略 |
| [`tools/m8-cluster-smoke.sh --dry-run`](../../tools/m8-cluster-smoke.sh) | 4 种部署模式离线自检通过，脚本模式为 `yarn-session`、`yarn-application`、`k8s-session` 和 `k8s-application` |

下表列出工作区测试中的重点测试套件和 crate，结果均已计入上述总数。

| 测试套件或 crate | 通过数 | 验证范围 |
| --- | --- | --- |
| [`m8_yarn_and_k8s_protocol_e2e`](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs) | 8/8 | YARN 与 Kubernetes 协议、四种部署命令、作业图文件与 REST 提交 |
| [`m8_native_staging_and_heartbeat`](../../crates/flink-yarn/tests/m8_native_staging_and_heartbeat.rs) | 12/12 | 原生资源暂存、回滚与清理、后台心跳与重试 |
| [`yarn_am_process`](../../crates/flink-cluster/tests/yarn_am_process.rs) | 2/2 | Unix 上的原生 AM 离线检查、信号处理、工作进程回收与 AM 注销 |
| [`flink-kubernetes`](../internals/crates-reference.md#flink-kubernetes) | 53/53 | 客户端认证、资源读写、Watch、Pod 补建与选主 |
| [`flink-yarn`](../internals/crates-reference.md#flink-yarn) | 32/32 | 应用提交、认证、资源分发与容器管理 |
| [`flink-clients`](../internals/crates-reference.md#flink-clients) | 17/17 | REST 客户端、作业命令与部署命令 |
| [`flink-cluster`](../internals/crates-reference.md#flink-cluster) | 15/15 | 作业图加载、会话提交与原生 AM 入口 |
| [`flink-container`](../internals/crates-reference.md#flink-container) | 16/16 | 会话与单应用入口、作业图执行及恢复 |

### M8 交付范围

- **YARN 协议与认证**　[RM REST v1 客户端](../deployment/resource-providers/yarn.md#客户端接口)提交和查询应用，支持 RM 高可用（HA）切换及 HTTP 302、307 重定向。AMRM 和 NM 客户端分别负责容器分配与进程启停。客户端可透传调用方提供的 SPNEGO 票据和 Delegation Token，Rust 调用方可显式启用[令牌申请与续期](../deployment/resource-providers/yarn.md#身份验证与令牌续期)。
- **YARN 原生部署**　通过 WebHDFS 向 `hdfs://` 暂存目录上传文件，把[原生二进制文件与作业图](../deployment/resource-providers/yarn.md#原生二进制文件分发)登记为 `LocalResource`。原生 [`flink-yarn-am`](../deployment/resource-providers/yarn.md#原生-applicationmaster-入口) 支持会话和应用模式，通过[后台心跳](../deployment/resource-providers/yarn.md#心跳与容器分配)处理容器分配与完成通知。
- **Kubernetes 客户端**　使用 `rustls` 建立 HTTPS 连接，从 [kubeconfig 或集群内（In-Cluster）ServiceAccount](../deployment/resource-providers/native_kubernetes.md#客户端配置与身份验证) 读取凭据。支持 Deployment、Service、Pod、ConfigMap 和 Lease 的增删改查（CRUD）。按 `resourceVersion` 比较并交换（CAS），将 HTTP 409 版本冲突映射为 `ErrorCode::Fencing`。
- **Kubernetes 恢复与选主**　Pod 和 ConfigMap 的[流式 Watch](../deployment/resource-providers/native_kubernetes.md#流式-watch-与版本过期) 遇到 410 时重新列举资源（relist），从列表版本继续监听。异步驱动通过 Pod Watch [自动补建 TaskManager Pod](../deployment/resource-providers/native_kubernetes.md#自动补建-taskmanager-pod)，仅处理本实例申请且未主动释放的 Pod。高可用服务支持 [Lease 与 ConfigMap 两种选主模式](../deployment/resource-providers/native_kubernetes.md#选择选主模式)。
- **通用 `JobGraph` 应用入口**　`flink-container` 的应用模式从 [JSON 文件或内联 JSON](../deployment/cli.md#启动单个应用) 加载单个作业图。会话模式通过 [`POST /v1/jobs`](../deployment/cli.md#提交请求) 接受同一格式的作业图，可使用 `flink run --job-graph <path>` 或 `RestClusterClient::submit_job_graph` 提交。
- **[CLI 部署命令](../deployment/cli.md#部署集群)**　`yarn-session` 和 `kubernetes-session` 启动会话集群。`yarn-application` 和 `kubernetes-application` 在部署时通过 `--job-graph` 指定作业图。

### M8 验收边界

协议测试对接本地 Mock 服务。原生 AM 进程测试启动了实际的 `flink-yarn-am` 和 `flink-taskmanager`，网关仍由测试提供。冒烟脚本的 `--dry-run` 只做离线自检。这些结果不代表已通过生产集群互通验收。

YARN 的 AMRM 和 NM 需要兼容的 HTTP/JSON 网关，不支持直接连接 Hadoop 二进制 RPC 端口。Kubernetes 的权限、镜像启动、Pod 调度和 Service 可达性仍需在目标环境验证。

[版本 1 的作业图](../deployment/cli.md#jobgraph-格式与执行限制)支持有界数值计算、分支与汇合，算子限于 `sum`、`min`、`max` 和 `count`。入口不加载任意用户代码、JAR 或 Apache Flink 的二进制 `JobGraph`。

## M7 生产落地核心

### M7 全阶段正式签收（2026-12-27）

本次验收覆盖[工作区](../../Cargo.toml)全部 **34 个 crate**，**835/835 项测试通过**，较 M6-Step2 的 715 项净增 **120 项**。签收时，`crates/` 和 `examples/` 共 **107,598 行 Rust**，较 M6-Step2 的 87,818 行净增 **19,780 行**。

验收统一使用 `/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu`。

| 验收命令 | 签收结果 |
| --- | --- |
| `fmt --all -- --check` | 0 差异 |
| `clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `build --workspace --bins` | 全部二进制构建通过 |
| `test --workspace --no-fail-fast` | 835 passed / 0 failed / 0 ignored |

#### M7-Step2 交付范围

- **[SQL 格式绑定](../connectors/table/formats/overview.md#与-sql-的集成)**　`flink-formats` 的 [`register_builtin_format_factories`](../../crates/flink-formats/src/lib.rs) 为 `parquet`、`orc`、`avro`、`protobuf`、`json` 和 `csv` 六种格式注册解码与编码工厂。
- **[动态表连接器](../connectors/table/overview.md)**　`flink-connectors` 的 [`register_builtin_connector_factories`](../../crates/flink-connectors/src/lib.rs) 注册 `datagen` 表源，以及 [`filesystem`](../../crates/flink-connectors/src/file/filesystem_table_factory.rs)、`kafka`、`hbase` 和 `jdbc` 的表源与表接收器。[Kafka](../connectors/datastream/kafka.md) 支持分区位点快照与两阶段提交（2PC），使用共享事务型测试 broker。HBase 与 JDBC 均使用进程内存储，JDBC 提供连接池抽象、批量写入和按主键更新或插入（Upsert）。
- **Table API 与 SQL Gateway**　[`TableEnvironment`](../../crates/flink-table-api/src/environment/sql.rs) 支持通过 SQL 建表、写入和查询动态表。[SQL Gateway 会话](../../crates/flink-sql-gateway/src/service.rs)默认注册六种格式、上述连接器和 `'memory'` 表工厂。
- **流执行运行时**　`flink-streaming-runtime` 的 [`SourceOperator`、`SinkWriterOperator` 和 `CommitterOperator`](../../crates/flink-streaming-runtime/src/operators/mod.rs) 接入 `DefaultCheckpointCoordinator`。检查点记录 Source V2 的分片与位点，并保存 Sink V2 的待提交项（如 Kafka 事务 ID）。检查点持久化后，提交算子按检查点顺序提交。
- **端到端验收**　`flink-it` 的 [`m7_remote_fs_and_formats_e2e.rs`](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs) **8/8 通过**。[`m7_connectors_and_sql_2pc_e2e.rs`](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) 验证 `filesystem` 表的 Parquet、ORC、Avro、Protobuf 和 JSON 五种格式 SQL 写入与回读，以及 Kafka 检查点中止和磁盘恢复。Unix 多进程用例 `kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` 在预提交后用 `SIGKILL` 终止工作子进程，恢复后从本地 [`KafkaMockServer`](../../crates/flink-it/tests/m7/connectors_mock_server.rs) 读到的六条已提交记录无丢失、无重复。

### M7-Step1 正式签收（2026-12-27）

M7-Step1 属于第一档（生产落地核心）。本次验收覆盖[工作区](../../Cargo.toml)全部 **34 个 crate**，**779/779 项测试通过**，较 M6-Step2 的 715 项净增 **64 项**。Clippy 0 警告，fmt 0 差异。签收时，`crates/` 和 `examples/` 共 **98,732 行 Rust**。

验收统一使用 `/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu`，下表列出各子命令及参数。

| 验收命令 | 签收结果 |
| --- | --- |
| `fmt --all -- --check` | 0 差异 |
| `clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `build --workspace --bins` | 全部二进制构建通过 |
| `test --workspace --no-fail-fast` | 779 passed / 0 failed / 0 ignored |

#### M7-Step1 交付范围

- **[文件系统](../deployment/filesystems/overview.md)（`flink-filesystems`，33/33 通过）**　`FileSystemRegistry` 默认仅注册 `file://` 和 `mem://`。调用 `register_hdfs` 可通过 WebHDFS 访问 `hdfs://`。`register_s3` 同时注册 `s3://` 和 `s3a://`，支持基于纯 Rust SHA-256 和 HMAC-SHA256 的 SigV4 签名及分片上传（Multipart Upload）。`register_oss` 注册 `oss://`，支持 HMAC-SHA1 和 HMAC-SHA256 签名。内置 HTTP 客户端仅支持 `http://` 端点，不支持 TLS。
- **[检查点与保存点存储](../deployment/filesystems/overview.md#与检查点存储集成)（`flink-state`，47/47 通过）**　[`FsCheckpointStorage`](../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 通过 `flink_filesystems::FileSystemRegistry` 解析 URI。写入时先原子发布状态文件，再发布 `_metadata`。恢复时可指定快照目录或元数据文件的 URI。
- **[检查点协调](../internals/crates-reference.md#flink-runtime-control)（`flink-runtime-control`，42/42 通过）**　[`checkpoint` 模块](../../crates/flink-runtime-control/src/checkpoint/mod.rs)新增 Source V2 的 `OperatorCoordinator` 和 Sink V2 的 `Committer` 回调契约。检查点持久化后，`notify_checkpoint_complete` 通知数据源并触发两阶段提交的第二阶段。
- **[格式](../connectors/table/formats/overview.md)（`flink-formats`，26/26 通过）**　新增 Parquet、ORC、Avro 和 Protobuf 的纯 Rust 编解码器，支持 `RowData` 读写、`Schema` 双向转换和列投影。Parquet 和 ORC 使用[自有列式布局](../connectors/table/formats/overview.md#文件布局与兼容性)，无法与标准 Parquet 或 ORC 文件互读。
- **动态表与格式工厂（`flink-table-common`、`flink-table-api` 和 `flink-sql-gateway`，合计 43/43 通过）**　[`connector`](../../crates/flink-table-common/src/connector/mod.rs) 和 [`factories`](../../crates/flink-table-common/src/factories/mod.rs) 定义动态表、格式与工厂接口。[`TableEnvironment`](../../crates/flink-table-api/src/environment/factories.rs) 支持注册表源、表接收器和编解码格式工厂。[SQL Gateway 会话](../../crates/flink-sql-gateway/src/service.rs)默认注册内置的 `'memory'` 表工厂。
- **集成测试（`flink-it`）**　[`m7_remote_fs_and_formats_e2e.rs`](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs) 通过[本地模拟服务](../../crates/flink-it/tests/m7/remote_fs_mock_server.rs)验证远端文件读写、检查点发布顺序与按 URI 恢复，以及四种新增格式的行数据和列投影结果。

## 三期 M6

### M6-Step2 正式签收（2026-12-27）

RH 架构负责人已签收[工作区](../../Cargo.toml)全部 **34 个 crate**，**Rust-Flink 2.0.0 一至三期（M0–M6）全部收官**。本步新增 3 个 crate 和 **101 项测试**，测试总数从 M6-Step1 的 614 项增至 715 项。

| 验收命令或统计范围 | 签收结果 |
| --- | --- |
| `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | 0 差异（0 diffs） |
| `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | 0 警告（0 warnings） |
| `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | 全部二进制编译通过 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace` | **715/715 passed**，0 failed，0 ignored |
| `wc -l` 统计 `crates/` 和 `examples/` 下的 `.rs` 文件 | **87,818 行 Rust** |

#### 交付亮点

- **[`flink-sql-gateway`](../internals/crates-reference.md#flink-sql-gateway)（17/17 通过）**　11 项单元测试、5 项 [TCP REST 集成测试](../../crates/flink-sql-gateway/tests/rest_v2.rs)和 1 项文档测试。网关通过 8 条 REST v2 路由管理会话、异步操作和分页结果。内部 `engine` 模块连接 Table API、SQL 规划器和表运行时，支持 `CREATE TABLE`、`SELECT ... WHERE ... GROUP BY`、`TUMBLE` 和 `INSERT INTO`。普通分组查询默认返回物化结果，设置 `sql-client.execution.result-mode=changelog` 可读取回撤流。
- **[`flink-python`](../internals/crates-reference.md#flink-python)（43/43 通过）**　42 项单元测试和 1 项文档测试。提供 Python UDF 描述、环境准备和批次管理。`ipc` 使用带 10 字节帧头的大端长度前缀协议，传输请求、响应、数据和定时器消息。`LocalMockPythonWorker` 仅调用已注册的 Rust 函数。
- **[`flink-models`](../internals/crates-reference.md#flink-models)（37/37 通过）**　17 项单元测试、19 项集成测试和 1 项文档测试。模型目录与推理接口对齐 Flink 2.0.0 FLIP-437，支持同步与异步预测、批处理、超时重试、LRU 或 FIFO 缓存和推理指标。
- **[`flink-it`](../internals/crates-reference.md#flink-it)（新增端到端测试 4/4 通过）**　[`m6_sql_and_datastream_e2e.rs`](../../crates/flink-it/tests/m6_sql_and_datastream_e2e.rs) 验证 SQL 分组回撤与物化、滚动窗口从检查点恢复后仅重放未提交窗口、DataStream 双输入水位线对齐与两类定时器，以及跨批次的 Prometheus 指标输出。

**新增官方文档**　[Table API 与 SQL 概览](../dev/table/overview.md)、[DataStream API V2 概览](../dev/datastream-v2/overview.md)和[指标系统与 Reporter](../ops/metrics.md)介绍 M6-Step1 已签收的接口、用法与限制。

### M6-Step1（正式签收，2026-12-27）

RH 架构负责人于 2026-12-27 正式签收三期 M6-Step1。验收范围包括一、二期的 25 个 crate 和本步新增的 6 个，共 **31 个 crate**，代码规模为 **79,077 行 Rust**（含 `examples/`）。

| 验收命令 | 签收结果 |
| --- | --- |
| `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | 0 差异 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | 通过 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace` | **614/614 全部通过**（0 失败，0 忽略） |
| `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | 0 警告 |

相比二期签收时的 504/504，**新增 110 个测试**，覆盖 `flink-table-api`、`flink-table-planner`、`flink-table-runtime`、`flink-datastream`、`flink-metrics` 和 `flink-it` 中的 [`m5_deploy_and_cancel_e2e.rs`](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs)。

| 新增 crate | 签收范围 |
| --- | --- |
| [`flink-table-common`](../internals/crates-reference.md#flink-table-common) | `LogicalType`、`FieldValue`、`RowKind` 和 `RowData` 表示类型与变更行。`Schema` 描述表结构，`Catalog` 提供异步的数据库与表管理接口。 |
| [`flink-table-api`](../internals/crates-reference.md#flink-table-api) | `TableEnvironment` 管理本地有界表、临时视图和内存 Catalog，`Table` 提供过滤、投影与分组聚合。 |
| [`flink-table-planner`](../internals/crates-reference.md#flink-table-planner) | `parse_sql` 解析 SQL 子集，`Planner` 生成逻辑和物理计划，默认优化规则包括过滤下推和列裁剪。 |
| [`flink-table-runtime`](../internals/crates-reference.md#flink-table-runtime) | `BinaryRowData` 编解码行数据，表算子处理过滤、投影、分组聚合、滚动窗口与变更记录物化。 |
| [`flink-datastream`](../internals/crates-reference.md#flink-datastream) | DataStream API V2 提供本地有界执行环境、按键处理、状态声明、定时器和水位线接口。 |
| [`flink-metrics`](../internals/crates-reference.md#flink-metrics) | `MetricsRegistry` 注册指标并生成快照，`ReporterRegistry` 管理 Prometheus 和 tracing 报告器。 |

## 二期 M5（已正式签收，二期全量收官）

### M5-Step1（已正式签收，2026-12-27 约 06:28 PST）

RH 架构负责人已正式签收 M5-Step1，**二期（M4 + M5）全量收官**。本步新增 `flink-container`、`flink-kubernetes` 和 `flink-yarn`。验收覆盖一期 14 个和二期 11 个，共 **25 个 crate**，代码规模为 **67,253 行 Rust**（含 `examples/`）。以下结果不含三期新增的 crate。

| 验收命令 | 签收结果 |
| --- | --- |
| `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | 0 差异 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | 通过 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace` | **504/504 全部通过**（0 失败，0 忽略） |
| `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | 0 警告 |

- **集群与 Web 服务**　`crates/flink-cluster/src` 已移除全部 `#[path]` 临时复用代码。`flink-cluster` [直接依赖 `flink-runtime-web`](../../crates/flink-cluster/Cargo.toml)，[`RestServer`](../../crates/flink-cluster/src/rest.rs) 通过 `WebMonitorServer` 和 `DistributedBackend` 提供 REST API v1 与 Web UI。
- **原生作业取消**　收到 [`PATCH /jobs/:id?mode=cancel`](../deployment/cli.md#取消请求) 后，分布式后端通过 [`DistributedClusterClient::cancel_job`](../../crates/flink-runtime-control/src/distributed.rs) 调用原生 `cancel_job` RPC。JobMaster 取消任务并释放任务槽（Slot），作业进入 `JobStatus::Canceled`。REST 和 RPC 查询结果一致，取消操作不创建保存点。
- **[容器与 Docker 集群入口](../deployment/resource-providers/standalone/docker.md)**　`flink-container` 支持 Standalone 会话模式和单应用模式，提供配置加载、RPC、WebMonitor、存活和就绪探针、保存点恢复与关闭流程。
- **[Native Kubernetes 部署](../deployment/resource-providers/native_kubernetes.md)**　`flink-kubernetes` 提供资源清单构建、集群部署与清理、TaskManager Pod 管理、ConfigMap 选主与元数据存储，以及 `KubernetesClient` 的内存实现。
- **[YARN 部署](../deployment/resource-providers/yarn.md)**　`flink-yarn` 提供文件暂存、应用提交与容器启动上下文、基于心跳的容器申请与失败处理，以及 RM、AMRM 和 NM 接口的内存模拟实现。
- **集成测试**　[`m5_deploy_and_cancel_e2e.rs`](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs) 验证集群入口、RPC 与 REST 取消后的槽位复用、Kubernetes Pod 恢复与 HA 清理，以及 YARN 文件暂存、容器扩缩和失败上限。[`m5_connectors_and_cep_e2e.rs`](../../crates/flink-it/tests/m5_connectors_and_cep_e2e.rs) 覆盖文件源、CEP 状态和两阶段提交的联合恢复，以及 Socket 输入的乱序处理与超时侧输出。

## 二期 M4（已签收）

### M4-Step2（已签收，2026-12-27 约 05:46 PST）

> **签收说明**　RH 架构负责人于 2026-12-27 约 05:46 PST 正式签收二期 M4-Step2。以下结果对应签收时的工作区，不含 M5-Step1。
>
> - `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace` 420/420 通过（0 失败，0 忽略）。
> - `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` 0 警告。
> - `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` 0 格式差异。
> - 57,560 行 Rust（含 `examples/`）。

本次新增 [`flink-connectors`](../internals/crates-reference.md#flink-connectors) 和 [`flink-libraries`](../internals/crates-reference.md#flink-libraries)，并完成以下变更。

- **状态后端与日志**　[Changelog 状态后端](../ops/state/changelog.md)支持 RocksDB 和 ForSt 的持久化物化。DSTL 按检查点引用回收整段日志，恢复时可截断末段撕裂的尾部并重放有效变更。
- **连接器**　提供 Source V2 和 Sink V2 接口、[文件连接器 `FileSource` 和 `FileSink`](../connectors/datastream/file.md) 以及 `SocketTextSource`。支持文件分片按字节偏移恢复、待提交文件的原子发布和幂等重试。
- **[复杂事件处理（CEP）](../libs/cep.md)**　将 `Pattern` 编译为非确定有限自动机（NFA），支持按键匹配、按水位线处理乱序事件、超时侧输出及快照恢复。
- **集群入口**　常驻 `flink-jobmanager` 通过 [`RestServer`](../../crates/flink-cluster/src/rest.rs) 接入 `WebMonitorServer`，提供 [REST API v1 和内置 Web UI](../deployment/cli.md#选择服务端)。
- **集成测试**　更新 `flink-it` 的[测试夹具](../../crates/flink-it/src/cluster_harness.rs)，确保使用最新的集群二进制文件，并新增 [`m4_changelog_and_web_cli.rs`](../../crates/flink-it/tests/m4_changelog_and_web_cli.rs)。

### M4-Step1（已签收，2026-12-27 05:18 PST）

> **签收说明**　RH 架构负责人于 2026-12-27 05:18 PST 正式签收二期 M4-Step1。以下为签收时的验收结果。
>
> - `cargo test --workspace` 356/356 通过（0 失败）。
> - `cargo clippy --workspace --all-targets -- -D warnings` 0 警告。
> - `cargo fmt --all -- --check` 0 格式差异。
> - 52,600 行 Rust（含 `examples/`）。

本次签收覆盖下列 6 个 crate 和 `flink-it` 中的 `m3_rest_and_savepoint_e2e` 集成测试，相关测试全部通过。

| crate | 工作区直接依赖 | 外部依赖 | 签收范围 |
| --- | --- | --- | --- |
| [`flink-dstl`](../internals/crates-reference.md#flink-dstl) | `rh-common-error`、`flink-core`、`flink-state` | `tokio`、`serde` | `FsStateChangelogWriter` 按 `SequenceNumber` 追加变更。`FsStateChangelogReader` 校验 CRC32，可截断最后一个日志段末尾未写完的记录。 |
| [`flink-statebackend-changelog`](../internals/crates-reference.md#flink-statebackend-changelog) | `rh-common-error`、`flink-core`、`flink-state`、`flink-dstl` | `tokio`、`serde` | `ChangelogKeyedStateBackend` 包装同步键控状态后端。`MaterializationConfig` 可按变更条数或时间间隔触发物化。 |
| [`flink-filesystems`](../internals/crates-reference.md#flink-filesystems) | `rh-common-error`、`rh-common-fs`、`rh-common-config` | `tokio`、`serde` | `FileSystemRegistry` 按 URI 方案选择本地或内存文件系统。M4-Step1 提供 `FileSystemFactory` 插件接口和 `rename_atomic`，远端文件系统随 [M7-Step1](#m7-生产落地核心) 签收。 |
| [`flink-formats`](../internals/crates-reference.md#flink-formats) | `rh-common-error`、`flink-core` | `serde`、`serde_json` | `JsonFormat` 支持按类型读写 JSON。`CsvFormat` 支持按记录读写 CSV，可配置表头、分隔符和空值表示。 |
| [`flink-runtime-web`](../internals/crates-reference.md#flink-runtime-web) | `rh-common-error`、`flink-core`、`flink-runtime-control` | `tokio`、`serde`、`serde_json` | `WebMonitorServer` 提供 REST API v1 和内置 Web UI。分布式后端的原生作业取消随 M5-Step1 签收。 |
| [`flink-clients`](../internals/crates-reference.md#flink-clients) | `rh-common-error`、`flink-core`、`flink-runtime-web` | `tokio`、`serde`、`serde_json` | `RestClusterClient` 支持集群和作业查询、保存点与作业取消。`flink` CLI 提供 `list`、`savepoint` 和 `cancel`。 |

[`m3_rest_and_savepoint_e2e.rs`](../../crates/flink-it/tests/m3_rest_and_savepoint_e2e.rs) 验证了常驻 JobManager 的集群概况、作业列表和保存点端点，以及 RocksDB 和 ForSt 后端通过保存点跨进程恢复时的并行度调整（2 → 3 → 2）。M4-Step1 签收时，常驻 JobManager 仍使用 `flink-cluster` 的 `RestServer`。各端点的适用范围见[命令行接口（CLI）与 REST API](../deployment/cli.md)。

## M3（已签收 — 一期核心内核完成）

### M3-Step2（已签收）

M3-Step2 将保存点接入作业控制面，支持 RocksDB 和 ForSt 后端在调整并行度后恢复，并验证了反压下非对齐检查点的在途数据回放。

- **作业控制**　[协调器](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs)和[分布式客户端](../../crates/flink-runtime-control/src/distributed.rs)提供 `trigger_savepoint` 和 `stop_with_savepoint`。常驻的 [`flink-jobmanager`](../../crates/flink-cluster/src/lib.rs) 已接入[最小 REST 接口](../../crates/flink-cluster/src/rest.rs)，支持 `GET /overview`、`GET /jobs` 和 `POST /jobs/:id/savepoints`。
- **跨并行度恢复**　[RocksDB](../../crates/flink-state-rocksdb/src/lib.rs) 和 [ForSt](../../crates/flink-state-forst/src/lib.rs) 已提供 `restore_savepoint_shard`，可从独立保存点恢复按键组（KeyGroup）重映射后的状态。两种后端的测试均覆盖 2 → 3 和 3 → 2，详见[保存点](../ops/state/savepoints.md)。
- **在途缓冲区编解码**　[`TcpInflightBuffers`](../../crates/flink-network/src/tcp/inflight.rs) 按逻辑通道排序、保持通道内的消费顺序，提供确定性二进制编解码和 CRC32 校验。M3 签收时协调器只发出对齐屏障，非对齐模式随 [M9](#m9-全阶段正式签收) 签收。
- **端到端测试**　[`m3_unaligned_and_savepoint.rs`](../../crates/flink-it/tests/m3_unaligned_and_savepoint.rs) 覆盖水位线对齐、HashMap 保存点恢复（2 → 3 → 2）和非对齐检查点恢复。测试在反压下显式保存 TCP 输入和输出队列，重启后回放在途数据，逐条核对记录的顺序和完整性。

> **签收说明**　M3（含 M3-Step1 与 M3-Step2）已于 2026-12-27 04:44 PST 由 RH 架构负责人正式验收签收。一期核心内核（M0–M3）全部完成。以下为签收时的验收结果。
>
> - `cargo test --workspace` 276/276 通过（0 失败）。
> - `cargo clippy --workspace --all-targets -- -D warnings` 0 警告。
> - `cargo fmt --all -- --check` 0 格式差异。
> - 44,253 行 Rust（含 `examples/`）。

### M3-Step1（已签收）

- **Watermark Alignment（水位线对齐）**　[水位线对齐协调器和控制器](../../crates/flink-streaming-runtime/src/watermark_alignment.rs)根据组内活跃来源的最小水位线和允许的偏差，确定需要暂停或恢复读取的分片。
- **Savepoint 独立持久化与 Rescale 契约**　[保存点](../../crates/flink-state/src/checkpoint_store/savepoint.rs)按目录独立读写，不参与普通检查点的淘汰。[状态重分配接口](../../crates/flink-state/src/rescale.rs)在最大并行度不变的前提下，按目标并行度重新分配键控状态和算子状态。
- **Unaligned Checkpoint 在途缓冲快照接口**　[TCP Shuffle](../../crates/flink-network/src/tcp/environment.rs) 可以按逻辑通道收集输入和输出队列中的在途数据缓冲区，并在重新部署后恢复。
- **与 Java Flink 2.0.0 的基准对比脚手架**　[基准脚本](../../tools/run_m3_benchmark.sh)逐词核对 WordCount 结果，并测量两种 Rust-Flink 状态后端的 KeyedState 工作负载。详见[原始报告](../../tools/m3_baseline_report.md)和[测量口径](../ops/benchmarks/flink-2.0-baseline.md)。

> **签收说明**　M3-Step1 已签收（2026-12-27 04:21 PST）。以下为签收时的验收结果。
>
> - `cargo test --workspace` 242/242 通过（0 失败）。
> - `cargo clippy --workspace --all-targets -- -D warnings` 0 警告。
> - `cargo fmt --all -- --check` 0 差异。
> - 38,883 行 Rust（含 `examples/`）。

## M2（已签收 — 分布式集群与故障恢复）

M2 支持分布式多进程集群。常驻的 JobManager 和 TaskManager 通过 TCP RPC 协调并行计数作业。TCP Shuffle 采用基于 Credit 的反压，`FsCompletedCheckpointStore` 支持崩溃恢复。

[`m2_distributed_failover.rs`](../../crates/flink-it/tests/m2_distributed_failover.rs) 验证了 `SIGKILL` 后的 Exactly-Once 故障恢复。一个 TaskManager 被强制终止后，另一个 TaskManager 从最近一次已完成的对齐检查点恢复并重放未提交的记录。每条记录在最终的按键求和结果中只计入一次。

> **签收说明**　M2 已于 2026-12-27 03:48 PST 由 RH架构负责人全库验收签收。签收时，14 个 crate 共有 35,616 行 Rust 代码。
>
> - `cargo test --workspace` 212/212 通过，0 失败（含 `m2_distributed_failover.rs` 3/3、`m2_tcp_credit_and_rocksdb.rs`、`m2_rpc_and_checkpoint_store.rs`、`m1_golden.rs`）。
> - `cargo clippy --workspace --all-targets -- -D warnings` 0 警告。
> - `cargo fmt --all -- --check` 0 格式差异。

### TCP 通信与异常断连快速失败

| 组件 | 功能 | 异常断连时的行为 |
| --- | --- | --- |
| [`flink-rpc`](../../crates/flink-rpc/src/tcp/mod.rs) | `TcpRpcService` 提供 TCP RPC 服务。`TcpRpcGateway` 在一条连接上复用多个请求，`FencedTcpRpcGateway` 在握手和每次调用时携带令牌。 | 对端在响应完成前断开连接时，在途和排队中的调用快速失败，等待队列容量的调用方也会被唤醒。见[断连测试](../../crates/flink-rpc/src/tests/tcp.rs)。 |
| [`flink-network` 的 `tcp` 模块](../../crates/flink-network/src/tcp/mod.rs) | `TcpShuffleEnvironment` 按子分区管理连接和 Credit。`RemoteInputChannel` 收到的数据缓冲区在最后一个引用释放时归还 Credit。Credit 耗尽时，生产者暂停发送数据缓冲区。 | 上游在 `EndOfPartition` 前异常断连时，输入门被唤醒并返回网络错误。下游断连时，即使 Credit 为零，生产者也能释放子分区视图。见[断连测试](../../crates/flink-network/src/tests/tcp.rs)。 |

### 已完成检查点的存储与崩溃恢复

`flink-state` 的 [`FsCompletedCheckpointStore`](../../crates/flink-state/src/checkpoint_store.rs) 为每个作业维护一组已完成的检查点。它先发布 `chk-<id>/_metadata`，再更新记录保留 ID 的 `_index`。重新打开本地存储时，恢复流程会同时核对目录和索引。

| 崩溃后留下的文件 | 恢复行为 |
| --- | --- |
| 未写完的 `.tmp` 文件 | 不作为已完成的检查点读取。扫描时清理残留临时文件，跳过当前进程仍在写入的临时文件。 |
| 最新检查点的 `_metadata` 损坏或缺失 | 跳过该项，回退到上一个仍保留且元数据完整的检查点。没有有效条目时，`latest_checkpoint` 返回 `None`。 |
| `_index` 损坏 | 扫描本地检查点目录，根据校验通过且作业 ID、检查点 ID 匹配的元数据重建索引。 |

例如，[崩溃恢复测试](../../crates/flink-state/tests/checkpoint_store.rs)保留检查点 1 和 2，再写入残缺的 `chk-3/_metadata` 并截断 `_index`。重新打开存储后，预期最新可用的检查点仍为 2，索引已修复，残留临时文件已清理。

### 常驻进程与分布式控制面

[`flink-cluster`](../../crates/flink-cluster/src/lib.rs) 的两个进程入口默认完成 M0 引导后退出。指定 `--serve` 或在 TOML 中设置 `cluster.serve = true` 可启动常驻 TCP RPC 服务。配置 `checkpoint.dir` 时，JobManager 为每个作业创建 `FsCompletedCheckpointStore`，否则使用内存中的 `StandaloneCompletedCheckpointStore`。两种存储均最多保留 2 个已完成的检查点。

M2-Step4 的 [`flink-runtime-control::distributed`](../../crates/flink-runtime-control/src/distributed.rs) 模块已公开导出，常驻进程通过它完成以下操作。

1. **注册与分配资源**　`DistributedTaskExecutor` 通过 `ClusterLeaders` 提供的端点向 `DistributedResourceManager` 注册并发送心跳。资源管理器跟踪可用槽位并检测心跳超时。
2. **提交与部署**　`DistributedClusterClient` 提交 `DistributedJobSpec`。`DistributedJobMaster` 申请槽位，通过实现了 `TaskExecutorGateway` 的私有类型 `TcpTaskExecutorGateway` 向远端执行器部署计数任务。
3. **检查点与恢复**　客户端可手动触发检查点并查询 `DistributedJobReport`。执行器失联后，JobMaster 中止进行中的检查点。若有足够的空闲槽位和已完成的检查点，受影响的子任务可从保存的计数位置和累计值继续运行。

> **注意：** 当前提交接口仅支持并行计数作业，不能直接提交任意 `JobGraph`。M2 签收时没有 REST 监听或作业提交 CLI。Rust 调用示例见[分布式控制面测试](../../crates/flink-runtime-control/src/tests/distributed.rs)。

### 多进程、故障恢复与混沌测试

`flink-it` 提供 `ProcessClusterHarness` 和 `ChaosHarness`，用于管理子进程和安装故障注入器。以下测试分别覆盖进程引导、通信、存储和故障恢复。

| 测试文件 | 覆盖场景 |
| --- | --- |
| [`m2_process_smoke.rs`](../../crates/flink-it/tests/m2_process_smoke.rs) | 两个集群二进制读取 TOML、记录引导消息后退出，以及 Unix 下强制终止和回收子进程。 |
| [`m2_rpc_and_checkpoint_store.rs`](../../crates/flink-it/tests/m2_rpc_and_checkpoint_store.rs) | TCP RPC 调用复用、错误传播、过期令牌拒绝、检查点淘汰和重启后的状态恢复。 |
| [`m2_tcp_credit_and_rocksdb.rs`](../../crates/flink-it/tests/m2_tcp_credit_and_rocksdb.rs) | Credit 耗尽与归还、记录顺序、SST 复用与清理、乱序确认和检查点被拒后的恢复。 |
| [`m2_distributed_failover.rs`](../../crates/flink-it/tests/m2_distributed_failover.rs) | 在 Unix 上用测试程序的三个子进程模拟一个 JobManager 和两个 TaskManager。向一个工作进程发送 `SIGKILL`，检查未提交记录的重放，以及对齐过程中中止第二个检查点后从第一个检查点恢复。 |

多进程恢复测试使用数据源和按键求和任务，直接在测试程序中组装执行图和 TCP Shuffle。常驻服务的并行计数作业与该测试使用不同的执行路径。

## M1（已签收 — 单机内核）

M1 在单个进程内实现作业调度、流任务执行、事件时间处理和状态恢复。

| 能力 | 主要变更 |
| --- | --- |
| 本地调度 | [`LocalExecutionScheduler`](../../crates/flink-runtime-control/src/local.rs) 从 `JobGraph` 构建执行图，在调用线程上协作调度数据源、单输入任务和输出端，支持按键分区。 |
| 任务与邮箱 | [`OneInputStreamTask`](../../crates/flink-streaming-runtime/src/task.rs) 通过 `MailboxProcessor` 处理输入、控制邮件和异步回调，支持状态初始化、快照与取消。 |
| 水位线与窗口 | `StatusWatermarkValve` 合并活跃通道的水位线，处理空闲通道重新对齐。[`WindowOperator`](../../crates/flink-streaming-runtime/src/window.rs) 支持滚动和滑动事件时间窗口。 |
| 检查点屏障 | [`SingleCheckpointBarrierHandler`](../../crates/flink-streaming-runtime/src/barrier.rs) 跟踪各输入通道的屏障，对齐期间暂停已收到屏障的通道，对齐后触发快照并恢复消费。 |
| 状态后端 | `HashMapStateBackend` 提供堆内键控状态，`RocksDBStateBackend` 提供纯 Rust 内嵌存储，`ForStStateBackend` 提供本地异步键控状态。三种后端均有快照和恢复路径。 |
| 异步状态调度 | [`AsyncExecutionController`](../../crates/flink-streaming-runtime/src/async_execution.rs)（AEC）协调同键互斥、请求批处理和处理阶段的完成顺序。`AsyncStateDriver` 将回调交回任务邮箱。 |

### 与 Apache Flink 2.0.0 的结果对照

Rust 侧的 [`m1_golden`](../../crates/flink-it/tests/m1_golden.rs) 使用 [WordCount 输入](../../tools/wordcount_golden_input.txt)和[期望词频](../../tools/wordcount_golden_expected.tsv)核对流式更新和批式最终计数。原版对照脚本 [`tools/run_flink2_oracle.sh`](../../tools/run_flink2_oracle.sh) 校验 Flink 版本后，以并行度 1 在本地分别运行 `BATCH` 和 `STREAMING` 模式的 WordCount，使用同一组文件比对结果。

`m1_golden` 还检查水位线、窗口、定时器以及调整并行度后的状态恢复。这些场景使用 Rust 侧的固定样例，原版对照脚本只运行 WordCount。

## M0（已签收 — 架构契约与 14 个 crate 骨架）

M0 以 Apache Flink `release-2.0.0` 为基线，对应提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。M0 签收时，根目录的 [`Cargo.toml`](../../Cargo.toml) 定义了 14 个工作区成员。[`docs/M0-ARCHITECTURE.md`](../M0-ARCHITECTURE.md) 记录源码映射、跨模块契约和分期路线图。

| 基础能力 | 契约与实现 |
| --- | --- |
| [键组分配](../../crates/flink-core/src/key_group.rs) | `JavaHashCode` 提供与 Java 类型对应的哈希值。`KeyGroupRangeAssignment` 通过 `murmur_hash` 计算键组，按闭区间 `KeyGroupRange` 分配给并行子任务。 |
| [序列化器](../../crates/flink-core/src/serialization.rs) | `IntSerializer` 和 `LongSerializer` 使用大端序，`BytesSerializer` 写入长度前缀，`StringSerializer` 对 UTF-16 码元作变长编码。 |
| [引用计数缓冲区](../../crates/flink-core/src/memory.rs) | `Buffer` 的克隆和切片共享同一个 `MemorySegment`。最后一个引用释放后，`BufferRecycler` 回收完整内存段。 |

更多内容见[文档首页](../README.md)和 [Rust-Flink 架构](../concepts/flink-architecture.md)。
