# Apache Flink 2.0.0 兼容性与进度矩阵

本页以 Apache Flink `release-2.0.0`（提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`）为基线，按 [M0 工程基线](../M0-ARCHITECTURE.md)的三期路线图和后续里程碑列出各模块的实现进度。可以按 Rust crate 查找对应的 Flink 模块，也可以按能力核对当前的使用限制。

**[M13 全仓正式签收](../release-notes/changelog.md#m132026-12-28-正式签收)（2026-12-28）**。[工作区矩阵](../README.md#工作区矩阵51-个-crate)覆盖 **51 个 crate**，`crates/` 下有 **926 个 `.rs` 文件、225,256 LOC**。[全工作区门禁](flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)共 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。

在 [M12 的 42 个 crate](../README.md#工作区矩阵42-个-crate) 基础上，M13 签收了 [9 个新增 crate](#m13-新增-crate) 和 `flink-connectors` 中的 [4 类扩展连接器](#m13-扩展连接器)。离线状态处理、可查询状态、外部资源和发行工具见 [M12 矩阵](#m12-状态处理外部资源与发行工具)。

集群协议和作业入口见 [M8 矩阵](#m8-集群部署与作业提交)，控制面、数据交换与状态恢复见 [M9 矩阵](#m9-控制面数据交换与状态恢复)，流式 Join、目录与作业管理见 [M10 矩阵](#m10-流式-join目录与作业管理)。指标报告、原生 YARN 直连、WebHDFS HTTPS 与 PyFlink 运行时见 [M11 矩阵](#m11-指标报告原生-yarn-直连webhdfs-https-与-pyflink-运行时)。

## 状态说明

| 状态 | 含义 |
| --- | --- |
| 已实现 | 工作区提供了该行所述能力的具体实现。 |
| 部分实现 | 已有部分行为可用，或具体实现仅用于测试。差距列说明适用范围。 |
| 仅 Trait 占位 | 已定义 Rust Trait，工作区中没有对应的实现类型。 |
| 开发中 | 代码正在合入，尚不能作为完整能力使用。 |
| M4-Step1 已签收 | RH 架构负责人已于 2026-12-27 05:18 PST 签收二期首批 6 个 crate 及相关集成测试。 |
| M4-Step2 已签收 | RH 架构负责人已于 2026-12-27 约 05:46 PST 签收连接器、CEP、状态物化与日志恢复、JobManager 与 Web UI 集成及相关测试。 |
| M5-Step1 已签收 | RH 架构负责人于 2026-12-27 约 06:28 PST 正式签收 M5-Step1，二期（M4 + M5）全量收官。 |
| M6-Step1 已签收 | RH 架构负责人于 2026-12-27 正式签收三期首批 6 个新增 crate 及相关测试。 |
| M6-Step2 正式签收 | RH 架构负责人于 2026-12-27 签收 SQL Gateway、Python UDF 桥接、模型推理和 4 项端到端验收测试。 |
| M7-Step1 正式签收 | 2026-12-27 正式签收远端文件系统、检查点与保存点存储、Source V2 和 Sink V2 回调契约、四种新增格式以及动态表与格式工厂接口。 |
| M7 全阶段正式签收 | 2026-12-27 签收 M7-Step1 和 M7-Step2，涵盖远端存储、六种格式的 SQL 绑定、动态表读写、Source V2 快照、Sink V2 两阶段提交与端到端测试。 |
| M8 全阶段正式签收 | 已签收 YARN 与 Kubernetes 真实集群协议、通用 `JobGraph` 应用入口、REST 提交及四种 CLI 部署命令。协议测试使用本地 Mock 服务。 |
| M9 全阶段正式签收 | 已签收持久化 Blob、主动心跳与超时摘除、网络压缩、批处理 Shuffle、非对齐检查点通道状态、可溢写堆及 RocksDB / ForSt 配置与快照改进。 |
| M10 全量正式签收 | 已签收四类流式 Join、HiveCatalog、SQL 客户端与 JDBC 风格驱动、DataStream V2 和 CEP 的分布式作业图、Web UI 及完整的 `flink run` 提交流程。 |
| M11 全量正式签收 | 所列能力已随 M11 全量里程碑正式签收。签收范围以该行所列的实现范围与差距为准。 |
| M12 已签收 | 离线状态处理、可查询状态、外部资源、发行版打包与工程脚手架均通过单 crate 复核、跨模块验收及全工作区门禁。 |
| M13 已签收 | 新增测试工具、架构检查、文档生成、示例、演练、专项测试及扩展连接器均通过全仓门禁。依赖分层和 `snake_case` 命名检查 0 违规，`flink-docs --verify-repo` 0 drift。 |
| 规划中 | 已列入后续路线图，当前工作区尚未提供该项能力。 |

> **注意：** 状态只适用于所在行描述的能力。例如，键组分配与基线样例一致，并不能据此推断 Rust-Flink 可以直接加入 Java 集群、读取其检查点或运行其作业包。

## 一期（M0–M3）内核与执行引擎

同一个 crate 可以对应多个 Flink 模块，同一模块的不同能力也可能处于不同阶段。下表中的包路径以 `org/apache/flink/` 为起点。

### 基础服务

| Rust crate | Apache Flink 2.0.0 模块 | 状态 | 事实说明与差距 |
| --- | --- | --- | --- |
| `rh-common-error` | `flink-core` 的 `util`、`flink-runtime` 的 `runtime/checkpoint` | 已实现 | `RhError`、`ErrorCode` 和 `Result<T>` 统一表示跨组件错误，保留原始 I/O 错误来源。 |
| `rh-common-config` | `flink-core` 的 `configuration` | 部分实现 | `Configuration` 加载 TOML，展开点分键，区分缺失值和解析错误。尚未覆盖 Flink 的完整配置项。 |
| `rh-common-telemetry` | `flink-metrics/flink-metrics-core` 的 `metrics`、`flink-runtime` 的 `runtime/metrics` | 已实现 | 支持 tracing 日志初始化、基于 `AtomicI64` 的 `Counter` 和由函数提供读数的 `Gauge`。 |
| `rh-common-telemetry` | `flink-metrics/flink-metrics-core`、`flink-runtime` 的 `runtime/metrics` | 部分实现 | [`flink-metrics`](../internals/crates-reference.md#flink-metrics) 中的 `MetricsRegistry` 实现了 `MetricRegistry`。`Histogram` 的 HDR、TDigest 和滑动窗口实现见 [M11 直方图](../ops/metrics.md#生产级直方图m11)。 |
| `rh-common-fs` | `flink-core` 的 `core/fs`、`core/fs/local` | 已实现 | `LocalFileSystem` 支持本地路径、绝对 `file://` 路径、流式读写和原子替换。远端文件系统见 [M7](#m7-生产落地核心)。 |

### 内核与通信

| Rust crate | Apache Flink 2.0.0 模块 | 状态 | 事实说明与差距 |
| --- | --- | --- | --- |
| `flink-core` | `flink-core` 的 `api/common`、`util`，`flink-runtime` 的 `runtime/jobgraph`、`runtime/executiongraph`、`runtime/state` | 已实现 | 作业、算子和执行尝试有独立标识。`JavaHashCode` 与 `murmur_hash` 决定键组，`KeyGroupRange` 使用闭区间。并行度范围为 `1..=32768`。 |
| `flink-core` | `flink-core` 的 `api/common/typeutils`、`types` | 已实现 | `IntSerializer`、`LongSerializer` 使用大端序，`BytesSerializer` 写入长度前缀，`StringSerializer` 对 UTF-16 码元作变长编码。 |
| `flink-core` | `flink-core` 的 `core/memory`、`flink-runtime` 的 `runtime/io/network/buffer` | 已实现 | `Buffer` 的切片共享底层内存段，最后一个引用释放时回收完整段。 |
| `flink-core` | `flink-core-api`、`flink-core` 的 `api/common/state` 和 `api/common/state/v2` | 部分实现 | V1、V2 描述符分开定义，提供 `StateFuture` 和 `StateIterator`。描述符可记录 TTL，当前后端未按 TTL 自动清理状态。 |
| `flink-rpc` | `flink-rpc/flink-rpc-core` 的 `runtime/rpc` | 已实现 | `LocalRpcService` 管理端点和类型化网关，支持主线程派发、生命周期回调和 fencing token 校验。 |
| `flink-rpc` | `flink-rpc/flink-rpc-core` 的 `runtime/rpc` | 部分实现 | `TcpRpcService` 采用自有字节协议，以大端 `u32` 标记帧体长度，上限 8 MiB。每个网关最多有 64 个在途请求，握手和调用均校验令牌。未提供 Java RPC 传输适配。 |
| `flink-rpc` | `flink-runtime` 的 `runtime/heartbeat` | 已实现 | `DefaultHeartbeatManager` 被动记录心跳并答复请求。主动探测由 [M9 控制面](#m9-控制面数据交换与状态恢复)实现，与 M8 的 YARN AMRM 后台心跳相互独立。 |
| `flink-network` | `flink-runtime` 的 `runtime/io/network/buffer` | 已实现 | `DefaultNetworkBufferPool` 和 `LocalBufferPool` 支持内存段预留、容量调整、回收与可用性通知。 |
| `flink-network` | `flink-runtime` 的 `runtime/io/network/partition`、`runtime/shuffle` | 已实现 | `PipelinedResultPartition`、`LocalShuffleEnvironment` 和 `SingleInputGate` 支持本地流水线交换，允许输入门等待生产者注册。 |
| `flink-network` | `flink-runtime` 的 `runtime/shuffle`、`runtime/io/network/partition/consumer` | 部分实现 | `TcpShuffleEnvironment` 与 `RemoteInputChannel` 按子分区维护连接和 Credit 窗口。部署时需要可解析的生产者地址，仅接受流水线分区。 |
| `flink-network` | `flink-runtime` 的 `streaming/runtime/streamrecord`、`runtime/io/network/api` | 部分实现 | 编解码器覆盖记录、水位线、延迟标记和屏障等事件。独立的[缓冲区压缩](../ops/batch/batch_shuffle.md#缓冲区压缩)支持 LZ4 / Zstd，已随 M9 签收。 |
| `flink-network` | `flink-runtime` 的 `runtime/blob` | 部分实现 | `InMemoryBlobService` 按作业隔离数据，关闭服务时清空。[M9 持久化 Blob 服务](#m9-控制面数据交换与状态恢复)由 `flink-runtime-control` 提供。 |

### 状态后端与检查点存储

| Rust crate | Apache Flink 2.0.0 模块 | 状态 | 事实说明与差距 |
| --- | --- | --- | --- |
| `flink-state` | `flink-runtime` 的 `runtime/state`、`flink-core` 的 `api/common/state` | 已实现 | `HashMapStateBackend` 支持值、列表、映射、归约和聚合状态。`DefaultOperatorStateBackend` 提供列表、联合列表和广播状态。 |
| `flink-state` | `flink-runtime` 的 `runtime/state`、`runtime/checkpoint` | 已实现 | `SnapshotStrategy` 将快照分为同步准备资源和异步写出两个阶段。恢复时按 `OperatorID` 查找托管键控状态，再按键组范围取交集。 |
| `flink-state` | `flink-runtime` 的 `runtime/state/filesystem`、`runtime/checkpoint` | 已实现 | `FsCheckpointStorageAccess` 管理检查点路径与输出流。`FsCompletedCheckpointStore` 写入元数据和索引，支持保留、清理和重新打开时恢复。 |
| `flink-state` | `flink-runtime` 的 `runtime/state`、`runtime/checkpoint` | 已实现（M3 已签收） | [保存点](../ops/state/savepoints.md)独立持久化，不参与普通检查点的淘汰。`rescale_operator_states` 在最大并行度不变时重新分配状态。含在途通道状态的算子不能改变并行度。 |
| `flink-state` | `flink-runtime` 的 `runtime/memory`、`runtime/asyncprocessing` | 已实现 | `MemoryManager` 按共享资源预留和归还内存。状态请求通过一次性通道返回结果，支持按键排队和按 epoch 跟踪完成顺序。 |
| `flink-network`、`flink-state`、`flink-streaming-runtime` | `flink-runtime` 的 `runtime/checkpoint/channel` | 已实现（M9 已签收） | [`channel` 模块](../../crates/flink-streaming-runtime/src/channel/mod.rs)实现 `flink_network::ChannelStatePersister` 和 `flink_state::ChannelStateWriter`，按输入通道和输出子分区生成句柄并恢复在途数据。 |
| `flink-network` | `flink-runtime` 的 `runtime/checkpoint/channel` | 部分实现 | [`TcpInflightBuffers`](../../crates/flink-network/src/tcp/inflight.rs) 提供确定性二进制编解码和 CRC32 校验。[端到端测试](../../crates/flink-it/tests/m3_unaligned_and_savepoint.rs)显式保存并回放反压下的 TCP 输入和输出队列。 |
| `flink-state-rocksdb` | `flink-state-backends/flink-statebackend-rocksdb` 的 `state/rocksdb` | 部分实现 | `RocksDBStateBackend` 采用纯 Rust 内嵌 SST 和 manifest，支持全量快照、增量快照及已确认文件复用。`restore_savepoint_shard` 支持按重分配后的键组恢复保存点。`rocksdb-native` 是空的占位 feature，未接入原生 RocksDB。 |
| `flink-state-forst` | `flink-state-backends/flink-statebackend-forst` 的 `state/forst`、`state/forst/fs` | 部分实现 | `ForStStateBackend` 提供本地 V2 异步状态、请求分类与批处理、全量和增量快照。`restore_savepoint_shard` 支持按重分配后的键组恢复保存点。`ForStStorage` 的远端路径由调用方提供的 `rh_common_fs::FileSystem` 访问，未自动接入 `FileSystemRegistry`。 |

### 控制面与流执行

| Rust crate | Apache Flink 2.0.0 模块 | 状态 | 事实说明与差距 |
| --- | --- | --- | --- |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/jobgraph`、`runtime/executiongraph`、`flink-core` 的 `api/common/JobStatus.java` | 已实现 | `JobGraph` 展开为 `DefaultExecutionGraph`，记录并行子任务、分区、执行尝试和状态迁移。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/scheduler/strategy`、`runtime/deployment` | 部分实现 | `LocalExecutionScheduler` 在调用线程上调度数据源、单输入任务和输出端，支持轮询、广播和按键分区。此路径不分配集群任务槽。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/executiongraph/failover` | 已实现 | `RestartPipelinedRegionFailoverStrategy` 根据流水线区域、下游依赖和上游分区可用性计算重启集合。实际重启由调用方驱动。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/checkpoint` | 已实现 | `DefaultCheckpointCoordinator` 支持周期触发、并发限制、乱序确认、超时和中止。M9 新增[非对齐模式和对齐超时切换](../deployment/config.md#检查点对齐方式)。协调器与 `DistributedClusterClient` 通过 `trigger_savepoint` 和 `stop_with_savepoint` 协调保存点。分布式计数作业手动触发[检查点](../ops/state/checkpoints.md)，可使用内存或文件系统存储。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/jobmaster`、`runtime/resourcemanager`、`runtime/dispatcher` | 仅 Trait 占位 | `JobMasterGateway`、`ResourceManagerGateway`、`DispatcherGateway` 尚无实现类型。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/taskexecutor` | 部分实现 | [`TcpTaskExecutorGateway`](../../crates/flink-runtime-control/src/distributed.rs) 是 `TaskExecutorGateway` 的私有实现，通过 TCP RPC 部署和取消计数任务，触发、确认或中止检查点。`request_slot` 只校验已分配的槽位和分配 ID，`update_partitions` 拒绝非空分区列表。 |
| `flink-runtime-control` | `flink-runtime` 的 `runtime/highavailability`、`runtime/leaderelection`、`runtime/leaderretrieval` | 仅 Trait 占位 | `LeaderElection`、`LeaderElectionService`、`LeaderRetrievalService` 尚无实现类型。 |
| `flink-runtime-control` | `flink-runtime` 的分布式调度与部署 | 已实现（M2 已签收） | [`distributed` 模块](../../crates/flink-runtime-control/src/distributed.rs)支持执行器注册与心跳超时检测、任务槽分配、远程部署、状态查询和故障后从检查点重新部署受影响的子任务。`submit_job` 只接收 `DistributedJobSpec` 描述的并行计数作业，JSON 作业图由 [M8 集群入口](#m8-集群部署与作业提交)解析。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `streaming/runtime/tasks`、`streaming/runtime/tasks/mailbox` | 已实现 | `MailboxProcessor` 按优先级执行邮件，`OneInputStreamTask` 支持状态初始化、输入处理、异步快照、取消和清理。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `streaming/api/operators`、`streaming/runtime/tasks` | 部分实现 | 已有单输入算子和测试工具。[表运行时的三种双输入 Join 算子](../../crates/flink-table-runtime/src/operators/join/mod.rs)实现了 `TwoInputStreamOperator`。M10 支持在 DataStream 编译时合并兼容的单输入算子，尚未自动组装双输入算子链。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `streaming/runtime/watermarkstatus`、`streaming/runtime/operators/windowing` | 已实现 | `StatusWatermarkValve` 处理空闲通道和重新对齐，`WindowOperator` 支持滚动、滑动事件时间窗口以及允许迟到时间。`WatermarkAlignmentCoordinator` 和 `WatermarkAlignmentController` 根据组内水位线偏差控制分片的暂停与恢复。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `streaming/api/operators`、`streaming/runtime/tasks` | 部分实现 | `DefaultKeyedProcessOperator` 支持按键状态、事件时间与处理时间定时器。任务使用手动推进的 `TestProcessingTimeService`。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `runtime/asyncprocessing` | 已实现 | `AsyncExecutionController` 通过 `KeyAccountingUnit`、`EpochManager` 协调同键互斥和 epoch 顺序，`AsyncStateDriver` 将异步回调交回邮箱。 |
| `flink-streaming-runtime` | `flink-runtime` 的 `streaming/runtime/io/checkpointing` | 已实现（M9 已签收） | `SingleCheckpointBarrierHandler` 处理对齐、非对齐、超时切换与取消。`OneInputStreamTask` 可在多条物理输入通道上记录和回放在途数据。 |

### 集群入口与集成测试

| Rust crate | Apache Flink 2.0.0 模块 | 状态 | 事实说明与差距 |
| --- | --- | --- | --- |
| `flink-cluster` | `flink-runtime` 的 `runtime/entrypoint`、`runtime/taskexecutor` | 部分实现 | [`flink-jobmanager` 和 `flink-taskmanager`](../deployment/resource-providers/standalone/overview.md) 默认以 M0 bootstrap 模式记录 `Flink M0 bootstrap complete` 后退出。指定 `--serve` 或设置 `cluster.serve = true` 可启动常驻 TCP RPC 服务。可选的 TOML 路径与 `--serve` 顺序任意。日志过滤依次取 `RUST_LOG`、`log.level`、`info`。 |
| `flink-cluster` | `flink-runtime` 的 `runtime/messages/webmonitor`、`runtime/rest/messages/checkpoints`、`runtime/io/network/buffer` | M5-Step1 已签收 | 提供 `JobOverview`、`CheckpointStats`、`BufferPoolStats`。常驻 JobManager 通过 [`RestServer`](../../crates/flink-cluster/src/rest.rs) 直连 `flink-runtime-web`，提供 REST API v1 和 Web UI。作业图提交与原生 YARN AM 见 [M8](#m8-集群部署与作业提交)。 |
| `flink-it` | `flink-test-utils-parent/flink-test-utils`、`flink-tests` | 已实现 | `ProcessClusterHarness` 管理测试进程，`ChaosHarness` 安装故障注入器。测试覆盖 WordCount、窗口、TCP Credit、检查点恢复及 Unix 多进程故障场景。 |
| `flink-it` | `flink-runtime` 的 `runtime/minicluster` | 仅 Trait 占位 | `IntegrationHarness` 尚无实现类型。多进程故障测试启动的是测试程序自身的多个实例。 |

## 二期（M4–M5）状态扩展、存储与部署

二期 M4-Step1、M4-Step2 和 M5-Step1 均已正式签收。下表保留二期交付记录，部署客户端、集群入口与作业提交见 [M8 集群部署与作业提交](#m8-集群部署与作业提交)和 [M10 流式 Join、目录与作业管理](#m10-流式-join目录与作业管理)。这些模块的依赖和公开接口见[模块与接口参考](../internals/crates-reference.md)。

| 模块 | 状态 | 实现范围与差距 |
| --- | --- | --- |
| `flink-dstl` | M4-Step1、M4-Step2 已签收 | `FsStateChangelogWriter` 按序号追加变更，按检查点引用回收整段日志。`FsStateChangelogReader` 校验 CRC32，仅允许修复整个日志末段的撕裂尾部。当前只支持本地路径或本地 `file://` URI。 |
| `flink-statebackend-changelog` | M4-Step1、M4-Step2 已签收 | [Changelog 状态后端](../ops/state/changelog.md)支持按变更条数或时间间隔触发物化，恢复时先加载基线再重放日志。RocksDB 与 ForSt 支持持久化物化，ForSt 通过 `AsyncStateBackendAdapter` 适配。 |
| `flink-filesystems` | M4-Step1 已签收（2026-12-27 05:18 PST） | `FileSystemRegistry` 默认仅注册 `file://` 和 `mem://`，支持通过 `FileSystemFactory` 扩展。内置远端实现的注册方式见[远端文件系统](../deployment/filesystems/overview.md#远端文件系统)。 |
| `flink-formats` | M4-Step1 已签收（2026-12-27 05:18 PST） | `JsonFormat` 和 `CsvFormat` 实现 `DeserializationSchema` 与 `SerializationSchema`。CSV 可配置表头、分隔符和空值表示。其他格式见 [M7](#m7-生产落地核心)。 |
| `flink-runtime-web` | M4-Step1、M4-Step2、M5-Step1 已签收 | `WebMonitorServer` 提供 [REST API v1](../deployment/cli.md#rest-api-v1) 和 Web UI。常驻 JobManager 使用 `DistributedBackend` 处理[取消请求](../deployment/cli.md#取消请求)。 |
| `flink-runtime-control`、`flink-cluster` | M5-Step1 已签收 | `flink-cluster` 已移除 `#[path]` 临时复用代码，[直接依赖 `flink-runtime-web`](../../crates/flink-cluster/Cargo.toml)。原生 `cancel_job` RPC 使作业进入 `JobStatus::Canceled` 并释放任务槽（Slot），不创建保存点。 |
| `flink-clients` | M4-Step1 已签收（2026-12-27 05:18 PST） | `RestClusterClient` 提供集群和作业查询、保存点及取消操作。M4-Step1 交付 `list`、`savepoint` 和 `cancel`。[M8](#m8-集群部署与作业提交) 新增 `run` 与四种部署命令。 |
| `flink-connectors` | M4-Step2 已签收 | Source V2 / Sink V2 提供[文件连接器](../connectors/datastream/file.md)与 `SocketTextSource`。`FileSource` 支持有界分片与偏移恢复，`FileSink` 支持两阶段提交。TCP 可重连，无法按记录位置重放。检查点回调与流执行运行时的接入进度见 [M7](#m7-生产落地核心)。 |
| `flink-libraries` | M4-Step2 已签收 | [复杂事件处理（CEP）](../libs/cep.md)提供 `Pattern`、`Nfa`、有序和按键匹配、乱序缓冲、超时侧输出及快照恢复。M10 新增[分布式作业图编译](../libs/cep.md#编译为分布式-jobgraph)。 |
| `flink-it` | M4-Step2 已签收 | [`m4_changelog_and_web_cli.rs`](../../crates/flink-it/tests/m4_changelog_and_web_cli.rs) 覆盖进程终止后的日志恢复、Web UI 和 CLI 交互，以及 JSON 与 CSV 文件读写。 |
| `flink-container` | M5-Step1 已签收 | [`StandaloneSessionClusterEntryPoint` 和 `StandaloneApplicationClusterEntryPoint`](../deployment/resource-providers/standalone/docker.md) 提供会话与应用入口。[M8](#m8-集群部署与作业提交) 扩展到多顶点作业图。 |
| `flink-kubernetes` | M5-Step1 已签收 | [`KubernetesClusterDescriptor`](../deployment/resource-providers/native_kubernetes.md#部署模式与生命周期) 构建并提交资源清单，`KubernetesResourceManagerDriver` 管理 TaskManager Pod。`InMemoryKubernetesClient` 可用于本地测试，访问 API Server 见 [M8](#m8-集群部署与作业提交)。 |
| `flink-yarn` | M5-Step1 已签收 | [`YarnClusterDescriptor`](../deployment/resource-providers/yarn.md#部署模式与集群管理) 暂存文件并通过 `YarnClient` 提交应用。`YarnResourceManagerDriver` 申请容器并启动 TaskManager。HTTP 客户端与原生部署见 [M8](#m8-集群部署与作业提交)。 |
| `flink-it` | M5-Step1 已签收 | [`m5_connectors_and_cep_e2e.rs`](../../crates/flink-it/tests/m5_connectors_and_cep_e2e.rs) 由测试代码协调文件源、CEP 和文件提交的恢复，并验证 Socket 输入的乱序处理与超时侧输出。 |
| `flink-it` | M5-Step1 已签收 | [`m5_deploy_and_cancel_e2e.rs`](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs) 验证入口探针、RPC 和 REST 取消后的槽位复用、Kubernetes 故障恢复与 HA 清理，以及 YARN 文件暂存、容器扩缩和失败上限。 |

## 三期（M6）上层计算与多语言支持

M6-Step1 和 M6-Step2 均已正式签收。下表按职责对照 Apache Flink 2.0.0 的模块或接口。开发指南见 [Table API 与 SQL 概览](../dev/table/overview.md)、[DataStream API V2 概览](../dev/datastream-v2/overview.md)和[指标系统与 Reporter](../ops/metrics.md)。

| Rust crate | 状态 | Apache Flink 2.0.0 对应模块或接口 | 实现范围与差距 |
| --- | --- | --- | --- |
| `flink-table-common` | M6-Step1 已签收 | `flink-table/flink-table-common` | [公共类型与目录接口](../internals/crates-reference.md#flink-table-common)涵盖表结构、四种变更行和异步 `Catalog`。`LogicalType` 可描述 `Decimal`，`FieldValue` 没有独立的十进制值变体。M7-Step1 新增的[四种格式](../connectors/table/formats/overview.md#表结构与列投影)使用 `FieldValue::BigInt` 表示这类字段的非空值。 |
| `flink-table-api` | M6-Step1 已签收 | `flink-table/flink-table-api-java` | [本地有界表](../internals/crates-reference.md#flink-table-api)支持临时视图、过滤、投影、分组聚合和批量写入。内存目录保存元数据，行数据留在本地会话中。 |
| `flink-table-planner` | M6-Step1 已签收 | `flink-table` 下的 `flink-sql-parser`、`flink-table-planner` | [规划器](../internals/crates-reference.md#flink-table-planner)在 M6 支持单条 `CREATE TABLE`、单表 `SELECT` 和 `INSERT INTO` 语句的子集，支持过滤下推和列裁剪。M10 新增[流式 Join](../dev/table/joins.md) 规划。`plan_exec` 只生成物理计划，不执行作业。 |
| `flink-table-runtime` | M6-Step1 已签收 | `flink-table/flink-table-runtime` | [表运行时](../internals/crates-reference.md#flink-table-runtime)提供二进制行、键编码、过滤与投影、可撤回分组聚合和按主键物化。事件时间滚动窗口的允许迟到时间为零，已触发窗口的迟到记录会被丢弃。 |
| `flink-datastream` | M6-Step1 已签收 | `flink-datastream-api`、`flink-datastream` | [DataStream API V2](../internals/crates-reference.md#flink-datastream)支持按键状态、定时器、双输入水位线合并和 Sink V2。`execute` 在本地串行处理有界输入。要生成分布式作业图，请使用 M10 新增的 [`compile_to_job_graph`](../dev/datastream-v2/overview.md#编译为分布式-jobgraph)。 |
| `flink-metrics` | M6-Step1 已签收 | `flink-metrics` 下的 `flink-metrics-core`、`flink-metrics-prometheus` | [指标注册表与报告器](../internals/crates-reference.md#flink-metrics)支持带标签的快照、Prometheus 文本和 tracing 日志。`PrometheusReporter` 负责渲染与缓存文本。[M11 的 HTTP 导出器](../ops/metrics.md#prometheus-http-导出器m11)提供抓取端点。 |
| `flink-sql-gateway` | M6-Step2 正式签收 | `flink-table` 下的 `flink-sql-gateway-api`、`flink-sql-gateway` | [SQL Gateway](../internals/crates-reference.md#flink-sql-gateway) 提供 8 条 REST v2 路由，支持会话管理、异步执行、取消和结果分页。M6-Step2 的查询限于内存中的有界表。[M7](#m7-生产落地核心) 扩展到动态表，仍在本地执行。 |
| `flink-python` | M6-Step2 正式签收 | `flink-python` 的 `PythonFunctionRunner` | [UDF 桥接](../internals/crates-reference.md#flink-python)提供环境准备、批次管理和自定义长度前缀帧。`LocalMockPythonWorker` 仅运行已注册的 Rust 函数。M11 可通过 [Worker 进程池](../dev/python/overview.md#复用-python-worker-进程)执行 Python UDF。 |
| `flink-models` | M6-Step2 正式签收 | FLIP-437、`flink-table-common` 的 `CatalogModel`，基线无同名顶层模块 | [模型目录与推理接口](../internals/crates-reference.md#flink-models)支持行校验、同步与异步预测、批处理、重试和缓存。内置提供方为 `MockModelProvider`，外部模型服务需自行适配。 |

**M6-Step2 端到端验收测试已签收（4/4 通过）**　`flink-it` 新增的 [`m6_sql_and_datastream_e2e.rs`](../../crates/flink-it/tests/m6_sql_and_datastream_e2e.rs) 验证 SQL 分组回撤与物化、滚动窗口恢复、DataStream API V2 双输入对齐与定时器，以及跨批次的 Prometheus 指标输出。

[独立示例工程](../../examples/README.md)位于仓库根目录的 `examples/`。M13 签收的 [`flink-examples` 与 `flink-walkthroughs`](#m13-新增-crate) 是工作区成员，分别提供六个本地示例和三套演练。

## M7 生产落地核心

| Rust crate | 状态 | 实现范围与差距 |
| --- | --- | --- |
| `flink-filesystems` | M7-Step1 正式签收 | [文件系统](../deployment/filesystems/overview.md)通过 `register_hdfs` 注册 `hdfs://`（WebHDFS），通过 `register_s3` 注册 `s3://` 和 `s3a://`，通过 `register_oss` 注册 `oss://`。M7 签收时使用明文 HTTP，M11 新增 [WebHDFS HTTPS/TLS](../deployment/filesystems/hdfs.md)。S3 和 OSS 的[重命名](../deployment/filesystems/overview.md#对象存储中的目录和重命名)先复制再删除，不保证跨对象原子性。 |
| `flink-state` | M7-Step1 正式签收 | [`FsCheckpointStorage`](../deployment/filesystems/overview.md#与检查点存储集成) 先原子写入状态文件，再发布元数据，支持按 URI 恢复检查点或保存点。元数据采用 Rust-Flink 自有格式，无法直接恢复 Apache Flink 的快照。常驻 JobManager 的 `checkpoint.dir` 仍使用本地文件系统。 |
| `flink-runtime-control` | M7-Step1 正式签收 | [`OperatorCoordinator` 与 `Committer`](../internals/crates-reference.md#flink-runtime-control) 提供 Source V2 和 Sink V2 的检查点回调契约。检查点持久化后，通过 `notify_checkpoint_complete` 触发提交。 |
| `flink-formats` | M7 全阶段正式签收 | [格式](../connectors/table/formats/overview.md)支持 Parquet、ORC、Avro 和 Protobuf 的 `RowData` 编解码、`Schema` 双向转换与列投影。Parquet 和 ORC 使用[自有列式布局](../connectors/table/formats/overview.md#文件布局与兼容性)，无法与标准 Parquet 或 ORC 文件互读。 |
| `flink-formats` | M7 全阶段正式签收 | [六种 SQL 格式工厂](../connectors/table/formats/overview.md#与-sql-的集成)支持 `parquet`、`orc`、`avro`、`protobuf`、`json` 和 `csv` 的解码与编码。工厂创建的格式均只接受插入行。 |
| `flink-table-common`、`flink-table-api`、`flink-sql-gateway` | M7 全阶段正式签收 | [动态表](../connectors/table/overview.md)按建表选项查找工厂，支持本地有界扫描和写入。直接使用 `TableEnvironment` 时需显式注册工厂。[SQL Gateway 会话](../../crates/flink-sql-gateway/src/service.rs)默认注册内置格式、连接器和 `'memory'` 表工厂，未接入分布式作业提交。 |
| `flink-connectors` | M7 全阶段正式签收 | [DataGen](../connectors/table/overview.md#datagen) 只提供表源。SQL 扫描需用 `number-of-rows` 指定行数。 |
| `flink-connectors` | M7 全阶段正式签收 | [文件系统表工厂](../../crates/flink-connectors/src/file/filesystem_table_factory.rs)使用独立的 `FileSystemRegistry`，`filesystem` 默认只解析 `file://` 与 `mem://` 两种 URI 方案，普通本地路径按 `file://` 处理。 |
| `flink-connectors` | M7 全阶段正式签收 | [Kafka](../connectors/datastream/kafka.md) 支持分区位点快照和两阶段提交（2PC）。[`KafkaBroker`](../../crates/flink-connectors/src/kafka/mod.rs) 是共享事务型测试 broker。`tcp://` 端点使用换行分隔的 JSON，不支持 Kafka 二进制协议，无法连接真实 Kafka 集群。启用事务时，SQL 表接收器在每次 `write_rows` 调用内完成提交。 |
| `flink-connectors` | M7 全阶段正式签收 | [HBase](../connectors/table/overview.md#hbase) 的 `HBaseStore` 和 [JDBC](../connectors/table/overview.md#jdbc) 的 `JdbcConnectionPool` 都使用进程内存储。前者按行键和列族读写，后者提供连接池抽象、批量写入与按主键 Upsert。两者均不连接外部服务。 |
| `flink-streaming-runtime`、`flink-runtime-control` | M7 全阶段正式签收 | [`SourceOperator`、`SinkWriterOperator` 和 `CommitterOperator`](../concepts/flink-architecture.md#source-v2-快照与-sink-v2-两阶段提交) 需显式注册到 `DefaultCheckpointCoordinator`。检查点持久化后才提交事务。恢复时可能重试提交，依赖连接器识别已提交的事务。 |
| `flink-it` | M7-Step1 正式签收 | [`m7_remote_fs_and_formats_e2e.rs`](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs) **8/8 通过**。使用[本地模拟服务](../../crates/flink-it/tests/m7/remote_fs_mock_server.rs)验证文件操作、按 URI 恢复检查点和四种格式的列投影。测试未连接生产集群。 |
| `flink-it` | M7 全阶段正式签收 | [`m7_connectors_and_sql_2pc_e2e.rs`](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) 验证 `filesystem` 表的 Parquet、ORC、Avro、Protobuf 和 JSON 五种格式 SQL 写入与回读，以及 Kafka 2PC 故障恢复。CSV 的跨会话文件读写由 [SQL Gateway 测试](../../crates/flink-sql-gateway/src/tests.rs)覆盖。 |

**多进程测试的适用范围**　在 Unix 用例 `kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` 中，测试二进制文件重新执行自身，以子进程模拟 TaskManager 并连接本地 [`KafkaMockServer`](../../crates/flink-it/tests/m7/connectors_mock_server.rs)。父进程在预提交后用 `SIGKILL` 终止子进程，重启后核对六条已提交记录无丢失、无重复。该测试未启动独立的 `flink-taskmanager` 或真实 Kafka 集群。

## M8 集群部署与作业提交

| Rust crate | 状态 | 实现范围与差距 |
| --- | --- | --- |
| `flink-yarn` | M8 全阶段正式签收 | [RM REST v1](../deployment/resource-providers/yarn.md#客户端接口) 支持应用管理、HA 切换与 302、307 重定向。M8 通过 AMRM 和 NM 的 HTTP/JSON 网关分配容器、启停 TaskManager。M11 新增 [RM REST HTTPS 和原生 Hadoop IPC 直连](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连)。 |
| `flink-yarn` | M8 全阶段正式签收 | 支持 [SPNEGO 票据透传与 Delegation Token](../deployment/resource-providers/yarn.md#身份验证与令牌续期)。HTTP 认证所需的 Kerberos 登录由调用方负责，CLI 与原生 AM 默认使用静态凭据。通过 WebHDFS 向 `hdfs://` 暂存文件，以 [`LocalResource` 分发原生二进制文件](../deployment/resource-providers/yarn.md#原生二进制文件分发)。 |
| `flink-kubernetes` | M8 全阶段正式签收 | `HttpKubeClient` 支持 `rustls` HTTPS、[kubeconfig 与集群内（In-Cluster）凭据](../deployment/resource-providers/native_kubernetes.md#客户端配置与身份验证)。支持 Deployment、Service、Pod、ConfigMap 和 Lease 的 [CRUD 与 CAS 更新](../deployment/resource-providers/native_kubernetes.md#读写资源)，HTTP 409 映射为 `ErrorCode::Fencing`。 |
| `flink-kubernetes` | M8 全阶段正式签收 | Pod 和 ConfigMap 的 [Watch 遇到 410 时重新列举资源](../deployment/resource-providers/native_kubernetes.md#流式-watch-与版本过期)。异步驱动仅[自动补建](../deployment/resource-providers/native_kubernetes.md#自动补建-taskmanager-pod)本实例申请且未主动释放的 TaskManager Pod。[Lease 或 ConfigMap 选主](../deployment/resource-providers/native_kubernetes.md#选择选主模式)及续约由调用方驱动。 |
| `flink-cluster` | M8 全阶段正式签收 | [原生 `flink-yarn-am`](../deployment/resource-providers/yarn.md#原生-applicationmaster-入口) 支持会话与应用模式，使用 AMRM 后台心跳。会话的 [`POST /v1/jobs`](../deployment/cli.md#提交请求) 接受版本 1 的 JSON 作业图。执行范围限于[有界数值作业](../deployment/cli.md#jobgraph-格式与执行限制)，不加载任意用户代码、JAR 或 Apache Flink 二进制作业图。 |
| `flink-container` | M8 全阶段正式签收 | 会话模式可反复接收 REST 提交。[应用模式](../deployment/cli.md#启动单个应用)通过 `--job-graph` 或 `--job-graph-json` 加载单个作业图，支持分支与汇合，不接受第二次提交。未提供作业图时保留原有计数作业。 |
| `flink-clients` | M8 全阶段正式签收 | [`flink run --job-graph <path>`](../deployment/cli.md#提交作业) 调用 `RestClusterClient::submit_job_graph`。[部署命令](../deployment/cli.md#部署集群)包括 `yarn-session`、`yarn-application`、`kubernetes-session` 和 `kubernetes-application`。部署命令的 `--dry-run` 只校验计划，不打开作业图文件或连接集群。 |
| `flink-it` | M8 全阶段正式签收 | [`m8_yarn_and_k8s_protocol_e2e.rs`](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs) **8/8 通过**。协议用例对接本地 Mock RM、AMRM、NM 与 Kubernetes API Server。 |

**互通验收边界**　[冒烟脚本](../../tools/m8-cluster-smoke.sh)的 `--dry-run` 已通过四种部署模式的离线自检。本地 Mock 测试与离线自检不等于生产集群互通验收。接入目标集群时，仍需核对 [YARN 网关、凭据与暂存目录](../deployment/resource-providers/yarn.md#准备工作)，以及 [Kubernetes 权限、镜像与服务可达性](../deployment/resource-providers/native_kubernetes.md#准备工作)。

## M9 控制面、数据交换与状态恢复

下表所列能力均已实现，随 [M9 全阶段正式签收](../release-notes/changelog.md#m9-全阶段正式签收)。[配置参考](../deployment/config.md#m9-组件配置)区分了后端解析器接受的配置键和需要通过 Rust API 传入的参数。

| Rust crate | 能力 | 实现范围与差距 |
| --- | --- | --- |
| `flink-runtime-control` | 持久化 Blob | [`BlobServer` 和 `FileSystemBlobStore`](../concepts/flink-architecture.md#持久化-blob-与主动心跳) 支持作业图与二进制数据的持久化、SHA-256 校验、本地 LRU 缓存和按作业清理。调用方需保留键并配置可持久化的文件系统。集群入口仍不执行 JAR。 |
| `flink-runtime-control` | 主动心跳与超时摘除 | `HeartbeatManagerSenderImpl` 是 `HeartbeatManagerImpl` 的主动发送模式。`DistributedResourceManager::start_with_heartbeat_services` 可对执行器发起探测，超时或连续 RPC 失败达到启用的阈值后摘除执行器。常驻入口默认仍由执行器发送心跳。 |
| `flink-network` | LZ4 / Zstd 网络压缩 | `TcpShuffleEnvironment::bind_with_compression` 可启用[数据缓冲区压缩](../ops/batch/batch_shuffle.md#缓冲区压缩)。默认关闭，事件透传。压缩块带长度和 CRC32，未验证与 Java 网络协议互通。 |
| `flink-network` | [Blocking Shuffle](../ops/batch/batch_shuffle.md#blocking-shuffle) | `BoundedBlockingResultPartition` 写完并封存本地文件后支持多个读视图并发消费，保留文件时可重新打开。 |
| `flink-network` | [Hybrid Shuffle](../ops/batch/batch_shuffle.md#hybrid-shuffle) | `HsResultPartition` 支持边写边读及 `Full`、`Selective` 两种策略。纯内存的 `Selective` 结果需用 `finish_persistent()` 结束写入才能重开。两类批处理分区均需显式创建，TCP Shuffle 环境仍仅部署流水线分区。 |
| `flink-runtime-control`、`flink-streaming-runtime` | [非对齐检查点与通道状态](../ops/state/checkpoints.md#非对齐检查点与通道状态) | 普通检查点可直接非对齐或在对齐超时后切换。多通道单输入任务恢复输出队列并回放输入后才处理新数据。保存点始终对齐。含在途通道状态的算子不能改变并行度，分布式计数作业仍采用默认对齐模式。 |
| `flink-statebackend-heap-spillable` | [可溢写堆](../ops/state/state_backends.md#spillablestatebackend) | `SpillableStateBackend` 提供五种同步 V1 键控状态、LRU 溢写和按需载入。内存预算仅覆盖序列化热条目。与 HashMap 可互相恢复 `FKGS` 全量快照，溢写目录仅限本地。 |
| `flink-state-rocksdb` | 写缓冲、合并与增量快照 | [`RocksDBConfigurableOptions`](../../crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs) 控制刷盘和有序段合并。增量快照复用已确认的 SST，暂存新段时可用硬链接或复制。仅支持纯 Rust 内嵌格式，无法直接读取原生 SST。 |
| `flink-state-forst` | 本地分段存储与异步批处理 | [`ForStConfigurableOptions`](../../crates/flink-state-forst/src/forst_configurable_options.rs) 控制批次字节阈值和读写并发。支持增量段复用与引用回收。磁盘缓存上限只做校验，尚无远端主存储按需读取与缓存淘汰。详见[演进决策记录](../adr/M9-ROCKSDB-FORST-EVOLUTION.md)。 |

**验证边界**　[Blob、心跳与压缩测试](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs)使用 WebHDFS 模拟服务和本地 TCP 连接，在 Unix 上用 `SIGSTOP` 验证执行器摘除与替换。[Shuffle、非对齐恢复与可溢写堆测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)使用本地分区文件和测试子进程，在 Unix 上用 `SIGKILL` 验证反压下的恢复顺序。生产集群互通仍需在目标环境验证。

## M10 流式 Join、目录与作业管理

下表所列能力均已实现，随 M10 全量签收。规划器根据 SQL 和目录元数据生成物理计划。使用[流式 Join](../dev/table/joins.md) 时，调用方还需构造并驱动运行时算子。[SQL Gateway 的有界查询引擎](../../crates/flink-sql-gateway/src/engine/mod.rs)尚未执行这些 Join 节点。

| Rust crate | 能力 | 实现范围与差距 |
| --- | --- | --- |
| `flink-table-planner`、`flink-table-runtime` | [Regular Join](../dev/table/joins.md#regular-join) | `StreamingJoinOperator` 支持内连接、左外连接、右外连接和全外连接。两侧都可输入变更行，匹配关系改变时撤回或补发填充 `NULL` 的外连接结果。可分别设置两侧状态的保留时间。 |
| `flink-table-planner`、`flink-table-runtime` | [Interval Join](../dev/table/joins.md#interval-join) | `IntervalJoinOperator` 只接受插入行，支持事件时间和处理时间。匹配区间包含两个端点，超过区间后清理状态并输出外连接中未匹配的行。 |
| `flink-table-planner`、`flink-table-runtime` | [Temporal Join](../dev/table/joins.md#temporal-join) | `FOR SYSTEM_TIME AS OF` 引用左表事件时间时，规划器检查右表主键和水位线。`TemporalRowTimeJoinOperator` 在水位线推进时查找左行发生时生效的右表版本。支持内连接和左外连接。 |
| `flink-table-planner`、`flink-table-runtime`、`flink-connectors` | [Async Lookup Join](../dev/table/joins.md#async-lookup-join) | 处理时间关联选择 Lookup Join，规划默认同步，可用 `LOOKUP` 提示选择异步模式。`AsyncLookupJoinRunner` 支持有序或无序输出、并发限制、超时重试和缓存。JDBC、HBase 查找使用进程内存储或 TCP/JSON Mock 服务，未接入生产驱动。 |
| `flink-table-api` | [HiveCatalog](../dev/table/hive_catalog.md) | `CatalogRegistry` 按工厂标识创建目录。`HiveCatalog` 管理数据库、表和分区元数据，可保存在内存或本地 JSON 文件中。远端路径使用 [Mock Thrift Metastore](../dev/table/hive_catalog.md#mock-thrift-metastore)，未验证真实 Hive Metastore 互通，也不提供 Hive 数据文件读写。 |
| [`flink-sql-client`](../internals/crates-reference.md#flink-sql-client) | [SQL 客户端](../dev/table/sql_client_and_jdbc.md#启动-sql-客户端) | `embedded` 模式启动本地 SQL Gateway，`gateway` 模式通过 HTTP 连接 REST v2。支持交互式输入、脚本和 `table`、`changelog`、`tableau` 三种结果模式。连接 Rust 网关时，`USE` 和 `SHOW` 使用客户端会话内的目录信息。 |
| [`flink-sql-jdbc-driver`](../internals/crates-reference.md#flink-sql-jdbc-driver) | [JDBC 风格驱动](../dev/table/sql_client_and_jdbc.md#在-rust-中使用-jdbc-风格驱动) | Rust 应用通过 `jdbc:flink://` 连接 SQL Gateway REST v2，支持参数绑定、取消、分页和元数据读取。参数在客户端编码为 SQL 字面量。未提供供 JVM 加载的 JDBC 驱动。 |
| `flink-datastream` | [DataStream API V2 分布式 JobGraph](../dev/datastream-v2/overview.md#编译为分布式-jobgraph) | `JobGraphTranslator` 生成调度拓扑，保留分区、算子、状态、水位线和检查点配置。可将兼容的单输入算子合并到同一顶点。编译不执行数据流，也不序列化 Rust 闭包。 |
| `flink-libraries` | [CEP 分布式 JobGraph](../libs/cep.md#编译为分布式-jobgraph) | `CepJobGraphTranslator` 从 `Pattern` 或 `PatternStream` 生成包含模式、分区和检查点配置的计划。恢复完整计划后需重新绑定条件函数。活动匹配路径和缓冲事件由算子快照保存。 |
| `flink-runtime-web` | [嵌入式 Web UI](../ops/debugging/web_ui.md) | 支持查看作业图、反压、火焰图和日志，并向支持提交的监控后端提交原生 `JobGraph`。后端未提供样本时显示示例数据，内置日志为事件或状态摘要。表单与会话集群的[提交格式](../ops/debugging/web_ui.md#提交-jobgraph)不同。 |
| `flink-clients` | [完整的 `flink run` 提交流程](../deployment/cli.md#提交作业) | 支持作业图文件或作业包、并行度覆盖、保存点恢复、动态属性、运行目标和 Attached / Detached 模式。会话接收版本 1 作业图，应用入口自行启动绑定的作业。集群执行范围仍为[有界数值作业](../deployment/cli.md#jobgraph-格式与执行限制)，不能直接运行 JAR 或任意 Rust 算子。 |

**验证边界**　[规划测试](../../crates/flink-table-planner/tests/stream_joins.rs)验证从 SQL 到物理计划的转换，[运行时测试](../../crates/flink-table-runtime/tests/m10_streaming_joins.rs)串联四类 Join。[M10 端到端测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) **6/6 通过**。其中，DataStream V2 与 CEP 用例由测试程序启动两个子进程，按键分区，在 `SIGKILL` 后从同一检查点恢复归约结果和 NFA 状态。版本 1 提交文件只携带作业图所支持的字段，常驻集群不会据此自动部署这两份完整计划。

## M11 指标报告、原生 YARN 直连、WebHDFS HTTPS 与 PyFlink 运行时

下表按能力列出 M11 正式签收范围，以及与 Apache Flink 2.0.0 对照时需要注意的协议、配置和执行限制。

| Rust crate | 能力 | 状态 | 实现范围与差距 |
| --- | --- | --- | --- |
| `flink-metrics` | [Prometheus HTTP Exporter](../ops/metrics.md#prometheus-http-导出器m11) | M11 全量正式签收 | `GET /metrics` 可实时采集或读取上次上报的缓存。应用程序显式启动导出器、注册和调度报告器，未接入 [Flink 报告器插件配置](../ops/metrics.md#与-apache-flink-200-的兼容边界)。 |
| `flink-metrics` | [OTLP HTTP](../ops/metrics.md#opentelemetry-otlp-http-报告器m11) | M11 全量正式签收 | 通过明文 HTTP 推送 OpenTelemetry 指标，采用 Protobuf 的 JSON 映射。未实现二进制 Protobuf、gRPC 或 HTTPS。 |
| `flink-metrics` | [StatsD UDP](../ops/metrics.md#statsd-udp-报告器m11) | M11 全量正式签收 | 按完整指标行分包。直方图分位数按 Gauge 发送。`InfluxDb` 仅指定标签格式，未提供独立的 InfluxDB 报告器。 |
| `flink-metrics` | [JMX Reporter](../ops/metrics.md#jmx-报告器m11) | M11 全量正式签收 | 在 Rust 进程内维护 MBean 树，可通过只读 HTTP 桥查询 JSON。未嵌入 JVM，也不提供 Java JMX/RMI 连接器。 |
| `flink-metrics` | [HDR、TDigest 与滑动窗口直方图](../ops/metrics.md#生产级直方图m11) | M11 全量正式签收 | HDR 将越界值截到配置边界，TDigest 支持有符号观测值。两者的滑动窗口均按时间桶过期。Prometheus 以 `summary` 输出分位数，不生成 `_bucket` 序列。 |
| `flink-filesystems` | [WebHDFS HTTPS/TLS](../deployment/filesystems/hdfs.md#配置-https-和双向-tls) | M11 全量正式签收 | 支持自定义 CA 和双向 TLS（mTLS）。[HDFS 文件系统](../deployment/filesystems/overview.md#hdfs)需显式注册。[三种 URI 方案](../deployment/filesystems/hdfs.md#注册文件系统)均使用 WebHDFS REST，不解析 Hadoop 逻辑服务名，也不通过 HDFS 二进制 RPC 发现端点。 |
| `flink-filesystems` | [DataNode 重定向与 Delegation Token 透传](../deployment/filesystems/hdfs.md#datanode-重定向与身份验证) | M11 全量正式签收 | `OPEN`、`CREATE`、`APPEND` 支持 302、307 重定向。HTTPS 目标优先使用 `Location` 自带的令牌，缺失时才补入配置的令牌。默认拒绝降级到 HTTP。客户端仅透传已有的 SPNEGO 票据，不执行 Kerberos 登录。 |
| `flink-yarn` | [原生 hrpc v9 与 AMRM、NM 客户端](../deployment/resource-providers/yarn.md#原生-java-hadoop-yarn-直连) | M11 全量正式签收 | AM 可通过 Rust API 直连 RM 调度器和 NM，申请、启动与停止容器。`flink-yarn-am` 默认仍用 HTTP/JSON 网关。应用的提交、查询和终止仍走 RM REST v1。 |
| `flink-yarn` | [SASL 与 Kerberos](../deployment/resource-providers/yarn.md#sasl-认证与保护级别)、[`HDTS` 凭据](../deployment/resource-providers/yarn.md#hadoop-凭据与委派令牌) | M11 全量正式签收 | 原生连接默认使用 SIMPLE，可分别为 AMRM 和 NM 配置 TOKEN（DIGEST-MD5）或 Kerberos（GSSAPI）。支持 Hadoop Credentials 的 `HDTS` v0 和 v1。容器启动凭据不会自动用于 IPC 登录。 |
| `flink-yarn` | [RM REST HTTPS/TLS](../deployment/resource-providers/yarn.md#rm-rest-v1-的-https-与双向-tls) | M11 全量正式签收 | 支持自定义 CA 和 mTLS，拒绝从 HTTPS 重定向到 HTTP。须显式配置 HTTPS 地址。REST 的 TLS 配置不改变原生 IPC 的认证和保护级别。 |
| `flink-python` | [Worker 进程池](../dev/python/overview.md#复用-python-worker-进程) | M11 全量正式签收 | 复用本机 Python 子进程，崩溃后可重放确定性调用。重放无法撤销外部写入，进程池也不会自动恢复跨调用的聚合状态。进程间使用自有长度前缀帧，不兼容 Beam Fn API 的端口协议。 |
| `flink-python` | [Arrow IPC 向量化 UDF](../dev/python/overview.md#使用-arrow-执行向量化-udf) | M11 全量正式签收 | 标量函数可按列处理批次。仅支持未压缩的小端扁平列，不支持嵌套列或字典编码。Table 绑定可调用向量化函数，DataStream 绑定只接受逐行函数。 |
| `flink-python` | [DataStream 与 Table 绑定](../dev/python/overview.md#使用-python-api-绑定) | M11 全量正式签收 | Rust 端构建并执行本地有界集合的计划。尚无从 Python 端直接提交作业的 PyFlink 客户端，也不会将绑定计划编译为分布式作业图。详见[实现边界](../dev/python/overview.md#实现边界)。 |

**验证边界**　[M11 跨模块测试](../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs)使用本机回环服务和真实 Python 子进程。Kerberos 用例使用预先生成的令牌，未连接真实 KDC。[YARN 联调脚本](../../tools/yarn_native_interop_smoke.sh)只读检查 RM、WebHDFS 和 NM，原生 NM 探针仅使用 SIMPLE。目标集群的 SASL 认证、AMRM 调度和容器启停仍需[单独验证](../deployment/resource-providers/yarn.md#真实集群联调)。

## M12 状态处理、外部资源与发行工具

下表列出 M12 已签收的 5 个新增模块。通过数仅统计对应 crate 的测试，`flink-it` 的跨模块用例单列。测试构成见[分项测试报告](flink-2.0-feature-test-report.md#13-m12-分项复核)。

| Rust crate | 签收状态与单项复核 | 功能与文档 | 接入条件与兼容边界 |
| --- | --- | --- | --- |
| `flink-state-processing-api` | M12 已签收，24/24 通过 | [State Processor API](../libs/state_processor_api.md) 的 `SavepointReader` 按算子 UID 或哈希读取键控状态及 List、Union、Broadcast 算子状态。`SavepointWriter` 支持从有界输入初始化状态，增删或重命名算子，以及修改、删除或迁移指定键。 | 仅读取 Rust-Flink 本地保存点目录或绝对 `file:///` URI，不支持普通检查点目录、远端 URI 或 Java 保存点。支持 HashMap、Spillable、内嵌 RocksDB 和 ForSt 全量快照，以及后两者的增量句柄。改写后按原键组分配写出[独立的全量 `FKGS` 快照](../libs/state_processor_api.md#状态后端与快照句柄)。 |
| `flink-queryable-state` | M12 已签收，44/44 通过 | [Queryable State](../ops/state/queryable_state.md) 的 `QueryableStateClient` 经 `KvStateClientProxyImpl` 向 `KvStateServerImpl` 发起只读点查。两段真实 Tokio TCP 连接共享线协议。多个客户端可并发查询，每条客户端连接同时只处理一个请求。 | 应用须在 `KvStateRegistry` 注册和更新 `ValueState` 或 `MapState`，并向代理提供位置查询回调。远程查询返回该键和命名空间下的值或整张映射表。多次查询没有统一的快照时间。[键编码含 `0x2A`](../ops/state/queryable_state.md#键和命名空间) 时可能误拆分键与命名空间。Java 对照限于序列化样本，未验证集群互通。 |
| `flink-external-resources` | M12 已签收，20/20 通过 | [外部资源框架](../deployment/advanced/external_resources.md)的 `GpuDriver` 解析发现脚本输出的首行，按去重后的实际设备数确定容量。`ExternalResourceRegistry` 按 `SlotAssignment` 校验配额，任一资源不足时整次申请失败。算子通过 `SlotResourceProvider` 读取本次分配的设备句柄。 | 每个注册表只管理一个 TaskManager。调用方负责注册驱动、分配和释放资源。[释放后](../deployment/advanced/external_resources.md#超额申请与释放)旧提供者失效，已取得的句柄仍可读取设备信息。注册表不负责操作系统级设备隔离。 |
| `flink-dist` | M12 已签收，23/23 通过 | [发行版打包与本地启停](../try-flink/local_installation.md#发行版打包与本地启停flink-dist)使用 `DistributionBuilder` 生成 `bin/`、`conf/`、`lib/`、`examples/`、`log/` 和清单。`bin/` 下 7 个脚本均通过 `bash -n`。`DistributionArchive` 打包和解压 `.tar.gz`，按 `manifest.json` 逐文件核对大小与 CRC-32。 | 需要支持 gzip 的系统 `tar`。解压目标须为新目录或空目录。Unix 下还会校验文件执行权限。默认发行包不含原生程序，启动脚本依次在 `FLINK_BIN_DIR` 和 `$FLINK_HOME/lib/` 中查找预编译程序。 |
| `flink-quickstart` | M12 已签收，18/18 通过 | [工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)通过 `QuickstartGenerator` 预览或生成 `DataStreamV2`、`TableSql` 独立 Rust 工程。依赖可按版本或本地工作区路径引用，相对路径以生成的 `Cargo.toml` 所在目录为基准。 | 默认要求本地新目录或空目录。显式覆盖也只替换 `Cargo.toml`、`src/main.rs`、`conf/config.yaml` 和 `README.md`。生成器不构建工程或提交作业，两个模板均使用本地有界输入。 |

**跨模块验收**　`flink-it` 的 [M12 端到端测试](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) **5/5 通过**。状态与资源用例覆盖 Savepoint 离线改写及 HashMap 与内嵌 RocksDB 之间的双向恢复、本机 TCP 并发点查与停服，以及模拟 GPU 的发现、配额校验与 Slot 句柄暴露。

**发行工具验收边界**　Unix 下的[集群启停冒烟测试](flink-2.0-feature-test-report.md#step3-端到端验收)解压 `flink-dist` 的 `.tar.gz` 包，通过 `FLINK_BIN_DIR` 指定预编译程序，验证 Session 集群启动、TaskManager 注册、停机及进程和端口清理。`flink-quickstart` 用例核对 `DataStreamV2` 和 `TableSql` 两个模板生成的工程文件，未编译或运行生成的作业。

## M13 测试、文档与扩展连接器

### M13 新增 crate

下表按用途列出 9 个新增成员。分项结果见[新增 crate 测试覆盖](flink-2.0-feature-test-report.md#m13-新增-crate-测试覆盖)。

| Rust crate | 状态 | 功能与入口 | 适用范围与限制 |
| --- | --- | --- | --- |
| `flink-test-utils` | M13 已签收 | [公共测试工具](../internals/crates-reference.md#flink-test-utils)提供手动时钟、一次性和可复用闩锁、端口租约、临时目录和可按种子重放的故障注入。 | [`MiniClusterFixture`](../../crates/flink-test-utils/src/mini_cluster.rs) 管理本机端口、配置和启停回调，具体服务由测试接入。 |
| `flink-architecture-tests` | M13 已签收 | [七层依赖检查](../internals/crates-reference.md#flink-architecture-tests)覆盖普通依赖和开发依赖，检查成员归层、反向依赖、环路和基础测试模块隔离。 | [命名检查](../../crates/flink-architecture-tests/src/rules/naming_rules.rs)覆盖 `src/`、`tests/`、`benches/`、`examples/`，目录和 Rust 文件名遵循 `snake_case`，`src/bin/` 的 CLI 文件名也可用 `kebab-case`。 |
| `flink-docs` | M13 已签收 | [`flink-docs` CLI](../deployment/cli.md#flink-docs-文档生成与零漂移校验) 根据工厂注册表与配置元数据生成 Markdown 和 JSON 格式的配置表、连接器与格式索引，以及 JSON 元数据。`--check` 可比对已生成的文件。 | [`--verify-repo`](../../crates/flink-docs/src/drift/repository.rs) 只读检查配置、表连接器和格式参考页，以及对应的进程与状态后端配置键。检查范围不含全站链接。 |
| `flink-examples` | M13 已签收 | [六个示例](../internals/crates-reference.md#flink-examples)涵盖 WordCount、商品销售窗口、按事件时间统计新闻点击、双流 Join、CEP 欺诈检测和状态机。 | [示例入口](../../crates/flink-examples/src/lib.rs)使用本地有界输入，未验证远端用户代码分发。 |
| `flink-walkthroughs` | M13 已签收 | [新手演练](../../crates/flink-walkthroughs/README.md)覆盖按键欺诈检测、按 UTC 小时汇总支出和流式 SQL 分钟窗口指标。 | 每次运行使用独立的本地环境、有限输入和虚拟处理时钟或事件时间。JDBC 表保存在进程内。 |
| `flink-fs-tests` | M13 已签收 | [文件系统一致性测试](../internals/crates-reference.md#flink-fs-tests)覆盖本地、内存、WebHDFS、S3 和 OSS 的读写、重命名、并发冲突与故障清理。 | 远端协议使用回环模拟服务。[WebHDFS](../deployment/filesystems/hdfs.md) 测试包含双向 TLS 和重定向，未接入真实 HDFS 或云存储。 |
| `flink-yarn-tests` | M13 已签收 | [YARN 测试](../internals/crates-reference.md#flink-yarn-tests)覆盖 AMRM/NM 的 hrpc v9、委派令牌、[SASL 保护级别](../deployment/resource-providers/yarn.md#sasl-认证与保护级别)与 RM REST 双向 TLS。 | 使用本机回环对端和[测试 GSSAPI 提供者](../../crates/flink-yarn-tests/src/sasl_harness/gssapi.rs)，未接入生产 YARN 集群或 Kerberos KDC。 |
| `flink-tests` | M13 已签收 | [核心集成测试](../internals/crates-reference.md#flink-tests)覆盖检查点回滚、保存点迁移、调整并行度、故障转移、网络与 RPC、事件时间和 DataStream、Table、SQL 结果核对。 | 状态迁移覆盖 HashMap、内嵌 RocksDB 与本地 ForSt，使用 Rust-Flink 的[保存点](../ops/state/savepoints.md)格式。 |
| `flink-end-to-end-tests` | M13 已签收 | [端到端测试](../internals/crates-reference.md#flink-end-to-end-tests)覆盖多作业取消与恢复、SQL Gateway 与两类客户端、连接器与格式、发行包和[工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)。 | 多作业用例使用本地会话集群。发行脚本用探针进程验证启停与传参，脚手架用例核对生成文件和覆盖保护。 |

### M13 扩展连接器

四类扩展均由 [`flink-connectors`](../../crates/flink-connectors/src/lib.rs) 提供。直接使用 `TableEnvironment` 时，请按[动态表连接器概览](../connectors/table/overview.md)中的示例[注册内置工厂](../connectors/table/overview.md#注册内置工厂)。在 `CREATE TABLE` 的 `WITH` 子句中，将 `connector` 设为下表中的标识符。

| 连接器与标识符 | 状态 | 表角色、配置与行为 | 协议与恢复边界 |
| --- | --- | --- | --- |
| [Elasticsearch](../connectors/table/overview.md#elasticsearch) `elasticsearch-7` / `elasticsearch-8` | M13 已签收 | 表源与表汇。指定 `hosts`、`index`。按分片执行有界搜索，支持分页和 Scroll。表汇使用 Bulk 批量写入，支持失败重试。 | 支持内存存储和同步明文 HTTP。按偏移恢复要求索引和分片布局稳定。开启检查点刷写时为至少一次交付，重放时应使用稳定的文档 ID。 |
| [MongoDB](../connectors/table/overview.md#mongodb) `mongodb` | M13 已签收 | 表源与表汇。指定 `uri`、`database`、`collection`。支持五种分区策略、过滤与投影、`find` / `getMore` 有界扫描和 `bulkWrite` 批量写入。 | 使用内存存储或 [OP_MSG 风格的 JSON 模拟服务](../../crates/flink-connectors/src/mongodb/mod.rs)，不支持原生 BSON 线协议。恢复时须保持集合与过滤条件稳定。模拟事务的 `exactly-once` 模式要求 `sink.flush-on-checkpoint=true`。 |
| [Pulsar](../connectors/table/overview.md#pulsar) `pulsar` | M13 已签收 | 表源与表汇。指定 `service-url`、`topics`、`format`，表源还需 `subscription-name`。支持分区发现、订阅游标恢复、消息路由和事务提交。表汇默认 `at-least-once`，可选 `none` 或 `exactly-once`。 | 表扫描以发现时的最新位置为终点。使用[内存 broker 或回环 TCP 服务](../../crates/flink-connectors/src/pulsar/mod.rs)，后者传输带长度前缀的 JSON，未实现 Pulsar 原生协议。 |
| [MySQL/PostgreSQL CDC](../connectors/table/overview.md#mysql-与-postgresql-cdc) [`mysql-cdc` / `postgres-cdc`](../../crates/flink-connectors/src/cdc/types.rs) | M13 已签收 | [只注册表源](../../crates/flink-connectors/src/cdc/cdc_dynamic_table_factory.rs)。MySQL 要求正整数 `server-id`，按 binlog 文件与位置恢复。PostgreSQL 要求 `slot.name`，按 WAL 的 LSN 恢复。支持分块快照与增量变更。 | Source V2 可持续读取，表扫描只读到发现时的日志末尾。使用[内存或回环 TCP 模拟日志](../../crates/flink-connectors/src/cdc/mod.rs)，不执行数据库认证，也不接入原生复制协议。 |

Elasticsearch 和 MongoDB 表汇在无主键时只接受插入。声明主键后可按键更新或删除，不接受 `UPDATE_BEFORE`。四类扩展的[测试记录](flink-2.0-feature-test-report.md#m13-扩展连接器测试覆盖)仅覆盖上述实现与模拟环境，尚未验证生产服务互通。

## 如何核对兼容性

不同的样例验证不同层面的行为。可以从下列测试定位具体的输入、期望值和适用范围。

- [键组分配样例](../../crates/flink-core/src/key_group.rs)使用基线 Java 实现生成的固定向量。例如，最大并行度为 128、并行度为 3 时，整数键 `42` 分到键组 29，由编号为 0 的子任务处理。
- [网络编解码测试](../../crates/flink-network/src/tests/codec.rs)逐字节核对记录、水位线及屏障样例，并检查截断数据和压缩标记的错误处理。这些样例只覆盖对应的编码。
- [WordCount 黄金测试](../../crates/flink-it/tests/m1_golden.rs)与原版对照共用[输入文本](../../tools/wordcount_golden_input.txt)和[期望词频](../../tools/wordcount_golden_expected.tsv)。流式检查逐键验证计数递增，批式检查每个词的最终总数。窗口和定时器使用单独的 Rust 测试样例。

要了解这些组件在作业执行期间如何协作，请参阅 [Rust-Flink 架构](../concepts/flink-architecture.md)。其他主题见[文档首页](../README.md)。
