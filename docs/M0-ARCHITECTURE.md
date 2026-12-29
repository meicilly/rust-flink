# Flink Rust 内核 M0

基线为 `/workspace/flink` 的 `release-2.0.0`，提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。M0 固定核心类型、跨模块接口和可独立验证的行为。岗位按维护职责建议划分。

## 源码映射与职责

表中路径以 `/workspace/flink/<模块>/src/main/java/org/apache/flink/` 为根。`C`、`A`、`R` 分别指模块 `flink-core`、`flink-core-api`、`flink-runtime`。`R-test` 使用 `flink-runtime/src/test/java/org/apache/flink/`。花括号列出同级包。

| Rust crate | 原版模块与包 | 核心 Trait 与类型 | 负责岗位 |
| --- | --- | --- | --- |
| `rh-common-error` | C `util/{FlinkException,FlinkRuntimeException}.java`，R `runtime/checkpoint` | `RhError`、`ErrorCode`、`Result<T>` | 基础库工程师 |
| `rh-common-config` | C `configuration` | `Configuration`，点分键、类型解析、TOML 加载 | 配置平台工程师 |
| `rh-common-telemetry` | `flink-metrics/flink-metrics-core` 的 `metrics`，R `runtime/metrics` | `MetricRegistry`、`Counter`、`Gauge`、`Histogram`、tracing 初始化 | 可观测性工程师 |
| `rh-common-fs` | C `core/fs`、`core/fs/local` | `FileSystem`、`FsPath`、`FsDataInputStream`、`FsDataOutputStream`、`LocalFileSystem` | 存储基础设施工程师 |
| `flink-core` | C 和 A `api/common/state`、`api/common/state/v2`，C `api/common`、`api/common/typeutils`、`core/memory`、`types`、`util`，R `runtime/{jobgraph,executiongraph,scheduler/strategy,clusterframework/types,state,io/network/buffer,io/network/partition}`、`streaming/{api/watermark,runtime/streamrecord,runtime/watermarkstatus}` | ID、`JavaHashCode`、`KeyGroupRangeAssignment`、`BufferRecycler`、`TypeSerializer`、`StateDescriptor`、`StateFuture`、`StateIterator`、`ValueStateV2`、`ListStateV2`、`MapStateV2` | 内核类型与序列化工程师 |
| `flink-rpc` | `flink-rpc/flink-rpc-core` 的 `runtime/rpc`，R `runtime/heartbeat` | `RpcEndpoint`、`FencedRpcEndpoint`、`RpcGateway`、`FencedRpcGateway`、`RpcService`、`MainThreadExecutor`、`FencingToken`、`HeartbeatManager`、`HeartbeatTarget`、`RpcFaultInjector` | RPC 与成员管理工程师 |
| `flink-network` | R `runtime/io/network/{api,api/writer,buffer,partition,partition/consumer}`、`runtime/{shuffle,blob,checkpoint,checkpoint/channel}` | `NetworkBufferPool`、`BufferPool`、`BufferProvider`、`BufferListener`、`ResultPartitionWriter`、`ResultSubpartitionView`、`ShuffleMaster`、`ShuffleEnvironment`、`InputGate`、`IndexedInputGate`、`InputChannel`、`UnknownInputChannel`、`CheckpointableInput`、`ChannelStatePersister`、`BlobService`、`NetworkFaultInjector` | Shuffle 与网络工程师 |
| `flink-state` | R `runtime/{state,checkpoint,checkpoint/channel,memory,asyncprocessing}`，C `api/common/state` | `KeyedStateBackend`、`OperatorStateBackend`、`SnapshotStrategy`、`CheckpointListener`、`KeyedStateHandle`、`CheckpointStorageAccess`、`CheckpointStreamFactory`、`ChannelStateWriter`、`MemoryManager`、`AsyncKeyedStateBackend`、`StateExecutor`、`StateRequestContainer`、`StateRequestHandler` | 状态与检查点工程师 |
| `flink-state-rocksdb` | `flink-state-backends/flink-statebackend-rocksdb` 的 `state/rocksdb/EmbeddedRocksDBStateBackend.java` | `StateBackend`、`RocksDBFactory`、`RocksDBStateBackend` | 本地状态后端工程师 |
| `flink-state-forst` | `flink-state-backends/flink-statebackend-forst` 的 `state/forst`、`state/forst/fs` | `AsyncStateBackend`、`ForStFactory`、`ForStKeyedStateBackend`、`ForStDatabase`、`ForStStateExecutor`、`ForStStateRequestClassifier`、`ForStMemoryConfiguration` | 远程异步状态工程师 |
| `flink-runtime-control` | R `runtime/{jobgraph,execution,executiongraph,executiongraph/failover,deployment,scheduler/strategy,jobmaster,dispatcher,resourcemanager,checkpoint,highavailability,leaderelection,leaderretrieval,taskexecutor}`，C `api/common/JobStatus.java` | `SchedulingTopology`、`ExecutionGraph`、`CheckpointCoordinator`、`CompletedCheckpointStore`、`CheckpointIDCounter`、`FailoverStrategy`、`PipelinedRegionFailoverStrategy`、`LeaderElectionService`、`LeaderRetrievalService`、`JobMasterGateway`、`ResourceManagerGateway`、`TaskExecutorGateway`、`DispatcherGateway` | 调度与高可用工程师 |
| `flink-streaming-runtime` | C `api/common/operators`，R `streaming/{api,api/operators,runtime/tasks,runtime/tasks/mailbox,runtime/io/checkpointing}`、`runtime/asyncprocessing`，R-test `streaming/{runtime/tasks,util}` | `StreamTask`、`MailboxExecutor`、`MailboxProcessor`、`StreamOperator`、`OneInputStreamOperator`、`TwoInputStreamOperator`、`KeyedProcessOperator`、`AsyncExecutionController`、`CheckpointBarrierHandler`、`ProcessingTimeService`、`TimerService`、`StreamOperatorTestHarness` | 流执行引擎工程师 |
| `flink-cluster` | R `runtime/{entrypoint,taskexecutor,messages/webmonitor,rest/messages/checkpoints,io/network/buffer}` | `flink-jobmanager`、`flink-taskmanager`、`JobOverview`、`CheckpointStats`、`BufferPoolStats` | 集群与 REST 工程师 |
| `flink-it` | R `runtime/minicluster`，`flink-test-utils-parent/flink-test-utils` 的 `test/{junit5,util}`，`flink-tests/src/test/java/org/apache/flink/test/{checkpointing,recovery,streaming}` | `IntegrationHarness`、`ChaosHarness`、跨 crate 冒烟与故障注入测试 | 集成测试与可靠性工程师 |

## 跨模块约定

- 键组分配使用 Java `hashCode()`、`MathUtils.murmurHash` 和闭区间。应用自定义键须实现 `JavaHashCode`。并行度有效范围为 1 至 32768。基础序列化器按大端整数、长度前缀字节数组和 `StringValue` 的 UTF-16 变长码元编码。
- `Buffer` 的各个切片共享内存段，最后一个引用释放时回收完整段。网络层定义通道身份和屏障，状态层持有通道快照，流任务按状态机返回的顺序执行阻塞、触发、持久化和恢复动作。
- `SnapshotStrategy` 先同步准备资源，再把资源所有权交给异步快照。任务快照按 `OperatorID` 查找，再按 `KeyGroupRange` 相交。增量远端文件整体保留，恢复时过滤键组。
- V1 与 V2 描述符分属 `flink_core::state::{v1,v2}`。`StateFuture<T>` 用 Rust Future 表达，异步状态请求通过一次性通道返回结果。AEC 协调同键互斥、批次和 epoch 完成顺序，调用方驱动批次 Future 并在最后一个回调后释放记录上下文。
- M0 用可注入工厂隔离数据库。`rocksdb-native` 为空特性，ForSt 经 `FileSystem` 访问远程路径。两个进程入口可接收 TOML 路径，完成配置和日志初始化后退出。RPC 传输、分布式调度、原生数据库和 REST 监听由后续里程碑实现。

## 验证

在工作区根目录运行 `cargo check --workspace` 与 `cargo test --workspace`。键组测试使用基线 Java 类生成的固定样本，运行测试无需 JDK。可用 `cargo test -p flink-it` 单独验证跨模块契约。

## 全模块 1:1 重构总路线图（按依赖分期）

- **一期（M0–M3，内核底座与执行引擎）**：`rh-common-*`、`flink-core`、`flink-rpc`、`flink-network`、`flink-state`（HashMap）+ `flink-state-rocksdb` + `flink-state-forst`（异步 ForSt）、`flink-runtime-control`、`flink-streaming-runtime`（含 `asyncprocessing` AEC）、`flink-cluster`、`flink-it`。
- **二期（M4–M5，状态扩展、存储与部署生态）**：`flink-statebackend-changelog`、`flink-dstl`、`flink-filesystems`（HDFS/S3/OSS 等）、`flink-formats`、`flink-connectors`、`flink-clients`、`flink-runtime-web`（完整 REST 与 Web UI）、`flink-libraries`（CEP 等）、`flink-kubernetes` / `flink-yarn` / `flink-container`。
- **三期（M6+，上层计算与多语言生态）**：`flink-table`（SQL Parser / Planner / Runtime）、`flink-datastream` V2 完整 API、`flink-python`（PyFlink）、`flink-models`、全量 `flink-metrics` Reporter 与 `flink-examples`。
