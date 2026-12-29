# 配置参考

Rust-Flink 的 JobManager 和 TaskManager 在启动时读取 TOML 文件。可以用同一份文件设置两个进程的 RPC 地址、任务槽和心跳参数。修改文件后需重新启动相应的进程。

> **适用范围**　本文介绍 `flink-jobmanager` 和 `flink-taskmanager` 的 TOML 配置。两者不读取 `config.yaml` 或 `flink-conf.yaml`。[M9 组件配置](#m9-组件配置)和[外部资源配置](#外部资源与-gpu-发现)单独列出需要应用显式传给组件的设置。
>
> [容器入口](resource-providers/standalone/docker.md)还支持 `FLINK_*` 环境变量和命令行覆盖。[Native Kubernetes](resource-providers/native_kubernetes.md) 和 [YARN](resource-providers/yarn.md) 部署适配器各自解析配置并生成供容器使用的 `config.yaml`，内存单位等解析规则见对应页面。

## 指定配置文件

以下示例在本机启动常驻服务，并将已完成的检查点保存在本地目录。将内容保存为 `flink.toml`。

```toml
[log]
level = "info"

[cluster]
serve = true

[jobmanager.rpc]
address = "127.0.0.1"
port = 6123

[taskmanager]
numberOfTaskSlots = 2

[taskmanager.rpc]
address = "127.0.0.1"
port = 0

[heartbeat]
timeout = 3000
interval = 250

[checkpoint]
dir = "./checkpoints"
```

在工作区根目录打开两个终端。在第一个终端中启动 JobManager。

```bash
cargo run -p flink-cluster --bin flink-jobmanager -- flink.toml
```

看到 `Flink JobManager ready` 后，在第二个终端中启动 TaskManager。

```bash
cargo run -p flink-cluster --bin flink-taskmanager -- flink.toml
```

[`bootstrap`](../../crates/flink-cluster/src/lib.rs) 接受位置参数 `flink.toml` 或 `--config flink.toml` 指定的配置文件。未传路径时使用空的 `Configuration`，不会自动查找 `flink.toml`。传入 `--serve` 时，`--serve flink.toml` 和 `flink.toml --serve` 效果相同。有关就绪日志和停止步骤，请参阅[本地环境与快速入门](../try-flink/local_installation.md)。

可以用 `-Dkey=value`、`-D key=value` 或 `--config key=value` 覆盖配置。进程先加载 TOML，再按命令行顺序应用覆盖项，同一键最后一次设置生效。`--config` 的参数中含有 `=` 时，进程将其作为覆盖项处理。

使用 [`flink-dist` 的启动脚本](../try-flink/local_installation.md#使用脚本启停集群)时，脚本会在未指定配置路径且文件存在时传入 `$FLINK_CONF_DIR/config.toml`。发行版默认在这个文件中将 `taskmanager.numberOfTaskSlots` 设为 `1`。直接启动 TaskManager 且未设置该键时，进程使用[默认槽数](#rpc任务槽与心跳) `2`。

## 进程读取的配置项

### 日志和启动模式

| 键名或环境变量 | 类型 | 默认值 | 适用角色 | 说明 |
| --- | --- | --- | --- | --- |
| `RUST_LOG`（环境变量） | 字符串 | 未设置 | 两者 | 优先使用的 tracing 日志过滤表达式。 |
| `log.level` | 字符串 | `"info"` | 两者 | 未从 `RUST_LOG` 取得过滤表达式时使用。 |
| `cluster.serve` | `bool` | `false` | 两者 | 设为 `true` 启动常驻 RPC 服务。传入 `--serve` 时直接进入常驻模式，跳过此键的布尔值解析。 |

[`init_logging`](../../crates/rh-common-telemetry/src/lib.rs) 使用 `EnvFilter::try_new` 解析选中的表达式。表达式无效时返回 `ErrorCode::Config`，不会再尝试较低优先级的值。

### Standalone 内存上限

| 配置键 | 默认值 | 约束 |
| --- | --- | --- |
| `jobmanager.memory.process.size` | 1024 MiB | JobManager 进程上限，至少 64 MiB。 |
| `taskmanager.memory.process.size` | 1024 MiB | 每个 TaskManager 进程的上限，至少 64 MiB。 |
| `jvm.worker.memory.max` | 从 TaskManager 的任务堆预算推导 | 每个外部 JVM Worker 的最大堆，显式设置时至少 32 MiB，至多为 TaskManager 进程上限的 75%。 |

大小必须是正整数。纯数字按字节计算。单位支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`，忽略大小写，按 1024 进位。例如 `512 m` 和 `512MiB` 都表示 536870912 字节。即使未指定 `--serve`，非法值也会导致启动失败。

JobManager 启动外部 JVM Worker 时使用自己读到的 TaskManager 配置。建议两个进程共用一份 TOML。默认的 `-Xmx` 取任务堆的整 MiB 数，限制在 32 至 512 MiB 内，并且不超过 TaskManager 上限的一半。`-Xms` 取 64 MiB 和 `-Xmx` 中的较小值。每个 Worker 独立应用堆上限，多实例部署时需为所有子进程预留内存。

常驻进程每 500 ms 读取 Linux `/proc/self/status` 中本进程的 `VmRSS`。达到上限的 85% 时，JobManager 拒绝新作业并对 REST 提交返回 HTTP 503，TaskManager 拒绝新槽位和任务。已运行的作业可继续执行，回落到 85% 以下后自动恢复准入。达到上限时进程记录错误并以退出码 `137` 退出。采样失败时保留上一次的准入状态并告警。

### RPC、任务槽与心跳

以下各项只在常驻模式下读取。端口先按 `u64` 解析，再转换为 `u16`，取值范围为 `0..=65535`。心跳时间使用整数毫秒，例如 `250`。

| 键名 | 类型 | 默认值 | 适用角色 | 说明 |
| --- | --- | --- | --- | --- |
| `jobmanager.rpc.address` | 字符串 | `"127.0.0.1"` | 两者 | JobManager 绑定的主机地址，也是 TaskManager 查找管理端点时解析的主机地址。 |
| `jobmanager.rpc.port` | `u16` | `6123` | 两者 | JobManager 监听端口。TaskManager 需要使用实际的监听端口。 |
| `taskmanager.rpc.address` | 字符串 | `"127.0.0.1"` | TaskManager | 本进程的 RPC 绑定地址。 |
| `taskmanager.rpc.port` | `u16` | `0` | TaskManager | 本进程的 RPC 监听端口。绑定时传入 `0` 由操作系统分配端口。 |
| `taskmanager.resource-id` | 字符串 | 自动生成 | TaskManager | 注册执行器时使用的资源标识。原生 YARN 启动时可由 `FLINK_TASKMANAGER_RESOURCE_ID` 覆盖。 |
| `taskmanager.numberOfTaskSlots` | `u32` | `2` | TaskManager | 向资源管理器注册的任务槽数。按 `u64` 读取后转换为 `u32`，必须大于 0。 |
| `heartbeat.timeout` | `u64` | `3000` ms | JobManager | 资源管理器判定执行器心跳超时的时长，必须大于 0。 |
| `heartbeat.interval` | `u64` | `250` ms | TaskManager | 执行器两次心跳调用之间的等待时间，必须大于 0。 |

常驻 JobManager 通过 [`StandaloneRpcCluster::bind_with_guard`](../../crates/flink-cluster/src/standalone.rs) 把 `heartbeat.timeout` 传给 `DistributedResourceManager::start`。TaskManager 把 `heartbeat.interval` 传给 `DistributedTaskExecutor::start_with_resources`，由执行器定期上报心跳。[资源管理器](../../crates/flink-runtime-control/src/distributed.rs)每隔超时时长的三分之一检查一次，间隔至少为 1 ms。若自注册或上次心跳以来已达到超时时长，资源管理器会移除该执行器并通知已注册的 JobMaster。

这两个进程键不会创建 M9 的[主动心跳服务](#主动心跳)。[`flink-rpc` 的 `DefaultHeartbeatManager`](../../crates/flink-rpc/src/heartbeat.rs) 只记录和应答受监控目标的心跳。

### REST 监听地址

常驻 JobManager 优先使用命令行参数 `--rest-addr HOST:PORT`，其次读取 TOML 中的 `rest.addr`。如果两者均未指定，则分别读取 `rest.address` 和 `rest.port`，默认值为 `127.0.0.1` 和 `8081`。REST API 与 Web UI 共用该地址。详见[命令行接口（CLI）与 REST API](cli.md#选择服务端)。

### 作业执行延迟

| 键名 | 类型 | 默认值 | 适用角色 | 说明 |
| --- | --- | --- | --- | --- |
| `execution.step-delay-ms` | `u64` | `0` ms | JobManager | 源执行相邻两步之间的等待时间。设为 `0` 时不额外等待。 |

`POST /v1/jobs` 优先使用作业图中的 `step_delay_ms`，省略该字段时才使用集群设置。例如，启动 JobManager 时传入 `-Dexecution.step-delay-ms=10` 后，可以在单个请求中指定 `"step_delay_ms": 0` 取消等待。

### 检查点目录

| 键名 | 类型 | 默认值 | 适用角色 | 说明 |
| --- | --- | --- | --- | --- |
| `checkpoint.dir` | 路径字符串 | 未设置 | JobManager | 常驻模式下，按作业在 `<checkpoint.dir>/<job id>` 创建 `FsCompletedCheckpointStore`。未设置时使用内存中的 `StandaloneCompletedCheckpointStore`。 |

两种存储的保留数均为 2，由入口代码传入。文件系统实现为 [`LocalFileSystem`](../../crates/rh-common-fs/src/lib.rs)，接受本地路径和绝对 `file://` 路径。示例中的相对路径以 JobManager 的工作目录为起点。设置目录只决定已完成检查点的存放位置，不会选择状态后端或启用周期检查点。

## TOML 的解析与读取

[`rh-common-config` 的 `Configuration`](../../crates/rh-common-config/src/lib.rs) 在内部保存从键到字符串的映射。`Configuration::load_toml(path)` 将文件读为字符串，再调用 `Configuration::from_toml(input)`。后者也可直接解析内存中的 TOML 文本。

嵌套表逐层展开为点分键。上例中 `[jobmanager.rpc]` 下的 `port = 6123` 展开为 `jobmanager.rpc.port`，保存的值为字符串 `"6123"`。TOML 字符串保留解析后的内容，其他非表值使用 `to_string()` 转换。

以下两项展开后都指向 `a.b`，加载时会返回 `ErrorCode::Config`，错误消息为 `ambiguous key a.b`。

```toml
'a.b' = 1
[a]
b = 2
```

| 方法 | 返回类型 | 行为 |
| --- | --- | --- |
| `get_string(key)` | `Option<&str>` | 返回保存的字符串切片，键缺失时返回 `None`。 |
| `get_u64(key)` | `Result<Option<u64>>` | 按无符号 64 位整数解析。 |
| `get_usize(key)` | `Result<Option<usize>>` | 按目标平台的 `usize` 解析。 |
| `get_bool(key)` | `Result<Option<bool>>` | 解析 `true` 或 `false`。 |
| `set(key, value)` | `Option<String>` | 写入 `value.to_string()`，返回被替换的旧值。首次写入返回 `None`。 |

三个类型化读取方法在键缺失时返回 `Ok(None)`，解析成功时返回 `Ok(Some(value))`，解析失败时返回 `ErrorCode::Config`。例如，`heartbeat.interval = "250 ms"` 能作为字符串加载，但 TaskManager 在常驻模式中读取它时无法将其解析为 `u64`。单元测试 `nested_settings_and_invalid_values` 覆盖嵌套表、缺失值、非法整数和键名冲突。

### 测试配置与进程配置

配置加载成功只表示 TOML 可解析且展开后的键没有冲突。进程仅使用当前角色和启动模式读取的键。

| 来源 | 配置项及用途 |
| --- | --- |
| [`m2_process_smoke.rs`](../../crates/flink-it/tests/m2_process_smoke.rs) | `jobmanager_and_taskmanager_bootstrap_from_toml` 写入 `log.level`、`jobmanager.rpc.address`、`jobmanager.rpc.port` 和 `taskmanager.rpc.port`。测试自身读取两个端口。子进程只完成引导，不读取 RPC 地址和端口。这些 RPC 键在常驻模式下生效。 |
| [`workspace_contract.rs`](../../crates/flink-it/tests/workspace_contract.rs) | `workspace_contract_smoke` 用 `job.name` 构造 `JobOverview`，两个进程都不读取该键。 |
| [`rh-common-config` 单元测试](../../crates/rh-common-config/src/lib.rs) | `task.name`、`task.slots`、`task.enabled` 和冲突示例 `a.b` 仅用于验证配置解析。`missing` 是用于查询缺失值的键名。 |

[`m2_distributed_failover.rs`](../../crates/flink-it/tests/m2_distributed_failover.rs) 使用环境变量 `FLINK_IT_FAILOVER_ROLE`、`FLINK_IT_FAILOVER_PORT` 和 `FLINK_IT_FAILOVER_IN_FLIGHT` 在测试子进程之间传递参数。这些变量也不由 `flink-cluster` 读取。

## M9 组件配置

先确认谁读取配置。把键写入 `flink.toml` 只能让它进入 `Configuration`。常驻 JobManager 和 TaskManager 不会据此选择状态后端、创建 Blob 服务、启用主动心跳、切换 Shuffle 或改变屏障模式。

| 配置来源 | 读取入口 | 生效方式 |
| --- | --- | --- |
| 进程 TOML | [`flink-cluster` 启动入口](../../crates/flink-cluster/src/lib.rs) | 按角色读取[进程配置项](#进程读取的配置项)，包括 `heartbeat.timeout` 和 `heartbeat.interval`。 |
| 状态后端配置键 | `SpillableOptions::from_configuration` 或两个后端各自的 `from_config` | 应用显式调用解析器，并用解析结果构造后端。 |
| Rust 结构体字段与构造参数 | Blob、主动心跳、压缩、Hybrid Shuffle 和检查点协调器的 Rust API | 由调用方传入，**不是进程 TOML 配置项**。 |

### 可溢写堆状态后端

[`SpillableOptions::from_configuration(&config)`](../../crates/flink-statebackend-heap-spillable/src/config.rs) 从 `rh_common_config::Configuration` 读取 `state.backend.spillable.*`。也可以直接调用 [`SpillableStateBackend::from_configuration(&config)`](../../crates/flink-statebackend-heap-spillable/src/backend.rs) 构造后端。下表列出完整键名，多个同义键同时存在时，按表中从左到右的顺序取第一个存在的值。

| 键名及别名 | 默认值 | 含义 |
| --- | --- | --- |
| `state.backend.spillable.memory-budget-bytes`、`state.backend.spillable.memory-budget` | 64 MiB | 单个键控后端常驻的序列化热条目上限，不含索引、临时序列化缓冲区及快照引用。 |
| `state.backend.spillable.spill-trigger-ratio` | `0.85` | 占用超过预算的这一比例时，触发最近最少使用（LRU）淘汰。 |
| `state.backend.spillable.target-memory-ratio` | `0.65` | 每轮淘汰希望降到的预算比例。 |
| `state.backend.spillable.spill-dir` | 系统临时目录 | 私有溢写目录的父目录。接受非空本地路径或 `file:///` 绝对路径，拒绝远端 URI。 |
| `state.backend.spillable.max-segment-size-bytes`、`state.backend.spillable.max-segment-size`、`state.backend.spillable.chunk-size` | 16 MiB | 超出此大小前切换到新文件，单条超大记录独占一个文件。 |
| `state.backend.spillable.compact-tombstone-ratio` | `0.5` | 按已失效字节占物理溢写字节的比例决定何时压实文件。 |
| `state.backend.spillable.async-spill-enabled` | `false` | 允许后台线程执行溢写。写入时仍强制执行内存上限。 |
| `state.backend.spillable.verify-checksums` | `true` | 读取本地溢写记录时校验 CRC。检查点的 CRC 始终校验。 |

两个大小都必须是 `1..=i64::MAX` 范围内的整数字节数，支持 `128 kb`、`2 MiB` 等二进制单位。三个比例均须在 `(0, 1]` 内，且 `target-memory-ratio` 必须严格小于 `spill-trigger-ratio`。布尔值接受大小写不敏感的 `true` 和 `false`。校验失败返回 `ErrorCode::Config`。

例如，应用可以用 `Configuration::from_toml` 解析以下内容，再把结果传给后端。这里的别名与完整键使用相同的单位。

```toml
[state.backend.spillable]
memory-budget = "2 MiB"
spill-trigger-ratio = 0.9
target-memory-ratio = 0.4
chunk-size = "128 kb"
async-spill-enabled = true
```

### RocksDB 与 ForSt 的配置解析器

[`RocksDBConfigurableOptions::from_config`](../../crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs) 和 [`ForStConfigurableOptions::from_config`](../../crates/flink-state-forst/src/forst_configurable_options.rs) 接收可迭代的字符串键值对，忽略不识别的键。把结果分别传入 [`RocksDBStateBackend::with_configurable_options`](../../crates/flink-state-rocksdb/src/lib.rs) 或 [`ForStStateBackend::with_configurable_options`](../../crates/flink-state-forst/src/lib.rs)。下列默认值适用于显式选用这两个配置解析器的场景，原有 `RocksDBOptions` 和 `ForStOptions` 保留各自的默认值。

两个解析器都读取 `execution.checkpointing.incremental`，默认 `false`。只在该键缺失时读取旧别名 `state.backend.incremental`，与键的遍历顺序无关。

| RocksDB 键名 | ForSt 键名 | 默认值 | 含义或约束 |
| --- | --- | --- | --- |
| `state.backend.rocksdb.writebuffer.size` | `state.backend.forst.writebuffer.size` | 64 MiB | 单个写缓冲区大小。 |
| `state.backend.rocksdb.writebuffer.count` | `state.backend.forst.writebuffer.count` | `2` | 写缓冲区数量上限，与单个大小的乘积不能溢出 `u64`。 |
| `state.backend.rocksdb.writebuffer.number-to-merge` | `state.backend.forst.writebuffer.number-to-merge` | `1` | 合并所需的最少写缓冲区数，不能超过 `writebuffer.count`。 |
| `state.backend.rocksdb.block.cache-size` | `state.backend.forst.block.cache-size` | 8 MiB | 块缓存大小。 |
| `state.backend.rocksdb.block.blocksize` | `state.backend.forst.block.blocksize` | 4 KiB | 数据块大小。 |
| `state.backend.rocksdb.block.metadata-blocksize` | `state.backend.forst.block.metadata-blocksize` | 4 KiB | 元数据块大小。 |
| `state.backend.rocksdb.use-bloom-filter` | `state.backend.forst.use-bloom-filter` | `false` | 是否使用布隆过滤器。 |
| `state.backend.rocksdb.bloom-filter.bits-per-key` | `state.backend.forst.bloom-filter.bits-per-key` | `10.0` | 每个键的位数，须为有限正数。 |
| `state.backend.rocksdb.compaction.style` | `state.backend.forst.compaction.style` | `LEVEL` | 接受 `LEVEL`、`UNIVERSAL`、`FIFO`，忽略大小写。 |
| `state.backend.rocksdb.thread.num` | `state.backend.forst.thread.num` | `2` | 后台线程数上限。 |
| `state.backend.rocksdb.files.open` | `state.backend.forst.files.open` | `-1` | `-1` 表示不限，其他值须为正的 32 位有符号整数。 |
| `state.backend.rocksdb.compaction.level.target-file-size-base` | `state.backend.forst.compaction.level.target-file-size-base` | 64 MiB | 压实输出文件的基准大小。 |
| `state.backend.rocksdb.compaction.level.max-size-level-base` | `state.backend.forst.compaction.level.max-size-level-base` | 256 MiB | 层容量的基准大小。 |

公共键中的大小须为正数，支持整数字节数或二进制单位，最大为 `i64::MAX` 字节。写缓冲区数量、合并数量和线程数须在 `1..=i32::MAX` 内。布尔值接受 `true` 和 `false`，忽略大小写。

#### 仅 RocksDB 读取的键

| 键名 | 默认值 | 含义或约束 |
| --- | --- | --- |
| `state.backend.rocksdb.write.sync-wal` | `false` | 默认在内存中合并写入，按批次刷盘，并在检查点和保存点时持久化待写数据。设为 `true` 时，每次写入都同步更新本地 `MANIFEST`。 |
| `state.backend.rocksdb.bloom-filter.block-based-mode` | `false` | 按块构建布隆过滤器。 |
| `state.backend.rocksdb.compaction.level.use-dynamic-size` | `false` | 使用动态层容量。 |
| `state.backend.rocksdb.block.cache-index-and-filter-blocks` | `true` | 缓存索引和过滤器块。 |
| `state.backend.rocksdb.compaction.level0-file-num-compaction-trigger` | `4` | 触发压实的 L0 文件数，范围为 `2..=i32::MAX`。 |
| `state.backend.rocksdb.use-hard-links-for-incremental-sst` | `true` | 暂存增量 SST 时优先使用硬链接，失败时复制。关闭后直接复制。 |

`write.sync-wal` 和表中最后三项属于 Rust 引擎扩展。[`RocksDBConfigurableOptions` 工厂](../../crates/flink-state-rocksdb/src/backend.rs)保留原有本地路径，将写批次上限限制在合并所需的缓冲区字节数内。

常驻集群入口会校验 `state.backend.rocksdb.write.sync-wal` 的布尔值。应用仍需用解析结果构造 RocksDB 后端。默认模式下，故障时尚未刷盘的写入可能丢失。作业应从已完成的检查点或保存点恢复。开启逐次同步后，即使尚未创建快照，重新打开同一本地数据库也能读回已成功写入的数据。

#### 仅 ForSt 读取的键

| 键名 | 默认值 | 含义或约束 |
| --- | --- | --- |
| `state.backend.forst.cache.size-based-limit` | `0` | 磁盘缓存容量上限，为 0 时关闭此约束。 |
| `state.backend.forst.cache.reserve-size` | 256 MiB | 磁盘缓存预留空间，不能超过已启用的容量上限。 |
| `state.backend.forst.write-batch-size` | 2 MiB | 写批次的字节阈值，设为 0 时仅使用合并缓冲区的字节上限。 |
| `state.backend.forst.executor.read-io-parallelism` | `3` | 读 I/O 并行度，范围为 `1..=i32::MAX`。 |
| `state.backend.forst.executor.write-io-parallelism` | `1` | 写 I/O 并行度，范围为 `1..=i32::MAX`。 |
| `state.backend.forst.executor.inline-coordinator` | `false` | 是否内联执行协调工作。 |

前三项允许 0，最大为 `i64::MAX` 字节。[`LocalForStDatabase`](../../crates/flink-state-forst/src/database.rs) 使用写批次字节阈值限制写缓冲区大小，执行器的批次请求数单独计算。磁盘缓存限制为远端主存储预留。

> **实现范围**　两种本地分段引擎都会校验块表、布隆过滤器和多层压实选项。当前文件格式没有原生块表、布隆过滤器或 LSM 层级，三种压实风格都使用现有的有序段合并逻辑。解析成功不代表所有原生引擎行为都已生效。

### Blob 服务

[`BlobServerConfig::new(cache_dir, max_cache_bytes, max_cache_entries)`](../../crates/flink-runtime-control/src/blob/blob_server.rs) 的三个参数分别指定本地缓存父目录、总字节上限和条目数上限，均需显式传入，不是进程 TOML 配置项。缓存按 LRU 淘汰。条目上限为 0 或单个 Blob 超过字节上限时跳过缓存。

持久化位置由传给 `BlobServer::new(config, store)` 的存储实现决定。使用 [`FileSystemBlobStore::new(registry, storage_dir)`](../../crates/flink-runtime-control/src/blob/file_system_blob_store.rs) 时，文件系统注册表解析存储目录。服务重启后可以从该目录重新读取 Blob。本地缓存目录可独立清理。

### 主动心跳

[`HeartbeatServicesImpl::new(heartbeat_interval, heartbeat_timeout, failed_rpc_requests_until_unreachable)`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_services.rs) 的参数由 Rust 调用方提供，不是进程 TOML 配置项。

- 前两项为 `Duration`，须满足 `0 < heartbeat_interval <= heartbeat_timeout`，且能从当前时刻计算出有效的超时截止时间。
- 连续 RPC 失败次数阈值为正整数，或用 `FAILED_RPC_DETECTION_DISABLED`（`-1`）关闭按失败次数判定不可达的机制。成功调用会清零失败计数，超时检测独立生效。

将服务传入 [`DistributedResourceManager::start_with_heartbeat_services`](../../crates/flink-runtime-control/src/distributed.rs) 后，资源管理器使用 [`HeartbeatManagerImpl` 的发送端变体 `HeartbeatManagerSenderImpl`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_manager_impl.rs) 定期探测已注册的执行器。执行器收到有效探测后停止主动上报，改为应答。每个目标由独立的[`HeartbeatMonitorImpl`](../../crates/flink-runtime-control/src/heartbeat/heartbeat_monitor.rs)监控。超时或判定不可达时，资源管理器移除该执行器并通知 JobMaster。

### 网络压缩与 Hybrid Shuffle

以下两种结构体均由 Rust API 传入，不是进程 TOML 配置项。完整的压缩判定、文件生命周期和测试见[批处理 Shuffle](../ops/batch/batch_shuffle.md)。

- [`CompressionConfig`](../../crates/flink-network/src/compression/mod.rs) 默认使用 `codec = CompressionCodec::None`、`min_compression_ratio = 0.0`、`zstd_level = zstd::DEFAULT_COMPRESSION_LEVEL`、`max_decompressed_size = MAX_FRAME_SIZE`（8 MiB）。可传给 `TcpShuffleEnvironment::bind_with_compression`。阈值取 `[0, 1]`，计入元数据后必须严格缩小并达到阈值才使用压缩结果。
- [`HybridShuffleConfig`](../../crates/flink-network/src/partition/hybrid/mod.rs) 的五个字段均需指定。`memory_budget_bytes` 为所有子分区共享的常驻负载预算，必须大于 0。`buffer_size` 为分段字节数，范围为 `1..=MAX_FRAME_SIZE`。`spilling_strategy` 选择 `Full` 或 `Selective`，`data_dir` 指定本地目录，`compression` 提供落盘压缩配置并接受 `CompressionConfig::validate()` 校验。

### 检查点对齐方式

[`CheckpointCoordinatorConfig::alignment`](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 是 Rust 字段，不是进程 TOML 配置项。`CheckpointAlignment` 控制普通检查点的屏障模式。

| 枚举值 | 行为 |
| --- | --- |
| `Aligned`（默认） | 发出对齐屏障。 |
| `Unaligned` | 直接发出非对齐屏障，任务可将输入通道与输出子分区的在途数据纳入快照。 |
| `AlignedWithTimeout(Duration)` | 从分发屏障开始计时。延迟到期仍未收齐确认时，切换为非对齐模式。延迟为 `Duration::ZERO` 时直接使用非对齐模式。 |

切换模式不会延长整个检查点的 `checkpoint_timeout`。保存点始终对齐。详见[协调器测试](../../crates/flink-runtime-control/src/tests/checkpoint/unaligned.rs)和[非对齐恢复集成测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)。

## 外部资源与 GPU 发现

M12 的 [`flink-external-resources`](../../crates/flink-external-resources/src/lib.rs) 通过 [`GpuDriverOptions::from_configuration`](../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver_options.rs) 读取以下两项字符串配置。应用将 `Configuration` 传给 `GpuDriver::new` 或 `GpuDriverFactory.create_external_resource_driver` 时生效。仅把这些键写入进程 TOML 不会启动 GPU 发现。

### GPU 发现脚本配置项

| 驱动短键 | 完整键名 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `discovery-script.path` | `external-resource.gpu.param.discovery-script.path` | `plugins/external-resource-gpu/nvidia-gpu-discovery.sh` | 对应 `GpuDriverOptions::DISCOVERY_SCRIPT_PATH`。路径不能为空或全为空白。驱动创建时检查文件，Unix 上还检查执行权限。 |
| `discovery-script.args` | `external-resource.gpu.param.discovery-script.args` | 空字符串，无附加参数 | 对应 `GpuDriverOptions::DISCOVERY_SCRIPT_ARG`。按空白字符拆分，依次附加在请求数量之后，不经 Shell 展开。 |

驱动分别解析路径和参数，每项都先读短键，短键缺失时才读完整键。举例来说，若短键 `discovery-script.path` 为空字符串，即使完整键指向可执行脚本，解析仍会失败。若短键 `discovery-script.args` 为空字符串，脚本只会收到请求数量。

两个路径键都缺失时，驱动使用 `GpuDriverOptions::DEFAULT_DISCOVERY_SCRIPT_PATH`。绝对路径直接使用。相对路径以进程的 `FLINK_HOME` 为基准，未设置时以当前工作目录为基准。TOML 文件所在目录不参与路径解析。[Rust-Flink 发行包](../try-flink/local_installation.md#组装发行目录)默认不包含发现脚本。

### 使用 NVIDIA 发现脚本

例如，将以下内容加入 `flink.toml`，使用工作区随附的 [NVIDIA 发现脚本](../../tools/flink-2.0.0/plugins/external-resource-gpu/nvidia-gpu-discovery.sh)。该脚本需要同目录的 [`gpu-discovery-common.sh`](../../tools/flink-2.0.0/plugins/external-resource-gpu/gpu-discovery-common.sh) 和可用的 `nvidia-smi`。附加参数由脚本解释。

```toml
[external-resource.gpu.param.discovery-script]
path = "/workspace/rust-flink/tools/flink-2.0.0/plugins/external-resource-gpu/nvidia-gpu-discovery.sh"
args = "--enable-coordination-mode --coordination-file /var/tmp/flink-gpu-coordination"
```

上例启用脚本的协调模式。`--coordination-file` 指定多个进程共用的记录文件。脚本使用 `flock` 加锁并记录设备编号和父进程 ID。请确保该文件可写。若不需要协调，可省略 `args`。这两个选项由 NVIDIA 脚本处理，使用其他脚本时应按其参数约定填写。

可以先在应用中检查解析结果。`discovery_script_path` 是 `PathBuf`，`discovery_script_args` 是 `Vec<String>`。下面的代码检查最终路径和拆分后的参数，可用于排查短键覆盖完整键的问题。此步骤不访问脚本文件，也不执行脚本。

```rust
use flink_external_resources::GpuDriverOptions;
use rh_common_config::Configuration;

let config = Configuration::load_toml("flink.toml")?;
let options = GpuDriverOptions::from_configuration(&config)?;
assert_eq!(
    options.discovery_script_path,
    std::path::PathBuf::from(
        "/workspace/rust-flink/tools/flink-2.0.0/plugins/external-resource-gpu/nvidia-gpu-discovery.sh",
    ),
);
assert_eq!(options.discovery_script_args, [
    "--enable-coordination-mode",
    "--coordination-file",
    "/var/tmp/flink-gpu-coordination",
]);
```

### 发现数量与任务槽配额

发现数量由 `ExternalResourceRegistry::register_driver` 的 `amount` 参数指定。若 `amount` 为 `2`，驱动将 `2` 作为第一个参数，后面才是上例中的三个参数。不要在 `args` 中重复填写数量。

[`GpuDriver`](../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver.rs) 将脚本执行超时设为 10 秒，标准输出首行上限设为 1 MiB。两者都是驱动内的常量。脚本成功退出后，注册表按去重后的实际发现数建立资源池，最多注册 `amount` 个设备。脚本非零退出时注册失败，详见[发现设备](./advanced/external_resources.md#发现设备)。

每个槽的设备配额由 `allocate_slot` 的 `quotas` 参数指定。[`taskmanager.numberOfTaskSlots`](#rpc任务槽与心跳) 只控制任务槽数。例如，两个槽同时各申请一块 GPU 时，驱动实际发现的设备至少要有两块。`release_slot` 将设备归还给本 TaskManager 的注册表，不会修改 NVIDIA 脚本的进程协调文件。有关超额拒绝和算子如何取得设备句柄，请参阅[外部资源框架](./advanced/external_resources.md)。

## 通过 Rust API 配置组件

以下选项由调用方在构造组件时提供，不是进程 TOML 配置项。有关各后端的选择、快照和恢复，请参阅[状态后端](../ops/state/state_backends.md)。

### RocksDB 状态后端

[`flink-state-rocksdb` 的 `RocksDBOptions`](../../crates/flink-state-rocksdb/src/lib.rs) 可传给 `RocksDBStateBackend::embedded(options)`。

| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `incremental_checkpoints` | `bool` | `false` | 默认写全量快照。开启后可复用已确认的 SST。 |
| `local_db_paths` | `Vec<PathBuf>` | 空列表 | 为空时在系统临时目录下使用 `flink-state-rocksdb`。提供多个根目录时，按键组起点对目录数取余选择。 |
| `write_batch_size` | `Option<u64>` | `None`，实际为 256 KiB | 本地写批次的目标字节数。没有进行中的检查点时，编码后的批次达到阈值就写入 SST。 |

使用 [`EmbeddedRocksDBFactory`](../../crates/flink-state-rocksdb/src/backend.rs) 时，[`Database::open`](../../crates/flink-state-rocksdb/src/database.rs) 通过 [`RocksDBTuning::batch_limit`](../../crates/flink-state-rocksdb/src/tuning.rs) 计算批次上限。`write_batch_size` 为 `None` 时的目标为 `256 * 1024` 字节，实际值不超过所有写缓冲区的总预算。可通过 `with_tuning` 传入 `RocksDBTuning`，其 `write_sync_wal` 字段与 [`state.backend.rocksdb.write.sync-wal`](#仅-rocksdb-读取的键) 含义相同，默认均为 `false`。

### ForSt 状态后端

[`flink-state-forst`](../../crates/flink-state-forst/src/lib.rs) 的 `ForStOptions` 只有一个字段 `incremental_checkpoints: bool`，默认值为 `false`。使用 `LocalForStFactory` 时，可在工厂或 `ForStStateBackend` 上调用 `with_incremental_checkpoints(true)`。

`ForStMemoryConfiguration` 定义以下内存参数。

| 字段 | 类型 | 默认值 | 含义 |
| --- | --- | --- | --- |
| `use_managed_memory` | `bool` | `true` | 是否使用托管内存。 |
| `fixed_memory_per_slot` | `Option<u64>` | `None` | 每个任务槽的固定内存预算。 |
| `write_buffer_ratio` | `f64` | `0.5` | 写缓冲区占比。 |
| `high_priority_pool_ratio` | `f64` | `0.1` | 高优先级池占比。 |
| `partitioned_index_filters` | `bool` | `true` | 是否使用分区索引和过滤器。 |

令 `w = write_buffer_ratio`，`h = high_priority_pool_ratio`。`validate()` 要求同时满足 `0 < w < 1`、`0 < h < 1`、`2 * w / (3 - w) + h < 1`，且 `fixed_memory_per_slot` 不能为 `Some(0)`。违反条件时返回 `ErrorCode::Config`。单元测试 `cache_capacity_includes_write_buffers` 检查默认值、超出预算的比例和 `NaN`。

> **当前实现边界：** [本地 ForSt 工厂](../../crates/flink-state-forst/src/backend.rs)会校验内存配置，尚未按这些比例分配缓存或预留托管内存。

### 异步状态请求

[`AsyncExecutionController::new(executor, max_parallelism, batch_size)`](../../crates/flink-streaming-runtime/src/async_execution.rs) 接收状态执行器、最大并行度（`i32`，范围为 `1..=32768`）和批次大小（`NonZeroUsize`）。批次大小由调用方指定。

就绪请求不足一批时，`trigger_if_needed(false)` 立即返回 `Ok(None)`。`trigger_if_needed(true)` 允许执行不足一批的请求。两者在就绪队列为空时都返回 `Ok(None)`，每次最多取出 `batch_size` 个请求。

### 检查点协调器

[`flink-runtime-control` 的 `CheckpointCoordinatorConfig`](../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 使用 `Duration` 表示时间。

| 字段 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `alignment` | `CheckpointAlignment` | `Aligned` | 普通检查点的初始屏障模式，支持[非对齐和对齐超时切换](#检查点对齐方式)。 |
| `checkpoint_interval` | `Duration` | 60 s | 周期调度间隔。调用 `start_checkpoint_scheduler()` 时必须大于 0。 |
| `checkpoint_timeout` | `Duration` | 600 s | 单次检查点的超时时间，必须大于 0。 |
| `min_pause_between_checkpoints` | `Duration` | `Duration::ZERO` | 上次完成到下一次周期触发之间的最短间隔。手动触发不检查此间隔。 |
| `max_concurrent_checkpoints` | `usize` | `1` | 同时进行的检查点上限，必须大于 0。 |
| `tolerable_failed_checkpoints` | `u32` | `0` | 为作业失败策略提供的容忍次数。当前协调器记录失败次数，尚未按该字段自动判定作业失败。 |

在 [`distributed` 模块](../../crates/flink-runtime-control/src/distributed.rs)中，`RPC_TIMEOUT` 为 10 s。`Job::rebuild_coordinator` 将 `checkpoint_timeout` 覆盖为 `RPC_TIMEOUT / 2`（5 s），其余字段沿用默认值。直接提交的分布式计数作业通过 `DistributedClusterClient::trigger_checkpoint` 手动触发检查点，不自动启动周期调度器。对于指定了检查点间隔的作业图，[REST 提交处理器](../../crates/flink-cluster/src/rest/job_submit_handler.rs)会按间隔调用该接口。

### TCP RPC 与 Shuffle

两种协议都用大端 `u32` 记录帧体长度。下表的长度上限均不含这 4 个字节。

| crate | 常量 | 值 | 作用范围 |
| --- | --- | --- | --- |
| [`flink-rpc`](../../crates/flink-rpc/src/tcp/wire.rs) | `MAX_FRAME_SIZE` | 8 MiB | `pub(crate)`，限制 RPC 请求和响应的帧体大小。 |
| [`flink-rpc`](../../crates/flink-rpc/src/tcp/mod.rs) | `MAX_IN_FLIGHT` | `64` | `pub(crate)`，限制单条网关连接上的在途请求数。 |
| [`flink-network`](../../crates/flink-network/src/tcp/wire.rs) | `MAX_FRAME_SIZE` | 8 MiB | `pub`，包括帧类型标签和元数据。 |
| [`flink-network`](../../crates/flink-network/src/tcp/wire.rs) | `MAX_BUFFER_SIZE` | 8,388,590 字节 | `pub(super)`，等于 `MAX_FRAME_SIZE - 1 - RESPONSE_HEADER`，扣除 1 字节标签和 17 字节响应头。 |

[`TcpShuffleEnvironment::bind(address, total_segments, segment_size, initial_credit)`](../../crates/flink-network/src/tcp/environment.rs) 要求显式提供监听地址和以下参数。

| 参数 | 类型 | 约束 |
| --- | --- | --- |
| `total_segments` | `usize` | 网络缓冲池的内存段总数，必须大于 0。 |
| `segment_size` | `usize` | 每段的字节数，必须大于 0 且不超过 `MAX_BUFFER_SIZE`。 |
| `initial_credit` | `i32` | 每条输入通道的初始 Credit，必须大于 0 且不超过 `total_segments`。 |

[`DefaultNetworkBufferPool::new`](../../crates/flink-network/src/pool.rs) 还要求 `total_segments * segment_size` 不溢出且不超过 `isize::MAX`。`LocalBufferPool::new(network, required, max)` 要求 `0 < required <= max`，且全局池仍有足够的可预留内存段。

计算容量时要考虑所有通道。每条输入通道预留 `initial_credit` 段，每个[输出子分区](../../crates/flink-network/src/pipeline.rs)至少预留 1 段。例如，同一缓冲池中有 2 条输入通道和 3 个输出子分区，若初始 Credit 为 4，仅这两类预留就需要 `2 * 4 + 3 = 11` 段。

其他主题见[文档首页](../README.md)。
