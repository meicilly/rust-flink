# 部署与运维配置项参考

修改配置前，先确定它由谁读取。同一个内存键可以用于申请新容器，也可以用于设置本机进程的预算。给已运行的会话提交作业时，客户端不会重新配置集群进程。

| 要配置的对象 | 配置入口 | 何时生效 |
| --- | --- | --- |
| [Standalone 集群](resource-providers/standalone.md) | 启动时传入的 `jm.toml`、`tm.toml`，或发行版脚本使用的 `conf/config.toml` | 相应进程启动时 |
| [YARN](resource-providers/yarn.md) 或 [Kubernetes](resource-providers/kubernetes.md) 资源 | 部署命令的命名选项与 `-D键=值` | 创建部署计划、申请资源时 |
| 并行度、恢复路径、作业名称 | 作业图、作业包配置与 `flink run` 选项 | 提交该作业时 |
| 状态后端的写缓冲、缓存和溢写 | 应用交给相应状态后端的配置 | 创建后端时 |
| 证书、令牌、JDK 和桥接依赖 | 受保护的凭据文件或对应进程的环境变量 | 客户端或服务启动、建立连接时 |

> **Rust-Flink 说明 / 兼容边界**：原生 `flink-jobmanager` 和 `flink-taskmanager` 读取 TOML。它们不会自动加载 Apache Flink 2.0.0 的 `config.yaml`。资源提供者生成的 `config.yaml` 供容器部署使用。文件能解析并不代表所有键都会被当前角色使用。

## 配置文件与优先级

### 可直接启动的本机配置

把下面的内容保存为 `flink.toml`。示例使用回环地址，仅允许本机连接。两种角色可共用同一文件。

```toml
log.level = "info"
cluster.serve = true
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
jobmanager.memory.process.size = "1024m"
rest.address = "127.0.0.1"
rest.port = 8081
taskmanager.rpc.address = "127.0.0.1"
taskmanager.rpc.port = 0
taskmanager.numberOfTaskSlots = 2
taskmanager.memory.process.size = "1024m"
heartbeat.timeout = 3000
heartbeat.interval = 250
checkpoint.dir = "./checkpoints"
jvm.worker.memory.max = "192m"
```

确保原生程序已加入 `PATH`，在第一个终端启动 JobManager。

```bash
mkdir -p ./checkpoints
flink-jobmanager flink.toml --serve
```

在第二个终端进入同一目录，启动 TaskManager。

```bash
flink-taskmanager flink.toml --serve
```

在第三个终端检查进程状态、管理端生效配置（字节值）以及工作节点上报的硬件与内存拆分信息。集群空闲时应有 1 个 TaskManager 和 2 个可用槽。

```bash
curl -fsS http://127.0.0.1:8081/overview
curl -fsS http://127.0.0.1:8081/jobmanager/config
curl -fsS -H 'Accept: application/json' http://127.0.0.1:8081/taskmanagers
flink -m 127.0.0.1:8081 list
```

### 书写与覆盖规则

- TOML 支持点分键和分节写法。`[jobmanager.rpc]` 下的 `port = 6123` 等价于在文件顶层写 `jobmanager.rpc.port = 6123`。同一配置只写一次。分节后的小节名会加在后续键名前，拼接不同示例时尤其要注意。
- 字符串和带单位的大小加引号，整数和布尔值可直接填写。键名区分大小写，例如 `taskmanager.numberOfTaskSlots`。心跳使用整数毫秒，`250` 合法，`"250 ms"` 不能作为进程心跳间隔。
- 直接运行原生进程时，可通过位置参数或 `--config <TOML文件>` 传入配置文件，并支持在命令行重复传入 `-Dkey=value`、`-D key=value` 或 `--config key=value` 覆盖配置。未指定文件时使用进程默认值；指定文件后先加载 TOML 文件，再按命令行出现顺序依次应用覆盖值。显式 `--serve` 可以覆盖文件中的 `cluster.serve = false`。
- 部署命令中，命名选项与同名动态配置并存时以动态配置为准。重复传入同一个 `-D` 键时，最后一个值生效。独立的部署子命令可使用 `--dry-run --output json` 核对计划。
- `flink run` 读取作业包时，优先级从低到高为目录内的 `config.json`、包内的 `configuration`、命令行动态配置。专用的 `-p`、`-s` 和 `-n` 优先于对应的动态配置。

## 集群、RPC 与日志

下表列出直接启动 Standalone 进程时的默认值。端口接受 0 至 65535 的整数。固定地址部署时，为 JobManager 指定一个工作节点可达的端口。

| 配置键 | 默认值 | 读取方与用途 |
| --- | --- | --- |
| `cluster.serve` | `false` | 两种角色。为 `true` 或传入 `--serve` 时常驻，否则完成启动自检后退出 |
| `log.level` | `"info"` | 两种角色的日志过滤级别，环境变量 `RUST_LOG` 优先 |
| `jobmanager.rpc.address` | `"127.0.0.1"` | JobManager 的绑定地址，也是非高可用模式下 TaskManager 查找管理节点的地址 |
| `jobmanager.rpc.port` | `6123` | JobManager 的 RPC 端口。工作进程要使用实际监听端口 |
| `taskmanager.rpc.address` | `"127.0.0.1"` | TaskManager 本机绑定地址，多机部署时使用其他节点可达的内网地址 |
| `taskmanager.rpc.port` | `0` | 由操作系统分配空闲端口。需要防火墙放行固定端口时显式指定 |
| `taskmanager.resource-id` | 自动生成 | 工作节点注册标识。同一集群内应保持唯一 |
| `taskmanager.numberOfTaskSlots` | `2` | 每个工作进程注册的槽数，必须为正整数。发行版默认文件和两类容器部署命令均设为 `1` |
| `heartbeat.timeout` | `3000` 毫秒 | JobManager 判断工作节点失联的超时时间，必须大于零 |
| `heartbeat.interval` | `250` 毫秒 | TaskManager 上报心跳的间隔，必须大于零。应明显短于超时时间 |
| `execution.step-delay-ms` | `0` | 集群级默认调度步进延迟（非负整数毫秒，`0` 表示不附加人工节流）。优先级：作业提交参数 `step_delay_ms`（或 `-Djob.step-delay-ms`） > 集群配置 `execution.step-delay-ms` > 默认 `0`（详见[内存调优指南](memory/mem_tuning.md)） |

### 发行版脚本的环境变量

| 环境变量 | 默认位置 | 用途 |
| --- | --- | --- |
| `FLINK_HOME` | 发行版根目录 | 确定默认子目录 |
| `FLINK_BIN_DIR` | `$FLINK_HOME/bin` | 优先查找原生程序，找不到时再查 `$FLINK_HOME/lib` |
| `FLINK_CONF_DIR` | `$FLINK_HOME/conf` | 未传配置文件且存在 `config.toml` 时，管理脚本自动传入该文件 |
| `FLINK_LOG_DIR` | `$FLINK_HOME/log` | 后台进程的日志目录 |
| `FLINK_PID_DIR` | `$FLINK_LOG_DIR` | 保存进程号与启动时间，供状态检查和停止命令使用 |
| `RUST_LOG` | 未设置 | 指定日志过滤表达式。若设置无效，启动时会报错 |

启动脚本默认传入 `--serve`。同机管理多个实例时，请分开设置进程号和日志目录，并为各自的 RPC 与 REST 监听地址预留端口。

## REST 与 Web UI

REST API 与 Web UI 共用 JobManager 的监听地址。地址优先级依次为 `--rest-addr HOST:PORT`、`rest.addr`、`rest.address` 与 `rest.port` 的组合。客户端的 `-m` 用来选择连接目标，不会修改服务端绑定地址。

| 配置键或环境变量 | 默认值 | 用途 |
| --- | --- | --- |
| `rest.addr` | 未设置 | Standalone 的完整监听地址，例如 `"127.0.0.1:18085"` |
| `rest.address` | `"127.0.0.1"` | Standalone 监听主机，远程会话客户端也可用它指定目标主机 |
| `rest.port` | `8081` | REST 与 Web UI 的端口 |
| `rest.bind-address` | 容器入口默认回环地址，YARN 应用管理器默认 `0.0.0.0` | 由相应容器入口读取。Native Kubernetes 启动参数显式绑定 `0.0.0.0:8081` |
| `FLINK_WEB_UI_DIR` | 自动查找 | 优先使用指定的静态资源目录。目录应包含可读的 `index.html` |
| `FLINK_WEB_JAR_DIR` | 系统临时目录 | Web UI 上传 JAR 的本地暂存根目录，应限制访问权限 |

> **Rust-Flink 说明 / 兼容边界**：找不到完整的 Web UI 资源时，JobManager 提供内置简版监控页。REST 配置接口只展示部分设置。网页上传归档需要 `unzip`，单实例最多存放 64 个文件，合计最多 32 MiB。网页日志可展示集群活动摘要，诊断进程退出仍需核对主机日志。

![Web UI 中 JobManager 的进程内存预算、REST 地址和端口](../assets/screenshots/memory_jm_config_webui.png)

## 内存配置

| 配置键 | 各入口默认值与最小阈值 | 单位、拆分与生效机制 |
| --- | --- | --- |
| `jobmanager.memory.process.size` | Standalone 默认 `1024m`（1024 MiB），YARN 默认 `1024m`，Native Kubernetes 部署命令默认 `1600m`；最小均为 `64 MiB` | 单个 JobManager 进程内存预算或管理容器配额。`GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 返回生效字节值字符串（默认 `1024 MiB` 对应 `"1073741824"`） |
| `taskmanager.memory.process.size` | Standalone 直接启动默认 `1024m`（1024 MiB），YARN 部署默认 `1728m`，Native Kubernetes 部署命令默认 `1728m`（对应 JobManager `1600m`）；最小均为 `64 MiB` | 单个 TaskManager 进程内存预算或工作容器配额。按 Flink 2.0.0 模型拆分为 `jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap`、`taskHeap` 并随 TaskManager 注册上报，`GET /taskmanagers` 与 `GET /taskmanagers/:id` 的 `hardware` / `memoryConfiguration` 展示真实配置与字节拆分 |
| `jvm.worker.memory.max` | 可选。未配置时按 TaskManager `taskHeap` 预算安全推导（`32`～`512 MiB` 且不超过进程预算的 `50%`，Standalone 默认 `1024 MiB` 下推导为 `245 MiB`；脱离集群的独立基础默认为 `192 MiB`） | 显式范围：`32 MiB` 至 `75% * taskmanager.memory.process.size`（按字节校验后向下取整到整 MiB）。拉起 `JvmOperatorWorkerMain` 时透传 `-Xms` 与 `-Xmx`（初始堆 `-Xms = min(64 MiB, 最大堆)`，保证 `-Xms <= -Xmx`） |

**单位、来源与校验规则**：
- Standalone 原生进程支持二进制单位 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位之间允许空格，纯无单位正整数按**字节**解析），全部按 **`1024` 进制**换算；建议跨环境统一写成 `"1024m"`、`"1728m"` 或 `"2g"`（容器部署命令在无单位时按 MiB 处理，直接读取 YARN 原始配置时无单位值按字节处理）。
- 支持通过 TOML 配置文件及 CLI `-Dkey=value`、`-D key=value`、`--config` 配置；当进程预算为非法值、`0`、负数、溢出或小于 `64 MiB`（或 `jvm.worker.memory.max` 超出允许区间）时，进程启动即报错拒绝。

![命令行校验 64 MiB 进程内存下限并查询生效配置](../assets/screenshots/memory_rss_guardrail_cli.png)

> **Rust-Flink 说明 / 兼容边界**：YARN 和 Kubernetes 原生解析两项进程总内存并下发容器配额。Standalone 在 Linux 上**不使用 `RLIMIT_AS`**，而是每 **`500 ms`** 采样 `/proc/self/status` 的 **`VmRSS`**：达到 **`85%` 软水位**时记录告警并触发背压（JobManager 拒接新作业返回 **`HTTP 503`**，TaskManager 拒接新任务/槽位，`VmRSS` 回落至 `85%` 以下后自动恢复）；达到 **`100%` 硬上限**时记录诊断日志并受控退出，退出码为 **`137`**。TaskManager 的内存拆分用于资源登记与容量规划，进程外 JVM Worker 子进程的堆不计入宿主原生进程 `VmRSS`，生产环境请配合 `cgroup` 或 `systemd` 的 `MemoryMax` 保护整组进程。

详见[内存配置总览](memory/setup_mem.md)、[JobManager 内存详解](memory/setup_jm_mem.md)、[TaskManager 内存详解](memory/setup_tm_mem.md)与[内存调优指南](memory/mem_tuning.md)。

## 状态、检查点与保存点

### 进程目录和作业配置

| 配置键 | 默认值 | 用途与优先级 |
| --- | --- | --- |
| `checkpoint.dir` | 非高可用模式未设置 | JobManager 按作业编号存放已完成检查点。优先于 `state.checkpoints.dir` |
| `state.checkpoints.dir` | 未设置 | Standalone 的备用目录键。文件系统高可用下两键均省略时，使用高可用目录下的 `checkpoints` |
| `state.backend.type` | 直接启动未设置，发行版文件为 `"hashmap"` | 声明后端类型，例如 `hashmap`、`rocksdb`、`forst`。还需由作业实际选用后端 |
| `state.backend.rocksdb.localdir` | 未设置 | 启动时为 RocksDB 准备本地工作目录 |
| `state.backend.forst.localdir` | 未设置 | 启动时为 ForSt 准备本地工作目录 |
| `execution.state-recovery.path` | 未设置 | 客户端指定恢复用保存点目录，`-s` 优先 |
| `execution.state-recovery.ignore-unclaimed-state` | `false` | 恢复时是否跳过无法匹配的旧状态。与 `-n` 对应，使用时必须有恢复路径 |

Standalone 的目录使用本地路径或绝对 `file:///` 地址。相对路径以进程的工作目录为准。未指定持久化目录且未启用高可用时，已完成检查点保存在内存中。该入口的内存存储和文件存储均保留最近两份已完成检查点。保存点目录必须与检查点目录分离，两者不能互相包含。

> **Rust-Flink 说明 / 兼容边界**：配置目录只决定保存位置。即使发行版文件包含 `execution.checkpointing.interval`，也不能据此认定会话中的每个作业已定期生成检查点。请在作业中开启检查点，并到 Web UI 核对成功次数和最近完成时间。

下面是一份完整的 JSON 作业图。保存为 `jobgraph.json`，在前面的本机会话中执行 `flink run -d jobgraph.json`。示例每 10 秒触发一次检查点。

```json
{
  "schema_version": 1,
  "job_name": "定期检查点示例",
  "target_count": 10000,
  "step_delay_ms": 10,
  "checkpoint": {"enabled": true, "interval_ms": 10000, "timeout_ms": 60000},
  "vertices": [
    {"id": "in", "name": "计数输入", "parallelism": 2},
    {"id": "out", "name": "合计", "operator": "sum"}
  ],
  "edges": [{"source": "in", "target": "out"}]
}
```

`checkpoint` 是作业图中的对象。提供该对象时，`enabled` 默认开启，开启时 `interval_ms` 必须为正整数。`timeout_ms` 可省略，提供时必须为正整数。两个时间字段均以毫秒计（示例中显式设置 `"step_delay_ms": 10` 仅用于放慢有界演示作业以便观察多次检查点，省略该字段时按集群 `execution.step-delay-ms` 默认 `0` 全速执行）。等待首个周期后，使用返回的作业编号查询 `/jobs/<作业编号>/checkpoints`。有关检查点与手动停机的操作，参阅[检查点](../ops/state/checkpoints.md)和[保存点](../ops/state/savepoints.md)。

### RocksDB 与 ForSt 后端选项

以下各项由使用对应配置的状态后端读取。大小使用整数字节或带二进制单位的整数。`execution.checkpointing.incremental` 默认 `false`，缺失时才读取别名 `state.backend.incremental`。表中两个后端的公共选项默认值相同。

| RocksDB 配置键 | ForSt 配置键 | 默认值 | 作用 |
| --- | --- | --- | --- |
| `state.backend.rocksdb.writebuffer.size` | `state.backend.forst.writebuffer.size` | 64 MiB | 单个写缓冲大小 |
| `state.backend.rocksdb.writebuffer.count` | `state.backend.forst.writebuffer.count` | `2` | 最大写缓冲数 |
| `state.backend.rocksdb.writebuffer.number-to-merge` | `state.backend.forst.writebuffer.number-to-merge` | `1` | 合并缓冲数下限，不得超过最大缓冲数 |
| `state.backend.rocksdb.block.cache-size` | `state.backend.forst.block.cache-size` | 8 MiB | 块缓存预算 |
| `state.backend.rocksdb.block.blocksize` | `state.backend.forst.block.blocksize` | 4 KiB | 数据块大小 |
| `state.backend.rocksdb.block.metadata-blocksize` | `state.backend.forst.block.metadata-blocksize` | 4 KiB | 元数据块大小 |
| `state.backend.rocksdb.use-bloom-filter` | `state.backend.forst.use-bloom-filter` | `false` | 启用布隆过滤器 |
| `state.backend.rocksdb.bloom-filter.bits-per-key` | `state.backend.forst.bloom-filter.bits-per-key` | `10.0` | 每个键的位数，必须为有限正数 |
| `state.backend.rocksdb.compaction.style` | `state.backend.forst.compaction.style` | `LEVEL` | 也接受 `UNIVERSAL`、`FIFO` |
| `state.backend.rocksdb.thread.num` | `state.backend.forst.thread.num` | `2` | 后台线程数量上限 |
| `state.backend.rocksdb.files.open` | `state.backend.forst.files.open` | `-1` | 同时打开的文件数，`-1` 表示不限 |
| `state.backend.rocksdb.compaction.level.target-file-size-base` | `state.backend.forst.compaction.level.target-file-size-base` | 64 MiB | 压实输出文件的基准大小 |
| `state.backend.rocksdb.compaction.level.max-size-level-base` | `state.backend.forst.compaction.level.max-size-level-base` | 256 MiB | 每层容量的基准大小 |

下表列出只适用于其中一种后端的选项。

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `state.backend.rocksdb.write.sync-wal` | `false` | 控制 RocksDB 每次写入是否同步落盘。默认 `false` 先写入内存中的待刷批次，在 Checkpoint / Savepoint 准备阶段（或无在途检查点且待刷批次达上限时）统一 flush 持久化；显式设为 `true` 才在每次写入时同步落盘（详见[内存调优指南](memory/mem_tuning.md)） |
| `state.backend.rocksdb.bloom-filter.block-based-mode` | `false` | 按块构建布隆过滤器 |
| `state.backend.rocksdb.compaction.level.use-dynamic-size` | `false` | 使用动态层容量 |
| `state.backend.rocksdb.block.cache-index-and-filter-blocks` | `true` | 缓存索引和过滤器块 |
| `state.backend.rocksdb.compaction.level0-file-num-compaction-trigger` | `4` | 触发压实的第零层文件数，至少为 2 |
| `state.backend.rocksdb.use-hard-links-for-incremental-sst` | `true` | 暂存增量文件时优先使用硬链接，失败时改用复制 |
| `state.backend.forst.cache.size-based-limit` | `0` | 磁盘缓存容量上限，零表示关闭该约束 |
| `state.backend.forst.cache.reserve-size` | 256 MiB | 磁盘缓存预留量，不得大于已启用的容量上限 |
| `state.backend.forst.write-batch-size` | 2 MiB | 写批次阈值，零表示只受合并缓冲区大小约束 |
| `state.backend.forst.executor.read-io-parallelism` | `3` | 读操作并行度 |
| `state.backend.forst.executor.write-io-parallelism` | `1` | 写操作并行度 |
| `state.backend.forst.executor.inline-coordinator` | `false` | 是否在当前线程执行协调工作 |

> **Rust-Flink 说明 / 兼容边界**：只在进程 TOML 中声明后端类型或目录，不能让所有作业改用该后端。本地后端会校验块表、过滤器和多层压实选项，但并非每项都会改变存储行为。`state.backend.rocksdb.write.sync-wal` 默认为 `false`（写入暂存于内存待刷批次并在检查点/保存点统一 flush 持久化，未刷盘批次计入 TaskManager 进程 `VmRSS`），仅在显式设为 `true` 时才逐次同步落盘。详见[状态后端](../ops/state/state_backends.md)与[内存调优指南](memory/mem_tuning.md)。

### 可溢写的堆状态

应用选择可溢写后端时，以下预算按单个键控后端计算。热条目预算不包括索引、临时缓冲和快照引用。

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `state.backend.spillable.memory-budget-bytes` | 64 MiB | 常驻热条目预算，别名 `state.backend.spillable.memory-budget` |
| `state.backend.spillable.spill-trigger-ratio` | `0.85` | 超过这一占比后开始淘汰 |
| `state.backend.spillable.target-memory-ratio` | `0.65` | 淘汰后的目标占比，必须小于触发比例 |
| `state.backend.spillable.spill-dir` | 系统临时目录 | 存放溢写文件的本地父目录 |
| `state.backend.spillable.max-segment-size-bytes` | 16 MiB | 分段文件大小，别名依次为 `state.backend.spillable.max-segment-size`、`state.backend.spillable.chunk-size` |
| `state.backend.spillable.compact-tombstone-ratio` | `0.5` | 按失效字节占比触发压实 |
| `state.backend.spillable.async-spill-enabled` | `false` | 允许后台溢写，写入时仍检查预算 |
| `state.backend.spillable.verify-checksums` | `true` | 读取溢写记录时校验完整性，检查点始终校验 |

三个比例均须大于零且不超过 1。大小必须是正数，支持 `"128 kb"`、`"2 MiB"` 等写法。若同一项同时使用多个键，优先读取表中的主键，再依次尝试别名。

## 高可用

### 文件系统与集群标识

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `high-availability.type` | 未设置 | Standalone 选用 `"filesystem"`，Kubernetes 可用 `"kubernetes"`。YARN 用它判断是否采用高可用重试策略 |
| `high-availability.storageDir` | 未设置。仅指定文件系统模式时为 `.flink-ha` | Standalone 中显式指定目录即启用文件系统选主。各进程必须看到同一份目录内容 |
| `high-availability.jobmanager-id` | `jm-<进程号>` | 文件系统选主时使用的节点标识，各候选节点应互不相同 |
| `high-availability.lease-ttl-ms` | `2000` 毫秒 | 正整数，主节点按租期的四分之一续约 |
| `high-availability.cluster-id` | YARN 通常使用应用编号，Kubernetes 清单使用集群标识 | 标识恢复数据所属的集群。文件系统模式按存储目录隔离 |

### Kubernetes 选主

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `kubernetes.high-availability.enabled` | `false` | 显式值优先，省略时可由 `high-availability.type=kubernetes` 启用 |
| `kubernetes.jobmanager.replicas` | `1` | JobManager 副本数，大于 1 时必须启用高可用 |
| `kubernetes.ha.configmap-prefix` | `flink-ha` | 与集群标识共同生成选主和元数据资源名称 |
| `high-availability.kubernetes.leader-election.lease-duration` | `15000` 毫秒 | 向候选节点公布的租期 |
| `high-availability.kubernetes.leader-election.renew-deadline` | `15000` 毫秒 | 主节点等待成功续约的最长期限 |
| `high-availability.kubernetes.leader-election.retry-period` | `5000` 毫秒 | 两次重试间隔 |

三个时间键可用正整数毫秒，也接受 `ms`、`s`、`min`。必须满足“重试间隔小于续约期限，续约期限不大于租期”。

> **Rust-Flink 说明 / 兼容边界**：Standalone 支持文件系统选主。YARN 识别 `high-availability.type=zookeeper` 并据此调整尝试次数，不代表已连接 ZooKeeper。Kubernetes 的副本设置还需要运行环境实际执行选主、续约和恢复。跨物理机真实网络分区引发的脑裂及数十节点级集群尚未完成大规模生产验证。部署和切换验收步骤见[高可用部署指南](ha/overview.md)。

## 安全认证

YARN 部署客户端先读取显式配置，再尝试对应的环境变量。令牌、密钥表和私钥应由受保护的凭据存储提供。避免把凭据值直接写进命令行、普通配置文件、作业图和日志。

| 配置键或环境变量 | 默认值 | 生效范围 |
| --- | --- | --- |
| `yarn.delegation-token` / `FLINK_YARN_DELEGATION_TOKEN` | 未设置 | Hadoop 委派令牌，用于相应的 YARN 和 WebHDFS 请求 |
| `yarn.spnego-token` / `FLINK_YARN_SPNEGO_TOKEN` | 未设置 | 已签发的 SPNEGO 服务票据，用于 HTTP 协商认证 |
| `security.kerberos.login.principal` / `FLINK_YARN_PRINCIPAL` | 未设置 | Kerberos 主体，需配合可用票据或委派令牌 |
| `security.kerberos.login.keytab` / `FLINK_YARN_KEYTAB` | 未设置 | 密钥表路径，指定时必须同时配置主体 |
| `yarn.view.acls`、`yarn.modify.acls` | 未设置 | 分别声明 YARN 应用查看与修改权限 |
| `yarn.security.appmaster.delegation.token.services` | `hadoopfs` | 应用管理器委派令牌服务列表 |
| `yarn.security.kerberos.ship-local-keytab` | `true` | 供安全服务决定是否分发本地密钥表 |
| `yarn.security.kerberos.localized-keytab-path` | `krb5.keytab` | 安全服务使用的容器内密钥表路径 |
| `kubernetes.config.file` / `KUBECONFIG` | 自动查找 | 提交端的 Kubernetes 客户端配置。未指定文件且在集群外时尝试 `$HOME/.kube/config`，否则尝试集群内凭据 |
| `SSL_CERT_FILE` | 系统信任根 | HTTPS 客户端可使用的 PEM 证书包。Kubernetes 显式 CA 配置优先 |

Kubernetes 客户端从选定上下文读取 `certificate-authority`、`token` 或成对的 `client-certificate` 与 `client-key`。证书和私钥也可以使用对应的 `-data` 字段。证书路径相对于客户端配置文件解析，集群内身份由服务账户提供。

> **Rust-Flink 说明 / 兼容边界**：这些凭据用于相应的外部系统。Standalone 的 REST 与内部 RPC 没有统一的 TLS、SASL 或令牌开关。请在受控入口启用 HTTPS 与身份验证，隔离原始端口。Hadoop RPC 的 SASL 认证需由相应连接单独配置。仅配置 Kerberos 主体和密钥表不会自动取得票据，实机 Kerberos KDC 认证集群尚未完成大规模生产验证。详见[安全配置指南](security/overview.md)。

## YARN

使用 `flink yarn-session` 或 `flink yarn-application` 创建集群。两种模式都由 `flink-yarn-am` 担任应用管理器（AM）。下表中 RM 表示 YARN 资源管理器。

### 应用、调度和重试

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `yarn.resourcemanager.address` | 未设置时尝试端点列表 | 提交命令的 `--rm-endpoint` 对应项，接受主机和端口或完整地址 |
| `yarn.rm.endpoints` | `http://localhost:8088` | 多个 RM 地址按顺序以逗号分隔，可由 `FLINK_YARN_RM_ENDPOINTS` 提供 |
| `yarn.application.id` | 新提交时由 RM 分配 | 标识已有应用，格式为 `application_<时间戳>_<序号>` |
| `yarn.application.name` | `Flink Session Cluster` 或 `Flink Application Cluster` | RM 显示名称，对应 `--application-name` |
| `yarn.application.queue` | `default` | 提交队列，对应 `--queue` |
| `yarn.application.type` | `Apache Flink` | RM 显示的应用类型 |
| `yarn.application.priority` | `-1` | 负数交由 RM 决定，零为有效优先级 |
| `yarn.tags` | 空 | 以逗号分隔，自动去除重复项和空项 |
| `yarn.application.node-label` | 未设置 | AM 的节点标签 |
| `yarn.taskmanager.node-label` | 继承 AM 标签 | 单独指定工作容器放置约束 |
| `yarn.application-attempts` | 普通模式 `1`，高可用模式 `2` | AM 最大尝试总数，必须为正整数 |
| `yarn.application-attempt-failures-validity-interval` | `10000` 毫秒 | 统计 AM 失败的时间窗口，`-1` 表示整个应用生命周期 |
| `yarn.maximum-failed-containers` | `3` | 每次 AM 尝试的工作容器失败上限，别名 `yarn.max-failed-containers` |
| `yarn.application.unmanaged-am` | `false` | 是否由外部程序负责启动 AM |

### 容器与心跳

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `yarn.appmaster.vcores` | `1` | AM 的虚拟核心数，必须为正整数 |
| `yarn.containers.vcores` | `-1` | 每个工作容器的虚拟核心数。省略或设为 `-1` 时使用槽数，也可显式指定正整数 |
| `yarn.application-master.port` | `0` | AM 端口设置，可指定单端口、范围或逗号分隔的组合。原生 AM 的 RPC 端口由 `jobmanager.rpc.port` 控制，默认动态分配 |
| `yarn.rest.bind` | 未设置 | 原生 AM 的完整 REST 监听地址，优先于 `rest.addr` 和分开的地址、端口，默认监听 `0.0.0.0:8081` |
| `yarn.heartbeat.interval` | `5` 秒 | 无待分配请求时的心跳间隔，裸整数按秒计算，别名 `yarn.heartbeat-delay` |
| `yarn.heartbeat.container-request-interval` | `500` 毫秒 | 有待分配请求时的心跳间隔，裸整数按毫秒计算 |
| `yarn.worker.timeout-ms` | `25000` 毫秒 | 原生 AM 等待工作节点的超时，必须大于零 |

原生 AM 未设置 `heartbeat.timeout` 时，使用上述两个 YARN 心跳间隔之和再加 3 秒，按默认值为 8500 毫秒。部署时由 AM 向工作节点传递资源标识、管理端 RPC 地址和端口、槽数等信息。手工启动的 Standalone 进程无需设置这些 YARN 启动环境变量。

### 程序和暂存文件

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `yarn.application.binary` | 与 `flink` 同目录的 `flink-yarn-am` | 可改用 `--am-binary` 或 `FLINK_YARN_AM_BINARY` |
| `yarn.taskmanager.binary` | 与 `flink` 同目录的 `flink-taskmanager` | 可改用 `--tm-binary` 或 `FLINK_YARN_TM_BINARY` |
| `yarn.staging-directory` | 非空的 `HOME`，否则系统临时目录 | 共享暂存根目录，对应 `--staging-dir`。多节点环境请显式指定所有容器可读的目录 |
| `yarn.webhdfs.endpoint` | 未显式指定 | WebHDFS 服务地址，也可由 `FLINK_YARN_WEBHDFS_ENDPOINT` 提供 |
| `yarn.ship-files`、`yarn.ship-archives` | 空列表 | 分发普通文件、目录或归档。前者兼容 `yarn.ship-directories` |
| `yarn.provided.lib.dirs` | 空列表 | 已上传的库目录，末级目录不能为 `usrlib` |
| `yarn.provided.usrlib.dir` | 未设置 | 应用模式使用的用户库目录 |
| `yarn.file-replication` | `-1` | 文件副本数提示，正值范围为 1 至 32767 |
| `yarn.properties-file.location` | 未设置 | 会话属性文件目录设置 |

路径列表使用分号分隔，也可写成 JSON 字符串数组。设置 AM 和工作节点二进制路径时，可使用本地文件或已上传的 `hdfs://` 地址。

> **Rust-Flink 说明 / 兼容边界**：原生部署分发可执行文件。默认 AM 需要可用的资源管理器与节点管理器 HTTP 网关。配置副本数提示不会自动修改存储系统的副本策略，指定会话属性目录也不会自动写出属性文件。部署前请按 [YARN 指南](resource-providers/yarn.md)检查网络、认证和暂存权限。

## Native Kubernetes

使用 `flink kubernetes-session` 或 `flink kubernetes-application` 创建集群。内存大小见前面的内存配置表，副本与租约见高可用配置。

| 配置键 | 默认值 | 用途与约束 |
| --- | --- | --- |
| `kubernetes.cluster-id` | 自动生成 | 对应 `--cluster-id`。以小写字母开头，只含小写字母、数字和连字符，不能以连字符结尾，最多 45 个字符 |
| `kubernetes.namespace` | `default` | 目标命名空间，使用 `--namespace` 显式选择 |
| `kubernetes.container.image.ref` | `flink:2.0.0` | 镜像引用，对应 `--image`。请提供包含原生程序的镜像 |
| `kubernetes.container.image.pull-policy` | `IfNotPresent` | 也可选 `Always` 或 `Never` |
| `kubernetes.service-account` | `default` | Pod 使用的服务账户，对应 `--service-account` |
| `kubernetes.rest-service.exposed.type` | `ClusterIP` | 还支持 `HeadlessClusterIP`、`NodePort`、`LoadBalancer` |
| `kubernetes.jobmanager.cpu.amount` | `1.0` | JobManager 容器的 CPU 核数，必须为正的有限数值 |
| `kubernetes.taskmanager.cpu.amount` | 按槽数计算 | 独立 TaskManager 容器的 CPU 核数，可指定正小数 |
| `kubernetes.labels` | 空 | 以逗号分隔标签，如 `team:orders,env:prod` |
| `kubernetes.annotations` | 空 | 以逗号分隔注解，键和值用冒号或等号分隔 |

> **Rust-Flink 说明 / 兼容边界**：Kubernetes 部署命令使用镜像内的 `/opt/flink/bin/flink-container`，需要显式确认镜像内容。使用本地槽时任务与 JobManager 共用容器配额。独立 TaskManager 的配额仅在对应工作 Pod 创建时生效。应用图经 ConfigMap 传入，序列化后必须小于 1 MiB。服务、入口和清单示例见[原生 Kubernetes 部署](resource-providers/kubernetes.md)。

以下命令可分别预览一个 YARN 会话和一个 Kubernetes 会话。核对输出中的 `spec`、`configuration` 和 `result.status`，再决定是否实际部署。

```bash
flink yarn-session --dry-run --output json --queue default \
  -Djobmanager.memory.process.size=1024m -Dtaskmanager.memory.process.size=1728m \
  -Dtaskmanager.numberOfTaskSlots=2 -Dyarn.containers.vcores=2

flink kubernetes-session --dry-run --output json --cluster-id orders \
  --namespace analytics --taskmanager-slots 2 \
  -Djobmanager.memory.process.size=1024m -Dtaskmanager.memory.process.size=1728m
```

离线计划不会连接资源管理器，也不会检查镜像、凭据和服务账户是否可用。请勿对 `flink run` 使用 `--dry-run` 或 `--output`。

## 进程外 JVM Worker

直接提取或运行已有的 Java Flink 2.0.0 JAR 时，需要 JDK 17 或更高版本。提交端和执行端可能位于不同主机。请在实际提取作业图、启动 JVM Worker 的进程环境中分别准备依赖。

| 配置键或环境变量 | 默认值或查找顺序 | 用途 |
| --- | --- | --- |
| `FLINK_JAVA_HOME`、`JAVA_HOME` | 依次查找两个变量所指的 JDK，再尝试随附 JDK 和系统 `PATH` | JDK 根目录，目录下应有 `bin/java` |
| `FLINK_JVM_BRIDGE_JAR` | 随附的 `tools/flink-jvm-bridge/flink-jvm-bridge.jar` | 提供作业图提取与外部执行所需的桥接包 |
| `FLINK_DIST_LIB_DIR` | 随附的 `tools/flink-2.0.0/lib` | Apache Flink 2.0.0 运行时依赖目录 |
| `jvm.worker.memory.max` | 可选；未配置时按 TaskManager `taskHeap` 预算安全推导，脱离集群的独立基础默认为 `192 MiB` | 拉起 `JvmOperatorWorkerMain` 时的最大堆（范围 `32 MiB` 至 `75% * taskmanager.memory.process.size`），透传 `-Xms` 与 `-Xmx` 且保证 `-Xms <= -Xmx` |
| `jvm.worker.max-restarts` | 进程配置未设置，按作业和会话策略处理 | JobManager 读取的非负整数。限制 Worker 断开后的自动重启次数，`0` 表示不重启 |

例如，要把每个 Worker 的堆上限固定为 192 MiB，并允许最多两次重启，请将下列设置合入 JobManager 配置。已有同名键时应修改原值。为 TaskManager 配置相同的进程预算。

```toml
taskmanager.memory.process.size = "1728m"
jvm.worker.memory.max = "192m"
jvm.worker.max-restarts = 2
```

> **Rust-Flink 说明 / 兼容边界**：原生集群、原生作业、SQL 和 Web UI 无需 JVM。只有需要执行 Java 字节码的子任务才按需拉起 `JvmOperatorWorkerMain` 并传入 `-Xms` / `-Xmx`（初始堆 `-Xms = min(64m, Xmx)`，上例显式传入 `-Xms64m -Xmx192m`；未配置 `jvm.worker.memory.max` 时按 `taskHeap` 推导，如 Standalone 默认 `1024m` 下为 `-Xms64m -Xmx245m`）。`-Xmx` 不限制 JVM 元空间与线程栈等非堆开销，子进程内存也不计入宿主原生进程 `VmRSS`，请按[TaskManager 内存详解](memory/setup_tm_mem.md)与[内存调优指南](memory/mem_tuning.md)核算整组并发开销。

## 客户端与作业执行

### 作业提交、恢复和轮询

| 配置键 | 默认行为 | 用途 |
| --- | --- | --- |
| `execution.target` | `remote` | 选择已有会话或新建 YARN、Kubernetes 会话或应用。与 `-t` 同时使用时值须完全一致 |
| `execution.attached` | `true` | 由 `flink run` 是否指定 `-d` 决定，分离提交时为 `false` |
| `parallelism.default` | 沿用作业图，图中未指定时为 `1` | 默认并行度，范围为 1 至 32768。顶点显式并行度优先 |
| `job.name` | 使用作业图名称 | 覆盖作业名，备选键为 `pipeline.name` |
| `job.id` | 沿用图中编号或自动生成 | 指定 32 位十六进制作业编号，同一会话内避免重复 |
| `job.target-count` | 由图或执行入口提供 | 覆盖计数源的目标计数 |
| `job.step-delay-ms` | 未设置（回退至集群 `execution.step-delay-ms`，默认 `0`） | 作业提交侧覆盖 `step_delay_ms`（非负整数毫秒）。优先级：作业提交参数 `step_delay_ms`（作业图字段或 `-Djob.step-delay-ms`） > 集群配置 `execution.step-delay-ms` > 默认 `0` |
| `client.poll-interval-ms` | `1000` 毫秒 | 轮询和就绪重试间隔，别名依次为 `client.poll-interval`、`client.polling-interval` |
| `client.timeout-ms` | 跟踪终态无总时限，等待新会话或首次读取应用详情各为 60 秒 | 覆盖就绪等待和跟踪时限，别名依次为 `client.timeout`、`client.poll-timeout-ms` |

轮询与超时参数接受正整数，单位可为 `ms`、`s` 或 `min`，省略单位时按毫秒计算（`client.timeout` 为 `client.timeout-ms` 的兼容别名，例如 `-Dclient.timeout=2min` 同样有效）。超时不会自动取消作业。以下命令复用已有会话，每 500 毫秒查询一次，最多跟踪 120000 毫秒（两分钟）。若已提交上面的示例，先执行 `flink list` 核对状态，避免重复提交。

```bash
flink -m 127.0.0.1:8081 run -Dclient.poll-interval-ms=500 -Dclient.timeout-ms=120000 --job-graph jobgraph.json
```

> **Rust-Flink 说明 / 兼容边界**：集群调度步进延迟 `execution.step-delay-ms` 默认为 `0`（不附加人工节流）。若复用了包含非零 `step_delay_ms` 的示例作业图或在集群中设置了非零步进延迟，评估极限吞吐前可通过 `-Djob.step-delay-ms=0` 显式置零（详见[内存调优指南](memory/mem_tuning.md)）。需要保存状态后停机时使用 `flink savepoint` 的 `--cancel` 选项，按需加 `--drain`。直接使用 `flink cancel` 不会创建保存点。

### 原生容器入口

以下选项由 `flink-container` 读取。命令行优先于对应的环境变量，环境变量优先于指定的 TOML 文件。使用 `FLINK_CONFIG_FILE` 可直接选择文件，使用 `FLINK_CONF_DIR` 时查找目录内的 `flink.toml`。

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `execution.mode` | `session` | 会话模式或 `application` 应用模式 |
| `application.job-graph-file` | 未设置 | 容器内可读的作业图文件，配合 `--job-graph` 或 `FLINK_JOB_GRAPH_FILE` 使用 |
| `application.job-graph-json` | 未设置 | 内联作业图，不能与作业图文件同时提供 |
| `application.shutdown-on-job-finish` | `true` | 作业结束后关闭应用。Native Kubernetes 的应用部署命令会将其设为 `false`，方便查询终态 |
| `taskmanager.numberOfTaskSlots` | 单独启动会话时未设置 | 会话未指定本地槽时等待外部 TaskManager。应用模式按作业所需并行度准备本地槽 |

### 外部 GPU 资源

应用启用 GPU 发现时，驱动读取下列配置。短键优先于完整键。

| 配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `external-resource.gpu.param.discovery-script.path` | `plugins/external-resource-gpu/nvidia-gpu-discovery.sh` | 短键为 `discovery-script.path`。相对路径从 `FLINK_HOME` 解析，未设置时使用当前目录 |
| `external-resource.gpu.param.discovery-script.args` | 空字符串 | 短键为 `discovery-script.args`。按空白拆分，附在设备请求数量之后 |

> **Rust-Flink 说明 / 兼容边界**：默认发行包不包含 GPU 发现脚本。请准备可执行脚本及其依赖，并由应用显式启用发现。仅设置任务槽数或将发现脚本路径写入进程 TOML 不会自动为任务分配 GPU。

## 配置未生效时的检查顺序

1. 确认修改的是实际启动命令使用的文件。脚本的 `config.toml`、独立容器入口的 `flink.toml` 和部署生成的 `config.yaml` 可能同时存在。
2. 核对角色和优先级。例如，`rest.addr` 会覆盖分开的地址和端口，`RUST_LOG` 会覆盖 `log.level`，动态部署配置可以覆盖命名选项。
3. 检查单位、键名大小写、TOML 分节和重复项。更改进程配置后重启对应角色。需要变更容器规格时重新部署。
4. 用实际监听端口、注册槽数、主机 RSS、调度器分配记录和成功检查点交叉验证。离线计划只说明客户端接受了这些参数。
