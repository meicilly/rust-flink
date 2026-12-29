# 状态后端选型与配置

在有状态流处理作业中，算子每处理一条按键分区的事件，都可能需要读取并更新该键对应的历史累计值、窗口累加器或关联明细。**状态后端（State Backend）**决定运行期状态在工作节点上如何组织与读写，以及在触发[检查点（Checkpoint）](checkpoints.md)或[保存点（Savepoint）](savepoints.md)时如何高效地生成一致性快照。

状态后端与检查点存储相互解耦：不论选用哪种状态后端，最终已完成的检查点元数据与远程状态快照均统一写入由 `checkpoint.dir`（或 `state.checkpoints.dir`）指定的检查点目录中。

## 1. 状态后端全景对比与选型指南

Rust-Flink 提供纯 Rust 原生实现的多种键控状态后端，无任何 JNI 或 C++ 动态库进程内耦合。选型时主要依据**作业使用的编程模型（同步 vs 异步状态 API）**、**单节点状态数据规模**、**单次写入吞吐要求**以及**是否需要增量检查点**。

| 对比维度 | HashMap 状态后端 | RocksDB 状态后端 | ForSt 状态后端 |
| --- | --- | --- | --- |
| **配置标识（`state.backend.type`）** | `"hashmap"` | `"rocksdb"` | `"forst"` |
| **运行时存储模型** | 纯内存哈希/键组表 | 内存工作状态 + 本地持久化 `.sst` 段与 `MANIFEST` 清单 | 内存工作状态 + 本地分段 `.fst` / 镜像文件与异步批调度器 |
| **编程接口模型** | 同步状态访问（DataStream API / SQL / Java JAR） | 同步状态访问（DataStream API / SQL / Java JAR） | **异步状态访问（DataStream API V2 `StateFuture`）**，亦兼容同步视图 |
| **支持的键控状态类型** | Value / List / Map / Reducing / Aggregating | Value / List / Map / Reducing / Aggregating | Value / List / Map / Reducing / Aggregating |
| **增量 Checkpoint** | 不支持（每次全量快照） | **支持**（复用已确认 SST，仅上传变更增量） | **支持**（复用已确认分段，仅上传变更增量） |
| **跨并行度 Savepoint 恢复** | 支持 | 支持 | 支持 |
| **读写延迟与吞吐特征** | 极低微秒级读写延迟，无本地磁盘写放大 | 读写默认在内存工作集与待刷批次中高效完成，在 Checkpoint / Savepoint 时统一 flush 持久化（可按需显式开启逐次同步落盘） | 通过同键互斥、跨键微批合并 I/O，读写线程池隔离 |
| **推荐适用场景** | 中小规模状态、对单条记录读写延迟极度敏感的高吞吐作业 | 需要本地持久化保护、大状态增量检查点以降低快照网络/磁盘带宽的常规有状态作业 | 基于 [DataStream API V2](../../dev/datastream-v2/overview.md) 构建、希望将状态 I/O 异步化并批量合并的高并发流作业 |

> **补充选型：可溢写堆状态后端（Spillable Heap）**
> 当同步算子的热点活跃键仅占总键数的一小部分、但总状态体积又超过期望的常驻热内存预算时，还可以在原生 Rust 应用中选用可溢写堆状态后端（配置前缀 `state.backend.spillable.*`）。它按 `memory-budget-bytes`（默认 `64 MiB`）使用 LRU 策略将冷条目追加溢写至本地磁盘段文件，读取冷键时按需载入，并支持开启后台异步溢写（`state.backend.spillable.async-spill-enabled = true`），生成的全量快照与 HashMap 状态后端完全互通。

## 2. 核心状态后端机制与调优重点

### HashMap 状态后端

HashMap 状态后端将序列化后的键、命名空间与状态值按键组（KeyGroup）直接保存在 Rust 进程内存中：

- **快照流程**：采用两阶段无阻塞快照。在屏障对齐的同步准备阶段，仅通过轻量级克隆固定当前各个键组的引用；随后算子立即恢复处理新数据，对仍与快照共享的键组采用写时复制（Copy-on-Write），后台异步线程将固定的全量状态按标准 `FKGS` 格式（附带键组偏移表与尾部 CRC-32 校验）写出到检查点存储。
- **容量规划**：所有活跃键与正在进行异步快照的写时复制副本均占用 TaskManager 进程内存。生产上线前请结合峰值唯一键数量与单条状态字节数评估内存余量（详见 [TaskManager 内存详解](../../deployment/memory/setup_tm_mem.md)）。

### RocksDB 状态后端

RocksDB 状态后端由纯 Rust 内嵌实现（无需在宿主机安装外部 `librocksdb` 动态库），按 `<operator_id>-<max_parallelism>-<start>-<end>` 为每个子任务实例维护独立的本地工作目录、不可变 `<id>.sst` 数据段以及 `MANIFEST` 清单。

- **增量检查点（Incremental Checkpoints）**：开启 `execution.checkpointing.incremental = true` 后，快照准备阶段仅将尚未落入 SST 的最新变更封装为新的不可变 SST（默认优先通过本地硬链接暂存，零字节拷贝开销）。异步上传阶段直接复用此前已被 JobManager 确认的 `shared/` SST 句柄，仅上传新增的增量 SST 与本次清单；当大状态中只有小比例键发生更新时，单次检查点的网络与远端存储写入量可削减 95% 以上。
- **预写日志刷盘策略（`state.backend.rocksdb.write.sync-wal`）**：**默认值为 `false`**。默认情况下，算子的状态写入先留在内存中的待刷批次（MemTable 语义），在 Checkpoint / Savepoint 准备阶段统一 flush 持久化（当待刷批次达到合并阈值且当前没有进行中的检查点时，也会自动触发本地 flush）；仅当显式设置 `state.backend.rocksdb.write.sync-wal = true` 时，才会在每次写入时同步落盘。集群进程启动时若配置了 `state.backend.type = "rocksdb"` 或显式指定了该键，会输出 `INFO` 日志 `"RocksDB WAL configuration"`（附带 `write_sync_wal` 字段）。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **WAL 持久性与写入吞吐权衡**：`state.backend.rocksdb.write.sync-wal` 默认为 `false`，日常流式写入直接进入内存待刷批次而无需在每次写操作上等待磁盘同步落盘，兼顾了高写入吞吐与基于 Checkpoint / Savepoint 的精确一次容错恢复。只有对未提交到检查点前的单机突发掉电本地持久性有特殊要求时，才需显式设为 `true`（此时单算子写入吞吐会受底层存储介质物理落盘延迟限制）。
> 2. **生产目录与内存预算规划**：
>    - 建议将 `state.backend.rocksdb.localdir` 配置在低延迟本地 NVMe SSD 上，避免指向 NFS、EFS 等高延迟网络挂载盘（尤其在开启 `state.backend.rocksdb.write.sync-wal = true` 或大状态集中 flush 时，网络存储延迟会直接放大处理耗时）。
>    - 在默认 `sync-wal = false` 下，尚未刷盘的内存待刷批次与活跃键值工作集会占用 TaskManager 原生进程的物理常驻内存（`VmRSS`）。单节点多槽位并发运行有状态子任务时，请将 `state.backend.rocksdb.writebuffer.size` × `writebuffer.count` 纳入 `taskmanager.memory.process.size` 预算（详见[内存调优指南](../../deployment/memory/mem_tuning.md)）。
> 3. **内部实现与内存规划边界**：当前纯 Rust RocksDB 与 ForSt 引擎在运行期均在内存中维护活跃键值工作集以加速点查，块缓存（`block.cache-size`）与布隆过滤器（`use-bloom-filter`）参数会正常解析与合法性校验，但底层采用有序段合并而非原生 C++ 多层块表 LSM 结构，规划 TaskManager 内存时仍需将活跃工作状态计入总内存预算。

![启用 RocksDB 状态后端（write.sync-wal=false）运行有状态作业并查询已完成检查点元数据的实跑输出](../../assets/screenshots/ops_rocksdb_state_backend_cli.png)

### ForSt 状态后端

ForSt 状态后端面向 [DataStream API V2](../../dev/datastream-v2/overview.md) 的异步状态编程模型设计，旨在把算子线程从阻塞式存储 I/O 中解放出来：

- **异步微批调度**：算子通过 `async_value()`、`async_update()` 等方法提交非阻塞状态请求并返回 `StateFuture`。异步执行控制器（AEC）保证**同一业务键上的请求严格串行保序**，而**不同业务键的请求自动汇入同一批次并发执行**，从而将多次离散状态更新合并为单次本地分段持久化 I/O，有效摊薄同步刷盘开销。
- **读写通道隔离**：支持通过 `state.backend.forst.executor.read-io-parallelism`（默认 `3`）与 `state.backend.forst.executor.write-io-parallelism`（默认 `1`）分别控制纯读批次与含写批次的后台并发度。
- **增量分段快照**：开启增量检查点后，在本地维护 `MANIFEST` 与不可变 `seg-<id>.fst` 分段文件，仅上传自上次确认检查点以来的新增分段。

### 存量 Java JAR 作业的状态托管说明

当在 Rust-Flink 集群上直接运行存量 Java Apache Flink 2.0.0 `.jar` 作业时，即使某个自定义算子运行在进程外 JVM Worker（`JvmOperatorWorkerMain`）中，其键控 `ValueState`（含 State V2）也**不在 JVM 堆内做双份缓存**，而是通过低延迟本地 Unix Domain Socket 双向帧协议直接托管给 TaskManager 侧的 Rust 状态后端（HashMap / RocksDB / ForSt）统一存储与生成快照。因此，JVM Worker 的堆内存可保持紧凑配额（未显式配置 `jvm.worker.memory.max` 时按 TaskManager `taskHeap` 预算安全推导，如 Standalone 默认 `1024m` 下传入 `-Xms64m -Xmx245m`；也可在 `32 MiB` 至 `75% * taskmanager.memory.process.size` 范围内显式收敛如 `"192m"`，始终保证 `-Xms <= -Xmx`），避免大状态引发 Java GC 停顿。

## 3. 配置状态后端与本地目录

### 集群进程配置文件（`jm.toml` / `tm.toml`）

在 Standalone 或容器部署的进程 TOML 配置文件中，通过以下键声明集群状态后端类型、本地工作目录与远端检查点存储目录：

```toml
# 检查点持久化目录（JobManager 必填以开启持久化容错）
checkpoint.dir = "/data/nvme0/rust-flink/checkpoints"

# 状态后端标识（可选 "hashmap"、"rocksdb"、"forst"）
state.backend.type = "rocksdb"

# RocksDB 与 ForSt 本地工作目录（启动时自动预检并创建目录）
state.backend.rocksdb.localdir = "/data/nvme0/rust-flink/rocksdb-local"
state.backend.rocksdb.write.sync-wal = false
state.backend.forst.localdir = "/data/nvme0/rust-flink/forst-local"
```

也可以采用 TOML 嵌套表写法：

```toml
[checkpoint]
dir = "/data/nvme0/rust-flink/checkpoints"

[state.backend]
type = "rocksdb"

[state.backend.rocksdb]
localdir = "/data/nvme0/rust-flink/rocksdb-local"
write.sync-wal = false
```

> **Rust-Flink 说明 / 兼容边界**：`flink-jobmanager` 与 `flink-taskmanager` 在启动时会读取 `state.backend.type`、`state.backend.rocksdb.write.sync-wal` 以及 `state.backend.rocksdb.localdir`、`state.backend.forst.localdir`，自动校验参数与路径合法性并预先创建本地工作目录。下节列出的细粒度缓冲区与合并调优键（如 `state.backend.rocksdb.writebuffer.*`、`execution.checkpointing.incremental`）由原生应用在通过配置对象构造对应状态后端实例时解析生效，仅将其写入进程 TOML 不会改变未显式接入配置解析器的内置算子行为（详见[完整配置项参考手册](../../deployment/config.md)）。

### 增量检查点与 RocksDB / ForSt 核心调优参数

在通过配置字典构造 RocksDB 或 ForSt 状态后端时，支持以下对齐 Apache Flink 2.0.0 的标准调优键及引擎扩展键：

#### 1. 增量检查点开关

| 配置键 | 兼容别名 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `execution.checkpointing.incremental` | `state.backend.incremental` | `false` | 设为 `true` 时，普通周期性检查点启用增量快照，仅上传新增的不可变 SST / 分段文件；触发 Savepoint 时仍始终生成独立的自包含全量快照。 |

#### 2. RocksDB 与 ForSt 共用调优键

将下表中的 `<backend>` 替换为 `rocksdb` 或 `forst`（例如 `state.backend.rocksdb.writebuffer.size`）：

| 配置键模式 | 默认值 | 取值约束与作用 |
| --- | --- | --- |
| `state.backend.<backend>.writebuffer.size` | `64 MiB` | 单个写缓冲区大小（支持 `KiB`、`MiB`、`GiB` 等二进制单位）。 |
| `state.backend.<backend>.writebuffer.count` | `2` | 写缓冲区数量上限，正整数，与单个缓冲区大小的乘积不得溢出。 |
| `state.backend.<backend>.writebuffer.number-to-merge` | `1` | 触发刷盘合并所需的最少缓冲区数（不超过 `writebuffer.count`），与 `writebuffer.size` 相乘决定日志合并刷盘的字节阈值。 |
| `state.backend.<backend>.compaction.style` | `LEVEL` | 合并策略标识，接受 `LEVEL`、`UNIVERSAL` 或 `FIFO`（忽略大小写）。 |
| `state.backend.<backend>.compaction.level.target-file-size-base` | `64 MiB` | 压实合并输出分段文件的目标基准大小。 |
| `state.backend.<backend>.thread.num` | `2` | 后台合并读取的最大并发线程数（`1..=i32::MAX`）。 |
| `state.backend.<backend>.files.open` | `-1` | 并行读取打开文件上限，`-1` 表示不限制。 |
| `state.backend.<backend>.block.cache-size` | `8 MiB` | 块缓存容量配置（正整数大小）。 |
| `state.backend.<backend>.use-bloom-filter` | `false` | 是否启用布隆过滤器选项校验（配合 `bloom-filter.bits-per-key`，默认 `10.0`）。 |

#### 3. RocksDB 专属扩展键

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `state.backend.rocksdb.write.sync-wal` | `false` | 是否在每次状态写入时同步落盘。默认 `false` 写入内存待刷批次并在 Checkpoint / Savepoint（或待刷批次达到合并阈值且无在途检查点）时统一 flush 持久化；显式 `true` 时每次写入同步落盘。 |
| `state.backend.rocksdb.compaction.level0-file-num-compaction-trigger` | `4` | 当本地累积的增量 SST 文件数达到该阈值（取值 `2` 及以上）时触发后台有序合并，防止小文件过多拖慢恢复时间。 |
| `state.backend.rocksdb.use-hard-links-for-incremental-sst` | `true` | 暂存待上传的增量 SST 时优先在同一文件系统内创建硬链接，避免大文件磁盘拷贝；跨挂载点链接失败时自动回退为文件复制。 |

#### 4. ForSt 专属异步与批次调优键

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `state.backend.forst.write-batch-size` | `2 MiB` | 写批次字节上限阈值（设为 `0` 时仅受写缓冲区合并阈值约束）。适度调大有利于在异步高并发写入下合并更多同批更新。 |
| `state.backend.forst.executor.read-io-parallelism` | `3` | 异步执行器处理纯读请求批次的并发线程数。 |
| `state.backend.forst.executor.write-io-parallelism` | `1` | 异步执行器处理包含写操作批次的并发线程数。 |
| `state.backend.forst.executor.inline-coordinator` | `false` | 设为 `true` 时在调用线程内联整理批内请求顺序，磁盘 I/O 仍在后台工作线程执行。 |
| `state.backend.forst.cache.size-based-limit` | `0` | 本地缓存容量限制（`0` 表示不限制；启用时不得小于 `cache.reserve-size`，后者默认 `256 MiB`）。 |

### 多盘并发与磁盘运维最佳实践

1. **多块本地 NVMe 目录分摊 I/O**：在原生代码中通过 `RocksDBOptions.local_db_paths` 传入多个不同物理 NVMe 磁盘上的挂载目录时，引擎会按各子任务负责的起始键组号取模，将不同子任务的本地状态均匀打散到多块磁盘上，显著提升单台高槽位 TaskManager 的并行刷盘与压实带宽。
2. **避免将本地目录放入 tmpfs 或内存盘**：除非已严格核算主机物理内存上限，否则不要将 `rocksdb.localdir` 指向 `/dev/shm` 等 `tmpfs` 挂载点，以免大状态直接挤占操作系统内存触发 OOM Killer。
3. **分离本地目录与远端检查点目录**：`state.backend.rocksdb.localdir` 存放的是单个 TaskManager 节点私有的运行期工作文件，使用主机本地高速磁盘即可；而 `checkpoint.dir` 存放的是用于跨机故障恢复的全局已完成快照，多机部署时必须位于共享存储。

## 4. 跨状态后端迁移与快照兼容性

当业务规模随时间变化，需要将现有作业从一种状态后端切换到另一种状态后端（例如从 `HashMap` 切换到 `RocksDB`，或反之）时，请遵循以下兼容性规则：

- **始终通过 Savepoint（或全量快照）切换状态后端**：HashMap、可溢写堆、RocksDB 与 ForSt 四种状态后端在生成**保存点（Savepoint）**或**全量快照**时，均采用统一的标准 `FKGS` 全量键组编码格式。因此，您可以先对原作业执行[带 Savepoint 的优雅停机](savepoints.md#4-带-savepoint-的优雅停机stop-with-savepoint)，修改新版本作业的状态后端配置后，从该保存点无缝恢复全部五类键控状态。
- **增量检查点不可跨后端直接互换**：开启增量检查点后，RocksDB 的 `.sst` 增量文件与 ForSt 的 `.fst` 增量分段各自采用专属磁盘格式，不能直接将 RocksDB 的增量 `chk-<id>/` 目录交给 ForSt 恢复（反之亦然）。切换状态后端前，请务必生成一次标准的保存点。

## 相关文档

- [Checkpoint 生产配置与运维](checkpoints.md)
- [Savepoint 运维指南](savepoints.md)
- [TaskManager 内存详解](../../deployment/memory/setup_tm_mem.md)
- [内存调优指南](../../deployment/memory/mem_tuning.md)
- [完整配置项参考手册](../../deployment/config.md)
