# TaskManager 内存详解

TaskManager 负责接收并执行算子子任务、在节点间传输网络缓冲数据，以及维护本地运行期键控状态。规划执行节点容量时，先确定**单个 TaskManager 实例**的 `taskmanager.memory.process.size` 预算，再结合 `taskmanager.numberOfTaskSlots` 评估多少并发子任务共享这份进程内存；若运行存量 Java JAR，还需在进程预算之外单独核算进程外 JVM Worker 子进程的开销。

## 配置进程总内存和任务槽

`taskmanager.memory.process.size` 在不同部署入口具有不同的默认值，请务必按实际启动方式区分，**切勿将容器入口的 `1728m` 误认为 Standalone 的默认值**：

- **[Standalone](../resource-providers/standalone.md) 原生进程直接启动**：`taskmanager.memory.process.size` 默认值为 **`1024m`**（1024 MiB，即 `1073741824` 字节），最小允许值为 **`64m`**（64 MiB）。
- **[YARN](../resource-providers/yarn.md) 部署**：每个 TaskManager 工作容器默认 **`1728m`**（1728 MiB；JobManager 默认 `1024m`）。
- **[Native Kubernetes](../resource-providers/kubernetes.md) 部署命令**：每个独立 TaskManager 容器默认 **`1728m`**（1728 MiB；JobManager 默认 `1600m`）。

### 单位、启动校验与命令行覆盖

- **单位规则**：支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位之间允许空格，纯无单位数字在 Standalone 中按字节计），全部按 **`1024` 进制**换算。小于 `64 MiB`、`0`、负数、小数、非法单位或整数溢出在启动时直接报错拒绝。
- **TOML 与 CLI 优先级**：支持位置参数或 `--config <TOML文件>`，以及 `-Dkey=value`、`-D key=value`、`--config key=value` 命令行覆盖；先加载 TOML 文件，再按命令行顺序依次应用覆盖项。

![TaskManager 启动时的内存下限校验与内存预算查询](../../assets/screenshots/memory_rss_guardrail_cli.png)

以下示例在本机 Standalone 环境中启动一个配置了 2 个任务槽、进程预算显式设为 `1728m` 的 TaskManager（若省略 `taskmanager.memory.process.size`，则按 Standalone 默认 `1024m` 运行）。假设 JobManager 已监听 RPC `127.0.0.1:6123` 与 REST `127.0.0.1:8081`：

```bash
cat > tm.toml <<'EOF'
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
taskmanager.resource-id = "tm-orders"
taskmanager.numberOfTaskSlots = 2
taskmanager.memory.process.size = "1728m"
jvm.worker.memory.max = "192m"
EOF

flink-taskmanager tm.toml --serve
```

若从零启动整套本机会话，请先按[内存配置总览](setup_mem.md)启动 JobManager，并在 JobManager 配置中同步相同的 `taskmanager.memory.process.size` 与 `jvm.worker.memory.max`。进程启动时会输出 `INFO` 日志 `"Standalone process RSS limit and TaskManager budget, JVM worker -Xms64m -Xmx192m"`（附带 `role`、`limit_bytes`、`limit_mib` 字段）。同机部署多个 TaskManager 时，请为每个实例指定互不冲突的 `taskmanager.resource-id`。

> **Rust-Flink 说明 / 兼容边界**：直接启动 `flink-taskmanager` 未配置槽位数时默认注册 `2` 个槽，发行版默认配置与 YARN / Kubernetes 部署命令默认使用 `1` 个槽。槽位数只决定该进程可同时承载多少槽位分配，既不直接决定进程外 JVM Worker 的启动数量（仅含 Java 用户字节码的并行子任务才会启动 Worker），也不会在进程内部按槽建立独立的操作系统内存硬隔离。

## 读懂内存拆分

TaskManager 向 JobManager 注册时，会一并上报计算得到的硬件描述与字节级内存拆分。可通过 `GET /taskmanagers`（携带 `Accept: application/json` 请求头，或请求 `/v1/taskmanagers`）以及单节点详情接口 `GET /taskmanagers/:id` 查看真实生效值：

```bash
curl -fsS http://127.0.0.1:8081/overview
curl -fsS http://127.0.0.1:8081/taskmanagers/tm-orders |
  jq '{id, slotsNumber, freeSlots, hardware, memoryConfiguration, totalResource, freeResource}'
```

返回结果中：

- `hardware` 包含 `cpuCores`、`physicalMemory`（等于进程总预算字节数）、`freeMemory`（等于 `totalFlinkMemory` 字节数）与 `managedMemory`（字节）。
- `memoryConfiguration` 包含全部 10 项预算明细，**单位均为字节**。
- `totalResource` 与 `freeResource` 中的内存字段按整 MiB 展示，其中 `freeResource` 按当前空闲槽位数占总槽位数的比例线性折算。

![TaskManager 详情页中的空闲任务槽和进程内存拆分](../../assets/screenshots/memory_tm_detail_webui.png)

### 字节级拆分规则与标准数值对照

所有分项均以**字节（整数除法）**计算，按字节取整产生的余数统一归入 `taskHeap`，确保所有分项之和精确等于 `totalProcessMemory`：

| `memoryConfiguration` 字段 | 精确计算公式（按字节） | Standalone 默认 `1024m`（字节 / 约合 MiB） | 容器常用 `1728m`（字节 / 约合 MiB） |
| --- | --- | ---: | ---: |
| `totalProcessMemory` | 配置的 `taskmanager.memory.process.size` | `1073741824`（1024 MiB） | `1811939328`（1728 MiB） |
| `jvmOverhead` | `clamp(process / 10, 8 MiB, 1024 MiB)` | `107374182`（102.40 MiB） | `181193932`（172.80 MiB） |
| `jvmMetaspace` | `min(process / 10, 256 MiB)` | `107374182`（102.40 MiB） | `181193932`（172.80 MiB） |
| `totalFlinkMemory` | `process - jvmOverhead - jvmMetaspace` | `858993460`（819.20 MiB） | `1449551464`（1382.40 MiB） |
| `frameworkHeap` | `min(totalFlinkMemory / 10, 128 MiB)` | `85899346`（81.92 MiB） | `134217728`（128.00 MiB） |
| `frameworkOffHeap` | `frameworkHeap` | `85899346`（81.92 MiB） | `134217728`（128.00 MiB） |
| `managedMemory` | `totalFlinkMemory * 2 / 5`（即 40%） | `343597384`（327.68 MiB） | `579820585`（552.96 MiB） |
| `networkMemory` | `totalFlinkMemory / 10`（即 10%） | `85899346`（81.92 MiB） | `144955146`（138.24 MiB） |
| `taskOffHeap` | 固定为 `0` | `0`（0 MiB） | `0`（0 MiB） |
| `taskHeap` | `totalFlinkMemory` 扣除以上五项后的剩余字节（含余数） | `257698038`（245.76 MiB） | `456340277`（435.20 MiB） |

以 `1728m`、2 个任务槽为例，当 1 个槽被占用、1 个槽空闲时，`freeResource.managedMemory` 为 `276`（即 `552.96 ÷ 2` 向下取整）；若改为 4 个槽且 1 个槽空闲，则单个空闲槽折算的托管内存展示为 `138`，但整个进程共享的总预算并未改变。

> **Rust-Flink 说明 / 兼容边界**：上述字段沿用 Apache Flink 2.0.0 的监控契约。原生 TaskManager 自身不会启动内嵌 JVM，也不会在启动时预先占满表格中的物理内存；`taskOffHeap` 登记为 `0` 不代表原生代码不会进行堆内存分配。此外，`hardware.physicalMemory`、`hardware.freeMemory` 与 `freeResource` 反映的是该进程的预算与槽位配比，不能用来替代宿主机层面的剩余物理内存监控。

## 按网络通道估算缓冲

网络内存用于暂存算子上下游之间发送与接收的数据缓冲段。作业并行度升高或存在全连接重分区（如 `rebalance`、`keyBy`）时，单个子任务关联的输入通道与输出子分区数随之增长：

- 假设同一缓冲池服务 `2` 条输入通道和 `3` 个输出子分区，每条输入通道初始预留 `4` 个缓冲段，每个输出子分区至少预留 `1` 个缓冲段，仅基础预留就需要 `2 × 4 + 3 = 11` 段（若每段 `32 KiB`，基础预留为 `352 KiB`，实际还需计入浮动共享缓冲、序列化临时缓冲区与并发在途批次）。
- 当下游算子处理变慢触发反压时，在途数据会占满更多缓冲段。若仅个别分区持续积压，优先排查数据倾斜（热点键）与外部汇写入延迟；若全部通道普遍吃紧，可降低单个 TaskManager 的槽位数，或横向扩容更多 TaskManager 实例分摊通道数。

> **Rust-Flink 说明 / 兼容边界**：`memoryConfiguration.networkMemory` 是容量规划参考值。实际网络缓冲池的内存占用取决于运行时创建的分段数量与分段字节大小，不能直接套用 Apache Flink 的 JVM 网络内存比例微调键去改变原生缓冲池上限。

## 为 RocksDB 和 ForSt 规划托管内存

评估有状态流作业时，应区分**磁盘上的全量状态体积**与**常驻内存中的活跃工作集及待刷写缓冲**。托管内存（占 `totalFlinkMemory` 的 40%）在规划上用于承载排序、哈希表以及 RocksDB / ForSt 状态后端的写缓冲与缓存：

| 状态负载 | 需要计入进程 RSS 的内存项 | 关键配置与观测重点 |
| --- | --- | --- |
| **RocksDB 持续写入** | 内存活跃工作集、未刷盘的待刷写批次（MemTable 语义）与后台合并临时对象 | **`state.backend.rocksdb.write.sync-wal` 默认为 `false`**：写入先留在内存待刷批次中，在 Checkpoint / Savepoint 准备阶段统一 flush 持久化（当批次达到合并上限且当前无进行中的检查点时也会本地 flush）；仅显式设为 `true` 时才每次写入同步落盘。启动时若 `state.backend.type=rocksdb` 或显式配置了该键，会记录 `"RocksDB WAL configuration"`（含 `write_sync_wal` 字段） |
| **ForSt 异步微批读写** | 异步队列中的读写请求、微批合并缓冲区（`write-batch-size`）与热数据 | 区分内存写缓冲预算与本地磁盘缓存文件大小，关注高并发异步请求下的 `VmRSS` 波动 |
| **检查点与恢复高峰** | 快照准备阶段的写时复制引用、序列化缓冲区与恢复加载时的临时内存 | 分别记录平稳流处理、周期性触发检查点以及从保存点恢复三阶段的 `VmHWM` |

例如，单个 RocksDB 状态后端实例默认配置 2 个 `64 MiB` 写缓冲（单实例上限 `128 MiB`）。若一个 TaskManager 同时运行 4 个活跃有状态子任务，仅写缓冲上限就达 `4 × 128 = 512 MiB`：在 Standalone 默认 `1024m` 预算下（`managedMemory` 约 `327.68 MiB`）明显超出规划余量，应调高 `taskmanager.memory.process.size`（如 `2g` 及以上）、收敛单实例写缓冲大小，或减少单进程槽位数。

> **Rust-Flink 说明 / 兼容边界**：RocksDB 与 ForSt 的细粒度缓冲区选项由选用相应状态后端的作业解析生效，原生进程不会自动把所有状态缓存硬性截断在登记的 `managedMemory` 字节数以内。状态后端选型、WAL 持久性权衡与本地 NVMe 目录规范详见[状态后端选型与配置](../../ops/state/state_backends.md)、[内存调优指南](mem_tuning.md)及[配置项参考](../config.md)。

## 单独计算进程外 JVM Worker 开销

当存量 Java JAR 作业包含需要执行 Java 用户字节码的算子时，系统按该算子的并行子任务拉起进程外 Java 算子 Worker（`JvmOperatorWorkerMain`），并在启动命令行传入 `-Xms{min}m` 与 `-Xmx{max}m`（同一作业中由 Rust 原生接管的内置算子不会启动 JVM）：

- **显式设置 `jvm.worker.memory.max`（可选）**：合法范围为至少 **`32 MiB`**，且不超过 `taskmanager.memory.process.size` 的 **`75%`**（精确字节上限为 `maximum = process - ceil(process / 4)`）。启动时先按字节校验合法范围，再向下取整到整 MiB；越界配置在启动阶段即报错拒绝。
- **省略 `jvm.worker.memory.max` 时的自动推导**：集群路径按 `max = clamp(taskHeap 向下取整到 MiB, 32, 512)` 计算最大堆，且不超过进程总预算的一半。
  - 在 Standalone 默认 **`1024m`** 预算下，`taskHeap` 为 `257698038` 字节（约 `245.76 MiB`），推导结果为 **`-Xms64m -Xmx245m`**；
  - 在 **`1728m`** 预算下，`taskHeap` 为 `456340277` 字节（约 `435.20 MiB`），推导结果为 **`-Xms64m -Xmx435m`**。
- **初始堆与非集群基础默认值**：初始堆固定为 `-Xms = min(64 MiB, 最大堆)`（例如显式配置 `"48m"` 时传入 `-Xms48m -Xmx48m`，确保 `-Xms <= -Xmx`）。脱离集群预算覆盖的独立 Worker 基础默认值仍为 `min_heap_mb=64`、`max_heap_mb=192`（即 `-Xms64m -Xmx192m`）。

> **Rust-Flink 说明 / 兼容边界**：进程外 JVM Worker 的堆内存**不计入宿主原生进程自身的 `VmRSS`**。同时，由于 Java 算子的键控状态已通过本地 Unix Domain Socket 托管给 Rust 状态后端存储，单个 JVM Worker 通常无需配置过大的堆。若单节点并发运行多个 Java 子任务，建议显式指定合理的 `jvm.worker.memory.max`（如 `"192m"`），防止默认随大进程预算放大到 `512m` 后多子进程叠加撑满控制组。

**整组容量核算示例**：假设同一服务组（或容器）内同时运行 1 个原生进程和 4 个并发的 JVM Worker（显式设置 `jvm.worker.memory.max = "192m"`），实测原生进程峰值为 `900 MiB`，每个 JVM 另为元空间、线程栈和本地内存预留 `96 MiB`，外加 `256 MiB` 突发与页缓存余量：

```text
原生进程实测峰值                      900 MiB
4 个 JVM Worker 堆上限 (4 × 192)     768 MiB
4 个 JVM Worker 非堆预留 (4 × 96)    384 MiB
服务组页缓存与突发余量                256 MiB
--------------------------------------------
整组建议上限合计                     2308 MiB
```

此时若外层 `systemd` `MemoryMax` 或容器内存 `limits` 仅设为 `2 GiB`（2048 MiB），高负载下就会触发控制组 OOM。应将外层硬限制上调至 `2560M`～`3G`，或减少单节点并发运行的 Java 子任务数。

## 判断是否触发 Linux RSS 护栏

Linux 上的原生 TaskManager **不使用 `RLIMIT_AS`**，每 **`500 ms`** 采样一次 `/proc/self/status` 中的 `VmRSS`：

- **85% 软水位（`ceil(limit * 85 / 100)`）**：达到软水位时（Standalone 默认 `1024m` 下约为 `870.4 MiB`；显式 `1728m` 下约为 `1468.8 MiB`），记录 `WARN` 日志 `"Process under memory pressure, pausing admission"`，并拒绝新的任务部署与槽位申请，返回错误信息 `"taskmanager under memory pressure, retry after RSS falls below the soft limit"`；已运行子任务不受中断。当 `VmRSS` 回落到 85% 以下后自动恢复，记录 `INFO` 日志 `"Memory pressure cleared, resuming admission"`。
- **100% 硬上限（`limit`）**：达到配置的进程总预算时，记录 `ERROR` 日志 `"Process RSS hard limit reached"` 并受控退出，退出码为 **`137`**。
- **采样失败处理**：无法读取 `VmRSS` 时保留上一次的接收状态，并记录 `WARN` 日志 `"Could not sample process RSS, retaining the last admission state"`。

在工作节点主机上按 RSS 降序排查进程与子进程：

```bash
ps -eo pid,ppid,rss,comm --sort=-rss | head -20
```

- **Web UI 显示有空闲槽但作业无法调度落地**：检查对应节点日志是否出现 `"Process under memory pressure, pausing admission"` 及 `"taskmanager under memory pressure, retry after RSS falls below the soft limit"`。
- **进程退出码为 `137`**：核对宿主机日志是否有 `"Process RSS hard limit reached"`，并同时检查 `cgroup` 的 `memory.events` 与容器退出原因，区分是原生进程自身达到 100% 预算退出，还是同组并发 JVM Worker 叠加触发了内核控制组 OOM。完整调优与控制组配置建议见[内存调优指南](mem_tuning.md)、[内存配置总览](setup_mem.md)与[生产故障排查手册](../../ops/debugging/troubleshooting.md)。
