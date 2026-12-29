# 内存调优指南

生产集群的内存稳定性取决于三层水位是否协同：**原生进程自身的预算与 Linux RSS 护栏**、**按需拉起的进程外 JVM Worker 堆与非堆开销**，以及**操作系统 `cgroup` / `systemd` `MemoryMax`（或容器 `limits.memory`）对整组进程施加的内核硬限制**。本指南给出从初始选型、拆分核对、水位排障到状态写缓冲与控制组兜底的完整调优方法。

| 调优阶段 | 关键指标或配置键 | 配套参考文档 |
| --- | --- | --- |
| 1. 选定各入口单实例进程预算 | `jobmanager.memory.process.size`、`taskmanager.memory.process.size` | [内存配置总览](setup_mem.md) · [JobManager 内存详解](setup_jm_mem.md) |
| 2. 核对 TaskManager 内存拆分与槽位数 | `GET /taskmanagers` 的 `memoryConfiguration`、`taskmanager.numberOfTaskSlots` | [TaskManager 内存详解](setup_tm_mem.md) |
| 3. 治理 85% 背压与 100% 受控退出 | `/proc/<PID>/status` 的 `VmRSS` / `VmHWM`、HTTP `503`、退出码 `137` | [生产故障排查手册](../../ops/debugging/troubleshooting.md) |
| 4. 收敛进程外 JVM Worker 并发堆内存 | `jvm.worker.memory.max`、并发 Java 算子子任务数 | [Java JAR 与进程外 JVM Worker](../../dev/java-jar/overview.md) |
| 5. 平衡 RocksDB 写缓冲与 WAL 持久性 | `state.backend.rocksdb.write.sync-wal`、`state.backend.rocksdb.writebuffer.*` | [状态后端选型与配置](../../ops/state/state_backends.md) · [配置项参考](../config.md) |
| 6. 用控制组兜底整组进程峰值 | `systemd` `MemoryMax`、`cgroup v2` `memory.max` / `memory.events` | [独立集群部署](../resource-providers/standalone.md) |

## 1. 如何选择 JobManager 与 TaskManager 进程预算

### 区分各部署入口的默认值

在未显式配置进程内存键时，不同启动入口使用各自的默认预算。**Standalone 原生进程的 `taskmanager.memory.process.size` 默认为 `1024m`，而非容器部署命令使用的 `1728m`**：

| 部署入口 | `jobmanager.memory.process.size` 默认值 | `taskmanager.memory.process.size` 默认值 | 最小允许值 |
| --- | ---: | ---: | ---: |
| [Standalone](../resource-providers/standalone.md) 原生进程 | `1024m`（1024 MiB） | `1024m`（1024 MiB） | `64m`（64 MiB） |
| [YARN](../resource-providers/yarn.md) 部署 | `1024m`（1024 MiB） | `1728m`（1728 MiB） | `64m`（64 MiB） |
| [Native Kubernetes](../resource-providers/kubernetes.md) 部署命令 | `1600m`（1600 MiB） | `1728m`（1728 MiB） | `64m`（64 MiB） |

- **单位与合法性校验**：支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位之间允许空格，无单位正整数在 Standalone 中按字节解析），全部按 **`1024` 进制**换算。小于 `64 MiB`、`0`、负数、小数、非法单位或整数溢出在进程启动时直接报错拒绝。
- **配置来源与覆盖顺序**：支持位置参数或 `--config <TOML文件>` 加载 TOML，并支持 `-Dkey=value`、`-D key=value`、`--config key=value` 命令行覆盖；进程先加载 TOML 文件，再按命令行出现顺序依次应用覆盖。

![命令行核对进程内存下限和 TaskManager 各项内存预算](../../assets/screenshots/memory_rss_guardrail_cli.png)

### 按实测峰值与 85% 软水位反推安全预算

由于 Linux RSS 护栏在 `VmRSS` 达到预算 **85%** 时就会暂停接收新作业或新槽位，生产预算不应贴着常态均值配置，而应按**业务高峰与故障集中恢复期间的实测原生进程峰值（`VmHWM`）**反推：

```text
最低不触发背压预算 = 实测原生进程 VmHWM 峰值 ÷ 0.85
生产推荐进程预算   = 实测原生进程 VmHWM 峰值 ÷ 0.70  （或至少在 85% 软水位之下再留 15% 余量）
```

- **JobManager 选型建议**：
  - 单作业或中小并发集群：从 `1024m`～`1536m` 起步即可满足常规拓扑管理、检查点协调与 Web UI 查询。
  - 多作业高并行度集群（数十个并发作业、数千并行子任务或高频快照协调）：建议上调至 `2g`～`4g`，并在演练批量恢复后核对 `/proc/<JM_PID>/status` 中的 `VmHWM`。
  - 启动与在线核对：启动日志（`INFO`）输出 `"Standalone process RSS limit and TaskManager budget, JVM worker -Xms{min}m -Xmx{max}m"`（含 `role`、`limit_bytes`、`limit_mib`）；REST 接口 `GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 返回生效的字节数字符串（默认 `1024 MiB` 为 `"1073741824"`）。
- **TaskManager 预算与每进程槽位数权衡**：
  - **单进程少槽位（推荐 `1`～`2` 槽/进程）**：故障爆炸半径小，单个重型有状态子任务的内存尖峰不易波及过多同进程任务，适合大状态 RocksDB / ForSt 作业或混合 Java JAR 作业。
  - **单进程多槽位（如 `4`～`8` 槽/进程）**：多个子任务共享同一套网络连接与进程基础开销，但所有槽位共享同一份 `taskmanager.memory.process.size`。每增加一倍活跃有状态槽位，应同步按比例上调单个 TaskManager 的进程总内存。

## 2. 如何解读 TaskManager 内存拆分

TaskManager 注册时会将字节级内存拆分上报给 JobManager，可通过 `GET /taskmanagers`（携带 `Accept: application/json` 请求头，或请求 `/v1/taskmanagers`）与 `GET /taskmanagers/:id` 查看 `hardware`（`cpuCores`、`physicalMemory`、`freeMemory`、`managedMemory`）和 `memoryConfiguration`。

### 精确拆分算法与 Standalone 默认 `1024 MiB` 基准表

拆分全程按**字节整数运算**执行，取整余数统一归入 `taskHeap`：

1. `jvmOverhead = clamp(process / 10, 8 MiB, 1024 MiB)`
2. `jvmMetaspace = min(process / 10, 256 MiB)`
3. `totalFlinkMemory = process - jvmOverhead - jvmMetaspace`
4. `frameworkHeap = min(totalFlinkMemory / 10, 128 MiB)`，`frameworkOffHeap = frameworkHeap`
5. `managedMemory = totalFlinkMemory * 2 / 5`（40%），`networkMemory = totalFlinkMemory / 10`（10%）
6. `taskOffHeap = 0`，`taskHeap = totalFlinkMemory - frameworkHeap - frameworkOffHeap - managedMemory - networkMemory`

在 Standalone 默认 **`1024 MiB`（`1073741824` 字节）** 下，`memoryConfiguration` 各字段精确值如下：

| 字段名 | 默认 `1024 MiB` 字节值 | 折合约 MiB | 调优解读要点 |
| --- | ---: | ---: | --- |
| `totalProcessMemory` | `1073741824` | `1024.00` | 原生 TaskManager RSS 护栏的 100% 硬上限基准（85% 软水位为 `912680551` 字节，约 `870.40 MiB`） |
| `jvmOverhead` | `107374182` | `102.40` | 兼容模型预留项（最小 `8 MiB`、最大 `1024 MiB`）；当进程预算超过 `10 GiB` 时封顶于 `1024 MiB` |
| `jvmMetaspace` | `107374182` | `102.40` | 兼容模型预留项（最大 `256 MiB`）；当进程预算超过 `2560 MiB` 时封顶于 `256 MiB`，更多比例让渡给 `totalFlinkMemory` |
| `totalFlinkMemory` | `858993460` | `819.20` | 算子执行、网络缓冲与状态托管的合计规划基数 |
| `frameworkHeap` | `85899346` | `81.92` | 框架运行预留（最大 `128 MiB`） |
| `frameworkOffHeap` | `85899346` | `81.92` | 与 `frameworkHeap` 等额 |
| `managedMemory` | `343597384` | `327.68` | 状态后端写缓冲/缓存与批算子排序哈希的容量规划水位 |
| `networkMemory` | `85899346` | `81.92` | 网络通道与子分区在途缓冲规划水位 |
| `taskOffHeap` | `0` | `0.00` | 登记值恒为 `0` |
| `taskHeap` | `257698038` | `245.76` | 算子运行余额；未显式设置 `jvm.worker.memory.max` 时用于推导 JVM Worker 最大堆 |

> **Rust-Flink 说明 / 兼容边界**：`memoryConfiguration` 与 `hardware` 是面向容量规划和 Web UI 兼容展示的登记视图，原生进程内部不会按上述分项建立硬隔离墙，也不会在启动时预分配整个 `totalProcessMemory`。判断节点是否真正面临内存瓶颈，必须观测操作系统 `/proc/<PID>/status` 的 `VmRSS`、护栏日志与外层控制组的 `memory.current`。

## 3. Linux RSS 85% 软水位与 100% 硬上限行为及处置

Standalone 原生进程**不使用 `RLIMIT_AS`**（虚拟地址空间限制在多线程与内存映射场景下极易误触发分配失败），而是由独立采样线程每 **`500 ms`** 读取 `/proc/self/status` 中的 `VmRSS`：

### 水位状态机与标准返回契约

1. **软水位背压（`VmRSS >= ceil(limit * 85 / 100)` 且 `< limit`）**：
   - 进程输出 `WARN` 日志：`"Process under memory pressure, pausing admission"`。
   - **JobManager**：拒绝所有新作业提交（REST 与 RPC 提交共用同一护栏），内部错误码为 `Backpressure`，REST 接口返回 **`HTTP 503 Service Unavailable`**，错误消息含 `"JobManager under memory pressure"`。已提交运行中的作业继续执行，状态查询、检查点与取消操作不受阻断。
   - **TaskManager**：暂停接收新的任务部署和槽位申请，返回 `"taskmanager under memory pressure, retry after RSS falls below the soft limit"`；已在运行的子任务继续处理数据。
   - **自动恢复**：当 `VmRSS` 回落到 85% 软水位以下时，自动恢复准入并输出 `INFO` 日志 `"Memory pressure cleared, resuming admission"`。
2. **硬上限保护退出（`VmRSS >= limit`，即 100%）**：
   - 进程输出 `ERROR` 日志：`"Process RSS hard limit reached"`（附带 `role`、`rss_bytes`、`rss_mib`、`limit_bytes`、`limit_mib`），并立即受控退出，退出码固定为 **`137`**。
3. **采样异常兜底**：
   - 若无法读取或解析 `VmRSS`，护栏保留上一次的接收状态，输出 `WARN` 日志 `"Could not sample process RSS, retaining the last admission state"`。

### 现场快速区分两种“退出码 137”

进程自身触及 100% 硬上限受控退出与被 Linux 内核 OOM Killer 发送 `SIGKILL`（`128 + 9 = 137`）终止，外层看到的退出码均为 `137`。排障时按以下两步立即定界：

- **第一步查应用日志**：检索 `flink-jobmanager.log` 或 `flink-taskmanager.log` 末尾是否有 `"Process RSS hard limit reached"`。若有，说明单个原生进程 `VmRSS` 超过了自身配置的 `*.memory.process.size`，应调大该进程预算或降低单进程状态/并发负载。
- **第二步查控制组事件与内核日志**：若应用日志戛然而止且无 `"Process RSS hard limit reached"`，执行 `cat /sys/fs/cgroup/<路径>/memory.events` 查看 `oom_kill` 计数（或查看容器 `OOMKilled` 状态与 `dmesg -T | grep -i oom`）。若 `oom_kill > 0`，说明原生进程 + 子进程（如并发 JVM Worker）+ 页缓存合计触及了外层 `cgroup` / 容器硬上限。

## 4. 进程外 JVM Worker 堆调优

仅当运行存量 Java Apache Flink 2.0.0 JAR 且包含需在 JVM 中执行的用户自定义算子时，系统才按并行子任务拉起进程外 `JvmOperatorWorkerMain` 子进程，传入 `-Xms{min}m` 与 `-Xmx{max}m`：

- **自动推导规则（未设置 `jvm.worker.memory.max`）**：
  - `max = clamp(taskHeap 向下取整到 MiB, 32, 512)`，且不超过 `taskmanager.memory.process.size` 的一半；初始堆 `-Xms = min(64 MiB, max)`，始终保证 `-Xms <= -Xmx`。
  - 例如 Standalone 默认 `1024m` 预算下推导为 `-Xms64m -Xmx245m`；`1728m` 预算下推导为 `-Xms64m -Xmx435m`；`4g` 及以上大预算下封顶于 `-Xms64m -Xmx512m`。
  - 脱离集群预算路径的独立 Worker 基础默认值仍为 `min_heap_mb=64`、`max_heap_mb=192`（`-Xms64m -Xmx192m`）。
- **显式限制规则（推荐多槽/高并发场景使用）**：
  - `jvm.worker.memory.max` 显式取值范围为 **`32 MiB`** 至 **`75% * taskmanager.memory.process.size`**（精确字节上限为 `process - ceil(process / 4)`），启动时先按字节校验再向下取整到整 MiB。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **堆外隔离核算**：进程外 JVM Worker 是独立的操作系统子进程，其 JVM 堆与元空间、线程栈、直接内存等非堆占用**不计入宿主原生进程自身的 `VmRSS`**。
> 2. **紧凑堆配置建议**：Java 算子的键控状态（`ValueState` 等）已通过本地 Unix Domain Socket 托管给 Rust 状态后端维护，不在 JVM 堆内重复缓存大状态。若单台主机或单容器并发运行多个 Java 子任务，建议显式配置紧凑的 `jvm.worker.memory.max`（如 `"128m"` 或 `"192m"`），避免大进程预算下自动推导到 `512m` 后多子进程叠加耗尽宿主机物理内存。详见 [Java JAR 兼容与进程外 JVM Worker 指南](../../dev/java-jar/overview.md)。

## 5. 状态后端内存、RocksDB WAL 刷盘与压测步进延迟

### RocksDB WAL 默认不逐次同步落盘（`state.backend.rocksdb.write.sync-wal`）

使用内嵌 RocksDB 状态后端（`state.backend.type = "rocksdb"`）时，预写日志同步策略由 `state.backend.rocksdb.write.sync-wal` 控制，**默认值为 `false`**：

- **默认 `false`（批量与快照对齐持久化）**：算子的状态写入先留在内存中的待刷批次（MemTable 语义），在 Checkpoint / Savepoint 准备阶段统一 flush 持久化；当待刷批次累积达到合并上限且当前没有进行中的检查点时，也会自动执行本地 flush。这一默认设计消除了逐次写操作同步刷盘的磁盘延迟瓶颈，但**驻留在内存中的待刷批次与活跃工作集会占用 TaskManager 原生进程的 `VmRSS`**。当单节点承载多个有状态子任务时，请将 `state.backend.rocksdb.writebuffer.size` × `writebuffer.count` × 并发子任务数纳入 `taskmanager.memory.process.size` 预算。
- **显式设为 `true`（逐次写入同步落盘）**：每次状态写入都同步发布本地日志落盘，提供更强的单机突发断电本地持久性，但单算子写入吞吐会受底层磁盘物理同步延迟约束，启用时务必将 `state.backend.rocksdb.localdir` 指向低延迟本地 NVMe SSD。
- **启动日志核对**：当配置了 `state.backend.type = "rocksdb"` 或显式设置了 `state.backend.rocksdb.write.sync-wal` 时，进程启动会输出 `INFO` 日志 `"RocksDB WAL configuration"` 及结构化字段 `write_sync_wal`（`false` 或 `true`）。状态后端完整参数详见[状态后端选型与配置](../../ops/state/state_backends.md)、[部署与运维配置项参考](../config.md)与[生产故障排查手册](../../ops/debugging/troubleshooting.md)。

![RocksDB 未启用 WAL 逐次同步刷盘时的检查点统计与快照大小](../../assets/screenshots/ops_rocksdb_state_backend_cli.png)

### 压测容量前核对步进延迟（`execution.step-delay-ms`）

在开展极限吞吐压测或高负载内存水位摸底时，请确认作业未附带额外的人工步进节流延迟：

- 集群配置键 `execution.step-delay-ms` **默认为 `0`**（源端连续步进不附加休眠）。
- 生效优先级为：**作业提交参数 `step_delay_ms`**（作业图 JSON 顶层字段 `step_delay_ms`，或 `flink run` 提交侧 `-Djob.step-delay-ms=<毫秒>`） **>** **集群配置 `execution.step-delay-ms`** **>** **默认 `0`**。
- 若复用了带有 `"step_delay_ms": 10` 的演示作业图，压测前请将其改为 `0` 或在提交命令行传入 `-Djob.step-delay-ms=0`，以确保在真实业务流量速率下观测内存峰值与反压表现（详见[部署与运维配置项参考](../config.md)、[Java JAR 指南](../../dev/java-jar/overview.md)及[生产故障排查手册](../../ops/debugging/troubleshooting.md)）。

## 6. 使用 cgroup / systemd `MemoryMax` 作为整组进程硬限制

无论是否启用原生进程的 Linux RSS 护栏，生产 Linux 部署都应结合 **`cgroup v2` / `systemd` `MemoryMax`**（或在 YARN / Kubernetes 中配置容器内存硬上限）对**整个服务组**施加操作系统级保护：

1. **覆盖全部子进程与页缓存**：RSS 护栏仅采样当前单个原生进程的 `VmRSS`；而 `systemd` 服务单元默认将宿主进程及其派生的进程外 JVM Worker、JAR 图提取器等所有子进程纳入同一控制组统一计量。
2. **消除采样窗口盲区**：500 ms 用户态轮询无法拦截毫秒级突发大内存分配，而内核 `cgroup` 内存控制器在物理页分配路径上实时生效，可防止单个失控服务拖垮整台物理机。

### 推荐的 `systemd` 容量梯度与配置示例

规划服务单元配额时，确保外层控制组硬限制高于原生进程预算与所有并发子进程峰值之和：

```text
MemoryMax >= 原生进程 *.memory.process.size
           + 并发 JVM Worker 数 × (jvm.worker.memory.max + 单 JVM 非堆预留 96~128 MiB)
           + 本地状态文件页缓存与突发余量（建议 256~512 MiB）
```

例如，某工作节点运行 1 个 `taskmanager.memory.process.size = "2048m"` 的原生 TaskManager，最多同时运行 2 个 `-Xmx192m` 的进程外 JVM Worker（合计约 `2 × (192 + 96) = 576 MiB`），再留约 `448 MiB` 页缓存与突发余量，可将 `systemd` 服务单元的 `MemoryHigh` 设为 `2800M`、`MemoryMax` 设为 `3072M`（`3G`）：

```ini
[Unit]
Description=Rust-Flink TaskManager
After=network.target

[Service]
Type=simple
User=flink
WorkingDirectory=/opt/rust-flink
ExecStart=/opt/rust-flink/bin/flink-taskmanager /opt/rust-flink/conf/tm.toml --serve
MemoryAccounting=yes
MemoryHigh=2800M
MemoryMax=3G
Restart=on-failure
RestartSec=5s

[Install]
WantedBy=multi-user.target
```

服务上线后，持续采集以下控制组指标并与原生进程日志交叉比对：

```bash
systemctl show rust-flink-tm.service -p MemoryCurrent -p MemoryPeak -p MemoryHigh -p MemoryMax
```

- 若原生进程先触发 `85%` 软水位（`"Process under memory pressure, pausing admission"`）而 `MemoryCurrent` 仍远低于 `MemoryMax`，说明子进程开销可控，瓶颈集中在原生进程状态或高并发算子内存，优先调高 `taskmanager.memory.process.size` 或优化状态写缓冲。
- 若原生进程未报警而控制组频繁触发 `MemoryHigh` 回收或 `MemoryMax` 终止（`oom_kill > 0`），说明并发进程外 JVM Worker 或本地文件缓存超出预期，应收敛 `jvm.worker.memory.max`、减少单机并发槽位，或同步调高 `MemoryMax`。
