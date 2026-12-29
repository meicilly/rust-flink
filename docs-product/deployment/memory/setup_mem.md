# 内存配置总览

部署前先确定每个 JobManager 和每个 TaskManager 的进程内存预算，再按实际运行位置统计进程外 JVM Worker 的额外开销。运行期需要分别核对三个层面的数值：集群登记与容器申请的**配置预算**、单个原生进程实际驻留的物理内存（**`VmRSS`**），以及整个服务组或容器（含全部子进程与页缓存）的**控制组总用量**。

| 要解决的问题 | 推荐阅读 | 核心调整对象 |
| --- | --- | --- |
| 作业提交、调度或集中恢复时管理节点内存紧张或返回 `HTTP 503` | [JobManager 内存详解](setup_jm_mem.md) | `jobmanager.memory.process.size`、并发提交节奏、作业图规模 |
| 执行节点在高峰期拒接新槽位，或规划托管与网络内存拆分 | [TaskManager 内存详解](setup_tm_mem.md) | `taskmanager.memory.process.size`、每进程槽数、状态后端写缓冲 |
| 生产容量测算、RSS 85%/100% 护栏、JVM Worker 堆与 `cgroup` 硬限制协同 | [内存调优指南](mem_tuning.md) | 峰值安全余量、`jvm.worker.memory.max`、`state.backend.rocksdb.write.sync-wal`、`MemoryMax` |
| 容器或服务组被系统终止，但单个原生进程 `VmRSS` 未超限 | [内存调优指南](mem_tuning.md) · [生产故障排查手册](../../ops/debugging/troubleshooting.md) | `cgroup` / `systemd` `MemoryMax`、容器内存上限、并发 JVM Worker 数 |

![Rust-Flink 进程内存模型与 VmRSS 护栏示意图](../../assets/diagrams/08-memory-model-rss.png)

## 选择进程总内存

`jobmanager.memory.process.size` 与 `taskmanager.memory.process.size` 均按**单个进程或单个容器实例**计算。直接启动 **Standalone** 原生进程时，两项的默认值均为 **`1024m`**（1024 MiB，即 `1073741824` 字节），最小允许值均为 **`64m`**（64 MiB）。YARN 与 Native Kubernetes 部署命令为了适配容器调度规格，对未显式传值的键使用各自的容器默认值——切勿将 YARN 或 Kubernetes 的 `1728m` 误认为 Standalone 的默认预算。

| 部署入口 | 省略 `jobmanager.memory.process.size` 时 | 省略 `taskmanager.memory.process.size` 时 | 配置如何生效 |
| --- | ---: | ---: | --- |
| [Standalone](../resource-providers/standalone.md) 原生进程 | `1024m`（1024 MiB） | `1024m`（1024 MiB） | 常驻进程据此启用 Linux RSS 护栏（85% 软水位背压、100% 受控退出），TaskManager 注册时上报字节级内存拆分 |
| [YARN](../resource-providers/yarn.md) 部署 | `1024m`（1024 MiB） | `1728m`（1728 MiB） | 分别申请 ApplicationMaster 容器与每个 TaskManager 工作容器的内存配额 |
| [Native Kubernetes](../resource-providers/kubernetes.md) 部署命令 | `1600m`（1600 MiB） | `1728m`（1728 MiB） | 生成 JobManager 容器及独立 TaskManager 容器的内存 `requests` 与 `limits` |

例如，单机或跨主机部署 1 个 `1024m` 的 JobManager 和 3 个 `1024m` 的 Standalone TaskManager 时，原生进程预算合计为 `1024 + 3 × 1024 = 4096 MiB`；若按容器常用规格显式将每个 TaskManager 设为 `1728m`，则四个实例的预算合计为 `1024 + 3 × 1728 = 6208 MiB`。

> **Rust-Flink 说明 / 兼容边界**：不同部署入口的默认回退值与资源隔离方式不同。要在 Standalone、YARN 与 Kubernetes 之间复用同一份容量规划，请显式设置 `jobmanager.memory.process.size` 和 `taskmanager.memory.process.size`。向已运行的会话执行 `flink run` 不会更改常驻进程预算；修改预算后，Standalone 需重启对应进程，容器集群需按新规格重新部署。

### 单位、最小阈值与命令行覆盖规则

- **二进制单位**：支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写），数字与单位之间允许空格（如 `"1024m"`、`"1536 MiB"`、`"2 g"`），全部按 **`1024` 进制**换算（`1g = 1024m = 1024 MiB = 1073741824 B`）。在 Standalone 进程配置中，不带单位的纯正整数按**字节**解析；跨环境复制配置时请始终保留明确单位。
- **启动严格校验**：`jobmanager.memory.process.size` 与 `taskmanager.memory.process.size` 最小均为 **`64 MiB`**。小于 `64 MiB`、`0`、负数、小数、非法单位或整数溢出的配置会在进程启动阶段立即报错拒绝。
- **配置文件与命令行优先级**：Standalone 原生进程支持传入 TOML 配置文件（位置参数或 `--config <TOML文件路径>`），同时支持在命令行重复传入 `-Dkey=value`、`-D key=value` 或 `--config key=value`。进程始终**先加载 TOML 文件，再按命令行出现顺序依次应用覆盖项**。

![JobManager 和 TaskManager 拒绝低于 64 MiB 的进程内存配置](../../assets/screenshots/memory_rss_guardrail_cli.png)

## 对照 Apache Flink 2.0.0 的内存模型

Apache Flink 2.0.0 将进程总内存划分为 Flink 总内存、JVM 元空间和 JVM 开销，并在 TaskManager 的 Flink 总内存中进一步划分框架堆内外、任务堆内外、托管内存和网络内存。Rust-Flink 的 JobManager 和 TaskManager 为纯 Rust 原生进程，监控接口与 Web UI 保留同名字段以便统一容量规划和运维观测：

| 内存组成 | 在 Rust-Flink 中的含义 |
| --- | --- |
| `totalProcessMemory`（进程总内存） | 容量规划与运行保护的基准。Standalone 原生进程据此计算 Linux RSS 软/硬水位，资源提供者据此申请容器内存配额 |
| `totalFlinkMemory`（Flink 总内存） | TaskManager 进程总内存扣除兼容模型中的 `jvmOverhead` 与 `jvmMetaspace` 后的可用预算基数 |
| `frameworkHeap` / `frameworkOffHeap` / `taskHeap` / `taskOffHeap` | 框架协调与算子任务执行预算。其中 `taskOffHeap` 固定登记为 `0`，按字节拆分产生的余数归入 `taskHeap`；未显式设置 `jvm.worker.memory.max` 时，集群还用 `taskHeap` 推导进程外 JVM Worker 的最大堆 |
| `managedMemory`（托管内存） | 占 `totalFlinkMemory` 的 **40%**（`totalFlinkMemory * 2 / 5`），用于评估排序、哈希聚合以及 RocksDB / ForSt 写缓冲与缓存容量 |
| `networkMemory`（网络内存） | 占 `totalFlinkMemory` 的 **10%**（`totalFlinkMemory / 10`），用于评估上下游输入通道、输出子分区及在途缓冲开销 |
| `jvmMetaspace` / `jvmOverhead` | 监控兼容模型中的预留分项（各按进程总内存的 10% 计算并受各自上下限约束）。原生进程自身不启动内嵌 JVM；只有实际拉起的进程外 JVM Worker 子进程才拥有独立的 JVM 堆与元空间 |

![Web UI 中的 TaskManager 内存模型与各分项预算](../../assets/screenshots/memory_tm_detail_webui.png)

> **Rust-Flink 说明 / 兼容边界**：TaskManager 的内存拆分在注册时如实上报，用于资源登记、槽位折算展示与容量估算，并不会在原生进程内部对每个分项单独施加硬配额，也不代表 RocksDB 或 ForSt 已预先独占对应物理内存。Apache Flink 2.0.0 中按 JVM 直接内存或托管内存消费者权重微调的参数不能直接套用，请结合真实进程 `VmRSS` 与控制组用量验证容量（拆分公式与默认 `1024 MiB` 字节明细见 [TaskManager 内存详解](setup_tm_mem.md)）。

## 在 Standalone 中设置和核对预算

以下示例假设 `flink-jobmanager` 与 `flink-taskmanager` 已加入 `PATH`，本机端口 `6123` 和 `8081` 空闲。单机演示可共用同一份 TOML 文件；生产多机部署时可拆分为 `jm.toml` 与 `tm.toml`，若需运行存量 Java JAR，请在 `jm.toml` 中保留与工作节点一致的 `taskmanager.memory.process.size` 和 `jvm.worker.memory.max`。

```bash
cat > memory.toml <<'EOF'
jobmanager.memory.process.size = "1024m"
taskmanager.memory.process.size = "1024m"
taskmanager.numberOfTaskSlots = 2
EOF

# 使用默认 1024m 启动，也可在命令行追加 -Dtaskmanager.memory.process.size=1728m 按序覆盖
flink-jobmanager memory.toml --serve
```

在第二个终端进入同一目录启动 TaskManager：

```bash
flink-taskmanager memory.toml --serve
```

两个进程启动时都会输出 `INFO` 级别预算摘要日志，格式为：

```text
Standalone process RSS limit and TaskManager budget, JVM worker -Xms64m -Xmx245m
```

该日志同时附带结构化字段 `role`、`limit_bytes` 与 `limit_mib`（默认 `1024m` 对应 `limit_bytes=1073741824`、`limit_mib=1024`）。

在第三个终端通过 REST API 核对生效配置与 TaskManager 上报的拆分数据（测试完毕可在前两个终端按 `Ctrl+C` 依次停止 TaskManager 和 JobManager）：

```bash
curl -fsS http://127.0.0.1:8081/overview
curl -fsS http://127.0.0.1:8081/jobmanager/config
curl -fsS -H 'Accept: application/json' http://127.0.0.1:8081/taskmanagers
```

核对要点：

- `GET /jobmanager/config`（以及 `/v1/jobmanager/config` 和作业级 `GET /jobs/:id/jobmanager/config`）返回生效的 `jobmanager.memory.process.size`，`value` 为字节数字符串，默认 `1024 MiB` 对应 `"1073741824"`。
- `GET /taskmanagers`（携带 `Accept: application/json` 请求头，或直接请求 `/v1/taskmanagers`）与 `GET /taskmanagers/:id` 返回每个工作节点的 `hardware`（`cpuCores`、`physicalMemory`、`freeMemory`、`managedMemory`）和 `memoryConfiguration`（`frameworkHeap`、`frameworkOffHeap`、`jvmMetaspace`、`jvmOverhead`、`managedMemory`、`networkMemory`、`taskHeap`、`taskOffHeap`、`totalFlinkMemory`、`totalProcessMemory`），其中 `memoryConfiguration` 各字段均以**字节**为单位。

### Linux RSS 护栏如何工作

Linux 上的常驻原生进程**不使用 `RLIMIT_AS`**（避免限制虚拟地址空间误伤多线程栈与内存映射文件），而是每隔 **`500 ms`** 采样一次自身 `/proc/self/status` 中的物理常驻集 **`VmRSS`**，按本进程预算执行两级水位保护：

| `VmRSS` 占本进程预算比例 | 触发日志文案 | JobManager 行为 | TaskManager 行为 |
| --- | --- | --- | --- |
| **低于 85%** | 从背压回落时记录 `INFO`：<br>`Memory pressure cleared, resuming admission` | 正常接收作业提交；解除此前的内存背压状态 | 正常接收槽位申请与任务部署 |
| **达到 85% 且低于 100%**<br>（软水位：`ceil(limit * 85 / 100)`） | 首次越界记录 `WARN`：<br>`Process under memory pressure, pausing admission` | 拒绝新作业提交（错误码 `Backpressure`，REST 返回 **`HTTP 503 Service Unavailable`**，文案含 `JobManager under memory pressure`）；已运行作业仍可查询与管理 | 拒绝新任务部署与槽位申请（返回 `taskmanager under memory pressure, retry after RSS falls below the soft limit`）；已运行任务继续执行 |
| **达到或超过 100%**<br>（硬上限：`limit`） | 记录 `ERROR`：<br>`Process RSS hard limit reached` | 受控退出，退出码固定为 **`137`** | 受控退出，退出码固定为 **`137`** |

> **Rust-Flink 说明 / 兼容边界**：无法读取或解析 `/proc/self/status` 中的 `VmRSS` 时，护栏不会将采样值当作零，而是保留上一次的准入状态并记录 `WARN` 日志 `"Could not sample process RSS, retaining the last admission state"`。RSS 护栏只观察当前单个原生进程，500 ms 采样周期之间可能出现瞬时峰值，且不包含进程外 JVM Worker 等子进程与内核文件缓存，**不能替代 `cgroup` / `systemd` `MemoryMax` 对整组进程的内核级硬限制**。

### 用控制组保护整组进程

在启用内存控制器的 Linux 主机上，应将原生进程及其拉起的全部子进程放入同一 `cgroup` 或 `systemd` 服务单元，使用 `MemoryMax` 施加整组硬上限。下面在支持用户级内存控制的主机上用 `systemd-run` 启动一个上限为 `2G` 的临时作用域（**替代**前面的 JobManager 启动命令）：

```bash
systemd-run --user --scope --unit=rust-flink-jm -p MemoryMax=2G \
  flink-jobmanager memory.toml --serve
```

在另一终端查看整组实时用量、上限以及单进程 RSS：

```bash
systemctl --user show rust-flink-jm.scope -p MemoryCurrent -p MemoryMax
ps -eo pid,ppid,rss,comm --sort=-rss | head -20
```

`ps` 的 `rss` 列单位为 KiB。在 `cgroup v2` 环境中，建议同时核查对应控制组目录下的 `memory.current`、`memory.max` 和 `memory.events`（关注 `oom` 与 `oom_kill` 计数），以区分原生进程自身触发的 `100%` 受控退出与内核控制组触发的整组内存上限。生产单元配置范式详见[内存调优指南](mem_tuning.md)。

## 在 YARN 和 Kubernetes 中申请容器

YARN 与 Native Kubernetes 部署命令均原生解析 `jobmanager.memory.process.size` 与 `taskmanager.memory.process.size`。上线前可通过 `--dry-run --output json` 离线校验生成的资源计划（无需连接真实调度器）：

```bash
flink yarn-session --dry-run --output json \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  --taskmanager-slots 2 -Dyarn.containers.vcores=2

flink kubernetes-session --dry-run --output json --cluster-id orders \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  --taskmanager-slots 2
```

确认输出计划中 `spec.jobmanager_memory_mb` 为 `1024`、`spec.taskmanager_memory_mb` 为 `1728` 后，正式部署时还需核对：

- **YARN**：在 ResourceManager 中确认实际分配的容器内存与虚拟核心数（受队列最小分配量、递增步长及配额上限影响）。增加每容器槽位数不会自动放大单容器内存。
- **Kubernetes**：在实际工作负载与 Pod 清单中确认主容器的 `resources.requests.memory` 与 `resources.limits.memory`。若任务复用 JobManager Pod 内的本地执行槽，需在 JobManager 容器配额内一并预留任务与子进程余量。

> **Rust-Flink 说明 / 兼容边界**：离线计划仅校验客户端生成的部署参数。容器 `cgroup` 内存限制、容器内原生进程的 Linux RSS 护栏以及进程外 JVM Worker 的 `-Xmx` 堆上限各自独立生效；运行含 Java 自定义算子的作业时，容器内存 `limits` 必须覆盖原生进程峰值与并发 JVM Worker 的总开销。

## 为进程外 JVM Worker 留出空间

运行原生 Rust 作业、SQL 查询或官方 Web UI 无需安装 JDK。仅当提取或运行存量 Java Apache Flink 2.0.0 JAR 且包含需由 Java 执行的用户自定义算子时，集群才会按并行子任务拉起独立的进程外 Java 算子进程（`JvmOperatorWorkerMain`），传入 `-Xms{min}m` 与 `-Xmx{max}m`：

- **显式配置 `jvm.worker.memory.max`（可选）**：取值至少为 **`32 MiB`**，最多不超过 `taskmanager.memory.process.size` 的 **`75%`**（精确字节上限为 `process - ceil(process / 4)`）。进程启动时先按字节校验范围，再向下取整到整 MiB。
- **未配置 `jvm.worker.memory.max` 时的自动推导**：集群路径按 `clamp(taskHeap 向下取整到 MiB, 32, 512)` 计算最大堆，且不超过 TaskManager 进程预算的一半。在 Standalone 默认 `1024 MiB` 预算下，`taskHeap` 为 `257698038` 字节（约 `245.76 MiB`），自动推导为 **`-Xms64m -Xmx245m`**；脱离集群预算覆盖的独立 Worker 基础默认仍为 `min_heap_mb=64`、`max_heap_mb=192`（即 `-Xms64m -Xmx192m`）。
- **初始堆规则**：初始堆固定按 `-Xms = min(64 MiB, 最大堆)` 计算，始终保证 `-Xms <= -Xmx`。

> **Rust-Flink 说明 / 兼容边界**：进程外 JVM Worker 的堆与非堆内存属于独立子进程，**不计入宿主原生进程自身的 `VmRSS`**，`-Xmx` 也不会限制单个 JVM 的元空间、线程栈等非堆开销或多个并发 Worker 的合计内存。请结合并发运行的 Java 子任务数量显式规划 `jvm.worker.memory.max`，并用 `cgroup` / `systemd` `MemoryMax` 或容器内存上限兜底整组进程。

## 状态刷盘、步进延迟与下一步阅读

在开展内存水位验证和吞吐压测时，还需留意两项与内存驻留及压测水位直接相关的运行时默认行为：

- **RocksDB WAL 默认不逐次同步落盘**：`state.backend.rocksdb.write.sync-wal` 默认为 **`false`**，写入先驻留在内存待刷批次中，在 Checkpoint / Savepoint 准备阶段或待刷批次达到上限（且无在途检查点）时统一落盘。因此未刷盘的写缓冲会计入 TaskManager 原生进程的 `VmRSS`；仅当显式设为 `true` 时才每次写入同步落盘（启动日志输出 `"RocksDB WAL configuration"` 及 `write_sync_wal` 字段）。详见[状态后端选型与配置](../../ops/state/state_backends.md)与[内存调优指南](mem_tuning.md)。
- **调度步进延迟默认为 `0`**：集群配置键 `execution.step-delay-ms` 默认为 **`0`**（无人工节流），优先级依次为作业提交参数 `step_delay_ms`（作业图 JSON 字段或提交侧 `-Djob.step-delay-ms`） > 集群配置 `execution.step-delay-ms` > 默认 `0`。压测容量与内存水位前请核对作业图未携带示例用的非零步进延迟，详见[部署与运维配置项参考](../config.md)与[生产故障排查手册](../../ops/debugging/troubleshooting.md)。

按角色和场景继续阅读：

- [JobManager 内存详解](setup_jm_mem.md)：管理节点预算配置、峰值来源、REST 与 `/proc` 核查及 `HTTP 503` 排障。
- [TaskManager 内存详解](setup_tm_mem.md)：执行节点字节级拆分公式、默认 `1024 MiB` 与 `1728 MiB` 对照表、网络/状态与并发 JVM Worker 核算。
- [内存调优指南](mem_tuning.md)：生产容量选型公式、RSS 85%/100% 水位治理、RocksDB 写缓冲权衡与 `systemd` `MemoryMax` 整组硬限制实践。
