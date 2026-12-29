# JobManager 内存详解

JobManager 保存作业图和调度拓扑，跟踪已注册的任务槽、算子执行状态与检查点进度，并对外提供 REST API 与 Web UI 服务。为 JobManager 规划内存预算时，应重点评估**同一时刻并发运行的作业数、顶点与并行子任务总数**，以及**批量提交、检查点协调与集中故障恢复**带来的短时驻留内存峰值，而非仅按数据流每秒处理的记录条数估算。

## 配置进程总内存

`jobmanager.memory.process.size` 按**单个 JobManager 实例**生效，不同部署入口的默认回退值如下：

- **[Standalone](../resource-providers/standalone.md) 原生进程**：默认 **`1024m`**（1024 MiB，即 `1073741824` 字节），最小允许值为 **`64m`**（64 MiB）。
- **[YARN](../resource-providers/yarn.md) 部署**：ApplicationMaster 容器默认 **`1024m`**（1024 MiB）。
- **[Native Kubernetes](../resource-providers/kubernetes.md) 部署命令**：JobManager 容器默认 **`1600m`**（1600 MiB）。

### 单位、启动校验与命令行覆盖

- **单位规则**：支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位之间允许空格，例如 `"1536m"`、`"1536 MiB"`），全部按 **`1024` 进制**换算；在 Standalone 配置中，不带单位的纯数字按**字节**解析。
- **非法值启动即拒绝**：配置值小于 `64 MiB`、`0`、负数、小数、非法单位或发生整数溢出时，进程在启动阶段立即报错退出。
- **TOML 与 CLI 优先级**：可通过位置参数或 `--config <TOML文件>` 加载配置文件，并可通过 `-Dkey=value`、`-D key=value` 或 `--config key=value` 在命令行覆盖；进程先加载 TOML 文件，再按命令行出现顺序依次应用覆盖项。

![JobManager 因 32 MiB 内存预算低于 64 MiB 下限而启动失败](../../assets/screenshots/memory_rss_guardrail_cli.png)

以下示例将本机 Standalone JobManager 预算显式调至 `1536m`，并将检查点持久化到当前目录下的 `./checkpoints`（运行前确保 `flink-jobmanager` 已加入 `PATH`，端口 `6123` 和 `8081` 空闲）：

```bash
mkdir -p ./checkpoints
cat > jm.toml <<'EOF'
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
jobmanager.memory.process.size = "1536m"
rest.address = "127.0.0.1"
rest.port = 8081
checkpoint.dir = "./checkpoints"
taskmanager.memory.process.size = "1024m"
jvm.worker.memory.max = "192m"
EOF

flink-jobmanager jm.toml --serve
```

示例末尾保留了 `taskmanager.memory.process.size`（Standalone 默认同样为 `1024m`）和可选的 `jvm.worker.memory.max`，供集群在运行存量 Java JAR 时校验并传入进程外 JVM Worker（`JvmOperatorWorkerMain`）的 `-Xms` / `-Xmx` 参数。运行纯原生 Rust 作业或 SQL 查询时，填写这两项不会启动任何 JVM。执行作业还需按 [TaskManager 内存详解](setup_tm_mem.md) 启动工作进程。

进程启动时会打印 `INFO` 级别的预算日志，附带 `role`、`limit_bytes` 和 `limit_mib` 字段：

```text
Standalone process RSS limit and TaskManager budget, JVM worker -Xms64m -Xmx192m
```

> **Rust-Flink 说明 / 兼容边界**：Apache Flink 2.0.0 将 JobManager 内存细分为 JVM 堆、堆外内存、元空间和其他 JVM 开销；Rust-Flink 的 JobManager 是纯 Rust 原生进程，通过 `jobmanager.memory.process.size` 与操作系统控制组统一管理物理内存，调整 `jvm.worker.memory.max` 不会改变 JobManager 原生进程自身的 RSS 上限。由于 Native Kubernetes 部署命令在省略该键时默认按 `1600m` 生成清单，跨环境部署请显式传值。

### 在容器环境预览同一预算

以下两条命令离线输出部署计划（不连接集群调度器），核对输出 JSON 中的 `spec.jobmanager_memory_mb` 是否为 `1536`：

```bash
flink yarn-session --dry-run --output json \
  -Djobmanager.memory.process.size=1536m -Dtaskmanager.memory.process.size=1728m

flink kubernetes-session --dry-run --output json --cluster-id orders \
  -Djobmanager.memory.process.size=1536m -Dtaskmanager.memory.process.size=1728m
```

在 [YARN](../resource-providers/yarn.md) 上需结合队列配额核对 ApplicationMaster 容器的实际分配内存；在 [Native Kubernetes](../resource-providers/kubernetes.md) 上需核对 JobManager 容器的 `resources.requests.memory` 与 `resources.limits.memory`。若 JobManager 容器同时提供本地执行槽，任务执行的内存峰值也必须计入该容器。启用多副本[高可用](../ha/overview.md)时，每个主备实例各自独立消耗一份进程预算，不能将单节点所需内存按副本数平分。

## 哪些操作会抬高内存峰值

| 场景 | 主要内存开销 | 验证与调优方式 |
| --- | --- | --- |
| 同时运行多个作业 | 作业图、顶点与边、并行执行实例、槽位映射及任务状态摘要 | 对比空集群、单作业与目标并发作业数下的 `VmRSS` |
| 短时间集中提交大量作业 | 请求体缓存、作业图解析、合法性校验与集中调度分配期间的临时对象 | 记录批量提交前后的 `VmHWM` 峰值，改为分批错峰提交 |
| 大批工作节点集中注册或重连 | 资源标识、槽位画像、心跳跟踪与故障恢复重调度队列 | 结合节点数、总槽位数与主备切换恢复耗时演练峰值 |
| 协调检查点与保存点 | 子任务确认跟踪、状态句柄引用、已完成快照元数据及在途协调请求 | 对比相邻两次检查点之间的常态 `VmRSS` 与触发瞬间的峰值 |
| 高频抓取 Web UI 或 REST 详情 | 完整拓扑序列化、子任务指标聚合与历史快照详情组装 | 检查外部监控脚本是否高频轮询全量作业详情，按需收敛抓取频率与指标名 |
| 在线上传、预览或提交 Java JAR | 归档暂存、图提取子进程及按需拉起的进程外 JVM Worker | 分别观测 `flink-jobmanager` 原生进程与子进程开销，并检查外层控制组总用量 |

将检查点持久化到 `checkpoint.dir` 后，JobManager 仅在内存中保留协调元数据与最近状态句柄引用，因此磁盘上检查点文件的总字节数不等同于 JobManager 的内存需求。未启用高可用且未配置 `checkpoint.dir`（或 `state.checkpoints.dir`）时，已完成的检查点保存在内存中并在进程重启后丢失，生产部署请务必按[检查点与容错](../../ops/state/checkpoints.md)配置持久化目录。此外，在进行高并发短作业压测时，集群 `execution.step-delay-ms` 默认为 `0`（不节流），若测试作业图或提交参数设置了 `step_delay_ms` / `-Djob.step-delay-ms`，请一并核对实际作业驻留并发度（详见[配置项参考](../config.md)）。

## 核对生效配置和实际用量

在另一终端通过 REST API 查询当前 JobManager 的生效配置、集群概况与调度指标：

```bash
REST=http://127.0.0.1:8081
curl -fsS "$REST/jobmanager/config"
curl -fsS "$REST/overview"
curl -fsS "$REST/jobmanager/metrics?get=taskSlotsAvailable,taskSlotsTotal,numRegisteredTaskManagers,numRunningJobs"
```

在 Standalone 进程中，`GET /jobmanager/config`（含 `/v1/jobmanager/config`）与作业级 `GET /jobs/:id/jobmanager/config` 均返回生效的 `jobmanager.memory.process.size`，其 `value` 为**字节数字符串**：默认 `1024 MiB` 对应 `"1073741824"`，上例 `1536m` 对应 `"1610612736"`。

![JobManager 配置页中按字节显示的进程内存预算](../../assets/screenshots/memory_jm_config_webui.png)

随后在宿主机上查看原生进程的真实物理常驻内存（`ps` 的 `rss` 列单位为 KiB）：

```bash
ps -eo pid,ppid,rss,args | grep '[f]link-jobmanager'
```

使用发行版脚本后台启动时，可直接读取 `/proc/<PID>/status` 中的当前驻留内存 `VmRSS` 与历史驻留峰值 `VmHWM`：

```bash
JM_PID=$(cat log/flink-jobmanager.pid)
grep -E '^(VmRSS|VmHWM):' "/proc/$JM_PID/status"
```

> **Rust-Flink 说明 / 兼容边界**：REST 配置接口只公开白名单内的安全展示项，返回的 `jobmanager.memory.process.size` 是配置的预算上限，而非实时内存占用；任务槽与运行作业指标反映调度负载，同样不能替代操作系统 `/proc/<PID>/status` 中的真实 `VmRSS` 及控制组 `memory.current`。

## Linux RSS 护栏行为与预算反推

Linux 上的原生 JobManager **不使用 `RLIMIT_AS`**，而是每 **`500 ms`** 采样一次 `/proc/self/status` 中的 `VmRSS`：

- **85% 软水位（`ceil(limit * 85 / 100)`）**：当 `VmRSS` 达到或超过软水位（例如默认 `1024 MiB` 下约为 `870.4 MiB`，精确值为 `912680551` 字节）时，记录 `WARN` 日志 `"Process under memory pressure, pausing admission"` 并进入内存背压状态。此时 JobManager **拒绝接收新作业提交**（内部错误码 `Backpressure`，REST 接口返回 **`HTTP 503 Service Unavailable`**，错误文案含 `"JobManager under memory pressure"`）；待 `VmRSS` 回落至 85% 以下后自动恢复准入，并记录 `INFO` 日志 `"Memory pressure cleared, resuming admission"`。
- **100% 硬上限（`limit`）**：当 `VmRSS` 达到或超过配置的预算上限时，记录 `ERROR` 日志 `"Process RSS hard limit reached"`，随即执行受控退出，退出码固定为 **`137`**。
- **采样异常保持**：若某次读取 `VmRSS` 失败，保留上一次的准入状态并记录 `WARN` 日志 `"Could not sample process RSS, retaining the last admission state"`。

**容量反推示例**：假设在集中故障恢复演练中测得 `flink-jobmanager` 原生进程的 `VmHWM` 峰值为 `960 MiB`。若希望相同负载下不触发 85% 软水位背压，则 `jobmanager.memory.process.size` 至少应大于 `960 ÷ 0.85 ≈ 1129.4 MiB`，并留出安全余量（例如选用 `1536m`，此时 85% 软水位提升至约 `1305.6 MiB`）。

由于 RSS 护栏只监控 `flink-jobmanager` 原生进程本身，若同一服务组内还会运行 JAR 作业图提取子进程或进程外 JVM Worker，请按[内存配置总览](setup_mem.md)与[内存调优指南](mem_tuning.md)为外层服务组设置充足的 `cgroup` / `systemd` `MemoryMax` 硬限制。

## 按故障现象排查

1. **提交作业返回 `HTTP 503 Service Unavailable`**：检查响应体和 JobManager 日志是否包含 `"JobManager under memory pressure"` 及 `"Process under memory pressure, pausing admission"`。确认为内存背压时，先暂停客户端高频并发重试，通过 `flink list` 或 `GET /jobs/overview` 核对原作业是否已入队，待日志打印 `"Memory pressure cleared, resuming admission"` 或调高 `jobmanager.memory.process.size` 后再补交作业。
2. **仅在检查点或故障恢复期间内存突增**：对齐并发作业数、总并行度、状态句柄数量与检查点触发时刻，排查是否存在多批大作业同时触发全量快照或集中提交流程，必要时错峰提交并评估启用增量检查点。
3. **Web UI 响应变慢但现有流作业正常推进**：检查外部采集器是否以过短间隔拉取全量拓扑或日志摘要接口，缩小 `metrics?get=...` 查询字段列表并对比调整前后的 `VmRSS`。
4. **JobManager 进程以退出码 `137` 终止**：先检索宿主机日志是否输出 `"Process RSS hard limit reached"`。若存在该日志，说明原生进程自身 `VmRSS` 触及 `jobmanager.memory.process.size` 的 100% 硬上限；若日志中无此记录，则重点核查 `cgroup` 的 `memory.events`（`oom_kill`）、容器 `OOMKilled` 状态与内核 `dmesg` 日志，确认是否为同组子进程合计超出了外层控制组硬限制。更多排障步骤见[生产故障排查手册](../../ops/debugging/troubleshooting.md)。
