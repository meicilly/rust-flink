# 监控与指标指南

完善的可观测性是保障流处理作业长期稳定运行的前提。Rust-Flink 提供两套互补的监控与诊断通道：

1. **实时集群与作业监控面**：由 `flink-jobmanager` 原生提供兼容 Apache Flink 2.0.0 的 REST API v1 指标接口，并直接驱动**官方 Apache Flink 2.0.0 Angular Web UI**，方便日常巡检、查看算子吞吐倾斜与检查点进度。
2. **多协议指标采集与导出面**：提供支持标签（Labels）与高精度分位数直方图的指标注册表，原生支持 **Prometheus HTTP 主动拉取**，同时支持向 **OpenTelemetry（OTLP HTTP）**、**StatsD（UDP）**、**进程内 JMX HTTP 桥**以及结构化日志扇出上报。

## 1. Prometheus 指标暴露与采集配置

在生产环境中，推荐使用 Prometheus 定期通过 HTTP 抓取指标，并结合 Grafana 与 Alertmanager 建立大盘和告警规则。

### Prometheus HTTP 导出端点规范

启用 Prometheus HTTP 导出器（`PrometheusHttpExporter`）后，服务默认绑定 `127.0.0.1:9249`（生产跨机抓取时可配置绑定主机 `0.0.0.0` 与自定义端口，或设为 `0` 由操作系统动态分配），对外提供以下只读 HTTP 端点：

| HTTP 请求 | 响应状态码与内容类型 | 用途说明 |
| --- | --- | --- |
| `GET /metrics` | `200 OK`（`text/plain; version=0.0.4; charset=utf-8`） | 返回符合 Prometheus `0.0.4` 规范的完整指标文本快照。 |
| `GET /healthz`（或 `GET /`） | `200 OK`（正文 `OK\n`） | 轻量级存活探针接口，适合配置在 Kubernetes `livenessProbe` 或负载均衡健康检查中。 |

导出器支持**按请求实时采集（Live Scrape）**与**共享周期上报缓存（Cached Scrape）**两种模式：实时模式每次收到 `GET /metrics` 时读取最新原子指标值；缓存模式与多报告器共享同一次周期采集结果，保证 Prometheus 与日志/OTLP 看到完全一致的时间切片。

### 指标类型与 Prometheus 格式映射

指标名称中的作用域分段（如 `task.source.rows`）及标签键名中的特殊字符（如 `job-id`）会自动规范化为符合 Prometheus 数据模型的下划线格式（`task_source_rows`、`job_id`），并在 `# HELP` 注释中保留原始点分名称：

| 引擎指标类型 | Prometheus 输出类型 | 导出序列说明 |
| --- | --- | --- |
| 计数器（`Counter`） | `counter` | 单条累计计数序列，例如 `task_rows{job_id="orders"} 128400`。 |
| 瞬时值（`Gauge`） | `gauge` | 采集时刻的即时读数，例如队列长度、内存水位或空闲槽位数。 |
| 速率计（`Meter`） | `gauge` + `counter` | 自动拆分为 `<name>_rate`（每秒事件速率，`gauge`）与 `<name>_count`（累计事件总数，`counter`）两条序列。 |
| 直方图（`Histogram`） | `summary` | 自动计算并输出 `quantile="0.5"`、`0.75`、`0.95`、`0.98`、`0.99`、`0.999` 六个分位数序列，以及观测总数 `<name>_count`（带统计量注册时一并输出 `<name>_sum`）。 |

其中，生产级延迟直方图内置 **HDR 直方图**（正值范围默认最高 `0.1%` 相对误差上限）、**t-digest 直方图**（支持有符号值与高精度长尾估算）以及对应的**滑动时间窗口变体**（自动过期历史毛刺，使 P99 / P999 真实反映最近窗口期内的延迟分布）。

### Prometheus 抓取配置与验证示例

1. 先在本机或目标节点使用 `curl` 验证导出端点健康状态与指标文本：

   ```bash
   curl -fsS http://127.0.0.1:9249/healthz
   curl -fsS http://127.0.0.1:9249/metrics
   ```

   典型输出片段如下：

   ```text
   # HELP task_latency_us task.latency_us
   # TYPE task_latency_us summary
   task_latency_us{job="orders_agg",quantile="0.5"} 42
   task_latency_us{job="orders_agg",quantile="0.95"} 118
   task_latency_us{job="orders_agg",quantile="0.99"} 265
   task_latency_us{job="orders_agg",quantile="0.999"} 610
   task_latency_us_sum{job="orders_agg"} 5412090
   task_latency_us_count{job="orders_agg"} 100000
   # HELP task_rows_in task.rows_in
   # TYPE task_rows_in counter
   task_rows_in{job="orders_agg"} 100000
   ```

2. 在 Prometheus 服务端的 `prometheus.yml` 中添加抓取任务：

   ```yaml
   scrape_configs:
     - job_name: "rust-flink"
       scrape_interval: 15s
       metrics_path: "/metrics"
       static_configs:
         - targets:
             - "10.0.1.10:9249"
             - "10.0.1.11:9249"
   ```

![Prometheus 服务端 Targets 页面成功抓取 Rust-Flink 集群 /metrics 导出端点（状态 UP）](../../assets/screenshots/ops_prometheus_metrics_webui.png)

### 其他内置监控导出协议

当企业现有的可观测基础设施采用推送模型或集中式遥测网关时，同一份指标快照可同时扇出至以下内置报告器（单个报告器网络异常不会阻塞其他报告器继续工作）：

| 报告器标识 | 传输协议与默认端点 | 核心特性 |
| --- | --- | --- |
| `otel` | OpenTelemetry OTLP HTTP（默认 `http://127.0.0.1:4318/v1/metrics`） | 发送标准 OTLP JSON 负载，支持自定义 `service.name`、资源属性与租户认证请求头；仅在收到 HTTP `2xx` 确认后推进单调计数器增量基线，防止收集器抖动丢数。 |
| `statsd` | StatsD UDP（默认 `127.0.0.1:8125`） | 支持 `DogStatsD`（默认 `#key:val`）、`InfluxDb`（`,key=val`）和无标签三种格式，默认按 `1432` 字节安全 MTU 自动分包发送，避免长报文 UDP 分片丢失。 |
| `jmx` | 进程内 MBean 树 + 只读 HTTP 桥（`GET /jmx`） | 以 `org.apache.flink.<scope>:name=...,...` 组织属性树，支持 `GET /jmx?qry=org.apache.flink.task%3Aname%3D%2A` 通配查询返回 JSON，**全程零 JVM 与零 RMI 端口依赖**。 |
| `tracing` | 结构化标准日志（默认目标 `flink_metrics`） | 将指标名称、标签集、当前值与分位数输出为结构化 `INFO` 日志事件，可通过 `RUST_LOG` 独立控制开关，适合无外部监控设施的离线/边缘环境。 |

> **Rust-Flink 说明 / 兼容边界**：指标注册表、Prometheus HTTP 导出器及上述多协议报告器由原生应用显式绑定与调度，不采用 Java 版通过 `conf/` 目录反射加载外部 Reporter JAR 插件的机制；OTLP 报告器当前使用明文 HTTP JSON 映射（若需跨公网加密传输，建议在本机或同 Pod 部署 OpenTelemetry Collector Sidecar 承接转发）；进程内 JMX HTTP 桥提供只读 JSON 查询接口，不暴露 Java JMX/RMI 二进制协议。

## 2. 关键生产监控指标与告警阈值建议

除了抓取 Prometheus 端点外，监控脚本与告警探针还可以直接查询 `flink-jobmanager` REST API（默认 `127.0.0.1:8081`）暴露的集群、作业、检查点及资源指标。

### 集群容量与作业存活指标

通过 `GET /overview`、`GET /jobmanager/metrics` 与 `GET /jobs/:jobid/metrics` 获取：

| 指标名称 / 字段 | 查询端点示例 | 业务含义与生产告警建议 |
| --- | --- | --- |
| `numRegisteredTaskManagers` | `/jobmanager/metrics?get=numRegisteredTaskManagers` | 当前在线的 TaskManager 数量。**告警建议**：低于预期部署节点数并持续超过 1 个心跳周期时立即告警。 |
| `taskSlotsTotal` / `taskSlotsAvailable` | `/jobmanager/metrics?get=taskSlotsTotal,taskSlotsAvailable` | 集群总任务槽数与当前空闲任务槽数。**告警建议**：启用自动故障转移的生产集群建议预留至少 1 台工作节点的冗余空闲槽位，防止单机宕机后因无槽可用导致恢复卡死。 |
| `numRunningJobs` | `/jobmanager/metrics?get=numRunningJobs` | 当前处于 `RUNNING` 状态的作业数。常驻核心流作业突降时触发高优告警。 |
| `uptime` | `/jobs/:jobid/metrics?get=uptime` | 作业持续运行时长（毫秒）。 |
| `numRestarts` / `fullRestarts` | `/jobs/:jobid/metrics?get=numRestarts,fullRestarts` | 作业发生故障重启的累计次数。**核心告警项**：5 分钟内 `numRestarts` 增量 `> 0` 应立即触发告警，排查是否存在节点失联或进程外 JVM Worker 崩溃重启。 |

### 算子吞吐、反压与事件时间水位线指标

通过 `GET /jobs/:jobid/vertices/:vertexid/metrics` 查询各并行子任务明细（以 `<subtask_index>.<metric_name>` 返回），或通过 `GET /jobs/:jobid/vertices/:vertexid/subtasks/metrics` 直接获取跨所有并行子任务的聚合统计（支持 `agg=min,max,avg,sum,skew`）：

| 指标名称 | 类别 | 含义与排查方向 |
| --- | --- | --- |
| `numRecordsIn` / `numRecordsOut` | 累计流量 | 顶点或子任务累计输入/输出记录数。结合 `skew`（数据倾斜百分比）可快速识别是否存在热点 Key 集中在个别子任务上。 |
| `numRecordsInPerSecond` / `numRecordsOutPerSecond` | 实时吞吐 | 每秒处理记录数。若上游源端积压持续增长而该值停滞为 0，应立即检查反压与外部 Sink 响应耗时。 |
| `numBytesIn` / `numBytesOut` / `numBytesInPerSecond` / `numBytesOutPerSecond` | 字节吞吐 | 顶点输入/输出字节总量及每秒字节速率。 |
| `busyTimeMsPerSecond` | 负载繁忙度 | 每秒钟内任务处于实际计算处理状态的毫秒数（`0~1000`）。接近 `1000` 说明该算子已成为 CPU 或同步状态 I/O 瓶颈。 |
| `idleTimeMsPerSecond` | 空闲度 | 每秒钟内等待上游输入数据的毫秒数（`0~1000`）。长期接近 `1000` 说明上游数据量稀疏或上游算子受阻。 |
| `backPressuredTimeMsPerSecond` | **反压强度** | 每秒钟内因下游消费不及、输出缓冲池耗尽而被迫阻塞等待的毫秒数（`0~1000`）。Web UI 与 `/backpressure` 接口将其划分为三级：`<= 100 ms/s`（`<= 10%`）为 **`ok`**，`100~500 ms/s`（`10%~50%`）为 **`low`**，`> 500 ms/s`（`> 50%`）为 **`high`**。**定位法则**：顺着 DAG 从上游往下游找，**最后一个反压为 `ok` 但 `busyTimeMsPerSecond` 极高**的顶点即为真正的慢算子根因！ |
| `currentInputWatermark` | 水位线进度 | 当前算子接收到的最小输入事件时间水位线（毫秒时间戳；尚未收到水位线时显示 `i64::MIN` 即 `-9223372036854775808`）。也可单独请求 `/jobs/:jobid/vertices/:vertexid/watermarks` 查看所有子任务水位线，排查慢分区拖慢全局窗口触发的问题。 |

### Checkpoint 健康度指标

通过 `GET /jobs/:jobid/checkpoints` 采集，建议纳入核心 SLA 告警：

| JSON 路径字段 | 监控重点与告警建议 |
| --- | --- |
| `counts.completed` / `counts.failed` | 已完成与失败的检查点计数。**告警建议**：连续 2~3 个周期 `counts.completed` 未增长或 `counts.failed` 持续递增时触发告警。 |
| `counts.in_progress` | 当前正在进行中的检查点数（通常为 `0` 或 `1`）。 |
| `latest.completed.end_to_end_duration` | 最近一次成功检查点的端到端总耗时（毫秒）。若耗时持续超过检查点超时时间（`timeout_ms`）的 `50%`，需排查反压对齐等待或状态存储写入带宽。 |
| `latest.completed.state_size` | 最近一次快照关联的状态体积（字节）。持续线性增长且无回落趋势时，需检查有状态算子或 SQL 双流 Join 是否遗漏了状态过期清理（TTL）策略。 |
| `latest.restored.id` / `latest.restored.is_savepoint` | 记录最近一次恢复所用的快照编号与来源类型，用于区分计划内保存点发布与线上意外故障转移。 |

### 内存与网络缓冲池指标

在纯 Rust 原生引擎与进程外 JVM Worker 混合架构下，监控内存与网络缓冲池需要同时关注引擎指标与操作系统进程级指标：

1. **TaskManager REST 资源指标与内存拆分**（`GET /taskmanagers`、`GET /taskmanagers/:tmid` 与 `GET /taskmanagers/:tmid/metrics`）：
   - 节点硬件与 Flink 2.0.0 内存拆分：`GET /taskmanagers`（携带 `Accept: application/json` 请求头）与 `GET /taskmanagers/:tmid` 返回 `hardware` 和字节级 `memoryConfiguration`（`jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap`、`taskHeap`、`totalProcessMemory`）；`GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 返回生效的 `jobmanager.memory.process.size` 字节值；
   - 任务槽使用率：`taskSlotsTotal`、`taskSlotsAvailable`；
   - 托管内存与网络池接口字段：`Status.Flink.Memory.Managed.Used` / `Status.Flink.Memory.Managed.Total`、`Status.Shuffle.Netty.UsedMemory` / `Status.Shuffle.Netty.TotalMemory`；
2. **宿主机与容器级真实物理内存（RSS）监控（生产必配）**：
   - `flink-jobmanager` 与 `flink-taskmanager` 是纯原生 Rust 二进制进程，没有内嵌 JVM 堆、Metaspace 与垃圾回收器（因此在 REST 接口与 Web UI 中，为保持官方前端兼容而保留的 `Status.JVM.Memory.*` 各项指标均返回 `0`，`garbageCollectors` 为空列表）。
   - Linux 上的 Standalone 原生进程每 `500 ms` 采样 `/proc/self/status` 的 `VmRSS`（不使用 `RLIMIT_AS`），在达到预算 `85%` 软水位时触发背压告警（JobManager 返回 `HTTP 503`、TaskManager 暂停接收新槽位），达到 `100%` 硬上限时输出诊断日志并以退出码 `137` 受控退出。请通过主机 Node Exporter 或容器 cAdvisor 持续采集进程 `VmRSS`、控制组 `memory.current` 与文件描述符数量（详见[内存配置总览](../../deployment/memory/setup_mem.md)与[内存调优指南](../../deployment/memory/mem_tuning.md)）。
   - 当集群运行包含自定义 Java 算子的存量 `.jar` 作业时，请一并监控工作节点上按需拉起的 `JvmOperatorWorkerMain` 子进程数及其内存占用（子进程不计入宿主原生进程 `VmRSS`）。
3. **网络缓冲池与批流 Shuffle 内部统计**：
   - **流水线与 TCP 网络缓冲池**：网络层采用定长内存段缓冲池与基于 Credit 的流量控制，每条输入通道预留初始 Credit 内存段、每个输出子分区至少预留 1 段。当下游消费变慢耗尽可用 Credit 时，上游发送自动暂停并反映在反压指标上，绝不会无限膨胀内存。
   - **Hybrid Shuffle 与压缩指标**：在批处理或混合 Shuffle 场景下，可通过运行时统计观测内存直接命中次数（`memory_hits`）、慢消费者磁盘回读次数（`disk_reads`）、溢写缓冲区数（`spilled_buffers`）、溢写总字节数（`spilled_bytes`）以及 LZ4 / Zstd 网络帧压缩节省率。
   - **状态后端刷盘与溢写指标**：使用可溢写堆状态后端时可观测冷热条目数、冷键重载次数与段压缩次数；使用 RocksDB 状态后端时（`state.backend.rocksdb.write.sync-wal` 默认为 `false`，在检查点/保存点或写缓冲满时统一 flush 持久化；显式设为 `true` 时每次写入同步落盘），请结合检查点集中 flush 或同步落盘期间的主机磁盘 `iowait` 与 I/O 响应延迟（`await`）监控本地 NVMe SSD 健康度。

## 3. 官方 Apache Flink 2.0.0 Angular Web UI 监控面板说明

`flink-jobmanager` 在其 REST 监听端口（默认 `http://127.0.0.1:8081/`）上**纯 Rust 原生流式托管官方原版 Apache Flink 2.0.0 Angular Web Dashboard**——全程无需安装 JDK 或 Node.js，按 `64 KiB` 分块按需流式响应静态资源，空载 JobManager 常驻物理内存仅约 `7 MiB`。

> **前端静态目录发现提示**：跨目录部署独立二进制时，请在启动 `flink-jobmanager` 前设置环境变量 `export FLINK_WEB_UI_DIR=/path/to/web-dashboard`（或将 `web-dashboard` 目录置于 `flink-jobmanager` 可执行文件同级目录）。若未检测到 `web-dashboard/index.html`，服务不会报错退出，而是自动无损降级为内嵌的轻量级单页监控控制台。

### 核心监控面板巡检导览

在浏览器中打开 `http://<jobmanager-host>:8081/`，日常运维高频使用的五大面板如下：

1. **Overview（集群总览）**：
   - 顶部卡片实时展示在线 `Task Managers` 数量、`Total Task Slots` / `Available Task Slots` 以及 `Running` / `Finished` / `Canceled` / `Failed` 四种状态的作业计数；
   - 下方列表分别展示正在运行的作业与历史已完成作业，点击任意作业名称即可进入作业详情页。
2. **Running Jobs → 作业详情与算子级 DAG**：
   - **Overview（DAG 拓扑图）**：可视化渲染拆链展开后的算子级有向无环图，直观查看每个顶点的并行度、数据分发策略（如 `FORWARD`、`HASH`、`REBALANCE`、`BROADCAST`）以及状态颜色；
   - **Subtasks & Metrics**：选中具体算子顶点后，查看各并行子任务所在 TaskManager、状态、持续时间及数据倾斜情况；
   - **Backpressure（反压诊断）**：按子任务展示 `OK` / `LOW` / `HIGH` 反压等级以及 `Backpressured / Idle / Busy` 时间占比，一眼锁定流水线拥堵位置；
   - **Watermarks（水位线）**：核查各输入算子的事件时间推进进度；
   - **Checkpoints（检查点）**：查看 `Overview`（完成/失败/恢复总览）、`History`（历史每次检查点的状态、耗时与字节大小）及配置摘要；
   - **FlameGraph（火焰图）**：支持切换 `On-CPU`、`Off-CPU` 与 `Full` 视图查看栈分支占比。
3. **Task Managers（工作节点管理）**：
   - 查看所有已注册工作节点的 `Resource ID`（如 `tm-0`）、总槽位与空闲槽位数；点击节点进入详情页可查看 `Metrics` 与 `Logs` 页签。
4. **Job Manager（管理节点诊断）**：
   - 查看当前生效的集群配置信息、`Logs` 活动摘要与 `Stdout` 页签。
5. **Submit New Job（可视化上传与提交 Java JAR）**：
   - 支持直接在浏览器上传存量 Apache Flink 2.0.0 `.jar` 包（服务端自动执行 ZIP 魔数与 `unzip -tqq` CRC 完整性预检，并解析 `MANIFEST.MF` 入口类）；
   - 支持点击 **Show Plan** 在提交前预览完整算子级执行计划 DAG，或填写并行度、程序参数、保存点路径后点击 **Submit** 一键上线。

### 命令行 REST 实时诊断速查

在无图形界面的生产跳板机上，可直接使用 `curl` 获取与 Web UI 同源的 JSON 诊断数据：

```bash
BASE="http://127.0.0.1:8081"

# 1. 查看集群槽位与作业全局概览
curl -fsS "$BASE/overview"

# 2. 查看 JobManager 核心容量指标
curl -fsS "$BASE/jobmanager/metrics?get=numRegisteredTaskManagers,taskSlotsTotal,taskSlotsAvailable,numRunningJobs"

# 3. 查看指定作业运行时长与故障重启次数
curl -fsS "$BASE/jobs/<job_id>/metrics?get=uptime,numRestarts"

# 4. 查看指定算子顶点的反压等级与各子任务繁忙/反压比例
curl -fsS "$BASE/jobs/<job_id>/vertices/<vertex_id>/backpressure"

# 5. 查看算子跨所有并行子任务的聚合指标（最小值、最大值、均值、总和、倾斜度 skew）
curl -fsS "$BASE/jobs/<job_id>/vertices/<vertex_id>/subtasks/metrics?get=busyTimeMsPerSecond,backPressuredTimeMsPerSecond&agg=min,max,avg,skew"

# 6. 查看作业检查点完成统计与最新恢复基线
curl -fsS "$BASE/jobs/<job_id>/checkpoints"
```

> **Rust-Flink 说明 / 兼容边界**：
> 1. **日志端点数据来源**：Web UI 中的 `Job Manager -> Logs` 与 `Task Managers -> Logs`（对应 `/jobmanager/log` 与 `/taskmanagers/:tmid/log`，支持 `?tail=200&maxBytes=65536` 截断参数）返回的是集群与任务槽的实时运行状态摘要，**不会直接回传宿主机磁盘上的完整进程标准输出或底层崩溃栈文件**。排查底层网络报错、配置解析错误或进程外 JVM Worker 异常栈时，请直接登录目标主机或容器查阅 `$FLINK_LOG_DIR/flink-jobmanager.log`、`flink-taskmanager.log` 或重定向日志文件。
> 2. **默认采样数据说明**：当运行后端尚未开启实时任务线程栈采样时，Web UI 的反压与火焰图接口对运行中顶点会返回标准参考分布（终态顶点反压为 `0`、空闲为 `100%`），排查真实 CPU 热点时请结合 Linux `perf` / 火焰图工具与主机侧 `RUST_LOG` 诊断日志综合分析。

## 相关文档

- [生产故障排查手册](../debugging/troubleshooting.md)
- [Checkpoint 生产配置与运维](../state/checkpoints.md)
- [内存配置总览](../../deployment/memory/setup_mem.md)
- [完整配置项参考手册](../../deployment/config.md)
