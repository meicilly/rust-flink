# 生产故障排查手册

本手册汇总了 Rust-Flink 在集群部署、Web UI 操作、存量 Java Flink 2.0.0 JAR 运行、状态快照容错、性能调优及外部数据库 CDC 接入中的高频故障现象、触发根因与可直接执行的修复命令，供生产值班与上线排障快速检索。

## 排障前置工具箱：如何查看真实日志与开启调试级别

在定位任何异常前，请先确认您查看的是**宿主机或容器落盘的真实进程日志**：

1. **日志文件位置**：
   - 使用发行版 `bin/start-cluster.sh`、`jobmanager.sh`、`taskmanager.sh` 启动时，日志默认位于 `$FLINK_LOG_DIR/flink-jobmanager.log` 与 `$FLINK_LOG_DIR/flink-taskmanager.log`（未设置 `FLINK_LOG_DIR` 时默认为 `$FLINK_HOME/log/`）；
   - 直接在命令行后台运行 `flink-jobmanager` / `flink-taskmanager` 二进制时，请查看启动命令中重定向输出的目标日志文件（注意：Web UI 中的 `/jobmanager/log` 仅展示集群槽位与作业状态摘要，不包含操作系统级错误与子进程异常栈）。
2. **动态提高日志级别（`RUST_LOG`）**：
   - `flink-jobmanager` 与 `flink-taskmanager` 优先读取环境变量 `RUST_LOG`，其次读取 TOML 中的 `log.level`（默认 `"info"`）。需要抓取详细 RPC、状态与集群协调轨迹时，可在启动前设置：

     ```bash
     export RUST_LOG="debug"
     ```

   - 注意：`RUST_LOG` 或 `log.level` 表达式拼写非法时，进程会在启动阶段直接返回配置错误并拒绝启动，不会静默回退。

![在官方 Web UI 的 Job Manager 页面查看日志文件列表与在线诊断页签](../../assets/screenshots/ops_jobmanager_logs_webui.png)

## 1. 集群启动失败与工作节点失联

### 现象 A：执行 `flink-jobmanager` 或 `flink-taskmanager` 后打印一行完成提示就立即退出（退出码 `0`）

- **真实根因**：`flink-jobmanager` 与 `flink-taskmanager` 默认不会自动进入常驻守护模式。若既未在命令行传入 `--serve`，也未在 TOML 配置文件中设置 `cluster.serve = true`，进程仅执行一次配置解析与引导自检，完成后立即正常退出，不绑定任何 RPC 或 REST 端口。
- **解决方法**：
  1. 在启动命令中显式追加 `--serve`：

     ```bash
     ./bin/flink-jobmanager conf/jm.toml --serve
     ./bin/flink-taskmanager conf/tm.toml --serve
     ```

  2. 或在 `jm.toml` / `tm.toml` 中固化常驻配置：

     ```toml
     [cluster]
     serve = true
     ```

  3. 观察进程日志输出 `Flink JobManager ready` 与 `Flink TaskManager ready` 即代表服务已进入常驻监听状态。

### 现象 B：启动时报配置错误（`ambiguous key`、内存预算非法或整数解析失败）

- **真实根因**：
  1. **键名冲突（`ambiguous key`）**：同一份 TOML 文件中既写了扁平点分键（如 `'jobmanager.rpc.port' = 6123`），又写了展开后同名的嵌套表（如 `[jobmanager.rpc]` 下的 `port = 6123`）；
  2. **心跳/端口附带了单位后缀**：在进程 TOML 中，心跳与端口参数（`heartbeat.timeout`、`heartbeat.interval`、`jobmanager.rpc.port`、`rest.port`）均按纯无符号整数解析（时间单位固定为毫秒）。若写成带单位字符串如 `heartbeat.interval = "250 ms"`，常驻启动阶段解析 `u64` 会直接报错退出；
  3. **内存预算越界或单位非法**：`jobmanager.memory.process.size` 与 `taskmanager.memory.process.size`（Standalone 默认均为 `1024 MiB`；YARN 默认 TaskManager `1728m`；Native Kubernetes 部署命令默认 JobManager `1600m` / TaskManager `1728m`）最小允许值均为 **`64 MiB`**，仅接受 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib` 二进制单位（忽略大小写、允许空格、Standalone 中纯数字按字节解析，支持 TOML 及 CLI `-Dkey=value` / `-D key=value` / `--config`）。若配置为非法单位、`0`、负数、小数、小于 `64 MiB`（例如误写纯数字 `"1024"` 被当作 `1024` 字节），或可选的 `jvm.worker.memory.max` 超出 **`32 MiB` 至 `75% * taskmanager.memory.process.size`** 范围，进程会在启动阶段立即报错拒绝。
- **解决方法**：在 TOML 中统一采用同一种书写风格，将毫秒数与端口号写为纯整数，并为内存键显式带上合法二进制单位。进程就绪后可通过 `GET /jobmanager/config`（及 `GET /jobs/:id/jobmanager/config`）核对生效字节值，并通过 `GET /taskmanagers` 与 `GET /taskmanagers/:id` 的 `hardware` / `memoryConfiguration` 核对按 Flink 2.0.0 模型拆分的各项内存预算（`jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap`、`taskHeap`）：

  ```toml
  jobmanager.memory.process.size = "1024m"
  taskmanager.memory.process.size = "1728m"
  heartbeat.timeout = 3000
  heartbeat.interval = 250
  ```

### 现象 C：TaskManager 启动数秒后报连接失败退出，或 Web UI 显示 `Task Managers` 为 `0`

- **真实根因**：
  1. `tm.toml` 中的 `jobmanager.rpc.address` / `jobmanager.rpc.port` 与 JobManager 实际监听的 RPC 地址不一致（常见误区是把 REST 端口 `8081` 填成了 `jobmanager.rpc.port`，RPC 默认端口应为 `6123`）；
  2. 跨物理机部署时，JobManager 的 `jobmanager.rpc.address` 保持了默认的回环地址 `"127.0.0.1"`，导致远端节点无法建连；
  3. 未先启动 JobManager 或防火墙阻断了 RPC 端口。
- **解决方法**：
  1. 多机部署时，将 JobManager 配置中的 `jobmanager.rpc.address` 设为本机内网可路由 IP（或 `"0.0.0.0"`），并确保所有 TaskManager 指向该内网 IP 与相同的 `jobmanager.rpc.port`；
  2. 启用文件系统高可用（`high-availability.type = "filesystem"`）时，确认主备 JobManager 与所有 TaskManager 配置了完全一致的共享 `high-availability.storageDir`；
  3. 启动后通过 `curl -fsS http://<jm-rest-host>:8081/overview` 确认 `taskmanagers` 与 `slots-total` 已大于 `0`。

### 现象 D：打开浏览器看到的不是官方 Apache Flink 2.0.0 Angular 界面，而是简版监控单页

- **真实根因**：JobManager 启动时按 6 级路径探测 `web-dashboard/index.html`（优先环境变量 `FLINK_WEB_UI_DIR` → 可执行文件同级 `web-dashboard` → 当前工作目录 `./web-dashboard` 等）。脱离安装目录单独拷贝二进制运行且未设置环境变量时，服务端会自动无损降级为内嵌轻量级兜底页。
- **解决方法**：将前端静态目录 `web-dashboard` 放置到 `flink-jobmanager` 可执行文件同级目录，或在启动前显式导出环境变量并重启 JobManager：

  ```bash
  export FLINK_WEB_UI_DIR="/opt/rust-flink/web-dashboard"
  ```

## 2. 端口冲突（`Address already in use`）

- **典型报错**：启动 `flink-jobmanager`、`flink-taskmanager` 或 Prometheus 导出器时失败退出，日志提示 `Address already in use`（`os error 98` / `48`）。
- **真实根因**：默认端口（JobManager RPC `6123`、REST / Web UI `8081`、Prometheus 指标端口 `9249`）已被本机遗留的旧集群进程或其他服务占用。
- **排查与解决命令**：
  1. 使用 `ss`（或 `lsof`）定位占用端口的进程 PID：

     ```bash
     ss -ltnp | grep -E ':6123|:8081|:9249'
     ```

  2. 若确认为残留的旧测试集群进程，向其发送优雅停止信号（如使用发行版脚本可直接执行 `./bin/stop-cluster.sh`）；
  3. 若需在同一台机器并行运行多套集群，按如下规则错开端口：
     - **JobManager**：修改 `jm.toml` 中的 `jobmanager.rpc.port` 与 `rest.port`（或命令行直接传入 `--rest-addr 127.0.0.1:18081`，命令行参数优先级最高），同时在使用 `flink` CLI 时通过 `-m 127.0.0.1:18081` 指定新的 REST 地址；
     - **TaskManager**：始终保持 `taskmanager.rpc.port = 0`（默认值），由操作系统内核自动分配不冲突的空闲监听端口，无需手工逐台分配端口。

## 3. Web UI 上传 JAR 校验失败或无法提交

在官方 Web UI 的 **Submit New Job**（`/#/submit`）上传 `.jar` 文件或点击 `Show Plan` / `Submit` 时，常见四类拦截错误（所有校验均在服务端安全隔离完成，不会影响集群稳定性）：

| 报错状态码 / 现象 | 触发根因 | 排查与解决方法 |
| --- | --- | --- |
| 上传返回 **`HTTP 400 Bad Request`**（或 CLI 报 `ZipException`） | ① 上传的文件不是合法 ZIP/JAR 归档（缺失 `PK\x03\x04` 魔数），或在传输中被截断，被服务端 `unzip -tqq` 全成员 CRC 完整性预检拦截；<br>② JobManager 所在宿主机/精简容器镜像未安装 `unzip` 命令。 | ① 在本地执行 `unzip -t your-job.jar` 校验归档完整性，重新执行 `mvn package` / `gradle shadowJar` 打包后重传；<br>② 在 JobManager 宿主机或容器中确认 `which unzip` 可用（如 Debian/Ubuntu 执行 `apt-get install -y unzip`）。 |
| 上传返回 **`HTTP 413 Payload Too Large`** | 超出 Web UI 上传仓库内置的安全配额上限：**单实例最多保留 `64` 个已上传 JAR 文件、累计总大小上限 `32 MiB`**。 | ① 在 Web UI 的 **Submit New Job** 列表中点击历史废弃 JAR 右侧的删除按钮释放配额；<br>② 若单个 Fat JAR 体积超过 `32 MiB`，建议将 Flink 运行时公共依赖设为 `provided` 瘦身打包，或改在跳板机使用命令行 `./bin/flink -m <host:port> run your-fat-job.jar` 直接提取并提交。 |
| 点击 `Show Plan` / `Submit` 报错提示缺少入口类（Entry Class） | JAR 包内的 `META-INF/MANIFEST.MF` 既未声明 `program-class`，也未声明 `Main-Class`，且提交时未手工指定主类名。 | 在 Web UI 展开该 JAR 的提交表单，在 **Entry Class** 输入框填入完整类名（如 `com.example.StreamingJob`）；使用 CLI 提交时添加 `-c com.example.StreamingJob`。 |
| 上传报临时目录 I/O 失败或权限不足 | 默认使用的系统临时目录空间已满或只读。 | 启动 JobManager 前通过环境变量 `export FLINK_WEB_JAR_DIR=/data/rust-flink/web-jars` 指定空间充足且可写的专用暂存目录。 |

## 4. JDK 17 缺失或进程外 JVM Worker 崩溃重启

> **先明确是否需要 JDK**：运行纯 Rust 原生作业、SQL 客户端查询或访问官方 Web UI **完全不需要安装任何 JDK**。仅当提取或运行存量 Java Apache Flink 2.0.0 `.jar` 作业时，运行 `flink` CLI、`flink-jobmanager`（供 Web UI 预览/提交）及 `flink-taskmanager`（供拉起进程外 JVM Worker）的节点才需要 **JDK 17+** 及桥接运行库。

### 现象 A：提交或预览 `.jar` 时报 `Cannot start JAR extractor`、`FLINK_JVM_BRIDGE_JAR not found` 或 `UnsupportedClassVersionError`

- **真实根因**：
  1. 节点未安装 JDK 17+，或系统 `PATH` / `JAVA_HOME` 指向了旧版 Java 8 / Java 11（Flink 2.0.0 字节码与桥接器要求 **Java 17 及以上**）；
  2. 将二进制拷贝到独立生产目录运行后，未配置桥接包 `flink-jvm-bridge.jar` 与 Flink 2.0.0 标准 `lib/` 依赖目录路径。
- **排查与解决命令**：
  1. 在客户端、JobManager 和所有 TaskManager 节点核对 Java 版本与三个关键环境变量：

     ```bash
     export FLINK_JAVA_HOME="/opt/jdk-17"
     export JAVA_HOME="$FLINK_JAVA_HOME"
     export FLINK_JVM_BRIDGE_JAR="/opt/rust-flink/tools/flink-jvm-bridge/flink-jvm-bridge.jar"
     export FLINK_DIST_LIB_DIR="/opt/rust-flink/tools/flink-2.0.0/lib"

     "$FLINK_JAVA_HOME/bin/java" -version
     ls -lh "$FLINK_JVM_BRIDGE_JAR" "$FLINK_DIST_LIB_DIR"
     ```

  2. 若用户 `main()` 方法在构建 `StreamExecutionEnvironment` 阶段访问了耗时的外部元数据导致超过提取器 `30 s` 硬超时，请将外部重型连接初始化移入算子的 `open()` 生命周期方法中，切勿在 `main()` 构图阶段阻塞。

### 现象 B：Java JAR 作业运行期 `numRestarts` 增加，日志出现 JVM Worker 子进程异常退出或请求超时

- **架构隔离机制**：当 Java 作业中包含自定义 UDF、`KeyedProcessFunction` 等非内置算子时，TaskManager 会为该算子的并行子任务按需拉起独立的进程外 `JvmOperatorWorkerMain`（通过独占且建连后立即 `unlink` 的 Unix Domain Socket 通信）。若用户 Java 代码发生 `OutOfMemoryError`、未捕获异常、死循环卡死超过请求保护阈值（默认连接 `15s`、单次请求 `30s`），TaskManager 会自动使用 `SIGKILL` + `wait()` 干净收割失控子进程（绝不残留孤儿进程或拖垮 Rust TaskManager），随后由 JobManager 触发作业从最近一次已完成 Checkpoint 自动重启恢复。
- **排查与解决方法**：
  1. **定位 Java 异常栈**：查看对应节点的 `flink-taskmanager.log`，检索 `JvmOperatorWorker` 或 Java 异常类名（如 `NullPointerException`、`OutOfMemoryError`、`Timeout`）；
  2. **治理 Java 堆内存不足（`OutOfMemoryError: Java heap space`）**：
     - 集群拉起 `JvmOperatorWorkerMain` 时会透传 `-Xms` 与 `-Xmx`（初始堆 `-Xms = min(64 MiB, 最大堆)`，始终保证 `-Xms <= -Xmx`）。未配置 `jvm.worker.memory.max` 时，最大堆按 TaskManager 的 `taskHeap` 预算安全推导（约束在 `32`～`512 MiB` 且不超过进程预算的一半，如 Standalone 默认 `1024 MiB` 下为 `-Xms64m -Xmx245m`；脱离集群的独立基础默认为 `-Xms64m -Xmx192m`），因为键控 `ValueState` 已由 Rust 状态后端接管；
     - 若用户在 Java 算子成员变量中自行缓存了大字典或大数组，请优先改用托管状态（`ValueState` / `BroadcastState`），或在 `32 MiB` 至 `75% * taskmanager.memory.process.size` 范围内显式调高 `jvm.worker.memory.max`，并核算单机并发 Java 子任务总堆与非堆开销不超过宿主机或容器硬限制（详见[内存配置总览](../../deployment/memory/setup_mem.md)与[内存调优指南](../../deployment/memory/mem_tuning.md)）；
  3. **限制无限崩溃重启风暴**：在 `jm.toml` 中设置最大自动重启次数上限，使存在永久性代码 Bug 的作业在耗尽重试配额后快速暴露为 `FAILED` 并告警：

     ```toml
     jvm.worker.max-restarts = 3
     ```

![在官方 Web UI 作业详情的 Exceptions 页签核查 Root Exception 与历史异常记录](../../assets/screenshots/ops_exceptions_webui.png)

## 5. Checkpoint 超时与 Savepoint 失败

### 现象 A：Checkpoint 频繁失败或超时（`counts.failed` 持续增长）

按以下优先级逐项排查：

1. **下游严重反压阻塞屏障对齐（最常见）**：
   - 执行 `curl -fsS http://<jm-rest>:8081/jobs/<job_id>/vertices/<vertex_id>/backpressure` 检查是否存在 `high` 反压顶点；
   - 解决下游外部存储写入瓶颈或扩容并发度；对于无法立即消除的突发反压，适度调大检查点超时时间（如 `timeout_ms` 从 `5000` 调至 `60000`~`180000`）、配置相邻检查点最小暂停时间，或在原生流任务中启用非对齐检查点（`Unaligned` / `AlignedWithTimeout`，详见 [Checkpoint 生产配置与运维](../state/checkpoints.md#4-exactly-once-屏障对齐与非对齐检查点)）。
2. **`checkpoint.dir` 写入缓慢、空间耗尽或权限缺失**：
   - 执行 `df -h` 与 `df -i` 检查 `checkpoint.dir` 所在挂载点的剩余空间与 inode；
   - 多机集群中检查是否误将 `checkpoint.dir` 设为了单机本地目录（导致其他节点或备用 JM 无法访问）。
3. **大状态每次全量上传耗时过长**：
   - 若单作业状态达到数 GiB 仍在使用全量快照，建议评估切换为支持增量检查点的 RocksDB 或 ForSt 状态后端（开启 `execution.checkpointing.incremental = true`）。

### 现象 B：触发或恢复 Savepoint 报错

- **触发报错（配置错误）**：检查传入的保存点目标父目录是否与 `checkpoint.dir` 相同或互为子目录。请务必使用完全分离的同级目录（如 `/var/lib/rust-flink/checkpoints` 与 `/var/lib/rust-flink/savepoints`）。
- **恢复报错 `savepoint contains unmapped operator state`**：
  - 首先核对 `-s` 传入的是不是具体的保存点子目录（如 `.../savepoints/savepoint-12-xxxx`），而**不是**外层父目录 `.../savepoints`；
  - 其次核对新版本作业是否修改或遗漏了原有状态算子的 `.uid(...)` / 顶点 `id`。若因误改 UID 导致，请修正代码改回原 UID 重新打包，**切勿盲目加 `-n`**；仅当确认是主动删除了废弃算子时，才添加 `-n`（`--allowNonRestoredState`）跳过未映射状态（详见[作业升级与扩缩容指南](../upgrading.md#2-有状态算子-uid-管理规范)）。

## 6. 内存压力背压（`HTTP 503` / 槽位拒接）与进程退出码 `137`

- **典型现象**：
  1. 向集群提交新作业时 REST 接口返回 **`HTTP 503 Service Unavailable`**（响应体含 `"JobManager under memory pressure"`），或 Web UI 显示有空闲任务槽但作业无法调度落地（日志含 `"taskmanager under memory pressure, retry after RSS falls below the soft limit"`）；
  2. `flink-jobmanager` 或 `flink-taskmanager` 进程突然退出，退出码为 **`137`**。
- **真实根因（Linux RSS 护栏与控制组边界）**：
  - Linux 上的常驻原生进程**不使用 `RLIMIT_AS`**，而是每 **`500 ms`** 采样 `/proc/self/status` 中的 **`VmRSS`**：
    - **`85%` 软水位（`ceil(limit * 85 / 100)`）**：触发 `WARN` 日志 `"Process under memory pressure, pausing admission"` 并进入背压——JobManager 拒接新作业提交并返回 `HTTP 503`，TaskManager 拒接新任务/槽位申请；当 `VmRSS` 回落到 `85%` 以下后自动恢复准入，输出 `"Memory pressure cleared, resuming admission"`。
    - **`100%` 硬上限（`limit`）**：触发 `ERROR` 日志 `"Process RSS hard limit reached"` 并执行受控退出，退出码固定为 **`137`**。
  - 若进程退出码为 `137` 但应用日志中**没有** `"Process RSS hard limit reached"`，则通常是由外层 `cgroup` / `systemd` `MemoryMax` 或容器内存上限触发了内核 OOM Killer（`SIGKILL`）。
- **排查与解决方法**：
  1. **遭遇 `HTTP 503` 或槽位内存背压时**：先停止客户端高频重试，读取对应进程 `/proc/<PID>/status` 的 `VmRSS` 与 `VmHWM`；待峰值回落自动恢复，或按 `实测 VmHWM 峰值 ÷ 0.85` 以上留足余量调高 `jobmanager.memory.process.size` / `taskmanager.memory.process.size` 后重启进程；
  2. **定界退出码 `137`**：检索主机日志末尾是否有 `"Process RSS hard limit reached"`，同时检查 `cgroup` 的 `memory.events`（`oom_kill` 计数）与 `dmesg -T | grep -i oom`。若为外层控制组 OOM，需将并发进程外 `JvmOperatorWorkerMain` 子进程开销一并纳入预算，收敛 `jvm.worker.memory.max`、减少单机并发槽位或调高外层 `MemoryMax`（详见[内存调优指南](../../deployment/memory/mem_tuning.md)）。

## 7. RocksDB 状态后端写入延迟或写缓冲内存占用调优

- **典型现象**：
  1. 显式修改 RocksDB WAL 参数后，单算子 `busyTimeMsPerSecond` 接近 `1000`、磁盘 `iowait` 升高；
  2. 或在高槽位并发运行大状态 RocksDB 作业时，TaskManager 原生进程的 `VmRSS` 随持续写入上升并触及 `85%` 软水位。
- **真实根因**：

> **Rust-Flink 说明 / 兼容边界**：`state.backend.rocksdb.write.sync-wal` **默认值为 `false`**。默认情况下，状态写入先留在内存中的待刷批次（MemTable 语义），在 Checkpoint / Savepoint 准备阶段（或无在途检查点且待刷批次达到合并阈值时）统一 flush 持久化，**不会**在每次写入上同步执行磁盘落盘；仅当显式配置 `state.backend.rocksdb.write.sync-wal = true` 时，才会在每次写入时同步落盘（可通过启动日志 `"RocksDB WAL configuration"` 的 `write_sync_wal` 字段核验当前生效值）。

- **排查与调优方案**：
  1. **核查 `state.backend.rocksdb.write.sync-wal` 与本地存储介质**：若因单算子磁盘写入慢触发反压，先检查是否显式开启了 `state.backend.rocksdb.write.sync-wal = true`。除非业务严格要求单机突发掉电也不丢失未进入检查点的最新写入，否则应保持默认的 `false`；同时务必将 `state.backend.rocksdb.localdir` 放在低延迟本地 NVMe SSD 上，严禁指向 NFS、EFS 等网络挂载盘；
  2. **规划默认模式下的写缓冲内存预算**：在默认 `sync-wal = false` 下，内存中未刷盘的待刷批次与活跃工作集会计入 TaskManager 的 `VmRSS`。单进程多槽位并发写入时，请结合 `state.backend.rocksdb.writebuffer.size` × `writebuffer.count` 同步调高 `taskmanager.memory.process.size` 或降低单进程槽位数（详见[内存调优指南](../../deployment/memory/mem_tuning.md)）；
  3. **按访问模式选型状态后端**：纯内存低延迟且状态可放入内存的场景可选用 `HashMap` 状态后端；新建高并发异步状态作业可采用 [DataStream API V2](../../dev/datastream-v2/overview.md) 配合 **ForSt** 状态后端（详见[状态后端选型与配置](../state/state_backends.md)）。

## 8. 有界 JAR 或短作业被步进延迟节流（`execution.step-delay-ms`）

- **典型现象**：向常驻集群提交一个仅处理几百条或几千条记录的有界测试 `.jar` 或原生 JSON 作业图，CPU 与磁盘均十分空闲，但作业耗时数秒甚至数十秒才变为 `FINISHED`。
- **真实根因**：

> **Rust-Flink 说明 / 兼容边界**：集群配置键 `execution.step-delay-ms` **默认为 `0`**（默认不附加任何人工步进休眠）。生效优先级依次为：**作业提交参数 `step_delay_ms`**（作业图 JSON 字段 `step_delay_ms`，或提交侧 `-Djob.step-delay-ms`） **>** **集群配置 `execution.step-delay-ms`** **>** **默认 `0`**。当短作业在空载集群上耗时异常偏长时，通常是因为复用了教学演练用的 JSON 作业图（如带有 `"step_delay_ms": 10` 或 `100`），或在集群启动配置中显式设置了非零的 `execution.step-delay-ms`。

- **解决方法**：在生产批处理、微批作业或吞吐基准压测时，确保集群配置与提交参数均未携带非零步进延迟：
  1. **核查集群配置并按需在 `flink run` 提交侧置零（适用于 `.jar` 或作业图）**：移除 `jm.toml` 中非零的 `execution.step-delay-ms`，或在提交命令中显式追加 `-Djob.step-delay-ms=0`（优先级最高）：

     ```bash
     ./bin/flink -m 127.0.0.1:8081 run \
       -p 4 \
       -Djob.step-delay-ms=0 \
       your-bounded-job.jar
     ```

  2. **核查版本 1 JSON 作业图**：删除拷贝自教程的 `"step_delay_ms"` 字段，或将其显式设为 `0`：

     ```json
     {
       "schema_version": 1,
       "job_name": "high-throughput-batch",
       "step_delay_ms": 0,
       "vertices": [ ... ],
       "edges": [ ... ]
     }
     ```

## 9. CDC 认证失败与外部存储协议兼容问题

### 现象 A：连接 MySQL 8.x CDC 报认证插件不支持或 Binlog 行事件解析失败

- **真实根因**：

> **Rust-Flink 说明 / 兼容边界**：MySQL 协议族 CDC 连接器（`'connector' = 'mysql-cdc'`）当前基于 MariaDB 11.x 与 MySQL 经典认证协议及标准 ROW 模式 Binlog 实现，**暂不支持 Oracle MySQL 8.x 原生默认的 `caching_sha2_password` 认证插件以及第二版行变更事件（v2 Rows Event）**。

- **解决方法**：
  1. 推荐连接已完成完整兼容验证的 **MariaDB 11.x** 实例（开启 `log_bin` 且 `binlog_format = ROW`、`binlog_row_image = FULL`）；
  2. 若连接兼容经典协议的 MySQL 实例，请为 CDC 专用复制账号显式指定经典认证插件（`IDENTIFIED WITH mysql_native_password BY '...'`），授予 `SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT` 权限，并确保服务端输出经典 v1 行事件格式；
  3. 检查 SQL DDL 中是否遗漏了必填的正整数 `'server-id'`，且集群内**每个并发运行的 MySQL CDC 源表必须使用互不冲突的唯一 `'server-id'`**（否则后启动的任务会把前一个连接从主库踢下线）。

### 现象 B：PostgreSQL CDC 启动失败或复制槽（Replication Slot）报错

- **真实根因与核查清单**：
  1. **数据库参数未开启逻辑复制**：在 PostgreSQL（已在 PostgreSQL 17 上结合原生 `pgoutput` 插件完整验证）执行 `SHOW wal_level;`，必须为 `logical`（若为 `replica` 需修改 `postgresql.conf` 并重启数据库）；
  2. **复制槽命名非法或被并发占用**：SQL `WITH` 中的必填项 `'slot.name'` **只能包含小写字母、数字和下划线（`[a-z0-9_]`）**，且同一个复制槽同一时刻只能被一个活跃 CDC 作业消费。若旧作业异常中断未释放或需要并存多个 CDC 作业，请为每个作业分配独立的 `'slot.name'`，并在数据库侧定期清理已下线作业遗留的僵尸复制槽以防 WAL 撑满磁盘；
  3. **缺少单列主键（快照阶段）**：默认 `'scan.startup.mode' = 'initial'` 需要按主键分块读取存量快照，请确认源表定义了主键并在 DDL 中声明 `PRIMARY KEY (...) NOT ENFORCED`（详见 [CDC 变更数据捕获连接器](../../connectors/datastream/cdc.md)）。

### 现象 C：SQL `filesystem` 表读写 S3 / MinIO 时报未知选项错误（Unknown options `s3.endpoint`）

- **真实根因**：SQL 动态表工厂会对 `CREATE TABLE ... WITH (...)` 中的键名做严格白名单校验，`filesystem` 连接器的 `WITH` 子句仅接受 `'connector'`、`'path'`（如 `'s3a://bucket/prefix/'`）、`'format'`、可选 `'projection'` 及所选数据格式的编码参数，不接受直接在 SQL `WITH` 中写入 `'s3.endpoint'` 或 `'s3.access-key'`。
- **解决方法**：从 SQL `WITH` 子句中移除未声明的 `s3.*` 键；在原生应用的 `TableEnvironment` 文件系统注册表中统一注册 S3 端点、凭据与路径式寻址配置（`path_style_access: true` 适配 MinIO），一次注册即可全局激活 `s3://` 与 `s3a://` 协议（详见 [文件系统连接器](../../connectors/datastream/filesystem.md)）。

## 相关文档

- [内存配置总览](../../deployment/memory/setup_mem.md)
- [内存调优指南](../../deployment/memory/mem_tuning.md)
- [监控与指标指南](../monitoring/metrics.md)
- [Checkpoint 生产配置与运维](../state/checkpoints.md)
- [Savepoint 运维指南](../state/savepoints.md)
- [状态后端选型与配置](../state/state_backends.md)
- [Java Flink 2.0.0 JAR 兼容与进程外 JVM Worker 指南](../../dev/java-jar/overview.md)
- [CDC 变更数据捕获连接器](../../connectors/datastream/cdc.md)
