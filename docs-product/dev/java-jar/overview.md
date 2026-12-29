# Java Flink 2.0.0 JAR 兼容与进程外 JVM Worker 指南

为了保护企业既有的流批资产并实现平滑迁移，Rust-Flink 提供了面向存量 **Java Apache Flink 2.0.0 用户 `.jar` 作业**的**零侵入兼容运行能力**。你无需修改任何 Java 业务源码，也无需针对特定接口重新编译打包，即可通过 `flink` 命令行客户端或官方 Apache Flink 2.0.0 Web UI 直接上传、预览执行计划并提交运行已有的 DataStream API 与 Table API & SQL `.jar` 作业。

> **Rust-Flink 说明 / 兼容边界**：Rust-Flink 核心集群（`flink-jobmanager`、`flink-taskmanager`）、原生 Rust 作业、原生 SQL 以及官方 Web UI 均由纯 Rust 构建，不链接 `libjvm.so`，也没有任何进程内 JNI 耦合，日常运行**完全不需要安装 JDK**。**唯有在预览或运行存量 Java Flink 2.0.0 `.jar` 作业时**，提交端与集群节点才需要配置 **JDK 17+** 运行环境。

---

## 核心架构：算子级双路径分流与进程外隔离

当提交或预览一份 Java `.jar` 时，Rust-Flink 不会拉起笨重的完整 Java Flink 集群，而是由受控的图提取子进程（`JarGraphExtractorMain`，默认 `30` 秒超时保护）拦截用户程序的执行图（`StreamGraph` / `JobGraph`），将算子链展开为独立的算子顶点，并穿透外层包装工厂逐一判定每个算子的真实字节码归属，在同一作业内自动协同两条执行路径：

```text
Java Flink 2.0.0 用户 .jar
        │
        ▼  受控图提取子进程（30s 硬超时，隔离用户 stdout）
  展开算子级 JobGraph 顶点并识别字节码归属
        ├──► 路径 A：内置标准算子 / 纯内置 SQL（rust_native 原生下推）
        │      └─ 0 个 JVM Worker 进程，直接在纯 Rust 引擎内微秒级执行
        │
        └──► 路径 B：自定义 Java 算子 / Java UDF（jvm_worker 进程外隔离）
               └─ 按并行 Subtask 懒加载独立 JVM 子进程
                  通过独占 Unix Domain Socket（0600，建连即 unlink）与 Rust 引擎高速通信
                  键控状态唯一权威托管在 Rust 状态后端，故障严格隔离在子进程内
```

| 对比维度 | 原生下推路径（`rust_native`） | 进程外 JVM Worker 路径（`jvm_worker`） |
| --- | --- | --- |
| **命中算子范围** | Flink 官方内置数据源与输出端（如 `fromData`、`fromElements`、`NumberSequenceSource`、内置文件源/汇、`PrintSink`）、无自定义聚合函数的标准窗口、纯内置 SQL 代码生成算子 | 由用户类加载器加载或非 `org.apache.flink.*` 命名空间的自定义 Java 代码（如 `MapFunction`、`RichMapFunction`、`KeyedProcessFunction`、`KeyedBroadcastProcessFunction`、`CheckpointedFunction`、窗口自定义聚合函数及 SQL `ScalarFunction`） |
| **额外 JVM 进程开销** | **0 个 JVM Worker 进程启动**，零额外 JVM 内存占用 | 仅对该自定义算子顶点的每个并行 Subtask 按需启动独立 `JvmOperatorWorkerMain` 子进程；同一作业上下游的内置 Source/Sink 仍保持原生零 JVM 开销 |
| **跨进程通信（IPC）** | 纯 Rust 进程内流水线，无跨进程开销 | 独占 Unix Domain Socket，采用大端序长度前缀二进制帧协议（单帧上限 `64 MiB`，默认每批 `256` 条记录流式交换） |
| **状态与快照归属** | Rust 状态后端直接读写 | **状态唯一权威归属 Rust 引擎**：JVM 侧不做有状态双缓存，通过二进制状态帧同步回调 Rust 状态后端，在 `CHECKPOINT_BARRIER` 处原子合入快照 `_metadata` |
| **崩溃与异常隔离** | 原生 Rust 内存安全保证 | Java `OutOfMemoryError`、未捕获异常、死循环超时或进程被外部杀死均严格封闭在独立子进程内，**绝不拖垮宿主 Rust `flink-taskmanager` 或 `flink-jobmanager`** |

关于集群整体角色分工，另请参阅 [Rust-Flink 系统架构](../../concepts/flink-architecture.md)。

---

## 一、JDK 17+ 环境要求与依赖准备

在启动 `flink-jobmanager`、`flink-taskmanager` 以及运行 `flink` 命令行客户端前，请确保目标节点具备 **JDK 17 或更高版本**，并能访问 JVM 桥接包与 Apache Flink 2.0.0 标准运行时依赖目录。

### 1. 自动探测优先级与环境变量

运行时与客户端按以下固定顺序查找 Java 运行环境：

| 依赖项 | 环境变量 | 未设置环境变量时的默认回退路径 | 用途说明 |
| --- | --- | --- | --- |
| **Java 17+ 可执行文件** | `FLINK_JAVA_HOME` → `JAVA_HOME` | 依次尝试 `<源码根目录>/tools/jdk/bin/java`（Linux `x86_64` Eclipse Temurin JDK 17），最后回退系统 `PATH` 中的 `java` | 启动图提取器与进程外 JVM Worker 子进程 |
| **JVM 桥接包** | `FLINK_JVM_BRIDGE_JAR` | `<源码根目录>/tools/flink-jvm-bridge/flink-jvm-bridge.jar` | 提供图提取器与算子 Worker 通信桥接入口 |
| **Flink 2.0.0 运行时类库** | `FLINK_DIST_LIB_DIR` | `<源码根目录>/tools/flink-2.0.0/lib` | 自动将目录下全部标准运行时 `.jar` 加入类路径 |
| **Web UI 上传暂存目录** | `FLINK_WEB_JAR_DIR` | 操作系统默认临时目录 | 存放通过 Web UI 上传的 `.jar` 归档文件 |

此外，若需通过官方 Web UI 上传 `.jar` 文件，**JobManager 所在机器必须安装 `unzip` 命令**（服务端用于执行归档完整性预检）。

### 2. 环境配置与一键自检命令

在启动集群与提交作业的终端中执行以下命令（若脱离源码目录独立部署，请将路径替换为实际安装位置；已经启动的守护进程在修改环境变量后需重启生效）：

```bash
export JAVA_HOME="/workspace/rust-flink/tools/jdk"
export FLINK_JAVA_HOME="$JAVA_HOME"
export FLINK_JVM_BRIDGE_JAR="/workspace/rust-flink/tools/flink-jvm-bridge/flink-jvm-bridge.jar"
export FLINK_DIST_LIB_DIR="/workspace/rust-flink/tools/flink-2.0.0/lib"

# 一键核验 JDK 17+、桥接包与运行时依赖目录均就绪
test -x "$FLINK_JAVA_HOME/bin/java" &&
  test -r "$FLINK_JVM_BRIDGE_JAR" &&
  test -d "$FLINK_DIST_LIB_DIR" &&
  echo "Java JAR 运行环境自检通过"
```

---

## 二、提交存量 Java JAR 作业的两种方式

先按 [快速入门与本地安装](../../try-flink/local_installation.md) 或 [独立集群部署](../../deployment/resource-providers/standalone.md) 启动本地或远端集群（下文假设 JobManager REST 地址为 `127.0.0.1:8081`）。

### 方式一：通过 `flink` CLI 命令行提交

`flink run` 会根据 `.jar` 扩展名或 ZIP 文件头魔数（`PK\x03\x04`）自动识别 Java 作业包，在本地安全提取作业图后提交至目标会话或应用集群：

```bash
# 1. 直接运行官方 Apache Flink 2.0.0 WordCount 示例 JAR（自动读取 MANIFEST.MF 入口类，Attached 模式等待完成）
./target/release/flink -m 127.0.0.1:8081 run -p 2 \
  tools/flink-2.0.0/examples/streaming/WordCount.jar

# 2. 显式指定入口类 (-c)、并行度 (-p)、后台分离提交 (-d)，并在 -- 之后向 Java main(String[] args) 透传业务参数
./target/release/flink -m 127.0.0.1:8081 run \
  -c org.apache.flink.streaming.examples.wordcount.WordCount \
  -p 2 \
  -d \
  tools/flink-2.0.0/examples/streaming/WordCount.jar \
  -- --input /workspace/rust-flink/tools/wordcount_golden_input.txt

# 3. 查询作业运行状态
./target/release/flink -m 127.0.0.1:8081 list
```

#### JAR 提交核心选项速查

| CLI 选项 | 说明 |
| --- | --- |
| `-c <class>`、`--class <class>` | 显式指定入口主类名，覆盖 JAR 内 `META-INF/MANIFEST.MF` 中的 `program-class` 或 `Main-Class` |
| `-p <n>`、`--parallelism <n>` | 设置作业默认并行度（范围 `1..=32768`）；Java 代码中对单个算子显式调用 `.setParallelism(...)` 设置的并行度保持不变 |
| `-d`、`--detached` | 后台分离模式：集群接受作业后立即返回 Job ID，不阻塞轮询作业结束 |
| `-s <path>`、`--fromSavepoint <path>`（或 `--from-savepoint <path>`） | 从服务端可访问的指定 Savepoint 目录冷恢复全部 Java 算子状态与数据源游标 |
| `-n`、`--allowNonRestoredState`（或 `--allow-non-restored-state`） | 与 `-s` 配合使用，允许跳过保存点中已从新版本拓扑删除的旧算子状态 |
| `-D <key=value>`、`--config <key=value>` | 设置作业级动态参数（如 `-D job.step-delay-ms=0`、`-D client.poll-interval-ms=500`） |
| `-- <program_args...>` | 分隔符 `--` 之后（或 JAR 路径后首个非选项参数起）的所有参数均按**原始字面量**无损传递给 Java `public static void main(String[] args)`，不经任何 Shell 二次展开 |

### 方式二：通过官方 Apache Flink 2.0.0 Web UI 可视化上传与提交

1. 在浏览器打开 `http://127.0.0.1:8081/#/submit` 进入官方 **Submit New Job** 页面。
2. 点击 **+ Add New** 选择本地 `.jar` 文件上传：
   - 服务端 `POST /jars/upload` 自动校验 ZIP 魔数、执行 `unzip -tqq` 校验归档内所有成员的 CRC 完整性，并安全流式提取 `MANIFEST.MF` 中的默认入口类。
3. 在已上传列表中点击目标 JAR 展开参数表单，按需填写 **Entry Class**、**Parallelism**、**Program Arguments** 与 **Savepoint Path**。
4. 点击 **Show Plan**：前端调用 `/jars/:jarid/plan`，在页面下方实时渲染拆链后的算子级 DAG 执行计划图。
5. 点击 **Submit**：前端调用 `POST /jars/:jarid/run` 提交作业，并自动跳转至运行中作业的 DAG 拓扑、Subtasks 与 Checkpoints 详情页。

![在官方 Web UI 的 Submit New Job 页面上传并识别 Java JAR 入口类](../../assets/screenshots/dev_java_jar_submit_webui.png)

![点击 Show Plan 预览拆链后的算子级 DAG 执行计划](../../assets/screenshots/dev_java_jar_plan_webui.png)

![提交 Java JAR 作业后在 Web UI 查看算子级 DAG 拓扑与子任务执行详情](../../assets/screenshots/dev_java_jar_running_dag_webui.png)

> **Rust-Flink 说明 / 兼容边界**：Web UI 的 JAR 仓库对单实例实施配额保护，最多同时保留 **64 个上传文件**、总大小上限为 **32 MiB**。若上传损坏截断的 JAR（或主机缺少 `unzip`），服务端会安全拦截并返回 `HTTP 400 Bad Request`；若超出仓库文件数或容量配额则返回 `HTTP 413`，可在页面删除不再使用的历史上传包释放空间。对于体积超过 `32 MiB` 的大型 Fat JAR，请直接使用 `flink run` 命令行方式提交。

---

## 三、支持的关键生产特性

存量 Java Apache Flink 2.0.0 生产作业常用的核心有状态流处理与混合编程能力均已通过进程外 JVM Worker 与 Rust 运行时桥接支持：

### 1. 事件时间与处理时间定时器（Timer）

支持 `KeyedProcessFunction` 与 `ProcessFunction` 中的 `TimerService`：
- 支持注册和删除事件时间定时器（`registerEventTimeTimer` / `deleteEventTimeTimer`）与处理时间定时器（`registerProcessingTimeTimer` / `deleteProcessingTimeTimer`）；
- 运行时实时同步数据源消费进度与时钟推进，到期精准回调 Java 侧的 `onTimer(long timestamp, OnTimerContext ctx, Collector<O> out)`，并在检查点/保存点中持久化未触发定时器队列。

### 2. 侧输出流（SideOutput）

支持使用 `OutputTag<X>` 在 `ProcessFunction`、`KeyedProcessFunction` 或广播处理函数中调用 `ctx.output(outputTag, record)` 实现单流多路分流（例如将脏数据、风控告警与正常主流分拆到不同下游 Sink）。图提取器在物理边上完整保留 `output_tag` 标识，仅将匹配标签的记录精确路由至对应下游分支。

### 3. 广播状态（BroadcastState）

支持经典的“高频事件主流 + 低频动态规则广播流”模式（`DataStream::broadcast` + `connect` + `KeyedBroadcastProcessFunction` / `BroadcastProcessFunction`）：
- 物理边自动识别 `is_broadcast = true` 将规则变更广播至全部并行 Worker 实例；
- 主流记录在 `processElement` 中通过 `ReadOnlyBroadcastState` 读取最新规则，广播流记录在 `processBroadcastElement` 中更新 `BroadcastState`，并随检查点统一持久化。

### 4. 自定义 POJO 与复杂类型序列化

支持 Java 标准 POJO 类（含嵌套字段）、`Tuple1`~`Tuple25`、Java 基础包装类型以及 Flink 原生 `TypeSerializer` 二进制编解码。当上游为内置集合源（如 `env.fromData(...)`）而下游为消费自定义 POJO 的 `jvm_worker` 算子时，管道会自动完成端口编码适配，无需修改业务实体类。

### 5. Flink SQL 与自定义 Java UDF 混合执行

支持在存量 Java Table API & SQL 程序中注册并调用自定义 Java 用户函数（如继承 `org.apache.flink.table.functions.ScalarFunction` 的标量函数）：
- 图提取器自动穿透 Table Planner 生成的 `CodeGenOperatorFactory` 引用树，精准定位嵌入了用户自定义 Java UDF 的计算节点并为其分配 `jvm_worker`；
- 同一作业中不包含用户自定义字节码的内置扫描与输出算子依然保持 `rust_native` 原生执行。

### 6. 状态一致性与 Savepoint 冷恢复

在 `jvm_worker` 执行过程中，Java 算子声明的键控 `ValueState`（包含传统 State V1 描述符与 Flink 2.0 State V2 API）以及 `CheckpointedFunction` 算子状态均与数据源位点保持严格的屏障对齐。你可以使用与原生作业完全相同的 `flink` CLI 命令执行在线快照、计划停机与跨重启冷恢复：

```bash
# 1. 查询运行中 Java JAR 作业的 32 位十六进制 Job ID
./target/release/flink -m 127.0.0.1:8081 list

# 2. 在线触发 Savepoint（作业继续保持 RUNNING）
./target/release/flink -m 127.0.0.1:8081 savepoint <job_id> /var/lib/rust-flink/savepoints

# 3. 带 Savepoint 优雅停机（生成完整状态快照后停止作业）
./target/release/flink -m 127.0.0.1:8081 savepoint <job_id> /var/lib/rust-flink/savepoints --cancel

# 4. 从 Savepoint 目录冷恢复 Java JAR 作业（若新版本删除了部分可忽略旧算子，可追加 -n）
./target/release/flink -m 127.0.0.1:8081 run \
  -s /var/lib/rust-flink/savepoints/savepoint-1-xxxxxxxx \
  /path/to/your-stateful-flink2-job.jar
```

> **提示**：请确保 Savepoint 目标目录与 JobManager `jm.toml` 中的 `checkpoint.dir` 分开存放（两者严禁相同或互为父子目录），并建议在 Java 代码中通过 `.uid("custom-op-id")` 为有状态算子固定唯一标识，保障代码演进后的平滑冷恢复。更多快照运维规范参见 [检查点管理](../../ops/state/checkpoints.md)。

---

## 四、进程外 JVM Worker 隔离、重启策略、内存控制与步进调优

### 1. 安全 IPC 通道与零残留进程生命周期

- **防劫持 Unix Domain Socket**：每个并行 Worker 启动时在临时目录创建权限为 `0600` 的随机套接字 `flink-jvm-<nonce>.sock`，完成双向握手建连后**立即从文件系统 `unlink` 解绑路径**——既杜绝其他本地进程中途接入，又保证即便进程遭遇断电或强制杀死也不会在磁盘遗留任何 `.sock` 垃圾文件。
- **超时护栏与无僵尸回收**：默认建连超时 `15` 秒、单次批处理/屏障请求超时 `30` 秒、优雅关闭（`SHUTDOWN` -> `SHUTDOWN_ACK`）超时 `5` 秒；一旦响应超时或退出异常，宿主自动发送 `SIGKILL` 并执行 `wait()` 彻底收割子进程，确保 `0` 孤儿进程与 `0` 僵尸进程。

### 2. JVM Worker 自动重启策略（`jvm.worker.max-restarts`）

当某个 `jvm_worker` 子进程因瞬时故障或外部信号意外断连时，作业监管器（Supervisor）支持在预设预算内自动重建 Worker 流水线并从最近一次已完成的 Checkpoint 回滚重放。

可通过以下三种方式配置整个作业的 JVM Worker 最大重启预算（优先级从高到低：算子元数据覆盖 > JobManager 配置项 > 环境变量）：

1. **在 JobManager `jm.toml` 中配置**（或在启动 `flink-jobmanager` 时附加 `-D jvm.worker.max-restarts=3`）：
   ```toml
   [jvm.worker]
   max-restarts = 3
   ```
2. **通过环境变量配置**：在启动 JobManager 前导出 `export FLINK_JVM_WORKER_MAX_RESTARTS=3`。

- **默认行为**：未配置时默认为 `0`（子进程意外断连后立即将作业置为 `FAILED` 并释放全部 Task Slots）。
- **回滚与预算扣减语义**：当 `jvm.worker.max-restarts > 0` 时，每发生一次 Worker 进程断连，监管器扣减 `1` 次重启额度，自动丢弃当前未提交批次的全部脏输出与中间状态，拉起全新的 `JvmOperatorWorkerMain` 进程组，恢复到最近一次成功完成的 Checkpoint（或初始恢复的 Savepoint）位点继续执行；若重启次数耗尽仍失败，作业安全终止为 `FAILED`。

### 3. 内存预算与堆上限控制（`jvm.worker.memory.max`）

在 Standalone 模式及各资源提供者下，Rust-Flink 通过以下配置键协同管理原生宿主进程内存预算、Flink 2.0.0 内存拆分与进程外 JVM Worker（`JvmOperatorWorkerMain`）的 `-Xms` / `-Xmx` 堆大小。

所有内存键均支持在 TOML 配置文件（位置参数或 `--config <TOML文件>`）以及启动命令行 `-Dkey=value`、`-D key=value`、`--config key=value` 中配置；支持单位 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位之间允许空格，Standalone 中纯数字按字节解析，全部按 `1024` 进制换算）。当进程内存配置为非法值、`0`、负数或小于 `64 MiB`（或 `jvm.worker.memory.max` 超出允许范围）时，进程在启动阶段立即报错退出。

| 配置键 | 各入口默认值与最小阈值 | 约束规则、拆分上报与生效机制 |
| --- | --- | --- |
| `jobmanager.memory.process.size` | Standalone 默认 `1024m`（1024 MiB），YARN 默认 `1024m`，Native Kubernetes 部署命令默认 `1600m`；最小 `64 MiB` | JobManager 单实例进程内存预算或管理容器配额。`GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 返回生效字节值（默认 `"1073741824"`） |
| `taskmanager.memory.process.size` | Standalone 默认 `1024m`（1024 MiB），YARN 部署默认 `1728m`，Native Kubernetes 部署命令默认 `1728m`（对应 JobManager `1600m`）；最小 `64 MiB` | TaskManager 单实例进程预算或工作容器配额。按 Flink 2.0.0 模型拆分为 `jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap`、`taskHeap` 并随 TaskManager 注册上报，通过 `GET /taskmanagers` 与 `GET /taskmanagers/:id` 的 `hardware` / `memoryConfiguration` 展示真实配置与字节拆分 |
| `jvm.worker.memory.max` | 可选。未配置时按 TaskManager `taskHeap` 预算安全推导（约束在 `32 MiB..=512 MiB` 且不超过进程预算的 `50%`，例如 Standalone 默认 `1024m` 下为 `-Xms64m -Xmx245m`；脱离集群的独立基础默认为 `-Xms64m -Xmx192m`） | 显式取值范围为 **`32 MiB` 到 `75% * taskmanager.memory.process.size`**（按字节校验后向下取整到整 MiB）。拉起 `JvmOperatorWorkerMain` 时透传 `-Xms` / `-Xmx`，初始堆 `-Xms = min(64 MiB, 最大堆)`，始终保证 `-Xms <= -Xmx` |

配置示例（`jm.toml` / `tm.toml`）：

```toml
[jobmanager.memory.process]
size = "1024m"

[taskmanager.memory.process]
size = "2048m"

[jvm.worker]
max-restarts = 2

[jvm.worker.memory]
max = "512m"
```

此外，Linux 上的 Standalone 原生进程**不使用 `RLIMIT_AS`**，而是每 **`500 ms`** 采样一次 `/proc/self/status` 的 **`VmRSS`**：当宿主进程自身 `VmRSS` 达到预算的 **`85%` 软水位**时，输出告警日志并进入内存背压（JobManager 拒接新作业提交并返回 **`HTTP 503`**，TaskManager 拒接新任务与槽位申请，待 `VmRSS` 回落至 `85%` 以下后自动恢复）；达到 **`100%` 硬上限**时记录诊断日志并受控退出，退出码为 **`137`**。更多内存拆分与水位调优细节请参阅 [内存配置总览](../../deployment/memory/setup_mem.md)、[内存调优指南](../../deployment/memory/mem_tuning.md) 与 [配置参考](../../deployment/config.md)。

> **Rust-Flink 说明 / 兼容边界**：`JvmOperatorWorkerMain` 运行在独立的操作系统子进程中，其 JVM 堆（`-Xmx`）、Metaspace 与线程栈**不计入宿主原生进程自身的 `/proc/self/status` `VmRSS`**，TaskManager 注册上报的 `memoryConfiguration` 拆分也用于容量规划与监控展示而非子进程内核配额。在生产主机或容器中运行高并行度 Java JAR 作业时，请按 **`原生进程峰值 + 并发自定义 Java 子任务数 × (jvm.worker.memory.max + JVM 非堆开销)`** 预留总内存，并配合操作系统 `cgroup` / `systemd` `MemoryMax`（或容器内存 `limits`）设置整组进程硬上限保护。

### 4. 调度步进延迟与吞吐压测配置（`execution.step-delay-ms`）

集群配置键 `execution.step-delay-ms` **默认值为 `0`**（不附加人工步进休眠延迟），提交有界或无界 Java `.jar` 作业默认均以全速运行。步进延迟的生效优先级从高到低依次为：

1. **作业提交参数 `step_delay_ms`**（作业图 JSON 顶层字段 `step_delay_ms`，或 `flink run` 提交侧传入 `-Djob.step-delay-ms=<毫秒>`）
2. **集群配置 `execution.step-delay-ms`**（`jm.toml` 或进程启动命令行 `-Dexecution.step-delay-ms=<毫秒>`）
3. **默认值 `0`**

> **Rust-Flink 说明 / 兼容边界**：若希望在本地开发演练时故意放慢极短的有界 `.jar` 作业，以便在官方 Web UI 中观察 `RUNNING` 拓扑状态或演练在线 Savepoint，可在提交时显式传入 `-Djob.step-delay-ms=10`；而在开展生产批处理或极限吞吐压测前，请确认集群未配置非零的 `execution.step-delay-ms`（或直接在提交命令中显式覆盖为 `0`）：
>
> ```bash
> ./target/release/flink -m 127.0.0.1:8081 run \
>   -Djob.step-delay-ms=0 \
>   -p 4 \
>   /path/to/your-bounded-job.jar
> ```

---

## 五、兼容边界与迁移核对清单

将存量 Java Apache Flink 2.0.0 作业迁移至 Rust-Flink 前，请逐项核对以下边界：

> **Rust-Flink 说明 / 兼容边界**：
> 1. **受控入口提取要求**：`flink run` 与 Web UI 的 `Show Plan` / `Submit` 均会在本地受控 JVM 中运行用户 JAR 的 `main()` 方法以捕获执行图（硬超时 `30` 秒）。请**仅运行来源可信的 JAR**，并确保 `main()` 在调用 `env.execute()` 之前不要编写永久阻塞或强依赖不可达外部网络的初始化代码。
> 2. **公开 API 与内部私有类边界**：兼容层面向标准 Apache Flink 2.0.0 公开应用接口（DataStream API、ProcessFunction、Timer、SideOutput、BroadcastState、POJO、CheckpointedFunction、State V1/V2、Table/SQL + `ScalarFunction`）。若存量 JAR 通过 Java 反射强行读写原版 Java Flink 运行时的私有内部类、自定义底层 Netty Shuffle 插件或绑定进程内特定 JNI `.so` 库，则可能无法直接兼容。
> 3. **部署拓扑与大规模环境验证边界**：带状态恢复与 `jvm_worker` 协调执行的会话提交通道当前面向 Standalone 会话集群 JobManager 设计；已完成单机多进程高可用、进程故障注入与 Savepoint 零丢零重恢复验证，**跨物理机真实网络分区（脑裂）、数十节点级超大规模集群及实机 Kerberos KDC 认证环境尚未完成大规模生产验证**，上线前请结合目标基础设施开展专项压测。

---

## 下一步

- **[快速入门与本地安装](../../try-flink/local_installation.md)**：在一台机器上完整体验集群启动、Web UI 访问与示例 `WordCount.jar` 提交。
- **[DataStream API 开发指南](../datastream/overview.md)**：了解如何用零 JVM 开销的原生 Rust 编写高性能新建流批作业。
- **[内存配置指南](../../deployment/memory/setup_mem.md)** 与 **[配置参考](../../deployment/config.md)**：规划宿主进程与 JVM Worker 内存配额。
- **[故障排查指南](../../ops/debugging/troubleshooting.md)**：定位 JAR 上传 `400`/`413`、类路径缺失或槽位不足等常见问题。
