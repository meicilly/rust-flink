# Rust-Flink M16 Java Flink JAR 兼容与进程外 JVM Worker 验收报告

**报告日期**：2026-12-28  
**里程碑编号**：M16（Java Flink 2.0.0 JAR Compatibility & Out-of-Process JVM Operator Worker）  
**验收状态**：**M16 正式全绿签收** — Track 1（JAR 解析转译与 CLI/Web 入口）、Track 2（进程外 JVM Worker UDS 引擎与状态/Checkpoint 协同）、Track 3（双真实 Java Flink 2.0.0 JAR + 1 JM + 2 TM + 官方 Angular Web UI 7 截图端到端验收）及 **51-Crate 全仓最终回归总门禁（51 crates / 965 `.rs` / 244,248 LOC / 205 套测试 1,832/1,832 通过 / 0 failed / 0 ignored / `R-NAME-03` 0 违规 / 0 drift）** 均已 100% 通过。

---

## 一、执行摘要

M16 围绕“纯 Rust 原生流批运行时如何零侵入兼容存量 Java Apache Flink 2.0.0 用户 JAR”这一核心工程命题，正式落地**方案 1（进程外独立 JVM Worker + `StreamGraph` / `JobGraph` 统一转译）**。在不向 Rust 二进制引入任何 JNI / `libjvm.so` 进程内耦合、**零新增 Rust Crate**（严格守住全仓 **51-crate** 拓扑基线与 `flink-architecture-tests` 的 **`R-NAME-03`** 纯 Rust 源码门禁）的前提下，打通了从 Java JAR 离线捕获转译、标准算子 `rust_native` 零开销原生下推、自定义 Java UDF 按需拉起进程外独立 JVM Worker（经 Unix Domain Socket 长度前缀二进制帧协议通信），到 `ValueState` 双向回调 Rust 状态层、`CheckpointBarrier` 对齐快照落盘、进程级崩溃隔离，以及 CLI `flink run <xxx.jar>` 与官方 Web UI `/jars`（上传、`Show Plan`、`Submit` 与损坏 JAR 拦截）双入口闭环。

在 `1 JobManager + 2 TaskManagers`（合计 `8` 个 Task Slots，REST 端口 `18086`）实机多进程 Standalone 集群上，集群冷启动耗时仅 **`123 ms`**，纯 Rust 控制面与数据面三进程（1 JM + 2 TM）常驻物理内存（`VmRSS`）合计仅 **`20,352 kB`（约 `19.9 MB`）**。实测结果表明：
- **标准算子 JAR（`m16_native_pushdown.jar`）** 100% 识别为 `m16.execution_mode = "rust_native"`，在 CLI 与 Web UI 双入口下均高速 `FINISHED`（Web UI 实测耗时 `104 ms`），运行全程 **0 个 `JvmOperatorWorkerMain` 进程启动、零额外 JVM 内存开销**；
- **自定义有状态 UDF JAR（`m16_stateful_jvm_worker.jar`）** 精准识别算子级混合模式（Source/Sink 为 `rust_native`，自定义 `RichMapFunction` + `CheckpointedFunction` 顶点为 `jvm_worker`），按需拉起 2 个独立 UDS JVM Worker 子进程（`VmRSS` `90,392~102,616 kB`），处理 **400/400** 条 keyed 记录后每 Key `ValueState` 终值 `{1: 100, 2: 200, 3: 300, 4: 400}` 与总累加和 **`sum=50500`** 100% 精确吻合，运行期连续完成 **2 次真实 Checkpoint / Savepoint 落盘**（`completed: 2, failed: 0`），作业结束后 **0 Worker 残留、0 UDS Socket 残留**；
- **官方 Web UI Headless Chrome CDP 巡检** 覆盖 6 个核心交互页面共 **55 个 HTTP 请求**，实现 **0 个 HTTP 4xx/5xx、0 个网络加载失败、0 个 JS Console Error、0 个 Runtime Exception**；损坏 `.jar` 负例上传精准返回 **HTTP `400`**，集群持续保持 **HTTP `200`** 健康可用。

### 1.1 核心实测指标总表

| 验收维度 | 实测指标 / 核验结果 | 原始证据与源码依据 |
| :--- | :--- | :--- |
| **总体技术路线与架构门禁** | **方案 1：进程外独立 JVM Worker + `StreamGraph` / `JobGraph` 转译**；Java 桥接层独立收口于 `tools/flink-jvm-bridge/`，Rust 工作区保持 **51 Crates（零新增 crate）**，严格满足 **`R-NAME-03`**（禁止任何 crate `src/` 下出现 `.java` / `.scala` / `.kt` 文件） | `Cargo.toml`、`tools/flink-jvm-bridge/`、`crates/flink-architecture-tests/src/rules/naming_rules.rs` |
| **多进程集群冷启动耗时** | **`123 ms`**（`1 JM + 2 TM` 独立进程启动至 `GET /overview` 返回 `200 OK` 且 `taskmanagers: 2, slots-total: 8, slots-available: 8`） | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 1.1 节 |
| **`rust_native` 原生下推验证** | `m16_native_pushdown.jar` 全顶点分类为 `rust_native`；CLI（`jid: daf109c4d73446f9bf367182703814c4`）与 Web UI（`jid: 0baa8f7a0f39456781d52ff198488eae`，耗时 `104 ms`）运行全程 **0 个 JVM Worker 启动 / 零额外 JVM 内存开销** | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 3.1 节、[./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log) |
| **`jvm_worker` 有状态执行与 Checkpoint** | `m16_stateful_jvm_worker.jar` 在 2 TM 上拉起双 UDS Worker（PID `4074279` / `4074307`），**400/400** 条记录状态累加 100% 精确输出 **`{1:100, 2:200, 3:300, 4:400}` / `sum=50500`**；CLI 与 Web UI 各完成 **2 次真实 Checkpoint/Savepoint 落盘**（`completed: 2, failed: 0`）；作业结束 **0 Worker 残留** | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 3.2 节、[./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log) |
| **三类进程实测物理内存（`VmRSS`）** | **JM**：`7,908 kB`（`7.7 MB`）；**TM 1 / TM 2**：`6,260 kB`（`6.1 MB`）/ `6,184 kB`（`6.0 MB`）；**JVM Worker 0 / 1**（仅 `jvm_worker` 算子执行期按需存在）：`102,616 kB`（`100.2 MB`）/ `90,392 kB`（`88.3 MB`） | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 3.3 节（采自 `/proc/<pid>/status`） |
| **官方 Web UI CDP 自动化巡检** | 覆盖 `/#/submit`、`Show Plan`、双作业详情 DAG、`Checkpoints` 与 `/#/overview` 共 **6 个交互页、55 个 HTTP 请求**：**0 个 4xx/5xx**、**0 个加载失败**、**0 个 JS Console Error / Runtime Exception**，7 张 `1440×900` 截图全部 `Message: 0` | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 4 节、[./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log) |
| **损坏 JAR 负例防御与集群韧性** | 伪造 `51 B` `corrupted_bad.jar`：`POST /jars/upload` 拦截返回 **HTTP `400`**；CLI `flink run` 返回退出码 **`1`**（`ZipException: zip END header not found`）；集群 `GET /overview` 保持 **HTTP `200`**（`slots-available=8/8`） | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 第 3.4 节、[./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log) |
| **51-Crate 全仓最终回归总门禁** | **100% 全绿通过**：**51 crates / 965 `.rs` / 244,248 LOC**（较 M15 净增 5,626 LOC，零新增 crate，`R-NAME-03` 0 违规）；`fmt` 0 差异、`clippy -D warnings` 0 警告、`build --bins` 通过、**205 套测试 1,832/1,832 全部通过**（0 failed / 0 ignored，较 M15 净增 35 条）、`flink-docs --verify-repo` **0 drift**；0 残留进程，根分区剩余 `79G`（39%） | 架构侧独立全仓复验签收（详见第六章） |

### 1.2 环境清理与零残留确认

Track 3 实机端到端验收与 7 张全尺寸过程截图采集完成后，已立即执行标准清理流程并逐项核验：
1. 已停止全部 `flink-jobmanager`、`flink-taskmanager`、`JvmOperatorWorkerMain` 及 Headless `google-chrome` 进程，宿主机确认 **0 残留进程**；
2. 验收测试占用的 REST 端口 `18086`、集群内部 RPC 端口 `16323..16325` 及 Chrome CDP 调试端口 `19223` 已全部释放（**零端口监听残留**）；
3. 临时运行数据、用户测试 JAR 构建目录与 Savepoint 目录 `/tmp/m16-data/` 已彻底清空，`/tmp/flink-jvm-*.sock` 零残留；
4. 按团队磁盘管理规范**完整保留共享编译缓存目录 `/tmp/flink-m16-target`**，供架构侧执行最终 51-crate 全仓回归总门禁直接复用。

---

## 二、Step 1 架构设计：Java Flink JAR 解析、JobGraph 转译与 CLI/Web 双入口

Step 1 将任意标准编译的 Java Apache Flink 2.0.0 用户程序包（DataStream API 或 Table/SQL API）在隔离提取进程中执行客户端图构建，拦截其 `StreamGraph` / `JobGraph` 并投影为携带 `m16.*` 算子元数据的 Rust-Flink `schema_version = 1` 统一 JSON `JobGraph`。核心实现分布于 `tools/flink-jvm-bridge/src/main/java/org/apache/flink/rustbridge/`（`JarGraphExtractorMain`、`PipelineCapture`、`GraphExtractor`、`OperatorMetadata`、`NativeParameters`）以及 Rust 侧 `crates/flink-clients/src/cli/` 与 `crates/flink-runtime-web/src/server/jars.rs`。

```mermaid
flowchart LR
    subgraph Entry["双提交入口 (Rust)"]
        CLI["CLI: flink run job.jar (flink-clients/src/cli/jar.rs)"]
        WEB["Web UI: /jars/upload | plan | run (flink-runtime-web/src/server/jars.rs)"]
    end

    subgraph Bridge["离线图提取器 (tools/flink-jvm-bridge)"]
        MAIN["JarGraphExtractorMain (30s 超时 / stdout 转 stderr 隔离)"]
        CAP["PipelineCapture (target = rust-flink-extract)"]
        EXT["GraphExtractor (StreamGraph 与 JobGraph 拆链展开)"]
        META["OperatorMetadata + NativeParameters (m16.* 元数据与 UDF 序列化)"]
    end

    subgraph Runtime["Rust-Flink 集群控制面与执行面"]
        JG["v1 JSON JobGraph (JobGraphLoader / GraphBackend)"]
        NAT["rust_native 原生算子执行 (0 JVM 进程 / 0 额外内存)"]
        WRK["jvm_worker 进程外执行 (按需拉起 JvmOperatorWorkerMain)"]
    end

    CLI --> MAIN
    WEB --> MAIN
    MAIN --> CAP --> EXT --> META --> JG
    JG -->|"m16.execution_mode = rust_native"| NAT
    JG -->|"m16.execution_mode = jvm_worker"| WRK
```

### 2.1 `StreamGraph` / `JobGraph` 拦截捕获与统一 JSON 作业图转译

1. **受控离线提取子进程与 `stdout` 污染隔离（`JarGraphExtractorMain.java`）**：
   - Rust 客户端与 Web 监控器均通过独立受控子进程启动 `org.apache.flink.rustbridge.JarGraphExtractorMain`（默认堆参数 `-Xms64m -Xmx192m`，类路径拼接 `tools/flink-jvm-bridge/flink-jvm-bridge.jar` 与 `tools/flink-2.0.0/lib/*`，支持通过环境变量 `FLINK_JAVA_HOME`、`JAVA_HOME`、`FLINK_JVM_BRIDGE_JAR`、`FLINK_DIST_LIB_DIR` 覆盖），强制施加 **`30 s` 提取超时上限**（超时立即 `kill` + `wait` 回收子进程）。
   - 为防止用户 `main()` 方法或静态初始化块调用 `System.out.println` 污染输出 JSON 或引发管道缓冲区死锁，`JarGraphExtractorMain.main` 在调用 `extract(options)` 前先执行 `System.setOut(System.err)`，Rust 侧将子进程 `stderr` 重定向至 `0700` 临时目录中的独立日志文件（失败时截取末尾 `64 KiB` 诊断栈），并将纯净 JSON 作业图原子写入 `--out <temp_dir>/graph.json`。
   - **入口类解析优先级**：显式传入的 `--class <entry>` 优先级最高；未指定时读取 `META-INF/MANIFEST.MF` 主属性，优先采用 Flink 规范属性 `program-class`，其次回退至标准 Java 属性 `Main-Class`；若均缺失则立即报错提示指定入口类。
   - **标准 JDK 17 直接上下文注入**：`JarGraphExtractorMain.invoke` 绑定 `PackagedProgram.getUserCodeClassLoader()` 作为线程上下文类加载器，直接调用 `StreamContextEnvironment.setAsContext(capture, config, loader, false, true)` 并触发 `program.invokeInteractiveModeForExecution()`，避免了 `ClientUtils` 反射打开 `java.util` 内部包在标准 JDK 17 强封装策略下的模块访问失败。

2. **零副作用执行拦截器（`PipelineCapture.java`）**：
   - `PipelineCapture` 实现 Flink `PipelineExecutorServiceLoader` 与 `PipelineExecutorFactory` SPI，向 `StreamContextEnvironment` 暴露唯一虚拟执行目标 `DeploymentOptions.TARGET = "rust-flink-extract"`，**绝不连接或委托任何远程集群执行器**。
   - 当用户程序执行 `env.execute()`、`env.executeAsync()`、`TableResult.await()` 或 `executeAndCollect()` 时，`PipelineCapture.execute` 在调用点当场快照 `ExecutionPlan`（防止 `main()` 后续代码修改 UDF 字段或提前释放资源），并返回一个合成的本地已完成 `CapturedJobClient`（针对 SQL `SELECT` / `executeAndCollect()` 使用的 `CollectSinkOperatorFactory`，自动注入空 `SerializedListAccumulator` 结果，无需启动网络 Collect Server）。
   - 严格校验单作业契约：若 `main()` 未提交任何 Pipeline（忘记调用 `execute()`）或连续提交多个 Pipeline，`PipelineCapture` 均立即抛出 `IllegalStateException` 明确阻断。

3. **双执行计划统一算子级拆链展开（`GraphExtractor.java`）**：
   - 同时兼容 Flink 2.0 客户端生成的 `StreamGraph` 与已物化的 `JobGraph`（两者均实现 `ExecutionPlan`）：
     - **`StreamGraph` 路径**：使用官方 `StreamGraphHasherV2` 计算确定性的 32 位十六进制 `OperatorID`，按拓扑序遍历全部 `StreamNode`；
     - **`JobGraph` 路径**：由于 Flink 物理 `JobVertex` 会通过算子链（Operator Chaining）将多个独立 UDF 折叠进同一顶点，`readJobGraph` 通过 `StreamConfig.getTransitiveChainedTaskConfigsWithSelf(loader)` 按 `chainIndex` 顺序将链上所有算子**逐一拆解展开为独立算子级顶点**，完整保留每个算子原有的 Flink `OperatorID`（保障 Savepoint 跨提交状态身份一致）。
   - **并行度与分区边归一化**：若算子未显式设置并行度则继承作业默认并行度，`max_parallelism` 未显式指定时按 `KeyGroupRangeAssignment.computeDefaultMaxParallelism(p)` 自动推导；针对 Table Planner 生成的带列名前缀交换策略（如 `"HASH[customer_id]"`），`GraphExtractor.Edge` 统一归一化为 `"HASH"`，并自动将下游目标顶点标记为 `m16.keyed = "true"`。Rust 侧随后将 `FORWARD` / `RESCALE` / `POINTWISE` 映射为 `DistributionPattern::Pointwise`，将 `HASH` / `REBALANCE` / `BROADCAST` 映射为 `DistributionPattern::AllToAll`，同时精确保留 `is_forward` 与 `is_broadcast` 语义位。

### 2.2 `m16.*` 统一算子元数据契约字段表

每个转译后的算子顶点在其 `metadata: BTreeMap<String, String>` 中携带统一的 `m16.*` 字符串键值契约。下表严格对照 `OperatorMetadata.java`、`NativeParameters.java`、`GraphExtractor.java` 与 `crates/flink-streaming-runtime/src/jvm_worker/config.rs` 真实源码列出全部字段：

| 元数据键名（真实源码常量） | 写入条件 / 适用模式 | 取值格式与示例 | 核心架构语义与消费方 |
| :--- | :--- | :--- | :--- |
| `m16.execution_mode`<br>(`META_EXECUTION_MODE`) | 全部算子必选 | `"rust_native"`（默认）\| `"jvm_worker"` | 算子执行路由总开关：`JvmExecutionMode::from_metadata` 据此决定走纯 Rust 原生算子或进程外 JVM Worker |
| `m16.operator_kind`<br>(`META_OPERATOR_KIND`) | 全部算子必选 | `"source"` \| `"sink"` \| `"map"` \| `"flat_map"` \| `"filter"` \| `"process"` \| `"window"` \| `"sql"` \| `"udf"` \| `"operator"` | 算子语义类别，供 Rust 原生执行器识别源/汇或供 `WorkerOperator` 选择函数分发策略 |
| `m16.operator_class`<br>(`META_OPERATOR_CLASS`) | 实现对象非空时写入 | Java 类全限定名（如 `org.rustflink.m16.StatefulJvmWorkerJob$RunningSumFn`） | 标识真实算子/UDF 实现类；无序列化实例时作为 `JvmOperatorWorkerMain` 反射实例化回退类名，并参与 Checkpoint 状态命名空间 `m16.v1/<class>/` |
| `m16.keyed`<br>(`META_KEYED`) | 全部算子必选 | `"true"` \| `"false"` | 标识算子是否处于 Keyed 上下文（综合 `statePartitioners`、`stateKeySerializer`、`KeyedProcessOperator`/`KeyedProcessFunction` 及入边 `HASH` 分区判定） |
| `m16.jar_path`<br>(`META_JAR_PATH`) | 仅 `jvm_worker` 算子 | 规范化绝对路径（`jar.toRealPath()`） | 供 `JvmOperatorWorkerMain` 在初始化阶段构造隔离的 `URLClassLoader` 加载用户 JAR 字节码与依赖类 |
| `m16.serialized_udf_b64`<br>(`META_SERIALIZED_UDF_B64`) | 仅 `jvm_worker` 算子 | Java `ObjectOutputStream` 字节流的 Base64 编码（以 `"rO0AB..."` 开头） | 完整保留用户在 `main()` 中构造的带参 UDF 实例、闭包捕获变量及无默认构造函数对象 |
| `m16.description` | 算子描述非空且异于 `name` | 字符串（如 SQL 投影表达式 `"select(n + 1)"`） | 由 `GraphExtractor` 记录算子级详细计划描述，增强计划可读性与诊断溯源 |
| `m16.window_assigner` | `WindowOperator` 顶点 | `WindowAssigner.toString()` | 记录窗口算子的分配器类型与窗口大小参数 |
| `m16.window_trigger` | `WindowOperator` 顶点 | `Trigger.toString()`（如 `"CountTrigger(3)"`） | 记录窗口算子的触发器策略参数 |
| `m16.generated_class` | Table/SQL `CodeGenOperatorFactory` | Planner 生成类名（`GeneratedClass.getClassName()`） | 记录 Flink Table Planner 代码生成算子标识 |
| `m16.boundedness` | `rust_native` Flink 2.0 `Source` | `"BOUNDED"` \| `"CONTINUOUS_UNBOUNDED"` | 由 `NativeParameters` 提取数据源有界性语义 |
| `m16.elements` | `rust_native` 内联集合源 | JSON 数组字符串（如 `"[1,2,3]"`、`r#"["one","二"]"#`） | 从 `fromData`（`FromElementsGeneratorFunction`）或 `fromElements`（`FromElementsFunction`）提取内联数据，由 `flink-cluster` `SourceRecords::parse` 原生直接消费 |
| `m16.elements_serializer`<br>`m16.elements_b64` | `rust_native` 非 JSON Bean 内联源 | 序列化器类名 + 原始 Flink 序列化字节流 Base64 | 当 `fromElements` 元素包含无法被 Jackson 直接表达为 JSON Bean 的自定义类型时，无损保留其二进制编码载荷 |
| `m16.from` / `m16.to` | `rust_native` `NumberSequenceSource` | 十进制整数字符串（如 `"4"` / `"15"`） | 提取数值序列源的起止区间供原生算子直接生成序列 |
| `m16.paths` / `m16.path` | `rust_native` 文件类 Source / Sink | 路径 JSON 数组（`m16.paths`）与单路径字符串（`m16.path`） | 覆盖 `AbstractFileSource`、`FileInputFormat`、`ContinuousFileMonitoringFunction`、`FileSink` 与 `FileOutputFormat` |
| `m16.stderr`<br>`m16.sink_identifier` | `rust_native` `PrintSink` / `PrintSinkFunction` | `"true"` / `"false"` 与前缀标识字符串 | 提取标准输出/标准错误打印目标与用户指定的打印前缀标识 |

### 2.3 `rust_native` 原生下推与 `jvm_worker` 路由分类规则

`OperatorMetadata` 严格遵循**“只判定底层字节码实现归属，绝不信任用户可随意命名的算子显示名（`operatorName`）”**的安全分类准则：

1. **多层包装解包与类加载器溯源（`implementation` & `isUserCode`）**：
   - 提取器首先穿透 `SimpleOperatorFactory`、`SourceOperatorFactory`、`SinkWriterOperatorFactory`、`UdfStreamOperatorFactory`、`UserFunctionProvider` 以及任意层数的非用户 `WrappingFunction`，定位到算子最内层的真实实现对象 `implementation`。
   - 调用 `isUserCode(implementation)` 执行双重判定：
     - `type.getClassLoader() instanceof FlinkUserCodeClassLoader`（类直接加载自用户提交的 JAR 包，即便用户自己使用了 `org.apache.flink.*` 包名也能被准确识别为用户代码）；
     - 或 `!type.getName().startsWith("org.apache.flink.")`（非 Apache Flink 官方内置类）。
2. **复合算子深度穿透规则**：
   - **增量窗口算子（`WindowOperator`）**：若外层窗口包装器为 Flink 内置类，提取器进一步检查其 `StateDescriptor`——若 `ReducingStateDescriptor.getReduceFunction()` 或 `AggregatingStateDescriptor.getAggregateFunction()` 包含用户自定义聚合函数，则自动将该聚合 UDF 升级为目标对象并路由至 `jvm_worker`（`m16.operator_kind = "udf"`）；纯内置窗口则保持 `rust_native`（`m16.operator_kind = "window"`）。
   - **Table / SQL 代码生成算子（`CodeGenOperatorFactory`）**：Flink Table Planner 动态生成的算子类由独立的 Planner 类加载器加载（非 `FlinkUserCodeClassLoader` 且位于 `org.apache.flink.table.*` 命名空间），因此**纯 SQL / Table 内置算子自动分类为 `rust_native`（`m16.operator_kind = "sql"`）**；同时 `tableFunction(generated)` 递归遍历 `GeneratedClass.getReferences()` 引用树，一旦检出内嵌的用户自定义 `UserDefinedFunction`（Table UDF），立即提取该 UDF 并路由至 `jvm_worker`（`m16.operator_kind = "udf"`）。
   - **数据生成器源（`DataGeneratorSource`）**：若内部 `GeneratorFunction` 为内置 `FromElementsGeneratorFunction`（对应 `env.fromData(...)`），归类为 `rust_native` 并提取 `m16.elements`；若为用户自定义 `GeneratorFunction` 实现，则自动路由至 `jvm_worker`。
3. **混合拓扑按算子粒度最小化拉起**：分类以单个算子顶点为粒度独立生效。例如在 Track 3 的 `m16_stateful_jvm_worker.jar` 中，3 个算子顶点被精准切分为 `Source (rust_native)` → `Stateful UDF (jvm_worker)` → `Sink (rust_native)`，仅中间自定义状态算子拉起进程外 JVM Worker，上下游内置源与汇完全在纯 Rust 引擎内原生执行。

### 2.4 CLI `flink run <xxx.jar>` 与官方 Web UI `/jars` 双入口打通链路

M16 在命令行客户端与官方 Apache Flink 2.0.0 Angular Web Dashboard 两条路径上实现了完全同构的转译与提交体验：

1. **CLI `flink run <xxx.jar>` 链路（`crates/flink-clients/src/cli/{run,jar,job_graph}.rs`）**：
   - **双模 JAR 识别**：`jar::is_jar` 同时支持 `.jar` 文件扩展名（大小写无关）与无扩展名本地文件的 ZIP 魔数 `PK\x03\x04` 头部嗅探。
   - **精确参数边界解析**：`RunOptions::parse` 完整兼容 `-m` / `--jobmanager`、`-c` / `--class`、`-p` / `--parallelism`、`-d` / `--detached`、`-s` / `--fromSavepoint`、`-n` / `--allowNonRestoredState` 及 `-Dkey=value` 动态属性；当解析器遇到 JAR 路径后的第一个非部署目标参数（或 `--` 显式分隔符）时，后续全部参数按原始字面量收归 `program_args`，通过重复 `--arg <val>` 无损传递给 `JarGraphExtractorMain` 中的用户 `main(String[] args)`（无任何 Shell 二次展开风险）。
   - **预检与提交**：`JobGraphPackage::from_jar` 将提取出的顶点与边封装为 `schema_version = 1` 的标准 `JobGraphPackage`（注入 `$internal.application.main` 并执行 `job_graph::validate` 拓扑无环、并行度范围 `1..=32768` 及算子 ID 唯一性预检），随后通过 `RestClusterClient` 发送至集群 REST 网关执行并实时跟踪作业生命周期。

2. **官方 Web UI `/jars` 全生命周期链路（`crates/flink-runtime-web/src/server/jars.rs` 及 `upload.rs` / `archive.rs` / `jvm.rs`）**：
   - **`POST /jars/upload`（二进制安全解析与归档完整性校验）**：
     - `upload::extract` 原生解析浏览器发出的 `multipart/form-data` 二进制边界帧（提取 `name="jarfile"` 字段，绝不将二进制字节流误作 UTF-8 字符串处理），严格校验文件名（禁止 `/`、`\`、`:`、`%`、`.` 前缀及控制字符），并执行仓库配额保护（最多 `MAX_FILES = 64` 个文件、累计总上限 `MAX_BYTES = 32 MiB`）。
     - 若载荷头部匹配 ZIP 魔数 `PK\x03\x04`，`Archive::store` 将其写入权限为 `0700` 的独立临时目录，调用系统 `unzip -tqq`（`10 s` 超时，清除 `UNZIP` / `UNZIPOPT` 环境变量干扰）校验整个 ZIP/JAR 归档结构与全部成员 CRC，再通过 `unzip -pC upload.jar META-INF/MANIFEST.MF`（流式读取上限 `1 MiB`，全程**不向磁盘解压任何归档内成员路径**，彻底免疫 Zip Slip 目录穿越）解析并展开 RFC 822 折行属性，提取 `program-class` / `Main-Class`；
     - **损坏 `.jar` 400 拦截**：若上传文件损坏（如截断字节、非法 ZIP 头或 CRC 校验失败），`unzip -tqq` 或回退 JSON `parse_submission` 立即捕获异常并以 **`HTTP 400 Bad Request`** 返回结构化错误（如 `"Invalid or corrupt JAR/ZIP archive"` 或 `"Invalid JAR/ZIP or JobGraph: ..."`），绝不污染内存仓库或影响集群稳定性。
   - **`GET /jars` 与 `DELETE /jars/:jarid`**：每个上传包分配独立的 URL 安全随机 `JobID` 作为仓库句柄（隔离用户原始文件名），`GET /jars` 向 Angular 前端返回 `id`、`name`、`uploaded` 毫秒时间戳与自动识别出的 `entry` 入口类列表；`DELETE /jars/:jarid` 通过细粒度异步读写锁 `in_use: RwLock<()>` 等待可能正在并发执行的 `plan` / `run` 释放读锁后再清理底层文件，避免阻塞其他 JAR 的并发操作。
   - **`GET | POST /jars/:jarid/plan`（`Show Plan`）与 `POST /jars/:jarid/run`（`Submit`）**：
     - `apply_parameters` 同时兼容官方 Angular Dashboard 提交的 JSON 请求体与 URL Query 参数（`entryClass` / `entry-class`、`programArgs` / `program-args`、`parallelism`、`savepointPath`、`allowNonRestoredState`），由 `jvm::arguments` 执行无 Shell 引号/转义词法切分后调用 `JarGraphExtractorMain` 构建 `flink_runtime_control::JobGraph`；
     - `/plan` 接口调用 `JobPlan::from_graph(&graph)` 返回与 Flink 2.0 Angular DAG 渲染器 1:1 对齐的执行计划 JSON；
     - `/run` 接口直接调用 `flink-cluster` 中 `GraphBackend::submit_job` → `JobSubmitHandler::submit` 将作业投入集群调度，返回 `{"jobid": "<32位hex>"}` 驱动前端自动跳转至作业详情页。

---

## 三、Step 2 架构设计：进程外独立 JVM Worker（UDS 二进制帧协议、状态协同与崩溃隔离）

针对分类为 `m16.execution_mode = "jvm_worker"` 的自定义 Java 算子，Rust-Flink 采用**“每并行子任务一个独立 JVM 进程 + 一条独占有序 Unix Domain Socket（UDS）通道”**的进程外隔离架构。核心实现位于 `crates/flink-streaming-runtime/src/jvm_worker/{mod,config,protocol,transport,process,operator}.rs`、`crates/flink-cluster/src/jvm_worker_execution/{mod,pipeline,checkpoint}.rs` 以及 Java 侧 `JvmOperatorWorkerMain.java`、`WorkerProtocol.java`、`WorkerOperator.java`、`WorkerRuntimeContext.java`。

```mermaid
sequenceDiagram
    participant TM as Rust Task / JvmWorkerOperator
    participant SB as Rust JvmStateStore / KeyedStateBackend
    participant UDS as Unix Domain Socket (0600, auto-unlinked)
    participant JVM as JvmOperatorWorkerMain (Out-of-Process JVM)

    Note over TM,JVM: 1. 按需懒加载与握手 (仅 jvm_worker 算子触发)
    TM->>UDS: bind flink-jvm-nonce.sock (0600)
    TM->>JVM: spawn java -Xms64m -Xmx192m ... --socket sock_path
    JVM->>UDS: connect() (接纳后立即 unlink 磁盘 .sock 文件)
    TM->>JVM: 0x01 INIT_OPERATOR (JSON JvmOperatorMetadata)
    JVM-->>TM: 0x02 INIT_ACK (ok=true, operator_class, has_state)

    Note over TM,JVM: 2. 批处理与嵌套 ValueState 双向同步回调
    TM->>JVM: 0x03 PROCESS_BATCH (最多 256 条 JvmRecord)
    loop 单条记录执行期 (同一 request_timeout 保护)
        JVM->>TM: 0x05 STATE_GET / 0x07 STATE_PUT / 0x08 STATE_CLEAR
        TM->>SB: get / put / clear (Rust 权威状态存储)
        SB-->>TM: state bytes / ack
        TM-->>JVM: 0x06 STATE_VALUE / 0x09 STATE_ACK
    end
    JVM-->>TM: 0x04 BATCH_RESULT (输出 JvmRecord 列表)

    Note over TM,JVM: 3. CheckpointBarrier 对齐快照
    TM->>JVM: 0x0a CHECKPOINT_BARRIER (checkpoint_id, timestamp)
    JVM-->>TM: 0x0b CHECKPOINT_ACK (checkpoint_id, state_bytes)
    TM->>SB: 原子合入 raw_operator_state + raw_keyed_state -> _metadata

    Note over TM,JVM: 4. 优雅关闭与零残留回收
    TM->>JVM: 0x0e SHUTDOWN
    JVM-->>TM: 0x0f SHUTDOWN_ACK (close UDF & ClassLoader, System.exit(0))
```

### 3.1 UDS 长度前缀二进制帧协议（16 种真实帧类型）

`crates/flink-streaming-runtime/src/jvm_worker/protocol.rs` 与 `WorkerProtocol.java` 共享严格对称的大端序（Big-Endian / Network Byte Order）线缆协议：
- **外层帧结构**：`[length: u32 BE][tag: u8][payload: (length - 1) bytes]`。其中 `length` 表示包含 `1` 字节 `tag` 在内的帧体总字节数（不含 `4` 字节自身长度前缀）。
- **边界防护**：编码器与解码器均通过 `checked_len` 强制校验 `1 <= length <= min(max_frame_bytes, i32::MAX)`（默认 `max_frame_bytes = 64 MiB`，即 `67,108,864 B`），并在解码完成后强制校验 `Decoder` 剩余字节为 `0`（`requireEnd`），任何截断帧、超限帧、非法布尔标志位（非 `0`/`1`）或尾随脏字节均在分发前被立即拒绝。

全量 **16 种真实协议帧**定义如下表所示：

| Tag (`u8`) | Rust `JvmFrame` 枚举变体 / Java 常量 | 方向 | 载荷编码格式（Big-Endian） | 协议职责说明 |
| :-: | :--- | :-: | :--- | :--- |
| `0x01` | `InitOperator(JvmOperatorMetadata)`<br>`INIT_OPERATOR` | Rust → JVM | UTF-8 JSON 对象（含 `jar_path`、`operator_kind`、`operator_class`、`serialized_udf_b64`、`keyed`、`task_name`、`subtask_index`、`parallelism`） | 加载用户 JAR `URLClassLoader`、反序列化或反射构造 UDF 实例、注入 `WorkerRuntimeContext` 并调用 `open()` |
| `0x02` | `InitAck(JvmInitAck)`<br>`INIT_ACK` | JVM → Rust | UTF-8 JSON 对象 `{"ok": bool, "operator_class": String, "has_state": bool}` | 确认算子初始化成功并汇报该算子是否包含托管/Keyed/可序列化状态 |
| `0x03` | `ProcessBatch(Vec<JvmRecord>)`<br>`PROCESS_BATCH` | Rust → JVM | `[count: i32]` + `count` 组 `[key_flag: u8 (0\|1)][key_len: i32 + key (当 flag=1)][val_len: i32 + val][timestamp: i64]` | 向 JVM Worker 推送有序输入记录批次（集群流水线默认批大小 `BATCH_SIZE = 256`） |
| `0x04` | `BatchResult(Vec<JvmRecord>)`<br>`BATCH_RESULT` | JVM → Rust | 与 `PROCESS_BATCH` 完全同构的二进制记录批次（`Collector.collect` 时即时编码防缓冲区复用覆盖） | 返回当前输入批次经 `map` / `flatMap` / `filter` / `processElement` 等处理后的全部输出记录 |
| `0x05` | `StateGet { state_name, key }`<br>`STATE_GET` | JVM → Rust | `[name_len: i32 + UTF-8 state_name][key_len: i32 + key_bytes]` | 在 `PROCESS_BATCH` 处理期内嵌套发起，向 Rust 状态后端读取指定 `state_name` 与当前 `key` 的值 |
| `0x06` | `StateValue(Option<Vec<u8>>)`<br>`STATE_VALUE` | Rust → JVM | `[present: u8 (0\|1)][val_len: i32 + val_bytes (当 present=1)]` | 返回 `STATE_GET` 查询结果（`present = 0` 对应 Java `ValueState.value() == null`） |
| `0x07` | `StatePut { state_name, key, value }`<br>`STATE_PUT` | JVM → Rust | `[name_len: i32 + state_name][key_len: i32 + key_bytes][val_len: i32 + val_bytes]` | 在 `PROCESS_BATCH` 处理期内嵌套发起，更新当前 `key` 的 `ValueState` 状态字节 |
| `0x08` | `StateClear { state_name, key }`<br>`STATE_CLEAR` | JVM → Rust | `[name_len: i32 + state_name][key_len: i32 + key_bytes]` | 在 `PROCESS_BATCH` 处理期内嵌套发起，清除当前 `key` 的状态条目（含 `update(null)` 语义） |
| `0x09` | `StateAck`<br>`STATE_ACK` | Rust → JVM | 空载荷（`0 B`） | 确认 `STATE_PUT` 或 `STATE_CLEAR` 已写入 Rust 状态层 |
| `0x0a` | `CheckpointBarrier { checkpoint_id, timestamp }`<br>`CHECKPOINT_BARRIER` | Rust → JVM | `[checkpoint_id: i64][timestamp: i64]`（固定 `16 B`） | 触发对齐快照：JVM 执行 `Flushable.flush()`、`CheckpointedFunction.snapshotState` 并打包本地算子状态 |
| `0x0b` | `CheckpointAck { checkpoint_id, state_bytes }`<br>`CHECKPOINT_ACK` | JVM → Rust | `[checkpoint_id: i64][state_len: i32 + state_bytes]` | 返回该 Subtask 的算子级快照字节流（`Snapshot(localUdf, managed, sourceFinished)`） |
| `0x0c` | `RestoreCheckpoint { checkpoint_id, state_bytes }`<br>`RESTORE_CHECKPOINT` | Rust → JVM | `[checkpoint_id: i64][state_len: i32 + state_bytes]` | 从 Checkpoint / Savepoint 恢复 JVM 侧 `OperatorStateBackend`（如 `ListState`）并重新打开算子 |
| `0x0d` | `RestoreAck { checkpoint_id }`<br>`RESTORE_ACK` | JVM → Rust | `[checkpoint_id: i64]`（固定 `8 B`） | 确认指定 `checkpoint_id` 状态已在 JVM Worker 内完成初始化恢复 |
| `0x0e` | `Shutdown`<br>`SHUTDOWN` | Rust → JVM | 空载荷（`0 B`） | 通知 Worker 执行 `SinkFunction.finish()`、`RichFunction.close()`、释放后端与类加载器 |
| `0x0f` | `ShutdownAck`<br>`SHUTDOWN_ACK` | JVM → Rust | 空载荷（`0 B`） | 确认清理完毕，随后 JVM 立即调用 `System.exit(0)` 退出进程 |
| `0xff` | `Error(JvmWorkerError)`<br>`ERROR` | JVM → Rust | UTF-8 JSON 对象 `{"code": String, "message": String, "recoverable": bool}` | 结构化异常上报：普通 `Exception` 标记 `recoverable: true`；致命 `Error`（如 `OutOfMemoryError`）标记 `recoverable: false` |

### 3.2 按需懒加载生命周期与 UDS 即时解绑零残留设计

1. **`rust_native` 零构造短路与 `jvm_worker` 懒启动**：
   - 当算子顶点未设置 `m16.execution_mode` 或值为 `"rust_native"` 时，`JvmOperatorMetadata::from_metadata` 直接返回 `Ok(None)`，执行引擎走纯原生通道，**完全不实例化 `JvmWorkerOperator`**。
   - 即便对 `jvm_worker` 顶点，`JvmWorkerOperator::new` 在构造期也仅保存配置（默认 `-Xms64m -Xmx192m`、`connect_timeout = 15 s`、`request_timeout = 30 s`、`shutdown_timeout = 5 s`）与元数据，`process` 字段保持 `None`；唯有在算子实际启动或收到首批数据时，才由 `take_or_start()` 按需拉起子进程。
2. **`0600` 权限保护与连接建立后即时 `unlink`（`transport.rs` & `process.rs`）**：
   - `UdsFrameListener::bind` 在 `socket_dir`（默认 `/tmp`）下生成带进程随机哈希 Nonce 的唯一监听路径 `flink-jvm-<16位hex>.sock`，创建后立即通过 `Permissions::from_mode(0o600)` 锁定仅当前宿主用户可访问；
   - `JvmWorkerProcess::spawn` 使用 `tokio::select!` 同时等待 `listener.accept_with_timeout(15s)` 与 `child.wait_for_exit()`（若 JVM 因参数错误提前退出则毫秒级快速失败，无需苦等 15 秒连接超时）；
   - **唯一连接接纳后，`listener` 局部变量立即离开作用域触发 `Drop` 删除磁盘上的 `.sock` 路径**，后续通信完全在内核态已建立的 `UnixStream` 文件描述符上进行——既彻底封堵了其他本地进程中途接入同一 Socket 的安全隐患，又保证了即使进程遭遇极端断电或强杀也不会在 `/tmp` 下遗留任何孤儿 `.sock` 文件。
3. **优雅关闭与 `ManagedChild` RAII 强杀兜底**：
   - 作业正常完成时，`Pipeline::finish` 对所有活跃 Worker 调用 `shutdown()` → `shutdown_graceful()`，在 `5 s` 总截止期内完成 `SHUTDOWN` → `SHUTDOWN_ACK` 握手并等待 OS 进程以状态码 `0` 退出（Java 侧在 `main` 末尾显式调用 `System.exit(0)`，防止第三方依赖库残留非守护线程拖住进程）；
   - `ManagedChild` 实现了 `Drop` 守卫（内部依次调用 `child.kill()` 与阻塞 `child.wait()`），确保在任何超时、Future 取消或异常展开路径下，子进程均被当场终结并由父进程完成 `wait()` 收割，实现 **0 孤儿进程、0 僵尸（Zombie）进程**。

### 3.3 `ValueState`（含 State V2）双向回调与 Rust StateBackend 状态一致性

为避免跨语言双份状态缓存引发的数据分裂，M16 确立了**“Keyed 状态唯一权威归属 Rust 侧，JVM Worker 无状态驻留、按记录实时回调”**的一致性模型：

1. **Java 侧透明代理（`WorkerRuntimeContext.java`）**：
   - 继承 Flink `RuntimeUDFContext` 并实现 `KeyedStateStore`，同时支持传统 `org.apache.flink.api.common.state.ValueState`（`RemoteValueState`）与 Flink 2.0 新版异步状态接口 `org.apache.flink.api.common.state.v2.ValueState`（`RemoteValueStateV2`，无缝桥接 `asyncValue` / `asyncUpdate` / `asyncClear`）。
   - 针对高频基础类型（`StringSerializer`、`BytePrimitiveArraySerializer`、`LongSerializer`、`IntSerializer`）直接采用紧凑的 UTF-8 或固定 `8 B` / `4 B` 大端字节编码，免除 Java `ObjectOutputStream` 头部开销；任意复杂自定义 POJO 则自动回退至带用户 `URLClassLoader` 的 Java 序列化。
   - `RemoteValueState` 重写 `writeReplace()` 返回 `null`，确保用户 UDF 实例被序列化快照时绝不会将运行时 Socket 引用带入快照字节流。
2. **Rust 侧单事务嵌套回调循环（`operator.rs`）**：
   - `WorkerOperator.process` 在遍历批次内每条记录前调用 `runtime.setCurrentKey(record.key())`，并在 `finally` 块中强制重置为 `null`，严防跨记录串键。
   - `JvmWorkerOperator::process_batch` 发出 `PROCESS_BATCH` 后，在同一 `request_timeout` 保护下循环处理 JVM 发回的 `STATE_GET` / `STATE_PUT` / `STATE_CLEAR` 请求并委派给 `JvmStateStore` trait：
     - **`FlinkJvmStateStore<'a, B, K>`**：直接绑定任务现有的 `flink_state::KeyedStateBackend<K>`（如 `HashMapStateBackend`、`RocksDB` 或 `ForSt`），解码线缆 Key 后调用 `backend.set_current_key(...)`，并以 `BytesSerializer` 在真实 Flink 状态后端上执行原位读写与清理；
     - **`InMemoryJvmStateStore`**：基于确定性有序 `BTreeMap<(String, Vec<u8>), Vec<u8>>` 提供轻量级二进制键值与命名空间隔离存储，支持确定性序列化快照与恢复。
   - **半完成会话强丢弃保证**：`JvmWorkerOperator::request` 采用 `self.process.take()`“先取出所有权、完整收到 `BATCH_RESULT` 后再放回”的状态机设计。若批次执行中途发生状态解码错误、超时或任务取消，处于半完成协议态的 `JvmWorkerProcess` 会在离开作用域时直接被强杀销毁，**绝不允许任何残留未决帧的连接被下一批次复用，亦绝不擅自重放已部分修改过 Keyed 状态的失败批次**。

### 3.4 `CheckpointBarrier` 对齐快照与跨进程恢复机制

`crates/flink-cluster/src/jvm_worker_execution/{mod,checkpoint,pipeline}.rs` 与 `JvmOperatorWorkerMain.java` 协同实现了混合 DAG 的精确一次（Exactly-Once）Barrier 对齐快照：

1. **独立 Reactor 驱动防死锁（`JvmExecution` & `JvmBarriers`）**：同步状态存储层仅持有轻量无锁通道句柄 `JvmBarriers`，UDS 异步读写运行在独立的 `flink-jvm-job` 单线程 Tokio Reactor 上，确保同步 Checkpoint 协调器触发 Barrier 时绝不会与自身 RPC 执行器产生死锁（同步等待上限 `5 s`）。
2. **源游标对齐与双层状态原子落盘（`Pipeline::snapshot`）**：
   - 当收到 Barrier `(checkpoint_id, timestamp)` 时，流水线先根据分布式源确认的精确游标位置 `positions` 调用 `self.advance(positions)`，将 Barrier 之前的所有在途记录按拓扑序全部排空处理完毕；
   - 对每个含 JVM Worker 的 Subtask 发送 `CHECKPOINT_BARRIER(id, timestamp)`：JVM 侧触发 `CheckpointedFunction.snapshotState`，通过 `DefaultOperatorStateBackend` + `MemCheckpointStreamFactory` 导出托管算子状态（如 `ListState`），封装为 `Snapshot(localUdf, managed, sourceFinished)` 随 `CHECKPOINT_ACK` 返回；
   - Rust 侧将该 Subtask 的三种状态统一组装进标准 `OperatorSubtaskState`：
     - `managed_operator_state`：写入算子聚合游标（状态名 `"m16.v1/<operator_class>/<fallback>"`）；
     - `raw_operator_state`：写入 JVM Worker 返回的算子状态字节流（状态名 `"m16.worker"`）；
     - `raw_keyed_state`：写入 Rust 侧持有的该 Subtask Keyed 状态快照（封装为 `KeyGroupsStateHandle`）；
   - 最终由 JobManager 将全部算子状态在同一事务中原子写入带 CRC 校验的 Savepoint / Checkpoint `_metadata` 文件。
3. **Savepoint / Checkpoint 跨进程恢复（`Pipeline::restore`）**：作业指定 `-s` / `savepointPath` 启动时，先校验分布式源游标一致性与未映射状态策略（`allow_non_restored_state`），恢复每个 Subtask 的 Rust `keyed` 状态存储，再向全新拉起的 JVM Worker 发送 `RESTORE_CHECKPOINT(id, snapshot_bytes)`；JVM Worker 重建 `DefaultOperatorStateBackend` 并携带 `restoredCheckpointId` 调用 `CheckpointedFunction.initializeState` 与 `RichFunction.open`，回发 `RESTORE_ACK` 后从断点游标精确续跑。

### 3.5 `kill -9` / `OOM` / 挂死进程外崩溃隔离机制

进程外架构赋予了 Rust-Flink 对任意恶意或缺陷 Java 代码的**操作系统级故障隔离能力**：

| 故障注入场景 | JVM Worker 侧表现 | Rust `TaskManager` / 执行器侧检测与处置机制 | 宿主集群影响 |
| :--- | :--- | :--- | :--- |
| **外部强杀（`kill -9` / `SIGKILL`）** | 进程瞬间终止，内核关闭 UDS 对端描述符 | 在途请求立即捕获 UDS `EOF`（`ErrorCode::Io`）；空闲期由 `JvmExecution::drive` 每 `100 ms` 的 `try_wait()` 巡检及时检出，调用 `wait()` 回收僵尸进程 | **Rust 宿主进程零崩溃**，自动标记失败或拉起全新 PID Worker 实例恢复 |
| **JVM 堆内存溢出（`OutOfMemoryError`）** | 受 `-Xmx192m` 硬边界限制，捕获 `Error` 尽力发送 `ERROR(recoverable=false)` 后非零退出 | `recv_reply` 解析 `OutOfMemoryError` 或捕获子进程非零退出码，`ManagedChild::failure` 强杀收割并附加诊断信息 | **OOM 严格限制在单 Worker 子进程内**，绝不传染仅占 `~6 MB` RSS 的 Rust TaskManager |
| **未捕获业务异常（`RuntimeException`）** | `JvmOperatorWorkerMain.run` 解包 `InvocationTargetException`，回发 `ERROR(recoverable=true)` | `check_result` 转为结构化 `RhError(ErrorCode::Rpc)`，销毁当前会话并在集群侧触发受控取消与槽位释放 | 异常栈清晰回传，集群其余槽位与并发作业零受扰 |
| **死循环 / 阻塞挂死（Hang）或慢 `close()`** | 用户 `map()` 或 `close()` 线程无限阻塞 | `with_timeout` 触发 `request_timeout`（`30 s`）或 `shutdown_timeout`（`5 s`），立即对子进程执行 `SIGKILL` + `wait()` | 无线程泄漏、无连接挂死，监听 `.sock` 早已解绑无残留 |
| **海量 `stderr` 刷屏后突发 `Runtime.halt`** | 写出数万字节错误日志后直接强退进程 | 独立后台线程 `flink-jvm-stderr` 以固定 **`8,192 B`（`8 KiB`）环形滑窗 `VecDeque`** 持续排空管道（避免管道写满阻塞 JVM），崩溃后限时 `100 ms` 提取尾部日志拼入错误报告 | 宿主内存恒定有界（绝不被恶意日志撑爆），末尾关键崩溃栈 100% 保留 |

上述全部故障模式（`kill -9`、`OutOfMemoryError("test-oom")`、`RuntimeException("test-exception")`、`Runtime.halt(27)` + 20,000 字节 `stderr` 洪峰、`60 s` 挂死超时、异步取消与非法 JVM 启动参数 `-XX:NoSuchM16Option`）均已在 `crates/flink-streaming-runtime/src/jvm_worker/tests.rs` 中通过真实 JDK 编译 JAR 完成自动化故障注入验证。

---

## 四、Track 3 实机双 JAR 编译与原版 Web UI 全流程验收明细

本章节所有实测命令、进程 PID、作业 ID（`jid`）、物理内存 `VmRSS` / `VmHWM`、Checkpoint 时间戳与 CDP 请求统计均 100% 采自仓库归档证据 [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) 与 [./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log)。

### 4.1 实机拓扑、工具链与集群启动命令

- **集群物理拓扑**：`1 JobManager`（REST `127.0.0.1:18086`，RPC `16323`）+ `2 TaskManagers`（`tm-0` RPC `16324`、`tm-1` RPC `16325`，每节点 `4` 个 Task Slots，全集群共 **`8` 个 Task Slots**）独立多进程 Standalone 部署。
- **编译器与运行时版本**：
  - Rust：`cargo +1.85.1-x86_64-unknown-linux-gnu`（`--locked --release`，复用 `--target-dir /tmp/flink-m16-target`）；
  - JDK：仓库内置 `/workspace/rust-flink/tools/jdk/bin/javac`（`javac 17.0.21.1`）；
  - Flink 类库与桥接包：`/workspace/rust-flink/tools/flink-2.0.0/lib/*.jar`、`/workspace/rust-flink/tools/flink-jvm-bridge/flink-jvm-bridge.jar`；
  - 前端与浏览器巡检：官方 Apache Flink 2.0.0 Angular Dashboard（`/workspace/rust-flink/crates/flink-runtime-web/web-dashboard/`）+ `/usr/bin/google-chrome`（`--headless=new --window-size=1440,900 --remote-debugging-port=19223`）。

```bash
# 1. 构建 release 二进制（严格锁定 Cargo.lock，复用 /tmp/flink-m16-target）
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --release \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m16-target

# 2. 启动 1 JM + 2 TM 独立多进程集群（REST 127.0.0.1:18086，RPC 16323..16325）
export JAVA_HOME=/workspace/rust-flink/tools/jdk
export FLINK_JAVA_HOME=/workspace/rust-flink/tools/jdk
export FLINK_WEB_UI_DIR=/workspace/rust-flink/crates/flink-runtime-web/web-dashboard

/tmp/flink-m16-target/release/flink-jobmanager /tmp/m16-data/conf/jm.toml --serve &
/tmp/flink-m16-target/release/flink-taskmanager /tmp/m16-data/conf/tm1.toml --serve &
/tmp/flink-m16-target/release/flink-taskmanager /tmp/m16-data/conf/tm2.toml --serve &
```

- **集群冷启动实测耗时**：**`123 ms`**（自进程拉起至 `GET http://127.0.0.1:18086/overview` 返回 `HTTP 200` 且 `taskmanagers: 2, slots-total: 8, slots-available: 8`）。

### 4.2 双真实 Java Flink 2.0.0 用户 JAR 编译与分类核验

使用 JDK 17 `javac` 针对官方 `flink-2.0.0/lib/*` 真实编译打包两份代表性 Java Flink 2.0.0 用户 JAR：

```bash
JDK=/workspace/rust-flink/tools/jdk/bin
FLINK_LIB="/workspace/rust-flink/tools/flink-2.0.0/lib/*"

# JAR ①：标准内置有界 Source + Print Sink -> 验证 100% rust_native 原生下推与零 JVM 开销
"$JDK/javac" --release 17 -encoding UTF-8 -cp "$FLINK_LIB" \
  -d /tmp/m16-data/jars/classes_native /tmp/m16-data/jars/src_native/NativePushdownJob.java
"$JDK/jar" cfe /tmp/m16-data/jars/m16_native_pushdown.jar \
  org.rustflink.m16.NativePushdownJob -C /tmp/m16-data/jars/classes_native .

# JAR ②：自定义 Java RichMapFunction + CheckpointedFunction（含 keyed ValueState + ListState）-> 验证 jvm_worker
"$JDK/javac" --release 17 -encoding UTF-8 -cp "$FLINK_LIB" \
  -d /tmp/m16-data/jars/classes_jvm /tmp/m16-data/jars/src_jvm/StatefulJvmWorkerJob.java
"$JDK/jar" cfe /tmp/m16-data/jars/m16_stateful_jvm_worker.jar \
  org.rustflink.m16.StatefulJvmWorkerJob -C /tmp/m16-data/jars/classes_jvm .
```

两份真实 JAR 经 `JarGraphExtractorMain` 提取后的算子拓扑与 `m16.*` 分类核验结果如下：

| JAR 产物与体积 | `MANIFEST.MF` `Main-Class` | 提取算子顶点与并行度 | `m16.execution_mode` 实测分类 | 拓扑分区边 |
| :--- | :--- | :--- | :--- | :--- |
| **JAR ①**：`m16_native_pushdown.jar`<br>（`1,824 B`，Web 上传 ID：`b513873248f7465b81650e92852497aa`） | `org.rustflink.m16.NativePushdownJob` | 1. `Source: native-bounded-source` (`p=1`)<br>2. `Sink: native-print-sink` (`p=2`) | **全部顶点 `rust_native`** | `REBALANCE`<br>（`ALL_TO_ALL`） |
| **JAR ②**：`m16_stateful_jvm_worker.jar`<br>（`5,637 B`，Web 上传 ID：`845473e053ba4a47955d9e0bfb384adf`） | `org.rustflink.m16.StatefulJvmWorkerJob` | 1. `Source: jvm-keyed-source` (`p=1`)<br>2. `jvm-stateful-running-sum` (`p=2`)<br>3. `Sink: jvm-result-sink` (`p=2`) | Source / Sink：`rust_native`<br>中间 UDF：**`jvm_worker`**（`m16.keyed = "true"`，`serialized_udf_b64` `412 B`） | `HASH`（`ALL_TO_ALL`）<br>→ `FORWARD` |

### 4.3 三类进程实测 RSS 内存对比与 `rust_native` 零 JVM 开销证明

实机运行期间直接采样 Linux 内核 `/proc/<pid>/status` 中的常驻物理内存（`VmRSS`）与峰值物理内存（`VmHWM`）：

| 进程角色 | 实测 PID | `VmRSS`（实测常驻） | `VmHWM`（实测峰值） | 运行生命周期与架构开销说明 |
| :--- | :---: | ---: | ---: | :--- |
| **JobManager** (`flink-jobmanager`) | `4072200` | **`7,908 kB`** (`7.7 MB`) | **`7,908 kB`** (`7.7 MB`) | 纯 Rust 控制面进程，含原版 Flink 2.0.0 Angular Web UI 磁盘按需托管 |
| **TaskManager 1** (`tm-0`) | `4072201` | **`6,260 kB`** (`6.1 MB`) | **`6,260 kB`** (`6.1 MB`) | 纯 Rust 数据面进程，承载 `4` 个 Task Slots，进程内零 JVM 依赖 |
| **TaskManager 2** (`tm-1`) | `4072202` | **`6,184 kB`** (`6.0 MB`) | **`6,184 kB`** (`6.0 MB`) | 纯 Rust 数据面进程，承载 `4` 个 Task Slots，进程内零 JVM 依赖 |
| **JVM Worker Subtask 0** (`JvmOperatorWorkerMain`) | `4074279` | **`102,616 kB`** (`100.2 MB`) | **`102,616 kB`** (`100.2 MB`) | 仅 JAR ② 执行期按需拉起（`-Xms64m -Xmx192m`，UDS `/tmp/flink-jvm-c1724e7ae9a75f81.sock`），完工即销毁 |
| **JVM Worker Subtask 1** (`JvmOperatorWorkerMain`) | `4074307` | **`90,392 kB`** (`88.3 MB`) | **`91,688 kB`** (`89.5 MB`) | 仅 JAR ② 执行期按需拉起（`-Xms64m -Xmx192m`，UDS `/tmp/flink-jvm-0e6db22cde8d5753.sock`），完工即销毁 |

**核心架构收益印证**：
- `1 JM + 2 TM` 三个纯 Rust 核心守护进程的 `VmRSS` 总和仅 **`20,352 kB`（约 `19.9 MB`）**；
- 在执行 JAR ①（`rust_native` 原生下推）时——无论是通过 CLI `flink -m 127.0.0.1:18086 run /tmp/m16-data/jars/m16_native_pushdown.jar cli`（`jid: daf109c4d73446f9bf367182703814c4`，`FINISHED`）还是通过 Web UI `POST /jars/b513873248f7465b81650e92852497aa/run`（`jid: 0baa8f7a0f39456781d52ff198488eae`，`FINISHED`，总耗时仅 **`104 ms`**）——后台以 `50 ms` 周期高频轮询 `ps aux | grep '[J]vmOperatorWorkerMain'` 命中次数恒为 **`0` 次**（`jar1_worker_seen: 0`），彻底规避了约 `193 MB`（双 Worker 合计）的额外 JVM 常驻内存开销。

### 4.4 有状态结果精确校验、真实 Checkpoint/Savepoint 落盘与损坏 JAR 负例实测

1. **JAR ②（`jvm_worker`）有状态计算与双通道 Checkpoint / Savepoint 实测**：
   - **CLI 提交与验证**：执行 `flink -m 127.0.0.1:18086 run -d /tmp/m16-data/jars/m16_stateful_jvm_worker.jar /tmp/m16-data/output 400 verify`（`jid: 834ca9e1ef774b2a8d69e00d2eaf8689`，最终状态 `FINISHED`）：
     - **双 UDS Worker 协同**：实机拉起 Subtask 0（`pid=4074279`，`socket=/tmp/flink-jvm-c1724e7ae9a75f81.sock`）与 Subtask 1（`pid=4074307`，`socket=/tmp/flink-jvm-0e6db22cde8d5753.sock`）并行执行 `jvm-stateful-running-sum`；
     - **400/400 条 Keyed `ValueState` 精确一致性**：输入 `400` 条记录（Key `1..4` 各 `100` 条），实测输出记录总数 **`400/400`**，每 Key 最终 `ValueState` 累加状态为 **`{1: 100, 2: 200, 3: 300, 4: 400}`**，全部输出记录累加总和 **`sum=50500`**，与理论精确值 $(1 + 2 + \dots + 100) \times (1 + 2 + 3 + 4) = 5050 \times 10 = 50500$ **100% 精确一致**；
     - **2 次真实 Checkpoint / Savepoint 落盘**：作业运行期间连续触发 2 次分布式快照，两个 Subtask 均完整执行 `CheckpointedFunction.snapshotState`（`chk_id=1, chk_ts=1798519716852` 与 `chk_id=2, chk_ts=1798519717850`），成功生成真实磁盘快照元数据文件（`savepoint-1-.../_metadata` `3,758 B`、`savepoint-2-.../_metadata` `3,764 B`），`GET /jobs/834ca9e1ef774b2a8d69e00d2eaf8689/checkpoints` 返回 `completed: 2, failed: 0`；
     - **零残留回收**：作业进入 `FINISHED` 后立即核验进程表，`JvmOperatorWorkerMain` 残留进程数为 **`0`**。
   - **Web UI 提交与验证**：通过 `POST /jars/845473e053ba4a47955d9e0bfb384adf/run`（`programArgs="/tmp/m16-data/output 400 webui"`）提交作业 `M16-JVM-Worker-Stateful-webui`（`jid: 151ac093532b4e17bd21cef00018c538`），耗时 `4s 494ms` 顺利 `FINISHED`，运行期同样完成 **2 次真实 Savepoint 落盘**（最新 `ID: 2`，完成时间戳 `2026-12-28 20:50:01.902`，落盘路径 `/tmp/m16-data/savepoints/savepoint-2-18f5a03b19ee42c0-3e2308-8`），`400/400` 条状态输出 `{1: 100, 2: 200, 3: 300, 4: 400}` 与总和 **`50500`** 100% 复验通过。

2. **负例验证（损坏 `.jar` 拦截与集群零受扰证明）**：
   - 构造 `51 B` 非法字节伪造包 `corrupted_bad.jar` 分别测试 Web REST 上传与 CLI 直接运行：
     - **Web REST 上传**：`curl -X POST -F 'jarfile=@corrupted_bad.jar' http://127.0.0.1:18086/jars/upload` 精确返回 **`HTTP 400`**，错误体为 `{"errors":["Invalid JAR/ZIP or JobGraph: Invalid JobGraph submission: expected value at line 1 column 1"]}`；
     - **CLI 提交运行**：`flink -m 127.0.0.1:18086 run /tmp/m16-data/jars/corrupted_bad.jar` 以非零退出码 **`1`** 安全终止，并输出清晰诊断栈 `java.io.IOException: Cannot read JAR/ZIP /tmp/m16-data/jars/corrupted_bad.jar: zip END header not found`（定位至 `JarGraphExtractorMain.readManifest:135`）；
     - **集群存活复验**：负例测试后立即请求 `GET http://127.0.0.1:18086/overview`，返回 **`HTTP 200`**（`taskmanagers=2, slots-available=8/8`），集群零崩溃、零槽位泄漏。

### 4.5 官方 Web UI Headless Chrome CDP 6 页巡检统计总表

使用 Headless Chrome 经 Chrome DevTools Protocol（CDP）对官方 Apache Flink 2.0.0 Angular Web UI 全部 6 个 M16 核心交互视图进行网络层与运行时异常全量审计（详见原始审计日志 [./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log)）：

| 序号 | 巡检页面 / 交互场景 | 实测路由 / 交互动作 | HTTP 请求数 | `2xx/3xx` | `4xx/5xx` | 加载失败 | JS Console / Runtime 报错 | 对应截图 |
| :-: | :--- | :--- | :-: | :-: | :-: | :-: | :-: | :--- |
| 01 | `Submit New Job`（双 JAR 已上传列表） | `/#/submit` | `22` | `22` | **`0`** | **`0`** | **`0 / 0`** | `01_webui_submit_jars_uploaded.png` |
| 02 | 选中真实 Java JAR 预览 `Show Plan` | `/#/submit` → 展开 `m16_stateful_jvm_worker.jar` → 点击 `Show Plan` | `3` | `3` | **`0`** | **`0`** | **`0 / 0`** | `02_webui_jar_show_plan.png` |
| 03 | JAR ①（`rust_native` 下推）作业详情页 | `/#/job/completed/0baa8f7a0f39456781d52ff198488eae/overview` | `14` | `14` | **`0`** | **`0`** | **`0 / 0`** | `03_webui_native_pushdown_job.png` |
| 04 | JAR ②（`jvm_worker`）作业详情与 DAG 页 | `/#/job/completed/151ac093532b4e17bd21cef00018c538/overview` | `7` | `7` | **`0`** | **`0`** | **`0 / 0`** | `04_webui_jvm_worker_job_dag.png` |
| 05 | JAR ② `Checkpoints` 快照详情页 | `/#/job/completed/151ac093532b4e17bd21cef00018c538/checkpoints` | `6` | `6` | **`0`** | **`0`** | **`0 / 0`** | `05_webui_jvm_worker_checkpoints.png` |
| 06 | `Overview` 集群槽位与历史作业汇总页 | `/#/overview` | `3` | `3` | **`0`** | **`0`** | **`0 / 0`** | `06_webui_overview_clusters.png` |
| 07 | CLI 编译 / `flink run` / UDS Worker / 负例终端 | 终端全链路实录渲染（`1440×900`） | — | — | — | — | — | `07_cli_flink_run_and_worker_terminal.png` |
| — | **总计** | **6 个 Web UI 页面 + 1 张 CLI 终端实录** | **`55`** | **`55`** | **`0`** | **`0`** | **`0 / 0`** | **全部 7 张 `1440×900` 截图核验全绿** |

### 4.6 全部 7 张实机过程截图与目视核验图注

#### 截图 01：官方 Web UI `Submit New Job` 双真实 Java JAR 上传就绪

![01 Submit New Job 双真实 Java JAR 已上传列表](./m16-evidence/screenshots/01_webui_submit_jars_uploaded.png)

*图 01：官方 Apache Flink 2.0.0 Dashboard `Submit New Job` 页面（`/#/submit`）。`Uploaded Jars` 列表完整展示经 `POST /jars/upload` 校验入库的两份真实 Java JAR——`m16_native_pushdown.jar`（自动从 `MANIFEST.MF` 解析出 Entry Class `org.rustflink.m16.NativePushdownJob`）与 `m16_stateful_jvm_worker.jar`（Entry Class `org.rustflink.m16.StatefulJvmWorkerJob`），上传时间 `2026-12-28, 20:49:58`，右上角状态栏 `Version: 2.0.0`、`Message: 0`。*

#### 截图 02：Web UI 在线点击 `Show Plan` 可视化渲染 Java JAR 执行计划

![02 Web UI Show Plan 算子拓扑预览](./m16-evidence/screenshots/02_webui_jar_show_plan.png)

*图 02：在 `/#/submit` 页面展开 `m16_stateful_jvm_worker.jar` 并点击 `Show Plan` 后触发 `/jars/845473e053ba4a47955d9e0bfb384adf/plan`，由后端调用 `JarGraphExtractorMain` 实时提取并渲染出 3 顶点 `Plan Visualization` DAG：`Source: jvm-keyed-source`（`Parallelism: 1`）→ `ALL_TO_ALL` → `jvm-stateful-running-sum`（`Parallelism: 2`）→ `FORWARD` → `Sink: jvm-result-sink`（`Parallelism: 2`）。*

#### 截图 03：JAR ①（`rust_native` 原生下推）Web UI 提交执行详情页

![03 JAR 1 rust_native 原生下推作业详情页](./m16-evidence/screenshots/03_webui_native_pushdown_job.png)

*图 03：通过 Web UI 提交的 JAR ① 原生下推作业 `M16-Native-Pushdown-webui`（`Job ID: 0baa8f7a0f39456781d52ff198488eae`）详情页。全部算子下推纯 Rust 引擎执行，状态 `FINISHED`，端到端总耗时仅 `104ms`（`2026-12-28 20:49:59.172` 至 `20:49:59.276`），清晰渲染 `Source: native-bounded-source`（`Parallelism: 1`）→ `ALL_TO_ALL` → `Sink: native-print-sink`（`Parallelism: 2`）DAG，运行全程 0 个 JVM Worker 进程启动。*

#### 截图 04：JAR ②（`jvm_worker` 进程外有状态 UDF）Web UI 作业详情与混合 DAG 页

![04 JAR 2 jvm_worker 有状态作业详情与 DAG 页](./m16-evidence/screenshots/04_webui_jvm_worker_job_dag.png)

*图 04：通过 Web UI 提交的 JAR ② 有状态自定义 UDF 作业 `M16-JVM-Worker-Stateful-webui`（`Job ID: 151ac093532b4e17bd21cef00018c538`）详情页。作业状态 `FINISHED`（耗时 `4s 494ms`，`2026-12-28 20:50:00.007` 至 `20:50:04.501`），完整展示 3 顶点混合执行拓扑（首尾 Source/Sink `rust_native` 原生执行，中间 `jvm-stateful-running-sum` 顶点调度至 2 个进程外 UDS JVM Worker 并行处理 400 条 Keyed 状态记录）。*

#### 截图 05：JAR ②（`jvm_worker`）真实 Checkpoint / Savepoint 落盘详情页

![05 JAR 2 jvm_worker Checkpoints 快照统计与算子确认详情页](./m16-evidence/screenshots/05_webui_jvm_worker_checkpoints.png)

*图 05：JAR ② 作业 `Checkpoints` 详情页（`/#/job/completed/151ac093532b4e17bd21cef00018c538/checkpoints`）。`Checkpoint Counts` 精确统计 `Triggered: 2`、`In Progress: 0`、`Completed: 2`、`Failed: 0`；`Latest Savepoint` 展示 `ID: 2`、真实毫秒级完成时间 `2026-12-28 20:50:01.902`、`Checkpointed Data Size: 22 B` 及真实落盘目录 `/tmp/m16-data/savepoints/savepoint-2-18f5a03b19ee42c0-3e2308-8`；下方 `Operators` 明细表中 3 个顶点（`1/1`、`2/2`、`2/2`）全部 `100%` 确认。*

#### 截图 06：全流程测试完成后 `Overview` 集群槽位回收与历史作业总览

![06 Overview 集群全局槽位与已完成作业汇总页](./m16-evidence/screenshots/06_webui_overview_clusters.png)

*图 06：全部 CLI 与 Web UI 作业执行完毕后的 `Overview` 集群概览页（`/#/overview`）。`Available Task Slots` 恢复满额 `8`（`Total Task Slots: 8`、`Task Managers: 2`），`Running Jobs: 0`、`Finished: 6`、`Canceled: 0`、`Failed: 0`；`Completed Job List` 完整列出 CLI 与 Web UI 提交的全部 `M16-Native-Pushdown-*` 与 `M16-JVM-Worker-Stateful-*` 历史已完成作业，右上角 `Message: 0`。*

#### 截图 07：CLI `javac` 编译、`flink run` 双 JAR 实测、UDS Worker 监控与负例拦截终端实录

![07 CLI javac 编译与 flink run 双 JAR 实机终端汇总](./m16-evidence/screenshots/07_cli_flink_run_and_worker_terminal.png)

*图 07：Track 3 命令行全链路实测终端截图（`1440×900`）。依次完整记录：（1）JDK 17 `javac` + `jar` 编译双 Flink 2.0.0 用户 JAR；（2）JAR ① `flink run` 零 `JvmOperatorWorkerMain` 进程监控证明；（3）JAR ② `flink run` 拉起双 UDS Worker（`pid=4074279` `VmRSS=102,616 kB`、`pid=4074307` `VmRSS=90,392 kB`）、2 次 Checkpoint/Savepoint 快照、400 条记录 `ValueState` `{1:100, 2:200, 3:300, 4:400}` 与 `sum=50500` 校验及 `0` 残留回收；（4）`corrupted_bad.jar` REST `HTTP 400` 与 CLI `exit_code=1` 负例拦截及集群 `GET /overview -> HTTP 200` 健康确认。*

---

## 五、已知边界与生产演进说明

基于 M16 真实源码实现与 Track 3 实测范围，当前版本的架构边界及后续生产演进方向如实说明如下：

1. **状态原语覆盖范围与固定并行度恢复边界**：
   - **Keyed State**：`WorkerRuntimeContext` 当前完整实现 Flink 传统 `api.common.state.ValueState` 与 Flink 2.0 `api.common.state.v2.ValueState`（经 UDS `STATE_GET` / `STATE_PUT` / `STATE_CLEAR` 回调 Rust 状态层）；Keyed `ListState`、`MapState`、`ReducingState` 与 `AggregatingState` 尚未开放跨进程细粒度回调协议。
   - **Operator State 与 Rescaling**：JVM Worker 完整支持 `CheckpointedFunction` 的托管算子 `ListState`（持久化于 `raw_operator_state` `"m16.worker"` 句柄）及 `Serializable` UDF 实例快照；在 `flink-cluster` 分布式执行路径中，每个 Subtask 的 Keyed 状态当前按单 Subtask 粒度封装为不透明 `KeyGroupsStateHandle`（`range = index..=index`），因此从 Savepoint 恢复 `jvm_worker` 作业时需保持算子并行度不变（跨并行度 KeyGroup 重切分扩缩容留待后续演进）。
2. **事件时间定时器（Timer）与侧输出流（Side Output）边界**：
   - UDS 协议帧 `JvmRecord` 原生携带 `key`、`value` 与 64 位毫秒时间戳 `timestamp`，`ProcessFunction` / `KeyedProcessFunction` 可正常访问 `ctx.timestamp()`、`ctx.getCurrentKey()` 与 `currentProcessingTime()`；
   - 当前线缆协议仅传输数据记录批次与状态/Barrier 控制帧，未传输独立 Watermark 推进帧与 Timer 触发帧：在 `jvm_worker` UDF 中注册 ProcessingTime / EventTime Timer 会显式抛出 `UnsupportedOperationException("Timer callbacks are unavailable on this worker")`，调用 `ctx.output(OutputTag, item)` 侧输出会显式抛出 `UnsupportedOperationException("No side-output channel for ...")`。
3. **内置连接器原生下推范围与单作业提取约束**：
   - `NativeParameters` 当前对内置有界集合源（`fromData` / `fromElements`）、`NumberSequenceSource`、标准文件源/汇（`AbstractFileSource`、`FileInputFormat`、`ContinuousFileMonitoringFunction`、`FileSink`、`FileOutputFormat`）及 `PrintSink` / `PrintSinkFunction` 提取 `m16.*` 参数并下推 `rust_native`；其余第三方连接器或携带自定义 UDF 的算子统一通过 `jvm_worker` 路径执行。
   - `PipelineCapture` 面向标准单作业提交语义设计，若单个 JAR 的 `main()` 在一次运行中连续调用多次 `execute()` 提交多个 Pipeline，提取器会显式报错拒绝。
4. **宿主机运行时依赖与受信任提交者（Trusted Submitter）安全边界**：
   - 提交纯 `rust_native` JSON `JobGraph` 无需宿主机安装任何 Java 环境；但解析 `.jar`（CLI `flink run <.jar>`、Web UI `/jars/:id/plan`、`/jars/:id/run`）及运行 `jvm_worker` 算子时，节点需具备 JDK/JRE 17+（支持 `FLINK_JAVA_HOME` / `JAVA_HOME` 或仓库内置 `tools/jdk`）、`flink-jvm-bridge.jar` 与 `flink-2.0.0/lib` 依赖目录，且 Web UI `/jars/upload` 归档完整性校验依赖系统 `unzip` 命令。
   - 与官方 Apache Flink 一致，`JarGraphExtractorMain`（执行用户 `main()`）与 `JvmOperatorWorkerMain`（执行用户 UDF）定位为**受信任提交者**模型：虽然已实施 `0600` UDS 权限、连接后即时 `unlink`、无解压 `MANIFEST.MF` 流式校验与 `-Xmx` 堆内存隔离，用户 Java 代码仍以宿主进程 OS 用户身份运行；面向多租户非授信场景的后续演进可结合 Linux Namespace / cgroups v2 / seccomp 为 Worker 子进程施加 CPU、网络与文件系统白名单沙箱。

---

## 六、51-Crate 全仓最终回归总门禁（已 100% 全绿签收）

M16 **51-Crate 全仓最终回归总门禁**已由架构侧在独立环境中完成全量复验，所有门禁项均 **100% 通过**，全仓正式联合签收：

### 6.1 51-Crate 全仓回归门禁实测总表

| 门禁检查项 | 标准复验命令 / 核验范围 | 最终实测结果 |
| :--- | :--- | :--- |
| **工作区 Crate 数量与 `R-NAME-03` 门禁** | `Cargo.toml` workspace members 数量与 `flink-architecture-tests` 架构分层及纯 Rust 命名规则校验 | **51 Crates（零新增 crate）**，**`R-NAME-03` 0 违规** |
| **全仓 Rust 代码规模统计** | 全仓 51 个 Crates `.rs` 源文件总数与代码总行数（LOC） | **965 个 `.rs` 文件 / 244,248 LOC**（较 M15 的 238,622 LOC 净增 **5,626 LOC**） |
| **代码格式一致性门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | **0 差异** |
| **静态检查零警告门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | **0 警告** |
| **全仓二进制构建门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | **通过** |
| **全仓单元与集成测试总门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace -- --test-threads=2` | **205 个测试套件、1,832/1,832 全部通过、0 failed、0 ignored**（较 M15 的 1,797 净增 **35 条测试**） |
| **官方文档零漂移门禁** | `flink-docs --verify-repo --repo-root /workspace/rust-flink` | **`7 file(s) checked, 0 drift issue(s)`** |
| **环境与磁盘清理核验** | 临时进程与构建/数据目录回收 | **0 残留 JM/TM/JVM Worker/Chrome 进程**，`/tmp/m16-data/` 与 `/tmp/flink-m16-target` 全部清空，根分区剩余 **`79G`（39% 使用率）** |

### 6.2 里程碑联合签收栏

| 签收角色 | 负责验收范围 | 签收状态 | 签收日期 |
| :--- | :--- | :--- | :--- |
| **架构负责人** | 51-Crate 拓扑基线、`R-NAME-03` 门禁、全仓回归总门禁独立复验与缓存清理 | **已全绿签收（PASS）** | `2026-12-28` |
| **工程研发产线（Track 1 & 2）** | `flink-jvm-bridge` 解析与 Worker、`m16.*` 契约、UDS 16 帧协议、CLI/Web `/jars` 与状态/Checkpoint 协同 | **已全绿签收（PASS）** | `2026-12-28` |
| **测试与压测产线（Track 3）** | 双真实 Java Flink 2.0.0 JAR 编译、1 JM + 2 TM + 原版 Web UI 6 页 55 请求验收与 7 张过程截图 | **已全绿签收（PASS）** | `2026-12-28` |
| **官方文档工程（Track 4）** | M16 验收总报告源码级核对、原始证据交叉校验、Markdown 与离线单文件 HTML 定版归档 | **已正式定版签收（PASS）** | `2026-12-28` |

---

## 七、原始证据索引

本报告引用的全部实机端到端验收记录、Headless Chrome CDP 审计日志与 7 张 `1440×900` 真实过程截图均完整归档于相对路径 `./m16-evidence/` 下，所有协议常量与架构逻辑均可直接溯源至对应源码文件。

### 7.1 验收分报告与原始审计日志

| 证据类别 | 精确相对路径引用 | 文件规模 | 核心内容摘要 |
| :--- | :--- | :---: | :--- |
| **Track 3 实机端到端验收报告** | [./m16-evidence/track_3_jar_e2e.md](./m16-evidence/track_3_jar_e2e.md) | `11,228 B`（116 行） | 1 JM + 2 TM 集群启动命令、冷启动 `123 ms`、双 Java Flink 2.0.0 JAR 编译与分类、`VmRSS`/`VmHWM` 对比、`400/400` 记录 `sum=50500` 与 2 次 Savepoint 校验、负例 400 验证及清理确认 |
| **Track 3 原始 E2E 与 CDP 审计日志** | [./m16-evidence/logs/m16_jar_compat_e2e.log](./m16-evidence/logs/m16_jar_compat_e2e.log) | `4,981 B`（114 行） | 已上传双 JAR ID、Web UI 作业 JID、6 页共 `55` 个 HTTP 请求机器可读 JSON 审计明细（`0` 个 `4xx/5xx`、`0` 个 Console/Runtime 异常）及 CLI / UDS Worker / 负例终端摘要 |

### 7.2 全部 7 张 `1440×900` 实机过程截图索引

| 序号 | 精确相对路径引用 | 分辨率 | 文件大小 | 对应验收场景说明 |
| :-: | :--- | :-: | ---: | :--- |
| 01 | [./m16-evidence/screenshots/01_webui_submit_jars_uploaded.png](./m16-evidence/screenshots/01_webui_submit_jars_uploaded.png) | `1440×900` | `48,450 B` | 官方 Web UI `/#/submit` 页面：双真实 Java Flink 2.0.0 JAR 上传成功并自动展示 `Main-Class` |
| 02 | [./m16-evidence/screenshots/02_webui_jar_show_plan.png](./m16-evidence/screenshots/02_webui_jar_show_plan.png) | `1440×900` | `16,103 B` | 官方 Web UI `Show Plan` 视图：在线提取并渲染 `m16_stateful_jvm_worker.jar` 3 顶点预执行 DAG |
| 03 | [./m16-evidence/screenshots/03_webui_native_pushdown_job.png](./m16-evidence/screenshots/03_webui_native_pushdown_job.png) | `1440×900` | `80,675 B` | JAR ①（`rust_native`）Web UI 作业详情页（`jid: 0baa8f7a0f39456781d52ff198488eae`，`FINISHED`，`104ms`，0 JVM Worker） |
| 04 | [./m16-evidence/screenshots/04_webui_jvm_worker_job_dag.png](./m16-evidence/screenshots/04_webui_jvm_worker_job_dag.png) | `1440×900` | `82,610 B` | JAR ②（`jvm_worker`）Web UI 作业详情与混合执行 DAG 页（`jid: 151ac093532b4e17bd21cef00018c538`，`FINISHED`，`4s 494ms`） |
| 05 | [./m16-evidence/screenshots/05_webui_jvm_worker_checkpoints.png](./m16-evidence/screenshots/05_webui_jvm_worker_checkpoints.png) | `1440×900` | `118,533 B` | JAR ② Web UI `Checkpoints` 详情页（`Completed: 2, Failed: 0`，真实时间戳 `2026-12-28 20:50:01.902` 与落盘路径） |
| 06 | [./m16-evidence/screenshots/06_webui_overview_clusters.png](./m16-evidence/screenshots/06_webui_overview_clusters.png) | `1440×900` | `93,183 B` | `Overview` 集群全局概览页（2 TM、`8/8` 可用槽位、`Finished: 6, Failed: 0` 与历史作业列表） |
| 07 | [./m16-evidence/screenshots/07_cli_flink_run_and_worker_terminal.png](./m16-evidence/screenshots/07_cli_flink_run_and_worker_terminal.png) | `1440×900` | `274,192 B` | CLI `javac` 编译、`flink run` 双 JAR 执行、UDS Worker RSS / Checkpoint / `sum=50500` 校验及损坏 JAR 负例终端汇总 |

### 7.3 核心源码实现索引

| 模块分层 | 仓库内路径 | 核心职责说明 |
| :--- | :--- | :--- |
| **Java 图提取与 Worker 桥接层** | `tools/flink-jvm-bridge/src/main/java/org/apache/flink/rustbridge/` | `JarGraphExtractorMain`、`PipelineCapture`、`GraphExtractor`、`OperatorMetadata`、`NativeParameters`（Step 1）及 `JvmOperatorWorkerMain`、`WorkerProtocol`、`WorkerOperator`、`WorkerRuntimeContext`（Step 2） |
| **Rust 进程外 JVM Worker 内核** | `crates/flink-streaming-runtime/src/jvm_worker/{mod,config,protocol,transport,process,operator}.rs` | `m16.*` 元数据解析、UDS 16 帧大端编解码、`0600` 监听与自动 `unlink`、懒加载进程守护、`JvmStateStore` / `FlinkJvmStateStore` 嵌套回调、Barrier 快照与崩溃隔离 |
| **CLI JAR 提取与作业提交入口** | `crates/flink-clients/src/cli/{jar,run,job_graph}.rs` | `.jar` / `PK\x03\x04` 识别、`JarGraphExtractorMain` 30s 受控调用、`v1` `JobGraphPackage` 组装预检与 `flink run` 参数透传 |
| **官方 Web UI `/jars` 服务端** | `crates/flink-runtime-web/src/server/jars.rs` 及 `jars/{upload,archive,jvm}.rs` | `multipart/form-data` 二进制解析、`unzip -tqq` 完整性校验、无解压 `MANIFEST.MF` 提取、`/jars/:id/plan`（`Show Plan`）与 `/jars/:id/run`（`Submit`） |
| **集群混合流水线与快照协调** | `crates/flink-cluster/src/{job_graph_execution,jvm_worker_execution,rest/job_submit_handler}.rs` | `rust_native` 与 `jvm_worker` 混合拓扑调度、独立 Reactor Barrier 驱动、`_metadata` 双层状态原子落盘/恢复与 `GraphBackend` Web 提交对接 |
