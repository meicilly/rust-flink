# Rust-Flink 系统架构

提交作业后，即使命令行客户端退出，集群仍能继续处理记录。负责接收作业、调度任务和协调恢复的是 **JobManager**，负责执行并行任务的是 **TaskManager**。在独立集群（Standalone）中，可以在同一台机器上启动这两类进程，也可以把工作节点分布到多台机器上。

![Rust-Flink 集群分布式架构图](../assets/diagrams/03-flink-architecture.png)

## 一次提交经过哪些组件

```text
命令行客户端 ── 提交作业、查询状态 ──→ JobManager ←── 浏览器访问 Web UI
                                          │
                             分配任务、协调检查点、接收心跳
                                          │
                       ┌──────────────────┴──────────────────┐
                  TaskManager 甲                        TaskManager 乙
                  任务槽 0、1                            任务槽 0、1
                       └─────────── 交换分区数据 ────────────┘
```

**客户端**准备作业和提交参数。默认情况下，`flink run` 在提交后继续跟踪作业状态。加上 `-d` 后，客户端在提交成功后返回。请保留作业编号，稍后可用它查询进度或创建保存点。

**JobManager** 是集群的协调进程。它提供 REST 接口和 Web UI，跟踪可用资源，并协调作业执行。可以按职责区分其中的两个角色。

- **资源管理器**（ResourceManager）接收 TaskManager 注册和心跳，管理任务槽的分配与回收。独立集群的可用容量取决于已经注册的工作节点。
- **JobMaster** 负责单个作业的执行，跟踪子任务状态，协调检查点和故障后的重新调度。

**TaskManager** 向 JobManager 注册可用任务槽，并定期上报心跳。它运行分配到的子任务，读写算子状态，向下游传递记录、水位线和检查点屏障。数据经任务间的通道交换，无需把每一笔业务记录都交给调度器转发。

![两个 TaskManager 的最近心跳时间、任务槽总数与空闲槽数](../assets/screenshots/standalone_webui_taskmanagers.png)

### 分清 REST 和 RPC 地址

| 使用者 | 接口用途 | 默认地址 | [本地入门示例](../try-flink/local_installation.md)的地址 |
| --- | --- | --- | --- |
| 浏览器、`flink` 客户端、监控脚本 | REST 接口和 Web UI | `127.0.0.1:8081` | `127.0.0.1:18085` |
| TaskManager | 向 JobManager 注册、发送心跳等远程调用（RPC） | `127.0.0.1:6123` | `127.0.0.1:16223` |

客户端的 `-m` 参数使用第一行的地址。工作节点的 `jobmanager.rpc.address` 和 `jobmanager.rpc.port` 使用第二行的地址与端口。如果网页能打开但没有工作节点，优先检查第二行。跨机部署时，应让工作节点使用可以到达的 JobManager 地址。

## 从作业图到执行图

**作业图**（JobGraph）描述要做的计算。顶点表示一个处理步骤或一条算子链，边表示上下游的数据依赖。将可以直接串联的相邻算子放入同一条链，可以减少任务之间的交接。按门店重新分区时，记录则需要按键路由到负责该门店的下游子任务。

**执行图**（ExecutionGraph）把作业顶点按并行度展开，为每个并行子任务跟踪运行状态和执行尝试。发生故障时，同一个逻辑子任务可以有新的执行尝试。算子在业务上负责的计算不变，实际执行它的工作节点可能发生变化。

以两个输入分区的支付作业为例，假设计划包含以下三个顶点。

| 作业图顶点 | 并行度 | 执行图中的子任务 | 记录去向 |
| --- | ---: | --- | --- |
| 读取并校验支付 | 2 | 读取 0、读取 1 | 两个读取任务都可能收到甲店的支付 |
| 按门店汇总 | 2 | 汇总 0、汇总 1 | 甲店的记录始终交给其中一个汇总任务，访问同一份[键控状态](stateful-stream-processing.md) |
| 写入报表 | 1 | 写入 0 | 接收两路汇总结果 |

三个顶点展开成五个子任务。即使有两个读取任务，若大部分支付来自同一家门店，负责这家门店的汇总任务仍可能过载。排查这类问题时，可以比较各子任务的输入量，再决定是否需要调整分区方式。

> **Rust-Flink 说明 / 兼容边界**：版本 1 的 JSON 作业图可描述拓扑、并行度、数值输入、检查点和保存点恢复设置，不能把任意 Rust 闭包传送到另一进程执行。上表用于解释并行调度。要提交可直接运行的原生数值作业图，请使用[本地入门示例](../try-flink/local_installation.md)。

## 任务槽与并行度

**任务槽**（Task Slot）是 TaskManager 向集群提供的调度单位。`taskmanager.numberOfTaskSlots` 决定每个工作进程注册多少个槽。并行度描述一个顶点需要多少个并行子任务。给集群增加任务槽能提供更多可用容量，已经写定的作业并行度仍由作业计划决定。

在同一个槽共享组内，不同顶点的相同编号子任务可以共享槽。以上表为例，三个顶点都在同一组时，所需槽数是组内最大并行度 2。若把写入顶点放入单独的共享组，还要为它另外准备一个槽。多个共享组的槽数需求要分别计算，再相加。

槽数也不等于独占的处理器核心数。一个工作进程内的多个任务共享主机的处理器、网络和磁盘资源。增加槽数前应先观察资源余量。

> **Rust-Flink 说明 / 兼容边界**：`jobmanager.memory.process.size` 与 `taskmanager.memory.process.size`（最小均为 `64 MiB`）在直接启动 Standalone 原生进程时默认均为 `1024m`（1024 MiB）；YARN 部署默认分别为 `1024m` 与 `1728m`；Native Kubernetes 部署命令默认分别为 `1600m` 与 `1728m`。TaskManager 按 Apache Flink 2.0.0 内存模型拆分为 `jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap` 与 `taskHeap`，随注册上报并在 `GET /taskmanagers`、`GET /taskmanagers/:id` 的 `hardware` / `memoryConfiguration` 中展示（`GET /jobmanager/config` 与 `GET /jobs/:id/jobmanager/config` 返回生效字节值）。Linux 上的 Standalone 原生进程不使用 `RLIMIT_AS`，每 `500 ms` 采样 `/proc/self/status` 的 `VmRSS`：`85%` 软水位触发告警与背压（JobManager 拒接新作业返回 `HTTP 503`，TaskManager 拒接新任务/槽位，回落后自动恢复），`100%` 硬上限记录诊断日志并受控退出（退出码 `137`）。由于 RSS 护栏仅监控当前单个原生进程，生产环境仍应配合 `cgroup` 或 `systemd` 的 `MemoryMax` 约束整组进程（详见[内存配置总览](../deployment/memory/setup_mem.md)）。

## 在官方 Web UI 核对集群状态

JobManager 在 REST 地址上托管官方 Apache Flink 2.0.0 Web UI。按照本地入门示例启动集群后，在浏览器打开 `http://127.0.0.1:18085/`，先看集群概览，再进入工作节点或作业详情页。也可以在源码根目录执行以下命令。

```bash
curl -fsS http://127.0.0.1:18085/overview
curl -fsS http://127.0.0.1:18085/taskmanagers
./target/release/flink -m 127.0.0.1:18085 list
```

![Web UI 中两个工作节点的可用任务槽总数与集群作业状态](../assets/screenshots/standalone_webui_overview.png)

本地示例启动一个提供四个槽的工作进程。空闲时，`taskmanagers` 应为 1，`slots-total` 和 `slots-available` 都应为 4。若作业已结束，槽会归还，作业仍可出现在已结束列表中。要了解窗口进度和故障恢复，可以进一步查看作业的子任务及检查点信息。

> **Rust-Flink 说明 / 兼容边界**：官方界面的静态资源由 Rust 进程提供，无需 JDK。若没有找到包含 `index.html` 的前端目录，JobManager 会显示简版监控页。可在启动前用 `FLINK_WEB_UI_DIR` 指定完整的静态资源目录。界面中的组件日志可能只显示活动摘要，排查进程崩溃时还应检查主机日志。

## 存量 Java 作业怎样执行

> **Rust-Flink 说明 / 兼容边界**：Standalone、YARN 和 Kubernetes 上的原生运行时、Rust 作业、原生 SQL 及 Web UI 均不依赖 JDK。直接预览或运行存量 Apache Flink 2.0.0 Java JAR 时，提取执行计划及运行用户代码的节点需要 **JDK 17+**、桥接包和 Flink 2.0.0 运行时类库。

从命令行提交 JAR 或在 Web UI 中预览计划时，系统通过独立进程提取作业图，并逐个算子判断执行方式。一个作业中可以同时存在两条执行路径。

| 算子 | 执行位置 |
| --- | --- |
| 可由原生引擎处理的内置数据源、输出端和内置计算 | 在 Rust 运行时中执行，无需为这些算子常驻额外的 JVM 工作进程 |
| 需要执行用户 Java 字节码的算子，例如自定义映射、按键处理函数或 SQL 中的 Java 用户自定义函数 | 按并行子任务需要启动独立的 JVM 工作进程（JVM Worker），通过进程间通信交换记录和状态请求 |

进程隔离把用户代码的异常限制在独立的进程中。工作进程失败仍可能导致任务重试，JobManager 可通过 `jvm.worker.max-restarts` 限制自动重启次数。Java 算子使用的键控值状态由 Rust 状态后端管理，作业也可从保存点冷恢复。迁移涉及定时器、侧输出、广播状态或普通 Java 对象的作业时，应逐项核对恢复前后的输出。

> **Rust-Flink 说明 / 兼容边界**：拉起进程外 Java 算子进程（`JvmOperatorWorkerMain`）时，系统自动透传 `-Xms` 与 `-Xmx`（且保证 `-Xms <= -Xmx`）：可选的 `jvm.worker.memory.max` 取值范围为 `32 MiB` 至 `75% * taskmanager.memory.process.size`，未配置时按 TaskManager 的 `taskHeap` 预算安全推导。子进程堆与非堆开销不计入宿主原生进程自身的 `VmRSS`，请将并发子进程一并纳入控制组总预算。此外，集群调度步进延迟 `execution.step-delay-ms` 默认为 `0`（无人工节流，优先级为作业提交参数 `step_delay_ms` / `-Djob.step-delay-ms` > 集群配置 `execution.step-delay-ms` > 默认 `0`）。

## 集群生命周期和故障恢复

**会话集群**可以接收多次提交。一个作业结束后，其他作业仍可使用释放的资源。**应用集群**随指定的作业图启动，适合希望独立管理资源和生命周期的作业。选择部署方式时，要考虑多个作业能否共享资源，以及一个工作节点故障会影响哪些作业。

TaskManager 心跳超时后，资源管理器将其移出可用节点。重新调度需要足够的可用槽位，恢复计算进度则依赖[已完成的检查点](stateful-stream-processing.md)。两者缺一，都可能使作业无法从预期的位置继续运行。

要在 JobManager 故障后自动切换到备用节点，可以为独立集群配置基于文件系统的高可用服务。主备 JobManager 通过共享存储选主并保存作业信息，TaskManager 使用同一共享目录发现新的主节点。该存储需要支持排他文件锁、原子重命名和持久化刷盘。上线前应分别演练工作节点失联和主节点切换，核对新主节点是否能读取作业图与检查点。

> **Rust-Flink 说明 / 兼容边界**：单机多进程的主备切换和状态恢复已有验证。跨物理机网络分区引起的双主风险、数十节点规模的集群、真实 Kerberos KDC 认证环境，以及 Apache Pulsar 服务端事务协调器，尚未完成大规模生产环境验证。请在目标基础设施上验证故障切换、权限和外部写入的一致性。

接下来可按[容错与状态恢复实战](../learn-flink/fault_tolerance.md)观察任务失败和恢复，也可查看[独立集群部署](../deployment/resource-providers/standalone.md)与[内存配置](../deployment/memory/setup_mem.md)。
