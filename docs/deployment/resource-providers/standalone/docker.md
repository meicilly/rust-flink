# 容器与 Docker 集群入口

[`flink-container`](../../../../crates/flink-container/src/main.rs) 是 Rust-Flink 的 Standalone 集群进程入口。它读取配置，按 `ExecutionMode` 启动会话集群（Session）或应用集群（Application），同时提供 TCP RPC 控制面、Web UI 和 REST API v1。进程启动后直接提供服务，无需传入 `--serve`。

> **适用范围**　M5-Step1 已签收。与 Apache Flink 2.0.0 Docker 部署对应的能力包括两种集群入口、进程配置、存活与就绪检查以及关闭流程。`flink-container` 提供 Rust 二进制文件和库接口。镜像打包、端口发布、卷挂载和容器编排由部署方负责。当前应用模式运行单个并行计数作业，不能用该入口运行任意 JAR、PyFlink 程序或作业图。

## 启动集群

下列示例在工作区根目录使用已经构建的 `target/debug/flink-container`。在自己的镜像中，请将命令中的路径替换为镜像内该二进制文件的路径。两个示例使用相同的默认端口，分别运行即可。

### 会话模式

```bash
target/debug/flink-container --mode session --task-slots 2
```

会话模式默认等待外部 TaskManager 注册。示例中的 `--task-slots 2` 让入口启动一个带两个任务槽的本地执行器。看到 `Standalone cluster ready` 日志后，在另一个终端查询集群概况和作业列表。

```bash
curl http://127.0.0.1:8081/overview
curl http://127.0.0.1:8081/jobs
```

浏览器访问 `http://127.0.0.1:8081/` 可打开 Web UI。可通过 [Rust 客户端提交并行计数作业](overview.md#提交并行计数作业)。会话集群在作业结束后继续运行，按 `Ctrl-C` 可关闭集群。

### 应用模式

```bash
target/debug/flink-container --mode application \
  --job-name "Standalone counter" --parallelism 2 \
  --target-count 10 --step-delay-ms 0
```

入口创建作业图，启动本地 TaskManager 并提交作业。未指定 `task_slots` 时，槽数等于作业并行度。每个子任务独立累加从 1 到目标值的整数。本例中两个子任务的结果均为 55。提交时需要足够的空闲槽位，显式指定的槽数过少会导致启动失败。

默认情况下，作业到达终态后集群自动关闭。若要在完成后查看作业详情，可增加 `--shutdown-on-job-finish=false`。此时应用入口继续提供 RPC 和 REST 服务，直到收到关闭请求。

## 配置集群

### 加载顺序

[`EntryPointConfig`](../../../../crates/flink-container/src/config.rs) 将以下来源按优先级从低到高合并。对相同配置键，后写入的值覆盖先前的值。

1. `EntryPointConfig::default()` 提供未配置字段的默认值。
2. 读取选中的一个 TOML 文件。可以用 `FLINK_CONFIG_FILE` 指定文件，或用 `FLINK_CONF_DIR` 指定包含 `flink.toml` 的目录。两者同时存在时优先使用文件。命令行中的文件或目录选项优先于环境变量，多个选项以最后一个为准。未选择文件时从空配置开始。
3. 应用已识别的 `FLINK_*` 环境变量。除文件选择变量外，解析器移除 `FLINK_` 前缀，将其余部分转为小写并将下划线替换为连字符，再查找对应选项。未识别的环境变量会被忽略。
4. 按出现顺序应用 CLI 选项和 `-Dkey=value`，再解析字段并校验。未知的普通 CLI 选项会报错。`-D` 要求键非空，只保留 `EntryPointConfig` 实际读取的字段。

例如，将以下内容保存为 `flink.toml`。

```toml
execution.mode = "session"
jobmanager.rpc.port = 6123
rest.port = 8081
taskmanager.numberOfTaskSlots = 2
```

以下命令使用文件指定的会话模式和槽数，RPC 端口由系统分配，REST 最终监听 `127.0.0.1:18081`。

```bash
FLINK_REST_PORT=8089 target/debug/flink-container \
  --config flink.toml --rpc-port 0 -Drest.port=18081
```

Rust 程序可用 `from_env()` 读取进程环境，用 `from_args(args)` 同时读取环境和参数，参数序列不含可执行文件名。`from_sources(env, args)` 接收显式环境键值对和参数，适合测试。`from_configuration(&Configuration)` 直接解析已有配置。手动构造配置后可调用 `validate()`，启动服务时也会校验。

### 配置文件与地址选项

| 环境变量 | 命令行选项 | 说明 |
| --- | --- | --- |
| `FLINK_CONFIG_FILE` | `--config`、`--config-file` | 指定 TOML 文件。 |
| `FLINK_CONF_DIR` | `--config-dir`、`--configDir`、`-c` | 从指定目录读取 `flink.toml`。 |
| 无 | `--rpc-addr` | 以 `IP:端口` 同时设置 `jobmanager.rpc.address` 和 `jobmanager.rpc.port`。 |
| 无 | `--rest-addr` | 以 `IP:端口` 同时设置 `rest.bind-address` 和 `rest.port`。 |
| 无 | `-Dkey=value` | 按原始配置键覆盖单个值，例如 `-Dparallelism.default=2`。 |

两个组合地址选项按 `SocketAddr` 解析，例如 `127.0.0.1:0` 或 `[::1]:8081`。使用主机名时，请分别设置主机和端口。默认地址为回环地址。若要通过容器发布的端口访问 Web UI，可在容器内指定 `--rest-addr 0.0.0.0:8081`，并在容器运行环境中发布该端口。

### 配置项、环境变量与 CLI 对照

下表列出所有字段及其别名。普通选项支持 `--选项 值` 和 `--选项=值`。两个布尔选项后没有值或紧跟另一个选项时，按 `true` 处理。需要关闭时请显式传入 `false`。

| TOML 键 | 字段与类型 | 默认值 | 环境变量 | 命令行选项 |
| --- | --- | --- | --- | --- |
| `execution.mode` | `execution_mode: ExecutionMode` | `session` | `FLINK_EXECUTION_MODE`、`FLINK_MODE` | `--execution-mode`、`--mode` |
| `jobmanager.rpc.address` | `jobmanager_rpc_address: String` | `127.0.0.1` | `FLINK_JOBMANAGER_RPC_ADDRESS`、`FLINK_RPC_ADDRESS` | `--jobmanager-rpc-address`、`--rpc-address` |
| `jobmanager.rpc.port` | `jobmanager_rpc_port: u16` | `6123` | `FLINK_JOBMANAGER_RPC_PORT`、`FLINK_RPC_PORT` | `--jobmanager-rpc-port`、`--rpc-port` |
| `rest.bind-address` | `rest_bind_address: String` | `127.0.0.1` | `FLINK_REST_BIND_ADDRESS` | `--rest-bind-address` |
| `rest.port` | `rest_port: u16` | `8081` | `FLINK_REST_PORT` | `--rest-port` |
| `taskmanager.numberOfTaskSlots` | `task_slots: Option<u32>` | `None` | `FLINK_TASK_SLOTS`、`FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS` | `--task-slots`、`--taskmanager-number-of-task-slots` |
| `job.id` | `job_id: Option<JobID>` | `None` | `FLINK_JOB_ID` | `--job-id`、`-jid` |
| `job.name` | `job_name: String` | `Standalone counter` | `FLINK_JOB_NAME` | `--job-name` |
| `parallelism.default` | `parallelism: u32` | `1` | `FLINK_PARALLELISM` | `--parallelism`、`-p` |
| `job.target-count` | `target_count: u64` | `100000` | `FLINK_TARGET_COUNT` | `--target-count` |
| `job.step-delay-ms` | `step_delay_ms: u64` | `10` ms | `FLINK_STEP_DELAY_MS` | `--step-delay-ms` |
| `execution.state-recovery.path` | `restore_savepoint_path: Option<PathBuf>` | `None` | `FLINK_SAVEPOINT_PATH`、`FLINK_RESTORE_SAVEPOINT_PATH` | `--savepoint-path`、`--restore-savepoint-path`、`--fromSavepoint`、`-s` |
| `execution.state-recovery.ignore-unclaimed-state` | `allow_non_restored_state: bool` | `false` | `FLINK_ALLOW_NON_RESTORED_STATE` | `--allow-non-restored-state`、`--allowNonRestoredState`、`-n` |
| `application.shutdown-on-job-finish` | `shutdown_on_job_finish: bool` | `true` | `FLINK_SHUTDOWN_ON_JOB_FINISH` | `--shutdown-on-job-finish` |

字段解析时优先查找表中的主键。主键缺失时，`rest.bind-address`、`job.id` 和两个恢复选项分别回退到 `rest.address`、`$internal.pipeline.job-id`、`execution.savepoint.path` 和 `execution.savepoint.ignore-unclaimed-state`。[日志初始化](../../../../crates/rh-common-telemetry/src/lib.rs)单独读取 `RUST_LOG`，缺省过滤级别为 `info`。

### 取值与恢复限制

- 模式名不区分大小写。`session` 和 `standalone-session` 选择会话模式，`application`、`standalone-application` 和 `job` 选择应用模式。
- 主机名不能为空，不能含空白字符、`/` 或 NUL。含冒号的单独主机字段须为有效的 IPv6 地址。端口范围为 `0..=65535`，0 表示由系统分配。显式指定的任务槽数须大于 0。
- 作业 ID 为 32 位十六进制字符串。应用入口自动构图时，若未指定 ID，则生成新 ID。作业名不得为空白或含 NUL。并行度范围为 `1..=32768`。目标值和步进间隔可为 0，计数总和必须能用 `u64` 表示。
- 恢复路径须为非空的本地[保存点目录](../../../ops/state/savepoints.md)或 `file:///` URI，不能含 NUL。应用入口按算子 ID 匹配状态。`-n` 允许跳过无法映射的旧状态，仍会拒绝不兼容的已匹配状态或不存在的保存点。会话入口不会自动提交或恢复作业。

## 在 Rust 程序中管理集群

[两个入口](../../../../crates/flink-container/src/lib.rs)都使用 [`StandaloneRpcCluster`](../../../../crates/flink-cluster/src/standalone.rs) 在同一个 TCP RPC 服务上启动 ResourceManager 和 JobMaster，通过带令牌校验的客户端访问控制面。心跳超时为 3 秒，本地 TaskManager 每 250 ms 发送一次心跳。应用模式在启动本地执行器后提交作业。[服务启动流程](../../../../crates/flink-container/src/services.rs)最后通过 `DistributedBackend` 绑定 `WebMonitorServer`，提供 [REST API v1](../../cli.md#rest-api-v1)。后续启动步骤出错时，入口会关闭已启动的 RPC 集群。

### 两种模式共用的 API

`StandaloneSessionClusterEntryPoint` 和 `StandaloneApplicationClusterEntryPoint` 均提供以下方法。异步方法须在 Tokio 运行时中等待完成。

| 方法 | 返回值 | 用途 |
| --- | --- | --- |
| `async start(config: EntryPointConfig)` | `Result<Self>` | 启动所选类型的集群。可执行文件根据 `execution_mode` 选择类型。 |
| `rpc_addr(&self)` | `SocketAddr` | 返回实际绑定的 RPC 地址。 |
| `rest_addr(&self)` | `SocketAddr` | 返回实际绑定的 WebMonitor 地址。 |
| `client(&self)` | `&DistributedClusterClient` | 获取控制面客户端，可查询集群、管理计数作业和触发快照。 |
| `async health_probe(&self)` | `bool` | 检查监督任务、REST 和 RPC 是否可用。 |
| `async readiness_probe(&self)` | `bool` | 按部署模式检查就绪状态。 |
| `async shutdown(&mut self)` | `Result<ApplicationStatus>` | 发送停止信号并等待终止。重复调用返回已记录的退出状态。 |
| `async wait_for_termination(&mut self)` | `Result<ApplicationStatus>` | 只等待集群终止，不主动请求停止。 |
| `async run_until_stopped(&mut self)` | `Result<ApplicationStatus>` | 等待集群终止或进程关闭信号。收到信号时调用 `shutdown`。 |

### 应用模式专用的 API

`StandaloneJobClusterEntryPoint` 是 `StandaloneApplicationClusterEntryPoint` 的类型别名。

| 方法 | 返回值 | 用途 |
| --- | --- | --- |
| `async start_with_job_graph(config: EntryPointConfig, graph: JobGraph)` | `Result<Self>` | 绑定传入的作业图。图决定 ID、名称和并行度，配置继续提供计数目标、步进间隔和恢复选项。 |
| `job_id(&self)` | `JobID` | 返回绑定的作业 ID。 |
| `async job_status(&self)` | `Result<JobStatus>` | 优先读取已记录的终态，否则通过 RPC 查询。 |
| `async wait_for_job(&self)` | `Result<DistributedJobReport>` | 等待作业终态报告。自动关闭后仍可读取。若集群停止前没有报告，则返回错误。 |

[分布式应用](../../../../crates/flink-runtime-control/src/distributed.rs)要求作业图只含一个没有输入边和输出结果的并行计数顶点，且最多有一个算子 ID。配置中的 `job.id` 若与图中的 ID 冲突，启动会失败。作业监控任务每次查询未发现终态时等待 50 ms 再查。关闭自动退出后，`wait_for_job()` 仍可返回，`wait_for_termination()` 会继续等待集群关闭。

## 存活探针与就绪探针

`health_probe()` 和 `readiness_probe()` 是 Rust 异步方法。WebMonitor 没有单独注册 `/health` 或 `/ready` 路由。

存活检查首先确认监督任务尚未结束，随后在 2 秒的总超时内请求 `GET /overview`，检查 HTTP 状态码为 200 且响应体能解析为 `ClusterOverview`，再调用 RPC 的 `cluster_overview()`。HTTP 响应读取上限为 64 KiB。任一步骤失败或超时都会返回 `false`。

| 集群状态 | `health_probe()` | `readiness_probe()` |
| --- | --- | --- |
| 会话服务可用，尚无 TaskManager 注册 | `true` | `true` |
| 应用服务可用且作业为 `JobStatus::Running` | `true` | `true` |
| 应用作业已结束，关闭了自动退出，服务仍可用 | `true` | `false` |
| 服务已关闭或存活检查失败 | `false` | `false` |

会话模式直接使用存活检查结果。应用模式还要求 `job_status()` 查询成功且作业处于运行状态。仅从容器外部访问 `/overview` 无法覆盖应用就绪检查的全部条件。

## 停止集群与退出码

`run_until_stopped()` 响应 `Ctrl-C`，在 Unix 上也响应 `SIGTERM`。丢弃入口句柄同样会通知监督任务停止。需要确认清理完成时，请等待 `shutdown()` 返回。关闭时先处理已受理的 REST 操作并关闭 WebMonitor，再关闭 RPC 集群。

会话集群正常关闭时返回 `Succeeded`。主动停止仍在运行的应用时，监控任务调用原生 `cancel_job` RPC，确认作业终态并保存报告。取消成功后作业为 `JobStatus::Canceled`，释放任务槽（Slot），不会生成保存点。如果作业恰好已自然结束，以查询到的终态为准。

| `JobStatus` | `ApplicationStatus` | `process_exit_code()` 返回的 `i32` |
| --- | --- | --- |
| `Finished` | `Succeeded` | `0` |
| `Canceled` | `Canceled` | `0` |
| `Failed` | `Failed` | `1443` |
| 其他状态 | `Unknown` | `1445` |

可执行文件将返回值传给 `std::process::exit`。加载配置、启动或运行出错时，进程向标准错误写入以 `flink-container:` 开头的消息，并按 `Failed` 退出。

## 验证

M5-Step1 的[入口测试](../../../../crates/flink-container/src/tests.rs)覆盖配置优先级、端口绑定、探针、原生取消、自动关闭和保存点恢复。[Unix 进程测试](../../../../crates/flink-container/tests/process.rs)还检查真实二进制文件对 `SIGTERM` 的响应。在工作区根目录运行以下命令可单独验证该 crate。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-container
```

要分别启动 JobManager 和 TaskManager 进程，请参阅 [Standalone 集群部署](overview.md)。有关另外两种资源管理方式，请参阅 [Native Kubernetes 部署](../native_kubernetes.md)和 [YARN 部署](../yarn.md)。
