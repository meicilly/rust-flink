# 命令行接口（CLI）与 REST API

使用 `flink` 命令行接口可以部署 [YARN](resource-providers/yarn.md) 和 [Native Kubernetes](resource-providers/native_kubernetes.md) 集群，向会话集群提交 JobGraph、列出作业、创建[保存点](../ops/state/savepoints.md)和取消作业。Rust 程序可以直接使用 `RestClusterClient` 提交作业和查询集群概况、作业详情及检查点统计。

要导出配置项、连接器和格式索引，或检查仓库文档是否与源码一致，请使用独立的 [`flink-docs` 命令](#flink-docs-文档生成与零漂移校验)。

> **M10 全量里程碑已正式签收。** [`flink run`](#提交作业) 可以向已有会话提交作业，也可以在 YARN 或 Kubernetes 上部署并运行作业。应用入口可以从 JSON 文件加载自定义作业图，会话入口可以通过 REST 接收同一格式的作业图。当前执行范围见 [JobGraph 格式与执行限制](#jobgraph-格式与执行限制)。

## 选择服务端

常驻 `flink-jobmanager` 和 [`flink-container`](resource-providers/standalone/docker.md) 都通过 [`WebMonitorServer`](../../crates/flink-runtime-web/src/server.rs) 提供 [REST API v1](#rest-api-v1) 和[嵌入式 Web UI](../ops/debugging/web_ui.md)。默认 REST 地址为 `127.0.0.1:8081`。两种入口都支持 `list`、`savepoint` 和 `cancel`。

- **提交到已有会话**　启动 `flink-jobmanager --serve` 并注册 TaskManager，或使用会话模式的 `flink-container`、[`flink-yarn-am`](resource-providers/yarn.md#原生-applicationmaster-入口)。执行 [`flink run`](#提交作业) 时指定会话的 REST 地址。作业结束后，会话仍可接收作业。
- **启动单个应用**　通过 [`flink-container` 加载作业图](#启动单个应用)，或使用[应用部署命令](#部署集群)。应用入口绑定一个作业图，不接受第二次提交。

`flink-cluster` [直接依赖 `flink-runtime-web`](../../crates/flink-cluster/Cargo.toml)。[JobManager 入口](../../crates/flink-cluster/src/lib.rs)通过 [`StandaloneRpcCluster::bind_rest`](../../crates/flink-cluster/src/standalone.rs) 启动 [`RestServer`](../../crates/flink-cluster/src/rest.rs)。会话服务单独处理 `POST /jobs` 和 `POST /v1/jobs`，其他请求交给 Web 监控服务。执行 [`flink cancel`](#取消作业) 时，`DistributedBackend` 调用原生 `cancel_job` RPC，作业进入 `JobStatus::Canceled` 并释放任务槽（Slot）。

| 操作 | 服务端调用 | 计数作业成功执行该操作后的状态 |
| --- | --- | --- |
| `flink savepoint` | `trigger_savepoint` | `RUNNING`，生成保存点 |
| `flink savepoint --cancel` | `stop_with_savepoint` | `FINISHED`，生成保存点 |
| `flink cancel` | `cancel_job` | `CANCELED`，不生成保存点 |

如果使用早期版本，M4-Step1 的常驻 JobManager 仅支持 `GET /overview`、`GET /jobs` 和 `POST /jobs/:id/savepoints`。M4-Step2 接入 REST API v1 与 Web UI，M5-Step1 完成[原生取消](#取消请求)与槽位回收。

## 构建与运行

在工作区根目录构建 [`flink` 可执行文件](../../crates/flink-clients/src/bin/flink.rs)和下文使用的集群入口，然后查看帮助。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins
target/debug/flink --help
target/debug/flink yarn-application --help
```

按照 [Standalone 集群部署](resource-providers/standalone/overview.md)启动常驻 JobManager 后，可以直接运行编译好的程序，也可以通过 Cargo 运行。以下两条命令都查询默认地址上的作业列表。

```bash
target/debug/flink list
cargo +1.85.1-x86_64-unknown-linux-gnu run -p flink-clients --bin flink -- list
```

### 全局选项

```text
flink [-m <host:port>] <command> [options]
```

| 选项 | 说明 |
| --- | --- |
| `-m`、`--jobmanager`、`--rest-endpoint` | 指定 JobManager 的 REST 地址，接受 `host:port` 或 HTTP URL。作业命令默认使用 `127.0.0.1:8081`。地址可放在子命令前或后。请使用 REST 端口，默认的 `6123` 用于 RPC。部署命令对地址的处理见[部署集群](#部署集群)。 |
| `-h`、`--help` | 显示帮助并退出，不连接服务端。使用 `flink <部署子命令> --help` 查看对应资源提供者的选项。 |

[地址选项](../../crates/flink-clients/src/cli.rs)最多指定一次，长短形式不能同时使用。指定时必须提供有效地址。缺少子命令或必填参数、使用未知子命令、重复指定单值选项或提供多余的位置参数都会导致用法错误。`--cancel` 和 `--drain` 只能用于 `savepoint`，每个选项最多出现一次。

| 退出码 | 含义 | 输出 |
| --- | --- | --- |
| `0` | 命令成功或显示帮助 | 结果或帮助写入标准输出（`stdout`）。 |
| `1` | 命令执行失败 | 标准错误（`stderr`）包含错误信息，例如读取作业图、部署集群、连接服务端或解析响应失败。 |
| `2` | 命令用法错误 | 标准错误包含错误信息和用法帮助。 |

用法错误通常发生在输出结果之前，标准错误以 `flink: ` 开头。例如，省略 `savepoint` 的作业 ID 时，第一行为 `flink: Missing job ID`。`flink run` 会实时输出提交和运行进度，后续执行失败时，已写入标准输出的内容仍会保留。

## 管理作业

使用 `run` 提交作业，使用 `list`、`savepoint` 和 `cancel` 管理作业。CLI 没有单独的 `stop` 或 `info` 子命令。Rust 程序仍可通过 [`DistributedClusterClient::submit_job`](resource-providers/standalone/overview.md#提交并行计数作业) 提交并行计数作业。

### 提交作业

```text
flink run [options] <path>
flink run [options] --job-graph <path>
```

默认情况下，`flink run` 将作业提交到已有会话，并以 **Attached** 模式跟踪运行状态。只需取得提交结果时，添加 `-d` 切换到 **Detached** 模式。要在提交时新建集群，请用 `-t` 选择[部署目标](#选择运行目标)。

将以下内容保存为 `jobgraph.json`。这个示例来自[自定义作业图集成测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)，省略了可自动生成的 `job_id`。源顶点的两个并行子任务分别计算 `2 + 11 = 13` 和 `5 + 3 = 8`。两个分支取这两个分区结果的最小值和最大值，最后相加得到 `21`。

```json
{
  "schema_version": 1,
  "job_name": "分区极值求和",
  "step_delay_ms": 0,
  "vertices": [
    {"id": "in", "name": "输入", "parallelism": 2, "values": [2, 5, 11, 3]},
    {"id": "low", "name": "最小值", "operator": "min"},
    {"id": "high", "name": "最大值", "operator": "max"},
    {"id": "out", "name": "合计", "operator": "sum"}
  ],
  "edges": [
    {"source": "in", "target": "low"},
    {"source": "in", "target": "high"},
    {"source": "low", "target": "out"},
    {"source": "high", "target": "out"}
  ]
}
```

此作业需要两个空闲任务槽。如果还没有会话集群，可在一个终端启动带两个本地槽的会话。

```bash
target/debug/flink-container --mode session --task-slots 2
```

在另一个终端提交作业并查看状态。

```bash
target/debug/flink run --job-graph jobgraph.json --rest-endpoint http://127.0.0.1:8081
target/debug/flink list
```

客户端[读取并预检 JSON](../../crates/flink-clients/src/cli/job_graph.rs)，再通过 [`POST /v1/jobs`](#提交请求) 发送作业图。命令会显示 REST 地址和 `Submitted job <job_id> (<STATUS>)`，其中状态取自提交响应。若提交时仍为 `RUNNING`，随后观察到作业完成，还会输出 `Job <job_id> is FINISHED`。CLI 不打印作业的计算结果。

#### 运行选项

[`flink run` 参数解析器](../../crates/flink-clients/src/cli/run.rs)接受以下选项。带值的普通选项可以用空格或等号分隔，例如 `-p 2` 和 `--parallelism=2`。选项可以放在作业图路径之前或之后。

| 选项 | 说明 |
| --- | --- |
| `--job-graph <path>` 或位置参数 `<path>` | 指定客户端本地文件或目录，也接受 `file://` 路径。必须且只能提供一个路径。 |
| `-p <n>`、`--parallelism <n>` | 覆盖作业图的默认并行度，取值为 1 到 32768。未指定并行度或并行度为 `null` 的顶点继承新值，显式指定的顶点并行度保持不变。 |
| `-s <path>`、`--fromSavepoint <path>`、`--from-savepoint <path>` | 从保存点恢复，覆盖图中的 `restore_savepoint_path` 及其别名 `savepoint_path`、`from_savepoint`。 |
| `-n`、`--allowNonRestoredState`、`--allow-non-restored-state` | 允许跳过保存点中无法映射到当前作业的状态。合并选项、配置和作业图后必须有恢复路径。 |
| `-d`、`--detached` | 提交成功后返回，不轮询作业状态或日志。省略时使用 Attached 模式。 |
| `-Dkey=value`、`-D key=value`、`--config key=value` | 设置动态配置，可重复，同一键取最后一次的值。按第一个 `=` 切分，后续的 `=` 属于值。 |
| `-m <地址>`、`--jobmanager <地址>`、`--rest-endpoint <地址>` | 指定 Flink REST 地址，可使用 `host:port` 或带路径前缀的 HTTP URL。地址格式见 [Rust REST 客户端](#rust-rest-客户端)。 |
| `-t <目标>`、`--target <目标>` | 选择已有 REST 会话或新建 YARN、Kubernetes 集群。默认使用 `remote`。 |

除动态配置外，同一选项最多出现一次，长短别名也不能重复。`-d` 和 `-n` 是无值开关，不能写成 `--detached=true` 或 `--allowNonRestoredState=false`。选项值不能为空或含控制字符，配置键不能包含空白字符。未知选项、缺少参数、并行度越界以及同时使用位置路径与 `--job-graph` 都是用法错误。

#### 作业包与配置优先级

[`JobGraphPackage::load`](../../crates/flink-clients/src/cli/job_graph.rs) 支持以下三种输入。客户端在内存中合并配置并校验生效后的图，保留原始文件。

- 单个[版本 1 JobGraph 文件](#jobgraph-格式与执行限制)，如上面的 `jobgraph.json`。
- 包含 `job_graph` 和可选 `configuration` 的 JSON 对象，也接受别名 `jobGraph` 和 `config`。`job_graph` 的值是完整的版本 1 图对象。
- 含有 `jobgraph.json` 的目录。同目录可放置 `config.json`，内容为扁平的配置对象。配置值只接受字符串、数字和布尔值。

同一配置键按目录中的 `config.json`、作业包内的配置、命令行动态配置的顺序覆盖。随后，`-p`、`-s`、`-n` 分别优先于 `parallelism.default`、`execution.state-recovery.path`、`execution.state-recovery.ignore-unclaimed-state`，与它们在命令行中的顺序无关。`execution.attached` 始终由是否指定 `-d` 决定。合并后的配置中不能再通过 `application.job-graph-file` 或 `application.job-graph-json` 指定另一个图。

例如，下面的命令把默认并行度设为 1。即使 `-Dparallelism.default=2` 写在 `-p 1` 后面，显式设为 2 的输入顶点仍使用两个子任务，其余三个顶点各使用一个子任务。

```bash
target/debug/flink run -m 127.0.0.1:8081 -p 1 \
  -Dparallelism.default=2 -D job.name=extrema \
  --config client.poll-interval-ms=500 jobgraph.json
```

`job.name`（备选 `pipeline.name`）、`job.id`（备选 `$internal.pipeline.job-id`）、`job.target-count` 和 `job.step-delay-ms` 分别写入图的 `job_name`、`job_id`、`target_count` 和 `step_delay_ms`。REST 提交时，客户端将过滤后的配置作为 `X-Flink-Configuration` 请求头发送，供支持该头的代理使用。`client.` 开头的键，以及名称中含 `token`、`password`、`secret`、`keytab` 或 `credential` 的键会被过滤。原生会话执行器只应用写入图中的设置。

#### 从保存点恢复

将 `SAVEPOINT` 设为[创建保存点](#创建保存点)时返回的实际目录。恢复目录必须能由 JobManager 通过本地路径或 `file:///` URI 访问。`-s` 指向服务端可读的保存点，`--job-graph` 指向客户端读取的作业文件。

```bash
target/debug/flink run -d -s "$SAVEPOINT" --job-graph jobgraph.json
```

会话恢复时会[匹配源算子的状态](../../crates/flink-cluster/src/savepoint_restore_settings.rs)，优先查找图中显式指定的源算子 ID，再尝试由原作业 ID 生成的算子 ID。默认拒绝无法映射的状态并报告 `savepoint contains unmapped operator state`。确认这些状态可以丢弃后，可添加 `-n`。若恢复路径已经写在图或配置中，无需再传 `-s`。只有 `-n` 而没有任何恢复路径时，作业包校验失败，客户端不会提交作业。

#### 选择运行目标

`-t` 和 `-Dexecution.target=...` 都可以选择目标。两者同时出现时，值必须完全相同，即使两个名称指向同一类会话也不能混用。客户端在读取作业包前选择目标，因此仅在包内设置 `execution.target` 不会触发集群部署。

| `--target` 的值 | 客户端如何运行作业 |
| --- | --- |
| `remote`（默认）、`rest`、`standalone`、`standalone-session` | 直接向已有会话发送一次 `POST /v1/jobs`。优先使用 `-m`，否则使用 `rest.address` 和 `rest.port`，缺省值分别为 `127.0.0.1` 和 `8081`。 |
| `yarn-session`、`kubernetes-session` | 先部署新会话，通过 `GET /overview` 等待会话就绪，再通过 REST 提交一次作业图。即使指定 `-d`，也会等待会话就绪和提交响应。 |
| `yarn-application`、`kubernetes-application` | 部署前确定作业 ID，未指定时自动生成。将已校验的图随应用一起部署，由应用入口启动作业。客户端输出 `Submitted job <job_id>`，不会再次向 REST 提交。 |

新建集群时，CLI 显示集群 ID 和部署返回的 REST 地址。显式指定 `-m` 会覆盖后续提交或跟踪使用的地址，仍会创建集群。要复用已部署的 YARN 或 Kubernetes 会话，使用 `-t remote -m <会话地址>`。连接 RM 或 Kubernetes API Server 所需的选项见[资源提供者选项](#资源提供者选项)。

以下命令会实际创建资源。按 [YARN](resource-providers/yarn.md#准备工作) 或 [Native Kubernetes](resource-providers/native_kubernetes.md#准备工作) 的说明准备环境，再选择一种运行方式。示例中的 Shell 变量 `RM_URL`、`STAGING_DIR` 和 `IMAGE` 分别代表 RM 地址、集群可访问的暂存目录和包含原生入口的镜像。

```bash
target/debug/flink run -t yarn-session --rm-endpoint "$RM_URL" \
  --staging-dir "$STAGING_DIR" --taskmanager-slots 2 jobgraph.json

target/debug/flink run -t yarn-application -d --rm-endpoint "$RM_URL" \
  --staging-dir "$STAGING_DIR" --taskmanager-slots 2 --job-graph jobgraph.json

target/debug/flink run -t kubernetes-session --namespace analytics \
  --image "$IMAGE" --taskmanager-slots 2 jobgraph.json

target/debug/flink run -t kubernetes-application --namespace analytics \
  --image "$IMAGE" --job-graph jobgraph.json
```

[YARN 部署器](../../crates/flink-clients/src/deployment/yarn_cluster_deployer.rs)随原生程序暂存应用图，优先使用 RM 报告中可用的跟踪地址。短作业可能在首次轮询前就已结束并关闭 [AM 的 REST 服务](../../crates/flink-cluster/src/yarn_session_entrypoint.rs)，此时可查看 RM 应用报告。[Kubernetes 部署器](../../crates/flink-clients/src/deployment/kubernetes_cluster_deployer.rs)将应用图写入 ConfigMap，只读挂载到 `/opt/flink/conf/jobgraph.json`。序列化后的应用图必须小于 1 MiB。客户端需要能够访问返回的 REST 地址才能提交会话作业或跟踪状态。

资源提供者的命名选项须与所选目标匹配。例如，`--queue` 只适用于 YARN，`--namespace` 只适用于 Kubernetes。解析这些部署参数时，同名配置键优先于资源提供者的命名选项。`flink run` 不接受 `--dry-run` 或 `--output`。如需离线检查部署计划，使用下文的[独立部署子命令](#部署集群)。

#### Attached 与 Detached 模式

[`flink` 可执行文件](../../crates/flink-clients/src/bin/flink.rs)通过 `run_cli_streaming` 实时打印进度。默认的 Attached 模式使用[作业监控逻辑](../../crates/flink-clients/src/cli/monitor.rs)跟踪同一个作业 ID。

1. 如果提交响应已包含全局终态，直接处理该结果。否则请求 `GET /jobs/:jobid`，读取 `state`（也接受 `status`）。客户端以提交响应中的状态为初值，在状态变化时打印 `Job <job_id> is <STATUS>`。应用部署时没有初值，因此首次读取到的状态也会打印。若响应携带其他作业的 ID，跟踪失败。
2. 优先读取详情中的 `logs` 或 `events`。缺少这些字段时尝试 `GET /jobs/:jobid/logs`。客户端只输出上次快照之后新增的内容，日志轮换后输出新快照。该接口返回 `404`、`405` 或 `501` 后，本次跟踪不再请求它。读取可选日志失败不影响作业结果。
3. `FINISHED` 对应退出码 `0`。`FAILED` 和 `CANCELED` 对应退出码 `1`，客户端尝试从 `GET /jobs/:jobid/exceptions` 获取原因，无法取得时使用详情中的失败信息、作业名或通用提示。`SUSPENDED` 在 `list` 中归入已结束作业，但不属于[全局终态](../../crates/flink-runtime-control/src/graph.rs)，跟踪会继续。

当前[嵌入式监控服务](../ops/debugging/web_ui.md#rest-端点)对 `GET /jobs/:jobid/logs` 返回 `404`，对已知作业的 `GET /jobs/:jobid/exceptions` 返回空异常历史。CLI 会按上述顺序从作业详情中查找失败原因或作业名。需要查看组件日志时，请使用 [Web UI 的日志页](../ops/debugging/web_ui.md#日志)。CLI 不会将组件日志自动当作作业日志输出。

| 动态配置键，按查找顺序排列 | 默认值与作用 |
| --- | --- |
| `client.poll-interval-ms`、`client.poll-interval`、`client.polling-interval` | 默认 1 秒。控制相邻两次轮询或就绪重试之间的等待时间。 |
| `client.timeout-ms`、`client.timeout`、`client.poll-timeout-ms` | 默认不限制等待作业完成的总时间。等待新会话就绪或首次读取绑定应用详情时，默认各有 60 秒的就绪等待上限。 |

每行采用最先找到的键。取值为正整数，可带 `ms`、`s` 或 `min`，无单位时按毫秒计算。例如，下面的命令每隔 500 毫秒轮询一次，最多跟踪作业 2 分钟。

```bash
target/debug/flink run -Dclient.poll-interval-ms=500 -Dclient.timeout=2min jobgraph.json
```

设置超时后，该值也用于就绪等待。就绪检查仅在读取遇到网络或状态错误时重试。跟踪超时会返回退出码 `1`，不会自动取消或重新提交作业。可以通过 [`flink list`](#列出作业) 检查作业是否仍在运行。

**Detached 模式**下，`-d` 使客户端在会话接受作业或应用部署成功后返回。成功退出只能确认已提交或已部署。请保留 REST 地址和作业 ID，以便稍后查询状态、创建保存点或取消作业。

### 启动单个应用

[`flink-container` 应用入口](../../crates/flink-container/src/standalone_application_cluster_entry_point.rs)可以直接读取同一份作业图。请先停止占用默认端口的会话，再任选以下一条命令。

```bash
target/debug/flink-container --mode application --job-graph jobgraph.json
target/debug/flink-container --mode application --job-graph-json "$(cat jobgraph.json)"
```

| 作业图来源 | 命令行选项 | 环境变量 | TOML 配置键 |
| --- | --- | --- | --- |
| 本地文件 | `--job-graph` | `FLINK_JOB_GRAPH_FILE` | `application.job-graph-file` |
| 内联 JSON | `--job-graph-json` | `FLINK_JOB_GRAPH_JSON` | `application.job-graph-json` |

[入口配置](../../crates/flink-container/src/config.rs)按命令行、环境变量、TOML 的顺序选择作业图，同一层只能指定一种来源。提供作业图后默认进入应用模式，显式指定 `--mode session` 会报错。未提供图的应用模式仍保留原有计数作业。应用默认按图所需的槽数启动本地工作节点，作业结束后退出。指定 `--shutdown-on-job-finish=false` 可保留服务供查询。

### JobGraph 格式与执行限制

[`JobGraphLoader`](../../crates/flink-cluster/src/job_graph_loader.rs) 读取版本 1 的 JSON 对象。文件和 REST 请求共用该格式。未知字段、重复的顶点 ID、不存在的边端点、环以及多顶点图中的孤立顶点都会导致校验失败。

| 字段 | 含义 |
| --- | --- |
| `schema_version`、`job_name`、`job_id` | 版本必须为 `1`，作业名不能为空白。作业 ID 可省略，显式指定时使用 32 位十六进制字符串。 |
| `vertices` | 至少一个顶点，每个顶点须有 `id` 和 `name`。符号 ID 用于图内引用，长度为 32 字节的 ID 按十六进制解析。可用 `operator_ids` 指定稳定的算子 ID。 |
| `parallelism`、`max_parallelism`、`slot_sharing_group` | 顶点并行度优先于图的默认并行度，均未配置时默认为 1。并行度范围为 1–32768，顶点最大并行度不能小于实际并行度。每个槽共享组所需的槽数等于组内各顶点实际并行度的最大值，各组所需槽数之和不能超过 32768。 |
| `values`、`operator` | 只有源顶点可以指定 `values`，元素为 `u64`，按下标对并行度取余分配。未指定时使用计数源，可设置 `target_count`。顶点支持 `sum`（默认）、`min`、`max`、`count`。 |
| `step_delay_ms` | 作业图顶层的可选字段，指定源执行相邻两步的等待毫秒数。`POST /v1/jobs` 省略此字段时使用 JobManager 的 [`execution.step-delay-ms`](config.md#作业执行延迟)，默认为 `0`。显式指定 `0` 可关闭集群配置的延迟。 |
| `edges` | 用 `source`、`target` 引用顶点。`distribution_pattern` 支持 `ALL_TO_ALL`（默认）和 `POINTWISE`，`is_broadcast` 可开启广播。`result_type` 可为 `PIPELINED`（默认）、`PIPELINED_BOUNDED` 或 `BLOCKING`。 |
| `checkpoint` | 可选。提供时 `enabled` 默认为 `true`，启用后要求 `interval_ms` 大于 0。`timeout_ms` 如指定也须大于 0。 |
| `restore_savepoint_path`、`allow_non_restored_state` | 可选的保存点路径和是否跳过未映射状态的布尔值。后者默认 `false`。`flink run` 的覆盖规则见[从保存点恢复](#从保存点恢复)。 |

[`JobGraphExecution`](../../crates/flink-cluster/src/job_graph_execution.rs) 支持有界数值作业的分支和汇合。工作节点按槽记录源进度，作业完成或排空后，服务端按拓扑顺序归约各分区的结果。因此下游 `count` 统计收到的分区结果数。边上的分区类型描述作业图，不能据此推断已实现相应的分布式数据交换。该入口不加载任意用户代码、JAR 或 Apache Flink 的二进制 JobGraph。

[DataStream V2](../dev/datastream-v2/overview.md#完整计划与提交文件) 和 [CEP](../libs/cep.md#保存计划与绑定条件) 都提供 `to_submission_json()`。该方法导出版本 1 可表示的字段。提交文件无法携带完整计划中的 Rust 函数、按键路由逻辑或 CEP 匹配条件。

### 列出作业

`flink list` 不接受位置参数。使用 `-m` 可以查询指定 JobManager。

```bash
target/debug/flink -m 127.0.0.1:8081 list
```

例如，集群中有一个运行中的计数作业，尚无已结束的作业时，输出如下。

```text
---- Running/Restarting Jobs ----
9e1bf5a16fb94cbcb5d4748a82989172  REST counter  (RUNNING)
---- Finished Jobs ----
(none)
```

每行的格式为 `<job_id>  <name>  (<STATUS>)`，各列之间有两个空格。CLI 按 [`JobStatus::is_terminal`](../../crates/flink-runtime-control/src/graph.rs) 分组。`FINISHED`、`FAILED`、`CANCELED` 和 `SUSPENDED` 归入第二组，其他状态归入第一组。任一组为空时，该组显示 `(none)`。

上面的有界作业会很快结束。运行后续保存点和取消示例时，请将环境变量 `JOB_ID` 设为 `list` 输出中仍在运行的作业 ID。

```bash
export JOB_ID=9e1bf5a16fb94cbcb5d4748a82989172
```

### 创建保存点

```text
flink savepoint <job_id> [target_directory] [--cancel] [--drain]
```

`job_id` 为必填项。可选的 `target_directory` 指定保存点的父目录。常驻 JobManager 接受本地路径或 `file:///` 开头的本地 URI。省略目录时，由服务端选择默认位置。

以下命令在 JobManager 所在主机的 `/tmp/flink-savepoints` 下创建保存点。作业在保存后继续运行。

```bash
target/debug/flink savepoint "$JOB_ID" /tmp/flink-savepoints
```

命令等待服务端完成保存，输出检查点 ID 和实际位置。例如，首次创建的保存点可能返回以下结果。

```text
Savepoint completed (checkpoint-id: 1). Path: /tmp/flink-savepoints/savepoint-1-18f765c213a4e800-2a5-0
```

要在成功创建保存点后停止作业，请添加 `--cancel`。如需在停止时排空输入，请同时添加 `--drain`。

```bash
target/debug/flink savepoint "$JOB_ID" /tmp/flink-savepoints --cancel --drain
```

| 选项 | 常驻 JobManager 对并行计数作业的处理 |
| --- | --- |
| 不指定选项，或仅指定 `--drain` | 调用 `trigger_savepoint`，作业继续运行。CLI 接受单独的 `--drain`，此时它不生效。 |
| `--cancel` | 调用 `stop_with_savepoint`，使用 `StopMode::Suspend`，保留保存点并停止作业。 |
| `--cancel --drain` | 调用 `stop_with_savepoint`，使用 `StopMode::Terminate`，将各子任务的累计值写入结果并停止作业。 |

两种停止模式成功后，计数作业的状态均为 `FINISHED`。`savepoint --cancel` 只发送一次保存点请求，不需要单独的取消路由。

### 取消作业

`flink cancel <job_id>` 只接受一个作业 ID。它直接取消作业，不创建保存点。以下示例假设 `127.0.0.1:8081` 上的作业仍在运行。如果已通过 `savepoint --cancel` 停止该作业，请换用另一个运行中的作业 ID。

```bash
target/debug/flink --jobmanager 127.0.0.1:8081 cancel "$JOB_ID"
```

服务端接受请求后，CLI 输出以下消息。

```text
Cancellation accepted for job 9e1bf5a16fb94cbcb5d4748a82989172.
```

在常驻 JobManager 上，取消成功后再次执行 `flink list`，可在 `Finished Jobs` 分组中看到该作业，状态为 `CANCELED`。通过 [`GET /overview`](#rest-api-v1) 的 `slots-available` 字段可以查看当前可用的任务槽数。

## 部署集群

[部署命令](../../crates/flink-clients/src/cli/deployment.rs)先解析并校验部署计划。实际部署时，[`RealClusterDeployer`](../../crates/flink-clients/src/deployment/mod.rs) 按目标调用 `flink-yarn` 或 `flink-kubernetes` 的集群描述符。选择会话模式时，集群启动后再用 `flink run` 提交作业。选择应用模式时，必须在部署命令中提供 `--job-graph`。

本节的四个独立子命令都在返回部署结果后结束。要在同一条命令中部署集群并跟踪作业，请使用 [`flink run -t`](#选择运行目标)。两种入口对 `-p`、`-d` 和动态配置优先级的处理有所不同。

| 子命令 | 用途 | 部署入口 |
| --- | --- | --- |
| `yarn-session` | 启动长期运行的 YARN 会话 | [`YarnClusterDeployer`](../../crates/flink-clients/src/deployment/yarn_cluster_deployer.rs) 调用 `YarnClusterDescriptor::deploy_session_cluster` |
| `yarn-application` | 暂存作业图，由原生 AM 执行并向 RM 报告终态 | `YarnClusterDescriptor::deploy_application_cluster` |
| `kubernetes-session` | 创建会话集群的 Deployment、Service 和 ConfigMap | [`KubernetesClusterDeployer`](../../crates/flink-clients/src/deployment/kubernetes_cluster_deployer.rs) 调用 `KubernetesClusterDescriptor::deploy_session_cluster` |
| `kubernetes-application` | 将作业图写入 ConfigMap 并只读挂载到应用容器 | `KubernetesClusterDescriptor::deploy_application_cluster` |

以下命令只检查部署计划。实际运行前，按 [YARN](resource-providers/yarn.md#准备工作) 或 [Native Kubernetes](resource-providers/native_kubernetes.md#准备工作) 的要求准备网关、存储、凭据或镜像。

```bash
target/debug/flink yarn-session --queue default --dry-run --output json
target/debug/flink yarn-application --job-graph jobgraph.json --dry-run --output json
target/debug/flink kubernetes-session --namespace analytics --taskmanager-slots 2 --dry-run --output json
target/debug/flink kubernetes-application --job-graph jobgraph.json --dry-run --output json
```

### 通用部署选项

| 选项 | 说明 |
| --- | --- |
| `--jobmanager-memory`、`--taskmanager-memory` | 进程内存。CLI 将裸整数按 MiB 解析，也接受 `1024m`、`2g` 等写法。JobManager 默认在 YARN 上为 1024 MiB，在 Kubernetes 上为 1600 MiB。TaskManager 默认为 1728 MiB。 |
| `--taskmanager-slots <n>` | 每个 TaskManager 的任务槽数，默认为 1，必须为正整数。 |
| `-p <n>`、`--parallelism <n>` | 默认并行度，范围为 1–32768。部署应用时只补充作业图未指定的顶层 `parallelism`。 |
| `-Dkey=value`、`-D key=value`、`--config key=value` | 可重复。动态配置优先于对应的命名选项，同一键取最后一次的值。`execution.target` 必须与子命令一致。 |
| `-d`、`--detached` | 在计划中设置 `detached`。当前部署命令返回部署结果，不等待作业到达终态。 |
| `--job-graph <path>`、`--from-savepoint <path>` | 仅适用于两个应用部署命令。前者必填，实际部署时由客户端读取本地 JSON 文件。后者可选，覆盖恢复路径。 |
| `--rest-endpoint <地址>`、`-m`、`--jobmanager` | 在非离线模式下先请求指定 Flink 服务的 `GET /overview`。该地址不用于连接 YARN RM 或 Kubernetes API Server。 |
| `--dry-run` | 只校验[部署计划](../../crates/flink-clients/src/deployment/cluster_deployment_descriptor.rs)，跳过 REST 探测和实际部署。检查作业图路径参数，不打开文件，也不验证集群凭据或镜像。 |
| `--output text`、`--output json` | 默认输出文本。JSON 包括 `target`、`spec`、`configuration`、`detached`、`rest_endpoint`、`rest_verified` 和 `result`。 |

会话命令只指定 REST 地址时（可另加 `--output`），CLI 仅探测已有集群。未提供地址或另外指定了资源提供者选项时，非离线命令会发起部署。`--output json` 本身不会阻止创建资源。

离线校验与单独探测成功时，`result.status` 为 `validated`。实际部署成功时为 `deployed`，`result.cluster_id` 和 `result.rest_endpoint` 给出集群 ID 和 REST 地址。YARN 还返回 `result.application_id`。`rest_verified` 只说明是否成功探测了显式指定的地址，不能用来判断新集群是否就绪。

### 资源提供者选项

| 资源提供者 | 选项 | 说明 |
| --- | --- | --- |
| YARN | `--rm-endpoint`、`--staging-dir` | RM 的 `host:port` 或 HTTP URL，以及集群可访问的暂存根目录。 |
| YARN | `-qu`、`--queue`、`-ynm`、`--application-name` | 队列和应用名。队列默认为 `default`。 |
| YARN | `--am-binary`、`--tm-binary` | 默认使用 `flink` 同目录下的 [`flink-yarn-am`](../../crates/flink-cluster/src/bin/flink-yarn-am.rs) 和 `flink-taskmanager`，也可指定本地文件或预先上传的 `hdfs://` URI。 |
| YARN | `-yjm`、`-ytm`、`-ys` | 分别为 JobManager 内存、TaskManager 内存和任务槽数的别名。 |
| Kubernetes | `--cluster-id`、`--namespace` | 集群 ID 默认自动生成，显式指定时须为以小写字母开头、最多 45 个字符的 DNS 标签。命名空间默认为 `default`。 |
| Kubernetes | `--image`、`--service-account` | 默认值分别为 `flink:2.0.0` 和 `default`。原生部署须选用包含 `/opt/flink/bin/flink-container` 的镜像。 |
| Kubernetes | `--kubeconfig` | 指定客户端配置文件。未指定时按[客户端配置](resource-providers/native_kubernetes.md#客户端配置与身份验证)选择凭据。 |
| Kubernetes | `--rest-service-exposed-type` | 可选 `ClusterIP`（默认）、`HeadlessClusterIP`、`NodePort` 或 `LoadBalancer`。 |

## flink-docs 文档生成与零漂移校验

[`flink-docs`](../../crates/flink-docs/src/bin/flink-docs.rs) 使用[配置元数据和内置工厂注册表](../../crates/flink-docs/src/lib.rs)生成参考文档，无需启动集群。只检查仓库里的参考页时使用 `--verify-repo`。如果还要检查之前导出的文件，使用 `--check`。

```text
flink-docs --output-dir <path> [--format <markdown|json|all>]
flink-docs --check --output-dir <path> [--format <markdown|json|all>] [--repo-root <path>]
flink-docs --verify-repo [--repo-root <path>]
```

| 参数 | 用法 |
| --- | --- |
| `--format <format>` | 选择生成或比对的文件。`markdown` 选 2 个文件，`json` 选 3 个文件，默认值 `all` 选全部 5 个文件。 |
| `--output-dir <path>` | 生成和 `--check` 时必填。生成时自动创建目录，只覆盖所选产物。检查时读取已有文件。 |
| `--repo-root <path>` | 指定待校验的仓库根目录，默认是当前工作目录 `.`。它不改变输出目录，也不改变生成时使用的工厂注册表。 |
| `--check` | 先校验仓库参考页，再在内存中生成所选产物，与输出目录中的同名文件逐一比对。全程只读。 |
| `--verify-repo` | 单独使用时只校验仓库，不生成文件，也不需要输出目录。 |
| `-h`、`--help` | 显示用法和参数说明后退出。 |

### 生成的文件

[生成器](../../crates/flink-docs/src/generator.rs)使用同一份工厂注册表快照生成以下文件。产物按稳定顺序排列，不含生成时间和本地路径。

| 文件 | 格式选择 | 内容 |
| --- | --- | --- |
| `configuration.md` | `markdown`、`all` | 分节列出配置键、默认值、类型和说明，包含连接器与格式的 SQL 选项。 |
| `configuration.json` | `json`、`all` | 配置分节及选项元数据，包括别名、必填标记和可转发标记。 |
| `connectors-formats.md` | `markdown`、`all` | 连接器与格式的标识符、读写角色、可用的工厂名称、必填项和可选项。 |
| `connectors-formats.json` | `json`、`all` | 结构化的连接器与格式索引，包括各工厂的选项元数据。 |
| `metadata.json` | `json`、`all` | 元数据版本 `schema_version`、分节数、选项总数及分节计数、连接器和格式的数量与标识符列表。 |

### 校验范围与命令示例

在仓库根目录执行下列命令。示例假设已将[构建目录](#构建与运行) `target/debug` 加入 `PATH`。M13 完整工作区实测输出如下。

```console
$ flink-docs --verify-repo --repo-root .
7 file(s) checked, 0 drift issue(s)
```

[仓库校验](../../crates/flink-docs/src/drift/repository.rs)读取[配置参考](config.md)、[动态表连接器](../connectors/table/overview.md)和[格式参考](../connectors/table/formats/overview.md)，核对示例 TOML、配置项、工厂绑定及选项表。若仓库包含 `crates/`，工具还会检查集群入口和 Spillable、RocksDB、ForSt 三个状态后端的 4 个源码文件。若只提供文档副本，工具检查上述 3 个页面。

校验连接器时，工具按三级标题查找含 `connector` 行的四列选项表，使用该行说明中的首个标识符匹配工厂。[MySQL 与 PostgreSQL CDC 对照表](../connectors/table/overview.md#mysql-与-postgresql-cdc)分两列标记必填项，未纳入自动逐项比对。复核这张表时请对照 [CDC 工厂](../../crates/flink-connectors/src/cdc/cdc_dynamic_table_factory.rs)中两个数据库的选项声明和启动参数。

要导出文件并验证结果，可按 [CLI 集成测试](../../crates/flink-docs/tests/docs_generator.rs)的顺序执行以下命令。已有基准文件时，直接执行第二条，以免先覆盖待检查的改动。

```bash
flink-docs --output-dir target/flink-docs --format all
flink-docs --check --output-dir target/flink-docs --format all --repo-root .
```

完整工作区加上 5 个产物，全部一致时输出 `12 file(s) checked, 0 drift issue(s)`。如果只生成了 JSON，两条命令都使用 `--format json`。[产物校验](../../crates/flink-docs/src/drift.rs)忽略未选中的文件，对选中的文件检查格式并逐字节比对 UTF-8 文本，包括空格、换行符和末尾换行。

成功或显示帮助时退出码为 `0`。发现漂移或执行失败时退出码为 `1`，诊断写入标准错误。例如，输出目录中缺少全部 5 个产物时，上述 `--check` 命令在仓库校验通过后报告 `12 file(s) checked, 5 drift issue(s)`，并逐个列出 `MissingFile`，不会补写文件。未知参数、格式无效或缺少必填参数时退出码为 `2`。

## Rust REST 客户端

[`RestClusterClient::new`](../../crates/flink-clients/src/rest.rs) 接受 `host:port`、`std::net::SocketAddr` 或 `http://host[:port][/base/path]`。不带 `http://` 时必须指定端口。HTTP URL 省略端口时使用 `80`。端口范围为 `1` 到 `65535`，IPv6 地址需用方括号括起。客户端不支持 HTTPS，也不接受包含查询字符串或片段的基地址。

客户端去掉基地址末尾的斜杠，再拼接请求路径。例如，`http://127.0.0.1:18081/v1` 对应的作业列表路径为 `/v1/jobs`。如果通过反向代理访问，可以在基地址中指定代理的路径前缀。

在 Tokio 运行时中，可以通过以下异步函数查询集群的可用任务槽和作业列表。

```rust
use flink_clients::{FlinkError, RestClusterClient};

async fn show_jobs() -> Result<(), FlinkError> {
    let client = RestClusterClient::new("127.0.0.1:8081")?;
    let overview = client.get_overview().await?;
    println!("可用任务槽 {}/{}", overview.slots_available, overview.slots_total);
    for job in client.list_jobs().await? {
        println!("{}  {}", job.job_id, job.name);
    }
    Ok(())
}
```

| 异步方法 | 成功时的返回值 | HTTP 请求 |
| --- | --- | --- |
| `get_overview()` | `ClusterOverview` | `GET /overview` |
| `submit_job_graph(job_graph_json)` | `JobSubmissionResponse` | `POST /v1/jobs` |
| `submit_job_graph_file(path)` | `JobSubmissionResponse`，先加载并预检文件或目录 | `POST /v1/jobs` |
| `submit_package(package)` | `JobSubmissionResponse`，提交已加载的 `JobGraphPackage` | `POST /v1/jobs` |
| `list_jobs()` | `Vec<JobSummary>` | `GET /jobs` |
| `get_job_details(job_id)` | `JobDetailsInfo` | `GET /jobs/:id` |
| `get_job_checkpoints(job_id)` | `CheckpointingStatistics` | `GET /jobs/:id/checkpoints` |
| `trigger_savepoint(job_id, target_directory, cancel_job, drain)` | `SavepointResponse` | `POST /jobs/:id/savepoints` |
| `cancel_job(job_id)` | `()` | `PATCH /jobs/:id?mode=cancel` |

`job_id` 的类型为 `&str`。客户端只接受非空的 ASCII 字母、数字、连字符和下划线组合，服务端还会将其解析为 `JobID`。建议直接使用作业列表返回的 ID。`target_directory` 的类型为 `Option<&str>`，`cancel_job` 和 `drain` 均为 `bool`。每次请求的超时时间为 30 秒，响应体上限为 16 MiB。

## REST API v1

本节介绍会话的作业提交路由和 `WebMonitorServer` 提供的常用监控、控制路由。完整列表见 [Web UI 的 REST 端点](../ops/debugging/web_ui.md#rest-端点)。表中 `:id` 表示作业 ID。所有路由都可加上 `/v1` 前缀。服务端仅在 `/v1` 后紧跟 `/` 时剥离前缀。例如，`/v1/jobs` 与 `/jobs` 等效，`/v1/` 返回 Web UI，`/v1` 本身返回 `404`。

| 方法与路径 | 成功状态码 | 响应 |
| --- | --- | --- |
| `GET /` | `200` | 内置的 HTML 页面 |
| `GET /overview` | `200` | 集群概况 |
| `GET /jobs` | `200` | 包含 `jobs` 数组的对象 |
| `POST /jobs` | `202` | 会话集群接受 JobGraph，返回 `job_id` 和 `status` |
| `GET /jobs/:id` | `200` | 作业详情和顶点列表 |
| `GET /jobs/:id/checkpoints` | `200` | 检查点与保存点统计 |
| `POST /jobs/:id/savepoints` | `200` | 已完成的保存点及其位置 |
| `PATCH /jobs/:id?mode=cancel` | `202` | 空 JSON 对象 `{}` |

### 提交请求

向会话集群发送 HTTP/1.1 请求，请求体直接使用[版本 1 的 JobGraph](#提交作业)。以下命令与 `flink run` 二选一，重复执行会再次提交。

```bash
curl -X POST http://127.0.0.1:8081/v1/jobs \
  -H 'Content-Type: application/json' \
  -d @jobgraph.json
```

[提交监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)接受 `Content-Length` 或分块传输，二者不能混用。请求体上限为 8 MiB。[提交处理器](../../crates/flink-cluster/src/rest/job_submit_handler.rs)在申请槽位前校验作业图。成功时返回 `202 Accepted`，例如 `{"job_id":"9e1bf5a16fb94cbcb5d4748a82989172","status":"RUNNING"}`。短作业也可能已经 `FINISHED`。向同一会话重复提交已登记的 `job_id` 会返回 `409`。

Rust 客户端的 `submit_job_graph` 接受 `&serde_json::Value`。如果基地址以 `/v1` 结尾，客户端只追加 `/jobs`。这三个提交方法都在收到提交响应后返回。嵌入式调用方通过 `RestServer::bind` 绑定已有 RPC 客户端时也可提交作业。需要从保存点恢复时，请使用本地 `StandaloneRpcCluster::bind_rest` 提供的会话入口。

直接绑定 `WebMonitorServer` 时，[原生 JobGraph 提交接口](../ops/debugging/web_ui.md#提交-jobgraph)接受带 `inputs` 和 `results` 的图，成功时只返回 `jobid`。`flink run` 需要会话入口返回的 `job_id` 和 `status`。即使两种服务都接受 `POST /v1/jobs`，也要按服务端选择相应的请求格式。

### Web UI 与集群概况

`GET /` 返回内置的 [`dashboard.html`](../../crates/flink-runtime-web/src/dashboard.html)。概况页通过 `/overview`、`/jobs/overview` 和 `/taskmanagers` 获取数据，作业列表接口返回 `404` 时回退到 `/jobs`。默认每 10 秒刷新一次，也可以单击 **Refresh** 手动刷新。作业图、反压、火焰图和日志的用法及数据来源见[嵌入式 Web UI](../ops/debugging/web_ui.md#查看作业与诊断信息)。

`GET /overview` 返回 [`ClusterOverview`](../../crates/flink-runtime-control/src/distributed.rs)。以下示例来自[内存后端的测试场景](../../crates/flink-runtime-web/src/tests.rs)，两个 TaskManager 共提供六个任务槽，其中四个可用。

```json
{
  "taskmanagers": 2,
  "slots-total": 6,
  "slots-available": 4,
  "jobs-running": 1,
  "jobs-finished": 0,
  "jobs-cancelled": 0,
  "jobs-failed": 0,
  "flink-version": "2.0.0"
}
```

`jobs-cancelled` 包含 `CANCELED` 和 `SUSPENDED` 状态的作业。`jobs-finished` 和 `jobs-failed` 分别统计 `FINISHED` 和 `FAILED`，其余状态计入 `jobs-running`。`flink-version` 由后端提供。

### 作业列表与详情

`GET /jobs` 返回包含 `jobs` 数组的对象。每个元素对应一个 [`JobSummary`](../../crates/flink-runtime-control/src/distributed.rs)。没有作业时返回 `{"jobs":[]}`。

```json
{
  "jobs": [
    {
      "id": "9e1bf5a16fb94cbcb5d4748a82989172",
      "name": "REST counter",
      "status": "RUNNING",
      "latest-checkpoint": null,
      "latest-savepoint": {
        "checkpoint-id": 1,
        "external-pointer": "/tmp/flink-savepoints/savepoint-1-18f765c213a4e800-2a5-0"
      }
    }
  ]
}
```

`latest-checkpoint` 和 `latest-savepoint` 均为 `CheckpointInfo` 对象，包含数值 `checkpoint-id` 和字符串 `external-pointer`。没有相应快照时为 `null`。客户端也能读取只包含 `id` 和 `status` 的列表项，此时作业名称默认为空字符串。

`GET /jobs/:id` 返回 [`JobDetailsInfo`](../../crates/flink-runtime-web/src/dto.rs)。详情中的作业 ID 和作业状态分别使用 `jid` 和 `state`。

| 字段 | 含义 |
| --- | --- |
| `jid`、`name`、`state` | 作业 ID、名称和作业状态。 |
| `start-time`、`end-time` | 自 Unix 纪元起的毫秒数。未知的时间为 `-1`。作业尚未结束时，`end-time` 为 `-1`。 |
| `duration` | 持续时间，单位为毫秒。无法计算时为 `-1`。 |
| `vertices` | 顶点数组。每个元素包含 `id`、`name`、`status` 和 `parallelism`。分布式后端缺少并行度信息时返回 `-1`。 |

[作业状态与顶点执行状态](../../crates/flink-runtime-control/src/graph.rs)均序列化为大写字符串。表示“正在取消”时，作业使用 `CANCELLING`，顶点使用 `CANCELING`。

| 字段 | 可能的值 |
| --- | --- |
| 列表项的 `status`、详情的 `state`（`JobStatus`） | `INITIALIZING`、`CREATED`、`RUNNING`、`FAILING`、`FAILED`、`CANCELLING`、`CANCELED`、`FINISHED`、`RESTARTING`、`SUSPENDED`、`RECONCILING` |
| 顶点的 `status`（`ExecutionState`） | `CREATED`、`SCHEDULED`、`DEPLOYING`、`RUNNING`、`FINISHED`、`CANCELING`、`CANCELED`、`FAILED`、`RECONCILING`、`INITIALIZING` |

### 检查点统计

`GET /jobs/:id/checkpoints` 返回 `CheckpointingStatistics`。集群概况、作业摘要和保存点请求中的多词字段使用连字符（`kebab-case`）。[检查点统计](../../crates/flink-runtime-web/src/dto.rs)保留下划线（`snake_case`），例如 `in_progress`、`is_savepoint` 和 `external_path`。

| 字段 | 含义 |
| --- | --- |
| `counts` | 包含 `total`、`completed`、`in_progress`、`failed` 和 `restored`。当前后端根据已完成的历史记录计算 `total` 和 `completed`，两者均包含保存点。`in_progress` 和 `failed` 为 `0`，`restored` 为 `0` 或 `1`。 |
| `latest.completed` | 最近完成的普通检查点，没有时为 `null`。 |
| `latest.savepoint` | 最近完成的保存点，没有时为 `null`。 |
| `history` | 按 `id` 降序排列的记录数组。检查点和保存点共用同一组序号。 |

`latest` 中的非空记录和 `history` 中的每一项都包含 `id`、`status`、`is_savepoint` 和 `external_path`。当前后端返回的记录状态为 `COMPLETED`。`is_savepoint` 是布尔值，路径未知时 `external_path` 为 `null`。尚无快照且未恢复过的作业会返回以下结果。

```json
{
  "counts": {"total": 0, "completed": 0, "in_progress": 0, "failed": 0, "restored": 0},
  "latest": {"completed": null, "savepoint": null},
  "history": []
}
```

### 保存点请求

向 `POST /jobs/:id/savepoints` 发送空请求体或 JSON 对象。空请求体与 `{}` 都采用默认值。[`SavepointRequest`](../../crates/flink-runtime-web/src/dto.rs) 只接受以下字段。

| 字段 | 类型与默认值 | 说明 |
| --- | --- | --- |
| `target-directory` | 字符串或 `null`，默认不指定 | 保存点的父目录。字符串不能为空、全为空白字符或包含空字符（NUL）。分布式后端只接受本地路径和 `file:///` URI。 |
| `cancel-job` | 布尔值，默认 `false` | 为 `true` 时，在保存点完成后停止作业。 |
| `drain` | 布尔值，默认 `false` | 仅在 `cancel-job` 为 `true` 时生效。 |

例如，以下请求将保存点写入指定目录，并让作业继续运行。

```bash
curl -X POST "http://127.0.0.1:8081/jobs/$JOB_ID/savepoints" \
  -H 'Content-Type: application/json' \
  -d '{"target-directory":"/tmp/flink-savepoints","cancel-job":false,"drain":false}'
```

未知字段、错误的字段类型或格式无效的 JSON 会返回 `400`。成功时服务端在保存点完成后返回 `200`。`request-id` 是本次请求的标识，`checkpoint-id` 是快照序号，`location` 指向保存点，`status` 为 `COMPLETED`。

```json
{
  "request-id": "12dc572b80074278b72dc3ed1fd693b4",
  "checkpoint-id": 1,
  "location": "/tmp/flink-savepoints/savepoint-1-18f765c213a4e800-2a5-0",
  "status": "COMPLETED"
}
```

保存点请求中的 `cancel-job` 是 JSON 布尔字段。设为 `true` 时，[`DistributedBackend`](../../crates/flink-runtime-web/src/backend/distributed.rs) 调用 `stop_with_savepoint` 并传入 `drain`，否则调用 `trigger_savepoint`。这两种请求都不会调用下文的 `cancel_job` RPC。[`InMemoryBackend`](../../crates/flink-runtime-web/src/backend/memory.rs) 用于测试，只模拟快照位置，不写入文件。

### 取消请求

`PATCH /jobs/:id?mode=cancel` 请求取消作业，无需请求体。客户端显式传入 `mode=cancel`。服务端也接受省略 `mode` 的请求。如果指定该参数，只能出现一次，且解码后的值必须为 `cancel`。请求被接受时返回 `202 Accepted` 和 `{}`。

常驻 JobManager 使用 [`DistributedBackend`](../../crates/flink-runtime-web/src/backend/distributed.rs)，默认通过 [`DistributedClusterClient::cancel_job`](../../crates/flink-runtime-control/src/distributed.rs) 调用 JobMaster 的原生 `cancel_job` RPC。JobMaster 中止进行中的检查点，请求 TaskManager 取消执行，向 ResourceManager 归还已确认的任务槽，最终将执行图置为 `JobStatus::Canceled`。

- `query_job_status` 和 REST 作业详情均反映取消终态。`GET /jobs/:id` 返回 `state: CANCELED`，`GET /overview` 中的 `jobs-cancelled` 增加，释放的 Slot 可供后续作业使用。
- 单独取消不会创建保存点，也不会设置 `stop_mode`。已有保存点仍可查询。需要在停止时保存状态，请使用 [`savepoint --cancel`](#创建保存点)。
- 作业不存在时返回 `404`，对已终止的作业再次请求取消会返回 `409`。详见 [REST 测试](../../crates/flink-cluster/src/rest/tests.rs)和[槽位复用测试](../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs)。

嵌入式调用方可通过 `with_dispatcher` 显式传入 `DispatcherGateway`，此时取消请求交由该网关处理。[`InMemoryBackend`](../../crates/flink-runtime-web/src/backend/memory.rs) 用于测试，直接更新内存中的作业状态。

### HTTP 状态码与错误处理

[作业提交监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)、[监控服务路由](../../crates/flink-runtime-web/src/server.rs)和 [HTTP 请求读取器](../../crates/flink-runtime-web/src/http.rs)按下表返回状态码。错误响应的 JSON 对象包含字符串数组 `errors`。例如，查询不存在的作业时，服务端返回 `404` 和以下响应体。

```json
{"errors":["Unknown job"]}
```

| 状态码 | 含义 |
| --- | --- |
| `200 OK` | 查询成功、返回 Web UI 或保存点已完成。 |
| `202 Accepted` | 已接受作业提交或取消请求。 |
| `400 Bad Request` | HTTP 请求格式错误、作业图或恢复设置无效、保存点参数无效、取消模式不合法，或后端返回 `ErrorCode::Config`。 |
| `404 Not Found` | 路径不存在、作业不存在或路径中的作业 ID 无法解析。保存点请求的例外见下文。 |
| `405 Method Not Allowed` | 路径已匹配，但 HTTP 方法不受支持。响应头 `Allow` 列出允许的方法。 |
| `408 Request Timeout` | 读取请求超时。作业提交监听器对请求行和后续内容分别设置 10 秒超时，监控服务对整个请求设置 10 秒超时。 |
| `409 Conflict` | 后端返回 `ErrorCode::State`，例如作业 ID 已提交或作业状态不允许该操作。 |
| `413 Payload Too Large` | 提交 JobGraph 的请求体超过 8 MiB，或 Web 监控服务的其他请求体超过 64 KiB。 |
| `417 Expectation Failed` | 请求头 `Expect` 指定了 `100-continue` 以外的值。 |
| `500 Internal Server Error` | 响应序列化失败，或后端返回未单独映射的错误。 |
| `503 Service Unavailable` | 后端返回 `ErrorCode::Network`、`ErrorCode::Backpressure` 或 `ErrorCode::Rpc`。 |

对于 `POST /jobs/:id/savepoints`，作业 ID 格式无效时返回 `400`，格式正确但作业不存在时返回 `404`。带或不带 `/v1` 前缀的请求使用相同的[路由检查](../../crates/flink-runtime-web/src/server.rs)。

## 验证

**M10 全量里程碑已正式签收。** 签收时工作区包含 37 个 crate，`crates/` 下全部 `.rs` 文件共 161,931 行 Rust。`cargo test --workspace` 覆盖 141 个测试套件，1,180/1,180 项通过（0 失败、0 忽略）。`cargo fmt --all -- --check` 为 0 差异，`cargo clippy --workspace --all-targets -- -D warnings` 为 0 警告，`cargo build --workspace --bins` 全部通过。此后 **M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。

可在工作区根目录分别验证 CLI、容器入口、集群服务和跨模块协议。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-clients -p flink-container -p flink-cluster
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m10_sql_joins_and_distributed_e2e flink_run_cli_flags_and_generic_jobgraph_rest_e2e
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m8_yarn_and_k8s_protocol_e2e
tools/m8-cluster-smoke.sh --dry-run
```

- [M10 集成测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)中的 `flink_run_cli_flags_and_generic_jobgraph_rest_e2e` 在本机会话上验证 `-p`、`-s`、`-n`、`-d` 和重复的 `-D`。它检查了未映射状态的拒绝与跳过、保存点恢复、Detached 后取消以及 Attached 等待作业完成。
- [CLI 进程与监控测试](../../crates/flink-clients/tests/flink.rs)检查状态变化、日志增量、失败诊断和超时后不重复提交。[四种目标的提交测试](../../crates/flink-clients/tests/flink/providers.rs)使用 `MockYarnClient`、`InMemoryKubernetesClient` 和本地 HTTP 服务，检查会话只提交一次、应用随部署携带作业图。
- [M8 集成测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 `deployment_cli_validates_all_four_targets` 检查四种部署计划。`jobgraph_json_file_runs_custom_dag` 和 `rest_submits_and_executes_custom_dag` 分别从文件和 REST 执行上文的作业图，均检查最终结果。
- [CLI 部署测试](../../crates/flink-clients/src/tests/live_deployment.rs)中的 `yarn_cli_submits_native_sessions_and_applications_and_reuses_tracking_url` 和 `kubeconfig_cli_creates_native_manifests_and_mounts_the_validated_graph` 通过本地 HTTP 服务检查实际请求和部署清单。
- [冒烟脚本](../../tools/m8-cluster-smoke.sh)在 `--dry-run` 下仍会构建二进制文件，并检查作业图版本、非空顶点、四种部署计划、非法槽数和 YARN AM 参数。脚本的 `k8s-session`、`k8s-application` 对应 CLI 的两个 `kubernetes-` 子命令。四种模式均已通过离线自检。上述验证未覆盖生产 YARN 或 Kubernetes 集群的互通验收。

## 相关文档

- [Standalone 集群部署](resource-providers/standalone/overview.md)
- [配置参考](config.md)
- [保存点](../ops/state/savepoints.md)
- [检查点与容错](../ops/state/checkpoints.md)
- [模块与接口参考](../internals/crates-reference.md)
