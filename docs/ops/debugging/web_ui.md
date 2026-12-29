# 嵌入式 Web UI

通过 Rust-Flink Web UI，可以查看集群中可用的任务槽、查找作业、检查作业图及各子任务的反压情况，还可以查看火焰图和 JobManager、TaskManager 的日志。支持提交作业的后端还提供 JobGraph 提交入口。

[`flink-runtime-web`](../../../crates/flink-runtime-web/src/lib.rs) 的嵌入式 Web UI 已随 M10 全量里程碑正式签收。[`WebMonitorServer`](../../../crates/flink-runtime-web/src/server.rs) 在编译时通过 `include_str!` 嵌入 [`dashboard.html`](../../../crates/flink-runtime-web/src/dashboard.html)、[`assets/app.css`](../../../crates/flink-runtime-web/src/assets/app.css) 和 [`assets/app.js`](../../../crates/flink-runtime-web/src/assets/app.js)。这个单页应用（SPA）只使用浏览器内置功能和同源 REST 接口，无需部署前端服务、安装 Node.js 或访问外部 CDN。

> **先确认数据来源。** 后端未提供采样数据时，监控服务会生成示例反压比例和调用树。内置后端的日志也只包含事件或状态摘要。排查实际的性能问题前，请先确认[后端提供的数据](#数据来源与限制)。

## 打开 Web UI

按 [Standalone 集群部署](../../deployment/resource-providers/standalone/overview.md#启动-jobmanager)启动 JobManager，或启动[会话模式的容器入口](../../deployment/resource-providers/standalone/docker.md#会话模式)。使用默认配置时，在浏览器中打开 `http://127.0.0.1:8081/`。如果已更改 REST 监听地址，请使用相应的主机和端口。浏览器需要启用 JavaScript。

如果只想熟悉界面，可以在 Rust 程序中启动一个带内存后端的监控服务。下面的示例模拟两个 TaskManager 和总共六个任务槽。端口 `0` 表示由操作系统选择可用端口。

```rust
use flink_runtime_web::{InMemoryBackend, WebMonitorServer};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let backend = InMemoryBackend::new(2, 6);
    let server = WebMonitorServer::bind("127.0.0.1:0", backend).await?;
    println!("请打开 http://{}/，按回车键退出。", server.local_addr());
    tokio::task::spawn_blocking(|| std::io::stdin().read_line(&mut String::new())).await??;
    server.shutdown().await?;
    Ok(())
}
```

在这个内存后端上，选择 **Submit job**，单击 **Load example**，将 **Parallelism override** 设为 `3`，然后单击 **Submit JobGraph**。作业被接受后，单击 **View job DAG**。选择 `Enrich orders` 顶点，可以看到来自 `Orders` 和 `Products` 的两条输入边，以及三个子任务的示例数据。向已有会话集群提交数值作业时，请使用 [`flink run`](../../deployment/cli.md#提交作业)。两种入口的[请求格式](#提交-jobgraph)不同。

## 查看作业与诊断信息

### 集群概况

**Overview** 显示各状态的作业数、任务槽使用情况和已注册的 TaskManager 数。可以按作业名称或 ID 搜索，按状态筛选，查看最近一次检查点的 ID。单击作业名称打开 **Job explorer**。对于 `RUNNING` 作业，单击 **Cancel** 并确认会发出[取消请求](../../deployment/cli.md#取消请求)，不会创建保存点。

概况页默认每 10 秒刷新一次，可改为 5 秒、30 秒或 1 分钟，也可以选择 **Auto off**。作业详情和日志页可用 **Refresh** 手动刷新。作业列表优先请求 `/jobs/overview`，收到 `404` 时回退到 `/jobs`。

### 作业图

**Job explorer** 同时读取作业详情和执行计划，按上游到下游的顺序绘制 SVG 有向无环图（DAG）。顶点显示算子名称和并行度，边标明数据分发策略和交换类型。可以放大、缩小或单击 **Fit** 适应可用宽度。单击顶点，或用键盘选中后按回车键或空格键，即可查看该顶点的 ID、反压和火焰图。

[执行计划](../../../crates/flink-runtime-web/src/graph.rs)中的 `plan.nodes[].inputs[].id` 指向**上游顶点 ID**，`num` 是从 0 开始的输入序号。`ship_strategy` 可为 `FORWARD`、`BROADCAST`、`POINTWISE` 或 `ALL_TO_ALL`，`exchange` 可为 `pipelined`、`pipelined_bounded` 或 `blocking`。当前 `plan.type` 固定为 `STREAMING`。

如果后端只提供作业详情，监控服务按顶点列表的顺序推断一条链。相邻顶点并行度相同时显示 `FORWARD`，否则显示 `RESCALE`，交换类型为 `pipelined`。这时无法从图中还原原作业的分支、汇合或广播关系。

### 反压

**Backpressure** 按子任务列出反压比例（`ratio`）、空闲比例（`idleRatio`）和繁忙比例（`busyRatio`）。顶点的 **Peak ratio** 取所有子任务中最大的反压比例。请求成功时 `status` 为 `ok`，反压等级要看 `backpressure-level`。

| 反压比例 | 等级 |
| --- | --- |
| 不超过 10% | `ok` |
| 大于 10% 且不超过 50% | `low` |
| 大于 50% | `high` |

在前面的内存示例中，三个子任务的反压比例分别为 5%、25% 和 75%，因此顶点等级为 `high`。这是[默认样本](../../../crates/flink-runtime-web/src/sampling.rs)的预期结果。

### 火焰图

**Flame graph** 用矩形宽度表示当前视图中各栈帧的样本占比。将指针悬停在栈帧上可查看样本数和占总样本的比例，单击栈帧可放大对应分支，单击 **Reset zoom** 恢复完整视图。

| 界面选项 | 查询参数 | 响应中的 `type` | 查看内容 |
| --- | --- | --- | --- |
| **On-CPU** | `type=on-cpu` 或 `type=on_cpu`，省略时采用此模式 | `on_cpu` | CPU 执行样本 |
| **Off-CPU** | `type=off-cpu` 或 `type=off_cpu` | `off_cpu` | 等待等非 CPU 执行样本 |
| **Full** | `type=full` | `full` | 两类样本 |

参数值不区分大小写。`type` 只能出现一次，空值或不支持的值会返回 `400`。响应中的 `endTimestamp` 为采样结束时间，`data` 是由 `name`、`value` 和 `children` 组成的调用树。父节点的样本数已包含子节点的样本。

### 日志

在 **Logs** 中选择 JobManager 或某个 TaskManager。**Tail lines** 默认请求末尾 200 行。**Filter lines** 在浏览器中对已取得的行做不区分大小写的子串匹配。需要查找更早的事件时，先增加请求行数，再筛选关键字。

两个日志接口都接受 `tail` 和 `maxBytes`，分别限制末尾行数和字节数。每个参数只能出现一次，取非负整数，设为 0 返回空文本。两者同时指定时，返回满足两个上限的最新内容，并避免截断 UTF-8 字符。REST 请求省略这两个参数时，返回后端提供的全部文本。详见[查询参数处理](../../../crates/flink-runtime-web/src/server/query.rs)。

## REST 端点

下表列出 [`WebMonitorServer` 的路由](../../../crates/flink-runtime-web/src/server.rs)。[HTTP 读取器](../../../crates/flink-runtime-web/src/http.rs)允许在路径前加 `/v1`，例如 `/v1/jobs/overview` 与 `/jobs/overview` 等效。`/v1/` 返回首页，单独的 `/v1` 返回 `404`。页面本身从站点根路径加载资源并发起请求。

使用 `jobs[].id` 替换 `:jobid`，用该作业 `plan.nodes[].id` 或 `vertices[].id` 替换 `:vertexid`。两种 ID 均为 32 位十六进制字符串。`:tmid` 取自 `taskmanagers[].id`，放入 URL 时按单个路径段编码。

| 方法 | 路径 | 成功响应 |
| --- | --- | --- |
| `GET` | `/`、`/index.html` | `200`，Web UI 首页（`text/html`） |
| `GET` | `/assets/app.css`、`/assets/app.js` | `200`，内嵌样式表和脚本 |
| `GET` | `/overview` | `200`，TaskManager 数、槽数、各状态作业数和 `flink-version` |
| `GET` | `/taskmanagers` | `200`，`taskmanagers` 数组，每项包含 `id` |
| `GET` | `/jobs`、`/jobs/overview` | `200`，`jobs` 数组，含 `id`、`name`、`status` 和最近的检查点、保存点 |
| `GET` | `/jobs/:jobid` | `200`，`jid`、`name`、`state`、起止时间、持续时间和 `vertices` |
| `GET` | `/jobs/:jobid/plan` | `200`，`plan` 包含 `jid`、`name`、`type`、`nodes` 和各节点的 `inputs` |
| `GET` | `/jobs/:jobid/vertices/:vertexid/backpressure` | `200`，`status`、`backpressure-level`、`end-timestamp` 和 `subtasks` |
| `GET` | `/jobs/:jobid/vertices/:vertexid/flamegraph` | `200`，按 `type` 选择模式，返回 `type`、`endTimestamp` 和 `data` |
| `GET` | `/jobmanager/log` | `200`，JobManager 的 UTF-8 纯文本日志 |
| `GET` | `/taskmanagers/:tmid/log` | `200`，指定 TaskManager 的 UTF-8 纯文本日志 |
| `GET` | `/jobs/:jobid/checkpoints` | `200`，[检查点统计](../../deployment/cli.md#检查点统计)包含 `counts`、`latest` 和 `history` |
| `POST` | `/jobs/:jobid/savepoints` | `200`，[保存点请求](../../deployment/cli.md#保存点请求)完成后返回 `request-id`、`checkpoint-id`、`location` 和 `status` |
| `PATCH` | `/jobs/:jobid?mode=cancel` | `202`，返回 `{}`。可省略 `mode`。如指定，只能出现一次，且值必须为 `cancel` |
| `POST` | `/jobs`、`/jobs/submit` | 后端接受原生 JobGraph 时返回 `202` 和 `{"jobid":"…"}` |

例如，先用作业列表和执行计划找到目标顶点。将 `BASE` 设为实际地址，`JOB_ID` 和 `VERTEX_ID` 分别设为查询得到的作业 ID 和顶点 ID。

```bash
BASE=http://127.0.0.1:8081
curl "$BASE/jobs/overview"
curl "$BASE/jobs/$JOB_ID/plan"
curl "$BASE/jobs/$JOB_ID/vertices/$VERTEX_ID/backpressure"
curl "$BASE/jobs/$JOB_ID/vertices/$VERTEX_ID/flamegraph?type=off-cpu"
curl "$BASE/jobmanager/log?tail=50&maxBytes=4096"
```

错误响应的 JSON 对象包含 `errors` 字符串数组。作业、顶点或 TaskManager 不存在时返回 `404`，查询参数无效时返回 `400`。两个 JobGraph 提交路径的请求体上限为 8 MiB，其他请求为 64 KiB，超限返回 `413`。更多说明见 [HTTP 状态码与错误处理](../../deployment/cli.md#http-状态码与错误处理)。

## 提交 JobGraph

直接访问嵌入式监控服务时，`POST /jobs` 和 `POST /jobs/submit` 共用[提交解析逻辑](../../../crates/flink-runtime-web/src/graph.rs)。可以直接发送序列化的[原生 `JobGraph`](../../../crates/flink-runtime-control/src/graph.rs)，也可以把图放入 `jobGraph` 字段，在同一层提供 `JobSubmissionOptions` 中的选项。

在 **Submit job** 页的 **JobGraph JSON** 文本框中只粘贴原生图。图中每个顶点用 `results` 声明输出数据集，`inputs[].source` 引用上游数据集 ID。**Load example** 会载入带有两个源的示例图，并生成新的作业 ID。表单将图和以下选项组装成 JSON，发送到 `POST /jobs`。

| 表单项 | JSON 字段 | 含义 |
| --- | --- | --- |
| **Parallelism override** | `parallelism` | 把所有顶点的并行度改为指定值。省略时保留各顶点的并行度。有效并行度为 1 到 32768，不能超过顶点的 `max_parallelism`。 |
| **Restore from savepoint** | `fromSavepoint` | 可选的保存点路径，不能全为空白或含 NUL。 |
| **Allow non-restored state** | `allowNonRestoredState` | 布尔值，表示是否允许跳过无法映射的状态。 |
| **Dynamic properties** | `dynamicProperties` | 每行填写一个 `key=value`，作为字符串到字符串的映射发送。 |

服务端先检查作业名、顶点、并行度与拓扑，再调用后端。成功响应只表示后端已接受作业。表单显示作业 ID 和查看作业图的链接。后端未实现提交时，合法请求在 `/jobs` 返回 `405`，在 `/jobs/submit` 返回 `404`。

**会话集群的提交格式**　`flink-cluster` 的[提交监听器](../../../crates/flink-cluster/src/rest/submission_listener.rs)会先处理 `POST /jobs` 和 `POST /v1/jobs`。它接收带 `schema_version: 1`、顶层 `vertices` 和 `edges` 的[版本 1 作业图](../../deployment/cli.md#提交请求)，返回 `job_id` 和 `status`。这里不能直接使用上述表单发送的 `jobGraph` 包装对象。`/jobs/submit` 会转发给监控后端，当前会话的 `GraphBackend` 没有实现原生图提交。绑定单个应用的入口也不接受第二个作业。

## 数据来源与限制

[`WebMonitorBackend`](../../../crates/flink-runtime-web/src/backend.rs) 提供作业、检查点和控制操作，并允许后端单独提供完整作业图、采样和日志。相同的 REST 路径在不同后端下可能显示不同来源的数据。

| 后端 | 作业与执行计划 | 日志来源 |
| --- | --- | --- |
| [`InMemoryBackend`](../../../crates/flink-runtime-web/src/backend/memory.rs) | 在内存中登记作业和提交选项，保留提交的图，模拟槽占用与快照位置。不会启动工作进程或写入快照文件。 | JobManager 与 `tm-0`、`tm-1` 等 TaskManager 共用一份[事件历史](../../../crates/flink-runtime-web/src/backend/log.rs)，最多保留最近 1024 条事件，按组件名称显示。 |
| 直接绑定的 [`DistributedBackend`](../../../crates/flink-runtime-web/src/backend/distributed.rs) | 通过 `DistributedClusterClient` 查询集群、作业和检查点。只有调用 `with_dispatcher` 接入 `DispatcherGateway` 后才能提交原生图。该后端在调用网关前会拒绝带有恢复路径或非空动态属性的请求。 | JobManager 日志按当前作业列表生成状态快照。TaskManager 使用实际注册的资源 ID，日志显示注册信息及空闲槽数、总槽数。 |
| [`RestServer`](../../../crates/flink-cluster/src/rest.rs) 使用的 [`GraphBackend`](../../../crates/flink-cluster/src/rest/job_submit_handler.rs) | 将监控和控制请求委托给分布式后端，在作业详情中补充逻辑顶点。由于该后端没有提供完整作业图，监控服务按顶点顺序推断出一条链。 | 沿用接口的默认实现。TaskManager 按数量生成 `tm-N` 编号，两个日志接口都按当前作业列表生成状态快照。 |

这些日志接口没有读取主机上的进程日志文件。状态快照反映查询时的作业状态，无法用来追溯此前的所有状态变化。

**采样来源**　后端可以通过 `backpressure_sample` 和 `flamegraph_sample` 返回样本。`InMemoryBackend::set_backpressure_sample` 可以注入反压数据。当前 `DistributedBackend` 和 `GraphBackend` 没有提供实时反压或栈采样。缺少样本时，监控服务使用以下规则生成数据。

- 非终态顶点按子任务编号循环使用 `0.05`、`0.25`、`0.75` 作为反压比例。终态顶点的反压比例为 0，空闲比例为 1。
- 火焰图在 `root` 和顶点名称下生成 `StreamTask.processInput`、`StreamTask.waitForInput` 中与所选模式对应的分支。每个分支的样本数取顶点并行度，至少为 1。仅凭这些默认数据无法判断真实的 CPU 热点或阻塞位置。

## 验证

[Web 监控测试](../../../crates/flink-runtime-web/src/tests.rs)覆盖静态资源、提交表单示例、路由别名、反压阈值、火焰图模式和日志截取。[端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) `runtime_web_plan_backpressure_flamegraph_logs_and_spa_e2e` 启动独立的 `WebMonitorServer` 和 `InMemoryBackend`，通过 HTTP 提交原生图并检查计划、采样、日志和首页。该测试未在浏览器中执行前端脚本，也未对生产 TaskManager 进行性能采样。
