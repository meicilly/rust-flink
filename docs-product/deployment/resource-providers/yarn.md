# Apache YARN 部署

在已有的 YARN 集群上，先确定作业是否要共用一个长期运行的 JobManager。多个作业需要分批提交时，可以启动会话。希望单个作业独占应用、结束后归还资源时，可以使用应用模式。

| 部署模式 | 创建集群 | 提交作业 | 作业结束后 |
| --- | --- | --- | --- |
| 会话模式（Session） | `flink yarn-session` | 向返回的 REST 地址执行 `flink run -t remote` | 释放空闲工作容器，保留会话 |
| 应用模式（Application） | `flink yarn-application --job-graph` 后接本地作业图路径 | 作业图随应用分发，启动时执行一次 | 关闭 REST 和 RPC 服务，向 YARN 报告终态并注销 |

客户端向资源管理器（ResourceManager，简称 RM）提交应用。YARN 在首个容器内启动 `flink-yarn-am`，该进程作为应用管理器（ApplicationMaster，简称 AM），承担 JobManager 的职责。作业需要更多任务槽时，AM 向 RM 申请容器，再通知节点管理器（NodeManager，简称 NM）启动 `flink-taskmanager`。

> **Rust-Flink 说明 / 兼容边界**：原生作业使用 Rust-Flink 可执行文件和 JSON 作业图，无需为 Rust-Flink 进程安装 JDK。独立部署命令 `flink yarn-application` 的 `--job-graph` 接受作业图，不能把 Java JAR 路径直接填入该选项。直接运行存量 Java Flink 2.0.0 JAR 时，提取和执行用户代码的节点需具备 JDK 17+ 及桥接依赖。

## 准备工作

- 在提交机安装 `flink`、`flink-yarn-am` 和 `flink-taskmanager`。默认从 `flink` 原生可执行文件所在目录查找另外两个程序。确保它们能在目标节点上执行。
- 选择可提交的队列，检查 AM 和工作容器需要的内存及虚拟核心数。提交机需要访问 RM REST v1 和暂存目录，工作节点需要读取暂存文件并连接 AM 公布的 RPC 地址。
- 使用 HDFS 暂存时，确认提交端能访问 WebHDFS 及重定向后的数据节点。受保护的集群应提前准备委派令牌或 SPNEGO 票据，见[安全配置指南](../security/overview.md)。
- 以下示例使用 Bash、`curl` 和 `jq`，假定三个原生程序均在 `PATH` 中。请在同一个终端执行，按环境替换 RM、HDFS 和 WebHDFS 地址。

> **Rust-Flink 说明 / 兼容边界**：原生 AM 的默认启动方式依赖兼容的 HTTP/JSON 网关。除了 RM 的应用提交接口，还需提供 AM 与 RM 间的注册、分配、释放接口，以及 NM 的容器启停接口。仅能打开 RM 网页不足以确认这些接口可用。采用 Hadoop 原生 RPC 直连的部署须另行接入相应的传输和认证服务。

```bash
export RM_URL=http://rm.example.org:8088
export STAGING_DIR=hdfs://namenode.example.org:8020/tmp/rust-flink
export FLINK_YARN_WEBHDFS_ENDPOINT=http://namenode.example.org:9870
export QUEUE=default
```

`STAGING_DIR` 指向各节点可访问的共享目录。这里的 `8020` 是示例 HDFS 地址中的端口，`9870` 是示例 WebHDFS 端口。如果 HDFS URI 使用逻辑服务名或 RPC 端口，应像上面这样单独指定实际的 WebHDFS 地址。

### 离线检查部署计划

以下命令可单独执行，无需连接 YARN。它按两个槽、两个虚拟核心规划每个工作容器。

```bash
flink yarn-session --queue default \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  -Dyarn.containers.vcores=2 \
  --taskmanager-slots 2 --dry-run --output json
```

确认 `result.status` 为 `validated`，并核对 `spec.jobmanager_memory_mb`、`spec.taskmanager_memory_mb` 和 `spec.taskmanager_slots`，应分别为 `1024`、`1728` 和 `2`。离线检查不会申请资源、验证凭据或打开作业图文件。单独使用 `--output json` 只改变输出格式，仍会实际部署。

![YARN 会话模式与应用模式离线部署计划 JSON 校验输出](../../assets/screenshots/yarn_deployment_plan_cli.png)

### 准备一份两槽作业图

在空的工作目录中创建 `jobgraph.json`。输入顶点有两个并行子任务，下游汇总各分区的结果。会话和应用两种模式均可使用此文件。

```bash
cat > jobgraph.json <<'JSON'
{
  "schema_version": 1,
  "job_name": "分区求和",
  "vertices": [
    {"id": "source", "name": "输入", "parallelism": 2, "values": [2, 5, 11, 3]},
    {"id": "total", "name": "合计", "operator": "sum"}
  ],
  "edges": [{"source": "source", "target": "total"}]
}
JSON

flink-yarn-am --dry-run --mode application \
  --rm-endpoint "$RM_URL" --job-graph jobgraph.json
```

`flink-yarn-am --dry-run` 会读取并校验作业图，不绑定端口，也不注册 AM。正式部署由 YARN 管理 AM 的生命周期，无需手工启动第二个 AM。

## 启动和复用会话

先部署会话。命令会申请实际资源，返回结果保存在当前目录，便于后续查询和下线。

```bash
flink yarn-session \
  --rm-endpoint "$RM_URL" --staging-dir "$STAGING_DIR" \
  --queue "$QUEUE" --application-name rust-flink-session \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  -Dyarn.containers.vcores=2 --taskmanager-slots 2 \
  --output json > yarn-session.json

jq '.result' yarn-session.json
SESSION_ID=$(jq -er '.result.application_id' yarn-session.json)
SESSION_URL=$(jq -er '.result.rest_endpoint' yarn-session.json)
```

`SESSION_ID` 是 YARN 应用标识，`SESSION_URL` 是 Flink REST 地址。客户端优先采用 RM 报告中的有效跟踪地址。AM 尚未注册时，返回的地址可能带有 `/proxy/<应用标识>` 前缀，请保留完整前缀。

等 RM 显示应用已运行后，先检查会话是否就绪，再提交作业。

```bash
curl -fsS "${SESSION_URL%/}/overview"
flink run -t remote -m "$SESSION_URL" --job-graph jobgraph.json
flink -m "$SESSION_URL" list
```

`/overview` 返回集群概况后即可提交。空闲会话可以暂时没有已注册的 TaskManager。提交时，AM 按缺少的任务槽申请工作容器。示例作业完成后，`list` 应显示 `FINISHED`。再次执行 `flink run -t remote` 会复用同一会话。

> **Rust-Flink 说明 / 兼容边界**：`flink run -t yarn-session` 会新建会话，等待 `/overview` 可用后再提交作业。即使另传 `-m`，也会创建新集群。复用现有会话时使用 `-t remote -m`，地址只指向 Flink REST 服务。连接 YARN RM 使用 `--rm-endpoint`。

## 为单个作业启动应用

应用模式会创建另一个 YARN 应用。以下两种方式任选其一，避免重复运行同一份作业。

**需要保存结构化部署结果时**，使用独立部署子命令。作业图和原生可执行文件一起暂存，AM 启动后直接执行作业。

```bash
flink yarn-application \
  --rm-endpoint "$RM_URL" --staging-dir "$STAGING_DIR" \
  --queue "$QUEUE" --application-name rust-flink-sum \
  --jobmanager-memory 1024m --taskmanager-memory 1728m \
  --taskmanager-slots 2 -Dyarn.containers.vcores=2 \
  --job-graph jobgraph.json --output json > yarn-application.json

APP_ID=$(jq -er '.result.application_id' yarn-application.json)
curl -fsS "${RM_URL%/}/ws/v1/cluster/apps/$APP_ID" | jq '.app | {state, finalStatus, diagnostics}'
```

**需要由作业客户端提交时**，使用 `flink run`。以下示例加上 `-d`，部署成功后即返回。去掉 `-d` 可跟踪作业状态。

```bash
flink run -t yarn-application -d \
  --rm-endpoint "$RM_URL" --staging-dir "$STAGING_DIR" \
  --queue "$QUEUE" --taskmanager-slots 2 \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  -Dyarn.containers.vcores=2 --job-graph jobgraph.json
```

部署成功只表示应用已提交。短作业可能在首次轮询前已经完成，AM 此时已关闭 REST 服务。请用应用标识查询 RM 的 `state`、`finalStatus` 和 `diagnostics`，确认终态后再决定是否重试。使用 `--from-savepoint` 恢复时，目标路径需由 AM 容器访问，提交机本地目录不会随作业图自动上传。

## 规划容器资源

| 部署配置键 | 默认值 | 用途 |
| --- | --- | --- |
| `jobmanager.memory.process.size` | `1024m` | AM 容器的内存申请量，可用 `--jobmanager-memory` 指定 |
| `yarn.appmaster.vcores` | `1` | AM 容器的虚拟核心数，须为正整数 |
| `taskmanager.memory.process.size` | `1728m` | 每个工作容器的内存申请量，可用 `--taskmanager-memory` 指定 |
| `taskmanager.numberOfTaskSlots` | `1` | 每个工作容器的任务槽数，可用 `--taskmanager-slots` 指定 |
| `yarn.containers.vcores` | `-1` | 省略或设为 `-1` 时采用每个 TaskManager 的槽数，也可指定正整数 |

例如，作业需要 5 个槽，当前无空闲槽，每个 TaskManager 提供 2 个槽，就需要 3 个工作容器。按示例配置计算，连同 AM 共申请 `1024 + 3 × 1728 = 6208 MiB` 和 `1 + 3 × 2 = 7` 个虚拟核心。队列与节点必须同时满足内存和虚拟核心要求。增加槽数会增加同一容器内的并发量，不会按槽数自动放大该容器的内存。

建议始终带上 `m` 或 `g`，例如 `2048m` 与 `2g` 等价。部署命令会把这两个内存键的无单位整数按 MiB 换算。直接由 YARN 读取的原始配置中，无单位整数按字节解析。命令行同时提供命名选项和同名 `-D` 配置时，以 `-D` 为准。

> **Rust-Flink 说明 / 兼容边界**：`-Dtaskmanager.memory.process.size=1728m` 在提交时设置每个工作容器的资源规格。原生 AM 按 YARN 实际分配的内存向工作容器注入 `FLINK_TASKMANAGER_MEMORY_PROCESS_SIZE`。容器配额不等于单个进程的常驻内存或 JVM 堆上限。运行进程外 JVM Worker 时，应同时核算原生内存、各子进程的堆和非堆开销，参见[内存配置总览](../memory/setup_mem.md)。

## 暂存、重试与下线

**暂存文件。** 每次应用使用 `<暂存根目录>/.flink/<应用标识>`。容器内的 `./flink-jobmanager` 可以是本地化后的 `flink-yarn-am`。若程序不在提交端的默认目录，可通过 `--am-binary` 和 `--tm-binary` 分别指定本地文件或已上传的 `hdfs://` 地址。公用程序应存放在各次应用的暂存目录之外。提交失败时客户端尝试回滚，成功提交的文件应等应用不再重试或恢复后再清理。

**重试范围。** 工作容器被抢占后，AM 重新申请容器，不计入失败次数。内存超限或 NM 启动失败会计入本次 AM 尝试的失败次数。`yarn.maximum-failed-containers` 默认为 `3`，达到上限时本次应用失败。AM 自身使用 `yarn.application-attempts`，默认 `1`，开启高可用后默认 `2`。AM 重试只负责重新启动，作业恢复还依赖可用的状态和元数据，详见[高可用部署指南](../ha/overview.md)。

**停止会话。** 先用 `flink -m "$SESSION_URL" list` 清点运行中的作业。需要保留状态时，先在 AM 可写的独立目录创建保存点并停止相应作业。确认所有使用者都已退出后，在 RM 控制台按 `SESSION_ID` 终止该会话。取消单个作业不会关闭整个会话。

| 现象 | 优先检查 |
| --- | --- |
| 应用一直处于 `ACCEPTED` | 队列是否能同时满足 AM 的内存、虚拟核心数和节点标签要求 |
| AM 启动后注册失败 | RM 地址、认证信息和 AM 至 RM 的网关接口是否可用 |
| 提交后迟迟没有任务槽 | 工作容器的资源规格、NM 启动日志、工作节点至 AM 的 RPC 连通性 |
| 暂存失败 | WebHDFS 地址是否误填为 RPC 端口，提交机能否访问重定向目标，目录是否可写 |
| 提交结果不明确 | 先按应用名称和标识查询 RM，避免重复提交，再检查[配置项参考](../config.md)中的连接与重试设置 |
