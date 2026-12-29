# Standalone 集群部署

本页介绍如何在本机启动一个 JobManager 和一个或多个 TaskManager，检查执行器注册情况，并通过 Rust 客户端提交并行计数作业。每个组件在独立的进程中运行，进程之间通过 TCP RPC 通信。

- **JobManager** 启动 `DistributedResourceManager` 和 `DistributedJobMaster`，负责管理任务槽、部署任务、协调检查点和处理任务故障。
- **TaskManager** 启动 `DistributedTaskExecutor`，向 ResourceManager 注册任务槽，定期发送心跳并执行分配到本进程的子任务。

> **适用范围**　当前集群只接收 `DistributedJobSpec` 描述的并行计数作业，没有通用作业提交 CLI。M5-Step1 已签收，`flink-cluster` 直连 `flink-runtime-web`，通过 [REST API v1](../../cli.md#选择服务端) 和 Web UI 提供作业监控。单独取消作业时调用原生 `cancel_job` RPC，作业进入 `JobStatus::Canceled` 并释放任务槽（Slot）。
>
> 要从同一个入口启动会话或应用集群，请参阅[容器与 Docker 集群入口](docker.md)。[本地流式 WordCount](../../../../examples/README.md) 使用进程内调度器，无需启动集群。

## 环境要求

从源码构建需要 Rust 1.85 及以上版本和 Cargo。运行集群时，进程需要能够监听本机 TCP 端口。默认配置使用回环地址，适合同一台主机上的多个进程。

在工作区根目录执行以下命令，构建两个程序。

```bash
cargo build --locked -p flink-cluster --bins
```

下文使用 Cargo 默认的 `target/debug/` 目录。如果设置了 `CARGO_TARGET_DIR`，请使用相应目录下的 `debug/`。

## 启动模式与命令行参数

[`flink-jobmanager`](../../../../crates/flink-cluster/src/bin/flink-jobmanager.rs) 和 [`flink-taskmanager`](../../../../crates/flink-cluster/src/bin/flink-taskmanager.rs) 共用 [`bootstrap` 入口](../../../../crates/flink-cluster/src/lib.rs)。两个程序都接受一个可选的 TOML 文件路径和 `--serve`，顺序任意。

```text
flink-jobmanager [<TOML 文件路径>] [--serve] [--rest-addr HOST:PORT]
flink-taskmanager [<TOML 文件路径>] [--serve]
```

| 模式 | 启用条件 | 行为 |
| --- | --- | --- |
| M0 引导（bootstrap） | 未传 `--serve`，且 `cluster.serve` 和顶层的 `serve` 均未启用 | 读取配置、初始化日志，记录 `Flink M0 bootstrap complete` 后退出，不绑定 RPC 端口。 |
| 常驻 TCP RPC | 传入 `--serve`，或将 `cluster.serve` 或顶层的 `serve` 设为 `true` | 在 Tokio 的 `current_thread` 运行时上启动相应服务，等待关闭信号。 |

程序将第一个位置参数作为文件路径。可以通过 `--rest-addr HOST:PORT` 覆盖 JobManager 的 [REST 监听地址](../../config.md#rest-监听地址)。省略路径时使用空配置，不会自动读取当前目录的 `flink.toml`。传入 `--serve` 时，即使配置中有 `cluster.serve = false`，进程也会进入常驻模式。

要检查两个程序能否完成引导，可以不带参数分别执行它们。

```bash
target/debug/flink-jobmanager
target/debug/flink-taskmanager
```

在默认日志级别下，两次输出都包含 `Flink M0 bootstrap complete`，`role` 分别为 `JobManager` 和 `TaskManager`。[进程引导测试](../../../../crates/flink-it/tests/m2_process_smoke.rs)还覆盖了传入 TOML 文件后记录引导消息并正常退出的场景。

## 配置集群

在本机使用默认地址和端口时，可以直接跳到下一节，使用 `--serve` 启动进程。如需自定义配置，可将以下内容保存为 `flink.toml`。这个例子启用常驻模式，并将已完成的检查点保存到本地文件系统。

```toml
cluster.serve = true
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
taskmanager.rpc.address = "127.0.0.1"
taskmanager.rpc.port = 0
taskmanager.numberOfTaskSlots = 2
heartbeat.timeout = 3000
heartbeat.interval = 250
checkpoint.dir = "./checkpoints"
log.level = "info"
```

两个进程按启动模式和角色读取以下配置。RPC、任务槽、心跳和检查点目录配置只在常驻模式下生效。端口取值范围为 `0..=65535`，心跳时间使用整数毫秒。

| TOML 键 | 默认值 | 读取进程 | 说明 |
| --- | --- | --- | --- |
| `cluster.serve` | `false` | 两者 | 是否启动常驻 TCP RPC 服务。传入 `--serve` 时跳过此键的解析。 |
| `jobmanager.rpc.address` | `"127.0.0.1"` | 两者 | JobManager 的绑定地址，也是 TaskManager 发现管理端点时使用的地址。 |
| `jobmanager.rpc.port` | `6123` | 两者 | JobManager 的监听端口。TaskManager 需要使用实际监听端口。 |
| `taskmanager.rpc.address` | `"127.0.0.1"` | TaskManager | 当前执行器的 RPC 绑定地址。 |
| `taskmanager.rpc.port` | `0` | TaskManager | 当前执行器的监听端口。`0` 表示由操作系统分配可用端口。 |
| `taskmanager.numberOfTaskSlots` | `2` | TaskManager | 本进程注册的任务槽数，必须是大于 0 的 `u32`。 |
| `heartbeat.timeout` | `3000` ms | JobManager | 自注册或上次心跳起判定执行器超时的时长，必须大于 0。 |
| `heartbeat.interval` | `250` ms | TaskManager | 两次心跳调用之间的等待时间，必须大于 0。 |
| `checkpoint.dir` | 未设置 | JobManager | 设置后使用 `<checkpoint.dir>/<job_id>/`。相对路径从 JobManager 的工作目录解析。 |
| `log.level` | `"info"` | 两者 | tracing 日志过滤表达式。环境变量 `RUST_LOG` 的优先级更高。 |

`checkpoint.dir` 未设置时，JobManager 将已完成的检查点保存在内存中。两种存储都为每个作业保留 ID 最大的 2 个已完成检查点。设置目录不会自动触发检查点。详见[配置参考](../../config.md)和[检查点与容错](../../../ops/state/checkpoints.md)。

## 启动集群

### 启动 JobManager

在第一个终端中执行以下命令。

```bash
target/debug/flink-jobmanager --serve
```

JobManager 的 RPC 地址默认为 `127.0.0.1:6123`，REST 地址默认为 `127.0.0.1:8081`。ResourceManager 和 JobMaster 共用一个 `TcpRpcService`。看到 `Flink JobManager ready` 后，可通过日志中的 `rest` 地址访问 Web UI。

### 启动 TaskManager

在第二个终端中执行以下命令，保持 JobManager 运行。

```bash
target/debug/flink-taskmanager --serve
```

TaskManager 先绑定自己的 RPC 端口，再通过 `ClusterLeaders::discover` 向 JobManager 查询管理端点和会话标识。注册成功后，日志中会出现 `Flink TaskManager ready`，并列出 `task_executor`、`resource_manager` 和 `slots`。

如需使用上面的 `flink.toml`，在两个终端中分别用以下命令替换对应的启动命令。文件中已启用 `cluster.serve`，可以省略 `--serve`。

```bash
target/debug/flink-jobmanager flink.toml
target/debug/flink-taskmanager flink.toml
```

也可以显式传入 `--serve`。例如，`flink-taskmanager --serve flink.toml` 与 `flink-taskmanager flink.toml --serve` 等效。

### 添加 TaskManager

在新终端中再次运行 TaskManager 启动命令即可。使用默认端口 `0` 时，操作系统会为新进程分配端口。若指定固定端口，同一主机上绑定同一地址的各个 TaskManager 需使用不同端口。两个默认配置的 TaskManager 共提供 4 个任务槽。

跨主机运行时，将 `jobmanager.rpc.address` 设为 JobManager 可以绑定且所有 TaskManager 可访问的地址。每台主机上的 `taskmanager.rpc.address` 也要能从 JobManager 访问，以便 JobMaster 连接执行器并下发任务。回环地址只适用于本机通信。

## 提交并行计数作业

[`DistributedClusterClient`](../../../../crates/flink-runtime-control/src/distributed.rs) 提供执行器查询、作业提交、检查点触发和作业状态查询接口。以下 Rust 函数使用默认的 JobManager 地址。调用方需在 Tokio 运行时中传入已绑定的 `TcpRpcService`，并在使用客户端期间保持该服务运行。

```rust
use flink_core::JobID;
use flink_rpc::TcpRpcService;
use flink_runtime_control::{ClusterLeaders, DistributedClusterClient, DistributedJobSpec};
use rh_common_error::Result;

pub async fn submit_counter(rpc: &TcpRpcService) -> Result<(DistributedClusterClient, JobID)> {
    let address = ([127, 0, 0, 1], 6123).into();
    let leaders = ClusterLeaders::discover(rpc, address).await?;
    let client = DistributedClusterClient::connect(rpc, &leaders).await?;
    let job_id = client
        .submit_job(DistributedJobSpec {
            job_id: JobID::new(),
            name: "parallel counter".into(),
            parallelism: 2,
            target_count: 80,
            step_delay_ms: 5,
        })
        .await?;
    Ok((client, job_id))
}
```

每个子任务独占一个任务槽，独立累加从 1 到 `target_count` 的整数。`step_delay_ms` 指定相邻两次累加之间的等待时间。[控制面测试](../../../../crates/flink-runtime-control/src/tests/distributed.rs)使用上述参数，两个子任务的最终结果均为 `3240`。提交成功返回作业 ID，此时作业可能仍在运行。

示例中的 `JobID::new()` 每次生成新的作业 ID。要在 JobManager 重启后从原来的检查点目录恢复计数作业，请保留并复用原作业 ID 和并行度。在同一个 JobMaster 上重复提交相同的作业 ID 会返回 `job already submitted`。

| 客户端调用 | 用途 |
| --- | --- |
| `client.list_task_executors().await?` | 查看已注册执行器的地址、总槽数 `num_slots` 和空闲槽数 `free_slots`。 |
| `client.trigger_checkpoint(job_id).await?` | 在作业运行期间手动触发检查点，成功后返回检查点 ID。 |
| `client.query_job_status(job_id).await?` | 查询 `DistributedJobReport`，其中包括作业状态、检查点 ID 列表、故障恢复次数、恢复所用的检查点和各子任务的输出。 |

`submit_job` 只接受 `DistributedJobSpec`，不能直接提交任意 `JobGraph`。计数任务没有输入分区。JobMaster 通过 `TcpTaskExecutorGateway` 向执行器部署和取消任务，并传递检查点请求及通知。

## 停止集群

在各终端中按 `Ctrl-C`。在 Unix 上也可以向相应进程发送 `SIGTERM`。进程收到关闭信号后关闭 RPC 服务并退出。

在作业运行期间停止 TaskManager，可能触发故障恢复。ResourceManager 按 `heartbeat.timeout` 的三分之一检查一次心跳，检查间隔最短为 1 ms。执行器超时后，JobMaster 会尝试在剩余槽位上重新部署受影响的子任务。恢复步骤见[检查点与容错](../../../ops/state/checkpoints.md)。

## 高可用性

`ClusterLeaders::discover` 从指定的 JobManager 查询当前端点和会话标识。客户端连接 ResourceManager 和 JobMaster 时使用相应的会话令牌。当前没有高可用（HA）Leader 选举服务，[`LeaderElection`、`LeaderElectionService` 和 `LeaderRetrievalService`](../../../../crates/flink-runtime-control/src/leadership.rs) 仍只有 Trait 定义。JobManager 退出后需要手动重启并重新提交作业。

## 常见问题

- **进程打印引导消息后立即退出。** 检查是否传入了 `--serve`，或是否显式传入了包含 `cluster.serve = true` 的 TOML 文件。
- **TaskManager 找不到 JobManager。** 检查 JobManager 的就绪日志、监听地址和实际端口。发现端点失败时，TaskManager 在 10 s 的重试窗口内等待 100 ms 后再试。单次连接和 `get_leaders` 调用各有独立的超时限制，总耗时可能超过 10 s。
- **没有看到就绪日志。** 引导和就绪日志均为 `INFO` 级别。请检查 `RUST_LOG` 和 `log.level`，并确认进程仍在运行。
- **提交时提示槽位不足。** 检查所有已注册执行器的空闲槽数之和。若小于作业并行度，增加 TaskManager，或在提交新作业时降低并行度。
