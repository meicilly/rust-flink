# Standalone 集群部署

如果你已经有一组固定的服务器，可以直接在这些主机上部署 Rust-Flink。先启动一个 JobManager 接收作业、分配任务槽和协调检查点，再启动一个或多个 TaskManager 注册任务槽并执行子任务。作业结束后，集群继续运行，可以接收下一次提交。

本文给出三种部署方式。选择一种即可，避免多组进程占用同一端口。

| 场景 | 启动方式 | 空闲集群的预期容量 |
| --- | --- | --- |
| 在一台机器上核对配置和日志 | 分别以前台进程启动 `jm.toml` 和 `tm.toml` 对应的服务 | 1 个 TaskManager，4 个槽 |
| 用发行版脚本管理本机后台进程 | `bin/start-cluster.sh` 读取随包提供的默认配置 | 1 个 TaskManager，1 个槽 |
| 在三台机器上提供共享会话 | 每台主机只启动对应角色 | 2 个 TaskManager，共 8 个槽 |

## 准备环境

- 在 Linux x86_64 或 macOS 上准备同一版本的 Rust-Flink。控制节点需要 `flink-jobmanager`，工作节点需要 `flink-taskmanager`，提交和检查作业的机器需要 `flink` 和 `curl`。尚未安装时，参阅[快速入门与本地安装](../../try-flink/local_installation.md)。
- 使用发行版脚本时需要 Bash。后台管理还需要 `nohup` 和支持 `lstart`、`stat` 字段的 `ps`。请让运行用户有权写入日志、进程号和检查点目录。
- 下文的原生命令假定可执行文件已在 `PATH` 中。如果发行版将程序放在 `lib/` 下，可在每个终端进入发行版根目录后执行 `export PATH="$PWD/lib:$PATH"`。所有 `bin/` 命令均从发行版根目录执行。

> **Rust-Flink 说明 / 兼容边界**：部署原生集群、运行 Rust 作业和 SQL、访问 Apache Flink 2.0.0 Web UI 均无需 JDK。只有提取或运行已有的 Java Flink 2.0.0 JAR 时，相关节点才需要 JDK 17+、桥接包和 Flink 运行库。Java 用户代码由进程外 JVM Worker 隔离执行。使用网页上传 JAR 时，JobManager 主机还需要 `unzip`。

## 在单机上以前台进程启动

### 1. 创建两个配置文件

以下命令使用当前用户主目录下的 `rust-flink-local` 作为演练目录。再次执行会覆盖该目录中的同名示例配置。先为 JobManager 设置 RPC、REST 和检查点目录。

```bash
mkdir -p "$HOME/rust-flink-local/checkpoints"
cat > "$HOME/rust-flink-local/jm.toml" <<'TOML'
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
rest.address = "127.0.0.1"
rest.port = 8081
jobmanager.memory.process.size = "1024m"
taskmanager.memory.process.size = "1728m"
heartbeat.timeout = 3000
checkpoint.dir = "./checkpoints"
TOML
```

再为 TaskManager 指定同一个 JobManager 地址，设置本机的资源标识和任务槽数量。工作进程的 RPC 端口设为 `0`，由操作系统分配空闲端口。

```bash
cat > "$HOME/rust-flink-local/tm.toml" <<'TOML'
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = 6123
taskmanager.rpc.address = "127.0.0.1"
taskmanager.rpc.port = 0
taskmanager.resource-id = "tm-local"
taskmanager.numberOfTaskSlots = 4
taskmanager.memory.process.size = "1728m"
heartbeat.interval = 250
TOML
```

心跳间隔和超时都使用整数毫秒。这里 TaskManager 每隔约 250 毫秒发送一次心跳，JobManager 在 3000 毫秒内未收到心跳时会判定该节点超时。配置 `checkpoint.dir` 只指定已完成检查点的存放位置。要定期生成检查点，还需在作业中设置触发间隔，详见[检查点与容错](../../ops/state/checkpoints.md)。

在 Standalone 原生进程中，`jobmanager.memory.process.size` 与 `taskmanager.memory.process.size` 的**默认值均为 `1024 MiB`（`"1024m"`），最小允许值均为 `64 MiB`**（上例将 `taskmanager.memory.process.size` 显式设为 `"1728m"` 以演示容量调整；注意区分 YARN 部署默认 TaskManager `1728m`，以及 Native Kubernetes 部署命令默认 JobManager `1600m` / TaskManager `1728m`）。内存大小支持 `b`、`k`、`kb`、`kib`、`m`、`mb`、`mib`、`g`、`gb`、`gib`（忽略大小写，数字与单位间允许空格，纯数字按字节解析，全部按 `1024` 进制换算），也可在启动命令行使用 `-Dkey=value`、`-D key=value` 或 `--config key=value` 覆盖；配置非法值、`0`、负数或小于 `64 MiB` 时，进程在启动阶段即报错拒绝。若需运行存量 Java JAR，还可按需设置 `jvm.worker.memory.max`（范围 `32 MiB` 至 `75% * taskmanager.memory.process.size`；未配置时按 TaskManager 的 `taskHeap` 预算安全推导，并在拉起 `JvmOperatorWorkerMain` 时透传 `-Xms` / `-Xmx` 且保证 `-Xms <= -Xmx`）。

> **Rust-Flink 说明 / 兼容边界**：原生进程读取显式传入的 TOML 文件（位置参数或 `--config <TOML文件>`），不会自动加载当前目录中的配置文件或发行版的 `config.yaml`。启动常驻服务需要传入 `--serve`，也可以在对应文件顶层设置 `cluster.serve = true`。两者均省略时，进程完成启动自检后退出。

### 2. 先启动 JobManager，再启动 TaskManager

在第一个终端运行以下命令。相对路径 `./checkpoints` 从 JobManager 的工作目录解析。

```bash
cd "$HOME/rust-flink-local" && flink-jobmanager jm.toml --serve
```

看到 `Flink JobManager ready` 后，保持第一个终端运行。在第二个终端检查控制节点能否响应，再启动工作进程。

```bash
curl -fsS http://127.0.0.1:8081/overview &&
  cd "$HOME/rust-flink-local" &&
  flink-taskmanager tm.toml --serve
```

第一次查询时尚无工作节点，`taskmanagers` 为 `0` 是正常现象。看到 `Flink TaskManager ready` 后，再用第三个终端验证注册结果。

如需临时改用其他 REST 端口，可将第一条启动命令中的程序及参数改为 `flink-jobmanager jm.toml --serve --rest-addr 127.0.0.1:18085`，并同步修改后续的浏览器、`curl` 和 `flink -m` 地址。`--rest-addr` 优先于文件中的 `rest.addr`，后者优先于 `rest.address` 和 `rest.port` 的组合。更换 REST 端口不影响 TaskManager 使用的 RPC 端口。

### 3. 检查注册、槽位和作业提交

```bash
curl -fsS http://127.0.0.1:8081/overview
curl -fsS http://127.0.0.1:8081/jobmanager/config
curl -fsS -H 'Accept: application/json' http://127.0.0.1:8081/taskmanagers
flink -m 127.0.0.1:8081 list
```

| 核对项 | 预期结果 |
| --- | --- |
| `/overview` 中的 `taskmanagers` | `1`，表示工作进程已注册 |
| `slots-total` 和 `slots-available` | 无作业时均为 `4` |
| `/jobmanager/config`（及 `/jobs/:id/jobmanager/config`） | 返回 `jobmanager.memory.process.size` 生效字节值（`"1073741824"`） |
| `/taskmanagers`（及 `/taskmanagers/tm-local`） | `id` 为 `tm-local`，`hardware` 与 `memoryConfiguration` 展示按 Flink 2.0.0 模型拆分的 `jvmOverhead`、`jvmMetaspace`、`totalFlinkMemory`、`frameworkHeap`、`frameworkOffHeap`、`managedMemory`、`networkMemory`、`taskOffHeap`、`taskHeap` 真实字节预算 |
| `flink list` | 新集群的运行中和已结束作业列表均为空 |

在浏览器中打开 `http://127.0.0.1:8081/`，可以在概览页和工作节点列表中核对相同的信息。若要指定完整的 Web UI 静态资源，请在启动 JobManager 前将 `FLINK_WEB_UI_DIR` 设为包含 `index.html` 的目录。也可以把 `web-dashboard` 目录放在可执行文件旁。找不到可用资源时会显示内置简版监控页，REST 接口仍可使用。

![Standalone 双工作节点集群的任务槽与作业概览](../../assets/screenshots/standalone_webui_overview.png)

下面提交一个有界的汇总作业，验证集群可以分配和释放任务槽。输入顶点的并行度为 2，提交前应至少有两个可用槽。

```bash
cat > "$HOME/rust-flink-local/jobgraph.json" <<'JSON'
{
  "schema_version": 1,
  "job_name": "集群部署验证",
  "vertices": [
    {"id": "in", "name": "输入", "parallelism": 2, "values": [10, 20, 30, 40]},
    {"id": "out", "name": "合计", "operator": "sum"}
  ],
  "edges": [{"source": "in", "target": "out"}]
}
JSON
flink -m 127.0.0.1:8081 run --job-graph "$HOME/rust-flink-local/jobgraph.json"
flink -m 127.0.0.1:8081 list
curl -fsS http://127.0.0.1:8081/overview
```

默认情况下客户端会跟踪作业直到结束。确认作业状态为 `FINISHED`，且集群空闲时可用槽数恢复为 `4`。命令行显示作业状态，不打印汇总结果。完成演练后，先在 TaskManager 终端按 `Ctrl+C`，再在 JobManager 终端按 `Ctrl+C`。也可以向相应进程发送 `SIGTERM`。

![Web UI 中已完成作业的运行时长与最终状态](../../assets/screenshots/standalone_webui_jobs.png)

## 使用发行版脚本管理后台进程

如果刚才启动了前台进程，请先将其停止。以下命令使用发行版默认的 `conf/config.toml`。脚本会自动传入 `--serve`。

```bash
bin/start-cluster.sh
bin/jobmanager.sh status
bin/taskmanager.sh status
```

`status` 通过进程号和启动时间确认后台进程是否还在运行。返回码 `0` 表示运行中，`1` 表示未运行。工作节点注册可能稍晚于脚本返回，等日志显示就绪后再检查服务。

```bash
curl -fsS http://127.0.0.1:8081/overview
bin/flink -m 127.0.0.1:8081 list
```

发行版的默认配置将 `taskmanager.numberOfTaskSlots` 显式设为 `1`。直接运行 `flink-taskmanager --serve` 并省略该配置时，进程默认提供 `2` 个槽。若要复用前面的四槽示例，可先用 `bin/stop-cluster.sh` 停止默认集群，再分别指定配置路径。示例中的检查点目录为相对路径，因此先切换到演练目录。

```bash
FLINK_HOME="$PWD"
cd "$HOME/rust-flink-local" &&
  "$FLINK_HOME/bin/jobmanager.sh" start "$PWD/jm.toml" &&
  "$FLINK_HOME/bin/taskmanager.sh" start "$PWD/tm.toml"
cd "$FLINK_HOME"
```

后台进程的标准输出和错误默认追加到 `log/flink-jobmanager.log`、`log/flink-taskmanager.log`。修改文件后需要重启对应进程。若将进程交给外部服务管理器，可以改用 `bin/jobmanager.sh start-foreground` 或 `bin/taskmanager.sh start-foreground`，由服务管理器负责监控和停止进程。

| 环境变量 | 默认目录 | 用途 |
| --- | --- | --- |
| `FLINK_HOME` | `bin/` 的上一级 | 发行版根目录 |
| `FLINK_BIN_DIR` | `$FLINK_HOME/bin` | 优先搜索原生可执行文件，找不到时再查找 `$FLINK_HOME/lib` |
| `FLINK_CONF_DIR` | `$FLINK_HOME/conf` | 未显式传入配置路径时，在这里查找 `config.toml` |
| `FLINK_LOG_DIR` | `$FLINK_HOME/log` | 后台进程日志 |
| `FLINK_PID_DIR` | `$FLINK_LOG_DIR` | 后台进程的 PID 和启动时间文件 |

完成作业处理后，执行以下命令。脚本先停止本机 TaskManager，再停止本机 JobManager。启停时应使用同一组目录变量。

```bash
bin/stop-cluster.sh
```

> **Rust-Flink 说明 / 兼容边界**：`bin/start-cluster.sh` 和 `bin/stop-cluster.sh` 只管理执行脚本的这台机器，不会读取工作节点清单并通过 SSH 在其他主机上启停进程。多机部署时，请在各台主机上分别调用角色脚本。每个 PID 目录中每种角色只跟踪一个后台实例。

## 在多台主机上部署

下面将 JobManager 和两个 TaskManager 部署在三台主机上。请将示例内网地址替换为实际地址，并在各台机器的发行版根目录执行相应命令。示例使用固定的工作节点 RPC 端口，便于限制防火墙规则。

| 主机 | 服务和监听端口 | 允许访问的来源 |
| --- | --- | --- |
| `10.0.0.10` | JobManager RPC `6123` | 两台工作节点 |
| `10.0.0.10` | REST 与 Web UI `8081` | 授权的提交端、监控端和管理终端 |
| `10.0.0.21` 和 `10.0.0.22` | 各自的 TaskManager RPC `6122` | JobManager |

每个 RPC 地址都必须能绑定到所在主机，且对端能够连接。若工作节点保留默认的 `127.0.0.1`，JobManager 就无法通过该地址向远端下发任务。请将管理接口限制在受信网络，访问控制建议见[安全配置指南](../security/overview.md)。

### 1. 在控制节点启动 JobManager

示例使用运行用户主目录下的检查点目录。生产环境请将其换成持久存储上的绝对路径，确保 JobManager 具有读写权限。

```bash
mkdir -p "$HOME/rust-flink-cluster/checkpoints"
cat > "$HOME/rust-flink-cluster/jm.toml" <<TOML
jobmanager.rpc.address = "10.0.0.10"
jobmanager.rpc.port = 6123
rest.address = "10.0.0.10"
rest.port = 8081
jobmanager.memory.process.size = "1024m"
taskmanager.memory.process.size = "1728m"
checkpoint.dir = "$HOME/rust-flink-cluster/checkpoints"
TOML
bin/jobmanager.sh start "$HOME/rust-flink-cluster/jm.toml"
bin/jobmanager.sh status
```

确认 `curl -fsS http://10.0.0.10:8081/overview` 成功后，再启动工作节点。

### 2. 在两台工作节点分别启动 TaskManager

先在每台主机的终端中设置本机地址。第一台执行 `TM_IP=10.0.0.21`，第二台执行 `TM_IP=10.0.0.22`。然后在各自的同一终端执行以下命令，用本机地址生成唯一的资源标识。

```bash
mkdir -p "$HOME/rust-flink-cluster"
cat > "$HOME/rust-flink-cluster/tm.toml" <<TOML
jobmanager.rpc.address = "10.0.0.10"
jobmanager.rpc.port = 6123
taskmanager.rpc.address = "${TM_IP:?请先设置本机地址}"
taskmanager.rpc.port = 6122
taskmanager.resource-id = "tm-$TM_IP"
taskmanager.numberOfTaskSlots = 4
taskmanager.memory.process.size = "1728m"
TOML
bin/taskmanager.sh start "$HOME/rust-flink-cluster/tm.toml"
bin/taskmanager.sh status
```

### 3. 从管理终端检查集群

```bash
curl -fsS http://10.0.0.10:8081/overview
curl -fsS http://10.0.0.10:8081/taskmanagers
flink -m 10.0.0.10:8081 list
```

工作节点列表应包含 `tm-10.0.0.21` 和 `tm-10.0.0.22`。两个节点各提供 4 个槽，集群概览应显示 `taskmanagers` 为 `2`、`slots-total` 为 `8`。若需要增加容量，在新主机上重复工作节点的步骤，为它指定新的地址和资源标识。增加空闲槽不会自动改变现有作业的并行度。

![两个 TaskManager 的心跳时间、空闲任务槽与内存信息](../../assets/screenshots/standalone_webui_taskmanagers.png)

## 维护和故障排查

计划停机时，先用 `flink list` 确认运行中的作业。对需要保留状态的作业，可按[保存点指南](../../ops/state/savepoints.md)使用 `flink savepoint` 的 `--cancel` 选项，确认保存点成功并记录返回的路径。保存点目录和检查点目录必须彼此独立，不能互相包含。下线工作节点前确认其上没有运行中的子任务。多机全部停机时，在各工作节点执行 `bin/taskmanager.sh stop`，最后在控制节点执行 `bin/jobmanager.sh stop`。

| 现象 | 先检查什么 |
| --- | --- |
| 启动后立即退出或报错退出 | 核对 `--serve`、配置文件路径、监听端口，以及进程内存是否满足最小 `64 MiB`（或 `jvm.worker.memory.max` 是否在 `32 MiB`～`75%` 预算范围内）。后台启动时查看对应角色日志 |
| REST 可以访问，但没有注册的工作节点 | 核对工作节点配置的 JobManager RPC 地址、端口和双向网络。修复后重新启动已退出的工作进程 |
| 进程在运行，但没有就绪日志 | 检查环境变量 `RUST_LOG` 和 `log.level` 是否过滤了信息级日志，再查询 `/overview` |
| 提交作业返回 `HTTP 503` 或无法分配槽位 | 核对 `slots-available`、各节点 `freeSlots`，以及主机日志是否达到 `85%` RSS 软水位背压（`Process under memory pressure, pausing admission`） |
| 进程以退出码 `137` 退出 | 查看角色日志是否出现 `Process RSS hard limit reached`（达到 `100%` 硬上限受控退出），或核查外层 `cgroup` / `systemd` 是否触发了 OOM |

> **Rust-Flink 说明 / 兼容边界**：Standalone 不会向资源调度器申请容器。Linux 下的常驻原生进程**不使用 `RLIMIT_AS`**，而是每 **`500 ms`** 采样 `/proc/self/status` 的 `VmRSS`：达到 **`85%` 软水位**时告警并触发背压（JobManager 拒接新作业返回 `HTTP 503`，TaskManager 拒接新任务/槽位，回落至 `85%` 以下后自动恢复）；达到 **`100%` 硬上限**时记录诊断日志并受控退出，退出码为 **`137`**。由于 RSS 护栏仅监控当前单个原生进程（不包含进程外 `JvmOperatorWorkerMain` 子进程），示例在两份配置文件中同步写入相同的 TaskManager 预算以便推导 JVM Worker 堆大小，生产部署请按[内存配置总览](../memory/setup_mem.md)与[内存调优指南](../memory/mem_tuning.md)为原生进程和并发子进程留出空间，并配合 `cgroup` 或 `systemd` 的 `MemoryMax` 施加整组硬限制。

如需在控制节点故障后继续接收作业，请按[高可用部署指南](../ha/overview.md)为多个 JobManager 设置共享存储和主备选举。更多启动参数与默认值见[配置参考](../config.md)。
