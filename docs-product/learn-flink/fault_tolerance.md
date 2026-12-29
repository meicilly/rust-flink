# 容错与状态恢复实战

假设一个任务已经累加了从 1 到 100 的整数，累计值是 5050。此时工作节点离线，接手的任务需要从 101 继续读，并在 5050 的基础上继续加。只恢复读到的位置或累计值中的一项，就可能漏算或重复计算。

本节用两个并行子任务做一次演练。先让集群在工作节点离线后自动接管任务，再主动停止作业，从指定的快照恢复。两次恢复都可以在网页控制台（Web UI）中核对。

| 需要解决的问题 | 使用的快照 | 恢复时看什么 |
| --- | --- | --- |
| 工作节点突然离线 | 作业周期性生成的检查点（Checkpoint） | 原作业编号保持不变，受影响的任务从最近完成的检查点恢复 |
| 计划停机后重新提交 | 主动创建的保存点（Savepoint） | 新作业的恢复记录指向停机时生成的保存点 |

## 1. 准备检查点和保存点目录

先按[快速入门与本地安装](../try-flink/local_installation.md)启动本地独立集群。保留一个 JobManager 和一个提供 4 个任务槽的 TaskManager（`tm-0`），确认没有其他作业在运行。打开两个 Bash 终端，都进入源码根目录。终端一使用 `curl` 查询状态、用 `awk` 提取作业编号，终端二只运行临时工作节点。

在终端一确认集群状态，并准备保存点的父目录。后续操作会继续使用这里定义的变量。

```bash
WORK=/tmp/rust-flink-quickstart
REST=127.0.0.1:18085
mkdir -p "$WORK/savepoints"
curl -fsS "http://$REST/overview"
./target/release/flink -m "$REST" list
```

快速入门的 `jm.toml` 已包含以下配置。使用自己的配置时，请在启动 JobManager 前设置该目录。修改已有配置后需重启相应进程。

```toml
[checkpoint]
dir = "/tmp/rust-flink-quickstart/checkpoints"
```

状态后端维护计算中的数据，`checkpoint.dir` 决定已完成的检查点存放在哪里，触发频率则由作业指定。这里将检查点和保存点放在两个同级目录，方便各自管理。

> **Rust-Flink 说明 / 兼容边界**：本地独立集群的 JobManager 接受本地路径或绝对的 `file:///` 路径。未设置检查点目录时，已完成的检查点只保存在内存中，JobManager 重启后会丢失。保存点父目录与检查点目录不能相同，也不能互相包含。两处都要允许 JobManager 读写。`/tmp` 只适合本地练习。

## 2. 增加一个临时工作节点

在**终端二**运行以下命令。临时节点连接同一个 JobManager，使用独立的资源标识和一个任务槽。将自身的远程调用端口设为 `0`，系统会分配空闲端口。

```bash
cat > /tmp/rust-flink-quickstart/conf/tm-drill.toml <<'TOML'
[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[taskmanager]
resource-id = "tm-drill"
numberOfTaskSlots = 1

[taskmanager.rpc]
address = "127.0.0.1"
port = 0
TOML

./target/release/flink-taskmanager /tmp/rust-flink-quickstart/conf/tm-drill.toml --serve
```

看到 `Flink TaskManager ready` 后，保持该进程在前台运行。回到**终端一**，确认 `taskmanagers` 为 2，`slots-total` 和 `slots-available` 均为 5。

```bash
curl -fsS "http://$REST/overview"
```

## 3. 让作业定期生成检查点

下面的有界计数作业有两个并行子任务，每个子任务从 1 开始累加到 10000。每步等待 100 毫秒，给你留出约 17 分钟操作。作业每隔 5 秒尝试生成一次检查点，单次请求的超时时间为 5 秒。

```bash
cat > "$WORK/counter.json" <<'JSON'
{
  "schema_version": 1,
  "job_name": "计数恢复演练",
  "target_count": 10000,
  "step_delay_ms": 100,
  "checkpoint": {
    "enabled": true,
    "interval_ms": 5000,
    "timeout_ms": 5000
  },
  "vertices": [
    {"id": "counter", "name": "并行累加", "parallelism": 2}
  ],
  "edges": []
}
JSON

SUBMISSION=$(./target/release/flink -m "$REST" run -d "$WORK/counter.json")
printf '%s\n' "$SUBMISSION"
JOB_ID=$(printf '%s\n' "$SUBMISSION" | awk '/^Submitted job / {print $3}')
./target/release/flink -m "$REST" list
curl -fsS "http://$REST/taskmanagers/tm-drill/metrics?get=taskSlotsAvailable"
```

`-d` 让客户端在提交后返回。核对 `JOB_ID` 对应的作业为 `RUNNING`，临时节点的 `taskSlotsAvailable` 为 `"0"`，说明它唯一的任务槽已被占用。

打开[本地控制台](http://127.0.0.1:18085/)，选择“计数恢复演练”，进入 **Checkpoints** 页签。等至少一个检查点显示 `COMPLETED`，记下编号。也可以在终端一查询，查看返回数据中的 `latest.completed.id`。

```bash
curl -fsS "http://$REST/jobs/$JOB_ID/checkpoints"
```

只有已完成的快照才能用于恢复。假设上次检查点记录了累计值 5050 和下一个数 101，此后任务已经加到 103 才离线。接手的任务会回到 5050，再依次加上 101、102、103，得到 5356。

![在 Web UI 的 Checkpoints 页签核对已完成检查点详情](../assets/screenshots/ops_checkpoints_webui.png)

## 4. 观察任务故障转移

确认临时节点正在执行任务，且检查点已完成。只在**终端二**按一次 `Ctrl+C`，让 `tm-drill` 退出。保留 JobManager 和 `tm-0`，无需重新提交作业。

等几秒钟，让 JobManager 检测到心跳超时，然后在**终端一**查询。

```bash
curl -fsS "http://$REST/overview"
./target/release/flink -m "$REST" list
curl -fsS "http://$REST/jobs/$JOB_ID/checkpoints"
```

按顺序核对以下变化。如果第一次查询时仍有两个工作节点，稍后再查。

1. 集群只剩 `tm-0`，共 4 个槽，其中 2 个空闲。两个子任务都已在该节点运行。
2. 原作业仍使用 `$JOB_ID`，状态为 `RUNNING`。`latest.restored.id` 给出恢复所用的检查点编号。若操作期间又完成了检查点，恢复编号可能比之前记录的更大。
3. 再等一个检查点周期，确认 `latest.completed.id` 继续增加。这表明接管后的任务可以参与新的快照。

如果剩余任务槽不够，重新部署可能失败。此时先查看集群概览和 `$WORK/logs/jm.log`，确认资源充足后再重新演练。本次只模拟工作节点离线，JobManager 始终在线。要让管理节点也能自动切换，还需要配置[高可用部署](../deployment/resource-providers/standalone.md)。

## 5. 创建保存点并停止作业

先在线创建一次保存点。命令返回实际生成的目录，原作业继续运行。

```bash
./target/release/flink -m "$REST" savepoint "$JOB_ID" "$WORK/savepoints"
./target/release/flink -m "$REST" list
```

接着做一次计划停机。期间计数仍在推进，因此要保留**本次停机命令返回的路径**。以下命令从输出中的 `Path:` 后提取这个目录。

```bash
STOP_INFO=$(./target/release/flink -m "$REST" savepoint "$JOB_ID" "$WORK/savepoints" --cancel)
printf '%s\n' "$STOP_INFO"
SP_PATH=${STOP_INFO##*Path: }
./target/release/flink -m "$REST" list
```

确认命令显示 `Savepoint completed`，记下 `checkpoint-id`，并确认原作业为 `FINISHED`。如果命令失败，先检查作业是否仍在运行和目录是否可写，成功取得停机保存点后再继续。

> **Rust-Flink 说明 / 兼容边界**：命令行没有独立的 `stop` 子命令。使用 `savepoint --cancel` 保存状态后停止，适合稍后续跑。加上 `--drain` 会排空输入，将各子任务的累计值写入作业结果，命令行本身不打印这些数值。单独执行 `flink cancel` 会直接取消作业，状态为 `CANCELED`，不会新建保存点。

## 6. 从停机保存点恢复

保持作业图和并行度不变。客户端读取本地的作业图，JobManager 读取 `-s` 指向的保存点子目录。作业图中省略了固定的作业编号，因此这次提交会获得新编号。

```bash
RESUMED=$(./target/release/flink -m "$REST" run -d -s "$SP_PATH" "$WORK/counter.json")
printf '%s\n' "$RESUMED"
NEW_JOB_ID=$(printf '%s\n' "$RESUMED" | awk '/^Submitted job / {print $3}')
./target/release/flink -m "$REST" list
curl -fsS "http://$REST/jobs/$NEW_JOB_ID/checkpoints"
```

同名作业现在有两条记录。打开新编号对应的作业，检查 `latest.restored.id` 是否等于停机时的 `checkpoint-id`，并且 `latest.restored.is_savepoint` 为 `true`。这两项可以区分“从保存点恢复”和“从头开始运行”。

![通过命令行执行带保存点停机并从保存点路径恢复作业](../assets/screenshots/ops_savepoint_upgrade_cli.png)

> **Rust-Flink 说明 / 兼容边界**：本例的恢复路径应指向 JobManager 可以读取的完整保存点目录。若出现 `savepoint contains unmapped operator state`，请核对作业图和算子标识。只有确认可丢弃未映射的旧状态时，才在带 `-s` 的恢复命令中加 `-n`。

验证完成后，可以让新作业自然结束。若它仍在运行，且无需再保存当前进度，执行以下命令释放任务槽。此前生成的保存点仍可保留。

```bash
./target/release/flink -m "$REST" cancel "$NEW_JOB_ID"
curl -fsS "http://$REST/overview"
```

这次演练验证了输入位置和累计状态能一起恢复。实际作业还要考虑外部写入。例如，任务重放一笔已发出的扣款时，下游需要按交易编号去重，或使用能与检查点协调提交的事务。继续阅读[有状态流处理](../concepts/stateful-stream-processing.md)，了解精确一次语义的适用范围，或查阅[检查点运维](../ops/state/checkpoints.md)。
