# JobManager 高可用部署指南

JobManager 负责接收作业、分配任务槽并协调检查点。启用高可用（HA）后，多个 JobManager 可以竞争同一集群的主节点身份。主节点失效时，备用节点接管控制权，工作节点向新主节点注册，未结束的作业再从持久化数据恢复。

部署前，先确认谁能取得并保持主节点身份，TaskManager 和客户端如何找到新主节点，以及新主节点能否读取作业图和最近一次已完成的检查点。只增加副本数无法解决这三个问题。

| 部署环境 | 选主与恢复方式 | 建议的验收标准 |
| --- | --- | --- |
| [Standalone](../resource-providers/standalone.md) | 文件系统锁协调选主，共享目录保存租约、作业图和检查点 | 同时只有一个主节点，切换后任务槽重新注册，原作业编号保持不变 |
| [原生 Kubernetes](../resource-providers/kubernetes.md) | 使用 Lease 或 ConfigMap 选主，独立的 ConfigMap 保存恢复元数据 | 候选节点持续续约，过期后由其他节点接管，能读取检查点指向的实际数据 |
| [YARN](../resource-providers/yarn.md) | 资源管理器按最大尝试次数重新启动应用主控进程 | 在应用报告中看到新的尝试，并单独核对作业恢复进度 |

> **Rust-Flink 说明 / 兼容边界**：单机多进程环境已验证双 JobManager 切换和多 TaskManager 恢复。**跨物理机真实网络分区导致的脑裂（split-brain）以及数十节点级超大规模集群尚未完成大规模生产验证**。上线前应在目标网络与存储上演练分区、旧主重新接入和集中重连，检查是否出现两个节点同时写入的情况。

## 文件系统高可用（FileSystem HA）

### 规划存储和网络

为每个集群分配独立的持久化目录。所有候选 JobManager 都要能读写同一份内容，TaskManager 至少要能读取主节点记录。多台主机即使使用完全相同的本地路径，也必须将这些路径挂载到同一存储。共享文件系统需要支持跨节点生效的排他锁（`flock`）、原子重命名（`rename`）和持久化刷盘（`fsync`）。

| 配置项 | 默认行为 | 设置建议 |
| --- | --- | --- |
| `high-availability.type` | 未设置时不主动选择文件系统模式 | 在所有参与进程上明确设置为 `"filesystem"` |
| `high-availability.storageDir` | 仅指定文件系统模式时使用工作目录下的 `.flink-ha` | 显式指定可见的绝对路径或 `file:///` 绝对地址。单独指定此键也会启用文件系统协调 |
| `high-availability.jobmanager-id` | `jm-<进程号>` | 为各候选节点指定不同且便于辨认的名称 |
| `high-availability.lease-ttl-ms` | `2000` 毫秒 | 正整数，各候选节点保持一致。主节点每隔租期的四分之一续约一次 |
| `checkpoint.dir` | 高可用模式下默认为 `<storageDir>/checkpoints` | 所有候选节点指向同一持久化目录。未设置时先尝试 `state.checkpoints.dir`，再使用默认目录 |

> **Rust-Flink 说明 / 兼容边界**：Standalone 的文件系统协调读取本地路径或已挂载的共享路径，不能把对象存储或 HDFS 地址直接当作选主目录。不同集群要使用不同的目录，不能依靠 `high-availability.cluster-id` 隔离同一个目录中的文件。

在多台主机上，把下面示例中的回环地址改为各节点可绑定、其他节点也能访问的内网地址。新主节点将自己实际监听的地址写入租约。不要把通配监听地址当作供其他节点连接的地址。请保持各节点时钟同步，并为两台候选主机配置相同的网络访问权限。

### 在一台主机上启动一主一备

准备一个 Bash 终端，确保 `flink-jobmanager`、`flink-taskmanager`、`flink` 和 `curl` 已加入 `PATH`。以下步骤在同一终端执行，使用独立的临时目录和四个空闲端口。临时目录只用于本次演练。

```bash
HA_DEMO=$(mktemp -d /tmp/rust-flink-ha.XXXXXXXX)
mkdir -p "$HA_DEMO/ha" "$HA_DEMO/checkpoints"

for node in a b; do
  if [ "$node" = a ]; then
    rpc=16231
    rest=18081
  else
    rpc=16232
    rest=18082
  fi
  cat > "$HA_DEMO/jm-$node.toml" <<EOF
high-availability.type = "filesystem"
high-availability.storageDir = "$HA_DEMO/ha"
high-availability.jobmanager-id = "jm-$node"
high-availability.lease-ttl-ms = 2000
checkpoint.dir = "$HA_DEMO/checkpoints"
jobmanager.rpc.address = "127.0.0.1"
jobmanager.rpc.port = $rpc
rest.address = "127.0.0.1"
rest.port = $rest
EOF
done

cat > "$HA_DEMO/tm.toml" <<EOF
high-availability.type = "filesystem"
high-availability.storageDir = "$HA_DEMO/ha"
taskmanager.resource-id = "tm-ha-1"
taskmanager.rpc.address = "127.0.0.1"
taskmanager.rpc.port = 0
taskmanager.numberOfTaskSlots = 2
EOF
```

先启动第一个 JobManager。等待其 REST 接口就绪后再启动备用节点，便于确定这次演练中的主节点。如果等待超时，请先查看对应日志，排除故障后再继续。

```bash
wait_for_overview() {
  local attempt
  for attempt in {1..30}; do
    if curl -fsS --max-time 2 "http://127.0.0.1:$1/overview" 2>/dev/null; then
      return 0
    fi
    sleep 1
  done
  return 1
}

flink-jobmanager "$HA_DEMO/jm-a.toml" --serve > "$HA_DEMO/jm-a.log" 2>&1 &
JM_A=$!
wait_for_overview 18081
```

```bash
flink-jobmanager "$HA_DEMO/jm-b.toml" --serve > "$HA_DEMO/jm-b.log" 2>&1 &
JM_B=$!
flink-taskmanager "$HA_DEMO/tm.toml" --serve > "$HA_DEMO/tm.log" 2>&1 &
TM_PID=$!

for attempt in {1..30}; do
  if curl -fsS http://127.0.0.1:18081/overview | grep -Eq '"slots-total":[[:space:]]*2([,}])'; then
    break
  fi
  sleep 1
done
cat "$HA_DEMO/ha/leader.json"
tail "$HA_DEMO/jm-b.log"
curl -fsS http://127.0.0.1:18081/overview
```

确认 `leader_id` 为 `jm-a`，备用节点日志中出现 `Flink JobManager standing by`。备用节点此时不监听业务端口，访问 `18082` 失败属于正常现象。等到主节点的 `/overview` 显示 `taskmanagers` 为 1、`slots-total` 为 2，再提交作业。

### 验证带状态的作业切换

下面的计数作业每隔 2 秒触发一次检查点。固定的作业编号只用于这次独立演练，方便切换前后查询同一作业。

```bash
JOB_ID=0123456789abcdef0123456789abcdef
cat > "$HA_DEMO/jobgraph.json" <<EOF
{
  "schema_version": 1,
  "job_id": "$JOB_ID",
  "job_name": "主备切换演练",
  "parallelism": 2,
  "target_count": 100000,
  "step_delay_ms": 10,
  "checkpoint": {"enabled": true, "interval_ms": 2000, "timeout_ms": 30000},
  "vertices": [
    {"id": "in", "name": "计数输入"},
    {"id": "out", "name": "汇总", "parallelism": 1, "operator": "sum"}
  ],
  "edges": [{"source": "in", "target": "out"}]
}
EOF
flink -m 127.0.0.1:18081 run -d "$HA_DEMO/jobgraph.json"
flink -m 127.0.0.1:18081 list
sleep 3
curl -fsS "http://127.0.0.1:18081/jobs/$JOB_ID/checkpoints"
```

重复最后一条查询，待 `counts.completed` 大于零后，记录 `latest.completed.id`。仅在本次演练中，向主进程发送正常停止信号，观察备用节点接管。不要先取消作业，已取消的作业不会自动恢复。

```bash
kill -TERM "$JM_A"
wait "$JM_A"
wait_for_overview 18082
cat "$HA_DEMO/ha/leader.json"
tail "$HA_DEMO/jm-b.log"
curl -fsS http://127.0.0.1:18082/overview
flink -m 127.0.0.1:18082 list
curl -fsS "http://127.0.0.1:18082/jobs/$JOB_ID/checkpoints"
```

依次核对以下结果。REST 端口通常会先于作业恢复就绪，可以稍后重复最后三条查询。

1. 主节点记录中的 `leader_id` 变为 `jm-b`，`session_id` 已更新。备用节点日志出现 `Flink JobManager promoted to Active`。
2. TaskManager 重新注册，任务槽总数恢复为 2。客户端应改连新主节点的 REST 端口。生产环境可在前面设置只向就绪主节点转发请求的代理。
3. 作业列表中原编号的作业重新运行。检查 `latest.restored.id` 是否与切换前最后完成的检查点编号相符，再确认有新的检查点完成。端口可访问只能证明服务已启动。

![文件系统高可用模式下 JobManager 主备切换后，原作业以相同编号恢复运行](../../assets/screenshots/ha_filesystem_failover_cli.png)

确认演练结束后，取消示例作业并停止剩余进程。保留临时目录用于核对日志和检查点。

```bash
flink -m 127.0.0.1:18082 cancel "$JOB_ID"
kill -TERM "$TM_PID" "$JM_B"
wait "$TM_PID" "$JM_B"
printf '%s\n' "$HA_DEMO"
```

### 主备如何交接

候选节点通过 `leader.lock` 串行检查租约。获得主节点身份后，JobManager 在绑定 RPC 和 REST 端口后原子更新 `leader.json`，其中包含节点标识、会话编号、地址和续约时间。主节点正常退出时释放租约，异常中断后其他节点可在旧租约失效时接管。每次更新恢复元数据前都会核对会话编号，防止旧主恢复后覆盖新主的数据。

TaskManager 读取同一份租约，发现会话变化后自动重新注册。JobManager 从 `jobs/<作业编号>.json` 读取尚待恢复的作业图，取得任务槽后用最近一次已完成的检查点恢复。若作业最初从保存点启动且已有更新的检查点，优先使用检查点。

**租期不等于作业恢复时间。** 默认租期 2 秒，每隔约 500 毫秒续约。存储延迟或节点停顿可能导致续约超时。调整租期前先记录最慢的存储写入、节点停顿和时钟偏差，另外测量任务槽注册、状态读取及追赶积压数据所需的时间。

## ZooKeeper 高可用与迁移

Apache Flink 2.0.0 的 ZooKeeper 高可用服务通过 ZooKeeper 集群协调候选节点。迁移时应区分选主服务、作业恢复元数据和状态文件三类资源。

> **Rust-Flink 说明 / 兼容边界**：当前 Standalone 入口没有直接连接 ZooKeeper 进行选主的配置方式。YARN 能识别 `high-availability.type=zookeeper` 并据此选择应用尝试策略，**这不表示已建立 ZooKeeper 会话或注册了主节点**。不能直接沿用原集群的 ZooKeeper 连接配置来启用主备切换。

从使用 ZooKeeper 的现有集群迁移时，先为作业生成并验证可恢复的[保存点](../../ops/state/savepoints.md)。为新集群分配独立目录，按上文启用文件系统高可用，或在具备选主能力的 Kubernetes 运行环境中部署。先验证保存点可读、算子状态能够匹配，再切换业务流量。保留原集群的恢复数据，直到新集群完成一次故障恢复演练。

在 YARN 上，可以单独检查应用主控进程的重试计划。下面的离线命令只用于确认从原有环境迁移的参数，不会连接 ZooKeeper 或创建应用。

```bash
flink yarn-session --dry-run --output json \
  -Dhigh-availability.type=zookeeper \
  -Dhigh-availability.cluster-id=orders-prod \
  -Dyarn.application-attempts=2
```

`yarn.application-attempts` 表示最大尝试总数，默认 1 次，启用高可用时默认 2 次。未指定高可用集群标识时，通常使用 YARN 应用编号。应用重启后，还要验证原作业是否已恢复以及检查点能否继续生成。

## Kubernetes 高可用

在目标命名空间内为各候选节点使用相同的集群标识、资源前缀和选主方式。服务账户需有权读取、创建和更新相应的 Lease 或 ConfigMap，以及保存元数据的 ConfigMap。请将权限限制在目标命名空间。

> **Rust-Flink 说明 / 兼容边界**：原生 Kubernetes 部署会把高可用参数写入资源清单。运行环境还需要实际执行选主、续约、主节点身份校验和元数据恢复。**仅设置两个 JobManager 副本不能保证自动接管作业**。上线前应确认所用镜像和运行环境具备这些能力，并验证只有当前主节点接收作业。

以下命令离线查看部署计划。实际部署时应使用包含原生容器入口、能执行上述高可用流程的镜像。离线检查不会连接 Kubernetes，也不会验证镜像、服务账户权限和选主行为。

```bash
flink kubernetes-session --dry-run --output json \
  --namespace analytics --cluster-id orders-prod \
  --service-account flink-runner \
  -Dkubernetes.high-availability.enabled=true \
  -Dkubernetes.jobmanager.replicas=2 \
  -Dkubernetes.ha.configmap-prefix=flink-ha \
  -Dhigh-availability.kubernetes.leader-election.lease-duration=15000ms \
  -Dhigh-availability.kubernetes.leader-election.renew-deadline=15000ms \
  -Dhigh-availability.kubernetes.leader-election.retry-period=5000ms
```

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `kubernetes.high-availability.enabled` | `false` | 未显式设置时，可用 `high-availability.type=kubernetes` 启用 |
| `kubernetes.jobmanager.replicas` | `1` | 大于 1 时必须启用高可用 |
| `kubernetes.ha.configmap-prefix` | `flink-ha` | 与 `kubernetes.cluster-id` 共同确定协调资源名称。部署清单以集群标识生成 `high-availability.cluster-id` |
| `high-availability.kubernetes.leader-election.lease-duration` | `15000` 毫秒 | 对其他候选节点公布的租期 |
| `high-availability.kubernetes.leader-election.renew-deadline` | `15000` 毫秒 | 本地允许等待成功续约的最长时间 |
| `high-availability.kubernetes.leader-election.retry-period` | `5000` 毫秒 | 再次尝试选主或续约的间隔 |

时间参数必须满足 **0 < 重试间隔 < 续约期限 ≤ 租期**。例如，租期为 15 秒、续约期限为 10 秒时，主节点在最后一次续约成功 10 秒后就应停止以主节点身份写入。若它没有主动释放租约，其他候选节点要到公布的 15 秒租期结束后才能接管。

两种选主方式使用相同的资源名。使用 Lease 时核对 `holderIdentity`、`renewTime` 和租期，使用 ConfigMap 时核对 `flink.apache.org/leader` 注解和 `lease-expiry-ms`。资源版本发生变化时，旧版本的更新会被拒绝。对于上述示例，完成实际部署后按所用模式选择一条选主查询，再检查元数据。

```bash
# 使用 Lease 选主时
kubectl -n analytics get lease flink-ha-orders-prod-leader -o yaml

# 使用 ConfigMap 选主时
kubectl -n analytics get configmap flink-ha-orders-prod-leader -o yaml

# 两种方式均需检查恢复元数据
kubectl -n analytics get configmap flink-ha-orders-prod-metadata
```

元数据 ConfigMap 保存作业图信息和检查点的外部指针，实际状态文件仍须持久化，并能被新主节点访问。重建 Deployment 时保留协调资源和状态文件。永久下线时，确认所有候选节点均已停止、作业不再需要恢复，再按集群标识清理这些资源。

## 排查与数据保留

| 现象 | 优先检查 |
| --- | --- |
| 两个候选节点都认为自己是主节点 | 先隔离重复写入，再检查共享挂载是否指向同一存储、文件锁是否跨主机生效，或 Kubernetes 候选者是否使用了不同的选主资源 |
| 备用节点长期不接管 | 查看租约是否仍在更新，核对系统时间、目录权限和存储延迟。运行期间不要删除或替换 `leader.lock` |
| 新主节点已经就绪，任务槽仍为零 | 检查租约中的 RPC 地址和端口、TaskManager 读取权限及网络连通性 |
| 任务槽已恢复，原作业没有继续 | 核对作业是否已结束或被取消，检查持久化作业图、作业编号、检查点文件和错误日志。排除原因前不要重复提交同一作业 |
| 恢复后输出有重复或缺失 | 对照源端重放位置和下游提交记录，确认外部系统支持相应的一致性保证 |

进入全局终态的作业会清理用于自动恢复的作业图。计划升级、扩缩容或长期保留恢复点时，应另行创建保存点，保存点目录与检查点目录不能重叠。具体操作见[检查点](../../ops/state/checkpoints.md)、[保存点](../../ops/state/savepoints.md)和[配置参考](../config.md)。
