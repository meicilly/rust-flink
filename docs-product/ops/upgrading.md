# 作业升级与扩缩容指南

在长周期运行的流处理生产环境中，业务规则迭代、修复代码缺陷、应对流量洪峰调整并发度（扩缩容）以及切换目标集群都是高频变更操作。对于有状态流作业，直接取消并重启会导致历史累计值、窗口中间状态与消费位点丢失；所有计划内变更都应基于[保存点（Savepoint）](state/savepoints.md)完成状态无缝接续。

本文提供生产环境标准的停机升级操作流程、有状态算子 UID 管理规范、跨并行度扩缩容原理及应急回滚预案。

## 1. 标准停机升级流程（五步闭环）

无论是更新存量 Java Apache Flink 2.0.0 `.jar` 业务包，还是更新原生作业图与集群参数，生产发布均建议严格遵循以下五步闭环：

```text
1. 变更前资源与目录预检
        │
        ▼
2. 带 Savepoint 优雅停机（savepoint --cancel）
        │
        ▼
3. 携带保存点路径后台分离提交新版本（flink run -d -s <sp_path>）
        │
        ▼
4. 黄金 5 分钟核验（恢复标识 + 新检查点推进 + 零重启）
        │
        ▼
5. 保留回滚基线保存点（待业务稳定后再归档旧快照）
```

### 步骤一：变更前容量与目录预检

在停止线上作业前，先确认目标集群拥有充足的空闲任务槽（尤其是升级同时伴随扩容时），并确认保存点父目录可写且未与 `checkpoint.dir` 重叠：

```bash
REST="127.0.0.1:8081"
SAVEPOINT_ROOT="/var/lib/rust-flink/savepoints"

# 1. 查看集群可用任务槽（确认停止旧作业后总槽数足以承载新作业并行度）
curl -fsS "http://$REST/overview"

# 2. 获取正在运行的目标作业 ID，并备份当前运行版本的作业包
./bin/flink -m "$REST" list
```

### 步骤二：执行带 Savepoint 的优雅停机

使用 `flink savepoint ... --cancel` 在一次屏障对齐中原子完成“生成最终保存点”与“停止数据源输入”，避免先做保存点再手动取消之间产生重复处理窗口。

> **重要提示**：计划升级后还要继续运行的作业，**请勿添加 `--drain`**。不带 `--drain` 可完整保留所有尚未触发的事件时间窗口和定时器状态，供新版本作业恢复后继续累计。

```bash
OLD_JOB_ID="<替换为线上运行中的 32 位十六进制 job_id>"

STOP_OUT=$(./bin/flink -m "$REST" savepoint "$OLD_JOB_ID" "$SAVEPOINT_ROOT" --cancel)
printf '%s\n' "$STOP_OUT"

# 提取实际生成的保存点完整子目录路径（形如 /var/lib/rust-flink/savepoints/savepoint-42-xxxx）
SP_PATH=${STOP_OUT##*Path: }
printf '停机保存点已生成: %s\n' "$SP_PATH"
```

再次执行 `./bin/flink -m "$REST" list`，确认旧作业已进入已结束列表且任务槽已释放。

![在官方 Web UI 的 Completed Jobs 页面确认带保存点停机后的旧版本作业已进入 FINISHED 状态](../assets/screenshots/standalone_webui_jobs.png)

### 步骤三：从保存点拉起新版本作业

使用 `-d`（`--detached`）配合 `-s`（或 `--fromSavepoint`）指向步骤二生成的 `$SP_PATH`，提交新版本 `.jar` 或 `job_graph.json`。若同时需要调整默认并行度，一并传入 `-p <新并行度>`。

> **重要提示**：恢复常驻流作业时请务必添加 `-d`（`--detached`）参数。若省略 `-d`，CLI 会持续阻塞等待作业终态，导致终端或发布脚本一直挂起。

```bash
# 示例 A：升级存量 Java Flink 2.0.0 JAR 作业并将默认并行度扩容至 8
SUBMIT_OUT=$(./bin/flink -m "$REST" run -d \
  -p 8 \
  -s "$SP_PATH" \
  /opt/releases/order-pipeline-v2.jar \
  -- --env prod)

printf '%s\n' "$SUBMIT_OUT"
NEW_JOB_ID=$(printf '%s\n' "$SUBMIT_OUT" | awk '/^Submitted job / {print $3}')
```

```bash
# 示例 B：升级原生 JSON 作业图
./bin/flink -m "$REST" run -d \
  -p 4 \
  -s "$SP_PATH" \
  /opt/releases/order-jobgraph-v2.json
```

![通过 flink CLI 执行带保存点优雅停机并从保存点路径拉起新版本作业的实跑输出](../assets/screenshots/ops_savepoint_upgrade_cli.png)

### 步骤四：上线后黄金 5 分钟核验

新作业返回 `RUNNING` 后，按顺序核验以下三项指标，全部通过方可视为升级成功：

1. **确认恢复基线命中目标保存点**：

   ```bash
   curl -fsS "http://$REST/jobs/$NEW_JOB_ID/checkpoints"
   ```

   核对返回 JSON 中 `latest.restored.is_savepoint` 为 `true`，且 `latest.restored.id` 与步骤二停机输出的 `checkpoint-id` 一致。
2. **确认新周期检查点正常完成**：等待 1~2 个检查点周期后再次查询上述接口，确认 `counts.completed` 持续递增、`counts.failed` 为 `0`。这证明新算子不仅成功加载了旧状态，还能将更新后的状态正常持久化。
3. **确认零异常重启**：

   ```bash
   curl -fsS "http://$REST/jobs/$NEW_JOB_ID/metrics?get=uptime,numRestarts"
   ```

   确认 `uptime` 稳定增长且 `numRestarts` 保持为 `"0"`。

## 2. 有状态算子 UID 管理规范

保存点内部以**算子唯一标识（Operator ID）**作为一级索引字典来存放各子任务的状态句柄。升级后状态能否准确归位，完全取决于新旧版本作业中同一业务逻辑算子的标识是否一致。

### 为什么必须显式指定稳定 UID

如果在开发作业时未显式为算子指定稳定标识，框架只能根据算子在拓扑图中的位置和连接关系派生默认标识。一旦新版本代码在链路中间插入了一个简单的过滤算子、合并了分支或调整了算子链顺序，下游算子自动派生的标识就可能改变，导致恢复时触发未映射状态报错：

```text
savepoint contains unmapped operator state
```

为彻底杜绝此类升级阻碍，生产代码必须遵守以下准则：

1. **Java Flink 2.0.0 作业**：为**所有有状态算子**（包括带消费位点的 Source、两阶段提交 Sink、窗口、聚合、`KeyedProcessFunction`、`BroadcastProcessFunction` 等）显式绑定全局唯一且语义清晰的 `.uid(...)`：

   ```java
   stream
       .keyBy(OrderEvent::getShopId)
       .process(new ShopRevenueAggregator())
       .uid("shop-revenue-agg-v1")
       .name("Shop Revenue Aggregator");
   ```

2. **原生 Rust 作业与 JSON 作业图**：在构造 DataStream / DataStream V2 拓扑或导出版本 1 JSON 作业图时，保持每个有状态顶点的显式标识（如 `"id": "shop_revenue_agg"`）跨版本稳定不变；仅修改展示名称（`name`）不会影响状态匹配，但修改 `id` / `uid` 会被视为删除旧算子并新建空状态算子。

### 拓扑与状态演进兼容性矩阵

在规划版本变更时，请对照下表评估状态兼容性及所需附加参数：

| 变更类型 | 是否可直接从原 Savepoint 恢复 | 运维操作要点 |
| --- | --- | --- |
| 修改无状态算子逻辑（如新增过滤条件、字段映射）或新增无状态算子 | **可直接恢复** | 保持原有状态算子的 UID 不变，直接执行 `flink run -d -s <sp_path> <作业包或作业图>`。 |
| 新增一个全新的有状态算子 | **可直接恢复** | 为新算子分配全新的 UID；恢复时旧算子加载各自保存点状态，新算子从空初始状态开始运行。 |
| 删除一个不再使用的旧有状态算子 | **需显式确认丢弃** | 默认恢复会被拦截以防误删。确认旧算子状态可永久丢弃后，添加 `-n`（`--allowNonRestoredState`）恢复。 |
| 调整作业或算子并行度（扩容 / 缩容） | **可直接恢复** | 保持最大并行度（`max_parallelism`）不变，通过 `-p` 或作业配置指定新并行度恢复。 |
| 切换状态后端（如 `HashMap` ↔ `RocksDB`） | **可直接恢复** | 保存点采用统一的全量 `FKGS` 键组格式，修改状态后端配置后直接从该保存点恢复（详见[状态后端选型与配置](state/state_backends.md#4-跨状态后端迁移与快照兼容性)）。 |
| 不兼容地修改已有状态的值类型或序列化二进制布局 | **不可直接原位读取** | 先在旧版本上生成停机保存点，通过[离线保存点读写工具](state/savepoints.md#离线状态核验与数据清洗)读取转换并写出新保存点，或为新状态更换状态名/UID 并双跑过渡。 |

## 3. 并发度扩缩容（Rescale）原理与实战

当业务流量出现明显峰谷变化（如大促前扩容吞吐、日常低峰期缩容节省计算槽位）时，可以通过保存点在不丢失任何累计状态的前提下改变并行度。

### 键组（KeyGroup）重分配原理

Rust-Flink 并非直接把某个业务键硬绑定到固定的子任务编号上，而是采用两级映射：

1. **键 → 键组（KeyGroup）**：业务键经哈希映射到 `0 .. max_parallelism - 1` 范围内的某个键组。最大并行度（`max_parallelism`，取值范围 `1..=32768`）在作业首次创建状态时确定，决定了状态的最小可切分粒度。
2. **键组区间 → 并行子任务**：引擎将全部键组按闭区间（`KeyGroupRange`）均匀划分为 `parallelism` 份，分配给各个并行子任务。

以 `max_parallelism = 12` 的按键聚合算子为例，从并行度 `2` 扩容至 `3` 或缩容至 `1` 时，键组归属关系如下：

| 变更阶段 | 并行度 | 子任务 0 负责键组 | 子任务 1 负责键组 | 子任务 2 负责键组 |
| --- | :---: | --- | --- | --- |
| 停机保存时 | `2` | `0 – 5` | `6 – 11` | — |
| **扩容恢复后** | `3` | `0 – 3`（取自旧子任务 0） | `4 – 7`（合并旧 0 的 `4–5` 与旧 1 的 `6–7`） | `8 – 11`（取自旧子任务 1） |
| **缩容恢复后** | `1` | `0 – 11`（合并旧 0 与旧 1 全部键组） | — | — |

不同类别的状态在扩缩容恢复时自动遵循以下重分配语义：

- **键控状态（Keyed State）**：按源保存点句柄与新子任务目标 `KeyGroupRange` 的交集精准裁剪加载。无论是 `HashMap`、可溢写堆、`RocksDB` 还是 `ForSt` 状态后端，每个新子任务都只会加载并维护属于自己键组区间的状态数据。
- **可切分算子列表状态（`SplitDistribute`）**：如数据源记录的分区消费位点列表，按源子任务索引顺序在所有新并行子任务间轮询均匀分配。
- **联合列表与广播状态（`Union` / `Broadcast`）**：如规则引擎使用的广播规则表（`BroadcastState`），引擎会将完整状态条目复制给扩容后的每一个新并行子任务，确保所有子任务拥有一致的广播规则。

### 执行并发度扩缩容

1. **评估最大并行度与外部数据源分区数**：
   - 目标新并行度不得超过创建原保存点时的 `max_parallelism`；
   - 若上游数据源为 Kafka / Pulsar，有效消费并发度还受限于 Topic 分区数（当 Source 并行度大于 Topic 分区数时，多余的 Source 子任务将处于空闲状态，需注意配置空闲数据源水位线推进策略以免阻塞下游事件时间窗口）。
2. **确认集群空闲槽位满足扩容目标**：
   - 若扩容后的并行度超过当前集群的 `slots-total`，请先扩容或新增 `flink-taskmanager` 实例（或在 YARN / Native Kubernetes 下使用新槽数参数部署），在 `/overview` 确认槽位就绪后再恢复作业。
3. **带新并行度参数从保存点恢复**：

   ```bash
   # 将作业默认并行度调整为 6 并从停机保存点恢复
   ./bin/flink -m 127.0.0.1:8081 run -d \
     -p 6 \
     -s "$SP_PATH" \
     /opt/releases/order-pipeline-v2.jar
   ```

> **Rust-Flink 说明 / 兼容边界**：
> 1. `flink run -p <n>`（`--parallelism <n>`）优先级高于动态配置 `-Dparallelism.default=<n>`，用于覆盖作业图中未显式指定并行度（或并行度为 `null`）的顶点；对于在代码或 JSON 顶点上显式固定了独立并行度的算子，引擎会尊重该算子自身的并行度设置。
> 2. 包含在途网络缓冲区数据的非对齐检查点（Unaligned Checkpoint）必须按原并行度一对一回放通道缓冲区，不支持直接改并行度；因此**所有扩缩容操作必须基于保存点（Savepoint）执行**。

## 4. 生产回滚预案

任何线上升级都必须提前准备可在数分钟内完成执行的回滚预案。保存点恢复以**只读方式**读取 `$SP_PATH` 下的 `_metadata` 与状态文件，绝不会修改或污染原保存点目录，这为快速回滚提供了坚实保障。

### 场景一：新版本在提交或启动初期即失败

**典型现象**：`flink run` 返回非零退出码（如报 `savepoint contains unmapped operator state`、类加载/配置错误、或启动后立刻抛出异常重启）。

**处置步骤**：
1. 若新作业仍在集群中反复重试（处于 `RUNNING` / `RESTARTING`），先立即取消新作业以释放任务槽并阻止脏输出：

   ```bash
   ./bin/flink -m "$REST" cancel "$NEW_JOB_ID"
   ```

2. 直接使用**升级前备份的旧版作业包**、**旧并行度**与**升级停机时生成的原保存点路径 `$SP_PATH`** 重新提交：

   ```bash
   ./bin/flink -m "$REST" run -d \
     -p "$OLD_PARALLELISM" \
     -s "$SP_PATH" \
     /opt/releases/backup/order-pipeline-v1.jar \
     -- --env prod
   ```

由于新作业未能正常推进业务消费（或已被立即取消），旧版作业将从停机那一刻的精确位点无缝接管续跑。

### 场景二：新版本已运行一段时间后发现隐蔽业务缺陷

**典型现象**：新版本作业成功恢复并运行了数十分钟，已完成多次新检查点并向下游写出了数据，随后监控或业务对账发现新计算逻辑有误，需要回退到旧版本代码。

请根据业务对历史数据的修正要求二选一：

1. **方案 A（仅回退代码逻辑，保留最新消费位点与状态）**：
   - 适用条件：新版本并未破坏状态数据结构（未增删算子 UID、未改变状态序列化格式），且不希望重放过去数十分钟的输入流。
   - 操作步骤：对正在运行的新作业执行 `flink savepoint "$NEW_JOB_ID" "$SAVEPOINT_ROOT" --cancel` 生成最新保存点 `$LATEST_SP`，然后用**旧版作业包**指定 `-d -s "$LATEST_SP"` 后台分离启动。
2. **方案 B（回退至升级前基线并重放修正这期间的全部数据）**：
   - 适用条件：新版本已经把错误计算结果污染进了算子内部状态，必须回到升级前的干净状态重新计算。
   - 操作步骤：
     1. 立即执行 `flink cancel "$NEW_JOB_ID"` 停止新版本作业；
     2. 确认上游消息队列（如 Kafka）在升级时刻的数据仍在保留期内，且下游存储（如带主键的 JDBC / Elasticsearch / MongoDB Upsert 表）能够幂等覆盖重放时段的数据，或先清理下游在故障窗口期内写入的脏分区；
     3. 使用**旧版作业包**指定**升级前保留的基线保存点 `$SP_PATH`** 重新启动，自动追平积压数据。

> **运维铁律**：在确认新版本作业历经至少一个完整业务周期（例如 24 小时或跨过零点日切窗口）稳定无误之前，**严禁删除升级停机时生成的基线保存点 `$SP_PATH` 与旧版作业归档包**。

## 相关文档

- [Savepoint 运维指南](state/savepoints.md)
- [Checkpoint 生产配置与运维](state/checkpoints.md)
- [状态后端选型与配置](state/state_backends.md)
- [监控与指标指南](monitoring/metrics.md)
- [生产故障排查手册](debugging/troubleshooting.md)
