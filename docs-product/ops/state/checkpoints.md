# Checkpoint 生产配置与运维

检查点（Checkpoint）是 Rust-Flink 实现有状态流处理自动容错的核心机制。在作业运行期间，引擎会周期性地在不中断数据流的前提下，协调数据源消费位点与所有有状态算子的内部状态生成全局一致性快照。一旦工作节点突发宕机、网络中断或进程异常退出，集群能够自动从最近一次已完成的检查点恢复状态并重放后续输入记录，避免数据丢失与重复累加。

理解状态如何在算子间分区，可先阅读[有状态流处理](../../concepts/stateful-stream-processing.md)；需要在本地动手演练一次完整的节点离线与自动接管流程，请参阅[容错与状态恢复实战](../../learn-flink/fault_tolerance.md)。

## 1. 检查点存储与服务端配置

在生产环境中，必须将已完成的检查点持久化到可靠的文件系统目录中，不能仅依赖进程内存。状态后端决定运行期状态如何读写与生成快照，而检查点目录决定已完成的快照元数据与状态文件持久化在何处。关于状态后端的选型，请参阅[状态后端选型与配置](state_backends.md)。

### 配置持久化目录（`checkpoint.dir`）

在启动 `flink-jobmanager` 所加载的 `jm.toml` 配置文件中，通过 `checkpoint.dir`（或等价配置键 `state.checkpoints.dir`）指定检查点根目录：

```toml
[cluster]
serve = true

[jobmanager.rpc]
address = "0.0.0.0"
port = 6123

[rest]
address = "0.0.0.0"
port = 8081

[checkpoint]
dir = "/var/lib/rust-flink/checkpoints"
```

也可以在顶层使用扁平点分键写法：

```toml
state.checkpoints.dir = "file:///var/lib/rust-flink/checkpoints"
```

配置与路径规范如下：

| 配置键 | 默认值 | 生效角色 | 路径要求与运行行为 |
| --- | --- | --- | --- |
| `checkpoint.dir`（或 `state.checkpoints.dir`） | 未设置 | JobManager | 接受本地目录路径或 `file:///` 绝对 URI。设置后按作业在 `<checkpoint.dir>/<job_id>/` 下持久化快照元数据与索引。 |
| `high-availability.storageDir` | 未设置 | JobManager / TaskManager | 启用文件系统高可用（`high-availability.type = "filesystem"`）且未显式指定 `state.checkpoints.dir` 时，默认使用 `<storageDir>/checkpoints` 作为检查点目录。 |

> **Rust-Flink 说明 / 兼容边界**：
> 1. 若 JobManager 未配置 `checkpoint.dir`（也未启用带存储目录的高可用模式），已完成的检查点仅保存在 JobManager 进程内存中；一旦 JobManager 重启，内存中的历史检查点将全部丢失。
> 2. 检查点目录严禁与[保存点（Savepoint）](savepoints.md)目标目录相同、互为父子目录或通过符号链接重叠，否则触发保存点时服务端会直接拒绝并返回配置错误。
> 3. 多节点部署或启用双 JobManager 高可用时，`checkpoint.dir` 必须位于所有节点均可读写且支持持久化 `fsync` 与原子 `rename` 的共享存储上（详见[高可用部署指南](../../deployment/ha/overview.md)）。

### 磁盘目录结构与原子发布机制

配置 `checkpoint.dir` 后，系统会为每个作业创建独立的 `<checkpoint.dir>/<job_id>/` 子目录，典型磁盘布局如下：

```text
/var/lib/rust-flink/checkpoints/<job_id>/
├── _index
├── shared/
│   └── <跨检查点复用的增量状态文件>
├── taskowned/
│   └── <由任务生命周期持有的状态文件>
├── chk-14/
│   ├── _metadata
│   └── <本次检查点独占状态文件>
└── chk-15/
    ├── _metadata
    └── <本次检查点独占状态文件>
```

各目录与文件的职责如下：

- **`chk-<id>/`**：存放第 `<id>` 号检查点独占的状态文件及元数据文件 `_metadata`。当算子子任务状态较小时（不超过内联阈值），状态字节直接内联编码在 `_metadata` 中，无需额外生成独立数据文件。
- **`_metadata`**：带魔数校验头与 IEEE CRC-32 校验和的快照元数据，记录作业 ID、检查点 ID、触发时间戳以及全部算子子任务的状态句柄映射。
- **`_index`**：带校验头与 CRC-32 校验和的索引文件，按升序记录当前作业保留的有效检查点 ID 列表。
- **`shared/` 与 `taskowned/`**：分别存放启用增量检查点（如 RocksDB 或 ForSt 状态后端）时可跨多个检查点复用的共享分段文件，以及由任务自身管理生命周期的文件。

为了彻底防范写入中途进程崩溃导致的半写文件污染，所有状态流文件、`_metadata` 与 `_index` 均遵循**写同目录隐藏 `.tmp` 临时文件 → 执行 `fsync` 落盘 → 原子 `rename` 发布**的三段式提交顺序，且总是先发布 `chk-<id>/_metadata`，成功后再更新 `_index`。

## 2. 启用周期性触发与超时参数

在服务端设置 `checkpoint.dir` 仅决定快照存储位置，**不会自动开启周期性检查点**。周期触发策略需在作业侧按工作流类型启用。

### 方式一：JSON 作业图（`job_graph.json`）

向集群提交版本 1 JSON 作业图时，在顶层 `checkpoint` 对象中开启周期触发并设置间隔与超时时间（单位均为毫秒）：

```json
{
  "schema_version": 1,
  "job_name": "realtime-order-aggregation",
  "checkpoint": {
    "enabled": true,
    "interval_ms": 10000,
    "timeout_ms": 60000
  },
  "vertices": [
    {"id": "source_orders", "name": "Orders Source", "parallelism": 4, "values": [100, 200, 300, 400]},
    {"id": "agg_total", "name": "Order Sum", "operator": "sum", "parallelism": 4}
  ],
  "edges": [
    {"source": "source_orders", "target": "agg_total"}
  ]
}
```

使用 `flink run` 提交作业：

```bash
./bin/flink -m 127.0.0.1:8081 run -d job_graph.json
```

### 方式二：Rust 原生作业 API

使用 [DataStream API](../../dev/datastream/overview.md) 或 [DataStream API V2](../../dev/datastream-v2/overview.md) 开发原生 Rust 作业时，可在编译作业图或配置检查点协调器时指定触发策略：

| 参数项 | 默认值 | 生产调优建议 |
| --- | --- | --- |
| 检查点触发间隔（`checkpoint_interval`） | `60 s` | 生产常用 `10 s` ~ `60 s`。间隔越短，故障恢复需要重放的数据越少，但存储 I/O 频次越高。 |
| 检查点超时时间（`checkpoint_timeout`） | `600 s` | 建议设为正常快照耗时的 5~10 倍（如 `60 s` ~ `300 s`）。超时未收齐所有子任务确认时，协调器会自动中止本次检查点。 |
| 相邻检查点最小暂停时间（`min_pause_between_checkpoints`） | `0 s` | 上一次检查点完成后到下一次周期触发前的强制留白时间。在大状态场景下建议设为触发间隔的 30%~50%，确保算子有充足的业务处理窗口（手动触发不受此限制）。 |
| 最大并发检查点数（`max_concurrent_checkpoints`） | `1` | 强烈建议保持为 `1`，避免慢快照叠加抢占磁盘与网络带宽。 |
| 屏障对齐模式（`alignment`） | `Aligned` | 默认对齐屏障；存在持续反压导致对齐超时时，可评估非对齐模式（`Unaligned`）或对齐超时自动切换（`AlignedWithTimeout`）。 |

> **Rust-Flink 说明 / 兼容边界**：检查点协调器中的 `tolerable_failed_checkpoints`（默认 `0`）当前用于统计并记录失败次数，协调器不会仅因单次检查点超时或中止而直接终止正在正常处理数据的业务作业。运维人员应结合监控指标对连续失败的检查点配置告警。

### 方式三：存量 Java Apache Flink 2.0.0 JAR 作业

直接运行存量 Java Flink 2.0.0 `.jar` 作业时，无需修改任何 Java 代码，沿用标准 Flink API 即可：

```java
StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
env.enableCheckpointing(10_000L);
env.getCheckpointConfig().setCheckpointTimeout(60_000L);
```

在运行期，进程外 JVM Worker 收到检查点屏障后会完成输入对齐与缓冲排空，并将算子状态与托管在 Rust 状态后端中的键控状态原子合入同一次 `_metadata` 快照中（详见 [Java JAR 兼容与进程外 JVM Worker 指南](../../dev/java-jar/overview.md)）。

## 3. 保留策略与过期清理

为了防止持续生成的检查点耗尽磁盘空间，检查点存储会自动按编号执行滚动淘汰（Subsume）：

1. **默认保留数量**：常驻 JobManager 为每个作业创建的检查点存储默认最多保留 **2 个**最新已完成的检查点（按检查点 ID 比较，始终保留编号最大的有效快照）。
2. **淘汰与共享文件保护**：当第 `N` 号检查点持久化成功且超出保留上限时，存储会自动递归删除最旧的 `chk-<old_id>/` 独占目录并更新 `_index`。`shared/` 与 `taskowned/` 目录不会随单个 `chk-<id>/` 的淘汰而盲目删除；启用增量检查点的状态后端仅在确认某个增量文件不再被任何保留检查点及当前清单引用后，才会安全回收该文件。
3. **中止与残余文件清理**：
   - 单次检查点因超时、任务拒绝或写入异常中止时，协调器会向所有参与任务广播中止通知，释放未提交的临时通道状态与暂存句柄；尚未完成的检查点绝不会进入 `_index`，也不会被选作恢复起点。
   - 进程意外崩溃后重新打开检查点目录时，存储会自动扫描并清扫遗留的 `.tmp` 临时文件，并将未在保留集合内的残缺检查点目录纳入过期清理范围。
   - 需要注意的是，独立创建的[保存点（Savepoint）](savepoints.md)不写入 `_index`，不占用检查点保留名额，也绝不会被检查点淘汰策略自动删除。

## 4. Exactly-Once 屏障对齐与非对齐检查点

Rust-Flink 基于分布式异步屏障快照（Chandy-Lamport 变体）保证内部状态的精确一次（Exactly-Once）一致性。数据源在注入第 `n` 号检查点屏障（Checkpoint Barrier）后，会将数据流严格切分为“归属第 `n` 号检查点及之前的数据”与“归属第 `n+1` 号检查点的数据”。

### 标准对齐检查点（Aligned Checkpoint）

对于拥有多条上游输入通道的算子子任务（例如 `keyBy` Shuffle 后的聚合或双流 `connect` 算子），默认的对齐模式按以下顺序工作：

1. **首个屏障到达**：假设输入通道 A 率先收到检查点 `n` 的屏障，算子立即暂停消费通道 A 的后续数据（将其暂存在输入缓冲区中），继续正常消费尚未收到屏障的通道 B。
2. **等待其余通道屏障**：在等待期间，通道 B 送达的所有记录都属于屏障 `n` 之前的数据，正常参与算子状态计算。
3. **全部通道对齐**：当通道 B 的屏障 `n` 也到达后，所有打开的输入通道均已对齐。算子立即在同步阶段固定当前状态视图（例如克隆键组引用或固定不可变分段清单），向输出端广播屏障 `n`，并立刻恢复消费通道 A 中暂存的后续数据。
4. **异步持久化**：后台异步线程将固定的状态写出到 `checkpoint.dir`，完成后向 JobManager 发送确认（Acknowledge）。

这种设计保证了快照状态绝不混入任何屏障之后的记录；同时由于数据落盘在后台异步执行，正常负载下对业务吞吐的影响极小。

### 非对齐检查点（Unaligned Checkpoint）

当下游算子出现严重反压（Backpressure）时，输入队列中可能积压大量缓冲区，导致屏障在队列中缓慢推进；同时先收到屏障的通道被暂停消费，又会进一步加剧上游反压，引起检查点耗时飙升甚至超时。

在 Rust 原生流任务中配置 `CheckpointAlignment::Unaligned`（或 `AlignedWithTimeout(Duration)` 在对齐等待超时后自动切换为非对齐）时，引擎采用以下加速机制：

- **屏障越过排队数据**：非对齐屏障作为高优先级事件处理，在输入端与流水线输出端越过正在排队的普通数据缓冲区，第一时间抵达算子。
- **持久化在途通道状态**：算子在收到**第一个**非对齐屏障时立即触发算子状态快照，同时将输出子分区中尚未被下游消费的缓冲区、以及其余输入通道中位于屏障 `n` 之前的所有在途数据缓冲区，异步复制并写入带 CRC-32 校验的通道状态流（Channel State）。
- **恢复时严格优先回放**：故障恢复时，任务先加载算子状态，并将持久化的在途输出与在途输入缓冲区按原始交错顺序完整回放完毕，**随后才开始消费实时到达的新数据**，从而在缩短检查点耗时的同时依然保持精确一次状态一致性。

> **生产注意事项**：
> - 非对齐检查点会将网络缓冲区中的在途数据一并写入检查点存储，在反压严重时会显著增加单次检查点的磁盘与对象存储写入量。仅建议在对齐耗时长期居高不下且经常引发检查点超时时启用。
> - 包含在途通道状态的快照要求按原始子任务索引一对一回放缓冲区，**不支持直接跨并行度扩缩容**。因此，执行计划内升级或调整并发度时请始终使用强制对齐的[保存点（Savepoint）](savepoints.md)。

### 端到端（End-to-End）Exactly-Once 要求

检查点屏障对齐保证了**引擎内部算子状态**的精确一次更新。由于故障恢复会重放上次完成检查点之后的输入数据，要实现从源头到外部存储的端到端精确一次语义，外部连接器还需满足以下条件：

- **数据源可重放**：如 Apache Kafka、Apache Pulsar 或文件系统源，能够按检查点中记录的分区偏移量（Offset）精确回退重读。
- **数据汇幂等或支持两阶段提交（2PC）**：
  - **幂等更新（Upsert）**：在 JDBC、Elasticsearch 或 MongoDB 动态表中声明主键（`PRIMARY KEY (...) NOT ENFORCED`），使重放记录按相同主键覆盖写入；
  - **事务两阶段提交**：如 [Apache Kafka 连接器](../../connectors/datastream/kafka.md)设置 `'sink.delivery-guarantee' = 'exactly-once'`，在检查点生成时预提交事务，并在收到 JobManager 发出的检查点完成通知后正式提交事务。

## 5. 故障恢复流程与运维巡检

### 自动故障恢复行为

1. **TaskManager 异常离线或子进程故障**：
   - 当某个 TaskManager 超过 `heartbeat.timeout`（默认 `3000` ms）未上报心跳时，ResourceManager 将其移出可用节点并通知 JobMaster。
   - JobMaster 立即中止当前正在进行中的未完成检查点，按流水线区域（Pipelined Region）定位受影响的任务集合，向集群申请可用任务槽重新部署任务，并自动加载 `latest_checkpoint`（最新已完成检查点）的状态句柄继续运行。
   - 若作业包含运行自定义 Java 字节码的进程外 JVM Worker，当单个 Worker 子进程异常退出时，可在 `jm.toml` 中通过 `jvm.worker.max-restarts` 控制最大自动拉起重启次数，故障同样回退至最新已完成检查点。
2. **JobManager 故障切换与存储自愈**：
   - **高可用模式**：配置双 JobManager 高可用（见[高可用部署指南](../../deployment/ha/overview.md)）后，备用节点在租约过期后自动晋升为 Active，从共享存储读取作业图并扫描 `<checkpoint.dir>/<job_id>/`，使未完成作业无缝从最新已完成检查点恢复。
   - **元数据损坏自动回退**：检查点存储在恢复阶段（`recover`）会按检查点 ID 从大到小逐个校验 `_metadata` 的完整性与 CRC-32。若最新一期检查点在写入中途遭遇宿主机断电导致 `_metadata` 或 `_index` 截断，引擎会自动清理残余 `.tmp` 文件、重建 `_index`，并**安全回退到上一个完整有效的检查点**。

### 日常运维巡检命令

在生产值班中，既可以通过官方 Apache Flink 2.0.0 Web UI 进入作业详情的 **Checkpoints** 页签查看统计面板，也可以通过 REST API 实时巡检检查点健康度。

![在官方 Web UI 的 Checkpoints 页签巡检已完成检查点计数、端到端耗时与各算子状态体积](../../assets/screenshots/ops_checkpoints_webui.png)

1. **查询作业列表获取 `<job_id>`**：

   ```bash
   ./bin/flink -m 127.0.0.1:8081 list
   ```

2. **通过 REST API 查询检查点统计与历史记录**：

   ```bash
   curl -fsS http://127.0.0.1:8081/jobs/<job_id>/checkpoints
   ```

   重点核对返回 JSON 中的以下字段：
   - `counts.completed` / `counts.failed` / `counts.in_progress`：已完成次数是否按设定周期稳定递增，失败计数是否持续增长；
   - `counts.restored` 与 `latest.restored`：作业近期是否发生过故障重启、恢复所使用的检查点 `id` 及 `is_savepoint` 标记（区分故障自动恢复与从保存点手动启动）；
   - `latest.completed.end_to_end_duration` 与 `state_size`：单次检查点端到端耗时是否逼近 `timeout_ms`，状态体积是否存在异常膨胀；
   - `history`：最近各次检查点的状态（`COMPLETED` / `IN_PROGRESS` / `FAILED`）明细。

如果发现检查点频繁超时、失败或恢复报错，请对照[生产故障排查手册](../debugging/troubleshooting.md)定位磁盘 I/O、反压或目录权限问题。

## 相关文档

- [Savepoint 运维指南](savepoints.md)
- [状态后端选型与配置](state_backends.md)
- [作业升级与扩缩容指南](../upgrading.md)
- [监控与指标指南](../monitoring/metrics.md)
- [高可用（HA）部署指南](../../deployment/ha/overview.md)
