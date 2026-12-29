# DataStream API V2 开发指南

DataStream API V2 是对标 Apache Flink 2.0.0 新一代流处理架构构建的核心扩展编程模型。与传统流处理接口将分区、状态、时间与高层算子耦合在一起不同，Rust-Flink 的 DataStream API V2 将有状态流处理清晰拆解为**基础原语（Fundamental Primitives）**与**高层扩展（High-Level Extensions）**，并在运行时层提供面向大状态与远端存储的**异步状态（Async State）**执行机制。

本文面向需要精细掌控算子分区拓扑、多通道自定义水位线对齐、算子状态重分配契约以及高吞吐异步状态访问的开发者。如果你希望先快速编写常规的转换、聚合与窗口作业，可先阅读 [DataStream API 开发指南](../datastream/overview.md)。

## V2 核心架构与适用场景

在 DataStream API V2 中，流处理能力按职责划分为两层：

| 分层 | 包含的核心组件 | 设计定位 |
| --- | --- | --- |
| **基础原语（引擎必供）** | 数据流（`DataStream` / `KeyedStream`）、显式分区（Partitioning）、处理函数（`ProcessFunction`）、声明式状态（`StateDeclaration`）、处理时间服务（`ProcessingTimeManager`）、通用水位线框架（`WatermarkDeclaration`） | 框架必须原生提供的底层语义契约，确保类型安全、无键/有键上下文隔离与分布式状态一致性 |
| **高层扩展（便捷组合）** | 事件时间定时器（`EventTimeManager`）、归约（`reduce`）、事件时间窗口与双流关联模式 | 建立在基础原语之上的高频计算语法糖，兼顾开发效率与底层可控性 |

### 何时选择 DataStream API V2 扩展模型？

- **需要编译期与运行期严格区分有键/无键上下文**：避免在 `open`、水位线回调或输入结束回调中误读写某个特定业务键的状态。
- **需要传递自定义进度信号或做多流对齐**：除内置事件时间外，还需在流中广播自定义业务水位线（如“批次封账水位线”或“维表刷新栅栏”），或暂停读取过快的输入通道以控制双流状态体积。
- **需要显式规划拓扑演进与算子链边界**：在重构代码后通过固定 `OperatorID` 兼容历史保存点，或在执行前静态验算任意业务键归属的子任务分片。
- **需要异步状态访问（Async State）突破同步 I/O 瓶颈**：在对接磁盘/存算分离状态后端（如 ForSt、RocksDB）时，让不同键的状态请求并发攒批执行，同时严格保持单键内部的处理顺序。

---

## 显式分区模型（Partitioning）与拓扑控制

DataStream API V2 将“数据如何分区”显式编码在类型系统与物理图边（Edge）上。未经分区的流为 `DataStream<T>`；调用 `key_by` 后转为 `KeyedStream<K, T>`，其分区要求挂载在紧邻下游算子（`reduce` 或 `process`）的输入边上。

### 1. 三类物理分区器与分发模式

编译分布式 `JobGraph` 时，翻译器（`JobGraphTranslator`）根据上游键声明与上下游并行度自动推导输入边的 `StreamPartitioner` 与 `DistributionPattern`：

| 分区条件 | 物理分区器（`StreamPartitioner`） | 拓扑分发模式（`DistributionPattern`） | 路由规则 |
| --- | --- | --- | --- |
| 已通过 `key_by` 指定键选择器（无论上下游并行度是否相同） | `KeyBy` | `AllToAll` | 对键计算 MurmurHash（`JavaHashCode`），按 `max_parallelism` 取余映射至键组，再按 `key_group * parallelism / max_parallelism` 路由到唯一目标子任务 |
| 未指定键，且上下游并行度相同 | `Forward` | `Pointwise` | 按相同子任务编号一对一直传，满足附加条件时可合并为同一算子链 |
| 未指定键，且上下游并行度不同 | `Rebalance` | `AllToAll` | 跨子任务均匀重分区，平衡下游负载 |

所有顶点的 `parallelism` 与 `max_parallelism` 取值范围均为 `1..=32768`，且 `max_parallelism >= parallelism`。

### 2. 算子级元数据配置与分区静态验算

借助 `OperatorConfig` 与 `with_operator_config`，可以为任意转换步骤单独固定 `OperatorID`、并行度、最大并行度和槽共享组（Slot Sharing Group），并在编译出的 `TranslatedJobGraph` 上直接验算任意键的目标分区：

```rust
use flink_core::OperatorID;
use flink_datastream::{
    CheckpointConfig, CheckpointingMode, ExecutionEnvironment, JobGraphTranslationConfig,
    OperatorConfig, Result,
};

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    env.set_parallelism(4)?;

    // 显式指定固定 OperatorID，确保后续调整算子顺序后仍能从历史 Savepoint 精确映射状态
    let mut agg_cfg = OperatorConfig::new();
    agg_cfg.name = Some("AccountBalanceReduce".into());
    agg_cfg.id = Some(OperatorID::from_parts(0x1001, 0x2002));
    agg_cfg.parallelism = Some(4);
    agg_cfg.max_parallelism = Some(128);
    agg_cfg.slot_sharing_group = Some("stateful-core".into());

    env.from_collection([(42_i32, 100_i64), (7, 250), (42, -30)])
        .key_by(|(account_id, _)| *account_id)
        .with_key_selector_name("account_id")
        .reduce(|(id, bal), (_, delta)| (id, bal + delta))
        .with_operator_config(agg_cfg)
        .to_sink(drop);

    let mut job_cfg = JobGraphTranslationConfig::new("account-balance-v2");
    job_cfg.operator_chaining = true;
    let mut ckpt = CheckpointConfig::new(10_000);
    ckpt.mode = CheckpointingMode::ExactlyOnce;
    job_cfg.checkpoint = Some(ckpt);

    let plan = env.compile_to_job_graph(job_cfg)?;
    plan.validate()?;

    // 静态查询账户 42 被路由到的 Reduce 并行子任务编号（0..4）
    let reduce_vertex = &plan.job_graph.vertices[1];
    let key_by_edge = &reduce_vertex.inputs[0];
    let target_subtask = plan.partitioners[&key_by_edge.source].partition_for_key(&42_i32)?;
    assert!(target_subtask < reduce_vertex.parallelism);
    println!("账户 42 固定路由至子任务 #{target_subtask}");
    Ok(())
}
```

> **Rust-Flink 说明 / 兼容边界**：`JobGraphTranslationConfig` 默认将 `operator_chaining` 设为 `false`（每个转换独立成一个顶点，便于在开发期逐算子检查拓扑与状态元数据）。显式开启 `operator_chaining = true` 后，仅当相邻算子为单输入、上游无其他消费分支、边上无 `KeyBy` 重分区、且上下游的 `parallelism`、`max_parallelism` 与 `slot_sharing_group` 完全一致时才会合并进同一物理顶点；Source 与 Sink 始终各自保留独立顶点。

![Web UI 展示的算子级物理作业图拓扑与边分发模式（ALL_TO_ALL / FORWARD）](../../assets/screenshots/dev_java_jar_running_dag_webui.png)

---

## ProcessFunction 编程模型与双层上下文

在 V2 模型中，所有自定义有状态与时间驱动逻辑都统一收敛到两类 `ProcessFunction` trait：

- **`OneInputStreamProcessFunction<In, Out>`**：作用于单路 `DataStream::process` 或 `KeyedStream::process`。
- **`TwoInputNonBroadcastStreamProcessFunction<In1, In2, Out>`**：作用于 `left.connect_and_process(right, fn)`，连接同一执行环境下的两路异构数据流。

### 1. PartitionedContext 与 NonPartitionedContext 的职责隔离

V2 严格区分“绑定具体键分区的回调”与“算子实例级全局回调”，分别传入不同的上下文类型：

| 上下文类型 | 传入该上下文的回调方法 | 可访问能力 |
| --- | --- | --- |
| **`&mut PartitionedContext`** | `process_record`、`process_record_from_first_input`、`process_record_from_second_input`、`on_event_timer`、`on_processing_timer` | `current_key::<K>()?`（仅 `KeyedStream` 可取键）、`state_manager()`（读写当前分区状态）、`event_time_manager()`、`processing_time_manager()` |
| **`&NonPartitionedContext`** | `open`、`on_watermark`、`on_watermark_from_first_input`、`on_watermark_from_second_input`、`end_input`、`end_first_input`、`end_second_input` | `execution_mode()`、`parallelism()`、`current_processing_time()`、`current_event_time()`（无当前键，不可读写键控状态） |

在未调用 `key_by` 的单输入流或双输入连接流上，`PartitionedContext` 对应算子的无键分区（此时可通过 `state_manager()` 访问算子分区状态，但调用 `current_key` 会返回明确的状态错误）。

### 2. 声明式状态契约与重分配策略（StateDeclaration）

处理函数使用的所有状态必须在 `fn uses_states(&self) -> Vec<StateDeclaration>` 中显式声明；运行期访问未声明或类型不匹配的状态会被 `StateManager` 立即拦截：

- **`ValueStateDeclaration<V>`**：单值状态（`ValueStateDeclaration::new("name")`）。
- **`ListStateDeclaration<V>`**：列表状态；除默认不可重分配模式（`RedistributionMode::None`）外，还可调用 `.redistribute_by(RedistributionStrategy::Split)`（扩缩容时按子任务均匀切分列表）或 `.redistribute_by(RedistributionStrategy::Union)`（扩缩容时将全量列表合并广播给每个子任务），此时重分配模式自动标记为 `RedistributionMode::Redistributable`。
- **`MapStateDeclaration<K, V>`**：有序键值映射状态（要求映射键 `K: Ord`）。

### 3. 实战示例：基于状态与定时器的交易风控检测

下面的 `OneInputStreamProcessFunction` 演示了典型的实时小额试探欺诈检测：当同一账户出现小于 `10` 元的小额试探交易后，若在 `60` 秒事件时间内紧接着发生大于或等于 `5_000` 元的大额交易，立即发出告警；若 `60` 秒内未发生大额交易，则由事件时间定时器自动清除试探标记：

```rust
use flink_datastream::StreamEvent::Record;
use flink_datastream::*;

#[derive(Clone, Debug)]
struct Txn {
    account_id: u64,
    amount: i64,
    ts_ms: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct Alert {
    account_id: u64,
    suspect_amount: i64,
}

struct FraudDetector {
    small_seen: ValueStateDeclaration<bool>,
    cleanup_ts: ValueStateDeclaration<i64>,
}

impl FraudDetector {
    fn new() -> Self {
        Self {
            small_seen: ValueStateDeclaration::new("small_seen"),
            cleanup_ts: ValueStateDeclaration::new("cleanup_ts"),
        }
    }
}

impl OneInputStreamProcessFunction<Txn, Alert> for FraudDetector {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.small_seen.declaration(), self.cleanup_ts.declaration()]
    }

    fn process_record(
        &mut self,
        txn: Txn,
        out: &mut Collector<Alert>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let is_flagged = ctx
            .state_manager()
            .value_state(&self.small_seen)?
            .value()
            .copied()
            .unwrap_or(false);

        if is_flagged && txn.amount >= 5_000 {
            out.collect(Alert {
                account_id: txn.account_id,
                suspect_amount: txn.amount,
            });
            // 触发告警后清理状态与挂起的定时器
            if let Some(&timer_ts) = ctx.state_manager().value_state(&self.cleanup_ts)?.value() {
                ctx.event_time_manager().delete_timer(timer_ts);
            }
            ctx.state_manager().value_state(&self.small_seen)?.clear();
            ctx.state_manager().value_state(&self.cleanup_ts)?.clear();
            return Ok(());
        }

        if txn.amount < 10 {
            let expire_at = txn.ts_ms + 60_000;
            ctx.state_manager().value_state(&self.small_seen)?.update(true);
            ctx.state_manager().value_state(&self.cleanup_ts)?.update(expire_at);
            ctx.event_time_manager().register_timer(expire_at);
        }
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        _timestamp: i64,
        _out: &mut Collector<Alert>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        ctx.state_manager().value_state(&self.small_seen)?.clear();
        ctx.state_manager().value_state(&self.cleanup_ts)?.clear();
        Ok(())
    }
}

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let alerts = env
        .from_events([
            Record(Txn { account_id: 1, amount: 5, ts_ms: 1_000 }),
            StreamEvent::watermark(WatermarkEvent::event_time(1_000)),
            Record(Txn { account_id: 1, amount: 8_000, ts_ms: 20_000 }),
            // 账户 2 的小额试探超过 60 秒后才出现大额交易，不应误报
            Record(Txn { account_id: 2, amount: 3, ts_ms: 2_000 }),
            StreamEvent::watermark(WatermarkEvent::event_time(70_000)),
            Record(Txn { account_id: 2, amount: 9_000, ts_ms: 75_000 }),
        ])
        .key_by(|t| t.account_id)
        .process(FraudDetector::new())
        .collect()?;

    assert_eq!(
        alerts,
        [Alert { account_id: 1, suspect_amount: 8_000 }]
    );
    Ok(())
}
```

![DataStream 键控 ValueState 处理与跨并行度保存点状态恢复实跑输出](../../assets/screenshots/dev_datastream_pipeline_cli.png)

---

## 通用水位线声明与多流对齐（Watermark V2）

在 DataStream API V2 中，水位线不再局限于内置事件时间，而是泛化为可自定义的流内进度协调事件 `WatermarkDeclaration<T>`：

- **长整型水位线（`WatermarkDeclaration::<i64>::new(id, combiner)`）**：支持 `WatermarkCombiner::Min`（取各输入通道最小值）或 `WatermarkCombiner::Max`；其中 `WatermarkDeclaration::event_time()` 使用保留标识符 `BUILTIN_API_EVENT_TIME`（`Min` 合并 + 等待全部输入通道），专用于驱动事件时间时钟。
- **布尔型水位线（`WatermarkDeclaration::<bool>::new(id, combiner)`）**：支持 `WatermarkCombiner::And` 或 `WatermarkCombiner::Or`，适合表达“全部上游分片已完成字典加载”等栅栏信号。
- **转发策略控制**：可通过 `.with_handling_strategy(HandlingStrategy::Forward)`（默认）或 `HandlingStrategy::Ignore` 控制下游行为；在 `on_watermark` 回调中返回 `WatermarkHandlingResult::Peek` 按声明策略自动处理，或返回 `WatermarkHandlingResult::Poll` 拦截消费。处理函数若需主动向下游发送新水位线，只需在 `uses_watermarks(&self)` 中声明并调用 `out.emit_watermark(decl.watermark(val))?`。

### 双输入流精确对齐与源端跨分片对齐

当双路输入速度悬殊（例如实时主流消费最新消息，而回放历史流推进较慢）时，提供两层对齐保护：

1. **双输入算子水位线对齐**：在 `WatermarkDeclaration` 上调用 `.with_alignment(true)`，先到达该水位线的一路输入会自动暂停读取后续记录，直至另一路输入也抵达同一标识符与数值的水位线，随后合并向下游发出一次对齐水位线。
2. **Source 跨分片水位线对齐（`WatermarkAlignment`）**：在 `WatermarkStrategy` 的 `alignment` 字段配置 `WatermarkAlignment { watermark_group, max_allowed_watermark_drift_ms, update_interval_ms }`。运行时的 `WatermarkAlignmentCoordinator` 汇总同组所有活跃分片进度（空闲分片不拖慢进度），将“最慢分片水位线 + 最大允许偏差”设为组内读取上限，由 `WatermarkAlignmentController` 暂停超前分片并在慢分片追上后自动恢复。

---

## 异步状态编程模型（Async State）

### 1. 为什么需要异步状态模型？

在传统的同步状态访问模型中，算子线程每处理一条记录都要同步等待状态读写返回。当状态规模远超单机内存、依托磁盘型或存算分离后端（如 **ForSt** 或 **RocksDB**）存储时，频繁的单点同步 I/O 会导致算子线程大量空转等待。

对标 Apache Flink 2.0.0 的异步状态演进，Rust-Flink 在流运行时（`flink_streaming_runtime`）中提供了 **`AsyncExecutionController`** 与基于单线程邮箱模型的 **`AsyncStateDriver`**，实现了**“同键严格串行、异键并发攒批”**的非阻塞状态执行管线。

### 2. 核心执行机制

```text
输入记录 (Key=A, Key=B, Key=A')
        │
        ▼
┌───────────────────────────────────────────────────────────┐
│ AsyncExecutionController                                  │
│  ├─ KeyAccountingUnit（键占用记账：Key=A 与 Key=B 并发获锁；│
│  │                     后续同键 Key=A' 进入阻塞等待队列）   │
│  ├─ EpochManager（按水位线 / 检查点屏障划分 Epoch 世代）   │
│  └─ StateRequestBuffer（活跃队列按 batch_size 攒批触发）   │
└───────────────┬───────────────────────────▲───────────────┘
                │ execute_batch_requests     │ 状态回调投递回
                ▼                            │ MailboxExecutor
      后台异步 I/O Worker ──────────────► AsyncStateDriver
```

异步状态引擎由四个紧密协作的机制保证正确性与高吞吐：

1. **按业务键顺序互斥（`KeyAccountingUnit`）**：
   每条进入算子的记录通过 `controller.build_context(record, key, priority)?` 绑定 `RecordContext<K>`（自动计算所属键组并分配当前 `EpochId`）。当提交 `StateRequest`（如读取、更新或清空状态）时，若该键当前未被占用，立即登记占用并推入**活跃队列（Active Queue）**；若前一条相同键的记录仍有未完成的异步请求或嵌套回调，新请求自动进入**阻塞队列（Blocking Queue）**。待前一条记录最后一个回调执行完毕（`dispose_context`），引擎在锁保护下原子地将键所有权移交给下一条等待记录，绝不发生同键乱序读写。
2. **异键请求自动攒批（Batch Execution）**：
   `AsyncExecutionController::new(executor, max_parallelism, batch_size)` 接收 `max_parallelism`（`1..=32768`）与正整数批次大小 `batch_size`（`NonZeroUsize`）。当活跃队列积攒满 `batch_size` 个不同键的请求（或显式调用 `trigger_if_needed(true)` 强制刷新尾批）时，一次性交由底层 `StateExecutor::execute_batch_requests` 批量并行执行 I/O。
3. **单线程邮箱无锁回调（`AsyncStateDriver` + `MailboxExecutor`）**：
   调用 `controller.bind_mailbox(mailbox)?` 得到 `AsyncStateDriver`。耗时的数据读取与落盘 Future 在后台 `AsyncWorker` 中执行，而所有完成后的业务闭包回调（`submit_request(..., callback)`）、后续嵌套状态请求、键释放与状态切换全部投递回任务主线程的 `MailboxExecutor` 串行运行，业务回调内无需编写复杂的并发锁。
4. **Epoch 世代屏障排空（水位线与 Checkpoint 一致性）**：
   当算子收到水位线或检查点屏障时，调用 `driver.process_epoch(trigger, finish)`（或 `AsyncTaskController::barrier()`）关闭当前数据世代，先通过 `drain_inflight_records(0)` 排空屏障前所有在途状态请求及由定时器产生的新异步请求，再执行快照或转发水位线，确保快照边界绝不混入屏障后的状态修改。

### 3. 同步状态与异步状态的选型建议

| 评估维度 | 同步状态（`StateManager` / `HashMap` 后端） | 异步状态（`AsyncStateDriver` + `ForSt` / 分离存储后端） |
| --- | --- | --- |
| **状态规模** | 中小规模，可完全放入 TaskManager 可用物理内存 | 超大规模，依赖本地 SSD 分段存储或远端主存储 |
| **单次访问延迟与吞吐** | 纳秒级内存哈希查找，无线程切换与排队开销 | 单次 I/O 延迟较高，通过高并发异键攒批换取整体高吞吐 |
| **键分布敏感度** | 对热点键不敏感 | 异键越分散并发度越高；若极端单一热点键占比极高，同键互斥会自然退化为串行 |

有关 `AsyncExecutionController` 与 `ForSt` 状态后端的参数约束，请参阅 [配置参考](../../deployment/config.md)。

---

## 与 Apache Flink 2.0.0 的兼容边界

> **Rust-Flink 说明 / 兼容边界**：
> 1. **本地执行与分布式提交通道**：`flink_datastream::ExecutionEnvironment::execute()` 在当前进程内串行执行有界输入，用于算法开发、水位线对齐与状态单元测试；`compile_to_job_graph(config)?.to_submission_json()?` 导出的版本 1 JSON `JobGraph` 用于向集群提交拓扑、并行度、数值源与检查点配置，暂不跨进程传输任意 Rust 闭包。
> 2. **双流连接范围**：当前 V2 API 提供单输入处理函数与双输入非广播处理函数（`TwoInputNonBroadcastStreamProcessFunction`），暂未在 V2 Rust 接口中暴露双输入键控连接或 V2 广播状态接口（如需运行使用 `KeyedBroadcastProcessFunction` 的存量 Java Flink 2.0 作业，可直接通过 [Java JAR 兼容层](../java-jar/overview.md) 运行）。
> 3. **状态重分配声明与跨节点源对齐**：`ListStateDeclaration` 的 `Split` / `Union` 重分配策略会完整保存在编译后的 `TranslatedJobGraph` 元数据中，本地内存执行器本身不执行跨进程扩缩容恢复（跨并行度键组保存点恢复能力由流运行时状态后端承载，详见 [有状态流处理](../../concepts/stateful-stream-processing.md)）；`WatermarkAlignmentCoordinator` 的分片暂停与恢复已在进程内协调器验证，跨物理节点的读取器网络控制消息需结合具体分布式 Source 算子联动。

---

## 下一步

- **[DataStream API 开发指南](../datastream/overview.md)**：回顾完整的 Source、Transformation、Window、Sink 与集群 `flink run` 提交流程。
- **[Table API & SQL 总览](../table/overview.md)**：了解动态表、HiveCatalog 与流式关系查询。
- **[有状态流处理](../../concepts/stateful-stream-processing.md)**：深入理解键组扩缩容、对齐与非对齐检查点原理。
- **[配置参考](../../deployment/config.md)**：查阅 RocksDB、ForSt、可溢写堆状态后端与异步状态控制器配置项。
