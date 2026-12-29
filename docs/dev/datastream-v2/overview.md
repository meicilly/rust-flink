# DataStream API V2 概览

DataStream API V2 使用 `DataStream<T>` 表示元素类型为 `T` 的数据流。程序从执行环境创建流，通过转换、分区和连接操作生成新流，最后收集结果或将记录写入外部系统。

Rust-Flink 的 [`flink-datastream`](../../../crates/flink-datastream/src/lib.rs) 已随**三期 M6-Step1 正式签收**（2026-12-27）。其编程模型对齐 Apache Flink 2.0.0 DataStream API V2（FLIP-408、FLIP-409）。可以在本地串行处理有界输入，也可以将转换[编译为分布式 JobGraph](#编译为分布式-jobgraph)，查看并行度、分区和状态声明。分布式编译与多进程恢复验证已纳入正式签收的 M10 全量里程碑。

## 编写 DataStream 程序

下面的程序按门店计算累计订单金额。输入记录的第一个字段是门店编号，第二个字段是金额。每收到一条记录，`reduce` 就输出该门店最新的累计值。

```rust
use flink_datastream::{ExecutionEnvironment, Result};

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let totals = env
        .from_collection([(7, 3), (9, 4), (7, 5)])
        .key_by(|order| order.0)
        .reduce(|(shop, total), (_, amount)| (shop, total + amount))
        .collect()?;

    assert_eq!(totals, [(7, 3), (9, 4), (7, 8)]);
    Ok(())
}
```

门店 7 的第一笔订单直接产生结果 `(7, 3)`。处理门店 9 的订单时，门店 7 的累计值保持不变。门店 7 的第二笔订单到达后，累计值变为 8。

### 创建执行环境和数据流

[`ExecutionEnvironment::new()`](../../../crates/flink-datastream/src/stream.rs) 创建本地执行环境。默认执行模式为 `RuntimeExecutionMode::Streaming`，默认并行度为 1。可以使用 `set_execution_mode(RuntimeExecutionMode::Batch)` 切换模式，使用 `set_parallelism(n)` 指定大于 0 的并行度。这两项设置可在处理函数的上下文中读取。

- `from_collection` 接收可迭代的记录集合。
- `from_events` 接收 `StreamEvent<T>` 序列。除了 `Record(T)`，还可以传入 `Watermark(WatermarkEvent)` 和 `ProcessingTime(i64)`，显式控制水位线和处理时间。

创建源时，执行环境将输入收集到内存中。后续的转换采用惰性执行。`map` 将一条记录转换为另一条记录，`filter` 检查记录的引用并保留满足条件的记录，`flat_map` 将一条记录展开为零条或多条记录。这些转换按原顺序传递水位线和处理时间事件。

### 分区与连接

`DataStream::key_by` 接收一个键选择函数。该函数从 `&T` 提取键 `K`，相同键的记录进入同一个分区。返回的 `KeyedStream<K, T>` 支持 `reduce` 和 `process`，两个操作都返回普通的 `DataStream`。键类型须满足 `Eq + Hash + Clone + 'static`，`reduce` 还要求记录类型实现 `Clone`。

`DataStream::connect_and_process` 连接同一执行环境中的两条非广播流。两侧记录类型可以不同。执行引擎从第一路开始交替读取可用的输入，每路输入结束时分别调用对应的结束回调。连接来自不同执行环境的流会在执行时返回错误。

### 触发执行

| 入口 | 执行时机和结果 |
| --- | --- |
| `stream.collect()` | 立即执行该流，返回 `Result<Vec<T>>`，只包含数据记录。 |
| `stream.collect_events()` | 立即执行该流，返回 `Result<Vec<StreamEvent<T>>>`，保留输出中的控制事件。 |
| `stream.to_sink(f)`、`stream.try_to_sink(f)` | 登记本地输出函数，在 `env.execute()` 时逐条调用。后者的闭包返回 `Result<()>`，可以报告写入错误。 |
| `stream.to_connector(sink)` | 登记 `flink_connectors::Sink<T>`。写入器在输入结束时调用 `flush(true)` 和 `prepare_commit()`。如果有待提交的数据，但连接器没有提供提交器，执行会返回错误。 |

`ExecutionEnvironment::execute()` 按登记顺序执行本次取出的所有输出任务。成功时，`JobExecutionResult` 的 `sinks_executed` 和 `records_written` 分别给出已执行的输出任务数和写出的记录总数。任一任务失败都会终止本次执行。再次调用 `execute()` 不会重放已取出的任务。

## 编译为分布式 JobGraph

如果要在执行前检查作业如何分区，可以先编译作业图。下面仍按门店累计订单金额，把并行度和最大并行度都设为 2。编译后，从 `Reduce` 顶点的输入边找到分区器，查询门店 7 所属的子任务。

```rust
use flink_datastream::{
    CheckpointConfig, ExecutionEnvironment, JobGraphTranslationConfig, Result,
};

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    env.set_parallelism(2)?;
    env.from_collection([(7_i32, 3), (9, 4), (7, 5)])
        .key_by(|order| order.0)
        .with_key_selector_name("shop")
        .reduce(|(shop, total), (_, amount)| (shop, total + amount))
        .to_sink(drop);

    let mut config = JobGraphTranslationConfig::new("门店累计金额");
    config.max_parallelism = Some(2);
    config.checkpoint = Some(CheckpointConfig::new(1000));
    let plan = env.compile_to_job_graph(config)?;
    let reduce = &plan.job_graph.vertices[1];
    let input = &reduce.inputs[0];
    let owner = plan.partitioners[&input.source].partition_for_key(&7_i32)?;
    assert!(owner < reduce.parallelism);
    assert_eq!(env.execute()?.records_written, 3);
    Ok(())
}
```

编译只读取转换和声明，不调用记录处理函数，也不会取走已登记的 Sink。示例最后的 `execute()` 仍在本地执行。若只想查看某条流的上游，可以在登记 Sink 前调用 `stream.compile_to_job_graph(config)`。

### 编译入口与计划

[`translator` 模块](../../../crates/flink-datastream/src/translator/mod.rs)的公开类型也可以从 `flink_datastream` 根模块导入。[流接口](../../../crates/flink-datastream/src/stream.rs)提供编译入口，[`job_graph_translator.rs`](../../../crates/flink-datastream/src/translator/job_graph_translator.rs) 负责生成和校验物理图。

| 公开接口 | 用途 |
| --- | --- |
| `ExecutionEnvironment::compile_to_job_graph` | 编译环境中所有待执行的 Sink，等价于 `JobGraphTranslator::new(config).translate_to_job_graph(&env)`。 |
| `JobGraphTranslator::new`、`JobGraphTranslator::translate_to_job_graph` | 用指定配置创建编译器，再按登记顺序从各个 Sink 反向遍历，复用 `fork()` 共享的上游。没有待编译的 Sink 时返回错误。 |
| `DataStream::compile_to_job_graph` | 以当前转换为终点，只编译它和可达的上游，不补建 Sink。 |
| `JobGraphTranslationConfig::new`、`JobGraphTranslationConfig::validate` | 设置和校验作业级配置，包括默认并行度、槽共享组、`CheckpointConfig`、`StateBackend` 和 `RestartStrategy`。未指定 `default_parallelism` 时使用编译时的环境并行度。 |
| `OperatorConfig`、`DataStream::with_operator_config` | 覆盖当前转换的名称、`OperatorID`、并行度、最大并行度、槽共享组或源的水位线策略。需要在调整拓扑后保留状态标识时，可显式设置 `id`。 |
| `TranslatedJobGraph::validate` | 检查原生 `JobGraph` 的拓扑、顶点与算子 ID、输入边、分区器及槽数。可在反序列化完整计划后再次调用。 |
| `TranslatedJobGraph::to_submission_json` | 生成 [`flink run` 接受的版本 1 作业图](../../deployment/cli.md#jobgraph-格式与执行限制)。 |

`TranslatedJobGraph` 的 `job_graph` 用于调度，`execution_mode` 和 `config` 保存执行模式与作业配置。`vertices` 按 `JobVertexID` 索引 `VertexMetadata`，其中的 `OperatorMetadata` 按算子链顺序记录 `OperatorKind`、实现名称、`StateMetadata` 和水位线声明。`partitioners` 按 `IntermediateDataSetID` 索引 `StreamPartitioner`。

默认每个转换生成一个物理顶点。设置 `operator_chaining = true` 后，只有当前算子为单输入、上游只有一个消费者、边上没有按键重分区，且并行度、最大并行度和槽共享组都相同时，才能合并相邻算子。Source 和 Sink 各自保留独立顶点。流模式产生 `PipelinedBounded` 中间结果，批模式产生 `Blocking` 中间结果。

### 并行分区与 KeyBy Shuffle

`key_by` 将分区要求放在下游 `reduce` 或 `process` 的输入边上。示例生成 `Source → Reduce → Sink` 三个顶点，`Reduce` 的键控值状态名为 `_op_state`。每个顶点的并行度和最大并行度均须在 1 到 32768 之间，最大并行度不得小于并行度。

| 输入条件 | `StreamPartitioner` | `DistributionPattern` |
| --- | --- | --- |
| 已指定键选择函数，即使上下游并行度相同 | `KeyBy`，保存 `KeySelectorMetadata` 和下游的并行度、最大并行度 | `AllToAll` |
| 未指定键，且并行度相同 | `Forward`，按子任务编号转发 | `Pointwise` |
| 未指定键，且并行度不同 | `Rebalance`，重新分区 | `AllToAll` |

`StreamPartitioner::partition_for_key` 接收**已提取的键**，仅适用于 `KeyBy` 边。它通过 [`KeyGroupRangeAssignment`](../../../crates/flink-core/src/key_group.rs) 对实现 `JavaHashCode` 的键计算 MurmurHash，再按最大并行度取余得到键组。目标子任务编号为 `键组编号 × 并行度 / 最大并行度` 的整数部分。同一布局下，相同键始终交给同一子任务。`with_key_selector_name` 为选择函数指定名称，部署时仍须提供提取键的代码。

### 完整计划与提交文件

需要在另一个进程绑定函数、选择分区器或读取水位线策略时，应使用 Serde 保存完整的 `TranslatedJobGraph`。计划记录函数的标识，不序列化 Rust 闭包。`to_submission_json()` 只导出版本 1 能表达的拓扑、源数值、检查点开关与间隔、超时和保存点恢复选项。

源记录全部为 `u64`、`u32` 或非负的 `i64`、`i32` 时可以导出 `values`。上例中的二元组无法直接导出，`values` 为 `null`，[数值执行器](../../../crates/flink-cluster/src/job_graph_execution.rs)会使用计数源和默认求和操作。仅提交这份 JSON 无法重现门店分组、用户归约函数或跨节点水位线协调。

## 处理函数

需要访问状态、注册定时器或处理水位线时，可以实现[处理函数](../../../crates/flink-datastream/src/process.rs)。记录回调接收一条输入记录，通过 `Collector::collect` 输出零条或多条记录。

- `OneInputStreamProcessFunction<In, Out>` 用于 `DataStream::process` 或 `KeyedStream::process`。必须实现 `process_record`。还可以通过 `on_watermark` 处理水位线，通过 `end_input` 处理输入结束事件。
- `TwoInputNonBroadcastStreamProcessFunction<In1, In2, Out>` 用于 `connect_and_process`。必须分别实现 `process_record_from_first_input` 和 `process_record_from_second_input`。两路水位线回调为 `on_watermark_from_first_input` 和 `on_watermark_from_second_input`，输入结束回调为 `end_first_input` 和 `end_second_input`。

除记录回调外，其他回调都有默认实现。两种处理函数都会在处理输入之前调用 `open(&mut self, ctx: &NonPartitionedContext)`，正常处理完所有输入后调用 `close(&mut self)`。两个方法都返回 `Result<()>`。

### 上下文与状态声明

记录和定时器回调接收 `&mut PartitionedContext`。在键控流上，可通过 `ctx.current_key::<K>()?` 取得当前键的引用，通过 `ctx.state_manager()` 访问该键的状态。未按键分区的单输入处理函数以及双输入处理函数各使用一个无键分区。在这些分区中查询当前键会返回错误。

`open`、水位线和输入结束回调接收 `&NonPartitionedContext`。可以读取 `execution_mode`、`parallelism`，以及 `current_processing_time()` 和 `current_event_time()`，这些回调没有当前键。

在 `fn uses_states(&self) -> Vec<StateDeclaration>` 中列出处理函数所需的[状态声明](../../../crates/flink-datastream/src/state.rs)。使用声明的 `declaration()` 方法或 `into()` 可以将不同类型的声明放在同一个列表中。

`StateDeclaration` 记录名称 `name`、状态种类 `kind`、重分配模式 `redistribution_mode` 和可选的重分配策略 `redistribution_strategy`。三类声明的重分配模式默认为 `RedistributionMode::None`。列表状态可通过 `redistribute_by` 指定 `RedistributionStrategy::Split` 或 `RedistributionStrategy::Union`，同时将模式设为 `RedistributionMode::Redistributable`。

| 声明 | `StateManager` 方法 | 状态句柄及操作 |
| --- | --- | --- |
| `ValueStateDeclaration<V>` | `value_state(&declaration)?` | `ValueState` 通过 `value()` 返回 `Option<&V>`，通过 `update` 替换当前值。 |
| `ListStateDeclaration<V>` | `list_state(&declaration)?` | `ListState` 通过 `get()` 读取切片，`add` 追加一个值，`update` 替换整个列表。 |
| `MapStateDeclaration<K, V>` | `map_state(&declaration)?` | `MapState` 支持 `get`、`put`、`remove` 和 `entries`，映射键须实现 `Ord`。 |

三类状态都可以通过 `clear()` 清空。状态名不能为空或全为空白字符。同名声明必须一致。访问未声明的状态或请求的存储类型不匹配时，状态管理器返回错误。状态句柄借用当前分区的存储，应在回调中获取和使用。

### 在指定的事件时间输出结果

下面的单输入处理函数把每个门店的累计金额保存在 `ValueState` 中。每条记录都注册时间戳为 10 的事件时间定时器。同一门店重复注册相同的定时器只会触发一次。

```rust
use flink_datastream::StreamEvent::Record;
use flink_datastream::*;

struct Totals {
    amount: ValueStateDeclaration<i64>,
}

impl OneInputStreamProcessFunction<(i32, i64), (i32, i64)> for Totals {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.amount.declaration()]
    }

    fn process_record(
        &mut self,
        (_, amount): (i32, i64),
        _out: &mut Collector<(i32, i64)>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let mut total = ctx.state_manager().value_state(&self.amount)?;
        let previous = total.value().copied().unwrap_or(0);
        total.update(previous + amount);
        ctx.event_time_manager().register_timer(10);
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        _timestamp: i64,
        out: &mut Collector<(i32, i64)>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let shop = *ctx.current_key::<i32>()?;
        let mut total = ctx.state_manager().value_state(&self.amount)?;
        if let Some(&amount) = total.value() {
            out.collect((shop, amount));
            total.clear();
        }
        Ok(())
    }
}

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let mark = StreamEvent::watermark(WatermarkEvent::event_time(10));
    let events = env
        .from_events([Record((7, 3)), Record((9, 4)), Record((7, 5)), mark.clone()])
        .key_by(|order| order.0)
        .process(Totals {
            amount: ValueStateDeclaration::new("amount"),
        })
        .collect_events()?;

    assert_eq!(events, [Record((7, 8)), Record((9, 4)), mark]);
    Ok(())
}
```

在这个例子中，水位线到达后，算子先在各定时器所属的分区上执行回调，再处理和转发水位线。因此，两个门店的汇总记录都出现在水位线之前。

### 处理时间与事件时间

[`ProcessingTimeManager` 和 `EventTimeManager`](../../../crates/flink-datastream/src/context.rs) 分别通过 `ctx.processing_time_manager()` 和 `ctx.event_time_manager()` 获取。两者都提供 `current_time() -> i64`、`register_timer(timestamp: i64) -> bool` 和 `delete_timer(timestamp: i64) -> bool`。后两个方法分别报告是否新增或删除了定时器。

- **处理时间**从 0 开始。每次调用记录回调之前，算子的虚拟时钟前进一个单位。`StreamEvent::ProcessingTime(t)` 将时钟推进到至少 `t`。到期时调用 `on_processing_timer`。
- **事件时间**从 `i64::MIN` 开始，由内置事件时间水位线推进。到期时调用 `on_event_timer`。单输入结束时，事件时间推进到 `i64::MAX`，随后调用 `end_input`。输入结束不会自动触发尚未到期的处理时间定时器。

两种定时器回调的参数依次为 `&mut self`、`i64` 时间戳、`&mut Collector<Out>` 和 `&mut PartitionedContext`，返回 `Result<()>`。同一时钟上的定时器按时间戳顺序触发，时间戳相同时按分区首次出现的顺序触发。

## 水位线

[`WatermarkDeclaration<T>`](../../../crates/flink-datastream/src/watermark.rs) 定义水位线的标识符、合并规则和传递方式。调用 `declaration.watermark(value)` 创建 `Watermark<T>`。`WatermarkSpec` 和 `WatermarkEvent` 分别封装声明和实际事件。

| 值类型 | 可用的 `WatermarkCombiner` | 事件变体 |
| --- | --- | --- |
| `i64` | `Min`、`Max` | `WatermarkEvent::Long` |
| `bool` | `And`、`Or` | `WatermarkEvent::Bool` |

同一标识符的声明必须一致。`WatermarkDeclaration::event_time()` 使用常量 `EVENT_TIME` 指定的保留标识符 `BUILTIN_API_EVENT_TIME`，按 `Min` 规则合并，并等待所有通道。其他数值水位线可传递应用进度，但不会推进事件时间。

### 发送和转发

处理函数要主动发送水位线，须在 `fn uses_watermarks(&self) -> Vec<WatermarkSpec>` 中返回相应声明，再调用 `out.emit_watermark(declaration.watermark(value))?`。从输入接收并按默认策略转发水位线时，无需重复声明。

水位线回调接收 `&WatermarkEvent`、`&mut Collector<Out>` 和 `&NonPartitionedContext`，返回 `Result<WatermarkHandlingResult>`。默认返回 `Peek`，按照声明的 `HandlingStrategy` 决定是否继续传递。默认策略为 `Forward`，也可以通过 `with_handling_strategy(HandlingStrategy::Ignore)` 忽略该水位线。返回 `Poll` 表示该次更新已被消费。即使水位线被消费，算子自身的事件时钟仍按输入推进。

### 双输入合并与对齐

默认情况下，两路输入按标识符合并最近可转发的水位线值，合并结果未变时不重复输出。`with_wait_for_all_channels(true)` 要求两侧都提供初值后才开始输出。对于内置事件时间，算子按两路进度的较小值推进时钟，已结束的一路按 `i64::MAX` 处理。

`with_alignment(true)` 会同时启用等待所有通道的选项，并暂停先到达水位线的一路。下面的双输入处理函数将两个输入的记录转换为字符串。第一路的记录 `2` 位于对齐水位线之后，必须等到第二路也到达该水位线后才能处理。

```rust
use flink_datastream::StreamEvent::Record;
use flink_datastream::*;

struct Merge;

impl TwoInputNonBroadcastStreamProcessFunction<i32, &'static str, String> for Merge {
    fn process_record_from_first_input(
        &mut self,
        n: i32,
        out: &mut Collector<String>,
        _ctx: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(n.to_string());
        Ok(())
    }

    fn process_record_from_second_input(
        &mut self,
        text: &'static str,
        out: &mut Collector<String>,
        _ctx: &mut PartitionedContext,
    ) -> Result<()> {
        out.collect(text.to_owned());
        Ok(())
    }
}

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let sync =
        WatermarkDeclaration::<i64>::new("sync", WatermarkCombiner::Min).with_alignment(true);
    let left = env.from_events([StreamEvent::watermark(sync.watermark(1)), Record(2)]);
    let right = env.from_events([
        Record("a"),
        Record("b"),
        StreamEvent::watermark(sync.watermark(1)),
    ]);
    let events = left.connect_and_process(right, Merge).collect_events()?;

    assert_eq!(
        events,
        [
            Record("a".to_owned()),
            Record("b".to_owned()),
            StreamEvent::watermark(sync.watermark(1)),
            Record("2".to_owned()),
        ]
    );
    Ok(())
}
```

每轮对齐要求两侧的水位线标识符和值相同。只有两侧都允许转发，才会输出该水位线。对齐值不匹配，或等待期间另一路输入结束，执行都会失败。

### 跨节点 Watermark 对齐

当并行数据源的读取速度不同时，可以用 `DataStream::with_watermark_strategy` 在 **Source** 上声明 `WatermarkStrategy`。给定已观测到的最大时间戳 `t`，`WatermarkStrategy::watermark_for_max_timestamp` 按 `t - out_of_orderness_ms - 1` 计算水位线，减法采用饱和运算。`idle_timeout_ms` 可指定空闲超时。`alignment` 中的 `WatermarkAlignment` 指定组名 `watermark_group`、最大允许偏差 `max_allowed_watermark_drift_ms` 和更新间隔 `update_interval_ms`。

`WatermarkAlignment::params()` 将声明转换为运行时的 `WatermarkAlignmentParams`。[协调器与读取控制器](../../../crates/flink-streaming-runtime/src/watermark_alignment.rs)按以下方式配合。

1. `WatermarkAlignmentCoordinator` 汇总同组活跃参与者的水位线，将最小水位线加上最大允许偏差作为上限。空闲参与者不拖慢组内进度。
2. `WatermarkAlignmentController` 根据上限暂停超前的活跃分片。当上限追上分片的水位线时，读取器可恢复读取。各分片无需报告完全相同的值。

例如，[对齐测试](../../../crates/flink-datastream/src/tests.rs)中三个子任务的水位线分别为 100、90 和 70 毫秒，允许偏差为 5 毫秒。上限为 75，前两个分片暂停。最慢分片推进到 88 时，上限变为 93，第二个分片恢复。该测试在同一进程内传递报告和对齐事件。跨节点部署还需在读取器与协调器之间传递这些消息，并由读取器执行暂停和恢复。下述多进程测试没有覆盖这条网络路径。

## 多 TaskManager 分区与故障恢复

`JobGraphTranslationConfig` 默认不启用周期性检查点。`CheckpointConfig::new(1000)` 声明 1000 毫秒的间隔，模式默认为 `CheckpointingMode::ExactlyOnce`，也可选 `AtLeastOnce`。间隔和显式指定的超时必须为正数。完整计划保留存储位置、状态后端和重启策略。本地 `execute()` 不会据此启动检查点或重启任务。

[多进程端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) `datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery` 使用两个测试子进程分别承担 TaskManager 的分区工作。测试把 DataStream 和 [CEP](../../libs/cep.md) 编译为两份共享作业 ID 的计划，并按以下步骤验证恢复。

1. 两个进程读取完整计划，分别用两个分区器计算 1 到 16 号账户的归属，核对结果一致后只处理本分区的键。并行度和最大并行度均为 2，每个进程负责一个键组。
2. 第 1 轮后，每个进程把累计值和 CEP 活跃匹配路径写入[文件系统检查点存储](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs)。父进程收齐文件句柄，按算子 ID 和子任务编号登记键组状态，完成 Checkpoint 1。
3. 第 2 轮已处理、结果尚未提交时，父进程向编号为 1 的子进程发送 `SIGKILL`，确认其因信号 9 退出且没有输出文件，再启动替代进程。新进程从 `chk-1` 恢复该分区的状态，从第 2 轮重放到第 4 轮。
4. 对每个账户 `k`，四轮输入为 `k`、`2k`、`3k`、`4k`。合并结果后，每个键恰有一个累计值 `10k` 和两组 CEP 匹配。

这里由测试程序分配键、协调快照、重启进程和控制输出提交。测试验证了固定并行度下的分区一致性和文件状态恢复，未通过独立的 `flink-taskmanager` 进程传输 Shuffle 数据，也未验证任意外部 Sink 的端到端精确一次语义。

## 与 Apache Flink 2.0.0 的兼容边界

- 本地执行引擎要求输入有界。两种执行模式均串行运行，设置并行度不会启动并行子任务。`execute()` 尚未对接分布式运行时的作业提交接口。
- 当前提供单输入和双输入非广播处理函数。双输入连接没有按键分区或广播状态接口，也没有内置的窗口连接操作。
- 本地执行的状态保存在内存中。重分配模式和策略仅作为声明信息保存，本地执行引擎尚未实现检查点恢复和扩缩容时的状态重分配。
- 处理时间使用虚拟时钟。双输入的 `with_alignment(true)` 控制本地读取顺序，源端的 `WatermarkAlignment` 用于协调并行读取进度。

## 验证

在工作区根目录运行以下命令。[测试用例](../../../crates/flink-datastream/src/tests.rs)覆盖按键归约、状态隔离、定时器、水位线合并与对齐，以及有界数据的写入和提交。其中 `runtime_scheduler_routes_two_sources_by_key_to_three_subtasks` 在本地调度器中将两个源子任务的数据按键路由到三个下游子任务，`compiled_watermarks_pause_fast_partitions_until_the_group_advances` 验证分片暂停和恢复。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-datastream
```

## 相关文档

- [Table API 与 SQL 概览](../table/overview.md)
- [文件连接器](../../connectors/datastream/file.md)
- [检查点与容错](../../ops/state/checkpoints.md)
- [指标系统与 Reporter](../../ops/metrics.md)
