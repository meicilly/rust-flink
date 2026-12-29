# 复杂事件处理（CEP）

复杂事件处理（Complex Event Processing，CEP）用于从事件流中识别符合指定模式的事件序列。例如，可以查找先出现小于 5 的值，随后在 10 毫秒内出现大于 10 的值的序列。

[`flink_libraries::cep`](../../crates/flink-libraries/src/cep/mod.rs) 提供模式定义、匹配算子和超时侧输出。这些接口已随二期 M4-Step2 签收。使用本地算子时，由调用方传入事件及其时间戳，并推进水位线。M10 全量里程碑已正式签收，支持将 [`PatternStream` 编译为分布式 JobGraph](#编译为分布式-jobgraph)，并验证了按键分区后的多进程状态恢复。

## 开始使用

下面的示例来自 [CEP 模块的文档测试](../../crates/flink-libraries/src/cep/mod.rs)。输入已按事件时间排序，可以直接使用 `CepOperator`。

```rust
use flink_libraries::cep::{CepOperator, Pattern};
use std::time::Duration;

fn main() -> rh_common_error::Result<()> {
    let pattern = Pattern::<i32>::begin("low")
        .where_cond(|&n| n < 5)
        .followed_by("high")
        .where_cond(|&n| n > 10)
        .within(Duration::from_millis(10));
    let mut op = CepOperator::new(pattern)?;
    op.process_element(3, 100);
    let result = op.process_element(12, 110);
    assert_eq!(result.matches[0].events["low"], [3]);
    assert_eq!(result.matches[0].events["high"], [12]);
    Ok(())
}
```

两个事件的时间戳分别是 100 和 110 毫秒，恰好相隔 10 毫秒。`within` 包含截止时刻。如果第二个事件的时间戳是 111 毫秒，且之前没有推进水位线，这次调用会返回超时的部分匹配，其中只有 `low`。

## 模式 API

[`Pattern<T>`](../../crates/flink-libraries/src/cep/pattern.rs) 由一系列命名的模式节点组成。每个节点可以有自己的条件和量词。模式匹配完成后，可以用节点名称取出相应的事件。

### 名称与条件

使用 `Pattern::begin(name)` 定义第一个节点。没有条件的节点接受任意事件。调用 `where_cond` 或 `or` 时，传入的闭包接收当前事件的引用，返回布尔值。

- `where_cond` 将新条件与已有条件按逻辑与组合。
- `or` 将新条件与已有条件按逻辑或组合。
- 条件按调用顺序从左到右组合，并采用短路求值。例如，`where_cond(a).or(b).where_cond(c)` 要求事件满足 `(a || b) && c`。

### 连续性

连接两个节点时，连续性决定匹配路径如何处理后续事件。假设第一个节点匹配字符 `a`，下一个节点匹配数字。对于输入 `a x 1 y 2`，三种连接方式的结果如下。

| 方法 | 连续性 | 匹配行为 | 示例结果 |
| --- | --- | --- | --- |
| `next(name)` | 严格连续 | 只有紧接着的事件可以匹配。 | `x` 使这条路径失效，没有匹配。 |
| `followed_by(name)` | 宽松连续 | 跳过不符合条件的事件，取第一个符合条件的事件。 | 匹配 `a 1`。 |
| `followed_by_any(name)` | 非确定性宽松连续 | 每遇到一个符合条件的事件，就产生一条匹配路径，同时保留继续等待的路径。 | 匹配 `a 1` 和 `a 2`。 |

同一事件可以参与多个匹配。匹配完成后，其他可能重叠的路径仍可继续匹配。

### 量词、可选节点与时间约束

| 方法 | 含义 |
| --- | --- |
| `times(n)` | 当前节点恰好匹配 `n` 次。省略量词时，节点默认匹配一次。 |
| `one_or_more()` | 匹配一次或多次。每个非空匹配前缀都可以继续匹配后续节点。 |
| `optional()` | 允许跳过整个节点。例如，`times(3).optional()` 可以匹配零次或三次。 |
| `within(duration)` | 用 `Duration` 限定第一个和最后一个匹配事件之间的时间，按毫秒计算，包含截止时刻。 |

节点间的连续性约束只作用于该节点的第一次匹配。重复匹配内部使用宽松连续。例如，`next("digits")` 要求第一个数字紧跟前一节点，使用 `times(3)` 后，输入 `a 1 x 2 y 3` 中的三个数字仍可以全部匹配。

### 编译模式

调用 `pattern.compile()` 或 [`Nfa::compile(pattern)`](../../crates/flink-libraries/src/cep/nfa.rs) 将模式编译为非确定有限自动机（NFA）。节点名称必须唯一，且不能为空或全为空白字符。`times` 的次数必须大于 0。同一节点重复设置量词、混用 `times` 与 `one_or_more`，或重复调用 `optional`，都会在编译模式时返回配置错误。

通过 `Nfa::states()` 可以查看状态列表。每个 `State` 都有名称 `name` 和转换列表 `transitions`。最后一个状态是接受状态。`StateTransition` 定义了三种转换。

| 转换 | 行为 |
| --- | --- |
| `Take` | 消费符合条件的事件。达到 `min_count` 后转到目标状态。 |
| `Ignore` | 忽略当前事件并继续等待。`on_match` 为真时，即使事件匹配也可以保留等待分支。 |
| `Proceed` | 不消费事件，直接用同一事件尝试目标状态，允许跳过可选节点或离开循环。 |

## 处理事件与水位线

根据输入的顺序和键选择[匹配算子](../../crates/flink-libraries/src/cep/operator.rs)。时间戳和水位线均以毫秒为单位。

| 接口 | 输入与处理方式 | 返回结果 |
| --- | --- | --- |
| `CepOperator<T>` | 单个隐式键。按时间戳非递减的顺序调用 `process_element(event, timestamp_ms)`。 | 立即返回 `CepOutput<T>`。 |
| `KeyedCepOperator<K, T>` | 调用 `process_element(key, event, timestamp_ms)`。每个键独立维护匹配路径和事件时间，键内有序即可。 | 立即返回该键的 `CepOutput<T>`。 |
| `PatternStream<T>` | 缓冲乱序事件。`advance_watermark(w)` 按时间戳从小到大处理所有时间戳不大于 `w` 的事件，相同时间戳保持到达顺序。 | `process_element` 返回是否接受事件。推进水位线时返回 `CepOutput<T>`。 |

三者都可以用 `new(pattern)` 创建。前两种算子还可以用 `from_nfa` 接收已编译的模式，并通过 `active_paths()` 查看活跃路径数。

**迟到事件**　时间戳小于或等于已推进的水位线的事件会被丢弃。`PatternStream::process_element` 对此返回 `false`。对直接处理有序输入的算子，如果某个键仍有活跃路径，时间戳早于该键上次处理时间的事件也会被丢弃。水位线对所有键生效。

### 匹配结果与超时侧输出

`CepOutput<T>` 将一次调用产生的结果分成两个列表。

- `matches` 包含完整匹配 `PatternMatch<T>`。`events` 按节点名称保存事件列表，每个列表保持消费顺序。跳过的可选节点不出现在映射中。`start_timestamp_ms` 和 `end_timestamp_ms` 分别为首尾匹配事件的时间戳。
- `timed_out` 包含超时的部分匹配 `TimedOutPartialMatch<T>`。`partial_match` 保存已匹配的事件，`timeout_timestamp_ms` 保存实际截止时刻。

设置 `within` 后，只有后续事件时间或水位线**超过**截止时刻，路径才会超时。水位线从 105 直接推进到 200 时，截止时刻为 110 的路径仍会报告 110。未设置 `within` 时，路径不会因时间推移而过期。

`CepOperator::advance_watermark` 直接返回超时列表，`KeyedCepOperator::advance_watermark` 返回键与超时结果的配对。`PatternStream` 先处理本次水位线覆盖的缓冲事件，再检查剩余路径是否超时。

## 编译为分布式 JobGraph

如果要为不同账户独立匹配事件，可以按账户分区。下面的模式要求奇数事件 `open` 后紧跟偶数事件 `close`。示例先编译并重新读取计划，再为同一账户处理两个事件。第一个事件到达后保存快照，恢复后只需输入第二个事件即可完成匹配。

```rust
use flink_libraries::cep::{
    CepDistributedCheckpointConfig, CepTranslationConfig, KeyedCepOperator,
    Pattern, PatternStream, TranslatedCepJobGraph,
};

fn condition(name: &str) -> Option<fn(&i32) -> bool> {
    match name {
        "open" => Some(|n| n % 2 != 0),
        "close" => Some(|n| n % 2 == 0),
        _ => None,
    }
}

fn main() -> rh_common_error::Result<()> {
    let pattern = Pattern::<i32>::begin("open")
        .where_cond(|n| n % 2 != 0)
        .next("close")
        .where_cond(|n| n % 2 == 0);
    let stream = PatternStream::new(pattern)?;
    let mut config = CepTranslationConfig::keyed("账户事件", 2, "account", "i32");
    config.max_parallelism = Some(2);
    config.checkpoint = Some(CepDistributedCheckpointConfig::new(1000));
    let plan = stream.compile_to_job_graph(config)?;
    let plan = TranslatedCepJobGraph::from_json(&plan.to_json()?)?;

    let spec = &plan.operator.pattern;
    let mut op = KeyedCepOperator::new(spec.bind_conditions(condition)?)?;
    op.process_element(7_i32, 71, 1);
    let snapshot = op.snapshot();
    let mut restored = KeyedCepOperator::restore(spec.bind_conditions(condition)?, snapshot)?;
    let result = restored.process_element(7, 72, 2);
    assert_eq!(result.matches[0].events["open"], [71]);
    assert_eq!(result.matches[0].events["close"], [72]);
    Ok(())
}
```

示例中的 `snapshot()` 和 `restore()` 由调用方执行。编译只读取模式定义，既不消费 `PatternStream` 中的事件，也不会把等待水位线的事件或正在匹配的路径写入作业图。

### 算子链与按键分区

以下两个入口都会通过 [`CepJobGraphTranslator::new(config)`](../../crates/flink-libraries/src/cep/cep_job_graph_translator.rs) 创建编译器。

- 已有 `PatternStream` 时，`PatternStream::compile_to_job_graph` 调用 `CepJobGraphTranslator::translate`，复用已编译的 NFA。
- 只有 `Pattern` 时，`Pattern::compile_to_job_graph` 调用 `CepJobGraphTranslator::translate_pattern`，根据模式定义编译 NFA 状态。

返回的 `TranslatedCepJobGraph` 包含 `job_graph`、`config`、`operator` 和 `partitioners`。算子链有三个独立的物理顶点，每个顶点包含一个算子，两条边的结果类型均为 `PipelinedBounded`。

| 配置 | 算子链 | 输入分区与并行度 |
| --- | --- | --- |
| `CepTranslationConfig::keyed(name, parallelism, selector, key_type)` | `Source → CepOperator → Sink` | `CepDistribution::Keyed` 保存 `CepKeySelector`。输入使用 `CepPartitioner::KeyBy` 和 `AllToAll`，相同键路由到同一子任务。 |
| `CepTranslationConfig::new(name)` | `Source → GlobalCepOperator → Sink` | `CepDistribution::NonKeyed` 使用 `Forward` 和 `Pointwise`。为保持全局顺序，并行度和最大并行度都固定为 1。 |

三个顶点使用相同的并行度和最大并行度。按键分区时，二者取值均为 1 到 32768，最大并行度不能小于并行度。两种模式从 CEP 到 Sink 都使用 `Forward` 和 `Pointwise`。

在按键模式下，先按约定提取键，再将键传给 `CepPartitioner::partition_for_key`。它与 [DataStream V2 的 KeyBy](../dev/datastream-v2/overview.md#并行分区与-keyby-shuffle) 使用相同的键组分配规则。每个子任务可以处理多个键，`KeyedCepOperator` 为各键分别维护活跃路径。账户 7 的 `open` 不能与账户 9 的 `close` 配对。

### 保存计划与绑定条件

`CepOperatorMetadata` 将顶点 ID 和算子 ID 与 `CepPatternSpec`、`nfa_states` 及状态名称关联。`to_json()` 和 `from_json()` 保存、读取完整计划，并调用 `validate()` 校验拓扑、分区和 NFA 元数据。`condition_stages` 只记录需要条件的节点名。`CepPatternSpec::bind_conditions` 要求按名称提供各节点组合后的完整谓词，缺少绑定会返回错误。

`TranslatedCepJobGraph::to_submission_json()` 可导出[版本 1 的 JobGraph](../deployment/cli.md#jobgraph-格式与执行限制)，其中包含调度拓扑、检查点间隔与超时、保存点恢复选项，源的 `values` 为 `null`。此格式不携带 NFA、谓词或键选择函数。仅用 `flink run` 提交该文件，通用数值执行器不会执行 CEP 匹配。

## 快照与恢复

调用 `snapshot()` 可以取得 `CepSnapshot`、`KeyedCepSnapshot` 或 `PatternStreamSnapshot`。快照保留状态图、时间窗口、水位线和各键的匹配进度。`PatternStreamSnapshot` 还保留等待水位线的事件。键和事件类型满足相应的 Serde 约束时，可以序列化和反序列化快照。

恢复时调用对应类型的 `restore(pattern, snapshot)`，并提供与创建快照时相同的模式。重新编译后的状态图或时间窗口不一致时，恢复会返回错误。**条件闭包不写入快照**，仅改变闭包逻辑无法通过状态图比较发现。调用方需要确保恢复前后的条件一致。

### NFA 状态与分布式检查点

`CepTranslationConfig::checkpoint` 默认为 `None`。`CepDistributedCheckpointConfig::new(interval_ms)` 默认使用 `CepCheckpointingMode::ExactlyOnce`，也可以声明 `AtLeastOnce`、存储位置和超时。检查点间隔和显式设置的超时都必须为正数。

- `nfaStateName` 标识 NFA 状态。`KeyedCepSnapshot` 包含各活跃键的最后时间戳和计算路径，路径中保留已匹配的事件与当前 NFA 位置。
- 默认的 `CepWatermarkConfig::EventTime` 还声明事件队列状态 `eventQueuesStateName`。对于乱序输入，恢复 `PatternStreamSnapshot` 时同时恢复队列和水位线。队列中若有时间戳小于或等于已保存水位线的事件，恢复会失败。`ProcessingTime` 模式不声明该队列，也不允许配置 `late_data_output_tag`。

[CEP 测试](../../crates/flink-libraries/src/cep/tests.rs)在单进程内模拟四路输入，为每个键维护一个 `PatternStream`。所有通道都报告水位线后，按最小值推进事件时间。`disk_checkpoint_restores_branches_buffers_and_watermarks_exactly_once` 将各通道的水位线、各键的快照、下一条输入的位置和已提交输出一起写入文件。恢复后从保存的位置重放，匹配和超时结果均与不中断运行一致。

[多进程测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) `datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery` 使用有序输入和 `KeyedCepOperator`。两个子进程分别处理一个键组。第 1 轮的 `open` 留下活跃路径，父进程将这些路径与 DataStream 累计值一起纳入 Checkpoint 1。第 2 轮完成匹配但尚未提交输出时，父进程用 `SIGKILL` 终止其中一个进程。替代进程重新绑定条件，按算子 ID 和子任务编号恢复快照，从第 2 轮继续匹配。

测试最终核对 1 到 16 号账户。每个账户 `k` 只产生 `(10k + 1, 10k + 2)` 和 `(10k + 3, 10k + 4)` 两组匹配。这里的检查点、重放和输出提交均由测试程序协调。该用例没有在多进程间传输乱序队列，也没有验证外部 Sink 的事务提交。

## 与 Apache Flink 2.0.0 CEP 的差异

- 当前提供库级算子和独立的 JobGraph 编译入口。将 CEP 接入数据流、绑定条件、传递水位线和协调检查点仍需调用方完成。计划可声明 `timeout_output_tag` 和 `late_data_output_tag`，本地算子的超时结果由调用方从返回值读取，迟到事件没有单独的侧输出。
- 暂不支持否定模式（`notNext`、`notFollowedBy`）、`until`、范围量词 `times(from, to)`、`greedy`、迭代条件或模式组。
- 完整计划可记录 `AfterMatchSkipStrategy`，包括 `NoSkip`、`SkipToNext`、`SkipPastLastEvent`、`SkipToFirst` 和 `SkipToLast`。本地算子仍按 `NoSkip` 保留重叠路径。当前没有 `PatternSelectFunction` 或 `PatternFlatSelectFunction`，可直接遍历匹配结果。

## 验证

在工作区根目录运行以下命令。[CEP 测试](../../crates/flink-libraries/src/cep/tests.rs)覆盖连续性、重复匹配、截止时刻、乱序输入、按键隔离和快照恢复。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-libraries
```
