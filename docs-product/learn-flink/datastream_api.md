# DataStream API 动手实战

一段文字里有多少个不同的词？如果每读到一个词就更新一次计数，输出又会有多少条？本节用同一份数据做流处理和批处理，观察每个词的累计值如何变化，再把结果写入输出端（Sink）。

## 运行词频统计

准备好[本地开发环境](../try-flink/local_installation.md)后，在 Rust-Flink 源码根目录执行下面的命令。示例自带输入文本，不需要启动集群或安装 JDK。

```bash
cargo run -p flink-examples --example word_count
```

程序先以批模式运行，再以流模式运行，核对两次的最终词频，最后打印一份按单词排序的结果。对照下面的表格，检查终端开头两行的统计。

| 执行模式 | 作业图中的数据交换方式 | 更新次数 | 不同单词数 |
| --- | --- | ---: | ---: |
| 批处理（`Batch`） | 阻塞式（`Blocking`） | 287 | 170 |
| 流处理（`Streaming`） | 流水线式（`PipelinedBounded`） | 287 | 170 |

在后面的词频表里找一找 `the,22` 和 `to,15`。每出现一个词，计数器就写出一次更新，所以两次运行各写出 287 条记录。示例的输出端按单词保留最新值，最后只剩 170 个不同的词。

## 区分输入的边界和执行模式

`DataStream<T>` 表示一条元素类型为 `T` 的数据流。判断一条流是否有界，关键在于数据源能否给出明确的结束信号。

| 输入 | 边界 | 何时能得到结果 |
| --- | --- | --- |
| 一份固定的文本、某天已经归档的订单文件 | 有界 | 可以逐条更新，也可以在读完后给出最终统计 |
| 持续写入的消息主题、不断上报的设备读数 | 无界 | 可以持续更新累计值，或用窗口定期给出阶段结果 |

词频示例的两次运行都读取同一份**有界**文本。批模式在作业图中用阻塞式的边连接上下游，流模式用流水线式的边，让下游可以在上游结束前消费数据。流模式也适合处理有界输入。

> **Rust-Flink 说明 / 兼容边界**：本节使用 Rust DataStream API V2 的本地执行环境。`from_collection` 和 `from_events` 会先把有限输入收集到内存，两种模式都在本地串行运行。请勿传入无限迭代器。设置并行度不会在本机拉起多个子任务，`env.execute()` 也不会自动向集群提交作业。

## 写一个能逐条核对的小程序

下面把输入缩成两行，按空白拆词并统一为小写。按[实战教程导览](overview.md)创建练习工程，把下面的程序放入工程的 `src/main.rs`，在工程目录执行 `cargo run`。它逐条打印更新，方便与前面按单词保留最终值的示例对照。

```rust
use flink_datastream::{ExecutionEnvironment, JobGraphTranslationConfig, Result};

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let words = env
        .from_collection(["Rust Flink", "rust"])
        .flat_map(|line| line.split_whitespace())
        .map(|word| (word.to_ascii_lowercase(), 1_u64));

    let by_word = words.key_by(|(word, _)| word.clone());
    by_word
        .reduce(|(word, total), (_, n)| (word, total + n))
        .to_sink(|(word, total)| println!("{word},{total}"));

    let mut config = JobGraphTranslationConfig::new("词频统计");
    config.operator_chaining = true;
    let plan = env.compile_to_job_graph(config)?;
    assert_eq!(plan.job_graph.vertices.len(), 4);

    let result = env.execute()?;
    assert_eq!(result.sinks_executed, 1);
    assert_eq!(result.records_written, 3);
    Ok(())
}
```

查看终端，核对三条更新的顺序。

```text
rust,1
flink,1
rust,2
```

### 跟踪一条记录

1. **读取。** `from_collection` 从两行文本创建数据源（Source）。第一行是一条记录。
2. **拆分和转换。** `flat_map` 把第一行拆成两个词。`map` 把每个词转成一对值，分别表示单词和本次增量。
3. **分区。** `key_by` 提取单词，得到 `KeyedStream<String, (String, u64)>`。两个 `rust` 使用同一份累计值，`flink` 使用另一份。
4. **归约。** `reduce` 直接输出每个键的第一条记录。相同键再次出现时，它把上次累计值和新记录交给归约函数，保存并输出新的累计值。
5. **写出。** `to_sink` 登记输出函数。`env.execute()` 启动处理，返回执行过的输出任务数和写出的记录数。

这里输出的 `rust,2` 已经包含第一条 `rust,1`。如果把两个数再相加，就会把第一个词算两次。要把累计值写进结果表，可以用单词作为主键，以最新值覆盖旧值。

![DataStream 按键分区有状态流水线本地实跑终端输出](../assets/screenshots/dev_datastream_pipeline_cli.png)

### 核对算子链

这段程序有数据源、拆词、转换、归约和输出五个处理步骤。为什么作业图只有四个顶点？

```text
数据源 → [拆词 → 转换] → 按单词重新分区 → 归约 → 输出
```

方括号内的两个算子组成一条算子链，共用一个顶点。按键重新分区发生在边上，决定归约算子接收哪些记录。把程序中的 `operator_chaining` 改为 `false`，并把顶点数断言改为 `5`，再运行一次。输出仍是相同的三行。

> **Rust-Flink 说明 / 兼容边界**：Rust DataStream API V2 编译作业图时默认关闭算子链。开启后，相邻的单输入转换还需满足上游只有一个消费者、无需按键重新分区、并行度与最大并行度相同、槽共享组一致等条件。数据源和输出端各自保留独立顶点。上例编译计划只用于检查拓扑，提交版本 1 的 JSON 作业图无法把任意 Rust 闭包一并发送给集群。

## 选择验证结果的方式

| 目的 | 用法 |
| --- | --- |
| 直接断言一小批结果 | 在转换后调用 `collect()?`，立即执行并返回记录集合 |
| 同时观察水位线 | 调用 `collect_events()?`，保留数据记录和控制事件 |
| 逐条写出，检查处理量 | 先用 `to_sink` 登记输出，再检查 `env.execute()?` 返回的 `records_written` |

**练习。** 把第二行改成 `"rust Flink"`，把写出条数断言改为 `4`。最后两次更新应该是 `rust,2`、`flink,2`。如果没有任何输出，先检查是否只登记了输出函数，遗漏了执行调用。

下一节用同样的分区方法，把两条来源不同的数据流[关联成已发货订单明细](etl.md)。
