# Rust-Flink 本地示例

## 本地流式 WordCount

[WordCount](src/bin/wordcount_local.rs) 在一个进程内逐词计数。运行示例需要 Rust 1.85 及以上版本和 Cargo，无需启动 JobManager 或 TaskManager。示例使用[独立工作区](Cargo.toml)，通过相对路径依赖仓库中的 crate。

### 运行示例

在 `/workspace/rust-flink` 中执行以下命令。构建产物写入 `/tmp/rh-docs-examples-target`。

```bash
cargo run --manifest-path /workspace/rust-flink/examples/Cargo.toml --target-dir /tmp/rh-docs-examples-target --bin wordcount_local
```

程序按词排序，每行输出一个词和它的最终计数，字段之间用制表符分隔。使用仓库中的[输入文本](../tools/wordcount_golden_input.txt)运行时，标准输出如下。

```text
0	2
2	1
42	2
batch	2
flink	5
hadoop	1
key_1	2
key_2	2
rust	3
state	2
stream	4
timer	2
```

共处理 28 个词，得到 12 个不同的词。程序将标准输出的内容与[期望词频](../tools/wordcount_golden_expected.tsv)逐字节比较。中间计数不连续或最终词频不一致时，程序以非零退出码结束。

### 作业如何执行

[`LocalExecutionScheduler`](../crates/flink-runtime-control/src/local.rs) 在调用线程上调度三个作业顶点。`key_by` 是数据源与计数算子之间的分区规则。

1. **数据源**（并行度 1）按[黄金测试的分词规则](../crates/flink-it/src/golden.rs)切分文本。除 ASCII 字母、数字和下划线以外的字符都是分隔符。跳过空词后，将单词转成小写。
2. **计数算子**（并行度 2）按单词接收记录。`add_operator` 将 `DefaultKeyedProcessOperator` 包装为 `OneInputStreamTask`。每读到一个词，`WordCount` 就通过 `ProcessContext` 更新该键的计数并发出结果。例如，`flink` 依次产生 1、2、3、4、5。
3. **输出端**（并行度 1）用 [`HashMapStateBackend`](../docs/ops/state/state_backends.md) 创建独立的键控 `ValueState`，检查每个词从 1 开始、每次增加 1。`BTreeMap` 只保留每个词的最后一次更新，作业结束后统一输出。

## keyed_state_savepoint

[`keyed_state_savepoint`](src/bin/keyed_state_savepoint.rs) 演示如何在普通检查点被淘汰后，从同一个[保存点](../docs/ops/state/savepoints.md)分别增加和减少算子的并行度。示例直接调用状态后端和文件系统存储接口，无需启动集群。

在 `/workspace/rust-flink` 中执行以下命令。

```bash
cargo run --manifest-path /workspace/rust-flink/examples/Cargo.toml --target-dir /tmp/rh-docs-examples-target --bin keyed_state_savepoint
```

程序的标准输出如下。

```text
并行度 2，已写入 24 个整数键的 ValueState
已完成检查点 1，最多保留 1 个普通检查点
已发布保存点 savepoint-1/_metadata，普通检查点索引未变
已完成检查点 2，检查点 1 已淘汰
已完成检查点 3，检查点 2 已淘汰
清理普通检查点后，已独立加载保存点 1
并行度 2 → 3，24 个键的值全部一致
并行度 2 → 1，24 个键的值全部一致
保存点 1 已删除
临时目录已清理
```

示例将最大并行度固定为 12。两个子任务分别为自己的键组创建 HashMap 快照。程序将快照写为检查点 1，再将同一份状态保存到独立目录。随后，程序更新所有键的值，依次写入检查点 2 和 3，并检查被淘汰的检查点目录是否已删除。

调用 `shutdown(false)` 清理普通检查点后，程序按保存点目录加载元数据，用 `rescale_operator_states` 重新分配键组。两次恢复都逐键检查初始值 `key * 10 + 1`。校验失败时，程序以非零退出码结束。示例在系统临时目录下创建独立的子目录，结束时清理该目录。

## 检查代码

```bash
cargo clippy --manifest-path /workspace/rust-flink/examples/Cargo.toml --target-dir /tmp/rh-docs-examples-target --all-targets -- -D warnings
cargo fmt --manifest-path /workspace/rust-flink/examples/Cargo.toml --all -- --check
```

以上运行命令、Clippy 和格式检查均已在 Rust 1.85.1 下通过。要用 Apache Flink 2.0.0 运行相同的输入，请参阅[本地环境与快速入门](../docs/try-flink/local_installation.md)。
