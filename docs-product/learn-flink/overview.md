# Flink 实战教程

假设你要在门店看板上显示每小时的商品销量。读完昨天的订单再汇总，答案很明确。换成今天不断到达的订单，就要先决定三个问题。每来一笔订单，需要记住什么？上一小时的订单迟到了，应该计入哪一栏？程序中断后，从哪里接着算？

本章用四个练习回答这些问题。先在本地观察一条条记录如何改变结果，再到独立集群上验证故障恢复。每次运行前，先根据给出的输入写下预期结果，运行后再核对。

## 先把数据看作一连串事件

一条销售事件至少包含商品、数量和下单时间。假设下面三条记录按表格中的顺序到达，时间均为同一天的本地时间。

| 到达顺序 | 商品 | 件数 | 下单时间 | 按商品累计的最新销量 |
| --- | --- | ---: | --- | --- |
| 1 | 苹果 | 2 | 09:58 | 苹果 2 件 |
| 2 | 梨 | 1 | 10:01 | 梨 1 件 |
| 3 | 苹果 | 3 | 09:59 | 苹果 5 件 |

**有界和无界。** 如果这是一份完整的历史文件，读到末尾就能给出总数。如果订单持续到达，程序需要在输入尚未结束时给出阶段性结果。按小时出报表，就是为持续输入规定一个个有限的统计范围。

**分区和状态。** 逐条检查件数是否大于零，只需查看当前记录。要把苹果销量从 2 更新到 5，就需要读出先前的累计值。把商品作为键，相同商品的事件会交给同一个下游并行子任务处理，每个键保留自己的累计值。处理不同商品时，无需等待全局排序。

**时间和乱序。** 最后一笔苹果订单比梨订单更早发生，却更晚到达。按下单时间统计，它属于 9 时至 10 时的窗口。程序通过水位线估计事件时间的进度，并根据迟到处理规则决定是否更新已经输出的结果。

**快照和重放。** 假设处理完第二条记录时完成了一次检查点。第三条处理后发生故障，恢复时先取回苹果 2 件、梨 1 件的状态，再从相应的输入位置重放第三条。苹果的总数应回到 5 件。若还要确保外部看板没有重复累计，就需要核对写入端如何处理重放。

## 教程路线图

| 顺序 | 练习 | 运行后试着回答 |
| --- | --- | --- |
| 1 | [DataStream API 动手实战](datastream_api.md) | 同一批文本作为流和批来处理，为什么最终词频相同？在哪里能看到中间更新？ |
| 2 | [无状态与有状态 ETL](etl.md) | 过滤和转换需要保存历史吗？同一订单有两条明细时，和一条发货记录能匹配出几行？ |
| 3 | [流式分析](streaming_analytics.md) | 整点发生的交易属于哪个窗口？一条较早发生的点击晚到后，还能改变统计值吗？ |
| 4 | [容错与状态恢复](fault_tolerance.md) | 工作节点退出后如何辨认任务已接管？计划停机时怎样保留进度并重新提交？ |

## 准备练习环境

前三课使用源码附带的 Rust 示例。在源码根目录打开 Bash，准备好 Rust 1.85.1 或更高版本和 Cargo，即可运行第一课的词频统计。

```bash
cargo run -p flink-examples --example word_count
```

先比较两种执行模式的摘要，再看每个单词的最终计数。后续练习将分别更换输入、分组条件和统计范围。前三课无需外部集群或 JDK，第四课需要按[快速入门与本地安装](../try-flink/local_installation.md)启动一个有四个任务槽的本地集群。

![本地直接运行内置 Rust DataStream 有状态流处理示例的终端输出](../assets/screenshots/dev_datastream_pipeline_cli.png)

### 可选，创建自己的练习工程

只运行内置示例时，可以直接进入第一课。如果想修改代码，下面的命令会在临时目录中创建一个独立的 DataStream API V2 工程。请从源码根目录运行，构建和生成工程时使用同一套 Rust 工具链。

> **Rust-Flink 说明 / 兼容边界**：`flink-quickstart` 提供生成工程的 Rust 接口，没有同名的独立命令。生成的示例在本地处理有界输入，无需连接 JobManager。

```bash
cargo build --locked --release -p flink-quickstart
LAB_DIR=$(mktemp -d /tmp/rust-flink-lab.XXXXXX)
rustc --edition=2021 -L dependency=target/release/deps \
  --extern flink_quickstart=target/release/libflink_quickstart.rlib \
  -o "$LAB_DIR/create-project" - <<'RS'
use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = QuickstartConfig::new("fruit-sales", QuickstartTemplate::DataStreamV2)
        .with_rust_flink_workspace(std::env::current_dir()?);
    let target = std::env::current_exe()?.with_file_name("fruit-sales");
    let project = QuickstartGenerator::generate(&config, target)?;
    println!("练习工程位于 {}", project.root_dir.display());
    Ok(())
}
RS
"$LAB_DIR/create-project"
cargo run --manifest-path "$LAB_DIR/fruit-sales/Cargo.toml"
```

程序按本页开头的顺序处理三笔销售，依次输出 `apple: 2`、`pear: 1`、`apple: 5`。记下打印的工程位置。后续可把教程里的完整 Rust 程序放入这个工程的 `src/main.rs`，再次运行最后一条命令。源码根目录中的内置示例仍可独立运行。

如果你已经写过流处理程序，可以直接查阅[有状态流处理](../concepts/stateful-stream-processing.md)、[时间与水位线](../concepts/time.md)或[系统架构](../concepts/flink-architecture.md)，再回到对应练习验证自己的理解。

**[开始第一课，运行一条数据流](datastream_api.md)**
