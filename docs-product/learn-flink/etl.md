# 无状态与有状态 ETL 实战

一张订单可以包含多件商品，发货记录又可能先于订单明细到达。要生成“哪件商品随哪个包裹发出”的明细表，需要先清洗每条记录，再按订单号把两路数据关联起来。前一步只看当前记录，后一步需要记住已经到达的记录。

本节使用 Rust DataStream API V2。在[本地开发环境](../try-flink/local_installation.md)中即可运行，无需外部数据库或集群。

## 先看目标结果

在 Rust-Flink 源码根目录运行内置的订单关联示例。

```bash
cargo run -p flink-examples --example join
```

示例使用两组已经清洗好的输入。括号内的第一个数字都是订单号。

| 数据源 | 字段 | 输入 |
| --- | --- | --- |
| 订单明细 | 订单号、商品号 | `(1,4)`、`(2,7)`、`(1,9)`、`(3,5)` |
| 发货记录 | 订单号、包裹号 | `(2,200)`、`(1,100)`、`(4,400)` |

终端应打印以下三条明细和一行表头。

```text
order_id,product_id,shipment_id
2,7,200
1,4,100
1,9,100
```

这是一次内连接。订单 1 有两件商品，包裹 100 与它们各匹配一次。订单 3 缺少发货记录，订单 4 缺少商品明细，双方都不产生结果。核对数据时，先看每个订单生成了哪些组合，避免依赖不同订单的输出先后顺序。

## 第一步，清洗输入

实际数据可能带有多余空格、空行、非法编号和重复明细。先按每条记录能否独立判断，把规则分开。

| 规则 | 转换 | 需要记住历史吗 |
| --- | --- | --- |
| 去掉行首和行尾的空白 | `map`，每条输入产生一条输出 | 无需历史 |
| 跳过空行及非正数编号 | `filter`，只保留符合条件的记录 | 无需历史 |
| 解析一行文本，格式错误时不输出 | `flat_map`，本例每行产生零条或一条记录 | 无需历史 |
| 同一订单中的同一商品只保留首次出现的明细 | 按订单号和商品号分区，再查重 | 需要记住已见过的组合 |

按[实战教程导览](overview.md)创建练习工程，将下面的清洗程序放入工程的 `src/main.rs`。本次练习约定订单号和商品号的组合唯一。如果允许同一商品分多行下单，应改用订单明细行的唯一标识去重。

```rust
use flink_datastream::{
    Collector, ExecutionEnvironment, OneInputStreamProcessFunction,
    PartitionedContext, Result, StateDeclaration, ValueStateDeclaration,
};

type Item = (i64, i64);

struct FirstItem {
    seen: ValueStateDeclaration<bool>,
}

impl OneInputStreamProcessFunction<Item, Item> for FirstItem {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.seen.declaration()]
    }

    fn process_record(
        &mut self,
        item: Item,
        out: &mut Collector<Item>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let mut seen = ctx.state_manager().value_state(&self.seen)?;
        if seen.value().is_none() {
            seen.update(true);
            out.collect(item);
        }
        Ok(())
    }
}

fn parse_item(line: &str) -> Option<Item> {
    let (order, product) = line.split_once(',')?;
    Some((order.trim().parse().ok()?, product.trim().parse().ok()?))
}

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let items = env
        .from_collection([" 1,4 ", "", "2,7", "1,4", "坏行", "1,9", "0,8", "3,5"])
        .map(|line| line.trim())
        .filter(|line| !line.is_empty())
        .flat_map(parse_item)
        .filter(|&(order, product)| order > 0 && product > 0)
        .key_by(|item| *item)
        .process(FirstItem { seen: ValueStateDeclaration::new("seen") })
        .collect()?;

    assert_eq!(items, [(1, 4), (2, 7), (1, 9), (3, 5)]);
    println!("{items:?}");
    Ok(())
}
```

在练习工程目录执行 `cargo run`，应得到与内置关联示例左侧完全相同的四条输入。要检查清洗效果，可以暂时移除 `key_by` 和 `process` 两行，并相应调整断言。此时会得到五条有效明细，其中 `(1, 4)` 出现两次。

## 第二步，给每个键保留一份状态

上例第一次遇到 `(1, 4)` 时，`seen.value()` 为空。程序将其更新为 `true` 并输出明细。第二次遇到它时，标记已经存在，程序跳过这条记录。处理 `(1, 9)` 时会看到一个新的空标记。如果只用订单号作键，就会误删订单 1 的第二件商品。

在[词频统计](datastream_api.md)中，`reduce` 隐式维护了每个单词的累计值。需要控制“什么时候输出、保存什么、什么时候清理”时，可以像上面这样使用处理函数显式管理状态。

### 从 RichFunction 理解处理函数

如果你熟悉 Apache Flink 的 `RichFunction`，可以从初始化、访问运行上下文和释放资源三个环节理解这段程序。

> **Rust-Flink 说明 / 兼容边界**：原生 DataStream API V2 使用处理函数的生命周期回调和状态声明。单输入场景实现 `OneInputStreamProcessFunction`，通过回调参数取得上下文，无需继承 Java 的 `RichFunction`。本地示例的状态只在本次运行期间保留，重新执行程序会从空状态开始。

| 时机 | 处理方式 |
| --- | --- |
| 声明状态 | `uses_states` 列出要使用的声明。标记用 `ValueStateDeclaration`，多条待匹配记录用 `ListStateDeclaration` |
| 初始化 | 在 `open` 中准备可复用的资源，例如静态字典。此时尚未进入某个键的处理上下文 |
| 处理记录 | 在 `process_record` 中通过 `ctx.state_manager()` 访问当前键的状态，用 `out.collect` 输出零条或多条记录 |
| 正常结束 | 在 `close` 中释放资源。长期作业应在业务数据过期时主动清理状态 |

![DataStream 键控 ValueState 有状态处理流水线实跑终端输出](../assets/screenshots/dev_datastream_pipeline_cli.png)

## 第三步，连接两路输入

去重键回答“这条明细见过吗”，关联键回答“这两条记录属于同一订单吗”。发货记录没有商品号，因此关联时要重新选择**订单号**作为键。

```text
订单明细 ─┐
          ├→ 标记来源 → 按订单号分区 → 维护商品列表和包裹列表 → 输出匹配组合
发货记录 ─┘
```

> **Rust-Flink 说明 / 兼容边界**：本节使用同一执行环境中的两条非广播流。`connect_and_process` 分别接收两路记录，连接本身不会按订单号匹配数据。内置示例先用双输入处理函数标记记录来源，再对合并后的记录调用 `key_by`，由下游的单输入处理函数访问键控状态。

双输入处理函数的两个回调分别把记录标记为订单或发货。下游按订单号维护两份列表。商品到达时，先把它加入商品列表，再与已经到达的每个包裹配对。包裹到达时执行对称操作。以订单 1 为例，可以逐步核对两种到达顺序。

| 到达顺序 | 商品列表 | 包裹列表 | 本次新输出 |
| --- | --- | --- | --- |
| 商品 4 到达 | `[4]` | `[]` | 暂无 |
| 包裹 100 到达 | `[4]` | `[100]` | `(1,4,100)` |
| 商品 9 到达 | `[4,9]` | `[100]` | `(1,9,100)` |

如果包裹 100 最先到达，先把它保存在包裹列表里。随后两件商品各到达一次，结果集合不变。

## 第四步，确定清理时机

内置示例的输入有界，两份列表可以一直保留到作业结束。持续接收订单时，先明确两个业务约束。

- **记录多久后失效？** 如果订单关闭后仍允许补发 24 小时，可以在关闭时间加 24 小时处注册事件时间定时器。到期时在对应键上调用两份列表的 `clear()`，并给超过期限的补发记录制定补偿规则。去重标记也需要独立的保留期限。
- **一对多还是多对多？** 对某个订单，有两件商品和两个包裹就会产生四个组合。如果每件商品实际只随一个包裹发出，输入还需要提供更细的关联字段，例如明细行号。

**练习。** 假设给订单 1 再加一个包裹 101。按本节规则，订单 1 将新增 `(1,4,101)` 和 `(1,9,101)` 两行，整张结果表会从三行变为五行。

下一节学习如何根据[事件时间、水位线和窗口](streaming_analytics.md)判断等待何时结束。需要了解快照如何保存状态时，请阅读[有状态流处理](../concepts/stateful-stream-processing.md)。
