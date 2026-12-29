# DataStream API 开发指南

DataStream API 是 Rust-Flink 用于编写流处理与批处理应用程序的核心编程接口。通过将持续到达的实时事件（如交易流水、设备遥测、点击日志）或有界的历史数据集（如归档文件、内存集合）统一抽象为类型安全的 `DataStream<T>`，你可以用同一套 Rust 代码完成过滤清洗、按键分区、时间窗口聚合、多流关联与容错状态管理。

如果你是第一次接触流处理，建议先跟随 [DataStream API 动手实战](../../learn-flink/datastream_api.md) 运行第一个词频统计程序；如果你希望深入了解对标 Apache Flink 2.0.0 的显式处理函数、通用水位线声明与异步状态访问机制，请进一步参阅 [DataStream API V2 开发指南](../datastream-v2/overview.md)。

> **Rust-Flink 说明 / 兼容边界**：开发、编译和运行原生 Rust DataStream 作业全程**无需安装 JDK**。如果你已有使用 Java 编写的存量 Apache Flink 2.0.0 DataStream `.jar` 作业，无需改写为 Rust，可直接参阅 [Java Flink 2.0.0 JAR 兼容与进程外 JVM Worker 指南](../java-jar/overview.md) 零侵入提交运行。

## DataStream 程序剖析

`DataStream<T>` 表示元素类型为 `T` 的不可变数据流，其中可以包含重复记录。无论输入是有界数据还是无界数据，每个 Rust-Flink DataStream 程序都由相同的五个基本步骤组成：

1. **获取执行环境（Execution Environment）**：创建 `ExecutionEnvironment`，按需设置流/批执行模式与并行度。
2. **接入数据源（Source）**：从内存集合、带时间戳/水位线的事件序列或外部连接器读取初始数据流。
3. **定义数据转换（Transformation）**：串联 `map`、`filter`、`flat_map`、`key_by`、窗口与有状态处理函数，派生新的数据流。
4. **指定数据汇（Sink）**：声明计算结果的输出去向，如控制台打印、内存收集或外部系统连接器。
5. **触发执行或导出作业图**：调用 `env.execute()` 在本地运行，或编译导出 `JobGraph` 提交至集群。

与常规集合操作不同，DataStream 的转换算子采用**惰性执行（Lazy Evaluation）**：调用 `map`、`filter` 或 `reduce` 时不会立即处理数据，而是将算子登记到有向无环数据流图（DAG）中；只有显式调用 `collect()`、`collect_events()` 或 `env.execute()` 时，引擎才会启动整体执行。

### 完整可运行示例：门店实时销售额汇总

下面的完整 Rust 程序过滤掉无效订单，按门店编号分区累加销售金额，并逐条打印最新累计值：

```rust
use flink_datastream::{
    ExecutionEnvironment, JobGraphTranslationConfig, Result, RuntimeExecutionMode,
};

#[derive(Clone, Debug)]
struct Order {
    shop_id: u32,
    amount: i64,
}

fn main() -> Result<()> {
    // 1. 创建执行环境（默认为 Streaming 模式，也可切换为 Batch 模式）
    let env = ExecutionEnvironment::new();
    env.set_execution_mode(RuntimeExecutionMode::Streaming);
    env.set_parallelism(2)?;

    // 2. 创建初始数据源
    let orders = env.from_collection([
        Order { shop_id: 101, amount: 50 },
        Order { shop_id: 102, amount: 80 },
        Order { shop_id: 101, amount: -5 }, // 异常负值记录，将被过滤
        Order { shop_id: 101, amount: 30 },
    ]);

    // 3. 定义转换、按键分区与归约累加
    let shop_totals = orders
        .filter(|order| order.amount > 0)
        .map(|order| (order.shop_id, order.amount))
        .key_by(|(shop_id, _)| *shop_id)
        .reduce(|(shop_id, total), (_, next)| (shop_id, total + next));

    // 4. 登记输出端（Sink）
    shop_totals.to_sink(|(shop_id, total)| {
        println!("shop_id={shop_id}, cumulative_amount={total}");
    });

    // 可选：在执行前编译并校验物理作业图
    let mut plan_cfg = JobGraphTranslationConfig::new("shop-sales-summary");
    plan_cfg.operator_chaining = true;
    let plan = env.compile_to_job_graph(plan_cfg)?;
    plan.validate()?;

    // 5. 触发执行并核对写出条数
    let exec_result = env.execute()?;
    assert_eq!(exec_result.sinks_executed, 1);
    assert_eq!(exec_result.records_written, 3);
    Ok(())
}
```

运行后终端依次输出三条更新记录：

```text
shop_id=101, cumulative_amount=50
shop_id=102, cumulative_amount=80
shop_id=101, cumulative_amount=80
```

### 快速创建独立工程或体验内置示例

在已完成[本地环境准备](../../try-flink/local_installation.md)的 Rust-Flink 源码根目录下，无需启动集群即可直接运行内置示例验证流批一体词频统计、流式关联、窗口分析与保存点状态恢复：

```bash
# 流批一体词频统计（先后以 Batch 与 Streaming 模式执行并比对最终结果）
cargo run -p flink-examples --example word_count

# 双流订单与发货关联、按小时事件时间窗口统计、乱序水位线点击统计
cargo run -p flink-examples --example join
cargo run -p flink-examples --example count_product_sales_windowing
cargo run -p flink-examples --example count_news_clicks

# 基于流运行时本地多线程分区调度器的键控状态与跨并行度保存点恢复演练
cargo run --manifest-path examples/Cargo.toml --bin keyed_state_savepoint
```

![运行内置 DataStream 键控状态与跨并行度保存点恢复示例的终端输出](../../assets/screenshots/dev_datastream_pipeline_cli.png)

若要新建独立的 Rust 作业工程，可使用内置的 `flink-quickstart` 脚手架库一键生成包含 `Cargo.toml`、`src/main.rs`、`conf/config.yaml` 和 `README.md` 的完整工程模板：

```bash
cargo build --locked --release -p flink-quickstart
APP_DIR=$(mktemp -d /tmp/rust-flink-app.XXXXXX)
rustc --edition=2021 -L dependency=target/release/deps \
  --extern flink_quickstart=target/release/libflink_quickstart.rlib \
  -o "$APP_DIR/gen" - <<'RS'
use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cfg = QuickstartConfig::new("my-datastream-job", QuickstartTemplate::DataStreamV2)
        .with_rust_flink_workspace(std::env::current_dir()?);
    let out = std::env::current_exe()?.with_file_name("my-datastream-job");
    let proj = QuickstartGenerator::generate(&cfg, out)?;
    println!("已生成工程: {}", proj.root_dir.display());
    Ok(())
}
RS
"$APP_DIR/gen"
cargo run --manifest-path "$APP_DIR/my-datastream-job/Cargo.toml"
```

---

## 流批一体执行模式

通过 `env.set_execution_mode(...)` 可以在流处理与批处理两种执行模式间切换，业务算子代码无需修改：

| 执行模式 | 枚举值 | 中间结果分区边类型 | 适用场景 |
| --- | --- | --- | --- |
| **流处理模式（默认）** | `RuntimeExecutionMode::Streaming` | `PipelinedBounded`（流水线式传输） | 无界实时数据流，或希望持续观察中间增量更新的有界输入 |
| **批处理模式** | `RuntimeExecutionMode::Batch` | `Blocking`（阻塞式分段交换） | 已知边界的历史归档数据回放与离线汇总报表 |

关于有界流、无界流与两种数据交换方式的差异，可结合 [DataStream API 动手实战](../../learn-flink/datastream_api.md) 对照实验。

---

## 数据源（Source）

数据源负责向作业注入原始数据记录与时间进度信号。

### 1. 集合与事件序列源（本地开发与单元测试）

- `env.from_collection(iter)`：从任意可迭代集合（如数组、`Vec`）创建有界 `DataStream<T>`，适合功能验证与回归测试。
- `env.from_events(events)`：接收 `StreamEvent<T>` 序列。除了业务记录 `StreamEvent::Record(value)` 外，还可以按精确顺序注入事件时间水位线 `StreamEvent::watermark(WatermarkEvent::event_time(ts))` 与处理时间推进信号 `StreamEvent::ProcessingTime(ts)`，无需依赖真实墙上时钟即可可重复地测试乱序数据与定时器触发逻辑。

> **Rust-Flink 说明 / 兼容边界**：`ExecutionEnvironment` 的 `from_collection` 与 `from_events` 在创建源时会将输入一次性收集到本机内存中，请勿向其传入无限迭代器。

### 2. 水位线策略（WatermarkStrategy）

在按事件时间处理的流上，可以在 Source 算子后附加 `.with_watermark_strategy(strategy)` 声明乱序容忍量与空闲分片超时：

```rust
use flink_datastream::{ExecutionEnvironment, Result, WatermarkStrategy};

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let strategy = WatermarkStrategy {
        out_of_orderness_ms: 5_000,    // 允许最多 5 秒乱序延迟
        idle_timeout_ms: Some(30_000), // 分片空闲 30 秒后暂不拖慢全局水位线
        ..WatermarkStrategy::default()
    };

    // 给定已观测最大时间戳 T=15_000ms，候选水位线按 T - out_of_orderness_ms - 1 计算为 9_999ms
    assert_eq!(strategy.watermark_for_max_timestamp(15_000), 9_999);

    let _stream = env
        .from_collection([(1_u32, 15_000_i64)])
        .with_watermark_strategy(strategy);
    Ok(())
}
```

### 3. 外部系统连接器

生产环境中读写外部存储与消息队列时，Rust-Flink 提供了丰富的原生连接器与多格式编解码支持（涵盖 Apache Kafka、文件系统与 MinIO/S3/WebHDFS、PostgreSQL/MariaDB JDBC 与 CDC、MongoDB、Elasticsearch、Apache Pulsar 以及 JSON/CSV/Avro/Parquet/ORC 格式）。各连接器的配置参数、容错投递等级与示例请参阅 [连接器与数据格式总览](../../connectors/overview.md)。

---

## 数据转换与按键分区（Transformation & KeyBy）

### 常用转换算子速查

| 转换操作 | 输入 → 输出 | 核心语义 |
| --- | --- | --- |
| `map(f)` | `DataStream<T>` → `DataStream<U>` | 一对一转换每条记录，保持原有水位线与处理时间事件顺序 |
| `filter(predicate)` | `DataStream<T>` → `DataStream<T>` | 对记录引用 `&T` 求值，仅保留返回 `true` 的记录 |
| `flat_map(f)` | `DataStream<T>` → `DataStream<U>` | 将一条输入展开为零条、一条或多条输出记录（可传入返回 `Option`、`Vec` 或任意 `IntoIterator` 的闭包） |
| `key_by(selector)` | `DataStream<T>` → `KeyedStream<K, T>` | 从 `&T` 提取逻辑键 `K`（需满足 `Eq + Hash + Clone + 'static`），将相同键的记录归入同一逻辑键分区 |
| `reduce(f)` | `KeyedStream<K, T>` → `DataStream<T>` | 按键增量归约（`T: Clone`）：每个键首条记录直接输出，后续记录与上次累计值合并后保存并输出最新值 |
| `process(fn)` | `DataStream<T>` / `KeyedStream<K, T>` → `DataStream<U>` | 调用自定义处理函数，可精细读写键控状态、注册定时器并拦截水位线 |
| `connect_and_process(other, fn)` | `DataStream<T1>` + `DataStream<T2>` → `DataStream<U>` | 连接同一执行环境下的两路异构数据流，交给双输入处理函数协同处理 |
| `fork()` | `&DataStream<T>` → `DataStream<T>` | 显式复用同一上游数据流构建多条下游分支（编译 `JobGraph` 时自动共享同一上游顶点） |

### KeyBy 与键组（KeyGroup）分区路由

调用 `key_by` 后，引擎在分布式作业图中生成 `KeyBy` 分区边。相同业务键通过确定性的 MurmurHash 映射到 `[0, max_parallelism)` 范围内的键组（KeyGroup，最大并行度取值 `1..=32768`），再按 `key_group * parallelism / max_parallelism` 分配给下游并行子任务。

这种两级映射机制带来两项核心收益：
1. **单键强局部性**：相同键的所有记录与定时器始终由同一个子任务串行处理，无需跨节点加锁即可安全读写键控状态。
2. **扩缩容状态重分配**：从保存点修改作业并行度恢复时，只需按键组区间将状态切片重新挂载到新子任务，无需逐键重哈希（原理详见 [有状态流处理](../../concepts/stateful-stream-processing.md)）。

---

## 时间窗口与迟到处理（Window）

对无界流做阶段性统计时，窗口（Window）将无限流切分为有限的时间桶 `[start, end)`（**左闭右开**，窗口包含最大时间戳为 `end - 1`）。关于事件时间与水位线的概念背景，请参阅 [及时流处理](../../concepts/time.md)。

### 1. 内置事件时间窗口分配器

流处理运行时（`flink_streaming_runtime`）内置了滚动与滑动两类事件时间窗口分配器，可通过 `.with_offset(offset_ms)?` 调整时区或对齐偏移（偏移绝对值须小于滑动步长）：

- **滚动事件时间窗口（Tumbling Window）**：`TumblingEventTimeWindows::of(size_ms)?`（或 `EventTimeWindows::tumbling(size_ms)?`），窗口固定长度、首尾紧邻且不重叠，每条记录恰好归属一个窗口。
- **滑动事件时间窗口（Sliding Window）**：`SlidingEventTimeWindows::of(size_ms, slide_ms)?`（或 `EventTimeWindows::sliding(size_ms, slide_ms)?`），窗口长度为 `size_ms`、每隔 `slide_ms` 滑动一次；当 `slide_ms < size_ms` 时一条记录会同时落入多个重叠窗口。

### 2. WindowOperator 与允许迟到时间（Allowed Lateness）

在流运行时算子层，`WindowOperator` 将窗口状态与事件时间定时器统一绑定在 `(Key, TimeWindow)` 命名空间上，支持三种计算方式：

| 构造方法 | 计算特征 | 适用场景 |
| --- | --- | --- |
| `WindowOperator::reduce(...)` | 来一条归约一条，窗口内仅保存单个同类型累加值 | 求和、最大/最小值等输入输出同类型的轻量归约 |
| `WindowOperator::aggregate(...)` | 通过 `AggregateFunction<I, A, O>` 增量维护中间累加器 `A`，触发时转为输出 `O` | 平均值、去重计数等中间状态与输出类型不同的聚合 |
| `WindowOperator::new(...)` | 缓存窗口内元素列表 `&[I]`，触发时交由 `WindowFunction` 一次性计算 | 百分位数、窗口内排序等需要遍历窗口全量明细的计算 |

当上游存在超出水位线容忍量的少量补报数据时，可在 `WindowOperator` 上链式调用 `.with_allowed_lateness(lateness_ms)?`（默认为 `0`）：
- 水位线首次达到 `window.end - 1` 时，窗口立即触发并输出首次计算结果；
- 在水位线达到 `window.end - 1 + lateness_ms` 之前到达的迟到记录，仍会合入原窗口状态并立即触发修正输出；
- 水位线越过清理时刻后，窗口状态被彻底移除，后续严重迟到记录计入 `num_late_records_dropped()` 指标并被丢弃。

### 3. 在 DataStream 处理函数中实现滚动窗口聚合

在 `flink_datastream` 应用中，你也可以结合 `TumblingEventTimeWindows`（或窗口起点整除公式）与 `MapState` + 事件时间定时器灵活编写按窗口聚合逻辑：

```rust
use flink_datastream::StreamEvent::Record;
use flink_datastream::*;

#[derive(Clone, Debug)]
struct Click {
    page: String,
    ts_ms: i64,
}

struct HourlyPageCount {
    window_counts: MapStateDeclaration<i64, u64>,
}

impl OneInputStreamProcessFunction<Click, (String, i64, u64)> for HourlyPageCount {
    fn uses_states(&self) -> Vec<StateDeclaration> {
        vec![self.window_counts.declaration()]
    }

    fn process_record(
        &mut self,
        click: Click,
        _out: &mut Collector<(String, i64, u64)>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let size_ms = 3_600_000_i64; // 1 小时滚动窗口
        let start = click.ts_ms.div_euclid(size_ms) * size_ms;
        let trigger_ts = start + size_ms - 1;

        // 跳过已触发结算并清理的历史窗口迟到记录
        if trigger_ts <= ctx.event_time_manager().current_time() {
            return Ok(());
        }

        let mut counts = ctx.state_manager().map_state(&self.window_counts)?;
        let next = counts.get(&start).copied().unwrap_or(0) + 1;
        counts.put(start, next);

        // 在窗口最后一毫秒注册事件时间定时器（重复注册自动去重）
        ctx.event_time_manager().register_timer(trigger_ts);
        Ok(())
    }

    fn on_event_timer(
        &mut self,
        timestamp: i64,
        out: &mut Collector<(String, i64, u64)>,
        ctx: &mut PartitionedContext,
    ) -> Result<()> {
        let start = timestamp + 1 - 3_600_000;
        let page = ctx.current_key::<String>()?.clone();
        let mut counts = ctx.state_manager().map_state(&self.window_counts)?;
        if let Some(total) = counts.remove(&start) {
            out.collect((page, start, total));
        }
        Ok(())
    }
}

fn main() -> Result<()> {
    let env = ExecutionEnvironment::new();
    let results = env
        .from_events([
            Record(Click { page: "/home".into(), ts_ms: 1_000 }),
            Record(Click { page: "/home".into(), ts_ms: 3_599_999 }),
            Record(Click { page: "/home".into(), ts_ms: 3_600_000 }),
            StreamEvent::watermark(WatermarkEvent::event_time(3_599_999)),
        ])
        .key_by(|c| c.page.clone())
        .process(HourlyPageCount {
            window_counts: MapStateDeclaration::new("window_counts"),
        })
        .collect()?;

    // 第一个小时窗口 [0, 3_600_000) 在水位线 3_599_999 时结算；第二个窗口在有界流结束时结算
    assert_eq!(
        results,
        [("/home".into(), 0, 2), ("/home".into(), 3_600_000, 1)]
    );
    Ok(())
}
```

> **Rust-Flink 说明 / 兼容边界**：当前原生事件时间窗口分配器内置提供滚动窗口与滑动窗口，暂未内置会话窗口（Session Window）分配器。如需按不活跃间隔切分用户会话，可在键控处理函数中维护活跃区间状态并结合事件时间定时器合并与结算，具体设计要点参见 [流式分析实战](../../learn-flink/streaming_analytics.md)。

---

## 状态与定时器（State & Timer）

需要跨多条记录记住历史上下文或按时间延迟触发计算时，在 `KeyedStream::process` 中实现 `OneInputStreamProcessFunction` 即可同时使用键控状态与定时器服务。

### 1. 三类状态原语选型

在 `uses_states(&self)` 中预先声明状态，并在 `process_record` 或定时器回调中通过 `ctx.state_manager()` 获取句柄：

| 状态类型 | 声明结构 | 常用读写方法 | 典型业务场景 |
| --- | --- | --- | --- |
| **单值状态** | `ValueStateDeclaration<V>` | `value() -> Option<&V>`、`update(v)`、`clear()` | 去重标记、账户最新余额、风控规则状态机 |
| **列表状态** | `ListStateDeclaration<V>` | `get() -> &[V]`、`add(v)`、`update(vec)`、`clear()` | 双流未匹配明细暂存、时间区间内事件列表 |
| **映射状态** | `MapStateDeclaration<K, V>`（`K: Ord`） | `get(&k)`、`put(k, v)`、`remove(&k)`、`entries()`、`clear()` | 单键下按子维度（如窗口起点、商品类目）分桶计数 |

长期运行的无界流作业必须在状态不再需要时主动调用 `clear()` 或 `remove()`，防止状态无限膨胀。

### 2. 事件时间与处理时间定时器

`PartitionedContext` 同时提供两套定时器管理器，均支持 `current_time() -> i64`、`register_timer(ts: i64) -> bool` 与 `delete_timer(ts: i64) -> bool`：

- **事件时间定时器（`ctx.event_time_manager()`）**：由数据流中的内置事件时间水位线推进，水位线达到或超过 `ts` 时触发 `on_event_timer(ts, out, ctx)`；单输入有界流结束时事件时间自动推进至 `i64::MAX`，结算所有未到期事件时间定时器。
- **处理时间定时器（`ctx.processing_time_manager()`）**：按处理时间推进，到期触发 `on_processing_timer(ts, out, ctx)`；适合超时告警或定期刷新缓存（有界输入结束不会自动提前触发尚未到期的处理时间定时器）。

同一分区键在同一时间戳上重复注册定时器会自动合并，仅触发一次回调。

### 3. 状态后端与容错检查点

在分布式运行时中，算子状态可由内存型 **HashMap** 状态后端、带 LRU 磁盘溢写的 **Spillable** 堆状态后端、或基于本地持久化存储的 **RocksDB** / **ForSt** 状态后端承载，并通过周期性检查点（Checkpoint）与手动保存点（Savepoint）保障故障恢复的一致性。状态后端参数详见 [配置参考](../../deployment/config.md)，快照运维详见 [检查点管理](../../ops/state/checkpoints.md)。

> **Rust-Flink 说明 / 兼容边界**：RocksDB 状态后端的 `state.backend.rocksdb.write.sync-wal` 默认为 `false`——写入先留在内存中的待刷批次，在 Checkpoint / Savepoint 时（或待刷批次达合并阈值且无在途检查点时）统一 flush 持久化，避免逐次写入同步刷盘的延迟开销；仅显式设为 `true` 时才在每次写入时同步落盘。规划多槽位有状态作业时，请将内存中待刷写缓冲纳入 TaskManager 进程预算（详见[状态后端选型与配置](../../ops/state/state_backends.md)与[内存调优指南](../../deployment/memory/mem_tuning.md)）。

---

## 数据汇（Sink）

计算结果准备就绪后，可根据运行阶段选择输出方式：

- **立即收集结果（测试与交互验证）**：
  - `stream.collect()?`：立即运行上游流水线，返回 `Result<Vec<T>>`（仅含业务数据记录）。
  - `stream.collect_events()?`：立即运行并返回 `Result<Vec<StreamEvent<T>>>`（同时保留水位线与处理时间事件，便于断言输出时机）。
- **登记本地输出函数**：
  - `stream.to_sink(|record| { ... })`：登记消费闭包，在 `env.execute()` 时按序调用。
  - `stream.try_to_sink(|record| -> Result<()> { ... })`：支持在输出失败时向上返回 `RhError` 中止本次执行。
- **对接外部连接器 Sink**：
  - `stream.to_connector(sink)`：接入实现了 `flink_connectors::Sink<T>` 的外部连接器写入器；输入结束时自动执行 `flush(true)` 与两阶段提交的 `prepare_commit()` 流程（例如 [Kafka 连接器](../../connectors/datastream/kafka.md) 与 [文件系统连接器](../../connectors/datastream/filesystem.md)）。

---

## 作业编译、提交与运行方式

### 方式一：本地进程直接执行与调试

原生 DataStream 程序是标准的 Rust 二进制工程，无需打包 JAR 或拉起守护进程即可直接运行：

```bash
# 开发调试（支持直接使用 rust-gdb / lldb 在处理函数中打断点）
cargo run

# 启用编译优化运行基准验证
cargo run --release
```

`env.execute()?` 执行已登记的全部 Sink 任务，并返回 `JobExecutionResult { sinks_executed, records_written }`。

### 方式二：导出分布式 `JobGraph` 并提交至集群

需要将作业拓扑提交到 Standalone、YARN 或 Native Kubernetes 集群调度监控时，可通过 `JobGraphTranslationConfig` 配置并行度、算子链与检查点间隔，导出版本 1 的 JSON 作业图文件，再通过 `flink run` 提交：

```rust
use flink_datastream::{
    CheckpointConfig, ExecutionEnvironment, JobGraphTranslationConfig, Result,
};

fn export_job_graph() -> Result<()> {
    let env = ExecutionEnvironment::new();
    env.set_parallelism(2)?;
    env.from_collection([10_u64, 20, 30, 40])
        .map(|v| v * 2)
        .to_sink(drop);

    let mut cfg = JobGraphTranslationConfig::new("native-numbers-job");
    cfg.operator_chaining = true;
    cfg.checkpoint = Some(CheckpointConfig::new(5_000)); // 每 5 秒触发一次 Checkpoint

    let translated = env.compile_to_job_graph(cfg)?;
    translated.validate()?;
    let json = translated.to_submission_json()?;
    std::fs::write("/tmp/native_job_graph.json", json)?;
    Ok(())
}
```

按 [快速入门与本地安装](../../try-flink/local_installation.md) 或 [独立集群部署](../../deployment/resource-providers/standalone.md) 启动 `flink-jobmanager` 与 `flink-taskmanager`（假设 REST 监听在默认的 `127.0.0.1:8081`）后，使用 `flink` CLI 提交与管理该作业：

```bash
# 1. Attached 模式提交并跟踪至作业完成（-p 可覆盖未显式指定并行度的顶点默认并行度）
./target/release/flink -m 127.0.0.1:8081 run -p 2 /tmp/native_job_graph.json

# 2. Detached 后台分离模式提交（提交成功后立即返回 Job ID）
./target/release/flink -m 127.0.0.1:8081 run -d /tmp/native_job_graph.json

# 3. 查看运行中与已结束作业（也可在浏览器打开 http://127.0.0.1:8081/ 查看官方 Web UI DAG 图）
./target/release/flink -m 127.0.0.1:8081 list

# 4. 在线触发保存点、带保存点优雅停机与断点恢复
./target/release/flink -m 127.0.0.1:8081 savepoint <job_id> /var/lib/rust-flink/savepoints
./target/release/flink -m 127.0.0.1:8081 savepoint <job_id> /var/lib/rust-flink/savepoints --cancel
./target/release/flink -m 127.0.0.1:8081 run -s /var/lib/rust-flink/savepoints/savepoint-1-xxxx /tmp/native_job_graph.json
```

> **Rust-Flink 说明 / 兼容边界**：
> 1. `ExecutionEnvironment::execute()` 在当前进程内串行执行有界输入，不会自动向远端集群发起网络连接。
> 2. `to_submission_json()` 导出的版本 1 JSON `JobGraph` 可完整表达 DAG 顶点与边拓扑、并行度、无符号/非负整数源（`u64`/`u32`/`i64`/`i32`）、检查点周期以及保存点恢复配置，但**不会跨进程序列化传输任意 Rust 闭包或原生机器码**。
> 3. 命令行客户端通过 `flink savepoint <job_id> <dir> --cancel [--drain]` 执行带保存点的优雅停机，没有独立的 `flink stop` 子命令；紧急终止且无需保存点时使用 `flink cancel <job_id>`。

---

## 下一步

- **[DataStream API V2 开发指南](../datastream-v2/overview.md)**：深入了解 V2 分区模型、双层上下文 `ProcessFunction`、自定义水位线声明与异步状态（Async State）执行控制器。
- **[Table API & SQL 总览](../table/overview.md)**：使用声明式关系代数或标准 SQL 处理动态表与变更流。
- **[连接器与数据格式总览](../../connectors/overview.md)**：查阅 Kafka、JDBC、CDC、MinIO/S3、MongoDB、Elasticsearch 与 Pulsar 接入参数。
- **[检查点与状态恢复](../../ops/state/checkpoints.md)**：配置生产级持久化状态快照与故障转移策略。
