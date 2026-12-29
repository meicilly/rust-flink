# PyFlink 开发指南

Rust-Flink 提供原生 Python 执行引擎与 API 绑定（简称 **PyFlink 支持**），允许开发者使用 Python 编写标量转换、表值展开、分组聚合、按键流处理以及基于 Arrow / Pandas 的向量化批处理函数，并由纯 Rust 主程序结合进程外 Python Worker 进程池高效调度执行。

> **Rust-Flink 说明 / 兼容边界**：Rust-Flink 的 Python 支持基于**“纯 Rust 宿主协调 + 进程外 `python3` Worker 管道通信”**构建，**全程不依赖 JVM 或 JDK**（区别于原版 Apache Flink 依赖 Java + Apache Beam + Python 三层运行时的重型架构）。当前采用由 Rust 侧构建类型安全的 **Python Table API** 或 **Python DataStream API** 绑定计划并交由本机 Python Worker 进程池执行的工作方式，具体支持范围详见文末[兼容边界说明](#五支持范围与兼容边界)。

---

## 一、功能定位与适用场景

在团队混合技术栈中，你可以将高性能 I/O、状态快照与并发连接管理交给 Rust，同时将快速迭代的业务规则、文本解析、数据科学与特征计算保留在 Python 中：

| 接口层级 | 核心入口类型 | 适用场景 |
| --- | --- | --- |
| **Python Table API** | `PythonTableEnvironment`、`TableBindingPlan` | 按列名做标量投影（UDF）、一行拆多行（UDTF）、分组回撤聚合（UDAF）以及 Arrow / Pandas 向量化列式计算 |
| **Python DataStream API** | `PythonStreamExecutionEnvironment`、`DataStreamBindingPlan` | 对流记录执行 `map`、`flat_map`、`filter`，或按 Flink MurmurHash 键组规则 `key_by` 后执行自定义 `process` 函数 |
| **底层执行器与进程池** | `PythonFunctionRunner`、`PythonWorkerPool` | 在自定义 Rust 服务中细粒度控制 Bundle 批次刷新、UDAF 按键状态快照/恢复、解释器常驻复用与 `SIGKILL` 崩溃自动重放 |

所有层级均共享与 [Table API & SQL](../table/overview.md) 完全一致的数据模型（`RowData`、`RowKind` 变更标记与 `FieldValue` / `LogicalType`），SQL `NULL` 与 Python `None` 自动双向映射。

---

## 二、快速上手：运行第一个 Python 函数

运行前请确认机器已安装 **Python 3**（默认查找可执行命令 `python3`）及 Rust `1.85.1+` 工具链。

### 1. 编写 Python 业务模块

在应用工作目录下新建 `udf_jobs.py`，包含一个标量函数、一个生成器表函数、一个支持撤回（Retract）的聚合类以及一个向量化函数：

```python
# udf_jobs.py

# 1. 标量函数（ScalarFunction / map）：空值安全翻倍
def double_val(n):
    return None if n is None else n * 2


# 2. 表值函数（TableFunction / flat_map）：拆词并返回 (单词, 字符长度)
def split_words(text):
    if text is None:
        return
    for word in text.split():
        yield word, len(word)


# 3. 聚合函数（AggregateFunction）：支持正向累加、撤回与分区合并
class TotalSum:
    def create_accumulator(self):
        return 0

    def accumulate(self, acc, val):
        return acc if val is None else acc + val

    def retract(self, acc, val):
        return acc if val is None else acc - val

    def merge(self, acc, others):
        return acc + sum(others)

    def get_value(self, acc):
        return acc


# 4. 向量化批处理函数（兼容原生 Python list 与 pandas.Series）
def normalize_scores(scores):
    return [None if x is None else round(float(x) / 100.0, 4) for x in scores]
```

> **安全提示**：Python Worker 直接在宿主机独立子进程中执行用户 Python 代码与反序列化描述符，不构成安全隔离沙箱。请仅加载和运行受信任的 `.py` 文件、依赖包与 JSON 绑定计划。

### 2. 支持的四类 Python 函数契约

通过 `PythonUdfDescriptor` 声明函数模块路径、限定名与输入/输出 `LogicalType` 时，Worker 按 `PythonFunctionKind` 调用对应的 Python 方法：

| 函数类别（`PythonFunctionKind`） | Python 代码写法 | 输入与输出行为 |
| --- | --- | --- |
| **`ScalarFunction`**（标量 UDF） | 普通函数或实现 `eval(...)` 方法的类 | 每行输入产生 1 行 1 列，保留原行的 `RowKind`（`+I`/`-U`/`+U`/`-D`） |
| **`TableFunction`**（表值 UDTF） | 返回 `list`、迭代器或使用 `yield` 的生成器（或类的 `eval` 方法） | 每行输入产生 `0..N` 行，保留原行 `RowKind`；调用 `.with_table_output(types, join_input)` 可声明多列输出并选择是否在结果前拼接原始输入列 |
| **`AggregateFunction`**（聚合 UDAF） | 实现 `create_accumulator()`、`accumulate(acc, ...)`、`get_value(acc)` 的类（需要处理撤回或合并时实现 `retract` 与 `merge`） | `+I`/`+U` 触发 `accumulate`，`-U`/`-D` 触发 `retract`；分组结束后输出聚合结果 |
| **`ProcessFunction`**（流处理函数） | 实现 `process_element(value, ctx)` 的函数或类 | 每条记录可返回或 `yield` 零到多条结果；按键分区后可通过 `ctx.get_current_key()` 读取当前业务键 |

此外，所有 Python 函数类均可选实现 `open(context)` 与 `close()` 生命周期钩子，在 `open` 中可通过 `context.get_job_parameter(key, default_value)` 读取传入的扩展作业参数。

---

## 三、开发方式详解

### 1. Python Table API

使用 `PythonTableEnvironment::create()` 注册 Python 函数并构建结构化数据管道。支持的操作包括：
- `select(fn_name, &[cols...])`：对指定列调用标量 UDF；
- `select_vectorized(vec_udf, &[cols...])`：通过 Arrow IPC 列式通道批量调用向量化标量 UDF；
- `flat_map(fn_name, &[cols...])`：展开表值 UDTF（多列结果自动按 `<注册名>_0`、`<注册名>_1` 命名）；
- `group_by(&[group_cols...]).aggregate(fn_name, &[agg_cols...])`：分组（传入空切片 `&[]` 表示全局聚合）并调用 UDAF。

下面的完整示例复用上节的 `udf_jobs.py`，先将文本拆词，再聚合统计总字符数，并演示如何将绑定计划导出为 JSON 后交由常驻 `PythonWorkerPool` 执行：

```rust
use flink_python::{
    PythonConfigOptions, PythonFunctionKind, PythonTableColumn, PythonTableEnvironment,
    PythonTableSchema, PythonUdfDescriptor, PythonWorkerPool, PythonWorkerPoolConfig,
    TableBindingPlan,
};
use flink_table_common::{FieldValue, LogicalType, RowData};

#[tokio::main(flavor = "current_thread")]
async fn main() -> rh_common_error::Result<()> {
    let mut env = PythonTableEnvironment::create();

    // 注册多列输出的表值函数与聚合函数
    let split_udf = PythonUdfDescriptor::new(
        "words",
        "udf_jobs",
        "split_words",
        PythonFunctionKind::TableFunction,
        vec![LogicalType::VarChar],
        LogicalType::VarChar,
    )
    .with_table_output(vec![LogicalType::VarChar, LogicalType::Int], false)?;

    let sum_udaf = PythonUdfDescriptor::new(
        "total_len",
        "udf_jobs",
        "TotalSum",
        PythonFunctionKind::AggregateFunction,
        vec![LogicalType::Int],
        LogicalType::BigInt,
    );

    env.register_function("words", split_udf)?;
    env.register_function("total_len", sum_udaf)?;

    let schema = PythonTableSchema::new(vec![PythonTableColumn::new(
        "sentence",
        LogicalType::VarChar,
    )]);

    let pipeline = env
        .from_elements(
            [
                RowData::insert(vec![FieldValue::VarChar("rust flink".into())]),
                RowData::insert(vec![FieldValue::VarChar("python".into())]),
            ],
            schema,
        )?
        .flat_map("words", &["sentence"])? // 产出列 words_0 (单词), words_1 (长度)
        .group_by(&[])
        .aggregate("total_len", &["words_1"])?;

    // 可选：序列化为可持久化的 JSON 计划并校验恢复
    let plan_json = pipeline.plan().to_json()?;
    let restored_plan = TableBindingPlan::from_json(&plan_json)?;

    // 启动 Python Worker 进程池执行并优雅关闭
    let py_opts = PythonConfigOptions {
        files: vec!["udf_jobs.py".into()],
        ..Default::default()
    };
    let pool = PythonWorkerPool::new(py_opts, PythonWorkerPoolConfig::default()).await?;
    let rows = restored_plan.execute(&pool).await?;
    pool.shutdown().await?;

    // "rust"(4) + "flink"(5) + "python"(6) = 15
    assert_eq!(rows, [RowData::insert(vec![FieldValue::BigInt(15)])]);
    Ok(())
}
```

### 2. Python DataStream API

使用 `PythonStreamExecutionEnvironment::new()` 构建面向记录流的 Python 转换链：
- 支持 `map`（`ScalarFunction`）、`flat_map`（`TableFunction`）、`filter`（返回 `Boolean` 的 `ScalarFunction`）；
- 支持 `key_by`（提取非空分区键，严格按照 Flink 键组 MurmurHash 规则路由到 `1..=32768` 的逻辑分区）后紧接 `process`（`ProcessFunction`）。

```rust
use flink_python::{
    DataStreamBindingPlan, PythonConfigOptions, PythonFunctionKind,
    PythonStreamExecutionEnvironment, PythonUdfDescriptor,
};
use flink_table_common::{FieldValue, LogicalType, RowData};

#[tokio::main(flavor = "current_thread")]
async fn main() -> rh_common_error::Result<()> {
    let options = PythonConfigOptions {
        files: vec!["udf_jobs.py".into()],
        ..Default::default()
    };
    let double = PythonUdfDescriptor::new(
        "double_val",
        "udf_jobs",
        "double_val",
        PythonFunctionKind::ScalarFunction,
        vec![LogicalType::Int],
        LogicalType::Int,
    );

    let mut env = PythonStreamExecutionEnvironment::new();
    env.set_parallelism(2)?;

    let stream = env
        .from_collection([
            RowData::insert(vec![FieldValue::Int(10)]),
            RowData::insert(vec![FieldValue::Null]),
            RowData::insert(vec![FieldValue::Int(25)]),
        ])
        .map(double)?;

    // 使用默认临时进程池一键本地执行
    let plan = DataStreamBindingPlan::from_json(&stream.plan().to_json()?)?;
    let out = plan.execute_local(options).await?;
    assert_eq!(
        out,
        [
            RowData::insert(vec![FieldValue::Int(20)]),
            RowData::insert(vec![FieldValue::Null]),
            RowData::insert(vec![FieldValue::Int(50)]),
        ]
    );
    Ok(())
}
```

### 3. Arrow IPC 向量化与 Pandas UDF

对于数值计算密集型标量函数，逐行序列化会产生较高调用开销。使用 `VectorizedPythonUdf::new(descriptor, max_arrow_batch_size)?`（或别名 `PandasScalarFunction`）可将多行记录按列打包为标准 **Arrow IPC Stream**（含有效性空值位图）一次性发送给 Python Worker：

- **支持的向量化列类型**：
  - `TinyInt`、`SmallInt`、`Int`、`BigInt` ↔ Arrow `Int64`（Pandas 可空 `Int64`）
  - `Float`、`Double` ↔ Arrow `Float64`（Pandas `Float64`）
  - `VarChar` ↔ Arrow `Utf8`（Pandas `string`）
  - `Boolean` ↔ Arrow `Boolean`（Pandas `boolean`）
- **零依赖回退与可选 Pandas 加速**：基础 Arrow IPC 编解码由内置纯 Python 与纯 Rust 实现，**无需强制安装 `pyarrow`**；当调用 `.with_pandas(true)` 且目标 Python 环境中已安装 `pandas` 时，每列自动传入 `pandas.Series`（返回的 `pandas.NA` 自动还原为空值），未安装 `pandas` 时平滑回退为原生 Python `list`。

---

## 四、Python 环境分发、离线依赖与进程池调优

### 1. Python 环境与依赖分发配置项（`PythonConfigOptions`）

可通过 `PythonConfigOptions::from_map(&map)` 或 `PythonConfigOptions::from_configuration(&config)` 解析以下标准配置键：

| 配置键 | 默认值 | 说明 |
| --- | --- | --- |
| `python.executable` | `python3` | Worker 子进程使用的 Python 解释器路径或命令名（配置了 `venv`/`conda` 时优先在目标虚拟环境中查找） |
| `python.client.executable` | `python3` | 客户端准备与安全解压环境归档时使用的解释器 |
| `python.execution-mode` | `process` | 执行模式（进程池固定使用独立子进程 `process` 模式） |
| `python.files` | 空 | 逗号分隔的 `.py` 模块、包目录、`.zip`、`.egg` 或 `.whl` 路径，按序加入 `PYTHONPATH` |
| `python.archives` | 空 | 逗号分隔的资源归档（支持 `archive.zip#target_dir` 指定解压到私有工作目录的子目录名） |
| `python.venv` / `python.conda` | 未设置 | **二选一**：指向现成的 `venv` / `conda` 目录，或打包好的环境归档（如 `venv.zip#runtime`、`conda.tar.gz#runtime`） |
| `python.pythonpath` | 未设置 | 附加的 `PYTHONPATH` 搜索路径 |
| `python.env` | 空 | 传给 Worker 子进程的环境变量（支持 JSON 对象或逗号分隔的 `KEY=VALUE`） |
| `python.requirements` | 未设置 | `requirements.txt` 路径；推荐写成 **`requirements.txt#wheels`** 附带本地 wheel 目录，自动开启无网络离线安装（`--no-index`） |
| `python.requirements.cache-dir` | `~/.cache/flink-python`（或 `$XDG_CACHE_HOME/flink-python`） | 离线依赖安装的持久化缓存目录，按解释器版本、平台与依赖内容校验哈希复用，检测到篡改自动拒绝 |
| `python.fn-execution.bundle.size` | `100000` | 单个通信 Bundle 的最大记录行数 |
| `python.fn-execution.bundle.time` | `1000`（毫秒） | 单个 Bundle 自动刷新的最大等待时长 |
| `python.fn-execution.arrow.batch.size` | `10000` | Arrow 向量化单批最大行数（实际取该值与函数批上限、Bundle 大小的最小值） |
| `python.fn-execution.max-frame-bytes` | `16777216`（16 MiB） | 单条 IPC 数据帧字节上限（含 10 字节帧头；超限时自动折半缩小批次重试编码） |
| `python.fn-execution.worker-timeout-ms` | `30000`（30 秒） | 单次请求及批次刷新的超时保护阈值 |

### 2. Worker 进程池复用与崩溃自愈（`PythonWorkerPool`）

频繁拉起 Python 解释器与导入科学计算库耗时较高。在常驻服务中创建 `PythonWorkerPool` 可跨任务复用预热的解释器进程：

- **容量与弹性伸缩（`PythonWorkerPoolConfig`）**：默认预启动并常驻保留 `min_workers = 1` 个解释器，最多并发扩展至 `max_workers = 4` 个进程；超出 `min_workers` 的空闲进程在空闲满 `idle_timeout_ms`（默认 `60_000` ms）后由后台健康检查线程（每 `10_000` ms 巡检一次）自动回收。
- **崩溃隔离与确定性自动重放**：若某个 Python Worker 在执行中途意外崩溃或被 `SIGKILL` 终止，进程池自动丢弃该次尝试的部分脏输出，在 `max_restarts_per_worker`（默认 `3` 次，指数退避 `50 ms..=30 s`）上限内拉起全新解释器。当函数描述符 `deterministic = true`（默认）时，自动从本次调用的首条输入完整重放，对上层调用方透明自愈；若函数包含不可重放的外部副作用，可将 `deterministic` 设为 `false`（仅补充新进程，不重放失败调用）。
- **实时观测指标**：调用 `pool.metrics()` 获取 `WorkerPoolMetrics`，实时查看 `active_workers`、`idle_workers`、`total_spawned`、`total_reused`、`total_crashes` 与 `total_restarts`。

![PyFlink 进程外 Worker 进程池复用、崩溃重放、Arrow IPC 与离线环境分发校验输出](../../assets/screenshots/dev_pyflink_worker_cli.png)

---

## 五、支持范围与兼容边界

将现有 PyFlink 脚本或混合管道接入 Rust-Flink 时，请注意以下与原版 Apache Flink 2.0.0 PyFlink 的架构差异：

> **Rust-Flink 说明 / 兼容边界**：
> 1. **作业入口与分布式调度边界**：当前 PyFlink 能力以 **Rust 宿主绑定库**形式提供，处理内存有界数据集并在本机 `PythonWorkerPool` 中多进程执行；**暂未提供直接使用 `flink run -py job.py` 提交纯 Python 脚本的命令行客户端**，也尚未将 `TableBindingPlan` / `DataStreamBindingPlan` 自动编译下发为跨多台 `flink-taskmanager` 节点的分布式 `JobGraph`。
> 2. **进程外执行模式与通信协议**：真实执行固定采用进程外独立解释器（`process` 模式），配置项中的 `thread` 模式无内嵌 CPython 后端；Rust 与 Python Worker 之间采用轻量化自研 10 字节大端长度前缀二进制帧 + 标准 Arrow IPC Stream 管道协议，**不兼容 Apache Beam Fn API 的 gRPC 端口协议**（因此也无需安装 `apache-beam` 庞大依赖树）。
> 3. **函数种类与状态管理范围**：完整支持 `ScalarFunction`（逐行与 Arrow/Pandas 向量化）、`TableFunction`、`AggregateFunction`（含回撤与合并）以及 DataStream `ProcessFunction`；表聚合函数（`TableAggregateFunction` / UDTAGG）暂未在 Worker 中支持执行，向量化模式仅适用于标量函数。跨多次调用持久化按键 UDAF 状态时，请使用独立 `PythonFunctionRunner` 的 `snapshot_state()` 与 `restore_state()` 显式管理快照。

---

## 下一步

- **[Table API & SQL 总览](../table/overview.md)**：了解动态表、`RowData` 变更流与原生连接器生态。
- **[DataStream API 开发指南](../datastream/overview.md)**：当追求极致吞吐与微秒级状态访问延迟时，使用纯 Rust 编写原生流批算子。
- **[监控指标指南](../../ops/monitoring/metrics.md)**：了解如何将运行期与应用层指标接入监控体系。
