# Python API（PyFlink）概览

使用 Rust-Flink 的 [`flink-python`](../../../crates/flink-python/src/lib.rs)，可以在 Python 中编写用户自定义函数，在 Rust 程序中声明输入和输出类型，再将数据交给本机 Python 进程处理。输入和输出使用与 [Table API](../table/overview.md) 相同的 `RowData` 和 `FieldValue`。

- 要逐行转换、过滤记录或按键处理数据，使用 [Python DataStream API](#python-datastream-api)。
- 要按列投影、将一行展开为多行或按组聚合，使用 [Python Table API](#python-table-api)。
- 要直接管理函数生命周期、读取按键聚合状态，使用 [`PythonFunctionRunner`](#执行-python-用户自定义函数)。需要在多次调用间复用解释器时，使用 [Worker 进程池](#复用-python-worker-进程)。

> **M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。本次签收涵盖 Python 进程池、向量化执行和 API 绑定。

## 执行 Python 用户自定义函数

### 第一个标量函数

以下示例需要本机能启动 `python3`。将函数保存在应用程序启动目录下的 `job.py` 中。函数将整数乘以 2，空值保持不变。

```python
def double(n):
    return None if n is None else n * 2
```

在 Rust 程序中将文件加入 `files`，用模块名 `job` 和函数名 `double` 描述导入路径。下面的程序启动一个 Python 子进程，输入 21 和一个空值，得到 42 和一个空值。

```rust
use flink_python::{
    PythonConfigOptions, PythonFunctionKind, PythonFunctionRunner, PythonUdfDescriptor,
};
use flink_table_common::{FieldValue, LogicalType, RowData};

#[tokio::main(flavor = "current_thread")]
async fn main() -> rh_common_error::Result<()> {
    let options = PythonConfigOptions {
        files: vec!["job.py".into()],
        ..Default::default()
    };
    let udf = PythonUdfDescriptor::new(
        "double", "job", "double", PythonFunctionKind::ScalarFunction,
        vec![LogicalType::Int], LogicalType::Int,
    );
    let mut runner = PythonFunctionRunner::process(options, udf).await?;
    runner.open().await?;
    let row = |value| RowData::insert(vec![value]);
    runner.process_rows(&[row(FieldValue::Int(21)), row(FieldValue::Null)]).await?;
    let result = runner.finish_rows().await?;
    runner.close().await?;
    assert_eq!(result, [row(FieldValue::Int(42)), row(FieldValue::Null)]);
    Ok(())
}
```

[`PythonUdfDescriptor::new`](../../../crates/flink-python/src/udf.rs) 依次接收注册名 `name`、模块名 `module`、限定名 `qualname`、函数种类 `kind`、输入类型列表 `input_types` 和输出类型 `output_type`。`name` 是通信时使用的标识符，可以与 Python 函数名不同。`to_bytes()` 和 `from_bytes` 用于序列化和校验描述符的 JSON 字节。

如果设置了非空的 `serialized_fn`，Worker 优先使用 Python 的 `pickle.loads` 加载函数，此时模块名和限定名可以同时留空。按名称导入时，Worker 逐级查找限定名，遇到类则无参实例化。函数可以实现 `open(context)` 和 `close()`。在 `open` 中可用 `context.get_job_parameter(key, default_value)` 读取描述符的 `extra_args`。

> 只运行可信的 Python 文件、序列化函数和绑定计划。Worker 可以执行用户代码，独立进程和私有工作目录不提供安全沙箱。

### 选择函数类型

[`PythonFunctionKind`](../../../crates/flink-python/src/udf.rs) 决定了 [Python Worker](../../../crates/flink-python/src/fn_execution/worker.py) 如何调用函数。逐行调用时，默认把输入列依次作为位置参数传入。`takes_row_as_input = true` 时改为传入一个行元组。`FieldValue::Null` 对应 Python 的 `None`。

| 类型 | Python 接口与输出 |
| --- | --- |
| 标量函数 UDF（`ScalarFunction`） | 调用函数或对象的 `eval` 方法。每条输入产生一行一列，返回 `None` 时输出空值。 |
| 表函数 UDTF（`TableFunction`） | 可返回列表、迭代器或使用 `yield`。每条输入产生零到多行，保持发出顺序。返回 `None` 表示没有输出，返回 `[None]` 表示输出一行空值。 |
| 聚合函数 UDAF（`AggregateFunction`） | 实现 `create_accumulator()`、`accumulate(acc, ...)` 和 `get_value(acc)`。更新累加器时不发出记录，读取时返回一个聚合值。需要撤回或合并时，再实现 `retract` 或 `merge`。 |
| 处理函数（`ProcessFunction`） | DataStream 的 `process` 可调用 `process_element(value, ctx)`，按输入发出零到多行。通过 `ctx.get_current_key()` 取得当前键，未按键分区时返回 `None`。 |

标量函数和表函数的输出保留输入行的 `RowKind`。表函数默认只返回一列。使用 `with_table_output(output_types, join_input)` 可以声明多列输出，列表中只写函数产生的列。将 `join_input` 设为 `true` 时，每条结果的前面还会附上本次调用的输入列。

例如，可以把下面的表函数和聚合函数也放入 `job.py`。对于输入 `"水 rust"`，`split` 产生 `("水", 1)` 和 `("rust", 4)` 两行。将长度列交给 `Sum` 后，结果为 5。

```python
def split(text):
    for word in text.split():
        yield word, len(word)


class Sum:
    def create_accumulator(self):
        return 0

    def accumulate(self, acc, n):
        return acc + n

    def retract(self, acc, n):
        return acc - n

    def merge(self, acc, others):
        return acc + sum(others)

    def get_value(self, acc):
        return acc
```

### 控制批次和读取聚合状态

[`PythonFunctionRunner::process`](../../../crates/flink-python/src/runner.rs) 准备环境并启动解释器，`open().await` 向 Worker 注册函数。一个执行器最多有一个活动批次（Bundle）。调用 `start_bundle().await` 可以显式开始批次，也可以在第一次调用 `process_row` 或 `process_rows` 时自动开始。

批次达到行数上限或时间上限时自动结束。计时器在两次通信之间生效，调用方空闲时也会结束批次。`finish_rows().await` 按顺序取出尚未读取的所有行，包括已自动结束的批次。处理原始字节时，使用 `process_element` 和 `finish_bundle`。`close().await` 结束活动批次，返回剩余输出的字节帧并等待进程退出。

对于 [UDAF](../../../crates/flink-python/src/fn_execution/mod.rs)，同一执行器可以跨批次保留多个键的累加器。

1. 用 `process_keyed_row(key, &row)` 或 `process_keyed_rows(key, &rows)` 按字节键更新状态。普通的 `process_rows` 使用空键。缺失的累加器会自动创建。
2. `Insert` 和 `UpdateAfter` 调用 `accumulate`，`UpdateBefore` 和 `Delete` 调用 `retract`。这些方法可以原地修改累加器并返回 `None`，也可以返回新累加器。
3. 用 `get_value(key)` 读取 `FieldValue`，读取后累加器仍可继续更新。用 `snapshot_accumulator(key)` 保存单个键，用 `restore_accumulator(key, &snapshot)` 替换该键，或用 `merge(key, &snapshots)` 合并来自其他分区的累加器。
4. 用 `snapshot_state()` 保存所有键，用 `restore_state(&snapshot)` 整体替换。快照是带版本、函数签名和快照类型的 JSON 字节，可以跨帧传输。单键快照和全量快照不能混用。

上述执行器方法均为异步调用。快照的持久化和恢复时机由调用方管理。

## 管理 Python 环境和依赖

[`PythonConfigOptions`](../../../crates/flink-python/src/config.rs) 可通过 `from_map(&values)` 读取 `BTreeMap<String, String>`，也可通过 `from_configuration(&config)` 读取 `rh_common_config::Configuration`。文件、目录和归档都需要在启动 Worker 的主机上可读。

### 指定解释器和分发文件

| 配置项 | 默认值 | 用途 |
| --- | --- | --- |
| `python.executable` | `python3` | Worker 解释器。显式路径优先，相对路径以私有工作目录为基准。只给命令名时优先在指定环境中查找。 |
| `python.client.executable` | `python3` | 客户端解压归档使用的解释器。 |
| `python.execution-mode` | `process` | 配置解析器也接受 `thread`，进程池只接受 `process`。 |
| `python.files` | 空 | 以逗号分隔的本地文件或目录。按顺序准备 Python 导入路径，支持模块文件、包目录、ZIP、egg 和 wheel。 |
| `python.archives` | 空 | 以逗号分隔的归档或目录。例如 `resources.zip#data` 将资源放到工作目录的 `data` 下。别名必须是单个目录名。 |
| `python.venv`、`python.conda` | 未设置 | 二选一。可指定已有的环境目录，或指定打包环境，如 `venv.zip#runtime`、`conda.tar.gz#runtime`。 |
| `python.pythonpath` | 未设置 | 按操作系统的路径分隔符提供附加导入路径。它排在 `python.env` 中已有的 `PYTHONPATH` 之前。 |
| `python.env` | 空 | 传入字符串到字符串的 JSON 对象或以逗号分隔的 `NAME=value` 列表。 |
| `python.requirements` | 未设置 | 依赖清单，可附加本地 wheel 目录，例如 `requirements.txt#wheels`。 |
| `python.requirements.cache-dir` | 未设置 | 离线安装结果的持久缓存目录，与清单后指定的输入 wheel 目录分开。 |

[`PythonEnvManager::open`](../../../crates/flink-python/src/environment.rs) 创建私有工作目录并暂存依赖。它会复制清单和可选的 wheel 目录，此阶段不运行 pip。`prepare` 还会检查解释器是否可执行，并按清单安装依赖。真实的 [`PythonProcessTransport::spawn`](../../../crates/flink-python/src/worker.rs) 自动调用 `prepare`。通过 `spec()` 返回的 `PythonEnvironmentSpec` 可以查看 `executable`、`working_dir`、`env_vars` 和 `python_path`。关闭或释放管理器会清理它创建的工作目录，保留原始依赖。

已有的 venv 或 conda 目录可以直接使用。打包环境由[解压脚本](../../../crates/flink-python/src/unpack.py)展开到工作目录，归档中的路径和链接不得越出目标目录。管理器设置 `VIRTUAL_ENV` 或 `CONDA_PREFIX`，将环境的可执行目录放到 `PATH` 开头，并将找到的 `site-packages` 加入 `PYTHONPATH`。使用默认命令名时，若环境中没有 `python3`，在 Unix 上还会查找 `python`。

### 离线安装 requirements

例如，已有 `venv.zip`、`job.py`、`requirements.txt` 和包含依赖及其传递依赖的 `wheels` 目录时，可以通过以下配置创建选项。将返回的选项传给执行器或进程池。

```rust
use flink_python::PythonConfigOptions;
use std::collections::BTreeMap;

fn offline_options() -> rh_common_error::Result<PythonConfigOptions> {
    PythonConfigOptions::from_map(&BTreeMap::from([
        ("python.venv".into(), "venv.zip#runtime".into()),
        ("python.files".into(), "job.py".into()),
        ("python.requirements".into(), "requirements.txt#wheels".into()),
        ("python.requirements.cache-dir".into(), "content-cache".into()),
    ]))
}
```

[`requirements.py`](../../../crates/flink-python/src/requirements.py) 按原始清单所在目录解析清单内的相对路径。提供 wheel 目录、在清单中引用本地 wheel 或目录、在清单中单独写入 `--no-index`，或将 `PIP_NO_INDEX` 设为 `1`、`true` 或 `yes`，都会启用离线模式。此模式禁止 pip 访问包索引和网络，仅安装二进制包，并直接复制本地目录。仅提供远程包名且未启用离线模式时，pip 可能访问包索引。

离线缓存键包含解释器版本、平台、清单和本地依赖内容。默认缓存位于 `XDG_CACHE_HOME` 下的 `flink-python` 目录，未设置该环境变量时使用 `~/.cache/flink-python`。安装成功后才发布缓存。复用前校验内容，再复制到各 Worker 的私有安装目录。修改本地依赖会生成新的缓存项，已缓存的文件被篡改时准备环境会失败。

### 设置批次和通信上限

| 配置项 | 默认值 | 作用 |
| --- | --- | --- |
| `python.fn-execution.bundle.size` | 100,000 | 一个 Bundle 的最大记录数。 |
| `python.fn-execution.bundle.time` | 1,000 毫秒 | 一个 Bundle 从开始到自动结束的时间上限。 |
| `python.fn-execution.arrow.batch.size` | 10,000 | 行批次的大小上限。`effective_arrow_batch_size()` 取此值与 Bundle 大小中的较小值。 |
| `python.fn-execution.buffer.memory.size` | 64 KiB | 内存传输每个方向的缓冲区容量。 |
| `python.fn-execution.max-frame-bytes` | 16,777,216 字节 | 单帧上限，含 10 字节帧头。配置值必须大于 10，载荷长度须能用 `u32` 表示。 |
| `python.fn-execution.worker-timeout-ms` | 30,000 毫秒 | 一次请求及其所有响应的超时时间，包括注册和结束批次。 |

以上数值都必须为正。最后两项也接受字段名 `max_frame_bytes` 和 `worker_timeout_ms`，同时设置时优先读取表中的完整配置键。输入批次超过帧上限时，执行器会缩小批次重试编码。单行仍超限时返回错误。Worker 输出帧过大时返回错误码 `413`。请求超时或响应与指令不匹配时，执行器结束当前会话。

## 复用 Python Worker 进程

多次执行短任务时，可以使用 [`PythonWorkerPool`](../../../crates/flink-python/src/worker_pool.rs) 复用已启动的解释器。用 `PythonWorkerPool::new(options, config).await?` 创建进程池。克隆池句柄时，所有调用方共享进程上限和关闭状态。

一次调用独占一个 Worker，直至函数注册、所有批次的处理和最后一次刷新完成。不同调用可以并发使用不同的进程。应用程序可以直接使用以下 `PythonFunctionRunner` 方法，也可以通过 `pool.acquire().await?` 取得 `PooledWorkerGuard`，用 `pid()` 查看进程号。调用守卫的 `execute` 会消费守卫。未执行时丢弃守卫即可归还 Worker。

| 异步方法 | 返回结果 |
| --- | --- |
| `execute_udf_pooled(&pool, &udf, &rows)` | 每条输入对应一行标量结果。 |
| `execute_udtf_pooled(&pool, &udf, &rows)` | 按发出顺序收集表函数的所有结果行。 |
| `execute_udaf_pooled(&pool, &udf, &rows)` | 每次调用从新累加器开始，返回一个 `FieldValue`。跨调用保留按键状态时应使用独立执行器。 |
| `execute_vectorized_pooled(&pool, &udf, &rows)` | 在同一解释器上处理本次调用的全部 Arrow 批次，还原为结果行。 |

同一个 Worker 连续运行相同的标量或表函数描述符时可以沿用已有注册。切换描述符时，Worker 关闭旧函数再注册新函数。聚合函数和处理函数每次调用都重新注册。

### 配置进程池

以下是 `PythonWorkerPoolConfig` 的 Rust 字段，创建进程池时单独传入。时间字段以毫秒为单位。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `min_workers` | 1 | 预启动并在空闲时保留的进程数。设为 0 可按需启动，不能超过 `max_workers`。 |
| `max_workers` | 4 | 同时占用的进程槽位上限。须大于 0 且不超过 Tokio 信号量允许的最大许可数。 |
| `max_restarts_per_worker` | 3 | 一次成功调用前允许的连续重启尝试次数。成功后清零，设为 0 关闭自动恢复。 |
| `acquire_timeout_ms` | 30,000 | 等待空闲槽位的时限，必须为正，不含准备 Python 环境的时间。超时返回 `ErrorCode::Backpressure`。 |
| `health_check_interval_ms` | 10,000 | 后台检查空闲进程的间隔，必须为正。每次借出前还会检查进程是否已退出。 |
| `idle_timeout_ms` | 60,000 | 超过最低保留数的进程空闲满此时长后，由后台检查回收。设为 0 关闭空闲回收。 |
| `restart_backoff_ms` | 50 | 首次重启前的等待时间，范围为 `1..=30000`。连续失败时等待时间翻倍，最高 30 秒。 |

### 崩溃恢复与重放

如果空闲 Worker 被 `SIGKILL` 终止，后台检查或下一次借出时会发现进程已经退出，并在重启次数允许的范围内启动新进程。如果进程在处理数据时断连，进程池会丢弃本次尝试的所有部分输出，包括已结束批次的输出。

- 描述符的 `deterministic` 默认为 `true`。恢复成功后，从本次调用的第一条输入重新执行，只有完整成功的尝试才会返回结果。
- 对于不可重放的调用，将 `deterministic` 设为 `false`。进程池仍可补充进程，但不会再次执行失败的调用。Python 函数主动抛出的业务异常也不会触发重放。
- 重启次数耗尽时调用返回错误并释放槽位。后台检查不会绕过上限继续重启，后续新请求仍可按需启动进程。

重放不能撤销已经完成的外部写入。函数会写入外部系统时，须保证重复执行是幂等的，或关闭该调用的重放。

### 查看进程池指标

`pool.metrics()` 返回 `WorkerPoolMetrics` 快照，可用来查看进程占用、复用和崩溃恢复情况。

| 字段 | 含义 |
| --- | --- |
| `active_workers`、`idle_workers` | 已占用的槽位数（包括启动、恢复和回收中的槽位），以及未借出的现有进程数。空槽位不计入空闲进程。 |
| `total_spawned`、`total_reused` | 成功启动的进程总数（含预启动和替换进程），以及再次借出曾经使用过的进程的次数。 |
| `total_crashes`、`total_restarts` | 检测到的进程崩溃次数和成功启动替换进程的次数。 |
| `total_requests` | 成功借出的次数，包括显式调用 `acquire`。内部重放不重复计数。 |

调用 `pool.shutdown().await` 后，进程池拒绝新请求，唤醒等待者，等待正在执行的调用结束并回收子进程。即使某个函数的 `close` 失败，也会继续关闭其余进程。该方法可以重复调用。

## 使用 Arrow 执行向量化 UDF

如果函数适合按列处理一批值，可以将 `ScalarFunction` 描述符包装为 `VectorizedPythonUdf::new(descriptor, max_arrow_batch_size)?`，也可使用别名 `PandasScalarFunction`。输入至少有一列，批大小必须大于 0。用 `PythonFunctionRunner::process_vectorized(options, udf).await?` 创建执行器，后续的 `open`、`process_rows`、`finish_rows` 和 `close` 与逐行执行相同。

### Batch UDF 和 Pandas UDF

Worker 每个记录批次调用一次 Python 函数，默认每个参数是一个列表，空值用 `None` 表示。启用 `with_pandas(true)` 后，若环境中有 pandas，则每列传为可空的 `pandas.Series`，返回的 `pandas.NA` 转为空值。未安装 pandas 时回退到列表，基本的批处理通道无需安装 PyArrow。

例如，下面的函数可以同时接收列表和 Pandas Series。

```python
def double_batch(xs):
    return [None if x is None else x * 2 for x in xs]
```

当 `takes_row_as_input = true` 时，函数收到一个由列名映射到列的字典。默认列名为 `f0`、`f1` 等，可通过 `with_input_names` 指定不重复的非空列名。Table API 使用实际投影列名。函数必须返回一列可迭代的结果，长度与输入行数相同，元素符合声明的输出类型。

实际批大小受函数的 `max_arrow_batch_size`、`python.fn-execution.arrow.batch.size`、当前 Bundle 剩余容量和帧大小共同限制。通过 `process_rows` 传入时，执行器在 Arrow 列外按位置记录 `RowKind`，取回结果时逐行还原。

### Arrow IPC Stream 和空值

[`ArrowRecordBatch`](../../../crates/flink-python/src/arrow_ipc/mod.rs) 由 `ArrowSchema` 和等长的 `ArrowArray` 列组成。当前支持以下物理类型。

| Flink 逻辑类型 | Arrow 类型 | Pandas 可空类型 |
| --- | --- | --- |
| `TinyInt`、`SmallInt`、`Int`、`BigInt` | `Int64` | `Int64` |
| `Float`、`Double` | `Float64` | `Float64` |
| `VarChar` | `Utf8` | `string` |
| `Boolean` | `Boolean` | `boolean` |

每列用有效性位图（validity bitmap）区分空值和实际数据。最低位对应第 1 行，1 表示有效，0 表示空值。例如 `[1, null, -3]` 的位图为 `0b00000101`，空值数为 1。全列有效时位图可以为空。布尔值另用一张位图存放，因此 `false` 与空值可以区分。字符串使用 32 位偏移量和 UTF-8 数据缓冲区。

[Rust 编解码器](../../../crates/flink-python/src/arrow_ipc/stream.rs)和 [Python Worker](../../../crates/flink-python/src/fn_execution/arrow_ipc.py) 在数据帧内交换 Arrow IPC Stream。每条流由一条 Schema 消息、零条或多条 RecordBatch 消息和显式结束标记组成。消息使用 `0xffffffff` 续接标记、小端元数据长度、FlatBuffers 元数据和按 8 字节对齐的数据体。结束标记的元数据长度为零。当前仅支持未压缩的小端扁平列，不支持嵌套列或字典编码。

直接处理字节时，用 `encode_arrow_ipc_stream(&batch)` 编码单批数据，或用 `encode_arrow_ipc_batches(&batches)` 编码采用同一 Schema 的多个批次，再用 `decode_arrow_ipc_stream(&bytes)` 解码。原始 Arrow 流不携带变更类型，`ArrowRecordBatch::to_rows()` 生成插入行。

## 使用 Python API 绑定

两种[绑定](../../../crates/flink-python/src/api/mod.rs)都在 Rust 端构建有界集合的执行计划。`plan()` 返回计划引用，`to_json()` 校验后序列化，`from_json` 反序列化后再次校验。计划包含输入数据和所选函数的完整描述符。重新执行时仍需提供能导入对应模块的环境。

### Python DataStream API

通过 [`PythonStreamExecutionEnvironment`](../../../crates/flink-python/src/api/datastream.rs) 的 `get_execution_environment()` 或 `new()` 创建环境，再调用 `from_collection` 创建 `PythonDataStream`。默认并行度为 1。`set_parallelism` 设置本地逻辑分区数，允许范围为 1 至 32,768，与进程池的进程数分别配置。

`DataStreamBindingPlan` 包含 `parallelism`、`source` 和有序的 `operators`。每个 `DataStreamOperator` 在 JSON 中用 `op` 标识操作，用 `function` 保存描述符。

| `op` | 描述符类型与行为 |
| --- | --- |
| `map` | `ScalarFunction`，对每行应用映射函数。 |
| `flat_map` | `TableFunction`，把一行展开成零到多行。 |
| `filter` | 输出类型为 `Boolean` 的 `ScalarFunction`，只保留结果为真的原始行。 |
| `key_by` | `ScalarFunction` 选择非空键。按 [Flink 键组分配规则](../../../crates/flink-core/src/key_group.rs)重新分区，返回 `PythonKeyedStream`。如果还有后续操作，下一步必须是 `process`。 |
| `process` | `ProcessFunction`，可在普通流或按键分区的流上处理记录。 |

使用 Python 类时，`map`、`flat_map`、`filter` 和 `key_by` 分别查找 `map`、`flat_map`、`filter` 和 `get_key` 方法。也可以提供 `eval` 方法或直接传入可调用的函数。

集合源的记录最初都在分区 0。计划的 `execute_partitioned(&pool).await` 分别返回每个分区的行，`execute(&pool).await` 按分区编号依次合并，保留分区内顺序。流对象上的 `execute_and_collect(&pool).await` 返回合并后的结果。两类计划都支持 `execute_local(options).await`，它会创建默认进程池，执行完毕后关闭。

下例复用前面的 `job.py`，将映射计划转成 JSON，再从 JSON 恢复并执行。

```rust
use flink_python::{
    DataStreamBindingPlan, PythonConfigOptions, PythonFunctionKind,
    PythonStreamExecutionEnvironment, PythonUdfDescriptor,
};
use flink_table_common::{FieldValue, LogicalType, RowData};

#[tokio::main(flavor = "current_thread")]
async fn main() -> rh_common_error::Result<()> {
    let options = PythonConfigOptions {
        files: vec!["job.py".into()],
        ..Default::default()
    };
    let double = PythonUdfDescriptor::new(
        "double", "job", "double", PythonFunctionKind::ScalarFunction,
        vec![LogicalType::Int], LogicalType::Int,
    );
    let env = PythonStreamExecutionEnvironment::new();
    let row = |n| RowData::insert(vec![FieldValue::Int(n)]);
    let stream = env.from_collection([row(2), row(3)]).map(double)?;
    let json = stream.plan().to_json()?;
    let plan = DataStreamBindingPlan::from_json(&json)?;
    assert_eq!(plan.execute_local(options).await?, [row(4), row(6)]);
    Ok(())
}
```

### Python Table API

使用 [`PythonTableEnvironment::create()`](../../../crates/flink-python/src/api/table.rs) 创建环境，通过 `register_function` 或 `create_temporary_system_function` 登记函数。注册名必须唯一。调用 `from_elements(rows, schema)` 创建 `PythonTable`，使用 `PythonTableSchema` 和 `PythonTableColumn` 声明表结构。

`TableBindingPlan` 包含输入行 `source`、输入表结构 `schema` 和有序的 `operators`。每个 `TableOperation` 保存函数类别 `kind`、描述符 `function`、参数列 `columns` 和分组列 `group_by`。调用 `env.function_kind(name)` 可以查询已注册函数的类别。Table API 使用的枚举在 crate 根导出为 `PythonTableFunctionKind`，与 Worker 描述符中的 `PythonFunctionKind` 分开使用。

| 操作 | 计划中的 `kind` | 结果 |
| --- | --- | --- |
| `select` | `scalar` | 将所选列按给定顺序传给标量函数，结果列名为注册名。 |
| `flat_map` | `table` | 展开表函数的结果。多列以注册名加从 0 开始的序号命名，例如 `words_0`、`words_1`。 |
| `select_vectorized` | `vectorized_scalar` | 按投影列名构造 Arrow 批次，返回一列结果。 |
| `group_by` 后调用 `aggregate` | `aggregate` | 每组使用独立累加器，结果中分组列在前、聚合值在后。空分组列列表表示全局聚合。 |

例如，使用前面 `job.py` 中的 `split` 和 `Sum` 统计所有单词的总长度。表函数注册为 `words`，因此可以在聚合时按列名 `words_1` 引用单词长度。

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
    let split = PythonUdfDescriptor::new(
        "split", "job", "split", PythonFunctionKind::TableFunction,
        vec![LogicalType::VarChar], LogicalType::VarChar,
    ).with_table_output(vec![LogicalType::VarChar, LogicalType::Int], false)?;
    let sum = PythonUdfDescriptor::new(
        "sum", "job", "Sum", PythonFunctionKind::AggregateFunction,
        vec![LogicalType::Int], LogicalType::BigInt,
    );
    env.register_function("words", split)?;
    env.register_function("sum", sum)?;
    let schema = PythonTableSchema::new(vec![
        PythonTableColumn::new("text", LogicalType::VarChar),
    ]);
    let input = RowData::insert(vec![FieldValue::VarChar("水 rust".into())]);
    let table = env.from_elements([input], schema)?
        .flat_map("words", &["text"])?
        .group_by(&[])
        .aggregate("sum", &["words_1"])?;
    let plan = TableBindingPlan::from_json(&table.plan().to_json()?)?;
    let options = PythonConfigOptions {
        files: vec!["job.py".into()],
        ..Default::default()
    };
    let pool = PythonWorkerPool::new(options, PythonWorkerPoolConfig::default()).await?;
    let result = plan.execute(&pool).await;
    pool.shutdown().await?;
    assert_eq!(result?, [RowData::insert(vec![FieldValue::BigInt(5)])]);
    Ok(())
}
```

可以直接调用 `table.execute(&pool).await`，也可以如上例执行恢复后的计划。计划会检查列名、类型、输入行宽和可空性，执行时无需原来的函数注册表。分组聚合按键首次出现的顺序输出最终的插入行。撤回后净记录数不大于零的分组不输出。全局聚合即使输入为空也会读取一次累加器的值。

## 实现边界

与 Apache Flink 2.0.0 的 PyFlink 对照时，需要区分以下几项能力。

- **提交与执行**　当前提供 Rust 侧的 DataStream 和 Table 绑定，处理本地内存中的有界输入。尚未提供从 Python 侧直接提交作业的 PyFlink 客户端，也不会将绑定计划编译为分布式作业图。本地逻辑分区数不代表并行启动的 Python 进程数。
- **进程与线程**　`PythonFunctionRunner::process` 启动独立解释器，配置中的 `thread` 值没有对应的嵌入式 Python 执行后端。`PythonFunctionRunner::local` 使用 `LocalMockPythonWorker`，只调用通过 `register_handler` 注册的 Rust 函数。
- **通信协议**　[通信通道](../../../crates/flink-python/src/transport.rs)使用[自有长度前缀帧](../../../crates/flink-python/src/ipc/mod.rs)。真实进程通过管道交换指令和数据。外层帧头为 10 字节，依次包含大端载荷长度、版本标记 `0xf1`、帧类型和大端指令或批次 ID。虽然使用了类似 Beam 的 Bundle 生命周期，但不兼容 Beam Fn API 的端口协议。
- **函数与状态**　`TableAggregateFunction` 可以在描述符中序列化，当前 Worker 不执行该种类。向量化仅用于标量函数，DataStream 绑定拒绝向量化描述符。UDAF 快照由应用显式管理，进程池不会自动恢复跨调用的按键状态。

## 验证

以下用例会启动真实的 Python 解释器。默认命令为 `python3`。涉及 `SIGKILL` 的进程池测试使用 Unix 信号。

| 测试文件 | 测试函数与验证内容 |
| --- | --- |
| [进程执行](../../../crates/flink-python/src/tests/process.rs) | `scalar_batches_preserve_nulls_changelog_order_and_shutdown` 检查空值、变更类型和退出清理。`generator_emits_zero_one_or_many_joined_rows_with_original_kinds` 检查表函数输出。`aggregate_retract_merge_isolation_and_checkpoint_across_processes` 检查撤回、合并和跨进程恢复。 |
| [依赖分发](../../../crates/flink-python/src/tests/distribution.rs) | `existing_and_packed_venv_and_conda_import_staged_dependencies` 检查目录和归档环境。`offline_hashed_wheelhouse_and_local_directory_reuse_verified_cache` 检查离线安装、缓存复用和损坏检测。 |
| [进程池](../../../crates/flink-python/src/tests/worker_pool.rs) | `concurrent_bundles_use_two_distinct_processes_without_cross_talk` 检查并发隔离。`monitor_restarts_dead_idle_worker_and_evicts_only_above_minimum` 检查空闲回收与重启。`user_errors_and_non_deterministic_calls_are_not_replayed` 检查重放边界。 |
| [向量化执行](../../../crates/flink-python/src/tests/vectorized.rs) | `python_without_site_packages_receives_4097_rows_in_one_arrow_call` 检查单次处理 4,097 行。`optional_pandas_series_or_list_fallback_handles_nullable_integers` 检查可空整数。`vectorized_pool_reuses_interpreter_and_replays_after_mid_call_crash` 检查批处理中途崩溃后的重放。 |
| [API 绑定](../../../crates/flink-python/src/tests/bindings.rs) | `datastream_json_executes_map_flat_map_key_by_with_flink_routing` 检查计划恢复和分区。`table_group_by_retracts_updates_deletes_and_isolates_accumulators` 检查分组撤回。`table_select_vectorized_projects_named_columns_and_splits_real_batches` 检查命名列和分批。 |
| [M11 端到端测试](../../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs) | `python_worker_pool_reuse_and_sigkill_self_healing_e2e` 让 UDF、UDTF 和 UDAF 复用一个进程，发送 `SIGKILL` 后检查新进程号、计算结果 42 和重启次数，最后检查两个进程均已回收。 |

[Arrow 格式测试](../../../crates/flink-python/src/tests/arrow_ipc.rs)另用 `arrow_stream_has_one_schema_multiple_batches_and_eos` 和 `validity_boolean_and_utf8_offsets_cross_byte_boundaries` 检查多批次流、结束标记、有效性位图和字符串偏移量。

## 相关文档

- [DataStream API V2 概览](../datastream-v2/overview.md)
- [Table API 与 SQL 概览](../table/overview.md)
- [指标系统与 Reporter](../../ops/metrics.md)
- [工作区 crate 参考](../../internals/crates-reference.md)
- [Rust-Flink 文档首页](../../README.md)
