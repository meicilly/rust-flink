# Socket 文本流连接器

在流处理应用原型验证、本地窗口与水位线调试以及轻量级实时交互演示场景中，直接从本地或远端 TCP 端口读取按行分隔的明文数据是最便捷的接入方式。Rust-Flink 内置了基于 Tokio 异步网络栈实现的 TCP 文本流连接器 `SocketTextSource`，能够直连任意 TCP 服务端（例如 `nc -lk`、测试脚本或轻量日志转发端口），将连续字节流实时切分并解码为 `String` 记录流。

## 核心特性概览

- **无界流式接入（Source V2）**：完整实现 `Source<String>` 接口，固定采用 `Boundedness::ContinuousUnbounded` 无界流语义，开箱融入 [DataStream API V2](../../dev/datastream-v2/overview.md) 算子管道。
- **单分片独占分配保障**：内置 `SocketSplit` 与 `SocketSplitEnumerator`，确保在多并行度拓扑下同一 TCP 地址仅分配给单个活跃读取子任务独占消费，其余子任务立即收到 `NoMoreSplits`，杜绝多实例重复建连争抢数据。
- **多字节 Unicode 分隔符与跨包 UTF-8 安全拼接**：除默认换行符 `'\n'`（自动兼容剥离 `\r\n` 中的 `'\r'`）外，支持任意单字节或多字节 Unicode `char` 作为记录分隔符；底层安全处理跨 TCP 报文段拆分的 UTF-8 多字节字符、超长文本行、连续分隔符空行以及 EOF 末尾未闭合半行。
- **网络故障自动重连与即时取消关闭**：支持通过 `with_max_retries(n)` 在发生网络异常时按 `100ms` 间隔自动重连；调用 `close()` 或销毁读取器时立即中止后台挂起的空闲阻塞读或重连协程，绝不拖慢算子退出。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **纯 DataStream Source V2 连接器（无 SQL 表工厂）**：`SocketTextSource` 仅提供 Rust 原生编程接口，**未注册 SQL `DynamicTableSourceFactory`**，不能在 `flink-sql-client` 或 SQL Gateway 中通过 `CREATE TABLE ... WITH ('connector' = 'socket')` 建表。如需在 SQL 中快速构造无需外部依赖的测试流，请使用 [DataGen 数据生成连接器](datagen.md)。
> 2. **单端点非并行消费与容错边界**：单个 TCP Socket 字节流不支持多并发分片读取，且 TCP 协议本身不具备类似消息队列的持久化偏移量（Offset）。检查点快照仅记录分片分配归属（`Option<u32>` 与 `Vec<SocketSplit>`）以便故障恢复后重新建立连接，**无法重放断线或故障期间错过的字节，也不提供精确一次（Exactly-Once）投递语义**。面向生产环境的持久化高可靠流接入请选用 [Apache Kafka 连接器](kafka.md) 或 [Apache Pulsar 连接器](pulsar.md)；Socket 连接器推荐用于本地开发调试、教学演练与轻量级演示。
> 3. **Tokio 运行时要求**：`SocketTextReader::start()` 会通过 `tokio::runtime::Handle::try_current()` 获取当前线程绑定的 Tokio 运行时句柄；请确保在活跃的 Tokio 运行时上下文中启动读取器，否则会返回 `ErrorCode::Config` 错误。

## TCP 实时文本流接入原理

`SocketTextSource` 由四个紧密协作的 Source V2 组件构成：

1. **`SocketSplit`（单端点分片）**：内部持有目标 `pub address: String`（支持 `"127.0.0.1:9999"` 等 `host:port` 字符串或 `SocketAddr`），`split_id()` 直接返回该地址字符串。
2. **`SocketSplitEnumerator`（独占分片枚举器）**：内部维护 `owner: Option<u32>`（即枚举器检查点状态 `EnumCheckpoint`）：
   - 当首个子任务调用 `handle_split_request(subtask_id)` 时，枚举器将 `owner` 记为 `Some(subtask_id)` 并返回 `SplitAssignment::Split(split)`。
   - 当后续其他子任务请求分片时，因 `owner.is_some()`，枚举器直接返回 `SplitAssignment::NoMoreSplits`。
   - 若持有分片的子任务发生故障触发 `add_splits_back(splits, subtask_id)`，枚举器会严格校验归还子任务 ID 与分片地址是否匹配当前 `owner`（不匹配则返回 `ErrorCode::State`），校验通过后将 `owner` 重置为 `None`，使恢复后的子任务可重新获配该分片。
3. **`SocketTextReader`（异步缓冲读取器）**：在同时满足 `start()`（获取 Tokio `Handle`）和 `add_splits`（获配唯一 `SocketSplit`）后，自动在后台启动异步 TCP 读取任务，并通过容量为 `32` 的有界通道 `tokio::sync::mpsc::channel(32)` 缓冲已解码的 `Result<String>` 记录，兼具异步非阻塞网络 I/O 与下游消费反压控制。

## 配置方法与行为详解

### `SocketTextSource` 构造与配置方法

| 方法签名 | 默认值 | 参数类型 | 行为说明 |
| :--- | :--- | :--- | :--- |
| `SocketTextSource::new(address)` | 必填（无默认值） | `impl ToString` | 创建指向目标 TCP 监听地址的文本流源，支持 `"127.0.0.1:9999"`、`"localhost:9000"` 或 `std::net::SocketAddr`。 |
| `.with_delimiter(delimiter)` | `'\n'` | `char` | 指定记录切分字符，支持单字节 ASCII 字符（如 `'\n'`、`'|'`）或多字节 Unicode 字符（如 `'©'`）。 |
| `.with_max_retries(max_retries)` | `0`（不重试） | `u32` | 当建连或读取遇到网络错误（`ErrorCode::Network`）时的**额外重连尝试次数**；每次重试前等待 `100ms`。 |

### `SocketTextReader` 读取与生命周期方法

| 方法签名 | 适用模式 | 行为说明 |
| :--- | :--- | :--- |
| `reader.poll_next(&mut output)` | 同步非阻塞轮询（`SourceReader` 标准接口） | 通过 `try_recv()` 非阻塞检查内部通道：有记录时写入 `output` 并返回 `InputStatus::MoreAvailable`；通道暂空时立即返回 `InputStatus::NothingAvailable`；连接到达 EOF（或未获配分片且收到 `notify_no_more_splits`）时返回 `InputStatus::EndOfInput`。 |
| `reader.poll_next_async(&mut output).await` | 异步事件等待 | 在已建立后台连接通道时挂起等待下一条记录或 EOF 到达，避免无数据时空转轮询（Busy Polling）。 |
| `reader.close()` | 资源释放与即时取消 | 清空分片状态并丢弃内部 `Connection`；`Connection::drop` 立即执行 `task.abort()` 强制取消正在挂起的阻塞读取、建连或重试等待，随后 `poll_next` 返回 `InputStatus::EndOfInput`。 |

### 文本分帧、编码校验与异常边界规则

在复杂的真实 TCP 分包与流式传输场景下，`SocketTextSource` 严格保证以下解码语义：

- **跨包 UTF-8 与同尾字节多字节分隔符**：底层按分隔符 UTF-8 字节序列的最后一个字节执行 `BufReader::read_until`，随后核验已累积缓冲区尾部是否完整等于整个分隔符的 UTF-8 字节切片。因此，既能正确拼接被拆散在多个 TCP 报文段中的 4 字节 UTF-8 字符（如 Emoji `'🌱'`）或超过内核读缓冲区的长文本行（如 32 KiB+ 单行），也不会被与多字节分隔符共享末尾字节的其他字符（例如 `'é'` 与 `'©'` 末尾字节均为 `0xA9`）误截断。
- **CRLF 换行兼容与空行保留**：当分隔符为默认的 `'\n'` 时，若行尾为 `\r\n` 会自动剔除末尾的 `'\r'`（使用非 `'\n'` 自定义分隔符时则原样保留 `'\r'`）。连续出现的两个分隔符（如 `\n\n`）会正常产出一条空字符串 `""` 记录。
- **干净 EOF 与末尾未闭合半行**：
  - 若输入流最后一个字节恰好是分隔符且对端正常关闭连接（干净 EOF），不会在末尾多产生一条幽灵空记录。
  - 若对端正常关闭连接前发送了未带结尾分隔符的最后半行数据（如 `"first\nlast"` 无末尾 `\n`），连接器会将 `"last"` 作为最后一条记录完整输出，随后正常结束流（`InputStatus::EndOfInput`），**干净 EOF 不会触发重连**。
- **非法 UTF-8 与重连耗尽报错**：
  - 遇到非法 UTF-8 字节序列时，立即终止读取并向调用方返回 `ErrorCode::Serialization` 错误（不会触发网络重连）。
  - 遇到连接拒绝、地址不可达或连接中途异常重置（`ErrorCode::Network`）时，最多按 `100ms` 间隔重试 `max_retries` 次；重试耗尽后返回 `ErrorCode::Network` 错误。

## Rust API 完整接入示例

### 1. 本机快速启动 TCP 测试源

在本地终端可使用 `nc`（netcat）监听 `9999` 端口并交互式输入文本行：

```bash
nc -lk 127.0.0.1 9999
```

### 2. 使用 `SocketTextSource` 异步流式消费

以下 Rust 代码演示了如何配置自定义分隔符与断线重试次数、完成单分片分配，并通过 `poll_next_async` 零空转地持续接收实时文本记录：

```rust
use flink_connectors::{
    CollectingReaderOutput, InputStatus, SocketTextSource, Source, SourceReader, SplitEnumerator,
};

#[tokio::main]
async fn main() -> rh_common_error::Result<()> {
    // 1. 构建指向 127.0.0.1:9999 的 SocketTextSource，配置 '\n' 分帧与最多 3 次断线重连
    let source = SocketTextSource::new("127.0.0.1:9999")
        .with_delimiter('\n')
        .with_max_retries(3);

    // 2. 创建分片枚举器与读取器（需在 Tokio 运行时内调用 reader.start()）
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;

    // 3. 为子任务 0 请求唯一 SocketSplit 并通知无后续新增分片
    enumerator.handle_split_request(0)?.assign_to(&mut reader)?;
    reader.notify_no_more_splits()?;

    // 4. 使用 poll_next_async 异步等待记录到达（也可在同步轮询循环中调用 reader.poll_next）
    let mut output = CollectingReaderOutput::new();
    while reader.poll_next_async(&mut output).await? == InputStatus::MoreAvailable {
        if let Some(record) = output.records.last() {
            println!("收到文本行: {}", record.value);
        }
    }

    // 5. 到达 EOF 或主动结束时关闭资源
    reader.close()?;
    enumerator.close()?;
    Ok(())
}
```

## 实跑验证

Socket 文本流连接器已通过 `flink-connectors` 专项异步网络与协议边界测试集验证，完整覆盖单分片独占与恢复退回（`socket_split_is_exclusive_and_can_be_returned_after_restore`）、跨包 4 字节 UTF-8 / CRLF / 空行 / 32 KiB 长行与末尾半行解析（`handles_chunked_utf8_crlf_empty_lines_and_a_final_partial_line`）、多字节 Unicode 分隔符防误切与尾部分隔符防幽灵行（`multibyte_delimiter_and_no_phantom_record_after_trailing_delimiter`）、非法 UTF-8 报错与 `close()` 即时取消等待连接（`invalid_utf8_is_reported_and_close_cancels_a_waiting_socket`）以及重连次数与退避耗时上限校验（`connection_errors_stop_after_the_configured_retries`）：

![Socket 连接器实测：TCP 实时文本流分帧、UTF-8 校验与断线重连](../../assets/screenshots/conn_socket_real.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [DataGen 数据生成连接器](datagen.md)
- [Apache Kafka 连接器](kafka.md)
- [DataStream API V2 开发指南](../../dev/datastream-v2/overview.md)
