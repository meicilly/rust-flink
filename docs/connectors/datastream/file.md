# DataStream 文件连接器（FileSource / FileSink）

使用 `FileSource` 可以从单个文件或目录中读取记录，使用 `FileSink` 可以将记录分批写入目录。两者共用文件系统和数据格式接口。例如，可以先将一批 JSON 记录写入内存文件系统，提交后再从同一目录读取。

> **适用范围**　[`flink-connectors`](../../internals/crates-reference.md#flink-connectors) 的 Source V2 和 Sink V2 接口已随二期 M4-Step2 签收。当前由 Rust 程序驱动分片分配、读取和提交，尚未接入流执行运行时和检查点协调器。

## 读写 JSON 文件

下面的示例改编自 [crate 文档测试](../../../crates/flink-connectors/src/lib.rs)。写入器准备好文件后，示例直接提交这一批数据。读取器每次没有可读分片时，向枚举器请求一个分片，直到输入结束。

```rust
use flink_connectors::*;
use flink_filesystems::FileSystemRegistry;
use flink_formats::JsonFormat;

fn main() -> rh_common_error::Result<()> {
    let registry = FileSystemRegistry::new();
    let dir = "mem://job/output";
    let sink = FileSink::new(&registry, dir, JsonFormat::<u64>::new())?;
    let mut writer = sink.create_writer()?;
    writer.write(&42, None)?;
    writer.flush(true)?;
    let mut batch: Vec<_> = writer
        .prepare_commit()?
        .into_iter()
        .map(CommitRequest::new)
        .collect();
    sink.create_committer()?.unwrap().commit(&mut batch)?;

    let source = FileSource::new(&registry, dir, JsonFormat::<u64>::new())?;
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;
    let mut output = CollectingReaderOutput::new();
    loop {
        match reader.poll_next(&mut output)? {
            InputStatus::NothingAvailable => {
                enumerator.handle_split_request(0)?.assign_to(&mut reader)?
            }
            InputStatus::MoreAvailable => continue,
            InputStatus::EndOfInput => break,
        }
    }
    assert_eq!(output.records[0].value, 42);
    Ok(())
}
```

示例中两端使用同一个 `FileSystemRegistry`。每个注册表都有独立的内存文件系统。如果另建注册表，即使 URI 相同，也读不到前一个注册表中的文件。

## 文件系统与数据格式

`FileSource::new` 和 `FileSink::new` 都接收注册表引用、路径字符串和格式实例。源的路径可以指向文件或目录，输出路径应指向目录。创建写入器时，`FileSink` 会创建缺少的目录。

- [`flink-filesystems`](../../../crates/flink-filesystems/src/registry.rs) 的 `FileSystemRegistry::resolve` 根据 URI 方案选择文件系统。内置的 `file://` 也接受普通本地路径，`mem://` 按 authority 隔离目录树。其他方案可通过 `register_factory` 注册 `FileSystemFactory`。
- [`flink-formats`](../../../crates/flink-formats/src/lib.rs) 的 `DeserializationSchema<T>` 和 `SerializationSchema<T>` 分别负责解码和编码一条消息。`JsonFormat<T>` 按目标类型读写 JSON，`CsvFormat` 读写 `CsvRecord`。

默认以换行符分隔记录。读取时接受 LF 和 CRLF，最后一条记录可以省略行尾符。写入时，如果格式已经添加了分隔符，写入器不会再追加一个相同的分隔符。

文件连接器先划分记录，再调用格式解码。多行 JSON 或带换行符的 CSV 字段需要在读写两端调用 `with_record_delimiter`，指定相同的单字节分隔符，例如 `0x1e`。如果去掉末尾分隔符后，序列化的内容中仍有该字节，写入器会返回序列化错误。

## FileSource

### Source V2 如何分配分片

[`Source<T>`](../../../crates/flink-connectors/src/source.rs) 通过 `boundedness()` 返回 `Boundedness`，通过 `create_enumerator()` 创建分片枚举器，通过 `create_reader()` 创建读取器。文件源返回 `Boundedness::Bounded`。

1. `SplitEnumerator` 通过 `handle_split_request(subtask_id)` 响应子任务的请求。每个分片实现 `SourceSplit`，读取位置改变时，`split_id()` 保持不变。
2. `SplitAssignment::Split` 携带一个分片，`SplitAssignment::NoMoreSplits` 表示没有更多分片。`assign_to` 分别调用读取器的 `add_splits` 或 `notify_no_more_splits`。
3. `SourceReader::poll_next` 通过 `ReaderOutput::collect` 输出记录及可选的时间戳，并返回 `InputStatus`。`CollectingReaderOutput` 将 `StreamRecord<T>` 保存在 `records` 中。文件读取器输出的时间戳为 `None`。

| `InputStatus` | 调用方的下一步 |
| --- | --- |
| `MoreAvailable` | 可以立即再次轮询。 |
| `NothingAvailable` | 等待数据或请求分片。示例中的文件读取器此时已读完分配给它的分片。 |
| `EndOfInput` | 结束读取。收到没有更多分片的通知后，文件读取器会先读完手中的分片。 |

### 文件发现与记录归属

[`FileSource`](../../../crates/flink-connectors/src/file/source.rs) 在创建枚举器时发现文件。列举目录时，它递归访问子目录，跳过名称以 `.` 或 `_` 开头的文件和目录。空文件不产生分片。默认每个非空文件对应一个 `FileSourceSplit`，可用 `with_split_size(bytes)` 按字节切分，大小必须大于 0。

一条记录归其**首字节**所在的分片所有。分片的字节范围为 `[offset, offset + length)`。即使记录跨越分片边界，读取器也会读到分隔符或文件末尾。后续分片跳过开头属于前一条记录的字节。

例如，文件内容为 `123\n45\n`，分片大小为 3 字节。第一个分片从偏移量 0 开始，读出 `123` 并消费偏移量 3 处的换行符。第二个分片从偏移量 3 开始，跳过这个换行符，读出从偏移量 4 开始的 `45`。最后一个分片只包含行尾符，不会重复输出记录。

### 从检查点恢复

同一个检查点需要保存两部分状态。只保存枚举器会丢失已分配分片的读取进度。

| 快照 | 保存的内容 | 恢复方式 |
| --- | --- | --- |
| `FileSourceEnumerator::snapshot_state(checkpoint_id)` | `FileSourceEnumState` 中待分配的 `pending_splits`、按子任务记录的分片 ID 集合 `assigned_splits` 和已发现路径 `discovered_paths`。 | 调用 `source.restore_enumerator(state)`。恢复时不重新扫描目录，也不重新分配已经交给读取器的分片。 |
| 每个 `FileSourceReader` 的 `snapshot_state(checkpoint_id)` | 按读取顺序排列的剩余分片。每个分片保留 `id`、`path`、下一条未读记录的字节偏移量 `offset` 和剩余长度 `length`。 | 创建新的读取器，调用 `reader.add_splits(splits)` 交回剩余分片，再继续轮询和请求分片。 |

记录成功交付，或格式通过 `deserialize_or_skip` 明确跳过记录后，读取器才推进偏移量。解码或输出失败时，快照仍指向该条记录。恢复期间应保持输入文件不变。分片范围超过文件长度时，`add_splits` 会报错。

如果要把未完成的分片分配给其他子任务，可用 `add_splits_back(splits, subtask_id)` 将其交还枚举器。文件枚举器会校验分片 ID 及其所属的子任务。已交还的分片应由枚举器重新分配，避免同时交给恢复的读取器。

## FileSink

### Sink V2 与两阶段提交

[`Sink<T>`](../../../crates/flink-connectors/src/sink.rs) 通过 `create_writer()` 创建 `SinkWriter`，通过 `create_committer()` 返回可选的 `Committer`。`FileSink` 提供 `FileSinkWriter` 和 `FileCommitter`。每个非空批次生成一个文件。

1. **准备提交**　`write` 在内存中缓冲序列化后的记录。`flush(false)` 将当前批次原子写入隐藏的 `.part-….pending` 文件，之后仍可继续写入。`flush(true)` 标记输入结束。调用 `prepare_commit()` 会刷出并封存当前批次，返回包含 `pending_path` 和 `final_path` 的 `FileCommittable`。空批次返回空列表。
2. **发布文件**　使用检查点时，调用方应随快照保存待提交项，等检查点完成后再用 `CommitRequest::new` 包装每一项，交给 `Committer::commit`。[`FileCommitter`](../../../crates/flink-connectors/src/file/sink.rs) 逐个调用 `rename_atomic`，以 `WriteMode::NoOverwrite` 将待提交文件重命名为最终的 `part-…` 文件。

通过目录读取时，`FileSource` 会跳过待提交文件。仅调用 `flush` 或 `prepare_commit()` 都不会发布文件。`close()` 或 `Drop` 会丢弃未准备提交的缓冲数据，并尝试删除对应的待提交文件。已交给调用方的 `FileCommittable` 仍可提交。

### 提交失败与重试

`CommitRequest` 的 `status` 字段记录每个文件的 `CommitStatus`。原子重命名的范围是单个文件。批次中途失败时，可以用原来的待提交项重试整个批次。

| 状态 | 含义 |
| --- | --- |
| `Pending` | 新建请求的初始状态。 |
| `Committed` | 本次重命名成功。 |
| `AlreadyCommitted` | 重命名失败，但待提交路径已不存在，最终路径是文件。提交器将其视为已发布。 |

如果两个路径同时存在，提交器返回错误并保留两个文件，不覆盖目标。两个路径都不存在或最终路径是目录时也会报错。可参阅[冲突与重试测试](../../../crates/flink-connectors/src/tests/file_sink.rs)。

## Socket 文本源

同一 crate 中的 [`SocketTextSource`](../../../crates/flink-connectors/src/socket.rs) 返回 `Boundedness::ContinuousUnbounded`，只分配一个 `SocketSplit`。在 Tokio 运行时中启动读取器后，可通过 `poll_next` 轮询或通过 `poll_next_async` 等待 UTF-8 文本。

默认以换行符分隔记录，`with_delimiter` 可指定其他字符。`with_max_retries` 设置网络错误后的额外连接次数，默认为 0。正常到达流末尾时，读取器输出最后一条未终止的记录并结束。检查点可以恢复分片归属并重新连接，TCP 无法按记录位置重放。

## 与 Apache Flink 2.0.0 的差异

- `FileSource` 只读取有界输入，不持续监控新文件。读取器在收到分片时通过同步接口加载整个文件，相邻分片可复用已加载的内容，分片大小不能限制单个文件的内存占用。
- `FileSink` 按准备提交的批次生成文件，尚无按时间或大小滚动文件的策略，也没有分桶接口。
- 内置文件系统只有本地和内存实现。使用其他文件系统时，工厂提供的实现须满足相应的读写和原子重命名要求。
- 当前库级接口需要调用方协调源快照和输出提交。仅使用上述示例无法获得流作业端到端的精确一次保证。

## 验证

在工作区根目录运行以下命令，验证文件[分片与恢复](../../../crates/flink-connectors/src/tests/file_source.rs)、提交重试和 [Socket 读取](../../../crates/flink-connectors/src/tests/socket_text.rs)。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-connectors
```
