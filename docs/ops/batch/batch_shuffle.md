# 批处理 Shuffle

批作业在上游写出中间结果后，可能需要多个下游任务独立读取，或在任务重试时从头读取。选择分区类型时，先确定下游何时开始消费，以及是否需要在分区对象销毁后重新打开结果。

| 需求 | 建议使用 | 何时可以读取 |
| --- | --- | --- |
| 所有输出写完后再消费，保留文件供重读 | Blocking Shuffle | `finish()` 成功后 |
| 生产与消费并行，每个缓冲区都写入磁盘 | Hybrid Shuffle 的 `Full` 策略 | 写入期间即可读取已发布的缓冲区 |
| 生产与消费并行，内存充足时避免磁盘写入 | Hybrid Shuffle 的 `Selective` 策略 | 写入期间即可读取已发布的缓冲区 |

这些分区、溢写策略和压缩参数由 `flink-network` 的 Rust API 提供，**不是进程 TOML 配置项**。[TCP Shuffle 环境](../../../crates/flink-network/src/tcp/environment.rs)创建读写端时仍会[校验流水线分区](../../../crates/flink-network/src/shuffle.rs)。启用 TCP 压缩不会自动部署 Blocking 或 Hybrid 分区。

## Blocking Shuffle

[`BoundedBlockingSubpartition`](../../../crates/flink-network/src/partition/bounded_blocking_subpartition.rs) 为一个输出子分区管理一对本地文件。用 `BoundedBlockingSubpartition::new(base, buffer_size, compression)` 创建时，[`FileChannelBoundedData`](../../../crates/flink-network/src/partition/bounded_data.rs) 在基路径末尾**追加**后缀。例如，基路径 `part.0` 对应 `part.0.data` 和 `part.0.index`，不会覆盖已有文件。

1. 调用 `emit_record` 或 `emit_event` 追加数据或事件。`.data` 保存缓冲区内容，`.index` 记录序号、类型、压缩标志、原始长度、偏移量、存储长度和校验和。
2. 调用 `finish()` 写入 `EndOfPartition`，同步数据并写入索引尾部的版本、条目数和数据总长度。单独调用 `flush()` 后仍不能创建读视图。
3. 每次调用 `create_view()` 都得到从头开始的独立读游标。多个消费者可以并发读取，同一结果也可以重复消费。
4. 已完成的分区对象销毁后文件仍保留。用 `BoundedBlockingSubpartition::open_existing(base)` 重新打开时会检查索引、文件长度和分区结束标记。读取各缓冲区时再校验内容。确认无需重读后，调用 `release()` 删除文件。

多输出场景可使用 `BoundedBlockingResultPartition`。先调用 `setup()`，再向各子分区写入。整个分区完成后，使用 `create_view(index)` 选择输出。重新打开时，向 `open_existing(id, count, data_dir)` 传入原分区标识、子分区数和目录。

## Hybrid Shuffle

[`HsResultPartition::new(id, count, config)`](../../../crates/flink-network/src/partition/hybrid/hs_result_partition.rs) 创建混合分区。调用 `setup()` 后，消费者就能用 `create_view(target)` 订阅指定子分区。每个[`HsSubpartitionView`](../../../crates/flink-network/src/partition/hybrid/hs_subpartition_view.rs) 独立按写入顺序读取。快消费者可直接命中内存，慢消费者可从磁盘补读已淘汰的缓冲区。生产期间 `next_buffer()` 返回 `None` 表示暂时没有数据，只有读到 `EndOfPartition` 才表示该子分区结束。

### 溢写策略与恢复

在 [`HybridShuffleConfig`](../../../crates/flink-network/src/partition/hybrid/mod.rs) 中，`memory_budget_bytes` 限制所有子分区常驻负载的总字节数，`buffer_size` 控制记录分段大小，`data_dir` 指定本地目录，`compression` 控制落盘压缩。`spilling_strategy` 从 `HybridSpillingStrategy::{Full, Selective}` 中选择。

- **Full** 在发布每个缓冲区前先写入磁盘，预算允许时同时保留内存副本。
- **Selective** 在写入期间仅在内存压力下溢写。[内存管理器](../../../crates/flink-network/src/partition/hybrid/hs_memory_data_manager.rs)从队首淘汰缓冲区，优先选择所有活跃读者都已读过的队首。单个缓冲区大于总预算时直接写盘，绕过缓存。

只要任一子分区发生过溢写，`finish()` 就会把**所有子分区**尚未落盘的尾部写完，并封存各自的文件。若 `Selective` 的结果完全留在内存中，普通 `finish()` 可以不生成文件。需要保证结果可重新打开时，应在结束写入时直接调用 `finish_persistent()`。分区一旦完成，再调用该方法不会补写文件。

用 `HsResultPartition::open_existing(id, count, config)` 从原目录的已封存文件重建索引。此时不会预读数据。可通过 `metrics()` 查看内存命中次数 `memory_hits`、磁盘读取次数 `disk_reads`、溢写缓冲区数 `spilled_buffers` 和溢写负载字节数 `spilled_bytes`，后者不含索引。

## 缓冲区压缩

[`BufferCompressor::compress`](../../../crates/flink-network/src/compression/buffer_compressor.rs) 只压缩 `DataBuffer` 和 `DataBufferWithClearEnd` 数据帧。事件帧直接透传，包括检查点屏障和分区结束事件。[`BufferDecompressor::decompress`](../../../crates/flink-network/src/compression/buffer_decompressor.rs) 原样返回未压缩的缓冲区，按压缩缓冲区携带的编码标识解压。发送端和接收端可以选择不同的发送编码。

[Cargo.lock](../../../Cargo.lock) 锁定了 [LZ4](../../../crates/flink-network/src/compression/lz4_block_compression_factory.rs) 使用的 `lz4_flex 0.11.7` 和 [Zstd](../../../crates/flink-network/src/compression/zstd_block_compression_factory.rs) 使用的 `zstd 0.13.6`。[`CompressionConfig::new(codec)`](../../../crates/flink-network/src/compression/mod.rs) 只替换默认编码，其余字段沿用下表的默认值。

| 字段 | 默认值 | 含义与 `validate()` 规则 |
| --- | --- | --- |
| `codec: CompressionCodec` | `CompressionCodec::None` | `CompressionCodec::{None, Lz4, Zstd}` 分别表示发送时不压缩、使用 LZ4、使用 Zstd。 |
| `min_compression_ratio: f64` | `0.0` | 最少节省的字节比例，范围为 `[0, 1]`，拒绝 `NaN` 和无穷值。 |
| `zstd_level: i32` | `zstd::DEFAULT_COMPRESSION_LEVEL` | 仅当编码为 `Zstd` 时校验，必须在 `zstd::compression_level_range()` 内。 |
| `max_decompressed_size: usize` | `MAX_FRAME_SIZE`（8 MiB） | 单块解压字节上限，必须大于 0。解码时还受传输上限约束。 |

### 如何判断是否值得压缩

令原始负载为 `N` 字节，压缩结果为 `C` 字节。`C` 包含 1 字节编码标识、两个各 4 字节的长度字段、压缩数据和 4 字节 CRC32。只有 `C < N` 且 `(N - C) / N >= min_compression_ratio` 时，才会使用压缩结果。否则原样透传，避免膨胀。原始负载不超过 13 字节或超过配置的解压上限时，直接跳过压缩。

例如，阈值为 `0.40` 时，1,000 字节的负载压缩后连同元数据共 600 字节，恰好达到阈值。若为 601 字节，则发送原始负载。即使阈值为 `0.0`，压缩后也必须严格变小。

### TCP 传输与校验

在 Tokio 运行时中调用 `TcpShuffleEnvironment::bind_with_compression(address, total_segments, segment_size, initial_credit, config)`。普通 `bind` 使用默认配置。压缩仅改变线上表示，**队列、快照和 Credit 窗口仍按未压缩的内存段工作**。输入门的解压上限还受 `segment_size` 限制。[配置参考](../../deployment/config.md)列出了内存段与初始 Credit 的约束。

[`TcpFrame` 解码器](../../../crates/flink-network/src/tcp/wire.rs)要求响应标签和数据类型标签的压缩标志一致。CRC32 覆盖从响应标签到压缩数据末尾的帧体，不含帧长前缀。校验和错误、帧长或块长度不符、压缩标志不一致、事件被标为已压缩时，接收端都会拒绝该帧。

`TcpShuffleEnvironment::compression_stats()` 统计已完成写入的缓冲区响应。字节总数包含长度前缀、响应头、压缩元数据和未压缩的事件。缓冲区计数只包含数据帧。因此，整体节省比例可能低于单块压缩阈值。

## 测试依据

| 测试文件 | 验证场景 |
| --- | --- |
| [批处理 Shuffle 集成测试](../../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) | `blocking_concurrent_reconsumption_and_reopen` 并发写入 4 个子分区，完成后读取两轮，重新打开后再读一轮。`hybrid_full` 和 `hybrid_selective` 验证并发快慢消费者、内存预算、磁盘回读和重新打开。 |
| [Hybrid 单元测试](../../../crates/flink-network/src/tests/disk_shuffle/hybrid.rs) | 验证内存充足时的零磁盘写入、慢消费者回读和淘汰顺序。 |
| [压缩集成测试](../../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs) | `lz4_tcp_savings_passthrough_and_corruption` 和 `zstd_tcp_savings_passthrough_and_corruption` 验证 TCP 节省比例、原样透传和损坏帧拒绝。 |
| [压缩单元测试](../../../crates/flink-network/src/compression/tests.rs)与 [TCP 帧测试](../../../crates/flink-network/src/tests/tcp.rs) | 验证阈值相等、事件直通、非法配置、截断、标志和校验和错误。 |
