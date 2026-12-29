# M9-Step1 决策记录｜RocksDB 与 ForSt 状态后端的演进

**状态**　M9-Step1 的配置、快照和验证已实现。原生引擎、远端主存储和可溢写堆仍处于设计阶段。

**基线**　Apache Flink 2.0.0，`release-2.0.0`，提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。

**决策**　两个后端默认保留纯 Rust 实现，构建无需 C++ RocksDB。沿用现有工厂和状态句柄，分别演进本地大容量 LSM 和存算分离存储。

## 背景与边界

两个 Rust 后端都把可查询状态保存在 `KeyedStore` 中。磁盘上的不可变有序段、日志和 `MANIFEST` 支持重启、合并与检查点恢复。状态量增加时，内存占用、每次提交的日志重写和恢复成本仍会增长。单靠调整 RocksDB 风格的参数，无法把当前存储变成按需读盘的原生 LSM。

本次在 `/workspace/flink` 核对了以下源码。前两项给出数据库参数，执行器、缓存和检查点的默认行为还取决于后面的入口。

- `flink-state-backends/flink-statebackend-rocksdb/src/main/java/org/apache/flink/state/rocksdb/RocksDBConfigurableOptions.java`，以及同包的 `RocksDBResourceContainer.java`、`snapshot/RocksDBSnapshotStrategyBase.java`、`snapshot/RocksIncrementalSnapshotStrategy.java`。
- `flink-state-backends/flink-statebackend-forst/src/main/java/org/apache/flink/state/forst/ForStConfigurableOptions.java`，以及同包的 `ForStOptions.java`、`ForStStateBackend.java`、`ForStStateExecutor.java`、`snapshot/ForStIncrementalSnapshotStrategy.java`、`datatransfer/DataTransferStrategyBuilder.java` 和 `fs/cache/FileBasedCache.java`。
- `flink-core/src/main/java/org/apache/flink/configuration/CheckpointingOptions.java`、`flink-runtime/src/main/java/org/apache/flink/runtime/state/SharedStateRegistryImpl.java` 和 `flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing/AsyncExecutionController.java`。

## 四种实现的差异

| 维度 | Flink 2.0.0 RocksDB（C++ / JNI） | Rust `flink-state-rocksdb` | Flink 2.0.0 ForSt | Rust `flink-state-forst` |
|---|---|---|---|---|
| 数据与恢复 | `EmbeddedRocksDBStateBackend` 通过 JNI 访问本地 RocksDB，按列族组织状态 | 同步 V1 视图，内存读，日志和带 CRC32 的 `.sst` 段落盘 | ForSt 原生引擎通过文件系统适配层管理 SST，支持同步和异步后端 | V2 视图，内存读，配置工厂使用 `.fst` 分段引擎。旧的未调优全量路径仍支持单文件镜像 |
| WriteBuffer | 每个写缓冲区 64 MiB，最多 2 个，至少 1 个即可合并 | 同一单元的写入在有序日志中合并。达到可合并字节数或显式本地批次上限时刷盘 | 写缓冲区默认值相同，`write-batch-size` 默认 2 MiB | 合并日志同时受字节和请求数限制。一个执行批次按提交顺序处理，持久化成功后发送结果 |
| BlockCache 与表格式 | 默认块缓存 8 MiB，数据块和元数据块各 4 KiB。托管内存可替换缓存并启用索引、过滤器缓存 | 解析并校验块参数和 Bloom 参数。当前点查直接访问内存，不构建原生块索引 | 原生块缓存与本地 SST 文件缓存分别管理，默认块参数与 RocksDB 相同 | 校验块参数和 Bloom 参数。内存配置与磁盘预留量分别处理 |
| Compaction | 默认 `LEVEL`，可选 `UNIVERSAL`、`FIFO`、`NONE`。可动态选择基准层 | L0 默认 4 段触发，有序合并保留最新单元和删除标记，输出按目标大小切分 | 原生引擎执行分层或其他合并策略，默认目标文件 64 MiB、基准层 256 MiB | L0 默认 4 段触发，并行读入后按清单顺序合并。新工厂按目标大小切分输出，单元不可拆分 |
| 增量检查点与 SST | 原生 `Checkpoint.createCheckpoint` 在本地固定存活文件，利用硬链接。异步上传新文件，复用已确认 SST | 对尚未上传的 SST 建立临时硬链接，禁用或失败时复制。已确认文件直接复用句柄。全量写出 `FKGS` | 暂停文件删除并枚举存活文件。按文件系统、共享目录和所有权选择复用或复制 | 增量切面固定本地文件，新增段写共享流，元数据写独占流。全量和标准保存点使用 `FKGS` |
| 共享引用与回收 | `SharedStateRegistryImpl` 跟踪创建和最近使用的检查点，引用失效后才可回收 | 当前及待确认清单保护本地文件。仅确认后更新复用表。远端文件回收交给检查点所有者 | 共享状态由运行时登记，文件缓存项另有引用计数 | `live`、`pending`、保留检查点的引用集合共同保护文件。`subsume_checkpoint` 释放旧引用，只清理本库拥有且不再被引用的远端文件 |
| 异步状态执行（AEC） | 主要走同步 keyed state 接口，快照上传可异步执行 | `KeyedStateBackend` 同步读写，后台执行合并和快照上传 | `AsyncExecutionController` 协调同键顺序和 epoch，`ForStStateExecutor` 分发多键读取、遍历和批写 | `StateRequestHandler` 对接 AEC。纯读批次和含写批次分别限流，混合批次保持原顺序。底层 `KeyedStore` 的互斥锁仍串行化访问 |
| 存算分离与本地缓存 | 工作数据库在本地，检查点可进入远端存储 | 本地目录存放完整工作集的持久化副本，上传由 `CheckpointStreamFactory` 决定 | `state.backend.forst.primary-dir` 默认使用检查点目录，元数据留在本地。`FileBasedCache` 按容量和剩余空间淘汰 | `ForStStorage.remote_fs` 可注入恢复及清理使用的文件系统，检查点由流工厂写入。恢复时读取并重放所需段，尚无远端按需读取和本地 LRU 淘汰 |

两种 Rust 段格式均为仓库内部格式。跨后端迁移应使用标准 `FKGS` 保存点并验证键组范围。原生 RocksDB SST、ForSt SST 和本地 Rust 段不能直接互换。

## 配置如何生效

[RocksDBConfigurableOptions](../../crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs) 与 [ForStConfigurableOptions](../../crates/flink-state-forst/src/forst_configurable_options.rs) 从 crate 根导出。`from_config` 接受 `BTreeMap`、`HashMap` 等字符串键值对，按后端前缀取值，跳过无关配置。解析和打开工厂都会执行校验，错误使用 `RhError` 和 `ErrorCode::Config`。大小按二进制单位换算为字节，并检查乘法溢出。

通过 `RocksDBStateBackend::embedded(options).with_configurable_options(config)` 或 `ForStStateBackend<LocalForStFactory>::with_configurable_options` 选择新工厂。已有 `RocksDBOptions`、`ForStOptions`、`RocksDBTuning`、`ForStTuning` 的字段和默认行为保持不变。单独调用 `to_tuning()` 只得到旧调优结构能表示的参数。

下表中共用后缀分别接在 `state.backend.rocksdb.` 和 `state.backend.forst.` 之后。表中默认值适用于新配置类型。

| 键后缀或完整键 | 默认值 | Rust 中的行为 |
|---|---|---|
| `writebuffer.size`、`writebuffer.count`、`writebuffer.number-to-merge` | 64 MiB、2、1 | 数量为正，合并数不超过最大数。单日志引擎以每个缓冲区字节数乘合并数作为刷盘阈值，另受批次上限约束。待确认切面期间推迟自动刷盘 |
| `block.cache-size`、`block.blocksize`、`block.metadata-blocksize` | 8 MiB、4 KiB、4 KiB | 必须为正，保留为原生表格式参数 |
| `use-bloom-filter`、`bloom-filter.bits-per-key` | `false`、10.0 | 位数必须为有限正数。RocksDB 另支持 `bloom-filter.block-based-mode`，默认 `false` |
| `compaction.style`、`compaction.level.target-file-size-base`、`compaction.level.max-size-level-base` | `LEVEL`、64 MiB、256 MiB | `Level`、`Universal`、`Fifo` 都使用本地有序合并，不按 FIFO 丢弃存活状态。目标文件大小实际控制切分。基准层容量与 RocksDB 的 `compaction.level.use-dynamic-size`（默认 `false`）只做兼容性校验 |
| `thread.num`、`files.open` | 2、-1 | 线程数为正。文件数取 -1 或正整数，正值进一步限制并行合并读取数，不对进程全部文件描述符设限 |
| `execution.checkpointing.incremental`（完整键） | `false` | 优先于弃用键 `state.backend.incremental`。两个 Rust 后端均按该值决定检查点模式，保存点始终独立 |
| `state.backend.forst.cache.size-based-limit`、`state.backend.forst.cache.reserve-size` | 0、256 MiB | 0 单独关闭相应约束。M9-Step1 要求启用上限时预留量不超过上限。当前仅校验，不能据此淘汰仍为恢复所必需的本地段 |
| `state.backend.forst.write-batch-size` | 2 MiB | 0 关闭批次字节阈值。独立保留 `ForStTuning.write_batch_size` 的 1,024 次成功写请求阈值和写缓冲区约束 |
| `state.backend.forst.executor.read-io-parallelism`、`state.backend.forst.executor.write-io-parallelism`、`state.backend.forst.executor.inline-coordinator` | 3、1、`false` | 两种并发上限均至少为 1。开启内联时由调用线程整理请求顺序，阻塞 I/O 始终在工作线程运行。没有为每个实例建立专用线程池 |

**版本差异。** Flink 2.0.0 的全局增量开关默认关闭，同步 ForSt 路径读取该开关，但 `ForStStateBackend.java` 的 `createAsyncKeyedStateBackend` 在第 474 行强制调用 `setEnableIncrementalCheckpointing(true)`。Rust 保留异步全量模式。Java 还默认开启 `executor.inline-write`，只有关闭它才使用独立的写线程数。Rust 直接限制含写批次的并发数。

**Rust 扩展。** 以下三项在 Flink 2.0.0 的 `RocksDBConfigurableOptions.java` 中没有同名公开键。它们使用 `state.backend.rocksdb.` 前缀。

| 后缀 | 默认值 | 用途 |
|---|---|---|
| `block.cache-index-and-filter-blocks` | `true` | 记录托管缓存场景下的索引和过滤器缓存意图 |
| `compaction.level0-file-num-compaction-trigger` | 4 | 本地 L0 合并触发文件数，至少为 2 |
| `use-hard-links-for-incremental-sst` | `true` | 在本地切面中优先使用硬链接。复制回退采用独占创建。上传完成、失败、取消或中止后清理临时名称 |

## 本机微基准

2026-12-27（太平洋时间），Debian 13，Linux 6.12.115+，KVM 虚拟机，Intel Xeon Processor（family 6、model 207），8 个可见 vCPU，约 15.6 GiB 内存。两个测试的数据及检查点都写在 `/workspace` 的 ext4 卷 `/dev/vdb` 上。构建产物放在 `/tmp/flink-m9s1-storage-target`。

测试入口分别在 [RocksDB](../../crates/flink-state-rocksdb/tests/m9/mod.rs) 和 [ForSt](../../crates/flink-state-forst/tests/m9/mod.rs) 的 `m9::storage_microbenchmark`。在 `/workspace/rust-flink` 执行了五轮，每轮使用新目录，命令如下。

```bash
for trial in 1 2 3 4 5
do
  /home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test --release -p flink-state-rocksdb -p flink-state-forst --target-dir /tmp/flink-m9s1-storage-target --locked m9::storage_microbenchmark -- --nocapture --test-threads=1 || exit 1
done
```

每轮按顺序写入 2,000 个不同的 `i32` 键，再按相同顺序读取并核对 2,000 个值。键和值各 4 B，均使用 `IntSerializer`，状态名为 `v`，命名空间为 `1_i32`，键组为 0–7。RocksDB 逐次同步调用，ForSt 每次通过真实的 `ForStStateExecutor` 提交一个请求并等待结果，未经过完整的流任务 AEC。计时包含切换键或上下文的成本。正常 debug 测试使用 128 个键。断言覆盖读回值、恢复、文件复用和字节记账，耗时没有通过阈值。

吞吐量按整段墙钟时间计算，单次延迟以 `Instant` 采样，每轮按最近秩法取 p50 和 p99。下表每项取五轮中位数，括号内为吞吐量的最小值和最大值。

| Rust 后端 | 操作 | 吞吐量 ops/s（范围） | p50 µs | p99 µs |
|---|---|---:|---:|---:|
| `flink-state-rocksdb` | put | 1,810（1,536–1,878） | 544.827 | 961.154 |
| `flink-state-rocksdb` | get | 1,851,862（1,669,508–1,873,213） | 0.460 | 1.012 |
| `flink-state-forst` | put | 1,752（1,477–2,029） | 509.701 | 1,300.935 |
| `flink-state-forst` | get | 68,735（39,769–74,014） | 13.575 | 25.896 |

先用新工厂的默认配置开启增量模式，完成基线检查点。随后覆盖前 20 个键（1%），完成第二次增量检查点。将它恢复到新目录后，对相同逻辑状态做全量检查点。所有检查点均使用 `FsCheckpointStreamFactory`、64 B 写缓冲和 0 B 内联阈值。耗时包含同步准备、异步上传和完成通知，排除另行恢复、目录扫描探针及编译时间。

| Rust 后端 | 检查点 | 本次持久化 B | 句柄引用总量 B | 耗时中位数 ms（范围） | 复用旧段 / 当前段 | 新建本地硬链接 |
|---|---|---:|---:|---:|---:|---:|
| RocksDB | 首次增量基线 | 100,093 | 100,093 | 3.164（2.820–4.279） | 0 / 1 | 1 |
| RocksDB | 更新 1% 后增量 | 1,110 | 101,138 | 1.237（1.140–2.297） | 1 / 2 | 1 |
| RocksDB | 同状态全量 | 60,120 | 60,120 | 2.165（2.136–2.885） | — | 0 |
| ForSt | 首次增量基线 | 84,132 | 84,132 | 4.135（3.591–4.559） | 0 / 2 | — |
| ForSt | 更新 1% 后增量 | 960 | 85,016 | 1.918（1.786–2.210） | 2 / 3 | — |
| ForSt | 同状态全量 | 60,120 | 60,120 | 1.075（0.923–1.135） | — | — |

`checkpointed_size()` 计入本次新增的数据和元数据，`state_size()` 还计入复用文件。两者之差与旧文件路径和大小逐一核对，RocksDB 复用 100,028 B，ForSt 复用 84,056 B。硬链接数取自本地暂存文件的 `nlink`，与远端句柄复用分别计数。表中大小不含本地日志重写、临时文件或文件系统分配开销。

**关键结论。** 相对同状态全量检查点，两者本次新增字节分别减少 98.15% 和 98.40%。ForSt 的增量耗时仍高于全量，五轮均如此。该路径需要准备新段、发布共享流与元数据、更新本地引用清单，全量路径只发布一个 `FKGS` 流。小数据下应同时观察固定开销和传输量。读测试命中内存，且 ForSt 一次只挂起一个请求。这组数字无法预测批量并行 I/O、真实对象存储或百 GB 工作集的性能。

## 后续决策与验收条件

1. **保持默认构建无需 C++。** 继续用两个 Rust 工厂和现有序列化接口，避免默认引入 C++ 工具链、跨平台 ABI 和跨语言资源释放风险。先跟踪日志重写字节、内存峰值、合并耗时和恢复时间，定位工作集增长后的瓶颈。
2. **超过 100 GB 的本地 LSM 负载按证据评估原生实现。** 若容量和恢复压测证明需要原生 RocksDB，再引入默认关闭的 `rocksdb-ffi`。当前清单只有空的 `rocksdb-native` 占位，尚未声明 `rocksdb-ffi`。建议在独立适配模块实现 `RocksDBFactory<K>`，把原生依赖、构建脚本、`unsafe`、句柄释放和错误转换限制在该边界内。上层只接触 Rust 类型。启用前须覆盖默认及原生构建、故障恢复、重分片和双向 `FKGS` 保存点迁移，禁止混读私有 SST。
3. **ForSt 先打通远端主存储，再引入可淘汰缓存。** 复用 M7 `flink-filesystems::FileSystemRegistry` 的 `register_s3`、`register_hdfs`、`register_oss`，按 URI 解析 `s3://`、`hdfs://`、`oss://`。在现有 `rh_common_fs::FileSystem` 流接口和 M7 整文件接口之间建立适配层。先写不可变对象并验证长度与 CRC，再发布清单。只有远端副本已确认且没有读者固定的段才可淘汰。缓存同时遵守容量和剩余空间约束，合并并发缺页请求。用冷启动、断网重试、缓存损坏、并发恢复、检查点中止和最后引用释放验证所有权。
4. **M9-Step2 推进可溢写堆后端。** 按键组统计驻留字节，超过高水位时把冷数据写入不可变段，降至低水位后停止。读取时按需载入，检查点固定内存版本和已溢写段。复用上述校验、引用回收与 `FKGS` 迁移测试，分别报告内存峰值、写放大、缺页 p99 和恢复耗时。
