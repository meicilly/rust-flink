# 状态后端

按键统计词频时，算子每收到一个词，就要读取并更新这个词的计数。状态后端决定算子如何访问这些数据，以及如何为检查点生成快照。[检查点存储](checkpoints.md)负责保存快照数据和定位已完成的检查点。两者可以分别选择。

## 选择状态后端

Rust-Flink 提供四种键控状态后端。选择时，先确定算子使用同步还是异步状态 API，再考虑热数据的内存配额，以及是否需要在相邻检查点之间复用文件。

| 状态后端 | 运行时存储介质 | 状态访问 | 增量检查点 | 当前实现 |
| --- | --- | --- | --- | --- |
| `HashMapStateBackend` | 内存 | `StateBackend<K>`，同步 V1 | 不支持 | 已实现。按键组组织状态，每次写出全量快照。 |
| [`SpillableStateBackend`](#spillablestatebackend) | 内存中的热条目、本地溢写段 | `StateBackend<K>`，同步 V1 | 不支持 | 按最近访问顺序溢写冷条目，读取时按需载入。快照合并冷热数据。 |
| `RocksDBStateBackend` | 内存中的工作状态、本地 SST 和 `MANIFEST` | `StateBackend<K>`，同步 V1 | 支持，默认关闭 | 已实现纯 Rust 内嵌存储。确认检查点后可复用 SST。 |
| `ForStStateBackend` | 内存中的工作状态、本地镜像或分段文件 | `AsyncStateBackend<K>`，异步 V2，状态视图也提供同步方法 | 支持，默认关闭 | 已实现本地数据库、请求批处理和分段恢复。通过传入的 `FileSystem` 访问远端路径。 |

需要在两次物化之间记录状态更新时，可以用 `ChangelogStateBackend` 包装上述后端。ForSt 需要先通过 `AsyncStateBackendAdapter` 适配。包装可溢写堆时，需用 `with_stream_factory` 或 `with_checkpoint_storage` 指定[物化快照的写入位置](../../../crates/flink-statebackend-changelog/src/materialization.rs)。有关日志重放和回收，请参阅[状态变更日志（Changelog / DSTL）](changelog.md)。

> **注意**　当前由 Rust 代码选择并构造状态后端。下文的配置键由相应后端的解析方法读取，在 JobManager 的 TOML 中填写这些键不会自动切换后端。`checkpoint.dir` 只指定已完成检查点的存储目录。RocksDB 和 ForSt 都在内存中维护 `KeyedStore`，规划容量时仍需考虑全部工作状态占用的内存。

> **版本基线**　M10 全量里程碑已正式签收，覆盖 37 个 crate，包括随 M9 签收的 [`flink-statebackend-heap-spillable`](../../../crates/flink-statebackend-heap-spillable/src/lib.rs)。141 个测试套件中，1,180/1,180 项工作区测试通过（0 失败、0 忽略）。签收时 `crates/` 下全部 `.rs` 文件共 161,931 行 Rust。
>
> M11 全量里程碑已正式签收（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC），是当前的签收基线。

### 在代码中构造后端

下面的示例分别构造四种后端，并为 RocksDB 和 ForSt 开启增量检查点。ForSt 示例使用本地文件系统访问两个目录。

```rust
use flink_state::HashMapStateBackend;
use flink_state_forst::{
    ForStMemoryConfiguration, ForStStateBackend, ForStStorage, LocalForStFactory,
};
use flink_state_rocksdb::{RocksDBOptions, RocksDBStateBackend};
use flink_statebackend_heap_spillable::SpillableStateBackend;
use rh_common_fs::{FsPath, LocalFileSystem};
use std::sync::Arc;

let heap = HashMapStateBackend::default();
let spillable = SpillableStateBackend::default();

let rocks = RocksDBStateBackend::embedded(RocksDBOptions {
    incremental_checkpoints: true,
    ..Default::default()
});

let forst = ForStStateBackend {
    storage: ForStStorage {
        local_base_path: FsPath::new("./forst/local"),
        remote_base_path: FsPath::new("./forst/remote"),
        remote_fs: Arc::new(LocalFileSystem),
    },
    memory: ForStMemoryConfiguration::default(),
    factory: LocalForStFactory,
}
.with_incremental_checkpoints(true);
```

接下来，HashMap、可溢写堆和 RocksDB 通过 `create_keyed_state_backend` 创建键控状态实例，ForSt 通过 `create_async_keyed_state_backend` 创建异步实例。两种方法都接收 [`KeyedBackendParameters<K>`](../../../crates/flink-state/src/backend.rs)。

| 字段 | 用途 |
| --- | --- |
| `operator_id` | 标识状态所属的算子。 |
| `key_group_range` | 当前实例负责的键组闭区间。范围必须非空，末端必须小于 `max_parallelism`。 |
| `max_parallelism` | 决定键组总数，取值范围为 `1..=32768`。 |
| `key_serializer` | 把键编码为字节。 |
| `memory_manager` | 调用方提供的 `Arc<MemoryManager>`。 |
| `restore_handles` | 恢复所用的键控状态句柄。首次创建时可传空列表。已有本地数据时，RocksDB 和 ForSt 可以在未传句柄的情况下重新打开本地状态。 |

> **注意：** 重新打开本地数据库可能读到上次检查点之后的写入。要恢复到指定检查点，请使用该检查点的状态句柄。

## HashMapStateBackend

[`flink-state` 的 HashMap 后端](../../../crates/flink-state/src/hashmap.rs)将序列化后的键、命名空间和状态值保存在内存中。调用 `set_current_key` 时，后端计算键所属的键组，拒绝超出当前实例范围的键。各状态视图共享当前键，每个视图保留自己的状态名和命名空间。例如，同一个键在两个窗口中可以各自保存一个计数。

通过 V1 描述符可以获得五种键控状态。

| 状态 | 获取方法 | 保存的内容 |
| --- | --- | --- |
| 值状态 | `get_value_state` | 当前值。 |
| 列表状态 | `get_list_state` | 有序的元素列表。 |
| 映射状态 | `get_map_state` | 一组键值对。 |
| 归约状态 | `get_reducing_state` | 通过归约函数合并输入得到的值。 |
| 聚合状态 | `get_aggregating_state` | 聚合函数的累加器，读取时由累加器生成结果。 |

快照分为两个阶段。`sync_prepare_resources` 克隆 `KeyedStore`，固定检查点所见的各个键组。此后，仍与快照共享的键组在修改时按需复制。`async_snapshot` 异步写出全量数据。完成后，[`SnapshotResult`](../../../crates/flink-state/src/snapshot.rs) 中由 JobManager 持有的快照句柄为 `KeyGroupsStateHandle`。

[`FKGS` 全量快照格式](../../../crates/flink-state/src/storage.rs)包含版本号、最大并行度、键组范围和每个键组的绝对偏移量（`u64`）。组内记录按状态名、键和命名空间排序，文件末尾附有 CRC32。恢复时会检查校验值、最大并行度和句柄中的偏移量。测试 `all_five_states_freeze_to_disk_and_restore` 演示了如何在准备快照后继续写入，再恢复到准备时的状态。

## SpillableStateBackend

如果算子使用同步 V1 API，且经常访问的键只占一部分，可以用可溢写堆限制常驻内存的状态量。[工厂 `SpillableStateBackend`](../../../crates/flink-statebackend-heap-spillable/src/backend.rs) 为每个 `SpillableKeyedStateBackend<K>` 创建独立的本地子目录。实例提供与 HashMap 相同的五种键控状态。`spill_dir()` 返回实际目录。`stats()` 返回 [`SpillStats`](../../../crates/flink-statebackend-heap-spillable/src/metrics.rs)，可查看冷热条目的数量、字节数以及溢写、重新载入和压缩次数。

### 内存配额与按需载入

`memory_budget_bytes` 是单个实例中序列化热条目的硬上限。每个条目计入 4 字节的键组编号、状态名、序列化的键、命名空间和值。索引、临时序列化缓冲区和未完成快照持有的引用另占内存，因此不能用这个配额估算进程的内存上限。

[堆的溢写策略](../../../crates/flink-statebackend-heap-spillable/src/heap.rs)用配额分别乘以 `spill_trigger_ratio` 和 `target_memory_ratio`，取整得到触发水位和目标水位。默认同步写入时，预计占用**超过**触发水位就先淘汰最久未访问的条目，尽量让写入后的占用降至目标水位。单个新条目只要能放进配额，就可以超过目标水位。开启后台溢写后，超过触发水位会唤醒工作线程，预计超过硬上限时写入线程仍会先腾出空间。

[LRU](../../../crates/flink-statebackend-heap-spillable/src/lru.rs) 用两个 `BTreeMap` 维护热条目。`entries` 从条目键查找值和上次访问序号，`order` 从访问序号查找条目键。命中或替换时移除旧序号并写入新序号。对 n 个热条目，单次索引查找、插入和删除的复杂度为 `O(log n)`，一轮淘汰可能移动多个条目。

读取冷条目时，后端从段文件中按需重新载入值。能放进配额的条目按同一写入策略回到热区，必要时挤出其他条目。单条大小超过配额时，写入直接走磁盘，读取返回该值后仍留在冷区。

### 溢写段与压缩

[本地段文件](../../../crates/flink-statebackend-heap-spillable/src/spill_store.rs)只追加写入。每条记录依次写入 `SPL1`、大端长度、值和覆盖头部与值的 [IEEE CRC-32](../../../crates/flink-statebackend-heap-spillable/src/crc.rs)，写完才更新索引。追加后会超过 `max_segment_size_bytes` 时先换段，单条超大记录独占一段。

覆盖、清除或重新载入到热区会使原磁盘记录失效。墓碑比例按当前段集的物理字节数计算，包含记录头和校验值。有失效记录且 `dead_bytes / disk_bytes >= compact_tombstone_ratio` 时触发压缩，只把仍有效的记录重写到新段。可以调用 `compact_spill_segments()` 主动压缩。尚未写完的快照可能继续引用旧段，磁盘空间要等引用释放后才能回收。

### 可溢写堆配置

用 `SpillableStateBackend::new(options)` 传入 `SpillableOptions`，或调用 `SpillableStateBackend::from_configuration` 从 `Configuration` 读取 `state.backend.spillable.*`。[`SpillableOptions::from_configuration`](../../../crates/flink-statebackend-heap-spillable/src/config.rs) 在解析后校验，创建键控实例时还会再次校验。主键优先于别名，多个别名按表中从左到右的顺序取第一个存在的值。

| 配置键 | 别名 | 默认值 | 校验与用途 |
| --- | --- | --- | --- |
| `state.backend.spillable.memory-budget-bytes` | `state.backend.spillable.memory-budget` | 64 MiB | 正整数大小，限制热条目总字节数。 |
| `state.backend.spillable.spill-trigger-ratio` | 无 | `0.85` | 取值为 `(0, 1]`，决定何时开始溢写。 |
| `state.backend.spillable.target-memory-ratio` | 无 | `0.65` | 取值为 `(0, 1]`，必须严格小于 `spill-trigger-ratio`。 |
| `state.backend.spillable.spill-dir` | 无 | `None`，使用系统临时目录 | 非空的本地父目录。允许普通路径或 `file:///` 开头的路径，拒绝其他含 `://` 的路径。 |
| `state.backend.spillable.max-segment-size-bytes` | `state.backend.spillable.max-segment-size`、`state.backend.spillable.chunk-size` | 16 MiB | 正整数大小，控制换段。 |
| `state.backend.spillable.compact-tombstone-ratio` | 无 | `0.5` | 取值为 `(0, 1]`，控制失效字节占比达到多少时压缩。 |
| `state.backend.spillable.async-spill-enabled` | 无 | `false` | 布尔值，控制是否启用后台溢写线程。 |
| `state.backend.spillable.verify-checksums` | 无 | `true` | 布尔值，控制读取本地溢写记录时的 CRC 校验。恢复时始终校验快照的 CRC。 |

配置值会去掉两端空白。布尔值只接受 `true` 和 `false`，忽略大小写。大小必须是整数，换算后的字节数在 `1..=i64::MAX` 内。无单位、`b`、`bytes` 都表示字节。其余单位按 1024 逐级换算，忽略大小写，支持 `k/kb/kib/kibibytes`、`m/mb/mib/mebibytes`、`g/gb/gib/gibibytes`、`t/tb/tib/tebibytes`，例如 `128 kb` 和 `2 MiB`。

### 合并冷热数据与跨后端恢复

调用 `snapshot_with_type` 时，检查点和保存点都写出一条自包含的独占 `FKGS` 全量流。`sync_prepare_resources` 将热数据的字节和冷记录的段引用固定在 [`SpillableSnapshot`](../../../crates/flink-statebackend-heap-spillable/src/checkpoint.rs) 中，不在锁内读盘。`async_snapshot` 按键组、状态名、键和命名空间排序，计算偏移量，逐条读取冷值，与热值合并写出。写出期间应保留所引用的段。**快照完成后，恢复只依赖快照句柄及其数据，不依赖原溢写目录。**

[恢复时](../../../crates/flink-statebackend-heap-spillable/src/checkpoint/restore.rs)，后端检查全量句柄、最大并行度、键组范围、偏移量和整条流的 CRC。只将分配给本实例的条目按当前配额写入新堆，跳过的键组仍参与 CRC 校验。可以在恢复时改变配额。

- [`five_state_kinds_match_hashmap_bytes_and_restore_in_both_directions`](../../../crates/flink-statebackend-heap-spillable/tests/spillable_backend.rs) 对五种状态逐字节比较可溢写堆与 `HashMapStateBackend` 的快照，核对键组偏移量，并验证两个方向都能恢复。
- [`spillable_lru_reload_and_merged_checkpoint_across_backends`](../../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) 在 1,024 字节配额下写入 1,024 个键的值、列表和映射状态。读取 128 个冷键后，重新载入计数增加 384。生成文件快照并释放原后端后，测试确认私有目录已消失，再用两种后端从同一快照逐键核对三种状态。

## 算子状态

算子状态属于算子的并行实例。例如，数据源可以用列表状态保存各个输入分区的读取位置。[`DefaultOperatorStateBackend`](../../../crates/flink-state/src/operator.rs) 独立于上面的键控状态后端，提供三种分配模式。

| 获取方法 | `DistributionMode` | 快照分区 |
| --- | --- | --- |
| `get_list_state` | `SplitDistribute` | 每个列表元素是一个分区，恢复时可以只选取部分元素。 |
| `get_union_list_state` | `Union` | 每个元素是一个分区，恢复时可以合并多个子任务提供的列表。 |
| `get_broadcast_state` | `Broadcast` | 整张映射表作为一个分区。 |

算子快照使用带版本号和 CRC32 的 `FOPS` 格式。`OperatorStateHandle.state_name_to_partition_offsets` 按状态名记录分配模式和分区偏移量。`DefaultOperatorStateBackend::new` 按传入的句柄恢复所选分区，并校验模式和偏移量。未注册任何状态时，快照结果为 `SnapshotResult::Empty`。相关示例见[后端测试](../../../crates/flink-state/tests/backends.rs)中的 `operator_modes_partition_selection_and_checksum` 和 `operator_inline_restore_merges_union_partitions_from_different_subtasks`。

## RocksDBStateBackend

[`RocksDBStateBackend::embedded(options)`](../../../crates/flink-state-rocksdb/src/lib.rs) 使用 `EmbeddedRocksDBFactory` 创建 `LocalRocksDBKeyedStateBackend`。它提供与 HashMap 后端相同的五种同步键控状态。

> **当前实现边界：** `flink-state-rocksdb` 使用纯 Rust 实现和[自有文件格式](../../../crates/flink-state-rocksdb/src/format.rs)。当前未接入原生 RocksDB。[`rocksdb-native`](../../../crates/flink-state-rocksdb/Cargo.toml) 是空的占位 feature，启用它不会加载原生库。

每个实例在本地根目录下使用 `<operator_id>-<max_parallelism>-<start>-<end>` 子目录。`local_db_path()` 返回实际路径。[`MANIFEST`](../../../crates/flink-state-rocksdb/src/database.rs) 记录有序的 SST 文件列表、已确认的共享文件位置和可选的本地批次日志。不可变的 `<id>.sst` 文件保存基础镜像或按状态单元排序的变更，删除操作也会记录在变更中。

默认情况下，写入立即对读取可见，在内存中合并到待写批次。后端按批次刷盘，并在准备检查点或保存点时持久化待写数据。进程退出时，尚未刷盘的写入可能丢失。需要逐次持久化到同一本地目录时，可开启 [`state.backend.rocksdb.write.sync-wal`](#rocksdb-专用配置)。两种模式下，作业的一致恢复都应使用已完成的检查点或保存点。

默认的全量检查点写出 `FKGS` 快照。启用 `incremental_checkpoints` 后，准备快照时会把尚未写入 SST 的变更固定到新文件中。异步阶段复用已确认的 SST 句柄，将新增文件写入共享状态流，将本次清单写入独占状态流。

检查点完成后，`notify_checkpoint_complete` 更新可复用的文件集合，保留准备快照之后的新写入。检查点中止时，`notify_checkpoint_aborted` 释放本次快照的引用，运行中的状态仍保留。`cleanup_expired_files()` 清理本地临时文件，以及当前清单和进行中的检查点都不再引用的 SST。

例如，[增量检查点测试](../../../crates/flink-state-rocksdb/tests/rocksdb_backend.rs)中的 `incremental_chain_reuses_confirmed_ssts_and_only_uploads_deltas` 为同一个键保存了一个大列表和多个值。更新值状态而保持列表不变时，后续检查点可以复用包含列表的 SST。状态没有变化时，本次只需写出清单。

[从增量句柄恢复](../../../crates/flink-state-rocksdb/src/database/restore.rs)时，后端根据清单核对 SST 标识和文件集合，按清单顺序重放变更。若未传入恢复句柄且本地已有 `MANIFEST`，则读取本地 SST 并重放清单中尚未写入 SST 的批次。

## ForStStateBackend

[`flink-state-forst`](../../../crates/flink-state-forst/src/lib.rs) 通过 V2 描述符提供值、列表、映射、归约和聚合状态。异步方法返回 `StateFuture`。例如，`async_value()` 返回读取结果的 Future，`async_update(value)` 返回写入完成的 Future。

### 存储和请求执行

`ForStStorage` 的 `local_base_path` 指定本地工作目录。创建后端时，ForSt 通过 `remote_fs: Arc<dyn FileSystem>` 创建 `remote_base_path` 指定的目录。读取文件形式的恢复句柄时使用 `remote_fs`，写出快照的位置由传给 `async_snapshot` 的 `CheckpointStreamFactory` 决定。

这里沿用 [M0 架构](../../M0-ARCHITECTURE.md)中的 [`rh_common_fs::FileSystem` 流接口](../../../crates/rh-common-fs/src/lib.rs)，上例传入 `LocalFileSystem`。给[文件系统检查点存储](#文件系统检查点存储)注册 HDFS、S3 或 OSS，不会自动为 ForSt 配置远端主存储或按需读盘的缓存。

创建后端时还会调用 `ForStMemoryConfiguration::validate()`，各项默认值和约束见[配置参考](../../deployment/config.md)。

[`LocalForStKeyedStateBackend`](../../../crates/flink-state-forst/src/backend.rs) 通过 `setup` 绑定 `StateRequestHandler`，通过 `switch_context` 设置当前记录上下文。状态视图在提交请求时取得键和命名空间。缺少处理器或当前记录时，状态访问会返回错误。

`create_state_executor()` 返回连接到同一数据库的 `ForStStateExecutor`。`ForStStateRequestClassifier` 将请求分入读取、写入和迭代队列，并记录提交顺序。[`LocalForStDatabase`](../../../crates/flink-state-forst/src/database.rs) 按该顺序执行批内请求。包含写入的批次先持久化本地镜像或变更日志，再发送完成通知。

### 与异步执行控制器配合

[`AsyncExecutionController`](../../../crates/flink-streaming-runtime/src/async_execution.rs)（AEC）实现了 `StateRequestHandler`。构造时需要传入执行器、最大并行度和非零批次大小。它通过 `KeyAccountingUnit` 使同一个键在同一时刻只由一条记录持有。其他键的请求仍可进入批次。`EpochManager` 按顺序结束已经关闭的处理阶段（epoch）。

调用 `bind_mailbox` 可获得 `AsyncStateDriver`。通过驱动器的 `submit_request` 提交请求时，后台工作线程执行异步批次，回调在任务的邮箱线程上运行。最后一个回调完成后，驱动器释放记录上下文。通过 [`OneInputStreamTask::set_async_state_controller`](../../../crates/flink-streaming-runtime/src/task.rs) 接入驱动器后，任务会在向算子传递水位线或准备检查点之前等待先前的异步操作完成。

> **当前实现边界：** 上述组件需要显式连接。当前没有自动为流任务装配本地 ForSt 数据库、AEC 和邮箱驱动器的流程。下列测试分别覆盖了这条路径的不同部分。

| 测试 | 实际覆盖范围 |
| --- | --- |
| [`forst_batch_preserves_record_namespace_key_order_and_epochs`](../../../crates/flink-it/tests/async_state.rs) | AEC 与 `ForStStateExecutor` 配合，使用测试替身 `EchoDatabase` 检查命名空间、同键互斥、批处理和 epoch 顺序。 |
| [`async_crud_batch_order_and_sync_views`](../../../crates/flink-state-forst/tests/local.rs) | 用测试处理器 `Handler` 连接本地 ForSt 数据库，检查异步读写、批内顺序和同步视图。 |
| [`epoch_drains_nested_mailbox_callbacks_before_key_transfer_and_timer_completion`](../../../crates/flink-streaming-runtime/src/tests/async_execution.rs) | 使用测试执行器 `Values`，核对嵌套回调、键的交接和定时器回调顺序。 |

### 增量检查点与恢复

新建的本地数据库默认把全量镜像写到 `<operator_id>-<max_parallelism>-<start>-<end>.state`。启用增量检查点后，本地数据库在同名子目录（去掉 `.state`）中维护 `MANIFEST` 和 `seg-<id>.fst`。后续即使改为全量快照，也可以打开已有的分段存储。

准备[增量检查点](../../../crates/flink-state-forst/src/incremental.rs)时，后端将尚未确认的变更写入不可变的分段。`notify_checkpoint_complete` 确认后，后续检查点才可以复用新上传的分段。`notify_checkpoint_aborted` 释放中止的检查点所持有的引用，未确认的变更仍可用于下一次快照。

每个保留的检查点仍引用恢复它所需的全部文件。检查点被淘汰时，调用方可用 `subsume_checkpoint(id)` 释放其引用。`cleanup_expired_files()` 只删除不再使用的文件，远端删除范围限于该数据库自己创建的文件。

[恢复时](../../../crates/flink-state-forst/src/incremental/restore.rs)，后端校验检查点和分段标识，按清单顺序恢复基础镜像及后续变更。按新的键组范围恢复时，只保留本实例负责的数据并重建本地基础镜像。可参阅[增量恢复测试](../../../crates/flink-state-forst/tests/incremental.rs)中的 `confirmed_chain_uploads_only_cell_deltas_and_round_trips_all_five_views` 和 `remote_restart_rescale_and_full_import_only_keep_owned_groups`。

## RocksDB 与 ForSt 配置

[`RocksDBConfigurableOptions`](../../../crates/flink-state-rocksdb/src/rocksdb_configurable_options.rs) 和 [`ForStConfigurableOptions`](../../../crates/flink-state-forst/src/forst_configurable_options.rs) 都提供 `from_config`，接收字符串键值对，忽略未识别的键。解析和打开后端时都会校验，配置错误返回 `ErrorCode::Config`。

将解析结果传给 `RocksDBStateBackend::embedded(options).with_configurable_options(config)`，或在使用 `LocalForStFactory` 的 `ForStStateBackend` 上调用 `with_configurable_options(config)`。下表默认值只适用于这两个配置类型。原有工厂和调优结构保留各自的默认值。单独调用 `to_tuning()` 只能得到原调优结构可以表示的参数。

### 共用配置

下表的后缀分别接在 `state.backend.rocksdb.` 和 `state.backend.forst.` 之后。例如，写缓冲区大小的完整键是 `state.backend.rocksdb.writebuffer.size` 或 `state.backend.forst.writebuffer.size`。

大小接受整数字节数或[可溢写堆配置](#可溢写堆配置)中列出的二进制单位，换算后不得超过 `i64::MAX`。除明确允许 0 的项外，大小必须为正。正整数计数的范围为 `1..=i32::MAX`。布尔值只接受 `true` 或 `false`，忽略大小写。

| 共用键后缀 | 默认值 | 校验与本地行为 |
| --- | --- | --- |
| `writebuffer.size` | 64 MiB | 正整数大小，与 `writebuffer.count` 相乘不能溢出 `u64`。 |
| `writebuffer.count` | 2 | 正整数，指定最大缓冲区数。本地引擎用一份合并日志记录更新。 |
| `writebuffer.number-to-merge` | 1 | 正整数，不能超过 `writebuffer.count`。与单个缓冲区大小相乘得到日志刷盘的字节阈值。 |
| `block.cache-size` | 8 MiB | 正整数大小。 |
| `block.blocksize` | 4 KiB | 正整数大小，数据块大小。 |
| `block.metadata-blocksize` | 4 KiB | 正整数大小，元数据块大小。 |
| `use-bloom-filter` | `false` | 布尔值。 |
| `bloom-filter.bits-per-key` | `10.0` | 有限正数，即使关闭 Bloom 过滤器也会校验。 |
| `compaction.style` | `LEVEL` | 只接受 `LEVEL`、`UNIVERSAL` 或 `FIFO`，忽略大小写。 |
| `compaction.level.target-file-size-base` | 64 MiB | 正整数大小，用于切分合并输出，单个状态单元不拆分。 |
| `compaction.level.max-size-level-base` | 256 MiB | 正整数大小，仅校验基准层容量。 |
| `thread.num` | 2 | 正整数，限制后台合并的并行读取数。 |
| `files.open` | `-1` | `-1` 表示不限，正整数则进一步限制并行读取数。该值不限制整个进程的文件描述符数量。 |

两者共用完整键 `execution.checkpointing.incremental`，默认 `false`，按布尔值校验。仅在主键缺失时读取已弃用的别名 `state.backend.incremental`。开启后，普通检查点可以复用已确认的文件。通过 `snapshot_with_type` 生成的保存点仍写出独立的 `FKGS` 全量快照。

> **当前实现边界**　两个纯 Rust 引擎都从内存中的 `KeyedStore` 查询状态。块缓存、表块大小和 Bloom 过滤器参数会被解析和校验，本地段格式没有原生块表和 Bloom 过滤器。三种合并策略都执行本地有序段合并，`FIFO` 也不会按文件年龄丢弃存活状态。调整这些参数不能获得原生 RocksDB 或 ForSt 的多层 LSM 行为。

### RocksDB 专用配置

[RocksDB 工厂](../../../crates/flink-state-rocksdb/src/backend.rs)把对同一状态单元的写入合并到一个批次中。若还指定了 `RocksDBOptions.write_batch_size`，刷盘阈值取该上限与 `writebuffer.size × writebuffer.number-to-merge` 中较小的值。

| 完整键 | 默认值 | 校验与本地行为 |
| --- | --- | --- |
| `state.backend.rocksdb.write.sync-wal` | `false` | **Rust 扩展**。开启后每次写入都同步更新本地清单，重开数据库时可恢复尚未做快照的写入。 |
| `state.backend.rocksdb.bloom-filter.block-based-mode` | `false` | 布尔值，仅校验块级 Bloom 模式。 |
| `state.backend.rocksdb.compaction.level.use-dynamic-size` | `false` | 布尔值，仅校验动态层大小选项。 |
| `state.backend.rocksdb.block.cache-index-and-filter-blocks` | `true` | **Rust 扩展**。布尔值，仅记录缓存索引块和过滤器块的选择。 |
| `state.backend.rocksdb.compaction.level0-file-num-compaction-trigger` | 4 | **Rust 扩展**。取值为 `2..=i32::MAX`，决定多少个 L0 增量文件触发合并。 |
| `state.backend.rocksdb.use-hard-links-for-incremental-sst` | `true` | **Rust 扩展**。布尔值。[暂存新增 SST](../../../crates/flink-state-rocksdb/src/database/staging.rs) 时优先使用本地硬链接，禁用或链接失败时复制。 |

上表标记的四项在 Flink 2.0.0 的 `RocksDBConfigurableOptions` 中没有同名公开键。本地硬链接只用于固定待上传的文件，跨检查点复用仍取决于已确认的共享句柄。

### ForSt 专用配置

选择 [ForSt 配置工厂](../../../crates/flink-state-forst/src/database.rs)后，全量和增量模式都使用本地分段存储。下表中的缓存容量与预留量只做校验，当前不会据此淘汰本地段。

| 完整键 | 默认值 | 校验与本地行为 |
| --- | --- | --- |
| `state.backend.forst.cache.size-based-limit` | 0 | 非负整数大小，0 关闭容量上限。 |
| `state.backend.forst.cache.reserve-size` | 256 MiB | 非负整数大小，0 关闭预留约束。容量上限非零时，预留量不得超过上限。 |
| `state.backend.forst.write-batch-size` | 2 MiB | 非负整数大小，0 关闭批次字节阈值，仍保留写缓冲区阈值。 |
| `state.backend.forst.executor.read-io-parallelism` | 3 | 正整数，限制纯读批次的并发数。 |
| `state.backend.forst.executor.write-io-parallelism` | 1 | 正整数，限制含写入批次的并发数，包括混合批次。 |
| `state.backend.forst.executor.inline-coordinator` | `false` | 布尔值。开启时调用线程整理批内请求顺序，阻塞 I/O 仍在工作线程执行。 |

`write-batch-size` 非零时，日志刷盘的字节阈值取它与 `writebuffer.size × writebuffer.number-to-merge` 中较小的值。[`ForStTuning.write_batch_size`](../../../crates/flink-state-forst/src/tuning.rs) 另按成功写请求计数，默认 1,024 次。[批次并发限制](../../../crates/flink-state-forst/src/database/dispatch.rs)作用于异步调度，底层工作状态仍由互斥锁保护。

### M9-Step1 本机微基准

[M9-Step1 决策记录](../../adr/M9-ROCKSDB-FORST-EVOLUTION.md)在本机 ext4 上测了五轮，每轮顺序写入 2,000 个不同的 `i32` 键，再逐个读取并核对。表中各项取五轮中位数，括号内为吞吐量的最小值和最大值。读取命中内存，ForSt 每次只提交一个请求并等待结果，未经过完整的流任务 AEC。

| 后端 | 操作 | 吞吐量 ops/s（范围） | p50 µs | p99 µs |
| --- | --- | ---: | ---: | ---: |
| RocksDB | put | 1,810（1,536–1,878） | 544.827 | 961.154 |
| RocksDB | get | 1,851,862（1,669,508–1,873,213） | 0.460 | 1.012 |
| ForSt | put | 1,752（1,477–2,029） | 509.701 | 1,300.935 |
| ForSt | get | 68,735（39,769–74,014） | 13.575 | 25.896 |

完成增量基线后覆盖 20 个键（1%）。与相同状态的全量检查点（60,120 B）相比，RocksDB 增量检查点本次新增 1,110 B，减少 **98.15%**，ForSt 新增 960 B，减少 **98.40%**。这里比较的是 `checkpointed_size()`。复用文件仍计入 `state_size()`。这次测试中 ForSt 的增量检查点耗时仍高于全量。

> **版本说明**　ADR 中“可溢写堆仍处于设计阶段”和“M9-Step2 推进可溢写堆后端”记录的是 M9-Step1 当时的计划。可溢写堆已在 M9 实现并签收，当前行为以 [`flink-statebackend-heap-spillable` 源码](../../../crates/flink-statebackend-heap-spillable/src/lib.rs)为准。

## 从快照恢复键控状态

[`TaskStateSnapshot::managed_keyed_state`](../../../crates/flink-state/src/handles.rs) 按 `OperatorID` 查找托管键控状态，再与目标 `KeyGroupRange` 取交集。没有交集的句柄会被跳过。

- **全量快照**使用 `KeyGroupsStateHandle`。取交集时裁剪键组范围和偏移量表，底层数据流仍可共享。四个后端都使用 `FKGS` 全量格式。[可溢写堆测试](#合并冷热数据与跨后端恢复)、[RocksDB 测试](../../../crates/flink-state-rocksdb/tests/rocksdb_backend.rs)和 [ForSt 测试](../../../crates/flink-state-forst/tests/local.rs)分别演示了与 HashMap 后端双向恢复全量快照。
- **增量快照**使用 `IncrementalRemoteKeyedStateHandle`。同一个文件可能包含多个键组，只要范围相交就保留完整句柄，由后端在恢复时过滤。`state_size()` 包括元数据及全部共享和私有文件的大小，`checkpointed_size()` 只统计本次持久化的大小，包括本次元数据。

> **注意：** RocksDB 和 ForSt 各有自己的[增量 SST 格式](../../../crates/flink-state-rocksdb/src/format.rs)和[增量分段格式](../../../crates/flink-state-forst/src/format.rs)。即使句柄类型相同，也不能互换增量文件。全量快照的互操作范围限于这里描述的 Rust-Flink 实现。

## 文件系统检查点存储

[`FsCheckpointStorageAccess`](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 管理状态流和存储位置。[`FsCompletedCheckpointStore`](../../../crates/flink-state/src/checkpoint_store.rs) 管理一个作业已完成的检查点，负责发布元数据、更新索引和按保留数淘汰旧检查点。

> **M7-Step1 已签收**　`crates/flink-state/src/filesystem/`（现拆分为 `mod.rs`、`fs_checkpoint_storage.rs` 和 `fs_state_output_stream.rs`）新增了基于 `flink_filesystems::FileSystemRegistry` 的 `FsCheckpointStorage`，通过 `create_access` 可在 `mem://`、`file://` 及已注册的 `hdfs://`、`s3://`、`s3a://`、`oss://` [文件系统](../../deployment/filesystems/overview.md)上读写检查点和保存点，状态文件仅在输出流成功关闭时发布，读取时校验长度和文件名中的 CRC32。

### 目录和文件

使用默认的文件系统检查点位置时，目录按以下方式组织。图中的 `<base>` 是单个作业的根目录，`<id>` 是检查点的十进制编号。状态流内联时不会产生对应的数据文件。

```text
<base>/
├── _index
├── chk-<id>/
│   ├── _metadata
│   └── <unique_name>
├── shared/
│   └── <unique_name>
└── taskowned/
    └── <unique_name>
```

- `chk-<id>/` 保存本次检查点独占的状态和 `_metadata`。元数据以 `FCPM` 开头，包含作业和检查点标识、时间戳、各算子子任务的状态句柄、外部指针及元数据句柄。
- `shared/` 保存可跨检查点复用的状态。`taskowned/` 保存由任务持有的状态。淘汰一个 `chk-<id>/` 目录时不会连带删除这两个目录。
- `_index` 以 `FCPI` 开头，记录作业标识和按升序排列的保留检查点 ID。索引和元数据都包含版本号与 CRC32。

`FsCheckpointStorageAccess::new` 接受文件系统、检查点根目录、可选的保存点根目录、`write_buffer_size` 和 `file_state_threshold`。后两个参数分别控制文件写缓冲区大小和内联阈值，单位为字节。若显式初始化保存点位置，目录名为 `savepoint-<id>-<unique_name>`。

关闭输出流时，空流返回 `None`，不超过阈值的非空流返回 `StreamStateHandle::Inline`。超过阈值时，状态先写入 `.<unique_name>.tmp`，同步并重命名后才返回 `StreamStateHandle::File`。唯一名称由十六进制的时间戳（纳秒）、进程 ID 和进程内序号用连字符连接。正式数据文件不带 `.tmp` 后缀。

### 发布与保留

`FsCompletedCheckpointStore::new(fs, checkpoint_base, job_id, max_retained)` 要求 `max_retained` 至少为 1。新增检查点时，存储先发布 `chk-<id>/_metadata`，再更新 `_index`。两个文件各自通过同目录临时文件、同步和重命名原子发布。超过保留上限时，淘汰 ID 最小的检查点并递归删除对应目录。

在 [JobManager 常驻模式](../../../crates/flink-cluster/src/lib.rs)下，设置 `checkpoint.dir` 后，`<base>` 为 `<checkpoint.dir>/<job id>`，保留数为 2。未设置时，`StandaloneCompletedCheckpointStore` 在内存中保留 2 个检查点，进程退出后无法从该存储恢复。

> **当前实现边界：** [分布式计数作业](../../../crates/flink-runtime-control/src/distributed.rs)将下一个计数位置和累计值作为内联算子状态写入检查点。仅运行此作业时，磁盘上可以只有 `_index` 和 `chk-<id>/_metadata`。JobManager 重启后不会自动重新提交作业。要从原目录恢复计数作业，重新提交时需使用相同的 `JobID` 和并行度。

### 崩溃后如何选择检查点

`FsCompletedCheckpointStore::new` 会调用 `recover()`。对于本地路径和绝对 `file://` 路径，恢复过程如下。

1. 扫描作业根目录和有效的 `chk-<id>/` 目录，清理遗留的 `.tmp` 文件。合并磁盘上发现的检查点 ID 和可解码的索引条目。
2. 按 ID 从大到小读取 `_metadata`，跳过缺失、截断、校验失败、作业 ID 不符或检查点 ID 与目录不符的条目。其他 I/O 错误会向调用方返回。
3. 保留不超过上限的有效检查点。若 `_index` 损坏，按磁盘上的有效元数据重建并原子重写索引。索引缺失或过期且与恢复结果不一致时也会补写。
4. `latest_checkpoint()` 返回保留项中 ID 最大的检查点。最新元数据损坏或缺失时，回退到上一个仍然完整的检查点。如果没有有效检查点，则返回 `None`。

例如，磁盘上已有完整的 `chk-1`、`chk-2`，而 `chk-3/_metadata` 只写入了几个字节。即使 `_index` 也被截断，重新打开本地存储时仍可通过前两个目录重建索引，选择检查点 2。

> **注意：** 这里判断完整性的依据是检查点元数据。恢复索引时不会逐一打开元数据引用的所有状态文件。文件缺失或内容损坏仍可能在后端加载状态时引发错误。

### 解析指针与清理临时文件

`resolve_checkpoint` 接受检查点目录或其 `_metadata` 路径，拒绝空指针和文件名以 `.tmp` 结尾的指针。对于 `chk-<id>/_metadata`，它还会解码元数据并核对目录编号。指定的检查点无效时，该方法直接返回错误。自动选择较早检查点发生在存储的 `recover()` 阶段。

恢复存储时的扫描不进入 `shared/` 和 `taskowned/`。要同时清理这两个目录下的临时文件，可在其他工作进程启动前调用 `FsCheckpointStorageAccess::cleanup_temp_files()`。清理时会跳过本进程正在使用的临时文件，无法识别其他进程仍在写入的文件。

普通恢复会跳过不完整的目录。`cleanup_expired_checkpoints()` 重新核对磁盘元数据，并将未保留的不完整目录纳入清理范围。对于已知中止的检查点，可以调用 `cleanup_aborted_checkpoint(id)` 单独清理。如果该 ID 仍在已完成检查点集合中，此方法返回 `false` 并保留目录。

下表列出可用于核对崩溃恢复行为的测试。

| 场景 | 测试 |
| --- | --- |
| 清理临时文件，拒绝临时指针、截断元数据和错误的检查点 ID | [`checkpoint_storage_cleanup_sweeps_crash_tmp_files_and_rejects_incomplete_pointers`](../../../crates/flink-state/tests/filesystem.rs) |
| 保留仍在写入的流和无关目录 | [`cleanup_preserves_open_state_streams_and_unrelated_directories`](../../../crates/flink-state/tests/filesystem.rs) |
| 最新元数据损坏时回退，清理崩溃遗留文件 | [`crash_recovery_falls_back_from_corrupted_latest_metadata_and_cleans_tmp_files`](../../../crates/flink-state/tests/checkpoint_store.rs) |
| 最新元数据缺失时回退，清理不完整目录 | [`expiry_reconciles_missing_latest_metadata_and_sweeps_retained_directories`](../../../crates/flink-state/tests/checkpoint_store.rs) |
| 核对并修复过期、缺失或损坏的索引 | [`recovery_reconciles_stale_missing_and_corrupt_indexes_on_file_uris`](../../../crates/flink-state/tests/checkpoint_store.rs) |
| 没有有效检查点时重写损坏的索引 | [`recovery_repairs_a_corrupt_index_when_no_checkpoint_survives`](../../../crates/flink-state/tests/checkpoint_store.rs) |

有关本地进程的启动方式，请参阅[本地环境与快速入门](../../try-flink/local_installation.md)。其他主题见[文档首页](../../README.md)。
