# 状态变更日志（Changelog / DSTL）

Changelog 状态后端把键控状态的更新追加到持久化短期日志（Durable Short-Term Log，DSTL）。创建[检查点](checkpoints.md)时，后端可以复用最近一次物化得到的状态快照，只需再记录这份快照尚未包含的变更。恢复时，后端先加载物化快照，再重放日志。

例如，某个写入器从序号 0 开始，前 13 条变更已物化。又写入 5 条变更后创建检查点，该检查点引用物化基线和序号区间 `[13, 18)` 的日志。恢复时只需在基线上重放这 5 条变更。

`flink-dstl` 和 `flink-statebackend-changelog` 已随二期 M4-Step1 签收。RocksDB 和 ForSt 的持久化物化、日志恢复与按检查点引用回收日志段已随 [M4-Step2 签收](../../release-notes/changelog.md)。

## 组成与写入流程

[`ChangelogStateBackend`](../../../crates/flink-statebackend-changelog/src/lib.rs) 包装底层状态后端工厂。它创建的 `ChangelogKeyedStateBackend` 实现同步 `KeyedStateBackend`，为值、列表、映射、归约和聚合状态记录变更。

| 组件 | 职责 |
| --- | --- |
| `HashMapStateBackend`、`RocksDBStateBackend` | 直接提供同步键控状态。HashMap 默认将物化快照内嵌到检查点中。 |
| `ForStStateBackend` | 通过 [`AsyncStateBackendAdapter`](../../../crates/flink-statebackend-changelog/src/adapter.rs) 适配。返回的 `AsyncKeyedStateBackendAdapter` 通过同步请求访问 V2 状态。 |
| [`FsStateChangelogStorage`](../../../crates/flink-dstl/src/writer.rs) | 管理专用日志目录，通过 `create_writer`、`create_writer_from` 和 `create_reader` 创建写入器与读取器。 |
| `FsStateChangelogWriter` | 实现 [`StateChangelogWriter`](../../../crates/flink-dstl/src/lib.rs)，负责追加变更、封存日志段、确认或重置检查点区间以及截断日志。 |
| [`FsStateChangelogReader`](../../../crates/flink-dstl/src/reader.rs) | 校验段头和记录，按序号和键组筛选变更，恢复崩溃后仍然完整的日志前缀。 |

切换当前键、修改状态和确定快照边界使用同一把日志锁。[写入状态](../../../crates/flink-statebackend-changelog/src/states.rs)时，包装器先更新底层状态，再调用 `append` 追加变更。如果底层写入成功而日志追加失败，后端会拒绝后续状态访问和快照操作，需要从最近的有效检查点恢复。

## 配置物化

物化将某个序号之前的全部变更固化为底层后端的快照。下面的 Rust 示例为 HashMap 后端设置两种触发条件。日志目录应专供 DSTL 使用。

```rust
use flink_dstl::FsStateChangelogStorage;
use flink_state::HashMapStateBackend;
use flink_statebackend_changelog::{ChangelogStateBackend, MaterializationConfig};
use std::time::Duration;

fn create_backend() -> rh_common_error::Result<ChangelogStateBackend> {
    let log = FsStateChangelogStorage::new("./state/dstl")?;
    let config = MaterializationConfig {
        max_changes: Some(1_000),
        interval: Some(Duration::from_secs(60)),
    };
    Ok(ChangelogStateBackend::new(
        HashMapStateBackend::default(),
        log,
        config,
    ))
}
```

将返回的工厂与 [`KeyedBackendParameters`](state_backends.md#在代码中构造后端) 一起用于 `StateBackend::create_keyed_state_backend`，即可创建键控状态实例。[`MaterializationConfig`](../../../crates/flink-statebackend-changelog/src/materialization.rs) 有两个字段。

| 字段 | 类型 | 触发条件 |
| --- | --- | --- |
| `max_changes` | `Option<u64>` | 尚未物化的变更条数达到阈值。 |
| `interval` | `Option<Duration>` | 后台线程等待指定的时间间隔后检查是否有待物化的变更。 |

两个字段默认为 `None`，分别禁用对应的自动触发条件。同时设置时，先达到的条件触发物化。创建键控状态实例时，`Some(0)` 和 `Some(Duration::ZERO)` 都会导致配置错误。没有待物化的变更时，不生成新快照。

### 触发与检查进度

在键控状态实例上调用 `trigger_materialization()` 可手动触发物化并等待结果，即使两个自动触发条件都已禁用也可以使用。后台线程在锁内确定序号边界、封存当前段并准备底层快照资源，随后释放日志锁并写出快照。此后写入的变更进入新段。

- `materialized_sqn()` 返回物化基线的右边界，序号小于该值的变更已纳入基线。`materialized_handles()` 返回对应的底层快照句柄。
- `next_sequence_number()` 返回将分配给下一条变更的序号。
- `last_materialization_error()` 返回最近一次物化操作的错误信息，成功时为 `None`。底层快照写出失败时，原有基线和重放边界保持不变。

### RocksDB 与 ForSt 的持久化物化

使用 RocksDB 或经适配的 ForSt 时，需要在 `ChangelogStateBackend` 上指定物化快照的写入位置。

- `with_stream_factory` 接收 `Arc<dyn CheckpointStreamFactory>`，用给定的工厂写出底层快照。
- `with_checkpoint_storage` 接收 `Arc<dyn CheckpointStorageAccess>`，为每次物化初始化并解析对应的存储位置。

[持久化测试](../../../crates/flink-statebackend-changelog/tests/persistence.rs)使用内嵌 RocksDB、本地 ForSt 和文件系统检查点存储，覆盖全量与增量物化、日志回收、重启恢复和并行度调整。[测试用例](../../../crates/flink-statebackend-changelog/tests/persistence/cases.rs)还检查了增量快照复用已确认的 SST，以及修复末段后再次重启时的严格重放。

## 检查点与日志段

调用 `snapshot(checkpoint_id)` 时，写入器通过 `persist(from_sqn)` 同步并封存当前日志段，返回 `StateChangelogHandle`。已经封存的段可以被多个检查点复用。句柄通过 `SegmentMeta` 记录文件路径、偏移量、长度、序号区间和键组范围。计算 `persisted_size` 时，写入器跳过已确认的段和其他待完成上传已引用的段。

后端返回的 [`ChangelogStateBackendHandle`](../../../crates/flink-statebackend-changelog/src/handle.rs) 包含物化基线 `materialized_handles`、物化边界 `materialized_sqn`、尚未物化的日志句柄 `non_materialized` 和最大并行度 `max_parallelism`。首次物化之前，检查点可以只包含日志。刚完成物化且没有新变更时，检查点可以只包含基线。

### 序号和二进制格式

`SequenceNumber` 使用 `u64`，标识同一写入器内的一条变更。`create_writer` 从 0 开始，`create_writer_from` 接受指定的起始序号。每次成功追加后序号递增，耗尽时报错。日志区间 `[from_sqn, to_sqn)` 左闭右开，键组范围两端都包含在内。

写入器按需创建 `.dstl` 文件，先写段头，再逐帧追加记录。[日志格式](../../../crates/flink-dstl/src/format.rs)中的多字节整数均使用大端序。

| 结构 | 按写入顺序排列的字段 | 校验范围 |
| --- | --- | --- |
| 段头（28 字节） | 魔数 `DSTL`（4 字节）、版本 `1`（`u32`）、首序号（`u64`）、起始和结束键组（各 `i32`）、CRC32（`u32`） | 段头的前 24 字节。 |
| 记录帧 | 帧体长度（`u32`）、序号（`u64`）、键组（`i32`）、操作码（`u8`）、负载、CRC32（`u32`） | 长度前缀和整个帧体。帧体长度为 13 加负载字节数，不含长度前缀和校验值。 |

段头和记录帧都使用 IEEE CRC32（反射多项式 `0xedb88320`）。`StateChange` 保存键组、操作和负载。Changelog 后端将状态类型、名称、命名空间、键和操作数据编码到负载中。

| 操作码 | `StateChangeOperation` | 当前后端的用途 |
| --- | --- | --- |
| 0 | `Clear` | 清除当前状态。 |
| 1 | `Set` | 更新值状态或替换整个列表。 |
| 2 | `SetInternal` | 写入归约或聚合后的累加器，重放时无需再次执行用户函数。 |
| 3 | `Add` | 批量追加列表元素或批量写入映射条目。 |
| 4 | `MergeNamespaces` | DSTL 定义了该操作码，当前包装器没有对应的重放分支。 |
| 5 | `AddElement` | 追加单个列表元素。 |
| 6 | `AddOrUpdateElement` | 新增或更新一个映射条目。 |
| 7 | `RemoveElement` | 删除一个映射条目。 |
| 8 | `Metadata` | DSTL 定义了该操作码，当前包装器没有对应的重放分支。 |

## 崩溃恢复与重放

使用 `ChangelogStateBackend::restore` 传入检查点句柄，或在创建键控状态后端时通过 `restore_handles` 提供恢复数据。恢复过程按以下顺序进行。

1. 校验最大并行度和键组范围，选取目标键组所需的基线与日志。先加载全部物化基线。对于只有日志的检查点，使用空基线，避免混入工作目录中检查点之后的写入。
2. 按起始序号排列日志，校验段索引、段头和帧，再依次重放目标键组的变更。不同来源的独立键组可以使用相同的序号，同一键组的日志区间不能重叠。
3. 根据恢复后的有效日志边界创建新写入器。后续检查点会继续引用尚未物化的旧日志，并记录新写入的变更。

### 如何处理撕裂的尾部

进程可能在写完一帧之前退出。只有**整个日志最后一个段的尾部**允许截断。段头损坏、早期段的尾部损坏、内部记录损坏或序号不连续都会返回错误。即使只恢复部分键组，读取器也会先校验物理段，再筛选记录。

| 读取方法 | 行为 |
| --- | --- |
| `read(&handle)` | 返回区间内的变更。允许将末段撕裂的尾部截断到最后一个完整帧，保留原句柄的索引。 |
| `read_strict(&handle)` | 不修复尾部。一个句柄之后还有同一键组的其他日志时，前面的句柄必须严格读取。 |
| `read_recovered(&mut handle)` | 读取并修复末尾，同时按有效物理边界更新句柄的段长度和结束序号，将 `persisted_size` 重置为 0。若末段没有剩余有效记录，则从索引移除该段。 |

例如，最后一帧只写入了长度和序号，或最后一帧的 CRC32 损坏，读取器可以保留此前校验通过的记录。如果损坏处后面仍有完整的有效帧，读取器会报错，防止截掉有效记录。没有句柄时，`recover_segment` 可以重建未发布的独立末段，调用前须确保没有写入器仍在使用该文件。

## 日志截断与垃圾回收

物化成功后，旧检查点仍可能依赖已物化的日志段。写入器只回收完全位于截断边界之前、且没有被引用的整段文件。边界落在段内时保留整个段。

- `persist` 为尚未完成的上传保留所引用的段。检查点成功时调用 `confirm(from, to)`，中止时调用 `reset(from, to)`。重置会释放该次上传的引用，变更仍可用于后续检查点。
- `truncate(to)` 推进逻辑截断边界。单独调用 `confirm` 无法阻止 `truncate` 删除旧段。仍有已确认的检查点需要保留时，应使用 `truncate_retaining(to, retained)` 传入完整的保留区间，或使用 `collect_garbage(to, retained)` 传入完整的保留句柄列表。待完成的上传自动固定相关段。只保留部分键组也会固定整个物理文件。
- `collect_garbage` 返回本次回收的 `GcStats`，`gc_stats()` 返回当前写入器的累计值。`reclaimed_segments`、`reclaimed_bytes`、`reclaimed_records` 分别统计实际删除的段数、字节数和记录数。释放引用后可在相同边界再次回收。

使用包装后端时，通过 `notify_checkpoint_complete` 和 `notify_checkpoint_aborted` 通知检查点的结果。确认完成的检查点仍会保留其日志。只有在确定旧检查点已被淘汰后，才应调用 `notify_checkpoint_subsumed(id)` 释放编号不大于 `id` 的已确认检查点。恢复时导入的段仍由来源检查点管理。

> **注意**　`FsStateChangelogStorage::new` 打开目录时会调用 `cleanup_temp_files()`。带恢复句柄创建后端时也会清理临时文件。该方法只删除日志目录直属的、以 `.tmp` 结尾的普通文件，不递归清理子目录。

## 与 Apache Flink 2.0.0 的差异

当前通过 Rust API 构造 Changelog 后端，尚无 TOML 开关。DSTL 只接受本地文件系统路径或形如 `file:///var/lib/flink/dstl` 的本地 URI，没有远端分布式文件系统日志存储。配置物化快照的写入位置不会改变 DSTL 目录。恢复进程必须能访问检查点引用的日志文件和物化快照。

有关底层快照方式和跨并行度恢复，请参阅[状态后端](state_backends.md)、[检查点与容错](checkpoints.md)和[保存点](savepoints.md)。

## 验证

在工作区根目录运行以下命令，验证[日志段读写与回收](../../../crates/flink-dstl/tests/filesystem.rs)、[状态重放与物化](../../../crates/flink-statebackend-changelog/tests/backend.rs)及持久化恢复。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-dstl -p flink-statebackend-changelog
```
