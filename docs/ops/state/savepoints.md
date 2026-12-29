# 保存点

## 什么是保存点

保存点（Savepoint）是用户显式保留的一份作业状态快照。它记录作业、算子及各子任务在快照时刻的状态。创建保存点后，即使原来的[检查点](checkpoints.md)已被淘汰，仍可从保存点目录读取状态，在相同或不同的并行度下恢复。

例如，一个按键计数的算子原来有两个子任务。要让三个子任务接手这些计数，可以先将两个子任务的状态保存到同一个保存点，再根据新的并行度分配键组。每个新子任务只恢复自己负责的键组。

> **实现范围**　M3（含 M3-Step1 与 M3-Step2）已签收（2026-12-27 04:44 PST）。签收范围包括保存点独立持久化与协调、JobManager REST 端点，以及 RocksDB 和 ForSt 后端的跨并行度恢复。M12 增加了[保存点的离线读写与改写](#离线读写与改写保存点)。
>
> - [检查点协调器](../../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs)和[分布式客户端](../../../crates/flink-runtime-control/src/distributed.rs)已提供 `trigger_savepoint` 和 `stop_with_savepoint`。[`flink-clients`](../../internals/crates-reference.md#flink-clients) 的 [`flink savepoint` 子命令](../../deployment/cli.md#创建保存点)已随二期 M4-Step1 签收。
> - 常驻 [JobManager](../../../crates/flink-cluster/src/lib.rs) 的 [REST 接口](../../../crates/flink-cluster/src/rest.rs)支持 `GET /overview`、`GET /jobs` 和 `POST /jobs/:id/savepoints`。
> - [RocksDB 内嵌后端](../../../crates/flink-state-rocksdb/src/backend.rs)和[本地 ForSt 后端](../../../crates/flink-state-forst/src/backend.rs)已提供 `snapshot_with_type`。指定 `CheckpointType::Savepoint` 时，两者都写出全量键组快照，可通过重映射后的 `restore_handles` 按目标键组范围恢复。常驻集群的并行计数作业尚不支持指定保存点并调整并行度重新部署。

## 保存点与检查点的区别

[`FsCompletedCheckpointStore`](../../../crates/flink-state/src/checkpoint_store.rs) 使用 `CheckpointType` 区分两种快照。它们可以来自同一份 `CompletedCheckpointPayload`，各自的存储位置和保留方式相互独立。

| 项目 | 普通检查点（`CheckpointType::Checkpoint`） | 保存点（`CheckpointType::Savepoint`） |
| --- | --- | --- |
| 用途 | 为故障恢复提供最近的可用状态 | 保留指定时刻的状态，供显式恢复 |
| 位置 | 作业检查点根目录下的 `chk-<id>/` | 调用方指定的独立目录 |
| 查找方式 | 通过 `_index` 和目录扫描恢复，调用 `latest_checkpoint()` 获取最新项 | 不写入 `_index`，用 `load_savepoint` 按目录读取 |
| 保留策略 | 超过 `max_retained` 时，淘汰 ID 最小的检查点（subsume） | 不占用保留名额，不参与淘汰 |
| 关闭存储 | `shutdown(true)` 保留磁盘数据，`shutdown(false)` 删除保留的检查点目录和索引 | 两种方式均保留保存点。可调用 `dispose_savepoint` 显式删除 |

两种 `_metadata` 文件的魔数均为 `FCPM`。普通检查点写入版本 1，保存点写入版本 2，并在版本号后写入值为 1 的类型字节。元数据的 CRC32 校验覆盖该类型字节。请根据元数据识别快照类型，目录名本身不能确定类型。

## 保存点的存储与目录

建议为每个保存点使用独立目录，并将它和普通检查点的根目录分开。例如，以下布局同时保留了检查点 1 和由同一份状态创建的保存点。

```text
<作业目录>/
├── checkpoints/
│   ├── _index
│   └── chk-1/
│       ├── _metadata
│       └── <状态文件>
└── savepoint-1/
    ├── _metadata
    └── <状态文件副本>
```

`_metadata` 包含作业 ID、检查点 ID、时间戳和按算子 ID、子任务索引组织的[状态句柄](../../../crates/flink-state/src/handles.rs)。内联状态直接保存在元数据中。文件句柄记录路径和大小，因此恢复时需要保证句柄中的路径仍然可读。

选择目标目录时，请区分以下两种参数。

- `FsCompletedCheckpointStore::save_savepoint(payload, target_dir)` 直接在 `target_dir` 下发布 `_metadata`。目录不存在时会创建，已有 `_metadata` 时返回错误，不会覆盖原保存点。
- [`FsCheckpointStorageAccess::initialize_location_for_savepoint`](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 接收的是父目录。它优先使用显式传入的 `external`，否则使用构造时的 `savepoint_base`，并在其中创建 `savepoint-<id>-<唯一后缀>/`。两者都未提供时返回 `ErrorCode::Config`。

> **M7-Step1 已签收**　`crates/flink-state/src/filesystem/`（现拆分为 `mod.rs`、`fs_checkpoint_storage.rs` 和 `fs_state_output_stream.rs`）新增了基于 `flink_filesystems::FileSystemRegistry` 的 `FsCheckpointStorage`，通过 `create_access` 可在 `mem://`、`file://` 及已注册的 `hdfs://`、`s3://`、`s3a://`、`oss://` [文件系统](../../deployment/filesystems/overview.md)上读写检查点和保存点，状态文件仅在输出流成功关闭时发布，读取时校验长度和文件名中的 CRC32。

存储会拒绝与检查点目录重叠的目标，包括检查点根目录及其祖先、根目录中的 `_index` 及其下级路径、仍在保留的 `chk-<id>/` 和任一 `chk-<id>/` 的子目录。对于本地路径，检查时会解析已有路径及父目录中的符号链接。即使目标目录尚未创建，也不能通过指向检查点目录的符号链接在其中创建保存点。

## 操作

### 触发保存点

对正在运行的分布式计数作业，可以调用 `client.trigger_savepoint(job_id, target_dir).await?`。其中 `target_dir` 的类型为 `Option<PathBuf>`，指定时用作新保存点的父目录。成功后，返回值的 `external_pointer` 给出实际保存点目录。请记录该路径，供后续恢复或删除使用。

如果希望在保存后停止作业，调用 `client.stop_with_savepoint(job_id, target_dir, drain).await?`。[分布式计数作业](../../../crates/flink-runtime-control/src/tests/distributed.rs)在两种停止模式下都会进入 `Finished` 状态。`drain = true` 时，作业将各子任务的累计值写入结果。`drain = false` 时，作业保留保存点，不输出这些累计值。

也可以通过 `GET /jobs` 查找作业 ID，再向 `POST /jobs/:id/savepoints` 发送请求，将 `:id` 替换为该 ID。下面的 JSON 请求体指定保存点的父目录，并让作业在保存后继续运行。

```json
{
  "target-directory": "./savepoints",
  "cancel-job": false
}
```

请求成功时，响应中的 `status` 为 `COMPLETED`，`location` 指向新保存点的目录。将 `cancel-job` 设为 `true` 时，服务调用 `stop_with_savepoint`，并传入请求中的 `drain` 值。详见 [REST 接口测试](../../../crates/flink-cluster/src/rest/tests.rs)。

### 将已有快照保存到指定目录

直接使用[保存点存储接口](../../../crates/flink-state/src/checkpoint_store/savepoint.rs)时，由调用方收集各子任务的快照。下面的代码假设 `store` 是该作业的文件系统存储，`payload` 是已收集的 `CompletedCheckpointPayload`。

```rust
let target_dir = FsPath::new("./savepoints/savepoint-1");
let saved = store.save_savepoint(payload, &target_dir)?;
```

1. 存储检查 `payload.job_id` 是否与作业一致，并检查目标目录。
2. 直接位于目标目录中的状态文件会被复用。其他文件会复制到目标目录，保存点中的句柄随之更新。多个句柄引用同一源路径时只复制一次。原检查点的句柄保持不变。
3. 存储将带有保存点类型标记的元数据写入同目录的临时文件，同步并关闭文件，再通过重命名原子发布 `_metadata`。如果发布失败，存储会尝试清理本次创建的临时文件和副本。

### 加载保存点

`load_savepoint` 接收保存点**目录**。它直接读取目录下的 `_metadata`，校验 CRC32 并检查类型是否为 `CheckpointType::Savepoint`，返回 `StoredCompletedCheckpoint`。无需重新打开原作业的检查点存储。

```rust
let loaded = load_savepoint(&LocalFileSystem, &target_dir)?;
```

加载成功表示元数据可以读取。状态文件由后端在恢复时读取。如果文件缺失或损坏，恢复仍可能失败。

### 删除保存点

确认不再需要从该保存点恢复后，调用 `dispose_savepoint(&LocalFileSystem, &target_dir)?`。它先调用 `load_savepoint` 校验元数据，校验成功后递归删除指定目录。传入普通检查点目录或元数据校验失败时，不会执行删除。

> **注意**　删除操作包括目录内的所有文件。请勿将无关文件放入保存点目录。

## 离线读写与改写保存点

M12 的 [State Processor API](../../libs/state_processor_api.md) 可以检查已完成的保存点、从有限输入初始化状态，也可以按算子 UID 清洗键控状态。所有改动写到另一个目录。只需在作业运行期间按键读取当前值时，请参阅[可查询状态](./queryable_state.md)。

原作业在快照完成后的更新不会进入改写结果。如果计划用新保存点接替正在运行的作业，请先确定输入的重放位置。对于支持停止并保存的作业，可在[触发保存点](#触发保存点)时调用 `stop_with_savepoint`，将停止时的快照作为改写起点。

### 准备输入和输出目录

已有保存点时，请使用触发操作返回的实际目录，例如 `external_pointer` 指向的目录。不要传入它的父目录或 `_metadata` 文件本身。离线 API 支持本地路径和绝对 `file:///` URI，拒绝普通检查点目录。

| 目的 | 操作 |
| --- | --- |
| 检查已有状态 | 用 `SavepointReader::read` 加载元数据，通过 `metadata().get_existing_operators()` [核对算子 ID](../../libs/state_processor_api.md#读取保存点)。用 `read_keyed_state` 逐键检查各命名空间，用 `read_list_state`、`read_union_state` 和 `read_broadcast_state` 读取托管算子状态。 |
| 修正已有算子 | 用 `SavepointWriter::from_existing_savepoint` 打开输入目录。用 `OperatorIdentifier::for_uid` 或 `for_uid_hash` 定位算子，再调用 `rewrite_keyed_state`。 |
| 从有限输入创建状态 | 用 `SavepointWriter::new_savepoint` 指定最大并行度。从 `OperatorTransformation::bootstrap_with` 开始，经 `transform`、`transform_broadcast` 或 `key_by(...).transform(...)` 得到 `StateBootstrapTransformation`，再传给 `with_bootstrap`。 |

写入时，给 `write` 指定独立的目标目录。写入器先复制仍需引用的状态文件，再发布 `_metadata`。已有元数据的目标目录不会被覆盖。请将输入和输出放在互不包含的目录中，以免日后[删除保存点](#删除保存点)时一起删除。

### 清除指定键的一项状态

以[离线初始化的三个账户](../../libs/state_processor_api.md#从有限输入初始化状态)为例，算子 `heap-accounts` 的键和命名空间都使用 `IntSerializer`。下面只清除账户 `1` 在整数命名空间 `0` 中的 `balance`，保留该账户的交易历史和明细。示例在写出 `cleaned` 前先确认在 `original` 中找到了要清除的余额，避免在键或命名空间填写错误时发布未生效的改写。

```rust
use flink_core::{IntSerializer, Serializer};
use flink_state::storage::{deserialize, StateData};
use flink_state_processing_api::{
    KeyedStateAction, KeyedStateContext, OperatorIdentifier, SavepointReader, SavepointWriter,
};
use rh_common_error::{ErrorCode, RhError};
use std::sync::Arc;

let uid = OperatorIdentifier::for_uid("heap-accounts");
let int: Serializer<i32> = Arc::new(IntSerializer);
let ns = 0i32.to_be_bytes();
let mut writer = SavepointWriter::from_existing_savepoint("original")?;
let mut cleared = false;
writer.rewrite_keyed_state(&uid, int.clone(), |&key, ctx| {
    if key == 1 && matches!(ctx.get("balance", &ns), Some(StateData::Scalar(Some(_)))) {
        ctx.clear_state("balance", &ns);
        cleared = true;
    }
    Ok(KeyedStateAction::Keep)
})?;
if !cleared {
    return Err(RhError::new(ErrorCode::State, "未找到账户 1 的余额"));
}
writer.write("cleaned")?;

let reader = SavepointReader::read("cleaned")?;
let mut rows = reader.read_keyed_state(
    &uid,
    |key: &[u8], ctx: &KeyedStateContext, out: &mut Vec<(i32, Option<i32>)>| {
        let balance = match ctx.get("balance", &ns) {
            Some(StateData::Scalar(Some(bytes))) => Some(deserialize(&int, bytes)?),
            None => None,
            _ => return Err(RhError::new(ErrorCode::State, "余额状态的类型与预期不符")),
        };
        out.push((deserialize(&int, key)?, balance));
        Ok(())
    },
)?;
rows.sort_unstable();
assert_eq!(rows, [(1, None), (2, Some(102)), (3, Some(103))]);
```

`Keep` 保留编辑结果。账户 `1` 还有交易历史和明细，因此仍会进入读回调，余额为 `None`。如果清除的是该键最后一项非空状态，回读时就不会再遍历到该键。

返回 `Delete` 会删除该键在所有命名空间中的托管键控状态。要迁移整个键，返回 `MoveTo(new_key)`。若目标键冲突或目标键组缺失，本次改写失败。两种操作都会保留原始状态（Raw State）、算子状态和通道状态，因此另存为算子状态的定时器仍需单独处理。完整示例见[改写 ValueState、ListState 和 MapState](../../libs/state_processor_api.md#按算子-uid-改写或清洗指定键)。

### 检查改写后的保存点

从已有保存点改写时，作业 ID、检查点 ID 和时间戳保持不变。请用**输出目录**重新打开保存点，核对目标键、未改动的键和其他算子的状态。确认能从新目录恢复后，再决定是否删除原保存点。

改写支持 HashMap 和 Spillable 的全量句柄，以及 RocksDB 和 ForSt 的全量和增量句柄。改写后的托管键控状态使用[全量 `FKGS` 句柄](../../libs/state_processor_api.md#状态后端与快照句柄)，保留原有子任务的键组范围。要改变并行度，请在恢复时[重新分配键组](#指定目标并行度)。

如果复制状态文件时发现文件缺失，写入器不会发布新的 `_metadata`。请检查原保存点的文件路径和访问权限。即使只改写一个算子，写入器仍需读取其他保留算子引用的文件。详见[文件缺失时的写入测试](../../../crates/flink-state-processing-api/tests/savepoints.rs)。

> **恢复前检查**　[恢复示例](../../libs/state_processor_api.md#从改写后的保存点恢复)演示了如何用新句柄创建后端并逐键核对结果。通过 [CLI 恢复会话作业](../../deployment/cli.md#从保存点恢复)时，[会话执行器](../../../crates/flink-cluster/src/savepoint_restore_settings.rs)先匹配作业图显式指定的源算子 ID，再尝试由原作业 ID 生成的算子 ID。默认情况下，存在未映射的算子状态会导致恢复失败。

## 从保存点恢复与调整并行度

### 指定目标并行度

[`flink_state` 的状态重分配接口](../../../crates/flink-state/src/rescale.rs)按算子 ID 和子任务索引组织结果。`OperatorStates` 是 `HashMap<OperatorID, HashMap<SubtaskIndex, OperatorSubtaskState>>` 的类型别名。

```rust
pub fn rescale_operator_states(
    states: &OperatorStates,
    max_parallelism: u16,
    new_parallelism: &HashMap<OperatorID, u16>,
) -> Result<OperatorStates>

pub fn rescale_operator_state(
    subtasks: &HashMap<SubtaskIndex, OperatorSubtaskState>,
    max_parallelism: u16,
    new_parallelism: u16,
) -> Result<HashMap<SubtaskIndex, OperatorSubtaskState>>
```

恢复全部算子时，将 `loaded.operator_states` 传给 `rescale_operator_states`。目标映射必须恰好包含快照中的所有算子 ID，每个算子可以指定不同的并行度。只恢复单个算子时，将它的子任务映射传给 `rescale_operator_state`。

保持创建快照时的 `max_parallelism` 不变。它决定键组（KeyGroup）总数，取值范围为 `1..=32768`。每个算子的目标并行度必须在 `1..=max_parallelism` 内。

### 如何重新分配状态

| 状态 | 分配规则 |
| --- | --- |
| 键控状态 | 分别检查托管状态和原始状态。每个非空集合都必须完整覆盖从 0 到 `max_parallelism - 1` 的键组，范围不得重叠。按源句柄与目标子任务键组范围的交集分配状态。 |
| 算子状态（`SplitDistribute`） | 按源子任务索引顺序，以句柄为单位在目标子任务间轮询分配。没有命名分区的句柄也只分配一次。 |
| 算子状态（`Union`、`Broadcast`） | 将相应的状态条目复制给每个目标子任务。同一个句柄含有多种分配模式时，其他子任务只接收需要复制的条目。 |
| 在途通道状态 | 如果包含输入通道状态或结果子分区状态，必须保持原并行度，并按原来的子任务索引恢复。 |

全量键组句柄保留交集对应的偏移量，复用原数据流。增量句柄保留原清单的键组范围，后端在恢复时只保留属于目标范围的状态。重分配函数返回新的句柄映射，不改写保存点文件。

### 恢复各子任务

以[键控状态保存点示例](../../../examples/README.md#keyed_state_savepoint)为例，最大并行度为 12。下表中的键组范围均为闭区间。

| 并行度 | 子任务 0 | 子任务 1 | 子任务 2 |
| --- | --- | --- | --- |
| 2（保存时） | 0–5 | 6–11 | — |
| 3（扩容） | 0–3 | 4–7 | 8–11 |
| 1（缩容） | 0–11 | — | — |

扩容后，新的子任务 1 需要从原来的子任务 0 读取键组 4–5，再从原来的子任务 1 读取键组 6–7。恢复每个子任务时，按以下步骤操作。

1. 用 [`KeyGroupRangeAssignment::compute_key_group_range_for_operator_index`](../../../crates/flink-core/src/key_group.rs) 根据最大并行度、目标并行度和子任务索引计算 `KeyGroupRange`。
2. 在 [`KeyedBackendParameters`](../../../crates/flink-state/src/backend.rs) 中设置该范围、原算子 ID、原最大并行度和键序列化器。将分配给该子任务的 `managed_keyed_state` 作为 `restore_handles`。
3. 调用 `HashMapStateBackend::create_keyed_state_backend` 创建后端，使用保存时的状态名称、命名空间和序列化器访问 `ValueState`。通过 `set_current_key` 选择键并核对恢复的值。

完整代码见 [`keyed_state_savepoint.rs`](../../../examples/src/bin/keyed_state_savepoint.rs)。[状态层测试](../../../crates/flink-state/tests/savepoint_rescale.rs)还覆盖 2 → 4、4 → 2 和 3 → 5 三种并行度调整，逐键检查恢复结果，并验证三种算子状态分配模式。

使用 [`RocksDBStateBackend`](../../../crates/flink-state-rocksdb/src/lib.rs) 或 [`ForStStateBackend`](../../../crates/flink-state-forst/src/lib.rs) 时，可将目标子任务的 `KeyedBackendParameters` 传给 `restore_savepoint_shard`。该方法要求全量键组句柄，检查偏移量数量，并确认各句柄与目标范围的交集恰好覆盖该范围。键组有缺失或重叠时，恢复会失败。

[RocksDB 测试](../../../crates/flink-state-rocksdb/tests/m3/mod.rs)和 [ForSt 测试](../../../crates/flink-state-forst/tests/m3/mod.rs)覆盖 2 → 3 和 3 → 2。两组测试都在清理原有检查点和源后端文件后加载保存点，重新分配键组，再逐组核对恢复的状态。

### 常见错误

| 错误码 | 检查项 |
| --- | --- |
| `ErrorCode::Config` | 检查目标目录是否与检查点目录重叠、最大并行度和目标并行度是否合法，以及目标算子 ID 集合是否与快照一致。 |
| `ErrorCode::Checkpoint` | 检查作业 ID、目标目录中已有的 `_metadata`、元数据类型和 CRC32。重分配时，检查源键组是否缺失、重叠或越界，全量句柄的偏移量数量是否正确，以及是否尝试在存在在途通道状态时改变并行度。 |
| `ErrorCode::State` | 如果 HashMap 后端的 `set_current_key` 拒绝某个键，检查该键是否属于当前子任务的键组范围。 |
| `ErrorCode::Io` | 检查本地目录和状态文件是否存在，以及进程是否有相应的读写权限。 |
