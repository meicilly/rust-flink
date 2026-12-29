# State Processor API（状态处理 API）

## 概述

使用 [`flink-state-processing-api`](../../crates/flink-state-processing-api/src/lib.rs) 可以离线检查[保存点](../ops/state/savepoints.md)、为新作业准备初始状态，或修正已有作业中某些键的状态。处理结果写入另一个保存点。原作业继续运行时，后续更新不会自动合并到新保存点中。

例如，账户算子为每个账户分别保存余额、交易历史和明细。要修正一笔交易，可以只改写指定账户的三份状态，保留同一算子的其他账户以及其他算子下的同名状态。若只需查询运行中的单个键，请参阅[可查询状态](../ops/state/queryable_state.md)。

### 快速入门

下面四个示例共用一个工作目录。每个片段可放入返回 `rh_common_error::Result<()>` 的 Rust 函数中，末尾补上 `Ok(())`。请为 `original` 和 `rewritten` 选用两个尚无保存点的目录。

| 步骤 | 输入与预期结果 |
| --- | --- |
| 1. [初始化三个账户](#从有限输入初始化状态) | 将账户 `1`、`2`、`3` 的余额、交易历史及明细写到 `original`。 |
| 2. [读取余额](#键控状态keyed-state) | 打开 `original`，按账户编号排序后得到 `[(1, 101), (2, 102), (3, 103)]`。 |
| 3. [按 UID 改写状态](#按算子-uid-改写或清洗指定键) | 修正账户 `1`，保留账户 `2`，删除账户 `3`，写到 `rewritten`。 |
| 4. [从新保存点恢复](#从改写后的保存点恢复) | 用 `rewritten` 的句柄创建后端，核对前两个账户的三项状态，并确认账户 `3` 已清空。 |

## 核心抽象

保存点按 `OperatorID` 组织算子状态。每个算子的 [`OperatorState`](../../crates/flink-state-processing-api/src/api/runtime/savepoint_metadata_v2.rs) 是从 `SubtaskIndex` 到 `OperatorSubtaskState` 的映射。子任务通过句柄引用键控状态和算子状态。

| 入口 | 用途 |
| --- | --- |
| [`OperatorIdentifier`](../../crates/flink-state-processing-api/src/api/operator_identifier.rs) | 用作业中的 UID 或已有的算子 ID 定位算子。 |
| [`SavepointReader`](../../crates/flink-state-processing-api/src/api/savepoint_reader.rs) | 加载元数据，按需恢复并遍历托管状态。 |
| [`SavepointWriter`](../../crates/flink-state-processing-api/src/api/savepoint_writer.rs) | 新建保存点，或在已有保存点的基础上添加、移除、重命名算子和改写键控状态。 |
| [`OperatorTransformation`](../../crates/flink-state-processing-api/src/api/operator_transformation.rs) | 从有限输入构建一次性的 [`StateBootstrapTransformation`](../../crates/flink-state-processing-api/src/api/state_bootstrap_transformation.rs)，由写入器执行。 |

### 使用 OperatorIdentifier 标识算子

已知原作业的 UID 时，使用 `OperatorIdentifier::for_uid`。如果只知道保存点中的 32 位十六进制算子 ID，使用 `for_uid_hash`。下例中的两个标识指向同一算子。

```rust
use flink_state_processing_api::OperatorIdentifier;

let uid = OperatorIdentifier::for_uid("heap-accounts");
let hash = OperatorIdentifier::for_uid_hash(uid.get_operator_id().to_string())?;
assert_eq!(uid, hash);
```

`for_uid` 对 UID 的 UTF-8 字节计算 [MurmurHash3 x64 128](../../crates/flink-state-processing-api/src/api/runtime/operator_id_generator.rs)。将已有哈希文本传给它会再次计算哈希。`for_uid_hash` 接受大小写十六进制数字，长度或格式不符时返回 `ErrorCode::Config`。只有由 UID 构造的标识才保留 `get_uid()` 可读的原始字符串。

## 读取保存点

`SavepointReader::read` 接收本地保存点**目录**或绝对 `file:///` URI。[加载器](../../crates/flink-state-processing-api/src/api/runtime/savepoint_loader.rs)先校验 `_metadata` 的 CRC32 和保存点类型。实际读取某类状态时才恢复相应数据。

如果没有原作业的 UID，可以先列出保存点中的算子 ID 和子任务数，再把选定的 ID 传给 `OperatorIdentifier::for_uid_hash`。原始 UID 字符串无法从 ID 反推。

```rust
use flink_state_processing_api::SavepointReader;

let reader = SavepointReader::read("original")?;
for (id, subtasks) in reader.metadata().get_existing_operators() {
    println!("{id}  {}", subtasks.len());
}
```

需要检查某个算子的原始状态句柄时，使用 `reader.get_operator_state(&uid)?`。下文的读取方法只遍历托管状态。

> **最大并行度**　保存点元数据没有单独记录全局最大并行度。加载时，`metadata().get_max_parallelism()` 根据已保存的最大键组编号和子任务索引推算，空保存点返回 `1`。不同算子可以有不同的最大并行度。恢复单个算子时，请核对该算子的原始设置，尤其是只保留部分键组的快照。

### 键控状态（Keyed State）

`read_keyed_state` 先按键组、再按组内序列化键的字节顺序遍历。每个键调用一次 [`KeyedStateReaderFunction::read_key`](../../crates/flink-state-processing-api/src/api/functions/keyed_state_reader_function.rs)，也可以传入闭包。回调接收键字节、只读的 `KeyedStateContext` 和输出向量，可以为该键产生零条或多条记录。

下面的片段读取账户余额。示例中的键、命名空间和余额都使用 `IntSerializer`。如果还没有输入保存点，可以先运行下文的[初始化示例](#从有限输入初始化状态)。

```rust
use flink_core::{IntSerializer, Serializer};
use flink_state::storage::{deserialize, StateData};
use flink_state_processing_api::{KeyedStateContext, OperatorIdentifier, SavepointReader};
use std::sync::Arc;

let int: Serializer<i32> = Arc::new(IntSerializer);
let uid = OperatorIdentifier::for_uid("heap-accounts");
let reader = SavepointReader::read("original")?;
let mut balances = reader.read_keyed_state(
    &uid,
    |key: &[u8], ctx: &KeyedStateContext, out: &mut Vec<(i32, i32)>| {
        if let Some(StateData::Scalar(Some(value))) = ctx.get("balance", &0i32.to_be_bytes()) {
            out.push((deserialize(&int, key)?, deserialize(&int, value)?));
        }
        Ok(())
    },
)?;
balances.sort_unstable();
assert_eq!(balances, [(1, 101), (2, 102), (3, 103)]);
```

`ctx.key_group` 是当前键组。`ctx.entries` 包含该键在各命名空间中的 `KeyedStateEntry`，每项记录名称、命名空间字节、状态种类和数据。用 `ctx.get(name, namespace)` 精确选取一项。示例中的 `0i32.to_be_bytes()` 是 `IntSerializer` 写入整数命名空间 `0` 时的编码。

| 键控状态 | 从 `StateData` 取得的内容 |
| --- | --- |
| `ValueState` | `Scalar(Some(bytes))` 中的值字节。 |
| `ListState` | `List` 中依次保存的元素字节，保留重复元素。 |
| `MapState` | `Map` 中每个映射键和值各自的序列化字节。 |
| `ReducingState`、`AggregatingState` | 标量中保存的累加值或累加器。需要使用相应的序列化器解码。 |

### 算子状态与广播状态（Operator State 和 Broadcast State）

对托管算子状态，直接传入与作业一致的状态描述符。[输入格式](../../crates/flink-state-processing-api/src/api/input/operator_state_input_format.rs)按子任务索引依次选择指定名称的分区，并检查分配模式。

| 方法 | 描述符 | 结果 |
| --- | --- | --- |
| `read_list_state(&uid, &list)` | `ListStateDescriptor<T>` | 按子任务、句柄和分区顺序收集 `SplitDistribute` 列表，返回 `Vec<T>`。 |
| `read_union_state(&uid, &union)` | `ListStateDescriptor<T>` | 合并 `Union` 列表，保留各分区中的重复元素。 |
| `read_broadcast_state(&uid, &rules)` | `MapStateDescriptor<K, V>` | 将 `Broadcast` 分区恢复为一张映射表，以 `Vec<(K, V)>` 返回，每个广播键只出现一次。 |

下面用两个算子演示三种读取方法。源算子将分区偏移量写入普通列表，将分区编号写入 Union 列表。规则算子把同一个广播键 `1` 的值从 `2` 更新为 `5`。示例使用独立目录 `reference-data`，可单独运行。

```rust
use flink_core::{IntSerializer, ListStateDescriptor, MapStateDescriptor, Serializer};
use flink_state_processing_api::{
    BroadcastStateBootstrapContext, OperatorIdentifier, OperatorTransformation,
    SavepointReader, SavepointWriter, StateBootstrapContext,
};
use std::sync::Arc;

let int: Serializer<i32> = Arc::new(IntSerializer);
let source = OperatorIdentifier::for_uid("source");
let broadcast = OperatorIdentifier::for_uid("rules");
let offsets = ListStateDescriptor::new("offsets", int.clone());
let partitions = ListStateDescriptor::new("partitions", int.clone());
let rules = MapStateDescriptor::new("rules", int.clone(), int);
let input = OperatorTransformation::bootstrap_with([(0, 120), (1, 80)])
    .transform(|(id, offset), ctx: &mut StateBootstrapContext<'_>| {
        ctx.get_list_state(&offsets)?.add(offset)?;
        ctx.get_union_list_state(&partitions)?.add(id)
    });
let updates = OperatorTransformation::bootstrap_with([(1, 2), (3, 4), (1, 5)])
    .transform_broadcast(|(key, value), ctx: &mut BroadcastStateBootstrapContext<'_>| {
        ctx.get_broadcast_state(&rules)?.put(key, value)
    });
SavepointWriter::new_savepoint(8)?
    .with_bootstrap(&source, input)?
    .with_bootstrap(&broadcast, updates)?
    .write("reference-data")?;

let reader = SavepointReader::read("reference-data")?;
assert_eq!(reader.read_list_state(&source, &offsets)?, [120, 80]);
assert_eq!(reader.read_union_state(&source, &partitions)?, [0, 1]);
assert_eq!(reader.read_broadcast_state(&broadcast, &rules)?, [(1, 5), (3, 4)]);
```

[跨子任务读取测试](../../crates/flink-state-processing-api/tests/savepoints.rs)还展示了重复项的处理。两个子任务分别保存 Union 列表 `[4, 5]` 和 `[4, 6]` 时，读取结果为 `[4, 5, 4, 6]`。两个子任务都保存的广播项 `(7, 8)` 只返回一次。

算子不存在或分配模式不匹配时，读取返回错误。算子存在但未注册指定的列表或广播状态时，结果为空。键控 `ListState` 和 `MapState` 仍需通过 `read_keyed_state` 读取。

## 写入保存点

根据输入选择 `SavepointWriter` 的创建方式。

| 输入 | 创建方式 | 保存点标识 |
| --- | --- | --- |
| 有限记录或各子任务的快照 | `SavepointWriter::new_savepoint(max_parallelism)`，最大并行度为 `1..=32768` | 生成新的作业 ID，检查点 ID 和时间戳为 `0`。 |
| 已有保存点 | `SavepointWriter::from_existing_savepoint(path)` | 保留原作业 ID、检查点 ID、开始和完成时间戳。 |

两种写入器都能添加算子。已有各子任务快照时，用 `with_operator(&uid, state)` 直接加入 `OperatorState`，保留原键组分配。需要从记录生成快照时，用 `with_bootstrap`。这两个方法都要求算子 ID 尚未被占用。要修改一个已有算子中的少量键，请使用[键控状态改写](#按算子-uid-改写或清洗指定键)。

### 从有限输入初始化状态

离线初始化（Bootstrap）从一组有限记录创建算子状态。`OperatorTransformation::bootstrap_with(input)` 接收实现了 `IntoIterator` 的输入，返回 `OneInputStateTransformation`。可以在选择键之前调用 `set_max_parallelism` 覆盖该算子的默认最大并行度。以下三种转换都产生 `StateBootstrapTransformation`。

| 调用方式 | 回调 | 可写状态 |
| --- | --- | --- |
| `transform` | `StateBootstrapFunction` | 通过 `get_list_state` 和 `get_union_list_state` 写入普通列表和 Union 列表。 |
| `transform_broadcast` | `BroadcastStateBootstrapFunction` | 通过 `get_broadcast_state` 写入广播映射。 |
| `key_by(selector, serializer).transform(...)` | `KeyedStateBootstrapFunction` | 通过 `keyed_state()` 访问当前键的状态，也可通过 `operator_state()` 写入算子状态。 |

下面为三个账户初始化余额、交易历史和明细。例如，账户 `1` 的两笔交易分别为 `100` 和 `1`，余额为 `101`。输出目录 `original` 中不能已有 `_metadata`。

```rust
use flink_core::{
    IntSerializer, ListStateDescriptor, MapStateDescriptor, Serializer, ValueStateDescriptor,
};
use flink_state::KeyedStateBackend;
use flink_state_processing_api::{
    KeyedStateBootstrapContext, OperatorIdentifier, OperatorTransformation, SavepointWriter,
};
use std::sync::Arc;

let int: Serializer<i32> = Arc::new(IntSerializer);
let uid = OperatorIdentifier::for_uid("heap-accounts");
let balance = ValueStateDescriptor::new("balance", int.clone());
let history = ListStateDescriptor::new("history", int.clone());
let items = MapStateDescriptor::new("items", int.clone(), int.clone());
let initial = OperatorTransformation::bootstrap_with([1_i32, 2, 3])
    .key_by(|&key| key, int.clone())
    .transform(|key: i32, ctx: &mut KeyedStateBootstrapContext<'_, i32>| {
        let backend = ctx.keyed_state();
        backend.get_value_state(0, int.clone(), &balance)?.update(100 + key)?;
        backend.get_list_state(0, int.clone(), &history)?.update(vec![100, key])?;
        backend.get_map_state(0, int.clone(), &items)?.put_all(vec![(10, 100), (20, key)])
    });
SavepointWriter::new_savepoint(8)?
    .with_bootstrap(&uid, initial)?
    .write("original")?;
```

`with_bootstrap` 先检查算子 ID 是否重复，再由本地 [`BootstrapStreamTask`](../../crates/flink-state-processing-api/src/api/output/bootstrap_stream_task.rs) 消费输入。键控任务在调用 `process_element` 之前设置当前键，用 `HashMapStateBackend` 生成全量快照。结果属于子任务 `0`，覆盖全部键组。本例的键组范围是 `0–7`，恢复时可以重新分配。

如需在处理记录前初始化状态，或在结束时写入汇总值，可以实现相应的 Trait。普通闭包只提供 `process_element`。

- [算子状态](../../crates/flink-state-processing-api/src/api/functions/state_bootstrap_function.rs)按 `initialize_state`、逐条 `process_element`、`snapshot_state` 的顺序执行。输入为空时仍调用初始化和快照方法。
- [键控状态](../../crates/flink-state-processing-api/src/api/functions/keyed_state_bootstrap_function.rs)在 `open` 成功后逐条处理记录并生成快照，最后调用 `close`。同一键出现多次时可读取前面记录写入的值。即使处理记录或生成快照失败，也会调用 `close`。
- [广播状态](../../crates/flink-state-processing-api/src/api/functions/broadcast_state_bootstrap_function.rs)按输入顺序逐条更新同一份映射。

`with_bootstrap` 成功后，可通过 `writer.metadata().get_new_operators()` 检查新增的算子，再调用 `write` 发布保存点。若回调失败，写入器不会添加该算子。再次尝试时需重新构造 `StateBootstrapTransformation`。

通过 [`timer_service()`](../../crates/flink-state-processing-api/src/api/output/operators/lazy_timer_service.rs) 可登记和删除事件时间及处理时间定时器。待触发的定时器保存在单独的 Union 算子状态中，离线执行期间不会触发。

### 按算子 UID 改写或清洗指定键

`rewrite_keyed_state` 遍历指定算子的全部托管键控状态。写入器用传入的键序列化器解码每个键，检查重新编码后的字节和键组是否与快照一致，再调用回调。下面修正账户 `1`，删除账户 `3` 的全部托管键控状态，保留账户 `2`。

```rust
use flink_core::{
    IntSerializer, ListStateDescriptor, MapStateDescriptor, Serializer, ValueStateDescriptor,
};
use flink_state_processing_api::{KeyedStateAction, OperatorIdentifier, SavepointWriter};
use std::sync::Arc;

let int: Serializer<i32> = Arc::new(IntSerializer);
let uid = OperatorIdentifier::for_uid("heap-accounts");
let balance = ValueStateDescriptor::new("balance", int.clone());
let history = ListStateDescriptor::new("history", int.clone());
let items = MapStateDescriptor::new("items", int.clone(), int.clone());
let ns = 0i32.to_be_bytes();
SavepointWriter::from_existing_savepoint("original")?
    .rewrite_keyed_state(&uid, int, |&key, ctx| {
        match key {
            1 => {
                ctx.set_value(&ns, &balance, 75)?;
                ctx.set_list(&ns, &history, [50, 25])?;
                ctx.set_map(&ns, &items, [(10, 50), (30, 25)])?;
            }
            3 => return Ok(KeyedStateAction::Delete),
            _ => {}
        }
        Ok(KeyedStateAction::Keep)
    })?
    .write("rewritten")?;
```

`set_value`、`set_list` 和 `set_map` 在当前键下新增或替换指定名称和命名空间的整个状态。例如，账户 `1` 的明细不再包含映射键 `20`。写出时会省略空值、空列表和空映射。一个算子中保留下来的同名键控状态必须具有相同的 `StateKind`，即使它们属于不同的键或命名空间。

### 选择清洗范围

账户编号是外层键，商品编号是 `items` 内部的映射键。若只需从账户 `1` 删除商品 `20`，可用以下代码替换上例的整个 `match key { ... }`，保留末尾的 `Ok(KeyedStateAction::Keep)`。这样只删除对应的映射项，其他账户（包括账户 `3`）保持不变。若已运行上例，请另选输出目录。

```rust
if key == 1 {
    if let Some(items) = ctx.get_mut("items", &ns) {
        items.map()?.remove(20_i32.to_be_bytes().as_slice());
    }
}
```

若要清除一项完整的状态，或将整个账户迁移到新键，可按下表选择操作。`clear_state` 的[完整示例](../ops/state/savepoints.md#清除指定键的一项状态)还会回读新保存点，区分缺失的余额和缺失的账户。

| 操作 | 影响范围 |
| --- | --- |
| `ctx.clear_state("balance", &ns)` 后返回 `Keep` | 只清除当前命名空间的余额，保留交易历史、明细及其他命名空间。 |
| `KeyedStateAction::Keep` | 将编辑结果保存在原键下。对无需修改的键直接返回此值。 |
| `KeyedStateAction::Delete` | 丢弃当前键下所有名称和命名空间的托管键控状态。 |
| `KeyedStateAction::MoveTo(new_key)` | 按新键重新计算键组，将该键剩余状态一起迁移，可跨子任务。 |

[改写操作](../../crates/flink-state-processing-api/src/api/keyed_state_transformation.rs)同时应用所有键的移动，允许交换两个键。若多个非空键落到同一目标键、目标键组缺失、序列化结果与原键不符或回调返回错误，写入器仍保留本次改写前的状态。回调对外部系统产生的写入不在这一保证范围内。

> **改写范围**　回调只访问已有键。若算子没有托管键控状态，回调不会执行。原始状态、算子状态和通道状态保持不变，存储在算子状态中的定时器也不会随键迁移或删除。

### 移除或重命名算子

`remove_operator(&uid)` 会移除整个算子。若要更换 UID，可调用 `change_operator_identifier(&old, &new)`。所有重命名在 `write` 时一起生效，此前仍使用原标识访问和改写状态。两个算子可以互换标识，最终 ID 冲突时写出失败。

## 状态后端与快照句柄

[键控状态输入格式](../../crates/flink-state-processing-api/src/api/input/keyed_state_input_format.rs)支持内联数据和本地文件。它会校验全量快照的版本、校验和、键组范围和偏移量。对于增量句柄，先在临时目录中由对应后端重放清单及数据文件，再取得全量快照。

| [状态后端](../ops/state/state_backends.md) | 可读取的托管键控状态句柄 |
| --- | --- |
| HashMap | `KeyGroupsStateHandle`，全量 `FKGS` 版本 1。 |
| RocksDB | 全量 `FKGS`，或清单标记为 `RKM1` 的 `IncrementalRemoteKeyedStateHandle`。 |
| ForSt | 全量 `FKGS`，或清单标记为 `FSC1` 的 `IncrementalRemoteKeyedStateHandle`。 |
| Spillable | 全量 `FKGS`，包含快照时已溢写到磁盘的条目。 |

RocksDB 和 ForSt 以保存点类型创建快照时会生成全量句柄。若已有保存点封装了增量检查点句柄，读取时仍需能访问所引用的共享和私有文件。调整并行度后多个子任务引用同一增量清单时，只重放一次，再按各子任务的键组范围取交集。

**改写后的托管键控状态统一写为独立的全量 `FKGS` 句柄**，沿用原有的子任务和键组分配。即使回调对所有键都返回 `Keep`，指定算子的增量句柄也会转换为全量句柄。若只需更换算子 UID，直接调用 `change_operator_identifier` 即可保留原句柄格式。

## 从改写后的保存点恢复

1. [创建保存点](../ops/state/savepoints.md#触发保存点)并记录实际目录，或使用上面的初始化示例。核对目标算子 ID、键组数、状态名称、命名空间和序列化器。
2. 将改写结果写到独立目录。`write("rewritten")` 先复制仍需引用的外部状态文件，再[原子发布元数据](../../crates/flink-state-processing-api/src/api/output/savepoint_output_format.rs)。目标已有 `_metadata` 时写出失败。
3. 使用 `SavepointReader::read("rewritten")` 打开新保存点，再调用 `read_keyed_state` [读取余额](#键控状态keyed-state)。按键排序后应得到 `[(1, 75), (2, 102)]`。保留源目录，直至确认新保存点能恢复。
4. 从 `get_operator_state(&uid)` 取得各子任务的 `managed_keyed_state`，填入 `KeyedBackendParameters` 的 `restore_handles` 字段。如需调整并行度，先[重新分配键组](../ops/state/savepoints.md#指定目标并行度)。保持该算子原有的最大并行度。
5. 用原描述符打开状态，逐键核对结果。以下代码用子任务 `0` 的句柄创建新的 HashMap 后端，分别检查已修正、未改动和已删除的账户。

```rust
use flink_core::{
    IntSerializer, KeyGroupRange, ListStateDescriptor, MapStateDescriptor, Serializer,
    SubtaskIndex, ValueStateDescriptor,
};
use flink_state::{
    HashMapStateBackend, KeyedBackendParameters, KeyedStateBackend, MemoryManager, StateBackend,
};
use flink_state_processing_api::{OperatorIdentifier, SavepointReader};
use std::sync::Arc;

let uid = OperatorIdentifier::for_uid("heap-accounts");
let saved = SavepointReader::read("rewritten")?;
let subtasks = saved.get_operator_state(&uid)?;
let int: Serializer<i32> = Arc::new(IntSerializer);
let params = KeyedBackendParameters {
    operator_id: uid.get_operator_id(),
    max_parallelism: 8,
    key_group_range: KeyGroupRange::new(0, 7)?,
    key_serializer: int.clone(),
    memory_manager: Arc::new(MemoryManager::new(4096)),
    restore_handles: subtasks[&SubtaskIndex(0)].managed_keyed_state.clone(),
};
let mut backend = HashMapStateBackend::default().create_keyed_state_backend(params)?;
let balance_desc = ValueStateDescriptor::new("balance", int.clone());
let history_desc = ListStateDescriptor::new("history", int.clone());
let items_desc = MapStateDescriptor::new("items", int.clone(), int.clone());
let balance = backend.get_value_state(0, int.clone(), &balance_desc)?;
let history = backend.get_list_state(0, int.clone(), &history_desc)?;
let items = backend.get_map_state(0, int, &items_desc)?;

backend.set_current_key(1)?;
assert_eq!(balance.value()?, Some(75));
assert_eq!(history.get()?, [50, 25]);
assert_eq!(items.entries()?, [(10, 50), (30, 25)]);
backend.set_current_key(2)?;
assert_eq!(balance.value()?, Some(102));
assert_eq!(history.get()?, [100, 2]);
assert_eq!(items.entries()?, [(10, 100), (20, 2)]);
backend.set_current_key(3)?;
assert_eq!(balance.value()?, None);
assert!(history.get()?.is_empty() && items.is_empty()?);
backend.dispose()?;
```

[端到端测试](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs)分别改写 HashMap 和 RocksDB 算子，核对另一算子的同名键未变，再用两个后端分别恢复新句柄。通过 [CLI 提交作业恢复](../deployment/cli.md#从保存点恢复)时，还须满足会话执行器对源算子和状态布局的要求。上面的账户示例直接使用状态后端，无需启动集群。

## 限制与测试

- 当前 API 同步处理 Rust-Flink 本地保存点。普通 `chk-<id>` 检查点目录会被拒绝，不能直接读取远端 URI 或 Apache Flink JVM 保存点。
- 读取和改写需要在本地恢复所选算子的状态，并在内存中保存结果。处理大快照前，请为全量数据和增量重放预留内存及临时磁盘空间。
- [M12 单 crate 验收](../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)结果为 `24/24 passed`。测试包括 [UID 与哈希](../../crates/flink-state-processing-api/src/api/operator_identifier.rs)、[保存点读写](../../crates/flink-state-processing-api/tests/savepoints.rs)、[Bootstrap](../../crates/flink-state-processing-api/tests/bootstrap.rs) 和[四种后端的改写与恢复](../../crates/flink-state-processing-api/tests/rewrite.rs)。
