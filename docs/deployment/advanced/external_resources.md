# 外部资源框架（External Resource Framework）

## 概述

外部资源框架用于发现 TaskManager 所在主机上的 GPU 等设备，按任务槽（Slot）预留设备，并让算子读取分配给自己的设备信息。[`flink-external-resources`](../../../crates/flink-external-resources/src/lib.rs) 提供通用驱动接口、内置 GPU 驱动和每个 TaskManager 独立的资源注册表。

例如，一台 TaskManager 有两个任务槽，驱动发现两块 GPU。第一个任务槽申请一块后，第二个任务槽最多还能申请一块。若第二个任务槽申请两块，该请求会整体失败，已分配给第一个任务槽的设备保持不变。

可以直接用[模拟发现结果的示例](#设置配额并向算子提供句柄)试用分配流程，无需安装 GPU。接入实际设备时，先[配置发现脚本](#配置发现脚本)，再为每台 TaskManager [注册驱动](#注册驱动)。

## 核心接口

| 接口 | 职责 |
| --- | --- |
| [`ExternalResourceInfo`](../../../crates/flink-external-resources/src/api/common/externalresource/external_resource_info.rs) | 描述单个设备。`index()` 返回同类资源内的设备标识，`properties()`、`get_keys()` 和 `get_property(key)` 提供只读属性。`ResourceHandle` 是 `Arc<dyn ExternalResourceInfo>` 的别名。 |
| [`ExternalResourceDriver`](../../../crates/flink-external-resources/src/api/common/externalresource/external_resource_driver.rs) | 通过 `retrieve_resource_info(amount)` 发现指定类型的设备，返回 `Result<Vec<ResourceHandle>>`。请求数量是正的 `i64`，可以返回少于请求数的设备。 |
| [`ExternalResourceDriverFactory`](../../../crates/flink-external-resources/src/api/common/externalresource/external_resource_driver_factory.rs) | 通过 `create_external_resource_driver(&config)` 从 `Configuration` 构造驱动，返回 `Result<Box<dyn ExternalResourceDriver>>`。 |

实现其他资源类型时，驱动应为每个设备提供非空、唯一的标识。不同资源类型可以使用相同标识，例如 GPU 和 FPGA 都可以有一个设备 `0`。

## 使用 GPU 资源

### 配置发现脚本

[`GpuDriverFactory`](../../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver_factory.rs) 调用 `GpuDriver::new` 创建驱动。[`GpuDriverOptions`](../../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver_options.rs) 分别读取脚本路径和附加参数。每一项都优先使用短键，短键缺失时才读取完整键。

| 短键 | 完整键名 | 默认值 |
| --- | --- | --- |
| `discovery-script.path` | `external-resource.gpu.param.discovery-script.path` | `plugins/external-resource-gpu/nvidia-gpu-discovery.sh` |
| `discovery-script.args` | `external-resource.gpu.param.discovery-script.args` | 无附加参数 |

相对路径从 `FLINK_HOME` 解析，未设置时使用进程当前目录。请确保脚本已部署到执行发现操作的主机，且在 Unix 上可执行。Rust-Flink 发行包默认不包含该脚本。使用工作区中的 [NVIDIA 发现脚本](../../../tools/flink-2.0.0/plugins/external-resource-gpu/nvidia-gpu-discovery.sh)时，请将 [`gpu-discovery-common.sh`](../../../tools/flink-2.0.0/plugins/external-resource-gpu/gpu-discovery-common.sh) 放在同一目录，并确保能运行 `nvidia-smi`。完整 TOML 示例见[外部资源与 GPU 发现](../config.md#外部资源与-gpu-发现)。

### 发现设备

`GpuDriver::new` 只解析配置并检查脚本文件。路径不存在或无法访问时返回 `ErrorCode::Io`，路径指向目录或 Unix 文件没有执行位时返回 `ErrorCode::Config`。

注册表调用 `retrieve_resource_info(amount)` 时，[`GpuDriver`](../../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver.rs) 直接执行脚本，传入的第一个参数是请求数量，随后是按空白字符拆分的附加参数。参数中的引号不会将多个单词合并为一个参数。

例如，[Unix 集成测试](../../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs)请求发现 `3` 块设备，并将 `discovery-script.args` 设为 `GPU-b`。测试脚本检查参数次序，再输出模拟的设备标识。

```sh
#!/bin/sh
[ "$1" = 3 ] && [ "$2" = "GPU-b" ] || exit 1
printf ' 7,7, %s \n99\n' "$2"
```

脚本应在标准输出的**第一行**写出用逗号分隔的设备标识。若需要记录诊断信息，请写到标准错误，以免占用首行。上例的标准输出如下。

```text
 7,7, GPU-b
99
```

请求数量为 `3` 时，结果依次为 `7` 和 `GPU-b`。驱动去除字段两端的空白、忽略空字段、按首次出现的顺序去重，最多返回请求的数量。第二行的 `99` 不计入容量。[`GpuInfo`](../../../crates/flink-external-resources/src/externalresource/gpu/gpu_info.rs) 只提供 `index` 属性，可以是数字字符串或 GPU UUID 等标识。

- 脚本成功退出但返回的设备不足时，按实际发现数注册。空输出对应零个可用设备。
- 首行超过 1 MiB，或标识内部含空白、控制字符时，驱动返回 `ErrorCode::Serialization`。
- 启动脚本失败、脚本非零退出或超过 10 秒仍未完成时，发现失败并返回 `ErrorCode::Io`。

> **设备不足时的行为**　随附的 NVIDIA 脚本发现设备不足时会以非零状态退出，导致注册失败。只有脚本以成功状态退出，驱动才会采用首行返回的实际数量。

## 为 TaskManager 的任务槽分配资源

对照 Apache Flink 的 `ExternalResourceUtils` 时，请参阅 Rust 的 [`external_resource_utils` 模块](../../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs)。[模块公开的类型](../../../crates/flink-external-resources/src/runtime/externalresource/mod.rs)是 `ExternalResourceRegistry`。应用为每个 TaskManager 创建一个注册表，并将 [ResourceManager 返回的 `SlotAssignment`](../../../crates/flink-runtime-control/src/distributed.rs) 传给它。

任务槽数、发现数量和每个槽的配额分别指定。下表沿用上面的发现结果。

| 参数 | 含义 | 本例 |
| --- | --- | --- |
| `ExternalResourceRegistry::new` 的 `num_slots` | TaskManager 的任务槽数，决定可用的槽索引范围。 | `2`，索引为 `0` 和 `1`。 |
| `register_driver` 的 `amount` | 本次发现最多请求的设备数。注册表用返回的实际数量作为容量。 | 请求 `3`，注册 `2`。 |
| `allocate_slot` 的 `quotas` | 本次 Slot 分配要预留的各类设备数。 | 每个槽申请 `1` 块 GPU。 |

### 注册驱动

假定 `worker` 是 `DistributedClusterClient::list_task_executors` 返回的一个已注册执行器，`flink.toml` 包含[发现脚本配置](../config.md#外部资源与-gpu-发现)。以下代码用该执行器的资源 ID 和任务槽数创建注册表，并请求发现两块 GPU。

```rust
use flink_external_resources::{
    ExternalResourceDriverFactory, ExternalResourceRegistry, GpuDriverFactory,
};
use rh_common_config::Configuration;

let config = Configuration::load_toml("flink.toml")?;
let driver = GpuDriverFactory.create_external_resource_driver(&config)?;
let mut registry = ExternalResourceRegistry::new(worker.resource_id.clone(), worker.num_slots)?;
let discovered = registry.register_driver("gpu", driver.as_ref(), 2)?;
assert_eq!(registry.available_count("gpu"), Some(discovered));
```

创建注册表时，`resource_id` 不能为空，`num_slots` 必须大于零。这里使用执行器的槽总数 `num_slots`。`free_slots` 会随分配变化，无法用来判断槽索引是否越界。

每种资源在同一注册表中只能注册一次。`register_driver` 要求资源名非空、`amount` 大于零。若自定义驱动返回的数量超过请求数，或返回空标识、重复标识，注册失败，不会发布部分结果。`available_count` 返回 `None` 表示未注册，`Some(0)` 表示已注册但没有空闲设备。后续分配和释放只更新注册表，不会再次执行发现脚本。

### 设置配额并向算子提供句柄

在收到任务槽分配后，调用 `allocate_slot(&slot, &quotas)`。配额类型为 `BTreeMap<String, usize>`，每个条目指定一种资源及其正整数数量。注册表在同一个写锁内先检查全部配额，再按发现顺序取出设备。因此多个任务槽并发申请时，同一设备只能分给其中一个任务槽。

下面的示例使用 `GpuDriver::from_discovery_output` 模拟发现结果，无需 GPU。第一个槽取得设备 `7`，第二个槽申请两块 GPU 被拒绝，改为申请一块后取得 `GPU-b`。实际接入时，使用 ResourceManager 下发的 `SlotAssignment`，只将 `provider_for_slot` 返回的 `SlotResourceProvider` 传给算子。

```rust
use flink_core::{AllocationID, ResourceID};
use flink_datastream::ExecutionEnvironment;
use flink_external_resources::{
    ExternalResourceInfoProvider, ExternalResourceRegistry, GpuDriver, GpuInfo,
};
use flink_runtime_control::SlotAssignment;
use rh_common_error::ErrorCode;
use std::collections::BTreeMap;

let slot = SlotAssignment {
    resource_id: ResourceID::new("tm-1"),
    slot_index: 0,
    allocation_id: AllocationID::new(),
    rpc_address: "local".into(),
};
let second = SlotAssignment {
    slot_index: 1,
    allocation_id: AllocationID::new(),
    ..slot.clone()
};
let mut registry = ExternalResourceRegistry::new(slot.resource_id.clone(), 2)?;
let driver = GpuDriver::from_discovery_output("7,7,GPU-b");
assert_eq!(registry.register_driver("gpu", &driver, 3)?, 2);

let quotas = BTreeMap::from([("gpu".into(), 1)]);
registry.allocate_slot(&slot, &quotas)?;
let provider = registry.provider_for_slot(&slot)?;
let assigned = provider.clone();
let devices = ExecutionEnvironment::new()
    .from_collection(["gpu"])
    .map(move |name| assigned.get_external_resource_infos(name))
    .collect()?
    .pop()
    .expect("输入中有一条资源查询记录")?;
assert_eq!(devices.len(), 1);
assert_eq!(devices[0].get_property(GpuInfo::PROPERTY_KEY_INDEX), Some("7"));
assert_eq!(registry.available_count("gpu"), Some(1));

let over = BTreeMap::from([("gpu".into(), 2)]);
let error = registry.allocate_slot(&second, &over).unwrap_err();
assert_eq!(error.code(), ErrorCode::State);
assert!(registry.provider_for_slot(&second).is_err());
assert_eq!(registry.available_count("gpu"), Some(1));

registry.allocate_slot(&second, &quotas)?;
let other = registry.provider_for_slot(&second)?;
assert_eq!(other.get_external_resource_infos("gpu")?[0].index(), "GPU-b");
assert_eq!(registry.available_count("gpu"), Some(0));

registry.release_slot(&slot)?;
assert_eq!(registry.available_count("gpu"), Some(1));
let released = provider.get_external_resource_infos("gpu").unwrap_err();
assert_eq!(released.code(), ErrorCode::State);

// 模拟 ResourceManager 将槽 0 分给新任务。
let next = SlotAssignment { allocation_id: AllocationID::new(), ..slot.clone() };
registry.allocate_slot(&next, &quotas)?;
let current = registry.provider_for_slot(&next)?;
assert_eq!(current.get_external_resource_infos("gpu")?[0].index(), "7");
let stale = provider.get_external_resource_infos("gpu").unwrap_err();
assert_eq!(stale.code(), ErrorCode::Fencing);

registry.release_slot(&next)?;
registry.release_slot(&second)?;
assert_eq!(registry.available_count("gpu"), Some(2));
```

[`ExternalResourceInfoProvider::get_external_resource_infos`](../../../crates/flink-external-resources/src/runtime/externalresource/external_resource_info_provider.rs) 只返回本次分配下的设备句柄。查询未申请的资源类型时得到空向量。算子可用 `index()` 或 `get_property("index")` 取得设备标识，再交给实际使用 GPU 的代码。

示例中 `map` 算子只持有 `SlotResourceProvider` 的副本，无法在查询时指定其他槽。提供者对注册表持有弱引用。TaskManager 必须在任务运行期间保留注册表，否则查询会返回 `ErrorCode::State`。

### 超额申请与释放

| 场景 | 结果 |
| --- | --- |
| 某项配额为 `0` | 返回 `ErrorCode::Config`。无需该资源时，省略相应条目。 |
| 只剩一块 GPU，另一个任务槽申请两块 | 返回 `ErrorCode::State`。即使同一请求中的其他资源充足，也不会扣减任何资源或占用注册表中的任务槽。 |
| 资源未注册、槽索引越界或槽已分配 | 返回 `ErrorCode::State`。检查注册结果和任务槽索引。 |
| TaskManager 的资源 ID 不匹配，或同一分配 ID 已占用另一个槽 | 返回 `ErrorCode::Fencing`。检查是否使用当前执行器的有效分配。 |

外部资源申请失败时，ResourceManager 已经分配的槽仍由调用方持有。可以像示例中那样减少配额后重试，或者在集群侧归还该槽。若任务必须使用两块 GPU，请等到配额充足再申请。在成功预留之前，`provider_for_slot` 无法为这个槽创建提供者。

任务结束时，调用 `release_slot` 将设备放回可用队列尾部，再向 ResourceManager 归还任务槽。释放后，旧提供者再查询会得到 `ErrorCode::State`。同一槽被新的 `AllocationID` 复用后，旧提供者的查询和旧分配的释放请求都会得到 `ErrorCode::Fencing`。

## 限制与测试

注册表只管理单个 TaskManager 的设备配额和只读元数据。它不会自动探测其他进程的占用情况，也不负责操作系统级设备隔离。释放会使旧提供者失效，已经取得的 `Arc` 仍可读取原有设备信息。内置驱动为 GPU，测试中的 FPGA 驱动仅用于验证扩展接口。

[M12 单 crate 验收](../../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)结果为 `20/20 passed`，包括[驱动和发现脚本测试](../../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver.rs)、[多资源配额与并发分配测试](../../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs)及 [crate 示例](../../../crates/flink-external-resources/src/lib.rs)。[集成测试](../../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs)使用真实的 ResourceManager 任务槽分配和模拟 GPU 标识，验证算子读取、超额拒绝、释放及重新分配。
