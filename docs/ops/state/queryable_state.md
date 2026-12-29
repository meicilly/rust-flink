# 可查询状态（Queryable State）

## 概述

通过 [`flink-queryable-state`](../../../crates/flink-queryable-state/src/lib.rs)，外部应用可以用作业 ID、查询名称和键读取任务已发布的状态。例如，按账户 ID 查询商品总数及各商品的数量，无需先创建保存点。

查询返回一次读取的只读结果。要观察后续更新，请重新查询。需要遍历所有键、清洗状态或生成新的[保存点](./savepoints.md)时，请使用 [State Processor API](../../libs/state_processor_api.md)。

当前可以在任务侧注册 `ValueState` 和 `MapState`。外部应用只需知道代理地址、作业 ID、查询名称和数据的序列化方式。若状态按窗口等命名空间隔离，还需指定[命名空间的编码](#键和命名空间)。

## 架构

客户端连接代理，代理定位持有该键的状态服务。两个连接都使用 Tokio TCP。

```text
QueryableStateClient       KvStateClientProxyImpl             KvStateServerImpl
         |                          |                                 |
         |---- KvStateRequest ----->|                                 |
         |                          |---- KvStateInternalRequest ---->|
         |                          |<------- KvStateResponse --------|
         |<--- KvStateResponse -----|                                 |
```

1. **状态服务。** 任务在 [`KvStateRegistry`](../../../crates/flink-queryable-state/src/server/kv_state_registry.rs) 中按 `(JobID, 查询名称)` 注册状态，并用返回的 `KvStateID` 更新数据。[`KvStateServerImpl`](../../../crates/flink-queryable-state/src/server/kv_state_server_impl.rs) 接收按状态 ID 寻址的内部请求。
2. **客户端代理。** [`KvStateClientProxyImpl`](../../../crates/flink-queryable-state/src/client/proxy/kv_state_client_proxy_impl.rs) 为每次请求调用 `KvStateLocationOracle`。该回调根据作业 ID、查询名称和序列化的键返回 `KvStateLocation`，其中包含服务地址和状态 ID。代理将完整的键与命名空间转发给该服务。
3. **外部客户端。** [`QueryableStateClient`](../../../crates/flink-queryable-state/src/client/queryable_state_client.rs) 维护到代理的长连接，校验响应中的请求 ID，再按描述符解码状态。

应用需要在任务侧将状态写入注册表，并通过 `update_kv_state_location_oracle` 为代理提供路由。仅启动 TaskManager 或在作业中创建状态描述符不会自动发布状态。客户端应连接**代理地址**。状态服务端口只接受以 `KvStateID` 寻址的内部请求。

## 注册和查询状态

下面的示例在本机启动服务和代理。账户 `1` 的总数为 `4`，商品 `10` 和 `20` 的数量分别为 `1` 和 `3`。两个独立客户端并发读取总数和明细。随后，第一个客户端查询不存在的账户 `-1`，在同一条连接上再次读取账户 `1`。示例使用 `IntSerializer` 对应的四字节大端整数编码。

```rust
use flink_core::{IntSerializer, JobID, MapStateDescriptor, ValueStateDescriptor};
use flink_queryable_state::{
    KvStateClientProxyImpl, KvStateException, KvStateKey, KvStateLocation, KvStateRegistry,
    KvStateServerImpl, QueryableStateClient,
};
use std::{net::Ipv4Addr, sync::Arc};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let job = JobID::new();
    let registry = Arc::new(KvStateRegistry::default());
    let total = registry.register_value_state(job, "total")?;
    let items = registry.register_map_state(job, "items")?;
    let key = KvStateKey::new(1_i32.to_be_bytes().to_vec());
    registry.put_value(total, key.clone(), 4_i32.to_be_bytes().to_vec())?;
    for (sku, quantity) in [(10_i32, 1_i32), (20, 3)] {
        registry.put_map_entry(
            items, key.clone(), sku.to_be_bytes().to_vec(), quantity.to_be_bytes().to_vec(),
        )?;
    }

    let mut server = KvStateServerImpl::new(Ipv4Addr::LOCALHOST, [0], registry.clone());
    let server_address = server.start().await?;
    let mut proxy = KvStateClientProxyImpl::new(Ipv4Addr::LOCALHOST, [0]);
    proxy.update_kv_state_location_oracle(job, Some(Arc::new(move |job_id, name, _| {
        Some(KvStateLocation {
            server_address,
            kv_state_id: registry.kv_state_id(job_id, name).ok()?,
        })
    })));
    let address = proxy.start().await?;

    let mut first = QueryableStateClient::connect(address).await?;
    let mut second = QueryableStateClient::connect(address).await?;
    let value = ValueStateDescriptor::new("total", Arc::new(IntSerializer));
    let map = MapStateDescriptor::new("items", Arc::new(IntSerializer), Arc::new(IntSerializer));
    let (total_result, items_result) = tokio::join!(
        first.get_state(job, "total", &1, &IntSerializer, &value),
        second.get_state(job, "items", &1, &IntSerializer, &map),
    );
    let quantities = items_result?;
    assert_eq!(*total_result?.value(), 4);
    assert_eq!(quantities.entries().count(), 2);
    assert_eq!(quantities.get(&20), Some(&3));
    assert!(!quantities.contains(&30));

    let missing = first.get_state(job, "total", &-1, &IntSerializer, &value)
        .await.unwrap_err();
    assert!(matches!(
        missing.exception(),
        Some(KvStateException::UnknownKeyOrNamespace(_))
    ));
    let again = first.get_state(job, "total", &1, &IntSerializer, &value).await?;
    assert_eq!(*again.value(), 4);

    first.shutdown().await?;
    second.shutdown().await?;
    proxy.shutdown().await;
    server.shutdown().await;
    assert_eq!(proxy.server_address(), None);
    assert_eq!(server.server_address(), None);
    let _proxy_port = tokio::net::TcpListener::bind(address).await?;
    let _server_port = tokio::net::TcpListener::bind(server_address).await?;
    Ok(())
}
```

示例中两种查询的缺失结果不同。账户 `1` 存在，商品 `30` 不在它的映射中，因此 `quantities.contains(&30)` 返回 `false`。账户 `-1` 没有已发布的总数，查询会收到 `UnknownKeyOrNamespaceException`。第一个客户端随后仍能在原连接上读到账户 `1` 的总数。

示例末尾重新绑定两个地址，以验证代理和服务已经释放端口。应用正常停服时只需等待关闭操作完成。

### 更新和注销状态

同一个注册表中的查询名称在作业内必须唯一。不同作业可以使用相同名称。任务处理新记录时，使用注册时返回的 ID 更新状态。

| 操作 | 更新范围 |
| --- | --- |
| `put_value(total, key, bytes)` | 替换该键和命名空间下的值。 |
| `put_map_entry(items, key, map_key, bytes)` | 写入或替换一个映射项，同一外层键下的其他映射项保持不变。 |
| `unregister(job, name)` | 同时删除名称和状态实例。再次注册会分配新的 `KvStateID`。 |

要验证更新对查询结果的影响，可在上例的 `first.shutdown().await?` 之前插入以下代码。任务将商品 `20` 的数量改为 `5`，原视图仍返回 `3`。只有再次请求 `items` 才能读到新值。单独更新 `items` 不会重新计算 `total`。

```rust
server.registry().put_map_entry(
    items, key.clone(), 20_i32.to_be_bytes().to_vec(), 5_i32.to_be_bytes().to_vec(),
)?;
let latest = second.get_state(job, "items", &1, &IntSerializer, &map).await?;
assert_eq!(quantities.get(&20), Some(&3));
assert_eq!(latest.get(&20), Some(&5));
assert_eq!(latest.get(&10), Some(&1));
```

### 选择状态服务

重新注册后，请更新仍指向旧 ID 的路由。示例在每次请求时调用 `kv_state_id(job_id, name)`，因此会使用当前注册的 ID。若使用固定路由，注销后沿用旧 ID 会收到 `UnknownKvStateIdException`，即使同名状态已经重新注册。

示例只有一台状态服务，因此路由回调忽略键。[多台服务](../../../crates/flink-queryable-state/src/client/proxy/tests.rs)可按序列化键选择实例。`KvStateLocationOracle` 接收作业 ID、查询名称和外层键的字节，不接收命名空间或映射键。

用 `update_kv_state_location_oracle(job, Some(oracle))` 设置或替换回调，传入 `None` 移除回调。若设置了 `DEFAULT_JOB_ID` 的全局回调，代理优先使用它。即使全局回调返回 `None`，代理也不会再尝试作业专属回调。移除全局回调后，新请求才会使用作业专属回调。已开始的查询仍使用此前选中的回调。

## 客户端只读视图

`get_state(job_id, queryable_state_name, key, key_serializer, descriptor)` 查询空命名空间。第二个参数必须匹配注册时的查询名称。描述符的本地名称可以不同，但序列化方式必须与响应内容一致。[`ImmutableStateFactory`](../../../crates/flink-queryable-state/src/client/state/immutable_state.rs) 根据描述符创建只读视图。

| 描述符 | 返回视图 | 读取方式 |
| --- | --- | --- |
| `ValueStateDescriptor` | `ImmutableValueState` | `value()` 返回值的共享引用。 |
| `MapStateDescriptor` | `ImmutableMapState` | 用 `get`、`contains` 或 `is_empty` 检查内容，用 `entries`、`keys`、`values` 遍历。 |
| `ListStateDescriptor` | `ImmutableListState` | `get()` 返回元素切片。 |
| `ReducingStateDescriptor` | `ImmutableReducingState` | `get()` 返回已经归约的值。 |
| `AggregatingStateDescriptor` | `ImmutableAggregatingState` | 先解码累加器，再调用聚合函数的 `get_result`，由 `get()` 返回结果。 |

**服务端注册范围**　当前注册表提供 `register_value_state` 和 `register_map_state`。客户端能解码上述五种[只读视图](../../../crates/flink-queryable-state/src/client/state/mod.rs)。列表、归约和聚合视图需要对端返回相应格式的字节。视图没有写回操作。

远程查询 `MapState` 时，服务返回该外层键和命名空间下的整张映射表。示例中的 `get(&20)` 在客户端执行。本地调用 `KvStateRegistry::query` 时，可以传入 `Some(map_key)` 直接取一项。解码允许空值的映射时，可用 `contains` 区分值为 `null` 和键不存在。

## 线协议与序列化

两段 TCP 连接共用 [`src/network/messages/`](../../../crates/flink-queryable-state/src/network/messages/mod.rs) 下的 `Frame` 和 [`MessageSerializer`](../../../crates/flink-queryable-state/src/network/messages/message_serializer.rs)。帧依次包含长度、版本 `0x79a1b710`、消息类型及负载。前三个字段均为大端 `i32`。除 `ServerFailure` 外，类型后都有一个大端 `i64` 请求 ID。长度包括版本和类型，排除长度字段自身的 4 个字节，上限为 [8 MiB](../../../crates/flink-network/src/tcp/wire.rs)。

| 消息类型 | 方向与[消息体](../../../crates/flink-queryable-state/src/messages/mod.rs) |
| --- | --- |
| `Request`（0） | 客户端发送 `KvStateRequest`，携带 `job_id`、UTF-8 编码的 `state_name`、`key_hash_code` 及 `serialized_key_and_namespace`。代理转发 `KvStateInternalRequest`，携带 `kv_state_id` 及原始键与命名空间字节。 |
| `RequestResult`（1） | 两段连接都用 `KvStateResponse`，其 `content` 为带长度前缀的状态字节。 |
| `RequestFailure`（2） | 携带请求 ID 和序列化的 `JavaThrowable`，只影响这次请求。 |
| `ServerFailure`（3） | 只携带序列化的 `JavaThrowable`。代理收到上游的此类失败时，将它关联到当前请求，再返回 `RequestFailure`。 |

成功响应的版本、消息类型、请求 ID 和内容长度共占 20 字节，因此 `KvStateResponse.content` 最多容纳 `MAX_FRAME_LENGTH - 20` 字节。点查映射时要把整个外层键下的条目计入这个上限。[服务端](../../../crates/flink-queryable-state/src/server/kv_state_server_handler.rs)依次写入映射键、值非空标记 `0` 和映射值，不在开头写入条目总数。

例如，上例的 `items` 包含两项。每项由 4 字节的商品编号、1 字节的标记和 4 字节的数量组成。`content` 共 18 字节，帧长度字段的值为 `38`，加上长度字段自身后共传输 42 字节。客户端只取其中一项也会收到完整响应。

### 键和命名空间

`get_state` 通过 `JavaHashCode` 取得键的哈希值。当前代理把序列化键交给路由回调，回调自行确定归属。若要指定命名空间，可用 [`KvStateSerializer::serialize_key_and_namespace`](../../../crates/flink-queryable-state/src/client/state/serialization/kv_state_serializer.rs) 编码，再调用 `get_kv_state(job_id, name, key_hash_code, bytes)` 取得原始响应。

编码顺序是键字节、分隔字节 `0x2A` 和命名空间字节。默认的 `VoidNamespaceSerializer::EMPTY` 在分隔符后不写数据，服务端按无命名空间处理。对端需要 Java 的零填充字节时，可通过 `with_void_namespace_serializer(VoidNamespaceSerializer::JAVA)` 切换。在 Rust 注册表中，这个填充字节对应内容为 `[0]` 的命名空间。

下面为账户 `1` 在命名空间 `7` 中另存一个值 `6`。将这段代码放在[注册和查询示例](#注册和查询状态)的 `first.shutdown().await?` 之前。注册表分别接收键和命名空间的字节，客户端发送两者的组合编码。

```rust
use flink_core::JavaHashCode;
use flink_queryable_state::client::state::{ImmutableStateFactory, KvStateSerializer};

let account = 1_i32;
let namespace = 7_i32;
let scoped_key = KvStateKey::new(account.to_be_bytes().to_vec())
    .with_namespace(namespace.to_be_bytes().to_vec());
server.registry().put_value(total, scoped_key, 6_i32.to_be_bytes().to_vec())?;

let bytes = KvStateSerializer::serialize_key_and_namespace(
    &account, &IntSerializer, &namespace, &IntSerializer,
)?;
let response = first.get_kv_state(job, "total", account.java_hash_code(), bytes).await?;
assert_eq!(*value.create_state(&response.content)?.value(), 6);
let unscoped = first.get_state(job, "total", &account, &IntSerializer, &value).await?;
assert_eq!(*unscoped.value(), 4);
```

> **兼容限制**　代理和服务端按第一个 `0x2A` 切分字节。若键本身的编码含此字节，例如 `IntSerializer` 编码的整数 `42`，键和命名空间可能被错误拆分。本地注册表能区分无命名空间和显式的空字节串，当前 TCP 查询无法区分这两种情况。

## 并发查询与停服

每个 `QueryableStateClient` 同时只处理一个请求，连接内请求 ID 从 `0` 递增。并发点查应建立多条客户端连接，见[并发读取总数和明细的示例](#注册和查询状态)。[代理](../../../crates/flink-queryable-state/src/client/proxy/kv_state_client_proxy_handler.rs)为每次转发单独连接状态服务，不同客户端可同时使用相同的请求 ID。

每个已注册状态拥有独立的读写锁。一次映射查询在读锁下复制当前内容，此后任务的更新不会改变已返回的视图。多次查询之间没有统一的快照时间，不能据此推断不同状态来自同一个检查点。

服务和代理的 `start().await` 按顺序尝试候选端口，`[0]` 表示由操作系统分配。请使用返回的实际地址。候选列表为空或所有端口都被占用时，启动返回 `KvStateError::NoAvailablePort`。若尝试全部端口后仍无法绑定，且存在端口占用以外的绑定错误，可从 `KvStateError::BindFailed` 取得地址及错误类型。对运行中的实例再次调用 `start()` 会返回 `KvStateError::AlreadyStarted`。

结束时先关闭客户端，再依次等待代理和服务的 `shutdown().await`。[TCP 服务](../../../crates/flink-queryable-state/src/network/tcp_server.rs)释放监听端口，取消并等待连接任务结束，包括空闲连接和仍在等待上游响应的请求。停服后 `server_address()` 返回 `None`，端口可以重新绑定。注册表仍由任务持有时，停服不会注销数据。

## 异常处理与兼容范围

注册、更新和本地查询失败时返回 [`KvStateError`](../../../crates/flink-queryable-state/src/server/mod.rs)。例如，重复注册返回 `DuplicateRegistration`，向值状态写入映射项返回 `StateTypeMismatch`。这两种操作都会保留原数据。

客户端的 `QueryableStateError` 区分本地传输或序列化错误 `Local`、请求失败 `RequestFailure` 和服务失败 `ServerFailure`。`exception()` 在本地错误时返回 `None`，在远端失败时返回 [`src/exceptions/`](../../../crates/flink-queryable-state/src/exceptions/mod.rs) 中的 `KvStateException` 引用。

### 何时需要重新连接

| 客户端遇到的情况 | 后续操作 |
| --- | --- |
| 收到请求 ID 匹配的 `RequestFailure` | 根据异常排查本次查询，后续查询可复用连接。 |
| 发送前无法序列化键，或收齐成功响应后无法按描述符解码 | 核对序列化器和描述符，仍可复用连接。 |
| 直接收到 `ServerFailure`、响应 ID 不匹配、响应帧损坏或收发发生 I/O 错误 | 客户端已丢弃连接。修复问题后重新调用 `QueryableStateClient::connect`。 |
| 等待网络响应时取消查询，例如应用设置的超时到期 | 重新连接，避免把上一条请求的迟到响应当作下次查询的结果。 |

### 排查远端异常

| 异常 | 排查方法 |
| --- | --- |
| `UnknownLocationException` | 检查作业 ID、查询名称、路由回调以及代理能否连接目标服务。 |
| `UnknownKvStateIdException` | 检查状态是否已注销，路由是否仍返回旧 ID。 |
| `UnknownKeyOrNamespaceException` | 检查该键是否已有数据，以及键和命名空间编码是否匹配。缺失的键会触发请求失败。 |
| `UnknownKvStateKeyGroupLocationException` | 对端报告缺少相应键组的位置。当前代理在回调未返回位置时使用 `UnknownLocationException`。 |
| [`BadRequestException`](../../../crates/flink-queryable-state/src/network/bad_request_exception.rs) | 检查键与命名空间分隔符，以及上游响应类型和请求 ID。 |

[`JavaThrowable`](../../../crates/flink-queryable-state/src/network/messages/java_throwable.rs) 支持查询异常所需的 Java 序列化子集。已知类型不支持嵌套异常原因，未知类型保留类名和原始字节。测试对照了 Flink 2.0.0 的[消息体字节](../../../crates/flink-queryable-state/src/messages/mod.rs)、协议帧和 OpenJDK 17 序列化的异常样本。当前实现不解析任意 Java 对象图，尚未验证与运行中的 JVM 集群端到端互通。

[M12 单 crate 验收](../../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)结果为 `44/44 passed`，覆盖[消息帧](../../../crates/flink-queryable-state/src/network/messages/tests.rs)、[视图解码](../../../crates/flink-queryable-state/src/client/state/tests.rs)、[注册表和端口释放](../../../crates/flink-queryable-state/src/server/tests.rs)及[代理并发转发](../../../crates/flink-queryable-state/src/client/proxy/tests.rs)等场景。[端到端测试](../../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs)用 8 个客户端通过真实 TCP 并发查询值和映射，并在停服后重新绑定两个端口。
