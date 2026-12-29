# Lookup 维表关联指南

在实时流计算管道中，高频到达的业务事件流（如订单流水、网关点击、设备遥测）往往只携带精简的标识字段，需要实时关联外部数据库或键值存储中的参考维表（如客户等级、商品类目、渠道费率）以完成宽表富化（Dimension Table Enrichment）。

Rust-Flink 提供了一套统一的异步维表查找（Lookup）基础框架，为内置连接器与自定义外部服务提供标准化的异步点查与原生批量多键查询（Multi-Get）、按需启用的进程内 LRU + 写后固定过期（TTL）缓存、空键防穿透负缓存、共享信号量并发限流，以及单次尝试超时与固定退避重试能力。

## 核心能力概览

- **多连接器统一配置与自定义扩展**：[JDBC 连接器](jdbc.md) 与 [HBase 连接器](hbase.md) 原生共享同一套 `lookup.*` 表属性规范与 `LookupTableSource` 接口；开发者也可通过实现 `AsyncLookupFunction` 并套用 `CachedAsyncLookupFunction` 装饰器，将任意外部 HTTP/RPC/KV 服务接入同一套缓存与限流治理体系。
- **按需启用的进程内 LRU + TTL 缓存**：默认零缓存开销；配置任意一项 `lookup.cache.*` 参数即激活线程安全的 `LruLookupCache`，同时支持热点键 LRU 容量淘汰、写后固定 TTL 到期清理以及缺失键负缓存（Negative Caching）。
- **原生批量去重（Multi-Get）与严格保序**：执行批量查找 `async_lookup_batch` 时，自动剥离已命中缓存的热键并对同一批次内的重复冷键去重，将剩余未命中唯一键合并为单次后端请求，返回后按输入顺序一对一还原全部结果。
- **并发信号量限流与超时重试隔离**：通过 Tokio `Semaphore` 严格约束单个查找函数的最大并发在途请求数；单次尝试超时（`lookup.timeout`）与排队等待并发许可的时间解耦，且任何超时或报错请求均不会污染缓存。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **仅提供进程内 LRU + TTL 部分缓存（PARTIAL 模式）**：当前内置维表缓存（`LruLookupCache`）采用按需点查加载的进程内部分缓存机制，**暂不支持启动时一次性拉取整张外部维表并按周期定时全量刷新的 `FULL` 全量缓存模式**。
> 2. **严格的 `lookup.*` 选项白名单校验**：配置解析器 `LookupOptions::from_options` 会检查所有以 `lookup.` 为前缀的表选项。若在 SQL `WITH` 子句中传入下方 8 个标准参数以外的任何未知 `lookup.*` 键名（例如拼写错误的选项），或传入非法参数值（如 `lookup.cache.max-rows = '0'`、`lookup.cache.ttl = '0ms'`、`lookup.timeout = '0s'`、`lookup.max-concurrent-requests = '0'`），动态表工厂在创建表源或表汇时均会直接校验报错拒绝。
> 3. **SQL 规划与执行入口边界**：`FOR SYSTEM_TIME AS OF` 处理时间维表关联语法、`/*+ LOOKUP(...) */` 查询提示解析及物理计划生成已在 SQL 规划器中完整支持；当前 `flink-sql-client` 内嵌的有界内存查询引擎仅直接执行单表扫描、过滤与聚合，尚未在 SQL Gateway 单会话内直接调度多表物理 Join 节点。高吞吐异步维表富化请通过原生 Rust 流式算子、`LookupTableSource` 或 `CachedAsyncLookupFunction` 编程接口运行。

## Lookup Join 原理与支持后端

### 维表关联执行链路

当一条或多条流式事件触发维表查找时，`CachedAsyncLookupFunction` 按以下流水线执行：

1. **键合法性校验**：检查输入关联键字段数是否与 `LookupContext::key_indices` 声明的维表键宽度一致，且所有关联键字段均非 `NULL`（含 `NULL` 或宽度不符时立即报错拒绝）。
2. **进程内缓存探查**：若已启用 `LruLookupCache`，先清理已达 `ttl` 的过期条目，再查询缓存。若命中（包含已缓存的未命中空向量），直接刷新该键的 LRU 访问热度并无锁拷贝返回结果，不占用任何后端并发许可。
3. **批次冷键去重（批量模式）**：在 `async_lookup_batch` 中，所有未命中缓存的关联键会按类型安全的序列化字节去重，确保同一批次中重复出现的冷键只向后端查询一次。
4. **信号量限流、超时控制与重试**：未命中请求先向容量为 `lookup.max-concurrent-requests` 的信号量申请许可；获批许可后启动 `lookup.timeout` 计时器执行后端查询。若发生网络超时或瞬态异常，立即释放旧连接与许可，按 `lookup.retry.delay` 固定延迟最多额外重试 `lookup.max-retries` 次。
5. **缓存回填与投影输出**：后端成功返回按 `LookupContext::projected_fields` 裁剪后的 `Vec<RowData>`（一对多关联可返回多行，未匹配返回空列表），按规则写入缓存后交付下游。

### 支持的维表后端

| 后端类型 | 核心组件 | 关联键与投影能力 | 底层查询通道 |
| :--- | :--- | :--- | :--- |
| **JDBC 维表**（`'connector' = 'jdbc'`） | `JdbcSource` / `JdbcRowDataLookupFunction` | 支持单列或**复合关联键**（无唯一性强制要求，单个键可返回多条匹配行），支持按列下标任意投影裁剪。 | 进程内类型化索引表 / PostgreSQL 连接池（通过 `tokio::task::spawn_blocking` 执行），或通过 `with_lookup_endpoint` / `new_tcp` 连接远端 TCP JSON 查找服务。 |
| **HBase 维表**（`'connector' = 'hbase'`） | `HBaseTableSource` / `HBaseRowDataLookupFunction` | 必须使用表结构声明的**单列非空 RowKey** 作为关联键，支持对 RowKey 及任意 `family:qualifier` / `family.qualifier` 列做投影裁剪。 | 进程内共享 `HBaseStore` 有序存储批量点查，或通过 `with_lookup_endpoint` / `new_tcp` 连接远端 TCP JSON 查找服务。 |
| **自定义异步维表** | 自定义类型实现 `AsyncLookupFunction` + `CachedAsyncLookupFunction<F>` | 支持任意 `FieldValue` 组合键与一对多返回行。 | 用户自定义的任意 Tokio 异步客户端（如 HTTP REST、gRPC、Redis 等），自动获得并发上限、单次超时、重试与 LRU+TTL 缓存。 |

> **可选 TCP JSON 远程维表协议说明**：`JdbcRowDataLookupFunction::new_tcp` 与 `HBaseRowDataLookupFunction::new_tcp`（或表源上的 `.with_lookup_endpoint(address, table)`）采用统一的换行分隔（`\n`）JSON 批量请求协议。请求体包含 `"connector"`（`"jdbc"` 或 `"hbase"`）、`"table"`、`"key_indices"`、`"projected_fields"`、`"keys"`（HBase 额外附带投影列族数组 `"columns"`）；响应体单帧上限为 `16 MiB`，成功返回 `{"rows": [[...], ...]}`（严格校验外层组数与投影列宽，异常畸形批次在写入缓存前直接以 `Serialization` 错误拒绝），失败返回 `{"error": "..."}`（映射为 `Network` 错误并触发重试）。

## `lookup.*` 完整配置参数参考

以下全部 8 个 `lookup.*` 参数可在 `'connector' = 'jdbc'` 与 `'connector' = 'hbase'` 的 SQL `CREATE TABLE ... WITH (...)` 子句中直接使用，也可通过 `LookupOptions::from_options(&map)` 在 Rust 代码中统一解析。

所有时长（Duration）类型参数均支持携带 `'ms'`（毫秒）、`'s'`（秒）、`'m'`（分钟）后缀（如 `'100ms'`、`'30s'`、`'5m'`），或直接填写**不带单位的纯非负整数（按毫秒 `ms` 解析，如 `'250'` 表示 `250ms`）**：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'lookup.cache.max-rows'` | 否 | `'10000'`（启用缓存后生效） | Integer (`usize`) | 缓存允许存放的最大关联键数量（包含已缓存的未命中空键），**必须大于 `0`**。显式配置三个 `lookup.cache.*` 参数中的任意一项即开启缓存。 |
| `'lookup.cache.ttl'` | 否 | `'300s'`（启用缓存后生效） | Duration | 缓存条目自**写入时刻**起的有效生存时长，**必须大于 `0`**。到达 TTL 后条目自动失效并计入 `expirations`。 |
| `'lookup.cache.caching-missing-key'` | 否 | `'true'`（启用缓存后生效） | Boolean (`bool`) | 是否缓存维表中未查到匹配记录的空结果（负缓存）。设为 `'false'` 时空结果不入缓存，下次查询仍访问后端。 |
| `'lookup.max-retries'` | 否 | `'3'` | Integer (`usize`) | 首次查询尝试超时或报错后的**额外重试次数**；设为 `'0'` 时不重试。 |
| `'lookup.retry.delay'` | 否 | `'100ms'` | Duration | 相邻两次重试尝试之间的固定退避等待时长（允许设为 `'0ms'`）。 |
| `'lookup.timeout'` | 否 | `'30s'` | Duration | **单次查询尝试**的超时上限（不包含等待并发信号量许可的排队时间），**必须大于 `0`**。 |
| `'lookup.async'` | 否 | `'true'` | Boolean (`bool`) | 是否启用异步维表查找能力。若显式设为 `'false'`，表源仍可执行同步全表扫描（`scan_rows`），但调用异步查找构造函数会报错 `lookup.async is disabled`。 |
| `'lookup.max-concurrent-requests'` | 否 | `'32'` | Integer (`usize`) | 同一查找函数允许同时处于活跃状态的最大并发后端请求数，**必须大于等于 `1`**（不超过 `Semaphore::MAX_PERMITS`）。 |

## 缓存机制与并发容错深度解析

### 1. 按需激活与“命中晋升热度、不顺延 TTL”策略

- **默认关闭、按需开启（Opt-in）**：未设置任何 `lookup.cache.*` 选项时，`LookupOptions::cache` 为 `None`，每次查找均直达后端。一旦设置了 `'lookup.cache.max-rows'`、`'lookup.cache.ttl'` 或 `'lookup.cache.caching-missing-key'` 中的任意一项，其余未填写的缓存子项自动补齐默认值（`10000` 行、`300s`、缓存缺失键 `true`）。
- **LRU 淘汰与固定写后 TTL 双索引解耦**：`LruLookupCache` 内部维护独立的写入时间序索引（`writes`）与最近访问序索引（`accesses`），使过期清理与 LRU 容量淘汰均保持对数级复杂度：
  - **缓存命中（Hit）**会更新该键在 `accesses` 中的最近访问序号，使其免于在容量满载（达到 `max_rows`）时被优先淘汰；
  - 但**缓存命中绝不会延长或重置该键在 `writes` 中的初始写入时间戳**。一旦距离首次写入满 `ttl`，即使该键期间被高频连续命中，也会准时过期回源刷新，确保下游观测到的维表数据陈旧度严格不超过一个 `ttl` 周期。
- **类型精确区分与特殊浮点数保护**：缓存键采用带类型标签的编码格式，严格区分数值与字符串类型（例如 `Int(0)`、`BigInt(0)`、`Float(0.0)`、`Double(-0.0)` 与 `VarChar("0")` 拥有各自独立的缓存槽位）以及复合键边界；对于包含 `NaN` 或无穷大（`±Infinity`）的非有限浮点键，自动跳过缓存读写以规避序列化歧义。

### 2. 缓存监控指标（`LookupCacheMetrics`）

通过 `AsyncLookupFunction::cache_metrics()` 或 `LruLookupCache::metrics()` 可随时获取实时缓存运行指标（读取指标前会自动执行一次到期扫描，确保 `size` 与 `expirations` 准确反映当前时刻状态）：

| 指标字段 | Rust 类型 | 统计含义 |
| :--- | :--- | :--- |
| `hits` | `u64` | 缓存有效命中总次数（包含开启 `caching-missing-key` 后命中已缓存空结果的次数）。 |
| `misses` | `u64` | 缓存未命中总次数（包含从未查询过的冷键或因过期/淘汰后重新查询的键）。 |
| `evictions` | `u64` | 缓存存活键数达到 `max_rows` 上限时，为腾出空间按 LRU 淘汰最久未访问条目的总次数。 |
| `expirations` | `u64` | 缓存条目生存时间达到 `ttl` 被自动清理的总次数。 |
| `size` | `usize` | 当前时刻缓存中实际存活的关联键数量（取值范围 `0..=max_rows`）。 |

### 3. 阻塞读并发保护与连接清理

- **本地阻塞读真实占用计数**：当底层存储通过 `tokio::task::spawn_blocking` 执行同步读取时，并发信号量许可（`OwnedSemaphorePermit`）会被移交至阻塞工作线程内部持有。即便外层异步任务因触发 `lookup.timeout` 超时返回或被调用方主动取消（Abort），只要后台阻塞读取尚未真正退出，该并发槽位仍会持续计入 `max-concurrent-requests` 限额，防止慢查询叠加重试耗尽宿主线程池。
- **TCP 超时立即断连**：在 TCP 远程查找模式下，若单次尝试超过 `lookup.timeout` 未收到完整响应帧，当前 `TcpStream` 会随超时作用域销毁立即关闭释放，随后等待 `lookup.retry.delay` 再新建干净连接发起重试。

## SQL DDL 与维表关联配置示例

在 SQL 中配置支持异步查找的维表时，先在维表 `WITH` 子句中声明 `lookup.*` 缓存与并发策略，再在主事件流上通过 `pt AS PROCTIME()` 声明处理时间属性列，使用 `FOR SYSTEM_TIME AS OF` 语法（可搭配 `/*+ LOOKUP(...) */` 查询提示）表达处理时间维表关联：

```sql
-- 1. 定义带处理时间属性列 pt 的实时订单主表
CREATE TABLE orders (
  order_id BIGINT NOT NULL,
  product_id INT NOT NULL,
  region STRING NOT NULL,
  qty INT NOT NULL,
  pt AS PROCTIME()
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '100',
  'seed' = '1'
);

-- 2. 定义开启 LRU+TTL 缓存、空键防穿透与并发限流的 JDBC 商品价格维表
CREATE TABLE dim_products (
  id INT NOT NULL,
  region STRING NOT NULL,
  product_name STRING,
  unit_price DOUBLE,
  PRIMARY KEY (id, region) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://127.0.0.1:5432/shop',
  'table-name' = 'products',
  'lookup.cache.max-rows' = '20000',
  'lookup.cache.ttl' = '5m',
  'lookup.cache.caching-missing-key' = 'true',
  'lookup.async' = 'true',
  'lookup.max-concurrent-requests' = '64',
  'lookup.max-retries' = '3',
  'lookup.retry.delay' = '100ms',
  'lookup.timeout' = '10s'
);

-- 3. 使用处理时间 Lookup Join 与 LOOKUP Hint 关联复合主键维表
SELECT /*+ LOOKUP(
    'table' = 'd',
    'async' = 'true',
    'cache' = 'PARTIAL',
    'max-rows' = '20000',
    'ttl' = '5 m',
    'retry-predicate' = 'lookup-miss',
    'retry-strategy' = 'fixed_delay',
    'fixed-delay' = '100 ms',
    'max-attempts' = '3'
  ) */
  o.order_id,
  o.qty,
  d.product_name,
  d.unit_price
FROM orders AS o
LEFT JOIN dim_products FOR SYSTEM_TIME AS OF o.pt AS d
  ON o.product_id = d.id AND o.region = d.region;
```

## Rust API 编程接入示例

### 示例 1：通过 `LookupTableSource` 执行带缓存与字段投影的批量查找

通过连接器表源（如 `JdbcSource`、`HBaseTableSource` 或工厂的 `create_lookup_table_source`）配合 `LookupContext`，可以直接构造共享缓存与并发限制的异步查找器：

```rust
use flink_connectors::{
    JdbcConnectionPool, JdbcSource, LookupCacheConfig, LookupContext, LookupOptions,
    LookupRetryStrategy, LookupTableSource,
};
use flink_table_common::{FieldValue, RowData};
use std::time::Duration;

#[tokio::main]
async fn main() -> rh_common_error::Result<()> {
    // 1. 准备维表数据（列 0: id, 列 1: region_name, 列 2: tier）
    let pool = JdbcConnectionPool::new(4)?;
    pool.acquire()?.write(
        "regions",
        &RowData::insert(vec![
            FieldValue::Int(7),
            FieldValue::VarChar("east".into()),
            FieldValue::VarChar("core".into()),
        ]),
        &[0],
    )?;

    // 2. 配置 LookupOptions（启用 5,000 键 LRU 缓存、60s TTL、16 并发上限与 2 次重试）
    let options = LookupOptions {
        cache: Some(LookupCacheConfig {
            max_rows: 5_000,
            ttl: Duration::from_secs(60),
            cache_missing_keys: true,
        }),
        retry: LookupRetryStrategy {
            max_retries: 2,
            retry_delay: Duration::from_millis(50),
            timeout: Duration::from_secs(5),
        },
        max_concurrent_requests: 16,
        async_enabled: true,
    };

    // 3. 创建异步维表查找函数：按第 0 列关联，仅投影返回第 1 列与第 2 列
    let source = JdbcSource::new(pool, "regions").with_lookup_options(options);
    let lookup = source.create_async_lookup_function(&LookupContext {
        key_indices: vec![0],
        projected_fields: Some(vec![1, 2]),
    })?;

    // 4. 批量查询（含重复键 7 与缺失键 8：底层仅对唯一冷键查询一次，结果严格对齐输入顺序）
    let batch_keys = vec![
        vec![FieldValue::Int(7)],
        vec![FieldValue::Int(8)],
        vec![FieldValue::Int(7)],
    ];
    let groups = lookup.async_lookup_batch(&batch_keys).await?;
    assert_eq!(groups[0].len(), 1);
    assert!(groups[1].is_empty());
    assert_eq!(groups[0], groups[2]);

    // 5. 再次查询直接命中进程内缓存（含缺失键 8 的负缓存命中）
    let _ = lookup.async_lookup_batch(&batch_keys).await?;
    let metrics = lookup.cache_metrics();
    println!(
        "hits={}, misses={}, size={}, evictions={}, expirations={}",
        metrics.hits, metrics.misses, metrics.size, metrics.evictions, metrics.expirations
    );
    Ok(())
}
```

### 示例 2：使用 `CachedAsyncLookupFunction` 装饰自定义异步维表服务

如果你需要对接企业内部微服务或自定义存储，只需实现 `AsyncLookupFunction::async_lookup`，再用 `CachedAsyncLookupFunction::new` 包装即可：

```rust
use async_trait::async_trait;
use flink_connectors::{
    AsyncLookupFunction, CachedAsyncLookupFunction, LookupCacheConfig, LookupOptions,
};
use flink_table_common::{FieldValue, RowData};
use std::time::Duration;

struct CustomProfileClient;

#[async_trait]
impl AsyncLookupFunction for CustomProfileClient {
    async fn async_lookup(&self, key: &[FieldValue]) -> rh_common_error::Result<Vec<RowData>> {
        // 在此处调用自定义异步 RPC / HTTP 客户端，未命中时返回 Ok(Vec::new())
        let Some(uid) = key.first().and_then(FieldValue::as_i64) else {
            return Ok(Vec::new());
        };
        Ok(vec![RowData::insert(vec![
            FieldValue::BigInt(uid),
            FieldValue::VarChar(format!("vip-{}", uid % 3)),
        ])])
    }
}

async fn run_custom_lookup() -> rh_common_error::Result<()> {
    let mut options = LookupOptions::default();
    options.cache = Some(LookupCacheConfig {
        max_rows: 10_000,
        ttl: Duration::from_secs(120),
        cache_missing_keys: true,
    });
    options.max_concurrent_requests = 32;

    let cached_fn = CachedAsyncLookupFunction::new(CustomProfileClient, options)?;
    let rows = cached_fn.async_lookup(&[FieldValue::BigInt(1001)]).await?;
    assert_eq!(rows.len(), 1);
    assert_eq!(cached_fn.cache_metrics().misses, 1);
    Ok(())
}
```

## 实跑验证

Lookup 维表关联框架已通过 `flink-connectors` 全部 17 项核心单元测试与文档测试验证，覆盖 LRU 命中晋升不延长 TTL（`lru_promotes_on_hit_without_extending_ttl`）、TTL 到期刷新命中与可选负缓存（`jdbc_cache_refreshes_hits_and_optional_negative_entries_after_ttl`）、单键与原生批量查找仅拉取唯一未命中冷键（`single_and_native_batch_fetch_only_distinct_uncached_keys`）、128 并发冷热混合请求共享信号量上限（`concurrent_hot_and_cold_keys_respect_the_shared_request_limit`）、TCP 超时断连重试与异常不写缓存（`retries_timeouts_and_transient_errors_without_caching_failures`、`tcp_timeout_drops_the_previous_connection_before_retry`）、阻塞读超时或取消期间并发槽位保护，以及表工厂对非法/未知 `lookup.*` 选项的严格拦截：

![Lookup 维表关联实测：LRU/TTL 缓存、并发限流、重试与异步批量查询](../../assets/screenshots/conn_lookup_real.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [JDBC 连接器](jdbc.md)
- [HBase 连接器](hbase.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
