# 流式 Join

订单和支付记录可以按订单号关联。如果只关心下单后一定时间内的支付，还需要比较两条记录的时间。如果要给订单补充价格，则要区分下单时生效的价格和查询维表时的价格。下表说明了这几种查询如何选择 Join。

| 查询需求 | Join 类型 | 物理节点 | 运行时 |
| --- | --- | --- | --- |
| 任一侧的变更都可以改变已有结果 | [Regular Join](#regular-join) | `StreamPhysicalJoin` | `StreamingJoinOperator` |
| 两条记录的时间差须在给定范围内 | [Interval Join](#interval-join) | `StreamPhysicalIntervalJoin` | `IntervalJoinOperator` |
| 按左表的事件时间查找右表当时生效的版本 | [Temporal Join](#temporal-join) | `StreamPhysicalTemporalJoin` | `TemporalRowTimeJoinOperator` |
| 在处理左表记录时按键查询维表 | [Lookup Join](#async-lookup-join) | `StreamPhysicalLookupJoin` | 异步查询使用 `AsyncLookupJoinRunner` |

本页的 SQL 来自[流式 Join 规划测试](../../../crates/flink-table-planner/tests/stream_joins.rs)，用于查看查询计划。`Planner::plan_exec` 只生成物理计划。当前 [SQL Gateway 的有界执行引擎](../../../crates/flink-sql-gateway/src/engine/mod.rs)尚未执行这四种 Join 节点。要处理记录，可以在 Rust 程序中直接使用下文的算子，参见[四种 Join 的组合示例](../../../crates/flink-table-runtime/tests/m10_streaming_joins.rs)。

## 准备表和查看计划

测试中的目录为 `local`，默认数据库为 `db`。以下是测试用来构造目录元数据的表定义。请将每条建表语句分别交给 `parse_sql` 解析。测试从 `Statement::CreateTable` 取出 `schema` 和 `options`，由 `Catalog::get_table` 返回相应的 `CatalogTable`。

```sql
CREATE TABLE orders (
    id INT NOT NULL, region STRING, amount BIGINT, ts TIMESTAMP(3),
    pt AS PROCTIME(), unused DOUBLE, WATERMARK FOR ts AS ts
);

CREATE TABLE payments (
    order_id INT NOT NULL, region STRING, cost BIGINT, ts TIMESTAMP(3),
    pt AS PROCTIME(), unused DOUBLE, WATERMARK FOR ts AS ts - INTERVAL '2' SECOND
);

CREATE TABLE rates (
    id INT, region STRING, price BIGINT, changed TIMESTAMP(3), unused INT,
    WATERMARK FOR changed AS changed, PRIMARY KEY (region, id) NOT ENFORCED
) WITH ('changelog-mode'='I,UB,UA,D');

CREATE TABLE dim (
    id INT, region STRING, price BIGINT, unused INT
) WITH ('connector'='jdbc');
```

`WATERMARK` 标识事件时间列。`Schema` 只记录该列的名称，运行时仍需接收水位线（Watermark）。`pt AS PROCTIME()` 声明处理时间属性，解析器将其表示为非空的 `TIMESTAMP(3)` 列和表选项 `'proctime-column'='pt'`。普通时间戳列不会自动获得时间属性。这里的 `dim` 只用于规划，未提供创建 JDBC 连接器所需的 `url` 和 `table-name`。

[解析器](../../../crates/flink-table-planner/src/parser/join.rs)按 `FROM` 子句中的顺序读取各个 `JOIN ... ON`。[规划器](../../../crates/flink-table-planner/src/planner/join.rs)逐个解析表、别名和列引用。同名列需要加上表名或别名。指定别名后，应使用该别名限定列名。

[Join 规则](../../../crates/flink-table-planner/src/planner/join_rules.rs)要求 `ON` 条件为布尔表达式。规划器按 `AND` 拆分条件，优先处理显式的 `FOR SYSTEM_TIME AS OF`。没有该子句时，规划器尝试提取时间区间。其余条件中，左右两侧列之间的等式可以作为连接键，`OR` 内的等式和其他条件保留在剩余谓词中。

用 `let planner = Planner::new(catalog);` 创建[规划器实例](overview.md#查看和优化计划)。调用 `planner.plan_sql(sql).await?.explain()` 查看 `LogicalJoin` 的 `strategy`，调用 `planner.plan_exec(sql).await?.explain()` 查看[物理节点](../../../crates/flink-table-planner/src/stream_physical_join.rs)。[计划文本](../../../crates/flink-table-planner/src/explain.rs)中的 `equiKeys` 和 `nonEquiCondition` 分别列出等值键和剩余谓词。`leftChangelog`、`rightChangelog` 和 `outputChangelog` 给出两侧输入及输出可能包含的变更类型。

运行时的[`JoinSpec`](../../../crates/flink-table-runtime/src/operators/join/mod.rs)使用从 0 开始的键列下标及左右输入的列数。可通过 `with_condition` 设置剩余谓词。调用 `process_left` 或 `process_right` 向前三种算子传入记录。结果行先放左表字段，再放右表字段。等值键中有任一字段为 `NULL` 时，两行不匹配。

## Regular Join

普通连接允许两侧持续插入、更新和删除。`JOIN` 等同于 `INNER JOIN`。`LEFT OUTER JOIN`、`RIGHT OUTER JOIN` 和 `FULL OUTER JOIN` 中的 `OUTER` 均可省略。

下面的查询同时按订单号和地区匹配，再比较金额。即使没有符合条件的支付记录，左外连接也会保留订单。

```sql
SELECT l.id, r.order_id FROM local.db.orders l LEFT OUTER JOIN payments AS r
ON r.order_id = l.id AND l.region = r.region AND l.amount > r.cost;
```

[`StreamingJoinOperator`](../../../crates/flink-table-runtime/src/operators/join/streaming_join_operator.rs) 按 `FlinkJoinType` 决定保留哪些未匹配行。`Inner` 只输出匹配行，`Left` 和 `Right` 分别保留左侧和右侧，`Full` 保留两侧。保留的行没有匹配时，算子将另一侧的字段全部填为 `NULL`。

### 回撤流

`RowKind::Insert`（`+I`）和 `RowKind::UpdateAfter`（`+U`）各加入一条记录。`RowKind::UpdateBefore`（`-U`）和 `RowKind::Delete`（`-D`）按完整字段撤回最早的一份相同记录。重复行分别计数。内连接的匹配结果沿用输入的变更类型。

以左外连接为例，左右行各有两列，按第一列连接。下表给出 [M10 端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)中每次输入后的完整输出，尚未进行 `SELECT` 投影。

| 输入 | 依次输出 |
| --- | --- |
| 左侧 `+I (1, 7)` | `+I (1, 7, NULL, NULL)` |
| 右侧 `+I (1, 10)` | `-D (1, 7, NULL, NULL)`，`+I (1, 7, 1, 10)` |
| 右侧 `-U (1, 10)` | `-U (1, 7, 1, 10)`，`+I (1, 7, NULL, NULL)` |
| 右侧 `+U (1, 11)` | `-D (1, 7, NULL, NULL)`，`+I (1, 7, 1, 11)` |
| 右侧 `-D (1, 11)` | `-D (1, 7, 1, 11)`，`+I (1, 7, NULL, NULL)` |

首次匹配时，算子先撤回补空行。撤回最后一个匹配时，再补回该行。即使两侧都只插入，外连接也可能产生回撤。因此，`JoinChangelog::regular` 仅在内连接且两侧都只插入时推导出 `ChangelogMode::insert_only()`，其余情况均推导出 `ChangelogMode::all()`。表选项 `changelog-mode` 默认只插入，也可声明为 `upsert`、`retract`、`all` 或 `I,UB,UA,D` 这样的列表。

### 状态保留时间与检查点

`StreamingJoinOperator::new(spec, left_ttl_ms, right_ttl_ms)` 分别设置两侧的状态生存时间（State TTL）。`None` 表示不按时间清理，`Some(n)` 要求 `n` 为正数，单位为毫秒。处理时间从 0 开始，每份记录从到达时独立计时。调用 `on_processing_time(t)` 清理到期记录，推进水位线不会触发这项清理。

> **注意**　未设置 TTL 时，两侧状态可能持续增长。TTL 到期时，算子静默删除状态，不向下游发送回撤或补空行。后续记录无法再匹配已删除的行，因而过短的 TTL 可能改变查询结果。

可用 `let checkpoint = live.snapshot()?;` 保存检查点（Checkpoint），再在配置相同的新算子上调用 `restored.restore(checkpoint)?;`。[检查点实现](../../../crates/flink-table-runtime/src/state.rs)校验计划兼容性，[Join 状态](../../../crates/flink-table-runtime/src/operators/join/state.rs)保存记录、匹配计数、补空标记和时间进度，恢复时重建索引与定时器。剩余谓词的代码不写入快照，恢复时须提供相同的谓词。Interval Join 和 Temporal Join 也支持 `snapshot()` 与 `restore()`。

恢复后仍沿用原来的到期时间。例如，在处理时间为 5 毫秒时写入一行，TTL 为 10 毫秒。在 8 毫秒时保存快照并从中恢复，该行仍在处理时间达到 15 毫秒时到期。

## Interval Join

区间连接要求两侧都只包含 `Insert`，输出也只有 `Insert`。它支持内连接以及左、右、全外连接。以下查询限定了订单时间相对于支付时间的范围。

```sql
SELECT o.id FROM orders o LEFT OUTER JOIN payments p
ON o.id = p.order_id
   AND o.ts BETWEEN p.ts - INTERVAL '5' SECOND AND p.ts + INTERVAL '2' MINUTE
   AND p.cost < o.amount;
```

[区间规则](../../../crates/flink-table-planner/src/planner/join_rules/interval_join.rs)要求两侧时间属性相同，`TIMESTAMP` 类型和精度一致。上下界必须引用同一对时间列，且下界不能大于上界。可以使用 `BETWEEN` 或组合比较条件。严格不等式按毫秒向区间内调整 1 毫秒。

设左侧时间为 `L`，右侧时间为 `R`。从计划构造算子时，应注意区间的方向。

- 计划中的 `IntervalBounds` 描述 `L - R`。上例的闭区间是 `[-5000, 120000]` 毫秒。
- [`IntervalJoinOperator::new`](../../../crates/flink-table-runtime/src/operators/join/interval_join_operator.rs) 接收相对于左行的右侧范围，即 `L + lower <= R <= L + upper`。调用 `bounds.right_relative_bounds_ms()?` 得到上例所需的 `(-120000, 5000)`。

要按处理时间连接，两侧都需要声明处理时间属性。下面的测试将 `orders` 的计算列 `pt` 与 `proc` 中通过表选项标记的 `ts` 比较。

```sql
CREATE TABLE proc (ts TIMESTAMP(3)) WITH ('proctime-column'='ts');

SELECT o.id FROM orders o JOIN proc p
ON o.pt BETWEEN p.ts - INTERVAL '1' DAY AND p.ts;
```

### 触发清理

| `IntervalTimeMode` | 时间来源 | 推进方式 |
| --- | --- | --- |
| `EventTime` | 两侧各指定一个时间列下标。算子读取非空的 `Timestamp` 或 `BigInt` 毫秒值。 | 用 `advance_watermark(t)` 推进两侧合并后的水位线。在双输入接口中，两侧均正常活跃时取较小的水位线。 |
| `ProcTime` | 两个时间列参数都传 `None`，以记录到达时的处理时间为准。 | 用 `on_processing_time(t)` 推进从 0 开始的时钟。水位线不触发清理。 |

匹配行立即输出。由于两端都包含在区间内，左行在 `L + upper + 1` 到期，右行在 `R - lower + 1` 到期。到期时清除状态，外连接只为保留侧从未匹配的行输出一次补空结果。迟到行仍会尝试匹配对侧尚未清理的记录，已关闭的区间不会重新打开。

例如，若算子边界为 `[-2, 3]` 毫秒，时间为 10 的左行可以匹配时间为 8 和 13 的右行。时间为 20 的左行如果一直未匹配，在水位线为 23 时还要等待，到 24 时才输出补空行。

## Temporal Join

事件时间时态连接使用 `FOR SYSTEM_TIME AS OF` 查找左行发生时生效的右表版本。以下查询按地区和编号取出下单时的价格。

```sql
SELECT o.amount, v.price FROM orders o
LEFT JOIN rates FOR SYSTEM_TIME AS OF o.ts AS v
ON o.id = v.id AND v.region = o.region AND v.price <= o.amount
WHERE v.price > 0;
```

左表的 `o.ts` 和右表的 `v.changed` 都是事件时间属性。右表必须有主键，跨表等值条件须覆盖主键的全部列，这里是 `region` 和 `id`。只支持 `INNER JOIN` 和 `LEFT JOIN`。示例中的 `WHERE v.price > 0` 在连接后执行，因此会过滤掉右侧补为 `NULL` 的行。

[`TemporalRowTimeJoinOperator`](../../../crates/flink-table-runtime/src/operators/join/temporal_row_time_join_operator.rs) 缓存左表变更，按键和事件时间保存右表历史版本。同一键、同一时间的新版本替换旧版本。调用 `advance_watermark(w)` 时，算子按以下顺序处理。

1. 对事件时间 `t <= w` 的每条左行，选取同一键下时间不晚于 `t` 的最新右表版本。先选版本，再检查变更类型和剩余谓词。若该版本为 `UpdateBefore` 或 `Delete`，或未通过谓词，则匹配失败，不再查找更早的版本。
2. 按左行到达顺序输出本次到期的结果，保留左行的 `RowKind`。未匹配时，内连接无输出，左外连接补空。
3. 清除已处理的左行和已被取代的右表版本。每个键保留截至 `w` 仍有效的最新版本和所有未来版本。若截至 `w` 的最后一次变更为撤回，则不保留此前的版本。

例如，价格在时间 5 为 60，在时间 15 更新为 90。水位线推进到 15 时，时间为 14 的订单取到 60，时间为 15 的订单取到 90。若时间 20 删除了该价格，时间为 21 的订单就没有匹配。两侧时间**小于**当前水位线的记录都会被丢弃，恰好等于水位线的记录仍可参与下一次触发。

## Async Lookup Join

当 `FOR SYSTEM_TIME AS OF` 引用左表的处理时间属性时，规划器选择 Lookup Join。右表无需声明主键或水位线，`ON` 中至少要有一个跨表等值键。支持内连接和左外连接，输出变更类型沿用左表。以下查询使用 `o.pt`，按 `id` 和 `region` 异步查询维表。

```sql
SELECT /*+ LOOKUP('table'='d', 'async'='true',
    'retry-predicate'='lookup-miss', 'retry-strategy'='fixed_delay',
    'fixed-delay'='250 ms', 'max-attempts'='3',
    'cache'='PARTIAL', 'max-rows'='900', 'ttl'='1 h') */
    d.price FROM orders o LEFT JOIN dim FOR SYSTEM_TIME AS OF o.pt AS d
ON o.id = d.id AND d.region = o.region AND d.price < o.amount;
```

### Lookup Hint

[`LOOKUP` 提示](../../../crates/flink-table-planner/src/lookup_hint.rs)可以放在 `SELECT` 或 `JOIN` 后面。`table` 必填，须以右表名、限定名或别名唯一定位一次处理时间连接。省略提示时，计划采用同步模式，无缓存和显式重试策略。

- `async` 接受 `true` 或 `false`。示例计划的 `mode` 为 `Async`。
- `cache` 可取 `NONE` 或 `PARTIAL`。后者要求同时指定正数 `max-rows` 和正时长 `ttl`。上例的 `1 h` 转换为 `3600000 ms`。
- `retry-predicate` 支持 `lookup-miss`。显式指定固定延迟策略时，还需同时提供 `retry-strategy`、`fixed-delay` 和 `max-attempts`。`fixed_delay` 和 `fixed-delay` 均可识别。

这些选项描述物理计划。规划器不会据此创建查询函数。提示中的“查无匹配时重试”和下面运行时对请求失败的重试有不同的触发条件。

### 并发、重试与缓存

[`AsyncLookupJoinRunner`](../../../crates/flink-table-runtime/src/operators/join/async_lookup_join_runner.rs) 根据 `AsyncLookupJoinConfig.left_key_indices` 提取查询键。`lookup_one` 处理一条左行，`process_batch` 并发处理一批。键中有 `NULL` 时跳过查询。每个返回行的列数必须等于 `right_arity`，算子再对每一对行应用剩余谓词。没有匹配时，左外连接补空。

| 设置 | 作用 |
| --- | --- |
| `capacity`、`output_mode` | 同一个运行器的所有调用共享并发上限。`AsyncOutputMode::Ordered` 按左行输入顺序排列批结果，`Unordered` 按查询完成顺序排列。同一左行的多个匹配始终相邻，并保持查询函数的返回顺序。 |
| `timeout`、`retry_policy` | 超时按单次尝试计算，不计等待并发许可的时间。`LookupRetryPolicy::fixed(max_attempts, delay)` 使用固定间隔，`LookupRetryPolicy::exponential(max_attempts, initial_delay)` 从初始间隔起逐次加倍。`max_attempts` 包含首次请求，默认为 1。仅对网络、RPC、I/O、反压错误及请求超时重试。成功返回空列表不会触发重试，最终失败会返回错误。 |
| `cache_config` | `None` 关闭缓存。`LookupCacheConfig` 用 `max_entries` 限制键数，容量不足时淘汰最近最少使用（LRU）的键。可选的 `ttl` 从写入起算，命中不续期。`cache_missing_keys` 决定是否缓存空结果。缓存保存应用剩余谓词前的维表行。 |
| `metrics()` | 返回 `LookupCacheMetrics`。`hits`、`misses` 统计缓存命中和未命中，`evictions` 包括容量淘汰和到期清理。即使关闭缓存也会统计 `retries` 和 `timeouts`。 |

### 连接器与外部服务

[`LookupTableSource`](../../../crates/flink-connectors/src/lookup/lookup_table_source.rs) 通过 `create_async_lookup_function(&context)` 创建查询函数。`LookupContext.key_indices` 和 `projected_fields` 都引用投影前的列。连接器侧的 [`AsyncLookupFunction`](../../../crates/flink-connectors/src/lookup/async_lookup_function.rs) 接收 `&[FieldValue]`，`async_lookup_batch` 按输入键的顺序返回每组结果，包括重复键和未命中的键。表运行时的同名 trait 接收 `&RowData`。端到端测试用适配器将 `&key.fields` 传给连接器。

- [`JdbcRowDataLookupFunction`](../../../crates/flink-connectors/src/jdbc/jdbc_row_data_lookup_function.rs) 的 `new` 查询 `JdbcConnectionPool` 中的内存表，支持组合键和一个键匹配多行。
- [`HBaseRowDataLookupFunction`](../../../crates/flink-connectors/src/hbase/hbase_row_data_lookup_function.rs) 的 `new` 查询内存中的 `HBaseStore`，按单个行键读取，可投影列族和列限定符。
- 两者的 `new_tcp` 都使用[按换行符分隔的 JSON 请求和响应](../../../crates/flink-connectors/src/lookup/tcp.rs)。测试在本机启动 TCP Mock 查询服务。该协议不能直连真实的 JDBC 数据库或 HBase 集群。

连接器有独立的[查询选项](../../../crates/flink-connectors/src/lookup/options.rs)和 [`LruLookupCache`](../../../crates/flink-connectors/src/lookup/cache.rs)。默认不开启缓存。设置 `lookup.cache.max-rows`、`lookup.cache.ttl` 或 `lookup.cache.caching-missing-key` 中任意一项即启用缓存。连接器的 `cache_metrics()` 分开统计容量淘汰 `evictions` 和过期 `expirations`，还报告 `hits`、`misses` 和 `size`。`lookup.max-retries` 只计算首次失败后的额外尝试次数。若由运行器统一控制重试，可像端到端测试一样将连接器的 `max_retries` 设为 0。

## 相关测试

下表按文件统计 `#[test]` 和 `#[tokio::test]`，包括带参数的测试属性。同一测试内循环验证的多种输入只计一项。

| 测试文件 | 项数 | 验证内容 |
| --- | ---: | --- |
| [join_tests.rs](../../../crates/flink-table-planner/src/join_tests.rs) | 8 | SQL 解析、时间属性、Hint 和回撤推导 |
| [stream_joins.rs](../../../crates/flink-table-planner/tests/stream_joins.rs) | 16 | 从 SQL 到优化后的物理计划、规则校验和错误诊断 |
| [streaming_join_operator.rs](../../../crates/flink-table-runtime/src/operators/join/streaming_join_operator.rs) | 9 | 普通连接、外连接回撤、TTL 与恢复 |
| [interval_join_operator.rs](../../../crates/flink-table-runtime/src/operators/join/interval_join_operator.rs) | 11 | 区间端点、两种时钟和状态清理 |
| [temporal_row_time_join_operator.rs](../../../crates/flink-table-runtime/src/operators/join/temporal_row_time_join_operator.rs) | 7 | 乱序版本、删除、迟到与恢复 |
| [async_lookup_join_runner.rs](../../../crates/flink-table-runtime/src/operators/join/async_lookup_join_runner.rs) | 10 | 并发、顺序、重试和缓存 |
| [m10_streaming_joins.rs](../../../crates/flink-table-runtime/tests/m10_streaming_joins.rs) | 1 | 串联四类 Join，恢复后继续按历史汇率计价 |
| [lookup/tests.rs](../../../crates/flink-connectors/src/lookup/tests.rs) | 16 | JDBC 和 HBase 内存表、TCP Mock、批量查询和缓存 |
| [m10_sql_joins_and_distributed_e2e.rs](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) | 6 | 全文件共 6 项，其中 1 项验证四类 Join、回撤、缓存和检查点恢复 |

返回 [Table API 与 SQL 概览](overview.md)。
