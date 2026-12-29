# DataGen 数据生成连接器

在开发流批一体 SQL 管道、调试窗口聚合逻辑或压测下游存储吞吐时，往往需要稳定、可复现的测试数据源。Rust-Flink 内置了纯 Rust 原生实现的 DataGen 数据生成连接器，无需部署任何外部消息队列或数据库，即可根据表结构（`Schema`）与起始种子（`seed`）在内存中高速、确定性地生成结构化数据。

DataGen 同时提供面向 [Table API 与 SQL](../../dev/table/overview.md) 的 `'connector' = 'datagen'` 只读动态表源，以及面向 [DataStream API V2](../../dev/datastream-v2/overview.md) 的 `DatagenSource` 分片流式源。由于直接按列逻辑类型构造内部行记录（`RowData`），创建 DataGen 动态表时**无需也不能**指定 `'format'` 选项。

## 核心特性概览

- **完全确定性的数据重放**：每条记录均由全局行序号 `index`（从 `0` 开始）与起始种子 `seed` 按 `n = seed.wrapping_add(index)` 唯一推导。只要表结构与 `seed` 相同，无论在单线程、多并行分片还是故障恢复后重放，生成的数据内容均完全一致。
- **有界与无界双模式切换**：配置 `number-of-rows` 时作为有界源（`Boundedness::Bounded`）运行，生成指定总行数后自动结束输入；在原生 Rust DataStream API 中省略 `number-of-rows` 时自动切换为持续无界流（`Boundedness::ContinuousUnbounded`）。
- **多并行度交错分片与检查点恢复**：支持通过 `'scan.parallelism'`（对应 `DatagenOptions::splits`）将行序号空间切分为多个步进交错的 `DatagenSplit`，多读取器或多轮询周期合集与单线程全表扫描严格一致，且每个分片的未读位点 `next` 支持检查点精确快照与恢复。
- **内置速率节流控制**：在 Source V2 流式读取器（`DatagenReader`）中支持通过 `'rows-per-second'`（默认每秒 `10,000` 行）精确控制单读取器的发数速率，便于模拟平稳的实时流量。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **确定性序列生成机制**：当前版本统一按照 `n = seed.wrapping_add(index)` 的确定性递增规则推导各列字段值，**暂未提供原版 Java Apache Flink 的 `fields.<col>.kind = 'random' | 'sequence'`、`fields.<col>.min`、`fields.<col>.max`、`fields.<col>.length` 等字段级自定义随机生成器参数**。动态表工厂启用了严格选项校验，任何未在下方参数表声明的选项（包括 `fields.*` 或 `'format'`）均会直接报错拒绝。
> 2. **有界 SQL 扫描必填 `'number-of-rows'`**：在 `flink-sql-client` 或 SQL Gateway 中对 DataGen 表执行 `SELECT` / `INSERT INTO ... SELECT` 有界扫描（`scan_rows`）时，**必须显式配置 `'number-of-rows'`**（否则报错 `bounded datagen scan requires number-of-rows`）；无界持续生成模式请通过原生 Rust `DatagenSource`（将 `number_of_rows` 设为 `None`）接入。
> 3. **只读表源定位**：DataGen 仅注册为动态表源（`DynamicTableSourceFactory`，变更流模式为只插入 `ChangelogMode::insert_only()`），不支持作为 `INSERT INTO` 的写入目标表汇。

## SQL DDL 配置指南

### 完整 `WITH` 参数参考

以下选项严格对应 `DatagenTableSourceFactory` 与 `DatagenOptions` 的真实源码定义：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'datagen'`。 |
| `'number-of-rows'` | **有界 SQL 扫描必填**（DataStream 可选） | 无（`None`） | Unsigned Integer (`u64`) | 生成的记录总行数（如 `'5'`、`'10000'`）。SQL 有界扫描时必须显式提供；设为 `'0'` 时返回空结果集。在 Rust `DatagenOptions` 中设为 `None` 时代表无界流（直至 `u64::MAX`）。 |
| `'rows-per-second'` | 否 | `'10000'` | Unsigned Integer (`u64`) | Source V2 读取器（`DatagenReader`）每秒生成的最大行数（按单条间隔 `1.0 / rows_per_second` 秒节流），**必须大于 `0`**。注：SQL `scan_rows` 一次性有界读取不受此速率限制。 |
| `'seed'` | 否 | `'0'` | Unsigned Integer (`u64`) | 确定性序列起始种子。第 `index` 行（`0 <= index < number-of-rows`）使用 `n = seed.wrapping_add(index)` 生成各列值。 |
| `'scan.parallelism'` | 否 | `'1'` | Unsigned Integer (`u32`) | Source V2 分片并行度（对应 `DatagenOptions::splits`），**必须大于 `0`**。枚举器按步长 `step = scan.parallelism` 构造交错分片。 |

### 各数据类型确定性生成规则

对于全局第 `index` 条记录（`index` 从 `0` 开始递增），DataGen 先计算无符号 64 位基准值 `n = seed.wrapping_add(index)`，再按表结构中每一列的逻辑类型（`LogicalType`）确定性构造字段值（所有生成的记录均为 `+I` 插入事件）：

| SQL 数据类型 | 内部 `LogicalType` | 生成值计算规则（设 `n = seed.wrapping_add(index)`） | 示例（列名 `col`，`n = 1001`） |
| :--- | :--- | :--- | :--- |
| `BOOLEAN` | `Boolean` | `n & 1 != 0`（奇数为 `true`，偶数为 `false`） | `true`（`n = 1002` 时为 `false`） |
| `TINYINT` | `TinyInt` | `n as i8`（按有符号 8 位整数截断转换） | `-23` |
| `SMALLINT` | `SmallInt` | `n as i16`（按有符号 16 位整数截断转换） | `1001` |
| `INT` / `INTEGER` | `Int` | `n as i32`（按有符号 32 位整数截断转换） | `1001` |
| `BIGINT` | `BigInt` | `n as i64`（按有符号 64 位整数转换） | `1001` |
| `FLOAT` | `Float` | `n as f32`（转换为 32 位单精度浮点数） | `1001.0` |
| `DOUBLE` | `Double` | `n as f64`（转换为 64 位双精度浮点数） | `1001.0` |
| `STRING` / `VARCHAR` | `VarChar` | `format!("{}-{n}", col.name)`（`<列名>-<n>` 拼接字符串） | `"col-1001"` |
| `VARBINARY` / `BYTES` | `VarBinary` | `n.to_be_bytes().to_vec()`（`n` 的 8 字节大端序字节数组） | `[0, 0, 0, 0, 0, 0, 3, 233]` |
| `TIMESTAMP` / `TIMESTAMP(p)` | `Timestamp { .. }` | `FieldValue::Timestamp(n as i64)`（以 `n as i64` 作为时间戳整数值） | `Timestamp(1001)` |
| `DECIMAL(precision, scale)` | `Decimal { precision, .. }` | `(n % 10u64.saturating_pow(precision.into())) as i64`（对 $10^{\text{precision}}$ 取模后的定点整数） | `precision = 3` 时为 `1` |

## SQL 实战示例

### 示例 1：使用 `flink-sql-client` 实时生成测试订单流并校验结果

在已完成构建的仓库根目录下（构建方式见 [快速入门与本地安装](../../try-flink/local_installation.md)），直接通过内嵌模式的 `flink-sql-client` 创建一张起始种子 `seed = 1001`、总行数 `5`、并行分片 `2` 的订单生成表并执行查询：

```bash
cat > /tmp/datagen_orders.sql <<'SQL'
CREATE TABLE orders_gen (
  id INT,
  user_name STRING,
  amount DOUBLE,
  active BOOLEAN
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '5',
  'rows-per-second' = '100',
  'seed' = '1001',
  'scan.parallelism' = '2'
);

SELECT id, user_name, amount, active FROM orders_gen;
SQL

./target/release/flink-sql-client embedded -f /tmp/datagen_orders.sql
rm -f /tmp/datagen_orders.sql
```

真实终端运行输出如下（可以看到 `n` 从 `1001` 递增至 `1005`，`STRING` 列自动携带列名生成 `user_name-1001`..`user_name-1005`，`BOOLEAN` 列按奇偶交替输出 `true` / `false`）：

```text
Flink SQL Client
Enter 'HELP;' for commands or 'QUIT;' to exit.
Flink SQL> OK
Flink SQL> +------+----------------+--------+--------+
| id   | user_name      | amount | active |
+------+----------------+--------+--------+
| 1001 | user_name-1001 | 1001.0 | true   |
| 1002 | user_name-1002 | 1002.0 | false  |
| 1003 | user_name-1003 | 1003.0 | true   |
| 1004 | user_name-1004 | 1004.0 | false  |
| 1005 | user_name-1005 | 1005.0 | true   |
+------+----------------+--------+--------+
5 rows
Flink SQL> Exiting Flink SQL Client.
```

### 示例 2：驱动下游聚合或外部连接器联调管道

DataGen 表常作为 `INSERT INTO ... SELECT` 管道的上游驱动源，在不依赖外部数据源的情况下验证过滤、分组聚合以及 Kafka、JDBC 或文件系统汇表的写入闭环：

```sql
CREATE TABLE traffic_gen (
  req_id BIGINT NOT NULL,
  service STRING,
  latency_ms DOUBLE,
  is_error BOOLEAN
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '1000',
  'seed' = '1'
);

-- 过滤并汇总偶数与奇数样本的请求量及总耗时
SELECT
  is_error,
  COUNT(*) AS req_cnt,
  SUM(latency_ms) AS total_latency
FROM traffic_gen
GROUP BY is_error;
```

## Rust DataStream / Source V2 编程接入

在原生 Rust 流处理应用中，可以直接通过 `DatagenSource`、`DatagenOptions` 与 `DatagenSplit` 构建有界或无界 Source V2 数据源。

### 分片切分与轮询机制（`DatagenSplit`）

当 `DatagenOptions::splits` 设为 $K$（$K \ge 1$），结束边界 `end = number_of_rows.unwrap_or(u64::MAX)` 时：
1. **分片生成**：`create_enumerator()` 生成 `0..min(K, end)` 共 $\min(K, \text{end})$ 个 `DatagenSplit`，其中第 `i` 个分片的初始状态为 `DatagenSplit { id: i.to_string(), next: i, end, step: K }`。
2. **交错推进与轮转**：若单个 `DatagenReader` 被分配了多个分片，每次 `poll_next` 产出队首分片 `row_at(s.next)` 后，令 `s.next = s.next.saturating_add(s.step)`；若 `s.next >= s.end` 则弹出已完成分片，否则调用 `splits.rotate_left(1)` 轮转至下一个分片，从而严格按 `0, 1, 2, ...` 的全局顺序交替输出。
3. **状态快照**：调用 `reader.snapshot_state(checkpoint_id)` 会克隆队列中所有尚未完成的 `DatagenSplit` 及其最新 `next` 游标；故障恢复时将快照分片重新交还 `add_splits` 即可无重无漏地接续生成。

### 完整 Rust 代码示例

```rust
use flink_connectors::{
    CollectingReaderOutput, DatagenOptions, DatagenSource, InputStatus, Source, SourceReader,
    SplitEnumerator,
};
use flink_table_common::{Column, LogicalType, Schema};

fn consume_datagen_splits() -> rh_common_error::Result<()> {
    // 1. 定义生成表结构
    let schema = Schema::new(vec![
        Column::new("id", LogicalType::Int).not_null(),
        Column::new("user_name", LogicalType::VarChar),
        Column::new("active", LogicalType::Boolean),
    ]);

    // 2. 配置有界生成 4 行、起始种子 1001、切分为 2 个并行分片
    // 若需持续无界生成流，将 number_of_rows 设为 None 即可
    let source = DatagenSource::new(
        schema,
        DatagenOptions {
            number_of_rows: Some(4),
            rows_per_second: 100_000,
            seed: 1001,
            splits: 2,
        },
    )?;

    // 3. 创建分片枚举器与读取器，并将分片分配给读取器
    let mut enumerator = source.create_enumerator()?;
    let mut reader = source.create_reader()?;
    enumerator.start()?;
    reader.start()?;

    loop {
        let assignment = enumerator.handle_split_request(0)?;
        let is_done = matches!(assignment, flink_connectors::SplitAssignment::NoMoreSplits);
        assignment.assign_to(&mut reader)?;
        if is_done {
            break;
        }
    }

    // 4. 拉取数据并可在任意时刻通过 snapshot_state 保存未读分片位点
    let mut output = CollectingReaderOutput::new();
    while output.records.len() < 4 {
        match reader.poll_next(&mut output)? {
            InputStatus::MoreAvailable => {}
            InputStatus::NothingAvailable => std::thread::sleep(std::time::Duration::from_micros(20)),
            InputStatus::EndOfInput => break,
        }
    }

    assert_eq!(output.records.len(), 4);
    assert_eq!(output.records[0].value, source.row_at(0));
    reader.close()?;
    enumerator.close()?;
    Ok(())
}
```

## 实跑验证

DataGen 连接器已通过 `flink-sql-client` 端到端 DDL 实时生成查询验证，以及 `flink-connectors` 多分片与全表扫描一致性单元测试（`connector_tests::datagen_splits_match_table`，验证多 `DatagenSplit` 交错读取输出与 `DatagenTableSourceFactory` 表扫描结果逐行完全相等）：

![DataGen 连接器实测：SQL DDL 实时数据生成与分片校验](../../assets/screenshots/conn_datagen_real.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [Socket 文本流连接器](socket.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
- [DataStream API V2 开发指南](../../dev/datastream-v2/overview.md)
