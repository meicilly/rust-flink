# Table API 与 SQL 概览

使用 Table API，可以在 Rust 程序中对有界数据进行过滤、投影和分组聚合。使用 SQL，可以根据目录中的表定义生成并查看查询计划。对于持续到达的插入、更新和删除记录，表运行时提供了增量聚合、事件时间窗口、流式 Join 和变更流物化算子。

> **M10 全量里程碑已正式签收**。本阶段的 Table 与 SQL 功能包括[四类流式 Join](joins.md)、[目录工厂与 HiveCatalog](hive_catalog.md)、[SQL 客户端与 JDBC 风格驱动](sql_client_and_jdbc.md)。**M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。

## Table API 与 SQL 的组成

Rust-Flink 的 Table API 与 SQL 分为四层。下列四个核心模块随三期 M6-Step1（2026-12-27）交付。

| 层次 | 模块 | 主要职责 |
| --- | --- | --- |
| 公共类型 | [`flink-table-common`](../../../crates/flink-table-common/src/lib.rs) | 定义逻辑类型、变更行、表结构和目录接口。 |
| Table API | [`flink-table-api`](../../../crates/flink-table-api/src/lib.rs) | 管理本地会话、目录工厂、内存目录和 HiveCatalog，使用 Rust 表达式查询有界表。 |
| SQL 规划器 | [`flink-table-planner`](../../../crates/flink-table-planner/src/lib.rs) | 解析 SQL，校验表名与列名，推导类型，优化逻辑计划并生成物理计划。 |
| 表运行时 | [`flink-table-runtime`](../../../crates/flink-table-runtime/src/lib.rs) | 编解码二进制行和键，逐条处理变更记录及水位线。 |

`Table::execute` 同步返回本地查询结果。`Planner::plan_exec` 异步生成物理计划，调用方仍需安排执行。

[SQL Gateway](../../../crates/flink-sql-gateway/src/lib.rs) 随三期 M6-Step2 交付，提供有界 SQL 执行和 REST v2 会话接口。可用 [`flink-sql-client`](../../../crates/flink-sql-client/src/lib.rs) 在终端提交语句，也可用 [`flink-sql-jdbc-driver`](../../../crates/flink-sql-jdbc-driver/src/lib.rs) 在 Rust 程序中绑定参数、取消查询和分页读取结果。

## 表结构与变更行

`Schema` 按顺序保存一组 `Column`。`Column::new(name, data_type)` 创建可空列，调用 `not_null()` 可将其声明为非空列。`Schema::with_primary_key` 指定主键列名，`with_watermark_column` 指定水位线列名，`index_of` 按名称查找从 0 开始的列下标。

`LogicalType` 描述列的类型，`FieldValue` 保存行中该列的实际值。空值统一用 `FieldValue::Null` 表示。

| 逻辑类型 | 非空字段值 |
| --- | --- |
| `Boolean` | `Boolean(bool)` |
| `TinyInt`、`SmallInt`、`Int`、`BigInt` | `TinyInt(i8)`、`SmallInt(i16)`、`Int(i32)`、`BigInt(i64)` |
| `Float`、`Double` | `Float(f32)`、`Double(f64)` |
| `VarChar`、`VarBinary` | `VarChar(String)`、`VarBinary(Vec<u8>)` |
| `Timestamp { precision: u8 }` | `Timestamp(i64)` |
| `Decimal { precision: u8, scale: u8 }` | 当前没有对应的非空 `FieldValue` 变体。 |

`RowData` 包含变更类型 `kind` 和字段列表 `fields`。`RowData::insert(fields)` 构造插入行，`RowData::with_kind(kind, fields)` 可以指定任意一种 `RowKind`。下表列出了 `RowKind::short_string()` 返回的标记。

| `RowKind` | 编码字节 | 标记 | 含义 |
| --- | --- | --- | --- |
| `Insert` | 0 | `+I` | 插入一行。 |
| `UpdateBefore` | 1 | `-U` | 撤回更新前的行。 |
| `UpdateAfter` | 2 | `+U` | 加入更新后的行。 |
| `Delete` | 3 | `-D` | 删除一行。 |

## 使用 Table API

### 创建表并查询

下面的程序按门店统计金额大于 0 的订单。`from_values` 校验表结构、字段数量、类型和可空性。`filter` 只保留条件为真的行，因此金额为空的订单不参与分组。

```rust
use flink_table_api::{
    col, lit, Column,
    FieldValue::{BigInt, Int, Null},
    LogicalType, Result, RowData, Schema, TableEnvironment,
};

fn main() -> Result<()> {
    let env = TableEnvironment::new();
    let schema = Schema::new(vec![
        Column::new("shop_id", LogicalType::Int).not_null(),
        Column::new("amount", LogicalType::BigInt),
    ]);
    let orders = env.from_values(
        schema,
        vec![
            RowData::insert(vec![Int(7), BigInt(3)]),
            RowData::insert(vec![Int(9), Null]),
            RowData::insert(vec![Int(7), BigInt(5)]),
        ],
    )?;

    let totals = orders
        .filter(col("amount").gt(lit(0_i64)))?
        .group_by([col("shop_id")])
        .aggregate([col("amount").sum().alias("total")])?;
    let result = totals.execute();
    assert_eq!(result.rows(), &[RowData::insert(vec![Int(7), BigInt(8)])]);
    Ok(())
}
```

### 构造表达式和读取结果

`Table` 是不可变快照。Table API 的[表达式 DSL](../../../crates/flink-table-api/src/expression.rs) 使用 `col` 引用列，使用 `lit` 或 `null_lit` 构造字面量。这些函数返回 `Expression`，可以组合算术、比较、逻辑运算和空值判断。例如，`orders.select([col("amount").mul(2_i64).alias("doubled")])?` 返回只有一列的新表。标量投影保留输入行的 `RowKind`。

`group_by` 返回 `GroupedTable`。调用 `aggregate` 时只需传入聚合表达式，结果中分组列排在聚合列之前。支持 `sum`、`count`、`min`、`max` 和 `avg`。`col("amount").count()` 只统计非空金额，`lit(1).count()` 统计所有行。对有界变更流聚合时，先按完整字段匹配并撤回旧行，再计算结果。

`Table::execute()` 返回的 `TableResult` 状态为 `ExecutionStatus::Finished`。可以通过 `schema()`、`row_count()` 和 `rows()` 查看结果，通过 `collect()` 取得 `Vec<RowData>`，或通过 `print()` 打印带变更标记的表格。

### 管理目录和写入结果

`TableEnvironment::new()` 创建默认的 `InMemoryCatalog`。默认目录和数据库分别为 `default_catalog` 和 `default_database`。可以使用 `register_catalog` 注册其他目录，再用 `use_catalog` 和异步的 `use_database` 切换当前目录和数据库。

环境的 [`CatalogRegistry`](../../../crates/flink-table-api/src/catalog/factory.rs) 已注册 `generic_in_memory` 和 `hive` 两种目录工厂。可通过 `env.create_catalog(name, options)?` 或 `CREATE CATALOG ... WITH (...)` 创建并注册目录。要在重启后重新使用数据库、表和分区定义，请参阅 [HiveCatalog 的本地文件与重启恢复](hive_catalog.md#本地文件与重启恢复)。

- `ObjectIdentifier` 由目录名、数据库名和对象名组成。`TableEnvironment::resolve_path` 接受 `table`、`database.table` 和 `catalog.database.table` 三种路径。
- `Catalog` 提供 `create_database`、`list_databases`、`create_table`、`get_table`、`list_tables` 和 `drop_table` 等异步方法。`CatalogTable` 保存表结构、字符串选项和可选注释。未配置连接器的表将行数据保存在本地会话中。配置了 `connector` 的表通过已注册的[动态表连接器](../../connectors/table/overview.md)读写数据。克隆执行环境时，两个实例共享同一会话。
- `env.from_table(path).await?` 读取表的当前快照。`create_temporary_view` 创建的同名临时视图优先于目录中的表，不能作为写入目标。

写入单个已有目标表时，可以调用 `totals.execute_insert("totals").await?`。要一起校验多项写入，可使用 [`StatementSet`](../../../crates/flink-table-api/src/environment.rs)。下面的异步函数将全部门店的汇总结果写入 `totals`，同时将合计金额至少为 10 的门店写入 `large_totals`。

```rust
use flink_table_api::{col, CatalogTable, Result, Table, TableEnvironment, TableResult};

async fn save_totals(env: &TableEnvironment, totals: &Table) -> Result<TableResult> {
    let definition = CatalogTable::new(totals.schema().clone(), Default::default());
    env.create_table("totals", definition.clone()).await?;
    env.create_table("large_totals", definition).await?;

    let mut statements = env.create_statement_set();
    statements.add_insert("totals", totals)?;
    statements.add_insert("large_totals", totals.filter(col("total").gte(10_i64))?)?;
    statements.execute().await
}
```

`add_insert` 在登记时解析目标路径。`execute` 取出待执行的写入，校验所有目标和输入行后再追加数据。返回结果只有一行，按目标表首次出现的顺序列出各表写入的行数，类型为 `BIGINT`。同一目标的多次写入合并计数。传入前例的汇总表时，两个计数依次为 1 和 0。

## 使用 SQL

可以根据需要选择以下入口。

| 需求 | 入口 |
| --- | --- |
| 在本地会话中管理目录、创建或删除表、写入数据、执行单表投影和过滤 | [`TableEnvironment::execute_sql` 和 `execute_sql_async`](../../../crates/flink-table-api/src/environment/sql.rs)，每次执行一条语句。 |
| 校验 SQL，查看聚合、窗口或 Join 的查询计划 | [`Planner::plan_sql` 和 `plan_exec`](#查看和优化计划)，从指定目录读取元数据。 |
| 在终端中交互式查询或运行脚本 | [启动 SQL 客户端](sql_client_and_jdbc.md#启动-sql-客户端)，使用内嵌 Gateway 或通过 `--endpoint` 连接已启动的服务。 |
| 从 Rust 应用访问 Gateway | [JDBC 风格驱动](sql_client_and_jdbc.md#在-rust-中使用-jdbc-风格驱动)，使用 `FlinkDriver::connect` 打开独立会话。 |

### 支持的语法

以下语法适用于 SQL 规划器。词法分析器 [`Lexer`](../../../crates/flink-table-planner/src/lexer.rs) 识别关键字、标识符、字面量、运算符、`--` 行注释、块注释和 `/*+ ... */` 提示。关键字不区分大小写。可以用反引号或双引号引用标识符，用单引号表示字符串。递归下降解析器 [`Parser`](../../../crates/flink-table-planner/src/parser.rs) 每次接受一条语句，末尾可以带分号。`parse_sql(sql)` 返回 `Result<Statement>`，词法和语法错误会标出从 1 开始的行号和列号。

以下示例应分别解析。第一条语句定义订单表，第二条语句按门店和 10 秒滚动窗口汇总订单金额。

```sql
CREATE TABLE orders (
    shop_id INT NOT NULL,
    amount BIGINT,
    ts TIMESTAMP(3)
);
```

```sql
SELECT shop_id, SUM(amount) AS total
FROM orders
WHERE amount > 0
GROUP BY shop_id, TUMBLE(ts, INTERVAL '10' SECOND);
```

- `CREATE TABLE` 支持 `INT`、`INTEGER`、`BIGINT`、`FLOAT`、`DOUBLE`、`BOOLEAN`、`STRING`、`VARCHAR`、`VARCHAR(n)` 和 `TIMESTAMP`。`TIMESTAMP(p)` 的精度范围为 0 至 9，省略精度时取 6。列可以指定 `NOT NULL`。可选的 `WITH` 子句接受字符串键值对，规划器将其保存在表选项中。
- 建表时可用 `PRIMARY KEY (shop_id) NOT ENFORCED` 声明主键，用 `WATERMARK FOR ts AS ts` 或 `WATERMARK FOR ts AS ts - INTERVAL '2' SECOND` 标识事件时间列，用 `pt AS PROCTIME()` 声明处理时间属性。主键列标记为非空。`Schema` 记录水位线列名，不保存水位线生成表达式。
- `SELECT` 支持单表读取和多表 `JOIN ... ON`，可使用 `*`、带表别名的 `o.*`、列引用、`AS` 别名、算术与比较表达式，以及 `AND`、`OR`、`NOT`。`WHERE` 和 `GROUP BY` 均可省略。规划器识别 `SUM`、`COUNT`、`MIN`、`MAX`、`AVG` 和 `COUNT(*)`。
- `GROUP BY` 最多包含一个 `TUMBLE`。时间列必须为 `TIMESTAMP`，间隔为单引号中的正整数。单位支持 `MILLISECOND`、`SECOND`、`MINUTE`、`HOUR`、`DAY` 及其复数形式，规划时转换为毫秒。
- `INSERT INTO` 接受查询或一组值。例如，`INSERT INTO totals SELECT shop_id, SUM(amount) FROM orders GROUP BY shop_id` 和 `INSERT INTO totals VALUES (7, 8), (9, 4)` 都要求目录中已有列数和类型相容的目标表。

### 查看和优化计划

[`Planner`](../../../crates/flink-table-planner/src/planner.rs) 使用传入的 `Catalog` 查找表。未限定数据库的表名使用该目录的默认数据库。`from_values` 创建的表不会自动登记到目录中。规划 `CREATE TABLE` 也只生成建表计划。查询前应通过 `TableEnvironment::create_table` 或 `Catalog::create_table` 登记表定义。

下面的函数接收已登记 `orders` 的目录，返回按门店汇总金额的物理计划文本。`explain()` 同样适用于逻辑计划。

```rust
use flink_table_api::{Catalog, Result};
use flink_table_planner::Planner;

async fn explain_totals(catalog: &dyn Catalog) -> Result<String> {
    let planner = Planner::new(catalog);
    let sql = "SELECT shop_id, SUM(amount) AS total FROM orders \
               WHERE amount > 0 GROUP BY shop_id";
    let plan = planner.plan_exec(sql).await?;
    Ok(plan.explain())
}
```

`plan_sql(sql).await?` 生成未经优化的逻辑计划 `RelNode`。`plan_exec(sql).await?` 在此基础上依次应用两条[默认优化规则](../../../crates/flink-table-planner/src/optimizer.rs)，再转换为物理计划 `ExecNode`。

1. `PushFilterIntoTableScanRule` 执行**谓词下推**。它拆分由 `AND` 连接的条件，把可以下推的条件写入扫描节点的 `pushed_filters`。经过投影时只映射无歧义的直接列引用，保留完整的 `OR` 条件，不跨越聚合节点下推。
2. `PruneColumnsRule` 执行**列裁剪**。它从输出列反向查找所需的输入列，在扫描节点的 `projected_columns` 中保留过滤、分组、聚合和窗口时间所用的列。在上面的函数中，扫描只需读取 `shop_id` 和 `amount`。如果改为前面的窗口查询，还要读取 `ts`。

也可以调用 `RelNode::to_exec` 直接转换已有的逻辑计划。该方法不会自动运行优化规则。主要节点的对应关系如下。

| 逻辑节点 | 对应的物理节点 |
| --- | --- |
| `LogicalTableScan` | `StreamExecTableSourceScan` |
| `LogicalProject` 和未下推的 `LogicalFilter` | `StreamExecCalc`，相邻的投影和输入过滤可合并计算。 |
| `LogicalAggregate`、`LogicalWindowAggregate` | `StreamExecGroupAggregate`、`StreamExecWindowAggregate` |
| [`LogicalJoin`](../../../crates/flink-table-planner/src/stream_physical_join.rs) | 依照连接策略生成 `StreamPhysicalJoin`、`StreamPhysicalIntervalJoin`、`StreamPhysicalTemporalJoin` 或 `StreamPhysicalLookupJoin`。 |
| `LogicalValues`、`LogicalSink` | `StreamExecValues`、`StreamExecSink` |
| `LogicalCreateTable` | `CreateTable` |

对于多表查询，规划器从 `ON` 中提取跨表等值键，校验时间属性和主键，再推导输出可能包含的变更类型。可以从 `explain()` 的 `equiKeys`、`nonEquiCondition` 和 `outputChangelog` 查看这些信息。详见[流式 Join 的表定义和计划](joins.md#准备表和查看计划)。

## 处理变更流

### 二进制行与键

[`BinaryRowData::encode(&row, &schema)`](../../../crates/flink-table-runtime/src/binary.rs) 按表结构编码一行。行头包含 1 字节的 `RowKind`、4 字节的大端序字段数和空值位图。位图从低位到高位依次标记各列，置 1 表示 `NULL`。行头补零到 8 字节边界，每列占用一个 8 字节的固定槽。长度不超过 7 字节的字符串或二进制值直接存入槽中，较长的值由偏移量和长度定位。

`BinaryRowData::from_bytes(data, &schema)` 校验布局后可按列读取，`decode()` 还原整行。表结构由调用方提供。

键编码是确定性的。对同一行，`binary.encode_key(&[0, 2])` 与 [`encode_key(&row, &[0, 2])`](../../../crates/flink-table-runtime/src/key.rs) 生成相同的键。编码只取指定列，按给定顺序排列，忽略 `RowKind`，并分别统一浮点正负零和各类 NaN 的表示。在固定表结构下，按键字节升序排列时空值在前。

### 过滤、投影和分组聚合

使用 `CalcOperator::new(predicate, projection)` 创建计算算子。`calc.process(&row)?` 先计算可选的过滤条件，再对通过过滤的行执行投影。条件为假或空值时返回 `None`。省略条件时保留所有行，投影为空时保留所有列。运行时表达式 `Expr::Column` 使用从 0 开始的列下标。

[`GroupAggregateOperator::new(keys, calls, generate_update_before)`](../../../crates/flink-table-runtime/src/aggregate.rs) 按键维护聚合结果。`AggregateCall::CountStar` 统计所有行，`Count(i)`、`Sum(i)`、`Min(i)` 和 `Max(i)` 忽略第 `i` 列的空值。计数返回 `BIGINT`，求和将整数扩展为 `BIGINT`，将浮点数扩展为 `DOUBLE`。

`Insert` 和 `UpdateAfter` 将输入行计入聚合，`UpdateBefore` 和 `Delete` 撤回输入行。例如，使用 `GroupAggregateOperator::new(vec![0], vec![AggregateCall::Sum(1)], true)?` 按第 0 列分组，对第 1 列求和。每次向 `process` 传入一条变更，得到如下回撤流。

| 输入（门店，金额） | 输出（门店，合计） |
| --- | --- |
| `+I (7, 3)` | `+I (7, 3)` |
| `+I (7, 5)` | `-U (7, 3)`，随后 `+U (7, 8)` |
| `-D (7, 3)` | `-U (7, 8)`，随后 `+U (7, 5)` |
| `-D (7, 5)` | `-D (7, 5)` |

已有分组的结果变化时，`generate_update_before` 决定是否先输出 `UpdateBefore`，随后输出 `UpdateAfter`。结果未变时没有输出。撤回最后一行时，算子删除分组并输出 `Delete`。

### 事件时间滚动窗口

[`TumbleWindowAggregateOperator::new(keys, calls, time_column, size_ms, offset_ms)`](../../../crates/flink-table-runtime/src/window.rs) 从指定列读取非空的 `Timestamp` 或 `BigInt` 毫秒值。`process` 更新窗口状态。调用 `advance_watermark` 推进水位线，水位线达到窗口结束时间减 1 毫秒时，算子为该窗口的每个非空分组输出一条 `Insert`，各列依次为分组键、聚合值、窗口起点和终点。

算子按窗口的触发时间判定记录是否迟到。例如，窗口 `[0, 10000)` 在水位线达到 `9999` 时触发。水位线为 `5000` 时，时间戳为 `4000` 的记录仍可参与该窗口的计算。水位线达到 `9999` 后，再收到属于该窗口的记录就会将其丢弃。`num_late_records_dropped()` 返回累计丢弃数量。时间戳为 `10000` 的记录属于下一个窗口。

### 流式 Join

选择连接方式时，先确定两侧是否会更新，以及需要查询哪个时刻的数据。

- [Regular Join](joins.md#regular-join) 处理两侧的插入、更新和删除。外连接可能撤回之前输出的补空行。可分别为两侧设置状态 TTL。
- [Interval Join](joins.md#interval-join) 只接受插入流，在给定的事件时间或处理时间区间内匹配，区间结束后清理状态。
- [Temporal Join](joins.md#temporal-join) 按左行的事件时间查找当时生效的右表版本，使用水位线触发查询并清理被取代的版本。
- [Async Lookup Join](joins.md#async-lookup-join) 在处理左行时异步查询维表，支持按输入顺序或完成顺序返回批结果，可配置超时、重试和 LRU 缓存。

两种 `FOR SYSTEM_TIME AS OF` 查询由左表的时间属性区分。事件时间选择 Temporal Join，处理时间选择 Lookup Join。后者默认采用同步计划，可用 [`LOOKUP` 提示](joins.md#lookup-hint)声明异步模式。

### 按主键物化结果

[`ChangelogSinkMaterializer`](../../../crates/flink-table-runtime/src/sink.rs) 为每个目标主键维护行版本。`new(primary_key)` 按整行匹配撤回记录，`with_input_upsert_key` 允许按上游唯一键匹配。撤回较早的非末尾版本时没有输出。撤回末尾版本时，如果仍有旧版本，算子输出恢复后的 `UpdateAfter`，否则输出 `Delete`。

主键列不能为空值。使用 `current` 按主键查找一行，或使用 `current_view()` 按主键升序读取所有可见行。分组聚合、滚动窗口和物化算子均支持 `snapshot()` 和 `restore()`。

## 与 Apache Flink 2.0.0 的兼容边界

- SQL 规划器支持上述单表查询、滚动窗口分组和四类 Join，尚不支持 `OVER` 窗口、子查询和用户自定义函数（UDF）。生成物理计划不会自动创建连接器或向分布式运行时提交作业。当前 [Gateway 有界执行引擎](../../../crates/flink-sql-gateway/src/engine/mod.rs)尚未执行四类 Join 物理节点。
- 本地 Table API 可以计算 `avg()`，SQL 规划器可以规划 `AVG`。表运行时的 `AggregateCall` 尚无独立的平均值聚合，[Gateway](../../../crates/flink-sql-gateway/src/engine/aggregate.rs) 用求和与非空计数计算平均值。二进制行格式未提供与 JVM 版 Flink 的字节级互操作保证。
- `HiveCatalog` 可以将元数据写入本地文件。[Mock Thrift Metastore](hive_catalog.md#mock-thrift-metastore) 用于测试，尚未验证与真实 Hive Metastore 的互操作性。[JDBC 和 HBase 维表查询](joins.md#连接器与外部服务)使用内存存储或 TCP Mock 查询服务，不能直接连接外部生产数据库或 HBase 集群。
- SQL 客户端和 JDBC 风格驱动通过 REST v2 访问 Gateway。驱动是 Rust 库，不提供 Java `java.sql.Driver` 的 JAR。

## 验证

M10 正式签收时，工作区有 **37 个 crate**，`crates/` 下全部 `.rs` 文件共 **161,931 行 Rust**，共 **141 个测试套件**。以下为该里程碑的验收记录。

| 检查 | M10 签收结果 |
| --- | --- |
| `cargo test --workspace` | 1,180/1,180 通过，0 失败、0 忽略 |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 全部通过 |

在工作区根目录运行以下命令，验证 [Table API](../../../crates/flink-table-api/src/tests.rs)、[SQL 语法](../../../crates/flink-table-planner/src/sql_tests.rs)、[计划转换](../../../crates/flink-table-planner/src/plan_tests.rs)和[流式表算子](../../../crates/flink-table-runtime/tests/streaming_pipeline.rs)。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-table-common -p flink-table-api -p flink-table-planner -p flink-table-runtime
```

另见 [M10 端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)。全文件共 6 项，其中 3 项分别验证流式 Join 与恢复、HiveCatalog 元数据重开、SQL 客户端和 JDBC 风格驱动访问同一 Gateway。

## 相关文档

- [流式 Join](joins.md)
- [Catalog 与 HiveCatalog](hive_catalog.md)
- [SQL 客户端与 JDBC 风格驱动](sql_client_and_jdbc.md)
- [DataStream API V2 概览](../datastream-v2/overview.md)
- [状态后端](../../ops/state/state_backends.md)
- [检查点与容错](../../ops/state/checkpoints.md)
- [指标系统与 Reporter](../../ops/metrics.md)
