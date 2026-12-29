# SQL 参考、SQL Client 与 SQL Gateway 指南

本文档汇总了 Rust-Flink 原生 SQL 引擎支持的语法规范（DDL、DML、DQL、窗口聚合、四类流式 Join 与内置函数），并详细介绍如何使用命令行工具 **`flink-sql-client`**（内嵌模式与远端网关模式）以及如何通过 **SQL Gateway REST v2** 接口或 Rust 异步驱动接入 SQL 服务。

关于动态表、变更流（Changelog）、Catalog 与连接器协同的基础原理，请先阅读 [Table API & SQL 总览](overview.md)。

## 一、SQL 语法参考

Rust-Flink 的 SQL 词法与语法解析器关键字不区分大小写，支持使用反引号 `` `identifier` `` 或双引号 `"identifier"` 转义保留字标识符，使用单引号 `'...'` 表示字符串字面量，支持 `--` 单行注释、`/* ... */` 块注释以及 `/*+ ... */` 查询提示（Query Hint）。语法错误会精确报告从 1 开始的行号与列号。

### 1. DDL（数据定义与元数据管理）

#### 创建表（`CREATE TABLE`）

```sql
CREATE [TEMPORARY] TABLE [IF NOT EXISTS] [catalog_name.][db_name.]table_name (
  column_name data_type [NOT NULL],
  ...
  [proc_col AS PROCTIME(),]
  [WATERMARK FOR rowtime_col AS rowtime_col [- INTERVAL '<n>' time_unit],]
  [PRIMARY KEY (pk_col1, pk_col2, ...) NOT ENFORCED]
) [WITH (
  'connector' = '...',
  'key' = 'value'
)];
```

- **支持的 SQL 列数据类型**：`BOOLEAN`、`INT` / `INTEGER`、`BIGINT`、`FLOAT`、`DOUBLE`、`STRING`、`VARCHAR`、`VARCHAR(n)`、`TIMESTAMP`、`TIMESTAMP(p)`（精度 `p` 取值 `0..=9`，省略时默认为 `6`）。
- **主键声明**：`PRIMARY KEY (...) NOT ENFORCED` 会自动将所含主键列标记为 `NOT NULL`，供 Upsert 连接器（如 `jdbc`、`elasticsearch-8`、`mongodb`）、结果物化器与时态表关联（Temporal Join）识别唯一键。
- **时间属性声明**：
  - **事件时间（Event Time）**：通过 `WATERMARK FOR ts AS ts` 或带乱序延迟的 `WATERMARK FOR ts AS ts - INTERVAL '5' SECOND` 将 `TIMESTAMP` 列标记为事件时间列；
  - **处理时间（Processing Time）**：通过计算列 `pt AS PROCTIME()`（或表选项 `'proctime-column' = 'pt'`）声明非空的 `TIMESTAMP(3)` 处理时间属性列。
- **无连接器会话内存表**：省略 `WITH ('connector' = ...)` 时，表行数据直接保存在当前会话内存中，非常适合在 `flink-sql-client` 中搭配 `INSERT INTO ... VALUES` 快速验证查询逻辑。

#### 删除表、管理目录与查看元数据

在不同执行入口中可用的 DDL 与元数据管理语句如下：

| 类别 | 语句示例 | 说明 |
| --- | --- | --- |
| **删除表** | `DROP [TEMPORARY] TABLE [IF EXISTS] orders;` | 移除表定义（在 SQL Client 中同时清理会话映射） |
| **Catalog 管理** | `CREATE CATALOG [IF NOT EXISTS] c WITH ('type'='hive', ...);`<br>`DROP CATALOG [IF EXISTS] c;`<br>`USE CATALOG c;` | 带 `WITH` 的目录工厂创建在 `TableEnvironment` 中执行；SQL Client 支持 `CREATE CATALOG name;` 与 `USE CATALOG name;` 切换命名空间 |
| **Database 管理** | `CREATE DATABASE analytics;`<br>`USE analytics;` 或 `USE c.analytics;` | 创建并切换当前数据库 |
| **元数据探查** | `SHOW CATALOGS;`、`SHOW CURRENT CATALOG;`<br>`SHOW DATABASES;`、`SHOW CURRENT DATABASE;`<br>`SHOW TABLES [FROM/IN [catalog.]db];`<br>`SHOW CREATE TABLE orders;`<br>`SHOW COLUMNS FROM/IN orders;` | 查看当前会话命名空间、表列表、建表语句与字段类型结构 |
| **查看执行计划** | `EXPLAIN SELECT ...;`<br>`EXPLAIN PLAN FOR INSERT INTO ...;` | 输出查询或写入语句的逻辑执行计划文本，不会实际触发数据读写 |

---

### 2. DML（数据写入）

使用 `INSERT INTO` 向已注册的目标表写入常量行或查询结果（目标表列数与类型须与输入相容，SQL Gateway 会自动对兼容数值类型做目标列对齐转换）：

```sql
-- 1. 直接写入一行或多行字面量记录
INSERT INTO orders VALUES
  (1001, 'east', 120),
  (1002, 'west', 85);

-- 2. 从上游源表查询、过滤或聚合后写入下游目标表
INSERT INTO region_summary
SELECT region, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM orders
WHERE amount > 0
GROUP BY region;
```

---

### 3. DQL（数据查询、窗口聚合与流式 Join）

#### 基础查询与分组聚合

```sql
SELECT [/*+ LOOKUP(...) */]
  * | table_alias.* | expr [AS col_alias], ...
FROM [catalog.][db.]table_name [[AS] table_alias]
  [JOIN ...]
[WHERE boolean_predicate]
[GROUP BY group_expr1, group_expr2, ...];
```

基础查询支持列投影、表/列别名、`WHERE` 条件过滤与 `GROUP BY` 分组聚合（简单 `SELECT` 查询末尾暂不支持附加 `ORDER BY`，详见本节末兼容边界说明）。

#### 时间窗口聚合与窗口 TVF 说明

在原生 SQL 规划器与 SQL Gateway 中，滚动时间窗口通过 `GROUP BY` 子句中的 **`TUMBLE(time_col, INTERVAL '<正整数>' <单位>)`** 声明；在 `SELECT` 列表中投影相同的 `TUMBLE(...)` 表达式可输出该窗口的起始时间戳。

时间间隔单位支持（单复数均有效）：`MILLISECOND[S]`、`SECOND[S]`、`MINUTE[S]`、`HOUR[S]`、`DAY[S]`。

```sql
CREATE TABLE clicks (
  page STRING,
  views BIGINT,
  ts TIMESTAMP(3),
  WATERMARK FOR ts AS ts - INTERVAL '2' SECOND
);

-- 按页面与 10 秒事件时间滚动窗口统计总浏览量，并输出窗口起点 window_start
SELECT
  page,
  TUMBLE(ts, INTERVAL '10' SECOND) AS window_start,
  COUNT(*) AS event_cnt,
  SUM(views) AS total_views
FROM clicks
WHERE views > 0
GROUP BY page, TUMBLE(ts, INTERVAL '10' SECOND);
```

> **Rust-Flink 说明 / 兼容边界**：
> - 原生 Rust SQL 规划器与 `flink-sql-gateway` 当前采用 `GROUP BY ..., TUMBLE(time_col, INTERVAL '<n>' <UNIT>)` 语法表达滚动窗口（每条查询的 `GROUP BY` 最多包含一个 `TUMBLE`），**暂未在原生 SQL 解析器中支持 Apache Flink 2.0.0 的 `TABLE(TUMBLE / HOP / CUMULATE(TABLE ..., DESCRIPTOR(...), ...))` 表值函数（Window TVF）形式**。
> - 如需在 Rust 代码中使用滑动窗口或允许迟到修正，可使用 [DataStream API](../datastream/overview.md#时间窗口与迟到处理window) 的 `SlidingEventTimeWindows` 与 `WindowOperator`；如需直接运行包含完整 Apache Calcite Window TVF 的存量 Java Flink 2.0 SQL 作业，可通过 [Java JAR 兼容模式](../java-jar/overview.md) 提交运行。

#### 四类流式 Join

SQL 规划器与表运行时完整支持四类流式关联，可根据双流更新特性与时间语义选型：

| Join 类型 | SQL 语法特征 | 支持的连接方向 | 核心语义与状态清理机制 |
| --- | --- | --- | --- |
| **1. Regular Join**（普通双流连接） | `FROM a [INNER \| LEFT \| RIGHT \| FULL] [OUTER] JOIN b ON a.id = b.id [AND ...]` | `INNER`、`LEFT`、`RIGHT`、`FULL` | 双侧均支持 `+I`/`-U`/`+U`/`-D` 变更与外连接自动回撤补空；运行时 `StreamingJoinOperator` 支持按处理时间分别为左右两侧配置 State TTL |
| **2. Interval Join**（时间区间连接） | `ON a.id = b.id AND a.ts BETWEEN b.ts - INTERVAL '5' SECOND AND b.ts + INTERVAL '2' MINUTE` | `INNER`、`LEFT`、`RIGHT`、`FULL` | 仅接收双侧只插入（Insert-only）流，要求两侧具备同类型事件时间或处理时间属性；窗口过期后自动清理双侧状态 |
| **3. Temporal Join**（事件时间时态表连接） | `FROM orders o [LEFT] JOIN rates FOR SYSTEM_TIME AS OF o.ts AS r ON o.id = r.id` | `INNER`、`LEFT` | 左表使用**事件时间列** `o.ts`，按订单发生时刻匹配右表当时生效的历史版本；右表必须声明 `PRIMARY KEY` 且等值键覆盖全部主键列，随水位线推进清理被取代的旧版本 |
| **4. Lookup Join**（处理时间维表连接） | `FROM orders o [LEFT] JOIN dim FOR SYSTEM_TIME AS OF o.pt AS d ON o.id = d.id` | `INNER`、`LEFT` | 左表使用**处理时间列** `o.pt` 实时查询外部维表；可通过 `/*+ LOOKUP(...) */` 提示开启异步并发、LRU 缓存与缺失重试 |

**异步维表关联（`LOOKUP` Hint）完整写法示例**：

```sql
SELECT /*+ LOOKUP(
    'table' = 'd',
    'async' = 'true',
    'cache' = 'PARTIAL',
    'max-rows' = '1000',
    'ttl' = '1 h',
    'retry-predicate' = 'lookup-miss',
    'retry-strategy' = 'fixed_delay',
    'fixed-delay' = '250 ms',
    'max-attempts' = '3'
  ) */
  o.id, o.amount, d.price
FROM orders o
LEFT JOIN dim_products FOR SYSTEM_TIME AS OF o.pt AS d
  ON o.product_id = d.id AND o.region = d.region;
```

> **Rust-Flink 说明 / 兼容边界**：
> - 上述四类流式 Join 的 SQL 解析、等值键提取、变更流（Changelog Mode）推导与 `EXPLAIN` 物理计划生成已在 `flink_table_planner::Planner` 中完整提供，且流式算子（`StreamingJoinOperator`、`IntervalJoinOperator`、`TemporalRowTimeJoinOperator`、`AsyncLookupJoinRunner`）支持在 Rust 应用中直接处理变更记录并执行检查点保存与恢复。
> - 当前 **`flink-sql-gateway` 的有界内存查询引擎**仅直接执行单表扫描、过滤投影、分组聚合与 `TUMBLE` 窗口聚合，**尚未在 SQL Gateway 会话中直接执行多表 Join 物理节点**；此外，内置维表 `LookupFunction` 当前面向内存维表或测试查询服务，生产环境维表富化建议结合 DataStream 有状态连接或 JDBC 批量管道实现。

---

### 4. 内置运算符与函数速查

| 分类 | 支持的运算符 / 函数 | 语义与注意事项 |
| --- | --- | --- |
| **算术运算符** | `+`（正号/加法）、`-`（负号/减法）、`*`（乘法）、`/`（除法） | 支持括号 `(...)` 调整优先级 |
| **比较运算符** | `=`、`!=`（或 `<>`）、`<`、`<=`、`>`、`>=`、`col BETWEEN low AND high` | 不支持连续链式比较（如 `a < b < c`）；本地 `TableEnvironment::execute_sql` 的 `WHERE` 还支持 `IS NULL` / `IS NOT NULL` |
| **逻辑运算符** | `NOT`、`AND`、`OR` | 优先级依次为 `NOT` > `AND` > `OR` |
| **聚合函数** | `COUNT(*)`、`COUNT(expr)`、`SUM(expr)`、`MIN(expr)`、`MAX(expr)`、`AVG(expr)` | `COUNT(*)` 统计所有行；其余聚合函数自动忽略 `NULL` 值。整数 `SUM` 自动拓宽为 `BIGINT`，浮点 `SUM` 与 `AVG` 返回 `DOUBLE` |
| **时间与窗口函数** | `PROCTIME()`、`INTERVAL '<n>' <UNIT>`、`TUMBLE(time_col, INTERVAL ...)` | `PROCTIME()` 用于建表计算列；`TUMBLE` 用于事件时间滚动窗口分组与窗口起点投影 |

> **Rust-Flink 说明 / 兼容边界**：
> - 原生 Rust SQL 解析器当前聚焦于核心关系运算与聚合，**暂未内置字符串/日期标量函数库、`CAST(...)` 显式转换语法、`OVER` 开窗分析函数、嵌套子查询以及原生 SQL `CREATE FUNCTION` 语句**。如需在 Table 管道中编写自定义标量/表值/聚合逻辑，可在 Rust 中使用 [PyFlink Python Table API](../python/overview.md#1-python-table-api)，或直接提交包含 Calcite SQL + Java `ScalarFunction` 的 [Java Flink 2.0.0 JAR 作业](../java-jar/overview.md)。
> - 在简单 `SELECT` 查询末尾附加 `ORDER BY` 当前暂不支持（会返回 HTTP `400` 语法错误），排序请在下游或受支持的聚合/窗口查询中处理。

---

## 二、使用 `flink-sql-client`

`flink-sql-client` 是纯 Rust 编写的命令行 SQL 交互终端与批处理脚本执行器，底层统一通过 SQL Gateway REST v2 协议执行语句。

### 1. 命令行参数与两种启动模式

```text
flink-sql-client [embedded | gateway --endpoint <http://host:port>] [options]
```

| 选项 | 说明 |
| --- | --- |
| `embedded`（默认） | 在本机 `127.0.0.1` 随机空闲端口自动拉起内嵌 `SqlGatewayService`（自动预注册全部内置动态表连接器与 6 种格式），无需预先启动任何守护进程；不可与 `--endpoint` 同时指定 |
| `gateway --endpoint <url>` | 连接已启动的独立 SQL Gateway 服务（格式为 `http://host:port`，IPv6 主机加方括号，**末尾不要追加 `/v2`**；当前支持 HTTP，不支持 HTTPS） |
| `-i <file>`、`--init <file>` | 会话建立后预先执行的初始化 SQL 文件（例如预建公共表或设置会话属性），随后再执行 `-f`、`-e` 或进入交互终端 |
| `-f <file>`、`--file <file>` | 批量顺序执行指定 SQL 脚本文件后退出（不可与 `-e` 同时使用，遇首条错误即停止并以非零状态码退出） |
| `-e <sql>`、`--execute <sql>` | 执行命令行传入的一条或多条以 `;` 分隔的 SQL 语句后立即退出 |
| `-D <key=value>` | 设置初始会话属性（也可写作 `-Dkey=value`，可重复传入多次，如 `-D sql-client.execution.result-mode=tableau`） |
| `-h`、`--help` / `-V`、`--version` | 打印用法帮助或客户端版本号并退出 |

#### 启动示例（可直接复制运行）

在已完成构建（`cargo build --locked --release -p flink-sql-client --bins`）的源码根目录下：

```bash
# 模式 A：启动默认内嵌模式，进入 Flink SQL> 交互式 REPL 终端
./target/release/flink-sql-client

# 模式 B：单行非交互执行建表、插入与分组聚合，以带边框表格（tableau）输出结果
./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -e "CREATE TABLE sales (region STRING, amount INT); \
      INSERT INTO sales VALUES ('east', 100), ('west', 60), ('east', 40); \
      SELECT region, COUNT(*) AS cnt, SUM(amount) AS total FROM sales GROUP BY region;"

# 模式 C：连接远端已启动在 127.0.0.1:8083 的独立 SQL Gateway，先运行初始化脚本再进入交互终端
./target/release/flink-sql-client gateway \
  --endpoint http://127.0.0.1:8083 \
  -i /path/to/init_tables.sql
```

### 2. 交互式终端（REPL）命令速查

不传入 `-f` 或 `-e` 时，终端显示 `Flink SQL>` 提示符（多行未闭合语句显示续行符 `...>`，以分号 `;` 提交执行）：

| 命令 | 作用 |
| --- | --- |
| `HELP;` | 在终端打印支持的交互式命令帮助摘要 |
| `CLEAR;` | 清空当前终端屏幕输出 |
| `SET;` | 列出当前会话中显式生效的全部配置属性 |
| `SET 'key' = 'value';` | 修改当前会话属性（例如 `SET 'sql-client.execution.result-mode' = 'changelog';`） |
| `RESET 'key';` / `RESET;` | 移除单个自定义会话属性，或清空全部属性（含启动时 `-D` 传入的设置） |
| `QUIT;` 或 `EXIT;` | 关闭服务端会话并退出客户端 |

### 3. 三种查询结果展示模式（`result-mode`）

通过 `-D sql-client.execution.result-mode=<mode>` 或交互命令 `SET 'sql-client.execution.result-mode' = '<mode>';` 可随时切换显示格式：

| 模式值 | 展示效果 | 适用场景 |
| --- | --- | --- |
| `table`（默认） | 将所有增量变更在客户端物化为最终静态结果表，打印列名、记录行与总行数 | 查看聚合或清洗后的最终快照结果 |
| `changelog` | 按产生顺序逐行打印原始变更流标记（`+I[...]`、`-U[...]`、`+U[...]`、`-D[...]`），并通知服务端引擎保留聚合中间回撤过程 | 调试流式聚合回撤逻辑与中间状态演化 |
| `tableau` | 使用 ASCII 边框表格逐行渲染服务端返回的记录，底部统计 `rows in set`；包含撤回/更新记录时自动附加 `op` 列 | 批处理脚本日志归档、直观对齐查看多列数据 |

![flink-sql-client 在 tableau 模式下执行 SQL 脚本与 EXPLAIN 查询的终端输出](../../assets/screenshots/dev_sql_client_cli.png)

---

## 三、SQL Gateway REST v2 接入指南

> **重要提示**：当前默认通过 `flink-sql-client` 内置嵌入式（`embedded`）模式直接拉起 SQL Gateway，不提供开箱即用的独立 `flink-sql-gateway` 可执行文件（切勿直接执行 `cargo build --bin flink-sql-gateway`）；如需独立部署网关服务，需在自有 Rust 服务工程中封装 `SqlGatewayRestServer`。

`flink-sql-gateway` 实现了兼容 Apache Flink SQL Gateway REST v2 核心会话与异步操作模型的 HTTP 服务。每个打开的会话拥有完全隔离的 `TableEnvironment` 与先进先出（FIFO）异步语句执行队列。

### 1. 启动独立的 SQL Gateway 服务

如需为多客户端或微服务提供常驻的远端 SQL Gateway 端点（例如监听 `127.0.0.1:8083`），可在 Rust 服务工程中绑定 `SqlGatewayRestServer`（若使用 `flink-dist` 打包的 `bin/sql-gateway.sh`，将编译出的可执行文件命名为 `flink-sql-gateway` 放入 `$FLINK_BIN_DIR` 或 `lib/` 即可由脚本托管启停）：

```rust
use flink_sql_gateway::{SqlGatewayRestServer, SqlGatewayService};
use std::net::SocketAddr;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = "127.0.0.1:8083".parse()?;
    let service = SqlGatewayService::new();
    let server = SqlGatewayRestServer::bind(addr, service).await?;
    println!("SQL Gateway REST v2 listening on http://{}", server.local_addr());
    tokio::signal::ctrl_c().await?;
    server.shutdown().await;
    Ok(())
}
```

### 2. REST v2 完整端点清单

| HTTP 方法与路径 | 请求体（JSON） | 成功响应示例 | 用途 |
| --- | --- | --- | --- |
| `GET /v2/info` | 空 | `{"productName":"Apache Flink","version":"2.0.0"}` | 查询网关产品标识与协议版本 |
| `POST /v2/sessions` | `{"sessionName":"demo","properties":{...}}`（可为空） | `{"sessionHandle":"<uuid>"}` | 创建独立 SQL 会话 |
| `DELETE /v2/sessions/:sid` | 空 | `{"status":"CLOSED"}` | 关闭会话并释放其内存表与操作句柄 |
| `POST /v2/sessions/:sid/statements` | `{"statement":"SELECT ...","executionConfig":{...}}` | `{"operationHandle":"<uuid>"}` | 异步提交单条 SQL 语句 |
| `GET /v2/sessions/:sid/operations/:oid/status` | 空 | `{"status":"FINISHED"}` | 查询操作状态（`RUNNING` / `FINISHED` / `CANCELED` / `CLOSED` / `ERROR`） |
| `GET /v2/sessions/:sid/operations/:oid/result/:token` | 空（支持查询参数 `?maxRows=1000&rowFormat=JSON` 或 `PLAIN_TEXT`） | 含 `resultType`（`NOT_READY` / `PAYLOAD` / `EOS`）、`results` 与 `nextResultUri` | 从令牌 `0` 开始分页拉取结果集，直至返回 `EOS`（无 `nextResultUri`） |
| `POST /v2/sessions/:sid/operations/:oid/cancel` | 空 | `{"status":"CANCELED"}` | 取消运行中或待拉取的查询操作 |
| `DELETE /v2/sessions/:sid/operations/:oid/close` | 空 | `{"status":"CLOSED"}` | 关闭已完成操作并释放结果缓冲区 |

### 3. 使用 `curl` 走通 REST v2 全链路

假设 SQL Gateway 已监听在 `http://127.0.0.1:8083`，可在终端依次复制执行以下命令完成会话创建、建表查询与分页取数：

```bash
GW="http://127.0.0.1:8083"

# 1. 查看网关信息并打开一个新会话
curl -fsS "$GW/v2/info"
SID=$(curl -fsS -X POST "$GW/v2/sessions" \
  -H 'Content-Type: application/json' \
  -d '{"sessionName":"rest-demo","properties":{"sql-client.execution.result-mode":"changelog"}}' \
  | sed -E 's/.*"sessionHandle":"([^"]+)".*/\1/')
echo "Session Handle: $SID"

# 2. 在该会话中创建表并插入测试数据
curl -fsS -X POST "$GW/v2/sessions/$SID/statements" \
  -H 'Content-Type: application/json' \
  -d '{"statement":"CREATE TABLE metrics (host STRING, cpu INT)"}'

curl -fsS -X POST "$GW/v2/sessions/$SID/statements" \
  -H 'Content-Type: application/json' \
  -d '{"statement":"INSERT INTO metrics VALUES (\u0027node-1\u0027, 40), (\u0027node-1\u0027, 70)"}'

# 3. 提交聚合查询并读取第 0 页结果
OID=$(curl -fsS -X POST "$GW/v2/sessions/$SID/statements" \
  -H 'Content-Type: application/json' \
  -d '{"statement":"SELECT host, SUM(cpu) AS total_cpu FROM metrics GROUP BY host"}' \
  | sed -E 's/.*"operationHandle":"([^"]+)".*/\1/')

# 等待操作完成后拉取 token=0 的 JSON 结果页
curl -fsS "$GW/v2/sessions/$SID/operations/$OID/status"
curl -fsS "$GW/v2/sessions/$SID/operations/$OID/result/0?maxRows=100&rowFormat=JSON"

# 4. 释放操作句柄并关闭会话
curl -fsS -X DELETE "$GW/v2/sessions/$SID/operations/$OID/close"
curl -fsS -X DELETE "$GW/v2/sessions/$SID"
```

### 4. 在 Rust 应用中使用 JDBC 风格驱动

除了直接拼接 HTTP 请求外，Rust 应用程序可以使用内置的 `flink-sql-jdbc-driver` 客户端库，以熟悉的连接（`FlinkConnection`）、预编译参数绑定（`FlinkPreparedStatement`）与向前游标（`FlinkResultSet`）访问 SQL Gateway：

- **标准连接串格式**：`jdbc:flink://host:port[/catalog[/database]][?key1=val1&key2=val2]`
  例如：`jdbc:flink://127.0.0.1:8083/default_catalog/default_database?sql-client.execution.result-mode=changelog`

```rust
use flink_sql_jdbc_driver::{FlinkDriver, Properties, Result};

async fn query_gateway() -> Result<()> {
    let url = "jdbc:flink://127.0.0.1:8083/default_catalog/default_database";
    let conn = FlinkDriver::connect(url, Properties::new()).await?;

    let stmt = conn.create_statement()?;
    stmt.execute_update("CREATE TABLE orders (id INT NOT NULL, region STRING)").await?;
    stmt.execute_update("INSERT INTO orders VALUES (1, 'east'), (2, 'west'), (3, 'east')").await?;

    // 使用 ? 占位符安全绑定字面量参数（下标从 1 开始），并按每页 2 行分页拉取
    let mut prep = conn.prepare_statement("SELECT id, region FROM orders WHERE id >= ?")?;
    prep.set_i32(1, 2)?;
    prep.set_fetch_size(2)?;

    let rs = prep.execute_query().await?;
    while rs.next().await? {
        println!(
            "kind={:?}, id={}, region={:?}",
            rs.row_kind(),
            rs.get_i32(1)?,
            rs.get_string("region")?
        );
    }

    rs.close().await?;
    prep.close().await?;
    stmt.close().await?;
    conn.close().await
}
```

> **Rust-Flink 说明 / 兼容边界**：`flink-sql-jdbc-driver` 是面向 Rust 异步生态的客户端驱动库，**不生成实现 Java `java.sql.Driver` 接口的 `.jar` 驱动包**（Java 应用请直接通过上文的 SQL Gateway REST v2 标准 HTTP 接口接入）。此外，每个 SQL Gateway 会话维护各自独立的 `TableEnvironment`，不同会话之间不共享未绑定外部持久化连接器的会话内存表。

---

## 下一步

- **[Table API & SQL 总览](overview.md)**：查看 Rust Table API 表达式 DSL、`StatementSet`、`HiveCatalog` 与动态表连接器矩阵。
- **[连接器与数据格式总览](../../connectors/overview.md)**：查阅 Kafka、JDBC、PostgreSQL/MariaDB CDC、MinIO/S3、MongoDB、Elasticsearch 与 Pulsar 的完整 `WITH` 建表参数。
- **[快速入门与本地安装](../../try-flink/local_installation.md)**：在本地用 `datagen` 与 `filesystem` 跑通第一条端到端 SQL 管道。
