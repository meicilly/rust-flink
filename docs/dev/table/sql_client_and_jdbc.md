# SQL 客户端与 JDBC 风格驱动

使用 [`flink-sql-client`](../../../crates/flink-sql-client/src/lib.rs) 可以在终端交互式执行 SQL，或在同一会话中运行初始化文件和查询脚本。要在 Rust 程序中提交 SQL、绑定参数并逐行读取结果，可以使用 [`flink-sql-jdbc-driver`](../../../crates/flink-sql-jdbc-driver/src/lib.rs)。

两者都通过 HTTP 访问 [SQL Gateway REST v2](../../../crates/flink-sql-gateway/src/rest/mod.rs)。Rust SQL Gateway 为每个会话创建独立的 `TableEnvironment`，执行有界查询。即使连接相同的服务地址，客户端和驱动各自打开的会话也不会共享会话内存表。

## 启动 SQL 客户端

可执行程序的入口是 [bin/flink-sql-client.rs](../../../crates/flink-sql-client/src/bin/flink-sql-client.rs)。在工作区根目录运行以下命令，默认在本机启动内嵌 SQL Gateway，监听 `127.0.0.1` 的空闲端口。也可以显式指定 `embedded`。

```bash
cargo run -p flink-sql-client --bin flink-sql-client -- embedded
```

如果已有 SQL Gateway，例如服务监听在 `127.0.0.1:8083`，可通过 `--endpoint` 连接。此处的 `8083` 是示例端口，应替换为实际监听端口。

```bash
cargo run -p flink-sql-client --bin flink-sql-client -- gateway --endpoint http://127.0.0.1:8083
```

`--endpoint` 可以单独使用。显式指定 `gateway` 时必须提供该参数，指定 `embedded` 时则不能提供。[客户端](../../../crates/flink-sql-client/src/gateway/http.rs)接受 `http://host:port` 形式的地址，IPv6 地址使用方括号。请勿在地址后追加 `/v2` 或会话路径。当前客户端不支持 HTTPS。

### 命令行参数

| [参数](../../../crates/flink-sql-client/src/cli/cli_options.rs) | 说明 |
| --- | --- |
| `--endpoint <url>` | 连接已启动的 Gateway，也可写成 `--endpoint=<url>`。 |
| `-i <file>`、`--init <file>` | 在当前会话中先运行初始化 SQL。随后执行脚本、命令行 SQL 或进入交互模式。 |
| `-f <file>`、`--file <file>` | 运行 SQL 文件并退出。 |
| `-e <sql>`、`--execute <sql>` | 执行一条或多条 SQL 并退出。不能和 `-f` 同时使用。 |
| `-D key=value` | 设置会话属性，可重复使用。也接受 `-Dkey=value`。 |
| `-h`、`--help` | 打印帮助并退出。 |
| `-V`、`--version` | 打印客户端版本并退出。 |

下面的命令使用客户端测试中的[初始化文件](../../../crates/flink-sql-client/tests/fixtures/init.sql)创建 `sales` 表，再运行[查询脚本](../../../crates/flink-sql-client/tests/fixtures/query.sql)，以 Tableau 模式显示三行结果。

```bash
cargo run -p flink-sql-client --bin flink-sql-client -- \
  -D sql-client.execution.result-mode=tableau \
  -i crates/flink-sql-client/tests/fixtures/init.sql \
  -f crates/flink-sql-client/tests/fixtures/query.sql
```

也可以在命令行直接写入和查询数据。每次启动程序都会打开一个新会话，所以这里再次使用 `-i` 建表。

```bash
cargo run -p flink-sql-client --bin flink-sql-client -- \
  -i crates/flink-sql-client/tests/fixtures/init.sql \
  -Dsql-client.execution.result-mode=changelog \
  -e "INSERT INTO sales VALUES (1, 'a'), (2, 'b'); SELECT COUNT(*) FROM sales"
```

## 交互式命令

没有指定 `-f` 或 `-e` 时，客户端进入交互模式（REPL）。在 `Flink SQL>` 提示符后输入 SQL，未结束的语句会显示续行提示符 `...>`。用分号 `;` 结束每条语句，一行中也可输入多条语句。

[语句分隔器](../../../crates/flink-sql-client/src/cli/sql_parser.rs)会忽略引号、反引号和注释内的分号，保留 `/*+ ... */` 提示。交互模式下，普通 SQL 错误会显示 `[ERROR]`，可以继续输入下一条语句。遇到文件结束符时，未用分号结束的交互式语句不会提交。脚本和 `-e` 允许最后一条语句省略分号，但必须闭合引号和块注释，遇到第一处错误就停止执行。

以下命令适用于内嵌模式和连接本项目 Rust Gateway 的远端模式。

| 用途 | 命令 |
| --- | --- |
| 帮助、清屏和退出 | `HELP;`、`CLEAR;`、`QUIT;` 或 `EXIT;`。退出后不再处理同一行后续的语句。 |
| 会话属性 | `SET;` 列出属性，`SET 'key' = 'value';` 设置属性。`RESET 'key';` 移除单个显式设置，`RESET;` 重置全部设置，包括启动时传入的属性。 |
| 目录与数据库 | `CREATE CATALOG other;`、`USE CATALOG other;`、`CREATE DATABASE custom;`、`USE custom;`。也可用 `USE other.custom;` 一并切换。 |
| 查看当前命名空间 | `SHOW CURRENT CATALOG;`、`SHOW CURRENT DATABASE;`、`SHOW CATALOGS;`、`SHOW DATABASES;`。 |
| 查看表 | `SHOW TABLES;`、`SHOW TABLES FROM other.custom;`、`SHOW CREATE TABLE orders;`、`SHOW COLUMNS FROM orders;`。列举表和列时，`FROM` 也可写为 `IN`。列举列需要客户端能取得表结构。 |
| 查看逻辑计划 | `EXPLAIN SELECT * FROM orders;`、`EXPLAIN PLAN FOR INSERT INTO orders VALUES (1, 'east');`。 |
| 表定义（DDL） | `CREATE TABLE`、`DROP TABLE`，支持 `TEMPORARY`，创建和删除时分别可带 `IF NOT EXISTS` 和 `IF EXISTS`。 |
| 写入与查询 | `INSERT INTO ... VALUES ...`、`INSERT INTO ... SELECT ...` 和 `SELECT ...`。 |

[交互式客户端](../../../crates/flink-sql-client/src/cli/cli_client.rs)在本地处理帮助、退出、清屏和属性命令。内嵌模式直接调用服务的会话配置接口。通过 `--endpoint` 连接当前 Rust Gateway 时，[执行器](../../../crates/flink-sql-client/src/gateway/mod.rs)在本地维护属性，在后续 SQL 请求中通过 `executionConfig` 传递。

对于当前 Rust Gateway，[客户端目录](../../../crates/flink-sql-client/src/cli/catalog.rs)维护从逻辑表名到会话内物理表名的映射。初始目录和数据库为 `default_catalog`、`default_database`。`USE CATALOG` 切换到所选目录的 `default_database`。`DROP TABLE` 移除本地名称映射，同名表重建时使用新的物理表名。

`EXPLAIN [PLAN FOR]` 根据 `SELECT` 或 `INSERT` 的子句生成逻辑计划说明，不会执行被解释的语句。要检查[流式 Join](joins.md)的物理节点和回撤推导，请使用规划器的 `plan_exec` 和 `explain()`。要通过目录工厂注册 [HiveCatalog](hive_catalog.md)，请使用 `TableEnvironment`。

## 显示查询结果

使用 `sql-client.execution.result-mode` 设置显示模式，可通过启动参数 `-D` 或会话命令 `SET` 指定。[`ResultMode`](../../../crates/flink-sql-client/src/cli/result_view.rs) 支持以下三种模式。

| 模式 | 设置值 | 显示内容 |
| --- | --- | --- |
| Table | `table`（默认） | 将变更物化为当前表，显示表格和行数。能从投影识别完整主键时按键替换，否则撤回最近一条字段完全相同的记录。 |
| Changelog | `changelog` | 逐条显示变更。`+I` 表示插入，`-U` 表示更新前，`+U` 表示更新后，`-D` 表示删除。 |
| Tableau | `tableau` | 用带边框的表格显示 Gateway 返回的各行，末尾显示 `rows in set`。出现非插入记录时会增加 `op` 列。 |

在新会话中运行下面的示例，观察每次插入后合计值如何变化。

```sql
CREATE TABLE orders (
    id INT NOT NULL,
    label STRING
);
INSERT INTO orders VALUES
    (1, 'east'),
    (2, NULL),
    (3, 'west');
SET 'sql-client.execution.result-mode' = 'changelog';
SELECT SUM(id) AS total FROM orders;
```

最后一条查询输出如下。

```text
+I[1]
-U[1]
+U[3]
-U[3]
+U[6]
```

插入第一笔订单后，合计值为 1。插入第二笔订单时，先撤回 1，再写入 3。插入第三笔订单时，先撤回 3，再写入 6。执行 `RESET 'sql-client.execution.result-mode';` 后重新查询，只显示最终结果 6。对于普通分组聚合，`changelog` 还会让 [Gateway](../../../crates/flink-sql-gateway/src/engine/aggregate.rs) 返回中间变更。客户端的 [`Executor::execute`](../../../crates/flink-sql-client/src/gateway/executor.rs) 会取完有界结果的所有分页并关闭操作，再交给客户端显示。

## 在 Rust 中使用 JDBC 风格驱动

`flink-sql-jdbc-driver` 是异步 Rust 库，提供连接、语句和结果集接口。它不提供实现 Java `java.sql.Driver` 的 JAR，无法直接用 Java 的 `DriverManager` 加载。该库连接的是 SQL Gateway，和用于[查询维表](joins.md#连接器与外部服务)的 JDBC 连接器用途不同。

### 连接串与会话

[`DriverUri::parse` 和 `FlinkDriver::parse_url`](../../../crates/flink-sql-jdbc-driver/src/flink_driver.rs) 按以下格式解析连接串。

```text
jdbc:flink://host:port[/catalog[/database]][?k=v]
```

例如，`jdbc:flink://127.0.0.1:8083/default_catalog/default_database?sql-client.execution.result-mode=changelog` 指定了目录、数据库和初始结果模式。

- 主机和端口必填，端口范围为 1 至 65535。IPv6 地址需加方括号。数据库必须跟在目录名之后。
- 多个属性用 `&` 分隔。路径和查询参数先分段再做 UTF-8 百分号解码。`%20` 表示空格，`%26` 表示值中的 `&`，字面量 `+` 保持不变。URL 中的属性键和值不能为空，解码后的键不能重复。
- `FlinkDriver::connect(url, properties).await?` 合并 URL 属性和传入的 `Properties`。两处提供同名属性会报错。`FlinkDriver::accepts_url` 仅检查 `jdbc:flink:` 前缀，完整校验由解析方法完成。

每次连接都会打开一个 Gateway 会话。[`FlinkConnection`](../../../crates/flink-sql-jdbc-driver/src/flink_connection.rs) 通过 `session_handle()` 返回会话标识符。`is_valid().await?` 检查会话是否仍然有效，`is_closed()` 查看本地关闭状态。连接的克隆共享同一会话。对任一克隆调用 `close().await?`，所有相关语句和结果集都会失效，包括已经缓存在本地的行。

### 切换目录和修改属性

`set_catalog` 和 `get_catalog` 设置和读取目录，`set_schema` 和 `get_schema` 对应数据库。`set_client_info` 修改单个属性，`get_client_info` 和 `get_client_properties` 分别读取单项和全部属性。已经创建的语句在下次执行时也会使用新的设置。

```rust
use flink_sql_jdbc_driver::{FlinkConnection, Result};

async fn configure(connection: &FlinkConnection) -> Result<()> {
    connection.set_catalog("default_catalog").await?;
    connection.set_schema("default_database").await?;
    connection
        .set_client_info("sql-client.execution.result-mode", "changelog")
        .await?;
    Ok(())
}
```

[驱动的 REST 客户端](../../../crates/flink-sql-jdbc-driver/src/rest_client.rs)根据 Gateway 的接口选择配置方式。

- 对于提供版本发现和会话配置接口的 Gateway，驱动检查是否支持 REST v2，再通过 `USE CATALOG`、`USE`、`SHOW CURRENT CATALOG` 和 `SHOW CURRENT DATABASE` 切换和查询命名空间，通过 `SET` 设置属性。
- 当前 Rust Gateway 没有版本发现和远端会话配置路由。驱动在收到相应的 `404 Unknown endpoint` 后，使用 `table.builtin-catalog-name`、`table.builtin-database-name` 保存目录名和数据库名，通过后续语句的 `executionConfig` 传递属性。**当前服务端只能解析默认物理目录和数据库**。设置其他名称后可以读回该值，但不会创建或切换服务端的物理目录。

### 提交语句和绑定参数

[`FlinkStatement`](../../../crates/flink-sql-jdbc-driver/src/flink_statement.rs) 直接提交 SQL 文本。若要重复执行同一条 SQL 并更换参数，使用 `connection.prepare_statement(sql)?` 创建 [`FlinkPreparedStatement`](../../../crates/flink-sql-jdbc-driver/src/flink_prepared_statement.rs)。

| 调用 | 返回值 |
| --- | --- |
| `execute` | 返回是否有结果集。有结果集时用 `get_result_set()` 取得。`INSERT` 返回的 `SUCCESS_WITH_CONTENT` 也会作为结果集提供。 |
| `execute_query` | 用于查询，直接返回 `FlinkResultSet`。 |
| `execute_update` | 用于 DDL 和写入。建表成功返回 0，当前有界 Gateway 的 `INSERT` 返回受影响的行数。可用 `get_update_count()` 读取最近的计数。 |

下面的函数在独立会话中创建订单表，以 `?` 绑定查询下限，每页读取一行。传入的 `url` 应指向已启动的 Gateway。

```rust
use flink_sql_jdbc_driver::{FlinkConnection, FlinkDriver, Properties, Result, SqlType};

async fn query_orders(connection: &FlinkConnection) -> Result<()> {
    let statement = connection.create_statement()?;
    statement
        .execute_update("CREATE TABLE orders (id INT NOT NULL, label STRING)")
        .await?;
    statement
        .execute_update("INSERT INTO orders VALUES (1, 'east'), (2, NULL), (3, 'west')")
        .await?;

    let mut query = connection.prepare_statement("SELECT id, label FROM orders WHERE id >= ?")?;
    query.set_i32(1, 2)?;
    query.set_fetch_size(1)?;
    let rows = query.execute_query().await?;
    assert_eq!(rows.meta_data().get_column_type(1)?, SqlType::Integer);
    while rows.next().await? {
        let id = rows.get_i32(1)?;
        let label = rows.get_string("label")?;
        println!("{:?} {id} {label:?}", rows.row_kind());
    }
    rows.close().await?;
    query.close().await?;
    statement.close().await
}

async fn run(url: &str) -> Result<()> {
    let connection = FlinkDriver::connect(url, Properties::new()).await?;
    let result = query_orders(&connection).await;
    let closed = connection.close().await;
    result.and(closed)
}
```

查询依次返回 `id = 2` 和 `id = 3`。第一行的 `label` 为 `None`，第二行为 `Some("west")`。参数编号从 1 开始，`parameter_count()` 给出占位符个数。字符串、带引号的标识符和注释中的 `?` 不占用参数位置。

用 `set_i32`、`set_i64`、`set_string`、`set_bool`、`set_null` 或 `set_value` 等方法绑定值。可以单独覆盖某个已绑定的值，也可以调用 `clear_parameters()` 清空全部绑定。下标越界或执行时仍有未绑定参数都会报错。

驱动在客户端把参数编码为 SQL 字面量，`render_sql()` 可以查看将要提交的文本。占位符只用于值，不能绑定表名、列名或 SQL 片段。服务端没有预编译句柄。`set_date`、`set_time`、`set_timestamp`、`set_bytes` 和 `set_decimal` 可以生成相应的字面量，实际执行仍受 Gateway 解析器支持范围限制。例如，当前有界规划器不接受 `VALUES` 中的 `TIMESTAMP` 字面量。

### 取消查询和分页读取

每个语句同时只管理一个操作。再次执行会关闭上一个结果集。等待首个结果页时，可以从另一个异步任务调用 `cancel().await?`。取得首个结果页后也可以取消。取消会释放当前操作，原结果集不可再读，语句仍可重用。使用完结果集、语句和连接后应分别调用 `close().await?`。

[`FlinkResultSet`](../../../crates/flink-sql-jdbc-driver/src/flink_result_set.rs) 是只能向前移动的游标。首次读取前调用 `next().await?`，返回 `true` 才能读取当前行。克隆结果集或再次调用 `get_result_set()` 得到的句柄共享游标位置。

- `set_fetch_size(n)` 设置每次请求的页大小，0 表示采用默认值 1000。`set_max_rows(n)` 限制所有页合计返回的行数，0 表示不限制。
- [分页响应](../../../crates/flink-sql-jdbc-driver/src/wire.rs)从令牌 0 开始。`NOT_READY` 表示稍后重试当前页，`PAYLOAD` 携带数据和后续令牌，`EOS` 表示结果结束。当前页读完后才请求下一页。各页的表结构必须一致。
- `row_kind()` 在游标指向有效行时返回 `Some(RowKind)`，可区分 `Insert`、`UpdateBefore`、`UpdateAfter` 和 `Delete`。未定位到行或读完后返回 `None`。
- 可用从 1 开始的列号或列标签读取字段。`get_value` 保留 `FieldValue::Null`。数值和布尔读取方法遇到空值时返回 0 或 `false`，可立即调用 `was_null()` 判断刚读取的字段是否为 SQL `NULL`。字符串、字节、时间戳和十进制读取方法遇到空值时返回 `None`。

### 结果集元数据和 SQL 类型

`rows.meta_data()` 返回 [`FlinkResultSetMetaData`](../../../crates/flink-sql-jdbc-driver/src/flink_result_set_meta_data.rs)。`get_column_count`、`get_column_label`、`is_nullable`、`get_precision` 和 `get_scale` 分别提供列数、标签、可空性、精度和小数位数。`get_column_type(i)?.code()` 返回 `SqlType` 对应的整数编码。

| `LogicalType` | `SqlType` | 编码 | 读取方法 |
| --- | --- | ---: | --- |
| `Boolean` | `Boolean` | 16 | `get_bool` |
| `TinyInt` | `TinyInt` | -6 | `get_i8` |
| `SmallInt` | `SmallInt` | 5 | `get_i16` |
| `Int` | `Integer` | 4 | `get_i32` |
| `BigInt` | `BigInt` | -5 | `get_i64` |
| `Float` | `Float` | 6 | `get_f32` |
| `Double` | `Double` | 8 | `get_f64` |
| `VarChar` | `VarChar` | 12 | `get_string` |
| `VarBinary` | `VarBinary` | -3 | `get_bytes` |
| `Timestamp { precision }` | `Timestamp` | 93 | `get_timestamp` |
| `Decimal { precision, scale }` | `Decimal` | 3 | `get_decimal` |

[时间戳](../../../crates/flink-sql-jdbc-driver/src/temporal.rs)按自 1970-01-01 起的毫秒数读取，不做时区调整，超过毫秒精度的部分会被截去。公共行类型没有独立的非空十进制值变体，因此驱动将 `DECIMAL` 的值保存为字符串，并在元数据中保留精度和小数位数。

## 相关测试

| 测试文件 | 项数 | 验证内容 |
| --- | ---: | --- |
| [SQL 客户端 binary.rs](../../../crates/flink-sql-client/tests/binary.rs) | 4 | 可执行入口、初始化文件、批处理、远端连接与退出状态 |
| [SQL 客户端 client.rs](../../../crates/flink-sql-client/tests/client.rs) | 6 | 多行输入、命名空间、计划说明、三种显示模式与错误处理 |
| [SQL 客户端 gateway.rs](../../../crates/flink-sql-client/tests/gateway.rs) | 3 | 会话属性、分页、取消和资源释放 |
| [驱动 gateway.rs](../../../crates/flink-sql-jdbc-driver/tests/gateway.rs) | 7 | 连接生命周期、参数绑定、元数据、空值、分页与取消 |
| [M10 端到端测试](../../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) | 6 | 其中 `sql_client_and_jdbc_driver_query_live_sql_gateway_v2` 用两个独立会话访问同一 Rust Gateway，核对两端的查询结果和变更顺序。 |

返回 [Table API 与 SQL 概览](overview.md)。
