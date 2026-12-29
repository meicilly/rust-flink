# JDBC 连接器

关系型数据库（如 PostgreSQL、MariaDB、MySQL 等）常用于存放业务核心交易表、分析汇总结果以及流式计算所需的参考维表。Rust-Flink 提供内置的 JDBC 语义连接器（`'connector' = 'jdbc'`），支持在 [Table API 与 SQL](../../dev/table/overview.md) 及 [DataStream API V2](../../dev/datastream-v2/overview.md) 中完成有界全表/分区扫描、事务级批量追加、按主键幂等 Upsert 更新与删除，以及高并发带缓存的异步维表关联（Lookup）。

由于内置了表结构与数据库列类型的直接映射，创建 JDBC 动态表时**无需也不能**指定 `'format'` 选项。

## 核心能力

- **事务级批量刷写（Batch Sink）**：按 `'sink.buffer-flush.max-rows'` 将多条变更合并进同一个数据库事务（`BEGIN ... COMMIT`）批量提交，显著降低单行网络往返开销；遇到写入异常时自动执行 `ROLLBACK` 保证批次原子性。
- **自动主键 Upsert 与删除**：未声明主键时工作在仅追加插入模式（`INSERT INTO`）；一旦在建表 DDL 中声明了 `PRIMARY KEY (...) NOT ENFORCED`，连接器自动切换为 Upsert 变更模式，支持按主键插入、覆盖更新（如 PostgreSQL 原生 `INSERT INTO ... ON CONFLICT (...) DO UPDATE SET ...`）和按主键删除（`DELETE FROM ...`）。
- **步进式并行分区扫描（Partitioned Source）**：通过 `'scan.partition.num'` 与 `'scan.partition.index'` 对目标表执行确定性步进切分读取，并将未读快照行保存在分片状态中，检查点恢复时不受并发写入干扰。
- **异步维表关联与本地缓存（Lookup）**：支持可调并发上限的异步维表查找、固定延迟失败重试，以及基于 LRU 淘汰与过期时间（TTL）的进程内热键/空键缓存。

> **Rust-Flink 说明 / 兼容边界**：
> 1. **纯 Rust 协议与连接池机制**：纯 Rust 运行时不会在进程内加载任何 Java JDBC Driver `.jar`（SQL `WITH` 中的 `'driver'` 选项仅为兼容存量 Flink SQL 脚本而接受语法校验）。
>    - 在原生 Rust 应用中直连外部生产数据库时，内置了纯 Rust 实现的 **PostgreSQL v3 线协议连接池**（`JdbcConnectionPool::connect_postgres` / `PgConfig`，已在 PostgreSQL 17 环境验证，支持 `BEGIN` / `COMMIT` / `ROLLBACK`、`ON CONFLICT` Upsert 与 `bytea` 等类型解码）。
>    - 在独立的 `flink-sql-client` 或 SQL Gateway 会话中，默认 `JdbcDynamicTableFactory` 按 `'url'` 字符串在同一会话工厂内维护共享进程内事务连接池，便于离线直接验证各种 JDBC SQL 与主键 Upsert 逻辑。
> 2. **存量 Java JDBC 驱动作业接入**：若企业现有流批作业需要通过厂商专属 Java JDBC Driver（如 MariaDB、MySQL、Oracle 或达梦 JDBC 驱动）直连外部关系型数据库，可将驱动随 Apache Flink 2.0.0 作业打包为 `.jar` 直接提交至集群，由 JDK 17+ 进程外 JVM Worker 隔离运行，详见 [Java Flink 2.0.0 JAR 兼容指南](../../dev/java-jar/overview.md)。

## 读写机制详解

### 1. 批量写入与主键 Upsert 规则

JDBC 表汇根据建表语句是否声明主键自动决定可接收的变更流模式（`ChangelogMode`）：

| 建表主键声明 | 支持的变更事件 | 写入语义与约束 |
| :--- | :--- | :--- |
| **无 `PRIMARY KEY`** | 仅插入（`+I`） | 仅追加写入（Append-Only），适合无回撤的原始明细落库或窗口最终输出。若上游流入更新或删除事件将报错拒绝。 |
| **带 `PRIMARY KEY (...) NOT ENFORCED`** | 插入（`+I`）、更新后镜像（`+U`）、删除（`-D`） | **幂等 Upsert 模式**（支持单列或复合主键，所有主键列的值严禁为 `NULL`）。新主键执行插入，已存在主键就地更新非主键列，收到 `-D` 墓碑事件时按全部主键列等值匹配删除对应行。结合检查点刷写可在 `at-least-once` 重放时保证数据库最终状态精确一致。 |

> **提示**：JDBC Upsert 表汇直接消费更新后镜像（`+U`）与删除（`-D`），不直接接收孤立的更新前撤回记录（`-U`）。

**批次划分与连接重试**：
- `'sink.buffer-flush.max-rows'` 默认为 `'1000'`，每攒满 1,000 行（或在 `flush` / 检查点预提交 / 输入结束时）在独立数据库事务中执行一次 `COMMIT`。将其设为 `'0'` 时关闭按行数拆批，单次写出作为一整个事务提交。
- 连接池的最大并发活动连接数由 `'pool.max-size'`（默认 `'8'`）限制；当连接池满载时，写入器会按 `'sink.max-retries'`（默认 `'3'`）尝试重新借出连接。

### 2. 有界读取与分区扫描

JDBC 表源执行有界一致性查询（在 PostgreSQL 原生协议下默认执行 `SELECT * FROM <table> ORDER BY 1` 保证稳定顺序）：
- **`'scan.partition.num'` 与 `'scan.partition.index'`**：用于多子任务分片读取。设总分区数为 $N$（`'scan.partition.num'`，必须 $\ge 1$），当前分区索引为 $i$（`'scan.partition.index'`，取值 $0 \le i < N$），则该实例从第 $i$ 行开始每隔 $N$ 行抽取一条记录，确保各分区合集不重不漏。
- **`'scan.limit'`**：限制当前分区最多返回的行数（默认不限制），便于抽样验证大表数据。

### 3. 维表异步查找与缓存配置

JDBC 表源实现了 `LookupTableSource` 接口，支持高吞吐异步维表补全：
- **按需启用本地缓存**：默认不开启维表缓存。只要在 `WITH` 子句中配置了 `'lookup.cache.max-rows'`、`'lookup.cache.ttl'` 或 `'lookup.cache.caching-missing-key'` 中的**任意一项**，连接器即自动开启进程内共享维表缓存（未显式填写的其余缓存子项自动采用默认值）。
- **过期与淘汰策略**：缓存容量上限由 `'lookup.cache.max-rows'` 控制（含已缓存的未命中空键），容量满时按最近最少使用（LRU）淘汰；每条缓存记录自**首次写入缓存时刻**起按 `'lookup.cache.ttl'` 固定计时过期（后续缓存命中仅更新 LRU 访问顺序，不会顺延 TTL），从而确定性地控制维表数据的最大陈旧度。
- **空键穿透保护**：`'lookup.cache.caching-missing-key'` 默认为 `'true'`，对数据库中不存在的热点关联键也会缓存空结果，防止高频穿透压垮底层数据库。

## SQL DDL 配置指南

### 基础与读写连接池参数

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'connector'` | 是 | 无 | String | 固定指定为 `'jdbc'`。 |
| `'url'` | 是 | 无 | String | 数据库 JDBC URL 标识，例如 `'jdbc:postgresql://127.0.0.1:5432/analytics'`、`'jdbc:mariadb://127.0.0.1:3306/shop'` 或 `'jdbc:mysql://127.0.0.1:3306/shop'`。 |
| `'table-name'` | 是 | 无 | String | 目标数据库表名（PostgreSQL 支持 `'public.account_totals'` 等带模式表名）。 |
| `'username'` | 否 | 无 | String | 数据库登录用户名。 |
| `'password'` | 否 | 无 | String | 数据库登录密码。 |
| `'driver'` | 否 | 无 | String | 可选的 JDBC 驱动类名声明（供兼容存量 SQL 脚本使用）。 |
| `'pool.max-size'` | 否 | `'8'` | Integer | 连接池允许同时借出的最大活动连接数，必须大于 `0`。 |
| `'sink.buffer-flush.max-rows'` | 否 | `'1000'` | Integer | 每个事务批次刷写的最大行数；设为 `'0'` 时不按行数拆批。 |
| `'sink.max-retries'` | 否 | `'3'` | Integer | 从连接池获取连接失败时的额外重试次数。 |
| `'scan.limit'` | 否 | 无上限 | Integer | 表源在当前分区中最多读取的行数。 |
| `'scan.partition.index'` | 否 | `'0'` | Integer | 当前扫描分区编号（从 `0` 开始，须严格小于 `'scan.partition.num'`）。 |
| `'scan.partition.num'` | 否 | `'1'` | Integer | 扫描分区总数，必须大于等于 `1`。 |

### 维表查找（Lookup）参数

以下时间参数支持不带单位的纯数字（按毫秒 `ms` 解析），或携带 `'ms'`（毫秒）、`'s'`（秒）、`'m'`（分钟）后缀（如 `'100ms'`、`'30s'`、`'5m'`）：

| 参数名 | 必填 | 默认值 | 类型 | 说明 |
| :--- | :---: | :--- | :--- | :--- |
| `'lookup.cache.max-rows'` | 否 | `'10000'`（启用缓存后） | Integer | 维表缓存可容纳的最大键数量（包含未命中的空键），必须大于 `0`。设置任一 `lookup.cache.*` 参数即激活缓存。 |
| `'lookup.cache.ttl'` | 否 | `'300s'`（5 分钟，启用缓存后） | Duration | 缓存条目自写入缓存起的有效生存时长，必须大于 `0`。 |
| `'lookup.cache.caching-missing-key'` | 否 | `'true'`（启用缓存后） | Boolean | 是否缓存维表中查询不到结果的缺失键，防止缓存穿透。 |
| `'lookup.async'` | 否 | `'true'` | Boolean | 是否启用异步维表查询模式。 |
| `'lookup.max-concurrent-requests'` | 否 | `'32'` | Integer | 异步维表查找允许的最大并发在途请求数，必须大于等于 `1`。 |
| `'lookup.max-retries'` | 否 | `'3'` | Integer | 单次维表按键查询失败后的额外重试次数。 |
| `'lookup.retry.delay'` | 否 | `'100ms'` | Duration | 两次维表查询重试之间的固定等待时间。 |
| `'lookup.timeout'` | 否 | `'30s'` | Duration | 单次维表查询尝试的超时阈值（不含排队等待并发信号量的时间），必须大于 `0`。 |

## SQL 实战示例

### 示例 1：关系型数据库主键 Upsert 指标结果表与维表 DDL

下面分别展示了面向 PostgreSQL 与 MariaDB / MySQL 的标准建表 DDL（涵盖复合/单列主键 Upsert 汇表以及开启 5 分钟缓存的客户等级维表）：

```sql
-- 1. PostgreSQL 门店实时营收汇总结果表（声明主键，自动按主键执行幂等 Upsert）
CREATE TABLE pg_store_revenue (
  store_id BIGINT NOT NULL,
  biz_date STRING NOT NULL,
  order_cnt BIGINT NOT NULL,
  gross_amount BIGINT NOT NULL,
  PRIMARY KEY (store_id, biz_date) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://127.0.0.1:5432/analytics',
  'table-name' = 'store_revenue_daily',
  'username' = 'postgres',
  'password' = 'secret',
  'sink.buffer-flush.max-rows' = '500',
  'sink.max-retries' = '3',
  'pool.max-size' = '8'
);

-- 2. MariaDB / MySQL 客户画像维表（开启最多 50,000 键、TTL 5 分钟的异步维表缓存）
CREATE TABLE dim_customer_tier (
  customer_id BIGINT NOT NULL,
  region STRING,
  vip_level STRING,
  PRIMARY KEY (customer_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:mariadb://127.0.0.1:3306/crm',
  'table-name' = 'customer_tier',
  'username' = 'readonly_app',
  'password' = 'secret',
  'lookup.cache.max-rows' = '50000',
  'lookup.cache.ttl' = '5m',
  'lookup.cache.caching-missing-key' = 'true',
  'lookup.max-concurrent-requests' = '64',
  'lookup.timeout' = '10s'
);
```

### 示例 2：本机使用 `flink-sql-client` 演练批量写入与主键覆盖更新

在已完成构建的仓库根目录下（详见 [快速入门与本地安装](../../try-flink/local_installation.md)），直接运行以下 SQL 脚本即可验证 JDBC 连接器的批量事务写入与同一主键的幂等 Upsert 覆盖效果：

```bash
cat > /tmp/jdbc_upsert_demo.sql <<'SQL'
CREATE TABLE account_totals (
  account_id INT NOT NULL,
  owner STRING,
  balance BIGINT NOT NULL,
  PRIMARY KEY (account_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://127.0.0.1:5432/demo_ledger',
  'table-name' = 'account_totals',
  'sink.buffer-flush.max-rows' = '2',
  'pool.max-size' = '4'
);

-- 第一批写入 3 个账户初始余额（按 max-rows=2 自动拆为两个事务提交）
INSERT INTO account_totals VALUES
  (1001, 'Alice', 500),
  (1002, 'Bob', 1200),
  (1003, 'Carol', 800);

-- 第二批对已有主键 1001 执行覆盖更新，并新增主键 1004
INSERT INTO account_totals VALUES
  (1001, 'Alice', 950),
  (1004, 'Dave', 300);

-- 查询最终表状态：1001 的余额已被幂等更新为 950，全表共 4 行
SELECT account_id, owner, balance FROM account_totals;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/jdbc_upsert_demo.sql

rm -f /tmp/jdbc_upsert_demo.sql
```

## 原生 PostgreSQL v3 线协议连接池编程示例

在原生 Rust 工程中直连真实外部 PostgreSQL 数据库（如 PostgreSQL 17）时，可通过 `PgConfig` 与 `JdbcConnectionPool::connect_postgres_with_config` 创建底层连接池，直接将其注入 `JdbcSink`、`JdbcSource` 与异步维表查找器：

```rust
use flink_connectors::{JdbcConnectionPool, JdbcSink, JdbcSource, PgConfig};
use flink_table_common::{DynamicTableSink, DynamicTableSource, FieldValue, RowData};

fn sync_with_real_postgres() -> Result<(), Box<dyn std::error::Error>> {
    // 1. 配置真实 PostgreSQL 连接参数并建立连接池（启动时立即校验凭据有效性）
    let mut pg_cfg = PgConfig::new("127.0.0.1:5432", "postgres", "analytics");
    pg_cfg.password = Some("secret".into());
    let pool = JdbcConnectionPool::connect_postgres_with_config(8, pg_cfg)?;

    // 确保目标物理表已存在
    pool.execute_sql(
        "CREATE TABLE IF NOT EXISTS public.account_totals (
            account_id BIGINT PRIMARY KEY,
            balance BIGINT NOT NULL
        )",
    )?;

    // 2. 使用 JdbcSink 按第 0 列主键执行批量事务 Upsert（自动生成 ON CONFLICT DO UPDATE）
    let sink = JdbcSink::new(pool.clone(), "public.account_totals", vec![0], 500);
    let rows = vec![
        RowData::insert(vec![FieldValue::BigInt(1), FieldValue::BigInt(1000)]),
        RowData::insert(vec![FieldValue::BigInt(1), FieldValue::BigInt(1500)]),
    ];
    sink.write_rows(&rows)?;

    // 3. 使用 JdbcSource 读回最新结果
    let source = JdbcSource::new(pool, "public.account_totals");
    let result = source.scan_rows()?;
    assert_eq!(result.len(), 1);
    Ok(())
}
```

> **安全传输提示**：当前内置的原生 PostgreSQL v3 线协议客户端使用明文 TCP Socket 与口令认证（`trust` 或明文密码），暂未开启 SSL/TLS 或 SCRAM-SHA-256 握手。在连接生产 PostgreSQL 实例时，请确保计算节点与数据库位于受信任的隔离内网中，并匹配服务端 `pg_hba.conf` 的认证策略。

![JDBC 连接器 PostgreSQL v3 原生线协议事务读写、批量主键 Upsert 与维表缓存实跑输出](../../assets/screenshots/connectors_jdbc_cdc_cli.png)

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [CDC 变更数据捕获连接器（PostgreSQL WAL / MariaDB Binlog）](cdc.md)
- [SQL 参考与 SQL 客户端指南](../../dev/table/sql.md)
- [Java Flink 2.0.0 JAR 兼容与进程外 JVM Worker 指南](../../dev/java-jar/overview.md)
