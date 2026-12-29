# CDC 变更数据捕获连接器

传统的定时轮询批量抽取（如 `SELECT * FROM orders WHERE updated_at > ...`）不仅会给在线交易数据库带来持续的查询压力，还无法捕获物理删除（`DELETE`）操作与中间状态跳变。

Rust-Flink 内置了纯 Rust 原生实现的**变更数据捕获（Change Data Capture，简称 CDC）**连接器，直接作为数据库的复制从节点订阅底层预写式日志（PostgreSQL WAL 逻辑复制流与 MariaDB / MySQL Binlog 行级事件流），无需安装 Debezium 服务或任何 Java 连接器 JAR 包，即可将存量全表数据与实时增删改事件转化为统一的流式动态表源（Source）。

> **Rust-Flink 说明 / 兼容边界**：
> - **数据库版本与协议兼容范围**：
>   - **PostgreSQL CDC（`'postgres-cdc'`）**：基于原生 PostgreSQL WAL 逻辑复制协议与官方内置 `pgoutput` 插件构建，已在 **PostgreSQL 17** 生产级环境中实测验证通过。
>   - **MariaDB / MySQL 协议族 CDC（`'mysql-cdc'`）**：基于 **MariaDB 11.x** 与 MySQL 经典握手认证（`mysql_native_password`）及第一版 Binlog ROW 行变更协议构建；**Oracle MySQL 8.x 原生 `caching_sha2_password` 认证与第二版行变更事件（v2 Rows Event）尚未支持**。接入 MySQL 协议族数据库时，请选用 MariaDB 11.x 或确认服务端启用经典 `mysql_native_password` 认证与 v1 ROW 事件格式。
> - **只读表源定位**：`'postgres-cdc'` 与 `'mysql-cdc'` 均仅注册为动态表源（Source），不支持作为 `INSERT INTO` 的写入目标。如需将加工结果写回关系型数据库，请搭配 [JDBC 连接器](jdbc.md)。

## 工作原理：全量快照与增量日志无缝切换

### 1. 默认 `initial` 模式的无锁衔接机制

当 `'scan.startup.mode'` 采用默认值 `'initial'` 时，CDC 读取器按以下两阶段无缝衔接，确保切换过程中既不遗漏并发写入，也不重复输出历史数据：

1. **存量快照阶段（Snapshot Phase）**：
   - 在 PostgreSQL 原生逻辑复制客户端中，创建逻辑复制槽的瞬间会导出一致性事务快照标识（`snapshot_name`），并在 `REPEATABLE READ READ ONLY` 隔离级别下读取与复制槽 `consistent_point` 严格对齐的全表存量行；
   - 在分块增量快照模式下，枚举器按表的**单列主键**和 `'scan.incremental.snapshot.chunk.size'`（默认每块 `8096` 行）切分主键区间分片，读取器自动合并每块快照低水位与高水位之间的并发变更，输出该分片截至高水位的准确行状态。
2. **增量日志流阶段（Incremental Phase）**：
   - 全部存量分片完成后，读取器自动从快照对应的一致性 WAL LSN 或 Binlog 位点接续消费实时事务日志，并跳过快照阶段已覆盖的变更。
   - 数据库中的每一类 DML 操作都会精确映射为对应的流式变更行（`RowKind`）：
     - `INSERT` -> 一条插入记录（`+I`）；
     - `UPDATE` -> 紧邻成对输出的**更新前镜像（`-U` / `UpdateBefore`）**与**更新后镜像（`+U` / `UpdateAfter`）**；
     - `DELETE` -> 一条删除记录（`-D`）。

### 2. 四种启动位点模式对比

| `'scan.startup.mode'` 取值 | 是否读取存量表快照 | 增量日志起点 | 适用场景 |
| :--- | :---: | :--- | :--- |
| **`'initial'`**（默认） | 是 | 从快照对应的一致性位点无缝续接 | 首次接入业务表，要求完整同步历史全量数据并持续跟踪后续变更。 |
| **`'earliest-offset'`** | 否（跳过快照） | 从当前服务端仍保留的最早可用日志位点回放 | 无需全表扫描，仅回放当前保留窗口内的全部历史增删改变更日志。 |
| **`'latest-offset'`** | 否（跳过快照） | 从启动瞬间的日志末尾（Head）开始等待新变更 | 仅关注作业上线之后新发生的实时变更事件。 |
| **`'specific-offset'`** | 否（跳过快照） | 从用户显式指定的 WAL LSN 或 Binlog 文件及字节偏移量开始（包含该位点） | 跨集群迁移或按已知灾备切流位点精准续跑。 |

> **SQL 有界快照扫描提示**：在 `flink-sql-client` 或 SQL Gateway 中直接对 CDC 表执行 `SELECT` 查询时，表源会以启动时刻的日志末尾为上界执行**有界扫描**：`'initial'` 模式返回该时刻的完整表存量快照，`'earliest-offset'` 返回截至当时的全部变更事件明细，而 `'latest-offset'` 因起点即终点会立即返回空结果集。

### 3. 检查点与事务边界精确恢复

CDC 连接器在 [检查点（Checkpoint）](../../ops/state/checkpoints.md) 中同时持久化未完成的快照分片边界（最后成功输出的主键值）与增量阶段**已完整提交事务的结束位点**（PostgreSQL `PostgresWalOffset` 的 commit-end LSN，或 MariaDB/MySQL `BinlogOffset` 的事务提交边界）：
- 故障恢复时，先恢复分片枚举器，再向读取器交回保存的分片，从未读完的主键之后或已提交事务位点之后精确续读；
- 对于 PostgreSQL 逻辑复制槽，连接器在恢复启动前还会自动核验目标检查点 LSN 是否仍在服务端 `pg_replication_slots` 的 `[confirmed_flush_lsn, pg_current_wal_lsn()]` 可用窗口内。若服务端 WAL 已被提前清理，连接器会主动报错阻断恢复，**绝不静默跳过未处理的事务导致隐性丢数**。

## 数据库服务端前置准备

### 1. PostgreSQL（如 PostgreSQL 17）前置配置

PostgreSQL CDC 依赖内置的 `pgoutput` 逻辑解码插件（PostgreSQL 10+ 原生自带，无需额外编译第三方插件）：

1. **开启逻辑级 WAL 日志**：在 `postgresql.conf` 中确认以下参数（修改 `wal_level` 后需重启 PostgreSQL 服务）：

   ```ini
   wal_level = logical
   max_wal_senders = 10
   max_replication_slots = 10
   ```

2. **授予复制权限与完整行镜像（`REPLICA IDENTITY`）**：
   为了让 `UPDATE` 与 `DELETE` 事件能够携带完整的更新前镜像（`-U`），建议在捕获表上确认主键完整或开启 `REPLICA IDENTITY FULL`，并创建逻辑发布（Publication）：

   ```sql
   -- 1. 创建具备 REPLICATION 与表只读权限的专用账号
   CREATE ROLE flink_cdc WITH LOGIN REPLICATION PASSWORD 'secret';
   GRANT CONNECT ON DATABASE shop TO flink_cdc;
   GRANT USAGE ON SCHEMA public TO flink_cdc;
   GRANT SELECT ON TABLE public.orders TO flink_cdc;

   -- 2. 确保 UPDATE / DELETE 日志包含完整旧行镜像
   ALTER TABLE public.orders REPLICA IDENTITY FULL;

   -- 3. 为需要捕获的表创建逻辑复制发布（Publication）
   CREATE PUBLICATION flink_orders_pub FOR TABLE public.orders;
   ```

   > **复制槽命名规范与运维提醒**：`'slot.name'` 长度须为 `1` 到 `63` 个字符，且**只能包含小写英文字母（`a-z`）、数字（`0-9`）和下划线（`_`）**。逻辑复制槽在服务端会一直保留所需的 WAL 段直至被消费确认或显式删除；若某个 CDC 作业永久下线，请及时在 PostgreSQL 中执行 `SELECT pg_drop_replication_slot('flink_orders_slot');` 释放磁盘空间。

### 2. MariaDB 11.x 前置配置

MariaDB / MySQL Binlog CDC 要求数据库开启 `ROW` 格式的二进制日志并记录完整行镜像（`FULL`）：

1. **配置 `my.cnf` / `50-server.cnf`**：

   ```ini
   [mysqld]
   server-id          = 1
   log_bin            = mysql-bin
   binlog_format      = ROW
   binlog_row_image   = FULL
   ```

2. **创建复制账号并授权**：

   ```sql
   CREATE USER 'replicator'@'%' IDENTIFIED VIA mysql_native_password USING PASSWORD('secret');
   GRANT SELECT, RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'replicator'@'%';
   FLUSH PRIVILEGES;
   ```

3. **规划全局唯一的 `'server-id'`**：每个连接到同一 MariaDB 主从集群的 `'mysql-cdc'` 表源都扮演一个独立的虚拟从库角色，必须在 `WITH` 子句中分配互不冲突的正整数 `'server-id'`（取值范围 `1..=4294967295`，且不能与数据库自身或其他 CDC 任务的 `server-id` 重复）。

## SQL DDL 配置指南

### 完整 `WITH` 参数对照表

下表列出了 `'postgres-cdc'` 与 `'mysql-cdc'` 支持的全部选项。标记为 `—` 的参数**不适用于该数据库类型**，切勿混填（例如不能在 `postgres-cdc` 中填写 `server-id`，也不能在 `mysql-cdc` 中填写 `slot.name` 或 `schema-name`）：

| 参数名 | `postgres-cdc` 必填 | `mysql-cdc` 必填 | 默认值 | 说明 |
| :--- | :---: | :---: | :--- | :--- |
| `'connector'` | 是 | 是 | 无 | PostgreSQL 填 `'postgres-cdc'`；MariaDB / MySQL 填 `'mysql-cdc'`。 |
| `'hostname'` | 是 | 是 | 无 | 数据库主机地址（或本地内存模拟库标识 `'mem://<名称>'`）。 |
| `'port'` | 是 | 是 | 无 | 数据库端口号（`1..=65535`，PostgreSQL 通常为 `'5432'`，MariaDB 通常为 `'3306'`）。 |
| `'username'` | 是 | 是 | 无 | 非空的数据库复制登录用户名。 |
| `'password'` | 是 | 是 | 无 | 非空的数据库登录密码。 |
| `'database-name'` | 是 | 是 | 无 | 目标数据库名称（在 `mysql-cdc` 中同时代表表所在的库模式名）。 |
| `'schema-name'` | 否 | — | `'public'` | **仅 `postgres-cdc` 支持**：目标表所在的 PostgreSQL Schema 名称。 |
| `'table-name'` | 是 | 是 | 无 | 要捕获变更的单张物理表名称。 |
| `'slot.name'` | 是 | — | 无 | **仅 `postgres-cdc` 必填**：逻辑复制槽名称（`1..=63` 字符，仅允许小写字母、数字和 `_`）。 |
| `'server-id'` | — | 是 | 无 | **仅 `mysql-cdc` 必填**：虚拟复制从库唯一数字 ID，须为正 32 位无符号整数（如 `'5401'`）。 |
| `'scan.startup.mode'` | 否 | 否 | `'initial'` | 启动模式，可选 `'initial'`、`'earliest-offset'`、`'latest-offset'` 或 `'specific-offset'`。 |
| `'scan.incremental.snapshot.chunk.size'` | 否 | 否 | `'8096'` | 初始快照按单列主键分块时每块的目标行数，必须大于 `0`。 |
| `'scan.startup.specific-offset.lsn'` | `specific-offset` 时必填 | — | 无 | **仅 `postgres-cdc` 在 `'specific-offset'` 模式下可用且必填**：起始 WAL 日志序列号（十进制 `u64` 整数）。其他启动模式下严禁填写。 |
| `'scan.startup.specific-offset.file'` | — | `specific-offset` 时必填 | 无 | **仅 `mysql-cdc` 在 `'specific-offset'` 模式下可用且必填**：起始 Binlog 文件名（如 `'mysql-bin.000003'`）。其他启动模式下严禁填写。 |
| `'scan.startup.specific-offset.pos'` | — | `specific-offset` 时必填 | 无 | **仅 `mysql-cdc` 在 `'specific-offset'` 模式下可用且必填**：起始 Binlog 文件内字节位置（十进制 `u64` 整数，如 `'154'`）。其他启动模式下严禁填写。 |

> **表主键约束**：CDC 动态表**最多只能声明一列主键**（`PRIMARY KEY (col) NOT ENFORCED`），且主键列类型需为非空的整数、字符串或二进制类型；若建表语句未显式声明主键，连接器默认将表的**第一列**作为分块快照主键；若声明了多列复合主键，建表或创建源时会报错 `'CDC requires a single primary key column'`。

## SQL DDL 示例

### 示例 1：PostgreSQL WAL 逻辑复制 CDC 源表

```sql
-- 方式 A：默认 initial 模式（先读取一致性全量快照，再消费 WAL 增量变更）
CREATE TABLE pg_orders_cdc (
  order_id BIGINT NOT NULL,
  customer_id BIGINT,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = '127.0.0.1',
  'port' = '5432',
  'username' = 'flink_cdc',
  'password' = 'secret',
  'database-name' = 'shop',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'slot.name' = 'flink_orders_slot',
  'scan.startup.mode' = 'initial',
  'scan.incremental.snapshot.chunk.size' = '8096'
);

-- 方式 B：从指定十进制 WAL LSN 位点精准恢复读取
CREATE TABLE pg_orders_from_lsn (
  order_id BIGINT NOT NULL,
  customer_id BIGINT,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = '127.0.0.1',
  'port' = '5432',
  'username' = 'flink_cdc',
  'password' = 'secret',
  'database-name' = 'shop',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'slot.name' = 'flink_orders_slot',
  'scan.startup.mode' = 'specific-offset',
  'scan.startup.specific-offset.lsn' = '24605640'
);
```

### 示例 2：MariaDB 11.x Binlog CDC 源表

```sql
-- 方式 A：默认 initial 模式捕获 MariaDB 11.x 订单表
CREATE TABLE mariadb_orders_cdc (
  order_id BIGINT NOT NULL,
  customer_id BIGINT,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = '127.0.0.1',
  'port' = '3306',
  'username' = 'replicator',
  'password' = 'secret',
  'database-name' = 'shop',
  'table-name' = 'orders',
  'server-id' = '5401',
  'scan.startup.mode' = 'initial'
);

-- 方式 B：从指定 Binlog 文件与字节位点开始消费增量事件
CREATE TABLE mariadb_orders_from_binlog (
  order_id BIGINT NOT NULL,
  customer_id BIGINT,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = '127.0.0.1',
  'port' = '3306',
  'username' = 'replicator',
  'password' = 'secret',
  'database-name' = 'shop',
  'table-name' = 'orders',
  'server-id' = '5402',
  'scan.startup.mode' = 'specific-offset',
  'scan.startup.specific-offset.file' = 'mysql-bin.000001',
  'scan.startup.specific-offset.pos' = '385'
);
```

### 示例 3：本机零依赖验证 CDC 建表与快照查询

在本地开发机尚未准备 PostgreSQL 或 MariaDB 实例时，可在 `flink-sql-client embedded` 中将 `'hostname'` 指定为 `'mem://<库名>'` 快速校验建表参数与查询流程：

```bash
cat > /tmp/cdc_smoke.sql <<'SQL'
CREATE TABLE local_pg_cdc (
  order_id INT NOT NULL,
  status STRING,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = 'mem://local_shop',
  'port' = '5432',
  'username' = 'postgres',
  'password' = 'secret',
  'database-name' = 'shop',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'slot.name' = 'local_orders_slot',
  'scan.startup.mode' = 'initial'
);

SHOW CREATE TABLE local_pg_cdc;
SELECT * FROM local_pg_cdc;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/cdc_smoke.sql

rm -f /tmp/cdc_smoke.sql
```

## 原生实时逻辑复制与 Binlog 流编程接入

在原生 Rust 实时同步服务中，连接器提供了直接面向真实生产数据库的 `RealPostgresCdcClient`（原生 `CREATE_REPLICATION_SLOT ... LOGICAL pgoutput`、快照导出与 `START_REPLICATION` 事务级流解码）和 `RealMySqlCdcClient`（原生 MySQL/MariaDB 4.1 握手、一致性快照与 `COM_BINLOG_DUMP` 行事件流解码）：

```rust
use flink_connectors::{PgConfig, RealPostgresCdcClient};

fn stream_postgres_wal() -> Result<(), Box<dyn std::error::Error>> {
    let mut cfg = PgConfig::new("127.0.0.1:5432", "flink_cdc", "shop");
    cfg.password = Some("secret".into());

    let client = RealPostgresCdcClient::new(cfg);
    // 1. 创建 pgoutput 逻辑复制槽并取得严格对齐的一致性快照点
    let slot = client.create_replication_slot("orders_live_slot")?;

    // 2. 在 REPEATABLE READ 快照下无锁读取 public.orders 存量数据
    let initial_rows = slot.snapshot("public", "orders")?;
    println!("已完成存量快照读取，共 {} 行", initial_rows.len());

    // 3. 释放导出会话并从一致点无缝开启 WAL 增量事务流
    let mut stream = slot.start_replication("flink_orders_pub")?;
    if let Some(tx_records) = stream.next_transaction(std::time::Duration::from_secs(5))? {
        println!("收到一个完整已提交事务，包含 {} 条行变更", tx_records.len());
        // 下游状态落盘后再确认推进复制槽 LSN
    }
    Ok(())
}
```

![PostgreSQL WAL 逻辑复制（pgoutput）与 MySQL/MariaDB Binlog 全量快照及增量恢复实跑输出](../../assets/screenshots/connectors_jdbc_cdc_cli.png)

## 兼容边界与使用注意事项

> **Rust-Flink 说明 / 兼容边界**：
> 1. **Oracle MySQL 8.x 认证与事件版本限制**：当前 MySQL 协议族 CDC 原生客户端基于 MariaDB 11.x 与 MySQL 经典协议 4.1 握手认证（`mysql_native_password`）及第一版 Binlog ROW 事件实现；**Oracle MySQL 8.x 默认启用的原生 `caching_sha2_password` 认证插件与第二版行变更事件（v2 Rows Event）尚未支持**。生产接入请使用 MariaDB 11.x，或确保服务端认证与 Binlog 行事件版本兼容。
> 2. **SQL 动态表与原生直连流入口区分**：当前 SQL `CdcDynamicTableFactory`（`CdcDatabase::connect`）面向 `mem://<名称>` 进程内变更库及本地回环（`127.0.0.1` / `localhost`）模拟测试端点执行有界快照与变更回放；直连真实 PostgreSQL 17 逻辑复制流与真实 MariaDB 11.x Binlog 增量流时，请在原生 Rust 作业中使用 `RealPostgresCdcClient` 与 `RealMySqlCdcClient`。
> 3. **单表与单列主键限制**：每张 CDC 表当前绑定单张数据库物理表（不支持正则表达式一次匹配多库多表，也不捕获在线 `ALTER TABLE` Schema 演进事件），且分块快照要求单列非空主键。
> 4. **网络传输安全**：原生 PostgreSQL 复制流与 MariaDB Binlog 连接均通过明文 TCP Socket 通信，暂未内置 SSL/TLS 链路加密，请部署在受保护的内网数据库子网中。

## 相关文档

- [连接器与数据格式总览](../overview.md)
- [JDBC 连接器（关系型数据库批量写入与 Upsert）](jdbc.md)
- [检查点与容错恢复](../../ops/state/checkpoints.md)
- [有状态流处理概念](../../concepts/stateful-stream-processing.md)
