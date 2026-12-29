# M14 Track B 真实环境联调证据报告：真实 Kafka KRaft + 真实 PostgreSQL（JDBC / WAL CDC）+ 真实 MariaDB（MySQL 二进制协议 / Binlog ROW CDC）

- 负责：RH连接器与格式
- 代码范围：`/workspace/rust-flink/crates/flink-connectors/src/`（`kafka/`、`jdbc/`、`cdc/`）
- 报告生成时间：2026-12-28 07:33 PST（America/Los_Angeles）
- 真实性声明：以下三项均为本机真实服务端进程，通过纯 Rust 实现的二进制线协议客户端（`std::net::TcpStream`）实测，不是 Mock。**Phase 3 的服务端是 MariaDB 11.8.9（`mariadbd`），它兼容 MySQL 二进制协议与 Binlog v4 ROW 格式，但不是 Oracle MySQL Server**；MySQL 8.x 专有的 v2 Rows Event 仅通过离线编解码 fixture 验证，未在真实 Oracle MySQL 上实测。真实 MongoDB / Elasticsearch 本轮未补跑。

## 一、总览

| 阶段 | 真实服务端及版本 | 端口 | 最小资源配置 | 实测结果（含环境变量） | 原始日志 | 截图 |
|---|---|---|---|---|---|---|
| Phase 1 | Apache Kafka 3.9.0（KRaft 单节点，JDK `/workspace/rust-flink/tools/jdk`） | Broker `19092`、Controller `19093` | `KAFKA_HEAP_OPTS` 对应 `-Xms128m -Xmx256m`（进程命令行可见） | `kafka` 过滤：**10 passed / 0 failed / 0 ignored** | [logs/track_b_kafka_kraft_2pc_terminal.log](./logs/track_b_kafka_kraft_2pc_terminal.log) | [screenshots/track_b_kafka_kraft_2pc_terminal.png](./screenshots/track_b_kafka_kraft_2pc_terminal.png) |
| Phase 2 | PostgreSQL 17.12（Debian 17.12-0+deb13u1） | `15432` | `shared_buffers=32MB`、`max_connections=20`、`work_mem=4MB`、`wal_level=logical`、`max_replication_slots=4`、`max_wal_senders=4` | `real_pg`：**6 passed**；`pg_logical_cdc`：**7 passed**；均 0 failed / 0 ignored | [logs/track_b_pg_jdbc_wal_cdc_terminal.log](./logs/track_b_pg_jdbc_wal_cdc_terminal.log) | [screenshots/track_b_pg_jdbc_wal_cdc_terminal.png](./screenshots/track_b_pg_jdbc_wal_cdc_terminal.png) |
| Phase 3 | **MariaDB 11.8.9**（`11.8.9-MariaDB-0+deb13u1`，MySQL 二进制协议 + Binlog v4 ROW 兼容） | `13306` | `innodb_buffer_pool_size=64M`、`max_connections=20`、`performance_schema=OFF`、`log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`、`binlog_checksum=CRC32` | `mysql_binlog_cdc`：**8 passed / 0 failed / 0 ignored** | [logs/track_b_mysql_binlog_cdc_terminal.log](./logs/track_b_mysql_binlog_cdc_terminal.log) | [screenshots/track_b_mysql_binlog_cdc_terminal.png](./screenshots/track_b_mysql_binlog_cdc_terminal.png) |

三个服务按“启服 → 实测 → 落盘证据 → 停服清临时数据”串行执行，任一时刻只有一个外部服务在运行。

## 二、Phase 1：真实 Apache Kafka 3.9.0 KRaft（生产 / 消费 / 2PC 事务 / Checkpoint 恢复）

### 启动与版本（原始日志摘录）

```text
$ /opt/m14-services/kafka/bin/kafka-topics.sh --version
3.9.0

$ ps -p 3320593 -o pid,rss,vsz,cmd | cut -c1-160
    PID   RSS    VSZ CMD
3320593 402856 6499864 /workspace/rust-flink/tools/jdk/bin/java -Xms128m -Xmx256m -server -XX:+UseG1GC ...

$ ss -tlnp | grep -E '19092|19093'
LISTEN 0      50     [::ffff:127.0.0.1]:19093   ... users:(("java",pid=3320593,fd=146))
LISTEN 0      50     [::ffff:127.0.0.1]:19092   ... users:(("java",pid=3320593,fd=174))
```

说明：Phase 1 原始日志保留了版本、JVM 堆参数与监听端口，但 `ps` 输出被 `cut -c1-160` 截断，完整启动命令行与 KRaft 格式化命令未单独留存；单分区/单副本（`offsets.topic.replication.factor=1` 等）属于派工要求的配置，日志中没有对应的配置回显，此处不作已验证声明。

### 实测命令与结果

```text
$ M14_REAL_KAFKA_ADDR=127.0.0.1:19092 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target kafka -- --nocapture
running 10 tests
test kafka::real_kafka_tests::test_crc32c_and_zigzag_varint_codec ... ok
test connector_tests::kafka_transactions_and_recovery ... ok
test kafka::real_kafka_tests::batch_fields_crc_and_partial_fetch ... ok
test kafka::real_kafka_tests::test_record_batch_v2_roundtrip_transactional_and_control_skipping ... ok
test kafka::real_kafka_tests::interleaved_aborts_do_not_hide_other_producers_or_later_commits ... ok
test kafka::real_kafka_tests::classic_frames_and_response_headers ... ok
test kafka::real_kafka_tests::zigzag_known_bytes_and_invalid_inputs ... ok
test connector_tests::kafka_table_formats_and_group_offsets ... ok
test kafka::real_kafka_tests::tcp_json_mock_keeps_its_frame_and_transactions ... ok
test kafka::real_kafka_tests::test_real_kafka_produce_consume_2pc_and_checkpoint_restore ... ok

test result: ok. 10 passed; 0 failed; 0 ignored; 0 measured; 101 filtered out; finished in 0.42s
```

真实用例 `test_real_kafka_produce_consume_2pc_and_checkpoint_restore` 覆盖：`kafka://` 二进制后端连接真实 Broker、ApiVersions 协商、建 Topic（含重复建 Topic 返回 `TOPIC_ALREADY_EXISTS`）、普通生产/消费；2PC 第一阶段 `prepare_commit` 后，未提交事务记录只在 `read_uncommitted` 可见、`read_committed` 不可见；abort 后事务记录对已提交读隐藏；第二笔事务 commit 后可见，重复 commit 返回 `AlreadyCommitted`；从 split 位点恢复后继续读取，以及 Checkpoint 快照后重建 Source 恢复，6 条记录按 offset `0..5` 恰好一次读出。

![Phase 1 真实 Kafka KRaft 2PC 终端实测](./screenshots/track_b_kafka_kraft_2pc_terminal.png)

原始日志：[logs/track_b_kafka_kraft_2pc_terminal.log](./logs/track_b_kafka_kraft_2pc_terminal.log)

新增真实线协议文件：`crates/flink-connectors/src/kafka/wire_protocol.rs`、`binary_backend.rs`、`real_kafka_tests.rs`（并调整 `kafka_source.rs`、`mod.rs`）。

## 三、Phase 2：真实 PostgreSQL 17.12（JDBC v3 读写 + WAL 逻辑复制 CDC）

### 启动与版本（原始日志摘录）

```text
$ /usr/lib/postgresql/17/bin/postgres --version
postgres (PostgreSQL) 17.12 (Debian 17.12-0+deb13u1)

$ psql -h 127.0.0.1 -p 15432 -U postgres -d postgres -c 'SHOW wal_level; SHOW shared_buffers; SHOW max_connections; SHOW work_mem;'
wal_level=logical, shared_buffers=32MB, max_connections=20, work_mem=4MB, max_replication_slots=4, max_wal_senders=4

$ ss -tlnp | grep 15432
LISTEN 0      40         127.0.0.1:15432      0.0.0.0:*    users:(("postgres",pid=3379462,fd=6))
```

说明：Phase 2 日志保留了版本与关键配置回显，完整 `pg_ctl` / `initdb` 启动命令未单独留存。

### 实测命令与结果：JDBC v3

```text
$ M14_REAL_PG_ADDR=127.0.0.1:15432 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target real_pg -- --nocapture
running 6 tests
test jdbc::real_pg_tests::pg_v3_ready_status_and_diagnostics ... ok
test jdbc::real_pg_tests::pg_v3_description_and_typed_data_row ... ok
test jdbc::real_pg_tests::pg_v3_startup_and_authentication ... ok
test jdbc::real_pg_tests::pg_v3_field_values_and_sql_literals ... ok
test jdbc::real_pg_tests::jdbc_writer_batch_and_reader_snapshot_in_memory ... ok
Connected to PostgreSQL 17.12 (Debian 17.12-0+deb13u1) at 127.0.0.1:15432
test jdbc::real_pg_tests::test_real_postgres_jdbc_source_sink_and_transactions ... ok

test result: ok. 6 passed; 0 failed; 0 ignored; 0 measured; 118 filtered out; finished in 0.04s
```

### 实测命令与结果：WAL 逻辑复制 CDC

```text
$ M14_REAL_PG_ADDR=127.0.0.1:15432 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target pg_logical_cdc -- --nocapture
running 7 tests
test cdc::pg_logical_cdc::tests::postgres_lsn_round_trip ... ok
test cdc::pg_logical_cdc::tests::pgoutput_rejects_malformed_frames ... ok
test cdc::pg_logical_cdc::tests::idle_and_requested_feedback_only_confirm_saved_wal ... ok
test cdc::pg_logical_cdc::tests::pgoutput_key_only_update_delete_and_nulls ... ok
test cdc::pg_logical_cdc::tests::wal_headers_and_standby_status ... ok
test cdc::pg_logical_cdc::tests::pgoutput_transaction_and_typed_tuples ... ok
PostgreSQL 17.12 (Debian 17.12-0+deb13u1), PostgresSystemInfo { systemid: 7724367368863899863, timeline: 1, xlogpos: 23157608 }
xid 784 delivered 4 images, checkpoint 0/161B4D8
xid 785 delivered 3 images, checkpoint 0/161B608
test cdc::pg_logical_cdc::tests::test_real_postgres_wal_logical_cdc_snapshot_incremental_and_restore ... ok

test result: ok. 7 passed; 0 failed; 0 ignored; 0 measured; 117 filtered out; finished in 0.05s
```

覆盖内容：PostgreSQL v3 Startup / 认证 / RowDescription / DataRow 类型解析，JDBC Source 读取与 Sink 批量写入、事务可见性、回滚、SQL 出错后的连接恢复；CDC 侧通过 `IDENTIFY_SYSTEM`、逻辑复制槽 + publication、导出快照完成 Snapshot，再经 CopyBoth + pgoutput 读取增量事务，按已保存位点发送 Standby Status 反馈，断开后从 Checkpoint LSN 恢复，xid 784 交付 4 个行镜像、xid 785 交付 3 个行镜像，无丢失无重复。

![Phase 2 真实 PostgreSQL JDBC + WAL CDC 终端实测](./screenshots/track_b_pg_jdbc_wal_cdc_terminal.png)

原始日志：[logs/track_b_pg_jdbc_wal_cdc_terminal.log](./logs/track_b_pg_jdbc_wal_cdc_terminal.log)

新增真实线协议文件：`crates/flink-connectors/src/jdbc/pg_wire.rs`、`real_pg_tests.rs`，`crates/flink-connectors/src/cdc/pg_logical_cdc.rs`（并调整 `jdbc/{mod,jdbc_source,jdbc_sink}.rs`、`cdc/{mod,types}.rs`）。

## 四、Phase 3：真实 MariaDB 11.8.9（MySQL 二进制协议 + Binlog v4 ROW CDC，端口 13306）

### 启动与版本（原始日志摘录）

```text
$ /usr/sbin/mariadbd --version
/usr/sbin/mariadbd  Ver 11.8.9-MariaDB-0+deb13u1 from Debian for debian-linux-gnu on x86_64 (...)

$ tr '\0' ' ' < /proc/$(cat /tmp/m14-data/mysql/mysql.pid)/cmdline
/usr/sbin/mariadbd --no-defaults --datadir=/tmp/m14-data/mysql/data --tmpdir=/tmp/m14-data/mysql/tmp --socket=/tmp/m14-data/mysql/mysql.sock --pid-file=/tmp/m14-data/mysql/mysql.pid --bind-address=127.0.0.1 --port=13306 --server-id=13306 --log-bin=/tmp/m14-data/mysql/data/mysql-bin --binlog-format=ROW --binlog-row-image=FULL --innodb-buffer-pool-size=64M --max-connections=20 --performance-schema=OFF --log-error=/tmp/m14-data/mysql/mysql.log

                version: 11.8.9-MariaDB-0+deb13u1 from Debian-log
                log_bin: 1
          binlog_format: ROW
       binlog_row_image: FULL
        binlog_checksum: CRC32
              server_id: 13306
innodb_buffer_pool_size: 67108864
        max_connections: 20
     performance_schema: 0

$ ss -tlnp | grep 13306
LISTEN 0      54         127.0.0.1:13306      0.0.0.0:*    users:(("mariadbd",pid=3449191,fd=27))
```

### 实测命令与结果

```text
$ M14_REAL_MYSQL_ADDR=127.0.0.1:13306 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target mysql_binlog_cdc -- --nocapture
running 8 tests
test cdc::mysql_binlog_cdc::tests::column_definitions_and_text_rows ... ok
test cdc::mysql_binlog_cdc::tests::binary_columns_decimal_bit_and_long_char ... ok
test cdc::mysql_binlog_cdc::tests::format_description_crc32_and_rotate ... ok
test cdc::mysql_binlog_cdc::tests::handshake_v10_response_and_native_password ... ok
test cdc::mysql_binlog_cdc::tests::v1_rows_filtering_and_zero_end_positions ... ok
test cdc::mysql_binlog_cdc::tests::table_map_write_update_delete_v2_and_xid ... ok
test cdc::mysql_binlog_cdc::tests::packet_framing_and_partial_read_timeout ... ok
MySQL protocol v10, server 11.8.9-MariaDB-0+deb13u1 from Debian-log
2 snapshot rows at BinlogOffset { file: "mysql-bin.000001", position: 21210, gtid_set: None }
Row image positions [21783, 22079, 22079, 22314], committed at BinlogOffset { file: "mysql-bin.000001", position: 22345, gtid_set: None }
Row image positions [22636], committed at BinlogOffset { file: "mysql-bin.000001", position: 22667, gtid_set: None }
Row image positions [23252, 23252], committed at BinlogOffset { file: "mysql-bin.000001", position: 23283, gtid_set: None }
Row image positions [24170], committed at BinlogOffset { file: "mysql-bin.000001", position: 24201, gtid_set: None }
Row image positions [24170], committed at BinlogOffset { file: "mysql-bin.000001", position: 24201, gtid_set: None }
test cdc::mysql_binlog_cdc::tests::test_real_mysql_binlog_row_cdc_snapshot_incremental_and_restore ... ok

test result: ok. 8 passed; 0 failed; 0 ignored; 0 measured; 124 filtered out; finished in 0.28s

EXIT=0
```

（以上为本次收尾复核时重新执行的输出；位点数值随 binlog 增长而变化，与 Codex 首轮运行的位点不同属正常现象。）

真实用例 `test_real_mysql_binlog_row_cdc_snapshot_incremental_and_restore` 覆盖：
- HandshakeV10 握手（协议版本 10，服务端版本串 `11.8.9-MariaDB-...`），`root` 空密码登录；
- Snapshot 阶段：`LOCK TABLES ... READ` 下读取 2 行快照，并用 `SHOW MASTER STATUS`（失败时回退 `SHOW BINARY LOG STATUS`）取得一致水位 `mysql-bin.000001:21210`；
- 增量阶段：一个事务内 INSERT / UPDATE / DELETE，COM_REGISTER_SLAVE + COM_BINLOG_DUMP 拉取 Binlog，交付 4 个行镜像（`+I`、`-U`、`+U`、`-D`），UPDATE 前后镜像共享同一事件位点（22079），Checkpoint 推进到事务提交位点 22345；
- 恢复阶段：断开期间两次独立提交，把保存的 `BinlogOffset` 经 serde_json 序列化/反序列化后重新从该位点开始 dump，依次交付 1 个 INSERT 镜像与 2 个 UPDATE 镜像，无丢失无重复；随后空轮询确认无多余事件；
- 类型覆盖：TINYINT / SMALLINT / MEDIUMINT / INT UNSIGNED / FLOAT / DOUBLE / BIT(9) / DECIMAL(20,10) / CHAR(utf8mb4) / BLOB / TEXT / VARBINARY，SQL 文本结果与 Binlog 行镜像解码结果一致；过滤与不过滤两种流结果一致；
- 测试结束自动 `DROP DATABASE` 清理。

![Phase 3 真实 MariaDB Binlog ROW CDC 终端实测](./screenshots/track_b_mysql_binlog_cdc_terminal.png)

原始日志：[logs/track_b_mysql_binlog_cdc_terminal.log](./logs/track_b_mysql_binlog_cdc_terminal.log)

新增真实线协议文件：`crates/flink-connectors/src/cdc/mysql_binlog_cdc.rs`（由 `cdc/mod.rs` 导出）。

## 五、真实联调中发现并处理的线协议 / 认证 / 兼容性问题

以下按实现过程记录整理，均为在 `crates/flink-connectors/src/` 内的 Rust 代码处理，未改动任何 `Cargo.toml` / `Cargo.lock`，未添加 `#[ignore]`。

### Kafka（`kafka/wire_protocol.rs`、`binary_backend.rs`、`kafka_source.rs`）
1. **RecordBatch v2 校验**：实现纯 Rust CRC32C（Castagnoli）并校验批次 CRC，拒绝截断批次与非法 zigzag varint。
2. **事务控制记录与 abort 标记**：消费时跳过控制记录；按 producer 与 first offset 跟踪 aborted 事务，保证同一 producer abort 之后再次提交的批次仍可见，交错 abort 不会误隐藏其他 producer 的记录。
3. **有界读取结束判定**：当末尾 offset 只包含控制标记或已 abort 记录时，有界 split 仍需能正常结束；读取推进改为在收集成功后按已交付记录 offset 前进。
4. **read_committed 与 LSO**：Fetch 使用 Last Stable Offset，避免未结束事务把 Checkpoint 推过之后可能可见的记录。
5. **路由**：Topic 创建发往 Controller，读写发往分区 Leader。

### PostgreSQL（`jdbc/pg_wire.rs`、`cdc/pg_logical_cdc.rs`）
1. **SQL 出错后的事务状态**：出错后继续读取服务端事务状态，使同一连接可以执行回滚并复用；连接池只复用处于 idle 状态的会话。
2. **Snapshot 与增量衔接**：导入复制槽导出的快照，避免衔接期间的写入丢失或重复。
3. **事务边界与 Checkpoint**：按已提交事务整体返回，Checkpoint 使用 commit-end LSN；同一 UPDATE 的前后镜像共享真实 WAL LSN。
4. **恢复位点校验**：拒绝早于复制槽已确认位点的 Checkpoint，避免 PostgreSQL 从更靠后的位置开始而静默跳过变更。
5. **半包与解码错误**：只在帧之间重试空闲读取；帧被截断或解码失败时关闭连接，防止后续 Checkpoint 确认一个不完整事务。
6. **首轮实测暴露的测试断言问题**：batch 2 恰好从 batch 1 的排他 commit end 开始，原断言过严，已修正断言。
7. **已知限制**：真实 PG 使用 trust 认证，cleartext 密码报文仅离线验证；PostgreSQL `NUMERIC` 映射为 `Double`，可能损失精度。

### MySQL / MariaDB（`cdc/mysql_binlog_cdc.rs`）
1. **CRC32 Binlog 校验和**：MariaDB 11.8 默认 `binlog_checksum=CRC32`，dump 前执行 `SET @master_binlog_checksum = @@global.binlog_checksum`，并在 FORMAT_DESCRIPTION_EVENT 指示 CRC32 时剥离并校验末尾 4 字节。
2. **MariaDB 结束位点为 0**：MariaDB 11.4+ 对缓存事件可能把 `end_log_pos` 置 0，解码时按事件长度推算，不依赖该字段。
3. **列元数据缺失**：MariaDB 写 Binlog 时省略部分列元数据，过滤流读取表的列定义以区分 TEXT/BLOB、有符号/无符号整数；不过滤流按表缓存列定义，Binlog 自带元数据优先。
4. **VARCHAR 长度前缀**：长度前缀取决于最大字节宽度，utf8mb4 下 `VARCHAR(64)` 已需两字节前缀；两种前缀均支持，并用超过 255 字节的 note 实测。
5. **位点查询兼容**：优先 `SHOW MASTER STATUS`，失败时回退 `SHOW BINARY LOG STATUS`（MySQL 8.4+）。
6. **认证**：支持空密码与 `mysql_native_password` SHA-1 scramble；遇到 AuthSwitch 时仅接受 native 或空密码下的 `caching_sha2_password`，其余插件明确报错。`caching_sha2_password` 完整流程与 Oracle MySQL 8 默认认证未在真实服务端实测。
7. **事务提交边界**：在 XID 之前超时或断开时，Checkpoint 保持在上一个已完成事务。
8. **半包读取**：超时后保留已读到的部分 packet，流可从网络读取中途继续。
9. **Snapshot 一致性**：使用 `LOCK TABLES ... READ` 保证快照与水位一致（扫描期间会阻塞写入）。

## 六、资源清理与最终门禁

### 资源清理
- Phase 1 Kafka、Phase 2 PostgreSQL 已在各自阶段结束后停止并清理数据目录。
- Phase 3：证据落盘后执行 `kill $(cat /tmp/m14-data/mysql/mysql.pid)`（PID 3449191），确认进程退出；随后 `rm -rf /tmp/m14-data/mysql`。
- 清理后复查：无 `kafka` / `postgres` / `mariadbd` / `mysqld` 进程；端口 `19092` / `19093` / `15432` / `13306` 均未监听；`/tmp/m14-data/` 为空目录。

### 最终干净门禁（无外部服务运行、无 `M14_REAL_*` 环境变量）

| 命令 | 结果 |
|---|---|
| `cargo +1.85.1-x86_64-unknown-linux-gnu fmt -p flink-connectors -- --check` | 通过，EXIT=0，0 差异 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu clippy -p flink-connectors --all-targets --target-dir /tmp/flink-m14-conn-target -- -D warnings` | 通过，EXIT=0，0 警告 |
| `cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-connectors --target-dir /tmp/flink-m14-conn-target` | 单元测试 **132 passed**；文档测试 **2 passed**；0 failed / 0 ignored，EXIT=0 |

未设置 `M14_REAL_*` 时，真实用例自动退化为纯编解码测试并正常返回，因此干净门禁不依赖任何外部服务。

### Cargo 清单
- 根 `Cargo.toml`、`Cargo.lock` 修改时间仍为 2026-12-28 03:37 PST，`crates/flink-connectors/Cargo.toml` 为 2026-12-27 21:43 PST，均早于 M14 开始时间；`find -newermt '2026-12-28 06:00'` 未发现任何被改动的 `Cargo.*`。
- SHA-256：`Cargo.toml` `4444dd3468bacbd44229334ef5ae9b88aa7c33b65a96cbe0552e449195853d7b`；`Cargo.lock` `00e4ce2aa7f79aedaccc2b2a4b6c795078a551ff7dbc1e5456c0561db92c877e`；`crates/flink-connectors/Cargo.toml` `a5237f520387bb927411e6b940e9409424fea9b41d96e7fd49377839b9c91aa5`。

## 七、结论与未覆盖项
- Track B 三项真实联调（Kafka KRaft 2PC、PostgreSQL JDBC + WAL 逻辑复制 CDC、MariaDB 上的 MySQL 二进制协议 + Binlog ROW CDC）均已在真实服务端实测通过，证据日志与截图齐全，最终门禁全绿。
- 未覆盖：真实 Oracle MySQL Server（含 MySQL 8 默认 `caching_sha2_password` 完整认证、v2 Rows Event 的真实服务端验证）；真实 MongoDB / Elasticsearch（本轮资源安排下未补跑）。
