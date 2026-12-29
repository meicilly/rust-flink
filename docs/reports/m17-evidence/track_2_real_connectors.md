# M17 Track 2 全栈真实外部服务连接器实测报告

- **负责角色**：RH连接器与格式
- **项目路径**：`/workspace/rust-flink`
- **工具链与构建目录**：`/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu`，统一复用 `--target-dir /tmp/flink-m17-target`（已保留供后续轨道复用）
- **实测时间**：2026-12-29 14:30–15:29 UTC+8（箱内系统时钟标注为 2026-12-28 22:30–23:29 PST）
- **真实性声明**：本报告所列 **8 类外部服务端全部在本机真实安装并拉起真实服务端进程**，严格遵守“**任一时刻最多运行 1 个外部服务、最低堆/缓冲池配置、测完立刻停服并清理 `/tmp/m17-data/track2/`**”的串行红线，**零 Mock 充数、零修改 `Cargo.toml` / `Cargo.lock`**。其中 MariaDB 11.8.9 兼容 MySQL 二进制协议与 Binlog v4 ROW 格式，但并非 Oracle MySQL Server，边界已在“已知限制与未覆盖项”中诚实披露。

---

## 一、环境与资源约束

- **主机规格**：Debian GNU/Linux 13 (trixie)，`x86_64`，8 vCPU / 15 GiB RAM（无 Swap，无 Docker），`glibc 2.41`
- **JDK**：Temurin OpenJDK `17.0.21.1+2`（`/workspace/rust-flink/tools/jdk`）；Elasticsearch 8.17.0 使用自带捆绑 JVM 23
- **磁盘控制**：
  - 已有服务复用 `/opt/m14-services/{kafka,minio,hadoop}` 与系统已装 PostgreSQL 17.12 / MariaDB 11.8.9；
  - 新增扩展真实服务端统一安装至 `/opt/m17-services/{mongodb,elasticsearch,pulsar}`，绝不向 `/workspace` 写入大包或临时数据；
  - 全部运行期数据均置于 `/tmp/m17-data/track2/<service>/`，测完已全部清空；`/tmp/flink-m17-target`（14G）按要求保留。
- **CLI 协同记录**：本轮优先尝试 `agy --model gemini-4-carbon-high`，返回 `FAILED_PRECONDITION (code 400): User location is not supported for the API use.`，按降级红线切换 Codex CLI（`codex exec -m gpt-6.3-astra ...`，强制 `timeout -k 30 900`）完成 MongoDB 原生 BSON OP_MSG、Elasticsearch 8.17 HTTP/Bulk/`search_after` 兼容加固以及 Pulsar 原生二进制 Protobuf v2 线协议实现。

---

## 二、全栈真实外部服务实测总览矩阵（8/8 全部真机通过）

| # | 连接器 / 组件 | 真实服务端精确版本 | 端口 | 最小资源配置 | 实测项 | 实测通过数 | 真实服务端 | 原始日志 |
|---|---|---|---|---|---|---|---|---|
| 1 | `flink-connectors::kafka` | Apache Kafka `3.9.0`（KRaft 单节点） | `19092` / `19093` | `KAFKA_HEAP_OPTS="-Xms128m -Xmx256m"`，单分区单副本 | 生产/消费、2PC Exactly-Once（正常提交 + 中止回滚在 `READ_COMMITTED` 零脏读）、Checkpoint 恢复 | **10 passed / 0 failed** | 是 | [track2_kafka_kraft_2pc.log](logs/track2_kafka_kraft_2pc.log) |
| 2 | `flink-connectors::{jdbc,cdc}` | PostgreSQL `17.12`（Debian `17.12-0+deb13u1`） | `15432` | `shared_buffers=32MB`、`max_connections=20`、`work_mem=4MB`、`wal_level=logical` | JDBC v3 读写事务 + WAL 逻辑复制 `pgoutput` CDC + LSN Checkpoint 断连恢复零丢零重 | **6 + 7 = 13 passed / 0 failed** | 是 | [track2_pg_jdbc_wal_cdc.log](logs/track2_pg_jdbc_wal_cdc.log) |
| 3 | `flink-connectors::cdc` | MariaDB `11.8.9`（`11.8.9-MariaDB-0+deb13u1`） | `13306` | `innodb_buffer_pool_size=64M`、`max_connections=20`、`performance_schema=OFF`、`binlog_format=ROW` | MySQL v10 二进制协议 + Binlog v4 ROW CDC（快照 → INSERT/UPDATE/DELETE → 断连位点恢复） | **8 passed / 0 failed** | 是（MariaDB 兼容层） | [track2_mariadb_binlog_cdc.log](logs/track2_mariadb_binlog_cdc.log) |
| 4a | `flink-filesystems::s3` | MinIO `RELEASE.2025-09-07T16-13-09Z` | `19001` / `19002` | `GOMEMLIMIT=256MiB`（实测 RSS 126 MB） | 10 组 S3 场景（读写/分段/目录 rename/跨页 1,003 键/冲突）+ 8 路并发独占写竞争 | **10 场景 + 8 路竞争全部 PASS** | 是 | [track2_minio_s3.log](logs/track2_minio_s3.log) |
| 4b | `flink-filesystems::hdfs` & `flink-yarn` | Apache Hadoop `3.4.3`（NN/DN/RM/NM） | `19870` / `19000` / `18088` / `18030` / `18041` | 4 守护进程均 `-Xms128m -Xmx256m`、`ActiveProcessorCount=2` | WebHDFS 读写/307/原子 rename/删除 + YARN REST v1 + 原生 `hrpc` v9（SIMPLE/TOKEN 认证 + 容器启停 + `yarn_native_interop_smoke.sh`）+ HTTPS TLS 回归（8 + 5） | **WebHDFS/YARN 全 PASS + TLS 13/13** | 是（TLS 为环回对端实测） | [track2_hadoop_hdfs_yarn.log](logs/track2_hadoop_hdfs_yarn.log) |
| 5a | `flink-connectors::mongodb` | MongoDB Community `8.0.4`（`debian12 x86_64`） | `27017` | `--wiredTigerCacheSizeGB 0.25`（实测 RSS 127 MB） | 纯 Rust 原生 BSON + `OP_MSG`（2013）线协议：`buildInfo`/批量 Insert/Upsert/Delete/DuplicateKey 11000/多批 `find`+`getMore` 游标翻页/Checkpoint 恢复 | **25 passed / 0 failed** | 是 | [track2_mongodb_real.log](logs/track2_mongodb_real.log) |
| 5b | `flink-connectors::elasticsearch` | Elasticsearch `8.17.0`（bundled JVM 23） | `19200` / `19300` | `-Xms256m -Xmx256m`、`discovery.type=single-node`、`xpack.security.enabled=false` | HTTP/1.1 `_bulk`（Index/Upsert/Delete + Checkpoint flush）+ `_refresh` + 显式字段 `search_after` 多页翻页与断连恢复 | **16 passed / 0 failed** | 是 | [track2_elasticsearch_real.log](logs/track2_elasticsearch_real.log) |
| 5c | `flink-connectors::pulsar` | Apache Pulsar `3.3.2`（standalone） | `6650` / `8080` | `PULSAR_MEM="-Xms256m -Xmx512m -XX:MaxDirectMemorySize=256m"`、`--no-functions-worker --no-stream-storage` | 纯 Rust 原生 Pulsar Binary Protocol v2（Protobuf `BaseCommand` + `0x0e01` CRC32C）：握手（`protocol_version=17`）、生产校验 `SendReceipt`、订阅消费 ACK + Checkpoint 断连续读 | **18 passed / 0 failed** | 是 | [track2_pulsar_real.log](logs/track2_pulsar_real.log) |

---

## 三、分项实测过程、关键日志摘录与高清终端截图

### 3.1 真实 Kafka 3.9.0 KRaft + PostgreSQL 17.12 + MariaDB 11.8.9

![M17 Track 2 真实 Kafka / PostgreSQL / MariaDB 实测终端截图](screenshots/track2_kafka_pg_mariadb_real.png)

- **Apache Kafka 3.9.0 KRaft**：
  - 启动配置：`process.roles=broker,controller`、`listeners=PLAINTEXT://127.0.0.1:19092,CONTROLLER://127.0.0.1:19093`、`offsets.topic.replication.factor=1`、`transaction.state.log.replication.factor=1`、`transaction.state.log.min.isr=1`、`KAFKA_HEAP_OPTS="-Xms128m -Xmx256m"`。
  - 实测命令：`M14_REAL_KAFKA_ADDR=127.0.0.1:19092 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors kafka -- --nocapture`
  - 结果：`10 passed; 0 failed; 0 ignored`（0.63s），完整验证 2PC 正常提交与中止回滚事务在 `READ_COMMITTED` 隔离级别下的零脏读及 Checkpoint 恢复。
- **PostgreSQL 17.12**：
  - 启动配置：`initdb -U postgres --auth=trust` + `wal_level=logical`、`shared_buffers=32MB`、`max_connections=20`、`work_mem=4MB`、`max_replication_slots=4`、`max_wal_senders=4`。
  - 实测命令：`M14_REAL_PG_ADDR=127.0.0.1:15432 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors real_pg -- --nocapture` 及 `pg_logical_cdc`。
  - 结果：`real_pg: 6 passed`（0.02s），`pg_logical_cdc: 7 passed`（0.04s），真实捕获 `xid 747`（4 images, LSN `0/154D4E8`）与 `xid 748`（3 images, LSN `0/154D618`）并完成断连恢复零丢零重。
- **MariaDB 11.8.9**：
  - 启动配置：`/usr/sbin/mariadbd --no-defaults --port=13306 --server-id=13306 --log-bin=... --binlog-format=ROW --binlog-row-image=FULL --innodb-buffer-pool-size=64M --max-connections=20 --performance-schema=OFF`。
  - 实测命令：`M14_REAL_MYSQL_ADDR=127.0.0.1:13306 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors mysql_binlog_cdc -- --nocapture`
  - 结果：`8 passed; 0 failed; 0 ignored`（0.27s），真实完成 2 行快照（`mysql-bin.000001:1512`）→ INSERT/UPDATE/DELETE（`2629` / `2945` / `3555` / `4467`）→ 断连恢复校验。

---

### 3.2 真实 MinIO S3 + Apache Hadoop 3.4.3（WebHDFS + YARN REST v1 / Native `hrpc` v9）

![M17 Track 2 真实 MinIO S3 与 Apache Hadoop 3.4.3 实测终端截图](screenshots/track2_minio_hadoop_ext_real.png)

- **MinIO S3（`RELEASE.2025-09-07T16-13-09Z`）**：
  - 启动命令：`GOMEMLIMIT=256MiB /opt/m14-services/minio/minio server /tmp/m17-data/track2/minio/data --address 127.0.0.1:19001 --console-address 127.0.0.1:19002`
  - 结果：全部 10 组 S3 场景（`objects`、`multipart`、`exclusive`、`implicit`、`marked`、`trailing`、`empty`、`nonrecursive`、`conflicts`、`pages` 跨页移动 1,003 键）`failed=0`；8 路并发独占写竞争（`write_atomic NoOverwrite`）仅 1 路胜出，分段上传条件覆盖冲突正确返回 HTTP 412。
- **Apache Hadoop 3.4.3（NN / DN / RM / NM 四守护进程）**：
  - 启动配置：4 个守护进程全部使用 `HADOOP_HEAPSIZE_MIN=128m`、`HADOOP_HEAPSIZE_MAX=256m`、`-XX:ActiveProcessorCount=2`，数据目录 `/tmp/m17-data/track2/hadoop`。
  - 结果：
    - `HadoopFileSystem`（WebHDFS）：多层 `mkdirs`、小文件/二进制/1.31MB 大文件 307 重定向读写逐字节一致、原子 `rename` 冲突拒绝（HTTP 403）与强制覆盖、递归删除、缺失路径 HTTP 404 全部 `PASS`；
    - YARN REST v1 + 原生 `hrpc` v9：两次真实提交 Application（`application_1798526042979_0001` 与 `0002`），完成 WebHDFS staging、真实 AM 启动、AMRMToken + NMToken SASL 认证、真实工作容器启动（`RUNNING`）与停止、`yarn_native_interop_smoke.sh --transport-mode hrpc` 返回 `YARN smoke OK`、最终 `KILLED` 与 staging 自动回收；
    - HTTPS / TLS 双向认证环回回归：`flink-filesystems --test webhdfs_https_tls`（`8 passed`）与 `flink-yarn --test https`（`5 passed`）。

---

### 3.3 扩展连接器真实服务端攻关（全部 3 项真机落地）

#### (1) 真实 MongoDB 8.0.4（原生 BSON + `OP_MSG` 二进制线协议）

![M17 Track 2 真实 MongoDB 8.0.4 实测终端截图](screenshots/track2_mongodb_real.png)

- **启动命令**：`/opt/m17-services/mongodb/bin/mongod --dbpath /tmp/m17-data/track2/mongodb/db --bind_ip 127.0.0.1 --port 27017 --wiredTigerCacheSizeGB 0.25 --logpath ... --pidfilepath ... --fork`
- **实测命令**：`M17_REAL_MONGO_ADDR=127.0.0.1:27017 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors mongodb -- --nocapture`
- **结果**：`25 passed; 0 failed; 0 ignored`（0.03s），包括针对真实 `mongod v8.0.4` 的 `buildInfo`、批量 Insert/Upsert/Delete、Duplicate Key `11000` 错误识别、小 `batchSize` 触发真实 `find`+`getMore` 多批游标翻页与 Checkpoint 状态恢复。

#### (2) 真实 Elasticsearch 8.17.0（HTTP/1.1 Bulk Sink + 显式字段 `search_after` Source）

![M17 Track 2 真实 Elasticsearch 8.17.0 实测终端截图](screenshots/track2_elasticsearch_real.png)

- **启动配置**：`/opt/m17-services/elasticsearch/bin/elasticsearch`，`jvm.options` 为 `-Xms256m -Xmx256m`，`discovery.type=single-node`、`xpack.security.enabled=false`、`xpack.ml.enabled=false`、`http.port=19200`。
- **实测命令**：`M17_REAL_ES_ADDR=http://127.0.0.1:19200 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors elasticsearch -- --nocapture`
- **结果**：`16 passed; 0 failed; 0 ignored`（0.76s），真实连通集群 `flink-m17-es`（`version.number=8.17.0`），完成 12 次 Bulk 写操作（Index/Upsert/Delete + Checkpoint flush）→ `_refresh` → 显式整数 `id` 字段 `search_after` 多页翻页（每页 2 条）与断连恢复零丢零重 → 自动删除测试索引。

#### (3) 真实 Apache Pulsar 3.3.2 Standalone（原生 Binary Protocol v2，Protobuf + CRC32C）

![M17 Track 2 真实 Apache Pulsar 3.3.2 实测终端截图](screenshots/track2_pulsar_real.png)

- **启动命令**：`PULSAR_MEM="-Xms256m -Xmx512m -XX:MaxDirectMemorySize=256m" /opt/m17-services/pulsar/bin/pulsar standalone --metadata-dir ... --bookkeeper-dir ... --no-functions-worker --no-stream-storage`
- **实测命令**：`M17_REAL_PULSAR_ADDR=127.0.0.1:6650 cargo +1.85.1-x86_64-unknown-linux-gnu test --target-dir /tmp/flink-m17-target -p flink-connectors pulsar -- --nocapture`
- **结果**：`18 passed; 0 failed; 0 ignored`（0.84s），真实握手输出 `Pulsar server_version=Pulsar Server3.3.2 protocol_version=17`，通过纯 Rust 原生二进制线协议完成多条带 `partition_key` 与 `event_time` 消息的发送与 `SendReceipt` 校验、订阅消费前半批 ACK + Checkpoint `MessageId` 持久化、断开重连后从断点续读剩余消息并 ACK，零丢零重。

---

## 四、本轮代码修复与协议升级清单（零 Cargo 依赖变更）

以下变更全部位于 `crates/flink-connectors/src/`，**未修改任何 `Cargo.toml` 或 `Cargo.lock`**：

1. **MongoDB 原生 BSON + `OP_MSG` 二进制线协议**（淘汰原有 JSON-body 模拟传输）：
   - 新增 `crates/flink-connectors/src/mongodb/bson.rs`（386 行）：纯 Rust 实现标准 BSON 二进制编解码与严格边界校验；
   - 更新 `crates/flink-connectors/src/mongodb/{wire.rs, mock_server.rs, mod.rs, mongodb_sink.rs, mongodb_source.rs, store.rs, tests.rs}`：统一使用真实 MongoDB `OP_MSG`（opcode 2013）+ BSON 文档传输，补齐 `$db`、`Int64` `cursor_id`、`writeErrors`（含 `11000` 重复键）解析及 `M17_REAL_MONGO_ADDR` 真实集成测试。
2. **Elasticsearch 8.17 HTTP/Bulk/`search_after` 兼容加固**：
   - 更新 `crates/flink-connectors/src/elasticsearch/{http.rs, elasticsearch_sink.rs, elasticsearch_source.rs, tests.rs}`：补齐 GET/PUT/POST/DELETE 与 chunked 结束校验、加强 Bulk 响应解析与文档 ID/错误标志校验、新增显式排序字段 `search_after` 分页与检查点恢复（规避 ES 8.17 默认禁止 `_id` 排序限制），并新增 `M17_REAL_ES_ADDR` 真实集成测试。
3. **Apache Pulsar 原生 Binary Protocol v2 线协议**（突破原有仅支持内存/JSON 模拟的限制）：
   - 新增 `crates/flink-connectors/src/pulsar/wire_protocol.rs`（~850 行）：纯 Rust 实现标准 Protobuf 线编码、Castagnoli CRC32C 校验与 Pulsar `BaseCommand`（`Connect`/`Connected`/`Producer`/`Send`/`SendReceipt`/`Subscribe`/`Flow`/`Message`/`Ack`/`Seek`/`Ping`/`Pong`/`Close*`）；
   - 更新 `crates/flink-connectors/src/pulsar/{mod.rs, broker.rs, pulsar_sink.rs, pulsar_source.rs, tests.rs}`：将原生二进制客户端接入 `PulsarSink`/`PulsarSource`，保留原有内存/环回单测并新增离线 Protobuf/CRC32C 单测及 `M17_REAL_PULSAR_ADDR` 真实集成测试。

---

## 五、已知限制与未覆盖项（诚实披露）

1. **MySQL 服务端边界**：本机 Debian 13 仓库提供的是 **MariaDB 11.8.9**（`mariadbd`），而非 Oracle MySQL 8.x Server；MySQL 8.x 专有 `v2 Rows Event` 仅通过离线编解码 fixture 验证，未在真实 Oracle MySQL 8.x 实例上实测。
2. **Hadoop / YARN HTTPS TLS 边界**：真实 Apache Hadoop 3.4.3 单节点以 `SIMPLE` + `AMRMToken`/`NMToken` SASL 模式实测（`hrpc` v9 TOKEN 路径为真实 Java 守护进程实测）；WebHDFS 与 YARN RM 的 HTTPS/mTLS 握手验证基于 `webhdfs_https_tls`（8 用例）与 `https`（5 用例）环回 TLS 对端测试，未在 Hadoop 侧启用 Kerberos KDC 或 SSL keystore。
3. **扩展连接器高级集群特性**：MongoDB 8.0.4、Elasticsearch 8.17.0 与 Apache Pulsar 3.3.2 均在单节点低资源模式下完成端到端真实读写、分页/游标与 Checkpoint 恢复实测；多节点副本集事务（MongoDB ReplicaSet）、ES HTTPS/API-Key 认证集群、Pulsar 服务端 Transaction Coordinator（2PC）留待多机/容器化环境进一步验证。
4. **Antigravity CLI 区域限制**：本机执行 `agy --model gemini-4-carbon-high` 返回 `FAILED_PRECONDITION (400): User location is not supported for the API use.`，代码编写与协议升级由 Codex CLI 兜底完成。

---

## 六、最终回归门禁与环境清理核验

在**不设置任何 `M14_REAL_*` / `M17_REAL_*` 环境变量**且**零外部服务端运行**的条件下，复用 `--target-dir /tmp/flink-m17-target` 实测门禁结果如下：

| 门禁项 | 命令 / 范围 | 结果 |
|---|---|---|
| 代码格式 | `cargo +1.85.1 fmt -p flink-connectors -- --check` | **0 diff（PASS）** |
| 静态检查 | `cargo +1.85.1 clippy --target-dir /tmp/flink-m17-target -p flink-connectors --all-targets -- -D warnings` | **0 warnings（PASS）** |
| `flink-connectors` 单测 + 文档测试 | `cargo +1.85.1 test --target-dir /tmp/flink-m17-target -p flink-connectors` | **143 passed + 2 doc-tests passed，0 failed，0 ignored** |
| `flink-filesystems` 单测 + TLS + 文档测试 | `cargo +1.85.1 test --target-dir /tmp/flink-m17-target -p flink-filesystems` | **37 + 8 + 1 = 46 passed，0 failed，0 ignored** |
| `flink-yarn` 单测 + 集成 + 文档测试 | `cargo +1.85.1 test --target-dir /tmp/flink-m17-target -p flink-yarn` | **68 + 10 + 12 + 7 + 5 + 12 + 2 = 116 passed，0 failed，0 ignored** |
| Cargo 清单完整性 | `Cargo.toml` / `Cargo.lock` mtime 与校验 | **零修改** |
| 进程与临时数据清理 | `ps aux` + `rm -rf /tmp/m17-data/track2` | **零外部服务端残留进程**；`/tmp/m17-data/track2` 已清空；`/tmp/flink-m17-target`（14G）已保留 |
| 磁盘健康度 | `df -h` | `/` 与 `/tmp` 剩余 **64G**（51%），`/workspace` 剩余 **33G**（73%） |
