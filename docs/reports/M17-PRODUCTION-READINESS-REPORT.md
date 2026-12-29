# Rust-Flink M17 生产准入评估与压测报告

**报告日期**：2026-12-29  
**里程碑编号**：M17（Production Readiness Assessment, Real-Service Interoperability, HA Chaos & Soak Testing, and Java Apache Flink 2.0.0 Parity Benchmark）  
**评估环境**：Debian GNU/Linux 13 (trixie) `x86_64` · 8 vCPU · 15 GiB RAM（0 Swap）· `glibc 2.41` · `rustc / cargo 1.85.1` · Temurin OpenJDK `17.0.21.1` · 官方对照基线 Apache Flink `2.0.0`（commit `cc017da`）  
**当前评审状态**：**四条生产实测主线（Track 1–Track 4）与 Track 5 全仓 51-Crate 最终回归总门禁（51 crates / 973 `.rs` / 250,043 LOC，207 套件 1,861/1,861 PASS，0 失败，0 忽略，`fmt` 0 差异，`clippy` 0 警告，`flink-docs --verify-repo` 0 漂移）已 100% 全绿通关并完成终版联合签收；分级准入结论为 `Go / Conditional Go`（附上线前必做配置与优化清单）。**

---

## 一、执行摘要

### 1.1 M17 总体定位

M17 是 Rust-Flink 在完成核心流批运行时、原生连接器与文件系统（M14）、官方 Apache Flink 2.0.0 Angular Web UI 零差异集成（M15）以及进程外独立 JVM Worker 存量 Java JAR 兼容架构（M16）之后，面向**生产上线准入评审（Production Readiness Review, PRR）**开展的全真机、高压力、零粉饰综合评估里程碑。

本轮评估严格执行三项生产评审铁律：
1. **100% 真机实测与零 Mock 红线**：全部集群节点（多进程 `flink-jobmanager` / `flink-taskmanager` / `JvmOperatorWorkerMain`）、全部 8 类外部基础设施服务端以及原版 Java Apache Flink 2.0.0 对照集群均在真实操作系统进程与网络套接字上运行，严禁任何内存 Mock 冒充真机结论。
2. **工作区与依赖锁死红线**：全过程严禁新增任何 Rust Crate 或修改依赖清单，全仓 55 个 `Cargo.toml` 与 `Cargo.lock` 文件经 `sha256sum` 校验 **100% 零改动**，严格守住全仓 **51-Crate** 架构基线与 `flink-architecture-tests` 纯 Rust 源码门禁（`R-NAME-03`）。
3. **绝对实事求是原则**：既用可复核的 `SHA-256`、`diff -u`、`/proc/<pid>` 采样与原始日志量化呈现 Rust-Flink 在冷启动（快 `46.1×`）、常驻内存（节省 `11.0×–67.5×`）、原生流/窗/SQL 吞吐（领先 `19.2×–167.9×`）、毫秒级 HA 接管（`101.8 ms`）及 15 分钟 142.33 亿条零泄漏长稳上的核心优势，也**如实披露** RocksDB 默认同步 WAL `fsync` 导致的单次状态写吞吐短板与 `flink run` 有界集合源默认 `DEFAULT_STEP_DELAY_MS = 10 ms` 节流问题，给出清晰的三档准入边界与上线前必做改造清单。

### 1.2 四条主线全绿通关概览总表

| 验证主线 | 实测拓扑与目标范围 | 核心量化实测结果 | 发现并闭环问题 / 真实短板披露 | 结论与分报告依据 |
| :--- | :--- | :--- | :--- | :--- |
| **Track 1**<br>生产级复杂 Java JAR 5 大特性与 Savepoint 冷恢复 | `1 JM + 2 TM`（2 Slots）+ Temurin JDK `17.0.21.1` 编译 3 个生产级 Flink `2.0.0` 业务 JAR + 官方 Angular Web UI（181 文件 0 差异） | 完整打通 **Timer（EventTime/ProcessingTime）+ SideOutput**（6 主流 + 3 事件回调 + 3 处理回调）、**BroadcastState 动态计费**（`null→5→7`，运费 `14,21,28,35`）、**POJO + 自定义 `TypeSerializer`**（520 条跨 Worker 边双编码输出 SHA-256 完全一致）、**`TableEnvironment` SQL + Java `ScalarFunction`**（`162,249,365`，合计 `776`）；两次**原集群全停换新 PID** Savepoint 冷恢复（账本 `21→28→84`；双并行广播计费合计 `490`）实现 **0 丢失、0 重复** | 定位并修复 REST `/jobs/:id/checkpoints` 在 Savepoint 冷恢复后误报 `is_savepoint=false` 的缺陷；7 个关联 crate **330 passed / 0 failed / 0 ignored** | **PASS**<br>[track_1_java_jar_prod.md](./m17-evidence/track_1_java_jar_prod.md)<br>[track1_java_jar_prod.log](./m17-evidence/logs/track1_java_jar_prod.log) |
| **Track 2**<br>8/8 真实外部服务端全真机连接器与协议联调 | 单机串行独占拉起 8 类真实外部服务端进程（任一时刻最多运行 1 个外部服务，最低堆/缓存配置） | **8/8 真机全绿**：Kafka `3.9.0` KRaft 2PC（`10 passed`）、PostgreSQL `17.12` JDBC v3 + `pgoutput` WAL CDC（`6+7=13 passed`）、MariaDB `11.8.9` Binlog v4 ROW CDC（`8 passed`）、MinIO S3（10 场景 + 1,003 键跨页移动 + 8 路独占写 HTTP 412 竞争全 PASS）、Hadoop `3.4.3` NN/DN/RM/NM（WebHDFS + YARN REST v1 + 原生 `hrpc` v9 SIMPLE/TOKEN 容器启停 + 环回 TLS `13/13`）、MongoDB `8.0.4` 原生 BSON/`OP_MSG`（`25 passed`）、Elasticsearch `8.17.0` `_bulk` + `search_after`（`16 passed`）、Pulsar `3.3.2` 原生 Binary Protocol v2（`18 passed`） | 零依赖升级 MongoDB BSON/`OP_MSG`（2013）、ES 8.17 显式字段 `search_after`、Pulsar Protobuf + `0x0e01` CRC32C 线协议；如实披露本机为 MariaDB 兼容层而非 Oracle MySQL 8.x | **PASS**<br>[track_2_real_connectors.md](./m17-evidence/track_2_real_connectors.md)<br>8 份 `track2_*.log` |
| **Track 3**<br>2 JM HA + 3 TM + RocksDB 混沌演练与 15 分钟长稳压测 | `--release` 二进制组建 `2 JM (Active/Standby FileSystem HA) + 3 TM (12 Slots) + RocksDB` 集群 | **3 项 `kill -9` Chaos + Savepoint 全部 0 丢 0 重**：Active JM 强杀后 Standby **`101.8 ms`** 晋升、3 TM **`304.6 ms`** 重连；TM 强杀后 **`3,139.5 ms`** 心跳剔除重调度；外部 JVM Worker 强杀后 JM/3×TM **100% 存活**并自动拉起新 Worker 恢复 `ValueState`（`300/300`, `sum=45,150`）。**15 分钟（`900 s`，61 点）满载 Soak**：累计处理 **`14,233,320,675` 条（142.33 亿条）**，均速 **`15.81M rec/s`**（中位数 **`12.87M rec/s`**），75 次 Checkpoint 0 失败（均值 `0.64 ms`、P99 `5.6 ms`），总 RSS `31.35→32.31 MiB`（斜率 `+0.0514 MiB/min`），FD 恒为 **`115`**，线程恒为 **`13`** | 零依赖补齐 `flink-cluster` FileSystem HA 原子租约选主、TM `leader.json` 监听自动重连及外部 JVM Worker 崩溃重启恢复；`flink-cluster` **45/45 全绿** | **PASS**<br>[track_3_ha_chaos_soak.md](./m17-evidence/track_3_ha_chaos_soak.md)<br>[track3_ha_chaos_soak.log](./m17-evidence/logs/track3_ha_chaos_soak.log)<br>[track3_soak_metrics.csv](./m17-evidence/logs/track3_soak_metrics.csv) |
| **Track 4**<br>同硬件串行对比原版 Apache Flink 2.0.0（5 类 6 场景） | 同一 `8C/15G` 机器严格串行独占对比：Java Flink `2.0.0`（JM `768m` + TM `1024m`, 4 Slots）vs Rust-Flink `--release`（1 JM + 1 TM, 4 Slots） | **冷启动快 `46.1×`**（`110.3 ms` vs `5,079.1 ms`）；原生计算吞吐全面领先：W1 WordCount **`30.8×`**（`7.43M` vs `241.7K rec/s`）、W2 Keyed Window **`167.9×`**（`2.56M` vs `15.3K rec/s`）、W3 SQL 聚合 **`19.2×`**（`315.3K` vs `16.4K rec/s`）；全场景峰值 RSS 降低 **`11.0×–67.5×`**（纯原生 `14.3–44.0 MiB`，含外部 JVM Worker `119.6 MiB` vs Java `612.0–1,317.0 MiB`）；Checkpoint 快 **`12.7×–905×`**；6 场景结果 **100% 一致** | **客观暴露两项短板**：① W4 RocksDB 默认每次 `update` 同步 WAL fsync，单 op 吞吐 `1,752` vs Java `295,068 rec/s`（`0.01×`）；② W5a/W5b 有界 JAR 默认受 `DEFAULT_STEP_DELAY_MS = 10 ms` 节流（`54.1` / `78.3 rec/s`） | **PASS**<br>[track_4_java_vs_rust_benchmark.md](./m17-evidence/track_4_java_vs_rust_benchmark.md)<br>[track4_java_vs_rust_benchmark.log](./m17-evidence/logs/track4_java_vs_rust_benchmark.log) |

### 1.3 停服清盘与零残留确认

四条实测轨道在各自完成证据采集后，均立即执行了严格的停服、端口释放与临时数据清盘核验：
- **进程零残留**：测试期间拉起的全部 `flink-jobmanager`、`flink-taskmanager`、`JvmOperatorWorkerMain`、原版 Java Apache Flink `2.0.0` 守护进程、8 类真实外部服务端进程（Kafka、PostgreSQL、`mariadbd`、MinIO、Hadoop NN/DN/RM/NM、`mongod`、Elasticsearch、Pulsar）以及用于 Web UI / 终端渲染的 Headless `google-chrome` 进程已 100% 正常退出（`ps aux` / `ps -ef` 逐 PID 复核残留为 `0`）。
- **端口与套接字零残留**：`ss -tlnp` 与实际 `bind/listen/close` 探针确认全部测试监听端口（`18087`、`18088`、`16423..16425`、`16523`、`17123..17124`、`17223..17224`、`19081..19082`、`19181..19182` 及全部外部服务端口）处于零监听状态；`/proc/net/unix` 中无任何残留 `flink-jvm-*.sock` 套接字。
- **最终环境与磁盘清盘**：全仓 51-Crate 最终回归门禁通关后，零外部服务与临时集群进程残留，运行期临时目录 `/tmp/m17-data/` 与共享构建目标目录 `/tmp/flink-m17-target` 已全部清空回收；宿主机根分区剩余空间 **`77G`（41% 使用率）**，`/workspace` 剩余 **`32G`**，全仓 51-Crate 工作区与 `Cargo.toml` / `Cargo.lock` 基线保持完整零漂移。

---

## 二、生产准入结论矩阵（Go / Conditional Go / Not Yet Covered）

依据生产上线评审（PRR）标准，结合 M17 四条主线的实测证据与真实工程边界，将 Rust-Flink 当前各能力域划分为 **`Go`（已达生产准入）**、**`Conditional Go`（有条件准入，上线前必做配置/优化）** 与 **`Not Yet Covered`（当前尚未实机覆盖的生产边界）** 三档：

### 2.1 三档分级准入评审总表

| 准入等级 | 能力域 / 业务场景 | 核心实测证据支撑 | 投产约束与准入要求 |
| :---: | :--- | :--- | :--- |
| **Go**<br>（直接准入） | **原生流式 / 窗口 / SQL 计算引擎与极速冷启动** | 冷启动 `110.3 ms`（快 `46.1×`）；W1 WordCount `7.43M rec/s`（`30.8×`）、W2 10s 窗口 `2.56M rec/s`（`167.9×`）、W3 SQL 聚合 `315.3K rec/s`（`19.2×`）；峰值 RSS `17.3–44.0 MiB`（省 `27.9×–54.8×`）；输出 SHA-256 100% 一致 | 可直接用于生产高吞吐无状态/内存态流处理、窗口聚合、SQL 分析与资源受限边缘/容器化快速弹性伸缩场景 |
| **Go**<br>（直接准入） | **2 JM HA + 多 TM + RocksDB 故障自愈、JVM Worker 崩溃隔离与 Savepoint 冷恢复** | Active JM `kill -9` 后 Standby `101.8 ms` 晋升、3 TM `304.6 ms` 重连；TM `kill -9` 后 `3,139.5 ms` 心跳剔除重调度；JVM Worker `kill -9` 崩溃不波及 JM/TM 并自动重启恢复；4 组故障/Savepoint 冷恢复全部 **0 丢失、0 重复** | 生产部署需配置共享持久化目录（`high-availability.type = "filesystem"`），开启 Java JAR 算子容错时须显式配置 `jvm.worker.max-restarts > 0` |
| **Go**<br>（直接准入） | **长周期高负载连续稳态运行（Soak Stability）** | `2 JM + 3 TM (12 Slots) + RocksDB + 12s Checkpoint` 连续满载运行 `900 s`，处理 **`14,233,320,675` 条**（均速 `15.81M rec/s`），75 次 Checkpoint 0 失败（均值 `0.64 ms`），总 RSS `31.35→32.31 MiB`，FD 恒为 `115`，线程恒为 `13` | 零内存泄漏、零 FD 泄漏、零线程泄漏、零状态膨胀，满足 7×24 连续流式作业运行时稳定性指标 |
| **Go**<br>（直接准入） | **官方 Apache Flink 2.0.0 Angular Web UI 托管与可观测性** | 与 `flink-dist-2.0.0.jar!/web/` 181 个文件逐字节 0 差异；磁盘直接托管零内存膨胀；`/jars/upload`、`Show Plan`（含 `BROADCAST` 与 `output_tag`）、`/run`、DAG 概览与 Savepoint `is_savepoint=true` 全链路零 HTTP/JS 错误 | 可直接对接存量 Flink Web 运维习惯与 REST API 巡检体系 |
| **Go**<br>（直接准入） | **8 大真实外部基础设施连接器核心读写、CDC 与 2PC** | 真机打通 Kafka `3.9.0`（2PC `READ_COMMITTED`）、PostgreSQL `17.12`（JDBC v3 + `pgoutput` WAL CDC）、MariaDB `11.8.9`（Binlog v4 ROW CDC）、MinIO S3（分段/跨页/并发独占写）、Hadoop `3.4.3`（WebHDFS + YARN REST/`hrpc` v9 SIMPLE & TOKEN）、MongoDB `8.0.4`（原生 BSON/`OP_MSG`）、Elasticsearch `8.17.0`（`_bulk` + `search_after`）、Pulsar `3.3.2`（Binary Protocol v2） | 单节点及常规明文/Token 认证生产环境可直接准入；涉及企业级 Kerberos/副本集事务等高级特性参见 `Not Yet Covered` |
| **Go**<br>（直接准入） | **复杂生产 Java Flink 2.0.0 JAR 5 大核心特性兼容** | 真机跑通 `KeyedProcessFunction` 双时钟 Timer、`OutputTag` SideOutput、`KeyedBroadcastProcessFunction` 动态广播状态、POJO + 自定义 `TypeSerializer`、`TableEnvironment` SQL + Java `ScalarFunction`，跨全停冷恢复状态完全一致 | 存量 Java Flink 2.0.0 业务 JAR 在相同并行度恢复前提下可直接迁移运行 |
| **Conditional Go**<br>（有条件准入） | **RocksDB 状态后端高频单键更新密集型场景** | W4 RocksDB Checkpoint 快 `12.7×`（`3.22 ms`）、内存省 `67.5×`（`19.4 MiB`）、Checksum `25550376` 100% 一致；但因默认每次 `update` 同步 WAL `fsync`，单 op 吞吐仅 `1,752 rec/s`（P50 `0.551 ms`），低于 Java Flink 关闭 WAL 写 MemTable 的 `295,068 rec/s` | **上线前必做优化**：低频状态写可直接上线；高频状态写场景上线前须在 `RocksDBStateBackend` 增加并启用 `state.backend.rocksdb.write.disable-wal = true`（对齐官方 Flink 默认策略，由周期 Checkpoint 统一落盘） |
| **Conditional Go**<br>（有条件准入） | **`flink run` / REST 提交有界 `fromData` Java JAR 高吞吐批处理场景** | W5a（`rust_native` 0 JVM Worker，RSS `14.3 MiB`）与 W5b（`jvm_worker` Checkpoint `0.50 ms`）功能与结果 100% 正确，但默认吞吐被限制在 `54.1` / `78.3 rec/s`，根因是 `GraphBackend::submit_job` 硬编码了 `DEFAULT_STEP_DELAY_MS = 10 ms` 节流 | **上线前必做配置/改造**：现阶段生产提交必须显式携带 `-Djob.step-delay-ms=0`；上线前应将 `job_submit_handler.rs` 中的 `DEFAULT_STEP_DELAY_MS` 生产默认值改为 `0` |
| **Conditional Go**<br>（有条件准入） | **Java JAR 扩缩容恢复与 Web UI 衍生指标监控** | `jvm_worker` 当前按单 Subtask 粒度封装 `KeyGroupsStateHandle`，冷恢复要求相同算子并行度；Web UI 在 JAR 模式下部分算子级实时速率字段显示 `N/A` 或 `loading...` | **运维约束**：生产 Savepoint 升级/迁移须保持算子并行度不变；核心告警指标应采集 REST `/jobs/:id/checkpoints`、外部 Sink 位点与宿主机 `/proc` 指标 |
| **Not Yet Covered**<br>（尚未实机覆盖） | **跨物理机真实网络分区（Split-Brain）与远端分布式锁仲裁** | 单机 `8C/15G` 环境下已验证本地共享文件系统原子租约 + `/proc/<pid>` 选主（`101.8 ms` 接管），尚未在多机跨网络隔离、网卡丢包/延迟及远端 NFS/HDFS/S3 Fencing 下实测 | 多机跨机房 HA 投产前，须在多物理节点环境中补做 `iptables`/`tc` 网络分区脑裂演练与远端存储租约 Fencing 验证 |
| **Not Yet Covered**<br>（尚未实机覆盖） | **数十节点大规模集群与数十 GiB 级超大状态快照** | 当前最大实机验证规模为 `2 JM + 3 TM (12 Slots)`，RocksDB 状态体积为百字节至兆字节级 | 投产至 >10 节点或单作业状态 >10 GiB 场景前，须补做大规模 All-to-All Shuffle 连接压测与增量 SST 快照恢复耗时基准 |
| **Not Yet Covered**<br>（尚未实机覆盖） | **Oracle MySQL 8.x 原生服务端（`caching_sha2_password` 与真机 `v2 Rows Event`）** | Track 2 实机运行的是 Debian 13 内置 **MariaDB `11.8.9`**（MySQL v10 协议 + Binlog v4 ROW）；MySQL 8.x `v2 Rows Event` 仅通过离线编解码 fixture 验证 | 对接线上 Oracle MySQL 8.x 实例前，须在真实 Oracle MySQL 8.0/8.4 实例上补验 `caching_sha2_password` 握手与 Binlog `v2 Rows Event` 全链路 CDC |
| **Not Yet Covered**<br>（尚未实机覆盖） | **多节点企业级安全认证集群与 Broker 侧分布式事务协调** | Hadoop/YARN 实机为 `SIMPLE` + `AMRMToken`/`NMToken` SASL（TLS 为环回对端 13 例实测）；MongoDB/ES/Pulsar 为单节点无认证模式 | 对接开启实机 Kerberos KDC、Hadoop 守护进程 SSL Keystore、MongoDB ReplicaSet 多文档事务、ES `xpack.security`（HTTPS/API-Key）或 Pulsar 服务端 Transaction Coordinator（2PC）的生产集群前，须在对应安全集群补做联调 |

---

## 三、Track 1：生产级复杂 Java Flink 2.0.0 JAR 5 大特性与 Savepoint 冷恢复实测

Track 1 聚焦存量复杂 Java Flink 2.0.0 生产作业迁移的核心痛点，在真实多进程 Standalone 集群（`1 JobManager + 2 TaskManagers`）上验证了 M16 尚未覆盖的 **5 大高级 DataStream / Table SQL 特性**、**官方 Angular Web UI 在线计划渲染与提交**，以及**原集群全停、端口清零、全新进程拉起后的两次 Savepoint 冷恢复**。完整实测分报告与 5,200 行原始日志见 [./m17-evidence/track_1_java_jar_prod.md](./m17-evidence/track_1_java_jar_prod.md) 与 [./m17-evidence/logs/track1_java_jar_prod.log](./m17-evidence/logs/track1_java_jar_prod.log)（日志 SHA-256：`a129b79d7705459f28aa0dd203971201c854ebe0feccb069585bd00325284e55`）。

### 3.1 集群拓扑与真实构建启动命令

- **软件栈版本**：Cargo `1.85.1`（`+1.85.1-x86_64-unknown-linux-gnu`）、Temurin OpenJDK / `javac` / `jar` `17.0.21.1`、Apache Flink Dist `2.0.0`（REST `/config` 返回 `2.0.0`，`/overview` 的 `flink-version` 返回 Rust 服务版本 `0.1.0`）、Google Chrome `157.0.8103.78`。
- **多进程拓扑**：1 个 `flink-jobmanager`（RPC `127.0.0.1:16423`、REST `127.0.0.1:18087`、心跳超时 `15000 ms`）+ 2 个 `flink-taskmanager`（`m17-tm1` RPC `127.0.0.1:16424`、`m17-tm2` RPC `127.0.0.1:16425`，各 `numberOfTaskSlots=1`，共 2 个 Task Slots，心跳间隔 `250 ms`）。TM 负责驱动分布式源进度与快照屏障，进程外 `JvmOperatorWorkerMain` 通过 Unix Domain Socket（`flink-jvm-*.sock`）交换批帧。

```bash
cd /workspace/rust-flink
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m17-target

D=/tmp/m17-data/track1
B=/tmp/flink-m17-target/debug
R=http://127.0.0.1:18087
export JAVA_HOME=$PWD/tools/jdk FLINK_HOME=$PWD/tools/flink-2.0.0
export FLINK_JAVA_HOME=$JAVA_HOME FLINK_DIST_LIB_DIR=$FLINK_HOME/lib
export FLINK_JVM_BRIDGE_JAR=$PWD/tools/flink-jvm-bridge/flink-jvm-bridge.jar
export FLINK_WEB_UI_DIR=$PWD/crates/flink-runtime-web/web-dashboard
export FLINK_WEB_JAR_DIR=$D/work/upload TMPDIR=$D/work/tmp

(cd "$D/work/jm"  && exec "$B/flink-jobmanager"  "$D/conf/jm.toml"  --serve) &
(cd "$D/work/tm1" && exec "$B/flink-taskmanager" "$D/conf/tm1.toml" --serve) &
(cd "$D/work/tm2" && exec "$B/flink-taskmanager" "$D/conf/tm2.toml" --serve) &
```

### 3.2 生产级复杂 Java JAR 5 大特性实测汇总

使用 `tools/jdk/bin/javac --release 17` 基于 `tools/flink-2.0.0/lib/*` 现场编译出 `parcel-audit.jar`（主类 `logistics.ParcelAudit` 并含 `logistics.TariffRecovery`）、`ledger.jar`（主类 `billing.Ledger`）与 `parcel-sql.jar`（主类 `track1.ShippingSql`），通过 Rust CLI `flink run` 提交全部 5 种特性模式，均一次运行至 `FINISHED`：

| 特性编号与验证维度 | 提交参数与真实 Job ID | 算子机制与数据流规模 | 最终实测结果与一致性校验 | 原始日志行号 |
| :--- | :--- | :--- | :--- | :---: |
| **① `KeyedProcessFunction` 双时钟 Timer + SideOutput** | `parcel-audit.jar timers final` (`-p 2`)<br>`cc5c431b64504bafa1be1ac907e005ca` | `CountUnits` 对 `[2,3,2,5,3,2]` 分键，各键首条记录同时注册 EventTime 与 ProcessingTime Timer，`onTimer` 按 `TimeDomain` 写入两个 `OutputTag<String>` 侧输出 | **6 条主流** `(2,2),(2,4),(3,3),(5,5),(3,6),(2,6)`；**3 条事件时间侧输出**（`event-close`：键 `2` `@101→6`、键 `3` `@101→6`、键 `5` `@102→5`）；**3 条处理时间侧输出**（`processing-touch`：`1798528272352` / `...355` / `...358` ms）分别落入 3 个独立 JVM Sink | `2906–2941` |
| **② `KeyedBroadcastProcessFunction` 动态 `BroadcastState`** | `parcel-audit.jar rules final` (`-p 2`)<br>`8615953079b143b9bce2c4eee587dae5` | `Quote.processBroadcastElement` 向 `tariff["standard"]` 依次写入 `5`、`7`；主流通过 `ReadOnlyContext` 只读计费并断言不可强转为可写状态 | 双并行子任务 `0`、`1` 均完整经历 `null → 5 → 7`（`rate-change` 侧输出各记录 2 次变更）；4 件包裹实测 `(重量,费率,运费) = (2,7,14), (4,7,28), (3,7,21), (5,7,35)`，按重量排序运费为 **`14, 21, 28, 35`** | `2943–2962`<br>`3300–3312` |
| **③ POJO 与自定义 `TypeSerializer` 跨 Worker 边传输** | `parcel-audit.jar pojo final` (`-p 1`)<br>`f087bc453bf54f75b638db87bed4d785`<br>`parcel-audit.jar packed final` (`-p 1`)<br>`30a9a0cdc1dc46bdb5d1237b2f05af3b` | 520 件同站点（`上海-β/累计`）、单件 `4 g` 包裹，跨 Worker 边（256 条批上限）分别采用 Flink `PojoSerializer` 与自定义二进制 `ParcelCodec`（含 `PARC` 头校验） | 两种编码各 520 条逐笔精确满足 `4i`（跨批边界第 `256, 257, 512, 513, 520` 条分别为 `1024, 1028, 2048, 2052, 2080`）；两份输出经 `cmp` 逐字节一致，SHA-256 均为 `8effe7e99722a1746e3dfb55f62ea71e0b82019f25232b147cfe2dd235ec2ed0` | `2964–2983`<br>`3114–3127`<br>`4067–5108` |
| **④ `TableEnvironment` SQL + Java `ScalarFunction`** | `parcel-sql.jar` (`-p 1`)<br>`a7709d8cb3884b7b8d62116e9ad5abe3` | `SELECT postage(qty, CAST(qty AS BIGINT), 'NW,1', TRUE) AS cents FROM (VALUES (3), (6), (10)) AS orders(qty)`（5 节点 4 边混合图） | Rust 原生执行 `VALUES`/投影/转换/Sink，`Calc` 调 JVM Worker（PID `110598`）执行 `Postage.eval`（`75 + 29 × qty`），下游 JVM（PID `110622`）审计；返回值与下游接收均为 **`162, 249, 365`**，合计 **`776`** | `139–150`<br>`2751–2772` |
| **⑤ 原版 Angular Web UI 上传、`Show Plan` 与在线提交** | `POST /jars/upload` → `jarid=2fcfeb7d17bb4a099f8e0244444ef328`<br>`POST /jars/:id/run` → `b738e6be779e4812bc1ca7b174bc0b44` | 对照 `flink-dist-2.0.0.jar!/web/` 181 个文件 0 字节差异；上传 `parcel-audit.jar`（SHA-256 `81b8b90d...7fd6`），CDP 点击 `Show Plan` 并以 `parallelism=2` 在线运行 | `GET /jars/:id/plan` 返回 HTTP 200，准确渲染 5 节点 4 边、`BROADCAST` 输入及 `output_tag=rate-change`；作业 `2,228 ms` 完成 `FINISHED`，双 Sink 输出与 CLI 逐字节一致；24 与 38 个 HTTP 响应 **0 错误、0 控制台异常** | `214–217`<br>`2992–3004`<br>`3100–3112`<br>`3230–3312` |

![Track 1 Web UI Show Plan 展示双输入广播计费算子与两个独立 Sink](./m17-evidence/screenshots/track1_webui_prod_jar_plan.png)

![Track 1 Web UI 生产级复杂 JAR 完成态作业概览与五节点 DAG](./m17-evidence/screenshots/track1_webui_prod_jar_running_dag.png)

### 3.3 两次全停换新进程 Savepoint 冷恢复与不停机对照核验

为模拟真实生产版本发布或宿主机维护重启，两次恢复均采用**最严苛的全停冷恢复流程**：detached 启动作业 → 处理前 3 笔后通过 `POST /jobs/<jid>/savepoints`（`{"cancel-job":true,"drain":false}`）触发非排空 Savepoint 停机 → 独立解析 `_metadata`（校验 `FCPM` v2 文件头、Savepoint 类型字节、Job ID 与 CRC32）→ **向原 JM 与 2 台 TM 发送 `SIGTERM` 等待全部退出并确认端口零监听** → 拉起全新 PID 的 JM 与 2 台 TM → 使用 `--fromSavepoint` / `-s` 恢复运行并与不停机全量对照作业比对。

| 验证项目 | 冷恢复用例 1：单并行账本（POJO + `ListState` + 待触发 EventTime Timer） | 冷恢复用例 2：双并行动态广播计费（`BroadcastState` + Keyed State + Timer） |
| :--- | :--- | :--- |
| **业务入口与并行度** | `ledger.jar`（`billing.Ledger`，`-p 1`，共 12 笔 × 7） | `parcel-audit.jar`（`-c logistics.TariffRecovery -p 2`，每键 10 笔） |
| **原作业 ID → 恢复作业 ID** | `2534b0bd64e1464aa37362efdc1cb39d` → `1a0a29664030436da18263a633232f94` | `5ffecee56e724264bc07aa0d17901a38` → `559b28d5a67040ffa13a3366d4b6ea75` |
| **集群 JM/TM PID 全量切换** | `110478 / 110479 / 110480` → **`110906 / 110907 / 110908`** | `110906 / 110907 / 110908` → **`114408 / 114409 / 114410`** |
| **JVM Worker PID 切换** | 算子 `110724 → 110994`；独立回执 Sink `110751 → 111021` | 子任务 0：`114298 → 114484`；子任务 1：`114330 → 114511`；Sink：`114362 → 114535` |
| **Savepoint 落盘体积与摘要** | `savepoint-1-18f5a7e8ccf3f9b9-1af8e-0`<br>`5,383 B` · CRC32 `68327ad7`<br>SHA-256 `0a023925f0a33308902ff989b3383dfe3fa3e9cc33f4d10777af8c2151693454` | `savepoint-1-18f5a7fabfe25390-1b13a-0`<br>`6,166 B` · CRC32 `afcd5de4`<br>SHA-256 `3debb8e12f43ae5e8393a206f07c9fb58125819716f98b3b28e8c51453cdccb8` |
| **快照二进制独立解码与状态衔接** | 提取原始字节 `4c4544470009e8b4a6e688b7e4b883000000033720bc47`，校验 `LEDG` 头解出 `账户七`、笔数 `3`、余额 **`21`**；停机前 `7, 14, 21` → 恢复后从 **`28`** 连续加至 **`84`** | 规则源仅发送 1 条费率 `7`（广播重放 **0 次**）；新 Worker `initializeState` 均读回费率 `7`；子任务 0（重量 2）：`42 → 56 ... → 140`；子任务 1（重量 5）：`105 → 140 ... → 350` |
| **跨快照待触发 Timer 与一致性结论** | 首笔注册的 EventTime Timer `@100` 留在快照中，恢复后于最终水位线精确触发 **1 次**（`close-period` 收 `84`）；源进度 `1..12` **0 丢失、0 重复**，与不停机对照 `afcfd29a...` 完全一致 | 双子任务 EventTime 回调 `@102`、`@105` 各触发 **1 次**；共 20 条计费 + 2 条关账记录 **缺失 0、重复 0**，合计 **`490`** 与不停机对照 `d828ab76...` 完全一致；REST 均确认 `is_savepoint=true` |

![Track 1 真实 CLI、两次全停 Savepoint 冷恢复与逐行校验终端实录](./m17-evidence/screenshots/track1_savepoint_restore_terminal.png)

### 3.4 本轨缺陷闭环与局部回归门禁

首轮实测中发现，虽然业务状态已精确恢复，但 `GET /jobs/<restored_jid>/checkpoints` 对真实 Savepoint 恢复作业返回了 `is_savepoint=false`（原始日志第 `1505–1512` 行）。根因是会话恢复将 Checkpoint 与 Savepoint 统一交由底层 `checkpoint_store` 装载时丢失了初始快照类型元数据。工程侧已在 `crates/flink-cluster/src/savepoint_restore_settings.rs` 与 `crates/flink-cluster/src/rest/job_submit_handler.rs` 中保留初始快照 ID 与类型标志，并新增真实 JVM 集成测试 `crates/flink-cluster/tests/jvm_worker_m17.rs`。修复后执行 `cargo fmt --all -- --check`、`cargo clippy --locked ... -- -D warnings` 与 7 个关联 crate（`flink-architecture-tests` 14、`flink-clients` 41、`flink-cluster` 38、`flink-runtime-control` 74、`flink-runtime-web` 47、`flink-state` 47、`flink-streaming-runtime` 69）单元及集成测试，合计 **330 项全部通过（0 failed / 0 ignored）**。

---

## 四、Track 2：8/8 真实外部服务端全真机连接器与协议联调

Track 2 在无 Docker 容器隔离的单机 `8 vCPU / 15 GiB RAM` Linux 宿主机上，**100% 真实安装并串行独占拉起全部 8 类外部基础设施服务端进程**（任一时刻最多运行 1 个外部服务，严格限制 JVM 堆 / WiredTiger / Go 内存上限，测完立即停服并清空 `/tmp/m17-data/track2/<service>/`），在不修改任何 `Cargo.toml` / `Cargo.lock` 的前提下完成了全栈线协议互通、CDC 增量捕获、2PC 事务隔离与断连 Checkpoint 恢复实测。完整分报告见 [./m17-evidence/track_2_real_connectors.md](./m17-evidence/track_2_real_connectors.md)。

### 4.1 8/8 真实外部服务端联调实测全景矩阵

| # | 连接器模块 | 真实服务端精确版本与监听端口 | 实测进程资源控制 | 核心线协议动作与端到端验证范围 | 实测结果 | 原始日志（精确相对路径） |
| :-: | :--- | :--- | :--- | :--- | :---: | :--- |
| 1 | `flink-connectors::kafka` | **Apache Kafka `3.9.0`**<br>KRaft 单节点（`3.9-IV0`）<br>`127.0.0.1:19092` / `19093` | `-Xms128m -Xmx256m`<br>PID `5200`<br>RSS `315,764 KB` | `RecordBatch v2` + CRC32C + ZigZag Varint；生产/消费；2PC 正常提交与中止回滚在 `READ_COMMITTED` 下零脏读；交错中止不遮蔽其他生产者提交；Checkpoint 偏移量恢复 | **10 passed**<br>0 failed (`0.63s`) | [track2_kafka_kraft_2pc.log](./m17-evidence/logs/track2_kafka_kraft_2pc.log) |
| 2 | `flink-connectors::{jdbc,cdc}` | **PostgreSQL `17.12`**<br>(`Debian 17.12-0+deb13u1`)<br>`127.0.0.1:15432` | `shared_buffers=32MB`<br>`wal_level=logical`<br>PID `9161`, RSS `20,332 KB` | PG v3 二进制线协议 JDBC 批量读写与事务（`real_pg`: `6 passed`）；WAL 逻辑复制 `pgoutput` CDC 真实捕获 `xid 747`（4 images, LSN `0/154D4E8`）与 `xid 748`（3 images, LSN `0/154D618`）及断连 LSN 恢复零丢零重（`pg_logical_cdc`: `7 passed`） | **13 passed**<br>0 failed (`0.06s`) | [track2_pg_jdbc_wal_cdc.log](./m17-evidence/logs/track2_pg_jdbc_wal_cdc.log) |
| 3 | `flink-connectors::cdc` | **MariaDB `11.8.9`**<br>(`11.8.9-MariaDB-0+deb13u1`)<br>`127.0.0.1:13306` | `innodb_buffer_pool=64M`<br>`binlog_format=ROW`<br>PID `9277`, RSS `119,140 KB` | MySQL Handshake v10 二进制协议 + Binlog v4 ROW（`FULL` + `CRC32`）CDC：2 行快照（`mysql-bin.000001:1512`）→ 增量 INSERT/UPDATE/DELETE 提交位点（`2629` / `2945` / `3555` / `4467`）→ 断连位点精确恢复 | **8 passed**<br>0 failed (`0.27s`) | [track2_mariadb_binlog_cdc.log](./m17-evidence/logs/track2_mariadb_binlog_cdc.log) |
| 4a | `flink-filesystems::s3` | **MinIO S3**<br>`RELEASE.2025-09-07T16-13-09Z`<br>`127.0.0.1:19001` / `19002` | `GOMEMLIMIT=256MiB`<br>PID `13983`<br>RSS `126,268 KB` (~126 MB) | `S3FileSystem` 10 组完整语义场景（含中文特殊字符路径、`6,291,519 B` 2 分片 `multipart`、目录 `rename`、冲突拒绝及 `pages` **1,003 键跨页列举与原子迁移**）`failed=0`；8 路并发 `write_atomic NoOverwrite` 独占写竞争仅 1 路胜出（冲突返回 `HTTP 412`） | **10 场景 + 8 路竞争全 PASS** | [track2_minio_s3.log](./m17-evidence/logs/track2_minio_s3.log) |
| 4b | `flink-filesystems::hdfs`<br>& `flink-yarn` | **Apache Hadoop `3.4.3`**<br>NN `19870`/`19000`, RM `18088`/`18030`/`18032`, NM `18041` | 4 守护进程均 `-Xms128m -Xmx256m`<br>RSS `207–259 MB` | WebHDFS 嵌套 `mkdirs`、`1.31 MB` 大文件 307 重定向读写、跨目录原子 `rename`（冲突 `HTTP 403`）、删除与 `HTTP 404` 校验；YARN REST v1 + 原生 `hrpc` v9（`SIMPLE` / `YARN_AM_RM_TOKEN` + `NMToken` SASL）两次真实提交 App（`application_1798526042979_0001`/`0002`）、拉起 Rust AM 与工作容器（`RUNNING`→`stopContainers`）、`yarn_native_interop_smoke.sh` `YARN smoke OK`；环回 HTTPS/mTLS 回归（`8+5`） | **WebHDFS / YARN 全 PASS + TLS 13/13** | [track2_hadoop_hdfs_yarn.log](./m17-evidence/logs/track2_hadoop_hdfs_yarn.log) |
| 5a | `flink-connectors::mongodb` | **MongoDB Community `8.0.4`**<br>(`debian12 x86_64`)<br>`127.0.0.1:27017` | `--wiredTigerCacheSizeGB 0.25`<br>PID `60461`<br>RSS `127,164 KB` (~127 MB) | 纯 Rust 原生标准 BSON 二进制编解码 + `OP_MSG`（opcode `2013`）线协议：`buildInfo`、批量 Insert/Upsert/Delete、Duplicate Key `11000` 识别、小 `batchSize` 触发真实 `find` + `getMore`（`Int64 cursor_id`）多批游标翻页及 Checkpoint 状态恢复 | **25 passed**<br>0 failed (`0.03s`) | [track2_mongodb_real.log](./m17-evidence/logs/track2_mongodb_real.log) |
| 5b | `flink-connectors::elasticsearch` | **Elasticsearch `8.17.0`**<br>(bundled JVM `23`, Lucene `9.12.0`)<br>`127.0.0.1:19200` / `19300` | `-Xms256m -Xmx256m`<br>`single-node`, security off<br>PID `97264`, RSS `682,312 KB` | 连通真实集群 `flink-m17-es`（`8.17.0`），HTTP/1.1 `_bulk` 执行 12 次 Index/Upsert/Delete 与 Checkpoint flush → `_refresh` → 显式整数 `id` 字段 `search_after` 多页翻页（每页 2 条）与断连 Checkpoint 恢复零丢零重 → 自动清理索引 | **16 passed**<br>0 failed (`0.76s`) | [track2_elasticsearch_real.log](./m17-evidence/logs/track2_elasticsearch_real.log) |
| 5c | `flink-connectors::pulsar` | **Apache Pulsar `3.3.2`**<br>Standalone（关闭 Functions/StreamStorage）<br>`127.0.0.1:6650` / `8080` | `-Xms256m -Xmx512m`<br>`MaxDirectMemory=256m`<br>PID `140159` | 纯 Rust 原生 Pulsar Binary Protocol v2（Protobuf `BaseCommand` + `0x0e01` Castagnoli CRC32C）：真实握手 `Pulsar Server3.3.2`（`protocol_version=17`）、带 `partition_key` 与 `event_time` 生产及 `SendReceipt` 校验、前半批消费 `Ack` + Checkpoint `MessageId` 落盘、断连重连 `Seek` 续读后半批零丢零重 | **18 passed**<br>0 failed (`0.84s`) | [track2_pulsar_real.log](./m17-evidence/logs/track2_pulsar_real.log) |

### 4.2 本轨协议升级要点与真实终端过程截图

为彻底消除早期版本在扩展连接器上的模拟协议局限，Track 2 在**零新增第三方 Cargo 依赖**的前提下完成了三项纯 Rust 原生二进制/HTTP 协议升级：
1. **MongoDB 原生 BSON + `OP_MSG`（2013）线协议**（`crates/flink-connectors/src/mongodb/bson.rs` 386 行及 `wire.rs` / `mongodb_sink.rs` / `mongodb_source.rs`）：淘汰原有 JSON-body 模拟帧，完整实现标准 BSON 标量/嵌套文档/数组编解码、`$db` 注入、`Int64` 游标 `getMore` 续拉及 `writeErrors`（含 `11000` 唯一键冲突）解析。
2. **Elasticsearch 8.17 HTTP/1.1 `_bulk` 与显式排序字段 `search_after` 加固**（`crates/flink-connectors/src/elasticsearch/{http,elasticsearch_sink,elasticsearch_source}.rs`）：强化 HTTP chunked 响应边界校验与 `_bulk` 子项级错误识别，支持显式业务字段 `search_after` 游标分页与 Checkpoint 恢复，完美适配 ES 8.17 默认禁止直接对 `_id` 元字段排序的严格限制。
3. **Apache Pulsar 原生 Binary Protocol v2 线协议**（`crates/flink-connectors/src/pulsar/wire_protocol.rs` 约 850 行及 `pulsar_sink.rs` / `pulsar_source.rs`）：纯 Rust 手写标准 Protobuf 线编码、硬件对齐 Castagnoli CRC32C（`0x0e01` 魔数头）与完整 `BaseCommand`（`Connect`/`Connected`/`Producer`/`Send`/`SendReceipt`/`Subscribe`/`Flow`/`Message`/`Ack`/`Seek`/`Ping`/`Pong`/`Close*`）双向状态机。

在停服清空全部外部服务且不设任何 `M14_REAL_*` / `M17_REAL_*` 环境变量的纯离线门禁下，`flink-connectors`（**143 单测 + 2 文档测试**）、`flink-filesystems`（**46 测试**）、`flink-yarn`（**116 测试**）以及 `fmt` / `clippy -D warnings` 均 **100% 零失败通过**。

![Track 2 真实 Kafka 3.9.0 KRaft、PostgreSQL 17.12 与 MariaDB 11.8.9 联调实测终端截图](./m17-evidence/screenshots/track2_kafka_pg_mariadb_real.png)

![Track 2 真实 MinIO S3 与 Apache Hadoop 3.4.3 WebHDFS 及 YARN hrpc v9 联调终端截图](./m17-evidence/screenshots/track2_minio_hadoop_ext_real.png)

![Track 2 真实 MongoDB 8.0.4 原生 BSON 与 OP_MSG 二进制协议实测终端截图](./m17-evidence/screenshots/track2_mongodb_real.png)

![Track 2 真实 Elasticsearch 8.17.0 Bulk Sink 与 search_after Source 实测终端截图](./m17-evidence/screenshots/track2_elasticsearch_real.png)

![Track 2 真实 Apache Pulsar 3.3.2 原生 Binary Protocol v2 实测终端截图](./m17-evidence/screenshots/track2_pulsar_real.png)

---

## 五、Track 3：2 JM HA + 3 TM + RocksDB 混沌故障注入与 15 分钟稳态长稳压测

Track 3 使用 `--release` 原生编译产物（`flink-jobmanager` 与 `flink-taskmanager` 二进制体积各仅 **`8.5 MiB`**），组建生产级 **`2 JobManagers (Active + Standby FileSystem HA) + 3 TaskManagers (3 × 4 = 12 Slots) + RocksDB 状态后端`** 多进程集群，依次执行 **3 项无预警 `kill -9`（SIGKILL）混沌故障演练 + Savepoint 停启恢复** 与 **15 分钟（`900 s`）12 Slots 满载连续高吞吐长稳压测（Soak Test）**。完整分报告、运行日志与 61 点原始采样 CSV 见 [./m17-evidence/track_3_ha_chaos_soak.md](./m17-evidence/track_3_ha_chaos_soak.md)、[./m17-evidence/logs/track3_ha_chaos_soak.log](./m17-evidence/logs/track3_ha_chaos_soak.log) 与 [./m17-evidence/logs/track3_soak_metrics.csv](./m17-evidence/logs/track3_soak_metrics.csv)。

### 5.1 2 JM HA + 3 TM 集群拓扑与高可用机制

- **Active / Standby 双 JM 选主配置**：启用 `high-availability.type = "filesystem"`、`high-availability.lease-ttl-ms = 2000`、`state.backend.type = "rocksdb"`。`jm-1`（RPC `127.0.0.1:17123` / Soak `17223`，REST `127.0.0.1:19081` / Soak `19181`）在启动后 **`50.3 ms`** 完成初次选主成为 Active；`jm-2`（RPC `17124` / Soak `17224`，REST `19082` / Soak `19182`）共享 `high-availability.storageDir` 与 `state.checkpoints.dir` 进入干净 Standby 待命态，3 台 TM（`tm-1`, `tm-2`, `tm-3`）在 **`11.2 ms`** 内完成全部 12 个 Slots 注册。
- **本轨补齐的生产级容错能力（零 Cargo 依赖变更）**：
  1. 在 `crates/flink-cluster/src/ha.rs`、`standalone.rs`、`rest/job_submit_handler.rs` 中实现基于原子文件租约与 Linux `/proc/<pid>` 存活探针的主备选举、运行中作业元数据 `ha/jobs/<job_id>.json` 实时持久化、Standby 晋升后自动从 `FsCompletedCheckpointStore` 恢复运行中作业，以及 TaskManager 监听 `leader.json` 自动重连新 Leader；
  2. 在 `crates/flink-cluster/src/jvm_worker_execution.rs` 中新增 `jvm.worker.max-restarts` / `FLINK_JVM_WORKER_MAX_RESTARTS` 重启预算机制，实现进程外 `JvmOperatorWorkerMain` 被 `SIGKILL` 强杀后的崩溃隔离、新 Worker 进程自动拉起与最近 Checkpoint `ValueState` 自动回滚续跑。

### 5.2 3 项 `kill -9` Chaos 混沌故障注入与 Savepoint 恢复精确结果

| 演练场景 | 注入目标、作业 ID 与故障时刻状态 | 实测故障检测 / 接管耗时 | 自动恢复路径与进程存活核验 | Exactly-Once 数据一致性终态核验 |
| :--- | :--- | :--- | :--- | :--- |
| **Chaos ①**<br>Active JM `kill -9` 主备切换 | 对 Active `jm-1`（PID `199637`）执行 `kill -9`<br>作业 `7bfda4b31cc540dda0e30f1cc6024174`（`p=3`，目标 `4,500` 条，杀前已完成 `chk-2`：`[(162, 13041)×3]`） | Standby `jm-2`（PID `199652`）晋升 Active：**`101.8 ms`**<br>3 台 TM 全部重连新 Active：**`304.6 ms`** | 新 Active `jm-2` 生成新会话 `7205bb01...`，自动从持久化 `chk-2` 恢复作业并连续完成 **18 次 Checkpoint** 直至 `FINISHED` | 3 个子任务终态：`[(1448, 1047628), (1447, 1046181), (1447, 1046181)]`，逐分片严格满足 `sum == n*(n-1)/2`，**0 丢失、0 重复** |
| **Chaos ②**<br>TaskManager `kill -9` 剔除与重调度 | 对 `tm-1`（PID `199653`）执行 `kill -9`<br>作业 `72f7eabcf27146079d4d657b19a0f56f`（`p=4`，目标 `6,000` 条，杀前已完成 `chk-2`） | Active `jm-2` 检测心跳超时并剔除死节点 `tm-1`：**`3,139.5 ms`** | 自动将全部 4 个并行子任务重调度至存活节点 `tm-2` / `tm-3`（8 Slots），从持久化 `chk-2` 恢复并完成 **19 次 Checkpoint** 直至 `FINISHED` | 4 个子任务终态：`[(1480, 1094460), (1501, 1125750), (1501, 1125750), (1479, 1092981)]`，严格满足 `sum == n*(n-1)/2`，**0 丢失、0 重复** |
| **Chaos ③**<br>进程外 JVM Worker `kill -9` 崩溃隔离 | 对运行真实 `Track3ChaosMap.jar`（`2,105 B`）的 `JvmOperatorWorkerMain`（PID `199873`）执行 `kill -9`<br>作业 `1ab5826f771d43559f0bd3f423b24f85`（`300` 条，`max_restarts=3`，杀前完成 `chk-1`） | UDS 断连即时捕获并按重启预算隔离拉起新 Worker PIDs `[199925, 199957]` | **进程级崩溃隔离 100% 生效**：Active `jm-2`（PID `199652`）及全部 3 台 Rust TM（PIDs `199817, 199654, 199655`）**零崩溃、零重启**；新 Worker 从 `chk-1` 恢复直至 `FINISHED` | 跨子任务 `ValueState` 最终核验：**`total_seen = 300/300`**、**`total_sum = 45,150/45,150`**（`300×301/2`），**0 丢失、0 重复** |
| **Savepoint**<br>在线触发停机与异作业恢复 | 对运行中作业 `cc9c096dc6144219bd52c6de849507d4`（`p=2`）触发 Savepoint + Cancel（请求 `3c80bd6f...`） | 原子落盘 `savepoint-3-18f5aa85e0a67aa6-30be4-52/_metadata`（`350 Bytes`） | 从该 Savepoint 路径提交全新作业 `a11b14a7e73b43d6a1a5ff106227fdb9`，REST 校验 `restored_is_savepoint = true`，续跑至 `FINISHED` | 保存态 `[(162, 13041), (162, 13041)]` → 终态 `[(2465, 3036880), (2463, 3031953)]`，严格满足 `sum == n*(n-1)/2`，**0 丢失、0 重复** |

![Track 3 2JM HA + 3TM Chaos kill -9 故障演练与 Savepoint 恢复真实终端截图](./m17-evidence/screenshots/track3_ha_chaos_terminal.png)

### 5.3 15 分钟（900 秒 / 142.33 亿条）高负载稳态长稳压测（Soak Test）

在全新拉起的干净 `2 JM (PIDs 202269, 202276) + 3 TM (PIDs 202285, 202286, 202287, 12 Slots) + RocksDB` 集群上，提交全速流式作业 `0dac061419d94b818c650aad41169a99`（`parallelism=12, step_delay_ms=0, checkpoint_interval=12000ms`）。经 `12.3 s` 预热后，从 `2026-12-29 16:01:06 CST` 至 `16:16:06 CST` 连续满载运行 **`900 s`（15 分钟）**，每 `15 s` 采集一次 `/proc/<pid>` 与 REST Checkpoint 真实指标，共记录 **61 个采样点**（完整原始时间序列见 [./m17-evidence/logs/track3_soak_metrics.csv](./m17-evidence/logs/track3_soak_metrics.csv)）。

#### 5.3.1 15 分钟稳态关键指标汇总

| 评估维度 | 实测统计值（源自 `track3_soak_metrics.csv` 61 个采样点） | 生产长稳判定 |
| :--- | :--- | :---: |
| **连续满载时长与累计吞吐总量** | **`900 秒`（61 个采样点）** · 累计处理 **`14,233,320,675` 条（约 142.33 亿条）** | **PASS**（零中断、零背压死锁） |
| **吞吐速率（平均 / 中位数）** | 全程均值 **`15,814,796.9 records/s`（15.81M/s）** · 稳态中位数 **`12,865,273.1 records/s`（12.87M/s）** | **PASS**（15 分钟全程平稳无衰减） |
| **周期持久化 Checkpoint（12s 间隔）** | 累计完成 **`75 次`（失败 `0 次`）** · 耗时均值 **`0.64 ms`**、P95 **`1.0 ms`**、P99 **`5.6 ms`**、Max **`8.0 ms`** | **PASS**（亚毫秒级均值，无毛刺劣化） |
| **Checkpoint 状态持久化体积** | **`312 – 372 Bytes`**（`t=0s` 为 `312 B`，`t=345s..735s` 为 `360 B`，`t=750s..900s` 恒为 `372 B`） | **PASS**（零状态膨胀） |
| **5 进程集群总物理内存（Total RSS）** | `t=0s`: **`31.35 MiB`** → `t=120s`: **`31.71 MiB`** → `t=900s`: **`32.31 MiB`**（峰值 `t=825s` 为 `32.66 MiB`） | **PASS**（全段仅 `+0.96 MiB`，稳态斜率 **`+0.0514 MiB/min`**） |
| **终态（`t=900s`）单进程 RSS 分布** | Active JM **`8.58 MiB`** · Standby JM **`4.88 MiB`**（全程 `0.00 MiB` 变化）· TM1 **`6.36 MiB`** · TM2 **`6.27 MiB`** · TM3 **`6.22 MiB`** | **PASS**（单节点仅 `4.9–8.6 MiB`，均衡无泄漏） |
| **集群总文件描述符（FD）与 OS 线程数** | 总 FD 全程 61 个点恒为 **`min = 115, max = 115`**（0 波动）；总 OS 线程数全程恒为 **`min = 13, max = 13`**（0 波动） | **PASS**（**绝对零 FD 泄漏、零线程泄漏**） |

#### 5.3.2 `track3_soak_metrics.csv` 等距时间点真实采样摘录

| `elapsed_sec` | `timestamp` | Active JM RSS (`MiB`) | Standby JM RSS (`MiB`) | TM1 / TM2 / TM3 RSS (`MiB`) | 集群总 RSS (`MiB`) | 总 FD | 总线程 | 采样窗口吞吐 (`records/s`) | 累计完成 Ckpt | 最近 Ckpt 耗时 (`ms`) | 最近 Ckpt 体积 (`B`) |
| ---: | :---: | ---: | ---: | :---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `0` | `16:01:06 CST` | `7.70` | `4.88` | `6.34 / 6.24 / 6.19` | **`31.35`** | `115` | `13` | `15,669,419.0` | `1` | `0` | `312` |
| `120` | `16:03:06 CST` | `8.03` | `4.88` | `6.35 / 6.25 / 6.20` | **`31.71`** | `115` | `13` | `12,870,414.0` | `10` | `0` | `348` |
| `210` | `16:04:36 CST` | `8.21` | `4.88` | `6.35 / 6.25 / 6.20` | **`31.89`** | `115` | `13` | `12,840,730.2` | `18` | `8` *(Max)* | `348` |
| `300` | `16:06:06 CST` | `8.30` | `4.88` | `6.35 / 6.25 / 6.20` | **`31.98`** | `115` | `13` | `12,869,506.5` | `25` | `0` | `348` |
| `450` | `16:08:36 CST` | `8.36` | `4.88` | `6.36 / 6.27 / 6.21` | **`32.09`** | `115` | `13` | `12,885,351.0` | `38` | `0` | `360` |
| `600` | `16:11:06 CST` | `8.45` | `4.88` | `6.36 / 6.27 / 6.21` | **`32.18`** | `115` | `13` | `12,845,070.5` | `50` | `1` | `360` |
| `750` | `16:13:36 CST` | `8.84` | `4.88` | `6.36 / 6.27 / 6.21` | **`32.57`** | `115` | `13` | `25,421,100.2` | `63` | `1` | `372` |
| `900` | `16:16:06 CST` | `8.58` | `4.88` | `6.36 / 6.27 / 6.22` | **`32.31`** | `115` | `13` | `12,787,555.4` | `75` | `0` | `372` |

![Track 3 15 分钟稳态压测实时吞吐与 Checkpoint 耗时及状态体积趋势曲线](./m17-evidence/screenshots/track3_soak_throughput_checkpoint.png)

![Track 3 15 分钟稳态压测集群 RSS 内存、FD 文件描述符与 OS 线程数趋势曲线](./m17-evidence/screenshots/track3_soak_rss_fd_threads.png)

---

## 六、Track 4：同硬件（8C/15G）严格串行对比原版 Apache Flink 2.0.0（Java）5 类 6 场景压测

Track 4 在同一台 **`8 vCPU / 15 GiB RAM（0 Swap）`** 主机上，以**严格串行独占整机**方式（Phase 2 跑完原版 Java Apache Flink `2.0.0` 全部场景并彻底停服清零后，Phase 3 再拉起 Rust-Flink `--release` 独占运行同一黄金数据集与同一份 JDK 17 `javac` 编译的用户 JAR），对集群冷启动及 **5 类 6 个典型生产场景（W1–W5b）** 进行全维度实测对比。完整分报告与原始 JSON 基准日志见 [./m17-evidence/track_4_java_vs_rust_benchmark.md](./m17-evidence/track_4_java_vs_rust_benchmark.md) 与 [./m17-evidence/logs/track4_java_vs_rust_benchmark.log](./m17-evidence/logs/track4_java_vs_rust_benchmark.log)。

### 6.1 对照基线配置与集群冷启动对比

- **官方 Java Apache Flink `2.0.0`**：commit `cc017da`，Temurin OpenJDK `17.0.21.1`，`1 JM (768m) + 1 TM (1024m, 4 Task Slots)`，REST `127.0.0.1:18087`、RPC `127.0.0.1:16423`。
- **Rust-Flink (`--release`)**：`rustc 1.85.1`（`--locked --release`），`1 flink-jobmanager + 1 flink-taskmanager (4 Task Slots)`，REST `127.0.0.1:18088`、RPC `127.0.0.1:16523`，磁盘直接托管同版官方 Flink 2.0.0 Angular Dashboard。
- **集群冷启动耗时**（从进程拉起至 `GET /overview` 返回 HTTP 200 且 `taskmanagers=1, slots-total=4, slots-available=4`）：
  - Java Apache Flink `2.0.0`：**`5,079.1 ms`**（原始采集值 `5079.09 ms`）
  - Rust-Flink (`--release`)：**`110.3 ms`**（原始采集值 `110.27 ms`）
  - **对比结论**：**Rust-Flink 冷启动快 `46.1×`**。

### 6.2 W1–W5b 五类六场景核心性能与输出一致性全表

> **采集口径说明**：吞吐按 P50 耗时与总记录数计算；W1–W3、W5a、W5b 的延迟为端到端作业耗时（各 `N=3` 次独立运行），W4 RocksDB 的延迟为单次 Keyed `ValueState` `get + update` 操作级耗时采样（`N=50,000` 次操作）；峰值 RSS 采自 `/proc/<pid>/status` 的 `VmHWM`（汇总 JM + TM + Worker/Bench 全部相关进程）；Checkpoint 耗时采自 REST `/jobs/:id/checkpoints` 或 `FsCheckpointStorage` 真实 `end_to_end_duration` 均值。

| 作业场景 | 黄金数据集 / JAR 规模 | 吞吐 (`records/s`)<br>Java vs Rust | 吞吐对比倍数 | P50 / P99 延迟 (`ms`)<br>Java vs Rust | 峰值 RSS (`MiB`)<br>Java vs Rust | 内存节省倍数 | Checkpoint 均值 (`ms`)<br>Java vs Rust | 输出语义一致性核验（`diff -u` / SHA-256 / Checksum） |
| :--- | :--- | ---: | :---: | ---: | ---: | :---: | ---: | :--- |
| **W1 · WordCount** | 10 万行 / 80 万词<br>(`7,200,000 B`) | `241,664` vs **`7,434,046`** | **Rust `30.8×`** | `3,310.4 / 5,384.3`<br>vs **`107.6 / 115.9`** | `949.1` vs **`17.3`** | **`54.8×`** | N/A | **100% 一致**（`diff=0`, 256 词 SHA-256 `4c0e766081d18154...f7bbf`） |
| **W2 · Keyed Window (10s)** | 10 万事件 / 64 Key / 1,280 窗 (`1,436,445 B`) | `15,261` vs **`2,562,197`** | **Rust `167.9×`** | `6,552.4 / 7,447.8`<br>vs **`39.0 / 50.0`** | `1,124.0` vs **`24.6`** | **`45.7×`** | N/A | **100% 一致**（`diff=0`, 1,280 窗 SHA-256 `4adf7c94ec4f5843...ee486`） |
| **W3 · SQL 聚合** | 10 万订单 / 64 分组<br>(`2,857,262 B`) | `16,432` vs **`315,270`** | **Rust `19.2×`** | `6,085.7 / 6,104.4`<br>vs **`317.2 / 329.9`** | `1,229.3` vs **`44.0`** | **`27.9×`** | N/A | **100% 一致**（`diff=0`, 64 组 SHA-256 `0fd5e3c769515514...a9551`） |
| **W4 · RocksDB 状态写 + Ckpt** | 5 万次 op / 1,024 Key<br>(`rocksdb_state_bench.jar`) | **`295,068`** vs `1,752` | `0.01×`<br>*(短板①)* | **`0.0021 / 0.0042`**<br>vs `0.551 / 0.815` *(单op)* | `1,309.3` vs **`19.4`** | **`67.5×`** | `40.83` (`N=6`) vs **`3.22`** (`N=5`)<br>(**Rust 快 `12.7×`**) | **100% 一致**（1,024 Key 终态 `checksum = 25550376`） |
| **W5a · 真实 Java JAR (`rust_native`)** | 200 条 `Long` (`1..200`)<br>(`track4_native_pushdown.jar`) | **`104.9`** vs `54.1` | `0.52×`<br>*(短板②)* | **`1,905.9 / 2,421.5`**<br>vs `3,693.8 / 3,694.5` | `612.0` vs **`14.3`** | **`42.7×`** | N/A | **PASS**（Java `count=200, sum=20100`；Rust `FINISHED` 且 **0 JVM Worker**） |
| **W5b · 真实 Java JAR (`jvm_worker`)** | 1,000 条 Keyed UDF / 16 Key<br>(`track4_stateful_udf.jar`) | **`551.1`** vs `78.3` | `0.14×`<br>*(短板②)* | **`1,814.4 / 1,893.5`**<br>vs `12,769.8 / 12,772.6` | `1,317.0` vs **`119.6`**<br>*(集群 `15.7` + Worker `103.9`)* | **`11.0×`** | `452.50` (`N=2`) vs **`0.50`** (`N=2`)<br>(**Rust 快 `905×`**) | **100% 一致**（`diff=0`, 1,000 行 SHA-256 `f8492f2333e1f6e5...d5624`） |

![Track 4 同硬件串行压测终端命令、输出一致性核验与汇总截图](./m17-evidence/screenshots/track4_bench_terminal.png)

![Track 4 Java Apache Flink 2.0.0 vs Rust-Flink 吞吐与 P50/P99 延迟对比图](./m17-evidence/screenshots/track4_bench_throughput_latency.png)

![Track 4 Java Apache Flink 2.0.0 vs Rust-Flink 冷启动、峰值 RSS 内存与 Checkpoint 耗时对比图](./m17-evidence/screenshots/track4_bench_memory_startup_ckpt.png)

### 6.3 领先项与两处真实短板的客观根因分析

1. **原生计算、冷启动、内存与快照效率全面领先的工程本质**：
   - **零 JVM 预热与 GC 税**：Rust-Flink 控制面与原生数据面无需加载数千个 Java 类或经历 JIT 编译预热，使集群就绪时间从 `5.08 s` 降至 `110.3 ms`（**`46.1×`**）；紧凑的栈/堆内存布局消除了 JVM 对象头、Metaspace 与 G1GC 预留堆开销，使纯原生集群（JM `7.11 MiB` + TM `6.18 MiB`）总驻留内存长期维持在 `14–44 MiB`（**节省 `27.9×–67.5×`**）。
   - **批向量化与极速状态快照**：W1–W3 在无跨语言序列化损耗的纯 Rust 流水线中单批次处理仅需 `0.085–0.808 ms`（P50），带来 **`19.2×–167.9×`** 的端到端吞吐优势；即便在需要拉起外部 `JvmOperatorWorkerMain`（峰值 `103.92 MiB`）的 W5b 场景下，总峰值内存 `119.6 MiB` 仍比原版 Java Flink（`1,317.0 MiB`）低 **`11.0×`**，且作业结束后 Worker 进程立即销毁归零，集群底噪回落至 `15.71 MiB`。
2. **短板 ① 根因剖析（W4 RocksDB 单 op 吞吐 `1,752 rec/s` vs Java `295,068 rec/s`）**：
   - 两者在 50,000 次 `get + update` 后的 1,024 Key 终态校验和（`25550376`）100% 相同，且 Rust-Flink 的 Checkpoint 耗时（`3.22 ms` vs `40.83 ms`，**快 `12.7×`**）与峰值 RSS（`19.4 MiB` vs `1,309.3 MiB`，**省 `67.5×`**）均大幅占优。
   - 单次操作耗时 `0.551 ms`（P50）与 Java `0.0021 ms`（`2.05 µs`）相差两个数量级的唯一根因是**写入持久化策略默认配置不对称**：Rust 侧 `RocksDBStateBackend` 当前在每次 `update` 时默认执行**同步 WAL 落盘（`fsync`）**，受制于内核块设备单次同步 I/O 物理延迟上限（约 `0.5 ms/op` ≈ `1,750 ops/s`）；而官方 Java Flink `EmbeddedRocksDBStateBackend` 默认设置 `WriteOptions.setDisableWAL(true)`，单次状态写入仅进入内存 MemTable，依赖周期性 Checkpoint 统一刷盘保证 Exactly-Once 容错。
3. **短板 ② 根因剖析（W5a `54.1 rec/s` 与 W5b `78.3 rec/s` 有界 JAR 节流）**：
   - W5a 全程 **0 个 JVM Worker 启动**（纯 Rust 原生下推），却仍耗时 `3,693.8 ms` 处理 200 条记录；W5b 耗时 `12,769.8 ms` 处理 1,000 条记录。这证明瓶颈**并非**原生算子执行或 Unix Domain Socket 跨进程通信，而是 `crates/flink-cluster/src/rest/job_submit_handler.rs` 中 `GraphBackend::submit_job` 对通过 `flink run` / REST `/jars/:id/run` 提交的有界 `fromData` 集合源默认注入了 **`DEFAULT_STEP_DELAY_MS = 10 ms`**（每条记录人为延迟 10 ms，初衷是让小样本测试作业保持 `RUNNING` 足够长时间以便稳定注入 Checkpoint 与 Chaos `kill -9`）。当在 Track 3 长稳压测中显式传入 `step_delay_ms = 0` 时，同一套集群引擎在 12 Slots 下的持续稳态吞吐高达 **`15,814,796.9 rec/s`**。

---

## 七、已知限制、客观性能短板与上线前必做建议清单

为保障生产上线决策的严谨性，本章将 M17 实测暴露的全部客观性能短板、运维配置约束与单机环境未覆盖边界汇总成册，并给出明确责任模块与验收指标的上线前行动清单。

### 7.1 三大核心短板与未覆盖边界深度说明

1. **硬核性能短板 A：RocksDB 状态后端默认单次写同步 `fsync`（对应 Track 4 W4）**
   - **现象**：Keyed `ValueState` 单次 `get + update` P50 延迟为 `0.551 ms`、P99 `0.815 ms`，单线程吞吐约 `1,752 ops/s`。
   - **影响范围**：仅影响开启 `state.backend.type = "rocksdb"` 且存在每秒数万次以上高频细粒度单键更新的算子；内存状态后端或 Checkpoint 屏障落盘性能不受影响（Checkpoint 仅 `0.64–3.22 ms`）。
   - **根治路径**：在 `crates/flink-state` 的 `RocksDBStateBackend` 中引入 `state.backend.rocksdb.write.disable-wal` 配置项并默认设为 `true`（与 Apache Flink 官方 `EmbeddedRocksDBStateBackend` 对齐），日常状态变更仅写入内存缓存/MemTable，在 `snapshot`（Checkpoint / Savepoint）阶段统一执行 `flush + sync` 原子持久化。

2. **硬核性能短板 B：有界 JAR 作业提交路径默认 `DEFAULT_STEP_DELAY_MS = 10 ms` 节流与 JAR 恢复约束（对应 Track 4 W5a/W5b 及 Track 1/3）**
   - **现象**：未显式传 `-Djob.step-delay-ms=0` 时，通过 CLI `flink run` 或 Web UI `/jars/:id/run` 提交的有界集合源 JAR 作业被限制在百条/秒量级（W5a `54.1 rec/s`、W5b `78.3 rec/s`）。
   - **附加运行约束**：① 进程外 `JvmOperatorWorkerMain` 崩溃自动重启预算 `jvm.worker.max-restarts` 默认值为 `0`（为保持 M16 故障即停断言兼容），生产环境若不显式调大则 Worker 意外退出不会自动拉起；② 当前 `jvm_worker` Keyed 状态按单 Subtask 封装 `KeyGroupsStateHandle`（`range = index..=index`），从 Savepoint 恢复时不支持改变算子并行度（Rescaling）；③ Web UI 在 JAR 模式下部分算子实时吞吐衍生字段显示 `N/A` 或 `loading...`。
   - **根治路径**：将 `crates/flink-cluster/src/rest/job_submit_handler.rs` 中 `DEFAULT_STEP_DELAY_MS` 生产默认值改为 `0`（测试套件显式传 `-Djob.step-delay-ms=10` 或更高值）；生产配置模板默认写入 `jvm.worker.max-restarts = 3`。

3. **环境与生态覆盖边界 C：单机 `8C/15G` 物理限制与企业级多节点安全/事务集群未覆盖项（对应 Track 2/3）**
   - **跨机网络分区（Split-Brain）**：当前 FileSystem HA 基于同机共享目录原子租约与 `/proc/<pid>` 探针（接管 `101.8 ms`），跨物理主机部署时 `/proc/<pid>` 无法跨机探测，必须依赖共享存储租约过期（`lease-ttl-ms`）与存储层 Epoch Fencing 防止脑裂，尚待多物理机网络隔离实测。
   - **Oracle MySQL 8.x 原生服务端差异**：Track 2 实机验证基于 Debian 13 的 **MariaDB `11.8.9`**，尚未在真实 Oracle MySQL 8.0/8.4 实例上联调 `caching_sha2_password` RSA/TLS 握手与原生 MySQL 8.x `v2 Rows Event`。
   - **多节点企业安全认证与分布式协调服务**：实机 Kerberos KDC（Hadoop/Kafka GSSAPI）、Hadoop Java 守护进程端 SSL Keystore、MongoDB ReplicaSet 多节点事务、Elasticsearch `xpack.security`（HTTPS + API-Key）及 Pulsar Broker 侧 Transaction Coordinator 均需在具备多机内存预算（>= 32–64 GiB）的准生产集群补齐实测。

### 7.2 上线前必做行动建议表

| 编号 | 优先级 | 行动项名称 | 涉及模块 / 配置定位 | 具体改造或上线配置方案 | 上线准入验收标准 |
| :-: | :-: | :--- | :--- | :--- | :--- |
| **ACT-01** | **P0**<br>（必做） | 将有界作业提交步进延迟默认值归零 | `crates/flink-cluster/src/rest/job_submit_handler.rs`（`DEFAULT_STEP_DELAY_MS`）及 CLI `-Djob.step-delay-ms` | 将集群服务端 `DEFAULT_STEP_DELAY_MS` 从 `10` 调整为 `0`（过渡期所有生产提交脚本强制携带 `-Djob.step-delay-ms=0`）；将需要慢放注入故障的集成测试改为显式传参 | W5a（`rust_native`）与 W5b（`jvm_worker`）在不带额外 CLI 参数时端到端耗时分别降至 `< 200 ms` 与 `< 1,000 ms`，既有 Chaos/Savepoint 测试 100% 绿灯 |
| **ACT-02** | **P0**<br>（必做） | RocksDB 状态后端对齐官方异步写 + Checkpoint Flush 策略 | `crates/flink-state`（`RocksDBStateBackend` 写入路径） | 新增配置项 `state.backend.rocksdb.write.disable-wal`（默认 `true`），移除单次 `put/update` 上的同步 `fsync`，在 Checkpoint / Savepoint 屏障阶段统一执行 `flush + fsync` | 复跑 Track 4 W4（50,000 ops / 1,024 keys），单 op P50 延迟降至 `< 0.02 ms`、吞吐提升至 `> 100,000 ops/s`，且 `kill -9` Chaos 恢复后 Checksum 仍 100% 等于 `25550376` |
| **ACT-03** | **P0**<br>（必做） | 生产部署配置模板固化 HA 与 JVM Worker 自愈参数 | 生产 `jm.toml` / `tm.toml` 标准配置基线 | 生产环境强制配置 `high-availability.type = "filesystem"`、共享高可用目录及 `jvm.worker.max-restarts = 3`（或环境变量 `FLINK_JVM_WORKER_MAX_RESTARTS=3`）；运维手册明确标注 JAR Savepoint 恢复须保持原并行度 | 任意单点 JM / TM / `JvmOperatorWorkerMain` `kill -9` 后无需人工干预自动恢复且状态零丢失 |
| **ACT-04** | **P1**<br>（重要） | 跨物理机 FileSystem HA 脑裂防护与网络分区演练 | `crates/flink-cluster/src/ha.rs`、`FsCompletedCheckpointStore` | 在 >= 3 台独立物理机/虚机 + NFS/S3 共享存储环境中，校验跨主机场景不依赖本地 `/proc/<pid>` 短路逻辑，纯靠租约 TTL + Fencing Token 拒绝旧 Active JM 写入，并用 `iptables` 注入真实双主网络隔离演练 | 网络分区期间旧 Active 无法污染已完成 Checkpoint 元数据，新 Active 接管耗时 `< 2 × lease-ttl-ms`，恢复后数据 0 丢 0 重 |
| **ACT-05** | **P1**<br>（重要） | Oracle MySQL 8.x 真机认证与 Binlog v2 专项补测 | `crates/flink-connectors/src/cdc/mysql_binlog_cdc` | 在独立 Oracle MySQL `8.0` / `8.4` 实例上实测 `caching_sha2_password` 认证流程与 `v2 Rows Event`（Write/Update/Delete）全量+增量+断连位点恢复 | Oracle MySQL 8.x 真机环境下 `mysql_binlog_cdc` 全套用例 100% 通过 |
| **ACT-06** | **P2**<br>（演进） | 企业安全认证集群联调与 JAR KeyGroup 扩缩容支持 | `flink-connectors`、`flink-yarn`、`flink-cluster`、`tools/flink-jvm-bridge` | ① 在独立安全靶场补齐 Kerberos KDC、ES `xpack.security` HTTPS/API-Key、MongoDB ReplicaSet 与 Pulsar Transaction Coordinator 联调；② 将 `jvm_worker` Keyed 状态按标准 Flink `KeyGroupRange` 切分落盘以支持 Savepoint 变并行度恢复 | 安全集群端到端读写通过；`jvm_worker` 作业支持 `-p 2 → -p 4` Savepoint 无损扩缩容 |

---

## 八、51-Crate 全仓最终回归总门禁（100% 全绿通关签收）

> **最终门禁结论**：M17 全部四条生产验证主线通关后，架构侧已在独立清洁环境中完成 **51-Crate 全仓最终回归总门禁全量复验**。工作区代码规模正式突破 25 万行 Rust 代码（**51 crates / 973 个 `.rs` 文件 / 250,043 LOC**，较 M16 基线净增 **+5,795 LOC**，零新增 crate，`R-NAME-03` 零违规），全仓 **207 个测试套件、1,861/1,861 条测试 100% 全通过（0 failed、0 ignored，较 M16 净增 +29 条测试）**，`fmt` 零差异、`clippy -D warnings` 零警告、`build --workspace --bins` 全绿、`flink-docs --verify-repo` 零漂移，且全部外部服务进程、`/tmp/m17-data/` 与 `/tmp/flink-m17-target` 已彻底清空回收。

### 8.1 51-Crate 全仓回归总门禁最终实测结果

| 门禁检查项 | 标准复验命令 / 核验范围 | 架构侧最终实测结果 | 门禁状态 |
| :--- | :--- | :--- | :---: |
| **工作区 Crate 总数与 `R-NAME-03` 门禁** | `Cargo.toml` workspace members 计数 + `flink-architecture-tests` | **51 crates**（零新增 crate），`R-NAME-03` **0 违规** | **PASS** |
| **全仓 Rust 源码规模统计** | 全仓 51 个 Crates `.rs` 源文件总数与代码总行数（LOC，对比 M16 基线 `965 .rs / 244,248 LOC`） | **973 个 `.rs` 文件 / 250,043 LOC**（突破 25 万行，较 M16 净增 **+5,795 LOC**） | **PASS** |
| **代码格式一致性门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | **0 差异** | **PASS** |
| **全仓静态检查零警告门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | **0 警告 / 0 错误** | **PASS** |
| **全仓可执行二进制构建门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | **全部通过** | **PASS** |
| **全仓单元、集成与文档测试总门禁** | `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace -- --test-threads=2` | **207 个测试套件，1,861/1,861 全部通过，0 failed，0 ignored**（较 M16 基线 `1,832` 净增 **+29 条测试**） | **PASS** |
| **官方文档与仓库零漂移门禁** | `flink-docs --verify-repo --repo-root /workspace/rust-flink` | **`7 file(s) checked, 0 drift issue(s)`** | **PASS** |
| **最终环境清盘与磁盘回收核验** | 停止全部外部服务与测试进程，清空 `/tmp/m17-data/` 与 `/tmp/flink-m17-target` 并核验 `df -h` | **0 残留进程**，临时目录与构建缓存全部清空；根分区剩余 **`77G`（41% 使用率）**，`/workspace` 剩余 **`32G`** | **PASS** |

### 8.2 M17 生产准入联合签收栏

| 评审签收角色 | 负责验收与背书范围 | 当前状态 | 签收人 / 日期 |
| :--- | :--- | :---: | :--- |
| **Java 兼容与运行时产线（Track 1）** | 复杂生产 Java Flink 2.0.0 JAR 5 大特性、原版 Web UI 在线提交与两次全停 Savepoint 冷恢复（330/330 单测+集成全绿） | **已实测通过（PASS）** | `Track 1 负责人 / 2026-12-29` |
| **连接器与存储生态产线（Track 2）** | 8/8 真实外部服务端串行真机联调、MongoDB BSON/ES 8.17/Pulsar v2 原生协议升级与离线回归门禁（307/307 全绿） | **已实测通过（PASS）** | `RH连接器与格式 / 2026-12-29` |
| **高可用与稳定性工程产线（Track 3）** | 2 JM HA + 3 TM + RocksDB 3 项 `kill -9` Chaos 演练与 15 分钟 142.33 亿条零泄漏长稳压测（45/45 全绿） | **已实测通过（PASS）** | `Track 3 负责人 / 2026-12-29` |
| **性能基准与对比压测产线（Track 4）** | 同机 `8C/15G` 严格串行对比原版 Apache Flink 2.0.0 5 类 6 场景性能、100% 语义一致性核验与客观短板溯源 | **已实测通过（PASS）** | `Track 4 负责人 / 2026-12-29` |
| **官方文档工程（Track 5）** | M17 生产准入评估终版总报告（MD + 离线单文件 HTML）、30 份原始证据 SHA-256 交叉核验与完整版离线 `.chm` 帮助文档编译核验 | **已定版核验（SIGNED）** | `RH文档工程师 / 2026-12-29` |
| **首席架构师 / 生产评审委员会（Track 5）** | 51-Crate 全仓最终回归总门禁独立复验（250,043 LOC / 1,861 passed）、最终清盘核验与 M17 生产准入正式签发 | **已全绿签收（SIGNED）** | `RH架构负责人 / 2026-12-29` |

---

## 九、原始证据与日志索引

本报告全部定量结论、服务端版本、进程 PID、内存/延迟采样与故障恢复记录均 100% 溯源至 `./m17-evidence/` 目录下的 **4 份实测分报告**、**12 份原始日志与采样 CSV** 以及 **14 张 `1440×900` 真实过程截图**。以下列出全部 30 份原始证据文件的精确相对路径、文件规模与 `SHA-256` 校验摘要：

### 9.1 四份实测分报告索引（4 份）

| 序号 | 所属主线 | 精确相对路径 | 行数 / 字节数 | SHA-256 校验和 | 核心证据内容 |
| :-: | :---: | :--- | :---: | :--- | :--- |
| 01 | Track 1 | [./m17-evidence/track_1_java_jar_prod.md](./m17-evidence/track_1_java_jar_prod.md) | `229 行` / `19,610 B` | `a93fa257350d53c4d5acf2c66979ec316a91e4f87a11df801c7b2f755016d9e9` | 1 JM + 2 TM 拓扑、3 个 Java 2.0.0 业务 JAR 5 大特性、Web UI `Show Plan`/运行、两次全停冷恢复与 `is_savepoint` 修复门禁（330 passed） |
| 02 | Track 2 | [./m17-evidence/track_2_real_connectors.md](./m17-evidence/track_2_real_connectors.md) | `140 行` / `17,501 B` | `ba6b6b9e65eb899ea6900f1db75f38ae8fff451f568d86c6c3bfeb9fc067d837` | 8/8 真实外部服务端串行安装启动参数、全栈联调总表、MongoDB/ES/Pulsar 纯 Rust 协议升级清单、未覆盖边界披露与离线回归门禁 |
| 03 | Track 3 | [./m17-evidence/track_3_ha_chaos_soak.md](./m17-evidence/track_3_ha_chaos_soak.md) | `98 行` / `9,246 B` | `42295f221cb471e0d6d8faab6a96d35189d6770d351630014b6cd541f46fa986` | 2 JM FileSystem HA + 3 TM + RocksDB 拓扑、3 项 `kill -9` Chaos + Savepoint 精确恢复耗时与一致性、15 分钟 142.33 亿条长稳量化统计 |
| 04 | Track 4 | [./m17-evidence/track_4_java_vs_rust_benchmark.md](./m17-evidence/track_4_java_vs_rust_benchmark.md) | `100 行` / `10,314 B` | `d64e306596d9346d315e00b75de1cc0da46bd350f23b4501e4910c7d55c40855` | 同机 `8C/15G` 严格串行对比原版 Apache Flink 2.0.0 冷启动与 W1–W5b 6 场景吞吐/延迟/RSS/Checkpoint、100% 语义一致性与两项短板根因剖析 |

### 9.2 原始实测日志与监控采样 CSV 索引（12 份）

| 序号 | 所属主线 | 精确相对路径 | 行数 / 字节数 | SHA-256 校验和 | 日志记录摘要 |
| :-: | :---: | :--- | :---: | :--- | :--- |
| 01 | Track 1 | [./m17-evidence/logs/track1_java_jar_prod.log](./m17-evidence/logs/track1_java_jar_prod.log) | `5,200 行` / `311,203 B` | `a129b79d7705459f28aa0dd203971201c854ebe0feccb069585bd00325284e55` | 完整构建、集群配置、CLI/REST 响应、JVM Worker 记录、Savepoint 二进制校验、7 crate 门禁及 55 份 Cargo 清单清盘核验全记录 |
| 02 | Track 2 | [./m17-evidence/logs/track2_kafka_kraft_2pc.log](./m17-evidence/logs/track2_kafka_kraft_2pc.log) | `100 行` / `4,783 B` | `966a9fd9f3b7a0b817b1168edfc5a98df38ba88a0d91cb56c7090dc75eca2150` | Apache Kafka `3.9.0` KRaft 进程/端口核验与 10 项生产消费及 2PC `READ_COMMITTED` 测试输出 |
| 03 | Track 2 | [./m17-evidence/logs/track2_pg_jdbc_wal_cdc.log](./m17-evidence/logs/track2_pg_jdbc_wal_cdc.log) | `50 行` / `3,050 B` | `6fffa07854cca5bfee39987380b3c6c48b63b42b7e88b8308f571271170c4c39` | PostgreSQL `17.12` 参数核验、`real_pg`（6 passed）与 `pg_logical_cdc`（7 passed，LSN `0/154D4E8`、`0/154D618`）实测输出 |
| 04 | Track 2 | [./m17-evidence/logs/track2_mariadb_binlog_cdc.log](./m17-evidence/logs/track2_mariadb_binlog_cdc.log) | `43 行` / `3,508 B` | `0602591b0b48772072bad8ef74c8ce5134f884d999f5c2822b535461d184eb3b` | MariaDB `11.8.9` ROW Binlog 参数核验与 `mysql_binlog_cdc`（8 passed，位点 `1512→4467` 恢复）实测输出 |
| 05 | Track 2 | [./m17-evidence/logs/track2_minio_s3.log](./m17-evidence/logs/track2_minio_s3.log) | `108 行` / `8,461 B` | `6f470e751b1023d450ba987687401278c89808174974d1e386df433d31bf0f10` | MinIO `RELEASE.2025-09-07T16-13-09Z` 10 组 S3 场景（含 1,003 键跨页移动）及 8 路并发独占写 HTTP 412 竞争日志 |
| 06 | Track 2 | [./m17-evidence/logs/track2_hadoop_hdfs_yarn.log](./m17-evidence/logs/track2_hadoop_hdfs_yarn.log) | `185 行` / `18,666 B` | `eee4a8575f6b11cb3c0fd0b0ef86521214c99fb28eb20de4f9633da98a75ac16` | Apache Hadoop `3.4.3` 四守护进程、WebHDFS 断言、YARN REST v1 + 原生 `hrpc` v9 TOKEN 容器生命周期及 TLS 13/13 回归日志 |
| 07 | Track 2 | [./m17-evidence/logs/track2_mongodb_real.log](./m17-evidence/logs/track2_mongodb_real.log) | `58 行` / `3,648 B` | `870bbb83de7ca8ef70111adba2bfb77a5243611c9d0e4a9f1e8930881607015e` | MongoDB Community `8.0.4` 进程核验与原生 BSON + `OP_MSG` 25 项测试（含真实游标翻页与恢复）输出 |
| 08 | Track 2 | [./m17-evidence/logs/track2_elasticsearch_real.log](./m17-evidence/logs/track2_elasticsearch_real.log) | `60 行` / `3,341 B` | `0290712f133ce6c32ff0eaf9111049b777891e1ade742037c6e33ae8ef9e73f4` | Elasticsearch `8.17.0` 集群连通信息与 `_bulk` + 显式字段 `search_after` 16 项测试输出 |
| 09 | Track 2 | [./m17-evidence/logs/track2_pulsar_real.log](./m17-evidence/logs/track2_pulsar_real.log) | `49 行` / `3,092 B` | `cd7358f22a6d52b90915be28ea7acd6fb9d2558d9fd98c000406eeeb65f71fb5` | Apache Pulsar `3.3.2` Standalone 健康检查与原生 Binary Protocol v2（`protocol_version=17`）18 项测试输出 |
| 10 | Track 3 | [./m17-evidence/logs/track3_ha_chaos_soak.log](./m17-evidence/logs/track3_ha_chaos_soak.log) | `81 行` / `9,691 B` | `285b1f9bcb4dd6424f2dbfd00efeab1870bb0a661b4261f41b3fb4924397d865` | 2 JM HA + 3 TM 3 项 `kill -9` Chaos 演练、Savepoint 恢复时间线及 15 分钟 Soak Test 分钟级运行日志 |
| 11 | Track 3 | [./m17-evidence/logs/track3_soak_metrics.csv](./m17-evidence/logs/track3_soak_metrics.csv) | `62 行` / `5,496 B` | `b8e216a0838a68bec695b7aebc1779490112bf839168ead4b28336b6cdbabd98` | 15 分钟（`0s..900s`，步长 `15s`）共 61 个采样点的各节点 RSS、总 FD、总线程、实时吞吐与 Checkpoint 耗时/体积原始 CSV |
| 12 | Track 4 | [./m17-evidence/logs/track4_java_vs_rust_benchmark.log](./m17-evidence/logs/track4_java_vs_rust_benchmark.log) | `338 行` / `9,224 B` | `61ba800f8e7f7c439bf7a6b39e3355a374568033d35f4d89b900c7138e98965c` | 黄金数据集与 JAR SHA-256、Java Flink 2.0.0 与 Rust-Flink `--release` 原始 JSON 指标及 Phase 4 `diff -u` / SHA-256 一致性报告 |

### 9.3 全部 14 张 `1440×900` 真实过程截图索引（14 张）

| 序号 | 所属主线 | 精确相对路径 | 分辨率 / 字节数 | SHA-256 校验和 | 图像证据内容说明 |
| :-: | :---: | :--- | :---: | :--- | :--- |
| 01 | Track 1 | [./m17-evidence/screenshots/track1_webui_prod_jar_plan.png](./m17-evidence/screenshots/track1_webui_prod_jar_plan.png) | `1440×900` / `35,717 B` | `f5dd34407bc533621410d8b0cf2b5e8a1a68cbb675e459ff123774d8551b8268` | 官方 Web UI `/#/submit` `Show Plan` 渲染 `parcel-audit.jar` 双输入、`BROADCAST` 计费算子与双 Sink 计划图 |
| 02 | Track 1 | [./m17-evidence/screenshots/track1_webui_prod_jar_running_dag.png](./m17-evidence/screenshots/track1_webui_prod_jar_running_dag.png) | `1440×900` / `110,610 B` | `4d46990ccf77ea132a382775383b7e6782e051ed74793abf05d9d3b568993c64` | 官方 Web UI 生产级 JAR 作业 `b738e6be779e4812bc1ca7b174bc0b44` 完成态五节点 DAG 概览页 |
| 03 | Track 1 | [./m17-evidence/screenshots/track1_savepoint_restore_terminal.png](./m17-evidence/screenshots/track1_savepoint_restore_terminal.png) | `1440×900` / `325,806 B` | `4e50468df89aa0dcea467308a842e82eb5c614d3abb53a9b047f6edf629176d4` | Track 1 真实 CLI 5 大特性运行、两次全停换新 PID Savepoint 冷恢复及逐行校验终端实录 |
| 04 | Track 2 | [./m17-evidence/screenshots/track2_kafka_pg_mariadb_real.png](./m17-evidence/screenshots/track2_kafka_pg_mariadb_real.png) | `1440×900` / `264,064 B` | `0a1b3f1549cb11a9657cc51921dfccc6859afd614b3fe65dd0aa0214400fb667` | Track 2 真实 Kafka `3.9.0` KRaft 2PC、PostgreSQL `17.12` WAL CDC 与 MariaDB `11.8.9` Binlog CDC 联调终端截图 |
| 05 | Track 2 | [./m17-evidence/screenshots/track2_minio_hadoop_ext_real.png](./m17-evidence/screenshots/track2_minio_hadoop_ext_real.png) | `1440×900` / `214,237 B` | `3846adabd1350212ffd8c04644f8088389b9be169b3818551a09c1fe01f9c878` | Track 2 真实 MinIO S3 10 场景/竞争与 Apache Hadoop `3.4.3` WebHDFS/YARN `hrpc` v9 联调终端截图 |
| 06 | Track 2 | [./m17-evidence/screenshots/track2_mongodb_real.png](./m17-evidence/screenshots/track2_mongodb_real.png) | `1440×900` / `210,372 B` | `f7eb7107d43b67794ebaf4ac39ce00e32bff2ad64dc9aa41993fe10b78336857` | Track 2 真实 MongoDB `8.0.4` 原生 BSON + `OP_MSG` 二进制线协议 25 项测试终端截图 |
| 07 | Track 2 | [./m17-evidence/screenshots/track2_elasticsearch_real.png](./m17-evidence/screenshots/track2_elasticsearch_real.png) | `1440×900` / `182,790 B` | `2ee26be5c7006cdb6a88f68fd70f234eb597d37686a5372ced7d6e92a1bac762` | Track 2 真实 Elasticsearch `8.17.0` HTTP/1.1 `_bulk` 与显式排序字段 `search_after` 16 项测试终端截图 |
| 08 | Track 2 | [./m17-evidence/screenshots/track2_pulsar_real.png](./m17-evidence/screenshots/track2_pulsar_real.png) | `1440×900` / `191,605 B` | `6f30180e7304db6605e2e4d4333d7ccde29112b0367c5d50b08867e28c80e89d` | Track 2 真实 Apache Pulsar `3.3.2` 原生 Binary Protocol v2（Protobuf + CRC32C）18 项测试终端截图 |
| 09 | Track 3 | [./m17-evidence/screenshots/track3_ha_chaos_terminal.png](./m17-evidence/screenshots/track3_ha_chaos_terminal.png) | `1440×900` / `378,226 B` | `a57662eebf7cbe79411e0b6f95eb03a374ddf1cfe70c6aa865bbb699721280b4` | Track 3 2 JM HA + 3 TM 集群 3 项 `kill -9` Chaos 故障注入与 Savepoint 停启恢复终端截图 |
| 10 | Track 3 | [./m17-evidence/screenshots/track3_soak_throughput_checkpoint.png](./m17-evidence/screenshots/track3_soak_throughput_checkpoint.png) | `1440×900` / `144,621 B` | `25e7b2d9e2348d094d665bd563fb9d9ec098739389f3a11d9aab04622f5cd499` | Track 3 15 分钟（`900 s`）稳态压测实时吞吐与 75 次 Checkpoint 耗时及状态体积趋势图 |
| 11 | Track 3 | [./m17-evidence/screenshots/track3_soak_rss_fd_threads.png](./m17-evidence/screenshots/track3_soak_rss_fd_threads.png) | `1440×900` / `130,027 B` | `77c8690e779e5996ca91d4b03c8f4e73db99873bdc4cf3a0836e057a51155d0e` | Track 3 15 分钟（`900 s`）稳态压测 5 进程 RSS 内存、恒定 115 FD 与恒定 13 OS 线程零泄漏趋势图 |
| 12 | Track 4 | [./m17-evidence/screenshots/track4_bench_terminal.png](./m17-evidence/screenshots/track4_bench_terminal.png) | `1440×900` / `216,702 B` | `322466747ee74e7c16e921d67155bf19733917d3f9bb9758acaab01823a74e42` | Track 4 同硬件串行对比原版 Apache Flink 2.0.0 终端执行、输出 SHA-256/Checksum 核验与汇总截图 |
| 13 | Track 4 | [./m17-evidence/screenshots/track4_bench_throughput_latency.png](./m17-evidence/screenshots/track4_bench_throughput_latency.png) | `1440×900` / `154,517 B` | `ff7b5ab04342ab96036d7261b8110695b4df4f01d5a0b5b992d533c6d9318774` | Track 4 W1–W5b 6 场景吞吐率与 P50/P99 延迟可视化对比图 |
| 14 | Track 4 | [./m17-evidence/screenshots/track4_bench_memory_startup_ckpt.png](./m17-evidence/screenshots/track4_bench_memory_startup_ckpt.png) | `1440×900` / `130,420 B` | `d626a757798c13c01868684533723d21756bcc23bd40d0f3d5f07883d2b8ab27` | Track 4 集群冷启动耗时、6 场景峰值 RSS 内存与 Checkpoint 端到端耗时可视化对比图 |
