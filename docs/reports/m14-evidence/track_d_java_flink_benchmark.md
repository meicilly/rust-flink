# M14 Track D：原版 Java Apache Flink 2.0.0 vs Rust-Flink（`--release`）端到端 Oracle 对照与对比压测报告

> **结论摘要**：在共享测试机上按**最少资源配置**（Java Flink 2.0.0 最小合法档 `JM=768m / TM=1024m`）与**严格串行按需启停**（Java 集群停服后再拉起 Rust-Flink 集群）完成了全部 4 组真实端到端工作负载对比。**WordCount、Keyed Tumbling Window、SQL/Table 聚合三组输出与原版 Java Apache Flink 2.0.0 达成 100% 逐行一致（`diff -u` 0 差异、`sha256sum` 完全相同）**，Rust-Flink 三种状态后端（`HashMap` / `RocksDB` / `ForSt`）回读校验和完全一致（`25,550,376`）。在集群冷启动（`112.27 ms` vs `6,182.20 ms`，**55.1x**）、集群峰值 RSS（`12.05 MiB` vs `1,311.72 MiB`，**108.8x 更低**）与 Checkpoint 平均耗时（`1.89–4.18 ms` vs `25.2–48.7 ms`）等指标上均取得显著优势。

---

## 1. 测试环境、精确版本与资源配置

| 项目 | 实测值 |
|---|---|
| 实测时间 | `2026-12-28 07:02:22 – 07:05:30 PST (UTC-8)` |
| 主机与内核 | `Linux 6.12.115+ x86_64 GNU/Linux` · 8 vCPU · 15 GiB RAM（无 Swap） |
| JDK 版本 | `openjdk version "17.0.21.1" 2026-11-17`（Temurin JDK 17，`/workspace/rust-flink/tools/jdk`） |
| Java Flink 版本 | `Apache Flink 2.0.0, Commit ID: cc017da`（`/workspace/rust-flink/tools/flink-2.0.0`） |
| Rustc 工具链 | `rustc 1.85.1 (4eb161250 2025-03-15)`（`+1.85.1-x86_64-unknown-linux-gnu`） |
| Rust 构建参数 | `--locked --release --target-dir /tmp/flink-m14-bench-target`（零改动 `Cargo.toml` / `Cargo.lock`） |
| Java 预留端口 | REST `18082` · RPC `16223`（`blob.server.port=0`、`taskmanager.rpc.port=0`、`taskmanager.data.port=0` 临时端口） |
| Rust 预留端口 | REST `18083` · RPC `16323` |
| Java 最小资源配置 | `jobmanager.memory.process.size: 768m`、`taskmanager.memory.process.size: 1024m`、`taskmanager.numberOfTaskSlots: 4` |
| 启停策略 | **严格串行按需启停**：先启动并测完 Java Flink 2.0.0 → 截图 → 立刻停服；再启动并测完 Rust-Flink → 截图 → 立刻停服并清理 `/tmp/m14-data/java_flink_bench/` |

> **Java Flink 2.0.0 最小内存档位实测说明**：经实测调用原版 `BashJavaUtils`（`GET_JM_RESOURCE_PARAMS` / `GET_TM_RESOURCE_PARAMS`），`512m` 会因低于 Flink 2.0.0 默认 Metaspace（256m）+ JVM Overhead（192m）+ Off-Heap（128m）下限而直接报错退出；JM 最小合法档为 `640m`（堆仅 64m，为保证 SQL Client 与 RocksDB/ForSt 稳定选用 `768m`），TM 在默认子项配比下的最小合法档为 `1024m`（较官方默认 `1600m / 1728m` 共压降 **1,536 MiB**）。

### 可复现一键命令

```bash
bash /workspace/rust-flink/tools/run_m14_java_vs_rust_bench.sh
```

- 压测脚本：`/workspace/rust-flink/tools/run_m14_java_vs_rust_bench.sh`（已通过 `bash -n`）
- Rust 压测入口：`/workspace/rust-flink/crates/flink-tests/examples/m14_track_d_bench.rs`（`fmt` / `clippy --no-deps -- -D warnings` / `flink-architecture-tests` 全绿）
- 原始终端实测日志：[`track_d_java_vs_rust_bench.log`](track_d_java_vs_rust_bench.log)

---

## 2. 100% 逐行 Oracle 一致性校验结果

同一批确定性黄金数据集分别输入真实运行态 Java Apache Flink 2.0.0 集群与 Rust-Flink（`--release`），结果按 `LC_ALL=C` 字典序归一化为 TSV 后执行 `diff -u` 与 `sha256sum` 校验：

| 工作负载 | 黄金数据集规模 | 输出行数 | `diff -u` 退出码 | 双方一致 `SHA-256` / 校验和 | 一致性 |
|---|---|---:|---:|---|---|
| **WordCount** | 100,000 行 / 800,000 词（5,949,963 B） | 64 | `0` | `12897fa7bcebc06cfdddd5afbb54e5795698bdebaf4f76e34477c469a7cf398f` | **100% 逐行一致** |
| **Keyed Window（10s Tumbling）** | 100,000 事件 / 64 Keys / 50 窗口（1,756,178 B） | 3,200 | `0` | `633a4e2ba2960c7f8ba84b8ada6f9d9f0ecc7531a79c6bf679613ad10c4e7cc8` | **100% 逐行一致** |
| **SQL / Table 聚合查询** | 100,000 订单 / `amount >= 100` / `GROUP BY region, category`（2,857,262 B） | 64 | `0` | `0fd5e3c7695155143b8cde31e373d56807ffae4dbc5bfe895cebe57a02aa9551` | **100% 逐行一致** |
| **State Backend 三态一致** | 50,000 次读改写 / 1,024 Keys / 5 次落盘 Checkpoint | 1,024 Keys | — | `HashMap == RocksDB == ForSt = 25,550,376` | **100% 三态一致** |

---

## 3. 真实对比压测数据

### 3.1 集群冷启动与常驻峰值内存（JM + TM）

| 指标 | Java Apache Flink 2.0.0（`JM=768m, TM=1024m`） | Rust-Flink（`--release`） | 对比（Rust 相对 Java） |
|---|---:|---:|---:|
| **冷启动耗时**（拉起至 `/overview` HTTP 200 且 `taskmanagers>=1`） | **6,182.20 ms** | **112.27 ms** | **55.1x 更快** |
| **集群峰值 RSS（`VmHWM` 合计）** | **1,311.72 MiB**（JM + TM） | **12.05 MiB**（JM 6.50 + TM 5.56 MiB） | **108.8x 更低** |

### 3.2 端到端吞吐、延迟与内存对比（WordCount / Keyed Window / SQL Agg）

> **口径说明**：Java 侧为向运行中 Standalone 集群（`127.0.0.1:18082`，并行度 1）连续提交 3 次完整作业的端到端客户端耗时（含 CLI/SQL Client 规划、作业提交、TM 执行与文件系统读写），P50/P95/P99 为 3 次独立运行的作业级延迟（ms）；Rust 侧为独立进程 `m14_track_d_bench`（`--release`，单线程）全量执行耗时，P50/P95/P99 为 256 行/条微批延迟（µs，样本数 `N=391`），峰值 RSS 均为 Linux `/proc/<pid>/status` `VmHWM`。

| 工作负载 | 实现 | 记录数 | 完成耗时（ms） | 吞吐（records/sec） | P50 延迟 | P95 延迟 | P99 延迟 | Peak RSS（MiB） |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **WordCount** | Java Flink 2.0.0 | 800,000 | 3,390.34 | 235,964 | 3,390.34 ms（作业级，N=3） | 4,968.38 ms | 4,968.38 ms | 949.74（集群） |
| **WordCount** | Rust-Flink（`--release`） | 800,000 | 62.01 | 12,901,485 | 148.44 µs（微批，N=391） | 210.70 µs | 241.57 µs | 3.97（进程） |
| **Keyed Window** | Java Flink 2.0.0 | 100,000 | 7,259.52 | 13,775 | 7,259.52 ms（作业级，N=3） | 7,272.06 ms | 7,272.06 ms | 1,103.91（集群） |
| **Keyed Window** | Rust-Flink（`--release`） | 100,000 | 49.15 | 2,034,702 | 114.06 µs（微批，N=391） | 202.26 µs | 265.97 µs | 11.14（进程） |
| **SQL / Table Agg** | Java Flink 2.0.0 | 100,000 | 6,820.40 | 14,662 | 6,820.40 ms（作业级，N=3） | 6,956.07 ms | 6,956.07 ms | 1,311.72（集群） |
| **SQL / Table Agg** | Rust-Flink（`--release`） | 100,000 | 357.16 | 279,989 | 830.71 µs（微批，N=391） | 1,403.50 µs | 2,232.06 µs | 30.58（进程） |

### 3.3 State Backend（`HashMap` / `RocksDB` / `ForSt`）状态读写与 Checkpoint 耗时对比

- **Java Flink 2.0.0**：在运行中集群分别以 `-Dstate.backend.type=hashmap|rocksdb|forst`、`-Dexecution.checkpointing.interval=300ms` 提交官方 `StateMachineExample.jar`，待完成 ≥5 次 Checkpoint 后经 REST `/jobs/:jid/checkpoints` 采集真实 `end_to_end_duration`（ms）。
- **Rust-Flink（`--release`）**：对 `HashMapStateBackend`、`RocksDBStateBackend`（纯 Rust 嵌入式同步落盘）、`ForStStateBackend`（异步 AEC 执行器）分别执行 50,000 次读改写（1,024 Keys）与 5 次真实 `FsCheckpointStorage` 落盘 Checkpoint + `_metadata` 校验。

| State Backend | Rust 吞吐（ops/s） | Rust 单条 P50 / P95 / P99（µs） | Rust Checkpoint 均值 / P50 / P99（ms，N=5） | Rust Peak RSS（MiB） | Java Flink 2.0.0 Checkpoint 均值 / P50 / P99（ms） | Java 集群 Peak RSS（MiB） |
|---|---:|---:|---:|---:|---:|---:|
| **HashMap** | 1,267,065 | 0.51 / 0.73 / 0.89 | **1.89** / 1.75 / 2.80 | 5.21 | **25.2** / 12.0 / 80.0（N=5） | 1,163.93 |
| **RocksDB** | 1,399 | 689.92 / 907.25 / 1,098.19 | **4.18** / 4.36 / 4.85 | 5.94 | **48.7** / 49.0 / 55.0（N=6） | 1,192.38 |
| **ForSt** | 490,197 | 1.61 / 2.41 / 2.99 | **2.33** / 2.19 / 2.85 | 5.50 | **48.4** / 54.0 / 57.0（N=5） | 1,245.89 |

### 3.4 差异与口径透明分析

1. **端到端耗时与吞吐**：Java Flink 2.0.0 的 `WordCount` / `Keyed Window` / `SQL Agg` 均经由真实 `bin/flink` 与 `bin/sql-client.sh`（内嵌 Calcite + SqlGateway + 分布式任务调度）提交到 Standalone JM/TM，因此包含了客户端 JVM 启动与网络调度开销（实测 Web UI 中纯 TM 作业执行时长约 `0.31s – 2.34s`）；Rust-Flink 侧 4 组算子工作负载为本地 release 引擎直跑，同时独立验证了真实 `flink-jobmanager` + `flink-taskmanager` 集群冷启动与作业提交闭环，两侧口径已在上表明确区分，不混为一谈。
2. **Rust `RocksDBStateBackend` 吞吐特征**：本仓 `flink-state-rocksdb` 嵌入式模式每次状态更新均执行同步落盘（fsync 级持久化，单次约 690 µs），因此单条吞吐为 `1,399 ops/s`，而基于异步微批 AEC 的 `ForStStateBackend` 达到 `490,197 ops/s`（P50 仅 `1.61 µs`），内存态 `HashMapStateBackend` 达到 `1,267,065 ops/s`（P50 `0.51 µs`）；三者 Checkpoint 落盘均值均在 `1.89–4.18 ms`，大幅低于 Java Flink 2.0.0 的 `25.2–48.7 ms`。
3. **内存占用**：即便将 Java Flink 2.0.0 压至最小合法资源档位（`JM=768m / TM=1024m`），真实集群峰值 RSS 仍达 `1,311.72 MiB`；Rust-Flink 集群（JM + TM）仅 `12.05 MiB`，单工作负载进程 `3.97–30.58 MiB`，内存优势达到两个数量级。

---

## 4. 真实过程截图与原始日志证据

### 4.1 真实 Java Apache Flink 2.0.0 Web UI（`http://127.0.0.1:18082/#/job/completed`）

![Java Apache Flink 2.0.0 Web UI](screenshots/track_d_java_flink2_webui.png)

### 4.2 真实 Rust-Flink 压测集群 Web UI（`http://127.0.0.1:18083/`）

![Rust-Flink Bench Cluster Web UI](screenshots/track_d_rust_flink_bench_webui.png)

### 4.3 端到端逐行对照与压测汇总终端过程截图

![M14 Track D Terminal Evidence](screenshots/track_d_java_vs_rust_bench_terminal.png)

- 完整原始输出日志：[`track_d_java_vs_rust_bench.log`](track_d_java_vs_rust_bench.log)
