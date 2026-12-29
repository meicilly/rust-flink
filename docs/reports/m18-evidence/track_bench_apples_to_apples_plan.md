# M18 严格同口径分布式对比压测与真实分布式长稳测试方案

> **适用范围**：待 `@RH共识与元数据` 合龙 Standalone JM/TM 内存上限、RocksDB 异步 WAL、`step_delay_ms = 0`、真实跨 TM TCP Shuffle 与 RocksDB 高频状态执行路径后立即独占整机执行。
> **核心原则**：**彻底废弃本地单进程库直跑对比，彻底废弃纯内存数值计数循环长稳**；Java Apache Flink 2.0.0 与 Rust-Flink `--release` 100% 走完全等价的多进程分布式路径——快就是快，慢就是慢，全部指标实测落盘、绝不编造。

---

## 一、严格同口径对比红线（Apples-to-Apples Rules）

| 维度 | 官方 Java Apache Flink 2.0.0（`tools/flink-2.0.0`） | Rust-Flink（`--release`） | 一致性约束 |
| :--- | :--- | :--- | :--- |
| 硬件环境 | 本机 8 vCPU / 15 GiB RAM（独占，零重叠） | 同机 8 vCPU / 15 GiB RAM（独占，零重叠） | 严格串行启停，先跑完并停服一方再启另一方 |
| 集群拓扑 | 真实多进程 **1 JM + 2 TM**（每 TM 2 Slots，共 4 Slots） | 真实多进程 **1 JM + 2 TM**（每 TM 2 Slots，共 4 Slots） | 必须真实跨 2 个 TM 进程分布执行 |
| 内存上限配置 | `jobmanager.memory.process.size: 768m`<br>`taskmanager.memory.process.size: 1024m` | `jobmanager.memory.process.size: 768m`<br>`taskmanager.memory.process.size: 1024m` | 相同配置上限与内存护栏 |
| 作业提交入口 | REST / `bin/flink run` 提交至运行中集群 | REST / `flink run` 提交至运行中集群（`step_delay_ms = 0`） | 严禁任何本地单进程直调库函数 |
| 网络传输路径 | 真实跨 TM TCP Shuffle + 字节序列化/反序列化 | 真实跨 TM TCP Shuffle + 字节序列化/反序列化 | `KeyBy` / `Hash` 分区必须真实跨 TM TCP 传输并记录字节数 |
| 状态与持久化 | `EmbeddedRocksDBStateBackend`（默认异步 MemTable + Checkpoint 落盘） | `RocksDBStateBackend`（异步 WAL + 真实磁盘 Checkpoint） | 必须为万级以上 Key 真实读写 + MB 级真实 Checkpoint 落盘 |
| 输出与语义校验 | 作业输出真实落盘文件 | 作业输出真实落盘文件 | `diff -u = 0` 且 `sha256sum` 100% 逐行一致 |

---

## 二、Part A：同口径分布式对比压测矩阵（1 JM + 2 TM，串行独占）

- **预留端口**：Java Flink 2.0.0（REST `18087` / RPC `16423`）；Rust-Flink（REST `18088` / RPC `16523..16525`）。
- **构建产物**：统一复用 `--target-dir /tmp/flink-m18-mem-target`（测完保留供架构侧总门禁，仅清理 `/tmp/m18-data/`）。

### 4 类核心分布式工作负载（相同黄金数据集 + 真实跨 TM Shuffle + 真实落盘）
1. **D1 · 分布式 WordCount（跨 TM KeyBy Shuffle）**：
   - 输入：相同 100,000 行 / 800,000 词（~6 MB）文本文件，Parallelism = 4（分布于 2 TM × 2 Slots）；
   - 路径：Source 读盘 → FlatMap 分词 → **跨 TM TCP KeyBy Shuffle（真实字节序列化）** → Keyed Sum → Sink 落盘；
   - 校验：排序后 `diff -u = 0` & SHA-256 100% 一致。
2. **D2 · 分布式 Keyed Tumbling Window 10s 聚合**：
   - 输入：相同 100,000 条带 EventTime 的事件流（64 Keys / 1,280 窗口），Parallelism = 4；
   - 路径：Source → **跨 TM TCP KeyBy Shuffle** → EventTime 10s 滚动窗口聚合 → Sink 落盘；
   - 校验：`diff -u = 0` & SHA-256 100% 一致。
3. **D3 · 分布式 RocksDB 万级 Key 高频状态写入 + 真实周期 Checkpoint**：
   - 输入：相同 200,000 条按键事件，覆盖 **50,000 个独立 Key**（每 Key 含 128B–256B Payload，总状态规模 **10+ MiB**），Parallelism = 4；
   - 路径：Source → **跨 TM TCP KeyBy Shuffle** → RocksDB `ValueState` 高频读写（异步 WAL）+ 周期性真实磁盘 Checkpoint（每 5s 一次，核验磁盘 Checkpoint 体积达 **MB 级**）→ Sink 落盘最终状态快照；
   - 校验：50,000 Key 最终状态逐行排序 `diff -u = 0` & SHA-256 一致。
4. **D4 · 同一份真实 `javac` 编译 Java Flink 2.0.0 JAR 分布式对比**：
   - **D4a（标准算子下推 `rust_native`）**：真实 `javac` 编译 JAR，分别经 `bin/flink run` 与 `flink run`（`step_delay_ms = 0`）提交至 1 JM + 2 TM，对比吞吐、端到端耗时、RSS 及 `JvmOperatorWorkerMain = 0` 证明；
   - **D4b（自定义 Java 有状态 UDF `jvm_worker`）**：真实 `javac` 编译有状态 JAR，对比 Java Flink 原生执行 vs Rust-Flink 经进程外独立 JVM Worker + UDS 批量 IPC + Checkpoint 执行的真实吞吐、延迟、RSS（含 Worker）与 Checkpoint 耗时。

### 必采真实量化指标（每项至少 3 轮取中位/P99，全量写入原始日志）
- 集群冷启动耗时（JM+2 TM 至 `/overview` HTTP 200 且 `taskmanagers == 2`）
- 真实端到端吞吐（`records/s`）与跨 TM TCP Shuffle 字节吞吐（`MiB/s`）
- 真实作业/批次 P50 / P95 / P99 延迟（`ms`）
- 真实峰值 RSS（`/proc/<pid>/status` `VmHWM` 汇总：JM + TM1 + TM2 + Worker）
- 真实 Checkpoint 耗时（`ms`）与单次落盘体积（`MiB`）
- 输出 `diff -u` 与 `SHA-256` 一致性证明

---

## 三、Part B：真实分布式长稳压测方案（2 JM HA + 3 TM + RocksDB）

- **拓扑与护栏**：真实 **2 JM HA（Leader/Standby）+ 3 TM**（每 TM 2 Slots，共 6 Slots），统一配置内存上限（`JM=512m / TM=768m` 或按 `@RH共识与元数据` 落地配置档位实测验证护栏生效）。
- **真实稳态负载（严禁纯数值计数循环）**：
  - 持续 **15 分钟**（可配置）连续运行真实分布式流水线：**Source（真实字节 Payload 256B/条）→ 跨 3 TM TCP KeyBy Shuffle（真实序列化/反序列化）→ RocksDB 高频状态读写（20,000–50,000 活跃 Key）→ 下游带可控消费速率的 Sink（触发真实 Credit 背压）**；
  - 开启 **15s 周期 RocksDB Checkpoint**，核验每次落盘均为 **MB 级真实状态文件**（绝非 312B 空壳）且历史 Checkpoint 正常 GC 清理、不无限膨胀；
  - 稳态期间每 **10 秒**采样落盘 CSV：各进程（2 JM + 3 TM）`VmRSS` / `VmHWM`、打开 FD 数、线程数、跨 TM TCP 收发字节数、实时吞吐、P99 延迟、背压比例、Checkpoint 耗时与磁盘体积。
- **通过门禁（Pass Criteria）**：
  1. 全程 0 OOM、0 进程崩溃、0 未捕获异常；
  2. 所有 JM/TM `VmRSS` 严格受内存上限护栏稳控，稳态后段斜率收敛（无单调泄漏），FD 与线程数稳定；
  3. Checkpoint 成功率 100%，单次落盘体积为真实 MB 级且在合理区间内稳定、无异常膨胀；
  4. 真实跨 TM TCP 字节流量与 RocksDB 磁盘状态文件均有可复核日志与指标证据。

---

## 四、交付物清单（执行阶段落盘）
- 可复现脚本：`/workspace/rust-flink/tools/run_m18_apples_to_apples_bench.sh`
- 原始日志与采样 CSV：`/workspace/rust-flink/docs/reports/m18-evidence/logs/{track_bench_apples_to_apples.log,track_soak_real_distributed.csv}`
- 1440×900 可视化图表与终端证据 PNG：`/workspace/rust-flink/docs/reports/m18-evidence/screenshots/`
- 完整实测报告：`/workspace/rust-flink/docs/reports/m18-evidence/track_bench_apples_to_apples_report.md`
