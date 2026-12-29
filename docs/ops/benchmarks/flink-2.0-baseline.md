# 与 Apache Flink 2.0.0 的性能基准

## 概述

本页记录 M3-Step1 的[基准实测结果](../../../tools/m3_baseline_report.md)。WordCount 使用相同的输入，比较 Rust-Flink HashMap、Rust-Flink RocksDB embedded 和 Java 版 Apache Flink 2.0.0 的词频结果与资源消耗。KeyedState 比较两个 Rust-Flink 状态后端处理逐条更新时的吞吐量和延迟。

> **适用范围**　各组在独立进程中各运行一次。Rust 侧测量单线程处理循环，Java 侧测量作业的端到端耗时。两侧耗时不能直接推算引擎加速比。

## 测试环境与方法

2026-12-27 · Linux x86_64 · rustc 1.85.1 · openjdk version "17.0.21.1" 2026-11-17

Rust-Flink 使用 release 构建，单线程运行。[基准程序](../../../crates/flink-it/examples/m3_bench.rs)通过[同一套工作负载](../../../crates/flink-it/examples/m3/mod.rs)访问两种[状态后端](../state/state_backends.md)。RocksDB embedded 使用仓库的纯 Rust 本地存储，每次更新同步落盘。Java 使用 JDK 17 和官方 `WordCount.jar`，采用 `BATCH` 模式在本地运行，并行度为 1。

### WordCount

WordCount 使用同一份 50,000 行输入。三组结果逐词一致，共 18 个不同词，400,000 词次。

Rust 侧先读取并切分文本，在微批内汇总词频，再按词将本批增量合并到 `ValueState`。吞吐量按词次计算。每个延迟样本覆盖一个 256 行微批的读取、分词、预聚合和状态更新。末批按实际行数计。计时结束后，程序回读每个词的最终计数，脚本将两组词频分别与 Java 输出逐词核对。

### KeyedState

程序轮询 128 个键，共处理 4,096 条记录。每处理一条记录，程序就将当前键的 `ValueState` 计数加 1，再从 4 个 `MapState` 桶中选取一个，读取其计数并加 1 后写回。延迟按单条记录计算。校验和为回读的总计与各桶计数之和。此工作负载没有 Java 对照行。

## 测量结果

表中“记录/s”表示吞吐量。WordCount 的一条记录是一个词次，KeyedState 的一条记录是一次上述状态更新。延迟分位数的单位为微秒，Peak RSS 表示进程的峰值常驻内存。

| 工作负载 | 实现 | 记录数 | 耗时 ms | 记录/s | P50 µs | P95 µs | P99 µs | Peak RSS MiB | 校验和 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| WordCount | Rust HashMap | 400,000 | 26.780 | 14,936,613 | 128.969 | 182.922 | 190.586 | 2.59 | 400,000 |
| WordCount | Rust RocksDB embedded | 400,000 | 1,088.864 | 367,355 | 5,540.787 | 6,128.577 | 7,943.985 | 2.70 | 400,000 |
| WordCount | Java Flink 2.0.0 | 400,000 | 3,974.468 | 100,642 | — | — | — | 485.94 | 400,000 |
| KeyedState | Rust HashMap | 4,096 | 4.480 | 914,373 | 1.000 | 1.070 | 2.823 | 2.98 | 8,192 |
| KeyedState | Rust RocksDB embedded | 4,096 | 3,370.941 | 1,215 | 809.416 | 935.633 | 1,074.177 | 3.17 | 8,192 |

### 如何解读结果

- **计时范围**　Rust 侧不计入后端初始化、最终回读校验和 JSON 输出。Java 端到端耗时包含 CLI、JVM、MiniCluster 启停及文件读写。
- **延迟分位数**　Rust 侧按最近秩法计算 P50、P95 和 P99。WordCount 的微批延迟与 KeyedState 的单条延迟对应不同的处理单位。Java 未采集微批延迟，表中以“—”表示。
- **内存**　Peak RSS 取自 Linux 的 `VmHWM`。Rust 进程读取自身的 `/proc/self/status`，脚本每 10 ms 采样一次 Java 虚拟机进程的 `VmHWM`。

## 复现基准

在 Linux 上准备好 Rust、Cargo 和 Python 3。[环境脚本](../../../tools/env.sh)将 `JAVA_HOME` 和 `FLINK_HOME` 分别指向仓库中的 `tools/jdk` 和 `tools/flink-2.0.0`。运行前请确认可以访问 JDK 17、Apache Flink 2.0.0 及其 `examples/streaming/WordCount.jar`。

在仓库根目录执行以下命令。

```bash
bash tools/run_m3_benchmark.sh
```

[基准脚本](../../../tools/run_m3_benchmark.sh)检查 Java 和 Flink 版本，构建 `m3_bench`，生成输入并分别运行各组测试。词频和校验和检查通过后，脚本会**重新生成并覆盖** `tools/m3_baseline_report.md`，同时将报告打印到标准输出。

有关输入生成、计时与校验的实现，请参阅[测量代码](../../../crates/flink-it/src/bench.rs)和[基准冒烟测试](../../../crates/flink-it/tests/m3_bench_smoke.rs)。
