# M3-Step1 基准实测

2026-12-27 · Linux x86_64 · rustc 1.85.1 · openjdk version "17.0.21.1" 2026-11-17

WordCount 使用同一份 50,000 行输入。三组结果逐词一致，共 18 个不同词，400,000 词次。

| 工作负载 | 实现 | 记录数 | 耗时 ms | 记录/s | P50 µs | P95 µs | P99 µs | Peak RSS MiB | 校验和 |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| WordCount | Rust HashMap | 400,000 | 26.780 | 14,936,613 | 128.969 | 182.922 | 190.586 | 2.59 | 400,000 |
| WordCount | Rust RocksDB embedded | 400,000 | 1,088.864 | 367,355 | 5,540.787 | 6,128.577 | 7,943.985 | 2.70 | 400,000 |
| WordCount | Java Flink 2.0.0 | 400,000 | 3,974.468 | 100,642 | — | — | — | 485.94 | 400,000 |
| KeyedState | Rust HashMap | 4,096 | 4.480 | 914,373 | 1.000 | 1.070 | 2.823 | 2.98 | 8,192 |
| KeyedState | Rust RocksDB embedded | 4,096 | 3,370.941 | 1,215 | 809.416 | 935.633 | 1,074.177 | 3.17 | 8,192 |

## 测量口径

- Rust release 单线程。WordCount 按词计吞吐，按 256 行微批计延迟，含读取、分词、批内预聚合和逐词合并到 ValueState。末批按实际行数计。
- KeyedState 轮询 128 个键，逐条累加 ValueState 并读改写 4 个 MapState 桶之一。延迟按单条计算。校验和为回读的总计与各桶计数之和。
- Rust 计时排除后端初始化、最终回读校验与 JSON 输出。分位数取最近秩。RocksDB embedded 使用仓库的纯 Rust 本地存储，每次更新同步落盘。
- Java 使用 JDK 17 和官方 WordCount.jar，BATCH 本地并行度 1。端到端耗时包含 CLI、JVM、MiniCluster 启停及文件读写。未采集批延迟，两侧耗时不能直接推算引擎加速比。
- 各组独立进程各运行一次。Peak RSS 取 Linux VmHWM，Rust 读取自身状态，Java 每 10 ms 采样 JVM。运行 `bash tools/run_m3_benchmark.sh` 可重新生成本表。
