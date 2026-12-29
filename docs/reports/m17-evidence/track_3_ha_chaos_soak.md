# M17 Phase 2 — Track 3 实测报告：2 JM 主备 HA + 3 TM + RocksDB + Chaos `kill -9` 故障演练 + 15 分钟连续高负载长稳压测

- **执行时间**：2026-12-29 15:58 – 16:16 CST（Asia/Shanghai, UTC+8）
- **构建产物**：`--release` 原生二进制（`/tmp/flink-m17-target/release/flink-jobmanager`、`/tmp/flink-m17-target/release/flink-taskmanager`，各 8.5 MiB）
- **工作区红线**：55/55 个 `Cargo.toml` / `Cargo.lock` `sha256sum -c` 全绿零改动，守住 51-crate 架构门禁。

---

## 一、环境与 2 JM HA + 3 TM 集群拓扑

| 节点角色 | 节点 ID | RPC / REST 监听地址 | Slots | 状态后端 / HA 配置 |
|---|---|---|---|---|
| **Active JM** | `jm-1` / `jm-active` | RPC `127.0.0.1:17123`（压测 `17223`）<br>REST `127.0.0.1:19081`（压测 `19181`） | — | `high-availability.type = "filesystem"`<br>`high-availability.lease-ttl-ms = 2000`<br>`state.backend.type = "rocksdb"` |
| **Standby JM** | `jm-2` / `jm-standby` | RPC `127.0.0.1:17124`（压测 `17224`）<br>REST `127.0.0.1:19082`（压测 `19182`） | — | 共享 `high-availability.storageDir` 与 `state.checkpoints.dir`，Standby 期间不抢占端口 |
| **TaskManager × 3** | `tm-1`, `tm-2`, `tm-3` | 动态 TCP RPC 端口 | 每节点 4 Slots（集群共 **12 Slots**） | `state.backend.type = "rocksdb"`，各自独立 `rocksdb.localdir`，自动监听 HA `leader.json` 切换并重连 |

启动命令示例：
```bash
/tmp/flink-m17-target/release/flink-jobmanager --serve <jm-config.toml>
/tmp/flink-m17-target/release/flink-taskmanager --serve <tm-config.toml>
```

---

## 二、3 项 Chaos `kill -9` 故障演练 + Savepoint 停启恢复实测结果

完整实测原始日志见：[`logs/track3_ha_chaos_soak.log`](logs/track3_ha_chaos_soak.log)

### 2.1 汇总结果表（全部 Exactly-Once 0 丢失、0 重复）

| 演练项 | 注入故障目标与 PID | 故障检测 / 接管耗时 | 恢复与隔离验证 | Exactly-Once 校验结果 |
|---|---|---|---|---|
| **Chaos ① Active JM `kill -9`** | `kill -9` Active `jm-1`（PID `199637`） | Standby `jm-2`（PID `199652`）**101.8 ms** 晋升新 Active；3×TM **304.6 ms** 全部重连注册 | 作业 `7bfda4b3...` 从持久化 `chk-2` 自动恢复并跑至 `FINISHED`（共完成 18 次 Checkpoint） | `[(162, 13041)×3]` → `[(1448, 1047628), (1447, 1046181), (1447, 1046181)]`，严格满足 `sum == n*(n-1)/2`，**0 丢失、0 重复** |
| **Chaos ② TaskManager `kill -9`** | `kill -9` `tm-1`（PID `199653`） | Active `jm-2` 在 **3,139.5 ms** 检测到心跳超时并剔除 `tm-1` | 任务自动重调度至剩余 `tm-2` / `tm-3`，从持久化 `chk-2` 恢复并跑至 `FINISHED`（共完成 19 次 Checkpoint） | `[(1480, 1094460), (1501, 1125750), (1501, 1125750), (1479, 1092981)]`，严格满足 `sum == n*(n-1)/2`，**0 丢失、0 重复** |
| **Chaos ③ 外部 JVM Worker `kill -9`** | `kill -9` `JvmOperatorWorkerMain`（PID `199873`） | 崩溃隔离 + 自动拉起新 Worker PID `[199925, 199957]` | Active `jm-2`（PID `199652`）及全部 3 个 Rust TM（PIDs `199817, 199654, 199655`）**100% 存活未崩溃**；从 Checkpoint 恢复跑完至 `FINISHED` | 跨 Subtask `ValueState` 核验：**`total_seen = 300/300`**、**`total_sum = 45,150/45,150`**，**0 丢失、0 重复** |
| **Savepoint 停启恢复** | 触发持久化 Savepoint 并停止原作业 `cc9c096d...` | 落盘 `savepoint-3-18f5aa85e0a67aa6-30be4-52/_metadata`（350 Bytes） | 从 Savepoint 路径提交新作业 `a11b14a7...`，REST `restored.is_savepoint = true`，跑至 `FINISHED` | 保存状态 `[(162, 13041)×2]` → 恢复续跑最终 Checkpoint `[(2465, 3036880), (2463, 3031953)]`，**100% 连续一致、0 丢失、0 重复** |

### 2.2 Chaos + Savepoint 真实终端过程截图（1440×900）

![Track 3 HA Chaos & Savepoint Terminal](screenshots/track3_ha_chaos_terminal.png)

---

## 三、15 分钟（900s）连续高负载稳态压测（Soak Test）

在干净的 **2 JM（Active + Standby HA）+ 3 TM（12 Slots 满载）+ RocksDB + 每 12 秒周期持久化 Checkpoint** 集群上，连续高吞吐运行 **900 秒**（`16:01:06 CST` → `16:16:06 CST`），每 15 秒采集 1 次真实 `/proc/<pid>` 与 REST Checkpoint 指标，共 **61 个真实采样点**。

原始采样 CSV：[`logs/track3_soak_metrics.csv`](logs/track3_soak_metrics.csv)

### 3.1 量化结论表

| 指标维度 | 实测数值 | 稳态判定 |
|---|---|---|
| **连续运行总时长 / 采样点数** | **900 秒（15 分钟）** / **61 个真实采样点**（每 15s 一次） | ✅ 满足 >= 900s、>= 60 点要求 |
| **15 分钟累计处理总记录数** | **14,233,320,675 条**（约 142.33 亿条） | ✅ 全程 12 Slots 高负载无中断 |
| **整体平均吞吐 / 中位稳态吞吐** | 平均 **15,814,796.9 records/s**（15.81M/s）；中位数 **12,865,273.1 records/s**（12.87M/s） | ✅ 持续高吞吐，无背压死锁 |
| **集群总 RSS（5 进程合计）首尾对比** | `t=0s`: **31.35 MiB** → `t=120s`: **31.71 MiB** → `t=900s`: **32.31 MiB**（全段增量 +0.96 MiB，稳态段增量 +0.60 MiB） | ✅ 极低内存占用，无内存泄漏 |
| **各进程终态 RSS（`t=900s`）** | JM Active `8.58 MiB`、JM Standby `4.88 MiB`、TM-1 `6.36 MiB`、TM-2 `6.27 MiB`、TM-3 `6.22 MiB` | ✅ 全集群稳态均衡 |
| **稳态段（120s–900s）RSS 线性斜率** | **+0.0514 MiB/min**（尾段 600s–900s 为 +0.0544 MiB/min，主要为 Checkpoint 历史记录元数据，总量 < 1 MiB） | ✅ 无持续内存泄漏 |
| **集群总打开文件描述符（FD）** | 全程恒定 **min = 115, max = 115**（0 波动） | ✅ 零 FD 泄漏 |
| **集群总 OS 线程数** | 全程恒定 **min = 13, max = 13**（0 波动） | ✅ 零线程泄漏 |
| **周期持久化 Checkpoint 完成情况** | 累计完成 **75 次**（0 失败），耗时均值 **0.64 ms**、P95 **1.0 ms**、P99 **5.6 ms**、Max **8.0 ms** | ✅ 无耗时膨胀或超时 |
| **Checkpoint 状态体积范围** | **312 – 372 Bytes**（稳态 372 B 无膨胀） | ✅ 无状态体积膨胀 |

### 3.2 15 分钟 RSS / FD / 线程数稳态趋势曲线（1440×900）

![Track 3 Soak RSS FD Threads](screenshots/track3_soak_rss_fd_threads.png)

### 3.3 15 分钟实时吞吐与 Checkpoint 耗时/体积趋势曲线（1440×900）

![Track 3 Soak Throughput & Checkpoint](screenshots/track3_soak_throughput_checkpoint.png)

---

## 四、演练中补齐的真实能力 / 修复清单与门禁结果

在启动 Track 3 实机演练盘点时，发现 `crates/flink-cluster` 尚未具备多 JM 文件系统 HA 主备自动接管、TaskManager Leader 切换自动重连，以及外部 JVM Worker `kill -9` 后从 Checkpoint 自动重启恢复能力。已严格在不改动任何 `Cargo.toml` / `Cargo.lock` 的前提下补齐以下生产级实现与回归测试：

1. **FileSystem HA 主备选举与作业自动恢复**（`crates/flink-cluster/src/ha.rs`、`lib.rs`、`standalone.rs`、`rest/job_submit_handler.rs`）：
   - 支持 `high-availability.type = "filesystem"`、`high-availability.storageDir`、`high-availability.lease-ttl-ms`、`state.backend.type = "rocksdb" | "forst"`、`state.checkpoints.dir`；
   - 实现基于原子租约与 Linux `/proc/<pid>` 存活检测的 Active/Standby 选主（实测接管耗时 **101.8 ms**）、运行中作业 `ha/jobs/<job_id>.json` 持久化与接管后自动从 `FsCompletedCheckpointStore` 恢复；
   - 实现 TaskManager HA 监听 `leader.json` 并在 Leader 切换后自动优雅重连注册（实测 3×TM 重连耗时 **304.6 ms**）。
2. **外部 JVM Worker 崩溃隔离与自动重启恢复**（`crates/flink-cluster/src/jvm_worker_execution.rs`、`pipeline.rs`、`checkpoint.rs`）：
   - 支持 `jvm.worker.max-restarts` / `m16.worker_max_restarts` / `FLINK_JVM_WORKER_MAX_RESTARTS`（默认 `0` 保持 M16 既有故障断言 100% 兼容）；
   - 开启自动重启后，当 `JvmOperatorWorkerMain` 被 `kill -9` 强杀时，隔离崩溃不拖垮 JM/TM，自动拉起全新 PID 的 JVM Worker 并从最近 Checkpoint 精确恢复全部算子与 `ValueState`，实现 Exactly-Once 续跑。
3. **新增回归测试**：
   - `ha::tests::*`（3 项单测）+ `tests/filesystem_ha.rs::sigkill_promotes_standby_and_restores_both_subtasks`
   - `jvm_worker_execution::tests::only_disconnects_use_the_job_wide_restart_budget`
   - `tests/jvm_worker_cluster.rs::worker_restarts_after_checkpoint_and_again_during_finish`
   - `tests/jvm_worker_cluster.rs::interrupted_barrier_retries_from_the_initial_savepoint`

### 门禁与停服清理核验
- `sha256sum -c /tmp/m17-track3-cargo.sha256`：**55/55 全绿**（零改动 `Cargo.toml` / `Cargo.lock`）
- `cargo fmt --all -- --check`：**通过（0 diff）**
- `cargo clippy --locked -p flink-cluster --all-targets -- -D warnings`：**通过（0 warnings）**
- `cargo test --locked -p flink-cluster`：**45/45 全绿**
- `cargo test --locked -p flink-architecture-tests`：**全绿**（守住 51-crate 与分层命名门禁）
- **停服与清理**：全部 JM / TM / JVM Worker 进程已停止（`ps -ef` 零残留），`/tmp/m17-data/track3/` 已彻底清空，`/tmp/flink-m17-target`（14G）完整保留供 Track 4/5 复用，根分区余量 **63 GiB**。
