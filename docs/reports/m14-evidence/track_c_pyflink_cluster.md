# M14 真实环境联调证据报告 — Track C（PyFlink Python 3 Worker + Rust-Flink 多节点 Standalone 集群）

- **执行时间**：2026-12-28 06:29 – 06:49 PST（America/Los_Angeles）
- **负责角色**：RH共识与元数据
- **工作目录**：`/workspace/rust-flink`
- **独立 Target 目录**：`/tmp/flink-m14-core-target`
- **临时运行/快照/日志目录**：`/tmp/m14-data/cluster_pyflink/`（单项测完即停服并清空）

---

## 1. 真实环境与最小资源配置

| 项目 | 实测值 |
| --- | --- |
| Python 解释器 | `/usr/bin/python3` — **Python 3.13.5**（`numpy 2.5.5`、`json`、`socket`、`struct`、`pickle`；未安装 `pyarrow`/`cloudpickle`，Arrow IPC 走纯 Rust + 纯 Python 零三方依赖通道） |
| Rust 工具链 | `cargo 1.85.1 (d73d2caf9 2024-12-31)` / `rustc 1.85.1 (4eb161250 2025-03-15)` |
| 预留端口 | Standalone 集群：JM REST `18081`、JM RPC `16123`、TM1 RPC `16124`、TM2 RPC `16125`；PyFlink IPC：`19300..19310`（实测前后全部空闲） |
| PyFlink 最小资源参数 | `--test-threads=1`、`min_workers=1`、`max_workers=1`（池默认）、`TMPDIR=/tmp/m14-data/cluster_pyflink/pyflink` |
| Standalone 集群最小资源参数 | 每进程单线程（`tokio::runtime::Builder::new_current_thread()`）、每个 TM `taskmanager.numberOfTaskSlots = 1`（2×TM 共 2 slots）、`heartbeat.interval = 250ms`、`heartbeat.timeout = 2000ms` |

---

## 2. 真实 PyFlink Python 3 Worker 跨进程联调

### 2.1 实测命令
```bash
TMPDIR=/tmp/m14-data/cluster_pyflink/pyflink \
CARGO_TARGET_DIR=/tmp/flink-m14-core-target \
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test --locked -p flink-python -- \
  --test-threads=1 \
  tests::process tests::worker_pool tests::bindings tests::vectorized
```

### 2.2 覆盖场景与实测结果
- **结果**：**40/40 passed，0 failed，0 ignored**（耗时 4.44s；全量 `flink-python` 为 96/96 单测 + 2/2 doctest 全绿）。
- **核心验证项**：
  1. **跨进程 UDF / UDTF / UDAF 与全类型序列化往返**：标量 UDF（含 null、changelog、大二进制分帧、Exact Decimal、无 import 序列化函数）、表函数 UDTF（generator/list/tuple/iterator 多行展开）、聚合函数 UDAF（`retract` / `merge` / 跨进程状态 Checkpoint 与 Restore / 全局不可变状态）。
  2. **Python DataStream & Table 绑定 + Arrow IPC 批量执行**：`DataStream`（`map` / `flat_map` / `key_by` / `filter` / `process` 保持分区与 changelog 顺序）、`Table`（`select` 向量化列投影、`group_by` 回撤更新、零 `pyarrow`/`pandas` 依赖下 4,097 行单次 Arrow IPC 批处理往返）。
  3. **Worker 进程池复用与 `kill -9` 崩溃自愈**：单 PID 复用执行多批次标量/表/聚合调用；`SIGKILL` 杀掉空闲或调用中 Worker 后自动检测、回收僵尸进程（验证 `/proc/<pid>` 消失）、重启新 PID 并完整重放 bundle 不丢不重。
- **单项清理结果**：测完立刻核验 `ps -ef` 无任何残留 Python Worker 进程，并立即 `rm -rf /tmp/m14-data/cluster_pyflink/pyflink`。

### 2.3 原始日志与过程截图
- 原始终端日志：[track_c_pyflink_worker.log](track_c_pyflink_worker.log)（4.8 KB）
- 终端过程截图：

![PyFlink Python 3 Worker 跨进程联调终端截图](screenshots/track_c_pyflink_worker_terminal.png)

---

## 3. 真实多节点 Rust-Flink Standalone 集群实测（1×JM + 2×TM）

### 3.1 真实进程启动命令（最小资源配置）
```bash
/tmp/flink-m14-core-target/debug/flink-jobmanager /tmp/m14-data/cluster_pyflink/jm.toml --serve --rest-addr 127.0.0.1:18081 &
/tmp/flink-m14-core-target/debug/flink-taskmanager /tmp/m14-data/cluster_pyflink/tm1.toml --serve &
/tmp/flink-m14-core-target/debug/flink-taskmanager /tmp/m14-data/cluster_pyflink/tm2.toml --serve &
```
- 实测进程 PID：`JM PID=3361810`、`TM1 (tm-1) PID=3361817`、`TM2 (tm-2) PID=3361818`。

### 3.2 集群注册、作业提交与 Web UI 实测
1. **集群就绪核验**：
   - `GET /overview`：`{"taskmanagers":2,"slots-total":2,"slots-available":2,"jobs-running":0,"jobs-finished":0,"jobs-cancelled":0,"jobs-failed":0,"flink-version":"0.1.0"}`
   - `GET /taskmanagers`：`{"taskmanagers":[{"id":"tm-1"},{"id":"tm-2"}]}`（修复 Bug 后正确返回真实注册的 `ResourceID`）
2. **REST 作业提交（`POST /jobs`）**：
   - 提交 `m14-track-c-live-job`（`parallelism=1`，周期 Checkpoint `interval_ms=800`，`target_count=10000`，`step_delay_ms=20`）
   - 返回：`{"job_id":"cf112649ebca416ab088dbe1fef21190","status":"RUNNING"}`
3. **实时 Web UI 截图**（集群 1×JM + 2×TM 运行且作业处于 `RUNNING` 时通过 `google-chrome --headless=new` 截取 `http://127.0.0.1:18081`）：

![Rust-Flink Web UI 集群与作业概览](screenshots/track_c_rust_flink_webui_overview.png)

### 3.3 真实 Checkpoint 与 Savepoint 落盘核验
- 触发 Savepoint：`POST /jobs/cf112649ebca416ab088dbe1fef21190/savepoints`（`target-directory=/tmp/m14-data/cluster_pyflink/savepoints`，`cancel-job=false`）
- 返回：`{"request-id":"b770dc9ed9d14ad8a27a8d26b1521927","checkpoint-id":4,"location":"/tmp/m14-data/cluster_pyflink/savepoints/savepoint-4-18f572475d670d2f-334c12-6","status":"COMPLETED"}`
- 实测磁盘落盘文件清单（`find ... -exec ls -lh {} +`）：
  - `/tmp/m14-data/cluster_pyflink/checkpoints/cf112649ebca416ab088dbe1fef21190/_index`（48 B）
  - `/tmp/m14-data/cluster_pyflink/checkpoints/cf112649ebca416ab088dbe1fef21190/chk-2/_metadata`（309 B）
  - `/tmp/m14-data/cluster_pyflink/checkpoints/cf112649ebca416ab088dbe1fef21190/chk-3/_metadata`（310 B）
  - `/tmp/m14-data/cluster_pyflink/savepoints/savepoint-4-18f572475d670d2f-334c12-6/_metadata`（307 B）

### 3.4 真实 `kill -9` 杀 TM 故障检测、自动恢复与 Savepoint 恢复
1. **故障注入**：执行 `kill -9 3361817`（强杀运行作业的 `tm-1`）。
2. **心跳超时检测与自动故障恢复**：
   - JM 日志捕获 `RPC peer disconnected`，2000ms 心跳超时后剔除 `tm-1` 并自动将作业从 Checkpoint 恢复至存活节点 `tm-2`。
   - `GET /overview`：`{"taskmanagers":1,"slots-total":1,"slots-available":0,"jobs-running":1,...}`
   - `GET /taskmanagers`：`{"taskmanagers":[{"id":"tm-2"}]}`
   - `GET /taskmanagers/tm-2/log`：`1798469280302 TaskManager tm-2 registered, 0 of 1 slots free`
   - `GET /jobs/cf112649ebca416ab088dbe1fef21190/checkpoints`：显示 `"restored":1`，且在 `tm-2` 上继续完成新 Checkpoint `chk-8`。
3. **Savepoint 恢复作业验证**：
   - 取消 Job 1（`PATCH /jobs/cf112649ebca416ab088dbe1fef21190?mode=cancel`）后，在存活节点 `tm-2` 上以 `restore_savepoint_path` 提交 Job 2（`m14-track-c-restored-job`，`2ecf3d4aecbc4de3a348d78ecbd53ce5`），实测正常恢复并运行至 `FINISHED`（耗时 2355ms，`jobs-finished: 1`，`jobs-failed: 0`）。

### 3.5 原始日志与故障恢复终端截图
- 原始终端日志：[track_c_rust_flink_failover.log](track_c_rust_flink_failover.log)（7.0 KB）
- 故障恢复终端截图：

![Rust-Flink Standalone 集群 Savepoint 与 kill -9 故障恢复终端截图](screenshots/track_c_rust_flink_failover_terminal.png)

---

## 4. 发现的真实 Bug 与修复清单

### 4.1 集群 REST `GET /taskmanagers` 与 `/taskmanagers/:id/log` 丢失真实 ResourceID（已修复）
- **实测现象**：在真实 Standalone 集群注册 `tm-1`、`tm-2` 后，`GET /taskmanagers` 错误返回合成 ID `[{"id":"tm-0"},{"id":"tm-1"}]`；执行 `kill -9` 杀掉 `tm-1` 后，`GET /taskmanagers` 仍错误返回 `[{"id":"tm-0"}]` 而非存活节点 `[{"id":"tm-2"}]`。
- **根因**：`crates/flink-runtime-web/src/server.rs` 的 `taskmanagers()` 通过 `(backend as &dyn Any).downcast_ref::<DistributedBackend>()` 获取真实 ID，而 `flink-cluster` 将 `DistributedBackend` 封装在 `JobSubmitHandler`（实现了 `WebMonitorBackend`）内部，导致 `Any` 向下转型在真实 Standalone JobManager 上永远返回 `None` 并退化为合成索引 `tm-{index}`。
- **修改文件**：
  1. `crates/flink-runtime-web/src/backend.rs`：在 `WebMonitorBackend` trait 新增默认方法 `taskmanager_ids(&self) -> impl Future<Output = Result<Option<Vec<String>>>> + Send`（默认 `Ok(None)`）。
  2. `crates/flink-runtime-web/src/backend/distributed.rs`：在 `DistributedBackend` 实现 `WebMonitorBackend::taskmanager_ids`，返回真实的已注册 TaskManager `ResourceID` 列表。
  3. `crates/flink-runtime-web/src/server.rs`：`taskmanagers()` 改为直接调用 `backend.taskmanager_ids().await?`，仅在返回 `None` 时回退合成 ID，移除脆弱的 `Any` 向下转型。
  4. `crates/flink-cluster/src/rest/job_submit_handler.rs`：转发 `WebMonitorBackend::taskmanager_ids` 与 `WebMonitorBackend::taskmanager_log` 至底层 `self.monitor`。
  5. `crates/flink-cluster/src/rest/tests.rs`：新增回归测试 `rest::tests::taskmanagers_endpoint_returns_registered_resource_ids`（验证单 TM 与多 TM `tm-alpha`/`tm-beta` 注册后 `GET /taskmanagers` 均返回真实 `ResourceID`）。

### 4.2 PyFlink Python 3 Worker
- 本轮真实 Python 3.13.5 跨进程实测（40/40 用例覆盖 UDF/UDTF/UDAF、DataStream/Table、Arrow IPC、进程池复用及 `kill -9` 崩溃自愈）均一次通过，未发现新 Bug。

---

## 5. 全量门禁复核与清理确认

| 门禁 / 核验项 | 执行命令 / 方式 | 实测结果 |
| --- | --- | --- |
| `Cargo.toml` / `Cargo.lock` 零改动 | `sha256sum -c /tmp/m14-track-c-cargo.sha256` | **55/55 OK**（exit 0） |
| 代码格式门禁 | `cargo +1.85.1 fmt --all -- --check` | **0 差异**（exit 0） |
| Clippy 门禁 | `cargo +1.85.1 clippy --locked -p flink-python -p flink-runtime-web -p flink-cluster --all-targets -- -D warnings` | **0 警告**（exit 0） |
| 单元测试与集成测试 | `cargo +1.85.1 test --locked -p flink-python -p flink-runtime-web -p flink-cluster -- --test-threads=2` | **136/136 passed，0 failed，0 ignored**（`flink-cluster` 16 unit + 2 IT，`flink-python` 96 unit + 2 doc，`flink-runtime-web` 20 unit） |
| 截图与原始日志落盘 | `file` + `ls -lh` | 3 张 `1440x900` PNG（73K / 276K / 250K）+ 2 份原始 `.log`（4.8K / 7.0K）全部非空 |
| 进程 / 端口 / 临时目录清理 | `ps -ef` + `ss -tlnp` + `ls /tmp/m14-data/cluster_pyflink` | **0 残留进程**，预留端口全部释放，`/tmp/m14-data/cluster_pyflink` 已清空 |
