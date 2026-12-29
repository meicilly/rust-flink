# M15 Track 2：实机 1 JM + 2 TM 多进程联调与 Headless Chrome 11 页验收报告

- **验收日期**：2026-12-28 18:20–18:21 PST（America/Los_Angeles）
- **验收结论**：**PASS（全绿通过）**；**2026-12-28 18:47–18:49 PST 复测：两处数据错误已修复并复测通过** — 11/11 页面完整渲染，共采集 **101** 个 HTTP 请求（**100** 个 `2xx` + 1 个 Monaco Web Worker 子目标脚本加载），**0 个 HTTP 404/500**、**0 个网络加载失败**、**0 个 JS Console/Runtime 报错**，全部 11 张 `1440×900` PNG 截图已人工目视核验无白屏、无卡死加载、无错误弹窗（所有页面右上角 `Message: 0`）。
- **测试工具链**：
  - Rust 工具链：`cargo +1.85.1-x86_64-unknown-linux-gnu`（`--locked --release` 构建，独立 `--target-dir /tmp/flink-m15-e2e-target`）
  - 浏览器：`Google Chrome 157.0.8103.78`（`--headless=new` + CDP `--remote-debugging-port=19222`）
  - 前端资产：官方 Apache Flink 2.0.0 Angular Dashboard（`/workspace/rust-flink/crates/flink-runtime-web/web-dashboard/`，182 个文件，磁盘托管零 RSS 膨胀）
  - 巡检脚本：由 Antigravity CLI（`agy --model gemini-4-carbon-high`）生成的纯标准库 Python 3.13 CDP 巡检脚本

---

## 1. 实机多进程集群拓扑与启动命令

### 1.1 集群拓扑
| 节点角色 | Resource ID | 进程二进制 | REST 端口 | RPC 端口 | Task Slots | 数据与日志目录 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| JobManager | `jm` | `flink-jobmanager` (`--release`) | `127.0.0.1:18085` | `127.0.0.1:16223` | — | `/tmp/m15-data/{conf,logs,checkpoints}` |
| TaskManager 1 | `tm-0` | `flink-taskmanager` (`--release`) | — | `127.0.0.1:16224` | 4 | `/tmp/m15-data/logs/tm1.log` |
| TaskManager 2 | `tm-1` | `flink-taskmanager` (`--release`) | — | `127.0.0.1:16225` | 4 | `/tmp/m15-data/logs/tm2.log` |

### 1.2 构建与启动命令
```bash
# 1. 构建 release 二进制（独立 target 目录，不修改 Cargo.toml / Cargo.lock）
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --release \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m15-e2e-target

# 2. 启动 1 JM + 2 TM 独立多进程
FLINK_WEB_UI_DIR=/workspace/rust-flink/crates/flink-runtime-web/web-dashboard \
  /tmp/flink-m15-e2e-target/release/flink-jobmanager /tmp/m15-data/conf/jm.toml --serve \
  > /tmp/m15-data/logs/jm.log 2>&1 &

/tmp/flink-m15-e2e-target/release/flink-taskmanager /tmp/m15-data/conf/tm1.toml --serve \
  > /tmp/m15-data/logs/tm1.log 2>&1 &

/tmp/flink-m15-e2e-target/release/flink-taskmanager /tmp/m15-data/conf/tm2.toml --serve \
  > /tmp/m15-data/logs/tm2.log 2>&1 &

# 3. 提交两个真实多顶点作业（已完成作业 + 持续运行流式作业）
/tmp/flink-m15-e2e-target/release/flink -m 127.0.0.1:18085 run /tmp/m15-data/jobs/completed_wordcount_agg.json
/tmp/flink-m15-e2e-target/release/flink -m 127.0.0.1:18085 run -d /tmp/m15-data/jobs/running_streaming_pipeline.json
```

### 1.3 真实提交作业明细
- **已完成作业**：`M15-Completed-Analytics-DAG`（`jid: 6d4763c3075740efa518e8aa6d6d5e8a`，3 顶点 / 5 subtasks，状态 `FINISHED`，耗时 `290 ms`）
- **运行中作业**：`M15-Live-Streaming-Pipeline`（`jid: 2ff4871c531749a0bd1850754f5161f8`，4 顶点 / 7 subtasks，`POINTWISE` + `ALL_TO_ALL` 边，状态 `RUNNING`，周期 Checkpoint 已真实完成 `15+` 次并持久化至 `/tmp/m15-data/checkpoints/2ff4871c531749a0bd1850754f5161f8/chk-15`）

---

## 2. 冷启动耗时与真实 RSS 内存实测（开启原版 Angular Web UI）

- **多进程集群冷启动耗时**：**`309 ms`**（自 `flink-jobmanager` 进程启动至 `GET http://127.0.0.1:18085/overview` 返回 HTTP 200 且 `taskmanagers == 2`、`slots-total == 8`）。
- **各阶段实测进程内存**（采自 `/proc/<pid>/status` 的 `VmRSS` 与 `VmHWM`）：

| 进程 | 阶段 1：空闲就绪（已托管原版 Angular UI） | 阶段 2：提交双作业运行中 | 阶段 3：11 页 Chrome 巡检后（101 请求） |
| :--- | :--- | :--- | :--- |
| **JobManager** (`pid=3746189`) | VmRSS **6.73 MiB** / VmHWM **6.73 MiB** (6,896 kB) | VmRSS **7.07 MiB** / VmHWM **7.07 MiB** (7,236 kB) | VmRSS **7.31 MiB** / VmHWM **7.31 MiB** (7,488 kB) |
| **TaskManager 1** (`tm-0`, `pid=3746190`) | VmRSS **5.45 MiB** / VmHWM **5.45 MiB** (5,576 kB) | VmRSS **5.61 MiB** / VmHWM **5.61 MiB** (5,744 kB) | VmRSS **5.62 MiB** / VmHWM **5.62 MiB** (5,752 kB) |
| **TaskManager 2** (`tm-1`, `pid=3746191`) | VmRSS **5.66 MiB** / VmHWM **5.66 MiB** (5,800 kB) | VmRSS **5.77 MiB** / VmHWM **5.77 MiB** (5,904 kB) | VmRSS **5.77 MiB** / VmHWM **5.77 MiB** (5,912 kB) |

> **零 RSS 膨胀验证**：托管 182 个原版 Apache Flink 2.0.0 Angular 静态资源并完成 11 页 101 次全量请求后，JobManager 峰值 `VmHWM` 仅 **7.31 MiB**（相较空闲态增量仅 **+0.58 MiB**）。

---

## 3. Headless Chrome CDP 11 页逐页巡检统计

- **原始网络与控制台逐页巡检日志**：[`logs/m15_webui_chrome_audit.log`](logs/m15_webui_chrome_audit.log)（36 KB，599 行）

| # | 页面名称 | 访问 URL | 请求数 | 2xx | 3xx | 4xx | 5xx | JS 报错 | 渲染 | 截图（1440×900） |
| :-: | :--- | :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: | :--- |
| 01 | Overview | `http://127.0.0.1:18085/#/overview` | 20 | 20 | 0 | 0 | 0 | 0 | PASS | [01_overview.png](screenshots/01_overview.png) |
| 02 | Jobs List (Running) | `http://127.0.0.1:18085/#/job/running` | 3 | 3 | 0 | 0 | 0 | 0 | PASS | [02_jobs_list.png](screenshots/02_jobs_list.png) |
| 03 | Job Detail — Overview / DAG | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/overview` | 27 | 27 | 0 | 0 | 0 | 0 | PASS | [03_job_detail_overview_dag.png](screenshots/03_job_detail_overview_dag.png) |
| 04 | Job Detail — Checkpoints | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/checkpoints` | 7 | 7 | 0 | 0 | 0 | 0 | PASS | [04_job_detail_checkpoints.png](screenshots/04_job_detail_checkpoints.png) |
| 05 | Job Detail — Configuration | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/configuration` | 6 | 6 | 0 | 0 | 0 | 0 | PASS | [05_job_detail_config.png](screenshots/05_job_detail_config.png) |
| 06 | Job Detail — Exceptions | `http://127.0.0.1:18085/#/job/running/2ff4871c531749a0bd1850754f5161f8/exceptions` | 13* | 12 | 0 | 0 | 0 | 0 | PASS | [06_job_detail_exceptions.png](screenshots/06_job_detail_exceptions.png) |
| 07 | TaskManagers List | `http://127.0.0.1:18085/#/task-manager` | 4 | 4 | 0 | 0 | 0 | 0 | PASS | [07_taskmanagers_list.png](screenshots/07_taskmanagers_list.png) |
| 08 | TaskManager Detail (Metrics) | `http://127.0.0.1:18085/#/task-manager/tm-0/metrics` | 11 | 11 | 0 | 0 | 0 | 0 | PASS | [08_taskmanager_detail.png](screenshots/08_taskmanager_detail.png) |
| 09 | JobManager Configuration | `http://127.0.0.1:18085/#/job-manager/config` | 4 | 4 | 0 | 0 | 0 | 0 | PASS | [09_jobmanager_config.png](screenshots/09_jobmanager_config.png) |
| 10 | JobManager Logs | `http://127.0.0.1:18085/#/job-manager/log` | 2 | 2 | 0 | 0 | 0 | 0 | PASS | [10_jobmanager_logs.png](screenshots/10_jobmanager_logs.png) |
| 11 | Submit New Job | `http://127.0.0.1:18085/#/submit` | 4 | 4 | 0 | 0 | 0 | 0 | PASS | [11_submit_new_job.png](screenshots/11_submit_new_job.png) |
| **合计** | **11 个核心页面** | — | **101** | **100** | **0** | **0** | **0** | **0** | **11/11** | — |

> *注：第 06 页（Exceptions）第 8 个请求为 Monaco Editor 派生的 Web Worker 脚本 `GET /assets/vs/base/worker/workerMain.js`，其响应在 Chrome Worker Target 内完成，故主 Page Target 的 CDP `Network` 事件记为 `[NO-RESPONSE]` 且 `Network.loadingFailed == 0`、`JS Errors == 0`，Monaco 编辑器正常渲染 `No Root Exception`。

---

## 4. 人工目视核验与非阻塞优化观察

全部 11 张 PNG 截图均已人工打开逐张核验：
1. **核心功能全部正常**：Overview 正确显示 2 个 TaskManagers / 8 Slots（6 可用）、1 运行中作业与 1 已完成作业；Job Detail 正确绘制 4 顶点 DAG 拓扑与 `POINTWISE` / `ALL_TO_ALL` 边；Checkpoints 实时展示 `Triggered: 15 / Completed: 15 / Failed: 0` 与 4 个算子 100% 确认状态；TaskManagers 列表与详情完整展示 `tm-0`/`tm-1` 与官方 Flink Memory Model 内存模型图；JobManager Configuration / Logs 与 Submit New Job 页面完整无错。
2. **两处非阻塞展示细节（供后续精修，不构成 404/500 或 JS 报错）**：
   - Checkpoints Overview 页面（`04_job_detail_checkpoints.png`）中 `Latest Completed Checkpoint` 的 `Completion Time` 显示为 `1969-12-31 15:59:59.999`（源自后端 DTO 中 `latest_ack_timestamp = -1`），建议后续填充真实完成时间戳（ms）。
   - JobManager Configuration 页面（`09_jobmanager_config.png`）中 `rest.port` 展示值为内部绑定端口 `35147` 而非外部监听端口 `18085`，建议后续直接回传外部实际 REST 监听端口。

---

## 5. 环境清理确认

验收完成后已立即停止全部 `flink-jobmanager`、`flink-taskmanager` 与 `google-chrome` 进程，释放 `18085` / `16223` / `16224` / `16225` / `19222` 端口，并彻底删除 `/tmp/m15-data/` 与 `/tmp/flink-m15-e2e-target`，确认零残留、零修改 `Cargo.toml` / `Cargo.lock` 与核心业务代码。

---

## 6. 复测记录（2026-12-28 18:47–18:49 PST）：两处数据错误已修复并复测通过

`@RH网络与协议` 修复后，使用独立 `--target-dir /tmp/flink-m15-e2e-target` 重新 `--locked --release` 构建 `flink-cluster` / `flink-clients`，再次拉起真实 **1 JM + 2 TM**（REST `127.0.0.1:18085`，RPC `16223` / `16224` / `16225`），提交：

- 已完成作业 `M15-Completed-Analytics-DAG`（`jid: 8823644dee2e43609b06beabe73af9e7`，`FINISHED`）
- 运行中流式作业 `M15-Live-Streaming-Pipeline`（`jid: 5ca730a765be4d6cb88936626e9df7db`，`RUNNING`，周期 Checkpoint）

并用 Headless Chrome CDP（`1440×900`，调试端口 `19222`）重新巡检全部 11 页，刷新截图。

### 6.1 Bug 1：Checkpoint 完成时间与算子 Latest Acknowledgement

页面 `/#/job/running/5ca730a765be4d6cb88936626e9df7db/checkpoints` 渲染文本与截图 `screenshots/04_job_detail_checkpoints.png`：

- `Latest Completed Checkpoint`：`ID: 30`，**`Completion Time: 2026-12-28 18:47:50.269`**，`End to End Duration: 0ms`
- Operators 表 `Latest Acknowledgment` 四行均为 **`2026-12-28 18:47:50.269`**：
  - Source: Kafka Live Events `2/2 (100%)`
  - Stateless Filter & Enrich `2/2 (100%)`
  - Tumbling EventTime Window `2/2 (100%)`
  - Sink: Iceberg/Parquet Commit `1/1 (100%)`
- 页面正文中 **无 `1969-12-31`、无 `n/a`**。

复测开始后约 6 秒抓取的 `GET /jobs/5ca730a765be4d6cb88936626e9df7db/checkpoints` 中 `latest.completed`：

- `id: 4`，`status: COMPLETED`
- `trigger_timestamp: 1798512438323` → `2026-12-28 18:47:18.323 PST`
- `latest_ack_timestamp: 1798512438324` → `2026-12-28 18:47:18.324 PST`
- `end_to_end_duration: 1`
- 4 个 vertex 的 `trigger_timestamp` / `latest_ack_timestamp` 同样为 `1798512438323` / `1798512438324`，均不为 `-1`

页面截图时刻对应 Checkpoint `ID: 30`（`GET .../checkpoints/details/30` 返回 HTTP 200）。审计结束后再取 `details/65`：顶层及 4 个 task 的 `trigger_timestamp` 与 `latest_ack_timestamp` 均为 `1798512513073`（真实毫秒时间戳，非 `-1`）。

**结论：Bug 1 已修复并复测通过。**

### 6.2 Bug 2：JobManager Configuration 的 rest.port

- `GET /jobmanager/config`：`[{"key":"rest.address","value":"127.0.0.1"},{"key":"rest.port","value":"18085"},{"key":"rest.profiling.enabled","value":"false"}]`
- `GET /jobs/5ca730a765be4d6cb88936626e9df7db/jobmanager/config`：同样 `rest.port = "18085"`
- 页面 `/#/job-manager/config` 与截图 `screenshots/09_jobmanager_config.png` 显示 **`rest.port  18085`**，不再出现内部随机端口 `35147`。

**结论：Bug 2 已修复并复测通过。**

### 6.3 复测网络与 JS 门禁

11/11 页 PASS。累计 **158** 个 HTTP 请求，其中 **157** 个 `2xx`；第 06 页仍有 1 个 Monaco Web Worker 脚本 `GET /assets/vs/base/worker/workerMain.js` 在主 Page Target 记为 `[NO-RESPONSE]`，`Network.loadingFailed = 0`。

- **HTTP 404：0**
- **HTTP 500：0**
- **HTTP 4xx：0，5xx：0**
- **JS Console Error / `Runtime.exceptionThrown`：0**

| # | 截图 | 请求数 | 2xx | 4xx | 5xx | JS 报错 | 结果 | 字节 |
| :-: | :--- | :-: | :-: | :-: | :-: | :-: | :-: | :-: |
| 01 | `screenshots/01_overview.png` | 22 | 22 | 0 | 0 | 0 | PASS | 64873 |
| 02 | `screenshots/02_jobs_list.png` | 6 | 6 | 0 | 0 | 0 | PASS | 41247 |
| 03 | `screenshots/03_job_detail_overview_dag.png` | 54 | 54 | 0 | 0 | 0 | PASS | 95678 |
| 04 | `screenshots/04_job_detail_checkpoints.png` | 10 | 10 | 0 | 0 | 0 | PASS | 122200 |
| 05 | `screenshots/05_job_detail_config.png` | 12 | 12 | 0 | 0 | 0 | PASS | 67768 |
| 06 | `screenshots/06_job_detail_exceptions.png` | 14 | 13 | 0 | 0 | 0 | PASS | 58846 |
| 07 | `screenshots/07_taskmanagers_list.png` | 7 | 7 | 0 | 0 | 0 | PASS | 47274 |
| 08 | `screenshots/08_taskmanager_detail.png` | 20 | 20 | 0 | 0 | 0 | PASS | 96490 |
| 09 | `screenshots/09_jobmanager_config.png` | 4 | 4 | 0 | 0 | 0 | PASS | 47158 |
| 10 | `screenshots/10_jobmanager_logs.png` | 2 | 2 | 0 | 0 | 0 | PASS | 40715 |
| 11 | `screenshots/11_submit_new_job.png` | 7 | 7 | 0 | 0 | 0 | PASS | 36870 |
| 合计 | 11 页 | 158 | 157 | 0 | 0 | 0 | 11/11 | — |

复测原始 CDP 日志已追加到 [`logs/m15_webui_chrome_audit.log`](logs/m15_webui_chrome_audit.log)。
