# M16 Track 3：真实 Java Flink 2.0.0 双 JAR 编译 + 1 JM + 2 TM + CLI `flink run` + 原版 Web UI 端到端验收报告

- **验收日期**：2026-12-28 20:45–20:51 PST（America/Los_Angeles）
- **验收结论**：**PASS（全绿通过）** — 两份真实 JDK 17 `javac` + `jar` 编译的 Java Flink 2.0.0 用户 JAR 均在真实 1 JM + 2 TM Standalone 多进程集群上通过 CLI `flink run` 与官方 Apache Flink 2.0.0 Angular Web UI 全链路实测：
  - **JAR ①（`rust_native` 下推）**：分类 100% 为 `m16.execution_mode = "rust_native"`，CLI 与 Web UI 均顺利 `FINISHED`，运行全程 **0 个 `JvmOperatorWorkerMain` 进程启动**（零额外 JVM 内存）；
  - **JAR ②（`jvm_worker` 进程外独立 JVM Worker + 状态 + Checkpoint）**：分类为 `m16.execution_mode = "jvm_worker"`，实机在 2 TM 上拉起 2 个独立 `JvmOperatorWorkerMain` 进程经 Unix Domain Socket（UDS）通信，**400/400 条 keyed `ValueState` 状态累加输出 100% 精确一致**，CLI 与 Web UI 均完成 2 次真实 Checkpoint/Savepoint 落盘（真实 `2026-12-28` 毫秒时间戳），作业结束后 Worker 进程与 UDS Socket 均彻底回收（残留 0）；
  - **负例验证（损坏 `.jar`）**：REST `POST /jars/upload` 返回 **HTTP 400**，CLI `flink run` 返回退出码 `1` 与清晰 `ZipException` 报错，集群 `GET /overview` 保持 **HTTP 200** 健康（`taskmanagers=2`、`slots-available=8/8`）；
  - **Headless Chrome CDP 逐页巡检**：6 个 Web UI 交互页面累计 **55 个 HTTP 请求**，**0 个 HTTP 4xx/5xx**、**0 个网络加载失败**、**0 个 JS Console Error**、**0 个 Runtime Exception**；全部 **7 张 `1440×900` PNG 截图**已逐张目视核验清晰完整、无白屏无报错弹窗（`Message: 0`）。

---

## 1. 测试环境、工具链与构建命令

- **Rust 工具链**：`cargo +1.85.1-x86_64-unknown-linux-gnu`（`--locked --release`，统一复用 `--target-dir /tmp/flink-m16-target`，未修改任何 `Cargo.toml` / `Cargo.lock` 或业务源码）
- **JDK 与 Flink 库**：`/workspace/rust-flink/tools/jdk/bin/javac`（`javac 17.0.21.1`）、`/workspace/rust-flink/tools/flink-2.0.0/lib/*.jar`、`/workspace/rust-flink/tools/flink-jvm-bridge/flink-jvm-bridge.jar`
- **浏览器**：`/usr/bin/google-chrome`（`--headless=new --window-size=1440,900 --remote-debugging-port=19223`）
- **前端资产**：官方 Apache Flink 2.0.0 Angular Dashboard（`/workspace/rust-flink/crates/flink-runtime-web/web-dashboard/`）

### 1.1 构建与集群启动命令
```bash
# 1. 复用 /tmp/flink-m16-target 构建 release 二进制
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --release \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m16-target

# 2. 启动 1 JM + 2 TM 独立多进程集群（REST 127.0.0.1:18086，RPC 16323..16325）
export JAVA_HOME=/workspace/rust-flink/tools/jdk
export FLINK_JAVA_HOME=/workspace/rust-flink/tools/jdk
export FLINK_WEB_UI_DIR=/workspace/rust-flink/crates/flink-runtime-web/web-dashboard

/tmp/flink-m16-target/release/flink-jobmanager /tmp/m16-data/conf/jm.toml --serve &
/tmp/flink-m16-target/release/flink-taskmanager /tmp/m16-data/conf/tm1.toml --serve &
/tmp/flink-m16-target/release/flink-taskmanager /tmp/m16-data/conf/tm2.toml --serve &
```
- **集群冷启动耗时**：**`123 ms`**（`GET /overview` 返回 `taskmanagers: 2, slots-total: 8, slots-available: 8`）。

---

## 2. 双 Java Flink 2.0.0 用户 JAR 编译与解析分类

### 2.1 `javac` + `jar` 编译命令
```bash
JDK=/workspace/rust-flink/tools/jdk/bin
FLINK_LIB="/workspace/rust-flink/tools/flink-2.0.0/lib/*"

# JAR ①（标准内置 Source + Sink -> rust_native 原生下推）
"$JDK/javac" --release 17 -encoding UTF-8 -cp "$FLINK_LIB" \
  -d /tmp/m16-data/jars/classes_native /tmp/m16-data/jars/src_native/NativePushdownJob.java
"$JDK/jar" cfe /tmp/m16-data/jars/m16_native_pushdown.jar \
  org.rustflink.m16.NativePushdownJob -C /tmp/m16-data/jars/classes_native .

# JAR ②（自定义 Java RichMapFunction + CheckpointedFunction 含 keyed ValueState + ListState -> jvm_worker）
"$JDK/javac" --release 17 -encoding UTF-8 -cp "$FLINK_LIB" \
  -d /tmp/m16-data/jars/classes_jvm /tmp/m16-data/jars/src_jvm/StatefulJvmWorkerJob.java
"$JDK/jar" cfe /tmp/m16-data/jars/m16_stateful_jvm_worker.jar \
  org.rustflink.m16.StatefulJvmWorkerJob -C /tmp/m16-data/jars/classes_jvm .
```

### 2.2 解析器转译与 `m16.execution_mode` 分类核验
| JAR 产物 | `Main-Class` | 顶点与并行度 | `m16.execution_mode` 实测分类 | 拓扑边 |
| :--- | :--- | :--- | :--- | :--- |
| `m16_native_pushdown.jar` (1,824 B) | `org.rustflink.m16.NativePushdownJob` | `Source: native-bounded-source` (p=1)<br>`Sink: native-print-sink` (p=2) | 全部 **`rust_native`** | `REBALANCE` |
| `m16_stateful_jvm_worker.jar` (5,637 B) | `org.rustflink.m16.StatefulJvmWorkerJob` | `Source: jvm-keyed-source` (p=1)<br>`jvm-stateful-running-sum` (p=2)<br>`Sink: jvm-result-sink` (p=2) | Source/Sink: `rust_native`<br>UDF: **`jvm_worker`**（`m16.keyed = "true"`, `serialized_udf_b64` 412 B） | `HASH` → `FORWARD` |

---

## 3. CLI & Web UI 实机执行、零 JVM 证明、JVM Worker RSS 与输出校验

### 3.1 JAR ①（`rust_native` 下推）与零 JVM 进程证明
- **CLI 提交**：`flink -m 127.0.0.1:18086 run /tmp/m16-data/jars/m16_native_pushdown.jar cli` → `jid: daf109c4d73446f9bf367182703814c4`，状态 `FINISHED`；运行期间 50ms 轮询 `ps aux | grep '[J]vmOperatorWorkerMain'` 命中 **`0` 次**。
- **Web UI 提交**：`POST /jars/b513873248f7465b81650e92852497aa/run`（`programArgs="webui"`）→ `jid: 0baa8f7a0f39456781d52ff198488eae`，状态 `FINISHED`（耗时 `104 ms`），全程 `JvmOperatorWorkerMain` 进程数 **`0`**（零额外 JVM 内存开销）。

### 3.2 JAR ②（`jvm_worker` 进程外独立 JVM Worker + UDS + 状态 + Checkpoint）
- **CLI 提交**：`flink -m 127.0.0.1:18086 run -d /tmp/m16-data/jars/m16_stateful_jvm_worker.jar /tmp/m16-data/output 400 verify` → `jid: 834ca9e1ef774b2a8d69e00d2eaf8689`，状态 `FINISHED`。
  - **独立 JVM Worker 进程与 UDS 证据**：
    - Subtask 0：`pid=4074279`，`--socket /tmp/flink-jvm-c1724e7ae9a75f81.sock`
    - Subtask 1：`pid=4074307`，`--socket /tmp/flink-jvm-0e6db22cde8d5753.sock`
  - **状态输出 100% 校验**：输入 400 条（key `1..4` 各 100 次）→ 实测输出 `record_count = 400`、最终每 key `ValueState` 累加和 `{1: 100, 2: 200, 3: 300, 4: 400}`、输出总和 `50500`（与理论值 `5050 × (1+2+3+4) = 50500` 100% 一致）。
  - **真实 Checkpoint / Savepoint 落盘**：运行期连续触发 2 次 Savepoint 均成功落盘（`savepoint-1-.../_metadata` 3,758 B、`savepoint-2-.../_metadata` 3,764 B），两个 subtask 均执行 `CheckpointedFunction.snapshotState`（`chk_id=1, chk_ts=1798519716852`；`chk_id=2, chk_ts=1798519717850`），`GET /jobs/<jid>/checkpoints` 返回 `completed: 2, failed: 0`。
  - **作业结束后进程回收**：`ps aux | grep '[J]vmOperatorWorkerMain'` 归零（**`0` 残留**）。
- **Web UI 提交**：`POST /jars/845473e053ba4a47955d9e0bfb384adf/run`（`programArgs="/tmp/m16-data/output 400 webui"`）→ `jid: 151ac093532b4e17bd21cef00018c538`，状态 `FINISHED`（耗时 `4s 494ms`），完成 2 次真实 Savepoint（最新完成时间 `2026-12-28 20:50:01.902`），400/400 条状态输出 `{1: 100, 2: 200, 3: 300, 4: 400}`（总和 `50500`）100% 校验通过。

### 3.3 实测进程 RSS 内存对比（`/proc/<pid>/status`）
| 进程角色 | 实测 PID | `VmRSS` | `VmHWM`（峰值 RSS） | 说明 |
| :--- | :--- | ---: | ---: | :--- |
| JobManager (`flink-jobmanager`) | `4072200` | `7,908 kB` (7.7 MB) | `7,908 kB` (7.7 MB) | 含原版 Flink 2.0.0 Angular Web UI 磁盘托管 |
| TaskManager 1 (`tm-0`) | `4072201` | `6,260 kB` (6.1 MB) | `6,260 kB` (6.1 MB) | 4 Task Slots，纯 Rust 原生进程 |
| TaskManager 2 (`tm-1`) | `4072202` | `6,184 kB` (6.0 MB) | `6,184 kB` (6.0 MB) | 4 Task Slots，纯 Rust 原生进程 |
| JVM Worker Subtask 0 (`JvmOperatorWorkerMain`) | `4074279` | `102,616 kB` (100.2 MB) | `102,616 kB` (100.2 MB) | 仅 JAR ② 按需拉起（`-Xms64m -Xmx192m`），作业结束即销毁 |
| JVM Worker Subtask 1 (`JvmOperatorWorkerMain`) | `4074307` | `90,392 kB` (88.3 MB) | `91,688 kB` (89.5 MB) | 仅 JAR ② 按需拉起（`-Xms64m -Xmx192m`），作业结束即销毁 |

### 3.4 负例验证（损坏 `.jar`）
- **REST `POST /jars/upload`**（`corrupted_bad.jar`, 51 B 伪造字节）：返回 **`HTTP 400`**，响应体 `{"errors":["Invalid JAR/ZIP or JobGraph: Invalid JobGraph submission: expected value at line 1 column 1"]}`。
- **CLI `flink run corrupted_bad.jar`**：返回退出码 **`1`**，清晰输出 `java.util.zip.ZipException: zip END header not found`。
- **集群存活核验**：负例提交后立即查询 `GET /overview` 返回 **`HTTP 200`**（`taskmanagers: 2, slots-available: 8/8`），集群零崩溃、零异常。

---

## 4. Headless Chrome CDP 逐页巡检与 7 张过程截图

| # | 页面 / 场景 | URL / 交互 | HTTP 请求数 | 4xx/5xx | 加载失败 | JS 报错 / 异常 | 截图文件 |
| :-: | :--- | :--- | :-: | :-: | :-: | :-: | :--- |
| 1 | Submit New Job（双 JAR 已上传） | `/#/submit` | 22 | **0** | **0** | **0 / 0** | [01_webui_submit_jars_uploaded.png](screenshots/01_webui_submit_jars_uploaded.png) |
| 2 | 选中真实 JAR 点击 `Show Plan` | `/#/submit` → 展开 `m16_stateful_jvm_worker.jar` → `Show Plan` | 3 | **0** | **0** | **0 / 0** | [02_webui_jar_show_plan.png](screenshots/02_webui_jar_show_plan.png) |
| 3 | JAR ①（`rust_native` 下推）作业详情 | `/#/job/completed/0baa8f7a0f39456781d52ff198488eae/overview` | 14 | **0** | **0** | **0 / 0** | [03_webui_native_pushdown_job.png](screenshots/03_webui_native_pushdown_job.png) |
| 4 | JAR ②（`jvm_worker`）作业详情与 DAG | `/#/job/completed/151ac093532b4e17bd21cef00018c538/overview` | 7 | **0** | **0** | **0 / 0** | [04_webui_jvm_worker_job_dag.png](screenshots/04_webui_jvm_worker_job_dag.png) |
| 5 | JAR ② Checkpoints 详情页 | `/#/job/completed/151ac093532b4e17bd21cef00018c538/checkpoints` | 6 | **0** | **0** | **0 / 0** | [05_webui_jvm_worker_checkpoints.png](screenshots/05_webui_jvm_worker_checkpoints.png) |
| 6 | Overview 集群与作业汇总页 | `/#/overview` | 3 | **0** | **0** | **0 / 0** | [06_webui_overview_clusters.png](screenshots/06_webui_overview_clusters.png) |
| 7 | CLI `javac` / `flink run` / JVM Worker / 负例终端汇总 | 暗色终端渲染（`1440×900`） | — | — | — | — | [07_cli_flink_run_and_worker_terminal.png](screenshots/07_cli_flink_run_and_worker_terminal.png) |
| — | **合计** | — | **55** | **0** | **0** | **0 / 0** | 原始日志：[m16_jar_compat_e2e.log](logs/m16_jar_compat_e2e.log) |

---

## 5. 环境清理确认
- 验收完成后已停止全部 `flink-jobmanager`、`flink-taskmanager`、`JvmOperatorWorkerMain` 与 `google-chrome` 进程，端口 `18086` / `16323..16325` / `19223` 零监听；
- 已清空临时数据目录 `/tmp/m16-data/`；
- 按磁盘红线要求**保留 `/tmp/flink-m16-target`** 供架构负责人最终 51-crate 门禁复用。
