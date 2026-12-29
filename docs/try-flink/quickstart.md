# Rust-Flink 使用入门指南

欢迎使用 **Rust-Flink**！Rust-Flink 是对标 Apache Flink `release-2.0.0` 构建的纯 Rust 流批一体计算引擎，提供原生分布式 Standalone / YARN / Native Kubernetes 运行时、Table API & SQL、DataStream API V2、无损托管的官方 Apache Flink 2.0.0 Angular Web UI，以及面向存量 Java Apache Flink 2.0.0 用户 JAR 的零侵入兼容执行能力。

本指南面向真实开发者与运维工程师提供端到端上手路径，所有命令、配置文件、连接器选项与排障步骤均与当前代码库 100% 对齐，可直接复制执行。

## 五分钟上手路线图

| 步骤 | 实战主题 | 是否需要集群 / JDK 17 | 直达章节 |
| :--- | :--- | :--- | :--- |
| **Step 1** | 检查依赖、从源码编译核心二进制、使用 `flink-dist` 打包校验发行版 | 仅需 Rust `1.85.1+`（无需 JDK） | [一、环境准备、构建与发行版打包](#一环境准备构建与发行版打包flink-dist) |
| **Step 2** | 编写最小 `jm.toml` / `tm1.toml`、拉起本地集群、访问官方 Flink 2.0.0 Web UI | 无需 JDK（纯 Rust 托管 Web UI） | [二、启动本地 Standalone 集群与访问官方 Web UI](#二启动本地-standalone-集群与访问官方-apache-flink-200-web-ui) |
| **Step 3A** | 用 `flink-sql-client`（内嵌或远端 Gateway 模式）执行动态表建表与聚合查询 | 无需 Standalone 集群、无需 JDK | [3.1 SQL 作业](#31-sql-作业) |
| **Step 3B** | 用 `flink-quickstart` / 内置示例开发 Rust 原生作业并提交 `JobGraph` | 提交集群需 Step 2 集群、无需 JDK | [3.2 Rust 原生作业](#32-rust-原生作业) |
| **Step 3C** | 通过 CLI 或官方 Web UI 直接运行存量 Java Flink 2.0.0 `.jar` 作业 | 需 Step 2 集群 + **JDK 17+** | [3.3 存量 Java Flink 2.0.0 JAR 作业直接运行](#33-存量-java-flink-200-jar-作业直接运行) |
| **Step 4** | 复制 Kafka、JDBC/CDC、MinIO/S3、ES、MongoDB、Pulsar 最小 SQL DDL | 按目标外部系统按需配置 | [四、连接常见外部系统的最小 SQL DDL 配置示例](#四连接常见外部系统的最小-sql-ddl-配置示例) |
| **Step 5** | Checkpoint / Savepoint 运维、双 JM 高可用、K8s/YARN 部署与高频排障 | 生产部署与日常值班必读 | [五、生产部署与日常运维入门](#五生产部署与日常运维入门) |

---

## 一、环境准备、构建与发行版打包（`flink-dist`）

除非另有说明，本指南中的所有命令均在仓库根目录 `/workspace/rust-flink` 下执行。

### 1.1 基础环境依赖

- **操作系统**：Linux `x86_64` 或 macOS。
- **Rust 工具链**：**Rust `1.85.1+`** 与 `cargo`（工作区根 [`Cargo.toml`](../../Cargo.toml) 声明 `edition = "2021"`、`rust-version = "1.85"`，推荐使用 `1.85.1` 及以上稳定版工具链）。
- **基础系统工具**：
  - `tar`（需支持 `gzip`，供 `flink-dist` 打包与解压 `.tar.gz` 发行归档使用）；
  - `bash`、`nohup` 及支持 `lstart` / `stat` 字段的 `ps`（供发行版 `bin/*.sh` 后台启停脚本使用）；
  - `curl`（用于命令行快速校验 REST API）；
  - `unzip`（仅在通过 Web UI 上传二进制 `.jar` 归档做 ZIP/CRC 完整性预检时需要）。

### 1.2 何时需要 JDK 17（重要区分）

Rust-Flink 核心运行时不链接 `libjvm.so`，也无任何 JNI 进程内耦合：

- **完全不需要 JVM / JDK 的场景**：
  - 编译并启动 `flink-jobmanager`、`flink-taskmanager`、`flink` CLI 与 `flink-sql-client`；
  - 运行所有 **Rust 原生作业**（DataStream API V2、CEP、Table API、JSON `JobGraph`）；
  - 运行所有 **SQL 作业**（`flink-sql-client` 内嵌模式或连接 `flink-sql-gateway`）；
  - 托管并访问**官方原版 Apache Flink 2.0.0 Angular Web UI**（由纯 Rust `flink-runtime-web` 按需流式托管静态构建产物）。
- **唯一需要 JDK 17+ 的场景**：
  - **直接提取或运行存量 Java Apache Flink 2.0.0 用户 JAR 作业**（执行 `flink run <xxx.jar>`，或在官方 Web UI 的「Submit New Job」上传 `.jar` 点击 `Show Plan` / `Submit`）。
  - 运行 Java JAR 时，客户端与运行时会按以下优先级自动定位 Java 17+ 与桥接依赖（见 [`crates/flink-streaming-runtime/src/jvm_worker/config.rs`](../../crates/flink-streaming-runtime/src/jvm_worker/config.rs) 与 [`crates/flink-clients/src/cli/jar.rs`](../../crates/flink-clients/src/cli/jar.rs)）：
    1. **Java 可执行文件**：优先读取环境变量 `FLINK_JAVA_HOME/bin/java`，其次 `JAVA_HOME/bin/java`，均未设置时自动回退至仓库随附的 `tools/jdk/bin/java`（Linux `x86_64` Eclipse Temurin JDK `17.0.21.1`），最后回退至系统 `PATH` 中的 `java`；
    2. **JVM 桥接包**：环境变量 `FLINK_JVM_BRIDGE_JAR`，未设置时默认使用 `tools/flink-jvm-bridge/flink-jvm-bridge.jar`；
    3. **Flink 2.0.0 运行时依赖库目录**：环境变量 `FLINK_DIST_LIB_DIR`，未设置时默认使用 `tools/flink-2.0.0/lib`。

### 1.3 从源码编译核心二进制

工作区的集群守护进程、作业管理 CLI 与 SQL 客户端分别位于以下包中：

| 二进制名称 | 所属 Crate | 源码入口 | 核心用途 |
| :--- | :--- | :--- | :--- |
| `flink-jobmanager` | `flink-cluster` | [`crates/flink-cluster/src/bin/flink-jobmanager.rs`](../../crates/flink-cluster/src/bin/flink-jobmanager.rs) | Standalone 集群控制面（RPC、ResourceManager、JobMaster、REST API v1 与 Web UI） |
| `flink-taskmanager` | `flink-cluster` | [`crates/flink-cluster/src/bin/flink-taskmanager.rs`](../../crates/flink-cluster/src/bin/flink-taskmanager.rs) | Standalone / YARN 工作节点（注册 Task Slots、心跳上报、算子执行与进程外 JVM Worker 管理） |
| `flink` | `flink-clients` | [`crates/flink-clients/src/bin/flink.rs`](../../crates/flink-clients/src/bin/flink.rs) | 命令行客户端（`run`、`list`、`savepoint`、`cancel` 及 YARN / Kubernetes 部署子命令） |
| `flink-sql-client` | `flink-sql-client` | [`crates/flink-sql-client/src/bin/flink-sql-client.rs`](../../crates/flink-sql-client/src/bin/flink-sql-client.rs) | 交互式与批式 SQL 客户端（支持内嵌 Gateway 或连接远端 SQL Gateway REST v2） |

在仓库根目录执行以下命令一次性编译上述核心 Release 二进制（包含 `flink-cluster` 同包下的 YARN ApplicationMaster 入口 `flink-yarn-am`）：

```bash
cargo build --locked --release \
  -p flink-cluster \
  -p flink-clients \
  -p flink-sql-client \
  --bins
```

编译完成后，可执行文件输出在 `target/release/` 目录下（若需连同容器入口 `flink-container` 与文档校验工具 `flink-docs` 一并构建，可执行 `cargo build --locked --release --workspace --bins`）：

```bash
ls -lh target/release/flink-jobmanager \
       target/release/flink-taskmanager \
       target/release/flink \
       target/release/flink-sql-client
```

### 1.4 使用 `flink-dist` 打包、解压与校验标准发行版

[`flink-dist`](../../crates/flink-dist/src/lib.rs) 以 **Rust 库 Crate API** 形式提供标准发行版目录组装、`.tar.gz` 打包、安全解压与逐文件 CRC-32 完整性校验（仓库未将其暴露为独立的 CLI 二进制脚本；如需直接通过 Cargo 验证完整打包与启停流程，可运行集成测试 `cargo test -p flink-dist`）。

在已完成上一节 `target/release` 二进制编译的前提下，可在任意 Rust 工程或集成脚本中调用 `DistributionConfig`、`DistributionBuilder` 与 `DistributionArchive` 生成并解压标准发行版：

```rust
use flink_dist::{DistributionArchive, DistributionBuilder, DistributionConfig};

fn build_release() -> rh_common_error::Result<()> {
    // 1. 指定预编译二进制目录与必须随包分发的程序清单
    let config = DistributionConfig {
        binary_source_dir: Some("target/release".into()),
        required_binaries: vec![
            "flink-jobmanager".into(),
            "flink-taskmanager".into(),
            "flink".into(),
            "flink-sql-client".into(),
        ],
        ..Default::default()
    };

    // 2. 组装发行目录 rust-flink-2.0.0（写入脚本、双格式配置、VERSION 与 manifest.json）
    let dist = DistributionBuilder::new(config).assemble("rust-flink-2.0.0")?;

    // 3. 校验目录后调用系统 tar 打包为单顶层目录的 .tar.gz（输出路径须位于发行目录之外）
    let archive = DistributionArchive::pack_tar_gz(&dist.root_dir, "rust-flink-2.0.0.tar.gz")?;

    // 4. 在暂存目录安全解压（拒绝路径穿越与符号链接）并通过校验后发布至 unpacked/rust-flink-2.0.0
    let unpacked_root = DistributionArchive::extract_tar_gz(&archive.archive_path, "unpacked")?;

    // 5. 按 manifest.json 逐文件核对大小、执行权限位与 IEEE CRC-32 校验和
    let manifest = DistributionArchive::verify_extracted(&unpacked_root)?;
    assert_eq!(manifest.root_dir_name, "rust-flink-2.0.0");
    Ok(())
}
```

解压后的 `unpacked/rust-flink-2.0.0/` 标准发行版目录结构如下（严格对应 [`crates/flink-dist/src/builder.rs`](../../crates/flink-dist/src/builder.rs) 与 [`scripts.rs`](../../crates/flink-dist/src/scripts.rs)）：

```text
rust-flink-2.0.0/
├── bin/
│   ├── start-cluster.sh    # 依次后台启动 JobManager 与 TaskManager
│   ├── stop-cluster.sh     # 依次优雅停止 TaskManager 与 JobManager
│   ├── jobmanager.sh       # 管理 flink-jobmanager（start|start-foreground|status|stop|stop-all）
│   ├── taskmanager.sh      # 管理 flink-taskmanager（start|start-foreground|status|stop|stop-all）
│   ├── flink               # 调用原生 flink CLI
│   ├── sql-client.sh       # 调用原生 flink-sql-client
│   └── sql-gateway.sh      # 调用独立 flink-sql-gateway 可执行文件（需外部另行提供）
├── conf/
│   ├── config.yaml         # 兼容 Flink 2.0 扁平 YAML 配置（默认 rest.port: 8081, rpc.port: 6123）
│   └── config.toml         # 原生 flink-jobmanager / flink-taskmanager 实际读取的 TOML 配置
├── lib/
│   ├── README.txt          # 二进制查找说明
│   ├── flink               # 由 binary_source_dir 自动拷入的原生可执行文件（0755）
│   ├── flink-jobmanager
│   ├── flink-taskmanager
│   ├── flink-yarn-am       # 若 binary_source_dir 中存在则一并拷入
│   └── flink-sql-client
├── examples/
│   ├── README.txt          # 快速验证命令说明
│   └── hello.sql           # 示例 SQL 脚本（SELECT 1;）
├── log/                    # 初始为空目录；运行期默认存放 *.log、*.pid 与 *.pid.start
├── VERSION                 # 发行版本号（默认 2.0.0）
└── manifest.json           # 发行版完整性校验清单（记录各文件相对路径、字节数、8 位十六进制 crc32 与 executable 标记）
```

**发行版目录与校验注意事项**：
- **二进制查找顺序**：`bin/` 下的脚本优先查找 `$FLINK_BIN_DIR/<程序名>`（默认 `$FLINK_HOME/bin`，自动跳过脚本自身），其次查找 `$FLINK_HOME/lib/<程序名>`。若组装时未设置 `binary_source_dir`（`lib/` 下无二进制），只需在启动前执行 `export FLINK_BIN_DIR="/workspace/rust-flink/target/release"` 即可直接运行 `bin/start-cluster.sh`。
- **校验时机**：`DistributionArchive::verify_extracted` 会严格比对目录内除 `manifest.json` 外的全部文件。由于集群启动后会在 `log/` 下生成日志与 PID 文件，请在**首次启动前**执行校验，或在启动前通过 `export FLINK_LOG_DIR=/tmp/flink-log FLINK_PID_DIR=/tmp/flink-pids` 将运行期产物隔离到发行目录之外。更多细节参见[本地环境与快速入门：发行版打包与本地启停](./local_installation.md#发行版打包与本地启停flink-dist)。

---

## 二、启动本地 Standalone 集群与访问官方 Apache Flink 2.0.0 Web UI

本节直接启动编译好的 `flink-jobmanager` 与 `flink-taskmanager` 原生二进制，挂载仓库内置的官方 Apache Flink 2.0.0 Angular Web Dashboard（共 181 个静态构建文件 + `NOTICE` 声明，磁盘按需 `64 KiB` 流式托管，JobManager 常驻物理内存仅约 `7 MiB`）。

> **默认端口说明**：不指定配置项时，`flink-jobmanager` 默认监听 RPC 地址 `127.0.0.1:6123` 与 REST / Web UI 地址 `127.0.0.1:8081`；`flink-taskmanager` 默认绑定 `127.0.0.1:0`（操作系统随机分配空闲端口）并提供 `2` 个任务槽。下文示例使用独立端口（RPC `16223`、REST `18085`、`4` 个任务槽）避免与本机其他服务冲突。

### 2.1 编写最小可运行配置文件 `jm.toml` 与 `tm1.toml`

首先创建临时配置、日志与 Checkpoint 存储目录：

```bash
mkdir -p /tmp/rust-flink-quickstart/{conf,logs,checkpoints}
```

创建 JobManager 配置文件 `/tmp/rust-flink-quickstart/conf/jm.toml`（全部键名严格对应 [`crates/flink-cluster/src/lib.rs`](../../crates/flink-cluster/src/lib.rs)）：

```bash
cat <<'EOF' > /tmp/rust-flink-quickstart/conf/jm.toml
[log]
level = "info"

[cluster]
serve = true

[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[rest]
address = "127.0.0.1"
port = 18085

[heartbeat]
timeout = 3000

[checkpoint]
dir = "/tmp/rust-flink-quickstart/checkpoints"
EOF
```

创建 TaskManager 配置文件 `/tmp/rust-flink-quickstart/conf/tm1.toml`：

```bash
cat <<'EOF' > /tmp/rust-flink-quickstart/conf/tm1.toml
[log]
level = "info"

[cluster]
serve = true

[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[taskmanager]
resource-id = "tm-0"
numberOfTaskSlots = 4

[taskmanager.rpc]
address = "127.0.0.1"
port = 0

[heartbeat]
interval = 250
EOF
```

> **常驻模式提示**：`flink-jobmanager` 与 `flink-taskmanager` 若既未在 TOML 中设置 `cluster.serve = true`，也未在命令行传入 `--serve`，将仅执行引导自检、打印 `Flink M0 bootstrap complete` 后立即退出（不监听端口）。此外，JobManager 的 REST 地址优先级依次为命令行 `--rest-addr HOST:PORT` > TOML `rest.addr` > TOML `rest.address` + `rest.port`。

### 2.2 启动集群与静态前端目录自动发现机制

`flink-jobmanager` 启动 `WebMonitorServer` 时，[`WebUiConfig::discover()`](../../crates/flink-runtime-web/src/static_assets.rs) 按以下 **6 级固定优先级**自动探测包含合法 `index.html` 的前端静态目录：

1. **环境变量 `FLINK_WEB_UI_DIR`**（非空时优先级最高，推荐跨目录部署时显式指定）；
2. **编程配置 `WebUiConfig { web_ui_dir: Some(...) }`**；
3. **可执行文件同级目录**：`<可执行文件所在目录>/web-dashboard`；
4. **当前工作目录**：`./web-dashboard`；
5. **仓库子包相对路径**：`crates/flink-runtime-web/web-dashboard`（在仓库根目录直接启动时自动命中）；
6. **编译期包清单路径**：`<CARGO_MANIFEST_DIR>/web-dashboard`。

若上述 6 个候选路径均不可用，服务不会启动失败，而是自动降级为内嵌的 3 文件轻量级监控兜底页（[`dashboard.html`](../../crates/flink-runtime-web/src/dashboard.html)）。

执行以下命令在后台启动 `1 JobManager + 1 TaskManager` 并保存进程 PID：

```bash
export FLINK_WEB_UI_DIR="/workspace/rust-flink/crates/flink-runtime-web/web-dashboard"

./target/release/flink-jobmanager /tmp/rust-flink-quickstart/conf/jm.toml --serve \
  > /tmp/rust-flink-quickstart/logs/jm.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/jm.pid

./target/release/flink-taskmanager /tmp/rust-flink-quickstart/conf/tm1.toml --serve \
  > /tmp/rust-flink-quickstart/logs/tm1.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/tm1.pid
```

查看日志确认两个进程均已输出 `ready` 就绪事件（冷启动通常在 `300 ms` 内完成）：

```bash
grep "ready" /tmp/rust-flink-quickstart/logs/jm.log /tmp/rust-flink-quickstart/logs/tm1.log
```

### 2.3 访问官方 Web UI 并校验集群状态与槽位

1. **浏览器访问官方 Apache Flink 2.0.0 Web UI**：
   在浏览器中打开 `http://127.0.0.1:18085/`（自动路由至 `http://127.0.0.1:18085/#/overview`），可直观查看集群概览、`Task Managers`（`tm-0`）、`Job Manager` 配置与日志以及 `Submit New Job` 入口。

2. **使用 `curl` 查看集群概览与 TaskManager 槽位**：

   ```bash
   curl -fsS http://127.0.0.1:18085/overview
   curl -fsS http://127.0.0.1:18085/taskmanagers
   ```

   正常就绪时 `/overview` 返回如下 JSON（`taskmanagers` 为 `1`，总槽位与可用槽位均为 `4`）：

   ```json
   {"taskmanagers":1,"slots-total":4,"slots-available":4,"jobs-running":0,"jobs-finished":0,"jobs-cancelled":0,"jobs-failed":0,"flink-version":"0.1.0","flink-commit":"unknown"}
   ```

3. **使用 `flink list` 查询作业列表**：
   `flink` CLI 默认连接 `127.0.0.1:8081`；因为我们在 `jm.toml` 中将 REST 端口设为了 `18085`，需通过 `-m`（或 `--jobmanager` / `--rest-endpoint`）指定 REST 地址：

   ```bash
   ./target/release/flink -m 127.0.0.1:18085 list
   ```

   初始无作业时输出：

   ```text
   ---- Running/Restarting Jobs ----
   (none)
   ---- Finished Jobs ----
   (none)
   ```

### 2.4 优雅停止集群与清理临时目录

完成全部测试后（若您准备继续体验第 3 节的作业提交，请先保持集群运行，待体验完毕后再执行本步），向进程发送 `SIGTERM` 优雅关闭 RPC / REST 服务并删除临时目录：

```bash
kill "$(cat /tmp/rust-flink-quickstart/tm1.pid)" "$(cat /tmp/rust-flink-quickstart/jm.pid)"
wait "$(cat /tmp/rust-flink-quickstart/tm1.pid)" "$(cat /tmp/rust-flink-quickstart/jm.pid)" 2>/dev/null || true
rm -rf /tmp/rust-flink-quickstart
```

---

## 三、三种作业手把手上手示例

Rust-Flink 支持 **SQL 交互/批处理作业**、**Rust 原生作业**与**存量 Java Apache Flink 2.0.0 JAR 作业**三种工作流。

### 3.1 SQL 作业

[`flink-sql-client`](../dev/table/sql_client_and_jdbc.md) 通过 SQL Gateway REST v2 协议驱动有界表查询与动态表读写，**全程零 JVM 依赖**。其真实 CLI 语法如下（对照 [`crates/flink-sql-client/src/cli/cli_options.rs`](../../crates/flink-sql-client/src/cli/cli_options.rs)）：

```text
flink-sql-client [embedded | gateway --endpoint <http://host:port>] [options]
  -i, --init <init-file>     在同一会话中预先执行初始化 SQL 文件
  -f, --file <sql-file>      执行 SQL 脚本文件后退出（不可与 -e 同时使用）
  -e, --execute <sql>        执行一条或多条以 ';' 分隔的 SQL 语句后退出
  -D <key=value>             设置会话属性（如 sql-client.execution.result-mode，可重复）
  -h, --help                 查看帮助
  -V, --version              查看客户端版本
```

#### 连接模式选择

- **默认内嵌模式（`embedded`）**：省略模式参数或显式传入 `embedded`，客户端会在本机随机空闲端口自动拉起内嵌 `SqlGatewayService`（每个会话默认自动注册全部内置动态表连接器、6 种格式工厂与 `memory` 内存表），开箱即用，无需预先启动任何外部进程。
- **远端 SQL Gateway 模式（`gateway --endpoint`）**：当已有通过 `flink_sql_gateway::SqlGatewayRestServer` 启动的独立 SQL Gateway 服务（例如监听 `http://127.0.0.1:8083`）时，传入 `gateway --endpoint http://127.0.0.1:8083`（注意不要在 URL 后拼接 `/v2`）。

#### 完整实战：`datagen` 生成数据落盘 `filesystem` 并执行 `GROUP BY` 聚合

准备输出目录并编写一份包含建表、写入与分组聚合查询的 SQL 脚本 `/tmp/rust-flink-sql-demo/pipeline.sql`：

```bash
rm -rf /tmp/rust-flink-sql-demo && mkdir -p /tmp/rust-flink-sql-demo

cat <<'EOF' > /tmp/rust-flink-sql-demo/pipeline.sql
-- 1. 定义 DataGen 有界生成源表（seed=1 生成 id 1..6，active 奇偶交替，amount 1..6）
CREATE TABLE raw_events (
  id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '6',
  'seed' = '1'
);

-- 2. 定义本地文件系统 JSON 动态表（既可作为 Sink 写入，也可作为 Source 回读）
CREATE TABLE event_archive (
  id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file:///tmp/rust-flink-sql-demo/events',
  'format' = 'json'
);

-- 3. 将 DataGen 生成的 6 条记录写入本地 JSON 文件目录
INSERT INTO event_archive
SELECT id, active, amount FROM raw_events;

-- 4. 从已落盘的文件表回读并按 active 分组统计笔数与总金额
SELECT active, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM event_archive
GROUP BY active;
EOF
```

使用 `flink-sql-client` 以带边框表格（`tableau`）模式直接运行该脚本：

```bash
./target/release/flink-sql-client \
  -D sql-client.execution.result-mode=tableau \
  -f /tmp/rust-flink-sql-demo/pipeline.sql
```

也可以不带 `-f` / `-e` 直接运行 `./target/release/flink-sql-client` 进入 `Flink SQL>` 交互式终端，随时通过 `SET 'sql-client.execution.result-mode' = 'changelog';` 切换查看 `+I` / `-U` / `+U` 撤回变更流，输入 `QUIT;` 退出。体验完成后可执行 `rm -rf /tmp/rust-flink-sql-demo` 清理输出目录。

---

### 3.2 Rust 原生作业

Rust 原生作业既可以通过 `flink-quickstart` 脚手架生成独立工程，也可以直接运行工作区内置的示例演练，或导出版本 1 JSON `JobGraph` 提交到第 2 节启动的 Standalone 集群。

#### 1. 使用 `flink-quickstart` 生成独立 Rust 作业工程

[`flink-quickstart`](../../crates/flink-quickstart/src/lib.rs) 以 **Rust 库 Crate API** 形式提供两套内置工程模板（对照 [`crates/flink-quickstart/src/template.rs`](../../crates/flink-quickstart/src/template.rs)，无独立 CLI 二进制脚本）：
- `QuickstartTemplate::DataStreamV2`（模板标识 `"datastream-v2"` 或 `"DataStreamV2"`）：基于 `flink-datastream` 的 `ExecutionEnvironment` 按键归约累计水果销量（依次输出 `apple: 2`、`pear: 1`、`apple: 5`）；
- `QuickstartTemplate::TableSql`（模板标识 `"table-sql"` 或 `"TableSql"`）：基于 `flink-table-api` 的 `TableEnvironment` 过滤 `units > 1` 并计算 `units * 2 AS revenue`。

调用 `QuickstartGenerator::generate` 即可在目标目录原子生成完整的独立 Rust 工程（包含 `Cargo.toml`、`src/main.rs`、`conf/config.yaml` 与 `README.md` 四个文件）：

```rust
use flink_quickstart::{QuickstartConfig, QuickstartGenerator, QuickstartTemplate};

fn create_my_job() -> rh_common_error::Result<()> {
    let config = QuickstartConfig::new("fruit-stream-job", QuickstartTemplate::DataStreamV2)
        .with_rust_flink_workspace("/workspace/rust-flink");
    let project = QuickstartGenerator::generate(&config, "/tmp/fruit-stream-job")?;
    println!("已生成工程目录: {}", project.root_dir.display());
    Ok(())
}
```

生成的工程拥有独立的 `[workspace]`，进入 `/tmp/fruit-stream-job` 后执行 `cargo run` 即可在本地直接运行。详见[作业工程脚手架说明](./local_installation.md#作业工程脚手架flink-quickstart)。

#### 2. 直接运行仓库内置的原生示例与新手演练

无需启动外部集群，在仓库根目录即可直接运行以下现成原生作业：

```bash
# 独立工作区示例：本地流式 WordCount 与保存点跨并行度（2->3 / 2->1）恢复
cargo run --manifest-path examples/Cargo.toml --bin wordcount_local
cargo run --manifest-path examples/Cargo.toml --bin keyed_state_savepoint

# M13 官方流处理示例（另有 count_product_sales_windowing、count_news_clicks、join、fraud_detection、state_machine_example）
cargo run -p flink-examples --example word_count

# M13 三合一新手演练（欺诈检测定时器 + 小时支出报表 + 流式 SQL 一分钟滚动窗口指标）
cargo run -p flink-walkthroughs
```

#### 3. 导出并向 Standalone 集群提交 `JobGraph`

在 DataStream API V2（[`flink-datastream`](../dev/datastream-v2/overview.md#编译为分布式-jobgraph)）或 CEP（[`flink-libraries`](../libs/cep.md#编译为分布式-jobgraph)）中，调用 `compile_to_job_graph(config)?.to_submission_json()?` 可导出 `flink run` 接受的 `schema_version: 1` JSON 作业图（注：v1 JSON 提交文件保留拓扑、并行度、数值源、检查点间隔与保存点恢复配置，不跨进程传输任意 Rust 闭包字节码）。

下面准备一份双并行度分支聚合的 `job_graph.json`，并提交至第 2 节监听在 `127.0.0.1:18085` 的 Standalone 集群：

```bash
cat <<'EOF' > /tmp/job_graph.json
{
  "schema_version": 1,
  "job_name": "rust-native-branch-agg",
  "step_delay_ms": 10,
  "checkpoint": {
    "enabled": true,
    "interval_ms": 500,
    "timeout_ms": 5000
  },
  "vertices": [
    {"id": "src", "name": "Source: Partitioned Numbers", "parallelism": 2, "values": [10, 20, 30, 40]},
    {"id": "min_branch", "name": "Branch: Min", "operator": "min"},
    {"id": "max_branch", "name": "Branch: Max", "operator": "max"},
    {"id": "sink_sum", "name": "Sink: Total Sum", "operator": "sum"}
  ],
  "edges": [
    {"source": "src", "target": "min_branch"},
    {"source": "src", "target": "max_branch"},
    {"source": "min_branch", "target": "sink_sum"},
    {"source": "max_branch", "target": "sink_sum"}
  ]
}
EOF

# 以 Attached 模式提交并跟踪至 FINISHED（若需后台分离提交可加 -d，覆盖默认并行度可加 -p 2）
./target/release/flink -m 127.0.0.1:18085 run /tmp/job_graph.json

# 查看已完成作业记录，同时可在浏览器 http://127.0.0.1:18085/ 查看 4 顶点 DAG 拓扑图
./target/release/flink -m 127.0.0.1:18085 list
```

---

### 3.3 存量 Java Flink 2.0.0 JAR 作业直接运行

对于企业现有的 Java Apache Flink 2.0.0 用户 JAR 包（DataStream API 或 Table/SQL API），**无需修改或重新编译任何 Java 业务代码**，即可通过 CLI 或官方 Web UI 直接提交到 Rust-Flink 集群执行。

运行前请确认**启动 `flink-jobmanager` / `flink-taskmanager` 的终端与运行 `flink` CLI 的终端**具备 JDK 17+ 与桥接包环境（在仓库根目录下默认已内置，亦可通过环境变量显式指定）：

```bash
export JAVA_HOME="/workspace/rust-flink/tools/jdk"
export FLINK_JAVA_HOME="$JAVA_HOME"
export FLINK_JVM_BRIDGE_JAR="/workspace/rust-flink/tools/flink-jvm-bridge/flink-jvm-bridge.jar"
export FLINK_DIST_LIB_DIR="/workspace/rust-flink/tools/flink-2.0.0/lib"
```

#### 方式一：使用 `flink` CLI 命令行直接提交 `.jar`

`flink run` 会自动通过 `.jar` 扩展名或 ZIP 魔数 `PK\x03\x04` 识别 Java 作业包（真实参数对照 [`crates/flink-clients/src/cli.rs`](../../crates/flink-clients/src/cli.rs)）：

```bash
# 示例 1：直接运行仓库随附的官方 Apache Flink 2.0.0 WordCount 示例 JAR（Attached 模式跟踪完成）
./target/release/flink -m 127.0.0.1:18085 run -p 2 \
  tools/flink-2.0.0/examples/streaming/WordCount.jar

# 示例 2：显式指定入口类 (-c)、并行度 (-p)、后台分离模式 (-d) 并向 Java main(String[] args) 透传程序参数
./target/release/flink -m 127.0.0.1:18085 run \
  -c org.apache.flink.streaming.examples.wordcount.WordCount \
  -p 2 \
  -d \
  tools/flink-2.0.0/examples/streaming/WordCount.jar \
  -- --input /workspace/rust-flink/tools/wordcount_golden_input.txt
```

**常用 JAR 提交参数速查**：
- `-c <class>`、`--class <class>`：覆盖 JAR 内 `META-INF/MANIFEST.MF` 的 `program-class` / `Main-Class` 入口类；
- `-p <n>`、`--parallelism <n>`：覆盖作业默认并行度（取值 `1..=32768`，算子级显式设置的并行度保持不变）；
- `-d`、`--detached`：提交成功后立即返回，不阻塞轮询作业终态；
- `-s <path>`、`--fromSavepoint <path>`（或 `--from-savepoint <path>`）：从指定 Savepoint 目录恢复 Java 有状态算子与源游标；
- `-n`、`--allowNonRestoredState`（或 `--allow-non-restored-state`）：允许跳过无法映射的旧算子状态；
- `--` 之后（或 JAR 路径后首个非选项参数起）的所有参数：按原始字面量无损透传给用户 `main(String[] args)`，不经任何 Shell 二次展开。

#### 方式二：通过官方 Web UI「Submit New Job」可视化上传与提交

1. 在浏览器打开 `http://127.0.0.1:18085/#/submit` 进入官方 **Submit New Job** 页面；
2. 点击 **+ Add New**，选择本地 `.jar` 文件（如 `tools/flink-2.0.0/examples/streaming/WordCount.jar`）上传：
   - 服务端 `POST /jars/upload` 会校验 ZIP 魔数、调用 `unzip -tqq` 核验全部归档成员 CRC 完整性，并安全流式读取 `MANIFEST.MF` 自动识别入口类（单实例仓库配额上限为 `64` 个文件、总计 `32 MiB`）；
3. 在已上传的 JAR 列表中点击该文件展开提交表单，按需填写 **Entry Class**、**Parallelism**（如 `2`）、**Program Arguments**、**Savepoint Path** 等参数；
4. 点击 **Show Plan**：前端请求 `/jars/:jarid/plan`，在页面下方实时渲染拆链展开后的完整算子级 DAG 执行计划；
5. 点击 **Submit**：前端请求 `POST /jars/:jarid/run` 提交作业，并自动跳转至运行中作业的 DAG 详情与 Checkpoints 监控页。

#### 核心机制：两种算子级执行模式（`rust_native` vs `jvm_worker`）与关键配置

客户端或 Web UI 提取 JAR 时，受控子进程 `JarGraphExtractorMain`（`30 s` 硬超时，自动隔离 `System.out` 防止污染 JSON）在本地拦截 `StreamGraph` / `JobGraph`，将算子链拆解为独立算子顶点，并穿透外层 Factory / Wrapper（包括 `WindowOperator` 的 `StateDescriptor` 与 Table Planner `CodeGenOperatorFactory` 的引用树）按底层真实字节码归属为**每个算子顶点**独立标记 `m16.execution_mode`（详见 [`crates/flink-streaming-runtime/src/jvm_worker/config.rs`](../../crates/flink-streaming-runtime/src/jvm_worker/config.rs)）：

| 对比维度 | 模式一：纯标准算子 / 纯 SQL（`rust_native` 下推） | 模式二：自定义 Java UDF / 有状态算子（`jvm_worker`） |
| :--- | :--- | :--- |
| **元数据标记** | `m16.execution_mode = "rust_native"`（默认） | `m16.execution_mode = "jvm_worker"` |
| **触发条件** | Flink 官方内置 Source / Sink（如 `fromData`、`fromElements`、`NumberSequenceSource`、文件源/汇、`PrintSink`）、无自定义聚合函数的内置窗口、纯内置 Table/SQL 代码生成算子 | 由 `FlinkUserCodeClassLoader` 加载或非 `org.apache.flink.*` 命名空间的自定义 `MapFunction`、`RichMapFunction`、`KeyedProcessFunction`、`KeyedBroadcastProcessFunction`、`CheckpointedFunction`、窗口自定义聚合 UDF 及 SQL `ScalarFunction` |
| **JVM 进程与内存开销** | **0 个 JVM Worker 进程启动、零额外 JVM 内存开销**（100% 在数 MiB 内存的纯 Rust 引擎内原生执行） | 仅针对该自定义算子顶点的每个并行 Subtask **按需懒加载**独立进程外 `JvmOperatorWorkerMain`（默认堆 `-Xms64m -Xmx192m`）；同一作业上下游的内置 Source/Sink 仍保持 `rust_native` 零开销执行 |
| **跨进程通信协议** | 纯 Rust 进程内流水线，无跨语言 IPC | 独占 Unix Domain Socket（`flink-jvm-<nonce>.sock`，`0600` 权限，建连后立即从磁盘 `unlink` 防接入与防残留），采用大端序长度前缀二进制帧协议（16 种帧，单帧上限 `64 MiB`，默认 `256` 条/批） |
| **状态与 Checkpoint** | 原生 Rust 状态后端直接管理 | **`ValueState`（含 State V2）唯一权威归属 Rust 状态后端**：JVM 侧零状态双缓存，处理期通过 `STATE_GET` / `STATE_PUT` / `STATE_CLEAR` 同步双向回调 Rust `KeyedStateBackend`（`HashMap` / `RocksDB` / `ForSt`）；收到 `CHECKPOINT_BARRIER` 时对齐排空并将算子状态与 Keyed 状态原子合入 `_metadata` |
| **生命周期与崩溃隔离** | 随 Rust Task 生命周期释放 | 作业完成时经 `SHUTDOWN` -> `SHUTDOWN_ACK` 优雅回收（0 孤儿/僵尸进程、0 `.sock` 残留）；若 Java 代码发生 `OutOfMemoryError`、未捕获异常、死循环超时或被 `kill -9`，故障被严格隔离在独立子进程内，**绝不拖垮 Rust TaskManager** |

**Java JAR 桥接与 JVM Worker 关键环境变量与配置项**：

| 环境变量 / 配置键 | 默认值 | 作用范围与说明 |
| :--- | :--- | :--- |
| `FLINK_JAVA_HOME` / `JAVA_HOME` | 回退 `tools/jdk`，再回退 `PATH` 中的 `java` | 指定运行图提取器与进程外 `JvmOperatorWorkerMain` 的 JDK 17+ 根目录 |
| `FLINK_JVM_BRIDGE_JAR` | `<workspace>/tools/flink-jvm-bridge/flink-jvm-bridge.jar` | 指定 `JarGraphExtractorMain` 与 `JvmOperatorWorkerMain` 所在的桥接 JAR 路径 |
| `FLINK_DIST_LIB_DIR` | `<workspace>/tools/flink-2.0.0/lib` | 指定 Flink 2.0.0 标准运行时类库目录（自动拼接 `<dir>/*` 进入类路径） |
| `FLINK_WEB_JAR_DIR` | 系统临时目录（`std::env::temp_dir()`） | 指定官方 Web UI `/jars/upload` 上传归档的本地安全暂存根目录 |
| `jvm.worker.max-restarts`（`jm.toml`） | 未限制（按会话恢复策略） | JobManager TOML 可选无符号整数，限制 `jvm_worker` 子进程崩溃后的最大自动拉起重启次数 |
| `JvmWorkerConfig` 内置保护阈值 | 堆 `64~192 MiB`；连接 `15s` / 请求 `30s` / 关闭 `5s` | 源码默认安全预算（[`jvm_worker/config.rs`](../../crates/flink-streaming-runtime/src/jvm_worker/config.rs)），超时未响应自动 `SIGKILL` + `wait()` 收割子进程 |

---

## 四、连接常见外部系统的最小 SQL DDL 配置示例

以下 6 类高频外部系统的 `CREATE TABLE ... WITH (...)` 示例严格对照 [`crates/flink-connectors/src/`](../../crates/flink-connectors/src/lib.rs) 各 `DynamicTableFactory` 源码的 `required_options` 与 `optional_options` 校验规则编写，在 `flink-sql-client`、`flink-sql-gateway` 及已注册内置工厂的 `TableEnvironment` 中均可直接通过校验。全量参数说明请查阅 [Table API 与 SQL 动态表连接器总览](../connectors/table/overview.md)。

### 4.1 Kafka

标识符为 `'kafka'`，作为源或汇时**必须**指定 `'topic'`、`'properties.bootstrap.servers'`，且在 `'format'` 与 `'value.format'` 中**恰好二选一**（连接真实 Kafka 集群使用 `kafka://host:port` 原生二进制协议，进程内/回环测试支持共享名或 `tcp://`；专题文档见 [Table Kafka 连接器](../connectors/table/overview.md#kafka) 与 [DataStream Kafka 连接器](../connectors/datastream/kafka.md)）：

```sql
CREATE TABLE kafka_orders (
  order_id BIGINT NOT NULL,
  user_id STRING,
  amount BIGINT
) WITH (
  'connector' = 'kafka',
  'topic' = 'orders_topic',
  'properties.bootstrap.servers' = 'kafka://127.0.0.1:9092',
  'properties.group.id' = 'flink_orders_cg',
  'scan.startup.mode' = 'group-offsets',
  'sink.delivery-guarantee' = 'exactly-once',
  'format' = 'json'
);
```

- **消费位点（`scan.startup.mode`）**：支持 `'earliest-offset'`、`'latest-offset'`、`'group-offsets'`（配置了 `'properties.group.id'` 时默认为 `'group-offsets'`，否则默认为 `'earliest-offset'`）。
- **两阶段提交（`sink.delivery-guarantee`）**：设为 `'exactly-once'` 时启用 2PC 事务预提交与提交；亦可选 `'at-least-once'` 或 `'none'`。

### 4.2 PostgreSQL 与 MySQL（JDBC 与 CDC）

#### 1. JDBC 维表 / 读写表（`connector = 'jdbc'`）

必填项为 `'url'` 与 `'table-name'`。声明 `PRIMARY KEY (...) NOT ENFORCED` 时支持按主键 Upsert 更新与删除，未声明主键时为仅追加插入（专题文档见 [JDBC 动态表连接器](../connectors/table/overview.md#jdbc)）：

```sql
CREATE TABLE pg_account_totals (
  account_id BIGINT NOT NULL,
  balance BIGINT NOT NULL,
  PRIMARY KEY (account_id) NOT ENFORCED
) WITH (
  'connector' = 'jdbc',
  'url' = 'jdbc:postgresql://127.0.0.1:5432/analytics',
  'table-name' = 'account_totals',
  'username' = 'postgres',
  'password' = 'secret',
  'sink.buffer-flush.max-rows' = '1000',
  'pool.max-size' = '8'
);
```

#### 2. PostgreSQL CDC 与 MySQL CDC（只读表源 `postgres-cdc` / `mysql-cdc`）

两个 CDC 连接器仅注册为动态表源（只读），默认 `'scan.startup.mode' = 'initial'`（先按单列主键分块读取存量快照，再无缝切换至 PostgreSQL WAL 逻辑复制或 MySQL Binlog 增量日志）。注意两者的专属必填标识分别为 `'slot.name'` 与正整数 `'server-id'`（专题文档见 [MySQL 与 PostgreSQL CDC](../connectors/table/overview.md#mysql-与-postgresql-cdc)）：

```sql
-- PostgreSQL WAL 逻辑复制 CDC 源表（slot.name 必填，仅限小写字母、数字和下划线）
CREATE TABLE pg_orders_cdc (
  order_id BIGINT NOT NULL,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'postgres-cdc',
  'hostname' = '127.0.0.1',
  'port' = '5432',
  'username' = 'postgres',
  'password' = 'secret',
  'database-name' = 'shop',
  'schema-name' = 'public',
  'table-name' = 'orders',
  'slot.name' = 'flink_orders_slot',
  'scan.startup.mode' = 'initial'
);

-- MySQL / MariaDB Binlog ROW 模式 CDC 源表（server-id 必填，为正 u32 整数）
CREATE TABLE mysql_orders_cdc (
  order_id BIGINT NOT NULL,
  status STRING,
  amount BIGINT,
  PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
  'connector' = 'mysql-cdc',
  'hostname' = '127.0.0.1',
  'port' = '3306',
  'username' = 'replicator',
  'password' = 'secret',
  'database-name' = 'shop',
  'table-name' = 'orders',
  'server-id' = '5401',
  'scan.startup.mode' = 'initial'
);
```

### 4.3 MinIO 与 S3 对象存储

读写 MinIO 或兼容 Amazon S3 的对象存储时，SQL DDL 使用 `'connector' = 'filesystem'`，将 `'path'` 设为 `s3a://<bucket>/<prefix>`（或 `s3://`），并指定 `'format'`（如 `'parquet'`、`'orc'`、`'json'`、`'csv'`、`'avro'`、`'protobuf'`；专题文档见 [文件系统：Amazon S3](../deployment/filesystems/overview.md#amazon-s3) 与 [文件系统连接器](../connectors/table/overview.md#文件系统)）：

```sql
CREATE TABLE s3_events_lake (
  event_id BIGINT NOT NULL,
  region STRING,
  payload STRING
) WITH (
  'connector' = 'filesystem',
  'path' = 's3a://analytics-bucket/dwd_events/',
  'format' = 'parquet'
);
```

> **关键 S3 连接参数配置说明（切勿在 SQL `WITH` 中写入未知 `s3.*` 键）**：
> [`FileSystemTableFactory`](../../crates/flink-connectors/src/file/filesystem_table_factory.rs) 的 SQL `WITH` 选项校验器仅接受 `'connector'`、`'path'`、`'format'` 与可选的 `'projection'`（以及所选格式的编码参数），在 `WITH` 中直接写入 `'s3.endpoint'` 等未声明键会被 `TableFactoryHelper` 拦截报错。
> 在 Rust 原生 `TableEnvironment` 或 `FsCheckpointStorage` 中访问 MinIO / S3 时，需通过 [`flink_filesystems::S3Config`](../../crates/flink-filesystems/src/s3/s3_file_system.rs) 配置端点、凭据与路径式寻址，并注册到该 `FileSystemTableFactory` 持有的 `FileSystemRegistry`（一次注册同时激活 `s3://` 与 `s3a://`）：
>
> ```rust
> use flink_connectors::FileSystemTableFactory;
> use flink_filesystems::S3Config;
> use std::sync::Arc;
>
> let fs_factory = Arc::new(FileSystemTableFactory::new(registry.clone()));
> fs_factory.filesystems().register_s3(S3Config {
>     endpoint: "http://127.0.0.1:9000".into(), // MinIO 或本地 TLS 代理的显式 http:// 地址
>     region: "us-east-1".into(),
>     access_key_id: "minioadmin".into(),
>     secret_access_key: "minioadmin".into(),
>     path_style_access: true,                  // 默认 true，适配 MinIO 路径式寻址
>     ..S3Config::default()                     // 默认 16 MiB 触发分片上传，单分片 8 MiB
> })?;
> registry.register_source_factory(fs_factory.clone())?;
> registry.register_sink_factory(fs_factory)?;
> ```

### 4.4 Elasticsearch

按目标集群版本选择 `'elasticsearch-8'` 或 `'elasticsearch-7'`。连接器**内置 JSON 编解码，无需（也不能）指定 `'format'`**；必填项为 `'hosts'` 与全小写的 `'index'`，声明主键时自动按主键构造文档 `_id` 执行幂等 Upsert / Delete（专题文档见 [Elasticsearch 连接器](../connectors/table/overview.md#elasticsearch)）：

```sql
CREATE TABLE es_search_events (
  doc_id STRING NOT NULL,
  service STRING,
  latency_ms BIGINT,
  PRIMARY KEY (doc_id) NOT ENFORCED
) WITH (
  'connector' = 'elasticsearch-8',
  'hosts' = 'http://127.0.0.1:9200',
  'index' = 'service_events',
  'sink.bulk-flush.max-actions' = '1000',
  'sink.flush-on-checkpoint' = 'true'
);
```

### 4.5 MongoDB

标识符为 `'mongodb'`（纯 Rust 原生 BSON + `OP_MSG` 线协议），**内置编解码无需指定 `'format'`**；必填项为 `'uri'`、`'database'` 与 `'collection'`。声明主键时自动映射为 MongoDB `_id` 执行 `bulkWrite` Upsert（专题文档见 [MongoDB 连接器](../connectors/table/overview.md#mongodb)）：

```sql
CREATE TABLE mongo_user_profiles (
  user_id STRING NOT NULL,
  tier STRING,
  points BIGINT,
  PRIMARY KEY (user_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb',
  'uri' = 'mongodb://127.0.0.1:27017',
  'database' = 'crm',
  'collection' = 'user_profiles',
  'sink.delivery-guarantee' = 'at-least-once'
);
```

### 4.6 Pulsar

标识符为 `'pulsar'`（支持原生 Binary Protocol v2 `pulsar://host:6650`）；必填项为 `'service-url'`、`'topics'` 与 `'format'`，**当作为表源（`SELECT`）读取时还必须提供 `'subscription-name'`**（仅写入时可省略；专题文档见 [Pulsar 连接器](../connectors/table/overview.md#pulsar)）：

```sql
CREATE TABLE pulsar_telemetry (
  device_id STRING NOT NULL,
  metric_val DOUBLE,
  PRIMARY KEY (device_id) NOT ENFORCED
) WITH (
  'connector' = 'pulsar',
  'service-url' = 'pulsar://127.0.0.1:6650',
  'topics' = 'persistent://public/default/telemetry',
  'format' = 'json',
  'subscription-name' = 'flink_telemetry_sub',
  'subscription-type' = 'exclusive',
  'sink.routing-mode' = 'key-hash',
  'sink.delivery-guarantee' = 'at-least-once'
);
```

---

## 五、生产部署与日常运维入门

### 5.1 Checkpoint 与 Savepoint 日常操作

#### 1. 配置持久化与周期性 Checkpoint

1. **服务端开启持久化检查点目录**：在 JobManager 的 `jm.toml` 中配置 `checkpoint.dir`（或等价键 `state.checkpoints.dir`，支持本地目录或 `file:///...` 绝对路径；未配置时仅使用内存中的 `StandaloneCompletedCheckpointStore`，JM 重启后丢失）。如使用嵌入式 `rocksdb` 或 `forst` 状态后端，可在进程 TOML 中预置本地工作目录：

   ```toml
   checkpoint.dir = "/var/lib/rust-flink/checkpoints"
   state.backend.type = "rocksdb"
   state.backend.rocksdb.localdir = "/var/lib/rust-flink/rocksdb-local"
   ```

2. **作业侧开启周期触发间隔**：
   - **JSON `JobGraph`**：在顶层设置 `"checkpoint": { "enabled": true, "interval_ms": 10000, "timeout_ms": 60000 }`；
   - **Rust DataStream API V2**：编译作业图时设置 `config.checkpoint = Some(CheckpointConfig::new(10000))`；
   - **存量 Java Flink 2.0.0 JAR**：在 Java 代码中正常调用 `env.enableCheckpointing(10000)`。

#### 2. 使用 `flink` CLI 触发 Savepoint、优雅停机与断点恢复

> **重要核实说明**：对照 [`crates/flink-clients/src/cli.rs`](../../crates/flink-clients/src/cli.rs)，`flink` CLI 的作业管理子命令为 `run`、`list`、`savepoint` 与 `cancel`（**没有独立的 `stop` 子命令**；带 Savepoint 的优雅停机通过 `flink savepoint ... --cancel [--drain]` 完成）。此外，Savepoint 目标父目录**严禁**与 `checkpoint.dir` 重叠或互为子目录。

```bash
# 1. 查询运行中作业的 32 位十六进制 <job_id>
./target/release/flink -m 127.0.0.1:18085 list
export JOB_ID="<替换为实际运行中的 job_id>"

# 2. 在线触发 Savepoint（作业保持 RUNNING，返回实际生成的 savepoint-<id>-... 目录路径）
./target/release/flink -m 127.0.0.1:18085 savepoint "$JOB_ID" /var/lib/rust-flink/savepoints

# 3. 带 Savepoint 优雅停机（--cancel 在完成快照后停止作业；加 --drain 则先排空输入并输出最终累计结果）
./target/release/flink -m 127.0.0.1:18085 savepoint "$JOB_ID" /var/lib/rust-flink/savepoints --cancel
# 或排空停止：
./target/release/flink -m 127.0.0.1:18085 savepoint "$JOB_ID" /var/lib/rust-flink/savepoints --cancel --drain

# 4. 紧急取消作业（不生成 Savepoint，作业立即转为 CANCELED 并释放全部 Task Slots）
./target/release/flink -m 127.0.0.1:18085 cancel "$JOB_ID"

# 5. 从已生成的 Savepoint 目录恢复作业（适用于 JSON JobGraph 或 Java .jar；支持 -s / --fromSavepoint / --from-savepoint）
export SP_PATH="/var/lib/rust-flink/savepoints/savepoint-1-xxxxxxxx"
./target/release/flink -m 127.0.0.1:18085 run -s "$SP_PATH" /tmp/job_graph.json
./target/release/flink -m 127.0.0.1:18085 run -s "$SP_PATH" your-stateful-job.jar

# 若新版本作业删除了旧算子且确认其旧状态可丢弃，追加 -n（--allowNonRestoredState）跳过未映射状态校验
./target/release/flink -m 127.0.0.1:18085 run -s "$SP_PATH" -n your-stateful-job.jar
```

关于跨并行度扩缩容（Rescale）与离线状态清洗，请进一步参阅 [检查点与容错](../ops/state/checkpoints.md)、[保存点专题](../ops/state/savepoints.md) 与 [State Processor API](../libs/state_processor_api.md)。

---

### 5.2 双 JobManager 高可用（HA）配置要点

Rust-Flink 在 Standalone 模式与云原生调度器下均支持 JobManager 高可用（Active / Standby 主备自动故障切换）：

#### 1. Standalone 文件系统双 JM 高可用（`crates/flink-cluster/src/ha.rs`）

在共享文件系统（需支持 `flock` 排他锁、原子 `rename` 与持久化 `fsync`，或同机多进程本地目录）上配置 `high-availability.storageDir`，即可拉起一主一备（或多备）`flink-jobmanager`：

```toml
# jm-a.toml 与 jm-b.toml 共享以下核心 HA 配置（各自设置不同的 jobmanager-id、jobmanager.rpc.port 与 rest.port）
cluster.serve = true
high-availability.type = "filesystem"
high-availability.storageDir = "/shared/rust-flink/ha"
high-availability.jobmanager-id = "jm-a"          # 备节点设为 "jm-b"
high-availability.lease-ttl-ms = 2000             # 租约 TTL（毫秒，默认 2000，后台线程按 TTL/4 独立续约）
state.checkpoints.dir = "/shared/rust-flink/chk"  # 省略时默认使用 <storageDir>/checkpoints
```

- **Leader 选举与 Fencing 保护**：多个 JM 通过锁文件 `<storageDir>/leader.lock` 与原子更新的 `<storageDir>/leader.json` 竞选。胜出者绑定 RPC/REST 端口成为 Active；未获选者不占用业务端口，输出 `Flink JobManager standing by` 进入热备待命。所有元数据写操作均经 `HaSession::fenced` 二次核验 `session_id`，彻底杜绝旧主恢复后的脑裂覆盖。
- **元数据持久化与 TaskManager 自动重连**：Active JM 接受作业时自动将序列化作业图写入 `<storageDir>/jobs/<job_id>.json`。TaskManager 只需配置相同的 `high-availability.storageDir`（无需写死固定 `jobmanager.rpc.port`），即可从 `leader.json` 自动发现 Active JM；当 Active JM 崩溃或租约过期时，Standby JM 在 `lease-ttl-ms` 内自动晋升（打印 `Flink JobManager promoted to Active`），TaskManager 自动重连新主，所有未完成作业自动从最新已完成 Checkpoint 恢复续跑。

#### 2. Native Kubernetes 与 YARN 高可用配置项

- **Native Kubernetes**：在部署配置中启用 `kubernetes.high-availability.enabled = true`（或设置 `high-availability.type = "kubernetes"`）与 `high-availability.cluster-id`，可通过 `high-availability.kubernetes.leader-election.lease-duration`（默认 `15000` ms）、`renew-deadline`（默认 `15000` ms）与 `retry-period`（默认 `5000` ms）调优选主租约，支持 Kubernetes Lease 或 ConfigMap 选主。
- **YARN**：设置 `high-availability.type`、`high-availability.cluster-id` 与 `yarn.application-attempts = 2`（启用 HA 时默认最大尝试次数自动提升为 `2`）。系统架构分层详见 [Rust-Flink 架构](../concepts/flink-architecture.md)。

---

### 5.3 生产资源调度器部署入口

完成本地 Standalone 验证后，可按目标生产基础设施直接查阅对应的部署与配置专题手册：

- **[Standalone 与 Docker](../deployment/resource-providers/standalone/overview.md)**（容器镜像与单应用/会话模式入口另见 [容器与 Docker 集群入口](../deployment/resource-providers/standalone/docker.md)）
- **[YARN 部署](../deployment/resource-providers/yarn.md)**（支持 `flink yarn-session` / `flink yarn-application`、WebHDFS 二进制暂存及原生 Java Hadoop `hrpc` v9 + SASL Token 直连）
- **[Native Kubernetes 部署](../deployment/resource-providers/native_kubernetes.md)**（支持 `flink kubernetes-session` / `flink kubernetes-application`、HTTPS `rustls` 客户端及 TaskManager Pod Watch 自动补建）
- **[配置项全量手册](../deployment/config.md)**（涵盖进程 TOML、Spillable / RocksDB / ForSt 状态后端、外部 GPU 资源与网络 Shuffle 全部参数）

---

### 5.4 日志位置、监控指标与常见报错排查

#### 1. 日志位置与查看方式

- **直接运行原生二进制**：`flink-jobmanager` 与 `flink-taskmanager` 使用 `tracing` 输出结构化日志，过滤级别优先读取环境变量 `RUST_LOG`（例如 `RUST_LOG=info,flink_cluster=debug`），其次读取 TOML 中的 `log.level`（默认 `"info"`）。后台启动时请直接查阅重定向落盘的主机日志文件（如 `/tmp/rust-flink-quickstart/logs/jm.log` 与 `tm1.log`）。
- **使用 `flink-dist` 脚本启动**：日志默认追加写入 `$FLINK_LOG_DIR/flink-jobmanager.log` 与 `$FLINK_LOG_DIR/flink-taskmanager.log`（`FLINK_LOG_DIR` 默认为 `$FLINK_HOME/log`）。
- **通过官方 Web UI / REST 查看**：打开 `/#/job-manager/log`、TaskManager 详情的 `Logs` 页签，或执行 `curl "http://127.0.0.1:18085/jobmanager/log?tail=200&maxBytes=65536"`（注：内置监控后端的该端点返回实时集群与槽位活动摘要，排查底层操作系统或子进程崩溃栈请以主机进程日志文件为准，详见 [嵌入式 Web UI](../ops/debugging/web_ui.md#数据来源与限制)）。

#### 2. 监控指标与 Prometheus 抓取入口

- **REST 实时指标端点**：支持 `GET /jobmanager/metrics?get=taskSlotsAvailable,taskSlotsTotal,numRegisteredTaskManagers,numRunningJobs`、`GET /taskmanagers/:tmid/metrics`、`GET /jobs/:jobid/metrics` 以及算子子任务聚合指标 `/jobs/:jobid/vertices/:vertexid/subtasks/metrics`（含 `min`/`max`/`avg`/`sum`/`skew`）。
- **Prometheus HTTP 抓取入口**：在集成 [`flink-metrics`](../ops/metrics.md#prometheus-http-导出器m11) 的应用中绑定 `PrometheusHttpExporter`（`PrometheusExporterConfig` 默认地址 `127.0.0.1:9249`），即可由 Prometheus 直接抓取 `http://127.0.0.1:9249/metrics`（Prometheus `0.0.4` 文本格式）并通过 `GET /healthz` 探活；同时支持 OpenTelemetry OTLP HTTP（默认 `http://127.0.0.1:4318/v1/metrics`）、StatsD UDP（默认 `127.0.0.1:8125`）与进程内 JMX HTTP 桥（`GET /jmx`）。

#### 3. 常见高频报错排查表

| # | 现象 / 报错关键字 | 真实触发根因 | 排查与解决命令 |
| :-: | :--- | :--- | :--- |
| **1** | 启动 JM/TM 后打印 `Flink M0 bootstrap complete` 立即退出，或报 `Address already in use` | ① 未传 `--serve` 且 TOML 未设 `cluster.serve = true`，进程执行完引导自检后正常退出；<br>② 默认端口（RPC `6123` / REST `8081`）或自定义端口已被旧实例占用。 | ① 启动命令加上 `--serve` 或在 TOML 写入 `cluster.serve = true`；<br>② 执行 `ss -ltnp \| grep -E '6123\|8081\|18085'` 定位并停止冲突进程，或用 `--rest-addr` / `rest.port` 更换端口。 |
| **2** | 浏览器打开 Web UI 显示简版单页而非官方 Apache Flink 2.0.0 Angular 控制台 | `WebUiConfig::discover()` 按 6 级路径均未找到含 `index.html` 的 `web-dashboard` 目录（如脱离源码目录运行二进制且未设环境变量），自动触发无损降级返回内嵌 `dashboard.html` 兜底页。 | 将仓库 `crates/flink-runtime-web/web-dashboard` 拷贝至 `flink-jobmanager` 同级目录，或在启动前执行 `export FLINK_WEB_UI_DIR=/path/to/web-dashboard` 后重启 JM。 |
| **3** | 提交或预览 `.jar` 报 `FLINK_JVM_BRIDGE_JAR not found`、`FLINK_DIST_LIB_DIR not found` 或 `Cannot start JAR extractor` | 运行存量 Java JAR 时未安装 JDK 17+，或脱离仓库根目录部署时未配置桥接包与 Flink 2.0 `lib/` 目录。 | 检查 `java -version` 确认 JDK `17+`，显式导出 `FLINK_JAVA_HOME`、`FLINK_JVM_BRIDGE_JAR`（指向 `flink-jvm-bridge.jar`）和 `FLINK_DIST_LIB_DIR`（指向 `flink-2.0.0/lib`）。 |
| **4** | Web UI 上传 `.jar` 返回 **`HTTP 400 Bad Request`**（或 `HTTP 413`），CLI 报 `ZipException` | ① `.jar` 文件下载截断或损坏，被 `POST /jars/upload` 的 `unzip -tqq` ZIP/CRC 预检拦截返回 `400`（不会影响集群健康）；<br>② 上传包超出仓库 `64` 文件 / `32 MiB` 配额返回 `413`；<br>③ JAR 内 `MANIFEST.MF` 无 `program-class` / `Main-Class` 且未指定入口类。 | ① 本地执行 `unzip -t your-job.jar` 校验归档并重新打包；<br>② 在 Web UI 删除历史无用 JAR 释放配额；<br>③ CLI 添加 `-c com.example.MainClass` 或在 Web UI 填写 `Entry Class`。 |
| **5** | 提交作业报可用槽位不足，或 TM 启动 10 秒后报连接失败退出 | ① 集群当前 `slots-available` 小于作业请求的 `parallelism`；<br>② `tm1.toml` 中的 `jobmanager.rpc.address` / `jobmanager.rpc.port` 与 JM 实际监听端口不一致，或 JM 尚未就绪。 | ① 执行 `curl -fsS http://<jm-rest>/overview` 查看 `slots-available`，调大 `taskmanager.numberOfTaskSlots`、扩容 TM 或通过 `-p` 降低作业并行度；<br>② 核对 JM 与 TM 配置中的 `jobmanager.rpc.port` 完全一致，先启动 JM 再启动 TM。 |
| **6** | Checkpoint / Savepoint 失败，报权限错误、目录冲突或 `savepoint contains unmapped operator state` | ① JM 进程对 `checkpoint.dir` 或 Savepoint 目标目录无写权限（`ErrorCode::Io`）；<br>② Savepoint 目标目录与 `checkpoint.dir` 重叠（`ErrorCode::Config` 禁止重叠）；<br>③ 恢复时修改了算子拓扑导致旧算子状态无法映射。 | ① 为 `checkpoint.dir` 与 Savepoint 分别创建独立且 JM 进程具备 `rwx` 权限的目录（多机 HA 需位于共享存储）；<br>② 确认旧状态可安全忽略时，在 `flink run -s <path>` 后添加 `-n`（`--allowNonRestoredState`）。 |
