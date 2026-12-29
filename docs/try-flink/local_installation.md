# 本地环境与快速入门

本页介绍如何在本地检查 Rust-Flink 工作区、用 WordCount 核对计算结果，以及启动和停止 JobManager 与 TaskManager。M12 还提供[发行版打包与本地启停](#发行版打包与本地启停flink-dist)和[作业工程脚手架](#作业工程脚手架flink-quickstart)。运行 WordCount 测试、原版对照脚本或脚手架示例时，无需预先启动集群。

## 准备环境

除非另有说明，以下命令均在工作区根目录 `/workspace/rust-flink` 下执行。

| 用途 | 环境要求 |
| --- | --- |
| 检查、测试和运行 Rust-Flink | Rust 1.85 及以上版本和 Cargo。根目录的 [Cargo.toml](../../Cargo.toml) 声明了 `rust-version = "1.85"` 和 `edition = "2021"`。 |
| 运行原版对照 | Bash、仓库随附的 `tools/jdk` 和 `tools/flink-2.0.0`。[JDK 版本文件](../../tools/jdk/release)标明这是 Linux x86_64 的 Eclipse Temurin JDK 17，`JAVA_VERSION="17.0.21.1"`。 |
| 打包和运行 Rust-Flink 发行版 | 打包和解压需要支持 gzip 的系统 `tar`。启停脚本使用 Bash，后台进程管理还需要 `nohup` 以及支持 `lstart` 和 `stat` 的 `ps`。 |

## 检查工作区并运行测试

```bash
cargo check --workspace
cargo test --workspace
```

要单独运行跨 crate 集成测试，可以执行以下命令。

```bash
cargo test -p flink-it
```

每个测试进程首次通过 [`resolve_cluster_binary`](../../crates/flink-it/src/cluster_harness.rs) 查找 JobManager 或 TaskManager 时，都会调用 Cargo 构建对应的二进制。后续查找会复用同一构建目录中的文件，文件缺失时重新构建。构建失败时测试报错，不会回退到旧文件。

> **里程碑进度**　M10 全量里程碑已正式签收，覆盖[工作区](../../Cargo.toml)的 37 个 crate。141 个测试套件中，1,180/1,180 项测试通过（0 失败、0 忽略）。签收时 `crates/` 下全部 `.rs` 文件共 161,931 行 Rust。M11 全量里程碑已正式签收（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。多进程启动步骤见 [Standalone 集群部署](../deployment/resource-providers/standalone/overview.md)。

## 核对 WordCount 结果

先运行 Rust 侧的 WordCount 测试。

```bash
cargo test -p flink-it --test m1_golden wordcount_matches_streaming_updates_and_batch_totals
```

测试通过 `StreamOperatorTestHarness` 逐词处理[输入文本](../../tools/wordcount_golden_input.txt)。每处理一次同一个词，流式输出中的计数就增加 1。处理完全部输入后，测试从键控状态中取出每个词的最终计数，与[期望词频](../../tools/wordcount_golden_expected.tsv)核对。例如，`flink` 的流式计数应依次为 1、2、3、4、5，最终计数为 5。

### 使用 Apache Flink 2.0.0 对照

```bash
bash tools/run_flink2_oracle.sh
```

[对照脚本](../../tools/run_flink2_oracle.sh)加载 [`tools/env.sh`](../../tools/env.sh)，将 `JAVA_HOME` 设为 `/workspace/rust-flink/tools/jdk`，将 `FLINK_HOME` 设为 `/workspace/rust-flink/tools/flink-2.0.0`，并把 `$JAVA_HOME/bin` 和 `$FLINK_HOME/bin` 依次放在 `PATH` 开头。这两个目录使用绝对路径。

脚本先输出 `$FLINK_HOME/bin/flink --version` 的结果。若结果不以 `Version: 2.0.0,` 开头，脚本会输出 `Expected Apache Flink 2.0.0` 并退出。版本匹配后，脚本在本地以并行度 1（`-t local -p 1`）运行两次 `examples/streaming/WordCount.jar`。

| 执行模式 | 对输出的检查 |
| --- | --- |
| `BATCH` | 每个词只能出现一行，计数为正整数。 |
| `STREAMING` | 按输出文件的分片顺序读取更新。每个词的计数必须从 1 开始，每次增加 1。 |

两次运行均读取 `tools/wordcount_golden_input.txt`。脚本将每个词和它的最终计数用制表符分隔，按词排序，再用 `diff -u` 与 `tools/wordcount_golden_expected.tsv` 比较。[Rust 测试](../../crates/flink-it/src/golden.rs)也使用这两个文件。每种模式比对成功后，脚本分别输出以下消息。

```text
BATCH WordCount matches the M1 golden counts.
STREAMING WordCount matches the M1 golden counts.
```

运行期间的日志、临时文件和结果放在 `tools/` 下的临时目录中，脚本退出时会删除该目录。

## 启动和停止本地进程

Cargo 根据 [`flink-jobmanager.rs`](../../crates/flink-cluster/src/bin/flink-jobmanager.rs) 和 [`flink-taskmanager.rs`](../../crates/flink-cluster/src/bin/flink-taskmanager.rs) 的文件名确定二进制名称。两个入口都调用 `bootstrap`，接受一个可选的 TOML 文件路径和 `--serve`，两者顺序任意。

### 检查引导流程

```bash
cargo run -p flink-cluster --bin flink-jobmanager
cargo run -p flink-cluster --bin flink-taskmanager
```

未指定 `--serve` 且未启用 `cluster.serve` 时，程序初始化日志，输出 `Flink M0 bootstrap complete` 后退出，不绑定 RPC 端口。日志过滤优先使用环境变量 `RUST_LOG`，其次使用 TOML 中的 `log.level`，默认值为 `info`。引导和就绪消息使用 `INFO` 级别。若过滤掉该级别，[引导入口](../../crates/flink-cluster/src/lib.rs)仍会把引导完成消息写入标准错误。

### 启动 JobManager

要让进程常驻，请使用 `--serve`，或在 TOML 中设置 `cluster.serve = true`。两种方式都会启动 Tokio 的 `current_thread` 运行时。在第一个终端中执行以下命令。

```bash
cargo run -p flink-cluster --bin flink-jobmanager -- --serve
```

JobManager 在 `jobmanager.rpc.address:jobmanager.rpc.port`（默认 `127.0.0.1:6123`）绑定 `TcpRpcService`，启动 `DistributedResourceManager` 和 `DistributedJobMaster`。资源管理器使用 `heartbeat.timeout` 检测心跳超时，默认值为 3000 ms。

JobMaster 在收到作业提交请求时为该作业创建检查点存储。配置了 `checkpoint.dir` 时，使用位于 `<checkpoint.dir>/<job id>` 的 `FsCompletedCheckpointStore`。未配置时，使用内存中的 `StandaloneCompletedCheckpointStore`。两者都为每个作业保留 ID 最大的 2 个已完成检查点。

### 启动 TaskManager

看到 `Flink JobManager ready` 后，在第二个终端中执行以下命令。

```bash
cargo run -p flink-cluster --bin flink-taskmanager -- --serve
```

TaskManager 在 `taskmanager.rpc.address:taskmanager.rpc.port`（默认 `127.0.0.1:0`）绑定自己的 RPC 服务。端口 `0` 表示由操作系统分配可用端口。随后，TaskManager 解析 JobManager 地址，通过 `ClusterLeaders::discover` 查找端点。若发现失败且仍在 10 秒的重试窗口内，TaskManager 会等待 100 ms 再试。单次连接和 `get_leaders` 调用各有独立的超时限制，发现过程的总耗时可能超过 10 秒。

发现端点后，TaskManager 启动 `DistributedTaskExecutor`，向资源管理器注册，随后记录 `Flink TaskManager ready`。默认提供 2 个任务槽（`taskmanager.numberOfTaskSlots`），心跳间隔为 250 ms（`heartbeat.interval`）。如果发现失败，请检查 JobManager 是否已就绪，以及两端使用的 JobManager 地址和端口是否一致。自定义 TOML 示例见[配置参考](../deployment/config.md)。

> **提交作业**　看到两条就绪消息后，可通过 [`flink` CLI 或 REST API 提交作业图](../deployment/cli.md#提交作业)。常驻 JobManager 默认在 `127.0.0.1:8081` 提供 [REST API v1 和 Web UI](../deployment/cli.md#选择服务端)。上文的原版 WordCount 脚本在独立的 JVM 中运行。

### 停止进程

在两个终端中分别按 `Ctrl-C`。在 Unix 上也可以向进程发送 `SIGTERM`。收到关闭信号后，进程关闭 RPC 服务并退出。

## 发行版打包与本地启停（`flink-dist`）

[`flink-dist`](../../crates/flink-dist/src/lib.rs) 提供组装目录、打包、解压和校验发行版的 Rust API。已有发行目录时，可直接[使用脚本启停集群](#使用脚本启停集群)。

在一台机器上启动本地会话集群，需要 `flink-jobmanager` 和 `flink-taskmanager` 两个原生程序。若要用命令行列出作业，还需提供 `flink`。可以在[打包时](#打包解压和校验)把程序放入 `lib/`，也可以在启动时用 [`FLINK_BIN_DIR`](#脚本环境变量) 指向预编译程序所在的目录。组装发行目录不会编译这些程序。

### 组装发行目录

[`DistributionConfig`](../../crates/flink-dist/src/config.rs) 定义发行名称、版本、预编译程序来源及配置覆盖项。默认发行名称为 `rust-flink`，`version` 和 `flink_compat_version` 均为 `2.0.0`，`rust_flink_version` 取自 crate 的包版本。

[`DistributionBuilder::assemble`](../../crates/flink-dist/src/builder.rs) 直接将指定目录作为发行根目录，返回包含 `root_dir` 和 `manifest` 的 `AssembledDistribution`。目标应为新目录或空目录。显式设置 `overwrite = true` 会替换整个目标目录。下面是组装到 `rust-flink-2.0.0` 时的默认布局。

```text
rust-flink-2.0.0/
├── bin/
│   ├── start-cluster.sh
│   ├── stop-cluster.sh
│   ├── jobmanager.sh
│   ├── taskmanager.sh
│   ├── flink
│   ├── sql-client.sh
│   └── sql-gateway.sh
├── conf/
│   ├── config.yaml
│   └── config.toml
├── lib/
│   └── README.txt
├── examples/
│   ├── README.txt
│   └── hello.sql
├── log/
├── VERSION
└── manifest.json
```

`bin/` 下的 [7 个启动脚本](../../crates/flink-dist/src/scripts.rs)始终生成。默认的 `binary_source_dir` 为 `None`，发行包不含原生可执行文件。可以在启动前将 `FLINK_BIN_DIR` 设为已有程序的目录。

| 脚本 | 调用的程序或脚本 |
| --- | --- |
| `bin/start-cluster.sh` | 依次启动 `jobmanager.sh` 和 `taskmanager.sh`。 |
| `bin/stop-cluster.sh` | 依次停止 TaskManager 和 JobManager。 |
| `bin/jobmanager.sh` | `flink-jobmanager` |
| `bin/taskmanager.sh` | `flink-taskmanager` |
| `bin/flink` | 原生 `flink` CLI |
| `bin/sql-client.sh` | `flink-sql-client` |
| `bin/sql-gateway.sh` | `flink-sql-gateway` |

指定 `binary_source_dir` 后，构建器会把其中已有的上述五个程序以及 `flink-yarn-am` 复制到 `lib/`。要确保某个程序随包发布，请把它的文件名加入 `required_binaries`，缺少文件时组装会失败。还可通过 `extra_lib_files` 和 `extra_example_files` 分别向 `lib/` 和 `examples/` 添加文件。

### 核对发行配置

`conf/config.yaml` 和 `conf/config.toml` 从同一组[默认值](../../crates/flink-dist/src/config.rs)和 `config_overrides` 生成。原生管理进程通过脚本读取 TOML。手工调整配置时，请同步维护两份文件。

| 用途 | 发行版写入的键和默认值 |
| --- | --- |
| JobManager RPC | `jobmanager.rpc.address` 为 `127.0.0.1`，`jobmanager.rpc.port` 为 `6123`。 |
| REST 和 Web UI | `rest.address` 为 `127.0.0.1`，`rest.port` 为 `8081`。 |
| 每个 TaskManager 的任务槽 | `taskmanager.numberOfTaskSlots` 为 `1`。直接启动原生进程且未设置该键时，默认有 `2` 个槽。 |
| 作业示例设置 | `parallelism.default` 为 `1`，`state.backend.type` 为 `hashmap`，`execution.checkpointing.interval` 为 `3min`。 |

最后一行随发行版写入配置文件。仅启动管理进程不会据此为作业设置并行度、创建状态后端或开启周期检查点。各进程实际读取的键见[配置参考](../deployment/config.md#进程读取的配置项)。

### 打包、解压和校验

下面的片段假定 `target/release` 已有两个管理进程和 CLI 的可执行文件。在返回 `rh_common_error::Result<()>` 的函数中调用 [`DistributionArchive`](../../crates/flink-dist/src/archive.rs)，即可生成 `.tar.gz` 归档并在新目录中解压。

```rust
use flink_dist::{DistributionArchive, DistributionBuilder, DistributionConfig};

let config = DistributionConfig {
    binary_source_dir: Some("target/release".into()),
    required_binaries: vec![
        "flink-jobmanager".into(), "flink-taskmanager".into(), "flink".into(),
    ],
    ..Default::default()
};
let dist = DistributionBuilder::new(config).assemble("rust-flink-2.0.0")?;
let archive = DistributionArchive::pack_tar_gz(&dist.root_dir, "rust-flink.tar.gz")?;
let root = DistributionArchive::extract_tar_gz(&archive.archive_path, "unpacked")?;
let manifest = DistributionArchive::verify_extracted(&root)?;
assert_eq!(manifest.root_dir_name, "rust-flink-2.0.0");
assert_eq!(manifest.scripts.len(), 7);
for program in ["flink-jobmanager", "flink-taskmanager", "flink"] {
    assert!(manifest.binaries.iter().any(|name| name == program));
}
assert_eq!(manifest, dist.manifest);
```

1. `pack_tar_gz` 先校验发行目录，再调用系统 `tar` 打包。归档路径必须位于发行目录之外。返回的 `ArchiveInfo` 包含归档路径、顶层目录名和归档字节数。
2. `extract_tar_gz` 要求目标目录不存在或为空。归档只能有一个顶层目录，只接受普通文件和目录，拒绝越界路径和链接。解压内容先在临时目录通过校验，再发布到目标目录。本例返回的发行根目录为 `unpacked/rust-flink-2.0.0`。
3. `verify_extracted` 从发行根目录读取 [`DistributionManifest`](../../crates/flink-dist/src/manifest.rs)，检查根目录名、标准布局、`VERSION`、文件清单、大小及逐文件的 [IEEE CRC-32](../../crates/flink-dist/src/checksum.rs)。Unix 上还会检查脚本和程序的执行权限。`manifest.json` 本身不计入文件摘要。

`DistributionManifest::read_from` 只读取清单。若要检查已解压的目录，请将包含 `manifest.json` 的那一级目录传给 `verify_extracted`。清单中的 `scripts` 和 `binaries` 分别列出启动脚本和随包发布的原生程序。`files` 为每个文件记录相对路径 `path`、大小 `size_bytes`、八位小写十六进制校验值 `crc32` 和可执行标记 `executable`。

例如，将 `examples/hello.sql` 中的 `SELECT 1;` 改为 `SELECT 2;` 后，文件大小不变，但 CRC-32 校验会失败。若需要定制发行包，请在组装前设置 `config_overrides` 或添加额外文件，重新生成清单后再打包。

请在首次启动前校验。默认的 `log/` 为空，运行时新增的日志、PID 文件及手工修改的配置都会使目录与原清单不一致。CRC-32 用于检测文件损坏，不能验证发布者身份。

如需在运行后再次校验原发行目录，可在启动前将日志和 PID 文件放到发行目录之外。例如，在工作区根目录中设置以下变量，并在同一终端完成启停。

```bash
export FLINK_LOG_DIR="$PWD/run/log"
export FLINK_PID_DIR="$PWD/run/pids"
```

### 使用脚本启停集群

上例已将两个管理进程和 CLI 打包到 `lib/`，可直接启动。如果使用默认配置组装的发行包，且原生程序已放在工作区的 `target/release/`，请先在工作区根目录执行 `export FLINK_BIN_DIR="$PWD/target/release"`。

从工作区根目录进入解压后的发行目录。若已手工设置过 `FLINK_HOME`，请先确认它指向本次解压的 Rust-Flink 目录。

```bash
cd unpacked/rust-flink-2.0.0
bin/start-cluster.sh
bin/jobmanager.sh status
bin/taskmanager.sh status
```

[启动脚本](../../crates/flink-dist/src/scripts/start-cluster.sh)先检查 JobManager，若未运行则启动它，然后启动 TaskManager。如果 TaskManager 启动命令失败，脚本只会停止本次新启动的 JobManager。`status` 检查 PID 和进程启动时间。要确认 TaskManager 已完成注册，可等待日志中出现 `Flink JobManager ready` 和 `Flink TaskManager ready`，再查看[集群概况](../deployment/cli.md#web-ui-与集群概况)。

```bash
curl http://127.0.0.1:8081/overview
```

使用发行版默认配置且尚未提交作业时，响应中的 `taskmanagers`、`slots-total` 和 `slots-available` 应均为 `1`。可以列出作业，然后停止集群。

```bash
bin/flink list
bin/stop-cluster.sh
```

`bin/flink list` 默认连接 `127.0.0.1:8081`，使用其他 REST 地址时可运行 `bin/flink -m HOST:PORT list`。

[停止脚本](../../crates/flink-dist/src/scripts/stop-cluster.sh)先停止 TaskManager，再停止 JobManager。两个[管理脚本](../../crates/flink-dist/src/scripts/manager.sh)支持以下操作。

| 操作 | 行为 |
| --- | --- |
| `start` | 后台启动，将输出追加到日志文件。已在运行时返回成功，不重复启动。 |
| `start-foreground` | 在前台执行原生进程，不生成后台 PID 文件。 |
| `status` | 根据 PID 和启动时间检查后台进程。运行中返回 `0`，已停止返回 `1`。 |
| `stop`、`stop-all` | 向该脚本记录的进程发送 `SIGTERM`。等待约 10 秒后进程仍在运行则报错。 |

启动时脚本自动传入 `--serve`。若没有额外参数或第一个参数以 `-` 开头，脚本会在 `$FLINK_CONF_DIR/config.toml` 存在时传入该文件。要使用[自定义 TOML 文件](../deployment/config.md#指定配置文件)，请把路径放在启动动作之后的第一个参数位置，例如 `bin/jobmanager.sh start-foreground /workspace/rust-flink/flink.toml`。

如果两个进程共用一份配置，也可以在集群停止后执行 `bin/start-cluster.sh /workspace/rust-flink/flink.toml`。该脚本把参数传给本次启动的两个管理脚本。已在运行的进程不会重新读取配置。若改了 REST 端口，请同步修改 `curl` 的地址和 `bin/flink -m` 的参数。

如果提供了 `flink-sql-client`，可在发行根目录运行 `bin/sql-client.sh -f examples/hello.sql`，在嵌入模式执行 `SELECT 1;`。`bin/sql-gateway.sh` 需要另行提供可执行文件 `flink-sql-gateway`。

### 脚本环境变量

[公共脚本](../../crates/flink-dist/src/scripts/common.sh)在变量未设置或为空时使用下列默认值。启动、查询状态和停止时应使用同一组目录。

| 变量 | 默认值 | 用途 |
| --- | --- | --- |
| `FLINK_HOME` | 解析符号链接后脚本所在目录的上一级 | 发行根目录。 |
| `FLINK_BIN_DIR` | `$FLINK_HOME/bin` | 优先查找原生程序的目录。可指向发行包外的预编译程序目录。 |
| `FLINK_CONF_DIR` | `$FLINK_HOME/conf` | 管理进程的 `config.toml` 所在目录。 |
| `FLINK_LOG_DIR` | `$FLINK_HOME/log` | 后台进程的 `flink-jobmanager.log` 和 `flink-taskmanager.log` 所在目录。 |
| `FLINK_PID_DIR` | `$FLINK_LOG_DIR` | 存放 `.pid` 文件、对应的 `.pid.start` 启动时间文件和操作期间的锁目录。 |

[程序查找逻辑](../../crates/flink-dist/src/scripts/resolve.sh)先检查 `$FLINK_BIN_DIR/<程序名>`，再检查 `$FLINK_HOME/lib/<程序名>`，并跳过脚本自身。若脚本以状态码 `127` 退出，请检查相应文件是否存在并具有执行权限。更多示例见[发行版打包与启停测试](../../crates/flink-dist/tests/dist_packaging.rs)。

## 作业工程脚手架（`flink-quickstart`）

[`flink-quickstart`](../../crates/flink-quickstart/src/lib.rs) 可以在内存中预览工程，也可以直接在本地目录生成独立的 Rust 作业。两种内置 [`QuickstartTemplate`](../../crates/flink-quickstart/src/template.rs) 使用相同的三条水果销售记录，便于比较两种 API。

| 模板 | 示例与预期结果 |
| --- | --- |
| [`DataStreamV2`](../../crates/flink-quickstart/src/templates/datastream_v2.rs)（`datastream-v2`） | 用 `ExecutionEnvironment` 创建数据流，按水果名称 `key_by` 后调用 `reduce`，依次输出 `apple: 2`、`pear: 1` 和 `apple: 5`。 |
| [`TableSql`](../../crates/flink-quickstart/src/templates/table_sql.rs)（`table-sql`） | 用 `TableEnvironment` 和 Table API 筛选 `units > 1` 的记录，计算 `units * 2` 并命名为 `revenue`。结果中有两行 `apple`，收入分别为 `4` 和 `6`。 |

### 预览和生成工程

使用 [`QuickstartConfig::new`](../../crates/flink-quickstart/src/config.rs) 指定包名和模板。包名须以 ASCII 字母开头，可包含 ASCII 字母、数字及不连续的 `-` 或 `_`，不能以 `-` 结尾或使用 Rust 关键字。新工程的默认版本为 `0.1.0`，可用 `with_version` 修改。

若模板名称来自字符串，可用 `QuickstartTemplate::from_name` 解析。`datastream-v2` 和 `DataStreamV2` 选择流处理模板，`table-sql` 和 `TableSql` 选择 Table API 模板。其他名称返回 `ErrorCode::Config`。

以下片段分别预览两个模板，再将工程写入 `fruit-stream/` 和 `fruit-table/`。两个工程都通过工作区路径引用本地 crate。

```rust
use flink_quickstart::{GeneratedProject, QuickstartConfig, QuickstartGenerator, QuickstartTemplate};

for (name, template) in [
    ("fruit-stream", QuickstartTemplate::DataStreamV2),
    ("fruit-table", QuickstartTemplate::TableSql),
] {
    let config = QuickstartConfig::new(name, template)
        .with_rust_flink_workspace("/workspace/rust-flink");
    let preview = QuickstartGenerator::render_files(&config)?;
    println!("{}", preview["src/main.rs"]);
    let project: GeneratedProject = QuickstartGenerator::generate(&config, name)?;
    assert_eq!(project.files.len(), 4);
    for (path, expected) in preview {
        assert_eq!(std::fs::read_to_string(project.root_dir.join(path))?, expected);
    }
}
```

[`QuickstartGenerator::render_files`](../../crates/flink-quickstart/src/generator.rs) 只返回相对路径到文件内容的映射。`generate` 要求目标为本地新目录或空目录。若指定 `with_overwrite(true)`，生成器逐个原子替换四个模板文件，保留其他文件。已有的 `src/main.rs` 也会被替换。

`with_rust_flink_workspace` 接受绝对路径或相对路径，传入的目录应包含 `crates/`。相对路径以**生成的 `Cargo.toml` 所在目录**为基准。例如，`fruit-stream/` 与 `rust-flink/` 位于同一父目录时，传入 `../rust-flink`，生成的 `flink-datastream` 依赖路径为 `../rust-flink/crates/flink-datastream`。预览不会检查该路径是否存在。省略工作区路径时，依赖使用 `flink-quickstart` 的包版本，所用 Cargo 注册表需提供相应的 crate。

### 查看生成结果

[`GeneratedProject`](../../crates/flink-quickstart/src/generator.rs) 记录 `root_dir`、`package_name`、`version`、`template` 和相对路径列表 `files`。可以用以下方法取得四个文件的路径。

| 文件 | 路径方法 | 内容 |
| --- | --- | --- |
| `Cargo.toml` | `manifest_path()` | Rust 2021 包信息、所选模板的依赖和独立的 `[workspace]`。 |
| `src/main.rs` | `main_rs_path()` | 作业入口、有限输入和结果输出逻辑。 |
| `conf/config.yaml` | `config_yaml_path()` | 部署示例配置，包括流水线名称、JobManager 地址、REST 端口 `8081`、默认并行度 `1` 和检查点间隔 `30s`。 |
| `README.md` | `readme_path()` | 工程布局、依赖来源、构建和运行方法及预期结果。 |

`DataStreamV2` 依赖 `flink-datastream` 和 `rh-common-error`。`TableSql` 依赖 `flink-table-api`、`flink-table-common` 和 `rh-common-error`。生成器只写出工程文件，不会构建或提交作业。

进入 `fruit-stream/` 或 `fruit-table/` 目录，按 `README.md` 中的步骤运行示例。两个模板都在本地处理有限输入，无需启动会话集群，也不会自动加载 `conf/config.yaml`。完整的预览、文件内容和覆盖行为见[工程生成测试](../../crates/flink-quickstart/tests/generation.rs)。

[M12 验收报告](../compatibility/flink-2.0-feature-test-report.md#step1-与-step2-单-crate-架构复核)记录了 `flink-dist` 的 23/23 项和 `flink-quickstart` 的 18/18 项测试结果。另有[端到端测试](../compatibility/flink-2.0-feature-test-report.md#step3-端到端验收)验证 Unix 会话集群的启停和端口释放，并逐文件比较两套模板的预览与生成结果。工程生成测试未编译或运行生成的作业。

## 分布式运行的实现范围

| 状态 | 范围 |
| --- | --- |
| 已实现（M2 已签收） | `DistributedClusterClient` 可以列出已注册的执行器、提交并行计数作业、触发检查点和查询作业状态。`TcpTaskExecutorGateway` 实现了 `TaskExecutorGateway`，用于远程部署和取消计数任务、传递检查点请求和通知。 |
| 已实现（M5-Step1 已签收） | 可通过 [`flink` CLI](../deployment/cli.md) 列出作业、触发保存点和取消作业。`PATCH /jobs/:id?mode=cancel` 调用原生 `cancel_job` RPC，作业进入 `JobStatus::Canceled` 并释放任务槽（Slot）。 |
| 作业提交（M8 已签收） | [`DistributedClusterClient::submit_job`](../../crates/flink-runtime-control/src/distributed.rs) 仍只接收 `DistributedJobSpec`。通用 `JobGraph` 可通过 [CLI 或 REST 会话入口](../deployment/cli.md#提交作业)提交，也可由[单应用入口](../deployment/cli.md#启动单个应用)加载。支持的算子与执行范围见 [JobGraph 格式与执行限制](../deployment/cli.md#jobgraph-格式与执行限制)。[本地流式 WordCount 示例](../../examples/README.md)使用进程内调度器。 |
| 仅 Trait 占位 | [`DispatcherGateway`](../../crates/flink-runtime-control/src/gateway.rs) 和 [`IntegrationHarness`](../../crates/flink-it/src/lib.rs) 定义了提交作业等接口，尚无实现类型。 |

## 集成测试覆盖范围

`crates/flink-it/tests/` 下的集成测试按场景划分。可按文件名查找输入、断言和故障注入方式。

| 测试文件 | 覆盖内容 |
| --- | --- |
| [`m1_golden.rs`](../../crates/flink-it/tests/m1_golden.rs) | WordCount 逐次更新和最终计数、空闲通道与水位线、滚动窗口、两类定时器及调整并行度后的恢复。 |
| [`workspace_contract.rs`](../../crates/flink-it/tests/workspace_contract.rs) | TOML 读取、状态描述符、状态投影序列化、检查点确认去重和键组交集。 |
| [`async_state.rs`](../../crates/flink-it/tests/async_state.rs) | 为 ForSt 执行器传入测试替身 `EchoDatabase`，检查命名空间、同键请求排队与释放、跨键批处理和 epoch 顺序。 |
| [`chaos.rs`](../../crates/flink-it/tests/chaos.rs) | 心跳 RPC 丢弃、网络接收重复的注入规则和过期令牌拒绝。 |
| [`m2_process_smoke.rs`](../../crates/flink-it/tests/m2_process_smoke.rs) | 两个二进制读取 TOML 后记录引导消息并退出，以及 Unix 子进程的强制终止与回收。 |
| [`m2_rpc_and_checkpoint_store.rs`](../../crates/flink-it/tests/m2_rpc_and_checkpoint_store.rs) | TCP 调用复用、错误与故障传播、令牌更换、检查点淘汰和重启后恢复。 |
| [`m2_tcp_credit_and_rocksdb.rs`](../../crates/flink-it/tests/m2_tcp_credit_and_rocksdb.rs) | Credit 耗尽与归还、记录顺序、SST 复用与清理、乱序确认和检查点被拒后的恢复。 |
| [`m2_distributed_failover.rs`](../../crates/flink-it/tests/m2_distributed_failover.rs) | 在 Unix 上启动测试程序自身的三个子进程，模拟一个 JobManager 和两个 TaskManager。强制终止一个工作进程，检查未提交数据的重放以及对齐期间中止检查点后的恢复。 |
| [`m8_yarn_and_k8s_protocol_e2e.rs`](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs) | 通过应用入口加载作业图文件，再用独立用例向会话集群提交相同结构的图，核对分支聚合结果。 |
| [`m9_blob_heartbeat_and_compression_e2e.rs`](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs) | 持久化 Blob 重启回读、主动心跳超时后的作业恢复，以及 LZ4 和 Zstd 的 TCP 传输。 |
| [`m9_shuffle_unaligned_and_spillable_e2e.rs`](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) | [批处理 Shuffle](../ops/batch/batch_shuffle.md) 重读、非对齐检查点恢复和可溢写堆状态的跨后端恢复。 |
| [`m12_state_queryable_external_and_dist_e2e.rs`](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) | 保存点离线改写和跨后端恢复、并发 TCP 状态查询、GPU 配额和算子句柄、Unix 下发行包解压与会话集群启停，以及两套脚手架的生成结果。 |

> **注意**　`jobmanager_and_taskmanager_bootstrap_from_toml` 只检查引导模式。随二期 M4-Step1 签收的 [`m3_rest_and_savepoint_e2e.rs`](../../crates/flink-it/tests/m3_rest_and_savepoint_e2e.rs) 通过 `cluster.serve = true` 启动两个常驻进程，检查 JobManager REST 接口和保存点操作。要了解如何通过 Rust 接口提交计数作业和触发检查点，请参阅[分布式控制面测试](../../crates/flink-runtime-control/src/tests/distributed.rs)中的 `distributed_registration_checkpoint_and_completion` 和 `distributed_tm_failure_recovers_exactly_once_from_checkpoint`。

有关状态的保存与恢复，请参阅[状态后端](../ops/state/state_backends.md)。其他主题见[文档首页](../README.md)。
