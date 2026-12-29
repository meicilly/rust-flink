# 快速入门与本地安装

本教程在一台电脑上启动一个独立集群（Standalone），用 SQL 统计六笔订单，再提交一个 Rust 原生作业。最后，你可以选择通过命令行或官方 Web UI 运行已有的 Java Flink 2.0.0 JAR。

第一次体验按第 1 至 5 步操作即可。第 6 步面向已有 JAR 的用户，第 7 步介绍如何停机。需要将程序分发到其他机器时，再按文末的说明用 `flink-dist` 打包。

## 1. 准备环境并从源码构建

请在 **Rust-Flink 源码根目录** 打开 Bash，后续命令在同一个终端中依次执行。本文使用默认的 `target/release` 构建目录，临时配置和日志位于 `/tmp/rust-flink-quickstart`。如果之前练习过，请先确认旧集群已经停止。

| 需要准备的内容 | 用途 |
| --- | --- |
| Linux x86_64 或 macOS，Rust 1.85.1 或更高版本和 Cargo | 编译本地程序，首次构建需能取得依赖 |
| Bash、`curl`、`ps` 和浏览器 | 启停进程、检查服务和查看作业 |
| 可用的本机端口 `16223`、`18085` | 分别供集群内部通信和 REST 接口、Web UI 使用 |
| 支持 gzip 的 `tar`、`nohup`、支持 `lstart` 和 `stat` 的 `ps` | 仅在打包及使用发行版脚本时需要 |

> **Rust-Flink 说明 / 兼容边界**：构建及运行纯 Rust 集群、执行原生作业和 SQL、访问官方 Apache Flink 2.0.0 Web UI 均无需 JDK。只有提取 Java JAR 的作业计划或运行其中的作业时才需要 **JDK 17+**。

构建 JobManager、TaskManager、命令行客户端和 SQL 客户端，检查四个可执行文件是否都已生成。

```bash
cargo build --locked --release \
  -p flink-cluster -p flink-clients -p flink-sql-client --bins

ls -lh target/release/flink-jobmanager target/release/flink-taskmanager \
       target/release/flink target/release/flink-sql-client
```

### 仅体验 Java JAR 时准备运行环境

如计划执行第 6 步，请在**启动集群前**配置好环境，让客户端、JobManager 和 TaskManager 都可以访问 JDK、桥接包和 Apache Flink 2.0.0 运行库。下面使用源码随附的 Linux x86_64 工具。其他平台请先将 `JAVA_HOME` 设为本机的 JDK 17+ 根目录，并从第二行开始执行。

```bash
export JAVA_HOME="$PWD/tools/jdk"
export FLINK_JAVA_HOME="$JAVA_HOME"
export FLINK_JVM_BRIDGE_JAR="$PWD/tools/flink-jvm-bridge/flink-jvm-bridge.jar"
export FLINK_DIST_LIB_DIR="$PWD/tools/flink-2.0.0/lib"

test -x "$FLINK_JAVA_HOME/bin/java" &&
  test -r "$FLINK_JVM_BRIDGE_JAR" &&
  test -d "$FLINK_DIST_LIB_DIR" &&
  echo '已找到 JDK、桥接包和运行库目录'
```

如果在另一个终端提交 JAR，也要在那里设置这些变量。已经运行的进程不会自动获得新变量，修改后请重新启动相关进程。使用网页上传 JAR 时，JobManager 所在机器还需提供 `unzip`。

## 2. 写入两份本地配置

JobManager 负责接受作业和分配资源。TaskManager 通过 RPC 地址注册并提供任务槽。两份配置中的 `jobmanager.rpc` 必须一致。

先创建目录和 JobManager 配置文件 `jm.toml`。

```bash
mkdir -p /tmp/rust-flink-quickstart/{conf,logs,checkpoints}
cat > /tmp/rust-flink-quickstart/conf/jm.toml <<'TOML'
[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[rest]
address = "127.0.0.1"
port = 18085

[checkpoint]
dir = "/tmp/rust-flink-quickstart/checkpoints"
TOML
```

再创建 TaskManager 配置文件 `tm.toml`，设置节点标识和四个任务槽。节点自己的 RPC 端口设为 `0`，由系统选择空闲端口。

```bash
cat > /tmp/rust-flink-quickstart/conf/tm.toml <<'TOML'
[jobmanager.rpc]
address = "127.0.0.1"
port = 16223

[taskmanager]
resource-id = "tm-0"
numberOfTaskSlots = 4

[taskmanager.rpc]
address = "127.0.0.1"
port = 0
TOML
```

这里的 `checkpoint.dir` 决定已完成检查点的存放位置。要定期生成检查点，还需要在作业中设置触发间隔。临时目录适合本次练习，重要的恢复数据应放在可靠的持久存储中。

> **Rust-Flink 说明 / 兼容边界**：直接启动这两个原生进程时，请显式传入 TOML 配置文件。它们不会自动读取 Apache Flink 的 `config.yaml` 或 `flink-conf.yaml`。启动命令须带 `--serve`，也可以在各自的 TOML 中设置 `cluster.serve = true`。两者都省略时，进程完成启动自检后即退出。

## 3. 启动集群并查看官方 Web UI

先启动 JobManager。下面将进程编号和日志分别保存在文件中，最多等待约十秒检查就绪消息。

```bash
./target/release/flink-jobmanager /tmp/rust-flink-quickstart/conf/jm.toml --serve \
  > /tmp/rust-flink-quickstart/logs/jm.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/jm.pid

for i in {1..50}; do
  grep -q 'JobManager ready' /tmp/rust-flink-quickstart/logs/jm.log && break
  sleep 0.2
done
curl -fsS http://127.0.0.1:18085/overview
```

收到集群概览后再启动 TaskManager。此时概览里的工作节点数为零是正常现象。

```bash
./target/release/flink-taskmanager /tmp/rust-flink-quickstart/conf/tm.toml --serve \
  > /tmp/rust-flink-quickstart/logs/tm.log 2>&1 &
echo $! > /tmp/rust-flink-quickstart/tm.pid

for i in {1..50}; do
  grep -q 'TaskManager ready' /tmp/rust-flink-quickstart/logs/tm.log && break
  sleep 0.2
done
curl -fsS http://127.0.0.1:18085/overview
curl -fsS http://127.0.0.1:18085/taskmanagers
./target/release/flink -m 127.0.0.1:18085 list
```

打开 [Apache Flink 2.0.0 Web UI](http://127.0.0.1:18085/#/overview)。在概览页核对资源，在工作节点列表（**Task Managers**）中查看 `tm-0`。初次启动、还没有作业时，`/overview` 应包含以下数值。

| 返回字段 | 预期值 | 含义 |
| --- | ---: | --- |
| `taskmanagers` | 1 | 已注册一个工作节点 |
| `slots-total` | 4 | 该节点提供四个任务槽 |
| `slots-available` | 4 | 全部任务槽都可以分配 |
| `jobs-running` | 0 | 还没有正在运行的作业 |

![Web UI 集群概览示例，两个 TaskManager 共 8 个任务槽，其中 6 个空闲](../assets/screenshots/standalone_webui_overview.png)

`flink` 的 `-m` 参数指向 **REST 地址**。本例用 `18085`，默认值为 `8081`。配置里的 `16223` 是集群内部 RPC 端口，默认值为 `6123`。

> **Rust-Flink 说明 / 兼容边界**：JobManager 直接托管官方 Web UI 的静态文件。从源码根目录启动时会自动查找随附资源。脱离该目录部署时，可在启动前将 `FLINK_WEB_UI_DIR` 指向包含 `index.html` 的完整 `web-dashboard` 目录。如果找不到资源，服务仍可使用，但浏览器会显示简版监控页。

## 4. 用 SQL 统计六笔订单

本例让 `datagen` 生成六条记录，写入本地 JSON 文件，再用同一张文件表读回并按 `active` 分组。每次新建临时目录，重复练习时不会把上次的数据一起算进去。

```bash
SQL_DIR=$(mktemp -d /tmp/rust-flink-sql.XXXXXX)
cat > "$SQL_DIR/orders.sql" <<SQL
CREATE TABLE raw_events (
  id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'datagen',
  'number-of-rows' = '6',
  'seed' = '1'
);

CREATE TABLE event_archive (
  id INT NOT NULL,
  active BOOLEAN,
  amount INT
) WITH (
  'connector' = 'filesystem',
  'path' = 'file://$SQL_DIR/events',
  'format' = 'json'
);

INSERT INTO event_archive
SELECT id, active, amount FROM raw_events;

SELECT active, COUNT(*) AS order_cnt, SUM(amount) AS total_amount
FROM event_archive
GROUP BY active;
SQL

./target/release/flink-sql-client embedded \
  -D sql-client.execution.result-mode=tableau -f "$SQL_DIR/orders.sql"
```

从 `1` 开始生成的金额依次为 1 至 6，奇数行的标志为真，偶数行为假。核对每组的**最后一次更新**即可。若表格带有 `op` 列，`+I` 表示插入，`-U` 撤回旧值，`+U` 给出新值。把同一组每次更新的金额再相加会造成重复统计。

| active | order_cnt | total_amount |
| --- | ---: | ---: |
| `true` | 3 | 9 |
| `false` | 3 | 12 |

![SQL 客户端按 active 分组统计六笔订单的数量和金额](../assets/screenshots/dev_sql_client_cli.png)

两组共六笔，金额合计 21。要执行单条语句，可以使用 `-e 'SELECT 1;'` 代替 `-f`。省略这两个选项会进入交互终端，输入 `QUIT;` 退出。

> **Rust-Flink 说明 / 兼容边界**：`embedded` 模式会在本机空闲端口启动内嵌 SQL 网关，不依赖刚才的 Standalone 集群。这次查询不会出现在该集群的作业列表中。连接已有 SQL 网关时使用 `gateway --endpoint` 和网关的 HTTP 地址，地址末尾无需添加 `/v2`。JobManager 的 REST 端口不能代替 SQL 网关端口。

## 5. 向集群提交 Rust 原生作业

用一个小型作业图（JobGraph）重新计算上一节的总金额。这里把六笔金额直接写进 `values`，无需访问 SQL 会话或读回文件。输入顶点有两个并行子任务，分别累加分到的数值。两条分支各取分区结果的最小值和最大值，最后将它们相加。

```bash
cat > /tmp/rust-flink-quickstart/jobgraph.json <<'JSON'
{
  "schema_version": 1,
  "job_name": "分区极值求和",
  "step_delay_ms": 10,
  "vertices": [
    {"id": "in", "name": "输入", "parallelism": 2, "values": [1, 2, 3, 4, 5, 6]},
    {"id": "low", "name": "分区最小值", "operator": "min"},
    {"id": "high", "name": "分区最大值", "operator": "max"},
    {"id": "out", "name": "合计", "operator": "sum"}
  ],
  "edges": [
    {"source": "in", "target": "low"},
    {"source": "in", "target": "high"},
    {"source": "low", "target": "out"},
    {"source": "high", "target": "out"}
  ]
}
JSON

./target/release/flink -m 127.0.0.1:18085 run \
  --job-graph /tmp/rust-flink-quickstart/jobgraph.json
./target/release/flink -m 127.0.0.1:18085 list
```

输入按下标交替分配，两个分区得到 `1 + 3 + 5 = 9` 和 `2 + 4 + 6 = 12`。这里只有两个分区，因此最小值和最大值相加恰好是总金额 `21`。增加分区后，这种算法就不能用于求总额了。

命令行显示作业编号和状态，不直接打印计算值。默认情况下，客户端会跟踪作业直至结束（示例中显式写入 `"step_delay_ms": 10` 仅用于放慢演示步骤，省略时按集群 `execution.step-delay-ms` 默认 `0` 全速执行）。请在已结束的作业中找到“分区极值求和”，确认状态为 `FINISHED`，再从 Web UI 打开详情，核对图中的四个顶点和两条分支。

如果希望提交后立即返回，可在 `run` 后添加 `-d`。这时应记下作业编号，随后用 `list` 查看实际状态。要在本机直接观察 Rust 程序逐条写出的结果，请继续阅读 [DataStream API 动手实战](../learn-flink/datastream_api.md)。

> **Rust-Flink 说明 / 兼容边界**：Rust DataStream API V2 可以用 `compile_to_job_graph(config)?.to_submission_json()?` 导出版本 1 的 JSON 作业图。这种提交格式能表达拓扑、并行度、数值输入和快照配置，无法把任意 Rust 闭包随文件传给集群。提交 Java JAR 请使用下一步的专用入口。

## 6. 可选，提交已有的 Java Flink 2.0.0 JAR

确认已经完成第 1 步的 JAR 环境准备。下面两种方式任选其一，使用相同的词频统计示例。预览计划时也会调用程序入口，请只使用可信的 JAR。

### 从命令行提交

客户端可以从 JAR 清单中读取入口类。以下命令将默认并行度设为 2，并等待作业结束。

```bash
./target/release/flink -m 127.0.0.1:18085 run -p 2 \
  tools/flink-2.0.0/examples/streaming/WordCount.jar
```

![在命令行提交 WordCount JAR 并查看已完成的作业列表](../assets/screenshots/quickstart_cli_submit_list.png)

如果要指定入口类并传入输入文件，可以改用下面的命令。`-c` 指定入口类，`-d` 让客户端提交后返回，分隔符 `--` 后面的参数交给示例程序。其中 `--input` 是词频统计程序的选项。

```bash
./target/release/flink -m 127.0.0.1:18085 run \
  -c org.apache.flink.streaming.examples.wordcount.WordCount -p 2 -d \
  tools/flink-2.0.0/examples/streaming/WordCount.jar \
  -- --input "$PWD/tools/wordcount_golden_input.txt"
./target/release/flink -m 127.0.0.1:18085 list
```

### 从 Web UI 提交

1. 打开[提交新作业页面](http://127.0.0.1:18085/#/submit)（**Submit New Job**），点击 **+ Add New**，选择本机的 `WordCount.jar`。
2. 展开已上传的文件，把并行度（**Parallelism**）设为 `2`。使用随附示例时可保留默认入口类。清单缺少入口时，在入口类（**Entry Class**）中填写完整类名。
3. 若作业需要参数，在程序参数栏（**Program Arguments**）中填写。首次运行请将保存点路径（**Savepoint Path**）留空。
4. 点击 **Show Plan** 预览执行图，确认输入、转换和输出符合预期。点击 **Submit**，用返回的作业编号核对运行状态。短作业可能很快进入已结束列表。

> **Rust-Flink 说明 / 兼容边界**：提取 JAR 执行计划需要 JDK 17+。可由 Rust 原生处理的内置算子在引擎中执行，需要执行 Java 用户字节码的子任务按需拉起进程外 JVM Worker（`JvmOperatorWorkerMain`）。集群调度步进延迟 `execution.step-delay-ms` 默认为 `0`（不附加人工节流；优先级为作业提交参数 `step_delay_ms` / `-Djob.step-delay-ms` > 集群配置 `execution.step-delay-ms` > 默认 `0`）。执行方式详见[系统架构](../concepts/flink-architecture.md)。

> **Rust-Flink 说明 / 兼容边界**：Web UI 在服务端检查上传文件的 ZIP 结构和 CRC 完整性，每个实例最多存放 64 个上传文件，总大小上限为 32 MiB。若上传返回 `400`，请先检查归档完整性和服务端的 `unzip`。若返回 `413`，请核对文件大小和剩余配额。

## 7. 停止本地集群

准备继续[容错与状态恢复实战](../learn-flink/fault_tolerance.md)时，请保持集群运行。否则先用 `list` 确认没有需要继续运行的作业。需要保留进度时，应先完成保存点操作。以下命令核对进程编号、程序名和配置路径，只向本教程启动的两个进程发送停止信号。

```bash
for role in tm jm; do
  if [ "$role" = tm ]; then program=flink-taskmanager; else program=flink-jobmanager; fi
  pid=$(cat "/tmp/rust-flink-quickstart/$role.pid") || continue
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || continue
  args=$(ps -ww -p "$pid" -o args=) || continue
  if [[ "$args" == *"/$program /tmp/rust-flink-quickstart/conf/$role.toml --serve" ]]; then
    kill -TERM "$pid"
    wait "$pid" 2>/dev/null || true
  fi
done
```

配置、日志和快照会保留在临时目录中。再次启动前可用下面的命令查看上次运行的日志。

```bash
tail -n 20 /tmp/rust-flink-quickstart/logs/jm.log
tail -n 20 /tmp/rust-flink-quickstart/logs/tm.log
```

## 可选，用 flink-dist 打包并校验发行版

如果需要把构建好的程序交给另一台相同平台的机器，可以将可执行文件、启动脚本、配置和示例一起打包。只需完成第 1 步的构建即可，无需启动集群。

> **Rust-Flink 说明 / 兼容边界**：`flink-dist` 提供 Rust 打包接口，没有同名的独立命令行程序。以下命令用同一套 Rust 工具链构建打包库，编译一个临时打包程序，再由它组装、归档、解压和校验发行版。

```bash
cargo build --locked --release -p flink-dist
DIST_DIR=$(mktemp -d /tmp/rust-flink-dist.XXXXXX)
rustc --edition=2021 -L dependency=target/release/deps \
  --extern flink_dist=target/release/libflink_dist.rlib \
  -o "$DIST_DIR/build-release" - <<'RS'
use flink_dist::{DistributionArchive, DistributionBuilder, DistributionConfig};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let output = std::env::current_exe()?.with_file_name("release");
    std::fs::create_dir(&output)?;
    let config = DistributionConfig {
        binary_source_dir: Some("target/release".into()),
        required_binaries: vec![
            "flink-jobmanager".into(), "flink-taskmanager".into(),
            "flink".into(), "flink-sql-client".into(),
        ],
        ..Default::default()
    };
    let dist = DistributionBuilder::new(config)
        .assemble(output.join("rust-flink-2.0.0"))?;
    let archive = DistributionArchive::pack_tar_gz(
        &dist.root_dir, output.join("rust-flink-2.0.0.tar.gz")
    )?;
    let root = DistributionArchive::extract_tar_gz(
        &archive.archive_path, output.join("unpacked")
    )?;
    assert_eq!(DistributionArchive::verify_extracted(&root)?, dist.manifest);
    println!("发行包已通过校验，路径为 {}", archive.archive_path.display());
    Ok(())
}
RS
"$DIST_DIR/build-release"
```

归档文件位于发行目录之外。校验会按 `manifest.json` 核对各文件的大小、执行权限和 CRC-32 校验和。请在首次启动前校验，启动后 `log/` 中会增加日志和进程文件。

在同一个终端试用刚解压的发行版。以下命令在子终端中运行，结束后仍停留在源码根目录。

```bash
(
  cd "$DIST_DIR/release/unpacked/rust-flink-2.0.0" || exit 1
  bin/sql-client.sh -f examples/hello.sql
  bin/start-cluster.sh
  bin/flink list
  bin/stop-cluster.sh
)
```

这套脚本从 `lib/` 启动打包的程序，默认传入 `conf/config.toml`，使用 RPC 端口 `6123`、REST 端口 `8081` 和一个任务槽。它与前面手动配置的四槽集群相互独立。分发到其他机器时，如需使用完整的 Web UI，请一并准备静态资源并设置 `FLINK_WEB_UI_DIR`。需要运行 JAR 时，再按第 1 步配置目标机器的 Java 环境。

## 遇到问题时

| 现象 | 先检查什么 |
| --- | --- |
| 进程退出或浏览器无法连接 | 查看 `jm.log`，核对 `--serve`、端口占用和实际监听地址。命令行 `--rest-addr` 优先于 `rest.addr`，后者优先于 `rest.address` 与 `rest.port` |
| 概览中的工作节点数始终为零 | 查看 `tm.log`，检查两份文件中的 RPC 地址和端口是否一致，确认 JobManager 已就绪 |
| 任务槽不足 | 查看 `/overview` 的 `slots-available`。本例原生作业需要两个可用槽。等待其他作业释放资源，或增加任务槽后重启工作节点 |
| 无法提取 JAR 执行计划 | 检查执行预览或提交的进程能否访问 JDK 17+、`FLINK_JVM_BRIDGE_JAR` 和 `FLINK_DIST_LIB_DIR`，并核对入口类 |

下一步可在[实战教程](../learn-flink/overview.md)中创建自己的 Rust 工程，或阅读[核心概念总览](../concepts/overview.md)，了解一次提交如何变成并行任务。
