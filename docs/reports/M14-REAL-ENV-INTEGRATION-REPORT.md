# Rust-Flink M14 真实环境联调与对比压测报告

**报告日期**　2026-12-28

## 一、执行摘要

M14 完成了四条产线的真实环境联调。Kafka、PostgreSQL 和 MariaDB 分别通过了事务或位点恢复验证。运行作业的 TaskManager 被强杀后，Rust-Flink 在存活节点上从 Checkpoint 恢复了作业。与 Apache Flink 2.0.0 对照的三组业务输出经排序后逐行一致。

| 产线 | 验证对象 | 实测结论 | 结论适用范围 |
|---|---|---|---|
| Track A | HDFS、YARN、MinIO、Prometheus | WebHDFS 大文件逐字节一致，YARN 三次提交均由 RM 确认 `KILLED`。S3 的 10 组场景通过，指标标签和值的 32 项比对全部匹配。 | YARN 运行探测 AM 和短时容器。Prometheus 抓取成功，独立命名检查返回 `3`。 |
| Track B | Kafka KRaft 2PC、PostgreSQL JDBC / WAL CDC、MySQL 协议 Binlog CDC | Kafka 恢复后按 offset `0..5` 各读一次。两条数据库 CDC 链路均从已保存的提交位点续读，无丢失、无重复。 | MySQL 协议由 **MariaDB 11.8.9** 提供，未实测 Oracle MySQL Server。 |
| Track C | Rust-Flink Standalone、PyFlink Worker | 强杀 `tm-1` 后，`tm-2` 继续完成 `chk-8`。从 Savepoint 提交的新作业达到 `FINISHED`。Python 专项测试 40/40 通过。 | 同机独立进程，集群为 1 个 JM 和 2 个 TM，Worker 池限定为单进程。 |
| Track D | Apache Flink 2.0.0 与 Rust-Flink | WordCount、Keyed Window、SQL / Table 聚合的 `diff -u` 退出码均为 `0`，双方 SHA-256 逐组相同。Rust 三种状态后端回读校验和均为 `25,550,376`。 | 集群启动和内存单独对照。Java 作业与 Rust 本地算子的执行路径、延迟样本和 RSS 范围有别。 |

**核心发现**

- MinIO 上的并发独占写入在修复前有 8 路同时报告成功，修复后仅 1 路成功。YARN 在 SIMPLE 集群中仍要求调度和容器接口使用 TOKEN，修复后真实工作容器完成了启动、查询、停止与释放。
- 同一就绪条件下，Java 与 Rust 集群冷启动分别为 **6,182.20 ms** 和 **112.27 ms**，JM 与 TM 的峰值 RSS 合计分别为 **1,311.72 MiB** 和 **12.05 MiB**。这些差异只描述本轮集群测量，不能据此推算业务作业的加速倍数。

**签收状态（已正式全绿签收）**　M14 51-crate 全仓最终回归总门禁已由架构侧独立复验 100% 通过。各产线专项测试与全仓回归门禁分开列示，不作跨产线重复加总。

| 门禁检查项 | 实测命令 / 范围 | 最终实测结果 |
|---|---|---|
| **工作区规模** | 全仓 Rust 工作区 | **51 个 crates**、**934 个 `.rs` 源码文件**、**234,127 LOC**（较 M13 的 225,256 LOC 新增 8,871 行真实联调协议栈、修复与回归测试） |
| **代码格式** | `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` | **0 差异** |
| **静态检查** | `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` | **0 警告** |
| **全仓构建** | `cargo +1.85.1-x86_64-unknown-linux-gnu build --workspace --bins` | **通过** |
| **全仓测试** | `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace -- --test-threads=2` | **203 个测试套件、1,766/1,766 全部通过、0 failed、0 ignored**（较 M13 的 1,728 净增 38 条回归单测） |
| **文档零漂移校验** | `flink-docs --verify-repo --repo-root /workspace/rust-flink` | **`7 file(s) checked, 0 drift issue(s)`** |
| **进程与磁盘清理** | 临时外部服务端与共享数据目录 | **0 外部服务残留进程**，`/tmp/m14-data/` 已清空 |

**环境回收**　所有临时服务已停止，**0 残留进程**，`/tmp/m14-data` 已清空。Track A 停服时该共享目录尚有其他产线的数据，Track B 收尾复查确认目录已空。

## 二、真实环境与最少资源配置总表

表中记录各产线实际使用的配置。未记录的内存、堆或线程上限不作推定。端口均按各自联调阶段列示，预留端口与实际监听分开标注。

| 产线与服务 | 实测版本 | 端口及用途 | 最少资源配置与关键参数 | 联调结论 |
|---|---|---|---|---|
| A · Hadoop / HDFS | Apache Hadoop 3.4.3，Temurin JDK 17.0.21.1 | NameNode RPC `19000`、HTTP `19870`。DataNode 数据 `19866`、HTTP `19864`、IPC `19867` | 每个 JVM `-Xms128m -Xmx256m`、`-XX:ActiveProcessorCount=2`。NameNode / DataNode handler 数为 4 / 3，副本数 1 | 安全模式关闭，1 个在线 DataNode，WebHDFS 重定向和读写通过 |
| A · Hadoop / YARN | YARN 3.4.3，Temurin JDK 17.0.21.1 | RM 客户端 `18032`、调度 `18030`、资源跟踪 `18031`、管理 `18033`、Web `18088`。NM 本地化 `18040`、容器 `18041`、Web `18042` | 每个 JVM `-Xms128m -Xmx256m`、`-XX:ActiveProcessorCount=2`。RM 客户端、调度及资源跟踪线程各 4，NM 容器管理线程 3。NM 容量 1024 MB / 2 vcores，最小分配 128 MB | RM `ACTIVE`，1 个 `RUNNING` 的 NM，REST v1 与 HRPC v9 均有真实响应 |
| A · MinIO | `RELEASE.2025-09-07T16-13-09Z` | S3 API `19001`、Console `19002` | 本机进程、独立数据目录，未记录内存和线程上限。客户端分片阈值与每片大小均为 5 MiB | SigV4、条件写、分片和跨页目录移动通过 |
| A · Prometheus / Exporter | Prometheus 2.55.1，`flink-metrics 0.1.0` | Web / API `19090`、Exporter `19249` | 全新 TSDB，抓取间隔 1s、超时 900ms，Exporter 每 2s 发布。未记录内存和线程上限 | 两轮各 16 条序列与 HTTP 原文匹配 |
| B · Kafka KRaft | Apache Kafka 3.9.0，JDK 路径 `/workspace/rust-flink/tools/jdk` | Broker `19092`、Controller `19093` | KRaft 单节点，JVM `-Xms128m -Xmx256m` | 生产、消费、事务可见性和 Checkpoint 恢复通过 |
| B · PostgreSQL | 17.12（Debian `17.12-0+deb13u1`） | `15432` | `shared_buffers=32MB`、`work_mem=4MB`、`max_connections=20`、`wal_level=logical`、`max_replication_slots=4`、`max_wal_senders=4` | JDBC v3、逻辑复制快照与 pgoutput 续读通过 |
| B · MySQL 协议服务端 | MariaDB 11.8.9（`11.8.9-MariaDB-0+deb13u1`） | `13306` | `innodb_buffer_pool_size=64M`、`max_connections=20`、`performance_schema=OFF`、`log_bin=ON`、`binlog_format=ROW`、`binlog_row_image=FULL`、`binlog_checksum=CRC32` | HandshakeV10 与 Binlog v4 ROW CDC 通过 |
| C · Rust-Flink Standalone | `/overview` 报告 `0.1.0`，`rustc 1.85.1` | JM REST `18081`，预留 JM RPC `16123`、TM RPC `16124`、`16125` | 每进程单线程，每个 TM 1 个 slot，共 2 个。心跳间隔 250ms，超时 2000ms | 故障转移和 Savepoint 恢复通过 |
| C · PyFlink | `/usr/bin/python3`，Python 3.13.5，`numpy 2.5.5` | IPC 预留 `19300..19310`，测试前后均空闲 | `--test-threads=1`、`min_workers=1`、`max_workers=1` | 跨进程函数、Arrow IPC、Worker 重启和重放通过 |
| D · Java Standalone | Apache Flink 2.0.0（`cc017da`），Temurin JDK 17.0.21.1 | 预留 REST `18082`、RPC `16223`，Blob、TM RPC、TM data 端口配置为 `0` | `jobmanager.memory.process.size: 768m`、`taskmanager.memory.process.size: 1024m`、`taskmanager.numberOfTaskSlots: 4`，作业并行度 1 | 完成业务输出对照和 Checkpoint 采样 |
| D · Rust-Flink | `rustc 1.85.1 (4eb161250 2025-03-15)`，`--release` | 预留 REST `18083`、RPC `16323` | JM + TM 独立启动，算子由单线程进程执行。未记录集群内存上限 | 集群就绪、提交和本地工作负载分别验证 |

Track D 的共享主机为 `Linux 6.12.115+ x86_64 GNU/Linux`，8 vCPU、15 GiB RAM，无 Swap。`BashJavaUtils` 核验表明，`512m` 低于默认 Metaspace（`256m`）、JVM Overhead（`192m`）及 Off-Heap（`128m`）所需的合计下限，启动失败。JM 最低合法档为 `640m`，此时堆仅 `64m`，为保证 SQL Client 与 RocksDB / ForSt 稳定，本轮选用 `768m`。TM 在默认子项配比下最低合法档为 `1024m`。

以下命令均为当次联调记录摘录。临时目录、配置、探测程序和 PID 对应当时的运行环境，完整上下文见文末原始证据。

## 三、Track A　Hadoop 3（HDFS / WebHDFS 与 YARN HRPC）、MinIO（S3A）与 Prometheus

### Hadoop 3.4.3 启动与 WebHDFS 读写

在 Temurin JDK 17.0.21.1 上启动 NameNode、DataNode、ResourceManager 和 NodeManager。`core-site.xml` 采用 SIMPLE，HDFS 开启 WebHDFS，设置 `dfs.replication=1`、`dfs.permissions.enabled=false`。四个守护进程均使用表列堆参数，未发生 OOM。

下段节选环境变量和启动命令。目录准备、模板复制及站点配置生成见 Track A 的 A3。**格式化命令仅适用于本轮全新临时目录。**

```bash
export JAVA_HOME=/workspace/rust-flink/tools/jdk
export HADOOP_HOME=/opt/m14-services/hadoop
export HADOOP_CONF_DIR=/tmp/m14-data/hadoop/etc
export HADOOP_LOG_DIR=/tmp/m14-data/hadoop/logs
export HADOOP_PID_DIR=/tmp/m14-data/hadoop/pids
export HADOOP_HEAPSIZE_MAX=256m HADOOP_HEAPSIZE_MIN=128m
export YARN_LOG_DIR="$HADOOP_LOG_DIR" YARN_PID_DIR="$HADOOP_PID_DIR"
export HADOOP_OPTS="-Djava.io.tmpdir=/tmp/m14-data/hadoop/tmp -XX:ActiveProcessorCount=2"
export PATH="$HADOOP_HOME/bin:$JAVA_HOME/bin:$PATH"
export TMPDIR=/tmp/m14-data/hadoop/tmp
export HADOOP_USER_NAME=box
cd /tmp/m14-data/hadoop
java -version
hadoop version
hdfs namenode -format -force -nonInteractive >logs/format.log 2>&1
grep 'successfully formatted' logs/format.log
hdfs --daemon start namenode
hdfs --daemon start datanode
yarn --daemon start resourcemanager
yarn --daemon start nodemanager
```

Rust 探测通过 `HadoopFileSystem` 和 `WebHdfsConfig` 访问 `http://127.0.0.1:19870`，用户为 `box`。

```bash
cd /tmp/m14-probes
bash a3-build.sh a3-webhdfs a3-yarn a3-wire
python3 a3-ready.py
./a3-webhdfs
```

| 检查项 | 真实服务端结果 |
|---|---|
| 就绪与目录 | NameNode `Safemode=OFF`，`liveDataNodes=1`。两层目录重复创建、`stat`、`exists`、文件与目录列表均符合预期。 |
| `CREATE` / `OPEN` | 29、512、1,310,851 字节的文件均逐字节读回一致。大文件写、读由 NameNode 返回 HTTP 307，DataNode 分别返回 201、200。 |
| 移动和覆盖 | 大文件跨目录 `rename_atomic` 后内容一致。`NoOverwrite` 冲突返回 HTTP 403，源和目标均不变。`OVERWRITE` 后核对 512 字节一致。 |
| 删除和缺失 | 非递归删除非空目录返回 HTTP 403，递归删除后子树消失。缺失路径 `exists=false`，`GETFILESTATUS`、`OPEN`、`LISTSTATUS` 保留 HTTP 404。 |

![NameNode Overview 显示 HDFS 3.4.3 已退出安全模式](./m14-evidence/screenshots/track_a_hdfs_nn_ui.png)

*HDFS NameNode 概览。就绪探测确认有 1 个在线 DataNode。*

### YARN 3.4.3 提交、认证与容器生命周期

`HttpYarnClient` 通过 ResourceManager（RM）的 REST v1 接口申请应用 ID 并提交。`YarnApplicationFileUploader` 把 `run.sh` 暂存到 HDFS，读回校验后由 NM 本地化并启动 Rust 探测 AM。AM 申请 256 MiB / 1 vcore，工作容器申请 128 MiB / 1 vcore。前两次 curl 只申请了 ID，实际提交的是 `0003`、`0004`、`0005`。

```bash
cd /tmp/m14-probes
export CARGO_TARGET_DIR=/tmp/flink-m14-net-target HADOOP_USER_NAME=box
D=/tmp/m14-data/hadoop/private
./a3-yarn simple
./a3-wire
./a3-yarn submit native
id=$(cat "$D/id")
# 等待 $D/$id.am.log 出现 PASS native AMRM
./a3-yarn show "$id"
./a3-yarn kill "$id"
./a3-yarn submit
id=$(cat "$D/id")
# 等待 AM 通过 allocate 写入 $D/$id.nm
./a3-yarn show "$id"
./a3-yarn nm "$id"
export YARN_NM_TOKEN_FILE="$D/$id.nm"
/workspace/rust-flink/tools/yarn_native_interop_smoke.sh --rm-url http://127.0.0.1:18088 --nm-addr 127.0.0.1:18041 --webhdfs-url http://127.0.0.1:19870 --transport-mode hrpc
./a3-yarn kill "$id"
```

- **HRPC v9 响应验证。** `18032` 接受 SIMPLE，`getClusterMetrics` 返回 1 个 NM。查询不存在的应用得到 `ApplicationNotFoundException` 后，同一连接再次查询指标成功。`18030` 和 `18041` 在认证阶段返回 `FATAL / FatalUnauthorized`，要求 TOKEN。首次 SIMPLE 烟测失败，对应业务方法未执行。
- **`0003` 验证凭据来源。** 探测 AM 从 YARN 注入的 HDTS 读取 AMRMToken，以 SASL 认证，解析 `allocate` 响应字段 9，再用 RM 签发的 NMToken 访问节点。
- **`0004` 验证高层客户端。** `NativeYarnAmrmClient` 自动向配对的 NM 客户端传递节点凭据。工作容器经 `startContainers` 启动，状态为 `RUNNING`，`stopContainers` 得到确认，后续 `allocate` 返回 `Released`。
- **`0005` 验证协议模型与脚本。** `AllocateResponseProto.nm_tokens[0]` 解出 `NMToken`。空查询、空停止成功，未知容器返回 1 个 `YarnException` 失败项，真实 AM 容器为 `RUNNING`。按地址读取 HDTS 的烟测脚本返回 `YARN smoke OK`。

三次提交均由客户端主动终止。RM 的报告和应用列表都确认了 `KILLED` 终态。各应用的 staging 已回收，临时令牌随目录删除。

![YARN ResourceManager 显示三次真实提交的 KILLED 终态](./m14-evidence/screenshots/track_a_yarn_rm_ui.png)

*ResourceManager 应用列表。三个应用均已注册 AM，随后按测试流程由客户端终止。*

### MinIO 与 S3A 对象存储

MinIO `RELEASE.2025-09-07T16-13-09Z` 使用独立数据目录。下列服务启动行仅摘录可执行文件和参数。临时凭据与带签名的建桶命令见 Track A 的 A1。健康检查及签名创建 `flink-m14-test` 桶均返回 HTTP 200。建桶使用 curl，`S3FileSystem` 使用 `us-east-1`、`path_style_access=true`，由 Rust 实现计算 SigV4 签名。

```bash
mkdir /tmp/m14-data/minio
cd /tmp/m14-data/minio
/opt/m14-services/minio/minio server /tmp/m14-data/minio --address 127.0.0.1:19001 --console-address 127.0.0.1:19002
```

在另一终端核验服务并运行探测。另用 `bash /tmp/m14-probes/a1-wire.sh` 发起独立签名请求，对照 COPY 与 PUT 的条件写行为。

```bash
/opt/m14-services/minio/minio --version
ss -ltnp '( sport = :19001 or sport = :19002 )'
curl --noproxy '*' -fsS --max-time 5 -i http://127.0.0.1:19001/minio/health/live
bash /tmp/m14-probes/a1-run.sh
bash /tmp/m14-probes/a1-race.sh
```

基线 10 组中有 7 组失败，其中包括目录移动接口的能力缺口。修复后 `A1 total=10 failed=0`，另行验证了条件分片提交和并发独占写入。

| 场景 | 复测结果 |
|---|---|
| 对象读写和错误语义 | 文本、二进制、中文与特殊字符、多级路径、同名前缀隔离均通过。单次 PUT 的对象读回一致（`bytes=1100123`）。重复 PUT 返回 412，缺失 GET 返回 404。 |
| 分片和独占发布 | 大对象（`bytes=6291519`）分为 2 片，移动前后逐字节一致。已有目标使条件分片提交返回 412。8 路 `write_atomic` 独占写只有 1 路成功，`winners=[4]`。 |
| 目录和分页 | 隐式目录、带标记目录、尾斜杠、空目录、非递归删除和目标冲突均通过。`rename_directory` 跨页移动 1,003 个键，逐个核对名称和大小并抽读首尾与分页边界，源前缀消失。 |

![MinIO Console 真实服务页面](./m14-evidence/screenshots/track_a_minio_ui.png)

*MinIO 控制台。对象操作使用同一服务的 S3 API，停服前桶内对象和未完成上传均已清空。*

### Prometheus 2.55.1 抓取与 TSDB 核对

在独立进程启动 `flink-metrics 0.1.0` 的 Exporter。

```bash
mkdir /tmp/m14-data/prometheus
cd /tmp/m14-data/prometheus
exec /tmp/m14-probes/a2-exporter >exporter.log 2>&1
```

在另一终端按 Track A 的 A2 生成配置并启动 Prometheus。任务 `rust-flink-m14` 抓取 `127.0.0.1:19249/metrics`，样本写入全新 TSDB。

```bash
cd /tmp/m14-data/prometheus
/opt/m14-services/prometheus/promtool check config /tmp/m14-data/prometheus/prometheus.yml
exec /opt/m14-services/prometheus/prometheus --config.file=/tmp/m14-data/prometheus/prometheus.yml --storage.tsdb.path=/tmp/m14-data/prometheus/tsdb --web.listen-address=127.0.0.1:19090 >prometheus.log 2>&1
```

通过就绪端点、目标列表和区间查询确认连续抓取，再以主 Counter 匹配发布轮次，按采样时间对齐 Rust 日志、HTTP 原文和 TSDB 样本。

```bash
curl --noproxy '*' -fsS 'http://127.0.0.1:19090/-/ready'
curl --noproxy '*' -fsSi 'http://127.0.0.1:19249/metrics'
curl --noproxy '*' -fsS 'http://127.0.0.1:19090/api/v1/targets'
curl --noproxy '*' -fsSG 'http://127.0.0.1:19090/api/v1/query' --data-urlencode 'query=up{job="rust-flink-m14"}[10s]'
python3 -u /tmp/m14-probes/a2-verify.py
```

10 秒内连续 10 次 `up=1`，目标 `health=up`、`lastError=""`。第 49、50 轮各有 16 条序列，32 项标签与数值全部吻合。核对范围还包括 8 个指标族的 HELP / TYPE、标签名冲突、中文与转义字符以及 `NaN`、`+Inf`、`-Inf`。其中 `FlinkHistogram` 以 Summary 导出，核对累计数量、总和及 6 个分位数。

| 指标 | 第 49 轮 | 第 50 轮 |
|---|---:|---:|
| 抓取时间，Unix 秒 | 1798468945.108 | 1798468947.108 |
| 主 Counter | 343 | 350 |
| 次 Counter | 147 | 150 |
| Gauge | 15.25 | 16.25 |
| Histogram count | 196 | 200 |
| Histogram sum | 4900 | 5000 |
| p50 / p75 / p95 / p98 / p99 / p99.9 | 20 / 30 / 40 / 40 / 40 / 40 | 20 / 30 / 40 / 40 / 40 / 40 |
| Meter count | 198 | 200 |
| Meter rate，事件每秒 | 2.998658331293438 | 0.9994912329756434 |

停服前的 5 分钟回看窗口覆盖了启动以来的 103 个样本，`up` 最小值为 1。另行执行的 `promtool check metrics` 返回 `3`，命名提示仍保留，详见第八节。

![Prometheus Targets 显示 rust-flink-m14 的抓取状态](./m14-evidence/screenshots/track_a_prometheus_targets.png)

*Prometheus Targets 页面。目标状态为 up，API 返回的最近错误为空。*

![Track A 的 HRPC、WebHDFS 和 S3 终端实测摘录](./m14-evidence/screenshots/track_a_hrpc_webhdfs_terminal.png)

*Track A 终端证据。该图由合并日志原行选段渲染，前述四张服务页面均由浏览器直接截取。*

Track A 的 `flink-filesystems`、`flink-metrics`、`flink-yarn` 局部门禁为格式 0 差异、Clippy 0 警告，测试 205 项通过、0 失败、0 忽略。仓库回归与外部服务探测分开计数。

## 四、Track B　Kafka KRaft 2PC、PostgreSQL（JDBC + WAL CDC）与 MySQL 协议（Binlog CDC）

Track B 串行启动、验证和关闭各服务。Rust 客户端通过 `std::net::TcpStream` 与真实服务端交换二进制报文。下表统计设置 `M14_REAL_*` 后各筛选组的完整结果，组内也有编解码、内存或模拟测试。真实链路的断言在各小节单独说明。

| 筛选组 | 服务端 | 通过 | 失败 | 忽略 | 组耗时 |
|---|---|---:|---:|---:|---:|
| `kafka` | Kafka 3.9.0 | 10 | 0 | 0 | 0.42s |
| `real_pg` | PostgreSQL 17.12 | 6 | 0 | 0 | 0.04s |
| `pg_logical_cdc` | PostgreSQL 17.12 | 7 | 0 | 0 | 0.05s |
| `mysql_binlog_cdc` | MariaDB 11.8.9 | 8 | 0 | 0 | 0.28s |

### Kafka 3.9.0 单节点 KRaft 与两阶段提交

启动记录保留了版本、JVM 堆和监听端口。`ps` 输出经 `cut -c1-160` 截断，完整启动与 KRaft 格式化命令未留存。以下为启动核验和联调原命令。

```bash
/opt/m14-services/kafka/bin/kafka-topics.sh --version
ps -p 3320593 -o pid,rss,vsz,cmd | cut -c1-160
ss -tlnp | grep -E '19092|19093'
M14_REAL_KAFKA_ADDR=127.0.0.1:19092 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target kafka -- --nocapture
```

`test_real_kafka_produce_consume_2pc_and_checkpoint_restore` 通过 `kafka://` 连接 Broker，完成 ApiVersions 协商、建 Topic 与普通生产消费。重复建 Topic 得到 `TOPIC_ALREADY_EXISTS`。

| 事务或恢复阶段 | 观察结果 |
|---|---|
| `prepare_commit` 后 | `read_uncommitted` 可见未提交记录，`read_committed` 不可见。 |
| 第一笔事务 abort 后 | 已提交读仍看不到已中止记录。 |
| 第二笔事务 commit 后 | 记录可见，重复 commit 返回 `AlreadyCommitted`。 |
| split 与 Checkpoint 恢复 | 从 split 位点继续读取，并在快照后重建 Source。6 条记录按 offset `0..5` 恰好各读出一次。 |

![Kafka KRaft 生产消费、2PC 与 Checkpoint 恢复终端记录](./m14-evidence/screenshots/track_b_kafka_kraft_2pc_terminal.png)

*Kafka 联调终端。带真实 Broker 地址的筛选组包含事务可见性和恢复用例。*

### PostgreSQL 17.12 的 JDBC v3 与 WAL 逻辑复制

原始记录未单独留存 `initdb` 和 `pg_ctl` 的完整命令。下列命令核验 PostgreSQL 版本、运行参数和端口，再分别测试 JDBC 与 pgoutput。

```bash
/usr/lib/postgresql/17/bin/postgres --version
psql -h 127.0.0.1 -p 15432 -U postgres -d postgres -c 'SHOW wal_level; SHOW shared_buffers; SHOW max_connections; SHOW work_mem;'
ss -tlnp | grep 15432
M14_REAL_PG_ADDR=127.0.0.1:15432 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target real_pg -- --nocapture
M14_REAL_PG_ADDR=127.0.0.1:15432 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target pg_logical_cdc -- --nocapture
```

**JDBC 读写。** 验证 v3 Startup、认证、`RowDescription` 和 `DataRow` 类型解析。真实连接完成 Source 读取、Sink 批量写入、事务可见性、回滚以及 SQL 出错后的连接恢复。

**WAL CDC。** 客户端通过 `IDENTIFY_SYSTEM` 获取系统信息，建立逻辑复制槽和 publication，导入复制槽导出的快照。随后通过 CopyBoth 和 pgoutput 读取增量事务，通过 Standby Status 只向服务端反馈已保存的 WAL 位点。断开后从 Checkpoint LSN 恢复，两个事务的行镜像无丢失、无重复。

| xid | 交付行镜像数 | Checkpoint LSN |
|---|---:|---|
| `784` | 4 | `0/161B4D8` |
| `785` | 3 | `0/161B608` |

![PostgreSQL JDBC 与 pgoutput WAL CDC 实测终端](./m14-evidence/screenshots/track_b_pg_jdbc_wal_cdc_terminal.png)

*PostgreSQL 联调终端。行镜像交付与 Checkpoint 按事务边界核对。*

### MariaDB 11.8.9 上的 MySQL 二进制协议与 Binlog v4 ROW CDC

实际进程是 `mariadbd`。以下启动参数来自 `/proc` 中该进程的命令行，服务端回显 `server_id=13306`、`binlog_checksum=CRC32`。

```bash
/usr/sbin/mariadbd --version
/usr/sbin/mariadbd --no-defaults --datadir=/tmp/m14-data/mysql/data --tmpdir=/tmp/m14-data/mysql/tmp --socket=/tmp/m14-data/mysql/mysql.sock --pid-file=/tmp/m14-data/mysql/mysql.pid --bind-address=127.0.0.1 --port=13306 --server-id=13306 --log-bin=/tmp/m14-data/mysql/data/mysql-bin --binlog-format=ROW --binlog-row-image=FULL --innodb-buffer-pool-size=64M --max-connections=20 --performance-schema=OFF --log-error=/tmp/m14-data/mysql/mysql.log
ss -tlnp | grep 13306
M14_REAL_MYSQL_ADDR=127.0.0.1:13306 cargo +1.85.1 test -p flink-connectors --target-dir /tmp/flink-m14-conn-target mysql_binlog_cdc -- --nocapture
```

客户端通过 HandshakeV10 以 `root` 空密码登录。下表使用收尾复核时的 `mysql-bin.000001` 位点，Binlog 持续增长会使各轮位点不同。

| 阶段 | 操作与结果 | 已保存位点或提交位点 |
|---|---|---|
| 一致快照 | 在 `LOCK TABLES ... READ` 下读取 2 行，通过 `SHOW MASTER STATUS` 取得水位 | `mysql-bin.000001:21210` |
| 事务内增量 | `COM_REGISTER_SLAVE` 与 `COM_BINLOG_DUMP` 读取 INSERT、UPDATE、DELETE，交付 `+I`、`-U`、`+U`、`-D`。UPDATE 前后镜像共享事件位点 `22079` | `22345` |
| 断开后恢复 | 用 `serde_json` 序列化并反序列化 `BinlogOffset` 后继续 dump，依次读到断开期间独立提交的 1 个 INSERT 镜像和 2 个 UPDATE 镜像。空轮询确认没有多余事件 | `22667`、`23283` |
| 后续核对 | 最后两条行镜像记录的事件位点均为 `24170`，提交位点相同 | `24201` |

过滤流和不过滤流结果一致。SQL 文本结果与 Binlog 行镜像解码一致，覆盖 `TINYINT`、`SMALLINT`、`MEDIUMINT`、`INT UNSIGNED`、`FLOAT`、`DOUBLE`、`BIT(9)`、`DECIMAL(20,10)`、`CHAR(utf8mb4)`、`BLOB`、`TEXT` 和 `VARBINARY`。测试结束自动执行 `DROP DATABASE`。

![MariaDB 上的 MySQL 协议 Binlog ROW CDC 实测终端](./m14-evidence/screenshots/track_b_mysql_binlog_cdc_terminal.png)

*Binlog 联调终端。服务端版本串标识 MariaDB，截图记录快照、增量及恢复过程。*

停服并撤去 `M14_REAL_*` 后，`flink-connectors` 格式检查 0 差异、Clippy 0 警告、单元测试 132 项与文档测试 2 项通过，0 失败、0 忽略。此时真实用例退化为编解码测试，服务端联调结论取自上面的带地址运行。

## 五、Track C　Rust-Flink 多进程集群、`kill -9` 故障恢复与 PyFlink Python 3 Worker

### Standalone 拓扑、Web UI 与作业提交

同机以独立进程运行 1 个 JobManager（JM）和 2 个 TaskManager（TM）。每个进程使用 `tokio::runtime::Builder::new_current_thread()`。配置为 `taskmanager.numberOfTaskSlots = 1`、`heartbeat.interval = 250ms`、`heartbeat.timeout = 2000ms`。

```bash
/tmp/flink-m14-core-target/debug/flink-jobmanager /tmp/m14-data/cluster_pyflink/jm.toml --serve --rest-addr 127.0.0.1:18081 &
/tmp/flink-m14-core-target/debug/flink-taskmanager /tmp/m14-data/cluster_pyflink/tm1.toml --serve &
/tmp/flink-m14-core-target/debug/flink-taskmanager /tmp/m14-data/cluster_pyflink/tm2.toml --serve &
```

| 进程 | 本轮 PID | 注册标识与端口分配 |
|---|---:|---|
| JobManager | `3361810` | REST `18081`，RPC `16123` |
| TaskManager 1 | `3361817` | `tm-1`，RPC `16124` |
| TaskManager 2 | `3361818` | `tm-2`，RPC `16125` |

初始 `GET /overview` 返回 2 个 TM、2 个可用 slot，运行作业数为 0。修复后的 `GET /taskmanagers` 列出 `tm-1`、`tm-2`。通过 `POST /jobs` 提交 `m14-track-c-live-job`，参数为 `parallelism=1`、`interval_ms=800`、`target_count=10000`、`step_delay_ms=20`。作业 `cf112649ebca416ab088dbe1fef21190` 进入 `RUNNING`。

![Rust-Flink Web UI 中的两个 TaskManager 与运行中作业](./m14-evidence/screenshots/track_c_rust_flink_webui_overview.png)

*Rust-Flink Web UI 概览。截图采集于故障注入前，作业处于 RUNNING。*

### Checkpoint 落盘、强杀与恢复

通过 `POST /jobs/cf112649ebca416ab088dbe1fef21190/savepoints` 触发 Savepoint，设置 `target-directory=/tmp/m14-data/cluster_pyflink/savepoints`、`cancel-job=false`。响应为 `COMPLETED`，`checkpoint-id` 为 4。磁盘核对结果如下。

| 产物 | 在 `/tmp/m14-data/cluster_pyflink/` 下的相对路径 | 文件大小 |
|---|---|---:|
| Checkpoint 索引 | `checkpoints/cf112649ebca416ab088dbe1fef21190/_index` | 48 B |
| Checkpoint 元数据 | `checkpoints/cf112649ebca416ab088dbe1fef21190/chk-2/_metadata` | 309 B |
| Checkpoint 元数据 | `checkpoints/cf112649ebca416ab088dbe1fef21190/chk-3/_metadata` | 310 B |
| Savepoint 元数据 | `savepoints/savepoint-4-18f572475d670d2f-334c12-6/_metadata` | 307 B |

故障注入针对当时承载作业的 `tm-1`。以下 PID 仅对应本轮进程。

```bash
kill -9 3361817
```

| 观察阶段 | 可核验结果 |
|---|---|
| 断连与剔除 | JM 记录 `RPC peer disconnected`。在 2000ms 心跳超时后剔除 `tm-1`，从 Checkpoint 自动恢复到 `tm-2`。 |
| 存活节点 | `GET /overview` 显示 1 个 TM、1 个 slot、0 个空闲 slot、1 个运行作业。`GET /taskmanagers` 仅返回 `tm-2`，`GET /taskmanagers/tm-2/log` 显示 `0 of 1 slots free`。 |
| 继续推进 | `GET /jobs/cf112649ebca416ab088dbe1fef21190/checkpoints` 显示 `"restored":1`，`tm-2` 继续完成 `chk-8`。 |
| 从 Savepoint 另起作业 | 执行 `PATCH /jobs/cf112649ebca416ab088dbe1fef21190?mode=cancel` 后，用 `restore_savepoint_path` 提交 `m14-track-c-restored-job`（`2ecf3d4aecbc4de3a348d78ecbd53ce5`）。作业在 `tm-2` 上达到 `FINISHED`，`jobs-finished: 1`、`jobs-failed: 0`。 |

**恢复时间的含义。** 2000ms 是心跳超时配置，2355ms 是从 Savepoint 提交的新作业运行至完成的耗时。证据未给出从强杀到自动恢复完成的独立耗时。

![强杀 tm-1 后的 Checkpoint 自动恢复与 Savepoint 恢复终端](./m14-evidence/screenshots/track_c_rust_flink_failover_terminal.png)

*故障恢复终端。首次恢复沿用原作业，随后以已落盘的 Savepoint 启动新作业。*

### PyFlink 与 Python 3.13.5 Worker 跨进程交互

使用 `/usr/bin/python3` 和单 Worker 池，按以下命令驱动真实 Python 子进程。专项结果为 **40/40 通过，0 失败、0 忽略，耗时 4.44s**。

```bash
TMPDIR=/tmp/m14-data/cluster_pyflink/pyflink \
CARGO_TARGET_DIR=/tmp/flink-m14-core-target \
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test --locked -p flink-python -- \
  --test-threads=1 \
  tests::process tests::worker_pool tests::bindings tests::vectorized
```

- **函数与状态。** 标量 UDF 覆盖 null、changelog、大二进制分帧、Exact Decimal 和无 import 序列化函数。UDTF 验证 generator、list、tuple、iterator 的多行展开。UDAF 验证 `retract`、`merge`、跨进程 Checkpoint / Restore 和全局不可变状态。
- **绑定与批处理。** DataStream 的 `map`、`flat_map`、`key_by`、`filter`、`process` 保持分区和 changelog 顺序。Table 验证 `select` 向量化投影与 `group_by` 回撤更新，4,097 行经单次 Arrow IPC 批处理往返。
- **进程池自愈。** 多批调用复用同一 PID。空闲或调用中 Worker 被 `SIGKILL` 后，进程池检测退出、回收僵尸进程并确认 `/proc/<pid>` 消失。新 PID 完整重放 bundle，未丢失或重复交付。

![PyFlink Python 3 Worker 跨进程函数、Arrow IPC 与进程池测试终端](./m14-evidence/screenshots/track_c_pyflink_worker_terminal.png)

*Python Worker 专项终端。测试覆盖进程复用、崩溃回收和重放。*

Track C 的 `flink-python`、`flink-runtime-web`、`flink-cluster` 局部回归共 136/136 通过，0 失败、0 忽略，格式 0 差异、Clippy 0 警告。其中 `flink-python` 为 96 项单元测试和 2 项文档测试。

## 六、Track D　Apache Flink 2.0.0（Java）与 Rust-Flink 真实对比压测及逐行校验

### 同机、同数据集与串行启停

实测时间为 `2026-12-28 07:02:22 – 07:05:30 PST (UTC-8)`。先在共享主机上启动 Java Standalone 集群，测完并截图后立即停服。随后启动 Rust-Flink 集群，完成验证及截图后停服，最后清理 `/tmp/m14-data/java_flink_bench/`。以下脚本统一执行集群启停与压测。

```bash
bash /workspace/rust-flink/tools/run_m14_java_vs_rust_bench.sh
```

Java 使用 `/workspace/rust-flink/tools/flink-2.0.0` 下的 `bin/flink` 与 `bin/sql-client.sh`。Rust 压测入口为 `/workspace/rust-flink/crates/flink-tests/examples/m14_track_d_bench.rs`，构建参数为 `--locked --release --target-dir /tmp/flink-m14-bench-target`。Rust 的 JM + TM 集群用于验证冷启动和作业提交，算子压测由本地 `m14_track_d_bench` 进程执行。

![Apache Flink 2.0.0 Web UI 的已完成作业列表](./m14-evidence/screenshots/track_d_java_flink2_webui.png)

*Java 集群的已完成作业页面，采集地址为 `http://127.0.0.1:18082/#/job/completed`。*

![Rust-Flink 压测集群 Web UI 概览](./m14-evidence/screenshots/track_d_rust_flink_bench_webui.png)

*Rust-Flink 压测集群概览，采集地址为 `http://127.0.0.1:18083/`。该页面记录独立的集群运行验证。*

### 业务输出逐行一致性

两侧读取同一批确定性数据，按 `LC_ALL=C` 字典序归一化为 TSV，再执行 `diff -u` 和 `sha256sum`。三组输出均为 **100% 逐行一致**，下表每个摘要均为双方共同的完整 SHA-256。

| 工作负载 | 输入数据与计算条件 | 输出行数 | `diff -u` 退出码 | 双方 SHA-256 |
|---|---|---:|---:|---|
| **WordCount** | 100,000 行 / 800,000 词（5,949,963 B） | 64 | `0` | `12897fa7bcebc06cfdddd5afbb54e5795698bdebaf4f76e34477c469a7cf398f` |
| **Keyed Window（10s Tumbling）** | 100,000 事件 / 64 Keys / 50 窗口（1,756,178 B） | 3,200 | `0` | `633a4e2ba2960c7f8ba84b8ada6f9d9f0ecc7531a79c6bf679613ad10c4e7cc8` |
| **SQL / Table 聚合查询** | 100,000 订单 / `amount >= 100` / `GROUP BY region, category`（2,857,262 B） | 64 | `0` | `0fd5e3c7695155143b8cde31e373d56807ffae4dbc5bfe895cebe57a02aa9551` |

状态后端另做 Rust 内部回读校验。`HashMap == RocksDB == ForSt = 25,550,376`，此值为三个 Rust 后端的校验和，与上表跨实现的文件 SHA-256 分开统计。

### 集群冷启动与峰值 RSS

就绪条件为 `/overview` 返回 HTTP 200 且 `taskmanagers>=1`。内存取 Linux `/proc/<pid>/status` 的 `VmHWM`，按 JM 与 TM 进程峰值相加。

| 集群指标 | Java Apache Flink 2.0.0 | Rust-Flink（`--release`） | Java / Rust |
|---|---:|---:|---:|
| 冷启动耗时 | 6,182.20 ms | 112.27 ms | 55.1x |
| 峰值 RSS 合计 | 1,311.72 MiB | 12.05 MiB | 108.8x |

### 业务负载的耗时、吞吐、延迟和内存

**Java 按完整作业统计延迟，Rust 按微批统计。**两侧的吞吐和完成耗时也包含不同的执行环节，不能直接换算为同等集群作业的加速比。

- **Java** 向运行中的 Standalone 集群按并行度 1 连续提交 3 次完整作业。客户端计时包括 JVM 启动、CLI / SQL Client 规划、作业提交、网络调度、TM 执行与文件系统读写。分位数为作业级毫秒值（N=3），RSS 为集群峰值。Web UI 中纯 TM 作业执行时长约为 0.31s – 2.34s。
- **Rust** 以单线程独立进程执行全量工作负载。分位数按 256 行或 256 条记录组成的微批统计，单位为微秒（N=391），RSS 为该进程峰值。

| 工作负载 | 实现 | 记录数 | 完成耗时（ms） | 吞吐（records/sec） | P50 延迟 | P95 延迟 | P99 延迟 | Peak RSS（MiB） |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **WordCount** | Java Flink 2.0.0 | 800,000 | 3,390.34 | 235,964 | 3,390.34 ms（作业级，N=3） | 4,968.38 ms | 4,968.38 ms | 949.74（集群） |
| **WordCount** | Rust-Flink（`--release`） | 800,000 | 62.01 | 12,901,485 | 148.44 µs（微批，N=391） | 210.70 µs | 241.57 µs | 3.97（进程） |
| **Keyed Window** | Java Flink 2.0.0 | 100,000 | 7,259.52 | 13,775 | 7,259.52 ms（作业级，N=3） | 7,272.06 ms | 7,272.06 ms | 1,103.91（集群） |
| **Keyed Window** | Rust-Flink（`--release`） | 100,000 | 49.15 | 2,034,702 | 114.06 µs（微批，N=391） | 202.26 µs | 265.97 µs | 11.14（进程） |
| **SQL / Table Agg** | Java Flink 2.0.0 | 100,000 | 6,820.40 | 14,662 | 6,820.40 ms（作业级，N=3） | 6,956.07 ms | 6,956.07 ms | 1,311.72（集群） |
| **SQL / Table Agg** | Rust-Flink（`--release`） | 100,000 | 357.16 | 279,989 | 830.71 µs（微批，N=391） | 1,403.50 µs | 2,232.06 µs | 30.58（进程） |

### 状态读写与 Checkpoint

Java 分别以 `-Dstate.backend.type=hashmap|rocksdb|forst`、`-Dexecution.checkpointing.interval=300ms` 提交 `StateMachineExample.jar`，完成至少 5 次 Checkpoint 后从 `/jobs/:jid/checkpoints` 获取 `end_to_end_duration`。Rust 各后端对 1,024 个键执行 50,000 次读改写，使用 `FsCheckpointStorage` 完成 5 次落盘并校验 `_metadata`。

| State Backend | Rust 吞吐（ops/s） | Rust 单条 P50 / P95 / P99（µs） | Rust Checkpoint 均值 / P50 / P99（ms，N=5） | Rust Peak RSS（MiB） | Java Flink 2.0.0 Checkpoint 均值 / P50 / P99（ms） | Java 集群 Peak RSS（MiB） |
|---|---:|---:|---:|---:|---:|---:|
| **HashMap** | 1,267,065 | 0.51 / 0.73 / 0.89 | **1.89** / 1.75 / 2.80 | 5.21 | **25.2** / 12.0 / 80.0（N=5） | 1,163.93 |
| **RocksDB** | 1,399 | 689.92 / 907.25 / 1,098.19 | **4.18** / 4.36 / 4.85 | 5.94 | **48.7** / 49.0 / 55.0（N=6） | 1,192.38 |
| **ForSt** | 490,197 | 1.61 / 2.41 / 2.99 | **2.33** / 2.19 / 2.85 | 5.50 | **48.4** / 54.0 / 57.0（N=5） | 1,245.89 |

Rust 的 `RocksDBStateBackend` 在嵌入式模式下每次更新同步落盘，单条 P50 为 689.92 µs。`ForStStateBackend` 使用异步微批 AEC，`HashMapStateBackend` 使用内存状态。Java 表列时长来自示例作业的端到端 Checkpoint，Rust 表列时长来自上述本地落盘过程。

![Java 与 Rust 业务输出逐行对照及压测汇总终端](./m14-evidence/screenshots/track_d_java_vs_rust_bench_terminal.png)

*压测汇总终端。三组业务结果进行跨实现逐行比对，状态校验和用于核对 Rust 三种后端的回读结果。*

Track D 的脚本通过 `bash -n`。Rust 压测入口的 `fmt`、`clippy --no-deps -- -D warnings` 和 `flink-architecture-tests` 均通过。

## 七、真实联调暴露并修复的协议、连接器与集群 Bug 清单

下表分别列出实测缺陷、协议兼容性处理、接口补充和测试修正。复测列注明真实请求或所属回归组，未单独实测的分支保留其验证范围。

### Track A · 对象存储、YARN 与指标验证

| 现象或缺口 | 根因 | 修复位置与处理 | 复测结果 |
|---|---|---|---|
| S3 独占移动覆盖已有目标并删除源，8 路写入均报告成功 | 该版 MinIO 对 CopyObject 的目标 `If-None-Match` 不生效。独立请求中 COPY 返回 200，条件 PUT 返回 412，仅预查 HEAD 仍有竞争窗口 | `crates/flink-filesystems/src/object_store/mod.rs` 先检查目标，对带 MinIO 标识的 404 改用条件 PUT 或条件分片提交，发布成功才删源。覆盖模式仍由服务端复制 | 冲突保留源与目标，条件分片冲突返回 412，并发复测仅 1 路成功 |
| 无尾斜杠的非递归目录删除报告成功，目录仍在 | 原逻辑对不存在的同名精确键执行 DELETE，遗漏子项与带斜杠的目录标记 | `crates/flink-filesystems/src/object_store/mod.rs` 的 S3 / OSS 公共层先辨别文件与目录，再检查子项并按实际键删空标记 | MinIO 对非空目录返回 `directory not empty`，目录仍在。空标记删除回归通过 |
| 目录前缀移动失败，涉及隐式目录、空标记及尾斜杠等场景 | `flink-fs-tests/src/harness.rs` 约定 `rename_atomic` 拒绝对象存储目录，缺少独立的前缀移动接口 | 在 `S3FileSystem::rename_directory` 补充同桶非原子移动，逐页复制完毕后仅批量删除已复制的键，保留原子接口约定 | 原子接口继续拒绝目录。新接口完成 1,003 个键的跨页移动，路径冲突和失败隔离回归通过 |
| Apache Protobuf 模型丢失节点令牌 | 原分配响应模型跳过字段 9，无法从真实授权响应取出 NMToken | `flink-yarn/src/ipc/yarn_protos.rs` 增加 `NMTokenProto`、注册响应字段 6 和分配响应字段 9 | `0005` 在真实 `allocate` 响应解析到节点和 NMToken。注册恢复字段由发行包 `javap` 和确定性字节测试核对 |
| 高层 AMRM 与 NM 客户端无法直接完成认证链路 | 调度端口需要 AMRMToken，NM 登录使用 RM 签发的节点凭据，容器启动另用启动令牌 | `client/native/{amrm,node_manager,wire}.rs` 按节点配对并传递凭据，重连保留、轮换重建，显式 SASL 配置优先 | `0004` 完成认证、分配、启动、查询、停止和释放。字段、脱敏、轮换、无效批次与配对客户端另有回归 |
| 初次原生烟测在 NM 上被拒绝 | 脚本使用 SIMPLE，真实端口只接受 TOKEN | `/workspace/rust-flink/tools/yarn_native_interop_smoke.sh` 按地址从 HDTS 读取 NMToken，支持 `CARGO_TARGET_DIR`，未提供凭据仍走 SIMPLE | 指定 `YARN_NM_TOKEN_FILE` 后 `getContainerStatuses([])` 成功，脚本报告 `YARN smoke OK` |
| RM 集群信息查询接口与包装字段覆盖不足 | 需要解析 REST v1 响应中的 JSON 包装字段 | 补充 `HttpYarnClient::get_cluster_info` 与包装字段回归。REST 提交和 Kill 的 JSON 无需修改 | 真实 `/ws/v1/cluster/info` 解出 `STARTED`、`ACTIVE` 和 3.4.3 |
| 指标验证脚本触发 HTTP 422 | `timestamp()` 移除指标名，多种同标签指标由此生成重复标签集合 | `/tmp/m14-probes/a2-verify.py` 改用保留指标名的区间选择器，逐条读取时间戳 | 两轮 32 项比对通过，未改 Exporter、Prometheus 或 `flink-metrics` 输出 |

### Track B · Kafka 二进制协议与事务读取

下列处理位于 `crates/flink-connectors/src/kafka/` 的 `wire_protocol.rs`、`binary_backend.rs`、`kafka_source.rs`，回归用例见 `real_kafka_tests.rs`。原始记录按模块列出文件，复测对应 `kafka` 组 10 项通过。

| 现象或风险 | 协议原因 | 修复与处理 | 复测依据 |
|---|---|---|---|
| 损坏或截断的批次、非法变长整数可能未被拒绝 | RecordBatch v2 需要 CRC32C（Castagnoli）与合法的 zigzag varint | 用纯 Rust 校验批次 CRC，拒绝截断批次和非法 varint | CRC32C、zigzag、批次字段与部分 Fetch 回归通过 |
| 控制记录可能混入结果，交错 abort 可能误隐藏其他记录 | abort 范围与 producer 和 first offset 相关，同一 producer 后续可以再次提交 | 跳过控制记录，按 producer 与 first offset 跟踪中止事务 | 交错 abort 回归通过。真实服务端上已中止记录不可见，后续提交可见 |
| 有界 split 在尾部没有业务记录时难以结束 | 尾部 offset 可能只有控制标记或已中止记录 | 修正有界结束判定，收集成功后按已交付记录的 offset 推进 | split 续读与 Checkpoint 重建通过，offset `0..5` 无丢失、无重复 |
| 已提交读的 Checkpoint 可能越过待提交记录 | 未结束事务之后的记录可见性尚未确定 | `read_committed` 的 Fetch 使用 Last Stable Offset（LSO） | 真实 prepare 后已提交读不可见，commit 后可见，重复提交返回 `AlreadyCommitted` |
| 建 Topic 与分区读写需要不同请求目标 | 创建请求由 Controller 处理，分区读写由 Leader 处理 | 按请求类型路由到 Controller 或分区 Leader | 单节点真实建 Topic、重复建 Topic 和生产消费均符合预期 |

### Track B · PostgreSQL JDBC 与 WAL CDC

以下文件相对于 `crates/flink-connectors/src/`。`real_pg` 组 6 项、`pg_logical_cdc` 组 7 项均通过。

| 现象或风险 | 根因 | 修复位置与处理 | 复测依据 |
|---|---|---|---|
| SQL 失败后连接可能无法回滚或被错误复用 | 出错后仍需读取服务端事务状态 | `jdbc/pg_wire.rs` 继续读取事务状态，同一连接允许回滚，连接池只复用 idle 会话 | 真实 JDBC 事务回滚、SQL 出错后连接恢复通过 |
| 快照切换到增量时可能丢失或重复写入 | 快照和复制流需要共享一致的开始位置 | `cdc/pg_logical_cdc.rs` 导入复制槽导出的快照，再读取 pgoutput | 真实 Snapshot、增量和恢复用例通过 |
| UPDATE 前后镜像或 Checkpoint 可能使用错误的位点 | 行事件的 WAL LSN 与事务的 commit-end LSN 语义不同 | `cdc/pg_logical_cdc.rs` 整体返回已提交事务，前后镜像共用真实 WAL LSN，Checkpoint 记 commit-end LSN | xid 784、785 分别交付 4、3 个镜像，保存相应提交位点 |
| 从过旧 Checkpoint 恢复可能静默漏读 | 服务端可能从复制槽已确认的更晚位点开始发送 | `cdc/pg_logical_cdc.rs` 拒绝早于槽已确认位点的 Checkpoint | WAL 组通过，真实断连从已保存 LSN 续读。未单列过旧位点的服务端结果 |
| 半帧或解码失败后可能确认不完整事务 | 将帧内失败当成帧间空闲重试会失去事务完整性 | `cdc/pg_logical_cdc.rs` 仅在帧间空闲时重试，帧截断或解码失败即关闭连接 | 畸形 pgoutput 报文、WAL 头及仅反馈已保存位点的回归通过 |
| 首轮相邻批次的位点断言失败 | batch 2 恰好从 batch 1 的排他 commit end 开始，原断言过严 | 修正 `cdc/pg_logical_cdc.rs` 中的测试断言，允许这一边界 | 真实快照、增量及断开恢复用例复测通过 |

### Track B · MySQL 协议与 MariaDB Binlog

以下处理均位于 `crates/flink-connectors/src/cdc/mysql_binlog_cdc.rs`，由 `cdc/mod.rs` 导出。`mysql_binlog_cdc` 组 8 项通过。

| 现象或风险 | 根因 | 修复与处理 | 复测依据 |
|---|---|---|---|
| Binlog 事件尾部校验和影响解析 | MariaDB 11.8 默认启用 CRC32 | dump 前执行 `SET @master_binlog_checksum = @@global.binlog_checksum`，按 FORMAT_DESCRIPTION_EVENT 指示剥离并验证末尾 4 字节 | 真实服务端回显 CRC32，格式描述、CRC32、Rotate 回归及增量交付通过 |
| 缓存事件的结束位点可能为 0 | MariaDB 11.4+ 可将 `end_log_pos` 置 0 | 按事件长度推算结束位点 | v1 Rows、过滤与零结束位点回归通过 |
| TEXT / BLOB 和整数符号可能被误判 | MariaDB 可能省略部分列元数据 | 优先使用 Binlog 自带元数据，过滤流读取表列定义，不过滤流按表缓存列定义 | 过滤与不过滤结果相同，多种类型的 SQL 文本与行镜像解码一致 |
| VARCHAR 可能错读长度前缀 | 前缀由最大字节宽度决定，utf8mb4 下 `VARCHAR(64)` 已需两字节 | 支持两种长度前缀 | 超过 255 字节的 note 已实测 |
| 获取快照水位的语句存在版本差异 | MySQL 8.4+ 的位点查询语句有变化 | 先用 `SHOW MASTER STATUS`，失败时回退 `SHOW BINARY LOG STATUS` | MariaDB 取得一致水位，Oracle MySQL 回退分支未实测 |
| 握手或 AuthSwitch 可能协商到不支持的插件 | 空密码、native 与其他插件的响应流程不同 | 支持空密码和 `mysql_native_password` SHA-1 scramble。AuthSwitch 仅接受 native 或空密码下的 `caching_sha2_password`，其他插件明确报错 | 真实空密码登录成功，HandshakeV10 与 native password 回归通过 |
| 事务中途断线可能提前推进 Checkpoint | 收到行镜像时可能尚未到达 XID | XID 前超时或断开时仍保留上一完整事务的位点 | 真实事务在 `22345` 提交，断开后依次恢复后续两笔提交。未单列 XID 前断线的实机结果 |
| packet 读到一半发生超时 | 网络超时可能出现在报文内部 | 保存已读部分，从中断位置续读 | `packet_framing_and_partial_read_timeout` 通过 |
| 快照和 Binlog 水位可能不一致 | 扫描与查询水位之间可能发生写入 | 使用 `LOCK TABLES ... READ` 覆盖快照扫描与取位点过程 | 快照 2 行，水位 `mysql-bin.000001:21210`，后续增量恢复通过。锁定期间会阻塞写入 |

### Track C · REST 丢失真实 TaskManager ResourceID

**现象与根因。** `GET /taskmanagers` 在 `tm-1`、`tm-2` 注册后返回合成的 `tm-0`、`tm-1`，强杀 `tm-1` 后仍显示 `tm-0`，按真实 ID 访问日志也受影响。`server.rs` 中的 `taskmanagers()` 通过 `Any` 向下转型获取 `DistributedBackend`，实际运行时 `JobSubmitHandler` 包装了 `DistributedBackend`，因此转型返回 `None`，服务端改用合成索引。

| 修复文件 | 修改内容 |
|---|---|
| `crates/flink-runtime-web/src/backend.rs` | 为 `WebMonitorBackend` 增加 `taskmanager_ids`，默认返回 `Ok(None)`。 |
| `crates/flink-runtime-web/src/backend/distributed.rs` | `DistributedBackend` 返回已注册 TM 的真实 `ResourceID` 列表。 |
| `crates/flink-runtime-web/src/server.rs` | 调用 `backend.taskmanager_ids().await?`，仅在结果为 `None` 时生成合成 ID，移除 `Any` 向下转型。 |
| `crates/flink-cluster/src/rest/job_submit_handler.rs` | 将 `taskmanager_ids` 与 `taskmanager_log` 转发给 `self.monitor`。 |
| `crates/flink-cluster/src/rest/tests.rs` | 增加 `rest::tests::taskmanagers_endpoint_returns_registered_resource_ids`，覆盖单 TM、多 TM 注册。 |

**复测。** 注册时 REST 正确返回 `tm-1` 和 `tm-2`，故障后只返回 `tm-2`，`GET /taskmanagers/tm-2/log` 可读到真实注册与 slot 信息。PyFlink Worker 专项一次通过，未发现新 Bug。

### Track D · 资源配置核验

Track D 未记录新增协议或集群代码 Bug。Java 低内存档启动失败由 `BashJavaUtils` 的资源下限检查解释。实测采用第二节所列参数。

## 八、未覆盖项与当前真实边界说明

### Track A · 认证、文件系统语义与指标规范

- **Hadoop 安全与拓扑。** 本机单节点、单 DataNode、单 NodeManager，HDFS 关闭权限检查。实测覆盖 SIMPLE 和基于 AMRMToken / NMToken 的 SASL 认证，未覆盖使用真实 KDC 的 Kerberos 认证。文件读写经 WebHDFS，HRPC v9 证据对应 YARN 接口。
- **YARN 负载与恢复。** 本轮运行 Rust 探测 AM，工作容器执行短期 `sleep`，没有在 YARN 上运行 Flink 业务作业。未模拟真实 AM 重启。令牌轮换等回环测试和注册恢复字段的字节测试不能代替该场景。NM 的虚拟及物理内存检查均关闭。
- **S3 / S3A 范围。** 实机为 MinIO，真实探测路径使用 `s3://`。S3 与 S3A 的 SigV4、分片兼容性另由仓库回归覆盖。S3 / OSS 公共层的修改没有对应的真实 OSS 服务端验证。MinIO 独占移动依赖 `Server` 或 `X-Minio-Error-Code` 头识别，客户端需缓存单个完整对象。
- **目录移动。** `rename_atomic` 仍拒绝对象存储目录。`rename_directory` 仅支持同桶非原子移动，拒绝跨桶、重叠路径及非空目标。移动期间应避免并发写入。复制失败时保留全部源键，目标可能已有部分副本。删除失败时可能残留源键。
- **Prometheus。** 抓取和入库通过，命名规范检查仍返回 `3`。Counter 推荐使用 `_total`，普通 Counter 不宜使用 Meter 生成的 `_count`，探测指标 `_ms` 使用了缩写。保留现有 Flink 命名约定。PromQL 的 10 秒 `rate` 仅验证正值，与单轮 Meter 的统计窗口不同。

### Track B · 真实服务版本、认证与数据类型

- **Kafka。** 仅实测单节点 KRaft。单分区、单副本及 `offsets.topic.replication.factor=1` 缺少配置回显，不能列为已验证项。原始记录未保留 Kafka 与 PostgreSQL 的完整启动命令。
- **PostgreSQL。** 真实连接采用 trust，cleartext 密码报文仅离线验证。`NUMERIC` 映射为 `Double`，存在精度损失风险。
- **MySQL。** 未实测 Oracle MySQL Server、MySQL 8 默认认证或完整 `caching_sha2_password` 流程。MySQL 8.x 的 v2 Rows Event 仅由离线编解码 fixture 验证。MariaDB 的恢复证据使用文件与位置，`gtid_set: None`。READ 锁会在快照扫描期间阻塞写入。
- **其他连接器。** 本轮未补跑真实 MongoDB 和 Elasticsearch。

### Track C · 集群故障域与 Python 依赖

- 集群 `kill -9` 实测对象为同机独立 TM 进程，未覆盖多机分布式跨节点网络。Checkpoint 自动恢复和 Savepoint 启动新作业分别验证。
- Python 3.13.5 使用单 Worker 池，环境未安装 `pyarrow` 和 `cloudpickle`。Arrow IPC 采用纯 Rust 与纯 Python 通道，批处理无需 `pyarrow` 或 `pandas`。预留 IPC 端口范围不能作为实际绑定端口的证明。

### Track D · 可比性与样本范围

- 逐行一致性仅覆盖本轮三个确定性数据集经字典序归一化后的 TSV。状态后端的 `25,550,376` 只验证 Rust 内部三种实现的回读结果。
- 同机串行测试控制了主机和输入数据。Java 的作业级样本为 N=3，Rust 的微批样本为 N=391。Java 集群与 Rust 工作负载进程的 RSS、Java 示例作业与 Rust 本地状态落盘的 Checkpoint 时长均应按各自范围解读。

## 九、原始证据索引

| 产线 | 原始证据 Markdown | 主要核验内容 |
|---|---|---|
| Track A | [track_a_hadoop_s3_prom.md](./m14-evidence/track_a_hadoop_s3_prom.md) | A3 Hadoop 启动与 TOKEN 复测、A1 MinIO 基线与修复、A2 Prometheus 抓取与命名检查 |
| Track B | [track_b_kafka_pg_mysql.md](./m14-evidence/track_b_kafka_pg_mysql.md) | Kafka 事务、PostgreSQL 逻辑复制、MariaDB Binlog 位点、连接器回归与最终清理 |
| Track C | [track_c_pyflink_cluster.md](./m14-evidence/track_c_pyflink_cluster.md) | Python Worker、Standalone 进程、故障前后 REST 响应、快照文件与 ResourceID 修复 |
| Track D | [track_d_java_flink_benchmark.md](./m14-evidence/track_d_java_flink_benchmark.md) | 同机串行方案、逐行校验、集群资源、工作负载与状态后端原始数据 |
