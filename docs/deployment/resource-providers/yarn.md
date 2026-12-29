# YARN 部署

[`flink-yarn`](../../../crates/flink-yarn/src/lib.rs) 提供会话模式（Session）和应用模式（Application）。客户端通过 `YarnClusterDescriptor` 暂存文件并向 YARN ResourceManager（RM）提交应用。ApplicationMaster（AM）注册后，`YarnResourceManagerDriver` 向 RM 申请容器，再通知对应的 NodeManager（NM）启动 TaskManager。

> **M8 全阶段已正式签收。** M8 通过 HTTP 访问 RM REST v1 和 AMRM、NM 网关，使用原生 `flink-yarn-am` 启动会话或执行一个 JobGraph。M11 增加了 HTTPS 和[原生 Java Hadoop YARN 直连](#原生-java-hadoop-yarn-直连)。协议测试使用本地模拟服务，目标集群的互通性还需单独验证。

## 快速入门

### 准备工作

- 按[构建与运行](../cli.md#构建与运行)准备 `flink`、`flink-yarn-am` 和 `flink-taskmanager`。默认情况下，CLI 从 `flink` 所在目录选取后两个可执行文件。
- 确认提交端可访问 RM REST v1，工作节点可连接 AM 公布的 RPC 地址。以下 CLI 示例使用默认的 `flink-yarn-am` 入口，AM 还需访问 [AMRM 和 NM 的 HTTP/JSON 网关](#客户端接口)。通过 Rust API 直连时，请改为开放 RM 调度器和 NM 的 RPC 端口。
- 选择有可用容量的队列和各节点可访问的[暂存目录](#文件暂存与清理)。使用 `hdfs://` 时须能访问 WebHDFS。启用认证时，请先准备[HTTP 凭据](#身份验证与令牌续期)。

### 启动会话集群

以下示例在工作区根目录运行。请将 RM 地址、队列和暂存根目录替换为测试集群中的值。首次检查参数时，可在部署命令末尾加上 `--dry-run`。

```bash
target/debug/flink yarn-session \
  --rm-endpoint http://rm:8088 --queue default \
  --staging-dir hdfs://namenode:9870/tmp/flink-m8 \
  --taskmanager-slots 2 --output json
```

[`YarnClusterDeployer`](../../../crates/flink-clients/src/deployment/yarn_cluster_deployer.rs) 提交后读取 RM 报告。`result.application_id` 标识本次应用，`result.rest_endpoint` 优先使用可解析的跟踪地址。AM 尚未注册或跟踪地址不可用时，CLI 返回首个 RM 下的 `/proxy/<application-id>` 地址。确认该地址可达后，用 [`flink run`](../cli.md#提交作业) 提交作业。作业完成后，AM 释放空闲工作容器，会话继续运行。

### 启动应用集群

准备[版本 1 的 JobGraph 文件](../cli.md#提交作业)，再运行以下命令。CLI 会读取本地文件并将作业图随原生二进制文件一起分发。

```bash
target/debug/flink yarn-application \
  --rm-endpoint http://rm:8088 --queue default \
  --staging-dir hdfs://namenode:9870/tmp/flink-m8 \
  --job-graph jobgraph.json --output json
```

应用模式只运行绑定的作业。作业到达全局终态后，AM 关闭 REST 和 RPC 服务并向 RM 注销。短作业可能在客户端连接 REST 服务前完成，可从 RM 应用报告查看终态。更多选项见[部署集群](../cli.md#部署集群)。

## 在内存中启动会话

以下示例使用 `mem://` 暂存文件。提交成功后，模拟 RM 将应用标记为 `Accepted`。AM 注册后状态变为 `Running`，下一次心跳可以取得分配结果。

```rust
use flink_filesystems::FileSystemRegistry;
use flink_yarn::{
    MockYarnClient, YarnClusterDescriptor, YarnConfigOptions, YarnResourceManagerDriver,
};
use std::sync::Arc;

#[tokio::main(flavor = "current_thread")]
async fn main() -> rh_common_error::Result<()> {
    let rm = Arc::new(MockYarnClient::new());
    let options = YarnConfigOptions {
        staging_directory: Some("mem://demo/home".into()),
        ..Default::default()
    };
    let descriptor = YarnClusterDescriptor::new(
        options.clone(), rm.clone(), Arc::new(FileSystemRegistry::new()),
    )?;
    let session = descriptor.deploy_session_cluster().await?;
    let submission = rm.submission_context(session.application_id)?;
    let mut driver = YarnResourceManagerDriver::new(
        Arc::new(rm.amrm_client()), options.clone(), &submission,
    )?;
    driver.initialize("http://manager:8081").await?;
    driver.request_resource(options.task_manager).await?;
    driver.heartbeat().await?;
    assert_eq!(driver.active_containers().len(), 1);
    session.kill().await
}
```

这里的跟踪地址由 AM 注册时提供。模拟客户端只记录该地址，查看应用状态应调用 `session.get_application_report().await`。

## 部署模式与集群管理

[`YarnClusterDescriptor`](../../../crates/flink-yarn/src/cluster/yarn_cluster_descriptor.rs) 可用 `new(options, client, registry)` 或 `from_configuration(&config, client, registry)` 创建。`options()` 返回解析后的配置。显式设置 `execution.target` 时，它必须与调用的部署方法一致。下表给出直接调用描述符时的默认应用名。

| 模式 | 方法 | 部署目标 | 默认应用名 |
| --- | --- | --- | --- |
| 会话 | `deploy_session_cluster()` | `yarn-session` | `Flink session cluster` |
| 应用 | `deploy_application_cluster(application)` | `yarn-application` | `Flink Application Cluster` |

应用模式接收 `ApplicationConfiguration { main_class: Option<String>, program_arguments: Vec<String> }`。程序参数不能含 NUL，按数组写入 `$internal.application.program-args`。使用 [`NativeBinaryDistribution`](#原生二进制文件分发) 时，`main_class` 必须为 `None`。未使用该分发方式时，`pipeline.jars` 最多指定一个 JAR。如指定 Java 主类，名称不得为空白或含控制字符，并写入 `$internal.application.main`。

提交前，描述符查询队列。托管 AM 的内存或虚拟核心数超过可用容量时，返回 `ErrorCode::Backpressure`。检查通过后，RM 分配新的 `ApplicationId`，描述符暂存文件、构建上下文并调用 `submit_application`。成功返回的 `YarnClusterClient` 带有 `application_id`。

- `retrieve(id)` 获取尚未结束的应用，`retrieve_configured()` 使用 `yarn.application.id`。提交新应用始终分配新 ID。
- `get_application_report()` 每次读取最新的 `ApplicationReport`，包括状态、尝试编号、跟踪地址和诊断消息。已有句柄也能读取终态报告。
- `kill_cluster(id)` 或句柄的 `kill()` 先请求 RM 终止应用，成功后才清理该应用的暂存目录。RM 调用失败时保留文件。

## YARN 配置

[`YarnConfigOptions::from_configuration`](../../../crates/flink-yarn/src/config.rs) 与 `TryFrom<&Configuration>` 都会解析并校验配置。也可修改 `YarnConfigOptions::default()` 的公开字段后调用 `validate()`。下表中的“非空文本”要求去掉首尾空白后不为空，且不得含控制字符。“正整数”指 `1..=2147483647`。路径须为非空文本且能通过 `Path::parse`。

### 应用与调度

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `execution.target` | `target` | `Option<YarnDeploymentTarget>` | `None` | `yarn-session` 或 `yarn-application`，不区分大小写。 |
| `yarn.application.id` | `application_id` | `Option<ApplicationId>` | `None` | `application_<时间戳>_<序号>`，两段为十进制数字，分别解析为 `u64`、`u32`。显示时序号至少 4 位。 |
| `yarn.properties-file.location` | `properties_file_location` | `Option<String>` | `None` | 非空文本。保存会话属性目录设置，描述符不会自动写入属性文件。 |
| `high-availability.type` | `high_availability` | `Option<String>` | `None` | 非空文本。缺省时依次读取 `high-availability`、`recovery.mode`。设置为 `none`（不区分大小写）或未设置时关闭 HA。 |
| `high-availability.cluster-id` | `high_availability_cluster_id` | `Option<String>` | `None` | 非空文本。未指定时保留额外配置中的值，否则使用新应用 ID。 |
| `yarn.application.name` | `application_name` | `Option<String>` | `None` | 非空文本。提交时按部署模式选择默认名称。 |
| `yarn.application.queue` | `queue` | `String` | `default` | 非空文本，队列必须存在。 |
| `yarn.application.type` | `application_type` | `String` | `Apache Flink` | 非空文本。 |
| `yarn.application.priority` | `priority` | `Option<u32>` | `-1` → `None` | 按 `i32` 解析，负数交由 RM 决定，0 有效。 |
| `yarn.tags` | `tags` | `BTreeSet<String>` | 空集合 | 按逗号拆分，去除首尾空白、空项和重复项。单个标签须为非空文本且提交时不能含逗号。 |
| `yarn.application.node-label` | `node_label` | `Option<String>` | `None` | AM 节点标签，非空文本。 |
| `yarn.taskmanager.node-label` | `task_manager_node_label` | `Option<String>` | `None` | 非空文本。未设置时，TaskManager 申请继承 AM 标签。 |
| `yarn.application-attempts` | `application_attempts` | `u32` | `1`，启用 HA 时为 `2` | AM 最大尝试次数，正整数。显式配置优先。 |
| `yarn.application-attempt-failures-validity-interval` | `attempt_failures_validity_interval_ms` | `i64` | `10000` ms | 正毫秒数，或 `-1` 表示整个应用生命周期。 |
| `yarn.application.unmanaged-am` | `unmanaged_am` | `bool` | `false` | `true` 或 `false`。为真时由外部启动 AM，模拟 RM 不预留 AM 容量。 |

### 进程资源与心跳

`app_master` 和 `task_manager` 的类型均为 [`ResourceSpec`](../../../crates/flink-yarn/src/types.rs)，分别包含内存和虚拟核心数。申请时两个维度都必须满足要求。

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `jobmanager.memory.process.size` | `app_master.memory_mb` | `u32` | `1024` MiB | 换算为 MiB 后须为正整数。 |
| `yarn.appmaster.vcores` | `app_master.vcores` | `u32` | `1` | 正整数。 |
| `taskmanager.memory.process.size` | `task_manager.memory_mb` | `u32` | `1728` MiB | 换算为 MiB 后须为正整数。 |
| `yarn.containers.vcores` | `task_manager.vcores` | `u32` | `-1` → 槽数 | `-1` 或正整数。读取配置时，省略或指定 `-1` 均使用每个 TaskManager 的槽数。 |
| `taskmanager.numberOfTaskSlots` | `slots_per_task_manager` | `u32` | `1` | 正整数。 |
| `yarn.application-master.port` | `application_master_port` | `String` | `0` | 单个 `u16` 端口、升序或等值范围、逗号分隔的组合，如 `50100-50200,51234`。0 表示动态端口。 |
| `yarn.heartbeat.interval` | `heartbeat_interval` | `Duration` | `5` 秒 | 无待分配请求时使用，必须大于 0，裸整数按秒解析。兼容 `yarn.heartbeat-delay`。 |
| `yarn.heartbeat.container-request-interval` | `container_request_heartbeat_interval` | `Duration` | `500` ms | 有待分配请求时使用，必须大于 0，裸整数按毫秒解析。 |
| `yarn.maximum-failed-containers` | `max_failed_containers` | `u32` | `3` | 每次 AM 尝试的工作容器失败上限，正整数。兼容 `yarn.max-failed-containers`。 |

**请显式指定内存单位。** 直接用 `YarnConfigOptions` 读取配置时，无单位的值、`b` 和 `bytes` 均按字节解析，按 1024 进制换算成 MiB，舍去不足 1 MiB 的部分。也支持 `k/kb/kib`、`m/mb/mib`、`g/gb/gib`、`t/tb/tib`。例如 `2048` 会被换算为 0 MiB 并被拒绝，`2048m` 和 `2 GiB` 均得到 2048 MiB。[CLI 部署选项](../cli.md#通用部署选项)和 [Native Kubernetes](native_kubernetes.md) 配置中的无单位整数均按 MiB 解析。

心跳间隔支持 `ms/millisecond/milliseconds`、`s/sec/second/seconds`、`m/min/minute/minutes` 和 `h/hour/hours`。内存和时间均接受整数，单位不区分大小写，溢出时返回配置错误。

### 文件与类路径

列表可写为分号分隔的字符串或 JSON 字符串数组，空字符串表示空列表。路径列表中的每一项都须为有效路径，例如 `a.jar;;b.jar` 含空项，会导致配置错误。

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `yarn.staging-directory` | `staging_directory` | `Option<String>` | `None` | 暂存根路径。未设置时优先使用非空的 `HOME`，再回退到系统临时目录。 |
| `yarn.file-replication` | `file_replication` | `Option<u16>` | `-1` → `None` | `-1` 或 `1..=32767`。保留副本数提示，上传器未设置后端副本数。 |
| `yarn.flink-dist-jar` | `flink_dist_jar` | `Option<String>` | `None` | 发行包 JAR 路径，须以 `.jar` 结尾。 |
| `yarn.ship-files` | `ship_files` | `Vec<String>` | 空列表 | 文件或目录路径，兼容 `yarn.ship-directories`。 |
| `yarn.ship-archives` | `ship_archives` | `Vec<String>` | 空列表 | 归档文件路径，支持 `.tar.gz`、`.tar`、`.tgz`、`.dst`、`.jar`、`.zip`。 |
| `yarn.provided.lib.dirs` | `provided_lib_dirs` | `Vec<String>` | 空列表 | 已上传的库目录，末级目录名不能为 `usrlib`。 |
| `yarn.provided.usrlib.dir` | `provided_usrlib_dir` | `Option<String>` | `None` | 应用模式下原地注册的用户库目录。 |
| `pipeline.jars` | `pipeline_jars` | `Vec<String>` | 空列表 | 路径须以 `.jar` 结尾。未使用原生分发时，应用模式最多一个。 |
| `yarn.classpath.include-user-jar` | `classpath_include_user_jar` | `UserJarInclusion` | `ORDER` | `DISABLED`、`FIRST`、`LAST`、`ORDER`，不区分大小写。兼容 `yarn.per-job-cluster.include-user-jar`。 |
| `yarn.application.binary` | `application_binary` | `Option<String>` | `None` | AM 可执行文件路径。直接使用旧版二进制选项时暂存为 `bin/jobmanager`。 |
| `yarn.taskmanager.binary` | `task_manager_binary` | `Option<String>` | `None` | TaskManager 可执行文件路径。直接使用旧版二进制选项时暂存为 `bin/taskmanager`。 |

JAR 和归档后缀校验不区分大小写。构建类路径时，只选取本地化名称以小写 `.jar` 结尾且类型为 `File` 的资源，排除 `plugins/`。类路径以 `.` 开头，使用 `:` 分隔。`usrlib/` 下的用户 JAR 可以排除（`DISABLED`）、前置（`FIRST`）、后置（`LAST`）或与系统 JAR 一起按本地化名称排序（`ORDER`）。

### 安全与启动命令

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `yarn.view.acls` | `view_acls` | `Option<String>` | `None` | 原样传入 `VIEW_APP`，构建上下文时校验。 |
| `yarn.modify.acls` | `modify_acls` | `Option<String>` | `None` | 原样传入 `MODIFY_APP`，构建上下文时校验。 |
| `yarn.security.appmaster.delegation.token.services` | `app_master_token_services` | `Vec<String>` | `["hadoopfs"]` | 服务名列表，每项为非空文本。 |
| `yarn.security.kerberos.ship-local-keytab` | `ship_local_keytab` | `bool` | `true` | `true` 或 `false`，控制是否按本地化资源键校验 keytab 路径。 |
| `yarn.security.kerberos.localized-keytab-path` | `localized_keytab_path` | `String` | `krb5.keytab` | 非空文本。启用分发时须为安全的相对资源键。 |
| `env.java.home` | `java_home` | `Option<String>` | `None` | 非空文本，写入容器环境变量 `JAVA_HOME`。 |
| `yarn.container-start-command-template` | `container_start_command_template` | `String` | `DEFAULT_COMMAND_TEMPLATE` | 只接受下文所列占位符，必须含 `%java%` 和 `%class%`，不得重复。 |
| `env.java.opts.all` | `app_master_jvm_args`、`task_manager_jvm_args` | `Vec<String>` | 空列表 | 先解析公共 JVM 参数，再追加各角色参数。 |
| `env.java.opts.jobmanager` | `app_master_jvm_args` | `Vec<String>` | 空列表 | 追加 AM 的 JVM 参数。 |
| `env.java.opts.taskmanager` | `task_manager_jvm_args` | `Vec<String>` | 空列表 | 追加 TaskManager 的 JVM 参数。 |

ACL 不得含控制字符，通配符 `*` 只能单独使用。JVM 参数按空白分词，支持单引号、双引号和转义，不执行变量替换。含 NUL、末尾转义符或未闭合的引号会导致解析失败。表中的兼容键只在主键缺失时生效。

## 文件暂存与清理

[`YarnApplicationFileUploader`](../../../crates/flink-yarn/src/staging/yarn_application_file_uploader.rs) 通过 `flink-filesystems` 的 [`FileSystemRegistry`](../../../crates/flink-filesystems/src/registry.rs) 解析源路径和暂存目录。默认注册表只包含 `file` 和 `mem`。本地路径和 `file:///` 使用基于 [`rh-common-fs` 的本地实现](../../../crates/flink-filesystems/src/local.rs)。`mem://` 适用于同一注册表内的测试。

**使用 HDFS 时**，Rust 调用方须在传给描述符的同一注册表上调用 `register_hdfs` 或 `register_hdfs_with_tls` 注册 [WebHDFS 实现](../../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs)，也可以通过 `register_factory(scheme, factory)` 注册自己的 `FileSystemFactory`。CLI 已调用 `register_hdfs`。默认从 `hdfs://` URI 取得主机和端口，未给出端口时使用 `9870`。如果 URI 指向 HDFS RPC 端口或逻辑服务名，请用 `FLINK_YARN_WEBHDFS_ENDPOINT` 或 `-Dyarn.webhdfs.endpoint=<HTTP 或 HTTPS 地址>` 指定实际的 WebHDFS 端点。证书和两跳认证配置见 [HDFS 与 WebHDFS HTTPS/TLS](../filesystems/hdfs.md)。

1. `new(registry, root, id)` 预留 `<root>/.flink/<application-id>`。目录已存在时拒绝接管。上传器使用 `WriteMode::NoOverwrite` 原子写入所有权标记 `.flink-yarn-owner`。
2. `upload_bytes` 发布生成的内容，`upload_file` 复制文件。每个文件通过 `write_atomic` 写入，WebHDFS 先写临时文件，再以 `RENAME` 发布，不覆盖已有目标。`ship` 递归复制目录并保留顶层名称。归档须为文件，按 `ResourceType::Archive` 登记。`register_provided_directory` 就地登记公开库，清理时保留源文件。
3. `application_dir()` 返回暂存目录，`local_resources()` 返回按容器内相对路径索引的 `LocalResources`。资源键不得重复，不得含反斜杠、冒号、空路径段、`.`、`..` 或所有权标记。登记时回读目标文件，核对读取前后的元数据，记录字节长度、修改时间戳（Unix 毫秒）和 IEEE CRC-32。[`LocalResource::verify`](../../../crates/flink-yarn/src/staging/yarn_local_resource_descriptor.rs) 可重新检查这三项。
4. 提交成功后 `commit()` 将文件留给应用。提交失败时调用 `cleanup()` 回滚，未提交的上传器被丢弃时也尝试回滚。已提交目录用 `cleanup_application(registry, root, id)` 清理，删除前校验标记中的应用 ID。

使用 `register_single_local_resource` 时，`YarnResourceSource::Bytes` 和 `LocalPath` 会把内容上传到本次应用的目录。`YarnResourceSource::RemoteUri` 调用 `register_remote_resource`，读取并校验已有文件，保留原 URI，不复制文件，也不取得其所有权。请将需要跨应用复用的文件放在应用暂存目录之外。

`with_flink_settings` 可添加配置。描述符将部署目标、新应用 ID、资源参数等写入 `config.yaml`，采用与 YAML 1.2 兼容的 JSON 编码。需要分发的应用 JAR 本地化到 `usrlib/`。`with_tokens(DelegationTokens(...))` 接收调用方提供的容器凭据，令牌单独传入启动上下文，调试输出会隐藏内容，令牌不写入暂存文件。

### 原生二进制文件分发

[`NativeBinaryDistribution`](../../../crates/flink-yarn/src/cluster/native_binary_dist.rs) 为两个角色分别选择资源来源，可混用字节、本地文件和已上传的 URI。通过 `with_native_binary_distribution` 交给描述符后，原生分发优先于旧版二进制选项和 JVM 模板。`with_job_graph` 或 `with_job_graph_source` 可附加作业图，`with_artifact` 可添加其他文件。

| 容器内的 `LocalResource` 键 | 用途 |
| --- | --- |
| `flink-jobmanager` | CLI 将 `--am-binary` 指定的 AM（默认 `flink-yarn-am`）本地化为此名称，启动命令为 `./flink-jobmanager --serve`。 |
| `flink-taskmanager` | `--tm-binary` 指定的工作进程，默认以 `./flink-taskmanager --serve` 启动。 |
| `config.yaml` | AM 通过 `FLINK_CONFIG_FILE` 读取的部署配置。 |
| `jobgraph` | 随应用分发的作业图。`FLINK_JOB_GRAPH_FILE` 和 `application.job-graph-file` 指向该文件，显式附带的图优先于继承的内联 JSON。 |

原生启动命令不依赖 Java 主类或 JVM 类路径。应用参数保留在 `config.yaml` 中，与进程启动参数分开。

## 构建提交和启动上下文

[`ApplicationSubmissionContextBuilder::new(id, resource, am_container)`](../../../crates/flink-yarn/src/context.rs) 将应用 ID、AM 资源和 AM 启动上下文组合成 `ApplicationSubmissionContext`。可以通过 `name`、`queue`、`application_type`、`max_attempts`、`attempt_failures_validity_interval_ms`、`node_label`、`priority`、`tags` 和 `unmanaged_am` 设置调度参数。`build()` 同时校验调度参数和嵌套的启动上下文。

`ContainerLaunchContextBuilder::java(main_class)` 构建 Java 命令，`new(executable)` 构建原生命令。可以通过 `env`、`local_resource`、`local_resources`、`args`、`tokens`、`acls` 和 `redirect_logs` 添加启动信息。`build()` 生成一条按参数边界转义的命令，连同环境变量、本地化资源、令牌和 ACL 一起返回 `ContainerLaunchContext`。原生命令不接受 JVM 参数或堆大小设置。

Java 模式通过 `jvm_args`、`jvm_memory` 和 `command_template` 配置启动命令。`jvm_memory` 接受正的 MiB 值并生成 `-Xmx`。默认模板如下，各占位符以空白分隔，`%logging%` 当前展开为空字符串。

```text
%java% %jvmmem% %jvmopts% %logging% %class% %args% %redirects%
```

未使用 `NativeBinaryDistribution` 时，描述符仍保留 Java 命令模板。会话和应用的默认 Java 入口分别为 `YarnSessionClusterEntrypoint`、`YarnApplicationClusterEntryPoint`，TaskManager 使用 `YarnTaskExecutorRunner`。单独设置旧版二进制选项时，对应角色改用 `./bin/jobmanager` 或 `./bin/taskmanager`。AM 上下文记录 `_APP_ID`、`_FLINK_YARN_FILES`、`_CLIENT_SHIP_FILES` 等变量。驱动根据 AM 上下文构建工作容器的本地化资源和令牌，并传入容器 ID、节点主机名、内存、槽数和资源 ID。

## 原生 ApplicationMaster 入口

[`flink-yarn-am`](../../../crates/flink-cluster/src/bin/flink-yarn-am.rs) 通过 [`YarnSessionClusterEntrypoint`](../../../crates/flink-cluster/src/yarn_session_entrypoint.rs) 同时支持会话和应用模式。它先绑定 REST 和 RPC 端口，再用实际跟踪地址注册 AM。一般由 YARN 启动该进程。也可以在提交前单独校验配置和应用文件。

```bash
target/debug/flink-yarn-am --dry-run --mode application \
  --rm-endpoint http://rm:8088 --job-graph jobgraph.json
```

[`YarnAmEntrypointConfig`](../../../crates/flink-cluster/src/yarn_session_entrypoint/config.rs) 按命令行、环境变量、配置文件的优先级解析参数。下表是 **AM 进程**的选项，与提交端的 `flink yarn-session`、`flink yarn-application` 分开使用。

| 命令行选项 | 环境变量 | 说明 |
| --- | --- | --- |
| `--config <path>` | `FLINK_CONFIG_FILE` | TOML 文件，或描述符生成的扁平 JSON 格式 `config.yaml`。不解析任意 YAML。 |
| `--app-id <id>`、`--application-id <id>` | `FLINK_YARN_APP_ID`、`_APP_ID` | 注册时必须有应用 ID。两个环境变量同时存在时优先使用前者。 |
| `--rm-endpoint <url>` | `FLINK_YARN_RM_ENDPOINTS` | 可重复指定，环境变量可用逗号或分号分隔。缺省使用 `http://localhost:8088`。 |
| `--rest-bind <ip:port>`、`--rest-addr <ip:port>` | `FLINK_YARN_REST_BIND` | 默认监听 `0.0.0.0:8081`。绑定通配地址时，用 RPC 监听地址的 IP 发布跟踪地址。 |
| `--rpc-host <host>`、`--rpc-port <port>` | `FLINK_JOBMANAGER_RPC_ADDRESS`、`FLINK_JOBMANAGER_RPC_PORT` | 主机未配置时使用 `NM_HOST`，再回退到 `127.0.0.1`。端口默认 `0`，由系统分配。 |
| `--mode <模式>` | `FLINK_YARN_MODE` | 接受 `session`、`yarn-session`、`application`、`yarn-application`。未指定模式时，有作业图则选应用模式，否则选会话模式。 |
| `--job-graph <path>`、`--from-savepoint <path>` | `FLINK_JOB_GRAPH_FILE`、`FLINK_FROM_SAVEPOINT` | 应用模式必须提供作业图，恢复路径可选并覆盖图中的路径。会话模式不接受这两项启动参数。 |
| `--tm-binary <path>` | `FLINK_YARN_TM_BINARY` | 覆盖工作容器中的可执行文件路径。未覆盖时使用本地化的 `./flink-taskmanager`。 |
| `--taskmanager-slots <n>` | `FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS` | 每个工作容器的槽数，默认 1。 |
| `--delegation-token <token>` | `FLINK_YARN_DELEGATION_TOKEN` | 已取得的 Delegation Token。建议通过环境变量提供，避免令牌出现在命令行中。 |
| 无 | `FLINK_YARN_SPNEGO_TOKEN` | 调用方预先生成的 SPNEGO 票据。 |
| 无 | `_CLIENT_SHIP_FILES` | 以分号分隔的资源描述符。AM 从中选取 `flink-taskmanager` 供工作容器本地化。 |
| `--serve` | 无 | 接受原生分发的启动标志，直接运行 AM 时可省略。 |
| `--dry-run` | 无 | 校验配置和作业图，不要求真实应用 ID，不绑定端口也不注册 AM。 |
| `-h`、`--help` | 无 | 显示帮助并退出。 |

[工作容器管理](../../../crates/flink-cluster/src/yarn_session_entrypoint/workers.rs)根据所需槽数和已注册工作节点的空闲槽数申请容器。启动 TaskManager 时传入实际的 JobManager RPC 地址和端口。等待注册超时后，AM 撤回本次未满足的请求，并尝试停止已分配的工作容器。释放工作节点时，AM 先请求 NM 停止容器，再向 RM 归还分配。仅调用驱动的 `release_resource` 不会发送 NM 停止请求。

## 资源申请与故障恢复

### 客户端接口

[三个异步 trait](../../../crates/flink-yarn/src/client/mod.rs)分别处理应用提交、容器分配和进程启停。HTTP 客户端通过 TCP 发送真实的 HTTP/1.1 请求，也可在测试中使用内存实现。

| 接口 | 方法 | 内置实现 |
| --- | --- | --- |
| `YarnClient`（客户端到 RM） | `create_application`、`submit_application`、`get_application_report`、`list_applications`、`kill_application`、`get_queue_info` | `HttpYarnClient`、`MockYarnClient` |
| `AMRMClient`（也导出为 `YarnResourceManagerClient`） | `register_application_master`、`unregister_application_master`、`request_container`、`cancel_container_request`、`release_container`、`allocate` | `HttpAMRMClient`、`NativeYarnAmrmClient`、`MockAMRMClient` |
| `YarnNodeManagerClient`（AM 到 NM） | `start_container`、`stop_container` | `HttpYarnNodeManagerClient`、`NativeYarnNodeManagerClient`、`MockYarnNodeManagerClient`、`MockAMRMClient` |

[`DefaultYarnResourceManagerClientFactory`](../../../crates/flink-yarn/src/client/default_yarn_resource_manager_client_factory.rs) 的 `create_yarn_client()` 创建 RM REST v1 客户端，用于访问 `/ws/v1/cluster/apps` 和 `/ws/v1/cluster/scheduler` 等资源。`create_amrm_client()` 与 `create_resource_manager_client()` 等价，创建 AMRM 客户端。两种客户端共享最近成功的 RM 和凭据提供者。

默认的 `YarnTransportMode::HttpJson` 需要兼容以下约定的 HTTP/JSON 网关。网关应对重试的请求去重。使用 [Hadoop IPC](#选择-amrm-和-nm-的传输方式) 时，AM 直接连接调度器和 NM，无需这两个网关。

- AMRM 向 `/ws/v1/cluster/apps/{applicationId}/amrm/{operation}` 发送 `POST`，操作包括 `register`、`request`、`allocate`、`cancel`、`release` 和 `unregister`。
- [`DefaultYarnNodeManagerClientFactory`](../../../crates/flink-yarn/src/client/default_yarn_node_manager_client_factory.rs) 的 `create_node_manager_client()` 创建 NM 客户端。分配结果的 `nodeId` 必须指向该节点的 HTTP 或 HTTPS 网关。启动和停止请求分别发送到 `/ws/v1/node/containers/{containerId}/start` 和 `/ws/v1/node/containers/{containerId}/stop`。

[`MockYarnClient::new()`](../../../crates/flink-yarn/src/mock.rs) 创建独立调度器，默认队列容量为 65536 MiB 和 64 个虚拟核心。`set_queue_capacity` 可调整容量。`amrm_client()` 创建共享该调度器的新 AM 会话，克隆会话句柄可共享同一次注册。模拟调度器按请求 ID 顺序分配，暂时无法满足的请求保留在队列中，后续较小的请求仍可获批。

### RM 高可用与重定向

[HTTP 传输层](../../../crates/flink-yarn/src/client/http.rs)接受 `http://` 和 `https://` 端点。可在 `YarnClientTransportConfig.rm_endpoints` 中按顺序列出 RM 地址。CLI 可通过 `FLINK_YARN_RM_ENDPOINTS` 指定逗号分隔的地址列表。需要加密时，请为所有候选 RM 显式指定 `https://`，避免故障切换时连接明文端点。

- 收到 HTTP `302` 或 `307` 时，客户端保留请求方法和请求体，跟随重定向到 Active RM。`max_redirects` 限制单次操作的累计跳转次数，默认为 5。成功后优先访问匹配的已配置 RM。
- 客户端拒绝从 HTTPS 重定向至 HTTP。请求携带 SPNEGO、Delegation Token、续期令牌或启动上下文凭据，或者配置了 mTLS 或 `server_name` 时，只允许跳转至受信的源。RM 必须预先列出目标协议、主机和端口，主机名比较不区分大小写。NM 请求只信任本次分配指定的源。
- 网络错误或 HTTP `408`、`429`、`500`、`502`、`503`、`504` 会触发端点切换。全部端点暂时失败后，默认再尝试 2 轮，轮间等待 200 ms。

### 身份验证与令牌续期

[`YarnSecurityConfig`](../../../crates/flink-yarn/src/security/kerberos_delegation_token.rs) 默认不携带凭据。Kerberos 登录和服务票据生成由调用方通过 GSSAPI 完成。客户端透传 SPNEGO 票据，使用 `Authorization: Negotiate …` 请求头。仅配置 principal 和 keytab 无法登录，HTTP 认证实现不会把 keytab 内容或本地路径发给 YARN。

可通过 `with_token_provider` 为客户端或工厂设置凭据提供者。每次发送、重试和重定向前都重新读取凭据。Delegation Token 同时放入 `X-Hadoop-Delegation-Token` 请求头和经过编码的 `delegation` 查询参数，请避免在访问日志中记录令牌。

| 提供者 | 行为 |
| --- | --- |
| `StaticDelegationTokenProvider` | 使用已有凭据，拒绝已知过期的令牌，不启动续期任务。CLI 和原生 AM 默认使用此实现，可分别通过 `FLINK_YARN_SPNEGO_TOKEN`、`FLINK_YARN_DELEGATION_TOKEN` 提供凭据。 |
| `RenewingDelegationTokenManager` | 由 Rust 调用方显式创建，需要 SPNEGO 和正的 `renew_interval_ms`（默认 3600000 ms）。缺少令牌或令牌过期时，以 principal 为续期人向 `/ws/v1/cluster/delegation-token` 申请令牌。有效令牌通过 `/ws/v1/cluster/delegation-token/expiration` 续期。首次成功取得凭据后启动后台续期，空闲时也会运行。 |

提交端和 AM 分别读取 HTTP 凭据。CLI 将 Delegation Token 放入 AM 启动上下文的凭据区，不会把提交端的认证环境变量写入 `config.yaml`。如果 AMRM 或 NM 网关要求认证，请确保 AM 进程能通过[入口配置](#原生-applicationmaster-入口)取得凭据。

令牌服务暂时不可用时，续期管理器可以继续使用尚未过期的令牌。`webhdfs_config` 生成的是当次凭据快照，续期后需要重新获取快照并更新 WebHDFS 实例。

### 心跳与容器分配

[`YarnResourceManagerDriver::new`](../../../crates/flink-yarn/src/driver/mod.rs) 接受同时实现 AMRM 和 NM 接口的客户端。使用独立客户端时调用 `with_clients(rm, nm, options, &submission)`。

1. 用 `initialize(tracking_url)` 注册 AM，每个驱动只能初始化一次。注册后，可用 `is_running()` 检查驱动状态。
2. `request_resource(ResourceSpec)` 申请一个容器，返回 `u64` 请求 ID。用 `pending_requests()` 查看未满足的请求，`cancel_request(request_id)` 可撤回请求。
3. 调用方按 `heartbeat_interval()` 返回的间隔主动调用 `heartbeat()`。驱动通过 `allocate` 接收 `AllocateResponse`，先处理完成通知，再按请求 ID 匹配新分配。没有对应请求的容器会被归还。资源不足或标签不符时，驱动归还容器并重新申请。
4. NM 接受启动请求后，`active_containers()` 中会出现对应的 `YarnWorkerNode`。`release_resource(container_id)` 主动释放容器，迟到的完成通知不会再次触发申请。

以上是手动驱动心跳的方式。原生 AM 使用[后台心跳循环](../../../crates/flink-yarn/src/driver/heartbeat_loop.rs)。`YarnHeartbeatLoop::new(driver).start(tracking_url)` 先注册 AM 再启动 Tokio 任务，已初始化的驱动可改用 `spawn()`。两种方式都返回可克隆的 `YarnDriverHandle`。

- 通过句柄调用 `request_resource`、`release_resource` 或 `cancel_request`，成功后会唤醒循环。`wake_up()` 可提前请求一次心跳。存在待分配请求时，循环采用较短的申请间隔。
- 用 `with_event_handler` 注册 `YarnWorkerEventHandler`。`on_worker_started`、`on_worker_terminated`、`on_fatal_error` 依次对应启动成功、结束或主动释放、不可恢复的错误。回调运行在心跳任务上，应避免阻塞。
- 普通 `allocate` 传输错误保留待处理的请求。循环对连续的网络、RPC 或 I/O 错误默认最多重试 3 次，每次等待 1 秒，心跳成功后重新计数。可用 `with_transport_retry` 调整。收到 `ErrorCode::Fencing` 时，旧驱动停止并清空本地记录，避免注销新的 AM。消费分配结果后若处理失败，驱动尝试以 `Failed` 注销并停止。
- 使用 `shutdown(final_state, diagnostics)` 处理完已接收的命令、注销 AM 并等待任务退出。未关闭就丢弃全部句柄时，后台任务尝试以 `Failed` 注销。

### 容器失败与 AM 重试

| 容器事件 | 是否计入 `failed_containers()` | 处理方式 |
| --- | --- | --- |
| `Success`（0）、`Released`（-105） | 否 | 结束该项需求。 |
| `Preempted`（-102） | 否 | 按原资源规格重新申请。 |
| `OutOfMemory`（-103、-104）、其他 `Failed(code)` | 是 | 未达到上限时重新申请。 |
| NM 启动失败 | 是 | 先释放容器，未达到上限时重新申请。 |

同一次 AM 尝试中，计入的失败次数达到 `max_failed_containers` 时，驱动立即以 `Failed` 注销应用。默认第 3 次计入的失败触发该行为。可用 `MockAMRMClient::complete_container` 和 `fail_next_start` 模拟这些事件。

AM 自身的重试单独计数。`MockYarnClient::fail_application_master(id, now_ms, reason)` 使用显式、不得回退的毫秒时间。正的有效窗口仅保留距当前时间严格小于窗口长度的失败，`-1` 保留全部。未达 `application_attempts` 时释放原工作容器，增加尝试编号并回到 `Accepted`，需要新的 AM 注册。达到上限后进入 `Failed`。

正常结束可调用 `terminate()`，等效于以 `Finished` 注销。`deregister_application(state, diagnostics)` 允许指定终态和诊断消息。`YarnApplicationState::try_from(JobStatus)` 只将 `Finished`、`Failed`、`Canceled` 分别映射为 `Finished`、`Failed`、`Killed`。注销释放调度资源，已提交的暂存文件需另行清理。

## 原生 Java Hadoop YARN 直连

M11 支持 AM 通过 Hadoop IPC v9 直接访问 Java Hadoop YARN 的 RM 调度器和 NM。提交、查询和终止应用仍使用 RM REST v1。请分别配置 REST 地址和调度器 RPC 地址。启用 REST 的 HTTPS 不会改变 IPC 的认证方式。

### RM REST v1 的 HTTPS 与双向 TLS

在 `YarnClientTransportConfig.rm_endpoints` 中填写 `https://` 地址即可启用 HTTPS。客户端通过 `rustls` 和 `tokio-rustls` 校验服务器证书。默认使用 `SSL_CERT_FILE` 指定的 PEM 证书包，未设置时查找系统证书包。需要私有 CA 或双向 TLS（mTLS）时，可将 [`YarnTlsConfig`](../../../crates/flink-yarn/src/client/tls.rs) 传给 `HttpYarnClient::with_tls` 或 RM 工厂的 `with_tls`。

| 字段 | 类型 | 用途 |
| --- | --- | --- |
| `ca_pem` | `Option<Vec<u8>>` | 一个或多个 PEM 格式的 CA 证书。设置后替换系统信任库。可用 `with_ca_file(path)` 从本地文件加载。 |
| `client_certificate_pem` | `Option<Vec<u8>>` | 客户端证书链，叶证书在前。 |
| `client_key_pem` | `Option<Vec<u8>>` | 与叶证书匹配的未加密 PEM 私钥。证书链和私钥须成对提供。 |
| `server_name` | `Option<String>` | 覆盖证书校验名称和 SNI，不改变 DNS 解析和 HTTP `Host` 请求头。默认校验每个端点的主机名或 IP。 |

以上字段默认为 `None`。`with_tls` 只配置 HTTPS 连接，不会自动升级 `http://` 地址。下例使用私有 CA 和客户端身份创建 RM 工厂。仅需单向 TLS 时，可省略 `with_client_identity_files` 调用。

```rust
use flink_yarn::{
    DefaultYarnResourceManagerClientFactory, YarnClientTransportConfig, YarnTlsConfig,
};

fn rm_factory() -> rh_common_error::Result<DefaultYarnResourceManagerClientFactory> {
    let transport = YarnClientTransportConfig {
        rm_endpoints: vec!["https://rm.example.org:8443".into()],
        ..YarnClientTransportConfig::default()
    };
    let tls = YarnTlsConfig::default()
        .with_ca_file("/etc/flink/tls/cluster-ca.pem")?
        .with_client_identity_files(
            "/etc/flink/tls/client.pem",
            "/etc/flink/tls/client-key.pem",
        )?;
    DefaultYarnResourceManagerClientFactory::new(transport)?.with_tls(tls)
}
```

调用 `rm_factory()?.create_yarn_client()` 即可取得提交客户端。若令牌续期服务也要求 mTLS，请单独调用 `RenewingDelegationTokenManager::new_with_tls(config, transport, tls)` 配置其 HTTPS 连接。有关重定向和凭据的处理，见 [RM 高可用与重定向](#rm-高可用与重定向)。

### 选择 AMRM 和 NM 的传输方式

[`DefaultYarnResourceManagerClientFactory`](../../../crates/flink-yarn/src/client/default_yarn_resource_manager_client_factory.rs) 可以同时创建 AMRM 和 NM 客户端。将返回的两个客户端传给 `YarnResourceManagerDriver::with_clients`，即可沿用[心跳与容器分配](#心跳与容器分配)流程。

| 工厂调用 | 连接方式 |
| --- | --- |
| `create_driver_clients(YarnTransportMode::HttpJson)` | 默认模式。两个 HTTP/JSON 网关客户端继承工厂的 TLS 配置和凭据提供者。NM 地址为裸 `host:port` 时使用 HTTP，启用 HTTPS 须在分配结果的 `nodeId` 中指定 `https://`。 |
| `create_driver_clients(YarnTransportMode::HadoopIpc(ipc))` | 直连 RM 调度器和 NM 的 RPC 端口。两条连接均使用 SIMPLE。 |
| `create_native_driver_clients(ipc, scheduler_auth, node_auth)` | 直连 RPC 端口，分别传入两个 `HrpcAuthConfig`，可为调度器和 NM 指定不同的 SASL 凭据。 |

[`YarnIpcConfig`](../../../crates/flink-yarn/src/client/native/mod.rs) 的 `scheduler_address` 是 RM 调度器的 `host:port`，常用端口为 8030。`am_host` 和 `am_rpc_port` 是注册时公布的 AM 地址，AM 没有 RPC 监听端口时填 `-1`。`rpc` 提供用户身份和超时设置。下面的示例适用于允许 SIMPLE 的测试集群。

```rust
use flink_yarn::{
    ApplicationSubmissionContext, DefaultYarnResourceManagerClientFactory, HrpcConfig,
    YarnConfigOptions, YarnIpcConfig, YarnResourceManagerDriver, YarnTransportMode,
};

async fn native_driver(
    factory: &DefaultYarnResourceManagerClientFactory,
    options: YarnConfigOptions,
    submission: &ApplicationSubmissionContext,
) -> rh_common_error::Result<YarnResourceManagerDriver> {
    let ipc = YarnIpcConfig {
        scheduler_address: "rm.example.org:8030".into(),
        am_host: "am.example.org".into(),
        am_rpc_port: 6123,
        rpc: HrpcConfig::simple("flink"),
    };
    let (am, nm) = factory
        .create_driver_clients(YarnTransportMode::HadoopIpc(ipc))
        .await?;
    YarnResourceManagerDriver::with_clients(am, nm, options, submission)
}
```

> **入口选择**　[`flink-yarn-am`](../../../crates/flink-cluster/src/bin/flink-yarn-am.rs) 调用 `YarnSessionClusterEntrypoint::start`，默认创建网关客户端。自行嵌入 AM 时也可将上述客户端对传给 [`YarnSessionClusterEntrypoint::start_with_clients(config, am, nm)`](../../../crates/flink-cluster/src/yarn_session_entrypoint.rs)。传输方式由 Rust API 选择。下文的 `--transport-mode` 仅供联调脚本使用。

### 原生容器管理

[`NativeYarnAmrmClient`](../../../crates/flink-yarn/src/client/native/amrm.rs) 实现 `ApplicationMasterProtocol`，使用的 Java 协议名为 `org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB`。每个客户端管理一次 AM 尝试。直接构造时，`connect(ipc)` 使用 SIMPLE，`connect_with_auth(ipc, scheduler_auth, node_auth)` 接受独立的认证配置。

1. AM 调用 `registerApplicationMaster` 注册主机、RPC 端口和跟踪地址。
2. 申请、撤销和释放先记录在客户端，随下一次 `allocate` 心跳发出。客户端根据分配结果中的优先级匹配申请，保存 RM 返回的容器启动令牌。收到 `AM_RESYNC` 后重新注册，并在后续心跳中重发未满足的申请。收到 `AM_SHUTDOWN` 时返回 `ErrorCode::Fencing`。
3. 从 AMRM 客户端调用 `node_manager_client()` 取得配套的 [`NativeYarnNodeManagerClient`](../../../crates/flink-yarn/src/client/native/node_manager.rs)。它按分配结果中的 NM 地址建立并复用连接，使用 `ContainerManagementProtocol`（`org.apache.hadoop.yarn.api.ContainerManagementProtocolPB`）。单容器启动时会核对容器 ID 和节点，再提交对应的启动令牌。
4. AM 通过 `finishApplicationMaster` 报告终态。`unregister_application_master` 只有在 RM 确认 `is_unregistered` 为真时才返回成功。仅调用 `shutdown()` 会关闭连接，不报告终态。

需要批量操作时，可调用 `start_containers`、`get_container_statuses` 和 `stop_containers`，分别对应 `startContainers`、`getContainerStatuses` 和 `stopContainers`。即使 RPC 成功，也应检查响应中的 `failed_requests`。单独创建的 NM 客户端不共享 AMRM 的启动令牌，批量启动时须在请求中提供令牌。

### Hadoop hrpc v9 二进制传输

[`HrpcClient`](../../../crates/flink-yarn/src/ipc/hrpc_client.rs) 通过 TCP 发送 Protobuf-over-IPC 消息。排查握手和调用失败时，可按下列顺序核对[协议头](../../../crates/flink-yarn/src/ipc/hadoop_ipc_proto.rs)与[消息编码](../../../crates/flink-yarn/src/ipc/protobuf_wire.rs)。

1. **连接头**共 7 字节，依次为 ASCII `hrpc`、版本号 `0x09`、服务类别 `0x00` 和认证协议字节。SIMPLE 使用 `0x00`，SASL 使用 `0xdf`（有符号值为 `-33`）。选择 SASL 时，先完成[认证协商](#sasl-认证与保护级别)。
2. **连接上下文**每条连接发送一次。`RpcRequestHeaderProto` 的 `call_id` 为 `-3`、`retry_count` 为 `-1`，随后是 `IpcConnectionContextProto`。其中 `protocol` 指定 Java 协议全名。SIMPLE 提交 `effective_user` 和可选的 `real_user`，TOKEN 由令牌确定身份，KERBEROS 只在上下文中提交 `effective_user`。
3. **方法调用**依次包含 `RpcRequestHeaderProto`、`RequestHeaderProto` 和业务请求。前者指定 `RPC_PROTOCOL_BUFFER`、`RPC_FINAL_PACKET`、调用 ID、16 字节客户端 ID 和重试计数。后者指定 `method_name`、`declaring_class_protocol_name` 和 `client_protocol_version`。这里的方法协议版本为 `1`，连接版本为 `9`。
4. **响应**通过 `RpcResponseHeaderProto.call_id` 匹配请求。同一连接上的并发调用可乱序返回。`ERROR` 只影响对应调用，`FATAL` 或在途调用超时会关闭连接，并使未完成的调用失败。客户端不会自动重放业务请求。

每帧以 4 字节大端长度开头，长度不含前缀本身。帧内每条 Protobuf 消息各带一个 varint 长度前缀。原生 AMRM 客户端使用 [`flink_yarn::ipc::apache`](../../../crates/flink-yarn/src/ipc/yarn_protos.rs) 的注册响应、分配请求和分配响应字段编号。`HrpcConfig::simple` 默认连接超时为 10 秒，握手和每次 RPC 的超时各为 30 秒，RPC 超时包含排队时间。

### Hadoop 凭据与委派令牌

[`HadoopCredentials`](../../../crates/flink-yarn/src/security/hadoop_credentials.rs) 按别名保存委派令牌和密钥。`HadoopCredentials::read_token_storage(bytes)` 读取以 `HDTS` 开头的完整二进制流，根据紧随其后的版本字节选择解码器。未知版本、截断或多余的尾部数据都会导致解码失败。

| 版本 | 写入方法 | 编码 |
| --- | --- | --- |
| `0` | `write_token_storage_v0()` | Hadoop Writable。使用 VInt 表示计数和长度，以 Text 编码别名、令牌类型和服务名。 |
| `1` | `write_token_storage_v1()` | 带长度前缀的 `CredentialsProto`，其中 `CredentialsKVProto` 分别记录令牌和密钥条目。 |

单个 `DelegationToken` 是 `TokenProto` 的类型别名，包含二进制字段 `identifier`、`password` 和字符串字段 `kind`、`service`。可用 `flink_yarn::ipc::ProtoMessage` 的 `to_proto_bytes` 和 `decode_proto` 编解码单个令牌。`DelegationTokens` 则保存整个启动凭据缓冲区，`DelegationTokens::try_from(&credentials)?` 默认生成 HDTS v0。

[原生启动请求](../../../crates/flink-yarn/src/client/native/wire.rs)将非空缓冲区原样写入 `ContainerLaunchContextProto.tokens`。RM 为本次分配签发的 `StartContainerRequestProto.container_token` 单独传递。两者都不会自动用作 IPC 登录凭据。`FLINK_YARN_DELEGATION_TOKEN` 提供的是 HTTP 使用的令牌文本，CLI 不会将它转换为 HDTS 文件。

### SASL 认证与保护级别

[`HrpcAuthConfig`](../../../crates/flink-yarn/src/ipc/sasl.rs) 分别控制认证机制（`mechanism`）、可接受的保护级别（`qops`）和是否允许回退（`allow_simple_fallback`）。直接使用 `HrpcClient` 时，可通过 `HrpcConfig::with_auth` 生成 `HrpcClientConfig`，再传给 `HrpcClient::connect_with_config`。

| 认证方式 | 配置与行为 |
| --- | --- |
| SIMPLE | `HrpcAuthConfig::default()` 的默认方式。连接头后直接发送连接上下文，跳过 SASL。只声明用户身份，不提供身份验证或加密。 |
| TOKEN | `HrpcAuthConfig::token(token, qop)` 接收一个 `TokenProto`。也可用 `HrpcAuthConfig::from_credentials(&credentials, alias, qop)` 按精确别名取出令牌。[DIGEST-MD5 客户端](../../../crates/flink-yarn/src/ipc/sasl/digest.rs)将非空的 `identifier` 和 `password` 分别编码为 Base64 作为认证输入，并校验服务端的 `rspauth`。 |
| KERBEROS | `HrpcAuthConfig::kerberos(config, qop)` 接收 [`KerberosConfig`](../../../crates/flink-yarn/src/ipc/sasl/gssapi.rs)。请设置 `principal`、`realm`、`service_principal`、`credential` 和 `provider`。客户端在发送 GSSAPI 令牌前校验服务端声明的服务名与主机名是否匹配指定的 `service/host` 或 `service/host@REALM`。 |

使用 TOKEN 时，可在[创建驱动的示例](#选择-amrm-和-nm-的传输方式)中为 `native_driver` 增加 `hdts: &[u8]` 参数，并将创建客户端对的语句替换为以下代码。`AMRM` 和 `NM` 是[回环测试](../../../crates/flink-yarn/src/ipc/sasl/loopback.rs)中的示例别名，请根据实际凭据修改。

```rust
use flink_yarn::{HadoopCredentials, HrpcAuthConfig, SaslQop};

let credentials = HadoopCredentials::read_token_storage(hdts)?;
let scheduler_auth = HrpcAuthConfig::from_credentials(&credentials, "AMRM", SaslQop::AuthInt)?;
let node_auth = HrpcAuthConfig::from_credentials(&credentials, "NM", SaslQop::AuthInt)?;
let (am, nm) = factory
    .create_native_driver_clients(ipc, scheduler_auth, node_auth)
    .await?;
```

**Kerberos 运行环境。** Linux 上的 [`SystemGssapiProvider`](../../../crates/flink-yarn/src/ipc/sasl/system_gssapi.rs) 在首次使用时动态加载 MIT Kerberos 系统库 `libgssapi_krb5.so.2`，依赖系统的 `krb5.conf`，通过 `KerberosCredential::Keytab` 或 `KerberosCredential::TicketCache` 取得凭据。GSSAPI 上下文建立和消息保护由系统库执行。其他平台需提供适用的 `GssapiContextProvider` 实现。`TokenGssapiProvider` 配合 `KerberosCredential::Ticket` 和预先生成的令牌用于协议测试，不能代替真实 KDC 登录。

同一个 NM 客户端为各节点复用同一份 `node_auth`。如果不同 NM 声明的服务主体包含不同的主机名，单个固定的 `service_principal` 无法匹配所有节点。

TOKEN 和 KERBEROS 使用 [`RpcSaslProto`](../../../crates/flink-yarn/src/ipc/sasl_proto.rs) 在 `call_id = -33` 上握手。客户端发送 `NEGOTIATE`，从服务端返回的机制中选择一项并发送 `INITIATE`。双方按需交换多轮 `CHALLENGE` 和 `RESPONSE`，收到 `SUCCESS` 并完成校验后再发送连接上下文。默认禁止回退到 SIMPLE。只有显式调用 `with_simple_fallback(true)` 且允许 `auth`，才可接受服务端提供的 SIMPLE 回退。凭据校验失败会终止握手。

`token` 和 `kerberos` 默认只接受调用方指定的保护级别（QOP）。可用 `with_qops` 按优先顺序列出多个允许的级别。客户端选择双方都支持的第一项，没有共同选项时握手失败。在 `HrpcClient` 实例上调用 `negotiated_qop()` 可取得协商结果，直接使用或回退到 SIMPLE 时返回 `None`。

| QOP | Rust 枚举值 | 握手后的传输 |
| --- | --- | --- |
| `auth` | `SaslQop::Auth` | 仅认证，直接发送普通 IPC 帧。 |
| `auth-int` | `SaslQop::AuthInt` | 校验每条记录的完整性和顺序，内容仍为明文。 |
| `auth-conf` | `SaslQop::AuthConf` | 加密并校验记录。DIGEST-MD5 只支持对端提供的旧式 `rc4`，GSSAPI 要求上下文支持保密性。 |

后两种级别从连接上下文开始使用 [`SaslSecurityLayer`](../../../crates/flink-yarn/src/ipc/sasl/layer.rs)。发送端按协商的大小分段，调用 `wrap` 后将结果放入 `WRAP` 消息的 `token` 字段。接收端调用 `unwrap` 校验并还原字节流，再按 IPC 长度拆帧。一个帧可以跨多条记录，一条记录也可以携带多个响应。校验失败或收到未封装的响应会关闭受保护的连接。

### 真实集群联调

[`tools/yarn_native_interop_smoke.sh`](../../../tools/yarn_native_interop_smoke.sh) 对 RM、WebHDFS 和一个 NM 执行只读检查。脚本不提交应用、不注册 AM，也不申请或启动容器。**脚本中的原生 IPC 探针目前只使用 SIMPLE。** 即使提供了 Kerberos 或委派令牌参数，NM 探针也不会改用 SASL。

先从工作区根目录检查参数。请使用 RM 和 WebHDFS 的基础 URL，脚本会追加资源路径。NM 地址只填写 `主机:端口`。下例检查启用 HTTPS 的 Web 服务，NM 使用 RM URL 中的协议。

```bash
tools/yarn_native_interop_smoke.sh --dry-run --transport-mode http \
  --rm-url https://rm.example.org:8443 \
  --webhdfs-url https://nn.example.org:9871 \
  --nm-addr nm.example.org:8443 \
  --tls-ca-cert /etc/flink/tls/cluster-ca.pem
```

去掉 `--dry-run` 后，脚本会访问目标集群。如果 NM 允许 SIMPLE，可将上例的 `--transport-mode http` 改为 `--transport-mode hrpc`，并将 `--nm-addr` 改为 NM 的容器管理 RPC 地址，例如 `nm.example.org:8041`。这只会切换 NM 的检查方式。

#### 参数和环境变量

命令行参数覆盖对应的环境变量。同一行列出的选项互为别名，带值的选项与值用空格分隔。

| 选项 | 环境变量 | 默认值和说明 |
| --- | --- | --- |
| `--rm-url`、`--yarn-rm-url` | `YARN_RM_URL` | `http://127.0.0.1:8088`，RM REST 基础 URL。 |
| `--webhdfs-url` | `WEBHDFS_URL` | `http://127.0.0.1:9870`，NameNode Web 基础 URL。 |
| `--transport-mode`、`--yarn-transport-mode` | `YARN_TRANSPORT_MODE` | 默认 `hrpc`，可选 `http`。 |
| `--nm-addr`、`--yarn-nm-addr` | `YARN_NM_ADDR` | `hrpc` 默认 `127.0.0.1:8041`，`http` 默认 `127.0.0.1:8042`。 |
| `--tls-ca-cert`、`--yarn-tls-ca-cert` | `YARN_TLS_CA_CERT` | 默认不指定。为 curl 指定 CA 证书文件。 |
| `--tls-client-cert`、`--yarn-tls-client-cert` | `YARN_TLS_CLIENT_CERT` | 默认不指定。curl 的客户端证书文件。 |
| `--tls-client-key`、`--yarn-tls-client-key` | `YARN_TLS_CLIENT_KEY` | 默认不指定。与客户端证书配套的私钥文件。 |
| `--krb5-principal` | `KRB5_PRINCIPAL` | 默认不指定。与 keytab 一同启用 curl 的 SPNEGO 认证。 |
| `--krb5-keytab` | `KRB5_KEYTAB` | 默认不指定。供 `kinit` 使用的本地 keytab 文件。 |
| `--hadoop-delegation-token`、`--delegation-token` | `HADOOP_DELEGATION_TOKEN` | 默认不指定。供 curl 使用的令牌文本，不能包含空白字符。建议通过环境变量提供，避免写入命令历史。 |
| `--hadoop-token-file-location`、`--token-file-location` | `HADOOP_TOKEN_FILE_LOCATION` | 默认不指定。设置后额外调用 Java YARN CLI 执行 `yarn node -list`。 |
| `--dry-run` | 无 | 默认关闭。离线校验并打印计划执行的检查。 |
| `-h`、`--help` | 无 | 打印帮助并退出。 |

#### 离线校验和在线检查

`--dry-run` 仍检查 `python3`、`curl`、地址格式和指定文件是否可读且非空。客户端证书与私钥、Kerberos 主体与 keytab 必须分别成对提供。启用相应选项时还会检查 `kinit` 或 `yarn` 是否可用。脚本会创建临时目录，按需准备令牌文件，退出时清理。离线模式跳过 `kinit`、`yarn node -list`、所有网络请求和探针执行，成功时输出 `dry-run OK (offline)`。

> **本地构建**　`hrpc` 模式即使指定 `--dry-run` 也会构建并检查探针。脚本使用 `/home/box/.cargo/bin/cargo` 和 `/home/box/.cargo/bin/rustc`，固定工具链为 `1.85.1-x86_64-unknown-linux-gnu`。它以 `--locked --offline` 构建 `flink-yarn` 和 `tokio` 库，目标目录为 `/tmp/flink-m11s3-it-target`，再用 `rustc` 将脚本内嵌的 Rust 代码编译为临时可执行文件 `nm-probe`。请提前准备工具链和离线依赖。`http` 模式跳过这一步。

在线检查时，设置 Kerberos 参数会使脚本将 `KRB5CCNAME` 指向临时票据缓存，执行 `kinit -kt` 并为 curl 启用 SPNEGO。设置 `HADOOP_DELEGATION_TOKEN` 后，所有 curl 请求都带有 `X-Hadoop-Delegation-Token` 请求头和经 URL 编码的 `delegation` 查询参数。请为所有接收凭据的 Web 服务使用可信 HTTPS 地址。

1. 向 RM 发送 `GET /ws/v1/cluster/info`，检查 JSON 中是否存在 `clusterInfo`。
2. 向 WebHDFS 发送 `GET /webhdfs/v1/?op=GETFILESTATUS`，检查 `FileStatus`。这一步只读取根目录状态，不检查 DataNode 重定向。
3. 按所选模式检查 NM。
   - `http` 模式向 NM 发送 `GET /ws/v1/node/info`，检查 `nodeInfo`。脚本中所有 curl 请求的连接超时为 5 秒，每次请求最长 15 秒。
   - `hrpc` 模式执行 `nm-probe`。探针先读取 `HADOOP_USER_NAME`，读取失败时改用 `USER`。它以 `HrpcConfig::simple(user)` 创建 `NativeYarnNodeManagerClient`，用空的 `GetContainerStatusesRequestProto` 调用 `getContainerStatuses([])`，再关闭连接，断言 `failed_requests` 和 `status` 均为空。

全部在线检查成功时输出 `YARN smoke OK`。仍需在目标环境中单独验证 AMRM 调度、SASL 认证和实际容器的本地化与启停。

## 集群冒烟检查

[`tools/m8-cluster-smoke.sh`](../../../tools/m8-cluster-smoke.sh) 默认生成一个有界 JobGraph。可以用 `--job-graph <文件>` 指定本地文件。以下命令只构建和校验本地程序，不向 YARN 提交应用。

```bash
tools/m8-cluster-smoke.sh --dry-run --mode yarn-session
tools/m8-cluster-smoke.sh --dry-run --mode yarn-application
```

去掉 `--dry-run` 会创建真实资源。请使用测试队列，提供可访问的 RM 地址和 `hdfs://` 暂存目录。会话模式还要求脚本能访问返回的 Flink REST 地址。例如，下面的命令检查应用模式。

```bash
tools/m8-cluster-smoke.sh --mode yarn-application \
  --rm-endpoint http://rm:8088 --queue default \
  --staging-dir hdfs://namenode:9870/tmp/flink-m8 \
  --am-binary target/debug/flink-yarn-am --job-graph jobgraph.json --timeout 90
```

脚本也可从 `FLINK_YARN_RM_ENDPOINTS`、`FLINK_YARN_STAGING_DIR` 和 `FLINK_YARN_AM_BINARY` 读取对应参数。检查应用模式时，请提供单个 RM 地址供脚本轮询。`--am-binary` 可指定本地可执行文件或 `hdfs://` URI，省略时使用脚本构建的 `flink-yarn-am`。离线检查 AM 参数时始终运行脚本构建的本地程序。`--timeout` 默认 90 秒。

- `yarn-session` 等待 REST 就绪，再执行 `flink run` 并检查作业是否为 `FINISHED`。会话保留供检查，使用后需自行终止。
- `yarn-application` 直接轮询 RM 的应用报告，即使 AM REST 服务已关闭也能检查结果。应用状态必须为 `FINISHED`。报告中如有 `finalStatus`，其值必须为 `SUCCEEDED`。

## 验证

> **M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。详见 [M11 签收记录](../../release-notes/changelog.md#m11-全阶段正式签收)。

### M11 原生协议与安全认证

下表列出按验证场景划分的代表用例。hrpc 测试使用[本地 TCP 服务](../../../crates/flink-yarn/tests/hrpc/server.rs)检查连接头、请求顺序和响应处理。

| 验证范围 | 测试函数 |
| --- | --- |
| [HTTPS 高可用与 mTLS 续期](../../../crates/flink-yarn/tests/https.rs) | `https_ha_replays_put_and_refreshes_authentication_on_the_tls_hop`、`mutual_tls_authenticates_the_renewal_client_with_a_pem_identity` |
| [证书、私钥与降级保护](../../../crates/flink-yarn/tests/https.rs) | `https_rejects_unknown_issuer_wrong_name_and_missing_client_certificate`、`incomplete_or_mismatched_client_keys_fail_before_connecting`、`https_rejects_downgrade_even_to_an_explicit_http_origin` |
| [IPC 协议头与字段编号](../../../crates/flink-yarn/src/ipc/tests.rs) | `rpc_headers_distinguish_zigzag_calls_from_unsigned_responses`、`method_header_and_connection_context_follow_hadoop_tags`、`amrm_field_numbers_and_float_wire_type_are_explicit` |
| [连接复用与异常传播](../../../crates/flink-yarn/tests/hrpc.rs) | `multiplexes_out_of_order_replies_and_reuses_the_same_connection`、`error_is_per_call_and_fatal_preserves_remote_exception_for_all_waiters` |
| [超时、关闭与错误帧](../../../crates/flink-yarn/tests/hrpc.rs) | `io_deadline_and_explicit_shutdown_interrupt_stalled_responses`、`malformed_frames_and_wrong_call_ids_close_the_connection` |
| [原生 AMRM、NM 和网关切换](../../../crates/flink-yarn/tests/hrpc/native.rs) | `factory_switches_both_driver_protocols_and_keeps_json_as_the_default`、`amrm_and_nm_exchange_grants_launch_credentials_statuses_and_completions`、`node_failure_in_a_successful_rpc_is_not_a_successful_container_operation` |
| [HDTS 与启动凭据](../../../crates/flink-yarn/src/security/tests.rs) | `hdts_v0_matches_writable_stream_and_opaque_launch_buffer`、`hdts_v1_matches_delimited_credentials_and_required_empty_token_fields`、`both_hdts_versions_are_opaque_launch_context_tokens` |
| [SASL 消息、QOP 和系统票据缓存](../../../crates/flink-yarn/src/ipc/sasl/tests.rs) | `hadoop_sasl_proto_matches_tags_and_preserves_presence`、`quoted_lists_escaping_and_qop_priority_are_unambiguous`、`system_provider_returns_an_error_for_a_missing_ticket_cache`（仅 Linux） |
| [TOKEN 和 KERBEROS 回环握手](../../../crates/flink-yarn/src/ipc/sasl/loopback.rs) | `hdts_token_amrm_and_nm_all_qops`、`kerberos_multi_round_amrm_and_nm_security_layers`、`authentication_errors_prevent_connection_context` |
| [WRAP 校验与并发响应](../../../crates/flink-yarn/src/ipc/sasl/loopback.rs) | `tampered_or_plaintext_replies_close_the_protected_connection`、`protected_concurrent_calls_accept_coalesced_out_of_order_replies` |

[跨模块集成测试](../../../crates/flink-it/tests/m11_metrics_python_and_yarn_native_e2e.rs)还覆盖以下两条路径。

- `webhdfs_https_and_yarn_native_hrpc_v9_lifecycle_e2e` 通过 HTTPS 完成 WebHDFS 两跳读写和 RM 应用 ID 申请，再通过 SIMPLE 验证 AM 注册、容器分配、启动、心跳、停止与注销。
- `yarn_native_hrpc_v9_sasl_kerberos_qop_e2e` 分别通过 TOKEN 的 `auth-int` 和 GSSAPI 的 `auth-conf` 验证 AMRM 与 NM 调用，并检查篡改响应后连接是否关闭。GSSAPI 使用 `TokenGssapiProvider`，未连接真实 KDC。

### 部署与网关回归测试

[部署测试](../../../crates/flink-yarn/tests/deployment.rs)和[资源管理测试](../../../crates/flink-yarn/tests/driver.rs)覆盖两种部署模式、文件回滚、容器分配、抢占、失败阈值和过期 AM 隔离。可在工作区根目录运行以下命令。`yarn_am_process` 的进程测试仅在 Unix 上启用。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-yarn
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-cluster --test yarn_am_process
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m8_yarn_and_k8s_protocol_e2e
```

| M8 验证范围 | 代表用例 |
| --- | --- |
| [应用提交与回滚](../../../crates/flink-yarn/tests/deployment.rs) | `session_submit_retrieve_register_and_kill`、`rejected_submission_rolls_back_only_the_failed_application` |
| [容器分配与 AM 隔离](../../../crates/flink-yarn/tests/driver.rs) | `heartbeat_starts_matching_workers_and_releases_once`、`stale_am_cannot_consume_allocations_or_finish_a_new_attempt` |
| [RM 重定向](../../../crates/flink-yarn/src/client/tests.rs)与[凭据保护](../../../crates/flink-yarn/src/security/tests.rs) | `rm_lifecycle_redirects_replay_the_submission_and_follow_active_rm`、`failed_replacement_never_sends_expired_credentials_or_untrusted_redirects` |
| [原生暂存与心跳](../../../crates/flink-yarn/tests/m8_native_staging_and_heartbeat.rs)（12/12） | `hdfs_publishes_exclusively_and_only_the_owner_can_clean_up`、`requests_and_releases_wake_idle_loop_and_pending_work_polls_faster` |
| [原生 AM 进程](../../../crates/flink-cluster/tests/yarn_am_process.rs)（2/2） | `help_and_offline_dry_run`、`sigterm_drains_rest_stops_and_releases_native_worker_then_unregisters` |
| [跨模块协议测试](../../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 YARN 用例 | `yarn_session_native_lifecycle`、`yarn_application_native_lifecycle` |

协议测试通过回环地址访问[模拟 RM、AMRM 和 NM](../../../crates/flink-it/tests/m8/yarn_mock_server.rs)及模拟 WebHDFS 服务。进程测试启动真实的原生 AM 和 TaskManager，网关仍由测试提供。目标集群的认证、网关适配、文件本地化和进程启动还需在相应环境中验证。
