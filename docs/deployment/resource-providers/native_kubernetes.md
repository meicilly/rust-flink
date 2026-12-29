# Native Kubernetes 部署

[`flink-kubernetes`](../../../crates/flink-kubernetes/src/lib.rs) 提供会话集群（Session）和应用集群（Application）的部署接口。两种模式都通过 `KubernetesClusterDescriptor` 创建 JobManager Deployment、内部 Service、REST Service 和配置 ConfigMap。需要独立的 TaskManager Pod 时，Rust 调用方可使用[资源管理驱动](#kubernetes-客户端与资源管理)按需创建和释放 Pod。

> **M8 全阶段已正式签收。** `HttpKubeClient` 可通过 HTTP 或 HTTPS 访问 Kubernetes API Server，支持资源读写、流式 Watch 和基于 Lease 或 ConfigMap 的选主。协议集成测试对接本地 Mock API Server，离线自检不代表已在生产 Kubernetes 集群完成互通验收。

## 快速入门

### 准备工作

- 按[构建与运行](../cli.md#构建与运行)准备 `flink` 命令。选择已有的测试命名空间和可拉取的镜像。CLI 的原生启动命令要求镜像内提供 `/opt/flink/bin/flink-container`，请用 `--image` 指定符合要求的镜像。
- 提交端需要访问 API Server，并有权在目标命名空间中创建、读取和清理部署资源。使用 Pod Watch 或高可用服务时，还要为相应调用方授予所需的列举、监听和更新权限。`--service-account` 指定 Pod 使用的 ServiceAccount，提交端凭据由客户端配置提供。
- 确认运行 `flink run`、`flink list` 或冒烟脚本的主机能解析并访问 REST Service 的集群内地址。

### 客户端配置与身份验证

[`KubernetesClusterDeployer`](../../../crates/flink-clients/src/deployment/kubernetes_cluster_deployer.rs) 优先使用 `--kubeconfig`，其次使用 `KUBECONFIG` 指定的单个文件。两者都未提供且未设置 `KUBERNETES_SERVICE_HOST` 时，尝试已有的 `$HOME/.kube/config`。没有选中文件时，使用集群内凭据。

[`FlinkKubeClientFactory` 和 `KubeClientConfig`](../../../crates/flink-kubernetes/src/kubeclient/flink_kube_client_factory.rs) 支持下列来源。

| 来源 | 读取方式 |
| --- | --- |
| kubeconfig | `from_kubeconfig` 按 `current-context` 选择上下文，读取集群的 `server`、可选命名空间、用户的 Bearer Token 或成对的客户端证书和私钥。`certificate-authority`、`client-certificate`、`client-key` 的相对路径以配置文件所在目录为基准。对应的 `-data` 字段优先，内容按 Base64 解码。 |
| 集群内 ServiceAccount | `in_cluster()` 从 `KUBERNETES_SERVICE_HOST` 和 `KUBERNETES_SERVICE_PORT` 构造 HTTPS 地址，从 `/var/run/secrets/kubernetes.io/serviceaccount` 读取 `token`、`namespace`、`ca.crt`。自定义挂载目录可用 `KubeClientConfig::from_service_account` 指定。 |

kubeconfig 可使用 JSON 或 [YAML 子集](../../../crates/flink-kubernetes/src/kubeclient/kubeconfig_yaml.rs)。解析器支持块式和流式映射与序列、普通和带引号的标量，以及折叠或字面形式的证书数据。不支持 YAML 标签、锚点或别名展开。直接调用 HTTP 客户端时，空的命名空间参数使用客户端配置中的命名空间。CLI 部署计划默认指定 `default`，要部署到其他命名空间请显式传入 `--namespace`。

[`RustlsKubeTransport`](../../../crates/flink-kubernetes/src/kubeclient/transport.rs) 实现异步 `KubeTransport` 接口，通过 Tokio TCP 发送 HTTP/1.1 请求。HTTPS 使用 `rustls` 和 `tokio-rustls`，默认校验服务端证书链和主机名。优先使用显式提供的 CA，否则从 `SSL_CERT_FILE` 或系统 CA 证书包加载信任根。客户端证书和私钥必须成对提供，且只能用于 HTTPS。

> **仅限测试**　`insecure_skip_tls_verify` 默认为 `false`。为自签名证书测试显式设置 `insecure-skip-tls-verify: true` 时，客户端跳过服务端证书链和主机名校验，仍验证 TLS 握手签名。生产环境请配置受信任的 CA。

### 启动会话集群

以下示例使用 `analytics` 命名空间和 `runner` 服务账户。请根据实际环境替换配置文件、镜像和资源名称。如果只需检查部署参数，在部署命令中添加 `--dry-run`。

```bash
target/debug/flink kubernetes-session \
  --kubeconfig "$HOME/.kube/config" --namespace analytics \
  --cluster-id stream-42 --image registry/flink-native:2 \
  --service-account runner --taskmanager-slots 2 --output json
```

`result.rest_endpoint` 给出会话的集群内地址。服务就绪后，可从能访问该地址的主机提交 [JobGraph 示例](../cli.md#提交作业)并查看作业列表。

```bash
target/debug/flink run --job-graph jobgraph.json --rest-endpoint http://stream-42-rest.analytics:8081
target/debug/flink list --rest-endpoint http://stream-42-rest.analytics:8081
```

### 启动应用集群

应用模式在部署时读取作业图。使用不同的集群 ID，可以在同一命名空间保留前面的会话。

```bash
target/debug/flink kubernetes-application \
  --kubeconfig "$HOME/.kube/config" --namespace analytics \
  --cluster-id totals --image registry/flink-native:2 \
  --service-account runner --job-graph jobgraph.json --output json
```

CLI 将 `jobgraph.json` 写入配置 ConfigMap，以只读方式挂载至 `/opt/flink/conf/jobgraph.json`。图本身必须小于 1 MiB，图与同一 ConfigMap 内其他数据的值合计不得超过 1 MiB。可用 `--from-savepoint` 指定容器可访问的本地恢复路径。应用以 `--shutdown-on-job-finish=false` 启动，作业结束后保留服务供检查，避免 Deployment 重启容器后再次执行作业。

## 在内存中部署会话集群

描述符、资源管理驱动和高可用组件通过 `Arc<dyn KubernetesClient>` 共享同一个客户端。下面的示例在 `analytics` 命名空间创建会话集群，申请一个 TaskManager，最后释放资源并删除集群。

```rust
use flink_kubernetes::{
    ClusterSpecification, InMemoryKubernetesClient, KubernetesClusterDescriptor,
    KubernetesConfigOptions, KubernetesResourceManagerDriver, WorkerSpec,
};
use std::sync::Arc;

fn main() -> rh_common_error::Result<()> {
    let api = Arc::new(InMemoryKubernetesClient::new());
    let options = KubernetesConfigOptions {
        namespace: "analytics".into(),
        ..KubernetesConfigOptions::new("stream-42")
    };
    let descriptor = KubernetesClusterDescriptor::new(options.clone(), api.clone());
    let info = descriptor.deploy_session_cluster(ClusterSpecification::default())?;
    assert_eq!(info.web_interface_url, "http://stream-42-rest.analytics:8081");

    let mut driver = KubernetesResourceManagerDriver::new(options.clone(), api);
    driver.initialize(false)?;
    let pod = driver.request_resource(WorkerSpec::from(&options))?;
    assert_eq!(pod.metadata.name, "stream-42-taskmanager-1-1");

    driver.release_resource(&pod.metadata.name)?;
    driver.terminate()?;
    descriptor.kill_cluster(&info.cluster_id)
}
```

`web_interface_url` 是由 REST Service 名称和命名空间组成的集群内地址。内存客户端不会启动 HTTP 服务或运行容器。要在本机启动带 Web UI 的集群，请参阅[容器与 Docker 集群入口](standalone/docker.md)。

## 部署模式与生命周期

[`KubernetesClusterDescriptor::new(options, client)`](../../../crates/flink-kubernetes/src/descriptor.rs) 接收部署配置和客户端。两种模式都返回 `Result<ClusterClientInfo>`。

| 模式 | 部署方法 | 写入 `config.yaml` 的 `execution.target` |
| --- | --- | --- |
| 会话模式 | `deploy_session_cluster(spec)` | `kubernetes-session` |
| 应用模式 | `deploy_application_cluster(spec, app)` | `kubernetes-application` |

`ClusterSpecification` 的 `jobmanager_memory_mb`、`taskmanager_memory_mb`、`taskmanager_slots` 均为 `Option<u32>`，只覆盖本次部署的对应字段。覆盖槽数不会重新计算已经解析的 CPU 值。应用模式还需传入 `ApplicationConfiguration { main_class, args }`。主类名去掉首尾空白后不能为空。主类和参数分别写入 `$internal.application.main` 和 `$internal.application.program-args`，含空格的参数仍是单个值。

1. 描述符先校验配置并构建清单，再创建 JobManager Deployment。拿到返回的 UID 后，依次创建内部 Service、REST Service 和配置 ConfigMap，并为它们设置指向该 Deployment 的 `ownerReferences`。
2. `retrieve(cluster_id)` 在配置的命名空间中核对 Deployment 标签、从属关系和 REST 端口。返回值包含 `cluster_id`、`web_interface_url`、`rest_port`、`jm_deployment`、`services` 和 `configmap`。即使配置了外部暴露方式，返回的仍是集群内 DNS 地址。
3. 如果后续创建或读取失败，描述符尝试撤销本次成功创建的资源，保留原始错误。遇到同名资源时，不会把冲突对象当成本次创建的资源删除。

`kill_cluster(cluster_id)` 拒绝删除标签不匹配的同名 Deployment。清理时先删除 JobManager Deployment，再按命名空间和标签查找并删除 TaskManager Pod、Service 和 ConfigMap，**包括 HA 选主和元数据 ConfigMap**。该方法不删除 Lease。使用 Lease 选主时，集群下线后可通过 `delete_lease` 单独清理。仅停止同步驱动的本地资源管理时，请调用 `terminate()`。

## Kubernetes 配置

[`KubernetesConfigOptions`](../../../crates/flink-kubernetes/src/config.rs) 可由 `from_configuration(&Configuration)` 或 `from_map(&BTreeMap<String, String>)` 解析，两者都会调用 `validate()`。也可以用 `new(cluster_id)` 构造配置，修改字段后显式校验。`default()` 自动生成集群 ID。

### 集群标识、镜像与服务

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `kubernetes.cluster-id` | `cluster_id` | `String` | `flink-<新 JobID>` | 1–45 个字符的 DNS 标签，首字符须为小写字母。 |
| `kubernetes.namespace` | `namespace` | `String` | `default` | 一个 DNS 标签。 |
| `kubernetes.container.image.ref` | `container_image` | `String` | `flink:2.0.0` | 非空且不含空白字符。未设置时也读取 `kubernetes.container.image`。 |
| `kubernetes.container.image.pull-policy` | `container_image_pull_policy` | `ImagePullPolicy` | `IfNotPresent` | `Always`、`IfNotPresent`、`Never`，区分大小写。 |
| `kubernetes.rest-service.exposed.type` | `rest_service_exposed_type` | `ServiceExposedType` | `ClusterIP` | `ClusterIP`、`NodePort`、`LoadBalancer`、`HeadlessClusterIP`，区分大小写。 |
| `kubernetes.service-account` | `service_account` | `String` | `default` | 总长不超过 253 字节，各段为以点分隔的 DNS 标签。 |
| `kubernetes.labels` | `labels` | `BTreeMap<String, String>` | 空映射 | 键符合下述元数据规则，值可为空，否则须符合名称规则。 |
| `kubernetes.annotations` | `annotations` | `BTreeMap<String, String>` | 空映射 | 键与标签相同，值不受标签名称规则限制。 |

DNS 标签由 1–63 个小写 ASCII 字母、数字或连字符组成，首尾不能是连字符。元数据键可以带 `前缀/`，前缀与服务账户名遵循相同规则。名称部分为 1–63 个 ASCII 字母、数字、`-`、`_` 或 `.`，首尾必须是字母或数字。

标签和注解使用逗号分隔，例如 `team:data,zone=eu`。每项只在第一个 `:` 或 `=` 处分割，去掉键和值两端的空白。对象的 `app`、`type` 和 `component` 标签由构建器确定，用户标签无法覆盖它们。

### JobManager 与 TaskManager 资源

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `kubernetes.jobmanager.cpu.amount` | `jobmanager_cpu` | `f64` | `1.0` | 有限正数，允许小数。 |
| `jobmanager.memory.process.size` | `jobmanager_memory_mb` | `u32` | `1600` MiB | 换算后大于 0，不能溢出。 |
| `kubernetes.jobmanager.replicas` | `jobmanager_replicas` | `u32` | `1` | `1..=2147483647`，大于 1 时必须启用 HA。 |
| `kubernetes.taskmanager.cpu.amount` | `taskmanager_cpu` | `f64` | `1.0` | 有限正数。从配置解析时若省略，取解析后的任务槽数。 |
| `taskmanager.memory.process.size` | `taskmanager_memory_mb` | `u32` | `1728` MiB | 换算后大于 0，不能溢出。 |
| `taskmanager.numberOfTaskSlots` | `taskmanager_slots` | `u32` | `1` | `1..=2147483647`。 |

内存值使用十进制整数。无单位或后缀为 `m`、`mb`、`mib` 时按 MiB 解析，`g`、`gb`、`gib` 按 1024 MiB 换算。单位不区分大小写，例如 `2g` 与 `2048 MiB` 等价。

### 高可用配置

| 配置键 | 字段 | Rust 类型 | 默认值 | 取值与校验 |
| --- | --- | --- | --- | --- |
| `kubernetes.high-availability.enabled` | `high_availability_enabled` | `bool` | `false` | `true` 或 `false`。省略时读取 `high-availability.type`，`kubernetes` 开启，`none`、`NONE` 或未设置时关闭，其他值报错。 |
| `kubernetes.ha.configmap-prefix` | `ha_configmap_prefix` | `String` | `flink-ha` | 一个 DNS 标签。 |
| `high-availability.kubernetes.leader-election.lease-duration` | `lease_duration_ms` | `u64` | `15000` ms | 公布的租约时长，不小于续约期限。 |
| `high-availability.kubernetes.leader-election.renew-deadline` | `renew_deadline_ms` | `u64` | `15000` ms | 本地续约期限，严格大于重试间隔。 |
| `high-availability.kubernetes.leader-election.retry-period` | `retry_period_ms` | `u64` | `5000` ms | 重试间隔，必须大于 0。 |

时间值使用整数，支持 `ms`、`s` 和 `min`，不区分大小写，省略单位时按毫秒解析。换算不能溢出。即使关闭 HA，也会检查 `0 < retry_period_ms < renew_deadline_ms <= lease_duration_ms`。

## 资源清单

[清单构建器](../../../crates/flink-kubernetes/src/manifest.rs)返回可由 Serde 序列化的[资源对象](../../../crates/flink-kubernetes/src/model.rs)。`build_jobmanager_manifest(&options, app)` 根据 `Option<&ApplicationConfiguration>` 选择模式，返回 `JobManagerManifest`。TaskManager 由 `build_taskmanager_pod(&options, &owner, attempt, index, worker)` 单独构建，每次申请一个 Pod。

| 资源 | 名称 | 主要配置 |
| --- | --- | --- |
| JobManager `Deployment` | `<id>` | `apps/v1`，Pod 模板使用 `Always` 重启策略，副本数取 `jobmanager_replicas`。 |
| 内部 `Service` | `<id>` | 无头服务，`type=ClusterIP`，`clusterIP=None`。JobManager RPC 端口为 `6123`，Blob Server 端口为 `6124`。 |
| REST `Service` | `<id>-rest` | 暴露 `8081`。选择 `HeadlessClusterIP` 时同样设置 `clusterIP=None`。两个 Service 都选择 JobManager Pod。 |
| 配置 `ConfigMap` | `flink-config-<id>` | `data` 中的 `config.yaml` 通过 `flink-config-volume` 只读挂载到 `/opt/flink/conf/config.yaml`。 |
| TaskManager `Pod` | `<id>-taskmanager-<attempt>-<index>` | `v1`，重启策略为 `Never`，RPC 端口为 `6122`。必须传入同一命名空间和集群中已有 UID 的 JobManager Deployment。 |

两类 Pod 均使用 `flink-main-container`，CPU 与内存的 `requests` 和 `limits` 相同。启动命令取决于创建清单的入口。

- **直接使用清单构建器**　容器命令为 `/docker-entrypoint.sh`，参数分别指定 `/opt/flink/bin/kubernetes-jobmanager.sh` 和 `/opt/flink/bin/kubernetes-taskmanager.sh`。JobManager 接收部署目标，TaskManager 通过 `-D` 参数接收槽数、内存、CPU 和资源 ID。镜像须提供相应脚本。
- **使用原生 CLI**　部署器将 JobManager 容器命令改为 `/opt/flink/bin/flink-container`，通过 `--mode` 选择模式，REST 监听 `0.0.0.0:8081`。会话模式通过 `--task-slots` 启动本地工作节点，应用模式按作业图所需槽数启动本地工作节点。CLI 创建上述 Deployment、两个 Service 和 ConfigMap，不会自动启动下文的独立 TaskManager Pod 驱动。

JobManager 的存活和就绪探针都访问 `GET /overview`（端口 `8081`），失败阈值均为 3 次。存活探针首次延迟 30 秒，之后每 10 秒检查一次。就绪探针首次延迟 5 秒，之后每 5 秒检查一次。TaskManager 清单未配置这两个探针。

## Kubernetes 客户端与资源管理

### 读写资源

[`FlinkKubeClient`](../../../crates/flink-kubernetes/src/kubeclient/flink_kube_client.rs) 是 [`KubernetesClient`](../../../crates/flink-kubernetes/src/client.rs) 的别名，保留了同步的 `Send + Sync` 接口。[`HttpKubeClient`](../../../crates/flink-kubernetes/src/kubeclient/http_kube_client.rs) 将请求交给独立的 I/O 线程，克隆的客户端共享该线程和传输层。Tokio 异步任务中可通过 `kube_call` 执行阻塞调用。`with_transport` 可注入自定义 `KubeTransport`。

以下五类资源都支持按命名空间创建、读取、列举、更新和删除（CRUD）。创建使用 `POST`，读取和列举使用 `GET`，更新使用 `PUT`，删除使用 `DELETE`。单个对象不存在时，读取返回 `None`，重复删除是幂等的。

| 资源 | API 版本 | 列举与监听 |
| --- | --- | --- |
| Deployment | `apps/v1` | `list_deployments` |
| Service | `v1` | `list_services` |
| Pod | `v1` | `list_pods`、`watch_pods`，支持标签选择器 |
| ConfigMap | `v1` | `list_config_maps`、`watch_config_maps`，支持标签选择器 |
| Lease | `coordination.k8s.io/v1` | `list_leases` |

更新采用比较并交换（CAS）。请读取当前对象，修改所需字段并保留 `metadata.resourceVersion`，再调用相应更新方法，例如 `update_config_map` 或 `update_lease`。缺少版本时客户端在发送前拒绝更新。API Server 对版本冲突返回 HTTP `409 Conflict`，客户端将其映射为 `ErrorCode::Fencing`。遇到冲突应重新读取并判断是否仍应写入。比较版本字符串时只判断是否相等，不按大小排序。

`InMemoryKubernetesClient::new()` 按资源种类和 `(namespace, name)` 隔离对象。创建时，客户端分配递增的字符串 `resourceVersion` 和 `uid-<版本号>`。更新时必须同时匹配 UID 和原版本，成功后保留 UID 并分配新版本。`simulate_pod_failure(namespace, name)` 将 Pod 标为 `Failed`，`drain_pod_events()` 取出并清空 `Added`、`Modified`、`Deleted` 事件。内存客户端也支持 [Pod 和 ConfigMap 的本地 Watch](../../../crates/flink-kubernetes/src/client/memory_watch.rs)，不运行调度器或垃圾回收器。

### 流式 Watch 与版本过期

`watch_pods` 和 `watch_config_maps` 返回 [`KubernetesWatch`](../../../crates/flink-kubernetes/src/kubeclient/resources/kubernetes_watch.rs)。可用 `recv()` 异步读取事件，调用 `close()` 或丢弃订阅可取消监听，包括当前没有事件的连接。

1. [HTTP Watch](../../../crates/flink-kubernetes/src/kubeclient/watch_stream.rs) 使用 `watch=true`、`resourceVersion` 和可选的 `labelSelector` 发起请求，按行读取 JSON 事件。单条记录可以跨多个 HTTP 分块。`ADDED`、`MODIFIED`、`DELETED` 和 `BOOKMARK` 都可推进版本。流正常结束后，从最近版本重新连接。
2. 服务端直接返回 `410 Gone`，或在流内发送状态码为 `410` 的 `ERROR` 事件时，客户端用原标签选择器重新列举资源（relist），将快照与已知对象比较，补发新增、变更和删除事件。同名对象的 UID 变化时，先报告旧对象删除，再报告新对象加入。
3. 从**列表**的 `metadata.resourceVersion` 恢复 Watch，即使列表为空或最后一个对象的版本更旧。其他 Watch 错误会传给消费者并结束订阅。

### 自动补建 TaskManager Pod

调用 [`KubernetesResourceManagerDriver::from_flink_kube_client`](../../../crates/flink-kubernetes/src/driver.rs) 可取得 `AsyncKubernetesResourceManagerDriver`。它启动后台 Pod Watch，并保存当前 JobManager Deployment 的 `OwnerReference`。

- 初始化时，驱动根据已有 Pod 的名称确定本次尝试号。`request_resource(worker)` 创建 Pod 并记录名称、UID 和资源规格。驱动只为当前实例申请的工作节点自动补建 Pod。
- 收到已跟踪 Pod 的 `Failed`、`Succeeded` 或删除事件时，驱动按原规格申请新 Pod。重复事件或过期 UID 不会触发第二次补建。主动调用 `release_resource` 后不会补建。
- 调用 `next_replacement()` 可读取补建结果 `WorkerReplacement` 或错误。Watch 已停止且队列为空时，该方法返回 `None`。
- `shutdown_and_cleanup()` 先停止 Watch，再清理原 Deployment 拥有的 TaskManager Pod，包括先前尝试遗留的 Pod。删除前重新读取对象，核对命名空间、标签、UID 和所有者引用，跳过列举后已被替换的对象及其他 Deployment 的 Pod。直接丢弃驱动会关闭 Watch 并保留 Pod。

### 手动管理 TaskManager Pod

[`KubernetesResourceManagerDriver`](../../../crates/flink-kubernetes/src/driver.rs) 用 Pod 名称作为 `WorkerId`，同时记录 UID，以识别同名替换的 Pod。集群标签为 `app=<id>` 和 `type=flink-native-kubernetes`，组件标签为 `component=jobmanager` 或 `component=taskmanager`。多个命名空间可以使用同一个集群 ID。

| 方法 | 行为 |
| --- | --- |
| `initialize(recover_previous_workers)` | 只处理归属当前 Deployment、名称符合约定的 Pod。传入 `true` 接管未终止的 Pod，并删除已成功或失败的 Pod。传入 `false` 清理匹配的旧 Pod。新尝试号为已见最大尝试号加一，首次为 1。 |
| `request_resource(worker)` | 按 `WorkerSpec { cpu, memory_mb, slots }` 创建并返回 Pod，序号从 1 开始。Deployment 已被替换时拒绝旧驱动的请求。 |
| `release_resource(worker_id)` | 主动释放并移除跟踪记录。只有 UID 匹配才删除 Pod。 |
| `on_pod_terminated(worker_id)` | 首次处理已跟踪的终止事件时返回 `Some(worker_id)`，重复或未知事件返回 `None`。 |
| `reconcile_pods()` | 重新列举 Pod，报告已消失、已终止或 UID 变化的工作节点，每个丢失的节点只报告一次。调度方按需再次调用 `request_resource` 补足资源。 |
| `terminate()` | 停止本地管理，保留存活的 Pod，供下一次尝试接管。 |

## 高可用

[`KubernetesHaServices::new(&options, client, identity, mode)`](../../../crates/flink-kubernetes/src/ha.rs) 将一个候选者的选主服务与独立的元数据快照组合起来。启用 HA 会把相关选项写入清单。调用方仍需安排选主、续约和元数据操作。同一集群的候选者必须采用相同的选主模式和统一的 Unix 毫秒时钟。

### 选择选主模式

[`KubernetesLeaderElector`](../../../crates/flink-kubernetes/src/kubeclient/resources/kubernetes_leader_elector.rs) 通过 `LeaderElectionMode` 选择选主资源。两种模式使用相同的资源名 `<prefix>-<id>-leader`，可通过 `resource_name()` 查询。元数据始终存放在单独的 ConfigMap 中。选主和元数据资源都不绑定某次 Deployment 的所有者引用，可跨 JobManager 重建保留。

| 模式 | 选主资源与到期规则 |
| --- | --- |
| `LeaderElectionMode::Lease` | 使用 `coordination.k8s.io/v1` Lease，`holderIdentity` 标识持有者。按 `renewTime`（缺省时取 `acquireTime`）和 `leaseDurationSeconds` 判断到期时间。公布的租期向上取整到秒，本地续约期限仍按毫秒计算。 |
| `LeaderElectionMode::ConfigMap` | 使用 ConfigMap 的 `flink.apache.org/leader` 注解和 `lease-expiry-ms` 数据键，以毫秒记录绝对到期时间。 |

通过 `KubernetesHaServices` 调用 `try_acquire_leadership(now_ms)`、`renew_leadership(now_ms)`、`has_leadership(now_ms)` 和 `release_leadership()`。选主器在争抢、续约或释放时遇到版本冲突，返回 `false` 并结束本次尝试。`current_leader()` 只读取已公布的持有者，记录可能已过期。应使用 `has_leadership` 核实当前候选者的领导权。

### Leader 选举与续约

直接使用 ConfigMap 选主接口时，`KubernetesHaConfigMapLeaderElection::new(&options, client, identity)` 要求非空白的候选者标识。`config_map_name()` 返回选主 ConfigMap 名称。申请、续约和校验领导权时，由调用方传入毫秒时间戳 `now_ms: u64`。

- `try_acquire(now_ms)` 尝试取得空闲或已到期的租约。即使新进程复用相同标识，也不能接管尚未到期的租约。
- `renew(now_ms)` 使用上次取得的版本续约。时钟回退或距上次成功取得、续约的时间达到 `renew_deadline_ms` 时，本地租约失效。其他候选者仍需等到公布的到期时间。
- `has_leadership(now_ms)` 检查本地期限，并核对远端 UID、版本和持有者。`release()` 原子清除持有者和到期时间，保留其他数据，允许立即交接。

例如，租约为 100 ms、续约期限为 80 ms、重试间隔为 20 ms 时，若候选者 A 在 1000 ms 取得租约后一直未续约，A 在 1080 ms 失去本地领导权，B 最早在 1100 ms 才能接管。

UID 和 `resourceVersion` 共同用于写入隔离（fencing token）。客户端通过比较并交换（CAS）拒绝缺少版本、版本过期或对象已被删除重建的更新，返回 `ErrorCode::Fencing`。旧 Leader 无法用旧版本续约或清除新 Leader 的租约。

### 作业图与检查点元数据

`KubernetesHaMetadataStore::new(&options, client)` 打开或创建 `<prefix>-<id>-metadata`。也可通过 `KubernetesHaServices::metadata_store()` 访问该快照。写入值是非空白字符串。检查点只保存外部指针，状态数据仍由检查点存储管理。

| 数据 | ConfigMap 键 | 操作 |
| --- | --- | --- |
| JobGraph 元数据或句柄 | `executionPlan-<job>` | `put_job_graph(job, metadata)`、`get_job_graph(job)`、`delete_job_graph(job)` |
| 已完成的 Checkpoint | `checkpointID-<job>-<checkpoint>` | `put_completed_checkpoint(job, checkpoint, pointer)`、`get_completed_checkpoint(job, checkpoint)`、`delete_completed_checkpoint(job, checkpoint)` |

`job` 为 `JobID`，`checkpoint` 为 `u64`。启用 `runtime-control` 特性后，还可通过 `put_runtime_checkpoint(&CompletedCheckpoint)` 保存其 `external_pointer`。读取使用本地快照，`resource_version()` 返回快照版本。写入冲突时本地快照保持不变，请先 `refresh()` 再判断是否重试。元数据使用自己的版本校验，调用方需单独确认领导权。

## 集群冒烟检查

[`tools/m8-cluster-smoke.sh`](../../../tools/m8-cluster-smoke.sh) 使用 `k8s-session` 和 `k8s-application` 作为模式名，分别调用 CLI 的 `kubernetes-session` 和 `kubernetes-application`。以下命令构建程序并离线校验两种部署计划，不向 API Server 发送请求。

```bash
tools/m8-cluster-smoke.sh --dry-run --mode k8s-session
tools/m8-cluster-smoke.sh --dry-run --mode k8s-application
```

去掉 `--dry-run` 后会在目标命名空间创建并保留资源。请使用测试命名空间、可访问的集群内 REST 地址和包含原生入口的镜像。例如，以下命令部署应用并检查作业终态。

```bash
tools/m8-cluster-smoke.sh --mode k8s-application \
  --kubeconfig "$HOME/.kube/config" --namespace analytics \
  --image registry/flink-native:2 --service-account runner \
  --job-graph jobgraph.json --timeout 90
```

`--kubeconfig` 和 `--image` 也可分别由 `KUBECONFIG`、`FLINK_K8S_IMAGE` 提供。`--namespace` 和 `--service-account` 均默认为 `default`，`--timeout` 默认 90 秒。省略 `--job-graph` 时脚本生成一个有界作业图。会话模式等待 REST 就绪后用 `flink run` 提交作业，应用模式在部署时传入作业图。两种模式都通过 `flink list` 检查作业是否达到 `FINISHED`。检查结束后请清理测试资源。

## 验证

M8 签收时，`flink-kubernetes` 的 53 项测试全部通过。可在工作区根目录运行[模块测试](../../../crates/flink-kubernetes/src/tests/mod.rs)和[跨模块协议测试](../../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-kubernetes
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m8_yarn_and_k8s_protocol_e2e
```

| 验证范围 | 代表用例 |
| --- | --- |
| [TLS 与客户端凭据](../../../crates/flink-kubernetes/src/tests/kubeclient/credentials.rs) | `tls_loopback_authenticates_client_and_validates_or_explicitly_skips_server_ca` |
| [五类资源的读写](../../../crates/flink-kubernetes/src/tests/kubeclient/rest.rs)和版本冲突 | `all_namespaced_crud_over_loopback_and_status_mapping`、`kubernetes_crud_and_stale_writes_are_fenced` |
| [流式 Watch](../../../crates/flink-kubernetes/src/tests/kubeclient/watch.rs) 和重新列举 | `chunked_watch_recovers_http_and_stream_410_without_waiting_for_eof`、`pod_watch_recovers_gap_and_resumes_at_list_version` |
| [自动补建与清理](../../../crates/flink-kubernetes/src/tests/kubeclient/driver.rs) | `http_watch_replaces_without_polling_and_closes_before_owner_cleanup` |
| [HA 服务](../../../crates/flink-kubernetes/src/tests/kubeclient/ha_services.rs)与 Leader 交接 | `http_services_cede_on_409_and_handoff_by_expiry_or_release`、`lease_renew_release_expiry_and_stale_leader` |

[早期集成测试](../../../crates/flink-it/tests/m5_deploy_and_cancel_e2e.rs)仍覆盖资源扩缩、故障后补建 Pod、Leader 交接与集群清理。M8 协议集成测试使用[本地 Mock API Server](../../../crates/flink-it/tests/m8/k8s_mock_server.rs)。目标集群的权限、镜像启动、Pod 调度和 Service 可达性需在相应环境中验证。
