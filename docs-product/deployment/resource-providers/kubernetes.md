# 原生 Kubernetes 部署

Rust-Flink 客户端可以直接访问 Kubernetes API 服务器，创建运行集群所需的资源。首次部署建议先启动一个会话，检查 Pod、任务槽和 REST 地址，再决定是否为每个作业创建独立的应用。

| 部署模式 | 适用场景 | 作业如何启动 |
| --- | --- | --- |
| 会话模式（Session） | 多个作业共享运行环境，需要反复提交 | 先用 `flink kubernetes-session` 部署，再向会话的 REST 地址提交 |
| 应用模式（Application） | 单个作业使用独立的集群标识、配置与资源 | `flink kubernetes-application` 将作业图写入 ConfigMap，由容器入口读取并执行 |

> **Rust-Flink 说明 / 兼容边界**：原生 CLI 使用镜像中的 `/opt/flink/bin/flink-container`。默认部署在 JobManager Pod 内提供本地执行槽，不会自动为每个任务槽创建独立的 TaskManager Pod。只有额外接入 Kubernetes 资源管理驱动后，才会按需申请独立工作 Pod，并通过监听事件补建所管理的 Pod。

## 准备镜像和访问权限

1. 准备能运行 `flink`、`kubectl` 和 `curl` 的提交机。确认 `kubectl` 的当前上下文指向目标集群。
2. 选择一个已存在的命名空间和服务账户。以下示例使用 `analytics` 和 `flink-runner`。服务账户供 Pod 使用，提交端能否创建资源取决于提交端凭据。
3. 指定节点能够拉取的镜像，确认容器内有可执行的 `/opt/flink/bin/flink-container`。若要使用完整的 Web UI，还需在镜像中提供包含 `index.html` 的前端静态目录。
4. 确认集群 DNS 正常，客户端能访问集群内的 REST 服务，或准备通过端口转发连接。

> **Rust-Flink 说明 / 兼容边界**：默认镜像引用为 `flink:2.0.0`。部署前应显式指定含 Rust-Flink 原生入口的镜像，不能仅凭镜像标签判断入口是否存在。原生作业无需 JDK。需要执行存量 Java Flink 2.0.0 JAR 时，相关节点还需 JDK 17+、桥接包和运行时依赖。

以下命令使用 Bash。请按环境替换镜像地址和凭据文件，在同一终端保留这些变量。后续命令中的集群标识应在命名空间内唯一。

```bash
export KUBECONFIG="$HOME/.kube/config"
export NS=analytics
export IMAGE=registry.example.org/data/rust-flink:2.0.0
export SA=flink-runner
export CLUSTER=stream-demo

kubectl config current-context
kubectl -n "$NS" get serviceaccount "$SA"
for resource in deployments.apps services configmaps; do
  for verb in get create delete; do
    kubectl -n "$NS" auth can-i "$verb" "$resource"
  done
done
```

若权限检查返回 `no`，请按需为提交身份补齐权限。查看日志和使用端口转发还需相应的 Pod 子资源权限。运行独立工作 Pod 或高可用服务时，应另行授权运行身份管理所需的 Pod、Lease 或 ConfigMap。

客户端优先读取 `--kubeconfig`，其次使用 `KUBECONFIG` 指定的单个文件。未指定文件且不在集群内时，会尝试 `$HOME/.kube/config`。没有选中文件时，尝试集群内服务账户凭据。使用 HTTPS 时默认校验证书链和主机名，支持 Bearer 令牌或成对的客户端证书和私钥。

## 离线检查部署计划

下面的命令可单独执行，不连接 Kubernetes。通过 `--cluster-id` 指定的标识必须以小写字母开头，最多 45 个字符，只能含小写字母、数字和连字符，末尾不能是连字符。

```bash
flink kubernetes-session \
  --namespace analytics --cluster-id stream-demo \
  --image registry.example.org/data/rust-flink:2.0.0 \
  --service-account flink-runner --taskmanager-slots 2 \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  --dry-run --output json
```

检查 `result.status` 是否为 `validated`，并确认 `spec` 中的命名空间、镜像、槽数和内存大小。`--dry-run` 只检查部署计划，不验证镜像、服务账户、作业图内容或 API 服务器权限。去掉该选项后会创建实际资源。

![原生 Kubernetes 会话模式与应用模式离线部署计划 JSON 校验输出](../../assets/screenshots/kubernetes_deployment_plan_cli.png)

## 启动会话并提交作业

### 部署会话

```bash
flink kubernetes-session \
  --kubeconfig "$KUBECONFIG" --namespace "$NS" \
  --cluster-id "$CLUSTER" --image "$IMAGE" --service-account "$SA" \
  --rest-service-exposed-type ClusterIP --taskmanager-slots 2 \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  --output json

kubectl -n "$NS" rollout status "deployment/$CLUSTER"
kubectl -n "$NS" get pods,services -l "app=$CLUSTER"
```

部署结果中的 `result.rest_endpoint` 是集群内地址，本例为 `http://stream-demo-rest.analytics:8081`。部署请求已被接受时，Pod 可能还在拉取镜像。应等待 Deployment 就绪，再检查 REST 服务。

### 从集群外访问

在另一个终端执行下面的命令，并保持端口转发运行。请使用与提交端相同的 Kubernetes 上下文。若已替换示例名称，请同步修改命名空间和服务名。

```bash
kubectl -n analytics port-forward service/stream-demo-rest 18081:8081
```

回到提交终端，打开 `http://127.0.0.1:18081/` 查看 Web UI，或检查集群概况。

```bash
export REST_URL=http://127.0.0.1:18081
curl -fsS "$REST_URL/overview"
flink -m "$REST_URL" list
```

空闲会话应有两个可用任务槽。若在集群内直接访问，可将 `REST_URL` 设为部署返回的地址，省略端口转发。

### 运行一个两槽作业

在空的工作目录中创建作业图。两个源子任务分别处理一部分输入，下游汇总结果。

```bash
cat > jobgraph.json <<'JSON'
{
  "schema_version": 1,
  "job_name": "分区求和",
  "vertices": [
    {"id": "source", "name": "输入", "parallelism": 2, "values": [2, 5, 11, 3]},
    {"id": "total", "name": "合计", "operator": "sum"}
  ],
  "edges": [{"source": "source", "target": "total"}]
}
JSON

flink run -t remote -m "$REST_URL" --job-graph jobgraph.json
flink -m "$REST_URL" list
```

作业结束后，确认状态为 `FINISHED`，并通过 `/overview` 检查任务槽是否归还。若希望用一条命令创建新会话并提交首个作业，可以使用 `flink run -t kubernetes-session`。这种方式会等待集群内 REST 地址可用，适合能访问该地址的提交机。复用现有会话时继续使用 `-t remote`。

## 启动独立应用

使用不同的集群标识，可将刚才的作业图作为独立应用部署。也可以跳过会话部署，只准备同样的 `jobgraph.json`。

```bash
export APP=stream-sum
flink kubernetes-application \
  --kubeconfig "$KUBECONFIG" --namespace "$NS" \
  --cluster-id "$APP" --image "$IMAGE" --service-account "$SA" \
  --jobmanager-memory 1024m --taskmanager-memory 1728m \
  --job-graph jobgraph.json --output json

kubectl -n "$NS" rollout status "deployment/$APP"
kubectl -n "$NS" logs "deployment/$APP" --tail=100
```

客户端将作业图写入 `flink-config-stream-sum`，以只读文件 `/opt/flink/conf/jobgraph.json` 挂载到容器。序列化后的作业图必须小于 1 MiB，同一 ConfigMap 中所有数据值合计不得超过 1 MiB。应用按作业图所需的槽数启动本地工作节点。需要恢复时，可用 `--from-savepoint` 指定容器能读取的保存点路径。

> **Rust-Flink 说明 / 兼容边界**：原生应用入口使用 `--shutdown-on-job-finish=false`。作业完成后服务继续运行，便于查询终态，也能避免正常退出触发 Deployment 再次启动作业。应用不接受第二次提交。请通过应用自己的 `stream-sum-rest` 服务检查结果，并在不再需要时回收资源。

## 核对资源清单与 Pod 配额

每次部署会创建以下资源。可直接导出 Kubernetes 实际接受的资源清单（Manifest），核对启动参数、镜像、探针、服务选择器和内存配额。

```bash
kubectl -n "$NS" get "deployment/$CLUSTER" \
  "service/$CLUSTER" "service/$CLUSTER-rest" \
  "configmap/flink-config-$CLUSTER" -o yaml
```

| 清单对象 | 本例名称 | 核对内容 |
| --- | --- | --- |
| JobManager Deployment | `stream-demo` | 主容器为 `flink-main-container`，默认一个副本，存活与就绪探针访问 `8081` 上的 `/overview` |
| 内部 Service | `stream-demo` | 无头服务，声明 RPC 端口 `6123` 和二进制对象服务端口 `6124` |
| REST Service | `stream-demo-rest` | 选择 JobManager Pod，Web UI 与 REST API 共用 `8081` |
| 配置 ConfigMap | `flink-config-stream-demo` | `config.yaml` 只读挂载到 `/opt/flink/conf/config.yaml`，应用模式还包含作业图 |

### 内存和处理器配额

| 配置键 | 作用 |
| --- | --- |
| `jobmanager.memory.process.size` | 本例显式指定 `1024m`，主容器的内存请求和限制均为 `1024Mi` |
| `taskmanager.memory.process.size` | 默认 `1728m`，用于独立 TaskManager 的内存规格 |
| `kubernetes.jobmanager.cpu.amount` | JobManager 的 CPU 请求与限制，默认 `1.0`，可用正小数 |
| `kubernetes.taskmanager.cpu.amount` | 独立 TaskManager 的 CPU 规格，省略时按任务槽数取值 |
| `taskmanager.numberOfTaskSlots` | 部署入口默认 `1`，本例用 `--taskmanager-slots 2` 设置会话槽数 |

> **Rust-Flink 说明 / 兼容边界**：本文按 `1024m` 和 `1728m` 这组基准值显式设置内存。Kubernetes 独立部署命令省略 JobManager 内存时，部署计划默认采用 `1600 MiB`。跨环境迁移时请显式传值，以部署计划和实际 Pod 清单为准。

采用本地执行槽时，作业与 JobManager 共享主容器的内存。上例主容器的上限仍为 `1024 MiB`，不会再叠加 `1728 MiB`。增加本地槽数前，需按同一容器内所有任务的峰值重新估算 `jobmanager.memory.process.size`。若使用独立 TaskManager Pod，其清单会按申请规格分别设置内存请求和限制，并传入类似 `-Dtaskmanager.memory.process.size=1728m` 的启动参数。

以下命令可以直接检查运行中 Pod 的请求与限制。出现 `OOMKilled` 时，先确定哪个容器退出，再分别核算原生进程和进程外 JVM Worker 的内存，详见[内存配置总览](../memory/setup_mem.md)。

```bash
kubectl -n "$NS" get pods -l "app=$CLUSTER" \
  -o 'custom-columns=名称:.metadata.name,内存请求:.spec.containers[*].resources.requests.memory,内存限制:.spec.containers[*].resources.limits.memory'
```

## 使用 Service 和 Ingress

`--rest-service-exposed-type` 对应 `kubernetes.rest-service.exposed.type`。默认的 `ClusterIP` 适合内部访问或接入网关。`HeadlessClusterIP` 通过 DNS 直接解析 Pod 地址，`NodePort` 通过节点端口访问，`LoadBalancer` 由集群的负载均衡服务提供外部入口。即使选择后两种类型，部署命令返回的仍是集群内地址。

以下 Ingress 清单将独立主机名的根路径转发到会话的 REST Service。使用前应确认已有默认 Ingress 控制器、域名解析和同一命名空间内的 TLS 证书 Secret。请替换示例域名、证书名称和服务名称。先在受限网络内配置身份验证与访问控制，再开放入口。

```bash
kubectl -n analytics apply -f - <<'YAML'
apiVersion: networking.k8s.io/v1
kind: Ingress
metadata:
  name: stream-demo-ui
  namespace: analytics
spec:
  tls:
    - hosts: [flink.example.org]
      secretName: flink-ui-tls
  rules:
    - host: flink.example.org
      http:
        paths:
          - path: /
            pathType: Prefix
            backend:
              service:
                name: stream-demo-rest
                port:
                  number: 8081
YAML

kubectl -n analytics get ingress stream-demo-ui
```

> **Rust-Flink 说明 / 兼容边界**：该清单由运维人员单独创建。TLS 在 Ingress 终止，后端 REST 服务仍使用 HTTP。Web UI 和作业管理接口共用入口，证书本身不限制谁能提交或取消作业。`flink -m` 接受 `host:port` 或 HTTP 地址，集群外的命令行操作可使用前面的本地端口转发。更多防护措施见[安全配置指南](../security/overview.md)。

## 配合 Kubernetes 高可用服务

高可用部署需要各候选者使用同一集群标识、同一选主方式和一致的时间基准。先为运行身份授予相应 Lease 或 ConfigMap 的读取、创建与更新权限，再核对检查点存储能否跨 Pod 访问。

以下示例只生成双副本计划，供上线前审阅。

```bash
flink kubernetes-session \
  --namespace analytics --cluster-id stream-ha \
  --image registry.example.org/data/rust-flink:2.0.0 \
  --service-account flink-runner \
  -Djobmanager.memory.process.size=1024m \
  -Dtaskmanager.memory.process.size=1728m \
  -Dkubernetes.high-availability.enabled=true \
  -Dhigh-availability.cluster-id=stream-ha \
  -Dkubernetes.jobmanager.replicas=2 \
  -Dhigh-availability.kubernetes.leader-election.lease-duration=15s \
  -Dhigh-availability.kubernetes.leader-election.renew-deadline=15s \
  -Dhigh-availability.kubernetes.leader-election.retry-period=5s \
  --dry-run --output json
```

- 实际部署多个 JobManager 副本时必须启用高可用。也可以用 `high-availability.type=kubernetes` 指定类型。生成的高可用集群标识与 `--cluster-id` 保持一致。
- 默认租期、续约期限和重试间隔分别为 `15000`、`15000` 和 `5000` 毫秒。重试间隔必须大于零且小于续约期限，续约期限不得超过租期。
- 选主可使用 Lease 或 ConfigMap。默认前缀下，本例的选主对象名为 `flink-ha-stream-ha-leader`，元数据 ConfigMap 为 `flink-ha-stream-ha-metadata`。检查点元数据只保存外部指针，状态文件需要单独持久化。

> **Rust-Flink 说明 / 兼容边界**：部署选项可以生成多副本清单和高可用配置。运行环境还需实际执行选主、续约、旧主隔离和状态恢复。仅将副本数设为 `2` 不能保证主备切换。投入使用前，按[高可用部署指南](../ha/overview.md)确认只有当前主节点接受写入，并演练故障恢复。

## 排查与清理

Pod 处于 `Pending` 时，检查命名空间配额、节点可用资源及调度事件。若出现 `ImagePullBackOff`，检查镜像名称和拉取凭据。若探针失败，先从容器日志确认原生入口存在并成功监听 `8081`。

```bash
kubectl -n "$NS" describe pods -l "app=$CLUSTER"
kubectl -n "$NS" logs "deployment/$CLUSTER" --tail=100
kubectl -n "$NS" get endpoints "$CLUSTER-rest"
```

确认示例作业已经结束，或已为需要恢复的作业创建保存点，再删除本次创建的资源。没有创建对应资源时，请跳过该行。

```bash
kubectl -n analytics delete ingress stream-demo-ui
kubectl -n "$NS" delete deployment stream-sum
kubectl -n "$NS" delete deployment stream-demo
```

由部署命令创建的两个 Service 和配置 ConfigMap 通过所有者引用关联到 Deployment。删除后应检查关联对象是否已回收。高可用选主对象和元数据可跨 Deployment 重建保留，确认整个集群退役且无需恢复后再单独清理。
