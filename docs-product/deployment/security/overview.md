# 安全配置指南

先区分访问集群的人和集群要访问的外部服务。能打开 Web UI 的用户可能也能通过相同地址提交、取消作业或上传程序包。另一方面，向 YARN 提交应用的凭据只能用于相应的 Hadoop 服务，不能保护 JobManager 的管理接口。

| 通信路径 | 身份验证 | 传输保护 |
| --- | --- | --- |
| 浏览器、运维工具到 Web UI 和 REST API | 在受控网关验证客户端证书或访问令牌 | 由反向代理或 Ingress 提供 HTTPS |
| JobManager 与 TaskManager 之间 | 限制可访问的主机、网段和工作负载 | 使用隔离网络，跨不可信网络时另行配置加密通道 |
| 部署客户端到 Kubernetes API 服务 | 持有者令牌（Bearer Token）或客户端证书 | HTTPS 校验服务器证书链和主机名 |
| 部署客户端、应用主控进程到 YARN 网关 | Hadoop 委派令牌或预先签发的 SPNEGO 票据 | 为资源管理器、节点管理器和 WebHDFS 分别配置 HTTPS |
| 原生 Hadoop RPC 客户端到调度器和节点管理器 | 由接入方选择 SASL 令牌或 Kerberos 认证 | 取决于双方协商的保护级别 |

> **Rust-Flink 说明 / 兼容边界**：原生 Standalone 的 REST 与内部 RPC 入口没有直接启用集群级 TLS、SASL 或令牌认证的通用配置开关。Apache Flink 2.0.0 的 Java 密钥库和登录模块配置不能直接用于这些入口。请在开放访问前落实网络隔离与入口认证。

## 保护 Web UI 和 REST API

### 限制原始监听端口

单机部署时，让 JobManager 和反向代理位于同一主机，REST 地址只绑定回环接口。以下配置可保存为 `jm.toml`。如果已有作业和恢复配置，请合并对应设置并保留其他配置。

```toml
[jobmanager.rpc]
address = "127.0.0.1"
port = 6123

[rest]
address = "127.0.0.1"
port = 8081
```

```bash
flink-jobmanager jm.toml --serve
```

在同一主机的另一个终端执行以下命令，应能看到集群概览。再从不受信任的主机验证无法直连 JobManager 的 `8081` 端口。

```bash
curl -fsS http://127.0.0.1:8081/overview
```

若设置了 `--rest-addr` 或 `rest.addr`，应一并检查，它们会覆盖 `rest.address` 和 `rest.port`。多节点部署时，RPC 需要绑定工作节点可达的内网地址，并在防火墙中限制来源。TaskManager 默认使用动态 RPC 端口，若防火墙要求固定端口，请为各进程分配独立的 `taskmanager.rpc.port`。

### 在入口启用双向 TLS

以下示例使用同机 Nginx。准备与域名 `flink.example.com` 匹配的服务端证书链、服务端私钥，以及专门为受信任运维人员签发客户端证书的证书颁发机构（CA）证书。按实际域名和证书位置调整示例，限制私钥的读取权限。

将以下 `server` 段放入 Nginx 的 `http` 配置中。代理会先检查客户端证书，再把请求转发给回环接口上的 JobManager。这里的指令只供 Nginx 使用。

```nginx
server {
    listen 443 ssl;
    server_name flink.example.com;

    ssl_certificate     /etc/nginx/tls/server-chain.pem;
    ssl_certificate_key /etc/nginx/tls/server-key.pem;
    ssl_client_certificate /etc/nginx/tls/operator-ca.pem;
    ssl_verify_client on;

    location / {
        proxy_http_version 1.1;
        proxy_pass http://127.0.0.1:8081;
        proxy_http_version 1.1;
        proxy_set_header Host $host;
        proxy_set_header X-Forwarded-Proto https;
    }
}
```

检查代理配置并按现有运维流程重新加载。客户端准备好用于校验服务端的 CA 证书 `server-ca.pem`、个人证书 `operator.pem` 和对应私钥 `operator-key.pem` 后，执行两次请求。

```bash
# 有效的客户端证书应获得集群概览
curl -fsS --cacert server-ca.pem --cert operator.pem --key operator-key.pem \
  https://flink.example.com/overview

# 不带客户端证书的请求应被拒绝
curl -fsS --cacert server-ca.pem https://flink.example.com/overview
```

第二条命令应返回非零退出码。如果两次都能读取概览，请检查域名是否指向预期的代理、客户端证书校验是否开启，以及是否存在绕过代理的访问路径。

**授权范围要与证书签发范围一致。** 上述配置允许持有受信任客户端证书的人访问整个管理接口。若监控人员只需要读取指标，请在网关按身份、请求路径和方法限制权限，并单独保护作业提交、归档上传、取消和保存点操作。采用令牌网关时，由网关校验签发者、接收方、有效期和访问范围，且应阻止请求绕过网关。

> **Rust-Flink 说明 / 兼容边界**：`flink -m` 连接作业管理接口时接受 `host:port` 或 `http://` 地址，不能将上述 HTTPS 地址直接传给它。可在受控主机上运行 `flink -m 127.0.0.1:8081 list`，或通过受保护的本地转发访问集群。部署客户端能通过 HTTPS 访问 Kubernetes 或 YARN，并不意味着作业管理接口也启用了 HTTPS。

## Kubernetes 的 TLS 与令牌认证

### 选择提交身份

集群外提交时，先检查 `--kubeconfig` 指定的文件。未指定时，客户端会尝试环境变量 `KUBECONFIG`。在没有集群内服务地址的环境中，还会查找 `$HOME/.kube/config`。请提供一个明确的配置文件，核对其中的 `current-context`、集群地址和用户。

| 凭据 | 配置位置 | 核对要点 |
| --- | --- | --- |
| 服务端信任根 | 集群的 `certificate-authority` 或 `certificate-authority-data` | 内嵌证书优先。未显式指定时，使用 `SSL_CERT_FILE` 或系统信任根 |
| 持有者令牌 | 用户的 `token` | 使用为该服务签发的有效令牌，仅通过 HTTPS 传输 |
| 双向 TLS 身份 | 用户的 `client-certificate` 和 `client-key` | 必须成对提供。也可使用相应的 `-data` 字段，文件相对路径以配置文件所在目录为基准 |

在 Pod 内使用服务账户时，客户端根据 `KUBERNETES_SERVICE_HOST` 和 `KUBERNETES_SERVICE_PORT` 定位 API 服务，读取挂载目录 `/var/run/secrets/kubernetes.io/serviceaccount/` 中的 `token`、`namespace` 和 `ca.crt`。不要把这些文件复制到镜像、作业图或普通 ConfigMap 中。

### 分别检查提交者和运行中的服务账户

以下示例假定目标命名空间为 `analytics`，运行时服务账户为 `flink-runner`。先使用同一份配置检查提交者的权限，再核对部署计划。

```bash
export KUBECONFIG="$HOME/.kube/config"
kubectl config current-context
kubectl -n analytics auth can-i create deployments.apps
kubectl -n analytics auth can-i create services
kubectl -n analytics auth can-i create configmaps

flink kubernetes-session --kubeconfig "$KUBECONFIG" \
  --namespace analytics --service-account flink-runner \
  --cluster-id orders-secure --dry-run --output json
```

`--service-account` 选择 Pod 身份，提交请求仍由客户端配置中的身份发出。`--dry-run` 只显示部署计划，不会发起身份验证。实际部署时，请按[原生 Kubernetes 部署](../resource-providers/kubernetes.md)准备镜像和权限，并确认 Pod 使用预期的服务账户。

若使用[高可用](../ha/overview.md)，还要检查运行时服务账户能否读取、创建和更新选主资源与元数据。以下命令适用于有权模拟该服务账户的管理员。使用 ConfigMap 选主且不使用 Lease 时，可省略 Lease 相关检查。

```bash
account=system:serviceaccount:analytics:flink-runner
for resource in configmaps leases.coordination.k8s.io; do
  for verb in get create update; do
    kubectl -n analytics auth can-i "$verb" "$resource" --as="$account"
  done
done
```

遇到证书不受信任或主机名不匹配时，应修正 CA 文件、证书链或访问域名。保留服务端证书校验，不要通过关闭校验处理生产环境的证书问题。

![回环监听隔离与 Kubernetes 双向 TLS 凭据校验终端实跑画面](../../assets/screenshots/security_tls_config_cli.png)

## YARN 与 WebHDFS 的认证

### 配置 HTTPS 和委派令牌

使用受信任的 HTTPS 地址连接资源管理器和 WebHDFS。委派令牌（Delegation Token）可以为特定服务证明身份，**令牌本身不会加密网络流量**。还要核对 WebHDFS 重定向到的数据节点是否使用可信的 HTTPS 地址。

下表中的凭据默认均未设置。部署客户端优先读取显式动态配置，其次读取对应环境变量。实际使用时优先由凭据管理服务注入秘密，避免把令牌直接写入可见的命令行或部署计划。

| 用途 | 部署配置键 | 环境变量 |
| --- | --- | --- |
| Hadoop 委派令牌 | `yarn.delegation-token` | `FLINK_YARN_DELEGATION_TOKEN` |
| 预先生成的 SPNEGO 服务票据 | `yarn.spnego-token` | `FLINK_YARN_SPNEGO_TOKEN` |
| Kerberos 主体 | `security.kerberos.login.principal` | `FLINK_YARN_PRINCIPAL` |
| 本地密钥表路径 | `security.kerberos.login.keytab` | `FLINK_YARN_KEYTAB` |
| WebHDFS 地址 | `yarn.webhdfs.endpoint` | `FLINK_YARN_WEBHDFS_ENDPOINT` |

以下示例假定已按 [YARN 部署指南](../resource-providers/yarn.md)准备好原生程序、队列和暂存目录。将资源管理器的 HTTPS 地址放入 `RM_URL`，将 WebHDFS 的 HTTPS 地址放入 `FLINK_YARN_WEBHDFS_ENDPOINT`，将集群可访问的暂存路径放入 `STAGING_DIR`。示例从受限的单行文件中读取 Hadoop 编码的令牌，使用指定的 PEM 证书包校验服务端。请先确认目标服务接受这份凭据。

```bash
(
  set -eu
  set +x
  : "${RM_URL:?请提供资源管理器的 HTTPS 地址}"
  : "${FLINK_YARN_WEBHDFS_ENDPOINT:?请提供 WebHDFS 的 HTTPS 地址}"
  : "${STAGING_DIR:?请提供暂存目录}"
  case "$RM_URL" in https://*) ;; *) exit 1 ;; esac
  case "$FLINK_YARN_WEBHDFS_ENDPOINT" in https://*) ;; *) exit 1 ;; esac
  export FLINK_YARN_WEBHDFS_ENDPOINT
  export SSL_CERT_FILE=/etc/rust-flink/tls/hadoop-ca.pem
  FLINK_YARN_DELEGATION_TOKEN=$(cat /run/secrets/yarn-delegation-token)
  : "${FLINK_YARN_DELEGATION_TOKEN:?委派令牌为空}"
  export FLINK_YARN_DELEGATION_TOKEN
  flink yarn-session --rm-endpoint "$RM_URL" --staging-dir "$STAGING_DIR"
)
```

这条命令会实际创建会话。记录返回的应用编号，检查资源管理器中的应用状态、暂存文件的访问权限和工作容器的注册情况。提交成功后若应用仍然报认证错误，应检查应用主控进程 `flink-yarn-am` 访问调度器、节点管理器时使用的身份。

> **Rust-Flink 说明 / 兼容边界**：提交端和应用主控进程分别读取各自的 HTTP 凭据。提交客户端将委派令牌放入应用主控进程的启动凭据区，提交端的认证环境变量不会自动写入容器配置。默认使用已签发的静态凭据，不能假设命令行客户端会为长时间运行的应用自动续期。

### 使用 Kerberos 服务票据

当网关要求 SPNEGO 时，使用目标服务认可的登录流程取得服务票据，并通过 `FLINK_YARN_SPNEGO_TOKEN` 安全注入。HTTP 请求使用 `Authorization: Negotiate` 认证。确认票据上的服务主体与实际访问的服务和主机名匹配，尤其要检查负载均衡或主备切换后使用的域名。

> **Rust-Flink 说明 / 兼容边界**：YARN HTTP 客户端不会仅凭主体和密钥表自动完成 Kerberos 登录。配置密钥表时还要指定主体，指定主体时还需提供可用的 SPNEGO 票据或委派令牌。**实机 Kerberos KDC 认证集群尚未完成大规模生产验证**。上线前应在自己的认证域内验证首次登录、票据到期、凭据轮换和主备切换后的重新认证。

## Hadoop RPC 的 SASL 认证

原生 Hadoop RPC 连接可以通过 SASL 协商身份验证和数据保护。应用主控进程连接资源管理器的调度服务、连接节点管理器时，应分别确认目标服务、令牌用途和所需保护级别。

- `SIMPLE` 是原生 RPC 客户端的默认方式，仅声明用户身份，不能验证身份或加密通信。
- `TOKEN` 使用 Hadoop 令牌进行 DIGEST-MD5 认证。不同服务的令牌按各自的别名选取，不应相互替换。
- `KERBEROS` 通过 GSSAPI 建立安全上下文。在 Linux 上应准备系统 Kerberos 配置、可信的服务主体，以及密钥表或票据缓存，并确保各主机时钟同步。

| 协商级别 | 校验身份 | 校验消息完整性和顺序 | 加密消息内容 |
| --- | --- | --- | --- |
| `auth` | 是 | 否 | 否 |
| `auth-int` | 是 | 是 | 否 |
| `auth-conf` | 是 | 是 | 是 |

> **Rust-Flink 说明 / 兼容边界**：这些选项属于原生 Hadoop RPC 客户端的连接设置。给 YARN HTTP 客户端配置令牌不会自动启用 RPC 的 SASL，也不会改变 Standalone 的内部 RPC。选择令牌或 Kerberos 认证后，默认禁止回退到 `SIMPLE`。令牌机制的 `auth-conf` 仅兼容旧式 RC4，不适合要求现代加密算法的环境。需要保密性时，应选择满足安全要求且支持保密性的 GSSAPI 环境，并核实实际协商结果。

## 凭据轮换和故障排查

为每类凭据记录签发服务、使用进程、授权范围、到期时间和轮换负责人。更新证书时先部署新的信任根，再更换服务端和客户端证书。使用静态令牌时，应在过期前重新签发并让实际使用凭据的进程重新加载。完成验证后再撤销旧凭据。

| 现象 | 检查顺序 |
| --- | --- |
| HTTPS 握手失败 | 核对系统时间、证书有效期、域名、完整证书链和 CA 文件。双向 TLS 还要确认客户端私钥与证书匹配 |
| 网关返回 `401` | 检查票据或令牌是否过期、是否发给正确的服务、代理是否按要求验证凭据 |
| Kubernetes 返回 `403` | 分辨请求来自部署者还是 Pod，再核对命名空间、资源类型和操作权限 |
| YARN 能提交但无法启动工作容器 | 分别检查应用主控进程的凭据、节点管理器地址、服务端证书与暂存资源权限 |
| SASL 协商失败 | 核对服务主体、令牌别名和双方允许的保护级别，不要通过降低认证要求绕过错误 |

排查时只记录应用编号、请求时间、目标服务、状态码和已脱敏的错误。委派令牌可能出现在 HTTP 请求头及查询参数中，应同步检查代理、审计系统和访问日志的脱敏规则。完整的部署参数见[配置参考](../config.md)。
