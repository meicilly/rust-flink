# HDFS 与 WebHDFS HTTPS/TLS

Rust-Flink 通过 [WebHDFS REST API](../../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs) 读写 HDFS。客户端先访问 NameNode，读写文件时还可能按重定向地址访问 DataNode。部署前，请确认执行文件操作的进程能解析并访问两类节点的 Web 地址。使用 HTTPS 时，还要确认两类节点的证书都受客户端信任。

## 注册文件系统

默认的 [`FileSystemRegistry`](../../../crates/flink-filesystems/src/registry.rs) 只注册 `file://` 和 `mem://`。调用 `register_hdfs` 或 `register_hdfs_with_tls` 会同时注册 `hdfs://`、`webhdfs://` 和 `swebhdfs://`。三种路径共用一个 `WebHdfsFileSystemFactory`，解析时保留各自的 scheme。

如果集群的证书由系统信任的 CA 签发，可以使用默认配置。下例通过 HTTPS 列出已有检查点目录的内容。

```rust
use flink_filesystems::{FileSystemRegistry, WebHdfsConfig};

fn main() -> rh_common_error::Result<()> {
    let registry = FileSystemRegistry::new();
    registry.register_hdfs(WebHdfsConfig::default())?;
    let (fs, dir) = registry.resolve("swebhdfs://namenode.example.org/checkpoints")?;
    for entry in fs.list_status(&dir)? {
        println!("{}", entry.path);
    }
    Ok(())
}
```

### 选择 NameNode 端点

`WebHdfsConfig.endpoint` 默认为空字符串。此时客户端从文件 URI 的 authority 读取主机和端口。URI 必须包含主机，显式端口优先。下表给出省略端口时的推导结果。

| 文件 URI | `register_hdfs` | `register_hdfs_with_tls` |
| --- | --- | --- |
| `hdfs://nn/data` | `http://nn:9870` | `https://nn:9871` |
| `webhdfs://nn/data` | `http://nn:9870` | `https://nn:9871` |
| `swebhdfs://nn/data` | `https://nn:9871` | `https://nn:9871` |

如果 URI 使用逻辑服务名或 Hadoop RPC 端口，请显式设置 `endpoint`。例如，文件 URI 为 `hdfs://cluster/data`，端点为 `https://nn.example.org:9871/gateway` 时，客户端访问的路径为 `/gateway/webhdfs/v1/data`。端点可以包含网关路径前缀，不能包含查询参数或片段。

- `http://` 和 `https://` 端点按指定协议连接，省略端口时分别使用 80 和 443。显式的 `http://` 端点不会因配置了 TLS 而自动升级。
- `webhdfs://` 和 `swebhdfs://` 端点分别转换为 HTTP 和 HTTPS，省略端口时分别使用 9870 和 9871。
- **`swebhdfs://` 文件 URI 要求 NameNode 使用 HTTPS。** 如果将其与 `http://` 或 `webhdfs://` 端点组合，注册表在解析路径时返回 `ErrorCode::Config`。

## 配置 HTTPS 和双向 TLS

[HTTPS 客户端](../../../crates/flink-filesystems/src/http/tls.rs)使用 `tokio-rustls` 建立 TLS 连接，再由 `rustls` 在同一连接上保护 HTTP/1.1 请求和响应。默认情况下，客户端依次检查 `SSL_CERT_FILE` 和常见的 Unix 系统证书包路径。如果已设置 `SSL_CERT_FILE`，客户端只读取该文件，读取失败时返回配置错误。

集群使用私有 CA 时，请通过 `TlsConfig` 提供签发 NameNode 和 DataNode 证书所需的全部 CA。自定义 CA 会替换系统信任库。若服务器还要求双向 TLS（mTLS），请同时提供客户端证书链和私钥。

| `TlsConfig` 字段 | 类型 | 默认值和用途 |
| --- | --- | --- |
| `ca_pem` | `Option<Vec<u8>>` | 默认 `None`。包含一个或多个 CA 证书的 PEM 字节。 |
| `ca_file` | `Option<PathBuf>` | 默认 `None`。本地 CA 证书包路径，可与 `ca_pem` 合并使用。 |
| `client_cert_pem` | `Option<Vec<u8>>` | 默认 `None`。客户端 PEM 证书链，叶证书在前。 |
| `client_key_pem` | `Option<Vec<u8>>` | 默认 `None`。与叶证书匹配的未加密 PEM 私钥，支持 PKCS#1、PKCS#8 和 SEC1。 |
| `server_name` | `Option<String>` | 默认 `None`。每次连接校验目标 URL 的主机名或 IP。设置后，所有 HTTPS 连接都使用指定名称校验证书，并以此确定 SNI。 |
| `allow_http_redirects` | `bool` | 默认 `false`。是否允许从 HTTPS 重定向至明文 HTTP。 |

下面的函数为使用私有 CA 和 mTLS 的集群注册文件系统。请替换证书和密钥的本地路径。如果集群只要求验证服务器证书，删除 `client_cert_pem` 和 `client_key_pem` 两行即可。

```rust
use flink_filesystems::{FileSystemRegistry, TlsConfig, WebHdfsConfig};
use std::fs;

fn register_cluster(registry: &FileSystemRegistry) -> rh_common_error::Result<()> {
    let config = WebHdfsConfig {
        endpoint: "https://nn.example.org:9871".into(),
        ..WebHdfsConfig::default()
    };
    let tls = TlsConfig {
        ca_file: Some("/etc/flink/tls/cluster-ca.pem".into()),
        client_cert_pem: Some(fs::read("/etc/flink/tls/client.pem")?),
        client_key_pem: Some(fs::read("/etc/flink/tls/client-key.pem")?),
        ..TlsConfig::default()
    };
    registry.register_hdfs_with_tls(config, tls)
}
```

`register_hdfs_with_tls` 在注册时加载并校验 TLS 配置。证书与私钥缺少一项、两者不匹配或 CA 格式错误都会导致注册失败。服务器证书的信任链和名称在每次握手时校验。`server_name` 不改变连接地址或 HTTP `Host` 请求头，也不会关闭名称校验。NameNode 和 DataNode 使用不同的证书名称时，通常应保留默认值。

不使用注册表时，可直接调用 `HadoopFileSystem::new(config)` 或 `HadoopFileSystem::with_tls(config, tls)?`。两者默认接受 `hdfs://` 路径。对于其他 scheme，请按路径选择，例如 `HadoopFileSystem::with_tls(config, tls)?.with_scheme(path.scheme())?`。

## DataNode 重定向与身份验证

`OPEN`（GET）、`CREATE`（PUT）和 `APPEND`（POST）支持 HTTP `307` 和 `302` 重定向。[HTTP 客户端](../../../crates/flink-filesystems/src/http/mod.rs)保留请求方法和请求体，最多跟随 5 次重定向。首次上传非空数据时，客户端发送 `Expect: 100-continue`，让 NameNode 有机会先返回 DataNode 的地址。网关也可以直接接收数据。

### NameNode 请求

`WebHdfsConfig` 的三个身份验证字段默认为 `None`。请按集群的认证方式配置。

| 字段 | 发送方式 |
| --- | --- |
| `user_name` | 写入 `user.name` 查询参数。 |
| `delegation_token` | 将委派令牌（Delegation Token）原值写入 `X-Hadoop-Delegation-Token` 请求头，并将经过百分号编码的值写入 `delegation` 查询参数。 |
| `kerberos_auth_header` | 将调用方准备好的 SPNEGO 令牌写入 `Authorization: Negotiate <token>`。已含 `Negotiate ` 前缀的值原样使用。 |

`kerberos_auth_header` 只传递现成的请求头。WebHDFS 客户端不会读取 keytab、登录 Kerberos 或执行多轮 SPNEGO 协商，也不会自动续期。凭据更新后，请使用新配置重新注册并重新解析路径。已有的文件系统实例仍使用原配置。

### DataNode 请求

客户端使用响应中 `Location` 指定的路径和查询参数。协议、主机或端口改变时，会移除上一跳的 `Authorization` 和 `X-Hadoop-Delegation-Token` 请求头。重定向到 HTTPS 时，即使同源也会移除 `X-Hadoop-Delegation-Token`，改用查询参数传递令牌。

| 重定向目标 | 凭据处理 |
| --- | --- |
| HTTPS，`Location` 已含 `delegation` | 保留 DataNode 指定的值及其编码，不重复添加令牌。 |
| HTTPS，`Location` 未含 `delegation` | 若已配置 `delegation_token`，将其编码后补入查询参数。 |
| 从 HTTPS 转到 HTTP | 默认拒绝。只有显式设置 `allow_http_redirects = true` 才会跟随。客户端不转发原认证头，也不会将配置的令牌补入明文请求。 |
| 从 HTTP 转到 HTTP | 不补入 `delegation` 查询参数。仅同源重定向保留原认证头。 |

例如，NameNode 返回 `Location: https://dn.example.org/read?offset=0` 时，已配置的令牌会作为第二个查询参数发送。若返回地址中已有 `delegation=dn%2B%3D`，客户端保留该值。请确保重定向目标可信，并避免在访问日志中记录查询参数。

> **注意**　允许降级后，文件内容会以明文传输。客户端仍保留 `Location` 自带的查询参数，包括服务端写入的令牌。`allow_http_redirects` 只控制 HTTPS 到 HTTP 的降级，不会阻止直接使用明文 NameNode 端点。

## 检查点存储

将已注册 HDFS 的 `Arc<FileSystemRegistry>` 传给 [`FsCheckpointStorage::new`](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs)，并为每个作业指定独立的根目录，例如 `swebhdfs://namenode.example.org/checkpoints/job-a`。恢复时，存储会按状态文件自身的 URI 解析文件系统。请在恢复进程中也注册相应的 scheme，并配置可用的凭据和信任根。初始化与恢复流程见[与检查点存储集成](overview.md#与检查点存储集成)。

## 实现边界

- 三种 scheme 均通过 WebHDFS 访问数据。客户端不会从 Hadoop 配置文件解析逻辑服务名，也不会连接 HDFS 二进制 RPC 端口来发现 Web 服务。
- [`FileSystem`](../../../crates/flink-filesystems/src/lib.rs) 提供同步的整文件读写接口。追加数据时，请在 `HadoopFileSystem` 实例上调用 `append`。`GETFILESTATUS`、`LISTSTATUS`、`MKDIRS`、`RENAME` 和 `DELETE` 直接请求 NameNode，不跟随 DataNode 重定向。
- `write_atomic` 在目标目录创建临时文件，再通过 `RENAME` 发布。重命名失败时尝试删除临时文件。`rename_atomic` 要求源和目标具有相同的 scheme 和 authority，不能移动或替换根目录。
- 每次请求单独建立连接，没有隐式重试。`WebHdfsConfig.connect_timeout_ms` 默认 10000 ms，也用于限制 TLS 握手时间。`read_timeout_ms` 默认 30000 ms，用于读写超时。两者均须大于 0。

## 验证

**M11 全量里程碑已正式签收**（37 个 crate、147 个测试套件、1,326/1,326 项测试通过，0 失败、0 忽略，181,666 LOC）。详见 [M11 签收记录](../../release-notes/changelog.md#m11-全阶段正式签收)。

[WebHDFS HTTPS/TLS 测试](../../../crates/flink-filesystems/tests/webhdfs_https_tls.rs)使用本地回环服务，NameNode 和 DataNode 分别完成 TLS 握手。

| 场景 | 测试函数 |
| --- | --- |
| 创建、读取、元数据操作与两跳令牌传递 | `https_create_open_and_metadata_forward_delegation_on_both_hops` |
| 追加写入、双向 TLS 和 DataNode 自带令牌 | `swebhdfs_append_uses_mutual_tls_and_preserves_the_datanode_token` |
| 拒绝不受信任的 NameNode 或 DataNode 证书 | `untrusted_namenode_and_datanode_certificates_fail_before_http` |
| 信任 CA 后仍校验服务器名称 | `trusted_ca_does_not_bypass_server_name_verification` |
| 显式允许明文重定向且不转发原凭据 | `plaintext_redirect_requires_opt_in_and_does_not_forward_credentials` |
| 拒绝错误的 CA、不完整的身份或不匹配的密钥 | `tls_rejects_malformed_roots_incomplete_identities_and_key_mismatches` |
| 保留 URI scheme，拒绝 `swebhdfs://` 使用明文端点 | `registry_preserves_aliases_and_rejects_plaintext_swebhdfs_endpoints` |
| TLS 握手超时 | `stalled_tls_handshake_respects_the_connect_timeout` |

[端点推导测试](../../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs)中的 `webhdfs_endpoint_defaults_respect_scheme_port_and_gateway` 覆盖默认端口、IPv6 和网关前缀。[远端文件系统测试](../../../crates/flink-filesystems/src/remote_tests.rs)中的 `http_relative_302_preserves_method_body_and_limits_redirects` 和 `webhdfs_stages_and_cleans_up_a_failed_atomic_write` 分别验证相对重定向和发布失败后的清理。
