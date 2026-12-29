# 文件系统

Rust-Flink 根据 URI 的 scheme 选择文件系统。例如，`file:///tmp/x` 指向本地文件，`hdfs://namenode/checkpoints` 指向 HDFS 上的目录。`flink-filesystems` 提供同步的文件系统接口，应用程序可以通过同一套接口读写数据文件、检查点和保存点。

| 文件系统 | URI scheme | 注册方式 |
| --- | --- | --- |
| [本地文件系统](#本地文件系统) | `file://` | 默认注册 |
| [内存文件系统](#内存文件系统) | `mem://` | 默认注册 |
| [HDFS](#hdfs) | `hdfs://` | `register_hdfs` |
| [Amazon S3](#amazon-s3) | `s3://`、`s3a://` | `register_s3` 同时注册两种 scheme |
| [阿里云 OSS](#阿里云-oss) | `oss://` | `register_oss` |

## 选择文件系统

使用 [`FileSystemRegistry::new()`](../../../crates/flink-filesystems/src/registry.rs) 或 `FileSystemRegistry::with_defaults()` 创建的注册表只包含本地文件系统和内存文件系统。要访问远端文件系统，请先在同一个注册表中注册相应的工厂。解析未注册的 scheme 时会返回 `ErrorCode::Config`。

`resolve` 返回文件系统实例和解析后的 [`Path`](../../../crates/flink-filesystems/src/path.rs)。如果只需要文件系统实例，可以调用 `get_for_uri`。下面的示例向内存文件系统写入一个文件，并读回其内容。

```rust
use flink_filesystems::{FileSystemRegistry, WriteMode};

let registry = FileSystemRegistry::new();
let (fs, path) = registry.resolve("mem://job/checkpoints/42")?;
fs.write_atomic(&path, b"state", WriteMode::NoOverwrite)?;
assert_eq!(fs.read(&path)?, b"state");
```

`Path::parse` 将 URI 分为 scheme、authority 和路径，只将 scheme 转为小写。例如，`s3://bucket/rows.parquet` 中的 `bucket` 是存储桶名，`rows.parquet` 是对象键。使用 `Path::join` 可以在相同的 scheme 和 authority 下追加相对路径。

要接入自定义文件系统，请实现 `FileSystem` 和 `FileSystemFactory`，由 `FileSystemFactory::create` 根据路径创建文件系统实例。使用 `register_factory` 可以为指定的 scheme 注册或替换工厂，使用 `unregister_factory` 可以移除工厂。替换或移除工厂不会改变已经取得的文件系统实例。

## 文件和目录操作

[`FileSystem`](../../../crates/flink-filesystems/src/lib.rs) trait 定义了以整个文件为单位的读写操作。传入的 `Path` 必须与文件系统的 `scheme()` 匹配。

| 方法 | 说明 |
| --- | --- |
| `exists`、`stat` | 检查路径是否存在，或获取该路径的 `FileStatus`。 |
| `read` | 读取整个文件，返回 `Vec<u8>`。 |
| `write`、`write_atomic` | 写入完整的字节序列。要避免其他进程读到未写完的文件，请使用 `write_atomic`。 |
| `rename_atomic` | 在同一文件系统内移动文件或目录。目标父目录须已存在。对象存储的限制见[目录和重命名](#对象存储中的目录和重命名)。 |
| `delete` | 删除指定路径。将 `recursive` 设为 `true` 可递归删除目录。 |
| `mkdirs` | 创建目录及缺失的父目录。 |
| `list_status` | 按路径顺序列出目录的直接子项。对文件调用时，返回文件自身的状态。 |

`FileStatus` 包含路径 `path`、字节长度 `len`、目录标志 `is_dir` 和修改时间 `modified_time_ms`。目录的长度为 0。修改时间以自 Unix 纪元以来的毫秒数表示。

写入和重命名操作通过 `WriteMode` 指定如何处理已有的目标文件。`WriteMode::NoOverwrite` 拒绝覆盖，`WriteMode::Overwrite` 允许替换。

## 本地文件系统

[`LocalFileSystem`](../../../crates/flink-filesystems/src/local.rs) 支持本地相对路径、绝对路径和 `file://` URI。例如，`/tmp/x`、`file:///tmp/x` 和 `file://localhost/tmp/x` 指向同一文件。省略 scheme 时使用本地文件系统。`file://` 的主机名只能为空或 `localhost`。

## 内存文件系统

[`MemoryFileSystem`](../../../crates/flink-filesystems/src/memory.rs) 将文件和目录保存在进程内存中。同一注册表中的多次解析共享一棵目录树，不同的 authority 各有独立的根目录。例如，`mem://one/dir/file` 和 `mem://two/dir/file` 是两个不同的文件。新建的默认注册表无法访问原注册表中的内存文件。

## 远端文件系统

M7-Step1 已签收 HDFS、Amazon S3 和阿里云 OSS 的文件系统实现。文件 URI 用于选择文件系统，配置中的 `endpoint` 用于指定服务端的 HTTP 地址。

> **注意**　内置 [HTTP 客户端](../../../crates/flink-filesystems/src/http/mod.rs)仅支持显式的 `http://` 端点，不支持 HTTPS 或 TLS。使用 `https://` 端点创建请求会返回 `ErrorCode::Config`。请仅在可信网络上传输凭据和敏感数据。如果远端服务要求 HTTPS，请将 `endpoint` 指向本地 TLS 代理的 HTTP 地址，由代理与远端服务建立加密连接。

### HDFS

上文的明文 HTTP 限制已不适用于 M11 的 WebHDFS 客户端。客户端可通过 HTTPS 直接访问 NameNode 和 DataNode。使用 `swebhdfs://` 时，NameNode 端点必须使用 HTTPS，默认端口为 9871。私有 CA、双向 TLS 和重定向时的令牌传递规则见 [HDFS 与 WebHDFS HTTPS/TLS](hdfs.md)。

将 `WebHdfsConfig` 传给 `register_hdfs` 后，`WebHdfsFileSystemFactory` 为 `hdfs://` 路径创建 [`HadoopFileSystem`](../../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs)。该实现通过 WebHDFS 执行 `OPEN`、`CREATE`、`MKDIRS`、`GETFILESTATUS`、`LISTSTATUS`、`RENAME` 和 `DELETE` 操作。

如果 `endpoint` 为空，客户端使用 URI 的 authority。通过 HTTP 访问且未指定端口时，默认使用 WebHDFS 端口 9870。例如，`hdfs://namenode/checkpoints` 对应的端点为 `http://namenode:9870`。如果 URI 中指定的是 Hadoop RPC 端口或逻辑服务名，请显式设置 WebHDFS 端点。

`user_name` 用于设置 `user.name` 查询参数，`delegation_token` 用于传递委派令牌。使用 Kerberos 时，可通过 `kerberos_auth_header` 传入令牌或完整的 `Negotiate <token>` 值，客户端将其写入 `Authorization` 请求头。

`OPEN` 和 `CREATE` 支持 HTTP 302 和 307 重定向。重定向到不同主机或端口时，客户端会移除原请求的 `Authorization` 和 `x-hadoop-delegation-token` 请求头。

### Amazon S3

调用 `register_s3` 时，`S3FileSystemFactory` 同时处理 `s3://` 和 `s3a://`，创建的 [`S3FileSystem`](../../../crates/flink-filesystems/src/s3/s3_file_system.rs) 保留原 URI 的 scheme。

在 `S3Config` 中设置 `endpoint`、`region`、`access_key_id` 和 `secret_access_key`。使用临时凭据时，还可设置 `session_token`。请求使用 AWS Signature Version 4（SigV4）签名，SHA-256 和 HMAC-SHA256 由[纯 Rust 实现](../../../crates/flink-filesystems/src/crypto/mod.rs)提供。默认采用路径式寻址（path-style），即 `path_style_access = true`，存储桶名位于请求路径中。

非空对象的大小达到或超过 `multipart_threshold_bytes` 时，客户端使用分片上传（Multipart Upload）。默认阈值为 16 MiB，每个分片的大小由 `multipart_part_size_bytes` 指定，默认为 8 MiB。空对象和小于阈值的对象通过一次 `PutObject` 请求写入。

### 阿里云 OSS

将 `OssConfig` 传给 `register_oss` 后，`OssFileSystemFactory` 为 `oss://` 路径创建 [`OssFileSystem`](../../../crates/flink-filesystems/src/oss/oss_file_system.rs)。请设置 `endpoint`、`access_key_id` 和 `access_key_secret`。使用临时凭据时，可通过 `security_token` 传递安全令牌。

`signature_version` 默认为 `OssSignatureVersion::V1`，使用 HMAC-SHA1。选择 `OssSignatureVersion::V4` 时，使用 HMAC-SHA256，且必须指定 `region`。

### 对象存储中的目录和重命名

S3 和 OSS [使用对象键的前缀表示目录](../../../crates/flink-filesystems/src/object_store/mod.rs)。例如，在 `s3://bucket/dir` 上调用 `mkdirs` 会写入键为 `dir/` 的零字节标记对象。查询 `dir` 时，`exists` 和 `stat` 先查找同名对象。如果未找到，再检查是否有以 `dir/` 为前缀的对象。因此，即使没有目录标记，也可以通过子项识别目录。`list_status` 会合并公共前缀，并跳过目录自身的标记。

`rename_atomic` 只支持同一存储桶内的单个对象。文件系统先通过服务端复制发布目标对象，再删除源对象。这两个操作不构成跨对象的原子事务。`write_atomic` 会先写入临时对象，再以相同方式发布目标对象。

## 与检查点存储集成

`flink-state` 的 [`FsCheckpointStorage`](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 持有一个 `Arc<FileSystemRegistry>`。调用 `create_access` 可获得 `FsCheckpointStorageAccess`。每个作业使用独立的检查点根目录，保存点可使用不同的 scheme 或 authority。

下例使用默认的 WebHDFS 端口，为检查点 42 初始化目录。示例假定 NameNode 的主机名为 `namenode`。

```rust
use flink_filesystems::{FileSystemRegistry, WebHdfsConfig};
use flink_state::{CheckpointStorageAccess, FsCheckpointStorage};
use std::sync::Arc;

let registry = Arc::new(FileSystemRegistry::new());
registry.register_hdfs(WebHdfsConfig::default())?;
let storage = FsCheckpointStorage::new(registry, "hdfs://namenode/checkpoints", None, 0, 1024)?;
let access = storage.create_access();
access.initialize_base_locations_for_checkpoint()?;
let dir = access.initialize_location_for_checkpoint(42)?;
let location = access.storage_location(42, &dir)?;
```

此时 `dir` 指向 `hdfs://namenode/checkpoints/chk-42`。示例中的 `None` 表示未设置默认保存点目录，调用 `initialize_location_for_savepoint` 时需要显式指定保存点的父目录。

使用 `location` 创建状态输出流后，按以下步骤写入和恢复状态。

1. [`FsStateOutputStream`](../../../crates/flink-state/src/filesystem/fs_state_output_stream.rs) 在内存中缓冲状态。`write_buffer_size` 是初始容量，示例中为 1024 字节。`flush` 和 `sync` 不发布文件。
2. 成功调用 `close_and_get_handle` 时，空流返回 `None`，不超过 `file_state_threshold` 的非空状态内联到句柄中。示例将阈值设为 0，所有非空状态均通过 `write_atomic` 以 `NoOverwrite` 模式发布。中止或丢弃未关闭的流不会发布状态。
3. 状态写完后，调用 `FsCheckpointStorageLocation::finalize_checkpoint` 发布 `_metadata`。
4. 恢复时，将目录或 `_metadata` 的 URI 传给 `restore_checkpoint`。它通过 `read_state_handle` 按文件句柄中的 URI 读取状态，核对文件长度，并校验存储位置自动生成的文件名中记录的 CRC32。

## 与 Apache Flink 2.0.0 的兼容性

Apache Flink 2.0.0 可通过插件 JAR 加载 S3 和 OSS 文件系统，也可通过 Hadoop 访问 HDFS。Rust-Flink 提供内置的 Rust 实现，由应用程序在注册表中显式注册。未注册的 scheme 不会回退到 Hadoop。当前没有内置的 Azure Blob Storage 或 Google Cloud Storage（GCS）实现。

检查点和保存点的 `_metadata` 使用 Rust-Flink 自有的版本化格式。即使两个作业访问同一个文件系统，`restore_checkpoint` 也无法直接从 Apache Flink 的快照恢复状态。

## 验证

在工作区根目录执行以下命令。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-filesystems
```

M7-Step1 签收时，`flink-filesystems` 的 33/33 项测试通过（32 个单元测试和 1 个文档测试），`flink-state` 的 47/47 项测试通过。

[远端文件系统测试](../../../crates/flink-filesystems/src/remote_tests.rs)覆盖以下场景。

| 场景 | 测试 |
| --- | --- |
| WebHDFS 重定向和认证头传递 | `webhdfs_redirects_create_and_open_and_forwards_namenode_auth` |
| S3 和 S3A 的分片上传与签名 | `s3_and_s3a_sign_and_complete_multipart_uploads` |
| OSS V1 和 V4 签名 | `oss_signs_object_operations_with_hmac_sha1_and_sha256` |
| HTTP 超时、请求头校验和拒绝 HTTPS 端点 | `http_timeouts_and_header_validation` |

[检查点存储测试](../../../crates/flink-state/tests/remote_fs_checkpoint_storage.rs)覆盖状态发布、长度与 CRC32 校验以及保存点恢复。[集成测试](../../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)使用[本地模拟服务](../../../crates/flink-it/tests/m7/remote_fs_mock_server.rs)验证先发布状态、再发布元数据，并通过新的注册表按 URI 恢复检查点。

## 相关文档

- [配置参考](../config.md)
- [检查点与容错](../../ops/state/checkpoints.md)
- [保存点](../../ops/state/savepoints.md)
- [格式](../../connectors/table/formats/overview.md)
- [flink-filesystems 模块与接口参考](../../internals/crates-reference.md#flink-filesystems)
- [文件系统接口源码](../../../crates/flink-filesystems/src/lib.rs)
