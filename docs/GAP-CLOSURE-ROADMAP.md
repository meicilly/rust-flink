# Rust-Flink 2.0.0 分阶段缺口补齐计划（M7–M13）

> **M13 已于 2026-12-28 正式签收。** 三个步骤和全部子项均已完成。全仓规模、测试结果及门禁记录见[里程碑汇总](#里程碑汇总)。
>
> 本路线图以 Apache Flink `release-2.0.0`（commit `cc017da9`）为对照，编制时 Rust-Flink 工作区包含 34 个 crate。下文保留各阶段的原始计划与工作量估算。

---

## 1. 总体编排原则与依赖关系

1. **按业务价值与底层依赖自底向上编排**：先打通远端文件系统、列式/二进制格式与外部生产连接器（M7），再完成 YARN/Kubernetes 真实集群调度与通用 JobGraph 应用入口（M8），随后补齐分布式运行时内核深度能力（M9）与 SQL/DataStream V2/CEP 分布式闭环及管控面（M10），最后完善可观测性、PyFlink、原生 Java YARN 直连与发行版（M11–M12），并在 M13 完成示例演练、全套专项测试/架构门禁、文档自动生成工具与扩展外部生态连接器闭环。
2. **延续 5 线并行 + 小步快跑门禁**：每阶段拆分为 3 个小步（Step1–Step3），由 `@RH架构负责人` 先行锁定 trait 契约与 crate 骨架，`@RH共识与元数据`、`@RH存储引擎`、`@RH网络与协议`、`@RH测试与压测`、`@RH文档工程师` 并行交付；每小步独立通过统一门禁：
   - `cargo +1.85.1-x86_64-unknown-linux-gnu test --workspace` 全绿（0 failed, 0 ignored）
   - `cargo +1.85.1-x86_64-unknown-linux-gnu clippy --workspace --all-targets -- -D warnings` 0 warnings
   - `cargo +1.85.1-x86_64-unknown-linux-gnu fmt --all -- --check` 0 diffs

```mermaid
flowchart LR
    M6["M6-Step2 收官<br/>(34 crates 基线)"] --> M7["第一档 · M7<br/>远端FS + 列式/二进制格式 + 外部生产连接器"]
    M7 --> M8["第一档 · M8<br/>YARN/K8s 真实协议 + 通用 JobGraph 入口"]
    M7 --> M9["第二档 · M9<br/>批Shuffle + 网络压缩 + 持久Blob + 状态后端演进"]
    M8 --> M10["第二档 · M10<br/>SQL Client/JDBC + 复杂Join/Hive + DS V2/CEP分布式 + Web UI/CLI"]
    M9 --> M10
    M9 --> M11["第三档 · M11<br/>生产可观测性 + 完整 PyFlink + 原生 Java Hadoop YARN 直连"]
    M8 --> M11
    M10 --> M12["第三档 · M12<br/>State Processing API + Queryable State + 外部资源 + Dist/Quickstart"]
    M11 --> M12
    M12 --> M13["第四档 · M13<br/>示例演练 + 专项测试/架构门禁 + flink-docs + ES/Pulsar/MongoDB/CDC"]
```

### 阶段总览表

| 档位 | 阶段 | 主题 | 新增 Crate 数 | 预估工作量（人天） | 5 线并行预估耗时 |
| --- | --- | --- | --- | --- | --- |
| 第一档：生产落地核心 | **M7** | 远端文件系统、二进制/列式格式与外部生产连接器 | 0（增强现有 6 crates） | 12–16 人天 | 约 3–4 小时（3 小步） |
| 第一档：生产落地核心 | **M8** | YARN / Kubernetes 真实集群协议与通用 JobGraph 应用入口 | 0（增强现有 6 crates） | 10–14 人天 | 约 2.5–3.5 小时（3 小步） |
| 第二档：核心引擎与 SQL/管控 | **M9** | 运行时内核深度强化（Shuffle / 压缩 / Blob / 心跳 / 状态引擎） | +1（`flink-statebackend-heap-spillable`） | 14–18 人天 | 约 3.5–4.5 小时（3 小步） |
| 第二档：核心引擎与 SQL/管控 | **M10** | SQL 深化、DataStream V2/CEP 分布式执行与完整 Web UI / CLI | +2（`flink-sql-client`, `flink-sql-jdbc-driver`） | 16–22 人天 | 约 4–5 小时（3 小步） |
| 第三档：外围生态与可观测性（含 YARN 原生直连专项） | **M11** | 生产级可观测性体系、完整 PyFlink 能力与原生 Java Hadoop YARN 直连（IPC/TLS/SASL-Kerberos） | 0（增强现有 4 crates） | 16–22 人天 | 约 4–5 小时（3 小步） |
| 第三档：外围生态与可观测性 | **M12** | 离线状态处理、可查询状态、外部资源与发行版打包 | +5（`flink-state-processing-api`, `flink-queryable-state`, `flink-external-resources`, `flink-dist`, `flink-quickstart`） | 12–15 人天 | 约 3–3.5 小时（3 小步） |
| 第四档：生态完整性、示例演练与全链路测试门禁 | **M13（已完成）** | 示例与新手演练、专项测试/架构门禁、文档自动生成工具与扩展生态连接器（ES/Pulsar/MongoDB/CDC） | +9（`flink-examples`, `flink-walkthroughs`, `flink-test-utils`, `flink-architecture-tests`, `flink-fs-tests`, `flink-yarn-tests`, `flink-end-to-end-tests`, `flink-tests`, `flink-docs`）+ 增强 `flink-connectors` | 16–22 人天 | 约 4–5 小时（3 小步） |
| **合计** | **M7–M13** | **四档共 21 个步骤，工作区从 34 个 crate 增至 51 个** | **+17 crates** | **96–129 人天** | **约 24–30.5 小时（21 小步）** |

> “人天”按串行开发估算，并行耗时沿用立项时的估算，不含外部集群网络和 Kerberos 环境准备时间。

### 里程碑汇总

**M13 最终全仓签收基线（2026-12-28）** 详见[全工作区门禁汇总](compatibility/flink-2.0-feature-test-report.md#m13-全工作区门禁汇总)。

| 签收项 | 结果 |
| --- | --- |
| 工作区 | M12 的 42 个 crate 加上 M13 新增的 9 个，共 **51 crates**。4 个扩展连接器模块计入原有的 `flink-connectors`。 |
| 源码规模 | `crates/` 下有 **926 个 `.rs` 文件，225,256 LOC**。 |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 通过 |
| `cargo test --workspace -- --test-threads=4` | **203 套测试，1,728/1,728 passed**（0 failed，0 ignored） |
| [`flink-architecture-tests`](../crates/flink-architecture-tests/tests/architecture_gate.rs) | 51 个 crate 的依赖分层与 `snake_case` 命名门禁均通过，**0 违规**。 |
| [`flink-docs --verify-repo`](deployment/cli.md#flink-docs-文档生成与零漂移校验) | **0 drift**（`7 file(s) checked, 0 drift issue(s)`） |

---

## 2. 第一档：生产落地核心（M7 – M8）

### M7：远端文件系统、二进制/列式格式与外部生产连接器

- **阶段目标**：补齐生产数据面从“读远端数据 → 解析列式/二进制格式 → 流式处理与精准一次检查点提交 → 写回外部系统”的端到端链路，使 Rust-Flink 能够直接对接生产级存储与消息/数据库系统。
- **前置依赖**：M6-Step2 全量 34 crates 签收（依赖 `flink-filesystems`、`flink-formats`、`flink-connectors`、`flink-table-common`、`flink-table-runtime`、`flink-streaming-runtime`、`flink-runtime-control` 既有契约）。
- **涉及 crate / 模块清单**：
  - `crates/flink-filesystems`（增强）：新增并注册 `hdfs://`（WebHDFS HTTP/HTTPS 及原生协议扩展点，支持 Kerberos/Delegation Token 透传）、`s3://` / `s3a://`（S3 兼容协议，支持分片上传与 SigV4 鉴权）、`oss://`（阿里云 OSS 协议与签名适配）。
  - `crates/flink-formats`（增强）：新增 Parquet、ORC、Avro、Protobuf 编解码器（支持 Schema 映射与投影裁剪），补齐与 `flink-table-common` 的 `RowData` / `LogicalType` 双向转换及 SQL `FormatFactory` 注册绑定。
  - `crates/flink-connectors`（增强）：新增 `DatagenSource`、`KafkaSource` / `KafkaSink`（支持消费者位点管理与事务型 2PC Sink）、`HBaseTableSource` / `HBaseTableSink`、`JdbcSource` / `JdbcSink`（连接池、批写与 Upsert），补齐 SQL `DynamicTableSourceFactory` / `DynamicTableSinkFactory` 绑定。
  - `crates/flink-streaming-runtime`、`crates/flink-runtime-control`（增强）：将 Source V2 `SplitEnumerator` / `SourceReader` 与 Sink V2 `Writer` / `Committer` 正式接入分布式流运行时与 `CheckpointCoordinator`（`notifyCheckpointComplete` 两阶段提交闭环）。
  - `crates/flink-it`（测试）：新增远端 FS、列式格式与外部连接器端到端集成测试。
- **预估工作量与步骤拆分**（12–16 人天 / 5 线并行约 3–4 小时）：
  - **M7-Step1（远端文件系统打通）**：锁定远端 FS 凭证/重试契约；`@RH网络与协议` 实现 `hdfs://`、`s3://`、`oss://` 客户端与 URI 注册；`@RH存储引擎` 验证 Checkpoint/Savepoint 直接落盘至远端 FS（Mock Server + 本地对象存储）。
  - **M7-Step2（二进制/列式格式与 SQL 绑定）**：`@RH网络与协议` 实现 Parquet/ORC/Avro/Protobuf 编解码器；`@RH存储引擎` 补齐 `BinaryRowData` 转换与 SQL `WITH ('format' = ...)` 工厂绑定；`@RH共识与元数据` 打通 `TableEnvironment` / `SqlGateway` 格式配置解析。
  - **M7-Step3（外部生产连接器 + 分布式检查点协调）**：`@RH网络与协议` 实现 Datagen / Kafka / HBase / JDBC 连接器；`@RH共识与元数据` 将 SplitEnumerator/Committer 接入 `CheckpointCoordinator` 2PC 回调；`@RH测试与压测` 交付协议级 Mock/容器化集成测试与故障恢复用例；`@RH文档工程师` 更新 `docs/connectors/` 与 `docs/deployment/filesystems/`。
- **验收门槛**：
  1. `hdfs://`、`s3://`、`oss://` 均通过读写、目录遍历、原子重命名与 Checkpoint 持久化恢复测试。
  2. Parquet、ORC、Avro、Protobuf 四种格式均能通过 SQL `CREATE TABLE ... WITH ('format' = ...)` 完成端到端写入与回读且 Schema/数据零偏差。
  3. Datagen、Kafka（含事务 2PC）、HBase、JDBC 在多进程集群下通过故障注入（TaskManager SIGKILL）后的 Exactly-Once / At-Least-Once 语义校验。
  4. 全工作空间 `test` / `clippy -D warnings` / `fmt --check` 零错误零告警。

---

### M8：YARN / Kubernetes 真实集群协议与通用 JobGraph 应用入口

- **阶段目标**：将现有 Mock 驱动的 `flink-yarn` 与 `flink-kubernetes` 升级为可对接真实生产集群的原生协议客户端，并建立统一的通用 `JobGraph` 应用启动入口，消除硬编码测试作业与 Java 主类启动残留。
- **前置依赖**：M7-Step1 完成（YARN `YarnApplicationFileUploader` 依赖 `flink-filesystems` 的 `hdfs://` 上传暂存与 `LocalResource` 元数据填充）。
- **涉及 crate / 模块清单**：
  - `crates/flink-yarn`（增强）：为 `YarnClient`、`AMRMClient`、`YarnNodeManagerClient` 实现真实 Hadoop YARN RPC / RM REST + NM 协议客户端；补齐 Kerberos / Delegation Token 获取与续期；补齐 `YarnNodeManagerClient::stop_container`；在 `YarnResourceManagerDriver` 中补齐按 `heartbeat_interval()` 驱动的 Tokio 后台心跳循环（对接 Slot 申请与容器故障回调）；`staging.rs` 与 `cluster.rs` 将 `flink-jobmanager` / `flink-taskmanager` 原生二进制与配置纳入 `LocalResource` 分发，彻底切换为原生二进制启动模式。
  - `crates/flink-kubernetes`（增强）：实现真实 Kubernetes apiserver HTTPS/TLS/BearerToken/Kubeconfig 客户端（CRUD + Watch + Lease/ConfigMap LeaderElection）；完善 `KubernetesResourceManagerDriver` 真实 Pod 创建、监控、异常重建与级联回收。
  - `crates/flink-cluster`、`crates/flink-container`（增强）：新增原生 YARN AM 启动入口（串联 `flink-runtime-control`、驱动心跳与 `flink-runtime-web`）；实现通用 `JobGraph` 序列化加载与应用执行入口（支持通过配置/文件/REST 加载任意 `JobGraph`，不再写死演示拓扑）。
  - `crates/flink-clients`（增强）：在 `flink` CLI 接入 `yarn-session`、`yarn-application`、`kubernetes-session`、`kubernetes-application` 提交与管理子命令。
  - `crates/flink-it`（测试）：协议级仿真集群验收 + 真实集群一键 smoke 联调脚本。
- **预估工作量与步骤拆分**（10–14 人天 / 5 线并行约 2.5–3.5 小时）：
  - **M8-Step1（协议客户端与认证层）**：锁定 `stop_container`、K8s apiserver 传输与通用 `JobGraph` 加载契约；`@RH网络与协议` 完成 YARN 真实协议客户端 + Kerberos/DT + K8s apiserver HTTPS/Watch/Lease 客户端。
  - **M8-Step2（原生驱动、心跳与通用入口）**：`@RH存储引擎` 完成 YARN `hdfs://` 暂存、原生二进制 `LocalResource` 分发与 Tokio 后台心跳循环；`@RH共识与元数据` 完成原生 YARN AM 入口、K8s RM Driver 真实调度闭环、通用 `JobGraph` 应用入口及 `flink` CLI 四种部署模式子命令。
  - **M8-Step3（端到端验收与文档）**：`@RH测试与压测` 交付协议级 Mock RM/NM/K8s apiserver 全链路测试（含容器宕机重拉与 `stop_container` 清理）及真实集群 smoke 脚本；`@RH文档工程师` 更新 `docs/deployment/resource-providers/yarn.md`、`native_kubernetes.md`、`cli.md`。
- **验收门槛**：
  1. `flink-yarn` 在协议级仿真 RM/NM/WebHDFS 环境下跑通 `yarn-session` 与 `yarn-application` 全生命周期：原生二进制上传 → AM 拉起 → 后台心跳动态申请/释放 TaskManager 容器 → 作业执行 → `stop_container` 优雅退出。
  2. `flink-kubernetes` 通过真实 K8s API 协议（HTTPS/Watch/Lease HA）完成 Deployment/Pod 拉起、Pod 宕机自动补齐与 Leader 切换。
  3. 通用 `JobGraph` 入口支持序列化文件与 REST 提交两种路径，无 Java 主类硬编码残留。
  4. 全工作空间 `test` / `clippy -D warnings` / `fmt --check` 全绿。

---

## 3. 第二档：核心引擎与 SQL/管控（M9 – M10）

### M9：运行时内核深度强化（批 Shuffle、网络压缩、持久 Blob、心跳与状态引擎演进）

- **阶段目标**：补齐大规模批流一体作业与高吞吐长稳运行所需的核心底层机制，消除运行时在批处理 Shuffle、网络带宽、Blob 持久化、节点探活、非对齐检查点通道持久化与超大内存状态溢写上的短板。
- **前置依赖**：M7-Step1（持久化 Blob 复用远端文件系统 `hdfs://` / `s3://` / `oss://`）；与 M8 可部分并行。
- **涉及 crate / 模块清单**：
  - `crates/flink-network`（增强）：实现批处理 Blocking Shuffle（文件分区落盘与索引读取）与 Hybrid Shuffle（内存/磁盘自适应溢写与并发消费）；实现网络缓冲区压缩（LZ4 / Zstd，按阈值跳过不可压缩缓冲）；将 `ChannelStatePersister` / `ChannelStateWriter` 完整接入 Task 输入输出通道与非对齐检查点（Unaligned Checkpoint）流水线。
  - `crates/flink-runtime-control`、`crates/flink-rpc`（增强）：实现持久化 `BlobServer` / `BlobStore`（支持 JobGraph、用户依赖与大算子状态元数据落盘至远端 FS 与本地缓存回收）；实现 JobManager ↔ TaskManager 主动心跳发送与超时摘除/故障转移机制。
  - `crates/flink-state-rocksdb`、`crates/flink-state-forst`（评估与增强）：完成真实 C++ RocksDB 选项（WriteBuffer、BlockCache、Compaction、Incremental Checkpoint SST 硬链）与纯 Rust `ForSt` 架构演进对比 ADR，按评审结论补齐关键配置选项或 FFI feature gate。
  - `crates/flink-statebackend-heap-spillable`（**新增 crate**）：实现堆内存溢写状态后端（冷热 Key LRU 识别、异步溢写本地磁盘与按需回载、Checkpoint 快照一致性）。
  - `crates/flink-it`（测试）：批流混合压测、网络压缩吞吐对比、心跳超时摘除与非对齐检查点故障恢复测试。
- **预估工作量与步骤拆分**（14–18 人天 / 5 线并行约 3.5–4.5 小时）：
  - **M9-Step1（Blob、主动心跳与网络压缩）**：`@RH共识与元数据` 实现持久化 `BlobStore` 与主动心跳超时摘除；`@RH网络与协议` 实现 LZ4/Zstd 网络缓冲压缩与反压协同。
  - **M9-Step2（批 Shuffle 与非对齐检查点通道持久化）**：`@RH网络与协议` 实现 Blocking/Hybrid Shuffle；`@RH存储引擎` 与 `@RH共识与元数据` 联合将 `ChannelStatePersister` / `ChannelStateWriter` 完整接入输入输出门控与 Barrier 对齐/跳过逻辑。
  - **M9-Step3（溢写状态后端 + RocksDB 演进 ADR 与压测）**：`@RH存储引擎` 交付 `flink-statebackend-heap-spillable` 与 RocksDB C++ 选项/ForSt 演进 ADR；`@RH测试与压测` 跑通批 Shuffle、心跳超时 failover、Unaligned Checkpoint 频道状态恢复及压缩/状态后端基准对比；`@RH文档工程师` 更新 `docs/ops/state/` 与 `docs/internals/`。
- **验收门槛**：
  1. Blocking Shuffle 与 Hybrid Shuffle 通过多并发批作业正确性与磁盘溢写恢复验证。
  2. 网络缓冲压缩在高冗余负载下实测带宽降低 ≥ 40%，且零帧损坏。
  3. 模拟 TaskManager 进程挂起（SIGSTOP）后，JobManager 在配置的心跳超时窗口内自动摘除并触发作业恢复。
  4. `ChannelStatePersister` / `ChannelStateWriter` 在高反压下完成 Unaligned Checkpoint 并在 SIGKILL 后零丢数恢复。
  5. `flink-statebackend-heap-spillable` 在内存配额受限时自动溢写且通过快照恢复一致性校验；RocksDB 演进 ADR 明确量化基准数据与选型建议。

---

### M10：SQL 深化、DataStream V2/CEP 分布式执行与完整管控面（Web UI / CLI）

- **阶段目标**：补齐企业级 SQL 交互与复杂流式查询能力，将 DataStream V2 与 CEP 从本地执行推进到分布式多进程集群运行，并交付生产可用的完整 Web UI 与 `flink run` 管控体验。
- **前置依赖**：M8（通用 JobGraph 应用入口与集群提交）与 M9（运行时持久化 Blob、心跳与 Shuffle 能力）。
- **涉及 crate / 模块清单**：
  - `crates/flink-sql-client`（**新增 crate**，含 `flink-sql-client` 二进制）：交互式 SQL CLI（REPL、多行编辑、表/Changelog/Tableau 展示模式、连接 `flink-sql-gateway` REST v2 会话）。
  - `crates/flink-sql-jdbc-driver`（**新增 crate**）：对接 `flink-sql-gateway` 的 SQL 驱动层（连接串解析、Statement/PreparedStatement、ResultSet 分页拉取与类型映射，及标准 Wire/JDBC 兼容适配说明）。
  - `crates/flink-table-planner`、`crates/flink-table-runtime`、`crates/flink-table-api`（增强）：补齐复杂流式 Join（Regular Join、Interval Join、Temporal Join、异步 Lookup Join）算子与规划规则；实现外部 Catalog 插件机制与 Hive Metastore Catalog 适配器（Thrift/Mock 兼容）。
  - `crates/flink-datastream`、`crates/flink-libraries`、`crates/flink-streaming-runtime`、`crates/flink-cluster`（增强）：实现 DataStream V2 与 CEP `Pattern` 算子图到分布式 `JobGraph` 的编译器，支持多 TaskManager 并行分区、KeyBy Shuffle、跨节点 Watermark 对齐与故障恢复。
  - `crates/flink-runtime-web`（增强）：补齐完整前端资产（嵌入式 SPA，零外部运行时依赖）：作业 DAG 拓扑可视化、算子级反压监控、火焰图（FlameGraph）采样接口与展示、TaskManager/JobManager 日志查看与作业提交页。
  - `crates/flink-clients`（增强）：补齐完整 `flink run`（`-p` 并行度、`-s` Savepoint 恢复、`-d` Detached / Attached 日志流、通用 JobGraph/配置打包提交、`-D` 动态参数覆盖）。
  - `crates/flink-it`（测试）：分布式 SQL Join / DataStream V2 / CEP 集群端到端测试 + Web UI API/静态资源与 `flink run` 验收。
- **预估工作量与步骤拆分**（16–22 人天 / 5 线并行约 4–5 小时）：
  - **M10-Step1（复杂流式 Join + Hive Catalog + DS V2/CEP 分布式编译）**：`@RH网络与协议` 补齐 Planner 中 Join 规则与 Hive Catalog；`@RH存储引擎` 实现 Regular/Interval/Temporal/Lookup Join 运行时状态算子；`@RH共识与元数据` 完成 DataStream V2 & CEP → 分布式 `JobGraph` 编译器。
  - **M10-Step2（SQL Client / JDBC Driver 与完整 `flink run`）**：`@RH共识与元数据` 交付 `flink-sql-client` 与完整 `flink run`；`@RH网络与协议` 交付 `flink-sql-jdbc-driver`。
  - **M10-Step3（完整 Web UI 前端 + 端到端验收与文档）**：`@RH共识与元数据` 补齐 Web UI 后端接口（反压、火焰图、日志、提交）与嵌入式前端页面；`@RH测试与压测` 跑通 SQL Client → SQL Gateway → 多进程集群分布式 Join、DataStream V2/CEP 多节点并行故障恢复、Web UI 全接口与 `flink run` 验收；`@RH文档工程师` 更新 `docs/dev/table/`、`docs/dev/datastream-v2/`、`docs/ops/debugging/`、`docs/deployment/cli.md`。
- **验收门槛**：
  1. Regular / Interval / Temporal / Lookup 四类流式 Join 均通过回撤流语义与 Checkpoint 恢复验证；Hive Catalog 通过建表、查表与元数据持久化验证。
  2. `flink-sql-client` 与 `flink-sql-jdbc-driver` 能通过 `flink-sql-gateway` 提交并消费实时查询结果。
  3. DataStream V2 与 CEP 作业可在多进程集群（≥ 2 TaskManager）以 `parallelism >= 2` 运行并通过 SIGKILL 容错恢复。
  4. Web UI 完整渲染 DAG 拓扑、反压状态、火焰图数据、日志流与提交页；`flink run` 支持 `-p`/`-s`/`-d`/`-D` 全部核心参数。

---

## 4. 第三档：外围生态与可观测性（M11 – M12）

### M11：生产可观测性体系、完整 PyFlink 能力与原生 Java Hadoop YARN 直连专项

- **阶段目标**：补齐生产运维所需的全栈指标采集导出能力，将 `flink-python` 升级为完整 PyFlink 运行时，并正式落地 **Rust-Flink 直连原生 Java Apache Hadoop YARN 专项**（原生二进制 Protobuf-over-IPC、HTTPS/TLS、SASL/Kerberos 与 Delegation Token 全链路，兼容保留既有 HTTP/JSON 网关）。
- **前置依赖**：M8（`flink-yarn` 基线）、M9（运行时核心指标埋点）、M10（全量签收后立即启动，不打断 M10-Step3 收尾）。
- **涉及 crate / 模块清单**：
  - `crates/flink-metrics`（增强）：补齐 OpenTelemetry（OTLP HTTP/gRPC）Reporter、内置独立 Prometheus HTTP Exporter Server（`/metrics` 主动拉取端点）、JMX 兼容指标导出/桥接与 StatsD UDP Reporter；引入生产级高精度 Histogram（HDR / TDigest，支持 P50/P95/P99/P999 分位数与滑动窗口）。
  - `crates/flink-python`（增强）：补齐完整 PyFlink 能力——Python UDF / UDTF / UDAF 执行语义、基于 Arrow IPC 的向量化 Pandas UDF 批处理通道、Python DataStream / Table API 绑定契约、Worker 进程池复用与异常自愈、虚拟环境（venv/conda/requirements）依赖分发管理。
  - `crates/flink-yarn`（增强 · **原生 Java Hadoop YARN 直连专项**）：
    1. 实现原生 Hadoop 二进制 RPC（Protobuf over IPC，hrpc v9 帧头 + `RpcRequestHeaderProto` / `RequestHeaderProto` / `IpcConnectionContextProto`）客户端，直接支持 Java YARN 的 **AMRM（`ApplicationMasterProtocol`：`registerApplicationMaster` / `allocate` / `finishApplicationMaster`）** 容器申请与心跳，以及 **NodeManager（`ContainerManagementProtocol`：`startContainers` / `stopContainers` / `getContainerStatuses`）** 容器启停，并保留既有 HTTP/JSON 网关兼容（配置项/传输模式可切换）。
    2. RM REST v1 客户端补齐 **HTTPS/TLS** 支持（可配置自定义 CA 证书、主机名校验与可选 mTLS 客户端证书）。
    3. 补齐与原生 Java Hadoop YARN 兼容的 **SASL/Kerberos 认证（GSSAPI / DIGEST-MD5 / TOKEN，含 QOP `auth` / `auth-int` / `auth-conf` 协商）与 Delegation Token 链路**（`TokenProto` / `Credentials` 编解码、YARN/HDFS Token 注入 `ContainerLaunchContextProto` 与续期）。
  - `crates/flink-filesystems`（增强 · **WebHDFS HTTPS/TLS**）：WebHDFS 客户端补齐 HTTPS/TLS 支持（含重定向至 DataNode HTTPS 端点与自定义 CA/TLS 配置）及 Delegation Token 参数透传。
  - `crates/flink-it` + `tools/`（测试与实机冒烟）：多 Reporter 指标采集验证、Histogram 精度与开销基准、PyFlink 真实 Python3 进程 UDF/向量化端到端测试；**原生 Java YARN 协议级集成测试**（Protobuf-over-IPC AMRM/NM Mock、HTTPS/TLS RM & WebHDFS Mock、SASL/Kerberos 与 Delegation Token 握手校验）及 **真实 Java YARN 集群互通冒烟脚本**（`tools/yarn_native_interop_smoke.sh`）。
- **预估工作量与步骤拆分**（16–22 人天 / 多线并行约 4–5 小时，M10 签收后第一时间由 `@RH架构负责人` 锁定 M11 依赖与 trait 契约启动）：
  - **M11-Step1（可观测性 + YARN 原生 IPC 传输层与 HTTPS/TLS）**：
    - `@RH网络与协议`：交付 `flink-metrics`（OTLP / Prometheus HTTP Server / StatsD / JMX）以及 `flink-yarn` + `flink-filesystems` 的 **RM REST v1 / WebHDFS HTTPS/TLS 支持**与 **Hadoop hrpc v9 二进制 Protobuf-over-IPC 传输骨架**。
    - `@RH存储引擎`：交付 `flink-metrics` 生产级 HDR/TDigest Histogram，以及 `flink-yarn` 的 **`TokenProto` / `Credentials` Delegation Token 二进制编解码与 `ContainerLaunchContextProto` / `LocalResourceProto` 序列化适配**。
  - **M11-Step2（完整 PyFlink + YARN 原生 AMRM/NM 客户端与 SASL/Kerberos）**：
    - `@RH网络与协议`：交付 `flink-yarn` 原生 **AMRM（`ApplicationMasterProtocol`）与 NodeManager（`ContainerManagementProtocol`）Protobuf-over-IPC 客户端**、**SASL/Kerberos 认证与 Delegation Token 握手链路**（保留既有 HTTP/JSON 网关兼容），以及 `flink-python` Arrow 向量化通道。
    - `@RH共识与元数据`：交付 `flink-python` UDF/UDTF/UDAF 运行时、Worker 进程池自愈与依赖分发，并完成 `YarnResourceManagerDriver` 对原生 IPC 传输层的对接联调。
  - **M11-Step3（端到端验收、真实 YARN 互通冒烟脚本与文档）**：
    - `@RH测试与压测`：交付指标导出与 PyFlink 真实 Python3 端到端测试、**原生 Java Hadoop YARN 协议级集成测试**（AMRM/NM IPC + HTTPS/TLS + SASL/Kerberos & Delegation Token），以及 **`tools/yarn_native_interop_smoke.sh` 真实 YARN 集群互通冒烟脚本**。
    - `@RH文档工程师`：更新 `docs/ops/metrics.md`、新增 `docs/dev/python/overview.md`，并更新 `docs/deployment/resource-providers/yarn.md`（原生 IPC / HTTPS / Kerberos / Delegation Token 配置与真实集群互通指南）。
- **验收门槛**：
  1. Prometheus HTTP Server 可被真实 HTTP 客户端抓取到带标签的完整集群/作业指标；OTLP 与 StatsD/JMX Reporter 通过协议级接收端校验；Histogram 在 100 万样本下 P99 误差 < 1%。
  2. `flink-python` 在真实 `python3` 进程下跑通标量 UDF、UDTF、UDAF 与 Arrow 向量化批次执行，且 Worker 异常崩溃后能按策略重启恢复。
  3. `flink-yarn` 原生 Hadoop 二进制 RPC（Protobuf over IPC）客户端完整跑通 AMRM 注册/容器申请心跳/注销与 NM 容器启停/状态查询协议级集成测试，同时既有 HTTP/JSON 网关测试 100% 保持通过。
  4. RM REST v1 与 WebHDFS 客户端在 HTTPS/TLS（自定义 CA）下完成应用提交、查询与 staging 上传下载验证。
  5. SASL/Kerberos（GSSAPI / DIGEST-MD5 / TOKEN）认证握手与 Delegation Token 注入/传递链路通过协议级集成测试，且 `tools/yarn_native_interop_smoke.sh` 提供面向真实 Java Hadoop YARN 集群的可执行互通冒烟验证。

---

### M12：离线状态处理、可查询状态、外部资源与发行版打包

- **阶段目标**：补齐状态运维工具链、异构硬件资源调度与标准化发行版交付物，形成开箱即用的 Rust-Flink 2.0.0 完整发行体系。
- **前置依赖**：M10（完整运行时与 Savepoint 格式稳定）、M11（全套监控与生态就绪）。
- **涉及 crate / 模块清单**：
  - `crates/flink-state-processing-api`（**新增 crate**）：Savepoint / Checkpoint 离线读取、状态遍历、按 Operator UID 转换/清洗、状态迁移与重新写出（兼容 HashMap / RocksDB / ForSt / Spillable 快照格式）。
  - `crates/flink-queryable-state`（**新增 crate**）：TaskManager 侧 `KvStateServer` / `KvStateClientProxy` 与外部 `QueryableStateClient`，支持运行中作业按 Key 实时查询 `ValueState` / `MapState`。
  - `crates/flink-external-resources`（**新增 crate**）：外部异构资源（GPU / FPGA 等）Driver trait、资源发现/配额校验、与 TaskManager Slot 分配集成。
  - `crates/flink-dist`（**新增 crate / 打包脚本**）：生成标准发行目录（`bin/` 启停脚本、`conf/config.yaml`、`lib/`、`examples/`、版本元信息与 tarball 归档）。
  - `crates/flink-quickstart`（**新增 crate / 模板**）：Rust-Flink DataStream V2 / Table SQL 作业工程脚手架模板与示例。
  - `crates/flink-it`（测试）：Savepoint 离线修改后再恢复作业验收、Queryable State 实时点查测试、发行包解压启动冒烟测试。
- **预估工作量与步骤拆分**（12–15 人天 / 5 线并行约 3–3.5 小时）：
  - **M12-Step1（状态运维双件套）**：`@RH存储引擎` 交付 `flink-state-processing-api`；`@RH网络与协议` + `@RH共识与元数据` 交付 `flink-queryable-state`。
  - **M12-Step2（外部资源 + 发行版与脚手架）**：`@RH共识与元数据` 交付 `flink-external-resources`；`@RH架构负责人` + `@RH存储引擎` 交付 `flink-dist` 与 `flink-quickstart`。
  - **M12-Step3（发行版总验收与官方总文档封版）**：`@RH测试与压测` 跑通 Savepoint 离线改写→重拉作业、Queryable State 点查、外部资源模拟分配、发行版 tarball 干净环境启停冒烟；`@RH文档工程师` 完成全站文档目录、兼容矩阵与 Release Notes 封版。
- **验收门槛**：
  1. 对运行中作业触发 Savepoint 后，可通过 `flink-state-processing-api` 离线修改指定 Key 状态并重新写出，新作业从改写后的 Savepoint 恢复后读到更新值。
  2. `flink-queryable-state` 在作业运行期间支持外部客户端并发点查状态，延迟稳定且不破坏状态一致性。
  3. `flink-external-resources` 能按配置识别并向算子暴露外部资源句柄。
  4. `flink-dist` 生成的发行包可在干净目录解压后一键启动 Session 集群并运行 `flink-quickstart` 生成的示例作业。

---

## 4.5 第四档：生态完整性、示例演练与全链路测试门禁（M13）

### M13：官方示例演练、专项测试与架构门禁、文档自动生成及扩展生态连接器

**M13 已完成。** 在 M11 原生 YARN 协议支持和 M12 发行工具的基础上，工作区新增 9 个 crate，扩展了 `flink-connectors` 的 4 个模块。JVM/Scala 专属模块 `flink-annotations`、`flink-dist-scala`、`flink-tests-java17` 不在移植范围内。

#### M13-Step1 已完成（测试工具、架构门禁、文档生成与首批连接器）

- [x] [`flink-test-utils`](../crates/flink-test-utils/src/lib.rs) 提供 MiniCluster 测试环境、动态端口、可控时钟、临时目录和故障注入工具。
- [x] [`flink-architecture-tests`](../crates/flink-architecture-tests/src/lib.rs) 检查工作区七层依赖关系以及 crate、目录、模块和源文件命名。
- [x] [`flink-docs`](deployment/cli.md#flink-docs-文档生成与零漂移校验) 导出配置表、连接器与格式索引。`--verify-repo` 校验仓库参考页，`--check` 还会比对已生成的文件。
- [x] [Elasticsearch 7 / 8](connectors/table/overview.md#elasticsearch) 和 [MongoDB](connectors/table/overview.md#mongodb) 已接入 Source V2、Sink V2 和 SQL 动态表工厂，覆盖分区扫描、批量写入、重试与检查点恢复。

#### M13-Step2 已完成（Pulsar、CDC、示例与演练、文件系统和 YARN 专项测试）

- [x] [Pulsar](connectors/table/overview.md#pulsar) 表源和表汇支持多主题订阅、分区路由、订阅位点恢复和事务提交。
- [x] [MySQL 与 PostgreSQL CDC](connectors/table/overview.md#mysql-与-postgresql-cdc) 表源支持分块快照、Binlog 或 WAL 增量读取以及检查点位点恢复。
- [x] [`flink-examples`](../crates/flink-examples/src/lib.rs) 提供词频统计、窗口、点击计数、Join、CEP 欺诈检测和状态机示例。
- [x] [`flink-walkthroughs`](../crates/flink-walkthroughs/src/lib.rs) 提供实时欺诈检测、消费报表和流式 SQL 指标三项演练。
- [x] [`flink-fs-tests`](../crates/flink-fs-tests/src/lib.rs) 覆盖本地、内存、WebHDFS、S3 和 OSS 文件系统的一致性与远端 TLS 测试。
- [x] [`flink-yarn-tests`](../crates/flink-yarn-tests/src/lib.rs) 覆盖 AMRM/NM Protobuf-over-IPC、HTTPS/mTLS、SASL/Kerberos 和 Delegation Token。

#### M13-Step3 已完成（综合回归、端到端验收与文档封版）

- [x] [`flink-tests`](../crates/flink-tests/src/lib.rs) 完成状态恢复、集群故障转移、网络与 RPC、DataStream 与 Table SQL、事件时间与水位线的跨模块回归。
- [x] [`flink-end-to-end-tests`](../crates/flink-end-to-end-tests/src/lib.rs) 完成多作业与保存点恢复、发行版、Quickstart、SQL Client/JDBC、连接器与格式的端到端测试。
- [x] 完成 51 个 crate 的全仓测试、构建、格式、静态检查和架构门禁，结果已记入[里程碑汇总](#里程碑汇总)。
- [x] 完成 M13 文档封版，补齐[连接器配置表](connectors/table/overview.md#连接器选项)和[文档生成与校验命令](deployment/cli.md#flink-docs-文档生成与零漂移校验)，仓库参考页校验通过。
- [x] [项目首页](../README.md)、[文档首页](README.md)、[模块与接口参考](internals/crates-reference.md)、[兼容性矩阵](compatibility/flink-2.0-compatibility.md)和[发布说明](release-notes/changelog.md)已记录 M13 签收范围。

#### 验收结果

- [x] 官方示例可编译运行，三项入门演练通过[端到端断言](../crates/flink-walkthroughs/tests/walkthroughs_e2e.rs)。
- [x] 测试工具、文件系统、YARN、综合回归及端到端套件全部通过。架构与命名门禁覆盖全部 51 个 crate，0 违规。
- [x] [文档生成器测试](../crates/flink-docs/tests/docs_generator.rs)覆盖 Markdown 与 JSON 导出、`--check` 比对和漂移检测。`flink-docs --verify-repo` 结果为 0 drift。
- [x] [Elasticsearch](../crates/flink-connectors/src/elasticsearch/tests.rs)、[MongoDB](../crates/flink-connectors/src/mongodb/tests.rs)、[Pulsar](../crates/flink-connectors/src/pulsar/tests.rs) 和 [CDC](../crates/flink-connectors/src/cdc/tests.rs) 通过协议与检查点恢复测试。MongoDB、Pulsar 和 CDC 的协议测试使用模拟端点。

---

## 5. 四档缺口 100% 覆盖核对表

| 档位 | 缺口项 | 落位阶段 | 主要涉及 Crate |
| --- | --- | --- | --- |
| 第一档 | HDFS / S3 / OSS 远端文件系统 | M7-Step1 | `flink-filesystems` |
| 第一档 | Parquet / ORC / Avro / Protobuf 及 SQL 格式绑定 | M7-Step2 | `flink-formats`, `flink-table-common`, `flink-table-runtime` |
| 第一档 | Datagen 及 Kafka / HBase / JDBC 连接器（含分布式运行时与检查点协调） | M7-Step3 | `flink-connectors`, `flink-streaming-runtime`, `flink-runtime-control` |
| 第一档 | YARN / Kubernetes 真实集群协议客户端、通用 JobGraph 应用入口 | M8-Step1~3 | `flink-yarn`, `flink-kubernetes`, `flink-cluster`, `flink-container`, `flink-clients` |
| 第二档 | 批处理 Blocking / Hybrid Shuffle | M9-Step2 | `flink-network` |
| 第二档 | 网络压缩缓冲区 | M9-Step1 | `flink-network` |
| 第二档 | 持久化 Blob、主动心跳超时 | M9-Step1 | `flink-runtime-control`, `flink-rpc` |
| 第二档 | `ChannelStatePersister` / `ChannelStateWriter` | M9-Step2 | `flink-network`, `flink-streaming-runtime`, `flink-state` |
| 第二档 | 真实 C++ RocksDB 选项或演进评估、`flink-statebackend-heap-spillable` | M9-Step3 | `flink-state-rocksdb`, `flink-state-forst`, `flink-statebackend-heap-spillable` |
| 第二档 | `flink-sql-client`、`flink-sql-jdbc-driver` | M10-Step2 | `flink-sql-client`, `flink-sql-jdbc-driver`, `flink-sql-gateway` |
| 第二档 | 复杂流式 Join / Temporal Join / Lookup Join、外部 Catalog（Hive） | M10-Step1 | `flink-table-planner`, `flink-table-runtime`, `flink-table-api` |
| 第二档 | DataStream V2 与 CEP 编译接入分布式多进程集群运行 | M10-Step1 | `flink-datastream`, `flink-libraries`, `flink-streaming-runtime`, `flink-cluster` |
| 第二档 | Web UI 完整前端（DAG / 反压 / 火焰图 / 日志 / 提交页）及完整 `flink run` | M10-Step2~3 | `flink-runtime-web`, `flink-clients` |
| 第三档 | `flink-metrics`（OpenTelemetry / Prometheus HTTP Server / JMX / StatsD / 生产级 Histogram） | M11-Step1 | `flink-metrics` |
| 第三档 | `flink-python` 完整 PyFlink 能力 | M11-Step2 | `flink-python` |
| 第一档增强（新增） | 原生 Java Hadoop YARN 二进制 RPC（Protobuf over IPC：AMRM + NM）并兼容既有 HTTP/JSON 网关 | M11-Step1~2 | `flink-yarn` |
| 第一档增强（新增） | YARN RM REST v1 与 WebHDFS 客户端 HTTPS/TLS 支持 | M11-Step1 | `flink-yarn`, `flink-filesystems` |
| 第一档增强（新增） | 原生 Java Hadoop YARN SASL/Kerberos 认证与 Delegation Token 链路 + 协议级测试与真实集群冒烟脚本 | M11-Step1~3 | `flink-yarn`, `flink-filesystems`, `flink-it`, `tools/` |
| 第三档 | `flink-state-processing-api`（Savepoint 离线读写） | M12-Step1 | `flink-state-processing-api` |
| 第三档 | `flink-queryable-state` | M12-Step1 | `flink-queryable-state` |
| 第三档 | `flink-external-resources` | M12-Step2 | `flink-external-resources` |
| 第三档 | `flink-dist` / `flink-quickstart` | M12-Step2 | `flink-dist`, `flink-quickstart` |
| 第四档（已完成） | 官方示例与新手端到端演练 | M13-Step2 | `flink-examples`, `flink-walkthroughs` |
| 第四档（已完成） | 通用测试脚手架、架构门禁与 FS/YARN/综合/E2E 专项测试套件 | M13-Step1~3 | `flink-test-utils`, `flink-architecture-tests`, `flink-fs-tests`, `flink-yarn-tests`, `flink-tests`, `flink-end-to-end-tests` |
| 第四档（已完成） | 配置项与 Connector/Format 文档自动生成及漂移校验工具 | M13-Step1、Step3 | `flink-docs` |
| 第四档（已完成） | 扩展外部生态连接器：Elasticsearch / Pulsar / MongoDB / CDC（MySQL/PostgreSQL） | M13-Step1~2 | `flink-connectors` |

---

## 6. 关键架构风险与待拍板决策点

1. **RocksDB C++ FFI vs 纯 Rust ForSt 路线（M9-Step3）**：引入 C++ `librocksdb` 会显著增加交叉编译与静态发行包（`flink-dist`）复杂度；建议默认以 `ForSt`（纯 Rust 异步状态引擎）作为主推默认后端，真实 C++ RocksDB 作为可选 Cargo feature（`rocksdb-native`）提供并在 M9-Step3 通过 ADR 量化取舍。
2. **外部真实环境依赖（M7 / M8 / M10）**：Kafka、HBase、Hive Metastore、真实 Hadoop YARN（含 Kerberos）与 Kubernetes 集群在 CI 中建议采用“协议级 Mock + 容器化/实机可选 smoke 脚本”双轨验收，确保离线共享电脑也能 100% 跑通门禁。
3. **Web UI 前端打包策略（M10-Step3）**：建议将构建后的静态前端资源直接内嵌进 `flink-runtime-web` 二进制，保证 `flink-jobmanager` 单文件即可提供完整 Web UI，无需额外部署 Nginx/Node 运行时。
4. **原生 Java Hadoop YARN 直连兼容策略（M11 专项）**：`flink-yarn` 通过可切换的传输层（`native-ipc` 原生 hrpc v9 Protobuf-over-IPC 与既有 `http-gateway` 并存）实现零破坏演进；CI 门禁内用协议级 Mock Server 校验 hrpc 帧格式、TLS 与 SASL/Kerberos/Delegation Token 握手，同时提供 `tools/yarn_native_interop_smoke.sh` 供真实 Java Hadoop YARN 集群实测。

---

## 7. 目录结构与源文件名对齐 Apache Flink 2.0.0 规范（长期约束）

自 M7 起，所有后续阶段的开发与重构均须严格执行以下目录与命名对齐规范（基准源码：`/workspace/flink` tag `release-2.0.0`）：

1. **新代码严格遵守**：
   - 新增 crate 与新增模块须对照 Apache Flink 2.0.0 对应模块的 Java 包路径建立 Rust 子目录（例如 `org.apache.flink.runtime.checkpoint.CheckpointCoordinator` → `crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs`）。
   - 核心 Java 类/接口文件按 `snake_case` 一一映射为同名 `.rs` 文件，避免把多个核心类堆叠在单一巨型文件中。
2. **存量 crate 渐进拆文件 + `pub use` 兼容导出**：
   - 在 M7–M12 触达存量 crate 时，顺手将早期聚合文件按原版 Java 包结构与类文件名拆分，并在原模块入口通过 `pub use` 保持对外路径兼容，确保下游 crate 与集成测试零破坏。
3. **团队分工补充**：
   - 新增专职角色 **RH SQL与Table**（承接 M10 `flink-table-*`、`flink-sql-client`、`flink-sql-jdbc-driver`、复杂流式 Join 与 Hive Catalog）与 **RH连接器与格式**（承接 M7 Parquet/ORC/Avro/Protobuf 格式、Datagen/Kafka/HBase/JDBC 连接器及协同远端 FS），团队并行能力由 5 线扩展至 **7 线**。
