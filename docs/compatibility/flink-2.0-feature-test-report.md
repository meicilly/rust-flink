# Apache Flink 2.0.0 与 Rust-Flink 功能对照测试报告

## 1. 报告头与执行摘要

> **[M13 全仓正式签收](../release-notes/changelog.md#m132026-12-28-正式签收)（2026-12-28）**　[工作区](../README.md#工作区矩阵51-个-crate)共 **51 个 crate**，`crates/` 下有 **926 个 `.rs` 文件、225,256 LOC**。[全工作区门禁](#m13-全工作区门禁汇总)共 **203 个测试套件**，**1,728/1,728 passed**（0 failed，0 ignored）。
>
> 相比 [M12](#m12-全工作区门禁汇总)，新增 40 个测试套件、268 项测试。其中[9 个新 crate](#m13-新增-crate-测试覆盖)覆盖 209 项，[4 类扩展连接器](#m13-扩展连接器测试覆盖)覆盖 59 项，均已计入全仓总数。

### M13 全工作区门禁汇总

| 签收检查 | M13 实测结果 |
| --- | --- |
| [工作区规模](../README.md#工作区矩阵51-个-crate) | 51 个 crate，`crates/` 下共 926 个 `.rs` 文件、225,256 LOC |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 工作区二进制全部构建通过 |
| `cargo test --workspace -- --test-threads=4` | 203 个测试套件，**1,728/1,728 passed**（0 failed，0 ignored） |
| [`flink-architecture-tests`](../../crates/flink-architecture-tests/tests/architecture_gate.rs) | 51 个 crate 的七层依赖与 `snake_case` 命名门禁 **0 违规** |
| [`flink-docs --verify-repo`](../deployment/cli.md#flink-docs-文档生成与零漂移校验) | [只读检查](../../crates/flink-docs/src/drift/repository.rs) 3 个参考页和 4 个源码文件中的配置键，**0 drift** |

### M13 新增 crate 测试覆盖

套件数按测试目标统计，包含用例数为零的目标。下表把通过数拆分为单元、集成和文档测试。各模块的运行条件见 [M13 兼容性矩阵](flink-2.0-compatibility.md#m13-新增-crate)。

| 新增 crate | 套件 | 单元 / 集成 / 文档 | 通过 | 覆盖范围与测试入口 |
| --- | ---: | ---: | ---: | --- |
| `flink-test-utils` | 2 | 23 / 0 / 0 | 23/23 | 验证手动时钟并发推进、同步闩锁、端口租约、临时目录清理、[按种子重放故障](../../crates/flink-test-utils/src/fault_injection.rs)和[集群回调出错后的资源回收](../../crates/flink-test-utils/src/mini_cluster.rs)。 |
| `flink-architecture-tests` | 3 | 4 / 10 / 0 | 14/14 | [工作区门禁与反例](../../crates/flink-architecture-tests/tests/architecture_gate.rs)核对 L0 至 L6 成员数，验证能发现遗漏成员、反向依赖、循环依赖、基础测试模块越层依赖、非法文件名和残留 JVM 源文件。 |
| `flink-docs` | 4 | 6 / 9 / 2 | 17/17 | [生成器和 CLI 测试](../../crates/flink-docs/tests/docs_generator.rs)比对重复生成的 Markdown 与 JSON，核对工厂角色、配置默认值和源码键，验证修改、删除文件或写入错误绑定时能检出漂移。 |
| `flink-examples` | 2 | 17 / 0 / 1 | 18/18 | [六个示例](../internals/crates-reference.md#flink-examples)核对批流词频、窗口边界、乱序点击、双流到达顺序、CEP 匹配和状态机告警。 |
| `flink-walkthroughs` | 4 | 1 / 14 / 3 | 18/18 | [演练测试](../../crates/flink-walkthroughs/tests/walkthroughs_e2e.rs)验证告警阈值与定时器到期、跨小时汇总、分钟窗口的迟到计数、SQL 物理计划和空输入结果。 |
| `flink-fs-tests` | 5 | 0 / 46 / 0 | 46/46 | [本地与内存文件系统](../../crates/flink-fs-tests/tests/local_and_memory_fs_suite.rs) 12 项，[WebHDFS、S3、OSS 模拟服务](../../crates/flink-fs-tests/tests/remote_fs_conformance_suite.rs) 25 项，[TLS](../../crates/flink-fs-tests/tests/remote_fs_tls_suite.rs) 9 项。覆盖并发写入、重命名失败、传输中断、重试与证书校验。 |
| `flink-yarn-tests` | 6 | 0 / 24 / 0 | 24/24 | [AMRM/NM IPC](../../crates/flink-yarn-tests/tests/amrm_nm_ipc.rs) 7 项、[委派令牌](../../crates/flink-yarn-tests/tests/delegation_token.rs) 6 项、[HTTPS 与双向 TLS](../../crates/flink-yarn-tests/tests/https_mtls.rs) 5 项、[SASL、Kerberos 与保护级别](../../crates/flink-yarn-tests/tests/sasl_kerberos_qop.rs) 6 项，均使用本机回环对端。 |
| `flink-tests` | 7 | 0 / 33 / 0 | 33/33 | [检查点恢复与跨后端迁移](../../crates/flink-tests/tests/checkpoint_savepoint_recovery.rs) 8 项、[集群故障转移](../../crates/flink-tests/tests/cluster_failover.rs) 4 项、[DataStream 与 Table/SQL 结果核对](../../crates/flink-tests/tests/datastream_table_sql.rs) 5 项、[网络与 RPC](../../crates/flink-tests/tests/network_rpc.rs) 10 项、[水位线与事件时间](../../crates/flink-tests/tests/watermark_event_time.rs) 6 项。 |
| `flink-end-to-end-tests` | 7 | 0 / 16 / 0 | 16/16 | [多作业及保存点恢复](../../crates/flink-end-to-end-tests/tests/multi_job_savepoint_e2e.rs)、[SQL 客户端与 JDBC 会话](../../crates/flink-end-to-end-tests/tests/sql_gateway_client_jdbc_e2e.rs)、[发行包与启动脚本](../../crates/flink-end-to-end-tests/tests/distribution_e2e.rs)、[脚手架生成与覆盖保护](../../crates/flink-end-to-end-tests/tests/quickstart_e2e.rs)各 3 项，[文件读写与 Kafka 测试 broker 的事务恢复](../../crates/flink-end-to-end-tests/tests/connectors_formats_e2e.rs) 4 项。 |
| **9 个新增 crate 合计** | **40** | **51 / 152 / 6** | **209/209** | 另有 59 项扩展连接器测试归入原有的 `flink-connectors` 测试套件。 |

### 历史基线与采集环境

第 1.1 节保留原报告与 Java Flink 2.0.0 的对照记录。下表和第 1.2 节保留 M10 签收结果，覆盖 37 个 crate、141 个测试套件，**1,180/1,180 通过**（0 失败、0 忽略），共 **161,931 LOC**。

| M10 签收检查 | 结果 |
| --- | --- |
| `cargo test --workspace` | 1,180 项通过，含 13 项文档测试。共 141 个测试套件。 |
| `cargo fmt --all -- --check` | 0 差异 |
| `cargo clippy --workspace --all-targets -- -D warnings` | 0 警告 |
| `cargo build --workspace --bins` | 工作区二进制文件全部构建通过 |

**原报告采集环境（M6-Step2）**

| 项目 | 内容 |
| --- | --- |
| 原报告生成时间 | 2026-12-27 07:22 PST（UTC-8） |
| 源码快照时间 | 2026-12-27 07:16:32 PST（UTC-8），从 `/workspace/rust-flink` 复制到 `/tmp/flink-report-src2` 后测试；截至 07:21 PST，`crates/` 与该快照一致 |
| 基线版本 | Apache Flink `release-2.0.0`，commit `cc017da9ae12ea58d473d730a84d39440ef928a3`（`/workspace/flink`） |
| 历史快照的被测对象 | `/workspace/rust-flink` 在 M6-Step2 时的 34 个 crate，含 `flink-sql-gateway`、`flink-python`、`flink-models` |
| 工具链 | rustc 1.85.1；Java 对照使用仓库内置 JDK 17 与官方 Flink 2.0.0 发行包（`tools/flink-2.0.0`，`bin/flink --version` 输出 `Version: 2.0.0, Commit ID: cc017da`） |
| 历史测试命令 | `cargo test --workspace --no-fail-fast --target-dir /tmp/flink-report-target-fresh`（全新 target 目录，避免复用旧产物） |
| **历史快照实测用例** | **715 通过 / 0 失败 / 0 忽略**（109 个测试目标，含 10 个文档测试；退出码 0） |
| 独立示例工作区 | `examples/`（`wordcount_local`、`keyed_state_savepoint`）`cargo test` 为 0 个用例，不计入上表 |

> **历史采集说明**　第一次在 `/tmp/flink-report-target` 运行时得到 712 通过。原因是快照用 `tar` 保留了原文件修改时间，Cargo 误判 `flink-python` 未变更而复用了旧测试二进制。改用全新 target 目录重新构建后为 715 通过，差额 3 项正是 M6-Step2 在 07:12:39 PST 新增到 `crates/flink-python/src/tests/runner.rs` 的 3 个用例。第 1.2 节的历史列保留全新目录采集的 715 项结果。

### 1.1 与真实 Java Flink 2.0.0 的对照覆盖范围与局限

原报告采集时执行了两个 Java 对照脚本，并检查了源码中的 KeyGroup 固定向量。

| 对照点 | 方式 | 历史实测结果 | 覆盖范围 |
| --- | --- | --- | --- |
| WordCount 黄金对照（Oracle） | `bash tools/run_flink2_oracle.sh`：真实运行官方 Flink 2.0.0 `examples/streaming/WordCount.jar` 的 BATCH 与 STREAMING 两种模式，输出与 `tools/wordcount_golden_expected.tsv` 比对 | 退出码 0；`BATCH WordCount matches the M1 golden counts.`、`STREAMING WordCount matches the M1 golden counts.` | Rust 侧 `flink-it/tests/m1_golden.rs::wordcount_matches_streaming_updates_and_batch_totals` 通过 `flink-it/src/golden.rs` 的 `include_str!` 读取同一份输入 `tools/wordcount_golden_input.txt` 和同一份期望 `tools/wordcount_golden_expected.tsv`，属于**共用黄金文件的间接对照**，不是同一进程内双跑 |
| KeyGroup 固定向量 | `flink-core/src/key_group.rs::key_group::tests::java_reference_vectors`，源码注释为 `Generated with release-2.0.0 cc017da9, maxParallelism=128, parallelism=3.` | 通过 | 11 个整数键的 `murmur_hash`、键组、所属子任务，字符串键 `"Flink🌊"`，以及 3 个子任务的键组区间 |
| M3 性能基准 | `bash tools/run_m3_benchmark.sh`：同一份 50,000 行输入分别跑 Rust HashMap、Rust RocksDB embedded 和 Java Flink 2.0.0 WordCount | 退出码 0；脚本输出 `三组结果逐词一致，共 18 个不同词，400,000 词次`，三组校验和均为 400,000 | 只比对 WordCount 结果一致性并记录耗时与 Peak RSS；脚本注明 Java 侧耗时含 CLI、JVM、MiniCluster 启停，不能直接推算引擎加速比。`flink-it/tests/m3_bench_smoke.rs::wordcount_matches_oracle_and_handles_partial_batches` 中的 “oracle” 指同一黄金期望文件，测试本身不启动 Java |

**对照范围的限制**

1. 真实运行过 Java Flink 2.0.0 的只有上面的 WordCount Oracle 和 M3 基准；KeyGroup 是从 Java 2.0.0 生成后固化在源码里的向量。
2. `flink-network/src/tests/codec.rs` 的 `stream_elements_match_flink_big_endian_wire_samples`、`barriers_match_flink_layout_and_priority_flags`，以及 `flink-metrics` 的 `histograms_use_flink_summary_quantiles_and_count`，名称中带 “flink”，但源码中没有注明样例由 Java 生成，本报告按 **仅 Rust 自测** 标注。
3. 分布式 RPC、网络 Shuffle、检查点/Savepoint 文件格式、状态后端快照、SQL、连接器、REST、部署等均**没有**与 Java Flink 2.0.0 双跑对照，全部是 Rust 自测（含多进程黑盒与故障注入）。
4. 元数据与文件格式层面，兼容性文档已说明 Rust 版 Checkpoint/Savepoint 元数据为自有格式，不能直接读取 Java 的状态文件；TCP RPC 为自有字节协议。

### 1.2 各 crate 实测用例数（M10 签收基线）

按 M10 签收日志 `/tmp/m10_full_gate_test_clean2.log` 中的测试目标归类。`src/` 下的单元测试、`tests/` 下的集成测试和文档测试分别统计，所有 crate 的失败数和忽略数均为 0。套件数包含 0 项用例的测试目标。最后一列保留 M6-Step2 历史快照，“—”表示该 crate 当时尚未加入工作区。

| crate | M10 套件数 | 单元测试 | 集成测试 | 文档测试 | M10 通过 | M6-Step2 通过（历史） |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `flink-clients` | 4 | 22 | 8 | 0 | 30 | 8 |
| `flink-cluster` | 6 | 15 | 2 | 0 | 17 | 5 |
| `flink-connectors` | 2 | 44 | 0 | 2 | 46 | 22 |
| `flink-container` | 4 | 16 | 1 | 0 | 17 | 13 |
| `flink-core` | 2 | 8 | 0 | 0 | 8 | 8 |
| `flink-datastream` | 2 | 24 | 0 | 2 | 26 | 15 |
| `flink-dstl` | 3 | 2 | 19 | 0 | 21 | 21 |
| `flink-filesystems` | 2 | 32 | 0 | 1 | 33 | 15 |
| `flink-formats` | 2 | 34 | 0 | 1 | 35 | 22 |
| `flink-it` | 25 | 2 | 88 | 0 | 90 | 48 |
| `flink-kubernetes` | 2 | 53 | 0 | 0 | 53 | 31 |
| `flink-libraries` | 2 | 23 | 0 | 2 | 25 | 15 |
| `flink-metrics` | 2 | 11 | 0 | 0 | 11 | 11 |
| `flink-models` | 4 | 17 | 19 | 1 | 37 | 37 |
| `flink-network` | 2 | 73 | 0 | 0 | 73 | 53 |
| `flink-python` | 2 | 42 | 0 | 1 | 43 | 43 |
| `flink-rpc` | 2 | 25 | 0 | 0 | 25 | 25 |
| `flink-runtime-control` | 2 | 73 | 0 | 0 | 73 | 30 |
| `flink-runtime-web` | 2 | 20 | 0 | 0 | 20 | 5 |
| `flink-sql-client` | 6 | 6 | 13 | 0 | 19 | — |
| `flink-sql-gateway` | 3 | 14 | 5 | 1 | 20 | 17 |
| `flink-sql-jdbc-driver` | 3 | 10 | 7 | 0 | 17 | — |
| `flink-state` | 7 | 5 | 42 | 0 | 47 | 39 |
| `flink-state-forst` | 4 | 8 | 27 | 0 | 35 | 26 |
| `flink-state-rocksdb` | 3 | 6 | 25 | 0 | 31 | 22 |
| `flink-statebackend-changelog` | 4 | 2 | 20 | 0 | 22 | 22 |
| `flink-statebackend-heap-spillable` | 3 | 4 | 7 | 0 | 11 | — |
| `flink-streaming-runtime` | 2 | 51 | 0 | 0 | 51 | 38 |
| `flink-table-api` | 7 | 11 | 22 | 1 | 34 | 12 |
| `flink-table-common` | 3 | 1 | 9 | 0 | 10 | 0 |
| `flink-table-planner` | 3 | 34 | 16 | 0 | 50 | 26 |
| `flink-table-runtime` | 8 | 44 | 36 | 0 | 80 | 42 |
| `flink-yarn` | 5 | 32 | 34 | 1 | 67 | 41 |
| `rh-common-config` | 2 | 1 | 0 | 0 | 1 | 1 |
| `rh-common-error` | 2 | 0 | 0 | 0 | 0 | 0 |
| `rh-common-fs` | 2 | 2 | 0 | 0 | 2 | 2 |
| `rh-common-telemetry` | 2 | 0 | 0 | 0 | 0 | 0 |
| **合计** | **141** | **767** | **400** | **13** | **1,180** | **715** |

`rh-common-error` 和 `rh-common-telemetry` 仍由依赖它们的 crate 间接覆盖。`flink-table-common` 已有独立的单元测试和[工厂契约测试](../../crates/flink-table-common/tests/factory_util_tests.rs)。

M10 签收时，`flink-it` 的 90 项用例单独统计，不重复计入第 2 节各分组的 crate 小计。其中 [M10 端到端测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) **6/6 通过**，覆盖四类 Join、HiveCatalog、两个客户端访问同一个 SQL Gateway、DataStream V2 与 CEP 多进程恢复、`flink run` 和 Web UI。各用例的验证范围见 [`flink-it` 模块参考](../internals/crates-reference.md#flink-it)。

### 1.3 M12 分项复核

Step1 和 Step2 按新增 crate 记录单元测试、集成测试与文档测试。Step3 的用例归入 `flink-it`，不重复计入各模块的通过数。功能边界见 [M12 兼容性矩阵](flink-2.0-compatibility.md#m12-状态处理外部资源与发行工具)。

#### Step1 与 Step2 单 crate 架构复核

| 阶段 | 新增 crate | 实测结果 | 测试构成与验证范围 |
| --- | --- | ---: | --- |
| Step1 | `flink-state-processing-api` | **24/24 passed** | 3 项单元测试、5 项 [`bootstrap`](../../crates/flink-state-processing-api/tests/bootstrap.rs)、6 项 [`rewrite`](../../crates/flink-state-processing-api/tests/rewrite.rs)、9 项 [`savepoints`](../../crates/flink-state-processing-api/tests/savepoints.rs)、1 项文档测试。覆盖状态初始化、保存点读写，以及 HashMap、Spillable、内嵌 RocksDB 和 ForSt 的改写与恢复。 |
| Step1 | `flink-queryable-state` | **44/44 passed** | 44 项单元测试。`QueryableStateClient` 经 `KvStateClientProxyImpl` 访问 `KvStateServerImpl`，通过真实 Tokio TCP [并发点查 `ValueState` 和 `MapState`](../../crates/flink-queryable-state/src/client/proxy/tests.rs)。[共享线协议测试](../../crates/flink-queryable-state/src/network/messages/tests.rs)核对两段连接的帧格式、请求 ID 与异常编码，另有[只读视图解码](../../crates/flink-queryable-state/src/client/state/tests.rs)和[注册表与端口释放测试](../../crates/flink-queryable-state/src/server/tests.rs)。 |
| Step2 | `flink-external-resources` | **20/20 passed** | 19 项单元测试、1 项文档测试。验证 [GPU 发现与标识去重](../../crates/flink-external-resources/src/externalresource/gpu/gpu_driver.rs)、[Slot 配额校验、并发分配、句柄暴露与释放](../../crates/flink-external-resources/src/runtime/externalresource/external_resource_utils.rs)。 |
| Step2 | `flink-dist` | **23/23 passed** | 4 项单元测试、18 项[集成测试](../../crates/flink-dist/tests/dist_packaging.rs)、1 项文档测试。核对发行版目录，对 `bin/` 下 7 个脚本逐个执行 `bash -n`。验证 `.tar.gz` 打包与解压，按清单逐文件核对大小和 CRC-32，并检测文件缺失、截断及等长损坏。 |
| Step2 | `flink-quickstart` | **18/18 passed** | 8 项单元测试、9 项[集成测试](../../crates/flink-quickstart/tests/generation.rs)、1 项文档测试。核对 `DataStreamV2` 与 `TableSql` 的预览和生成结果、版本与路径依赖，以及非空目录保护和显式覆盖行为。 |

#### Step3 端到端验收

`flink-it` 的 [`m12_state_queryable_external_and_dist_e2e.rs`](../../crates/flink-it/tests/m12_state_queryable_external_and_dist_e2e.rs) 实测 **5/5 passed**。下表列出每个用例及其验证范围。

| M12 端到端用例 | 已验证的行为 |
| --- | --- |
| `savepoint_offline_rewrite_and_restore_across_backends_e2e` | 分别[离线改写 Savepoint](../libs/state_processor_api.md) 中 HashMap 和内嵌 RocksDB 算子的状态。删除源目录后，两份改写结果均可分别恢复到两种后端。键 1 的值、列表和映射已更新，键 3 已删除，键 2 和另一算子的同名键保持原值。 |
| `queryable_state_real_tcp_concurrent_lookup_and_shutdown_e2e` | 8 个客户端经本机 TCP 代理[并发点查](../ops/state/queryable_state.md#并发查询与停服) `ValueState` 和 `MapState`。缺失键和未知作业的响应均匹配请求 ID，出错后可复用连接。停服后可重新绑定代理和服务端端口。 |
| `external_resources_gpu_discovery_quota_and_slot_exposure_e2e` | 驱动从测试脚本或预设输出中识别出两个不同的模拟 GPU 标识。ResourceManager 分配两个 Slot，[超额申请](../deployment/advanced/external_resources.md#超额申请与释放)失败且剩余配额不变。算子只能读取本次分配的句柄，释放并重新分配后旧提供者无法查询。 |
| `distribution_archive_and_session_cluster_e2e` | 在 Unix 上用 [`flink-dist`](../try-flink/local_installation.md#发行版打包与本地启停flink-dist) 打包、解压并校验 `.tar.gz`，通过 `FLINK_BIN_DIR` 指定预编译程序，用包内脚本启停 Session 集群。通过 REST 确认 1 个 TaskManager 已注册、1 个 Slot 可用。停机后 PID 文件已移除，进程组已退出，两个 RPC 端口与 REST 端口均可重新绑定。 |
| `quickstart_datastream_v2_and_table_sql_e2e` | 用 [`flink-quickstart` 脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)分别生成 `DataStreamV2` 和 `TableSql` 工程。每个工程的 4 个文件均与预览逐一匹配，并核对了依赖、作业入口、配置和 README。用例未编译或运行生成的工程。 |

#### M12 全工作区门禁汇总

[M12 工作区](../README.md#工作区矩阵42-个-crate)于 **2026-12-28 03:36 PST 正式签收**。下表保留 M12 与 M11 各自签收时的工作区规模、测试结果和 `crates/` 下的 Rust 源码行数。

| 签收基线 | crate 数 | 测试套件数 | 通过 / 总数 | 失败 | 忽略 | Rust 源码 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| **M12 正式签收** | **42** | **163** | **1,460/1,460** | **0** | **0** | **193,518 LOC** |
| [M11 历史基线](../release-notes/changelog.md#m11-全阶段正式签收) | 37 | 147 | 1,326/1,326 | 0 | 0 | 181,666 LOC |

### 1.4 表格列说明

- **Rust 实现状态**按功能项划分。“已实现”指 Rust 已提供该行所列范围内的功能。“部分实现”表示仍有明确的功能或集成限制。“未实现”表示没有对应实现。
- **测试结果**按 crate 或测试文件统计。第 2 节分组小计和未标明后续里程碑的行沿用 M10 签收记录。M11 交付范围见 [M11 兼容性矩阵](flink-2.0-compatibility.md#m11-指标报告原生-yarn-直连webhdfs-https-与-pyflink-运行时)。后续分项见 [M12 复核](#13-m12-分项复核)、[M13 新增 crate](#m13-新增-crate-测试覆盖)和 [M13 扩展连接器](#m13-扩展连接器测试覆盖)。
- **Java 对照校验**中的“是”表示真实运行 Java 2.0.0 或使用 Java 生成的固定向量。“否”表示仅有 Rust 自测。“无”表示缺少可对照的实现或测试。
- 测试用例按 `测试文件或模块::函数名` 标识，后续补充的用例附源码链接。文件路径中的 `flink-*` 或 `rh-common-*` 从 `crates/` 起算。

## 2. 按功能模块分组的一一对照表

### 2.1 核心基础与配置（`flink-core` / `flink-core-api` / `rh-common-*`）

M10 签收时，`rh-common-error` 0、`rh-common-config` 1、`rh-common-telemetry` 0、`rh-common-fs` 2、`flink-core` 8，共 11 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-core` 键组分配（`KeyGroupRangeAssignment`、`MathUtils.murmurHash`） | 已实现 | `flink-core` 8/8：`key_group::tests::java_reference_vectors`、`key_group::tests::layout_covers_each_group_exactly_once`、`key_group::tests::parallelism_bounds_and_intersections` | 通过 | 是：`java_reference_vectors` 使用 release-2.0.0 `cc017da9` 生成的固定向量 | 向量只覆盖 maxParallelism=128、parallelism=3 一组参数；缺其他最大并行度下的 Java 向量 |
| `flink-core` 类型序列化（`typeutils`：Int/Long/Bytes/String） | 已实现 | `flink-core`：`serialization::tests::flink_encodings_are_composable`、`serialization::tests::null_empty_and_malformed` | 通过 | 否：仅 Rust 自测 | 缺 Java `TypeSerializer` 输出字节的对照向量；未覆盖 POJO、Tuple、Row 等复合序列化器 |
| `flink-core` 内存段与缓冲区（`core/memory`） | 已实现 | `flink-core`：`memory::tests::mutation_requires_exclusive_ownership`、`memory::tests::last_nested_view_returns_original_allocation_once` | 通过 | 否：仅 Rust 自测 | — |
| `flink-core` 标识符（JobID、OperatorID 等 `AbstractID`） | 已实现 | `flink-core`：`ids::tests::abstract_id_word_order_and_resource_identity` | 通过 | 否：仅 Rust 自测 | — |
| `flink-core` 配置（`configuration.Configuration`） | 部分实现 | `rh-common-config` 1/1：`tests::nested_settings_and_invalid_values` | 通过 | 否：仅 Rust 自测 | 只支持 TOML 加载与点分键读取，未覆盖 Flink 完整配置项、`flink-conf.yaml` 解析和命令行覆盖；缺配置项全集对照测试 |
| `flink-core` 本地文件系统（`core/fs`、`core/fs/local`） | 已实现 | `rh-common-fs` 2/2：`tests::atomic_replace_and_abort`、`tests::remote_uri_is_not_a_local_path` | 通过 | 否：仅 Rust 自测 | 远端 URI 只做拒绝判断，远端实现见 2.7 |
| `flink-core-api` / `flink-core` 状态描述符（V1、V2 状态、TTL 声明） | 部分实现 | `flink-core` 无独立 TTL 用例；由 `flink-state/tests/backends.rs::all_five_states_freeze_to_disk_and_restore` 等间接覆盖 | 通过（间接） | 否：仅 Rust 自测 | 描述符可记录 TTL，但后端未按 TTL 自动清理；缺状态 TTL 过期清理测试（Java 有 `flink-stream-state-ttl-test` 端到端测试） |
| `flink-core` 统一错误类型 | 已实现 | `rh-common-error` 0 个用例 | 无独立测试 | 无 | crate 自身无单元测试，缺错误码与错误来源链的直接测试 |
| `flink-annotations`（注解） | 未实现 | 无对应 crate | 未实现 | 无 | Rust 无 Java 注解机制，属语言差异；无需单独补测试 |

### 2.2 分布式 RPC、网络与 Shuffle（`flink-rpc` / `flink-network` / `flink-runtime-control`）

M10 签收时，`flink-rpc` 25、`flink-network` 73，共 98 项通过，0 失败。心跳和 Blob 的测试还涉及 `flink-runtime-control`，该 crate 的用例数列在第 2.4 节。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-rpc-core` 本地 RPC、主线程执行器、fencing | 已实现 | `flink-rpc` 25/25：`tests::service::fenced_interface_rejects_missing_and_stale_tokens_across_restarts`、`tests::executor::callbacks_are_fifo_on_one_thread_and_context_does_not_leak`、`tests::executor::full_mailbox_backpressures_calls_and_close_drains_accepted_messages` | 通过 | 否：仅 Rust 自测 | — |
| `flink-rpc-akka` 远程 RPC 传输 | 部分实现 | `flink-rpc`：`tests::tcp::loopback_multiplexes_calls_and_propagates_remote_errors`、`tests::tcp::handshake_and_each_call_check_the_current_token_before_enqueueing`；`flink-it/tests/m2_rpc_and_checkpoint_store.rs::tcp_rpc_multiplexes_calls_and_propagates_errors_and_faults`、`tcp_fencing_checks_handshakes_and_open_gateways_on_leader_change` | 通过 | 否：仅 Rust 自测 | 采用自有字节协议，未提供 Java RPC（Akka/Pekko）传输适配，无法与 Java 节点互通；缺与 Java RPC 的互通测试 |
| `flink-runtime` 主动心跳与超时摘除（`runtime/heartbeat`） | 已实现 | `flink-rpc` 的 `DefaultHeartbeatManager` 保留被动应答，见 `tests::heartbeat::only_monitored_origins_update_timestamps_and_duplicate_monitoring_is_idempotent`、`tests::heartbeat::replies_use_own_id_and_payload_factory_and_stop_is_terminal`。[主动心跳测试](../../crates/flink-runtime-control/src/tests/heartbeat.rs)覆盖 `only_consecutive_rpc_failures_trigger_early_removal`。[集成测试](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs)中的 `sigstop_taskmanager_recovers_from_checkpoint` 验证超时摘除和替换执行器恢复 | 通过 | 否，仅 Rust 自测 | [主动探测](../deployment/config.md#主动心跳)由 `DistributedResourceManager::start_with_heartbeat_services` 启用。常驻进程的两个心跳键沿用执行器上报路径 |
| `flink-runtime` 网络缓冲池（`runtime/io/network/buffer`） | 已实现 | `flink-network` 73/73：`tests::pool::exclusive_credits_redistribute_floating_segments_and_reclaim_excess`、`tests::pool::resize_with_outstanding_leases_returns_excess_and_wakes_on_growth` | 通过 | 否：仅 Rust 自测 | — |
| `flink-runtime` 流水线结果分区与本地 Shuffle | 已实现 | `flink-network`：`tests::shuffle::gate_deployed_before_producer_wakes_and_resolves_each_subpartition`、`tests::transport::round_robin_priority_alignment_and_end_of_partition`、`tests::shuffle::master_requires_registered_jobs_and_pipelined_partitions` | 通过 | 否：仅 Rust 自测 | `LocalShuffleMaster` 仍拒绝注册阻塞分区。批处理 API 见下文 |
| `flink-runtime` 远程 Shuffle 与 Credit 反压 | 部分实现 | `flink-network`：`tests::tcp::zero_credit_keeps_data_at_producer_until_grant_and_final_recycle`、`tests::tcp_shuffle::subpartitions_carry_framed_elements_barriers_and_independent_ends`；`flink-it/tests/m2_tcp_credit_and_rocksdb.rs::tcp_credit_stalls_the_producer_and_recycles_every_record_in_order` | 通过 | 否：仅 Rust 自测 | 仅接受流水线分区；缺与 Java Netty Shuffle 的互通测试 |
| `flink-runtime` 批处理阻塞（Blocking）/ Hybrid Shuffle | 已实现 | [批处理 Shuffle](../ops/batch/batch_shuffle.md) 提供 `BoundedBlockingSubpartition` 和 `HsResultPartition`。[集成测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)覆盖 `blocking_concurrent_reconsumption_and_reopen`、`hybrid_full`、`hybrid_selective` | 通过 | 否，仅 Rust 自测 | 已验证落盘、重复消费、重开和快慢消费者并发读取。库级分区独立构造，TCP 环境创建读写端仍要求流水线分区 |
| `flink-runtime` 网络缓冲区压缩 | 已实现 | [缓冲区压缩](../../crates/flink-network/src/compression/mod.rs)支持 LZ4 和 Zstd。[TCP 集成测试](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs)覆盖 `lz4_tcp_savings_passthrough_and_corruption`、`zstd_tcp_savings_passthrough_and_corruption` | 通过 | 否，仅 Rust 自测 | 仅压缩数据帧，事件直通。未达节省阈值时透传，损坏帧被拒绝。缺 Java 网络协议互通验证 |
| 流元素与屏障网络编码 | 已实现 | `flink-network`：`tests::codec::stream_elements_match_flink_big_endian_wire_samples`、`tests::codec::barriers_match_flink_layout_and_priority_flags`、`tests::codec::malformed_or_mistyped_stream_elements_are_rejected` | 通过 | 否：仅 Rust 自测（样例未注明来自 Java 生成） | 建议补由 Java 2.0.0 生成的编码字节向量 |
| `flink-runtime` 持久化 Blob 服务（`runtime/blob`） | 已实现 | `flink-network` 的 `tests::shuffle::blobs_are_job_scoped_with_flink_content_hash_and_distinct_nonces` 覆盖内存服务。`flink-runtime-control` 的 [`BlobServer`](../../crates/flink-runtime-control/src/blob/blob_server.rs) 可配合 [`FileSystemBlobStore`](../../crates/flink-runtime-control/src/blob/file_system_blob_store.rs) 使用。[集成测试](../../crates/flink-it/tests/m9_blob_heartbeat_and_compression_e2e.rs)覆盖 `webhdfs_blob_restart_lru_and_job_cleanup` | 通过 | 否，仅 Rust 自测 | 在 WebHDFS 模拟服务上验证重启回读、LRU 淘汰、内容校验和按作业清理。该用例未覆盖向 TaskManager 自动分发依赖 |

### 2.3 状态后端、检查点与 Savepoint / Changelog（`flink-state` / `flink-state-rocksdb` / `flink-state-forst` / `flink-dstl` / `flink-statebackend-changelog` / `flink-statebackend-heap-spillable`）

M10 签收时，`flink-state` 47、`flink-state-rocksdb` 31、`flink-state-forst` 35、`flink-dstl` 21、`flink-statebackend-changelog` 22、`flink-statebackend-heap-spillable` 11，共 167 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-runtime` 堆内键控状态与算子状态（HashMapStateBackend） | 已实现 | `flink-state/tests/backends.rs` 5/5：`all_five_states_freeze_to_disk_and_restore`、`operator_inline_restore_merges_union_partitions_from_different_subtasks`、`rescale_full_and_intersected_handles_split_then_merge_deterministically` | 通过 | 否：仅 Rust 自测 | — |
| `flink-runtime` 检查点存储（`FsCheckpointStorage`、`CompletedCheckpointStore`） | 已实现 | `flink-state/tests/checkpoint_store.rs` 14/14：`restart_restores_exact_checkpoints_in_id_order`、`crash_recovery_falls_back_from_corrupted_latest_metadata_and_cleans_tmp_files`；`flink-state/tests/filesystem.rs` 5/5：`checkpoint_pointer_and_self_contained_savepoint`；`flink-it/tests/m2_rpc_and_checkpoint_store.rs::checkpoint_store_evicts_oldest_files_and_recovers_retained_state`。另见 [M7 远端存储测试](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)中的 `remote_checkpoint_publishes_state_before_metadata_and_restores_by_uri` | 通过 | 否：仅 Rust 自测 | 元数据为自有格式，不能读取 Java 检查点；缺 Java 检查点元数据读取测试（若要求状态迁移） |
| Savepoint 独立持久化与 Rescale | 已实现 | `flink-state/tests/savepoint_rescale.rs` 10/10：`scale_up_restores_every_key_and_mixed_operator_modes`、`scale_down_restores_every_key_and_mixed_operator_modes`、`uneven_rescale_splits_and_combines_source_ranges`；`flink-it/tests/m3_unaligned_and_savepoint.rs::savepoint_survives_retention_and_rescales_keyed_state_2_to_3_to_2` | 通过 | 否：仅 Rust 自测 | 含在途通道状态的算子不能改变并行度；缺与 Java Savepoint 的互读测试 |
| `flink-statebackend-rocksdb` | 部分实现 | `flink-state-rocksdb` 31/31：`tests/rocksdb_backend.rs::incremental_chain_reuses_confirmed_ssts_and_only_uploads_deltas`、`m3::independent_savepoint_scales_out_two_to_three`、`full_snapshots_interoperate_with_heap_and_support_intersections`；`flink-it/tests/m2_tcp_credit_and_rocksdb.rs::rocksdb_reuses_ssts_cleans_up_and_restores_the_third_checkpoint`。另见 [M9 配置测试](../../crates/flink-state-rocksdb/tests/m9/mod.rs)中的 `incremental_cut_links_or_copies_only_unconfirmed_ssts` | 通过 | 否：仅 Rust 自测 | 为纯 Rust 内嵌 SST/manifest 实现，`rocksdb-native` 是空占位 feature；缺原生 RocksDB 兼容与 Java RocksDB 快照格式对照测试 |
| `flink-statebackend-forst` | 部分实现 | `flink-state-forst` 35/35：`tests/incremental.rs::confirmed_chain_uploads_only_cell_deltas_and_round_trips_all_five_views`、`remote_restart_rescale_and_full_import_only_keep_owned_groups`；`tests/local.rs::async_crud_batch_order_and_sync_views`；`flink-it/tests/async_state.rs::forst_batch_preserves_record_namespace_key_order_and_epochs`。另见 [M9 配置测试](../../crates/flink-state-forst/tests/m9/mod.rs)中的 `configured_async_batches_keep_order_and_reuse_only_confirmed_files` | 通过 | 否：仅 Rust 自测 | `ForStStorage::remote_fs` 由调用方注入。第 2.7 节的远端文件系统用例未验证 ForSt 在真实远端集群上的恢复 |
| `flink-dstl`（`flink-dstl-dfs`）持久化状态变更日志 | 已实现 | `flink-dstl` 21/21：`tests/filesystem.rs::bad_final_frame_and_partial_append_are_repaired_on_disk`、`recovery_drops_a_fully_torn_last_extent_and_preserves_earlier_segments`；`format::tests::ieee_crc32_check_values` | 通过 | 否：仅 Rust 自测 | 只支持本地路径或本地 `file://` URI |
| `flink-statebackend-changelog` | 已实现 | `flink-statebackend-changelog` 22/22：`tests/backend.rs::all_five_state_kinds_replay_without_running_user_functions`、`rescale_two_to_three_then_one_preserves_bases_and_independent_log_sequences`；`tests/persistence.rs::rocksdb_incremental_materialization_gc_restart_and_rescale`、`forst_full_materialization_gc_restart_and_rescale`；`flink-it/tests/m4_changelog_and_web_cli.rs::changelog_recovers_materialization_and_confirmed_dstl_after_sigkill` | 通过 | 否：仅 Rust 自测 | — |
| `flink-statebackend-heap-spillable` 可溢写堆状态后端 | 已实现 | [`SpillableStateBackend`](../../crates/flink-statebackend-heap-spillable/src/backend.rs) 提供键控堆状态。[后端测试](../../crates/flink-statebackend-heap-spillable/tests/spillable_backend.rs)覆盖 `five_state_kinds_match_hashmap_bytes_and_restore_in_both_directions`。[集成测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)覆盖 `spillable_lru_reload_and_merged_checkpoint_across_backends` | 通过 | 否，仅 Rust 自测 | LRU 淘汰冷条目到本地文件并按需回读。全量快照合并冷热条目，删除溢写目录后仍能恢复到可溢写后端和 `HashMapStateBackend` |
| 通道状态持久化（`runtime/checkpoint/channel`） | 已实现 | `flink-network` 的 `tests::unaligned::binary_checkpoint_replays_both_zero_credit_backlogs_before_live_tcp`、`tests::unaligned::remote_recovery_preserves_wire_sequences_and_credit_under_backpressure` 验证 TCP 队列回放。[流运行时](../../crates/flink-streaming-runtime/src/channel/mod.rs)提供 `ChannelStatePersister`、`ChannelStateWriterImpl` 和 `ChannelStateReader`。[通道测试](../../crates/flink-streaming-runtime/src/tests/channel.rs)覆盖 `input_gate_records_the_lagging_channel_and_replays_it_before_live_data` 和 `stalled_storage_releases_network_credits_before_finishing_the_write` | 通过 | 否，仅 Rust 自测 | 输入通道与输出子分区分别保存和恢复在途数据。含在途通道状态时须[保持原并行度](../../crates/flink-state/src/rescale.rs) |
| 非对齐检查点（Unaligned Checkpoint） | 已实现 | `flink-it/tests/m3_unaligned_and_savepoint.rs::unaligned_checkpoint_replays_both_tcp_queues_and_continues_exactly_once`、`flink-streaming-runtime` 的 `barrier::tests::unaligned_captures_only_until_last_barrier`。[M9 集成测试](../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs)中的 `unaligned_sigkill_replays_before_live_input` 覆盖反压、进程强制终止和恢复 | 通过 | 否，仅 Rust 自测 | `OneInputStreamTask` 在两条输入通道上分别截取在途数据，恢复时先回放再处理新输入。保存点仍对齐 |

### 2.4 流执行引擎、调度与故障恢复（`flink-runtime` / `flink-runtime-control` / `flink-streaming-runtime` / `flink-cluster`）

M10 签收时，`flink-runtime-control` 73、`flink-streaming-runtime` 51、`flink-cluster` 17，共 141 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-runtime` JobGraph / ExecutionGraph | 已实现 | `flink-runtime-control` 73/73：`tests::execution_graph::expansion_assigns_attempts_key_groups_and_all_to_all_partitions`、`tests::execution_graph::pointwise_expansion_preserves_both_sides_of_uneven_rescaling` | 通过 | 否：仅 Rust 自测 | — |
| `flink-runtime` 本地调度（`scheduler/strategy`） | 部分实现 | `flink-runtime-control`：`tests::local::key_by_windows_and_stateful_timers_finish_with_exact_parallel_output`、`tests::local::blocking_broadcast_waits_for_exhaustion_and_pipelined_round_robin_streams` | 通过 | 否：仅 Rust 自测 | 本地路径不分配集群任务槽 |
| `flink-runtime` 故障恢复策略（`executiongraph/failover`） | 已实现 | `flink-runtime-control`：`tests::execution_graph::failover_crosses_blocking_inputs_only_when_lost_and_always_restarts_consumers`、`tests::execution_graph::reconciliation_failure_and_restart_fence_old_attempts` | 通过 | 否：仅 Rust 自测 | 实际重启由调用方驱动 |
| `flink-runtime` 检查点协调器（`CheckpointCoordinator`） | 部分实现 | `flink-runtime-control`：`tests::checkpoint::out_of_order_acks_preserve_state_and_confirm_subsumption`、`tests::checkpoint::timeout_aborts_with_the_latest_completed_checkpoint`、`tests::checkpoint::savepoint_uses_acknowledged_state_without_subsuming_checkpoints`。另见[非对齐测试](../../crates/flink-runtime-control/src/tests/checkpoint/unaligned.rs)中的 `alignment_deadline_promotes_once_without_extending_the_checkpoint_timeout` 和 `savepoints_still_align_when_periodic_checkpoints_are_unaligned` | 通过 | 否：仅 Rust 自测 | 普通检查点可通过 [`CheckpointAlignment`](../deployment/config.md#检查点对齐方式) 选择对齐、非对齐或对齐超时切换。默认对齐，切换不延长检查点总超时 |
| 分布式调度、部署与 Exactly-Once 恢复 | 部分实现 | `flink-runtime-control`：`tests::distributed::distributed_tm_failure_recovers_exactly_once_from_checkpoint`、`tests::distributed::distributed_savepoints_survive_retention_and_stop_both_modes`；`flink-it/tests/m2_distributed_failover.rs::sigkill_replays_uncommitted_records_exactly_once_on_survivor`、`sigkill_during_alignment_aborts_second_checkpoint_and_restores_first` | 通过 | 否：仅 Rust 自测 | `DistributedClusterClient::submit_job` 只接收 `DistributedJobSpec`。通用 `JobGraph` 可通过 [CLI 或 REST](../deployment/cli.md#提交作业)提交。当前执行范围为有界数值源和 `sum`、`min`、`max`、`count` 聚合 |
| `flink-runtime` JobMaster / ResourceManager / Dispatcher 网关 | 部分实现 | `flink-runtime-control/src/gateway.rs` 定义 `JobMasterGateway`、`ResourceManagerGateway`、`DispatcherGateway` | 仅有接口定义 | 无 | 这三个 Trait 尚无实现类型。现有分布式 RPC 通过独立的端点和客户端完成注册、提交与取消 |
| `flink-runtime` 高可用与 Leader 选举 | 部分实现 | `flink-runtime-control/src/leadership.rs` 定义 `LeaderElection`、`LeaderElectionService`、`LeaderRetrievalService`；`flink-it/tests/chaos.rs::injectable_faults_and_stale_leader_rejection` 覆盖陈旧 leader 拒绝 | 通过（局部） | 否：仅 Rust 自测 | 选举服务没有实现类型；缺 HA 选主、切换测试（Kubernetes 的 ConfigMap 和 Lease 选主见 2.8） |
| `flink-runtime` StreamTask 与 Mailbox | 已实现 | `flink-streaming-runtime` 51/51：`mailbox::tests::priority_fifo_and_yield_threshold`、`tests::task::cancellation_mail_interrupts_input_and_closes_the_task_once`、`tests::task::invoke_aligns_inputs_and_restores_the_snapshot_before_queued_records` | 通过 | 否：仅 Rust 自测 | — |
| 水位线、空闲检测与 Watermark Alignment | 已实现 | `flink-streaming-runtime`：`tests::watermark::active_minimum_excludes_idle_inputs_until_they_catch_up`、`tests::watermark_alignment::only_ahead_splits_pause_and_catching_up_to_the_limit_resumes_them`；`flink-it/tests/m1_golden.rs::watermarks_follow_active_channels_and_realign_after_idleness`；`flink-it/tests/m3_unaligned_and_savepoint.rs::watermark_alignment_pauses_and_resumes_without_losing_slow_window_records` | 通过 | 否：仅 Rust 自测 | — |
| 事件时间窗口与定时器 | 已实现 | `flink-streaming-runtime`：`tests::window::tumbling_windows_refire_late_updates_until_cleanup_then_drop_them`、`tests::window::sliding_windows_restore_overlapping_sums_without_reviving_expired_windows`；`flink-it/tests/m1_golden.rs::keyed_tumbling_windows_match_each_step_with_and_without_restore`、`restored_timers_fire_once_in_their_own_domain_with_checkpointed_values` | 通过 | 否：仅 Rust 自测 | 处理时间使用手动推进的 `TestProcessingTimeService`；缺会话窗口 |
| 异步执行控制器（AEC，`runtime/asyncprocessing`） | 已实现 | `flink-streaming-runtime`：`tests::async_execution::a_busy_key_queues_the_whole_next_record_without_blocking_other_keys`、`tests::async_execution::closed_epochs_retire_in_order_even_when_later_records_finish_first`；`flink-it/tests/async_state.rs::releasing_a_key_unblocks_every_request_of_the_next_record` | 通过 | 否：仅 Rust 自测 | — |
| 双输入算子与算子链 | 部分实现 | [三种双输入 Join 算子](../../crates/flink-table-runtime/src/operators/join/mod.rs)实现 `TwoInputStreamOperator`。[DataStream 编译测试](../../crates/flink-datastream/src/tests.rs)中的 `chaining_preserves_ids_and_stops_at_slot_group_and_key_by` 验证单输入算子合并与分区边界 | 通过 | 否，仅 Rust 自测 | 双输入算子已有水位线和恢复测试，自动组链仅覆盖兼容的单输入算子 |
| `flink-runtime` 集群入口（JobManager / TaskManager 进程） | 部分实现 | `flink-cluster` 17/17：`rest::tests::overview_jobs_and_savepoints_over_real_tcp`、`rest::tests::monitor_and_cancel_are_consistent_with_worker_lifecycle`；`flink-it/tests/m2_process_smoke.rs::jobmanager_and_taskmanager_bootstrap_from_toml`。另见[提交测试](../../crates/flink-cluster/src/rest/tests.rs)中的 `job_submission_validates_framing_and_graph_before_reserving_slots` | 通过 | 否：仅 Rust 自测 | 默认引导后退出。`--serve` 或 `cluster.serve = true` 启动常驻服务。会话 JobManager 支持 `POST /v1/jobs` |
| `flink-runtime` MiniCluster / 测试工具 | 部分实现 | M10 的 `flink-it` 覆盖端口分配和 `workspace_contract_smoke`。M13 的 [`MiniClusterFixture`](../../crates/flink-test-utils/src/mini_cluster.rs) 管理集群资源和启停回调，[故障转移测试](../../crates/flink-tests/tests/cluster_failover.rs)验证任务与主节点故障恢复 | M10 的 `flink-it` 90/90 通过。M13 结果见[新增 crate 测试覆盖](#m13-新增-crate-测试覆盖) | 否，仅 Rust 自测 | `IntegrationHarness` 仍为 Trait。[进程测试夹具](../../crates/flink-it/src/cluster_harness.rs)可启动集群二进制，部分故障测试另用测试程序自身启动子进程 |

### 2.5 DataStream API V2 与扩展库（`flink-datastream` / `flink-cep` / `flink-state-processing-api` / `flink-queryable-state`）

M10 签收时，`flink-datastream` 26、`flink-libraries` 25，共 51 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-datastream` / `flink-datastream-api` DataStream API V2 本地执行与分布式 JobGraph 编译 | 已实现 | `flink-datastream` 26/26（含 2 项文档测试）：`tests::map_filter_flat_map_and_lazy_sinks`、`tests::running_reduce_is_per_key_and_preserves_control_events`、`tests::timers_reenter_the_owning_key_and_drain_in_time_order`、`tests::aligned_watermark_blocks_the_early_channel_until_its_peer_arrives`；`flink-it/tests/m6_sql_and_datastream_e2e.rs::datastream::aligned_inputs_drive_keyed_balances_and_both_timer_clocks`。[编译测试](../../crates/flink-datastream/src/tests.rs)覆盖分支与共享输入、按键分区、水位线对齐和磁盘检查点恢复 | 通过 | 否，仅 Rust 自测 | [`JobGraphTranslator`](../dev/datastream-v2/overview.md#编译为分布式-jobgraph) 生成调度拓扑和算子元数据。`execute` 仍在本地串行处理有界输入 |
| DataStream V2 连接 Sink | 部分实现 | `flink-datastream`：`tests::connector_sink_flushes_and_commits_a_bounded_batch`、`tests::sink_error_stops_execution_and_is_not_replayed` | 通过 | 否：仅 Rust 自测 | 仅有界批次写入 Sink V2 |
| `flink-streaming-java` DataStream API V1 | 未实现 | 无对应 crate | 未实现 | 无 | 缺 V1 API 及其测试 |
| `flink-libraries/flink-cep` 模式匹配与分布式 JobGraph 编译 | 已实现 | `flink-libraries` 25/25（含 2 项文档测试）：`cep::tests::strict_next_drops_interrupted_paths_and_starts_at_every_event`、`cep::tests::loops_have_relaxed_inner_contiguity_and_keep_all_prefixes`、`cep::tests::restoring_stream_keeps_pending_events_and_expiration_order`；`flink-it/tests/m5_connectors_and_cep_e2e.rs::file_source_cep_and_two_phase_sink_recover_exactly_once`、`socket_text_source_orders_each_key_and_routes_timeouts_at_eof`。[CEP 测试](../../crates/flink-libraries/src/cep/tests.rs)验证模式元数据、条件绑定和匹配状态恢复 | 通过 | 否，仅 Rust 自测 | [`CepJobGraphTranslator`](../libs/cep.md#编译为分布式-jobgraph) 编译模式定义。加载完整计划后需重新绑定条件函数，活动匹配路径和缓冲事件由快照保存 |
| `flink-libraries/flink-state-processing-api` | 已实现 | `flink-state-processing-api` 的 [State Processor API](../libs/state_processor_api.md) 覆盖本地 Savepoint 读取、初始化、键控状态改写与恢复 | M12 已签收，单 crate 24/24 通过，[跨后端恢复](#step3-端到端验收)通过 | 否，仅 Rust 自测 | 支持 Rust-Flink 保存点，未覆盖 Java 保存点互读 |
| `flink-queryable-state` | 已实现 | [Queryable State](../ops/state/queryable_state.md) 的 TCP 客户端、代理、服务端与共享线协议 | M12 已签收，单 crate 44/44 通过，[TCP 并发点查与停服](#step3-端到端验收)通过 | 是，使用 [Flink 2.0.0 Java 消息体](../../crates/flink-queryable-state/src/messages/mod.rs)与 [OpenJDK 17 异常序列化样本](../../crates/flink-queryable-state/src/network/messages/tests.rs) | 并发点查使用 Rust 服务端与显式注册的状态，未联通 Java 集群 |
| `flink-libraries/flink-gelly`（图计算库） | 未实现 | 无对应 crate | 未实现 | 无 | 缺 Gelly 及测试 |

**M10 多进程恢复验证**　[`datastream_and_cep_distributed_jobgraph_multiprocess_sigkill_recovery`](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) 启动两个测试子进程，按两份作业图的键组分区处理 16 个键。测试在检查点完成后用 `SIGKILL` 终止一个子进程，重启后核对每个键的归约结果和两次 CEP 匹配。分区、检查点协调与恢复由测试程序驱动。该用例未使用常驻 TaskManager 分发 Rust 闭包。

### 2.6 Table & SQL 生态（`flink-table-common` / `flink-table-api` / `flink-table-planner` / `flink-table-runtime` / `flink-sql-gateway` / `flink-sql-client` / `flink-sql-jdbc-driver`）

M10 签收时，`flink-table-common` 10、`flink-table-api` 34、`flink-table-planner` 50、`flink-table-runtime` 80、`flink-sql-gateway` 20、`flink-sql-client` 19、`flink-sql-jdbc-driver` 17，共 230 项通过，0 失败。

**M10 流式 Join 的验证范围**　[Join 解析](../../crates/flink-table-planner/src/parser/join.rs)和[物理计划节点](../../crates/flink-table-planner/src/stream_physical_join.rs)由 [`stream_joins.rs`](../../crates/flink-table-planner/tests/stream_joins.rs) 的 **16 项**测试验证。[`m10_streaming_joins.rs`](../../crates/flink-table-runtime/tests/m10_streaming_joins.rs) 的 **1 项**测试在运行时串联四类 Join。[跨 crate 用例](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)验证前三类算子的快照恢复以及异步查找的缓存、超时和重试。以下四行分别列出各算子的单元测试数，均已计入 `flink-table-runtime` 的 80 项测试。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-table-common` 逻辑类型、变更行、表结构、`Catalog` 接口 | 已实现 | `flink-table-common` 10/10。[工厂测试](../../crates/flink-table-common/tests/factory_util_tests.rs)包括 `required_and_unsupported_options_identify_the_factory_and_key` 和 `connector_lookup_routes_by_role_and_identifier_without_opening_tables` | 通过 | 否，仅 Rust 自测 | 工厂测试覆盖参数校验和按角色查找连接器 |
| `flink-table-api-java` Table API | 部分实现 | `flink-table-api` 34/34（含 1 项文档测试）：`tests::chained_projection_filter_group_and_schema`、`tests::catalog_crud_and_conflicts`、`tests::null_groups_and_signed_zeros_use_sql_grouping_semantics`、`tests::statement_set_validates_all_targets_and_counts_per_sink`。另见 [动态表测试](../../crates/flink-table-api/tests/dynamic_table_execution_tests.rs)中的 `sql_inserts_filters_and_copies_between_encoded_dynamic_tables` | 通过 | 否：仅 Rust 自测 | 本地有界表、内存 Catalog 和动态表工厂已有覆盖。HiveCatalog 见下文，仍缺无界表执行测试 |
| `flink-table-planner` SQL 解析与优化 | 部分实现 | `flink-table-planner` 50/50：`sql_tests::select_with_filter_grouping_and_all_aggregates`、`plan_tests::insert_select_window_lowers_with_time_key_and_pushed_filter`、`plan_tests::pushdown_retains_columns_used_only_by_filters_and_explains_the_scan` | 通过 | 否：仅 Rust 自测 | 覆盖 `CREATE TABLE`、`SELECT`、`INSERT` 子集和四类流式 Join。`plan_exec` 生成物理计划，作业执行由其他组件负责。缺 Java Calcite 规划结果对照 |
| [Regular Join](../dev/table/joins.md#regular-join) | 已实现 | [`StreamingJoinOperator`](../../crates/flink-table-runtime/src/operators/join/streaming_join_operator.rs) 验证内连接和左、右、全外连接的变更行、重复键、补空、状态过期与快照恢复 | 9/9 通过 | 否，仅 Rust 自测 | 设置状态保留时间后，已清理的行不能再参与匹配 |
| [Interval Join](../dev/table/joins.md#interval-join) | 已实现 | [`IntervalJoinOperator`](../../crates/flink-table-runtime/src/operators/join/interval_join_operator.rs) 验证闭区间边界、事件时间与处理时间、外连接补空和恢复后的定时器 | 11/11 通过 | 否，仅 Rust 自测 | 两侧只接受插入行 |
| [Temporal Join](../dev/table/joins.md#temporal-join) | 已实现 | [`TemporalRowTimeJoinOperator`](../../crates/flink-table-runtime/src/operators/join/temporal_row_time_join_operator.rs) 验证乱序版本、撤回、水位线推进和快照恢复 | 7/7 通过 | 否，仅 Rust 自测 | 只支持内连接和左外连接。事件时间规划要求右表有主键和水位线 |
| [Async Lookup Join](../dev/table/joins.md#async-lookup-join) | 已实现 | [`AsyncLookupJoinRunner`](../../crates/flink-table-runtime/src/operators/join/async_lookup_join_runner.rs) 验证并发上限、两种输出顺序、超时重试和 LRU 缓存 | 10/10 通过 | 否，仅 Rust 自测 | 处理时间 Lookup 规划默认同步，异步执行需显式构造查找函数。JDBC、HBase 查找服务的限制见第 2.7 节 |
| 目录工厂与 [HiveCatalog](../dev/table/hive_catalog.md) | 已实现 | [`catalog_registry_tests.rs`](../../crates/flink-table-api/tests/catalog_registry_tests.rs) 3 项、[`hive_catalog_tests.rs`](../../crates/flink-table-api/tests/hive_catalog_tests.rs) 5 项、[`hive_thrift_tests.rs`](../../crates/flink-table-api/tests/hive_thrift_tests.rs) 3 项，覆盖目录 DDL、分区筛选、元数据重开与独立 Thrift 报文校验 | 11/11 通过 | 否，仅 Rust 自测 | 支持内存、本地 JSON 和 Mock Thrift Metastore。未验证真实 Hive Metastore 互通。没有连接器的表行留在会话中 |
| `flink-table-runtime` 二进制行、分组聚合、滚动窗口、变更物化 | 部分实现 | `flink-table-runtime` 80/80：`tests/binary_row.rs::all_field_types_and_changelog_kinds_round_trip`、`tests/group_aggregate.rs::duplicates_and_retracting_both_extrema_after_recovery`、`tests/tumble_window.rs::unordered_input_fires_in_window_then_key_order_and_cleans_up`、`tests/materializer.rs::restored_history_reveals_previous_version_after_tail_retraction`、`tests/streaming_pipeline.rs::barrier_freezes_group_and_sink_before_new_input_and_out_of_order_delivery`；`flink-it/tests/m6_sql_and_datastream_e2e.rs::sql_group_retractions_materialize_the_table_api_result`、`sql_tumble_checkpoint_replays_only_uncommitted_windows` | 通过 | 否：仅 Rust 自测 | 二进制行格式为 Rust 自有实现，未与 Java `BinaryRowData` 字节对照。四类 Join 见上方各行，仍缺排序、去重等算子的覆盖 |
| `flink-sql-gateway` SQL Gateway 与 REST v2 | 部分实现 | `flink-sql-gateway` 20/20（含 1 项文档测试）：`tests::sessions_isolate_catalog_data_config_and_operation_handles`、`tests::paging_retries_and_eos_obey_page_tokens`；`tests/rest_v2.rs::v2_statements_status_paging_cancel_and_close_over_tcp`、`timestamp_schema_and_tumble_values_follow_v2_json_format`。另见 [网关测试](../../crates/flink-sql-gateway/src/tests.rs)中的 `datagen_scan_returns_seeded_rows` 和 `filesystem_json_and_csv_round_trip_across_sessions` | 通过 | 否：仅 Rust 自测 | [网关查询引擎](../../crates/flink-sql-gateway/src/engine/mod.rs)在本地执行有界查询，未自动执行流式 Join 节点。缺与 Java SQL Gateway REST 响应的对照 |
| `flink-sql-client` 交互式 SQL CLI | 已实现 | [`flink-sql-client`](../../crates/flink-sql-client/src/lib.rs) 的 6 项单元测试、4 项[进程测试](../../crates/flink-sql-client/tests/binary.rs)、6 项[客户端测试](../../crates/flink-sql-client/tests/client.rs)和 3 项[网关测试](../../crates/flink-sql-client/tests/gateway.rs)覆盖嵌入式与远端模式、脚本、交互输入和三种结果模式 | 19/19 通过 | 否，仅 Rust 自测 | 连接 Rust 网关时，`USE`、`SHOW` 和 `EXPLAIN` 由客户端处理，未连接真实 Hive 目录 |
| `flink-sql-jdbc-driver` JDBC 风格驱动 | 已实现 | [`flink-sql-jdbc-driver`](../../crates/flink-sql-jdbc-driver/src/lib.rs) 的 10 项单元测试和 7 项[网关测试](../../crates/flink-sql-jdbc-driver/tests/gateway.rs)覆盖连接串、参数绑定、分页、元数据、取消和会话失效 | 17/17 通过 | 否，仅 Rust 自测 | 面向 SQL Gateway REST v2 的异步 Rust API。参数在客户端编码，未提供 JVM 驱动。JDBC 表连接器见第 2.7 节 |

[`sql_client_and_jdbc_driver_query_live_sql_gateway_v2`](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs) 通过同一 Rust SQL Gateway 的两个独立会话核对查询结果。SQL 客户端分别显示 `table`、`changelog` 和 `tableau` 结果，驱动按参数筛选并逐页读取，验证空值、列类型和聚合回撤。使用方式见 [SQL 客户端与 JDBC 风格驱动](../dev/table/sql_client_and_jdbc.md)。

### 2.7 文件系统、数据格式与连接器（`flink-filesystems` / `flink-formats` / `flink-connectors` 及 Kafka/HBase/JDBC 等外部连接器）

M10 签收时，`flink-filesystems` 33、`flink-formats` 35、`flink-connectors` 46，共 114 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-filesystems` 文件系统抽象与插件注册 | 部分实现 | `flink-filesystems` 33/33（含 1 项文档测试）：`tests::routes_registered_storage_plugins_and_reports_missing_factories`、`tests::atomic_rename_collision_overwrite_and_missing_source`、`tests::concurrent_atomic_creates_have_one_winner` | 通过 | 否：仅 Rust 自测 | [注册表](../../crates/flink-filesystems/src/registry.rs)默认注册 `file://` 和 `mem://`。通过 `register_hdfs`、`register_s3`、`register_oss` 可启用内置远端文件系统 |
| `flink-hadoop-fs`（HDFS） | 部分实现 | `flink-filesystems` 通过 [WebHDFS](../../crates/flink-filesystems/src/hdfs/hadoop_file_system.rs) 访问 `hdfs://`。[远端存储测试](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)覆盖 `registered_remote_filesystems_route_authenticated_file_lifecycles` 和 `remote_checkpoint_publishes_state_before_metadata_and_restores_by_uri` | 通过 | 否，仅 Rust 自测 | 模拟服务验证令牌传递、文件读写、重命名与检查点恢复。缺真实 HDFS 集群验证 |
| `flink-s3-fs-hadoop` / `flink-s3-fs-presto`、`flink-oss-fs-hadoop`、`flink-azure-fs-hadoop`、`flink-gs-fs-hadoop` | 部分实现 | `flink-filesystems` 支持 `s3://`、`s3a://` 与 `oss://`。[远端存储测试](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)覆盖 `s3_mock_server_supports_sigv4_headers_single_and_multipart_upload`、`oss_mock_server_supports_object_lifecycle_and_auth_headers` 和注册表读写 | 通过 | 否，仅 Rust 自测 | S3 和 OSS 通过模拟服务验证。Azure 和 GCS 尚无内置实现 |
| `flink-formats/flink-json` | 已实现 | `flink-formats` 35/35（含 1 项文档测试）：`json::tests::row_schema_distinguishes_absent_from_explicit_null`、`json::tests::strict_decoding_reports_syntax_utf8_type_and_trailing_data` | 通过 | 否：仅 Rust 自测 | 缺与 Java JSON 格式的输出对照 |
| `flink-formats/flink-csv` | 已实现 | `flink-formats`：`csv::tests::rfc4180_quotes_commas_double_quotes_cr_lf_and_crlf`、`csv::tests::header_written_and_verified_once_per_document`；`flink-it/tests/m4_changelog_and_web_cli.rs::registry_routes_atomic_json_and_csv_roundtrips` | 通过 | 否：仅 Rust 自测 | 缺与 Java CSV 格式的输出对照 |
| `flink-avro`、`flink-avro-confluent-registry`、`flink-parquet`、`flink-orc`、`flink-protobuf`、`flink-sequence-file`、`flink-compress`、`flink-hadoop-bulk` | 部分实现 | [`flink-formats`](../../crates/flink-formats/src/lib.rs) 提供 Parquet、ORC、Avro、Protobuf 编解码。[格式测试](../../crates/flink-it/tests/m7_remote_fs_and_formats_e2e.rs)覆盖 `remote_parquet_orc_avro_and_protobuf_preserve_rows_and_push_down_projection` | 通过 | 否，仅 Rust 自测 | Parquet 和 ORC 使用自有列式布局。仍缺 Confluent Registry、SequenceFile、通用文件压缩及 Hadoop Bulk。网络缓冲区压缩见 2.2 |
| `flink-connector-files`（FileSource / FileSink） | 部分实现 | `flink-connectors` 46/46（含 2 项文档测试）：`tests::file_source::csv_checkpoint_resumes_after_quoted_fields_on_both_filesystems`、`tests::file_sink::atomic_json_commit_and_replay_on_both_filesystems`、`tests::file_sink::partial_commit_retry_never_overwrites_a_conflicting_destination`。另见 [SQL 连接器测试](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)中的 `sql_datagen_round_trips_filesystem_formats_and_kafka_json` | 通过 | 否：仅 Rust 自测 | [Source V2 和 Sink V2 算子](../../crates/flink-streaming-runtime/src/operators/mod.rs)已有[协调器恢复测试](../../crates/flink-runtime-control/src/tests/checkpoint/operators.rs)。仍需验证文件源持续监听目录，以及文件源和接收器在协调器控制下的联合故障恢复 |
| `flink-connector-datagen` | 已实现 | [`DatagenSource`](../../crates/flink-connectors/src/datagen/datagen_source.rs) 和动态表源已实现。[连接器测试](../../crates/flink-connectors/src/connector_tests.rs)覆盖 `datagen_splits_match_table`，[SQL 测试](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)覆盖 `sql_datagen_round_trips_filesystem_formats_and_kafka_json` | 通过 | 否，仅 Rust 自测 | 直接验证分片生成与表源输出，缺与 Java Datagen 的结果对照 |
| Socket 文本源（测试用途） | 部分实现 | `flink-connectors`：`tests::socket_text::handles_chunked_utf8_crlf_empty_lines_and_a_final_partial_line`、`tests::socket_text::connection_errors_stop_after_the_configured_retries` | 通过 | 否：仅 Rust 自测 | TCP 可重连，无法按记录位置重放 |
| `flink-hadoop-compatibility` | 未实现 | 无对应实现 | 未实现 | 无 | 缺 Hadoop 兼容层 |
| `flink-connector-hive` 表数据读写 | 未实现 | 第 2.6 节的 `HiveCatalog` 管理数据库、表和分区元数据 | 未实现 | 无 | 缺 Hive 表数据源、接收器及实际文件读写测试 |
| JDBC / HBase 异步维表查找 | 已实现 | [连接器查找测试](../../crates/flink-connectors/src/lookup/tests.rs)中的 `jdbc_composite_keys_non_unique_results_and_source_projection`、`hbase_row_key_and_family_qualifier_projection` 等覆盖键列、投影、批量请求、缓存与重试 | 16/16 通过 | 否，仅 Rust 自测 | 使用进程内存储或本地 TCP/JSON Mock 服务，未接入外部数据库驱动和生产 HBase 服务 |
| Kafka、HBase 和 JDBC 连接器 | 部分实现 | [`flink-connectors`](../../crates/flink-connectors/src/lib.rs) 注册 Kafka、HBase、JDBC 表源和表接收器。[集成测试](../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)覆盖 `kafka_v2_checkpoint_abort_and_disk_restore_deliver_exactly_once`、`kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` 和 `sql_hbase_column_families_feed_jdbc_batched_primary_key_upserts` | 通过 | 否，仅 Rust 自测 | Kafka 使用测试 broker，HBase 和 JDBC 的表读写用例使用进程内存储。尚未验证真实服务互通 |

#### M13 扩展连接器测试覆盖

M13 在 `flink-connectors` 中新增 4 类连接器、6 个标识符。[工厂注册测试](../../crates/flink-connectors/src/connector_tests.rs)核对全部 11 个表源和 8 个表汇标识符，并验证重复注册会报错。

四类扩展的单元测试 **59/59 通过**，均使用内存存储或本地模拟服务，尚未与 Java Flink 或生产服务联调。接入要求见[动态表连接器选项](../connectors/table/overview.md#连接器选项)和[扩展连接器兼容性矩阵](flink-2.0-compatibility.md#m13-扩展连接器)。

| 连接器与测试源码 | 标识符 | M13 通过数 | 核对的行为 |
| --- | --- | ---: | --- |
| [Elasticsearch](../../crates/flink-connectors/src/elasticsearch/tests.rs) | `elasticsearch-7` / `elasticsearch-8` | 14/14 | 两个版本的表工厂与复合主键读写，分片搜索和 Scroll 中途恢复，Bulk 按条数、字节数或时间刷写，HTTP 503 与部分拒绝重试，检查点等待写入确认和重复提交。 |
| [MongoDB](../../crates/flink-connectors/src/mongodb/tests.rs) | `mongodb` | 20/20 | 五种分区策略、过滤与投影、游标过期与分片恢复，批写部分失败后的重试、丢失确认后的去重、模拟事务提交与中止，以及主键更新与删除。 |
| [Pulsar](../../crates/flink-connectors/src/pulsar/tests.rs) | `pulsar` | 14/14 | 分区发现、起止游标和订阅恢复，共享订阅与故障切换，多主题路由、解码失败时不确认消息，以及检查点事务的可见性、重复提交与回滚。 |
| [MySQL/PostgreSQL CDC](../../crates/flink-connectors/src/cdc/tests.rs) | `mysql-cdc` / `postgres-cdc` | 11/11 | 两种只读表源的分块快照与高低水位、更新前后镜像顺序、四种启动模式、快照中断恢复、binlog 位置与 WAL LSN 续读，以及混用两种数据库选项时的报错。 |

### 2.8 REST API、Web UI、CLI 与部署（`flink-runtime-web` / `flink-clients` / `flink-container` / `flink-kubernetes` / `flink-yarn` / `flink-external-resources`）

M10 签收时，`flink-runtime-web` 20、`flink-clients` 30、`flink-container` 17、`flink-kubernetes` 53、`flink-yarn` 67，共 187 项通过，0 失败。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-runtime-web` REST API v1 | 部分实现 | `flink-runtime-web` 20/20：`tests::dashboard_and_monitoring_routes_at_both_versions`、`tests::invalid_routes_methods_and_json_return_flink_errors`、`tests::ordinary_and_stop_savepoints_update_checkpoint_history`；`flink-cluster`：`rest::tests::versioned_cancel_does_not_publish_a_savepoint_and_unknown_jobs_are_404`。另见 [会话提交测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 `rest_submits_and_executes_custom_dag` | 通过 | 否：仅 Rust 自测 | `flink-cluster` 的[会话监听器](../../crates/flink-cluster/src/rest/submission_listener.rs)优先处理 `POST /jobs` 和 `POST /v1/jobs`。[监控端点](../ops/debugging/web_ui.md#rest-端点)已覆盖计划、反压、火焰图和日志，缺与 Java 响应的逐字段对照 |
| `flink-runtime-web` [嵌入式 Web UI](../ops/debugging/web_ui.md) | 已实现 | `flink-it/tests/m4_changelog_and_web_cli.rs::web_monitor_serves_rest_dashboard_and_real_cli`。[监控测试](../../crates/flink-runtime-web/src/tests.rs)验证静态资源、页面与路由、提交示例和日志截取。[M10 端到端测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)通过 HTTP 核对作业图、反压、火焰图、日志和首页 | 通过 | 否，仅 Rust 自测 | 测试使用 `InMemoryBackend`，未在浏览器中执行脚本。后端缺少样本时使用示例数据，内置日志只含事件或状态摘要 |
| `flink-clients` REST 客户端与完整的 `flink run` 提交流程 | 已实现 | `flink-clients` 30/30：`tests::rest_client_monitors_saves_and_cancels_over_tcp`、`tests::cli_lists_jobs_and_passes_savepoint_and_cancel_options`；`tests/flink.rs::executable_reports_output_and_process_exit_codes`。另见 [作业提交测试](../../crates/flink-clients/src/tests/job_graph.rs)中的 `rest_and_run_post_the_full_graph_once_with_a_versioned_path`。[命令行测试](../../crates/flink-clients/tests/flink.rs)覆盖作业包、部署目标和状态跟踪。[M10 端到端测试](../../crates/flink-it/tests/m10_sql_joins_and_distributed_e2e.rs)验证 `-p`、`-s`、`-n`、`-D`、`-d`、恢复与取消 | 通过 | 否，仅 Rust 自测 | [`flink run`](../deployment/cli.md#提交作业) 支持会话提交和应用部署，默认跟踪至终态。集群仍限于[版本 1 的有界数值作业](../deployment/cli.md#jobgraph-格式与执行限制)，不能加载 JAR 或任意 Rust 函数 |
| `flink-container` Standalone 会话 / 应用模式 | 部分实现 | `flink-container` 17/17：`tests::session_serves_overview_and_closes_both_listeners`、`tests::application_rejects_unsupported_graphs_and_conflicting_job_ids`、`tests::generated_graph_resumes_counter_position_under_a_new_job_id`；`tests/process.rs::application_responds_to_sigterm`；`flink-it/tests/m5_deploy_and_cancel_e2e.rs::standalone_entry_points_parse_config_and_serve_lifecycle_probes`。另见 [应用入口测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 `jobgraph_json_file_runs_custom_dag` | 通过 | 否：仅 Rust 自测 | 单应用入口可加载文件或内联 JSON，会话入口可接受 REST 提交。[执行器](../../crates/flink-cluster/src/job_graph_execution.rs)基于各槽的数值结果按拓扑顺序聚合，尚不能分发任意用户代码 |
| `flink-kubernetes` Native Kubernetes | 部分实现 | `flink-kubernetes` 53/53：`tests::cluster::session_deploy_and_retrieve_use_persisted_objects`、`tests::ha::one_leader_renews_and_releases_for_immediate_handoff`、`tests::driver::recovery_skips_failed_and_unrelated_pods_and_advances_attempt`；`flink-it/tests/m5_deploy_and_cancel_e2e.rs::kubernetes_deployment_scaling_pod_recovery_and_ha_teardown`。另见 [协议测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 `kubernetes_crud_and_stale_writes_are_fenced`、`pod_watch_recovers_gap_and_resumes_at_list_version` 和 `lease_renew_release_expiry_and_stale_leader` | 通过 | 否：仅 Rust 自测 | 除内存客户端外，还有 [`HttpKubeClient`](../../crates/flink-kubernetes/src/kubeclient/http_kube_client.rs)。验证使用本地模拟 API Server，缺真实集群验收 |
| `flink-yarn` | 部分实现 | `flink-yarn` 67/67（含 1 项文档测试）：`tests/deployment.rs::session_submit_retrieve_register_and_kill`、`tests/driver.rs::heartbeat_starts_matching_workers_and_releases_once`、`tests::java_command_preserves_argument_boundaries_and_redacts_tokens`；`flink-it/tests/m5_deploy_and_cancel_e2e.rs::yarn_staging_scaling_and_worker_failure_limit`。另见 [协议测试](../../crates/flink-it/tests/m8_yarn_and_k8s_protocol_e2e.rs)中的 `yarn_session_native_lifecycle`、`yarn_application_native_lifecycle` | 通过 | 否：仅 Rust 自测 | 支持 [RM REST v1 与 AMRM](../../crates/flink-yarn/src/client/default_yarn_resource_manager_client_factory.rs)、[NM 客户端](../../crates/flink-yarn/src/client/default_yarn_node_manager_client_factory.rs)和 WebHDFS 暂存。AMRM 与 NM 路径依赖 HTTP 网关，测试使用模拟服务 |
| 作业取消与 Slot 释放 | 已实现 | `flink-it/tests/m5_deploy_and_cancel_e2e.rs::native_rpc_and_rest_cancel_release_and_reuse_taskmanager_slots`；`flink-runtime-control`：`tests::distributed::cancel_interrupts_pending_checkpoint_and_releases_real_deployments` | 通过 | 否：仅 Rust 自测 | — |
| `flink-external-resources`（GPU 等外部资源） | 已实现 | [外部资源](../deployment/advanced/external_resources.md)驱动发现 GPU，注册表校验 Slot 配额并向算子暴露句柄 | M12 已签收，单 crate 20/20 通过，[GPU 配额与 Slot 句柄验收](#step3-端到端验收)通过 | 否，仅 Rust 自测 | 使用测试脚本或预设输出，未验证物理 GPU 隔离 |

### 2.9 Python、指标可观测性与发行配套（`flink-python` / `flink-metrics` / `flink-models` / `flink-dist` / `flink-quickstart`）

M10 签收时，`flink-python` 43、`flink-metrics` 11、`flink-models` 37，共 91 项通过，0 失败。下表的 Python 和指标条目保留 M10 测试范围，后续签收的 Worker 进程池、向量化 UDF、直方图和报告器见 [M11 验收记录](../release-notes/changelog.md#m11-全阶段正式签收)。

| Java Flink 2.0.0 模块 / 功能项 | Rust 实现状态 | Rust 实现与测试依据 | 测试结果 | 是否有 Java Flink 2.0.0 对照校验 | 缺口与缺失测试说明 |
| --- | --- | --- | --- | --- | --- |
| `flink-python` PyFlink 配置、UDF 描述与 IPC | 部分实现 | `flink-python` 43/43（含 1 项文档测试）：`tests::config::defaults_and_effective_arrow_limit`、`tests::ipc::wire_layout_is_big_endian_and_payload_length_excludes_header`、`tests::ipc::row_batch_preserves_all_field_types_and_changelog_kinds`、`tests::runner::explicit_and_automatic_bundles_preserve_all_outputs`、`tests::runner::oversized_worker_error_keeps_code_and_valid_utf8` | 通过 | 否：仅 Rust 自测 | 线格式为自有长度前缀格式（文档称 Beam 风格 bundle），未与 Java/PyFlink Beam 端口协议对照 |
| `flink-python` Python 工作进程执行 | 部分实现 | `flink-python`：`tests::runner::mock_worker_checks_state_ids_and_last_element_flag`、`tests::environment::zip_and_tar_extract_regular_files_and_reject_unsafe_members` | 通过 | 否：仅 Rust 自测 | 工作进程为 `LocalMockPythonWorker`（调用已注册的 Rust 处理函数）；生产代码仅在解包归档时调用 `python3`；缺真实 Python UDF 进程执行、PyFlink DataStream/Table API 及测试 |
| `flink-metrics-core` / `flink-metrics-dropwizard` | 部分实现 | `flink-metrics` 11/11：`tests::histograms_use_flink_summary_quantiles_and_count`、`tests::telemetry_snapshot_freezes_readings_and_unregisters_only_matching_labels`；`flink-it/tests/m6_sql_and_datastream_e2e.rs::metrics::prometheus_scrapes_live_datastream_metrics_across_batches` | 通过 | 否：仅 Rust 自测 | `rh-common-telemetry` 中 `Histogram` 只有 Trait；`flink-metrics` 的直方图为测试实现 |
| `flink-metrics-prometheus` | 部分实现 | `flink-metrics`：`tests::prometheus_counters_gauges_and_labels_are_sorted_escaped_and_grouped`、`tests::metric_help_and_special_float_values_follow_text_format` | 通过 | 否：仅 Rust 自测 | 只生成 Prometheus 文本，不启动 HTTP 服务；缺 HTTP 抓取端点测试 |
| `flink-metrics` tracing 日志报告 | 已实现 | `flink-metrics`：`tests::tracing_emits_configured_structured_fields`、`tests::fan_out_samples_once_and_attempts_all_reporters_on_error` | 通过 | 否：仅 Rust 自测 | — |
| `flink-metrics-otel`、`flink-metrics-jmx`、`flink-metrics-graphite`、`flink-metrics-influxdb`、`flink-metrics-statsd`、`flink-metrics-datadog`、`flink-metrics-slf4j` | 未实现 | 无对应实现 | 未实现 | 无 | 缺上述报告器及测试 |
| `flink-models` 模型推理（FLIP-437） | 已实现 | `flink-models` 37/37（含 1 项文档测试）：`tests/inference.rs::catalog_routes_sync_and_async_predictions_to_the_named_provider`、`tests/policies.rs::transient_batch_failure_retries_only_its_chunk_and_caches_success` | 通过 | 无 | Flink 2.0.0 主仓没有同名模块，无法做 Java 2.0.0 对照；未见与 SQL `ML_PREDICT` 的集成 |
| `flink-dist` 发行包 | 已实现 | [发行版打包](../try-flink/local_installation.md#发行版打包与本地启停flink-dist)覆盖目录、脚本语法、归档解压和 CRC-32 校验 | M12 已签收，单 crate 23/23 通过，[Session 集群启停与清理冒烟](#step3-端到端验收)通过 | 否，仅 Rust 自测 | 冒烟用例仅在 Unix 上运行，通过 `FLINK_BIN_DIR` 指定预编译程序。范围不含 `flink-dist-scala` |
| `flink-quickstart` | 已实现 | [工程脚手架](../try-flink/local_installation.md#作业工程脚手架flink-quickstart)生成 `DataStreamV2` 和 `TableSql` 独立 Rust 工程 | M12 已签收，单 crate 18/18 通过，[双模板生成验收](#step3-端到端验收)通过 | 否，仅 Rust 自测 | 验收覆盖文件生成与内容核对，未编译或运行生成的工程 |
| `flink-examples` | 已实现 | [六个本地示例](../internals/crates-reference.md#flink-examples)的逻辑与执行计划测试 | M13 已签收，[18/18 通过](#m13-新增-crate-测试覆盖) | 否，仅 Rust 自测 | 验证本地有界输入。不含根目录下的[独立示例工程](../../examples/README.md) |
| `flink-walkthroughs` | 已实现 | [新手演练](../../crates/flink-walkthroughs/README.md)覆盖欺诈检测、每小时支出和流式 SQL 指标 | M13 已签收，[18/18 通过](#m13-新增-crate-测试覆盖) | 否，仅 Rust 自测 | 采用有限输入与进程内 JDBC 表，未接入外部数据库 |

## 3. 未实现与缺失测试清单汇总

### 3.1 M10 签收时的功能项计数

下表保留 M10 的历史统计，每个功能项只计入一种实现状态。后续里程碑新增的实现和测试不追溯调整 M10 的计数。当前签收结果见 [M13 全工作区门禁汇总](#m13-全工作区门禁汇总)。

| 分组 | 行数 | 已实现 | 部分实现 | 未实现 |
| --- | ---: | ---: | ---: | ---: |
| 2.1 核心基础与配置 | 9 | 6 | 2 | 1 |
| 2.2 分布式 RPC、网络与 Shuffle | 10 | 8 | 2 | 0 |
| 2.3 状态后端、检查点与 Savepoint / Changelog | 10 | 8 | 2 | 0 |
| 2.4 流执行引擎、调度与故障恢复 | 14 | 6 | 8 | 0 |
| 2.5 DataStream API V2 与扩展库 | 7 | 2 | 1 | 4 |
| 2.6 Table & SQL 生态 | 12 | 8 | 4 | 0 |
| 2.7 文件系统、数据格式与连接器 | 13 | 4 | 7 | 2 |
| 2.8 REST API、Web UI、CLI 与部署 | 8 | 3 | 4 | 1 |
| 2.9 Python、指标可观测性与发行配套 | 9 | 2 | 5 | 2 |
| **合计** | **92** | **47** | **35** | **10** |

以下清单区分待实现的功能和待补充的验证。M11 至 M13 已覆盖的部分以[兼容性矩阵](flink-2.0-compatibility.md)所列范围为准。

### 3.2 P0：生产落地核心缺口

| 尚待补齐的范围 | 需要补充的测试 | 建议补齐的 Java 对照测试 |
| --- | --- | --- |
| WebHDFS、S3、OSS 的真实服务验证及 Azure、GCS 文件系统 | 在真实服务上验证读写、重命名语义和故障重试 | 用 Java Flink 2.0.0 在同一 HDFS/S3 路径写入文件，Rust 读取比对 |
| Parquet、ORC、Avro、Protobuf 的标准格式互通及 Confluent Registry、SequenceFile、文件压缩、Hadoop Bulk | 跨实现读写、投影与错误处理测试 | 用 Java 格式写出文件，Rust 读取并逐字段比对 |
| Kafka、HBase、JDBC、Elasticsearch 真实服务互通及 Hive 表数据读写 | 在外部服务上验证源与表汇的故障恢复和提交语义 | 同一 Kafka topic 由 Java 写入、Rust 读取（及反向），比对记录与位点 |
| MongoDB BSON、Pulsar 原生协议和 MySQL/PostgreSQL 复制协议 | 在真实服务上验证游标恢复、事务可见性和快照转增量时的日志位点 | 对同一批变更核对读取顺序、更新前后镜像与恢复后的位点 |
| 文件源目录持续监听及与 FileSink 的联合恢复 | 在检查点协调器控制下中断并恢复文件读写，核对位点与已提交文件 | 同一文件输入分别跑 Java 与 Rust，比对输出 |
| YARN、Kubernetes 真实集群验收 | 在真实 RM/NM 和 Kubernetes API Server 上验证提交、扩缩与故障恢复 | 在同一集群上分别用 Java 与 Rust 提交，比对容器和 Pod 行为 |
| 常驻集群执行超出有界数值聚合范围的分布式 JobGraph | 验证多进程用户算子分发、处理与恢复 | 在 Java 与 Rust 集群上运行语义相同的作业图，比对结果 |

### 3.3 P1：核心引擎、SQL 与管控界面缺口

| 尚待补齐的范围 | 需要补充的测试 | 建议补齐的 Java 对照测试 |
| --- | --- | --- |
| Blocking / Hybrid Shuffle 与远程部署集成 | 验证远程消费者跨任务重试读取落盘结果 | 比对 Java 批作业的 Shuffle 输出 |
| 压缩缓冲区与 Java 网络实现的兼容性 | 核对 LZ4 和 Zstd 的帧布局、压缩标志、长度和校验规则 | 用 Java 生成固定向量，逐字段比对 |
| 持久化 Blob 向 TaskManager 分发依赖 | 验证跨进程自动分发、执行器重启与缓存失效 | — |
| 常驻集群入口启用主动心跳 | 用常驻二进制验证探测、超时摘除和替换执行器恢复 | — |
| JobMaster / ResourceManager / Dispatcher 网关接口和通用 HA 选举服务 | 验证网关 RPC 与选主切换 | — |
| 双输入算子自动组链 | 验证双输入算子的链式执行、反压和恢复 | — |
| 含在途通道状态的算子调整并行度 | 验证输入通道与输出子分区重分配后的回放顺序和完整性 | 比对 Java 非对齐检查点恢复行为 |
| 状态 TTL 清理 | TTL 过期清理测试 | 对照 Java `flink-stream-state-ttl-test` |
| 原生 RocksDB | 原生 RocksDB 兼容测试 | Java RocksDB Savepoint 读取测试 |
| 常驻集群部署 DataStream V2 和 CEP 的完整计划 | 使用独立的 TaskManager 验证函数绑定、分区、检查点协调和故障恢复 | 同一 DataStream/CEP 作业 Java 与 Rust 结果比对 |
| DataStream API V1 | V1 API 测试 | — |
| SQL Gateway 自动执行流式 Join 计划 | 从 SQL 提交开始，核对物理节点到算子的转换、双输入处理及恢复结果 | 在 Java、Rust 两端执行相同查询，逐行比对变更流 |
| 真实 Hive Metastore 互通 | 在独立 Hive 服务上验证认证、目录操作与分区筛选 | 在同一 Metastore 上比较两端读取的表结构和分区 |
| SQL 客户端、JDBC 风格驱动与 Java SQL Gateway 的互通 | 验证会话配置、参数类型、结果分页、取消和错误响应 | 对照 Java `flink-sql-client-test`、`flink-end-to-end-tests-jdbc-driver` 和 REST v2 响应 |
| Web UI 的浏览器交互与实际运行数据 | 在浏览器中验证提交、选择顶点和取消作业，使用实际反压样本、调用栈和进程日志核对展示结果 | 比对 Java REST 响应字段及页面数据 |

### 3.4 P2：扩展库、可观测性与发行配套缺口

| 尚待补齐的范围 | 需要补充的测试 | 建议补齐的 Java 对照测试 |
| --- | --- | --- |
| Python Worker 进程池与 PyFlink 的互通 | 在 [M11 已验证的进程执行和绑定](../dev/python/overview.md)基础上核对跨语言调用 | 对照 Java `flink-python-test` |
| 报告器互通与尚缺的 Graphite、InfluxDB、Datadog、Slf4j 报告器 | 核对 [M11 已实现的报告器](../ops/metrics.md)输出与外部服务接收结果 | 对照 Java `flink-metrics-reporter-prometheus-test` |
| Savepoint 格式与 Queryable State 协议互通 | 核对跨实现的保存点读取和 TCP 点查 | 在 Java 端验证状态内容和失败响应 |
| Gelly | 图计算功能测试 | — |
| GPU 设备分配 | 在实际设备上验证算子可见性与隔离 | — |
| `flink-quickstart` 生成工程的构建与运行 | 在 [M13 工程生成测试](../../crates/flink-end-to-end-tests/tests/quickstart_e2e.rs)基础上，分别构建两个工程并核对运行结果 | 对照 Java `flink-quickstart-test` |
| `rh-common-error`、`rh-common-telemetry` 的独立测试 | 基础契约单元测试 | — |

### 3.5 结论

- [M13 全仓正式签收](#m13-全工作区门禁汇总)，覆盖 51 个 crate、203 个测试套件，**1,728/1,728 passed**（0 failed，0 ignored）。`crates/` 下共 926 个 `.rs` 文件、225,256 LOC。架构与命名门禁 0 违规，`flink-docs --verify-repo` 0 drift。
- M12 与更早的签收结果保留作历史对照。第 1.2 节的逐 crate 结果和第 3.1 节的 92 个功能项均按 M10 统计。
- 原报告的 Java 对照覆盖 WordCount 黄金结果、KeyGroup 固定向量和 M3 WordCount 基准。M12 的 Queryable State 测试另核对了 Java 消息体与异常序列化样本，未进行 Java 集群端到端互通验证。
