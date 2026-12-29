# Rust-Flink 产品文档

Rust-Flink 是对标 Apache Flink 2.0.0 的纯 Rust 流批一体计算引擎。你可以用同一套流处理模型汇总昨天的订单文件，也可以持续消费今天的交易，在每笔支付到达时更新门店销售额。

**[快速入门与本地安装](try-flink/local_installation.md)**　从源码构建，启动本地集群，在官方 Web UI 中查看第一个作业。只想先试一条查询，可以直接使用内嵌 SQL 客户端。

[安排十分钟体验](try-flink/index.md) · [跟着实例学流处理](learn-flink/overview.md) · [了解引擎如何运行作业](concepts/overview.md)

> **Rust-Flink 说明 / 兼容边界**：启动集群、执行原生 Rust 作业和 SQL、访问官方 Apache Flink 2.0.0 Web UI 均无需 JDK。只有提取执行计划或运行存量 Java Flink 2.0.0 JAR 时需要 JDK 17+。需要执行的 Java 用户字节码由进程外 JVM Worker 隔离运行。

![Rust-Flink 产品全景能力图](./assets/diagrams/01-product-overview.png)

## 核心特性

| 流批一体 | 有状态计算 | 事件时间分析 |
| --- | --- | --- |
| 用有界输入回放历史数据，再用持续到达的事件更新结果。[比较两种执行模式](learn-flink/datastream_api.md) | 按业务键保存累计值，关联来自不同流的记录。[关联订单与发货记录](learn-flink/etl.md) | 按事件发生时间划分窗口，用水位线决定何时输出。[按小时统计销量](learn-flink/streaming_analytics.md) |

| 数据接入 | 状态恢复 | 集群运行 |
| --- | --- | --- |
| 通过动态表读写文件、消息队列与关系型/列族数据库，按需启用异步缓存维表关联或数据生成源联调 SQL。[选择连接器](connectors/overview.md) · [维表关联](connectors/datastream/lookup.md) | 用检查点应对故障，用保存点安排停机和恢复。[演练故障转移](learn-flink/fault_tolerance.md) | 在独立集群、YARN 或 Kubernetes 上运行作业，通过 Web UI 查看任务槽和执行进度。[了解集群架构](concepts/flink-architecture.md) |

![Rust-Flink 集群概览与原版 Web UI 总览](./assets/screenshots/standalone_webui_overview.png)

## 按任务查找文档

| 栏目 | 适合你的任务 | 入口 |
| --- | --- | --- |
| 1. 体验 Rust-Flink | 在本机启动服务，运行 SQL、原生作业或已有 JAR | [体验导览](try-flink/index.md) · [本地安装](try-flink/local_installation.md) |
| 2. 实战教程 | 从一条数据流开始，逐步加入状态、时间窗口和容错 | [教程路线图](learn-flink/overview.md) |
| 3. 核心概念 | 理解状态如何分区、时间如何推进、任务如何调度 | [概念总览](concepts/overview.md) · [有状态流处理](concepts/stateful-stream-processing.md) · [及时流处理](concepts/time.md) |
| 4. 应用开发 | 选择编程接口，了解现有应用的接入方式 | [DataStream API](dev/datastream/overview.md) · [DataStream API V2](dev/datastream-v2/overview.md) · [Table API 与 SQL](dev/table/overview.md) · [Java JAR](dev/java-jar/overview.md) · [Python](dev/python/overview.md) |
| 5. 连接器 | 确认源、汇与维表支持的格式、必填参数及读写语义 | [连接器总览](connectors/overview.md) · [Kafka](connectors/datastream/kafka.md) · [Pulsar](connectors/datastream/pulsar.md) · [JDBC](connectors/datastream/jdbc.md) · [CDC](connectors/datastream/cdc.md) · [HBase](connectors/datastream/hbase.md) · [Lookup 维表](connectors/datastream/lookup.md) · [MongoDB](connectors/datastream/mongodb.md) · [Elasticsearch](connectors/datastream/elasticsearch.md) · [文件系统](connectors/datastream/filesystem.md) · [DataGen](connectors/datastream/datagen.md) · [Socket](connectors/datastream/socket.md) · [数据格式](connectors/table/formats.md) |
| 6. 部署与配置 | 搭建集群，分配资源，查找配置项 | [独立集群](deployment/resource-providers/standalone.md) · [内存配置](deployment/memory/setup_mem.md) · [内存调优](deployment/memory/mem_tuning.md) · [配置参考](deployment/config.md) |
| 7. 运维与监控 | 检查恢复进度，定位资源不足和运行异常 | [检查点](ops/state/checkpoints.md) · [监控指标](ops/monitoring/metrics.md) · [故障排查](ops/debugging/troubleshooting.md) |
| 8. 内部原理 | 进一步了解运行时如何组织和执行计算 | [原理总览](internals/overview.md) |

> **Rust-Flink 说明 / 兼容边界**：使用变更数据捕获（CDC）前，请核对数据库协议。PostgreSQL CDC 使用原生 WAL 逻辑复制协议和 `pgoutput`，已在 PostgreSQL 17 上验证。MySQL 协议族 CDC 支持 MariaDB 11.x 与 MySQL 经典认证及 Binlog 协议，暂不支持 Oracle MySQL 8.x 原生 `caching_sha2_password` 认证和第二版行变更事件（v2 Rows Event）。
