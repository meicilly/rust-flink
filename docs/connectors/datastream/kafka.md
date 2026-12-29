# DataStream Kafka 连接器（KafkaSource / KafkaSink）

## 概述

`KafkaSource` 通过 Source V2 接口按主题分区读取记录，`KafkaSink` 通过 Sink V2 接口按事务写入记录。将源、写入器和提交器接入检查点协调器后，可以把输入位点和待提交事务保存在同一个检查点中。检查点发布后再提交事务，恢复时从已保存的位点继续读取。

> **适用范围**　M7 全阶段正式签收（2026-12-27）。本页的精确一次（Exactly-Once）语义针对下述测试 broker 和故障恢复用例。`tcp://` 端点使用换行分隔的 JSON，不支持 Kafka 二进制协议，无法连接真实 Kafka 集群。

### 选择测试 broker

[`KafkaBroker`](../../../crates/flink-connectors/src/kafka/mod.rs) 保存分区日志、事务状态和消费组位点。`KafkaRecord` 包含主题分区、位点、可选的键、消息值和可选的时间戳。

| 用法 | 行为 |
| --- | --- |
| `KafkaBroker::new()` | 新建独立的内存 broker。克隆该实例可在源和汇之间共享状态。 |
| `KafkaBroker::connect("mem://m7-sql")` | 按名称取得进程内共享的 broker。可以通过 `register` 将已有实例绑定到名称。 |
| `KafkaBroker::connect` 传入 `tcp://` 端点 | 若名称尚未注册，通过 TCP 向指定地址发送 JSON 请求。对端可用 `serve_connection` 处理一次请求。 |

除已注册的名称外，只有 `tcp://` 前缀会触发网络连接。直接填写主机名和端口会得到以该字符串命名的内存 broker。

## 用法示例

下面的示例改编自 [`kafka_transactions_and_recovery`](../../../crates/flink-connectors/src/connector_tests.rs)。先向 `events` 的分区 0 写入两条记录，验证预提交的记录对 `read_committed` 不可见。然后读取第一条记录，保存分片并从下一条记录恢复。

```rust
use flink_connectors::*;

fn main() -> rh_common_error::Result<()> {
    let broker = KafkaBroker::new();
    let partition = KafkaTopicPartition::new("events", 0);
    let sink = KafkaSink::new(broker.clone());
    let mut writer = sink.create_writer()?;
    let mut committer = sink.create_committer()?.unwrap();

    for i in 0..2 {
        writer.write(&KafkaRecord::new("events", 0, vec![i]), None)?;
    }
    let mut batch = [CommitRequest::new(writer.prepare_commit()?.remove(0))];
    assert!(broker.read_committed(&partition, 0)?.is_empty());
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::Committed);
    committer.commit(&mut batch)?;
    assert_eq!(batch[0].status, CommitStatus::AlreadyCommitted);
    assert_eq!(broker.read_committed(&partition, 0)?.len(), 2);

    let source = KafkaSource::new(broker, "events").with_boundedness(true);
    let mut reader = source.create_reader()?;
    source
        .create_enumerator()?
        .handle_split_request(0)?
        .assign_to(&mut reader)?;
    let mut output = CollectingReaderOutput::new();
    reader.poll_next(&mut output)?;
    let splits = reader.snapshot_state(1)?;
    assert_eq!(splits[0].offset, 1);

    let mut restored = source.restore(splits)?;
    restored.notify_no_more_splits()?;
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::MoreAvailable);
    assert_eq!(output.records[1].value.value, [1]);
    assert_eq!(restored.poll_next(&mut output)?, InputStatus::EndOfInput);
    Ok(())
}
```

示例只有一个分区，快照时已没有待分配的分片。这里直接调用 `commit` 是为了演示事务可见性。要使提交与输入位点一致，请使用[检查点与两阶段提交](#检查点与两阶段提交)中的接入方式。

## KafkaSource

### 分区与读取范围

[`KafkaSource::new`](../../../crates/flink-connectors/src/kafka/kafka_source.rs) 默认创建无界源。`create_enumerator` 查询指定主题当时已有的分区，为每个分区生成一个 `KafkaPartitionSplit`，由[分片队列](../../../crates/flink-connectors/src/common.rs)响应读取器的分片请求。

| 分片字段 | 含义 |
| --- | --- |
| `topic_partition` | 由主题和分区号组成的 `KafkaTopicPartition`。分片的 `split_id()` 不随位点变化。 |
| `offset` | 下一条未读记录的位点。新枚举的分片从 0 开始。 |
| `end` | 不包含在读取范围内的结束位点。无界模式为 `None`。调用 `with_boundedness(true)` 时，枚举器将当时的分区长度作为结束位点。 |

`KafkaReader::poll_next` 轮询已分配的分片，每次最多输出一条记录及其时间戳。只有 `collect` 成功后才推进位点。到达 `end` 的分片会从队列移除。无界分片暂时没有数据时会保留在队列中。

成功输出记录时返回 `InputStatus::MoreAvailable`。暂无数据时返回 `NothingAvailable`。收到 `notify_no_more_splits` 且分片队列已空时返回 `EndOfInput`。枚举器不会定期重新发现新增分区。

### 位点快照与恢复

直接使用 [Source V2](../../../crates/flink-connectors/src/source.rs) 时，请为同一个检查点保存以下两部分状态。

| 快照 | 保存的内容 | 恢复方式 |
| --- | --- | --- |
| `enumerator.snapshot_state(checkpoint_id)` | 尚未分配的分片队列。 | `source.restore_enumerator(state)` 按原顺序重建队列。 |
| `reader.snapshot_state(checkpoint_id)` | 该读取器尚未读完的分片，包括各自的 `offset` 和 `end`。 | `source.restore(splits)` 创建新的 `KafkaReader` 并调用 `add_splits`。 |

`KafkaSource::restore` 只恢复读取器持有的分片。手动恢复时，在确认没有更多分片后，还需调用 `notify_no_more_splits`。

使用 [`SourceOperator`](../../../crates/flink-streaming-runtime/src/operators/source_operator.rs) 时，`SourceSnapshot` 同时保存枚举器状态、已分配分片、水位线和空闲状态，还会记录是否已分配完所有分片、输入是否结束。`restore_state` 按快照恢复这些状态。协调器调用 `reset_to_checkpoint` 时，还会检查快照的检查点编号和子任务标识是否匹配。

## KafkaSink

[`KafkaSink`](../../../crates/flink-connectors/src/kafka/kafka_sink.rs) 提供 `KafkaSinkWriter` 和 `KafkaCommitter`。写入器负责缓冲和预提交，提交器负责结束已预提交的事务。

1. `write` 将记录加入写入器的缓冲区。传入的时间戳优先于记录自带的时间戳。`flush` 不发布记录。
2. `prepare_commit` 将非空批次交给 broker 暂存，清空本地缓冲区，返回的列表中只有一个 `KafkaCommittable`，其中保存了 `transaction_id`。空批次返回空列表。
3. 将待提交项包装为 [`CommitRequest`](../../../crates/flink-connectors/src/sink.rs)，交给 `KafkaCommitter::commit`。首次提交后状态为 `Committed`。重放相同事务时为 `AlreadyCommitted`，日志中不会再次追加该批记录。
4. 若要放弃已预提交的事务，调用 `KafkaCommitter::abort`。已中止的事务不能再提交。`KafkaSinkWriter::abort` 只清空尚未预提交的本地记录。

## 检查点与两阶段提交

[流执行运行时](../../../crates/flink-streaming-runtime/src/operators/mod.rs)提供 `SourceOperator`、`SinkWriterOperator` 和 `CommitterOperator`。在触发或恢复检查点之前，向实现了 [`CheckpointCoordinator`](../../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 的 `DefaultCheckpointCoordinator` 注册相应算子。恢复时应沿用原作业和算子的标识。

以下片段取自 [Kafka V2 恢复测试](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)。`input` 和 `output` 是两个内存 broker，`coordinator` 是已创建的协调器，`source_id`、`writer_id` 和 `committer_id` 是三个算子的 `OperatorID`。

```rust
use flink_connectors::{KafkaSink, KafkaSource, Sink};
use flink_streaming_runtime::operators::{CommitterOperator, SinkWriterOperator, SourceOperator};
use std::sync::{Arc, Mutex};

let source = Arc::new(Mutex::new(SourceOperator::new(
    source_id,
    KafkaSource::new(input.clone(), "orders").with_boundedness(true),
    0,
)));
let sink = KafkaSink::new(output.clone());
let writer = Arc::new(Mutex::new(SinkWriterOperator::new(
    writer_id, sink.create_writer()?,
)));
let rollback = sink.create_committer()?.unwrap();
let committer = Arc::new(Mutex::new(
    CommitterOperator::new(committer_id, sink.create_committer()?.unwrap())
        .with_rollback(move |_, batch| batch.iter().try_for_each(|tx| rollback.abort(tx))),
));
coordinator.register_source_operator(source.clone())?;
coordinator.register_sink_operators(writer.clone(), committer.clone())?;
```

注册后，协调器负责组织快照和两阶段提交（2PC）。测试中的调用方负责轮询源，将读出的记录交给写入器，并向协调器发送任务确认或拒绝消息。

### 预提交、完成与中止

1. **保存输入位点。** 触发普通检查点时，[协调器](../../../crates/flink-runtime-control/src/checkpoint/checkpoint_listener.rs)暂时阻止已注册的源继续发出记录。[`SourceCoordinator`](../../../crates/flink-runtime-control/src/checkpoint/source_coordinator.rs) 在同一把锁下取得枚举器和读取器的快照。
2. **预提交输出。** [`SinkWriterOperator`](../../../crates/flink-streaming-runtime/src/operators/sink_writer_operator.rs) 对同一个检查点只准备一次批次，依次调用 `flush(false)` 和 `prepare_commit`。[汇协调器](../../../crates/flink-runtime-control/src/checkpoint/sink_coordinator.rs)将 `CommittableBatch` 中的待提交项交给 `CommitterOperator`，保存写入器和提交器快照。此时 `read_committed` 仍看不到该批记录。
3. **发布检查点并提交。** 任务触发成功且收到全部所需确认后，协调器将算子状态一并写入检查点存储。发布成功后，`notify_checkpoint_complete` 通知源和汇。写入器清理已完成批次，提交器按检查点编号依次提交已获准的事务。
4. **处理中止。** 若任务拒绝、检查点超时或发布失败，协调器通过 `notify_checkpoint_aborted` 通知参与者。写入器移除该批次，提交器对尚未提交的事务调用已配置的回滚函数。源收到中止通知时不会自动回退位点。要重读这批输入，需从上一个已完成的检查点恢复。

通过 `SourceOperator::with_checkpoint_listener` 可以为枚举器和读取器设置完成和中止事件的回调。`restore_checkpoint` 会恢复源、写入器和提交器的状态，并让提交器重试已发布检查点中的待提交事务。写入器不会重新发送已封存的批次。如果上次提交已成功，但进程在记录结果前退出，broker 必须能识别重复提交。

### 回滚、重试和去重

[`CommitterOperator`](../../../crates/flink-streaming-runtime/src/operators/committer_operator.rs) 提供以下配置方法。

| 方法 | 作用 |
| --- | --- |
| `with_rollback` | 设置幂等回滚函数。默认没有外部回滚函数。上例对每个待提交项调用 `KafkaCommitter::abort`。 |
| `with_retry_policy` | 指定哪些提交错误可重试。默认匹配 `ErrorCode::Network`、`Rpc`、`Io` 和 `Backpressure`。`KafkaBroker` 的 TCP 传输错误映射为 `ErrorCode::Internal`，不在默认范围内。 |
| `with_transaction_id` | 对具有全局唯一事务标识的提交项启用跨检查点去重。已提交的标识随快照保存。默认在同一检查点内按提交项去重，重放时依赖连接器识别已提交事务。 |

可重试的批次只保留 `Pending` 请求。后续检查点完成或显式调用 `retry_pending_commits` 时，提交器先重试较早的批次。不可重试的提交错误会触发对剩余请求的回滚并阻止后续提交。提交阶段失败不会撤销已经发布的检查点。

另一个接入方式是通过 `register_committer` 注册[作业侧 `Committer`](../../../crates/flink-runtime-control/src/checkpoint/committer.rs)，在检查点仍打开时调用 `stage_committables`。该接口用 `retry_later` 标记需要重试的请求，用 `abort_pending` 回滚未完成的事务。下文的模拟服务回调测试使用这个接口，前面的算子示例使用 [Sink V2 的 `Committer`](../../../crates/flink-connectors/src/sink.rs)。

## 使用 SQL 读写 Kafka

[`KafkaDynamicTableFactory`](../../../crates/flink-connectors/src/kafka/kafka_dynamic_table_factory.rs) 将表中的一行编码为一条消息的值。以下语句接续[将生成的数据写入文件并回读](../table/overview.md#将生成的数据写入文件并回读)的示例，取自同一项集成测试。请在同一表环境中逐条执行。

```sql
CREATE TABLE events (id INT NOT NULL, name STRING) WITH (
  'connector' = 'kafka',
  'topic' = 'events',
  'properties.bootstrap.servers' = 'mem://m7-sql',
  'format' = 'json',
  'sink.delivery-guarantee' = 'exactly-once',
  'properties.group.id' = 'audit',
  'scan.startup.mode' = 'group-offsets'
);

INSERT INTO events SELECT * FROM files_parquet WHERE id > 4;

SELECT * FROM events;
SELECT * FROM events;
```

在空的测试 broker 上，第一次查询返回 `(5, 'name-5')` 和 `(6, 'name-6')`。扫描成功后，表源保存消费组 `audit` 的分区结束位点。没有新写入时，第二次查询返回空结果。

### 连接器选项

| 选项名 | 必填 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `connector` | 是 | 无 | 指定为 `kafka`。 |
| `topic` | 是 | 无 | 单个主题名。表源枚举该主题的分区，表汇写入分区 0。 |
| `properties.bootstrap.servers` | 是 | 无 | 共享 broker 名称或 `tcp://` 测试端点。 |
| `properties.group.id` | 否 | 无 | 非空的消费组标识。指定后，每次成功扫描都会保存各分区的结束位点。 |
| `scan.startup.mode` | 否 | 有消费组时为 `group-offsets`，否则为 `earliest-offset` | `earliest-offset` 从 0 开始。`latest-offset` 从本次快照末尾开始。`group-offsets` 要求配置消费组，未保存位点时从 0 开始。 |
| `sink.delivery-guarantee` | 否 | 未设置，直接追加 | 可取 `exactly-once`、`at-least-once` 或 `none`。 |
| `format` | 二选一 | 无 | 消息值的[格式](../table/formats/overview.md#与-sql-的集成)。例如 `json` 对应 `json.pretty`。 |
| `value.format` | 二选一 | 无 | 消息值的格式。例如 `json` 对应 `value.json.pretty`。 |

创建源或汇时，`format` 和 `value.format` 必须恰好指定一个。SQL 每次执行有界扫描，`latest-offset` 的起点与终点相同，本次查询不会等待新消息。

### SQL 汇的投递保证

`sink.delivery-guarantee` 设为 `exactly-once` 时，`write_rows` 将当前批次交给写入器，调用 `prepare_commit` 后立即提交。提交失败时会尝试中止事务并返回错误。省略此选项、指定 `at-least-once` 或 `none` 时，表汇逐条调用 `append`。

SQL 汇不等待流作业的检查点完成。消费组位点在源扫描成功时保存，与汇事务分开处理。重新执行同一条 `INSERT INTO` 可能再次写入相同数据。

## 与 Apache Flink 2.0.0 的兼容性

- 当前实现使用 Rust 的 Source V2 和 Sink V2 接口及测试 broker。内存日志随进程退出而丢失。检查点保存读取位置和待提交事务的标识，无法重建丢失的 broker 日志。
- `KafkaSource` 恢复的是分片位点。SQL 表源才按上述选项读写消费组位点。无界读取也只轮询已分配的分区。
- 下述多进程测试中的生产者 epoch 栅栏由测试夹具实现。测试没有启动实际部署的 TaskManager 或 Apache Kafka 集群。

## 验证

在工作区根目录执行以下命令。多进程故障恢复用例只在 Unix 平台编译。

```bash
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-it --test m7_connectors_and_sql_2pc_e2e
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-connectors
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-streaming-runtime
cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-runtime-control
```

### 检查点中止与磁盘恢复

[M7 集成测试](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs)中的 `kafka_v2_checkpoint_abort_and_disk_restore_deliver_exactly_once` 使用两个内存 broker、三个运行时算子和磁盘检查点。检查点 1 提交前两条记录，源快照保存 `offset = 2`、`end = 5`。检查点 2 预提交两条记录后被拒绝，测试再次提交该事务时得到错误。重建算子并从检查点 1 恢复后，检查点 3 提交剩余三条记录。测试逐条比对包含时间戳的全部五条输出。

### 多进程故障恢复

`kafka_2pc_multiprocess_taskmanager_sigkill_recovers_exactly_once` 使用[本地 TCP 模拟服务](../../../crates/flink-it/tests/m7/connectors_mock_server.rs)验证进程退出后的恢复过程。服务通过 JSON 行协议处理 `KafkaSource` 的 `Partitions` 和 `Read` 请求。汇端使用测试夹具的 `Client` 发送独立的事务请求。

1. 父进程充当 JobManager，运行 `DefaultCheckpointCoordinator` 和 `KafkaMockServer`。它重新执行同一个测试二进制文件，通过 `FLINK_IT_TM_CHILD_ROLE` 指定充当 TaskManager 的子进程角色。
2. 子进程从 `input` 读取记录，写入 `orders`。检查点 1 发布后提交前三条记录。检查点 2 的 `PREPARE_COMMIT` 成功后，父进程确认 `read_committed` 只能看到前三条记录，`read_uncommitted` 能看到全部六条。随后父进程在任务确认前调用 `kill` 终止子进程，并核对退出信号为 `SIGKILL`（信号 9）。
3. 新子进程从磁盘上的检查点 1 恢复，下一条输入位点为 3。使用同一个 `transactional_id` 重新初始化生产者后，`producer_id` 保持不变，`epoch` 加 1。模拟服务中止旧事务，并以 `PRODUCER_FENCED` 拒绝旧生产者的 `COMMIT_TX`。
4. 新子进程重读输入位点 3、4、5，完成检查点 2 后提交。旧事务预留的输出位点不再复用。`read_committed` 在位点 0、1、2、6、7、8 读到六条预期记录，零丢失、零重复。

### 其他相关测试

| 验证内容 | 测试 |
| --- | --- |
| [预提交可见性、重复提交和读取器恢复](../../../crates/flink-connectors/src/connector_tests.rs) | `kafka_transactions_and_recovery` |
| [值格式与消费组位点](../../../crates/flink-connectors/src/connector_tests.rs) | `kafka_table_formats_and_group_offsets` |
| [模拟服务的事务隔离和生产者栅栏](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `kafka_mock_server_enforces_2pc_read_committed_and_epoch_fencing` |
| [稳定读取范围和消费组隔离](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `kafka_mock_server_tracks_stable_offsets_and_consumer_groups` |
| [协调器完成与中止回调](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `m7s2_baseline_checkpoint_coordinator_2pc_callbacks_with_kafka_mock` |
| [文件表写入 Kafka JSON 并回读](../../../crates/flink-it/tests/m7_connectors_and_sql_2pc_e2e.rs) | `sql_datagen_round_trips_filesystem_formats_and_kafka_json` |
| [仅重试未完成的请求](../../../crates/flink-streaming-runtime/src/tests/operators.rs) | `partial_success_only_retries_pending_requests_in_order_even_after_restart` |
| [跨检查点去重](../../../crates/flink-streaming-runtime/src/tests/operators.rs) | `global_transaction_ids_survive_recovery_and_duplicate_delivery_across_checkpoints` |
| [提交失败后保留已发布的检查点](../../../crates/flink-runtime-control/src/tests/checkpoint/operators.rs) | `fatal_v2_commit_fails_the_trigger_without_revoking_a_durable_checkpoint` |

## 相关文档

- [动态表连接器与工厂绑定](../table/overview.md)
- [格式](../table/formats/overview.md)
- [DataStream 文件连接器](file.md)
- [检查点与容错](../../ops/state/checkpoints.md)
- [flink-connectors 模块与接口参考](../../internals/crates-reference.md#flink-connectors)
- [flink-streaming-runtime 模块与接口参考](../../internals/crates-reference.md#flink-streaming-runtime)
