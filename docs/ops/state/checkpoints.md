# 检查点与容错

## 概述

检查点（Checkpoint）记录作业在某一时刻的计算状态和输入位置。例如，按键求和时，数据源保存下一条待读记录的位置，求和算子保存各个键的累计值。发生故障后，任务从同一个已完成的检查点恢复，再重放此后处理过的记录。

[状态后端](state_backends.md)负责管理运行中的状态并生成快照。检查点存储负责保存快照数据和元数据，以便在恢复时找到这些状态。有关任务和数据交换的介绍，请参阅 [Rust-Flink 架构](../../concepts/flink-architecture.md)。

> **适用范围**　M9 全阶段已正式签收。多通道 `OneInputStreamTask` 已支持在非对齐检查点中[持久化和回放通道状态](#非对齐检查点与通道状态)。[Standalone 集群](../../deployment/resource-providers/standalone/overview.md)中的 `DistributedJobSpec` 并行计数作业没有输入分区，仍使用默认对齐模式。下文的多通道求和与进程崩溃场景来自故障恢复测试。
>
> M2 已签收，覆盖分布式计数作业和对齐期间的故障恢复。M3（含 M3-Step1 与 M3-Step2）已签收（2026-12-27 04:44 PST），涵盖保存点独立持久化、跨并行度恢复，以及非对齐检查点的在途缓冲区快照、编解码和反压回放。

## 触发检查点

在分布式计数作业运行期间，Rust 客户端可以调用 `client.trigger_checkpoint(job_id).await?`。调用成功后返回已完成的检查点 ID。通过 `client.query_job_status(job_id).await?` 可以查看已完成的 ID 列表 `completed_checkpoints` 和最近一次部署使用的 `restored_from_checkpoint`。

[`DefaultCheckpointCoordinator`](../../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 为一个作业协调检查点。一次检查点按以下步骤完成。

1. 协调器分配检查点 ID，创建 `PendingCheckpoint`，按[对齐策略](#非对齐检查点与通道状态)向执行计划中 `tasks_to_trigger` 指定的任务发送屏障。
2. `tasks_to_ack` 中的任务提交快照和指标。协调器按 `ExecutionAttemptID` 收集确认，允许乱序到达。同一次执行尝试重复确认只计一次。
3. 所有触发调用成功且所需确认全部到齐后，协调器将检查点写入 `CompletedCheckpointStore`。写入成功后，协调器异步通知 `tasks_to_commit_to` 中的任务，并将完成结果返回给调用方。

触发调用失败、任务拒绝、检查点超时或存储写入失败时，协调器中止本次检查点，并向接收完成通知的任务发送中止通知。尚未完成的检查点不能作为恢复起点。

### 周期与超时

在 Rust 代码中，可以用 `CheckpointCoordinatorConfig` 配置协调器。下表列出默认值。这些字段不属于集群的 TOML 配置项。

| 字段 | 默认值 | 说明 |
| --- | --- | --- |
| `alignment` | `CheckpointAlignment::Aligned` | 决定普通检查点的初始屏障模式，以及是否在对齐超时后转为非对齐。 |
| `checkpoint_interval` | 60 s | 调用 `start_checkpoint_scheduler()` 后，每隔一个周期尝试触发一次。启动时要求间隔大于 0。 |
| `checkpoint_timeout` | 600 s | 单次检查点的超时时间，必须大于 0。 |
| `min_pause_between_checkpoints` | 0 s | 上一次完成后，至少等待这么长时间才能周期触发。手动触发不受此限制。 |
| `max_concurrent_checkpoints` | 1 | 允许同时进行的检查点数，必须大于 0。达到上限后，新的触发请求会被拒绝。 |
| `tolerable_failed_checkpoints` | 0 | 供作业失败策略使用。协调器记录失败次数，当前不会根据此值自动判定作业失败。 |

在 Tokio 运行时中，调用 `start_checkpoint_scheduler()` 和 `stop_checkpoint_scheduler()` 可以启动和停止周期调度。调用 `trigger_checkpoint(false)` 可以手动触发一次检查点。

[分布式计数作业](../../../crates/flink-runtime-control/src/distributed.rs)将 `checkpoint_timeout` 设为 5 s，其余字段沿用默认值。JobMaster 没有启动周期调度器。设置 `checkpoint.dir` 只会改变存储位置。

## 检查点存储

常驻 JobManager 在收到作业提交请求时，为该作业创建独立的存储。两种存储最多各保留 2 个已完成的检查点。

| JobManager 配置 | 存储 | 适用范围 |
| --- | --- | --- |
| 未设置 `checkpoint.dir` | `StandaloneCompletedCheckpointStore` | 保存在 JobManager 内存中。JobManager 仍在运行时可以恢复失败的计数任务，进程退出后这些检查点丢失。 |
| 设置了 `checkpoint.dir` | `FsCompletedCheckpointStore` | 使用 `LocalFileSystem`，按作业写入 `<checkpoint.dir>/<job_id>/`。重新打开同一目录可以找回有效的检查点。 |

例如，要将检查点保存在 JobManager 工作目录下的 `checkpoints` 中，在传给 JobManager 的 TOML 文件中添加以下配置。

```toml
checkpoint.dir = "./checkpoints"
```

也可以使用本地绝对路径或绝对 `file://` 路径。有关配置文件的加载方式，请参阅[配置参考](../../deployment/config.md)。

### 目录结构

下面是一个作业使用文件系统状态流时可能看到的目录结构。`<base>` 表示作业专属目录。

```text
<base>/
├── _index
├── shared/
├── taskowned/
├── chk-1/
│   └── _metadata
└── chk-2/
    ├── _metadata
    └── <独占状态文件>
```

[`FsCheckpointStorageAccess`](../../../crates/flink-state/src/filesystem/fs_checkpoint_storage.rs) 管理状态流。使用默认位置时，`chk-<id>/` 存放本次检查点独占的文件，`shared/` 存放可复用的文件，`taskowned/` 存放由任务持有的文件。非空状态不超过 `file_state_threshold` 字节时内联到句柄中。超过阈值后写入临时文件，同步并关闭文件后再重命名。空流不产生句柄。

> **M7-Step1 已签收**　`crates/flink-state/src/filesystem/`（现拆分为 `mod.rs`、`fs_checkpoint_storage.rs` 和 `fs_state_output_stream.rs`）新增了基于 `flink_filesystems::FileSystemRegistry` 的 `FsCheckpointStorage`，通过 `create_access` 可在 `mem://`、`file://` 及已注册的 `hdfs://`、`s3://`、`s3a://`、`oss://` [文件系统](../../deployment/filesystems/overview.md)上读写检查点和保存点，状态文件仅在输出流成功关闭时发布，读取时校验长度和文件名中的 CRC32。

[`FsCompletedCheckpointStore`](../../../crates/flink-state/src/checkpoint_store.rs) 先发布 `chk-<id>/_metadata`，再为新增的 ID 更新 `_index`。前者记录作业 ID、检查点 ID、时间戳和各算子子任务的状态句柄等信息，后者记录作业 ID 和保留的检查点 ID。两个文件均带有 CRC32 校验，各自通过同目录的临时文件、同步和重命名发布。

分布式计数任务没有输入分区。`TcpTaskExecutorGateway` 在触发请求中只传递执行尝试 ID 和检查点 ID。执行器在同一把锁的保护下更新和读取计数器，将下一次要累加的数和当前累计值作为内联算子状态保存。因此，这类作业的目录中可以只有 `_index` 和各检查点的 `_metadata`。

## 保留和清理检查点

保留上限按检查点 ID 计算。即使确认乱序到达，也只保留 ID 最大的几个检查点。例如，在[计数作业恢复测试](../../../crates/flink-runtime-control/src/tests/distributed.rs)中，检查点 3 中止，作业报告中可见 `[1, 2, 4]`。由于保留数为 2，存储中只留下 2 和 4。通过 Rust API 创建存储时，`max_retained` 必须至少为 1。

文件系统存储淘汰检查点时，递归删除对应的 `chk-<id>/` 目录，保留 `shared/` 和 `taskowned/`。不要根据单个检查点的淘汰情况删除共享文件，其他检查点仍可能引用它们。

- 对于已知中止的检查点，可调用 `cleanup_aborted_checkpoint(id)`。已保留的检查点和已识别的保存点会受到保护。
- `cleanup_expired_checkpoints()` 重新核对本地目录和元数据，并将未保留的不完整目录纳入清理范围。普通恢复会跳过这类目录。
- 显式调用文件系统存储的 `shutdown(true)` 会保留磁盘数据。`shutdown(false)` 会删除存储中保留的检查点目录和 `_index`。常驻计数作业结束时会释放任务槽，结束流程没有调用 `shutdown(false)`。

## 从检查点恢复

### 选择可用的检查点

`FsCompletedCheckpointStore::new` 会调用 `recover()`。重新打开本地存储时，即使进程上次在发布元数据和更新索引之间退出，也可以从目录中找回已写完的检查点。

1. 扫描作业根目录和 `chk-<id>/` 目录，清理遗留的 `.tmp` 文件。合并扫描得到的 ID 和 `_index` 中可以解码的 ID。
2. 按 ID 从大到小读取 `_metadata`。跳过元数据缺失、截断、校验失败、作业 ID 不符或检查点 ID 与目录不符的条目。其他 I/O 错误会返回给调用方。
3. 按保留上限选出有效检查点。索引缺失或过期且与恢复结果不一致时，重新写入 `_index`。本地索引损坏时，即使没有有效检查点，也会重建索引。
4. `latest_checkpoint()` 返回 ID 最大的有效检查点。没有有效检查点时返回 `None`。

例如，[崩溃恢复测试](../../../crates/flink-state/tests/checkpoint_store.rs)保留了完整的 `chk-1` 和 `chk-2`，将 `chk-3/_metadata` 和 `_index` 截断，并留下 4 个临时文件。重新打开存储后，4 个临时文件被清理，索引恢复为 `[1, 2]`，最新的有效检查点为 2。

要连同 `shared/` 和 `taskowned/` 下的临时文件一起清理，可在其他写入进程启动前调用 `FsCheckpointStorageAccess::cleanup_temp_files()`。临时文件保护只跟踪当前进程中仍然打开的文件。

> **注意**　自动回退依据的是元数据。恢复索引时不会逐一读取所有被引用的状态文件，缺失或损坏的数据文件仍可能导致后端恢复失败。用 `resolve_checkpoint` 指定检查点目录或 `_metadata` 路径时，读取失败会直接报错，不会搜索更早的检查点。

### TaskManager 故障

[`RestartPipelinedRegionFailoverStrategy`](../../../crates/flink-runtime-control/src/failover.rs) 从发生故障的任务所在的流水线区域开始，沿下游查找受影响的消费者。对于上游输入，只有分区不可用时才需要将生产者所在的区域也纳入重启范围。可重复消费且未标记为不可用的 `Blocking` 分区可以复用。仍处于 `Created` 状态的任务不计入重启集合。

分布式计数作业的每个子任务都是一个独立区域。执行器心跳超时后，ResourceManager 移除该执行器并通知 JobMaster。JobMaster 中止进行中的检查点，为受影响的任务申请槽位并重新部署。其他区域可以继续运行。没有可用检查点时，重新部署的计数任务从初始值 `(1, 0)` 开始。剩余槽位不足导致重新部署失败时，作业会失败。

### JobManager 重启

使用文件系统存储时，重新启动 JobManager 和 TaskManager，确保 JobManager 能访问原来的目录。等待执行器注册后，使用相同的 `JobID`、并行度和原作业参数重新提交 `DistributedJobSpec`。JobManager 不会自动重新提交作业。

部署时，JobMaster 按算子 ID 和子任务索引取出最新检查点中的状态，检查子任务数与并行度是否一致。新的检查点 ID 从已恢复的最大 ID 加 1 开始。可以通过 `restored_from_checkpoint` 核对恢复结果。

## 对齐检查点和非对齐检查点

### 对齐检查点（Aligned Checkpoint）

[`SingleCheckpointBarrierHandler`](../../../crates/flink-streaming-runtime/src/barrier.rs) 跟踪每条打开的输入通道。以通道 A 和 B 为例，假设同一个键的初始累计值为 0。

| 到达顺序 | 处理结果 |
| --- | --- |
| A 送来 2，随后送来检查点 1 的屏障 | 累计值变为 2，暂停消费 A。 |
| A 又送来 100，B 送来 3 | 100 在 A 上等待，B 仍可消费，累计值变为 5。 |
| B 送来检查点 1 的屏障 | 所有打开的通道都已收到屏障，触发快照并恢复消费。 |
| 处理 A 上等待的 100 | 运行中的累计值变为 105。从检查点 1 恢复时，累计值为 5。 |

这个例子来自[单输入流任务测试](../../../crates/flink-streaming-runtime/src/tests/task.rs)。同一通道的重复屏障不会重复计数。分区结束后，处理器不再等待该通道。收到当前检查点的取消标记或更大 ID 的屏障时，处理器会中止尚未完成的对齐，并释放被阻塞的通道。

### 对齐期间发生故障

[多进程故障恢复测试](../../../crates/flink-it/tests/m2_distributed_failover.rs)在 Unix 上启动测试程序自身的三个子进程，分别承担一个 JobManager 和两个 TaskManager 的职责。两个数据源通过 TCP 向两个按键求和的任务发送记录。检查点 1 保存两个输入位置 `[43, 57]` 和对应的累计值。

- 在检查点 1 之后强制终止一个工作进程，测试检查未提交的记录能否在存活进程上重放。
- 在检查点 2 对齐期间发送 `SIGKILL`，测试检查进行中的检查点能否中止，并从检查点 1 恢复。

两种场景都要求在存活进程上重启同一区域的 4 个任务，重放至输入位置 `[128, 139]`，逐键核对最终结果。这里验证的 Exactly-Once 语义只覆盖该测试的可重放输入和键控求和状态，不能据此推断任意外部输出端也有相同保证。

### 非对齐检查点（Unaligned Checkpoint）

反压时，屏障可能排在大量数据之后。非对齐检查点允许任务在收到第一个屏障时就固定算子状态，把尚未处理的屏障前数据作为通道状态一起保存。这样可以缩短等待对齐的时间，代价是要多写入和回放在途数据。

沿用上面的求和例子。假设 A 的屏障到达时，算子已经处理了 2，B 的 3 还在途中。非对齐快照保存累计值 2，并把 B 的 3 记入通道状态。恢复时先回放 3，累计值就回到 5。A 上屏障之后的 100 不属于这次通道快照。

[网络层](../../../crates/flink-network/src/lib.rs)的 `PipelinedSubpartition`、`PipelinedResultPartition` 和 `RemoteInputChannel` 提供 `snapshot_inflight_buffers` 和 `restore_inflight_buffers`。快照按消费顺序复制队列中尚未消费的数据缓冲区，排除事件。恢复时，重放数据排在实时数据之前。

[`TcpShuffleEnvironment`](../../../crates/flink-network/src/tcp/environment.rs) 可以按逻辑通道分别收集输入和输出队列，返回 `TcpInflightBuffers`。恢复时先部署对应的分区和输入门，再恢复缓冲区，最后请求实时输入。各队列分别加锁，跨通道的一致性仍需由屏障协调。

[`TcpInflightBuffers`](../../../crates/flink-network/src/tcp/inflight.rs) 支持确定性二进制编解码和 CRC32 校验。[M3 集成测试](../../../crates/flink-it/tests/m3_unaligned_and_savepoint.rs)在反压下显式保存和重放 TCP 输入、输出队列。下面介绍 M9 中流任务如何把输入和输出通道状态纳入检查点。

## 非对齐检查点与通道状态

在 Rust 代码中，用 `CheckpointCoordinatorConfig.alignment` 选择普通检查点的策略。[`CheckpointAlignment`](../../../crates/flink-runtime-control/src/checkpoint/checkpoint_coordinator.rs) 有三种取值。

| 取值 | 协调器与任务的行为 |
| --- | --- |
| `CheckpointAlignment::Aligned`（默认） | 发送 `BarrierOptions::Aligned`，任务等待所有打开的输入通道对齐后触发快照。 |
| `CheckpointAlignment::Unaligned` | 直接发送 `BarrierOptions::Unaligned`，任务在首个非对齐屏障到达时开始记录通道状态并触发快照。 |
| `CheckpointAlignment::AlignedWithTimeout(delay)` | 延迟为正时先对齐，从分发屏障时开始计时。到期后，若检查点仍在进行且确认尚未收齐，协调器将它转为非对齐并通知有网关的参与任务。`AlignedWithTimeout(Duration::ZERO)` 等同于 `Unaligned`。 |

**保存点强制对齐。** 对 `CheckpointType::Savepoint`，协调器始终选择 `Aligned`，包括 `stop_with_savepoint`。普通检查点切换模式不会重置或延长 `checkpoint_timeout`，这个总时限到期会中止检查点。[协调器测试](../../../crates/flink-runtime-control/src/tests/checkpoint/unaligned.rs)验证了对齐等待 1 s 后切换、总计 3 s 时中止，以及普通检查点非对齐时保存点仍对齐。

### 反压下屏障何时可以越过数据

[`SingleCheckpointBarrierHandler`](../../../crates/flink-streaming-runtime/src/barrier.rs) 收到首个非对齐屏障时，依次发出 `StartChannelState` 和 `Trigger`。调用 `aligned_checkpoint_timeout(id)` 也可切换同一 ID 的待对齐检查点，恢复已阻塞的通道。只有屏障预告时还不会触发快照。其余打开的通道都收到屏障或结束后，处理器发出 `StopChannelState`。

- **本地输入队列**　[`OneInputStreamTask::poll_next_input`](../../../crates/flink-streaming-runtime/src/task.rs) 选择优先事件时，只检查队列中第一个不属于 `TaskInput::Element` 的事件。如果它是非对齐屏障，或与当前正在记录通道状态的检查点 ID 相同的屏障，就可以越过前面的元素。屏障不能通过这条优先路径越过更早的控制事件。
- **网络输入门**　`CheckpointedInputGate` 根据屏障预告中的通道和序号调用 `convert_to_priority_event`。已处于非对齐模式时可立即请求提升优先级，正在对齐时先记下预告，切换后再请求提升。实际提升由底层输入通道执行。
- **流水线输出**　[`PipelinedResultPartition`](../../../crates/flink-network/src/pipeline.rs) 将非对齐屏障作为优先事件广播。即使输出缓冲池已满，也能用独立缓冲区封装已缓存的尾部数据，让屏障先于普通数据送达。任务把各子分区尚未消费的数据缓冲区，以及配置了输出序列化器时尚未发出的元素，一并写入输出通道状态。

### 通道状态如何写入检查点

[`OneInputStreamTask` 的通道配置](../../../crates/flink-streaming-runtime/src/task/channel_state.rs)决定如何保存和恢复在途数据。用 `set_channel_state_storage` 为算子和通道指定 `FsCheckpointStorage`，用 `set_channel_serializers` 配置带类型的输入和输出。要接入网络输出，需在 `restore` 前用 `set_output_partition` 绑定 `PipelinedResultPartition`。未配置输出序列化器时，任务把本地输出列表视为已交付的数据，不将它复制到通道快照。

1. **按通道记录输入。** 每条输入通道有一个 [`ChannelStatePersister`](../../../crates/flink-streaming-runtime/src/channel/channel_state_persister.rs)。`start_persisting` 可接收已知被屏障越过的缓冲区，即使该通道已经看见屏障，也会先提交这批数据。记录期间，`maybe_persist` 只追加数据缓冲区。各通道在收到自己的屏障时分别停止追加。任务按屏障原来在队列中的位置区分屏障前后的元素，标记已复制的元素，避免正常处理时对同一检查点重复记录。
2. **异步写入两个方向。** [`ChannelStateWriter`](../../../crates/flink-state/src/snapshot.rs) 通过 `add_input_data` 和 `add_output_data` 接收缓冲区，分别用 `finish_input` 和 `finish_output` 结束写入。[`ChannelStateWriterImpl`](../../../crates/flink-streaming-runtime/src/channel/channel_state_writer_impl.rs) 先复制内容，避免在存储 I/O 期间占用网络缓冲池。每个检查点的工作线程按提交顺序处理请求，输入和输出各自按需写一条独占流。每条有数据的逻辑通道都有自己的偏移量表，同一方向的句柄共享底层流。
3. **合并快照并确认。** 首个屏障触发快照时，输出侧可以先结束。输入侧仍在记录时，`wait_for_checkpoint(id)` 返回 `None`，任务可以继续处理其他通道的屏障。内部函数 [`with_channel_state`](../../../crates/flink-streaming-runtime/src/snapshot.rs) 等待算子快照和 `ChannelStateWriteResult` 中的两侧写入都成功，将句柄分别放入 [`OperatorSubtaskState`](../../../crates/flink-state/src/handles.rs) 的 `input_channel_state` 和 `result_subpartition_state`。任务提交确认后，[`PendingCheckpoint`](../../../crates/flink-runtime-control/src/checkpoint/pending_checkpoint.rs) 按算子和子任务索引收集状态。检查点中止时，写入器可以清理本次未提交的通道文件。

> **接入边界**　未显式设置写入器时，`OneInputStreamTask` 会按所配存储或流工厂创建写入器。单独使用 `CheckpointedInputGate` 时，需通过 `set_channel_state_writer` 接入输入侧，触发目标负责输出侧和领取写入结果。协调器通过 [`TaskExecutorGateway::aligned_checkpoint_timeout`](../../../crates/flink-runtime-control/src/gateway.rs) 通知切换，默认实现直接返回成功。执行器需转交通知或在任务端用 `set_alignment_timeout` 设置本地计时。常驻计数作业的 TCP 触发请求只携带执行尝试 ID 和检查点 ID。

### 崩溃后先回放通道状态

[`ChannelStateReader`](../../../crates/flink-streaming-runtime/src/channel/channel_state_reader.rs) 是 `SequentialChannelStateReaderImpl` 的类型别名。`read_input_data` 和 `read_output_data` 分别读取两侧的流。[解码器](../../../crates/flink-streaming-runtime/src/channel/serializer.rs)先校验 CRC32、版本、子任务、方向、偏移量和长度，指定 `for_checkpoint(id)` 时还核对检查点 ID。校验通过后按流中帧的顺序返回缓冲区，保留各输入通道原有的交错顺序。

`latest_task_restore` 从同一个已完成检查点中选出算子和通道状态。[`OneInputStreamTask::restore`](../../../crates/flink-streaming-runtime/src/task.rs) 先读出通道状态，将已保存的输出排在普通实时输出之前，再初始化并打开算子，逐条回放已解码的输入。**回放结束后才从任务队列消费实时输入**，包括调用 `restore` 前就已入队的记录。

Unix 端到端测试 [`unaligned_sigkill_replays_before_live_input`](../../../crates/flink-it/tests/m9_shuffle_unaligned_and_spillable_e2e.rs) 使用两条输入通道、一个输出子分区和只有一个 32 字节缓冲区的输出池。

1. 处理完 `1..=512` 时，输出池已满。任务将 `513..=1024` 入队，再放入通道 0 的非对齐屏障。输出端先读到屏障，算子状态仍为 512，检查点尚未就绪。再处理 64 条记录后，通道 1 的屏障到达，任务取得快照并确认检查点 1。
2. 检查点完成后，原进程继续处理到 1,152，随后被父进程用 `SIGKILL` 终止。新进程从检查点 1 取回 2 个输入通道句柄和 1 个输出子分区句柄，均指向非空文件。测试断言读出了至少 256 个输出缓冲区，并逐条核对 512 个输入缓冲区的通道和内容，值依次为 `513..=1024`。
3. 新进程在恢复前先把实时记录 1,025 入队。`restore` 返回时，算子状态为 1,024，输出恰为 `1..=1024`。随后才轮询到 1,025，继续处理至 2,048。父进程逐字节核对最终输出与 `1..=2048` 的大端编码完全一致，验证了本例中记录有序、无重复、无遗漏。

## 保存点与调整并行度（Rescale）

[保存点存储接口](../../../crates/flink-state/src/checkpoint_store/savepoint.rs)接收调用方提供的 `CompletedCheckpointPayload`。`FsCompletedCheckpointStore::save_savepoint` 将外部状态文件复制到指定目录，复用已经写在该目录中的文件，再发布带有 `CheckpointType::Savepoint` 标记的 `_metadata`。保存点不写入普通检查点的 `_index`，也不随普通检查点一起淘汰。`load_savepoint` 按目录读取，`dispose_savepoint` 校验类型后删除指定目录。

[`rescale_operator_states`](../../../crates/flink-state/src/rescale.rs) 在最大并行度固定的前提下，按各算子的目标并行度重新分配状态。键控状态按键组范围取交集，算子状态按 `SplitDistribute`、`Union` 和 `Broadcast` 的分配方式处理。存在在途通道状态时，不能改变该算子的并行度。[状态层测试](../../../crates/flink-state/tests/savepoint_rescale.rs)覆盖并行度从 2 到 4、从 4 到 2 和从 3 到 5 的恢复。

> **当前实现**　M3（含 M3-Step2）已签收（2026-12-27 04:44 PST）。[保存点](savepoints.md)支持独立持久化和状态重分配。协调器和 `DistributedClusterClient` 已提供 `trigger_savepoint` 和 `stop_with_savepoint`。常驻 [JobManager](../../../crates/flink-cluster/src/rest.rs) 已提供 `GET /overview`、`GET /jobs` 和 `POST /jobs/:id/savepoints`。RocksDB 和 ForSt 后端可通过 `restore_savepoint_shard` 按重新分配的键组恢复保存点状态。分布式计数作业的部署流程仍要求恢复时的子任务数与作业并行度一致。
