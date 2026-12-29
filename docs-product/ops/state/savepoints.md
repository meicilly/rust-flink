# Savepoint 运维指南

保存点（Savepoint）是由运维或开发人员按需显式触发的全局一致性作业状态快照。虽然底层快照机制与[检查点（Checkpoint）](checkpoints.md)同源，但保存点专为**有计划的运维操作**而设计——包括应用代码升级、Flink 集群迁移、调整作业并发度（扩缩容）、集群停机维护以及线上问题归档复现。

## 1. Savepoint 与 Checkpoint 的核心差异

在日常运维中，必须清晰区分检查点与保存点的职责与生命周期管理方式：

| 对比维度 | 检查点（Checkpoint） | 保存点（Savepoint） |
| --- | --- | --- |
| **触发主体** | 由引擎按作业配置的间隔周期性自动触发 | 由运维人员通过 `flink` CLI 或 REST API 显式触发 |
| **核心用途** | 应对节点宕机、网络抖动等非预期故障的自动恢复 | 计划停机、作业版本升级、并发度扩缩容、跨集群迁移 |
| **存储目录** | 写入 `checkpoint.dir/<job_id>/chk-<id>/` 并记录在 `_index` 中 | 写入用户指定的独立目标目录下的 `savepoint-<id>-<唯一后缀>/`，不写入 `_index` |
| **快照格式与屏障** | 支持全量或增量快照；支持对齐或非对齐屏障 | **始终强制屏障对齐**，并写出自包含的全量键组快照，确保可安全跨并行度重分配 |
| **保留与清理策略** | 受保留上限控制（默认保留最新 2 个），旧快照自动淘汰删除 | **永不自动淘汰**，作业取消或集群关闭后依然保留，由用户自行归档或清理 |
| **元数据标识** | `_metadata` 标记为普通检查点类型（含 CRC-32 校验） | `_metadata` 写入专属保存点类型标记（含 CRC-32 校验），加载与删除前均严格核验类型 |

## 2. 目录规划与前置约束

在触发保存点之前，请为保存点规划独立的持久化父目录（例如 `/var/lib/rust-flink/savepoints`），并确保满足以下条件：

1. **读写权限**：运行 `flink-jobmanager` 的系统用户必须对该目录拥有读、写和创建子目录权限（`rwx`）。
2. **多节点与高可用共享访问**：若计划在另一台 JobManager、备用主节点或新集群上从该保存点恢复作业，请将保存点目录挂载在所有相关节点均可访问的共享文件系统或对象存储路径上（详见[文件系统连接器与存储配置](../../connectors/datastream/filesystem.md)）。
3. **严格隔离目录路径**：

> **Rust-Flink 说明 / 兼容边界**：保存点的目标父目录**严禁**与 `checkpoint.dir`（或 `state.checkpoints.dir`）相同，也不能互为父子目录（包括通过符号链接指向检查点根目录或其下的 `chk-<id>/` 子目录）。服务端在创建保存点时会解析真实路径并拦截重叠目录，直接返回配置错误，以防止检查点滚动清理误删保存点文件。

建议采用如下清晰分离的目录结构：

```text
/var/lib/rust-flink/
├── checkpoints/                 # 供 jm.toml 中 checkpoint.dir 使用
│   └── <job_id>/
│       ├── _index
│       └── chk-12/
└── savepoints/                  # 供 flink savepoint 命令作为目标父目录使用
    ├── savepoint-12-a1b2c3d4/
    │   ├── _metadata
    │   └── <自包含状态文件>
    └── savepoint-25-e5f60718/
        ├── _metadata
        └── <自包含状态文件>
```

## 3. 在线触发 Savepoint（不停止作业）

当您希望为正在运行的流作业做一次定期状态备份，或截取某一时刻的生产状态到测试集群排查问题，同时保持线上作业继续运行时，可在线触发保存点。

### 使用 `flink` CLI 触发

1. 先列出当前运行中的作业，获取 32 位十六进制 `<job_id>`：

   ```bash
   ./bin/flink -m 127.0.0.1:8081 list
   ```

2. 指定 `<job_id>` 与保存点父目录触发保存点：

   ```bash
   ./bin/flink -m 127.0.0.1:8081 savepoint <job_id> /var/lib/rust-flink/savepoints
   ```

   命令执行成功后，终端会输出 `Savepoint completed`、`checkpoint-id` 以及实际生成的完整子目录路径（`Path: /var/lib/rust-flink/savepoints/savepoint-...`），原作业保持 `RUNNING` 状态。**请妥善记录返回的完整子目录路径**，后续恢复时必须指向该具体子目录而非外层父目录。

### 使用 REST API 触发

自动化运维平台也可以直接调用 JobManager 的 `POST /jobs/:jobid/savepoints` 接口：

```bash
curl -fsS -X POST "http://127.0.0.1:8081/jobs/<job_id>/savepoints" \
  -H "Content-Type: application/json" \
  -d '{
    "target-directory": "/var/lib/rust-flink/savepoints",
    "cancel-job": false
  }'
```

成功时返回 HTTP `200`，响应 JSON 中的 `status` 为 `"COMPLETED"`，`location` 字段即为生成的保存点完整路径。

## 4. 带 Savepoint 的优雅停机（Stop-with-Savepoint）

在进行版本发布、修改作业拓扑或扩容重提时，如果先在线触发保存点、隔几秒再手动执行 `flink cancel`，那么在保存点完成到作业被取消的这几秒内，原作业可能已经向外输出了新记录，新作业从保存点恢复后就会重复处理并输出这部分数据。

正确的生产做法是使用**带保存点的原子优雅停机（Stop-with-Savepoint）**，使“生成最终一致性保存点”与“停止数据源并结束作业”在一次屏障协调中原子完成。

> **Rust-Flink 说明 / 兼容边界**：`flink` 命令行客户端**没有独立的 `stop` 子命令**。带保存点的优雅停机统一通过 `flink savepoint <job_id> <target_dir> --cancel [--drain]` 完成；单独执行 `flink cancel <job_id>` 会立即终止作业（状态变为 `CANCELED`）并释放任务槽，不会生成任何保存点。

### 选择常规停机（`--cancel`）还是排空停机（`--cancel --drain`）

| 命令选项 | 停机行为 | 适用运维场景 |
| --- | --- | --- |
| `--cancel` | 数据源停止发出新记录并注入保存点屏障，所有算子完成本次状态快照后作业干净停止（状态转为 `FINISHED`），不强行推进无穷水位线触发未到期窗口。 | **绝大多数计划停机、代码升级与并发度扩缩容**。新作业从该保存点恢复后，未到期的事件时间窗口与定时器可无缝继续累计。 |
| `--cancel --drain` | 在生成最终保存点并停止前，排空管道中的全部输入并将最终累计结果刷出到下游汇端。 | **作业永久下线归档**，或希望在停机时刻强制结算并输出所有当前累计结果的场景。 |

执行常规优雅停机并提取生成的保存点路径：

```bash
STOP_OUTPUT=$(./bin/flink -m 127.0.0.1:8081 savepoint "$JOB_ID" /var/lib/rust-flink/savepoints --cancel)
printf '%s\n' "$STOP_OUTPUT"
SP_PATH=${STOP_OUTPUT##*Path: }
```

若需要排空停止，追加 `--drain`：

```bash
./bin/flink -m 127.0.0.1:8081 savepoint "$JOB_ID" /var/lib/rust-flink/savepoints --cancel --drain
```

通过 REST API 执行优雅停机时，将 `cancel-job` 设为 `true`，并按需设置 `drain`：

```bash
curl -fsS -X POST "http://127.0.0.1:8081/jobs/<job_id>/savepoints" \
  -H "Content-Type: application/json" \
  -d '{
    "target-directory": "/var/lib/rust-flink/savepoints",
    "cancel-job": true,
    "drain": false
  }'
```

## 5. 从 Savepoint 恢复作业

取得保存点完整路径（例如 `/var/lib/rust-flink/savepoints/savepoint-18-9c4f1a20`）后，即可在当前集群或新集群上从该快照恢复作业。

### 通过 `flink run` 命令行恢复

使用 `-s`（或等价长选项 `--fromSavepoint`、`--from-savepoint`）指定 JobManager 可访问的保存点子目录，并配合 `-d`（`--detached`）参数以后台分离模式提交。

> **重要提示**：恢复常驻流作业时请务必添加 `-d`（`--detached`）参数（如 `flink -m 127.0.0.1:8081 run -d -s <savepoint_path> ...`）。若省略 `-d`，CLI 会持续阻塞等待作业终态，无法立即返回命令行。

1. **恢复原生 JSON 作业图**：

   ```bash
   ./bin/flink -m 127.0.0.1:8081 run -d \
     -s /var/lib/rust-flink/savepoints/savepoint-18-9c4f1a20 \
     /path/to/job_graph.json
   ```

2. **恢复存量 Java Apache Flink 2.0.0 `.jar` 作业**（支持键控状态、算子状态、事件/处理时间定时器、广播状态 `BroadcastState` 与数据源游标的完整冷恢复）：

   ```bash
   ./bin/flink -m 127.0.0.1:8081 run -d \
     -p 4 \
     -s /var/lib/rust-flink/savepoints/savepoint-18-9c4f1a20 \
     /path/to/your-stateful-job.jar \
     -- --bootstrap.servers 10.0.0.11:9092
   ```

![通过 flink CLI 执行 savepoint --cancel 优雅停机并使用 -s 从保存点路径恢复作业的实跑输出](../../assets/screenshots/ops_savepoint_upgrade_cli.png)

### 通过官方 Web UI 可视化恢复

对于通过官方 Apache Flink 2.0.0 Web UI 提交的 Java `.jar` 作业：

1. 打开 `http://<jobmanager-rest>/#/submit` 进入 **Submit New Job** 页面；
2. 上传或点击已上传的目标 `.jar` 包展开提交表单；
3. 在 **Savepoint Path** 输入框中填写服务端可读取的完整保存点目录路径（如 `/var/lib/rust-flink/savepoints/savepoint-18-9c4f1a20`）；
4. 按需填写 **Entry Class**、**Parallelism** 与 **Program Arguments**，点击 **Submit** 提交。

### 处理已删除算子的未映射状态（`-n` / `--allowNonRestoredState`）

在恢复阶段，引擎会严格将保存点中的状态按算子标识映射到新作业拓扑的各个算子上。默认情况下，只要保存点中存在任何无法映射到新作业算子的状态，提交就会立即失败并报错：

```text
savepoint contains unmapped operator state
```

这一默认保护能够及时拦截“升级代码时漏写或改错了算子 UID”导致的静默丢状态事故。**仅当您明确确认新版本作业主动删除了某个旧算子、且该旧算子的历史状态确实可以永久丢弃时**，才在恢复命令中追加 `-n`（或 `--allowNonRestoredState`、`--allow-non-restored-state`），或在 Web UI 勾选 **Allow Non-Restored State**：

```bash
./bin/flink -m 127.0.0.1:8081 run -d \
  -s /var/lib/rust-flink/savepoints/savepoint-18-9c4f1a20 \
  -n \
  /path/to/upgraded-job.jar
```

> **注意**：`-n` 开关必须与有效的保存点恢复路径（`-s` 或作业包内置的恢复路径）配合使用；单独传入 `-n` 而不提供恢复路径会在客户端预检阶段直接拒绝提交。

### 核对恢复结果

作业提交返回新的 `<new_job_id>` 后，立即通过 REST API 或 Web UI 的 **Checkpoints** 页签核验该作业确实是从目标保存点恢复，而非从空状态重新启动：

```bash
curl -fsS "http://127.0.0.1:8081/jobs/<new_job_id>/checkpoints"
```

确认返回 JSON 中的 `latest.restored` 对象同时满足：
- `latest.restored.id` 等于停机保存点完成时输出的 `checkpoint-id`；
- `latest.restored.is_savepoint` 为 `true`。

## 6. 迁移、版本升级与保存点维护

### 跨集群与跨目录迁移

保存点写出的是自包含快照：触发保存点时，外部引用的状态文件会被归集复制到目标保存点目录内并更新句柄，使 `savepoint-<id>-<唯一后缀>/` 包含 `_metadata` 与恢复所需的本地状态文件副本。

- 若将保存点目录整体迁移到另一套集群或新的存储挂载点，请保持目录内 `_metadata` 与同级状态文件的相对结构完整无损，并确保新集群 JobManager 对迁移后的路径具备读取权限。
- 完整的停机升级、并发度扩缩容（Rescale）、算子 UID 绑定规范及回滚预案，请按[作业升级与扩缩容指南](../upgrading.md)的标准变更流程执行。

### 离线状态核验与数据清洗

当线上因脏数据污染导致某个业务键的状态值异常、需要离线订正后再上线时，可基于已完成停机的保存点目录进行离线读写处理：

1. **只读核验**：读取保存点目录的 `_metadata`，列出所有已持久化算子标识，逐键检查指定命名空间下的键控状态（`ValueState`、`ListState`、`MapState` 等）以及托管算子状态（`ListState`、`UnionListState`、`BroadcastState`）。
2. **订正或清洗状态**：以原保存点目录为只读输入，按算子 UID 定位目标状态并清除、修改或迁移异常键，将结果写出到**全新的输出目录**（严禁原地覆盖原保存点目录）。
3. **验证后切换**：先对清洗后的新保存点目录执行只读回读核验，确认目标键已修复且其余算子状态完好，再使用 `flink run -d -s <新保存点目录> <作业包或作业图>` 恢复上线。

### 安全归档与清理过期保存点

由于保存点永远不会被集群自动淘汰，生产环境中应建立定期归档制度：

- **保留窗口建议**：至少保留最近 **2~3 次成功发布前**的历史保存点，以便新版本运行一段时间后发现隐蔽业务逻辑缺陷时仍有干净的回滚基线。
- **清理前核验**：删除过期保存点前，先通过 `GET /jobs/<job_id>/checkpoints` 确认当前线上运行作业至少已经在恢复后完成了数次新的检查点（`latest.completed.id > latest.restored.id`），不再依赖该保存点目录中的任何文件句柄。
- **按完整子目录清理**：切勿手动删除保存点子目录内的单个数据文件或放入无关杂项文件；清理时应以完整的 `savepoint-<id>-<唯一后缀>/` 目录为单位移至冷备归档存储或整目录移除。

## 相关文档

- [Checkpoint 生产配置与运维](checkpoints.md)
- [状态后端选型与配置](state_backends.md)
- [作业升级与扩缩容指南](../upgrading.md)
- [生产故障排查手册](../debugging/troubleshooting.md)
