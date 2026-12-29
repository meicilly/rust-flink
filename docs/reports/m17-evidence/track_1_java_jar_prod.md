# M17 Track 1 · Java JAR 实机验收与 Savepoint 冷恢复

**Step 1C 通过。** 2026-12-28 23:03–23:15（America/Los_Angeles），本机 1 个 Rust JobManager 和 2 个 Rust TaskManager 运行了 3 个真实业务 JAR。两次最终恢复均在原集群三个进程退出、端口释放后进行。账本 12 笔全部连续，双并行计费 20 笔和 2 条定时器输出全部匹配不停机对照。发现并修复 1 个 REST 恢复类型误报，修复后 7 个相关 crate 共 **330 通过、0 失败、0 忽略**。

[原始命令、响应、Worker 记录和门禁日志](./logs/track1_java_jar_prod.log) 共 5,200 行。下文行号按此文件的物理行计。保留了初次失败和排查记录，修复后门禁从第 2169 行开始，最终构建和实机验证从第 2691 行开始。

| 验收项 | 最终实测 | 日志行 |
|---|---|---|
| KeyedProcessFunction、双时钟、侧输出 | 6 条主流、3 条事件时间回调、3 条处理时间回调分别进入 3 个 JVM Sink | 2906–2941 |
| 动态广播与只读计费 | 两个子任务均经历 `null → 5 → 7`，按重量排序的运费为 `14, 21, 28, 35` | 2943–2962，3300–3312 |
| POJO、自定义序列化与快照 | 两种编码各 520 条逐笔正确，输出逐字节相同。独立解码快照得到第 3 笔余额 21 | 2798–2800，2964–2983，3114–3127，4067–5108 |
| SQL 和 Java ScalarFunction | JVM 返回值与独立下游均为 `162, 249, 365`，合计 `776` | 139–150，2751–2772 |
| 停机恢复 | 账本 `21 → 28 → 84`。双并行计费合计 `490`，广播重放 0 次，缺失 0、重复 0 | 2775–2866，3718–3930 |

![真实 CLI、两次冷恢复与逐行校验摘录，1440×900](./screenshots/track1_savepoint_restore_terminal.png)

终端图由 Chrome 渲染暗色 HTML。左侧为原始日志行号，28 个选行均逐行回查过。`PASS` 行由校验程序读取实际文件、API 和进程数据后输出。`Submitted job` 和 `Job … is FINISHED` 来自 Rust CLI。长命令按参数换行。

## 1. 构建与进程拓扑

使用 Cargo 1.85.1、Temurin OpenJDK / javac / jar 17.0.21.1、Apache Flink Dist 2.0.0 和 Google Chrome 157.0.8103.78。Flink 版本来自发行 JAR 的 Manifest，`/config` 也返回 `2.0.0`。`/overview` 的 `flink-version` 为 Rust 服务版本 `0.1.0`。仓库 `crates/flink-cluster/src/bin/` 的 Standalone 入口实际为 `flink-jobmanager` 和 `flink-taskmanager`，两者都调用 `bootstrap`，通过 `--serve` 常驻。没有创建别名或替代二进制。

```bash
cd /workspace/rust-flink
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked \
  -p flink-cluster -p flink-clients --bins --target-dir /tmp/flink-m17-target
D=/tmp/m17-data/track1
B=/tmp/flink-m17-target/debug
R=http://127.0.0.1:18087
export JAVA_HOME=$PWD/tools/jdk FLINK_HOME=$PWD/tools/flink-2.0.0
export FLINK_JAVA_HOME=$JAVA_HOME FLINK_DIST_LIB_DIR=$FLINK_HOME/lib
export FLINK_JVM_BRIDGE_JAR=$PWD/tools/flink-jvm-bridge/flink-jvm-bridge.jar
export FLINK_WEB_UI_DIR=$PWD/crates/flink-runtime-web/web-dashboard
export FLINK_WEB_JAR_DIR=$D/work/upload TMPDIR=$D/work/tmp
(cd "$D/work/jm"  && exec "$B/flink-jobmanager"  "$D/conf/jm.toml"  --serve) &
(cd "$D/work/tm1" && exec "$B/flink-taskmanager" "$D/conf/tm1.toml" --serve) &
(cd "$D/work/tm2" && exec "$B/flink-taskmanager" "$D/conf/tm2.toml" --serve) &
curl -fsS "$R/overview"
curl -fsS "$R/taskmanagers"
```

启动器在以上工作目录逐个启动进程并记录 PID。日志开头列出完整配置和启动参数。JM 的 `jobmanager.rpc.address/port` 为 `127.0.0.1:16423`，`rest.addr` 为 `127.0.0.1:18087`，`checkpoint.dir` 为 `$D/work/checkpoints`，心跳超时 15000 ms。两个 TM 指向同一 JM，`taskmanager.resource-id` 为 `m17-tm1`、`m17-tm2`，`taskmanager.rpc.port` 分别为 16424、16425，地址均为回环地址，`numberOfTaskSlots=1`，心跳间隔 250 ms。

每次就绪均核验 `taskmanagers=2`、`slots-total=2`、`slots-available=2` 和 4 个真实监听端口。双并行作业运行中采到 `jobs-running=1`、`slots-available=0`，两个 TM 均为 `freeSlots=0`，并捕获已连接的 `flink-jvm-*.sock`（2910–2922 行）。TM 驱动分布式源进度和快照屏障，JM 侧执行器拉起进程外 `JvmOperatorWorkerMain`，通过 Unix Domain Socket（UDS）交换批帧。日志里的 PPID、套接字和 `/proc/<pid>/exe` 哈希可核对这一分工。

## 2. 三个 Java 业务包和 CLI 实测

下列为本轮使用的编译与提交命令，目录变量沿用上节。4 个源文件、类文件、JAR、结果和快照均为临时数据，清理后不再保留。源文件与最终 JAR 的 SHA-256 见日志 3991–4018 行。

```bash
J="$JAVA_HOME/bin"
LIB="$FLINK_HOME/lib/*"
(cd "$D/streams" &&
 "$J/javac" --release 17 -encoding UTF-8 -proc:none -cp "$LIB" -d classes ParcelAudit.java TariffRecovery.java &&
 "$J/jar" --create --file "$D/jars/parcel-audit.jar" --main-class logistics.ParcelAudit -C classes .)
(cd "$D/state" &&
 "$J/javac" --release 17 -encoding UTF-8 -proc:none -cp "$LIB" -d classes Ledger.java &&
 "$J/jar" --create --file "$D/jars/ledger.jar" --main-class billing.Ledger -C classes .)
(cd "$D/sql" &&
 "$J/javac" -J-Djava.io.tmpdir="$D/work" --release 17 -encoding UTF-8 -proc:none -cp "$LIB" -d classes ShippingSql.java &&
 "$J/jar" -J-Djava.io.tmpdir="$D/work" --create --file "$D/jars/parcel-sql.jar" --main-class track1.ShippingSql -C classes .)

A=127.0.0.1:18087
"$B/flink" run -m "$A" -p 2 -Djob.step-delay-ms=1400 "$D/jars/parcel-audit.jar" timers final
"$B/flink" run -m "$A" -p 2 -Djob.step-delay-ms=10 "$D/jars/parcel-audit.jar" rules final
"$B/flink" run -m "$A" -p 1 -Djob.step-delay-ms=10 "$D/jars/parcel-audit.jar" pojo final
"$B/flink" run -m "$A" -p 1 -Djob.step-delay-ms=10 "$D/jars/parcel-audit.jar" packed final
"$B/flink" run -m "$A" -p 1 "$D/jars/parcel-sql.jar"
```

| 模式 | Job ID | 终态 |
|---|---|---|
| timers | `cc5c431b64504bafa1be1ac907e005ca` | FINISHED |
| rules | `8615953079b143b9bce2c4eee587dae5` | FINISHED |
| pojo | `f087bc453bf54f75b638db87bed4d785` | FINISHED |
| packed | `30a9a0cdc1dc46bdb5d1237b2f05af3b` | FINISHED |
| SQL | `a7709d8cb3884b7b8d62116e9ad5abe3` | FINISHED |

**定时器和侧输出。** `CountUnits` 对 `[2,3,2,5,3,2]` 按值分键，在每个键第一次出现时注册事件时间和处理时间定时器。主流 Sink 实收 `(2,2) (2,4) (3,3) (5,5) (3,6) (2,6)`。`onTimer` 按 `TimeDomain` 写入两个 `OutputTag<String>`，各自连接单独的 `Journal` Sink。事件时间使用分区源进度作为时间戳，在有界输入结束时推进最终水位线。

| 键 | ValueState 累计序列 | event-close 的触发时刻与累计值 | processing-touch 的触发时刻（ms） |
|---|---|---|---|
| 2 | 2 → 4 → 6 | 101，6 | 1798528272352 |
| 3 | 3 → 6 | 101，6 | 1798528272355 |
| 5 | 5 | 102，5 | 1798528272358 |

**广播计费。** `Quote.processBroadcastElement` 向 `tariff["standard"]` 依次写 5 和 7。`rate-change` 收到子任务 0、1 各自的两次更新。普通流通过 `ReadOnlyContext` 读取费率，并断言视图不能转换为可写 `BroadcastState`。实际到达顺序为 `(重量,费率,费用) = (2,7,14), (4,7,28), (3,7,21), (5,7,35)`。本批规则先于普通记录生效，重启后规则持续有效的证据见第 4 节。

**POJO 及自定义 TypeSerializer。** 两次均输入 520 件同站点、每件 4 g 的包裹。集合源的提取格式是 JSON。`Weigh parcels → Decode batches` 这条跨 Worker 边分别使用 Flink `PojoSerializer` 和自定义 `ParcelCodec`。后者写入 `PARC` 头、UTF 字段和编码后的重量，反序列化时校验头。以 256 条为批上限，逐行断言站点 `上海-β/累计` 及第 `i` 条为 `4i`。第 256、257、512、513、520 条为 `1024、1028、2048、2052、2080`。两份 Sink 输出经 `cmp` 比较一致，SHA-256 均为 `8effe7e99722a1746e3dfb55f62ea71e0b82019f25232b147cfe2dd235ec2ed0`。跨快照验证使用下节账本的 `BalanceCodec`。

**Table/SQL 与 ScalarFunction。** `ShippingSql` 注册 `Postage` 并运行以下查询。

```sql
SELECT postage(qty, CAST(qty AS BIGINT), 'NW,1', TRUE) AS cents
FROM (VALUES (3), (6), (10)) AS orders(qty)
```

真实提取图有 5 个节点和 4 条边。Rust 原生处理 `VALUES`、SQL 参数投影、结果转换和终端 Sink。`Calc` 调用 JVM 中的 `Postage.eval`，下游另一个 JVM 运行 `Postage audit`。UDF 验证生命周期、数值、带逗号的字符串和布尔参数后计算 `75 + 29 × qty`。PID 110598 的 3 次返回与 PID 110622 收到的 3 条记录顺序一致，分别是 `3 → 162`、`6 → 249`、`10 → 365`。

## 3. 原版 Angular Web UI

对照 `flink-dist-2.0.0.jar!/web/` 的 181 个文件，逐字节差异为 0。又从运行中的 REST 服务读取 `index.html` 和 `main.0ad72bff013cef50.js`，与发行包内容相同（214–217 行）。

```bash
curl -fsS -F "jarfile=@$D/jars/parcel-audit.jar;type=application/java-archive" "$R/jars/upload"
curl -fsS "$R/jars"
jarid=2fcfeb7d17bb4a099f8e0244444ef328
curl -fsS -X POST -H 'Content-Type: application/json' \
  -d '{"entryClass":"logistics.ParcelAudit","parallelism":2}' "$R/jars/$jarid/run"
```

1. 上传返回 `success`，列表中的入口是 `logistics.ParcelAudit`。本地 JAR 与服务端归档的 SHA-256 均为 `81b8b90d4fb49ebced1e48e0d51dffa6b64137a9fac5bde98b4217cbe4727fd6`（2992–3004 行）。
2. Chrome 访问 `http://127.0.0.1:18087/#/submit`，通过 CDP 点击 JAR 行和 **Show Plan**。页面请求 `GET /jars/2fcfeb7d17bb4a099f8e0244444ef328/plan?entry-class=logistics.ParcelAudit` 返回 200。图中含 5 个节点、4 条边，实测 `BROADCAST` 输入及 `output_tag=rate-change`（3100–3112 行）。

![Show Plan 展示两个输入、广播计费算子和两个 Sink](./screenshots/track1_webui_prod_jar_plan.png)

3. 调用上述 `/run`，作业 `b738e6be779e4812bc1ca7b174bc0b44` 从 `RUNNING` 转为 `FINISHED`，耗时 2,228 ms，5 个顶点全部完成。两个独立 Sink 的输出与 CLI 文件逐字节一致（3230–3312、4019–4020 行）。
4. 截图取自 `/#/job/completed/b738e6be779e4812bc1ca7b174bc0b44/overview`。文件名按验收要求保留 `running_dag`，图中是真实完成态。两张图均用 `google-chrome --headless=new --no-sandbox --disable-gpu --window-size=1440,900 --virtual-time-budget=5000`，通过内置缩放控件调整视野，CDP 截取视口。最终两次截图前分别采集 24 和 38 个 HTTP 响应，均无 HTTP 错误、控制台错误或页面异常。部分性能字段显示 `N/A` 或 `loading...`，本次业务校验取自实际 Sink 和 Worker 记录。

![完成态作业概览与五节点 DAG](./screenshots/track1_webui_prod_jar_running_dag.png)

## 4. 两次 Savepoint 停机与冷恢复

两个用例都先以 detached 模式运行。确认已有 3 笔或每键 3 笔后，向 `/jobs/<jid>/savepoints` 发送 `cancel-job=true, drain=false`。两次均返回 `status=COMPLETED`、`checkpoint-id=1`。本实现对这种非排空停止显示 `FINISHED`。首段只处理了输入前缀，待触发的事件时间定时器留在快照中。

每次都检查 `_metadata` 的 `FCPM` 文件头、版本 2、Savepoint 类型字节、来源 Job ID、快照 ID 和 CRC32，独立读取原始键控状态。随后向原 JM、两台 TM 发送 SIGTERM，等待全部退出并检查端口零监听，再按第 1 节启动新进程。重新读取快照确认字节未变，使用同一 JAR、相同并行度和稳定的算子 UID 恢复。下列命令按实际返回路径展开，`stop_job` 封装两次相同的 HTTP 请求。

```bash
stop_job() {
  curl -fsS -X POST -H 'Content-Type: application/json' \
    -d "$(jq -nc --arg dest "$D/sp/$1" '{"target-directory":$dest,"cancel-job":true,"drain":false}')" \
    "$R/jobs/$1/savepoints"
}
```

### 4.1 账本、POJO 和待触发的事件时间定时器

```bash
"$B/flink" run -m "$A" -p 1 -d -Djob.step-delay-ms=2200 "$D/jars/ledger.jar" restore
stop_job 2534b0bd64e1464aa37362efdc1cb39d
sp1=/tmp/m17-data/track1/sp/2534b0bd64e1464aa37362efdc1cb39d/savepoint-1-18f5a7e8ccf3f9b9-1af8e-0
bash "$D/restart.sh"
"$B/flink" run -m "$A" -p 1 --fromSavepoint "$sp1" \
  -Djob.step-delay-ms=120 -Dclient.poll-interval-ms=200 "$D/jars/ledger.jar" restore
```

- 原作业 `2534b0bd64e1464aa37362efdc1cb39d`，恢复作业 `1a0a29664030436da18263a633232f94`。JM/TM PID 从 `110478 / 110479 / 110480` 换为 `110906 / 110907 / 110908`。
- `billing.Ledger` 为同一账户处理 12 笔，每笔 7。`ValueState<Balance>` 使用 `BalanceCodec`，`CheckpointedFunction` 同时用 `ListState` 保存笔数。快照为 5,383 字节，CRC32 `68327ad7`，SHA-256 `0a023925f0a33308902ff989b3383dfe3fa3e9cc33f4d10777af8c2151693454`。
- 从 `_metadata` 提取的字节为 `4c4544470009e8b4a6e688b7e4b883000000033720bc47`。校验 `LEDG` 头，解出 `账户七`、笔数 3、余额 21。新 Worker 的 `initializeState` 读回快照 1 和笔数 3，第一笔从 21 加到 28。进程号从 110724 变为 110994，独立回执进程从 110751 变为 111021。
- 处理时间回调于 `1798528242196` 触发，`first-posting` 收到 14。仅第 1 笔注册的事件时间定时器 `@100` 在恢复后的最终水位线触发一次，`close-period` 收到 84。源进度 1 至 12 各出现一次，12 个旧值、新值和 12 个反序列化回执逐条吻合。

| 阶段 | 源进度 | 逐笔累计 |
|---|---|---|
| 停机前 | 1–3 | 7，14，21 |
| 冷恢复后 | 4–12 | 28，35，42，49，56，63，70，77，84 |

### 4.2 双并行广播、键控状态和定时器

```bash
"$B/flink" run -m "$A" -p 2 -c logistics.TariffRecovery -d \
  -Djob.step-delay-ms=1600 "$D/jars/parcel-audit.jar"
stop_job 5ffecee56e724264bc07aa0d17901a38
sp2=/tmp/m17-data/track1/sp/5ffecee56e724264bc07aa0d17901a38/savepoint-1-18f5a7fabfe25390-1b13a-0
bash "$D/restart.sh"
"$B/flink" run -m "$A" -p 2 -c logistics.TariffRecovery -s "$sp2" \
  -Djob.step-delay-ms=100 -Dclient.poll-interval-ms=200 "$D/jars/parcel-audit.jar"
```

原作业 `5ffecee56e724264bc07aa0d17901a38`，恢复作业 `559b28d5a67040ffa13a3366d4b6ea75`。JM/TM PID 从 `110906 / 110907 / 110908` 换为 `114408 / 114409 / 114410`。快照为 6,166 字节，CRC32 `afcd5de4`，SHA-256 `3debb8e12f43ae5e8393a206f07c9fb58125819716f98b3b28e8c51453cdccb8`。

`KeyedBroadcastProcessFunction` 的规则源只有一条费率 7。两个子任务在快照时分别读到 7。恢复后的两个新 JVM 在 `initializeState` 中也读到 7，全程没有第二次规则投递或重复注册定时器。每个键的 10 条源进度、费率、旧值、新值都与计算公式逐项相符。

| 子任务与键 | Worker PID 变化 | 前 3 笔快照值 | 恢复后首笔 | 第 10 笔 | 恢复后事件时间回调 |
|---|---|---:|---:|---:|---|
| 0，重量 2 | 114298 → 114484 | 42 | 56 | 140 | @102，1 次 |
| 1，重量 5 | 114330 → 114511 | 105 | 140 | 350 | @105，1 次 |

独立 Sink 进程 114362 和 114535 合计收到了 20 条计费、2 条关账记录。按键和分区进度核验连续性，再对比含重复次数的全部输出，缺失 0、重复 0，最终计费合计 **490**。上述两次冷恢复的 `GET /jobs/<新作业>/checkpoints` 均确认 `counts.restored=1`、`latest.restored.id=1`、`is_savepoint=true`，且 `external_path` 与原响应一致。

### 4.3 不停机对照和验证范围

```bash
"$B/flink" run -m "$A" -p 1 "$D/jars/ledger.jar"
"$B/flink" run -m "$A" -p 2 -c logistics.TariffRecovery "$D/jars/parcel-audit.jar"
```

对照作业 `afcfd29a55f74066a197890fb02b5c06` 与 `d828ab761c08472b8ebad2e9d6a769f3` 均完成。账本的 12 条入账、12 条回执、1 条事件时间终值与恢复运行一致。计费 Sink 的 22 条记录也完全一致。处理时间依赖墙钟，两次运行分别在余额 14 和 84 时触发，各自只触发一次，按当次状态验证。以上结论限于本机有界输入、相同并行度和非排空停止，未覆盖扩缩容、非计划崩溃或外部事务 Sink。

## 5. 缺陷、门禁与复测

首次实测已恢复到正确余额，但 `/jobs/eb4fca3dcbd24ab0ba3506be9791fde7/checkpoints` 对真实 Savepoint 返回 `is_savepoint=false`（1505–1512 行）。会话恢复把两类初始快照统一交给底层 checkpoint store，原 REST 逻辑据此丢失了快照类型。

- [读取初始状态](../../../crates/flink-cluster/src/savepoint_restore_settings.rs) 时，从持久化元数据同时取出类型和快照。
- [REST 作业处理](../../../crates/flink-cluster/src/rest/job_submit_handler.rs) 保存初始 ID、类型。只有恢复 ID 与初始 ID 相同时才设置标志，后续故障恢复沿用对应快照的类型。
- [真实 JVM 集成测试](../../../crates/flink-cluster/tests/jvm_worker_m17.rs) 同时验证普通 Checkpoint 为 `false`、Savepoint 为 `true`，并校验恢复 ID、路径及新作业空历史。修复后第 2168、2866、3825 行均有实机恢复证据。

```bash
C=(/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu)
P=(-p flink-cluster -p flink-clients -p flink-runtime-web -p flink-streaming-runtime
   -p flink-runtime-control -p flink-state -p flink-architecture-tests)
export CARGO_TARGET_DIR=/tmp/flink-m17-target
unset FLINK_WEB_UI_DIR FLINK_WEB_JAR_DIR FLINK_JAVA_HOME FLINK_DIST_LIB_DIR FLINK_JVM_BRIDGE_JAR
"${C[@]}" fmt --all -- --check
"${C[@]}" clippy --locked "${P[@]}" --all-targets --target-dir /tmp/flink-m17-target -- -D warnings
"${C[@]}" test --locked "${P[@]}" --target-dir /tmp/flink-m17-target
```

最终 `fmt`、`clippy -D warnings` 和指定的 `build --locked --bins` 均通过。测试共 29 个结果块，其中 18 个含测试，合计 330 项。该统计覆盖下列 7 个 crate。

| crate | 通过 | 失败 / 忽略 |
|---|---:|---:|
| flink-architecture-tests | 14 | 0 / 0 |
| flink-clients | 41 | 0 / 0 |
| flink-cluster | 38 | 0 / 0 |
| flink-runtime-control | 74 | 0 / 0 |
| flink-runtime-web | 47 | 0 / 0 |
| flink-state | 47 | 0 / 0 |
| flink-streaming-runtime | 69 | 0 / 0 |
| **总计** | **330** | **0 / 0** |

**重试记录。** 首轮测试继承了集群的 `FLINK_WEB_UI_DIR`，它优先于测试显式传入的目录，导致 3 个静态资源测试失败。清除测试进程中的环境覆盖后，原测试全部通过。截图脚本也曾过早读取 DOM、等待已经关闭的调试连接，直接截图模式有一次未生成文件。改为等待页面和图形就绪、处理 CDP 断开并复拍。终端图使用相同的 Chrome 启动参数，虚拟时间预算调整为 2000 ms。三张均检查了 1440×900 PNG 尺寸及可读性。

## 6. 停服与清理

2026-12-28 23:14:27，最终集群空闲，2/2 个 slot 可用。最后一组 JM 和 TM 均以退出码 0 结束。对整个测试期间记录的 21 个 JM/TM PID、79 个 Worker PID、10 个测试 Chrome 主进程 PID 逐一检查，残留均为 0。宿主桌面原有 19 个 Chrome 进程保持不变。`/proc/net/unix` 中无本次活动套接字，临时 Chrome 套接字文件随工作目录清除。

`ss` 确认 18087、16423、16424、16425 零监听，每个端口还通过了实际 `bind/listen/close` 检查。23:15:14 已确认 `/tmp/m17-data/track1/` 为空，`/tmp/flink-m17-target/debug/` 的三个可执行文件均保留。55 个 `Cargo.toml` 和 `Cargo.lock` 的路径清单及 SHA-256 全部未变，未新增 crate，`crates/*/src/` 内无 Java 或 JAR 文件。详见日志 3991–4066、5109–5200 行。

原始日志 SHA-256 为 `a129b79d7705459f28aa0dd203971201c854ebe0feccb069585bd00325284e55`。
