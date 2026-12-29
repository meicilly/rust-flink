# M14 Track A 真实环境联调证据

2026-12-28 · Rust-Flink · 本机单节点 · 时间以 UTC 为准，Hadoop 守护进程与 UI 使用 UTC−08:00。

**三项 Cargo 门禁通过，205 项测试通过，0 failed，0 ignored。** 四个 Hadoop 守护进程已退出，Track A 使用的全部端口已释放。三次真实提交均完成 WebHDFS 暂存、AM 注册和客户端终止，RM 逐一确认 KILLED。

| 服务与接口 | 实测结果 |
|---|---|
| MinIO RELEASE.2025-09-07T16-13-09Z | 10 组 S3 场景通过。8 路独占写入仅 1 路成功，跨页移动 1,003 个键。 |
| Prometheus 2.55.1 | 两次发布各 16 条序列，32 项标签和值通过。额外的 promtool 命名检查返回 3，详情见 A2。 |
| HDFS 3.4.3 | 1 个在线 DataNode。1,310,851 字节经 307 重定向写入，读回逐字节一致。 |
| YARN 3.4.3 | 1 个 RUNNING NodeManager。RM REST v1、两种 RM 原生协议和 NM 容器协议均收到真实 Java 响应。 |

[合并终端日志](./track_a_hrpc_webhdfs_s3.log) 按来源保存原始输出，包括首次 SIMPLE 拒绝、TOKEN 复测、服务端日志选段和完整门禁输出。下图由日志原行选段经 HTML 渲染。四张服务页面截图直接来自浏览器。

![Track A 终端实测摘录](./screenshots/track_a_hrpc_webhdfs_terminal.png)

## A3 · Apache Hadoop 3.4.3

### 启动与就绪

使用 Temurin JDK 17.0.21.1 和发行包自带的启动脚本。二进制入口为 `/opt/m14-services/hadoop/bin/{hadoop,hdfs,yarn}`。只运行 NameNode、DataNode、ResourceManager、NodeManager。四个进程实际堆参数均为 128–256 MiB，无 OOM，无手工追加的模块开放参数。保留发行版日志和容量调度模板。下列命令从本轮环境及配置生成脚本整理，只能对全新临时目录执行格式化。

```bash
export JAVA_HOME=/workspace/rust-flink/tools/jdk
export HADOOP_HOME=/opt/m14-services/hadoop
export HADOOP_CONF_DIR=/tmp/m14-data/hadoop/etc
export HADOOP_LOG_DIR=/tmp/m14-data/hadoop/logs
export HADOOP_PID_DIR=/tmp/m14-data/hadoop/pids
export HADOOP_HEAPSIZE_MAX=256m HADOOP_HEAPSIZE_MIN=128m
export YARN_LOG_DIR="$HADOOP_LOG_DIR" YARN_PID_DIR="$HADOOP_PID_DIR"
export HADOOP_OPTS="-Djava.io.tmpdir=/tmp/m14-data/hadoop/tmp -XX:ActiveProcessorCount=2"
export PATH="$HADOOP_HOME/bin:$JAVA_HOME/bin:$PATH"
export TMPDIR=/tmp/m14-data/hadoop/tmp
export HADOOP_USER_NAME=box
mkdir -p /tmp/m14-data/hadoop/{etc,logs,pids,dfs/{name,data},yarn/{local,logs},tmp}
cd /tmp/m14-data/hadoop
mkdir -m 700 private
cp "$HADOOP_HOME"/etc/hadoop/{capacity-scheduler.xml,log4j.properties,hadoop-policy.xml} etc/
python3 - <<'PY'
from pathlib import Path
import xml.etree.ElementTree as E
d=Path('/tmp/m14-data/hadoop')
def config(name,items):
    root=E.Element("configuration")
    for k,v in items.items():
        prop=E.SubElement(root,"property")
        E.SubElement(prop,"name").text=k
        E.SubElement(prop,"value").text=str(v)
    E.indent(root)
    E.ElementTree(root).write(d/'etc'/f'{name}-site.xml',encoding='UTF-8',xml_declaration=True)
config('core',{'fs.defaultFS':'hdfs://127.0.0.1:19000','hadoop.tmp.dir':d/'tmp','hadoop.security.authentication':'simple'})
config('hdfs',{'dfs.replication':1,
'dfs.namenode.rpc-address':'127.0.0.1:19000','dfs.namenode.http-address':'127.0.0.1:19870',
'dfs.datanode.address':'127.0.0.1:19866','dfs.datanode.http.address':'127.0.0.1:19864',
'dfs.datanode.ipc.address':'127.0.0.1:19867','dfs.datanode.hostname':'127.0.0.1',
'dfs.webhdfs.enabled':'true','dfs.permissions.enabled':'false',
'dfs.namenode.name.dir':d/'dfs/name','dfs.datanode.data.dir':d/'dfs/data',
'dfs.namenode.safemode.extension':1000,
'dfs.namenode.handler.count':4,'dfs.datanode.handler.count':3})
config('yarn',{'yarn.resourcemanager.hostname':'127.0.0.1',
'yarn.resourcemanager.address':'127.0.0.1:18032','yarn.resourcemanager.scheduler.address':'127.0.0.1:18030',
'yarn.resourcemanager.resource-tracker.address':'127.0.0.1:18031','yarn.resourcemanager.webapp.address':'127.0.0.1:18088',
'yarn.resourcemanager.admin.address':'127.0.0.1:18033',
'yarn.nodemanager.hostname':'127.0.0.1','yarn.nodemanager.localizer.address':'127.0.0.1:18040',
'yarn.nodemanager.address':'127.0.0.1:18041','yarn.nodemanager.webapp.address':'127.0.0.1:18042',
'yarn.nodemanager.resource.memory-mb':1024,'yarn.nodemanager.resource.cpu-vcores':2,
'yarn.scheduler.minimum-allocation-mb':128,
'yarn.nodemanager.vmem-check-enabled':'false','yarn.nodemanager.pmem-check-enabled':'false',
'yarn.nodemanager.local-dirs':d/'yarn/local','yarn.nodemanager.log-dirs':d/'yarn/logs',
'yarn.timeline-service.enabled':'false','yarn.resourcemanager.client.thread-count':4,
'yarn.resourcemanager.scheduler.client.thread-count':4,'yarn.resourcemanager.resource-tracker.client.thread-count':4,
'yarn.nodemanager.container-manager.thread-count':3})
PY
java -version
hadoop version
hdfs namenode -format -force -nonInteractive >logs/format.log 2>&1
grep 'successfully formatted' logs/format.log
hdfs --daemon start namenode
hdfs --daemon start datanode
yarn --daemon start resourcemanager
yarn --daemon start nodemanager
```

```text
Mon Dec 28 14:47:50 UTC 2026
openjdk version "17.0.21.1" 2026-11-17
OpenJDK Runtime Environment Temurin-17.0.21.1+2 (build 17.0.21.1+2)
OpenJDK 64-Bit Server VM Temurin-17.0.21.1+2 (build 17.0.21.1+2, mixed mode, sharing)
Hadoop 3.4.3
Source code repository https://github.com/apache/hadoop.git -r 9d50c6884666e794e45102260a4017bb31802e1b
Compiled by stevel on 2026-02-13T14:23Z
Compiled on platform linux-x86_64
Compiled with protoc 3.23.4
From source with checksum 2331238c4c2929e66645316a32a8613
This command was run using /opt/m14-services/hadoop/share/hadoop/common/hadoop-common-3.4.3.jar
2026-12-28 06:47:52,933 INFO common.Storage: Storage directory /tmp/m14-data/hadoop/dfs/name has been successfully formatted.
WARNING: YARN_LOG_DIR has been replaced by HADOOP_LOG_DIR. Using value of YARN_LOG_DIR.
WARNING: YARN_PID_DIR has been replaced by HADOOP_PID_DIR. Using value of YARN_PID_DIR.
WARNING: YARN_LOG_DIR has been replaced by HADOOP_LOG_DIR. Using value of YARN_LOG_DIR.
WARNING: YARN_PID_DIR has been replaced by HADOOP_PID_DIR. Using value of YARN_PID_DIR.
total 16
-rw-r--r-- 1 box box 8 Dec 28 06:47 hadoop-box-datanode.pid
-rw-r--r-- 1 box box 8 Dec 28 06:47 hadoop-box-namenode.pid
-rw-r--r-- 1 box box 8 Dec 28 06:48 hadoop-box-nodemanager.pid
-rw-r--r-- 1 box box 8 Dec 28 06:47 hadoop-box-resourcemanager.pid
2026-12-28T14:48:32.090640+00:00
hadoop-box-datanode 3361922 -XX:ActiveProcessorCount=2 -Xmx256m -Xms128m
hadoop-box-namenode 3361755 -XX:ActiveProcessorCount=2 -Xmx256m -Xms128m
hadoop-box-nodemanager 3362457 -XX:ActiveProcessorCount=2 -Xmx256m -Xms128m
hadoop-box-resourcemanager 3362354 -XX:ActiveProcessorCount=2 -Xmx256m -Xms128m
GET http://127.0.0.1:19870/webhdfs/v1/?op=GETFILESTATUS HTTP 200
{'FileStatus': {'accessTime': 0, 'blockSize': 0, 'childrenNum': 0, 'fileId': 16385, 'group': 'supergroup', 'length': 0, 'modificationTime': 0, 'owner': 'box', 'pathSuffix': '', 'permission': '755', 'replication': 0, 'snapshotEnabled': True, 'storagePolicy': 0, 'type': 'DIRECTORY'}}
GET http://127.0.0.1:19870/jmx?qry=Hadoop:service=NameNode,name=NameNodeInfo HTTP 200
NameNode 3.4.3, r9d50c6884666e794e45102260a4017bb31802e1b Safemode=OFF liveDataNodes=1 127.0.0.1:19866 http=127.0.0.1:19864
GET http://127.0.0.1:18088/ws/v1/cluster/info HTTP 200
{'id': 1798469280096, 'startedOn': 1798469280096, 'state': 'STARTED', 'haState': 'ACTIVE', 'rmStateStoreName': 'org.apache.hadoop.yarn.server.resourcemanager.recovery.NullRMStateStore', 'resourceManagerVersion': '3.4.3', 'resourceManagerBuildVersion': '3.4.3 from 9d50c6884666e794e45102260a4017bb31802e1b by stevel source checksum c9603bc1c4231988d03efcad81a27cf', 'resourceManagerVersionBuiltOn': '2026-02-13T14:31Z', 'hadoopVersion': '3.4.3', 'hadoopBuildVersion': '3.4.3 from 9d50c6884666e794e45102260a4017bb31802e1b by stevel source checksum 2331238c4c2929e66645316a32a8613', 'hadoopVersionBuiltOn': '2026-02-13T14:23Z', 'haZooKeeperConnectionState': 'Could not find leader elector. Verify both HA and automatic failover are enabled.'}
GET http://127.0.0.1:18088/ws/v1/cluster/nodes HTTP 200
NodeManager {'version': '3.4.3', 'state': 'RUNNING', 'id': 'localhost:18041', 'nodeHTTPAddress': 'localhost:18042', 'availMemoryMB': 1024, 'availableVirtualCores': 2}
PASS HDFS + YARN readiness
```

### 独立 Rust 探测

外部探测源码保留在本机 `/tmp/m14-probes/`，用 rustc 链接工作区构建的 rlib。没有新建 Cargo 工程或引入 ignored 测试。以下为构建脚本和调用方式。

```bash
#!/bin/bash
set -euo pipefail
cd /workspace/rust-flink
T=/tmp/flink-m14-net-target
P=/tmp/m14-probes
tc=+1.85.1-x86_64-unknown-linux-gnu
/home/box/.cargo/bin/cargo "$tc" build --locked --offline --lib -p flink-filesystems -p flink-yarn -p rh-common-error -p tokio -p serde_json --target-dir "$T"
for name in "$@"; do
  /home/box/.cargo/bin/rustc "$tc" --edition=2021 -Dwarnings -L "dependency=$T/debug/deps" --extern "flink_filesystems=$T/debug/libflink_filesystems.rlib" --extern "rh_common_error=$T/debug/librh_common_error.rlib" --extern "flink_yarn=$T/debug/libflink_yarn.rlib" --extern "tokio=$T/debug/libtokio.rlib" --extern "serde_json=$T/debug/libserde_json.rlib" "$P/$name.rs" -o "$P/$name"
done
```

```bash
cd /tmp/m14-probes
bash a3-build.sh a3-webhdfs a3-yarn a3-wire
python3 a3-ready.py
./a3-webhdfs
```

### WebHDFS 读写和错误语义

`HadoopFileSystem` 通过 `WebHdfsConfig` 指向 19870，用户 box。测试创建两层目录，写入 UTF-8、全字节序列和大文件，核对 stat、exists、文件和目录列表。下面用同一路径关联 NameNode 和 DataNode 日志。覆盖冲突保留两端原字节，强制覆盖后再删除。文件不存在时 exists 返回 false，其他三个操作保留 HTTP 404。本轮无需修改 WebHDFS。

```text
HadoopFileSystem NN=http://127.0.0.1:19870 root=hdfs://127.0.0.1:19000/m14-hdfs-3393003
PASS mkdirs nested + idempotent, directories=2
PASS CREATE/OPEN 01.txt bytes=29 identical=true stat/exists/list(file)=OK mtime=1798469777096
PASS CREATE/OPEN 02.bin bytes=512 identical=true stat/exists/list(file)=OK mtime=1798469777225
PASS CREATE/OPEN 03-large.bin bytes=1310851 identical=true stat/exists/list(file)=OK mtime=1798469777385
PASS list_status ["01.txt", "02.bin", "03-large.bin"]
PASS rename_atomic cross-directory bytes=1310851 identical=true
PASS rename_atomic NoOverwrite conflict src/dst unchanged | Io: RENAME failed with HTTP 403
PASS rename_atomic OVERWRITE bytes=512 identical=true
PASS delete(file), non-recursive delete(nonempty) refused | Io: DELETE failed with HTTP 403
PASS recursive delete subtree absent
PASS missing exists=false | Io: GETFILESTATUS failed with HTTP 404
PASS missing exists=false | Io: OPEN failed with HTTP 404
PASS missing exists=false | Io: LISTSTATUS failed with HTTP 404
PASS WebHDFS all assertions
2026-12-28 06:56:17,293 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "PUT /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=CREATE&overwrite=false&user.name=box HTTP/1.1" 307 0 "-" "-"
2026-12-28 06:56:17,415 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "GET /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=OPEN&user.name=box HTTP/1.1" 307 0 "-" "-"
2026-12-28 06:56:17,477 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "PUT /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=RENAME&destination=%2Fm14-hdfs-3393003%2Fout%2Frenamed.bin&renameoptions=NONE&user.name=box HTTP/1.1" 200 0 "-" "-"
2026-12-28 06:56:17,535 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "PUT /webhdfs/v1/m14-hdfs-3393003/in/02.bin?op=RENAME&destination=%2Fm14-hdfs-3393003%2Fout%2Frenamed.bin&renameoptions=NONE&user.name=box HTTP/1.1" 403 208 "-" "-"
2026-12-28 06:56:17,660 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "PUT /webhdfs/v1/m14-hdfs-3393003/in/02.bin?op=RENAME&destination=%2Fm14-hdfs-3393003%2Fout%2Frenamed.bin&renameoptions=OVERWRITE&user.name=box HTTP/1.1" 200 0 "-" "-"
2026-12-28 06:56:17,735 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "DELETE /webhdfs/v1/m14-hdfs-3393003?op=DELETE&recursive=false&user.name=box HTTP/1.1" 403 209 "-" "-"
2026-12-28 06:56:17,749 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "DELETE /webhdfs/v1/m14-hdfs-3393003?op=DELETE&recursive=true&user.name=box HTTP/1.1" 200 16 "-" "-"
2026-12-28 06:56:17,779 INFO http.requests.namenode: 127.0.0.1 - - [28/Dec/2026:14:56:17 +0000] "GET /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=OPEN&user.name=box HTTP/1.1" 404 167 "-" "-"
2026-12-28 06:56:17,314 INFO datanode.webhdfs: 127.0.0.1 PUT /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=CREATE&user.name=box&namenoderpcaddress=127.0.0.1:19000&createflag=&createparent=true&overwrite=false 201
2026-12-28 06:56:17,452 INFO datanode.webhdfs: 127.0.0.1 GET /webhdfs/v1/m14-hdfs-3393003/in/03-large.bin?op=OPEN&user.name=box&namenoderpcaddress=127.0.0.1:19000&offset=0 200
```

![NameNode Overview，3.4.3，安全模式关闭](./screenshots/track_a_hdfs_nn_ui.png)

### YARN 真实提交与原生协议

RM REST 的默认身份为 dr.who。前两次 curl 仅申请 ID，实际提交为 0003、0004、0005。每次由 `HttpYarnClient` 和 `YarnApplicationFileUploader` 将 run.sh 上传到 HDFS、读回和校验，NM 本地化脚本并启动同机 Rust 探测 AM。这里没有运行 Flink 作业。AM 申请 256 MiB 和 1 个 vcore，工作容器申请 128 MiB 和 1 个 vcore。

1. 0003 首次验证。集群使用 SIMPLE，但调度和容器端口要求 TOKEN。原烟测确实失败。探测 AM 读取 YARN 注入的 HDTS，以 AMRMToken 进行 SASL 认证，从真实 allocate 响应解析字段 9，使用签发的 NMToken 完成 NM 请求。没有关闭认证，也没有把认证拒绝算作业务成功。
2. 0004 验证修复后的高层客户端。NativeYarnAmrmClient 自动把 RM 颁发的节点凭据交给配对的 NM 客户端。实际申请并启动工作容器，NM 对外返回 RUNNING，随后 stop 获得确认，RM 心跳返回 Released。容器命令是短期 sleep，未验证业务负载。
3. 0005 用修复后的 Apache Protobuf 类型复测。以 127.0.0.1:18041 为 HDTS 别名，在权限 0700 的临时目录中保存本次 NMToken，文件权限 0600。空查询、未知 ID、空停止及真实 AM 容器查询共用节点客户端。Java 返回的未知容器异常含完整堆栈，见合并日志。脚本也使用该凭据复测。每次 Kill 后轮询报告和列表并按所有权标记回收 staging。令牌已随目录删除。

```bash
cd /tmp/m14-probes
export CARGO_TARGET_DIR=/tmp/flink-m14-net-target HADOOP_USER_NAME=box
D=/tmp/m14-data/hadoop/private
./a3-yarn simple
./a3-wire
./a3-yarn submit native
id=$(cat "$D/id")
# 等待 $D/$id.am.log 出现 PASS native AMRM
./a3-yarn show "$id"
./a3-yarn kill "$id"
./a3-yarn submit
id=$(cat "$D/id")
# 等待 AM 通过 allocate 写入 $D/$id.nm
./a3-yarn show "$id"
./a3-yarn nm "$id"
export YARN_NM_TOKEN_FILE="$D/$id.nm"
/workspace/rust-flink/tools/yarn_native_interop_smoke.sh --rm-url http://127.0.0.1:18088 --nm-addr 127.0.0.1:18041 --webhdfs-url http://127.0.0.1:19870 --transport-mode hrpc
./a3-yarn kill "$id"
```

```text
GET http://127.0.0.1:18088/ws/v1/cluster/info
GET http://127.0.0.1:19870/webhdfs/v1/?op=GETFILESTATUS
    Blocking waiting for file lock on build directory
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 5.95s
hrpc v9 SIMPLE getContainerStatuses([]) 127.0.0.1:18041
Error: RhError { code: Rpc, message: "Hadoop IPC FATAL (FatalUnauthorized) org.apache.hadoop.security.AccessControlException: SIMPLE authentication is not enabled.  Available:[TOKEN]", source: None }
PASS HttpYarnClient GET /ws/v1/cluster/info YarnClusterInfo { id: 1798469280096, started_on: 1798469280096, state: "STARTED", ha_state: "ACTIVE", resource_manager_version: "3.4.3", hadoop_version: "3.4.3" }
PASS GET /ws/v1/cluster/apps count=1
GET scheduler QueueInfo { name: "default", capacity: ResourceSpec { memory_mb: 1024, vcores: 2 }, available: ResourceSpec { memory_mb: 1024, vcores: 2 } }
PASS POST /ws/v1/cluster/apps/new-application -> application_1798469280096_0004
PASS WebHDFS staging hdfs://127.0.0.1:19000/rust-flink-m14/.flink/application_1798469280096_0004/run.sh bytes=170 crc32=4cc435d1 readback=true
PASS POST /ws/v1/cluster/apps submitted application_1798469280096_0004 managed AM=256MiB/1vcore
GET report application_1798469280096_0004 state=Accepted queue=root.default name="Rust-Flink M14 Track A" attempt=1 diagnostics=
PASS GET applications count=2 contains=application_1798469280096_0004
YARN launched Rust AM id=application_1798469280096_0004 CONTAINER_ID=container_1798469280096_0004_01_000001
HDTS token kind=YARN_AM_RM_TOKEN (value omitted)
PASS NativeYarnAmrmClient 127.0.0.1:18030 TOKEN registerApplicationMaster application_1798469280096_0004
PASS NativeYarnAmrmClient allocate id=container_1798469280096_0004_01_000002 node=localhost:18041 request_id=14
PASS paired NM client localhost:18041 getContainerStatuses([]) via RM-issued NMToken
PASS startContainers(container_1798469280096_0004_01_000002) via container launch token
PASS getContainerStatuses(container_1798469280096_0004_01_000002) state=RUNNING
PASS stopContainers(container_1798469280096_0004_01_000002) acknowledged
PASS allocate completed container_1798469280096_0004_01_000002 exit=Released
PASS native AMRM -> NM authenticated lifecycle
GET report application_1798469280096_0004 state=Running queue=root.default name="Rust-Flink M14 Track A" attempt=1 diagnostics=
PASS GET applications count=2 contains=application_1798469280096_0004
PUT /ws/v1/cluster/apps/application_1798469280096_0004/state KILLED
GET report application_1798469280096_0004 state=Killed diagnostics=Application application_1798469280096_0004 was killed by user dr.who
PASS WebHDFS staging cleanup application_1798469280096_0004
PASS REST application application_1798469280096_0004 KILLED (report + list)
PASS HttpYarnClient GET /ws/v1/cluster/info YarnClusterInfo { id: 1798469280096, started_on: 1798469280096, state: "STARTED", ha_state: "ACTIVE", resource_manager_version: "3.4.3", hadoop_version: "3.4.3" }
PASS GET /ws/v1/cluster/apps count=2
GET scheduler QueueInfo { name: "default", capacity: ResourceSpec { memory_mb: 1024, vcores: 2 }, available: ResourceSpec { memory_mb: 1024, vcores: 2 } }
PASS POST /ws/v1/cluster/apps/new-application -> application_1798469280096_0005
PASS WebHDFS staging hdfs://127.0.0.1:19000/rust-flink-m14/.flink/application_1798469280096_0005/run.sh bytes=166 crc32=0686d0f1 readback=true
PASS POST /ws/v1/cluster/apps submitted application_1798469280096_0005 managed AM=256MiB/1vcore
GET report application_1798469280096_0005 state=Accepted queue=root.default name="Rust-Flink M14 Track A" attempt=1 diagnostics=
PASS GET applications count=3 contains=application_1798469280096_0005
YARN launched Rust AM id=application_1798469280096_0005 CONTAINER_ID=container_1798469280096_0005_01_000001
HDTS token kind=YARN_AM_RM_TOKEN (value omitted)
PASS 127.0.0.1:18030 TOKEN registerApplicationMaster queue=Some("root.default") max=Some(ResourceProto { memory: Some(1024), virtual_cores: Some(2) })
allocate response_id=1 nodes=Some(1) grants=0
allocate response_id=2 nodes=Some(1) grants=1
PASS apache::AllocateResponseProto.nm_tokens[0] tag=9 node=NodeIdProto { host: Some("localhost"), port: Some(18041) } kind=NMToken (value omitted)
GET report application_1798469280096_0005 state=Running queue=root.default name="Rust-Flink M14 Track A" attempt=1 diagnostics=
PASS GET applications count=3 contains=application_1798469280096_0005
```

```text
PASS 127.0.0.1:18041 hrpc v9 TOKEN getContainerStatuses([]) status=0 failed_requests=0
PASS getContainerStatuses(unknown) failed_requests=1 class=org.apache.hadoop.yarn.exceptions.YarnException
message=Container container_1798469280096_0005_01_999999 is not handled by this NodeManager
PASS stopContainers([]) succeeded_requests=0 failed_requests=0
PASS getContainerStatuses(container_1798469280096_0005_01_000001) state=RUNNING
```

```text
GET http://127.0.0.1:18088/ws/v1/cluster/info
GET http://127.0.0.1:19870/webhdfs/v1/?op=GETFILESTATUS
   Compiling flink-connectors v0.1.0 (/workspace/rust-flink/crates/flink-connectors)
   Compiling flink-streaming-runtime v0.1.0 (/workspace/rust-flink/crates/flink-streaming-runtime)
   Compiling flink-runtime-control v0.1.0 (/workspace/rust-flink/crates/flink-runtime-control)
   Compiling flink-yarn v0.1.0 (/workspace/rust-flink/crates/flink-yarn)
    Finished `dev` profile [unoptimized + debuginfo] target(s) in 9.66s
hrpc v9 TOKEN getContainerStatuses([]) 127.0.0.1:18041
YARN smoke OK
PUT /ws/v1/cluster/apps/application_1798469280096_0005/state KILLED
GET report application_1798469280096_0005 state=Killed diagnostics=Application application_1798469280096_0005 was killed by user dr.who
PASS WebHDFS staging cleanup application_1798469280096_0005
PASS REST application application_1798469280096_0005 KILLED (report + list)
```

### hrpc v9 响应头与连接复用

`a3-wire` 用公开 IPC 消息类型另开真实 TCP 连接发送 7 字节前导、连接上下文和方法帧，直接解包 RpcResponseHeaderProto。18030 和 18041 在认证阶段拒绝 SIMPLE，call_id 为无符号的 −1，未执行对应方法。18032 的 HrpcClient 连续调用 getClusterMetrics，查询不存在的应用得到 ERROR 后复用同一连接再次成功。TOKEN 成功路径见上方 AM、NM 输出。

```text
TX 127.0.0.1:18032 preamble=[68, 72, 70, 63, 09, 00, 00] context_id=-3 len=91 call_id=0 len=106 org.apache.hadoop.yarn.api.ApplicationClientProtocolPB.getClusterMetrics proto=[]
RX 18032 frame=46 header=27 RpcResponseHeaderProto RpcResponseHeaderProto { call_id: 0, status: Success, server_ipc_version_num: Some(9), exception_class_name: None, error_msg: None, error_detail: None, client_id: Some([109, 49, 52, 45, 114, 117, 115, 116, 45, 102, 108, 105, 110, 107, 45, 65]), retry_count: Some(0) }
PASS 18032 status=SUCCESS getClusterMetrics protobuf=[0a, 10, 08, 01, 10, 00, 18, 01, 20, 00, 28, 00, 30, 00, 38, 00, 40, 00]
TX 127.0.0.1:18030 preamble=[68, 72, 70, 63, 09, 00, 00] context_id=-3 len=91 call_id=0 len=138 org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB.registerApplicationMaster proto=[0a, 09, 31, 32, 37, 2e, 30, 2e, 30, 2e, 31, 10, ff, ff, ff, ff, ff, ff, ff, ff, ff, 01, 1a, 00]
RX 18030 frame=126 header=126 RpcResponseHeaderProto RpcResponseHeaderProto { call_id: 4294967295, status: Fatal, server_ipc_version_num: Some(9), exception_class_name: Some("org.apache.hadoop.security.AccessControlException"), error_msg: Some("SIMPLE authentication is not enabled.  Available:[TOKEN]"), error_detail: Some(FatalUnauthorized), client_id: Some([]), retry_count: Some(-1) }
PASS 18030 status=FATAL exception_class_name=org.apache.hadoop.security.AccessControlException error_msg=SIMPLE authentication is not enabled.  Available:[TOKEN]
TX 127.0.0.1:18041 preamble=[68, 72, 70, 63, 09, 00, 00] context_id=-3 len=93 call_id=0 len=111 org.apache.hadoop.yarn.api.ContainerManagementProtocolPB.getContainerStatuses proto=[]
RX 18041 frame=126 header=126 RpcResponseHeaderProto RpcResponseHeaderProto { call_id: 4294967295, status: Fatal, server_ipc_version_num: Some(9), exception_class_name: Some("org.apache.hadoop.security.AccessControlException"), error_msg: Some("SIMPLE authentication is not enabled.  Available:[TOKEN]"), error_detail: Some(FatalUnauthorized), client_id: Some([]), retry_count: Some(-1) }
PASS 18041 status=FATAL exception_class_name=org.apache.hadoop.security.AccessControlException error_msg=SIMPLE authentication is not enabled.  Available:[TOKEN]
```

```text
PASS 127.0.0.1:18032 hrpc v9 SIMPLE getClusterMetrics call=0 num_node_managers=1 protobuf=[0a, 10, 08, 01, 10, 00, 18, 01, 20, 00, 28, 00, 30, 00, 38, 00, 40, 00]
PASS 127.0.0.1:18032 hrpc v9 SIMPLE getClusterMetrics call=1 num_node_managers=1 protobuf=[0a, 10, 08, 01, 10, 00, 18, 01, 20, 00, 28, 00, 30, 00, 38, 00, 40, 00]
getApplicationReport(missing) | Rpc: Hadoop IPC ERROR (ErrorApplication) org.apache.hadoop.yarn.exceptions.ApplicationNotFoundException: Application with id 'application_1_999999' doesn't exist in RM. Please check that the job submission was successful.
PASS 127.0.0.1:18032 getClusterMetrics on same connection after ERROR
127.0.0.1:18030 SIMPLE registerApplicationMaster | Rpc: Hadoop IPC FATAL (FatalUnauthorized) org.apache.hadoop.security.AccessControlException: SIMPLE authentication is not enabled.  Available:[TOKEN]
PASS AMRM SIMPLE rejection decoded
```

### A3 修复及回归

- `flink-yarn/src/ipc/yarn_protos.rs` 原 Apache 分配模型跳过字段 9。加入 NMTokenProto 及注册响应字段 6、分配响应字段 9。注册恢复字段由发行包 javap 和确定性字节测试核对，本轮未模拟真实 AM 重启。
- `client/native/{amrm,node_manager,wire}.rs` 按节点区分登录令牌与容器启动令牌，重连保留凭据，轮换后重建连接，显式 SASL 配置优先。补充字段、脱敏、轮换、无效批次和成对客户端回归。回环测试和真实服务证据分开统计。
- 补充 `HttpYarnClient::get_cluster_info` 及 JSON 包装字段回归。烟测脚本支持指定 CARGO_TARGET_DIR 和按地址读取 HDTS 中的 NMToken，未提供时仍走 SIMPLE。REST 提交和 Kill 的 JSON 本轮无需修正。

![ResourceManager 中三次提交和 KILLED 结果](./screenshots/track_a_yarn_rm_ui.png)

```text
2026-12-28T14:58:11.064201+00:00
GET http://127.0.0.1:19870/dfshealth.html 200 bytes= 18995
GET http://127.0.0.1:18088/cluster 200 bytes= 15827
RM application_1798469280096_0005 Rust-Flink M14 Track A dr.who KILLED KILLED 1798469778877 1798469794378
RM application_1798469280096_0003 Rust-Flink M14 Track A dr.who KILLED KILLED 1798469509915 1798469589115
RM application_1798469280096_0004 Rust-Flink M14 Track A dr.who KILLED KILLED 1798469764594 1798469776455
```

### 停服与最终核验

截图前后均验证页面返回 200。逐个核对 PID 和 Java 主类后发送 SIGTERM。NM 首轮 16 秒等待到期，复查时已退出，随后停止其余服务并删除 Hadoop 目录。

```text
2026-12-28T14:58:43.166003+00:00
SIGTERM 3362457 nodemanager
2026-12-28T14:59:10.262021+00:00
nodemanager 3362457 exited
SIGTERM 3362354 resourcemanager
SIGTERM 3361922 datanode
SIGTERM 3361755 namenode
PASS Hadoop/YARN JVMs=0 Rust AMs=0
PASS TCP listeners=0 on 18030..18088, 19000..19002, 19090, 19249, 19864..19870
PASS removed /tmp/m14-data/hadoop
2026-12-28T14:59:11.911189+00:00
```

```bash
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu fmt -p flink-filesystems -p flink-metrics -p flink-yarn -- --check
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu clippy -p flink-filesystems -p flink-metrics -p flink-yarn --all-targets --target-dir /tmp/flink-m14-net-target -- -D warnings
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test -p flink-filesystems -p flink-metrics -p flink-yarn --target-dir /tmp/flink-m14-net-target -- --test-threads=4
```

```text
2026-12-28T15:01:16.444672+00:00
PASS SHA-256 unchanged for all 55 Cargo.toml / Cargo.lock files (A1, A3, final)
4444dd3468bacbd44229334ef5ae9b88aa7c33b65a96cbe0552e449195853d7b  Cargo.toml
00e4ce2aa7f79aedaccc2b2a4b6c795078a551ff7dbc1e5456c0561db92c877e  Cargo.lock
PASS Track A services stopped, Hadoop/YARN JVMs=0, minio/prometheus/hadoop data dirs absent
Other directories under /tmp/m14-data/ = java_flink_bench, postgres
track_a_hdfs_nn_ui.png 1440x900 95519 bytes SHA256 41c2fbe738e6a23f9283ee204aa96723e97b8dd4e7546742a32ee6fcbfa7d48c
track_a_hrpc_webhdfs_terminal.png 1440x1080 266835 bytes SHA256 ce8269c03c09c7eed6dde71f1fd479237d828f2cc6b2b481a7c1a6463f5b8f20
track_a_minio_ui.png 1440x900 356435 bytes SHA256 4f790365ad0fee77d5af3982f4817b2529337a1c5d77a2de68ac189bf8339700
track_a_prometheus_targets.png 1440x900 47783 bytes SHA256 3cd310ef217628f90a9d00a2ac1581c6be0467757040e3f4ef76d1592c7fa97f
track_a_yarn_rm_ui.png 1440x900 121567 bytes SHA256 54d32eb9ffc699247f883a37183ed0ca7eca4f7ab62380fc79fad8101b919912
PASS fmt diff=0 clippy warnings=0 tests=205 passed, 0 failed, 0 ignored
```

共享目录中仍有其他任务的数据（java_flink_bench, postgres），未停止其他任务的进程或删除其数据。
停服核验时整个端口范围均无监听。后续复查曾见 18083 出现临时监听，该端口未分配给本轮任何 Hadoop 守护进程。

## A1 · MinIO 与 S3

![MinIO 与 S3](./screenshots/track_a_minio_ui.png)

实测日期为 2026-12-28，时间戳取自测试机 UTC。使用本机 MinIO 进程、专用全新数据目录和真实签名 HTTP 请求。最终 10 组探测全部通过，额外的条件分片提交及 8 路并发独占写入也通过。

### 启动、版本和建桶

在独立终端启动，随后用 curl 验证存活并创建桶。crate 没有建桶 API。实际 PID 为 3315222。

```bash
mkdir /tmp/m14-data/minio
cd /tmp/m14-data/minio
exec env MINIO_ROOT_USER=minioadmin MINIO_ROOT_PASSWORD=minioadmin123 /opt/m14-services/minio/minio server /tmp/m14-data/minio --address 127.0.0.1:19001 --console-address 127.0.0.1:19002
```

```bash
/opt/m14-services/minio/minio --version
ss -ltnp '( sport = :19001 or sport = :19002 )'
curl --noproxy '*' -fsS --max-time 5 -i http://127.0.0.1:19001/minio/health/live
curl --noproxy '*' -fsS --max-time 5 -i --aws-sigv4 'aws:amz:us-east-1:s3' -u 'minioadmin:minioadmin123' -X PUT -d '' http://127.0.0.1:19001/flink-m14-test
```

```text
Mon Dec 28 14:31:41 UTC 2026
minio version RELEASE.2025-09-07T16-13-09Z (commit-id=07c3a429bfed433e49018cb0f78a52145d4bedeb)
Runtime: go1.24.6 linux/amd64
License: GNU AGPLv3 - https://www.gnu.org/licenses/agpl-3.0.html
Copyright: 2015-2025 MinIO, Inc.
State  Recv-Q Send-Q Local Address:Port  Peer Address:PortProcess                            
LISTEN 0      4096       127.0.0.1:19001      0.0.0.0:*    users:(("minio",pid=3315222,fd=8))
LISTEN 0      4096       127.0.0.1:19002      0.0.0.0:*    users:(("minio",pid=3315222,fd=3))
LISTEN 0      4096           [::1]:19001         [::]:*    users:(("minio",pid=3315222,fd=9))
HTTP/1.1 200 OK
Accept-Ranges: bytes
Content-Length: 0
Server: MinIO
Strict-Transport-Security: max-age=31536000; includeSubDomains
Vary: Origin
X-Amz-Id-2: 58281e7f608e5ae1e870abda0386ad6618a5795df1de5b98b180ddf466eee7ef
X-Amz-Request-Id: 18F5716459354454
X-Content-Type-Options: nosniff
X-Xss-Protection: 1; mode=block
Date: Mon, 28 Dec 2026 14:31:42 GMT

HTTP/1.1 200 OK
Accept-Ranges: bytes
Content-Length: 0
Location: /flink-m14-test
Server: MinIO
Strict-Transport-Security: max-age=31536000; includeSubDomains
Vary: Origin
Vary: Accept-Encoding
X-Amz-Id-2: 58281e7f608e5ae1e870abda0386ad6618a5795df1de5b98b180ddf466eee7ef
X-Amz-Request-Id: 18F5716459C0C1C9
X-Content-Type-Options: nosniff
X-Ratelimit-Limit: 3130
X-Ratelimit-Remaining: 3130
X-Xss-Protection: 1; mode=block
Date: Mon, 28 Dec 2026 14:31:42 GMT
```

### Rust 探测命令

在 /workspace/rust-flink 构建。探测源码及辅助脚本留在 /tmp/m14-probes/。使用 S3FileSystem::new、S3Config、Path、FileSystem 和 WriteMode，设置 us-east-1、path_style_access=true、分片阈值和每片大小均为 5 MiB。请求由 crate 的 SigV4 实现签名。用 stat 取得 FileStatus，按字节比较 GET 的完整内容，同时检查长度、路径、修改时间和目录属性。原始基线源码在 a1-before.rs，最终版本在 a1.rs。

```bash
#!/bin/bash
set -euo pipefail
cd /workspace/rust-flink
target=/tmp/flink-m14-net-target
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --offline --lib -p flink-filesystems -p rh-common-error --target-dir /tmp/flink-m14-net-target
/home/box/.cargo/bin/rustc +1.85.1-x86_64-unknown-linux-gnu --edition=2021 -Dwarnings -L "dependency=$target/debug/deps" --extern "flink_filesystems=$target/debug/libflink_filesystems.rlib" --extern "rh_common_error=$target/debug/librh_common_error.rlib" /tmp/m14-probes/a1.rs -o /tmp/m14-probes/a1
bash /tmp/m14-probes/a1-run.sh
bash /tmp/m14-probes/a1-race.sh
```

```bash
#!/bin/bash
set -euo pipefail
n=0
date -u
for task in objects multipart exclusive implicit marked trailing empty nonrecursive conflicts pages; do
    /tmp/m14-probes/a1 "$task" || { echo "FAIL $task"; n=$((n+1)); }
done
echo "A1 total=10 failed=$n"
test "$n" = 0

#!/bin/bash
set -eu
target=/tmp/flink-m14-net-target
/home/box/.cargo/bin/rustc +1.85.1-x86_64-unknown-linux-gnu --edition=2021 -Dwarnings -L "dependency=$target/debug/deps" --extern "flink_filesystems=$target/debug/libflink_filesystems.rlib" --extern "rh_common_error=$target/debug/librh_common_error.rlib" /tmp/m14-probes/a1-race.rs -o /tmp/m14-probes/a1-race
/tmp/m14-probes/a1-race
```

### 复现与修复

1. 实测该 MinIO 版本忽略 CopyObject 的目标 If-None-Match 条件。原实现误报独占移动成功，覆盖已有目标后删除源，8 个并发写入者均报告成功。用独立签名 curl 脚本 `bash /tmp/m14-probes/a1-wire.sh` 对同一已存在的目标比较 COPY 和普通 PUT。前者返回 200 并写入 src，后者返回 412。下方保留请求与响应摘录。

```bash
#!/bin/bash
set -euo pipefail
bucket=http://127.0.0.1:19001/flink-m14-test
signed_curl() {
    curl --noproxy '*' --max-time 10 -sS --aws-sigv4 'aws:amz:us-east-1:s3' -u 'minioadmin:minioadmin123' "$@"
}
signed_curl -I "$bucket/wire/missing"
for key in src dst; do signed_curl -f -X PUT -d "$key" -w "PUT $key %{http_code}\n" "$bucket/wire/$key"; done
signed_curl -i -X PUT -d '' -H 'If-None-Match: *' -H 'x-amz-copy-source: /flink-m14-test/wire/src' "$bucket/wire/dst"
printf '\nGET dst after conditional COPY: '; signed_curl -f "$bucket/wire/dst"; echo
signed_curl -i -X PUT -d 'replaced' -H 'If-None-Match: *' "$bucket/wire/dst"
printf '\nGET dst after conditional PUT: '; signed_curl -f "$bucket/wire/dst"; echo
for key in src dst; do signed_curl -f -X DELETE -w "DELETE $key %{http_code}\n" "$bucket/wire/$key"; done
```

```text
HTTP/1.1 404 Not Found
Server: MinIO
X-Minio-Error-Code: NoSuchKey
PUT src 200
PUT dst 200
HTTP/1.1 200 OK
Server: MinIO
<CopyObjectResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LastModified>2026-12-28T14:33:40.484Z</LastModified><ETag>&#34;25d902c24283ab8cfbac54dfa101ad31&#34;</ETag></CopyObjectResult>
GET dst after conditional COPY: src
HTTP/1.1 412 Precondition Failed
Server: MinIO
<Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold</Message><Key>wire/dst</Key><BucketName>flink-m14-test</BucketName><Resource>/flink-m14-test/wire/dst</Resource><RequestId>18F5717FF00B116C</RequestId><HostId>58281e7f608e5ae1e870abda0386ad6618a5795df1de5b98b180ddf466eee7ef</HostId></Error>
GET dst after conditional PUT: src
```

在 crates/flink-filesystems/src/object_store/mod.rs 中，独占移动先检查目标。对于 404 且带有 MinIO 响应标识的目标，读取源字节后用条件 PUT 或条件分片提交发布，成功后才删除源。仅预查 HEAD 无法防止并发竞争。代价是独占移动需要客户端缓存单个完整对象，识别依赖 Server 或 X-Minio-Error-Code 头。覆盖模式继续使用服务端复制。

2. 无尾斜杠的目录调用 delete(path, false) 时，原实现对不存在的同名精确键发送 DELETE，报告成功但目录仍在。现在先区分文件和目录，检查子项，拒绝非空目录并按实际带斜杠的键删除空标记。此逻辑在 S3 与 OSS 的公共对象存储层。
3. 仓库 `flink-fs-tests/src/harness.rs` 的一致性约定明确要求 `rename_atomic` 拒绝对象存储目录。基线目录移动失败属于既有限制。新增 `S3FileSystem::rename_directory` 显式完成同桶、非原子的前缀移动，逐页复制，全部成功后仅按已复制的键批量删除。拒绝重叠路径、非空目标和跨桶移动。移动期间应避免其他写入。复制失败保留所有源键，目标可能已有部分副本，删除阶段失败可能残留源键。原子接口仍拒绝目录，最终探测分别断言了这两种行为。

基线原始输出摘录如下。初始 7 组失败包括目录接口能力缺口，并非 7 个独立缺陷。未复现额外的签名、URL 编码、XML 或分页错误。

```text
rename NoOverwrite to existing file: Ok(()) src_exists=false dst=[102, 114, 111, 109]
FAIL exclusive
rename_atomic(s3://flink-m14-test/implicit/from, s3://flink-m14-test/implicit/to, NoOverwrite) source_is_dir=true
Error: RhError { code: Io, message: "CopyObject failed with HTTP 404", source: None }
FAIL implicit
rename_atomic(s3://flink-m14-test/marked/from, s3://flink-m14-test/marked/to, NoOverwrite) source_is_dir=true
Error: RhError { code: Io, message: "CopyObject failed with HTTP 404", source: None }
FAIL marked
rename_atomic(s3://flink-m14-test/trailing/from/, s3://flink-m14-test/trailing/to/, NoOverwrite) source_is_dir=true
Error: RhError { code: Io, message: "expected an object key, got a directory", source: None }
FAIL trailing
rename_atomic(s3://flink-m14-test/empty/from, s3://flink-m14-test/empty/to, NoOverwrite) source_is_dir=true
Error: RhError { code: Io, message: "CopyObject failed with HTTP 404", source: None }
FAIL empty
delete nonempty dir without trailing slash, recursive=false: Ok(()) exists=true
FAIL nonrecursive
Error: RhError { code: Io, message: "CopyObject failed with HTTP 404", source: None }
FAIL conflicts
A1 total=10 failed=7
multipart NoOverwrite to existing object: Err(RhError { code: Io, message: "CompleteMultipartUpload failed with HTTP 412", source: None }); final_len=8
write_atomic NoOverwrite 8 writers: winners=[0, 1, 2, 3, 4, 5, 6, 7] stored=5 entries=2 expected=2
```

### 最终实测原始输出

objects 覆盖文本、二进制、中文与特殊字符、深层路径、超过 1 MiB 的单次 PUT、文件和多对象列举、同名前缀隔离、单文件移动、原子覆盖、删除和缺失对象。缺失 GET 同时断言 ErrorCode::Io 与 HTTP 404。multipart 强制分成两片，移动前后均校验全部字节。pages 对移动前后的 1,003 个键逐个核对名称和大小，并在首尾和分页边界抽读。

```text
Mon Dec 28 14:37:53 UTC 2026
BEGIN objects S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
exists/stat/GET s3://flink-m14-test/objects/data/hello.txt bytes=10 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data/bytes.bin bytes=512 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data/多级/标点 +%&#?/深层/file '中文' +%#?&<x>= ~.txt bytes=11 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data/large.bin bytes=1100123 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data-old/other bytes=7 mtime_ms=1798468673000 identical=true
LIST s3://flink-m14-test/objects [("/objects/data", true, 0), ("/objects/data-old", true, 0)]
LIST s3://flink-m14-test/objects/data [("/objects/data/bytes.bin", false, 512), ("/objects/data/hello.txt", false, 10), ("/objects/data/large.bin", false, 1100123), ("/objects/data/多级", true, 0)]
LIST s3://flink-m14-test/objects/data/多级/标点 +%&#?/深层 [("/objects/data/多级/标点 +%&#?/深层/file '中文' +%#?&<x>= ~.txt", false, 11)]
duplicate PUT: Io: PutObject failed with HTTP 412
missing: Io: GetObject failed with HTTP 404
exists/stat/GET s3://flink-m14-test/objects/data/移动 +%&#?.txt bytes=11 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data/hello.txt bytes=3 mtime_ms=1798468673000 identical=true
exists/stat/GET s3://flink-m14-test/objects/data-old/other bytes=7 mtime_ms=1798468673000 identical=true
single file DELETE / recursive DELETE / prefix isolation OK
PASS objects
BEGIN multipart S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
exists/stat/GET s3://flink-m14-test/multipart/分片 +&.bin bytes=6291519 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/multipart/大文件新路径.bin bytes=6291519 mtime_ms=1798468674000 identical=true
multipart threshold/part_size=5242880 parts=2
PASS multipart
BEGIN exclusive S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
rename NoOverwrite to existing file: Err(RhError { code: Io, message: "destination exists", source: None }) src_exists=true dst=[107, 101, 101, 112]
PASS exclusive
BEGIN implicit S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
rename_atomic rejected prefix as required: Io: GetObject failed with HTTP 404
rename_directory(s3://flink-m14-test/implicit/from, s3://flink-m14-test/implicit/to, NoOverwrite) source_is_dir=true
exists/stat/GET s3://flink-m14-test/implicit/from-other/keep bytes=8 mtime_ms=1798468674000 identical=true
LIST s3://flink-m14-test/implicit/to [("/implicit/to/a", false, 1), ("/implicit/to/empty-child", true, 0), ("/implicit/to/中文 +%&", true, 0)]
exists/stat/GET s3://flink-m14-test/implicit/to/a bytes=1 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/implicit/to/中文 +%&/deep/x?#<> bytes=2 mtime_ms=1798468674000 identical=true
PASS implicit
BEGIN marked S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
rename_atomic rejected prefix as required: Io: GetObject failed with HTTP 404
rename_directory(s3://flink-m14-test/marked/from, s3://flink-m14-test/marked/to, NoOverwrite) source_is_dir=true
exists/stat/GET s3://flink-m14-test/marked/from-other/keep bytes=8 mtime_ms=1798468674000 identical=true
LIST s3://flink-m14-test/marked/to [("/marked/to/a", false, 1), ("/marked/to/empty-child", true, 0), ("/marked/to/中文 +%&", true, 0)]
exists/stat/GET s3://flink-m14-test/marked/to/a bytes=1 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/marked/to/中文 +%&/deep/x?#<> bytes=2 mtime_ms=1798468674000 identical=true
PASS marked
BEGIN trailing S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
rename_atomic rejected prefix as required: Io: expected an object key, got a directory
rename_directory(s3://flink-m14-test/trailing/from/, s3://flink-m14-test/trailing/to/, NoOverwrite) source_is_dir=true
exists/stat/GET s3://flink-m14-test/trailing/from-other/keep bytes=8 mtime_ms=1798468674000 identical=true
LIST s3://flink-m14-test/trailing/to/ [("/trailing/to/a", false, 1), ("/trailing/to/empty-child", true, 0), ("/trailing/to/中文 +%&", true, 0)]
exists/stat/GET s3://flink-m14-test/trailing/to/a bytes=1 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/trailing/to/中文 +%&/deep/x?#<> bytes=2 mtime_ms=1798468674000 identical=true
PASS trailing
BEGIN empty S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
rename_atomic rejected prefix as required: Io: GetObject failed with HTTP 404
rename_directory(s3://flink-m14-test/empty/from, s3://flink-m14-test/empty/to, NoOverwrite) source_is_dir=true
exists/stat/GET s3://flink-m14-test/empty/from-other/keep bytes=8 mtime_ms=1798468674000 identical=true
LIST s3://flink-m14-test/empty/to []
PASS empty
BEGIN nonrecursive S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
delete nonempty dir without trailing slash, recursive=false: Err(RhError { code: Io, message: "directory not empty", source: None }) exists=true
PASS nonrecursive
BEGIN conflicts S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
refused nonempty directory NoOverwrite: Io: directory not empty
exists/stat/GET s3://flink-m14-test/conflicts/src/x bytes=4 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/conflicts/dst/keep bytes=4 mtime_ms=1798468674000 identical=true
refused nonempty directory Overwrite: Io: directory not empty
exists/stat/GET s3://flink-m14-test/conflicts/src/x bytes=4 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/conflicts/dst/keep bytes=4 mtime_ms=1798468674000 identical=true
exists/stat/GET s3://flink-m14-test/conflicts/dst/x bytes=4 mtime_ms=1798468675000 identical=true
PASS conflicts
BEGIN pages S3FileSystem endpoint=http://127.0.0.1:19001 path_style=true bucket=s3://flink-m14-test/
LIST multi-page all 1003 keys sorted, first=s3://flink-m14-test/pages/multi/key-0000 last=s3://flink-m14-test/pages/multi/key-1002
exists/stat/GET s3://flink-m14-test/pages/multi-new/key-0000 bytes=1 mtime_ms=1798468676000 identical=true
exists/stat/GET s3://flink-m14-test/pages/multi-new/key-0999 bytes=1 mtime_ms=1798468680000 identical=true
exists/stat/GET s3://flink-m14-test/pages/multi-new/key-1000 bytes=1 mtime_ms=1798468680000 identical=true
exists/stat/GET s3://flink-m14-test/pages/multi-new/key-1002 bytes=1 mtime_ms=1798468680000 identical=true
rename_directory moved 1003 keys across pages, source absent
PASS pages
A1 total=10 failed=0
multipart NoOverwrite to existing object: Err(RhError { code: Io, message: "CompleteMultipartUpload failed with HTTP 412", source: None }); final_len=8
write_atomic NoOverwrite 8 writers: winners=[4] stored=4 entries=2 expected=2
PASS conditional multipart + concurrent exclusive write_atomic
```

### 确定性回归和兼容性

以下测试使用仓库自有测试设施，与上述真实 MinIO 探测分开计数。新增四项回归覆盖独占冲突、无尾斜杠删除、分页移动和失败隔离、路径与目标冲突。

```bash
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test --locked --offline -p flink-filesystems --lib --target-dir /tmp/flink-m14-net-target -- --test-threads=4
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu test --locked --offline -p flink-fs-tests --test remote_fs_conformance_suite --target-dir /tmp/flink-m14-net-target -- --test-threads=4
```

```text
test remote_tests::s3_and_s3a_sign_and_complete_multipart_uploads ... ok
test remote_tests::s3_and_s3a_sign_object_operations_with_sigv4 ... ok
test remote_tests::s3_directory_move_refuses_overlapping_and_occupied_prefixes ... ok
test remote_tests::s3_unsuffixed_directory_delete_checks_children_and_removes_marker ... ok
test remote_tests::s3_exclusive_rename_preserves_both_objects_on_conflict ... ok
test remote_tests::s3_directory_move_copies_all_pages_before_deleting_exact_keys ... ok
test result: ok. 37 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.03s
test result: ok. 25 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.14s
```

### 清理核验

停服前复查桶与未完成的上传，核对进程路径后发送 SIGTERM。确认进程结束和两个端口均无监听，再清理本轮专用目录。

```bash
curl --noproxy '*' -fsS --aws-sigv4 'aws:amz:us-east-1:s3' -u 'minioadmin:minioadmin123' 'http://127.0.0.1:19001/flink-m14-test?list-type=2'
curl --noproxy '*' -fsS --aws-sigv4 'aws:amz:us-east-1:s3' -u 'minioadmin:minioadmin123' 'http://127.0.0.1:19001/flink-m14-test?uploads'
test "$(readlink /proc/3315222/exe)" = /opt/m14-services/minio/minio
kill -TERM 3315222
for i in $(seq 1 100); do if ! kill -0 3315222 2>/dev/null; then break; fi; sleep 0.1; done
ss -ltnp '( sport = :19001 or sport = :19002 )'
test -z "$(ss -H -ltn '( sport = :19001 or sport = :19002 )')"
test "$(realpath /tmp/m14-data/minio)" = /tmp/m14-data/minio
rm -r -- /tmp/m14-data/minio
test ! -e /tmp/m14-data/minio
```

```text
Mon Dec 28 14:38:24 UTC 2026
<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>flink-m14-test</Name><Prefix></Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated></ListBucketResult>
<?xml version="1.0" encoding="UTF-8"?>
<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Bucket>flink-m14-test</Bucket><KeyMarker></KeyMarker><UploadIdMarker></UploadIdMarker><NextKeyMarker></NextKeyMarker><NextUploadIdMarker></NextUploadIdMarker><Prefix></Prefix><MaxUploads>10000</MaxUploads><IsTruncated>false</IsTruncated></ListMultipartUploadsResult>
    PID COMMAND
3315222 /opt/m14-services/minio/minio server /tmp/m14-data/minio --address 127.0.0.1:19001 --console-address 127.0.0.1:19002
State Recv-Q Send-Q Local Address:Port Peer Address:PortProcess
PID 3315222 stopped; 19001/19002 LISTEN count=0
/tmp/m14-data/minio removed
Mon Dec 28 14:38:25 UTC 2026
INFO: Exiting on signal: TERMINATED
```

## A2 · Prometheus 抓取与查询

![Prometheus 抓取与查询](./screenshots/track_a_prometheus_targets.png)

2026-12-28 在本机真实进程上联调。A1 在 14:38:25 UTC 清理完毕。Exporter 于 14:40:46 UTC 启动，随后在 14:40:55 UTC 启动全新 TSDB 的 Prometheus。Prometheus 连续抓取成功。两次不同的 Exporter 发布各核对 16 条时间序列，32 项标签和数值全部匹配。没有发现需要修改 flink-metrics 的协议或解析缺陷。

### 版本、进程与命令

```bash
/opt/m14-services/prometheus/prometheus --version
```

```text
prometheus, version 2.55.1 (branch: HEAD, revision: 6d7569113f1ca814f1e149f74176656540043b8d)
  build user:       root@194e0f5dd5e8
  build date:       20241106-10:08:33
  go version:       go1.23.2
  platform:         linux/amd64
  tags:             netgo,builtinassets,stringlabels
pid=3338298 listening=127.0.0.1:19249 scope=["task-manager", "job.v1"] publish_interval=2s
LISTEN 0      4096       127.0.0.1:19090      0.0.0.0:*    users:(("prometheus",pid=3339480,fd=6)) 
LISTEN 0      128        127.0.0.1:19249      0.0.0.0:*    users:(("a2-exporter",pid=3338298,fd=6))
Prometheus Server is Ready.
```

Exporter 源文件为 `/tmp/m14-probes/a2-exporter.rs`，链接工作区的 flink-metrics 0.1.0 和 Tokio。按下列命令编译并在独立进程运行。每 2 秒通过 ReporterRegistry 更新 PrometheusHttpExporter::bind_cached 返回的真实 Reporter。这样同一轮发布的指标快照可以与每秒抓取的 Prometheus 样本对齐。

```bash
#!/bin/bash
set -euo pipefail
cd /workspace/rust-flink
target=/tmp/flink-m14-net-target
/home/box/.cargo/bin/cargo +1.85.1-x86_64-unknown-linux-gnu build --locked --offline --lib -p flink-metrics -p tokio --target-dir /tmp/flink-m14-net-target
/home/box/.cargo/bin/rustc +1.85.1-x86_64-unknown-linux-gnu --edition=2021 -Dwarnings -L "dependency=$target/debug/deps" --extern "flink_metrics=$target/debug/libflink_metrics.rlib" --extern "tokio=$target/debug/libtokio.rlib" /tmp/m14-probes/a2-exporter.rs -o /tmp/m14-probes/a2-exporter
mkdir /tmp/m14-data/prometheus
cd /tmp/m14-data/prometheus
exec /tmp/m14-probes/a2-exporter >exporter.log 2>&1
```

在另一终端写入配置并启动服务。配置副本保存在 `/tmp/m14-probes/a2-config.yml`，临时工作目录已于收尾时清理。

```bash
cd /tmp/m14-data/prometheus
cat > /tmp/m14-data/prometheus/prometheus.yml <<'YAML'
global:
  scrape_interval: 1s
  scrape_timeout: 900ms
scrape_configs:
  - job_name: rust-flink-m14
    metrics_path: /metrics
    static_configs:
      - targets: ['127.0.0.1:19249']
YAML
/opt/m14-services/prometheus/promtool check config /tmp/m14-data/prometheus/prometheus.yml
exec /opt/m14-services/prometheus/prometheus --config.file=/tmp/m14-data/prometheus/prometheus.yml --storage.tsdb.path=/tmp/m14-data/prometheus/tsdb --web.listen-address=127.0.0.1:19090 >prometheus.log 2>&1
```

```text
ts=2026-12-28T14:40:55.579Z caller=main.go:1221 level=info msg="TSDB started"
ts=2026-12-28T14:40:55.579Z caller=main.go:1182 level=info msg="Server is ready to receive web requests."
```

### 核对方法及结果

- scope 为 `["task-manager", "job.v1"]`，前缀为 `flink_`。标签 `<job.name>`、`<subtask-id>`、`<task-id>` 和 `<task.id>` 经规范化产生 `job_name`、`subtask_id`、`task_id` 和 `task_id_2`。验证了同名冲突分配、中文、双引号、反斜杠和换行的还原。
- 主、次两个 AtomicI64 Counter 每轮分别增加 7、3。Gauge 闭包读取动态值 `tick % 17 + 0.25`。FlinkHistogram 通过 `register_histogram_with_labels` 注册，每轮依次加入 10、20、30、40。Reporter 将其导出为 Summary，验证累计数量、总和及 6 个分位数。
- crate 公开 Meter trait。驱动的 IntervalMeter 真实累加每轮 `2 + tick % 5` 个事件，用单调时钟实测的间隔秒数求事件速率。验证脚本独立复算期望值，比较 Rust 日志、HTTP 原文及 TSDB 的数值。另查 PromQL 10 秒窗口的 `rate(..._count[10s])`，只要求正值，窗口与单轮速率的统计时段不同。
- 先验证 `up[10s]` 中有至少两次不同时间戳的成功抓取，再使用主 Counter 在区间查询中匹配本轮 HTTP 内容。用对应的样本时间固定各次 instant query，并检查所有序列的原始采集时间。两轮之间等待 2.2 秒，要求计数、Gauge、直方图总量和 Meter 读数均发生变化。脚本另外验证了响应的实际字节数、Content-Type、结尾换行以及 NaN 和正负无穷。

| 指标 | 第 49 轮 | 第 50 轮 |
|---|---:|---:|
| 抓取时间，Unix 秒 | 1798468945.108 | 1798468947.108 |
| 主 Counter | 343 | 350 |
| 次 Counter | 147 | 150 |
| Gauge | 15.25 | 16.25 |
| Histogram count | 196 | 200 |
| Histogram sum | 4900 | 5000 |
| p50 / p75 / p95 / p98 / p99 / p99.9 | 20 / 30 / 40 / 40 / 40 / 40 | 20 / 30 / 40 / 40 / 40 / 40 |
| Meter count | 198 | 200 |
| Meter rate，事件每秒 | 2.998658331293438 | 0.9994912329756434 |

### 实测请求

下列脚本执行 GET 和断言。完整验证记录为 `/tmp/m14-probes/a2-verification.log`。两次 HTTP 原始响应含 CRLF 保存在 `/tmp/m14-probes/a2-metrics-1.http` 和 `/tmp/m14-probes/a2-metrics-2.http`。

```bash
curl --noproxy '*' -fsS 'http://127.0.0.1:19090/-/ready'
curl --noproxy '*' -fsSi 'http://127.0.0.1:19249/metrics'
curl --noproxy '*' -fsS 'http://127.0.0.1:19090/api/v1/targets'
curl --noproxy '*' -fsSG 'http://127.0.0.1:19090/api/v1/query' --data-urlencode 'query=up{job="rust-flink-m14"}[10s]'
python3 -u /tmp/m14-probes/a2-verify.py
```

以下命令可在服务运行时逐项查询。验证脚本使用相同的 GET 参数，额外传入与当轮采集时间对应的 time 参数。下文记录了实际请求 URL。

```bash
for expr in \
  'flink_task_manager_job_v1_records_in{subtask_id="0"}' \
  'flink_task_manager_job_v1_queue_depth' \
  'flink_task_manager_job_v1_latency_ms_count' \
  'flink_task_manager_job_v1_latency_ms_sum' \
  'flink_task_manager_job_v1_latency_ms{quantile="0.95"}' \
  'flink_task_manager_job_v1_event_flow_count' \
  'flink_task_manager_job_v1_event_flow_rate' \
  'rate(flink_task_manager_job_v1_event_flow_count[10s])'
do
  curl --noproxy '*' -fsSG 'http://127.0.0.1:19090/api/v1/query' --data-urlencode "query=$expr"
done
```

### 原始响应

#### 第 50 轮 Exporter HTTP 响应

```text
HTTP/1.1 200 OK
Content-Type: text/plain; version=0.0.4; charset=utf-8
Content-Length: 3072
Connection: close

# HELP flink_task_manager_job_v1_check_neg_inf task-manager.job.v1.check.neg-inf
# TYPE flink_task_manager_job_v1_check_neg_inf gauge
flink_task_manager_job_v1_check_neg_inf -Inf
# HELP flink_task_manager_job_v1_check_pos_inf task-manager.job.v1.check.pos-inf
# TYPE flink_task_manager_job_v1_check_pos_inf gauge
flink_task_manager_job_v1_check_pos_inf +Inf
# HELP flink_task_manager_job_v1_check_value_nan task-manager.job.v1.check\\value\nnan
# TYPE flink_task_manager_job_v1_check_value_nan gauge
flink_task_manager_job_v1_check_value_nan NaN
# HELP flink_task_manager_job_v1_event_flow_count task-manager.job.v1.event.flow_count
# TYPE flink_task_manager_job_v1_event_flow_count counter
flink_task_manager_job_v1_event_flow_count{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 200
# HELP flink_task_manager_job_v1_event_flow_rate task-manager.job.v1.event.flow_rate
# TYPE flink_task_manager_job_v1_event_flow_rate gauge
flink_task_manager_job_v1_event_flow_rate{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 0.9994912329756434
# HELP flink_task_manager_job_v1_latency_ms task-manager.job.v1.latency-ms
# TYPE flink_task_manager_job_v1_latency_ms summary
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.5",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 20
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.75",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 30
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.95",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 40
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.98",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 40
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.99",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 40
flink_task_manager_job_v1_latency_ms{job_name="订单\"北\\zone\n在线",quantile="0.999",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 40
flink_task_manager_job_v1_latency_ms_count{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 200
flink_task_manager_job_v1_latency_ms_sum{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 5000
# HELP flink_task_manager_job_v1_queue_depth task-manager.job.v1.queue.depth
# TYPE flink_task_manager_job_v1_queue_depth gauge
flink_task_manager_job_v1_queue_depth{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 16.25
# HELP flink_task_manager_job_v1_records_in task-manager.job.v1.records-in
# TYPE flink_task_manager_job_v1_records_in counter
flink_task_manager_job_v1_records_in{job_name="订单\"北\\zone\n在线",subtask_id="0",task_id="op-east",task_id_2="map-v1.0"} 350
flink_task_manager_job_v1_records_in{job_name="订单\"北\\zone\n在线",subtask_id="1",task_id="op-east",task_id_2="map-v1.0"} 150
```

#### 启动版本、目标健康、连续抓取、HELP 和 TYPE 元数据

```text
2026-12-28T14:42:25.523640+00:00
GET http://127.0.0.1:19090/api/v1/status/buildinfo
{"status":"success","data":{"version":"2.55.1","revision":"6d7569113f1ca814f1e149f74176656540043b8d","branch":"HEAD","buildUser":"root@194e0f5dd5e8","buildDate":"20241106-10:08:33","goVersion":"go1.23.2"}}
GET http://127.0.0.1:19090/api/v1/targets
{"status":"success","data":{"activeTargets":[{"discoveredLabels":{"__address__":"127.0.0.1:19249","__metrics_path__":"/metrics","__scheme__":"http","__scrape_interval__":"1s","__scrape_timeout__":"900ms","job":"rust-flink-m14"},"labels":{"instance":"127.0.0.1:19249","job":"rust-flink-m14"},"scrapePool":"rust-flink-m14","scrapeUrl":"http://127.0.0.1:19249/metrics","globalUrl":"http://grok-bot-vm-309533899:19249/metrics","lastError":"","lastScrape":"2026-12-28T06:42:25.108188465-08:00","lastScrapeDuration":0.001141261,"health":"up","scrapeInterval":"1s","scrapeTimeout":"900ms"}],"droppedTargets":[],"droppedTargetCounts":{"rust-flink-m14":0}}}
GET http://127.0.0.1:19090/api/v1/query?query=up%7Bjob%3D%22rust-flink-m14%22%7D%5B10s%5D
{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"up","instance":"127.0.0.1:19249","job":"rust-flink-m14"},"values":[[1798468936.108,"1"],[1798468937.108,"1"],[1798468938.108,"1"],[1798468939.108,"1"],[1798468940.108,"1"],[1798468941.108,"1"],[1798468942.108,"1"],[1798468943.108,"1"],[1798468944.108,"1"],[1798468945.108,"1"]]}]}}
PASS 10 distinct consecutive up=1 scrapes in 10s
GET http://127.0.0.1:19090/api/v1/metadata
{"status":"success","data":{"flink_task_manager_job_v1_check_neg_inf":[{"type":"gauge","unit":"","help":"task-manager.job.v1.check.neg-inf"}],"flink_task_manager_job_v1_check_pos_inf":[{"type":"gauge","unit":"","help":"task-manager.job.v1.check.pos-inf"}],"flink_task_manager_job_v1_check_value_nan":[{"type":"gauge","unit":"","help":"task-manager.job.v1.check\\value\nnan"}],"flink_task_manager_job_v1_event_flow_count":[{"type":"counter","unit":"","help":"task-manager.job.v1.event.flow_count"}],"flink_task_manager_job_v1_event_flow_rate":[{"type":"gauge","unit":"","help":"task-manager.job.v1.event.flow_rate"}],"flink_task_manager_job_v1_latency_ms":[{"type":"summary","unit":"","help":"task-manager.job.v1.latency-ms"}],"flink_task_manager_job_v1_queue_depth":[{"type":"gauge","unit":"","help":"task-manager.job.v1.queue.depth"}],"flink_task_manager_job_v1_records_in":[{"type":"counter","unit":"","help":"task-manager.job.v1.records-in"}]}}
PASS 8 families including escaped HELP and TYPE
```

#### 两轮 Rust 日志与校验摘要

```text
ROUND 1
tick=49 rows=343 other=147 gauge=15.25 hist_count=196 hist_sum=4900 p50=20 p95=40 events=6 elapsed_ns=2000894846 meter_count=198 rate=2.998658331293438
PIN tick=49 scrape_time=1798468945.108 http_bytes=3071
PASS round=1 tick=49 timestamp=1798468945.108 HTTP=16 TSDB=16 labels=exact values=exact
ROUND 2
tick=50 rows=350 other=150 gauge=16.25 hist_count=200 hist_sum=5000 p50=20 p95=40 events=2 elapsed_ns=2001018052 meter_count=200 rate=0.9994912329756434
PIN tick=50 scrape_time=1798468947.108 http_bytes=3072
PASS round=2 tick=50 timestamp=1798468947.108 HTTP=16 TSDB=16 labels=exact values=exact
PASS 2 distinct exporter updates, 32 HTTP/TSDB comparisons, live counter/gauge/summary/meter, positive PromQL rate, health=up lastError=""
```

#### 第 50 轮逐项查询和响应

```text
GET http://127.0.0.1:19090/api/v1/query?query=scrape_samples_scraped%7Bjob%3D%22rust-flink-m14%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"scrape_samples_scraped","instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468947.108,"16"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_records_in%7Bsubtask_id%3D%220%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_records_in","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"350"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_records_in%7Bsubtask_id%3D%221%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_records_in","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"1","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"150"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_queue_depth&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_queue_depth","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"16.25"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms_count&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms_count","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"200"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms_sum&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms_sum","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"5000"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.5%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.5","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"20"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.75%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.75","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"30"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.95%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.95","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"40"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.98%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.98","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"40"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.99%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.99","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"40"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_latency_ms%7Bquantile%3D%220.999%22%7D&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_latency_ms","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","quantile":"0.999","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"40"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_event_flow_count&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_event_flow_count","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"200"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_event_flow_rate&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_event_flow_rate","instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"0.9994912329756434"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_check_value_nan&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_check_value_nan","instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468947.108,"NaN"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_check_pos_inf&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_check_pos_inf","instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468947.108,"+Inf"]}]}}
GET http://127.0.0.1:19090/api/v1/query?query=flink_task_manager_job_v1_check_neg_inf&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"flink_task_manager_job_v1_check_neg_inf","instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468947.108,"-Inf"]}]}}
PASS round=2 tick=50 timestamp=1798468947.108 HTTP=16 TSDB=16 labels=exact values=exact
GET http://127.0.0.1:19090/api/v1/query?query=rate%28flink_task_manager_job_v1_event_flow_count%5B10s%5D%29&time=1798468947.108
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"127.0.0.1:19249","job":"rust-flink-m14","job_name":"订单\"北\\zone\n在线","subtask_id":"0","task_id":"op-east","task_id_2":"map-v1.0"},"value":[1798468947.108,"2"]}]}}
GET http://127.0.0.1:19090/api/v1/targets
{"status":"success","data":{"activeTargets":[{"discoveredLabels":{"__address__":"127.0.0.1:19249","__metrics_path__":"/metrics","__scheme__":"http","__scrape_interval__":"1s","__scrape_timeout__":"900ms","job":"rust-flink-m14"},"labels":{"instance":"127.0.0.1:19249","job":"rust-flink-m14"},"scrapePool":"rust-flink-m14","scrapeUrl":"http://127.0.0.1:19249/metrics","globalUrl":"http://grok-bot-vm-309533899:19249/metrics","lastError":"","lastScrape":"2026-12-28T06:42:28.108188465-08:00","lastScrapeDuration":0.000921187,"health":"up","scrapeInterval":"1s","scrapeTimeout":"900ms"}],"droppedTargets":[],"droppedTargetCounts":{"rust-flink-m14":0}}}
PASS 2 distinct exporter updates, 32 HTTP/TSDB comparisons, live counter/gauge/summary/meter, positive PromQL rate, health=up lastError=""
```

#### 停服前抓取情况

5 分钟回看窗口覆盖从启动到查询时的全部抓取，实测 103 个样本，最小 up 值为 1。

```bash
curl --noproxy '*' -fsSG http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=min_over_time(up{job="rust-flink-m14"}[5m])'
curl --noproxy '*' -fsSG http://127.0.0.1:19090/api/v1/query --data-urlencode 'query=count_over_time(up{job="rust-flink-m14"}[5m])'
```

```text
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468963.951,"1"]}]}}
{"status":"success","data":{"resultType":"vector","result":[{"metric":{"instance":"127.0.0.1:19249","job":"rust-flink-m14"},"value":[1798468963.962,"103"]}]}}
```

### 发现与处理

Prometheus 对上述报文的解析和入库均成功。额外执行的 promtool 命名规范检查返回 3，提示 Counter 推荐用 `_total`、Meter 生成的 `_count` 不宜用于普通 Counter、探测指标的 `_ms` 使用缩写。保留了 crate 已有的 Flink 指标名和 Meter 序列约定。该检查独立于指定的三项 Cargo 门禁。

```bash
curl --noproxy '*' -fsS http://127.0.0.1:19249/metrics | /opt/m14-services/prometheus/promtool check metrics
```

```text
flink_task_manager_job_v1_event_flow_count counter metrics should have "_total" suffix
flink_task_manager_job_v1_event_flow_count non-histogram and non-summary metrics should not have "_count" suffix
flink_task_manager_job_v1_latency_ms metric names should not contain abbreviated units
flink_task_manager_job_v1_records_in counter metrics should have "_total" suffix
promtool check metrics status=3
```

验证脚本初版曾把多种同标签指标同时传给 `timestamp()`，Prometheus 返回 HTTP 422 与 `vector cannot contain metrics with the same labelset`。该函数移除指标名，产生了重复标签集合。改用保留指标名的区间选择器逐条读取时间戳后，两轮断言全部通过。没有改动 Exporter 或 Prometheus 的输出以规避问题。

### 停服与清理

核对 PID 指向的可执行文件后先停 Prometheus，随后通过文件信号让探测进程执行 `PrometheusHttpExporter::shutdown`。等两进程退出并验证端口释放后清理配置与 TSDB。

```bash
kill -TERM 3339480
for i in $(seq 1 100); do if ! kill -0 3339480 2>/dev/null; then break; fi; sleep 0.1; done
touch /tmp/m14-data/prometheus/stop-exporter
for i in $(seq 1 100); do if ! kill -0 3338298 2>/dev/null; then break; fi; sleep 0.1; done
ss -ltnp '( sport = :19090 or sport = :19249 )'
test -z "$(ss -H -ltn '( sport = :19090 or sport = :19249 )')"
test "$(realpath /tmp/m14-data/prometheus)" = /tmp/m14-data/prometheus
rm -r -- /tmp/m14-data/prometheus
test ! -e /tmp/m14-data/prometheus
```

```text
Mon Dec 28 14:42:55 UTC 2026
    PID COMMAND
3338298 /tmp/m14-probes/a2-exporter
3339480 /opt/m14-services/prometheus/prometheus --config.file=/tmp/m14-data/prometheus/prometheus.yml --storage.tsdb.path=/tmp/m14-data/prometheus/tsdb --web.listen-address=127.0.0.1:19090
ts=2026-12-28T14:42:55.339Z caller=notifier.go:392 level=info component=notifier msg="Remaining notifications drained"
ts=2026-12-28T14:42:55.339Z caller=notifier.go:322 level=info component=notifier msg="Notification manager stopped"
ts=2026-12-28T14:42:55.339Z caller=main.go:1330 level=info msg="Notifier manager stopped"
ts=2026-12-28T14:42:55.339Z caller=main.go:1342 level=info msg="See you next time!"
tick=64 rows=448 other=192 gauge=13.25 hist_count=256 hist_sum=6400 p50=20 p95=40 events=6 elapsed_ns=2001888784 meter_count=258 rate=2.9971694971042906
PrometheusHttpExporter shutdown complete
State Recv-Q Send-Q Local Address:Port Peer Address:PortProcess
Prometheus and exporter stopped. 19090/19249 LISTEN count=0
/tmp/m14-data/prometheus removed
Mon Dec 28 14:42:57 UTC 2026
```
