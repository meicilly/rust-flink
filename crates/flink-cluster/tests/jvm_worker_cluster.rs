//! Exercise the real HTTP submission listener, TCP TaskExecutor, UDS worker,
//! and filesystem checkpoint store. All fixture files live outside the tree.
#[path = "support/cluster.rs"]
mod cluster;

use cluster::{TempDir, TestCluster};
use flink_cluster::JobGraphLoader;
use flink_core::{JobID, OperatorID, SubtaskIndex};
use flink_runtime_control::{
    jvm_worker::{InMemoryJvmStateStore, JvmStateStore, JvmWorkerConfig},
    DistributedJobReport, JobStatus, StopMode,
};
use flink_state::{
    load_checkpoint_metadata, load_savepoint, StoredCompletedCheckpoint, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result};
use rh_common_fs::{FsPath, LocalFileSystem};
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
    sync::OnceLock,
    time::Duration,
};
use tokio::time::{sleep, timeout};

const USER_CODE: &str = r#"
import java.nio.file.*;
import java.util.List;
import org.apache.flink.api.common.functions.*;
import org.apache.flink.api.common.state.*;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

public final class ClusterFixture {
    static void log(String file, String message) throws Exception {
        Path directory = Path.of(ClusterFixture.class.getProtectionDomain()
            .getCodeSource().getLocation().toURI()).getParent();
        Files.writeString(directory.resolve(file), message + "\n",
            StandardOpenOption.CREATE, StandardOpenOption.APPEND);
    }
    static long pid() { return ProcessHandle.current().pid(); }
    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.fromData("one", "二", "three").map(new Measure(args.length == 0 ? "" : args[0]))
            .name("measure strings").print();
        env.execute("uploaded DataStream");
    }
    // Only a serialized instance has the run-specific output directory.
    public static final class Measure extends RichMapFunction<String, Long> {
        private final String directory;
        Measure(String directory) { this.directory = directory; }
        public void open(OpenContext context) throws Exception {
            var task = getRuntimeContext().getTaskInfo();
            String command = System.getProperty("sun.java.command");
            if (directory.isEmpty() || !command.contains("--socket ")) {
                throw new IllegalStateException("missing worker socket or run argument");
            }
            String socket = command.substring(command.indexOf("--socket ") + 9);
            Files.writeString(Path.of(directory, "worker-" + task.getIndexOfThisSubtask()),
                pid() + " " + socket, StandardOpenOption.CREATE_NEW);
        }
        public Long map(String value) {
            return switch (value) {
                case "one" -> 10L;
                case "二" -> 20L;
                case "three" -> 30L;
                default -> throw new IllegalArgumentException("unexpected record: " + value);
            };
        }
    }
    public static class Stateful extends RichMapFunction<Long,Long> implements CheckpointedFunction {
        private transient ValueState<Long> perKey;
        private transient ListState<Long> counts;
        private transient long position;
        public void open(OpenContext context) {
            var task = getRuntimeContext().getTaskInfo();
            if (!task.getTaskName().equals("count by value") || task.getIndexOfThisSubtask() != 0
                    || task.getNumberOfParallelSubtasks() != 1) throw new IllegalStateException("task metadata");
            perKey = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Long.class));
        }
        public Long map(Long value) throws Exception {
            Long prior = perKey.value();
            perKey.update(prior == null ? 1L : prior + 1L);
            long count = perKey.value();
            if (count == 2L) {
                perKey.clear();
                if (perKey.value() != null) throw new IllegalStateException("clear failed");
            }
            log("records", pid() + " " + value + " " + count);
            return 100 * ++position + 10 * value + count;
        }
        public void initializeState(FunctionInitializationContext ctx) throws Exception {
            counts = ctx.getOperatorStateStore().getListState(new ListStateDescriptor<>("counts", Long.class));
            if (ctx.isRestored()) {
                for (Long n : counts.get()) position += n;
                log("restores", pid() + " " + ctx.getRestoredCheckpointId().orElseThrow() + " " + position);
            }
        }
        public void snapshotState(FunctionSnapshotContext ctx) throws Exception {
            if (ctx.getCheckpointTimestamp() <= 0) throw new IllegalArgumentException("timestamp");
            counts.update(List.of(position));
            log("barriers", pid() + " " + ctx.getCheckpointId() + " " + position);
        }
    }
    public static final class PauseOnce extends Stateful {
        public Long map(Long value) throws Exception {
            Path dir = Path.of(ClusterFixture.class.getProtectionDomain()
                .getCodeSource().getLocation().toURI()).getParent();
            if (Files.deleteIfExists(dir.resolve("pause-next"))) {
                log("paused", Long.toString(pid()));
                Thread.sleep(60000);
            }
            return super.map(value);
        }
    }
    public static final class Expand implements FlatMapFunction<Long,Long> {
        public void flatMap(Long n, Collector<Long> out) {
            out.collect(n * 2);
            out.collect(n * 2 + 1);
        }
    }
    public static final class Even implements FilterFunction<Long> {
        public boolean filter(Long n) { return n % 2 == 0; }
    }
    public static final class Echo implements MapFunction<String,String> {
        public String map(String value) throws Exception {
            log("echo", value);
            return "received " + value;
        }
    }
    public static final class Fault extends RichMapFunction<Long,Long> {
        public Long map(Long value) throws Exception {
            if (value == 0) log("running", Long.toString(pid()));
            if (value == 3) throw new OutOfMemoryError("fixture-oom");
            if (value == 2) throw new IllegalStateException("fixture-exception");
            if (value == 1) {
                String command = System.getProperty("sun.java.command");
                log("blocked", pid() + " " + command.substring(command.indexOf("--socket ") + 9));
                Thread.sleep(60000);
            }
            return value + 7;
        }
    }
}
"#;

fn compile_jar() -> Vec<u8> {
    let tmp = TempDir::new().unwrap();
    let config = JvmWorkerConfig::default();
    let bin = config.java_bin.parent().unwrap();
    fs::write(tmp.0.join("ClusterFixture.java"), USER_CODE).unwrap();
    fs::create_dir(tmp.0.join("classes")).unwrap();
    let mut javac = Command::new(bin.join("javac"));
    javac
        .args(["--release", "17", "-proc:none", "-encoding", "UTF-8", "-cp"])
        .arg(config.flink_lib_dir.join("*"))
        .args(["-d", "classes", "ClusterFixture.java"]);
    let mut jar = Command::new(bin.join("jar"));
    jar.args([
        "--create",
        "--file",
        "fixture.jar",
        "--main-class",
        "ClusterFixture",
        "-C",
        "classes",
        ".",
    ]);
    for mut command in [javac, jar] {
        let result = command.current_dir(&tmp.0).output().unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
    }
    fs::read(tmp.0.join("fixture.jar")).unwrap()
}

fn fixture(cluster: &TestCluster) -> Result<PathBuf> {
    static JAR: OnceLock<Vec<u8>> = OnceLock::new();
    let path = cluster.dir.0.join("user.jar");
    fs::write(&path, JAR.get_or_init(compile_jar))?;
    Ok(path)
}

fn worker(jar: &Path, kind: &str, class: &str) -> Value {
    json!({
        "m16.execution_mode":"jvm_worker", "m16.jar_path":jar,
        "m16.operator_class":format!("ClusterFixture${class}"),
        "m16.operator_kind":kind, "m16.keyed":(class == "Stateful").to_string()
    })
}

async fn finished(cluster: &TestCluster, response: Value) -> Result<DistributedJobReport> {
    let id: JobID = serde_json::from_value(response["jobid"].clone()).unwrap();
    timeout(Duration::from_secs(30), async {
        loop {
            let details = cluster
                .request("GET", &format!("/jobs/{id}"), "", 200)
                .await?;
            assert_eq!(details["jid"], id.to_string());
            let state: JobStatus = serde_json::from_value(details["state"].clone()).unwrap();
            if state.is_terminal() {
                let report = cluster.rest.job_report(id).await?;
                assert_eq!(state, JobStatus::Finished, "{details}");
                assert_eq!(report.status, state);
                assert_eq!(
                    cluster
                        .rpc
                        .client()
                        .cluster_overview()
                        .await?
                        .slots_available,
                    4
                );
                return Ok(report);
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("HTTP job did not finish")
}

fn assert_reaped(pid: u32) {
    assert!(pid > 1);
    #[cfg(target_os = "linux")]
    assert!(
        !Path::new(&format!("/proc/{pid}")).exists(),
        "unreaped worker {pid}"
    );
}

#[tokio::test]
async fn uploaded_datastream_jar_runs_serialized_map_on_two_taskmanagers() -> Result<()> {
    let cluster = TestCluster::with_workers(&[2, 2]).await?;
    assert_eq!(cluster.rpc.client().list_task_executors().await?.len(), 2);
    let mut body = b"--m16\r\nContent-Disposition: form-data; name=\"jarfile\"; filename=\"user.jar\"\r\nContent-Type: application/java-archive\r\n\r\n".to_vec();
    body.extend(fs::read(fixture(&cluster)?)?);
    body.extend_from_slice(b"\r\n--m16--\r\n");
    let uploaded = cluster
        .request_bytes(
            "POST",
            "/jars/upload",
            "multipart/form-data; boundary=m16",
            &body,
            200,
        )
        .await?;
    assert_eq!(uploaded["status"], "success");
    let jar = format!("/jars/{}", uploaded["filename"].as_str().unwrap());
    let plan = cluster
        .request("GET", &format!("{jar}/plan?parallelism=4"), "", 200)
        .await?;
    let nodes = &plan["plan"]["nodes"];
    assert_eq!(nodes[0]["parallelism"], 1);
    assert_eq!(nodes[1]["operator"], "measure strings");
    assert_eq!(nodes[1]["parallelism"], 4);
    assert!(cluster.rpc.client().list_jobs().await?.is_empty());

    let options =
        json!({"parallelism":"4", "programArgs":format!("'{}'", cluster.dir.0.display())});
    let response = cluster
        .request("POST", &format!("{jar}/run"), &options.to_string(), 200)
        .await?;
    let report = finished(&cluster, response).await?;
    assert_eq!(report.outputs.values().sum::<u64>(), 60);
    assert_eq!(
        cluster
            .rpc
            .client()
            .query_job_status(report.job_id)
            .await?
            .outputs
            .len(),
        4
    );
    for index in 0..4 {
        let marker = fs::read_to_string(cluster.dir.0.join(format!("worker-{index}")))?;
        let (pid, socket) = marker.split_once(' ').unwrap();
        assert_reaped(pid.parse().unwrap());
        assert!(!Path::new(socket).exists(), "leaked socket {socket}");
    }
    cluster.shutdown().await
}

#[tokio::test]
async fn standard_job_graphs_select_native_or_jvm_execution_over_http() -> Result<()> {
    let cluster = TestCluster::with_workers(&[2, 2]).await?;
    let jar = fixture(&cluster)?;
    let mut metadata = worker(&jar, "map", "Fault");
    metadata["m16.execution_mode"] = json!("rust_native");
    let file = json!({
        "schema_version":1, "job_name":"standard JobGraph",
        "vertices":[
            {"id":"s","name":"numbers","parallelism":4,
             "metadata":{"m16.execution_mode":"rust_native","m16.elements":"[0,5,7,11]"}},
            {"id":"m","name":"add seven","metadata":metadata}
        ],
        "edges":[{"source":"s","target":"m"}]
    });
    // Serialize a runtime graph, with data-set edges and empty operator_ids.
    let mut graph = json!(JobGraphLoader::from_json(&file.to_string())?.to_job_graph()?);
    let response = cluster
        .request("POST", "/v1/jobs", &graph.to_string(), 202)
        .await?;
    assert_eq!(response["jobid"], graph["job_id"]);
    let native = finished(&cluster, response).await?;
    assert_eq!(native.outputs, [(0, 23)].into());
    let marker = cluster.dir.0.join("running");
    assert!(!marker.exists(), "native job invoked the Java function");

    graph["job_id"] = json!(JobID::new());
    graph["vertices"][1]["metadata"]["m16.execution_mode"] = json!("jvm_worker");
    let request = json!({"jobGraph":graph,"allowNonRestoredState":true});
    let response = cluster
        .request("POST", "/v1/jobs", &request.to_string(), 202)
        .await?;
    assert_eq!(response["jobid"], graph["job_id"]);
    let mixed = finished(&cluster, response).await?;
    assert_eq!(mixed.outputs, [(0, 23 + 4 * 7)].into());
    assert_reaped(fs::read_to_string(marker)?.trim().parse().unwrap());
    cluster.shutdown().await
}

fn assert_state(saved: &StoredCompletedCheckpoint, operator: OperatorID) -> Result<()> {
    let task = &saved.operator_states[&operator][&SubtaskIndex(0)];
    assert!(task.raw_operator_state[0].delegate.state_size() > 0);
    let keyed = task.raw_keyed_state[0].as_key_groups().unwrap();
    let StreamStateHandle::Inline(bytes) = &keyed.delegate else {
        panic!("expected inline state")
    };
    let mut store = InMemoryJvmStateStore::default();
    store.restore(bytes)?;
    assert_eq!(store.get("seen", b"1")?, Some(1_i64.to_be_bytes().to_vec()));
    assert_eq!(store.get("seen", b"2")?, None);
    Ok(())
}

#[tokio::test]
async fn versioned_cli_graph_passes_text_through_the_worker_to_a_native_sink() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let jar = fixture(&cluster)?;
    let graph = json!({
        "schema_version":1, "job_name":"text fromData",
        "vertices":[
            {"id":"s","name":"input","metadata":{"m16.elements":r#"["one","二",false,null]"#}},
            {"id":"m","name":"echo","metadata":worker(&jar, "map", "Echo")},
            {"id":"p","name":"print","metadata":{"m16.execution_mode":"rust_native","m16.operator_kind":"sink"}}
        ],
        "edges":[{"source":"s","target":"m"},{"source":"m","target":"p"}]
    });
    let id = cluster.submit(&graph).await?;
    let report = cluster.terminal(id).await?;
    assert_eq!(report.status, JobStatus::Finished);
    assert_eq!(report.outputs, [(0, 4)].into());
    assert_eq!(
        fs::read_to_string(cluster.dir.0.join("echo"))?,
        "one\n二\nfalse\nnull\n"
    );
    cluster.shutdown().await
}

#[tokio::test]
async fn checkpoint_and_savepoint_restore_both_halves_into_fresh_workers() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let jar = fixture(&cluster)?;
    let operator = OperatorID::new();
    // The native source advances exactly once before its long delay. Reverse
    // declaration order to ensure execution follows the edges.
    let mut graph = json!({
        "schema_version":1,"job_name":"keyed mixed graph","step_delay_ms":60_000,
        "vertices":[
            {"id":"sink","name":"total"},
            {"id":"filter","name":"keep even","metadata":worker(&jar,"filter","Even")},
            {"id":"expand","name":"expand","metadata":worker(&jar,"flat_map","Expand")},
            {"id":"map","name":"count by value","operator_ids":[operator],
             "operator_config":worker(&jar,"map","Stateful")},
            {"id":"input","name":"input","values":[1,2,1,3,2,1]}],
        "edges":[{"source":"input","target":"map"},{"source":"map","target":"expand"},
                 {"source":"expand","target":"filter"},{"source":"filter","target":"sink"}]
    });
    let id = cluster.submit(&graph).await?;
    assert_eq!(
        cluster
            .rpc
            .client()
            .cluster_overview()
            .await?
            .slots_available,
        0
    );
    let checkpoint = cluster.rpc.client().trigger_checkpoint(id).await?;
    let file = cluster
        .dir
        .0
        .join("checkpoints")
        .join(id.to_string())
        .join(format!("chk-{checkpoint}/_metadata"));
    let saved = load_checkpoint_metadata(&LocalFileSystem, &FsPath::new(&file))?;
    assert_eq!(saved.checkpoint_id, checkpoint);
    assert_state(&saved, operator)?;

    let response = cluster.request("POST", &format!("/jobs/{id}/savepoints"),
        &json!({"target-directory":cluster.dir.0.join("savepoints"),"cancel-job":true,"drain":true}).to_string(), 200).await?;
    let path = PathBuf::from(response["location"].as_str().unwrap());
    let savepoint = load_savepoint(&LocalFileSystem, &FsPath::new(&path))?;
    assert_state(&savepoint, operator)?;
    let drained = cluster.terminal(id).await?;
    assert_eq!(drained.stop_mode, Some(StopMode::Terminate));
    assert_eq!(drained.outputs, [(0, 222)].into());
    let barriers = fs::read_to_string(cluster.dir.0.join("barriers"))?;
    let first_pid = barriers.split_whitespace().next().unwrap();
    assert_eq!(
        barriers,
        format!(
            "{first_pid} {checkpoint} 1\n{first_pid} {} 1\n",
            savepoint.checkpoint_id
        )
    );
    graph["step_delay_ms"] = json!(0);
    for (source, expected_id) in [(file, checkpoint), (path, savepoint.checkpoint_id)] {
        graph["restore_savepoint_path"] = json!(source);
        let new_id = cluster.submit(&graph).await?;
        let report = cluster.terminal(new_id).await?;
        assert_eq!(report.status, JobStatus::Finished);
        assert_eq!(report.restored_from_checkpoint, Some(expected_id));
        assert!(report.completed_checkpoints.is_empty());
        // Local operator counter increments across keys. The second visit to
        // a key reads the old count and clears it for the third visit.
        assert_eq!(
            report.outputs,
            [(0, 2 * (111 + 221 + 312 + 431 + 522 + 611))].into()
        );
        assert_eq!(cluster.rest.job_report(new_id).await?, report);
        let restores = fs::read_to_string(cluster.dir.0.join("restores"))?;
        let latest = restores.lines().last().unwrap();
        let (pid, state) = latest.split_once(' ').unwrap();
        assert_ne!(pid, first_pid);
        assert_eq!(state, format!("{expected_id} 1"));
    }
    let records = fs::read_to_string(cluster.dir.0.join("records"))?;
    assert_eq!(records.lines().count(), 1 + 5 + 5);
    assert_eq!(
        cluster
            .rpc
            .client()
            .cluster_overview()
            .await?
            .slots_available,
        1
    );
    cluster.shutdown().await
}

fn fault_graph(jar: &Path, value: u64) -> Value {
    json!({
        "schema_version":1, "job_name":"worker lifecycle", "step_delay_ms":0,
        "vertices":[{"id":"input","name":"input","values":[value]},
                    {"id":"map","name":"fault","metadata":worker(jar,"map","Fault")}],
        "edges":[{"source":"input","target":"map"}]
    })
}

fn restart_graph(cluster: &TestCluster, delay: u64) -> Result<Value> {
    let mut metadata = worker(&fixture(cluster)?, "map", "PauseOnce");
    metadata["m16.keyed"] = json!("true");
    metadata["m16.worker_max_restarts"] = json!("2");
    Ok(json!({
        "schema_version":1, "job_name":"worker restart", "step_delay_ms":delay,
        "vertices":[{"id":"input","name":"input","values":[1,2,1,3,2,1]},
                    {"id":"map","name":"count by value","metadata":metadata}],
        "edges":[{"source":"input","target":"map"}]
    }))
}

fn kill_worker(pid: u32) -> Result<()> {
    assert!(pid > 1);
    assert!(Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()?
        .success());
    Ok(())
}

async fn kill_paused_worker(dir: &Path) -> Result<u32> {
    timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(text) = fs::read_to_string(dir.join("paused")) {
                if let Some(pid) = text.strip_suffix('\n') {
                    let pid = pid.parse::<u32>().unwrap();
                    kill_worker(pid)?;
                    return Ok(pid);
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker never entered map")
}

#[tokio::test]
async fn interrupted_barrier_retries_from_the_initial_savepoint() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let dir = &cluster.dir.0;
    let client = cluster.rpc.client();
    let original = cluster.submit(&restart_graph(&cluster, 60_000)?).await?;
    let saved = client
        .stop_with_savepoint(original, Some(dir.join("savepoints")), false)
        .await?;
    cluster.terminal(original).await?;

    // The distributed cursor starts at one. Block the worker on record two,
    // before a first barrier can supersede the restored snapshot.
    let mut graph = restart_graph(&cluster, 500)?;
    graph["restore_savepoint_path"] = json!(saved.external_pointer);
    fs::write(dir.join("pause-next"), [])?;
    let id = cluster.submit(&graph).await?;
    let (checkpoint, killed) =
        tokio::try_join!(client.trigger_checkpoint(id), kill_paused_worker(dir))?;
    let report = cluster.terminal(id).await?;
    assert_eq!(report.status, JobStatus::Finished);
    assert_eq!(report.restored_from_checkpoint, Some(saved.checkpoint_id));
    assert_eq!(report.completed_checkpoints, [checkpoint]);
    assert_eq!(
        report.outputs,
        [(0, 111 + 221 + 312 + 431 + 522 + 611)].into()
    );
    let restores = fs::read_to_string(dir.join("restores"))?;
    let state = format!("{} 1", saved.checkpoint_id);
    let replacement = restores
        .lines()
        .last()
        .unwrap()
        .split_once(' ')
        .unwrap()
        .0
        .parse::<u32>()
        .unwrap();
    assert_ne!(killed, replacement);
    assert_eq!(
        restores,
        format!("{killed} {state}\n{replacement} {state}\n")
    );
    assert_eq!(fs::read_to_string(dir.join("records"))?.lines().count(), 6);
    assert_reaped(killed);
    assert_reaped(replacement);
    cluster.shutdown().await
}

#[tokio::test]
async fn worker_restarts_after_checkpoint_and_again_during_finish() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let before = cluster.rpc.client().list_task_executors().await?;
    let id = cluster.submit(&restart_graph(&cluster, 500)?).await?;
    let checkpoint = cluster.rpc.client().trigger_checkpoint(id).await?;
    let dir = &cluster.dir.0;
    let barrier = fs::read_to_string(dir.join("barriers"))?;
    let (first, state) = barrier.trim().split_once(' ').unwrap();
    let first = first.parse::<u32>().unwrap();
    let (saved_id, prefix) = state.split_once(' ').unwrap();
    assert_eq!(saved_id, checkpoint.to_string());
    let prefix = prefix.parse::<usize>().unwrap();
    assert!((1..6).contains(&prefix), "expected a partial checkpoint");
    kill_worker(first)?;

    // A non-timer map next receives input at Finish. Block just before its
    // first uncommitted record, so the retry must use the original positions.
    fs::write(dir.join("pause-next"), [])?;
    let second = kill_paused_worker(dir).await?;
    assert_ne!(first, second);
    let report = cluster.terminal(id).await?;
    assert_eq!(report.status, JobStatus::Finished);
    assert_eq!(
        report.outputs,
        [(0, 111 + 221 + 312 + 431 + 522 + 611)].into()
    );
    let restores = fs::read_to_string(dir.join("restores"))?;
    let (last, _) = restores.lines().last().unwrap().split_once(' ').unwrap();
    let last = last.parse::<u32>().unwrap();
    assert_ne!(last, first);
    assert_ne!(last, second);
    assert_eq!(restores, format!("{second} {state}\n{last} {state}\n"));
    let records = fs::read_to_string(dir.join("records"))?;
    let mut lines = records.lines();
    for (i, record) in ["1 1", "2 1", "1 2", "3 1", "2 2", "1 1"]
        .iter()
        .enumerate()
    {
        let pid = if i < prefix { first } else { last };
        assert_eq!(lines.next().unwrap(), format!("{pid} {record}"));
    }
    assert_eq!(lines.next(), None);
    for pid in [first, second, last] {
        assert_reaped(pid);
    }
    assert_eq!(cluster.rpc.client().list_task_executors().await?, before);
    cluster.shutdown().await
}

#[tokio::test]
async fn kill_during_batch_aborts_barrier_and_releases_the_same_taskmanager() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let jar = fixture(&cluster)?;
    let before = cluster.rpc.client().list_task_executors().await?;
    let mut graph = fault_graph(&jar, 1);
    graph["step_delay_ms"] = json!(60_000);
    graph["vertices"][0]["values"] = json!([1, 2]);
    let id = cluster.submit(&graph).await?;
    let client = cluster.rpc.client().clone();
    let dir = cluster.dir.0.join("failed");
    let target = dir.clone();
    let saving = tokio::spawn(async move { client.trigger_savepoint(id, Some(target)).await });
    let marker = cluster.dir.0.join("blocked");
    let message = timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(text) = fs::read_to_string(&marker) {
                if text.ends_with('\n') {
                    return text;
                }
            }
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("JVM never entered map");
    let (pid, socket) = message.trim_end().split_once(' ').unwrap();
    let pid: u32 = pid.parse().unwrap();
    assert!(pid > 1);
    assert_eq!(
        cluster.rpc.client().list_task_executors().await?[0].free_slots,
        0
    );
    assert!(
        !saving.is_finished(),
        "savepoint did not wait for the JVM batch"
    );
    assert!(Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()?
        .success());
    let aborted = saving.await.unwrap().unwrap_err();
    let error = cluster.terminal(id).await.unwrap_err();
    // The worker reports the failed barrier and exits. The savepoint thread
    // and the job's cancellation RPC then race to resolve the same request.
    if aborted.code() == ErrorCode::Cancelled {
        assert_eq!(aborted.message, "checkpoint coordinator shut down");
    } else {
        assert_eq!(aborted.code(), error.code());
        assert_eq!(aborted.message, error.message);
    }
    assert_eq!(error.code(), ErrorCode::State);
    assert!(
        error.message.contains("recoverable JVM task 'fault'/0"),
        "{error}"
    );
    assert!(error.message.contains(&pid.to_string()), "{error}");
    assert!(
        error.message.contains("SIGKILL") || error.message.contains("signal: 9"),
        "{error}"
    );
    assert!(!Path::new(socket).exists(), "leaked socket {socket}");
    assert_reaped(pid);
    // When cancellation wins, the blocking savepoint writer may still be
    // removing its empty output directory.
    timeout(Duration::from_secs(2), async {
        while dir.exists() && fs::read_dir(&dir)?.next().is_some() {
            sleep(Duration::from_millis(10)).await;
        }
        std::io::Result::Ok(())
    })
    .await
    .expect("aborted savepoint left files behind")?;
    assert_eq!(cluster.rpc.client().list_task_executors().await?, before);
    let status = cluster
        .request("GET", &format!("/jobs/{id}"), "", 200)
        .await?;
    assert_eq!(status["state"], "FAILED");
    let overview = cluster.request("GET", "/overview", "", 200).await?;
    assert_eq!(overview["jobs-failed"], 1);
    assert_eq!(overview["jobs-cancelled"], 0);
    let native = cluster
        .submit(&json!({"schema_version":1, "job_name":"native after kill",
        "vertices":[{"id":"s","name":"input","values":[2,4,8]}],"step_delay_ms":0}))
        .await?;
    assert_eq!(cluster.terminal(native).await?.outputs, [(0, 14)].into());
    let next = cluster.submit(&fault_graph(&jar, 5)).await?;
    assert_eq!(cluster.terminal(next).await?.outputs, [(0, 12)].into());
    assert_eq!(cluster.rpc.client().list_task_executors().await?, before);
    cluster.shutdown().await
}

#[tokio::test]
async fn periodic_checkpoint_survives_worker_loss_between_batches() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let jar = fixture(&cluster)?;
    let mut graph = fault_graph(&jar, 0);
    graph["vertices"][0]["values"] = json!([0, 5]);
    graph["step_delay_ms"] = json!(60_000);
    graph["checkpoint"] = json!({"interval_ms":250});
    let id = cluster.submit(&graph).await?;
    let checkpoint = timeout(Duration::from_secs(15), async {
        loop {
            let report = cluster.rest.job_report(id).await?;
            if let Some(&checkpoint) = report.completed_checkpoints.last() {
                return Result::Ok(checkpoint);
            }
            sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("no periodic checkpoint")?;
    let pid: u32 = fs::read_to_string(cluster.dir.0.join("running"))?
        .trim()
        .parse()
        .unwrap();
    assert!(pid > 1);
    assert!(Command::new("kill")
        .args(["-9", &pid.to_string()])
        .status()?
        .success());
    let error = cluster.terminal(id).await.unwrap_err();
    assert!(error.message.contains(&pid.to_string()), "{error}");
    let directory = cluster
        .dir
        .0
        .join("checkpoints")
        .join(id.to_string())
        .join(format!("chk-{checkpoint}"));
    assert!(directory.join("_metadata").is_file());
    graph["restore_savepoint_path"] = json!(directory);
    graph["checkpoint"] = Value::Null;
    graph["step_delay_ms"] = json!(0);
    let restored = cluster.submit(&graph).await?;
    let report = cluster.terminal(restored).await?;
    assert_eq!(report.restored_from_checkpoint, Some(checkpoint));
    assert_eq!(report.outputs, [(0, 19)].into());
    assert_eq!(
        fs::read_to_string(cluster.dir.0.join("running"))?
            .lines()
            .count(),
        1
    );
    cluster.shutdown().await
}

#[tokio::test]
async fn java_exception_and_oom_fail_only_the_affected_job() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let jar = fixture(&cluster)?;
    for (value, cause) in [(2, "fixture-exception"), (3, "fixture-oom")] {
        let id = cluster.submit(&fault_graph(&jar, value)).await?;
        let error = cluster.terminal(id).await.unwrap_err();
        assert_eq!(error.code(), ErrorCode::State);
        assert!(error.message.contains(cause), "{error}");
        assert_eq!(
            cluster
                .rpc
                .client()
                .cluster_overview()
                .await?
                .slots_available,
            1
        );
    }
    let next = cluster.submit(&fault_graph(&jar, 10)).await?;
    assert_eq!(cluster.terminal(next).await?.outputs, [(0, 17)].into());
    cluster.shutdown().await
}
