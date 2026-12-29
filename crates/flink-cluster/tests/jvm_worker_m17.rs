//! Real JARs, TCP TaskExecutors, the dashboard submission API and durable state.
#[path = "support/cluster.rs"]
mod cluster;

use cluster::{TempDir, TestCluster};
use flink_core::{JobID, OperatorID, SubtaskIndex};
use flink_runtime_control::{jvm_worker::JvmWorkerConfig, JobStatus, StopMode};
use flink_state::load_savepoint;
use rh_common_error::Result;
use rh_common_fs::{FsPath, LocalFileSystem};
use serde_json::json;
use std::{fs, path::Path, process::Command, sync::OnceLock, time::Duration};
use tokio::time::{sleep, timeout};

const JOB: &str = r#"
package example;
import java.nio.file.*;
import org.apache.flink.api.common.functions.MapFunction;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.streaming.api.TimeDomain;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.table.functions.ScalarFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import example.TypedExample.*;

public class M17Job {
    static final MapStateDescriptor<String,Integer> RATE =
        new MapStateDescriptor<>("rate", String.class, Integer.class);
    static final OutputTag<Integer> NOTES = new OutputTag<Integer>("提示") {};
    static final OutputTag<Integer> TIMERS = new OutputTag<Integer>("timers") {};
    static final OutputTag<Integer> UPDATES = new OutputTag<Integer>("updates") {};
    static final OutputTag<Integer> UNUSED = new OutputTag<Integer>("unconnected") {};

    public static class Price extends KeyedBroadcastProcessFunction<Integer,Integer,Integer,Integer> {
        private final boolean idle;
        public Price() { this(true); }
        public Price(boolean idle) { this.idle = idle; }
        private ValueState<Integer> state() {
            return getRuntimeContext().getState(new ValueStateDescriptor<>("price", Integer.class));
        }
        public void processBroadcastElement(Integer rate, Context ctx, Collector<Integer> out) throws Exception {
            ctx.getBroadcastState(RATE).put("rate", rate);
            ctx.output(UPDATES, rate);
        }
        public void processElement(Integer v, ReadOnlyContext ctx, Collector<Integer> out) throws Exception {
            if (!v.equals(ctx.getCurrentKey())) throw new AssertionError("key mismatch");
            int rate = ctx.getBroadcastState(RATE).get("rate");
            state().update(v * rate);
            out.collect(v * rate);
            ctx.output(NOTES, v + 10);
            ctx.output(UNUSED, 9999);
            ctx.timerService().registerEventTimeTimer(ctx.timestamp() + 100);
            if (idle && v == 2) ctx.timerService().registerProcessingTimeTimer(ctx.currentProcessingTime() + 10);
        }
        public void onTimer(long t, OnTimerContext ctx, Collector<Integer> out) throws Exception {
            int rate = ctx.getBroadcastState(RATE).get("rate");
            if (ctx.timeDomain() == TimeDomain.PROCESSING_TIME) {
                state().update(state().value() + 100);
                Path dir = Path.of(M17Job.class.getProtectionDomain().getCodeSource().getLocation().toURI()).getParent();
                Files.writeString(dir.resolve("ticked"), "ok", StandardOpenOption.CREATE_NEW);
                return;
            }
            ctx.output(TIMERS, state().value() + rate);
            state().clear();
        }
    }

    public static class Measure implements MapFunction<Reading,Integer> {
        public Integer map(Reading v) {
            if (!"测量!".equals(v.sensor)) throw new AssertionError("corrupt reading");
            return v.count;
        }
    }

    public static class Adjust extends ScalarFunction {
        public Integer eval(Integer a, Long b, String label, Boolean enabled) {
            if (!enabled || !"x,y".equals(label)) throw new AssertionError("scalar arguments");
            return a * b.intValue();
        }
        public boolean isDeterministic() { return false; }
    }

    public static void main(String[] args) throws Exception {
        var env = StreamExecutionEnvironment.getExecutionEnvironment();
        String mode = args.length == 0 ? "rules" : args[0];
        if (mode.equals("sql") || mode.equals("values")) {
            var table = StreamTableEnvironment.create(env);
            table.executeSql("CREATE TABLE printer (n INT) WITH ('connector'='print')");
            table.createTemporarySystemFunction("adjust", Adjust.class);
            String source = "(VALUES (2), (3), (4)) AS events(f0)";
            if (mode.equals("sql")) {
                table.createTemporaryView("events", env.fromData(2, 3, 4));
                source = "events";
            }
            table.executeSql("INSERT INTO printer SELECT adjust(f0, CAST(f0 AS BIGINT), 'x,y', TRUE) FROM " + source).await();
            return;
        }
        if (mode.equals("rules")) {
            var rules = env.fromData(5, 7).broadcast(RATE);
            var price = env.fromData(2, 3, 4).keyBy(v -> v).connect(rules)
                .process(new Price(false)).name("price");
            price.print().name("main").setParallelism(1);
            price.getSideOutput(NOTES).print().name("notes").setParallelism(1);
            price.getSideOutput(TIMERS).print().name("timers").setParallelism(1);
            price.getSideOutput(UPDATES).print().name("updates").setParallelism(1);
        } else {
            boolean packed = mode.equals("packed");
            TypeInformation<Reading> info = packed ? new PackedInfo() : TypeInformation.of(Reading.class);
            env.fromData(info, new Reading("测量",4), new Reading("测量",4))
                .keyBy(r -> r.sensor).map(new Increment(packed)).returns(info).name("increment")
                .map(new Measure()).name("decode").print();
        }
        env.execute("M17 " + mode);
    }
}
"#;

fn jar() -> &'static [u8] {
    static JAR: OnceLock<Vec<u8>> = OnceLock::new();
    JAR.get_or_init(|| {
        let dir = TempDir::new().unwrap();
        let config = JvmWorkerConfig::default();
        let bin = config.java_bin.parent().unwrap();
        fs::write(dir.0.join("M17Job.java"), JOB).unwrap();
        let typed = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/flink-jvm-bridge/src/test/java/example/TypedExample.java");
        let mut compile = Command::new(bin.join("javac"));
        compile
            .args(["--release", "17", "-encoding", "UTF-8", "-proc:none", "-cp"])
            .arg(config.flink_lib_dir.join("*"))
            .args(["-d", "classes", "M17Job.java"])
            .arg(typed);
        let mut pack = Command::new(bin.join("jar"));
        pack.args([
            "--create",
            "--file",
            "job.jar",
            "--main-class",
            "example.M17Job",
            "-C",
            "classes",
            ".",
        ]);
        for mut command in [compile, pack] {
            let result = command.current_dir(&dir.0).output().unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
        }
        fs::read(dir.0.join("job.jar")).unwrap()
    })
}

async fn upload(cluster: &TestCluster) -> Result<String> {
    let response = cluster
        .request_bytes(
            "POST",
            "/jars/upload?filename=m17.jar",
            "application/java-archive",
            jar(),
            200,
        )
        .await?;
    Ok(format!("/jars/{}", response["filename"].as_str().unwrap()))
}

async fn run(cluster: &TestCluster, path: &str, mode: &str, p: u32) -> Result<Vec<u64>> {
    let options = json!({"programArgs":mode,"parallelism":p.to_string(),"entryClass":null,"savepointPath":null});
    let response = cluster
        .request(
            "POST",
            &format!("{path}/run?program-args={mode}&parallelism={p}"),
            &options.to_string(),
            200,
        )
        .await?;
    let id: JobID = serde_json::from_value(response["jobid"].clone()).unwrap();
    let report = cluster.terminal(id).await?;
    assert_eq!(report.status, JobStatus::Finished);
    Ok(report.outputs.into_values().collect())
}

#[tokio::test]
async fn dashboard_submission_routes_broadcast_and_tagged_outputs_on_two_taskmanagers() -> Result<()>
{
    let cluster = TestCluster::with_workers(&[1, 1]).await?;
    assert_eq!(cluster.rpc.client().list_task_executors().await?.len(), 2);
    let path = upload(&cluster).await?;
    let plan = cluster
        .request("GET", &format!("{path}/plan?parallelism=2"), "", 200)
        .await?;
    let inputs: Vec<_> = plan["plan"]["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|node| node["inputs"].as_array().unwrap())
        .collect();
    assert!(inputs
        .iter()
        .any(|edge| edge["ship_strategy"] == "BROADCAST"));
    for tag in ["提示", "timers", "updates"] {
        assert_eq!(
            inputs
                .iter()
                .filter(|edge| edge["output_tag"] == tag)
                .count(),
            1
        );
    }
    // Main, note, timer and rule outputs are separate. Both subtasks must
    // receive both rules even if all keys happen to hash to one of them.
    assert_eq!(run(&cluster, &path, "rules", 2).await?, [63, 39, 84, 24]);
    cluster.shutdown().await
}

#[tokio::test]
async fn dashboard_runs_binary_pojo_and_custom_serializer_across_workers() -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let path = upload(&cluster).await?;
    for mode in ["pojo", "packed"] {
        assert_eq!(run(&cluster, &path, mode, 1).await?, [5 + 9]);
    }
    cluster.shutdown().await
}

#[tokio::test]
async fn sql_table_scan_and_values_call_the_real_scalar_per_row() -> Result<()> {
    let cluster = TestCluster::with_workers(&[1, 1]).await?;
    let path = upload(&cluster).await?;
    for mode in ["sql", "values"] {
        assert_eq!(run(&cluster, &path, mode, 1).await?, [4 + 9 + 16]);
    }
    cluster.shutdown().await
}

#[tokio::test]
async fn idle_processing_timer_and_pending_event_timer_survive_checkpoint_and_savepoint(
) -> Result<()> {
    let cluster = TestCluster::start(1).await?;
    let path = cluster.dir.0.join("job.jar");
    fs::write(&path, jar())?;
    let op = OperatorID::new();
    let mut graph = json!({
        "schema_version":1,"job_name":"restore rules and timers","step_delay_ms":60_000,
        "vertices":[
            {"id":"data","name":"data","values":[2,3,4]},
            {"id":"rules","name":"rules","values":[7]},
            {"id":"price","operator_ids":[op],"name":"price","metadata":{
                "m16.execution_mode":"jvm_worker","m16.operator_kind":"keyed_broadcast_process",
                "m16.jar_path":path,"m16.operator_class":"example.M17Job$Price","m16.keyed":"true",
                "m16.broadcast_descriptors":"[\"rate\"]","m16.output_tags":"[\"提示\",\"timers\",\"updates\"]"
            }},
            {"id":"main","name":"main"},{"id":"notes","name":"notes"},
            {"id":"timers","name":"timers"},{"id":"updates","name":"updates"}],
        "edges":[
            {"source":"data","target":"price"},
            {"source":"rules","target":"price","is_broadcast":true},
            {"source":"price","target":"main"},
            {"source":"price","target":"notes","output_tag":"提示"},
            {"source":"price","target":"timers","output_tag":"timers"},
            {"source":"price","target":"updates","output_tag":"updates"}]
    });
    let id = cluster.submit(&graph).await?;
    // No checkpoint and no second source step: the processing-time callback
    // must be driven by live progress and the idle clock.
    timeout(Duration::from_secs(15), async {
        while !cluster.dir.0.join("ticked").exists() {
            cluster.rest.job_report(id).await?;
            sleep(Duration::from_millis(20)).await;
        }
        Result::Ok(())
    })
    .await
    .expect("idle timer did not fire")?;
    let checkpoint = cluster.rpc.client().trigger_checkpoint(id).await?;
    let checkpoint_dir = cluster
        .dir
        .0
        .join("checkpoints")
        .join(id.to_string())
        .join(format!("chk-{checkpoint}"));
    let response = cluster.request("POST", &format!("/jobs/{id}/savepoints"),
        &json!({"target-directory":cluster.dir.0.join("saved"),"cancel-job":true,"drain":false}).to_string(), 200).await?;
    let savepoint = Path::new(response["location"].as_str().unwrap());
    let saved = load_savepoint(&LocalFileSystem, &FsPath::new(savepoint))?;
    let state = &saved.operator_states[&op][&SubtaskIndex(0)];
    assert!(state.raw_operator_state[0].delegate.state_size() > 0);
    assert!(
        state.raw_keyed_state[0]
            .as_key_groups()
            .unwrap()
            .delegate
            .state_size()
            > 0
    );
    let suspended = cluster.terminal(id).await?;
    assert_eq!(suspended.stop_mode, Some(StopMode::Suspend));
    assert!(suspended.outputs.is_empty());
    graph["step_delay_ms"] = json!(0);
    for (source, expected, is_savepoint) in [
        (&checkpoint_dir as &Path, checkpoint, false),
        (savepoint, saved.checkpoint_id, true),
    ] {
        graph["restore_savepoint_path"] = json!(source);
        let next = cluster.submit(&graph).await?;
        let report = cluster.terminal(next).await?;
        assert_eq!(report.restored_from_checkpoint, Some(expected));
        let stats = cluster
            .request("GET", &format!("/jobs/{next}/checkpoints"), "", 200)
            .await?;
        let restored = &stats["latest"]["restored"];
        assert_eq!(restored["id"], expected);
        assert_eq!(restored["is_savepoint"], is_savepoint);
        assert_eq!(restored["external_path"], json!(source));
        assert_eq!(stats["history"], json!([]));
        // The rule has no remaining records. The first event timer reads
        // the key updated by the idle callback, and fires exactly once.
        assert_eq!(
            report.outputs.into_values().collect::<Vec<_>>(),
            [63, 39, 184, 7]
        );
    }
    cluster.shutdown().await
}
