//! A separate test executable keeps the launch trap private to this test.
#[path = "support/cluster.rs"]
mod cluster;

use cluster::TestCluster;
use flink_cluster::{JobGraphExecution, JobGraphLoader};
use flink_runtime_control::JobStatus;
use rh_common_error::Result;
use serde_json::json;
use std::{env, fs, os::unix::fs::PermissionsExt};

#[tokio::test]
async fn native_graphs_do_not_launch_java() -> Result<()> {
    let cluster = TestCluster::start(2).await?;
    let bin = cluster.dir.0.join("bin");
    fs::create_dir(&bin)?;
    let java = bin.join("java");
    fs::write(&java, "#!/bin/sh\ntouch \"$JAVA_HOME/launched\"\nexit 1\n")?;
    fs::set_permissions(&java, fs::Permissions::from_mode(0o700))?;
    let previous = env::var_os("JAVA_HOME");
    env::set_var("JAVA_HOME", &cluster.dir.0);
    let mut graph = json!({
        "schema_version":1, "job_name":"distributed native", "step_delay_ms":0,
        "vertices":[{"id":"sum","name":"total"},
                    {"id":"s","name":"source","values":[3,4,7,12,15],"parallelism":2}],
        "edges":[{"source":"s","target":"sum"}]
    });
    for explicit in [false, true] {
        if explicit {
            graph["vertices"][0]["operator_config"] = json!({
                "m16.execution_mode":"rust_native","m16.keyed":"not a bool",
                "m16.operator_class":"must.never.load","m16.jar_path":"missing.jar"
            });
            // flink run supplies bounded records in vertex metadata.
            graph["vertices"][1]
                .as_object_mut()
                .unwrap()
                .remove("values");
            graph["vertices"][1]["metadata"] = json!({
                "m16.execution_mode":"rust_native", "m16.elements":"[3,4,7,12,15]"
            });
        }
        let plan = JobGraphExecution::new(JobGraphLoader::from_json(&graph.to_string())?, 0, 0)?;
        assert!(!plan.has_jvm_worker_vertices());
        assert_eq!(plan.required_slots(), 2);
        let id = cluster.submit(&graph).await?;
        let report = cluster.terminal(id).await?;
        assert_eq!(report.status, JobStatus::Finished);
        assert_eq!(report.outputs, [(0, 41)].into());
        let mut physical = cluster.rpc.client().query_job_status(id).await?;
        assert_eq!(physical.outputs, [(0, 6), (1, 6)].into());
        physical.outputs = report.outputs.clone();
        assert_eq!(physical, report);
        if explicit {
            // Keep the process-wide JAVA_HOME trap active for the standard
            // WebMonitor submission as well as the versioned CLI document.
            let runtime = plan.job_graph();
            let response = cluster
                .request("POST", "/v1/jobs", &json!(runtime).to_string(), 202)
                .await?;
            assert_eq!(response["jobid"], runtime.job_id.to_string());
            let report = cluster.terminal(runtime.job_id).await?;
            assert_eq!(report.status, JobStatus::Finished);
            assert_eq!(report.outputs, [(0, 41)].into());
        }
        assert_eq!(
            cluster
                .rpc
                .client()
                .cluster_overview()
                .await?
                .slots_available,
            2
        );
    }
    assert!(!cluster.dir.0.join("launched").exists());
    match previous {
        Some(home) => env::set_var("JAVA_HOME", home),
        None => env::remove_var("JAVA_HOME"),
    }
    cluster.shutdown().await
}
