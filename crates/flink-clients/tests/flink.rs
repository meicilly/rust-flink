use flink_core::JobID;
use flink_runtime_web::{InMemoryBackend, JobStatus, WebMonitorBackend, WebMonitorServer};
use rh_common_error::Result;
use std::process::Command;

#[tokio::test]
async fn executable_reports_output_and_process_exit_codes() -> Result<()> {
    let backend = InMemoryBackend::new(1, 1);
    let id = JobID::new();
    backend.add_job(id, "binary test", 1).await?;
    let server = WebMonitorServer::bind("127.0.0.1:0", backend.clone()).await?;
    let address = server.local_addr().to_string();
    tokio::task::spawn_blocking(move || {
        let run = |args: &[&str]| {
            Command::new(env!("CARGO_BIN_EXE_flink"))
                .args(["-m", &address])
                .args(args)
                .output()
                .unwrap()
        };
        let list = run(&["list"]);
        assert!(list.status.success());
        assert!(String::from_utf8_lossy(&list.stdout).contains("binary test"));
        let saved = run(&["savepoint", &id.to_string(), "/tmp/demo"]);
        assert!(saved.status.success());
        assert!(String::from_utf8_lossy(&saved.stdout).contains("checkpoint-id: 1"));
        let cancel = run(&["cancel", &id.to_string()]);
        assert!(cancel.status.success());
        assert!(String::from_utf8_lossy(&cancel.stdout).contains(&id.to_string()));
        let missing = run(&["cancel", &JobID::new().to_string()]);
        assert_eq!(missing.status.code(), Some(1));
        assert!(String::from_utf8_lossy(&missing.stderr).contains("HTTP 404"));
        assert_eq!(run(&["savepoint"]).status.code(), Some(2));
    })
    .await
    .unwrap();
    assert_eq!(
        backend.job_details(id).await?.unwrap().state,
        JobStatus::Canceled
    );
    server.shutdown().await
}

mod support;

use flink_clients::{
    cli::{run_cli, run_cli_streaming},
    RestClusterClient,
};
use serde_json::json;
use support::{graph, Cluster, Files};

#[tokio::test]
async fn library_and_executable_submit_the_same_generic_file_once() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("measurements.json", &graph())?;
    let cluster = Cluster::new(JobStatus::Running).await?;
    let client = RestClusterClient::new(&cluster.address)?;
    let id = cluster.id;
    let (response, captured) = cluster.drive(client.submit_job_graph_file(&path)).await?;
    assert_eq!(response?.job_id, id);
    assert_eq!(captured.requests, ["POST /v1/jobs"]);
    assert_eq!(captured.graph, graph());

    for detached in [true, false] {
        let mut cluster = Cluster::new(JobStatus::Finished).await?;
        cluster.diagnostics = false;
        let id = cluster.id;
        let (address, path) = (cluster.address.clone(), path.clone());
        let (result, captured) = cluster
            .drive(tokio::task::spawn_blocking(move || {
                let mut cmd = Command::new(env!("CARGO_BIN_EXE_flink"));
                cmd.args([
                    "run",
                    "-m",
                    &address,
                    "-Dclient.poll-interval-ms=1",
                    "-Dclient.timeout-ms=2000",
                ]);
                if detached {
                    cmd.arg("-d");
                }
                cmd.arg(path).output().unwrap()
            }))
            .await?;
        let result = result.unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        let output = String::from_utf8(result.stdout).unwrap();
        assert!(output.contains(&id.to_string()));
        assert_eq!(output.contains("FINISHED"), !detached);
        assert_eq!(captured.graph, graph());
        if detached {
            assert_eq!(captured.requests, ["POST /v1/jobs"]);
        } else {
            assert_eq!(
                captured
                    .requests
                    .iter()
                    .filter(|r| r.ends_with("/logs"))
                    .count(),
                1
            );
            assert_eq!(
                captured
                    .requests
                    .iter()
                    .filter(|r| r.ends_with(&id.to_string()))
                    .count(),
                3
            );
        }
    }
    Ok(())
}

#[tokio::test]
async fn detached_rest_carries_overrides_and_never_polls() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("bundle.json", &json!({
        "job_graph":graph(),
        "configuration":{"parallelism.default": 3, "custom.key": "packaged", "job.target-count": 8}
    }))?;
    let cluster = Cluster::new(JobStatus::Running).await?;
    let (address, id) = (cluster.address.clone(), cluster.id);
    let (output, captured) = cluster
        .drive(run_cli([
            "-m",
            &address,
            "run",
            "--job-graph",
            &path,
            "--detached",
            "-p=4",
            "-s",
            "/savepoint 1",
            "-n",
            "-Dcustom.key=first",
            "-D",
            "custom.key=last=value",
            "-Djob.step-delay-ms=5",
            "-Ddb.password=private-token",
        ]))
        .await?;
    assert_eq!(output.exit_code, 0, "{output:?}");
    assert!(output.stdout.contains(&id.to_string()) && output.stdout.contains(&address));
    assert!(!output.stdout.contains("private-token"));
    assert_eq!(captured.requests, ["POST /v1/jobs"]);
    assert_eq!(captured.graph["parallelism"], 4);
    assert_eq!(captured.graph["vertices"][0]["parallelism"], 4);
    assert_eq!(captured.graph["vertices"][1]["parallelism"], 1);
    assert_eq!(captured.graph["restore_savepoint_path"], "/savepoint 1");
    assert_eq!(captured.graph["allow_non_restored_state"], true);
    assert_eq!(captured.graph["step_delay_ms"], 5);
    assert_eq!(captured.graph["target_count"], 8);
    assert!(captured.graph.get("configuration").is_none());
    assert_eq!(captured.configuration["execution.attached"], "false");
    assert_eq!(captured.configuration["custom.key"], "last=value");
    assert!(!captured.configuration.to_string().contains("private-token"));
    Ok(())
}

#[tokio::test]
async fn attached_emits_each_transition_and_incremental_log_before_returning() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("graph", &graph())?;
    let cluster = Cluster::new(JobStatus::Finished).await?;
    let address = cluster.address.clone();
    let mut events = Vec::new();
    let (output, captured) = cluster
        .drive(run_cli_streaming(
            [
                "run",
                "--rest-endpoint",
                &address,
                &path,
                "-Dclient.poll-interval-ms=1",
            ],
            |line| events.push(line.to_owned()),
        ))
        .await?;
    assert_eq!(output.exit_code, 0, "{output:?}");
    assert!(output.stdout.is_empty());
    let text = events.concat();
    let mut offset = 0;
    for marker in [
        "CREATED",
        "RUNNING",
        "source started",
        "sink flushed",
        "FINISHED",
    ] {
        assert_eq!(text.matches(marker).count(), 1, "{text}");
        let next = text.find(marker).unwrap();
        assert!(next > offset, "{text}");
        offset = next;
    }
    assert_eq!(captured.configuration["execution.attached"], "true");
    Ok(())
}

#[tokio::test]
async fn unsuccessful_terminal_states_preserve_progress_and_report_diagnostics() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("graph", &graph())?;
    for (terminal, expected) in [
        (JobStatus::Failed, "FAILED"),
        (JobStatus::Canceled, "CANCELED"),
    ] {
        let mut cluster = Cluster::new(terminal).await?;
        cluster.diagnostics = terminal == JobStatus::Failed;
        let address = cluster.address.clone();
        let id = cluster.id;
        let (output, captured) = cluster
            .drive(run_cli([
                "run",
                "--job-graph",
                &path,
                "--rest-endpoint",
                &address,
                "-Dclient.poll-interval=1ms",
                "-Dclient.timeout=2s",
            ]))
            .await?;
        assert_eq!(output.exit_code, 1, "{output:?}");
        assert!(output.stdout.contains("RUNNING") && output.stdout.contains(expected));
        assert!(output.stderr.contains(&id.to_string()) && output.stderr.contains(expected));
        assert!(output.stderr.contains(if terminal == JobStatus::Failed {
            "Failed to read partition 7"
        } else {
            "measurements"
        }));
        assert!(captured.requests.last().unwrap().ends_with("/exceptions"));
    }
    Ok(())
}

#[tokio::test]
async fn monitor_timeout_bounds_a_nonterminal_job_without_resubmission() -> Result<()> {
    let files = Files::new()?;
    let path = files.write("graph", &graph())?;
    let cluster = Cluster::new(JobStatus::Running).await?;
    let address = cluster.address.clone();
    let (output, captured) = cluster
        .drive(run_cli([
            "run",
            &path,
            "-m",
            &address,
            "-Dclient.poll-interval-ms=1000",
            "-Dclient.timeout-ms=20",
        ]))
        .await?;
    assert_eq!(output.exit_code, 1, "{output:?}");
    assert!(output.stderr.contains("timed out waiting for job"));
    assert_eq!(
        captured
            .requests
            .iter()
            .filter(|r| r.starts_with("POST"))
            .count(),
        1
    );
    Ok(())
}

#[path = "flink/providers.rs"]
mod providers;

#[path = "flink/jar.rs"]
mod jar;
