use super::*;
use serde_json::{json, Value};
use std::fs;
use tokio::io::AsyncReadExt;

fn graph() -> Value {
    json!({"schema_version":1,"job_name":"分区计数","vertices":[
        {"id":"source","name":"numbers","parallelism":2},
        {"id":"sink","name":"total"}
    ],"edges":[{"source":"source","target":"sink"}],"savepoint_path":"/old"})
}

#[tokio::test]
async fn rest_and_run_post_the_full_graph_once_with_a_versioned_path() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let id = JobID::new();
    let server = tokio::spawn(async move {
        for n in 0..3 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut input = BufReader::new(&mut stream);
            let mut line = String::new();
            input.read_line(&mut line).await.unwrap();
            assert_eq!(
                line,
                if n == 1 {
                    "POST /proxy/v1/jobs HTTP/1.1\r\n"
                } else {
                    "POST /v1/jobs HTTP/1.1\r\n"
                }
            );
            let mut length = None;
            loop {
                line.clear();
                assert_ne!(input.read_line(&mut line).await.unwrap(), 0);
                if line == "\r\n" {
                    break;
                }
                if let Some(s) = line.strip_prefix("Content-Length: ") {
                    length = Some(s.trim().parse::<usize>().unwrap());
                }
            }
            let mut body = vec![0; length.unwrap()];
            input.read_exact(&mut body).await.unwrap();
            let mut expected = graph();
            if n == 1 {
                expected.as_object_mut().unwrap().remove("savepoint_path");
                expected["restore_savepoint_path"] = json!("/new path");
            }
            assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), expected);
            let (status, response) = if n == 2 {
                ("409 Conflict", json!({"errors":["duplicate job"]}))
            } else {
                ("202 Accepted", json!({"job_id":id,"status":"RUNNING"}))
            };
            let body = response.to_string();
            stream
                .write_all(
                    format!(
                        "HTTP/1.1 {status}\r\nContent-Length: {}\r\n\r\n{body}",
                        body.len()
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
            if n == 1 {
                live_deployment::finish_job(&listener, "/proxy/v1", id)
                    .await
                    .unwrap();
            }
        }
    });
    let path = std::env::temp_dir().join(format!("{id}.json"));
    fs::write(&path, graph().to_string())?;
    let result = timeout(Duration::from_secs(5), async {
        let client = RestClusterClient::new(address)?;
        let result = client.submit_job_graph(&graph()).await?;
        assert_eq!(result.job_id, id);
        assert_eq!(result.status, JobStatus::Running);
        let output = run_cli([
            "run",
            "--job-graph",
            path.to_str().unwrap(),
            "--from-savepoint",
            "/new path",
            "--rest-endpoint",
            &format!("http://{address}/proxy/v1/"),
        ])
        .await;
        assert_eq!(output.exit_code, 0, "{output:?}");
        assert!(output.stdout.contains(&id.to_string()) && output.stdout.contains("RUNNING"));
        assert!(output.stdout.contains("FINISHED"));
        let output = run_cli([
            "-m",
            &address.to_string(),
            "run",
            "--job-graph",
            path.to_str().unwrap(),
        ])
        .await;
        assert_eq!(output.exit_code, 1);
        assert!(output.stderr.contains("HTTP 409") && output.stderr.contains("duplicate job"));
        server.await.unwrap();
        Ok::<_, crate::FlinkError>(())
    })
    .await;
    fs::remove_file(path)?;
    result.expect("loopback submission timed out")
}

#[tokio::test]
async fn run_rejects_corruption_cycles_and_invalid_parallelism_before_network_io() -> Result<()> {
    let path = std::env::temp_dir().join(format!("{}.json", JobID::new()));
    let mut cycle = graph();
    cycle["edges"]
        .as_array_mut()
        .unwrap()
        .push(json!({"source":"sink","target":"source"}));
    let mut invalid = graph();
    invalid["vertices"][0]["parallelism"] = json!(0);
    for (raw, expected) in [
        ("{".into(), "invalid JobGraph"),
        (cycle.to_string(), "cycle"),
        (invalid.to_string(), "parallelism"),
    ] {
        fs::write(&path, raw)?;
        let output = run_cli([
            "run",
            "-m",
            "127.0.0.1:1",
            "--job-graph",
            path.to_str().unwrap(),
        ])
        .await;
        assert_eq!(output.exit_code, 1);
        assert!(output.stderr.contains(expected), "{output:?}");
    }
    fs::remove_file(path)?;
    Ok(())
}

#[test]
fn directory_config_and_overrides_are_validated_as_one_graph() -> Result<()> {
    use crate::JobGraphPackage;
    let dir = std::env::temp_dir().join(format!("flink-package-{}", JobID::new()));
    fs::create_dir(&dir)?;
    let mut doc = graph();
    doc["parallelism"] = json!(3);
    doc["vertices"][1]["max_parallelism"] = json!(6);
    doc["vertices"][1]["parallelism"] = Value::Null;
    let original = doc.to_string();
    fs::write(dir.join("jobgraph.json"), &original)?;
    fs::write(
        dir.join("config.json"),
        json!({
            "job.name": "overridden", "parallelism.default":5,
            "execution.state-recovery.ignore-unclaimed-state":true,
            "job.target-count":50, "app.description":"three stages"
        })
        .to_string(),
    )?;
    let package = JobGraphPackage::load(
        format!("file://{}", dir.display()),
        [
            ("parallelism.default".into(), "4".into()),
            (
                "execution.state-recovery.path".into(),
                "/replacement".into(),
            ),
        ]
        .into(),
    )?;
    let result = package.job_graph();
    assert_eq!(result["job_name"], "overridden");
    assert_eq!(result["parallelism"], 4);
    assert_eq!(result["vertices"][0]["parallelism"], 2);
    assert_eq!(result["vertices"][1]["parallelism"], 4);
    assert_eq!(result["target_count"], 50);
    assert_eq!(result["allow_non_restored_state"], true);
    assert_eq!(result["restore_savepoint_path"], "/replacement");
    assert!(result.get("savepoint_path").is_none());
    assert_eq!(package.configuration()["app.description"], "three stages");
    assert_eq!(fs::read_to_string(dir.join("jobgraph.json"))?, original);
    let bad = JobGraphPackage::load(&dir, [("parallelism.default".into(), "7".into())].into())
        .unwrap_err();
    assert!(bad.message.contains("max_parallelism"));
    fs::remove_dir_all(dir)?;
    Ok(())
}

#[tokio::test]
async fn allowing_unclaimed_state_needs_a_restore_path_in_the_graph_or_options() -> Result<()> {
    let path = std::env::temp_dir().join(format!("{}.json", JobID::new()));
    let mut doc = graph();
    doc.as_object_mut().unwrap().remove("savepoint_path");
    fs::write(&path, doc.to_string())?;
    let output = run_cli(["run", "-n", path.to_str().unwrap(), "-m", "127.0.0.1:1"]).await;
    assert_ne!(output.exit_code, 0);
    assert!(output.stderr.contains("requires a savepoint"), "{output:?}");
    fs::write(&path, graph().to_string())?;
    let package = crate::JobGraphPackage::load(
        &path,
        [(
            "execution.state-recovery.ignore-unclaimed-state".into(),
            "true".into(),
        )]
        .into(),
    )?;
    assert_eq!(package.job_graph()["allow_non_restored_state"], true);
    assert_eq!(
        package.configuration()["execution.state-recovery.path"],
        "/old"
    );
    fs::remove_file(&path)?;
    Ok(())
}
