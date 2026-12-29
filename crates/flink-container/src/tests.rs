use super::*;
use flink_core::{JobID, JobVertexID, OperatorID};
use flink_runtime_control::{JobGraph, JobVertex};
use flink_runtime_web::{http::read_response, ClusterOverview, JobDetailsInfo, JobList};
use std::{fs, path::PathBuf, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream},
    time::timeout,
};

const LIMIT: Duration = Duration::from_secs(5);
const NO_ENV: [(&str, &str); 0] = [];
const NO_ARGS: [&str; 0] = [];

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Result<Self> {
        let path = std::env::temp_dir().join(format!("flink-container-{}", JobID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn ephemeral() -> EntryPointConfig {
    EntryPointConfig {
        jobmanager_rpc_port: 0,
        rest_port: 0,
        ..Default::default()
    }
}

#[test]
fn defaults_and_environment() -> Result<()> {
    let default = EntryPointConfig::from_sources(NO_ENV, NO_ARGS)?;
    assert_eq!(default, EntryPointConfig::default());
    assert_eq!(default.execution_mode, ExecutionMode::Session);
    assert_eq!(
        (default.jobmanager_rpc_port, default.rest_port),
        (6123, 8081)
    );
    assert!(!default.allow_non_restored_state);
    let id = JobID::new();
    let id_text = id.to_string();
    let c = EntryPointConfig::from_sources(
        [
            ("FLINK_JOBMANAGER_RPC_ADDRESS", "jm.local"),
            ("FLINK_JOBMANAGER_RPC_PORT", "0"),
            ("FLINK_REST_BIND_ADDRESS", "0.0.0.0"),
            ("FLINK_REST_PORT", "9999"),
            ("FLINK_SAVEPOINT_PATH", "file:///tmp/saved"),
            ("FLINK_ALLOW_NON_RESTORED_STATE", "true"),
            ("FLINK_JOB_ID", &id_text),
            ("FLINK_JOB_NAME", "计数"),
            ("FLINK_PARALLELISM", "3"),
            ("FLINK_EXECUTION_MODE", "APPLICATION"),
            ("FLINK_SHUTDOWN_ON_JOB_FINISH", "false"),
        ],
        NO_ARGS,
    )?;
    assert_eq!(c.execution_mode, ExecutionMode::Application);
    assert_eq!(c.jobmanager_rpc_address, "jm.local");
    assert_eq!(c.rest_bind_address, "0.0.0.0");
    assert_eq!((c.jobmanager_rpc_port, c.rest_port), (0, 9999));
    assert_eq!(
        (c.job_id, c.job_name.as_str(), c.parallelism),
        (Some(id), "计数", 3)
    );
    assert_eq!(c.restore_savepoint_path, Some("file:///tmp/saved".into()));
    assert!(c.allow_non_restored_state);
    assert!(!c.shutdown_on_job_finish);
    Ok(())
}

#[test]
fn cli_overrides_environment_and_toml_before_validation() -> Result<()> {
    let dir = TempDir::new()?;
    let file = dir.0.join("flink.toml");
    fs::write(
        &file,
        r#"
        jobmanager.rpc.address = "localhost"
        jobmanager.rpc.port = 6100
        rest.bind-address = "0.0.0.0"
        rest.port = 8089
        job.name = "from file"
        execution.state-recovery.path = "old"
        taskmanager.numberOfTaskSlots = 4
    "#,
    )?;
    let id = JobID::new();
    let config = EntryPointConfig::from_sources(
        [
            ("FLINK_REST_PORT", "bad"),
            ("FLINK_JOBMANAGER_RPC_PORT", "6124"),
            ("FLINK_JOB_NAME", "from env"),
        ],
        [
            "--config",
            file.to_str().unwrap(),
            "--rest-port=0",
            "--execution-mode",
            "application",
            "-Djob.name=from CLI",
            "-p",
            "2",
            "-jid",
            &id.to_string(),
            "-s",
            "new",
            "-n",
        ],
    )?;
    assert_eq!(config.jobmanager_rpc_address, "localhost");
    assert_eq!(config.jobmanager_rpc_port, 6124);
    assert_eq!(config.rest_bind_address, "0.0.0.0");
    assert_eq!(config.rest_port, 0);
    assert_eq!(config.job_id, Some(id));
    assert_eq!(config.job_name, "from CLI");
    assert_eq!(config.task_slots, Some(4));
    assert_eq!(config.parallelism, 2);
    assert_eq!(config.restore_savepoint_path, Some("new".into()));
    assert!(config.allow_non_restored_state);
    let from_dir = EntryPointConfig::from_sources(NO_ENV, ["-c", dir.0.to_str().unwrap()])?;
    assert_eq!(from_dir.job_name, "from file");
    assert_eq!(from_dir.rest_port, 8089);
    assert_eq!(
        EntryPointConfig::from_sources(
            NO_ENV,
            ["--rpc-addr=127.0.0.1:0", "--rest-addr", "127.0.0.1:0"]
        )?,
        ephemeral()
    );
    Ok(())
}

#[test]
fn invalid_settings_identify_the_offending_option() {
    for (args, key) in [
        (vec!["--rest-port", "65536"], "rest.port"),
        (vec!["--jobmanager-rpc-port=-1"], "jobmanager.rpc.port"),
        (vec!["--job-id", "bad"], "job.id"),
        (vec!["--execution-mode", "other"], "execution.mode"),
        (vec!["--parallelism=0"], "parallelism"),
        (vec!["--task-slots=0"], "numberOfTaskSlots"),
        (
            vec!["--allow-non-restored-state=maybe"],
            "ignore-unclaimed-state",
        ),
        (vec!["--rest-port", "--parallelism", "3"], "--rest-port"),
        (vec!["--unknown"], "--unknown"),
        (vec!["--config="], "--config"),
        (vec!["-Dmissing"], "-Dkey=value"),
    ] {
        let error = EntryPointConfig::from_sources(NO_ENV, args).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Config);
        assert!(error.message.contains(key), "{error}");
    }
    for (key, value) in [
        ("FLINK_JOBMANAGER_RPC_PORT", "seven"),
        ("FLINK_REST_PORT", "65537"),
        ("FLINK_JOBMANAGER_RPC_ADDRESS", " "),
        ("FLINK_SAVEPOINT_PATH", ""),
        ("FLINK_JOB_ID", "z"),
        ("FLINK_JOB_NAME", " "),
    ] {
        assert_eq!(
            EntryPointConfig::from_sources([(key, value)], NO_ARGS)
                .unwrap_err()
                .code(),
            ErrorCode::Config
        );
    }
}

async fn request<T: serde::de::DeserializeOwned>(
    address: SocketAddr,
    method: &str,
    path: &str,
    expected: u16,
) -> Result<T> {
    timeout(LIMIT, async {
        let mut socket = TcpStream::connect(address).await?;
        socket
            .write_all(
                format!("{method} {path} HTTP/1.1\r\nHost: {address}\r\nContent-Length: 0\r\n\r\n")
                    .as_bytes(),
            )
            .await?;
        let (status, body) = read_response(&mut socket, 64 * 1024).await?;
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&body));
        Ok(serde_json::from_slice(&body).unwrap())
    })
    .await
    .expect("REST did not respond")
}

#[tokio::test]
async fn session_serves_overview_and_closes_both_listeners() -> Result<()> {
    let mut session = StandaloneSessionClusterEntryPoint::start(ephemeral()).await?;
    let (rpc, rest) = (session.rpc_addr(), session.rest_addr());
    assert_ne!(rpc.port(), 0);
    assert_ne!(rest.port(), 0);
    assert!(session.health_probe().await && session.readiness_probe().await);
    let overview: ClusterOverview = request(rest, "GET", "/overview", 200).await?;
    assert_eq!(overview, session.client().cluster_overview().await?);
    assert_eq!(overview.jobs_running, 0);
    assert_eq!(session.shutdown().await?, ApplicationStatus::Succeeded);
    assert_eq!(session.shutdown().await?, ApplicationStatus::Succeeded);
    assert!(!session.health_probe().await && !session.readiness_probe().await);
    assert!(TcpStream::connect(rpc).await.is_err());
    assert!(TcpStream::connect(rest).await.is_err());
    assert!(session.client().cluster_overview().await.is_err());
    Ok(())
}

#[tokio::test]
async fn probes_require_both_a_working_rpc_client_and_a_working_monitor() -> Result<()> {
    let mut live = StandaloneSessionClusterEntryPoint::start(ephemeral()).await?;
    let mut stopped = StandaloneSessionClusterEntryPoint::start(ephemeral()).await?;
    stopped.shutdown().await?;
    assert!(!services::probe(stopped.client(), live.rest_addr()).await);
    assert!(!services::probe(live.client(), stopped.rest_addr()).await);
    live.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn failed_startup_closes_rpc_and_deployments() -> Result<()> {
    let occupied = TcpListener::bind("127.0.0.1:0").await?;
    let mut config = ephemeral();
    let rpc = TcpListener::bind("127.0.0.1:0").await?.local_addr()?;
    config.jobmanager_rpc_port = rpc.port();
    config.rest_port = occupied.local_addr()?.port();
    assert!(StandaloneApplicationClusterEntryPoint::start(config)
        .await
        .is_err());
    TcpListener::bind(rpc).await?;
    Ok(())
}

fn graph(operator: OperatorID) -> JobGraph {
    JobGraph {
        job_id: JobID::new(),
        job_name: "bound counter".into(),
        vertices: vec![JobVertex {
            id: JobVertexID::new(),
            name: "source".into(),
            operator_ids: vec![operator],
            metadata: Default::default(),
            parallelism: 2,
            max_parallelism: Some(16),
            inputs: vec![],
            results: vec![],
        }],
    }
}

#[tokio::test]
async fn application_rejects_unsupported_graphs_and_conflicting_job_ids() {
    let mut job = graph(OperatorID::new());
    let config = EntryPointConfig {
        job_id: Some(JobID::new()),
        ..ephemeral()
    };
    let error = StandaloneApplicationClusterEntryPoint::start_with_job_graph(config, job.clone())
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), ErrorCode::Config);
    job.vertices
        .push(graph(OperatorID::new()).vertices.remove(0));
    let error = StandaloneApplicationClusterEntryPoint::start_with_job_graph(ephemeral(), job)
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), ErrorCode::Config);
}

#[tokio::test]
async fn application_exposes_bound_graph_and_shuts_down_after_native_cancel() -> Result<()> {
    let graph = graph(OperatorID::new());
    let id = graph.job_id;
    let vertex = graph.vertices[0].id;
    let mut app =
        StandaloneApplicationClusterEntryPoint::start_with_job_graph(ephemeral(), graph).await?;
    assert!(app.health_probe().await && app.readiness_probe().await);
    assert_eq!(app.job_id(), id);
    let list: JobList = request(app.rest_addr(), "GET", "/jobs", 200).await?;
    assert_eq!(list.jobs.len(), 1);
    let job = &list.jobs[0];
    assert_eq!(
        (job.job_id, job.name.as_str(), job.status),
        (id, "bound counter", JobStatus::Running)
    );
    let details: JobDetailsInfo =
        request(app.rest_addr(), "GET", &format!("/jobs/{id}"), 200).await?;
    assert_eq!(details.vertices[0].id, vertex);
    assert_eq!(details.vertices[0].parallelism, 2);
    assert_eq!(details.vertices[0].name, "source");
    assert_eq!(app.client().cluster_overview().await?.slots_available, 0);
    app.client().cancel_job(id).await?;
    let report = timeout(LIMIT, app.wait_for_job()).await.unwrap()?;
    assert_eq!(report.status, JobStatus::Canceled);
    assert_eq!(report.latest_savepoint, None);
    assert_eq!(
        timeout(LIMIT, app.wait_for_termination()).await.unwrap()?,
        ApplicationStatus::Canceled
    );
    assert_eq!(app.job_status().await?, JobStatus::Canceled);
    assert!(!app.readiness_probe().await);
    assert!(TcpStream::connect(app.rest_addr()).await.is_err());
    assert!(TcpStream::connect(app.rpc_addr()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn rest_cancel_keeps_cluster_up_when_configured() -> Result<()> {
    let config = EntryPointConfig {
        shutdown_on_job_finish: false,
        parallelism: 2,
        ..ephemeral()
    };
    let mut app = StandaloneApplicationClusterEntryPoint::start(config).await?;
    let path = format!("/jobs/{}?mode=cancel", app.job_id());
    let _: serde_json::Value = request(app.rest_addr(), "PATCH", &path, 202).await?;
    assert_eq!(
        timeout(LIMIT, app.wait_for_job()).await.unwrap()?.status,
        JobStatus::Canceled
    );
    assert!(app.health_probe().await);
    assert!(!app.readiness_probe().await);
    let overview: ClusterOverview = request(app.rest_addr(), "GET", "/overview", 200).await?;
    assert_eq!(
        (
            overview.jobs_cancelled,
            overview.jobs_finished,
            overview.slots_available
        ),
        (1, 0, 2)
    );
    assert_eq!(app.shutdown().await?, ApplicationStatus::Canceled);
    Ok(())
}

#[tokio::test]
async fn explicit_stop_and_natural_completion_have_distinct_statuses() -> Result<()> {
    let mut app = StandaloneJobClusterEntryPoint::start(ephemeral()).await?;
    assert_eq!(
        timeout(LIMIT, app.shutdown()).await.unwrap()?,
        ApplicationStatus::Canceled
    );
    assert_eq!(app.wait_for_job().await?.status, JobStatus::Canceled);

    let config = EntryPointConfig {
        target_count: 10,
        step_delay_ms: 0,
        ..ephemeral()
    };
    let mut app = StandaloneJobClusterEntryPoint::start(config).await?;
    assert_eq!(
        timeout(LIMIT, app.wait_for_termination()).await.unwrap()?,
        ApplicationStatus::Succeeded
    );
    assert_eq!(app.wait_for_job().await?.outputs[&0], 55);
    assert_eq!(app.job_status().await?, JobStatus::Finished);
    assert!(!app.health_probe().await);
    Ok(())
}

#[tokio::test]
async fn generated_graph_resumes_counter_position_under_a_new_job_id() -> Result<()> {
    let dir = TempDir::new()?;
    // Each task executes its first step immediately and then sleeps for a
    // minute. Only a restored second step can finish within the test timeout.
    let mut config = EntryPointConfig {
        target_count: 2,
        step_delay_ms: 60_000,
        parallelism: 2,
        ..ephemeral()
    };
    let mut first = StandaloneApplicationClusterEntryPoint::start(config.clone()).await?;
    let id = first.job_id();
    let saved = first
        .client()
        .trigger_savepoint(id, Some(dir.0.clone()))
        .await?;
    first.shutdown().await?;
    config.restore_savepoint_path = Some(saved.external_pointer.into());
    let mut resumed = StandaloneApplicationClusterEntryPoint::start(config).await?;
    assert_ne!(resumed.job_id(), id);
    let report = timeout(LIMIT, resumed.wait_for_job()).await.unwrap()?;
    assert_eq!(report.outputs, [(0, 3), (1, 3)].into());
    assert_eq!(report.restored_from_checkpoint, Some(saved.checkpoint_id));
    assert_eq!(
        resumed.wait_for_termination().await?,
        ApplicationStatus::Succeeded
    );
    Ok(())
}

#[tokio::test]
async fn restore_matches_operator_ids_and_only_skips_unclaimed_state() -> Result<()> {
    let dir = TempDir::new()?;
    let operator = OperatorID::new();
    let mut original =
        StandaloneApplicationClusterEntryPoint::start_with_job_graph(ephemeral(), graph(operator))
            .await?;
    let saved = original
        .client()
        .trigger_savepoint(original.job_id(), Some(dir.0.clone()))
        .await?;
    original.shutdown().await?;

    let mut config = EntryPointConfig {
        restore_savepoint_path: Some(saved.external_pointer.clone().into()),
        ..ephemeral()
    };
    let mut restored = StandaloneApplicationClusterEntryPoint::start_with_job_graph(
        config.clone(),
        graph(operator),
    )
    .await?;
    let report = restored
        .client()
        .query_job_status(restored.job_id())
        .await?;
    assert_eq!(report.restored_from_checkpoint, Some(saved.checkpoint_id));
    assert!(report.completed_checkpoints.is_empty());
    assert_eq!(
        restored
            .client()
            .trigger_checkpoint(restored.job_id())
            .await?,
        saved.checkpoint_id + 1
    );
    restored.shutdown().await?;

    let changed = graph(OperatorID::new());
    let error = StandaloneApplicationClusterEntryPoint::start_with_job_graph(
        config.clone(),
        changed.clone(),
    )
    .await
    .err()
    .unwrap();
    assert_eq!(error.code(), ErrorCode::Checkpoint);
    config.allow_non_restored_state = true;
    let mut fresh =
        StandaloneApplicationClusterEntryPoint::start_with_job_graph(config.clone(), changed)
            .await?;
    assert_eq!(
        fresh
            .client()
            .query_job_status(fresh.job_id())
            .await?
            .restored_from_checkpoint,
        None
    );
    fresh.shutdown().await?;

    let mut incompatible = graph(operator);
    incompatible.vertices[0].parallelism = 1;
    assert!(
        StandaloneApplicationClusterEntryPoint::start_with_job_graph(config.clone(), incompatible)
            .await
            .is_err()
    );
    assert!(PathBuf::from(&saved.external_pointer)
        .join("_metadata")
        .is_file());
    config.restore_savepoint_path = Some(dir.0.join("missing"));
    assert!(StandaloneApplicationClusterEntryPoint::start(config)
        .await
        .is_err());
    Ok(())
}

fn custom_job() -> serde_json::Value {
    serde_json::json!({
        "schema_version":1, "job_name":"分支图", "job_id":JobID::new(),
        "vertices":[
            {"id":"output","name":"output","operator":"sum"},
            {"id":"in","name":"source","parallelism":2},
            {"id":"count","name":"count","operator":"count"},
            {"id":"total","name":"total","operator":"sum"}
        ],
        "edges":[
            {"source":"in","target":"count"},
            {"source":"in","target":"total","result_type":"BLOCKING"},
            {"source":"count","target":"output"},
            {"source":"total","target":"output"}
        ]
    })
}

#[tokio::test]
async fn application_file_and_inline_graph_execute_branches_and_preserve_identity() -> Result<()> {
    let dir = TempDir::new()?;
    let file = dir.0.join("job.json");
    let config = dir.0.join("flink.toml");
    let mut json = custom_job();
    json["target_count"] = 3.into();
    json["step_delay_ms"] = 0.into();
    fs::write(&file, json.to_string())?;
    fs::write(
        &config,
        format!("application.job-graph-file = {:?}\n", file),
    )?;
    let path = file.to_str().unwrap();
    let toml = config.to_str().unwrap();
    let text = json.to_string();
    for (env, args) in [
        (vec![], vec!["--config", toml]),
        (vec![("FLINK_JOB_GRAPH_FILE", path)], vec![]),
        (
            vec![("FLINK_JOB_GRAPH_JSON", "broken")],
            vec!["--job-graph", path],
        ),
        (
            vec![("FLINK_JOB_GRAPH_FILE", "missing")],
            vec!["--job-graph-json", &text],
        ),
    ] {
        let args = args.into_iter().chain([
            "--rpc-port=0",
            "--rest-port=0",
            "--shutdown-on-job-finish=false",
        ]);
        let settings = StandaloneApplicationClusterConfiguration::from_sources(env, args)?;
        assert_eq!(
            settings.entry_point.execution_mode,
            ExecutionMode::Application
        );
        let mut app =
            StandaloneApplicationClusterEntryPoint::start_with_configuration(settings).await?;
        assert_eq!(app.job_id().to_string(), json["job_id"]);
        let report = timeout(LIMIT, app.wait_for_job()).await.unwrap()?;
        // Per-worker partials are 6 and 6. The two branches yield 2 and 12.
        assert_eq!(report.outputs, [(0, 14)].into());
        let details: JobDetailsInfo = request(
            app.rest_addr(),
            "GET",
            &format!("/v1/jobs/{}", app.job_id()),
            200,
        )
        .await?;
        assert_eq!(details.vertices.len(), 4);
        assert_eq!(details.vertices[1].parallelism, 2);
        assert_eq!(details.name, "分支图");
        assert_eq!(app.shutdown().await?, ApplicationStatus::Succeeded);
    }
    fs::write(&file, "broken")?;
    assert!(
        StandaloneApplicationClusterEntryPoint::start_with_job_graph_file(ephemeral(), file)
            .await
            .is_err()
    );
    assert!(StandaloneApplicationClusterConfiguration::from_sources(
        NO_ENV,
        ["--job-graph", "a", "--job-graph-json", "{}"]
    )
    .is_err());
    Ok(())
}

async fn post(
    address: SocketAddr,
    path: &str,
    json: &serde_json::Value,
    expected: u16,
) -> Result<serde_json::Value> {
    let body = json.to_string();
    timeout(LIMIT, async {
        let mut stream = TcpStream::connect(address).await?;
        let headers = format!(
            "POST {path} HTTP/1.1\r\nHost: {address}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n",
            body.len()
        );
        stream.write_all(headers.as_bytes()).await?;
        stream.write_all(body.as_bytes()).await?;
        let (status, bytes) = read_response(&mut stream, 64 * 1024).await?;
        assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
        Ok(serde_json::from_slice(&bytes).unwrap())
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn session_rest_submits_saves_cancels_and_restores_custom_graph() -> Result<()> {
    let dir = TempDir::new()?;
    let config = EntryPointConfig {
        task_slots: Some(2),
        ..ephemeral()
    };
    let mut session = StandaloneSessionClusterEntryPoint::start(config).await?;
    let address = session.rest_addr();
    let mut job = custom_job();
    job["step_delay_ms"] = 60_000.into();
    job["target_count"] = 2.into();
    let response = post(address, "/v1/jobs", &job, 202).await?;
    assert_eq!(response["job_id"], job["job_id"]);
    assert_eq!(response["status"], "RUNNING");
    let jobs: JobList = request(address, "GET", "/jobs", 200).await?;
    assert_eq!(jobs.jobs.len(), 1);
    let id = jobs.jobs[0].job_id;
    assert_eq!(id.to_string(), job["job_id"]);
    let path = format!("/v1/jobs/{id}");
    let details: JobDetailsInfo = request(address, "GET", &path, 200).await?;
    assert_eq!(details.vertices.len(), 4);
    assert_eq!(details.state, JobStatus::Running);
    let saved = post(
        address,
        &format!("{path}/savepoints"),
        &serde_json::json!({"target-directory":dir.0}),
        200,
    )
    .await?;
    assert!(PathBuf::from(saved["location"].as_str().unwrap())
        .join("_metadata")
        .is_file());
    let _: serde_json::Value =
        request(address, "PATCH", &format!("{path}?mode=cancel"), 202).await?;
    let details: JobDetailsInfo = request(address, "GET", &path, 200).await?;
    assert_eq!(details.state, JobStatus::Canceled);
    assert_eq!(
        session.client().cluster_overview().await?.slots_available,
        2
    );
    let next = JobID::new();
    job["job_id"] = next.to_string().into();
    job["restore_savepoint_path"] = saved["location"].clone();
    post(address, "/v1/jobs", &job, 202).await?;
    timeout(LIMIT, async {
        loop {
            let report = session.client().query_job_status(next).await?;
            assert_eq!(
                report.restored_from_checkpoint,
                saved["checkpoint-id"].as_u64()
            );
            if report.status == JobStatus::Finished {
                return Ok::<_, RhError>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()?;
    let stats: flink_runtime_web::CheckpointingStatistics =
        request(address, "GET", &format!("/jobs/{next}/checkpoints"), 200).await?;
    assert_eq!((stats.counts.restored, stats.counts.completed), (1, 0));
    assert!(stats.history.is_empty());
    session.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn bounded_sources_route_records_over_pointwise_and_broadcast_edges() -> Result<()> {
    let job = serde_json::json!({
        "schema_version":1, "job_name":"price with fee", "step_delay_ms":0,
        "vertices":[
            {"id":"prices","name":"prices","parallelism":2,"values":[3,7,4,9,1],"operator":"max"},
            {"id":"fees","name":"fees","values":[10,2,8],"operator":"min","slot_sharing_group":"fees"},
            {"id":"total","name":"total","parallelism":2}
        ],
        "edges":[
            {"source":"prices","target":"total","distribution_pattern":"POINTWISE","is_forward":true},
            {"source":"fees","target":"total","is_broadcast":true}
        ]
    });
    let mut app = StandaloneApplicationClusterEntryPoint::start_with_job_graph_json(
        ephemeral(),
        &job.to_string(),
    )
    .await?;
    let report = timeout(LIMIT, app.wait_for_job()).await.unwrap()?;
    // Maximum prices by partition are 4 and 9. Broadcast fee is 2.
    assert_eq!(report.outputs, [(0, 6), (1, 11)].into());
    assert_eq!(
        app.wait_for_termination().await?,
        ApplicationStatus::Succeeded
    );
    Ok(())
}

#[tokio::test]
async fn session_schedules_periodic_checkpoints_and_retains_savepoint_numbering() -> Result<()> {
    let mut session = StandaloneSessionClusterEntryPoint::start(EntryPointConfig {
        task_slots: Some(2),
        ..ephemeral()
    })
    .await?;
    let address = session.rest_addr();
    let mut doc = custom_job();
    doc["step_delay_ms"] = 10.into();
    doc["checkpoint"] = serde_json::json!({"enabled":true,"interval_ms":25,"timeout_ms":2000});
    let result = post(address, "/v1/jobs", &doc, 202).await?;
    let id: JobID = serde_json::from_value(result["job_id"].clone()).unwrap();
    timeout(LIMIT, async {
        loop {
            let report = session.client().query_job_status(id).await?;
            if !report.completed_checkpoints.is_empty() {
                return Ok::<_, RhError>(());
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()?;
    let dir = TempDir::new()?;
    let saved = session
        .client()
        .trigger_savepoint(id, Some(dir.0.clone()))
        .await?;
    assert!(saved.checkpoint_id > 1);
    session.client().cancel_job(id).await?;
    session.shutdown().await?;
    Ok(())
}
