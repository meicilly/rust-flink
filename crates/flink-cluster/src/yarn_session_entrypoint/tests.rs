use super::*;
use flink_core::ResourceID;
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{ClusterLeaders, DistributedTaskExecutor, JobStatus};
use flink_runtime_web::http::read_response;
use flink_yarn::{
    ApplicationId, ContainerLaunchContext, MockAMRMClient, MockYarnClient,
    NativeBinaryDistribution, YarnClient, YarnClusterDescriptor, YarnConfigOptions,
};
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::PathBuf, sync::Mutex};
use tokio::{io::AsyncWriteExt, net::TcpStream, time::timeout};

struct TempFile(PathBuf);
impl TempFile {
    fn new(content: &str) -> Result<Self> {
        let path = std::env::temp_dir().join(format!("yarn-{}", JobID::new()));
        fs::write(&path, content)?;
        Ok(Self(path))
    }

    fn path(&self) -> &str {
        self.0.to_str().unwrap()
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

const ID: ApplicationId = ApplicationId::new(123, 1);

#[test]
fn cli_env_and_localized_config_precedence_and_validation() -> Result<()> {
    let file = TempFile::new(
        r#"
        yarn.application.id = "application_342_4"
        yarn.resourcemanager.address = "rm:8000"
        taskmanager.numberOfTaskSlots = 4
        yarn.heartbeat.interval = "120ms"
        execution.step-delay-ms = 27
    "#,
    )?;
    let config = YarnAmEntrypointConfig::from_sources(
        [
            ("FLINK_YARN_APP_ID", "application_123_1"),
            ("FLINK_YARN_DELEGATION_TOKEN", "token-example"),
            ("FLINK_YARN_REST_BIND", "127.0.0.1:9"),
            ("FLINK_YARN_RM_ENDPOINTS", "rm-a:8001,http://rm-b:8002"),
            ("FLINK_YARN_TM_BINARY", "/opt/flink/flink-taskmanager"),
        ],
        [
            "--config",
            file.path(),
            "--rest-bind=127.0.0.1:0",
            "--mode",
            "session",
        ],
    )?;
    config.validate()?;
    assert_eq!(config.options.application_id, Some(ID));
    assert_eq!(
        config.options.heartbeat_interval,
        Duration::from_millis(120)
    );
    assert_eq!(config.options.slots_per_task_manager, 4);
    assert_eq!(config.step_delay_ms, 27);
    assert_eq!(config.rest_bind.port(), 0);
    assert_eq!(
        config.transport.rm_endpoints,
        ["http://rm-a:8001", "http://rm-b:8002"]
    );
    assert_eq!(
        config.options.task_manager_binary.as_deref(),
        Some("/opt/flink/flink-taskmanager")
    );
    assert!(!format!("{config:?}").contains("token-example"));
    for args in [
        vec!["--mode", "unknown"],
        vec!["--config"],
        vec!["--rm-endpoint", "https://host"],
        vec!["--mode", "application", "--dry-run"],
        vec!["--app-id", "bogus"],
        vec!["--mode", "session", "--job-graph", "graph"],
        vec!["--mode", "session"],
    ] {
        assert!(
            YarnAmEntrypointConfig::from_sources([] as [(&str, &str); 0], args)
                .and_then(|c| c.validate())
                .is_err()
        );
    }
    Ok(())
}

// The mock accepts launch records but does not spawn processes. Mirror a
// localized TM by discovering the real leaders and registering over TCP.
struct LoopbackNm {
    amrm: MockAMRMClient,
    services: Mutex<BTreeMap<ContainerId, Arc<TcpRpcService>>>,
    stops: Mutex<Vec<ContainerId>>,
}

impl LoopbackNm {
    async fn disconnect(&self, id: ContainerId) -> Result<()> {
        let rpc = self.services.lock().unwrap().remove(&id).unwrap();
        rpc.close().await
    }
}

impl YarnNodeManagerClient for LoopbackNm {
    fn start_container<'s, 'c, 'a>(
        &'s self,
        container: &'c Container,
        context: ContainerLaunchContext,
    ) -> workers::NodeCall<'a>
    where
        's: 'a,
        'c: 'a,
        Self: 'a,
    {
        Box::pin(async move {
            let env = &context.environment;
            let command = &context.commands[0];
            assert!(command.starts_with("./flink-taskmanager --serve"));
            assert!(!command.contains("java") && !command.contains("org.apache.flink"));
            assert_eq!(
                env["FLINK_TASKMANAGER_RESOURCE_ID"],
                container.id.to_string()
            );
            let socket = SocketAddr::new(
                env["FLINK_JOBMANAGER_RPC_ADDRESS"].parse().unwrap(),
                env["FLINK_JOBMANAGER_RPC_PORT"].parse().unwrap(),
            );
            let slots = env["FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS"]
                .parse()
                .unwrap();
            self.amrm.start_container(container, context).await?;
            let rpc = Arc::new(TcpRpcService::bind("127.0.0.1", 0).await?);
            let leaders = ClusterLeaders::discover(&rpc, socket).await?;
            DistributedTaskExecutor::start(
                rpc.clone(),
                ResourceID::new(container.id.to_string()),
                slots,
                &leaders,
                Duration::from_millis(25),
            )
            .await?;
            self.services.lock().unwrap().insert(container.id, rpc);
            Ok(())
        })
    }

    fn stop_container<'s, 'n, 'a>(&'s self, id: ContainerId, node: &'n str) -> workers::NodeCall<'a>
    where
        's: 'a,
        'n: 'a,
        Self: 'a,
    {
        Box::pin(async move {
            self.amrm.stop_container(id, node).await?;
            self.stops.lock().unwrap().push(id);
            self.disconnect(id).await
        })
    }
}

async fn fixture(
    graph: Option<&TempFile>,
    failures: u32,
) -> Result<(
    YarnSessionClusterEntrypoint,
    Arc<MockYarnClient>,
    Arc<LoopbackNm>,
)> {
    let rm = Arc::new(MockYarnClient::with_timestamp(123));
    let options = YarnConfigOptions {
        staging_directory: Some("mem://test/home".into()),
        ..Default::default()
    };
    let descriptor = YarnClusterDescriptor::new(options, rm.clone(), Default::default())?
        .with_native_binary_distribution(NativeBinaryDistribution::from_bytes(b"am", b"tm"));
    if graph.is_some() {
        descriptor
            .deploy_application_cluster(Default::default())
            .await?;
    } else {
        descriptor.deploy_session_cluster().await?;
    }
    let submission = rm.submission_context(ID)?;
    let mut env = submission.am_container.environment;
    env.remove("FLINK_CONFIG_FILE");
    let mut args = vec!["--serve", "--rest-bind", "127.0.0.1:0"];
    if let Some(file) = graph {
        args.extend(["--mode", "application", "--job-graph", file.path()]);
    }
    let mut config = YarnAmEntrypointConfig::from_sources(env, args)?;
    config.heartbeat_timeout = Duration::from_millis(500);
    config.worker_timeout = Duration::from_secs(2);
    config.options.max_failed_containers = failures;
    config.options.heartbeat_interval = Duration::from_millis(50);
    config.options.container_request_heartbeat_interval = Duration::from_millis(10);
    assert!(config.local_resources.contains_key("flink-taskmanager"));
    let amrm = rm.amrm_client();
    let nm = Arc::new(LoopbackNm {
        amrm: amrm.clone(),
        services: Mutex::default(),
        stops: Mutex::default(),
    });
    let am = YarnSessionClusterEntrypoint::start_with_clients(config, Arc::new(amrm), nm.clone())
        .await?;
    Ok((am, rm, nm))
}

async fn http(
    addr: SocketAddr,
    method: &str,
    path: &str,
    body: &str,
    expected: u16,
) -> Result<Value> {
    let mut socket = TcpStream::connect(addr).await?;
    socket.write_all(format!("{method} {path} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await?;
    let (status, bytes) = timeout(
        Duration::from_secs(5),
        read_response(&mut socket, 1024 * 1024),
    )
    .await
    .unwrap()?;
    assert_eq!(status, expected, "{}", String::from_utf8_lossy(&bytes));
    Ok(serde_json::from_slice(&bytes).unwrap())
}

async fn eventually(test: impl Fn() -> bool) {
    timeout(Duration::from_secs(5), async {
        while !test() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("worker event timed out");
}

fn graph(id: JobID) -> Value {
    json!({
        "schema_version":1,"job_id":id,"job_name":"totals",
        "vertices":[{"id":"a","name":"input","parallelism":2,"values":[1,2,3,4,5]},
                    {"id":"b","name":"sum"}],
        "edges":[{"source":"a","target":"b"}],"step_delay_ms":5
    })
}

#[tokio::test]
async fn application_file_deploys_two_workers_and_returns_reduced_output() -> Result<()> {
    let id = JobID::new();
    let file = TempFile::new(&graph(id).to_string())?;
    let (mut am, rm, nm) = fixture(Some(&file), 3).await?;
    assert_eq!(am.job_id(), Some(id));
    let result = timeout(Duration::from_secs(5), am.wait_for_termination())
        .await
        .unwrap()?;
    assert_eq!(result, YarnApplicationState::Finished);
    let report = am.terminal_report().unwrap();
    assert_eq!(report.status, JobStatus::Finished);
    assert_eq!(report.outputs, [(0, 15)].into());
    assert_eq!(nm.stops.lock().unwrap().len(), 2);
    assert_eq!(rm.get_application_report(ID).await?.state, result);
    assert!(TcpStream::connect(am.rest_addr()).await.is_err());
    Ok(())
}

#[tokio::test]
async fn session_submits_checkpoints_cancels_releases_and_recovers_workers() -> Result<()> {
    let (mut am, rm, nm) = fixture(None, 3).await?;
    let addr = am.rest_addr();
    let report = rm.get_application_report(ID).await?;
    assert_eq!(report.state, YarnApplicationState::Running);
    assert_eq!(report.tracking_url, Some(format!("http://{addr}")));
    http(addr, "POST", "/v1/jobs", "{}", 400).await?;
    assert!(am.active_workers().is_empty());
    let job = JobID::new();
    let mut document = graph(job);
    document["step_delay_ms"] = json!(60_000);
    let submitted = http(addr, "POST", "/v1/jobs", &document.to_string(), 202).await?;
    assert_eq!(submitted["job_id"], job.to_string());
    assert_eq!(
        http(addr, "GET", "/overview", "", 200).await?["slots-total"],
        2
    );
    assert_eq!(
        http(addr, "GET", "/jobs", "", 200).await?["jobs"][0]["status"],
        "RUNNING"
    );
    let fail = am.active_workers()[0].id;
    nm.disconnect(fail).await?;
    nm.amrm.complete_container(fail, 42, "worker crash")?;
    am.wake_up();
    eventually(|| {
        am.active_workers().len() == 2 && am.active_workers().iter().all(|w| w.id != fail)
    })
    .await;
    timeout(Duration::from_secs(5), async {
        while am
            .client()
            .query_job_status(job)
            .await
            .unwrap()
            .failover_count
            == 0
        {
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let saved = http(addr, "POST", &format!("/jobs/{job}/savepoints"), "{}", 200).await?;
    assert_eq!(saved["status"], "COMPLETED");
    http(addr, "PATCH", &format!("/jobs/{job}?mode=cancel"), "", 202).await?;
    eventually(|| am.active_workers().is_empty()).await;
    assert_eq!(
        am.client().query_job_status(job).await?.status,
        JobStatus::Canceled
    );
    let mut restored = graph(JobID::new());
    restored["restore_savepoint_path"] = saved["location"].clone();
    let file = TempFile::new(&restored.to_string())?;
    let (mut application, _, _) = fixture(Some(&file), 3).await?;
    assert_eq!(
        timeout(Duration::from_secs(5), application.wait_for_termination())
            .await
            .unwrap()?,
        YarnApplicationState::Finished
    );
    let report = application.terminal_report().unwrap();
    assert_eq!(
        report.restored_from_checkpoint,
        saved["checkpoint-id"].as_u64()
    );
    assert_eq!(report.outputs, [(0, 15)].into());
    fs::remove_dir_all(saved["location"].as_str().unwrap())?;
    assert_eq!(nm.stops.lock().unwrap().len(), 2);
    am.request_worker().await?;
    eventually(|| am.active_workers().len() == 1).await;
    am.release_worker(am.active_workers()[0].id).await?;
    assert!(am.active_workers().is_empty());
    am.request_worker().await?;
    eventually(|| am.active_workers().len() == 1).await;
    assert!(nm.amrm.heartbeat_count(ID)? >= 4);
    assert_eq!(am.shutdown().await?, YarnApplicationState::Finished);
    assert_eq!(am.shutdown().await?, YarnApplicationState::Finished);
    assert_eq!(nm.stops.lock().unwrap().len(), 4);
    assert!(TcpStream::connect(addr).await.is_err());
    assert_eq!(
        rm.get_application_report(ID).await?.state,
        YarnApplicationState::Finished
    );
    Ok(())
}

#[tokio::test]
async fn timed_out_admission_withdraws_demand_and_stops_partial_grants() -> Result<()> {
    let (mut am, rm, nm) = fixture(None, 3).await?;
    // The queue can fit the AM and just one of the two requested workers.
    rm.set_queue_capacity("default", flink_yarn::ResourceSpec::new(4096, 2))?;
    let response = http(
        am.rest_addr(),
        "POST",
        "/v1/jobs",
        &graph(JobID::new()).to_string(),
        503,
    )
    .await?;
    assert!(response["errors"][0]
        .as_str()
        .unwrap()
        .contains("timed out"));
    assert!(nm.amrm.pending_requests(ID)?.is_empty());
    assert!(am.active_workers().is_empty());
    assert_eq!(nm.stops.lock().unwrap().len(), 1);
    assert!(am.client().list_jobs().await?.is_empty());
    am.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn heartbeat_failure_stops_the_monitor_and_propagates_diagnostics() -> Result<()> {
    let (mut am, rm, nm) = fixture(None, 1).await?;
    am.request_worker().await?;
    eventually(|| !am.active_workers().is_empty()).await;
    let id = am.active_workers()[0].id;
    nm.disconnect(id).await?;
    nm.amrm.complete_container(id, -104, "exceeded memory")?;
    am.wake_up();
    let error = timeout(Duration::from_secs(3), am.wait_for_termination())
        .await
        .unwrap()
        .unwrap_err();
    assert!(error.message.contains("failure limit"), "{error}");
    assert_eq!(
        rm.get_application_report(ID).await?.state,
        YarnApplicationState::Failed
    );
    assert!(TcpStream::connect(am.rest_addr()).await.is_err());
    Ok(())
}
