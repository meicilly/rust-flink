//! Protocol tests against loopback HTTP servers and the native Flink runtime.
use flink_clients::{cli::run_cli, RestClusterClient};
use flink_cluster::{JobGraphLoader, StandaloneRpcCluster};
use flink_container::{
    ApplicationStatus, EntryPointConfig, StandaloneApplicationClusterEntryPoint,
};
use flink_core::JobID;
use flink_runtime_control::JobStatus;
use serde_json::{json, Value};
use std::{fs, path::PathBuf, time::Duration};
use tokio::time::timeout;

type TestResult = Result<(), Box<dyn std::error::Error + Send + Sync>>;
const LIMIT: Duration = Duration::from_secs(10);

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> std::io::Result<Self> {
        let path = std::env::temp_dir().join(format!("flink-m8-{}", JobID::new()));
        fs::create_dir(&path)?;
        Ok(Self(path))
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn graph(id: JobID) -> Value {
    json!({"schema_version":1,"job_id":id,"job_name":"partition extrema","step_delay_ms":0,
        "vertices":[
            {"id":"in","name":"measurements","parallelism":2,"values":[2,5,11,3]},
            {"id":"low","name":"min","operator":"min"},
            {"id":"high","name":"max","operator":"max"},
            {"id":"out","name":"combined","operator":"sum"}],
        "edges":[{"source":"in","target":"low"},{"source":"in","target":"high"},
                 {"source":"low","target":"out"},{"source":"high","target":"out"}]})
}

#[tokio::test]
async fn jobgraph_json_file_runs_custom_dag() -> TestResult {
    let dir = TempDir::new()?;
    let file = dir.0.join("jobgraph.json");
    let id = JobID::new();
    let dag = JobGraphLoader::from_json(&graph(id).to_string())?;
    JobGraphLoader::write_to_file(&file, &dag)?;
    assert_eq!(JobGraphLoader::from_file(&file)?, dag);
    let config = EntryPointConfig {
        jobmanager_rpc_port: 0,
        rest_port: 0,
        ..Default::default()
    };
    let mut app =
        StandaloneApplicationClusterEntryPoint::start_with_job_graph_file(config, file).await?;
    let report = timeout(LIMIT, app.wait_for_job()).await??;
    assert_eq!(app.job_id(), id);
    assert_eq!(report.status, JobStatus::Finished);
    // Two partition sums are 13 and 8. Combine their minimum and maximum.
    assert_eq!(report.outputs, [(0, 21)].into());
    assert_eq!(
        timeout(LIMIT, app.wait_for_termination()).await??,
        ApplicationStatus::Succeeded
    );
    Ok(())
}

#[tokio::test]
async fn rest_submits_and_executes_custom_dag() -> TestResult {
    let rpc = StandaloneRpcCluster::bind("127.0.0.1", 0, LIMIT, None, None).await?;
    rpc.start_local_worker(2).await?;
    let rest = rpc.bind_rest("127.0.0.1:0").await?;
    let client = RestClusterClient::new(rest.local_addr())?;
    let id = JobID::new();
    let submitted = client.submit_job_graph(&graph(id)).await?;
    assert_eq!(submitted.job_id, id);
    let report = timeout(LIMIT, async {
        loop {
            let report = rest.job_report(id).await?;
            if report.status.is_terminal() {
                break Ok::<_, rh_common_error::RhError>(report);
            }
            tokio::task::yield_now().await;
        }
    })
    .await??;
    assert_eq!(report.status, JobStatus::Finished);
    assert_eq!(report.outputs, [(0, 21)].into());
    let details = client.get_job_details(&id.to_string()).await?;
    assert_eq!(details.name, "partition extrema");
    assert_eq!(details.vertices.len(), 4);
    assert_eq!(details.vertices[0].parallelism, 2);
    rest.shutdown().await?;
    rpc.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn deployment_cli_validates_all_four_targets() -> TestResult {
    for target in [
        "yarn-session",
        "yarn-application",
        "kubernetes-session",
        "kubernetes-application",
    ] {
        let mut args = vec![
            target,
            "--dry-run",
            "--output",
            "json",
            "--taskmanager-slots",
            "2",
        ];
        let yarn = target.starts_with("yarn");
        args.extend(if yarn {
            ["--queue", "batch"]
        } else {
            ["--namespace", "analytics"]
        });
        if target.ends_with("application") {
            assert_ne!(run_cli(args.clone()).await.exit_code, 0);
            args.extend(["--job-graph", "job.json"]);
        } else {
            assert_ne!(
                run_cli([target, "--job-graph", "job.json", "--dry-run"])
                    .await
                    .exit_code,
                0
            );
        }
        let out = run_cli(args.clone()).await;
        assert_eq!(out.exit_code, 0, "{}", out.stderr);
        let plan: Value = serde_json::from_str(&out.stdout)?;
        assert_eq!(plan["target"], target);
        assert_eq!(plan["result"]["status"], "validated");
        assert_eq!(plan["spec"]["taskmanager_slots"], 2);
        if yarn {
            assert_eq!(plan["spec"]["queue"], "batch");
        } else {
            assert_eq!(plan["spec"]["namespace"], "analytics");
        }
        if target.ends_with("application") {
            assert_eq!(plan["spec"]["job_graph"], "job.json");
        }
        for invalid in [
            "-Dtaskmanager.numberOfTaskSlots=0",
            if yarn {
                "-Dyarn.application.queue=bad queue"
            } else {
                "-Dkubernetes.cluster-id=BAD"
            },
        ] {
            let failed = run_cli(args.iter().copied().chain([invalid])).await;
            assert_ne!(failed.exit_code, 0);
            assert!(!failed.stderr.is_empty());
        }
    }
    Ok(())
}

pub mod m8;
use flink_kubernetes::*;
use m8::k8s_mock_server::ApiServer;
use rh_common_error::{ErrorCode, RhError};
use std::sync::Arc;

async fn kube() -> Result<(ApiServer, Arc<HttpKubeClient>), Box<dyn std::error::Error + Send + Sync>>
{
    let server = ApiServer::start().await?;
    let dir = TempDir::new()?;
    let path = dir.0.join("kubeconfig");
    fs::write(&path, server.kubeconfig())?;
    let client = FlinkKubeClientFactory::from_kubeconfig(path)?;
    assert_eq!(client.namespace(), "analytics");
    Ok((server, Arc::new(client)))
}
fn options() -> KubernetesConfigOptions {
    KubernetesConfigOptions {
        namespace: "analytics".into(),
        high_availability_enabled: true,
        lease_duration_ms: 2000,
        renew_deadline_ms: 1500,
        retry_period_ms: 250,
        ..KubernetesConfigOptions::new("m8")
    }
}

#[tokio::test]
async fn kubernetes_crud_and_stale_writes_are_fenced() -> TestResult {
    let (server, client) = kube().await?;
    kube_call(client, |c| {
        let opts = options();
        let m = build_jobmanager_manifest(&opts, None)?;
        macro_rules! crud {
            ($obj:expr, $create:ident, $get:ident, $update:ident, $delete:ident, $list:ident $(, $selector:expr)?) => {{
                let first = c.$create($obj)?;
                let name = &first.metadata.name;
                assert_eq!(c.$get("", name)?.as_ref(), Some(&first));
                assert_eq!(c.$list("" $(, $selector)?)?, [first.clone()]);
                let mut edit = first.clone();
                edit.metadata.annotations.insert("rev".into(), "2".into());
                let updated = c.$update(edit)?;
                assert_ne!(updated.metadata.resource_version, first.metadata.resource_version);
                assert_eq!(c.$update(first.clone()).unwrap_err().code(), ErrorCode::Fencing);
                assert_eq!(c.$get("", name)?.as_ref(), Some(&updated));
                c.$delete("", name)?;
                assert!(c.$get("", name)?.is_none());
            }}
        }
        let owner = c.create_deployment(m.deployment.clone())?;
        let pod = build_taskmanager_pod(&opts, &owner, 1, 1, WorkerSpec::from(&opts))?;
        crud!(pod, create_pod, get_pod, update_pod, delete_pod, list_pods, &Labels::new());
        crud!(m.rest_service, create_service, get_service, update_service, delete_service, list_services);
        crud!(m.config_map, create_config_map, get_config_map, update_config_map, delete_config_map, list_config_maps, &Labels::new());
        c.delete_deployment("", &owner.metadata.name)?;
        crud!(m.deployment, create_deployment, get_deployment, update_deployment, delete_deployment, list_deployments);
        Ok(())
    }).await?;
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn pod_watch_recovers_gap_and_resumes_at_list_version() -> TestResult {
    let (server, client) = kube().await?;
    let opts = options();
    let deployment = build_jobmanager_manifest(&opts, None)?.deployment;
    let owner = kube_call(client.clone(), move |c| c.create_deployment(deployment)).await?;
    let pod = build_taskmanager_pod(&opts, &owner, 1, 1, WorkerSpec::from(&opts))?;
    let labels = Labels::from([("app".into(), "m8".into())]);
    let mut watch = client.watch_pods("", &labels, owner.metadata.resource_version.as_deref())?;
    let mut pod = create_taskmanager_pod(client.clone(), pod).await?;
    assert_eq!(
        timeout(LIMIT, watch.recv()).await?,
        Some(WatchEvent::Added(pod.clone()))
    );
    pod.status = Some(PodStatus {
        phase: PodPhase::Running,
    });
    let pod = kube_call(client.clone(), move |c| c.update_pod(pod)).await?;
    assert_eq!(
        timeout(LIMIT, watch.recv()).await?,
        Some(WatchEvent::Modified(pod.clone()))
    );
    server.expire_and_crash(&pod.metadata.name);
    let Some(WatchEvent::Modified(failed)) = timeout(LIMIT, watch.recv()).await? else {
        panic!("missing relisted failure")
    };
    assert_eq!(failed.status.as_ref().unwrap().phase, PodPhase::Failed);
    assert_eq!(failed.metadata.resource_version.as_deref(), Some("4"));
    assert_eq!(failed.metadata.uid, pod.metadata.uid);
    server.delete_pod(&pod.metadata.name);
    let Some(WatchEvent::Deleted(deleted)) = timeout(LIMIT, watch.recv()).await? else {
        panic!("missing deletion")
    };
    assert_eq!(deleted.metadata.uid, failed.metadata.uid);
    assert_eq!(server.cursors(), (vec![1, 3, 5], vec![5]));
    watch.close();
    assert!(watch.recv().await.is_none());
    server.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn lease_renew_release_expiry_and_stale_leader() -> TestResult {
    let (server, client) = kube().await?;
    tokio::task::spawn_blocking(move || -> rh_common_error::Result<()> {
        let elector = |id| {
            KubernetesLeaderElector::new(&options(), client.clone(), id, LeaderElectionMode::Lease)
        };
        let mut a = elector("jm-a")?;
        let mut b = elector("jm-b")?;
        assert!(a.try_acquire(1000)?);
        assert!(!b.try_acquire(1100)?);
        let old = client.get_lease("", a.resource_name())?.unwrap();
        assert!(a.renew(2000)?);
        assert_eq!(
            client.update_lease(old).unwrap_err().code(),
            ErrorCode::Fencing
        );
        assert!(!b.try_acquire(3100)?);
        assert!(a.release()?);
        assert!(b.try_acquire(3101)?);
        assert!(!a.try_acquire(5100)?);
        assert!(a.try_acquire(5101)?);
        assert!(!b.release()?);
        assert!(a.has_leadership(5102)?);
        let leases = client.list_leases("")?;
        assert_eq!(leases.len(), 1);
        assert_eq!(leases[0].spec.lease_transitions, Some(2));
        assert_eq!(leases[0].spec.holder_identity.as_deref(), Some("jm-a"));
        assert!(a.release()?);
        client.delete_lease("", a.resource_name())?;
        assert!(client.get_lease("", a.resource_name())?.is_none());
        Ok(())
    })
    .await??;
    server.shutdown().await?;
    Ok(())
}

use flink_filesystems::{crypto::base64, FileSystemRegistry, WriteMode};
use flink_yarn::{
    self as yarn, ContainerExitStatus, ContainerId, YarnApplicationState, YarnClient,
    YarnNodeManagerClient, YarnWorkerEventHandler, YarnWorkerNode,
};
use m8::{
    webhdfs::{MockServer, Protocol},
    yarn_mock_server::{SubmissionTap, YarnServer, SPNEGO, TOKEN},
};
use std::{process::Command, sync::OnceLock};
use tokio::sync::mpsc;

enum WorkerEvent {
    Started(Box<YarnWorkerNode>),
    Ended(ContainerId, ContainerExitStatus),
    Fatal(RhError),
}
struct Events(mpsc::UnboundedSender<WorkerEvent>);
impl YarnWorkerEventHandler for Events {
    fn on_worker_started(&self, worker: YarnWorkerNode) {
        let _ = self.0.send(WorkerEvent::Started(Box::new(worker)));
    }
    fn on_worker_terminated(&self, id: ContainerId, status: ContainerExitStatus) {
        let _ = self.0.send(WorkerEvent::Ended(id, status));
    }
    fn on_fatal_error(&self, error: RhError) {
        let _ = self.0.send(WorkerEvent::Fatal(error));
    }
}

async fn started(rx: &mut mpsc::UnboundedReceiver<WorkerEvent>) -> YarnWorkerNode {
    match timeout(LIMIT, rx.recv())
        .await
        .expect("worker start timed out")
    {
        Some(WorkerEvent::Started(worker)) => *worker,
        Some(WorkerEvent::Fatal(e)) => panic!("{e}"),
        _ => panic!("expected worker start"),
    }
}

// Cargo does not build another package's binary targets for integration tests.
// Strip only the temporary copies to keep the WebHDFS transfers small.
fn binaries(dir: &TempDir) -> [String; 2] {
    static BUILD: OnceLock<()> = OnceLock::new();
    let target = "/tmp/flink-m8s2-it-target";
    BUILD.get_or_init(|| {
        let status = Command::new("/home/box/.cargo/bin/cargo")
            .args([
                "+1.85.1-x86_64-unknown-linux-gnu",
                "build",
                "--locked",
                "-p",
                "flink-cluster",
                "--bin",
                "flink-jobmanager",
                "--bin",
                "flink-taskmanager",
                "--target-dir",
                target,
            ])
            .status()
            .unwrap();
        assert!(status.success());
    });
    ["flink-jobmanager", "flink-taskmanager"].map(|name| {
        let path = dir.0.join(name);
        let source = format!("{target}/debug/{name}");
        if !Command::new("strip")
            .arg("-o")
            .arg(&path)
            .arg(&source)
            .status()
            .is_ok_and(|s| s.success())
        {
            fs::copy(source, &path).unwrap();
        }
        path.to_str().unwrap().into()
    })
}

fn assert_native(spec: &Value, binary: &str) {
    let command = spec["commands"]["command"].as_str().unwrap();
    assert!(
        command.contains(&format!("./{binary} --serve")),
        "{command}"
    );
    assert!(!command.contains("java") && !command.contains("org.apache.flink"));
    assert_eq!(
        spec["credentials"]["secrets"]["entry"][0]["value"],
        base64(TOKEN.as_bytes())
    );
}

// The production filesystem API is synchronous. Keep the listener runtime
// polling while the descriptor performs blocking WebHDFS round trips.
async fn yarn_lifecycle(application: bool) -> TestResult {
    tokio::task::spawn_blocking(move || {
        tokio::runtime::Handle::current().block_on(run_yarn(application))
    })
    .await?
}

async fn run_yarn(application: bool) -> TestResult {
    let tmp = TempDir::new()?;
    let [jm, tm] = binaries(&tmp);
    let hdfs = MockServer::start(Protocol::WebHdfs).await?;
    let server = YarnServer::start().await?;
    let security = yarn::YarnSecurityConfig {
        spnego_token: Some(SPNEGO.into()),
        delegation_token: Some(TOKEN.into()),
        ..Default::default()
    };
    let registry = Arc::new(FileSystemRegistry::new());
    registry.register_hdfs(security.webhdfs_config(format!("http://{}", hdfs.addr))?)?;
    let provider = Arc::new(yarn::StaticDelegationTokenProvider::new(security));
    let factory = yarn::DefaultYarnResourceManagerClientFactory::new(server.config())?
        .with_token_provider(provider.clone());
    let nm = Arc::new(
        yarn::DefaultYarnNodeManagerClientFactory::new(server.config())?
            .with_token_provider(provider)
            .create_node_manager_client(),
    );
    let client = Arc::new(SubmissionTap(
        factory.create_yarn_client(),
        Default::default(),
    ));
    let shared = "hdfs://nn/shared/lookup";
    let (remote, path) = registry.resolve(shared)?;
    remote.write_atomic(&path, b"123456789", WriteMode::NoOverwrite)?;
    let before = hdfs.requests().len();
    let graph = serde_json::to_vec(&graph(JobID::new()))?;
    let dist = yarn::NativeBinaryDistribution::from_local_paths(&jm, &tm)
        .with_artifact("lookup", yarn::YarnResourceSource::RemoteUri(shared.into()));
    let dist = if application {
        dist.with_job_graph(graph.clone())
    } else {
        dist
    };
    let options = yarn::YarnConfigOptions {
        staging_directory: Some("hdfs://nn/staging".into()),
        ..Default::default()
    };
    let descriptor =
        yarn::YarnClusterDescriptor::new(options.clone(), client.clone(), registry.clone())?
            .with_native_binary_distribution(dist)
            .with_tokens(yarn::DelegationTokens(TOKEN.as_bytes().to_vec()));
    let cluster = if application {
        descriptor
            .deploy_application_cluster(Default::default())
            .await?
    } else {
        descriptor.deploy_session_cluster().await?
    };
    let id = cluster.application_id;
    assert_eq!(
        cluster.get_application_report().await?.state,
        YarnApplicationState::Accepted
    );
    let submission = client.1.lock().unwrap().take().unwrap();
    let am = &submission.am_container;
    let resources = &am.local_resources;
    assert_eq!(resources.len(), if application { 5 } else { 4 });
    assert_eq!(
        am.environment
            .get("FLINK_JOB_GRAPH_FILE")
            .map(String::as_str),
        application.then_some("jobgraph")
    );
    assert_eq!(resources.contains_key("jobgraph"), application);
    assert_eq!(resources["lookup"].remote_path, shared);
    assert_eq!(resources["lookup"].checksum, 0xcbf43926);
    let shipped = am.environment["_CLIENT_SHIP_FILES"]
        .split(';')
        .map(serde_json::from_str::<yarn::LocalResource>)
        .collect::<Result<Vec<_>, _>>()?;
    assert_eq!(shipped.len(), resources.len() - 1);
    for entry in shipped {
        assert_eq!(entry, resources[&entry.resource_key]);
    }
    let mut corrupt = resources["lookup"].clone();
    corrupt.checksum ^= 1;
    assert_eq!(corrupt.verify(&registry).unwrap_err().code(), ErrorCode::Io);
    let root = format!("hdfs://nn/staging/.flink/{id}");
    for r in resources.values() {
        r.verify(&registry)?;
    }
    let requests = hdfs.requests();
    for name in ["flink-jobmanager", "flink-taskmanager", "config.yaml"]
        .into_iter()
        .chain(application.then_some("jobgraph"))
    {
        let uri = format!("{root}/{name}");
        assert_eq!(resources[name].remote_path, uri);
        let (store, file) = registry.resolve(&uri)?;
        let data = store.read(&file)?;
        assert!(requests[before..].iter().any(|r| r.method == "PUT"
            && r.query.get("op").is_some_and(|s| s == "RENAME")
            && r.query.get("destination").is_some_and(|d| d == file.path())
            && !r.path.ends_with(file.path())));
        match name {
            "config.yaml" => {
                let cfg: Value = serde_json::from_slice(&data)?;
                assert_eq!(
                    cfg["execution.target"],
                    if application {
                        "yarn-application"
                    } else {
                        "yarn-session"
                    }
                );
                assert_eq!(
                    cfg["application.job-graph-file"].as_str(),
                    application.then_some("jobgraph")
                );
                assert!(!cfg.to_string().contains(TOKEN));
            }
            "jobgraph" => assert_eq!(data, graph),
            _ => assert!(data == fs::read(tmp.0.join(name))?),
        }
    }
    let driver = yarn::YarnResourceManagerDriver::with_clients(
        Arc::new(factory.create_amrm_client()),
        nm.clone(),
        options.clone(),
        &submission,
    )?;
    let (tx, mut rx) = mpsc::unbounded_channel();
    let handle: yarn::YarnDriverHandle = yarn::YarnHeartbeatLoop::new(driver)
        .with_event_handler(Arc::new(Events(tx)))
        .start("http://jm:8081")
        .await?;
    assert_eq!(
        client.list_applications().await?[0].state,
        YarnApplicationState::Running
    );
    let request = handle.request_resource(options.task_manager).await?;
    let first = started(&mut rx).await.container;
    assert_eq!(first.request_id, request);
    server.state.lock().unwrap().crash(first.id);
    handle.wake_up();
    assert!(
        matches!(timeout(LIMIT,rx.recv()).await?,Some(WorkerEvent::Ended(id,ContainerExitStatus::Failed(137))) if id==first.id)
    );
    handle.wake_up();
    let replacement = started(&mut rx).await.container;
    assert_ne!(replacement.id, first.id);
    assert_ne!(replacement.request_id, request);
    assert_eq!(replacement.resource, options.task_manager);
    nm.stop_container(replacement.id, &replacement.node_id)
        .await?;
    handle.release_resource(replacement.id).await?;
    assert!(
        matches!(timeout(LIMIT,rx.recv()).await?,Some(WorkerEvent::Ended(id,ContainerExitStatus::Released)) if id==replacement.id)
    );
    if application {
        handle
            .shutdown(YarnApplicationState::Finished, "done")
            .await?;
        assert_eq!(
            cluster.get_application_report().await?.state,
            YarnApplicationState::Finished
        );
        yarn::YarnApplicationFileUploader::cleanup_application(
            &registry,
            &options.staging_root(),
            id,
        )?;
    } else {
        handle
            .shutdown(YarnApplicationState::Killed, "session stopped")
            .await?;
        cluster.kill().await?;
        assert_eq!(
            cluster.get_application_report().await?.state,
            YarnApplicationState::Killed
        );
    }
    let (store, dir) = registry.resolve(&root)?;
    assert!(!store.exists(&dir)?);
    assert_eq!(remote.read(&path)?, b"123456789");
    for r in &hdfs.requests()[before..] {
        assert_eq!(r.query["delegation"], TOKEN);
        assert_eq!(r.headers["authorization"], "Negotiate bTg=");
        if r.path.ends_with("/shared/lookup") {
            assert_eq!(r.method, "GET");
        }
    }
    {
        let s = server.state.lock().unwrap();
        assert!(s.auth.iter().all(|(_, ok)| *ok));
        assert_eq!(
            s.auth
                .iter()
                .filter(|(p, _)| p.ends_with("/scheduler"))
                .count(),
            2
        );
        assert_eq!(
            s.auth
                .iter()
                .filter(|(p, _)| p.ends_with("/request"))
                .count(),
            2
        );
        assert_eq!(s.starts.len(), 2);
        assert_eq!(s.starts[0]["containerId"], first.id.to_string());
        assert_eq!(s.starts[1]["containerId"], replacement.id.to_string());
        assert_eq!(
            s.auth.iter().filter(|(p, _)| p.ends_with("/state")).count(),
            usize::from(!application)
        );
        assert_eq!(
            s.auth
                .iter()
                .filter(|(p, _)| p.ends_with("/unregister"))
                .count(),
            1
        );
        let spec = &s.submission["am-container-spec"];
        assert_native(spec, "flink-jobmanager");
        for start in &s.starts {
            assert_native(&start["launchContext"], "flink-taskmanager");
            assert_eq!(
                start["launchContext"]["local-resources"],
                spec["local-resources"]
            );
        }
        assert_eq!(s.released, [replacement.id.to_string()]);
        assert_eq!(s.stopped, s.released);
    }
    server.shutdown().await?;
    hdfs.shutdown().await?;
    Ok(())
}

#[tokio::test]
async fn yarn_session_native_lifecycle() -> TestResult {
    yarn_lifecycle(false).await
}
#[tokio::test]
async fn yarn_application_native_lifecycle() -> TestResult {
    yarn_lifecycle(true).await
}
