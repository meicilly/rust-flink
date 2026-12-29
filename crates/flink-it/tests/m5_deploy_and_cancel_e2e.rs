//! M5 deployment lifecycles, native cancellation and worker recovery.
use flink_cluster::{RestServer, StandaloneRpcCluster};
use flink_container::{
    ApplicationStatus, EntryPointConfig, ExecutionMode, StandaloneApplicationClusterEntryPoint,
    StandaloneSessionClusterEntryPoint,
};
use flink_core::{JobID, ResourceID};
use flink_filesystems::FileSystemRegistry;
use flink_it::cluster_harness::ProcessClusterHarness;
use flink_kubernetes::{self as k8s, KubernetesClient};
use flink_rpc::{RpcService, TcpRpcService};
use flink_runtime_control::{
    ClusterLeaders, DistributedClusterClient, DistributedJobSpec, DistributedTaskExecutor,
    JobStatus,
};
use flink_yarn::{
    self as yarn, ContainerExitStatus, ResourceSpec, YarnApplicationState, YarnClient,
};
use rh_common_error::{ErrorCode, Result};
use serde_json::{json, Value};
use std::{fs, net::SocketAddr, path::Path, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

const HOST: &str = "127.0.0.1";
const LIMIT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn standalone_entry_points_parse_config_and_serve_lifecycle_probes() -> Result<()> {
    let temp = ProcessClusterHarness::new()?;
    let file = temp.write_config(
        "flink.toml",
        r#"
        jobmanager.rpc.port = 0
        taskmanager.numberOfTaskSlots = 1
        application.shutdown-on-job-finish = false
        job.target-count = 1000000
        "#,
    )?;
    let env = [
        ("FLINK_CONFIG_FILE", file.to_str().unwrap()),
        ("FLINK_REST_PORT", "0"),
        ("FLINK_EXECUTION_MODE", "application"),
        ("FLINK_TASK_SLOTS", "2"),
        ("FLINK_JOB_NAME", "bound counter"),
    ];
    let config = EntryPointConfig::from_sources(env, ["--execution-mode=session"])?;
    assert_eq!(config.execution_mode, ExecutionMode::Session);
    assert_eq!((config.jobmanager_rpc_port, config.rest_port), (0, 0));
    assert_eq!(config.task_slots, Some(2));
    let mut session = StandaloneSessionClusterEntryPoint::start(config).await?;
    assert_ne!(session.rpc_addr().port(), 0);
    assert_ne!(session.rest_addr().port(), 0);
    assert!(session.health_probe().await);
    assert!(session.readiness_probe().await);
    let overview = session.client().cluster_overview().await?;
    assert_eq!((overview.taskmanagers, overview.slots_available), (1, 2));
    assert_eq!(session.shutdown().await?, ApplicationStatus::Succeeded);
    assert!(!session.health_probe().await);
    assert!(!session.readiness_probe().await);
    assert!(session.client().cluster_overview().await.is_err());

    let id = JobID::from_bytes([5; 16]);
    let config = EntryPointConfig::from_sources(env, ["-p", "2", "--job-id", &id.to_string()])?;
    assert_eq!(config.execution_mode, ExecutionMode::Application);
    assert_eq!(config.parallelism, 2);
    assert!(!config.shutdown_on_job_finish);
    let mut app = StandaloneApplicationClusterEntryPoint::start(config).await?;
    assert_eq!(app.job_id(), id);
    assert_eq!(app.client().list_jobs().await?[0].name, "bound counter");
    assert_eq!(app.job_status().await?, JobStatus::Running);
    assert_eq!(app.client().cluster_overview().await?.slots_available, 0);
    assert!(app.health_probe().await);
    assert!(app.readiness_probe().await);

    // With automatic shutdown disabled the monitor stays live after the job ends.
    app.client().cancel_job(id).await?;
    let terminal = timeout(LIMIT, app.wait_for_job())
        .await
        .expect("application result")?;
    assert_eq!(terminal.status, JobStatus::Canceled);
    assert!(app.health_probe().await);
    assert!(!app.readiness_probe().await);
    assert_eq!(app.shutdown().await?, ApplicationStatus::Canceled);
    assert!(!app.health_probe().await);
    assert!(!app.readiness_probe().await);
    assert!(app.client().cluster_overview().await.is_err());
    Ok(())
}

async fn job_request(addr: SocketAddr, method: &str, id: JobID, status: &str) -> Result<Value> {
    let mut socket = TcpStream::connect(addr).await?;
    let request = format!(
        "{method} /jobs/{id} HTTP/1.1\r\nHost: {addr}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    );
    socket.write_all(request.as_bytes()).await?;
    let mut response = String::new();
    socket.read_to_string(&mut response).await?;
    let (headers, body) = response.split_once("\r\n\r\n").expect("HTTP response");
    assert_eq!(
        headers.lines().next().unwrap(),
        format!("HTTP/1.1 {status}"),
        "{body}"
    );
    Ok(serde_json::from_str(body).expect("job REST response"))
}

async fn assert_slots(
    client: &DistributedClusterClient,
    tm: &DistributedTaskExecutor,
    free: u32,
) -> Result<()> {
    let workers = client.list_task_executors().await?;
    assert_eq!(workers.len(), 1);
    assert_eq!(workers[0].rpc_address, tm.address);
    assert_eq!((workers[0].num_slots, workers[0].free_slots), (2, free));
    assert_eq!(tm.deployed_attempts().len(), (2 - free) as usize);
    Ok(())
}

async fn exercise_cancellation(
    client: &DistributedClusterClient,
    tm: &DistributedTaskExecutor,
    rest: SocketAddr,
) -> Result<()> {
    let counter = |name: &str, target_count, step_delay_ms| DistributedJobSpec {
        job_id: JobID::new(),
        name: name.into(),
        parallelism: 2,
        target_count,
        step_delay_ms,
    };
    // Each submission needs every slot on the same worker. A completed checkpoint
    // proves that both deployed counters have acknowledged their state.
    for via_rest in [false, true] {
        let id = client.submit_job(counter("cancel", 1_000_000, 1)).await?;
        assert_slots(client, tm, 0).await?;
        let checkpoint = client.trigger_checkpoint(id).await?;
        let running = client.query_job_status(id).await?;
        assert_eq!(running.status, JobStatus::Running);
        assert_eq!(running.completed_checkpoints, [checkpoint]);
        if via_rest {
            assert_eq!(
                job_request(rest, "PATCH", id, "202 Accepted").await?,
                json!({})
            );
        } else {
            client.cancel_job(id).await?;
        }
        let canceled = client.query_job_status(id).await?;
        assert_eq!(canceled.status, JobStatus::Canceled);
        assert_eq!(canceled.stop_mode, None);
        assert_eq!(canceled.latest_savepoint, None);
        assert_slots(client, tm, 2).await?;
        assert_eq!(
            job_request(rest, "GET", id, "200 OK").await?["state"],
            "CANCELED"
        );
    }
    let id = client.submit_job(counter("reuse", 10, 0)).await?;
    let finished = loop {
        let report = client.query_job_status(id).await?;
        if report.status.is_terminal() {
            break report;
        }
        assert_eq!(report.status, JobStatus::Running);
        tokio::task::yield_now().await;
    };
    assert_eq!(finished.status, JobStatus::Finished);
    assert_eq!(finished.outputs, [(0, 55), (1, 55)].into());
    assert_eq!(finished.failover_count, 0);
    assert_slots(client, tm, 2).await?;
    let overview = client.cluster_overview().await?;
    assert_eq!((overview.jobs_cancelled, overview.jobs_finished), (2, 1));
    assert_eq!((overview.slots_total, overview.slots_available), (2, 2));
    Ok(())
}

#[tokio::test]
async fn native_rpc_and_rest_cancel_release_and_reuse_taskmanager_slots() -> Result<()> {
    let cluster = StandaloneRpcCluster::bind(HOST, 0, LIMIT, None, None).await?;
    let rest = RestServer::bind((HOST, 0), cluster.client().clone()).await?;
    let rpc = Arc::new(TcpRpcService::bind(HOST, 0).await?);
    let leaders = ClusterLeaders::discover(&rpc, cluster.rpc_addr()).await?;
    let tm = DistributedTaskExecutor::start(
        rpc.clone(),
        ResourceID::new("m5-taskmanager"),
        2,
        &leaders,
        Duration::from_millis(250),
    )
    .await?;
    timeout(
        LIMIT,
        exercise_cancellation(cluster.client(), &tm, rest.local_addr()),
    )
    .await
    .expect("cancel and slot reuse timed out")?;
    rest.shutdown().await?;
    cluster.shutdown().await?;
    tm.shutdown().await?;
    rpc.close().await
}

fn check_jobmanager_manifest(info: &k8s::ClusterClientInfo, target: &str) -> Result<()> {
    let jm = &info.jm_deployment;
    let template = &jm.spec.template;
    assert_eq!(jm.kind, "Deployment");
    assert_eq!(jm.spec.replicas, 2);
    assert_eq!(template.spec.containers[0].image, "flink:m5");
    assert_eq!(template.spec.containers[0].args[1], target);
    let owner = jm.owner_reference()?;
    let [internal, rest] = info.services.as_slice() else {
        panic!("expected internal and REST services");
    };
    for service in [internal, rest] {
        assert_eq!(service.kind, "Service");
        assert_eq!(service.spec.selector, jm.spec.selector.match_labels);
        assert!(template.metadata.matches(&service.spec.selector));
        assert!(service.metadata.owner_references.contains(&owner));
    }
    assert_eq!(internal.spec.cluster_ip.as_deref(), Some("None"));
    assert!(internal
        .spec
        .ports
        .iter()
        .any(|p| p.port == k8s::JOBMANAGER_RPC_PORT));
    assert_eq!(rest.spec.ports[0].target_port, k8s::REST_PORT);
    let config = &info.configmap;
    assert_eq!(config.kind, "ConfigMap");
    assert!(config.metadata.owner_references.contains(&owner));
    assert_eq!(
        template.spec.volumes[0].config_map.name,
        config.metadata.name
    );
    let yaml = &config.spec.data[k8s::FLINK_CONFIG_FILE];
    assert!(yaml.contains(&format!("execution.target: {target}")));
    assert!(yaml.contains("high-availability.type: kubernetes"));
    assert!(yaml.contains("taskmanager.numberOfTaskSlots: 2"));
    Ok(())
}

// The driver reports lost workers once. The scheduler requests one replacement
// for each loss, with the same resource requirements as the original worker.
fn reconcile_workers(
    driver: &mut k8s::KubernetesResourceManagerDriver,
    spec: k8s::WorkerSpec,
) -> Result<Vec<(k8s::WorkerId, k8s::Pod)>> {
    driver
        .reconcile_pods()?
        .into_iter()
        .map(|lost| Ok((lost, driver.request_resource(spec)?)))
        .collect()
}

fn exercise_kubernetes_ha(
    options: &k8s::KubernetesConfigOptions,
    api: Arc<k8s::InMemoryKubernetesClient>,
) -> Result<()> {
    let mut leader = k8s::KubernetesHaConfigMapLeaderElection::new(options, api.clone(), "jm-a")?;
    let mut standby = k8s::KubernetesHaConfigMapLeaderElection::new(options, api.clone(), "jm-b")?;
    assert!(leader.try_acquire(0)?);
    assert!(!standby.try_acquire(options.lease_duration_ms - 1)?);
    let job = JobID::from_bytes([6; 16]);
    let mut store = k8s::KubernetesHaMetadataStore::new(options, api.clone())?;
    store.put_job_graph(job, "mem://ha/plan")?;
    store.put_completed_checkpoint(job, 7, "mem://ha/chk-7")?;

    let expiry = options.lease_duration_ms;
    assert!(standby.try_acquire(expiry)?);
    assert!(!leader.has_leadership(expiry)?);
    let lease = api
        .get_config_map(&options.namespace, standby.config_map_name())?
        .unwrap();
    assert_eq!(lease.metadata.annotations[k8s::LEADER_ANNOTATION], "jm-b");
    let recovered = k8s::KubernetesHaMetadataStore::new(options, api)?;
    assert_eq!(recovered.get_job_graph(job), Some("mem://ha/plan"));
    assert_eq!(
        recovered.get_completed_checkpoint(job, 7),
        Some("mem://ha/chk-7")
    );
    Ok(())
}

#[test]
fn kubernetes_deployment_scaling_pod_recovery_and_ha_teardown() -> Result<()> {
    let api = Arc::new(k8s::InMemoryKubernetesClient::new());
    let options = k8s::KubernetesConfigOptions {
        namespace: "analytics".into(),
        container_image: "flink:m5".into(),
        jobmanager_replicas: 2,
        high_availability_enabled: true,
        taskmanager_slots: 2,
        ..k8s::KubernetesConfigOptions::new("m5-counter")
    };
    let ns = &options.namespace;
    let id = &options.cluster_id;
    let descriptor = k8s::KubernetesClusterDescriptor::new(options.clone(), api.clone());
    let session = descriptor.deploy_session_cluster(Default::default())?;
    check_jobmanager_manifest(&session, "kubernetes-session")?;
    descriptor.kill_cluster(id)?;

    let app = descriptor.deploy_application_cluster(
        Default::default(),
        k8s::ApplicationConfiguration {
            main_class: "example.Counter".into(),
            args: vec!["--input".into(), "two words".into()],
        },
    )?;
    assert_eq!(descriptor.retrieve(id)?, app);
    check_jobmanager_manifest(&app, "kubernetes-application")?;
    let yaml = &app.configmap.spec.data[k8s::FLINK_CONFIG_FILE];
    assert!(yaml.contains(r#"$internal.application.main: "example.Counter""#));
    let args = yaml
        .lines()
        .find_map(|line| line.strip_prefix("$internal.application.program-args:"))
        .expect("application arguments");
    assert_eq!(
        serde_json::from_str::<Vec<String>>(args).unwrap(),
        ["--input", "two words"]
    );

    let mut driver = k8s::KubernetesResourceManagerDriver::new(options.clone(), api.clone());
    assert!(driver.initialize(false)?.is_empty());
    let spec = k8s::WorkerSpec::from(&options);
    let live = driver.request_resource(spec)?;
    let failed = driver.request_resource(spec)?;
    let retired = driver.request_resource(spec)?;
    let all = k8s::Labels::new();
    assert_eq!(api.list_pods(ns, &all)?.len(), 3);
    assert_eq!(live.kind, "Pod");
    assert_eq!(
        live.metadata.owner_references,
        [app.jm_deployment.owner_reference()?]
    );
    assert_eq!(
        live.spec.volumes[0].config_map.name,
        app.configmap.metadata.name
    );
    assert!(live.spec.containers[0]
        .args
        .iter()
        .any(|arg| arg == "-Dtaskmanager.numberOfTaskSlots=2"));
    driver.release_resource(&retired.metadata.name)?;
    assert!(api.get_pod(ns, &retired.metadata.name)?.is_none());
    assert!(reconcile_workers(&mut driver, spec)?.is_empty());
    assert_eq!(api.list_pods(ns, &all)?.len(), 2);

    api.simulate_pod_failure(ns, &failed.metadata.name)?;
    let replacements = reconcile_workers(&mut driver, spec)?;
    let [(lost, replacement)] = replacements.as_slice() else {
        panic!("expected exactly one replacement");
    };
    assert_eq!(lost, &failed.metadata.name);
    assert!(api.get_pod(ns, lost)?.is_none());
    assert_ne!(replacement.metadata.uid, failed.metadata.uid);
    assert_eq!(
        replacement.spec.containers[0].resources,
        failed.spec.containers[0].resources
    );
    assert!(reconcile_workers(&mut driver, spec)?.is_empty());
    let pods = api.list_pods(ns, &all)?;
    assert_eq!(pods.len(), 2);
    assert!(pods.contains(&live) && pods.contains(replacement));

    exercise_kubernetes_ha(&options, api.clone())?;
    assert_eq!(api.list_config_maps(ns, &all)?.len(), 3);
    driver.terminate()?;
    descriptor.kill_cluster(id)?;
    assert!(api.get_deployment(ns, id)?.is_none());
    assert!(api.list_services(ns)?.is_empty());
    assert!(api.list_pods(ns, &all)?.is_empty());
    assert!(api.list_config_maps(ns, &all)?.is_empty());
    Ok(())
}

fn check_yarn_staging(
    submission: &yarn::ApplicationSubmissionContext,
    staged: &Path,
    registry: &FileSystemRegistry,
) -> Result<()> {
    let id = submission.application_id;
    let am = &submission.am_container;
    assert!(am.commands[0].contains("YarnApplicationClusterEntryPoint"));
    assert_eq!(am.environment["_APP_ID"], id.to_string());
    let dir = flink_filesystems::Path::parse(&am.environment["_FLINK_YARN_FILES"])?;
    assert_eq!(dir.to_local()?.as_path(), staged);
    for key in ["usrlib/counter.jar", yarn::FLINK_CONF_FILENAME] {
        let resource = &am.local_resources[key];
        assert_eq!(resource.remote_path, dir.join(key)?.to_string());
        assert_eq!(resource.visibility, yarn::Visibility::Application);
        resource.verify(registry)?;
    }
    assert_eq!(fs::read(staged.join("usrlib/counter.jar"))?, b"counter job");
    let config: Value = serde_json::from_slice(&fs::read(staged.join(yarn::FLINK_CONF_FILENAME))?)
        .expect("staged Flink configuration");
    assert_eq!(config["execution.target"], "yarn-application");
    assert_eq!(config["yarn.application.id"], id.to_string());
    assert_eq!(config["pipeline.jars"], json!(["usrlib/counter.jar"]));
    assert_eq!(config["$internal.application.main"], "example.Counter");
    assert_eq!(
        config["$internal.application.program-args"],
        json!(["--input", "two words"])
    );
    assert_eq!(config[yarn::YarnConfigOptions::MAX_FAILED_CONTAINERS], 2);
    Ok(())
}

#[tokio::test]
async fn yarn_staging_scaling_and_worker_failure_limit() -> Result<()> {
    let temp = ProcessClusterHarness::new()?;
    let jar = temp.temp_dir().join("counter.jar");
    fs::write(&jar, b"counter job")?;
    let registry = Arc::new(FileSystemRegistry::new());
    let rm = Arc::new(yarn::MockYarnClient::new());
    let capacity = ResourceSpec::new(4096, 7);
    let worker = ResourceSpec::new(1024, 2);
    rm.set_queue_capacity("analytics", capacity)?;
    let options = yarn::YarnConfigOptions {
        staging_directory: Some(temp.temp_dir().display().to_string()),
        pipeline_jars: vec![jar.display().to_string()],
        queue: "analytics".into(),
        app_master: ResourceSpec::new(1024, 1),
        task_manager: worker,
        slots_per_task_manager: 2,
        max_failed_containers: 2,
        ..Default::default()
    };
    let descriptor =
        yarn::YarnClusterDescriptor::new(options.clone(), rm.clone(), registry.clone())?;
    let app = descriptor
        .deploy_application_cluster(yarn::ApplicationConfiguration {
            main_class: Some("example.Counter".into()),
            program_arguments: vec!["--input".into(), "two words".into()],
        })
        .await?;
    let id = app.application_id;
    assert_eq!(
        app.get_application_report().await?.state,
        YarnApplicationState::Accepted
    );
    let submission = rm.submission_context(id)?;
    assert_eq!(submission.application_id, id);
    assert_eq!(submission.queue, options.queue);
    assert_eq!(submission.resource, options.app_master);
    let staged = temp.temp_dir().join(".flink").join(id.to_string());
    check_yarn_staging(&submission, &staged, &registry)?;

    let amrm = Arc::new(rm.amrm_client());
    let mut driver = yarn::YarnResourceManagerDriver::new(amrm.clone(), options, &submission)?;
    driver.initialize("http://jm:8081").await?;
    assert_eq!(
        app.get_application_report().await?.state,
        YarnApplicationState::Running
    );
    for _ in 0..3 {
        driver.request_resource(worker).await?;
    }
    assert_eq!(amrm.pending_requests(id)?.len(), 3);
    let allocated = driver.heartbeat().await?.allocated_containers;
    let [live, failed, retired] = allocated.as_slice() else {
        panic!("expected three allocated TaskManagers");
    };
    assert_eq!(driver.active_containers().len(), 3);
    assert_eq!(
        rm.get_queue_info("analytics").await?.available,
        ResourceSpec::default()
    );
    let launch = amrm.launch_context(live.id)?;
    assert_eq!(
        launch.local_resources,
        submission.am_container.local_resources
    );
    assert_eq!(launch.environment["CONTAINER_ID"], live.id.to_string());
    assert!(launch.commands[0].contains("YarnTaskExecutorRunner"));
    assert!(launch.commands[0].contains("-Dtaskmanager.numberOfTaskSlots=2"));

    driver.release_resource(retired.id).await?;
    let released = driver.heartbeat().await?.completed_containers;
    assert_eq!(released[0].exit_status, ContainerExitStatus::Released);
    assert!(amrm.launch_context(retired.id).is_err());
    assert_eq!(driver.active_containers().len(), 2);
    assert!(driver.pending_requests().is_empty());
    assert_eq!(driver.failed_containers(), 0);
    assert_eq!(rm.get_queue_info("analytics").await?.available, worker);

    // A completion is delivered on one heartbeat and the retry is granted on the next.
    amrm.complete_container(failed.id, ContainerExitStatus::Failed(1), "process exited")?;
    driver.heartbeat().await?;
    assert_eq!(driver.failed_containers(), 1);
    assert!(!driver.active_containers().contains_key(&failed.id));
    let pending = amrm.pending_requests(id)?;
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].resource, worker);
    let retry = driver.heartbeat().await?.allocated_containers;
    assert_eq!(retry.len(), 1);
    let replacement = &retry[0];
    assert_eq!(replacement.request_id, pending[0].request_id);
    assert_ne!(replacement.id, failed.id);
    assert_eq!(
        amrm.launch_context(replacement.id)?.local_resources,
        submission.am_container.local_resources
    );
    assert_eq!(driver.active_containers().len(), 2);
    assert!(driver.active_containers().contains_key(&live.id));

    amrm.complete_container(
        replacement.id,
        ContainerExitStatus::OutOfMemory,
        "memory limit",
    )?;
    let error = driver.heartbeat().await.unwrap_err();
    assert_eq!(error.code(), ErrorCode::State);
    assert_eq!(driver.failed_containers(), 2);
    assert!(!driver.is_running());
    assert!(driver.active_containers().is_empty());
    assert!(driver.pending_requests().is_empty());
    assert!(amrm.pending_requests(id)?.is_empty());
    assert!(amrm.launch_context(live.id).is_err());
    let report = app.get_application_report().await?;
    assert_eq!(report.state, YarnApplicationState::Failed);
    assert!(report.diagnostics.contains("memory limit"));
    assert_eq!(rm.get_queue_info("analytics").await?.available, capacity);
    descriptor.kill_cluster(id).await?;
    assert!(!staged.try_exists()?);
    assert_eq!(fs::read(jar)?, b"counter job");
    Ok(())
}
