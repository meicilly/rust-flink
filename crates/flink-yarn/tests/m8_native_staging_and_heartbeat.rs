//! Public-API coverage of application staging, native launches and AM heartbeats.
use async_trait::async_trait;
use flink_filesystems::{
    FileSystem, FileSystemFactory, FileSystemRegistry, MemoryFileSystem, Path, WriteMode,
};
use flink_yarn::*;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    sync::mpsc,
    time::{timeout, Instant},
};

const ROOT: &str = "mem://staging/user/alice";
const HDFS: &str = "hdfs://nn:8020/user/alice";
const SHARED: &str = "hdfs://nn:8020/shared/releases/worker";
const ID: ApplicationId = ApplicationId::new(123, 7);
const LIMIT: Duration = Duration::from_secs(3);
const WORKER: ResourceSpec = ResourceSpec::new(1024, 1);
const GRAPH: &[u8] =
    br#"{"schema_version":1,"job_name":"totals","vertices":[{"id":"in","name":"input"}]}"#;

struct MockHdfs(Arc<MemoryFileSystem>);

impl FileSystemFactory for MockHdfs {
    fn create(&self, path: &Path) -> Result<Arc<dyn FileSystem>> {
        assert_eq!(path.scheme(), "hdfs");
        assert_eq!(path.authority(), Some("nn:8020"));
        Ok(self.0.clone())
    }
}

fn registry() -> Result<Arc<FileSystemRegistry>> {
    let registry = Arc::new(FileSystemRegistry::new());
    let hdfs = MemoryFileSystem::with_scheme("hdfs")?;
    registry.register_factory("hdfs", Arc::new(MockHdfs(Arc::new(hdfs))))?;
    Ok(registry)
}

fn put(registry: &FileSystemRegistry, uri: &str, bytes: &[u8]) -> Result<()> {
    let (fs, path) = registry.resolve(uri)?;
    fs.write_atomic(&path, bytes, WriteMode::NoOverwrite)
}

fn read(registry: &FileSystemRegistry, resource: &LocalResource) -> Result<Vec<u8>> {
    resource.verify(registry)?;
    let (fs, path) = registry.resolve(&resource.remote_path)?;
    fs.read(&path)
}

#[test]
fn remote_registration_verifies_metadata_and_never_stages_a_copy() -> Result<()> {
    let registry = registry()?;
    put(&registry, SHARED, b"123456789")?;
    let (remote, path) = registry.resolve(SHARED)?;
    let original = remote.stat(&path)?;
    let mut staging = StagingDirectory::new(&registry, ROOT, ID)?;
    let local = registry.get_for_uri(ROOT)?;
    let resource = staging.register_remote_resource(
        "bin/task",
        SHARED,
        Visibility::Public,
        ResourceType::File,
    )?;
    assert_eq!(resource.remote_path, SHARED);
    assert_eq!(resource.size, 9);
    assert_eq!(resource.timestamp, original.modified_time_ms);
    assert_eq!(resource.checksum, 0xcbf4_3926);
    assert_eq!(resource.visibility, Visibility::Public);
    assert_eq!(
        serde_json::to_value(&resource).unwrap()["modificationTime"],
        resource.timestamp
    );
    assert_eq!(staging.local_resources()["bin/task"], resource);
    assert!(!local.exists(&staging.application_dir().join("bin/task")?)?);
    for key in ["bin/task", "bin", "bin/task/nested", "../escape"] {
        assert!(staging
            .register_remote_resource(key, SHARED, Visibility::Public, ResourceType::File)
            .is_err());
    }
    assert!(staging
        .register_remote_resource(
            "dir",
            "hdfs://nn:8020/shared",
            Visibility::Public,
            ResourceType::File,
        )
        .is_err());
    assert_eq!(staging.local_resources().len(), 1);
    resource.verify(&registry)?;
    for stale in [
        LocalResource {
            size: 8,
            ..resource.clone()
        },
        LocalResource {
            timestamp: resource.timestamp + 1,
            ..resource.clone()
        },
        LocalResource {
            checksum: 0,
            ..resource.clone()
        },
    ] {
        assert_eq!(stale.verify(&registry).unwrap_err().code(), ErrorCode::Io);
    }
    staging.cleanup()?;
    assert_eq!(remote.stat(&path)?, original);
    assert_eq!(read(&registry, &resource)?, b"123456789");
    remote.write_atomic(&path, b"123456780", WriteMode::Overwrite)?;
    let same_metadata = LocalResource {
        timestamp: remote.stat(&path)?.modified_time_ms,
        ..resource
    };
    assert!(same_metadata.verify(&registry).is_err());
    Ok(())
}

#[test]
fn hdfs_publishes_exclusively_and_only_the_owner_can_clean_up() -> Result<()> {
    let registry = registry()?;
    let fs = registry.get_for_uri(HDFS)?;
    let mut staging = YarnApplicationFileUploader::new(&registry, HDFS, ID)?;
    let dir = staging.application_dir().clone();
    assert_eq!(dir.to_string(), format!("{HDFS}/.flink/{ID}"));
    let marker = dir.join(".flink-yarn-owner")?;
    assert_eq!(fs.read(&marker)?, ID.to_string().as_bytes());
    assert!(StagingDirectory::new(&registry, HDFS, ID).is_err());
    let source = YarnResourceSource::Bytes(b"123456789".to_vec());
    let file = staging.register_single_local_resource(
        "bin/job",
        &source,
        Visibility::Application,
        ResourceType::File,
    )?;
    let dest = dir.join("bin/job")?;
    assert_eq!(file.remote_path, dest.to_string());
    assert_eq!(file.size, 9);
    assert_eq!(file.timestamp, fs.stat(&dest)?.modified_time_ms);
    assert_eq!(file.checksum, 0xcbf4_3926);
    let existing = dir.join("conf/other")?;
    fs.write_atomic(&existing, b"existing", WriteMode::NoOverwrite)?;
    assert!(staging
        .upload_bytes(
            "conf/other",
            b"new",
            Visibility::Private,
            ResourceType::File,
        )
        .is_err());
    assert_eq!(fs.read(&existing)?, b"existing");
    assert!(!staging.local_resources().contains_key("conf/other"));
    staging.commit();

    let sibling = StagingDirectory::new(&registry, HDFS, ApplicationId::new(123, 8))?;
    fs.write_atomic(&marker, b"wrong owner", WriteMode::Overwrite)?;
    assert!(StagingDirectory::cleanup_application(&registry, HDFS, ID).is_err());
    fs.delete(&marker, false)?;
    assert!(StagingDirectory::cleanup_application(&registry, HDFS, ID).is_err());
    file.verify(&registry)?;
    fs.write_atomic(&marker, ID.to_string().as_bytes(), WriteMode::NoOverwrite)?;
    StagingDirectory::cleanup_application(&registry, HDFS, ID)?;
    StagingDirectory::cleanup_application(&registry, HDFS, ID)?;
    assert!(!fs.exists(&dir)?);
    assert!(fs.exists(sibling.application_dir())?);
    Ok(())
}

#[test]
fn file_uri_staging_and_local_binary_sources_use_destination_metadata() -> Result<()> {
    let registry = registry()?;
    let temp = std::env::temp_dir().join(format!("flink-yarn-stage-{}", std::process::id()));
    std::fs::create_dir(&temp)?;
    let root = format!("file://{}", temp.display());
    let jm = format!("{root}/jm");
    let tm = temp.join("tm").to_string_lossy().into_owned();
    put(&registry, &jm, b"job manager")?;
    put(&registry, &tm, b"task manager")?;
    let mut staging = StagingDirectory::new(&registry, &root, ID)?;
    let graph = "hdfs://nn:8020/shared/graph.json";
    put(&registry, graph, GRAPH)?;
    let distribution = NativeBinaryDistribution::from_local_paths(&jm, &tm)
        .with_job_graph_source(YarnResourceSource::RemoteUri(graph.into()));
    distribution.stage(&mut staging, b"parallelism.default: 2\n")?;
    let shared = staging.local_resources()["jobgraph"].clone();
    assert_eq!(shared.remote_path, graph);
    for (key, bytes) in [
        ("flink-jobmanager", b"job manager".as_slice()),
        ("flink-taskmanager", b"task manager"),
    ] {
        let resource = &staging.local_resources()[key];
        assert_eq!(resource.remote_path, format!("{root}/.flink/{ID}/{key}"));
        assert_eq!(read(&registry, resource)?, bytes);
        let (fs, path) = registry.resolve(&resource.remote_path)?;
        assert_eq!(resource.timestamp, fs.stat(&path)?.modified_time_ms);
    }
    staging.cleanup()?;
    assert_eq!(read(&registry, &shared)?, GRAPH);
    assert!(!temp.join(format!(".flink/{ID}")).exists());
    assert_eq!(std::fs::read(temp.join("jm"))?, b"job manager");
    assert_eq!(std::fs::read(&tm)?, b"task manager");
    std::fs::remove_dir_all(temp)?;
    Ok(())
}

fn options() -> YarnConfigOptions {
    YarnConfigOptions {
        staging_directory: Some(ROOT.into()),
        task_manager: WORKER,
        heartbeat_interval: Duration::from_secs(60),
        container_request_heartbeat_interval: Duration::from_millis(10),
        ..Default::default()
    }
}

fn assert_native(context: &ContainerLaunchContext, binary: &str) {
    assert_eq!(context.commands.len(), 1);
    let command = &context.commands[0];
    assert!(command.starts_with(&format!("./{binary} ")), "{command}");
    for token in ["java", "org.apache.flink", "-Xmx", "-D", "CLASSPATH"] {
        assert!(!command.contains(token), "{command}");
    }
    for key in [
        "JAVA_HOME",
        "CLASSPATH",
        "_FLINK_CLASSPATH",
        "_FLINK_DIST_JAR",
    ] {
        assert!(!context.environment.contains_key(key));
    }
    assert_eq!(context.environment["FLINK_CONFIG_FILE"], "config.yaml");
}

#[tokio::test]
async fn native_application_localizes_both_roles_graph_settings_and_user_files() -> Result<()> {
    let registry = registry()?;
    put(&registry, SHARED, b"pre-staged worker")?;
    let rm = Arc::new(MockYarnClient::new());
    let options = YarnConfigOptions {
        staging_directory: Some(HDFS.into()),
        java_home: Some("/unused/java".into()),
        app_master_jvm_args: vec!["-Xmx100m".into()],
        task_manager_jvm_args: vec!["-Xmx200m".into()],
        ..options()
    };
    let distribution = NativeBinaryDistribution::new(
        YarnResourceSource::Bytes(b"native manager".to_vec()),
        YarnResourceSource::RemoteUri(SHARED.into()),
    )
    .with_job_graph(GRAPH)
    .with_artifact("data/input", YarnResourceSource::Bytes(b"example".to_vec()));
    let descriptor = YarnClusterDescriptor::new(options.clone(), rm.clone(), registry.clone())?
        .with_native_binary_distribution(distribution)
        .with_flink_settings(BTreeMap::from([
            ("parallelism.default".into(), json!(4)),
            ("application.job-graph-json".into(), json!("stale")),
        ]));
    let app = descriptor
        .deploy_application_cluster(ApplicationConfiguration {
            main_class: None,
            program_arguments: vec!["--name".into(), "two words".into()],
        })
        .await?;
    let submission = rm.submission_context(app.application_id)?;
    let am = &submission.am_container;
    assert_native(am, "flink-jobmanager");
    assert!(!am.commands[0].contains("--name"));
    assert_eq!(am.environment["FLINK_JOB_GRAPH_FILE"], "jobgraph");
    let files = &am.local_resources;
    assert_eq!(files.len(), 5);
    assert_eq!(
        read(&registry, &files["flink-jobmanager"])?,
        b"native manager"
    );
    assert_eq!(files["flink-taskmanager"].remote_path, SHARED);
    assert_eq!(
        read(&registry, &files["flink-taskmanager"])?,
        b"pre-staged worker"
    );
    assert_eq!(read(&registry, &files["jobgraph"])?, GRAPH);
    assert_eq!(read(&registry, &files["data/input"])?, b"example");
    let config: Value = serde_json::from_slice(&read(&registry, &files["config.yaml"])?).unwrap();
    assert_eq!(config["execution.target"], "yarn-application");
    assert_eq!(
        config["yarn.application.id"],
        app.application_id.to_string()
    );
    assert_eq!(config["parallelism.default"], 4);
    assert_eq!(config["application.job-graph-file"], "jobgraph");
    assert!(config.get("application.job-graph-json").is_none());
    assert_eq!(
        config["$internal.application.program-args"],
        json!(["--name", "two words"])
    );
    assert!(config.get("$internal.application.main").is_none());

    let amrm = Arc::new(rm.amrm_client());
    let mut driver = YarnResourceManagerDriver::new(amrm.clone(), options, &submission)?;
    driver.initialize("http://am").await?;
    driver.request_resource(WORKER).await?;
    let worker = driver.heartbeat().await?.allocated_containers.remove(0);
    let tm = amrm.launch_context(worker.id)?;
    assert_native(&tm, "flink-taskmanager");
    assert_eq!(tm.local_resources, *files);
    driver
        .shutdown(YarnApplicationState::Finished, "done")
        .await?;
    app.kill().await?;
    assert!(files["jobgraph"].verify(&registry).is_err());
    files["flink-taskmanager"].verify(&registry)?;
    Ok(())
}

#[tokio::test]
async fn native_session_reuses_remote_binaries_and_rolls_back_collisions() -> Result<()> {
    let registry = registry()?;
    let jm = "mem://shared/manager";
    put(&registry, jm, b"shared manager")?;
    put(&registry, SHARED, b"shared worker")?;
    let rm = Arc::new(MockYarnClient::new());
    let cluster = YarnClusterDescriptor::new(options(), rm.clone(), registry.clone())?
        .with_native_binary_distribution(NativeBinaryDistribution::from_remote_uris(jm, SHARED));
    let app = cluster.deploy_session_cluster().await?;
    let am = rm.submission_context(app.application_id)?.am_container;
    assert_native(&am, "flink-jobmanager");
    assert_eq!(am.local_resources.len(), 3);
    assert!(!am.environment.contains_key("FLINK_JOB_GRAPH_FILE"));
    assert_eq!(am.local_resources["flink-jobmanager"].remote_path, jm);
    assert_eq!(am.local_resources["flink-taskmanager"].remote_path, SHARED);
    let (fs, root) = registry.resolve(ROOT)?;
    let parent = root.join(".flink")?;
    let before = fs.list_status(&parent)?;
    let collision = NativeBinaryDistribution::from_bytes(b"jm", b"tm")
        .with_artifact("config.yaml", YarnResourceSource::Bytes(vec![42]));
    let failed = cluster.with_native_binary_distribution(collision);
    assert!(failed.deploy_session_cluster().await.is_err());
    assert_eq!(fs.list_status(&parent)?, before);
    app.kill().await?;
    for key in ["flink-jobmanager", "flink-taskmanager"] {
        am.local_resources[key].verify(&registry)?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum Event {
    Started(ContainerId, u64),
    Terminated(ContainerId, ContainerExitStatus),
    Fatal(ErrorCode, String),
}

struct Events(mpsc::UnboundedSender<Event>);

impl YarnWorkerEventHandler for Events {
    fn on_worker_started(&self, worker: YarnWorkerNode) {
        self.0
            .send(Event::Started(
                worker.container.id,
                worker.container.request_id,
            ))
            .unwrap();
    }

    fn on_worker_terminated(&self, id: ContainerId, status: ContainerExitStatus) {
        self.0.send(Event::Terminated(id, status)).unwrap();
    }

    fn on_fatal_error(&self, error: RhError) {
        self.0
            .send(Event::Fatal(error.code(), error.message))
            .unwrap();
    }
}

async fn next<T>(events: &mut mpsc::UnboundedReceiver<T>) -> T {
    timeout(LIMIT, events.recv())
        .await
        .expect("event timed out")
        .expect("event stream ended")
}

async fn started(events: &mut mpsc::UnboundedReceiver<Event>, request: u64) -> ContainerId {
    let event = next(events).await;
    let Event::Started(id, actual) = event else {
        panic!("expected worker start, got {event:?}");
    };
    assert_eq!(actual, request);
    id
}

struct Fixture {
    rm: Arc<MockYarnClient>,
    am: Arc<MockAMRMClient>,
    options: YarnConfigOptions,
    submission: ApplicationSubmissionContext,
}

impl Fixture {
    async fn new(options: YarnConfigOptions) -> Result<Self> {
        let rm = Arc::new(MockYarnClient::new());
        let cluster = YarnClusterDescriptor::new(options.clone(), rm.clone(), registry()?)?
            .with_native_binary_distribution(NativeBinaryDistribution::from_bytes(b"jm", b"tm"));
        let id = cluster.deploy_session_cluster().await?.application_id;
        Ok(Self {
            am: Arc::new(rm.amrm_client()),
            submission: rm.submission_context(id)?,
            options,
            rm,
        })
    }

    fn id(&self) -> ApplicationId {
        self.submission.application_id
    }

    fn driver(&self, rm: Arc<dyn AMRMClient>) -> Result<YarnResourceManagerDriver> {
        YarnResourceManagerDriver::with_clients(
            rm,
            self.am.clone(),
            self.options.clone(),
            &self.submission,
        )
    }

    async fn start(&self) -> Result<(YarnDriverHandle, mpsc::UnboundedReceiver<Event>)> {
        let (tx, rx) = mpsc::unbounded_channel();
        let handle = YarnHeartbeatLoop::new(self.driver(self.am.clone())?)
            .with_event_handler(Arc::new(Events(tx)))
            .start("http://am:8081")
            .await?;
        Ok((handle, rx))
    }

    async fn wait_for_heartbeats(&self, count: u64) -> Result<()> {
        timeout(LIMIT, async {
            while self.am.heartbeat_count(self.id())? < count {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            Ok(())
        })
        .await
        .expect("heartbeat timed out")
    }
}

#[tokio::test]
async fn requests_and_releases_wake_idle_loop_and_pending_work_polls_faster() -> Result<()> {
    let f = Fixture::new(options()).await?;
    f.rm.set_queue_capacity("default", ResourceSpec::new(2048, 2))?;
    let (handle, mut events) = f.start().await?;
    let report = f.rm.get_application_report(f.id()).await?;
    assert_eq!(report.state, YarnApplicationState::Running);
    assert_eq!(report.tracking_url.as_deref(), Some("http://am:8081"));
    assert_eq!(f.am.heartbeat_count(f.id())?, 0);
    assert!(handle
        .request_resource(ResourceSpec::default())
        .await
        .is_err());
    let request = handle.request_resource(WORKER).await?;
    let first = started(&mut events, request).await;
    assert_native(&f.am.launch_context(first)?, "flink-taskmanager");
    assert_eq!(f.am.heartbeat_count(f.id())?, 1);

    // The AM and first worker occupy the entire queue. The second request
    // triggers an immediate poll and further polls without any commands.
    let second_request = handle.request_resource(WORKER).await?;
    f.wait_for_heartbeats(3).await?;
    assert_eq!(f.am.pending_requests(f.id())?[0].request_id, second_request);
    f.rm.set_queue_capacity("default", ResourceSpec::new(3072, 3))?;
    let second = started(&mut events, second_request).await;
    let idle = f.am.heartbeat_count(f.id())?;
    tokio::time::sleep(f.options.container_request_heartbeat_interval * 4).await;
    assert_eq!(f.am.heartbeat_count(f.id())?, idle);
    handle.release_resource(first).await?;
    f.wait_for_heartbeats(idle + 1).await?;
    assert_eq!(
        next(&mut events).await,
        Event::Terminated(first, ContainerExitStatus::Released)
    );
    assert!(handle.release_resource(first).await.is_err());
    assert!(f.am.launch_context(first).is_err());
    assert!(f.am.launch_context(second).is_ok());
    assert!(handle
        .shutdown(YarnApplicationState::Running, "")
        .await
        .is_err());
    timeout(
        LIMIT,
        handle.shutdown(YarnApplicationState::Finished, "drained"),
    )
    .await
    .expect("shutdown timed out")?;
    assert!(handle.request_resource(WORKER).await.is_err());
    assert!(events.recv().await.is_none(), "duplicate release callback");
    let report = f.rm.get_application_report(f.id()).await?;
    assert_eq!(report.state, YarnApplicationState::Finished);
    assert_eq!(report.diagnostics, "drained");
    assert_eq!(
        f.rm.get_queue_info("default").await?.available,
        ResourceSpec::new(3072, 3)
    );
    Ok(())
}

#[tokio::test]
async fn termination_precedes_replacement_and_the_final_fatal_event() -> Result<()> {
    let f = Fixture::new(YarnConfigOptions {
        max_failed_containers: 2,
        heartbeat_interval: Duration::from_millis(25),
        ..options()
    })
    .await?;
    let (handle, mut events) = f.start().await?;
    let request = handle.request_resource(WORKER).await?;
    let first = started(&mut events, request).await;
    f.am.complete_container(first, 13, "worker crash")?;
    assert_eq!(
        next(&mut events).await,
        Event::Terminated(first, ContainerExitStatus::Failed(13))
    );
    let replacement = started(&mut events, request + 1).await;
    assert_ne!(first, replacement);
    f.am.complete_container(replacement, -104, "physical memory exceeded")?;
    assert_eq!(
        next(&mut events).await,
        Event::Terminated(replacement, ContainerExitStatus::OutOfMemory)
    );
    let Event::Fatal(ErrorCode::State, reason) = next(&mut events).await else {
        panic!("expected a fatal worker budget event");
    };
    assert!(reason.contains("worker failure limit reached (2)"));
    assert!(reason.contains("physical memory exceeded"));
    let error = handle
        .shutdown(YarnApplicationState::Finished, "late")
        .await
        .unwrap_err();
    assert_eq!(error.message, reason);
    assert!(events.recv().await.is_none());
    let report = f.rm.get_application_report(f.id()).await?;
    assert_eq!(report.state, YarnApplicationState::Failed);
    assert_eq!(report.diagnostics, reason);
    Ok(())
}

#[tokio::test]
async fn shutdown_drains_commands_accepted_by_other_handles_before_closing() -> Result<()> {
    let f = Fixture::new(options()).await?;
    assert!(YarnHeartbeatLoop::new(f.driver(f.am.clone())?)
        .spawn()
        .is_err());
    let mut driver = f.driver(f.am.clone())?;
    driver.initialize("http://am").await?;
    let handle = YarnHeartbeatLoop::new(driver).spawn()?;
    let other = handle.clone();
    // All three sends run in this task's first poll, before the receiver gets
    // to close admission. Even commands queued behind shutdown must get replies.
    let (stopped, first, second) = tokio::join!(
        biased;
        handle.shutdown(YarnApplicationState::Finished, "complete"),
        other.request_resource(WORKER),
        other.request_resource(WORKER),
    );
    stopped?;
    assert_eq!((first?, second?), (1, 2));
    other.shutdown(YarnApplicationState::Killed, "late").await?;
    let report = f.rm.get_application_report(f.id()).await?;
    assert_eq!(report.state, YarnApplicationState::Finished);
    assert_eq!(report.diagnostics, "complete");
    assert!(f.am.pending_requests(f.id())?.is_empty());
    Ok(())
}

#[tokio::test]
async fn fencing_stops_the_old_loop_without_unregistering_a_new_attempt() -> Result<()> {
    let f = Fixture::new(YarnConfigOptions {
        application_attempts: 2,
        ..options()
    })
    .await?;
    let (old, mut events) = f.start().await?;
    f.rm.fail_application_master(f.id(), 1, "recovered")?;
    let current = f.rm.amrm_client();
    current
        .register_application_master(f.id(), "http://new")
        .await?;
    old.wake_up();
    assert!(matches!(
        next(&mut events).await,
        Event::Fatal(ErrorCode::Fencing, _)
    ));
    assert_eq!(
        old.shutdown(YarnApplicationState::Failed, "old")
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Fencing
    );
    let report = f.rm.get_application_report(f.id()).await?;
    assert_eq!(report.attempt, 2);
    assert_eq!(report.state, YarnApplicationState::Running);
    assert_eq!(report.tracking_url.as_deref(), Some("http://new"));
    current
        .unregister_application_master(f.id(), YarnApplicationState::Finished, "done")
        .await
}

#[tokio::test]
async fn dropping_the_last_handle_releases_an_abandoned_application() -> Result<()> {
    let f = Fixture::new(options()).await?;
    let (handle, mut events) = f.start().await?;
    let other = handle.clone();
    drop(handle);
    let request = other.request_resource(WORKER).await?;
    started(&mut events, request).await;
    drop(other);
    assert!(timeout(LIMIT, events.recv())
        .await
        .expect("task did not stop")
        .is_none());
    assert_eq!(
        f.rm.get_application_report(f.id()).await?.state,
        YarnApplicationState::Failed
    );
    let queue = f.rm.get_queue_info("default").await?;
    assert_eq!(queue.available, queue.capacity);
    Ok(())
}

// Fail every allocation except the second. The successful heartbeat between
// two outages distinguishes a consecutive retry budget from a lifetime limit.
struct FlakyRm {
    inner: Arc<MockAMRMClient>,
    attempts: AtomicUsize,
    polls: mpsc::UnboundedSender<Instant>,
}

#[async_trait]
impl AMRMClient for FlakyRm {
    async fn register_application_master(&self, id: ApplicationId, url: &str) -> Result<()> {
        self.inner.register_application_master(id, url).await
    }

    async fn unregister_application_master(
        &self,
        id: ApplicationId,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()> {
        self.inner
            .unregister_application_master(id, state, diagnostics)
            .await
    }

    async fn request_container(&self, id: ApplicationId, request: ContainerRequest) -> Result<()> {
        self.inner.request_container(id, request).await
    }

    async fn cancel_container_request(&self, id: ApplicationId, request_id: u64) -> Result<()> {
        self.inner.cancel_container_request(id, request_id).await
    }

    async fn release_container(&self, id: ContainerId) -> Result<()> {
        self.inner.release_container(id).await
    }

    async fn allocate(&self, id: ApplicationId) -> Result<AllocateResponse> {
        self.polls.send(Instant::now()).unwrap();
        match self.attempts.fetch_add(1, Ordering::Relaxed) {
            0 => Err(RhError::new(ErrorCode::Network, "connection lost")),
            1 => self.inner.allocate(id).await,
            2 => Err(RhError::new(ErrorCode::Rpc, "bad response")),
            _ => Err(RhError::new(ErrorCode::Io, "transport unavailable")),
        }
    }
}

fn flaky_driver(
    f: &Fixture,
) -> Result<(YarnResourceManagerDriver, mpsc::UnboundedReceiver<Instant>)> {
    let (polls, rx) = mpsc::unbounded_channel();
    let driver = f.driver(Arc::new(FlakyRm {
        inner: f.am.clone(),
        attempts: AtomicUsize::new(0),
        polls,
    }))?;
    Ok((driver, rx))
}

#[tokio::test]
async fn transport_backoff_resets_on_success_then_fails_once_at_the_limit() -> Result<()> {
    let f = Fixture::new(options()).await?;
    let (driver, mut polls) = flaky_driver(&f)?;
    let (tx, mut events) = mpsc::unbounded_channel();
    let backoff = Duration::from_millis(20);
    let handle = YarnHeartbeatLoop::new(driver)
        .with_transport_retry(1, backoff)
        .with_event_handler(Arc::new(Events(tx)))
        .start("http://am")
        .await?;
    let request = handle.request_resource(WORKER).await?;
    let first = next(&mut polls).await;
    assert!(next(&mut polls).await.duration_since(first) >= backoff);
    started(&mut events, request).await;
    handle.wake_up();
    let third = next(&mut polls).await;
    assert!(next(&mut polls).await.duration_since(third) >= backoff);
    assert_eq!(
        next(&mut events).await,
        Event::Fatal(ErrorCode::Io, "transport unavailable".into())
    );
    let error = handle
        .shutdown(YarnApplicationState::Finished, "")
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Io);
    assert!(events.recv().await.is_none());
    assert!(polls.recv().await.is_none());
    assert_eq!(
        f.rm.get_application_report(f.id()).await?.state,
        YarnApplicationState::Failed
    );
    Ok(())
}

#[tokio::test]
async fn cancellation_and_shutdown_interrupt_a_long_transport_backoff() -> Result<()> {
    let f = Fixture::new(options()).await?;
    let (driver, mut polls) = flaky_driver(&f)?;
    let handle = YarnHeartbeatLoop::new(driver)
        .with_transport_retry(3, Duration::from_secs(60))
        .start("http://am")
        .await?;
    let request = handle.request_resource(WORKER).await?;
    next(&mut polls).await;
    timeout(LIMIT, async {
        handle.cancel_request(request).await?;
        assert!(f.am.pending_requests(f.id())?.is_empty());
        handle
            .shutdown(YarnApplicationState::Killed, "cancelled")
            .await
    })
    .await
    .expect("commands stalled during backoff")?;
    assert!(polls.recv().await.is_none());
    assert_eq!(
        f.rm.get_application_report(f.id()).await?.state,
        YarnApplicationState::Killed
    );
    Ok(())
}
