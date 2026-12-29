//! End-to-end tests exercise only the crate's public client and filesystem APIs.
use flink_filesystems::{FileSystemRegistry, Path, WriteMode};
use flink_yarn::*;
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};

const ROOT: &str = "mem://staging/users/alice";

#[derive(Default)]
struct Cluster {
    fs: Arc<FileSystemRegistry>,
    rm: Arc<MockYarnClient>,
}

impl Cluster {
    fn descriptor(&self, options: YarnConfigOptions) -> Result<YarnClusterDescriptor> {
        YarnClusterDescriptor::new(
            YarnConfigOptions {
                staging_directory: Some(ROOT.into()),
                ..options
            },
            self.rm.clone(),
            self.fs.clone(),
        )
    }

    fn put(&self, path: &str, bytes: &[u8]) -> Result<()> {
        let (fs, path) = self.fs.resolve(path)?;
        fs.write(&path, bytes, WriteMode::NoOverwrite)
    }

    fn get(&self, path: &str) -> Result<Vec<u8>> {
        let (fs, path) = self.fs.resolve(path)?;
        fs.read(&path)
    }

    fn staged(&self) -> Result<Vec<Path>> {
        let (fs, root) = self.fs.resolve(ROOT)?;
        let dir = root.join(".flink")?;
        if !fs.exists(&dir)? {
            return Ok(Vec::new());
        }
        Ok(fs.list_status(&dir)?.into_iter().map(|s| s.path).collect())
    }
}

#[tokio::test]
async fn session_submit_retrieve_register_and_kill() -> Result<()> {
    let cluster = Cluster::default();
    let mut cfg = Configuration::new();
    cfg.set("execution.target", "yarn-session");
    cfg.set("yarn.staging-directory", ROOT);
    let descriptor =
        YarnClusterDescriptor::from_configuration(&cfg, cluster.rm.clone(), cluster.fs.clone())?;
    let handle = descriptor.deploy_session_cluster().await?;
    let id = handle.application_id;
    let report = handle.get_application_report().await?;
    assert_eq!(report.name, "Flink session cluster");
    assert_eq!(report.state, YarnApplicationState::Accepted);
    let context = cluster.rm.submission_context(id)?;
    assert_eq!(context.application_type, "Apache Flink");
    assert_eq!(context.max_attempts, 1);
    assert!(context.am_container.commands[0].contains("YarnSessionClusterEntrypoint"));
    let dir = Path::parse(ROOT)?.join(&format!(".flink/{id}"))?;
    assert_eq!(cluster.staged()?, [dir.clone()]);
    assert_eq!(
        context.am_container.environment["_FLINK_YARN_FILES"],
        dir.to_string()
    );
    assert_eq!(context.am_container.environment["_APP_ID"], id.to_string());
    let tracking = "http://jobmanager:8081";
    cluster
        .rm
        .amrm_client()
        .register_application_master(id, tracking)
        .await?;
    let retrieved = descriptor.retrieve(id).await?;
    assert_eq!(
        retrieved
            .get_application_report()
            .await?
            .tracking_url
            .as_deref(),
        Some(tracking)
    );
    assert_eq!(
        handle.get_application_report().await?.state,
        YarnApplicationState::Running
    );
    cfg.set("yarn.application.id", id);
    let recovered =
        YarnClusterDescriptor::from_configuration(&cfg, cluster.rm.clone(), cluster.fs.clone())?;
    assert_eq!(recovered.retrieve_configured().await?.application_id, id);
    descriptor.kill_cluster(id).await?;
    assert_eq!(
        handle.get_application_report().await?.state,
        YarnApplicationState::Killed
    );
    assert!(cluster.staged()?.is_empty());
    assert!(descriptor.retrieve(id).await.is_err());
    assert!(descriptor
        .retrieve(ApplicationId::new(0, 999))
        .await
        .is_err());
    retrieved.kill().await?;
    Ok(())
}

#[tokio::test]
async fn application_localizes_dist_job_archives_config_and_shared_libs() -> Result<()> {
    let cluster = Cluster::default();
    cluster
        .rm
        .set_queue_capacity("analytics", ResourceSpec::new(4096, 8))?;
    for path in [
        "flink-dist.jar",
        "job.jar",
        "lib/api.jar",
        "plugins/foo/plugin.jar",
        "extras/a/b.txt",
        "archive.zip",
        "usrlib/z.jar",
    ] {
        cluster.put(&format!("mem://src/{path}"), path.as_bytes())?;
    }
    let descriptor = cluster
        .descriptor(YarnConfigOptions {
            target: Some(YarnDeploymentTarget::Application),
            application_name: Some("Daily report".into()),
            application_type: "Apache Flink Rust".into(),
            queue: "analytics".into(),
            node_label: Some("fast".into()),
            priority: Some(7),
            tags: ["daily".into(), "batch".into()].into(),
            application_attempts: 4,
            attempt_failures_validity_interval_ms: -1,
            app_master: ResourceSpec::new(2048, 2),
            flink_dist_jar: Some("mem://src/flink-dist.jar".into()),
            provided_lib_dirs: vec!["mem://src/lib".into(), "mem://src/plugins".into()],
            provided_usrlib_dir: Some("mem://src/usrlib".into()),
            pipeline_jars: vec!["mem://src/job.jar".into()],
            ship_files: vec!["mem://src/extras".into()],
            ship_archives: vec!["mem://src/archive.zip".into()],
            classpath_include_user_jar: UserJarInclusion::First,
            app_master_jvm_args: vec!["-Dkey=two words".into()],
            view_acls: Some("alice users".into()),
            ..Default::default()
        })?
        .with_tokens(DelegationTokens(b"secret".to_vec()))
        .with_flink_settings(BTreeMap::from([("parallelism.default".into(), json!(8))]));
    let args = vec!["--name".into(), "two words".into(), "a'b".into()];
    let handle = descriptor
        .deploy_application_cluster(ApplicationConfiguration {
            main_class: Some("example.Job".into()),
            program_arguments: args.clone(),
        })
        .await?;
    let ctx = cluster.rm.submission_context(handle.application_id)?;
    assert_eq!(ctx.application_name, "Daily report");
    assert_eq!(ctx.application_type, "Apache Flink Rust");
    assert_eq!(ctx.queue, "analytics");
    assert_eq!(ctx.max_attempts, 4);
    assert_eq!(ctx.attempt_failures_validity_interval_ms, -1);
    assert_eq!(ctx.resource, ResourceSpec::new(2048, 2));
    assert_eq!(ctx.priority, Some(7));
    assert_eq!(ctx.tags.len(), 2);
    assert_eq!(ctx.node_label.as_deref(), Some("fast"));
    let am = ctx.am_container;
    assert!(am.commands[0].contains("YarnApplicationClusterEntryPoint"));
    assert!(am.commands[0].contains("'-Dkey=two words'"));
    assert_eq!(am.tokens.0, b"secret");
    assert_eq!(am.application_acls["VIEW_APP"], "alice users");
    let resources = am.local_resources;
    assert_eq!(
        resources["archive.zip"].resource_type,
        ResourceType::Archive
    );
    assert_eq!(resources["lib/api.jar"].visibility, Visibility::Public);
    assert_eq!(resources["extras/a/b.txt"].size, 14);
    assert_eq!(
        resources["usrlib/job.jar"].visibility,
        Visibility::Application
    );
    assert_eq!(
        am.environment["_FLINK_CLASSPATH"],
        ".:usrlib/job.jar:usrlib/z.jar:flink-dist.jar:lib/api.jar"
    );
    assert_eq!(
        am.environment["CLASSPATH"],
        am.environment["_FLINK_CLASSPATH"]
    );
    let dist: LocalResource = serde_json::from_str(&am.environment["_FLINK_DIST_JAR"]).unwrap();
    assert_eq!(dist, resources["flink-dist.jar"]);
    for res in resources.values() {
        res.verify(&cluster.fs)?;
    }
    let bytes = cluster.get(&resources[FLINK_CONF_FILENAME].remote_path)?;
    let settings: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(settings["execution.target"], "yarn-application");
    assert_eq!(
        settings["yarn.application.id"],
        handle.application_id.to_string()
    );
    assert_eq!(settings["parallelism.default"], 8);
    assert_eq!(settings["pipeline.jars"], json!(["usrlib/job.jar"]));
    assert_eq!(settings["$internal.application.main"], "example.Job");
    assert_eq!(settings["$internal.application.program-args"], json!(args));
    assert!(!String::from_utf8(bytes).unwrap().contains("secret"));
    handle.kill().await?;
    assert!(cluster.staged()?.is_empty());
    assert_eq!(cluster.get("mem://src/lib/api.jar")?, b"lib/api.jar");
    Ok(())
}

#[tokio::test]
async fn native_application_and_worker_binaries_are_localized_separately() -> Result<()> {
    let cluster = Cluster::default();
    cluster.put("mem://bin/am", b"am executable")?;
    cluster.put("mem://bin/tm", b"tm executable")?;
    let descriptor = cluster.descriptor(YarnConfigOptions {
        application_binary: Some("mem://bin/am".into()),
        task_manager_binary: Some("mem://bin/tm".into()),
        ..Default::default()
    })?;
    let id = descriptor
        .deploy_application_cluster(ApplicationConfiguration {
            main_class: None,
            program_arguments: vec!["--input".into(), "a b".into()],
        })
        .await?
        .application_id;
    let ctx = cluster.rm.submission_context(id)?;
    assert_eq!(ctx.application_name, "Flink Application Cluster");
    assert!(ctx.am_container.commands[0].starts_with("./bin/jobmanager --input 'a b' "));
    assert_eq!(
        cluster.get(&ctx.am_container.local_resources["bin/jobmanager"].remote_path)?,
        b"am executable"
    );
    assert_eq!(
        cluster.get(&ctx.am_container.local_resources["bin/taskmanager"].remote_path)?,
        b"tm executable"
    );
    let amrm = Arc::new(cluster.rm.amrm_client());
    let mut driver =
        YarnResourceManagerDriver::new(amrm.clone(), descriptor.options().clone(), &ctx)?;
    driver.initialize("http://am").await?;
    driver
        .request_resource(descriptor.options().task_manager)
        .await?;
    let container = driver.heartbeat().await?.allocated_containers.remove(0);
    assert!(amrm.launch_context(container.id)?.commands[0]
        .starts_with("./bin/taskmanager --configDir ."));
    Ok(())
}

#[tokio::test]
async fn validation_and_capacity_checks_precede_staging() -> Result<()> {
    let cluster = Cluster::default();
    let wrong = cluster.descriptor(YarnConfigOptions {
        target: Some(YarnDeploymentTarget::Session),
        ..Default::default()
    })?;
    assert!(wrong
        .deploy_application_cluster(Default::default())
        .await
        .is_err());
    let many = cluster.descriptor(YarnConfigOptions {
        pipeline_jars: vec!["a.jar".into(), "b.jar".into()],
        ..Default::default()
    })?;
    assert!(many
        .deploy_application_cluster(Default::default())
        .await
        .is_err());
    let unknown = cluster.descriptor(YarnConfigOptions {
        queue: "missing".into(),
        ..Default::default()
    })?;
    assert!(unknown.deploy_session_cluster().await.is_err());
    cluster
        .rm
        .set_queue_capacity("default", ResourceSpec::new(512, 1))?;
    assert_eq!(
        wrong.deploy_session_cluster().await.err().unwrap().code(),
        ErrorCode::Backpressure
    );
    let (fs, base) = cluster.fs.resolve(ROOT)?;
    assert!(!fs.exists(&base)?);
    assert!(cluster.rm.list_applications().await?.is_empty());
    assert_eq!(cluster.rm.create_application().await?.id, 1);
    Ok(())
}

#[tokio::test]
async fn missing_resource_and_late_builder_error_roll_back_partial_uploads() -> Result<()> {
    let cluster = Cluster::default();
    cluster.put("mem://src/present", b"ok")?;
    let partial = cluster.descriptor(YarnConfigOptions {
        ship_files: vec!["mem://src/present".into(), "mem://src/missing".into()],
        ..Default::default()
    })?;
    assert_eq!(
        partial.deploy_session_cluster().await.err().unwrap().code(),
        ErrorCode::Io
    );
    assert!(cluster.staged()?.is_empty());
    let duplicate = cluster.descriptor(YarnConfigOptions {
        ship_files: vec!["mem://src/present".into(), "mem://src/present".into()],
        ..Default::default()
    })?;
    assert!(duplicate.deploy_session_cluster().await.is_err());
    assert!(cluster.staged()?.is_empty());
    let bad_acl = cluster.descriptor(YarnConfigOptions {
        ship_files: vec!["mem://src/present".into()],
        modify_acls: Some("*,abc".into()),
        ..Default::default()
    })?;
    assert!(bad_acl.deploy_session_cluster().await.is_err());
    assert!(cluster.staged()?.is_empty());
    assert_eq!(cluster.get("mem://src/present")?, b"ok");
    assert!(cluster.rm.list_applications().await?.is_empty());
    Ok(())
}

#[tokio::test]
async fn rejected_submission_rolls_back_only_the_failed_application() -> Result<()> {
    let cluster = Cluster::default();
    cluster.put("mem://src/dist.jar", b"dist")?;
    let descriptor = cluster.descriptor(YarnConfigOptions {
        flink_dist_jar: Some("mem://src/dist.jar".into()),
        ..Default::default()
    })?;
    let first = descriptor.deploy_session_cluster().await?;
    let before = cluster.staged()?;
    cluster.rm.fail_next_submission("RM not available")?;
    let error = descriptor
        .deploy_application_cluster(ApplicationConfiguration {
            main_class: Some("example.Main".into()),
            ..Default::default()
        })
        .await
        .err()
        .unwrap();
    assert_eq!(error.code(), ErrorCode::Rpc);
    assert!(error.message.contains("RM not available"));
    assert_eq!(cluster.staged()?, before);
    assert_eq!(cluster.rm.list_applications().await?.len(), 1);
    let retry = descriptor.deploy_session_cluster().await?;
    assert_ne!(first.application_id, retry.application_id);
    first.kill().await?;
    assert_eq!(cluster.staged()?.len(), 1);
    retry.kill().await?;
    assert!(cluster.staged()?.is_empty());
    Ok(())
}

#[tokio::test]
async fn queue_accounts_for_managed_and_external_application_masters() -> Result<()> {
    let cluster = Cluster::default();
    let capacity = ResourceSpec::new(1024, 1);
    cluster.rm.set_queue_capacity("default", capacity)?;
    let descriptor = cluster.descriptor(Default::default())?;
    let first = descriptor.deploy_session_cluster().await?;
    assert_eq!(
        cluster.rm.get_queue_info("default").await?.available,
        ResourceSpec::default()
    );
    assert!(descriptor.deploy_session_cluster().await.is_err());
    let external = cluster
        .descriptor(YarnConfigOptions {
            unmanaged_am: true,
            ..Default::default()
        })?
        .deploy_session_cluster()
        .await?;
    assert!(
        cluster
            .rm
            .submission_context(external.application_id)?
            .unmanaged_am
    );
    assert!(cluster
        .rm
        .set_queue_capacity("default", ResourceSpec::new(512, 1))
        .is_err());
    first.kill().await?;
    assert_eq!(
        cluster.rm.get_queue_info("default").await?.available,
        capacity
    );
    Ok(())
}

#[tokio::test]
async fn am_failure_window_is_independent_of_worker_failure_budget() -> Result<()> {
    let cluster = Cluster::default();
    let descriptor = cluster.descriptor(YarnConfigOptions {
        application_attempts: 2,
        attempt_failures_validity_interval_ms: 100,
        max_failed_containers: 1,
        ..Default::default()
    })?;
    let handle = descriptor.deploy_session_cluster().await?;
    let id = handle.application_id;
    let am = cluster.rm.amrm_client();
    for (time, expected_attempt) in [(0, 2), (101, 3)] {
        am.register_application_master(id, "http://am").await?;
        cluster.rm.fail_application_master(id, time, "lost node")?;
        let report = handle.get_application_report().await?;
        assert_eq!(report.state, YarnApplicationState::Accepted);
        assert_eq!(report.attempt, expected_attempt);
        assert!(report.tracking_url.is_none());
    }
    am.register_application_master(id, "http://am").await?;
    cluster.rm.fail_application_master(id, 102, "second loss")?;
    let report = handle.get_application_report().await?;
    assert_eq!(report.state, YarnApplicationState::Failed);
    assert_eq!(report.diagnostics, "second loss");
    assert!(descriptor.retrieve(id).await.is_err());
    assert!(am
        .register_application_master(id, "http://am")
        .await
        .is_err());
    handle.kill().await?;
    assert_eq!(
        handle.get_application_report().await?.state,
        YarnApplicationState::Failed
    );
    Ok(())
}

#[tokio::test]
async fn global_am_budget_counts_failures_across_long_intervals() -> Result<()> {
    let cluster = Cluster::default();
    let descriptor = cluster.descriptor(YarnConfigOptions {
        application_attempts: 2,
        attempt_failures_validity_interval_ms: -1,
        ..Default::default()
    })?;
    let handle = descriptor.deploy_session_cluster().await?;
    let am = cluster.rm.amrm_client();
    for time in [1, 1_000_000] {
        am.register_application_master(handle.application_id, "http://am")
            .await?;
        cluster
            .rm
            .fail_application_master(handle.application_id, time, "lost")?;
    }
    assert_eq!(
        handle.get_application_report().await?.state,
        YarnApplicationState::Failed
    );
    Ok(())
}

#[tokio::test]
async fn staged_settings_preserve_ha_and_resource_descriptors_round_trip() -> Result<()> {
    let cluster = Cluster::default();
    cluster.put("mem://src/name;part.jar", b"job")?;
    let mut config = Configuration::new();
    config.set("yarn.staging-directory", ROOT);
    config.set("yarn.ship-files", r#"["mem://src/name;part.jar"]"#);
    config.set("high-availability.type", "zookeeper");
    config.set("high-availability.cluster-id", "/existing");
    config.set("env.java.home", "/opt/java");
    config.set("yarn.application.node-label", "ssd");
    config.set("yarn.containers.vcores", 3);
    let descriptor =
        YarnClusterDescriptor::from_configuration(&config, cluster.rm.clone(), cluster.fs.clone())?;
    let handle = descriptor.deploy_session_cluster().await?;
    let ctx = cluster.rm.submission_context(handle.application_id)?;
    assert_eq!(ctx.max_attempts, 2);
    let am = ctx.am_container;
    let shipped = &am.environment["_CLIENT_SHIP_FILES"];
    assert!(!shipped.contains(';'));
    let descriptor: LocalResource = serde_json::from_str(shipped).unwrap();
    assert_eq!(descriptor, am.local_resources["name;part.jar"]);
    assert_eq!(am.environment["JAVA_HOME"], "/opt/java");
    let bytes = cluster.get(&am.local_resources[FLINK_CONF_FILENAME].remote_path)?;
    let settings: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(settings["high-availability.type"], "zookeeper");
    assert_eq!(settings["high-availability.cluster-id"], "/existing");
    assert_eq!(settings["yarn.taskmanager.node-label"], "ssd");
    assert_eq!(settings["yarn.containers.vcores"], 3);
    Ok(())
}
