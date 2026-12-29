use super::*;
use flink_filesystems::{FileSystemRegistry, Path, WriteMode};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result};
use std::time::Duration;

const ROOT: &str = "mem://warehouse/alice";
const ID: ApplicationId = ApplicationId::new(123, 7);

#[test]
fn canonical_yarn_ids() {
    assert_eq!(ID.to_string(), "application_123_0007");
    assert_eq!("application_123_7".parse::<ApplicationId>().unwrap(), ID);
    assert_eq!(
        ApplicationId::new(1, 12345).to_string(),
        "application_1_12345"
    );
    let container = ContainerId {
        application_id: ID,
        attempt: 2,
        sequence: 23,
    };
    assert_eq!(container.to_string(), "container_123_0007_02_000023");
    for id in [
        "123_1",
        "application_1_2/..",
        "application_1_2_3",
        "application_0_+1",
        "application__1",
        "application_1_",
        "application_123_4294967296",
    ] {
        assert!(id.parse::<ApplicationId>().is_err(), "{id}");
    }
}

#[test]
fn defaults_match_flink_yarn_options() {
    let o = YarnConfigOptions::default();
    assert_eq!(o.app_master, ResourceSpec::new(1024, 1));
    assert_eq!(o.task_manager.vcores, 1);
    assert_eq!(o.heartbeat_interval, Duration::from_secs(5));
    assert_eq!(
        o.container_request_heartbeat_interval,
        Duration::from_millis(500)
    );
    assert_eq!(o.application_attempts, 1);
    assert_eq!(o.attempt_failures_validity_interval_ms, 10_000);
    assert_eq!(o.queue, "default");
    assert_eq!(o.application_type, "Apache Flink");
    assert_eq!(o.application_master_port, "0");
    assert_eq!(o.classpath_include_user_jar, UserJarInclusion::Order);
    assert_eq!(o.app_master_token_services, ["hadoopfs"]);
    assert_eq!(o.priority, None);
    assert!(o.tags.is_empty() && o.application_id.is_none() && o.file_replication.is_none());
}

#[test]
fn parses_nested_toml_and_resolves_fallbacks() -> Result<()> {
    let c = Configuration::from_toml(
        r#"
        execution.target = "yarn-application"
        high-availability.type = "zookeeper"
        taskmanager.numberOfTaskSlots = 4
        taskmanager.memory.process.size = "2 GiB"
        jobmanager.memory.process.size = "1536m"
        yarn.containers.vcores = -1
        yarn.appmaster.vcores = 2
        yarn.tags = " team, batch , ,team"
        yarn.application.id = "application_123_0007"
        yarn.application.queue = "fast"
        yarn.application.priority = 0
        yarn.application.node-label = "ssd"
        yarn.taskmanager.node-label = "gpu"
        yarn.application.unmanaged-am = true
        yarn.application-master.port = "50100-50200,51234"
        yarn.application-attempt-failures-validity-interval = -1
        yarn.file-replication = 2
        yarn.heartbeat.interval = 8
        yarn.heartbeat.container-request-interval = "250 ms"
        yarn.ship-files = "a.jar; lib"
        yarn.ship-archives = ["a.tgz", "b.zip"]
        yarn.provided.lib.dirs = "mem://libs/lib;mem://libs/plugins"
        yarn.classpath.include-user-jar = "first"
        env.java.opts.all = "-Dkey='two words' -XX:+UseG1GC"
        env.java.opts.taskmanager = "-Dtask=true"
    "#,
    )?;
    let o = YarnConfigOptions::try_from(&c)?;
    assert_eq!(o.target, Some(YarnDeploymentTarget::Application));
    assert_eq!(o.application_id, Some(ID));
    assert_eq!(o.application_attempts, 2);
    assert_eq!(o.attempt_failures_validity_interval_ms, -1);
    assert_eq!(o.app_master, ResourceSpec::new(1536, 2));
    assert_eq!(o.task_manager, ResourceSpec::new(2048, 4));
    assert_eq!(o.queue, "fast");
    assert_eq!(o.priority, Some(0));
    assert!(o.unmanaged_am);
    assert_eq!(o.file_replication, Some(2));
    assert_eq!(o.node_label.as_deref(), Some("ssd"));
    assert_eq!(o.task_manager_node_label.as_deref(), Some("gpu"));
    assert_eq!(o.tags.into_iter().collect::<Vec<_>>(), ["batch", "team"]);
    assert_eq!(o.heartbeat_interval, Duration::from_secs(8));
    assert_eq!(
        o.container_request_heartbeat_interval,
        Duration::from_millis(250)
    );
    assert_eq!(o.ship_files, ["a.jar", "lib"]);
    assert_eq!(o.ship_archives, ["a.tgz", "b.zip"]);
    assert_eq!(o.provided_lib_dirs.len(), 2);
    assert_eq!(o.classpath_include_user_jar, UserJarInclusion::First);
    assert_eq!(o.app_master_jvm_args, ["-Dkey=two words", "-XX:+UseG1GC"]);
    assert_eq!(o.task_manager_jvm_args.last().unwrap(), "-Dtask=true");
    Ok(())
}

#[test]
fn current_keys_and_explicit_values_override_legacy_defaults() -> Result<()> {
    let mut c = Configuration::new();
    c.set("yarn.heartbeat-delay", 6);
    c.set("yarn.ship-directories", "old");
    c.set("yarn.per-job-cluster.include-user-jar", "disabled");
    let legacy = YarnConfigOptions::try_from(&c)?;
    assert_eq!(legacy.heartbeat_interval, Duration::from_secs(6));
    assert_eq!(legacy.ship_files, ["old"]);
    assert_eq!(
        legacy.classpath_include_user_jar,
        UserJarInclusion::Disabled
    );
    c.set("yarn.heartbeat.interval", 2);
    c.set("yarn.ship-files", "new");
    c.set("high-availability.type", "zookeeper");
    c.set("yarn.application-attempts", 4);
    c.set("taskmanager.numberOfTaskSlots", 7);
    c.set("yarn.containers.vcores", 2);
    c.set("yarn.application.priority", -2);
    let o = YarnConfigOptions::try_from(&c)?;
    assert_eq!(o.heartbeat_interval, Duration::from_secs(2));
    assert_eq!(o.ship_files, ["new"]);
    assert_eq!(o.application_attempts, 4);
    assert_eq!(o.task_manager.vcores, 2);
    assert_eq!(o.priority, None);
    Ok(())
}

#[test]
fn invalid_configuration_never_falls_back_to_defaults() {
    for (key, value) in [
        ("execution.target", "remote"),
        ("yarn.application.id", "invalid"),
        ("yarn.application.queue", " "),
        ("yarn.application.name", ""),
        ("yarn.application.node-label", "\t"),
        ("yarn.application.priority", "1.5"),
        ("yarn.application-attempts", "0"),
        ("yarn.application-attempt-failures-validity-interval", "-2"),
        ("yarn.application.unmanaged-am", "sometimes"),
        ("yarn.application-master.port", "65536"),
        ("yarn.application-master.port", "99-1"),
        ("yarn.application-master.port", "2,,3"),
        ("yarn.containers.vcores", "-2"),
        ("yarn.appmaster.vcores", "0"),
        ("taskmanager.numberOfTaskSlots", "0"),
        ("jobmanager.memory.process.size", "9999999999999999999tb"),
        ("taskmanager.memory.process.size", "5x"),
        ("yarn.heartbeat.interval", "0"),
        ("yarn.heartbeat.container-request-interval", "-1 ms"),
        ("yarn.maximum-failed-containers", "0"),
        ("yarn.file-replication", "0"),
        ("yarn.staging-directory", "file://other/path"),
        ("yarn.flink-dist-jar", "dist.zip"),
        ("yarn.ship-files", "a;;b"),
        ("yarn.ship-archives", "garbage.txt"),
        ("yarn.classpath.include-user-jar", "custom"),
        ("yarn.container-start-command-template", "%java% %bad%"),
        ("env.java.opts.all", "-Dname='abc"),
    ] {
        let mut c = Configuration::new();
        c.set(key, value);
        assert_eq!(
            YarnConfigOptions::try_from(&c).unwrap_err().code(),
            ErrorCode::Config,
            "{key}={value}"
        );
    }
}

#[test]
fn staging_uses_destination_metadata_and_ieee_crc32() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let mut staging = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
    let resource = staging.upload_bytes(
        "lib/test.jar",
        b"123456789",
        Visibility::Application,
        ResourceType::File,
    )?;
    assert_eq!(
        resource.remote_path,
        "mem://warehouse/alice/.flink/application_123_0007/lib/test.jar"
    );
    assert_eq!(resource.checksum, 0xcbf4_3926);
    assert_eq!(resource.size, 9);
    let (fs, path) = registry.resolve(&resource.remote_path)?;
    assert_eq!(resource.timestamp, fs.stat(&path)?.modified_time_ms);
    assert!(resource.timestamp > 0);
    resource.verify(&registry)?;
    let encoded = serde_json::to_value(&resource).unwrap();
    assert_eq!(encoded["resourceKey"], "lib/test.jar");
    assert_eq!(encoded["resourceType"], "FILE");
    assert_eq!(encoded["visibility"], "APPLICATION");
    assert_eq!(encoded["modificationTime"], resource.timestamp);
    assert_eq!(
        serde_json::from_value::<LocalResource>(encoded).unwrap(),
        resource
    );
    fs.write(&path, b"123456788", WriteMode::Overwrite)?;
    let changed = LocalResource {
        timestamp: fs.stat(&path)?.modified_time_ms,
        ..resource
    };
    assert_eq!(changed.verify(&registry).unwrap_err().code(), ErrorCode::Io);
    Ok(())
}

#[test]
fn local_source_to_memory_and_explicit_cleanup() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let mut staging = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
    let src = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let r = staging.upload_file(
        "conf/Cargo.toml",
        src,
        Visibility::Private,
        ResourceType::File,
    )?;
    let (fs, path) = registry.resolve(&r.remote_path)?;
    assert_eq!(fs.read(&path)?, include_bytes!("../Cargo.toml"));
    staging.cleanup()?;
    staging.cleanup()?;
    assert!(!fs.exists(staging.application_dir())?);
    assert!(std::path::Path::new(src).exists());
    assert!(staging
        .upload_bytes("new", b"", Visibility::Private, ResourceType::File)
        .is_err());
    Ok(())
}

#[test]
fn unsafe_names_collisions_and_existing_directories_are_rejected() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let mut uploader = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
    let put = |u: &mut YarnApplicationFileUploader<'_>, key: &str| {
        u.upload_bytes(key, b"", Visibility::Private, ResourceType::File)
    };
    for key in [
        "",
        "/abs",
        "../escaped",
        "a/../x",
        "a//x",
        ".",
        "./a",
        "a\\b",
        "x:y",
        ".flink-yarn-owner",
    ] {
        assert!(put(&mut uploader, key).is_err(), "{key}");
    }
    let valid = put(&mut uploader, "a/b")?;
    assert_eq!(valid.checksum, 0);
    assert!(put(&mut uploader, "a/b").is_err());
    assert!(YarnApplicationFileUploader::new(&registry, ROOT, ID).is_err());
    valid.verify(&registry)?;
    uploader.commit();
    valid.verify(&registry)?;
    YarnApplicationFileUploader::cleanup_application(&registry, ROOT, ID)?;
    assert!(valid.verify(&registry).is_err());
    Ok(())
}

#[test]
fn partial_upload_rolls_back_without_removing_shared_or_sibling_resources() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let (fs, shared) = registry.resolve("mem://warehouse/shared/lib/a.jar")?;
    fs.write(&shared, b"shared", WriteMode::NoOverwrite)?;
    let mut sibling =
        YarnApplicationFileUploader::new(&registry, ROOT, ApplicationId::new(123, 8))?;
    let other = sibling.upload_bytes("cfg", b"ok", Visibility::Application, ResourceType::File)?;
    let dir;
    {
        let mut staging = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
        dir = staging.application_dir().clone();
        staging.register_provided_directory("mem://warehouse/shared/lib", "lib")?;
        let r = &staging.local_resources()["lib/a.jar"];
        assert_eq!(r.remote_path, shared.to_string());
        assert_eq!(r.visibility, Visibility::Public);
        staging.upload_bytes("cfg", b"ok", Visibility::Application, ResourceType::File)?;
        assert!(staging
            .ship("mem://warehouse/missing", ResourceType::File)
            .is_err());
    }
    assert!(!fs.exists(&dir)?);
    assert_eq!(fs.read(&shared)?, b"shared");
    other.verify(&registry)?;
    Ok(())
}

#[test]
fn cleanup_refuses_foreign_directories() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let fs = registry.get_for_uri(ROOT)?;
    let file = Path::parse(ROOT)?.join(&format!(".flink/{ID}/foreign"))?;
    fs.write(&file, b"foreign", WriteMode::NoOverwrite)?;
    assert!(YarnApplicationFileUploader::new(&registry, ROOT, ID).is_err());
    assert!(YarnApplicationFileUploader::cleanup_application(&registry, ROOT, ID).is_err());
    assert_eq!(fs.read(&file)?, b"foreign");
    Ok(())
}

#[test]
fn java_command_preserves_argument_boundaries_and_redacts_tokens() -> Result<()> {
    let ctx = ContainerLaunchContextBuilder::java("org.example.Main")
        .jvm_memory(512)
        .jvm_args(["-Dname=two words", "-XX:+UseG1GC"])
        .args(["--key", "O'Reilly", "", "$(unsafe)", "%java%"])
        .env("Z", "last")
        .env("A", "first")
        .tokens(DelegationTokens(b"private token".to_vec()))
        .acls(Some("*"), Some("alice team"))
        .redirect_logs("jobmanager")
        .build()?;
    assert_eq!(
        ctx.commands,
        [
            r#""$JAVA_HOME/bin/java" -Xmx512m '-Dname=two words' -XX:+UseG1GC org.example.Main --key 'O'\''Reilly' '' '$(unsafe)' %java% 1> <LOG_DIR>/jobmanager.out 2> <LOG_DIR>/jobmanager.err"#
        ]
    );
    assert_eq!(ctx.environment.keys().next().unwrap(), "A");
    assert_eq!(ctx.application_acls["MODIFY_APP"], "alice team");
    assert_eq!(ctx.tokens.0, b"private token");
    assert!(!format!("{ctx:?}").contains("112, 114, 105"));
    Ok(())
}

#[test]
fn java_template_and_native_commands_are_deterministic() -> Result<()> {
    let make = || {
        ContainerLaunchContextBuilder::java("Main")
            .jvm_args(["-Dk=v"])
            .jvm_memory(256)
            .command_template("%java%   %jvmopts% %jvmmem% %class% %args%")
            .args(["a b", "--dry-run"])
            .build()
    };
    assert_eq!(make()?, make()?);
    assert_eq!(
        make()?.commands[0],
        r#""$JAVA_HOME/bin/java" -Dk=v -Xmx256m Main 'a b' --dry-run"#
    );
    let rust = ContainerLaunchContextBuilder::new("./flink task")
        .args(["--slots", "2", "a; echo hi"])
        .env("RUST_LOG", "debug")
        .build()?;
    assert_eq!(rust.commands, ["'./flink task' --slots 2 'a; echo hi'"]);
    Ok(())
}

#[test]
fn invalid_launch_contexts_fail_before_submission() -> Result<()> {
    for builder in [
        ContainerLaunchContextBuilder::new(""),
        ContainerLaunchContextBuilder::new("x").env("9BAD", "a"),
        ContainerLaunchContextBuilder::new("x").env("A=B", "a"),
        ContainerLaunchContextBuilder::new("x").env("K", "a\0b"),
        ContainerLaunchContextBuilder::new("x").jvm_args(["-Dfoo"]),
        ContainerLaunchContextBuilder::new("x").args(["a\0b"]),
        ContainerLaunchContextBuilder::new("x").redirect_logs("../out"),
        ContainerLaunchContextBuilder::new("x").acls(Some("*,bob"), None),
        ContainerLaunchContextBuilder::java("Main").jvm_memory(0),
        ContainerLaunchContextBuilder::java("Main").command_template("%java% %class% %class%"),
    ] {
        assert_eq!(builder.build().unwrap_err().code(), ErrorCode::Config);
    }
    let registry = FileSystemRegistry::new();
    let mut u = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
    let res = u.upload_bytes(
        "job.jar",
        b"jar",
        Visibility::Application,
        ResourceType::File,
    )?;
    assert!(ContainerLaunchContextBuilder::new("x")
        .local_resource(res.clone())
        .local_resource(res)
        .build()
        .is_err());
    Ok(())
}

#[test]
fn submission_builder_carries_am_and_scheduler_options() -> Result<()> {
    let am = ContainerLaunchContextBuilder::new("am").build()?;
    let spec = ResourceSpec::new(1024, 2);
    let context = ApplicationSubmissionContextBuilder::new(ID, spec, am.clone())
        .name("test")
        .queue("fast")
        .application_type("Flink Rust")
        .node_label(Some("ssd".into()))
        .priority(Some(0))
        .tags(["b", "a", " b ", ""])
        .max_attempts(3)
        .attempt_failures_validity_interval_ms(-1)
        .unmanaged_am(true)
        .build()?;
    assert_eq!(context.application_id, ID);
    assert_eq!(context.am_container, am);
    assert_eq!(context.resource, spec);
    assert_eq!(context.application_name, "test");
    assert_eq!(context.queue, "fast");
    assert_eq!(context.application_type, "Flink Rust");
    assert_eq!(context.max_attempts, 3);
    assert_eq!(context.attempt_failures_validity_interval_ms, -1);
    assert_eq!(context.node_label.as_deref(), Some("ssd"));
    assert_eq!(context.tags.into_iter().collect::<Vec<_>>(), ["a", "b"]);
    assert_eq!(context.priority, Some(0));
    assert!(context.unmanaged_am);
    Ok(())
}

#[test]
fn submission_builder_rechecks_nested_records() -> Result<()> {
    let mut am = ContainerLaunchContextBuilder::new("am").build()?;
    let spec = ResourceSpec::new(1024, 1);
    let builder = || ApplicationSubmissionContextBuilder::new(ID, spec, am.clone());
    assert!(builder().name(" ").build().is_err());
    assert!(builder().application_type("").build().is_err());
    assert!(builder().queue("").build().is_err());
    assert!(builder().node_label(Some("".into())).build().is_err());
    assert!(builder().max_attempts(0).build().is_err());
    assert!(builder().priority(Some(u32::MAX)).build().is_err());
    assert!(builder()
        .attempt_failures_validity_interval_ms(-2)
        .build()
        .is_err());
    assert!(
        ApplicationSubmissionContextBuilder::new(ID, ResourceSpec::default(), am.clone())
            .build()
            .is_err()
    );
    am.commands.clear();
    assert!(ApplicationSubmissionContextBuilder::new(ID, spec, am)
        .build()
        .is_err());
    Ok(())
}

#[test]
fn security_and_runtime_hints_validate_localization_boundaries() -> Result<()> {
    let mut config = Configuration::new();
    let defaults = YarnConfigOptions::try_from(&config)?;
    assert!(defaults.ship_local_keytab);
    assert_eq!(defaults.localized_keytab_path, "krb5.keytab");
    config.set("yarn.security.kerberos.localized-keytab-path", "../secret");
    assert!(YarnConfigOptions::try_from(&config).is_err());
    config.set(
        "yarn.security.kerberos.localized-keytab-path",
        "/etc/security/worker.keytab",
    );
    assert!(YarnConfigOptions::try_from(&config).is_err());
    config.set("yarn.security.kerberos.ship-local-keytab", false);
    config.set(
        "yarn.security.appmaster.delegation.token.services",
        "hadoopfs;hbase",
    );
    config.set("yarn.properties-file.location", "/tmp/yarn-properties");
    config.set("env.java.home", "/opt/java");
    config.set("env.java.opts.jobmanager", "-Dquoted=\"a b\" '' -Dlast");
    let parsed = YarnConfigOptions::try_from(&config)?;
    assert!(!parsed.ship_local_keytab);
    assert_eq!(parsed.app_master_token_services, ["hadoopfs", "hbase"]);
    assert_eq!(
        parsed.properties_file_location.as_deref(),
        Some("/tmp/yarn-properties")
    );
    assert_eq!(parsed.java_home.as_deref(), Some("/opt/java"));
    assert_eq!(parsed.app_master_jvm_args, ["-Dquoted=a b", "", "-Dlast"]);
    config.set("env.java.opts.all", "-Da=\0 -Db");
    assert!(YarnConfigOptions::try_from(&config).is_err());
    Ok(())
}

#[test]
fn rollback_checks_the_marker_even_when_the_uploader_is_still_open() -> Result<()> {
    let registry = FileSystemRegistry::new();
    let mut staging = YarnApplicationFileUploader::new(&registry, ROOT, ID)?;
    let fs = registry.get_for_uri(ROOT)?;
    let marker = staging.application_dir().join(".flink-yarn-owner")?;
    fs.write(&marker, b"other owner", WriteMode::Overwrite)?;
    assert_eq!(staging.cleanup().unwrap_err().code(), ErrorCode::State);
    drop(staging);
    assert_eq!(fs.read(&marker)?, b"other owner");
    Ok(())
}
