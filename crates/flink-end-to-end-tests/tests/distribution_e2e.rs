use flink_dist::{
    DistributionArchive, DistributionBuilder, DistributionConfig, DistributionManifest,
};
use flink_end_to_end_tests::{
    distribution::{launcher, RunningManagers},
    fixtures::{read_settings, with_workspace},
    TestResult,
};
use rh_common_config::Configuration;
use rh_common_error::ErrorCode;
use std::{collections::BTreeMap, fs, process::Command};

const SCRIPTS: [&str; 7] = [
    "flink",
    "jobmanager.sh",
    "taskmanager.sh",
    "start-cluster.sh",
    "stop-cluster.sh",
    "sql-client.sh",
    "sql-gateway.sh",
];

#[test]
fn archive_preserves_the_manifest_layout_and_executable_launchers() -> TestResult {
    with_workspace(|workspace| {
        let release = DistributionBuilder::default().assemble(workspace.path().join("release"))?;
        let archive = DistributionArchive::pack_tar_gz(
            &release.root_dir,
            workspace.path().join("release.tar.gz"),
        )?;
        assert_eq!(archive.root_dir_name, "release");
        assert_eq!(
            archive.size_bytes,
            fs::metadata(&archive.archive_path)?.len()
        );
        assert!(archive.size_bytes > 0);
        let destination = workspace.path().join("unpacked");
        let root = DistributionArchive::extract_tar_gz(&archive.archive_path, &destination)?;
        assert_eq!(root, destination.join("release"));
        assert_eq!(fs::read_dir(destination)?.count(), 1);
        assert_eq!(
            DistributionArchive::verify_extracted(&root)?,
            release.manifest
        );
        for dir in ["bin", "lib", "conf", "examples", "log"] {
            assert!(root.join(dir).is_dir(), "missing {dir}");
        }
        assert_eq!(fs::read_dir(root.join("log"))?.count(), 0);
        assert_eq!(fs::read_to_string(root.join("VERSION"))?.trim(), "2.0.0");
        assert_eq!(
            fs::read_to_string(root.join("examples/hello.sql"))?.trim(),
            "SELECT 1;"
        );
        assert_eq!(release.manifest.scripts.len(), SCRIPTS.len());
        for script in SCRIPTS {
            let path = root.join("bin").join(script);
            let relative = format!("bin/{script}");
            let entry = release
                .manifest
                .files
                .iter()
                .find(|e| e.path == relative)
                .unwrap();
            assert!(entry.executable);
            assert_eq!(entry.size_bytes, fs::metadata(&path)?.len());
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                assert_ne!(fs::metadata(&path)?.permissions().mode() & 0o100, 0);
            }
            let text = fs::read_to_string(&path)?;
            assert!(text.starts_with("#!/usr/bin/env bash\nset -euo pipefail\n"));
            let syntax = Command::new("bash")
                .env_remove("BASH_ENV")
                .arg("-n")
                .arg(&path)
                .output()?;
            assert!(syntax.status.success(), "{script}: {syntax:?}");
        }
        // Change a byte without changing the length to exercise checksum verification.
        fs::write(root.join("examples/hello.sql"), "SELECT 2;\n")?;
        let error = DistributionArchive::verify_extracted(&root).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Io);
        assert!(error.message.contains("checksum") && error.message.contains("hello.sql"));
        release.manifest.verify_directory(&release.root_dir)?;
        Ok(())
    })
}

#[test]
fn native_and_flink_settings_agree_including_quoted_overrides() -> TestResult {
    with_workspace(|workspace| {
        let note = "first: \"quoted\" # value\nrest.port: 1";
        let config = DistributionConfig {
            config_overrides: BTreeMap::from([
                ("rest.port".into(), "9123".into()),
                ("taskmanager.numberOfTaskSlots".into(), "4".into()),
                ("cluster.serve".into(), "true".into()),
                ("pipeline.name".into(), note.into()),
            ]),
            ..Default::default()
        };
        let root = workspace.path().join("release");
        let release = DistributionBuilder::new(config.clone()).assemble(&root)?;
        let yaml = read_settings(root.join("conf/config.yaml"))?;
        let path = root.join("conf/config.toml");
        let toml: BTreeMap<String, String> = toml::from_str(&fs::read_to_string(&path)?)?;
        assert_eq!(yaml, toml);
        let native = Configuration::load_toml(path)?;
        for (key, value) in &yaml {
            assert_eq!(native.get_string(key), Some(value.as_str()), "{key}");
        }
        assert_eq!(native.get_string("pipeline.name"), Some(note));
        assert_eq!(
            native.get_string("jobmanager.rpc.address"),
            Some("127.0.0.1")
        );
        assert_eq!(native.get_u64("jobmanager.rpc.port")?, Some(6123));
        assert_eq!(native.get_u64("rest.port")?, Some(9123));
        assert_eq!(native.get_usize("taskmanager.numberOfTaskSlots")?, Some(4));
        assert_eq!(native.get_bool("cluster.serve")?, Some(true));
        assert_eq!(
            native.get_string("execution.checkpointing.interval"),
            Some("3min")
        );

        let mut invalid = config;
        invalid.overwrite = true;
        invalid
            .config_overrides
            .insert("bad..key".into(), "value".into());
        let error = DistributionBuilder::new(invalid)
            .assemble(&root)
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Config);
        assert_eq!(DistributionManifest::read_from(&root)?, release.manifest);
        release.manifest.verify_directory(root)?;
        Ok(())
    })
}

#[cfg(unix)]
#[test]
fn start_and_stop_manage_both_processes_and_forward_the_native_config() -> TestResult {
    with_workspace(|workspace| {
        // The probes log their invocation and stay alive until the real launchers stop them.
        let probe = r#"#!/usr/bin/env bash
printf '%s\n' "$0" "$FLINK_HOME" "$FLINK_CONF_DIR" "$@"
exec sleep 30
"#;
        let programs = ["flink-jobmanager", "flink-taskmanager"];
        for program in programs {
            workspace.write_file(format!("native/{program}"), probe)?;
        }
        let config = DistributionConfig {
            binary_source_dir: Some(workspace.path().join("native")),
            required_binaries: programs.map(String::from).into(),
            ..Default::default()
        };
        let dist = DistributionBuilder::new(config).assemble(workspace.path().join("release"))?;
        let root = &dist.root_dir;
        assert_eq!(dist.manifest.binaries, programs);
        let running = RunningManagers::start(root, &["--label", "one argument"])?;
        for program in programs {
            let script = format!("{}.sh", program.strip_prefix("flink-").unwrap());
            let status = launcher(root, &script).arg("status").output()?;
            assert!(status.status.success(), "{status:?}");
            let pid = fs::read_to_string(root.join(format!("log/{program}.pid")))?;
            assert!(pid.trim().parse::<u32>()? > 1);
            assert!(String::from_utf8(status.stdout)?.contains(pid.trim()));
            let log = fs::read_to_string(root.join(format!("log/{program}.log")))?;
            let home = root.display();
            assert_eq!(log, format!("{home}/lib/{program}\n{home}\n{home}/conf\n--serve\n{home}/conf/config.toml\n--label\none argument\n"));
        }
        running.stop()?;
        for program in programs {
            let script = format!("{}.sh", program.strip_prefix("flink-").unwrap());
            let status = launcher(root, &script).arg("status").output()?;
            assert_eq!(status.status.code(), Some(1));
            assert!(String::from_utf8(status.stdout)?.contains("is stopped"));
            for suffix in ["pid", "pid.start", "pid.lock"] {
                assert!(!root.join(format!("log/{program}.{suffix}")).try_exists()?);
            }
        }
        assert!(launcher(root, "stop-cluster.sh").output()?.status.success());
        Ok(())
    })
}
