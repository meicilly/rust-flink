use flink_dist::{
    DistributionArchive, DistributionBuilder, DistributionConfig, DistributionManifest,
};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
};

const SCRIPTS: [&str; 7] = [
    "start-cluster.sh",
    "stop-cluster.sh",
    "jobmanager.sh",
    "taskmanager.sh",
    "flink",
    "sql-client.sh",
    "sql-gateway.sh",
];

struct Fixture(PathBuf);

impl Fixture {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let id = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("dist test {}-{id}", std::process::id()));
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.join(name)
    }

    fn file(&self, name: &str, data: impl AsRef<[u8]>) -> PathBuf {
        let path = self.path(name);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(&path, data).unwrap();
        path
    }

    fn assemble(&self) -> Result<PathBuf> {
        Ok(DistributionBuilder::default()
            .assemble(self.path("release"))?
            .root_dir)
    }

    fn launcher(&self, name: &str) -> Command {
        let mut cmd = Command::new(self.path("release/bin").join(name));
        cmd.current_dir(&self.0)
            .env_remove("FLINK_HOME")
            .env_remove("FLINK_BIN_DIR")
            .env_remove("FLINK_CONF_DIR")
            .env("FLINK_LOG_DIR", self.path("custom logs"))
            .env("FLINK_PID_DIR", self.path("custom pids"));
        cmd
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if self.path("custom pids").exists() {
            let _ = self.launcher("stop-cluster.sh").output();
        }
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn success(command: &mut Command) -> String {
    let output = command.output().unwrap();
    assert!(output.status.success(), "{command:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap()
}

fn failure(command: &mut Command) -> Output {
    let output = command.output().unwrap();
    assert!(!output.status.success(), "{command:?}: {output:?}");
    output
}

#[cfg(unix)]
fn assert_mode(path: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    assert_eq!(
        fs::metadata(path).unwrap().permissions().mode() & 0o777,
        mode,
        "{}",
        path.display()
    );
}

#[test]
fn default_layout_scripts_and_manifest() -> Result<()> {
    let temp = Fixture::new();
    let target = temp.path("release");
    fs::create_dir(&target)?;
    let dist = DistributionBuilder::default().assemble(&target)?;
    assert_eq!(dist.root_dir, target);
    for dir in ["bin", "conf", "lib", "examples", "log"] {
        assert!(target.join(dir).is_dir(), "{dir}");
    }
    assert_eq!(fs::read_dir(target.join("log"))?.count(), 0);
    assert_eq!(fs::read_dir(target.join("bin"))?.count(), SCRIPTS.len());
    assert!(target.join("lib/README.txt").is_file());
    assert!(target.join("examples/README.txt").is_file());
    assert_eq!(
        fs::read_to_string(target.join("examples/hello.sql"))?,
        "SELECT 1;\n"
    );
    assert_eq!(fs::read_to_string(target.join("VERSION"))?, "2.0.0\n");

    let json = fs::read(target.join("manifest.json"))?;
    let manifest: DistributionManifest = serde_json::from_slice(&json).unwrap();
    assert_eq!(manifest, dist.manifest);
    assert_eq!(manifest.name, "rust-flink");
    assert_eq!(manifest.version, "2.0.0");
    assert_eq!(manifest.flink_compat_version, "2.0.0");
    assert_eq!(manifest.rust_flink_version, env!("CARGO_PKG_VERSION"));
    assert_eq!(manifest.root_dir_name, "release");
    assert!(manifest.created_at_epoch_secs > 0);
    assert_eq!(manifest.scripts, SCRIPTS);
    assert!(manifest.binaries.is_empty());
    assert_eq!(manifest.files.len(), SCRIPTS.len() + 6);
    for file in &manifest.files {
        assert!(!Path::new(&file.path).is_absolute());
        assert_eq!(
            fs::metadata(target.join(&file.path))?.len(),
            file.size_bytes
        );
        assert_eq!(file.crc32.len(), 8);
        assert!(u32::from_str_radix(&file.crc32, 16).is_ok());
        assert_eq!(file.executable, file.path.starts_with("bin/"));
    }
    for name in SCRIPTS {
        let path = target.join("bin").join(name);
        #[cfg(unix)]
        assert_mode(&path, 0o755);
        let script = fs::read_to_string(&path)?;
        assert!(script.starts_with("#!/usr/bin/env bash\nset -euo pipefail\n"));
        for var in [
            "FLINK_HOME",
            "FLINK_CONF_DIR",
            "FLINK_LOG_DIR",
            "FLINK_PID_DIR",
            "FLINK_BIN_DIR",
        ] {
            assert!(script.contains(var), "{name} must support {var}");
        }
        success(Command::new("bash").arg("-n").arg(&path));
    }
    assert_eq!(DistributionArchive::verify_extracted(target)?, manifest);
    Ok(())
}

#[test]
fn flink_settings_and_native_cluster_settings_agree() -> Result<()> {
    let temp = Fixture::new();
    let config = DistributionConfig {
        distribution_name: "custom-flink".into(),
        version: "2.0.1-rc.2".into(),
        config_overrides: BTreeMap::from([
            ("rest.port".into(), "9000".into()),
            ("taskmanager.numberOfTaskSlots".into(), "4".into()),
            ("execution.checkpointing.interval".into(), "20 s".into()),
            (
                "custom.option".into(),
                "a: b # 'quoted'\nsecond line".into(),
            ),
        ]),
        ..Default::default()
    };
    let dist = DistributionBuilder::new(config).assemble(temp.path("release"))?;
    assert_eq!(dist.manifest.name, "custom-flink");
    assert_eq!(dist.manifest.version, "2.0.1-rc.2");
    let yaml = fs::read_to_string(dist.root_dir.join("conf/config.yaml"))?;
    let native = Configuration::load_toml(dist.root_dir.join("conf/config.toml"))?;
    for line in [
        "jobmanager.rpc.address: 127.0.0.1",
        "jobmanager.rpc.port: 6123",
        "rest.address: 127.0.0.1",
        "rest.port: 9000",
        "taskmanager.numberOfTaskSlots: 4",
        "parallelism.default: 1",
        "state.backend.type: hashmap",
        "execution.checkpointing.interval: \"20 s\"",
        "custom.option: \"a: b # 'quoted'\\nsecond line\"",
    ] {
        assert!(
            yaml.lines().any(|s| s == line),
            "{line} missing from {yaml}"
        );
    }
    assert_eq!(yaml.lines().count(), 9);
    assert_eq!(native.get_u64("rest.port")?, Some(9000));
    assert_eq!(native.get_u64("taskmanager.numberOfTaskSlots")?, Some(4));
    assert_eq!(
        native.get_string("custom.option"),
        Some("a: b # 'quoted'\nsecond line")
    );
    Ok(())
}

#[test]
fn tar_round_trip_includes_binaries_extra_files_and_empty_log() -> Result<()> {
    let temp = Fixture::new();
    temp.file("prebuilt/flink-yarn-am", b"\0binary\xff");
    temp.file("prebuilt/flink", "#!/bin/sh\necho native\n");
    temp.file("prebuilt/other-tool", "included");
    temp.file("prebuilt/other-tool.d", "not a binary");
    let config = DistributionConfig {
        binary_source_dir: Some(temp.path("prebuilt")),
        required_binaries: vec!["flink".into(), "other-tool".into()],
        extra_lib_files: vec![temp.file("input/my lib.so", b"123456789")],
        extra_example_files: vec![temp.file("input/query.sql", "SELECT 2;\n")],
        ..Default::default()
    };
    let dist = DistributionBuilder::new(config).assemble(temp.path("--test release"))?;
    assert_eq!(
        dist.manifest.binaries,
        ["flink", "flink-yarn-am", "other-tool"]
    );
    let file = dist
        .manifest
        .files
        .iter()
        .find(|f| f.path == "lib/my lib.so")
        .unwrap();
    assert_eq!(file.crc32, "cbf43926");
    let archive = temp.path("output dir/--flink release.tar.gz");
    let info = DistributionArchive::pack_tar_gz(&dist.root_dir, &archive)?;
    assert_eq!(info.archive_path, archive);
    assert_eq!(info.root_dir_name, "--test release");
    assert_eq!(info.size_bytes, fs::metadata(&archive)?.len());
    assert!(info.size_bytes > 0);
    assert_eq!(&fs::read(&archive)?[..2], b"\x1f\x8b");
    let dest = temp.path("unpacked");
    fs::create_dir(&dest)?;
    let extracted = DistributionArchive::extract_tar_gz(&archive, &dest)?;
    assert_eq!(extracted, dest.join("--test release"));
    assert_eq!(
        DistributionArchive::verify_extracted(&extracted)?,
        dist.manifest
    );
    assert_eq!(
        fs::read(extracted.join("lib/flink-yarn-am"))?,
        b"\0binary\xff"
    );
    assert_eq!(
        fs::read(extracted.join("examples/query.sql"))?,
        b"SELECT 2;\n"
    );
    assert!(!extracted.join("lib/other-tool.d").exists());
    assert_eq!(fs::read_dir(extracted.join("log"))?.count(), 0);
    #[cfg(unix)]
    for name in [
        "lib/flink",
        "lib/flink-yarn-am",
        "lib/other-tool",
        "bin/flink",
    ] {
        assert_mode(&extracted.join(name), 0o755);
    }
    assert!(DistributionArchive::extract_tar_gz(archive, dest).is_err());
    dist.manifest.verify_directory(extracted)?;
    Ok(())
}

#[test]
fn missing_required_binary_and_invalid_sources_fail_without_replacing_target() -> Result<()> {
    let temp = Fixture::new();
    let marker = temp.file("release/keep", "original");
    temp.file("native/flink", "present");
    let mut config = DistributionConfig {
        binary_source_dir: Some(temp.path("native")),
        required_binaries: vec!["flink-jobmanager".into()],
        overwrite: true,
        ..Default::default()
    };
    let target = temp.path("release");
    assert_eq!(config.validate().unwrap_err().code(), ErrorCode::Io);
    let error = DistributionBuilder::new(config.clone())
        .assemble(&target)
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Io);
    assert!(error.message.contains("flink-jobmanager"));
    assert_eq!(fs::read_to_string(&marker)?, "original");
    config.required_binaries = vec!["../secret".into()];
    assert!(config.validate().is_err());
    config.required_binaries = vec!["flink".into()];
    config.binary_source_dir = None;
    assert!(config.validate().is_err());
    config.binary_source_dir = Some(temp.path("missing"));
    assert!(config.validate().is_err());
    assert_eq!(fs::read_to_string(marker)?, "original");
    Ok(())
}

#[test]
fn overwrite_is_explicit_and_replaces_the_whole_tree() -> Result<()> {
    let temp = Fixture::new();
    let old = temp.file("release/obsolete", "user data");
    let target = temp.path("release");
    assert!(DistributionBuilder::default().assemble(&target).is_err());
    assert_eq!(fs::read_to_string(&old)?, "user data");
    let config = DistributionConfig {
        overwrite: true,
        ..Default::default()
    };
    DistributionBuilder::new(config).assemble(&target)?;
    assert!(!old.exists());
    DistributionArchive::verify_extracted(target)?;
    Ok(())
}

#[test]
fn extra_files_cannot_overwrite_each_other_or_generated_assets() {
    let temp = Fixture::new();
    let one = temp.file("a/my.so", "one");
    let two = temp.file("b/my.so", "two");
    for config in [
        DistributionConfig {
            extra_lib_files: vec![one, two],
            ..Default::default()
        },
        DistributionConfig {
            extra_example_files: vec![temp.file("a/hello.sql", "other")],
            ..Default::default()
        },
        DistributionConfig {
            extra_lib_files: vec![temp.file("a/flink", "other")],
            ..Default::default()
        },
        DistributionConfig {
            extra_lib_files: vec![temp.path("missing")],
            ..Default::default()
        },
    ] {
        assert!(DistributionBuilder::new(config)
            .assemble(temp.path("release"))
            .is_err());
        assert!(!temp.path("release").exists());
    }
}
#[test]
fn verification_distinguishes_same_size_corruption_truncation_and_missing_files() -> Result<()> {
    let temp = Fixture::new();
    let root = temp.assemble()?;
    let manifest = DistributionManifest::read_from(&root)?;
    let path = root.join("examples/hello.sql");
    fs::write(&path, "SELECT 2;\n")?;
    let error = manifest.verify_directory(&root).unwrap_err();
    assert!(error.message.contains("checksum") && error.message.contains("hello.sql"));
    assert!(DistributionArchive::pack_tar_gz(&root, temp.path("broken.tar.gz")).is_err());
    fs::write(&path, "short")?;
    assert!(DistributionArchive::verify_extracted(&root)
        .unwrap_err()
        .message
        .contains("size mismatch"));
    fs::remove_file(&path)?;
    let error = DistributionArchive::verify_extracted(&root).unwrap_err();
    assert!(error.message.contains("missing") && error.message.contains("hello.sql"));
    Ok(())
}

#[test]
fn mandatory_files_and_directories_cannot_be_omitted_from_the_manifest() -> Result<()> {
    for path in [
        "bin/start-cluster.sh",
        "conf/config.yaml",
        "VERSION",
        "log",
        "lib",
    ] {
        let temp = Fixture::new();
        let root = temp.assemble()?;
        let mut manifest = DistributionManifest::read_from(&root)?;
        if root.join(path).is_dir() {
            fs::remove_dir_all(root.join(path))?;
        } else {
            fs::remove_file(root.join(path))?;
        }
        manifest.files.retain(|f| !f.path.starts_with(path));
        fs::write(
            root.join("manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )?;
        assert!(
            DistributionArchive::verify_extracted(&root).is_err(),
            "{path}"
        );
    }
    Ok(())
}

#[test]
fn rejects_invalid_manifest_paths_duplicates_and_untracked_files() -> Result<()> {
    let temp = Fixture::new();
    let root = temp.assemble()?;
    let manifest = DistributionManifest::read_from(&root)?;
    for path in ["../outside", "/etc/passwd", "conf/../VERSION", "bin//flink"] {
        let mut changed = manifest.clone();
        changed.files[0].path = path.into();
        assert!(changed.verify_directory(&root).is_err(), "{path}");
    }
    let mut duplicate = manifest.clone();
    duplicate.files.push(duplicate.files[0].clone());
    assert!(duplicate.verify_directory(&root).is_err());
    let mut omitted = manifest.clone();
    omitted.files.pop();
    assert!(omitted.verify_directory(&root).is_err());
    let mut downgraded = manifest.clone();
    downgraded
        .files
        .iter_mut()
        .find(|f| f.path == "bin/flink")
        .unwrap()
        .executable = false;
    assert!(downgraded.verify_directory(&root).is_err());
    temp.file("release/lib/untracked", "untracked");
    assert!(manifest.verify_directory(root).is_err());
    Ok(())
}

#[cfg(unix)]
#[test]
fn verifies_execute_bits_of_both_scripts_and_native_programs() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let temp = Fixture::new();
    temp.file("native/flink", "dummy");
    let dist = DistributionBuilder::new(DistributionConfig {
        binary_source_dir: Some(temp.path("native")),
        ..Default::default()
    })
    .assemble(temp.path("release"))?;
    for name in ["bin/flink", "lib/flink"] {
        let path = dist.root_dir.join(name);
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644))?;
        let error = DistributionArchive::verify_extracted(&dist.root_dir).unwrap_err();
        assert!(error.message.contains("executable") && error.message.contains(name));
        fs::set_permissions(path, fs::Permissions::from_mode(0o755))?;
    }
    Ok(())
}

#[test]
fn pack_requires_a_valid_manifest_and_separate_output() -> Result<()> {
    let temp = Fixture::new();
    let root = temp.assemble()?;
    assert!(DistributionArchive::pack_tar_gz(&root, root.join("flink.tar.gz")).is_err());
    assert!(
        DistributionArchive::pack_tar_gz(&root, root.join("out/nested/release.tar.gz")).is_err()
    );
    assert!(!root.join("out").exists());
    DistributionArchive::verify_extracted(&root)?;
    let archive = temp.file("flink.tar.gz", "previous archive");
    let path = root.join("manifest.json");
    fs::write(&path, b"{ invalid")?;
    assert_eq!(
        DistributionArchive::pack_tar_gz(&root, &archive)
            .unwrap_err()
            .code(),
        ErrorCode::Serialization
    );
    fs::remove_file(&path)?;
    assert_eq!(
        DistributionArchive::pack_tar_gz(&root, &archive)
            .unwrap_err()
            .code(),
        ErrorCode::Io
    );
    assert_eq!(fs::read_to_string(archive)?, "previous archive");
    Ok(())
}

#[test]
fn missing_corrupt_and_invalid_archives_leave_destination_clean() -> Result<()> {
    let temp = Fixture::new();
    let dest = temp.path("dest");
    fs::create_dir(&dest)?;
    let archive = temp.path("broken.tar.gz");
    assert_eq!(
        DistributionArchive::extract_tar_gz(&archive, &dest)
            .unwrap_err()
            .code(),
        ErrorCode::Io
    );
    fs::write(&archive, b"not a gzip archive")?;
    assert!(DistributionArchive::extract_tar_gz(&archive, &dest).is_err());
    let root = temp.assemble()?;
    let info = DistributionArchive::pack_tar_gz(&root, &archive)?;
    fs::File::options()
        .write(true)
        .open(&archive)?
        .set_len(info.size_bytes / 2)?;
    assert!(DistributionArchive::extract_tar_gz(&archive, &dest).is_err());
    fs::write(root.join("examples/hello.sql"), "SELECT 9;\n")?;
    success(
        Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(&temp.0)
            .arg("release"),
    );
    let error = DistributionArchive::extract_tar_gz(&archive, &dest).unwrap_err();
    assert!(error.message.contains("checksum"), "{error}");
    assert_eq!(fs::read_dir(dest)?.count(), 0);
    Ok(())
}

#[test]
fn multiple_archive_roots_are_rejected() -> Result<()> {
    let temp = Fixture::new();
    temp.assemble()?;
    temp.file("extra", "unrelated");
    let archive = temp.path("multiple.tar.gz");
    success(
        Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(&temp.0)
            .args(["release", "extra"]),
    );
    let error = DistributionArchive::extract_tar_gz(archive, temp.path("dest")).unwrap_err();
    assert!(error.message.contains("single root"));
    assert!(!temp.path("dest").exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn symlinks_are_rejected_in_targets_payloads_and_archives() -> Result<()> {
    use std::os::unix::fs::symlink;
    let temp = Fixture::new();
    let root = temp.assemble()?;
    symlink(&root, temp.path("alias"))?;
    let builder = DistributionBuilder::new(DistributionConfig {
        overwrite: true,
        ..Default::default()
    });
    assert!(builder.assemble(temp.path("alias")).is_err());
    let config = root.join("conf/config.yaml");
    fs::rename(&config, temp.path("outside"))?;
    symlink(temp.path("outside"), &config)?;
    assert!(DistributionArchive::verify_extracted(&root).is_err());
    let archive = temp.path("link.tar.gz");
    success(
        Command::new("tar")
            .arg("-czf")
            .arg(&archive)
            .arg("-C")
            .arg(&temp.0)
            .arg("release"),
    );
    let error = DistributionArchive::extract_tar_gz(archive, temp.path("dest")).unwrap_err();
    assert!(error.message.contains("regular files"));
    assert!(!temp.path("dest").exists());
    Ok(())
}

#[cfg(unix)]
#[test]
fn launchers_preserve_arguments_environment_and_exit_status() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let temp = Fixture::new();
    let print_args = r#"#!/usr/bin/env bash
printf '%s\n' "${0##*/}" "$FLINK_HOME" "$FLINK_CONF_DIR" "$FLINK_LOG_DIR" "$FLINK_PID_DIR" "$@"
"#;
    for name in [
        "flink",
        "flink-sql-client",
        "flink-sql-gateway",
        "flink-jobmanager",
        "flink-taskmanager",
    ] {
        temp.file(&format!("native/{name}"), print_args);
    }
    let config = DistributionConfig {
        binary_source_dir: Some(temp.path("native")),
        ..Default::default()
    };
    let dist = DistributionBuilder::new(config).assemble(temp.path("release"))?;
    let home = dist.root_dir.display();
    std::os::unix::fs::symlink("release/bin/flink", temp.path("linked-cli"))?;
    let out = success(
        Command::new(temp.path("linked-cli"))
            .env_remove("FLINK_HOME")
            .env_remove("FLINK_BIN_DIR")
            .arg("list"),
    );
    assert!(out.starts_with(&format!("flink\n{home}\n")));
    for (script, expected) in [
        ("flink", "flink"),
        ("sql-client.sh", "flink-sql-client"),
        ("sql-gateway.sh", "flink-sql-gateway"),
    ] {
        let stdout = success(
            temp.launcher(script)
                .args(["hello world", "--", "$literal", ""]),
        );
        assert_eq!(stdout, format!("{expected}\n{home}\n{home}/conf\n{}/custom logs\n{}/custom pids\nhello world\n--\n$literal\n\n",
            temp.0.display(), temp.0.display()));
    }
    for name in ["jobmanager", "taskmanager"] {
        let out = success(temp.launcher(&format!("{name}.sh")).args([
            "start-foreground",
            "--rest-addr",
            "127.0.0.1:0",
        ]));
        assert!(out.starts_with(&format!("flink-{name}\n")));
        assert!(
            out.ends_with(&format!(
                "--serve\n{home}/conf/config.toml\n--rest-addr\n127.0.0.1:0\n"
            )),
            "{out}"
        );
    }
    let external = temp.file(
        "external/flink",
        "#!/bin/sh\necho \"$FLINK_HOME $FLINK_CONF_DIR\"\nexit 42\n",
    );
    fs::set_permissions(&external, fs::Permissions::from_mode(0o755))?;
    let out = failure(
        temp.launcher("flink")
            .env("FLINK_BIN_DIR", temp.path("external"))
            .env("FLINK_HOME", "/custom/home")
            .env("FLINK_CONF_DIR", "/custom/conf"),
    );
    assert_eq!(out.status.code(), Some(42));
    assert_eq!(out.stdout, b"/custom/home /custom/conf\n");
    Ok(())
}

#[cfg(unix)]
#[test]
fn script_only_distribution_resolves_external_binaries_without_self_recursion() -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let temp = Fixture::new();
    temp.assemble()?;
    for script in ["flink", "sql-client.sh", "sql-gateway.sh"] {
        let output = failure(&mut temp.launcher(script));
        assert_eq!(output.status.code(), Some(127));
        assert!(String::from_utf8_lossy(&output.stderr).contains("FLINK_BIN_DIR"));
    }
    let binary = temp.file("external dir/flink", "#!/bin/sh\nprintf '%s' \"$1\"\n");
    fs::set_permissions(binary, fs::Permissions::from_mode(0o755))?;
    let stdout = success(
        temp.launcher("flink")
            .env("FLINK_BIN_DIR", temp.path("external dir"))
            .arg("list"),
    );
    assert_eq!(stdout, "list");
    Ok(())
}

#[cfg(unix)]
const DAEMON: &str = r#"#!/usr/bin/env bash
set -euo pipefail
printf 'serving %s\n' "$@"
trap 'exit 0' TERM
for ((i=0; i<400; i++)); do sleep 0.05; done
"#;

#[cfg(unix)]
#[test]
fn cluster_lifecycle_handles_stale_pids_and_repeated_start_stop() -> Result<()> {
    let temp = Fixture::new();
    for name in ["flink-jobmanager", "flink-taskmanager"] {
        temp.file(&format!("native/{name}"), DAEMON);
    }
    let config = DistributionConfig {
        binary_source_dir: Some(temp.path("native")),
        ..Default::default()
    };
    DistributionBuilder::new(config).assemble(temp.path("release"))?;
    temp.file(
        "custom pids/flink-jobmanager.pid",
        format!("{}\n", std::process::id()),
    );
    temp.file(
        "custom pids/flink-jobmanager.pid.start",
        "wrong birth time\n",
    );
    temp.file("custom pids/flink-taskmanager.pid", "-1\n");
    temp.file("custom pids/flink-taskmanager.pid.start", "malformed\n");
    success(&mut temp.launcher("start-cluster.sh"));
    let mut pids = Vec::new();
    for name in ["jobmanager", "taskmanager"] {
        let path = temp.path(&format!("custom pids/flink-{name}.pid"));
        let pid = fs::read_to_string(&path)?;
        assert_ne!(pid.trim().parse::<u32>().unwrap(), std::process::id());
        let status = success(temp.launcher(&format!("{name}.sh")).arg("status"));
        assert!(status.contains(pid.trim()));
        let log = fs::read_to_string(temp.path(&format!("custom logs/flink-{name}.log")))?;
        assert!(log.contains("serving --serve"));
        assert!(log.contains("release/conf/config.toml"));
        pids.push((path, pid));
    }
    success(&mut temp.launcher("start-cluster.sh"));
    for (path, pid) in &pids {
        assert_eq!(fs::read_to_string(path)?, *pid);
    }
    success(&mut temp.launcher("stop-cluster.sh"));
    success(&mut temp.launcher("stop-cluster.sh"));
    assert_eq!(fs::read_dir(temp.path("custom pids"))?.count(), 0);
    for name in ["jobmanager.sh", "taskmanager.sh"] {
        failure(temp.launcher(name).arg("status"));
    }
    Ok(())
}

#[cfg(unix)]
#[test]
fn taskmanager_startup_failure_rolls_back_only_a_new_jobmanager() -> Result<()> {
    let temp = Fixture::new();
    temp.file("native/flink-jobmanager", DAEMON);
    temp.file("native/flink-taskmanager", "#!/bin/sh\nexit 1\n");
    let config = DistributionConfig {
        binary_source_dir: Some(temp.path("native")),
        ..Default::default()
    };
    DistributionBuilder::new(config).assemble(temp.path("release"))?;
    failure(&mut temp.launcher("start-cluster.sh"));
    assert_eq!(fs::read_dir(temp.path("custom pids"))?.count(), 0);
    success(temp.launcher("jobmanager.sh").arg("start"));
    failure(&mut temp.launcher("start-cluster.sh"));
    success(temp.launcher("jobmanager.sh").arg("status"));
    success(&mut temp.launcher("stop-cluster.sh"));
    Ok(())
}
