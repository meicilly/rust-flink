use flink_quickstart::{
    GeneratedProject, QuickstartConfig, QuickstartGenerator, QuickstartTemplate,
};
use rh_common_error::ErrorCode;
use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process,
    sync::atomic::{AtomicUsize, Ordering},
};

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        loop {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = env::temp_dir().join(format!("flink-quickstart-{}-{id}", process::id()));
            match fs::create_dir(&path) {
                Ok(()) => return Self(path),
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("failed to create {}: {err}", path.display()),
            }
        }
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn check_project(template: QuickstartTemplate, workspace: Option<&Path>) {
    let temp = TempDir::new();
    let root = temp.0.join("jobs/fruit-sales");
    let mut config = QuickstartConfig::new("fruit-sales", template).with_version("2.1.0-rc.3+test");
    if let Some(path) = workspace {
        config = config.with_rust_flink_workspace(path);
    }
    let preview = QuickstartGenerator::render_files(&config).unwrap();
    assert!(!root.exists());
    let project = QuickstartGenerator::generate(&config, &root).unwrap();
    assert_eq!(project.root_dir, root);
    assert_eq!(project.package_name, config.package_name);
    assert_eq!(project.version, config.version);
    assert_eq!(project.template, template);
    assert_eq!(project.files.len(), 4);
    assert_eq!(preview.len(), 4);
    for (name, path) in [
        ("Cargo.toml", project.manifest_path()),
        ("src/main.rs", project.main_rs_path()),
        ("conf/config.yaml", project.config_yaml_path()),
        ("README.md", project.readme_path()),
    ] {
        assert_eq!(path, root.join(name));
        assert!(project.files.contains(&PathBuf::from(name)));
        let contents = fs::read_to_string(path).unwrap();
        assert!(!contents.trim().is_empty(), "{name}");
        assert_eq!(contents, preview[name]);
    }
    let json = serde_json::to_string(&project).unwrap();
    assert_eq!(
        serde_json::from_str::<GeneratedProject>(&json).unwrap(),
        project
    );

    let manifest: toml::Table = toml::from_str(&preview["Cargo.toml"]).unwrap();
    let package = &manifest["package"];
    assert_eq!(package["name"].as_str(), Some("fruit-sales"));
    assert_eq!(package["version"].as_str(), Some("2.1.0-rc.3+test"));
    assert_eq!(package["edition"].as_str(), Some("2021"));
    assert_eq!(
        package["description"].as_str(),
        Some(template.description())
    );
    let dependencies = manifest["dependencies"].as_table().unwrap();
    let expected: &[&str] = match template {
        QuickstartTemplate::DataStreamV2 => &["flink-datastream", "rh-common-error"],
        QuickstartTemplate::TableSql => {
            &["flink-table-api", "flink-table-common", "rh-common-error"]
        }
    };
    assert_eq!(dependencies.len(), expected.len());
    for &name in expected {
        let source = &dependencies[name];
        if let Some(path) = workspace {
            let expected = path.join("crates").join(name);
            assert_eq!(source["path"].as_str(), expected.to_str());
        } else {
            assert_eq!(source.as_str(), Some(env!("CARGO_PKG_VERSION")));
        }
    }

    let main = &preview["src/main.rs"];
    assert!(main.contains("fn main() -> Result<()>"));
    assert!(main.trim_end().ends_with("Ok(())\n}"));
    let calls: &[&str] = match template {
        QuickstartTemplate::DataStreamV2 => &[
            "use flink_datastream::*",
            "ExecutionEnvironment::new()",
            ".from_collection(",
            ".key_by(",
            ".reduce(",
            ".collect()?",
            "println!(",
        ],
        QuickstartTemplate::TableSql => &[
            "use flink_table_api::*",
            "TableEnvironment::new()",
            "Schema::new(",
            "Column::new(",
            "LogicalType::",
            "RowData::insert(",
            "FieldValue::",
            ".from_values(",
            ".filter(col(",
            "lit(",
            ".select(",
            ".execute()",
            "result.print()",
        ],
    };
    for &call in calls {
        assert!(main.contains(call), "missing {call} in {template}");
    }

    let yaml = &preview["conf/config.yaml"];
    for setting in [
        r#"pipeline.name: "fruit-sales""#,
        "jobmanager.rpc.address: localhost",
        "rest.port: 8081",
        "parallelism.default: 1",
        "execution.checkpointing.interval: 30s",
    ] {
        assert!(
            yaml.lines().any(|line| line == setting),
            "missing {setting}"
        );
    }
    assert!(yaml.contains(template.as_str()));
    let readme = &preview["README.md"];
    for text in [
        "# fruit-sales",
        template.as_str(),
        "Cargo.toml",
        "src/main.rs",
        "conf/config.yaml",
        "README.md",
        "cargo build",
        "cargo run",
    ] {
        assert!(readme.contains(text), "missing {text} in README");
    }
}

#[test]
fn datastream_project_with_registry_and_workspace_dependencies() {
    check_project(QuickstartTemplate::DataStreamV2, None);
    check_project(
        QuickstartTemplate::DataStreamV2,
        Some(Path::new("/opt/rust-flink")),
    );
}

#[test]
fn table_project_with_registry_and_escaped_workspace_dependencies() {
    check_project(QuickstartTemplate::TableSql, None);
    check_project(
        QuickstartTemplate::TableSql,
        Some(Path::new(r#"../Alice's "Flink" \开发"#)),
    );
}

#[test]
fn invalid_input_is_rejected_before_creating_the_target() {
    let temp = TempDir::new();
    let root = temp.0.join("missing");
    for config in [
        QuickstartConfig::new("../sales", QuickstartTemplate::DataStreamV2),
        QuickstartConfig::new("type", QuickstartTemplate::TableSql),
        QuickstartConfig::new("sales", QuickstartTemplate::TableSql).with_version("1.2.3\n"),
    ] {
        assert!(QuickstartGenerator::render_files(&config).is_err());
        let error = QuickstartGenerator::generate(&config.with_overwrite(true), &root).unwrap_err();
        assert_eq!(error.code(), ErrorCode::Config);
        assert!(!root.exists());
    }
}

#[test]
fn existing_empty_directory_is_accepted() {
    let temp = TempDir::new();
    let config = QuickstartConfig::new("sales", QuickstartTemplate::DataStreamV2);
    let project = QuickstartGenerator::generate(&config, &temp.0).unwrap();
    assert!(project.manifest_path().is_file());
    assert_eq!(project.version, "0.1.0");
}

#[test]
fn nonempty_directory_is_untouched_by_default() {
    let temp = TempDir::new();
    let marker = temp.0.join(".keep");
    fs::write(&marker, "keep this").unwrap();
    let config = QuickstartConfig::new("sales", QuickstartTemplate::DataStreamV2);
    let error = QuickstartGenerator::generate(&config, &temp.0).unwrap_err();
    assert_eq!(error.code(), ErrorCode::Config);
    assert!(error.message.contains("not empty"));
    assert_eq!(fs::read_dir(&temp.0).unwrap().count(), 1);
    assert_eq!(fs::read_to_string(marker).unwrap(), "keep this");
}

#[test]
fn overwrite_replaces_only_the_four_template_files() {
    let temp = TempDir::new();
    let initial = QuickstartConfig::new("old-job", QuickstartTemplate::DataStreamV2);
    let old = QuickstartGenerator::generate(&initial, &temp.0).unwrap();
    let keep = temp.0.join("src/keep.rs");
    fs::write(&keep, "// user code").unwrap();
    let next = QuickstartConfig::new("new-job", QuickstartTemplate::TableSql);
    assert!(QuickstartGenerator::generate(&next, &temp.0).is_err());
    for (name, contents) in QuickstartGenerator::render_files(&initial).unwrap() {
        assert_eq!(fs::read_to_string(temp.0.join(name)).unwrap(), contents);
    }
    let next = next.with_overwrite(true);
    let new = QuickstartGenerator::generate(&next, &temp.0).unwrap();
    assert_eq!(new.files, old.files);
    for (name, contents) in QuickstartGenerator::render_files(&next).unwrap() {
        assert_eq!(fs::read_to_string(temp.0.join(name)).unwrap(), contents);
    }
    assert_eq!(fs::read_to_string(keep).unwrap(), "// user code");
}

#[test]
fn file_target_is_rejected_even_with_overwrite() {
    let temp = TempDir::new();
    let path = temp.0.join("file");
    fs::write(&path, "original").unwrap();
    for overwrite in [false, true] {
        let config =
            QuickstartConfig::new("sales", QuickstartTemplate::TableSql).with_overwrite(overwrite);
        let error = QuickstartGenerator::generate(&config, &path).unwrap_err();
        assert!(error.message.contains("not a directory"));
        assert_eq!(fs::read_to_string(&path).unwrap(), "original");
    }
}

#[test]
fn conflicting_output_types_are_detected_before_overwriting() {
    let temp = TempDir::new();
    let manifest = temp.0.join("Cargo.toml");
    fs::write(&manifest, "preserve").unwrap();
    fs::create_dir_all(temp.0.join("src/main.rs")).unwrap();
    let config = QuickstartConfig::new("sales", QuickstartTemplate::TableSql).with_overwrite(true);
    let error = QuickstartGenerator::generate(&config, &temp.0).unwrap_err();
    assert!(error.message.contains("not a regular file"));
    assert_eq!(fs::read_to_string(manifest).unwrap(), "preserve");
    assert!(!temp.0.join("conf").exists());
}

#[cfg(unix)]
#[test]
fn overwrite_does_not_follow_symlinks() {
    use std::os::unix::fs::symlink;

    let temp = TempDir::new();
    let outside = TempDir::new();
    let file = outside.0.join("main.rs");
    fs::write(&file, "preserve").unwrap();
    let config = QuickstartConfig::new("sales", QuickstartTemplate::TableSql).with_overwrite(true);
    symlink(&outside.0, temp.0.join("src")).unwrap();
    assert!(QuickstartGenerator::generate(&config, &temp.0).is_err());
    fs::remove_file(temp.0.join("src")).unwrap();
    symlink(&file, temp.0.join("README.md")).unwrap();
    assert!(QuickstartGenerator::generate(&config, &temp.0).is_err());
    assert_eq!(fs::read_to_string(file).unwrap(), "preserve");
    assert!(!temp.0.join("Cargo.toml").exists());
}
