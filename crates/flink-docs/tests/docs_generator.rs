use flink_docs::{
    check_drift, generate_docs, scan_config_keys, verify_repo_docs, ConfigOptionsDocGenerator,
    ConnectorFormatDocGenerator, DocsFormat, DriftKind, GenerateOptions, Result,
};
use flink_formats::{CsvOptions, JsonOptions, OrcFormatOptions, ParquetFormatOptions};
use rh_common_config::Configuration;
use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
    sync::atomic::{AtomicU64, Ordering},
    time::{SystemTime, UNIX_EPOCH},
};

const CONFIG: &str = "docs/deployment/config.md";
const CONNECTORS: &str = "docs/connectors/table/overview.md";
const FORMATS: &str = "docs/connectors/table/formats/overview.md";

fn repo() -> &'static Path {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .unwrap()
        .parent()
        .unwrap()
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let name = format!(
            ".docs-test-{}-{}-{}",
            std::process::id(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests")
            .join(name);
        fs::create_dir(&path).unwrap();
        Self(path)
    }

    fn copy_pages(&self) {
        for file in [CONFIG, CONNECTORS, FORMATS] {
            let dest = self.0.join(file);
            fs::create_dir_all(dest.parent().unwrap()).unwrap();
            fs::copy(repo().join(file), dest).unwrap();
        }
    }

    fn command(&self, args: &[&str]) -> Output {
        cli()
            .arg("--output-dir")
            .arg(&self.0)
            .args(args)
            .output()
            .unwrap()
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).unwrap();
    }
}

fn cli() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_flink-docs"));
    cmd.current_dir(repo());
    cmd
}

fn success(output: Output) {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

fn failure(output: Output, expected: &str) {
    assert!(!output.status.success(), "unexpected success");
    let err = String::from_utf8_lossy(&output.stderr);
    assert!(err.contains(expected), "expected {expected:?} in {err:?}");
}

#[test]
fn deterministic_bundle_and_summary_are_consistent() -> Result<()> {
    let bundle = generate_docs(&GenerateOptions::default())?;
    assert_eq!(bundle, generate_docs(&GenerateOptions::default())?);
    let content = |name: &str| {
        &bundle
            .artifacts
            .iter()
            .find(|file| file.path == Path::new(name))
            .unwrap()
            .content
    };
    let config = ConfigOptionsDocGenerator::new()?;
    assert_eq!(content("configuration.md"), &config.to_markdown());
    assert_eq!(content("configuration.json"), &config.to_json()?);
    assert!(config
        .sections
        .windows(2)
        .all(|pair| pair[0].name < pair[1].name));
    assert!(config.sections.iter().all(|section| {
        section
            .options
            .windows(2)
            .all(|pair| pair[0].key < pair[1].key)
    }));
    let index = ConnectorFormatDocGenerator::new().build_index()?;
    assert_eq!(content("connectors-formats.md"), &index.to_markdown());
    assert_eq!(content("connectors-formats.json"), &index.to_json()?);
    let summary: serde_json::Value = serde_json::from_str(content("metadata.json")).unwrap();
    assert_eq!(summary["connector_count"], index.connectors.len());
    assert_eq!(summary["format_count"], index.formats.len());
    assert_eq!(summary["section_count"], config.sections.len());
    assert_eq!(
        summary["option_count"],
        config
            .sections
            .iter()
            .map(|s| s.options.len())
            .sum::<usize>()
    );
    Ok(())
}

#[test]
fn index_contains_every_actual_role_and_declared_option() -> Result<()> {
    let mut registry = Default::default();
    flink_connectors::register_builtin_connector_factories(&mut registry)?;
    flink_formats::register_builtin_format_factories(&mut registry)?;
    let index = ConnectorFormatDocGenerator::new().build_index()?;
    let sources = registry.list_table_source_factories();
    let sinks = registry.list_table_sink_factories();
    assert_eq!(
        index
            .connectors
            .iter()
            .filter(|e| e.table_source)
            .map(|e| &e.identifier)
            .collect::<Vec<_>>(),
        sources.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        index
            .connectors
            .iter()
            .filter(|e| e.table_sink)
            .map(|e| &e.identifier)
            .collect::<Vec<_>>(),
        sinks.iter().collect::<Vec<_>>()
    );
    for entry in &index.connectors {
        if entry.identifier == "socket" {
            assert_eq!(entry.source_type.as_deref(), Some("SocketTextSource"));
            assert!(entry.factory.is_none() && !entry.table_source && !entry.table_sink);
        } else if entry.table_source {
            let factory = registry.discover_table_source_factory(&entry.identifier)?;
            let required = factory
                .required_options()
                .into_iter()
                .map(|opt| opt.key)
                .collect::<BTreeSet<_>>();
            let optional = factory
                .optional_options()
                .into_iter()
                .map(|opt| opt.key)
                .collect::<BTreeSet<_>>();
            assert_eq!(entry.options.len(), required.len() + optional.len());
            for option in &entry.options {
                assert_eq!(required.contains(&option.key), option.required);
                assert_eq!(optional.contains(&option.key), !option.required);
            }
        }
    }
    let markdown = index.to_markdown();
    for name in [
        "SocketTextSource",
        "FileSource",
        "FileSink",
        "DatagenSource",
        "KafkaDynamicTableFactory",
        "HBaseDynamicTableFactory",
        "JdbcDynamicTableFactory",
        "ElasticsearchDynamicTableFactory",
    ] {
        assert!(markdown.contains(name), "{name}");
    }
    for version in [
        flink_connectors::ElasticsearchVersion::V7,
        flink_connectors::ElasticsearchVersion::V8,
    ] {
        assert!(index
            .connectors
            .iter()
            .any(|c| c.identifier == version.identifier() && c.table_source && c.table_sink));
    }
    let ids = index
        .formats
        .iter()
        .map(|e| e.identifier.clone())
        .collect::<Vec<_>>();
    assert_eq!(ids, registry.list_decoding_format_factories());
    assert_eq!(ids, registry.list_encoding_format_factories());
    for entry in &index.formats {
        assert!(entry.decoding && entry.encoding);
        let factory = registry.discover_decoding_format_factory(&entry.identifier)?;
        let options = factory.optional_options();
        assert_eq!(options.len(), entry.options.len());
        for opt in &entry.options {
            let actual = options.iter().find(|o| o.key == opt.key).unwrap();
            assert_eq!(actual.default_value, opt.default_value);
            assert_eq!(
                opt.forward,
                factory.forward_options().iter().any(|o| o.key == opt.key)
            );
        }
    }
    Ok(())
}

#[test]
fn toml_defaults_match_runtime_types_and_format_factories() -> Result<()> {
    let docs = ConfigOptionsDocGenerator::new()?;
    let sample = r#"
        [cluster]
        serve = false
        [jobmanager.rpc]
        port = 6123
        address = "127.0.0.1"
        [taskmanager]
        numberOfTaskSlots = 2
        [heartbeat]
        interval = 250
        timeout = 3000
        [execution]
        step-delay-ms = 0
        [state.backend.rocksdb.write]
        sync-wal = false
        [json]
        pretty = false
        [csv]
        field-delimiter = ","
        line-delimiter = "\r\n"
        null-literal = ""
    "#;
    docs.validate_defaults(sample)?;
    let config = docs.validate_sample(sample)?;
    assert_eq!(config, Configuration::from_toml(sample)?);
    assert_eq!(config.get_u64("jobmanager.rpc.port")?, Some(6123));
    assert_eq!(config.get_bool("cluster.serve")?, Some(false));
    assert_eq!(config.get_usize("taskmanager.numberOfTaskSlots")?, Some(2));
    assert!(docs
        .validate_sample("execution.step-delay-ms = -1")
        .is_err());
    assert!(docs
        .validate_sample("state.backend.rocksdb.write.sync-wal = 1")
        .is_err());
    assert!(docs
        .validate_defaults("jobmanager.rpc.port = 6124")
        .is_err());
    let lookup = |key: &str| {
        docs.sections
            .iter()
            .flat_map(|s| &s.options)
            .find(|o| o.key == key)
            .unwrap()
            .default_value
            .clone()
    };
    let json = JsonOptions::default();
    let csv = CsvOptions::default();
    for (key, value) in [
        ("json.pretty", json.pretty.to_string()),
        (
            "json.ignore-parse-errors",
            json.ignore_parse_errors.to_string(),
        ),
        (
            "json.fail-on-missing-field",
            json.fail_on_missing_field.to_string(),
        ),
        ("csv.field-delimiter", csv.delimiter.to_string()),
        ("csv.quote-character", csv.quote.to_string()),
        ("csv.line-delimiter", csv.line_delimiter),
        (
            "parquet.row-group-size",
            ParquetFormatOptions::default().row_group_size.to_string(),
        ),
        (
            "orc.stripe-size",
            OrcFormatOptions::default().stripe_size.to_string(),
        ),
        (
            "MemorySegment::size",
            flink_core::MemorySegment::default().size().to_string(),
        ),
    ] {
        assert_eq!(lookup(key), Some(value), "{key}");
    }
    assert_eq!(
        lookup("csv.escape-character"),
        csv.escape.map(|c| c.to_string())
    );
    assert_eq!(lookup("csv.null-literal").as_deref(), Some(""));
    assert_eq!(lookup("ValueStateDescriptor.ttl"), None);
    Ok(())
}

#[test]
fn scan_real_code_and_markdown_independently() -> Result<()> {
    let docs = ConfigOptionsDocGenerator::new()?;
    let crates = repo().join("crates");
    let source_keys = scan_config_keys(&crates)?;
    for key in [
        "jobmanager.rpc.port",
        "taskmanager.numberOfTaskSlots",
        "state.backend.spillable.memory-budget-bytes",
        "state.backend.forst.block.cache-size",
        "json.pretty",
        "csv.line-delimiter",
        "properties.bootstrap.servers",
    ] {
        assert!(source_keys.contains(key), "missing {key}");
    }
    assert!(docs.missing_keys("core", &repo().join(CONFIG))?.is_empty());
    assert!(docs
        .missing_keys("core", &crates.join("flink-cluster/src/lib.rs"))?
        .is_empty());
    let fake = Scratch::new();
    let file = fake.0.join("partial.rs");
    fs::write(&file, r#"config.get_u64("heartbeat.timeout.extra")?;"#)?;
    assert!(docs
        .missing_keys("core", &file)?
        .contains(&"heartbeat.timeout".to_owned()));
    Ok(())
}

#[test]
fn cli_roundtrip_and_read_only_check_detect_edit_deletion_and_bad_json() -> Result<()> {
    let temp = Scratch::new();
    success(temp.command(&[]));
    success(temp.command(&["--check"]));
    let bundle = generate_docs(&GenerateOptions::default())?;
    assert!(check_drift(&bundle, &temp.0)?.is_clean());
    let markdown = temp.0.join("configuration.md");
    let changed = fs::read_to_string(&markdown)?.replacen("6123", "9999", 1);
    fs::write(&markdown, &changed)?;
    failure(temp.command(&["--check"]), "9999");
    assert_eq!(fs::read_to_string(markdown)?, changed);
    let deleted = temp.0.join("connectors-formats.md");
    fs::remove_file(&deleted)?;
    failure(temp.command(&["--check"]), "missing file");
    assert!(!deleted.exists());
    fs::write(temp.0.join("metadata.json"), "{broken")?;
    fs::write(temp.0.join("connectors-formats.json"), "[]")?;
    fs::write(temp.0.join("configuration.json"), [0xff])?;
    failure(temp.command(&["--check"]), "invalid JSON");
    let report = check_drift(&bundle, &temp.0)?;
    assert_eq!(report, check_drift(&bundle, &temp.0)?);
    assert_eq!(report.issues.len(), 5);
    for kind in [
        DriftKind::ContentMismatch,
        DriftKind::MissingFile,
        DriftKind::InvalidJson,
        DriftKind::InvalidFormat,
    ] {
        assert!(report.issues.iter().any(|issue| issue.kind == kind));
    }
    success(temp.command(&["--format", "all"]));
    success(temp.command(&["--check", "--format", "all"]));
    Ok(())
}

#[test]
fn cli_selects_only_requested_artifacts_and_rejects_bad_arguments() -> Result<()> {
    for (format, name) in [
        (DocsFormat::Markdown, "markdown"),
        (DocsFormat::Json, "json"),
    ] {
        let temp = Scratch::new();
        success(temp.command(&["--format", name]));
        let expected = generate_docs(&GenerateOptions { format })?;
        assert_eq!(fs::read_dir(&temp.0)?.count(), expected.artifacts.len());
        success(temp.command(&["--check", "--format", name]));
        failure(temp.command(&["--check"]), "missing file");
    }
    success(cli().arg("--help").output()?);
    success(cli().arg("-h").output()?);
    for (args, message) in [
        (vec!["--format", "xml"], "unknown format"),
        (vec!["--output-dir"], "missing value"),
        (vec!["--repo-root", "--check"], "missing value"),
        (vec!["--other"], "unknown argument"),
    ] {
        failure(cli().args(args).output()?, message);
    }
    Ok(())
}

#[test]
fn real_checkout_passes_cli_and_library_verification() -> Result<()> {
    let report = verify_repo_docs(repo())?;
    assert!(report.is_clean(), "{report}");
    success(cli().arg("--verify-repo").output()?);
    success(
        cli()
            .args(["--verify-repo", "--repo-root"])
            .arg(repo())
            .output()?,
    );
    Ok(())
}

#[test]
fn table_rows_are_required_even_if_examples_and_prose_still_mention_the_key() -> Result<()> {
    let temp = Scratch::new();
    temp.copy_pages();
    assert!(verify_repo_docs(&temp.0)?.is_clean());
    let path = temp.0.join(CONFIG);
    let edited = fs::read_to_string(&path)?
        .lines()
        .filter(|line| !line.starts_with("| `heartbeat.timeout`"))
        .collect::<Vec<_>>()
        .join("\n");
    assert!(edited.contains("`heartbeat.timeout`"));
    fs::write(&path, edited)?;
    let report = verify_repo_docs(&temp.0)?;
    assert_eq!(report.issues.len(), 1, "{report}");
    assert!(report.issues[0].message.contains("heartbeat.timeout"));
    failure(
        cli()
            .args(["--verify-repo", "--repo-root"])
            .arg(&temp.0)
            .output()?,
        "heartbeat.timeout",
    );
    // The generated files are clean, so only repository drift can fail --check.
    success(temp.command(&[]));
    failure(
        temp.command(&["--check", "--repo-root", temp.0.to_str().unwrap()]),
        "heartbeat.timeout",
    );
    Ok(())
}

#[test]
fn repo_verification_detects_bad_defaults_bindings_and_missing_pages() -> Result<()> {
    let temp = Scratch::new();
    temp.copy_pages();
    for (file, original, replacement, expected) in [
        (
            CONFIG,
            "`u16` | `6123`",
            "`u16` | `8123`",
            "jobmanager.rpc.port",
        ),
        (
            CONFIG,
            "`state.backend.forst.block.cache-size`",
            "`state.backend.forst.block.cache-size-wrong`",
            "state.backend.forst.block.cache-size",
        ),
        (
            CONNECTORS,
            "`KafkaDynamicTableFactory`",
            "`WrongFactory`",
            "KafkaDynamicTableFactory",
        ),
        (CONNECTORS, "| `topic` | 是", "| `topic` | 否", "topic"),
        (
            FORMATS,
            "| `json.pretty` | `false`",
            "| `json.pretty` | `true`",
            "pretty",
        ),
        (FORMATS, "`PbFormatFactory`", "`UnknownFactory`", "protobuf"),
    ] {
        let dest = temp.0.join(file);
        let page = fs::read_to_string(&dest)?;
        assert!(page.contains(original));
        fs::write(&dest, page.replace(original, replacement))?;
        let report = verify_repo_docs(&temp.0)?;
        assert!(
            report
                .issues
                .iter()
                .any(|e| e.path == Path::new(file) && e.message.contains(expected)),
            "{report}"
        );
        fs::write(&dest, page)?;
    }
    fs::remove_file(temp.0.join(FORMATS))?;
    let report = verify_repo_docs(&temp.0)?;
    assert_eq!(report.issues[0].kind, DriftKind::MissingFile);
    assert_eq!(report.issues[0].path, Path::new(FORMATS));
    Ok(())
}
