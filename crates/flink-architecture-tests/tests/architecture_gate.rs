//! Real workspace architecture gate and negative verification suite for `flink-architecture-tests`.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use flink_architecture_tests::rules::layer_dag_rules::check_foundation_test_isolation;
use flink_architecture_tests::{
    check_crate_naming, check_layer_dag, crates_in_layer, registered_crates, run_all_checks,
    run_checks_on_graph, ArchLayer, ArchitectureReport, CrateNode, WorkspaceGraph,
    RULE_DAG_FOUNDATION_TEST_ISOLATION, RULE_DAG_FULL_COVERAGE, RULE_DAG_NO_CYCLE,
    RULE_DAG_NO_REVERSE_DEP, RULE_NAME_CRATE, RULE_NAME_NO_JVM_SOURCES, RULE_NAME_SNAKE_CASE,
};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// RAII temporary workspace directory cleaned up automatically on drop.
struct TempWorkspace {
    root: PathBuf,
}

impl TempWorkspace {
    fn new(label: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir_name = format!(
            "flink-arch-gate-{}-{}-{}-{}",
            label,
            std::process::id(),
            nanos,
            seq
        );
        let root = std::env::temp_dir().join(dir_name);
        fs::create_dir_all(&root).expect("create temp workspace root");
        Self { root }
    }

    fn path(&self) -> &Path {
        &self.root
    }

    fn write_file(&self, rel_path: &str, content: &str) {
        let full = self.root.join(rel_path);
        if let Some(parent) = full.parent() {
            fs::create_dir_all(parent).expect("create parent dirs");
        }
        fs::write(&full, content).expect("write temp file");
    }

    /// Scaffolds a minimal single-crate workspace containing `crates/<crate_name>/Cargo.toml`
    /// and optionally `src/lib.rs`.
    fn with_single_crate(label: &str, crate_name: &str, create_lib_rs: bool) -> Self {
        let ws = Self::new(label);
        ws.write_file(
            "Cargo.toml",
            &format!("[workspace]\nresolver = \"2\"\nmembers = [\"crates/{crate_name}\"]\n"),
        );
        ws.write_file(
            &format!("crates/{crate_name}/Cargo.toml"),
            &format!(
                "[package]\nname = \"{crate_name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"
            ),
        );
        if create_lib_rs {
            ws.write_file(
                &format!("crates/{crate_name}/src/lib.rs"),
                "//! Temporary crate fixture.\n",
            );
        }
        ws
    }
}

impl Drop for TempWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn real_workspace_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("canonicalize real workspace root")
}

#[test]
fn real_workspace_passes_all_architecture_and_naming_gates() {
    let ws_root = real_workspace_root();

    // 1. Verify the static 7-layer manifest totals 51 crates with exact per-layer distribution.
    assert_eq!(registered_crates().len(), 51);
    let expected_counts = [
        (ArchLayer::L0, 5),
        (ArchLayer::L1, 7),
        (ArchLayer::L2, 14),
        (ArchLayer::L3, 3),
        (ArchLayer::L4, 9),
        (ArchLayer::L5, 6),
        (ArchLayer::L6, 7),
    ];
    for (layer, expected) in expected_counts {
        assert_eq!(layer.expected_crate_count(), expected);
        assert_eq!(
            crates_in_layer(layer).len(),
            expected,
            "unexpected crate count in {layer}"
        );
    }

    // 2. Verify workspace graph parsing finds all 51 crates.
    let graph = WorkspaceGraph::from_workspace_root(&ws_root)
        .expect("real workspace Cargo.toml graph must parse cleanly");
    assert_eq!(graph.crates.len(), 51);

    // 3. Run all DAG and naming rules against the real 51-crate workspace.
    let report = run_all_checks(&ws_root).expect("real workspace check execution must succeed");
    assert_eq!(report.checked_crates, 51);
    assert!(
        report.is_ok(),
        "expected 0 architecture violations on real workspace, got:\n{}",
        report.summary()
    );
    assert_eq!(report.violation_count(), 0);
    assert!(report.summary().contains("PASSED"));
    assert!(report.summary().contains("51"));

    // 4. Verify serde_json round-trip on ArchitectureReport.
    let encoded = serde_json::to_string(&report).expect("serialize ArchitectureReport");
    let decoded: ArchitectureReport =
        serde_json::from_str(&encoded).expect("deserialize ArchitectureReport");
    assert_eq!(decoded, report);
}

#[test]
fn negative_reverse_dependencies_l0_to_l3_l2_to_l5_and_l4_to_l6() {
    let ws_root = real_workspace_root();

    // Case 1: L0 -> L3 reverse normal dependency (rh-common-error -> flink-streaming-runtime)
    let graph_l0_to_l3 = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "rh-common-error",
                ws_root.join("crates/rh-common-error"),
                vec!["flink-streaming-runtime".to_string()],
                vec![],
            ),
            CrateNode::new(
                "flink-streaming-runtime",
                ws_root.join("crates/flink-streaming-runtime"),
                vec![],
                vec![],
            ),
        ],
    );
    let report_1 = run_checks_on_graph(&graph_l0_to_l3).expect("run L0->L3 check");
    assert!(!report_1.is_ok());
    assert_eq!(report_1.violations.len(), 1);
    assert_eq!(report_1.violations[0].rule_id, RULE_DAG_NO_REVERSE_DEP);
    assert_eq!(report_1.violations[0].crate_name, "rh-common-error");

    // Case 2: L2 -> L5 reverse normal dependency (flink-state -> flink-cluster)
    let graph_l2_to_l5 = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "flink-state",
                ws_root.join("crates/flink-state"),
                vec!["flink-cluster".to_string()],
                vec![],
            ),
            CrateNode::new(
                "flink-cluster",
                ws_root.join("crates/flink-cluster"),
                vec![],
                vec![],
            ),
        ],
    );
    let report_2 = run_checks_on_graph(&graph_l2_to_l5).expect("run L2->L5 check");
    assert!(!report_2.is_ok());
    assert_eq!(report_2.violations.len(), 1);
    assert_eq!(report_2.violations[0].rule_id, RULE_DAG_NO_REVERSE_DEP);
    assert_eq!(report_2.violations[0].crate_name, "flink-state");

    // Case 3: L4 -> L6 reverse dev-dependency (flink-datastream -> flink-it)
    let graph_l4_to_l6 = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "flink-datastream",
                ws_root.join("crates/flink-datastream"),
                vec![],
                vec!["flink-it".to_string()],
            ),
            CrateNode::new("flink-it", ws_root.join("crates/flink-it"), vec![], vec![]),
        ],
    );
    let report_3 = run_checks_on_graph(&graph_l4_to_l6).expect("run L4->L6 check");
    assert!(!report_3.is_ok());
    assert_eq!(report_3.violations.len(), 1);
    assert_eq!(report_3.violations[0].rule_id, RULE_DAG_NO_REVERSE_DEP);
    assert_eq!(report_3.violations[0].crate_name, "flink-datastream");
}

#[test]
fn negative_same_layer_bidirectional_cycle_reports_r_dag_03() {
    let ws_root = real_workspace_root();

    // Same-layer cycle in L1: flink-network <-> flink-rpc (layer(u) == layer(v) == L1, so only R-DAG-03 fires)
    let cyclic_graph = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "flink-rpc",
                ws_root.join("crates/flink-rpc"),
                vec!["flink-network".to_string()],
                vec![],
            ),
            CrateNode::new(
                "flink-network",
                ws_root.join("crates/flink-network"),
                vec!["flink-rpc".to_string()],
                vec![],
            ),
        ],
    );

    let report = run_checks_on_graph(&cyclic_graph).expect("run same-layer cycle check");
    assert!(!report.is_ok());
    assert_eq!(report.violations.len(), 1, "report:\n{}", report.summary());
    assert_eq!(report.violations[0].rule_id, RULE_DAG_NO_CYCLE);
    assert!(
        report.violations[0]
            .detail
            .contains("flink-network -> flink-rpc -> flink-network"),
        "expected cycle path in detail, got: {}",
        report.violations[0].detail
    );
}

#[test]
fn negative_unregistered_orphan_crate_reports_r_dag_01() {
    // 1. In-memory graph check
    let in_mem_graph = WorkspaceGraph::from_nodes(
        "/tmp/virtual-ws",
        [CrateNode::new(
            "flink-orphan-experimental",
            "/tmp/virtual-ws/crates/flink-orphan-experimental",
            vec![],
            vec![],
        )],
    );
    let dag_violations = check_layer_dag(&in_mem_graph);
    assert_eq!(dag_violations.len(), 1);
    assert_eq!(dag_violations[0].rule_id, RULE_DAG_FULL_COVERAGE);
    assert_eq!(dag_violations[0].crate_name, "flink-orphan-experimental");

    // 2. Full temporary workspace check on disk (valid naming, unregistered in 7-layer manifest)
    let temp = TempWorkspace::with_single_crate("orphan", "flink-orphan-experimental", true);
    let report = run_all_checks(temp.path()).expect("run full checks on orphan workspace");
    assert_eq!(report.violations.len(), 1, "report:\n{}", report.summary());
    assert_eq!(report.violations[0].rule_id, RULE_DAG_FULL_COVERAGE);
    assert_eq!(report.violations[0].crate_name, "flink-orphan-experimental");
}

#[test]
fn negative_foundation_test_crates_depending_on_l2_plus_report_r_dag_04() {
    let ws_root = real_workspace_root();

    // Direct dependency: flink-test-utils (L1) -> flink-state (L2)
    let direct_graph = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "flink-test-utils",
                ws_root.join("crates/flink-test-utils"),
                vec!["flink-state".to_string()],
                vec![],
            ),
            CrateNode::new(
                "flink-state",
                ws_root.join("crates/flink-state"),
                vec![],
                vec![],
            ),
        ],
    );
    let isolation_violations = check_foundation_test_isolation(&direct_graph);
    assert_eq!(isolation_violations.len(), 1);
    assert_eq!(
        isolation_violations[0].rule_id,
        RULE_DAG_FOUNDATION_TEST_ISOLATION
    );
    assert_eq!(isolation_violations[0].crate_name, "flink-test-utils");

    let full_direct_report = run_checks_on_graph(&direct_graph).expect("run direct gate check");
    let r_dag_04 = full_direct_report.violations_for_rule(RULE_DAG_FOUNDATION_TEST_ISOLATION);
    assert_eq!(r_dag_04.len(), 1);
    assert_eq!(r_dag_04[0].crate_name, "flink-test-utils");

    // Direct dev-dependency: flink-architecture-tests (L1) -> flink-runtime-control (L3)
    let arch_gate_graph = WorkspaceGraph::from_nodes(
        &ws_root,
        [
            CrateNode::new(
                "flink-architecture-tests",
                ws_root.join("crates/flink-architecture-tests"),
                vec![],
                vec!["flink-runtime-control".to_string()],
            ),
            CrateNode::new(
                "flink-runtime-control",
                ws_root.join("crates/flink-runtime-control"),
                vec![],
                vec![],
            ),
        ],
    );
    let arch_isolation = check_foundation_test_isolation(&arch_gate_graph);
    assert_eq!(arch_isolation.len(), 1);
    assert_eq!(
        arch_isolation[0].rule_id,
        RULE_DAG_FOUNDATION_TEST_ISOLATION
    );
    assert_eq!(arch_isolation[0].crate_name, "flink-architecture-tests");
}

#[test]
fn negative_temp_dir_camel_case_rs_reports_r_name_02() {
    let temp = TempWorkspace::with_single_crate("camel-rs", "flink-core", true);
    temp.write_file("crates/flink-core/src/CamelCase.rs", "pub struct Demo;\n");

    let report = run_all_checks(temp.path()).expect("run checks for CamelCase.rs");
    assert_eq!(report.violations.len(), 1, "report:\n{}", report.summary());
    assert_eq!(report.violations[0].rule_id, RULE_NAME_SNAKE_CASE);
    assert_eq!(report.violations[0].crate_name, "flink-core");
    assert!(report.violations[0].detail.contains("CamelCase"));
}

#[test]
fn negative_temp_dir_bad_kebab_directory_reports_r_name_02() {
    let temp = TempWorkspace::with_single_crate("bad-dir", "flink-core", true);
    temp.write_file(
        "crates/flink-core/src/bad-dir/mod.rs",
        "pub fn helper() {}\n",
    );

    let report = run_all_checks(temp.path()).expect("run checks for src/bad-dir/");
    assert_eq!(report.violations.len(), 1, "report:\n{}", report.summary());
    assert_eq!(report.violations[0].rule_id, RULE_NAME_SNAKE_CASE);
    assert_eq!(report.violations[0].crate_name, "flink-core");
    assert!(report.violations[0].detail.contains("bad-dir"));
}

#[test]
fn negative_temp_dir_non_bin_kebab_file_reports_r_name_02_while_bin_and_skipped_dirs_pass() {
    // 1. Non-bin kebab-file.rs under src/ must fail with R-NAME-02
    let temp_src = TempWorkspace::with_single_crate("kebab-src", "flink-core", true);
    temp_src.write_file("crates/flink-core/src/kebab-file.rs", "pub fn item() {}\n");

    let report_src = run_all_checks(temp_src.path()).expect("run checks for src/kebab-file.rs");
    assert_eq!(
        report_src.violations.len(),
        1,
        "report:\n{}",
        report_src.summary()
    );
    assert_eq!(report_src.violations[0].rule_id, RULE_NAME_SNAKE_CASE);
    assert_eq!(report_src.violations[0].crate_name, "flink-core");
    assert!(report_src.violations[0].detail.contains("kebab-file"));

    // 2. Non-bin kebab-file.rs under tests/ must also fail with R-NAME-02
    let temp_tests = TempWorkspace::with_single_crate("kebab-tests", "flink-core", true);
    temp_tests.write_file(
        "crates/flink-core/tests/kebab-file.rs",
        "#[test] fn t() {}\n",
    );

    let report_tests =
        run_all_checks(temp_tests.path()).expect("run checks for tests/kebab-file.rs");
    assert_eq!(
        report_tests.violations.len(),
        1,
        "report:\n{}",
        report_tests.summary()
    );
    assert_eq!(report_tests.violations[0].rule_id, RULE_NAME_SNAKE_CASE);

    // 3. src/bin/*.rs kebab-case CLI entry AND skipped target/ / .m1-target/ / .m1-cargo/ must pass (0 violations)
    let temp_allowed = TempWorkspace::with_single_crate("kebab-bin-ok", "flink-core", true);
    temp_allowed.write_file(
        "crates/flink-core/src/bin/flink-demo-cli.rs",
        "fn main() {}\n",
    );
    temp_allowed.write_file("crates/flink-core/target/CamelCase.rs", "");
    temp_allowed.write_file("crates/flink-core/.m1-target/CamelCase.rs", "");
    temp_allowed.write_file("crates/flink-core/.m1-cargo/kebab-file.rs", "");
    temp_allowed.write_file("crates/flink-core/src/.hidden-cache/CamelCase.rs", "");

    let report_allowed =
        run_all_checks(temp_allowed.path()).expect("run checks for allowed bin and skipped dirs");
    assert!(
        report_allowed.is_ok(),
        "expected 0 violations, got:\n{}",
        report_allowed.summary()
    );
}

#[test]
fn negative_temp_dir_residual_jvm_sources_report_r_name_03() {
    for filename in ["Foo.java", "LegacyStreamTask.scala", "KotlinUdf.kt"] {
        let temp = TempWorkspace::with_single_crate("jvm-src", "flink-core", true);
        temp.write_file(
            &format!("crates/flink-core/src/{filename}"),
            "// residual JVM source\n",
        );

        let report = run_all_checks(temp.path()).expect("run checks for residual JVM file");
        assert_eq!(
            report.violations.len(),
            1,
            "expected single R-NAME-03 violation for {filename}, got:\n{}",
            report.summary()
        );
        assert_eq!(report.violations[0].rule_id, RULE_NAME_NO_JVM_SOURCES);
        assert_eq!(report.violations[0].crate_name, "flink-core");
        assert!(report.violations[0].detail.contains(filename));
    }
}

#[test]
fn negative_crate_naming_and_workspace_manifest_integrity() {
    // 1. Missing both src/lib.rs and src/main.rs -> R-NAME-01
    let temp_missing_entry = TempWorkspace::with_single_crate("no-entry", "flink-core", false);
    fs::create_dir_all(temp_missing_entry.path().join("crates/flink-core/src"))
        .expect("create empty src dir");

    let report_entry =
        run_all_checks(temp_missing_entry.path()).expect("run checks for missing lib/main");
    assert_eq!(report_entry.violations.len(), 1);
    assert_eq!(report_entry.violations[0].rule_id, RULE_NAME_CRATE);
    assert_eq!(report_entry.violations[0].crate_name, "flink-core");

    // 2. Invalid crate name prefix -> R-NAME-01
    let temp_bad_prefix =
        TempWorkspace::with_single_crate("bad-prefix", "invalid-prefix-crate", true);
    let bad_node = CrateNode::new(
        "invalid-prefix-crate",
        temp_bad_prefix.path().join("crates/invalid-prefix-crate"),
        vec![],
        vec![],
    );
    let name_violations = check_crate_naming(&bad_node).expect("check bad crate prefix");
    assert_eq!(name_violations.len(), 1);
    assert_eq!(name_violations[0].rule_id, RULE_NAME_CRATE);

    // 3. WorkspaceGraph::from_workspace_root rejects package.name != dir_name
    let temp_mismatch = TempWorkspace::new("pkg-mismatch");
    temp_mismatch.write_file(
        "Cargo.toml",
        "[workspace]\nresolver = \"2\"\nmembers = [\"crates/flink-core\"]\n",
    );
    temp_mismatch.write_file(
        "crates/flink-core/Cargo.toml",
        "[package]\nname = \"flink-wrong-name\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
    );
    let err = WorkspaceGraph::from_workspace_root(temp_mismatch.path())
        .expect_err("mismatched package.name must fail workspace graph construction");
    assert!(err.message.contains("does not match directory name"));
}
