//! Workspace architecture DAG and naming enforcement suite (`flink-architecture-tests`).
//!
//! Enforces the 7-layer strictly unidirectional workspace dependency DAG (`R-DAG-01`..`R-DAG-04`)
//! and pure-`std` crate/module/source naming conventions (`R-NAME-01`..`R-NAME-03`).

pub mod report;
pub mod rules;
pub mod workspace;

use std::path::Path;

use rh_common_error::Result;

pub use report::{ArchitectureReport, ArchitectureViolation};
pub use rules::layer_dag_rules::{
    check_layer_dag, crates_in_layer, layer_of, registered_crates, ArchLayer,
    FOUNDATION_TEST_GATE_CRATES, RULE_DAG_FOUNDATION_TEST_ISOLATION, RULE_DAG_FULL_COVERAGE,
    RULE_DAG_NO_CYCLE, RULE_DAG_NO_REVERSE_DEP,
};
pub use rules::naming_rules::{
    check_crate_naming, check_naming, is_kebab_case, is_snake_case, is_valid_crate_name,
    RULE_NAME_CRATE, RULE_NAME_NO_JVM_SOURCES, RULE_NAME_SNAKE_CASE,
};
pub use workspace::{CrateNode, WorkspaceGraph};

/// Parses the Cargo workspace rooted at `workspace_root` and runs all DAG and naming rules.
pub fn run_all_checks(workspace_root: impl AsRef<Path>) -> Result<ArchitectureReport> {
    let graph = WorkspaceGraph::from_workspace_root(workspace_root.as_ref())?;
    run_checks_on_graph(&graph)
}

/// Runs all architecture DAG and naming rules against an already constructed `WorkspaceGraph`.
pub fn run_checks_on_graph(graph: &WorkspaceGraph) -> Result<ArchitectureReport> {
    let mut violations = check_layer_dag(graph);
    violations.extend(check_naming(graph)?);
    Ok(ArchitectureReport::new(graph.crates.len(), violations))
}
