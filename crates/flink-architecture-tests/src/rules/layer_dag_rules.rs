//! 7-layer strictly unidirectional DAG manifest and dependency rules (`R-DAG-01`..`R-DAG-04`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::report::ArchitectureViolation;
use crate::workspace::WorkspaceGraph;

/// Rule ID forbidding unregistered orphan crates outside the 7-layer architecture manifest.
pub const RULE_DAG_FULL_COVERAGE: &str = "R-DAG-01";
/// Rule ID forbidding reverse dependencies across layers (`layer(u) >= layer(v)` required).
pub const RULE_DAG_NO_REVERSE_DEP: &str = "R-DAG-02";
/// Rule ID forbidding dependency cycles anywhere in the workspace graph.
pub const RULE_DAG_NO_CYCLE: &str = "R-DAG-03";
/// Rule ID isolating foundation test gate crates from L2+ runtime/business crates.
pub const RULE_DAG_FOUNDATION_TEST_ISOLATION: &str = "R-DAG-04";

/// Foundation test gate crates subject to `R-DAG-04` isolation.
pub const FOUNDATION_TEST_GATE_CRATES: [&str; 2] = ["flink-test-utils", "flink-architecture-tests"];

/// Seven unidirectional architecture layers covering all 51 workspace crates.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum ArchLayer {
    /// L0: 基础内核 (5 crates)
    L0 = 0,
    /// L1: 传输与基座 (7 crates)
    L1 = 1,
    /// L2: 状态/格式/连接器/表基础/发行模板 (14 crates)
    L2 = 2,
    /// L3: 核心执行引擎 (3 crates)
    L3 = 3,
    /// L4: 运行时扩展/资源驱动/API/文档 (9 crates)
    L4 = 4,
    /// L5: 集群/容器/客户端/SQL服务 (6 crates)
    L5 = 5,
    /// L6: 示例/演练/专项测试套件 (7 crates)
    L6 = 6,
}

impl ArchLayer {
    /// Ordered list of all 7 architecture layers.
    pub const ALL: [ArchLayer; 7] = [
        ArchLayer::L0,
        ArchLayer::L1,
        ArchLayer::L2,
        ArchLayer::L3,
        ArchLayer::L4,
        ArchLayer::L5,
        ArchLayer::L6,
    ];

    /// Short layer code (`"L0"`..`"L6"`).
    pub const fn code(self) -> &'static str {
        match self {
            ArchLayer::L0 => "L0",
            ArchLayer::L1 => "L1",
            ArchLayer::L2 => "L2",
            ArchLayer::L3 => "L3",
            ArchLayer::L4 => "L4",
            ArchLayer::L5 => "L5",
            ArchLayer::L6 => "L6",
        }
    }

    /// Human-readable layer responsibility description.
    pub const fn description(self) -> &'static str {
        match self {
            ArchLayer::L0 => "基础内核",
            ArchLayer::L1 => "传输与基座",
            ArchLayer::L2 => "状态/格式/连接器/表基础/发行模板",
            ArchLayer::L3 => "核心执行引擎",
            ArchLayer::L4 => "运行时扩展/资源驱动/API/文档",
            ArchLayer::L5 => "集群/容器/客户端/SQL服务",
            ArchLayer::L6 => "示例/演练/专项测试套件",
        }
    }

    /// Expected crate count registered in this layer across the 51-crate workspace.
    pub const fn expected_crate_count(self) -> usize {
        match self {
            ArchLayer::L0 => 5,
            ArchLayer::L1 => 7,
            ArchLayer::L2 => 14,
            ArchLayer::L3 => 3,
            ArchLayer::L4 => 9,
            ArchLayer::L5 => 6,
            ArchLayer::L6 => 7,
        }
    }
}

impl fmt::Display for ArchLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}({})", self.code(), self.description())
    }
}

/// Complete 51-crate 7-layer DAG manifest:
/// - L0: 5 crates
/// - L1: 7 crates
/// - L2: 14 crates
/// - L3: 3 crates
/// - L4: 9 crates
/// - L5: 6 crates
/// - L6: 7 crates
const LAYER_MANIFEST: [(&str, ArchLayer); 51] = [
    // L0 基础内核 (5)
    ("rh-common-error", ArchLayer::L0),
    ("rh-common-config", ArchLayer::L0),
    ("rh-common-telemetry", ArchLayer::L0),
    ("rh-common-fs", ArchLayer::L0),
    ("flink-core", ArchLayer::L0),
    // L1 传输与基座 (7)
    ("flink-rpc", ArchLayer::L1),
    ("flink-network", ArchLayer::L1),
    ("flink-filesystems", ArchLayer::L1),
    ("flink-metrics", ArchLayer::L1),
    ("flink-table-common", ArchLayer::L1),
    ("flink-test-utils", ArchLayer::L1),
    ("flink-architecture-tests", ArchLayer::L1),
    // L2 状态/格式/连接器/表基础/发行模板 (14)
    ("flink-state", ArchLayer::L2),
    ("flink-state-rocksdb", ArchLayer::L2),
    ("flink-state-forst", ArchLayer::L2),
    ("flink-dstl", ArchLayer::L2),
    ("flink-statebackend-changelog", ArchLayer::L2),
    ("flink-statebackend-heap-spillable", ArchLayer::L2),
    ("flink-formats", ArchLayer::L2),
    ("flink-connectors", ArchLayer::L2),
    ("flink-table-api", ArchLayer::L2),
    ("flink-table-planner", ArchLayer::L2),
    ("flink-python", ArchLayer::L2),
    ("flink-models", ArchLayer::L2),
    ("flink-dist", ArchLayer::L2),
    ("flink-quickstart", ArchLayer::L2),
    // L3 核心执行引擎 (3)
    ("flink-streaming-runtime", ArchLayer::L3),
    ("flink-runtime-control", ArchLayer::L3),
    ("flink-table-runtime", ArchLayer::L3),
    // L4 运行时扩展/资源驱动/API/文档 (9)
    ("flink-runtime-web", ArchLayer::L4),
    ("flink-libraries", ArchLayer::L4),
    ("flink-kubernetes", ArchLayer::L4),
    ("flink-yarn", ArchLayer::L4),
    ("flink-datastream", ArchLayer::L4),
    ("flink-state-processing-api", ArchLayer::L4),
    ("flink-queryable-state", ArchLayer::L4),
    ("flink-external-resources", ArchLayer::L4),
    ("flink-docs", ArchLayer::L4),
    // L5 集群/容器/客户端/SQL服务 (6)
    ("flink-cluster", ArchLayer::L5),
    ("flink-container", ArchLayer::L5),
    ("flink-clients", ArchLayer::L5),
    ("flink-sql-gateway", ArchLayer::L5),
    ("flink-sql-client", ArchLayer::L5),
    ("flink-sql-jdbc-driver", ArchLayer::L5),
    // L6 示例/演练/专项测试套件 (7)
    ("flink-examples", ArchLayer::L6),
    ("flink-walkthroughs", ArchLayer::L6),
    ("flink-fs-tests", ArchLayer::L6),
    ("flink-yarn-tests", ArchLayer::L6),
    ("flink-tests", ArchLayer::L6),
    ("flink-end-to-end-tests", ArchLayer::L6),
    ("flink-it", ArchLayer::L6),
];

/// Returns the static 51-crate layer manifest.
pub fn registered_crates() -> &'static [(&'static str, ArchLayer)] {
    &LAYER_MANIFEST
}

/// Looks up the assigned `ArchLayer` for a workspace crate name.
pub fn layer_of(crate_name: &str) -> Option<ArchLayer> {
    LAYER_MANIFEST
        .iter()
        .find_map(|(name, layer)| (*name == crate_name).then_some(*layer))
}

/// Returns all registered crate names belonging to `target_layer`.
pub fn crates_in_layer(target_layer: ArchLayer) -> Vec<&'static str> {
    LAYER_MANIFEST
        .iter()
        .filter_map(|(name, layer)| (*layer == target_layer).then_some(*name))
        .collect()
}

/// Runs all 4 layer & DAG rules (`R-DAG-01`..`R-DAG-04`) against `graph`.
pub fn check_layer_dag(graph: &WorkspaceGraph) -> Vec<ArchitectureViolation> {
    let mut violations = Vec::new();
    violations.extend(check_full_coverage(graph));
    violations.extend(check_no_reverse_dependencies(graph));
    violations.extend(check_no_dependency_cycles(graph));
    violations.extend(check_foundation_test_isolation(graph));
    violations
}

/// `R-DAG-01`: Every crate in the workspace graph must be registered in the 7-layer manifest.
pub fn check_full_coverage(graph: &WorkspaceGraph) -> Vec<ArchitectureViolation> {
    let mut violations = Vec::new();
    let mut reported_unregistered = BTreeSet::new();

    for crate_name in graph.crates.keys() {
        if layer_of(crate_name).is_none() && reported_unregistered.insert(crate_name.clone()) {
            violations.push(ArchitectureViolation::new(
                RULE_DAG_FULL_COVERAGE,
                crate_name.clone(),
                format!(
                    "unregistered orphan crate '{crate_name}' is missing from the 7-layer architecture DAG manifest"
                ),
            ));
        }
    }

    // Also catch references to unregistered workspace crates if constructed in an in-memory graph.
    for (crate_name, node) in &graph.crates {
        for dep in node.all_deps() {
            if layer_of(dep).is_none() && reported_unregistered.insert(dep.to_string()) {
                violations.push(ArchitectureViolation::new(
                    RULE_DAG_FULL_COVERAGE,
                    dep.to_string(),
                    format!(
                        "unregistered orphan crate '{dep}' (referenced by '{crate_name}') is missing from the 7-layer architecture DAG manifest"
                    ),
                ));
            }
        }
    }

    violations
}

/// `R-DAG-02`: Both `normal_deps` and `dev_deps` must satisfy `layer(u) >= layer(v)`.
pub fn check_no_reverse_dependencies(graph: &WorkspaceGraph) -> Vec<ArchitectureViolation> {
    let mut violations = Vec::new();

    for (u_name, node) in &graph.crates {
        let Some(layer_u) = layer_of(u_name) else {
            continue;
        };

        for v_name in &node.normal_deps {
            if let Some(layer_v) = layer_of(v_name) {
                if layer_u < layer_v {
                    violations.push(ArchitectureViolation::new(
                        RULE_DAG_NO_REVERSE_DEP,
                        u_name.clone(),
                        format!(
                            "reverse normal dependency forbidden: {u_name} ({}) -> {v_name} ({})",
                            layer_u.code(),
                            layer_v.code()
                        ),
                    ));
                }
            }
        }

        for v_name in &node.dev_deps {
            if let Some(layer_v) = layer_of(v_name) {
                if layer_u < layer_v {
                    violations.push(ArchitectureViolation::new(
                        RULE_DAG_NO_REVERSE_DEP,
                        u_name.clone(),
                        format!(
                            "reverse dev-dependency forbidden: {u_name} ({}) -> {v_name} ({})",
                            layer_u.code(),
                            layer_v.code()
                        ),
                    ));
                }
            }
        }
    }

    violations
}

/// `R-DAG-03`: Detects dependency cycles using Kahn's topological peel followed by DFS cycle path extraction.
pub fn check_no_dependency_cycles(graph: &WorkspaceGraph) -> Vec<ArchitectureViolation> {
    let mut adj: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    let mut in_degree: BTreeMap<&str, usize> = BTreeMap::new();

    for u in graph.crates.keys() {
        adj.entry(u.as_str()).or_default();
        in_degree.entry(u.as_str()).or_insert(0);
    }

    for (u, node) in &graph.crates {
        let neighbors = adj.entry(u.as_str()).or_default();
        for v in node.all_deps() {
            if graph.crates.contains_key(v) && neighbors.insert(v) {
                *in_degree.entry(v).or_insert(0) += 1;
            }
        }
    }

    // Step 1: Kahn's algorithm fast-path check and acyclic prefix pruning.
    let mut queue: VecDeque<&str> = in_degree
        .iter()
        .filter_map(|(&node, &deg)| (deg == 0).then_some(node))
        .collect();
    let mut visited_count = 0usize;

    while let Some(u) = queue.pop_front() {
        visited_count += 1;
        if let Some(neighbors) = adj.get(u) {
            for &v in neighbors {
                if let Some(deg) = in_degree.get_mut(v) {
                    *deg -= 1;
                    if *deg == 0 {
                        queue.push_back(v);
                    }
                }
            }
        }
    }

    if visited_count == graph.crates.len() {
        return Vec::new();
    }

    // Step 2: Deterministic 3-color DFS over remaining nodes to extract and report cycle paths.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum Color {
        White,
        Gray,
        Black,
    }

    let candidate_nodes: BTreeSet<&str> = in_degree
        .into_iter()
        .filter_map(|(node, deg)| (deg > 0).then_some(node))
        .collect();

    let mut colors: BTreeMap<&str, Color> =
        candidate_nodes.iter().map(|&n| (n, Color::White)).collect();
    let mut stack: Vec<&str> = Vec::new();
    let mut seen_canonical_cycles: BTreeSet<Vec<String>> = BTreeSet::new();
    let mut violations = Vec::new();

    fn dfs<'a>(
        u: &'a str,
        adj: &BTreeMap<&'a str, BTreeSet<&'a str>>,
        candidate_nodes: &BTreeSet<&'a str>,
        colors: &mut BTreeMap<&'a str, Color>,
        stack: &mut Vec<&'a str>,
        seen_canonical_cycles: &mut BTreeSet<Vec<String>>,
        violations: &mut Vec<ArchitectureViolation>,
    ) {
        colors.insert(u, Color::Gray);
        stack.push(u);

        if let Some(neighbors) = adj.get(u) {
            for &v in neighbors {
                if !candidate_nodes.contains(v) {
                    continue;
                }
                match colors.get(v).copied().unwrap_or(Color::White) {
                    Color::White => {
                        dfs(
                            v,
                            adj,
                            candidate_nodes,
                            colors,
                            stack,
                            seen_canonical_cycles,
                            violations,
                        );
                    }
                    Color::Gray => {
                        if let Some(pos) = stack.iter().position(|&node| node == v) {
                            let raw_cycle = &stack[pos..];
                            let canonical = canonicalize_cycle(raw_cycle);
                            if seen_canonical_cycles.insert(canonical.clone()) {
                                let owner = canonical[0].clone();
                                let mut path = canonical;
                                path.push(owner.clone());
                                violations.push(ArchitectureViolation::new(
                                    RULE_DAG_NO_CYCLE,
                                    owner,
                                    format!("dependency cycle detected: {}", path.join(" -> ")),
                                ));
                            }
                        }
                    }
                    Color::Black => {}
                }
            }
        }

        stack.pop();
        colors.insert(u, Color::Black);
    }

    for &start in &candidate_nodes {
        if colors.get(start) == Some(&Color::White) {
            dfs(
                start,
                &adj,
                &candidate_nodes,
                &mut colors,
                &mut stack,
                &mut seen_canonical_cycles,
                &mut violations,
            );
        }
    }

    violations
}

fn canonicalize_cycle(cycle: &[&str]) -> Vec<String> {
    if cycle.is_empty() {
        return Vec::new();
    }
    let mut min_idx = 0usize;
    for (idx, item) in cycle.iter().enumerate().skip(1) {
        if item < &cycle[min_idx] {
            min_idx = idx;
        }
    }
    cycle[min_idx..]
        .iter()
        .chain(cycle[..min_idx].iter())
        .map(|s| (*s).to_string())
        .collect()
}

/// `R-DAG-04`: `flink-test-utils` and `flink-architecture-tests` must never depend (directly or transitively) on L2+ crates.
pub fn check_foundation_test_isolation(graph: &WorkspaceGraph) -> Vec<ArchitectureViolation> {
    let mut violations = Vec::new();

    for gate_crate in FOUNDATION_TEST_GATE_CRATES {
        let Some(gate_node) = graph.crates.get(gate_crate) else {
            continue;
        };

        let mut direct_flagged = BTreeSet::new();
        for (kind, deps) in [
            ("normal", &gate_node.normal_deps),
            ("dev", &gate_node.dev_deps),
        ] {
            for dep in deps {
                if let Some(dep_layer) = layer_of(dep) {
                    if dep_layer >= ArchLayer::L2 {
                        direct_flagged.insert(dep.clone());
                        violations.push(ArchitectureViolation::new(
                            RULE_DAG_FOUNDATION_TEST_ISOLATION,
                            gate_crate.to_string(),
                            format!(
                                "foundation test gate crate '{gate_crate}' must not have {kind} dependency on L2+ crate '{dep}' ({})",
                                dep_layer.code()
                            ),
                        ));
                    }
                }
            }
        }

        // Also detect transitive paths through L0/L1 crates to L2+ crates.
        let mut visited: BTreeSet<&str> = BTreeSet::new();
        let mut queue: VecDeque<(&str, Vec<String>)> = VecDeque::new();
        visited.insert(gate_crate);
        for dep in gate_node.all_deps() {
            if visited.insert(dep) {
                queue.push_back((dep, vec![gate_crate.to_string(), dep.to_string()]));
            }
        }

        while let Some((curr, path)) = queue.pop_front() {
            if let Some(curr_layer) = layer_of(curr) {
                if curr_layer >= ArchLayer::L2 && !direct_flagged.contains(curr) {
                    violations.push(ArchitectureViolation::new(
                        RULE_DAG_FOUNDATION_TEST_ISOLATION,
                        gate_crate.to_string(),
                        format!(
                            "foundation test gate crate '{gate_crate}' transitively depends on L2+ crate '{curr}' ({}) via {}",
                            curr_layer.code(),
                            path.join(" -> ")
                        ),
                    ));
                    continue;
                }
            }
            if let Some(curr_node) = graph.crates.get(curr) {
                for next in curr_node.all_deps() {
                    if visited.insert(next) {
                        let mut next_path = path.clone();
                        next_path.push(next.to_string());
                        queue.push_back((next, next_path));
                    }
                }
            }
        }
    }

    violations
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::CrateNode;

    #[test]
    fn manifest_covers_51_unique_crates_with_expected_layer_counts() {
        let mut unique = BTreeSet::new();
        for &(name, _) in registered_crates() {
            assert!(unique.insert(name), "duplicate manifest crate: {name}");
        }
        assert_eq!(unique.len(), 51);
        let sum: usize = ArchLayer::ALL
            .into_iter()
            .map(|layer| {
                let actual = crates_in_layer(layer).len();
                assert_eq!(actual, layer.expected_crate_count());
                actual
            })
            .sum();
        assert_eq!(sum, 51);
    }

    #[test]
    fn three_node_same_layer_cycle_and_transitive_gate_isolation_detected() {
        let cycle_graph = WorkspaceGraph::from_nodes(
            "/tmp/ws",
            [
                CrateNode::new(
                    "flink-state-rocksdb",
                    "/tmp/ws/crates/flink-state-rocksdb",
                    vec!["flink-state-forst".to_string()],
                    vec![],
                ),
                CrateNode::new(
                    "flink-state-forst",
                    "/tmp/ws/crates/flink-state-forst",
                    vec!["flink-dstl".to_string()],
                    vec![],
                ),
                CrateNode::new(
                    "flink-dstl",
                    "/tmp/ws/crates/flink-dstl",
                    vec!["flink-state-rocksdb".to_string()],
                    vec![],
                ),
            ],
        );
        let violations = check_layer_dag(&cycle_graph);
        assert_eq!(violations.len(), 1);
        assert_eq!(violations[0].rule_id, RULE_DAG_NO_CYCLE);
        assert!(violations[0]
            .detail
            .contains("flink-dstl -> flink-state-rocksdb -> flink-state-forst -> flink-dstl"));

        let transitive_gate = WorkspaceGraph::from_nodes(
            "/tmp/ws",
            [
                CrateNode::new(
                    "flink-test-utils",
                    "/tmp/ws/crates/flink-test-utils",
                    vec!["flink-rpc".to_string()],
                    vec![],
                ),
                CrateNode::new(
                    "flink-rpc",
                    "/tmp/ws/crates/flink-rpc",
                    vec!["flink-state".to_string()],
                    vec![],
                ),
                CrateNode::new("flink-state", "/tmp/ws/crates/flink-state", vec![], vec![]),
            ],
        );
        let gate_violations = check_foundation_test_isolation(&transitive_gate);
        assert_eq!(gate_violations.len(), 1);
        assert_eq!(
            gate_violations[0].rule_id,
            RULE_DAG_FOUNDATION_TEST_ISOLATION
        );
        assert!(gate_violations[0]
            .detail
            .contains("flink-test-utils -> flink-rpc -> flink-state"));
    }
}
