//! Cargo workspace manifest parser and internal dependency graph model.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};

use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};

/// Metadata and internal workspace dependencies for a single member crate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CrateNode {
    /// Logical crate identifier (directory basename under `crates/`).
    pub name: String,
    /// `[package].name` declared in the crate's `Cargo.toml`.
    pub package_name: String,
    /// Filesystem directory path of the crate.
    pub dir_path: PathBuf,
    /// Internal workspace crates referenced under `[dependencies]`.
    pub normal_deps: Vec<String>,
    /// Internal workspace crates referenced under `[dev-dependencies]`.
    pub dev_deps: Vec<String>,
}

impl CrateNode {
    /// Constructs a crate node whose `package_name` matches `name`, with sorted unique dependency lists.
    pub fn new(
        name: impl Into<String>,
        dir_path: impl Into<PathBuf>,
        normal_deps: Vec<String>,
        dev_deps: Vec<String>,
    ) -> Self {
        let name = name.into();
        let package_name = name.clone();
        Self::with_package_name(name, package_name, dir_path, normal_deps, dev_deps)
    }

    /// Constructs a crate node with an explicit `package_name`.
    pub fn with_package_name(
        name: impl Into<String>,
        package_name: impl Into<String>,
        dir_path: impl Into<PathBuf>,
        mut normal_deps: Vec<String>,
        mut dev_deps: Vec<String>,
    ) -> Self {
        normal_deps.sort();
        normal_deps.dedup();
        dev_deps.sort();
        dev_deps.dedup();
        Self {
            name: name.into(),
            package_name: package_name.into(),
            dir_path: dir_path.into(),
            normal_deps,
            dev_deps,
        }
    }

    /// Iterates over all workspace dependencies (`normal_deps` followed by `dev_deps`).
    pub fn all_deps(&self) -> impl Iterator<Item = &str> {
        self.normal_deps
            .iter()
            .chain(self.dev_deps.iter())
            .map(String::as_str)
    }
}

/// Parsed workspace crate inventory and internal dependency graph.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkspaceGraph {
    /// Root directory containing the workspace `Cargo.toml`.
    pub workspace_root: PathBuf,
    /// Map of crate name to its parsed `CrateNode`.
    pub crates: BTreeMap<String, CrateNode>,
}

impl WorkspaceGraph {
    /// Creates an in-memory `WorkspaceGraph` from an explicit iterator of `CrateNode`s.
    pub fn from_nodes(
        workspace_root: impl Into<PathBuf>,
        nodes: impl IntoIterator<Item = CrateNode>,
    ) -> Self {
        let mut crates = BTreeMap::new();
        for node in nodes {
            crates.insert(node.name.clone(), node);
        }
        Self {
            workspace_root: workspace_root.into(),
            crates,
        }
    }

    /// Parses `<workspace_root>/Cargo.toml` (`[workspace].members`) and every member's `Cargo.toml`,
    /// validating directory existence, `crates/*/Cargo.toml` consistency, and `package.name == dir_name`.
    pub fn from_workspace_root(workspace_root: &Path) -> Result<Self> {
        if !workspace_root.is_dir() {
            return Err(RhError::new(
                ErrorCode::Config,
                format!(
                    "workspace root directory does not exist: {}",
                    workspace_root.display()
                ),
            ));
        }

        let root_manifest_path = workspace_root.join("Cargo.toml");
        if !root_manifest_path.is_file() {
            return Err(RhError::new(
                ErrorCode::Config,
                format!(
                    "workspace root Cargo.toml does not exist: {}",
                    root_manifest_path.display()
                ),
            ));
        }

        let root_raw = fs::read_to_string(&root_manifest_path)?;
        let root_doc: toml::Value = toml::from_str(&root_raw).map_err(|err| {
            RhError::new(
                ErrorCode::Config,
                format!("failed to parse {}: {err}", root_manifest_path.display()),
            )
        })?;

        let members_val = root_doc
            .get("workspace")
            .and_then(|ws| ws.get("members"))
            .and_then(toml::Value::as_array)
            .ok_or_else(|| {
                RhError::new(
                    ErrorCode::Config,
                    format!(
                        "missing [workspace].members array in {}",
                        root_manifest_path.display()
                    ),
                )
            })?;

        if members_val.is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                format!(
                    "[workspace].members must not be empty in {}",
                    root_manifest_path.display()
                ),
            ));
        }

        struct RawMember {
            dir_name: String,
            package_name: String,
            dir_path: PathBuf,
            doc: toml::Value,
        }

        let mut raw_members = Vec::with_capacity(members_val.len());
        let mut seen_member_paths = BTreeSet::new();
        let mut workspace_crate_names = BTreeSet::new();
        let mut listed_crate_dirs = BTreeSet::new();

        for item in members_val {
            let member_rel = item.as_str().ok_or_else(|| {
                RhError::new(
                    ErrorCode::Config,
                    format!(
                        "non-string entry in [workspace].members of {}",
                        root_manifest_path.display()
                    ),
                )
            })?;

            if !seen_member_paths.insert(member_rel.to_string()) {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!(
                        "duplicate member '{}' in [workspace].members of {}",
                        member_rel,
                        root_manifest_path.display()
                    ),
                ));
            }

            let member_dir = workspace_root.join(member_rel);
            if !member_dir.is_dir() {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!(
                        "workspace member directory '{}' does not exist ({})",
                        member_rel,
                        member_dir.display()
                    ),
                ));
            }

            let dir_name = member_dir
                .file_name()
                .and_then(|os| os.to_str())
                .ok_or_else(|| {
                    RhError::new(
                        ErrorCode::Config,
                        format!(
                            "invalid UTF-8 directory name for member '{}'",
                            member_dir.display()
                        ),
                    )
                })?
                .to_string();

            let manifest_path = member_dir.join("Cargo.toml");
            if !manifest_path.is_file() {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!(
                        "missing Cargo.toml for workspace member '{}': {}",
                        member_rel,
                        manifest_path.display()
                    ),
                ));
            }

            let raw = fs::read_to_string(&manifest_path)?;
            let doc: toml::Value = toml::from_str(&raw).map_err(|err| {
                RhError::new(
                    ErrorCode::Config,
                    format!("failed to parse {}: {err}", manifest_path.display()),
                )
            })?;

            let package_name = doc
                .get("package")
                .and_then(|pkg| pkg.get("name"))
                .and_then(toml::Value::as_str)
                .ok_or_else(|| {
                    RhError::new(
                        ErrorCode::Config,
                        format!("missing [package].name in {}", manifest_path.display()),
                    )
                })?
                .to_string();

            if package_name != dir_name {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!(
                        "package.name '{}' does not match directory name '{}' in {}",
                        package_name,
                        dir_name,
                        manifest_path.display()
                    ),
                ));
            }

            if !workspace_crate_names.insert(package_name.clone()) {
                return Err(RhError::new(
                    ErrorCode::Config,
                    format!("duplicate workspace crate name '{package_name}'"),
                ));
            }

            listed_crate_dirs.insert(member_dir.clone());
            raw_members.push(RawMember {
                dir_name,
                package_name,
                dir_path: member_dir,
                doc,
            });
        }

        // Verify that every crates/*/Cargo.toml directory on disk is accounted for in [workspace].members.
        let crates_parent = workspace_root.join("crates");
        if crates_parent.is_dir() {
            let mut disk_entries = Vec::new();
            for entry in fs::read_dir(&crates_parent)? {
                let entry = entry?;
                let path = entry.path();
                if path.is_dir() && path.join("Cargo.toml").is_file() {
                    disk_entries.push(path);
                }
            }
            disk_entries.sort();
            for disk_crate_dir in disk_entries {
                if !listed_crate_dirs.contains(&disk_crate_dir) {
                    return Err(RhError::new(
                        ErrorCode::Config,
                        format!(
                            "crate directory {} contains Cargo.toml on disk but is not listed in [workspace].members",
                            disk_crate_dir.display()
                        ),
                    ));
                }
            }
        }

        let mut crates = BTreeMap::new();
        for member in raw_members {
            let mut normal_set = BTreeSet::new();
            let mut dev_set = BTreeSet::new();

            collect_workspace_deps(
                member.doc.get("dependencies"),
                &workspace_crate_names,
                &mut normal_set,
            );
            collect_workspace_deps(
                member.doc.get("dev-dependencies"),
                &workspace_crate_names,
                &mut dev_set,
            );

            // Also inspect target-specific dependency tables if present.
            if let Some(targets) = member.doc.get("target").and_then(toml::Value::as_table) {
                for target_cfg in targets.values() {
                    collect_workspace_deps(
                        target_cfg.get("dependencies"),
                        &workspace_crate_names,
                        &mut normal_set,
                    );
                    collect_workspace_deps(
                        target_cfg.get("dev-dependencies"),
                        &workspace_crate_names,
                        &mut dev_set,
                    );
                }
            }

            let node = CrateNode::with_package_name(
                member.dir_name,
                member.package_name,
                member.dir_path,
                normal_set.into_iter().collect(),
                dev_set.into_iter().collect(),
            );
            crates.insert(node.name.clone(), node);
        }

        Ok(Self {
            workspace_root: workspace_root.to_path_buf(),
            crates,
        })
    }
}

fn collect_workspace_deps(
    section: Option<&toml::Value>,
    workspace_crate_names: &BTreeSet<String>,
    out: &mut BTreeSet<String>,
) {
    let Some(table) = section.and_then(toml::Value::as_table) else {
        return;
    };
    for (dep_key, dep_val) in table {
        let package_name = dep_val
            .as_table()
            .and_then(|t| t.get("package"))
            .and_then(toml::Value::as_str)
            .unwrap_or(dep_key.as_str());
        if workspace_crate_names.contains(package_name) {
            out.insert(package_name.to_string());
        }
    }
}
