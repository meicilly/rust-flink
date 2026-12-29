//! Pure-`std` crate, directory, and source file naming rules (`R-NAME-01`..`R-NAME-03`).

use std::fs;
use std::path::Path;

use rh_common_error::Result;

use crate::report::ArchitectureViolation;
use crate::workspace::{CrateNode, WorkspaceGraph};

/// Rule ID enforcing crate naming conventions, `package.name` match, and `src/lib.rs` or `src/main.rs` presence.
pub const RULE_NAME_CRATE: &str = "R-NAME-01";
/// Rule ID enforcing `snake_case` directory and `.rs` file stems (with `src/bin/*.rs` kebab-case CLI whitelist).
pub const RULE_NAME_SNAKE_CASE: &str = "R-NAME-02";
/// Rule ID forbidding residual `.java`, `.scala`, or `.kt` source files under `src/`.
pub const RULE_NAME_NO_JVM_SOURCES: &str = "R-NAME-03";

/// Top-level crate subdirectories scanned by naming rules.
const SCANNED_SUBDIRS: [&str; 4] = ["src", "tests", "benches", "examples"];

/// Forbidden JVM source extensions under `src/`.
const FORBIDDEN_JVM_EXTENSIONS: [&str; 3] = ["java", "scala", "kt"];

/// Validates crate naming convention (`rh-common-*` or `flink-*`, lowercase ASCII + digits + single hyphens).
pub fn is_valid_crate_name(name: &str) -> bool {
    let suffix = if let Some(rest) = name.strip_prefix("rh-common-") {
        rest
    } else if let Some(rest) = name.strip_prefix("flink-") {
        rest
    } else {
        return false;
    };

    if suffix.is_empty() {
        return false;
    }

    suffix.split('-').all(|segment| {
        !segment.is_empty()
            && segment
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
    })
}

/// Validates strict `snake_case`: first char `[a-z]`, remaining `[a-z0-9_]`, no uppercase, hyphen, or double underscore.
pub fn is_snake_case(stem: &str) -> bool {
    let bytes = stem.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_lowercase() {
        return false;
    }
    if stem.contains("__") {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
}

/// Validates `kebab-case` CLI entry name for `src/bin/*.rs`: first char `[a-z]`, remaining `[a-z0-9-]`,
/// no consecutive hyphens and no trailing hyphen.
pub fn is_kebab_case(stem: &str) -> bool {
    let bytes = stem.as_bytes();
    if bytes.is_empty() || !bytes[0].is_ascii_lowercase() || stem.ends_with('-') {
        return false;
    }
    if stem.contains("--") {
        return false;
    }
    bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// Returns `true` if a directory basename must be skipped during naming traversal (`target` or `.` hidden dirs).
pub fn should_skip_dir(dir_name: &str) -> bool {
    dir_name == "target" || dir_name.starts_with('.')
}

/// Runs all naming rules (`R-NAME-01`..`R-NAME-03`) across every crate in `graph`.
pub fn check_naming(graph: &WorkspaceGraph) -> Result<Vec<ArchitectureViolation>> {
    let mut violations = Vec::new();
    for node in graph.crates.values() {
        violations.extend(check_crate_naming(node)?);
    }
    Ok(violations)
}

/// Runs `R-NAME-01`..`R-NAME-03` for a single crate node.
pub fn check_crate_naming(node: &CrateNode) -> Result<Vec<ArchitectureViolation>> {
    let mut violations = Vec::new();

    // R-NAME-01: crate name pattern, package.name match, and src/lib.rs or src/main.rs existence.
    if !is_valid_crate_name(&node.name) {
        violations.push(ArchitectureViolation::new(
            RULE_NAME_CRATE,
            node.name.clone(),
            format!(
                "crate name '{}' must start with 'rh-common-' or 'flink-' and use lowercase ASCII, digits, and single hyphens",
                node.name
            ),
        ));
    }

    if node.name != node.package_name {
        violations.push(ArchitectureViolation::new(
            RULE_NAME_CRATE,
            node.name.clone(),
            format!(
                "crate directory name '{}' does not match package.name '{}'",
                node.name, node.package_name
            ),
        ));
    }

    if let Some(dir_os) = node.dir_path.file_name() {
        match dir_os.to_str() {
            Some(actual_dir_name) if actual_dir_name != node.package_name => {
                if actual_dir_name == node.name {
                    // Already reported by `node.name != node.package_name` above.
                } else {
                    violations.push(ArchitectureViolation::new(
                        RULE_NAME_CRATE,
                        node.name.clone(),
                        format!(
                            "on-disk directory '{}' does not match package.name '{}'",
                            actual_dir_name, node.package_name
                        ),
                    ));
                }
            }
            None => {
                violations.push(ArchitectureViolation::new(
                    RULE_NAME_CRATE,
                    node.name.clone(),
                    format!(
                        "crate directory path contains non-UTF-8 basename: {}",
                        node.dir_path.display()
                    ),
                ));
            }
            _ => {}
        }
    }

    let has_lib_rs = node.dir_path.join("src").join("lib.rs").is_file();
    let has_main_rs = node.dir_path.join("src").join("main.rs").is_file();
    if !has_lib_rs && !has_main_rs {
        violations.push(ArchitectureViolation::new(
            RULE_NAME_CRATE,
            node.name.clone(),
            format!(
                "crate '{}' must contain either src/lib.rs or src/main.rs under {}",
                node.name,
                node.dir_path.display()
            ),
        ));
    }

    // Explicitly scan only src/, tests/, benches/, examples/, skipping target/ and hidden .*/ directories.
    if node.dir_path.is_dir() {
        for top_sub in SCANNED_SUBDIRS {
            if should_skip_dir(top_sub) {
                continue;
            }
            let sub_path = node.dir_path.join(top_sub);
            if sub_path.is_dir() {
                scan_directory(
                    &node.name,
                    &node.dir_path,
                    &sub_path,
                    top_sub == "src",
                    &mut violations,
                )?;
            }
        }
    }

    Ok(violations)
}

fn scan_directory(
    crate_name: &str,
    crate_root: &Path,
    current_dir: &Path,
    in_src_tree: bool,
    violations: &mut Vec<ArchitectureViolation>,
) -> Result<()> {
    let mut entries = Vec::new();
    for entry in fs::read_dir(current_dir)? {
        entries.push(entry?);
    }
    entries.sort_by_key(|e| e.file_name());

    let rel_current_dir = current_dir.strip_prefix(crate_root).unwrap_or(current_dir);

    for entry in entries {
        let path = entry.path();
        let file_type = entry.file_type()?;
        let os_name = entry.file_name();

        let Some(entry_name) = os_name.to_str() else {
            violations.push(ArchitectureViolation::new(
                RULE_NAME_SNAKE_CASE,
                crate_name.to_string(),
                format!("non-UTF-8 path entry under {}", rel_current_dir.display()),
            ));
            continue;
        };

        if file_type.is_dir() {
            if should_skip_dir(entry_name) {
                continue;
            }

            let rel_path = path.strip_prefix(crate_root).unwrap_or(&path);
            if !is_snake_case(entry_name) {
                violations.push(ArchitectureViolation::new(
                    RULE_NAME_SNAKE_CASE,
                    crate_name.to_string(),
                    format!(
                        "directory '{}' must use snake_case ({})",
                        entry_name,
                        rel_path.display()
                    ),
                ));
            }

            scan_directory(crate_name, crate_root, &path, in_src_tree, violations)?;
        } else if file_type.is_file() {
            let rel_path = path.strip_prefix(crate_root).unwrap_or(&path);

            // R-NAME-03: Forbid .java / .scala / .kt source files anywhere under src/.
            if in_src_tree {
                if let Some(ext) = path.extension().and_then(|e| e.to_str()) {
                    if FORBIDDEN_JVM_EXTENSIONS
                        .iter()
                        .any(|forbidden| ext.eq_ignore_ascii_case(forbidden))
                    {
                        violations.push(ArchitectureViolation::new(
                            RULE_NAME_NO_JVM_SOURCES,
                            crate_name.to_string(),
                            format!(
                                "residual JVM source file is forbidden under src/: {}",
                                rel_path.display()
                            ),
                        ));
                    }
                }
            }

            // R-NAME-02: Validate .rs file stems (snake_case everywhere; src/bin/*.rs also allows kebab-case).
            if let Some(stem) = entry_name.strip_suffix(".rs") {
                let is_src_bin_entry = rel_current_dir == Path::new("src/bin");
                let valid = if is_src_bin_entry {
                    is_snake_case(stem) || is_kebab_case(stem)
                } else {
                    is_snake_case(stem)
                };

                if !valid {
                    let rule_msg = if is_src_bin_entry {
                        format!(
                            "CLI binary file stem '{}' in {} must be snake_case or kebab-case",
                            stem,
                            rel_path.display()
                        )
                    } else {
                        format!(
                            "Rust source file stem '{}' in {} must be snake_case",
                            stem,
                            rel_path.display()
                        )
                    };
                    violations.push(ArchitectureViolation::new(
                        RULE_NAME_SNAKE_CASE,
                        crate_name.to_string(),
                        rule_msg,
                    ));
                }
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pure_std_character_validators_enforce_exact_boundaries() {
        // R-NAME-01 crate name pattern
        assert!(is_valid_crate_name("rh-common-error"));
        assert!(is_valid_crate_name("flink-core"));
        assert!(is_valid_crate_name("flink-end-to-end-tests"));
        assert!(!is_valid_crate_name("flink-"));
        assert!(!is_valid_crate_name("rh-common-"));
        assert!(!is_valid_crate_name("flink--double"));
        assert!(!is_valid_crate_name("flink-core-"));
        assert!(!is_valid_crate_name("flink_core"));
        assert!(!is_valid_crate_name("flink-Core"));
        assert!(!is_valid_crate_name("other-core"));

        // R-NAME-02 snake_case stems
        assert!(is_snake_case("lib"));
        assert!(is_snake_case("m13_architecture_gate"));
        assert!(!is_snake_case(""));
        assert!(!is_snake_case("_leading"));
        assert!(!is_snake_case("9leading"));
        assert!(!is_snake_case("double__underscore"));
        assert!(!is_snake_case("CamelCase"));
        assert!(!is_snake_case("kebab-file"));

        // R-NAME-02 src/bin/*.rs kebab-case CLI stems
        assert!(is_kebab_case("flink"));
        assert!(is_kebab_case("flink-jobmanager"));
        assert!(is_kebab_case("flink-yarn-am"));
        assert!(!is_kebab_case(""));
        assert!(!is_kebab_case("-leading"));
        assert!(!is_kebab_case("trailing-"));
        assert!(!is_kebab_case("double--hyphen"));
        assert!(!is_kebab_case("Camel-Bin"));
        assert!(!is_kebab_case("mixed_under-hyphen"));

        // Directory skip rules
        assert!(should_skip_dir("target"));
        assert!(should_skip_dir(".m1-target"));
        assert!(should_skip_dir(".m1-cargo"));
        assert!(!should_skip_dir("src"));
    }
}
