use crate::{invalid, QuickstartTemplate};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;

/// Settings shared by the preview and filesystem generator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct QuickstartConfig {
    pub package_name: String,
    #[serde(default = "default_version")]
    pub version: String,
    pub template: QuickstartTemplate,
    /// Relative workspace paths are resolved by Cargo from the generated manifest.
    pub rust_flink_workspace: Option<PathBuf>,
    /// Replace only the four template files in an existing project.
    #[serde(default)]
    pub overwrite: bool,
}

fn default_version() -> String {
    "0.1.0".into()
}

impl QuickstartConfig {
    pub fn new(package_name: impl Into<String>, template: QuickstartTemplate) -> Self {
        Self {
            package_name: package_name.into(),
            version: default_version(),
            template,
            rust_flink_workspace: None,
            overwrite: false,
        }
    }

    pub fn with_version(mut self, version: impl Into<String>) -> Self {
        self.version = version.into();
        self
    }

    pub fn with_rust_flink_workspace(mut self, workspace: impl Into<PathBuf>) -> Self {
        self.rust_flink_workspace = Some(workspace.into());
        self
    }

    pub fn with_overwrite(mut self, overwrite: bool) -> Self {
        self.overwrite = overwrite;
        self
    }

    /// Check all values before rendering, including those loaded through Serde.
    pub fn validate(&self) -> Result<()> {
        validate_package_name(&self.package_name)?;
        if !valid_version(&self.version) {
            return Err(invalid(format!(
                "invalid package version {:?}, expected MAJOR.MINOR.PATCH[-pre][+build]",
                self.version
            )));
        }
        if let Some(workspace) = &self.rust_flink_workspace {
            if workspace
                .to_str()
                .is_none_or(|path| path.is_empty() || path.contains('\0'))
            {
                return Err(invalid(
                    "rust_flink_workspace must be a nonempty UTF-8 path without NUL",
                ));
            }
        }
        Ok(())
    }
}

fn validate_package_name(name: &str) -> Result<()> {
    const STRICT: &[&str] = &[
        "as", "async", "await", "break", "const", "continue", "crate", "dyn", "else", "enum",
        "extern", "false", "fn", "for", "if", "impl", "in", "let", "loop", "match", "mod", "move",
        "mut", "pub", "ref", "return", "self", "Self", "static", "struct", "super", "trait",
        "true", "type", "unsafe", "use", "where", "while",
    ];
    const RESERVED: &[&str] = &[
        "abstract", "become", "box", "do", "final", "gen", "macro", "override", "priv", "try",
        "typeof", "unsized", "virtual", "yield",
    ];
    const WEAK: &[&str] = &["macro_rules", "raw", "safe", "union"];
    if !name.starts_with(|ch: char| ch.is_ascii_alphabetic()) {
        return Err(invalid(format!(
            "package name {name:?} must start with an ASCII letter"
        )));
    }
    if STRICT.contains(&name) || RESERVED.contains(&name) || WEAK.contains(&name) {
        return Err(invalid(format!("package name {name:?} is a Rust keyword")));
    }
    let mut separator = false;
    for byte in name.bytes() {
        if byte.is_ascii_alphanumeric() {
            separator = false;
        } else if matches!(byte, b'-' | b'_') && !separator {
            separator = true;
        } else {
            return Err(invalid(format!(
                "invalid package name {name:?}, use ASCII letters, digits and single '-' or '_' separators"
            )));
        }
    }
    if name.ends_with('-') {
        return Err(invalid(format!("package name {name:?} cannot end in '-'")));
    }
    Ok(())
}

fn valid_version(mut version: &str) -> bool {
    if let Some((base, build)) = version.split_once('+') {
        if !build.split('.').all(valid_identifier) {
            return false;
        }
        version = base;
    }
    if let Some((base, pre)) = version.split_once('-') {
        if !pre.split('.').all(|id| {
            valid_identifier(id) && (!id.bytes().all(|b| b.is_ascii_digit()) || !leading_zero(id))
        }) {
            return false;
        }
        version = base;
    }
    let mut parts = version.split('.');
    (0..3).all(|_| {
        parts
            .next()
            .is_some_and(|part| !leading_zero(part) && part.parse::<u64>().is_ok())
    }) && parts.next().is_none()
}

fn leading_zero(s: &str) -> bool {
    s.len() > 1 && s.starts_with('0')
}

fn valid_identifier(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
}

#[cfg(test)]
mod tests {
    use super::*;
    use rh_common_error::ErrorCode;

    #[test]
    fn serde_and_constructor_have_the_same_defaults() {
        let config: QuickstartConfig =
            serde_json::from_str(r#"{"package_name":"sales-job","template":"datastream-v2"}"#)
                .unwrap();
        assert_eq!(
            config,
            QuickstartConfig::new("sales-job", QuickstartTemplate::DataStreamV2)
        );
        assert_eq!(config.version, "0.1.0");
        assert!(config.rust_flink_workspace.is_none());
        assert!(!config.overwrite);

        let custom = config
            .with_overwrite(true)
            .with_version("2.3.4-rc.1+local")
            .with_rust_flink_workspace("../rust-flink");
        let json = serde_json::to_string(&custom).unwrap();
        assert_eq!(
            serde_json::from_str::<QuickstartConfig>(&json).unwrap(),
            custom
        );
    }

    #[test]
    fn accepts_ascii_package_names_without_changing_them() {
        for name in ["a", "job2", "Sales-v2_local", "order-events", "job_"] {
            let config = QuickstartConfig::new(name, QuickstartTemplate::TableSql);
            config.validate().unwrap();
            assert_eq!(config.package_name, name);
        }
    }

    #[test]
    fn rejects_unsafe_package_names_and_keywords() {
        for name in [
            "",
            " ",
            "1job",
            "_job",
            "-job",
            "my job",
            "a\nb",
            "a.b",
            "../job",
            "a..b",
            "/tmp",
            "a/b",
            "a\\b",
            "a:job",
            "a!",
            "作业",
            "job-",
            "a--b",
            "a__b",
            "a-_b",
            "fn",
            "struct",
            "impl",
            "match",
            "async",
            "crate",
            "self",
            "Self",
            "super",
            "type",
            "dyn",
            "await",
            "try",
            "unsafe",
            "yield",
            "macro_rules",
            "raw",
            "safe",
            "union",
        ] {
            let error = QuickstartConfig::new(name, QuickstartTemplate::DataStreamV2)
                .validate()
                .expect_err(name);
            assert_eq!(error.code(), ErrorCode::Config);
            assert!(error.message.contains("package name"), "{error}");
        }
    }

    #[test]
    fn accepts_semver_and_distinguishes_build_from_prerelease() {
        for value in [
            "0.0.0",
            "1.2.3",
            "12.34.56-rc.0",
            "1.0.0+001",
            "1.2.3-01a+build-1",
            "2.0.1-alpha-1.3+linux.007",
        ] {
            assert!(valid_version(value), "{value:?}");
        }
    }

    #[test]
    fn rejects_malformed_versions() {
        for value in [
            "",
            "1",
            "1.2",
            "1.2.",
            "1..3",
            ".2.3",
            "1.2.3.4",
            " 1.2.3",
            "1.2.3\n",
            "1.2.3\r\n",
            "v1.2.3",
            "1.-1.0",
            "0.01.3",
            "00.1.2",
            "1.2.03",
            "1.2.x",
            "18446744073709551616.0.0",
            "1.2.3-",
            "1.2.3+",
            "1.2.3-01",
            "1.2.3-rc..1",
            "1.2.3-.rc",
            "1.2.3-alpha_1",
            "1.2.3-α",
            "1.2.3-+abc",
            "1.2.3+a+b",
            "1.2.3+a.",
            "1.2.3+build\n",
            "1.2.3+test/one",
        ] {
            let error = QuickstartConfig::new("sales", QuickstartTemplate::TableSql)
                .with_version(value)
                .validate()
                .expect_err(value);
            assert_eq!(error.code(), ErrorCode::Config);
            assert!(error.message.contains("version"), "{error}");
        }
    }

    #[test]
    fn rejects_unusable_workspace_paths() {
        for path in ["", "bad\0path"] {
            let config = QuickstartConfig::new("sales", QuickstartTemplate::TableSql)
                .with_rust_flink_workspace(path);
            assert!(config.validate().is_err());
        }
    }
}
