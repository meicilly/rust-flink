use crate::{invalid, io_error, paths::regular_file};
use rh_common_error::Result;
use std::{collections::BTreeMap, path::PathBuf};

const DEFAULTS: [(&str, &str); 8] = [
    ("jobmanager.rpc.address", "127.0.0.1"),
    ("jobmanager.rpc.port", "6123"),
    ("rest.address", "127.0.0.1"),
    ("rest.port", "8081"),
    ("taskmanager.numberOfTaskSlots", "1"),
    ("parallelism.default", "1"),
    ("state.backend.type", "hashmap"),
    ("execution.checkpointing.interval", "3min"),
];

/// Inputs for a standalone release. By default the launchers use externally
/// supplied binaries and assembly will never replace a non-empty directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DistributionConfig {
    pub distribution_name: String,
    pub version: String,
    pub rust_flink_version: String,
    pub flink_compat_version: String,
    /// Directory of prebuilt native programs, such as Cargo's target/release.
    pub binary_source_dir: Option<PathBuf>,
    /// Basenames to stage in addition to the known programs. Any listed program
    /// (including a known one) must be present.
    pub required_binaries: Vec<String>,
    /// Flat Flink keys, shared by config.yaml and the native config.toml.
    pub config_overrides: BTreeMap<String, String>,
    pub extra_lib_files: Vec<PathBuf>,
    pub extra_example_files: Vec<PathBuf>,
    pub overwrite: bool,
}

impl Default for DistributionConfig {
    fn default() -> Self {
        Self {
            distribution_name: "rust-flink".into(),
            version: "2.0.0".into(),
            rust_flink_version: env!("CARGO_PKG_VERSION").into(),
            flink_compat_version: "2.0.0".into(),
            binary_source_dir: None,
            required_binaries: Vec::new(),
            config_overrides: BTreeMap::new(),
            extra_lib_files: Vec::new(),
            extra_example_files: Vec::new(),
            overwrite: false,
        }
    }
}

impl DistributionConfig {
    /// Check identifiers, staging requirements and YAML keys before writing.
    pub fn validate(&self) -> Result<()> {
        for (field, value) in [
            ("distribution_name", &self.distribution_name),
            ("version", &self.version),
            ("rust_flink_version", &self.rust_flink_version),
            ("flink_compat_version", &self.flink_compat_version),
        ] {
            validate_identifier(field, value)?;
        }
        for name in &self.required_binaries {
            validate_identifier("required binary", name)?;
        }
        if let Some(dir) = &self.binary_source_dir {
            if !dir.is_dir() {
                return Err(io_error(format!(
                    "binary source directory not found: {}",
                    dir.display()
                )));
            }
            for name in &self.required_binaries {
                regular_file(&dir.join(name))
                    .map_err(|e| io_error(format!("required binary unavailable: {}", e.message)))?;
            }
        } else if let Some(name) = self.required_binaries.first() {
            return Err(io_error(format!(
                "required binary {name} needs a binary_source_dir"
            )));
        }
        for key in self.config_overrides.keys() {
            if key.split('.').any(|part| {
                part.is_empty()
                    || !part
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
            }) || !key.starts_with(|c: char| c.is_ascii_alphanumeric())
            {
                return Err(invalid(format!("invalid Flink configuration key {key:?}")));
            }
        }
        Ok(())
    }

    pub(crate) fn settings(&self) -> BTreeMap<&str, &str> {
        let mut settings = BTreeMap::from(DEFAULTS);
        settings.extend(
            self.config_overrides
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str())),
        );
        settings
    }
}

pub(crate) fn validate_identifier(field: &str, value: &str) -> Result<()> {
    if !value.starts_with(|c: char| c.is_ascii_alphanumeric())
        || !value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'+'))
    {
        return Err(invalid(format!("invalid {field}: {value:?}")));
    }
    Ok(())
}

/// Emit a flat YAML mapping. Use the YAML 1.2 double-quoted (JSON) syntax
/// for values that could introduce comments, structures or additional keys.
pub(crate) fn yaml(settings: &BTreeMap<&str, &str>) -> Result<String> {
    let mut output = String::new();
    for (key, value) in settings {
        output.push_str(key);
        output.push_str(": ");
        if !value.eq_ignore_ascii_case("null")
            && value.starts_with(|c: char| c.is_ascii_alphanumeric())
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            output.push_str(value);
        } else {
            let quoted = serde_json::to_string(value).map_err(|e| invalid(e.to_string()))?;
            // JSON permits C1 controls and Unicode line separators literally.
            // Escape them so YAML readers preserve a single scalar and line.
            for c in quoted.chars() {
                if c.is_control() || matches!(c, '\u{2028}' | '\u{2029}' | '\u{fffe}' | '\u{ffff}')
                {
                    output.push_str(&format!("\\u{:04x}", c as u32));
                } else {
                    output.push(c);
                }
            }
        }
        output.push('\n');
    }
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_identifiers_and_configuration_keys() {
        for field in [
            "", " ", ".", "..", "../test", "dir/name", "a\\b", "/abs", "-x", "abc\n",
        ] {
            let mut config = DistributionConfig {
                version: field.into(),
                ..Default::default()
            };
            assert!(config.validate().is_err(), "{field:?}");
            config.version = "2.0.0-rc.1+build".into();
            config.distribution_name = field.into();
            assert!(config.validate().is_err(), "{field:?}");
        }
        for key in ["", ".value", "bad..key", "rest.port: 80\nother", "#comment"] {
            let mut config = DistributionConfig::default();
            config.config_overrides.insert(key.into(), "test".into());
            assert!(config.validate().is_err(), "{key:?}");
        }
    }

    #[test]
    fn yaml_quotes_special_and_multiline_values() -> Result<()> {
        let value = "x: 1 # comment\nrest.port: \"1\"\u{85}\u{2028}";
        let text = yaml(&BTreeMap::from([
            ("custom.value", value),
            ("custom.word", "null"),
            ("rest.port", "8123"),
        ]))?;
        assert_eq!(text.lines().count(), 3);
        assert!(text.contains("custom.word: \"null\"\n"));
        assert!(!text.contains(['\u{85}', '\u{2028}']));
        let quoted = text
            .lines()
            .next()
            .unwrap()
            .strip_prefix("custom.value: ")
            .unwrap();
        assert_eq!(serde_json::from_str::<String>(quoted).unwrap(), value);
        assert!(text.contains("rest.port: 8123\n"));
        Ok(())
    }
}
