//! Flink-style `state.backend.spillable.*` configuration.

use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use std::path::{Path, PathBuf};

const PREFIX: &str = "state.backend.spillable.";
const MIB: u64 = 1024 * 1024;

/// Settings for a single keyed backend. Sizes accept integral byte counts
/// or Flink binary memory units such as `64 mb` and `1 GiB`.
#[derive(Clone, Debug, PartialEq)]
pub struct SpillableOptions {
    /// Hard ceiling for resident serialized entries.
    pub memory_budget_bytes: u64,
    /// Start evicting when usage exceeds this fraction of the budget.
    pub spill_trigger_ratio: f64,
    /// Low watermark for a round of LRU eviction.
    pub target_memory_ratio: f64,
    /// Parent of a fresh private directory. Defaults to the system temp directory.
    pub spill_dir: Option<PathBuf>,
    /// Roll before exceeding this limit. An oversized record gets its own file.
    pub max_segment_size_bytes: u64,
    /// Fraction of physical spill bytes that must be obsolete to compact.
    pub compact_tombstone_ratio: f64,
    /// Offload eviction between the trigger and the hard ceiling to a worker.
    pub async_spill_enabled: bool,
    /// Verify local record CRCs on read. Checkpoint CRCs are always verified.
    pub verify_checksums: bool,
}

pub type SpillableStateBackendConfig = SpillableOptions;

impl Default for SpillableOptions {
    fn default() -> Self {
        Self {
            memory_budget_bytes: 64 * MIB,
            spill_trigger_ratio: 0.85,
            target_memory_ratio: 0.65,
            spill_dir: None,
            max_segment_size_bytes: 16 * MIB,
            compact_tombstone_ratio: 0.5,
            async_spill_enabled: false,
            verify_checksums: true,
        }
    }
}

fn invalid(key: &str, reason: &str) -> RhError {
    RhError::new(ErrorCode::Config, format!("{PREFIX}{key} {reason}"))
}

fn bytes(key: &str, input: &str) -> Result<u64> {
    let end = input
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(input.len());
    let unit = match input[end..].trim().to_ascii_lowercase().as_str() {
        "" | "b" | "bytes" => 1,
        "k" | "kb" | "kib" | "kibibytes" => 1024,
        "m" | "mb" | "mib" | "mebibytes" => MIB,
        "g" | "gb" | "gib" | "gibibytes" => MIB * 1024,
        "t" | "tb" | "tib" | "tebibytes" => MIB * MIB,
        _ => return Err(invalid(key, "has an invalid memory unit")),
    };
    input[..end]
        .parse::<u64>()
        .ok()
        .and_then(|n| n.checked_mul(unit))
        .ok_or_else(|| invalid(key, "requires an integral memory size"))
}

impl SpillableOptions {
    /// Use field names with hyphens in place of underscores, prefixed with
    /// `state.backend.spillable.`. Size options also accept the shorter forms
    /// `memory-budget` and `max-segment-size`, and Flink's `chunk-size`.
    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        let mut options = Self::default();
        let get = |suffix: &str| {
            config
                .get_string(&format!("{PREFIX}{suffix}"))
                .map(str::trim)
        };
        if let Some(value) = get("memory-budget-bytes").or_else(|| get("memory-budget")) {
            options.memory_budget_bytes = bytes("memory-budget-bytes", value)?;
        }
        if let Some(value) = get("max-segment-size-bytes")
            .or_else(|| get("max-segment-size"))
            .or_else(|| get("chunk-size"))
        {
            options.max_segment_size_bytes = bytes("max-segment-size-bytes", value)?;
        }
        for (key, ratio) in [
            ("spill-trigger-ratio", &mut options.spill_trigger_ratio),
            ("target-memory-ratio", &mut options.target_memory_ratio),
            (
                "compact-tombstone-ratio",
                &mut options.compact_tombstone_ratio,
            ),
        ] {
            if let Some(value) = get(key) {
                *ratio = value
                    .parse()
                    .map_err(|_| invalid(key, "requires a ratio"))?;
            }
        }
        for (key, flag) in [
            ("async-spill-enabled", &mut options.async_spill_enabled),
            ("verify-checksums", &mut options.verify_checksums),
        ] {
            if let Some(value) = get(key) {
                *flag = value
                    .to_ascii_lowercase()
                    .parse()
                    .map_err(|_| invalid(key, "must be true or false"))?;
            }
        }
        options.spill_dir = get("spill-dir").map(PathBuf::from);
        options.validate()?;
        Ok(options)
    }

    pub fn validate(&self) -> Result<()> {
        for (key, size) in [
            ("memory-budget-bytes", self.memory_budget_bytes),
            ("max-segment-size-bytes", self.max_segment_size_bytes),
        ] {
            if size == 0 || size > i64::MAX as u64 {
                return Err(invalid(key, "must be a positive Flink memory size"));
            }
        }
        for (key, ratio) in [
            ("spill-trigger-ratio", self.spill_trigger_ratio),
            ("target-memory-ratio", self.target_memory_ratio),
            ("compact-tombstone-ratio", self.compact_tombstone_ratio),
        ] {
            if !(ratio > 0.0 && ratio <= 1.0) {
                return Err(invalid(key, "must be in (0, 1]"));
            }
        }
        if self.target_memory_ratio >= self.spill_trigger_ratio {
            return Err(invalid(
                "target-memory-ratio",
                "must be below spill-trigger-ratio",
            ));
        }
        self.local_root()?;
        Ok(())
    }

    pub(crate) fn local_root(&self) -> Result<Option<&Path>> {
        let Some(path) = self.spill_dir.as_deref() else {
            return Ok(None);
        };
        match path.to_str() {
            Some(s) if s.trim().is_empty() => Err(invalid("spill-dir", "must not be empty")),
            Some(s) if s.starts_with("file:///") => Ok(Some(Path::new(&s["file://".len()..]))),
            Some(s) if s.contains("://") => Err(invalid("spill-dir", "must be local")),
            _ => Ok(Some(path)),
        }
    }

    pub(crate) fn trigger(&self) -> u64 {
        (self.memory_budget_bytes as f64 * self.spill_trigger_ratio) as u64
    }

    pub(crate) fn target(&self) -> u64 {
        (self.memory_budget_bytes as f64 * self.target_memory_ratio) as u64
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dotted_settings_and_binary_memory_units() -> Result<()> {
        let config = Configuration::from_toml(
            r#"
            [state.backend.spillable]
            memory-budget = "2 MiB"
            spill-trigger-ratio = 0.9
            target-memory-ratio = 0.4
            spill-dir = "file:///tmp/spill"
            chunk-size = "128 kb"
            compact-tombstone-ratio = 0.25
            async-spill-enabled = true
            verify-checksums = "FALSE"
        "#,
        )?;
        let options = SpillableOptions::from_configuration(&config)?;
        assert_eq!(options.memory_budget_bytes, 2 * MIB);
        assert_eq!(options.spill_trigger_ratio, 0.9);
        assert_eq!(options.target_memory_ratio, 0.4);
        assert_eq!(options.local_root()?, Some(Path::new("/tmp/spill")));
        assert_eq!(options.max_segment_size_bytes, 128 * 1024);
        assert_eq!(options.compact_tombstone_ratio, 0.25);
        assert!(options.async_spill_enabled);
        assert!(!options.verify_checksums);
        assert_eq!(
            SpillableOptions::from_configuration(&Configuration::new())?,
            SpillableOptions::default()
        );
        Ok(())
    }

    #[test]
    fn rejects_bad_sizes_paths_flags_and_ratios() {
        for (key, value) in [
            ("memory-budget-bytes", "0"),
            ("memory-budget-bytes", "-1"),
            ("memory-budget-bytes", "9223372036854775808"),
            ("max-segment-size-bytes", "0"),
            ("max-segment-size-bytes", "17592186044416 TiB"),
            ("max-segment-size-bytes", "3.5 kiB"),
            ("spill-trigger-ratio", "0"),
            ("spill-trigger-ratio", "1.01"),
            ("target-memory-ratio", "0.85"),
            ("target-memory-ratio", "-0.2"),
            ("target-memory-ratio", "NaN"),
            ("compact-tombstone-ratio", "inf"),
            ("compact-tombstone-ratio", "0"),
            ("spill-dir", " "),
            ("spill-dir", "s3://bucket"),
            ("async-spill-enabled", "yes"),
            ("verify-checksums", "1"),
        ] {
            let mut config = Configuration::new();
            config.set(format!("{PREFIX}{key}"), value);
            let error = SpillableOptions::from_configuration(&config).unwrap_err();
            assert_eq!(error.code, ErrorCode::Config);
            assert!(error.message.contains(key), "{error}");
        }
    }
}
