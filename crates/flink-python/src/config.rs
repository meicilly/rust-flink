//! Python worker configuration using Flink's dotted option names.

use crate::{config_error, FRAME_HEADER_LEN};
use rh_common_config::Configuration;
use rh_common_error::Result;
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PythonExecutionMode {
    #[default]
    Process,
    Thread,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PythonConfigOptions {
    pub bundle_size: usize,
    pub bundle_time_ms: u64,
    pub arrow_batch_size: usize,
    pub executable: String,
    pub client_executable: String,
    pub execution_mode: PythonExecutionMode,
    pub files: Vec<String>,
    /// Local archive paths with an optional #target directory name.
    pub archives: Vec<String>,
    /// Local requirements file with an optional #package-cache directory.
    pub requirements: Option<String>,
    pub env: BTreeMap<String, String>,
    /// Capacity in bytes for each direction of an in-memory worker stream.
    pub buffer_memory_size: usize,
    /// Wire limit, including the length prefix and fixed header.
    pub max_frame_bytes: usize,
    /// Deadline for a complete request, including all its outputs.
    pub worker_timeout_ms: u64,
}

impl Default for PythonConfigOptions {
    fn default() -> Self {
        Self {
            bundle_size: 100_000,
            bundle_time_ms: 1_000,
            arrow_batch_size: 10_000,
            executable: "python3".into(),
            client_executable: "python3".into(),
            execution_mode: PythonExecutionMode::Process,
            files: Vec::new(),
            archives: Vec::new(),
            requirements: None,
            env: BTreeMap::new(),
            buffer_memory_size: 64 * 1024,
            max_frame_bytes: 16 * 1024 * 1024,
            worker_timeout_ms: 30_000,
        }
    }
}

impl PythonConfigOptions {
    pub const BUNDLE_SIZE: &'static str = "python.fn-execution.bundle.size";
    pub const BUNDLE_TIME: &'static str = "python.fn-execution.bundle.time";
    pub const ARROW_BATCH_SIZE: &'static str = "python.fn-execution.arrow.batch.size";
    pub const EXECUTABLE: &'static str = "python.executable";
    pub const CLIENT_EXECUTABLE: &'static str = "python.client.executable";
    pub const EXECUTION_MODE: &'static str = "python.execution-mode";
    pub const FILES: &'static str = "python.files";
    pub const ARCHIVES: &'static str = "python.archives";
    pub const REQUIREMENTS: &'static str = "python.requirements";
    pub const PYTHON_PATH: &'static str = "python.pythonpath";
    /// Local environment directory or archive with an optional #alias.
    pub const VENV: &'static str = "python.venv";
    pub const CONDA: &'static str = "python.conda";
    /// Persistent content cache, separate from the optional input wheelhouse.
    pub const REQUIREMENTS_CACHE_DIR: &'static str = "python.requirements.cache-dir";
    pub const ENV: &'static str = "python.env";
    pub const BUFFER_MEMORY_SIZE: &'static str = "python.fn-execution.buffer.memory.size";
    pub const MAX_FRAME_BYTES: &'static str = "python.fn-execution.max-frame-bytes";
    pub const WORKER_TIMEOUT_MS: &'static str = "python.fn-execution.worker-timeout-ms";

    pub fn from_map(values: &BTreeMap<String, String>) -> Result<Self> {
        let mut config = Configuration::new();
        for (key, value) in values {
            config.set(key, value);
        }
        Self::from_configuration(&config)
    }

    /// File and archive lists are comma-separated. The environment accepts
    /// either a JSON string map or comma-separated NAME=value assignments.
    /// The two bridge-specific limits also accept the field names
    /// `max_frame_bytes` and `worker_timeout_ms` when the dotted keys are absent.
    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        let defaults = Self::default();
        let get = |key| config.get_string(key).map(str::trim);
        let key_or_field = |key, field| if get(key).is_some() { key } else { field };
        let list = |key| {
            get(key)
                .map(|s| s.split(',').map(|v| v.trim().to_owned()).collect())
                .unwrap_or_default()
        };
        let execution_mode = match get(Self::EXECUTION_MODE) {
            None => defaults.execution_mode,
            Some(s) if s.eq_ignore_ascii_case("process") => PythonExecutionMode::Process,
            Some(s) if s.eq_ignore_ascii_case("thread") => PythonExecutionMode::Thread,
            _ => {
                return Err(config_error(
                    "python.execution-mode must be process or thread",
                ))
            }
        };
        let mut env = get(Self::ENV)
            .map(parse_env)
            .transpose()?
            .unwrap_or_default();
        if get(Self::VENV).is_some() && get(Self::CONDA).is_some() {
            return Err(config_error("choose either python.venv or python.conda"));
        }
        // Preserve the public options layout, including existing struct literals.
        for (key, name) in [
            (Self::VENV, "VIRTUAL_ENV"),
            (Self::CONDA, "CONDA_PREFIX"),
            (
                Self::REQUIREMENTS_CACHE_DIR,
                "_PYTHON_REQUIREMENTS_CACHE_DIR",
            ),
        ] {
            if let Some(path) = get(key) {
                if path.is_empty() {
                    return Err(config_error(format!("empty {key}")));
                }
                env.insert(name.into(), path.into());
            }
        }
        if let Some(path) = get(Self::PYTHON_PATH) {
            let mut paths = std::env::split_paths(path);
            let existing = env.get("PYTHONPATH").map(String::as_str).unwrap_or("");
            let joined =
                std::env::join_paths(paths.by_ref().chain(std::env::split_paths(existing)))
                    .map_err(|e| config_error(e.to_string()))?;
            env.insert("PYTHONPATH".into(), joined.to_string_lossy().into_owned());
        }
        let options = Self {
            bundle_size: config
                .get_usize(Self::BUNDLE_SIZE)?
                .unwrap_or(defaults.bundle_size),
            bundle_time_ms: config
                .get_u64(Self::BUNDLE_TIME)?
                .unwrap_or(defaults.bundle_time_ms),
            arrow_batch_size: config
                .get_usize(Self::ARROW_BATCH_SIZE)?
                .unwrap_or(defaults.arrow_batch_size),
            executable: get(Self::EXECUTABLE).unwrap_or(&defaults.executable).into(),
            client_executable: get(Self::CLIENT_EXECUTABLE)
                .unwrap_or(&defaults.client_executable)
                .into(),
            execution_mode,
            files: list(Self::FILES),
            archives: list(Self::ARCHIVES),
            requirements: get(Self::REQUIREMENTS).map(str::to_owned),
            env,
            buffer_memory_size: get(Self::BUFFER_MEMORY_SIZE)
                .map(parse_bytes)
                .transpose()?
                .unwrap_or(defaults.buffer_memory_size),
            max_frame_bytes: config
                .get_usize(key_or_field(Self::MAX_FRAME_BYTES, "max_frame_bytes"))?
                .unwrap_or(defaults.max_frame_bytes),
            worker_timeout_ms: config
                .get_u64(key_or_field(Self::WORKER_TIMEOUT_MS, "worker_timeout_ms"))?
                .unwrap_or(defaults.worker_timeout_ms),
        };
        options.validate()?;
        Ok(options)
    }

    pub fn effective_arrow_batch_size(&self) -> usize {
        self.arrow_batch_size.min(self.bundle_size)
    }

    /// Also call this at component boundaries for directly constructed options.
    pub fn validate(&self) -> Result<()> {
        for (key, zero) in [
            (Self::BUNDLE_SIZE, self.bundle_size == 0),
            (Self::BUNDLE_TIME, self.bundle_time_ms == 0),
            (Self::ARROW_BATCH_SIZE, self.arrow_batch_size == 0),
            (Self::BUFFER_MEMORY_SIZE, self.buffer_memory_size == 0),
            (Self::WORKER_TIMEOUT_MS, self.worker_timeout_ms == 0),
        ] {
            if zero {
                return Err(config_error(format!("{key} must be positive")));
            }
        }
        if self.max_frame_bytes <= FRAME_HEADER_LEN
            || self.max_frame_bytes - FRAME_HEADER_LEN > u32::MAX as usize
        {
            return Err(config_error(format!("invalid {}", Self::MAX_FRAME_BYTES)));
        }
        for (key, value) in [
            (Self::EXECUTABLE, &self.executable),
            (Self::CLIENT_EXECUTABLE, &self.client_executable),
        ] {
            if value.trim().is_empty() || value.contains('\0') {
                return Err(config_error(format!("invalid {key}")));
            }
        }
        for path in self
            .files
            .iter()
            .chain(&self.archives)
            .chain(&self.requirements)
        {
            if path.trim().is_empty() || path.contains('\0') {
                return Err(config_error("invalid Python dependency path"));
            }
        }
        for entry in self.archives.iter().chain(&self.requirements) {
            if entry.split('#').any(|s| s.trim().is_empty()) || entry.matches('#').count() > 1 {
                return Err(config_error("expected path or path#target"));
            }
        }
        for (name, value) in &self.env {
            if name.trim().is_empty() || name.contains(['=', '\0']) || value.contains('\0') {
                return Err(config_error("invalid python.env assignment"));
            }
        }
        Ok(())
    }
}

fn parse_bytes(value: &str) -> Result<usize> {
    let end = value
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(value.len());
    let (number, unit) = value.split_at(end);
    let multiplier = match unit.trim().to_ascii_lowercase().as_str() {
        "" | "b" | "bytes" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        _ => return Err(config_error("invalid Python buffer memory unit")),
    };
    number
        .parse::<usize>()
        .ok()
        .and_then(|n| n.checked_mul(multiplier))
        .ok_or_else(|| config_error("invalid Python buffer memory size"))
}

fn parse_env(value: &str) -> Result<BTreeMap<String, String>> {
    if value.starts_with('{') {
        return serde_json::from_str(value)
            .map_err(|e| config_error(format!("invalid python.env: {e}")));
    }
    let mut env = BTreeMap::new();
    for pair in value.split(',') {
        let (name, value) = pair
            .split_once('=')
            .ok_or_else(|| config_error("expected NAME=value in python.env"))?;
        if env
            .insert(name.trim().into(), value.trim().into())
            .is_some()
        {
            return Err(config_error("duplicate python.env key"));
        }
    }
    Ok(env)
}
