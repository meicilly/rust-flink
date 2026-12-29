use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, env, path::PathBuf, time::Duration};

pub const META_EXECUTION_MODE: &str = "m16.execution_mode";
pub const EXECUTION_MODE_RUST_NATIVE: &str = "rust_native";
pub const EXECUTION_MODE_JVM_WORKER: &str = "jvm_worker";
pub const META_JAR_PATH: &str = "m16.jar_path";
pub const META_OPERATOR_KIND: &str = "m16.operator_kind";
pub const META_OPERATOR_CLASS: &str = "m16.operator_class";
pub const META_SERIALIZED_UDF_B64: &str = "m16.serialized_udf_b64";
pub const META_KEYED: &str = "m16.keyed";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum JvmExecutionMode {
    #[default]
    RustNative,
    JvmWorker,
}

impl JvmExecutionMode {
    pub fn from_metadata<'a>(
        metadata: impl IntoIterator<Item = (&'a String, &'a String)>,
    ) -> Result<Self> {
        let mode = metadata
            .into_iter()
            .find(|(key, _)| *key == META_EXECUTION_MODE)
            .map(|(_, value)| value.as_str());
        match mode {
            None | Some(EXECUTION_MODE_RUST_NATIVE) => Ok(Self::RustNative),
            Some(EXECUTION_MODE_JVM_WORKER) => Ok(Self::JvmWorker),
            Some(other) => Err(RhError::new(
                ErrorCode::Config,
                format!("unknown {META_EXECUTION_MODE} {other:?}"),
            )),
        }
    }
}

/// InitOperator's JSON payload. The task can override the single-subtask defaults
/// after extracting the operator fields from a vertex's metadata.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct JvmOperatorMetadata {
    pub jar_path: String,
    pub operator_kind: String,
    pub operator_class: String,
    pub serialized_udf_b64: String,
    pub keyed: bool,
    pub task_name: String,
    pub subtask_index: i32,
    pub parallelism: i32,
    /// Extractor settings are strings, including JSON-encoded descriptor and
    /// tag lists. Keep their spelling and values intact on the INIT object.
    #[serde(flatten)]
    pub options: BTreeMap<String, String>,
}

impl Default for JvmOperatorMetadata {
    fn default() -> Self {
        Self {
            jar_path: String::new(),
            operator_kind: "udf".into(),
            operator_class: String::new(),
            serialized_udf_b64: String::new(),
            keyed: false,
            task_name: String::new(),
            subtask_index: 0,
            parallelism: 1,
            options: BTreeMap::new(),
        }
    }
}

impl JvmOperatorMetadata {
    /// Accepts both BTreeMap and HashMap without copying unrelated vertex metadata.
    pub fn from_metadata<'a, M>(metadata: &'a M) -> Result<Option<Self>>
    where
        &'a M: IntoIterator<Item = (&'a String, &'a String)>,
    {
        if JvmExecutionMode::from_metadata(metadata)? == JvmExecutionMode::RustNative {
            return Ok(None);
        }
        let mut init = Self::default();
        for (key, value) in metadata {
            match key.as_str() {
                META_JAR_PATH => init.jar_path.clone_from(value),
                META_OPERATOR_KIND => init.operator_kind.clone_from(value),
                META_OPERATOR_CLASS => init.operator_class.clone_from(value),
                META_SERIALIZED_UDF_B64 => init.serialized_udf_b64.clone_from(value),
                META_KEYED => {
                    init.keyed = value.parse().map_err(|_| {
                        RhError::new(ErrorCode::Config, format!("invalid {META_KEYED} {value:?}"))
                    })?;
                }
                // Routing and task identity are controlled by the runtime.
                META_EXECUTION_MODE | "m16.task_name" | "m16.subtask_index" | "m16.parallelism" => {
                }
                _ => {
                    if let Some(name) = key.strip_prefix("m16.") {
                        init.options.insert(name.to_owned(), value.clone());
                    }
                }
            }
        }
        if init.operator_class.is_empty() && init.serialized_udf_b64.is_empty() {
            return Err(RhError::new(
                ErrorCode::Config,
                format!("JVM worker requires {META_OPERATOR_CLASS} or {META_SERIALIZED_UDF_B64}"),
            ));
        }
        init.task_name = if init.operator_class.is_empty() {
            init.operator_kind.clone()
        } else {
            init.operator_class.clone()
        };
        Ok(Some(init))
    }
}

#[derive(Clone, Debug)]
pub struct JvmWorkerConfig {
    pub java_bin: PathBuf,
    pub bridge_jar: PathBuf,
    pub flink_lib_dir: PathBuf,
    pub min_heap_mb: u32,
    pub max_heap_mb: u32,
    pub extra_jvm_args: Vec<String>,
    pub socket_dir: PathBuf,
    pub connect_timeout: Duration,
    pub request_timeout: Duration,
    pub shutdown_timeout: Duration,
    /// Includes the message type, excludes the four-byte length prefix.
    pub max_frame_bytes: usize,
}

impl JvmWorkerConfig {
    /// Check the heap at launch as callers can also set the public fields directly.
    pub fn validate_heap(&self) -> Result<()> {
        if self.min_heap_mb == 0 || self.min_heap_mb > self.max_heap_mb {
            return Err(RhError::new(
                ErrorCode::Config,
                format!(
                    "invalid JVM worker heap: require 0 < min_heap_mb ({}) <= max_heap_mb ({})",
                    self.min_heap_mb, self.max_heap_mb
                ),
            ));
        }
        Ok(())
    }
}

impl Default for JvmWorkerConfig {
    fn default() -> Self {
        let mut tools = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        tools.pop(); // flink-streaming-runtime
        tools.pop(); // crates
        tools.push("tools");
        let setting = |key| {
            env::var_os(key)
                .filter(|v| !v.is_empty())
                .map(PathBuf::from)
        };
        let java_bin = [setting("FLINK_JAVA_HOME"), setting("JAVA_HOME")]
            .into_iter()
            .flatten()
            .map(|home| home.join("bin/java"))
            .find(|path| path.is_file())
            .or_else(|| {
                let bundled = tools.join("jdk/bin/java");
                bundled.is_file().then_some(bundled)
            })
            .unwrap_or_else(|| "java".into());
        Self {
            java_bin,
            bridge_jar: setting("FLINK_JVM_BRIDGE_JAR")
                .unwrap_or_else(|| tools.join("flink-jvm-bridge/flink-jvm-bridge.jar")),
            flink_lib_dir: setting("FLINK_DIST_LIB_DIR")
                .unwrap_or_else(|| tools.join("flink-2.0.0/lib")),
            min_heap_mb: 64,
            max_heap_mb: 192,
            extra_jvm_args: Vec::new(),
            socket_dir: env::temp_dir(),
            connect_timeout: Duration::from_secs(15),
            request_timeout: Duration::from_secs(30),
            shutdown_timeout: Duration::from_secs(5),
            max_frame_bytes: 64 * 1024 * 1024,
        }
    }
}
