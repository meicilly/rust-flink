use flink_core::{JobID, KeyGroupRangeAssignment};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{net::SocketAddr, path::PathBuf, str::FromStr};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    Session,
    Application,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EntryPointConfig {
    pub execution_mode: ExecutionMode,
    pub jobmanager_rpc_address: String,
    pub jobmanager_rpc_port: u16,
    pub rest_bind_address: String,
    pub rest_port: u16,
    /// Session mode accepts external TaskManagers by default. Application
    /// mode starts a local worker with one slot per subtask unless overridden.
    pub task_slots: Option<u32>,
    pub job_id: Option<JobID>,
    pub job_name: String,
    pub parallelism: u32,
    pub target_count: u64,
    pub step_delay_ms: u64,
    pub restore_savepoint_path: Option<PathBuf>,
    pub allow_non_restored_state: bool,
    pub shutdown_on_job_finish: bool,
}

impl Default for EntryPointConfig {
    fn default() -> Self {
        Self {
            execution_mode: ExecutionMode::Session,
            jobmanager_rpc_address: "127.0.0.1".into(),
            jobmanager_rpc_port: 6123,
            rest_bind_address: "127.0.0.1".into(),
            rest_port: 8081,
            task_slots: None,
            job_id: None,
            job_name: "Standalone counter".into(),
            parallelism: 1,
            target_count: 100_000,
            step_delay_ms: 10,
            restore_savepoint_path: None,
            allow_non_restored_state: false,
            shutdown_on_job_finish: true,
        }
    }
}

pub(crate) fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

const GRAPH_FILE: &str = "application.job-graph-file";
const GRAPH_JSON: &str = "application.job-graph-json";
const RESTORE_PATH: &str = "execution.state-recovery.path";
const IGNORE_UNCLAIMED: &str = "execution.state-recovery.ignore-unclaimed-state";
const AUTO_SHUTDOWN: &str = "application.shutdown-on-job-finish";

// FLINK_JOBMANAGER_RPC_PORT and --jobmanager-rpc-port share one mapping.
fn key(option: &str) -> Option<&'static str> {
    Some(match option {
        "jobmanager-rpc-address" | "rpc-address" => "jobmanager.rpc.address",
        "jobmanager-rpc-port" | "rpc-port" => "jobmanager.rpc.port",
        "rest-bind-address" => "rest.bind-address",
        "rest-port" => "rest.port",
        "execution-mode" | "mode" => "execution.mode",
        "task-slots" | "taskmanager-number-of-task-slots" => "taskmanager.numberOfTaskSlots",
        "job-graph" | "job-graph-file" | "application-job-graph-file" => GRAPH_FILE,
        "job-graph-json" | "application-job-graph-json" => GRAPH_JSON,
        "job-id" => "job.id",
        "job-name" => "job.name",
        "parallelism" => "parallelism.default",
        "target-count" => "job.target-count",
        "step-delay-ms" => "job.step-delay-ms",
        "savepoint-path" | "restore-savepoint-path" | "from-savepoint" | "fromSavepoint" => {
            RESTORE_PATH
        }
        "allow-non-restored-state" | "allowNonRestoredState" => IGNORE_UNCLAIMED,
        "shutdown-on-job-finish" => AUTO_SHUTDOWN,
        _ => return None,
    })
}

fn parse<T: FromStr>(value: &str, name: &str) -> Result<T> {
    value
        .parse()
        .map_err(|_| invalid(format!("invalid {name} value '{value}'")))
}

impl EntryPointConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_args(std::iter::empty::<String>())
    }

    /// Arguments exclude the executable name. CLI overrides environment,
    /// which overrides the TOML file selected by --config or FLINK_CONFIG_FILE.
    /// The Flink -c/--configDir option selects flink.toml inside a directory.
    pub fn from_args(args: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        Self::from_sources(environment(), args)
    }

    pub fn from_sources(
        env: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
        args: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self> {
        let parsed = StandaloneApplicationClusterConfiguration::from_sources(env, args)?;
        if parsed.job_graph.is_some() {
            return Err(invalid(
                "use StandaloneApplicationClusterConfiguration to retain the application JobGraph",
            ));
        }
        Ok(parsed.entry_point)
    }

    pub fn from_configuration(c: &Configuration) -> Result<Self> {
        fn read<T: FromStr>(c: &Configuration, key: &str, default: T) -> Result<T> {
            c.get_string(key).map_or(Ok(default), |v| parse(v, key))
        }

        let defaults = Self::default();
        let mode = c.get_string("execution.mode").unwrap_or("session");
        let execution_mode = match mode.to_ascii_lowercase().as_str() {
            "session" | "standalone-session" => ExecutionMode::Session,
            "application" | "standalone-application" | "job" => ExecutionMode::Application,
            _ => {
                return Err(invalid(format!(
                    "invalid execution.mode '{mode}', expected session or application"
                )))
            }
        };
        let job_id = c
            .get_string("job.id")
            .or_else(|| c.get_string("$internal.pipeline.job-id"))
            .map(|v| {
                if v.len() != 32 {
                    return Err(invalid("job.id must contain 32 hexadecimal digits"));
                }
                parse(v, "job.id")
            })
            .transpose()?;
        let config = Self {
            execution_mode,
            jobmanager_rpc_address: read(
                c,
                "jobmanager.rpc.address",
                defaults.jobmanager_rpc_address,
            )?,
            jobmanager_rpc_port: read(c, "jobmanager.rpc.port", defaults.jobmanager_rpc_port)?,
            rest_bind_address: c
                .get_string("rest.bind-address")
                .or_else(|| c.get_string("rest.address"))
                .map(str::to_owned)
                .unwrap_or(defaults.rest_bind_address),
            rest_port: read(c, "rest.port", defaults.rest_port)?,
            task_slots: c
                .get_string("taskmanager.numberOfTaskSlots")
                .map(|v| parse(v, "taskmanager.numberOfTaskSlots"))
                .transpose()?,
            job_id,
            job_name: read(c, "job.name", defaults.job_name)?,
            parallelism: read(c, "parallelism.default", defaults.parallelism)?,
            target_count: read(c, "job.target-count", defaults.target_count)?,
            step_delay_ms: read(c, "job.step-delay-ms", defaults.step_delay_ms)?,
            restore_savepoint_path: c
                .get_string(RESTORE_PATH)
                .or_else(|| c.get_string("execution.savepoint.path"))
                .map(PathBuf::from),
            allow_non_restored_state: c
                .get_string(IGNORE_UNCLAIMED)
                .or_else(|| c.get_string("execution.savepoint.ignore-unclaimed-state"))
                .map_or(Ok(false), |v| parse(v, IGNORE_UNCLAIMED))?,
            shutdown_on_job_finish: read(c, AUTO_SHUTDOWN, defaults.shutdown_on_job_finish)?,
        };
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<()> {
        for (key, value) in [
            ("jobmanager.rpc.address", &self.jobmanager_rpc_address),
            ("rest.bind-address", &self.rest_bind_address),
        ] {
            if value.is_empty()
                || value.contains(char::is_whitespace)
                || value.contains(['/', '\0'])
                || (value.contains(':') && value.parse::<std::net::Ipv6Addr>().is_err())
            {
                return Err(invalid(format!("invalid host for {key}")));
            }
        }
        if self.job_name.trim().is_empty() || self.job_name.contains('\0') {
            return Err(invalid("job.name must not be empty or contain NUL"));
        }
        if self.task_slots == Some(0) {
            return Err(invalid("taskmanager.numberOfTaskSlots must be positive"));
        }
        KeyGroupRangeAssignment::check_parallelism_preconditions(self.parallelism as i32)?;
        if let Some(path) = &self.restore_savepoint_path {
            let path = path.to_string_lossy();
            if path.trim().is_empty()
                || path.contains('\0')
                || (path.contains("://") && !path.starts_with("file:///"))
            {
                return Err(invalid(
                    "execution.state-recovery.path must be a local savepoint directory",
                ));
            }
        }
        Ok(())
    }
}

fn environment() -> impl Iterator<Item = (String, String)> {
    std::env::vars_os().filter_map(|(k, v)| {
        let k = k.into_string().ok()?;
        k.starts_with("FLINK_")
            .then(|| (k, v.to_string_lossy().into_owned()))
    })
}

/// Preserve the original public EntryPointConfig struct, including exhaustive
/// struct literals. A graph selection is mutually exclusive within each layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StandaloneApplicationClusterConfiguration {
    pub entry_point: EntryPointConfig,
    pub job_graph: Option<JobGraphSource>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobGraphSource {
    File(PathBuf),
    Json(String),
}

fn graph_source<'a>(
    values: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Result<Option<JobGraphSource>> {
    let mut source = None;
    for (key, value) in values {
        let graph = match key {
            GRAPH_FILE => JobGraphSource::File(value.into()),
            GRAPH_JSON => JobGraphSource::Json(value.to_owned()),
            _ => continue,
        };
        if value.trim().is_empty() || value.contains('\0') {
            return Err(invalid(format!("invalid {key}")));
        }
        if source.replace(graph).is_some() {
            return Err(invalid(
                "specify only one of application.job-graph-file and application.job-graph-json",
            ));
        }
    }
    Ok(source)
}

impl StandaloneApplicationClusterConfiguration {
    pub fn from_args(args: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        Self::from_sources(environment(), args)
    }

    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        Self::resolve(config, None)
    }

    fn resolve(config: &Configuration, selected: Option<JobGraphSource>) -> Result<Self> {
        let job_graph = match selected {
            Some(source) => Some(source),
            None => graph_source(
                [GRAPH_FILE, GRAPH_JSON]
                    .into_iter()
                    .filter_map(|k| config.get_string(k).map(|v| (k, v))),
            )?,
        };
        let mut entry_point = EntryPointConfig::from_configuration(config)?;
        if job_graph.is_some() {
            if config.get_string("execution.mode").is_some()
                && entry_point.execution_mode == ExecutionMode::Session
            {
                return Err(invalid("a JobGraph requires application execution.mode"));
            }
            entry_point.execution_mode = ExecutionMode::Application;
        }
        Ok(Self {
            entry_point,
            job_graph,
        })
    }

    /// CLI overrides environment, which overrides the selected TOML file.
    pub fn from_sources(
        env: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
        args: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self> {
        let mut file = None;
        let mut config_dir = None;
        let mut overrides = Vec::new();
        for (name, value) in env {
            let Some(option) = name.as_ref().strip_prefix("FLINK_") else {
                continue;
            };
            let value = value.as_ref().to_owned();
            if option == "CONFIG_FILE" {
                file = Some(PathBuf::from(value));
            } else if option == "CONF_DIR" {
                config_dir = Some(PathBuf::from(value));
            } else if let Some(k) = key(&option.to_ascii_lowercase().replace('_', "-")) {
                overrides.push((k.to_owned(), value));
            }
        }
        let env_len = overrides.len();
        let mut args = args.into_iter().map(|s| s.as_ref().to_owned()).peekable();
        while let Some(arg) = args.next() {
            if let Some(property) = arg.strip_prefix("-D") {
                let (k, v) = property
                    .split_once('=')
                    .filter(|(k, _)| !k.is_empty())
                    .ok_or_else(|| invalid("expected -Dkey=value"))?;
                overrides.push((k.to_owned(), v.to_owned()));
                continue;
            }
            let (flag, inline) = arg
                .split_once('=')
                .map_or((arg.as_str(), None), |(f, v)| (f, Some(v)));
            let option = match flag {
                "-s" => "savepoint-path",
                "-n" => "allow-non-restored-state",
                "-jid" => "job-id",
                "-p" => "parallelism",
                "-c" | "--configDir" => "config-dir",
                _ => flag
                    .strip_prefix("--")
                    .ok_or_else(|| invalid(format!("unknown argument {flag}")))?,
            };
            let k = match option {
                "config" | "config-file" | "config-dir" | "rpc-addr" | "rest-addr" => option,
                _ => key(option).ok_or_else(|| invalid(format!("unknown option {flag}")))?,
            };
            let value = match inline {
                Some(v) => v.to_owned(),
                None if matches!(k, IGNORE_UNCLAIMED | AUTO_SHUTDOWN)
                    && args.peek().is_none_or(|v| v.starts_with('-')) =>
                {
                    "true".to_owned()
                }
                None => args
                    .next()
                    .filter(|v| !v.starts_with('-'))
                    .ok_or_else(|| invalid(format!("missing value for {flag}")))?,
            };
            if value.trim().is_empty() {
                return Err(invalid(format!("empty value for {flag}")));
            }
            match k {
                "config" | "config-file" => file = Some(PathBuf::from(value)),
                "config-dir" => file = Some(PathBuf::from(value).join("flink.toml")),
                "rpc-addr" | "rest-addr" => {
                    let addr: SocketAddr = parse(&value, flag)?;
                    let (host, port) = if k == "rpc-addr" {
                        ("jobmanager.rpc.address", "jobmanager.rpc.port")
                    } else {
                        ("rest.bind-address", "rest.port")
                    };
                    overrides.push((host.into(), addr.ip().to_string()));
                    overrides.push((port.into(), addr.port().to_string()));
                }
                _ => overrides.push((k.to_owned(), value)),
            }
        }
        let mut config =
            if let Some(path) = file.or_else(|| config_dir.map(|p| p.join("flink.toml"))) {
                Configuration::load_toml(&path)
                    .map_err(|e| invalid(format!("cannot load config '{}': {e}", path.display())))?
            } else {
                Configuration::new()
            };
        let layer = |pairs: &[(String, String)]| {
            graph_source(pairs.iter().map(|(k, v)| (k.as_str(), v.as_str())))
        };
        let selected = match layer(&overrides[env_len..])? {
            Some(source) => Some(source),
            None => layer(&overrides[..env_len])?,
        };
        for (k, value) in overrides {
            config.set(k, value);
        }
        Self::resolve(&config, selected)
    }
}
