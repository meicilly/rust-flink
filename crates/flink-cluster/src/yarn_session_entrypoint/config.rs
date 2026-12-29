use super::invalid;
use crate::{port, JobGraphExecution, JobGraphLoader};
use flink_yarn::{
    ApplicationId, ApplicationSubmissionContext, ApplicationSubmissionContextBuilder,
    ContainerLaunchContextBuilder, LocalResource, LocalResources, NativeBinaryDistribution,
    YarnClientTransportConfig, YarnConfigOptions, YarnDeploymentTarget, YarnSecurityConfig,
};
use rh_common_config::Configuration;
use rh_common_error::Result;
use serde_json::Value;
use std::{collections::BTreeMap, env, fs, net::SocketAddr, path::PathBuf, time::Duration};

const ENDPOINTS: &str = "yarn.rm.endpoints";
const BIND: &str = "yarn.rest.bind";
const GRAPH: &str = "application.job-graph-file";
const RESTORE: &str = "execution.state-recovery.path";
const TOKEN: &str = "yarn.delegation-token";
const TM: &str = YarnConfigOptions::TASK_MANAGER_BINARY;
const ID: &str = YarnConfigOptions::APPLICATION_ID;
const TARGET: &str = "execution.target";

/// Resolved settings for the two native YARN deployment targets. Credentials
/// use the YARN security type, which redacts them from debug output.
#[derive(Clone, Debug)]
pub struct YarnAmEntrypointConfig {
    pub mode: YarnDeploymentTarget,
    pub options: YarnConfigOptions,
    pub transport: YarnClientTransportConfig,
    pub security: YarnSecurityConfig,
    pub rest_bind: SocketAddr,
    pub rpc_host: String,
    pub rpc_port: u16,
    pub job_graph: Option<PathBuf>,
    pub from_savepoint: Option<PathBuf>,
    pub checkpoint_dir: Option<PathBuf>,
    pub step_delay_ms: u64,
    pub heartbeat_timeout: Duration,
    pub worker_timeout: Duration,
    pub local_resources: LocalResources,
    pub dry_run: bool,
}

fn read_config(path: &str) -> Result<Configuration> {
    let text = fs::read_to_string(path)?;
    if !text.trim_start().starts_with('{') {
        return Configuration::from_toml(&text);
    }
    // YarnClusterDescriptor renders config.yaml as a flat JSON object.
    let settings: BTreeMap<String, Value> = serde_json::from_str(&text)
        .map_err(|e| invalid(format!("invalid YARN configuration '{path}': {e}")))?;
    let mut config = Configuration::new();
    for (key, value) in settings {
        match value {
            Value::String(s) => config.set(key, s),
            v => config.set(key, v),
        };
    }
    Ok(config)
}

impl Default for YarnAmEntrypointConfig {
    fn default() -> Self {
        Self::from_configuration(&Configuration::new()).expect("valid YARN AM defaults")
    }
}

impl YarnAmEntrypointConfig {
    /// Arguments exclude the process name. Precedence is CLI, environment, file.
    pub fn from_args(args: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        Self::from_sources(
            env::vars_os()
                .filter_map(|(k, v)| Some((k.into_string().ok()?, v.into_string().ok()?)))
                .filter(|(k, _)| {
                    k.starts_with("FLINK_")
                        || matches!(k.as_str(), "_APP_ID" | "_CLIENT_SHIP_FILES" | "NM_HOST")
                }),
            args,
        )
    }

    pub fn from_sources(
        environment: impl IntoIterator<Item = (impl AsRef<str>, impl AsRef<str>)>,
        args: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self> {
        let vars: BTreeMap<_, _> = environment
            .into_iter()
            .map(|(k, v)| (k.as_ref().to_owned(), v.as_ref().to_owned()))
            .collect();
        let mut path = vars.get("FLINK_CONFIG_FILE").cloned();
        let mut overrides = Vec::new();
        let mut dry_run = false;
        let mut endpoints = Vec::new();
        let mut args = args.into_iter().map(|s| s.as_ref().to_owned());
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--serve" => continue, // NativeBinaryDistribution bootstrap flag
                "--dry-run" => {
                    dry_run = true;
                    continue;
                }
                _ => {}
            }
            let (flag, inline) = arg
                .split_once('=')
                .map_or((arg.as_str(), None), |(k, v)| (k, Some(v)));
            let key = match flag {
                "--config" => "config",
                "--app-id" | "--application-id" => ID,
                "--rm-endpoint" => ENDPOINTS,
                "--rest-bind" | "--rest-addr" => BIND,
                "--mode" => TARGET,
                "--job-graph" => GRAPH,
                "--from-savepoint" => RESTORE,
                "--tm-binary" => TM,
                "--delegation-token" => TOKEN,
                "--rpc-host" => "jobmanager.rpc.address",
                "--rpc-port" => "jobmanager.rpc.port",
                "--taskmanager-slots" => "taskmanager.numberOfTaskSlots",
                _ => return Err(invalid(format!("unknown YARN AM option '{flag}'"))),
            };
            let value = inline
                .map(str::to_owned)
                .or_else(|| args.next().filter(|v| !v.starts_with('-')))
                .filter(|s| !s.trim().is_empty() && !s.contains(char::is_control))
                .ok_or_else(|| invalid(format!("missing or invalid value for {flag}")))?;
            match key {
                "config" => path = Some(value),
                ENDPOINTS => endpoints.push(value),
                _ => overrides.push((key, value)),
            }
        }
        let mut c = path
            .as_deref()
            .map(read_config)
            .transpose()?
            .unwrap_or_default();
        for (var, key) in [
            ("_APP_ID", ID),
            ("FLINK_YARN_APP_ID", ID),
            ("FLINK_YARN_RM_ENDPOINTS", ENDPOINTS),
            ("FLINK_YARN_REST_BIND", BIND),
            ("FLINK_YARN_MODE", TARGET),
            ("FLINK_JOB_GRAPH_FILE", GRAPH),
            ("FLINK_FROM_SAVEPOINT", RESTORE),
            ("FLINK_YARN_DELEGATION_TOKEN", TOKEN),
            ("FLINK_YARN_SPNEGO_TOKEN", "yarn.spnego-token"),
            ("FLINK_YARN_TM_BINARY", TM),
            (
                "FLINK_TASKMANAGER_NUMBER_OF_TASK_SLOTS",
                "taskmanager.numberOfTaskSlots",
            ),
            ("FLINK_JOBMANAGER_RPC_ADDRESS", "jobmanager.rpc.address"),
            ("FLINK_JOBMANAGER_RPC_PORT", "jobmanager.rpc.port"),
        ] {
            if let Some(value) = vars.get(var) {
                c.set(key, value);
            }
        }
        if c.get_string("jobmanager.rpc.address").is_none() {
            if let Some(host) = vars.get("NM_HOST") {
                c.set("jobmanager.rpc.address", host);
            }
        }
        if !endpoints.is_empty() {
            c.set(ENDPOINTS, endpoints.join(","));
        }
        for (key, value) in overrides {
            c.set(key, value);
        }
        let mut config = Self::from_configuration(&c)?;
        config.dry_run = dry_run;
        if let Some(shipped) = vars.get("_CLIENT_SHIP_FILES") {
            for json in shipped.split(';').filter(|s| !s.is_empty()) {
                let resource: LocalResource = serde_json::from_str(json)
                    .map_err(|e| invalid(format!("invalid YARN local resource: {e}")))?;
                // Workers need the executable, never the AM image or user graph.
                if resource.resource_key == NativeBinaryDistribution::TASK_MANAGER_BINARY {
                    config
                        .local_resources
                        .insert(resource.resource_key.clone(), resource);
                }
            }
        }
        Ok(config)
    }

    pub fn from_configuration(config: &Configuration) -> Result<Self> {
        let mut c = config.clone();
        let job_graph = c.get_string(GRAPH).map(PathBuf::from);
        let mode = match c
            .get_string(TARGET)
            .or_else(|| c.get_string("execution.mode"))
        {
            Some("session" | "yarn-session") => YarnDeploymentTarget::Session,
            Some("application" | "yarn-application") => YarnDeploymentTarget::Application,
            None if job_graph.is_some() => YarnDeploymentTarget::Application,
            None => YarnDeploymentTarget::Session,
            _ => return Err(invalid("--mode must be session or application")),
        };
        c.set(TARGET, mode.as_str());
        let options = YarnConfigOptions::from_configuration(&c)?;
        let mut transport = YarnClientTransportConfig::default();
        if let Some(value) = c
            .get_string(ENDPOINTS)
            .or_else(|| c.get_string("yarn.resourcemanager.address"))
        {
            let endpoints: Vec<String> = if value.trim_start().starts_with('[')
                && value.contains('"')
            {
                serde_json::from_str(value).map_err(|_| invalid("invalid YARN RM endpoint list"))?
            } else {
                value
                    .split([',', ';'])
                    .map(|s| s.trim().to_owned())
                    .collect()
            };
            transport.rm_endpoints = endpoints
                .into_iter()
                .map(|s| {
                    if s.contains("://") {
                        s
                    } else {
                        format!("http://{s}")
                    }
                })
                .collect();
        }
        let rest_bind = match c.get_string(BIND).or_else(|| c.get_string("rest.addr")) {
            Some(addr) => addr
                .parse()
                .map_err(|_| invalid("invalid --rest-bind IP:PORT"))?,
            None => SocketAddr::new(
                c.get_string("rest.bind-address")
                    .unwrap_or("0.0.0.0")
                    .parse()
                    .map_err(|_| invalid("invalid rest.bind-address"))?,
                port(&c, "rest.port", 8081)?,
            ),
        };
        let security = YarnSecurityConfig {
            delegation_token: c.get_string(TOKEN).map(str::to_owned),
            spnego_token: c.get_string("yarn.spnego-token").map(str::to_owned),
            ..Default::default()
        };
        // Allow at least one idle poll, one allocation poll and time for the
        // replacement to register before the JobMaster starts recovery.
        let heartbeat_timeout = c
            .get_u64("heartbeat.timeout")?
            .map(Duration::from_millis)
            .unwrap_or_else(|| {
                options.heartbeat_interval
                    + options.container_request_heartbeat_interval
                    + Duration::from_secs(3)
            });
        Ok(Self {
            mode,
            options,
            transport,
            security,
            rest_bind,
            rpc_host: c
                .get_string("jobmanager.rpc.address")
                .unwrap_or("127.0.0.1")
                .into(),
            rpc_port: port(&c, "jobmanager.rpc.port", 0)?,
            job_graph,
            from_savepoint: c.get_string(RESTORE).map(Into::into),
            checkpoint_dir: c.get_string("checkpoint.dir").map(Into::into),
            step_delay_ms: crate::step_delay_ms(&c)?,
            heartbeat_timeout,
            worker_timeout: Duration::from_millis(
                c.get_u64("yarn.worker.timeout-ms")?.unwrap_or(25_000),
            ),
            local_resources: LocalResources::new(),
            dry_run: false,
        })
    }

    pub(super) fn application(&self) -> Result<Option<JobGraphExecution>> {
        if !self.dry_run && self.options.application_id.is_none() {
            return Err(invalid("missing --app-id or FLINK_YARN_APP_ID"));
        }
        if self.heartbeat_timeout.is_zero() || self.worker_timeout.is_zero() {
            return Err(invalid("heartbeat and worker timeouts must be positive"));
        }
        match (self.mode, &self.job_graph) {
            (YarnDeploymentTarget::Session, None) if self.from_savepoint.is_none() => Ok(None),
            (YarnDeploymentTarget::Session, _) => {
                Err(invalid("JobGraph and savepoint require application mode"))
            }
            (YarnDeploymentTarget::Application, None) => {
                Err(invalid("application mode requires --job-graph"))
            }
            (YarnDeploymentTarget::Application, Some(path)) => {
                let mut graph = JobGraphLoader::from_file(path)?;
                if let Some(restore) = &self.from_savepoint {
                    graph.restore_savepoint_path = Some(restore.clone());
                }
                JobGraphExecution::new(graph, 100_000, self.step_delay_ms).map(Some)
            }
        }
    }

    pub(super) fn submission(&self, id: ApplicationId) -> Result<ApplicationSubmissionContext> {
        let am = ContainerLaunchContextBuilder::new("./flink-yarn-am")
            .env(
                "_FLINK_TM_BINARY",
                NativeBinaryDistribution::TASK_MANAGER_BINARY,
            )
            .env("_APP_ID", id.to_string())
            .local_resources(&self.local_resources)
            .build()?;
        ApplicationSubmissionContextBuilder::new(id, self.options.app_master, am)
            .queue(&self.options.queue)
            .build()
    }

    /// Validate the resolved configuration and graph without opening any sockets.
    pub fn validate(&self) -> Result<()> {
        self.options.validate()?;
        flink_yarn::DefaultYarnResourceManagerClientFactory::new(self.transport.clone())?;
        self.security.webhdfs_config("")?;
        self.application()?;
        self.submission(
            self.options
                .application_id
                .unwrap_or(ApplicationId::new(0, 0)),
        )?;
        Ok(())
    }
}
