//! Typed Flink configuration. AM attempts and the worker failure budget are
//! independent. The latter is a policy of the Rust driver, as are native binaries
//! and the unmanaged AM flag.
use crate::{config_error, nonempty, ApplicationId, ResourceSpec, YarnDeploymentTarget};
use flink_filesystems::Path;
use rh_common_config::Configuration;
use rh_common_error::{Result, RhError};
use std::{collections::BTreeSet, str::FromStr, time::Duration};

/// Position of user JARs relative to system JARs on the container classpath.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum UserJarInclusion {
    /// Use the user class loader only.
    Disabled,
    /// Prepend user JARs.
    First,
    /// Append user JARs.
    Last,
    /// Sort all JARs by localized name.
    #[default]
    Order,
}

/// Resolved deployment settings. Public fields can also be set programmatically.
/// The descriptor and driver validate them again at their boundaries.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct YarnConfigOptions {
    /// Restrict deployment to an explicit `execution.target` when set.
    pub target: Option<YarnDeploymentTarget>,
    /// Existing application to retrieve, never reused for submission.
    pub application_id: Option<ApplicationId>,
    /// Optional session CLI properties directory.
    pub properties_file_location: Option<String>,
    /// HA implementation, used to select the default AM retry policy.
    pub high_availability: Option<String>,
    /// Existing HA namespace, otherwise the new application ID is used.
    pub high_availability_cluster_id: Option<String>,
    /// Override the session/application-specific default name.
    pub application_name: Option<String>,
    /// Scheduler queue, defaulting to `default`.
    pub queue: String,
    /// Type displayed by the ResourceManager.
    pub application_type: String,
    /// Negative configured priorities leave scheduling to the RM.
    pub priority: Option<u32>,
    /// Trimmed and deduplicated application tags.
    pub tags: BTreeSet<String>,
    /// Placement constraint for the AM, inherited by workers.
    pub node_label: Option<String>,
    /// Optional override for worker placement.
    pub task_manager_node_label: Option<String>,
    /// Maximum AM attempts, by default one or two with HA enabled.
    pub application_attempts: u32,
    /// AM failure window in milliseconds. `-1` counts the entire application.
    pub attempt_failures_validity_interval_ms: i64,
    /// Whether the client, rather than YARN, starts the AM.
    pub unmanaged_am: bool,
    /// JobManager/AM process capability.
    pub app_master: ResourceSpec,
    /// Default TaskManager process capability, including resolved vcores.
    pub task_manager: ResourceSpec,
    /// Number of slots advertised by each TaskManager.
    pub slots_per_task_manager: u32,
    /// RPC port, list or range for the AM. Zero asks the OS to choose.
    pub application_master_port: String,
    /// Heartbeat cadence when no workers are pending.
    pub heartbeat_interval: Duration,
    /// Heartbeat cadence while waiting for allocations.
    pub container_request_heartbeat_interval: Duration,
    /// Stop on this many counted worker failures. Defaults to three.
    pub max_failed_containers: u32,
    /// Parent of `.flink/<application-id>`, defaulting to the local home.
    pub staging_directory: Option<String>,
    /// Optional filesystem replication hint. `None` uses the backend default.
    pub file_replication: Option<u16>,
    /// Optional Flink distribution JAR to localize.
    pub flink_dist_jar: Option<String>,
    /// Additional files or directory trees to ship.
    pub ship_files: Vec<String>,
    /// Localized archives that the NodeManager should extract.
    pub ship_archives: Vec<String>,
    /// Public, already uploaded library directories.
    pub provided_lib_dirs: Vec<String>,
    /// Pre-uploaded application user library.
    pub provided_usrlib_dir: Option<String>,
    /// Application JARs from `pipeline.jars`.
    pub pipeline_jars: Vec<String>,
    /// User JAR placement policy.
    pub classpath_include_user_jar: UserJarInclusion,
    /// YARN users/groups with permission to view the application.
    pub view_acls: Option<String>,
    /// YARN users/groups with permission to modify the application.
    pub modify_acls: Option<String>,
    /// Delegation token provider allow-list for the AM.
    pub app_master_token_services: Vec<String>,
    /// Whether a security provider should localize the Kerberos keytab.
    pub ship_local_keytab: bool,
    /// Keytab location used by the security provider inside the container.
    pub localized_keytab_path: String,
    /// Set JAVA_HOME in the AM and TaskManager environments when specified.
    pub java_home: Option<String>,
    /// Optional native AM binary to localize instead of starting Java.
    pub application_binary: Option<String>,
    /// Optional native TaskManager binary to localize.
    pub task_manager_binary: Option<String>,
    /// Java command template with Flink placeholders.
    pub container_start_command_template: String,
    /// Shared and JobManager-specific Java options in precedence order.
    pub app_master_jvm_args: Vec<String>,
    /// Shared and TaskManager-specific Java options in precedence order.
    pub task_manager_jvm_args: Vec<String>,
}

macro_rules! yarn_keys {
    ($($name:ident => $key:literal),* $(,)?) => {$(
        #[doc = concat!("Flink configuration key `", $key, "`.")]
        pub const $name: &'static str = $key;
    )*};
}

impl YarnConfigOptions {
    yarn_keys! {
        APPLICATION_ID => "yarn.application.id",
        PROPERTIES_FILE_LOCATION => "yarn.properties-file.location",
        APPLICATION_NAME => "yarn.application.name",
        APPLICATION_TYPE => "yarn.application.type",
        APPLICATION_QUEUE => "yarn.application.queue",
        APPLICATION_PRIORITY => "yarn.application.priority",
        APPLICATION_TAGS => "yarn.tags",
        APPLICATION_ATTEMPTS => "yarn.application-attempts",
        APPLICATION_ATTEMPT_FAILURE_VALIDITY_INTERVAL => "yarn.application-attempt-failures-validity-interval",
        NODE_LABEL => "yarn.application.node-label",
        TASK_MANAGER_NODE_LABEL => "yarn.taskmanager.node-label",
        APP_MASTER_VCORES => "yarn.appmaster.vcores",
        VCORES => "yarn.containers.vcores",
        APPLICATION_MASTER_PORT => "yarn.application-master.port",
        HEARTBEAT_DELAY_SECONDS => "yarn.heartbeat.interval",
        CONTAINER_REQUEST_HEARTBEAT_INTERVAL_MILLISECONDS => "yarn.heartbeat.container-request-interval",
        STAGING_DIRECTORY => "yarn.staging-directory",
        FILE_REPLICATION => "yarn.file-replication",
        FLINK_DIST_JAR => "yarn.flink-dist-jar",
        SHIP_FILES => "yarn.ship-files",
        SHIP_ARCHIVES => "yarn.ship-archives",
        PROVIDED_LIB_DIRS => "yarn.provided.lib.dirs",
        PROVIDED_USRLIB_DIR => "yarn.provided.usrlib.dir",
        CLASSPATH_INCLUDE_USER_JAR => "yarn.classpath.include-user-jar",
        APPLICATION_VIEW_ACLS => "yarn.view.acls",
        APPLICATION_MODIFY_ACLS => "yarn.modify.acls",
        APP_MASTER_TOKEN_SERVICES => "yarn.security.appmaster.delegation.token.services",
        SHIP_LOCAL_KEYTAB => "yarn.security.kerberos.ship-local-keytab",
        LOCALIZED_KEYTAB_PATH => "yarn.security.kerberos.localized-keytab-path",
        YARN_CONTAINER_START_COMMAND_TEMPLATE => "yarn.container-start-command-template",
        MAX_FAILED_CONTAINERS => "yarn.maximum-failed-containers",
        UNMANAGED_AM => "yarn.application.unmanaged-am",
        APPLICATION_BINARY => "yarn.application.binary",
        TASK_MANAGER_BINARY => "yarn.taskmanager.binary",
    }

    /// Read dotted keys without treating malformed values as missing.
    pub fn from_configuration(c: &Configuration) -> Result<Self> {
        let get = |key| c.get_string(key).map(str::trim);
        let string = |key| get(key).map(str::to_owned);
        let slots = number(c, "taskmanager.numberOfTaskSlots", 1u32)?;
        let cores = match number(c, Self::VCORES, -1i32)? {
            -1 => slots,
            value if value > 0 => value as u32,
            _ => return Err(invalid(Self::VCORES)),
        };
        let replication = match number(c, Self::FILE_REPLICATION, -1i16)? {
            -1 => None,
            n if n > 0 => Some(n as u16),
            _ => return Err(invalid(Self::FILE_REPLICATION)),
        };
        let ha = get("high-availability.type")
            .or_else(|| get("high-availability"))
            .or_else(|| get("recovery.mode"));
        let ha_enabled = ha.is_some_and(|s| !s.eq_ignore_ascii_case("none"));
        let priority = number(c, Self::APPLICATION_PRIORITY, -1i32)?;
        let inclusion = get(Self::CLASSPATH_INCLUDE_USER_JAR)
            .or_else(|| get("yarn.per-job-cluster.include-user-jar"))
            .unwrap_or("ORDER");
        let request_key = Self::CONTAINER_REQUEST_HEARTBEAT_INTERVAL_MILLISECONDS;
        let heartbeat = get(Self::HEARTBEAT_DELAY_SECONDS).or_else(|| get("yarn.heartbeat-delay"));
        let jvm_args = |role| -> Result<Vec<String>> {
            let mut args = split_args(get("env.java.opts.all").unwrap_or_default())?;
            args.extend(split_args(get(role).unwrap_or_default())?);
            Ok(args)
        };
        let options = Self {
            target: get("execution.target").map(str::parse).transpose()?,
            application_id: get(Self::APPLICATION_ID).map(str::parse).transpose()?,
            properties_file_location: string(Self::PROPERTIES_FILE_LOCATION),
            high_availability: ha.map(str::to_owned),
            high_availability_cluster_id: string("high-availability.cluster-id"),
            application_name: string(Self::APPLICATION_NAME),
            queue: get(Self::APPLICATION_QUEUE).unwrap_or("default").into(),
            application_type: get(Self::APPLICATION_TYPE).unwrap_or("Apache Flink").into(),
            priority: priority.try_into().ok(),
            tags: get(Self::APPLICATION_TAGS)
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect(),
            node_label: string(Self::NODE_LABEL),
            task_manager_node_label: string(Self::TASK_MANAGER_NODE_LABEL),
            application_attempts: number(
                c,
                Self::APPLICATION_ATTEMPTS,
                if ha_enabled { 2 } else { 1 },
            )?,
            attempt_failures_validity_interval_ms: number(
                c,
                Self::APPLICATION_ATTEMPT_FAILURE_VALIDITY_INTERVAL,
                10_000,
            )?,
            unmanaged_am: c.get_bool(Self::UNMANAGED_AM)?.unwrap_or(false),
            app_master: ResourceSpec::new(
                memory(c, "jobmanager.memory.process.size", 1024)?,
                number(c, Self::APP_MASTER_VCORES, 1)?,
            ),
            task_manager: ResourceSpec::new(
                memory(c, "taskmanager.memory.process.size", 1728)?,
                cores,
            ),
            slots_per_task_manager: slots,
            application_master_port: get(Self::APPLICATION_MASTER_PORT).unwrap_or("0").into(),
            heartbeat_interval: duration(
                heartbeat.unwrap_or("5"),
                Self::HEARTBEAT_DELAY_SECONDS,
                1000,
            )?,
            container_request_heartbeat_interval: duration(
                get(request_key).unwrap_or("500"),
                request_key,
                1,
            )?,
            max_failed_containers: number(
                c,
                if get(Self::MAX_FAILED_CONTAINERS).is_some() {
                    Self::MAX_FAILED_CONTAINERS
                } else {
                    "yarn.max-failed-containers"
                },
                3,
            )?,
            staging_directory: string(Self::STAGING_DIRECTORY),
            file_replication: replication,
            flink_dist_jar: string(Self::FLINK_DIST_JAR),
            ship_files: list(get(Self::SHIP_FILES).or_else(|| get("yarn.ship-directories")))?,
            ship_archives: list(get(Self::SHIP_ARCHIVES))?,
            provided_lib_dirs: list(get(Self::PROVIDED_LIB_DIRS))?,
            provided_usrlib_dir: string(Self::PROVIDED_USRLIB_DIR),
            pipeline_jars: list(get("pipeline.jars"))?,
            classpath_include_user_jar: match inclusion.to_ascii_uppercase().as_str() {
                "DISABLED" => UserJarInclusion::Disabled,
                "FIRST" => UserJarInclusion::First,
                "LAST" => UserJarInclusion::Last,
                "ORDER" => UserJarInclusion::Order,
                _ => return Err(invalid(Self::CLASSPATH_INCLUDE_USER_JAR)),
            },
            view_acls: c.get_string(Self::APPLICATION_VIEW_ACLS).map(str::to_owned),
            modify_acls: c
                .get_string(Self::APPLICATION_MODIFY_ACLS)
                .map(str::to_owned),
            app_master_token_services: list(Some(
                get(Self::APP_MASTER_TOKEN_SERVICES).unwrap_or("hadoopfs"),
            ))?,
            ship_local_keytab: c.get_bool(Self::SHIP_LOCAL_KEYTAB)?.unwrap_or(true),
            localized_keytab_path: get(Self::LOCALIZED_KEYTAB_PATH)
                .unwrap_or("krb5.keytab")
                .into(),
            java_home: string("env.java.home"),
            application_binary: string(Self::APPLICATION_BINARY),
            task_manager_binary: string(Self::TASK_MANAGER_BINARY),
            container_start_command_template: get(Self::YARN_CONTAINER_START_COMMAND_TEMPLATE)
                .unwrap_or(crate::DEFAULT_COMMAND_TEMPLATE)
                .into(),
            app_master_jvm_args: jvm_args("env.java.opts.jobmanager")?,
            task_manager_jvm_args: jvm_args("env.java.opts.taskmanager")?,
        };
        options.validate()?;
        Ok(options)
    }

    /// Validate dependent settings before acquiring application or file resources.
    pub fn validate(&self) -> Result<()> {
        self.app_master.validate()?;
        self.task_manager.validate()?;
        nonempty(Self::APPLICATION_QUEUE, &self.queue)?;
        nonempty(Self::APPLICATION_TYPE, &self.application_type)?;
        for (key, value) in [
            ("high-availability.type", &self.high_availability),
            (
                "high-availability.cluster-id",
                &self.high_availability_cluster_id,
            ),
            ("env.java.home", &self.java_home),
            (
                Self::PROPERTIES_FILE_LOCATION,
                &self.properties_file_location,
            ),
            (Self::APPLICATION_NAME, &self.application_name),
            (Self::NODE_LABEL, &self.node_label),
            (Self::TASK_MANAGER_NODE_LABEL, &self.task_manager_node_label),
        ] {
            if let Some(value) = value {
                nonempty(key, value)?;
            }
        }
        for tag in &self.tags {
            nonempty(Self::APPLICATION_TAGS, tag)?;
        }
        for service in &self.app_master_token_services {
            nonempty(Self::APP_MASTER_TOKEN_SERVICES, service)?;
        }
        nonempty(Self::LOCALIZED_KEYTAB_PATH, &self.localized_keytab_path)?;
        if self.ship_local_keytab {
            crate::staging::validate_key(&self.localized_keytab_path)?;
        }
        for (key, value) in [
            (Self::APPLICATION_ATTEMPTS, self.application_attempts),
            (Self::MAX_FAILED_CONTAINERS, self.max_failed_containers),
            ("taskmanager.numberOfTaskSlots", self.slots_per_task_manager),
        ] {
            if value == 0 || value > i32::MAX as u32 {
                return Err(invalid(key));
            }
        }
        if self.priority.is_some_and(|n| n > i32::MAX as u32) {
            return Err(invalid(Self::APPLICATION_PRIORITY));
        }
        if self
            .file_replication
            .is_some_and(|n| n == 0 || n > i16::MAX as u16)
        {
            return Err(invalid(Self::FILE_REPLICATION));
        }
        if self.attempt_failures_validity_interval_ms < -1
            || self.attempt_failures_validity_interval_ms == 0
        {
            return Err(invalid(Self::APPLICATION_ATTEMPT_FAILURE_VALIDITY_INTERVAL));
        }
        if self.heartbeat_interval.is_zero() || self.container_request_heartbeat_interval.is_zero()
        {
            return Err(config_error("YARN heartbeat intervals must be positive"));
        }
        for port in self.application_master_port.split(',') {
            let parse = |s: &str| {
                s.trim()
                    .parse::<u16>()
                    .map_err(|_| invalid(Self::APPLICATION_MASTER_PORT))
            };
            if let Some((lo, hi)) = port.split_once('-') {
                if parse(lo)? > parse(hi)? {
                    return Err(invalid(Self::APPLICATION_MASTER_PORT));
                }
            } else {
                parse(port)?;
            }
        }
        for uri in self
            .ship_files
            .iter()
            .chain(&self.ship_archives)
            .chain(&self.provided_lib_dirs)
            .chain(&self.provided_usrlib_dir)
            .chain(&self.staging_directory)
            .chain(&self.flink_dist_jar)
            .chain(&self.pipeline_jars)
            .chain(&self.application_binary)
            .chain(&self.task_manager_binary)
        {
            nonempty("resource path", uri)?;
            Path::parse(uri)?;
        }
        for jar in self.flink_dist_jar.iter().chain(&self.pipeline_jars) {
            if !jar.to_ascii_lowercase().ends_with(".jar") {
                return Err(config_error(format!("expected JAR file: {jar}")));
            }
        }
        for path in &self.ship_archives {
            let name = path.to_ascii_lowercase();
            if ![".tar.gz", ".tar", ".tgz", ".dst", ".jar", ".zip"]
                .iter()
                .any(|suffix| name.ends_with(suffix))
            {
                return Err(config_error(format!("unsupported YARN archive: {path}")));
            }
        }
        crate::context::validate_template(&self.container_start_command_template)
    }

    /// Resolve the parent of the application directory once per deployment.
    pub fn staging_root(&self) -> String {
        self.staging_directory
            .clone()
            .or_else(|| std::env::var("HOME").ok().filter(|s| !s.is_empty()))
            .unwrap_or_else(|| std::env::temp_dir().to_string_lossy().into_owned())
    }
}

impl Default for YarnConfigOptions {
    fn default() -> Self {
        Self::from_configuration(&Configuration::new()).expect("valid YARN defaults")
    }
}

impl TryFrom<&Configuration> for YarnConfigOptions {
    type Error = RhError;

    fn try_from(value: &Configuration) -> Result<Self> {
        Self::from_configuration(value)
    }
}

fn invalid(key: &str) -> RhError {
    config_error(format!("invalid value for {key}"))
}

fn number<T: FromStr>(config: &Configuration, key: &str, default: T) -> Result<T> {
    config
        .get_string(key)
        .map_or(Ok(default), |s| s.trim().parse().map_err(|_| invalid(key)))
}

fn list(input: Option<&str>) -> Result<Vec<String>> {
    let Some(value) = input.filter(|s| !s.is_empty()) else {
        return Ok(Vec::new());
    };
    if value.starts_with('[') {
        return serde_json::from_str(value).map_err(|_| config_error("expected a list of strings"));
    }
    Ok(value.split(';').map(str::trim).map(str::to_owned).collect())
}

fn quantity<'a>(input: &'a str, key: &str) -> Result<(u64, &'a str)> {
    let pos = input
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(input.len());
    let (amount, unit) = input.split_at(pos);
    Ok((amount.parse().map_err(|_| invalid(key))?, unit.trim()))
}

// Flink MemorySize uses binary units and interprets unitless values as bytes.
fn memory(config: &Configuration, key: &str, default_mb: u32) -> Result<u32> {
    let Some(input) = config.get_string(key) else {
        return Ok(default_mb);
    };
    let (n, unit) = quantity(input.trim(), key)?;
    let mb = match unit.to_ascii_lowercase().as_str() {
        "" | "b" | "bytes" => n / (1024 * 1024),
        "k" | "kb" | "kib" => n / 1024,
        "m" | "mb" | "mib" => n,
        "g" | "gb" | "gib" => n.checked_mul(1024).ok_or_else(|| invalid(key))?,
        "t" | "tb" | "tib" => n.checked_mul(1024 * 1024).ok_or_else(|| invalid(key))?,
        _ => return Err(invalid(key)),
    };
    mb.try_into().map_err(|_| invalid(key))
}

fn duration(input: &str, key: &str, default_unit: u64) -> Result<Duration> {
    let (n, unit) = quantity(input, key)?;
    let scale = match unit.to_ascii_lowercase().as_str() {
        "" => default_unit,
        "ms" | "millisecond" | "milliseconds" => 1,
        "s" | "sec" | "second" | "seconds" => 1_000,
        "m" | "min" | "minute" | "minutes" => 60_000,
        "h" | "hour" | "hours" => 3_600_000,
        _ => return Err(invalid(key)),
    };
    Ok(Duration::from_millis(
        n.checked_mul(scale).ok_or_else(|| invalid(key))?,
    ))
}

// Parse quoted JVM options without invoking a shell or expanding variables.
fn split_args(value: &str) -> Result<Vec<String>> {
    if value.contains('\0') {
        return Err(config_error("NUL in JVM options"));
    }
    let mut args = Vec::new();
    let mut word = String::new();
    let mut started = false;
    let mut quote = None;
    let mut chars = value.chars();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(q), c) if q == c => quote = None,
            (None, '\'' | '"') => quote = Some(c),
            (None, c) if c.is_whitespace() => {
                if started {
                    args.push(std::mem::take(&mut word));
                }
                started = false;
                continue;
            }
            (None | Some('"'), '\\') => word.push(
                chars
                    .next()
                    .ok_or_else(|| config_error("trailing escape in JVM options"))?,
            ),
            _ => word.push(c),
        }
        started = true;
    }
    if quote.is_some() {
        return Err(config_error("invalid JVM options"));
    }
    if started {
        args.push(word);
    }
    Ok(args)
}
