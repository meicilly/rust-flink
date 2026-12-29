//! Deterministic, validated YARN container and application launch records.
use crate::{
    config_error, nonempty, staging::validate_key, ApplicationId, LocalResource, LocalResources,
    ResourceSpec,
};
use flink_filesystems::Path;
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
};

/// Flink's default YARN Java command template.
pub const DEFAULT_COMMAND_TEMPLATE: &str =
    "%java% %jvmmem% %jvmopts% %logging% %class% %args% %redirects%";

pub(crate) fn validate_template(template: &str) -> Result<()> {
    // Only whole placeholders are expanded. Options and arguments can never
    // introduce a second expansion or turn into shell syntax.
    let mut seen = BTreeSet::new();
    for token in template.split_whitespace() {
        if !DEFAULT_COMMAND_TEMPLATE
            .split_whitespace()
            .any(|name| name == token)
            || !seen.insert(token)
        {
            return Err(config_error(format!(
                "invalid or repeated command placeholder: {token}"
            )));
        }
    }
    if !seen.contains("%java%") || !seen.contains("%class%") {
        return Err(config_error("YARN command needs %java% and %class%"));
    }
    Ok(())
}

/// Opaque Hadoop credentials. Their contents are omitted from debug output.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct DelegationTokens(pub Vec<u8>);

impl fmt::Debug for DelegationTokens {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("DelegationTokens(<redacted>)")
    }
}

/// Information delivered to a NodeManager to start one process.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContainerLaunchContext {
    /// Environment ordered by variable name.
    pub environment: BTreeMap<String, String>,
    /// Files localized before launch.
    pub local_resources: LocalResources,
    /// Shell command lines in execution order.
    pub commands: Vec<String>,
    /// Opaque token buffer, kept separate from the command and environment.
    pub tokens: DelegationTokens,
    /// YARN `VIEW_APP` and `MODIFY_APP` permissions.
    pub application_acls: BTreeMap<String, String>,
}

impl ContainerLaunchContext {
    /// Check even a record assembled without the builder before sending it.
    pub fn validate(&self) -> Result<()> {
        if self.commands.is_empty() {
            return Err(config_error("missing container command"));
        }
        for command in &self.commands {
            nonempty("container command", command)?;
        }
        for (key, value) in &self.environment {
            if key.is_empty()
                || key.starts_with(|c: char| c.is_ascii_digit())
                || !key.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_')
                || value.contains('\0')
            {
                return Err(config_error(format!("invalid environment variable {key}")));
            }
        }
        for (name, resource) in &self.local_resources {
            validate_key(name)?;
            if name != &resource.resource_key || resource.timestamp < 0 {
                return Err(config_error(format!("invalid local resource {name}")));
            }
            nonempty("remote resource path", &resource.remote_path)?;
            Path::parse(&resource.remote_path)?;
        }
        for (name, acl) in &self.application_acls {
            if !matches!(name.as_str(), "VIEW_APP" | "MODIFY_APP")
                || acl.contains(char::is_control)
                || (acl.contains('*') && acl != "*")
            {
                return Err(config_error(format!("invalid YARN ACL {name}")));
            }
        }
        Ok(())
    }
}

fn quote(value: &str) -> String {
    if !value.is_empty()
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"_-./:=+,@%".contains(&c))
    {
        value.to_owned()
    } else {
        format!("'{}'", value.replace('\'', "'\\''"))
    }
}

fn words(values: &[String]) -> String {
    values
        .iter()
        .map(|word| quote(word))
        .collect::<Vec<_>>()
        .join(" ")
}

/// Constructs a single JVM or native Rust command from unescaped argument
/// vectors. Only the built-in Java home and YARN log directory are expanded.
pub struct ContainerLaunchContextBuilder {
    context: ContainerLaunchContext,
    entrypoint: String,
    java: bool,
    jvm_args: Vec<String>,
    args: Vec<String>,
    memory_mb: Option<u32>,
    log_name: Option<String>,
    template: String,
    duplicate_key: Option<String>,
}

impl ContainerLaunchContextBuilder {
    /// Start a native executable, e.g. `./bin/taskmanager`.
    pub fn new(executable: impl Into<String>) -> Self {
        Self {
            context: ContainerLaunchContext {
                environment: BTreeMap::new(),
                local_resources: BTreeMap::new(),
                commands: Vec::new(),
                tokens: DelegationTokens::default(),
                application_acls: BTreeMap::new(),
            },
            entrypoint: executable.into(),
            java: false,
            jvm_args: Vec::new(),
            args: Vec::new(),
            memory_mb: None,
            log_name: None,
            template: DEFAULT_COMMAND_TEMPLATE.into(),
            duplicate_key: None,
        }
    }

    /// Start a Java main class via YARN's `JAVA_HOME`.
    pub fn java(main_class: impl Into<String>) -> Self {
        Self {
            java: true,
            ..Self::new(main_class)
        }
    }

    /// Set or replace a container environment variable.
    pub fn env(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.context.environment.insert(name.into(), value.into());
        self
    }

    /// Register a resource. Duplicate localization names are rejected at build time.
    pub fn local_resource(mut self, resource: LocalResource) -> Self {
        let key = resource.resource_key.clone();
        if self
            .context
            .local_resources
            .insert(key.clone(), resource)
            .is_some()
        {
            self.duplicate_key = Some(key);
        }
        self
    }

    /// Register a set of localized files.
    pub fn local_resources(mut self, resources: &LocalResources) -> Self {
        for (key, resource) in resources {
            if key != &resource.resource_key {
                self.duplicate_key = Some(key.clone());
            }
            self = self.local_resource(resource.clone());
        }
        self
    }

    /// Append application arguments, in order, to a native or Java invocation.
    pub fn args(mut self, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Append JVM options before the Java main class.
    pub fn jvm_args(mut self, args: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.jvm_args.extend(args.into_iter().map(Into::into));
        self
    }

    /// Set the JVM maximum heap in MiB.
    pub fn jvm_memory(mut self, memory_mb: u32) -> Self {
        self.memory_mb = Some(memory_mb);
        self
    }

    /// Choose the ordered placeholders for Java process launch.
    pub fn command_template(mut self, template: impl Into<String>) -> Self {
        self.template = template.into();
        self
    }

    /// Redirect stdout and stderr to `<LOG_DIR>/<role>.out` and `.err`.
    pub fn redirect_logs(mut self, role: impl Into<String>) -> Self {
        self.log_name = Some(role.into());
        self
    }

    /// Supply opaque credentials out of band.
    pub fn tokens(mut self, tokens: DelegationTokens) -> Self {
        self.context.tokens = tokens;
        self
    }

    /// Apply optional view and modify ACLs.
    pub fn acls(mut self, view: Option<&str>, modify: Option<&str>) -> Self {
        for (key, value) in [("VIEW_APP", view), ("MODIFY_APP", modify)] {
            if let Some(value) = value {
                self.context
                    .application_acls
                    .insert(key.into(), value.into());
            }
        }
        self
    }

    /// Validate inputs and render exactly one deterministic shell command.
    pub fn build(mut self) -> Result<ContainerLaunchContext> {
        nonempty("container entrypoint", &self.entrypoint)?;
        if let Some(key) = self.duplicate_key {
            return Err(config_error(format!(
                "duplicate or inconsistent local resource {key}"
            )));
        }
        let mut redirects = String::new();
        if let Some(role) = self.log_name {
            if role.is_empty()
                || !role
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_')
            {
                return Err(config_error("invalid container log name"));
            }
            redirects = format!("1> <LOG_DIR>/{role}.out 2> <LOG_DIR>/{role}.err");
        }
        let entry = quote(&self.entrypoint);
        let args = words(&self.args);
        let parts = if self.java {
            validate_template(&self.template)?;
            if self.memory_mb == Some(0) {
                return Err(config_error("JVM memory must be positive"));
            }
            let memory = self
                .memory_mb
                .map(|n| format!("-Xmx{n}m"))
                .unwrap_or_default();
            let options = words(&self.jvm_args);
            self.template
                .split_whitespace()
                .map(|token| match token {
                    "%java%" => r#""$JAVA_HOME/bin/java""#.to_owned(),
                    "%jvmmem%" => memory.clone(),
                    "%jvmopts%" => options.clone(),
                    "%logging%" => String::new(),
                    "%class%" => entry.clone(),
                    "%args%" => args.clone(),
                    "%redirects%" => redirects.clone(),
                    _ => unreachable!("validated command template"),
                })
                .collect::<Vec<_>>()
        } else {
            if !self.jvm_args.is_empty() || self.memory_mb.is_some() {
                return Err(config_error("JVM arguments require a Java main class"));
            }
            vec![entry, args, redirects]
        };
        self.context.commands.push(
            parts
                .into_iter()
                .filter(|s| !s.is_empty())
                .collect::<Vec<_>>()
                .join(" "),
        );
        self.context.validate()?;
        Ok(self.context)
    }
}

/// Complete application declaration passed to the YARN ResourceManager.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ApplicationSubmissionContext {
    /// ID allocated by the RM.
    pub application_id: ApplicationId,
    /// Display name.
    pub application_name: String,
    /// Target scheduler queue.
    pub queue: String,
    /// Application type shown in YARN.
    pub application_type: String,
    /// Maximum number of AM attempts.
    pub max_attempts: u32,
    /// Window for counting failed AM attempts in milliseconds, or `-1`.
    pub attempt_failures_validity_interval_ms: i64,
    /// AM memory and virtual CPU requirements.
    pub resource: ResourceSpec,
    /// AM node label expression.
    pub node_label: Option<String>,
    /// Unique, sorted tags.
    pub tags: BTreeSet<String>,
    /// Scheduling priority or RM default.
    pub priority: Option<u32>,
    /// Indicates that the AM will be started externally.
    pub unmanaged_am: bool,
    /// Launch information for the ApplicationMaster.
    pub am_container: ContainerLaunchContext,
}

impl ApplicationSubmissionContext {
    /// Validate both scheduler metadata and the nested AM container.
    pub fn validate(&self) -> Result<()> {
        nonempty("application name", &self.application_name)?;
        nonempty("queue", &self.queue)?;
        nonempty("application type", &self.application_type)?;
        if self.max_attempts == 0
            || self.max_attempts > i32::MAX as u32
            || self.attempt_failures_validity_interval_ms < -1
            || self.attempt_failures_validity_interval_ms == 0
        {
            return Err(config_error("invalid AM attempt policy"));
        }
        if self.priority.is_some_and(|n| n > i32::MAX as u32) {
            return Err(config_error("invalid application priority"));
        }
        if let Some(label) = &self.node_label {
            nonempty("node label", label)?;
        }
        for tag in &self.tags {
            nonempty("application tag", tag)?;
            if tag.contains(',') {
                return Err(config_error("application tag contains comma"));
            }
        }
        self.resource.validate()?;
        self.am_container.validate()
    }
}

/// Fluent submission builder with Flink session defaults.
pub struct ApplicationSubmissionContextBuilder(ApplicationSubmissionContext);

impl ApplicationSubmissionContextBuilder {
    /// Supply the three required RM and AM records.
    pub fn new(
        application_id: ApplicationId,
        resource: ResourceSpec,
        am_container: ContainerLaunchContext,
    ) -> Self {
        Self(ApplicationSubmissionContext {
            application_id,
            application_name: "Flink session cluster".into(),
            queue: "default".into(),
            application_type: "Apache Flink".into(),
            max_attempts: 1,
            attempt_failures_validity_interval_ms: 10_000,
            resource,
            node_label: None,
            tags: BTreeSet::new(),
            priority: None,
            unmanaged_am: false,
            am_container,
        })
    }

    /// Override the display name.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.0.application_name = name.into();
        self
    }

    /// Select a scheduler queue.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.0.queue = queue.into();
        self
    }

    /// Override the YARN application type.
    pub fn application_type(mut self, kind: impl Into<String>) -> Self {
        self.0.application_type = kind.into();
        self
    }

    /// Set the maximum number of AM attempts.
    pub fn max_attempts(mut self, attempts: u32) -> Self {
        self.0.max_attempts = attempts;
        self
    }

    /// Set the failure window for AM retries.
    pub fn attempt_failures_validity_interval_ms(mut self, interval: i64) -> Self {
        self.0.attempt_failures_validity_interval_ms = interval;
        self
    }

    /// Specify a node-label expression or inherit the scheduler default.
    pub fn node_label(mut self, label: Option<String>) -> Self {
        self.0.node_label = label;
        self
    }

    /// Add tags, ignoring duplicates and surrounding whitespace.
    pub fn tags(mut self, tags: impl IntoIterator<Item = impl AsRef<str>>) -> Self {
        self.0.tags.extend(
            tags.into_iter()
                .map(|s| s.as_ref().trim().to_owned())
                .filter(|s| !s.is_empty()),
        );
        self
    }

    /// Set an explicit nonnegative priority or use the RM default.
    pub fn priority(mut self, priority: Option<u32>) -> Self {
        self.0.priority = priority;
        self
    }

    /// Select externally managed AM launch.
    pub fn unmanaged_am(mut self, unmanaged: bool) -> Self {
        self.0.unmanaged_am = unmanaged;
        self
    }

    /// Check and return the submission.
    pub fn build(self) -> Result<ApplicationSubmissionContext> {
        self.0.validate()?;
        Ok(self.0)
    }
}
