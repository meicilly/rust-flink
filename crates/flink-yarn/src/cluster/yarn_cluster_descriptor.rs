//! YARN session and application deployment and lifecycle operations.
use super::{NativeBinaryDistribution, AM_BINARY, TM_BINARY};
use crate::{
    config_error, nonempty, staging::file_name, state_error, ApplicationId, ApplicationReport,
    ApplicationSubmissionContext, ApplicationSubmissionContextBuilder, ContainerLaunchContext,
    ContainerLaunchContextBuilder, DelegationTokens, LocalResources, ResourceType,
    UserJarInclusion, Visibility, YarnApplicationFileUploader, YarnClient, YarnConfigOptions,
    YarnDeploymentTarget,
};
use flink_filesystems::{FileSystemRegistry, Path};
use rh_common_config::Configuration;
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::{collections::BTreeMap, sync::Arc};

/// Localized filename read by Flink 2.0 entrypoints.
pub const FLINK_CONF_FILENAME: &str = "config.yaml";
const SESSION_ENTRYPOINT: &str = "org.apache.flink.yarn.entrypoint.YarnSessionClusterEntrypoint";
const APPLICATION_ENTRYPOINT: &str =
    "org.apache.flink.yarn.entrypoint.YarnApplicationClusterEntryPoint";

/// User program executed by an application cluster. JVM applications may
/// obtain their main class from the manifest of the single pipeline JAR.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ApplicationConfiguration {
    /// Optional user entrypoint class.
    pub main_class: Option<String>,
    /// User arguments preserved as individual values in the staged configuration.
    pub program_arguments: Vec<String>,
}

/// A live RM-backed handle. Reports are fetched anew on every call.
#[derive(Clone)]
pub struct YarnClusterClient {
    /// YARN's cluster identifier.
    pub application_id: ApplicationId,
    client: Arc<dyn YarnClient>,
    registry: Arc<FileSystemRegistry>,
    root: String,
}

impl YarnClusterClient {
    /// Fetch the latest state and diagnostics, including after termination.
    pub async fn get_application_report(&self) -> Result<ApplicationReport> {
        self.client
            .get_application_report(self.application_id)
            .await
    }

    /// Kill through the RM before deleting localized resources. A failed kill
    /// must leave files available to a potentially running application.
    pub async fn kill(&self) -> Result<()> {
        self.client.kill_application(self.application_id).await?;
        YarnApplicationFileUploader::cleanup_application(
            &self.registry,
            &self.root,
            self.application_id,
        )
    }
}

/// Validates, stages and submits Flink clusters. A successful submission
/// returns an accepted application's handle. AM registration makes it running.
pub struct YarnClusterDescriptor {
    options: YarnConfigOptions,
    client: Arc<dyn YarnClient>,
    registry: Arc<FileSystemRegistry>,
    root: String,
    tokens: DelegationTokens,
    settings: BTreeMap<String, Value>,
    native: Option<NativeBinaryDistribution>,
}

impl YarnClusterDescriptor {
    /// Create a descriptor sharing the same filesystem registry as its clients.
    pub fn new(
        options: YarnConfigOptions,
        client: Arc<dyn YarnClient>,
        registry: Arc<FileSystemRegistry>,
    ) -> Result<Self> {
        options.validate()?;
        let root = options.staging_root();
        Ok(Self {
            options,
            client,
            registry,
            root,
            tokens: DelegationTokens::default(),
            settings: BTreeMap::new(),
            native: None,
        })
    }

    /// Parse and validate a workspace configuration.
    pub fn from_configuration(
        config: &Configuration,
        client: Arc<dyn YarnClient>,
        registry: Arc<FileSystemRegistry>,
    ) -> Result<Self> {
        Self::new(
            YarnConfigOptions::from_configuration(config)?,
            client,
            registry,
        )
    }

    /// Supply pre-filtered AM credentials. No token is written to staging.
    pub fn with_tokens(mut self, tokens: DelegationTokens) -> Self {
        self.tokens = tokens;
        self
    }

    /// Include additional Flink settings in `config.yaml`. Deployment-derived
    /// settings such as the new application ID take precedence.
    pub fn with_flink_settings(mut self, settings: BTreeMap<String, Value>) -> Self {
        self.settings = settings;
        self
    }

    /// Launch both roles from a native distribution for session or application
    /// deployments. This takes precedence over the legacy binary and JVM options.
    /// Native program arguments travel in `config.yaml`, separate from bootstrap
    /// flags such as `--serve` and the process configuration path.
    pub fn with_native_binary_distribution(
        mut self,
        distribution: NativeBinaryDistribution,
    ) -> Self {
        self.native = Some(distribution);
        self
    }

    /// Access resolved options for constructing the AM driver.
    pub fn options(&self) -> &YarnConfigOptions {
        &self.options
    }

    fn handle(&self, application_id: ApplicationId) -> YarnClusterClient {
        YarnClusterClient {
            application_id,
            client: self.client.clone(),
            registry: self.registry.clone(),
            root: self.root.clone(),
        }
    }

    /// Deploy a long-running Flink YARN session.
    pub async fn deploy_session_cluster(&self) -> Result<YarnClusterClient> {
        self.deploy(None).await
    }

    /// Deploy one user program, with at most one pipeline JAR.
    pub async fn deploy_application_cluster(
        &self,
        application: ApplicationConfiguration,
    ) -> Result<YarnClusterClient> {
        if self.native.is_none() && self.options.pipeline_jars.len() > 1 {
            return Err(config_error(
                "YARN application mode supports at most one pipeline JAR",
            ));
        }
        if let Some(class) = &application.main_class {
            if self.native.is_some() {
                return Err(config_error(
                    "a native application cannot specify a Java main class",
                ));
            }
            nonempty("application main class", class)?;
        }
        if application
            .program_arguments
            .iter()
            .any(|arg| arg.contains('\0'))
        {
            return Err(config_error("NUL in application argument"));
        }
        self.deploy(Some(application)).await
    }

    /// Retrieve a nonterminal cluster by ID.
    pub async fn retrieve(&self, id: ApplicationId) -> Result<YarnClusterClient> {
        let handle = self.handle(id);
        let report = handle.get_application_report().await?;
        if report.state.is_terminal() {
            return Err(state_error(format!(
                "application {id} has ended: {:?}",
                report.state
            )));
        }
        Ok(handle)
    }

    /// Retrieve the ID configured in `yarn.application.id`.
    pub async fn retrieve_configured(&self) -> Result<YarnClusterClient> {
        self.retrieve(
            self.options
                .application_id
                .ok_or_else(|| config_error("missing yarn.application.id"))?,
        )
        .await
    }

    /// Stop an application and remove only its committed staging directory.
    pub async fn kill_cluster(&self, id: ApplicationId) -> Result<()> {
        self.handle(id).kill().await
    }

    async fn deploy(
        &self,
        application: Option<ApplicationConfiguration>,
    ) -> Result<YarnClusterClient> {
        let target = if application.is_some() {
            YarnDeploymentTarget::Application
        } else {
            YarnDeploymentTarget::Session
        };
        let opts = &self.options;
        if opts.target.is_some_and(|configured| configured != target) {
            return Err(config_error(format!(
                "expected execution.target={}",
                target.as_str()
            )));
        }
        let queue = self.client.get_queue_info(&opts.queue).await?;
        if !opts.unmanaged_am && !opts.app_master.fits_in(queue.available) {
            return Err(RhError::new(
                ErrorCode::Backpressure,
                format!("insufficient AM capacity in {}", opts.queue),
            ));
        }
        let id = self.client.create_application().await?;
        // The uploader remains armed across all fallible steps, including await.
        let mut uploader = YarnApplicationFileUploader::new(&self.registry, &self.root, id)?;
        let submit = async {
            let context = self.stage_and_build(id, target, application.as_ref(), &mut uploader)?;
            self.client.submit_application(context).await
        }
        .await;
        if let Err(error) = submit {
            if let Err(cleanup) = uploader.cleanup() {
                return Err(RhError::new(
                    error.code(),
                    format!("{error}, staging rollback failed: {cleanup}"),
                ));
            }
            return Err(error);
        }
        uploader.commit();
        Ok(self.handle(id))
    }

    fn stage_and_build(
        &self,
        id: ApplicationId,
        target: YarnDeploymentTarget,
        application: Option<&ApplicationConfiguration>,
        uploader: &mut YarnApplicationFileUploader<'_>,
    ) -> Result<ApplicationSubmissionContext> {
        let opts = &self.options;
        let name = match target {
            YarnDeploymentTarget::Session => "Flink session cluster",
            YarnDeploymentTarget::Application => "Flink Application Cluster",
        };

        self.stage_resources(uploader)?;
        self.stage_configuration(id, target, application, uploader)?;
        let am = self.am_context(id, application, uploader)?;
        ApplicationSubmissionContextBuilder::new(id, opts.app_master, am)
            .name(opts.application_name.as_deref().unwrap_or(name))
            .queue(&opts.queue)
            .application_type(&opts.application_type)
            .max_attempts(opts.application_attempts)
            .attempt_failures_validity_interval_ms(opts.attempt_failures_validity_interval_ms)
            .node_label(opts.node_label.clone())
            .priority(opts.priority)
            .tags(&opts.tags)
            .unmanaged_am(opts.unmanaged_am)
            .build()
    }

    fn stage_resources(&self, uploader: &mut YarnApplicationFileUploader<'_>) -> Result<()> {
        let opts = &self.options;
        for dir in &opts.provided_lib_dirs {
            let path = Path::parse(dir)?;
            let key = file_name(&path)?;
            if key == "usrlib" {
                return Err(config_error(
                    "use yarn.provided.usrlib.dir for user libraries",
                ));
            }
            uploader.register_provided_directory(dir, key)?;
        }
        if let Some(jar) = opts
            .flink_dist_jar
            .as_ref()
            .filter(|_| self.native.is_none())
        {
            uploader.ship(jar, ResourceType::File)?;
        }
        for file in &opts.ship_files {
            uploader.ship(file, ResourceType::File)?;
        }
        for archive in &opts.ship_archives {
            uploader.ship(archive, ResourceType::Archive)?;
        }
        if self.native.is_some() {
            return Ok(());
        }
        for (key, binary) in [
            (AM_BINARY, &opts.application_binary),
            (TM_BINARY, &opts.task_manager_binary),
        ] {
            if let Some(path) = binary {
                uploader.upload_file(key, path, Visibility::Application, ResourceType::File)?;
            }
        }

        Ok(())
    }

    fn stage_configuration(
        &self,
        id: ApplicationId,
        target: YarnDeploymentTarget,
        application: Option<&ApplicationConfiguration>,
        uploader: &mut YarnApplicationFileUploader<'_>,
    ) -> Result<()> {
        let opts = &self.options;
        let mut settings = self.settings.clone();
        settings.insert("execution.target".into(), json!(target.as_str()));
        settings.insert("yarn.application.id".into(), json!(id.to_string()));
        if let Some(ha) = &opts.high_availability {
            settings.insert("high-availability.type".into(), json!(ha));
        }
        if let Some(cluster_id) = &opts.high_availability_cluster_id {
            settings.insert("high-availability.cluster-id".into(), json!(cluster_id));
        } else {
            settings
                .entry("high-availability.cluster-id".into())
                .or_insert_with(|| json!(id.to_string()));
        }
        for (key, value) in [
            (YarnConfigOptions::VCORES, json!(opts.task_manager.vcores)),
            (
                YarnConfigOptions::APP_MASTER_VCORES,
                json!(opts.app_master.vcores),
            ),
            (
                YarnConfigOptions::MAX_FAILED_CONTAINERS,
                json!(opts.max_failed_containers),
            ),
            (
                YarnConfigOptions::SHIP_LOCAL_KEYTAB,
                json!(opts.ship_local_keytab),
            ),
            (
                YarnConfigOptions::LOCALIZED_KEYTAB_PATH,
                json!(opts.localized_keytab_path),
            ),
            (
                YarnConfigOptions::APP_MASTER_TOKEN_SERVICES,
                json!(opts.app_master_token_services),
            ),
        ] {
            settings.insert(key.into(), value);
        }
        if let Some(label) = opts
            .task_manager_node_label
            .as_ref()
            .or(opts.node_label.as_ref())
        {
            settings.insert(
                YarnConfigOptions::TASK_MANAGER_NODE_LABEL.into(),
                json!(label),
            );
        }
        settings.insert(
            "jobmanager.memory.process.size".into(),
            json!(format!("{}m", opts.app_master.memory_mb)),
        );
        settings.insert(
            "taskmanager.memory.process.size".into(),
            json!(format!("{}m", opts.task_manager.memory_mb)),
        );
        settings.insert(
            "taskmanager.numberOfTaskSlots".into(),
            json!(opts.slots_per_task_manager),
        );
        settings.insert(
            "yarn.application-master.port".into(),
            json!(opts.application_master_port),
        );
        if let Some(app) = application {
            if let Some(dir) = &opts.provided_usrlib_dir {
                uploader.register_provided_directory(dir, "usrlib")?;
            }
            if let Some(jar) = opts.pipeline_jars.first().filter(|_| self.native.is_none()) {
                let path = Path::parse(jar)?;
                let key = format!("usrlib/{}", file_name(&path)?);
                uploader.upload_file(&key, jar, Visibility::Application, ResourceType::File)?;
                settings.insert("pipeline.jars".into(), json!([key]));
            }
            if let Some(class) = &app.main_class {
                settings.insert("$internal.application.main".into(), json!(class));
            }
            settings.insert(
                "$internal.application.program-args".into(),
                json!(app.program_arguments),
            );
        }
        if let Some(file) = self
            .native
            .as_ref()
            .and_then(NativeBinaryDistribution::job_graph_file)
        {
            // An explicitly packaged graph takes precedence over inherited settings.
            settings.remove("application.job-graph-json");
            settings.insert("application.job-graph-file".into(), json!(file));
        }
        // JSON is a YAML 1.2 subset and preserves argument boundaries and types.
        let rendered = serde_json::to_vec(&settings).map_err(json_error)?;
        if let Some(distribution) = &self.native {
            return distribution.stage(uploader, &rendered);
        }
        uploader.upload_bytes(
            FLINK_CONF_FILENAME,
            &rendered,
            Visibility::Application,
            ResourceType::File,
        )?;

        Ok(())
    }

    fn am_context(
        &self,
        id: ApplicationId,
        application: Option<&ApplicationConfiguration>,
        uploader: &YarnApplicationFileUploader<'_>,
    ) -> Result<ContainerLaunchContext> {
        let opts = &self.options;
        let resources = uploader.local_resources();
        let mut am = if let Some(distribution) = &self.native {
            distribution.job_manager_command()
        } else if opts.application_binary.is_some() {
            let mut native = ContainerLaunchContextBuilder::new(format!("./{AM_BINARY}"));
            if let Some(app) = application {
                native = native.args(&app.program_arguments);
            }
            native
        } else {
            let main = if application.is_some() {
                APPLICATION_ENTRYPOINT
            } else {
                SESSION_ENTRYPOINT
            };
            ContainerLaunchContextBuilder::java(main)
                .jvm_args(&opts.app_master_jvm_args)
                .command_template(&opts.container_start_command_template)
        };
        if self.native.is_none() {
            let cp = classpath(resources, opts.classpath_include_user_jar);
            am = am.env("_FLINK_CLASSPATH", &cp).env("CLASSPATH", cp);
            if let Some(java_home) = &opts.java_home {
                am = am.env("JAVA_HOME", java_home);
            }
        }
        let mut shipped = Vec::new();
        for (key, resource) in resources {
            if key == FLINK_CONF_FILENAME {
                continue;
            }
            // Flink splits the environment value on ';' before decoding JSON.
            let desc = serde_json::to_string(resource)
                .map_err(json_error)?
                .replace(';', "\\u003b");
            if self.native.is_none()
                && (key
                    .rsplit('/')
                    .next()
                    .is_some_and(|s| s.starts_with("flink-dist") && s.ends_with(".jar"))
                    || opts
                        .flink_dist_jar
                        .as_deref()
                        .is_some_and(|jar| jar.rsplit('/').next() == Some(key)))
            {
                am = am.env("_FLINK_DIST_JAR", desc);
            } else {
                shipped.push(desc);
            }
        }
        am.local_resources(resources)
            .env("_APP_ID", id.to_string())
            .env("_CLIENT_HOME_DIR", &self.root)
            .env("_FLINK_YARN_FILES", uploader.application_dir().to_string())
            .env("_CLIENT_SHIP_FILES", shipped.join(";"))
            .env("FLINK_LIB_DIR", "./lib")
            .env("FLINK_OPT_DIR", "./opt")
            .env("FLINK_CONF_DIR", ".")
            .tokens(self.tokens.clone())
            .acls(opts.view_acls.as_deref(), opts.modify_acls.as_deref())
            .redirect_logs("jobmanager")
            .build()
    }
}

fn json_error(error: serde_json::Error) -> RhError {
    RhError::new(ErrorCode::Serialization, error.to_string())
}

fn classpath(resources: &LocalResources, inclusion: UserJarInclusion) -> String {
    let (mut user, mut system): (Vec<_>, Vec<_>) = resources
        .iter()
        .filter(|(key, r)| {
            key.ends_with(".jar")
                && !key.starts_with("plugins/")
                && r.resource_type == ResourceType::File
        })
        .map(|(key, _)| key.as_str())
        .partition(|key| key.starts_with("usrlib/"));
    let jars = match inclusion {
        UserJarInclusion::Disabled => system,
        UserJarInclusion::First => {
            user.extend(system);
            user
        }
        UserJarInclusion::Last => {
            system.extend(user);
            system
        }
        UserJarInclusion::Order => {
            system.extend(user);
            system.sort_unstable();
            system
        }
    };
    std::iter::once(".")
        .chain(jars)
        .collect::<Vec<_>>()
        .join(":")
}
