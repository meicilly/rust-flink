//! Submit a native distribution through the descriptor's transactional uploader.
use super::{
    invalid, ClusterDeployer, ClusterDeploymentDescriptor, ClusterDeploymentPlan, DeploymentResult,
    YarnSessionDeploymentSpec,
};
use crate::{JobGraphPackage, RestClusterClient};
use flink_yarn::{
    ApplicationConfiguration, DefaultYarnResourceManagerClientFactory, DelegationTokens,
    NativeBinaryDistribution, StaticDelegationTokenProvider, YarnClient, YarnClientTransportConfig,
    YarnClusterDescriptor, YarnConfigOptions, YarnResourceSource, YarnSecurityConfig,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::{collections::BTreeMap, env, sync::Arc};

#[derive(Clone, Default)]
pub struct YarnClusterDeployer {
    client: Option<Arc<dyn YarnClient>>,
    distribution: Option<NativeBinaryDistribution>,
}

impl YarnClusterDeployer {
    pub fn with_client(client: Arc<dyn YarnClient>) -> Self {
        Self {
            client: Some(client),
            ..Self::default()
        }
    }

    pub fn with_distribution(mut self, distribution: NativeBinaryDistribution) -> Self {
        self.distribution = Some(distribution);
        self
    }
}

fn binary(configured: Option<String>, name: &str) -> Result<YarnResourceSource> {
    let path = match configured {
        Some(path) if path.starts_with("hdfs://") => {
            return Ok(YarnResourceSource::RemoteUri(path))
        }
        Some(path) => path,
        None => env::current_exe()?
            .with_file_name(name)
            .to_string_lossy()
            .into_owned(),
    };
    let local = path.strip_prefix("file://").unwrap_or(&path);
    if !std::path::Path::new(local).is_file() {
        return Err(invalid(format!("missing native {name} binary at '{path}'")));
    }
    Ok(YarnResourceSource::LocalPath(path))
}

// Let the provider infer its configuration type and own parsing of all
// dynamic YARN options, including the worker failure and AM retry policies.
fn configure<C: Default>(
    parse: fn(&C) -> Result<YarnConfigOptions>,
    populate: impl FnOnce(&mut C),
) -> Result<YarnConfigOptions> {
    let mut config = C::default();
    populate(&mut config);
    parse(&config)
}

fn options(
    spec: &YarnSessionDeploymentSpec,
    plan: &ClusterDeploymentPlan,
) -> Result<YarnConfigOptions> {
    configure(YarnConfigOptions::from_configuration, |config| {
        for (key, value) in &plan.configuration {
            config.set(key, value);
        }
        config.set("execution.target", plan.target());
        config.set(YarnConfigOptions::APPLICATION_QUEUE, &spec.queue);
        config.set(YarnConfigOptions::APPLICATION_NAME, &spec.application_name);
        if let Some(dir) = &spec.staging_dir {
            config.set(YarnConfigOptions::STAGING_DIRECTORY, dir);
        }
        // Unitless CLI memory is MiB. The YARN configuration parser expects
        // bytes for unitless quantities, so pass the normalized unit explicitly.
        config.set(
            "jobmanager.memory.process.size",
            format!("{}m", spec.resources.jobmanager_memory_mb),
        );
        config.set(
            "taskmanager.memory.process.size",
            format!("{}m", spec.resources.taskmanager_memory_mb),
        );
        config.set(
            "taskmanager.numberOfTaskSlots",
            spec.resources.taskmanager_slots,
        );
    })
}

impl ClusterDeployer for YarnClusterDeployer {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        self.submit(plan, None).await
    }

    async fn deploy_application(
        &self,
        plan: &ClusterDeploymentPlan,
        package: &JobGraphPackage,
    ) -> Result<DeploymentResult> {
        self.submit(plan, Some(package)).await
    }
}

impl YarnClusterDeployer {
    async fn submit(
        &self,
        plan: &ClusterDeploymentPlan,
        package: Option<&JobGraphPackage>,
    ) -> Result<DeploymentResult> {
        plan.validate()?;
        let (spec, application) = match &plan.descriptor {
            ClusterDeploymentDescriptor::YarnSession(spec) => (spec, None),
            ClusterDeploymentDescriptor::YarnApplication(spec) => {
                (&spec.cluster, Some(&spec.application))
            }
            _ => return Err(invalid("expected a YARN deployment target")),
        };
        let graph = application
            .map(|app| app.load_graph(&spec.resources, package))
            .transpose()?;
        let setting = |key: &str, var: &str| {
            plan.configuration
                .get(key)
                .cloned()
                .or_else(|| env::var(var).ok())
        };
        let mut distribution = match &self.distribution {
            Some(dist) => dist.clone(),
            // The descriptor localizes the selected AM image as ./flink-jobmanager.
            // Its --serve argument and FLINK_CONFIG_FILE are understood by flink-yarn-am.
            None => NativeBinaryDistribution::new(
                binary(
                    setting(
                        YarnConfigOptions::APPLICATION_BINARY,
                        "FLINK_YARN_AM_BINARY",
                    ),
                    "flink-yarn-am",
                )?,
                binary(
                    setting(
                        YarnConfigOptions::TASK_MANAGER_BINARY,
                        "FLINK_YARN_TM_BINARY",
                    ),
                    "flink-taskmanager",
                )?,
            ),
        };
        if let Some(graph) = graph {
            distribution = distribution.with_job_graph(graph);
        } else if distribution.job_graph_file().is_some() {
            return Err(invalid("YARN session distribution contains a JobGraph"));
        }

        let mut transport = YarnClientTransportConfig::default();
        if let Some(endpoints) = spec
            .rm_endpoint
            .clone()
            .or_else(|| setting("yarn.rm.endpoints", "FLINK_YARN_RM_ENDPOINTS"))
        {
            transport.rm_endpoints = endpoints
                .split(',')
                .map(str::trim)
                .map(|s| {
                    if s.contains("://") {
                        s.to_owned()
                    } else {
                        format!("http://{s}")
                    }
                })
                .collect();
        }
        let security = YarnSecurityConfig {
            delegation_token: setting("yarn.delegation-token", "FLINK_YARN_DELEGATION_TOKEN"),
            spnego_token: setting("yarn.spnego-token", "FLINK_YARN_SPNEGO_TOKEN"),
            principal: setting("security.kerberos.login.principal", "FLINK_YARN_PRINCIPAL"),
            keytab_path: setting("security.kerberos.login.keytab", "FLINK_YARN_KEYTAB"),
            ..Default::default()
        };
        let factory = DefaultYarnResourceManagerClientFactory::new(transport.clone())?
            .with_token_provider(Arc::new(StaticDelegationTokenProvider::new(
                security.clone(),
            )));
        let client = self
            .client
            .clone()
            .unwrap_or_else(|| Arc::new(factory.create_yarn_client()));
        let mut settings: BTreeMap<String, Value> = plan
            .staged_settings()
            .filter(|(k, _)| {
                !matches!(
                    k.as_str(),
                    YarnConfigOptions::APPLICATION_BINARY | YarnConfigOptions::TASK_MANAGER_BINARY
                )
            })
            .map(|(k, v)| (k.clone(), json!(v)))
            .collect();
        settings.insert(
            "yarn.rm.endpoints".into(),
            json!(transport.rm_endpoints.join(",")),
        );
        if let Some(p) = spec.resources.parallelism {
            settings.insert("parallelism.default".into(), json!(p));
        }
        if let Some(path) = application.and_then(|a| a.from_savepoint.as_ref()) {
            settings.insert("execution.state-recovery.path".into(), json!(path));
        }
        // Keep credentials out of config.yaml and the command. The descriptor
        // passes the AM launch buffer to YARN separately from the staged files.
        let credentials = DelegationTokens(
            security
                .delegation_token
                .as_deref()
                .unwrap_or_default()
                .as_bytes()
                .to_vec(),
        );
        let registry = Arc::new(Default::default());
        let descriptor =
            YarnClusterDescriptor::new(options(spec, plan)?, client, Arc::clone(&registry))?
                .with_native_binary_distribution(distribution)
                .with_flink_settings(settings)
                .with_tokens(credentials);
        registry.register_hdfs(security.webhdfs_config(
            setting("yarn.webhdfs.endpoint", "FLINK_YARN_WEBHDFS_ENDPOINT").unwrap_or_default(),
        )?)?;
        let cluster = if application.is_some() {
            descriptor
                .deploy_application_cluster(ApplicationConfiguration::default())
                .await?
        } else {
            descriptor.deploy_session_cluster().await?
        };
        let id = cluster.application_id;
        let report = cluster.get_application_report().await.map_err(|e| {
            RhError::new(
                e.code(),
                format!("submitted {id}, failed to read RM report: {e}"),
            )
        })?;
        if report.state.is_terminal() && report.state != flink_yarn::YarnApplicationState::Finished
        {
            return Err(RhError::new(
                ErrorCode::State,
                format!("YARN {id} ended in {:?}", report.state),
            ));
        }
        // Accepted applications have no tracking URL until AM registration.
        // The RM proxy is stable across attempts and retains the REST prefix.
        let rest_endpoint = report
            .tracking_url
            .filter(|url| RestClusterClient::new(url).is_ok())
            .unwrap_or_else(|| {
                format!(
                    "{}/proxy/{id}",
                    transport.rm_endpoints[0].trim_end_matches('/')
                )
            });
        Ok(DeploymentResult::Deployed {
            cluster_id: id.to_string(),
            rest_endpoint,
        })
    }
}
