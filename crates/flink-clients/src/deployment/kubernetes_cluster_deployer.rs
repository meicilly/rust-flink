//! Native entrypoint customization at the descriptor's create boundary. This
//! keeps UID assignment, ownership checks and rollback in the descriptor.
use super::{
    invalid, ClusterDeployer, ClusterDeploymentDescriptor, ClusterDeploymentPlan, DeploymentResult,
    KubernetesSessionDeploymentSpec, RestServiceExposedType,
};
use crate::JobGraphPackage;
use flink_kubernetes::{
    ApplicationConfiguration, ClusterSpecification, ConfigMap, Deployment, EnvVar, FlinkKubeClient,
    FlinkKubeClientFactory, KubernetesClusterDescriptor, KubernetesConfigOptions, Labels, Pod,
    Service, ServiceExposedType, VolumeMount, FLINK_CONFIG_FILE, REST_PORT,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, env, path::PathBuf, sync::Arc};

const NATIVE_ENTRYPOINT: &str = "/opt/flink/bin/flink-container";
const GRAPH_KEY: &str = "jobgraph.json";
const GRAPH_PATH: &str = "/opt/flink/conf/jobgraph.json";

#[derive(Clone, Default)]
pub struct KubernetesClusterDeployer {
    client: Option<Arc<dyn FlinkKubeClient>>,
}

impl KubernetesClusterDeployer {
    pub fn with_client(client: Arc<dyn FlinkKubeClient>) -> Self {
        Self {
            client: Some(client),
        }
    }

    fn client(&self, spec: &KubernetesSessionDeploymentSpec) -> Result<Arc<dyn FlinkKubeClient>> {
        if let Some(client) = &self.client {
            return Ok(client.clone());
        }
        let path = spec
            .kubeconfig
            .clone()
            .or_else(|| env::var_os("KUBECONFIG").map(PathBuf::from))
            .or_else(|| {
                if env::var_os("KUBERNETES_SERVICE_HOST").is_some() {
                    return None;
                }
                env::var_os("HOME")
                    .map(|home| PathBuf::from(home).join(".kube/config"))
                    .filter(|path| path.is_file())
            });
        let client = match path {
            Some(path) => FlinkKubeClientFactory::from_kubeconfig(path)?,
            None => FlinkKubeClientFactory::in_cluster()?,
        };
        Ok(Arc::new(client))
    }

    fn deploy_blocking(
        &self,
        plan: &ClusterDeploymentPlan,
        package: Option<&JobGraphPackage>,
    ) -> Result<DeploymentResult> {
        let (spec, application) = match &plan.descriptor {
            ClusterDeploymentDescriptor::KubernetesSession(spec) => (spec, None),
            ClusterDeploymentDescriptor::KubernetesApplication(spec) => {
                (&spec.cluster, Some(&spec.application))
            }
            _ => return Err(invalid("expected a Kubernetes deployment target")),
        };
        let resources = &spec.resources;
        let graph = application
            .map(|app| {
                app.load_graph(resources, package).and_then(|bytes| {
                    String::from_utf8(bytes).map_err(|_| invalid("invalid JobGraph encoding"))
                })
            })
            .transpose()?;
        if graph.as_ref().is_some_and(|g| g.len() >= 1024 * 1024) {
            return Err(invalid(
                "JobGraph exceeds the Kubernetes ConfigMap size limit",
            ));
        }
        let mut options = KubernetesConfigOptions::from_map(&plan.configuration)?;
        options.cluster_id.clone_from(&spec.cluster_id);
        options.namespace.clone_from(&spec.namespace);
        options.container_image.clone_from(&spec.image);
        options.service_account.clone_from(&spec.service_account);
        options.rest_service_exposed_type = match spec.rest_service_exposed_type {
            RestServiceExposedType::ClusterIP => ServiceExposedType::ClusterIP,
            RestServiceExposedType::HeadlessClusterIP => ServiceExposedType::HeadlessClusterIP,
            RestServiceExposedType::LoadBalancer => ServiceExposedType::LoadBalancer,
            RestServiceExposedType::NodePort => ServiceExposedType::NodePort,
        };
        if !plan
            .configuration
            .contains_key(KubernetesConfigOptions::TASKMANAGER_CPU)
        {
            options.taskmanager_cpu = resources.taskmanager_slots.into();
        }
        let sizes = ClusterSpecification {
            jobmanager_memory_mb: Some(resources.jobmanager_memory_mb),
            taskmanager_memory_mb: Some(resources.taskmanager_memory_mb),
            taskmanager_slots: Some(resources.taskmanager_slots),
        };
        let mut args = vec![
            "--mode".into(),
            if application.is_some() {
                "application"
            } else {
                "session"
            }
            .into(),
            "--rest-addr".into(),
            format!("0.0.0.0:{REST_PORT}"),
        ];
        if let Some(app) = application {
            // A Deployment restarts exited containers. Keep the completed
            // application available for inspection instead of re-running it.
            args.extend([
                "--job-graph".into(),
                GRAPH_PATH.into(),
                "--shutdown-on-job-finish=false".into(),
            ]);
            if let Some(path) = &app.from_savepoint {
                args.extend(["--from-savepoint".into(), path.clone()]);
            }
        } else {
            args.extend([
                "--task-slots".into(),
                resources.taskmanager_slots.to_string(),
            ]);
        }
        let mut configuration: BTreeMap<_, _> = plan
            .staged_settings()
            .filter(|(k, _)| k.as_str() != "kubernetes.config.file")
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if let Some(p) = resources.parallelism {
            configuration.insert("parallelism.default".into(), p.to_string());
        }
        if let Some(path) = application.and_then(|a| a.from_savepoint.as_ref()) {
            configuration.insert("execution.state-recovery.path".into(), path.clone());
        }
        // The native container reads argv, while other Flink components read
        // config.yaml. Keep the descriptor's bootstrap arguments authoritative.
        args.extend(
            configuration
                .iter()
                .filter(|(k, _)| {
                    !matches!(
                        k.as_str(),
                        "execution.mode"
                            | "rest.bind-address"
                            | "rest.port"
                            | "application.shutdown-on-job-finish"
                    )
                })
                .map(|(k, v)| format!("-D{k}={v}")),
        );
        let adapter = NativeManifests {
            api: self.client(spec)?,
            args: args.clone(),
            graph,
            configuration,
        };
        let descriptor = KubernetesClusterDescriptor::new(options, Arc::new(adapter));
        let info = if application.is_some() {
            descriptor.deploy_application_cluster(
                sizes,
                ApplicationConfiguration {
                    main_class: NATIVE_ENTRYPOINT.into(),
                    args,
                },
            )?
        } else {
            descriptor.deploy_session_cluster(sizes)?
        };
        Ok(DeploymentResult::Deployed {
            cluster_id: info.cluster_id,
            rest_endpoint: info.web_interface_url,
        })
    }
    async fn submit(
        &self,
        plan: &ClusterDeploymentPlan,
        package: Option<JobGraphPackage>,
    ) -> Result<DeploymentResult> {
        plan.validate()?;
        let (deployer, plan) = (self.clone(), plan.clone());
        tokio::task::spawn_blocking(move || deployer.deploy_blocking(&plan, package.as_ref()))
            .await
            .map_err(|e| {
                RhError::new(
                    ErrorCode::Internal,
                    format!("Kubernetes deployment task: {e}"),
                )
            })?
    }
}

impl ClusterDeployer for KubernetesClusterDeployer {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        self.submit(plan, None).await
    }

    async fn deploy_application(
        &self,
        plan: &ClusterDeploymentPlan,
        package: &JobGraphPackage,
    ) -> Result<DeploymentResult> {
        self.submit(plan, Some(package.clone())).await
    }
}

struct NativeManifests {
    api: Arc<dyn FlinkKubeClient>,
    args: Vec<String>,
    graph: Option<String>,
    configuration: BTreeMap<String, String>,
}

impl FlinkKubeClient for NativeManifests {
    fn create_deployment(&self, mut deployment: Deployment) -> Result<Deployment> {
        let container = deployment
            .spec
            .template
            .spec
            .containers
            .first_mut()
            .ok_or_else(|| invalid("missing JobManager container"))?;
        container.command = vec![NATIVE_ENTRYPOINT.into()];
        container.args.clone_from(&self.args);
        // flink-container treats FLINK_CONF_DIR as a directory of TOML files.
        // The descriptor mounts YAML and we supply bootstrap settings via argv.
        container.env.retain(|v| v.name != "FLINK_CONF_DIR");
        if self.graph.is_some() {
            let volume = container
                .volume_mounts
                .iter()
                .find(|m| m.sub_path == FLINK_CONFIG_FILE)
                .ok_or_else(|| invalid("missing Flink configuration volume"))?;
            container.volume_mounts.push(VolumeMount {
                name: volume.name.clone(),
                mount_path: GRAPH_PATH.into(),
                sub_path: GRAPH_KEY.into(),
                read_only: true,
            });
            container.env.push(EnvVar {
                name: "FLINK_JOB_GRAPH_FILE".into(),
                value: GRAPH_PATH.into(),
            });
        }
        self.api.create_deployment(deployment)
    }

    fn create_config_map(&self, mut map: ConfigMap) -> Result<ConfigMap> {
        let config = map
            .spec
            .data
            .get_mut(FLINK_CONFIG_FILE)
            .ok_or_else(|| invalid("missing Flink configuration"))?;
        for (key, value) in &self.configuration {
            if config
                .lines()
                .any(|line| line.split_once(':').is_some_and(|(k, _)| k == key))
            {
                continue;
            }
            let key = if key
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
            {
                key.clone()
            } else {
                serde_json::json!(key).to_string()
            };
            config.push_str(&format!("{key}: {}\n", serde_json::json!(value)));
        }
        if let Some(graph) = &self.graph {
            config.push_str(&format!("application.job-graph-file: {GRAPH_PATH}\n"));
            map.spec.data.insert(GRAPH_KEY.into(), graph.clone());
        }
        if map.spec.data.values().map(String::len).sum::<usize>() > 1024 * 1024 {
            return Err(invalid(
                "JobGraph and configuration exceed the ConfigMap size limit",
            ));
        }
        self.api.create_config_map(map)
    }

    fn get_deployment(&self, ns: &str, name: &str) -> Result<Option<Deployment>> {
        self.api.get_deployment(ns, name)
    }
    fn delete_deployment(&self, ns: &str, name: &str) -> Result<()> {
        self.api.delete_deployment(ns, name)
    }
    fn create_service(&self, service: Service) -> Result<Service> {
        self.api.create_service(service)
    }
    fn get_service(&self, ns: &str, name: &str) -> Result<Option<Service>> {
        self.api.get_service(ns, name)
    }
    fn list_services(&self, ns: &str) -> Result<Vec<Service>> {
        self.api.list_services(ns)
    }
    fn delete_service(&self, ns: &str, name: &str) -> Result<()> {
        self.api.delete_service(ns, name)
    }
    fn create_pod(&self, pod: Pod) -> Result<Pod> {
        self.api.create_pod(pod)
    }
    fn get_pod(&self, ns: &str, name: &str) -> Result<Option<Pod>> {
        self.api.get_pod(ns, name)
    }
    fn list_pods(&self, ns: &str, labels: &Labels) -> Result<Vec<Pod>> {
        self.api.list_pods(ns, labels)
    }
    fn delete_pod(&self, ns: &str, name: &str) -> Result<()> {
        self.api.delete_pod(ns, name)
    }
    fn get_config_map(&self, ns: &str, name: &str) -> Result<Option<ConfigMap>> {
        self.api.get_config_map(ns, name)
    }
    fn list_config_maps(&self, ns: &str, labels: &Labels) -> Result<Vec<ConfigMap>> {
        self.api.list_config_maps(ns, labels)
    }
    fn update_config_map(&self, map: ConfigMap) -> Result<ConfigMap> {
        self.api.update_config_map(map)
    }
    fn delete_config_map(&self, ns: &str, name: &str) -> Result<()> {
        self.api.delete_config_map(ns, name)
    }
}
