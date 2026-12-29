//! Session and application cluster lifecycle.

use crate::{
    config::validate_cluster_id, manifest::*, state_error, ConfigMap, Deployment, KubernetesClient,
    KubernetesConfigOptions, Service,
};
use rh_common_error::Result;
use std::sync::Arc;

/// Per-deployment overrides. Unspecified sizes and slot counts come from the configuration.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ClusterSpecification {
    pub jobmanager_memory_mb: Option<u32>,
    pub taskmanager_memory_mb: Option<u32>,
    pub taskmanager_slots: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClusterClientInfo {
    pub cluster_id: String,
    /// In-cluster DNS endpoint, available before external ingress is allocated.
    pub web_interface_url: String,
    pub rest_port: u16,
    pub jm_deployment: Deployment,
    /// Internal Service followed by the REST Service.
    pub services: Vec<Service>,
    pub configmap: ConfigMap,
}

pub struct KubernetesClusterDescriptor {
    options: KubernetesConfigOptions,
    client: Arc<dyn KubernetesClient>,
}

impl KubernetesClusterDescriptor {
    pub fn new(options: KubernetesConfigOptions, client: Arc<dyn KubernetesClient>) -> Self {
        Self { options, client }
    }

    pub fn deploy_session_cluster(&self, spec: ClusterSpecification) -> Result<ClusterClientInfo> {
        self.deploy(spec, None)
    }

    pub fn deploy_application_cluster(
        &self,
        spec: ClusterSpecification,
        app: ApplicationConfiguration,
    ) -> Result<ClusterClientInfo> {
        self.deploy(spec, Some(&app))
    }

    fn deploy(
        &self,
        spec: ClusterSpecification,
        app: Option<&ApplicationConfiguration>,
    ) -> Result<ClusterClientInfo> {
        let mut options = self.options.clone();
        if let Some(memory) = spec.jobmanager_memory_mb {
            options.jobmanager_memory_mb = memory;
        }
        if let Some(memory) = spec.taskmanager_memory_mb {
            options.taskmanager_memory_mb = memory;
        }
        if let Some(slots) = spec.taskmanager_slots {
            options.taskmanager_slots = slots;
        }
        let JobManagerManifest {
            deployment,
            internal_service,
            rest_service,
            mut config_map,
        } = build_jobmanager_manifest(&options, app)?;
        let jm = self.client.create_deployment(deployment)?;
        let mut created_services = Vec::new();
        let mut created_map = None;
        let result = (|| {
            let owner = jm.owner_reference()?;
            for mut service in [internal_service, rest_service] {
                service.metadata.owner_references.push(owner.clone());
                created_services.push(self.client.create_service(service)?.metadata.name);
            }
            config_map.metadata.owner_references.push(owner);
            created_map = Some(self.client.create_config_map(config_map)?.metadata.name);
            self.retrieve(&options.cluster_id)
        })();
        if result.is_err() {
            // A conflicting name may belong to another deployment. Undo only
            // successful creates, retaining the original deployment error.
            let ns = &options.namespace;
            if let Some(name) = created_map {
                let _ = self.client.delete_config_map(ns, &name);
            }
            for name in created_services {
                let _ = self.client.delete_service(ns, &name);
            }
            let _ = self.client.delete_deployment(ns, &options.cluster_id);
        }
        result
    }

    pub fn retrieve(&self, cluster_id: &str) -> Result<ClusterClientInfo> {
        validate_cluster_id(cluster_id)?;
        let ns = &self.options.namespace;
        let jm = jobmanager(self.client.as_ref(), ns, cluster_id)?;
        let owner = jm.owner_reference()?;
        let mut services = Vec::new();
        for name in [cluster_id.to_owned(), format!("{cluster_id}-rest")] {
            let service = self
                .client
                .get_service(ns, &name)?
                .filter(|service| service.metadata.owned_by(&owner))
                .ok_or_else(|| {
                    state_error(format!("missing Service {ns}/{name} for JobManager"))
                })?;
            services.push(service);
        }
        let rest = &services[1];
        let rest_port = rest
            .spec
            .ports
            .iter()
            .find(|port| port.name == "rest")
            .ok_or_else(|| state_error("REST Service has no REST port"))?
            .port;
        let configmap = self
            .client
            .get_config_map(ns, &flink_config_name(cluster_id))?
            .filter(|map| map.metadata.owned_by(&owner))
            .ok_or_else(|| state_error(format!("missing Flink configuration for {cluster_id}")))?;
        Ok(ClusterClientInfo {
            cluster_id: cluster_id.to_owned(),
            web_interface_url: format!("http://{}.{ns}:{rest_port}", rest.metadata.name),
            rest_port,
            jm_deployment: jm,
            services,
            configmap,
        })
    }

    /// Also collect orphaned resources, including HA maps that survive JM failover.
    pub fn kill_cluster(&self, cluster_id: &str) -> Result<()> {
        validate_cluster_id(cluster_id)?;
        let ns = &self.options.namespace;
        let labels = cluster_selector(cluster_id);
        if let Some(jm) = self.client.get_deployment(ns, cluster_id)? {
            if !jm.metadata.matches(&selector(cluster_id, JOBMANAGER)) {
                return Err(state_error("refusing to delete a foreign Deployment"));
            }
            self.client.delete_deployment(ns, cluster_id)?;
        }
        for pod in self
            .client
            .list_pods(ns, &selector(cluster_id, TASKMANAGER))?
        {
            self.client.delete_pod(ns, &pod.metadata.name)?;
        }
        for service in self.client.list_services(ns)? {
            if service.metadata.matches(&labels) {
                self.client.delete_service(ns, &service.metadata.name)?;
            }
        }
        for map in self.client.list_config_maps(ns, &labels)? {
            self.client.delete_config_map(ns, &map.metadata.name)?;
        }
        Ok(())
    }
}

pub(crate) fn jobmanager(client: &dyn KubernetesClient, ns: &str, id: &str) -> Result<Deployment> {
    client
        .get_deployment(ns, id)?
        .filter(|jm| jm.metadata.matches(&selector(id, JOBMANAGER)))
        .ok_or_else(|| state_error(format!("JobManager Deployment {ns}/{id} not found")))
}
