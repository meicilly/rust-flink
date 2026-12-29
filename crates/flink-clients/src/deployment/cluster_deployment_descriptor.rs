use super::{invalid, DeploymentTarget};
use crate::RestClusterClient;
use flink_core::KeyGroupRangeAssignment;
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::PathBuf};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterResources {
    pub jobmanager_memory_mb: u32,
    pub taskmanager_memory_mb: u32,
    pub taskmanager_slots: u32,
    pub parallelism: Option<u32>,
}

impl ClusterResources {
    pub fn validate(&self) -> Result<()> {
        for (key, value) in [
            ("--jobmanager-memory", self.jobmanager_memory_mb),
            ("--taskmanager-memory", self.taskmanager_memory_mb),
            ("--taskmanager-slots", self.taskmanager_slots),
        ] {
            if value == 0 || value > i32::MAX as u32 {
                return Err(invalid(format!("{key} must be a positive 32-bit integer")));
            }
        }
        if let Some(p) = self.parallelism {
            KeyGroupRangeAssignment::check_parallelism_preconditions(p as i32)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct YarnSessionDeploymentSpec {
    pub queue: String,
    pub application_name: String,
    pub staging_dir: Option<String>,
    pub rm_endpoint: Option<String>,
    #[serde(flatten)]
    pub resources: ClusterResources,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct YarnApplicationDeploymentSpec {
    #[serde(flatten)]
    pub cluster: YarnSessionDeploymentSpec,
    #[serde(flatten)]
    pub application: ApplicationConfiguration,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RestServiceExposedType {
    ClusterIP,
    NodePort,
    LoadBalancer,
    HeadlessClusterIP,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KubernetesSessionDeploymentSpec {
    pub cluster_id: String,
    pub namespace: String,
    pub image: String,
    pub service_account: String,
    pub kubeconfig: Option<PathBuf>,
    pub rest_service_exposed_type: RestServiceExposedType,
    #[serde(flatten)]
    pub resources: ClusterResources,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct KubernetesApplicationDeploymentSpec {
    #[serde(flatten)]
    pub cluster: KubernetesSessionDeploymentSpec,
    #[serde(flatten)]
    pub application: ApplicationConfiguration,
}

/// Paths are staged by the provider and may refer to remote filesystems.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ApplicationConfiguration {
    pub job_graph: String,
    pub from_savepoint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "target", content = "spec", rename_all = "kebab-case")]
pub enum ClusterDeploymentDescriptor {
    YarnSession(YarnSessionDeploymentSpec),
    YarnApplication(YarnApplicationDeploymentSpec),
    KubernetesSession(KubernetesSessionDeploymentSpec),
    KubernetesApplication(KubernetesApplicationDeploymentSpec),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterDeploymentPlan {
    #[serde(flatten)]
    pub descriptor: ClusterDeploymentDescriptor,
    pub configuration: BTreeMap<String, String>,
    pub detached: bool,
    pub rest_endpoint: Option<String>,
}

fn text(key: &str, value: &str) -> Result<()> {
    if value.trim().is_empty() || value.contains(char::is_control) {
        return Err(invalid(format!("invalid value for {key}")));
    }
    Ok(())
}

impl ApplicationConfiguration {
    pub fn validate(&self) -> Result<()> {
        text("--job-graph", &self.job_graph)?;
        if let Some(path) = &self.from_savepoint {
            text("--from-savepoint", path)?;
        }
        Ok(())
    }
}

impl YarnSessionDeploymentSpec {
    pub fn validate(&self) -> Result<()> {
        self.resources.validate()?;
        text("--application-name", &self.application_name)?;
        text("--queue", &self.queue)?;
        if self.queue.contains(char::is_whitespace) {
            return Err(invalid("invalid --queue"));
        }
        if let Some(dir) = &self.staging_dir {
            text("--staging-dir", dir)?;
        }
        if let Some(endpoint) = &self.rm_endpoint {
            // The descriptor can also carry an HTTPS RM address for a provider.
            let authority = endpoint
                .strip_prefix("https://")
                .map(|s| format!("http://{s}"));
            RestClusterClient::new(authority.as_deref().unwrap_or(endpoint))
                .map_err(|_| invalid("invalid --rm-endpoint"))?;
        }
        Ok(())
    }
}

impl YarnApplicationDeploymentSpec {
    pub fn validate(&self) -> Result<()> {
        self.cluster.validate()?;
        self.application.validate()
    }
}

fn dns_label(s: &str) -> bool {
    (1..=63).contains(&s.len())
        && !s.starts_with('-')
        && !s.ends_with('-')
        && s.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

impl KubernetesSessionDeploymentSpec {
    pub fn validate(&self) -> Result<()> {
        self.resources.validate()?;
        if !dns_label(&self.cluster_id)
            || self.cluster_id.len() > 45
            || !self.cluster_id.as_bytes()[0].is_ascii_lowercase()
        {
            return Err(invalid("invalid --cluster-id (expected a DNS label starting with a letter, at most 45 characters)"));
        }
        if !dns_label(&self.namespace) {
            return Err(invalid("invalid --namespace (expected a DNS label)"));
        }
        if self.service_account.len() > 253 || !self.service_account.split('.').all(dns_label) {
            return Err(invalid("invalid --service-account"));
        }
        text("--image", &self.image)?;
        if self.image.contains(char::is_whitespace) {
            return Err(invalid("invalid --image"));
        }
        if let Some(path) = &self.kubeconfig {
            text("--kubeconfig", &path.to_string_lossy())?;
        }
        Ok(())
    }
}

impl KubernetesApplicationDeploymentSpec {
    pub fn validate(&self) -> Result<()> {
        self.cluster.validate()?;
        self.application.validate()
    }
}

impl ClusterDeploymentDescriptor {
    pub fn target(&self) -> DeploymentTarget {
        match self {
            Self::YarnSession(_) => DeploymentTarget::YarnSession,
            Self::YarnApplication(_) => DeploymentTarget::YarnApplication,
            Self::KubernetesSession(_) => DeploymentTarget::KubernetesSession,
            Self::KubernetesApplication(_) => DeploymentTarget::KubernetesApplication,
        }
    }

    pub fn validate(&self) -> Result<()> {
        match self {
            Self::YarnSession(s) => s.validate(),
            Self::YarnApplication(s) => s.validate(),
            Self::KubernetesSession(s) => s.validate(),
            Self::KubernetesApplication(s) => s.validate(),
        }
    }
}

impl ClusterDeploymentPlan {
    pub fn target(&self) -> DeploymentTarget {
        self.descriptor.target()
    }

    pub fn validate(&self) -> Result<()> {
        self.descriptor.validate()?;
        if let Some(endpoint) = &self.rest_endpoint {
            RestClusterClient::new(endpoint).map_err(|_| invalid("invalid --rest-endpoint"))?;
        }
        for (key, value) in &self.configuration {
            text("configuration key", key)?;
            text(key, value)?;
            if key.contains(char::is_whitespace) || key.contains('=') {
                return Err(invalid(format!("invalid configuration key '{key}'")));
            }
            if key == "execution.target" && value != self.target().as_str() {
                return Err(invalid(
                    "execution.target conflicts with the deployment command",
                ));
            }
        }
        Ok(())
    }
}
