//! Provider-neutral deployment contract. The tagged descriptor determines
//! both the provider and whether a staged application is required.
pub mod cluster_deployment_descriptor;
pub mod deployment_target;
pub mod kubernetes_cluster_deployer;
pub mod yarn_cluster_deployer;

pub use cluster_deployment_descriptor::*;
pub use deployment_target::DeploymentTarget;
pub use kubernetes_cluster_deployer::KubernetesClusterDeployer;
pub use yarn_cluster_deployer::YarnClusterDeployer;

use crate::JobGraphPackage;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{Deserialize, Serialize};
use std::future::Future;

pub(crate) fn invalid(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

pub(crate) fn is_sensitive(key: &str) -> bool {
    let key = key.to_ascii_lowercase();
    ["token", "password", "secret", "keytab", "credential"]
        .iter()
        .any(|part| key.contains(part))
}

impl ClusterDeploymentPlan {
    // A session AM rejects application restore settings at bootstrap. They
    // belong to the individual REST submission, even on a newly created AM.
    fn staged_settings(&self) -> impl Iterator<Item = (&String, &String)> {
        self.configuration.iter().filter(|(key, _)| {
            !is_sensitive(key)
                && !key.starts_with("client.")
                && !matches!(
                    key.as_str(),
                    "application.job-graph-file" | "application.job-graph-json"
                )
                && (self.target().is_application() || !key.starts_with("execution.state-recovery."))
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum DeploymentResult {
    Validated,
    Deployed {
        cluster_id: String,
        rest_endpoint: String,
    },
}

/// Implement with an async method. The CLI performs option resolution before
/// dispatch, so providers need no dependency on the argument parser.
pub trait ClusterDeployer: Send + Sync {
    fn deploy(
        &self,
        plan: &ClusterDeploymentPlan,
    ) -> impl Future<Output = Result<DeploymentResult>> + Send;

    /// Stage the exact preflighted application document. Existing providers
    /// can still resolve the source and settings from the plan in `deploy`.
    /// Session deployments receive their graph later, over REST.
    fn deploy_application(
        &self,
        plan: &ClusterDeploymentPlan,
        _package: &JobGraphPackage,
    ) -> impl Future<Output = Result<DeploymentResult>> + Send {
        self.deploy(plan)
    }
}

#[derive(Debug, Default, Clone, Copy)]
pub struct DryRunClusterDeployer;

impl ClusterDeployer for DryRunClusterDeployer {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        plan.validate()?;
        Ok(DeploymentResult::Validated)
    }
}

/// Default CLI routing. Each backend opens connections only for its own targets.
#[derive(Clone, Default)]
pub struct RealClusterDeployer {
    pub yarn: YarnClusterDeployer,
    pub kubernetes: KubernetesClusterDeployer,
}

impl ClusterDeployer for RealClusterDeployer {
    async fn deploy(&self, plan: &ClusterDeploymentPlan) -> Result<DeploymentResult> {
        if plan.target().is_yarn() {
            self.yarn.deploy(plan).await
        } else {
            self.kubernetes.deploy(plan).await
        }
    }

    async fn deploy_application(
        &self,
        plan: &ClusterDeploymentPlan,
        package: &JobGraphPackage,
    ) -> Result<DeploymentResult> {
        if plan.target().is_yarn() {
            self.yarn.deploy_application(plan, package).await
        } else {
            self.kubernetes.deploy_application(plan, package).await
        }
    }
}

impl ApplicationConfiguration {
    fn load_graph(
        &self,
        resources: &ClusterResources,
        package: Option<&JobGraphPackage>,
    ) -> Result<Vec<u8>> {
        if let Some(package) = package {
            return serde_json::to_vec(package.job_graph())
                .map_err(|e| RhError::new(ErrorCode::Serialization, e.to_string()));
        }
        crate::cli::job_graph::load_artifact(
            &self.job_graph,
            self.from_savepoint.clone(),
            resources.parallelism,
        )
    }
}
