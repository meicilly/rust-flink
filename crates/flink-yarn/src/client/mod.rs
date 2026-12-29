//! Async client/RM, ApplicationMaster/RM and NodeManager protocol boundaries.
pub mod default_yarn_node_manager_client_factory;
pub mod default_yarn_resource_manager_client_factory;
pub(crate) mod http;
mod native;
mod tls;
mod wire;

pub use default_yarn_node_manager_client_factory::*;
pub use default_yarn_resource_manager_client_factory::*;
pub use native::*;
pub use tls::YarnTlsConfig;

#[cfg(test)]
pub(crate) mod tests;

use crate::{
    ApplicationId, ApplicationSubmissionContext, ContainerId, ContainerLaunchContext, ResourceSpec,
};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};

pub(crate) fn rpc(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Rpc, message)
}

/// Observable states after application submission.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum YarnApplicationState {
    /// Accepted by the RM, waiting for the AM to register.
    Accepted,
    /// ApplicationMaster registered.
    Running,
    /// Application completed successfully.
    Finished,
    /// Application failed permanently.
    Failed,
    /// Application killed by a client or administrator.
    Killed,
}

impl YarnApplicationState {
    /// Terminal applications can no longer acquire containers.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Finished | Self::Failed | Self::Killed)
    }
}

/// ResourceManager's current view of an application.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApplicationReport {
    /// ID used to retrieve or kill this application.
    pub application_id: ApplicationId,
    /// YARN display name.
    pub name: String,
    /// Scheduler queue.
    pub queue: String,
    /// Current lifecycle state.
    pub state: YarnApplicationState,
    /// Current AM attempt, starting at one.
    pub attempt: u32,
    /// Tracking endpoint published at AM registration.
    pub tracking_url: Option<String>,
    /// Final diagnostics or reason for the last restart.
    pub diagnostics: String,
}

/// Aggregate scheduler resources for a queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueueInfo {
    /// Queue name.
    pub name: String,
    /// Total resources assigned to this queue.
    pub capacity: ResourceSpec,
    /// Remaining capacity after AMs and allocated workers.
    pub available: ResourceSpec,
}

/// Client-to-ResourceManager protocol used by a cluster descriptor.
#[async_trait]
pub trait YarnClient: Send + Sync {
    /// Allocate a fresh ID. This does not yet submit an application.
    async fn create_application(&self) -> Result<ApplicationId>;
    /// Atomically accept a complete application declaration or reject it.
    async fn submit_application(&self, context: ApplicationSubmissionContext) -> Result<()>;
    /// Return a snapshot, including a completed application's final state.
    async fn get_application_report(&self, id: ApplicationId) -> Result<ApplicationReport>;
    /// List applications visible to the current user.
    async fn list_applications(&self) -> Result<Vec<ApplicationReport>>;
    /// Stop an application and relinquish all its resources.
    async fn kill_application(&self, id: ApplicationId) -> Result<()>;
    /// Look up scheduler capacity, failing for unknown queues.
    async fn get_queue_info(&self, queue: &str) -> Result<QueueInfo>;
}

/// A single worker request. The request ID correlates allocations with demand.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContainerRequest {
    /// Unique among outstanding requests in this application attempt.
    pub request_id: u64,
    /// Required worker memory and vcores.
    pub resource: ResourceSpec,
    /// TaskManager placement constraint.
    pub node_label: Option<String>,
}

/// Container granted by the ResourceManager.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Container {
    /// Unique container identity.
    pub id: ContainerId,
    /// Matching request.
    pub request_id: u64,
    /// NodeManager host and port.
    pub node_id: String,
    /// Resource capability granted by the scheduler.
    pub resource: ResourceSpec,
    /// Placement label used for the allocation.
    pub node_label: Option<String>,
}

/// YARN exit categories used by the driver restart policy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ContainerExitStatus {
    /// Normal, successful exit.
    Success,
    /// Container reclaimed by the scheduler.
    Preempted,
    /// YARN virtual or physical memory limit was exceeded.
    OutOfMemory,
    /// Explicitly released by this AM.
    Released,
    /// Other YARN or process failure, preserving its numeric code.
    Failed(i32),
}

impl From<i32> for ContainerExitStatus {
    fn from(code: i32) -> Self {
        match code {
            0 => Self::Success,
            -102 => Self::Preempted,
            -103 | -104 => Self::OutOfMemory,
            -105 => Self::Released,
            other => Self::Failed(other),
        }
    }
}

/// One container completion delivered on a heartbeat.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ContainerStatus {
    /// Container that exited.
    pub container_id: ContainerId,
    /// Classification of the exit.
    pub exit_status: ContainerExitStatus,
    /// Diagnostics from the NodeManager.
    pub diagnostics: String,
}

/// Incremental changes since the previous successful heartbeat.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AllocateResponse {
    /// Newly allocated containers, each matching one request.
    pub allocated_containers: Vec<Container>,
    /// Newly completed containers, delivered once.
    pub completed_containers: Vec<ContainerStatus>,
}

/// ApplicationMaster-to-ResourceManager protocol. Requests persist across
/// heartbeats until granted or explicitly cancelled.
#[async_trait]
pub trait AMRMClient: Send + Sync {
    /// Publish the AM's tracking endpoint and begin scheduling.
    async fn register_application_master(
        &self,
        id: ApplicationId,
        tracking_url: &str,
    ) -> Result<()>;
    /// Finish the application and free all outstanding allocations.
    async fn unregister_application_master(
        &self,
        id: ApplicationId,
        state: YarnApplicationState,
        diagnostics: &str,
    ) -> Result<()>;
    /// Request one TaskManager container.
    async fn request_container(&self, id: ApplicationId, request: ContainerRequest) -> Result<()>;
    /// Withdraw an unfulfilled request.
    async fn cancel_container_request(&self, id: ApplicationId, request_id: u64) -> Result<()>;
    /// Give a granted container back to YARN.
    async fn release_container(&self, id: ContainerId) -> Result<()>;
    /// Heartbeat, fetching new allocations and completed container statuses.
    async fn allocate(&self, id: ApplicationId) -> Result<AllocateResponse>;
}

/// Flink's name for the AM/RM client.
pub use AMRMClient as YarnResourceManagerClient;

/// NodeManager operations are distinct from scheduler allocation.
#[async_trait]
pub trait YarnNodeManagerClient: Send + Sync {
    /// Launch a previously allocated container on its assigned node.
    async fn start_container(
        &self,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()>;
    /// Stop a worker on the NodeManager to which it was allocated.
    async fn stop_container(&self, container_id: ContainerId, node_id: &str) -> Result<()>;
}

/// A dedicated application may deregister on global job termination. A local
/// suspension or failover must not permanently finish the YARN application.
impl TryFrom<flink_runtime_control::JobStatus> for YarnApplicationState {
    type Error = rh_common_error::RhError;

    fn try_from(status: flink_runtime_control::JobStatus) -> Result<Self> {
        use flink_runtime_control::JobStatus;
        match status {
            JobStatus::Finished => Ok(Self::Finished),
            JobStatus::Failed => Ok(Self::Failed),
            JobStatus::Canceled => Ok(Self::Killed),
            _ => Err(crate::state_error(format!(
                "job is not globally terminal: {status:?}"
            ))),
        }
    }
}

#[test]
fn only_global_job_termination_ends_a_dedicated_application() {
    use flink_runtime_control::JobStatus;
    for (job, state) in [
        (JobStatus::Finished, YarnApplicationState::Finished),
        (JobStatus::Failed, YarnApplicationState::Failed),
        (JobStatus::Canceled, YarnApplicationState::Killed),
    ] {
        assert_eq!(YarnApplicationState::try_from(job).unwrap(), state);
    }
    for job in [
        JobStatus::Suspended,
        JobStatus::Restarting,
        JobStatus::Running,
    ] {
        assert!(YarnApplicationState::try_from(job).is_err());
    }
}
