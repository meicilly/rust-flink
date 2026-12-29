use crate::{
    AcknowledgeCheckpoint, CompletedCheckpoint, DispatcherId, ExecutionState, JobGraph,
    JobMasterId, JobStatus, ResourceManagerId, StopMode, TaskDeploymentDescriptor,
};
use async_trait::async_trait;
use flink_core::{AllocationID, ExecutionAttemptID, JobID, ResourceID, ResultPartitionID};
use flink_network::{CheckpointBarrier, ShuffleDescriptor};
use flink_rpc::{FencedRpcGateway, RpcGateway};
use rh_common_error::{Result, RhError};
use std::{sync::Arc, time::Duration};

#[async_trait]
pub trait JobMasterGateway: FencedRpcGateway<Token = JobMasterId> {
    async fn cancel(&self, timeout: Duration) -> Result<()>;
    async fn update_task_execution_state(
        &self,
        attempt: ExecutionAttemptID,
        state: ExecutionState,
    ) -> Result<()>;
    async fn request_partition_state(&self, partition: ResultPartitionID)
        -> Result<ExecutionState>;
    async fn request_job_status(&self, timeout: Duration) -> Result<JobStatus>;
    async fn trigger_checkpoint(&self, timeout: Duration) -> Result<Arc<CompletedCheckpoint>>;
    fn acknowledge_checkpoint(&self, message: AcknowledgeCheckpoint) -> Result<()>;
    fn decline_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        cause: RhError,
    ) -> Result<()>;
}

#[async_trait]
pub trait ResourceManagerGateway: FencedRpcGateway<Token = ResourceManagerId> {
    async fn register_job_master(
        &self,
        token: JobMasterId,
        resource: ResourceID,
        address: &str,
        job: JobID,
        timeout: Duration,
    ) -> Result<()>;
    async fn register_task_executor(
        &self,
        resource: ResourceID,
        address: &str,
        timeout: Duration,
    ) -> Result<()>;
    async fn declare_required_resources(
        &self,
        token: JobMasterId,
        job: JobID,
        slots: u32,
        timeout: Duration,
    ) -> Result<()>;
    fn notify_slot_available(&self, resource: ResourceID, slot: u32, allocation: AllocationID);
}

/// TaskExecutor is an unfenced gateway. Slot and task requests carry the
/// sending ResourceManager or JobMaster token explicitly.
#[async_trait]
pub trait TaskExecutorGateway: RpcGateway {
    async fn request_slot(
        &self,
        slot: u32,
        job: JobID,
        allocation: AllocationID,
        token: ResourceManagerId,
        timeout: Duration,
    ) -> Result<()>;
    async fn submit_task(
        &self,
        task: TaskDeploymentDescriptor,
        token: JobMasterId,
        timeout: Duration,
    ) -> Result<()>;
    async fn cancel_task(&self, attempt: ExecutionAttemptID, timeout: Duration) -> Result<()>;
    async fn update_partitions(
        &self,
        attempt: ExecutionAttemptID,
        partitions: Vec<ShuffleDescriptor>,
    ) -> Result<()>;
    async fn trigger_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
    ) -> Result<()>;
    /// Promote an in-progress alignment on the task mailbox. Executors that
    /// schedule the timer locally can ignore this idempotent notification.
    async fn aligned_checkpoint_timeout(
        &self,
        _attempt: ExecutionAttemptID,
        _id: u64,
    ) -> Result<()> {
        Ok(())
    }
    /// A source holds its position until the savepoint is aborted or stopped.
    async fn trigger_synchronous_savepoint(
        &self,
        attempt: ExecutionAttemptID,
        barrier: CheckpointBarrier,
        _mode: StopMode,
    ) -> Result<()> {
        self.trigger_checkpoint(attempt, barrier).await
    }
    /// Called only after the savepoint is durable and all commits have returned.
    async fn stop_task(
        &self,
        attempt: ExecutionAttemptID,
        _id: u64,
        _mode: StopMode,
        timeout: Duration,
    ) -> Result<()> {
        self.cancel_task(attempt, timeout).await
    }
    async fn confirm_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        timestamp: i64,
        last_subsumed: Option<u64>,
    ) -> Result<()>;
    async fn abort_checkpoint(
        &self,
        attempt: ExecutionAttemptID,
        id: u64,
        latest_completed: Option<u64>,
        timestamp: i64,
    ) -> Result<()>;
}

#[async_trait]
pub trait DispatcherGateway: FencedRpcGateway<Token = DispatcherId> {
    async fn submit_job(&self, graph: JobGraph, timeout: Duration) -> Result<()>;
    async fn list_jobs(&self, timeout: Duration) -> Result<Vec<JobID>>;
    async fn cancel_job(&self, job: JobID, timeout: Duration) -> Result<()>;
    async fn trigger_checkpoint(&self, job: JobID, timeout: Duration) -> Result<u64>;
    async fn blob_server_port(&self, timeout: Duration) -> Result<u16>;
}
