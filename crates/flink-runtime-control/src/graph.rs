use crate::CheckpointCoordinator;
use flink_core::{
    AllocationID, ExecutionAttemptID, ExecutionGraphID, ExecutionVertexID, IntermediateDataSetID,
    IntermediateResultPartitionID, JobID, JobVertexID, OperatorID,
};
use flink_network::{
    InputGateDeploymentDescriptor, PermanentBlobKey, ResultPartitionType, ShuffleDescriptor,
};
use flink_state::TaskStateSnapshot;
use rh_common_error::{Result, RhError};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DistributionPattern {
    AllToAll,
    Pointwise,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobEdge {
    pub source: IntermediateDataSetID,
    pub target: JobVertexID,
    pub distribution_pattern: DistributionPattern,
    pub is_broadcast: bool,
    pub is_forward: bool,
    pub type_number: u32,
    /// Select this side output of the producer, or its main output if absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_tag: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(remote = "ResultPartitionType")]
enum PartitionType {
    Pipelined,
    PipelinedBounded,
    Blocking,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IntermediateDataSet {
    pub id: IntermediateDataSetID,
    pub producer: JobVertexID,
    #[serde(with = "PartitionType")]
    pub result_type: ResultPartitionType,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobVertex {
    pub id: JobVertexID,
    pub name: String,
    pub operator_ids: Vec<OperatorID>,
    /// Operator parameters and execution mode, including the JAR bridge's `m16.*` entries.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub metadata: BTreeMap<String, String>,
    pub parallelism: u32,
    pub max_parallelism: Option<u32>,
    pub inputs: Vec<JobEdge>,
    pub results: Vec<IntermediateDataSet>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobGraph {
    pub job_id: JobID,
    pub job_name: String,
    /// Preserve insertion order, as in the Java LinkedHashMap.
    pub vertices: Vec<JobVertex>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ExecutionState {
    Created,
    Scheduled,
    Deploying,
    Running,
    Finished,
    Canceling,
    Canceled,
    Failed,
    Reconciling,
    Initializing,
}

impl ExecutionState {
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Finished | Self::Canceled | Self::Failed)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum JobStatus {
    Initializing,
    Created,
    Running,
    Failing,
    Failed,
    Cancelling,
    Canceled,
    Finished,
    Restarting,
    Suspended,
    Reconciling,
}

impl JobStatus {
    pub fn is_globally_terminal(self) -> bool {
        matches!(self, Self::Finished | Self::Failed | Self::Canceled)
    }
    pub fn is_terminal(self) -> bool {
        self.is_globally_terminal() || self == Self::Suspended
    }
}

pub struct SchedulingExecutionVertex {
    pub id: ExecutionVertexID,
    pub state: ExecutionState,
    pub consumed: Vec<IntermediateResultPartitionID>,
    pub produced: Vec<IntermediateResultPartitionID>,
}

pub struct SchedulingResultPartition {
    pub id: IntermediateResultPartitionID,
    pub partition_type: ResultPartitionType,
    pub producer: ExecutionVertexID,
    pub consumers: Vec<ExecutionVertexID>,
}

pub trait SchedulingTopology: Send + Sync {
    fn vertices(&self) -> &[SchedulingExecutionVertex];
    fn vertex(&self, id: ExecutionVertexID) -> Option<&SchedulingExecutionVertex>;
    fn result_partition(
        &self,
        id: IntermediateResultPartitionID,
    ) -> Option<&SchedulingResultPartition>;
    fn pipelined_region_of(&self, id: ExecutionVertexID) -> Option<&HashSet<ExecutionVertexID>>;
}

pub trait ExecutionGraph: Send + Sync {
    fn job_id(&self) -> JobID;
    fn execution_graph_id(&self) -> ExecutionGraphID;
    fn scheduling_topology(&self) -> &dyn SchedulingTopology;
    fn checkpoint_coordinator(&self) -> Option<&dyn CheckpointCoordinator>;
    fn status(&self) -> JobStatus;
    fn attach_job_graph(&mut self, topologically_sorted: &[JobVertex]) -> Result<()>;
    fn transition_to_running(&mut self) -> Result<()>;
    fn update_state(&mut self, attempt: ExecutionAttemptID, state: ExecutionState) -> Result<bool>;
    fn cancel(&mut self);
    fn suspend(&mut self, cause: RhError);
    fn fail_job(&mut self, cause: RhError, timestamp: i64);
}

#[derive(Debug, Clone)]
pub enum MaybeOffloaded {
    Inline(Vec<u8>),
    Offloaded(PermanentBlobKey),
}

#[derive(Debug, Clone)]
pub struct JobManagerTaskRestore {
    pub restore_checkpoint_id: u64,
    pub task_state_snapshot: TaskStateSnapshot,
}

#[derive(Debug, Clone)]
pub struct TaskDeploymentDescriptor {
    pub job_id: JobID,
    pub serialized_job_information: MaybeOffloaded,
    pub serialized_task_information: MaybeOffloaded,
    pub execution_id: ExecutionAttemptID,
    pub allocation_id: AllocationID,
    pub produced_partitions: Vec<ShuffleDescriptor>,
    pub input_gates: Vec<InputGateDeploymentDescriptor>,
    pub task_restore: Option<JobManagerTaskRestore>,
}

pub trait FailoverStrategy: Send + Sync {
    fn tasks_needing_restart(
        &self,
        failed: ExecutionVertexID,
        cause: &RhError,
    ) -> Result<HashSet<ExecutionVertexID>>;
}

pub trait PipelinedRegionFailoverStrategy: FailoverStrategy {
    fn topology(&self) -> &dyn SchedulingTopology;
    fn is_partition_available(&self, id: IntermediateResultPartitionID) -> bool;
}

impl ExecutionState {
    pub fn can_transition_to(self, next: Self) -> bool {
        use ExecutionState::*;
        matches!(
            (self, next),
            (
                Created,
                Scheduled | Reconciling | Canceling | Canceled | Failed
            ) | (Scheduled, Deploying | Canceling | Canceled | Failed)
                | (
                    Deploying,
                    Initializing | Running | Finished | Canceling | Failed
                )
                | (Initializing, Running | Finished | Canceling | Failed)
                | (Running, Finished | Canceling | Failed)
                | (
                    Reconciling,
                    Scheduled
                        | Deploying
                        | Initializing
                        | Running
                        | Finished
                        | Canceling
                        | Canceled
                        | Failed
                )
                | (Canceling, Canceled | Failed)
        )
    }
}

impl JobStatus {
    pub fn can_transition_to(self, next: Self) -> bool {
        use JobStatus::*;
        matches!(
            (self, next),
            (Initializing, Created | Failing | Cancelling | Suspended)
                | (
                    Created,
                    Running | Reconciling | Failing | Cancelling | Suspended
                )
                | (
                    Running,
                    Finished | Restarting | Failing | Cancelling | Suspended
                )
                | (
                    Reconciling,
                    Running | Restarting | Failing | Cancelling | Suspended
                )
                | (Failing, Failed | Restarting | Cancelling | Suspended)
                | (
                    Restarting,
                    Created | Running | Failing | Cancelling | Suspended
                )
                | (Cancelling, Canceled | Failed | Suspended)
        )
    }
}
