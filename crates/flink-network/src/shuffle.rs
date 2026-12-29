use crate::pipeline::network_error;
use crate::{IndexedInputGate, NetworkFaultInjector, ResultPartitionType, ResultPartitionWriter};
use async_trait::async_trait;
use flink_core::{ExecutionAttemptID, IntermediateDataSetID, JobID, ResourceID, ResultPartitionID};
use rh_common_error::Result;
use std::{net::SocketAddr, sync::Arc};

#[derive(Debug, Clone)]
pub struct PartitionDescriptor {
    pub partition_id: ResultPartitionID,
    pub partition_type: ResultPartitionType,
    pub num_subpartitions: u32,
    pub max_parallelism: i32,
}

impl PartitionDescriptor {
    pub(crate) fn validate_pipelined(&self) -> Result<()> {
        if self.num_subpartitions == 0 || !self.partition_type.must_be_pipelined_consumed() {
            return Err(network_error("expected a nonempty pipelined partition"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
pub struct ShuffleDescriptor {
    pub partition: PartitionDescriptor,
    pub producer: ResourceID,
    pub address: Option<SocketAddr>,
}

#[derive(Debug, Clone)]
pub struct InputGateDeploymentDescriptor {
    pub consumed_result: IntermediateDataSetID,
    pub consumed_subpartitions: std::ops::Range<u32>,
    pub channels: Vec<ShuffleDescriptor>,
}

impl InputGateDeploymentDescriptor {
    pub(crate) fn validate_partition(&self, partition: &PartitionDescriptor) -> Result<()> {
        partition.validate_pipelined()?;
        if partition.partition_id.partition_id.intermediate_data_set_id != self.consumed_result
            || self.consumed_subpartitions.is_empty()
            || self.consumed_subpartitions.end > partition.num_subpartitions
        {
            return Err(network_error(
                "invalid input partition or subpartition range",
            ));
        }
        Ok(())
    }
}

#[async_trait]
pub trait ShuffleMaster: Send + Sync {
    fn register_job(&self, job: JobID) -> Result<()>;
    fn unregister_job(&self, job: JobID);
    async fn register_partition_with_producer(
        &self,
        job: JobID,
        partition: PartitionDescriptor,
        producer: ResourceID,
    ) -> Result<ShuffleDescriptor>;
    fn release_partition_externally(&self, descriptor: ShuffleDescriptor) -> Result<()>;
}

pub trait ShuffleEnvironment: Send + Sync {
    fn start(&self) -> Result<u16>;
    fn set_fault_injector(&mut self, injector: Option<Arc<dyn NetworkFaultInjector>>);
    fn create_result_partition_writers(
        &self,
        owner: ExecutionAttemptID,
        partitions: &[ShuffleDescriptor],
    ) -> Result<Vec<Box<dyn ResultPartitionWriter>>>;
    fn create_input_gates(
        &self,
        owner: ExecutionAttemptID,
        inputs: &[InputGateDeploymentDescriptor],
    ) -> Result<Vec<Box<dyn IndexedInputGate>>>;
    fn update_partition_info(
        &self,
        consumer: ExecutionAttemptID,
        partition: ShuffleDescriptor,
    ) -> Result<bool>;
    fn release_partitions_locally(&self, partitions: &[ResultPartitionID]);
    fn close(&self) -> Result<()>;
}
