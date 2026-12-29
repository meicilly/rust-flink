use super::OperatorStateInputFormat;
use crate::api::runtime::OperatorState;
use flink_core::ListStateDescriptor;
use flink_state::{DistributionMode, OperatorStateBackend};
use rh_common_error::Result;

/// Collect split partitions in subtask, handle and partition order.
pub struct ListStateInputFormat;

impl ListStateInputFormat {
    pub fn read<T: Send + Sync + 'static>(
        operator: &OperatorState,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Vec<T>> {
        OperatorStateInputFormat::restore(
            operator,
            &descriptor.name,
            DistributionMode::SplitDistribute,
        )?
        .get_list_state(descriptor)?
        .get()
    }
}
