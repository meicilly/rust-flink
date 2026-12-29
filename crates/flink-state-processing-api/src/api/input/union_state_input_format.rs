use super::OperatorStateInputFormat;
use crate::api::runtime::OperatorState;
use flink_core::ListStateDescriptor;
use flink_state::{DistributionMode, OperatorStateBackend};
use rh_common_error::Result;

/// Collect one union of the saved lists, preserving repeated list elements.
pub struct UnionStateInputFormat;

impl UnionStateInputFormat {
    pub fn read<T: Send + Sync + 'static>(
        operator: &OperatorState,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Vec<T>> {
        OperatorStateInputFormat::restore(operator, &descriptor.name, DistributionMode::Union)?
            .get_union_list_state(descriptor)?
            .get()
    }
}
