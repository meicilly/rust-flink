use super::OperatorStateInputFormat;
use crate::api::runtime::OperatorState;
use flink_core::MapStateDescriptor;
use flink_state::{DistributionMode, OperatorStateBackend};
use rh_common_error::Result;

/// Restore a single map so replicated broadcast keys appear only once.
pub struct BroadcastStateInputFormat;

impl BroadcastStateInputFormat {
    pub fn read<K: Send + Sync + 'static, V: Send + Sync + 'static>(
        operator: &OperatorState,
        descriptor: &MapStateDescriptor<K, V>,
    ) -> Result<Vec<(K, V)>> {
        OperatorStateInputFormat::restore(operator, &descriptor.name, DistributionMode::Broadcast)?
            .get_broadcast_state(descriptor)?
            .entries()
    }
}
