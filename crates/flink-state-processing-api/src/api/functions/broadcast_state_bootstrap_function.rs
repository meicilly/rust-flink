use super::state_bootstrap_function::processing_time;
use flink_core::{MapState, MapStateDescriptor};
use flink_state::{DefaultOperatorStateBackend, OperatorStateBackend};
use rh_common_error::Result;
use std::sync::Arc;

/// Access to the single copy of a broadcast map written by the bootstrap task.
pub struct BroadcastStateBootstrapContext<'a> {
    pub(crate) backend: &'a mut DefaultOperatorStateBackend,
}

impl BroadcastStateBootstrapContext<'_> {
    /// Milliseconds since the Unix epoch.
    pub fn current_processing_time(&self) -> i64 {
        processing_time()
    }

    pub fn get_broadcast_state<K: Send + Sync + 'static, V: Send + Sync + 'static>(
        &mut self,
        descriptor: &MapStateDescriptor<K, V>,
    ) -> Result<Arc<dyn MapState<K, V>>> {
        self.backend.get_broadcast_state(descriptor)
    }
}

/// Invoked once per input record, in input order, with the broadcast backend.
pub trait BroadcastStateBootstrapFunction<In> {
    fn process_element(
        &mut self,
        value: In,
        ctx: &mut BroadcastStateBootstrapContext<'_>,
    ) -> Result<()>;
}

impl<In, F> BroadcastStateBootstrapFunction<In> for F
where
    F: FnMut(In, &mut BroadcastStateBootstrapContext<'_>) -> Result<()>,
{
    fn process_element(
        &mut self,
        value: In,
        ctx: &mut BroadcastStateBootstrapContext<'_>,
    ) -> Result<()> {
        self(value, ctx)
    }
}
