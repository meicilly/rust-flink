use flink_core::{ListState, ListStateDescriptor};
use flink_state::{DefaultOperatorStateBackend, OperatorStateBackend};
use rh_common_error::Result;
use std::{
    sync::Arc,
    time::{SystemTime, UNIX_EPOCH},
};

/// Access to the split and union lists of a bounded bootstrap task.
pub struct StateBootstrapContext<'a> {
    pub(crate) backend: &'a mut DefaultOperatorStateBackend,
}

impl StateBootstrapContext<'_> {
    /// Milliseconds since the Unix epoch.
    pub fn current_processing_time(&self) -> i64 {
        processing_time()
    }

    pub fn get_list_state<T: Send + Sync + 'static>(
        &mut self,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        self.backend.get_list_state(descriptor)
    }

    pub fn get_union_list_state<T: Send + Sync + 'static>(
        &mut self,
        descriptor: &ListStateDescriptor<T>,
    ) -> Result<Arc<dyn ListState<T>>> {
        self.backend.get_union_list_state(descriptor)
    }
}

pub(crate) fn processing_time() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// Bootstrap operator state from a finite input. The initialization and
/// snapshot hooks are each called once, even for empty input.
pub trait StateBootstrapFunction<In> {
    fn initialize_state(&mut self, _ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        Ok(())
    }

    fn process_element(&mut self, value: In, ctx: &mut StateBootstrapContext<'_>) -> Result<()>;

    fn snapshot_state(&mut self, _ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        Ok(())
    }
}

impl<In, F> StateBootstrapFunction<In> for F
where
    F: FnMut(In, &mut StateBootstrapContext<'_>) -> Result<()>,
{
    fn process_element(&mut self, value: In, ctx: &mut StateBootstrapContext<'_>) -> Result<()> {
        self(value, ctx)
    }
}
