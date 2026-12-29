use super::{output::BootstrapStreamTask, runtime::OperatorState, OperatorIdentifier};
use flink_core::SubtaskIndex;
use flink_state::OperatorSubtaskState;
use rh_common_error::Result;

/// A single-use bootstrap procedure. The input and callback can borrow local
/// data until [`super::SavepointWriter::with_bootstrap`] executes the task.
pub struct StateBootstrapTransformation<'a> {
    max_parallelism: Option<i32>,
    run: Box<dyn FnOnce(BootstrapStreamTask) -> Result<OperatorSubtaskState> + 'a>,
}

impl<'a> StateBootstrapTransformation<'a> {
    pub(super) fn new(
        max_parallelism: Option<i32>,
        run: impl FnOnce(BootstrapStreamTask) -> Result<OperatorSubtaskState> + 'a,
    ) -> Self {
        Self {
            max_parallelism,
            run: Box::new(run),
        }
    }

    pub fn get_max_parallelism(&self, global_max_parallelism: i32) -> i32 {
        self.max_parallelism.unwrap_or(global_max_parallelism)
    }

    pub fn write_operator_state(
        self,
        identifier: &OperatorIdentifier,
        global_max_parallelism: i32,
    ) -> Result<OperatorState> {
        let task =
            BootstrapStreamTask::new(identifier, self.get_max_parallelism(global_max_parallelism))?;
        Ok([(SubtaskIndex(0), (self.run)(task)?)].into())
    }
}
