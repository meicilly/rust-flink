//! Source and Sink V2 operators. Keep the connector traits available to
//! coordinator implementations without introducing a reverse dependency.
pub mod committer_operator;
pub mod sink_writer_operator;
pub mod source_operator;

pub use committer_operator::{CommitterOperator, CommitterSnapshot};
pub use flink_connectors::{sink, source};
pub use sink_writer_operator::{CommittableBatch, SinkWriterOperator, WriterSnapshot, WriterState};
pub use source_operator::{SourceCheckpointEvent, SourceOperator, SourceSnapshot};

use crate::snapshot;
use flink_core::StateFuture;
use flink_state::{CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::{de::DeserializeOwned, Serialize};
use std::sync::Arc;

fn checkpoint_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

fn persist(
    name: &'static str,
    image: Result<impl Serialize>,
    storage: Arc<dyn CheckpointStreamFactory>,
) -> StateFuture<OperatorSubtaskState> {
    match image {
        Ok(image) => snapshot::snapshot(name, image, storage),
        Err(error) => Box::pin(async move { Err(error) }),
    }
}

fn restore_one<T: DeserializeOwned>(
    state: Option<OperatorSubtaskState>,
    name: &str,
) -> Result<Option<T>> {
    let mut images = snapshot::restore(state, name)?;
    if images.len() > 1 {
        return Err(checkpoint_error(format!("multiple snapshots for {name}")));
    }
    Ok(images.pop())
}
