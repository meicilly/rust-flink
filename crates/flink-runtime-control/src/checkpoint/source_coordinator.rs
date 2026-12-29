//! Job-side checkpoint callbacks for a local Source V2 reader and enumerator.
use super::{checkpoint_error, DefaultCheckpointCoordinator, OperatorCoordinator};
use async_trait::async_trait;
use flink_state::CheckpointListener;
use flink_streaming_runtime::{
    operators::{source::Source, SourceOperator},
    StreamOperator,
};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Serialize};
use std::sync::{Arc, Mutex};

pub struct SourceCoordinator<T, S: Source<T>> {
    operator: Arc<Mutex<SourceOperator<T, S>>>,
}

impl<T, S: Source<T>> SourceCoordinator<T, S> {
    pub fn new(operator: Arc<Mutex<SourceOperator<T, S>>>) -> Self {
        Self { operator }
    }
}

impl DefaultCheckpointCoordinator {
    /// Use the same handle for polling and checkpointing. Taking the lock
    /// freezes split assignment and reader offsets together before task barriers.
    pub fn register_source_operator<T: 'static, S>(
        &self,
        operator: Arc<Mutex<SourceOperator<T, S>>>,
    ) -> Result<()>
    where
        S: Source<T> + Send + 'static,
        S::Enumerator: Send,
        S::Reader: Send,
        S::Split: Serialize + DeserializeOwned,
        S::EnumCheckpoint: Serialize + DeserializeOwned,
    {
        let mut source = operator.lock().unwrap();
        self.register_operator_coordinator(
            source.operator_id(),
            Arc::new(SourceCoordinator::new(operator.clone())),
        )?;
        source.set_emission_gate(self.source_emission_gate());
        Ok(())
    }
}

#[async_trait]
impl<T: 'static, S> OperatorCoordinator for SourceCoordinator<T, S>
where
    S: Source<T> + Send + 'static,
    S::Enumerator: Send,
    S::Reader: Send,
    S::Split: Serialize + DeserializeOwned,
    S::EnumCheckpoint: Serialize + DeserializeOwned,
{
    async fn checkpoint_coordinator(&self, id: u64) -> Result<Vec<u8>> {
        // Split discovery and offset capture are synchronous connector calls.
        // Keep the checkpoint timer and task RPCs runnable while they execute.
        let operator = self.operator.clone();
        tokio::task::spawn_blocking(move || {
            let image = operator.lock().unwrap().snapshot_state(id)?;
            serde_json::to_vec(&image).map_err(|e| checkpoint_error(e.to_string()))
        })
        .await
        .map_err(|e| checkpoint_error(format!("source snapshot: {e}")))?
    }

    fn notify_checkpoint_complete(&self, id: u64) {
        // The SourceOperator listener is infallible, matching OperatorCoordinator.
        let _ = self.operator.lock().unwrap().notify_checkpoint_complete(id);
    }

    fn notify_checkpoint_aborted(&self, id: u64) {
        let _ = self.operator.lock().unwrap().notify_checkpoint_aborted(id);
    }

    fn reset_to_checkpoint(&self, id: u64, bytes: Option<&[u8]>) -> Result<()> {
        let state = bytes
            .map(serde_json::from_slice)
            .transpose()
            .map_err(|e| checkpoint_error(format!("invalid source checkpoint: {e}")))?;
        self.operator.lock().unwrap().reset_to_checkpoint(id, state)
    }
}
