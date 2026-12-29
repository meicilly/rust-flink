//! Bind a Sink V2 writer and committer to the same durable publication.
//! Connector callbacks run outside the checkpoint coordinator's job lock.
use super::{
    checkpoint_error, operator_state, CompletedCheckpoint, DefaultCheckpointCoordinator,
    OperatorStates,
};
use flink_core::OperatorID;
use flink_state::CheckpointListener;
use flink_streaming_runtime::{
    operators::{
        sink::{Committer, SinkWriter},
        CommitterOperator, CommitterSnapshot, SinkWriterOperator, WriterSnapshot,
    },
    StreamOperator,
};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Serialize};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

const WRITER: &str = "__flink_runtime_control.sink_writer.v1";
const COMMITTER: &str = "__flink_runtime_control.sink_committer.v1";

pub(super) trait SinkCheckpoint: Send + Sync {
    fn writer_id(&self) -> OperatorID;
    fn prepare(&self, id: u64) -> Result<()>;
    fn attach(&self, id: u64, states: &mut OperatorStates) -> Result<()>;
    fn published(&self, id: u64);
    fn complete(&self, id: u64, final_barrier: bool) -> Result<()>;
    fn retry(&self) -> Result<()>;
    fn abort(&self, id: u64);
    fn restore(&self, checkpoint: &CompletedCheckpoint) -> Result<()>;
}

struct Prepared<C> {
    writer: Vec<u8>,
    committer: CommitterSnapshot<C>,
}

struct SinkCoordinator<T, W: SinkWriter<T>, K> {
    writer_id: OperatorID,
    committer_id: OperatorID,
    writer: Arc<Mutex<SinkWriterOperator<T, W>>>,
    committer: Arc<Mutex<CommitterOperator<W::Committable, K>>>,
    // Only unpublished cuts. ACK processing never waits on a connector doing I/O.
    in_flight: Mutex<BTreeMap<u64, Prepared<W::Committable>>>,
}

impl DefaultCheckpointCoordinator {
    /// Register before triggering or restoring. The writer seals on trigger,
    /// and phase two runs only after ACKs and successful checkpoint publication.
    pub fn register_sink_operators<T: 'static, W, K>(
        &self,
        writer: Arc<Mutex<SinkWriterOperator<T, W>>>,
        committer: Arc<Mutex<CommitterOperator<W::Committable, K>>>,
    ) -> Result<()>
    where
        W: SinkWriter<T> + Send + 'static,
        W::Committable: Clone + PartialEq + Serialize + DeserializeOwned + Send,
        K: Committer<W::Committable> + Send + 'static,
    {
        let writer_id = writer.lock().unwrap().operator_id();
        let committer_id = committer.lock().unwrap().operator_id();
        self.register_sink_checkpoint(
            committer_id,
            Arc::new(SinkCoordinator {
                writer_id,
                committer_id,
                writer,
                committer,
                in_flight: Mutex::default(),
            }),
        )
    }
}

fn codec_error(error: serde_json::Error) -> rh_common_error::RhError {
    checkpoint_error(format!("sink checkpoint: {error}"))
}

impl<T, W, K> SinkCheckpoint for SinkCoordinator<T, W, K>
where
    W: SinkWriter<T> + Send,
    W::Committable: Clone + PartialEq + Serialize + DeserializeOwned + Send,
    K: Committer<W::Committable> + Send,
{
    fn writer_id(&self) -> OperatorID {
        self.writer_id
    }

    fn prepare(&self, id: u64) -> Result<()> {
        let mut committer = self.committer.lock().unwrap();
        committer.prepare_snapshot_pre_barrier(id)?;
        let mut writer = self.writer.lock().unwrap().snapshot_state(id)?;
        committer.collect_committables(id, std::mem::take(&mut writer.batch.committables))?;
        let image = Prepared {
            writer: serde_json::to_vec(&writer).map_err(codec_error)?,
            committer: committer.snapshot_state(id)?,
        };
        self.in_flight.lock().unwrap().insert(id, image);
        Ok(())
    }

    fn attach(&self, id: u64, states: &mut OperatorStates) -> Result<()> {
        let cuts = self.in_flight.lock().unwrap();
        let cut = cuts
            .get(&id)
            .ok_or_else(|| checkpoint_error("missing prepared sink checkpoint"))?;
        // An overlapping checkpoint may still abort (or be subsumed by us).
        // Keep only this batch and earlier durably published transactions.
        let mut snapshot = cut.committer.clone();
        snapshot
            .pending
            .retain(|key, _| *key == id || !cuts.contains_key(key));
        operator_state::write(states, self.writer_id, WRITER, cut.writer.clone())?;
        operator_state::write(
            states,
            self.committer_id,
            COMMITTER,
            serde_json::to_vec(&snapshot).map_err(codec_error)?,
        )
    }

    fn published(&self, id: u64) {
        self.in_flight.lock().unwrap().remove(&id);
    }

    fn complete(&self, id: u64, final_barrier: bool) -> Result<()> {
        self.writer.lock().unwrap().notify_checkpoint_complete(id)?;
        let mut committer = self.committer.lock().unwrap();
        committer.notify_checkpoint_complete(id)?;
        if final_barrier {
            for _ in 0..super::committer_operator::FINAL_RETRIES {
                if committer.pending().is_empty() {
                    return Ok(());
                }
                committer.retry_pending_commits()?;
            }
            if !committer.pending().is_empty() {
                return Err(checkpoint_error(format!(
                    "commit retries exhausted for checkpoint {id}"
                )));
            }
        }
        Ok(())
    }

    fn retry(&self) -> Result<()> {
        self.committer.lock().unwrap().retry_pending_commits()
    }

    fn abort(&self, id: u64) {
        let mut committer = self.committer.lock().unwrap();
        {
            let mut writer = self.writer.lock().unwrap();
            // State capture can fail between sealing and handing off the
            // batch. Give those handles to the same rollback hook exactly once.
            if !committer.pending().contains_key(&id) {
                if let Some(batch) = writer.prepared_batch(id) {
                    let _ = committer.collect_committables(id, batch.committables.clone());
                }
            }
            let _ = writer.notify_checkpoint_aborted(id);
        }
        // A rollback error is latched by the committer and fences further work.
        let _ = committer.notify_checkpoint_aborted(id);
        let mut cuts = self.in_flight.lock().unwrap();
        cuts.remove(&id);
        for cut in cuts.values_mut() {
            cut.committer.pending.remove(&id);
        }
    }

    fn restore(&self, checkpoint: &CompletedCheckpoint) -> Result<()> {
        let states = &checkpoint.operator_states;
        let writer = operator_state::read(states, self.writer_id, WRITER)?;
        let committer = operator_state::read(states, self.committer_id, COMMITTER)?;
        let (writer, committer) = match (writer, committer) {
            (None, None) => return Ok(()),
            (Some(w), Some(c)) => (w, c),
            _ => return Err(checkpoint_error("incomplete sink checkpoint")),
        };
        let writer: WriterSnapshot<W::Committable> =
            serde_json::from_slice(writer).map_err(codec_error)?;
        let committer: CommitterSnapshot<W::Committable> =
            serde_json::from_slice(committer).map_err(codec_error)?;
        if writer.batch.checkpoint_id != checkpoint.checkpoint_id
            || committer.checkpoint_id != checkpoint.checkpoint_id
        {
            return Err(checkpoint_error("sink checkpoint ID mismatch"));
        }
        self.writer.lock().unwrap().restore_state(writer)?;
        self.committer.lock().unwrap().restore_state(committer)
    }
}
