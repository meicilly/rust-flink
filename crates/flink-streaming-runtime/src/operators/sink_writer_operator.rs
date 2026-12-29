//! The pre-barrier phase seals the current writer exactly once. A sealed
//! transaction belongs to the committer, never to the next writer epoch.
use super::{checkpoint_error, persist, restore_one};
use crate::{OneInputStreamOperator, Output, StreamElement, StreamOperator};
use flink_connectors::sink::{Sink, SinkWriter};
use flink_core::{OperatorID, StateFuture, StreamRecord};
use flink_network::CheckpointBarrier;
use flink_state::{CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};

const STATE_NAME: &str = "sink-writer-operator-v1";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct CommittableBatch<C> {
    pub checkpoint_id: u64,
    pub committables: Vec<C>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct WriterSnapshot<C> {
    pub batch: CommittableBatch<C>,
    pub writer_state: Vec<u8>,
    pub end_of_input: bool,
}

/// Optional connector-specific metadata, e.g. the next sequence number.
/// Buffered records are already sealed by prepare_commit at this point.
pub trait WriterState<W>: Send {
    fn snapshot(&mut self, writer: &mut W, checkpoint_id: u64) -> Result<Vec<u8>>;
    fn restore(&mut self, writer: &mut W, checkpoint_id: u64, state: &[u8]) -> Result<()>;
}

pub struct SinkWriterOperator<T, W: SinkWriter<T>> {
    id: OperatorID,
    writer: W,
    factory: Option<Box<dyn Fn() -> Result<W> + Send>>,
    state: Option<Box<dyn WriterState<W>>>,
    prepared: BTreeMap<u64, WriterSnapshot<W::Committable>>,
    latest: Option<u64>,
    dirty: bool,
    failed: bool,
    end_of_input: bool,
}

impl<T, W: SinkWriter<T>> SinkWriterOperator<T, W> {
    /// With a directly supplied writer, restore into a fresh instance.
    pub fn new(id: OperatorID, writer: W) -> Self {
        Self {
            id,
            writer,
            factory: None,
            state: None,
            prepared: BTreeMap::new(),
            latest: None,
            dirty: false,
            failed: false,
            end_of_input: false,
        }
    }

    /// Retain the factory for in-place recovery of a running writer.
    pub fn from_sink(
        id: OperatorID,
        sink: impl Sink<T, Writer = W, Committable = W::Committable> + Send + 'static,
    ) -> Result<Self> {
        let mut operator = Self::new(id, sink.create_writer()?);
        operator.factory = Some(Box::new(move || sink.create_writer()));
        Ok(operator)
    }

    pub fn with_writer_state(mut self, state: impl WriterState<W> + 'static) -> Self {
        self.state = Some(Box::new(state));
        self
    }

    pub fn write(&mut self, record: &StreamRecord<T>) -> Result<()> {
        self.check_healthy()?;
        if self.end_of_input {
            return Err(checkpoint_error("sink writer has finished"));
        }
        self.dirty = true;
        let result = self.writer.write(&record.value, record.timestamp);
        self.failed = result.is_err();
        result
    }

    fn check_healthy(&self) -> Result<()> {
        if self.failed {
            return Err(checkpoint_error("sink writer requires recovery"));
        }
        Ok(())
    }

    /// The task's pre-barrier callback has no Output argument. Downstream
    /// operators can retrieve the same frozen batch here or via snapshot_state.
    pub fn prepared_batch(&self, id: u64) -> Option<&CommittableBatch<W::Committable>> {
        self.prepared.get(&id).map(|s| &s.batch)
    }

    fn prepare(&mut self, id: u64, end: bool) -> Result<()> {
        self.check_healthy()?;
        if self.prepared.contains_key(&id) {
            return Ok(());
        }
        if self.latest >= Some(id) {
            return Err(checkpoint_error("stale writer checkpoint"));
        }
        // A failed flush/prepare may leave an unknown amount of staged data.
        // Fence that writer until recovery instead of sealing it under a new ID.
        self.dirty = true;
        self.failed = true;
        if !end {
            self.latest = Some(id);
        }
        let committables = if self.end_of_input {
            Vec::new()
        } else {
            self.writer.flush(end)?;
            self.end_of_input = end;
            self.writer.prepare_commit()?
        };
        // Keep the sealed handles available for abort even when persisting
        // the connector's own writer state fails.
        let snapshot = self.prepared.entry(id).or_insert(WriterSnapshot {
            batch: CommittableBatch {
                checkpoint_id: id,
                committables,
            },
            writer_state: vec![],
            end_of_input: self.end_of_input,
        });
        if let Some(state) = &mut self.state {
            snapshot.writer_state = state.snapshot(&mut self.writer, id)?;
        }
        self.failed = false;
        Ok(())
    }

    pub fn snapshot_state(&mut self, id: u64) -> Result<WriterSnapshot<W::Committable>>
    where
        W::Committable: Clone,
    {
        self.prepare(id, false)?;
        Ok(self.prepared[&id].clone())
    }

    pub fn restore_state(&mut self, snapshot: WriterSnapshot<W::Committable>) -> Result<()> {
        let id = snapshot.batch.checkpoint_id;
        self.failed = true;
        if self.state.is_none() && !snapshot.writer_state.is_empty() {
            return Err(checkpoint_error("missing writer state handler"));
        }
        if self.dirty {
            let factory = self.factory.as_ref().ok_or_else(|| {
                checkpoint_error("restore requires a fresh writer or a sink factory")
            })?;
            self.writer.close()?;
            self.writer = factory()?;
        }
        if let Some(state) = &mut self.state {
            state.restore(&mut self.writer, id, &snapshot.writer_state)?;
        }
        // Never re-emit sealed transactions, including the recovered batch.
        // Only a recovered committer may replay a durable transaction.
        self.prepared.clear();
        self.latest = Some(id);
        self.end_of_input = snapshot.end_of_input;
        self.dirty = false;
        self.failed = false;
        Ok(())
    }
}

impl<T, W: SinkWriter<T>> CheckpointListener for SinkWriterOperator<T, W> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        self.prepared.retain(|&key, _| key > id);
        self.latest = self.latest.max(Some(id));
        Ok(())
    }
    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        self.prepared.remove(&id);
        self.latest = self.latest.max(Some(id));
        Ok(())
    }
}

impl<T, W> StreamOperator for SinkWriterOperator<T, W>
where
    W: SinkWriter<T>,
    W::Committable: Clone + Serialize + DeserializeOwned,
{
    type Output = CommittableBatch<W::Committable>;

    fn operator_id(&self) -> OperatorID {
        self.id
    }
    fn initialize_state(&mut self, state: Option<OperatorSubtaskState>) -> Result<()> {
        if let Some(snapshot) = restore_one(state, STATE_NAME)? {
            self.restore_state(snapshot)?;
        }
        Ok(())
    }
    fn open(&mut self) -> Result<()> {
        Ok(())
    }
    fn prepare_snapshot_pre_barrier(&mut self, id: u64) -> Result<()> {
        self.prepare(id, false)
    }
    fn snapshot_state(
        &mut self,
        barrier: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState> {
        persist(STATE_NAME, self.snapshot_state(barrier.id), storage)
    }
    fn finish(&mut self, output: &mut dyn Output<Self::Output>) -> Result<()> {
        if !self.end_of_input {
            self.prepare(u64::MAX, true)?;
            let batch = self.prepared[&u64::MAX].batch.clone();
            if !batch.committables.is_empty() {
                output.emit(StreamElement::Record(StreamRecord::new(batch)))?;
            }
        }
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        self.writer.close()
    }
}

impl<T, W> OneInputStreamOperator<T> for SinkWriterOperator<T, W>
where
    W: SinkWriter<T>,
    W::Committable: Clone + Serialize + DeserializeOwned,
{
    fn process_element(
        &mut self,
        record: StreamRecord<T>,
        _: &mut dyn Output<Self::Output>,
    ) -> Result<()> {
        self.write(&record)
    }
}
