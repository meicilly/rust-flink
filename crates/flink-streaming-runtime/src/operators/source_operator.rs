//! A local SourceOperator and its split enumerator form a single checkpoint cut.
//! The enumerator owns unassigned work. Only the reader can save a position
//! inside a split it already owns.
use super::{checkpoint_error, persist, restore_one};
use crate::{Output, StreamElement, StreamOperator, WatermarkEvent};
use flink_connectors::source::{
    Boundedness, InputStatus, ReaderOutput, Source, SourceReader, SplitAssignment, SplitEnumerator,
};
use flink_core::{OperatorID, StateFuture, StreamRecord, Watermark, WatermarkStatus};
use flink_network::CheckpointBarrier;
use flink_state::{CheckpointListener, CheckpointStreamFactory, OperatorSubtaskState};
use rh_common_error::Result;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc};

const STATE_NAME: &str = "source-operator-v1";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SourceSnapshot<E, S> {
    pub checkpoint_id: u64,
    pub subtask_id: u32,
    pub enumerator: E,
    pub assigned_splits: Vec<S>,
    pub no_more_splits: bool,
    pub end_of_input: bool,
    pub watermark: i64,
    pub idle: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceCheckpointEvent {
    Complete(u64),
    Aborted(u64),
}

type Listener<E, R> = Box<dyn FnMut(SourceCheckpointEvent, &mut E, &mut R) + Send>;

pub struct SourceOperator<T, S: Source<T>> {
    id: OperatorID,
    subtask_id: u32,
    source: S,
    // Lazy creation avoids fresh discovery (e.g. a directory listing) on restore.
    running: Option<(S::Enumerator, S::Reader)>,
    no_more_splits: bool,
    end_of_input: bool,
    watermark: Watermark,
    idle: bool,
    completed: Option<u64>,
    aborted: BTreeSet<u64>,
    listener: Option<Listener<S::Enumerator, S::Reader>>,
    can_emit: Option<Box<dyn Fn() -> bool + Send>>,
}

struct ReaderOutputAdapter<'a, T> {
    output: &'a mut dyn Output<T>,
    idle: bool,
}

impl<T> ReaderOutput<T> for ReaderOutputAdapter<'_, T> {
    fn collect(&mut self, value: T, timestamp: Option<i64>) -> Result<()> {
        if self.idle {
            self.output
                .emit(StreamElement::WatermarkStatus(WatermarkStatus::Active))?;
            self.idle = false;
        }
        self.output
            .emit(StreamElement::Record(StreamRecord { value, timestamp }))
    }
}

impl<T, S: Source<T>> SourceOperator<T, S> {
    pub fn new(id: OperatorID, source: S, subtask_id: u32) -> Self {
        Self {
            id,
            subtask_id,
            source,
            running: None,
            no_more_splits: false,
            end_of_input: false,
            watermark: Watermark::UNINITIALIZED,
            idle: false,
            completed: None,
            aborted: BTreeSet::new(),
            listener: None,
            can_emit: None,
        }
    }

    /// The V2 traits do not require checkpoint callbacks. A connector with
    /// external offsets can use this hook to notify its enumerator and reader.
    pub fn with_checkpoint_listener(
        mut self,
        listener: impl FnMut(SourceCheckpointEvent, &mut S::Enumerator, &mut S::Reader) + Send + 'static,
    ) -> Self {
        self.listener = Some(Box::new(listener));
        self
    }

    pub fn last_completed_checkpoint(&self) -> Option<u64> {
        self.completed
    }

    pub fn last_aborted_checkpoint(&self) -> Option<u64> {
        self.aborted.last().copied()
    }

    /// Suppress polling while a coordinator is establishing a consistent cut.
    pub fn set_emission_gate(&mut self, can_emit: impl Fn() -> bool + Send + 'static) {
        self.can_emit = Some(Box::new(can_emit));
    }

    fn start(
        &self,
        mut enumerator: S::Enumerator,
        splits: Vec<S::Split>,
        no_more: bool,
    ) -> Result<(S::Enumerator, S::Reader)> {
        let mut reader = self.source.create_reader()?;
        let result = (|| {
            enumerator.start()?;
            if !splits.is_empty() {
                reader.add_splits(splits)?;
            }
            if no_more {
                reader.notify_no_more_splits()?;
            }
            reader.start()
        })();
        if let Err(error) = result {
            let _ = reader.close();
            let _ = enumerator.close();
            return Err(error);
        }
        Ok((enumerator, reader))
    }

    fn running(&mut self) -> Result<&mut (S::Enumerator, S::Reader)> {
        if self.running.is_none() {
            self.running = Some(self.start(self.source.create_enumerator()?, vec![], false)?);
        }
        Ok(self.running.as_mut().unwrap())
    }

    fn close_running(&mut self) -> Result<()> {
        if let Some((mut enumerator, mut reader)) = self.running.take() {
            reader.close().and(enumerator.close())?;
        }
        Ok(())
    }

    pub fn request_split(&mut self) -> Result<bool>
    where
        S::Split: Clone,
    {
        if self.no_more_splits || self.end_of_input {
            return Ok(false);
        }
        let subtask = self.subtask_id;
        let (enumerator, reader) = self.running()?;
        match enumerator.handle_split_request(subtask)? {
            SplitAssignment::Split(split) => {
                if let Err(error) = reader.add_splits(vec![split.clone()]) {
                    enumerator.add_splits_back(vec![split], subtask)?;
                    return Err(error);
                }
                Ok(true)
            }
            SplitAssignment::NoMoreSplits => {
                reader.notify_no_more_splits()?;
                self.no_more_splits = true;
                Ok(false)
            }
        }
    }

    /// At most one synchronous assignment per poll. An idle unbounded reader
    /// must yield to its caller instead of spinning on NothingAvailable.
    pub fn poll_next(&mut self, output: &mut dyn Output<T>) -> Result<InputStatus>
    where
        S::Split: Clone,
    {
        if self.end_of_input {
            return Ok(InputStatus::EndOfInput);
        }
        if self.can_emit.as_ref().is_some_and(|ready| !ready()) {
            return Ok(InputStatus::NothingAvailable);
        }
        let mut adapter = ReaderOutputAdapter {
            output,
            idle: self.idle,
        };
        let mut status = self.running()?.1.poll_next(&mut adapter)?;
        if status == InputStatus::NothingAvailable && !self.no_more_splits {
            let assigned = self.request_split()?;
            status = self.running()?.1.poll_next(&mut adapter)?;
            // Empty file ranges may not produce an element. Let a bounded
            // caller request the next range even if there is no wake-up event.
            if assigned
                && status == InputStatus::NothingAvailable
                && self.source.boundedness() == Boundedness::Bounded
            {
                status = InputStatus::MoreAvailable;
            }
        }
        self.idle = adapter.idle;
        if status == InputStatus::EndOfInput {
            if self.source.boundedness() == Boundedness::Bounded {
                self.emit_watermark(Watermark::MAX_WATERMARK, output)?;
            }
            self.end_of_input = true;
        }
        Ok(status)
    }

    pub fn emit_watermark(&mut self, mark: Watermark, output: &mut dyn Output<T>) -> Result<()> {
        if mark > self.watermark {
            output.emit(StreamElement::Watermark(mark))?;
            self.watermark = mark;
        }
        Ok(())
    }

    pub fn emit_event(&mut self, event: WatermarkEvent, output: &mut dyn Output<T>) -> Result<()> {
        match event {
            WatermarkEvent::Watermark(mark) => self.emit_watermark(mark, output),
            WatermarkEvent::Status(status) => {
                let idle = status == WatermarkStatus::Idle;
                if idle != self.idle {
                    output.emit(StreamElement::WatermarkStatus(status))?;
                    self.idle = idle;
                }
                Ok(())
            }
        }
    }

    pub fn snapshot_state(
        &mut self,
        checkpoint_id: u64,
    ) -> Result<SourceSnapshot<S::EnumCheckpoint, S::Split>> {
        let (enumerator, reader) = self.running()?;
        let enumerator = enumerator.snapshot_state(checkpoint_id)?;
        let assigned_splits = reader.snapshot_state(checkpoint_id)?;
        Ok(SourceSnapshot {
            checkpoint_id,
            subtask_id: self.subtask_id,
            enumerator,
            assigned_splits,
            no_more_splits: self.no_more_splits,
            end_of_input: self.end_of_input,
            watermark: self.watermark.0,
            idle: self.idle,
        })
    }

    pub fn restore_state(
        &mut self,
        snapshot: SourceSnapshot<S::EnumCheckpoint, S::Split>,
    ) -> Result<()> {
        self.reset_to_checkpoint(snapshot.checkpoint_id, Some(snapshot))
    }

    pub fn reset_to_checkpoint(
        &mut self,
        id: u64,
        state: Option<SourceSnapshot<S::EnumCheckpoint, S::Split>>,
    ) -> Result<()> {
        if let Some(s) = state {
            if s.checkpoint_id != id || s.subtask_id != self.subtask_id {
                return Err(checkpoint_error("source checkpoint or subtask mismatch"));
            }
            let enumerator = self.source.restore_enumerator(s.enumerator)?;
            self.close_running()?;
            self.running = Some(self.start(enumerator, s.assigned_splits, s.no_more_splits)?);
            self.no_more_splits = s.no_more_splits;
            self.end_of_input = s.end_of_input;
            self.watermark = Watermark(s.watermark);
            self.idle = s.idle;
            self.completed = Some(id);
        } else {
            self.close_running()?;
            self.no_more_splits = false;
            self.end_of_input = false;
            self.watermark = Watermark::UNINITIALIZED;
            self.idle = false;
            self.completed = None;
        }
        self.aborted.clear();
        Ok(())
    }

    fn notify(&mut self, event: SourceCheckpointEvent) {
        if let (Some(listener), Some((enumerator, reader))) =
            (&mut self.listener, &mut self.running)
        {
            listener(event, enumerator, reader);
        }
    }
}

impl<T, S: Source<T>> CheckpointListener for SourceOperator<T, S> {
    fn notify_checkpoint_complete(&mut self, id: u64) -> Result<()> {
        if self.completed < Some(id) && !self.aborted.contains(&id) {
            self.completed = Some(id);
            self.aborted.retain(|&key| key > id);
            self.notify(SourceCheckpointEvent::Complete(id));
        }
        Ok(())
    }

    fn notify_checkpoint_aborted(&mut self, id: u64) -> Result<()> {
        if self.completed < Some(id) && self.aborted.insert(id) {
            self.notify(SourceCheckpointEvent::Aborted(id));
        }
        Ok(())
    }
}

impl<T, S> StreamOperator for SourceOperator<T, S>
where
    S: Source<T>,
    S::Split: Serialize + DeserializeOwned,
    S::EnumCheckpoint: Serialize + DeserializeOwned,
{
    type Output = T;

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
        self.running().map(|_| ())
    }
    fn prepare_snapshot_pre_barrier(&mut self, _: u64) -> Result<()> {
        Ok(())
    }
    fn snapshot_state(
        &mut self,
        barrier: CheckpointBarrier,
        storage: Arc<dyn CheckpointStreamFactory>,
    ) -> StateFuture<OperatorSubtaskState> {
        persist(STATE_NAME, self.snapshot_state(barrier.id), storage)
    }
    fn finish(&mut self, output: &mut dyn Output<T>) -> Result<()> {
        if self.source.boundedness() == Boundedness::Bounded {
            self.emit_watermark(Watermark::MAX_WATERMARK, output)?;
        }
        self.end_of_input = true;
        Ok(())
    }
    fn close(&mut self) -> Result<()> {
        self.close_running()
    }
}
