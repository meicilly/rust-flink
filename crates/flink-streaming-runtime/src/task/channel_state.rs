//! Task-side channel cut and replay. The mailbox serializes the cut with the
//! operator. Only detached bytes and frozen operator state leave this thread.
use super::*;
use crate::{
    channel::{
        channel_state_persister::InputCapture, owned_buffer, ChannelStateReader,
        ChannelStateWriter, ChannelStateWriterImpl, SEQUENCE_NUMBER_UNKNOWN,
    },
    snapshot::ElementCodec,
    ProcessingTimeService,
};
use bytes::Bytes;
use flink_core::{SubtaskIndex, TypeSerializer};
use flink_network::{
    NetworkEvent, PipelinedResultPartition, ResultPartitionWriter, ResultSubpartitionInfo,
    StreamElementSerializer,
};
use flink_state::{ChannelStateWriteResult, FsCheckpointStorage, StreamStateHandle};
use std::time::Instant;

fn error(message: &str) -> RhError {
    RhError::new(ErrorCode::Checkpoint, message)
}

pub(super) struct TaskChannels<I, T> {
    storage: Option<FsCheckpointStorage>,
    reader: ChannelStateReader,
    subtask: SubtaskIndex,
    writer: Option<Arc<dyn ChannelStateWriter>>,
    // Retain rollback ownership until the coordinator confirms the snapshot.
    writers: BTreeMap<u64, Arc<dyn ChannelStateWriter>>,
    pub capture: Option<InputCapture>,
    input_codec: Option<Box<dyn ElementCodec<I>>>,
    output_codec: Option<Box<dyn ElementCodec<T>>>,
    partition: Option<PipelinedResultPartition>,
    timeout: Option<Duration>,
    alignment_start: Option<(u64, Instant, i64)>,
}

impl<I, T> Default for TaskChannels<I, T> {
    fn default() -> Self {
        Self {
            storage: None,
            reader: ChannelStateReader::default(),
            subtask: SubtaskIndex(0),
            writer: None,
            writers: BTreeMap::new(),
            capture: None,
            input_codec: None,
            output_codec: None,
            partition: None,
            timeout: None,
            alignment_start: None,
        }
    }
}

impl<I, T> TaskChannels<I, T> {
    pub fn abort(&mut self, id: u64, cause: &RhError) {
        if self.capture.as_ref().is_some_and(|c| c.id == id) {
            self.capture = None;
        }
        if let Some(writer) = self.writers.remove(&id) {
            writer.abort(id, cause, true);
        }
        if let Some(partition) = &mut self.partition {
            partition.abort_checkpoint(id, cause);
        }
    }

    pub fn complete(&mut self, id: u64) {
        self.writers.remove(&id);
        let subsumed: Vec<_> = self.writers.range(..id).map(|(&id, _)| id).collect();
        for older in subsumed {
            self.abort(older, &error("channel checkpoint subsumed"));
        }
    }

    pub fn close(&mut self) -> Result<()> {
        if let Some(capture) = self.capture.take() {
            self.abort(capture.id, &cancelled());
        }
        self.writers.clear();
        self.writer.take().map_or(Ok(()), |w| w.close())
    }

    pub fn factory(
        &self,
        id: u64,
        default: &Arc<dyn CheckpointStreamFactory>,
    ) -> Result<Arc<dyn CheckpointStreamFactory>> {
        match &self.storage {
            Some(storage) => Ok(Arc::new(
                storage
                    .create_access()
                    .storage_location(id, &rh_common_fs::FsPath::new(""))?,
            )),
            None => Ok(default.clone()),
        }
    }

    pub fn persist_element(
        &mut self,
        channel: InputChannelInfo,
        element: &StreamElement<I>,
        recorded: Option<u64>,
    ) -> Result<Option<u64>> {
        let Some(capture) = &mut self.capture else {
            return Ok(recorded);
        };
        if recorded != Some(capture.id) && capture.capturing(channel) {
            let codec = self
                .input_codec
                .as_ref()
                .ok_or_else(|| error("configure an input serializer for in-flight records"))?;
            capture.persist(channel, &codec.encode(element)?)?;
            return Ok(Some(capture.id));
        }
        Ok(recorded)
    }
}

impl<I, O: OneInputStreamOperator<I>> OneInputStreamTask<I, O> {
    /// Registry-backed storage for both operator and channel streams. Use the
    /// same registry on restart to resolve mem:// and custom authorities.
    pub fn set_channel_state_storage(
        &mut self,
        subtask: SubtaskIndex,
        storage: FsCheckpointStorage,
    ) {
        self.channels.reader = ChannelStateReader::new(storage.clone());
        self.channels.storage = Some(storage);
        self.channels.subtask = subtask;
    }

    pub fn set_channel_state_writer(&mut self, writer: Arc<dyn ChannelStateWriter>) {
        self.channels.writer = Some(writer);
    }

    pub fn set_channel_state_reader(&mut self, reader: ChannelStateReader) {
        self.channels.reader = reader;
    }

    /// Configure serializers only for tasks that buffer typed elements.
    /// Without an output serializer the legacy output Vec is a delivered sink.
    /// With one, take_output drains the local downstream queue.
    pub fn set_channel_serializers(
        &mut self,
        input: impl TypeSerializer<I> + 'static,
        output: impl TypeSerializer<O::Output> + 'static,
    ) where
        I: Clone,
        O::Output: Clone,
    {
        self.set_input_serializer(input);
        self.set_output_serializer(output);
    }

    pub fn set_input_serializer(&mut self, serializer: impl TypeSerializer<I> + 'static)
    where
        I: Clone,
    {
        self.channels.input_codec = Some(Box::new(StreamElementSerializer::new(serializer)));
    }

    pub fn set_output_serializer(&mut self, serializer: impl TypeSerializer<O::Output> + 'static)
    where
        O::Output: Clone,
    {
        self.channels.output_codec = Some(Box::new(StreamElementSerializer::new(serializer)));
    }

    /// Attach a real network output. Typed output, if configured, is broadcast
    /// to its subpartitions. Raw writers can also use output_partition_mut.
    pub fn set_output_partition(&mut self, mut partition: PipelinedResultPartition) -> Result<()> {
        if self.phase != Phase::Created || self.channels.partition.is_some() {
            return Err(error("output partition already initialized"));
        }
        partition.setup()?;
        self.channels.partition = Some(partition);
        Ok(())
    }

    pub fn output_partition_mut(&mut self) -> Option<&mut PipelinedResultPartition> {
        self.channels.partition.as_mut()
    }

    /// A full pool leaves the unsent tail in the task, available to the next
    /// priority checkpoint. An unsuccessful broadcast never consumes a record.
    pub fn try_flush_output(&mut self) -> Result<bool> {
        let (Some(partition), Some(codec)) =
            (&mut self.channels.partition, &self.channels.output_codec)
        else {
            return Ok(true);
        };
        let mut sent = 0;
        for element in &self.output {
            let buffer = codec.encode(element)?;
            match partition.broadcast_record(Bytes::copy_from_slice(buffer.as_slice())) {
                Ok(()) => sent += 1,
                Err(e) if e.code() == ErrorCode::Backpressure => break,
                Err(e) => return Err(e),
            }
        }
        self.output.drain(..sent);
        Ok(self.output.is_empty())
    }

    pub fn set_alignment_timeout(&mut self, timeout: Option<Duration>) {
        self.channels.timeout = timeout;
    }

    pub fn aligned_checkpoint_timeout(&mut self, id: u64) -> Result<()> {
        self.ensure_running()?;
        let actions = self.alignment.aligned_checkpoint_timeout(id);
        self.apply_alignment(actions, None)
    }

    pub(super) fn arm_timeout(&mut self, barrier: CheckpointBarrier) {
        if self.alignment.current_alignment_id() == Some(barrier.id)
            && self
                .channels
                .alignment_start
                .is_none_or(|s| s.0 != barrier.id)
        {
            let now = self.clock.current_processing_time();
            self.channels.alignment_start = Some((
                barrier.id,
                Instant::now(),
                if now == i64::MIN {
                    barrier.timestamp
                } else {
                    now
                },
            ));
        }
    }

    /// Called by mailbox polls, including polls with no live data.
    pub fn poll_alignment_timeout(&mut self) -> Result<()> {
        if let (Some(timeout), Some((id, since, start))) =
            (self.channels.timeout, self.channels.alignment_start)
        {
            let elapsed = self
                .clock
                .current_processing_time()
                .saturating_sub(start)
                .max(0) as u64;
            if since.elapsed() >= timeout || Duration::from_millis(elapsed) >= timeout {
                self.channels.alignment_start = None;
                self.aligned_checkpoint_timeout(id)?;
            }
        }
        Ok(())
    }

    // `cut` is the original position of the priority event in the task queue.
    // A post-barrier element stays live even when its channel's barrier was
    // removed from the middle of the queue. Already copied entries are tagged
    // so processing the live queue cannot append them to the same cut twice.
    fn persist_queued(
        &mut self,
        cut: Option<(InputChannelInfo, usize)>,
        only: Option<InputChannelInfo>,
    ) -> Result<()> {
        let mut seen = self.blocked.clone();
        for (position, queued) in self.inputs.iter_mut().enumerate() {
            if let Some((channel, at)) = cut {
                if at == position {
                    seen.insert(channel);
                }
            }
            match &queued.input {
                TaskInput::Barrier(c, barrier)
                    if self
                        .channels
                        .capture
                        .as_ref()
                        .is_some_and(|s| barrier.id >= s.id) =>
                {
                    seen.insert(*c);
                }
                TaskInput::Element(c, element)
                    if !seen.contains(c) && only.is_none_or(|channel| channel == *c) =>
                {
                    queued.recorded =
                        self.channels
                            .persist_element(*c, element, queued.recorded)?;
                }
                _ => {}
            }
        }
        Ok(())
    }

    pub(super) fn receive_barrier(
        &mut self,
        channel: InputChannelInfo,
        id: u64,
        index: usize,
    ) -> Result<()> {
        if self
            .channels
            .capture
            .as_ref()
            .is_some_and(|s| s.id == id && s.capturing(channel))
        {
            self.persist_queued(Some((channel, index)), Some(channel))?;
            self.channels
                .capture
                .as_mut()
                .unwrap()
                .received(channel, id);
        }
        Ok(())
    }

    pub(super) fn start_capture(
        &mut self,
        barrier: CheckpointBarrier,
        cut: Option<(InputChannelInfo, usize)>,
    ) -> Result<()> {
        let writer = self.channels.writer.clone().unwrap_or_else(|| {
            let subtask = self.channels.subtask;
            Arc::new(match &self.channels.storage {
                Some(storage) => ChannelStateWriterImpl::from_storage(subtask, storage.clone()),
                None => ChannelStateWriterImpl::new(subtask, self.storage.clone()),
            })
        });
        let mut capture = InputCapture::start(writer.clone(), barrier, self.open.iter().copied())?;
        self.channels.writers.insert(barrier.id, writer);
        for &channel in &self.blocked {
            capture.received(channel, barrier.id);
        }
        self.channels.capture = Some(capture);
        self.persist_queued(cut, None)?;
        if let Some((channel, _)) = cut {
            self.channels
                .capture
                .as_mut()
                .unwrap()
                .received(channel, barrier.id);
        }
        for channel in self.alignment.resume_after_timeout() {
            self.blocked.remove(&channel);
        }
        Ok(())
    }

    pub(super) fn finish_capture(&mut self, id: u64) -> Result<()> {
        if self.channels.capture.as_ref().is_some_and(|s| s.id == id) {
            self.channels.capture.take().unwrap().finish()?;
        }
        Ok(())
    }

    pub(super) fn broadcast_barrier(
        &mut self,
        barrier: CheckpointBarrier,
    ) -> Result<Option<ChannelStateWriteResult>> {
        let unaligned = barrier.options == BarrierOptions::Unaligned;
        if let Some(partition) = &mut self.channels.partition {
            partition.broadcast_event(NetworkEvent::Barrier(barrier), unaligned)?;
        }
        if !unaligned {
            return Ok(None);
        }
        let writer = &self.channels.writers[&barrier.id];
        let mut buffers = match &self.channels.partition {
            Some(partition) => partition.snapshot_inflight_buffers()?,
            None => vec![Vec::new()],
        };
        if let Some(codec) = &self.channels.output_codec {
            for element in &self.output {
                let mut buffer = codec.encode(element)?;
                if self.channels.partition.is_some() {
                    // The unsent task tail follows the network's sealed frames.
                    let len = i32::try_from(buffer.readable_bytes())
                        .map_err(|_| error("oversized output record"))?;
                    let mut frame = len.to_be_bytes().to_vec();
                    frame.extend_from_slice(buffer.as_slice());
                    buffer = owned_buffer(frame);
                }
                for fifo in &mut buffers {
                    fifo.push(buffer.clone());
                }
            }
        }
        for (index, data) in buffers.into_iter().enumerate() {
            if !data.is_empty() {
                let info = ResultSubpartitionInfo {
                    partition_index: 0,
                    subpartition_index: index as u32,
                };
                writer.add_output_data(barrier.id, info, SEQUENCE_NUMBER_UNKNOWN, data)?;
            }
        }
        writer.finish_output(barrier.id)?;
        writer.get_and_remove_write_result(barrier.id).map(Some)
    }

    pub(super) fn restore_channels(
        &mut self,
        state: &mut OperatorSubtaskState,
    ) -> Result<Vec<(InputChannelInfo, StreamElement<I>)>> {
        let reader = &self.channels.reader;
        // Existing managed-operator decoders accept inline handles. Resolve
        // registry URIs here before crossing the operator boundary.
        if self.channels.storage.is_some() {
            for handle in &mut state.managed_operator_state {
                handle.delegate = StreamStateHandle::Inline(reader.read_handle(&handle.delegate)?);
            }
        }
        let input = reader.read_input_data(&state.input_channel_state)?;
        let output = reader.read_output_data(&state.result_subpartition_state)?;
        let mut replay = Vec::new();
        for (info, buffer) in input {
            if !self.open.contains(&info) {
                return Err(error("unknown restored input channel"));
            }
            let codec = self
                .channels
                .input_codec
                .as_ref()
                .ok_or_else(|| error("missing restored input serializer"))?;
            replay.push((info, codec.decode(&buffer)?));
        }
        if let Some(partition) = &self.channels.partition {
            let mut buffers: Vec<Vec<_>> = (0..partition.number_of_subpartitions())
                .map(|_| Vec::new())
                .collect();
            for (info, buffer) in output {
                buffers
                    .get_mut(info.subpartition_index as usize)
                    .filter(|_| info.partition_index == 0)
                    .ok_or_else(|| error("unknown restored subpartition"))?
                    .push(buffer);
            }
            partition.restore_inflight_buffers(&buffers)?;
        } else {
            let mut restored = Vec::new();
            for (info, buffer) in output {
                if info.partition_index != 0 || info.subpartition_index != 0 {
                    return Err(error("missing restored network partition"));
                }
                let codec = self
                    .channels
                    .output_codec
                    .as_ref()
                    .ok_or_else(|| error("missing restored output serializer"))?;
                restored.push(codec.decode(&buffer)?);
            }
            restored.append(&mut self.output);
            self.output = restored;
        }
        state.input_channel_state.clear();
        state.result_subpartition_state.clear();
        Ok(replay)
    }
}
