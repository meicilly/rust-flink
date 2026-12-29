use super::{barrier, SECOND as B};
use crate::{
    channel::{owned_buffer, ChannelStateWriter},
    ChannelStatePersister, ChannelStateReader, ChannelStateWriterImpl, CheckpointTriggerTarget,
    CheckpointedInputGate, MemoryCheckpointStreamFactory, DEFAULT_INPUT as A,
};
use flink_core::{
    AttemptNumber, DataType, ExecutionAttemptID, ExecutionVertexID, IntermediateResultPartitionID,
    ResultPartitionID, SubtaskIndex,
};
use flink_network::{
    BarrierOptions, BufferOrEvent, CheckpointBarrier, DefaultNetworkBufferPool, EventSerializer,
    LocalInputChannel, NetworkBufferPool, NetworkEvent, PipelinedSubpartition,
    ResultSubpartitionInfo, SingleInputGate,
};
use flink_state::{
    CheckpointStateOutputStream, CheckpointStreamFactory, CheckpointedStateScope,
    FsCheckpointStorage, StreamStateHandle,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    sync::{mpsc, Arc, Mutex},
    time::Duration,
};

const OUTPUT: ResultSubpartitionInfo = ResultSubpartitionInfo {
    partition_index: 0,
    subpartition_index: 1,
};

struct SlowStorage {
    entered: mpsc::Sender<()>,
    resume: Mutex<mpsc::Receiver<()>>,
}

impl CheckpointStreamFactory for SlowStorage {
    fn create_checkpoint_state_output_stream(
        &self,
        scope: CheckpointedStateScope,
    ) -> Result<Box<dyn CheckpointStateOutputStream>> {
        self.entered.send(()).unwrap();
        self.resume
            .lock()
            .unwrap()
            .recv_timeout(Duration::from_secs(5))
            .expect("storage blocked the submitting thread");
        MemoryCheckpointStreamFactory.create_checkpoint_state_output_stream(scope)
    }

    fn duplicate(
        &self,
        _: &[StreamStateHandle],
        _: CheckpointedStateScope,
    ) -> Result<Vec<StreamStateHandle>> {
        unreachable!()
    }
}

#[tokio::test]
async fn stalled_storage_releases_network_credits_before_finishing_the_write() -> Result<()> {
    let (entered, waiting) = mpsc::channel();
    let (resume, blocked) = mpsc::channel();
    let writer = ChannelStateWriterImpl::new(
        SubtaskIndex(0),
        Arc::new(SlowStorage {
            entered,
            resume: Mutex::new(blocked),
        }),
    );
    let pool = DefaultNetworkBufferPool::new(1, 16)?.create_buffer_pool(1, 1)?;
    let mut buffer = pool.request_buffer()?.unwrap();
    buffer.try_as_mut_slice().unwrap().fill(42);
    writer.start(1, BarrierOptions::Unaligned)?;
    writer.add_output_data(1, OUTPUT, 0, vec![buffer])?;
    waiting.recv_timeout(Duration::from_secs(5)).unwrap();
    let mut recycled = pool.request_buffer()?.expect("writer held the only lease");
    recycled.try_as_mut_slice().unwrap().fill(0);
    assert!(writer
        .add_output_data(1, OUTPUT, 0, vec![recycled])
        .is_err());
    writer.finish_output(1)?;
    writer.finish_input(1)?;
    let result = writer.get_and_remove_write_result(1)?;
    assert!(writer.get_and_remove_write_result(1).is_err());
    resume.send(()).unwrap();
    assert!(result.input.await?.is_empty());
    let data = ChannelStateReader::default().read_output_data(&result.output.await?)?;
    assert_eq!(data[0].1.as_slice(), &[42; 16]);
    writer.release_checkpoint(1)
}

#[tokio::test]
async fn overtaken_prefix_and_interleaved_channels_validate_before_replay() -> Result<()> {
    let writer = Arc::new(ChannelStateWriterImpl::new(
        SubtaskIndex(2),
        Arc::new(MemoryCheckpointStreamFactory),
    ));
    let mut a = ChannelStatePersister::new(writer.clone(), A);
    let mut b = ChannelStatePersister::new(writer.clone(), B);
    let event = EventSerializer::to_buffer(&NetworkEvent::Barrier(barrier(2).as_unaligned()), true);
    assert_eq!(a.check_for_barrier(&event)?, Some(2));
    writer.start(2, BarrierOptions::Unaligned)?;
    b.start_persisting(2, vec![owned_buffer(vec![1])])?;
    let mut known = owned_buffer(vec![2]);
    known.compressed = true;
    known.data_type = DataType::DataBufferWithClearEnd;
    a.start_persisting(2, vec![known])?;
    a.maybe_persist(&owned_buffer(vec![99]))?;
    b.maybe_persist(&owned_buffer(vec![3]))?;
    assert_eq!(b.check_for_barrier(&event)?, Some(2));
    b.maybe_persist(&owned_buffer(vec![100]))?;
    writer.finish_input(2)?;
    let result = writer.get_and_remove_write_result(2)?;
    let mut handles = result.input.await?;
    writer.finish_output(2)?;
    assert!(result.output.await?.is_empty());
    let reader = ChannelStateReader::default().for_checkpoint(2);
    let frames = reader.read_input_data(&handles)?;
    assert_eq!(
        frames
            .iter()
            .map(|(c, b)| (*c, b.as_slice()[0]))
            .collect::<Vec<_>>(),
        [(B, 1), (A, 2), (B, 3)]
    );
    assert!(frames[1].1.compressed);
    assert_eq!(frames[1].1.data_type, DataType::DataBufferWithClearEnd);
    assert!(reader
        .clone()
        .for_checkpoint(3)
        .read_input_data(&handles)
        .is_err());
    handles[0].offsets[0] += 1;
    assert!(reader.read_input_data(&handles).is_err());
    handles[0].offsets[0] -= 1;
    let StreamStateHandle::Inline(bytes) = &handles[0].delegate else {
        unreachable!()
    };
    let mut bytes = bytes.to_vec();
    bytes[0] ^= 1;
    for handle in &mut handles {
        handle.delegate = StreamStateHandle::Inline(bytes.clone().into());
    }
    let error = reader.read_input_data(&handles).err().unwrap();
    assert!(error.message.contains("CRC32"));
    Ok(())
}

#[tokio::test]
async fn abort_removes_only_the_failed_writers_published_side() -> Result<()> {
    let storage = FsCheckpointStorage::new(Default::default(), "mem://job/cuts", None, 0, 32)?;
    let first = ChannelStateWriterImpl::from_storage(SubtaskIndex(0), storage.clone());
    let second = ChannelStateWriterImpl::from_storage(SubtaskIndex(1), storage.clone());
    for writer in [&first, &second] {
        writer.start(3, BarrierOptions::Unaligned)?;
        writer.add_output_data(3, OUTPUT, 0, vec![owned_buffer(vec![10])])?;
        writer.finish_output(3)?;
    }
    let failed = first.get_and_remove_write_result(3)?;
    let kept = second.get_and_remove_write_result(3)?;
    let discarded = failed.output.await?;
    let retained = kept.output.await?;
    let reader = ChannelStateReader::new(storage).for_checkpoint(3);
    assert_eq!(reader.read_output_data(&discarded)?.len(), 1);
    first.abort(3, &RhError::new(ErrorCode::Checkpoint, "declined"), true);
    assert!(failed.input.await.is_err());
    assert!(reader.read_output_data(&discarded).is_err());
    second.finish_input(3)?;
    assert!(kept.input.await?.is_empty());
    second.release_checkpoint(3)?;
    second.close()?;
    assert_eq!(reader.read_output_data(&retained)?[0].1.as_slice(), &[10]);
    first.close()
}

#[derive(Default)]
struct Target(Vec<CheckpointBarrier>);

impl CheckpointTriggerTarget for Target {
    fn trigger_checkpoint_on_barrier(&mut self, barrier: CheckpointBarrier) -> Result<()> {
        self.0.push(barrier);
        Ok(())
    }

    fn abort_checkpoint_on_barrier(&mut self, _: u64) -> Result<()> {
        unreachable!()
    }
}

fn gate() -> Result<(
    CheckpointedInputGate<SingleInputGate, Target>,
    [PipelinedSubpartition; 2],
)> {
    let id = ResultPartitionID {
        partition_id: IntermediateResultPartitionID {
            intermediate_data_set_id: Default::default(),
            partition_number: 0,
        },
        producer_id: ExecutionAttemptID {
            execution_graph_id: Default::default(),
            execution_vertex_id: ExecutionVertexID {
                job_vertex_id: Default::default(),
                subtask_index: SubtaskIndex(0),
            },
            attempt_number: AttemptNumber(0),
        },
    };
    let outputs = [0, 1].map(|n| PipelinedSubpartition::new(id, n));
    let gate = SingleInputGate::new(
        0,
        vec![
            Box::new(LocalInputChannel::from_subpartition(A, &outputs[0])?),
            Box::new(LocalInputChannel::from_subpartition(B, &outputs[1])?),
        ],
    )?;
    Ok((CheckpointedInputGate::new(gate, Target::default()), outputs))
}

#[tokio::test]
async fn input_gate_records_the_lagging_channel_and_replays_it_before_live_data() -> Result<()> {
    let writer = Arc::new(ChannelStateWriterImpl::new(
        SubtaskIndex(0),
        Arc::new(MemoryCheckpointStreamFactory),
    ));
    let (mut original, [a, b]) = gate()?;
    original.set_channel_state_writer(writer.clone());
    let barrier = barrier(4).as_unaligned();
    let event = EventSerializer::to_buffer(&NetworkEvent::Barrier(barrier), true);
    a.enqueue(owned_buffer(vec![20]))?;
    a.enqueue(event.clone())?;
    b.enqueue(owned_buffer(vec![10]))?;
    assert!(matches!(
        original.poll_next()?,
        Some((A, BufferOrEvent::Event { priority: true, .. }))
    ));
    assert_eq!(original.target().0, [barrier]);
    writer.finish_output(4)?;
    let result = writer.get_and_remove_write_result(4)?;
    assert!(result.output.await?.is_empty());
    for expected in [B, A] {
        assert_eq!(original.poll_next()?.unwrap().0, expected);
    }
    b.enqueue(event)?;
    assert_eq!(original.poll_next()?.unwrap().0, B);
    assert!(!original.handler().is_aligning());
    assert_eq!(original.target().0, [barrier]);

    let (mut restored, [live, _]) = gate()?;
    live.enqueue(owned_buffer(vec![30]))?;
    restored.restore_input_channels(&ChannelStateReader::default(), &result.input.await?)?;
    for (expected, value) in [(B, 10), (A, 30)] {
        let (channel, BufferOrEvent::Buffer(buffer)) = restored.poll_next()?.unwrap() else {
            panic!("unexpected event")
        };
        assert_eq!(channel, expected);
        assert_eq!(buffer.as_slice(), &[value]);
    }
    assert!(restored.poll_next()?.is_none());
    Ok(())
}
