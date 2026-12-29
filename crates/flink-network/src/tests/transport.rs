use super::*;
use flink_core::{Buffer, DataType, MemorySegment};
use rh_common_error::RhError;

fn data(value: u8) -> Buffer {
    Buffer::new(MemorySegment::from_vec(vec![value]), Arc::new(drop))
}

fn gate(outputs: &[PipelinedSubpartition]) -> Result<SingleInputGate> {
    let channels = outputs
        .iter()
        .enumerate()
        .map(|(i, output)| {
            Ok(Box::new(LocalInputChannel::from_subpartition(
                info(i as u32),
                output,
            )?) as Box<dyn InputChannel>)
        })
        .collect::<Result<_>>()?;
    SingleInputGate::new(0, channels)
}

fn expect_data(item: Option<(InputChannelInfo, BufferOrEvent)>, channel: u32, bytes: &[u8]) {
    let Some((source, BufferOrEvent::Buffer(buffer))) = item else {
        panic!("expected data")
    };
    assert_eq!(source, info(channel));
    assert_eq!(buffer.as_slice(), bytes);
}

fn expect_event(
    item: Option<(InputChannelInfo, BufferOrEvent)>,
    channel: u32,
    expected: NetworkEvent,
    priority: bool,
) {
    let Some((
        source,
        BufferOrEvent::Event {
            event,
            priority: actual,
        },
    )) = item
    else {
        panic!("expected event")
    };
    assert_eq!(source, info(channel));
    assert_eq!(event, expected);
    assert_eq!(actual, priority);
}

#[test]
fn partition_frames_across_segments_and_tracks_backlog_and_terminal_events() -> Result<()> {
    assert!(PipelinedResultPartition::new(id(), 0, 8).is_err());
    assert!(PipelinedResultPartition::new(id(), 1, 0).is_err());
    let mut p = PipelinedResultPartition::new(id(), 2, 5)?;
    assert!(p.emit_record(Bytes::new(), 0).is_err());
    p.setup()?;
    let output = p.subpartition(0)?;
    assert_eq!(p.partition_id(), output.partition_id());
    assert_eq!(p.number_of_subpartitions(), 2);
    assert!(p.emit_record(Bytes::new(), 2).is_err());
    assert!(p.create_subpartition_view(2).is_err());
    let mut view = p.create_subpartition_view(0)?;
    assert!(p.create_subpartition_view(0).is_err());
    let mut other = p.create_subpartition_view(1)?;
    p.emit_record(Bytes::from_static(b"abc"), 0)?;
    p.broadcast_record(Bytes::from_static(b"X"))?;
    p.broadcast_event(NetworkEvent::EndOfData, false)?;
    p.finish()?;
    p.finish()?;
    assert!(p.is_finished());
    assert!(p.flush_all().is_err());
    assert!(p.setup().is_err());
    let mut frame = Vec::new();
    for i in 0..3 {
        let item = view.next_buffer()?.unwrap();
        assert_eq!(item.sequence_number, i);
        assert_eq!(item.backlog, 2 - i as usize);
        assert_eq!(
            item.next_data_type,
            Some(if i < 2 {
                DataType::DataBuffer
            } else {
                DataType::EndOfData
            })
        );
        frame.extend_from_slice(item.buffer.as_slice());
    }
    assert_eq!(frame, b"\0\0\0\x03abc\0\0\0\x01X");
    assert_eq!(
        other.next_buffer()?.unwrap().buffer.as_slice(),
        b"\0\0\0\x01X"
    );
    for v in [&mut view, &mut other] {
        for event in [NetworkEvent::EndOfData, NetworkEvent::EndOfPartition] {
            assert_eq!(
                EventSerializer::from_buffer(&v.next_buffer()?.unwrap().buffer)?,
                event
            );
        }
        assert!(v.next_buffer()?.is_none());
        v.acknowledge_all_data_processed();
        v.release_all_resources()?;
        assert!(v.is_released());
        assert!(v.next_buffer().is_err());
    }
    assert!(output.is_acknowledged());
    Ok(())
}

#[test]
fn backpressured_broadcast_can_be_retried_without_partial_frames() -> Result<()> {
    let global = DefaultNetworkBufferPool::new(2, 5)?;
    let pool = global.create_buffer_pool(1, 2)?;
    let mut p = PipelinedResultPartition::new(id(), 2, 5)?.with_buffer_pool(pool.clone());
    p.setup()?;
    let mut a = p.create_subpartition_view(0)?;
    let mut b = p.create_subpartition_view(1)?;
    let held = pool.request_buffer()?.unwrap();
    assert_eq!(
        error_code(p.broadcast_record(Bytes::from_static(b"X"))),
        ErrorCode::Backpressure
    );
    assert!(a.next_buffer()?.is_none() && b.next_buffer()?.is_none());
    drop(held);
    p.broadcast_record(Bytes::from_static(b"X"))?;
    let probe = Probe::new();
    let mut ready = p.available();
    probe.pending(&mut ready);
    for view in [&mut a, &mut b] {
        let item = view.next_buffer()?.unwrap();
        assert_eq!(item.buffer.as_slice(), b"\0\0\0\x01X");
        assert_eq!(item.sequence_number, 0);
        assert!(view.next_buffer()?.is_none());
    }
    probe.wait();
    run(ready)?;
    p.broadcast_record(Bytes::from_static(b"Y"))?;
    p.release(Some(RhError::new(
        ErrorCode::Cancelled,
        "cancelled producer",
    )));
    assert_eq!(error_code(b.next_buffer()), ErrorCode::Cancelled);
    assert_eq!(pool.available_segments(), 2);
    Ok(())
}

#[test]
fn round_robin_priority_alignment_and_end_of_partition() -> Result<()> {
    let outputs = [
        PipelinedSubpartition::new(id(), 0),
        PipelinedSubpartition::new(id(), 0),
    ];
    let mut gate = gate(&outputs)?;
    gate.setup()?;
    gate.request_partitions()?;
    assert_eq!(gate.gate_index(), 0);
    assert_eq!(gate.number_of_input_channels(), 2);
    assert_eq!(gate.channel_infos(), [info(0), info(1)]);
    assert!(gate.channel(2).is_none());
    assert!(gate.poll_next()?.is_none());
    for (i, output) in outputs.iter().enumerate() {
        output.enqueue(data(i as u8))?;
        output.enqueue(data(i as u8 + 2))?;
    }
    expect_data(gate.poll_next()?, 0, &[0]);
    expect_data(run(gate.next())?, 1, &[1]);
    gate.block_consumption(info(0))?;
    expect_data(gate.poll_next()?, 1, &[3]);
    assert!(gate.poll_next()?.is_none());
    let cancel = NetworkEvent::CancelCheckpoint(1);
    let probe = Probe::new();
    let mut priority = gate.priority_event_available();
    probe.pending(&mut priority);
    outputs[0].enqueue(EventSerializer::to_buffer(&cancel, true))?;
    probe.wait();
    run(priority)?;
    expect_event(run(gate.next())?, 0, cancel, true);
    assert!(gate.poll_next()?.is_none());
    gate.resume_consumption(info(0))?;
    expect_data(gate.poll_next()?, 0, &[2]);
    let aligned = NetworkEvent::Barrier(barrier(2));
    outputs[0].enqueue(EventSerializer::to_buffer(&aligned, false))?;
    outputs[0].enqueue(data(4))?;
    expect_event(gate.poll_next()?, 0, aligned, false);
    assert!(gate.poll_next()?.is_none());
    outputs[1].enqueue(EventSerializer::to_buffer(
        &NetworkEvent::EndOfPartition,
        false,
    ))?;
    expect_event(gate.poll_next()?, 1, NetworkEvent::EndOfPartition, false);
    assert_eq!(gate.unfinished_channels(), [info(0)]);
    assert!(gate.channel(1).unwrap().is_released());
    assert!(gate.resume_consumption(info(1)).is_err());
    assert!(gate
        .block_consumption(InputChannelInfo {
            gate_index: 2,
            channel_index: 0
        })
        .is_err());
    gate.resume_consumption(info(0))?;
    expect_data(gate.poll_next()?, 0, &[4]);
    outputs[0].enqueue(EventSerializer::to_buffer(
        &NetworkEvent::EndOfPartition,
        false,
    ))?;
    expect_event(gate.poll_next()?, 0, NetworkEvent::EndOfPartition, false);
    assert!(gate.is_finished());
    assert!(run(gate.next())?.is_none());
    run(gate.priority_event_available())
}

#[test]
fn a_later_channel_wakes_next_and_priority_preempts_regular_data() -> Result<()> {
    let outputs = [
        PipelinedSubpartition::new(id(), 0),
        PipelinedSubpartition::new(id(), 0),
    ];
    let mut gate = gate(&outputs)?;
    let probe = Probe::new();
    let mut next = gate.next();
    probe.pending(&mut next);
    outputs[1].enqueue(data(42))?;
    probe.wait();
    expect_data(run(next)?, 1, &[42]);
    outputs[0].enqueue(data(1))?;
    let mut priority = gate.priority_event_available();
    probe.pending(&mut priority);
    let event = NetworkEvent::Barrier(barrier(3).as_unaligned());
    outputs[1].enqueue(EventSerializer::to_buffer(&event, true))?;
    probe.wait();
    run(priority)?;
    expect_event(gate.poll_next()?, 1, event, true);
    expect_data(gate.poll_next()?, 0, &[1]);
    Ok(())
}

#[test]
fn barrier_promotion_timeout_and_abort_preserve_queued_data() -> Result<()> {
    let mut p = PipelinedResultPartition::new(id(), 1, 5)?;
    p.setup()?;
    let mut gate = gate(p.outputs())?;
    gate.checkpoint_started(barrier(9))?;
    assert_eq!(
        error_code(gate.checkpoint_started(barrier(8))),
        ErrorCode::Checkpoint
    );
    gate.checkpoint_stopped(9)?;
    gate.checkpoint_started(barrier(10))?;
    p.emit_record(Bytes::from_static(b"x"), 0)?;
    p.broadcast_event(NetworkEvent::Barrier(barrier(10)), false)?;
    gate.convert_to_priority_event(0, 1)?;
    expect_event(
        gate.poll_next()?,
        0,
        NetworkEvent::Barrier(barrier(10).as_unaligned()),
        true,
    );
    p.broadcast_event(NetworkEvent::Barrier(barrier(11)), false)?;
    let mut ready = gate.priority_event_available();
    let probe = Probe::new();
    probe.pending(&mut ready);
    p.aligned_barrier_timeout(11)?;
    probe.wait();
    run(ready)?;
    expect_event(
        gate.poll_next()?,
        0,
        NetworkEvent::Barrier(barrier(11).as_unaligned()),
        true,
    );
    p.broadcast_event(
        NetworkEvent::BarrierAnnouncement {
            barrier: barrier(12),
            sequence_number: 4,
        },
        true,
    )?;
    p.broadcast_event(NetworkEvent::Barrier(barrier(12)), false)?;
    p.abort_checkpoint(12, &RhError::new(ErrorCode::Checkpoint, "abort"));
    expect_data(gate.poll_next()?, 0, b"\0\0\0\x01x");
    assert!(gate.poll_next()?.is_none());
    assert!(gate.convert_to_priority_event(9, 0).is_err());
    Ok(())
}

#[test]
fn unknown_channel_transfers_request_and_checkpoint_state_exactly_once() -> Result<()> {
    let output = PipelinedSubpartition::new(id(), 1);
    let placeholder = || Box::new(PlaceholderUnknownInputChannel::new(info(0), output.clone()));
    assert!(placeholder().into_local(id()).is_err());
    assert!(placeholder()
        .into_remote("127.0.0.1:7".parse().unwrap(), output.partition_id())
        .is_err());
    let mut released = placeholder();
    released.release_all_resources()?;
    assert!(released.into_local(output.partition_id()).is_err());
    let mut unknown: Box<dyn UnknownInputChannel> = placeholder();
    unknown.request_subpartitions()?;
    unknown.checkpoint_started(barrier(9))?;
    output.enqueue(data(3))?;
    assert!(unknown.next_buffer()?.is_none());
    let mut local = unknown.into_local(output.partition_id())?;
    assert_eq!(local.channel_info(), info(0));
    assert_eq!(local.partition_id(), output.partition_id());
    assert!(local.checkpoint_started(barrier(8)).is_err());
    assert_eq!(local.next_buffer()?.unwrap().buffer.as_slice(), &[3]);
    assert!(output.create_view().is_err());
    local.release_all_resources()?;
    assert!(local.is_released());
    assert!(local.next_buffer().is_err());
    assert!(output.enqueue(data(1)).is_err());
    Ok(())
}

#[test]
fn gate_rejects_invalid_identities_and_releases_unfinished_channels_on_drop() -> Result<()> {
    let output = PipelinedSubpartition::new(id(), 0);
    let invalid = Box::new(PlaceholderUnknownInputChannel::new(info(1), output.clone()));
    assert!(SingleInputGate::new(0, vec![invalid]).is_err());
    let mut empty = SingleInputGate::new(0, vec![])?;
    assert!(empty.is_finished());
    assert!(run(empty.next())?.is_none());
    let mut gate = gate(std::slice::from_ref(&output))?;
    gate.setup()?;
    drop(gate);
    assert!(output.enqueue(data(2)).is_err());
    Ok(())
}

#[derive(Default)]
pub(super) struct Faults {
    pub send: Vec<NetworkAction>,
    pub receive: Vec<NetworkAction>,
}

impl NetworkFaultInjector for Faults {
    fn before_send(&self, _: ResultPartitionID, _: u32, seq: i32) -> Result<NetworkAction> {
        Ok(self
            .send
            .get(seq as usize)
            .copied()
            .unwrap_or(NetworkAction::Pass))
    }
    fn before_receive(&self, _: InputChannelInfo, seq: i32) -> Result<NetworkAction> {
        Ok(self
            .receive
            .get(seq as usize)
            .copied()
            .unwrap_or(NetworkAction::Pass))
    }
}

#[test]
fn injected_send_drop_duplicate_and_delay_respect_order_and_backlog() -> Result<()> {
    let mut p = PipelinedResultPartition::new(id(), 1, 8)?;
    let mut gate = gate(p.outputs())?;
    p.set_fault_injector(Some(Arc::new(Faults {
        send: vec![
            NetworkAction::Drop,
            NetworkAction::Duplicate,
            NetworkAction::Delay(Duration::from_millis(15)),
        ],
        ..Faults::default()
    })));
    let output = p.subpartition(0)?;
    output.enqueue(data(0))?;
    output.enqueue(data(1))?;
    for _ in 0..2 {
        expect_data(gate.poll_next()?, 0, &[1]);
    }
    output.enqueue(data(2))?;
    output.enqueue(data(3))?;
    assert!(gate.poll_next()?.is_none());
    expect_data(run(gate.next())?, 0, &[2]);
    expect_data(run(gate.next())?, 0, &[3]);
    Ok(())
}

#[test]
fn priority_duplicate_does_not_discard_delayed_receive_and_dropped_barrier_unblocks() -> Result<()>
{
    let output = PipelinedSubpartition::new(id(), 0);
    let mut local = LocalInputChannel::from_subpartition(info(0), &output)?;
    local.set_fault_injector(Some(Arc::new(Faults {
        receive: vec![
            NetworkAction::Delay(Duration::from_millis(15)),
            NetworkAction::Duplicate,
            NetworkAction::Drop,
        ],
        ..Faults::default()
    })));
    let mut gate = SingleInputGate::new(0, vec![Box::new(local)])?;
    output.enqueue(data(9))?;
    assert!(gate.poll_next()?.is_none());
    let event = NetworkEvent::CancelCheckpoint(11);
    output.enqueue(EventSerializer::to_buffer(&event, true))?;
    for _ in 0..2 {
        expect_event(gate.poll_next()?, 0, event.clone(), true);
    }
    expect_data(run(gate.next())?, 0, &[9]);
    output.enqueue(EventSerializer::to_buffer(
        &NetworkEvent::Barrier(barrier(12)),
        false,
    ))?;
    output.enqueue(data(10))?;
    expect_data(run(gate.next())?, 0, &[10]);
    Ok(())
}

#[test]
fn dropped_priority_cannot_bypass_an_explicit_block() -> Result<()> {
    let output = PipelinedSubpartition::new(id(), 0);
    let mut local = LocalInputChannel::from_subpartition(info(0), &output)?;
    local.set_fault_injector(Some(Arc::new(Faults {
        receive: vec![NetworkAction::Drop],
        ..Faults::default()
    })));
    let mut gate = SingleInputGate::new(0, vec![Box::new(local)])?;
    gate.block_consumption(info(0))?;
    output.enqueue(data(5))?;
    output.enqueue(EventSerializer::to_buffer(
        &NetworkEvent::CancelCheckpoint(2),
        true,
    ))?;
    assert!(gate.poll_next()?.is_none());
    gate.resume_consumption(info(0))?;
    expect_data(gate.poll_next()?, 0, &[5]);
    Ok(())
}

#[test]
fn barrier_recyclers_can_reenter_the_subpartition_during_promotion_and_abort() -> Result<()> {
    let mut p = PipelinedResultPartition::new(id(), 1, 64)?;
    p.setup()?;
    let output = p.subpartition(0)?;
    let mut view = output.create_view()?;
    for checkpoint in [1, 2] {
        let target = output.clone();
        let mut event = Buffer::new(
            MemorySegment::allocate(64),
            Arc::new(move |_| {
                target.enqueue(data(7)).unwrap();
            }),
        );
        EventSerializer::write_to_buffer(
            &NetworkEvent::Barrier(barrier(checkpoint)),
            false,
            &mut event,
        )?;
        output.enqueue(event)?;
        if checkpoint == 1 {
            p.aligned_barrier_timeout(checkpoint)?;
            assert_eq!(
                view.next_buffer()?.unwrap().buffer.data_type,
                DataType::PrioritizedEventBuffer
            );
        } else {
            p.abort_checkpoint(checkpoint, &RhError::new(ErrorCode::Checkpoint, "abort"));
        }
        assert_eq!(view.next_buffer()?.unwrap().buffer.as_slice(), &[7]);
        assert!(view.next_buffer()?.is_none());
    }
    Ok(())
}
