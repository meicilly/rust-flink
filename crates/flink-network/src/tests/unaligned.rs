use super::*;
use crate::codec::owned_buffer;
use flink_core::{Buffer, DataType};
use std::future::poll_fn;
use tokio::net::TcpListener;
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(3);
const LOOPBACK: &str = "127.0.0.1:0";

fn checkpoint() -> NetworkEvent {
    NetworkEvent::Barrier(barrier(7).as_unaligned())
}

fn emit(writer: &mut dyn ResultPartitionWriter, value: u8) -> Result<()> {
    writer.emit_record(Bytes::from(vec![value]), 0)
}

fn frame(value: u8) -> [u8; 5] {
    [0, 0, 0, 1, value]
}

fn assert_frames(buffers: &[Buffer], expected: &[u8]) {
    assert_eq!(buffers.len(), expected.len());
    for (buffer, &value) in buffers.iter().zip(expected) {
        assert_eq!(buffer.data_type, DataType::DataBuffer);
        assert_eq!(buffer.as_slice(), frame(value));
    }
}

fn assert_barrier(item: &BufferAndBacklog, sequence: i32, backlog: usize) -> Result<()> {
    assert_eq!(item.buffer.data_type, DataType::PrioritizedEventBuffer);
    assert_eq!(EventSerializer::from_buffer(&item.buffer)?, checkpoint());
    assert_eq!((item.sequence_number, item.backlog), (sequence, backlog));
    assert_eq!(item.next_data_type, Some(DataType::DataBuffer));
    Ok(())
}

// Independent bit-at-a-time reference for checking the wire checksum and
// constructing malformed snapshots that still pass checksum verification.
fn with_crc(body: &[u8]) -> Vec<u8> {
    let mut crc = u32::MAX;
    for &byte in body {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            crc = (crc >> 1) ^ if crc & 1 != 0 { 0xEDB8_8320 } else { 0 };
        }
    }
    let mut bytes = body.to_vec();
    bytes.extend_from_slice(&(!crc).to_be_bytes());
    bytes
}

fn reject_snapshot(bytes: &[u8]) {
    assert_eq!(
        error_code(TcpInflightBuffers::decode(bytes)),
        ErrorCode::Serialization
    );
}

fn reject_field_change(body: &[u8], offset: usize, value: &[u8]) {
    let mut changed = body.to_vec();
    changed[offset..offset + value.len()].copy_from_slice(value);
    reject_snapshot(&with_crc(&changed));
}

fn channel_id(dataset: u8, partition_number: u32, subpartition_index: u32) -> TcpChannelId {
    TcpChannelId {
        partition_id: IntermediateResultPartitionID {
            intermediate_data_set_id: IntermediateDataSetID::from_bytes([dataset; 16]),
            partition_number,
        },
        subpartition_index,
    }
}

#[test]
fn binary_snapshot_is_canonical_and_preserves_each_fifo() -> Result<()> {
    assert_eq!(with_crc(b"123456789"), b"123456789\xcb\xf4\x39\x26");
    let empty = TcpInflightBuffers::default().encode()?;
    assert_eq!(empty, with_crc(b"FLIB\0\x01\0\0\0\0\0\0\0\0"));
    assert_eq!(TcpInflightBuffers::decode(&empty)?.encode()?, empty);

    // Include sparse subpartitions of the same partition and identical
    // partition numbers belonging to different datasets.
    let keys = [
        channel_id(2, 1, 0),
        channel_id(1, 1, 256),
        channel_id(1, 256, 0),
        channel_id(1, 1, 3),
    ];
    let mut snapshot = TcpInflightBuffers::default();
    for (i, key) in keys.into_iter().enumerate() {
        let value = i as u8;
        let mut sliced =
            owned_buffer(vec![0, value, 42, 0], DataType::DataBufferWithClearEnd).slice(1..3)?;
        sliced.compressed = true;
        snapshot.outputs.insert(
            key,
            vec![
                sliced,
                owned_buffer(frame(value).to_vec(), DataType::DataBuffer),
            ],
        );
        snapshot.inputs.insert(
            key,
            vec![owned_buffer(
                frame(value + 10).to_vec(),
                DataType::DataBuffer,
            )],
        );
    }
    let mut reversed = TcpInflightBuffers::default();
    for key in keys.into_iter().rev() {
        reversed.inputs.insert(key, snapshot.inputs[&key].clone());
        reversed.outputs.insert(key, snapshot.outputs[&key].clone());
    }
    let bytes = snapshot.encode()?;
    assert_eq!(bytes, snapshot.encode()?);
    assert_eq!(bytes, reversed.encode()?);
    assert_eq!(bytes, with_crc(&bytes[..bytes.len() - 4]));
    // First of three output partitions, including the canonical attempt
    // and the first of its two subpartition indices.
    assert_eq!(&bytes[6..10], &3_u32.to_be_bytes());
    assert_eq!(&bytes[10..26], &[1; 16]);
    assert_eq!(&bytes[26..30], &1_u32.to_be_bytes());
    assert_eq!(&bytes[30..70], &[0; 40]);
    assert_eq!(&bytes[70..74], &2_u32.to_be_bytes());
    assert_eq!(&bytes[74..78], &3_u32.to_be_bytes());

    let decoded = TcpInflightBuffers::decode(&bytes)?;
    assert_eq!(decoded.encode()?, bytes);
    for (i, key) in keys.into_iter().enumerate() {
        let output = &decoded.outputs[&key];
        assert_eq!(output[0].data_type, DataType::DataBufferWithClearEnd);
        assert!(output[0].compressed);
        assert_eq!(output[0].as_slice(), [i as u8, 42]);
        assert!(!output[1].compressed);
        assert_frames(&output[1..], &[i as u8]);
        assert_frames(&decoded.inputs[&key], &[i as u8 + 10]);
    }
    Ok(())
}

#[test]
fn binary_snapshot_rejects_corruption_and_malformed_fields_even_with_valid_crc() -> Result<()> {
    let key = channel_id(1, 2, 3);
    let mut snapshot = TcpInflightBuffers::default();
    snapshot.inputs.insert(
        key,
        vec![owned_buffer(frame(9).to_vec(), DataType::DataBuffer)],
    );
    let bytes = snapshot.encode()?;
    // Every bit of the header, channel identity, buffer and checksum.
    for index in 0..bytes.len() {
        let mut corrupted = bytes.clone();
        for bit in 0..8 {
            corrupted[index] ^= 1 << bit;
            reject_snapshot(&corrupted);
            corrupted[index] ^= 1 << bit;
        }
        reject_snapshot(&bytes[..index]);
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    reject_snapshot(&trailing);

    let body = &bytes[..bytes.len() - 4];
    for len in 0..body.len() {
        reject_snapshot(&with_crc(&body[..len]));
    }
    let mut extra = body.to_vec();
    extra.push(0);
    reject_snapshot(&with_crc(&extra));
    reject_field_change(body, 0, b"BAD!");
    reject_field_change(body, 4, &2_u16.to_be_bytes());
    const OUTPUT_COUNT: usize = 4 + 2;
    const INPUT_COUNT: usize = OUTPUT_COUNT + 4;
    const FIFO_COUNT: usize = INPUT_COUNT + 4 + 24;
    const TAG: usize = FIFO_COUNT + 4;
    for offset in [OUTPUT_COUNT, INPUT_COUNT, FIFO_COUNT, TAG + 2] {
        reject_field_change(body, offset, &u32::MAX.to_be_bytes());
    }
    reject_field_change(body, TAG, &[1]); // TCP EventBuffer
    reject_field_change(body, TAG, &[255]);
    reject_field_change(body, TAG + 1, &[2]); // Compression flag

    snapshot
        .outputs
        .insert(key, vec![EventSerializer::to_buffer(&checkpoint(), true)]);
    assert_eq!(error_code(snapshot.encode()), ErrorCode::Serialization);
    snapshot.outputs.insert(
        key,
        vec![owned_buffer(vec![0; MAX_FRAME_SIZE], DataType::DataBuffer)],
    );
    assert_eq!(error_code(snapshot.encode()), ErrorCode::Serialization);
    Ok(())
}

#[test]
fn binary_snapshot_rejects_duplicate_and_unordered_keys() -> Result<()> {
    let mut snapshot = TcpInflightBuffers::default();
    for key in [
        channel_id(1, 1, 1),
        channel_id(1, 1, 2),
        channel_id(1, 2, 1),
    ] {
        let fifo = vec![owned_buffer(frame(1).to_vec(), DataType::DataBuffer)];
        snapshot.outputs.insert(key, fifo.clone());
        snapshot.inputs.insert(key, fifo);
    }
    let bytes = snapshot.encode()?;
    let body = &bytes[..bytes.len() - 4];
    // Each FIFO holds one five-byte record. Change the second key at each
    // level to equal or precede the first, keeping counts and payloads intact.
    const FIFO: usize = 4 + 1 + 1 + 4 + 5;
    const FIRST_SUBPARTITION: usize = 4 + 2 + 4 + 60 + 4;
    const SECOND_SUBPARTITION: usize = FIRST_SUBPARTITION + 4 + FIFO;
    const SECOND_PARTITION: usize = SECOND_SUBPARTITION + 4 + FIFO;
    let second_input = body.len() - 2 * (24 + FIFO);
    for offset in [
        SECOND_SUBPARTITION,
        SECOND_PARTITION + 16,
        second_input + 20,
    ] {
        for value in [1_u32, 0] {
            reject_field_change(body, offset, &value.to_be_bytes());
        }
    }
    reject_field_change(body, FIRST_SUBPARTITION - 4, &u32::MAX.to_be_bytes());
    reject_field_change(body, SECOND_PARTITION + 20, &[1]); // Producer attempt
    Ok(())
}

#[test]
fn partition_snapshots_only_unconsumed_data_and_restores_each_fifo() -> Result<()> {
    let mut writer = PipelinedResultPartition::new(id(), 2, 5)?;
    writer.setup()?;
    let output = writer.subpartition(0)?;
    let mut view = output.create_view()?;
    emit(&mut writer, 0)?;
    assert_eq!(view.next_buffer()?.unwrap().buffer.as_slice(), frame(0));
    emit(&mut writer, 1)?;
    let cancel = NetworkEvent::CancelCheckpoint(6);
    writer.broadcast_event(cancel.clone(), false)?;
    emit(&mut writer, 2)?;
    writer.emit_record(Bytes::from_static(&[3]), 1)?;
    writer.broadcast_event(checkpoint(), false)?;

    let snapshot = writer.snapshot_inflight_buffers()?;
    assert_eq!(snapshot.len(), 2);
    assert_frames(&snapshot[0], &[1, 2]);
    assert_frames(&snapshot[1], &[3]);
    assert_barrier(&view.next_buffer()?.unwrap(), 1, 2)?;
    assert_frames(&output.snapshot_inflight_buffers()?, &[1, 2]);
    assert_eq!(view.next_buffer()?.unwrap().buffer.as_slice(), frame(1));
    assert_eq!(
        EventSerializer::from_buffer(&view.next_buffer()?.unwrap().buffer)?,
        cancel
    );
    assert_frames(&output.snapshot_inflight_buffers()?, &[2]);
    assert_eq!(view.next_buffer()?.unwrap().buffer.as_slice(), frame(2));
    assert!(view.next_buffer()?.is_none());

    let mut recovered = PipelinedResultPartition::new(id(), 2, 5)?;
    recovered.setup()?;
    emit(&mut recovered, 4)?;
    let mut first = recovered.create_subpartition_view(0)?;
    let mut second = recovered.create_subpartition_view(1)?;
    let probe = Probe::new();
    assert_eq!(second.peek_data_type(Some(&probe.waker))?, None);
    assert!(recovered.restore_inflight_buffers(&snapshot[..1]).is_err());
    let mut invalid = snapshot.clone();
    invalid[1].push(EventSerializer::to_buffer(&cancel, false));
    assert!(recovered.restore_inflight_buffers(&invalid).is_err());
    recovered.restore_inflight_buffers(&snapshot)?;
    probe.wait();
    emit(&mut recovered, 5)?;
    for (index, value) in [1, 2, 4, 5].into_iter().enumerate() {
        let item = first.next_buffer()?.unwrap();
        assert_eq!(item.buffer.as_slice(), frame(value));
        assert_eq!(
            (item.sequence_number, item.backlog),
            (index as i32, 3 - index)
        );
    }
    assert!(first.next_buffer()?.is_none());
    assert_eq!(second.next_buffer()?.unwrap().buffer.as_slice(), frame(3));
    assert!(second.next_buffer()?.is_none());
    Ok(())
}

#[test]
fn unaligned_barrier_seals_a_partial_frame_even_when_the_pool_is_full() -> Result<()> {
    let pool = DefaultNetworkBufferPool::new(1, 6)?.create_buffer_pool(1, 1)?;
    let mut writer = PipelinedResultPartition::new(id(), 1, 6)?.with_buffer_pool(pool.clone());
    writer.setup()?;
    let output = writer.subpartition(0)?;
    let mut view = output.create_view()?;
    writer.emit_record(Bytes::from_static(b"abc"), 0)?;
    assert_eq!(error_code(writer.flush_all()), ErrorCode::Backpressure);
    writer.broadcast_event(checkpoint(), false)?;
    assert_barrier(&view.next_buffer()?.unwrap(), 0, 2)?;
    let snapshot = output.snapshot_inflight_buffers()?;
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].as_slice(), b"\0\0\0\x03ab");
    assert_eq!(snapshot[1].as_slice(), b"c");
    assert_eq!(pool.available_segments(), 0);
    for buffer in &snapshot {
        assert_eq!(
            view.next_buffer()?.unwrap().buffer.as_slice(),
            buffer.as_slice()
        );
    }
    // Keeping the checkpoint alive cannot keep the original lease alive.
    assert_eq!(pool.available_segments(), 1);
    output.restore_inflight_buffers(&snapshot)?;
    output.enqueue(EventSerializer::to_buffer(&checkpoint(), false))?;
    assert_barrier(&view.next_buffer()?.unwrap(), 3, 2)?;
    for buffer in &snapshot {
        assert_eq!(
            view.next_buffer()?.unwrap().buffer.as_slice(),
            buffer.as_slice()
        );
    }
    Ok(())
}

fn request(partition_id: ResultPartitionID, credit: i32) -> PartitionRequest {
    PartitionRequest {
        partition_id,
        subpartition_index: 0,
        receiver_id: info(0),
        credit,
    }
}

fn deploy(
    env: &TcpShuffleEnvironment,
    partition_id: ResultPartitionID,
) -> Result<(
    Box<dyn ResultPartitionWriter>,
    InputGateDeploymentDescriptor,
)> {
    let descriptor = ShuffleDescriptor {
        partition: PartitionDescriptor {
            partition_id,
            partition_type: ResultPartitionType::PipelinedBounded,
            num_subpartitions: 1,
            max_parallelism: 1,
        },
        producer: env.resource_id(),
        address: Some(env.local_addr()),
    };
    let mut writer = env
        .create_result_partition_writers(
            partition_id.producer_id,
            std::slice::from_ref(&descriptor),
        )?
        .remove(0);
    writer.setup()?;
    let input = InputGateDeploymentDescriptor {
        consumed_result: partition_id.partition_id.intermediate_data_set_id,
        consumed_subpartitions: 0..1,
        channels: vec![descriptor],
    };
    Ok((writer, input))
}

async fn wait_for_priority(channel: &mut RemoteInputChannel) -> Result<()> {
    timeout(
        WAIT,
        poll_fn(|cx| {
            if channel.peek_data_type(Some(cx.waker()))? == Some(DataType::PrioritizedEventBuffer) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }),
    )
    .await
    .expect("missing priority wake")
}

async fn next(channel: &mut RemoteInputChannel) -> Result<BufferAndBacklog> {
    timeout(WAIT, channel.available())
        .await
        .expect("missing input wake")?;
    Ok(channel.next_buffer()?.expect("ready channel"))
}

async fn expect_frame(gate: &mut dyn IndexedInputGate, value: u8) -> Result<()> {
    let Some((source, BufferOrEvent::Buffer(buffer))) =
        timeout(WAIT, gate.next()).await.expect("stalled gate")?
    else {
        panic!("missing frame {value}");
    };
    assert_eq!(source, info(0));
    assert_frames(&[buffer], &[value]);
    Ok(())
}

#[tokio::test]
async fn binary_checkpoint_replays_both_zero_credit_backlogs_before_live_tcp() -> Result<()> {
    let partition = id();
    let key = TcpChannelId {
        partition_id: partition.partition_id,
        subpartition_index: 0,
    };
    let bytes = {
        // Two receiving segments, two producer segments, one record per segment.
        let env = TcpShuffleEnvironment::bind(LOOPBACK, 4, 5, 2).await?;
        let (mut writer, input) = deploy(&env, partition)?;
        let mut gate = env.create_input_gates(attempt(), &[input])?.remove(0);
        gate.setup()?;
        emit(&mut *writer, 0)?;
        expect_frame(&mut *gate, 0).await?;
        gate.block_consumption(info(0))?;
        for value in 1..=2 {
            emit(&mut *writer, value)?;
        }
        // Wait for both leases to reach the RemoteInputChannel before
        // queuing more data. Neither credit can return through a blocked gate.
        timeout(WAIT, async {
            loop {
                let state = env.snapshot_inflight_buffers()?;
                if state.inputs.get(&key).is_some_and(|fifo| fifo.len() == 2) {
                    return Result::Ok(());
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("receiver never exhausted its credit")?;
        for value in 3..=4 {
            emit(&mut *writer, value)?;
        }
        assert_eq!(error_code(emit(&mut *writer, 5)), ErrorCode::Backpressure);
        let queued = env.snapshot_inflight_buffers()?;
        assert_frames(&queued.inputs[&key], &[1, 2]);
        assert_frames(&queued.outputs[&key], &[3, 4]);

        writer.broadcast_event(checkpoint(), false)?;
        timeout(WAIT, gate.priority_event_available())
            .await
            .expect("barrier stalled at zero credit")?;
        let Some((source, BufferOrEvent::Event { event, priority })) = gate.poll_next()? else {
            panic!("barrier did not overtake both queues");
        };
        assert_eq!(source, info(0));
        assert_eq!(event, checkpoint());
        assert!(priority);
        assert!(gate.poll_next()?.is_none());
        let bytes = env.snapshot_inflight_buffers()?.encode()?;
        assert_eq!(bytes, queued.encode()?);
        assert_eq!(bytes, with_crc(&bytes[..bytes.len() - 4]));
        drop(gate);
        env.shutdown().await?;
        bytes
    };

    // Only the wire bytes survive. Use a new attempt and a smaller window
    // so the output replay and live records must recycle real TCP credit.
    let snapshot = TcpInflightBuffers::decode(&bytes)?;
    assert_frames(&snapshot.inputs[&key], &[1, 2]);
    assert_frames(&snapshot.outputs[&key], &[3, 4]);
    let fresh = TcpShuffleEnvironment::bind(LOOPBACK, 3, 5, 1).await?;
    let retry = ResultPartitionID {
        producer_id: attempt(),
        ..partition
    };
    let (mut live, input) = deploy(&fresh, retry)?;
    let mut gate = fresh.create_input_gates(attempt(), &[input])?.remove(0);
    fresh.restore_inflight_buffers(&snapshot)?;
    gate.setup()?;
    emit(&mut *live, 5)?;
    emit(&mut *live, 6)?;
    live.finish()?;
    for value in 1..=6 {
        expect_frame(&mut *gate, value).await?;
    }
    assert!(matches!(
        timeout(WAIT, gate.next())
            .await
            .expect("missing end of partition")?,
        Some((
            _,
            BufferOrEvent::Event {
                event: NetworkEvent::EndOfPartition,
                priority: false
            }
        ))
    ));
    assert!(gate.is_finished());
    assert!(gate.next().await?.is_none());
    fresh.shutdown().await
}

#[tokio::test]
async fn remote_recovery_preserves_wire_sequences_and_credit_under_backpressure() -> Result<()> {
    let partition = id();
    let env = TcpShuffleEnvironment::bind(LOOPBACK, 1, 5, 1).await?;
    let (mut writer, _) = deploy(&env, partition)?;
    let mut channel = RemoteInputChannel::connect(env.local_addr(), request(partition, 2)).await?;
    emit(&mut *writer, 0)?;
    assert_eq!(next(&mut channel).await?.buffer.as_slice(), frame(0));

    // Each pool wake proves a full frame has left the producer. The two
    // credits will be held in the inbox until those frames are consumed.
    for value in [1, 2] {
        emit(&mut *writer, value)?;
        timeout(WAIT, writer.available()).await.unwrap()?;
    }
    emit(&mut *writer, 3)?;
    assert_eq!(error_code(emit(&mut *writer, 4)), ErrorCode::Backpressure);
    writer.broadcast_event(checkpoint(), false)?;
    wait_for_priority(&mut channel).await?;
    let input = channel.snapshot_inflight_buffers()?;
    assert_frames(&input, &[1, 2]);
    assert_barrier(&next(&mut channel).await?, 3, 1)?;
    let output = env.snapshot_inflight_buffers()?;
    let key = TcpChannelId {
        partition_id: partition.partition_id,
        subpartition_index: 0,
    };
    assert_frames(&output.outputs[&key], &[3]);
    assert!(output.inputs.is_empty());

    // Draining the original queue with the snapshot still held must
    // replenish the window and allow the final queued frame through.
    writer.finish()?;
    for (value, sequence) in [(1, 1), (2, 2), (3, 4)] {
        let item = next(&mut channel).await?;
        assert_eq!(item.buffer.as_slice(), frame(value));
        assert_eq!(item.sequence_number, sequence);
    }
    assert_eq!(
        next(&mut channel).await?.buffer.data_type,
        DataType::EndOfPartition
    );
    channel.release()?;
    env.shutdown().await?;

    let fresh = TcpShuffleEnvironment::bind(LOOPBACK, 1, 5, 1).await?;
    let retry = ResultPartitionID {
        producer_id: attempt(),
        ..partition
    };
    let (mut live, _) = deploy(&fresh, retry)?;
    emit(&mut *live, 4)?;
    fresh.restore_inflight_buffers(&output)?;
    live.finish()?;
    let mut recovered = RemoteInputChannel::connect(fresh.local_addr(), request(retry, 0)).await?;
    {
        let (first, second) = (Probe::new(), Probe::new());
        let mut a = Box::pin(recovered.available());
        let mut b = Box::pin(recovered.available());
        first.pending(&mut a);
        second.pending(&mut b);
        recovered.restore_inflight_buffers(&input)?;
        first.wait();
        second.wait();
        a.await?;
        b.await?;
    }
    for (value, sequence) in [(1, -2), (2, -1)] {
        let item = next(&mut recovered).await?;
        assert_eq!(item.buffer.as_slice(), frame(value));
        assert_eq!(item.sequence_number, sequence);
    }
    // Dropping replay cannot grant any TCP credit. One real credit must
    // then suffice for all remaining records, starting at wire sequence 0.
    assert!(timeout(Duration::from_millis(50), recovered.available())
        .await
        .is_err());
    recovered.add_credit(1)?;
    let first = next(&mut recovered).await?;
    assert_eq!(first.buffer.as_slice(), frame(3));
    assert_eq!((first.sequence_number, first.backlog), (0, 1));
    let held = first.buffer.slice(0..1)?;
    drop(first);
    assert!(timeout(Duration::from_millis(50), recovered.available())
        .await
        .is_err());
    drop(held);
    let live = next(&mut recovered).await?;
    assert_eq!(live.buffer.as_slice(), frame(4));
    assert_eq!((live.sequence_number, live.backlog), (1, 0));
    let end = next(&mut recovered).await?;
    assert_eq!(
        (end.sequence_number, end.buffer.data_type),
        (2, DataType::EndOfPartition)
    );
    assert!(recovered.next_buffer()?.is_none());
    recovered.release()?;
    fresh.shutdown().await
}

#[tokio::test]
async fn environment_restores_both_sides_before_a_gate_connects() -> Result<()> {
    let partition = id();
    let env = TcpShuffleEnvironment::bind(LOOPBACK, 2, 5, 1).await?;
    let (mut writer, input) = deploy(&env, partition)?;
    let mut gate = env.create_input_gates(attempt(), &[input])?.remove(0);
    gate.setup()?;
    gate.block_consumption(info(0))?;
    emit(&mut *writer, 1)?;
    timeout(WAIT, writer.available()).await.unwrap()?;
    emit(&mut *writer, 2)?;
    assert_eq!(error_code(emit(&mut *writer, 3)), ErrorCode::Backpressure);
    writer.broadcast_event(checkpoint(), false)?;
    timeout(WAIT, gate.priority_event_available())
        .await
        .unwrap()?;
    let Some((source, BufferOrEvent::Event { event, priority })) = gate.poll_next()? else {
        panic!("priority barrier did not pass the blocked gate");
    };
    assert_eq!(source, info(0));
    assert_eq!(event, checkpoint());
    assert!(priority);
    let snapshot = env.snapshot_inflight_buffers()?;
    let key = TcpChannelId {
        partition_id: partition.partition_id,
        subpartition_index: 0,
    };
    assert_frames(&snapshot.inputs[&key], &[1]);
    assert_frames(&snapshot.outputs[&key], &[2]);
    assert!(gate.poll_next()?.is_none());
    drop(gate);
    // The aborted socket task can still own an inbox until its next poll.
    assert!(env.snapshot_inflight_buffers()?.inputs.is_empty());
    env.shutdown().await?;

    let fresh = TcpShuffleEnvironment::bind(LOOPBACK, 2, 5, 1).await?;
    let retry = ResultPartitionID {
        producer_id: attempt(),
        ..partition
    };
    let (mut live, input) = deploy(&fresh, retry)?;
    assert!(fresh.restore_inflight_buffers(&snapshot).is_err());
    assert!(fresh.snapshot_inflight_buffers()?.outputs.is_empty());
    let mut gate = fresh.create_input_gates(attempt(), &[input])?.remove(0);
    fresh.restore_inflight_buffers(&snapshot)?;
    assert_frames(&fresh.snapshot_inflight_buffers()?.inputs[&key], &[1]);
    emit(&mut *live, 3)?;
    live.finish()?;
    gate.setup()?;
    for value in 1..=3 {
        let Some((source, BufferOrEvent::Buffer(buffer))) =
            timeout(WAIT, gate.next()).await.unwrap()?
        else {
            panic!("missing recovered frame {value}");
        };
        assert_eq!(source, info(0));
        assert_eq!(buffer.as_slice(), frame(value));
    }
    assert!(matches!(
        timeout(WAIT, gate.next()).await.unwrap()?,
        Some((
            _,
            BufferOrEvent::Event {
                event: NetworkEvent::EndOfPartition,
                ..
            }
        ))
    ));
    assert!(gate.is_finished());
    assert_eq!(fresh.network_buffer_pool().available_segments(), 2);
    fresh.shutdown().await
}

#[tokio::test]
async fn ordinary_wire_event_is_prioritized_over_replay_and_queued_data() -> Result<()> {
    let listener = TcpListener::bind(LOOPBACK).await?;
    let request = request(id(), 2);
    let mut channel = RemoteInputChannel::connect(listener.local_addr()?, request).await?;
    let (mut peer, _) = listener.accept().await?;
    assert_eq!(
        TcpFrame::read_from(&mut peer).await?,
        TcpFrame::PartitionRequest(request)
    );
    let response = |sequence_number, data_type, payload| {
        TcpFrame::BufferResponse(BufferResponse {
            receiver_id: request.receiver_id,
            sequence_number,
            backlog: 0,
            data_type,
            payload,
        })
    };
    response(
        0,
        DataType::DataBufferWithClearEnd,
        Bytes::from_static(b"live"),
    )
    .write_to(&mut peer)
    .await?;
    timeout(WAIT, channel.available()).await.unwrap()?;
    let replay = crate::codec::owned_buffer(b"replay".to_vec(), DataType::DataBuffer);
    channel.restore_inflight_buffers(&[replay])?;
    response(
        1,
        DataType::EventBuffer,
        EventSerializer::encode(&checkpoint()).into(),
    )
    .write_to(&mut peer)
    .await?;
    wait_for_priority(&mut channel).await?;
    assert_barrier(&next(&mut channel).await?, 1, 0)?;
    let snapshot = channel.snapshot_inflight_buffers()?;
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot[0].as_slice(), b"replay");
    assert_eq!(snapshot[1].as_slice(), b"live");
    assert_eq!(snapshot[1].data_type, DataType::DataBufferWithClearEnd);
    let replay = next(&mut channel).await?;
    assert_eq!(replay.buffer.as_slice(), b"replay");
    assert_eq!(
        replay.next_data_type,
        Some(DataType::DataBufferWithClearEnd)
    );
    let live = next(&mut channel).await?;
    assert_eq!(live.sequence_number, 0);
    assert_eq!(live.buffer.as_slice(), b"live");
    assert!(channel.snapshot_inflight_buffers()?.is_empty());
    channel.release()
}

#[tokio::test]
async fn compressed_shuffle_restores_uncompressed_fifos_across_codec_changes() -> Result<()> {
    let record = |value| Bytes::from(vec![value; 1020]);
    let check = |buffer: &Buffer, value| {
        assert!(!buffer.compressed);
        assert_eq!(&buffer.as_slice()[..4], &1020_i32.to_be_bytes());
        assert_eq!(&buffer.as_slice()[4..], &record(value)[..]);
    };
    for (codec, recovery) in [
        (CompressionCodec::Lz4, CompressionCodec::Zstd),
        (CompressionCodec::Zstd, CompressionCodec::Lz4),
    ] {
        let partition = id();
        let key = TcpChannelId {
            partition_id: partition.partition_id,
            subpartition_index: 0,
        };
        let env = TcpShuffleEnvironment::bind_with_compression(
            LOOPBACK,
            2,
            1024,
            1,
            CompressionConfig::new(codec),
        )
        .await?;
        let (mut writer, input) = deploy(&env, partition)?;
        let mut gate = env.create_input_gates(attempt(), &[input])?.remove(0);
        gate.setup()?;
        gate.block_consumption(info(0))?;
        writer.emit_record(record(1), 0)?;
        timeout(WAIT, writer.available()).await.unwrap()?;
        writer.emit_record(record(2), 0)?;
        writer.broadcast_event(checkpoint(), false)?;
        timeout(WAIT, gate.priority_event_available())
            .await
            .expect("barrier needs no credit")?;
        let Some((
            _,
            BufferOrEvent::Event {
                event,
                priority: true,
            },
        )) = gate.poll_next()?
        else {
            panic!("missing priority barrier");
        };
        assert_eq!(event, checkpoint());
        assert!(gate.poll_next()?.is_none());
        let snapshot = env.snapshot_inflight_buffers()?;
        assert_eq!(env.compression_stats().compressed_buffers, 1);
        assert_eq!(snapshot.inputs[&key].len(), 1);
        assert_eq!(snapshot.outputs[&key].len(), 1);
        check(&snapshot.inputs[&key][0], 1);
        check(&snapshot.outputs[&key][0], 2);
        let bytes = snapshot.encode()?;
        drop(gate);
        env.shutdown().await?;

        let fresh = TcpShuffleEnvironment::bind_with_compression(
            LOOPBACK,
            2,
            1024,
            1,
            CompressionConfig::new(recovery),
        )
        .await?;
        let retry = ResultPartitionID {
            producer_id: attempt(),
            ..partition
        };
        let (mut live, input) = deploy(&fresh, retry)?;
        let mut gate = fresh.create_input_gates(attempt(), &[input])?.remove(0);
        fresh.restore_inflight_buffers(&TcpInflightBuffers::decode(&bytes)?)?;
        gate.setup()?;
        live.emit_record(record(3), 0)?;
        live.finish()?;
        for value in 1..=3 {
            let Some((_, BufferOrEvent::Buffer(buffer))) =
                timeout(WAIT, gate.next()).await.unwrap()?
            else {
                panic!("missing replay or live data");
            };
            check(&buffer, value);
        }
        assert!(matches!(
            timeout(WAIT, gate.next()).await.unwrap()?,
            Some((
                _,
                BufferOrEvent::Event {
                    event: NetworkEvent::EndOfPartition,
                    ..
                }
            ))
        ));
        // Only output replay and the live record consume new TCP credit.
        assert_eq!(fresh.compression_stats().compressed_buffers, 2);
        fresh.shutdown().await?;
    }
    Ok(())
}
