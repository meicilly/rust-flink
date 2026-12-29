use super::*;
use flink_core::{Buffer, IntSerializer, ResourceID, StreamRecord, Watermark};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(3);
const LOOPBACK: &str = "127.0.0.1:0";

fn partition(id: ResultPartitionID, count: u32) -> PartitionDescriptor {
    PartitionDescriptor {
        partition_id: id,
        partition_type: ResultPartitionType::PipelinedBounded,
        num_subpartitions: count,
        max_parallelism: 128,
    }
}

fn descriptor(env: &TcpShuffleEnvironment, id: ResultPartitionID) -> ShuffleDescriptor {
    ShuffleDescriptor {
        partition: partition(id, 1),
        producer: ResourceID::new("worker"),
        address: Some(env.local_addr()),
    }
}

fn writer(
    env: &TcpShuffleEnvironment,
    descriptor: &ShuffleDescriptor,
) -> Result<Box<dyn ResultPartitionWriter>> {
    let owner = descriptor.partition.partition_id.producer_id;
    let mut writer = env
        .create_result_partition_writers(owner, std::slice::from_ref(descriptor))?
        .remove(0);
    writer.setup()?;
    Ok(writer)
}

fn input(channels: Vec<ShuffleDescriptor>) -> InputGateDeploymentDescriptor {
    let partition = &channels[0].partition;
    InputGateDeploymentDescriptor {
        consumed_result: partition.partition_id.partition_id.intermediate_data_set_id,
        consumed_subpartitions: 0..partition.num_subpartitions,
        channels,
    }
}

fn gate(
    env: &TcpShuffleEnvironment,
    channels: Vec<ShuffleDescriptor>,
) -> Result<Box<dyn IndexedInputGate>> {
    let mut gate = env
        .create_input_gates(attempt(), &[input(channels)])?
        .remove(0);
    gate.setup()?;
    gate.request_partitions()?;
    assert_eq!(gate.channel_infos(), [info(0), info(1)]);
    Ok(gate)
}

async fn next(gate: &mut dyn IndexedInputGate) -> Result<(InputChannelInfo, BufferOrEvent)> {
    Ok(timeout(WAIT, gate.next())
        .await
        .expect("gate stalled")?
        .expect("early end of input"))
}

fn record(value: i32) -> Result<Bytes> {
    Ok(StreamElementCodec::new(IntSerializer)
        .encode(&StreamElement::Record(StreamRecord::new(value)))?
        .into())
}

fn decode(bytes: &mut &[u8]) -> Result<StreamElement<i32>> {
    let (prefix, data) = bytes.split_first_chunk().expect("missing record length");
    let (payload, tail) = data.split_at(i32::from_be_bytes(*prefix) as usize);
    *bytes = tail;
    StreamElementCodec::new(IntSerializer).decode(payload)
}

async fn expect_record(
    gate: &mut dyn IndexedInputGate,
    channel: u32,
    value: i32,
) -> Result<Buffer> {
    let (source, BufferOrEvent::Buffer(buffer)) = next(gate).await? else {
        panic!("expected record {value}");
    };
    assert_eq!(source, info(channel));
    let mut bytes = buffer.as_slice();
    assert_eq!(
        decode(&mut bytes)?,
        StreamElement::Record(StreamRecord::new(value))
    );
    assert!(bytes.is_empty());
    Ok(buffer)
}

async fn expect_event(
    gate: &mut dyn IndexedInputGate,
    channel: u32,
    expected: NetworkEvent,
) -> Result<()> {
    let (source, BufferOrEvent::Event { event, priority }) = next(gate).await? else {
        panic!("expected {expected:?}");
    };
    assert_eq!(source, info(channel));
    assert_eq!(event, expected);
    assert!(!priority);
    Ok(())
}

#[tokio::test]
async fn subpartitions_carry_framed_elements_barriers_and_independent_ends() -> Result<()> {
    // A 17-byte timestamped record and 13-byte watermark span two segments.
    let producer = TcpShuffleEnvironment::bind(LOOPBACK, 4, 15, 1).await?;
    let consumer = TcpShuffleEnvironment::bind(LOOPBACK, 2, 15, 1).await?;
    assert_ne!(producer.port(), 0);
    assert_ne!(producer.local_addr(), consumer.local_addr());
    assert_eq!(producer.start()?, producer.local_addr().port());
    let master = TcpShuffleMaster::new();
    let job = JobID::new();
    master.register_job(job)?;
    let descriptor = master
        .register_partition_with_producer(job, partition(id(), 2), producer.resource_id())
        .await?;
    assert_eq!(descriptor.address, Some(producer.local_addr()));
    let mut writer = writer(&producer, &descriptor)?;
    assert_eq!(writer.number_of_subpartitions(), 2);
    let mut gate = gate(&consumer, vec![descriptor])?;
    let codec = StreamElementCodec::new(IntSerializer);
    let element =
        |channel: u32| StreamElement::Record(StreamRecord::with_timestamp(channel as i32 + 42, 99));
    let watermark = StreamElement::Watermark(Watermark(100));
    for index in 0..2 {
        assert_eq!(
            gate.channel(index).unwrap().partition_id(),
            writer.partition_id()
        );
        writer.emit_record(codec.encode(&element(index))?.into(), index)?;
    }
    writer.broadcast_record(codec.encode(&watermark)?.into())?;
    writer.broadcast_event(NetworkEvent::Barrier(barrier(7)), false)?;
    writer.finish()?;

    let mut data = [Vec::new(), Vec::new()];
    let mut aligned = [false; 2];
    while !aligned.iter().all(|&seen| seen) {
        let (source, item) = next(&mut *gate).await?;
        let index = source.channel_index as usize;
        assert!(!aligned[index]);
        match item {
            BufferOrEvent::Buffer(buffer) => data[index].extend_from_slice(buffer.as_slice()),
            BufferOrEvent::Event { event, priority } => {
                assert_eq!(event, NetworkEvent::Barrier(barrier(7)));
                assert!(!priority);
                let mut bytes = data[index].as_slice();
                assert_eq!(decode(&mut bytes)?, element(source.channel_index));
                assert_eq!(decode(&mut bytes)?, watermark);
                assert!(bytes.is_empty());
                aligned[index] = true;
            }
        }
    }
    assert!(gate.poll_next()?.is_none());
    for index in [1, 0] {
        gate.resume_consumption(info(index))?;
        expect_event(&mut *gate, index, NetworkEvent::EndOfPartition).await?;
        assert!(gate.channel(index).unwrap().is_released());
    }
    assert!(gate.is_finished());
    assert!(gate.next().await?.is_none());
    assert_eq!(consumer.network_buffer_pool().available_segments(), 2);
    consumer.shutdown().await?;
    producer.shutdown().await
}

#[tokio::test]
async fn alignment_drains_one_credit_while_another_producer_reaches_its_barrier() -> Result<()> {
    // One framed i32 per segment, one segment per producer and one credit
    // per channel. The second queued record must stay at producer zero.
    let first = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let second = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let consumer = TcpShuffleEnvironment::bind(LOOPBACK, 2, 9, 1).await?;
    let a = descriptor(&first, id());
    let mut other = id();
    other.partition_id = a.partition.partition_id.partition_id;
    other.partition_id.partition_number += 1;
    let b = descriptor(&second, other);
    let mut left = writer(&first, &a)?;
    let mut right = writer(&second, &b)?;
    let mut gate = gate(&consumer, vec![a, b])?;
    let checkpoint = NetworkEvent::Barrier(barrier(18));
    left.broadcast_event(checkpoint.clone(), false)?;
    expect_event(&mut *gate, 0, checkpoint.clone()).await?;
    gate.block_consumption(info(0))?;

    left.emit_record(record(0)?, 0)?;
    // This wake proves the first post-barrier buffer actually left the
    // producer. A view simply paused at its barrier would fail here.
    timeout(WAIT, left.available())
        .await
        .expect("credit never spent")?;
    left.emit_record(record(1)?, 0)?;
    assert_eq!(
        error_code(left.emit_record(record(2)?, 0)),
        ErrorCode::Backpressure
    );
    for value in 100..105 {
        right.emit_record(record(value)?, 0)?;
        expect_record(&mut *gate, 1, value).await?;
    }
    right.broadcast_event(checkpoint.clone(), false)?;
    right.finish()?;
    expect_event(&mut *gate, 1, checkpoint).await?;
    assert!(gate.poll_next()?.is_none());
    assert!(timeout(Duration::from_millis(50), left.available())
        .await
        .is_err());
    gate.resume_consumption(info(1))?;
    expect_event(&mut *gate, 1, NetworkEvent::EndOfPartition).await?;

    gate.resume_consumption(info(0))?;
    let first_record = expect_record(&mut *gate, 0, 0).await?;
    let held = first_record.slice(4..9)?;
    drop(first_record);
    // Resuming alone cannot grant credit while a slice is still leased.
    assert!(timeout(Duration::from_millis(50), left.available())
        .await
        .is_err());
    drop(held);
    for value in 2..32 {
        timeout(WAIT, left.available())
            .await
            .expect("missing AddCredit")?;
        left.emit_record(record(value)?, 0)?;
        expect_record(&mut *gate, 0, value - 1).await?;
    }
    left.finish()?;
    expect_record(&mut *gate, 0, 31).await?;
    expect_event(&mut *gate, 0, NetworkEvent::EndOfPartition).await?;
    assert!(gate.is_finished());
    consumer.shutdown().await?;
    first.shutdown().await?;
    second.shutdown().await
}

#[tokio::test]
async fn stalled_subpartition_leaves_capacity_for_its_sibling_on_the_same_writer() -> Result<()> {
    let producer = TcpShuffleEnvironment::bind(LOOPBACK, 2, 9, 1).await?;
    let consumer = TcpShuffleEnvironment::bind(LOOPBACK, 2, 9, 1).await?;
    let mut d = descriptor(&producer, id());
    d.partition.num_subpartitions = 2;
    let mut writer = writer(&producer, &d)?;
    let mut gate = gate(&consumer, vec![d])?;
    gate.block_consumption(info(0))?;
    writer.emit_record(record(0)?, 0)?;
    timeout(WAIT, writer.available()).await.unwrap()?;
    writer.emit_record(record(1)?, 0)?;
    assert_eq!(
        error_code(writer.emit_record(record(2)?, 0)),
        ErrorCode::Backpressure
    );
    writer.emit_record(record(42)?, 1)?;
    writer.finish()?;
    expect_record(&mut *gate, 1, 42).await?;
    expect_event(&mut *gate, 1, NetworkEvent::EndOfPartition).await?;
    assert!(gate.poll_next()?.is_none());
    gate.resume_consumption(info(0))?;
    for value in 0..2 {
        expect_record(&mut *gate, 0, value).await?;
    }
    expect_event(&mut *gate, 0, NetworkEvent::EndOfPartition).await?;
    assert!(gate.is_finished());
    Ok(())
}

#[tokio::test]
async fn failed_deployments_release_reservations_and_shutdown_wakes_a_blocked_gate() -> Result<()> {
    let producer = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let consumer = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let d = descriptor(&producer, id());
    let id = d.partition.partition_id;
    assert!(producer
        .create_result_partition_writers(id.producer_id, &[d.clone(), d.clone()])
        .is_err());
    assert_eq!(producer.network_buffer_pool().available_segments(), 1);
    let mut original = writer(&producer, &d)?;
    producer.release_partitions_locally(&[id]);
    assert!(original.emit_record(record(1)?, 0).is_err());
    let mut writer = writer(&producer, &d)?;
    let mut unresolved = d.clone();
    unresolved.address = None;
    assert!(consumer
        .create_input_gates(attempt(), &[input(vec![unresolved])])
        .is_err());
    assert_eq!(
        error_code(consumer.create_input_gates(attempt(), &[input(vec![d.clone(), d.clone()])])),
        ErrorCode::Backpressure
    );
    assert_eq!(consumer.network_buffer_pool().available_segments(), 1);
    let mut gate = consumer
        .create_input_gates(attempt(), &[input(vec![d])])?
        .remove(0);
    gate.setup()?;
    gate.block_consumption(info(0))?;
    writer.emit_record(record(5)?, 0)?;
    timeout(WAIT, writer.available()).await.unwrap()?;
    let mut pending = gate.next();
    assert!(timeout(Duration::from_millis(50), &mut pending)
        .await
        .is_err());
    timeout(WAIT, consumer.shutdown()).await.unwrap()?;
    assert_eq!(
        error_code(timeout(WAIT, pending).await.unwrap()),
        ErrorCode::Network
    );
    assert!(consumer.network_buffer_pool().is_destroyed());
    assert!(consumer.start().is_err());
    consumer.close()?;
    producer.shutdown().await
}

#[tokio::test]
async fn abrupt_eof_interrupts_receive_delay_and_recycles_the_gate_segment() -> Result<()> {
    let listener = tokio::net::TcpListener::bind(LOOPBACK).await?;
    let mut consumer = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    consumer.set_fault_injector(Some(Arc::new(super::transport::Faults {
        receive: vec![NetworkAction::Delay(WAIT)],
        ..Default::default()
    })));
    let mut upstream = descriptor(&consumer, id());
    upstream.address = Some(listener.local_addr()?);
    let mut gate = consumer
        .create_input_gates(attempt(), &[input(vec![upstream])])?
        .remove(0);
    gate.setup()?;
    let (mut peer, _) = timeout(WAIT, listener.accept()).await.unwrap()?;
    let TcpFrame::PartitionRequest(request) = TcpFrame::read_from(&mut peer).await? else {
        panic!("missing request");
    };
    TcpFrame::BufferResponse(BufferResponse {
        receiver_id: request.receiver_id,
        sequence_number: 0,
        backlog: 0,
        data_type: BufferDataType::DataBuffer,
        payload: Bytes::from_static(b"delayed"),
    })
    .write_to(&mut peer)
    .await?;
    let mut waiting = gate.priority_event_available();
    tokio::select! {
        biased;
        _ = &mut waiting => panic!("expected the priority waiter to block"),
        _ = tokio::task::yield_now() => {}
    }
    drop(peer);
    let error = timeout(Duration::from_millis(300), waiting)
        .await
        .expect("receive delay masked EOF")
        .unwrap_err();
    assert_eq!(error.code, ErrorCode::Network);
    assert!(error.message.contains("disconnected"), "{error}");
    assert_eq!(consumer.network_buffer_pool().available_segments(), 1);
    consumer.shutdown().await
}

#[tokio::test]
async fn delayed_buffers_stay_in_order_across_a_clean_end_of_partition() -> Result<()> {
    let producer = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let mut consumer = TcpShuffleEnvironment::bind(LOOPBACK, 1, 9, 1).await?;
    let delay = Duration::from_millis(15);
    consumer.set_fault_injector(Some(Arc::new(super::transport::Faults {
        receive: vec![NetworkAction::Delay(delay); 2],
        ..Default::default()
    })));
    let upstream = descriptor(&producer, id());
    let mut writer = writer(&producer, &upstream)?;
    let mut gate = consumer
        .create_input_gates(attempt(), &[input(vec![upstream])])?
        .remove(0);
    gate.setup()?;
    for value in [1, 2] {
        let start = tokio::time::Instant::now();
        writer.emit_record(record(value)?, 0)?;
        if value == 2 {
            // The credit-free terminal event can reach the socket reader
            // before the last record becomes visible to the gate.
            writer.finish()?;
        }
        expect_record(&mut *gate, 0, value).await?;
        assert!(start.elapsed() >= delay);
    }
    expect_event(&mut *gate, 0, NetworkEvent::EndOfPartition).await?;
    assert!(gate.is_finished());
    consumer.shutdown().await?;
    producer.shutdown().await
}

fn json_record(index: u32) -> Bytes {
    let samples = r#"{"sensor":"flow","region":"west","reading":15},"#.repeat(96);
    format!(
        r#"{{"sequence":"{index:03}","samples":[{}]}}"#,
        samples.trim_end_matches(',')
    )
    .into()
}

async fn expect_payload(gate: &mut dyn IndexedInputGate, expected: &[u8]) -> Result<Buffer> {
    let (source, BufferOrEvent::Buffer(buffer)) = next(gate).await? else {
        panic!("missing data");
    };
    assert_eq!(source, info(0));
    assert!(!buffer.compressed);
    let (len, payload) = buffer.as_slice().split_first_chunk().unwrap();
    assert_eq!(i32::from_be_bytes(*len) as usize, expected.len());
    assert_eq!(payload, expected);
    Ok(buffer)
}

// Count socket bytes independently of compression_stats(), including the
// length prefix, ordinary frames and credit-free events in each run.
async fn measured_shuffle(codec: CompressionCodec) -> Result<(CompressionStats, u64)> {
    const RECORDS: u32 = 32;
    let segment_size = 4 + json_record(0).len();
    let producer = TcpShuffleEnvironment::bind_with_compression(
        LOOPBACK,
        1,
        segment_size,
        1,
        CompressionConfig::new(codec),
    )
    .await?;
    let consumer = TcpShuffleEnvironment::bind(LOOPBACK, 1, segment_size, 1).await?;
    let mut upstream = descriptor(&producer, id());
    let mut writer = writer(&producer, &upstream)?;
    let relay = tokio::net::TcpListener::bind(LOOPBACK).await?;
    upstream.address = Some(relay.local_addr()?);
    let address = producer.local_addr();
    let counters = tokio::spawn(async move {
        let (mut downstream, _) = relay.accept().await?;
        let mut upstream = tokio::net::TcpStream::connect(address).await?;
        upstream.set_nodelay(true)?;
        downstream.set_nodelay(true)?;
        tokio::io::copy_bidirectional(&mut upstream, &mut downstream).await
    });
    let mut gate = consumer
        .create_input_gates(attempt(), &[input(vec![upstream])])?
        .remove(0);
    gate.setup()?;

    writer.emit_record(json_record(0), 0)?;
    let first = expect_payload(&mut *gate, &json_record(0)).await?;
    let held = first.slice(4..10)?;
    drop(first);
    writer.emit_record(json_record(1), 0)?;
    assert_eq!(
        error_code(writer.emit_record(json_record(2), 0)),
        ErrorCode::Backpressure
    );
    assert!(timeout(Duration::from_millis(30), writer.available())
        .await
        .is_err());
    drop(held);

    let checkpoint = NetworkEvent::Barrier(barrier(13));
    let task = NetworkEvent::Task(Bytes::from(vec![7; 1024]));
    for index in 1..RECORDS {
        let event = match index {
            10 => Some(checkpoint.clone()),
            20 => Some(task.clone()),
            _ => None,
        };
        if let Some(event) = &event {
            writer.broadcast_event(event.clone(), false)?;
        }
        // Each next write depends on exactly one returned data lease.
        timeout(WAIT, writer.available())
            .await
            .expect("missing credit")?;
        if index + 1 < RECORDS {
            writer.emit_record(json_record(index + 1), 0)?;
        } else {
            writer.emit_record(Bytes::from_static(b"tail"), 0)?;
            writer.finish()?;
        }
        expect_payload(&mut *gate, &json_record(index)).await?;
        if let Some(event) = event {
            expect_event(&mut *gate, 0, event.clone()).await?;
            if event == checkpoint {
                gate.resume_consumption(info(0))?;
            }
        }
    }
    expect_payload(&mut *gate, b"tail").await?;
    expect_event(&mut *gate, 0, NetworkEvent::EndOfPartition).await?;
    assert!(gate.is_finished());
    assert_eq!(consumer.network_buffer_pool().available_segments(), 1);
    let (responses, controls) = timeout(WAIT, counters).await.unwrap().unwrap()?;
    let stats = producer.compression_stats();
    assert_eq!(stats.compressed_bytes, responses);
    assert_eq!(
        stats.compressed_buffers + stats.skipped_buffers,
        u64::from(RECORDS + 1)
    );
    consumer.shutdown().await?;
    producer.shutdown().await?;
    Ok((stats, responses + controls))
}

#[tokio::test]
async fn loopback_with_one_credit_saves_at_least_forty_percent_on_the_wire() -> Result<()> {
    let (baseline, total) = measured_shuffle(CompressionCodec::None).await?;
    assert_eq!(baseline.original_bytes, baseline.compressed_bytes);
    assert_eq!(baseline.compressed_buffers, 0);
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let (stats, actual) = measured_shuffle(codec).await?;
        assert_eq!(stats.original_bytes, baseline.compressed_bytes);
        assert_eq!(stats.skipped_buffers, 1); // short final buffer
        assert!(stats.savings_ratio() >= 0.40, "{codec:?} {stats:?}");
        let savings = 1.0 - actual as f64 / total as f64;
        assert!(savings >= 0.40, "{codec:?}: {actual} vs {total} bytes");
        eprintln!("{codec:?} loopback: {actual}/{total} bytes including controls, {stats:?}");
    }
    Ok(())
}

#[tokio::test]
async fn invalid_compressed_responses_wake_blocked_gates_and_release_leases() -> Result<()> {
    use tokio::io::AsyncWriteExt;

    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let compressor = BufferCompressor::new(CompressionConfig::new(codec))?;
        for (max_decompressed_size, size) in [(512, 513), (4096, 1025), (1024, 256)] {
            let listener = tokio::net::TcpListener::bind(LOOPBACK).await?;
            let config = CompressionConfig {
                max_decompressed_size,
                ..CompressionConfig::default()
            };
            let env =
                TcpShuffleEnvironment::bind_with_compression(LOOPBACK, 2, 1024, 2, config).await?;
            let mut upstream = descriptor(&env, id());
            upstream.address = Some(listener.local_addr()?);
            let mut gate = env
                .create_input_gates(attempt(), &[input(vec![upstream])])?
                .remove(0);
            gate.setup()?;
            gate.block_consumption(info(0))?;
            let (mut peer, _) = timeout(WAIT, listener.accept()).await.unwrap()?;
            let TcpFrame::PartitionRequest(request) = TcpFrame::read_from(&mut peer).await? else {
                panic!("missing partition request")
            };
            let response = |sequence_number, len| {
                TcpFrame::BufferResponse(BufferResponse {
                    receiver_id: request.receiver_id,
                    sequence_number,
                    backlog: 0,
                    data_type: BufferDataType::DataBuffer,
                    payload: vec![4; len].into(),
                })
                .encode_with(Some(&compressor))
            };
            // The first response consumes one lease behind the blocked gate.
            peer.write_all(&response(0, 128)?).await?;
            let mut bad = response(1, size)?.to_vec();
            if size == 256 {
                // Other cases exceed the configured cap or the segment size.
                *bad.last_mut().unwrap() ^= 1;
            }
            peer.write_all(&bad).await?;
            let failure = timeout(WAIT, gate.next())
                .await
                .expect("blocked gate missed failure");
            assert_eq!(error_code(failure), ErrorCode::Network);
            assert_eq!(env.network_buffer_pool().available_segments(), 2);
            env.shutdown().await?;
        }
    }
    Ok(())
}
