use super::*;
use std::future::poll_fn;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{timeout, Instant};

const WAIT: Duration = Duration::from_secs(3);
const PAUSE: Duration = Duration::from_millis(50);
const FAST_FAIL: Duration = Duration::from_millis(300);

fn request(partition_id: ResultPartitionID, credit: i32) -> PartitionRequest {
    PartitionRequest {
        partition_id,
        subpartition_index: 0,
        receiver_id: info(0),
        credit,
    }
}

// Use the same wake-up contract as SingleInputGate, retaining the wire
// sequence number and backlog for assertions.
async fn next(channel: &mut RemoteInputChannel) -> Result<BufferAndBacklog> {
    timeout(
        WAIT,
        poll_fn(|cx| {
            if channel.peek_data_type(Some(cx.waker()))?.is_none() {
                return Poll::Pending;
            }
            Poll::Ready(Ok(channel.next_buffer()?.expect("ready buffer")))
        }),
    )
    .await
    .expect("missing channel wake")
}

#[tokio::test]
async fn wire_round_trips_big_endian_frames_and_rejects_invalid_lengths_and_tags() -> Result<()> {
    let mut partition = id();
    partition.producer_id.execution_vertex_id.subtask_index = SubtaskIndex(17);
    partition.producer_id.attempt_number = AttemptNumber(29);
    let receiver_id = InputChannelInfo {
        gate_index: 3,
        channel_index: 0x10203,
    };
    let response = BufferResponse {
        receiver_id,
        sequence_number: -3,
        backlog: 0x102,
        data_type: BufferDataType::DataBufferWithClearEnd,
        payload: Bytes::from_static(b"\0hello\xff"),
    };
    let frames = [
        TcpFrame::PartitionRequest(PartitionRequest {
            partition_id: partition,
            subpartition_index: 7,
            receiver_id,
            credit: 0,
        }),
        TcpFrame::BufferResponse(response.clone()),
        TcpFrame::AddCredit(AddCredit {
            receiver_id,
            credit: 0x40506,
        }),
        TcpFrame::ErrorResponse {
            message: "unknown partition".into(),
        },
    ];
    assert_eq!(
        &frames[2].encode()?[..],
        &[0, 0, 0, 13, 3, 0, 0, 0, 3, 0, 1, 2, 3, 0, 4, 5, 6]
    );
    let mut stream = Vec::new();
    for frame in &frames {
        let bytes = frame.encode()?;
        assert_eq!(&TcpFrame::decode(&bytes)?, frame);
        assert!(TcpFrame::decode(&bytes[..bytes.len() - 1]).is_err());
        stream.extend_from_slice(&bytes);
    }
    let mut input = stream.as_slice();
    for frame in frames {
        assert_eq!(TcpFrame::read_from(&mut input).await?, frame);
    }
    assert!(input.is_empty());

    for malformed in [
        &[][..],
        &[0, 0, 0, 0],
        &[0, 0, 0, 1, 255],
        &[0, 0, 0, 1, 2],
        &[0, 0, 0, 2, 4, 255],
    ] {
        assert_eq!(
            error_code(TcpFrame::decode(malformed)),
            ErrorCode::Serialization
        );
    }
    let mut invalid = TcpFrame::BufferResponse(response.clone())
        .encode()?
        .to_vec();
    invalid[4 + 1 + 8 + 4 + 4] = 255;
    assert!(TcpFrame::decode(&invalid).is_err());
    assert!(TcpFrame::PartitionRequest(request(partition, -1))
        .encode()
        .is_err());
    assert!(TcpFrame::AddCredit(AddCredit {
        receiver_id,
        credit: 0
    })
    .encode()
    .is_err());
    // A prefix alone must fail the size check before any read of the body.
    let oversized = (MAX_FRAME_SIZE as u32 + 1).to_be_bytes();
    assert_eq!(
        error_code(TcpFrame::read_from(&mut &oversized[..]).await),
        ErrorCode::Serialization
    );
    assert!(TcpFrame::BufferResponse(BufferResponse {
        payload: vec![0; MAX_FRAME_SIZE].into(),
        ..response
    })
    .encode()
    .is_err());
    Ok(())
}

#[tokio::test]
async fn loopback_transfers_ordered_segments_backlog_and_end_of_partition() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    assert_ne!(server.port(), 0);
    assert_eq!(server.port(), server.local_addr().port());
    let mut partition = PipelinedResultPartition::new(id(), 2, 5)?;
    partition.setup()?;
    server.register_partition(&partition)?;
    assert!(server.register_partition(&partition).is_err());
    partition.emit_record(Bytes::from_static(b"abc"), 1)?;
    partition.emit_record(Bytes::from_static(b"wxyz"), 1)?;
    partition.finish()?;

    let request = PartitionRequest {
        subpartition_index: 1,
        receiver_id: info(9),
        ..request(partition.partition_id(), 3)
    };
    let mut channel = RemoteInputChannel::connect(server.local_addr(), request).await?;
    channel.request_subpartitions()?;
    assert_eq!(channel.channel_info(), request.receiver_id);
    assert_eq!(channel.partition_id(), request.partition_id);
    let mut held = Vec::new();
    for (index, bytes) in b"\0\0\0\x03abc\0\0\0\x04wxyz".chunks(5).enumerate() {
        let item = next(&mut channel).await?;
        assert_eq!(item.sequence_number, index as i32);
        assert_eq!(item.backlog, 2 - index);
        assert_eq!(item.buffer.data_type, BufferDataType::DataBuffer);
        assert_eq!(item.buffer.as_slice(), bytes);
        held.push(item.buffer);
    }
    // The entire data window is still leased. The terminal event is free.
    let end = next(&mut channel).await?;
    assert_eq!((end.sequence_number, end.backlog), (3, 0));
    assert_eq!(end.buffer.data_type, BufferDataType::EndOfPartition);
    assert_eq!(
        EventSerializer::from_buffer(&end.buffer)?,
        NetworkEvent::EndOfPartition
    );
    assert!(channel.next_buffer()?.is_none());
    channel.release()?;
    channel.release_all_resources()?;
    assert!(channel.is_released());
    assert!(channel.next_buffer().is_err());
    drop(held);
    server.close().await
}

#[tokio::test]
async fn recycled_credits_keep_a_small_window_moving_through_the_last_frame() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let mut partition = PipelinedResultPartition::new(id(), 1, 32 * 1024)?;
    partition.setup()?;
    server.register_partition(&partition)?;
    let output = partition.subpartition(0)?;
    for value in 0..128u8 {
        output.enqueue(crate::codec::owned_buffer(
            vec![value; 32 * 1024],
            BufferDataType::DataBuffer,
        ))?;
    }
    partition.finish()?;
    let mut channel =
        RemoteInputChannel::connect(server.local_addr(), request(partition.partition_id(), 4))
            .await?;
    for value in 0..128u8 {
        let item = next(&mut channel).await?;
        assert_eq!(item.sequence_number, i32::from(value));
        assert_eq!(item.backlog, 127 - usize::from(value));
        assert_eq!(item.buffer.as_slice(), &[value; 32 * 1024]);
    }
    let end = next(&mut channel).await?;
    assert_eq!(end.sequence_number, 128);
    assert_eq!(end.buffer.data_type, BufferDataType::EndOfPartition);
    server.close().await
}

#[tokio::test]
async fn zero_credit_keeps_data_at_producer_until_grant_and_final_recycle() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let pool = DefaultNetworkBufferPool::new(3, 1)?.create_buffer_pool(3, 3)?;
    let mut partition = PipelinedResultPartition::new(id(), 1, 1)?;
    partition.setup()?;
    server.register_partition(&partition)?;
    let output = partition.subpartition(0)?;
    partition.broadcast_event(NetworkEvent::CancelCheckpoint(1), false)?;
    for value in 1..=3 {
        let mut buffer = pool.request_buffer()?.unwrap();
        buffer.try_as_mut_slice().unwrap()[0] = value;
        if value == 1 {
            buffer.data_type = BufferDataType::DataBufferWithClearEnd;
        }
        output.enqueue(buffer)?;
    }
    let mut channel =
        RemoteInputChannel::connect(server.local_addr(), request(partition.partition_id(), 0))
            .await?;
    let event = next(&mut channel).await?;
    assert_eq!((event.sequence_number, event.backlog), (0, 3));
    assert_eq!(
        EventSerializer::from_buffer(&event.buffer)?,
        NetworkEvent::CancelCheckpoint(1)
    );
    drop(event);
    assert!(timeout(PAUSE, next(&mut channel)).await.is_err());
    assert_eq!(pool.available_segments(), 0);
    assert!(channel.add_credit(0).is_err());
    channel.add_credit(1)?;
    let first = next(&mut channel).await?;
    assert_eq!((first.sequence_number, first.backlog), (1, 2));
    assert_eq!(
        first.buffer.data_type,
        BufferDataType::DataBufferWithClearEnd
    );
    assert_eq!(first.buffer.as_slice(), &[1]);
    let slice = first.buffer.slice(0..1)?;
    drop(first);

    // A priority event wakes the blocked reader without borrowing a credit.
    partition.broadcast_event(NetworkEvent::CancelCheckpoint(2), true)?;
    partition.finish()?;
    let priority = next(&mut channel).await?;
    assert_eq!((priority.sequence_number, priority.backlog), (2, 2));
    assert_eq!(
        priority.buffer.data_type,
        BufferDataType::PrioritizedEventBuffer
    );
    drop(priority);
    assert!(timeout(PAUSE, next(&mut channel)).await.is_err());
    assert_eq!(pool.available_segments(), 1);
    drop(slice);
    let second = next(&mut channel).await?;
    assert_eq!((second.sequence_number, second.backlog), (3, 1));
    assert_eq!(second.buffer.as_slice(), &[2]);
    assert!(timeout(PAUSE, next(&mut channel)).await.is_err());
    assert_eq!(pool.available_segments(), 2);
    drop(second);
    let third = next(&mut channel).await?;
    assert_eq!((third.sequence_number, third.backlog), (4, 0));
    assert_eq!(third.buffer.as_slice(), &[3]);
    let end = next(&mut channel).await?;
    assert_eq!(end.sequence_number, 5);
    assert_eq!(end.buffer.data_type, BufferDataType::EndOfPartition);
    assert_eq!(pool.available_segments(), 3);
    channel.release()?;
    server.close().await
}

#[tokio::test]
async fn input_gate_wakes_for_live_data_and_resumes_an_aligned_view() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let mut partition = PipelinedResultPartition::new(id(), 1, 5)?;
    partition.setup()?;
    server.register_partition(&partition)?;
    let channel =
        RemoteInputChannel::connect(server.local_addr(), request(partition.partition_id(), 1))
            .await?;
    let mut gate = SingleInputGate::new(0, vec![Box::new(channel)])?;
    gate.setup()?;
    assert!(gate.poll_next()?.is_none());
    partition.broadcast_event(NetworkEvent::Barrier(barrier(7)), false)?;
    partition.emit_record(Bytes::from_static(b"X"), 0)?;
    partition.finish()?;
    let Some((source, BufferOrEvent::Event { event, priority })) =
        timeout(WAIT, gate.next()).await.unwrap()?
    else {
        panic!("missing checkpoint barrier");
    };
    assert_eq!(source, info(0));
    assert_eq!(event, NetworkEvent::Barrier(barrier(7)));
    assert!(!priority);
    assert!(timeout(PAUSE, gate.next()).await.is_err());
    gate.resume_consumption(source)?;
    let Some((_, BufferOrEvent::Buffer(data))) = timeout(WAIT, gate.next()).await.unwrap()? else {
        panic!("missing frame after resume");
    };
    assert_eq!(data.as_slice(), b"\0\0\0\x01X");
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
    assert!(gate.channel(0).unwrap().is_released());
    server.close().await
}

#[tokio::test]
async fn promotion_racing_with_a_barrier_in_flight_unblocks_the_producer() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let mut partition = PipelinedResultPartition::new(id(), 1, 5)?;
    partition.setup()?;
    partition.broadcast_event(NetworkEvent::Barrier(barrier(3)), false)?;
    partition.finish()?;
    server.register_partition(&partition)?;
    let mut channel =
        RemoteInputChannel::connect(server.local_addr(), request(partition.partition_id(), 0))
            .await?;
    channel.convert_to_priority_event(0)?;
    let item = next(&mut channel).await?;
    assert_eq!(
        item.buffer.data_type,
        BufferDataType::PrioritizedEventBuffer
    );
    assert_eq!(
        EventSerializer::from_buffer(&item.buffer)?,
        NetworkEvent::Barrier(barrier(3).as_unaligned())
    );
    assert_eq!(
        next(&mut channel).await?.buffer.data_type,
        BufferDataType::EndOfPartition
    );
    server.close().await
}

#[tokio::test]
async fn partial_response_survives_a_credit_write_and_duplicate_sequence_fails() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let request = request(id(), 0);
    let mut channel = RemoteInputChannel::connect(listener.local_addr()?, request).await?;
    let (mut peer, _) = listener.accept().await?;
    assert_eq!(
        TcpFrame::read_from(&mut peer).await?,
        TcpFrame::PartitionRequest(request)
    );
    let data = TcpFrame::BufferResponse(BufferResponse {
        receiver_id: request.receiver_id,
        sequence_number: 0,
        backlog: 0,
        data_type: BufferDataType::DataBuffer,
        payload: Bytes::from_static(b"abc"),
    })
    .encode()?;
    peer.write_all(&data[..7]).await?;
    assert!(timeout(PAUSE, next(&mut channel)).await.is_err());
    channel.add_credit(2)?;
    assert_eq!(
        timeout(WAIT, TcpFrame::read_from(&mut peer))
            .await
            .unwrap()?,
        TcpFrame::AddCredit(AddCredit {
            receiver_id: request.receiver_id,
            credit: 2
        })
    );
    peer.write_all(&data[7..]).await?;
    peer.write_all(&data).await?;
    let item = next(&mut channel).await?;
    assert_eq!(item.buffer.as_slice(), b"abc");
    let error = next(&mut channel).await.err().expect("duplicate delivered");
    assert_eq!(error.code, ErrorCode::Network);
    assert!(error.message.contains("sequence"));
    channel.release()
}

#[tokio::test]
async fn independent_channels_report_errors_and_release_paused_views_on_shutdown() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let address = server.local_addr();
    let mut partition = PipelinedResultPartition::new(id(), 2, 5)?;
    partition.setup()?;
    server.register_partition(&partition)?;
    let mut missing = RemoteInputChannel::connect(address, request(id(), 1)).await?;
    let error = next(&mut missing).await.err().expect("missing partition");
    assert_eq!(error.code, ErrorCode::Network);
    assert!(error.message.contains("unknown partition"));

    let pool = DefaultNetworkBufferPool::new(1, 5)?.create_buffer_pool(1, 1)?;
    partition.broadcast_event(NetworkEvent::CancelCheckpoint(5), false)?;
    partition
        .subpartition(0)?
        .enqueue(pool.request_buffer()?.unwrap())?;
    partition.emit_record(Bytes::from_static(b"Y"), 1)?;
    let mut paused =
        RemoteInputChannel::connect(address, request(partition.partition_id(), 0)).await?;
    let mut live = RemoteInputChannel::connect(
        address,
        PartitionRequest {
            subpartition_index: 1,
            receiver_id: info(1),
            ..request(partition.partition_id(), 1)
        },
    )
    .await?;
    assert_eq!(next(&mut paused).await?.sequence_number, 0);
    assert_eq!(next(&mut live).await?.sequence_number, 0);
    let item = next(&mut live).await?;
    assert_eq!(item.buffer.as_slice(), b"\0\0\0\x01Y");
    assert_eq!(pool.available_segments(), 0);
    paused.release()?;
    timeout(WAIT, pool.available()).await.unwrap()?;
    assert!(paused.add_credit(1).is_err());
    let mut partial = TcpStream::connect(address).await?;
    partial.write_all(&[0, 0]).await?;
    timeout(WAIT, server.close()).await.unwrap()?;
    assert!(next(&mut live).await.is_err());
    assert!(server.register_partition(&partition).is_err());
    assert!(TcpStream::connect(address).await.is_err());
    server.close().await
}

#[tokio::test]
async fn abrupt_upstream_disconnect_mid_frame_wakes_waiting_and_blocked_gates() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    for blocked in [false, true] {
        let request = request(id(), 2);
        let mut channel = RemoteInputChannel::connect(listener.local_addr()?, request).await?;
        let (mut peer, _) = listener.accept().await?;
        assert_eq!(
            TcpFrame::read_from(&mut peer).await?,
            TcpFrame::PartitionRequest(request)
        );
        let frame = |sequence_number| {
            TcpFrame::BufferResponse(BufferResponse {
                receiver_id: request.receiver_id,
                sequence_number,
                backlog: 0,
                data_type: BufferDataType::DataBuffer,
                payload: Bytes::from_static(b"abc"),
            })
        };
        if blocked {
            // A blocked gate cannot consume the buffer ahead of the error.
            frame(0).write_to(&mut peer).await?;
            timeout(
                WAIT,
                poll_fn(|cx| match channel.peek_data_type(Some(cx.waker())) {
                    Ok(None) => Poll::Pending,
                    ready => Poll::Ready(ready),
                }),
            )
            .await
            .unwrap()?;
        }
        let mut gate = SingleInputGate::new(0, vec![Box::new(channel)])?;
        gate.setup()?;
        if blocked {
            gate.block_consumption(info(0))?;
            peer.set_zero_linger()?;
        }
        let partial = frame(i32::from(blocked)).encode()?;
        peer.write_all(&partial[..partial.len() - 1]).await?;
        let mut waiting = gate.next();
        tokio::select! {
            biased;
            _ = &mut waiting => panic!("a partial frame must not be delivered"),
            _ = tokio::task::yield_now() => {}
        }
        let start = Instant::now();
        drop(peer);
        let error = timeout(FAST_FAIL, waiting)
            .await
            .expect("gate was not woken by peer disconnect")
            .err()
            .expect("disconnect treated as end of input");
        assert!(start.elapsed() < FAST_FAIL);
        assert!(matches!(error.code, ErrorCode::Network | ErrorCode::Io));
        assert!(error.message.contains("disconnected"), "{error}");
        assert!(error.message.contains("EndOfPartition"), "{error}");
        assert!(!gate.is_finished());
        assert_eq!(error_code(gate.poll_next()), error.code);
    }
    Ok(())
}

#[tokio::test]
async fn abrupt_downstream_disconnect_at_zero_credit_releases_the_view() -> Result<()> {
    let server = TcpPartitionServer::bind("127.0.0.1:0").await?;
    let pool = DefaultNetworkBufferPool::new(1, 5)?.create_buffer_pool(1, 1)?;
    for reset in [false, true] {
        let mut partition = PipelinedResultPartition::new(id(), 1, 5)?;
        partition.setup()?;
        server.register_partition(&partition)?;
        partition.broadcast_event(NetworkEvent::CancelCheckpoint(1), false)?;
        let output = partition.subpartition(0)?;
        output.enqueue(pool.request_buffer()?.unwrap())?;

        let mut peer = TcpStream::connect(server.local_addr()).await?;
        TcpFrame::PartitionRequest(request(partition.partition_id(), 0))
            .write_to(&mut peer)
            .await?;
        // This credit-free event proves the view is active with data queued.
        let TcpFrame::BufferResponse(event) = timeout(WAIT, TcpFrame::read_from(&mut peer))
            .await
            .unwrap()?
        else {
            panic!("expected event before backpressure");
        };
        assert_eq!(event.backlog, 1);
        assert_eq!(pool.available_segments(), 0);
        let credit = TcpFrame::AddCredit(AddCredit {
            receiver_id: info(0),
            credit: 1,
        })
        .encode()?;
        peer.write_all(&credit[..7]).await?;
        if reset {
            peer.set_zero_linger()?;
        }
        let start = Instant::now();
        drop(peer);
        timeout(FAST_FAIL, pool.available())
            .await
            .expect("paused connection retained the producer's buffer")?;
        assert!(start.elapsed() < FAST_FAIL);
        assert_eq!(pool.available_segments(), 1);
        assert!(output.enqueue(pool.request_buffer()?.unwrap()).is_err());
    }
    timeout(FAST_FAIL, server.close()).await.unwrap()
}

#[tokio::test]
async fn compressed_responses_validate_both_headers_and_every_payload_byte() -> Result<()> {
    const PAYLOAD: usize = 4 + 1 + 8 + 4 + 4 + 1;
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let compressor = BufferCompressor::new(CompressionConfig::new(codec))?;
        let response = BufferResponse {
            receiver_id: info(7),
            sequence_number: -3,
            backlog: 2,
            data_type: BufferDataType::DataBufferWithClearEnd,
            payload: vec![42; 4096].into(),
        };
        let frame = TcpFrame::BufferResponse(response.clone());
        let wire = frame.encode_with(Some(&compressor))?;
        assert_eq!(wire[4], 0x82);
        assert_eq!(wire[PAYLOAD - 1], 0x87);
        assert_eq!(wire[PAYLOAD], codec as u8);
        assert_eq!(&wire[PAYLOAD + 5..PAYLOAD + 9], &4096_u32.to_le_bytes());
        assert_eq!(TcpFrame::decode(&wire)?, frame);
        assert_eq!(TcpFrame::read_from(&mut wire.as_ref()).await?, frame);
        for i in 0..wire.len() {
            for bit in 0..8 {
                let mut corrupt = wire.to_vec();
                corrupt[i] ^= 1 << bit;
                assert_eq!(
                    error_code(TcpFrame::decode(&corrupt)),
                    ErrorCode::Network,
                    "flipped byte {i} bit {bit}",
                );
            }
            assert!(TcpFrame::decode(&wire[..i]).is_err(), "cut at {i}");
        }
        assert_eq!(
            error_code(TcpFrame::read_from(&mut &wire[..wire.len() - 1]).await),
            ErrorCode::Network,
        );

        // Recompute the checksum to reach semantic validation even when
        // the sender supplied consistent framing around invalid contents.
        for (offset, change) in [
            (PAYLOAD - 1, &[0x81][..]), // compressed event
            (PAYLOAD, &[0xFF]),         // unknown codec
            (PAYLOAD + 1, &0_u32.to_le_bytes()),
            (PAYLOAD + 5, &u32::MAX.to_le_bytes()),
            (PAYLOAD + 5, &4097_u32.to_le_bytes()),
        ] {
            let mut bad = wire.to_vec();
            bad[offset..offset + change.len()].copy_from_slice(change);
            let end = bad.len() - 4;
            let checksum = crate::codec::crc32(&bad[4..end]);
            bad[end..].copy_from_slice(&checksum.to_be_bytes());
            assert_eq!(error_code(TcpFrame::decode(&bad)), ErrorCode::Network);
        }
        for data_type in [
            BufferDataType::EventBuffer,
            BufferDataType::PrioritizedEventBuffer,
            BufferDataType::AlignedCheckpointBarrier,
        ] {
            let event = TcpFrame::BufferResponse(BufferResponse {
                data_type,
                ..response.clone()
            });
            assert_eq!(event.encode_with(Some(&compressor))?, event.encode()?);
        }
        let disabled = BufferCompressor::new(CompressionConfig::default())?;
        assert_eq!(frame.encode_with(Some(&disabled))?, frame.encode()?);
    }
    Ok(())
}

#[tokio::test]
async fn partial_compressed_response_uses_credit_at_frame_completion() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let compressor = BufferCompressor::new(CompressionConfig::new(codec))?;
        let request = request(id(), 0);
        let mut channel = RemoteInputChannel::connect(listener.local_addr()?, request).await?;
        let (mut peer, _) = timeout(WAIT, listener.accept()).await.unwrap()?;
        assert_eq!(
            TcpFrame::read_from(&mut peer).await?,
            TcpFrame::PartitionRequest(request)
        );
        let response = |sequence_number| {
            TcpFrame::BufferResponse(BufferResponse {
                receiver_id: request.receiver_id,
                sequence_number,
                backlog: 1,
                data_type: BufferDataType::DataBufferWithClearEnd,
                payload: vec![9; 1024].into(),
            })
            .encode_with(Some(&compressor))
        };
        let first = response(0)?;
        let cut = first.len() - 1;
        peer.write_all(&first[..cut]).await?;
        assert!(timeout(PAUSE, channel.available()).await.is_err());
        channel.add_credit(1)?;
        assert_eq!(
            timeout(WAIT, TcpFrame::read_from(&mut peer))
                .await
                .unwrap()?,
            TcpFrame::AddCredit(AddCredit {
                receiver_id: request.receiver_id,
                credit: 1
            })
        );
        peer.write_all(&first[cut..]).await?;
        let held = next(&mut channel).await?;
        assert_eq!(
            held.buffer.data_type,
            BufferDataType::DataBufferWithClearEnd
        );
        assert!(!held.buffer.compressed);
        assert_eq!(held.buffer.as_slice(), [9; 1024]);
        // A second response before the first lease is returned is illegal.
        peer.write_all(&response(1)?).await?;
        assert_eq!(error_code(next(&mut channel).await), ErrorCode::Network);
        drop(held);
        channel.release()?;
    }
    Ok(())
}
