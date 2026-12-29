use flink_core::{Buffer, DataType, MemorySegment};
use flink_network::{
    BarrierOptions, BufferOrEvent, CheckpointBarrier, CompressionCodec, CompressionConfig,
    InputChannelInfo, NetworkEvent,
};
use flink_rpc::{MainThreadExecutor, RpcService};
use flink_test_utils::{ChaosSeed, FaultAction, FaultInjector, FaultRule, OneShotLatch};
use flink_tests::{
    decode_framed_i32, encode_i32_payload, network_rpc::reassemble_fragmented_records, FaultBridge,
    LoopbackShuffleConfig, LoopbackShufflePair, TcpRpcHarness, TestWorkspace,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    sync::{mpsc, Arc},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinSet, time::timeout};

const LIMIT: Duration = Duration::from_secs(5);

async fn next(pair: &mut LoopbackShufflePair) -> Result<(InputChannelInfo, BufferOrEvent)> {
    Ok(timeout(LIMIT, pair.gate.next())
        .await
        .expect("stalled input gate")?
        .expect("unexpected end of input"))
}

async fn data(pair: &mut LoopbackShufflePair, channel: u32) -> Result<Buffer> {
    let (info, item) = next(pair).await?;
    assert_eq!((info.gate_index, info.channel_index), (0, channel));
    let BufferOrEvent::Buffer(buffer) = item else {
        panic!("expected record");
    };
    Ok(buffer)
}

async fn end(pair: &mut LoopbackShufflePair) -> Result<()> {
    let (_, item) = next(pair).await?;
    assert!(matches!(
        item,
        BufferOrEvent::Event {
            event: NetworkEvent::EndOfPartition,
            ..
        }
    ));
    assert!(pair.gate.is_finished());
    assert!(pair.gate.next().await?.is_none());
    Ok(())
}

#[tokio::test]
async fn last_buffer_reference_returns_exactly_one_credit_and_priority_bypasses_the_stall(
) -> Result<()> {
    let mut pair = LoopbackShufflePair::deploy(
        LoopbackShuffleConfig {
            total_segments: 3,
            segment_size: 32,
            initial_credit: 1,
            ..Default::default()
        },
        None,
    )
    .await?;
    let address = pair.env.local_addr();
    let record = |seq| encode_i32_payload(seq, 28);
    pair.writer.emit_record(record(0), 0)?;
    let held = data(&mut pair, 0).await?;
    assert_eq!(decode_framed_i32(&held)?, (0, 28));
    let slice = held.slice(4..8)?;
    drop(held);

    // Two full producer segments, one retained input credit.
    pair.writer.emit_record(record(1), 0)?;
    pair.writer.emit_record(record(2), 0)?;
    assert_eq!(
        pair.writer.emit_record(record(3), 0).unwrap_err().code(),
        ErrorCode::Backpressure
    );
    let barrier = NetworkEvent::Barrier(CheckpointBarrier {
        id: 41,
        timestamp: 1000,
        options: BarrierOptions::Unaligned,
    });
    pair.writer.broadcast_event(barrier.clone(), true)?;
    let (_, event) = next(&mut pair).await?;
    assert!(matches!(event, BufferOrEvent::Event { event, priority: true } if event == barrier));
    assert!(pair.gate.poll_next()?.is_none());
    let queued = pair.env.snapshot_inflight_buffers()?;
    assert_eq!(queued.outputs.len(), 1);
    assert_eq!(
        reassemble_fragmented_records(queued.outputs.values().next().unwrap())?,
        [(1, 28), (2, 28)]
    );
    tokio::select! {
        biased;
        ready = pair.writer.available() => panic!("writer advanced without credit: {ready:?}"),
        _ = std::future::ready(()) => {}
    }

    drop(slice);
    timeout(LIMIT, pair.writer.available())
        .await
        .expect("credit was not returned")?;
    let held = data(&mut pair, 0).await?;
    assert_eq!(decode_framed_i32(&held)?, (1, 28));
    pair.writer.emit_record(record(3), 0)?;
    assert_eq!(
        pair.writer.emit_record(record(4), 0).unwrap_err().code(),
        ErrorCode::Backpressure
    );
    drop(held);
    pair.writer.finish()?;
    for seq in [2, 3] {
        assert_eq!(decode_framed_i32(&data(&mut pair, 0).await?)?, (seq, 28));
    }
    end(&mut pair).await?;
    pair.shutdown().await?;
    TcpListener::bind(address).await?;
    Ok(())
}

#[tokio::test]
async fn channels_have_independent_credit_windows() -> Result<()> {
    let mut pair = LoopbackShufflePair::deploy(
        LoopbackShuffleConfig {
            total_segments: 6,
            segment_size: 8,
            initial_credit: 1,
            num_subpartitions: 2,
            ..Default::default()
        },
        None,
    )
    .await?;
    assert_eq!(pair.gate.number_of_input_channels(), 2);
    pair.writer.emit_record(encode_i32_payload(0, 4), 0)?;
    let held = data(&mut pair, 0).await?;
    pair.writer.emit_record(encode_i32_payload(1, 4), 0)?;
    for seq in 10..30 {
        pair.writer.emit_record(encode_i32_payload(seq, 4), 1)?;
        assert_eq!(decode_framed_i32(&data(&mut pair, 1).await?)?, (seq, 4));
    }
    assert!(pair.gate.poll_next()?.is_none());
    drop(held);
    assert_eq!(decode_framed_i32(&data(&mut pair, 0).await?)?, (1, 4));
    pair.writer.finish()?;
    let mut finished = Vec::new();
    for _ in 0..2 {
        let (info, event) = next(&mut pair).await?;
        assert!(matches!(
            event,
            BufferOrEvent::Event {
                event: NetworkEvent::EndOfPartition,
                ..
            }
        ));
        finished.push(info.channel_index);
    }
    finished.sort_unstable();
    assert_eq!(finished, [0, 1]);
    assert!(pair.gate.is_finished());
    pair.shutdown().await
}

#[tokio::test]
async fn compressed_tcp_reassembles_split_headers_and_multi_segment_payloads() -> Result<()> {
    for codec in [CompressionCodec::Lz4, CompressionCodec::Zstd] {
        let mut pair = LoopbackShufflePair::deploy(
            LoopbackShuffleConfig {
                segment_size: 1024,
                initial_credit: 4,
                compression: CompressionConfig::new(codec),
                ..Default::default()
            },
            None,
        )
        .await?;
        // The second length prefix starts two bytes before a segment boundary.
        let records = [(-1, 1018), (2, 2049), (3, 27)];
        for (seq, size) in records {
            pair.writer.emit_record(encode_i32_payload(seq, size), 0)?;
        }
        pair.writer.finish()?;
        let mut buffers = Vec::new();
        for _ in 0..4 {
            buffers.push(data(&mut pair, 0).await?);
        }
        assert_eq!(reassemble_fragmented_records(&buffers)?, records);
        assert!(reassemble_fragmented_records(&buffers[..3]).is_err());
        drop(buffers);
        end(&mut pair).await?;
        let stats = pair.env.compression_stats();
        assert!(stats.compressed_buffers >= 3);
        assert!(stats.compressed_bytes < stats.original_bytes);
        pair.shutdown().await?;
    }
    Ok(())
}

#[tokio::test]
async fn shuffle_fault_rules_drop_and_duplicate_only_the_selected_frames() -> Result<()> {
    let bridge = Arc::new(FaultBridge::new(13));
    bridge.add_rule(FaultRule::new("send:0", "1", FaultAction::ChannelDrop))?;
    bridge.add_rule(FaultRule::new(
        "recv:0:0",
        "0",
        FaultAction::Fail {
            code: ErrorCode::Serialization,
            message: "duplicate frame".into(),
        },
    ))?;
    let mut pair = LoopbackShufflePair::deploy(
        LoopbackShuffleConfig {
            segment_size: 8,
            initial_credit: 1,
            ..Default::default()
        },
        Some(bridge.clone()),
    )
    .await?;
    for seq in 0..3 {
        pair.writer.emit_record(encode_i32_payload(seq, 4), 0)?;
    }
    pair.writer.finish()?;
    for seq in [0, 0, 2] {
        assert_eq!(decode_framed_i32(&data(&mut pair, 0).await?)?, (seq, 4));
    }
    end(&mut pair).await?;
    assert_eq!(bridge.history().len(), 2);
    assert_eq!(bridge.trigger_latch().generation(), 2);
    pair.shutdown().await
}

#[test]
fn record_decoders_reject_bad_lengths_payloads_and_event_buffers() {
    let buffer = |bytes| Buffer::new(MemorySegment::from_vec(bytes), Arc::new(drop));
    let mut corrupt = 16_i32.to_be_bytes().to_vec();
    corrupt.extend(encode_i32_payload(17, 16));
    corrupt[9] ^= 1;
    for bytes in [vec![0; 3], vec![0xff; 8], vec![0; 8], corrupt] {
        let invalid = buffer(bytes);
        assert_eq!(
            decode_framed_i32(&invalid).unwrap_err().code(),
            ErrorCode::Serialization
        );
        assert_eq!(
            reassemble_fragmented_records(&[invalid])
                .unwrap_err()
                .code(),
            ErrorCode::Serialization
        );
    }
    let mut event = buffer(vec![0; 8]);
    event.data_type = DataType::EventBuffer;
    assert_eq!(
        decode_framed_i32(&event).unwrap_err().code(),
        ErrorCode::Network
    );
    assert_eq!(
        reassemble_fragmented_records(&[event]).unwrap_err().code(),
        ErrorCode::Network
    );
}

#[tokio::test]
async fn invalid_credit_and_overcommitted_segment_reservations_fail_deployment() {
    for (credit, expected) in [(0, ErrorCode::Config), (2, ErrorCode::Backpressure)] {
        let result = LoopbackShufflePair::deploy(
            LoopbackShuffleConfig {
                total_segments: 2,
                initial_credit: credit,
                ..Default::default()
            },
            None,
        )
        .await;
        assert_eq!(result.err().unwrap().code(), expected);
    }
}

#[tokio::test]
async fn multiplexed_rpc_isolates_dropped_calls_remote_errors_and_oversized_frames() -> Result<()> {
    let injector = Arc::new(FaultInjector::new(ChaosSeed(13)));
    let bridge = Arc::new(FaultBridge::from_injector(injector.clone()));
    let server = TcpRpcHarness::bind(None).await?;
    let client = TcpRpcHarness::bind(Some(bridge.clone())).await?;
    let (address, mailbox) = server.start_endpoint("records", 64)?;
    server.register_method(&address, "echo", move |payload| {
        if !mailbox.is_main_thread() {
            return Err(RhError::new(ErrorCode::Internal, "off mailbox thread"));
        }
        Ok(payload)
    })?;
    server.register_method(&address, "fail", |_| {
        Err(RhError::new(ErrorCode::Checkpoint, "declined"))
    })?;
    let mut rule = FaultRule::new(&address, "echo", FaultAction::ChannelDrop);
    rule.skip_first = 1;
    rule.max_triggers = Some(1);
    injector.add_rule(rule)?;
    let gateway = client.connect_unfenced(&address).await?;
    assert_eq!(gateway.call("echo", [1]).await?, [1]);
    assert_eq!(
        gateway.call("echo", [2]).await.unwrap_err().code(),
        ErrorCode::Rpc
    );
    timeout(LIMIT, bridge.first_fault_latch().wait())
        .await
        .unwrap();
    let error = gateway.call("fail", []).await.unwrap_err();
    assert_eq!(
        (error.code(), error.message.as_str()),
        (ErrorCode::Checkpoint, "declined")
    );
    assert_eq!(
        gateway.call("missing", []).await.unwrap_err().code(),
        ErrorCode::Rpc
    );
    assert_eq!(
        gateway
            .call("echo", vec![0; 8 * 1024 * 1024])
            .await
            .unwrap_err()
            .code(),
        ErrorCode::Serialization
    );

    let mut calls = JoinSet::new();
    for seq in 0..32_u8 {
        let gateway = gateway.clone();
        calls.spawn(async move {
            let payload = vec![seq; usize::from(seq) * 73];
            assert_eq!(gateway.call("echo", payload.clone()).await?, payload);
            Ok::<_, RhError>(())
        });
    }
    timeout(LIMIT, async {
        while let Some(reply) = calls.join_next().await {
            reply.unwrap()?;
        }
        Ok::<_, RhError>(())
    })
    .await
    .expect("multiplexed calls stalled")?;
    assert_eq!(bridge.trigger_latch().generation(), 1);
    assert_eq!(injector.history()[0].op, "echo");
    server.close().await?;
    assert_eq!(
        gateway.call("echo", [3]).await.unwrap_err().code(),
        ErrorCode::Network
    );
    client.close().await
}

#[tokio::test]
async fn mailbox_reports_backpressure_and_resumes_in_fifo_order() -> Result<()> {
    let rpc = TcpRpcHarness::bind(None).await?;
    let (address, mailbox) = rpc.start_endpoint("bounded", 1)?;
    rpc.register_method(&address, "echo", Ok)?;
    let gateway = rpc.connect_unfenced(&address).await?;
    let entered = Arc::new(OneShotLatch::new());
    let (release, wait) = mpsc::channel();
    mailbox.execute(Box::new({
        let entered = entered.clone();
        move || {
            entered.trigger();
            let _ = wait.recv_timeout(LIMIT);
        }
    }))?;
    timeout(LIMIT, entered.wait()).await.unwrap();
    let drained = Arc::new(OneShotLatch::new());
    mailbox.execute(Box::new({
        let drained = drained.clone();
        move || drained.trigger()
    }))?;
    assert_eq!(
        gateway.call("echo", [7]).await.unwrap_err().code(),
        ErrorCode::Backpressure
    );
    assert!(!drained.is_triggered());
    release.send(()).unwrap();
    timeout(LIMIT, drained.wait()).await.unwrap();
    assert_eq!(gateway.call("echo", [8]).await?, [8]);
    rpc.close().await
}

#[tokio::test]
async fn fenced_rpc_checks_the_token_again_after_endpoint_replacement() -> Result<()> {
    let rpc = TcpRpcHarness::bind(None).await?;
    let (address, _) = rpc.start_endpoint("leader", 4)?;
    rpc.register_fenced_method(&address, "term", vec![1], |_| Ok(vec![1]))?;
    assert_eq!(
        rpc.connect_unfenced(&address).await.err().unwrap().code(),
        ErrorCode::Fencing
    );
    let first = rpc.connect_fenced(&address, vec![1]).await?;
    assert_eq!(first.call("term", []).await?, [1]);
    rpc.service.stop_server(&address).await?;
    let (replacement, _) = rpc.start_endpoint("leader", 4)?;
    assert_eq!(address, replacement);
    rpc.register_fenced_method(&replacement, "term", vec![2], |_| Ok(vec![2]))?;
    assert_eq!(
        first.call("term", []).await.unwrap_err().code(),
        ErrorCode::Fencing
    );
    let current = rpc.connect_fenced(&address, vec![2]).await?;
    assert_eq!(current.call("term", []).await?, [2]);
    rpc.close().await
}

#[tokio::test]
async fn dropping_guards_releases_temporary_files_and_loopback_listeners() -> Result<()> {
    let workspace = TestWorkspace::new("guard_cleanup", 2)?;
    let root = workspace.root().to_owned();
    workspace.temp_dir().write_file("nested/data", b"payload")?;
    assert_ne!(workspace.port(0)?, workspace.port(1)?);
    assert!(workspace.port(2).is_err());
    assert!(workspace.mkdir("../outside").is_err());
    let rpc = TcpRpcHarness::bind(None).await?;
    let shuffle = LoopbackShufflePair::deploy(Default::default(), None).await?;
    let ports = [rpc.service.port(), shuffle.env.port()];
    for port in ports {
        assert!(TcpListener::bind(("127.0.0.1", port)).await.is_err());
    }
    drop((rpc, shuffle, workspace));
    assert!(!root.exists());
    for port in ports {
        timeout(LIMIT, async {
            loop {
                match TcpListener::bind(("127.0.0.1", port)).await {
                    Ok(listener) => return Ok::<_, std::io::Error>(listener),
                    Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => {
                        tokio::task::yield_now().await
                    }
                    Err(e) => return Err(e),
                }
            }
        })
        .await
        .expect("listener survived guard drop")?;
    }
    Ok(())
}
