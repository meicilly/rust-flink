use super::descriptor;
use crate::{
    decode_row_batch, encode_row_batch, ControlRequest, ControlResponse, Frame,
    InMemoryWorkerTransport, LocalMockPythonWorker, PythonConfigOptions as Options,
    PythonFunctionKind, PythonFunctionRunner, PythonWorkerTransport, TcpWorkerTransport,
    WorkerChannel,
};
use flink_table_common::{FieldValue, LogicalType, RowData, RowKind};
use rh_common_error::{ErrorCode, Result, RhError};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    time::{advance, timeout, Instant},
};

fn uppercase() -> LocalMockPythonWorker {
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("upper", |_, bytes| Ok(vec![bytes.to_ascii_uppercase()]));
    worker
}

fn request(instruction_id: u32, request: ControlRequest) -> Frame {
    Frame::ControlRequest {
        instruction_id,
        request,
    }
}

fn response(instruction_id: u32, response: ControlResponse) -> Frame {
    Frame::ControlResponse {
        instruction_id,
        response,
    }
}

fn data(bundle_id: u32, payload: &[u8], last: bool) -> Frame {
    Frame::DataElement {
        bundle_id,
        transform_id: "upper".into(),
        payload: payload.to_vec(),
        is_last_in_bundle: last,
    }
}

#[tokio::test]
async fn explicit_and_automatic_bundles_preserve_all_outputs() -> Result<()> {
    let options = Options {
        bundle_size: 2,
        buffer_memory_size: 1,
        ..Options::default()
    };
    let (mut runner, worker) =
        PythonFunctionRunner::local(options, descriptor("upper"), uppercase())?;
    runner.open().await?;
    assert_eq!(runner.start_bundle().await?, 1);
    runner.process_element(b"one").await?;
    runner.process_element(b"two").await?;
    // A new explicit start is legal immediately after a size-triggered flush.
    assert_eq!(runner.start_bundle().await?, 2);
    runner.process_element(b"three").await?;
    runner.process_element(b"four").await?;
    runner.process_element(b"five").await?;
    assert_eq!(
        runner.finish_bundle().await?,
        [
            b"ONE".to_vec(),
            b"TWO".to_vec(),
            b"THREE".to_vec(),
            b"FOUR".to_vec(),
            b"FIVE".to_vec()
        ]
    );
    assert!(runner.finish_bundle().await?.is_empty());
    assert_eq!(runner.start_bundle().await?, 4);
    runner.process_element(b"last").await?;
    assert_eq!(runner.close().await?, [b"LAST"]);
    worker.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn invalid_lifecycle_calls_do_not_corrupt_a_live_bundle() -> Result<()> {
    let (mut runner, worker) =
        PythonFunctionRunner::local(Options::default(), descriptor("upper"), uppercase())?;
    assert_eq!(
        runner
            .process_element(b"before open")
            .await
            .unwrap_err()
            .code,
        ErrorCode::State
    );
    runner.open().await?;
    assert_eq!(runner.open().await.unwrap_err().code, ErrorCode::State);
    runner.start_bundle().await?;
    assert_eq!(
        runner.start_bundle().await.unwrap_err().code,
        ErrorCode::State
    );
    assert!(runner.finish_bundle().await?.is_empty());
    runner.close().await?;
    assert!(runner.close().await?.is_empty());
    assert_eq!(
        runner.start_bundle().await.unwrap_err().code,
        ErrorCode::State
    );
    assert_eq!(runner.open().await.unwrap_err().code, ErrorCode::State);
    worker.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn table_function_can_emit_zero_or_many_records_per_input() -> Result<()> {
    let mut udf = descriptor("split");
    udf.kind = PythonFunctionKind::TableFunction;
    udf.serialized_fn = vec![0, 255];
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("split", |udf, input| {
        assert_eq!(udf.kind, PythonFunctionKind::TableFunction);
        assert_eq!(udf.serialized_fn, [0, 255]);
        Ok(input
            .split(|b| *b == b',')
            .filter(|word| !word.is_empty())
            .map(<[u8]>::to_vec)
            .collect())
    });
    let options = Options {
        bundle_size: 1,
        buffer_memory_size: 3,
        ..Options::default()
    };
    let (mut runner, task) = PythonFunctionRunner::local(options, udf, worker)?;
    runner.open().await?;
    runner.process_element(b",,").await?;
    runner.process_element(b"a,b,,c").await?;
    runner.process_element(b"d").await?;
    assert_eq!(runner.finish_bundle().await?, [b"a", b"b", b"c", b"d"]);
    runner.close().await?;
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn row_function_uses_registered_types_and_extra_args() -> Result<()> {
    let mut udf = descriptor("multiply");
    udf.input_types = vec![LogicalType::Int];
    udf.output_type = LogicalType::Int;
    udf.takes_row_as_input = true;
    udf.extra_args.insert("factor".into(), "7".into());
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("multiply", |udf, bytes| {
        assert!(udf.takes_row_as_input);
        assert_eq!(udf.input_types, [LogicalType::Int]);
        let factor = udf.extra_args["factor"].parse::<i32>().unwrap();
        let mut rows = decode_row_batch(bytes)?;
        for row in &mut rows {
            if let FieldValue::Int(n) = &mut row.fields[0] {
                *n *= factor;
            }
        }
        Ok(vec![encode_row_batch(&rows)?])
    });
    let (mut runner, task) = PythonFunctionRunner::local(Options::default(), udf, worker)?;
    runner.open().await?;
    let input = RowData::with_kind(RowKind::UpdateAfter, vec![FieldValue::Int(6)]);
    runner.process_element(encode_row_batch(&[input])?).await?;
    let outputs = runner.finish_bundle().await?;
    assert_eq!(
        decode_row_batch(&outputs[0])?,
        [RowData::with_kind(
            RowKind::UpdateAfter,
            vec![FieldValue::Int(42)]
        )]
    );
    runner.close().await?;
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn registration_rejects_unknown_handlers() -> Result<()> {
    let (mut runner, task) =
        PythonFunctionRunner::local(Options::default(), descriptor("missing"), uppercase())?;
    let err = runner.open().await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Rpc);
    assert!(err.message.contains("404"));
    runner.close().await?;
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn handler_failure_preserves_worker_code_and_message_and_ends_session() -> Result<()> {
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("fail", |_, _| {
        Err(RhError::new(ErrorCode::Internal, "injected failure"))
    });
    let (mut runner, task) =
        PythonFunctionRunner::local(Options::default(), descriptor("fail"), worker)?;
    runner.open().await?;
    let err = runner.process_element(b"record").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Rpc);
    assert!(err.message.contains("500") && err.message.contains("injected failure"));
    assert_eq!(
        runner.finish_bundle().await.unwrap_err().code,
        ErrorCode::State
    );
    runner.close().await?;
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn both_directions_enforce_the_configured_wire_limit() -> Result<()> {
    let options = Options {
        max_frame_bytes: 512,
        ..Options::default()
    };
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("large", |_, _| Ok(vec![vec![3; 512]]));
    let (mut runner, task) =
        PythonFunctionRunner::local(options.clone(), descriptor("large"), worker)?;
    runner.open().await?;
    let err = runner.process_element(b"x").await.unwrap_err();
    assert!(err.message.contains("413") && err.message.contains("limit"));
    task.await.unwrap()?;
    let (mut runner, task) =
        PythonFunctionRunner::local(options, descriptor("upper"), uppercase())?;
    runner.open().await?;
    let err = runner.process_element(vec![0; 512]).await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Serialization);
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn bundle_timer_flushes_while_the_caller_is_idle() -> Result<()> {
    let options = Options {
        bundle_time_ms: 20,
        ..Options::default()
    };
    let (mut runner, task) =
        PythonFunctionRunner::local(options, descriptor("upper"), uppercase())?;
    runner.open().await?;
    runner.process_element(b"a").await?;
    advance(Duration::from_millis(19)).await;
    assert_eq!(
        runner.start_bundle().await.unwrap_err().code,
        ErrorCode::State
    );
    advance(Duration::from_millis(1)).await;
    assert_eq!(runner.start_bundle().await?, 2);
    runner.process_element(b"b").await?;
    assert_eq!(runner.finish_bundle().await?, [b"A", b"B"]);
    runner.close().await?;
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn slow_worker_times_out_and_stops_without_waiting_for_delay() -> Result<()> {
    let options = Options {
        worker_timeout_ms: 15,
        ..Options::default()
    };
    let worker = uppercase().with_delay(Duration::from_secs(60));
    let (mut runner, task) = PythonFunctionRunner::local(options, descriptor("upper"), worker)?;
    runner.open().await?;
    let before = Instant::now();
    let err = runner.process_element(b"record").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Rpc);
    assert!(err.message.contains("timed out after 15 ms"));
    runner.close().await?;
    task.await.unwrap()?;
    assert!(before.elapsed() < Duration::from_secs(1));
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn timeout_also_bounds_registration_writes_and_reads() -> Result<()> {
    for capacity in [1, 1024] {
        let options = Options {
            worker_timeout_ms: 10,
            ..Options::default()
        };
        let (client, _silent) = InMemoryWorkerTransport::pair(capacity)?;
        let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
        assert!(runner
            .open()
            .await
            .unwrap_err()
            .message
            .contains("timed out"));
        runner.close().await?;
    }
    Ok(())
}

#[tokio::test]
async fn mock_worker_checks_state_ids_and_last_element_flag() -> Result<()> {
    let options = Options::default();
    let (client, server) = InMemoryWorkerTransport::pair(1024)?;
    let task = uppercase().spawn(server, &options);
    let mut channel = WorkerChannel::new(client, &options);
    channel
        .send(&request(1, ControlRequest::StartBundle))
        .await?;
    assert!(matches!(
        channel.recv().await?,
        Some(Frame::ControlResponse {
            response: ControlResponse::Error { code: 409, .. },
            ..
        })
    ));
    for frame in [
        request(2, ControlRequest::RegisterUdf(descriptor("upper"))),
        request(3, ControlRequest::StartBundle),
    ] {
        channel.send(&frame).await?;
        assert_eq!(
            channel.recv().await?,
            Some(response(frame.id(), ControlResponse::Ack))
        );
    }
    channel.send(&data(3, b"last", true)).await?;
    assert_eq!(channel.recv().await?, Some(data(3, b"LAST", true)));
    assert_eq!(
        channel.recv().await?,
        Some(response(3, ControlResponse::Ack))
    );
    for frame in [
        data(3, b"late", false),
        request(4, ControlRequest::FinishBundle),
    ] {
        channel.send(&frame).await?;
        assert!(matches!(
            channel.recv().await?,
            Some(Frame::ControlResponse {
                response: ControlResponse::Error { .. },
                ..
            })
        ));
    }
    channel
        .send(&request(3, ControlRequest::FinishBundle))
        .await?;
    assert_eq!(
        channel.recv().await?,
        Some(response(3, ControlResponse::BundleFinished))
    );
    channel.send(&request(4, ControlRequest::Shutdown)).await?;
    assert_eq!(
        channel.recv().await?,
        Some(response(4, ControlResponse::Ack))
    );
    assert!(channel.recv().await?.is_none());
    task.await.unwrap()?;
    Ok(())
}

async fn socket_round_trip<T: PythonWorkerTransport>(client: T, server: T) -> Result<()> {
    let options = Options::default();
    let task = uppercase().spawn(server, &options);
    let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
    runner.open().await?;
    runner.process_element(vec![b'x'; 100_000]).await?;
    assert_eq!(runner.close().await?, [vec![b'X'; 100_000]]);
    task.await.unwrap()?;
    Ok(())
}

#[cfg(unix)]
#[tokio::test]
async fn unix_socket_exercises_multiple_read_buffers() -> Result<()> {
    let (client, server) = crate::UnixWorkerTransport::pair()?;
    socket_round_trip(client, server).await
}

#[tokio::test]
async fn loopback_tcp_exercises_multiple_read_buffers() -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await?;
    let addr = listener.local_addr()?;
    let (client, (server, _)) = tokio::try_join!(TcpStream::connect(addr), listener.accept())?;
    client.set_nodelay(true)?;
    server.set_nodelay(true)?;
    socket_round_trip(
        TcpWorkerTransport::new(client),
        TcpWorkerTransport::new(server),
    )
    .await
}

#[tokio::test]
async fn mismatched_instruction_or_unexpected_response_ends_the_session() -> Result<()> {
    for wrong in [
        response(1, ControlResponse::Ack),
        response(0, ControlResponse::BundleFinished),
        data(0, b"x", false),
    ] {
        let options = Options::default();
        let (client, server) = InMemoryWorkerTransport::pair(1024)?;
        let mut peer = WorkerChannel::new(server, &options);
        let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
        let (result, sent) = tokio::join!(runner.open(), async {
            assert_eq!(
                peer.recv().await?,
                Some(request(0, ControlRequest::RegisterUdf(descriptor("upper"))))
            );
            peer.send(&wrong).await
        });
        sent?;
        assert_eq!(result.unwrap_err().code, ErrorCode::Rpc);
        assert!(peer.recv().await?.is_none());
    }
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn idle_finish_failure_is_reported_on_the_next_runner_call() -> Result<()> {
    let options = Options {
        bundle_time_ms: 20,
        worker_timeout_ms: 50,
        ..Options::default()
    };
    let (client, server) = InMemoryWorkerTransport::pair(1024)?;
    let mut peer = WorkerChannel::new(server, &options);
    let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
    let (started, acknowledged) = tokio::join!(
        async {
            runner.open().await?;
            runner.start_bundle().await
        },
        async {
            for id in [0, 1] {
                assert_eq!(peer.recv().await?.unwrap().id(), id);
                peer.send(&response(id, ControlResponse::Ack)).await?;
            }
            Ok::<_, RhError>(())
        }
    );
    assert_eq!(started?, 1);
    acknowledged?;
    // No further runner calls until the peer has observed the timer and EOF.
    assert_eq!(
        timeout(Duration::from_millis(30), peer.recv())
            .await
            .unwrap()?,
        Some(request(1, ControlRequest::FinishBundle))
    );
    assert!(timeout(Duration::from_millis(60), peer.recv())
        .await
        .unwrap()?
        .is_none());
    let error = runner.finish_bundle().await.unwrap_err();
    assert!(error.message.contains("timed out"));
    runner.close().await?;
    Ok(())
}

#[tokio::test]
async fn oversized_worker_error_keeps_code_and_valid_utf8() -> Result<()> {
    let options = Options {
        max_frame_bytes: 512,
        ..Options::default()
    };
    let mut worker = LocalMockPythonWorker::new();
    worker.register_handler("fail", |_, _| {
        Err(RhError::new(ErrorCode::Internal, "水".repeat(1000)))
    });
    let (mut runner, task) = PythonFunctionRunner::local(options, descriptor("fail"), worker)?;
    runner.open().await?;
    let err = runner.process_element(b"x").await.unwrap_err();
    assert_eq!(err.code, ErrorCode::Rpc);
    assert!(err.message.contains("500"));
    assert!(err.message.ends_with(&"水".repeat(165)));
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn runner_drains_outputs_emitted_only_at_finish_before_shutdown() -> Result<()> {
    let options = Options::default();
    let (client, server) = InMemoryWorkerTransport::pair(8)?;
    let mut peer = WorkerChannel::new(server, &options);
    let task = tokio::spawn(async move {
        for expected in [
            request(0, ControlRequest::RegisterUdf(descriptor("upper"))),
            request(1, ControlRequest::StartBundle),
            data(1, b"x", false),
        ] {
            assert_eq!(peer.recv().await?, Some(expected.clone()));
            peer.send(&response(expected.id(), ControlResponse::Ack))
                .await?;
        }
        assert_eq!(
            peer.recv().await?,
            Some(request(1, ControlRequest::FinishBundle))
        );
        peer.send(&data(1, b"first", false)).await?;
        peer.send(&data(1, b"last", true)).await?;
        peer.send(&response(1, ControlResponse::BundleFinished))
            .await?;
        assert_eq!(
            peer.recv().await?,
            Some(request(1, ControlRequest::Shutdown))
        );
        peer.send(&response(1, ControlResponse::Ack)).await?;
        assert!(peer.recv().await?.is_none());
        Ok::<_, RhError>(())
    });
    let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
    runner.open().await?;
    runner.process_element(b"x").await?;
    assert_eq!(runner.close().await?, [b"first".to_vec(), b"last".to_vec()]);
    task.await.unwrap()?;
    Ok(())
}

#[tokio::test]
async fn runner_rejects_output_after_last_and_wrong_transform() -> Result<()> {
    let mut wrong_transform = data(1, b"wrong", false);
    if let Frame::DataElement { transform_id, .. } = &mut wrong_transform {
        *transform_id = "other".into();
    }
    for outputs in [
        vec![wrong_transform],
        vec![data(1, b"a", true), data(1, b"b", false)],
    ] {
        let options = Options::default();
        let (client, server) = InMemoryWorkerTransport::pair(1024)?;
        let mut peer = WorkerChannel::new(server, &options);
        let task = tokio::spawn(async move {
            for id in [0, 1] {
                assert_eq!(peer.recv().await?.unwrap().id(), id);
                peer.send(&response(id, ControlResponse::Ack)).await?;
            }
            assert_eq!(peer.recv().await?, Some(data(1, b"x", false)));
            for output in outputs {
                peer.send(&output).await?;
            }
            assert!(peer.recv().await?.is_none());
            Ok::<_, RhError>(())
        });
        let mut runner = PythonFunctionRunner::new(options, descriptor("upper"), client);
        runner.open().await?;
        assert_eq!(
            runner.process_element(b"x").await.unwrap_err().code,
            ErrorCode::Rpc
        );
        task.await.unwrap()?;
    }
    Ok(())
}
