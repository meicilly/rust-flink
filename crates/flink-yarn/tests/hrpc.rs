#[path = "hrpc/native.rs"]
mod native;
#[path = "hrpc/server.rs"]
mod server;

use flink_yarn::ipc::{HrpcClient, NodeIdProto, RpcStatusProto};
use rh_common_error::{ErrorCode, Result};
use server::{identity, listen, Peer};
use std::time::Duration;
use tokio::io::AsyncWriteExt;

const PROTOCOL: &str = "test.EchoProtocolPB";

fn node(port: i32) -> NodeIdProto {
    NodeIdProto {
        host: Some("node".into()),
        port: Some(port),
    }
}

#[tokio::test]
async fn multiplexes_out_of_order_replies_and_reuses_the_same_connection() -> Result<()> {
    let (listener, address) = listen().await;
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener, PROTOCOL).await;
        let (a, one) = peer.receive::<NodeIdProto>("echo").await;
        let (b, two) = peer.receive::<NodeIdProto>("echo").await;
        assert_ne!(a.call_id, b.call_id);
        assert_eq!(a.retry_count, one.port);
        assert_eq!(b.retry_count, two.port);
        peer.reply(b.call_id, &two).await;
        peer.reply(a.call_id, &one).await;
        assert_eq!(peer.call::<NodeIdProto>(2, "echo").await, node(3));
        peer.send(2, RpcStatusProto::Success, &[]).await;
        peer.eof().await;
    });
    let client = HrpcClient::connect(address, PROTOCOL, identity()).await?;
    let other = client.clone();
    let (one, two) = (node(1), node(2));
    let (a, b) = tokio::try_join!(
        client.call_with_retry_count::<NodeIdProto>("echo", &one, 1),
        other.call_with_retry_count::<NodeIdProto>("echo", &two, 2),
    )?;
    assert_eq!((a, b), (one, two));
    assert_eq!(
        client.call::<NodeIdProto>("echo", &node(3)).await?,
        NodeIdProto::default()
    );
    other.shutdown().await;
    assert!(client.is_closed());
    client.shutdown().await;
    server.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn error_is_per_call_and_fatal_preserves_remote_exception_for_all_waiters() -> Result<()> {
    let (listener, address) = listen().await;
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener, PROTOCOL).await;
        peer.call::<NodeIdProto>(0, "fail").await;
        peer.send(0, RpcStatusProto::Error, &[]).await;
        let value: NodeIdProto = peer.call(1, "recover").await;
        peer.reply(1, &value).await;
        peer.call::<NodeIdProto>(2, "fatal").await;
        peer.call::<NodeIdProto>(3, "fatal").await;
        peer.send(-1, RpcStatusProto::Fatal, &[]).await;
        peer.eof().await;
    });
    let client = HrpcClient::connect(address, PROTOCOL, identity()).await?;
    let req = node(1);
    let err = client.call::<NodeIdProto>("fail", &req).await.unwrap_err();
    assert!(err.message.contains("ERROR"));
    assert!(err.message.contains("ErrorApplication"));
    assert_eq!(client.call::<NodeIdProto>("recover", &req).await?, req);
    let (first, second) = tokio::join!(
        client.call::<NodeIdProto>("fatal", &req),
        client.call::<NodeIdProto>("fatal", &req)
    );
    for error in [first.unwrap_err(), second.unwrap_err()] {
        assert!(error.message.contains("FATAL"));
        assert!(error.message.contains("FatalUnauthorized"));
        for remote in [&error, &err] {
            assert_eq!(remote.code(), ErrorCode::Rpc);
            assert!(remote
                .message
                .contains("org.apache.hadoop.yarn.exceptions.YarnException"));
            assert!(remote.message.contains("scheduler refused request"));
        }
    }
    server.await.unwrap();
    assert!(client.is_closed());
    Ok(())
}

#[tokio::test]
async fn io_deadline_and_explicit_shutdown_interrupt_stalled_responses() -> Result<()> {
    for shutdown in [false, true] {
        let (listener, address) = listen().await;
        let mut config = identity();
        if !shutdown {
            config.io_timeout = Duration::from_millis(200);
        }
        let client = HrpcClient::connect(address, PROTOCOL, config).await?;
        let other = client.clone();
        let task = tokio::spawn(async move {
            let mut peer = Peer::accept(listener, PROTOCOL).await;
            peer.call::<NodeIdProto>(0, "wait").await;
            if shutdown {
                other.shutdown().await;
            }
            peer.eof().await;
        });
        let err = client
            .call::<NodeIdProto>("wait", &node(1))
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            if shutdown {
                ErrorCode::Cancelled
            } else {
                ErrorCode::Network
            }
        );
        task.await.unwrap();
        assert!(client.is_closed());
    }
    Ok(())
}

#[tokio::test]
async fn malformed_frames_and_wrong_call_ids_close_the_connection() -> Result<()> {
    for case in 0..3 {
        let (listener, address) = listen().await;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener, PROTOCOL).await;
            peer.call::<NodeIdProto>(0, "malformed").await;
            match case {
                0 => peer.stream.write_u32(u32::MAX).await.unwrap(),
                1 => peer.send(0, RpcStatusProto::Success, &[0, 0]).await,
                _ => peer.reply(1, &node(1)).await,
            }
            peer.eof().await;
        });
        let client = HrpcClient::connect(address, PROTOCOL, identity()).await?;
        let err = client
            .call::<NodeIdProto>("malformed", &node(1))
            .await
            .unwrap_err();
        assert_eq!(err.code(), ErrorCode::Serialization);
        server.await.unwrap();
    }
    Ok(())
}
