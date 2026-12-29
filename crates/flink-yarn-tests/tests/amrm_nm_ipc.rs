//! Black-box tests for the Hadoop v9 transport and native YARN protocols.
use flink_yarn::{
    ipc::{
        apache::{AllocateRequestProto, AllocateResponseProto},
        protobuf_wire::*,
        *,
    },
    AMRMClient, ContainerExitStatus, ContainerLaunchContextBuilder, DelegationTokens,
    HadoopCredentials, LocalResource, NativeYarnAmrmClient, NativeYarnNodeManagerClient,
    ResourceType, Visibility, YarnApplicationState, YarnNodeManagerClient,
};
use flink_yarn_tests::{exchange, hrpc_harness::*, listen};
use rh_common_error::{ErrorCode, Result};
use tokio::task::JoinSet;

#[tokio::test]
async fn v9_preamble_and_protobuf_boundaries() -> Result<()> {
    let mut buf = Vec::new();
    encode_varint(300, &mut buf);
    encode_sint32(-33, &mut buf);
    encode_sint32(-3, &mut buf);
    assert_eq!(buf, [0xac, 2, 65, 5]);
    assert_eq!(decode_varint(&buf)?, (300, 2));
    assert_eq!(decode_sint32(&buf[2..])?, (-33, 1));
    assert_eq!(decode_sint32(&buf[3..])?, (-3, 1));
    let control = RpcRequestHeaderProto {
        rpc_kind: Some(RpcKindProto::RpcProtocolBuffer),
        rpc_op: Some(OperationProto::RpcFinalPacket),
        call_id: -33,
        client_id: vec![],
        retry_count: Some(-1),
    };
    let wire = [8, 2, 16, 0, 24, 65, 34, 0, 40, 1];
    assert_eq!(control.to_proto_bytes(), wire);
    assert_eq!(RpcRequestHeaderProto::decode_proto(&wire)?, control);
    for n in [i32::MIN, -1, 0, 1, i32::MAX] {
        buf.clear();
        encode_sint32(n, &mut buf);
        assert_eq!(decode_sint32(&buf)?, (n, buf.len()));
    }
    assert!(decode_varint(&[0x80]).is_err());
    assert!(decode_varint(&[0xff; 10]).is_err());
    let payload = [0x55; 128];
    buf.clear();
    encode_delimited(&payload, &mut buf);
    assert_eq!(&buf[..2], [0x80, 1]);
    assert_eq!(decode_delimited(&buf)?, (payload.as_slice(), 130));
    assert!(decode_delimited(&buf[..129]).is_err());

    // Apache reserves tag 3. Unknown values of each wire type must leave tag 4 intact.
    let req = AllocateRequestProto {
        response_id: Some(7),
        progress: Some(0.5),
        ..Default::default()
    };
    assert_eq!(req.to_proto_bytes(), [0x20, 7, 0x2d, 0, 0, 0, 0x3f]);
    let mut extended = Vec::new();
    for (wire, value) in [
        (WireType::Varint, &[0xac, 2][..]),
        (WireType::Fixed32, &[1; 4]),
        (WireType::Fixed64, &[2; 8]),
        (WireType::LengthDelimited, buf.as_slice()),
    ] {
        assert_eq!(skip_field(wire, value)?, value.len());
        assert!(skip_field(wire, &value[..value.len() - 1]).is_err());
        encode_key(99, wire, &mut extended);
        extended.extend_from_slice(value);
    }
    req.encode_proto(&mut extended);
    assert_eq!(AllocateRequestProto::decode_proto(&extended)?, req);

    let (listener, addr) = listen().await;
    let server = async {
        let mut peer = Peer::simple(listener, AMRM).await;
        let (h, request) = peer.call::<AllocateRequestProto>("allocate").await;
        assert_eq!((h.call_id, h.retry_count), (0, Some(0)));
        assert_eq!(request, req);
        // A header without a body represents a successful empty message.
        peer.raw(&frame(
            RpcResponseHeaderProto {
                call_id: 0,
                client_id: Some(h.client_id),
                ..Default::default()
            },
            &[],
        ))
        .await;
        peer.eof().await;
    };
    let client = async {
        let rpc = HrpcClient::connect(addr, AMRM, identity()).await?;
        assert_eq!(
            rpc.call::<AllocateResponseProto>("allocate", &req).await?,
            AllocateResponseProto::default()
        );
        rpc.shutdown().await;
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn amrm_grant_launch_cancel_release_and_repeat_finish_until_acknowledged() -> Result<()> {
    let (rm_listener, rm_addr) = listen().await;
    let (nm_listener, nm_addr) = listen().await;
    let id: ContainerIdProto = worker(APP).try_into()?;
    let mut credentials = HadoopCredentials::new();
    credentials.add_secret_key("shuffle", [1, 0, 255]);
    let tokens = DelegationTokens(credentials.write_token_storage_v1()?);
    let server = async {
        let mut rm = Peer::simple(rm_listener, AMRM).await;
        rm.register().await;
        let (call, first) = rm.heartbeat(0).await;
        assert_eq!(first.ask.len(), 2);
        assert!(first.release.is_empty());
        assert_ne!(first.ask[0].priority, first.ask[1].priority);
        for ask in &first.ask {
            assert_eq!(ask.resource_name.as_deref(), Some("*"));
            assert_eq!(ask.num_containers, Some(1));
            assert_eq!(ask.node_label_expression.as_deref(), Some("ssd"));
            assert_eq!(
                ask.capability,
                Some(ResourceProto {
                    memory: Some(2048),
                    virtual_cores: Some(2)
                })
            );
        }
        rm.reply(
            call,
            &AllocateResponseProto {
                response_id: Some(1),
                allocated_containers: vec![grant(APP, nm_addr, &first.ask[0])],
                ..Default::default()
            },
        )
        .await;

        let mut nm = Peer::simple(nm_listener, NM).await;
        let (call, ctx) = nm.launch().await;
        assert_eq!(ctx.tokens.as_deref(), Some(tokens.0.as_slice()));
        assert_eq!(ctx.command, ["./taskmanager"]);
        assert_eq!(
            ctx.environment,
            [StringStringMapProto {
                key: Some("ROLE".into()),
                value: Some("tm".into())
            }]
        );
        assert_eq!(
            ctx.application_acls,
            [ApplicationACLMapProto {
                access_type: Some(ApplicationAccessTypeProto::ViewApp),
                acl: Some("operators".into())
            }]
        );
        assert_eq!(ctx.local_resources.len(), 1);
        let resource = ctx.local_resources[0].value.as_ref().unwrap();
        assert_eq!(
            resource.resource,
            Some(URLProto {
                scheme: Some("hdfs".into()),
                host: Some("nn".into()),
                port: Some(8020),
                file: Some("/bin/tm".into()),
                user_info: Some("flink".into())
            })
        );
        assert_eq!(resource.size, Some(1 << 34));
        nm.reply(
            call,
            &StartContainersResponseProto {
                failed_requests: vec![container_failure(&id)],
                ..Default::default()
            },
        )
        .await;
        let (retry, repeated) = nm.launch().await;
        assert_eq!(repeated, ctx);
        nm.reply(
            retry,
            &StartContainersResponseProto {
                succeeded_requests: vec![id.clone()],
                ..Default::default()
            },
        )
        .await;
        let (call, delta) = rm.heartbeat(1).await;
        assert_eq!(delta.release, [id.clone()]);
        let mut cancelled = first.ask[1].clone();
        cancelled.num_containers = Some(0);
        assert_eq!(delta.ask, [cancelled]);
        rm.reply(
            call,
            &AllocateResponseProto {
                response_id: Some(2),
                completed_container_statuses: vec![ContainerStatusProto {
                    container_id: Some(id.clone()),
                    exit_status: Some(-105),
                    state: Some(ContainerStateProto::Complete),
                    ..Default::default()
                }],
                ..Default::default()
            },
        )
        .await;
        rm.finish(FinalApplicationStatusProto::AppSucceeded, false)
            .await;
        rm.finish(FinalApplicationStatusProto::AppSucceeded, true)
            .await;
        nm.eof().await;
        for status in [
            FinalApplicationStatusProto::AppFailed,
            FinalApplicationStatusProto::AppKilled,
        ] {
            rm.register().await;
            rm.finish(status, true).await;
        }
        rm.eof().await;
    };
    let client = async {
        let rm = NativeYarnAmrmClient::connect(scheduler(rm_addr)).await?;
        let nm = rm.node_manager_client();
        rm.register_application_master(APP, TRACKING).await?;
        for request in [u64::MAX, 83] {
            rm.request_container(APP, demand(request)).await?;
        }
        let allocation = rm.allocate(APP).await?;
        let container = &allocation.allocated_containers[0];
        assert_eq!(
            (container.id, container.request_id),
            (worker(APP), u64::MAX)
        );
        assert_eq!(container.node_id, nm_addr.to_string());
        let ctx = ContainerLaunchContextBuilder::new("./taskmanager")
            .tokens(tokens.clone())
            .env("ROLE", "tm")
            .acls(Some("operators"), None)
            .local_resource(LocalResource {
                resource_key: "taskmanager".into(),
                remote_path: "hdfs://flink@nn:8020/bin/tm".into(),
                size: 1 << 34,
                timestamp: 123,
                checksum: 0,
                visibility: Visibility::Application,
                resource_type: ResourceType::File,
            })
            .build()?;
        let mut foreign = container.clone();
        foreign.node_id = rm_addr.to_string();
        assert_eq!(
            nm.start_container(&foreign, ctx.clone())
                .await
                .unwrap_err()
                .code(),
            ErrorCode::State
        );
        let failure = nm
            .start_container(container, ctx.clone())
            .await
            .unwrap_err();
        assert_eq!(failure.code(), ErrorCode::Rpc);
        assert!(failure
            .message
            .contains("InvalidContainerException: unknown allocation"));
        // A failed start retains the launch token. The first successful start consumes it.
        nm.start_container(container, ctx.clone()).await?;
        assert_eq!(
            nm.start_container(container, ctx).await.unwrap_err().code(),
            ErrorCode::State
        );
        rm.cancel_container_request(APP, 83).await?;
        rm.release_container(container.id).await?;
        let delta = rm.allocate(APP).await?;
        assert_eq!(
            delta.completed_containers[0].exit_status,
            ContainerExitStatus::Released
        );
        let error = rm
            .unregister_application_master(APP, YarnApplicationState::Finished, "done")
            .await
            .unwrap_err();
        assert_eq!(error.code(), ErrorCode::Rpc);
        assert_eq!(
            rm.finish_application_master(APP, YarnApplicationState::Finished, "done")
                .await?
                .is_unregistered,
            Some(true)
        );
        assert_eq!(rm.allocate(APP).await.unwrap_err().code(), ErrorCode::State);
        for state in [YarnApplicationState::Failed, YarnApplicationState::Killed] {
            rm.register_application_master(APP, TRACKING).await?;
            rm.unregister_application_master(APP, state, "done").await?;
        }
        rm.shutdown().await;
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn resync_replays_only_outstanding_demand_and_shutdown_fences_the_am() -> Result<()> {
    let (listener, addr) = listen().await;
    let server = async {
        let mut rm = Peer::simple(listener, AMRM).await;
        rm.register().await;
        let (call, first) = rm.heartbeat(0).await;
        assert_eq!(first.ask.len(), 2);
        rm.reply(
            call,
            &AllocateResponseProto {
                response_id: Some(7),
                ..Default::default()
            },
        )
        .await;
        let (call, delta) = rm.heartbeat(7).await;
        assert_eq!(delta.ask.len(), 1);
        assert_eq!(delta.ask[0].num_containers, Some(0));
        rm.reply(
            call,
            &AllocateResponseProto {
                a_m_command: Some(AMCommandProto::Resync),
                response_id: Some(8),
                ..Default::default()
            },
        )
        .await;
        rm.register().await;
        let (call, replay) = rm.heartbeat(0).await;
        assert_eq!(replay.ask.as_slice(), &first.ask[1..]);
        assert!(replay.release.is_empty());
        rm.reply(
            call,
            &AllocateResponseProto {
                a_m_command: Some(AMCommandProto::Shutdown),
                ..Default::default()
            },
        )
        .await;
        rm.eof().await;
    };
    let client = async {
        let rm = NativeYarnAmrmClient::connect(scheduler(addr)).await?;
        rm.register_application_master(APP, TRACKING).await?;
        for request in [1, 2] {
            rm.request_container(APP, demand(request)).await?;
        }
        rm.allocate(APP).await?;
        rm.cancel_container_request(APP, 1).await?;
        assert_eq!(rm.allocate(APP).await?, Default::default());
        assert_eq!(
            rm.allocate(APP).await.unwrap_err().code(),
            ErrorCode::Fencing
        );
        rm.shutdown().await;
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn nm_batches_preserve_partial_failures_and_map_single_container_exceptions() -> Result<()> {
    let (listener, addr) = listen().await;
    let good = worker(APP);
    let bad = flink_yarn::ContainerId {
        sequence: good.sequence + 1,
        ..good
    };
    let ids = vec![ContainerIdProto::try_from(good)?, bad.try_into()?];
    let failure = container_failure(&ids[1]);
    let starts = StartContainersRequestProto {
        start_container_request: (0..2)
            .map(|index| StartContainerRequestProto {
                container_launch_context: Some(ContainerLaunchContextProto {
                    command: vec![format!("worker {index}")],
                    ..Default::default()
                }),
                container_token: Some(TokenProto {
                    identifier: vec![index],
                    ..launch_token()
                }),
            })
            .collect(),
    };
    let server = async {
        let mut nm = Peer::simple(listener, NM).await;
        let (h, req) = nm
            .call::<StartContainersRequestProto>("startContainers")
            .await;
        assert_eq!(req, starts);
        nm.reply(
            h.call_id,
            &StartContainersResponseProto {
                services_meta_data: vec![StringBytesMapProto {
                    key: Some("shuffle".into()),
                    value: Some(vec![255, 0]),
                }],
                succeeded_requests: vec![ids[0].clone()],
                failed_requests: vec![failure.clone()],
            },
        )
        .await;
        let (h, req) = nm
            .call::<GetContainerStatusesRequestProto>("getContainerStatuses")
            .await;
        assert_eq!(req.container_id, ids);
        nm.reply(
            h.call_id,
            &GetContainerStatusesResponseProto {
                status: vec![ContainerStatusProto {
                    container_id: Some(ids[0].clone()),
                    state: Some(ContainerStateProto::Running),
                    ..Default::default()
                }],
                failed_requests: vec![failure.clone()],
            },
        )
        .await;
        for (index, requested) in [&ids[..], &ids[1..], &ids[..1]].into_iter().enumerate() {
            let (h, req) = nm
                .call::<StopContainersRequestProto>("stopContainers")
                .await;
            assert_eq!(req.container_id, requested);
            nm.reply(
                h.call_id,
                &StopContainersResponseProto {
                    succeeded_requests: if index == 1 {
                        vec![]
                    } else {
                        vec![ids[0].clone()]
                    },
                    failed_requests: if index == 2 {
                        vec![]
                    } else {
                        vec![failure.clone()]
                    },
                },
            )
            .await;
        }
        nm.eof().await;
    };
    let client = async {
        let nm = NativeYarnNodeManagerClient::new(identity());
        let node = addr.to_string();
        let started = nm.start_containers(&node, &starts).await?;
        assert_eq!(started.succeeded_requests, ids[..1]);
        assert_eq!(
            started.failed_requests.as_slice(),
            std::slice::from_ref(&failure)
        );
        assert_eq!(started.services_meta_data[0].value, Some(vec![255, 0]));
        let statuses = nm
            .get_container_statuses(
                &node,
                &GetContainerStatusesRequestProto {
                    container_id: ids.clone(),
                },
            )
            .await?;
        assert_eq!(statuses.status[0].container_id.as_ref(), Some(&ids[0]));
        assert_eq!(statuses.status[0].state, Some(ContainerStateProto::Running));
        assert_eq!(statuses.failed_requests, started.failed_requests);
        let stopped = nm
            .stop_containers(
                &node,
                &StopContainersRequestProto {
                    container_id: ids.clone(),
                },
            )
            .await?;
        assert_eq!(stopped.succeeded_requests, started.succeeded_requests);
        assert_eq!(stopped.failed_requests, started.failed_requests);
        let err = nm.stop_container(bad, &node).await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Rpc);
        assert!(err
            .message
            .contains("InvalidContainerException: unknown allocation"));
        nm.stop_container(good, &node).await?;
        nm.shutdown().await;
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn concurrent_clones_route_reversed_responses_by_call_id() -> Result<()> {
    let (listener, addr) = listen().await;
    let server = async {
        let mut peer = Peer::simple(listener, AMRM).await;
        let mut pending = Vec::new();
        for expected in 0..16 {
            let (h, req) = peer.call::<AllocateRequestProto>("allocate").await;
            assert_eq!(h.call_id, expected);
            assert_eq!(h.retry_count, req.response_id);
            pending.push((h.call_id, req.response_id.unwrap()));
        }
        for (id, value) in pending.into_iter().rev() {
            peer.reply(
                id,
                &AllocateResponseProto {
                    response_id: Some(value + 1),
                    ..Default::default()
                },
            )
            .await;
        }
        peer.eof().await;
    };
    let client = async {
        let rpc = HrpcClient::connect(addr, AMRM, identity()).await?;
        let mut calls = JoinSet::new();
        for value in 10..26 {
            let rpc = rpc.clone();
            calls.spawn(async move {
                let req = AllocateRequestProto {
                    response_id: Some(value),
                    ..Default::default()
                };
                let reply: AllocateResponseProto = rpc
                    .call_with_retry_count("allocate", &req, value)
                    .await
                    .unwrap();
                assert_eq!(reply.response_id, Some(value + 1));
            });
        }
        while let Some(result) = calls.join_next().await {
            result.unwrap();
        }
        assert!(!rpc.is_closed());
        let clone = rpc.clone();
        rpc.shutdown().await;
        assert!(clone.is_closed());
        assert_eq!(
            clone
                .call::<AllocateResponseProto>("allocate", &AllocateRequestProto::default())
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Cancelled
        );
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn rpc_error_is_local_but_fatal_version_mismatch_fails_every_waiter() -> Result<()> {
    let (listener, addr) = listen().await;
    let server = async {
        let mut peer = Peer::simple(listener, AMRM).await;
        let (h, _) = peer.call::<AllocateRequestProto>("allocate").await;
        peer.exception(
            h.call_id,
            RpcStatusProto::Error,
            RpcErrorCodeProto::ErrorRpcVersionMismatch,
        )
        .await;
        let (h, _) = peer.call::<AllocateRequestProto>("allocate").await;
        peer.reply(
            h.call_id,
            &AllocateResponseProto {
                response_id: Some(9),
                ..Default::default()
            },
        )
        .await;
        for _ in 0..2 {
            peer.call::<AllocateRequestProto>("allocate").await;
        }
        peer.exception(
            -1,
            RpcStatusProto::Fatal,
            RpcErrorCodeProto::FatalVersionMismatch,
        )
        .await;
        peer.eof().await;
    };
    let client = async {
        let rpc = HrpcClient::connect(addr, AMRM, identity()).await?;
        let request = AllocateRequestProto::default();
        let call = || rpc.call::<AllocateResponseProto>("allocate", &request);
        let err = call().await.unwrap_err();
        assert_eq!(err.code(), ErrorCode::Rpc);
        assert!(err.message.contains("ErrorRpcVersionMismatch"));
        assert!(!rpc.is_closed());
        assert_eq!(call().await?.response_id, Some(9));
        let (a, b) = tokio::join!(call(), call());
        assert!(rpc.is_closed());
        for err in [a.unwrap_err(), b.unwrap_err(), call().await.unwrap_err()] {
            assert_eq!(err.code(), ErrorCode::Rpc);
            assert!(err.message.contains("FATAL (FatalVersionMismatch)"));
            assert!(err
                .message
                .contains("RemoteException: peer rejected request"));
        }
        Ok(())
    };
    exchange(server, client).await.1
}

#[tokio::test]
async fn invalid_reply_framing_and_eof_close_the_connection() -> Result<()> {
    let header = RpcResponseHeaderProto::default();
    for (bytes, code, reason) in [
        (vec![0; 4], ErrorCode::Serialization, "response length"),
        (
            (64_u32 * 1024 * 1024 + 1).to_be_bytes().to_vec(),
            ErrorCode::Serialization,
            "response length",
        ),
        (
            frame(
                RpcResponseHeaderProto {
                    client_id: Some(vec![1]),
                    ..header.clone()
                },
                &[],
            ),
            ErrorCode::Serialization,
            "client ID",
        ),
        (
            frame(
                RpcResponseHeaderProto {
                    call_id: 99,
                    ..header.clone()
                },
                &[],
            ),
            ErrorCode::Serialization,
            "call ID",
        ),
        (frame(header, &[0, 1]), ErrorCode::Serialization, "trailing"),
        (vec![0, 0, 0, 4, 1], ErrorCode::Network, "Hadoop IPC"),
        (vec![], ErrorCode::Network, "Hadoop IPC"),
    ] {
        let (listener, addr) = listen().await;
        let server = async {
            let mut peer = Peer::simple(listener, AMRM).await;
            peer.call::<AllocateRequestProto>("allocate").await;
            peer.raw(&bytes).await;
        };
        let client = async {
            let rpc = HrpcClient::connect(addr, AMRM, identity()).await.unwrap();
            let err = rpc
                .call::<AllocateResponseProto>("allocate", &AllocateRequestProto::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), code, "{err}");
            assert!(
                err.message.contains(reason) && !err.message.contains("timeout"),
                "{err}"
            );
            assert!(rpc.is_closed());
        };
        exchange(server, client).await;
    }
    Ok(())
}
