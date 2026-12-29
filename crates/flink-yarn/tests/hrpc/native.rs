use super::server::{identity, listen, Peer};
use flink_yarn::ipc::*;
use flink_yarn::{
    AMRMClient, ApplicationId, ContainerExitStatus, ContainerId, ContainerLaunchContext,
    ContainerLaunchContextBuilder, ContainerRequest, DefaultYarnResourceManagerClientFactory,
    DelegationTokens, HadoopCredentials, LocalResource, NativeYarnAmrmClient,
    NativeYarnNodeManagerClient, ResourceSpec, ResourceType, Visibility, YarnApplicationState,
    YarnClientTransportConfig, YarnIpcConfig, YarnNodeManagerClient, YarnTransportMode,
};
use rh_common_error::{ErrorCode, Result};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
};

const AMRM: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
const NM: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";
const APP: ApplicationId = ApplicationId::new(123, 7);
const TRACKING: &str = "https://am:8081";
const WORKER: ContainerId = ContainerId {
    application_id: APP,
    attempt: 2,
    sequence: (3 << 40) + 9,
};

fn config(scheduler_address: String) -> YarnIpcConfig {
    YarnIpcConfig {
        scheduler_address,
        am_host: "am".into(),
        am_rpc_port: 6123,
        rpc: identity(),
    }
}

fn worker_id() -> ContainerIdProto {
    ContainerIdProto {
        app_id: None,
        app_attempt_id: Some(ApplicationAttemptIdProto {
            application_id: Some(ApplicationIdProto {
                id: Some(7),
                cluster_timestamp: Some(123),
            }),
            attempt_id: Some(2),
        }),
        id: Some((3 << 40) + 9),
    }
}

fn demand(id: u64) -> ContainerRequest {
    ContainerRequest {
        request_id: id,
        resource: ResourceSpec::new(2048, 2),
        node_label: Some("gpu".into()),
    }
}

fn token() -> TokenProto {
    TokenProto {
        identifier: vec![0, 1, 2, 255],
        password: vec![45, 0, 140],
        kind: "ContainerToken".into(),
        service: "nm".into(),
    }
}

fn credentials() -> HadoopCredentials {
    let mut credentials = HadoopCredentials::new();
    credentials.add_secret_key("shuffle", vec![0, 255, 123]);
    credentials.add_token(
        "hdfs",
        TokenProto {
            kind: "HDFS_DELEGATION_TOKEN".into(),
            service: "ns".into(),
            ..token()
        },
    );
    credentials
}

fn context() -> Result<ContainerLaunchContext> {
    ContainerLaunchContextBuilder::new("./bin/tm")
        .args(["--name", "task 1"])
        .env("FLINK_HOME", "/opt/flink")
        .acls(Some("alice"), Some("ops"))
        .tokens(DelegationTokens(credentials().write_token_storage_v1()?))
        .local_resource(LocalResource {
            resource_key: "bin/tm".into(),
            remote_path: "hdfs://flink@nn:8020/stage/taskmanager".into(),
            timestamp: 12345,
            size: 1 << 35,
            checksum: 10,
            resource_type: ResourceType::File,
            visibility: Visibility::Application,
        })
        .build()
}

async fn register(peer: &mut Peer, id: i32) {
    let req: RegisterApplicationMasterRequestProto =
        peer.call(id, "registerApplicationMaster").await;
    assert_eq!(req.host.as_deref(), Some("am"));
    assert_eq!(req.rpc_port, Some(6123));
    assert_eq!(req.tracking_url.as_deref(), Some(TRACKING));
    peer.reply(
        id,
        &apache::RegisterApplicationMasterResponseProto {
            queue: Some("flink".into()),
            maximum_capability: Some(ResourceProto {
                memory: Some(4096),
                virtual_cores: Some(4),
            }),
            ..Default::default()
        },
    )
    .await;
}

async fn finish(peer: &mut Peer, id: i32) {
    let req: FinishApplicationMasterRequestProto = peer.call(id, "finishApplicationMaster").await;
    assert_eq!(
        req.final_application_status,
        Some(FinalApplicationStatusProto::AppSucceeded)
    );
    assert_eq!(req.tracking_url.as_deref(), Some(TRACKING));
    assert_eq!(req.diagnostics.as_deref(), Some("done"));
    peer.reply(
        id,
        &FinishApplicationMasterResponseProto {
            is_unregistered: Some(true),
        },
    )
    .await;
}

fn allocation(priority: Option<PriorityProto>, port: u16) -> apache::AllocateResponseProto {
    apache::AllocateResponseProto {
        response_id: Some(1),
        allocated_containers: vec![ContainerProto {
            id: Some(worker_id()),
            node_id: Some(NodeIdProto {
                host: Some("127.0.0.1".into()),
                port: Some(port.into()),
            }),
            resource: Some(ResourceProto {
                memory: Some(2048),
                virtual_cores: Some(2),
            }),
            priority,
            container_token: Some(token()),
            ..Default::default()
        }],
        num_cluster_nodes: Some(12),
        ..Default::default()
    }
}

async fn scheduler(listener: TcpListener, nm_port: u16) {
    let mut peer = Peer::accept(listener, AMRM).await;
    register(&mut peer, 0).await;
    let req: apache::AllocateRequestProto = peer.call(1, "allocate").await;
    assert_eq!(req.response_id, Some(0));
    assert_eq!(req.progress, Some(0.0));
    assert!(req.release.is_empty());
    assert_eq!(req.ask.len(), 2);
    let ask = &req.ask[0];
    assert_eq!(ask.resource_name.as_deref(), Some("*"));
    assert_eq!(ask.num_containers, Some(1));
    assert_eq!(
        ask.capability,
        Some(ResourceProto {
            memory: Some(2048),
            virtual_cores: Some(2)
        })
    );
    assert_eq!(ask.node_label_expression.as_deref(), Some("gpu"));
    assert!(ask.priority.is_some());
    assert_ne!(ask.priority, req.ask[1].priority);
    // A recoverable exception must not consume the asks or advance response_id.
    peer.send(1, RpcStatusProto::Error, &[]).await;
    assert_eq!(
        peer.call::<apache::AllocateRequestProto>(2, "allocate")
            .await,
        req
    );
    peer.reply(2, &allocation(ask.priority.clone(), nm_port))
        .await;

    let delta: apache::AllocateRequestProto = peer.call(3, "allocate").await;
    assert_eq!(delta.response_id, Some(1));
    assert_eq!(delta.release, [worker_id()]);
    assert_eq!(delta.ask.len(), 1);
    assert_eq!(delta.ask[0].priority, req.ask[1].priority);
    assert_eq!(delta.ask[0].num_containers, Some(0));
    peer.reply(
        3,
        &apache::AllocateResponseProto {
            response_id: Some(2),
            completed_container_statuses: vec![ContainerStatusProto {
                container_id: Some(worker_id()),
                state: Some(ContainerStateProto::Complete),
                diagnostics: Some("released".into()),
                exit_status: Some(-105),
            }],
            ..Default::default()
        },
    )
    .await;
    finish(&mut peer, 4).await;
    peer.eof().await;
}

async fn node_manager(listener: TcpListener) {
    let mut peer = Peer::accept(listener, NM).await;
    let start: StartContainersRequestProto = peer.call(0, "startContainers").await;
    assert_eq!(start.start_container_request.len(), 1);
    let launch = &start.start_container_request[0];
    assert_eq!(launch.container_token.as_ref(), Some(&token()));
    let ctx = launch.container_launch_context.as_ref().unwrap();
    assert_eq!(ctx.command, ["./bin/tm --name 'task 1'"]);
    assert_eq!(ctx.environment[0].key.as_deref(), Some("FLINK_HOME"));
    assert_eq!(ctx.environment[0].value.as_deref(), Some("/opt/flink"));
    assert_eq!(ctx.application_acls.len(), 2);
    assert_eq!(
        ctx.application_acls[0].access_type,
        Some(ApplicationAccessTypeProto::ModifyApp)
    );
    assert_eq!(ctx.local_resources.len(), 1);
    assert_eq!(ctx.local_resources[0].key.as_deref(), Some("bin/tm"));
    let resource = ctx.local_resources[0].value.as_ref().unwrap();
    assert_eq!(resource.size, Some(1 << 35));
    assert_eq!(resource.timestamp, Some(12345));
    assert_eq!(
        resource.visibility,
        Some(LocalResourceVisibilityProto::Application)
    );
    assert_eq!(resource.resource_type, Some(LocalResourceTypeProto::File));
    assert_eq!(
        resource.resource,
        Some(URLProto {
            scheme: Some("hdfs".into()),
            host: Some("nn".into()),
            port: Some(8020),
            file: Some("/stage/taskmanager".into()),
            user_info: Some("flink".into()),
        })
    );
    let storage = ctx.tokens.as_deref().unwrap();
    assert!(storage.starts_with(b"HDTS\x01"));
    assert_eq!(
        HadoopCredentials::read_token_storage(storage).unwrap(),
        credentials()
    );
    peer.reply(
        0,
        &StartContainersResponseProto {
            succeeded_requests: vec![worker_id()],
            ..Default::default()
        },
    )
    .await;
    let req: GetContainerStatusesRequestProto = peer.call(1, "getContainerStatuses").await;
    assert_eq!(req.container_id, [worker_id()]);
    peer.reply(
        1,
        &GetContainerStatusesResponseProto {
            status: vec![ContainerStatusProto {
                container_id: Some(worker_id()),
                state: Some(ContainerStateProto::Running),
                ..Default::default()
            }],
            ..Default::default()
        },
    )
    .await;
    let req: StopContainersRequestProto = peer.call(2, "stopContainers").await;
    assert_eq!(req.container_id, [worker_id()]);
    peer.reply(
        2,
        &StopContainersResponseProto {
            succeeded_requests: vec![worker_id()],
            ..Default::default()
        },
    )
    .await;
    peer.eof().await;
}

#[tokio::test]
async fn amrm_and_nm_exchange_grants_launch_credentials_statuses_and_completions() -> Result<()> {
    let (rm, scheduler_address) = listen().await;
    let (nm, node) = listen().await;
    let scheduler = tokio::spawn(scheduler(rm, nm.local_addr().unwrap().port()));
    let manager = tokio::spawn(node_manager(nm));
    let client = NativeYarnAmrmClient::connect(config(scheduler_address)).await?;
    let nodes = client.node_manager_client();
    client.register_application_master(APP, TRACKING).await?;
    client.request_container(APP, demand(u64::MAX)).await?;
    client.request_container(APP, demand(2)).await?;
    assert_eq!(
        client.allocate(APP).await.unwrap_err().code(),
        ErrorCode::Rpc
    );
    let grant = client.allocate(APP).await?.allocated_containers.remove(0);
    assert_eq!(grant.id, WORKER);
    assert_eq!(grant.node_id, node);
    assert_eq!(grant.request_id, u64::MAX);
    assert_eq!(grant.node_label.as_deref(), Some("gpu"));
    assert_eq!(grant.resource, ResourceSpec::new(2048, 2));
    let mut foreign = grant.clone();
    foreign.node_id = "wrong-node:123".into();
    assert_eq!(
        nodes
            .start_container(&foreign, context()?)
            .await
            .unwrap_err()
            .code(),
        ErrorCode::State
    );
    nodes.start_container(&grant, context()?).await?;
    let query = GetContainerStatusesRequestProto {
        container_id: vec![grant.id.try_into()?],
    };
    let report = nodes.get_container_statuses(&node, &query).await?;
    assert_eq!(report.status[0].state, Some(ContainerStateProto::Running));
    assert_eq!(
        ContainerId::try_from(report.status[0].container_id.as_ref().unwrap())?,
        WORKER
    );
    nodes.stop_container(WORKER, &node).await?;
    client.cancel_container_request(APP, 2).await?;
    client.release_container(WORKER).await?;
    let completed = client.allocate(APP).await?.completed_containers;
    assert_eq!(completed[0].container_id, WORKER);
    assert_eq!(completed[0].exit_status, ContainerExitStatus::Released);
    assert_eq!(completed[0].diagnostics, "released");
    client
        .unregister_application_master(APP, YarnApplicationState::Finished, "done")
        .await?;
    client.shutdown().await;
    scheduler.await.unwrap();
    manager.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn node_failure_in_a_successful_rpc_is_not_a_successful_container_operation() -> Result<()> {
    let (listener, node) = listen().await;
    let task = tokio::spawn(async move {
        let mut peer = Peer::accept(listener, NM).await;
        peer.call::<StopContainersRequestProto>(0, "stopContainers")
            .await;
        let failure = ContainerExceptionMapProto {
            container_id: Some(worker_id()),
            exception: Some(SerializedExceptionProto {
                class_name: Some("java.io.IOException".into()),
                message: Some("no such container".into()),
                ..Default::default()
            }),
        };
        peer.reply(
            0,
            &StopContainersResponseProto {
                failed_requests: vec![failure],
                ..Default::default()
            },
        )
        .await;
    });
    let error = NativeYarnNodeManagerClient::new(identity())
        .stop_container(WORKER, &node)
        .await
        .unwrap_err();
    assert_eq!(error.code(), ErrorCode::Rpc);
    assert!(error.message.contains("java.io.IOException"));
    assert!(error.message.contains("no such container"));
    task.await.unwrap();
    Ok(())
}

async fn gateway(listener: TcpListener) {
    for path in [
        "/ws/v1/cluster/apps/application_123_0007/amrm/register",
        "/ws/v1/node/containers/container_e03_123_0007_02_000009/stop",
    ] {
        let (stream, _) = listener.accept().await.unwrap();
        let mut stream = BufReader::new(stream);
        let mut headers = String::new();
        while !headers.ends_with("\r\n\r\n") {
            assert_ne!(stream.read_line(&mut headers).await.unwrap(), 0);
        }
        assert!(headers.starts_with(&format!("POST {path} HTTP/1.1\r\n")));
        let size = headers
            .lines()
            .find_map(|s| s.strip_prefix("Content-Length: "))
            .unwrap();
        let mut body = vec![0; size.parse().unwrap()];
        stream.read_exact(&mut body).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        if path.ends_with("register") {
            assert_eq!(body["trackingUrl"], TRACKING);
        } else {
            assert_eq!(body["containerId"], "container_e03_123_0007_02_000009");
        }
        stream
            .write_all(b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn factory_switches_both_driver_protocols_and_keeps_json_as_the_default() -> Result<()> {
    let (http, gateway_address) = listen().await;
    let gateway = tokio::spawn(gateway(http));
    let factory = DefaultYarnResourceManagerClientFactory::new(YarnClientTransportConfig {
        rm_endpoints: vec![format!("http://{gateway_address}")],
        max_retries: 0,
        ..Default::default()
    })?;
    assert_eq!(YarnTransportMode::default(), YarnTransportMode::HttpJson);
    let (am, nodes) = factory
        .create_driver_clients(YarnTransportMode::default())
        .await?;
    am.register_application_master(APP, TRACKING).await?;
    nodes.stop_container(WORKER, &gateway_address).await?;
    gateway.await.unwrap();

    let (nm, node) = listen().await;
    let port = nm.local_addr().unwrap().port();
    let manager = tokio::spawn(async move {
        let mut peer = Peer::accept(nm, NM).await;
        let launch: StartContainersRequestProto = peer.call(0, "startContainers").await;
        let request = &launch.start_container_request[0];
        assert_eq!(request.container_token, Some(token()));
        let tokens = request
            .container_launch_context
            .as_ref()
            .unwrap()
            .tokens
            .as_deref()
            .unwrap();
        assert!(tokens.starts_with(b"HDTS\x00"));
        assert_eq!(
            HadoopCredentials::read_token_storage(tokens).unwrap(),
            credentials()
        );
        peer.reply(
            0,
            &StartContainersResponseProto {
                succeeded_requests: vec![worker_id()],
                ..Default::default()
            },
        )
        .await;
        peer.eof().await;
    });
    let (rm, address) = listen().await;
    let scheduler = tokio::spawn(async move {
        let mut peer = Peer::accept(rm, AMRM).await;
        register(&mut peer, 0).await;
        let req: apache::AllocateRequestProto = peer.call(1, "allocate").await;
        peer.reply(1, &allocation(req.ask[0].priority.clone(), port))
            .await;
        finish(&mut peer, 2).await;
    });
    let (am, nodes) = factory
        .create_driver_clients(YarnTransportMode::HadoopIpc(config(address)))
        .await?;
    am.register_application_master(APP, TRACKING).await?;
    am.request_container(APP, demand(42)).await?;
    let worker = am.allocate(APP).await?.allocated_containers.remove(0);
    assert_eq!(worker.node_id, node);
    let mut ctx = context()?;
    ctx.tokens = DelegationTokens::try_from(&credentials())?;
    nodes.start_container(&worker, ctx).await?;
    am.unregister_application_master(APP, YarnApplicationState::Finished, "done")
        .await?;
    scheduler.await.unwrap();
    manager.await.unwrap();
    Ok(())
}
