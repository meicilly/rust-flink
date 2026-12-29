//! End-to-end TCP tests. The peer parses v9 requests, verifies the initiator
//! proof and constructs response frames independently of HrpcClient.
use super::{digest::directives, layer::DigestContext, md5::md5};
use crate::{
    ipc::*, ApplicationId, ContainerLaunchContextBuilder, ContainerRequest,
    DefaultYarnResourceManagerClientFactory, DelegationTokens, HadoopCredentials, ResourceSpec,
    YarnApplicationState, YarnClientTransportConfig, YarnIpcConfig,
};
use flink_filesystems::crypto::{base64, hex};
use rh_common_error::{ErrorCode, Result};
use std::{sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    time::timeout,
};

const AM: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
const NM: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";
const APP: ApplicationId = ApplicationId::new(123, 7);
const KEY: [u8; 16] = [0x3b; 16];
const TIMEOUT: Duration = Duration::from_secs(5);

fn identity() -> HrpcConfig {
    HrpcConfig {
        real_user: Some("proxy".into()),
        io_timeout: TIMEOUT,
        ..HrpcConfig::simple("alice")
    }
}

fn token(alias: &str) -> TokenProto {
    TokenProto {
        identifier: [alias.as_bytes(), &[0, 255]].concat(),
        password: [b"secret" as &[u8], alias.as_bytes(), &[128]].concat(),
        kind: format!("{alias}Token"),
        service: alias.into(),
    }
}

fn hdts() -> Vec<u8> {
    let mut c = HadoopCredentials::new();
    for alias in ["AMRM", "NM"] {
        c.add_token(alias, token(alias));
    }
    c.write_token_storage_v0().unwrap()
}

fn kerberos(service: &str, qop: SaslQop) -> HrpcAuthConfig {
    HrpcAuthConfig::kerberos(
        KerberosConfig {
            principal: "alice@EXAMPLE.ORG".into(),
            realm: "EXAMPLE.ORG".into(),
            service_principal: format!("{service}/localhost@EXAMPLE.ORG"),
            credential: KerberosCredential::Ticket(b"initial-gss-token".to_vec()),
            provider: Arc::new(TokenGssapiProvider::new(b"acceptor-token".to_vec(), KEY)),
        },
        qop,
    )
}

fn take<M: ProtoMessage>(bytes: &mut &[u8]) -> M {
    let (msg, n) = M::decode_delimited(bytes).unwrap();
    *bytes = &bytes[n..];
    msg
}

fn response(id: i32, message: &impl ProtoMessage) -> Vec<u8> {
    let mut buf = vec![0; 4];
    RpcResponseHeaderProto {
        call_id: id as u32,
        status: RpcStatusProto::Success,
        ..Default::default()
    }
    .encode_delimited(&mut buf);
    message.encode_delimited(&mut buf);
    let len = (buf.len() - 4) as u32;
    buf[..4].copy_from_slice(&len.to_be_bytes());
    buf
}

struct Peer {
    socket: TcpStream,
    qop: SaslQop,
    records: Option<DigestContext>,
    client_id: Vec<u8>,
    protocol: &'static str,
}

impl Peer {
    async fn accept(listener: TcpListener, protocol: &'static str, qop: SaslQop) -> Self {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut preamble = [0; 7];
        socket.read_exact(&mut preamble).await.unwrap();
        assert_eq!(&preamble, b"hrpc\x09\x00\xdf");
        let mut peer = Self {
            socket,
            qop,
            records: None,
            client_id: Vec::new(),
            protocol,
        };
        let msg = peer.control(SaslState::Negotiate).await;
        assert!(msg.auths.is_empty() && msg.token.is_none());
        peer
    }

    async fn packet(&mut self) -> Vec<u8> {
        let size = self.socket.read_u32().await.unwrap() as usize;
        assert!((1..=1024 * 1024).contains(&size));
        let mut packet = vec![0; size];
        self.socket.read_exact(&mut packet).await.unwrap();
        packet
    }

    async fn control(&mut self, state: SaslState) -> RpcSaslProto {
        let packet = self.packet().await;
        let mut buf = packet.as_slice();
        let header: RpcRequestHeaderProto = take(&mut buf);
        assert_eq!(header.call_id, -33);
        assert!(header.client_id.is_empty());
        assert_eq!(header.rpc_kind, Some(RpcKindProto::RpcProtocolBuffer));
        assert_eq!(header.rpc_op, Some(OperationProto::RpcFinalPacket));
        assert_eq!(header.retry_count(), -1);
        let message: RpcSaslProto = take(&mut buf);
        assert!(buf.is_empty());
        assert_eq!(message.version(), 0);
        assert_eq!(message.state, state);
        message
    }

    async fn send(&mut self, state: SaslState, token: Option<Vec<u8>>) {
        let packet = response(
            -33,
            &RpcSaslProto {
                state,
                token,
                ..Default::default()
            },
        );
        self.socket.write_all(&packet).await.unwrap();
    }

    async fn initiate(&mut self, mut auth: SaslAuth) -> Vec<u8> {
        let offer = RpcSaslProto {
            state: SaslState::Negotiate,
            auths: vec![
                SaslAuth {
                    method: "SIMPLE".into(),
                    ..Default::default()
                },
                auth.clone(),
            ],
            ..Default::default()
        };
        self.socket.write_all(&response(-33, &offer)).await.unwrap();
        let msg = self.control(SaslState::Initiate).await;
        auth.challenge = None;
        assert_eq!(msg.auths, [auth]);
        msg.token.unwrap()
    }

    async fn challenge(&mut self, bytes: Vec<u8>) -> Vec<u8> {
        self.send(SaslState::Challenge, Some(bytes)).await;
        let reply = self.control(SaslState::Response).await;
        assert!(reply.auths.is_empty());
        reply.token.unwrap()
    }

    async fn digest(&mut self, alias: &str, initial: bool, fault: Option<Fault>) {
        let challenge = br#"realm="default",nonce="tcp-nonce",qop="auth,auth-int,auth-conf",cipher="3des,rc4",maxbuf=80,charset=utf-8,algorithm=md5-sess"#.to_vec();
        let mut proof = self
            .initiate(SaslAuth {
                method: "TOKEN".into(),
                mechanism: "DIGEST-MD5".into(),
                protocol: Some(String::new()),
                server_id: Some("default".into()),
                challenge: initial.then(|| challenge.clone()),
            })
            .await;
        if !initial {
            assert!(proof.is_empty());
            proof = self.challenge(challenge).await;
        }
        let fields = directives(&proof).unwrap();
        let t = token(alias);
        let name = base64(&t.identifier);
        let password = base64(&t.password);
        assert_eq!(fields["username"], name);
        assert_eq!(fields["realm"], "default");
        assert_eq!(fields["nonce"], "tcp-nonce");
        assert_eq!(fields["nc"], "00000001");
        assert_eq!(fields["digest-uri"], "/default");
        assert_eq!(fields["qop"], self.qop.as_str());
        assert_eq!(
            fields.get("cipher").map(String::as_str),
            (self.qop == SaslQop::AuthConf).then_some("rc4")
        );
        assert!(!proof
            .windows(password.len())
            .any(|s| s == password.as_bytes()));
        let cnonce = &fields["cnonce"];
        assert!(!cnonce.is_empty());
        let hash = |input: &str| md5(&[input.as_bytes()]);
        let secret = hash(&format!("{name}:default:{password}"));
        let key = md5(&[&secret, format!(":tcp-nonce:{cnonce}").as_bytes()]);
        let qop = self.qop.as_str();
        let compute = |method: &str| {
            let entity = if qop == "auth" {
                ""
            } else {
                ":00000000000000000000000000000000"
            };
            let a2 = hex(&hash(&format!("{method}:/default{entity}")));
            hex(&hash(&format!(
                "{}:tcp-nonce:00000001:{cnonce}:{qop}:{a2}",
                hex(&key)
            )))
        };
        if fault == Some(Fault::Password) {
            assert_ne!(fields["response"], compute("AUTHENTICATE"));
            let mut frame = Vec::new();
            RpcResponseHeaderProto {
                call_id: (-33i32) as u32,
                status: RpcStatusProto::Fatal,
                error_detail: Some(RpcErrorCodeProto::FatalUnauthorized),
                ..Default::default()
            }
            .encode_delimited(&mut frame);
            self.socket.write_u32(frame.len() as u32).await.unwrap();
            self.socket.write_all(&frame).await.unwrap();
            return;
        }
        assert_eq!(fields["response"], compute("AUTHENTICATE"));
        let proof = format!("rspauth={}", compute("")).into_bytes();
        let final_token = match fault {
            Some(Fault::BadProof) => Some(b"rspauth=00000000000000000000000000000000".to_vec()),
            Some(Fault::NoProof) => None,
            _ if initial => Some(proof),
            _ => {
                assert!(self.challenge(proof).await.is_empty());
                None
            }
        };
        self.send(SaslState::Success, final_token).await;
        self.records = Some(DigestContext::new(key, false));
    }

    async fn gssapi(&mut self, service: &str) {
        let initial = self
            .initiate(SaslAuth {
                method: "KERBEROS".into(),
                mechanism: "GSSAPI".into(),
                protocol: Some(service.into()),
                server_id: Some("localhost".into()),
                challenge: None,
            })
            .await;
        assert_eq!(initial, b"initial-gss-token");
        assert!(self.challenge(b"acceptor-token".to_vec()).await.is_empty());
        let mut records = DigestContext::new(KEY, false);
        let choice = self
            .challenge(records.wrap(&[7, 0, 0, 80], false).unwrap())
            .await;
        let expected = match self.qop {
            SaslQop::Auth => [1, 0, 0, 0],
            SaslQop::AuthInt => [2, 1, 0, 0],
            SaslQop::AuthConf => [4, 1, 0, 0],
        };
        assert_eq!(records.unwrap(&choice, false).unwrap(), expected);
        self.send(SaslState::Success, None).await;
        self.records = Some(records);
    }

    async fn read_ipc(&mut self) -> Vec<u8> {
        if self.qop == SaslQop::Auth {
            return self.packet().await;
        }
        let mut plain = Vec::new();
        loop {
            let message = self.control(SaslState::Wrap).await;
            assert!(message.auths.is_empty());
            let token = message.token.unwrap();
            assert!(token.len() <= 80);
            let data = self
                .records
                .as_mut()
                .unwrap()
                .unwrap(&token, self.qop == SaslQop::AuthConf)
                .unwrap();
            if self.qop == SaslQop::AuthInt {
                assert!(token.starts_with(&data));
            } else {
                assert!(!token.starts_with(&data));
            }
            plain.extend_from_slice(&data);
            if let Some(len) = plain.first_chunk() {
                let size = u32::from_be_bytes(*len) as usize;
                if plain.len() >= size + 4 {
                    assert_eq!(size + 4, plain.len());
                    return plain.split_off(4);
                }
            }
        }
    }

    async fn context(&mut self, kerb: bool) {
        let packet = self.read_ipc().await;
        let mut buf = packet.as_slice();
        let header: RpcRequestHeaderProto = take(&mut buf);
        assert_eq!(header.call_id, -3);
        assert_eq!(header.retry_count(), -1);
        assert_eq!(header.client_id.len(), 16);
        self.client_id = header.client_id;
        let context: IpcConnectionContextProto = take(&mut buf);
        assert_eq!(context.protocol.as_deref(), Some(self.protocol));
        let info = context.user_info.unwrap();
        assert_eq!(info.real_user, None);
        assert_eq!(info.effective_user.as_deref(), kerb.then_some("alice"));
        assert!(buf.is_empty());
    }

    async fn call<M: ProtoMessage>(&mut self, id: i32, method: &str) -> M {
        let packet = self.read_ipc().await;
        let mut buf = packet.as_slice();
        let header: RpcRequestHeaderProto = take(&mut buf);
        assert_eq!(header.call_id, id);
        assert_eq!(header.client_id, self.client_id);
        let rpc: RequestHeaderProto = take(&mut buf);
        assert_eq!(rpc.method_name, method);
        assert_eq!(rpc.declaring_class_protocol_name, self.protocol);
        assert_eq!(rpc.client_protocol_version, 1);
        let body = take(&mut buf);
        assert!(buf.is_empty());
        body
    }

    fn protect(&mut self, bytes: &[u8]) -> Vec<u8> {
        self.records
            .as_mut()
            .unwrap()
            .wrap(bytes, self.qop == SaslQop::AuthConf)
            .unwrap()
    }

    async fn reply(&mut self, id: i32, message: &impl ProtoMessage) {
        let packet = response(id, message);
        if self.qop == SaslQop::Auth {
            self.socket.write_all(&packet).await.unwrap();
        } else {
            // Split the length prefix itself across WRAP tokens.
            for part in [&packet[..2], &packet[2..]] {
                let token = self.protect(part);
                self.send(SaslState::Wrap, Some(token)).await;
            }
        }
    }

    async fn eof(&mut self) {
        assert_eq!(
            timeout(TIMEOUT, self.socket.read(&mut [0]))
                .await
                .unwrap()
                .unwrap(),
            0
        );
    }
}

fn worker() -> ContainerIdProto {
    crate::ContainerId {
        application_id: APP,
        attempt: 1,
        sequence: 42,
    }
    .try_into()
    .unwrap()
}

async fn serve(listener: TcpListener, node_port: Option<u16>, qop: SaslQop, kerb: bool) {
    let (protocol, alias) = if node_port.is_some() {
        (AM, "AMRM")
    } else {
        (NM, "NM")
    };
    let mut peer = Peer::accept(listener, protocol, qop).await;
    if kerb {
        peer.gssapi(alias).await;
    } else {
        peer.digest(alias, node_port.is_some(), None).await;
    }
    peer.context(kerb).await;
    if let Some(port) = node_port {
        let registration: RegisterApplicationMasterRequestProto =
            peer.call(0, "registerApplicationMaster").await;
        assert_eq!(registration.host.as_deref(), Some("am"));
        peer.reply(
            0,
            &apache::RegisterApplicationMasterResponseProto::default(),
        )
        .await;
        let request: apache::AllocateRequestProto = peer.call(1, "allocate").await;
        assert_eq!(request.ask.len(), 1);
        assert_eq!(request.ask[0].num_containers, Some(1));
        let node = NodeIdProto {
            host: Some("127.0.0.1".into()),
            port: Some(port.into()),
        };
        peer.reply(
            1,
            &apache::AllocateResponseProto {
                response_id: Some(1),
                allocated_containers: vec![ContainerProto {
                    id: Some(worker()),
                    node_id: Some(node.clone()),
                    priority: request.ask[0].priority.clone(),
                    resource: request.ask[0].capability.clone(),
                    container_token: Some(token("container")),
                    ..Default::default()
                }],
                nm_tokens: vec![apache::NMTokenProto {
                    node_id: Some(node),
                    token: Some(token("NM")),
                }],
                ..Default::default()
            },
        )
        .await;
        let finish: FinishApplicationMasterRequestProto =
            peer.call(2, "finishApplicationMaster").await;
        assert_eq!(
            finish.final_application_status,
            Some(FinalApplicationStatusProto::AppSucceeded)
        );
        peer.reply(
            2,
            &FinishApplicationMasterResponseProto {
                is_unregistered: Some(true),
            },
        )
        .await;
    } else {
        let start: StartContainersRequestProto = peer.call(0, "startContainers").await;
        let launch = &start.start_container_request[0];
        assert_eq!(launch.container_token.as_ref(), Some(&token("container")));
        let context = launch.container_launch_context.as_ref().unwrap();
        assert_eq!(context.tokens.as_ref(), Some(&hdts()));
        assert_eq!(context.command, ["worker"]);
        peer.reply(
            0,
            &StartContainersResponseProto {
                succeeded_requests: vec![worker()],
                ..Default::default()
            },
        )
        .await;
        let stop: StopContainersRequestProto = peer.call(1, "stopContainers").await;
        assert_eq!(stop.container_id, [worker()]);
        peer.reply(
            1,
            &StopContainersResponseProto {
                succeeded_requests: vec![worker()],
                ..Default::default()
            },
        )
        .await;
    }
    peer.eof().await;
}

async fn driver_pair(qop: SaslQop, kerb: bool, node_from_rm: bool) -> Result<()> {
    let scheduler = TcpListener::bind("127.0.0.1:0").await?;
    let node = TcpListener::bind("127.0.0.1:0").await?;
    let config = YarnIpcConfig {
        scheduler_address: scheduler.local_addr()?.to_string(),
        am_host: "am".into(),
        am_rpc_port: 6123,
        rpc: identity(),
    };
    let port = node.local_addr()?.port();
    let rm_server = tokio::spawn(serve(scheduler, Some(port), qop, kerb));
    let nm_server = tokio::spawn(serve(node, None, qop, kerb));
    let credentials = HadoopCredentials::read_token_storage(&hdts())?;
    let auth = |alias| {
        let policy = if kerb {
            kerberos(alias, qop)
        } else {
            HrpcAuthConfig::from_credentials(&credentials, alias, qop).unwrap()
        };
        policy.with_simple_fallback(true)
    };
    let factory =
        DefaultYarnResourceManagerClientFactory::new(YarnClientTransportConfig::default())?;
    let node_auth = if node_from_rm {
        HrpcAuthConfig::default()
    } else {
        auth("NM")
    };
    let (am, nodes) = factory
        .create_native_driver_clients(config, auth("AMRM"), node_auth)
        .await?;
    am.register_application_master(APP, "https://am:8081")
        .await?;
    am.request_container(
        APP,
        ContainerRequest {
            request_id: 99,
            resource: ResourceSpec::new(1024, 1),
            node_label: None,
        },
    )
    .await?;
    let grant = am.allocate(APP).await?.allocated_containers.remove(0);
    assert_eq!(grant.request_id, 99);
    let launch = ContainerLaunchContextBuilder::new("worker")
        .tokens(DelegationTokens(hdts()))
        .build()?;
    nodes.start_container(&grant, launch).await?;
    nodes.stop_container(grant.id, &grant.node_id).await?;
    am.unregister_application_master(APP, YarnApplicationState::Finished, "done")
        .await?;
    drop((am, nodes));
    rm_server.await.unwrap();
    nm_server.await.unwrap();
    Ok(())
}

#[tokio::test]
async fn scheduler_supplies_nm_login_separately_from_container_launch_token() -> Result<()> {
    timeout(TIMEOUT, driver_pair(SaslQop::Auth, false, true))
        .await
        .unwrap()
}

#[tokio::test]
async fn hdts_token_amrm_and_nm_all_qops() -> Result<()> {
    for qop in [SaslQop::Auth, SaslQop::AuthInt, SaslQop::AuthConf] {
        timeout(TIMEOUT, driver_pair(qop, false, false))
            .await
            .unwrap()?;
    }
    Ok(())
}

#[tokio::test]
async fn kerberos_multi_round_amrm_and_nm_security_layers() -> Result<()> {
    for qop in [SaslQop::AuthInt, SaslQop::AuthConf] {
        timeout(TIMEOUT, driver_pair(qop, true, false))
            .await
            .unwrap()?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Fault {
    Password,
    BadProof,
    NoProof,
}

#[tokio::test]
async fn authentication_errors_prevent_connection_context() -> Result<()> {
    for fault in [Fault::Password, Fault::BadProof, Fault::NoProof] {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let server = tokio::spawn(async move {
            let mut peer = Peer::accept(listener, AM, SaslQop::Auth).await;
            peer.digest("AMRM", true, Some(fault)).await;
            peer.eof().await;
        });
        let mut t = token("AMRM");
        if fault == Fault::Password {
            t.password.push(1);
        }
        let auth = HrpcAuthConfig::token(t, SaslQop::Auth).with_simple_fallback(true);
        let e = HrpcClient::connect_with_config(address, AM, identity().with_auth(auth))
            .await
            .err()
            .expect("authentication must fail");
        assert_eq!(e.code(), ErrorCode::Rpc);
        assert!(e.message.contains(if fault == Fault::Password {
            "FatalUnauthorized"
        } else {
            "rspauth"
        }));
        server.await.unwrap();
    }
    Ok(())
}

#[tokio::test]
async fn tampered_or_plaintext_replies_close_the_protected_connection() -> Result<()> {
    for qop in [SaslQop::AuthInt, SaslQop::AuthConf] {
        for tamper in [true, false] {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let address = listener.local_addr()?;
            let server = tokio::spawn(async move {
                let mut peer = Peer::accept(listener, AM, qop).await;
                peer.digest("AMRM", true, None).await;
                peer.context(false).await;
                let msg: NodeIdProto = peer.call(0, "echo").await;
                let packet = response(0, &msg);
                if tamper {
                    let mut token = peer.protect(&packet);
                    token[4] ^= 1;
                    peer.send(SaslState::Wrap, Some(token)).await;
                } else {
                    peer.socket.write_all(&packet).await.unwrap();
                }
                peer.eof().await;
            });
            let auth = HrpcAuthConfig::token(token("AMRM"), qop);
            let client =
                HrpcClient::connect_with_config(address, AM, identity().with_auth(auth)).await?;
            assert_eq!(client.negotiated_qop(), Some(qop));
            let error = client
                .call::<NodeIdProto>("echo", &NodeIdProto::default())
                .await
                .unwrap_err();
            assert_eq!(
                error.code(),
                if tamper {
                    ErrorCode::Rpc
                } else {
                    ErrorCode::Serialization
                }
            );
            assert!(client.is_closed());
            server.await.unwrap();
        }
    }
    Ok(())
}

#[tokio::test]
async fn protected_concurrent_calls_accept_coalesced_out_of_order_replies() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let server = tokio::spawn(async move {
        let mut peer = Peer::accept(listener, AM, SaslQop::AuthConf).await;
        peer.digest("AMRM", true, None).await;
        peer.context(false).await;
        let a: NodeIdProto = peer.call(0, "echo").await;
        let b: NodeIdProto = peer.call(1, "echo").await;
        let bytes = [response(1, &b), response(0, &a)].concat();
        let token = peer.protect(&bytes);
        peer.send(SaslState::Wrap, Some(token)).await;
        peer.eof().await;
    });
    let auth = HrpcAuthConfig::token(token("AMRM"), SaslQop::AuthConf)
        .with_qops([SaslQop::AuthConf, SaslQop::AuthInt]);
    let client = HrpcClient::connect_with_config(address, AM, identity().with_auth(auth)).await?;
    let a = NodeIdProto {
        host: Some("a".repeat(128)),
        port: Some(1),
    };
    let b = NodeIdProto {
        host: Some("b".repeat(129)),
        port: Some(2),
    };
    let result = tokio::try_join!(
        client.call::<NodeIdProto>("echo", &a),
        client.call::<NodeIdProto>("echo", &b)
    )?;
    assert_eq!(result, (a, b));
    client.shutdown().await;
    server.await.unwrap();
    Ok(())
}
