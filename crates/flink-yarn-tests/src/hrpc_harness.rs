//! A single-connection Hadoop IPC v9 peer with explicit request and reply framing.
use bytes::{Buf, BytesMut};
use flink_yarn::{
    ipc::*, ApplicationId, ContainerId, ContainerRequest, ResourceSpec, YarnIpcConfig,
};
use std::{net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

/// Java protocol used by the scheduler.
pub const AMRM: &str = "org.apache.hadoop.yarn.api.ApplicationMasterProtocolPB";
/// Java protocol used by a NodeManager.
pub const NM: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";
/// Application shared by the scheduler and its worker fixtures.
pub const APP: ApplicationId = ApplicationId::new(42, 17);
/// Tracking URL sent on both initial registration and resync.
pub const TRACKING: &str = "https://am.test:8081";

/// Proxy identity with bounded connection and request deadlines.
pub fn identity() -> HrpcConfig {
    HrpcConfig {
        real_user: Some("launcher".into()),
        connect_timeout: Duration::from_secs(5),
        io_timeout: Duration::from_secs(5),
        ..HrpcConfig::simple("flink")
    }
}

/// Connect the native client to a reserved scheduler socket.
pub fn scheduler(address: SocketAddr) -> YarnIpcConfig {
    YarnIpcConfig {
        scheduler_address: address.to_string(),
        am_host: "am.test".into(),
        am_rpc_port: 6123,
        rpc: identity(),
    }
}

/// One labelled request whose original ID must survive priority assignment.
pub fn demand(request_id: u64) -> ContainerRequest {
    ContainerRequest {
        request_id,
        resource: ResourceSpec::new(2048, 2),
        node_label: Some("ssd".into()),
    }
}

/// Worker identity with a packed failover epoch.
pub fn worker(app: ApplicationId) -> ContainerId {
    ContainerId {
        application_id: app,
        attempt: 1,
        sequence: (2 << 40) + 3,
    }
}

/// Authorization for a single launch, separate from SASL login and HDTS.
pub fn launch_token() -> TokenProto {
    TokenProto {
        identifier: vec![1, 0, 255],
        password: vec![17, 128, 0],
        kind: "ContainerToken".into(),
        service: "node".into(),
    }
}

/// A remote failure with an underlying cause for one member of a batch.
pub fn container_failure(id: &ContainerIdProto) -> ContainerExceptionMapProto {
    ContainerExceptionMapProto {
        container_id: Some(id.clone()),
        exception: Some(SerializedExceptionProto {
            class_name: Some("InvalidContainerException".into()),
            message: Some("unknown allocation".into()),
            cause: Some(Box::new(SerializedExceptionProto {
                message: Some("attempt lost".into()),
                ..Default::default()
            })),
            ..Default::default()
        }),
    }
}

/// Grant the given ask on a bound NodeManager port.
pub fn grant(app: ApplicationId, node: SocketAddr, ask: &ResourceRequestProto) -> ContainerProto {
    ContainerProto {
        id: Some(worker(app).try_into().unwrap()),
        node_id: Some(NodeIdProto {
            host: Some(node.ip().to_string()),
            port: Some(node.port().into()),
        }),
        resource: ask.capability.clone(),
        priority: ask.priority.clone(),
        container_token: Some(launch_token()),
        ..Default::default()
    }
}

fn take<M: ProtoMessage>(bytes: &mut &[u8]) -> M {
    let (message, used) = M::decode_delimited(bytes).unwrap();
    *bytes = &bytes[used..];
    message
}

fn header(bytes: &mut &[u8]) -> RpcRequestHeaderProto {
    let h: RpcRequestHeaderProto = take(bytes);
    assert_eq!(h.rpc_kind, Some(RpcKindProto::RpcProtocolBuffer));
    assert_eq!(h.rpc_op, Some(OperationProto::RpcFinalPacket));
    h
}

/// Prefix a Hadoop response with its big-endian size. The tail is already delimited.
pub fn frame(header: RpcResponseHeaderProto, tail: &[u8]) -> Vec<u8> {
    let mut bytes = vec![0; 4];
    header.encode_delimited(&mut bytes);
    bytes.extend_from_slice(tail);
    let len = u32::try_from(bytes.len() - 4).unwrap();
    bytes[..4].copy_from_slice(&len.to_be_bytes());
    bytes
}

/// Encode a complete successful response including the application message.
pub fn response(id: i32, body: &impl ProtoMessage) -> Vec<u8> {
    let mut payload = Vec::new();
    body.encode_delimited(&mut payload);
    frame(
        RpcResponseHeaderProto {
            call_id: id as u32,
            status: RpcStatusProto::Success,
            ..Default::default()
        },
        &payload,
    )
}

/// An accepted v9 connection, optionally carrying protected SASL records.
pub struct Peer {
    socket: TcpStream,
    protocol: &'static str,
    client_id: Vec<u8>,
    /// Negotiated server-side record state in both directions.
    pub(crate) layer: SaslSecurityLayer,
    clear: BytesMut,
    /// Maximum inbound token size advertised by the peer.
    pub(crate) max_token: usize,
    records: usize,
}

impl Peer {
    /// Validate the seven-byte v9 preamble before reading any frames.
    pub(crate) async fn accept(listener: TcpListener, protocol: &'static str, auth: u8) -> Self {
        let (mut socket, _) = listener.accept().await.unwrap();
        socket.set_nodelay(true).unwrap();
        let mut preamble = [0; 7];
        socket.read_exact(&mut preamble).await.unwrap();
        assert_eq!(&preamble[..6], b"hrpc\x09\x00");
        assert_eq!(preamble[6], auth);
        Self {
            socket,
            protocol,
            client_id: vec![],
            layer: SaslSecurityLayer::plain(),
            clear: BytesMut::new(),
            max_token: 65536,
            records: 0,
        }
    }

    /// Accept SIMPLE and check the proxy user and protocol in the connection context.
    pub async fn simple(listener: TcpListener, protocol: &'static str) -> Self {
        let mut peer = Self::accept(listener, protocol, 0).await;
        peer.context(Some("flink"), Some("launcher")).await;
        peer
    }

    /// Check the identities still required after authentication.
    pub(crate) async fn context(&mut self, effective: Option<&str>, real: Option<&str>) {
        let packet = self.packet().await;
        let mut bytes = packet.as_slice();
        let h = header(&mut bytes);
        assert_eq!((h.call_id, h.retry_count), (-3, Some(-1)));
        assert_eq!(h.client_id.len(), 16);
        self.client_id = h.client_id;
        let context: IpcConnectionContextProto = take(&mut bytes);
        assert!(bytes.is_empty());
        assert_eq!(context.protocol.as_deref(), Some(self.protocol));
        let user = context.user_info.unwrap();
        assert_eq!(user.effective_user.as_deref(), effective);
        assert_eq!(user.real_user.as_deref(), real);
    }

    async fn read_frame(&mut self) -> Vec<u8> {
        let len = self.socket.read_u32().await.unwrap() as usize;
        assert!(
            (1..=1024 * 1024).contains(&len),
            "invalid frame length {len}"
        );
        let mut bytes = vec![0; len];
        self.socket.read_exact(&mut bytes).await.unwrap();
        bytes
    }

    /// Read only a SASL control packet and check Hadoop's dummy client identity.
    pub async fn control(&mut self, state: SaslState) -> RpcSaslProto {
        let packet = self.read_frame().await;
        let mut bytes = packet.as_slice();
        let h = header(&mut bytes);
        assert_eq!((h.call_id, h.retry_count), (-33, Some(-1)));
        assert!(h.client_id.is_empty());
        let msg: RpcSaslProto = take(&mut bytes);
        assert!(bytes.is_empty());
        assert_eq!((msg.version(), msg.state), (0, state));
        msg
    }

    async fn packet(&mut self) -> Vec<u8> {
        if self.layer.qop() == SaslQop::Auth {
            return self.read_frame().await;
        }
        loop {
            if let Some(prefix) = self.clear.first_chunk() {
                let len = u32::from_be_bytes(*prefix) as usize;
                assert!((1..=1024 * 1024).contains(&len));
                if self.clear.len() >= len + 4 {
                    self.clear.advance(4);
                    return self.clear.split_to(len).to_vec();
                }
            }
            let record = self.control(SaslState::Wrap).await;
            assert!(record.auths.is_empty());
            let token = record.token.unwrap();
            assert!(token.len() <= self.max_token);
            let plain = self.layer.unwrap(&token).unwrap();
            assert!(!plain.is_empty());
            assert_eq!(token.len(), plain.len() + 16);
            if self.layer.qop() == SaslQop::AuthInt {
                assert!(token.starts_with(&plain));
            } else if plain.len() >= 16 {
                assert!(!token.windows(plain.len()).any(|window| window == plain));
            }
            self.clear.extend_from_slice(&plain);
            self.records += 1;
        }
    }

    /// Count inbound WRAPs to distinguish fragmented requests from plain RPCs.
    pub fn records(&self) -> usize {
        self.records
    }

    /// Decode one call and validate both headers and exact payload boundaries.
    pub async fn call<M: ProtoMessage>(&mut self, method: &str) -> (RpcRequestHeaderProto, M) {
        let packet = self.packet().await;
        let mut bytes = packet.as_slice();
        let h = header(&mut bytes);
        assert_eq!(h.client_id, self.client_id);
        assert!(h.call_id >= 0);
        let rpc: RequestHeaderProto = take(&mut bytes);
        assert_eq!(rpc.method_name, method);
        assert_eq!(rpc.declaring_class_protocol_name, self.protocol);
        assert_eq!(rpc.client_protocol_version, 1);
        let body = take(&mut bytes);
        assert!(bytes.is_empty(), "trailing data in {method}");
        (h, body)
    }

    /// Write wire bytes verbatim, including deliberately malformed records.
    pub async fn raw(&mut self, data: &[u8]) {
        self.socket.write_all(data).await.unwrap();
    }

    /// Write an arbitrary fragment of the inner IPC stream as one record.
    pub async fn send(&mut self, data: &[u8]) {
        if self.layer.qop() == SaslQop::Auth {
            self.raw(data).await;
        } else {
            let token = self.layer.wrap(data).unwrap();
            self.sasl(SaslState::Wrap, Some(token)).await;
        }
    }

    /// Return a successful method result using the negotiated transport.
    pub async fn reply(&mut self, id: i32, body: &impl ProtoMessage) {
        self.send(&response(id, body)).await;
    }

    /// Return a remote exception, optionally fatal to the connection.
    pub async fn exception(&mut self, id: i32, status: RpcStatusProto, detail: RpcErrorCodeProto) {
        let h = RpcResponseHeaderProto {
            call_id: id as u32,
            status,
            error_detail: Some(detail),
            exception_class_name: Some("org.apache.hadoop.ipc.RemoteException".into()),
            error_msg: Some("peer rejected request".into()),
            ..Default::default()
        };
        self.send(&frame(h, &[])).await;
    }

    /// Check that no further RPC or connection context was sent.
    pub async fn eof(&mut self) {
        assert!(self.clear.is_empty());
        assert_eq!(self.socket.read(&mut [0; 1]).await.unwrap(), 0);
    }

    /// Verify and acknowledge one registration using Apache's queue tag.
    pub async fn register(&mut self) {
        let (h, request) = self
            .call::<RegisterApplicationMasterRequestProto>("registerApplicationMaster")
            .await;
        assert_eq!(request.host.as_deref(), Some("am.test"));
        assert_eq!(request.rpc_port, Some(6123));
        assert_eq!(request.tracking_url.as_deref(), Some(TRACKING));
        self.reply(
            h.call_id,
            &apache::RegisterApplicationMasterResponseProto {
                queue: Some("default".into()),
                ..Default::default()
            },
        )
        .await;
    }

    /// Read a heartbeat and check the last committed RM response ID.
    pub async fn heartbeat(&mut self, expected: i32) -> (i32, apache::AllocateRequestProto) {
        let (h, req) = self.call::<apache::AllocateRequestProto>("allocate").await;
        assert_eq!(req.response_id, Some(expected));
        assert_eq!(req.progress, Some(0.0));
        (h.call_id, req)
    }

    /// Check a single launch against the RM-issued authorization and extract its context.
    pub async fn launch(&mut self) -> (i32, ContainerLaunchContextProto) {
        let (h, mut request) = self
            .call::<StartContainersRequestProto>("startContainers")
            .await;
        assert_eq!(request.start_container_request.len(), 1);
        let start = request.start_container_request.pop().unwrap();
        assert_eq!(start.container_token, Some(launch_token()));
        (h.call_id, start.container_launch_context.unwrap())
    }

    /// Verify the AM's terminal report and acknowledge or defer unregistration.
    pub async fn finish(&mut self, status: FinalApplicationStatusProto, done: bool) {
        let (h, finish) = self
            .call::<FinishApplicationMasterRequestProto>("finishApplicationMaster")
            .await;
        assert_eq!(finish.final_application_status, Some(status));
        assert_eq!(finish.tracking_url.as_deref(), Some(TRACKING));
        assert_eq!(finish.diagnostics.as_deref(), Some("done"));
        self.reply(
            h.call_id,
            &FinishApplicationMasterResponseProto {
                is_unregistered: Some(done),
            },
        )
        .await;
    }
}
