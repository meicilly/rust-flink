//! Hadoop IPC v9, with one full-duplex connection per client. The connection
//! task owns all framing, so dropping a caller cannot interrupt a partial write.
use super::{
    protobuf_wire::{decode_delimited, invalid},
    sasl::{self, HrpcAuthConfig, SaslAuthConfig, SaslQop, SaslSecurityLayer},
    sasl_proto::{
        RpcSaslProto, SaslState, AUTH_PROTOCOL_NONE, AUTH_PROTOCOL_SASL,
        CONNECTION_CONTEXT_CALL_ID, SASL_CALL_ID,
    },
    IpcConnectionContextProto, OperationProto, ProtoMessage, RequestHeaderProto, RpcKindProto,
    RpcRequestHeaderProto, RpcResponseHeaderProto, RpcStatusProto, UserInformationProto,
};
use crate::{config_error, nonempty, state_error};
use bytes::{Bytes, BytesMut};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    io,
    sync::{
        atomic::{AtomicI32, Ordering},
        Arc, OnceLock,
    },
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::{TcpStream, ToSocketAddrs},
    sync::{mpsc, oneshot, Notify},
    time::{sleep_until, timeout, timeout_at, Instant},
};

const MAX_FRAME: usize = 64 * 1024 * 1024;
const MAX_IN_FLIGHT: usize = 128;

/// Authentication protocol negotiated before the connection context.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
pub enum HrpcAuth {
    /// Unauthenticated, unencrypted Hadoop SIMPLE identity.
    #[default]
    Simple,
}

/// Connection identity and deadlines shared by native YARN protocols.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HrpcConfig {
    /// Hadoop identity for this connection.
    pub effective_user: String,
    /// Real user when acting as a proxy.
    pub real_user: Option<String>,
    /// Default protocol. Use [`HrpcConfig::with_auth`] to supply SASL credentials.
    pub auth: HrpcAuth,
    /// Maximum time for DNS and TCP connection establishment.
    pub connect_timeout: Duration,
    /// Timeout for the handshake and for each complete RPC, including queueing.
    pub io_timeout: Duration,
}

impl HrpcConfig {
    /// Add authentication without changing the public SIMPLE configuration.
    pub fn with_auth(self, auth: HrpcAuthConfig) -> HrpcClientConfig {
        HrpcClientConfig {
            connection: self,
            auth,
        }
    }

    /// Use SIMPLE with ten seconds for connecting and thirty seconds per RPC.
    pub fn simple(effective_user: impl Into<String>) -> Self {
        Self {
            effective_user: effective_user.into(),
            real_user: None,
            auth: HrpcAuth::Simple,
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(30),
        }
    }

    fn validate(&self) -> Result<()> {
        nonempty("Hadoop effective user", &self.effective_user)?;
        if let Some(user) = &self.real_user {
            nonempty("Hadoop real user", user)?;
        }
        if self.connect_timeout.is_zero() || self.io_timeout.is_zero() {
            return Err(config_error("Hadoop IPC timeouts must be positive"));
        }
        Ok(())
    }
}

/// Complete connection settings for [`HrpcClient::connect_with_config`].
#[derive(Clone, Debug)]
pub struct HrpcClientConfig {
    /// User identities and TCP/RPC timeouts.
    pub connection: HrpcConfig,
    /// Authentication mechanism, QOP preferences and fallback policy.
    pub auth: HrpcAuthConfig,
}

impl From<HrpcConfig> for HrpcClientConfig {
    fn from(config: HrpcConfig) -> Self {
        config.with_auth(HrpcAuthConfig::default())
    }
}

struct Connection {
    protocol: String,
    qop: Option<SaslQop>,
    client_id: [u8; 16],
    next_id: AtomicI32,
    io_timeout: Duration,
    calls: mpsc::Sender<Call>,
    stop: Arc<Notify>,
    failure: Arc<OnceLock<RhError>>,
}

impl Connection {
    fn closed(&self) -> RhError {
        self.failure.get().map_or_else(
            || state_error("Hadoop IPC connection closed"),
            |e| RhError::new(e.code(), e.message.clone()),
        )
    }
}

/// A cloneable ProtobufRpcEngine client. Clones multiplex independent calls on
/// the same socket. A fatal error or an expired in-flight RPC closes the socket
/// and fails outstanding calls. No application operation is replayed implicitly.
#[derive(Clone)]
pub struct HrpcClient(Arc<Connection>);

impl HrpcClient {
    /// Establish a v9 connection for a fully qualified Java protocol name.
    pub async fn connect(
        address: impl ToSocketAddrs,
        protocol: &str,
        config: HrpcConfig,
    ) -> Result<Self> {
        Self::connect_with_config(address, protocol, config.into()).await
    }

    /// Connect using the requested SIMPLE, TOKEN or KERBEROS policy.
    pub async fn connect_with_config(
        address: impl ToSocketAddrs,
        protocol: &str,
        config: HrpcClientConfig,
    ) -> Result<Self> {
        let HrpcClientConfig {
            connection: config,
            auth,
        } = config;
        config.validate()?;
        auth.validate()?;
        nonempty("Hadoop IPC protocol", protocol)?;
        let mut stream = timeout(config.connect_timeout, TcpStream::connect(address))
            .await
            .map_err(|_| timed_out("connect"))?
            .map_err(network)?;
        stream.set_nodelay(true).map_err(network)?;
        let mut client_id = [0; 16];
        crate::crypto_provider()
            .secure_random
            .fill(&mut client_id)
            .map_err(|_| state_error("cannot generate Hadoop IPC client ID"))?;
        let (layer, qop) = timeout(config.io_timeout, async {
            let simple = matches!(auth.mechanism, SaslAuthConfig::Simple);
            let mut preamble = *b"hrpc\x09\x00\x00";
            preamble[6] = if simple {
                AUTH_PROTOCOL_NONE
            } else {
                AUTH_PROTOCOL_SASL
            };
            stream.write_all(&preamble).await.map_err(network)?;
            let negotiated = if simple {
                None
            } else {
                sasl::negotiate(&mut stream, &auth).await?
            };
            let qop = negotiated.as_ref().map(SaslSecurityLayer::qop);
            let mut layer = negotiated.unwrap_or_else(SaslSecurityLayer::plain);
            // Match Hadoop ProtoUtil.makeIpcConnectionContext. TOKEN establishes
            // both identities, while GSSAPI establishes the real user.
            let user_info = match (&auth.mechanism, qop) {
                (SaslAuthConfig::Token(_), Some(_)) => UserInformationProto::default(),
                _ => UserInformationProto {
                    effective_user: Some(config.effective_user),
                    real_user: if qop.is_none() {
                        config.real_user
                    } else {
                        None
                    },
                },
            };
            let context = IpcConnectionContextProto {
                protocol: Some(protocol.into()),
                user_info: Some(user_info),
            };
            let mut frame = begin_frame(&client_id, CONNECTION_CONTEXT_CALL_ID, -1);
            context.encode_delimited(&mut frame);
            let mut frame = finish_frame(frame)?;
            while !frame.is_empty() {
                stream
                    .write_all(&next_record(&mut layer, &mut frame)?)
                    .await
                    .map_err(network)?;
            }
            Ok::<_, RhError>((layer, qop))
        })
        .await
        .map_err(|_| timed_out("handshake"))??;

        let (calls, receiver) = mpsc::channel(32);
        let stop = Arc::new(Notify::new());
        let failure = Arc::new(OnceLock::new());
        tokio::spawn(run(
            stream,
            layer,
            client_id,
            receiver,
            stop.clone(),
            failure.clone(),
        ));
        Ok(Self(Arc::new(Connection {
            protocol: protocol.into(),
            qop,
            client_id,
            next_id: AtomicI32::new(0),
            io_timeout: config.io_timeout,
            calls,
            stop,
            failure,
        })))
    }

    /// Negotiated SASL QOP, or None for direct SIMPLE or permitted fallback.
    pub fn negotiated_qop(&self) -> Option<SaslQop> {
        self.0.qop
    }

    /// Invoke one version-1 protobuf method, with retry count zero.
    pub async fn call<R: ProtoMessage>(
        &self,
        method: &str,
        request: &impl ProtoMessage,
    ) -> Result<R> {
        self.call_with_retry_count(method, request, 0).await
    }

    /// Set the wire retry count explicitly. Each invocation has a distinct call ID.
    pub async fn call_with_retry_count<R: ProtoMessage>(
        &self,
        method: &str,
        request: &impl ProtoMessage,
        retry_count: i32,
    ) -> Result<R> {
        nonempty("Hadoop RPC method", method)?;
        let conn = &self.0;
        let deadline = Instant::now()
            .checked_add(conn.io_timeout)
            .ok_or_else(|| config_error("Hadoop IPC timeout too large"))?;
        let slot = timeout_at(deadline, conn.calls.reserve())
            .await
            .map_err(|_| timed_out("queue"))?
            .map_err(|_| conn.closed())?;
        let id = conn
            .next_id
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| state_error("Hadoop IPC call IDs exhausted"))?;
        let mut frame = begin_frame(&conn.client_id, id, retry_count);
        RequestHeaderProto {
            method_name: method.into(),
            declaring_class_protocol_name: conn.protocol.clone(),
            client_protocol_version: 1,
        }
        .encode_delimited(&mut frame);
        request.encode_delimited(&mut frame);
        let (reply, result) = oneshot::channel();
        slot.send(Call {
            id: id as u32,
            frame: finish_frame(frame)?,
            deadline,
            reply,
        });
        let payload = timeout_at(deadline, result)
            .await
            .map_err(|_| timed_out("response"))?
            .map_err(|_| conn.closed())??;
        R::decode_proto(&payload)
    }

    /// Whether shutdown or a connection failure has stopped the I/O task.
    pub fn is_closed(&self) -> bool {
        self.0.calls.is_closed()
    }

    /// Interrupt pending calls and close the socket for all clones.
    pub async fn shutdown(&self) {
        self.0.stop.notify_one();
        self.0.calls.closed().await;
    }
}

fn begin_frame(client_id: &[u8], call_id: i32, retry_count: i32) -> Vec<u8> {
    let mut frame = vec![0; 4];
    RpcRequestHeaderProto {
        rpc_kind: Some(RpcKindProto::RpcProtocolBuffer),
        rpc_op: Some(OperationProto::RpcFinalPacket),
        call_id,
        client_id: client_id.to_vec(),
        retry_count: Some(retry_count),
    }
    .encode_delimited(&mut frame);
    frame
}

fn finish_frame(mut frame: Vec<u8>) -> Result<Bytes> {
    let size = frame.len() - 4;
    if size > MAX_FRAME {
        return Err(invalid("oversized Hadoop IPC request"));
    }
    frame[..4].copy_from_slice(&(size as u32).to_be_bytes());
    Ok(frame.into())
}

fn sasl_request(message: RpcSaslProto) -> Result<Bytes> {
    // Hadoop uses DUMMY_CLIENT_ID for control records, including WRAP.
    let mut frame = begin_frame(&[], SASL_CALL_ID, -1);
    message.encode_delimited(&mut frame);
    finish_frame(frame)
}

pub(super) async fn send_sasl(stream: &mut TcpStream, message: RpcSaslProto) -> Result<()> {
    stream
        .write_all(&sasl_request(message)?)
        .await
        .map_err(network)
}

pub(super) async fn read_sasl(stream: &mut TcpStream) -> Result<RpcSaslProto> {
    let frame = read_frame(stream, 1024 * 1024).await?;
    sasl_response(&frame)
}

fn sasl_response(frame: &[u8]) -> Result<RpcSaslProto> {
    let (header, offset) = RpcResponseHeaderProto::decode_delimited(frame)?;
    if header.status != RpcStatusProto::Success {
        return Err(remote_error(&header));
    }
    if header.call_id != SASL_CALL_ID as u32 {
        return Err(invalid("non-SASL response on Hadoop SASL stream"));
    }
    let (message, used) = RpcSaslProto::decode_delimited(&frame[offset..])?;
    if offset + used != frame.len() || message.version() != 0 {
        return Err(invalid("invalid Hadoop SASL envelope"));
    }
    Ok(message)
}

fn next_record(layer: &mut SaslSecurityLayer, frame: &mut Bytes) -> Result<Bytes> {
    if layer.qop() == SaslQop::Auth {
        return Ok(std::mem::take(frame));
    }
    let chunk = frame.split_to(frame.len().min(layer.max_plaintext));
    let token = layer.wrap(&chunk)?;
    sasl_request(RpcSaslProto::new(SaslState::Wrap, Some(token)))
}

// WRAP is a stream transport. A token can contain a partial IPC length,
// a fragment of a message, or several complete length-prefixed messages.
fn receive_record(
    frame: Bytes,
    layer: &mut SaslSecurityLayer,
    clear: &mut BytesMut,
    client_id: &[u8; 16],
    pending: &mut HashMap<u32, Call>,
) -> Result<()> {
    if layer.qop() == SaslQop::Auth {
        return dispatch(frame, client_id, pending);
    }
    let message = sasl_response(&frame)?;
    if message.state != SaslState::Wrap || !message.auths.is_empty() {
        return Err(invalid("expected Hadoop SASL WRAP"));
    }
    let token = message
        .token
        .ok_or_else(|| invalid("missing Hadoop SASL WRAP token"))?;
    let plaintext = layer.unwrap(&token)?;
    if plaintext.is_empty() {
        return Err(invalid("empty Hadoop SASL WRAP record"));
    }
    clear.extend_from_slice(&plaintext);
    while let Some(prefix) = clear.first_chunk() {
        let len = u32::from_be_bytes(*prefix) as usize;
        if !(1..=MAX_FRAME).contains(&len) {
            return Err(invalid("invalid wrapped Hadoop IPC length"));
        }
        if clear.len() < 4 + len {
            break;
        }
        let message = clear.split_to(len + 4).freeze();
        dispatch(message.slice(4..), client_id, pending)?;
    }
    Ok(())
}

struct Call {
    id: u32,
    frame: Bytes,
    deadline: Instant,
    reply: oneshot::Sender<Result<Bytes>>,
}

async fn run(
    stream: TcpStream,
    mut layer: SaslSecurityLayer,
    client_id: [u8; 16],
    mut calls: mpsc::Receiver<Call>,
    stop: Arc<Notify>,
    failure: Arc<OnceLock<RhError>>,
) {
    // Store the error before dropping reply channels, including queued calls
    // and calls racing with a connection-level FATAL (e.g. call ID -1).
    let mut pending = HashMap::new();
    let reason = tokio::select! {
        _ = stop.notified() => RhError::new(ErrorCode::Cancelled, "Hadoop IPC shut down"),
        result = drive(stream, &mut layer, &client_id, &mut calls, &mut pending) => match result {
            Err(error) => error,
            Ok(()) => return,
        },
    };
    let _ = failure.set(reason);
}

async fn drive(
    mut stream: TcpStream,
    layer: &mut SaslSecurityLayer,
    client_id: &[u8; 16],
    calls: &mut mpsc::Receiver<Call>,
    pending: &mut HashMap<u32, Call>,
) -> Result<()> {
    let (mut reader, mut writer) = stream.split();
    let mut writing = Bytes::new();
    let mut outbound = Bytes::new();
    let mut clear = BytesMut::new();
    loop {
        // Keep the partial read alive across sends. write_all_buf advances the
        // buffer after each write, including when select polls a different arm.
        let response = read_frame(&mut reader, MAX_FRAME);
        tokio::pin!(response);
        loop {
            if writing.is_empty() && !outbound.is_empty() {
                writing = next_record(layer, &mut outbound)?;
            }
            let deadline = pending.values().map(|call| call.deadline).min();
            tokio::select! {
                frame = &mut response => {
                    receive_record(frame?, layer, &mut clear, client_id, pending)?;
                    break;
                }
                call = calls.recv(), if writing.is_empty() && pending.len() < MAX_IN_FLIGHT => {
                    let Some(mut call) = call else { return Ok(()) };
                    if !call.reply.is_closed() && call.deadline > Instant::now() {
                        outbound = std::mem::take(&mut call.frame);
                        pending.insert(call.id, call);
                    }
                }
                result = writer.write_all_buf(&mut writing), if !writing.is_empty() => {
                    result.map_err(network)?;
                }
                _ = sleep_until(deadline.unwrap_or_else(Instant::now)), if deadline.is_some() => {
                    return Err(timed_out("response"));
                }
            }
        }
    }
}

async fn read_frame(reader: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<Bytes> {
    let len = reader.read_u32().await.map_err(network)? as usize;
    if !(1..=limit).contains(&len) {
        return Err(invalid("invalid Hadoop IPC response length"));
    }
    let mut frame = vec![0; len];
    reader.read_exact(&mut frame).await.map_err(network)?;
    Ok(frame.into())
}

fn dispatch(frame: Bytes, client_id: &[u8; 16], pending: &mut HashMap<u32, Call>) -> Result<()> {
    let (header, offset) = RpcResponseHeaderProto::decode_delimited(&frame)?;
    if header
        .client_id
        .as_deref()
        .is_some_and(|id| !id.is_empty() && id != client_id)
    {
        return Err(invalid("mismatched Hadoop IPC client ID"));
    }
    let result = match header.status {
        RpcStatusProto::Fatal => return Err(remote_error(&header)),
        RpcStatusProto::Error => Err(remote_error(&header)),
        RpcStatusProto::Success if offset == frame.len() => Ok(Bytes::new()),
        RpcStatusProto::Success => {
            let (payload, used) = decode_delimited(&frame[offset..])?;
            if offset + used != frame.len() {
                return Err(invalid("trailing Hadoop IPC response data"));
            }
            Ok(frame.slice(frame.len() - payload.len()..))
        }
    };
    let Some(call) = pending.remove(&header.call_id) else {
        return Err(result
            .err()
            .unwrap_or_else(|| invalid("unknown Hadoop IPC call ID")));
    };
    let _ = call.reply.send(result);
    Ok(())
}

fn remote_error(header: &RpcResponseHeaderProto) -> RhError {
    let class = header
        .exception_class_name
        .as_deref()
        .unwrap_or("RemoteException");
    let message = header.error_msg.as_deref().unwrap_or_default();
    let status = if header.status == RpcStatusProto::Fatal {
        "FATAL"
    } else {
        "ERROR"
    };
    let detail = header
        .error_detail
        .map_or(String::new(), |code| format!(" ({code:?})"));
    RhError::new(
        ErrorCode::Rpc,
        format!("Hadoop IPC {status}{detail} {class}: {message}"),
    )
}

fn network(error: io::Error) -> RhError {
    RhError::new(ErrorCode::Network, format!("Hadoop IPC {}", error.kind()))
}

fn timed_out(operation: &str) -> RhError {
    RhError::new(
        ErrorCode::Network,
        format!("Hadoop IPC {operation} timeout"),
    )
}
