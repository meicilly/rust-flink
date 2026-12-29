//! Stateful HTTP/1.1 loopback services. Each instance has its own namespace,
//! one-shot faults and request history. Drop stops its listeners and connections.

mod object_store;
mod webhdfs;

use crate::tls_fixtures::{TlsMaterials, TlsMode};
use flink_filesystems::{FileSystemRegistry, MemoryFileSystem, OssConfig, S3Config, WebHdfsConfig};
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, VecDeque},
    io,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

pub const DELEGATION_TOKEN: &str = "job+/=&token";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Backend {
    WebHdfs,
    S3,
    Oss,
}

impl Backend {
    pub fn root_uri(self) -> &'static str {
        match self {
            Self::WebHdfs => "hdfs://cluster/suite",
            Self::S3 => "s3://bucket/suite",
            Self::Oss => "oss://bucket/suite",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Peer {
    NameNode,
    DataNode,
    S3,
    Oss,
}

/// Observations made at the server, including the amount actually read from the socket.
#[derive(Debug)]
pub struct Request {
    pub peer: Peer,
    pub method: String,
    pub path: String,
    pub query: BTreeMap<String, String>,
    pub headers: BTreeMap<String, String>,
    pub client_authenticated: bool,
    pub declared_len: usize,
    pub received_len: usize,
    /// None means the connection was dropped during the request.
    pub status: Option<u16>,
}

impl Request {
    pub fn param(&self, name: &str) -> Option<&str> {
        self.query.get(name).map(String::as_str)
    }

    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }

    pub fn is_copy(&self) -> bool {
        self.header("x-amz-copy-source").is_some() || self.header("x-oss-copy-source").is_some()
    }

    fn redirects(&self) -> bool {
        self.peer == Peer::NameNode && matches!(self.param("op"), Some("OPEN" | "CREATE"))
    }
}

/// Each fault applies to the next matching operation, never to unrelated
/// metadata probes or the initial hop of a redirected transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    ReadStatus(u16),
    WriteStatus(u16),
    RenameStatus(u16),
    DeleteStatus(u16),
    /// CopyObject can report failure in the XML body after sending HTTP 200.
    CopyErrorBody,
    DisconnectUpload,
    TruncateDownload,
    FailUploadPart(usize),
}

impl Fault {
    fn matches(self, req: &Request) -> bool {
        match self {
            Self::ReadStatus(_) | Self::TruncateDownload => {
                req.peer != Peer::NameNode && req.method == "GET" && req.param("prefix").is_none()
            }
            Self::WriteStatus(_) | Self::DisconnectUpload => {
                req.peer != Peer::NameNode && req.method == "PUT" && !req.is_copy()
            }
            Self::RenameStatus(_) => req.is_copy() || req.param("op") == Some("RENAME"),
            Self::DeleteStatus(_) => req.method == "DELETE",
            Self::CopyErrorBody => req.is_copy(),
            Self::FailUploadPart(part) => {
                req.param("partNumber").and_then(|s| s.parse().ok()) == Some(part)
            }
        }
    }
}

#[derive(Default)]
struct State {
    files: MemoryFileSystem,
    objects: object_store::Store,
    faults: VecDeque<Fault>,
    history: Vec<Request>,
    data_node: String,
    data_token: Option<String>,
}

type Shared = Arc<Mutex<State>>;

pub struct MockServer {
    pub endpoint: String,
    backend: Backend,
    mode: TlsMode,
    state: Shared,
    listeners: Vec<JoinHandle<()>>,
}

impl MockServer {
    /// Bind ephemeral loopback ports. WebHDFS uses separate NameNode and DataNode ports.
    pub async fn start(backend: Backend, mode: TlsMode) -> Result<Self> {
        match backend {
            Backend::WebHdfs => Self::webhdfs(mode, mode, None).await,
            Backend::S3 | Backend::Oss => {
                let peer = if backend == Backend::S3 {
                    Peer::S3
                } else {
                    Peer::Oss
                };
                let mut server = Self::new(backend, mode);
                server.endpoint = server.listen(peer, mode).await?;
                Ok(server)
            }
        }
    }

    /// Select trust and identity requirements independently for each WebHDFS hop.
    /// A supplied DataNode token is embedded in the 307 Location.
    pub async fn webhdfs(name: TlsMode, data: TlsMode, data_token: Option<&str>) -> Result<Self> {
        let mut server = Self::new(Backend::WebHdfs, name);
        let url = server.listen(Peer::DataNode, data).await?;
        {
            let mut state = server.state.lock().unwrap();
            state.data_node = url;
            state.data_token = data_token.map(str::to_owned);
        }
        server.endpoint = server.listen(Peer::NameNode, name).await?;
        Ok(server)
    }

    fn new(backend: Backend, mode: TlsMode) -> Self {
        Self {
            endpoint: String::new(),
            backend,
            mode,
            state: Shared::default(),
            listeners: Vec::new(),
        }
    }

    pub fn hdfs_config(&self) -> WebHdfsConfig {
        WebHdfsConfig {
            endpoint: self.endpoint.clone(),
            delegation_token: Some(DELEGATION_TOKEN.into()),
            kerberos_auth_header: Some("ticket".into()),
            connect_timeout_ms: 5_000,
            read_timeout_ms: 5_000,
            ..WebHdfsConfig::default()
        }
    }

    pub fn s3_config(&self) -> S3Config {
        S3Config {
            endpoint: self.endpoint.clone(),
            access_key_id: "access".into(),
            secret_access_key: "secret".into(),
            session_token: Some("session".into()),
            ..S3Config::default()
        }
    }

    pub fn oss_config(&self) -> OssConfig {
        OssConfig {
            endpoint: self.endpoint.clone(),
            access_key_id: "access".into(),
            access_key_secret: "secret".into(),
            security_token: Some("session".into()),
            ..OssConfig::default()
        }
    }

    /// Install the real filesystem client, including the provider's URI aliases.
    pub fn registry(&self) -> Result<FileSystemRegistry> {
        let registry = FileSystemRegistry::new();
        match self.backend {
            Backend::WebHdfs if self.mode.is_https() => {
                let tls = if self.mode == TlsMode::Mtls {
                    TlsMaterials::client_mtls_config()
                } else {
                    TlsMaterials::client_tls_config()
                };
                registry.register_hdfs_with_tls(self.hdfs_config(), tls)?;
            }
            Backend::WebHdfs => registry.register_hdfs(self.hdfs_config())?,
            Backend::S3 => registry.register_s3(self.s3_config())?,
            Backend::Oss => registry.register_oss(self.oss_config())?,
        }
        Ok(registry)
    }

    pub fn inject(&self, fault: Fault) {
        self.state.lock().unwrap().faults.push_back(fault);
    }

    pub fn take_requests(&self) -> Vec<Request> {
        std::mem::take(&mut self.state.lock().unwrap().history)
    }

    pub fn pending_uploads(&self) -> usize {
        self.state.lock().unwrap().objects.pending_uploads()
    }

    async fn listen(&mut self, peer: Peer, mode: TlsMode) -> Result<String> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = format!("{}://{}", mode.url_scheme(), listener.local_addr()?);
        let acceptor = TlsMaterials::build_server_acceptor(mode)?;
        let state = Arc::clone(&self.state);
        self.listeners.push(tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    Some(done) = connections.join_next() => {
                        done.expect("loopback connection task panicked");
                    }
                    socket = listener.accept() => {
                        let (socket, _) = socket.expect("loopback accept failed");
                        let state = Arc::clone(&state);
                        let acceptor = acceptor.clone();
                        connections.spawn(async move {
                            let exchange = async {
                                if let Some(tls) = acceptor {
                                    // A client can reject the certificate before sending HTTP.
                                    let stream = tls.accept(socket).await?;
                                    let mutual = stream.get_ref().1.peer_certificates().is_some();
                                    serve(stream, peer, mutual, state).await
                                } else {
                                    serve(socket, peer, false, state).await
                                }
                            };
                            // Malformed requests, rejected TLS and cancelled clients close
                            // only their own connection.
                            let _ = timeout(Duration::from_secs(10), exchange).await;
                        });
                    }
                }
            }
        }));
        Ok(endpoint)
    }
}

impl Drop for MockServer {
    fn drop(&mut self) {
        for task in &self.listeners {
            task.abort();
        }
    }
}

struct Reply {
    status: u16,
    headers: String,
    body: Vec<u8>,
}

impl Reply {
    fn new(status: u16, body: impl Into<Vec<u8>>) -> Self {
        Self {
            status,
            headers: String::new(),
            body: body.into(),
        }
    }

    fn empty(status: u16) -> Self {
        Self::new(status, Vec::new())
    }

    fn header(mut self, name: &str, value: &str) -> Self {
        self.headers.push_str(&format!("{name}: {value}\r\n"));
        self
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "malformed loopback request")
}

fn decode(s: &str) -> io::Result<String> {
    let mut bytes = s.bytes();
    let mut decoded = Vec::with_capacity(s.len());
    while let Some(b) = bytes.next() {
        if b == b'%' {
            let mut hex = || {
                bytes
                    .next()
                    .and_then(|digit| (digit as char).to_digit(16))
                    .ok_or_else(invalid)
            };
            decoded.push((hex()? * 16 + hex()?) as u8);
        } else {
            decoded.push(b);
        }
    }
    String::from_utf8(decoded).map_err(|_| invalid())
}

async fn request<S: AsyncRead + Unpin>(
    reader: &mut BufReader<S>,
    peer: Peer,
    client_authenticated: bool,
) -> io::Result<Request> {
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let mut fields = line.split_ascii_whitespace();
    let method = fields.next().ok_or_else(invalid)?.to_owned();
    let target = fields.next().ok_or_else(invalid)?;
    if fields.next() != Some("HTTP/1.1") {
        return Err(invalid());
    }
    let (path, params) = target.split_once('?').unwrap_or((target, ""));
    let path = decode(path)?;
    let mut query = BTreeMap::new();
    for pair in params.split_terminator('&') {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        if query.insert(decode(name)?, decode(value)?).is_some() {
            return Err(invalid());
        }
    }
    let mut headers = BTreeMap::new();
    loop {
        line.clear();
        reader.read_line(&mut line).await?;
        if line == "\r\n" {
            break;
        }
        let (key, value) = line.split_once(':').ok_or_else(invalid)?;
        if headers
            .insert(key.to_ascii_lowercase(), value.trim().to_owned())
            .is_some()
        {
            return Err(invalid());
        }
    }
    let declared_len = headers
        .get("content-length")
        .and_then(|s| s.parse().ok())
        .ok_or_else(invalid)?;
    Ok(Request {
        peer,
        method,
        path,
        query,
        headers,
        client_authenticated,
        declared_len,
        received_len: 0,
        status: None,
    })
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    socket: S,
    peer: Peer,
    mutual: bool,
    state: Shared,
) -> io::Result<()> {
    let mut stream = BufReader::new(socket);
    let mut req = request(&mut stream, peer, mutual).await?;
    let fault = {
        let mut state = state.lock().unwrap();
        let pos = state.faults.iter().position(|fault| fault.matches(&req));
        pos.and_then(|i| state.faults.remove(i))
    };

    let mut body = Vec::new();
    if req.redirects() {
        // The client should wait for the 307 before sending the upload.
        // Record any bytes that came in alongside the NameNode headers.
        req.received_len = stream.buffer().len();
    } else {
        let interrupted = fault == Some(Fault::DisconnectUpload);
        let len = if interrupted {
            req.declared_len / 2
        } else {
            req.declared_len
        };
        (&mut stream)
            .take(len as u64)
            .read_to_end(&mut body)
            .await?;
        req.received_len = body.len();
        if interrupted || body.len() != req.declared_len {
            state.lock().unwrap().history.push(req);
            return Ok(());
        }
    }
    let head = req.method == "HEAD";
    let reply = {
        let mut state = state.lock().unwrap();
        let reply = match fault {
            Some(
                Fault::ReadStatus(code)
                | Fault::WriteStatus(code)
                | Fault::RenameStatus(code)
                | Fault::DeleteStatus(code),
            ) => Reply::empty(code),
            Some(Fault::CopyErrorBody) => {
                Reply::new(200, "<Error><Code>InternalError</Code></Error>")
            }
            Some(Fault::FailUploadPart(_)) => Reply::empty(503),
            _ => match peer {
                Peer::NameNode | Peer::DataNode => webhdfs::handle(&state, &req, &body),
                Peer::S3 | Peer::Oss => state.objects.handle(&req, body),
            },
        };
        req.status = Some(reply.status);
        state.history.push(req);
        reply
    };
    let len = reply.body.len();
    let headers = format!(
        "HTTP/1.1 {} Mock\r\n{}Content-Length: {len}\r\nConnection: close\r\n\r\n",
        reply.status, reply.headers
    );
    stream.write_all(headers.as_bytes()).await?;
    if !head {
        let sent = if fault == Some(Fault::TruncateDownload) {
            len / 2
        } else {
            len
        };
        stream.write_all(&reply.body[..sent]).await?;
    }
    stream.flush().await
}
