//! Loopback HTTP/1.1 and rustls peers. The embedded PEM keys are test fixtures only.
use flink_yarn::{YarnClientTransportConfig, YarnTlsConfig};
use rustls::{
    pki_types::CertificateDer, server::WebPkiClientVerifier, RootCertStore, ServerConfig,
};
use serde_json::Value;
use std::{collections::BTreeMap, io, path::Path, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
};
use tokio_rustls::TlsAcceptor;

const CA: &[u8] = include_bytes!("tls/ca.pem");
const NAME: &str = "rm.example.test";
/// Independent root for server and client trust failures.
pub const UNRELATED_CA: &[u8] = include_bytes!("tls/untrusted.pem");
/// Test client leaf for matching the peer and exercising incomplete identities.
pub const CLIENT_CERT: &[u8] = include_bytes!("tls/client.pem");
/// Server key, intentionally mismatched with the client leaf.
pub const SERVER_KEY: &[u8] = include_bytes!("tls/server-key.pem");

/// Pin the test root and verify the DNS-only SAN while connecting to loopback.
pub fn tls() -> YarnTlsConfig {
    YarnTlsConfig {
        ca_pem: Some(CA.to_vec()),
        server_name: Some(NAME.into()),
        ..Default::default()
    }
}

/// Read the CA, client leaf and its matching PKCS#8 key through the public file API.
pub fn identity() -> YarnTlsConfig {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("src/tls");
    YarnTlsConfig {
        server_name: Some(NAME.into()),
        ..Default::default()
    }
    .with_ca_file(dir.join("ca.pem"))
    .unwrap()
    .with_client_identity_files(dir.join("client.pem"), dir.join("client-key.pem"))
    .unwrap()
}

/// Security policy on the listening socket.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Plain HTTP for isolated token service tests.
    Http,
    /// Verify only the ResourceManager.
    Https,
    /// Also require a client identity signed by the test CA.
    Mutual,
    /// Require a client identity signed by an independent CA.
    UnrelatedClientCa,
}

fn cert(mut pem: &[u8]) -> CertificateDer<'static> {
    rustls_pemfile::certs(&mut pem).next().unwrap().unwrap()
}

fn acceptor(mode: Mode) -> TlsAcceptor {
    #[allow(deprecated, reason = "ring is the workspace TLS provider")]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = ServerConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()
        .unwrap();
    let builder = if mode == Mode::Https {
        builder.with_no_client_auth()
    } else {
        let mut roots = RootCertStore::empty();
        roots
            .add(cert(if mode == Mode::Mutual {
                CA
            } else {
                UNRELATED_CA
            }))
            .unwrap();
        let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
            .clear_root_hint_subjects()
            .build()
            .unwrap();
        builder.with_client_cert_verifier(verifier)
    };
    let key = rustls_pemfile::private_key(&mut &SERVER_KEY[..])
        .unwrap()
        .unwrap();
    let server = builder
        .with_single_cert(vec![cert(include_bytes!("tls/server.pem"))], key)
        .unwrap();
    TlsAcceptor::from(Arc::new(server))
}

/// A captured request with case-insensitive header lookup.
pub struct Request {
    /// The full request line including method, query and HTTP version.
    pub line: String,
    headers: BTreeMap<String, String>,
    /// Request body, read according to Content-Length.
    pub body: Vec<u8>,
}

impl Request {
    /// Get one header by name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Parse a required JSON body.
    pub fn json(&self) -> Value {
        serde_json::from_slice(&self.body).unwrap()
    }
}

async fn transact(stream: impl AsyncRead + AsyncWrite + Unpin, reply: &str) -> Request {
    let mut stream = BufReader::new(stream);
    let mut line = String::new();
    stream.read_line(&mut line).await.unwrap();
    let line = line.strip_suffix("\r\n").unwrap().to_owned();
    let mut headers = BTreeMap::new();
    loop {
        let mut buf = String::new();
        assert_ne!(stream.read_line(&mut buf).await.unwrap(), 0);
        if buf == "\r\n" {
            break;
        }
        let (key, value) = buf.split_once(':').unwrap();
        assert!(headers
            .insert(key.to_ascii_lowercase(), value.trim().to_owned())
            .is_none());
    }
    let n = headers["content-length"].parse::<usize>().unwrap();
    assert!(n < 1024 * 1024);
    let mut body = vec![0; n];
    stream.read_exact(&mut body).await.unwrap();
    stream.write_all(reply.as_bytes()).await.unwrap();
    stream.shutdown().await.unwrap();
    Request {
        line,
        headers,
        body,
    }
}

/// A scripted RM with a known address and one connection per HTTP attempt.
pub struct Rm {
    listener: TcpListener,
    mode: Mode,
    acceptor: Option<TlsAcceptor>,
}

impl Rm {
    /// Bind a loopback endpoint with the given trust policy.
    pub async fn bind(mode: Mode) -> Self {
        let (listener, _) = crate::listen().await;
        Self {
            listener,
            mode,
            acceptor: (mode != Mode::Http).then(|| acceptor(mode)),
        }
    }

    /// The origin to use in the endpoint list or a Location header.
    pub fn url(&self) -> String {
        let scheme = if self.mode == Mode::Http {
            "http"
        } else {
            "https"
        };
        format!("{scheme}://{}", self.listener.local_addr().unwrap())
    }

    /// Disable retries so a failed attempt cannot turn into a second request.
    pub fn config(&self) -> YarnClientTransportConfig {
        YarnClientTransportConfig {
            rm_endpoints: vec![self.url()],
            max_retries: 0,
            connect_timeout_ms: 5000,
            read_timeout_ms: 5000,
            ..Default::default()
        }
    }

    /// Reply in order and check the SNI, Host and authenticated client leaf.
    pub async fn serve<const N: usize>(&self, replies: [String; N]) -> [Request; N] {
        let mut requests = Vec::with_capacity(N);
        for reply in replies {
            let (socket, _) = self.listener.accept().await.unwrap();
            let request = if let Some(acceptor) = &self.acceptor {
                let stream = acceptor.accept(socket).await.unwrap();
                let session = stream.get_ref().1;
                assert_eq!(session.server_name(), Some(NAME));
                if self.mode == Mode::Mutual {
                    assert_eq!(session.peer_certificates().unwrap(), [cert(CLIENT_CERT)]);
                }
                transact(stream, &reply).await
            } else {
                transact(socket, &reply).await
            };
            let host = self.listener.local_addr().unwrap().to_string();
            assert_eq!(request.header("Host"), Some(host.as_str()));
            requests.push(request);
        }
        requests.try_into().unwrap_or_else(|_| unreachable!())
    }

    /// Require failure during TLS acceptance before any request can be processed.
    pub async fn reject_handshake(&self) -> io::Error {
        let (socket, _) = self.listener.accept().await.unwrap();
        self.acceptor
            .as_ref()
            .unwrap()
            .accept(socket)
            .await
            .unwrap_err()
    }

    /// Check the kernel accept queue after the client has returned, without a sleep.
    pub fn assert_idle(self) {
        let socket = self.listener.into_std().unwrap();
        assert_eq!(
            socket.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
    }
}

/// HTTP 200 with a fixed byte count.
pub fn ok(body: &str) -> String {
    format!(
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
}

/// Two HTTP chunks with an extension and a trailer to exercise stream boundaries.
pub fn chunked(body: &str) -> String {
    let (first, rest) = body.split_at(1);
    format!("HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n1;part=1\r\n{first}\r\n{:x}\r\n{rest}\r\n0\r\nX-RM: active\r\n\r\n", rest.len())
}

/// HA redirect preserving the method and payload.
pub fn redirect(location: &str) -> String {
    format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n")
}
