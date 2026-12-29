//! HTTP/1.1 over Tokio TCP or rustls. A request owns its connection so a
//! cancelled watch never needs to drain a response or return a socket to a pool.

use super::KubeClientConfig;
use crate::config_error;
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use rustls::{
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{self, ring, WebPkiSupportedAlgorithms},
    pki_types::{CertificateDer, ServerName, UnixTime},
    ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};
use std::{fs, io, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
};
use tokio_rustls::TlsConnector;

#[async_trait]
pub trait KubeTransport: Send + Sync {
    /// Return as soon as the response headers are available.
    async fn request(&self, method: &str, path: &str, body: &[u8]) -> Result<KubeResponse>;
}

fn network(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Network, message)
}

type Reader = BufReader<Box<dyn AsyncRead + Unpin + Send>>;

enum Framing {
    Eof,
    Length(u64),
    Chunked { remaining: u64, need_crlf: bool },
}

/// A streaming response. Custom transports can supply any Tokio reader
/// containing the decoded entity body, including a byte slice or a cursor.
pub struct KubeResponse {
    pub status: u16,
    reader: Reader,
    framing: Framing,
}

async fn line(reader: &mut Reader, limit: usize) -> Result<String> {
    let mut text = String::new();
    reader.take(limit as u64).read_line(&mut text).await?;
    if !text.ends_with("\r\n") {
        return Err(network("truncated or oversized HTTP line"));
    }
    text.truncate(text.len() - 2);
    Ok(text)
}

impl KubeResponse {
    pub fn new(status: u16, reader: impl AsyncRead + Unpin + Send + 'static) -> Self {
        Self {
            status,
            reader: BufReader::new(Box::new(reader)),
            framing: Framing::Eof,
        }
    }

    async fn from_socket(socket: impl AsyncRead + Unpin + Send + 'static) -> Result<Self> {
        let mut response = Self::new(0, socket);
        let reader = &mut response.reader;
        let status = line(reader, 8192).await?;
        let mut parts = status.split_whitespace();
        if !matches!(parts.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
            return Err(network("unsupported HTTP version"));
        }
        response.status = parts
            .next()
            .and_then(|s| s.parse().ok())
            .filter(|code| (100..600).contains(code))
            .ok_or_else(|| network("invalid HTTP status"))?;
        let mut length = None;
        let mut chunked = false;
        let mut budget = 64 * 1024;
        loop {
            let header = line(reader, budget).await?;
            budget -= header.len() + 2;
            if header.is_empty() {
                break;
            }
            let (name, value) = header
                .split_once(':')
                .ok_or_else(|| network("invalid HTTP header"))?;
            if name.eq_ignore_ascii_case("content-length") {
                if length.is_some() {
                    return Err(network("duplicate Content-Length"));
                }
                length = Some(
                    value
                        .trim()
                        .parse::<u64>()
                        .map_err(|_| network("invalid Content-Length"))?,
                );
            } else if name.eq_ignore_ascii_case("transfer-encoding") {
                if chunked || !value.trim().eq_ignore_ascii_case("chunked") {
                    return Err(network("unsupported Transfer-Encoding"));
                }
                chunked = true;
            }
        }
        response.framing = match (chunked, length) {
            (true, Some(_)) => return Err(network("ambiguous HTTP body framing")),
            _ if matches!(response.status, 204 | 304) => Framing::Length(0),
            (true, _) => Framing::Chunked {
                remaining: 0,
                need_crlf: false,
            },
            (_, Some(n)) => Framing::Length(n),
            _ => Framing::Eof,
        };
        Ok(response)
    }

    /// Decode HTTP chunks incrementally. A watch record can cross any
    /// number of chunks, and a single chunk can contain multiple records.
    pub async fn read(&mut self, buf: &mut [u8]) -> Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        let remaining = match &mut self.framing {
            Framing::Eof => return Ok(self.reader.read(buf).await?),
            Framing::Length(0) => return Ok(0),
            Framing::Length(n) => n,
            Framing::Chunked {
                remaining,
                need_crlf,
            } => {
                if *remaining == 0 {
                    if *need_crlf && !line(&mut self.reader, 2).await?.is_empty() {
                        return Err(network("invalid HTTP chunk terminator"));
                    }
                    let header = line(&mut self.reader, 8192).await?;
                    let size = header.split(';').next().unwrap().trim();
                    *remaining = u64::from_str_radix(size, 16)
                        .map_err(|_| network("invalid HTTP chunk size"))?;
                    if *remaining == 0 {
                        // No reuse of the connection, so trailers can be discarded.
                        self.framing = Framing::Length(0);
                        return Ok(0);
                    }
                    *need_crlf = true;
                }
                remaining
            }
        };
        let limit = (*remaining).min(buf.len() as u64) as usize;
        let n = self.reader.read(&mut buf[..limit]).await?;
        if n == 0 {
            return Err(network("truncated HTTP response"));
        }
        *remaining -= n as u64;
        Ok(n)
    }

    pub async fn into_bytes(mut self) -> Result<Vec<u8>> {
        let mut buf = [0; 8192];
        let mut bytes = vec![];
        loop {
            let n = self.read(&mut buf).await?;
            if n == 0 {
                return Ok(bytes);
            }
            if bytes.len() + n > 64 * 1024 * 1024 {
                return Err(network("Kubernetes response exceeds 64 MiB"));
            }
            bytes.extend_from_slice(&buf[..n]);
        }
    }
}

struct Endpoint {
    authority: String,
    host: String,
    port: u16,
    prefix: String,
    https: bool,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self> {
        let invalid = || config_error("invalid Kubernetes server URL");
        let (scheme, rest) = url.split_once("://").ok_or_else(invalid)?;
        let https = match scheme {
            "http" => false,
            "https" => true,
            _ => return Err(invalid()),
        };
        if !rest.bytes().all(|b| b.is_ascii_graphic()) || rest.contains(['?', '#', '@', '\\']) {
            return Err(invalid());
        }
        let (authority, prefix) = rest.split_at(rest.find('/').unwrap_or(rest.len()));
        let (host, tail) = if let Some(ip) = authority.strip_prefix('[') {
            let (ip, tail) = ip.split_once(']').ok_or_else(invalid)?;
            ip.parse::<std::net::Ipv6Addr>().map_err(|_| invalid())?;
            (ip, tail)
        } else {
            authority.split_at(authority.find(':').unwrap_or(authority.len()))
        };
        if host.is_empty() || ServerName::try_from(host).is_err() {
            return Err(invalid());
        }
        let port = if tail.is_empty() {
            if https {
                443
            } else {
                80
            }
        } else {
            tail.strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .filter(|&p| p != 0)
                .ok_or_else(invalid)?
        };
        Ok(Self {
            authority: authority.into(),
            host: host.into(),
            port,
            prefix: prefix.trim_end_matches('/').into(),
            https,
        })
    }
}

pub struct RustlsKubeTransport {
    endpoint: Endpoint,
    token: Option<String>,
    tls: Option<TlsConnector>,
}

impl RustlsKubeTransport {
    pub fn new(config: &KubeClientConfig) -> Result<Self> {
        let endpoint = Endpoint::parse(&config.server)?;
        if config
            .bearer_token
            .as_ref()
            .is_some_and(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(config_error("invalid bearer token"));
        }
        let tls = if endpoint.https {
            Some(TlsConnector::from(Arc::new(tls_config(config)?)))
        } else {
            if config.client_certificate_pem.is_some() || config.client_key_pem.is_some() {
                return Err(config_error("client certificates require HTTPS"));
            }
            None
        };
        Ok(Self {
            endpoint,
            token: config.bearer_token.clone(),
            tls,
        })
    }

    async fn exchange(
        &self,
        mut socket: impl AsyncRead + AsyncWrite + Unpin + Send + 'static,
        method: &str,
        path: &str,
        body: &[u8],
    ) -> Result<KubeResponse> {
        let mut headers = format!(
            "{method} {}{path} HTTP/1.1\r\nHost: {}\r\nAccept: application/json\r\nConnection: close\r\n",
            self.endpoint.prefix, self.endpoint.authority
        );
        if let Some(token) = &self.token {
            headers.push_str(&format!("Authorization: Bearer {token}\r\n"));
        }
        if !body.is_empty() {
            headers.push_str("Content-Type: application/json\r\n");
        }
        headers.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
        socket.write_all(headers.as_bytes()).await?;
        socket.write_all(body).await?;
        socket.flush().await?;
        KubeResponse::from_socket(socket).await
    }
}

#[async_trait]
impl KubeTransport for RustlsKubeTransport {
    async fn request(&self, method: &str, path: &str, body: &[u8]) -> Result<KubeResponse> {
        if !matches!(method, "GET" | "POST" | "PUT" | "DELETE")
            || !path.starts_with('/')
            || !path.bytes().all(|b| b.is_ascii_graphic())
        {
            return Err(config_error("invalid API request target or method"));
        }
        let socket = TcpStream::connect((self.endpoint.host.as_str(), self.endpoint.port)).await?;
        if let Some(tls) = &self.tls {
            let name = ServerName::try_from(self.endpoint.host.clone())
                .map_err(|_| config_error("invalid TLS server name"))?;
            self.exchange(tls.connect(name, socket).await?, method, path, body)
                .await
        } else {
            self.exchange(socket, method, path, body).await
        }
    }
}

fn certs(mut pem: &[u8]) -> Result<Vec<CertificateDer<'static>>> {
    let certs = rustls_pemfile::certs(&mut pem)
        .collect::<io::Result<Vec<_>>>()
        .map_err(|_| config_error("invalid PEM certificate"))?;
    if certs.is_empty() {
        return Err(config_error("missing PEM certificate"));
    }
    Ok(certs)
}

// Select the workspace's ring provider locally, without changing the
// process-wide provider of an application embedding this library.
pub(crate) fn ring_provider() -> Arc<crypto::CryptoProvider> {
    #[allow(
        deprecated,
        reason = "ring is the only provider enabled by this workspace"
    )]
    Arc::new(ring::default_provider())
}

fn tls_config(config: &KubeClientConfig) -> Result<ClientConfig> {
    let provider = ring_provider();
    let algorithms = provider.signature_verification_algorithms;
    let mut roots = RootCertStore::empty();
    if let Some(ca) = &config.ca_pem {
        for cert in certs(ca)? {
            roots
                .add(cert)
                .map_err(|_| config_error("invalid CA certificate"))?;
        }
    } else if !config.insecure_skip_tls_verify {
        let bundle = std::env::var_os("SSL_CERT_FILE")
            .map(std::path::PathBuf::from)
            .or_else(|| {
                [
                    "/etc/ssl/certs/ca-certificates.crt",
                    "/etc/pki/tls/certs/ca-bundle.crt",
                    "/etc/ssl/cert.pem",
                ]
                .into_iter()
                .map(std::path::PathBuf::from)
                .find(|p| p.is_file())
            })
            .ok_or_else(|| config_error("no system CA bundle, configure certificate-authority"))?;
        let (valid, _) = roots.add_parsable_certificates(certs(&fs::read(bundle)?)?);
        if valid == 0 {
            return Err(config_error("empty system CA bundle"));
        }
    }
    let builder = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| config_error(e.to_string()))?;
    let builder = if config.insecure_skip_tls_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(TestServerVerifier(algorithms)))
    } else {
        builder.with_root_certificates(roots)
    };
    match (&config.client_certificate_pem, &config.client_key_pem) {
        (None, None) => Ok(builder.with_no_client_auth()),
        (Some(chain), Some(pem)) => {
            let key = rustls_pemfile::private_key(&mut pem.as_slice())
                .map_err(|_| config_error("invalid PEM private key"))?
                .ok_or_else(|| config_error("missing PEM private key"))?;
            builder
                .with_client_auth_cert(certs(chain)?, key)
                .map_err(|_| config_error("invalid client certificate or mismatched private key"))
        }
        _ => Err(config_error(
            "both client certificate and private key are required",
        )),
    }
}

// Explicit test-only opt-in skips the trust chain and DNS checks. The peer
// must still prove possession of its certificate key during the handshake.
#[derive(Debug)]
struct TestServerVerifier(WebPkiSupportedAlgorithms);

impl ServerCertVerifier for TestServerVerifier {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        crypto::verify_tls12_signature(message, cert, signature, &self.0)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
        crypto::verify_tls13_signature(message, cert, signature, &self.0)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.supported_schemes()
    }
}
