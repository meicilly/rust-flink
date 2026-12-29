//! Bounded HTTP/1.1 transport shared by the YARN protocols and token service.
//! Each attempt uses a fresh socket. No URLs or server payloads enter errors.
use super::{rpc, tls::TlsSettings, YarnClientTransportConfig, YarnTlsConfig};
use crate::{config_error, DelegationTokenProvider, YarnSecurityConfig};
use flink_filesystems::crypto::percent_encode;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::{
    io,
    net::Ipv6Addr,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::{
    io::{
        AsyncBufRead, AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt,
        BufReader,
    },
    net::TcpStream,
    sync::OnceCell,
    time::{sleep, timeout},
};

const MAX_HEADERS: u64 = 64 * 1024;
const MAX_BODY: u64 = 32 * 1024 * 1024;

pub(crate) fn decode<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    serde_json::from_slice(bytes).map_err(|e| {
        RhError::new(
            ErrorCode::Serialization,
            format!(
                "invalid YARN JSON at line {}, column {}",
                e.line(),
                e.column()
            ),
        )
    })
}

#[derive(Clone)]
struct Endpoint {
    https: bool,
    authority: String,
    host: String,
    port: u16,
    prefix: String,
}

impl Endpoint {
    fn parse(url: &str) -> Result<Self> {
        let (https, url) = match url.split_once("://") {
            Some(("http", url)) => (false, url),
            Some(("https", url)) => (true, url),
            _ => {
                return Err(config_error(
                    "expected an http:// or https:// YARN endpoint",
                ))
            }
        };
        let (authority, prefix) = url.split_at(url.find('/').unwrap_or(url.len()));
        let invalid = || config_error("invalid YARN endpoint");
        if prefix.contains('?') || !valid_target(prefix) {
            return Err(invalid());
        }
        let (host, suffix) = if let Some(ip) = authority.strip_prefix('[') {
            let (host, suffix) = ip.split_once(']').ok_or_else(invalid)?;
            host.parse::<Ipv6Addr>().map_err(|_| invalid())?;
            (host, suffix)
        } else {
            let (host, suffix) = authority.split_at(authority.find(':').unwrap_or(authority.len()));
            if host.is_empty()
                || !host
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
            {
                return Err(invalid());
            }
            (host, suffix)
        };
        let port = if suffix.is_empty() {
            if https {
                443
            } else {
                80
            }
        } else {
            suffix
                .strip_prefix(':')
                .and_then(|v| v.parse::<u16>().ok())
                .filter(|&port| port > 0)
                .ok_or_else(invalid)?
        };
        Ok(Self {
            https,
            authority: authority.into(),
            host: host.into(),
            port,
            prefix: prefix.trim_end_matches('/').into(),
        })
    }

    fn same_origin(&self, other: &Self) -> bool {
        self.https == other.https
            && self.port == other.port
            && self.host.eq_ignore_ascii_case(&other.host)
    }

    fn redirect(&self, path: &str, location: &str) -> Result<(Self, String)> {
        let location = location.split('#').next().unwrap_or_default();
        if location.is_empty() || !valid_target(location) {
            return Err(rpc("invalid YARN redirect"));
        }
        let (path, _) = path.split_once('?').unwrap_or((path, ""));
        let absolute = location
            .strip_prefix("//")
            .map(|url| (if self.https { "https" } else { "http" }, url))
            .or_else(|| {
                location
                    .split_once("://")
                    .filter(|(scheme, _)| matches!(*scheme, "http" | "https"))
            });
        if let Some((scheme, url)) = absolute {
            if self.https && scheme == "http" {
                return Err(rpc("refusing HTTPS to HTTP YARN redirect"));
            }
            let (authority, target) = url.split_at(url.find(['/', '?']).unwrap_or(url.len()));
            let endpoint = Self::parse(&format!("{scheme}://{authority}"))?;
            let target = if target.starts_with('/') {
                target.to_owned()
            } else {
                format!("{path}{target}")
            };
            return Ok((endpoint, target));
        }
        let target = if location.starts_with('/') {
            location.to_owned()
        } else if location.starts_with('?') {
            format!("{path}{location}")
        } else {
            if location.split('/').next().unwrap_or_default().contains(':') {
                return Err(rpc("unsupported YARN redirect scheme"));
            }
            let parent = path.rsplit_once('/').map_or("", |(p, _)| p);
            format!("{parent}/{location}")
        };
        Ok((self.clone(), target))
    }
}

fn valid_target(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_graphic() && !matches!(b, b'#' | b'\\'))
}

fn authenticated_path(path: &str, token: Option<&str>) -> String {
    // A standby may copy the original query into Location. Always use the
    // provider's current token, even if renewal happened during the redirect.
    let (base, query) = path.split_once('?').unwrap_or((path, ""));
    let mut target = base.to_owned();
    let mut separator = '?';
    for pair in query.split('&').filter(|p| !p.is_empty()) {
        if pair.split('=').next() != Some("delegation") {
            target.push(separator);
            target.push_str(pair);
            separator = '&';
        }
    }
    if let Some(token) = token {
        target.push(separator);
        target.push_str("delegation=");
        target.push_str(&percent_encode(token));
    }
    target
}

#[derive(Clone)]
pub(crate) struct Transport {
    config: Arc<YarnClientTransportConfig>,
    endpoints: Arc<[Endpoint]>,
    preferred: Arc<AtomicUsize>,
    provider: Option<Arc<dyn DelegationTokenProvider>>,
    tls: Arc<OnceCell<TlsSettings>>,
}

impl Transport {
    pub(crate) fn new(config: YarnClientTransportConfig) -> Result<Self> {
        if config.rm_endpoints.is_empty() {
            return Err(config_error("at least one YARN RM endpoint is required"));
        }
        let endpoints = config
            .rm_endpoints
            .iter()
            .map(|url| Endpoint::parse(url))
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            endpoints: endpoints.into(),
            ..Self::for_nodes(config)?
        })
    }

    pub(crate) fn for_nodes(config: YarnClientTransportConfig) -> Result<Self> {
        if config.connect_timeout_ms == 0 || config.read_timeout_ms == 0 {
            return Err(config_error("YARN HTTP timeouts must be positive"));
        }
        Ok(Self {
            config: Arc::new(config),
            endpoints: Arc::from([]),
            preferred: Arc::default(),
            provider: None,
            tls: Arc::default(),
        })
    }

    pub(crate) fn with_tls(mut self, tls: YarnTlsConfig) -> Result<Self> {
        self.tls = Arc::new(OnceCell::new_with(Some(tls.build()?)));
        Ok(self)
    }

    pub(crate) fn with_provider(mut self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        self.provider = Some(provider);
        self
    }

    pub(super) fn node_transport(&self) -> Self {
        Self {
            endpoints: Arc::from([]),
            preferred: Arc::default(),
            ..self.clone()
        }
    }

    pub(crate) async fn request(
        &self,
        method: &str,
        path: &str,
        body: Option<Value>,
    ) -> Result<Vec<u8>> {
        self.send(&self.endpoints, method, path, body, None).await
    }

    pub(crate) async fn token_request(
        &self,
        path: &str,
        body: Option<Value>,
        renewal: Option<&str>,
    ) -> Result<Vec<u8>> {
        self.send(&self.endpoints, "POST", path, body, renewal)
            .await
    }

    pub(crate) async fn node_request(&self, node: &str, path: &str, body: Value) -> Result<()> {
        let url = if node.contains("://") {
            node.to_owned()
        } else {
            format!("http://{node}")
        };
        let endpoint = Endpoint::parse(&url)?;
        self.send(&[endpoint], "POST", path, Some(body), None)
            .await?;
        Ok(())
    }

    async fn send(
        &self,
        endpoints: &[Endpoint],
        method: &str,
        path: &str,
        body: Option<Value>,
        renewal: Option<&str>,
    ) -> Result<Vec<u8>> {
        // Launch specs can contain credentials even on an anonymous connection.
        let carries_credentials = renewal.is_some()
            || body.as_ref().is_some_and(|value| {
                value.pointer("/am-container-spec/credentials").is_some()
                    || value.pointer("/launchContext/credentials").is_some()
            });
        let body = body.map(|value| value.to_string()).unwrap_or_default();
        let mut redirects = 0;
        let mut last = rpc("no YARN endpoint available");
        for round in 0..=self.config.max_retries {
            if round > 0 {
                sleep(Duration::from_millis(self.config.retry_backoff_ms)).await;
            }
            let first = self.preferred.load(Ordering::Relaxed);
            for offset in 0..endpoints.len() {
                let mut endpoint = endpoints[(first + offset) % endpoints.len()].clone();
                let mut target = format!("{}{path}", endpoint.prefix);
                loop {
                    let auth = match &self.provider {
                        Some(provider) => provider.credentials().await?,
                        None => YarnSecurityConfig::default(),
                    };
                    auth.ensure_valid()?;
                    if (auth.spnego_token.is_some()
                        || auth.delegation_token.is_some()
                        || self
                            .tls
                            .get()
                            .is_some_and(TlsSettings::requires_trusted_origin)
                        || carries_credentials)
                        && !endpoints.iter().any(|e| e.same_origin(&endpoint))
                    {
                        return Err(rpc(
                            "refusing to send credentials to an unconfigured YARN redirect",
                        ));
                    }
                    let request = Request {
                        method,
                        target: &target,
                        body: &body,
                        auth: &auth,
                        renewal,
                    };
                    let response = match self.exchange(&endpoint, request).await {
                        Ok(response) => response,
                        Err(e) if e.code() == ErrorCode::Network => {
                            last = e;
                            break;
                        }
                        Err(e) => return Err(e),
                    };
                    match response.status {
                        200..=299 => {
                            if let Some(active) =
                                endpoints.iter().position(|e| e.same_origin(&endpoint))
                            {
                                self.preferred.store(active, Ordering::Relaxed);
                            }
                            return Ok(response.body);
                        }
                        302 | 307 => {
                            if redirects >= self.config.max_redirects {
                                return Err(rpc("YARN HTTP redirect limit exceeded"));
                            }
                            redirects += 1;
                            let location = response
                                .location
                                .ok_or_else(|| rpc("missing YARN redirect location"))?;
                            (endpoint, target) = endpoint.redirect(&target, &location)?;
                        }
                        status @ (408 | 429 | 500 | 502 | 503 | 504) => {
                            last = rpc(format!("YARN {method} failed with HTTP {status}"));
                            break;
                        }
                        status => {
                            return Err(rpc(format!("YARN {method} failed with HTTP {status}")))
                        }
                    }
                }
            }
        }
        Err(last)
    }

    async fn exchange(&self, endpoint: &Endpoint, request: Request<'_>) -> Result<Response> {
        let connect = Duration::from_millis(self.config.connect_timeout_ms);
        let io = Duration::from_millis(self.config.read_timeout_ms);
        let socket = TcpStream::connect((endpoint.host.as_str(), endpoint.port));
        if endpoint.https {
            // Plain HTTP clients never need a CA bundle. Load system roots only
            // once, including when the first HTTPS hop is a redirect.
            let tls = self
                .tls
                .get_or_try_init(|| async {
                    tokio::task::spawn_blocking(|| YarnTlsConfig::default().build())
                        .await
                        .map_err(|_| config_error("cannot load YARN TLS roots"))?
                })
                .await?;
            let name = tls.name(&endpoint.host)?;
            let stream = timeout(connect, async {
                let socket = socket.await.map_err(io_error)?;
                tls.connector
                    .connect(name, socket)
                    .await
                    .map_err(|_| network("TLS handshake failed"))
            })
            .await
            .map_err(|_| network("TLS connect timeout"))??;
            timeout(io, request.exchange(stream, &endpoint.authority)).await
        } else {
            let stream = timeout(connect, socket)
                .await
                .map_err(|_| network("connect timeout"))?
                .map_err(io_error)?;
            timeout(io, request.exchange(stream, &endpoint.authority)).await
        }
        .map_err(|_| network("read/write timeout"))?
    }
}

fn network(message: &str) -> RhError {
    RhError::new(ErrorCode::Network, format!("YARN HTTP {message}"))
}

fn io_error(e: io::Error) -> RhError {
    network(&e.kind().to_string())
}

struct Request<'a> {
    method: &'a str,
    target: &'a str,
    body: &'a str,
    auth: &'a YarnSecurityConfig,
    renewal: Option<&'a str>,
}

impl Request<'_> {
    async fn exchange(
        self,
        mut stream: impl AsyncRead + AsyncWrite + Unpin,
        host: &str,
    ) -> Result<Response> {
        stream
            .write_all(self.head(host).as_bytes())
            .await
            .map_err(io_error)?;
        stream
            .write_all(self.body.as_bytes())
            .await
            .map_err(io_error)?;
        stream.flush().await.map_err(io_error)?;
        read_response(&mut BufReader::new(stream)).await
    }

    fn head(&self, host: &str) -> String {
        let target = authenticated_path(self.target, self.auth.delegation_token.as_deref());
        let mut head = format!(
            "{} {target} HTTP/1.1\r\nHost: {host}\r\nAccept: application/json\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.method, self.body.len(),
        );
        if let Some(auth) = self.auth.authorization() {
            head.push_str(&format!("Authorization: {auth}\r\n"));
        }
        if let Some(token) = &self.auth.delegation_token {
            head.push_str(&format!("X-Hadoop-Delegation-Token: {token}\r\n"));
        }
        if let Some(token) = self.renewal {
            head.push_str(&format!("Hadoop-YARN-RM-Delegation-Token: {token}\r\n"));
        }
        head.push_str("\r\n");
        head
    }
}

#[derive(Default)]
struct Response {
    status: u16,
    location: Option<String>,
    body: Vec<u8>,
}

async fn line(reader: &mut (impl AsyncBufRead + Unpin), budget: &mut u64) -> Result<String> {
    let mut bytes = Vec::new();
    let n = reader
        .take(*budget)
        .read_until(b'\n', &mut bytes)
        .await
        .map_err(io_error)?;
    *budget -= n as u64;
    if !bytes.ends_with(b"\r\n") {
        return Err(if *budget == 0 {
            rpc("oversized YARN HTTP headers")
        } else {
            network("truncated HTTP response")
        });
    }
    bytes.truncate(n - 2);
    String::from_utf8(bytes).map_err(|_| rpc("invalid YARN HTTP header"))
}

async fn read_response(reader: &mut (impl AsyncBufRead + Unpin)) -> Result<Response> {
    let mut budget = MAX_HEADERS;
    loop {
        let status = line(reader, &mut budget).await?;
        let mut parts = status.split_ascii_whitespace();
        if !matches!(parts.next(), Some("HTTP/1.0" | "HTTP/1.1")) {
            return Err(rpc("invalid YARN HTTP version"));
        }
        let status = parts
            .next()
            .and_then(|s| s.parse::<u16>().ok())
            .filter(|s| (100..600).contains(s))
            .ok_or_else(|| rpc("invalid YARN HTTP status"))?;
        let mut response = Response {
            status,
            ..Default::default()
        };
        let mut length = None;
        let mut chunked = false;
        loop {
            let header = line(reader, &mut budget).await?;
            if header.is_empty() {
                break;
            }
            let (name, value) = header
                .split_once(':')
                .ok_or_else(|| rpc("malformed HTTP header"))?;
            let value = value.trim();
            match name.to_ascii_lowercase().as_str() {
                "location" if response.location.is_none() => response.location = Some(value.into()),
                "content-length" if length.is_none() && !chunked => {
                    length = Some(
                        value
                            .parse::<u64>()
                            .map_err(|_| rpc("invalid HTTP length"))?,
                    );
                }
                "transfer-encoding"
                    if length.is_none() && !chunked && value.eq_ignore_ascii_case("chunked") =>
                {
                    chunked = true
                }
                "location" | "content-length" | "transfer-encoding" => {
                    return Err(rpc("ambiguous or unsupported HTTP headers"))
                }
                _ => {}
            }
        }
        if status < 200 {
            continue;
        }
        if !(200..300).contains(&status) || status == 204 {
            return Ok(response);
        }
        if chunked {
            loop {
                let size = line(reader, &mut budget).await?;
                let size =
                    u64::from_str_radix(size.split(';').next().unwrap_or_default().trim(), 16)
                        .map_err(|_| rpc("invalid HTTP chunk length"))?;
                if size == 0 {
                    while !line(reader, &mut budget).await?.is_empty() {}
                    break;
                }
                read_bytes(reader, &mut response.body, size).await?;
                if !line(reader, &mut budget).await?.is_empty() {
                    return Err(rpc("missing HTTP chunk terminator"));
                }
            }
        } else if let Some(size) = length {
            read_bytes(reader, &mut response.body, size).await?;
        } else {
            reader
                .take(MAX_BODY + 1)
                .read_to_end(&mut response.body)
                .await
                .map_err(io_error)?;
            if response.body.len() as u64 > MAX_BODY {
                return Err(rpc("oversized YARN HTTP body"));
            }
        }
        return Ok(response);
    }
}

async fn read_bytes(
    reader: &mut (impl AsyncRead + Unpin),
    body: &mut Vec<u8>,
    size: u64,
) -> Result<()> {
    if size > MAX_BODY - body.len() as u64 {
        return Err(rpc("oversized YARN HTTP body"));
    }
    if reader
        .take(size)
        .read_to_end(body)
        .await
        .map_err(io_error)? as u64
        != size
    {
        return Err(network("truncated HTTP body"));
    }
    Ok(())
}
