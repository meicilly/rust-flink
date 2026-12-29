//! Blocking HTTP/1.1 transport. One connection per request, no implicit retries.
//! HTTPS negotiates TLS before any request headers or body are sent.

mod date;
mod tls;
pub(crate) use date::{parse_timestamp, Timestamp};
use tls::TlsClient;
pub use tls::TlsConfig;

use crate::crypto::percent_encode;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::BTreeMap,
    io::{self, BufRead, BufReader, Read, Write},
    net::{TcpStream, ToSocketAddrs},
    time::Duration,
};

pub(crate) fn config(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

pub(crate) fn error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Io, message)
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

const HEADER_LIMIT: u64 = 64 * 1024;
const MAX_REDIRECTS: usize = 5;

// Lowercase names ensure signing and transmission use the same headers.
pub(crate) type Headers = BTreeMap<&'static str, String>;

pub(crate) struct Request<'a> {
    pub method: &'static str,
    pub path: String,
    query: String,
    pub headers: Headers,
    pub body: &'a [u8],
    pub https: bool,
}

fn absolute_url(url: &str) -> Option<(bool, &str)> {
    url.strip_prefix("https://")
        .map(|rest| (true, rest))
        .or_else(|| url.strip_prefix("http://").map(|rest| (false, rest)))
}

impl<'a> Request<'a> {
    pub fn new(
        method: &'static str,
        endpoint: &str,
        path: &str,
        query: &[(&str, &str)],
        body: &'a [u8],
    ) -> Result<Self> {
        let (https, endpoint) = absolute_url(endpoint)
            .ok_or_else(|| config("expected an http:// or https:// endpoint"))?;
        if endpoint.contains(['?', '#']) {
            return Err(config("endpoint must not contain a query or fragment"));
        }
        let (authority, base) = endpoint.split_at(endpoint.find('/').unwrap_or(endpoint.len()));
        host_port(authority, https)?;
        let path = format!("{}{path}", base.trim_end_matches('/'));
        let query = query
            .iter()
            .map(|&(name, value)| {
                let name = percent_encode(name);
                if value.is_empty() && matches!(name.as_str(), "uploads" | "delete") {
                    name
                } else {
                    format!("{name}={}", percent_encode(value))
                }
            })
            .collect::<Vec<_>>()
            .join("&");
        Ok(Self {
            method,
            path,
            query,
            headers: Headers::from([("host", authority.to_owned())]),
            body,
            https,
        })
    }

    pub fn virtual_host(&mut self, bucket: &str) {
        self.headers
            .insert("host", format!("{}.{}", bucket, self.headers["host"]));
    }

    /// Sort after encoding. AWS includes '=' on valueless subresources.
    pub fn canonical_query(&self, aws: bool) -> String {
        let mut params = self
            .query
            .split_terminator('&')
            .map(|pair| {
                let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
                (key, value)
            })
            .collect::<Vec<_>>();
        params.sort_unstable();
        params
            .into_iter()
            .map(|(key, value)| {
                if aws || !value.is_empty() {
                    format!("{key}={value}")
                } else {
                    key.to_owned()
                }
            })
            .collect::<Vec<_>>()
            .join("&")
    }

    /// Keep the redirect target byte-for-byte intact when it already supplies
    /// its own credential, including any escaping chosen by the server.
    pub fn add_query_if_missing(&mut self, key: &str, value: &str) {
        if self.query.split('&').any(|pair| {
            pair.split_once('=')
                .map_or(pair, |(name, _)| name)
                .eq_ignore_ascii_case(key)
        }) {
            return;
        }
        if !self.query.is_empty() {
            self.query.push('&');
        }
        self.query
            .push_str(&format!("{key}={}", percent_encode(value)));
    }

    fn redirect(&mut self, location: &str, allow_http: bool) -> Result<()> {
        let location = location.split('#').next().unwrap_or_default();
        let url = absolute_url(location)
            .or_else(|| location.strip_prefix("//").map(|rest| (self.https, rest)));
        let target = if let Some((https, url)) = url {
            if self.https && !https && !allow_http {
                return Err(config("refusing HTTPS to HTTP redirect"));
            }
            let (host, target) = url.split_at(url.find(['/', '?']).unwrap_or(url.len()));
            host_port(host, https)?;
            if self.https != https || !host.eq_ignore_ascii_case(&self.headers["host"]) {
                // Never carry origin credentials to another host, port or scheme.
                self.headers.retain(|key, _| *key == "content-type");
                self.headers.insert("host", host.to_owned());
            }
            self.https = https;
            if target.starts_with('/') {
                target.to_owned()
            } else {
                format!("/{target}")
            }
        } else if location.starts_with('/') {
            location.to_owned()
        } else if location.starts_with('?') {
            format!("{}{location}", self.path)
        } else if location.is_empty()
            || location.split('/').next().unwrap_or_default().contains(':')
        {
            return Err(config("invalid or unsupported HTTP redirect"));
        } else {
            let parent = self.path.rsplit_once('/').map_or("", |(parent, _)| parent);
            format!("{parent}/{location}")
        };
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        self.path = path.to_owned();
        self.query = query.to_owned();
        Ok(())
    }

    fn head(&self, expect_continue: bool) -> Result<String> {
        let mut target = self.path.clone();
        if !self.query.is_empty() {
            target.push('?');
            target.push_str(&self.query);
        }
        if !target.starts_with('/') || !target.bytes().all(|b| b.is_ascii_graphic() && b != b'#') {
            return Err(config("invalid HTTP request target"));
        }
        let mut text = format!(
            "{} {target} HTTP/1.1\r\nConnection: close\r\nContent-Length: {}\r\n",
            self.method,
            self.body.len()
        );
        if expect_continue {
            text.push_str("Expect: 100-continue\r\n");
        }
        for (name, value) in &self.headers {
            if value.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
                return Err(config(format!("invalid HTTP {name} header")));
            }
            text.push_str(&format!("{name}: {value}\r\n"));
        }
        text.push_str("\r\n");
        Ok(text)
    }
}

fn host_port(authority: &str, https: bool) -> Result<(&str, u16)> {
    let (host, suffix) = if let Some(ip) = authority.strip_prefix('[') {
        let (host, suffix) = ip
            .split_once(']')
            .ok_or_else(|| config("invalid IPv6 authority"))?;
        host.parse::<std::net::Ipv6Addr>()
            .map_err(|_| config("invalid IPv6 address"))?;
        (host, suffix)
    } else {
        let (host, suffix) = authority.split_at(authority.find(':').unwrap_or(authority.len()));
        if host.is_empty()
            || !host
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-_".contains(&b))
        {
            return Err(config("invalid HTTP host"));
        }
        (host, suffix)
    };
    // RFC 6761 reserves .invalid for names that must never resolve. Reject
    // these as invalid HTTPS endpoints before attempting a DNS lookup.
    if https
        && host
            .trim_end_matches('.')
            .rsplit('.')
            .next()
            .is_some_and(|tld| tld.eq_ignore_ascii_case("invalid"))
    {
        return Err(config("reserved .invalid HTTPS host"));
    }
    let port = if suffix.is_empty() {
        if https {
            443
        } else {
            80
        }
    } else {
        suffix
            .strip_prefix(':')
            .and_then(|s| s.parse().ok())
            .filter(|p| *p > 0)
            .ok_or_else(|| config("invalid HTTP port"))?
    };
    Ok((host, port))
}

pub(crate) struct Response {
    pub status: u16,
    pub headers: BTreeMap<String, String>,
    pub body: Vec<u8>,
}

impl Response {
    pub fn success(self, operation: &str) -> Result<Self> {
        if (200..300).contains(&self.status) {
            Ok(self)
        } else {
            // Never include URLs, auth headers or untrusted response bodies in errors.
            Err(error(format!(
                "{operation} failed with HTTP {}",
                self.status
            )))
        }
    }
}

#[derive(Clone)]
pub(crate) struct Client {
    pub connect_timeout_ms: u64,
    pub read_timeout_ms: u64,
    pub tls: Option<TlsClient>,
}

impl Default for Client {
    fn default() -> Self {
        Self {
            connect_timeout_ms: 10_000,
            read_timeout_ms: 30_000,
            tls: None,
        }
    }
}

impl Client {
    pub fn send(&self, request: Request<'_>) -> Result<Response> {
        self.send_once(&request, false)
    }

    pub fn send_with_redirects(
        &self,
        mut request: Request<'_>,
        on_redirect: impl Fn(&mut Request<'_>),
    ) -> Result<Response> {
        let allow_http = self
            .tls
            .as_ref()
            .is_some_and(|tls| tls.allow_http_redirects);
        for hop in 0..=MAX_REDIRECTS {
            // Let WebHDFS redirect before sending bytes. Direct gateways can
            // reply 100 Continue, or just wait for the body like HTTP/1.0.
            let response = self.send_once(&request, hop == 0 && !request.body.is_empty())?;
            if !matches!(response.status, 302 | 307) {
                return Ok(response);
            }
            let location = response
                .headers
                .get("location")
                .ok_or_else(|| error("missing HTTP redirect location"))?;
            request.redirect(location, allow_http)?;
            on_redirect(&mut request);
        }
        Err(error("too many HTTP redirects"))
    }

    fn send_once(&self, request: &Request<'_>, expect: bool) -> Result<Response> {
        if self.connect_timeout_ms == 0 || self.read_timeout_ms == 0 {
            return Err(config("HTTP timeouts must be positive"));
        }
        let address = host_port(&request.headers["host"], request.https)?;
        let head = request.head(expect)?;
        let network_error = |e: io::Error| {
            let transport = if request.https { "HTTPS/TLS" } else { "HTTP" };
            RhError::new(
                ErrorCode::Network,
                format!("{transport} {}: {e}", request.method),
            )
        };
        let timeout = Duration::from_millis(self.connect_timeout_ms);
        let mut connection = Err(invalid("host resolved to no addresses"));
        for addr in address.to_socket_addrs().map_err(network_error)? {
            connection = TcpStream::connect_timeout(&addr, timeout);
            if connection.is_ok() {
                break;
            }
        }
        let socket = connection.map_err(network_error)?;
        if request.https {
            let tls = match &self.tls {
                Some(tls) => tls,
                None => TlsClient::system()?,
            };
            let name = tls.server_name(address.0)?;
            let (socket, session) = tls.connect(socket, name, timeout).map_err(network_error)?;
            let stream = rustls::StreamOwned::new(session, &socket);
            self.exchange(&socket, stream, &head, request, expect)
        } else {
            self.exchange(&socket, &socket, &head, request, expect)
        }
        .map_err(network_error)
    }

    fn exchange(
        &self,
        socket: &TcpStream,
        mut stream: impl Read + Write,
        head: &str,
        request: &Request<'_>,
        expect: bool,
    ) -> io::Result<Response> {
        let timeout = Duration::from_millis(self.read_timeout_ms);
        socket.set_write_timeout(Some(timeout))?;
        stream.write_all(head.as_bytes())?;
        stream.flush()?;
        let mut reader = BufReader::new(stream);
        let mut waiting = false;
        if expect {
            socket.set_read_timeout(Some(timeout.min(Duration::from_millis(100))))?;
            // Peek at HTTP bytes, not encrypted records such as session tickets.
            match reader.fill_buf() {
                Ok(bytes) => waiting = !bytes.is_empty(),
                Err(e)
                    if matches!(
                        e.kind(),
                        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut
                    ) => {}
                Err(e) => return Err(e),
            }
        }
        socket.set_read_timeout(Some(timeout))?;
        if !waiting {
            reader.get_mut().write_all(request.body)?;
            reader.get_mut().flush()?;
        }
        for _ in 0..16 {
            let mut response = read_head(&mut reader)?;
            if (100..200).contains(&response.status) {
                if response.status == 100 && waiting {
                    reader.get_mut().write_all(request.body)?;
                    reader.get_mut().flush()?;
                    waiting = false;
                }
                continue;
            }
            if waiting && (200..300).contains(&response.status) {
                return Err(invalid(
                    "server returned success before accepting the upload",
                ));
            }
            if request.method != "HEAD" && !matches!(response.status, 204 | 304) {
                response.body = read_body(&mut reader, &response.headers)?;
            }
            return Ok(response);
        }
        Err(invalid("too many informational HTTP responses"))
    }
}

fn line(reader: &mut impl BufRead, budget: &mut u64) -> io::Result<String> {
    let mut bytes = Vec::new();
    let n = reader.take(*budget).read_until(b'\n', &mut bytes)?;
    *budget -= n as u64;
    if !bytes.ends_with(b"\r\n") {
        return Err(invalid("truncated or oversized HTTP line"));
    }
    bytes.truncate(n - 2);
    String::from_utf8(bytes).map_err(|_| invalid("non-UTF-8 HTTP line"))
}

fn read_head(reader: &mut impl BufRead) -> io::Result<Response> {
    let mut budget = HEADER_LIMIT;
    let status_line = line(reader, &mut budget)?;
    let mut parts = status_line.split_ascii_whitespace();
    if !matches!(parts.next(), Some("HTTP/1.0" | "HTTP/1.1")) {
        return Err(invalid("invalid HTTP version"));
    }
    let status = parts
        .next()
        .filter(|s| s.len() == 3)
        .and_then(|s| s.parse().ok())
        .filter(|s| (100..600).contains(s))
        .ok_or_else(|| invalid("invalid HTTP status"))?;
    let mut headers = BTreeMap::new();
    loop {
        let header = line(reader, &mut budget)?;
        if header.is_empty() {
            break;
        }
        let (key, value) = header
            .split_once(':')
            .ok_or_else(|| invalid("invalid HTTP header"))?;
        let key = key.to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "content-length" | "transfer-encoding" | "location"
        ) && headers.contains_key(&key)
        {
            return Err(invalid("ambiguous HTTP response headers"));
        }
        headers.insert(key, value.trim().to_owned());
    }
    Ok(Response {
        status,
        headers,
        body: Vec::new(),
    })
}

fn read_sized(reader: &mut impl Read, n: u64, body: &mut Vec<u8>) -> io::Result<()> {
    // Grow only as bytes arrive, never reserve an untrusted advertised length.
    if reader.take(n).read_to_end(body)? as u64 != n {
        return Err(invalid("truncated HTTP body"));
    }
    Ok(())
}

fn read_body(reader: &mut impl BufRead, headers: &BTreeMap<String, String>) -> io::Result<Vec<u8>> {
    let mut body = Vec::new();
    if let Some(encoding) = headers.get("transfer-encoding") {
        if !encoding.eq_ignore_ascii_case("chunked") || headers.contains_key("content-length") {
            return Err(invalid("unsupported or ambiguous HTTP transfer encoding"));
        }
        loop {
            let mut budget = HEADER_LIMIT;
            let size = line(reader, &mut budget)?;
            let size = size.split(';').next().unwrap_or_default().trim();
            let n =
                u64::from_str_radix(size, 16).map_err(|_| invalid("invalid HTTP chunk size"))?;
            if n == 0 {
                while !line(reader, &mut budget)?.is_empty() {}
                break;
            }
            read_sized(reader, n, &mut body)?;
            if !line(reader, &mut budget)?.is_empty() {
                return Err(invalid("invalid HTTP chunk terminator"));
            }
        }
    } else if let Some(length) = headers.get("content-length") {
        read_sized(
            reader,
            length
                .parse()
                .map_err(|_| invalid("invalid HTTP content length"))?,
            &mut body,
        )?;
    } else {
        reader.read_to_end(&mut body)?;
    }
    Ok(body)
}
