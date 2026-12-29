//! Bounded HTTP/1.1 framing shared by the monitor and REST client. Each
//! connection carries one exchange, with an explicit Connection: close.
use std::{borrow::Cow, fs::File, io::Read};
use tokio::{
    io::{self, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::TcpStream,
    task::spawn_blocking,
};

pub(crate) const MAX_HEADERS: usize = 16 * 1024;
const MAX_REQUEST: usize = 64 * 1024;
// Match the cluster submission listener without raising the limit for controls.
const MAX_JOB_GRAPH: usize = 8 * 1024 * 1024;

pub(crate) struct Request {
    pub method: String,
    pub target: String,
    pub body: Vec<u8>,
    pub has_accept: bool,
    pub content_type: Option<String>,
    pub content_disposition: Option<String>,
}

/// Split the request target without losing the original API namespace.
pub(crate) fn path_and_query(target: &str) -> (&str, &str) {
    target.split_once('?').unwrap_or((target, ""))
}

/// Accept the same REST endpoints with and without a version prefix.
pub(crate) fn rest_path(path: &str) -> &str {
    path.strip_prefix("/v1")
        .filter(|p| p.starts_with('/'))
        .unwrap_or(path)
}

/// A response with a known length, including files that have not been read yet.
pub(crate) enum ResponseBody {
    /// Serialized REST responses or embedded fallback assets.
    Bytes(Cow<'static, [u8]>),
    /// Open file and its length at the time the response was prepared.
    File(File, u64),
}

impl ResponseBody {
    /// Content-Length for both GET and HEAD.
    pub(crate) fn len(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::File(_, length) => *length,
        }
    }

    /// Reuse one bounded buffer and let socket backpressure pace disk reads.
    pub(crate) async fn write_to(self, socket: &mut TcpStream) -> io::Result<()> {
        match self {
            Self::Bytes(bytes) => socket.write_all(&bytes).await,
            Self::File(mut file, mut remaining) => {
                let mut buffer = vec![0; remaining.min(64 * 1024) as usize];
                while remaining > 0 {
                    buffer.truncate(remaining.min(buffer.len() as u64) as usize);
                    (file, buffer) = spawn_blocking(move || {
                        file.read_exact(&mut buffer)?;
                        Ok::<_, io::Error>((file, buffer))
                    })
                    .await??;
                    socket.write_all(&buffer).await?;
                    remaining -= buffer.len() as u64;
                }
                Ok(())
            }
        }
    }
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Malformed HTTP message")
}

fn too_large() -> io::Error {
    io::Error::new(io::ErrorKind::FileTooLarge, "HTTP body too large")
}

fn token(text: &str) -> bool {
    !text.is_empty()
        && text
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
}

fn header(line: &str) -> io::Result<(&str, &str)> {
    let (key, value) = line.split_once(':').ok_or_else(malformed)?;
    if !token(key) || value.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
        return Err(malformed());
    }
    Ok((key, value.trim_matches([' ', '\t'])))
}

#[derive(Default)]
struct Headers {
    length: Option<usize>,
    chunked: bool,
    host: bool,
    expect_continue: bool,
    has_accept: bool,
    content_type: Option<String>,
    content_disposition: Option<String>,
}

struct Reader<'a> {
    input: BufReader<&'a mut TcpStream>,
    remaining: usize,
}

impl<'a> Reader<'a> {
    fn new(socket: &'a mut TcpStream) -> Self {
        Self {
            input: BufReader::new(socket),
            remaining: MAX_HEADERS,
        }
    }

    // One budget covers the start line, headers, chunk metadata and trailers.
    async fn line(&mut self) -> io::Result<String> {
        let mut line = String::new();
        let count = (&mut self.input)
            .take(self.remaining as u64)
            .read_line(&mut line)
            .await?;
        self.remaining -= count;
        if !line.ends_with("\r\n") {
            return Err(malformed());
        }
        line.truncate(count - 2);
        Ok(line)
    }

    async fn headers(&mut self) -> io::Result<Headers> {
        let mut headers = Headers::default();
        loop {
            let line = self.line().await?;
            if line.is_empty() {
                break;
            }
            let (key, value) = header(&line)?;
            match key.to_ascii_lowercase().as_str() {
                "accept" => headers.has_accept = true,
                "content-type" | "content-disposition" => {
                    let field = if key.eq_ignore_ascii_case("content-type") {
                        &mut headers.content_type
                    } else {
                        &mut headers.content_disposition
                    };
                    if field.replace(value.to_owned()).is_some() {
                        return Err(malformed());
                    }
                }
                "host" => {
                    if headers.host || value.is_empty() || value.contains([' ', '\t', ',']) {
                        return Err(malformed());
                    }
                    headers.host = true;
                }
                "content-length" => {
                    if headers.length.is_some() || !value.bytes().all(|c| c.is_ascii_digit()) {
                        return Err(malformed());
                    }
                    headers.length = Some(value.parse().map_err(|_| malformed())?);
                }
                "transfer-encoding" => {
                    if headers.chunked || !value.eq_ignore_ascii_case("chunked") {
                        return Err(malformed());
                    }
                    headers.chunked = true;
                }
                "expect" if value.eq_ignore_ascii_case("100-continue") => {
                    headers.expect_continue = true
                }
                "expect" => {
                    return Err(io::Error::new(
                        io::ErrorKind::Unsupported,
                        "Unsupported expectation",
                    ))
                }
                _ => {}
            }
        }
        if headers.chunked && headers.length.is_some() {
            return Err(malformed());
        }
        Ok(headers)
    }

    async fn body(
        &mut self,
        headers: &Headers,
        limit: usize,
        until_close: bool,
    ) -> io::Result<Vec<u8>> {
        if headers.length.is_some_and(|len| len > limit) {
            return Err(too_large());
        }
        if !until_close && headers.expect_continue && (headers.chunked || headers.length > Some(0))
        {
            self.input
                .get_mut()
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .await?;
        }
        if headers.chunked {
            return self.chunks(limit).await;
        }
        if let Some(length) = headers.length {
            let mut bytes = vec![0; length];
            self.input.read_exact(&mut bytes).await?;
            return Ok(bytes);
        }
        let mut bytes = Vec::new();
        if until_close {
            (&mut self.input)
                .take((limit as u64).saturating_add(1))
                .read_to_end(&mut bytes)
                .await?;
            if bytes.len() > limit {
                return Err(too_large());
            }
        }
        Ok(bytes)
    }

    async fn chunks(&mut self, limit: usize) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        loop {
            let line = self.line().await?;
            let size = line.split(';').next().unwrap();
            if !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(malformed());
            }
            let size = usize::from_str_radix(size, 16).map_err(|_| malformed())?;
            if size == 0 {
                loop {
                    let trailer = self.line().await?;
                    if trailer.is_empty() {
                        return Ok(bytes);
                    }
                    header(&trailer)?;
                }
            }
            let offset = bytes.len();
            if size > limit - offset {
                return Err(too_large());
            }
            bytes.resize(offset + size, 0);
            self.input.read_exact(&mut bytes[offset..]).await?;
            if self.input.read_u16().await? != u16::from_be_bytes(*b"\r\n") {
                return Err(malformed());
            }
        }
    }
}

pub(crate) async fn read_request(socket: &mut TcpStream) -> io::Result<Request> {
    let mut reader = Reader::new(socket);
    let start = reader.line().await?;
    let mut fields = start.split(' ');
    let method = fields.next().ok_or_else(malformed)?;
    let target = fields.next().ok_or_else(malformed)?;
    if !token(method)
        || !target.starts_with('/')
        || target.contains('#')
        || target.bytes().any(|b| b.is_ascii_control())
        || fields.next() != Some("HTTP/1.1")
        || fields.next().is_some()
    {
        return Err(malformed());
    }
    let headers = reader.headers().await?;
    if !headers.host {
        return Err(malformed());
    }
    let limit = match (method, rest_path(path_and_query(target).0)) {
        ("POST", "/jobs" | "/jobs/submit" | "/jars/upload") => MAX_JOB_GRAPH,
        _ => MAX_REQUEST,
    };
    let body = reader.body(&headers, limit, false).await?;
    Ok(Request {
        method: method.into(),
        target: target.into(),
        body,
        has_accept: headers.has_accept,
        content_type: headers.content_type,
        content_disposition: headers.content_disposition,
    })
}

/// Read a final HTTP response without waiting for EOF when a length or chunk
/// framing is present. The caller supplies a maximum response size in bytes.
pub async fn read_response(socket: &mut TcpStream, limit: usize) -> io::Result<(u16, Vec<u8>)> {
    let mut reader = Reader::new(socket);
    loop {
        let line = reader.line().await?;
        let mut fields = line.splitn(3, ' ');
        if !matches!(fields.next(), Some("HTTP/1.1" | "HTTP/1.0")) {
            return Err(malformed());
        }
        let code = fields.next().ok_or_else(malformed)?;
        if code.len() != 3 || !code.bytes().all(|b| b.is_ascii_digit()) {
            return Err(malformed());
        }
        let status: u16 = code.parse().map_err(|_| malformed())?;
        let headers = reader.headers().await?;
        match status {
            101 => return Err(malformed()),
            100..=199 => continue,
            204 | 304 => return Ok((status, vec![])),
            200..=599 => return Ok((status, reader.body(&headers, limit, true).await?)),
            _ => return Err(malformed()),
        }
    }
}
