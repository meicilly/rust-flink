//! One isolated endpoint per test. HTTP/1.1 requests use Content-Length and
//! one connection per exchange. Only the headers and target are logged.
use bytes::Bytes;
use flink_filesystems::{FileStatus, FileSystem, MemoryFileSystem, Path, WriteMode};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    fmt::Write as _,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Protocol {
    WebHdfs,
    S3,
    Oss,
}

type Fields = BTreeMap<String, String>;

#[derive(Clone, Debug)]
pub struct RecordedRequest {
    pub method: String,
    pub path: String,
    pub query: Fields,
    /// HTTP field names are case-insensitive. Store them in lowercase.
    pub headers: Fields,
}

impl RecordedRequest {
    fn param(&self, name: &str) -> Option<&str> {
        self.query.get(name).map(String::as_str)
    }

    // Check the wire contract only. The mock has no signing keys.
    fn authenticated(&self, protocol: Protocol) -> bool {
        let present = |key: &str| self.headers.get(key).is_some_and(|v| !v.is_empty());
        let auth = self.headers.get("authorization").map_or("", String::as_str);
        match protocol {
            Protocol::WebHdfs => {
                self.param("delegation").is_some_and(|v| !v.is_empty()) || !auth.is_empty()
            }
            Protocol::S3 => {
                auth.starts_with("AWS4-HMAC-SHA256 ")
                    && present("x-amz-date")
                    && present("x-amz-content-sha256")
            }
            Protocol::Oss => {
                (auth.starts_with("OSS ") || auth.starts_with("OSS4-"))
                    && (present("date") || present("x-oss-date"))
            }
        }
    }
}

#[derive(Default)]
struct State {
    requests: Vec<RecordedRequest>,
    hdfs: MemoryFileSystem,
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Upload>,
}

pub struct MockServer {
    pub addr: SocketAddr,
    state: Arc<Mutex<State>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl MockServer {
    pub async fn start(protocol: Protocol) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let state = Arc::new(Mutex::new(State::default()));
        let shared = state.clone();
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::<io::Result<()>>::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    Some(done) = connections.join_next(), if !connections.is_empty() => {
                        if let Err(err) = done? {
                            // A peer may disconnect while probing the endpoint.
                            match err.kind() {
                                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                                | io::ErrorKind::UnexpectedEof => {}
                                _ => return Err(err),
                            }
                        }
                    }
                    accepted = listener.accept() => {
                        let (socket, _) = accepted?;
                        connections.spawn(serve(socket, protocol, shared.clone()));
                    }
                }
            }
            drop(listener);
            // An idle client or a partial request must not keep shutdown waiting.
            connections.shutdown().await;
            Ok(())
        });
        Ok(Self {
            addr,
            state,
            stop,
            task,
        })
    }

    pub fn requests(&self) -> Vec<RecordedRequest> {
        self.state.lock().unwrap().requests.clone()
    }

    pub async fn shutdown(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task.await?
    }
}

#[derive(Debug)]
pub struct Response {
    pub status: u16,
    pub headers: Fields,
    pub body: Bytes,
}

impl Response {
    fn new(status: u16, body: impl Into<Bytes>) -> Self {
        Self {
            status,
            headers: Fields::new(),
            body: body.into(),
        }
    }

    fn header(mut self, key: &str, value: impl Into<String>) -> Self {
        self.headers.insert(key.into(), value.into());
        self
    }

    fn json(value: Value) -> Self {
        Self::new(200, value.to_string()).header("Content-Type", "application/json")
    }

    async fn write(self, socket: &mut TcpStream, head: bool) -> io::Result<()> {
        let reason = match self.status {
            200 => "OK",
            201 => "Created",
            204 => "No Content",
            307 => "Temporary Redirect",
            400 => "Bad Request",
            403 => "Forbidden",
            404 => "Not Found",
            409 => "Conflict",
            _ => unreachable!("unexpected mock status"),
        };
        let mut message = format!("HTTP/1.1 {} {reason}\r\nConnection: close\r\n", self.status);
        if self.status != 204 {
            write!(message, "Content-Length: {}\r\n", self.body.len()).unwrap();
        }
        for (name, value) in self.headers {
            write!(message, "{name}: {value}\r\n").unwrap();
        }
        message.push_str("\r\n");
        socket.write_all(message.as_bytes()).await?;
        if !head {
            socket.write_all(&self.body).await?;
        }
        socket.shutdown().await
    }
}

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid mock HTTP message")
}

async fn read_head(socket: &mut BufReader<TcpStream>) -> io::Result<(String, Fields)> {
    let mut reader = socket.take(64 * 1024);
    let mut start = String::new();
    reader.read_line(&mut start).await?;
    let mut headers = Fields::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).await? == 0 {
            return Err(invalid());
        }
        if line == "\r\n" {
            return Ok((start, headers));
        }
        let (name, value) = line.split_once(':').ok_or_else(invalid)?;
        headers.insert(name.to_ascii_lowercase(), value.trim().into());
    }
}

// Split path and query before decoding so %26 and %3D survive inside a token.
fn decode(input: &str) -> io::Result<String> {
    let mut bytes = input.bytes();
    let mut decoded = Vec::with_capacity(input.len());
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            let mut digit = || (bytes.next()? as char).to_digit(16).map(|v| v as u8);
            decoded.push(digit().ok_or_else(invalid)? * 16 + digit().ok_or_else(invalid)?);
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).map_err(|_| invalid())
}

async fn serve(socket: TcpStream, protocol: Protocol, shared: Arc<Mutex<State>>) -> io::Result<()> {
    let mut socket = BufReader::new(socket);
    let (response, head) = match handle(&mut socket, protocol, &shared).await {
        Ok(result) => result,
        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
            (Response::new(400, "bad request"), false)
        }
        Err(e) => return Err(e),
    };
    response.write(socket.get_mut(), head).await
}

async fn handle(
    socket: &mut BufReader<TcpStream>,
    protocol: Protocol,
    shared: &Mutex<State>,
) -> io::Result<(Response, bool)> {
    let (start, headers) = read_head(socket).await?;
    let mut words = start.split_ascii_whitespace();
    let method = words.next().ok_or_else(invalid)?;
    let target = words.next().ok_or_else(invalid)?;
    if !target.starts_with('/') || headers.contains_key("transfer-encoding") {
        return Err(invalid());
    }
    let (path, params) = target.split_once('?').unwrap_or((target, ""));
    let mut query = Fields::new();
    for param in params.split('&').filter(|s| !s.is_empty()) {
        let (k, v) = param.split_once('=').unwrap_or((param, ""));
        query.insert(decode(k)?, decode(v)?);
    }
    let len = headers
        .get("content-length")
        .map_or(Ok(0), |v| v.parse::<u64>())
        .map_err(|_| invalid())?;
    let request = RecordedRequest {
        method: method.into(),
        path: decode(path)?,
        query,
        headers,
    };
    // A NameNode can send 307 before the client transmits the upload body.
    let expect = request
        .headers
        .get("expect")
        .is_some_and(|v| v.eq_ignore_ascii_case("100-continue"));
    let redirect = expect
        && protocol == Protocol::WebHdfs
        && method == "PUT"
        && request.path.starts_with("/webhdfs/v1/")
        && request.param("op") == Some("CREATE");
    let mut body = Vec::new();
    if !redirect {
        if expect {
            socket
                .get_mut()
                .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
                .await?;
        }
        socket.take(len).read_to_end(&mut body).await?;
        if body.len() as u64 != len {
            return Err(invalid());
        }
    }
    let mut state = shared.lock().unwrap();
    let response = if !request.authenticated(protocol) {
        Response::new(403, "missing or invalid credentials")
    } else if protocol == Protocol::WebHdfs {
        webhdfs(
            &state.hdfs,
            &request,
            &body,
            socket.get_ref().local_addr()?,
            target,
        )
    } else {
        state.object_store(protocol, &request, body.into())
    };
    state.requests.push(request);
    Ok((response, method == "HEAD"))
}

/// Send a single request and return the actual wire body (also for HEAD).
/// Redirects are left to the caller so the second request can be inspected.
pub async fn http_request(
    addr: SocketAddr,
    method: &str,
    target: &str,
    headers: &[(&str, &str)],
    body: &[u8],
) -> io::Result<Response> {
    timeout(Duration::from_secs(5), async {
        let mut socket = TcpStream::connect(addr).await?;
        let mut message = format!(
            "{method} {target} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\nContent-Length: {}\r\n",
            body.len()
        );
        for (name, value) in headers {
            write!(message, "{name}: {value}\r\n").unwrap();
        }
        message.push_str("\r\n");
        socket.write_all(message.as_bytes()).await?;
        let mut reader = BufReader::new(socket);
        let expect = headers.iter().any(|(k, v)| {
            k.eq_ignore_ascii_case("expect") && v.eq_ignore_ascii_case("100-continue")
        });
        if !expect {
            reader.get_mut().write_all(body).await?;
        }
        let (status, headers) = loop {
            let (line, headers) = read_head(&mut reader).await?;
            let status = line
                .split_ascii_whitespace()
                .nth(1)
                .ok_or_else(invalid)?
                .parse::<u16>()
                .map_err(|_| invalid())?;
            if status != 100 {
                break (status, headers);
            }
            reader.get_mut().write_all(body).await?;
        };
        let mut body = Vec::new();
        reader.read_to_end(&mut body).await?;
        if method != "HEAD" && status != 204 {
            let expected = headers.get("content-length").ok_or_else(invalid)?;
            if expected.parse::<usize>().map_err(|_| invalid())? != body.len() {
                return Err(invalid());
            }
        }
        Ok(Response {
            status,
            headers,
            body: body.into(),
        })
    })
    .await?
}

fn file_status(status: &FileStatus, suffix: &str) -> Value {
    json!({
        "pathSuffix": suffix,
        "type": if status.is_dir { "DIRECTORY" } else { "FILE" },
        "length": status.len,
        "modificationTime": status.modified_time_ms,
        "accessTime": 0,
        "blockSize": if status.is_dir { 0 } else { 134217728 },
        "replication": if status.is_dir { 0 } else { 1 },
        "owner": "flink",
        "group": "users",
        "permission": if status.is_dir { "755" } else { "644" },
    })
}

fn webhdfs(
    fs: &MemoryFileSystem,
    request: &RecordedRequest,
    body: &[u8],
    addr: SocketAddr,
    target: &str,
) -> Response {
    let op = (request.method.as_str(), request.param("op").unwrap_or(""));
    let data_node = request.path.starts_with("/datanode/");
    let prefix = if data_node {
        "/datanode/"
    } else {
        "/webhdfs/v1/"
    };
    let Some(name) = request.path.strip_prefix(prefix) else {
        return Response::new(404, "unknown endpoint");
    };
    let Ok(path) = Path::parse(&format!("mem:///{name}")) else {
        return Response::new(400, "invalid path");
    };
    if data_node && op != ("PUT", "CREATE") {
        return Response::new(400, "expected DataNode upload");
    }
    let missing = || Response::new(404, "path not found");
    match op {
        ("PUT", "MKDIRS") => Response::json(json!({"boolean": fs.mkdirs(&path).is_ok()})),
        ("PUT", "CREATE") if !data_node && body.is_empty() => {
            // Preserve the encoded path and the original delegation query.
            let redirect = target.replacen("/webhdfs/v1/", "/datanode/", 1);
            Response::new(307, "").header("Location", format!("http://{addr}{redirect}"))
        }
        ("PUT", "CREATE") => {
            let mode = if request.param("overwrite") == Some("true") {
                WriteMode::Overwrite
            } else {
                WriteMode::NoOverwrite
            };
            match fs.write(&path, body, mode) {
                Ok(()) => Response::new(201, ""),
                Err(_) => Response::new(409, "cannot create file"),
            }
        }
        ("GET", "OPEN") => match fs.read(&path) {
            Ok(bytes) => {
                Response::new(200, bytes).header("Content-Type", "application/octet-stream")
            }
            Err(_) => missing(),
        },
        ("GET", "GETFILESTATUS") => match fs.stat(&path) {
            Ok(status) => Response::json(json!({"FileStatus": file_status(&status, "")})),
            Err(_) => missing(),
        },
        ("GET", "LISTSTATUS") => {
            let Ok(entries) = fs.list_status(&path) else {
                return missing();
            };
            let children: Vec<_> = entries
                .iter()
                .map(|entry| {
                    let suffix = if entry.path == path {
                        ""
                    } else {
                        entry.path.path().rsplit('/').next().unwrap()
                    };
                    file_status(entry, suffix)
                })
                .collect();
            Response::json(json!({"FileStatuses": {"FileStatus": children}}))
        }
        ("PUT", "RENAME") => {
            let Some(dst) = request
                .param("destination")
                .and_then(|d| d.strip_prefix('/'))
            else {
                return Response::new(400, "expected absolute destination");
            };
            let mode = if request.param("renameoptions") == Some("OVERWRITE") {
                WriteMode::Overwrite
            } else {
                WriteMode::NoOverwrite
            };
            let renamed = Path::parse(&format!("mem:///{dst}"))
                .and_then(|to| fs.rename_atomic(&path, &to, mode));
            Response::json(json!({"boolean": renamed.is_ok()}))
        }
        ("DELETE", "DELETE") => {
            let recursive = request.param("recursive") == Some("true");
            Response::json(json!({"boolean": fs.delete(&path, recursive).is_ok()}))
        }
        _ => Response::new(400, "invalid WebHDFS operation"),
    }
}

struct Object {
    data: Bytes,
    etag: String,
}

struct Upload {
    path: String,
    parts: BTreeMap<u16, Object>,
}

fn escape_xml(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

impl Upload {
    // The small test client may omit the manifest. With a manifest, honor the
    // selected parts and check their numbers and ETags before publishing.
    fn assemble(&self, manifest: &[u8]) -> Option<Bytes> {
        let mut data = Vec::new();
        if self.parts.is_empty() {
            return None;
        }
        if manifest.is_empty() {
            for part in self.parts.values() {
                data.extend_from_slice(&part.data);
            }
            return Some(data.into());
        }
        let xml = std::str::from_utf8(manifest).ok()?;
        let mut last = 0;
        for part in xml.split("<Part>").skip(1) {
            let part = part.split_once("</Part>")?.0;
            let field =
                |start: &str, end: &str| Some(part.split_once(start)?.1.split_once(end)?.0.trim());
            let number = field("<PartNumber>", "</PartNumber>")?
                .parse::<u16>()
                .ok()?;
            let etag = field("<ETag>", "</ETag>")?.replace("&quot;", "\"");
            let stored = self.parts.get(&number)?;
            if number <= last || etag != stored.etag {
                return None;
            }
            last = number;
            data.extend_from_slice(&stored.data);
        }
        (last > 0).then(|| data.into())
    }
}

fn xml(protocol: Protocol, root: &str, content: String) -> Response {
    let namespace = if protocol == Protocol::S3 {
        r#" xmlns="http://s3.amazonaws.com/doc/2006-03-01/""#
    } else {
        ""
    };
    Response::new(200, format!("<{root}{namespace}>{content}</{root}>"))
        .header("Content-Type", "application/xml")
}

impl State {
    fn list(&self, protocol: Protocol, bucket: &str, prefix: &str) -> Response {
        let base = format!("/{bucket}/");
        let mut contents = String::new();
        let mut count = 0;
        for (path, obj) in &self.objects {
            let Some(key) = path
                .strip_prefix(&base)
                .filter(|key| key.starts_with(prefix))
            else {
                continue;
            };
            count += 1;
            write!(
                contents,
                "<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                 <ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                escape_xml(key),
                obj.etag,
                obj.data.len()
            )
            .unwrap();
        }
        let summary = if protocol == Protocol::S3 {
            format!("<KeyCount>{count}</KeyCount>")
        } else {
            "<Marker></Marker>".into()
        };
        xml(
            protocol,
            "ListBucketResult",
            format!(
                "<Name>{}</Name><Prefix>{}</Prefix>{summary}<MaxKeys>1000</MaxKeys>\
                 <IsTruncated>false</IsTruncated>{contents}",
                escape_xml(bucket),
                escape_xml(prefix)
            ),
        )
    }

    fn object_store(&mut self, protocol: Protocol, req: &RecordedRequest, body: Bytes) -> Response {
        let path = req.path.trim_start_matches('/');
        let (bucket, key) = path.split_once('/').unwrap_or((path, ""));
        let method = req.method.as_str();
        if key.is_empty() {
            if method != "GET"
                || bucket.is_empty()
                || (protocol == Protocol::S3 && req.param("list-type") != Some("2"))
            {
                return Response::new(400, "invalid bucket request");
            }
            return self.list(protocol, bucket, req.param("prefix").unwrap_or(""));
        }

        if req.param("uploads").is_some() || req.param("uploadId").is_some() {
            if protocol != Protocol::S3 {
                return Response::new(400, "expected S3 endpoint");
            }
            return self.multipart(req, bucket, key, body);
        }
        match method {
            "PUT" => {
                // A staged file is published by copying it to the final key.
                let copy = if protocol == Protocol::S3 {
                    "x-amz-copy-source"
                } else {
                    "x-oss-copy-source"
                };
                if let Some(src) = req.headers.get(copy) {
                    let Some(source) = decode(src).ok().and_then(|s| self.objects.get(&s)) else {
                        return Response::new(404, "no such source");
                    };
                    let etag = self.publish(req, source.data.clone());
                    return xml(protocol, "CopyObjectResult", format!("<ETag>{etag}</ETag>"));
                }
                let etag = self.publish(req, body);
                Response::new(200, "").header("ETag", etag)
            }
            "GET" | "HEAD" => match self.objects.get(&req.path) {
                Some(obj) => Response::new(200, obj.data.clone())
                    .header("Content-Type", "application/octet-stream")
                    .header("Last-Modified", "Thu, 01 Jan 2026 00:00:00 GMT")
                    .header("ETag", &obj.etag),
                None => Response::new(404, "no such key"),
            },
            "DELETE" => {
                self.objects.remove(&req.path);
                Response::new(204, "")
            }
            _ => Response::new(400, "invalid object operation"),
        }
    }

    fn publish(&mut self, req: &RecordedRequest, data: Bytes) -> String {
        // A monotonic revision makes opaque ETags stable across HEAD, GET and list.
        let etag = format!("\"mock-{}\"", self.requests.len() + 1);
        self.objects.insert(
            req.path.clone(),
            Object {
                data,
                etag: etag.clone(),
            },
        );
        etag
    }

    fn multipart(
        &mut self,
        req: &RecordedRequest,
        bucket: &str,
        key: &str,
        body: Bytes,
    ) -> Response {
        let resource = format!(
            "<Bucket>{}</Bucket><Key>{}</Key>",
            escape_xml(bucket),
            escape_xml(key)
        );
        let revision = self.requests.len() + 1;
        if req.method == "POST" && req.param("uploads").is_some() {
            let id = format!("upload-{revision}");
            self.uploads.insert(
                id.clone(),
                Upload {
                    path: req.path.clone(),
                    parts: BTreeMap::new(),
                },
            );
            return xml(
                Protocol::S3,
                "InitiateMultipartUploadResult",
                format!("{resource}<UploadId>{id}</UploadId>"),
            );
        }
        let id = req.param("uploadId").unwrap_or("");
        let Some(upload) = self.uploads.get_mut(id).filter(|u| u.path == req.path) else {
            return Response::new(404, "unknown upload");
        };
        match req.method.as_str() {
            "PUT" => {
                let Some(number) = req
                    .param("partNumber")
                    .and_then(|n| n.parse::<u16>().ok())
                    .filter(|n| (1..=10000).contains(n))
                else {
                    return Response::new(400, "invalid part number");
                };
                let etag = format!("\"part-{revision}\"");
                upload.parts.insert(
                    number,
                    Object {
                        data: body,
                        etag: etag.clone(),
                    },
                );
                Response::new(200, "").header("ETag", etag)
            }
            "POST" => {
                let Some(data) = upload.assemble(&body) else {
                    return Response::new(400, "invalid multipart manifest");
                };
                self.uploads.remove(id);
                let etag = self.publish(req, data);
                xml(
                    Protocol::S3,
                    "CompleteMultipartUploadResult",
                    format!("{resource}<ETag>{etag}</ETag>"),
                )
                .header("ETag", etag)
            }
            _ => Response::new(400, "invalid multipart operation"),
        }
    }
}
