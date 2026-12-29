//! Handle versioned cluster job files locally. The monitor owns standard
//! JobGraph validation, JAR uploads, dashboard and job-control requests.
use super::job_submit_handler::JobSubmitHandler;
use rh_common_error::{ErrorCode, Result, RhError};
use serde::de::IgnoredAny;
use serde_json::json;
use std::{collections::HashMap, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{
        tcp::{OwnedReadHalf, OwnedWriteHalf},
        TcpListener, TcpStream,
    },
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 8 * 1024 * 1024;
const MAX_HEADERS: usize = 16 * 1024;
type Input = BufReader<OwnedReadHalf>;

pub(super) struct SubmissionListener {
    pub address: SocketAddr,
    stop: watch::Sender<()>,
    task: JoinHandle<Result<()>>,
}

impl SubmissionListener {
    pub fn start(
        listener: TcpListener,
        monitor: SocketAddr,
        handler: Arc<JobSubmitHandler>,
    ) -> Result<Self> {
        let address = listener.local_addr()?;
        let (stop, mut stopped) = watch::channel(());
        let task = tokio::spawn(async move {
            let mut connections = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = stopped.changed() => break,
                    Some(_) = connections.join_next(), if !connections.is_empty() => {},
                    accepted = listener.accept(), if connections.len() < 128 => {
                        connections.spawn(handle(accepted?.0, monitor, handler.clone(), stopped.clone()));
                    }
                }
            }
            drop(listener);
            while connections.join_next().await.is_some() {}
            Ok(())
        });
        Ok(Self {
            address,
            stop,
            task,
        })
    }

    pub fn stop(&self) {
        let _ = self.stop.send(());
    }

    pub async fn join(self) -> Result<()> {
        self.task
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
    }
}

async fn forward(
    mut input: impl AsyncRead + Unpin,
    mut output: OwnedWriteHalf,
    monitor: SocketAddr,
    line: &str,
) -> io::Result<()> {
    let mut upstream = TcpStream::connect(monitor).await?;
    upstream.write_all(line.as_bytes()).await?;
    upstream.write_all(b"\r\n").await?;
    let (mut reader, mut writer) = upstream.split();
    let send = async {
        tokio::io::copy(&mut input, &mut writer).await?;
        writer.shutdown().await
    };
    let receive = tokio::io::copy(&mut reader, &mut output);
    tokio::pin!(receive);
    tokio::select! {
        result = &mut receive => { result?; }
        _ = send => { receive.await?; }
    }
    Ok(())
}

async fn handle(
    socket: TcpStream,
    monitor: SocketAddr,
    handler: Arc<JobSubmitHandler>,
    mut stop: watch::Receiver<()>,
) -> io::Result<()> {
    let (reader, mut output) = socket.into_split();
    let mut input = BufReader::new(reader);
    let mut budget = MAX_HEADERS;
    let first = tokio::select! {
        _ = stop.changed() => return Ok(()),
        result = timeout(IO_TIMEOUT, line(&mut input, &mut budget)) => result,
    };
    let first = match first {
        Ok(Ok(first)) => first,
        Ok(Err(_)) => return error(&mut output, "400 Bad Request", "Malformed HTTP request").await,
        Err(_) => return error(&mut output, "408 Request Timeout", "Request timed out").await,
    };
    let path = first
        .strip_prefix("POST /")
        .and_then(|s| s.strip_suffix(" HTTP/1.1"))
        .filter(|s| !s.contains([' ', '#']) && !s.bytes().any(|b| b.is_ascii_control()))
        .map(|s| s.split('?').next().unwrap())
        .map(|s| s.strip_prefix("v1/").unwrap_or(s));
    let is_submission = matches!(path, Some("jobs" | "jobs/submit"))
        || path.is_some_and(|path| {
            path.strip_prefix("jars/")
                .and_then(|s| s.strip_suffix("/run"))
                .is_some_and(|id| !id.is_empty() && !id.contains('/'))
        });
    // Refuse before buffering a graph or asking the monitor to run a JAR's
    // entry point. Status, checkpoints and cancellation must remain available.
    if is_submission {
        if let Err(e) = handler.check_admission() {
            error(&mut output, "503 Service Unavailable", &e.message).await?;
            // A close with unread body bytes can reset TCP before the client
            // receives the 503. Send EOF first, then discard in-flight bytes.
            output.shutdown().await?;
            let mut remaining = input.take((MAX_HEADERS + MAX_BODY) as u64);
            let _ = timeout(
                Duration::from_secs(1),
                tokio::io::copy(&mut remaining, &mut tokio::io::sink()),
            )
            .await;
            return Ok(());
        }
    }
    if path != Some("jobs") {
        // The monitor closes idle sockets and drains dispatched RPCs on shutdown.
        return timeout(
            Duration::from_secs(30),
            forward(input, output, monitor, &first),
        )
        .await?;
    }
    let body = tokio::select! {
        _ = stop.changed() => return Ok(()),
        result = timeout(IO_TIMEOUT, read_body(&mut input, &mut output, &mut budget)) => result,
    };
    let body = match body {
        Ok(Ok(body)) => body,
        Ok(Err(e)) => {
            let status = match e.kind() {
                io::ErrorKind::FileTooLarge => "413 Payload Too Large",
                io::ErrorKind::Unsupported => "417 Expectation Failed",
                _ => "400 Bad Request",
            };
            return error(&mut output, status, &e.to_string()).await;
        }
        Err(_) => return error(&mut output, "408 Request Timeout", "Request timed out").await,
    };
    // Inspect only top-level keys. Both formats may carry m16.* on vertices,
    // and the monitor also understands the {jobGraph, ...options} envelope.
    let versioned =
        serde_json::from_slice::<HashMap<String, IgnoredAny>>(&body).is_ok_and(|fields| {
            fields.contains_key("schema_version") || fields.contains_key("version")
        });
    if !versioned {
        // read_body already decoded chunks and answered any 100-continue.
        // Forward exactly one bounded request with a fresh length header.
        let headers = format!("Host: {monitor}\r\nContent-Length: {}\r\n\r\n", body.len());
        let request = headers.as_bytes().chain(body.as_slice());
        return timeout(
            Duration::from_secs(30),
            forward(request, output, monitor, &first),
        )
        .await?;
    }
    match handler.submit_json(&body).await {
        Ok(submission) => reply(&mut output, "202 Accepted", &json!(submission).to_string()).await,
        Err(e) => {
            let status = match e.code() {
                ErrorCode::Config
                | ErrorCode::Serialization
                | ErrorCode::Io
                | ErrorCode::Checkpoint => "400 Bad Request",
                ErrorCode::State => "409 Conflict",
                ErrorCode::Network | ErrorCode::Rpc | ErrorCode::Backpressure => {
                    "503 Service Unavailable"
                }
                _ => "500 Internal Server Error",
            };
            error(&mut output, status, &e.message).await
        }
    }
}

async fn error(output: &mut OwnedWriteHalf, status: &str, message: &str) -> io::Result<()> {
    reply(output, status, &json!({"errors":[message]}).to_string()).await
}

async fn reply(output: &mut OwnedWriteHalf, status: &str, body: &str) -> io::Result<()> {
    let response = format!("HTTP/1.1 {status}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
    timeout(IO_TIMEOUT, output.write_all(response.as_bytes())).await?
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Malformed HTTP request")
}

async fn line(input: &mut Input, budget: &mut usize) -> io::Result<String> {
    let mut line = String::new();
    *budget -= input.take(*budget as u64).read_line(&mut line).await?;
    if !line.ends_with("\r\n") {
        return Err(malformed());
    }
    line.truncate(line.len() - 2);
    Ok(line)
}

async fn read_body(
    input: &mut Input,
    output: &mut OwnedWriteHalf,
    budget: &mut usize,
) -> io::Result<Vec<u8>> {
    let mut length = None;
    let mut chunked = false;
    let mut host = false;
    let mut expect = false;
    loop {
        let field = line(input, budget).await?;
        if field.is_empty() {
            break;
        }
        let (key, value) = field.split_once(':').ok_or_else(malformed)?;
        if key.is_empty()
            || !key
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b))
            || value.bytes().any(|b| b.is_ascii_control() && b != b'\t')
        {
            return Err(malformed());
        }
        let value = value.trim();
        match key.to_ascii_lowercase().as_str() {
            "host" if !host && !value.is_empty() && !value.contains([' ', '\t', ',']) => {
                host = true
            }
            "content-length" if length.is_none() && value.bytes().all(|b| b.is_ascii_digit()) => {
                length = Some(value.parse::<usize>().map_err(|_| malformed())?)
            }
            "transfer-encoding" if !chunked && value.eq_ignore_ascii_case("chunked") => {
                chunked = true
            }
            "content-length" | "transfer-encoding" | "host" => return Err(malformed()),
            "expect" if value.eq_ignore_ascii_case("100-continue") => expect = true,
            "expect" => {
                return Err(io::Error::new(
                    io::ErrorKind::Unsupported,
                    "Unsupported expectation",
                ))
            }
            _ => {}
        }
    }
    if !host || (chunked && length.is_some()) {
        return Err(malformed());
    }
    let too_large = || io::Error::new(io::ErrorKind::FileTooLarge, "JobGraph exceeds 8 MiB");
    if length.is_some_and(|len| len > MAX_BODY) {
        return Err(too_large());
    }
    if expect {
        output.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
    }
    let mut body = Vec::new();
    loop {
        let size = if chunked {
            let header = line(input, budget).await?;
            let size = header.split(';').next().unwrap();
            if !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(malformed());
            }
            usize::from_str_radix(size, 16).map_err(|_| malformed())?
        } else {
            length.unwrap_or(0)
        };
        if size > MAX_BODY - body.len() {
            return Err(too_large());
        }
        if chunked && size == 0 {
            loop {
                let trailer = line(input, budget).await?;
                if trailer.is_empty() {
                    return Ok(body);
                }
                if !trailer.contains(':') {
                    return Err(malformed());
                }
            }
        }
        let offset = body.len();
        body.resize(offset + size, 0);
        input.read_exact(&mut body[offset..]).await?;
        if !chunked {
            return Ok(body);
        }
        if input.read_u16().await? != 0x0d0a {
            return Err(malformed());
        }
    }
}
