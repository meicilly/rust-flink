use super::route;
use crate::{GatewayError, SqlGatewayService};
use rh_common_error::{ErrorCode, Result, RhError};
use serde_json::{json, Value};
use std::{io, net::SocketAddr, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_BODY: usize = 1024 * 1024;
const MAX_HEADERS: usize = 16 * 1024;
const MAX_CONNECTIONS: usize = 128;

pub struct SqlGatewayRestServer {
    address: SocketAddr,
    stop: watch::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl SqlGatewayRestServer {
    pub async fn bind(address: impl ToSocketAddrs, service: SqlGatewayService) -> Result<Self> {
        let listener = TcpListener::bind(address).await?;
        let address = listener.local_addr()?;
        let (stop, receiver) = watch::channel(());
        let task = tokio::spawn(serve(listener, service, receiver));
        Ok(Self {
            address,
            stop,
            task,
        })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Stop accepting, close idle readers, then drain dispatched requests.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))??;
        Ok(())
    }
}

async fn serve(
    listener: TcpListener,
    service: SqlGatewayService,
    mut stop: watch::Receiver<()>,
) -> io::Result<()> {
    let mut clients = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            Some(_) = clients.join_next(), if !clients.is_empty() => {},
            incoming = listener.accept(), if clients.len() < MAX_CONNECTIONS => {
                let (socket, _) = incoming?;
                clients.spawn(handle(socket, service.clone(), stop.clone()));
            }
        }
    }
    drop(listener);
    while clients.join_next().await.is_some() {}
    Ok(())
}

async fn handle(mut socket: TcpStream, service: SqlGatewayService, mut stop: watch::Receiver<()>) {
    let request = tokio::select! {
        _ = stop.changed() => return,
        result = timeout(IO_TIMEOUT, read_request(&mut socket)) => result,
    };
    let (status, body) = match request {
        Err(_) => error("408 Request Timeout", "Request timed out"),
        Ok(Err(err)) if err.kind() == io::ErrorKind::FileTooLarge => {
            error("413 Payload Too Large", "HTTP body too large")
        }
        Ok(Err(err)) => error("400 Bad Request", err),
        Ok(Ok((method, target, body))) => match route(&service, &method, &target, &body).await {
            Ok(json) => ("200 OK", json),
            Err(err) => {
                let status = match &err {
                    GatewayError::NotFound(_) => "404 Not Found",
                    GatewayError::Execution(e) if e.code() == ErrorCode::Internal => {
                        "500 Internal Server Error"
                    }
                    GatewayError::Execution(e) if e.code() == ErrorCode::Backpressure => {
                        "503 Service Unavailable"
                    }
                    _ => "400 Bad Request",
                };
                error(status, err)
            }
        },
    };
    let _ = timeout(IO_TIMEOUT, respond(&mut socket, status, body)).await;
}

fn error(status: &'static str, err: impl ToString) -> (&'static str, Value) {
    (status, json!({"errors":[err.to_string()]}))
}

async fn respond(socket: &mut TcpStream, status: &str, body: Value) -> io::Result<()> {
    let bytes = body.to_string();
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        bytes.len(),
    );
    socket.write_all(header.as_bytes()).await?;
    socket.write_all(bytes.as_bytes()).await?;
    socket.shutdown().await
}

fn malformed() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "Malformed HTTP request")
}

fn token(value: &str) -> bool {
    !value.is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_\x60|~".contains(&b))
}

// Bound the request line, all headers, chunk sizes and trailers together.
async fn line(reader: &mut BufReader<&mut TcpStream>, budget: &mut usize) -> io::Result<String> {
    let mut value = String::new();
    let n = reader.take(*budget as u64).read_line(&mut value).await?;
    *budget -= n;
    if !value.ends_with("\r\n") {
        return Err(malformed());
    }
    value.truncate(n - 2);
    Ok(value)
}

async fn read_request(socket: &mut TcpStream) -> io::Result<(String, String, Vec<u8>)> {
    let mut reader = BufReader::new(socket);
    let mut budget = MAX_HEADERS;
    let start = line(&mut reader, &mut budget).await?;
    let mut parts = start.split(' ');
    let method = parts.next().ok_or_else(malformed)?;
    let target = parts.next().ok_or_else(malformed)?;
    if !token(method)
        || !target.starts_with('/')
        || target.contains('#')
        || target.bytes().any(|b| b.is_ascii_control())
        || parts.next() != Some("HTTP/1.1")
        || parts.next().is_some()
    {
        return Err(malformed());
    }
    let mut length = None;
    let mut host = false;
    let mut chunked = false;
    let mut expect = false;
    loop {
        let header = line(&mut reader, &mut budget).await?;
        if header.is_empty() {
            break;
        }
        let (name, value) = header.split_once(':').ok_or_else(malformed)?;
        if !token(name) || value.bytes().any(|b| b.is_ascii_control() && b != b'\t') {
            return Err(malformed());
        }
        let value = value.trim_matches([' ', '\t']);
        match name.to_ascii_lowercase().as_str() {
            "host" => {
                if host || value.is_empty() || value.contains([' ', '\t', ',']) {
                    return Err(malformed());
                }
                host = true;
            }
            "content-length" => {
                if length.is_some() || !value.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(malformed());
                }
                length = Some(value.parse::<usize>().map_err(|_| malformed())?);
            }
            "transfer-encoding" => {
                if chunked || !value.eq_ignore_ascii_case("chunked") {
                    return Err(malformed());
                }
                chunked = true;
            }
            "expect" if value.eq_ignore_ascii_case("100-continue") => expect = true,
            "expect" => return Err(malformed()),
            _ => {}
        }
    }
    if !host || (chunked && length.is_some()) {
        return Err(malformed());
    }
    if length > Some(MAX_BODY) {
        return Err(io::ErrorKind::FileTooLarge.into());
    }
    if expect {
        reader
            .get_mut()
            .write_all(b"HTTP/1.1 100 Continue\r\n\r\n")
            .await?;
    }
    let mut body = Vec::new();
    if chunked {
        loop {
            let header = line(&mut reader, &mut budget).await?;
            let size = header.split(';').next().ok_or_else(malformed)?;
            if !size.bytes().all(|b| b.is_ascii_hexdigit()) {
                return Err(malformed());
            }
            let size = usize::from_str_radix(size, 16).map_err(|_| malformed())?;
            if size == 0 {
                while !line(&mut reader, &mut budget).await?.is_empty() {}
                break;
            }
            let offset = body.len();
            if size > MAX_BODY - offset {
                return Err(io::ErrorKind::FileTooLarge.into());
            }
            body.resize(offset + size, 0);
            reader.read_exact(&mut body[offset..]).await?;
            if reader.read_u16().await? != u16::from_be_bytes(*b"\r\n") {
                return Err(malformed());
            }
        }
    } else {
        body.resize(length.unwrap_or(0), 0);
        reader.read_exact(&mut body).await?;
    }
    Ok((method.into(), target.into(), body))
}
