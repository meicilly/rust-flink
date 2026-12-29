//! Shared, single-request HTTP/1.x transport for the two read-only bridges.

use rh_common_error::{ErrorCode, Result, RhError};
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::oneshot,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const MAX_CONNECTIONS: usize = 128;
const MAX_HEAD: u64 = 16 * 1024;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

pub(crate) struct Response {
    status: &'static str,
    content_type: &'static str,
    body: String,
}

impl Response {
    pub fn ok(content_type: &'static str, body: String) -> Self {
        Self {
            status: "200 OK",
            content_type,
            body,
        }
    }

    pub fn error(status: &'static str) -> Self {
        Self {
            status,
            content_type: "text/plain; charset=utf-8",
            body: format!("{status}\n"),
        }
    }
}

type Handler = dyn Fn(&str, &str) -> Response + Send + Sync;

pub(crate) struct Server {
    addr: SocketAddr,
    // Dropping the handle closes this channel and wakes the accept loop too.
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}

impl Server {
    pub async fn bind(
        addr: impl ToSocketAddrs,
        handler: impl Fn(&str, &str) -> Response + Send + Sync + 'static,
    ) -> Result<Self> {
        let listener = TcpListener::bind(addr).await?;
        let addr = listener.local_addr()?;
        let (stop, mut stopped) = oneshot::channel();
        let handler: Arc<Handler> = Arc::new(handler);
        let task = tokio::spawn(async move {
            let mut requests = JoinSet::new();
            loop {
                tokio::select! {
                    biased;
                    _ = &mut stopped => break,
                    Some(_) = requests.join_next(), if !requests.is_empty() => {}
                    accepted = listener.accept(), if requests.len() < MAX_CONNECTIONS => {
                        let (stream, _) = match accepted {
                            Err(e) if matches!(e.kind(), io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted) => continue,
                            result => result?,
                        };
                        let handler = handler.clone();
                        requests.spawn(async move {
                            let _ = timeout(REQUEST_TIMEOUT, serve(stream, handler)).await;
                        });
                    }
                }
            }
            drop(listener);
            // Finish responses already being written. Slow or incomplete clients
            // cannot hold shutdown open indefinitely. JoinSet aborts stragglers.
            let _ = timeout(Duration::from_secs(1), async {
                while requests.join_next().await.is_some() {}
            })
            .await;
            Ok(())
        });
        Ok(Self { addr, stop, task })
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))??;
        Ok(())
    }
}

/// Consume the complete header block, leaving any subsequent bytes buffered.
/// Bound both the number of bytes read and the allocation for a single line.
pub(crate) async fn first_line(reader: &mut (impl AsyncBufRead + Unpin)) -> io::Result<String> {
    let mut input = reader.take(MAX_HEAD);
    let mut buf = Vec::new();
    let mut start = 0;
    loop {
        let n = input.read_until(b'\n', &mut buf).await?;
        if n == 0 || !buf[start..].ends_with(b"\r\n") {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "incomplete or oversized HTTP headers",
            ));
        }
        if n == 2 {
            let line = buf.split(|b| *b == b'\r').next().unwrap_or_default();
            return std::str::from_utf8(line)
                .map(str::to_owned)
                .map_err(io::Error::other);
        }
        start += n;
    }
}

async fn serve(mut stream: TcpStream, handler: Arc<Handler>) -> io::Result<()> {
    let line = first_line(&mut BufReader::new(&mut stream)).await;
    let response = match line {
        // Metric collection can invoke arbitrary synchronous gauges. Keep
        // those callbacks and serialization off the network executor.
        Ok(line) => tokio::task::spawn_blocking(move || route(&line, &*handler))
            .await
            .unwrap_or_else(|_| Response::error("500 Internal Server Error")),
        Err(_) => Response::error("400 Bad Request"),
    };
    let allow = if response.status.starts_with("405") {
        "Allow: GET\r\n"
    } else {
        ""
    };
    let headers = format!(
        "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n\
         {allow}Connection: close\r\n\r\n",
        response.status,
        response.content_type,
        response.body.len()
    );
    stream.write_all(headers.as_bytes()).await?;
    stream.write_all(response.body.as_bytes()).await?;
    stream.shutdown().await
}

fn route(line: &str, handler: &Handler) -> Response {
    let mut parts = line.split(' ');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some(method), Some(target), Some("HTTP/1.1" | "HTTP/1.0"), None)
            if target.starts_with('/') =>
        {
            if method != "GET" {
                return Response::error("405 Method Not Allowed");
            }
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            handler(path, query)
        }
        _ => Response::error("400 Bad Request"),
    }
}
