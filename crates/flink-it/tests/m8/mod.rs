//! One request per TCP connection, with independent long-lived watch sockets.
pub mod k8s_mock_server;
#[path = "../m7/remote_fs_mock_server.rs"]
pub mod webhdfs;
pub mod yarn_mock_server;

use serde_json::{json, Value};
use std::{collections::BTreeMap, io, net::SocketAddr, sync::Arc};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    task::{JoinHandle, JoinSet},
};

struct Request {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    headers: BTreeMap<String, String>,
    body: Value,
}
impl Request {
    async fn read(stream: &mut TcpStream) -> io::Result<Self> {
        let bad = || io::Error::other("invalid HTTP/1.1 request");
        let mut input = BufReader::new(stream);
        let mut line = String::new();
        input.read_line(&mut line).await?;
        let mut parts = line.split_ascii_whitespace();
        let method = parts.next().ok_or_else(bad)?.to_owned();
        let target = parts.next().ok_or_else(bad)?;
        if parts.next() != Some("HTTP/1.1") {
            return Err(bad());
        }
        let (path, query) = target.split_once('?').unwrap_or((target, ""));
        let query = query
            .split('&')
            .filter_map(|p| p.split_once('='))
            .map(|(k, v)| (k.into(), v.into()))
            .collect();
        let mut headers = BTreeMap::<String, String>::new();
        loop {
            let mut field = String::new();
            if input.read_line(&mut field).await? == 0 {
                return Err(bad());
            }
            if field == "\r\n" {
                break;
            }
            let (k, v) = field.split_once(':').ok_or_else(bad)?;
            headers.insert(k.to_ascii_lowercase(), v.trim().into());
        }
        let size = headers
            .get("content-length")
            .map_or(Ok(0), |s| s.parse::<usize>())
            .map_err(|_| bad())?;
        if size > 8 * 1024 * 1024 {
            return Err(bad());
        }
        let mut body = vec![0; size];
        input.read_exact(&mut body).await?;
        Ok(Self {
            method,
            path: path.into(),
            query,
            headers,
            body: if size == 0 {
                Value::Null
            } else {
                serde_json::from_slice(&body)?
            },
        })
    }
}

enum Reply {
    Json(u16, Value),
    Redirect(String),
    Watch(mpsc::UnboundedReceiver<Value>),
}
impl Reply {
    fn error(code: u16) -> Self {
        Self::Json(
            code,
            json!({"kind":"Status","code":code,"reason":reason(code)}),
        )
    }
    async fn write(self, mut tcp: TcpStream) -> io::Result<()> {
        let (code, extra, body) = match self {
            Self::Json(code, body) => (code, String::new(), body.to_string()),
            Self::Redirect(url) => (307, format!("Location: {url}\r\n"), String::new()),
            Self::Watch(mut events) => {
                tcp.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n").await?;
                while let Some(event) = events.recv().await {
                    let record = format!("{event}\n");
                    // Force the decoder to assemble each JSON record across chunks.
                    for chunk in record.as_bytes().chunks(97) {
                        tcp.write_all(format!("{:x}\r\n", chunk.len()).as_bytes())
                            .await?;
                        tcp.write_all(chunk).await?;
                        tcp.write_all(b"\r\n").await?;
                    }
                }
                return tcp.write_all(b"0\r\n\r\n").await;
            }
        };
        let message = format!(
            "HTTP/1.1 {code} {}\r\n{extra}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            reason(code), body.len()
        );
        tcp.write_all(message.as_bytes()).await
    }
}
fn reason(code: u16) -> &'static str {
    match code {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        307 => "Temporary Redirect",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        409 => "Conflict",
        410 => "Gone",
        _ => "Error",
    }
}

struct Server {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<io::Result<()>>,
}
impl Server {
    async fn start(
        route: impl Fn(Request, SocketAddr) -> Reply + Send + Sync + 'static,
    ) -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let route = Arc::new(route);
        let (stop, mut stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut clients = JoinSet::<io::Result<()>>::new();
            loop {
                tokio::select! {
                    _ = &mut stopped => break,
                    Some(done) = clients.join_next(), if !clients.is_empty() => {
                        if let Err(e) = done? {
                            // Cancellation may close a watch during a chunk write.
                            if !matches!(e.kind(), io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset) {
                                return Err(e);
                            }
                        }
                    }
                    accepted = listener.accept() => {
                        let (mut tcp, _) = accepted?;
                        let route = route.clone();
                        clients.spawn(async move {
                            let req = Request::read(&mut tcp).await?;
                            route(req, addr).write(tcp).await
                        });
                    }
                }
            }
            clients.shutdown().await;
            Ok(())
        });
        Ok(Self { addr, stop, task })
    }
    async fn shutdown(self) -> io::Result<()> {
        let _ = self.stop.send(());
        self.task.await?
    }
}
