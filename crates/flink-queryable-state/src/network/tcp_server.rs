//! Shared TCP lifecycle and request framing for the proxy and state server.

use super::{Frame, MessageBody, MessageSerializer};
use crate::server::KvStateError;
use parking_lot::Mutex;
use rh_common_error::Result as NetworkResult;
use std::future::{poll_fn, Future};
use std::io::ErrorKind;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};

pub(crate) trait RequestHandler: Clone + Send + Sync + 'static {
    type Request: MessageBody + Send;

    fn handle(
        &self,
        request_id: i64,
        request: Self::Request,
    ) -> impl Future<Output = NetworkResult<Frame<Self::Request>>> + Send;
}

pub(crate) struct TcpServer {
    bind_address: IpAddr,
    bind_ports: Vec<u16>,
    running: Option<Running>,
}

struct Running {
    address: SocketAddr,
    listener: Arc<Mutex<Option<TcpListener>>>,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Running {
    fn stop(self) -> JoinHandle<()> {
        // Release the port synchronously, even when Drop runs on the only
        // runtime thread and the accept task cannot run until later.
        self.listener.lock().take();
        let _ = self.stop.send(());
        self.task
    }
}

impl TcpServer {
    pub(crate) fn new(
        bind_address: impl Into<IpAddr>,
        bind_ports: impl IntoIterator<Item = u16>,
    ) -> Self {
        Self {
            bind_address: bind_address.into(),
            bind_ports: bind_ports.into_iter().collect(),
            running: None,
        }
    }

    pub(crate) fn address(&self) -> Option<SocketAddr> {
        self.running.as_ref().map(|running| running.address)
    }

    pub(crate) async fn start(
        &mut self,
        handler: impl RequestHandler,
    ) -> Result<SocketAddr, KvStateError> {
        if let Some(address) = self.address() {
            return Err(KvStateError::AlreadyStarted(address));
        }
        let mut error = KvStateError::NoAvailablePort;
        for &port in &self.bind_ports {
            let bind = SocketAddr::new(self.bind_address, port);
            let listener = match TcpListener::bind(bind).await {
                Ok(listener) => listener,
                Err(e) => {
                    if e.kind() != ErrorKind::AddrInUse {
                        error = KvStateError::BindFailed(bind, e.kind());
                    }
                    continue;
                }
            };
            let address = listener
                .local_addr()
                .map_err(|e| KvStateError::BindFailed(bind, e.kind()))?;
            let listener = Arc::new(Mutex::new(Some(listener)));
            let (stop, stopped) = oneshot::channel();
            let task = tokio::spawn(serve(listener.clone(), handler, stopped));
            self.running = Some(Running {
                address,
                listener,
                stop,
                task,
            });
            return Ok(address);
        }
        Err(error)
    }

    pub(crate) async fn shutdown(&mut self) {
        if let Some(running) = self.running.take() {
            let _ = running.stop().await;
        }
    }
}

impl Drop for TcpServer {
    fn drop(&mut self) {
        if let Some(running) = self.running.take() {
            drop(running.stop());
        }
    }
}

async fn serve(
    listener: Arc<Mutex<Option<TcpListener>>>,
    handler: impl RequestHandler,
    mut stopped: oneshot::Receiver<()>,
) {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = &mut stopped => break,
            Some(result) = connections.join_next() => {
                if let Err(error) = result {
                    tracing::warn!(%error, "queryable state connection task failed");
                }
            }
            // Borrow the listener only for one poll, never across an await.
            accepted = poll_fn(|cx| match listener.lock().as_ref() {
                Some(listener) => listener.poll_accept(cx),
                None => Poll::Pending, // stop() also wakes the stopped branch.
            }) => match accepted {
                Ok((stream, _)) => {
                    connections.spawn(serve_connection(stream, handler.clone()));
                }
                Err(error) => {
                    tracing::warn!(%error, "failed to accept queryable state connection");
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    }
    // Includes idle readers, partial frames, writes and pending upstream I/O.
    connections.shutdown().await;
}

async fn serve_connection<H: RequestHandler>(
    mut stream: TcpStream,
    handler: H,
) -> NetworkResult<()> {
    loop {
        let frame: Frame<H::Request> = MessageSerializer::read_frame(&mut stream).await?;
        let Frame::Request {
            request_id,
            request,
        } = frame
        else {
            return Ok(());
        };
        let reply = handler.handle(request_id, request).await?;
        stream.write_all(&reply.encode()?).await?;
    }
}
