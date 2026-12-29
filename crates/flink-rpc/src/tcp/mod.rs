//! TCP RPC with one multiplexed connection per gateway. An endpoint can be
//! restarted at the same address, so a handshake never authorizes later calls.
pub(crate) mod wire;

use crate::service::{apply_fault, closed, rpc_error, Endpoints};
use crate::{
    FencedRpcGateway, FencingToken, LocalGatewayRegistry, RpcEndpoint, RpcFaultInjector,
    RpcGateway, RpcService,
};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use std::any::Any;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio::task::{AbortHandle, JoinSet};
use wire::{Request, Response};

pub(crate) const MAX_IN_FLIGHT: usize = 64;

/// A named method runs synchronously on the endpoint's main thread.
pub type TcpRpcHandler = dyn Fn(Vec<u8>) -> Result<Vec<u8>> + Send + Sync;

impl FencingToken for Vec<u8> {}

#[derive(Default)]
struct Bindings {
    token: Option<Vec<u8>>,
    methods: HashMap<String, Arc<TcpRpcHandler>>,
}

impl Bindings {
    fn validate(&self, token: Option<&[u8]>) -> Result<()> {
        if self.token.as_deref() != token {
            return Err(RhError::new(
                ErrorCode::Fencing,
                "missing or stale fencing token",
            ));
        }
        Ok(())
    }
}

async fn dispatch(endpoints: &Endpoints<Bindings>, request: Request) -> Result<Vec<u8>> {
    let token = request.fencing_token.as_deref();
    if request.method.is_empty() {
        endpoints.with_bindings(&request.address, |bindings| bindings.validate(token))?;
        return Ok(Vec::new());
    }
    // Resolve and enqueue under the same endpoint slot lock. A concurrent
    // stop/start cannot move a validated request to a different leader.
    endpoints
        .invoke(
            &request.address,
            |bindings| {
                bindings.validate(token)?;
                bindings
                    .methods
                    .get(&request.method)
                    .cloned()
                    .ok_or_else(|| rpc_error("unknown RPC method"))
            },
            move |handler| handler(request.payload),
        )
        .await
}

async fn serve(mut socket: TcpStream, endpoints: Arc<Endpoints<Bindings>>) -> Result<()> {
    socket.set_nodelay(true)?;
    let (mut reader, mut writer) = socket.split();
    let mut calls = JoinSet::<Response>::new();
    let mut outgoing = VecDeque::new();
    loop {
        // Always poll the socket, even with a full mailbox or a stalled
        // response write. EOF drops the JoinSet and cancels its waiters.
        // Keep partial reads pinned and resume writes at the unsent byte.
        let read = Request::read(&mut reader);
        tokio::pin!(read);
        let request = loop {
            tokio::select! {
                request = &mut read => break request?,
                result = writer.write_all_buf(&mut outgoing), if !outgoing.is_empty() => {
                    result?;
                    outgoing = VecDeque::new();
                }
                Some(response) = calls.join_next(), if outgoing.is_empty() && !calls.is_empty() => {
                    let response = response.map_err(|_| rpc_error("RPC dispatch cancelled"))?;
                    // An oversized reply fails only its own call.
                    outgoing = response.encode().or_else(|error| Response {
                        request_id: response.request_id,
                        result: Err(error),
                    }.encode())?.into();
                }
            }
        };
        // A gateway must receive a reply before spending another slot.
        if calls.len() == MAX_IN_FLIGHT {
            return Err(rpc_error("too many in-flight RPC requests"));
        }
        let endpoints = endpoints.clone();
        calls.spawn(async move {
            Response {
                request_id: request.request_id,
                result: dispatch(&endpoints, request).await,
            }
        });
    }
}

type Reply = oneshot::Sender<Result<Vec<u8>>>;

async fn run_client(mut socket: TcpStream, mut requests: mpsc::Receiver<(Request, Reply)>) {
    let (mut reader, mut writer) = socket.split();
    let slots = Semaphore::new(MAX_IN_FLIGHT);
    let pending = Mutex::new(HashMap::new());

    // Only the writer owns framing and request IDs. Cancelling a caller
    // drops its reply receiver without interrupting a partially written frame.
    let write = async {
        let mut id = 0u64;
        while let Some((mut request, reply)) = requests.recv().await {
            let slot = slots.acquire().await.unwrap();
            if reply.is_closed() {
                continue;
            }
            id = id.wrapping_add(1);
            request.request_id = id;
            let frame = match request.encode() {
                Ok(frame) => frame,
                Err(error) => {
                    let _ = reply.send(Err(error));
                    continue;
                }
            };
            pending.lock().unwrap().insert(id, (reply, slot));
            writer.write_all(&frame).await?;
        }
        Ok(())
    };
    let read = async {
        loop {
            let response = Response::read(&mut reader).await?;
            let entry = pending.lock().unwrap().remove(&response.request_id);
            let Some((reply, _slot)) = entry else {
                return Err(rpc_error("unknown RPC response id"));
            };
            let _ = reply.send(response.result);
        }
    };
    // Stop the other half immediately. Closing the queue wakes senders
    // waiting for capacity as well as calls still in fault injection.
    let result: Result<()> = tokio::select! {
        result = write => result,
        result = read => result,
    };
    requests.close();
    if let Err(error) = result {
        let message = format!("RPC peer disconnected before replying: {error}");
        for (reply, _slot) in pending.into_inner().unwrap().into_values() {
            let _ = reply.send(Err(RhError::new(ErrorCode::Network, &message)));
        }
    }
}

struct Transport {
    shutdown: watch::Sender<bool>,
    injector: Mutex<Option<Arc<dyn RpcFaultInjector>>>,
}

impl Transport {
    // Only transport tasks hold receivers. Waiting for the last receiver
    // also waits for idle sockets and partial reads to be dropped.
    fn spawn(&self, work: impl Future<Output = ()> + Send + 'static) -> Result<AbortHandle> {
        let mut stop = self.shutdown.subscribe();
        if *stop.borrow() {
            return Err(closed());
        }
        let worker = tokio::spawn(async move {
            tokio::select! {
                biased;
                _ = stop.changed() => {}
                _ = work => {}
            }
        });
        Ok(worker.abort_handle())
    }

    async fn before_call(&self, address: &str, method: &str) -> Result<()> {
        if *self.shutdown.borrow() {
            return Err(closed());
        }
        let injector = self.injector.lock().unwrap().clone();
        apply_fault(injector.as_deref(), address, method).await
    }

    async fn dial(&self, address: &str, method: &str) -> Result<(SocketAddr, TcpStream)> {
        self.before_call(address, method).await?;
        let peer: SocketAddr = address
            .strip_prefix("tcp://")
            .and_then(|s| s.split_once('/'))
            .filter(|(_, id)| !id.is_empty())
            .and_then(|(socket, _)| socket.parse().ok())
            .ok_or_else(|| rpc_error("invalid TCP RPC address"))?;
        let socket = TcpStream::connect(peer).await.map_err(|error| {
            RhError::new(
                ErrorCode::Network,
                format!("cannot connect to {peer}: {error}"),
            )
        })?;
        socket.set_nodelay(true)?;
        Ok((peer, socket))
    }

    fn disconnected(&self) -> RhError {
        if *self.shutdown.borrow() {
            closed()
        } else {
            RhError::new(ErrorCode::Network, "RPC peer disconnected")
        }
    }
}

/// A TCP listener and client transport. The address returned by start_server
/// is `tcp://<bound socket>/<endpoint_id>` and can be used by any peer.
pub struct TcpRpcService {
    address: String,
    socket: SocketAddr,
    endpoints: Arc<Endpoints<Bindings>>,
    transport: Arc<Transport>,
}

impl TcpRpcService {
    /// Bind to a local host and port. Port zero asks the OS for a free port.
    pub async fn bind(host: impl AsRef<str>, port: u16) -> Result<Self> {
        let listener = TcpListener::bind((host.as_ref(), port)).await?;
        let socket = listener.local_addr()?;
        let endpoints = Arc::new(Endpoints::new());
        let transport = Arc::new(Transport {
            shutdown: watch::channel(false).0,
            injector: Mutex::new(None),
        });
        let servers = endpoints.clone();
        let connections = transport.clone();
        transport.spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((socket, _)) => {
                        let servers = servers.clone();
                        let _ = connections.spawn(async move {
                            let _ = serve(socket, servers).await;
                        });
                    }
                    Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
                }
            }
        })?;
        Ok(Self {
            address: socket.ip().to_string(),
            socket,
            endpoints,
            transport,
        })
    }

    /// Register a method at the address returned by start_server.
    pub fn register_handler(
        &self,
        address: &str,
        method: &str,
        handler: Arc<TcpRpcHandler>,
    ) -> Result<()> {
        self.register(address, method, None, handler)
    }

    /// All methods of a fenced endpoint must use the same leader token.
    /// Stop and restart the endpoint to install a new token.
    pub fn register_fenced_handler(
        &self,
        address: &str,
        method: &str,
        expected_token: Vec<u8>,
        handler: Arc<TcpRpcHandler>,
    ) -> Result<()> {
        self.register(address, method, Some(expected_token), handler)
    }

    fn register(
        &self,
        address: &str,
        method: &str,
        token: Option<Vec<u8>>,
        handler: Arc<TcpRpcHandler>,
    ) -> Result<()> {
        if method.is_empty() {
            return Err(rpc_error("empty RPC method"));
        }
        self.endpoints.with_bindings(address, |bindings| {
            if bindings.methods.contains_key(method) {
                return Err(rpc_error("RPC method already registered"));
            }
            if !bindings.methods.is_empty() {
                bindings.validate(token.as_deref())?;
            }
            bindings.token = token;
            bindings.methods.insert(method.to_owned(), handler);
            Ok(())
        })
    }

    async fn open(&self, address: &str, token: Option<&[u8]>) -> Result<TcpRpcGateway> {
        let method = if token.is_some() {
            "connect_fenced"
        } else {
            "connect"
        };
        // The listener holds a receiver for its lifetime. A pending dial
        // can observe shutdown without holding up close itself.
        let (peer, socket) = tokio::select! {
            _ = self.transport.shutdown.closed() => return Err(closed()),
            result = self.transport.dial(address, method) => result?,
        };
        let (requests, queue) = mpsc::channel(MAX_IN_FLIGHT);
        let worker = self.transport.spawn(run_client(socket, queue))?;
        let gateway = TcpRpcGateway {
            address: address.to_owned(),
            hostname: peer.ip().to_string(),
            transport: self.transport.clone(),
            requests,
            worker,
        };
        gateway.request("", Vec::new(), token).await?;
        Ok(gateway)
    }
}

impl Drop for TcpRpcService {
    fn drop(&mut self) {
        self.transport.shutdown.send_replace(true);
    }
}

#[async_trait]
impl RpcService for TcpRpcService {
    fn address(&self) -> &str {
        &self.address
    }

    fn port(&self) -> u16 {
        self.socket.port()
    }

    fn set_fault_injector(&mut self, injector: Option<Arc<dyn RpcFaultInjector>>) {
        *self.transport.injector.lock().unwrap() = injector;
    }

    fn start_server(&self, endpoint: Box<dyn RpcEndpoint>) -> Result<Arc<dyn RpcGateway>> {
        if endpoint.endpoint_id().is_empty() {
            return Err(rpc_error("empty endpoint id"));
        }
        let address = format!("tcp://{}/{}", self.socket, endpoint.endpoint_id());
        self.endpoints
            .start_server_at(endpoint, address, self.address.clone(), |_| {
                Ok(Bindings::default())
            })
    }

    async fn stop_server(&self, address: &str) -> Result<()> {
        self.endpoints.stop_server(address).await
    }

    async fn connect<G: RpcGateway + ?Sized + 'static>(&self, address: &str) -> Result<Arc<G>> {
        let gateway = Arc::new(self.open(address, None).await?);
        let mut interfaces = LocalGatewayRegistry::new(address);
        interfaces.register::<dyn RpcGateway>(gateway.clone())?;
        interfaces.register(gateway)?;
        interfaces.get()
    }

    async fn connect_fenced<G: FencedRpcGateway + ?Sized + 'static>(
        &self,
        address: &str,
        token: G::Token,
    ) -> Result<Arc<G>> {
        let bytes = (&token as &dyn Any)
            .downcast_ref::<Vec<u8>>()
            .ok_or_else(|| rpc_error("TCP fencing tokens must be byte vectors"))?;
        let gateway = Arc::new(FencedTcpRpcGateway {
            inner: self.open(address, Some(bytes)).await?,
            token: bytes.clone(),
        });
        let mut interfaces = LocalGatewayRegistry::new(address);
        interfaces.register_fenced::<dyn FencedRpcGateway<Token = Vec<u8>>>(gateway.clone())?;
        interfaces.register_fenced(gateway)?;
        interfaces.get_fenced::<G>(&token)
    }

    async fn close(&self) -> Result<()> {
        self.transport.shutdown.send_replace(true);
        let result = self.endpoints.close().await;
        self.transport.shutdown.closed().await;
        result
    }
}

/// A connected, multiplexed byte RPC interface.
pub struct TcpRpcGateway {
    address: String,
    hostname: String,
    transport: Arc<Transport>,
    requests: mpsc::Sender<(Request, Reply)>,
    worker: AbortHandle,
}

impl Drop for TcpRpcGateway {
    fn drop(&mut self) {
        // The writer may be waiting for a slot or a partial write and
        // unable to observe the last sender going away.
        self.worker.abort();
    }
}

impl TcpRpcGateway {
    async fn request(
        &self,
        method: &str,
        payload: Vec<u8>,
        token: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        let request = Request {
            request_id: 0,
            address: self.address.clone(),
            method: method.to_owned(),
            fencing_token: token.map(<[u8]>::to_vec),
            payload,
        };
        let (reply, result) = oneshot::channel();
        self.requests
            .send((request, reply))
            .await
            .map_err(|_| self.transport.disconnected())?;
        result.await.map_err(|_| self.transport.disconnected())?
    }

    async fn invoke(
        &self,
        method: &str,
        payload: Vec<u8>,
        token: Option<&[u8]>,
    ) -> Result<Vec<u8>> {
        if method.is_empty() {
            return Err(rpc_error("empty RPC method"));
        }
        // Preserve the network error for a call on an already closed gateway.
        if self.requests.is_closed() {
            return Err(self.transport.disconnected());
        }
        tokio::select! {
            _ = self.requests.closed() => return Err(self.transport.disconnected()),
            result = self.transport.before_call(&self.address, method) => result?,
        }
        self.request(method, payload, token).await
    }

    pub async fn call(&self, method: &str, payload: impl Into<Vec<u8>>) -> Result<Vec<u8>> {
        self.invoke(method, payload.into(), None).await
    }
}

impl RpcGateway for TcpRpcGateway {
    fn address(&self) -> &str {
        &self.address
    }

    fn hostname(&self) -> &str {
        &self.hostname
    }
}

/// A gateway that sends its original token on every request.
pub struct FencedTcpRpcGateway {
    inner: TcpRpcGateway,
    token: Vec<u8>,
}

impl FencedTcpRpcGateway {
    pub async fn call(&self, method: &str, payload: impl Into<Vec<u8>>) -> Result<Vec<u8>> {
        self.inner
            .invoke(method, payload.into(), Some(&self.token))
            .await
    }
}

impl RpcGateway for FencedTcpRpcGateway {
    fn address(&self) -> &str {
        self.inner.address()
    }

    fn hostname(&self) -> &str {
        self.inner.hostname()
    }
}

impl FencedRpcGateway for FencedTcpRpcGateway {
    type Token = Vec<u8>;

    fn fencing_token(&self) -> &Self::Token {
        &self.token
    }
}
