//! Shared endpoint lifecycle and mailbox dispatch, plus in-process RPC.
use crate::executor::run_shutdown;
use crate::{FencedRpcGateway, RpcAction, RpcEndpoint, RpcFaultInjector, RpcGateway, RpcService};
use async_trait::async_trait;
use rh_common_error::{ErrorCode, Result, RhError};
use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::sync::{mpsc, Arc, Mutex};
use tokio::runtime::Handle;
use tokio::sync::{oneshot, Mutex as AsyncMutex};
use tokio::task::JoinHandle;
use tokio::time::{sleep_until, Instant};

pub(crate) fn rpc_error(message: &str) -> RhError {
    RhError::new(ErrorCode::Rpc, message)
}

pub(crate) fn closed() -> RhError {
    RhError::new(ErrorCode::Cancelled, "RPC service closed")
}

struct RegisteredGateway {
    value: Box<dyn Any + Send + Sync>,
    fenced: bool,
}

/// Store the exact Arc type, including its trait-object metadata. This lets
/// a single endpoint expose several interfaces without downcasting the
/// endpoint itself or relying on unsafe trait-object conversions.
pub struct LocalGatewayRegistry {
    address: String,
    gateways: HashMap<TypeId, RegisteredGateway>,
}

impl LocalGatewayRegistry {
    pub fn new(address: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            gateways: HashMap::new(),
        }
    }

    pub fn register<G: RpcGateway + ?Sized + 'static>(&mut self, gateway: Arc<G>) -> Result<()> {
        self.insert(gateway, false)
    }

    pub fn register_fenced<G: FencedRpcGateway + ?Sized + 'static>(
        &mut self,
        gateway: Arc<G>,
    ) -> Result<()> {
        self.insert(gateway, true)
    }

    fn insert<G: RpcGateway + ?Sized + 'static>(
        &mut self,
        gateway: Arc<G>,
        fenced: bool,
    ) -> Result<()> {
        if gateway.address() != self.address {
            return Err(rpc_error("gateway address does not match endpoint"));
        }
        let key = TypeId::of::<G>();
        if self.gateways.contains_key(&key) {
            return Err(rpc_error("gateway interface already registered"));
        }
        self.gateways.insert(
            key,
            RegisteredGateway {
                value: Box::new(gateway),
                fenced,
            },
        );
        Ok(())
    }

    fn lookup<G: RpcGateway + ?Sized + 'static>(&self, fenced: bool) -> Result<Arc<G>> {
        let gateway = self
            .gateways
            .get(&TypeId::of::<G>())
            .ok_or_else(|| rpc_error("unknown RPC gateway interface"))?;
        if gateway.fenced && !fenced {
            return Err(RhError::new(ErrorCode::Fencing, "fencing token required"));
        }
        gateway
            .value
            .downcast_ref::<Arc<G>>()
            .cloned()
            .ok_or_else(|| rpc_error("gateway type mismatch"))
    }

    pub fn get<G: RpcGateway + ?Sized + 'static>(&self) -> Result<Arc<G>> {
        self.lookup(false)
    }

    pub fn get_fenced<G: FencedRpcGateway + ?Sized + 'static>(
        &self,
        token: &G::Token,
    ) -> Result<Arc<G>> {
        let gateway = self.lookup::<G>(true)?;
        if gateway.fencing_token() != token {
            return Err(RhError::new(ErrorCode::Fencing, "stale leader token"));
        }
        Ok(gateway)
    }
}

struct EndpointAddress {
    address: String,
    hostname: String,
}

impl RpcGateway for EndpointAddress {
    fn address(&self) -> &str {
        &self.address
    }
    fn hostname(&self) -> &str {
        &self.hostname
    }
}

struct Server<B> {
    endpoint: Endpoint,
    bindings: B,
}

// Reserve an address before on_start and keep it reserved until on_stop
// completes. No lifecycle callback runs under the service-wide lock.
struct Slot<B> {
    lifecycle: AsyncMutex<()>,
    server: Mutex<Option<Server<B>>>,
}

struct Registry<B> {
    closed: bool,
    servers: HashMap<String, Arc<Slot<B>>>,
}

impl<B> Registry<B> {
    fn remove(&mut self, address: &str, slot: &Arc<Slot<B>>) {
        if self
            .servers
            .get(address)
            .is_some_and(|s| Arc::ptr_eq(s, slot))
        {
            self.servers.remove(address);
        }
    }
}

// Keep the transport-specific bindings in the same slot as the endpoint.
// Resolution and enqueueing therefore always see the same generation.
pub(crate) struct Endpoints<B> {
    registry: Arc<Mutex<Registry<B>>>,
}

impl<B: Send + 'static> Endpoints<B> {
    pub(crate) fn new() -> Self {
        Self {
            registry: Arc::new(Mutex::new(Registry {
                closed: false,
                servers: HashMap::new(),
            })),
        }
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.registry.lock().unwrap().closed
    }

    fn with_server<T>(
        &self,
        address: &str,
        f: impl FnOnce(&mut Server<B>) -> Result<T>,
    ) -> Result<T> {
        let slot = {
            let registry = self.registry.lock().unwrap();
            if registry.closed {
                return Err(closed());
            }
            registry
                .servers
                .get(address)
                .cloned()
                .ok_or_else(|| rpc_error("unknown RPC address"))?
        };
        let mut server = slot.server.lock().unwrap();
        f(server
            .as_mut()
            .ok_or_else(|| rpc_error("endpoint starting or stopping"))?)
    }

    pub(crate) fn with_bindings<T>(
        &self,
        address: &str,
        f: impl FnOnce(&mut B) -> Result<T>,
    ) -> Result<T> {
        self.with_server(address, |server| f(&mut server.bindings))
    }

    pub(crate) async fn invoke<G, T>(
        &self,
        address: &str,
        resolve: impl FnOnce(&B) -> Result<Arc<G>>,
        f: impl FnOnce(Arc<G>) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        G: Send + Sync + ?Sized + 'static,
        T: Send + 'static,
    {
        let (reply, result) = oneshot::channel();
        self.with_server(address, |server| {
            let gateway = resolve(&server.bindings)?;
            server
                .endpoint
                .main_thread_executor()
                .execute(Box::new(move || {
                    let _ = reply.send(f(gateway));
                }))
        })?;
        result
            .await
            .map_err(|_| rpc_error("RPC callback cancelled"))?
    }

    pub(crate) fn start_server_at(
        &self,
        endpoint: Endpoint,
        address: String,
        hostname: String,
        make_bindings: impl FnOnce(Arc<dyn RpcGateway>) -> Result<B>,
    ) -> Result<Arc<dyn RpcGateway>> {
        if address.is_empty() {
            return Err(rpc_error("empty endpoint address"));
        }
        let gateway: Arc<dyn RpcGateway> = Arc::new(EndpointAddress {
            address: address.clone(),
            hostname,
        });
        let bindings = make_bindings(gateway.clone())?;
        let slot = Arc::new(Slot {
            lifecycle: AsyncMutex::new(()),
            server: Mutex::new(None),
        });
        let _lifecycle = slot.lifecycle.try_lock().unwrap();
        {
            let mut registry = self.registry.lock().unwrap();
            if registry.closed {
                return Err(closed());
            }
            if registry.servers.contains_key(&address) {
                return Err(rpc_error("duplicate endpoint address"));
            }
            registry.servers.insert(address.clone(), slot.clone());
        }
        match start_endpoint(endpoint) {
            Ok(endpoint) => {
                *slot.server.lock().unwrap() = Some(Server { endpoint, bindings });
                Ok(gateway)
            }
            Err(error) => {
                self.registry.lock().unwrap().remove(&address, &slot);
                Err(error)
            }
        }
    }

    // Dropping a caller's wait must not abandon a half-stopped endpoint.
    fn begin_stop(&self, address: String, slot: Arc<Slot<B>>) -> JoinHandle<Result<()>> {
        let registry = self.registry.clone();
        tokio::spawn(async move {
            let _lifecycle = slot.lifecycle.lock().await;
            let server = slot.server.lock().unwrap().take();
            let result = if let Some(server) = server {
                stop_endpoint(server.endpoint).await
            } else {
                Ok(())
            };
            registry.lock().unwrap().remove(&address, &slot);
            result
        })
    }

    pub(crate) async fn stop_server(&self, address: &str) -> Result<()> {
        let slot = self.registry.lock().unwrap().servers.get(address).cloned();
        if let Some(slot) = slot {
            wait_for_stop(self.begin_stop(address.to_owned(), slot)).await?;
        }
        Ok(())
    }

    pub(crate) async fn close(&self) -> Result<()> {
        let servers = {
            let mut registry = self.registry.lock().unwrap();
            registry.closed = true;
            registry.servers.clone()
        };
        let stops = servers
            .into_iter()
            .map(|(address, slot)| self.begin_stop(address, slot))
            .collect::<Vec<_>>();
        let mut result = Ok(());
        for stop in stops {
            result = result.and(wait_for_stop(stop).await);
        }
        result
    }
}

pub struct LocalRpcService {
    address: String,
    port: u16,
    endpoints: Endpoints<LocalGatewayRegistry>,
    injector: Option<Arc<dyn RpcFaultInjector>>,
}

impl Default for LocalRpcService {
    fn default() -> Self {
        Self::new("localhost", 0)
    }
}

impl LocalRpcService {
    pub fn new(address: impl Into<String>, port: u16) -> Self {
        Self {
            address: address.into(),
            port,
            endpoints: Endpoints::new(),
            injector: None,
        }
    }

    /// Register an additional concrete or dyn gateway at its own address.
    pub fn register_gateway<G: RpcGateway + ?Sized + 'static>(
        &self,
        gateway: Arc<G>,
    ) -> Result<()> {
        let address = gateway.address().to_owned();
        self.endpoints
            .with_bindings(&address, |gateways| gateways.register(gateway))
    }

    /// Require a token even when the caller requests the interface via connect.
    pub fn register_fenced_gateway<G: FencedRpcGateway + ?Sized + 'static>(
        &self,
        gateway: Arc<G>,
    ) -> Result<()> {
        let address = gateway.address().to_owned();
        self.endpoints
            .with_bindings(&address, |gateways| gateways.register_fenced(gateway))
    }

    async fn before_call(&self, address: &str, method: &str) -> Result<()> {
        if self.endpoints.is_closed() {
            return Err(closed());
        }
        apply_fault(self.injector.as_deref(), address, method).await
    }

    /// Dispatch a named local invocation through the endpoint's mailbox.
    pub async fn call<G, T>(
        &self,
        address: &str,
        method: &str,
        f: impl FnOnce(Arc<G>) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        G: RpcGateway + ?Sized + 'static,
        T: Send + 'static,
    {
        self.before_call(address, method).await?;
        self.endpoints
            .invoke(address, |gateways| gateways.get(), f)
            .await
    }

    pub async fn call_fenced<G, T>(
        &self,
        address: &str,
        method: &str,
        token: G::Token,
        f: impl FnOnce(Arc<G>) -> Result<T> + Send + 'static,
    ) -> Result<T>
    where
        G: FencedRpcGateway + ?Sized + 'static,
        T: Send + 'static,
    {
        self.before_call(address, method).await?;
        self.endpoints
            .invoke(address, |gateways| gateways.get_fenced::<G>(&token), f)
            .await
    }
}

pub(crate) async fn apply_fault(
    injector: Option<&dyn RpcFaultInjector>,
    address: &str,
    method: &str,
) -> Result<()> {
    if let Some(injector) = injector {
        match injector.before_call(address, method)? {
            RpcAction::Pass => {}
            RpcAction::Drop => return Err(rpc_error("RPC dropped by fault injector")),
            RpcAction::Delay(duration) => {
                let deadline = Instant::now()
                    .checked_add(duration)
                    .ok_or_else(|| rpc_error("RPC delay overflow"))?;
                sleep_until(deadline).await;
            }
        }
    }
    Ok(())
}

async fn wait_for_stop(stop: JoinHandle<Result<()>>) -> Result<()> {
    stop.await
        .map_err(|_| rpc_error("RPC shutdown cancelled"))?
}

// The executor is borrowed from the endpoint. Transfer ownership to the
// callback only after execute has accepted the message and released that borrow.
type Endpoint = Box<dyn RpcEndpoint>;

fn dispatch(
    endpoint: Endpoint,
    callback: impl FnOnce(Endpoint) + Send + 'static,
) -> std::result::Result<(), (RhError, Endpoint)> {
    if endpoint.main_thread_executor().is_main_thread() {
        callback(endpoint);
        return Ok(());
    }
    let (send, receive) = mpsc::channel();
    let submitter = std::thread::current().id();
    let (inline, fallback) = mpsc::channel();
    let command = Box::new(move || {
        let callback = if std::thread::current().id() == submitter {
            // An inline executor cannot wait for its own execute to return.
            match inline.send(callback) {
                Ok(()) => return,
                Err(error) => error.0,
            }
        } else {
            callback
        };
        if let Ok(endpoint) = receive.recv() {
            callback(endpoint);
        }
    });
    if let Err(error) = endpoint.main_thread_executor().execute(command) {
        return Err((error, endpoint));
    }
    if let Ok(callback) = fallback.try_recv() {
        callback(endpoint);
        return Ok(());
    }
    send.send(endpoint)
        .map_err(|e| (rpc_error("RPC mailbox stopped"), e.0))
}

fn start_endpoint(endpoint: Endpoint) -> Result<Endpoint> {
    let (reply, result) = mpsc::channel();
    dispatch(endpoint, move |mut ep| {
        let _ = reply.send(ep.on_start().map(|()| ep));
    })
    .map_err(|(error, _)| error)?;
    result
        .recv()
        .map_err(|_| rpc_error("RPC start cancelled"))?
}

async fn stop_endpoint(mut endpoint: Endpoint) -> Result<()> {
    if endpoint.main_thread_executor().is_main_thread() {
        return endpoint.on_stop().await;
    }
    let caller = Handle::current();
    loop {
        let (reply, result) = oneshot::channel();
        let caller = caller.clone();
        match dispatch(endpoint, move |mut ep| {
            run_shutdown(caller, async move {
                let _ = reply.send(ep.on_stop().await);
            });
        }) {
            Ok(()) => return result.await.map_err(|_| rpc_error("RPC stop cancelled"))?,
            Err((error, ep)) if error.code == ErrorCode::Backpressure => {
                endpoint = ep;
                tokio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
            Err((error, _)) => return Err(error),
        }
    }
}

#[async_trait]
impl RpcService for LocalRpcService {
    fn address(&self) -> &str {
        &self.address
    }
    fn port(&self) -> u16 {
        self.port
    }

    fn set_fault_injector(&mut self, injector: Option<Arc<dyn RpcFaultInjector>>) {
        self.injector = injector;
    }

    fn start_server(&self, endpoint: Endpoint) -> Result<Arc<dyn RpcGateway>> {
        let address = endpoint.address().to_owned();
        let hostname = endpoint.hostname().to_owned();
        self.endpoints
            .start_server_at(endpoint, address, hostname, |gateway| {
                let mut gateways = LocalGatewayRegistry::new(gateway.address());
                gateways.register(gateway)?;
                Ok(gateways)
            })
    }

    async fn stop_server(&self, address: &str) -> Result<()> {
        self.endpoints.stop_server(address).await
    }

    async fn connect<G: RpcGateway + ?Sized + 'static>(&self, address: &str) -> Result<Arc<G>> {
        self.before_call(address, "connect").await?;
        self.endpoints
            .with_bindings(address, |gateways| gateways.get())
    }

    async fn connect_fenced<G: FencedRpcGateway + ?Sized + 'static>(
        &self,
        address: &str,
        token: G::Token,
    ) -> Result<Arc<G>> {
        self.before_call(address, "connect_fenced").await?;
        self.endpoints
            .with_bindings(address, |gateways| gateways.get_fenced::<G>(&token))
    }

    async fn close(&self) -> Result<()> {
        self.endpoints.close().await
    }
}
