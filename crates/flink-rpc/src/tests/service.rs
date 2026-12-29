use super::error_code;
use crate::*;
use std::sync::Mutex;
use std::time::Instant;
use tokio::sync::Notify;
use tokio::time::timeout;

const ADDRESS: &str = "local/jobmaster";
const LIMIT: Duration = Duration::from_secs(3);

#[derive(Clone)]
struct Endpoint {
    address: &'static str,
    executor: Arc<dyn MainThreadExecutor>,
    events: Arc<Mutex<Vec<&'static str>>>,
    fail_start: bool,
    fail_stop: bool,
    stop_gate: Option<Arc<(Notify, Notify)>>,
}

impl Endpoint {
    fn new(executor: impl MainThreadExecutor + 'static) -> Self {
        Self {
            address: ADDRESS,
            executor: Arc::new(executor),
            events: Arc::default(),
            fail_start: false,
            fail_stop: false,
            stop_gate: None,
        }
    }
}

impl RpcGateway for Endpoint {
    fn address(&self) -> &str {
        self.address
    }
    fn hostname(&self) -> &str {
        "local"
    }
}

#[async_trait]
impl RpcEndpoint for Endpoint {
    fn endpoint_id(&self) -> &str {
        "jobmaster"
    }
    fn main_thread_executor(&self) -> &dyn MainThreadExecutor {
        self.executor.as_ref()
    }
    fn on_start(&mut self) -> Result<()> {
        assert!(self.executor.is_main_thread());
        self.events.lock().unwrap().push("start");
        if self.fail_start {
            return Err(RhError::new(ErrorCode::Config, "start failed"));
        }
        Ok(())
    }
    async fn on_stop(&mut self) -> Result<()> {
        if let Some(gate) = &self.stop_gate {
            gate.0.notify_one();
            gate.1.notified().await;
        }
        assert!(self.executor.is_main_thread());
        tokio::task::yield_now().await;
        assert!(self.executor.is_main_thread());
        self.events.lock().unwrap().push("stop");
        if self.fail_stop {
            return Err(RhError::new(ErrorCode::Io, "stop failed"));
        }
        Ok(())
    }
}

#[derive(Clone, Eq, PartialEq, Debug)]
struct Epoch(u64);
impl FencingToken for Epoch {}

struct Gateway(Epoch);
impl RpcGateway for Gateway {
    fn address(&self) -> &str {
        ADDRESS
    }
    fn hostname(&self) -> &str {
        "local"
    }
}
impl FencedRpcGateway for Gateway {
    type Token = Epoch;
    fn fencing_token(&self) -> &Epoch {
        &self.0
    }
}

trait Leader: FencedRpcGateway<Token = Epoch> {
    fn epoch(&self) -> u64;
}
impl Leader for Gateway {
    fn epoch(&self) -> u64 {
        self.0 .0
    }
}

trait Reader: RpcGateway {
    fn read(&self) -> u64;
}
impl Reader for Gateway {
    fn read(&self) -> u64 {
        self.0 .0
    }
}

#[tokio::test]
async fn addresses_are_unique_and_lifecycle_runs_on_the_endpoint_mailbox() -> Result<()> {
    let service = LocalRpcService::new("host", 42);
    assert_eq!((service.address(), service.port()), ("host", 42));
    let executor = TokioMainThreadExecutor::new(8)?;
    let endpoint = Endpoint::new(executor.clone());
    assert_eq!(
        error_code(service.connect::<dyn RpcGateway>(ADDRESS).await),
        ErrorCode::Rpc
    );
    let gateway = service.start_server(Box::new(endpoint.clone()))?;
    assert_eq!((gateway.address(), gateway.hostname()), (ADDRESS, "local"));
    assert_eq!(
        error_code(service.start_server(Box::new(endpoint.clone()))),
        ErrorCode::Rpc
    );
    let connected = service.connect::<dyn RpcGateway>(ADDRESS).await?;
    assert!(Arc::ptr_eq(&connected, &gateway));
    assert_eq!(*endpoint.events.lock().unwrap(), ["start"]);
    let events = endpoint.events.clone();
    executor.execute(Box::new(move || events.lock().unwrap().push("call")))?;
    let (a, b) = timeout(LIMIT, async {
        tokio::join!(service.stop_server(ADDRESS), service.stop_server(ADDRESS))
    })
    .await
    .unwrap();
    a?;
    b?;
    assert_eq!(*endpoint.events.lock().unwrap(), ["start", "call", "stop"]);
    assert!(service.connect::<dyn RpcGateway>(ADDRESS).await.is_err());
    service.start_server(Box::new(endpoint.clone()))?;
    service.close().await?;
    service.close().await?;
    assert_eq!(
        *endpoint.events.lock().unwrap(),
        ["start", "call", "stop", "start", "stop"]
    );
    assert_eq!(
        error_code(service.connect::<dyn RpcGateway>(ADDRESS).await),
        ErrorCode::Cancelled
    );
    assert_eq!(
        error_code(service.start_server(Box::new(endpoint))),
        ErrorCode::Cancelled
    );
    executor.close().await
}

#[tokio::test]
async fn failed_start_rolls_back_address_and_close_attempts_every_stop() -> Result<()> {
    let service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(4)?;
    let mut endpoint = Endpoint::new(executor.clone());
    endpoint.fail_start = true;
    assert_eq!(
        error_code(service.start_server(Box::new(endpoint.clone()))),
        ErrorCode::Config
    );
    assert!(service.connect::<dyn RpcGateway>(ADDRESS).await.is_err());
    endpoint.fail_start = false;
    endpoint.fail_stop = true;
    service.start_server(Box::new(endpoint.clone()))?;
    let mut other = Endpoint::new(MailboxMainThreadExecutor::new("legacy", 4)?);
    other.address = "local/other";
    service.start_server(Box::new(other.clone()))?;
    assert_eq!(error_code(service.close().await), ErrorCode::Io);
    assert_eq!(*endpoint.events.lock().unwrap(), ["start", "start", "stop"]);
    assert_eq!(*other.events.lock().unwrap(), ["start", "stop"]);
    assert!(service
        .connect::<dyn RpcGateway>(other.address())
        .await
        .is_err());
    executor.close().await
}

#[tokio::test]
async fn concrete_and_dyn_gateway_registration_is_type_and_address_safe() -> Result<()> {
    let service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(8)?;
    let endpoint = Endpoint::new(executor.clone());
    let gateway = Arc::new(Gateway(Epoch(7)));
    assert!(service.register_gateway(gateway.clone()).is_err());
    service.start_server(Box::new(endpoint))?;
    service.register_gateway::<dyn Reader>(gateway.clone())?;
    assert!(service
        .register_gateway::<dyn Reader>(gateway.clone())
        .is_err());
    assert!(service.connect::<Gateway>(ADDRESS).await.is_err());
    let reader = service.connect::<dyn Reader>(ADDRESS).await?;
    assert_eq!(reader.read(), 7);
    let handle = executor.clone();
    assert_eq!(
        service
            .call::<dyn Reader, _>(ADDRESS, "read", move |g| {
                assert!(handle.is_main_thread());
                Ok(g.read())
            })
            .await?,
        7
    );
    service.register_gateway(gateway.clone())?;
    assert!(Arc::ptr_eq(
        &service.connect::<Gateway>(ADDRESS).await?,
        &gateway
    ));
    let mut wrong = LocalGatewayRegistry::new("local/another");
    assert_eq!(error_code(wrong.register(gateway)), ErrorCode::Rpc);
    service.stop_server(ADDRESS).await?;
    assert!(service.connect::<dyn Reader>(ADDRESS).await.is_err());
    executor.close().await
}

#[tokio::test]
async fn fenced_interface_rejects_missing_and_stale_tokens_across_restarts() -> Result<()> {
    let service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(4)?;
    let endpoint = Endpoint::new(executor.clone());
    for epoch in [1, 2] {
        service.start_server(Box::new(endpoint.clone()))?;
        service.register_fenced_gateway::<dyn Leader>(Arc::new(Gateway(Epoch(epoch))))?;
        assert_eq!(
            error_code(service.connect::<dyn Leader>(ADDRESS).await),
            ErrorCode::Fencing
        );
        assert_eq!(
            error_code(
                service
                    .connect_fenced::<dyn Leader>(ADDRESS, Epoch(epoch - 1))
                    .await
            ),
            ErrorCode::Fencing
        );
        let leader = service
            .connect_fenced::<dyn Leader>(ADDRESS, Epoch(epoch))
            .await?;
        assert_eq!(leader.epoch(), epoch);
        assert_eq!(
            error_code(
                service
                    .call_fenced::<dyn Leader, ()>(ADDRESS, "stale", Epoch(epoch - 1), |_| panic!(
                        "stale RPC ran"
                    ))
                    .await
            ),
            ErrorCode::Fencing
        );
        assert_eq!(
            service
                .call_fenced::<dyn Leader, _>(ADDRESS, "epoch", Epoch(epoch), |g| Ok(g.epoch()))
                .await?,
            epoch
        );
        service.stop_server(ADDRESS).await?;
    }
    executor.close().await
}

struct Faults;

impl RpcFaultInjector for Faults {
    fn before_call(&self, address: &str, method: &str) -> Result<RpcAction> {
        assert_eq!(address, ADDRESS);
        match method {
            "connect" | "lost" => Ok(RpcAction::Drop),
            "connect_fenced" | "slow" => Ok(RpcAction::Delay(Duration::from_millis(20))),
            "error" => Err(RhError::new(ErrorCode::Network, "injected error")),
            _ => Ok(RpcAction::Pass),
        }
    }
}

#[tokio::test]
async fn fault_injection_covers_connections_and_named_mailbox_calls() -> Result<()> {
    let mut service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(8)?;
    service.start_server(Box::new(Endpoint::new(executor.clone())))?;
    let gateway = Arc::new(Gateway(Epoch(9)));
    service.register_gateway::<dyn Reader>(gateway.clone())?;
    service.register_fenced_gateway::<dyn Leader>(gateway)?;
    service.set_fault_injector(Some(Arc::new(Faults)));
    assert_eq!(
        error_code(service.connect::<dyn Reader>(ADDRESS).await),
        ErrorCode::Rpc
    );
    assert_eq!(
        error_code(
            service
                .call::<dyn Reader, ()>(ADDRESS, "lost", |_| panic!("dropped call ran"))
                .await
        ),
        ErrorCode::Rpc
    );
    assert_eq!(
        error_code(
            service
                .call::<dyn Reader, ()>(ADDRESS, "error", |_| Ok(()))
                .await
        ),
        ErrorCode::Network
    );
    assert_eq!(
        service
            .call::<dyn Reader, _>(ADDRESS, "pass", |r| Ok(r.read()))
            .await?,
        9
    );
    let start = Instant::now();
    let mut delayed = Box::pin(service.connect_fenced::<dyn Leader>(ADDRESS, Epoch(9)));
    tokio::select! {
        biased;
        _ = &mut delayed => panic!("fault delay blocked the runtime"),
        _ = tokio::task::yield_now() => {}
    }
    assert_eq!(timeout(LIMIT, delayed).await.unwrap()?.epoch(), 9);
    assert!(start.elapsed() >= Duration::from_millis(20));
    let start = Instant::now();
    assert_eq!(
        service
            .call::<dyn Reader, _>(ADDRESS, "slow", |r| Ok(r.read()))
            .await?,
        9
    );
    assert!(start.elapsed() >= Duration::from_millis(20));
    service.set_fault_injector(None);
    assert_eq!(service.connect::<dyn Reader>(ADDRESS).await?.read(), 9);
    service.close().await?;
    executor.close().await
}

#[tokio::test]
async fn delayed_fenced_connection_checks_the_current_generation_after_waiting() -> Result<()> {
    let mut service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(4)?;
    let endpoint = Endpoint::new(executor.clone());
    service.start_server(Box::new(endpoint.clone()))?;
    service.register_fenced_gateway(Arc::new(Gateway(Epoch(4))))?;
    service.set_fault_injector(Some(Arc::new(Faults)));
    let mut delayed = service.connect_fenced::<Gateway>(ADDRESS, Epoch(4));
    tokio::select! {
        biased;
        _ = &mut delayed => panic!("expected pending connection"),
        _ = tokio::task::yield_now() => {}
    }
    service.stop_server(ADDRESS).await?;
    service.start_server(Box::new(endpoint))?;
    service.register_fenced_gateway(Arc::new(Gateway(Epoch(5))))?;
    assert_eq!(error_code(delayed.await), ErrorCode::Fencing);
    service.close().await?;
    executor.close().await
}

#[tokio::test]
async fn cancellation_of_a_stop_wait_does_not_free_the_address_early() -> Result<()> {
    let service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(4)?;
    let mut endpoint = Endpoint::new(executor.clone());
    let gate = Arc::new((Notify::new(), Notify::new()));
    endpoint.stop_gate = Some(gate.clone());
    service.start_server(Box::new(endpoint.clone()))?;
    let mut stop = service.stop_server(ADDRESS);
    tokio::select! {
        _ = &mut stop => panic!("stop returned before cleanup"),
        entered = timeout(LIMIT, gate.0.notified()) => entered.unwrap(),
    }
    drop(stop);
    assert!(service.start_server(Box::new(endpoint.clone())).is_err());
    assert!(service.connect::<dyn RpcGateway>(ADDRESS).await.is_err());
    let mut wait_again = service.stop_server(ADDRESS);
    tokio::select! {
        biased;
        _ = &mut wait_again => panic!("second stop did not wait for cleanup"),
        _ = tokio::task::yield_now() => {}
    }
    gate.1.notify_one();
    timeout(LIMIT, wait_again).await.unwrap()?;
    assert_eq!(*endpoint.events.lock().unwrap(), ["start", "stop"]);
    executor.close().await
}

#[tokio::test]
async fn service_shutdown_waits_for_a_full_mailbox_instead_of_losing_on_stop() -> Result<()> {
    let service = LocalRpcService::default();
    let executor = TokioMainThreadExecutor::new(1)?;
    let endpoint = Endpoint::new(executor.clone());
    service.start_server(Box::new(endpoint.clone()))?;
    let (started, running) = oneshot::channel();
    let (release, blocked) = mpsc::channel();
    executor.execute(Box::new(move || {
        started.send(()).unwrap();
        blocked.recv_timeout(LIMIT).unwrap();
    }))?;
    running.await.unwrap();
    let events = endpoint.events.clone();
    executor.execute(Box::new(move || events.lock().unwrap().push("queued")))?;
    let mut close = service.close();
    tokio::select! {
        _ = &mut close => panic!("closed before the queue drained"),
        _ = tokio::time::sleep(Duration::from_millis(5)) => {}
    }
    release.send(()).unwrap();
    timeout(LIMIT, close).await.unwrap()?;
    assert_eq!(
        *endpoint.events.lock().unwrap(),
        ["start", "queued", "stop"]
    );
    executor.close().await
}
