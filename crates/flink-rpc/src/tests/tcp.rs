use super::error_code;
use crate::tcp::wire::{Request, Response};
use crate::tcp::MAX_IN_FLIGHT;
use crate::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio::time::{timeout, Instant};

const HOST: &str = "127.0.0.1";
const LIMIT: Duration = Duration::from_secs(3);
const FAST_FAIL: Duration = Duration::from_millis(300);

#[derive(Clone)]
struct Endpoint {
    executor: TokioMainThreadExecutor,
    submissions: Arc<AtomicUsize>,
    events: Arc<Mutex<Vec<&'static str>>>,
}

impl Endpoint {
    fn new() -> Result<Self> {
        Ok(Self {
            executor: TokioMainThreadExecutor::new(128)?,
            submissions: Arc::default(),
            events: Arc::default(),
        })
    }

    fn submitted(&self) -> usize {
        self.submissions.load(Ordering::SeqCst)
    }

    fn echo(&self) -> Arc<TcpRpcHandler> {
        let executor = self.executor.clone();
        Arc::new(move |payload| {
            assert!(executor.is_main_thread());
            Ok(payload)
        })
    }
}

impl MainThreadExecutor for Endpoint {
    fn execute(&self, task: RpcTask) -> Result<()> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        self.executor.execute(task)
    }

    fn is_main_thread(&self) -> bool {
        self.executor.is_main_thread()
    }
}

impl RpcGateway for Endpoint {
    fn address(&self) -> &str {
        "local/leader"
    }

    fn hostname(&self) -> &str {
        "local"
    }
}

#[async_trait]
impl RpcEndpoint for Endpoint {
    fn endpoint_id(&self) -> &str {
        "leader"
    }

    fn main_thread_executor(&self) -> &dyn MainThreadExecutor {
        self
    }

    fn on_start(&mut self) -> Result<()> {
        assert!(self.is_main_thread());
        self.events.lock().unwrap().push("start");
        Ok(())
    }

    async fn on_stop(&mut self) -> Result<()> {
        assert!(self.is_main_thread());
        tokio::task::yield_now().await;
        assert!(self.is_main_thread());
        self.events.lock().unwrap().push("stop");
        Ok(())
    }
}

fn register_blocked(
    server: &TcpRpcService,
    address: &str,
) -> Result<(Arc<Notify>, mpsc::Sender<()>)> {
    let entered = Arc::new(Notify::new());
    let started = entered.clone();
    let (release, wait) = mpsc::channel();
    let wait = Mutex::new(wait);
    server.register_handler(
        address,
        "blocked",
        Arc::new(move |payload| {
            started.notify_one();
            wait.lock().unwrap().recv_timeout(LIMIT).unwrap();
            Ok(payload)
        }),
    )?;
    Ok((entered, release))
}

#[tokio::test]
async fn loopback_multiplexes_calls_and_propagates_remote_errors() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let client = TcpRpcService::bind(HOST, 0).await?;
    assert_eq!(server.address(), HOST);
    assert_ne!(server.port(), 0);
    assert_ne!(server.port(), client.port());
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    assert_eq!(address, format!("tcp://{HOST}:{}/leader", server.port()));
    server.register_handler(address, "echo", endpoint.echo())?;
    server.register_handler(
        address,
        "fail",
        Arc::new(|_| Err(RhError::new(ErrorCode::State, "state unavailable"))),
    )?;
    let missing = format!("{address}-missing");
    assert_eq!(
        error_code(client.connect::<TcpRpcGateway>(&missing).await),
        ErrorCode::Rpc
    );
    let gateway = client.connect::<TcpRpcGateway>(address).await?;
    assert_eq!((gateway.address(), gateway.hostname()), (address, HOST));
    assert_eq!(gateway.call("echo", [0, 1, 255]).await?, [0, 1, 255]);
    let error = gateway.call("fail", []).await.unwrap_err();
    assert_eq!(error.code, ErrorCode::State);
    assert_eq!(error.message, "state unavailable");

    // A response for a later request must get through while an earlier call
    // is still running on the mailbox, on the very same gateway connection.
    let (entered, release) = register_blocked(&server, address)?;
    let other = gateway.clone();
    let blocked = tokio::spawn(async move { other.call("blocked", b"first").await });
    timeout(LIMIT, entered.notified()).await.unwrap();
    let unknown = timeout(LIMIT, gateway.call("unknown", [])).await.unwrap();
    assert_eq!(error_code(unknown), ErrorCode::Rpc);
    release.send(()).unwrap();
    assert_eq!(blocked.await.unwrap()?, b"first");

    let mut calls = JoinSet::new();
    for id in 0..96u8 {
        let gateway = gateway.clone();
        calls.spawn(async move {
            let payload = vec![id; 4096 + id as usize];
            assert_eq!(
                gateway.call("echo", payload.clone()).await.unwrap(),
                payload
            );
        });
    }
    timeout(LIMIT, async {
        while let Some(done) = calls.join_next().await {
            done.unwrap();
        }
    })
    .await
    .unwrap();
    client.close().await?;
    server.close().await?;
    endpoint.executor.close().await
}

#[tokio::test]
async fn handshake_and_each_call_check_the_current_token_before_enqueueing() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let client = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    server.register_handler(address, "echo", endpoint.echo())?;
    let plain = client.connect::<TcpRpcGateway>(address).await?;
    server.stop_server(address).await?;

    // A present empty token is distinct from a missing token on the wire.
    server.start_server(Box::new(endpoint.clone()))?;
    server.register_fenced_handler(address, "echo", vec![], endpoint.echo())?;
    let before = endpoint.submitted();
    assert_eq!(
        error_code(client.connect::<TcpRpcGateway>(address).await),
        ErrorCode::Fencing
    );
    assert_eq!(error_code(plain.call("echo", []).await), ErrorCode::Fencing);
    assert_eq!(
        error_code(
            client
                .connect_fenced::<FencedTcpRpcGateway>(address, vec![9])
                .await
        ),
        ErrorCode::Fencing
    );
    let old = client
        .connect_fenced::<FencedTcpRpcGateway>(address, vec![])
        .await?;
    assert_eq!(endpoint.submitted(), before);
    assert_eq!(old.call("echo", b"first").await?, b"first");
    server.stop_server(address).await?;

    server.start_server(Box::new(endpoint.clone()))?;
    let token = vec![0, 255, 2];
    server.register_fenced_handler(address, "echo", token.clone(), endpoint.echo())?;
    let before = endpoint.submitted();
    assert_eq!(error_code(old.call("echo", []).await), ErrorCode::Fencing);
    assert_eq!(
        error_code(old.call("unknown", []).await),
        ErrorCode::Fencing
    );
    assert_eq!(error_code(plain.call("echo", []).await), ErrorCode::Fencing);
    assert_eq!(endpoint.submitted(), before);
    let leader = client
        .connect_fenced::<FencedTcpRpcGateway>(address, token.clone())
        .await?;
    assert_eq!(leader.fencing_token(), &token);
    assert_eq!(leader.call("echo", b"second").await?, b"second");
    assert_eq!(endpoint.submitted(), before + 1);

    client.close().await?;
    server.close().await?;
    assert_eq!(
        *endpoint.events.lock().unwrap(),
        ["start", "stop", "start", "stop", "start", "stop"]
    );
    endpoint.executor.close().await
}

struct Faults(String);

impl RpcFaultInjector for Faults {
    fn before_call(&self, address: &str, method: &str) -> Result<RpcAction> {
        assert_eq!(address, self.0);
        Ok(match method {
            "connect" | "lost" => RpcAction::Drop,
            "connect_fenced" => RpcAction::Delay(Duration::from_secs(60)),
            "slow" => RpcAction::Delay(Duration::from_millis(20)),
            _ => RpcAction::Pass,
        })
    }
}

#[tokio::test]
async fn client_close_cancels_a_delayed_connect_and_an_outstanding_call() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let mut client = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    let (entered, release) = register_blocked(&server, address)?;
    let gateway = client.connect::<TcpRpcGateway>(address).await?;
    let pending = tokio::spawn(async move { gateway.call("blocked", []).await });
    timeout(LIMIT, entered.notified()).await.unwrap();

    client.set_fault_injector(Some(Arc::new(Faults(address.to_owned()))));
    let mut delayed = client.connect_fenced::<FencedTcpRpcGateway>(address, vec![1]);
    tokio::select! {
        biased;
        _ = &mut delayed => panic!("expected a pending connection"),
        _ = tokio::task::yield_now() => {}
    }
    timeout(LIMIT, client.close()).await.unwrap()?;
    assert_eq!(
        error_code(timeout(LIMIT, delayed).await.unwrap()),
        ErrorCode::Cancelled
    );
    assert_eq!(
        error_code(timeout(LIMIT, pending).await.unwrap().unwrap()),
        ErrorCode::Cancelled
    );
    release.send(()).unwrap();
    server.close().await?;
    endpoint.executor.close().await
}

#[tokio::test]
async fn faults_apply_to_handshakes_and_existing_tcp_gateways() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let mut client = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    for method in ["lost", "slow", "pass"] {
        server.register_handler(address, method, endpoint.echo())?;
    }
    let gateway = client.connect::<TcpRpcGateway>(address).await?;
    client.set_fault_injector(Some(Arc::new(Faults(address.to_owned()))));
    let before = endpoint.submitted();
    assert_eq!(
        error_code(client.connect::<dyn RpcGateway>(address).await),
        ErrorCode::Rpc
    );
    assert_eq!(error_code(gateway.call("lost", []).await), ErrorCode::Rpc);
    assert_eq!(endpoint.submitted(), before);
    let start = Instant::now();
    let delayed = gateway.call("slow", [1]);
    tokio::pin!(delayed);
    tokio::select! {
        biased;
        _ = &mut delayed => panic!("fault delay blocked the runtime"),
        _ = tokio::task::yield_now() => {}
    }
    assert_eq!(gateway.call("pass", [2]).await?, [2]);
    assert_eq!(timeout(LIMIT, delayed).await.unwrap()?, [1]);
    assert!(start.elapsed() >= Duration::from_millis(20));
    client.set_fault_injector(None);
    assert_eq!(gateway.call("lost", [3]).await?, [3]);
    client.close().await?;
    server.close().await?;
    endpoint.executor.close().await
}

#[tokio::test]
async fn stop_removes_handlers_and_close_releases_listener_and_connections() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let client = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    server.register_handler(address, "echo", endpoint.echo())?;
    let gateway = client.connect::<TcpRpcGateway>(address).await?;
    server.stop_server(address).await?;
    server.stop_server(address).await?;
    assert_eq!(error_code(gateway.call("echo", []).await), ErrorCode::Rpc);
    assert_eq!(
        error_code(client.connect::<dyn RpcGateway>(address).await),
        ErrorCode::Rpc
    );
    assert_eq!(*endpoint.events.lock().unwrap(), ["start", "stop"]);

    server.start_server(Box::new(endpoint.clone()))?;
    assert_eq!(error_code(gateway.call("echo", []).await), ErrorCode::Rpc);
    server.register_handler(address, "echo", endpoint.echo())?;
    let peer = (server.address(), server.port());
    let mut partial = TcpStream::connect(peer).await?;
    partial.write_all(&[0, 0]).await?;
    assert_eq!(gateway.call("echo", [7]).await?, [7]);

    timeout(LIMIT, server.close()).await.unwrap()?;
    server.close().await?;
    assert_eq!(
        *endpoint.events.lock().unwrap(),
        ["start", "stop", "start", "stop"]
    );
    assert!(TcpStream::connect(peer).await.is_err());
    assert!(matches!(
        timeout(LIMIT, partial.read_u8()).await,
        Ok(Err(_))
    ));
    assert_eq!(
        error_code(timeout(LIMIT, gateway.call("echo", [])).await.unwrap()),
        ErrorCode::Network
    );
    assert_eq!(
        error_code(server.start_server(Box::new(endpoint.clone()))),
        ErrorCode::Cancelled
    );
    client.close().await?;
    assert_eq!(
        error_code(client.connect::<TcpRpcGateway>(address).await),
        ErrorCode::Cancelled
    );
    endpoint.executor.close().await
}

#[tokio::test]
async fn abrupt_disconnect_mid_reply_fails_all_in_flight_and_queued_calls() -> Result<()> {
    let client = TcpRpcService::bind(HOST, 0).await?;
    let listener = TcpListener::bind((HOST, 0)).await?;
    let address = format!("tcp://{}/leader", listener.local_addr()?);
    for reset in [false, true] {
        let accept = async {
            let (mut peer, _) = listener.accept().await?;
            let handshake = Request::read(&mut peer).await?;
            assert!(handshake.method.is_empty());
            let reply = Response {
                request_id: handshake.request_id,
                result: Ok(Vec::new()),
            };
            peer.write_all(&reply.encode()?).await?;
            Ok::<_, RhError>(peer)
        };
        let (gateway, mut peer) = timeout(LIMIT, async {
            tokio::try_join!(client.connect::<TcpRpcGateway>(&address), accept)
        })
        .await
        .unwrap()?;

        let mut calls = JoinSet::new();
        for _ in 0..MAX_IN_FLIGHT {
            let gateway = gateway.clone();
            calls.spawn(async move { gateway.call("echo", []).await });
        }
        let mut request_id = 0;
        for _ in 0..MAX_IN_FLIGHT {
            request_id = timeout(LIMIT, Request::read(&mut peer))
                .await
                .unwrap()?
                .request_id;
        }
        // The writer is now waiting for a slot, independently of the reader.
        let queued = gateway.call("queued", []);
        tokio::pin!(queued);
        tokio::select! {
            biased;
            _ = &mut queued => panic!("a full RPC window must backpressure the next call"),
            _ = tokio::task::yield_now() => {}
        }
        let reply = Response {
            request_id,
            result: Ok(vec![1, 2, 3]),
        }
        .encode()?;
        peer.write_all(&reply[..reply.len() - 1]).await?;
        if reset {
            peer.set_zero_linger()?;
        }
        let start = Instant::now();
        drop(peer);
        timeout(FAST_FAIL, async {
            let check = |error: RhError| {
                assert_eq!(error.code, ErrorCode::Network);
                assert!(error.message.contains("disconnected"), "{error}");
            };
            check(queued.await.unwrap_err());
            while let Some(call) = calls.join_next().await {
                check(call.unwrap().unwrap_err());
            }
            check(gateway.call("echo", []).await.unwrap_err());
        })
        .await
        .expect("RPCs hung after peer disconnect");
        assert!(start.elapsed() < FAST_FAIL);
    }
    timeout(FAST_FAIL, client.close()).await.unwrap()
}

#[tokio::test]
async fn abrupt_client_eof_at_full_dispatch_capacity_closes_the_server_socket() -> Result<()> {
    let server = TcpRpcService::bind(HOST, 0).await?;
    let endpoint = Endpoint::new()?;
    let handle = server.start_server(Box::new(endpoint.clone()))?;
    let address = handle.address();
    let (entered, release) = register_blocked(&server, address)?;
    server.register_handler(address, "echo", endpoint.echo())?;
    let mut peer = TcpStream::connect((HOST, server.port())).await?;
    let before = endpoint.submitted();
    for id in 0..MAX_IN_FLIGHT {
        let request = Request {
            request_id: id as u64,
            address: address.to_owned(),
            method: if id == 0 { "blocked" } else { "echo" }.into(),
            fencing_token: None,
            payload: Vec::new(),
        };
        peer.write_all(&request.encode()?).await?;
        if id == 0 {
            timeout(LIMIT, entered.notified()).await.unwrap();
        }
    }
    timeout(LIMIT, async {
        while endpoint.submitted() < before + MAX_IN_FLIGHT {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // Leave a partial length prefix and keep the read half to observe the
    // server exiting before the blocked handler is allowed to complete.
    peer.write_all(&[0, 0]).await?;
    peer.shutdown().await?;
    assert_eq!(timeout(FAST_FAIL, peer.read(&mut [0])).await.unwrap()?, 0);
    release.send(()).unwrap();
    timeout(LIMIT, server.close()).await.unwrap()?;
    endpoint.executor.close().await
}
