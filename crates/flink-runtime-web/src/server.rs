mod checkpoints;
mod jars;
mod jobs;
mod managers;
mod metrics;
mod query;
mod vertices;

use super::{
    graph::parse_submission,
    http::{path_and_query, read_request, rest_path, Request, ResponseBody},
    static_assets::{Asset, AssetPath, StaticAssets},
    JobList, SavepointRequest, WebMonitorBackend, WebUiConfig,
};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Serialize;
use serde_json::json;
use std::{io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::AsyncWriteExt,
    net::{TcpListener, TcpStream, ToSocketAddrs},
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::timeout,
};

const IO_TIMEOUT: Duration = Duration::from_secs(10);
const MAX_CONNECTIONS: usize = 128;
const OK: &str = "200 OK";
const BAD_REQUEST: &str = "400 Bad Request";
const NOT_FOUND: &str = "404 Not Found";
const INTERNAL: &str = "500 Internal Server Error";

/// HTTP listener serving the monitoring REST API and Web UI.
///
/// Restrict access to trusted submitters. Planning or running an uploaded JAR
/// executes its main method in a local JVM with the monitor's permissions.
/// Uploads require Info-ZIP's `unzip` and live in private subdirectories of
/// `FLINK_WEB_JAR_DIR` (default: the system temporary directory) until deletion
/// or monitor shutdown.
pub struct WebMonitorServer {
    address: SocketAddr,
    stop: watch::Sender<()>,
    task: JoinHandle<Result<()>>,
}

impl WebMonitorServer {
    /// Start the monitor with automatic dashboard discovery.
    pub async fn bind(
        address: impl ToSocketAddrs,
        backend: impl WebMonitorBackend,
    ) -> Result<Self> {
        Self::bind_with_config(address, backend, WebUiConfig::default()).await
    }

    /// Start the monitor with a configurable dashboard directory.
    pub async fn bind_with_config(
        address: impl ToSocketAddrs,
        backend: impl WebMonitorBackend,
        config: WebUiConfig,
    ) -> Result<Self> {
        Self::bind_with_assets(address, backend, config.discover().await?).await
    }

    /// Serve a forwarding listener over loopback. REST responses advertise the
    /// already bound public socket while `local_addr` remains the proxy target.
    pub async fn bind_behind_proxy(
        public_listener: &TcpListener,
        backend: impl WebMonitorBackend,
    ) -> Result<Self> {
        let assets = WebUiConfig::default().discover().await?;
        Self::start(
            TcpListener::bind("127.0.0.1:0").await?,
            backend,
            assets,
            Some(public_listener.local_addr()?),
        )
    }

    /// Start a listener with the selected dashboard source.
    pub(crate) async fn bind_with_assets(
        address: impl ToSocketAddrs,
        backend: impl WebMonitorBackend,
        assets: StaticAssets,
    ) -> Result<Self> {
        Self::start(TcpListener::bind(address).await?, backend, assets, None)
    }

    fn start(
        listener: TcpListener,
        backend: impl WebMonitorBackend,
        assets: StaticAssets,
        public_address: Option<SocketAddr>,
    ) -> Result<Self> {
        let address = listener.local_addr()?;
        let (stop, receiver) = watch::channel(());
        let monitor = Arc::new(Monitor {
            address: public_address.unwrap_or(address),
            backend,
            assets,
            requirements: jobs::Requirements::default(),
            jars: jars::Repository::default(),
        });
        let task = tokio::spawn(serve(listener, monitor, receiver));
        Ok(Self {
            address,
            stop,
            task,
        })
    }

    /// Return the bound socket address, including the port selected for port zero.
    pub fn local_addr(&self) -> SocketAddr {
        self.address
    }

    /// Close idle connections and wait for already dispatched operations to finish.
    pub async fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.task
            .await
            .map_err(|e| RhError::new(ErrorCode::Internal, e.to_string()))?
    }
}

struct Monitor<B> {
    address: SocketAddr,
    backend: B,
    assets: StaticAssets,
    requirements: jobs::Requirements,
    jars: jars::Repository,
}

async fn serve(
    listener: TcpListener,
    monitor: Arc<Monitor<impl WebMonitorBackend>>,
    mut stop: watch::Receiver<()>,
) -> Result<()> {
    let mut connections = JoinSet::new();
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            Some(_) = connections.join_next(), if !connections.is_empty() => {},
            accepted = listener.accept(), if connections.len() < MAX_CONNECTIONS => {
                let (socket, _) = accepted?;
                connections.spawn(handle(socket, monitor.clone(), stop.clone()));
            }
        }
    }
    drop(listener);
    while connections.join_next().await.is_some() {}
    Ok(())
}

async fn handle(
    mut socket: TcpStream,
    monitor: Arc<Monitor<impl WebMonitorBackend>>,
    mut stop: watch::Receiver<()>,
) {
    let request = tokio::select! {
        _ = stop.changed() => return,
        result = timeout(IO_TIMEOUT, read_request(&mut socket)) => result,
    };
    let mut head = false;
    let response = match request {
        Ok(Ok(request)) => {
            head = request.method == "HEAD";
            route(request, &monitor).await.unwrap_or_else(|error| {
                let status = match error.code() {
                    ErrorCode::Config => BAD_REQUEST,
                    ErrorCode::State => "409 Conflict",
                    ErrorCode::Network | ErrorCode::Backpressure | ErrorCode::Rpc => {
                        "503 Service Unavailable"
                    }
                    _ => INTERNAL,
                };
                Response::error(status, &error.message)
            })
        }
        Ok(Err(error)) => {
            let status = match error.kind() {
                io::ErrorKind::FileTooLarge => "413 Payload Too Large",
                io::ErrorKind::Unsupported => "417 Expectation Failed",
                _ => BAD_REQUEST,
            };
            Response::error(status, &error.to_string())
        }
        Err(_) => Response::error("408 Request Timeout", "Request timed out"),
    };
    let _ = timeout(IO_TIMEOUT, response.write(&mut socket, head)).await;
}

struct Response {
    status: &'static str,
    content_type: &'static str,
    allow: Option<&'static str>,
    cache_control: Option<&'static str>,
    body: ResponseBody,
}

impl Response {
    fn asset(asset: Asset) -> Self {
        Self {
            status: OK,
            content_type: asset.content_type,
            allow: None,
            cache_control: Some(asset.cache_control),
            body: asset.body,
        }
    }

    fn json(status: &'static str, value: impl Serialize) -> Self {
        match serde_json::to_vec(&value) {
            Ok(body) => Self {
                status,
                body: ResponseBody::Bytes(body.into()),
                allow: None,
                cache_control: None,
                content_type: "application/json; charset=utf-8",
            },
            Err(_) => Self::error(INTERNAL, "Could not serialize response"),
        }
    }

    fn log(mut text: String, query: &str) -> Result<Self> {
        let start = query::log_suffix(&text, query)?;
        text.drain(..start);
        Ok(Self {
            status: OK,
            content_type: "text/plain; charset=utf-8",
            allow: None,
            cache_control: None,
            body: ResponseBody::Bytes(text.into_bytes().into()),
        })
    }

    fn error(status: &'static str, message: &str) -> Self {
        Self::json(status, json!({ "errors": [message] }))
    }

    fn method_not_allowed(allow: &'static str) -> Self {
        Self {
            allow: Some(allow),
            ..Self::error("405 Method Not Allowed", "Method not allowed")
        }
    }

    fn for_job(status: &'static str, result: Option<impl Serialize>) -> Self {
        match result {
            Some(value) => Self::json(status, value),
            None => Self::error(NOT_FOUND, "Unknown job"),
        }
    }

    async fn write(self, socket: &mut TcpStream, head: bool) -> io::Result<()> {
        let allow = self
            .allow
            .map(|s| format!("Allow: {s}\r\n"))
            .unwrap_or_default();
        let cache = self
            .cache_control
            .map(|s| format!("Cache-Control: {s}\r\n"))
            .unwrap_or_default();
        let headers = format!(
            "HTTP/1.1 {}\r\nContent-Type: {}\r\nContent-Length: {}\r\n{allow}{cache}Connection: close\r\n\r\n",
            self.status, self.content_type, self.body.len(),
        );
        socket.write_all(headers.as_bytes()).await?;
        if !head {
            self.body.write_to(socket).await?;
        }
        socket.shutdown().await
    }
}

fn savepoint_options(body: &[u8]) -> Result<SavepointRequest> {
    if body.is_empty() {
        return Ok(SavepointRequest::default());
    }
    if !body.trim_ascii_start().starts_with(b"{") {
        return Err(RhError::new(ErrorCode::Config, "Expected a JSON object"));
    }
    let request: SavepointRequest = serde_json::from_slice(body)
        .map_err(|e| RhError::new(ErrorCode::Config, format!("Invalid savepoint request: {e}")))?;
    if request
        .target_directory
        .as_deref()
        .is_some_and(|dir| dir.trim().is_empty() || dir.contains('\0'))
    {
        return Err(RhError::new(ErrorCode::Config, "Invalid target-directory"));
    }
    Ok(request)
}

fn is_api_path(path: &str) -> bool {
    let reserved = |segment: &str| {
        matches!(
            segment,
            "config" | "overview" | "jobs" | "taskmanagers" | "jobmanager" | "jars" | "v1"
        )
    };
    let mut parts = path.trim_start_matches('/').split('/');
    let first = parts.next().unwrap();
    // Keep malformed and unsupported versioned REST calls (e.g. /v2/jobs) as JSON errors.
    reserved(first)
        || (first.starts_with('v')
            && first.as_bytes().get(1).is_some_and(u8::is_ascii_digit)
            && parts.next().is_some_and(reserved))
}

async fn dashboard(method: &str, path: &str, assets: &StaticAssets) -> Result<Response> {
    let path = String::from_utf8(query::decode(path)?)
        .map_err(|_| RhError::new(ErrorCode::Config, "Invalid UTF-8 in path"))?;
    if is_api_path(&path) {
        return Ok(Response::error(NOT_FOUND, "Unknown endpoint"));
    }
    let Some(path) = AssetPath::parse(&path) else {
        return Ok(Response::error(NOT_FOUND, "Invalid asset path"));
    };
    if !matches!(method, "GET" | "HEAD") {
        return Ok(Response::method_not_allowed("GET, HEAD"));
    }
    Ok(match assets.get(path).await? {
        Some(asset) => Response::asset(asset),
        None => Response::error(NOT_FOUND, "Unknown asset"),
    })
}

async fn route(request: Request, monitor: &Monitor<impl WebMonitorBackend>) -> Result<Response> {
    let backend = &monitor.backend;
    let (original_path, query) = path_and_query(&request.target);
    let path = rest_path(original_path);
    let parts: Vec<_> = path.split('/').collect();
    let method = request.method.as_str();
    let legacy = || original_path == path && !request.has_accept && backend.legacy_overview();
    let response = match parts.as_slice() {
        ["", "config" | "overview" | "taskmanagers"] | ["", "jobs", "overview"]
            if method != "GET" =>
        {
            Response::method_not_allowed("GET")
        }
        ["", "jobs"] | ["", "jobs", "submit"] if method == "POST" => {
            let (graph, options) = parse_submission(&request.body)?;
            match backend.submit_job(graph, options).await? {
                Some(id) => Response::json("202 Accepted", json!({ "jobid": id })),
                None if path == "/jobs" => Response::method_not_allowed("GET"),
                None => Response::error(NOT_FOUND, "Unknown endpoint"),
            }
        }
        ["", "jobs", "submit"] => Response::method_not_allowed("POST"),
        ["", "jobs"] if method != "GET" => Response::method_not_allowed("GET, POST"),
        ["", "config"] => Response::json(
            OK,
            json!({
                "refresh-interval": 3000, "timezone-name": "UTC", "timezone-offset": 0,
                "flink-version": "2.0.0", "flink-revision": "unknown",
                "features": {
                    "web-submit": true, "web-cancel": true, "web-rescale": false, "web-history": false
                }
            }),
        ),
        ["", "overview"] => {
            let overview = backend.overview().await?;
            if legacy() {
                Response::json(OK, overview)
            } else {
                let mut overview = json!(overview);
                overview["flink-commit"] = json!("unknown");
                Response::json(OK, overview)
            }
        }
        ["", "taskmanagers"] => managers::list(backend, legacy()).await?,
        ["", "taskmanagers", id, resources @ ..] if !id.is_empty() => {
            managers::route(monitor, method, Some(id), resources, query).await?
        }
        ["", "jobmanager", resources @ ..] => {
            managers::route(monitor, method, None, resources, query).await?
        }
        ["", "jars", resources @ ..] => jars::route(monitor, &request, resources, query).await?,
        ["", "jobs", "overview"] => jobs::overview(backend).await?,
        ["", "jobs"] => Response::json(
            OK,
            JobList {
                jobs: backend.list_jobs().await?,
            },
        ),
        ["", "jobs", id, resources @ ..] if !id.is_empty() => {
            jobs::route(monitor, method, id, resources, query, &request.body).await?
        }
        _ => dashboard(method, original_path, &monitor.assets).await?,
    };
    Ok(response)
}
