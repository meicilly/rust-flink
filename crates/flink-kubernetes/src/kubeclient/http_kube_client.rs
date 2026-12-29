//! Namespace-scoped REST operations and the bridge from the synchronous
//! driver API to non-blocking API-server I/O.

use super::{KubeClientConfig, KubeResponse, KubeTransport, KubernetesWatch, RustlsKubeTransport};
use crate::{config_error, fenced, model::*, state_error, KubernetesClient};
use rh_common_error::{ErrorCode, Result, RhError};
use serde::Deserialize;
use std::{fmt::Write, sync::Arc, time::Duration};
use tokio::{runtime, sync::oneshot, time::timeout};

#[path = "watch_stream.rs"]
mod watch_stream;

const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const GONE: &str = "Kubernetes HTTP 410: ";

/// Test the status prefix set at the protocol boundary, never a substring
/// of the API server's human-readable diagnostic.
pub fn is_too_old_resource_version(error: &RhError) -> bool {
    error.code == ErrorCode::Network && error.message.starts_with(GONE)
}

pub(crate) fn api_error(status: u16, detail: &str) -> RhError {
    let code = if status == 409 {
        ErrorCode::Fencing
    } else {
        ErrorCode::Network
    };
    RhError::new(code, format!("Kubernetes HTTP {status}: {detail}"))
}

fn json_error(error: serde_json::Error) -> RhError {
    RhError::new(
        ErrorCode::Serialization,
        format!("Kubernetes JSON: {error}"),
    )
}

fn encode(text: &str) -> String {
    let mut encoded = String::new();
    for b in text.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            encoded.push(b as char);
        } else {
            write!(encoded, "%{b:02X}").unwrap();
        }
    }
    encoded
}

fn segment(text: &str) -> Result<String> {
    if matches!(text, "" | "." | "..") || text.contains('/') {
        return Err(config_error(
            "invalid Kubernetes resource name or namespace",
        ));
    }
    Ok(encode(text))
}

fn selector_query(selector: &Labels, separator: char) -> String {
    if selector.is_empty() {
        return String::new();
    }
    let labels = selector
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join(",");
    format!("{separator}labelSelector={}", encode(&labels))
}

#[derive(Deserialize)]
struct ResourceList<T> {
    #[serde(default)]
    metadata: ObjectMeta,
    items: Vec<T>,
}

// One I/O thread per client shared by all clones and subscriptions. This
// also permits synchronous use outside Tokio, without nesting block_on.
struct IoRuntime {
    handle: runtime::Handle,
    _shutdown: oneshot::Sender<()>,
}

impl IoRuntime {
    fn start() -> Result<Self> {
        let runtime = runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let handle = runtime.handle().clone();
        let (shutdown, stopped) = oneshot::channel();
        std::thread::Builder::new()
            .name("flink-kube-io".into())
            .spawn(move || {
                let _ = runtime.block_on(stopped);
            })?;
        Ok(Self {
            handle,
            _shutdown: shutdown,
        })
    }
}

/// Clones share a transport and I/O thread. Use [super::kube_call] for
/// synchronous operations invoked from an async task. Watches return immediately.
#[derive(Clone)]
pub struct HttpKubeClient {
    namespace: String,
    transport: Arc<dyn KubeTransport>,
    io: Arc<IoRuntime>,
}

impl HttpKubeClient {
    pub fn new(config: KubeClientConfig) -> Result<Self> {
        let transport = Arc::new(RustlsKubeTransport::new(&config)?);
        Self::with_transport(config, transport)
    }

    pub fn with_transport(
        config: KubeClientConfig,
        transport: Arc<dyn KubeTransport>,
    ) -> Result<Self> {
        segment(&config.namespace)?;
        Ok(Self {
            namespace: config.namespace,
            transport,
            io: Arc::new(IoRuntime::start()?),
        })
    }

    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    fn collection<T: Resource>(&self, namespace: &str) -> Result<String> {
        let ns = if namespace.is_empty() {
            self.namespace()
        } else {
            namespace
        };
        Ok(format!(
            "/{}/namespaces/{}/{}",
            T::API,
            segment(ns)?,
            T::PLURAL
        ))
    }

    fn item<T: Resource>(&self, namespace: &str, name: &str) -> Result<String> {
        Ok(format!(
            "{}/{}",
            self.collection::<T>(namespace)?,
            segment(name)?
        ))
    }

    async fn request(&self, method: &str, path: &str, body: &[u8]) -> Result<KubeResponse> {
        timeout(REQUEST_TIMEOUT, self.transport.request(method, path, body))
            .await
            .map_err(|_| RhError::new(ErrorCode::Network, "Kubernetes request timed out"))?
    }

    async fn fetch(&self, method: &str, path: &str, body: &[u8]) -> Result<Option<Vec<u8>>> {
        let response = self.request(method, path, body).await?;
        let status = response.status;
        match status {
            404 if matches!(method, "GET" | "DELETE") => return Ok(None),
            404 if method == "PUT" => return Err(fenced("resource was deleted")),
            409 => return Err(api_error(409, "Conflict")),
            410 => return Err(api_error(410, "Gone")),
            _ => {}
        }
        let bytes = timeout(REQUEST_TIMEOUT, response.into_bytes())
            .await
            .map_err(|_| RhError::new(ErrorCode::Network, "Kubernetes response timed out"))??;
        if !(200..300).contains(&status) {
            let details = serde_json::from_slice::<serde_json::Value>(&bytes).ok();
            let message = details
                .as_ref()
                .and_then(|v| v["message"].as_str())
                .unwrap_or("request failed");
            return Err(api_error(status, message));
        }
        Ok(Some(bytes))
    }

    fn blocking(
        &self,
        method: &'static str,
        path: String,
        body: Vec<u8>,
    ) -> Result<Option<Vec<u8>>> {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        let client = self.clone();
        self.io.handle.spawn(async move {
            let _ = tx.send(client.fetch(method, &path, &body).await);
        });
        rx.recv()
            .map_err(|_| state_error("Kubernetes I/O task stopped"))?
    }

    fn write<T: Resource>(&self, mut value: T, method: &'static str) -> Result<T> {
        let meta = value.metadata_mut();
        if meta.namespace.is_empty() {
            meta.namespace.clone_from(&self.namespace);
        }
        let path = if method == "PUT" {
            if meta
                .resource_version
                .as_deref()
                .is_none_or(|v| v.trim().is_empty())
            {
                return Err(fenced(format!("missing {} resourceVersion", T::kind())));
            }
            self.item::<T>(&meta.namespace, &meta.name)?
        } else {
            self.collection::<T>(&meta.namespace)?
        };
        let mut json = serde_json::to_value(value).map_err(json_error)?;
        // Lease deliberately exposes only metadata and spec to Rust callers.
        json["apiVersion"] = T::api_version().into();
        json["kind"] = T::kind().into();
        let bytes = self
            .blocking(method, path, serde_json::to_vec(&json).map_err(json_error)?)?
            .ok_or_else(|| api_error(404, "resource endpoint not found"))?;
        serde_json::from_slice(&bytes).map_err(json_error)
    }

    fn get<T: Resource>(&self, namespace: &str, name: &str) -> Result<Option<T>> {
        self.blocking("GET", self.item::<T>(namespace, name)?, vec![])?
            .map(|bytes| serde_json::from_slice(&bytes).map_err(json_error))
            .transpose()
    }

    fn delete<T: Resource>(&self, namespace: &str, name: &str) -> Result<()> {
        self.blocking("DELETE", self.item::<T>(namespace, name)?, vec![])?;
        Ok(())
    }

    fn list<T: Resource>(&self, namespace: &str, selector: &Labels) -> Result<Vec<T>> {
        let path = self.collection::<T>(namespace)? + &selector_query(selector, '?');
        let bytes = self
            .blocking("GET", path, vec![])?
            .ok_or_else(|| api_error(404, "collection not found"))?;
        Ok(serde_json::from_slice::<ResourceList<T>>(&bytes)
            .map_err(json_error)?
            .items)
    }
}

macro_rules! crud {
    ($ty:ty, $create:ident, $get:ident, $update:ident, $delete:ident) => {
        fn $create(&self, value: $ty) -> Result<$ty> {
            self.write(value, "POST")
        }
        fn $get(&self, namespace: &str, name: &str) -> Result<Option<$ty>> {
            self.get(namespace, name)
        }
        fn $update(&self, value: $ty) -> Result<$ty> {
            self.write(value, "PUT")
        }
        fn $delete(&self, namespace: &str, name: &str) -> Result<()> {
            self.delete::<$ty>(namespace, name)
        }
    };
}

impl KubernetesClient for HttpKubeClient {
    crud!(
        Deployment,
        create_deployment,
        get_deployment,
        update_deployment,
        delete_deployment
    );
    crud!(
        Service,
        create_service,
        get_service,
        update_service,
        delete_service
    );
    crud!(Pod, create_pod, get_pod, update_pod, delete_pod);
    crud!(
        ConfigMap,
        create_config_map,
        get_config_map,
        update_config_map,
        delete_config_map
    );
    crud!(Lease, create_lease, get_lease, update_lease, delete_lease);

    fn list_deployments(&self, namespace: &str) -> Result<Vec<Deployment>> {
        self.list(namespace, &Labels::new())
    }

    fn list_services(&self, namespace: &str) -> Result<Vec<Service>> {
        self.list(namespace, &Labels::new())
    }

    fn list_leases(&self, namespace: &str) -> Result<Vec<Lease>> {
        self.list(namespace, &Labels::new())
    }

    fn list_pods(&self, namespace: &str, selector: &Labels) -> Result<Vec<Pod>> {
        self.list(namespace, selector)
    }

    fn list_config_maps(&self, namespace: &str, selector: &Labels) -> Result<Vec<ConfigMap>> {
        self.list(namespace, selector)
    }

    fn watch_pods(
        &self,
        namespace: &str,
        selector: &Labels,
        resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<Pod>> {
        self.watch(namespace, selector, resource_version)
    }

    fn watch_config_maps(
        &self,
        namespace: &str,
        selector: &Labels,
        resource_version: Option<&str>,
    ) -> Result<KubernetesWatch<ConfigMap>> {
        self.watch(namespace, selector, resource_version)
    }
}
