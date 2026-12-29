//! Asynchronous entry points for the synchronous deployment and driver API.

pub use crate::client::KubernetesClient as FlinkKubeClient;
use crate::{state_error, Pod};
use rh_common_error::Result;
use std::sync::Arc;

/// Use this from Tokio tasks to keep the runtime thread free, including on
/// single-thread runtimes serving other I/O on the same event loop.
pub async fn kube_call<T: Send + 'static>(
    client: Arc<dyn FlinkKubeClient>,
    call: impl FnOnce(&dyn FlinkKubeClient) -> Result<T> + Send + 'static,
) -> Result<T> {
    tokio::task::spawn_blocking(move || call(client.as_ref()))
        .await
        .map_err(|e| state_error(format!("Kubernetes task failed: {e}")))?
}

pub async fn create_taskmanager_pod(client: Arc<dyn FlinkKubeClient>, pod: Pod) -> Result<Pod> {
    kube_call(client, move |client| client.create_pod(pod)).await
}

pub async fn stop_pod(
    client: Arc<dyn FlinkKubeClient>,
    namespace: String,
    name: String,
) -> Result<()> {
    kube_call(client, move |client| client.delete_pod(&namespace, &name)).await
}
