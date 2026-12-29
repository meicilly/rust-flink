use crate::{
    KubernetesClient, KubernetesWatch, KubernetesWatchHandle, Labels, Pod, PodEvent, WatchEvent,
};
use rh_common_error::Result;

/// Adapts a watch to the driver's three Pod lifecycle events.
pub struct KubernetesPodsWatcher {
    watch: KubernetesWatch<Pod>,
}

impl KubernetesPodsWatcher {
    pub fn new(watch: KubernetesWatch<Pod>) -> Self {
        Self { watch }
    }

    pub fn subscribe(
        client: &dyn KubernetesClient,
        namespace: &str,
        selector: &Labels,
        resource_version: Option<&str>,
    ) -> Result<Self> {
        Ok(Self::new(client.watch_pods(
            namespace,
            selector,
            resource_version,
        )?))
    }

    pub fn handle(&self) -> KubernetesWatchHandle {
        self.watch.handle()
    }

    pub fn close(&self) {
        self.watch.close();
    }

    pub async fn recv(&mut self) -> Result<Option<PodEvent>> {
        loop {
            return Ok(match self.watch.recv().await {
                Some(WatchEvent::Added(pod)) => Some(PodEvent::Added(pod)),
                Some(WatchEvent::Modified(pod)) => Some(PodEvent::Modified(pod)),
                Some(WatchEvent::Deleted(pod)) => Some(PodEvent::Deleted(pod)),
                Some(WatchEvent::Bookmark(_)) => continue,
                Some(WatchEvent::Error {
                    code,
                    reason,
                    message,
                }) => {
                    return Err(crate::kubeclient::http_kube_client::api_error(
                        code,
                        &format!("{reason}: {message}"),
                    ));
                }
                None => None,
            });
        }
    }
}
