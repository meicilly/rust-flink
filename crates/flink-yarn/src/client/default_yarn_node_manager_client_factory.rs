//! HTTP gateway for YARN ContainerManagementProtocol. Both actions POST to
//! `/ws/v1/node/containers/{containerId}/{start|stop}` on the assigned node.
//! The JSON body carries `containerId` and `nodeId`. Start also sends the
//! grant and a `launchContext` in the RM's container-spec format. The gateway
//! should deduplicate retries by container ID and operation.
use super::{
    http::Transport, wire, Container, YarnClientTransportConfig, YarnNodeManagerClient,
    YarnTlsConfig,
};
use crate::{
    ContainerId, ContainerLaunchContext, DelegationTokenProvider, HrpcClientConfig,
    NativeYarnNodeManagerClient,
};
use async_trait::async_trait;
use rh_common_error::Result;
use serde_json::json;
use std::sync::Arc;

/// Builds clients that route each container to its own NodeManager.
#[derive(Clone)]
pub struct DefaultYarnNodeManagerClientFactory(Transport);

impl DefaultYarnNodeManagerClientFactory {
    /// Reuse the RM connection timeouts and retry policy. RM addresses are
    /// ignored because the allocation determines the NodeManager address.
    pub fn new(config: YarnClientTransportConfig) -> Result<Self> {
        Ok(Self(Transport::for_nodes(config)?))
    }

    /// Configure verified HTTPS with custom trust anchors or mutual TLS.
    pub fn with_tls(self, tls: YarnTlsConfig) -> Result<Self> {
        Ok(Self(self.0.with_tls(tls)?))
    }

    /// Use this credential source for all clients created by this factory.
    pub fn with_token_provider(self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        Self(self.0.with_provider(provider))
    }

    /// Create a NodeManager gateway client.
    pub fn create_node_manager_client(&self) -> HttpYarnNodeManagerClient {
        HttpYarnNodeManagerClient(self.0.clone())
    }

    /// Build an independent native client using the supplied IPC credentials.
    pub fn create_native_node_manager_client(
        &self,
        rpc: HrpcClientConfig,
    ) -> NativeYarnNodeManagerClient {
        NativeYarnNodeManagerClient::with_config(rpc)
    }
}

/// Starts and stops workers at a trusted allocation's `host:port` or HTTP
/// gateway URL. Node addresses must identify the HTTP service for the node.
#[derive(Clone)]
pub struct HttpYarnNodeManagerClient(pub(super) Transport);

impl HttpYarnNodeManagerClient {
    /// Configure a client with the given HTTP timeouts and retry policy.
    pub fn new(config: YarnClientTransportConfig) -> Result<Self> {
        Ok(Self(Transport::for_nodes(config)?))
    }

    /// Configure verified HTTPS with custom trust anchors or mutual TLS.
    pub fn with_tls(self, tls: YarnTlsConfig) -> Result<Self> {
        Ok(Self(self.0.with_tls(tls)?))
    }

    /// Share a static or renewing source of credentials with the RM clients.
    pub fn with_token_provider(self, provider: Arc<dyn DelegationTokenProvider>) -> Self {
        Self(self.0.with_provider(provider))
    }
}

#[async_trait]
impl YarnNodeManagerClient for HttpYarnNodeManagerClient {
    async fn start_container(
        &self,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()> {
        context.validate()?;
        container.resource.validate()?;
        let id = wire::container_id(container.id);
        self.0
            .node_request(
                &container.node_id,
                &format!("/ws/v1/node/containers/{id}/start"),
                json!({
                    "containerId":id,
                    "nodeId":container.node_id,
                    "requestId":container.request_id,
                    "resource":wire::resource(container.resource),
                    "nodeLabel":container.node_label,
                    "launchContext":wire::launch(&context),
                }),
            )
            .await
    }

    async fn stop_container(&self, container_id: ContainerId, node_id: &str) -> Result<()> {
        let container_id = wire::container_id(container_id);
        self.0
            .node_request(
                node_id,
                &format!("/ws/v1/node/containers/{container_id}/stop"),
                json!({"containerId":container_id, "nodeId":node_id}),
            )
            .await
    }
}
