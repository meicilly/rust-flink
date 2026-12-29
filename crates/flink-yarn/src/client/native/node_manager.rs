use super::super::rpc;
use crate::{
    ipc::{
        apache::NMTokenProto, ContainerExceptionMapProto, ContainerIdProto,
        GetContainerStatusesRequestProto, GetContainerStatusesResponseProto, HrpcClient,
        HrpcClientConfig, HrpcConfig, SaslAuthConfig, StartContainerRequestProto,
        StartContainersRequestProto, StartContainersResponseProto, StopContainersRequestProto,
        StopContainersResponseProto, TokenProto,
    },
    state_error, Container, ContainerId, ContainerLaunchContext, YarnNodeManagerClient,
};
use async_trait::async_trait;
use rh_common_error::Result;
use std::{collections::HashMap, sync::Arc};
use tokio::sync::{Mutex, OnceCell};

const PROTOCOL: &str = "org.apache.hadoop.yarn.api.ContainerManagementProtocolPB";

#[derive(Default)]
struct NodeConnection {
    token: Option<TokenProto>,
    client: OnceCell<HrpcClient>,
}

struct Nodes {
    rpc: HrpcClientConfig,
    connections: Mutex<HashMap<String, Arc<NodeConnection>>>,
    // The public Container is also a gateway record. Keep authorization here
    // so its public layout and debug output stay independent of RPC secrets.
    tokens: Mutex<HashMap<ContainerId, (String, TokenProto)>>,
}

/// Native ContainerManagementProtocol client. Connections are opened on demand
/// and reused per NodeManager. Obtain this from
/// [`NativeYarnAmrmClient::node_manager_client`](super::NativeYarnAmrmClient::node_manager_client)
/// to use the driver's single-container API with RM-issued launch tokens.
#[derive(Clone)]
pub struct NativeYarnNodeManagerClient(Arc<Nodes>);

impl NativeYarnNodeManagerClient {
    /// Configure an independent client for batch calls with explicit tokens.
    pub fn new(rpc: HrpcConfig) -> Self {
        Self::with_config(rpc.into())
    }

    /// Authenticate each new NodeManager connection with this RPC policy.
    /// The SASL token is independent of the per-container launch token.
    pub fn with_config(rpc: HrpcClientConfig) -> Self {
        Self(Arc::new(Nodes {
            rpc,
            connections: Mutex::default(),
            tokens: Mutex::default(),
        }))
    }

    async fn connection(&self, node: &str) -> Result<HrpcClient> {
        let slot = {
            let mut connections = self.0.connections.lock().await;
            let entry = connections.entry(node.to_owned()).or_default();
            if entry.client.get().is_some_and(HrpcClient::is_closed) {
                *entry = Arc::new(NodeConnection {
                    token: entry.token.clone(),
                    ..Default::default()
                });
            }
            entry.clone()
        };
        slot.client
            .get_or_try_init(|| {
                let mut config = self.0.rpc.clone();
                if let Some(token) = &slot.token {
                    config.auth.mechanism = SaslAuthConfig::Token(token.clone());
                    config.auth.allow_simple_fallback = false;
                }
                HrpcClient::connect_with_config(node, PROTOCOL, config)
            })
            .await
            .cloned()
    }

    // The RM sends a token on the first grant at a node and again on rotation.
    // Keep it across TCP reconnects. Never override explicitly configured SASL.
    pub(super) async fn update_nm_tokens(&self, issued: Vec<NMTokenProto>) -> Result<()> {
        if issued.is_empty() || !matches!(self.0.rpc.auth.mechanism, SaslAuthConfig::Simple) {
            return Ok(());
        }
        let updates = issued
            .into_iter()
            .map(|entry| {
                let node = super::wire::node_address(entry.node_id.as_ref())?;
                let token = entry
                    .token
                    .filter(|t| {
                        t.kind == "NMToken" && !t.identifier.is_empty() && !t.password.is_empty()
                    })
                    .ok_or_else(|| rpc("invalid scheduler NMToken"))?;
                Ok((node, token))
            })
            .collect::<Result<Vec<_>>>()?;
        let mut connections = self.0.connections.lock().await;
        for (node, token) in updates {
            let slot = connections.entry(node).or_default();
            if slot.token.as_ref() != Some(&token) {
                // Existing calls can finish on the old socket.
                *slot = Arc::new(NodeConnection {
                    token: Some(token),
                    ..Default::default()
                });
            }
        }
        Ok(())
    }

    pub(super) async fn update_tokens(
        &self,
        grants: Vec<(ContainerId, String, TokenProto)>,
        removed: impl IntoIterator<Item = ContainerId>,
    ) {
        let mut tokens = self.0.tokens.lock().await;
        for (id, node, token) in grants {
            tokens.insert(id, (node, token));
        }
        for id in removed {
            tokens.remove(&id);
        }
    }

    /// Issue a native batch launch, preserving per-container failures and service metadata.
    pub async fn start_containers(
        &self,
        node: &str,
        request: &StartContainersRequestProto,
    ) -> Result<StartContainersResponseProto> {
        self.connection(node)
            .await?
            .call("startContainers", request)
            .await
    }

    /// Query a batch on one node, including the running state and any failures.
    pub async fn get_container_statuses(
        &self,
        node: &str,
        request: &GetContainerStatusesRequestProto,
    ) -> Result<GetContainerStatusesResponseProto> {
        self.connection(node)
            .await?
            .call("getContainerStatuses", request)
            .await
    }

    /// Stop a batch on one node and return the individual outcomes.
    pub async fn stop_containers(
        &self,
        node: &str,
        request: &StopContainersRequestProto,
    ) -> Result<StopContainersResponseProto> {
        self.connection(node)
            .await?
            .call("stopContainers", request)
            .await
    }

    /// Close pooled connections and discard outstanding container tokens.
    pub async fn shutdown(&self) {
        self.0.tokens.lock().await.clear();
        let connections = std::mem::take(&mut *self.0.connections.lock().await);
        for slot in connections.into_values() {
            if let Some(connection) = slot.client.get() {
                connection.shutdown().await;
            }
        }
    }
}

fn check_result(
    expected: ContainerId,
    succeeded: &[ContainerIdProto],
    failed: &[ContainerExceptionMapProto],
) -> Result<()> {
    if let Some(failure) = failed.first() {
        let error = failure.exception.as_ref();
        let class = error
            .and_then(|e| e.class_name.as_deref())
            .unwrap_or("YarnException");
        let message = error
            .and_then(|e| e.message.as_deref())
            .unwrap_or("container operation failed");
        return Err(rpc(format!("NodeManager {class}: {message}")));
    }
    if succeeded.len() != 1 || ContainerId::try_from(&succeeded[0])? != expected {
        return Err(rpc(
            "NodeManager did not acknowledge the requested container",
        ));
    }
    Ok(())
}

#[async_trait]
impl YarnNodeManagerClient for NativeYarnNodeManagerClient {
    async fn start_container(
        &self,
        container: &Container,
        context: ContainerLaunchContext,
    ) -> Result<()> {
        container.resource.validate()?;
        let token = self
            .0
            .tokens
            .lock()
            .await
            .get(&container.id)
            .filter(|(node, _)| node == &container.node_id)
            .map(|(_, token)| token.clone())
            .ok_or_else(|| state_error("no RM container token for this container and node"))?;
        let request = StartContainersRequestProto {
            start_container_request: vec![StartContainerRequestProto {
                container_launch_context: Some(context.try_into()?),
                container_token: Some(token),
            }],
        };
        let response = self.start_containers(&container.node_id, &request).await?;
        check_result(
            container.id,
            &response.succeeded_requests,
            &response.failed_requests,
        )?;
        self.0.tokens.lock().await.remove(&container.id);
        Ok(())
    }

    async fn stop_container(&self, container_id: ContainerId, node_id: &str) -> Result<()> {
        let request = StopContainersRequestProto {
            container_id: vec![container_id.try_into()?],
        };
        let response = self.stop_containers(node_id, &request).await?;
        check_result(
            container_id,
            &response.succeeded_requests,
            &response.failed_requests,
        )?;
        self.0.tokens.lock().await.remove(&container_id);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ipc::NodeIdProto;

    fn issued(port: i32, version: u8) -> NMTokenProto {
        NMTokenProto {
            node_id: Some(NodeIdProto {
                host: Some("n".into()),
                port: Some(port),
            }),
            token: Some(TokenProto {
                kind: "NMToken".into(),
                identifier: vec![version],
                password: vec![1],
                service: format!("n:{port}"),
            }),
        }
    }

    #[tokio::test]
    async fn nm_token_rotation_is_per_node_and_invalid_batches_are_atomic() -> Result<()> {
        let nodes = NativeYarnNodeManagerClient::new(HrpcConfig::simple("alice"));
        nodes
            .update_nm_tokens(vec![issued(7, 1), issued(8, 1)])
            .await?;
        let original = nodes.0.connections.lock().await.clone();
        let mut invalid = issued(8, 2);
        invalid.token.as_mut().unwrap().kind = "ContainerToken".into();
        assert!(nodes
            .update_nm_tokens(vec![issued(7, 2), invalid])
            .await
            .is_err());
        assert!(Arc::ptr_eq(
            &original["n:7"],
            &nodes.0.connections.lock().await["n:7"]
        ));
        nodes
            .update_nm_tokens(vec![issued(7, 2), issued(8, 1)])
            .await?;
        let updated = nodes.0.connections.lock().await.clone();
        assert!(!Arc::ptr_eq(&updated["n:7"], &original["n:7"]));
        assert_eq!(updated["n:7"].token, issued(7, 2).token);
        assert!(Arc::ptr_eq(&updated["n:8"], &original["n:8"]));
        nodes.shutdown().await;
        assert!(nodes.0.connections.lock().await.is_empty());
        Ok(())
    }
}
