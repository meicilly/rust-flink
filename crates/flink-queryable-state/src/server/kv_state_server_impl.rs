use super::{KvStateError, KvStateRegistry, KvStateServerHandler};
use crate::network::tcp_server::TcpServer;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

/// Serves internal state requests for a task-owned registry.
pub struct KvStateServerImpl {
    server: TcpServer,
    registry: Arc<KvStateRegistry>,
}

impl KvStateServerImpl {
    pub fn new(
        bind_address: impl Into<IpAddr>,
        bind_ports: impl IntoIterator<Item = u16>,
        registry: Arc<KvStateRegistry>,
    ) -> Self {
        Self {
            server: TcpServer::new(bind_address, bind_ports),
            registry,
        }
    }

    /// Bind the first available configured port. Zero asks the OS to allocate one.
    pub async fn start(&mut self) -> Result<SocketAddr, KvStateError> {
        self.server
            .start(KvStateServerHandler::new(self.registry.clone()))
            .await
    }

    pub fn server_address(&self) -> Option<SocketAddr> {
        self.server.address()
    }

    pub fn registry(&self) -> &KvStateRegistry {
        &self.registry
    }

    /// Close the listener and wait for all connection tasks to stop.
    pub async fn shutdown(&mut self) {
        self.server.shutdown().await;
    }
}
