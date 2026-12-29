use super::KvStateClientProxyHandler;
use crate::messages::KvStateID;
use crate::network::tcp_server::TcpServer;
use crate::server::KvStateError;
use flink_core::JobID;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;

/// HighAvailabilityServices.DEFAULT_JOB_ID in Flink.
pub const DEFAULT_JOB_ID: JobID = JobID::from_bytes([0; 16]);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct KvStateLocation {
    pub server_address: SocketAddr,
    pub kv_state_id: KvStateID,
}

/// Resolve (job, registration name, serialized key) to the owning state instance.
/// The oracle decides key ownership independently of the namespace and map entry.
pub type KvStateLocationOracle =
    dyn Fn(JobID, &str, &[u8]) -> Option<KvStateLocation> + Send + Sync;

#[derive(Default)]
pub(super) struct LocationOracles {
    by_job: RwLock<HashMap<JobID, Arc<KvStateLocationOracle>>>,
}

impl LocationOracles {
    pub(super) fn get(&self, job_id: JobID) -> Option<Arc<KvStateLocationOracle>> {
        let oracles = self.by_job.read();
        // Flink gives the legacy, cluster-wide oracle precedence over per-job oracles.
        oracles
            .get(&DEFAULT_JOB_ID)
            .or_else(|| oracles.get(&job_id))
            .cloned()
    }
}

pub struct KvStateClientProxyImpl {
    server: TcpServer,
    pub(super) oracles: Arc<LocationOracles>,
}

impl Default for KvStateClientProxyImpl {
    fn default() -> Self {
        Self::new(Ipv4Addr::LOCALHOST, [0])
    }
}

impl KvStateClientProxyImpl {
    pub fn new(bind_address: impl Into<IpAddr>, bind_ports: impl IntoIterator<Item = u16>) -> Self {
        Self {
            server: TcpServer::new(bind_address, bind_ports),
            oracles: Arc::default(),
        }
    }

    /// Bind the client-facing socket and return its actual address.
    pub async fn start(&mut self) -> Result<SocketAddr, KvStateError> {
        let handler = KvStateClientProxyHandler::new(self);
        self.server.start(handler).await
    }

    pub fn server_address(&self) -> Option<SocketAddr> {
        self.server.address()
    }

    pub async fn shutdown(&mut self) {
        self.server.shutdown().await;
    }

    /// Replace the job's oracle, or remove it with `None`. In-flight lookups
    /// retain their own reference to the previously selected oracle.
    pub fn update_kv_state_location_oracle(
        &self,
        job_id: JobID,
        oracle: Option<Arc<KvStateLocationOracle>>,
    ) {
        let mut oracles = self.oracles.by_job.write();
        match oracle {
            Some(oracle) => {
                oracles.insert(job_id, oracle);
            }
            None => {
                oracles.remove(&job_id);
            }
        }
    }

    pub fn get_kv_state_location_oracle(
        &self,
        job_id: JobID,
    ) -> Option<Arc<KvStateLocationOracle>> {
        self.oracles.get(job_id)
    }
}
