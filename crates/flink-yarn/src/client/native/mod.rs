//! Native AMRM and NodeManager clients using Apache's protobuf layouts.
mod amrm;
mod node_manager;
mod wire;

pub use amrm::NativeYarnAmrmClient;
pub use node_manager::NativeYarnNodeManagerClient;

use crate::ipc::HrpcConfig;

/// Native scheduler endpoint, AM registration address and shared RPC policy.
/// NodeManager addresses come from scheduler allocations.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct YarnIpcConfig {
    /// RM scheduler host:port, typically port 8030.
    pub scheduler_address: String,
    /// Host advertised at AM registration.
    pub am_host: String,
    /// AM RPC port, or -1 if the AM exposes no RPC listener.
    pub am_rpc_port: i32,
    /// User identities and connection deadlines for both protocols. Supply
    /// SASL policies via [`NativeYarnAmrmClient::connect_with_auth`].
    pub rpc: HrpcConfig,
}

/// Select the driver's two protocols. Submission and monitoring always use REST.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub enum YarnTransportMode {
    /// Existing HTTP(S) JSON gateway.
    #[default]
    HttpJson,
    /// Hadoop IPC v9 on the scheduler and allocated NodeManager RPC ports.
    HadoopIpc(YarnIpcConfig),
}
