//! Integration and chaos entry points for future MiniCluster tests.
pub mod bench;
pub mod cluster_harness;
pub mod golden;

use flink_core::JobID;
use flink_network::{NetworkFaultInjector, ShuffleEnvironment};
use flink_rpc::{RpcFaultInjector, RpcService};
use flink_runtime_control::{JobGraph, JobStatus};
use rh_common_error::Result;
use std::sync::Arc;

pub trait IntegrationHarness {
    fn start(&mut self) -> Result<()>;
    fn submit(&mut self, job: JobGraph) -> Result<JobID>;
    fn job_status(&self, job: JobID) -> Result<JobStatus>;
    fn stop(&mut self) -> Result<()>;
}

#[derive(Default)]
pub struct ChaosHarness {
    pub rpc: Option<Arc<dyn RpcFaultInjector>>,
    pub network: Option<Arc<dyn NetworkFaultInjector>>,
}

impl ChaosHarness {
    pub fn install(&self, rpc: &mut impl RpcService, shuffle: &mut dyn ShuffleEnvironment) {
        rpc.set_fault_injector(self.rpc.clone());
        shuffle.set_fault_injector(self.network.clone());
    }
}
