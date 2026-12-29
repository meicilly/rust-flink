use flink_core::ResultPartitionID;
use flink_it::ChaosHarness;
use flink_network::{InputChannelInfo, NetworkAction, NetworkFaultInjector};
use flink_rpc::{FencedRpcGateway, RpcAction, RpcFaultInjector, RpcGateway};
use flink_runtime_control::{JobMasterId, LeaderSessionID};
use rh_common_error::{ErrorCode, Result};
use std::sync::Arc;

struct Faults;

impl RpcFaultInjector for Faults {
    fn before_call(&self, _: &str, method: &str) -> Result<RpcAction> {
        Ok(if method == "heartbeat" {
            RpcAction::Drop
        } else {
            RpcAction::Pass
        })
    }
}

impl NetworkFaultInjector for Faults {
    fn before_send(&self, _: ResultPartitionID, _: u32, _: i32) -> Result<NetworkAction> {
        Ok(NetworkAction::Pass)
    }
    fn before_receive(&self, _: InputChannelInfo, sequence: i32) -> Result<NetworkAction> {
        Ok(if sequence == 7 {
            NetworkAction::Duplicate
        } else {
            NetworkAction::Pass
        })
    }
}

struct Leader(JobMasterId);
impl RpcGateway for Leader {
    fn address(&self) -> &str {
        "local/jobmaster"
    }
    fn hostname(&self) -> &str {
        "local"
    }
}
impl FencedRpcGateway for Leader {
    type Token = JobMasterId;
    fn fencing_token(&self) -> &Self::Token {
        &self.0
    }
}

#[test]
fn injectable_faults_and_stale_leader_rejection() -> Result<()> {
    let chaos = ChaosHarness {
        rpc: Some(Arc::new(Faults)),
        network: Some(Arc::new(Faults)),
    };
    let leader = Leader(JobMasterId(LeaderSessionID([1; 16])));
    let stale = JobMasterId(LeaderSessionID([0; 16]));
    assert_eq!(
        leader.validate_token(&stale).unwrap_err().code,
        ErrorCode::Fencing
    );
    leader.validate_token(&leader.0)?;
    assert_eq!(
        chaos
            .rpc
            .unwrap()
            .before_call(leader.address(), "heartbeat")?,
        RpcAction::Drop
    );
    let channel = InputChannelInfo {
        gate_index: 0,
        channel_index: 0,
    };
    assert_eq!(
        chaos.network.unwrap().before_receive(channel, 7)?,
        NetworkAction::Duplicate
    );
    Ok(())
}
