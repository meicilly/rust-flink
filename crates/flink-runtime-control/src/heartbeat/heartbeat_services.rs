use super::{HeartbeatListener, HeartbeatManagerImpl, HeartbeatManagerSenderImpl};
use flink_core::ResourceID;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{sync::Arc, time::Duration};
use tokio::time::Instant;

pub const FAILED_RPC_DETECTION_DISABLED: i32 = -1;

pub trait HeartbeatServices {
    fn create_heartbeat_manager<I: Send + 'static, O: Send + 'static>(
        &self,
        own_id: ResourceID,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Arc<HeartbeatManagerImpl<I, O>>;

    fn create_heartbeat_manager_sender<I: Send + 'static, O: Send + 'static>(
        &self,
        own_id: ResourceID,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Arc<HeartbeatManagerSenderImpl<I, O>>;
}

#[derive(Debug, Clone, Copy)]
pub struct HeartbeatServicesImpl {
    heartbeat_interval: Duration,
    heartbeat_timeout: Duration,
    failed_rpc_requests_until_unreachable: i32,
}

impl HeartbeatServicesImpl {
    pub fn new(
        heartbeat_interval: Duration,
        heartbeat_timeout: Duration,
        failed_rpc_requests_until_unreachable: i32,
    ) -> Result<Self> {
        if heartbeat_interval.is_zero()
            || heartbeat_interval > heartbeat_timeout
            || Instant::now().checked_add(heartbeat_timeout).is_none()
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "expected 0 < heartbeat interval <= finite timeout",
            ));
        }
        if failed_rpc_requests_until_unreachable != FAILED_RPC_DETECTION_DISABLED
            && failed_rpc_requests_until_unreachable < 1
        {
            return Err(RhError::new(
                ErrorCode::Config,
                "failed RPC threshold must be positive or -1",
            ));
        }
        Ok(Self {
            heartbeat_interval,
            heartbeat_timeout,
            failed_rpc_requests_until_unreachable,
        })
    }

    pub fn heartbeat_interval(&self) -> Duration {
        self.heartbeat_interval
    }

    pub fn heartbeat_timeout(&self) -> Duration {
        self.heartbeat_timeout
    }

    pub fn failed_rpc_requests_until_unreachable(&self) -> i32 {
        self.failed_rpc_requests_until_unreachable
    }
}

impl HeartbeatServices for HeartbeatServicesImpl {
    fn create_heartbeat_manager<I: Send + 'static, O: Send + 'static>(
        &self,
        own_id: ResourceID,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Arc<HeartbeatManagerImpl<I, O>> {
        Arc::new(HeartbeatManagerImpl::new(own_id, *self, listener))
    }

    fn create_heartbeat_manager_sender<I: Send + 'static, O: Send + 'static>(
        &self,
        own_id: ResourceID,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Arc<HeartbeatManagerSenderImpl<I, O>> {
        Arc::new(HeartbeatManagerSenderImpl::new(own_id, *self, listener))
    }
}
