//! Transport-independent RPC, endpoint confinement and heartbeat contracts.
mod executor;
pub use executor::TokioMainThreadExecutor;
mod heartbeat;
pub use heartbeat::DefaultHeartbeatManager;
mod service;
mod tcp;
use async_trait::async_trait;
use flink_core::ResourceID;
use rh_common_error::{ErrorCode, Result, RhError};
pub use service::{LocalGatewayRegistry, LocalRpcService};
use std::{
    sync::{
        mpsc::{self, SyncSender, TrySendError},
        Arc,
    },
    thread::{self, ThreadId},
    time::Duration,
};
pub use tcp::{FencedTcpRpcGateway, TcpRpcGateway, TcpRpcHandler, TcpRpcService};
use tokio::sync::oneshot;

pub type RpcTask = Box<dyn FnOnce() + Send>;

pub trait MainThreadExecutor: Send + Sync {
    fn execute(&self, task: RpcTask) -> Result<()>;
    fn is_main_thread(&self) -> bool;
}

/// A single receiver executes commands in FIFO order. Dropping the last
/// sender closes the mailbox after previously accepted commands have run.
#[derive(Clone)]
pub struct MailboxMainThreadExecutor {
    sender: SyncSender<RpcTask>,
    owner: ThreadId,
}

impl MailboxMainThreadExecutor {
    pub fn new(name: impl Into<String>, capacity: usize) -> Result<Self> {
        if capacity == 0 {
            return Err(RhError::new(ErrorCode::Config, "empty RPC mailbox"));
        }
        let (sender, receiver) = mpsc::sync_channel::<RpcTask>(capacity);
        let worker = thread::Builder::new().name(name.into()).spawn(move || {
            for task in receiver {
                task();
            }
        })?;
        Ok(Self {
            sender,
            owner: worker.thread().id(),
        })
    }

    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (sender, response) = oneshot::channel();
        self.execute(Box::new(move || {
            let _ = sender.send(f());
        }))?;
        response
            .await
            .map_err(|_| RhError::new(ErrorCode::Cancelled, "RPC endpoint stopped"))?
    }
}

impl MainThreadExecutor for MailboxMainThreadExecutor {
    fn execute(&self, task: RpcTask) -> Result<()> {
        self.sender.try_send(task).map_err(|error| match error {
            TrySendError::Full(_) => RhError::new(ErrorCode::Backpressure, "RPC mailbox full"),
            TrySendError::Disconnected(_) => {
                RhError::new(ErrorCode::Cancelled, "RPC mailbox closed")
            }
        })
    }

    fn is_main_thread(&self) -> bool {
        thread::current().id() == self.owner
    }
}

pub trait FencingToken: Clone + Eq + Send + Sync + 'static {}

pub trait RpcGateway: Send + Sync {
    fn address(&self) -> &str;
    fn hostname(&self) -> &str;
}

pub trait FencedRpcGateway: RpcGateway {
    type Token: FencingToken;
    fn fencing_token(&self) -> &Self::Token;

    fn validate_token(&self, token: &Self::Token) -> Result<()> {
        if self.fencing_token() != token {
            return Err(RhError::new(ErrorCode::Fencing, "stale leader token"));
        }
        Ok(())
    }
}

#[async_trait]
pub trait RpcEndpoint: RpcGateway {
    fn endpoint_id(&self) -> &str;
    fn main_thread_executor(&self) -> &dyn MainThreadExecutor;
    fn on_start(&mut self) -> Result<()>;
    async fn on_stop(&mut self) -> Result<()>;
}

pub trait FencedRpcEndpoint: RpcEndpoint + FencedRpcGateway {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcAction {
    Pass,
    Drop,
    Delay(Duration),
}

pub trait RpcFaultInjector: Send + Sync {
    fn before_call(&self, address: &str, method: &str) -> Result<RpcAction>;
}

#[async_trait]
pub trait RpcService: Send + Sync {
    fn address(&self) -> &str;
    fn port(&self) -> u16;
    fn set_fault_injector(&mut self, injector: Option<Arc<dyn RpcFaultInjector>>);
    fn start_server(&self, endpoint: Box<dyn RpcEndpoint>) -> Result<Arc<dyn RpcGateway>>;
    async fn stop_server(&self, address: &str) -> Result<()>;
    async fn connect<G: RpcGateway + ?Sized + 'static>(&self, address: &str) -> Result<Arc<G>>;
    async fn connect_fenced<G: FencedRpcGateway + ?Sized + 'static>(
        &self,
        address: &str,
        token: G::Token,
    ) -> Result<Arc<G>>;
    async fn close(&self) -> Result<()>;
}

#[async_trait]
pub trait HeartbeatTarget<I>: Send + Sync {
    async fn receive_heartbeat(&self, origin: &ResourceID, payload: I) -> Result<()>;
    async fn request_heartbeat(&self, origin: &ResourceID, payload: I) -> Result<()>;
}

pub trait HeartbeatManager<I, O>: HeartbeatTarget<I> {
    fn monitor_target(&self, id: ResourceID, target: Arc<dyn HeartbeatTarget<O>>);
    fn unmonitor_target(&self, id: &ResourceID);
    fn last_heartbeat_from(&self, id: &ResourceID) -> Option<i64>;
    fn stop(&self);
}

#[cfg(test)]
mod tests {
    mod executor;
    mod heartbeat;
    mod service;
    mod tcp;

    fn error_code<T>(result: Result<T>) -> ErrorCode {
        result.err().expect("operation should fail").code
    }

    use super::*;
    #[tokio::test]
    async fn one_owner_and_fifo() -> Result<()> {
        let executor = MailboxMainThreadExecutor::new("rpc-test", 4)?;
        assert!(!executor.is_main_thread());
        let (tx, rx) = mpsc::channel();
        for i in 0..3 {
            let tx = tx.clone();
            executor.execute(Box::new(move || {
                tx.send((i, thread::current().id())).unwrap()
            }))?;
        }
        let handle = executor.clone();
        assert!(executor.call(move || Ok(handle.is_main_thread())).await?);
        for i in 0..3 {
            assert_eq!(rx.try_recv().unwrap(), (i, executor.owner));
        }
        Ok(())
    }
}
