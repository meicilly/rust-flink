use super::{
    HeartbeatManager, HeartbeatMonitor, HeartbeatMonitorImpl, HeartbeatMonitorState,
    HeartbeatServicesImpl, HeartbeatTarget,
};
use async_trait::async_trait;
use flink_core::ResourceID;
use rh_common_error::Result;
use std::{
    collections::{hash_map::Entry, HashMap},
    sync::{Arc, Mutex},
};
use tokio::time::{interval, MissedTickBehavior};

/// Callbacks run outside manager and monitor locks and may unmonitor the peer.
pub trait HeartbeatListener<I, O>: Send + Sync {
    fn notify_heartbeat_timeout(&self, resource_id: &ResourceID);
    fn notify_target_unreachable(&self, resource_id: &ResourceID) {
        self.notify_heartbeat_timeout(resource_id);
    }
    fn report_payload(&self, _resource_id: &ResourceID, _payload: I) {}
    fn retrieve_payload(&self, resource_id: &ResourceID) -> O;
}

struct Peer<O> {
    monitor: Arc<HeartbeatMonitorImpl>,
    target: Arc<dyn HeartbeatTarget<O>>,
}

impl<O> Drop for Peer<O> {
    fn drop(&mut self) {
        self.monitor.cancel();
    }
}

type Peers<O> = HashMap<ResourceID, Peer<O>>;

/// A receiver also tracks incoming requests and sends the listener's reply.
/// The sender variant additionally starts one bounded request loop per peer.
pub struct HeartbeatManagerImpl<I, O, const SEND: bool = false> {
    own_id: ResourceID,
    config: HeartbeatServicesImpl,
    listener: Arc<dyn HeartbeatListener<I, O>>,
    peers: Mutex<Option<Peers<O>>>,
}

pub type HeartbeatManagerSenderImpl<I, O> = HeartbeatManagerImpl<I, O, true>;

impl<I: Send + 'static, O: Send + 'static, const SEND: bool> HeartbeatManagerImpl<I, O, SEND> {
    pub fn new(
        own_id: ResourceID,
        config: HeartbeatServicesImpl,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Self {
        Self {
            own_id,
            config,
            listener,
            peers: Mutex::new(Some(HashMap::new())),
        }
    }

    pub fn monitor(&self, id: &ResourceID) -> Option<Arc<HeartbeatMonitorImpl>> {
        Some(
            self.peers
                .lock()
                .unwrap()
                .as_ref()?
                .get(id)?
                .monitor
                .clone(),
        )
    }

    fn start_sender(&self, peer: &Peer<O>) {
        let own_id = self.own_id.clone();
        let listener = self.listener.clone();
        let monitor = peer.monitor.clone();
        let target = peer.target.clone();
        let period = self.config.heartbeat_interval();
        let task = tokio::spawn(async move {
            let mut ticker = interval(period);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if monitor.state() != HeartbeatMonitorState::Running {
                    return;
                }
                let payload = listener.retrieve_payload(monitor.resource_id());
                // At most one request in flight. The independent watchdog can
                // cancel a hung RPC without delaying any other peer.
                let result = target.request_heartbeat(&own_id, payload).await;
                monitor.report_rpc(&result);
            }
        });
        peer.monitor.attach_sender(task.abort_handle());
    }
}

#[async_trait]
impl<I: Send + 'static, O: Send + 'static, const SEND: bool> HeartbeatTarget<I>
    for HeartbeatManagerImpl<I, O, SEND>
{
    async fn receive_heartbeat(&self, origin: &ResourceID, payload: I) -> Result<()> {
        if self.monitor(origin).is_some_and(|m| m.report_heartbeat()) {
            self.listener.report_payload(origin, payload);
        }
        Ok(())
    }

    async fn request_heartbeat(&self, origin: &ResourceID, payload: I) -> Result<()> {
        let (monitor, target) = {
            let peers = self.peers.lock().unwrap();
            let Some(peer) = peers.as_ref().and_then(|peers| peers.get(origin)) else {
                return Ok(());
            };
            (peer.monitor.clone(), peer.target.clone())
        };
        if !monitor.report_heartbeat() {
            return Ok(());
        }
        self.listener.report_payload(origin, payload);
        let reply = self.listener.retrieve_payload(origin);
        let result = target.receive_heartbeat(&self.own_id, reply).await;
        monitor.report_rpc(&result);
        result
    }
}

impl<I: Send + 'static, O: Send + 'static, const SEND: bool> HeartbeatManager<I, O>
    for HeartbeatManagerImpl<I, O, SEND>
{
    fn monitor_target(&self, id: ResourceID, target: Arc<dyn HeartbeatTarget<O>>) {
        let mut peers = self.peers.lock().unwrap();
        if let Some(peers) = peers.as_mut() {
            if let Entry::Vacant(entry) = peers.entry(id) {
                let peer = Peer {
                    monitor: HeartbeatMonitorImpl::new(
                        entry.key().clone(),
                        self.config,
                        self.listener.clone(),
                    ),
                    target,
                };
                if SEND {
                    self.start_sender(&peer);
                }
                entry.insert(peer);
            }
        }
    }

    fn unmonitor_target(&self, id: &ResourceID) {
        let removed = self
            .peers
            .lock()
            .unwrap()
            .as_mut()
            .and_then(|p| p.remove(id));
        drop(removed);
    }

    fn last_heartbeat_from(&self, id: &ResourceID) -> Option<i64> {
        self.monitor(id)?.last_heartbeat()
    }

    fn stop(&self) {
        let removed = self.peers.lock().unwrap().take();
        drop(removed);
    }
}
