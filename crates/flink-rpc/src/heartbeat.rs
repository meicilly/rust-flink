use crate::{HeartbeatManager, HeartbeatTarget};
use async_trait::async_trait;
use flink_core::ResourceID;
use rh_common_error::Result;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

struct Monitor<O> {
    target: Arc<dyn HeartbeatTarget<O>>,
    last: Option<i64>,
}

type Payload<I, O> = dyn Fn(&ResourceID, I) -> O + Send + Sync;

/// Passive heartbeat manager. Only monitored origins update timestamps or
/// receive replies. Stop is terminal and does not hold a lock across RPCs.
pub struct DefaultHeartbeatManager<I, O> {
    own_id: ResourceID,
    monitors: Mutex<Option<HashMap<ResourceID, Monitor<O>>>>,
    reply: Box<Payload<I, O>>,
}

impl<I, O: Default> DefaultHeartbeatManager<I, O> {
    pub fn new(own_id: ResourceID) -> Self {
        Self::with_payload(own_id, |_, _| O::default())
    }
}

impl<I, O> DefaultHeartbeatManager<I, O> {
    pub fn with_payload(
        own_id: ResourceID,
        reply: impl Fn(&ResourceID, I) -> O + Send + Sync + 'static,
    ) -> Self {
        Self {
            own_id,
            monitors: Mutex::new(Some(HashMap::new())),
            reply: Box::new(reply),
        }
    }

    fn report(&self, origin: &ResourceID) -> Option<Arc<dyn HeartbeatTarget<O>>> {
        let mut monitors = self.monitors.lock().unwrap();
        let monitor = monitors.as_mut()?.get_mut(origin)?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        monitor.last = Some(now.as_millis() as i64);
        Some(monitor.target.clone())
    }
}

#[async_trait]
impl<I: Send + 'static, O: Send + 'static> HeartbeatTarget<I> for DefaultHeartbeatManager<I, O> {
    async fn receive_heartbeat(&self, origin: &ResourceID, _: I) -> Result<()> {
        self.report(origin);
        Ok(())
    }

    async fn request_heartbeat(&self, origin: &ResourceID, payload: I) -> Result<()> {
        if let Some(target) = self.report(origin) {
            let response = (self.reply)(origin, payload);
            target.receive_heartbeat(&self.own_id, response).await?;
        }
        Ok(())
    }
}

impl<I: Send + 'static, O: Send + 'static> HeartbeatManager<I, O>
    for DefaultHeartbeatManager<I, O>
{
    fn monitor_target(&self, id: ResourceID, target: Arc<dyn HeartbeatTarget<O>>) {
        let mut monitors = self.monitors.lock().unwrap();
        if let Some(monitors) = monitors.as_mut() {
            monitors
                .entry(id)
                .or_insert_with(|| Monitor { target, last: None });
        }
    }

    fn unmonitor_target(&self, id: &ResourceID) {
        let mut monitors = self.monitors.lock().unwrap();
        let removed = monitors.as_mut().and_then(|m| m.remove(id));
        drop(monitors);
        drop(removed);
    }

    /// Unix time in milliseconds, or None if no heartbeat has been observed.
    fn last_heartbeat_from(&self, id: &ResourceID) -> Option<i64> {
        self.monitors.lock().unwrap().as_ref()?.get(id)?.last
    }

    fn stop(&self) {
        let _removed = self.monitors.lock().unwrap().take();
    }
}
