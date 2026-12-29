use super::error_code;
use crate::*;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Default)]
struct Peer {
    replies: Mutex<Vec<(ResourceID, String)>>,
    fail: bool,
}

#[async_trait]
impl HeartbeatTarget<String> for Peer {
    async fn receive_heartbeat(&self, origin: &ResourceID, payload: String) -> Result<()> {
        if self.fail {
            return Err(RhError::new(ErrorCode::Rpc, "unreachable"));
        }
        self.replies.lock().unwrap().push((origin.clone(), payload));
        Ok(())
    }
    async fn request_heartbeat(&self, _: &ResourceID, _: String) -> Result<()> {
        panic!("a request must be answered by receive_heartbeat")
    }
}

fn now() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64
}

#[tokio::test]
async fn only_monitored_origins_update_timestamps_and_duplicate_monitoring_is_idempotent(
) -> Result<()> {
    let manager = DefaultHeartbeatManager::<u32, String>::new(ResourceID::new("me"));
    let peer = Arc::new(Peer::default());
    let mut origin = ResourceID::new("worker");
    manager.receive_heartbeat(&origin, 0).await?;
    manager.request_heartbeat(&origin, 1).await?;
    assert_eq!(manager.last_heartbeat_from(&origin), None);
    manager.monitor_target(origin.clone(), peer.clone());
    assert_eq!(manager.last_heartbeat_from(&origin), None);
    let before = now();
    manager.receive_heartbeat(&origin, 2).await?;
    let last = manager.last_heartbeat_from(&origin).unwrap();
    assert!((before..=now()).contains(&last));
    assert!(peer.replies.lock().unwrap().is_empty());
    origin.metadata = "metadata does not affect identity".into();
    manager.monitor_target(origin.clone(), Arc::new(Peer::default()));
    assert_eq!(manager.last_heartbeat_from(&origin), Some(last));
    manager.request_heartbeat(&origin, 3).await?;
    assert_eq!(
        *peer.replies.lock().unwrap(),
        [(ResourceID::new("me"), String::new())]
    );
    manager.unmonitor_target(&origin);
    assert_eq!(manager.last_heartbeat_from(&origin), None);
    manager.request_heartbeat(&origin, 4).await?;
    assert_eq!(peer.replies.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test]
async fn replies_use_own_id_and_payload_factory_and_stop_is_terminal() -> Result<()> {
    let manager = DefaultHeartbeatManager::with_payload(ResourceID::new("jm"), |id, n: u32| {
        format!("{id}-{n}")
    });
    let peer = Arc::new(Peer::default());
    let origin = ResourceID::new("tm");
    manager.monitor_target(origin.clone(), peer.clone());
    manager.request_heartbeat(&origin, 9).await?;
    assert_eq!(
        *peer.replies.lock().unwrap(),
        [(ResourceID::new("jm"), "tm-9".into())]
    );
    assert!(manager.last_heartbeat_from(&origin).is_some());
    manager.stop();
    manager.stop();
    assert_eq!(Arc::strong_count(&peer), 1);
    manager.monitor_target(origin.clone(), peer.clone());
    manager.receive_heartbeat(&origin, 10).await?;
    manager.request_heartbeat(&origin, 11).await?;
    assert_eq!(manager.last_heartbeat_from(&origin), None);
    assert_eq!(peer.replies.lock().unwrap().len(), 1);
    Ok(())
}

#[tokio::test]
async fn failed_reply_propagates_without_forgetting_the_incoming_heartbeat() {
    let manager = DefaultHeartbeatManager::<(), String>::new(ResourceID::new("a"));
    let origin = ResourceID::new("b");
    manager.monitor_target(
        origin.clone(),
        Arc::new(Peer {
            fail: true,
            ..Peer::default()
        }),
    );
    assert_eq!(
        error_code(manager.request_heartbeat(&origin, ()).await),
        ErrorCode::Rpc
    );
    assert!(manager.last_heartbeat_from(&origin).is_some());
}
