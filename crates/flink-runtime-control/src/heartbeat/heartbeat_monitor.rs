use super::{HeartbeatListener, HeartbeatServicesImpl};
use flink_core::ResourceID;
use std::{
    sync::{Arc, Mutex},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::{
    task::AbortHandle,
    time::{sleep_until, Instant},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HeartbeatMonitorState {
    Running,
    Canceled,
    TimedOut,
    Unreachable,
}

pub trait HeartbeatMonitor: Send + Sync {
    fn resource_id(&self) -> &ResourceID;
    fn state(&self) -> HeartbeatMonitorState;
    /// Unix time in milliseconds, or None before the first received heartbeat.
    fn last_heartbeat(&self) -> Option<i64>;
    fn failed_rpc_requests(&self) -> u32;
    fn report_heartbeat(&self) -> bool;
    fn report_heartbeat_rpc_success(&self);
    fn report_heartbeat_rpc_failure(&self);
    fn cancel(&self);
}

struct Status {
    state: HeartbeatMonitorState,
    last: Option<i64>,
    deadline: Instant,
    failures: u32,
    timer: Option<AbortHandle>,
    sender: Option<AbortHandle>,
}

impl Status {
    fn finish(&mut self, state: HeartbeatMonitorState) {
        self.state = state;
        for task in [self.timer.take(), self.sender.take()]
            .into_iter()
            .flatten()
        {
            task.abort();
        }
    }
}

type NotifyFailure = dyn Fn(&ResourceID, HeartbeatMonitorState) + Send + Sync;

/// A single watchdog checks a monotonic deadline. Heartbeats only move the
/// deadline forward, so even a busy target needs no per-message timer tasks.
pub struct HeartbeatMonitorImpl {
    id: ResourceID,
    config: HeartbeatServicesImpl,
    status: Mutex<Status>,
    notify: Box<NotifyFailure>,
}

impl HeartbeatMonitorImpl {
    pub fn new<I: 'static, O: 'static>(
        id: ResourceID,
        config: HeartbeatServicesImpl,
        listener: Arc<dyn HeartbeatListener<I, O>>,
    ) -> Arc<Self> {
        let mut deadline = Instant::now() + config.heartbeat_timeout();
        let monitor = Arc::new(Self {
            id,
            config,
            status: Mutex::new(Status {
                state: HeartbeatMonitorState::Running,
                last: None,
                deadline,
                failures: 0,
                timer: None,
                sender: None,
            }),
            notify: Box::new(move |id, reason| match reason {
                HeartbeatMonitorState::TimedOut => listener.notify_heartbeat_timeout(id),
                HeartbeatMonitorState::Unreachable => listener.notify_target_unreachable(id),
                _ => unreachable!(),
            }),
        });
        let weak = Arc::downgrade(&monitor);
        let mut status = monitor.status.lock().unwrap();
        status.timer = Some(
            tokio::spawn(async move {
                loop {
                    sleep_until(deadline).await;
                    let Some(monitor) = weak.upgrade() else {
                        return;
                    };
                    let mut status = monitor.status.lock().unwrap();
                    if status.state != HeartbeatMonitorState::Running {
                        return;
                    }
                    if status.deadline > Instant::now() {
                        deadline = status.deadline;
                        continue;
                    }
                    status.finish(HeartbeatMonitorState::TimedOut);
                    drop(status);
                    (monitor.notify)(&monitor.id, HeartbeatMonitorState::TimedOut);
                    return;
                }
            })
            .abort_handle(),
        );
        drop(status);
        monitor
    }

    pub(super) fn attach_sender(&self, sender: AbortHandle) {
        let mut status = self.status.lock().unwrap();
        if status.state == HeartbeatMonitorState::Running {
            status.sender = Some(sender);
        } else {
            sender.abort();
        }
    }

    pub(super) fn report_rpc(&self, result: &rh_common_error::Result<()>) {
        if result.is_ok() {
            self.report_heartbeat_rpc_success();
        } else {
            self.report_heartbeat_rpc_failure();
        }
    }
}

impl HeartbeatMonitor for HeartbeatMonitorImpl {
    fn resource_id(&self) -> &ResourceID {
        &self.id
    }

    fn state(&self) -> HeartbeatMonitorState {
        self.status.lock().unwrap().state
    }

    fn last_heartbeat(&self) -> Option<i64> {
        self.status.lock().unwrap().last
    }

    fn failed_rpc_requests(&self) -> u32 {
        self.status.lock().unwrap().failures
    }

    fn report_heartbeat(&self) -> bool {
        let mut status = self.status.lock().unwrap();
        if status.state != HeartbeatMonitorState::Running {
            return false;
        }
        status.deadline = Instant::now() + self.config.heartbeat_timeout();
        status.last = Some(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as i64,
        );
        true
    }

    fn report_heartbeat_rpc_success(&self) {
        let mut status = self.status.lock().unwrap();
        if status.state == HeartbeatMonitorState::Running {
            status.failures = 0;
        }
    }

    fn report_heartbeat_rpc_failure(&self) {
        let mut status = self.status.lock().unwrap();
        if status.state != HeartbeatMonitorState::Running {
            return;
        }
        status.failures = status.failures.saturating_add(1);
        let threshold = self.config.failed_rpc_requests_until_unreachable();
        if threshold > 0 && status.failures >= threshold as u32 {
            status.finish(HeartbeatMonitorState::Unreachable);
            drop(status);
            (self.notify)(&self.id, HeartbeatMonitorState::Unreachable);
        }
    }

    fn cancel(&self) {
        let mut status = self.status.lock().unwrap();
        if status.state == HeartbeatMonitorState::Running {
            status.finish(HeartbeatMonitorState::Canceled);
        }
    }
}

impl Drop for HeartbeatMonitorImpl {
    fn drop(&mut self) {
        self.cancel();
    }
}
