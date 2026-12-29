//! A single Tokio task serializes driver commands, timed heartbeats and shutdown.
use super::{YarnResourceManagerDriver, YarnWorkerNode};
use crate::{
    config_error, state_error, ContainerExitStatus, ContainerId, ResourceSpec, YarnApplicationState,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::{mpsc, oneshot, Mutex, Notify},
    task::JoinHandle,
    time::{sleep_until, Instant},
};

/// Worker lifecycle callbacks in driver order. Callbacks run on the heartbeat
/// task and should hand off lengthy work without blocking that task.
pub trait YarnWorkerEventHandler: Send + Sync {
    /// The NodeManager accepted the worker's launch context.
    fn on_worker_started(&self, worker: YarnWorkerNode);
    /// An active worker completed or was explicitly released.
    fn on_worker_terminated(&self, id: ContainerId, status: ContainerExitStatus);
    /// The driver stopped after an unrecoverable failure.
    fn on_fatal_error(&self, error: RhError);
}

/// Default handler for callers that do not consume worker events.
#[derive(Debug, Default)]
pub struct NoopYarnWorkerEventHandler;

impl YarnWorkerEventHandler for NoopYarnWorkerEventHandler {
    fn on_worker_started(&self, _: YarnWorkerNode) {}
    fn on_worker_terminated(&self, _: ContainerId, _: ContainerExitStatus) {}
    fn on_fatal_error(&self, _: RhError) {}
}

enum Command {
    Request(ResourceSpec, oneshot::Sender<Result<u64>>),
    Release(ContainerId, oneshot::Sender<Result<()>>),
    Cancel(u64, oneshot::Sender<Result<()>>),
    Shutdown(YarnApplicationState, String),
}

/// Runs an AM driver on its adaptive heartbeat schedule. A request or release
/// also wakes the task immediately, even when the idle interval is long.
pub struct YarnHeartbeatLoop {
    driver: YarnResourceManagerDriver,
    max_retries: u32,
    backoff: Duration,
}

impl YarnHeartbeatLoop {
    /// Use a no-op handler and retry a failed transport up to three times,
    /// waiting one second between attempts.
    pub fn new(driver: YarnResourceManagerDriver) -> Self {
        Self {
            driver,
            max_retries: 3,
            backoff: Duration::from_secs(1),
        }
    }

    /// Deliver worker and fatal events to this handler.
    pub fn with_event_handler(mut self, handler: Arc<dyn YarnWorkerEventHandler>) -> Self {
        self.driver.events = Some(handler);
        self
    }

    /// Retry consecutive network, RPC or I/O errors from allocation with a fixed
    /// delay. Zero retries fails immediately. A successful heartbeat resets the
    /// budget. Fencing and errors after consuming a delta are always terminal.
    pub fn with_transport_retry(mut self, max_retries: u32, backoff: Duration) -> Self {
        self.max_retries = max_retries;
        self.backoff = backoff;
        self
    }

    /// Register a new AM before returning its running handle.
    pub async fn start(mut self, tracking_url: &str) -> Result<YarnDriverHandle> {
        self.driver.initialize(tracking_url).await?;
        self.spawn()
    }

    /// Start the background task for an already initialized driver.
    pub fn spawn(self) -> Result<YarnDriverHandle> {
        if !self.driver.is_running() {
            return Err(state_error(
                "initialize the YARN driver before spawning heartbeats",
            ));
        }
        let (commands, receiver) = mpsc::channel(64);
        let wakeup = Arc::new(Notify::new());
        let task = tokio::spawn(self.run(receiver, wakeup.clone()));
        Ok(YarnDriverHandle(Arc::new(BackgroundDriver {
            commands,
            wakeup,
            task: Mutex::new(Some(task)),
        })))
    }

    async fn run(
        mut self,
        mut commands: mpsc::Receiver<Command>,
        wakeup: Arc<Notify>,
    ) -> Result<()> {
        let mut retries = 0;
        let mut deadline = Instant::now() + self.driver.heartbeat_interval();
        let mut shutdown = None;
        loop {
            // Only wait operations are cancellable. Never interrupt an in-flight
            // allocation or launch to service another command.
            tokio::select! {
                command = commands.recv() => {
                    let changed = match command {
                        Some(Command::Request(spec, reply)) => {
                            respond(reply, self.driver.request_resource(spec).await)
                        }
                        Some(Command::Release(id, reply)) => {
                            respond(reply, self.driver.release_resource(id).await)
                        }
                        Some(Command::Cancel(id, reply)) => {
                            respond(reply, self.driver.cancel_request(id).await)
                        }
                        Some(Command::Shutdown(state, diagnostics)) => {
                            // Close admission, then finish all commands already accepted.
                            commands.close();
                            shutdown.get_or_insert((state, diagnostics));
                            continue;
                        }
                        None => {
                            let (state, diagnostics) = shutdown.unwrap_or_else(|| (
                                YarnApplicationState::Failed, "all YARN driver handles dropped".into(),
                            ));
                            return self.driver.shutdown(state, &diagnostics).await;
                        }
                    };
                    if changed && retries == 0 {
                        wakeup.notify_one();
                    }
                    continue;
                }
                _ = wakeup.notified(), if shutdown.is_none() => {
                    if retries != 0 {
                        continue;
                    }
                }
                _ = sleep_until(deadline), if shutdown.is_none() => {}
            }

            match self.driver.heartbeat().await {
                Ok(_) => {
                    retries = 0;
                    deadline = Instant::now() + self.driver.heartbeat_interval();
                }
                Err(error)
                    if self.driver.is_running()
                        && matches!(
                            error.code(),
                            ErrorCode::Network | ErrorCode::Rpc | ErrorCode::Io
                        )
                        && retries < self.max_retries =>
                {
                    retries += 1;
                    tracing::warn!(%error, retries, "retrying YARN heartbeat");
                    deadline = Instant::now() + self.backoff;
                }
                Err(error) => {
                    commands.close();
                    // The deterministic driver already stops on fencing or a
                    // consumed delta. Never unregister a superseded AM.
                    let mut failure = error;
                    if self.driver.is_running() {
                        if let Err(cleanup) = self
                            .driver
                            .shutdown(YarnApplicationState::Failed, &failure.message)
                            .await
                        {
                            failure
                                .message
                                .push_str(&format!(", failed to unregister AM: {cleanup}"));
                        }
                    }
                    self.driver
                        .events
                        .as_deref()
                        .unwrap_or(&NoopYarnWorkerEventHandler)
                        .on_fatal_error(RhError::new(failure.code(), failure.message.clone()));
                    return Err(failure);
                }
            }
        }
    }
}

// A caller dropping its reply future does not undo a command accepted by the RM.
fn respond<T>(reply: oneshot::Sender<Result<T>>, result: Result<T>) -> bool {
    let changed = result.is_ok();
    let _ = reply.send(result);
    changed
}

struct BackgroundDriver {
    commands: mpsc::Sender<Command>,
    wakeup: Arc<Notify>,
    task: Mutex<Option<JoinHandle<Result<()>>>>,
}

/// Cloneable command sender for a single background AM. Dropping every handle
/// without shutdown causes the task to unregister the abandoned AM as failed.
#[derive(Clone)]
pub struct YarnDriverHandle(Arc<BackgroundDriver>);

impl YarnDriverHandle {
    async fn submit<T>(
        &self,
        command: impl FnOnce(oneshot::Sender<Result<T>>) -> Command,
    ) -> Result<T> {
        let (reply, response) = oneshot::channel();
        self.0
            .commands
            .send(command(reply))
            .await
            .map_err(|_| state_error("YARN driver stopped"))?;
        response
            .await
            .map_err(|_| state_error("YARN driver stopped before replying"))?
    }

    /// Request one worker and return its correlation ID once the RM accepts it.
    pub async fn request_resource(&self, resource: ResourceSpec) -> Result<u64> {
        self.submit(|reply| Command::Request(resource, reply)).await
    }

    /// Return a running worker to YARN and wake the heartbeat task.
    pub async fn release_resource(&self, id: ContainerId) -> Result<()> {
        self.submit(|reply| Command::Release(id, reply)).await
    }

    /// Withdraw a request that has not yet been allocated.
    pub async fn cancel_request(&self, request_id: u64) -> Result<()> {
        self.submit(|reply| Command::Cancel(request_id, reply))
            .await
    }

    /// Request an early allocation poll, for example after an external exit
    /// notification. Coalesced wakeups respect an ongoing transport backoff.
    pub fn wake_up(&self) {
        self.0.wakeup.notify_one();
    }

    /// Drain accepted commands, unregister the AM, and join the background task.
    /// The first caller observes any fatal heartbeat or shutdown error. Subsequent
    /// calls wait for the same task to exit and do not deregister a second time.
    pub async fn shutdown(
        &self,
        final_state: YarnApplicationState,
        diagnostics: impl Into<String>,
    ) -> Result<()> {
        if !final_state.is_terminal() {
            return Err(config_error("AM shutdown requires a terminal state"));
        }
        let mut task = self.0.task.lock().await;
        let Some(join) = task.as_mut() else {
            return Ok(());
        };
        // A terminal heartbeat may already have closed the channel. Always
        // join, even then, so the original failure reaches the caller.
        let _ = self
            .0
            .commands
            .send(Command::Shutdown(final_state, diagnostics.into()))
            .await;
        let result = join.await;
        *task = None;
        result.map_err(|error| state_error(format!("YARN heartbeat task failed: {error}")))?
    }
}
