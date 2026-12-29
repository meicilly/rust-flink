//! A single Tokio consumer drives each endpoint. A timer only posts a
//! message. It never executes the user's callback itself.
use crate::{MainThreadExecutor, RpcTask};
use rh_common_error::{ErrorCode, Result, RhError};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;
use tokio::runtime::{Builder, Handle};
use tokio::sync::{mpsc, oneshot, watch, Semaphore};
use tokio::time::{sleep_until, Instant};

tokio::task_local! {
    // A task spawned by a callback on this same runtime is not a callback.
    static IN_CALLBACK: ();
}

fn closed() -> RhError {
    RhError::new(ErrorCode::Cancelled, "RPC mailbox closed")
}

fn full() -> RhError {
    RhError::new(ErrorCode::Backpressure, "RPC mailbox full")
}

#[derive(Clone)]
pub struct TokioMainThreadExecutor {
    sender: Arc<Mutex<Option<mpsc::Sender<RpcTask>>>>,
    timers: Arc<Semaphore>,
    runtime: Handle,
    owner: ThreadId,
    stopped: watch::Receiver<bool>,
}

impl TokioMainThreadExecutor {
    pub fn new(capacity: usize) -> Result<Self> {
        Self::with_name("rpc-main", capacity)
    }

    pub fn with_name(name: impl Into<String>, capacity: usize) -> Result<Self> {
        if !(1..=Semaphore::MAX_PERMITS).contains(&capacity) {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid RPC mailbox capacity",
            ));
        }
        let (sender, mut receiver) = mpsc::channel::<RpcTask>(capacity);
        let (done, stopped) = watch::channel(false);
        let runtime = Builder::new_current_thread().enable_time().build()?;
        let handle = runtime.handle().clone();
        let worker = thread::Builder::new().name(name.into()).spawn(move || {
            runtime.block_on(async move {
                while let Some(task) = receiver.recv().await {
                    // A failed callback cancels its own reply, without losing
                    // the other messages that the mailbox has accepted.
                    let _ = catch_unwind(AssertUnwindSafe(|| IN_CALLBACK.sync_scope((), task)));
                }
            });
            drop(runtime);
            let _ = done.send(true);
        })?;
        Ok(Self {
            sender: Arc::new(Mutex::new(Some(sender))),
            timers: Arc::new(Semaphore::new(capacity)),
            runtime: handle,
            owner: worker.thread().id(),
            stopped,
        })
    }

    pub async fn call<T: Send + 'static>(
        &self,
        f: impl FnOnce() -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (reply, response) = oneshot::channel();
        self.execute(Box::new(move || {
            let _ = reply.send(f());
        }))?;
        response.await.map_err(|_| closed())?
    }

    /// Pending timers have their own bounded budget. Once due they wait for
    /// mailbox capacity in FIFO order with the other senders.
    pub fn schedule(&self, delay: Duration, task: RpcTask) -> Result<()> {
        let deadline = Instant::now()
            .checked_add(delay)
            .ok_or_else(|| RhError::new(ErrorCode::Config, "RPC timer overflow"))?;
        let sender = self.sender.lock().unwrap();
        if sender.is_none() {
            return Err(closed());
        }
        let permit = self
            .timers
            .clone()
            .try_acquire_owned()
            .map_err(|_| full())?;
        let weak = Arc::downgrade(&self.sender);
        let mut stopped = self.stopped.clone();
        // An independent caller runtime can post a due timer even when the
        // endpoint is inside a long callback. Synchronous callers can always
        // use the endpoint's own time driver.
        let timer = Handle::try_current().unwrap_or_else(|_| self.runtime.clone());
        timer.spawn(async move {
            tokio::select! {
                _ = stopped.changed() => return,
                _ = sleep_until(deadline) => {}
            }
            let sender = weak.upgrade().and_then(|s| s.lock().unwrap().clone());
            if let Some(sender) = sender {
                let _ = sender.send(task).await;
            }
            drop(permit);
        });
        Ok(())
    }

    /// Stop accepting work, cancel timers which have not fired, then wait
    /// for all messages already admitted to the mailbox to be executed.
    pub async fn close(&self) -> Result<()> {
        let sender = self.sender.lock().unwrap().take();
        drop(sender);
        if self.is_main_thread() {
            // A callback cannot join its own consumer.
            return Ok(());
        }
        let mut stopped = self.stopped.clone();
        stopped.wait_for(|done| *done).await.map_err(|_| closed())?;
        Ok(())
    }
}

impl MainThreadExecutor for TokioMainThreadExecutor {
    fn execute(&self, task: RpcTask) -> Result<()> {
        let sender = self.sender.lock().unwrap().clone().ok_or_else(closed)?;
        sender.try_send(task).map_err(|error| match error {
            mpsc::error::TrySendError::Full(_) => full(),
            mpsc::error::TrySendError::Closed(_) => closed(),
        })
    }

    fn is_main_thread(&self) -> bool {
        self.owner == thread::current().id() && IN_CALLBACK.try_with(|_| ()).is_ok()
    }
}

// Endpoint shutdown may suspend while waiting for a resource. Drive its
// continuation on this same single-threaded runtime, with the main-thread
// marker scoped to each poll. The legacy mailbox has its own OS thread.
pub(crate) fn run_shutdown(caller: Handle, shutdown: impl Future<Output = ()> + Send + 'static) {
    if IN_CALLBACK.try_with(|_| ()).is_ok() {
        tokio::spawn(IN_CALLBACK.scope((), shutdown));
    } else if let Ok(runtime) = Handle::try_current() {
        runtime.spawn(shutdown);
    } else {
        caller.block_on(shutdown);
    }
}
