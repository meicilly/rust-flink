//! A task may already be running on a Tokio thread. Its synchronous mailbox
//! must stay on the owner thread while snapshot and backend futures make progress.
use rh_common_error::Result;
use std::{future::Future, thread};
use tokio::{
    runtime::{Builder, Handle},
    sync::oneshot,
    task::AbortHandle,
};

pub(crate) struct AsyncWorker {
    handle: Handle,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<thread::JoinHandle<()>>,
}

impl AsyncWorker {
    pub fn new() -> Result<Self> {
        let runtime = Builder::new_current_thread().enable_time().build()?;
        let handle = runtime.handle().clone();
        let (stop, wait) = oneshot::channel();
        let thread = thread::Builder::new()
            .name("flink-async".into())
            .spawn(move || {
                let _ = runtime.block_on(wait);
            })?;
        Ok(Self {
            handle,
            stop: Some(stop),
            thread: Some(thread),
        })
    }
    pub fn spawn(&self, future: impl Future<Output = ()> + Send + 'static) -> AbortHandle {
        self.handle.spawn(future).abort_handle()
    }
}
impl Drop for AsyncWorker {
    fn drop(&mut self) {
        self.stop.take();
        if let Some(worker) = self.thread.take() {
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}
