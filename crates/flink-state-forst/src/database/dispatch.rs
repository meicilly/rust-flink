//! Bound blocking work before submitting it to the runtime. Queued batches
//! wait asynchronously, without tying up a worker or holding the store lock.
use crate::ForStConfigurableOptions;
use flink_core::StateFuture;
use flink_state::{oneshot, storage::blocking_io};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};

pub(super) struct Dispatch {
    pub reads: Lane,
    pub writes: Lane,
    pub inline: bool,
}

impl Dispatch {
    pub fn new(config: ForStConfigurableOptions) -> Self {
        Self {
            reads: Lane::new(config.executor_read_io_parallelism),
            writes: Lane::new(config.executor_write_io_parallelism),
            inline: config.executor_coordinator_inline,
        }
    }
}

#[derive(Clone)]
pub(super) struct Lane(Arc<Mutex<Slots>>);

struct Slots {
    free: usize,
    waiting: VecDeque<oneshot::Sender<Permit>>,
}

struct Permit(Option<Lane>);

impl Lane {
    fn new(free: usize) -> Self {
        Self(Arc::new(Mutex::new(Slots {
            free,
            waiting: VecDeque::new(),
        })))
    }

    pub fn fully_loaded(&self) -> bool {
        self.0.lock().unwrap_or_else(|e| e.into_inner()).free == 0
    }

    async fn acquire(&self) -> Result<Permit> {
        let receiver = {
            let mut slots = self.0.lock().unwrap_or_else(|e| e.into_inner());
            if slots.free > 0 {
                slots.free -= 1;
                return Ok(Permit(Some(self.clone())));
            }
            let (sender, receiver) = oneshot::channel();
            slots.waiting.push_back(sender);
            receiver
        };
        receiver
            .await
            .map_err(|_| RhError::new(ErrorCode::Cancelled, "ForSt executor closed"))
    }

    pub fn run(&self, work: impl FnOnce() -> Result<()> + Send + 'static) -> StateFuture<()> {
        let lane = self.clone();
        Box::pin(async move {
            let permit = lane.acquire().await?;
            blocking_io(move || {
                // Cancelling the future cannot release a running worker's slot.
                let _permit = permit;
                work()
            })
            .await
        })
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        let Some(lane) = self.0.take() else { return };
        loop {
            let next = {
                let mut slots = lane.0.lock().unwrap_or_else(|e| e.into_inner());
                let Some(next) = slots.waiting.pop_front() else {
                    slots.free += 1;
                    return;
                };
                next
            };
            // Skip cancelled waiters without recursively dropping permits.
            match next.send(Permit(Some(lane.clone()))) {
                Ok(()) => return,
                Err(mut unused) => unused.0 = None,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        future::Future,
        task::{Context, Waker},
    };

    #[test]
    fn separate_read_and_write_limits_survive_cancelled_waiters() {
        let dispatch = Dispatch::new(ForStConfigurableOptions {
            executor_read_io_parallelism: 2,
            executor_write_io_parallelism: 1,
            ..Default::default()
        });
        let mut cx = Context::from_waker(Waker::noop());
        let mut read1 = Box::pin(dispatch.reads.acquire());
        let mut read2 = Box::pin(dispatch.reads.acquire());
        let mut read3 = Box::pin(dispatch.reads.acquire());
        let mut write1 = Box::pin(dispatch.writes.acquire());
        let mut write2 = Box::pin(dispatch.writes.acquire());
        let mut write3 = Box::pin(dispatch.writes.acquire());
        let first = read1.as_mut().poll(&mut cx);
        assert!(!dispatch.reads.fully_loaded());
        let second = read2.as_mut().poll(&mut cx);
        assert!(dispatch.reads.fully_loaded());
        assert!(!dispatch.writes.fully_loaded());
        let writer = write1.as_mut().poll(&mut cx);
        assert!(dispatch.writes.fully_loaded());
        assert!(first.is_ready() && second.is_ready() && writer.is_ready());
        assert!(read3.as_mut().poll(&mut cx).is_pending());
        assert!(write2.as_mut().poll(&mut cx).is_pending());
        assert!(write3.as_mut().poll(&mut cx).is_pending());
        drop(write2);
        drop(writer);
        assert!(write3.as_mut().poll(&mut cx).is_ready());
        assert!(!dispatch.writes.fully_loaded());
        assert!(read3.as_mut().poll(&mut cx).is_pending());
        drop(second);
        assert!(read3.as_mut().poll(&mut cx).is_ready());
        assert!(!dispatch.reads.fully_loaded());
    }
}
