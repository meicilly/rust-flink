use super::checkpoint_error;
use crate::JobStatus;
use async_trait::async_trait;
use rh_common_error::Result;
use std::sync::atomic::{AtomicU64, Ordering};

pub const INITIAL_CHECKPOINT_ID: u64 = 1;

#[async_trait]
pub trait CheckpointIDCounter: Send + Sync {
    fn start(&self) -> Result<()>;
    fn get_and_increment(&self) -> Result<u64>;
    fn get(&self) -> u64;
    fn set_count(&self, next: u64) -> Result<()>;
    async fn shutdown(&self, status: JobStatus) -> Result<()>;
}

pub struct StandaloneCheckpointIDCounter {
    next: AtomicU64,
}

impl StandaloneCheckpointIDCounter {
    pub fn new() -> Self {
        Self {
            next: AtomicU64::new(INITIAL_CHECKPOINT_ID),
        }
    }
}

impl Default for StandaloneCheckpointIDCounter {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl CheckpointIDCounter for StandaloneCheckpointIDCounter {
    fn start(&self) -> Result<()> {
        Ok(())
    }

    fn get_and_increment(&self) -> Result<u64> {
        self.next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |id| id.checked_add(1))
            .map_err(|_| checkpoint_error("checkpoint ID exhausted"))
    }

    fn get(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    fn set_count(&self, next: u64) -> Result<()> {
        self.next
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                (next >= current).then_some(next)
            })
            .map(|_| ())
            .map_err(|_| checkpoint_error("checkpoint ID cannot move backwards"))
    }

    async fn shutdown(&self, _status: JobStatus) -> Result<()> {
        Ok(())
    }
}
