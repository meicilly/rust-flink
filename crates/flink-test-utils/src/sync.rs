//! Asynchronous latches for coordinating test tasks without sleeps.
use std::{
    future::Future,
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
};
use tokio::sync::Notify;

/// Once triggered, all current and future waiters can proceed.
#[derive(Debug, Default)]
pub struct OneShotLatch {
    triggered: AtomicBool,
    notify: Notify,
}

impl OneShotLatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_triggered(&self) -> bool {
        self.triggered.load(Ordering::Acquire)
    }

    pub fn trigger(&self) {
        if !self.triggered.swap(true, Ordering::Release) {
            self.notify.notify_waiters();
        }
    }

    pub async fn wait(&self) {
        // notify_waiters covers futures created before the state check,
        // including futures that have yet to be polled.
        let notified = self.notify.notified();
        if !self.is_triggered() {
            notified.await;
        }
    }
}

/// Every trigger wakes the current waiters and advances a shared generation.
#[derive(Debug, Default)]
pub struct MultiShotLatch {
    generation: AtomicU64,
    notify: Notify,
}

impl MultiShotLatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn trigger(&self) -> u64 {
        let generation = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        self.notify.notify_waiters();
        generation
    }

    /// Register immediately for the next trigger, even before the first poll.
    pub fn wait(&self) -> impl Future<Output = ()> + '_ {
        self.notify.notified()
    }

    /// Wait for a numbered trigger, including one that already happened.
    pub async fn wait_for(&self, generation: u64) {
        loop {
            let notified = self.wait();
            if self.generation() >= generation {
                return;
            }
            notified.await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{sync::Arc, time::Duration};
    use tokio::time::timeout;

    const LIMIT: Duration = Duration::from_secs(2);

    #[tokio::test]
    async fn one_shot_releases_every_waiter_and_stays_open() {
        let latch = Arc::new(OneShotLatch::new());
        let mut waiters = Vec::new();
        for _ in 0..4 {
            let latch = latch.clone();
            waiters.push(tokio::spawn(async move { latch.wait().await }));
        }
        tokio::task::yield_now().await;
        assert!(!latch.is_triggered());
        assert!(waiters.iter().all(|waiter| !waiter.is_finished()));
        latch.trigger();
        latch.trigger();
        assert!(latch.is_triggered());
        for waiter in waiters {
            timeout(LIMIT, waiter).await.unwrap().unwrap();
        }
        timeout(LIMIT, latch.wait()).await.unwrap();
    }

    #[tokio::test]
    async fn multi_shot_broadcasts_even_before_first_poll() {
        let latch = MultiShotLatch::new();
        for expected in 1..=3 {
            let first = latch.wait();
            let second = latch.wait();
            assert_eq!(latch.trigger(), expected);
            timeout(LIMIT, first).await.unwrap();
            timeout(LIMIT, second).await.unwrap();
            assert_eq!(latch.generation(), expected);
        }
    }

    #[tokio::test]
    async fn multi_shot_waits_for_the_requested_generation() {
        let latch = Arc::new(MultiShotLatch::new());
        let waiter = tokio::spawn({
            let latch = latch.clone();
            async move { latch.wait_for(2).await }
        });
        latch.trigger();
        tokio::task::yield_now().await;
        assert!(!waiter.is_finished());
        latch.trigger();
        timeout(LIMIT, waiter).await.unwrap().unwrap();
        timeout(LIMIT, latch.wait_for(1)).await.unwrap();
    }
}
