//! Bounded watch queues with cancellation independent of the consumer.

use crate::WatchEvent;
use tokio::sync::{mpsc, watch};

/// A cloneable handle that can interrupt even an idle HTTP stream.
#[derive(Clone, Debug)]
pub struct KubernetesWatchHandle(watch::Sender<bool>);

impl KubernetesWatchHandle {
    pub fn close(&self) {
        self.0.send_replace(true);
    }

    pub fn is_closed(&self) -> bool {
        *self.0.borrow()
    }

    pub async fn cancelled(&self) {
        let _ = self.0.subscribe().wait_for(|closed| *closed).await;
    }
}

/// Dropping the subscription also cancels its producer.
#[derive(Debug)]
pub struct KubernetesWatch<T> {
    receiver: mpsc::Receiver<WatchEvent<T>>,
    handle: KubernetesWatchHandle,
}

impl<T> KubernetesWatch<T> {
    /// Create a subscription and its producer for a client implementation.
    pub fn channel(capacity: usize) -> (mpsc::Sender<WatchEvent<T>>, Self) {
        let (sender, receiver) = mpsc::channel(capacity);
        let handle = KubernetesWatchHandle(watch::channel(false).0);
        (sender, Self { receiver, handle })
    }

    pub fn handle(&self) -> KubernetesWatchHandle {
        self.handle.clone()
    }

    pub fn close(&self) {
        self.handle.close();
    }

    pub async fn recv(&mut self) -> Option<WatchEvent<T>> {
        tokio::select! {
            biased;
            _ = self.handle.cancelled() => None,
            event = self.receiver.recv() => event,
        }
    }

    pub fn try_recv(&mut self) -> Result<WatchEvent<T>, mpsc::error::TryRecvError> {
        if self.handle.is_closed() {
            return Err(mpsc::error::TryRecvError::Disconnected);
        }
        self.receiver.try_recv()
    }
}

impl<T> Drop for KubernetesWatch<T> {
    fn drop(&mut self) {
        self.close();
    }
}
