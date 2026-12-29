use super::Objects;
use crate::{
    model::Resource, state_error, KubernetesWatch, KubernetesWatchHandle, Labels, WatchEvent,
};
use rh_common_error::Result;
use std::collections::VecDeque;
use tokio::sync::mpsc;

const HISTORY: usize = 128;

// Retain both sides of a mutation so a label change entering or leaving a
// selector becomes ADDED or DELETED for that particular subscriber.
struct Change<T> {
    revision: u64,
    before: Option<T>,
    after: Option<T>,
}

impl<T: Resource> Change<T> {
    fn event(&self, ns: &str, labels: &Labels) -> Option<WatchEvent<T>> {
        let matches = |item: &&T| {
            let meta = item.metadata();
            meta.namespace == ns && meta.matches(labels)
        };
        match (
            self.before.as_ref().filter(matches),
            self.after.as_ref().filter(matches),
        ) {
            (None, None) => None,
            (None, Some(item)) => Some(WatchEvent::Added(item.clone())),
            (Some(_), Some(item)) => Some(WatchEvent::Modified(item.clone())),
            (Some(item), None) => {
                let mut deleted = item.clone();
                deleted.metadata_mut().resource_version = Some(self.revision.to_string());
                Some(WatchEvent::Deleted(deleted))
            }
        }
    }
}

struct Subscriber<T> {
    namespace: String,
    labels: Labels,
    sender: mpsc::Sender<WatchEvent<T>>,
    handle: KubernetesWatchHandle,
}

pub(super) struct MemoryWatch<T> {
    subscribers: Vec<Subscriber<T>>,
    history: VecDeque<Change<T>>,
    compacted: u64,
}

impl<T> Default for MemoryWatch<T> {
    fn default() -> Self {
        Self {
            subscribers: vec![],
            history: VecDeque::new(),
            compacted: 0,
        }
    }
}

impl<T: Resource> MemoryWatch<T> {
    pub(super) fn subscribe(
        &mut self,
        namespace: &str,
        labels: &Labels,
        version: Option<&str>,
        revision: u64,
        objects: &Objects<T>,
    ) -> Result<KubernetesWatch<T>> {
        // Only this server interprets its own revision tokens.
        let since = version
            .filter(|v| !v.is_empty())
            .unwrap_or("0")
            .parse::<u64>()
            .map_err(|_| state_error("invalid in-memory resourceVersion"))?;
        if since > revision {
            return Err(state_error("future resourceVersion"));
        }
        let initial: Vec<_> = if since == 0 || since < self.compacted {
            objects
                .values()
                .filter(|item| {
                    item.metadata().namespace == namespace && item.metadata().matches(labels)
                })
                .cloned()
                .map(WatchEvent::Added)
                .collect()
        } else {
            self.history
                .iter()
                .filter(|change| change.revision > since)
                .filter_map(|change| change.event(namespace, labels))
                .collect()
        };
        let (sender, watch) = KubernetesWatch::channel(initial.len() + HISTORY + 1);
        for event in initial {
            sender
                .try_send(event)
                .map_err(|_| state_error("watch initialization failed"))?;
        }
        self.subscribers.retain(|s| !s.handle.is_closed());
        self.subscribers.push(Subscriber {
            namespace: namespace.into(),
            labels: labels.clone(),
            sender,
            handle: watch.handle(),
        });
        Ok(watch)
    }

    pub(super) fn publish(&mut self, revision: u64, before: Option<T>, after: Option<T>) {
        let change = Change {
            revision,
            before,
            after,
        };
        self.subscribers.retain(|s| {
            if s.handle.is_closed() {
                return false;
            }
            let Some(event) = change.event(&s.namespace, &s.labels) else {
                return true;
            };
            // Never block a writer while it holds the state lock.
            if s.sender.capacity() <= 1 {
                let _ = s.sender.try_send(WatchEvent::Error {
                    code: 410,
                    reason: "Expired".into(),
                    message: "watch consumer fell behind, resubscribe from the last version".into(),
                });
                return false;
            }
            s.sender.try_send(event).is_ok()
        });
        self.history.push_back(change);
        if self.history.len() > HISTORY {
            self.compacted = self.history.pop_front().unwrap().revision;
        }
    }
}
