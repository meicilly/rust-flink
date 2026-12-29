//! Weak registrations let cancelled futures release their task immediately.
use std::sync::{Arc, Mutex, Weak};
use std::task::Waker;

#[derive(Default)]
pub(crate) struct Waiter(Arc<Mutex<Option<Waker>>>);

impl Waiter {
    pub fn arm(&self, waker: &Waker) {
        *self.0.lock().unwrap() = Some(waker.clone());
    }
}

#[derive(Default)]
pub(crate) struct Waiters(Vec<Weak<Mutex<Option<Waker>>>>);

impl Waiters {
    pub fn register(&mut self, waiter: &Waiter) {
        let entry = Arc::downgrade(&waiter.0);
        self.0.retain(|w| w.strong_count() != 0);
        if !self.0.iter().any(|w| w.ptr_eq(&entry)) {
            self.0.push(entry);
        }
    }

    pub fn take(&mut self) -> Vec<Waker> {
        self.0
            .drain(..)
            .filter_map(|entry| entry.upgrade()?.lock().unwrap().take())
            .collect()
    }
}

pub(crate) fn wake_all(wakers: Vec<Waker>) {
    for waker in wakers {
        waker.wake();
    }
}
