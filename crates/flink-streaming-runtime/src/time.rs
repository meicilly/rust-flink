use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    cmp::Reverse,
    collections::{BTreeMap, BTreeSet, BinaryHeap, HashMap},
    hash::Hash,
};

pub type TimerCallback = Box<dyn FnOnce(i64) -> Result<()> + Send>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TimerHandle {
    pub timestamp: i64,
    pub sequence: u64,
}

pub trait ProcessingTimeService {
    fn current_processing_time(&self) -> i64;
    fn register_timer(&mut self, timestamp: i64, callback: TimerCallback) -> Result<TimerHandle>;
    fn cancel_timer(&mut self, handle: TimerHandle) -> bool;
    fn quiesce(&mut self);
}

pub trait TimerService {
    fn current_processing_time(&self) -> i64;
    fn current_watermark(&self) -> i64;
    fn register_processing_time_timer(&mut self, time: i64) -> Result<()>;
    fn register_event_time_timer(&mut self, time: i64) -> Result<()>;
    fn delete_processing_time_timer(&mut self, time: i64);
    fn delete_event_time_timer(&mut self, time: i64);
}

pub type PeriodicCallback = Box<dyn FnMut(i64) -> Result<()> + Send>;

enum ClockTimer {
    Once(TimerCallback),
    Periodic(i64, PeriodicCallback),
}

/// Manual clock. Equal timestamps fire in registration order.
pub struct TestProcessingTimeService {
    now: i64,
    sequence: u64,
    timers: BTreeMap<TimerHandle, ClockTimer>,
    terminated: bool,
    quiesced: bool,
}

impl Default for TestProcessingTimeService {
    fn default() -> Self {
        Self {
            now: i64::MIN,
            sequence: 0,
            timers: BTreeMap::new(),
            quiesced: false,
            terminated: false,
        }
    }
}

impl TestProcessingTimeService {
    fn schedule(&mut self, timestamp: i64, callback: ClockTimer) -> Result<TimerHandle> {
        if self.terminated {
            return Err(RhError::new(
                ErrorCode::Cancelled,
                "timer service terminated",
            ));
        }
        let handle = TimerHandle {
            timestamp,
            sequence: self.sequence,
        };
        self.sequence += 1;
        if !self.quiesced {
            self.timers.insert(handle, callback);
        }
        Ok(handle)
    }

    pub fn set_current_time(&mut self, timestamp: i64) -> Result<()> {
        self.now = timestamp;
        while let Some(entry) = self.timers.first_entry() {
            if entry.key().timestamp > timestamp {
                break;
            }
            let (handle, callback) = entry.remove_entry();
            match callback {
                ClockTimer::Once(callback) => callback(handle.timestamp)?,
                ClockTimer::Periodic(period, mut callback) => {
                    callback(handle.timestamp)?;
                    if let Some(timestamp) = handle.timestamp.checked_add(period) {
                        self.timers.insert(
                            TimerHandle {
                                timestamp,
                                ..handle
                            },
                            ClockTimer::Periodic(period, callback),
                        );
                    }
                }
            }
        }
        Ok(())
    }

    pub fn advance(&mut self, delta: i64) -> Result<()> {
        let time = self
            .now
            .checked_add(delta)
            .ok_or_else(|| RhError::new(ErrorCode::Internal, "clock overflow"))?;
        self.set_current_time(time)
    }

    pub fn active_timer_timestamps(&self) -> BTreeSet<i64> {
        self.timers.keys().map(|t| t.timestamp).collect()
    }

    pub fn schedule_at_fixed_rate(
        &mut self,
        initial_delay: i64,
        period: i64,
        callback: PeriodicCallback,
    ) -> Result<TimerHandle> {
        if initial_delay < 0 || period <= 0 {
            return Err(RhError::new(
                ErrorCode::Config,
                "invalid timer delay or period",
            ));
        }
        let timestamp = self
            .now
            .checked_add(initial_delay)
            .ok_or_else(|| RhError::new(ErrorCode::Internal, "clock overflow"))?;
        self.schedule(timestamp, ClockTimer::Periodic(period, callback))
    }

    pub fn schedule_with_fixed_delay(
        &mut self,
        initial_delay: i64,
        period: i64,
        callback: PeriodicCallback,
    ) -> Result<TimerHandle> {
        self.schedule_at_fixed_rate(initial_delay, period, callback)
    }

    pub fn shutdown_service(&mut self) {
        self.quiesce();
        self.terminated = true;
    }
    pub fn is_terminated(&self) -> bool {
        self.terminated
    }

    pub fn num_active_timers(&self) -> usize {
        self.timers.len()
    }
}

impl ProcessingTimeService for TestProcessingTimeService {
    fn current_processing_time(&self) -> i64 {
        self.now
    }
    fn register_timer(&mut self, timestamp: i64, callback: TimerCallback) -> Result<TimerHandle> {
        self.schedule(timestamp, ClockTimer::Once(callback))
    }
    fn cancel_timer(&mut self, handle: TimerHandle) -> bool {
        if self.timers.remove(&handle).is_some() {
            return true;
        }
        // Periodic timers retain their original sequence across rescheduling.
        let current = self
            .timers
            .keys()
            .find(|t| t.sequence == handle.sequence)
            .copied();
        current.is_some_and(|t| self.timers.remove(&t).is_some())
    }
    fn quiesce(&mut self) {
        self.quiesced = true;
        self.timers.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn timers_fire_only_on_manual_advance() -> Result<()> {
        let mut clock = TestProcessingTimeService::default();
        let (tx, rx) = mpsc::channel();
        for (n, time) in [10, 5, 5, 7].into_iter().enumerate() {
            let tx = tx.clone();
            let timer = clock.register_timer(
                time,
                Box::new(move |t| {
                    tx.send((n, t)).unwrap();
                    Ok(())
                }),
            )?;
            if n == 3 {
                assert!(clock.cancel_timer(timer));
            }
        }
        clock.set_current_time(4)?;
        assert!(rx.try_recv().is_err());
        clock.advance(6)?;
        assert_eq!(rx.try_iter().collect::<Vec<_>>(), [(1, 5), (2, 5), (0, 10)]);
        clock.quiesce();
        clock.register_timer(15, Box::new(|_| unreachable!()))?;
        clock.advance(10)?;
        assert_eq!(clock.num_active_timers(), 0);
        Ok(())
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum TimeDomain {
    EventTime,
    ProcessingTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InternalTimer<K> {
    pub key: K,
    pub timestamp: i64,
}

// Store only handles in the heap. Deletions immediately release keys, and
// stale handles cannot alias a later registration at the same timestamp.
struct TimerHeap<K> {
    heap: BinaryHeap<Reverse<TimerHandle>>,
    keys: HashMap<TimerHandle, K>,
    handles: HashMap<(K, i64), TimerHandle>,
    next: u64,
}

impl<K> Default for TimerHeap<K> {
    fn default() -> Self {
        Self {
            heap: BinaryHeap::new(),
            keys: HashMap::new(),
            handles: HashMap::new(),
            next: 0,
        }
    }
}

impl<K: Eq + Hash + Clone> TimerHeap<K> {
    fn register(&mut self, key: K, timestamp: i64) {
        let handle = TimerHandle {
            timestamp,
            sequence: self.next,
        };
        if let std::collections::hash_map::Entry::Vacant(entry) =
            self.handles.entry((key.clone(), timestamp))
        {
            entry.insert(handle);
            self.keys.insert(handle, key);
            self.heap.push(Reverse(handle));
            self.next += 1;
        }
    }

    fn delete(&mut self, key: &K, time: i64) {
        if let Some(handle) = self.handles.remove(&(key.clone(), time)) {
            self.keys.remove(&handle);
            if self.heap.len() > self.keys.len() * 2 + 32 {
                self.heap.retain(|h| self.keys.contains_key(&h.0));
            }
        }
    }

    fn pop_due(&mut self, now: i64) -> Option<InternalTimer<K>> {
        while let Some(&Reverse(handle)) = self.heap.peek() {
            if handle.timestamp > now {
                break;
            }
            self.heap.pop();
            if let Some(key) = self.keys.remove(&handle) {
                self.handles.remove(&(key.clone(), handle.timestamp));
                return Some(InternalTimer {
                    key,
                    timestamp: handle.timestamp,
                });
            }
        }
        None
    }

    fn entries(&self) -> Vec<(&K, i64)> {
        let mut ordered: Vec<_> = self.keys.iter().collect();
        ordered.sort_unstable_by_key(|(handle, _)| **handle);
        ordered
            .into_iter()
            .map(|(handle, key)| (key, handle.timestamp))
            .collect()
    }
}

/// Keyed timers. A window operator uses (key, window) as the timer identity.
pub struct InternalTimerService<K> {
    current: Option<K>,
    watermark: i64,
    now: i64,
    event: TimerHeap<K>,
    processing: TimerHeap<K>,
}

impl<K> Default for InternalTimerService<K> {
    fn default() -> Self {
        Self {
            current: None,
            watermark: i64::MIN,
            now: i64::MIN,
            event: TimerHeap::default(),
            processing: TimerHeap::default(),
        }
    }
}

impl<K: Clone + Eq + Hash> InternalTimerService<K> {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn set_current_key(&mut self, key: K) {
        self.current = Some(key);
    }
    pub fn current_key(&self) -> Result<&K> {
        self.current
            .as_ref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "timer has no current key"))
    }
    pub fn num_event_time_timers(&self) -> usize {
        self.event.keys.len()
    }
    pub fn num_processing_time_timers(&self) -> usize {
        self.processing.keys.len()
    }
    pub fn event_time_timers(&self) -> Vec<(&K, i64)> {
        self.event.entries()
    }
    pub fn processing_time_timers(&self) -> Vec<(&K, i64)> {
        self.processing.entries()
    }

    /// Pop one at a time to honor registrations and deletions made inside on_timer.
    pub fn poll_event_time(&mut self, watermark: i64) -> Option<InternalTimer<K>> {
        self.watermark = self.watermark.max(watermark);
        let timer = self.event.pop_due(self.watermark)?;
        self.current = Some(timer.key.clone());
        Some(timer)
    }
    pub fn poll_processing_time(&mut self, now: i64) -> Option<InternalTimer<K>> {
        self.now = now;
        let timer = self.processing.pop_due(now)?;
        self.current = Some(timer.key.clone());
        Some(timer)
    }
    pub fn advance_watermark(&mut self, watermark: i64) -> Vec<InternalTimer<K>> {
        std::iter::from_fn(|| self.poll_event_time(watermark)).collect()
    }
    pub fn advance_processing_time(&mut self, now: i64) -> Vec<InternalTimer<K>> {
        std::iter::from_fn(|| self.poll_processing_time(now)).collect()
    }
}

impl<K: Clone + Eq + Hash> TimerService for InternalTimerService<K> {
    fn current_processing_time(&self) -> i64 {
        self.now
    }
    fn current_watermark(&self) -> i64 {
        self.watermark
    }
    fn register_processing_time_timer(&mut self, time: i64) -> Result<()> {
        self.processing.register(self.current_key()?.clone(), time);
        Ok(())
    }
    fn register_event_time_timer(&mut self, time: i64) -> Result<()> {
        self.event.register(self.current_key()?.clone(), time);
        Ok(())
    }
    fn delete_processing_time_timer(&mut self, time: i64) {
        if let Some(key) = &self.current {
            self.processing.delete(key, time);
        }
    }
    fn delete_event_time_timer(&mut self, time: i64) {
        if let Some(key) = &self.current {
            self.event.delete(key, time);
        }
    }
}
