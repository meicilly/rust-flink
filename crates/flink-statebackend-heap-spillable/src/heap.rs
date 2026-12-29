//! All views and the optional pressure worker share a single current key and
//! serialize publication of an entry with the synchronous checkpoint cut.

use crate::{
    lru::{EntryKey, Lru},
    spill_store::SpillStore,
    SpillStats, SpillableOptions,
};
use bytes::Bytes;
use flink_core::StateKind;
use rh_common_error::{ErrorCode, Result, RhError};
use std::{
    collections::HashMap,
    sync::{Arc, Condvar, Mutex, MutexGuard},
    thread::{self, JoinHandle},
};

pub(crate) struct Heap {
    pub options: SpillableOptions,
    pub current: Option<(i32, Bytes)>,
    pub kinds: HashMap<Arc<str>, StateKind>,
    pub hot: Lru,
    pub cold: SpillStore,
    counters: SpillStats,
    worker_error: Option<RhError>,
}

impl Heap {
    pub fn new(options: SpillableOptions) -> Result<Self> {
        Ok(Self {
            cold: SpillStore::new(&options)?,
            options,
            current: None,
            kinds: HashMap::new(),
            hot: Lru::default(),
            counters: SpillStats::default(),
            worker_error: None,
        })
    }

    pub fn register(&mut self, name: Arc<str>, kind: StateKind) -> Result<()> {
        if *self.kinds.entry(name).or_insert(kind) != kind {
            return Err(RhError::new(
                ErrorCode::State,
                "incompatible state kind for this name",
            ));
        }
        Ok(())
    }

    pub fn stats(&self) -> SpillStats {
        let mut stats = self.counters;
        stats.hot_bytes = self.hot.bytes();
        stats.hot_entries = self.hot.len();
        self.cold.populate_stats(&mut stats);
        stats
    }

    /// Read one version for a read-modify-write without prematurely retiring
    /// the old disk record if the user's accumulator or serializer fails.
    pub fn lookup(&mut self, key: &EntryKey) -> Result<Option<Bytes>> {
        if let Some(value) = self.hot.get(key) {
            return Ok(Some(value));
        }
        let value = self.cold.get(key)?;
        if value.is_some() {
            self.counters.reload_count += 1;
        }
        Ok(value)
    }

    pub fn read(&mut self, key: EntryKey) -> Result<Option<Bytes>> {
        let value = self.lookup(&key)?;
        if let Some(bytes) = &value {
            if self.cold.contains(&key) && key.size(bytes.len()) <= self.options.memory_budget_bytes
            {
                self.put(key, bytes.clone())?;
            }
        }
        Ok(value)
    }

    pub fn clear(&mut self, key: &EntryKey) {
        self.hot.remove(key);
        self.cold.remove(key);
        self.maybe_compact();
    }

    /// Pre-evict before committing a replacement. Even a failed spill may
    /// change residency, but it cannot lose the previous logical value.
    pub fn put(&mut self, key: EntryKey, value: Bytes) -> Result<()> {
        let size = key.size(value.len());
        let budget = self.options.memory_budget_bytes;
        if size > budget {
            // An indivisible oversized value bypasses the cache. A read of
            // this record can return it without flushing unrelated hot keys.
            self.cold.put(&key, &value)?;
            self.hot.remove(&key);
            self.counters.spill_count += 1;
        } else {
            let replaced = self.hot.size_of(&key);
            let projected = self.hot.bytes() - replaced + size;
            if projected > budget
                || (!self.options.async_spill_enabled && projected > self.options.trigger())
            {
                // A single MRU entry may exceed the soft target if it fits
                // the hard ceiling. Retain it in preference to older entries.
                let remaining = self.options.target().saturating_sub(size);
                self.evict_to(remaining + replaced, Some(&key))?;
            }
            self.cold.remove(&key);
            self.hot.insert(key, value);
            self.counters.peak_hot_bytes = self.counters.peak_hot_bytes.max(self.hot.bytes());
        }
        self.maybe_compact();
        Ok(())
    }

    fn maybe_compact(&mut self) {
        if self
            .cold
            .needs_compaction(self.options.compact_tombstone_ratio)
        {
            // This is maintenance after a successful publication. Keep the
            // original files on failure and leave explicit compaction retryable.
            if let Err(error) = self.cold.compact() {
                tracing::warn!(%error, "automatic spill compaction failed");
            }
        }
    }

    fn evict_to(&mut self, limit: u64, exclude: Option<&EntryKey>) -> Result<usize> {
        let mut count = 0;
        while self.hot.bytes() > limit {
            let Some((key, value)) = self.hot.oldest(exclude) else {
                break;
            };
            self.cold.put(key, value)?;
            let key = key.clone();
            self.hot.remove(&key);
            self.counters.spill_count += 1;
            count += 1;
        }
        Ok(count)
    }

    pub fn spill_to_target(&mut self) -> Result<usize> {
        self.evict_to(self.options.target(), None)
    }

    fn needs_worker(&self) -> bool {
        self.options.async_spill_enabled
            && self.worker_error.is_none()
            && self.hot.bytes() > self.options.trigger()
    }
}

pub(crate) struct Shared {
    heap: Mutex<Option<Heap>>,
    ready: Condvar,
}

impl Shared {
    pub fn new(heap: Heap) -> Arc<Self> {
        Arc::new(Self {
            heap: Mutex::new(Some(heap)),
            ready: Condvar::new(),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Option<Heap>>> {
        self.heap
            .lock()
            .map_err(|_| RhError::new(ErrorCode::State, "spillable state lock poisoned"))
    }

    pub fn with<T>(&self, action: impl FnOnce(&mut Heap) -> Result<T>) -> Result<T> {
        let mut guard = self.lock()?;
        let heap = guard
            .as_mut()
            .ok_or_else(|| RhError::new(ErrorCode::State, "keyed backend disposed"))?;
        if let Some(error) = heap.worker_error.take() {
            return Err(error);
        }
        let result = action(heap);
        if heap.needs_worker() {
            self.ready.notify_one();
        }
        result
    }

    /// A condition, rather than a queue of payloads, coalesces pressure
    /// notifications. The worker always evicts from the current LRU order.
    pub fn start_worker(self: &Arc<Self>) -> Result<JoinHandle<()>> {
        let shared = self.clone();
        Ok(thread::Builder::new()
            .name("flink-heap-spill".into())
            .spawn(move || {
                let Ok(mut guard) = shared.heap.lock() else {
                    return;
                };
                loop {
                    let Some(heap) = guard.as_mut() else { return };
                    if heap.needs_worker() {
                        if let Err(error) = heap.spill_to_target() {
                            heap.worker_error = Some(error);
                        }
                    }
                    let Ok(next) = shared.ready.wait(guard) else {
                        return;
                    };
                    guard = next;
                }
            })?)
    }

    pub fn close(&self, worker: Option<JoinHandle<()>>) -> Result<()> {
        // Wake and join even if user code panicked while holding the lock.
        let heap = self.heap.lock().unwrap_or_else(|e| e.into_inner()).take();
        self.ready.notify_one();
        if let Some(handle) = worker {
            handle
                .join()
                .map_err(|_| RhError::new(ErrorCode::State, "spill worker panicked"))?;
        }
        if let Some(error) = heap.and_then(|heap| heap.worker_error) {
            return Err(error);
        }
        Ok(())
    }
}
