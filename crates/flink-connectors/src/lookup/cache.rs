use super::LookupCacheConfig;
use flink_table_common::{FieldValue, RowData};
use rh_common_error::Result;
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::time::Instant;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LookupCacheMetrics {
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
    pub expirations: u64,
    pub size: usize,
}

// FieldValue contains floats and cannot implement Eq + Hash. The tagged JSON
// encoding distinguishes SQL types and composite key boundaries. Non-finite
// numbers would all serialize as null, so never share entries for those keys.
pub(super) fn key_bytes(key: &[FieldValue]) -> Option<Vec<u8>> {
    if key.iter().any(|v| match v {
        FieldValue::Float(n) => !n.is_finite(),
        FieldValue::Double(n) => !n.is_finite(),
        _ => false,
    }) {
        return None;
    }
    serde_json::to_vec(key).ok()
}

struct Entry {
    rows: Arc<[RowData]>,
    written: u64,
    accessed: u64,
}

#[derive(Default)]
struct State {
    entries: HashMap<Arc<[u8]>, Entry>,
    // Independent indices keep both expiration and LRU eviction logarithmic.
    // Sequence numbers break ties even when the Tokio clock is paused.
    writes: BTreeMap<u64, (Instant, Arc<[u8]>)>,
    accesses: BTreeMap<u64, Arc<[u8]>>,
    sequence: u64,
    metrics: LookupCacheMetrics,
}

impl State {
    fn remove(&mut self, key: &[u8]) {
        if let Some(entry) = self.entries.remove(key) {
            self.writes.remove(&entry.written);
            self.accesses.remove(&entry.accessed);
        }
    }

    fn expire(&mut self, now: Instant, ttl: Duration) {
        while let Some((_, (written, key))) = self.writes.first_key_value() {
            if now.duration_since(*written) < ttl {
                break;
            }
            self.remove(&key.clone());
            self.metrics.expirations += 1;
        }
    }
}

/// A thread-safe, expire-after-write cache. An empty vector is a cached miss,
/// distinct from a key that has never been looked up.
pub struct LruLookupCache {
    config: LookupCacheConfig,
    state: Mutex<State>,
}

impl LruLookupCache {
    pub fn new(config: LookupCacheConfig) -> Result<Self> {
        config.validate()?;
        Ok(Self {
            config,
            state: Mutex::default(),
        })
    }

    pub fn get(&self, key: &[FieldValue]) -> Option<Vec<RowData>> {
        let key = key_bytes(key);
        let mut state = self.state.lock().unwrap();
        state.expire(Instant::now(), self.config.ttl);
        state.sequence += 1;
        let sequence = state.sequence;
        let Some(entry) = key.as_deref().and_then(|k| state.entries.get_mut(k)) else {
            state.metrics.misses += 1;
            return None;
        };
        let previous = std::mem::replace(&mut entry.accessed, sequence);
        let rows = Arc::clone(&entry.rows);
        let key = state.accesses.remove(&previous).unwrap();
        state.accesses.insert(sequence, key);
        state.metrics.hits += 1;
        // Copy potentially large, non-unique result sets outside the cache lock.
        drop(state);
        Some(rows.to_vec())
    }

    pub fn put(&self, key: &[FieldValue], rows: Vec<RowData>) {
        let Some(key) = key_bytes(key) else { return };
        let rows: Arc<[RowData]> = rows.into();
        let key: Arc<[u8]> = key.into();
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        state.expire(now, self.config.ttl);
        state.remove(&key);
        if rows.is_empty() && !self.config.cache_missing_keys {
            return;
        }
        if state.entries.len() == self.config.max_rows {
            let oldest = state.accesses.first_key_value().unwrap().1.clone();
            state.remove(&oldest);
            state.metrics.evictions += 1;
        }
        state.sequence += 1;
        let sequence = state.sequence;
        state.writes.insert(sequence, (now, key.clone()));
        state.accesses.insert(sequence, key.clone());
        state.entries.insert(
            key,
            Entry {
                rows,
                written: sequence,
                accessed: sequence,
            },
        );
    }

    pub fn metrics(&self) -> LookupCacheMetrics {
        let mut state = self.state.lock().unwrap();
        state.expire(Instant::now(), self.config.ttl);
        LookupCacheMetrics {
            size: state.entries.len(),
            ..state.metrics
        }
    }
}
