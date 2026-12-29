//! Deterministic row keys and bounded prediction storage.

use crate::{CacheConfig, CachePolicy, FieldValue, RowData};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
    time::Instant,
};

/// Cache activity since runner creation. A disabled cache reports all zeros.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct CacheStats {
    /// Input rows satisfied by a previously stored prediction.
    pub hits: u64,
    /// Uncached input rows, including duplicates coalesced within the request.
    pub misses: u64,
    /// Live entries removed to make space.
    pub evictions: u64,
    /// Entries removed after their TTL elapsed.
    pub expirations: u64,
    /// Number of live entries at observation time.
    pub entries: usize,
}

impl CacheStats {
    /// Fraction of lookups served from cache, or zero before the first lookup.
    pub fn hit_rate(&self) -> f64 {
        self.hits as f64 / (self.hits + self.misses).max(1) as f64
    }
}

type Key = Arc<[u8]>;

// Preserve every bit a rule can observe, including row kind, NaN payloads
// and signed zero. Length prefixes keep adjacent variable-length fields distinct.
fn key(row: &RowData) -> Key {
    use FieldValue as V;
    let mut bytes = vec![row.kind as u8];
    for value in &row.fields {
        let (tag, payload): (u8, &[u8]) = match value {
            V::Null => (0, &[]),
            V::Boolean(v) => (1, &[u8::from(*v)]),
            V::TinyInt(v) => (2, &v.to_be_bytes()),
            V::SmallInt(v) => (3, &v.to_be_bytes()),
            V::Int(v) => (4, &v.to_be_bytes()),
            V::BigInt(v) => (5, &v.to_be_bytes()),
            V::Float(v) => (6, &v.to_be_bytes()),
            V::Double(v) => (7, &v.to_be_bytes()),
            V::VarChar(v) => (8, v.as_bytes()),
            V::VarBinary(v) => (9, v),
            V::Timestamp(v) => (10, &v.to_be_bytes()),
        };
        bytes.push(tag);
        if matches!(value, V::VarChar(_) | V::VarBinary(_)) {
            bytes.extend((payload.len() as u64).to_be_bytes());
        }
        bytes.extend(payload);
    }
    bytes.into()
}

struct Entry {
    output: RowData,
    written: u64,
    order: u64,
}

enum Slot {
    Hit(RowData),
    Pending(usize),
}

/// A request's cache snapshot. Only distinct misses go to the provider.
pub(crate) struct Lookup {
    pub inputs: Vec<RowData>,
    keys: Vec<Key>,
    slots: Vec<Slot>,
}

pub(crate) struct Cache {
    config: CacheConfig,
    stats: CacheStats,
    entries: HashMap<Key, Entry>,
    // Sequence numbers break ties even if the entire batch has the same timestamp.
    sequence: u64,
    order: BTreeMap<u64, Key>,
    // A separate insertion order lets an expired MRU entry leave before a live LRU.
    writes: BTreeMap<u64, (Instant, Key)>,
}

impl Cache {
    pub fn new(config: CacheConfig) -> Self {
        Self {
            config,
            stats: CacheStats::default(),
            entries: HashMap::new(),
            sequence: 0,
            order: BTreeMap::new(),
            writes: BTreeMap::new(),
        }
    }

    pub fn stats(&mut self, now: Instant) -> CacheStats {
        self.expire(now);
        CacheStats {
            entries: self.entries.len(),
            ..self.stats
        }
    }

    fn remove(&mut self, key: &Key) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.order);
            self.writes.remove(&entry.written);
        }
    }

    fn expire(&mut self, now: Instant) {
        let Some(ttl) = self.config.ttl else { return };
        while let Some((_, (written, key))) = self.writes.first_key_value() {
            if now.saturating_duration_since(*written) < ttl {
                break;
            }
            self.remove(&key.clone());
            self.stats.expirations += 1;
        }
    }

    pub fn lookup(&mut self, rows: &[RowData], now: Instant) -> Lookup {
        self.expire(now);
        let mut inputs = Vec::new();
        let mut keys = Vec::new();
        let mut slots = Vec::with_capacity(rows.len());
        let mut pending = HashMap::new();
        for row in rows {
            let key = key(row);
            if let Some(entry) = self.entries.get_mut(&key) {
                self.stats.hits += 1;
                if self.config.policy == CachePolicy::Lru {
                    self.order.remove(&entry.order);
                    self.sequence += 1;
                    entry.order = self.sequence;
                    self.order.insert(entry.order, key);
                }
                slots.push(Slot::Hit(entry.output.clone()));
            } else {
                self.stats.misses += 1;
                let index = pending.entry(key.clone()).or_insert_with(|| {
                    keys.push(key);
                    inputs.push(row.clone());
                    inputs.len() - 1
                });
                slots.push(Slot::Pending(*index));
            }
        }
        Lookup {
            inputs,
            keys,
            slots,
        }
    }

    // Called only after every chunk has passed cardinality and schema checks.
    pub fn fill(&mut self, lookup: Lookup, outputs: Vec<RowData>, now: Instant) -> Vec<RowData> {
        let rows = lookup
            .slots
            .into_iter()
            .map(|slot| match slot {
                Slot::Hit(row) => row,
                Slot::Pending(index) => outputs[index].clone(),
            })
            .collect();
        self.expire(now);
        for (key, output) in lookup.keys.into_iter().zip(outputs) {
            // Another request may have filled this key while the provider ran.
            self.remove(&key);
            if self.entries.len() == self.config.capacity {
                let (_, oldest) = self.order.first_key_value().expect("positive capacity");
                self.remove(&oldest.clone());
                self.stats.evictions += 1;
            }
            self.sequence += 1;
            let order = self.sequence;
            self.order.insert(order, key.clone());
            if self.config.ttl.is_some() {
                self.writes.insert(order, (now, key.clone()));
            }
            self.entries.insert(
                key,
                Entry {
                    output,
                    written: order,
                    order,
                },
            );
        }
        rows
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{FieldValue as V, RowKind};
    use std::time::Duration;

    fn row(value: i32) -> RowData {
        RowData::insert(vec![V::Int(value)])
    }

    #[test]
    fn keys_distinguish_tags_boundaries_kinds_and_float_bits() {
        let encoded = |v| key(&RowData::insert(vec![v]));
        assert_eq!(encoded(V::Double(f64::NAN)), encoded(V::Double(f64::NAN)));
        assert_ne!(
            encoded(V::Double(f64::NAN)),
            encoded(V::Double(f64::INFINITY))
        );
        assert_ne!(encoded(V::Float(-0.0)), encoded(V::Float(0.0)));
        assert_ne!(encoded(V::BigInt(3)), encoded(V::Timestamp(3)));
        assert_ne!(encoded(V::VarBinary(vec![])), encoded(V::Null));
        assert_ne!(encoded(V::Boolean(true)), encoded(V::TinyInt(1)));
        assert_ne!(
            key(&row(1)),
            key(&RowData::with_kind(RowKind::Delete, row(1).fields))
        );
        let pair = |a: &str, b: &[u8]| {
            key(&RowData::insert(vec![
                V::VarChar(a.into()),
                V::VarBinary(b.into()),
            ]))
        };
        assert_ne!(pair("a", b"\0bc"), pair("a\0", b"bc"));
        assert_eq!(pair("ab", b"c"), pair("ab", b"c"));
    }

    #[test]
    fn hits_do_not_refresh_ttl_and_expiration_precedes_lru_eviction() {
        let start = Instant::now();
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut cache = Cache::new(CacheConfig {
            ttl: Some(Duration::from_secs(10)),
            ..CacheConfig::new(2)
        });
        assert_eq!(cache.stats(start).hit_rate(), 0.0);
        for (value, time) in [(1, 0), (2, 3)] {
            let lookup = cache.lookup(&[row(value)], at(time));
            cache.fill(lookup, vec![row(value)], at(time));
        }
        assert!(cache.lookup(&[row(1)], at(9)).inputs.is_empty());
        let lookup = cache.lookup(&[row(3)], at(9));
        cache.fill(lookup, vec![row(3)], at(10));
        let stats = cache.stats(at(10));
        assert_eq!(
            (stats.entries, stats.evictions, stats.expirations),
            (2, 0, 1)
        );
        let lookup = cache.lookup(&[row(1), row(2), row(3)], at(10));
        assert_eq!(lookup.inputs, [row(1)]);
        assert_eq!(cache.stats(at(13)).entries, 1);
        assert_eq!(cache.stats(at(20)).entries, 0);
        assert_eq!(cache.stats(at(20)).expirations, 3);
    }

    #[test]
    fn overlapping_fills_replace_the_old_expiration_and_eviction_index() {
        let now = Instant::now();
        let mut cache = Cache::new(CacheConfig {
            ttl: Some(Duration::from_secs(2)),
            ..CacheConfig::new(1)
        });
        let first = cache.lookup(&[row(1)], now);
        let second = cache.lookup(&[row(1)], now);
        cache.fill(first, vec![row(10)], now);
        cache.fill(second, vec![row(11)], now + Duration::from_secs(1));
        let later = now + Duration::from_secs(2);
        let hit = cache.lookup(&[row(1)], later);
        assert!(hit.inputs.is_empty());
        assert_eq!(cache.fill(hit, vec![], later), [row(11)]);
        let lookup = cache.lookup(&[row(2)], later);
        cache.fill(lookup, vec![row(20)], later);
        assert_eq!(cache.stats(later).evictions, 1);
        assert_eq!(cache.stats(later + Duration::from_secs(1)).entries, 1);
    }
}
