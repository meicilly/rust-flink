//! Two ordered indexes keep recency independent of key order. No stale queue
//! nodes accumulate on a frequently accessed key.

use bytes::Bytes;
use flink_state::storage::StateKey;
use std::collections::BTreeMap;

/// The derived order is also the canonical FKGS order within a snapshot.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct EntryKey {
    pub group: i32,
    pub state: StateKey,
}

impl EntryKey {
    pub fn size(&self, value_len: usize) -> u64 {
        4 + self.state.name.len() as u64
            + self.state.namespace.len() as u64
            + self.state.key.len() as u64
            + value_len as u64
    }
}

struct Resident {
    last_use: u64,
    value: Bytes,
}

#[derive(Default)]
pub(crate) struct Lru {
    clock: u64,
    entries: BTreeMap<EntryKey, Resident>,
    order: BTreeMap<u64, EntryKey>,
    bytes: u64,
}

impl Lru {
    pub fn bytes(&self) -> u64 {
        self.bytes
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn size_of(&self, key: &EntryKey) -> u64 {
        self.entries.get(key).map_or(0, |e| key.size(e.value.len()))
    }

    pub fn get(&mut self, key: &EntryKey) -> Option<Bytes> {
        let entry = self.entries.get_mut(key)?;
        self.order.remove(&entry.last_use);
        self.clock += 1;
        entry.last_use = self.clock;
        self.order.insert(self.clock, key.clone());
        Some(entry.value.clone())
    }

    pub fn insert(&mut self, key: EntryKey, value: Bytes) {
        self.remove(&key);
        self.clock += 1;
        self.bytes += key.size(value.len());
        self.order.insert(self.clock, key.clone());
        self.entries.insert(
            key,
            Resident {
                last_use: self.clock,
                value,
            },
        );
    }

    pub fn remove(&mut self, key: &EntryKey) {
        if let Some(entry) = self.entries.remove(key) {
            self.order.remove(&entry.last_use);
            self.bytes -= key.size(entry.value.len());
        }
    }

    /// Skip an entry being replaced until its replacement can be committed.
    pub fn oldest(&self, exclude: Option<&EntryKey>) -> Option<(&EntryKey, &Bytes)> {
        let key = self.order.values().find(|key| Some(*key) != exclude)?;
        Some((key, &self.entries[key].value))
    }

    pub fn iter(&self) -> impl Iterator<Item = (&EntryKey, &Bytes)> {
        self.entries.iter().map(|(k, e)| (k, &e.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(group: i32) -> EntryKey {
        EntryKey {
            group,
            state: StateKey {
                name: "v".into(),
                key: Bytes::from_static(b"key"),
                namespace: Bytes::new(),
            },
        }
    }

    #[test]
    fn hits_and_replacements_update_order_and_exact_size() {
        let mut hot = Lru::default();
        for i in [2, 1, 3] {
            hot.insert(key(i), Bytes::from_static(b"ab"));
        }
        assert_eq!(hot.bytes(), 30);
        for _ in 0..100 {
            hot.get(&key(2)).unwrap();
        }
        assert_eq!(hot.order.len(), 3);
        assert_eq!(hot.oldest(None).unwrap().0.group, 1);
        assert_eq!(hot.oldest(Some(&key(1))).unwrap().0.group, 3);
        hot.insert(key(1), Bytes::new());
        assert_eq!(hot.bytes(), 28);
        assert_eq!(hot.oldest(None).unwrap().0.group, 3);
        hot.remove(&key(2));
        assert_eq!(hot.bytes(), 18);
    }
}
