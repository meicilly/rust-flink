//! Scalar cells contain the serializer output. Collection cells use the
//! standard flink-state list and entry framing, including sorted map keys.

use crate::{
    heap::{Heap, Shared},
    lru::EntryKey,
};
use bytes::Bytes;
use flink_core::{AppendingState, ListState, MapState, Serializer, State, ValueState};
use flink_state::storage::{
    deserialize, pack_entries, pack_list, serialize, unpack_entries, unpack_list, Accumulator,
    StateKey,
};
use rh_common_error::{ErrorCode, Result, RhError};
use std::{collections::BTreeMap, sync::Arc};

pub(crate) struct Cell {
    pub shared: Arc<Shared>,
    pub name: Arc<str>,
    pub namespace: Bytes,
}

impl Cell {
    fn key(&self, heap: &Heap) -> Result<EntryKey> {
        let (group, key) = heap
            .current
            .as_ref()
            .ok_or_else(|| RhError::new(ErrorCode::State, "no current key"))?;
        Ok(EntryKey {
            group: *group,
            state: StateKey {
                name: self.name.clone(),
                namespace: self.namespace.clone(),
                key: key.clone(),
            },
        })
    }

    fn read(&self) -> Result<Option<Bytes>> {
        self.shared.with(|heap| heap.read(self.key(heap)?))
    }

    fn replace(&self, value: Option<Bytes>) -> Result<()> {
        self.shared
            .with(|heap| Self::commit(heap, self.key(heap)?, value))
    }

    fn change(&self, update: impl FnOnce(Option<Bytes>) -> Result<Option<Bytes>>) -> Result<()> {
        self.shared.with(|heap| {
            let key = self.key(heap)?;
            let next = update(heap.lookup(&key)?)?;
            Self::commit(heap, key, next)
        })
    }

    fn commit(heap: &mut Heap, key: EntryKey, value: Option<Bytes>) -> Result<()> {
        if let Some(value) = value {
            heap.put(key, value)
        } else {
            heap.clear(&key);
            Ok(())
        }
    }
}

pub(crate) struct Typed<S>(pub Cell, pub S);

impl<S: Send + Sync> State for Typed<S> {
    fn clear(&self) -> Result<()> {
        self.0.replace(None)
    }
}

impl<T> ValueState<T> for Typed<Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        self.0.read()?.map(|v| deserialize(&self.1, &v)).transpose()
    }

    fn update(&self, value: T) -> Result<()> {
        self.0.replace(Some(serialize(&self.1, &value)?))
    }
}

fn list(data: Option<Bytes>) -> Result<Vec<Bytes>> {
    Ok(data
        .as_deref()
        .map(unpack_list)
        .transpose()?
        .unwrap_or_default())
}

impl<T> Typed<Serializer<T>> {
    fn encode(&self, values: &[T]) -> Result<Vec<Bytes>> {
        values.iter().map(|v| serialize(&self.1, v)).collect()
    }
}

impl<T> ListState<T> for Typed<Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        list(self.0.read()?)?
            .iter()
            .map(|v| deserialize(&self.1, v))
            .collect()
    }

    fn add(&self, value: T) -> Result<()> {
        self.add_all(vec![value])
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        if values.is_empty() {
            return self.clear();
        }
        self.0
            .replace(Some(pack_list(self.encode(&values)?.iter())?))
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        let items = self.encode(&values)?;
        self.0.change(|old| {
            let mut values = list(old)?;
            values.extend(items);
            (!values.is_empty())
                .then(|| pack_list(values.iter()))
                .transpose()
        })
    }
}

pub(crate) struct MapCodec<K, V> {
    pub key: Serializer<K>,
    pub value: Serializer<V>,
}

fn map(data: Option<Bytes>) -> Result<BTreeMap<Bytes, Bytes>> {
    Ok(data
        .as_deref()
        .map(unpack_entries)
        .transpose()?
        .unwrap_or_default()
        .into_iter()
        .collect())
}

impl<K, V> Typed<MapCodec<K, V>> {
    fn change_map(&self, update: impl FnOnce(&mut BTreeMap<Bytes, Bytes>)) -> Result<()> {
        self.0.change(|old| {
            let mut entries = map(old)?;
            update(&mut entries);
            (!entries.is_empty())
                .then(|| pack_entries(entries.iter()))
                .transpose()
        })
    }
}

impl<K, V> MapState<K, V> for Typed<MapCodec<K, V>> {
    fn get(&self, key: &K) -> Result<Option<V>> {
        let key = serialize(&self.1.key, key)?;
        map(self.0.read()?)?
            .get(&key)
            .map(|v| deserialize(&self.1.value, v))
            .transpose()
    }

    fn put(&self, key: K, value: V) -> Result<()> {
        self.put_all(vec![(key, value)])
    }

    fn put_all(&self, entries: Vec<(K, V)>) -> Result<()> {
        let encoded = entries
            .iter()
            .map(|(k, v)| Ok((serialize(&self.1.key, k)?, serialize(&self.1.value, v)?)))
            .collect::<Result<Vec<_>>>()?;
        self.change_map(|entries| entries.extend(encoded))
    }

    fn remove(&self, key: &K) -> Result<()> {
        let key = serialize(&self.1.key, key)?;
        self.change_map(|entries| {
            entries.remove(&key);
        })
    }

    fn contains(&self, key: &K) -> Result<bool> {
        let key = serialize(&self.1.key, key)?;
        Ok(map(self.0.read()?)?.contains_key(&key))
    }

    fn entries(&self) -> Result<Vec<(K, V)>> {
        map(self.0.read()?)?
            .iter()
            .map(|(k, v)| Ok((deserialize(&self.1.key, k)?, deserialize(&self.1.value, v)?)))
            .collect()
    }

    fn keys(&self) -> Result<Vec<K>> {
        map(self.0.read()?)?
            .keys()
            .map(|k| deserialize(&self.1.key, k))
            .collect()
    }

    fn values(&self) -> Result<Vec<V>> {
        map(self.0.read()?)?
            .values()
            .map(|v| deserialize(&self.1.value, v))
            .collect()
    }

    fn is_empty(&self) -> Result<bool> {
        Ok(self.0.read()?.is_none())
    }
}

impl<I, O> AppendingState<I, O> for Typed<Accumulator<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.0.read()?.map(|v| (self.1.result)(&v)).transpose()
    }

    fn add(&self, value: I) -> Result<()> {
        self.0
            .change(|old| (self.1.add)(old.as_deref(), value).map(Some))
    }
}
