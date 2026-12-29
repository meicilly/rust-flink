//! Synchronous views share the current key but bind their own namespace.
use crate::database::Shared;
use flink_core::{AppendingState, ListState, MapState, Serializer, State, StateKind, ValueState};
use flink_state::{
    storage::{deserialize, serialize, Accumulator, StateData},
    Bytes,
};
use rh_common_error::Result;
use std::sync::Arc;

pub(crate) struct Cell {
    pub db: Shared,
    pub name: Arc<str>,
    pub namespace: Bytes,
    pub kind: StateKind,
}

impl Cell {
    fn read<T>(&self, action: impl FnOnce(&mut StateData) -> Result<T>) -> Result<T> {
        self.db.with(|db| db.read(self, action))
    }

    fn write(&self, action: impl FnOnce(&mut StateData) -> Result<()>) -> Result<()> {
        self.db.update(|db| db.write(self, action))
    }
}

pub(crate) struct Typed<S>(pub Cell, pub S);

impl<S: Send + Sync> State for Typed<S> {
    fn clear(&self) -> Result<()> {
        self.0.write(|cell| {
            cell.clear();
            Ok(())
        })
    }
}

impl<T> ValueState<T> for Typed<Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        self.0.read(|cell| {
            cell.scalar()?
                .as_ref()
                .map(|v| deserialize(&self.1, v))
                .transpose()
        })
    }

    fn update(&self, value: T) -> Result<()> {
        let value = serialize(&self.1, &value)?;
        self.0.write(|cell| {
            *cell.scalar()? = Some(value);
            Ok(())
        })
    }
}

impl<T> Typed<Serializer<T>> {
    fn encode(&self, values: &[T]) -> Result<Vec<Bytes>> {
        values.iter().map(|v| serialize(&self.1, v)).collect()
    }
}

impl<T> ListState<T> for Typed<Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        self.0.read(|cell| {
            cell.list()?
                .iter()
                .map(|v| deserialize(&self.1, v))
                .collect()
        })
    }

    fn add(&self, value: T) -> Result<()> {
        let value = serialize(&self.1, &value)?;
        self.0.write(|cell| {
            cell.list()?.push(value);
            Ok(())
        })
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        let values = self.encode(&values)?;
        self.0.write(|cell| {
            *cell.list()? = values;
            Ok(())
        })
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        let values = self.encode(&values)?;
        self.0.write(|cell| {
            cell.list()?.extend(values);
            Ok(())
        })
    }
}

pub(crate) struct MapCodec<K, V> {
    pub key: Serializer<K>,
    pub value: Serializer<V>,
}

impl<K, V> MapState<K, V> for Typed<MapCodec<K, V>> {
    fn get(&self, key: &K) -> Result<Option<V>> {
        let key = serialize(&self.1.key, key)?;
        self.0.read(|cell| {
            cell.map()?
                .get(&key)
                .map(|data| deserialize(&self.1.value, data))
                .transpose()
        })
    }

    fn put(&self, key: K, value: V) -> Result<()> {
        self.put_all(vec![(key, value)])
    }

    fn put_all(&self, entries: Vec<(K, V)>) -> Result<()> {
        let entries = entries
            .iter()
            .map(|(key, value)| {
                Ok((
                    serialize(&self.1.key, key)?,
                    serialize(&self.1.value, value)?,
                ))
            })
            .collect::<Result<Vec<_>>>()?;
        self.0.write(|cell| {
            cell.map()?.extend(entries);
            Ok(())
        })
    }

    fn remove(&self, key: &K) -> Result<()> {
        let key = serialize(&self.1.key, key)?;
        self.0.write(|cell| {
            cell.map()?.remove(&key);
            Ok(())
        })
    }

    fn contains(&self, key: &K) -> Result<bool> {
        let key = serialize(&self.1.key, key)?;
        self.0.read(|cell| Ok(cell.map()?.contains_key(&key)))
    }

    fn entries(&self) -> Result<Vec<(K, V)>> {
        self.0.read(|cell| {
            cell.map()?
                .iter()
                .map(|(key, value)| {
                    Ok((
                        deserialize(&self.1.key, key)?,
                        deserialize(&self.1.value, value)?,
                    ))
                })
                .collect()
        })
    }

    fn keys(&self) -> Result<Vec<K>> {
        self.0.read(|cell| {
            cell.map()?
                .keys()
                .map(|key| deserialize(&self.1.key, key))
                .collect()
        })
    }

    fn values(&self) -> Result<Vec<V>> {
        self.0.read(|cell| {
            cell.map()?
                .values()
                .map(|value| deserialize(&self.1.value, value))
                .collect()
        })
    }

    fn is_empty(&self) -> Result<bool> {
        self.0.read(|cell| Ok(cell.map()?.is_empty()))
    }
}

impl<I, O> AppendingState<I, O> for Typed<Accumulator<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.0.read(|cell| {
            cell.scalar()?
                .as_ref()
                .map(|v| (self.1.result)(v))
                .transpose()
        })
    }

    fn add(&self, value: I) -> Result<()> {
        self.0.write(|cell| {
            let current = cell.scalar()?;
            *current = Some((self.1.add)(current.as_deref(), value)?);
            Ok(())
        })
    }
}
