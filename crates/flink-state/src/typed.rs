use crate::storage::{deserialize, serialize, Accumulator, StateData};
use flink_core::{AppendingState, ListState, MapState, Serializer, State, ValueState};
use rh_common_error::Result;

/// Keyed and operator states differ only in how they locate a serialized cell.
pub(crate) trait Access: Send + Sync {
    fn with<R>(&self, action: impl FnOnce(&mut StateData) -> Result<R>) -> Result<R>;
}

pub(crate) struct Typed<C, S>(pub C, pub S);

impl<C: Access, S: Send + Sync> State for Typed<C, S> {
    fn clear(&self) -> Result<()> {
        self.0.with(|data| {
            data.clear();
            Ok(())
        })
    }
}

impl<C: Access, T> ValueState<T> for Typed<C, Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        self.0.with(|data| {
            data.scalar()?
                .as_ref()
                .map(|v| deserialize(&self.1, v))
                .transpose()
        })
    }

    fn update(&self, value: T) -> Result<()> {
        let bytes = serialize(&self.1, &value)?;
        self.0.with(|data| {
            *data.scalar()? = Some(bytes);
            Ok(())
        })
    }
}

impl<C: Access, T> ListState<T> for Typed<C, Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        self.0.with(|data| {
            data.list()?
                .iter()
                .map(|v| deserialize(&self.1, v))
                .collect()
        })
    }

    fn add(&self, value: T) -> Result<()> {
        let bytes = serialize(&self.1, &value)?;
        self.0.with(|data| {
            data.list()?.push(bytes);
            Ok(())
        })
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        let items = values
            .iter()
            .map(|v| serialize(&self.1, v))
            .collect::<Result<_>>()?;
        self.0.with(|data| {
            *data.list()? = items;
            Ok(())
        })
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        let items = values
            .iter()
            .map(|v| serialize(&self.1, v))
            .collect::<Result<Vec<_>>>()?;
        self.0.with(|data| {
            data.list()?.extend(items);
            Ok(())
        })
    }
}

pub(crate) struct MapSerializers<K, V> {
    pub key: Serializer<K>,
    pub value: Serializer<V>,
}

impl<C: Access, K, V> MapState<K, V> for Typed<C, MapSerializers<K, V>> {
    fn get(&self, key: &K) -> Result<Option<V>> {
        let key = serialize(&self.1.key, key)?;
        self.0.with(|data| {
            data.map()?
                .get(&key)
                .map(|v| deserialize(&self.1.value, v))
                .transpose()
        })
    }

    fn put(&self, key: K, value: V) -> Result<()> {
        let key = serialize(&self.1.key, &key)?;
        let value = serialize(&self.1.value, &value)?;
        self.0.with(|data| {
            data.map()?.insert(key, value);
            Ok(())
        })
    }

    fn put_all(&self, entries: Vec<(K, V)>) -> Result<()> {
        let entries = entries
            .iter()
            .map(|(k, v)| Ok((serialize(&self.1.key, k)?, serialize(&self.1.value, v)?)))
            .collect::<Result<Vec<_>>>()?;
        self.0.with(|data| {
            data.map()?.extend(entries);
            Ok(())
        })
    }

    fn remove(&self, key: &K) -> Result<()> {
        let key = serialize(&self.1.key, key)?;
        self.0.with(|data| {
            data.map()?.remove(&key);
            Ok(())
        })
    }

    fn contains(&self, key: &K) -> Result<bool> {
        let key = serialize(&self.1.key, key)?;
        self.0.with(|data| Ok(data.map()?.contains_key(&key)))
    }

    fn entries(&self) -> Result<Vec<(K, V)>> {
        self.0.with(|data| {
            data.map()?
                .iter()
                .map(|(k, v)| Ok((deserialize(&self.1.key, k)?, deserialize(&self.1.value, v)?)))
                .collect()
        })
    }

    fn keys(&self) -> Result<Vec<K>> {
        self.0.with(|data| {
            data.map()?
                .keys()
                .map(|k| deserialize(&self.1.key, k))
                .collect()
        })
    }

    fn values(&self) -> Result<Vec<V>> {
        self.0.with(|data| {
            data.map()?
                .values()
                .map(|v| deserialize(&self.1.value, v))
                .collect()
        })
    }

    fn is_empty(&self) -> Result<bool> {
        self.0.with(|data| Ok(data.map()?.is_empty()))
    }
}

impl<C: Access, I, O> AppendingState<I, O> for Typed<C, Accumulator<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.0.with(|data| {
            data.scalar()?
                .as_ref()
                .map(|v| (self.1.result)(v))
                .transpose()
        })
    }

    fn add(&self, value: I) -> Result<()> {
        self.0.with(|data| {
            let current = data.scalar()?;
            *current = Some((self.1.add)(current.as_deref(), value)?);
            Ok(())
        })
    }
}
