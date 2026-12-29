use bytes::Bytes;
use flink_core::{ListStateDescriptor, MapStateDescriptor, StateKind, ValueStateDescriptor};
use flink_state::storage::{serialize, StateData};
use rh_common_error::{ErrorCode, Result, RhError};
use std::sync::Arc;

/// One restored cell. Namespaces and values retain their original serializer
/// encoding, including the accumulator for reducing and aggregating state.
pub struct KeyedStateEntry {
    pub name: Arc<str>,
    pub namespace: Bytes,
    pub kind: StateKind,
    pub data: StateData,
}

/// All named states and namespaces for the current serialized key.
pub struct KeyedStateContext {
    pub key_group: i32,
    pub entries: Vec<KeyedStateEntry>,
}

impl KeyedStateContext {
    pub fn get(&self, name: &str, namespace: &[u8]) -> Option<&StateData> {
        self.entries
            .iter()
            .find(|entry| entry.name.as_ref() == name && entry.namespace == namespace)
            .map(|entry| &entry.data)
    }

    /// Edit an existing serialized cell in place. Empty cells are omitted on write.
    pub fn get_mut(&mut self, name: &str, namespace: &[u8]) -> Option<&mut StateData> {
        self.entries
            .iter_mut()
            .find(|entry| entry.name.as_ref() == name && entry.namespace == namespace)
            .map(|entry| &mut entry.data)
    }

    /// Remove one state in one serialized namespace, leaving other cells intact.
    pub fn clear_state(&mut self, name: &str, namespace: &[u8]) {
        self.entries
            .retain(|entry| entry.name.as_ref() != name || entry.namespace != namespace);
    }

    pub fn set_value<T>(
        &mut self,
        namespace: &[u8],
        descriptor: &ValueStateDescriptor<T>,
        value: T,
    ) -> Result<()> {
        let value = serialize(&descriptor.serializer, &value)?;
        self.set(
            namespace,
            &descriptor.name,
            StateKind::Value,
            StateData::Scalar(Some(value)),
        )
    }

    pub fn set_list<T>(
        &mut self,
        namespace: &[u8],
        descriptor: &ListStateDescriptor<T>,
        values: impl IntoIterator<Item = T>,
    ) -> Result<()> {
        let values = values
            .into_iter()
            .map(|item| serialize(&descriptor.element_serializer, &item))
            .collect::<Result<_>>()?;
        self.set(
            namespace,
            &descriptor.name,
            StateKind::List,
            StateData::List(values),
        )
    }

    pub fn set_map<K, V>(
        &mut self,
        namespace: &[u8],
        descriptor: &MapStateDescriptor<K, V>,
        entries: impl IntoIterator<Item = (K, V)>,
    ) -> Result<()> {
        let entries = entries
            .into_iter()
            .map(|(key, value)| {
                Ok((
                    serialize(&descriptor.key_serializer, &key)?,
                    serialize(&descriptor.value_serializer, &value)?,
                ))
            })
            .collect::<Result<_>>()?;
        self.set(
            namespace,
            &descriptor.name,
            StateKind::Map,
            StateData::Map(entries),
        )
    }

    fn set(
        &mut self,
        namespace: &[u8],
        name: &str,
        kind: StateKind,
        data: StateData,
    ) -> Result<()> {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.name.as_ref() == name && entry.namespace == namespace)
        {
            if entry.kind != kind {
                return Err(RhError::new(
                    ErrorCode::State,
                    "incompatible keyed state kind",
                ));
            }
            entry.data = data;
        } else {
            self.entries.push(KeyedStateEntry {
                name: name.into(),
                namespace: Bytes::copy_from_slice(namespace),
                kind,
                data,
            });
        }
        Ok(())
    }
}

/// Invoked once per key. Push zero or more results to `out`. Keys, namespaces
/// and cell contents can be decoded with [`flink_state::storage::deserialize`].
pub trait KeyedStateReaderFunction<Out> {
    fn read_key(
        &mut self,
        key: &[u8],
        context: &KeyedStateContext,
        out: &mut Vec<Out>,
    ) -> Result<()>;
}

impl<Out, F> KeyedStateReaderFunction<Out> for F
where
    F: FnMut(&[u8], &KeyedStateContext, &mut Vec<Out>) -> Result<()>,
{
    fn read_key(
        &mut self,
        key: &[u8],
        context: &KeyedStateContext,
        out: &mut Vec<Out>,
    ) -> Result<()> {
        self(key, context, out)
    }
}
