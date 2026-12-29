use super::{ImmutableState, ImmutableStateFactory, KvStateSerializer};
use flink_core::{MapStateDescriptor, TypeSerializer};
use rh_common_error::Result;
use std::collections::HashMap;
use std::hash::Hash;

#[derive(Debug, Clone)]
pub struct ImmutableMapState<K, V>(HashMap<K, Option<V>>);

impl<K, V> ImmutableState for ImmutableMapState<K, V> {}

impl<K: Eq + Hash, V> ImmutableMapState<K, V> {
    pub fn from_bytes(
        content: &[u8],
        key_serializer: &dyn TypeSerializer<K>,
        value_serializer: &dyn TypeSerializer<V>,
    ) -> Result<Self> {
        KvStateSerializer::deserialize_map(content, key_serializer, value_serializer).map(Self)
    }

    /// As in MapState, use contains to distinguish a null entry from a missing key.
    pub fn get(&self, key: &K) -> Option<&V> {
        self.0.get(key)?.as_ref()
    }

    pub fn contains(&self, key: &K) -> bool {
        self.0.contains_key(key)
    }

    pub fn entries(&self) -> impl Iterator<Item = (&K, Option<&V>)> {
        self.0.iter().map(|(key, value)| (key, value.as_ref()))
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.0.keys()
    }

    pub fn values(&self) -> impl Iterator<Item = Option<&V>> {
        self.0.values().map(Option::as_ref)
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<K: Eq + Hash, V> ImmutableStateFactory for MapStateDescriptor<K, V> {
    type State = ImmutableMapState<K, V>;

    fn create_state(&self, content: &[u8]) -> Result<Self::State> {
        ImmutableMapState::from_bytes(
            content,
            self.key_serializer.as_ref(),
            self.value_serializer.as_ref(),
        )
    }
}
