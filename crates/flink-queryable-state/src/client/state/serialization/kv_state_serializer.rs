//! The outer KvStateResponse already represents a present (non-null) byte
//! array. A missing state entry is reported as a failure on the wire.

use super::{VoidNamespace, VoidNamespaceSerializer};
use flink_core::TypeSerializer;
use rh_common_error::{ErrorCode, Result, RhError};
use std::collections::HashMap;
use std::hash::Hash;

const MAGIC_NUMBER: u8 = 42;

pub struct KvStateSerializer;

fn invalid(message: &str) -> RhError {
    RhError::new(ErrorCode::Serialization, message)
}

impl KvStateSerializer {
    /// The proxy and registry work with opaque bytes, without a key serializer.
    /// The first magic byte separates the key from the entire namespace suffix.
    pub(crate) fn split_serialized_key_and_namespace(input: &[u8]) -> Option<(&[u8], &[u8])> {
        let separator = input.iter().position(|&byte| byte == MAGIC_NUMBER)?;
        Some((&input[..separator], &input[separator + 1..]))
    }

    pub fn serialize_key_and_namespace<K, N>(
        key: &K,
        key_serializer: &dyn TypeSerializer<K>,
        namespace: &N,
        namespace_serializer: &dyn TypeSerializer<N>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        key_serializer.serialize(key, &mut out)?;
        out.push(MAGIC_NUMBER);
        namespace_serializer.serialize(namespace, &mut out)?;
        Ok(out)
    }

    pub fn serialize_key<K>(key: &K, serializer: &dyn TypeSerializer<K>) -> Result<Vec<u8>> {
        Self::serialize_key_and_namespace(
            key,
            serializer,
            &VoidNamespace,
            &VoidNamespaceSerializer::EMPTY,
        )
    }

    pub fn deserialize_key_and_namespace<K, N>(
        mut input: &[u8],
        key_serializer: &dyn TypeSerializer<K>,
        namespace_serializer: &dyn TypeSerializer<N>,
    ) -> Result<(K, N)> {
        let key = key_serializer.deserialize(&mut input)?;
        input = input
            .strip_prefix(&[MAGIC_NUMBER])
            .ok_or_else(|| invalid("missing or invalid key/namespace separator"))?;
        let namespace = namespace_serializer.deserialize(&mut input)?;
        if !input.is_empty() {
            return Err(invalid("unconsumed bytes in key and namespace"));
        }
        Ok((key, namespace))
    }

    pub fn serialize_value<T>(value: &T, serializer: &dyn TypeSerializer<T>) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        serializer.serialize(value, &mut out)?;
        Ok(out)
    }

    pub fn deserialize_value<T>(mut input: &[u8], serializer: &dyn TypeSerializer<T>) -> Result<T> {
        let value = serializer.deserialize(&mut input)?;
        if !input.is_empty() {
            return Err(invalid("unconsumed bytes in state value"));
        }
        Ok(value)
    }

    /// HeapListState and RocksDB place a comma between serialized elements.
    pub fn serialize_list<T>(values: &[T], serializer: &dyn TypeSerializer<T>) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        for (index, value) in values.iter().enumerate() {
            if index != 0 {
                out.push(b',');
            }
            serializer.serialize(value, &mut out)?;
        }
        Ok(out)
    }

    pub fn deserialize_list<T>(
        mut input: &[u8],
        serializer: &dyn TypeSerializer<T>,
    ) -> Result<Vec<T>> {
        let mut values = Vec::new();
        while !input.is_empty() {
            values.push(serializer.deserialize(&mut input)?);
            // Java consumes any one separator byte, even after the last item.
            // Element data itself may contain commas.
            if let Some((_, rest)) = input.split_first() {
                input = rest;
            }
        }
        Ok(values)
    }

    /// Entries are serialized in iteration order with no leading count.
    pub fn serialize_map<'a, K: 'a, V: 'a>(
        entries: impl IntoIterator<Item = (&'a K, &'a Option<V>)>,
        key_serializer: &dyn TypeSerializer<K>,
        value_serializer: &dyn TypeSerializer<V>,
    ) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        for (key, value) in entries {
            key_serializer.serialize(key, &mut out)?;
            out.push(u8::from(value.is_none()));
            if let Some(value) = value {
                value_serializer.serialize(value, &mut out)?;
            }
        }
        Ok(out)
    }

    pub fn deserialize_map<K: Eq + Hash, V>(
        mut input: &[u8],
        key_serializer: &dyn TypeSerializer<K>,
        value_serializer: &dyn TypeSerializer<V>,
    ) -> Result<HashMap<K, Option<V>>> {
        let mut values = HashMap::new();
        while !input.is_empty() {
            let key = key_serializer.deserialize(&mut input)?;
            let (&is_null, rest) = input
                .split_first()
                .ok_or_else(|| invalid("missing map null flag"))?;
            input = rest;
            let value = if is_null == 0 {
                Some(value_serializer.deserialize(&mut input)?)
            } else {
                None
            };
            values.insert(key, value);
        }
        Ok(values)
    }
}
