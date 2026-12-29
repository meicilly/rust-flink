//! Descriptors use the actual state kind and a pass-through serializer.
//! Both the delegate and the log see the same serialized bytes. In particular,
//! replay never invokes application reducers or aggregate functions.
use crate::{invalid, lock, Journal};
use flink_core::{
    state::v1, AggregateFunction, AppendingState, JavaHashCode, KeyGroupRangeAssignment, ListState,
    MapState, Serializer, State, StateKind, TypeSerializer, ValueState,
};
use flink_dstl::{StateChange, StateChangeOperation as Op};
use flink_state::{
    storage::{
        deserialize, pack_entries, pack_list, serialize, unpack_entries, unpack_list, Accumulator,
    },
    Bytes, KeyedStateBackend,
};
use rh_common_error::Result;
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

struct Raw;

impl TypeSerializer<Bytes> for Raw {
    fn serialize(&self, value: &Bytes, out: &mut Vec<u8>) -> Result<()> {
        out.extend(value);
        Ok(())
    }

    fn deserialize(&self, input: &mut &[u8]) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(std::mem::take(input)))
    }
}

// Internal updates replace the accumulator, even when the delegate already
// contains a materialized value.
impl AggregateFunction<Bytes, Bytes, Bytes> for Raw {
    fn create_accumulator(&self) -> Bytes {
        Bytes::new()
    }

    fn add(&self, value: Bytes, _: Bytes) -> Result<Bytes> {
        Ok(value)
    }

    fn get_result(&self, accumulator: Bytes) -> Result<Bytes> {
        Ok(accumulator)
    }

    fn merge(&self, _: Bytes, right: Bytes) -> Result<Bytes> {
        Ok(right)
    }
}

fn raw() -> Serializer<Bytes> {
    Arc::new(Raw)
}

fn kind_tag(kind: StateKind) -> u8 {
    match kind {
        StateKind::Value => 0,
        StateKind::List => 1,
        StateKind::Map => 2,
        StateKind::Reducing => 3,
        StateKind::Aggregating => 4,
    }
}

fn read_kind(tag: &[u8]) -> Result<StateKind> {
    match tag {
        [0] => Ok(StateKind::Value),
        [1] => Ok(StateKind::List),
        [2] => Ok(StateKind::Map),
        [3] => Ok(StateKind::Reducing),
        [4] => Ok(StateKind::Aggregating),
        _ => Err(invalid("invalid changelog state kind")),
    }
}

enum Delegated {
    Value(Arc<dyn ValueState<Bytes>>),
    List(Arc<dyn ListState<Bytes>>),
    Map(Arc<dyn MapState<Bytes, Bytes>>),
    Accumulator(Arc<dyn AppendingState<Bytes, Bytes>>),
}

impl Delegated {
    fn open<K>(
        backend: &mut impl KeyedStateBackend<K>,
        kind: StateKind,
        name: &str,
        ns: Bytes,
        ttl: Option<Duration>,
    ) -> Result<Self> {
        Ok(match kind {
            StateKind::Value => {
                let mut d = v1::ValueStateDescriptor::new(name, raw());
                d.ttl = ttl;
                Self::Value(backend.get_value_state(ns, raw(), &d)?)
            }
            StateKind::List => {
                let mut d = v1::ListStateDescriptor::new(name, raw());
                d.ttl = ttl;
                Self::List(backend.get_list_state(ns, raw(), &d)?)
            }
            StateKind::Map => {
                let mut d = v1::MapStateDescriptor::new(name, raw(), raw());
                d.ttl = ttl;
                Self::Map(backend.get_map_state(ns, raw(), &d)?)
            }
            StateKind::Reducing => {
                let mut d =
                    v1::ReducingStateDescriptor::new(name, raw(), Arc::new(|_, new| Ok(new)));
                d.ttl = ttl;
                Self::Accumulator(backend.get_reducing_state(ns, raw(), &d)?)
            }
            StateKind::Aggregating => {
                let mut d = v1::AggregatingStateDescriptor::new(name, raw(), Arc::new(Raw));
                d.ttl = ttl;
                Self::Accumulator(backend.get_aggregating_state(ns, raw(), &d)?)
            }
        })
    }

    fn apply(&self, operation: Op, data: Bytes) -> Result<()> {
        match (self, operation) {
            (Self::Value(state), Op::Clear) => state.clear(),
            (Self::List(state), Op::Clear) => state.clear(),
            (Self::Map(state), Op::Clear) => state.clear(),
            (Self::Accumulator(state), Op::Clear) => state.clear(),
            (Self::Value(state), Op::Set) => state.update(data),
            (Self::List(state), Op::Set) => state.update(unpack_list(&data)?),
            (Self::List(state), Op::AddElement) => state.add(data),
            (Self::List(state), Op::Add) => state.add_all(unpack_list(&data)?),
            (Self::Map(state), Op::AddOrUpdateElement) => {
                let [key, value] = fields(&data)?;
                state.put(key, value)
            }
            (Self::Map(state), Op::Add) => state.put_all(unpack_entries(&data)?),
            (Self::Map(state), Op::RemoveElement) => state.remove(&data),
            (Self::Accumulator(state), Op::SetInternal) => state.add(data),
            _ => Err(invalid("operation incompatible with changelog state kind")),
        }
    }
}

fn fields<const N: usize>(data: &[u8]) -> Result<[Bytes; N]> {
    unpack_list(data)?
        .try_into()
        .map_err(|_| invalid("invalid changelog field count"))
}

pub(crate) fn replay<K: JavaHashCode>(
    backend: &mut impl KeyedStateBackend<K>,
    max_parallelism: i32,
    change: StateChange,
) -> Result<()> {
    let [kind, name, namespace, key, data] = fields(&change.payload)?;
    let key = deserialize(backend.key_serializer(), &key)?;
    if KeyGroupRangeAssignment::assign_to_key_group(&key, max_parallelism)? != change.key_group {
        return Err(invalid("changelog key-group mismatch"));
    }
    backend.set_current_key(key)?;
    let name = std::str::from_utf8(&name).map_err(|_| invalid("invalid changelog state name"))?;
    let state = Delegated::open(backend, read_kind(&kind)?, name, namespace, None)?;
    state.apply(change.operation, data)
}

pub(crate) struct Logged<C> {
    log: Arc<Mutex<Journal>>,
    state: Delegated,
    kind: Bytes,
    name: Bytes,
    namespace: Bytes,
    codec: C,
}

impl<C> Logged<C> {
    pub(crate) fn new<K, D: flink_core::StateDescriptor>(
        log: Arc<Mutex<Journal>>,
        backend: &mut impl KeyedStateBackend<K>,
        namespace: Bytes,
        descriptor: &D,
        codec: C,
    ) -> Result<Self> {
        let state = Delegated::open(
            backend,
            D::KIND,
            descriptor.name(),
            namespace.clone(),
            descriptor.ttl(),
        )?;
        Ok(Self {
            log,
            state,
            kind: Bytes::from(vec![kind_tag(D::KIND)]),
            name: Bytes::copy_from_slice(descriptor.name().as_bytes()),
            namespace,
            codec,
        })
    }

    fn read<T>(&self, action: impl FnOnce(&Delegated) -> Result<T>) -> Result<T> {
        let log = lock(&self.log)?;
        log.current_key()?;
        action(&self.state)
    }

    fn write(&self, op: Op, make_data: impl FnOnce() -> Result<Bytes>) -> Result<()> {
        let mut log = lock(&self.log)?;
        let (group, key) = log.current_key()?;
        let data = make_data()?;
        let payload = pack_list([&self.kind, &self.name, &self.namespace, key, &data].into_iter())?;
        let change = StateChange::new(*group, op, payload.to_vec());
        self.state.apply(op, data)?;
        log.append(change)
    }
}

impl<C: Send + Sync> State for Logged<C> {
    fn clear(&self) -> Result<()> {
        self.write(Op::Clear, || Ok(Bytes::new()))
    }
}

impl<T> ValueState<T> for Logged<Serializer<T>> {
    fn value(&self) -> Result<Option<T>> {
        self.read(|state| {
            let Delegated::Value(state) = state else {
                return Err(invalid("expected value state"));
            };
            state
                .value()?
                .map(|v| deserialize(&self.codec, &v))
                .transpose()
        })
    }

    fn update(&self, value: T) -> Result<()> {
        self.write(Op::Set, || serialize(&self.codec, &value))
    }
}

impl<T> Logged<Serializer<T>> {
    fn list_update(&self, op: Op, values: Vec<T>) -> Result<()> {
        self.write(op, || {
            let bytes = values
                .iter()
                .map(|v| serialize(&self.codec, v))
                .collect::<Result<Vec<_>>>()?;
            pack_list(bytes.iter())
        })
    }
}

impl<T> ListState<T> for Logged<Serializer<T>> {
    fn get(&self) -> Result<Vec<T>> {
        self.read(|state| {
            let Delegated::List(state) = state else {
                return Err(invalid("expected list state"));
            };
            state
                .get()?
                .iter()
                .map(|v| deserialize(&self.codec, v))
                .collect()
        })
    }

    fn add(&self, value: T) -> Result<()> {
        self.write(Op::AddElement, || serialize(&self.codec, &value))
    }

    fn update(&self, values: Vec<T>) -> Result<()> {
        self.list_update(Op::Set, values)
    }

    fn add_all(&self, values: Vec<T>) -> Result<()> {
        self.list_update(Op::Add, values)
    }
}

impl<K, V> Logged<(Serializer<K>, Serializer<V>)> {
    fn map<T>(&self, action: impl FnOnce(&dyn MapState<Bytes, Bytes>) -> Result<T>) -> Result<T> {
        self.read(|state| {
            let Delegated::Map(state) = state else {
                return Err(invalid("expected map state"));
            };
            action(state.as_ref())
        })
    }
}

impl<K, V> MapState<K, V> for Logged<(Serializer<K>, Serializer<V>)> {
    fn get(&self, key: &K) -> Result<Option<V>> {
        self.map(|s| {
            s.get(&serialize(&self.codec.0, key)?)?
                .map(|v| deserialize(&self.codec.1, &v))
                .transpose()
        })
    }

    fn put(&self, key: K, value: V) -> Result<()> {
        self.write(Op::AddOrUpdateElement, || {
            let pair = [
                serialize(&self.codec.0, &key)?,
                serialize(&self.codec.1, &value)?,
            ];
            pack_list(pair.iter())
        })
    }

    fn put_all(&self, entries: Vec<(K, V)>) -> Result<()> {
        self.write(Op::Add, || {
            let entries = entries
                .iter()
                .map(|(k, v)| Ok((serialize(&self.codec.0, k)?, serialize(&self.codec.1, v)?)))
                .collect::<Result<Vec<_>>>()?;
            pack_entries(entries.iter().map(|(k, v)| (k, v)))
        })
    }

    fn remove(&self, key: &K) -> Result<()> {
        self.write(Op::RemoveElement, || serialize(&self.codec.0, key))
    }

    fn contains(&self, key: &K) -> Result<bool> {
        self.map(|s| s.contains(&serialize(&self.codec.0, key)?))
    }

    fn entries(&self) -> Result<Vec<(K, V)>> {
        self.map(|s| {
            s.entries()?
                .iter()
                .map(|(k, v)| {
                    Ok((
                        deserialize(&self.codec.0, k)?,
                        deserialize(&self.codec.1, v)?,
                    ))
                })
                .collect()
        })
    }

    fn keys(&self) -> Result<Vec<K>> {
        self.map(|s| {
            s.keys()?
                .iter()
                .map(|k| deserialize(&self.codec.0, k))
                .collect()
        })
    }

    fn values(&self) -> Result<Vec<V>> {
        self.map(|s| {
            s.values()?
                .iter()
                .map(|v| deserialize(&self.codec.1, v))
                .collect()
        })
    }

    fn is_empty(&self) -> Result<bool> {
        self.map(|s| s.is_empty())
    }
}

impl<I, O> Logged<Accumulator<I, O>> {
    fn accumulator(&self) -> Result<Option<Bytes>> {
        let Delegated::Accumulator(state) = &self.state else {
            return Err(invalid("expected accumulator state"));
        };
        state.get()
    }
}

impl<I, O> AppendingState<I, O> for Logged<Accumulator<I, O>> {
    fn get(&self) -> Result<Option<O>> {
        self.read(|_| {
            self.accumulator()?
                .map(|bytes| (self.codec.result)(&bytes))
                .transpose()
        })
    }

    fn add(&self, value: I) -> Result<()> {
        self.write(Op::SetInternal, || {
            (self.codec.add)(self.accumulator()?.as_deref(), value)
        })
    }
}
