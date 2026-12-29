//! V1 and V2 descriptors have distinct types. A descriptor fixes both the
//! serialized value and the API that a backend must return for it.
use crate::TypeSerializer;
use rh_common_error::Result;
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

pub type StateFuture<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;
pub type StateItems<T> = Box<dyn StateIterator<T>>;

/// A backend can fetch further pages while running the callback. No blocking
/// iterator is exposed for the asynchronous result.
pub trait StateIterator<T>: Send {
    fn is_empty(&self) -> bool;
    fn on_next(
        self: Box<Self>,
        action: Box<dyn FnMut(T) -> StateFuture<()> + Send>,
    ) -> StateFuture<()>;
}

pub trait State: Send + Sync {
    fn clear(&self) -> Result<()>;
}
pub trait ValueState<T>: State {
    fn value(&self) -> Result<Option<T>>;
    fn update(&self, value: T) -> Result<()>;
}
pub trait ListState<T>: State {
    fn get(&self) -> Result<Vec<T>>;
    fn add(&self, value: T) -> Result<()>;
    fn update(&self, values: Vec<T>) -> Result<()>;
    fn add_all(&self, values: Vec<T>) -> Result<()>;
}
pub trait MapState<K, V>: State {
    fn get(&self, key: &K) -> Result<Option<V>>;
    fn put(&self, key: K, value: V) -> Result<()>;
    fn put_all(&self, entries: Vec<(K, V)>) -> Result<()>;
    fn remove(&self, key: &K) -> Result<()>;
    fn contains(&self, key: &K) -> Result<bool>;
    fn entries(&self) -> Result<Vec<(K, V)>>;
    fn keys(&self) -> Result<Vec<K>>;
    fn values(&self) -> Result<Vec<V>>;
    fn is_empty(&self) -> Result<bool>;
}
pub trait AppendingState<I, O>: State {
    fn get(&self) -> Result<Option<O>>;
    fn add(&self, value: I) -> Result<()>;
}

pub trait StateV2: State {
    fn async_clear(&self) -> StateFuture<()>;
}
pub trait ValueStateV2<T>: ValueState<T> + StateV2 {
    fn async_value(&self) -> StateFuture<Option<T>>;
    fn async_update(&self, value: T) -> StateFuture<()>;
}
pub trait ListStateV2<T>: ListState<T> + StateV2 {
    fn async_get(&self) -> StateFuture<StateItems<T>>;
    fn async_add(&self, value: T) -> StateFuture<()>;
    fn async_update(&self, values: Vec<T>) -> StateFuture<()>;
    fn async_add_all(&self, values: Vec<T>) -> StateFuture<()>;
}
pub trait MapStateV2<K, V>: MapState<K, V> + StateV2 {
    fn async_get(&self, key: K) -> StateFuture<Option<V>>;
    fn async_put(&self, key: K, value: V) -> StateFuture<()>;
    fn async_put_all(&self, entries: Vec<(K, V)>) -> StateFuture<()>;
    fn async_remove(&self, key: K) -> StateFuture<()>;
    fn async_contains(&self, key: K) -> StateFuture<bool>;
    fn async_entries(&self) -> StateFuture<StateItems<(K, V)>>;
    fn async_keys(&self) -> StateFuture<StateItems<K>>;
    fn async_values(&self) -> StateFuture<StateItems<V>>;
    fn async_is_empty(&self) -> StateFuture<bool>;
}
pub trait AppendingStateV2<I, O>: AppendingState<I, O> + StateV2 {
    fn async_get(&self) -> StateFuture<Option<O>>;
    fn async_add(&self, value: I) -> StateFuture<()>;
}

pub trait AggregateFunction<I, A, O>: Send + Sync {
    fn create_accumulator(&self) -> A;
    fn add(&self, value: I, accumulator: A) -> Result<A>;
    fn get_result(&self, accumulator: A) -> Result<O>;
    fn merge(&self, left: A, right: A) -> Result<A>;
}

pub type Serializer<T> = Arc<dyn TypeSerializer<T>>;
pub type ReduceFunction<T> = Arc<dyn Fn(T, T) -> Result<T> + Send + Sync>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateKind {
    Value,
    List,
    Map,
    Reducing,
    Aggregating,
}

pub trait StateDescriptor {
    type Version;
    type State: State + ?Sized;
    const KIND: StateKind;
    fn name(&self) -> &str;
    fn ttl(&self) -> Option<Duration>;
}

macro_rules! descriptor {
    ($name:ident<$($t:ident),+>, $kind:ident, $api:ty, $($field:ident: $ty:ty),+) => {
        pub struct $name<$($t),+> {
            pub name: String,
            pub ttl: Option<Duration>,
            $(pub $field: $ty),+
        }
        impl<$($t),+> $name<$($t),+> {
            pub fn new(name: impl Into<String>, $($field: $ty),+) -> Self {
                Self { name: name.into(), ttl: None, $($field),+ }
            }
        }
        impl<$($t: 'static),+> StateDescriptor for $name<$($t),+> {
            type Version = Version;
            type State = $api;
            const KIND: StateKind = StateKind::$kind;
            fn name(&self) -> &str { &self.name }
            fn ttl(&self) -> Option<Duration> { self.ttl }
        }
    };
}

macro_rules! descriptors {
    ($value:ident, $list:ident, $map:ident, $append:ident) => {
        pub enum Version {}
        descriptor!(ValueStateDescriptor<T>, Value, dyn $value<T>, serializer: Serializer<T>);
        descriptor!(ListStateDescriptor<T>, List, dyn $list<T>, element_serializer: Serializer<T>);
        descriptor!(MapStateDescriptor<K,V>, Map, dyn $map<K,V>, key_serializer: Serializer<K>, value_serializer: Serializer<V>);
        descriptor!(ReducingStateDescriptor<T>, Reducing, dyn $append<T,T>, serializer: Serializer<T>, reduce: ReduceFunction<T>);
        descriptor!(AggregatingStateDescriptor<I,A,O>, Aggregating, dyn $append<I,O>, serializer: Serializer<A>, aggregate: Arc<dyn AggregateFunction<I,A,O>>);
    };
}

pub mod v1 {
    use super::*;
    pub use super::{AppendingState, ListState, MapState, State, ValueState};
    descriptors!(ValueState, ListState, MapState, AppendingState);
}

pub mod v2 {
    use super::*;
    pub use super::{
        AppendingStateV2, ListStateV2, MapStateV2, StateFuture, StateIterator, StateV2,
        ValueStateV2,
    };
    descriptors!(ValueStateV2, ListStateV2, MapStateV2, AppendingStateV2);
}

pub use v1::{
    AggregatingStateDescriptor, ListStateDescriptor, MapStateDescriptor, ReducingStateDescriptor,
    ValueStateDescriptor,
};
