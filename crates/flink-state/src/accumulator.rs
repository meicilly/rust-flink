use crate::storage::{deserialize, serialize};
use bytes::Bytes;
use flink_core::{AggregateFunction, ReduceFunction, Serializer};
use rh_common_error::Result;
use std::sync::Arc;

type Add<I> = dyn Fn(Option<&[u8]>, I) -> Result<Bytes> + Send + Sync;
type Project<O> = dyn Fn(&[u8]) -> Result<O> + Send + Sync;

/// Both state APIs store the serialized accumulator, never the projected output.
pub struct Accumulator<I, O> {
    pub add: Arc<Add<I>>,
    pub result: Arc<Project<O>>,
}

impl<T: 'static> Accumulator<T, T> {
    pub fn reducing(serializer: Serializer<T>, reduce: ReduceFunction<T>) -> Self {
        let reader = serializer.clone();
        Self {
            add: Arc::new(move |current, input| {
                let value = match current {
                    Some(bytes) => reduce(deserialize(&serializer, bytes)?, input)?,
                    None => input,
                };
                serialize(&serializer, &value)
            }),
            result: Arc::new(move |bytes| deserialize(&reader, bytes)),
        }
    }
}

impl<I: 'static, O: 'static> Accumulator<I, O> {
    pub fn aggregating<A: 'static>(
        serializer: Serializer<A>,
        aggregate: Arc<dyn AggregateFunction<I, A, O>>,
    ) -> Self {
        let reader = serializer.clone();
        let project = aggregate.clone();
        Self {
            add: Arc::new(move |current, input| {
                let accumulator = match current {
                    Some(bytes) => deserialize(&serializer, bytes)?,
                    None => aggregate.create_accumulator(),
                };
                serialize(&serializer, &aggregate.add(input, accumulator)?)
            }),
            result: Arc::new(move |bytes| project.get_result(deserialize(&reader, bytes)?)),
        }
    }
}
