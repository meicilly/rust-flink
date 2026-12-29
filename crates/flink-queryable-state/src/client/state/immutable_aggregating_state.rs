use super::{ImmutableState, ImmutableStateFactory, KvStateSerializer};
use flink_core::{AggregatingStateDescriptor, TypeSerializer};
use rh_common_error::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableAggregatingState<T>(T);

impl<T> ImmutableState for ImmutableAggregatingState<T> {}

impl<T> ImmutableAggregatingState<T> {
    /// The wire value is the accumulator. Only the final result is exposed.
    pub fn from_bytes<A>(
        content: &[u8],
        accumulator_serializer: &dyn TypeSerializer<A>,
        get_result: impl FnOnce(A) -> Result<T>,
    ) -> Result<Self> {
        let accumulator = KvStateSerializer::deserialize_value(content, accumulator_serializer)?;
        get_result(accumulator).map(Self)
    }

    pub fn get(&self) -> &T {
        &self.0
    }
}

impl<I, A, O> ImmutableStateFactory for AggregatingStateDescriptor<I, A, O> {
    type State = ImmutableAggregatingState<O>;

    fn create_state(&self, content: &[u8]) -> Result<Self::State> {
        ImmutableAggregatingState::from_bytes(content, self.serializer.as_ref(), |acc| {
            self.aggregate.get_result(acc)
        })
    }
}
