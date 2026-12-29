use super::{ImmutableState, ImmutableStateFactory, KvStateSerializer};
use flink_core::{ReducingStateDescriptor, TypeSerializer};
use rh_common_error::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableReducingState<T>(T);

impl<T> ImmutableState for ImmutableReducingState<T> {}

impl<T> ImmutableReducingState<T> {
    /// The backend has already applied the reduction.
    pub fn from_bytes(content: &[u8], serializer: &dyn TypeSerializer<T>) -> Result<Self> {
        KvStateSerializer::deserialize_value(content, serializer).map(Self)
    }

    pub fn get(&self) -> &T {
        &self.0
    }
}

impl<T> ImmutableStateFactory for ReducingStateDescriptor<T> {
    type State = ImmutableReducingState<T>;

    fn create_state(&self, content: &[u8]) -> Result<Self::State> {
        ImmutableReducingState::from_bytes(content, self.serializer.as_ref())
    }
}
