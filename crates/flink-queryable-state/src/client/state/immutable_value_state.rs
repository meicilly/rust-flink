use super::{ImmutableState, ImmutableStateFactory, KvStateSerializer};
use flink_core::{TypeSerializer, ValueStateDescriptor};
use rh_common_error::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableValueState<T>(T);

impl<T> ImmutableState for ImmutableValueState<T> {}

impl<T> ImmutableValueState<T> {
    pub fn from_bytes(content: &[u8], serializer: &dyn TypeSerializer<T>) -> Result<Self> {
        KvStateSerializer::deserialize_value(content, serializer).map(Self)
    }

    pub fn value(&self) -> &T {
        &self.0
    }
}

impl<T> ImmutableStateFactory for ValueStateDescriptor<T> {
    type State = ImmutableValueState<T>;

    fn create_state(&self, content: &[u8]) -> Result<Self::State> {
        ImmutableValueState::from_bytes(content, self.serializer.as_ref())
    }
}
