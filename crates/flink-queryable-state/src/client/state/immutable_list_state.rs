use super::{ImmutableState, ImmutableStateFactory, KvStateSerializer};
use flink_core::{ListStateDescriptor, TypeSerializer};
use rh_common_error::Result;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImmutableListState<T>(Vec<T>);

impl<T> ImmutableState for ImmutableListState<T> {}

impl<T> ImmutableListState<T> {
    pub fn from_bytes(content: &[u8], element_serializer: &dyn TypeSerializer<T>) -> Result<Self> {
        KvStateSerializer::deserialize_list(content, element_serializer).map(Self)
    }

    pub fn get(&self) -> &[T] {
        &self.0
    }
}

impl<T> ImmutableStateFactory for ListStateDescriptor<T> {
    type State = ImmutableListState<T>;

    fn create_state(&self, content: &[u8]) -> Result<Self::State> {
        ImmutableListState::from_bytes(content, self.element_serializer.as_ref())
    }
}
