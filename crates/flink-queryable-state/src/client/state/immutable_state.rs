use rh_common_error::Result;

/// Read-only state snapshots expose only shared references. The mutating
/// operations of Flink's backend state traits are absent from these views.
pub trait ImmutableState {}

/// The state descriptor selects the serializer(s) and the concrete result type.
pub trait ImmutableStateFactory {
    type State: ImmutableState;

    fn create_state(&self, content: &[u8]) -> Result<Self::State>;
}
