//! `org.apache.flink.queryablestate.client.state`

pub mod immutable_aggregating_state;
pub mod immutable_list_state;
pub mod immutable_map_state;
pub mod immutable_reducing_state;
pub mod immutable_state;
pub mod immutable_value_state;
pub mod serialization;

// Preserve both client::state::queryable_state_client and the flat state exports.
pub use super::queryable_state_client;
pub use immutable_aggregating_state::ImmutableAggregatingState;
pub use immutable_list_state::ImmutableListState;
pub use immutable_map_state::ImmutableMapState;
pub use immutable_reducing_state::ImmutableReducingState;
pub use immutable_state::{ImmutableState, ImmutableStateFactory};
pub use immutable_value_state::ImmutableValueState;
pub use queryable_state_client::{QueryableStateClient, QueryableStateError};
pub use serialization::{KvStateSerializer, VoidNamespace, VoidNamespaceSerializer};

#[cfg(test)]
mod tests;
