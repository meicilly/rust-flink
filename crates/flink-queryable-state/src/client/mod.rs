//! `org.apache.flink.queryablestate.client`

pub mod proxy;
pub mod queryable_state_client;
pub mod state;

pub use queryable_state_client::{QueryableStateClient, QueryableStateError};
