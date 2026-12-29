//! `org.apache.flink.queryablestate.client.proxy`
//!
//! Each lookup asks the current oracle for the server address and state ID.
//! The proxy forwards the full serialized key and namespace over TCP.

pub mod kv_state_client_proxy_handler;
pub mod kv_state_client_proxy_impl;

#[cfg(test)]
mod tests;

pub use kv_state_client_proxy_handler::KvStateClientProxyHandler;
pub use kv_state_client_proxy_impl::{
    KvStateClientProxyImpl, KvStateLocation, KvStateLocationOracle, DEFAULT_JOB_ID,
};
