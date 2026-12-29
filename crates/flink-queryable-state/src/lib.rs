//! Rust-Flink `flink-queryable-state` crate (Apache Flink 2.0.0 aligned).
//!
//! Layout mirrors `org.apache.flink.queryablestate`.

pub mod client;
pub mod exceptions;
pub mod messages;
pub mod network;
pub mod server;

pub use client::proxy::{
    KvStateClientProxyImpl, KvStateLocation, KvStateLocationOracle, DEFAULT_JOB_ID,
};
pub use client::{QueryableStateClient, QueryableStateError};
pub use exceptions::{
    KvStateException, UnknownKeyOrNamespaceException, UnknownKvStateIdException,
    UnknownKvStateKeyGroupLocationException, UnknownLocationException,
};
pub use messages::{KvStateID, KvStateInternalRequest, KvStateRequest, KvStateResponse};
pub use network::BadRequestException;
pub use server::{KvStateError, KvStateKey, KvStateRegistry, KvStateServerImpl};
