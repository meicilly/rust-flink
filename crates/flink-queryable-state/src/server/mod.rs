//! `org.apache.flink.queryablestate.server`
//!
//! A task updates its [`KvStateRegistry`] using the ID returned at registration.
//! [`KvStateServerImpl::start`] binds the TCP listener for internal queries.
//! Stopping the server closes its connections. The registry belongs to the task
//! and retains its state until the task unregisters it.

pub mod kv_state_registry;
pub mod kv_state_server_handler;
pub mod kv_state_server_impl;

#[cfg(test)]
mod tests;

pub use crate::messages::KvStateID;
pub use kv_state_registry::{KvStateKey, KvStateRegistry};
pub use kv_state_server_handler::{KvStateReadRequest, KvStateReadResponse, KvStateServerHandler};
pub use kv_state_server_impl::KvStateServerImpl;

use flink_core::JobID;
use std::{fmt, net::SocketAddr};

/// Registration, lookup and listener errors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvStateError {
    DuplicateRegistration(JobID, String),
    UnknownRegistration(JobID, String),
    UnknownKvStateId(KvStateID),
    UnknownKeyOrNamespace,
    UnknownMapKey,
    StateTypeMismatch,
    AlreadyStarted(SocketAddr),
    NoAvailablePort,
    BindFailed(SocketAddr, std::io::ErrorKind),
    UnknownLocation(JobID, String),
    UnknownServer(SocketAddr),
}

impl fmt::Display for KvStateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::DuplicateRegistration(job, name) => {
                write!(f, "state {name:?} already registered for job {job}")
            }
            Self::UnknownRegistration(job, name) => {
                write!(f, "unknown state {name:?} for job {job}")
            }
            Self::UnknownKvStateId(id) => write!(f, "unknown state ID {id}"),
            Self::UnknownKeyOrNamespace => f.write_str("unknown state key or namespace"),
            Self::UnknownMapKey => f.write_str("unknown map key"),
            Self::StateTypeMismatch => {
                f.write_str("operation incompatible with registered state type")
            }
            Self::AlreadyStarted(addr) => write!(f, "state server already started at {addr}"),
            Self::NoAvailablePort => f.write_str("no available port in the configured range"),
            Self::BindFailed(addr, reason) => write!(f, "failed to bind {addr}: {reason}"),
            Self::UnknownLocation(job, name) => {
                write!(f, "unknown location for state {name:?} of job {job}")
            }
            Self::UnknownServer(addr) => write!(f, "state server unavailable at {addr}"),
        }
    }
}

impl std::error::Error for KvStateError {}
