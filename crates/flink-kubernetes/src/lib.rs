//! Native Kubernetes deployment and resource management for Apache Flink 2.0.0.
//!
//! The descriptor and driver share a namespace-aware [`KubernetesClient`].
//! The in-memory implementation assigns resource versions and UIDs just as the
//! API server would. HA operations take explicit millisecond timestamps so the
//! caller controls the election clock.

pub mod client;
pub mod config;
pub mod descriptor;
pub mod driver;
pub mod ha;
pub mod kubeclient;
pub mod manifest;
pub mod model;

pub use client::*;
pub use config::*;
pub use descriptor::*;
pub use driver::*;
pub use ha::*;
pub use kubeclient::*;
pub use manifest::*;
pub use model::*;

use rh_common_error::{ErrorCode, RhError};

fn config_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn state_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::State, message)
}

fn fenced(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Fencing, message)
}

#[cfg(test)]
mod tests;
