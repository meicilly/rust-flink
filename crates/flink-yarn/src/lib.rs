//! Flink YARN deployment, resource localization and TaskManager allocation.
//!
//! [`YarnClusterDescriptor`] submits an application through [`YarnClient`].
//! Inside the AM, [`YarnResourceManagerDriver`] uses the distinct AM/RM and
//! NodeManager protocols. Its caller drives heartbeats, so tests do not need a
//! wall clock, Hadoop daemons or background tasks. [`MockYarnClient`] and its
//! [`MockAMRMClient`] share one scheduler and application registry.
//!
//! The built-in filesystems support local and `mem://` paths. Register other
//! schemes in the same [`flink_filesystems::FileSystemRegistry`] used to deploy.
//!
//! # Driving a session in memory
//!
//! ```
//! use flink_filesystems::FileSystemRegistry;
//! use flink_yarn::{MockYarnClient, YarnClusterDescriptor, YarnConfigOptions,
//!     YarnResourceManagerDriver};
//! use std::sync::Arc;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> rh_common_error::Result<()> {
//! let rm = Arc::new(MockYarnClient::new());
//! let options = YarnConfigOptions {
//!     staging_directory: Some("mem://demo/home".into()),
//!     ..Default::default()
//! };
//! let cluster = YarnClusterDescriptor::new(
//!     options.clone(), rm.clone(), Arc::new(FileSystemRegistry::new()))?;
//! let session = cluster.deploy_session_cluster().await?;
//! let submission = rm.submission_context(session.application_id)?;
//! let mut driver = YarnResourceManagerDriver::new(
//!     Arc::new(rm.amrm_client()), options.clone(), &submission)?;
//! driver.initialize("http://manager:8081").await?;
//! driver.request_resource(options.task_manager).await?;
//! driver.heartbeat().await?;
//! assert_eq!(driver.active_containers().len(), 1);
//! session.kill().await?;
//! # Ok(())
//! # }
//! ```
#![deny(missing_docs)]

pub mod client;
pub mod cluster;
pub mod config;
pub mod context;
pub mod driver;
pub mod ipc;
pub mod mock;
pub mod security;
pub mod staging;
pub mod types;

pub use client::*;
pub use cluster::*;
pub use config::*;
pub use context::*;
pub use driver::*;
pub use ipc::{sasl::*, sasl_proto::*, HrpcAuth, HrpcClient, HrpcClientConfig, HrpcConfig};
pub use mock::*;
pub use security::*;
pub use staging::*;
pub use types::*;

use rh_common_error::{ErrorCode, RhError};

// Select the workspace provider without changing the embedding process's default.
fn crypto_provider() -> std::sync::Arc<rustls::crypto::CryptoProvider> {
    #[allow(
        deprecated,
        reason = "ring is the only provider enabled by this workspace"
    )]
    std::sync::Arc::new(rustls::crypto::ring::default_provider())
}

fn config_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::Config, message)
}

fn state_error(message: impl Into<String>) -> RhError {
    RhError::new(ErrorCode::State, message)
}

fn nonempty(key: &str, value: &str) -> rh_common_error::Result<()> {
    if value.trim().is_empty() || value.contains(char::is_control) {
        return Err(config_error(format!("invalid or empty {key}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests;
