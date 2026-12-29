//! YARN session and application deployment and lifecycle operations.

pub mod native_binary_dist;
pub mod yarn_cluster_descriptor;

pub use native_binary_dist::*;
pub use yarn_cluster_descriptor::*;

/// Localization name used by the original application binary option.
pub(crate) const AM_BINARY: &str = "bin/jobmanager";
/// Localization name used by the original TaskManager binary option.
pub(crate) const TM_BINARY: &str = "bin/taskmanager";
