//! Typed Flink REST client and command-line interface.
pub mod cli;
pub mod deployment;
pub use cli::job_graph::JobGraphPackage;
pub use deployment::*;
mod rest;

pub use flink_runtime_web::{
    CheckpointingStatistics, ClusterOverview, JobDetailsInfo, JobStatus, JobSummary,
    SavepointResponse,
};
pub use rest::{JobSubmissionResponse, RestClusterClient};
pub use rh_common_error::RhError as FlinkError;

#[cfg(test)]
mod tests;
