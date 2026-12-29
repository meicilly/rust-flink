//! Flink REST v1 monitoring, job control and a disk-backed dashboard with an embedded fallback.
mod backend;
mod dto;
mod graph;
pub mod http;
mod sampling;
mod server;
mod static_assets;

pub use backend::{DistributedBackend, InMemoryBackend, WebMonitorBackend};
pub use dto::*;
pub use flink_core::JobID;
pub use flink_runtime_control::{
    CheckpointInfo, ClusterOverview, ExecutionState, JobStatus, JobSummary, StopMode,
};
pub use graph::JobSubmissionOptions;
pub use sampling::{
    BackPressureSample, FlameGraphNode, FlameGraphSample, FlameGraphType, SubtaskSample,
};
pub use server::WebMonitorServer;
pub use static_assets::WebUiConfig;

#[cfg(test)]
mod tests;
