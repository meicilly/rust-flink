use super::{CheckpointInfo, ExecutionState, JobID, JobStatus, JobSummary};
use flink_core::JobVertexID;
use flink_runtime_control::{CheckpointSubtask, JobGraph, SnapshotKind};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    time::{SystemTime, UNIX_EPOCH},
};

pub(crate) fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

#[derive(Debug, Serialize, Deserialize)]
pub struct JobList {
    #[serde(deserialize_with = "read_jobs")]
    pub jobs: Vec<JobSummary>,
}

// Apache Flink v1 lists only IDs and statuses. The Rust JM also sends
// names and snapshot pointers, which we preserve when present.
fn read_jobs<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Vec<JobSummary>, D::Error> {
    #[derive(Deserialize)]
    #[serde(rename_all = "kebab-case")]
    struct Entry {
        id: JobID,
        status: JobStatus,
        #[serde(default)]
        name: String,
        latest_checkpoint: Option<CheckpointInfo>,
        latest_savepoint: Option<CheckpointInfo>,
    }
    Ok(Vec::<Entry>::deserialize(deserializer)?
        .into_iter()
        .map(|job| JobSummary {
            job_id: job.id,
            status: job.status,
            name: job.name,
            latest_checkpoint: job.latest_checkpoint,
            latest_savepoint: job.latest_savepoint,
        })
        .collect())
}

/// Times are epoch milliseconds. A missing timestamp or duration is -1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct JobDetailsInfo {
    pub jid: JobID,
    pub name: String,
    pub state: JobStatus,
    pub start_time: i64,
    pub end_time: i64,
    pub duration: i64,
    pub vertices: Vec<JobVertexInfo>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobVertexInfo {
    pub id: JobVertexID,
    pub name: String,
    pub status: ExecutionState,
    pub parallelism: i64,
}

impl JobDetailsInfo {
    /// Without graph metadata the distributed counter has one vertex with the job's ID.
    pub(crate) fn for_job(
        job: JobSummary,
        parallelism: i64,
        start_time: i64,
        end_time: i64,
        graph: Option<&JobGraph>,
    ) -> Self {
        let until = if job.status.is_terminal() {
            end_time
        } else {
            now_ms()
        };
        let duration = if start_time < 0 || until < 0 {
            -1
        } else {
            (until - start_time).max(0)
        };
        let status = match job.status {
            JobStatus::Initializing => ExecutionState::Initializing,
            JobStatus::Created | JobStatus::Restarting => ExecutionState::Created,
            JobStatus::Running => ExecutionState::Running,
            JobStatus::Reconciling => ExecutionState::Reconciling,
            JobStatus::Cancelling => ExecutionState::Canceling,
            JobStatus::Suspended | JobStatus::Canceled => ExecutionState::Canceled,
            JobStatus::Failing | JobStatus::Failed => ExecutionState::Failed,
            JobStatus::Finished => ExecutionState::Finished,
        };
        let vertices = match graph {
            Some(graph) => graph
                .vertices
                .iter()
                .map(|v| JobVertexInfo {
                    id: v.id,
                    name: v.name.clone(),
                    status,
                    parallelism: v.parallelism.into(),
                })
                .collect(),
            None => vec![JobVertexInfo {
                id: JobVertexID::from_bytes(*job.job_id.as_bytes()),
                name: job.name.clone(),
                status,
                parallelism,
            }],
        };
        Self {
            jid: job.job_id,
            name: job.name,
            state: job.status,
            start_time,
            end_time,
            duration,
            vertices,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointingStatistics {
    pub counts: CheckpointCounts,
    pub latest: LatestCheckpoints,
    /// Newest checkpoint first. Savepoints share the checkpoint ID sequence.
    pub history: Vec<CheckpointStatistics>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointCounts {
    pub total: u64,
    pub completed: u64,
    pub in_progress: u64,
    pub failed: u64,
    pub restored: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LatestCheckpoints {
    pub completed: Option<CheckpointStatistics>,
    pub savepoint: Option<CheckpointStatistics>,
    pub failed: Option<CheckpointStatistics>,
    pub restored: Option<RestoredCheckpoint>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoredCheckpoint {
    pub id: i64,
    pub restore_timestamp: i64,
    pub is_savepoint: bool,
    pub external_path: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CheckpointMetrics {
    pub state_size: u64,
    pub checkpointed_size: u64,
    pub end_to_end_duration: u64,
    pub alignment_buffered: u64,
    pub processed_data: u64,
    pub persisted_data: u64,
}

fn unknown_timestamp() -> i64 {
    -1
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckpointStatistics {
    pub id: u64,
    pub status: String,
    pub is_savepoint: bool,
    pub external_path: Option<String>,
    #[serde(default)]
    pub checkpoint_type: String,
    #[serde(rename = "savepointFormat")]
    pub savepoint_format: Option<String>,
    #[serde(default = "unknown_timestamp")]
    pub trigger_timestamp: i64,
    #[serde(default = "unknown_timestamp")]
    pub latest_ack_timestamp: i64,
    #[serde(default)]
    pub discarded: bool,
    #[serde(flatten)]
    pub metrics: CheckpointMetrics,
    /// Only the subtask endpoint emits individual acknowledgements.
    #[serde(skip)]
    pub(crate) subtasks: BTreeMap<JobVertexID, Vec<CheckpointSubtask>>,
}

impl CheckpointStatistics {
    pub(crate) fn completed(
        info: &CheckpointInfo,
        kind: SnapshotKind,
        trigger_timestamp: i64,
        latest_ack_timestamp: i64,
    ) -> Self {
        let latest_ack_timestamp = latest_ack_timestamp.max(trigger_timestamp);
        Self {
            id: info.checkpoint_id,
            status: "COMPLETED".into(),
            is_savepoint: kind != SnapshotKind::Checkpoint,
            external_path: Some(info.external_pointer.clone()),
            checkpoint_type: match kind {
                SnapshotKind::Checkpoint => "CHECKPOINT",
                SnapshotKind::Savepoint => "SAVEPOINT",
                SnapshotKind::SyncSavepoint => "SYNC_SAVEPOINT",
            }
            .into(),
            savepoint_format: None,
            trigger_timestamp,
            latest_ack_timestamp,
            discarded: false,
            metrics: CheckpointMetrics {
                end_to_end_duration: (latest_ack_timestamp - trigger_timestamp) as u64,
                ..Default::default()
            },
            subtasks: BTreeMap::new(),
        }
    }
}

impl CheckpointingStatistics {
    pub(crate) fn from_completed(
        mut history: Vec<CheckpointStatistics>,
        restored: Option<RestoredCheckpoint>,
    ) -> Self {
        history.sort_unstable_by_key(|entry| std::cmp::Reverse(entry.id));
        let completed = history.len() as u64;
        Self {
            counts: CheckpointCounts {
                total: completed,
                completed,
                restored: u64::from(restored.is_some()),
                ..Default::default()
            },
            latest: LatestCheckpoints {
                completed: history.iter().find(|c| !c.is_savepoint).cloned(),
                savepoint: history.iter().find(|c| c.is_savepoint).cloned(),
                failed: None,
                restored,
            },
            history,
        }
    }
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct SavepointRequest {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target_directory: Option<String>,
    pub cancel_job: bool,
    pub drain: bool,
}

/// The Rust control plane replies after durable publication (as in M3).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct SavepointResponse {
    pub request_id: JobID,
    pub checkpoint_id: u64,
    pub location: String,
    pub status: String,
}

impl From<CheckpointInfo> for SavepointResponse {
    fn from(saved: CheckpointInfo) -> Self {
        Self {
            request_id: JobID::new(),
            checkpoint_id: saved.checkpoint_id,
            location: saved.external_pointer,
            status: "COMPLETED".into(),
        }
    }
}

/// Flink's cancellation endpoint acknowledges the request with a JSON object.
#[derive(Debug, Serialize, Deserialize)]
pub struct EmptyResponse {}
