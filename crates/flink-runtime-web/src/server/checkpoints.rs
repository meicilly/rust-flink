//! Checkpoint history and drill-downs use the same retained acknowledgements.
use super::{jobs, Response, NOT_FOUND, OK};
use crate::{
    CheckpointMetrics, CheckpointStatistics, CheckpointingStatistics, JobDetailsInfo,
    JobVertexInfo, WebMonitorBackend,
};
use flink_core::JobVertexID;
use flink_runtime_control::CheckpointSubtask;
use rh_common_error::Result;
use serde::Serialize;
use serde_json::{json, Value};
use std::collections::BTreeMap;

fn config(schedule: Option<(u64, u64)>) -> Value {
    let (interval, timeout) = schedule.unwrap_or((0, 10_000));
    json!({
        "mode": "exactly_once", "interval": interval, "timeout": timeout,
        "min_pause": 0, "max_concurrent": 1,
        "externalization": { "enabled": false, "delete_on_cancellation": false },
        "state_backend": "unknown", "checkpoint_storage": "unknown",
        "state_changelog_enabled": false, "changelog_storage": "none",
        "changelog_periodic_materialization_interval": 0,
        "unaligned_checkpoints": false, "tolerable_failed_checkpoints": 0,
        "aligned_checkpoint_timeout": 0, "checkpoints_after_tasks_finish": true
    })
}

fn stats(mut values: Vec<u64>) -> Value {
    if values.is_empty() {
        values.push(0);
    }
    values.sort_unstable();
    let n = values.len();
    let percentile = |permille: usize| values[(permille * n).div_ceil(1000) - 1];
    let avg = values.iter().map(|&v| u128::from(v)).sum::<u128>() / n as u128;
    json!({
        "min": values[0], "max": values[n - 1], "avg": avg as u64,
        "p50": percentile(500), "p90": percentile(900), "p95": percentile(950),
        "p99": percentile(990), "p999": percentile(999)
    })
}

fn summary(history: &[CheckpointStatistics]) -> Value {
    let summarize = |metric: fn(&CheckpointMetrics) -> u64| {
        stats(
            history
                .iter()
                .filter(|c| c.status == "COMPLETED")
                .map(|c| metric(&c.metrics))
                .collect(),
        )
    };
    json!({
        "checkpointed_size": summarize(|m| m.checkpointed_size),
        "state_size": summarize(|m| m.state_size),
        "end_to_end_duration": summarize(|m| m.end_to_end_duration),
        "alignment_buffered": summarize(|m| m.alignment_buffered),
        "processed_data": summarize(|m| m.processed_data),
        "persisted_data": summarize(|m| m.persisted_data)
    })
}

#[derive(Serialize)]
struct Task<'a> {
    id: u64,
    status: &'a str,
    trigger_timestamp: i64,
    latest_ack_timestamp: i64,
    #[serde(flatten)]
    metrics: CheckpointMetrics,
    num_subtasks: usize,
    num_acknowledged_subtasks: usize,
    #[serde(skip)]
    subtasks: &'a [CheckpointSubtask],
}

impl<'a> Task<'a> {
    fn new(checkpoint: &'a CheckpointStatistics, vertex: &JobVertexInfo) -> Result<Self> {
        let subtasks = checkpoint
            .subtasks
            .get(&vertex.id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let count = if subtasks.is_empty() {
            vertex.subtask_count()?
        } else {
            subtasks.len()
        };
        let latest_ack_timestamp = subtasks
            .iter()
            .map(|s| s.ack_timestamp)
            .max()
            .unwrap_or(checkpoint.latest_ack_timestamp);
        let state_size = subtasks.iter().map(|s| s.state_size).sum();
        Ok(Self {
            id: checkpoint.id,
            status: &checkpoint.status,
            trigger_timestamp: checkpoint.trigger_timestamp,
            latest_ack_timestamp,
            metrics: CheckpointMetrics {
                end_to_end_duration: latest_ack_timestamp
                    .saturating_sub(checkpoint.trigger_timestamp)
                    .max(0) as u64,
                state_size,
                checkpointed_size: state_size,
                ..Default::default()
            },
            subtasks,
            num_subtasks: count,
            num_acknowledged_subtasks: if checkpoint.status == "COMPLETED" {
                count
            } else {
                0
            },
        })
    }

    fn subtask(&self, index: usize) -> CheckpointSubtask {
        // Simulated in-memory snapshots complete as a single operation.
        self.subtasks
            .get(index)
            .copied()
            .unwrap_or(CheckpointSubtask {
                ack_timestamp: self.latest_ack_timestamp,
                state_size: 0,
            })
    }
}

#[derive(Serialize)]
struct Detail<'a> {
    #[serde(flatten)]
    checkpoint: &'a CheckpointStatistics,
    num_subtasks: usize,
    num_acknowledged_subtasks: usize,
    tasks: BTreeMap<JobVertexID, Task<'a>>,
}

impl<'a> Detail<'a> {
    fn new(checkpoint: &'a CheckpointStatistics, job: &JobDetailsInfo) -> Result<Self> {
        let mut tasks = BTreeMap::new();
        for vertex in &job.vertices {
            tasks.insert(vertex.id, Task::new(checkpoint, vertex)?);
        }
        Ok(Self {
            checkpoint,
            num_subtasks: tasks.values().map(|v| v.num_subtasks).sum(),
            num_acknowledged_subtasks: tasks.values().map(|v| v.num_acknowledged_subtasks).sum(),
            tasks,
        })
    }
}

fn overview(job: &JobDetailsInfo, snapshots: &CheckpointingStatistics) -> Result<Response> {
    let history = snapshots
        .history
        .iter()
        .map(|c| Detail::new(c, job))
        .collect::<Result<Vec<_>>>()?;
    let latest = |entry: &Option<CheckpointStatistics>| {
        entry
            .as_ref()
            .and_then(|c| history.iter().find(|detail| detail.checkpoint.id == c.id))
    };
    Ok(Response::json(
        OK,
        json!({
            "counts": snapshots.counts, "summary": summary(&snapshots.history),
            "latest": {
                "completed": latest(&snapshots.latest.completed),
                "savepoint": latest(&snapshots.latest.savepoint),
                "failed": latest(&snapshots.latest.failed), "restored": snapshots.latest.restored
            },
            "history": history
        }),
    ))
}

fn subtasks(checkpoint: &CheckpointStatistics, vertex: &JobVertexInfo) -> Result<Response> {
    let task = Task::new(checkpoint, vertex)?;
    let acknowledged = (0..task.num_acknowledged_subtasks).map(|index| task.subtask(index));
    let sizes = stats(acknowledged.clone().map(|s| s.state_size).collect());
    let durations = stats(
        acknowledged
            .map(|s| (s.ack_timestamp - task.trigger_timestamp) as u64)
            .collect(),
    );
    let zero = stats(vec![]);
    let mut detail = json!(task);
    detail["summary"] = json!({
        "checkpointed_size": sizes, "state_size": sizes, "end_to_end_duration": durations,
        "checkpoint_duration": { "sync": zero, "async": zero },
        "alignment": { "buffered": zero, "duration": zero }, "start_delay": zero
    });
    detail["subtasks"] = (0..task.num_subtasks)
        .map(|index| {
            if index >= task.num_acknowledged_subtasks {
                return json!({"index": index, "status": "pending_or_failed"});
            }
            let subtask = task.subtask(index);
            json!({
                "index": index, "status": "completed", "ack_timestamp": subtask.ack_timestamp,
                "trigger_timestamp": task.trigger_timestamp, "latest_ack_timestamp": subtask.ack_timestamp,
                "end_to_end_duration": subtask.ack_timestamp - task.trigger_timestamp,
                "checkpointed_size": subtask.state_size, "state_size": subtask.state_size,
                "checkpoint": { "sync": 0, "async": 0 },
                "alignment": { "buffer": 0, "processed": 0, "persisted": 0, "duration": 0 },
                "start_delay": 0, "unaligned_checkpoint": false, "aborted": false
            })
        })
        .collect();
    Ok(Response::json(OK, detail))
}

pub(super) async fn route(
    backend: &impl WebMonitorBackend,
    job: &JobDetailsInfo,
    path: &[&str],
) -> Result<Response> {
    if path == ["config"] {
        return Ok(Response::json(
            OK,
            config(backend.checkpoint_schedule(job.jid)),
        ));
    }
    let Some(snapshots) = backend.job_checkpoints(job.jid).await? else {
        return Ok(Response::error(NOT_FOUND, "Unknown job"));
    };
    let (cid, vertex) = match path {
        [] => return overview(job, &snapshots),
        ["details", cid] => (cid, None),
        ["details", cid, "subtasks", vid] => (cid, Some(vid)),
        _ => return Ok(Response::error(NOT_FOUND, "Unknown endpoint")),
    };
    let checkpoint = cid
        .parse::<u64>()
        .ok()
        .and_then(|id| snapshots.history.iter().find(|c| c.id == id));
    let Some(checkpoint) = checkpoint else {
        return Ok(Response::error(NOT_FOUND, "Unknown checkpoint"));
    };
    if let Some(vid) = vertex {
        let Some(v) = jobs::vertex(job, vid) else {
            return Ok(Response::error(NOT_FOUND, "Unknown vertex"));
        };
        return subtasks(checkpoint, v);
    }
    Ok(Response::json(OK, Detail::new(checkpoint, job)?))
}
