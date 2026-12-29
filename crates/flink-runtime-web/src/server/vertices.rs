//! Vertex drill-downs share the same subtask numbering and placement.
use super::{jobs, metrics, query, Response, NOT_FOUND, OK};
use crate::{
    dto::now_ms,
    sampling::{BackPressureInfo, FlameGraphInfo},
    ExecutionState, FlameGraphType, JobDetailsInfo, JobVertexInfo, WebMonitorBackend,
};
use flink_core::JobVertexID;
use rh_common_error::Result;
use serde::Serialize;
use serde_json::{json, Value};

fn metrics() -> Value {
    let mut metrics = metrics::io_metrics();
    metrics["accumulated-backpressured-time"] = json!(0);
    metrics["accumulated-busy-time"] = json!(0);
    metrics["accumulated-idle-time"] = json!(0);
    metrics
}

fn durations(job: &JobDetailsInfo, vertex: &JobVertexInfo) -> Value {
    let mut times = json!({
        "CREATED": 0, "SCHEDULED": 0, "DEPLOYING": 0, "INITIALIZING": 0, "RUNNING": 0
    });
    let state = match vertex.status {
        ExecutionState::Created => "CREATED",
        ExecutionState::Scheduled => "SCHEDULED",
        ExecutionState::Deploying => "DEPLOYING",
        ExecutionState::Initializing => "INITIALIZING",
        _ => "RUNNING",
    };
    times[state] = json!(job.duration.max(0));
    times
}

// The monitor has a common start/end time for all attempts and no cumulative
// I/O or activity counters. All quantiles of each such value are identical.
fn aggregated(metrics: &Value, durations: &Value, count: usize) -> Value {
    let summarize = |values: &Value| {
        let mut result = json!({});
        for (key, value) in values.as_object().unwrap() {
            if let Some(v) = value.as_u64() {
                result[key] = json!({
                    "min": v, "max": v, "avg": v, "sum": v.saturating_mul(count as u64),
                    "median": v, "p25": v, "p75": v, "p95": v
                });
            }
        }
        result
    };
    json!({"metrics": summarize(metrics), "status-duration": summarize(durations)})
}

#[derive(Serialize)]
#[serde(rename_all = "kebab-case")]
struct Subtask<'a> {
    subtask: usize,
    attempt: usize,
    status: ExecutionState,
    endpoint: &'a str,
    taskmanager_id: &'a str,
    #[serde(rename = "start_time")]
    start_time: i64,
    end_time: i64,
    duration: i64,
    metrics: &'a Value,
    status_duration: &'a Value,
}

#[derive(Serialize)]
struct Vertex<'a> {
    id: JobVertexID,
    name: &'a str,
    parallelism: i64,
    now: i64,
    subtasks: Vec<Subtask<'a>>,
    aggregated: Value,
}

fn execution(
    job: &JobDetailsInfo,
    vertex: &JobVertexInfo,
    resource: &[&str],
    workers: &[(String, String)],
    count: usize,
) -> Response {
    // The current RPC exposes registered workers but no attempt-to-slot map.
    // Assign by subtask index consistently across all three views.
    let mut view = json!({"id": vertex.id, "name": vertex.name, "now": now_ms()});
    if resource == ["subtasktimes"] {
        let mut timestamps = jobs::timestamps(job);
        timestamps["SCHEDULED"] = json!(0);
        timestamps["DEPLOYING"] = json!(0);
        view["subtasks"] = (0..count)
            .map(|i| {
                json!({
                    "subtask": i, "host": workers[i % workers.len()].1, "duration": job.duration,
                    "timestamps": timestamps
                })
            })
            .collect();
        return Response::json(OK, view);
    }
    let metrics = metrics();
    let times = durations(job, vertex);
    if resource == ["taskmanagers"] {
        view["taskmanagers"] = workers.iter().take(count).enumerate().map(|(i, (id, endpoint))| {
            let assigned = (count - i).div_ceil(workers.len());
            json!({
                "taskmanager-id": id, "endpoint": endpoint, "status": vertex.status,
                "start-time": job.start_time, "end-time": job.end_time, "duration": job.duration,
                "metrics": metrics, "status-counts": jobs::status_counts([(vertex.status, assigned as i64)]),
                "aggregated": aggregated(&metrics, &times, assigned)
            })
        }).collect();
        return Response::json(OK, view);
    }
    let subtasks = (0..count)
        .map(|subtask| {
            let (id, endpoint) = &workers[subtask % workers.len()];
            Subtask {
                subtask,
                attempt: 0,
                status: vertex.status,
                endpoint,
                taskmanager_id: id,
                start_time: job.start_time,
                end_time: job.end_time,
                duration: job.duration,
                metrics: &metrics,
                status_duration: &times,
            }
        })
        .collect();
    Response::json(
        OK,
        Vertex {
            id: vertex.id,
            name: &vertex.name,
            parallelism: vertex.parallelism,
            now: now_ms(),
            subtasks,
            aggregated: aggregated(&metrics, &times, count),
        },
    )
}

pub(super) async fn route(
    backend: &impl WebMonitorBackend,
    job: &JobDetailsInfo,
    vertex: &JobVertexInfo,
    path: &[&str],
    query: &str,
) -> Result<Response> {
    let id = vertex.id;
    let count = vertex.subtask_count()?;
    Ok(match path {
        [] | ["subtasktimes" | "taskmanagers"] => {
            let mut workers = backend.taskmanager_locations().await?;
            if workers.is_empty() {
                workers.push(("unassigned".into(), "unassigned".into()));
            }
            execution(job, vertex, path, &workers, count)
        }
        ["accumulators"] => Response::json(OK, json!({ "id": id, "user-accumulators": [] })),
        ["subtasks", "accumulators"] => Response::json(
            OK,
            json!({
                "id": id, "parallelism": vertex.parallelism, "subtasks": []
            }),
        ),
        ["backpressure"] => {
            let sample = backend.backpressure_sample(job.jid, id).await?;
            Response::json(OK, BackPressureInfo::new(vertex, sample)?)
        }
        ["flamegraph"] => {
            let kind = FlameGraphType::parse(query::parameter(query, "type")?.as_deref())?;
            let index = query::limit(query, "subtaskindex")?;
            let sample = match index {
                Some(i) if i >= count => return Err(query::invalid("Invalid subtask index")),
                Some(i) => {
                    backend
                        .subtask_flamegraph_sample(job.jid, id, kind, i)
                        .await?
                }
                None => backend.flamegraph_sample(job.jid, id, kind).await?,
            };
            Response::json(OK, FlameGraphInfo::new(vertex, kind, index, sample))
        }
        ["metrics"] | ["subtasks", "metrics"] => {
            metrics::vertex(backend, job, vertex, query, path.len() == 2).await?
        }
        ["watermarks"] => metrics::watermarks(count),
        _ => Response::error(NOT_FOUND, "Unknown endpoint"),
    })
}
