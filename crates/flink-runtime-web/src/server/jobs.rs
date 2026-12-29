//! Project the control-plane snapshots onto the dashboard's job contracts.
//! The compact JobList and the public backend DTOs are also used by the CLI.
use super::{
    checkpoints, managers, metrics, query, savepoint_options, vertices, Monitor, Response,
    BAD_REQUEST, NOT_FOUND, OK,
};
use crate::{
    dto::now_ms, graph::JobPlan, EmptyResponse, ExecutionState, JobDetailsInfo, JobID, JobStatus,
    JobVertexInfo, SavepointResponse, WebMonitorBackend,
};
use flink_core::{JobVertexID, KeyGroupRangeAssignment};
use flink_runtime_control::{JobGraph, StreamingReport};
use rh_common_error::Result;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::{BTreeMap, HashMap};
use tokio::sync::Mutex;

const EXECUTION_STATES: [&str; 10] = [
    "CREATED",
    "SCHEDULED",
    "DEPLOYING",
    "RUNNING",
    "FINISHED",
    "CANCELING",
    "CANCELED",
    "FAILED",
    "RECONCILING",
    "INITIALIZING",
];

pub(super) fn status_counts(states: impl IntoIterator<Item = (ExecutionState, i64)>) -> Value {
    let mut counts = json!({"PENDING": 0});
    for key in EXECUTION_STATES {
        counts[key] = json!(0);
    }
    for (state, count) in states {
        let key = format!("{state:?}").to_ascii_uppercase();
        counts[&key] = json!(counts[&key].as_i64().unwrap() + count);
    }
    counts
}

pub(super) fn timestamps(job: &JobDetailsInfo) -> Value {
    // Unobserved transitions have timestamp 0 in Flink's execution graph.
    let mut times = json!({
        "INITIALIZING": 0, "CREATED": job.start_time, "RUNNING": 0, "FAILING": 0,
        "FAILED": 0, "CANCELLING": 0, "CANCELED": 0, "FINISHED": 0, "RESTARTING": 0,
        "SUSPENDED": 0, "SUSPENDING": 0, "RECONCILING": 0
    });
    if matches!(
        job.state,
        JobStatus::Running | JobStatus::Finished | JobStatus::Canceled
    ) {
        times["RUNNING"] = json!(job.start_time);
    }
    let state = format!("{:?}", job.state).to_ascii_uppercase();
    times[state] = json!(if job.state.is_terminal() {
        job.end_time
    } else {
        job.start_time
    });
    times
}

fn overview_item(job: &JobDetailsInfo) -> Value {
    let counts = status_counts(
        job.vertices
            .iter()
            .map(|v| (v.status, v.parallelism.max(1))),
    );
    let mut tasks =
        json!({"total": job.vertices.iter().map(|v| v.parallelism.max(1)).sum::<i64>()});
    // JobService uppercases these keys in place, then deletes the originals.
    for key in EXECUTION_STATES {
        tasks[key.to_ascii_lowercase()] = counts[key].clone();
    }
    json!({
        "jid": job.jid, "name": job.name, "state": job.state, "start-time": job.start_time,
        "end-time": job.end_time, "duration": job.duration, "pending-operators": 0,
        "last-modification": job.end_time.max(job.start_time), "tasks": tasks
    })
}

pub(super) async fn overview(backend: &impl WebMonitorBackend) -> Result<Response> {
    let mut jobs = Vec::new();
    for summary in backend.list_jobs().await? {
        // A job can disappear between the listing and the metadata read.
        if let Some(job) = backend.job_details(summary.job_id).await? {
            jobs.push(overview_item(&job));
        }
    }
    Ok(Response::json(OK, json!({ "jobs": jobs })))
}

fn max_parallelisms(graph: Option<&JobGraph>) -> HashMap<JobVertexID, i64> {
    graph
        .into_iter()
        .flat_map(|graph| &graph.vertices)
        .filter_map(|v| Some((v.id, i64::from(v.max_parallelism?))))
        .collect()
}

fn details(
    job: &JobDetailsInfo,
    graph: Option<&JobGraph>,
    stream: Option<StreamingReport>,
) -> Result<Response> {
    let plan = JobPlan::for_job(job, graph)?;
    let limits = max_parallelisms(graph);
    let vertices: Vec<_> = job
        .vertices
        .iter()
        .map(|v| {
            json!({
                "id": v.id, "name": v.name, "parallelism": v.parallelism, "status": v.status,
                "maxParallelism": limits.get(&v.id).copied().unwrap_or(-1),
                "start-time": job.start_time, "end-time": job.end_time, "duration": job.duration,
                "tasks": status_counts([(v.status, v.parallelism.max(1))]),
                "metrics": metrics::io_metrics(),
            })
        })
        .collect();
    // The top-level counts are counts of vertices, the nested counts are of subtasks.
    let mut body = json!({
        "jid": job.jid, "name": job.name, "state": job.state,
        "isStoppable": job.state == JobStatus::Running, "job-type": "STREAMING",
        "start-time": job.start_time, "end-time": job.end_time, "duration": job.duration,
        "maxParallelism": limits.values().max().copied().unwrap_or(-1),
        "now": now_ms(), "timestamps": timestamps(job), "pending-operators": 0,
        "vertices": vertices, "status-counts": status_counts(job.vertices.iter().map(|v| (v.status, 1))),
        "plan": plan.plan,
    });
    if let Some(stream) = stream {
        body["streaming"] = json!(stream);
    }
    Ok(Response::json(OK, body))
}

fn config(job: &JobDetailsInfo) -> Value {
    json!({
        "jid": job.jid, "name": job.name,
        "execution-config": {
            "execution-mode": "PIPELINED", "restart-strategy": "Cluster level default restart strategy",
            "job-parallelism": job.vertices.iter().map(|v| v.parallelism).max().unwrap_or(-1),
            "object-reuse-mode": false, "user-config": {}
        }
    })
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Parallelism {
    lower_bound: i64,
    upper_bound: i64,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct VertexRequirements {
    parallelism: Parallelism,
}

type ResourceRequirements = BTreeMap<JobVertexID, VertexRequirements>;

// Desired bounds are monitor-local. Neither backend supports live rescaling.
#[derive(Default)]
pub(super) struct Requirements(Mutex<HashMap<JobID, ResourceRequirements>>);

impl Requirements {
    async fn get(&self, job: &JobDetailsInfo) -> Response {
        if let Some(saved) = self.0.lock().await.get(&job.jid) {
            return Response::json(OK, saved);
        }
        let defaults: ResourceRequirements = job
            .vertices
            .iter()
            .map(|v| {
                (
                    v.id,
                    VertexRequirements {
                        parallelism: Parallelism {
                            lower_bound: 1,
                            upper_bound: v.parallelism.max(1),
                        },
                    },
                )
            })
            .collect();
        Response::json(OK, defaults)
    }

    async fn put(
        &self,
        job: &JobDetailsInfo,
        graph: Option<&JobGraph>,
        body: &[u8],
    ) -> Result<Response> {
        let mut requested: ResourceRequirements = serde_json::from_slice(body)
            .map_err(|e| query::invalid(format!("Invalid resource requirements: {e}")))?;
        let limits = max_parallelisms(graph);
        let incomplete = || query::invalid("Expected resource requirements for every job vertex");
        if requested.len() != job.vertices.len() {
            return Err(incomplete());
        }
        for v in &job.vertices {
            let bounds = &mut requested.get_mut(&v.id).ok_or_else(incomplete)?.parallelism;
            let max = limits.get(&v.id).copied().unwrap_or(i64::from(
                KeyGroupRangeAssignment::UPPER_BOUND_MAX_PARALLELISM,
            ));
            if bounds.lower_bound == -1 {
                bounds.lower_bound = 1;
            }
            if bounds.upper_bound == -1 {
                bounds.upper_bound = max;
            }
            if bounds.lower_bound < 1
                || bounds.upper_bound < bounds.lower_bound
                || bounds.upper_bound > max
            {
                return Err(query::invalid(format!(
                    "Invalid parallelism bounds for vertex {}",
                    v.id
                )));
            }
        }
        self.0.lock().await.insert(job.jid, requested);
        Ok(Response::json(OK, EmptyResponse {}))
    }
}

pub(super) fn vertex<'a>(job: &'a JobDetailsInfo, id: &str) -> Option<&'a JobVertexInfo> {
    let id = id.parse::<JobVertexID>().ok()?;
    job.vertices.iter().find(|v| v.id == id)
}

enum JobResource<'a> {
    Details,
    Plan,
    Config,
    JobManagerConfig,
    JobManagerEnvironment,
    JobManagerLogUrl,
    TaskManagerLogUrl(&'a str),
    Exceptions,
    Metrics,
    ResourceRequirements,
    Checkpoints(&'a [&'a str]),
    Vertex(&'a str, &'a [&'a str]),
}

pub(super) async fn route(
    monitor: &Monitor<impl WebMonitorBackend>,
    method: &str,
    id: &str,
    resource: &[&str],
    query: &str,
    body: &[u8],
) -> Result<Response> {
    let backend = &monitor.backend;
    let Ok(id) = id.parse::<JobID>() else {
        if method == "POST" && resource == ["savepoints"] {
            return Ok(Response::error(BAD_REQUEST, "Invalid job ID"));
        }
        return Ok(Response::error(NOT_FOUND, "Unknown job"));
    };
    // Probes for unsupported resources (e.g. per-job logs) must not poll the JobManager.
    let resource = match (method, resource) {
        ("POST", ["checkpoints"]) => {
            if backend.streaming_report(id).await?.is_none() {
                return Ok(Response::method_not_allowed("GET"));
            }
            if !body.is_empty()
                && !serde_json::from_slice::<Value>(body).is_ok_and(|v| v.is_object())
            {
                return Ok(Response::error(
                    BAD_REQUEST,
                    "Expected a checkpoint request object",
                ));
            }
            let checkpoint = backend.trigger_checkpoint(id).await?;
            return Ok(Response::for_job(
                OK,
                checkpoint.map(|id| json!({"checkpoint_id": id})),
            ));
        }
        ("POST", ["savepoints"]) => {
            let options = savepoint_options(body)?;
            let saved = backend
                .trigger_savepoint(
                    id,
                    options.target_directory,
                    options.cancel_job,
                    options.drain,
                )
                .await?;
            return Ok(Response::for_job(OK, saved.map(SavepointResponse::from)));
        }
        ("PATCH", []) | ("GET", ["yarn-cancel"]) => {
            if method == "PATCH" {
                query::validate_cancel_mode(query)?;
            }
            let accepted = backend.cancel_job(id).await?;
            return Ok(Response::for_job(
                "202 Accepted",
                accepted.map(|()| EmptyResponse {}),
            ));
        }
        (_, ["savepoints"]) => return Ok(Response::method_not_allowed("POST")),
        ("GET", []) => JobResource::Details,
        ("GET", ["plan"]) => JobResource::Plan,
        ("GET", ["config"]) => JobResource::Config,
        ("GET", ["jobmanager", "config"]) => JobResource::JobManagerConfig,
        ("GET", ["jobmanager", "environment"]) => JobResource::JobManagerEnvironment,
        ("GET", ["jobmanager", "log-url"]) => JobResource::JobManagerLogUrl,
        ("GET", ["taskmanagers", tm, "log-url"]) => JobResource::TaskManagerLogUrl(tm),
        ("GET", ["exceptions"]) => JobResource::Exceptions,
        ("GET", ["metrics"]) => JobResource::Metrics,
        ("GET" | "PUT", ["resource-requirements"]) => JobResource::ResourceRequirements,
        ("GET", ["checkpoints", path @ ..]) => JobResource::Checkpoints(path),
        ("GET", ["vertices", vid, path @ ..]) => JobResource::Vertex(vid, path),
        ("GET", _) => return Ok(Response::error(NOT_FOUND, "Unknown endpoint")),
        (_, []) => return Ok(Response::method_not_allowed("GET, PATCH")),
        (_, ["resource-requirements"]) => return Ok(Response::method_not_allowed("GET, PUT")),
        _ => return Ok(Response::method_not_allowed("GET")),
    };

    let Some(job) = backend.job_details(id).await? else {
        return Ok(Response::error(NOT_FOUND, "Unknown job"));
    };
    Ok(match resource {
        JobResource::Details => details(
            &job,
            backend.job_graph(id).await?.as_deref(),
            backend.streaming_report(id).await?,
        )?,
        JobResource::Plan => Response::json(
            OK,
            JobPlan::for_job(&job, backend.job_graph(id).await?.as_deref())?,
        ),
        JobResource::Config => Response::json(OK, config(&job)),
        JobResource::JobManagerConfig => managers::config(monitor),
        JobResource::JobManagerEnvironment => managers::environment(),
        JobResource::JobManagerLogUrl => Response::json(OK, json!({"url": "/jobmanager/log"})),
        JobResource::TaskManagerLogUrl(tm) => managers::log_url(backend, tm).await?,
        JobResource::Exceptions => {
            query::limit(query, "maxExceptions")?;
            Response::json(
                OK,
                json!({
                    "root-exception": null, "timestamp": null, "all-exceptions": [], "truncated": false,
                    "exceptionHistory": { "entries": [], "truncated": false }
                }),
            )
        }
        JobResource::Metrics => metrics::job(backend, &job, query).await?,
        JobResource::ResourceRequirements if method == "PUT" => {
            monitor
                .requirements
                .put(&job, backend.job_graph(id).await?.as_deref(), body)
                .await?
        }
        JobResource::ResourceRequirements => monitor.requirements.get(&job).await,
        JobResource::Checkpoints(path) => checkpoints::route(backend, &job, path).await?,
        JobResource::Vertex(vid, path) => {
            let Some(info) = vertex(&job, vid) else {
                return Ok(Response::error(NOT_FOUND, "Unknown vertex"));
            };
            vertices::route(backend, &job, info, path, query).await?
        }
    })
}
